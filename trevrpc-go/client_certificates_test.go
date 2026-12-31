package trevrpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const clientCertificatesMethod = "/test.Certificates/Seen"

// testClientIdentity is a client's certificate, which an intermediate issued,
// and the root that issued that.
type testClientIdentity struct {
	roots       *x509.CertPool
	certificate tls.Certificate
}

func newTestClientIdentity(t testing.TB) testClientIdentity {
	t.Helper()
	issue := func(name string, isCA bool, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{
			SerialNumber:          big.NewInt(time.Now().UnixNano()),
			Subject:               pkix.Name{CommonName: name},
			NotBefore:             time.Now().Add(-time.Minute),
			NotAfter:              time.Now().Add(time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true,
			IsCA:                  isCA,
		}
		if parent == nil {
			parent, parentKey = template, key
		}
		der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, parentKey)
		if err != nil {
			t.Fatal(err)
		}
		certificate, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return certificate, key
	}
	root, rootKey := issue("root", true, nil, nil)
	intermediate, intermediateKey := issue("intermediate", true, root, rootKey)
	client, key := issue("client", false, intermediate, intermediateKey)
	roots := x509.NewCertPool()
	roots.AddCert(root)
	return testClientIdentity{roots: roots, certificate: tls.Certificate{
		Certificate: [][]byte{client.Raw, intermediate.Raw},
		PrivateKey:  key,
	}}
}

// client returns pki with a client that presents the certificate when it is
// certified, and resumes the sessions of the connections before.
func (i testClientIdentity) client(pki testPKI, certified bool) testPKI {
	pki.client = pki.client.Clone()
	pki.client.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	if certified {
		pki.client.Certificates = []tls.Certificate{i.certificate}
	}
	return pki
}

// dialSharingSessions connects client over transport, sharing its sessions over QMux too, where
// each Channel has a cache of its own.
func (transport testTransport) dialSharingSessions(t *testing.T, client testPKI, listener *Listener) Transport {
	t.Helper()
	if transport.kind != TransportQMux {
		return transport.dial(t, client, listener)
	}
	config := clientQMuxTLSConfig(client.client, client.client.ServerName)
	config.ClientSessionCache = client.client.ClientSessionCache
	connector := &qmuxConnector{addr: listener.TCPAddr().String(), tls: config, maxFrameSize: DefaultMaxFrameSize}
	channel, err := dialChannel(t.Context(), connector, nil)
	if err != nil {
		t.Fatalf("QMux dial: %v", err)
	}
	closeOnCleanup(t, channel)
	return channel
}

// awaitSession waits for the session ticket of the client's first connection.
func awaitSession(t *testing.T, pki testPKI) {
	t.Helper()
	eventually(t, "a session ticket", func() bool {
		session, ok := pki.client.ClientSessionCache.Get(pki.client.ServerName)
		return ok && session != nil
	})
}

// seenCertificates is what a hook saw of a call or request.
type seenCertificates struct {
	by        string
	chain     []*x509.Certificate
	earlyData bool
}

// certificateRecorder records what the hooks of a server see.
type certificateRecorder struct {
	mu   sync.Mutex
	seen []seenCertificates
}

func (r *certificateRecorder) add(by string, chain []*x509.Certificate, earlyData bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, seenCertificates{by, chain, earlyData})
}

// take returns what the hooks saw since the last time.
func (r *certificateRecorder) take() []seenCertificates {
	r.mu.Lock()
	defer r.mu.Unlock()
	seen := r.seen
	r.seen = nil
	return seen
}

// expect fails unless each hook of by saw want, in this order.
func (r *certificateRecorder) expect(t *testing.T, want [][]byte, earlyData bool, by ...string) {
	t.Helper()
	seen := r.take()
	if len(seen) != len(by) {
		t.Fatalf("%d hooks saw the call, want %v", len(seen), by)
	}
	for i, seen := range seen {
		var chain [][]byte
		for _, certificate := range seen.chain {
			chain = append(chain, certificate.Raw)
		}
		if seen.by != by[i] || !slices.EqualFunc(chain, want, slices.Equal) || seen.earlyData != earlyData {
			t.Errorf("%s saw %d certificates (early data %t), want %s to see %d (early data %t)",
				seen.by, len(chain), seen.earlyData, by[i], len(want), earlyData)
		}
	}
}

// startCertificateListener serves clientCertificatesMethod with hooks that
// report to the recorder it returns.
func startCertificateListener(t *testing.T, options ListenOptions) (*Listener, *certificateRecorder) {
	t.Helper()
	recorder := &certificateRecorder{}
	server := NewServer()
	serverOptions := server.Options()
	serverOptions.EnableWebTransport = true
	serverOptions.WebTransportAdmission = func(AdmissionRequest) bool { return true }
	serverOptions.HTTPFallback = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.VerifiedChains) > 0 {
			recorder.add(r.Proto, r.TLS.PeerCertificates, false)
		} else {
			recorder.add(r.Proto, nil, false)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server.SetOptions(serverOptions)
	server.SetAuthorizer(AuthorizerFunc(func(ctx context.Context, info HandlerContext) (context.Context, error) {
		recorder.add("authorizer", info.ClientCertificates, info.EarlyData)
		return ctx, nil
	}))
	server.SetInterceptors(InterceptorFunc(func(ctx context.Context, info HandlerContext) (context.Context, func(RPCFinished), error) {
		recorder.add("interceptor", info.ClientCertificates, info.EarlyData)
		return ctx, nil, nil
	}))
	RegisterUnary(server, clientCertificatesMethod, newTestMessage, func(ctx context.Context, request *testMessage) (*testMessage, error) {
		info, _ := HandlerContextFromContext(ctx)
		recorder.add("handler", info.ClientCertificates, info.EarlyData)
		return request, nil
	}, RouteEarlyData())
	return serveTestListener(t, server, options), recorder
}

func callClientCertificates(t *testing.T, transport Transport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	if _, err := Unary(ctx, transport, clientCertificatesMethod, &testMessage{}, newTestMessage, WithEarlyData()); err != nil {
		t.Fatalf("call: %v", err)
	}
}

func TestCallsSeeTheVerifiedCertificatesOfTheirClient(t *testing.T) {
	pki := newTestPKI(t)
	identity := newTestClientIdentity(t)
	// It runs in full handshakes only.
	var full atomic.Int32
	serverTLS := pki.server.Clone()
	serverTLS.ClientAuth = tls.VerifyClientCertIfGiven
	serverTLS.ClientCAs = identity.roots
	serverTLS.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error {
		full.Add(1)
		return nil
	}
	listener, recorder := startCertificateListener(t, ListenOptions{TLSConfig: serverTLS})

	for _, certified := range []bool{true, false} {
		var want [][]byte
		name := "without"
		if certified {
			want = identity.certificate.Certificate
			name = "with"
		}
		visit := func(t *testing.T, call func(t *testing.T, client testPKI), by ...string) {
			client := identity.client(pki, certified)
			before := full.Load()
			for range 2 {
				call(t, client)
				recorder.expect(t, want, false, by...)
				awaitSession(t, client)
			}
			if got := full.Load() - before; got != 1 {
				t.Errorf("%d full handshakes, want the second to resume the first", got)
			}
		}
		for _, transport := range testTransports {
			t.Run(transport.name+" "+name, func(t *testing.T) {
				visit(t, func(t *testing.T, client testPKI) {
					callClientCertificates(t, transport.dialSharingSessions(t, client, listener))
				}, "authorizer", "interceptor", "handler")
			})
		}
		for _, proto := range []string{"HTTP/1.1", "HTTP/2.0", "HTTP/3.0"} {
			t.Run(proto+" "+name, func(t *testing.T) {
				visit(t, func(t *testing.T, client testPKI) {
					http := fallbackTestClients(t, client, listener)[proto]
					getFallbackTest(t, http.client, http.origin+"/page")
				}, proto)
			})
		}
	}
}

func TestEarlyCallsSeeTheCertificatesOfTheirClient(t *testing.T) {
	pki := newTestPKI(t)
	identity := newTestClientIdentity(t)
	serverTLS := pki.server.Clone()
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	serverTLS.ClientCAs = identity.roots
	listener, recorder := startCertificateListener(t, ListenOptions{TLSConfig: serverTLS, EarlyData: true})
	client := identity.client(pki, true)
	hooks := []string{"authorizer", "interceptor", "handler"}

	first := dialEarly(t, listener.Addr().String(), client.client)
	callClientCertificates(t, first)
	recorder.expect(t, identity.certificate.Certificate, false, hooks...)
	awaitSession(t, client)
	_ = first.Close()

	// The relay holds back what completes the client's handshake.
	relay := startQUICRelay(t, listener.Addr())
	relay.answer()
	resumed := dialEarly(t, relay.addr(), client.client)
	callClientCertificates(t, resumed)
	recorder.expect(t, identity.certificate.Certificate, true, hooks...)
	relay.release()
	if early := channelEarly(t, resumed); early != nil {
		<-early.settled
	}
	callClientCertificates(t, resumed)
	// Whether that ran from early data is not what this is about.
	seen := recorder.take()
	if len(seen) != len(hooks) || len(seen[0].chain) != len(identity.certificate.Certificate) {
		t.Errorf("the hooks of a later call saw %+v", seen)
	}
}

// A client whose certificate is revoked while it holds a session is refused when
// it resumes, and none of its early calls runs.
func TestVerifyConnectionRefusesClientsThatResume(t *testing.T) {
	pki := newTestPKI(t)
	identity := newTestClientIdentity(t)
	var revoked atomic.Bool
	var refused atomic.Int32
	serverTLS := pki.server.Clone()
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	serverTLS.ClientCAs = identity.roots
	serverTLS.VerifyConnection = func(state tls.ConnectionState) error {
		if !revoked.Load() {
			return nil
		}
		if state.DidResume {
			refused.Add(1)
		}
		return errors.New("revoked")
	}
	listener, recorder := startCertificateListener(t, ListenOptions{TLSConfig: serverTLS, EarlyData: true})
	client := identity.client(pki, true)

	first := dialEarly(t, listener.Addr().String(), client.client)
	callClientCertificates(t, first)
	awaitSession(t, client)
	_ = first.Close()
	recorder.take()

	revoked.Store(true)
	// The relay holds back what completes the client's handshake.
	relay := startQUICRelay(t, listener.Addr())
	relay.answer()
	resumed := dialEarly(t, relay.addr(), client.client)
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	if _, err := Unary(ctx, resumed, clientCertificatesMethod, &testMessage{}, newTestMessage, WithEarlyData()); StatusFromError(err).Code != CodeUnavailable {
		t.Errorf("the call returned %v, want Unavailable", err)
	}
	if refused.Load() == 0 {
		t.Error("VerifyConnection was not called for a client that resumed")
	}
	if seen := recorder.take(); len(seen) != 0 {
		t.Errorf("the hooks saw %+v", seen)
	}
}

func TestCallsDoNotSeeCertificatesThatNobodyVerified(t *testing.T) {
	pki := newTestPKI(t)
	identity := newTestClientIdentity(t)
	client := identity.certificate.Certificate
	accept := func([][]byte, [][]*x509.Certificate) error { return nil }
	for _, test := range []struct {
		name       string
		clientAuth tls.ClientAuthType
		verifies   bool
		want       [][]byte
	}{
		{"requested", tls.RequestClientCert, false, nil},
		{"required", tls.RequireAnyClientCert, false, nil},
		{"requested and verified by the callback", tls.RequestClientCert, true, client},
		{"required and verified by the callback", tls.RequireAnyClientCert, true, client},
	} {
		t.Run(test.name, func(t *testing.T) {
			serverTLS := pki.server.Clone()
			serverTLS.ClientAuth = test.clientAuth
			// Without TLSConfigVerifiesClients it may be there for another
			// purpose, such as a log.
			serverTLS.VerifyPeerCertificate = accept
			listener, recorder := startCertificateListener(t, ListenOptions{TLSConfig: serverTLS, TLSConfigVerifiesClients: test.verifies})
			for _, transport := range testTransports {
				client := identity.client(pki, true)
				for range 2 {
					callClientCertificates(t, transport.dialSharingSessions(t, client, listener))
					recorder.expect(t, test.want, false, "authorizer", "interceptor", "handler")
					awaitSession(t, client)
				}
			}
		})
	}
}

func TestListenRefusesToTrustATLSConfigThatVerifiesNoClients(t *testing.T) {
	pki := newTestPKI(t)
	config := pki.server.Clone()
	config.ClientAuth = tls.RequireAnyClientCert
	_, err := Listen("127.0.0.1:0", NewServer(), ListenOptions{TLSConfig: config, TLSConfigVerifiesClients: true})
	if StatusFromError(err).Code != CodeInvalidArgument {
		t.Fatalf("Listen error %v, want InvalidArgument", err)
	}
	config.VerifyConnection = func(tls.ConnectionState) error { return errors.New("no") }
	listener, err := Listen("127.0.0.1:0", NewServer(), ListenOptions{TLSConfig: config, TLSConfigVerifiesClients: true})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	closeOnCleanup(t, listener)
}

func TestNewHandlerContextKeepsTheClientCertificates(t *testing.T) {
	chain := []*x509.Certificate{{Raw: []byte("client")}}
	ctx := NewHandlerContext(t.Context(), HandlerContext{FullMethod: clientCertificatesMethod, ClientCertificates: chain})
	info, _ := HandlerContextFromContext(ctx)
	if !slices.Equal(info.ClientCertificates, chain) {
		t.Errorf("ClientCertificates = %v, want those it was made with", info.ClientCertificates)
	}
}

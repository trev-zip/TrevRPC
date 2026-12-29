package trevrpc

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/coder/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/webtransport-go"

	"trev.zip/llc/trevrpc/trevrpc-go/qmux"
)

// The library ships native QUIC and QMux clients only. These test-only
// clients speak WebTransport and QMux over WebSocket so the server's handling of
// browser sessions stays covered. They reuse the production
// streamClient by adapting their streams to clientStream.

// newQMuxTestClient returns a Channel over QMux over TLS on the TCP listener.
func newQMuxTestClient(t testing.TB, pki testPKI, listener *Listener) *Channel {
	t.Helper()
	channel, err := newQMuxTestClientAt(t, pki, listener.TCPAddr().String())
	if err != nil {
		t.Fatalf("QMux dial: %v", err)
	}
	return channel
}

// newQMuxTestClientAt dials addr with TransportTCPOnly, as a client that
// falls back to QMux over TLS does, and returns the Channel or the error of
// the dial.
func newQMuxTestClientAt(t testing.TB, pki testPKI, addr string) (*Channel, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	channel, err := Dial(ctx, addr, DialOptions{TLSConfig: pki.client, Transport: TransportTCPOnly})
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = channel.Close() })
	if transport := channel.Transport(); transport != TransportQMux {
		t.Fatalf("Transport = %q, want qmux", transport)
	}
	return channel, nil
}

// newWebSocketTestClient returns a Transport that runs RPCs on the streams of
// one QMux over WebSocket session to /trevrpc, as the browser fallback does.
func newWebSocketTestClient(t testing.TB, pki testPKI, listener *Listener, origin string) Transport {
	t.Helper()
	return newWebSocketTestClientAt(t, pki, listener.TCPAddr().String(), origin)
}

// newWebSocketTestClientAt is newWebSocketTestClient dialing addr.
func newWebSocketTestClientAt(t testing.TB, pki testPKI, addr, origin string) Transport {
	t.Helper()
	session, err := dialWebSocketTestSession(t, pki, addr, origin)
	if err != nil {
		t.Fatalf("WebSocket dial: %v", err)
	}
	t.Cleanup(func() { _ = session.CloseWithError(0, "test done") })
	return newStreamClient(qmuxOpener{session}, DefaultMaxFrameSize)
}

func dialWebSocketTestSession(t testing.TB, pki testPKI, addr, origin string) (*qmux.Session, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	header := http.Header{}
	if origin != "" {
		header.Set("Origin", origin)
	}
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: pki.client.Clone()}}
	conn, response, err := websocket.Dial(ctx, "wss://"+addr+DefaultHTTPPath, &websocket.DialOptions{
		HTTPClient:   httpClient,
		HTTPHeader:   header,
		Subprotocols: []string{QMuxALPN},
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		if response != nil {
			return nil, fmt.Errorf("%w (HTTP %d)", err, response.StatusCode)
		}
		return nil, err
	}
	conn.SetReadLimit(qmuxMaxRecordSize)
	return qmux.Open(ctx, qmux.NewMessageConn(newWebSocketMessages(conn), qmuxMaxRecordSize), qmux.RoleClient, clientQMuxConfig(DefaultMaxFrameSize))
}

// newWebTransportTestClient returns a Transport that runs RPCs on the streams
// of one WebTransport session to /trevrpc.
func newWebTransportTestClient(t testing.TB, pki testPKI, listener *Listener, origin string, config *webtransport.Config) Transport {
	t.Helper()
	return newStreamClient(newWebTransportTestOpener(t, pki, listener, origin, config), DefaultMaxFrameSize)
}

// newWebTransportTestClientAt is newWebTransportTestClient dialing addr, from
// testOrigin.
func newWebTransportTestClientAt(t testing.TB, pki testPKI, addr string) Transport {
	t.Helper()
	return newStreamClient(dialWebTransportTestOpener(t, pki, nil, webTransportTestDial{origin: testOrigin, addr: addr}), DefaultMaxFrameSize)
}

// newWebTransportTestOpener opens one WebTransport session and returns an
// opener for raw streams on it. A config with limits makes the client advertise
// WT_INITIAL_* SETTINGS, as Safari does, which enables session flow control.
func newWebTransportTestOpener(t testing.TB, pki testPKI, listener *Listener, origin string, config *webtransport.Config) streamOpener {
	t.Helper()
	return dialWebTransportTestOpener(t, pki, listener, webTransportTestDial{origin: origin, config: config})
}

// dialWebTransportTestOpener opens the WebTransport session dial describes and
// returns an opener for raw streams on it.
func dialWebTransportTestOpener(t testing.TB, pki testPKI, listener *Listener, dial webTransportTestDial) streamOpener {
	t.Helper()
	response, session, err := dialWebTransportTest(pki, listener, dial)
	if err != nil {
		t.Fatalf("WebTransport dial: %v", err)
	}
	var closeOnce sync.Once
	t.Cleanup(func() {
		closeOnce.Do(func() { _ = session.CloseWithError(0, "test done") })
		// The body is the CONNECT stream the session owns; release it after the session.
		_ = response.Body.Close()
	})
	return webTransportTestOpener{session}
}

// webTransportTestDial describes one WebTransport CONNECT request.
type webTransportTestDial struct {
	origin string
	config *webtransport.Config
	// protocols are the application protocols the client offers in
	// WT-Available-Protocols; none sends no header.
	protocols []string
	// available, if set, is sent as WT-Available-Protocols verbatim and takes
	// precedence over protocols, which lets tests send malformed fields.
	available string
	// addr, if set, is dialed instead of the listener's UDP address.
	addr string
	// quicTracer, if set, traces the client's QUIC connection.
	quicTracer func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace
}

// dialWebTransportTest opens one WebTransport session to /trevrpc. Like
// webtransport.Transport.Dial it returns the CONNECT response even when the
// server refuses the session, together with the error.
func dialWebTransportTest(pki testPKI, listener *Listener, dial webTransportTestDial) (*http.Response, *webtransport.Session, error) {
	wt := &webtransport.Transport{
		Config:               dial.config,
		TLSClientConfig:      pki.client.Clone(),
		QUICConfig:           &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true, Tracer: dial.quicTracer},
		ApplicationProtocols: dial.protocols,
	}
	header := http.Header{}
	if dial.origin != "" {
		header.Set("Origin", dial.origin)
	}
	if dial.available != "" {
		header.Set(wtAvailableProtocolsHeader, dial.available)
	}
	ctx, cancel := context.WithTimeout(context.Background(), rpcTestTimeout)
	defer cancel()
	addr := dial.addr
	if addr == "" {
		addr = listener.Addr().String()
	}
	return wt.Dial(ctx, "https://"+addr+DefaultHTTPPath, header)
}

type webTransportTestOpener struct{ session *webtransport.Session }

func (o webTransportTestOpener) openStream(ctx context.Context) (clientStream, error) {
	stream, err := o.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return webTransportTestStream{stream}, nil
}

type webTransportTestStream struct{ *webtransport.Stream }

func (s webTransportTestStream) cancelRead()  { s.CancelRead(streamErrorCancelled) }
func (s webTransportTestStream) cancelWrite() { s.CancelWrite(streamErrorCancelled) }

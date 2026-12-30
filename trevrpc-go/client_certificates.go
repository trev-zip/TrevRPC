package trevrpc

import (
	"crypto/tls"
	"crypto/x509"
	"sync"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
)

// clientCertificates reads the certificates of the client of one connection,
// once, for all its calls to share.
type clientCertificates struct {
	// state returns the TLS state of the connection.
	state func() tls.ConnectionState
	// verifiedByConfig is ListenOptions.TLSConfigVerifiesClients.
	verifiedByConfig bool

	once  sync.Once
	chain []*x509.Certificate
}

// newClientCertificates returns the certificates of the client of a connection
// whose TLS state is state, nil for a connection without one.
func (l *Listener) newClientCertificates(state func() tls.ConnectionState) *clientCertificates {
	if state == nil {
		return nil
	}
	return &clientCertificates{state: state, verifiedByConfig: l.tlsConfigVerifiesClients}
}

// verified returns the chain that the client presented and the server
// verified, or nil. It must be called for a call that runs: until then, the
// handshake may still bring the certificates. Those of a call that runs from
// early data are there, as they come with the session it resumes.
func (c *clientCertificates) verified() []*x509.Certificate {
	if c == nil {
		return nil
	}
	c.once.Do(func() {
		state := c.state()
		// crypto/tls puts the certificates that nobody verified, which
		// RequestClientCert and RequireAnyClientCert let through, into
		// PeerCertificates too, but builds no chains from them.
		if len(state.VerifiedChains) > 0 || c.verifiedByConfig {
			c.chain = state.PeerCertificates
		}
	})
	return c.chain
}

// quicTLSState returns what reads the TLS state of conn, nil when it is not a
// QUIC connection or a WebTransport session.
func quicTLSState(conn any) func() tls.ConnectionState {
	switch conn := conn.(type) {
	case *quic.Conn:
		return func() tls.ConnectionState { return conn.ConnectionState().TLS }
	case *webtransport.Session:
		return func() tls.ConnectionState { return conn.SessionState().ConnectionState.TLS }
	default:
		return nil
	}
}

// canVerifyClients reports whether config has a callback that may verify the
// certificates of clients, itself or in what GetConfigForClient returns.
func canVerifyClients(config *tls.Config) bool {
	return config != nil && (config.VerifyPeerCertificate != nil || config.VerifyConnection != nil || config.GetConfigForClient != nil)
}

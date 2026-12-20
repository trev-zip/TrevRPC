//! A client TLS session store that signals the session tickets one connection receives, for the
//! `first-call-resumed` scenario, which must know when the server's ticket for the next connection
//! has arrived. It is the one of the TrevRPC Rust interop client (`sessions.rs`), copied because
//! this program does not depend on TrevRPC.

use std::sync::Arc;
use std::time::Duration;

use rustls::client::{
    ClientSessionStore, Resumption, Tls12ClientSessionValue, Tls13ClientSessionValue,
};
use rustls::pki_types::ServerName;
use tokio::sync::Notify;

// From here to "The copy ends here.", trevrpc-rust/crates/trevrpc-interop/src/sessions.rs and
// bench/baseline/rust/src/sessions.rs are the same, copied because the baseline does not depend on
// TrevRPC. bench/test_copies.py checks that they stay the same.
/// How long to wait for the server's session ticket, which follows the handshake.
pub(crate) const TICKET_TIMEOUT: Duration = Duration::from_secs(5);

/// The message of the error of waiting for a ticket that did not arrive in time.
pub(crate) const NO_TICKET: &str = "no session ticket arrived";

/// A client session store for one connection, which keeps its sessions in `store` and signals each
/// TLS 1.3 session ticket that the connection receives.
///
/// The connections of a client share `store` and each take a `SignalledTickets` of their own, so
/// that a ticket signals only the connection that received it: rustls takes each ticket once, and
/// a late ticket of an earlier connection must not stand in for the next one's.
#[derive(Debug)]
pub(crate) struct SignalledTickets {
    store: Arc<dyn ClientSessionStore>,
    /// Holds a permit once a ticket arrived, even before anything waits for it.
    ticket: Notify,
}

impl SignalledTickets {
    /// A signalling store over `store`.
    pub(crate) fn new(store: Arc<dyn ClientSessionStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            ticket: Notify::new(),
        })
    }

    /// The rustls resumption setting that keeps and takes sessions through this store.
    pub(crate) fn resumption(self: &Arc<Self>) -> Resumption {
        Resumption::store(Arc::<Self>::clone(self))
    }

    /// Waits up to `TICKET_TIMEOUT` for the connection to receive a session ticket, which it may
    /// already have.
    pub(crate) async fn received(&self) -> Result<(), String> {
        tokio::time::timeout(TICKET_TIMEOUT, self.ticket.notified())
            .await
            .map_err(|_| NO_TICKET.to_owned())
    }
}

impl ClientSessionStore for SignalledTickets {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: rustls::NamedGroup) {
        self.store.set_kx_hint(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<rustls::NamedGroup> {
        self.store.kx_hint(server_name)
    }

    fn set_tls12_session(&self, server_name: ServerName<'static>, value: Tls12ClientSessionValue) {
        self.store.set_tls12_session(server_name, value);
    }

    fn tls12_session(&self, server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        self.store.tls12_session(server_name)
    }

    fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
        self.store.remove_tls12_session(server_name);
    }

    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: Tls13ClientSessionValue,
    ) {
        self.store.insert_tls13_ticket(server_name, value);
        self.ticket.notify_one();
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        self.store.take_tls13_ticket(server_name)
    }
}
// The copy ends here.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::HandshakeKind;
    use rustls::client::{ClientSessionMemoryCache, ClientSessionStore, Resumption};
    use rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    use super::SignalledTickets;

    /// A TLS server that answers each connection with one byte, which follows the session tickets
    /// it sends after the handshake, and a client configuration that trusts it.
    async fn server() -> (std::net::SocketAddr, rustls::ClientConfig) {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let provider = crate::crypto_provider();
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let mut stream = acceptor.accept(tcp).await.unwrap();
                    stream.write_all(b"x").await.unwrap();
                    let _ = stream.read_u8().await;
                });
            }
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        (addr, client)
    }

    /// Connects with `tls` and reads the server's byte, by which time the connection has the
    /// tickets that precede it, and returns how the handshake went.
    async fn connect(
        addr: std::net::SocketAddr,
        tls: &rustls::ClientConfig,
    ) -> Option<HandshakeKind> {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let name = ServerName::try_from("localhost").unwrap();
        let mut stream = TlsConnector::from(Arc::new(tls.clone()))
            .connect(name, tcp)
            .await
            .unwrap();
        stream.read_u8().await.unwrap();
        stream.get_ref().1.handshake_kind()
    }

    #[tokio::test]
    async fn a_connection_resumes_the_session_of_the_one_before_it_through_the_shared_store() {
        let (addr, mut tls) = server().await;
        let store: Arc<dyn ClientSessionStore> = Arc::new(ClientSessionMemoryCache::new(4));
        let mut kinds = Vec::new();
        for _ in 0..3 {
            let tickets = SignalledTickets::new(Arc::clone(&store));
            tls.resumption = tickets.resumption();
            kinds.push(connect(addr, &tls).await);
            // The connection's own ticket has arrived, so the next one finds it.
            tickets.received().await.unwrap();
        }
        assert_eq!(
            kinds,
            [
                Some(HandshakeKind::Full),
                Some(HandshakeKind::Resumed),
                Some(HandshakeKind::Resumed)
            ]
        );
    }

    #[tokio::test]
    async fn a_connection_without_resumption_runs_a_full_handshake_every_time() {
        let (addr, mut tls) = server().await;
        tls.resumption = Resumption::disabled();
        for _ in 0..2 {
            assert_eq!(connect(addr, &tls).await, Some(HandshakeKind::Full));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_ticket_that_never_comes_times_out() {
        let tickets = SignalledTickets::new(Arc::new(ClientSessionMemoryCache::new(4)));
        assert_eq!(tickets.received().await, Err(super::NO_TICKET.to_owned()));
    }
}

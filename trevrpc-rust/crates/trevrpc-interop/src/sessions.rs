//! A client TLS session store that signals the session tickets one connection receives, for the
//! `early-data` scenario and the `first-call-resumed` and `first-call-early` bench scenarios, which
//! resume a session and must know when the server's ticket for the next connection has arrived.

use std::sync::Arc;
use std::time::Duration;

use quinn::rustls;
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

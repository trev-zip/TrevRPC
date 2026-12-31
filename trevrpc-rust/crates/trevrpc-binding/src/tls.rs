//! TLS: the configurations that channels share, and the sessions they resume.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};

use quinn::rustls::client::{
    ClientSessionStore, Resumption, Tls12ClientSessionValue, Tls13ClientSessionValue,
    WantsClientCert,
};
use quinn::rustls::pki_types::pem::PemObject as _;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use quinn::rustls::{ClientConfig, ConfigBuilder, NamedGroup, RootCertStore};
use trevrpc::Status;

use crate::{Waiters, Wake, lock};

/// How many configurations [`Configs`] keeps.
const CONFIGS: usize = 16;

/// The client configurations of a process, by whom they trust.
///
/// Channels that trust the same share one, since rustls resumes a session only with the very
/// verifier that verified it. A session thus never moves to a channel that trusts others.
pub struct Configs<T>(Mutex<VecDeque<(T, ClientConfig)>>);

impl<T: PartialEq> Configs<T> {
    #[must_use]
    pub const fn new() -> Self {
        Self(Mutex::new(VecDeque::new()))
    }

    /// The configuration for `trust`, which `make` makes the first time.
    ///
    /// # Errors
    ///
    /// When `make` fails.
    pub fn get<E>(
        &self,
        trust: T,
        make: impl FnOnce(&T) -> Result<ClientConfig, E>,
    ) -> Result<ClientConfig, E> {
        let mut configs = lock(&self.0);
        if let Some((_, config)) = configs.iter().find(|(known, _)| *known == trust) {
            return Ok(config.clone());
        }
        let config = make(&trust)?;
        if configs.len() == CONFIGS {
            configs.pop_front();
        }
        configs.push_back((trust, config.clone()));
        Ok(config)
    }
}

impl<T: PartialEq> Default for Configs<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Adds the certificates in `pem` to those that `store` trusts, and returns how many there are.
///
/// # Errors
///
/// `INVALID_ARGUMENT` when one is invalid.
pub fn add_roots(store: &mut RootCertStore, pem: &[u8]) -> Result<usize, Status> {
    let invalid = |error: &dyn fmt::Display| {
        Status::invalid_argument(format!("invalid trust roots: {error}"))
    };
    let mut added = 0_usize;
    for root in CertificateDer::pem_slice_iter(pem) {
        let root = root.map_err(|error| invalid(&error))?;
        store.add(root).map_err(|error| invalid(&error))?;
        added = added.saturating_add(1);
    }
    Ok(added)
}

/// Certificates, in PEM or one in DER.
///
/// # Errors
///
/// `INVALID_ARGUMENT` when there is none, or an invalid one.
pub fn certificates(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, Status> {
    if !is_pem(bytes) {
        return Ok(vec![CertificateDer::from(bytes.to_vec())]);
    }
    let certificates = CertificateDer::pem_slice_iter(bytes)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| Status::invalid_argument(format!("invalid certificate: {error}")))?;
    if certificates.is_empty() {
        return Err(Status::invalid_argument("the PEM has no certificate"));
    }
    Ok(certificates)
}

/// An unencrypted private key, in PEM or DER.
///
/// # Errors
///
/// `INVALID_ARGUMENT` when it is not one.
pub fn private_key(bytes: &[u8]) -> Result<PrivateKeyDer<'static>, Status> {
    let key = if is_pem(bytes) {
        PrivateKeyDer::from_pem_slice(bytes).map_err(|error| error.to_string())
    } else {
        PrivateKeyDer::try_from(bytes.to_vec()).map_err(str::to_owned)
    };
    key.map_err(|error| Status::invalid_argument(format!("invalid private key: {error}")))
}

/// The configuration of a client that shows servers that ask for one the certificate chain and private
/// key in `identity`, each in PEM or DER, or none.
///
/// # Errors
///
/// `INVALID_ARGUMENT` when they are invalid or do not match.
pub fn with_client_identity(
    builder: ConfigBuilder<ClientConfig, WantsClientCert>,
    identity: Option<&(Vec<u8>, Vec<u8>)>,
) -> Result<ClientConfig, Status> {
    let Some((chain, key)) = identity else {
        return Ok(builder.with_no_client_auth());
    };
    builder
        .with_client_auth_cert(certificates(chain)?, private_key(key)?)
        .map_err(|error| Status::invalid_argument(format!("invalid client certificate: {error}")))
}

fn is_pem(bytes: &[u8]) -> bool {
    bytes.windows(11).any(|window| window == b"-----BEGIN ")
}

struct Ticket {
    server_name: ServerName<'static>,
    /// Taken by the connection that resumes it: a server may accept a ticket once.
    value: Mutex<Option<Tls13ClientSessionValue>>,
    group: Option<NamedGroup>,
}

/// A TLS session that a QUIC connection can resume.
#[derive(Clone)]
pub struct Session(Arc<Ticket>);

impl Session {
    /// The server name the session is for.
    #[must_use]
    pub fn server_name(&self) -> String {
        self.0.server_name.to_str().into_owned()
    }
}

struct Held<T> {
    newest: Option<Session>,
    /// The key exchange group the server chose, which spares the next handshake a round trip.
    group: Option<NamedGroup>,
    /// Who waits for a session, until the channel closes.
    waiters: Waiters<T>,
}

/// The sessions of one channel's QUIC connections: the newest, which the next connection resumes.
pub struct Sessions<W: Wake> {
    held: Mutex<Held<W::Waiter>>,
    wake: W,
}

impl<W: Wake> Sessions<W> {
    pub fn new(wake: W, session: Option<Session>) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Held {
                group: session.as_ref().and_then(|session| session.0.group),
                newest: session,
                waiters: Waiters::default(),
            }),
            wake,
        })
    }

    pub(crate) fn resumption(self: &Arc<Self>) -> Resumption {
        Resumption::store(Arc::<Self>::clone(self))
    }

    /// The session the next connection resumes.
    pub fn newest(&self) -> Option<Session> {
        lock(&self.held).newest.clone()
    }

    /// Has `waiter` woken once there is a session or the channel closed, or returns it when that is
    /// so already.
    pub fn wait(&self, waiter: W::Waiter) -> Option<W::Waiter> {
        let mut held = lock(&self.held);
        let there = held.newest.is_some();
        held.waiters.wait(there, waiter)
    }

    /// Drops the waiters that `gone` selects, who gave up.
    pub fn forget(&self, gone: impl Fn(&W::Waiter) -> bool) {
        lock(&self.held).waiters.forget(gone);
    }

    /// Wakes everyone who waits for a session, to look again whether they still want one.
    pub fn wake(&self) {
        let waiters = lock(&self.held).waiters.take();
        self.wake.wake(waiters);
    }

    /// Wakes everyone who waits for a session: there will be no more.
    pub fn close(&self) {
        let waiters = lock(&self.held).waiters.close();
        self.wake.wake(waiters);
    }
}

impl<W: Wake> fmt::Debug for Sessions<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sessions")
    }
}

/// QUIC has TLS 1.3 only, so the TLS 1.2 half keeps nothing.
impl<W: Wake> ClientSessionStore for Sessions<W> {
    fn set_kx_hint(&self, _server_name: ServerName<'static>, group: NamedGroup) {
        lock(&self.held).group = Some(group);
    }

    fn kx_hint(&self, _server_name: &ServerName<'_>) -> Option<NamedGroup> {
        lock(&self.held).group
    }

    fn set_tls12_session(&self, _name: ServerName<'static>, _value: Tls12ClientSessionValue) {}

    fn tls12_session(&self, _server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        None
    }

    fn remove_tls12_session(&self, _server_name: &ServerName<'static>) {}

    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: Tls13ClientSessionValue,
    ) {
        {
            let mut held = lock(&self.held);
            held.newest = Some(Session(Arc::new(Ticket {
                server_name,
                value: Mutex::new(Some(value)),
                group: held.group,
            })));
        }
        self.wake();
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        let session = lock(&self.held)
            .newest
            .take_if(|session| session.0.server_name == *server_name)?;
        lock(&session.0.value).take()
    }
}

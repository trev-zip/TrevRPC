//! TLS: whom a channel trusts, and the sessions it resumes.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use quinn::rustls;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{
    ClientSessionStore, Resumption, Tls12ClientSessionValue, Tls13ClientSessionValue,
};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, NamedGroup, RootCertStore, SignatureScheme};
use trevrpc::{Error, Status};

use crate::reactor::{Queue, Ready, forget};
use crate::runtime::lock;

/// Whom a channel trusts.
#[derive(Clone, PartialEq, Eq)]
pub enum Trust {
    /// Servers with a certificate from one of the system's roots.
    System,
    /// Servers with a certificate from one of these roots, in DER.
    Roots(Vec<Vec<u8>>),
    /// Every server, unverified.
    Anyone,
}

/// How many configurations [`Trust::config`] keeps.
const CONFIGS: usize = 16;

impl Trust {
    /// The client configuration of channels that trust so.
    ///
    /// Channels that trust the same share one, since rustls resumes a session only with the very
    /// verifier that verified it. A session thus never moves to a channel that trusts others.
    pub fn config(self) -> Result<ClientConfig, Error> {
        static CONFIGS_IN_USE: Mutex<VecDeque<(Trust, ClientConfig)>> = Mutex::new(VecDeque::new());
        let mut configs = lock(&CONFIGS_IN_USE);
        if let Some((_, config)) = configs.iter().find(|(trust, _)| *trust == self) {
            return Ok(config.clone());
        }
        let config = self.new_config()?;
        if configs.len() == CONFIGS {
            configs.pop_front();
        }
        configs.push_back((self, config.clone()));
        Ok(config)
    }

    fn new_config(&self) -> Result<ClientConfig, Error> {
        let builder = trevrpc::crypto::client_config_builder();
        let mut store = RootCertStore::empty();
        match self {
            Self::System => {
                let found = rustls_native_certs::load_native_certs();
                // A system may have some that rustls cannot use.
                store.add_parsable_certificates(found.certs);
                if store.is_empty() {
                    let why = found
                        .errors
                        .first()
                        .map_or_else(String::new, |error| format!(": {error}"));
                    return Err(Status::unavailable(format!(
                        "the system has no root certificates to trust{why}"
                    ))
                    .into());
                }
            }
            Self::Roots(roots) => {
                for root in roots {
                    store
                        .add(CertificateDer::from(root.as_slice()))
                        .map_err(|error| {
                            Status::invalid_argument(format!("invalid root certificate: {error}"))
                        })?;
                }
            }
            Self::Anyone => {
                return Ok(builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(Unverified))
                    .with_no_client_auth());
            }
        }
        if store.is_empty() {
            return Err(Status::invalid_argument("no root certificates to trust").into());
        }
        Ok(builder.with_root_certificates(store).with_no_client_auth())
    }
}

/// Accepts every certificate, for `verify=False`. The handshake's signatures are still checked, so
/// the server holds the key of the certificate it shows, whoever it is.
#[derive(Debug)]
struct Unverified;

impl ServerCertVerifier for Unverified {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &trevrpc::crypto::provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &trevrpc::crypto::provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        trevrpc::crypto::provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

struct Ticket {
    server_name: ServerName<'static>,
    /// Taken by the connection that resumes it: a server may accept a ticket once.
    value: Mutex<Option<Tls13ClientSessionValue>>,
    group: Option<NamedGroup>,
}

/// A TLS session that a QUIC connection can resume.
#[pyclass(frozen)]
#[derive(Clone)]
pub struct Session(Arc<Ticket>);

#[pymethods]
impl Session {
    /// The server name the session is for.
    #[getter]
    fn server_name(&self) -> String {
        self.0.server_name.to_str().into_owned()
    }

    fn __repr__(&self) -> String {
        format!("<trevrpc.Session for {}>", self.0.server_name.to_str())
    }
}

#[derive(Default)]
struct Held {
    newest: Option<Session>,
    /// The key exchange group the server chose, which spares the next handshake a round trip.
    group: Option<NamedGroup>,
    waiters: Vec<Py<PyAny>>,
}

/// The sessions of one channel's QUIC connections: the newest, which the next connection resumes.
pub struct Sessions {
    held: Mutex<Held>,
    queue: Arc<Queue>,
}

impl Sessions {
    pub fn new(queue: Arc<Queue>, session: Option<Session>) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Held {
                group: session.as_ref().and_then(|session| session.0.group),
                newest: session,
                waiters: Vec::new(),
            }),
            queue,
        })
    }

    pub fn resumption(self: &Arc<Self>) -> Resumption {
        Resumption::store(Arc::<Self>::clone(self))
    }

    /// The session the next connection resumes.
    pub fn newest(&self) -> Option<Session> {
        lock(&self.held).newest.clone()
    }

    /// Resolves `future` once there is a session, or returns false when there is one.
    pub fn wait(&self, future: Py<PyAny>) -> bool {
        let mut held = lock(&self.held);
        if held.newest.is_some() {
            return false;
        }
        held.waiters.push(future);
        true
    }

    /// Drops `future`, whose waiter gave up.
    pub fn forget(&self, future: &Py<PyAny>) {
        forget(&mut lock(&self.held).waiters, future);
    }

    /// Wakes everyone who waits for a session, such as when the channel closed.
    pub fn wake(&self) {
        let waiters = std::mem::take(&mut lock(&self.held).waiters);
        self.queue.extend(waiters.into_iter().map(Ready::Wake));
    }
}

impl fmt::Debug for Sessions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sessions")
    }
}

/// QUIC has TLS 1.3 only, so the TLS 1.2 half keeps nothing.
impl ClientSessionStore for Sessions {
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

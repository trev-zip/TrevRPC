//! TLS configurations: what a server presents, from Erlang's terms, its resolver function or a
//! development certificate, and what a client trusts, with the sessions it can resume.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use quinn::rustls;
use quinn::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use quinn::rustls::client::{
    ClientSessionMemoryCache, ClientSessionStore, Resumption, Tls12ClientSessionValue,
    Tls13ClientSessionValue,
};
use quinn::rustls::crypto::CryptoProvider;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use quinn::rustls::server::{ClientHello, ResolvesServerCert};
use quinn::rustls::sign::CertifiedKey;
use quinn::rustls::{DigitallySignedStruct, SignatureScheme};
use rustler::{Encoder, Env, LocalPid, NifResult, ResourceArc, Term};
use trevrpc::server::DevelopmentCertificate;

use crate::term::{Failure, atoms, binary, iodata, is, send, text};

/// The TLS application protocol of the ACME TLS-ALPN-01 challenge (RFC 8737).
pub const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";

/// How long a resolver may take. rustls asks for a certificate synchronously, and Quinn while it
/// holds the lock of its endpoint, so a handshake that waits for one holds every other connection
/// of the server back.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(1);

/// `{[Certificate], Key}`, all DER-encoded, the certificate before its chain.
pub fn certified_key(
    certificates: Vec<Term<'_>>,
    key: Term<'_>,
) -> NifResult<Result<CertifiedKey, Failure>> {
    let certificates = certificates
        .into_iter()
        .map(|certificate| iodata(certificate).map(CertificateDer::from))
        .collect::<NifResult<Vec<_>>>()?;
    let key = iodata(key)?;
    Ok(parse_key(certificates, key))
}

fn parse_key(
    certificates: Vec<CertificateDer<'static>>,
    key: Vec<u8>,
) -> Result<CertifiedKey, Failure> {
    let key = PrivateKeyDer::try_from(key).map_err(|error| Failure::Other(error.to_owned()))?;
    let provider = trevrpc::crypto::provider();
    let certified = CertifiedKey::from_der(certificates, key, &provider)?;
    Ok(certified)
}

/// What a server presents.
#[derive(Clone)]
pub enum Credentials {
    Fixed(Arc<CertifiedKey>),
    Development(DevelopmentCertificate),
    /// The server's process asks its resolver function.
    Resolver {
        owner: LocalPid,
        acme: bool,
    },
}

impl Credentials {
    /// The TLS configuration for QUIC, or for the TCP listener.
    pub fn server_config(&self, tcp: bool) -> rustls::ServerConfig {
        match self {
            Self::Fixed(key) => config(Arc::new(Fixed(Arc::clone(key)))),
            Self::Development(certificate) => certificate.server_config(),
            Self::Resolver { owner, acme } => {
                let mut config = config(Arc::new(Resolver {
                    owner: *owner,
                    tcp,
                    acme: tcp && *acme,
                }));
                if tcp && *acme {
                    config.alpn_protocols.push(ACME_TLS_ALPN.to_vec());
                }
                config
            }
        }
    }
}

fn config(resolver: Arc<dyn ResolvesServerCert>) -> rustls::ServerConfig {
    trevrpc::crypto::server_config_builder()
        .with_no_client_auth()
        .with_cert_resolver(resolver)
}

#[derive(Debug)]
struct Fixed(Arc<CertifiedKey>);

impl ResolvesServerCert for Fixed {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}

struct Resolver {
    owner: LocalPid,
    tcp: bool,
    /// Whether its listener takes ACME challenges.
    acme: bool,
}

impl fmt::Debug for Resolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Resolver")
    }
}

/// The answer to a handshake.
pub struct Resolution(mpsc::SyncSender<Option<Arc<CertifiedKey>>>);

#[rustler::resource_impl]
impl rustler::Resource for Resolution {}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        // A challenge offers its protocol alone (RFC 8737, Section 3).
        let acme = self.acme
            && hello
                .alpn()
                .is_some_and(|protocols| protocols.eq(std::iter::once(ACME_TLS_ALPN)));
        let (answer, answered) = mpsc::sync_channel(1);
        send(self.owner, |env| {
            let name = hello.server_name().map_or_else(
                || atoms::undefined().encode(env),
                |name| binary(env, name.as_bytes()),
            );
            let transport = if self.tcp {
                atoms::tcp()
            } else {
                atoms::quic()
            };
            (
                atoms::trevrpc_nif(),
                atoms::certificate(),
                ResourceArc::new(Resolution(answer)),
                (name, transport, acme),
            )
                .encode(env)
        });
        tokio::task::block_in_place(|| answered.recv_timeout(RESOLVE_TIMEOUT))
            .ok()
            .flatten()
    }
}

/// Answers a handshake with a certificate, its chain and its key, or with `undefined`.
#[rustler::nif]
fn certificate_reply<'a>(
    env: Env<'a>,
    resolution: ResourceArc<Resolution>,
    certificate: Term<'a>,
) -> NifResult<Term<'a>> {
    if is(certificate, atoms::undefined()) {
        let _ = resolution.0.try_send(None);
        return Ok(atoms::ok().encode(env));
    }
    let (certificates, key) = certificate.decode()?;
    Ok(match certified_key(certificates, key)? {
        Ok(key) => {
            let _ = resolution.0.try_send(Some(Arc::new(key)));
            atoms::ok().encode(env)
        }
        Err(error) => {
            let _ = resolution.0.try_send(None);
            env.error_tuple(error)
        }
    })
}

/// A rotating certificate for local development.
pub struct Development(pub DevelopmentCertificate);

#[rustler::resource_impl]
impl rustler::Resource for Development {}

/// Generates a development certificate for DNS names and IP addresses, or the default ones if there
/// are none.
#[rustler::nif(schedule = "DirtyCpu")]
fn development_new<'a>(env: Env<'a>, hosts: Vec<Term<'a>>) -> NifResult<Term<'a>> {
    let hosts = hosts.into_iter().map(text).collect::<NifResult<Vec<_>>>()?;
    Ok(match DevelopmentCertificate::for_hosts(hosts) {
        Ok(certificate) => (atoms::ok(), ResourceArc::new(Development(certificate))).encode(env),
        Err(error) => env.error_tuple(binary(env, error.to_string().as_bytes())),
    })
}

/// The hashes of the current and the next certificate, and both as PEM.
#[rustler::nif(schedule = "DirtyCpu")]
fn development_info(env: Env<'_>, certificate: ResourceArc<Development>) -> Term<'_> {
    match (certificate.0.hashes(), certificate.0.pem()) {
        (Ok(hashes), Ok(pem)) => {
            let hashes = hashes.map(|hash| binary(env, &hash)).to_vec();
            (atoms::ok(), hashes, binary(env, pem.as_bytes())).encode(env)
        }
        (Err(error), _) | (_, Err(error)) => {
            env.error_tuple(binary(env, error.to_string().as_bytes()))
        }
    }
}

/// The TLS configuration of a channel, which a later one that resumes its sessions shares: rustls
/// resumes a session only with the verifier that it was made with.
pub struct Sessions {
    pub tls: rustls::ClientConfig,
    store: Arc<SessionStore>,
}

#[rustler::resource_impl]
impl rustler::Resource for Sessions {}

struct SessionStore {
    sessions: ClientSessionMemoryCache,
    /// How many tickets arrived.
    tickets: AtomicU64,
}

impl fmt::Debug for SessionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionStore")
    }
}

impl ClientSessionStore for SessionStore {
    fn set_kx_hint(&self, name: ServerName<'static>, group: rustls::NamedGroup) {
        self.sessions.set_kx_hint(name, group);
    }

    fn kx_hint(&self, name: &ServerName<'_>) -> Option<rustls::NamedGroup> {
        self.sessions.kx_hint(name)
    }

    fn set_tls12_session(&self, name: ServerName<'static>, value: Tls12ClientSessionValue) {
        self.sessions.set_tls12_session(name, value);
    }

    fn tls12_session(&self, name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        self.sessions.tls12_session(name)
    }

    fn remove_tls12_session(&self, name: &ServerName<'static>) {
        self.sessions.remove_tls12_session(name);
    }

    fn insert_tls13_ticket(&self, name: ServerName<'static>, value: Tls13ClientSessionValue) {
        self.sessions.insert_tls13_ticket(name, value);
        self.tickets.fetch_add(1, Ordering::Release);
    }

    fn take_tls13_ticket(&self, name: &ServerName<'static>) -> Option<Tls13ClientSessionValue> {
        self.sessions.take_tls13_ticket(name)
    }
}

/// Accepts every certificate, for the `verify => false` option.
#[derive(Debug)]
struct Unverified(Arc<CryptoProvider>);

impl ServerCertVerifier for Unverified {
    fn verify_server_cert(
        &self,
        _certificate: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.0.signature_verification_algorithms;
        rustls::crypto::verify_tls12_signature(message, certificate, signature, algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algorithms = &self.0.signature_verification_algorithms;
        rustls::crypto::verify_tls13_signature(message, certificate, signature, algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// A client's TLS configuration, with no sessions yet, that trusts DER-encoded certificates as
/// roots, or every server with `undefined`. Of several certificates, those that cannot be roots are
/// left out, as system stores have some.
#[rustler::nif(schedule = "DirtyCpu")]
fn sessions_new<'a>(env: Env<'a>, roots: Term<'a>) -> NifResult<Term<'a>> {
    let builder = trevrpc::crypto::client_config_builder();
    let mut tls = if is(roots, atoms::undefined()) {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Unverified(trevrpc::crypto::provider())))
            .with_no_client_auth()
    } else {
        let certificates = roots
            .decode::<Vec<Term<'_>>>()?
            .into_iter()
            .map(|certificate| iodata(certificate).map(CertificateDer::from))
            .collect::<NifResult<Vec<_>>>()?;
        let mut store = rustls::RootCertStore::empty();
        let (added, _) = store.add_parsable_certificates(certificates);
        if added == 0 {
            return Ok(env.error_tuple(atoms::no_certificate()));
        }
        builder.with_root_certificates(store).with_no_client_auth()
    };
    let store = Arc::new(SessionStore {
        sessions: ClientSessionMemoryCache::new(4),
        tickets: AtomicU64::new(0),
    });
    tls.resumption = Resumption::store(Arc::<SessionStore>::clone(&store));
    Ok((atoms::ok(), ResourceArc::new(Sessions { tls, store })).encode(env))
}

/// How many session tickets arrived so far.
#[rustler::nif]
fn sessions_tickets(sessions: ResourceArc<Sessions>) -> u64 {
    sessions.store.tickets.load(Ordering::Acquire)
}

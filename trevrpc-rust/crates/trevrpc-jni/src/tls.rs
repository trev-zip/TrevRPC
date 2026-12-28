//! Server certificates, which the platform verifies: on Android that takes the application's
//! network security configuration and the user's certificates into account. And the TLS sessions that
//! QUIC connections resume.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

use jni::Env;
use jni::objects::{Global, JObject};
use quinn::rustls;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{
    ClientSessionStore, Resumption, Tls12ClientSessionValue, Tls13ClientSessionValue,
    verify_server_name,
};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, NamedGroup, SignatureScheme};
use trevrpc_binding::{Waiters, lock};

use crate::java;

/// The client configurations for QUIC and for `QMux` over TLS of a channel whose servers `verifier`, a
/// `ServerVerifier`, judges.
pub fn configs(
    env: &Env<'_>,
    verifier: &JObject<'_>,
    sessions: &Arc<Sessions>,
) -> jni::errors::Result<(ClientConfig, ClientConfig)> {
    // QMux over TLS resumes no sessions: a ticket from it is none for QUIC.
    let mut tcp = sessions.config(env, verifier)?;
    tcp.resumption = Resumption::disabled();
    let mut quic = tcp.clone();
    quic.resumption = Resumption::store(Arc::<Sessions>::clone(sessions));
    Ok((quic, tcp))
}

/// The most sessions that are kept, the newest ones.
const MAX_SESSIONS: usize = 32;

#[derive(Default)]
struct Held {
    /// The newest last. Each goes to one connection, as a server may accept a ticket once.
    tickets: VecDeque<(ServerName<'static>, Tls13ClientSessionValue)>,
    /// The key exchange group each server chose, which spares the next handshake a round trip.
    groups: HashMap<ServerName<'static>, NamedGroup>,
    /// The `SignalCallback`s to call once there is a session, by the numbers of the waits.
    waiters: Waiters<(i64, Global<JObject<'static>>)>,
    /// The number of the last wait.
    waits: i64,
}

type Verifier = Global<JObject<'static>>;

/// TLS sessions for QUIC connections to resume.
#[derive(Default)]
pub struct Sessions {
    held: Mutex<Held>,
    /// The configuration for each `ServerVerifier`: rustls resumes a session only with the one that it
    /// comes from.
    configs: Mutex<Vec<(Arc<Verifier>, ClientConfig)>>,
}

impl Sessions {
    fn config(&self, env: &Env<'_>, verifier: &JObject<'_>) -> jni::errors::Result<ClientConfig> {
        let mut configs = lock(&self.configs);
        for (known, config) in configs.iter() {
            if env.is_same_object(known.as_ref(), verifier)? {
                return Ok(config.clone());
            }
        }
        let verifier = Arc::new(env.new_global_ref(verifier)?);
        let config = trevrpc::crypto::client_config_builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Platform(Arc::clone(&verifier))))
            .with_no_client_auth();
        configs.push((verifier, config.clone()));
        Ok(config)
    }

    /// Calls `callback`, a `SignalCallback`, once there is a session or the store is closed, and
    /// returns the number of the wait, or none when that is so already.
    pub fn wait(&self, callback: Global<JObject<'static>>) -> Option<i64> {
        let mut held = lock(&self.held);
        held.waits = held.waits.saturating_add(1);
        let (there, wait) = (!held.tickets.is_empty(), held.waits);
        match held.waiters.wait(there, (wait, callback)) {
            Some(_) => None,
            None => Some(wait),
        }
    }

    /// Forgets a wait that was given up.
    pub fn forget(&self, wait: i64) {
        lock(&self.held)
            .waiters
            .forget(|(number, _)| *number == wait);
    }

    /// Ends every wait. Channels that still use the store go on.
    pub fn close(&self) {
        let waiters = lock(&self.held).waiters.close();
        wake(&waiters);
    }
}

/// Calls the `SignalCallback`s of `waiters`.
fn wake(waiters: &[(i64, Global<JObject<'static>>)]) {
    for (_, callback) in waiters {
        java::wake(callback);
    }
}

impl fmt::Debug for Sessions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sessions")
    }
}

/// QUIC has TLS 1.3 only, so the TLS 1.2 half keeps nothing.
impl ClientSessionStore for Sessions {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: NamedGroup) {
        lock(&self.held).groups.insert(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<NamedGroup> {
        lock(&self.held).groups.get(server_name).copied()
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
        let waiters = {
            let mut held = lock(&self.held);
            if held.tickets.len() == MAX_SESSIONS {
                held.tickets.pop_front();
            }
            held.tickets.push_back((server_name, value));
            held.waiters.take()
        };
        wake(&waiters);
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        let mut held = lock(&self.held);
        let newest = held
            .tickets
            .iter()
            .rposition(|(name, _)| name == server_name)?;
        held.tickets.remove(newest).map(|(_, ticket)| ticket)
    }
}

struct Platform(Arc<Verifier>);

impl fmt::Debug for Platform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Platform")
    }
}

impl ServerCertVerifier for Platform {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // The platform's trust managers judge the chain, but not whose name is on it.
        verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;
        let chain: Vec<&[u8]> = std::iter::once(end_entity)
            .chain(intermediates)
            .map(AsRef::as_ref)
            .collect();
        match java::verify(&self.0, &chain, &server_name.to_str()) {
            Ok(None) => Ok(ServerCertVerified::assertion()),
            Ok(Some(problem)) => Err(CertificateError::Other(rustls::OtherError(Arc::new(
                Untrusted(problem),
            )))
            .into()),
            Err(error) => Err(rustls::Error::General(format!(
                "the platform could not verify the certificate: {error}"
            ))),
        }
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

/// Why the platform does not trust a certificate.
struct Untrusted(String);

/// rustls prints errors of others so.
impl fmt::Debug for Untrusted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for Untrusted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the platform does not trust the certificate: {}", self.0)
    }
}

impl std::error::Error for Untrusted {}

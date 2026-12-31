//! How the test servers verify the certificates of their clients.
//!
//! The library's unit tests include this file by path, so it uses nothing else of `tests/support`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use quinn::rustls::client::danger::HandshakeSignatureValid;
use quinn::rustls::pki_types::{CertificateDer, UnixTime};
use quinn::rustls::server::WebPkiClientVerifier;
use quinn::rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use quinn::rustls::{
    DigitallySignedStruct, DistinguishedName, Error, RootCertStore, SignatureScheme,
};
use rcgen::{
    CertificateRevocationListParams, Issuer, KeyIdMethod, KeyPair, RevokedCertParams, SerialNumber,
    date_time_ymd,
};

/// Asks another verifier, which can be replaced while servers use this one, and counts what it is
/// asked.
#[derive(Debug)]
pub struct ClientVerifier {
    current: Mutex<Arc<dyn ClientCertVerifier>>,
    /// Certificates verified.
    verified: AtomicUsize,
    /// Handshakes signed with the key of a verified certificate, which are the full ones.
    signed: AtomicUsize,
}

impl ClientVerifier {
    pub fn new(verifier: Arc<dyn ClientCertVerifier>) -> Arc<Self> {
        Arc::new(Self {
            current: Mutex::new(verifier),
            verified: AtomicUsize::new(0),
            signed: AtomicUsize::new(0),
        })
    }

    pub fn replace(&self, verifier: Arc<dyn ClientCertVerifier>) {
        *self.current.lock().unwrap_or_else(PoisonError::into_inner) = verifier;
    }

    /// How many times the server asked whether a client's certificate is good.
    pub fn verified(&self) -> usize {
        self.verified.load(Ordering::SeqCst)
    }

    /// How many clients the server let in with a full handshake.
    pub fn full_handshakes(&self) -> usize {
        self.signed.load(Ordering::SeqCst)
    }

    fn current(&self) -> Arc<dyn ClientCertVerifier> {
        Arc::clone(&self.current.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl ClientCertVerifier for ClientVerifier {
    fn client_auth_mandatory(&self) -> bool {
        self.current().client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.verified.fetch_add(1, Ordering::SeqCst);
        self.current()
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signed.fetch_add(1, Ordering::SeqCst);
        self.current().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.signed.fetch_add(1, Ordering::SeqCst);
        self.current().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.current().supported_verify_schemes()
    }
}

/// Has the certificates that `issuer` gave out with the serial numbers `revoked` refused.
pub fn revoking(
    roots: RootCertStore,
    issuer: &Issuer<'static, KeyPair>,
    revoked: &[u64],
) -> Result<Arc<dyn ClientCertVerifier>, Box<dyn std::error::Error + Send + Sync>> {
    let list = CertificateRevocationListParams {
        this_update: date_time_ymd(2020, 1, 1),
        next_update: date_time_ymd(2100, 1, 1),
        crl_number: SerialNumber::from(1),
        issuing_distribution_point: None,
        revoked_certs: revoked
            .iter()
            .map(|&serial| RevokedCertParams {
                serial_number: SerialNumber::from(serial),
                revocation_time: date_time_ymd(2020, 1, 1),
                reason_code: None,
                invalidity_date: None,
            })
            .collect(),
        key_identifier_method: KeyIdMethod::Sha256,
    };
    Ok(
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), trevrpc::crypto::provider())
            .with_crls([list.signed_by(issuer)?.into()])
            .only_check_end_entity_revocation()
            .build()?,
    )
}

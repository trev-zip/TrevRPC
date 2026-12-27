//! TLS: whom a client trusts and what a server presents.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use quinn::rustls;
use rustls::client::Resumption;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use trevrpc::Status;

use crate::runtime::lock;

/// Whom a channel trusts, and what it presents.
#[derive(Clone, PartialEq, Eq)]
pub struct Trust {
    pub verify: Verify,
    /// The client's certificate chain and private key.
    pub identity: Option<(Vec<u8>, Vec<u8>)>,
}

#[derive(Clone, PartialEq, Eq)]
pub enum Verify {
    /// Servers with a certificate from one of these roots, besides Mozilla's if `mozilla`.
    Roots { mozilla: bool, extra: Vec<Vec<u8>> },
    /// Servers with a certificate that has one of these SHA-256 hashes, whoever issued it.
    Hashes(Vec<Vec<u8>>),
    /// Every server, unverified.
    Anyone,
}

/// How many configurations [`Trust::config`] keeps.
const CONFIGS: usize = 16;

/// The configurations of QUIC and of `QMux` over TLS. Each resumes its own sessions, as a session of
/// one is none for the other.
#[derive(Clone)]
pub struct Configs {
    pub quic: ClientConfig,
    pub tcp: ClientConfig,
}

impl Trust {
    /// The configurations of channels that trust so.
    ///
    /// Channels that trust the same share them, and with them their TLS sessions, so that a new
    /// channel to a server resumes the last one's. A session never moves to a channel that trusts
    /// others: rustls resumes one only with the very verifier that verified it.
    pub fn config(self) -> Result<Configs, Status> {
        static IN_USE: Mutex<VecDeque<(Trust, Configs)>> = Mutex::new(VecDeque::new());
        if let Some((_, configs)) = lock(&IN_USE).iter().find(|(trust, _)| *trust == self) {
            return Ok(configs.clone());
        }
        let quic = self.new_config()?;
        let mut tcp = quic.clone();
        tcp.resumption = Resumption::default();
        let configs = Configs { quic, tcp };
        let mut in_use = lock(&IN_USE);
        if in_use.len() >= CONFIGS {
            in_use.pop_front();
        }
        in_use.push_back((self, configs.clone()));
        drop(in_use);
        Ok(configs)
    }

    fn new_config(&self) -> Result<ClientConfig, Status> {
        let builder = trevrpc::crypto::client_config_builder();
        let builder = match &self.verify {
            Verify::Roots { mozilla, extra } => {
                let mut roots = RootCertStore::empty();
                if *mozilla {
                    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                }
                for certificate in extra {
                    for certificate in certificates(certificate)? {
                        roots.add(certificate).map_err(|error| {
                            Status::invalid_argument(format!("invalid CA certificate: {error}"))
                        })?;
                    }
                }
                if roots.is_empty() {
                    return Err(Status::invalid_argument("no CA certificates to trust"));
                }
                builder.with_root_certificates(roots)
            }
            verify => builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(Unchained {
                    hashes: match verify {
                        Verify::Hashes(hashes) => Some(hashes.clone()),
                        _ => None,
                    },
                })),
        };
        let Some((chain, key)) = &self.identity else {
            return Ok(builder.with_no_client_auth());
        };
        builder
            .with_client_auth_cert(certificates(chain)?, private_key(key)?)
            .map_err(|error| {
                Status::invalid_argument(format!("invalid client certificate: {error}"))
            })
    }
}

/// Certificates, in PEM or one in DER.
fn certificates(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, Status> {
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
fn private_key(bytes: &[u8]) -> Result<PrivateKeyDer<'static>, Status> {
    let key = if is_pem(bytes) {
        PrivateKeyDer::from_pem_slice(bytes).map_err(|error| error.to_string())
    } else {
        PrivateKeyDer::try_from(bytes.to_vec()).map_err(str::to_owned)
    };
    key.map_err(|error| Status::invalid_argument(format!("invalid private key: {error}")))
}

fn is_pem(bytes: &[u8]) -> bool {
    bytes.windows(11).any(|window| window == b"-----BEGIN ")
}

/// Accepts certificates without a chain to a root: those with one of `hashes`, or all. The
/// handshake's signatures are still checked, so the server holds the key of the certificate it shows.
#[derive(Debug)]
struct Unchained {
    hashes: Option<Vec<Vec<u8>>>,
}

impl ServerCertVerifier for Unchained {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let trusted = self.hashes.as_ref().is_none_or(|hashes| {
            let hash = trevrpc::crypto::sha256(end_entity);
            hashes.iter().any(|trusted| *trusted == hash)
        });
        if trusted {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(CertificateError::ApplicationVerificationFailure.into())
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

/// The certificate a server presents, which can be replaced while it serves.
#[derive(Debug)]
pub struct Identity(Mutex<Arc<CertifiedKey>>);

impl Identity {
    pub fn new(chain: &[u8], key: &[u8]) -> Result<Self, Status> {
        certified_key(chain, key).map(|key| Self(Mutex::new(key)))
    }

    /// Presents another certificate to the clients that connect from now on.
    pub fn replace(&self, chain: &[u8], key: &[u8]) -> Result<(), Status> {
        let certified = certified_key(chain, key)?;
        *lock(&self.0) = certified;
        Ok(())
    }
}

impl ResolvesServerCert for Identity {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&lock(&self.0)))
    }
}

fn certified_key(chain: &[u8], key: &[u8]) -> Result<Arc<CertifiedKey>, Status> {
    let provider = trevrpc::crypto::provider();
    CertifiedKey::from_der(certificates(chain)?, private_key(key)?, &provider)
        .map(Arc::new)
        .map_err(|error| Status::invalid_argument(format!("invalid certificate: {error}")))
}

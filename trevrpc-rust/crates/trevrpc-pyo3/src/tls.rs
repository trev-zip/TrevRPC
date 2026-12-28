//! TLS: whom a channel trusts, and the sessions Python holds.

use std::sync::Arc;

use pyo3::prelude::*;
use quinn::rustls;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use trevrpc::{Error, Status};
use trevrpc_binding::Configs;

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

impl Trust {
    /// The client configuration of channels that trust so, which they share.
    pub fn config(self) -> Result<ClientConfig, Error> {
        static CONFIGS: Configs<Trust> = Configs::new();
        CONFIGS.get(self, Self::new_config)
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

/// A TLS session that a QUIC connection can resume.
#[pyclass(frozen)]
pub struct Session(pub trevrpc_binding::Session);

#[pymethods]
impl Session {
    /// The server name the session is for.
    #[getter]
    fn server_name(&self) -> String {
        self.0.server_name()
    }

    fn __repr__(&self) -> String {
        format!("<trevrpc.Session for {}>", self.0.server_name())
    }
}

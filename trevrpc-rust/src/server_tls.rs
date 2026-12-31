//! The TLS configuration of a server that has its verifier asked about resumed clients too.

use std::sync::Arc;

use quinn::rustls::server::WantsServerCert;
use quinn::rustls::server::danger::ClientCertVerifier;
use quinn::rustls::{ConfigBuilder, Error, ServerConfig, WantsVerifier};

/// The TLS configuration of a server, as [`Server::quic_config`] and [`Server::tcp_tls_config`] take
/// it: rustls's [`ServerConfig`], or one whose verifier is asked again when a client resumes a session.
///
/// rustls asks the [`ClientCertVerifier`] of a `ServerConfig` in full handshakes only. A client that
/// has connected once can then go on resuming TLS sessions, also with 0-RTT early data, after its
/// certificate was revoked: until the certificate expires, or the server has lost its sessions. With
/// [`ServerTlsConfig::with_client_cert_verifier`], a session is resumed only if the verifier accepts
/// the client now. Use it for a verifier that may refuse a client that it accepted before, such as one
/// with revocation lists:
///
/// ```
/// use quinn::rustls::RootCertStore;
/// use quinn::rustls::pki_types::{CertificateDer, CertificateRevocationListDer, PrivateKeyDer};
/// use quinn::rustls::server::WebPkiClientVerifier;
/// use trevrpc::ServerTlsConfig;
///
/// fn tls(
///     authorities: RootCertStore,
///     revoked: Vec<CertificateRevocationListDer<'static>>,
///     certificates: Vec<CertificateDer<'static>>,
///     key: PrivateKeyDer<'static>,
/// ) -> Result<ServerTlsConfig, Box<dyn std::error::Error>> {
///     let verifier = WebPkiClientVerifier::builder_with_provider(
///         authorities.into(),
///         trevrpc::crypto::provider(),
///     )
///     .with_crls(revoked)
///     .build()?;
///     let builder = trevrpc::crypto::server_config_builder();
///     Ok(ServerTlsConfig::with_client_cert_verifier(builder, verifier, |builder| {
///         builder.with_single_cert(certificates, key)
///     })?)
/// }
/// ```
///
/// # Updating the verifier
///
/// Lists change while a server runs. Either way, clients that connect from then on are held to the new
/// ones, whether or not they resume a session:
///
/// - Give the server a `ClientCertVerifier` of your own that asks another one, and replace that. This
///   is the only way for the TCP listener, whose configuration can't be replaced while it serves.
/// - Make a new `ServerTlsConfig`, and give what [`Server::quic_config`] makes of it to
///   [`quinn::Endpoint::set_server_config`]. It may share the `session_storage` or the `ticketer` of
///   the last one.
///
/// A connection that is open stays open. An [`Authorizer`](crate::server::Authorizer) is asked about
/// each call, so one that checks its
/// [`client_certificates`](crate::server::AuthorizationRequest::client_certificates) ends the access of
/// connected clients too.
///
/// # What it costs
///
/// Each resumption then verifies the client's certificates as a full handshake does, with the
/// signatures on them. A `ServerConfig` that is passed as it is has none of that: the server checks
/// only the dates of the certificates, as [`Server::quic_config`] says.
///
/// [`Server::quic_config`]: crate::server::Server::quic_config
/// [`Server::tcp_tls_config`]: crate::server::Server::tcp_tls_config
#[derive(Clone, Debug)]
pub struct ServerTlsConfig {
    config: ServerConfig,
    /// Who is asked about clients that resume a session.
    verifier: Option<Arc<dyn ClientCertVerifier>>,
}

impl ServerTlsConfig {
    /// A configuration that asks `verifier` about every client, in full handshakes and when it
    /// resumes a session.
    ///
    /// `builder` is one such as [`crypto::server_config_builder`](crate::crypto::server_config_builder)
    /// returns. `finish` gets it with the verifier set, and returns the configuration, with everything
    /// else that it needs, such as a `session_storage` or a `ticketer` of your own.
    ///
    /// A client resumes its session only if
    ///
    /// - the verifier accepts the certificates that the client sent when the session began, or its raw
    ///   public key, now, by the `time_provider` of the configuration, and
    /// - the certificates are valid, as [`Server::quic_config`](crate::server::Server::quic_config) has
    ///   it for every server.
    ///
    /// A client without a certificate resumes its session unless the verifier has come to require one.
    /// Any other client gets a full handshake, in which the verifier decides, and none of its 0-RTT
    /// early data is accepted.
    ///
    /// The verifier is called during the handshake, so it must not block.
    ///
    /// # Errors
    ///
    /// Those of `finish`.
    pub fn with_client_cert_verifier(
        builder: ConfigBuilder<ServerConfig, WantsVerifier>,
        verifier: Arc<dyn ClientCertVerifier>,
        finish: impl FnOnce(ConfigBuilder<ServerConfig, WantsServerCert>) -> Result<ServerConfig, Error>,
    ) -> Result<Self, Error> {
        let config = finish(builder.with_client_cert_verifier(Arc::clone(&verifier)))?;
        Ok(Self {
            config,
            verifier: Some(verifier),
        })
    }

    /// The configuration, and who is asked about clients that resume a session.
    pub(crate) fn into_parts(self) -> (ServerConfig, Option<Arc<dyn ClientCertVerifier>>) {
        (self.config, self.verifier)
    }
}

impl From<ServerConfig> for ServerTlsConfig {
    /// A configuration whose verifier, if it has one, is asked in full handshakes only.
    fn from(config: ServerConfig) -> Self {
        Self {
            config,
            verifier: None,
        }
    }
}

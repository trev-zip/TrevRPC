//! The certificates that clients present to a server, as its calls and HTTP requests see them.

use std::ops::Deref;
use std::sync::Arc;

use quinn::rustls::pki_types::CertificateDer;

/// The certificate chain that a client presented in its TLS handshake and that the server's
/// [`ClientCertVerifier`](quinn::rustls::server::danger::ClientCertVerifier) accepted, in DER, with
/// the client's own certificate first. It is empty for a client without a certificate, and on a
/// server that does not ask for one. If the verifier wants raw public keys (RFC 7250), it has the
/// client's `SubjectPublicKeyInfo` in place of a certificate.
///
/// Only the first certificate says who the client is. The client may send any others along with it,
/// whether or not the verifier needed them to get to an authority, so authorize by the first alone:
///
/// ```
/// use quinn::rustls::client::verify_server_name;
/// use quinn::rustls::pki_types::ServerName;
/// use quinn::rustls::server::ParsedCertificate;
/// use trevrpc::Status;
/// use trevrpc::server::{AuthorizationRequest, Authorizer};
///
/// /// Lets in the client whose certificate is for this name only.
/// struct Only(ServerName<'static>);
///
/// #[trevrpc::async_trait]
/// impl Authorizer for Only {
///     async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
///         let Some(certificate) = request.client_certificates.first() else {
///             return Err(Status::unauthenticated("a client certificate is required"));
///         };
///         ParsedCertificate::try_from(certificate)
///             .and_then(|certificate| verify_server_name(&certificate, &self.0))
///             .map_err(|_| Status::permission_denied("this client may not call this"))
///     }
/// }
/// ```
///
/// The calls of a connection share the chain, so cloning it copies no certificate.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientCertificates(Option<Arc<Vec<CertificateDer<'static>>>>);

impl ClientCertificates {
    /// The certificates of the client of a QUIC connection to a server. The TLS session has those of
    /// a resumed one from the start, and the others once the handshake completed.
    pub(crate) fn of_quic(connection: &quinn::Connection) -> Self {
        connection
            .peer_identity()
            .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
            .map_or_else(Self::default, |certificates| Self::from(*certificates))
    }

    /// The certificates of the client of a TLS connection to a server, whose handshake completed.
    pub(crate) fn of_tls(connection: &quinn::rustls::ServerConnection) -> Self {
        connection
            .peer_certificates()
            .map_or_else(Self::default, |certificates| {
                Self::from(certificates.to_vec())
            })
    }
}

impl Deref for ClientCertificates {
    type Target = [CertificateDer<'static>];

    fn deref(&self) -> &Self::Target {
        self.0.as_deref().map_or(&[], Vec::as_slice)
    }
}

impl From<Vec<CertificateDer<'static>>> for ClientCertificates {
    /// A chain of `certificates`, for tests of handlers; see
    /// [`RequestContext::with_client_certificates`](crate::server::RequestContext::with_client_certificates).
    fn from(certificates: Vec<CertificateDer<'static>>) -> Self {
        Self((!certificates.is_empty()).then(|| Arc::new(certificates)))
    }
}

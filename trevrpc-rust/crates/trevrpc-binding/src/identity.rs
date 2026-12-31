//! The TLS of servers: the certificates they present, by server name, those that answer an ACME
//! certificate authority, and which clients they accept.

use std::collections::HashMap;
use std::iter;
use std::sync::{Arc, Mutex};

use quinn::rustls::client::verify_server_name;
use quinn::rustls::pki_types::{CertificateDer, DnsName, PrivateKeyDer, ServerName};
use quinn::rustls::server::danger::ClientCertVerifier;
use quinn::rustls::server::{
    ClientHello, ParsedCertificate, ResolvesServerCert, WebPkiClientVerifier,
};
use quinn::rustls::sign::CertifiedKey;
use quinn::rustls::{RootCertStore, ServerConfig};
use trevrpc::Status;
#[cfg(feature = "dev-certificate")]
use trevrpc::server::DevelopmentCertificate;

use crate::{certificates, lock, private_key};

/// The TLS application protocol of the ACME TLS-ALPN-01 challenge (RFC 8737). A TCP listener offers it
/// if its configuration lists it.
pub const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";

/// Whether a handshake is a TLS-ALPN-01 challenge, which offers its protocol alone (RFC 8737,
/// Section 3).
#[must_use]
pub fn is_acme_challenge(hello: &ClientHello<'_>) -> bool {
    hello
        .alpn()
        .is_some_and(|protocols| protocols.eq(iter::once(ACME_TLS_ALPN)))
}

/// The certificate that answers a TLS-ALPN-01 challenge, with its private key.
///
/// It has a critical extension with what the certificate authority looks for (RFC 8737, Section 3).
/// That keeps rustls from reading it, and so from checking that the two match as it does for others:
/// this looks for the public key in the certificate instead.
///
/// # Errors
///
/// `INVALID_ARGUMENT` when the key is invalid or not that of the certificate.
pub fn challenge_key(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<CertifiedKey, Status> {
    let key = trevrpc::crypto::provider()
        .key_provider
        .load_private_key(key)
        .map_err(|error| Status::invalid_argument(format!("invalid private key: {error}")))?;
    let has = |public: &[u8]| {
        let certificate = chain.first().map_or(&[][..], AsRef::as_ref);
        certificate
            .windows(public.len())
            .any(|window| window == public)
    };
    if key.public_key().is_some_and(|public| !has(public.as_ref())) {
        return Err(Status::invalid_argument(
            "the private key is not that of the certificate",
        ));
    }
    Ok(CertifiedKey::new(chain, key))
}

/// Which clients a server accepts by their certificate: everyone by default, whom it then does not
/// ask for one.
#[derive(Clone, Debug, Default)]
pub struct ClientAuth(Option<Arc<dyn ClientCertVerifier>>);

impl ClientAuth {
    /// Asks clients for a certificate that one of `authorities` issued, each of which is certificates
    /// in PEM or one in DER. A client without one is refused if `required`, and one with another is
    /// refused either way.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` when there is no authority, or an invalid one.
    pub fn new(
        authorities: impl IntoIterator<Item = impl AsRef<[u8]>>,
        required: bool,
    ) -> Result<Self, Status> {
        let invalid = |error: &dyn std::fmt::Display| {
            Status::invalid_argument(format!("invalid client CA certificate: {error}"))
        };
        let mut roots = RootCertStore::empty();
        for authority in authorities {
            for certificate in certificates(authority.as_ref())? {
                roots.add(certificate).map_err(|error| invalid(&error))?;
            }
        }
        if roots.is_empty() {
            return Err(Status::invalid_argument(
                "no CA certificates to verify clients with",
            ));
        }
        let builder =
            WebPkiClientVerifier::builder_with_provider(roots.into(), trevrpc::crypto::provider());
        let builder = if required {
            builder
        } else {
            builder.allow_unauthenticated()
        };
        let verifier = builder.build().map_err(|error| invalid(&error))?;
        Ok(Self(Some(verifier)))
    }

    /// The TLS configuration of a server that accepts these clients and presents what `resolver` says.
    #[must_use]
    pub fn server_config(&self, resolver: Arc<dyn ResolvesServerCert>) -> ServerConfig {
        let builder = trevrpc::crypto::server_config_builder();
        match &self.0 {
            Some(verifier) => builder.with_client_cert_verifier(Arc::clone(verifier)),
            None => builder.with_no_client_auth(),
        }
        .with_cert_resolver(resolver)
    }
}

/// Whether `certificate`, in DER, is for `name`, a DNS name or an IP address, by its subject alternative
/// names. It does not verify the certificate: this is for languages without a library that reads one, to
/// tell the clients apart that a [`ClientAuth`] verified.
#[must_use]
pub fn certificate_is_for(certificate: &[u8], name: &str) -> bool {
    let Ok(name) = ServerName::try_from(name) else {
        return false;
    };
    ParsedCertificate::try_from(&CertificateDer::from(certificate))
        .and_then(|certificate| verify_server_name(&certificate, &name))
        .is_ok()
}

/// The certificates of a server: some for a server name each, and one for every client that asks for
/// another name or for none.
#[derive(Debug)]
pub struct Certificates {
    default: Arc<CertifiedKey>,
    named: HashMap<String, Arc<CertifiedKey>>,
    /// Those of wildcard names, by what follows the `*.`.
    wildcards: HashMap<String, Arc<CertifiedKey>>,
}

impl Certificates {
    /// The certificate `chain`, in PEM or DER, whose private key is `key`, for every client.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` when they are invalid or do not match.
    pub fn new(chain: &[u8], key: &[u8]) -> Result<Self, Status> {
        Ok(Self {
            default: certified_key(chain, key)?,
            named: HashMap::new(),
            wildcards: HashMap::new(),
        })
    }

    /// Has another certificate for the clients that ask for the server name `name`: a DNS name, or
    /// one such as `*.example.com` for all names with one label in place of the `*` that have none of
    /// their own.
    ///
    /// # Errors
    ///
    /// As [`Self::new`], and `INVALID_ARGUMENT` when `name` is no such name or has a certificate
    /// already.
    pub fn with_name(mut self, name: &str, chain: &[u8], key: &[u8]) -> Result<Self, Status> {
        let (names, bare) = match name.strip_prefix("*.") {
            Some(parent) => (&mut self.wildcards, parent),
            None => (&mut self.named, name),
        };
        let bare = server_name(bare)
            .ok_or_else(|| Status::invalid_argument(format!("{name:?} is not a DNS name")))?;
        let certified = certified_key(chain, key).map_err(|status| {
            Status::invalid_argument(format!("{name:?}: {}", status.message()))
        })?;
        if names.insert(bare, certified).is_some() {
            return Err(Status::invalid_argument(format!(
                "{name:?} has two certificates"
            )));
        }
        Ok(self)
    }

    /// The certificate for a server name as rustls has it, in lower case.
    fn of(&self, name: Option<&str>) -> &Arc<CertifiedKey> {
        name.and_then(|name| {
            self.named.get(name).or_else(|| {
                let (_, parent) = name.split_once('.')?;
                self.wildcards.get(parent)
            })
        })
        .unwrap_or(&self.default)
    }
}

/// What a server presents, which can be replaced while it serves: its certificates, and those that
/// answer the TLS-ALPN-01 challenges of an ACME certificate authority. No handshake waits for the
/// other language.
///
/// The default has no certificate yet, and fails every handshake but those of challenges.
#[derive(Debug, Default)]
pub struct Identity {
    certificates: Mutex<Option<Arc<Certificates>>>,
    /// By the server name that they prove the server to have.
    challenges: Mutex<HashMap<String, Arc<CertifiedKey>>>,
}

impl From<Certificates> for Identity {
    fn from(certificates: Certificates) -> Self {
        Self {
            certificates: Mutex::new(Some(Arc::new(certificates))),
            challenges: Mutex::default(),
        }
    }
}

impl Identity {
    /// The certificate `chain`, in PEM or DER, whose private key is `key`, for every client.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` when they are invalid or do not match.
    pub fn new(chain: &[u8], key: &[u8]) -> Result<Self, Status> {
        Certificates::new(chain, key).map(Self::from)
    }

    /// Presents another certificate to the clients that connect from now on, in place of all that it
    /// has.
    ///
    /// # Errors
    ///
    /// As [`Self::new`], and then the last ones stay.
    pub fn replace(&self, chain: &[u8], key: &[u8]) -> Result<(), Status> {
        self.present(Certificates::new(chain, key)?);
        Ok(())
    }

    /// Presents `certificates` to the clients that connect from now on, in place of all that it has.
    pub fn present(&self, certificates: Certificates) {
        *lock(&self.certificates) = Some(Arc::new(certificates));
    }

    /// Answers the TLS-ALPN-01 challenges for the server name `name` with the certificate `chain` from
    /// now on, until [`Self::remove_challenge`]. Only connections that offer the protocol of the
    /// challenge alone see it.
    ///
    /// # Errors
    ///
    /// As [`Self::new`], and `INVALID_ARGUMENT` when `name` is not a DNS name.
    pub fn set_challenge(&self, name: &str, chain: &[u8], key: &[u8]) -> Result<(), Status> {
        let bare = server_name(name)
            .ok_or_else(|| Status::invalid_argument(format!("{name:?} is not a DNS name")))?;
        let certified = challenge_key(certificates(chain)?, private_key(key)?)?;
        lock(&self.challenges).insert(bare, Arc::new(certified));
        Ok(())
    }

    /// Fails the challenges for the server name `name` again, as those for every name without a
    /// certificate for them.
    pub fn remove_challenge(&self, name: &str) {
        if let Some(name) = server_name(name) {
            lock(&self.challenges).remove(&name);
        }
    }

    /// The TLS configuration for the QUIC side of a server that presents it to `clients`, or for a TCP
    /// listener that answers no challenges.
    #[must_use]
    pub fn server_config(self: &Arc<Self>, clients: &ClientAuth) -> ServerConfig {
        clients.server_config(Arc::<Self>::clone(self))
    }

    /// The TLS configuration for a TCP listener, which answers challenges. Certificate authorities
    /// validate them over TCP only.
    ///
    /// The certificate authority has no certificate for `clients` that need one. With TLS 1.3 it has
    /// seen the challenge's certificate by the time it is refused for that.
    #[must_use]
    pub fn tcp_server_config(self: &Arc<Self>, clients: &ClientAuth) -> ServerConfig {
        let mut config = clients.server_config(Arc::new(Challenged(Arc::clone(self))));
        config.alpn_protocols.push(ACME_TLS_ALPN.to_vec());
        config
    }
}

impl ResolvesServerCert for Identity {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let certificates = lock(&self.certificates).clone()?;
        Some(Arc::clone(certificates.of(hello.server_name())))
    }
}

/// An identity that answers challenges too.
#[derive(Debug)]
struct Challenged(Arc<Identity>);

impl ResolvesServerCert for Challenged {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        if is_acme_challenge(&hello) {
            return lock(&self.0.challenges).get(hello.server_name()?).cloned();
        }
        self.0.resolve(hello)
    }
}

/// What a server presents: its own certificates, or one for local development.
#[cfg(feature = "dev-certificate")]
#[derive(Clone)]
pub enum Presented {
    Identity(Arc<Identity>),
    Development(DevelopmentCertificate),
}

#[cfg(feature = "dev-certificate")]
impl Presented {
    /// The TLS configurations for QUIC and for the TCP listener of a server that accepts `clients`.
    /// The latter answers ACME challenges, unless it is for a development certificate.
    #[must_use]
    pub fn configs(&self, clients: &ClientAuth) -> [ServerConfig; 2] {
        match self {
            Self::Identity(identity) => [
                identity.server_config(clients),
                identity.tcp_server_config(clients),
            ],
            Self::Development(certificate) => {
                [(); 2].map(|()| clients.server_config(Arc::new(certificate.clone())))
            }
        }
    }

    /// The certificates that can be replaced.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` for a development certificate, which replaces itself.
    pub fn identity(&self) -> Result<&Arc<Identity>, Status> {
        match self {
            Self::Identity(identity) => Ok(identity),
            Self::Development(_) => Err(Status::invalid_argument(
                "the server has a development certificate",
            )),
        }
    }
}

/// A DNS name as clients ask for it: in lower case, and without the dot at the end.
fn server_name(name: &str) -> Option<String> {
    let name = name.strip_suffix('.').unwrap_or(name);
    let name = DnsName::try_from(name).ok()?;
    Some(name.as_ref().to_ascii_lowercase())
}

fn certified_key(chain: &[u8], key: &[u8]) -> Result<Arc<CertifiedKey>, Status> {
    let provider = trevrpc::crypto::provider();
    CertifiedKey::from_der(certificates(chain)?, private_key(key)?, &provider)
        .map(Arc::new)
        .map_err(|error| Status::invalid_argument(format!("invalid certificate: {error}")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use quinn::rustls::client::Resumption;
    use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
    use quinn::rustls::{
        self, ClientConfig, ClientConnection, HandshakeKind, ServerConfig, ServerConnection,
    };
    use rcgen::{BasicConstraints, CertificateParams, CustomExtension, IsCa, Issuer, KeyPair};
    use trevrpc::Code;

    use super::{ACME_TLS_ALPN, Certificates, ClientAuth, Identity};

    const QMUX: &[u8] = b"qmux";

    struct Issued {
        chain: String,
        key: String,
        der: CertificateDer<'static>,
    }

    /// A certificate for `name`, which signed itself.
    fn issued(name: &str) -> Issued {
        let certified = rcgen::generate_simple_self_signed([name.to_owned()]).unwrap();
        Issued {
            chain: certified.cert.pem(),
            key: certified.signing_key.serialize_pem(),
            der: certified.cert.into(),
        }
    }

    /// What an ACME client answers a challenge for `name` with.
    fn challenge(name: &str) -> Issued {
        let mut params = CertificateParams::new([name.to_owned()]).unwrap();
        params.custom_extensions = vec![CustomExtension::new_acme_identifier(&[7; 32])];
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        Issued {
            chain: certificate.pem(),
            key: key.serialize_pem(),
            der: certificate.into(),
        }
    }

    /// An authority, in PEM, and the certificate and key of a client that it issued.
    struct Authority {
        pem: String,
        client: (CertificateDer<'static>, PrivateKeyDer<'static>),
    }

    fn authority() -> Authority {
        let mut params = CertificateParams::new([]).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let root = params.self_signed(&key).unwrap();
        let issuer = Issuer::new(params, key);
        let key = KeyPair::generate().unwrap();
        let client = CertificateParams::new(["client".to_owned()]).unwrap();
        let client = client.signed_by(&key, &issuer).unwrap();
        Authority {
            pem: root.pem(),
            client: (
                client.into(),
                PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            ),
        }
    }

    fn identity(default: &Issued) -> Arc<Identity> {
        Arc::new(Identity::new(default.chain.as_bytes(), default.key.as_bytes()).unwrap())
    }

    /// Trusts every server, as these tests look at what one presents.
    #[derive(Debug)]
    struct Anyone;

    impl rustls::client::danger::ServerCertVerifier for Anyone {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &rustls::DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            trevrpc::crypto::provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    /// A client that offers `alpn`, with the certificate that it presents if it is asked.
    fn client(alpn: &[&[u8]], certificate: Option<&Authority>) -> ClientConfig {
        let builder = trevrpc::crypto::client_config_builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Anyone));
        let mut config = match certificate {
            Some(Authority {
                client: (chain, key),
                ..
            }) => builder
                .with_client_auth_cert(vec![chain.clone()], key.clone_key())
                .unwrap(),
            None => builder.with_no_client_auth(),
        };
        config.alpn_protocols = alpn.iter().map(|&protocol| protocol.to_vec()).collect();
        config.resumption = Resumption::in_memory_sessions(8);
        config
    }

    struct Handshake {
        /// What the client was presented, unless the server ended the handshake before.
        presented: Option<CertificateDer<'static>>,
        alpn: Option<Vec<u8>>,
        kind: Option<HandshakeKind>,
        accepted: Result<(), rustls::Error>,
    }

    /// A handshake of `client` for the server name `name`, or for none with an address.
    fn handshake(server: &Arc<ServerConfig>, client: &ClientConfig, name: &str) -> Handshake {
        let name = ServerName::try_from(name.to_owned()).unwrap();
        let mut client = ClientConnection::new(Arc::new(client.clone()), name).unwrap();
        let mut server = ServerConnection::new(Arc::clone(server)).unwrap();
        let mut accepted = Ok(());
        while client.wants_write() || server.wants_write() {
            let mut flight = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut flight).unwrap();
            }
            if !flight.is_empty() && accepted.is_ok() {
                server.read_tls(&mut flight.as_slice()).unwrap();
                accepted = server.process_new_packets().map(|_| ());
            }
            let mut flight = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut flight).unwrap();
            }
            if !flight.is_empty() {
                client.read_tls(&mut flight.as_slice()).unwrap();
                // Fails with the server's alert, which `accepted` has the reason of.
                let _ = client.process_new_packets();
            }
        }
        Handshake {
            presented: client
                .peer_certificates()
                .and_then(|chain| chain.first())
                .map(|certificate| certificate.clone().into_owned()),
            alpn: server.alpn_protocol().map(<[u8]>::to_vec),
            kind: server.handshake_kind(),
            accepted,
        }
    }

    fn tcp(identity: &Arc<Identity>, clients: &ClientAuth) -> Arc<ServerConfig> {
        let mut config = identity.tcp_server_config(clients);
        config.alpn_protocols.insert(0, QMUX.to_vec());
        Arc::new(config)
    }

    #[test]
    fn a_server_name_has_its_certificate_and_others_the_default() {
        let [default, exact, wildcard] =
            ["default.test", "a.example.com", "*.example.com"].map(issued);
        let certificates = |default: &Issued| {
            Certificates::new(default.chain.as_bytes(), default.key.as_bytes()).unwrap()
        };
        let identity = Arc::new(Identity::from(
            certificates(&default)
                // As clients never send them: rustls puts names in lower case, and leaves out the dot.
                .with_name(
                    "A.Example.com.",
                    exact.chain.as_bytes(),
                    exact.key.as_bytes(),
                )
                .unwrap()
                .with_name(
                    "*.Example.com",
                    wildcard.chain.as_bytes(),
                    wildcard.key.as_bytes(),
                )
                .unwrap(),
        ));
        let servers = [
            Arc::new(identity.server_config(&ClientAuth::default())),
            tcp(&identity, &ClientAuth::default()),
        ];
        let client = client(&[], None);
        let presents = |name: &str, expected: &Issued| {
            for server in &servers {
                // Of a session that a client resumes, it keeps the certificate.
                let mut client = client.clone();
                client.resumption = Resumption::disabled();
                let handshake = handshake(server, &client, name);
                assert_eq!(handshake.presented.as_ref(), Some(&expected.der), "{name}");
                assert_eq!(handshake.accepted, Ok(()));
            }
        };
        presents("a.example.com", &exact);
        presents("A.EXAMPLE.COM", &exact);
        presents("b.example.com", &wildcard);
        // The `*` stands for one label, neither for none nor for two.
        presents("example.com", &default);
        presents("c.b.example.com", &default);
        presents("other.test", &default);
        presents("192.0.2.1", &default);

        // All are replaced at once, those that the new ones do not name too.
        identity.present(certificates(&exact));
        presents("b.example.com", &exact);
        let (chain, key) = (default.chain.as_bytes(), default.key.as_bytes());
        identity.replace(chain, key).unwrap();
        presents("a.example.com", &default);
        identity.replace(b"no", key).unwrap_err();
        presents("a.example.com", &default);
    }

    #[test]
    fn invalid_server_names_and_certificates_are_refused() {
        let [one, other] = ["one.test", "other.test"].map(issued);
        let (chain, key) = (one.chain.as_bytes(), one.key.as_bytes());
        let new = || Certificates::new(chain, key).unwrap();
        for name in [
            "",
            "*",
            "*.",
            "a.*.test",
            "*a.test",
            "192.0.2.1",
            "::1",
            "bücher.test",
            "a b",
        ] {
            let status = new().with_name(name, chain, key).unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument, "{name}");
            assert!(
                identity(&one).set_challenge(name, chain, key).is_err(),
                "{name}"
            );
        }
        let twice = new().with_name("a.test", chain, key).unwrap();
        assert!(twice.with_name("A.test", chain, key).is_err());
        let mismatch = new().with_name("a.test", chain, other.key.as_bytes());
        assert!(mismatch.unwrap_err().message().contains("a.test"));
        let challenge = challenge("a.test");
        let mismatch = identity(&one).set_challenge("a.test", challenge.chain.as_bytes(), key);
        assert!(mismatch.unwrap_err().message().contains("not that of"));
        // A certificate authority validates no wildcard name so.
        assert!(
            identity(&one)
                .set_challenge("*.a.test", chain, key)
                .is_err()
        );
    }

    #[test]
    fn a_challenge_is_answered_only_over_tcp_and_to_who_offers_nothing_else() {
        let (normal, challenge) = (issued("a.test"), challenge("a.test"));
        let identity = identity(&normal);
        let server = tcp(&identity, &ClientAuth::default());
        let validator = client(&[ACME_TLS_ALPN], None);
        let set = || {
            let (chain, key) = (challenge.chain.as_bytes(), challenge.key.as_bytes());
            identity.set_challenge("A.test", chain, key).unwrap();
        };

        let unset = handshake(&server, &validator, "a.test");
        assert!(unset.presented.is_none() && unset.accepted.is_err());
        set();
        let answered = handshake(&server, &validator, "a.test");
        assert_eq!(answered.presented.as_ref(), Some(&challenge.der));
        assert_eq!(answered.alpn.as_deref(), Some(ACME_TLS_ALPN));
        assert_eq!(answered.accepted, Ok(()));
        // Never the certificate of the server, which would prove nothing.
        for name in ["b.test", "192.0.2.1"] {
            let other = handshake(&server, &validator, name);
            assert!(other.presented.is_none() && other.accepted.is_err());
        }

        let both: [&[&[u8]]; 3] = [&[ACME_TLS_ALPN, QMUX], &[QMUX], &[]];
        for alpn in both {
            let other = handshake(&server, &client(alpn, None), "a.test");
            assert_eq!(other.presented.as_ref(), Some(&normal.der));
            assert_ne!(other.alpn.as_deref(), Some(ACME_TLS_ALPN));
        }
        let mut quic = identity.server_config(&ClientAuth::default());
        assert_eq!(quic.alpn_protocols, Vec::<Vec<u8>>::new());
        quic.alpn_protocols = vec![QMUX.to_vec()];
        let over_quic = handshake(&Arc::new(quic), &validator, "a.test");
        assert_ne!(over_quic.presented.as_ref(), Some(&challenge.der));
        assert!(over_quic.accepted.is_err());

        identity.remove_challenge("a.test.");
        let mut again = validator;
        again.resumption = Resumption::disabled();
        assert!(handshake(&server, &again, "a.test").accepted.is_err());
    }

    #[test]
    fn a_server_without_a_certificate_yet_answers_challenges_only() {
        let identity = Arc::new(Identity::default());
        let server = tcp(&identity, &ClientAuth::default());
        let quic = Arc::new(identity.server_config(&ClientAuth::default()));
        let refused = |server| {
            let handshake = handshake(server, &client(&[], None), "a.test");
            assert!(handshake.presented.is_none() && handshake.accepted.is_err());
        };
        refused(&server);
        refused(&quic);
        let challenge = challenge("a.test");
        let (chain, key) = (challenge.chain.as_bytes(), challenge.key.as_bytes());
        identity.set_challenge("a.test", chain, key).unwrap();
        let answered = handshake(&server, &client(&[ACME_TLS_ALPN], None), "a.test");
        assert_eq!(answered.presented.as_ref(), Some(&challenge.der));
        refused(&server);

        let first = issued("a.test");
        identity
            .replace(first.chain.as_bytes(), first.key.as_bytes())
            .unwrap();
        for server in [&server, &quic] {
            let accepted = handshake(server, &client(&[], None), "a.test");
            assert_eq!(accepted.presented.as_ref(), Some(&first.der));
        }
    }

    #[test]
    fn a_server_that_requires_certificates_of_its_clients_answers_challenges() {
        let (normal, challenge) = (issued("a.test"), challenge("a.test"));
        let identity = identity(&normal);
        let (chain, key) = (challenge.chain.as_bytes(), challenge.key.as_bytes());
        identity.set_challenge("a.test", chain, key).unwrap();
        let required = ClientAuth::new([authority().pem], true).unwrap();
        let server = tcp(&identity, &required);
        let answered = handshake(&server, &client(&[ACME_TLS_ALPN], None), "a.test");
        assert_eq!(answered.presented.as_ref(), Some(&challenge.der));
        assert_eq!(
            answered.accepted,
            Err(rustls::Error::NoCertificatesPresented)
        );
    }

    #[test]
    fn clients_need_a_certificate_of_an_authority() {
        let server_certificate = issued("a.test");
        let [ours, second, theirs] = [authority(), authority(), authority()];
        let refused = |handshake: &Handshake| {
            matches!(
                handshake.accepted,
                Err(rustls::Error::InvalidCertificate(_))
            )
        };
        for required in [true, false] {
            let bundle = [&ours, &second]
                .map(|authority| authority.pem.as_str())
                .concat();
            let clients = ClientAuth::new([bundle], required).unwrap();
            let identity = identity(&server_certificate);
            for server in [
                Arc::new(identity.server_config(&clients)),
                tcp(&identity, &clients),
            ] {
                for authority in [&ours, &second] {
                    let accepted = handshake(&server, &client(&[], Some(authority)), "a.test");
                    assert_eq!(accepted.accepted, Ok(()));
                }
                assert!(refused(&handshake(
                    &server,
                    &client(&[], Some(&theirs)),
                    "a.test"
                )));
                let none = handshake(&server, &client(&[], None), "a.test").accepted;
                if required {
                    assert_eq!(none, Err(rustls::Error::NoCertificatesPresented));
                } else {
                    assert_eq!(none, Ok(()));
                }
            }
        }
        let everyone =
            Arc::new(identity(&server_certificate).server_config(&ClientAuth::default()));
        for certificate in [None, Some(&theirs)] {
            let accepted = handshake(&everyone, &client(&[], certificate), "a.test");
            assert_eq!(accepted.accepted, Ok(()));
        }
    }

    /// A client gets no session to resume from a handshake that refused it, and one that was
    /// accepted still resumes its own after the server's certificate was replaced.
    #[test]
    fn sessions_are_only_of_clients_that_were_accepted() {
        let [before, after] = ["a.test", "a.test"].map(issued);
        let authority = authority();
        let identity = identity(&before);
        let server = tcp(&identity, &ClientAuth::new([&authority.pem], true).unwrap());
        let accepted = client(&[], Some(&authority));
        let refused = client(&[], None);
        // The certificate authority's, which is asked for a certificate too.
        let validator = {
            let (chain, key) = (after.chain.as_bytes(), after.key.as_bytes());
            identity.set_challenge("a.test", chain, key).unwrap();
            client(&[ACME_TLS_ALPN], None)
        };
        let kinds = [
            HandshakeKind::Full,
            HandshakeKind::Resumed,
            HandshakeKind::Resumed,
        ];
        for kind in kinds {
            let handshaken = handshake(&server, &accepted, "a.test");
            assert_eq!((handshaken.kind, handshaken.accepted), (Some(kind), Ok(())));
            for client in [&refused, &validator] {
                let handshaken = handshake(&server, client, "a.test");
                assert_eq!(
                    handshaken.accepted,
                    Err(rustls::Error::NoCertificatesPresented)
                );
                assert_ne!(handshaken.kind, Some(HandshakeKind::Resumed));
            }
            let (chain, key) = (after.chain.as_bytes(), after.key.as_bytes());
            identity.replace(chain, key).unwrap();
        }
    }

    #[test]
    fn authorities_that_accept_nobody_are_refused() {
        let valid = authority().pem;
        let truncated = valid.get(..valid.len() / 2).unwrap().to_owned();
        let key = issued("a.test").key;
        let unusable: [Vec<&[u8]>; 7] = [
            vec![],
            vec![b""],
            vec![b"not a certificate"],
            vec![valid.as_bytes(), b"-----BEGIN nonsense"],
            vec![valid.as_bytes(), b""],
            vec![truncated.as_bytes()],
            // No certificate in it.
            vec![key.as_bytes()],
        ];
        for authorities in unusable {
            for required in [true, false] {
                let status = ClientAuth::new(authorities.iter(), required).unwrap_err();
                assert_eq!(status.code(), Code::InvalidArgument, "{authorities:?}");
            }
        }
    }
}

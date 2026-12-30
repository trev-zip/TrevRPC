//! Handshakes in memory, with a server whose clock the tests set.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use quinn::rustls::client::danger::HandshakeSignatureValid;
use quinn::rustls::client::{AlwaysResolvesClientRawPublicKeys, ResolvesClientCert, Resumption};
use quinn::rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls13_signature_with_raw_key};
use quinn::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, ServerName, SubjectPublicKeyInfoDer,
};
use quinn::rustls::server::WebPkiClientVerifier;
use quinn::rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use quinn::rustls::sign::CertifiedKey;
use quinn::rustls::{
    ALL_VERSIONS, CertificateError, ClientConfig, ClientConnection, DigitallySignedStruct,
    DistinguishedName, Error, HandshakeKind, RootCertStore, ServerConnection, SignatureScheme,
    SupportedProtocolVersion, version,
};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, PublicKeyData as _,
    date_time_ymd,
};

use super::*;
use crate::sync::MutexExt as _;

/// TLS 1.3, and TLS 1.2 with the crypto provider features that turn it on in rustls, such as `rind`.
const VERSIONS: &[&SupportedProtocolVersion] = ALL_VERSIONS;

/// The start of a year, in seconds since 1970.
fn year(year: i32) -> u64 {
    date_time_ymd(year, 1, 1)
        .unix_timestamp()
        .try_into()
        .unwrap()
}

#[derive(Debug)]
struct Clock(AtomicU64);

impl Clock {
    fn set(&self, seconds: u64) {
        self.0.store(seconds, Ordering::SeqCst);
    }
}

impl TimeProvider for Clock {
    fn current_time(&self) -> Option<UnixTime> {
        let seconds = self.0.load(Ordering::SeqCst);
        Some(UnixTime::since_unix_epoch(Duration::from_secs(seconds)))
    }
}

/// Tickets that are the sessions themselves.
#[derive(Debug)]
struct Plain;

impl ProducesTickets for Plain {
    fn enabled(&self) -> bool {
        true
    }

    fn lifetime(&self) -> u32 {
        3600
    }

    fn encrypt(&self, plain: &[u8]) -> Option<Vec<u8>> {
        Some(plain.to_vec())
    }

    fn decrypt(&self, cipher: &[u8]) -> Option<Vec<u8>> {
        Some(cipher.to_vec())
    }
}

/// Keeps every session that it stores, for the test to look at.
#[derive(Debug, Default)]
struct Kept(Mutex<Vec<Vec<u8>>>);

impl StoresServerSessions for Kept {
    fn put(&self, _key: Vec<u8>, value: Vec<u8>) -> bool {
        self.0.lock_unpoisoned().push(value);
        true
    }

    fn get(&self, _key: &[u8]) -> Option<Vec<u8>> {
        None
    }

    fn take(&self, _key: &[u8]) -> Option<Vec<u8>> {
        None
    }

    fn can_cache(&self) -> bool {
        true
    }
}

/// What a client presents, which can be replaced while it keeps its sessions.
#[derive(Debug)]
struct Presented(Mutex<Option<Arc<CertifiedKey>>>);

impl ResolvesClientCert for Presented {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.0.lock_unpoisoned().clone()
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Lets in the clients that have a raw public key.
#[derive(Debug)]
struct RawKeys(WebPkiSupportedAlgorithms);

impl ClientCertVerifier for RawKeys {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("TLS 1.3 only".to_owned()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let key = SubjectPublicKeyInfoDer::from(cert.as_ref());
        verify_tls13_signature_with_raw_key(message, &key, dss, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

struct Authority {
    certificate: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

/// The parameters of a certificate that is valid from the start of a year to the start of another.
fn params(name: &str, (from, to): (i32, i32)) -> CertificateParams {
    let mut params = CertificateParams::new([]).unwrap();
    params.distinguished_name.push(DnType::CommonName, name);
    params.not_before = date_time_ymd(from, 1, 1);
    params.not_after = date_time_ymd(to, 1, 1);
    params
}

impl Authority {
    fn root(name: &str) -> Self {
        let mut params = params(name, (2000, 2100));
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        Self {
            certificate: params.self_signed(&key).unwrap().into(),
            issuer: Issuer::new(params, key),
        }
    }

    fn intermediate(&self, years: (i32, i32)) -> Self {
        let mut params = params("intermediate", years);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        Self {
            certificate: params.signed_by(&key, &self.issuer).unwrap().into(),
            issuer: Issuer::new(params, key),
        }
    }

    /// A client's certificate, which it sends with `others`.
    fn client(&self, years: (i32, i32), others: &[&Self]) -> Arc<CertifiedKey> {
        let key = KeyPair::generate().unwrap();
        let certificate = params("client", years).signed_by(&key, &self.issuer);
        let mut chain = vec![certificate.unwrap().into()];
        chain.extend(others.iter().map(|other| other.certificate.clone()));
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        Arc::new(CertifiedKey::from_der(chain, key, &crate::crypto::provider()).unwrap())
    }
}

/// A server and a client that keeps the sessions it gets.
struct Pair {
    clock: Arc<Clock>,
    server: ServerConfig,
    client: Arc<ClientConfig>,
    presented: Arc<Presented>,
    name: &'static str,
}

impl Pair {
    /// A server that requires a certificate of `authority` if there is one, in the year 2030.
    fn new(
        version: &'static SupportedProtocolVersion,
        ticketer: bool,
        authority: Option<&Authority>,
    ) -> Self {
        let clock = Arc::new(Clock(AtomicU64::new(year(2030))));
        let certified =
            rcgen::generate_simple_self_signed(["localhost".to_owned(), "127.0.0.1".to_owned()])
                .unwrap();
        let certificate = CertificateDer::from(certified.cert);
        let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
        let roots = |certificate: &CertificateDer<'static>| {
            let mut roots = RootCertStore::empty();
            roots.add(certificate.clone()).unwrap();
            Arc::new(roots)
        };
        let builder = crate::crypto::server_config_builder();
        let mut server = match authority {
            Some(authority) => builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(
                    roots(&authority.certificate),
                    crate::crypto::provider(),
                )
                .build()
                .unwrap(),
            ),
            None => builder.with_no_client_auth(),
        }
        .with_single_cert(vec![certificate.clone()], key)
        .unwrap();
        server.time_provider = Arc::<Clock>::clone(&clock);
        if ticketer {
            server.ticketer = Arc::new(Plain);
        }
        let presented = Arc::new(Presented(Mutex::new(None)));
        let mut client = ClientConfig::builder_with_provider(crate::crypto::provider())
            .with_protocol_versions(&[version])
            .unwrap()
            .with_root_certificates(roots(&certificate))
            .with_client_cert_resolver(Arc::<Presented>::clone(&presented));
        client.resumption = Resumption::in_memory_sessions(8);
        Self {
            clock,
            server,
            client: Arc::new(client),
            presented,
            name: "localhost",
        }
    }

    fn present(&self, certificate: &Arc<CertifiedKey>) {
        *self.presented.0.lock_unpoisoned() = Some(Arc::clone(certificate));
    }

    /// Connects once more, and says how the server took it.
    fn connect(&self) -> Result<HandshakeKind, Error> {
        let mut config = self.server.clone();
        check_certificates(&mut config);
        let mut server = ServerConnection::new(Arc::new(config)).unwrap();
        let name = ServerName::try_from(self.name).unwrap();
        let mut client = ClientConnection::new(Arc::clone(&self.client), name).unwrap();
        while client.wants_write() || server.wants_write() {
            let mut flight = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut flight).unwrap();
            }
            let mut flight = flight.as_slice();
            while !flight.is_empty() {
                server.read_tls(&mut flight).unwrap();
                server.process_new_packets()?;
            }
            let mut flight = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut flight).unwrap();
            }
            let mut flight = flight.as_slice();
            while !flight.is_empty() {
                client.read_tls(&mut flight).unwrap();
                client.process_new_packets()?;
            }
        }
        let done = !client.is_handshaking() && !server.is_handshaking();
        Ok(server.handshake_kind().filter(|_| done).unwrap())
    }

    #[track_caller]
    fn connects(&self, kind: HandshakeKind) {
        assert_eq!(self.connect(), Ok(kind));
    }

    #[track_caller]
    fn is_refused_as_expired(&self) {
        let refused = self.connect();
        assert!(
            matches!(
                refused,
                Err(Error::InvalidCertificate(
                    CertificateError::ExpiredContext { .. }
                ))
            ),
            "{refused:?}"
        );
    }
}

/// Runs `test` with each TLS version, both with sessions that the server stores and with those in the
/// client's tickets. The server requires a certificate of `authority`, if there is one.
fn with_each(authority: Option<&Authority>, test: impl Fn(Pair)) {
    for version in VERSIONS {
        for ticketer in [false, true] {
            println!("{:?}, ticketer: {ticketer}", version.version);
            test(Pair::new(version, ticketer, authority));
        }
    }
}

#[test]
fn an_expired_certificate_ends_the_sessions_of_its_client() {
    let authority = Authority::root("root");
    with_each(Some(&authority), |pair| {
        pair.present(&authority.client((2029, 2031), &[]));
        pair.connects(HandshakeKind::Full);
        pair.connects(HandshakeKind::Resumed);
        // Its last second.
        pair.clock.set(year(2031));
        pair.connects(HandshakeKind::Resumed);
        pair.clock.set(year(2031) + 1);
        pair.is_refused_as_expired();
    });
}

#[test]
fn a_client_with_a_renewed_certificate_gets_a_full_handshake() {
    let authority = Authority::root("root");
    with_each(Some(&authority), |pair| {
        pair.present(&authority.client((2029, 2031), &[]));
        pair.connects(HandshakeKind::Full);
        pair.clock.set(year(2031) + 1);
        pair.present(&authority.client((2030, 2032), &[]));
        pair.connects(HandshakeKind::Full);
        pair.connects(HandshakeKind::Resumed);
    });
}

#[test]
fn a_certificate_that_is_not_valid_yet_resumes_nothing() {
    let authority = Authority::root("root");
    with_each(Some(&authority), |pair| {
        pair.present(&authority.client((2029, 2031), &[]));
        pair.connects(HandshakeKind::Full);
        // Such as after the server's clock was corrected.
        pair.clock.set(year(2029) - 1);
        let refused = pair.connect();
        assert!(
            matches!(
                refused,
                Err(Error::InvalidCertificate(
                    CertificateError::NotValidYetContext { .. }
                ))
            ),
            "{refused:?}"
        );
    });
}

#[test]
fn an_expired_intermediate_ends_the_sessions_of_its_clients() {
    let authority = Authority::root("root");
    let intermediate = authority.intermediate((2029, 2031));
    with_each(Some(&authority), |pair| {
        pair.present(&intermediate.client((2029, 2040), &[&intermediate]));
        pair.connects(HandshakeKind::Full);
        pair.connects(HandshakeKind::Resumed);
        pair.clock.set(year(2031) + 1);
        pair.is_refused_as_expired();
    });
}

/// Which of the certificates mattered is not in the session.
#[test]
fn a_client_that_also_sends_an_expired_certificate_gets_full_handshakes() {
    let authority = Authority::root("root");
    let other = Authority::root("other").intermediate((2020, 2025));
    with_each(Some(&authority), |pair| {
        pair.present(&authority.client((2029, 2031), &[&other]));
        pair.connects(HandshakeKind::Full);
        pair.connects(HandshakeKind::Full);
    });
}

#[test]
fn clients_without_a_certificate_go_on_resuming() {
    with_each(None, |mut pair| {
        // The second asks for no server name.
        for name in ["localhost", "127.0.0.1"] {
            pair.name = name;
            pair.clock.set(year(2030));
            pair.connects(HandshakeKind::Full);
            pair.connects(HandshakeKind::Resumed);
            pair.clock.set(year(2050));
            pair.connects(HandshakeKind::Resumed);
        }
    });
}

#[test]
fn clients_with_a_raw_public_key_go_on_resuming() {
    let provider = crate::crypto::provider();
    let key = KeyPair::generate().unwrap();
    let public = CertificateDer::from(key.subject_public_key_info());
    let private = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    let private = provider.key_provider.load_private_key(private).unwrap();
    let key = Arc::new(CertifiedKey::new(vec![public], private));
    for ticketer in [false, true] {
        let mut pair = Pair::new(&version::TLS13, ticketer, None);
        let algorithms = provider.signature_verification_algorithms;
        let mut server = crate::crypto::server_config_builder()
            .with_client_cert_verifier(Arc::new(RawKeys(algorithms)))
            .with_cert_resolver(Arc::clone(&pair.server.cert_resolver));
        server.time_provider = Arc::clone(&pair.server.time_provider);
        server.ticketer = Arc::clone(&pair.server.ticketer);
        pair.server = server;
        Arc::make_mut(&mut pair.client).client_auth_cert_resolver =
            Arc::new(AlwaysResolvesClientRawPublicKeys::new(Arc::clone(&key)));
        pair.connects(HandshakeKind::Full);
        pair.connects(HandshakeKind::Resumed);
        pair.clock.set(year(2050));
        pair.connects(HandshakeKind::Resumed);
    }
}

#[test]
fn tells_public_keys_from_certificates() {
    let key = KeyPair::generate().unwrap();
    let certificate = params("client", (2029, 2031)).self_signed(&key).unwrap();
    assert!(!is_public_key(certificate.der()));
    let public = key.subject_public_key_info();
    assert!(is_public_key(&public));
    for length in 0..public.len() {
        assert!(!is_public_key(&public[..length]), "{length} bytes");
    }
    assert!(!is_public_key(&[public.as_slice(), &[0]].concat()));
}

#[test]
fn a_session_in_another_format_is_refused() {
    let authority = Authority::root("root");
    let clock = Arc::new(Clock(AtomicU64::new(year(2030))));
    for authority in [None, Some(&authority)] {
        for version in VERSIONS {
            let mut pair = Pair::new(version, false, authority);
            pair.server.alpn_protocols = vec![b"trevrpc".to_vec()];
            let kept = Arc::new(Kept::default());
            pair.server.session_storage = Arc::<Kept>::clone(&kept);
            if let Some(authority) = authority {
                pair.present(&authority.client((2029, 2031), &[]));
            }
            pair.connects(HandshakeKind::Full);
            let session = kept.0.lock_unpoisoned().pop().unwrap();
            let checked = Checked {
                sessions: Arc::new(()),
                clock: Arc::<Clock>::clone(&clock),
            };
            assert!(checked.may_resume(&session));
            for length in 0..session.len() {
                assert!(!checked.may_resume(&session[..length]), "{length} bytes");
            }
            assert!(!checked.may_resume(&[session.as_slice(), &[0]].concat()));
            // Behind a field that this rustls has not.
            assert!(!checked.may_resume(&[&[0], session.as_slice()].concat()));
        }
    }
}

#[test]
fn reads_when_a_certificate_is_valid() {
    // RFC 5280 has the years from 2050 on in another format.
    for years in [(1970, 1999), (2000, 2049), (2049, 2050), (2050, 4096)] {
        let key = KeyPair::generate().unwrap();
        let certificate = params("client", years).self_signed(&key).unwrap();
        let at = |start| UnixTime::since_unix_epoch(Duration::from_secs(year(start)));
        assert_eq!(
            validity(certificate.der()),
            Some((at(years.0), at(years.1)))
        );
    }
}

#[test]
fn reads_times_to_the_second() {
    let read = |digits| unix_time(digits).map(|time| time.as_secs());
    for (digits, seconds) in [
        (19_700_101_000_000, 0),
        (20_000_229_235_959, 951_868_799),
        (20_000_301_000_000, 951_868_800),
        (20_380_119_031_407, 2_147_483_647),
        (21_000_301_000_000, 4_107_542_400),
        (99_991_231_235_959, 253_402_300_799),
    ] {
        assert_eq!(read(digits), Some(seconds), "{digits}");
    }
    for digits in [
        0,
        19_691_231_235_959,
        20_300_001_000_000,
        20_301_301_000_000,
        20_300_100_000_000,
        20_300_132_000_000,
        20_300_101_240_000,
        20_300_101_006_000,
        20_300_101_000_060,
    ] {
        assert_eq!(read(digits), None, "{digits}");
    }
}

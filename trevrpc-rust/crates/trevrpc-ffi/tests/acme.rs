//! Answers the TLS-ALPN-01 challenges of an ACME certificate authority through the C ABI, also before
//! the server has a certificate.
#![cfg(feature = "server")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

#[path = "support/client.rs"]
mod client;

use std::net::Ipv4Addr;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use quinn::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use quinn::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use quinn::rustls::{self, DigitallySignedStruct, SignatureScheme};
use rcgen::{CertificateParams, CustomExtension, KeyPair};
use tokio::net::TcpStream;
use trevrpc_ffi::server::{
    TrevrpcDevelopmentCertificate, TrevrpcServerOptions, trevrpc_development_certificate_free,
    trevrpc_development_certificate_new, trevrpc_server_ports, trevrpc_server_remove_challenge,
    trevrpc_server_set_certificate, trevrpc_server_set_challenge, trevrpc_server_start,
    trevrpc_server_stop,
};
use trevrpc_ffi::{TrevrpcEventKind, TrevrpcResult};

use client::{Made, QUIC, Queue, bytes};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

const CHALLENGE: &[u8] = b"acme-tls/1";
const QMUX: &[u8] = b"qmux-02.trevrpc-1";

/// Status codes.
const INVALID_ARGUMENT: u32 = 3;
const UNIMPLEMENTED: u32 = 12;

struct Issued {
    chain: String,
    key: String,
    der: CertificateDer<'static>,
}

/// A certificate for `name` that signed itself, or what an ACME client answers a challenge for it with.
fn issued(name: &str, challenge: bool) -> Issued {
    let mut params = CertificateParams::new([name.to_owned()]).expect("a name");
    if challenge {
        params.custom_extensions = vec![CustomExtension::new_acme_identifier(&[7; 32])];
    }
    let key = KeyPair::generate().expect("a key");
    let certificate = params.self_signed(&key).expect("a certificate");
    Issued {
        chain: certificate.pem(),
        key: key.serialize_pem(),
        der: certificate.into(),
    }
}

/// Trusts every server, as these tests look at what one presents.
#[derive(Debug)]
struct Anyone;

impl ServerCertVerifier for Anyone {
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
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        trevrpc::crypto::provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// A server in a queue.
#[derive(Clone, Copy)]
struct Serving {
    queue: Queue,
    server: u64,
}

impl Serving {
    fn start(queue: Queue, set: impl FnOnce(&mut TrevrpcServerOptions)) -> Self {
        // SAFETY: zeros are what the options have unless they are set.
        let mut options: TrevrpcServerOptions = unsafe { std::mem::zeroed() };
        options.address = bytes(b"127.0.0.1");
        set(&mut options);
        let mut server = 0;
        // SAFETY: the pointers are valid.
        let started = unsafe { trevrpc_server_start(queue.0, &raw const options, &raw mut server) };
        assert_eq!(started, TrevrpcResult::Ok);
        Self { queue, server }
    }

    /// Waits until it listens.
    async fn listening(self) -> Self {
        let (kind, ..) = self.queue.next().await;
        assert_eq!(kind, TrevrpcEventKind::ServerListening);
        self
    }

    /// Its UDP and TCP ports.
    fn ports(self) -> [u16; 2] {
        let (mut udp, mut tcp) = (0, 0);
        // SAFETY: there is room for the ports.
        let read =
            unsafe { trevrpc_server_ports(self.queue.0, self.server, &raw mut udp, &raw mut tcp) };
        assert_eq!(read, TrevrpcResult::Ok);
        [udp, tcp].map(|port| u16::try_from(port).expect("a port"))
    }

    fn set_certificate(self, Issued { chain, key, .. }: &Issued) -> TrevrpcResult {
        let (chain, key) = (bytes(chain.as_bytes()), bytes(key.as_bytes()));
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_set_certificate(self.queue.0, self.server, chain, key) }
    }

    fn set_challenge(self, name: &[u8], chain: &str, key: &str) -> TrevrpcResult {
        let (chain, key) = (bytes(chain.as_bytes()), bytes(key.as_bytes()));
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_set_challenge(self.queue.0, self.server, bytes(name), chain, key) }
    }

    fn remove_challenge(self, name: &[u8]) -> TrevrpcResult {
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_remove_challenge(self.queue.0, self.server, bytes(name)) }
    }

    /// What a client that asks for `name` over TCP and offers `alpn` alone is presented, or nothing if
    /// the handshake fails.
    async fn presents(self, name: &str, alpn: &[u8]) -> Option<CertificateDer<'static>> {
        let mut tls = trevrpc::crypto::client_config_builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Anyone))
            .with_no_client_auth();
        tls.alpn_protocols = vec![alpn.to_vec()];
        let connector = tokio_rustls::TlsConnector::from(Arc::new(tls));
        let name = ServerName::try_from(name.to_owned()).expect("a name");
        let [_, tcp] = self.ports();
        let handshake = async {
            let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, tcp))
                .await
                .expect("a connection");
            connector.connect(name, stream).await
        };
        let stream = tokio::time::timeout(TEST_TIMEOUT, handshake)
            .await
            .expect("the handshake should end")
            .ok()?;
        let (_, session) = stream.get_ref();
        assert_eq!(session.alpn_protocol(), Some(alpn));
        let chain = session.peer_certificates().expect("a certificate");
        chain.first().map(|leaf| leaf.clone().into_owned())
    }

    async fn stop(self) {
        // SAFETY: the queue is alive.
        let stopping = unsafe { trevrpc_server_stop(self.queue.0, self.server) };
        assert_eq!(stopping, TrevrpcResult::Ok);
        let (kind, code, _) = self.queue.next().await;
        assert_eq!((kind, code), (TrevrpcEventKind::ServerStopped, 0));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_gets_its_first_certificate_by_answering_a_challenge() {
    let made = Made::new("/test.Echo/Unary");
    let serving = Serving::start(made.queue, |options| options.certificate_later = 1);
    let serving = serving.listening().await;
    let challenge = issued("a.test", true);
    assert_eq!(serving.presents("a.test", QMUX).await, None);
    assert_eq!(serving.presents("a.test", CHALLENGE).await, None);

    let set = serving.set_challenge(b"A.test", &challenge.chain, &challenge.key);
    assert_eq!(set, TrevrpcResult::Ok);
    let answered = serving.presents("a.test", CHALLENGE).await;
    assert_eq!(answered.as_ref(), Some(&challenge.der));
    assert_eq!(serving.presents("b.test", CHALLENGE).await, None);
    assert_eq!(serving.presents("a.test", QMUX).await, None);

    // With a certificate, clients connect, and it leaves the challenges as they are.
    let own = issued("localhost", false);
    assert_eq!(serving.set_certificate(&own), TrevrpcResult::Ok);
    let presented = serving.presents("a.test", QMUX).await;
    assert_eq!(presented.as_ref(), Some(&own.der));
    let answered = serving.presents("a.test", CHALLENGE).await;
    assert_eq!(answered.as_ref(), Some(&challenge.der));
    let [udp, _] = serving.ports();
    let client = Made::new("/test.Echo/Unary");
    let url = format!("https://127.0.0.1:{udp}");
    let channel = client.queue.connect(&url, &own.chain, |options| {
        options.transport = QUIC;
    });
    let (kind, ..) = client.queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
    client.queue.call(channel, client.method, b"");
    let (kind, code, _) = client.queue.next().await;
    assert_eq!((kind, code), (TrevrpcEventKind::CallEnded, UNIMPLEMENTED));
    client.free().await;

    for _ in 0..2 {
        assert_eq!(serving.remove_challenge(b"a.test"), TrevrpcResult::Ok);
        assert_eq!(serving.presents("a.test", CHALLENGE).await, None);
    }
    serving.stop().await;
    let set = serving.set_challenge(b"a.test", &challenge.chain, &challenge.key);
    assert_eq!(set, TrevrpcResult::Ended);
    assert_eq!(serving.remove_challenge(b"a.test"), TrevrpcResult::Ended);
    made.free().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forgotten_certificate_is_an_error() {
    let made = Made::new("/test.Echo/Unary");
    let own = issued("localhost", false);
    let (chain, key) = (bytes(own.chain.as_bytes()), bytes(own.key.as_bytes()));
    for (later, certificate, private_key) in [
        (0, bytes(b""), bytes(b"")),
        (1, chain, bytes(b"")),
        (1, bytes(b""), key),
    ] {
        Serving::start(made.queue, |options| {
            options.certificate_later = later;
            options.certificate = certificate;
            options.private_key = private_key;
        });
        let (kind, code, _) = made.queue.next().await;
        assert_eq!(
            (kind, code),
            (TrevrpcEventKind::ServerStopped, INVALID_ARGUMENT)
        );
    }
    made.free().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn challenges_that_cannot_be_answered_are_refused() {
    let made = Made::new("/test.Echo/Unary");
    let (own, challenge) = (issued("localhost", false), issued("a.test", true));
    let refused = |serving: Serving, name: &[u8], chain: &str, key: &str| {
        let set = serving.set_challenge(name, chain, key);
        assert_eq!(set, TrevrpcResult::InvalidArgument, "{name:?}");
    };

    let serving = Serving::start(made.queue, |options| {
        options.certificate = bytes(own.chain.as_bytes());
        options.private_key = bytes(own.key.as_bytes());
    });
    let serving = serving.listening().await;
    for name in [b"*.a.test".as_slice(), b"127.0.0.1", b"", b"\xff"] {
        refused(serving, name, &challenge.chain, &challenge.key);
    }
    refused(serving, b"a.test", &challenge.chain, &own.key);
    refused(serving, b"a.test", &challenge.chain, "");
    refused(serving, b"a.test", "", &challenge.key);
    assert_eq!(serving.presents("a.test", CHALLENGE).await, None);
    serving.stop().await;

    let mut certificate = ptr::null_mut::<TrevrpcDevelopmentCertificate>();
    // SAFETY: there are no hosts, and there is room for a pointer.
    let new = unsafe { trevrpc_development_certificate_new(ptr::null(), 0, &raw mut certificate) };
    assert_eq!(new, TrevrpcResult::Ok);
    let development = Serving::start(made.queue, |options| {
        options.development_certificate = certificate;
    });
    // SAFETY: the server keeps what it needs of it.
    unsafe { trevrpc_development_certificate_free(certificate) };
    let development = development.listening().await;
    refused(development, b"a.test", &challenge.chain, &challenge.key);
    let removed = development.remove_challenge(b"a.test");
    assert_eq!(removed, TrevrpcResult::InvalidArgument);
    development.stop().await;

    let udp = Serving::start(made.queue, |options| {
        options.certificate_later = 1;
        options.no_tcp = 1;
    });
    let udp = udp.listening().await;
    refused(udp, b"a.test", &challenge.chain, &challenge.key);
    udp.stop().await;
    made.free().await;
}

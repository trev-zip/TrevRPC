//! A server that calls the C ABI from Rust, and the certificates it presents, for tests that look at
//! handshakes.
#![allow(dead_code, reason = "each test uses some of it")]

use std::net::Ipv4Addr;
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
    TrevrpcNamedCertificate, TrevrpcServerOptions, trevrpc_server_ports,
    trevrpc_server_remove_challenge, trevrpc_server_set_certificate, trevrpc_server_set_challenge,
    trevrpc_server_start, trevrpc_server_stop,
};
use trevrpc_ffi::{TrevrpcEventKind, TrevrpcResult};

use crate::client::{Queue, bytes};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

pub const CHALLENGE: &[u8] = b"acme-tls/1";
pub const QMUX: &[u8] = b"qmux-02.trevrpc-1";

/// A status code.
pub const INVALID_ARGUMENT: u32 = 3;

pub struct Issued {
    pub chain: String,
    pub key: String,
    pub der: CertificateDer<'static>,
}

/// A certificate for `name` that signed itself, or what an ACME client answers a challenge for it with.
pub fn issued(name: &str, challenge: bool) -> Issued {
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
pub struct Serving {
    pub queue: Queue,
    pub server: u64,
}

impl Serving {
    pub fn start(queue: Queue, set: impl FnOnce(&mut TrevrpcServerOptions)) -> Self {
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
    pub async fn listening(self) -> Self {
        let (kind, ..) = self.queue.next().await;
        assert_eq!(kind, TrevrpcEventKind::ServerListening);
        self
    }

    /// Its UDP and TCP ports.
    pub fn ports(self) -> [u16; 2] {
        let (mut udp, mut tcp) = (0, 0);
        // SAFETY: there is room for the ports.
        let read =
            unsafe { trevrpc_server_ports(self.queue.0, self.server, &raw mut udp, &raw mut tcp) };
        assert_eq!(read, TrevrpcResult::Ok);
        [udp, tcp].map(|port| u16::try_from(port).expect("a port"))
    }

    pub fn set_certificate(self, own: &Issued) -> TrevrpcResult {
        self.set_certificates(own, &[])
    }

    pub fn set_certificates(
        self,
        Issued { chain, key, .. }: &Issued,
        named: &[TrevrpcNamedCertificate],
    ) -> TrevrpcResult {
        let (chain, key) = (bytes(chain.as_bytes()), bytes(key.as_bytes()));
        let (named, len) = (named.as_ptr(), named.len());
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_set_certificate(self.queue.0, self.server, chain, key, named, len) }
    }

    pub fn set_challenge(self, name: &[u8], chain: &str, key: &str) -> TrevrpcResult {
        let (chain, key) = (bytes(chain.as_bytes()), bytes(key.as_bytes()));
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_set_challenge(self.queue.0, self.server, bytes(name), chain, key) }
    }

    pub fn remove_challenge(self, name: &[u8]) -> TrevrpcResult {
        // SAFETY: the queue is alive, and the bytes are.
        unsafe { trevrpc_server_remove_challenge(self.queue.0, self.server, bytes(name)) }
    }

    /// What a client that asks for `name` over TCP and offers `alpn` alone is presented, or nothing if
    /// the handshake fails.
    pub async fn presents(self, name: &str, alpn: &[u8]) -> Option<CertificateDer<'static>> {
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

    pub async fn stop(self) {
        // SAFETY: the queue is alive.
        let stopping = unsafe { trevrpc_server_stop(self.queue.0, self.server) };
        assert_eq!(stopping, TrevrpcResult::Ok);
        let (kind, code, _) = self.queue.next().await;
        assert_eq!((kind, code), (TrevrpcEventKind::ServerStopped, 0));
    }
}

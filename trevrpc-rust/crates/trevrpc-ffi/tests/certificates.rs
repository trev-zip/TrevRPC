//! The certificates of servers by server name, and those of clients, through the C ABI.
#![cfg(feature = "server")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

#[path = "support/client.rs"]
mod client;
#[path = "support/serving.rs"]
mod serving;

use std::ptr;

use quinn::rustls::pki_types::CertificateDer;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use trevrpc_ffi::server::{
    TrevrpcCallEnd, TrevrpcNamedCertificate, TrevrpcRoute, trevrpc_call_client_certificate,
    trevrpc_call_end, trevrpc_certificate_is_for,
};
use trevrpc_ffi::{TrevrpcBytes, TrevrpcEventKind, TrevrpcResult};

use client::{Made, QMUX_TCP, QUIC, Queue, bytes};
use serving::{INVALID_ARGUMENT, Issued, QMUX, Serving, issued};

const NOTHING: TrevrpcBytes = bytes(b"");

struct Authority {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().expect("a key");
        let certificate = params.self_signed(&key).expect("a certificate");
        Self {
            pem: certificate.pem(),
            issuer: Issuer::new(params, key),
        }
    }

    fn issue(&self, name: &str) -> Issued {
        let params = CertificateParams::new([name.to_owned()]).expect("a name");
        let key = KeyPair::generate().expect("a key");
        let certificate = params.signed_by(&key, &self.issuer).expect("a certificate");
        Issued {
            chain: certificate.pem(),
            key: key.serialize_pem(),
            der: certificate.into(),
        }
    }
}

const fn named<'a>(name: &'a [u8], issued: &'a Issued) -> TrevrpcNamedCertificate {
    TrevrpcNamedCertificate {
        server_name: bytes(name),
        certificate: bytes(issued.chain.as_bytes()),
        private_key: bytes(issued.key.as_bytes()),
    }
}

/// The certificate at `index` of the client of a call, read in two steps as a program does that does not
/// know how long it is.
fn client_certificate(queue: Queue, call: u64, index: usize) -> Result<Vec<u8>, TrevrpcResult> {
    let read = |to: &mut [u8]| {
        let (to, capacity, mut len) = (to.as_mut_ptr(), to.len(), 0);
        // SAFETY: the queue is alive, and there is room.
        let read = unsafe {
            trevrpc_call_client_certificate(queue.0, call, index, to, capacity, &raw mut len)
        };
        if read == TrevrpcResult::Ok {
            Ok(len)
        } else {
            Err(read)
        }
    };
    let mut certificate = vec![0; read(&mut [])?];
    read(&mut certificate)?;
    Ok(certificate)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_has_certificates_by_name_which_are_replaced_together() {
    let made = Made::new("/test.Echo/Unary");
    let [default, a, wild] = ["localhost", "a.test", "*.b.test"].map(|name| issued(name, false));
    let names = [named(b"A.test", &a), named(b"*.b.test", &wild)];
    let serving = Serving::start(made.queue, |options| {
        options.certificate = bytes(default.chain.as_bytes());
        options.private_key = bytes(default.key.as_bytes());
        options.named_certificates = names.as_ptr();
        options.named_certificates_len = names.len();
    });
    let serving = serving.listening().await;
    let presents = async |name: &str, expected: &Issued| {
        let presented = serving.presents(name, QMUX).await;
        assert_eq!(presented.as_ref(), Some(&expected.der), "{name}");
    };
    presents("a.test", &a).await;
    presents("x.b.test", &wild).await;
    for name in ["b.test", "x.y.b.test", "other.test", "127.0.0.1"] {
        presents(name, &default).await;
    }

    // If one of them is invalid, all of the others stay as well.
    let renewed = issued("a.test", false);
    let mismatched = TrevrpcNamedCertificate {
        private_key: bytes(a.key.as_bytes()),
        ..named(b"*.b.test", &wild)
    };
    for refused in [
        [named(b"a.test", &renewed), mismatched],
        [named(b"a.test", &renewed), named(b"127.0.0.1", &wild)],
        [named(b"a.test", &renewed), named(b"A.test.", &wild)],
    ] {
        let set = serving.set_certificates(&renewed, &refused);
        assert_eq!(set, TrevrpcResult::InvalidArgument);
    }
    presents("a.test", &a).await;
    presents("other.test", &default).await;

    let set = serving.set_certificates(&default, &[named(b"a.test", &renewed)]);
    assert_eq!(set, TrevrpcResult::Ok);
    presents("a.test", &renewed).await;
    presents("x.b.test", &default).await;
    serving.stop().await;
    made.free().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_has_the_verified_certificate_of_its_client() {
    let (server, client) = (Made::new("/test.Echo/Unary"), Made::new("/test.Echo/Unary"));
    let (own, authority) = (issued("localhost", false), Authority::new());
    let route = TrevrpcRoute {
        method: server.method,
        has_priority: 0,
        urgency: 0,
        incremental: 0,
        user_data: 0,
    };
    let serving = Serving::start(server.queue, |options| {
        options.certificate = bytes(own.chain.as_bytes());
        options.private_key = bytes(own.key.as_bytes());
        options.verify_clients = 1;
        options.optional_client_certificates = 1;
        options.client_authorities = bytes(authority.pem.as_bytes());
        options.routes = &raw const route;
        options.routes_len = 1;
        options.authorize = 1;
    });
    let serving = serving.listening().await;
    let [udp, tcp] = serving.ports();
    let billing = authority.issue("billing.test");
    for (transport, port) in [(QUIC, udp), (QMUX_TCP, tcp)] {
        for certificate in [Some(&billing), None] {
            let url = format!("https://127.0.0.1:{port}");
            let channel = client.queue.connect(&url, &own.chain, |options| {
                options.transport = transport;
                if let Some(Issued { chain, key, .. }) = certificate {
                    options.certificate = bytes(chain.as_bytes());
                    options.private_key = bytes(key.as_bytes());
                }
            });
            let (kind, ..) = client.queue.next().await;
            assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
            client.queue.call(channel, client.method, b"");
            let expected = certificate.map_or_else(Vec::new, |issued| issued.der.to_vec());
            // The authorizer sees it, and the handler, which gets the same handle.
            let (call, kind, ..) = server.queue.next_with_handle().await;
            assert_eq!(kind, TrevrpcEventKind::CallAuthorize);
            assert_eq!(
                client_certificate(server.queue, call, 0),
                Ok(expected.clone())
            );
            // SAFETY: the queue is alive.
            let accepted =
                unsafe { trevrpc_ffi::server::trevrpc_call_accept(server.queue.0, call) };
            assert_eq!(accepted, TrevrpcResult::Ok);
            let (_, kind, ..) = server.queue.next_with_handle().await;
            assert_eq!(kind, TrevrpcEventKind::CallReceived);
            assert_eq!(client_certificate(server.queue, call, 0), Ok(expected));
            assert_eq!(client_certificate(server.queue, call, 1), Ok(Vec::new()));
            // SAFETY: the queue is alive, and a success needs no end.
            let answered =
                unsafe { trevrpc_call_end(server.queue.0, call, ptr::null::<TrevrpcCallEnd>()) };
            assert_eq!(answered, TrevrpcResult::Ok);
            let gone = client_certificate(server.queue, call, 0);
            assert_eq!(gone, Err(TrevrpcResult::Ended));
            let (kind, code, _) = client.queue.next().await;
            assert_eq!((kind, code), (TrevrpcEventKind::CallEnded, 0));
        }
    }
    client.free().await;
    serving.stop().await;
    server.free().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mistakes_with_certificates_fail_the_start() {
    let made = Made::new("/test.Echo/Unary");
    let (own, authority) = (issued("localhost", false), Authority::new());
    let (chain, key) = (bytes(own.chain.as_bytes()), bytes(own.key.as_bytes()));
    let ca = bytes(authority.pem.as_bytes());
    let names = [
        [named(b"a.test", &own), named(b"a.test", &own)],
        [named(b"a.test", &own), named(b"not a name", &own)],
    ];
    // Each would let in clients that it should not, or is a name that no client would get.
    for (verify, authorities, optional, later, named) in [
        (1, NOTHING, 0, 0, None),
        (1, NOTHING, 1, 0, None),
        (1, bytes(b"no authority"), 1, 0, None),
        (1, key, 0, 0, None),
        (0, ca, 0, 0, None),
        (0, NOTHING, 1, 0, None),
        (0, NOTHING, 0, 0, names.first()),
        (0, NOTHING, 0, 0, names.last()),
        (0, NOTHING, 0, 1, names.first()),
    ] {
        Serving::start(made.queue, |options| {
            options.certificate = if later == 0 { chain } else { NOTHING };
            options.private_key = if later == 0 { key } else { NOTHING };
            options.certificate_later = later;
            options.verify_clients = verify;
            options.client_authorities = authorities;
            options.optional_client_certificates = optional;
            if let Some(named) = named {
                options.named_certificates = named.as_ptr();
                options.named_certificates_len = named.len();
            }
        });
        let (kind, code, _) = made.queue.next().await;
        let expected = (TrevrpcEventKind::ServerStopped, INVALID_ARGUMENT);
        assert_eq!((kind, code), expected);
    }

    // A channel needs both, and those that match.
    let other = issued("localhost", false);
    for (certificate, private_key) in [
        (chain, NOTHING),
        (NOTHING, key),
        (chain, bytes(other.key.as_bytes())),
    ] {
        made.queue.connect("https://127.0.0.1:1", "", |options| {
            options.certificate = certificate;
            options.private_key = private_key;
        });
        let (kind, code, _) = made.queue.next().await;
        let expected = (TrevrpcEventKind::ChannelClosed, INVALID_ARGUMENT);
        assert_eq!((kind, code), expected);
    }
    made.free().await;
}

#[test]
fn certificates_tell_whom_they_are_for() {
    let is_for = |certificate: &CertificateDer<'_>, name: &[u8]| {
        // SAFETY: the bytes are valid.
        unsafe { trevrpc_certificate_is_for(bytes(certificate), bytes(name)) }
    };
    let (billing, address) = (issued("billing.test", false), issued("10.0.0.1", false));
    assert_eq!(is_for(&billing.der, b"billing.test"), 1);
    assert_eq!(is_for(&billing.der, b"Billing.test"), 1);
    assert_eq!(is_for(&address.der, b"10.0.0.1"), 1);
    for name in [
        b"other.test".as_slice(),
        b"a.billing.test",
        b"10.0.0.1",
        b"",
        b"\xff",
    ] {
        assert_eq!(is_for(&billing.der, name), 0, "{name:?}");
    }
    assert_eq!(
        is_for(
            &CertificateDer::from(&b"no certificate"[..]),
            b"billing.test"
        ),
        0
    );
    assert_eq!(is_for(&CertificateDer::from(&b""[..]), b"billing.test"), 0);
}

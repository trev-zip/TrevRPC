//! Answers the TLS-ALPN-01 challenges of an ACME certificate authority through the C ABI, also before
//! the server has a certificate.
#![cfg(feature = "server")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

#[path = "support/client.rs"]
mod client;
#[path = "support/serving.rs"]
mod serving;

use std::ptr;

use trevrpc_ffi::server::{
    TrevrpcDevelopmentCertificate, trevrpc_development_certificate_free,
    trevrpc_development_certificate_new,
};
use trevrpc_ffi::{TrevrpcEventKind, TrevrpcResult};

use client::{Made, QUIC, bytes};
use serving::{CHALLENGE, INVALID_ARGUMENT, QMUX, Serving, issued};

const UNIMPLEMENTED: u32 = 12;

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

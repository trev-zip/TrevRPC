//! Loses a channel's connection under it, over QUIC and over `QMux` on TCP: its events say so, a call
//! made meanwhile fails, and one made once there is a connection again works.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

#[path = "support/client.rs"]
mod client;

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use tokio::task::JoinHandle;
use trevrpc::server::{DevelopmentCertificate, Server};
use trevrpc::tcp::TcpFallback;
use trevrpc_ffi::{TrevrpcEventKind, TrevrpcResult, TrevrpcStats, trevrpc_channel_stats};

use client::{Made, QUIC, Queue};

/// `TrevrpcTransport`s.
const NO_TRANSPORT: u32 = 0;
const QMUX: u32 = 2;

/// A status code.
const UNAVAILABLE: u32 = 14;

/// A server that listens on UDP and TCP at `addr`, whose port may be 0, until its task is aborted.
/// Other sockets may have either port, so this tries again, with another pair if the port is 0.
async fn listen(
    certificate: &DevelopmentCertificate,
    addr: SocketAddr,
) -> (SocketAddr, quinn::Endpoint, JoinHandle<()>) {
    let mut server = Server::new();
    server.route_with_context("/test.Echo/Unary", |_context, body| async move {
        Ok(body.to_vec())
    });
    let config = server
        .quic_config(certificate.server_config())
        .expect("a QUIC configuration");
    let bind = || {
        let listener = trevrpc::tcp::bind(addr)?;
        let addr = listener.local_addr()?;
        let endpoint = quinn::Endpoint::server(config.clone(), addr)?;
        Ok((addr, endpoint, listener))
    };
    let (addr, endpoint, listener) =
        trevrpc::udp::bind_retrying(Duration::from_secs(10), std::future::pending(), bind)
            .await
            .expect("a UDP and a TCP port of the same number");
    let tcp = TcpFallback::new(listener, server.tcp_tls_config(certificate.server_config()));
    let serving = server.serve_with_tcp(endpoint.clone(), tcp, std::future::pending());
    let task = tokio::spawn(async move {
        let _ = serving.await;
    });
    (addr, endpoint, task)
}

/// The transport of the channel's connection.
fn connection_transport(queue: Queue, channel: u64) -> u32 {
    let mut stats = std::mem::MaybeUninit::<TrevrpcStats>::uninit();
    // SAFETY: there is room for the stats, which are written if the result says so.
    unsafe {
        let read = trevrpc_channel_stats(queue.0, channel, stats.as_mut_ptr());
        assert_eq!(read, TrevrpcResult::Ok);
        stats.assume_init().transport
    }
}

/// `transport` is that of the channel's options, and then of its connection.
async fn reconnects(transport: u32) {
    let certificate = DevelopmentCertificate::new().expect("a certificate");
    let roots = certificate.pem().expect("a PEM certificate");
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let (addr, endpoint, serving) = listen(&certificate, loopback).await;

    let made = Made::new("/test.Echo/Unary");
    let (queue, method) = (made.queue, made.method);
    let channel = queue.connect(&format!("https://{addr}"), &roots, |options| {
        options.transport = transport;
        // Which is how long the call that finds no server takes over QUIC.
        options.connect_timeout_ms = 3000;
    });
    let (kind, ..) = queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
    assert_eq!(connection_transport(queue, channel), transport);
    queue.call(channel, method, b"first");
    let answered = queue.next().await;
    assert_eq!(
        answered,
        (TrevrpcEventKind::CallEnded, 0, b"first".to_vec())
    );

    // The server goes, and tells its clients so.
    endpoint.close(0_u32.into(), b"gone");
    serving.abort();
    let _ = serving.await;
    let (kind, ..) = queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelDisconnected);
    assert_eq!(connection_transport(queue, channel), NO_TRANSPORT);

    // Another takes its place, once the port is free.
    tokio::time::timeout(Duration::from_secs(10), endpoint.wait_idle())
        .await
        .expect("the endpoint should have no connections left");
    drop(endpoint);
    while std::net::UdpSocket::bind(addr).is_err() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    queue.call(channel, method, b"meanwhile");
    let failed = queue.next().await;
    assert_eq!(
        failed,
        (TrevrpcEventKind::CallEnded, UNAVAILABLE, Vec::new()),
        "nobody answers"
    );
    let (_, endpoint, serving) = listen(&certificate, addr).await;
    let (kind, ..) = queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
    queue.call(channel, method, b"second");
    let answered = queue.next().await;
    assert_eq!(
        answered,
        (TrevrpcEventKind::CallEnded, 0, b"second".to_vec())
    );

    made.free().await;
    drop(endpoint);
    serving.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quic_channel_says_when_it_is_disconnected() {
    reconnects(QUIC).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_qmux_channel_says_when_it_is_disconnected() {
    reconnects(QMUX).await;
}

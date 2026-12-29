//! Loses a channel's connection under it, over QUIC and over `QMux` on TCP: its events say so, a call
//! made meanwhile fails, and one made once there is a connection again works.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "a test fails by panicking"
)]

use std::net::{Ipv4Addr, SocketAddr};
use std::ptr;
use std::time::Duration;

use tokio::task::JoinHandle;
use trevrpc::server::{DevelopmentCertificate, Server};
use trevrpc::tcp::TcpFallback;
use trevrpc_ffi::{
    TrevrpcBytes, TrevrpcChannelOptions, TrevrpcEvent, TrevrpcEventKind, TrevrpcMethod,
    TrevrpcMethodOptions, TrevrpcQueue, TrevrpcResult, TrevrpcRuntime, TrevrpcStats,
    trevrpc_call_start, trevrpc_channel_connect, trevrpc_channel_stats, trevrpc_event_release,
    trevrpc_method_free, trevrpc_method_new, trevrpc_queue_free, trevrpc_queue_new,
    trevrpc_queue_poll, trevrpc_runtime_free, trevrpc_runtime_new,
};

const fn bytes(text: &[u8]) -> TrevrpcBytes {
    TrevrpcBytes {
        data: text.as_ptr(),
        len: text.len(),
    }
}

/// `TrevrpcTransport`s.
const NO_TRANSPORT: u32 = 0;
const QUIC: u32 = 1;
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

/// A queue, which is used from the test's thread and those that block for it.
#[derive(Clone, Copy)]
struct Queue(*mut TrevrpcQueue);

// SAFETY: any thread may use a queue, and this is freed last.
unsafe impl Send for Queue {}

impl Queue {
    /// Takes the next event, which must come, and returns its kind, status code and message.
    async fn next(self) -> (TrevrpcEventKind, u32, Vec<u8>) {
        tokio::task::spawn_blocking(move || {
            let queue = self;
            let mut events = Vec::<TrevrpcEvent>::with_capacity(1);
            let mut count = 0;
            // SAFETY: there is room for one event, and the queue is alive.
            let polled = unsafe {
                trevrpc_queue_poll(queue.0, events.as_mut_ptr(), 1, 30_000, &raw mut count)
            };
            assert_eq!(
                (polled, count),
                (TrevrpcResult::Ok, 1),
                "an event should come"
            );
            // SAFETY: the poll wrote it, and what it points to is there until it is released.
            unsafe {
                events.set_len(1);
                let event = &mut events[0];
                let message = if event.message.len == 0 {
                    Vec::new()
                } else {
                    std::slice::from_raw_parts(event.message.data, event.message.len).to_vec()
                };
                let taken = (event.kind, event.code, message);
                trevrpc_event_release(event);
                taken
            }
        })
        .await
        .expect("the poll should not panic")
    }

    /// The transport of the channel's connection.
    fn transport(self, channel: u64) -> u32 {
        let mut stats = std::mem::MaybeUninit::<TrevrpcStats>::uninit();
        // SAFETY: there is room for the stats, which are written if the result says so.
        unsafe {
            let read = trevrpc_channel_stats(self.0, channel, stats.as_mut_ptr());
            assert_eq!(read, TrevrpcResult::Ok);
            stats.assume_init().transport
        }
    }

    /// Starts a unary call that echoes `request`.
    fn call(self, channel: u64, method: *const TrevrpcMethod, request: &[u8]) {
        let mut call = 0;
        // SAFETY: the pointers are valid.
        let started = unsafe {
            trevrpc_call_start(
                self.0,
                channel,
                method,
                bytes(request),
                ptr::null(),
                &raw mut call,
            )
        };
        assert_eq!(started, TrevrpcResult::Ok);
    }
}

/// What a test made of the library, to free.
struct Made {
    queue: Queue,
    runtime: *mut TrevrpcRuntime,
    method: *mut TrevrpcMethod,
}

// SAFETY: any thread may free them.
unsafe impl Send for Made {}

impl Made {
    fn free(self) {
        // SAFETY: nothing uses them any more.
        unsafe {
            trevrpc_method_free(self.method);
            trevrpc_queue_free(self.queue.0);
            trevrpc_runtime_free(self.runtime);
        }
    }
}

/// `transport` is that of the channel's options, and then of its connection.
async fn reconnects(transport: u32) {
    let certificate = DevelopmentCertificate::new().expect("a certificate");
    let roots = certificate.pem().expect("a PEM certificate");
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let (addr, endpoint, serving) = listen(&certificate, loopback).await;

    let runtime = trevrpc_runtime_new(1);
    // SAFETY: the runtime was just made.
    let queue = Queue(unsafe { trevrpc_queue_new(runtime) });
    assert!(!queue.0.is_null(), "a queue");
    let url = format!("https://{addr}");
    // SAFETY: zeros are what the options have unless they are set.
    let mut options: TrevrpcChannelOptions = unsafe { std::mem::zeroed() };
    options.url = bytes(url.as_bytes());
    options.server_name = bytes(b"localhost");
    options.root_certificates = bytes(roots.as_bytes());
    options.transport = transport;
    // Which is how long the call that finds no server takes over QUIC.
    options.connect_timeout_ms = 3000;
    // SAFETY: as above.
    let mut method_options: TrevrpcMethodOptions = unsafe { std::mem::zeroed() };
    method_options.path = bytes(b"/test.Echo/Unary");
    let (mut channel, mut method) = (0, ptr::null_mut());
    // SAFETY: the pointers are valid.
    unsafe {
        let connecting = trevrpc_channel_connect(queue.0, &raw const options, &raw mut channel);
        assert_eq!(connecting, TrevrpcResult::Ok);
        let made = trevrpc_method_new(&raw const method_options, &raw mut method);
        assert_eq!(made, TrevrpcResult::Ok);
    }
    let (kind, ..) = queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
    assert_eq!(queue.transport(channel), transport);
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
    assert_eq!(queue.transport(channel), NO_TRANSPORT);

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

    let made = Made {
        queue,
        runtime,
        method,
    };
    tokio::task::spawn_blocking(move || made.free())
        .await
        .expect("freeing should not panic");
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

//! Answers the HTTP requests of clients that are at hand in Rust through the C ABI.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]
#![allow(clippy::indexing_slicing, reason = "a test fails by panicking")]
#![allow(clippy::panic, reason = "a test fails by panicking")]

use std::net::{Ipv4Addr, SocketAddr};
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf as _, Bytes};
use h2::client::SendRequest;
use http::{HeaderMap, Request, Response, StatusCode};
use quinn::crypto::rustls::QuicClientConfig;
use quinn::rustls::pki_types::pem::PemObject as _;
use quinn::rustls::pki_types::{CertificateDer, ServerName};
use quinn::rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use trevrpc_ffi::server::{
    TrevrpcCallEnd, TrevrpcCallInfo, TrevrpcDevelopmentCertificate, TrevrpcServerOptions,
    trevrpc_call_end, trevrpc_call_info, trevrpc_development_certificate_free,
    trevrpc_development_certificate_new, trevrpc_development_certificate_pem, trevrpc_http_respond,
    trevrpc_server_ports, trevrpc_server_start, trevrpc_server_stop,
};
use trevrpc_ffi::{
    TrevrpcBytes, TrevrpcEvent, TrevrpcEventKind, TrevrpcMessages, TrevrpcMetadata, TrevrpcQueue,
    TrevrpcResult, TrevrpcRuntime, trevrpc_call_receive, trevrpc_call_send, trevrpc_event_release,
    trevrpc_messages_release, trevrpc_queue_free, trevrpc_queue_new, trevrpc_queue_poll,
    trevrpc_runtime_free, trevrpc_runtime_new,
};

/// Status codes.
const CANCELLED: u32 = 1;
const INTERNAL: u32 = 13;
const UNAVAILABLE: u32 = 14;

/// The `user_data` of the server.
const SERVER: u64 = 7;

/// How long what must happen may take on a busy machine.
const LIMIT: Duration = Duration::from_secs(30);

/// Waits for something that must happen.
async fn soon<T>(what: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, what)
        .await
        .expect("it should happen in time")
}

const fn bytes(data: &[u8]) -> TrevrpcBytes {
    TrevrpcBytes {
        data: data.as_ptr(),
        len: data.len(),
    }
}

fn copy(data: TrevrpcBytes) -> Vec<u8> {
    if data.len == 0 {
        return Vec::new();
    }
    // SAFETY: the library wrote it, and what it is of is not released.
    unsafe { std::slice::from_raw_parts(data.data, data.len) }.to_vec()
}

fn text(data: TrevrpcBytes) -> String {
    String::from_utf8(copy(data)).expect("text")
}

/// What a request asks for.
#[derive(Debug)]
struct Asked {
    method: String,
    authority: String,
    path: String,
    version: u32,
    peer: (Vec<u8>, u32),
    headers: Vec<(String, String)>,
}

/// An event, whose data is copied.
#[derive(Debug)]
struct Event {
    kind: TrevrpcEventKind,
    handle: u64,
    code: u32,
    http: Option<Asked>,
}

#[derive(Clone, Copy)]
struct Queue(*mut TrevrpcQueue);

impl Queue {
    /// Takes the next event, waiting for this long.
    fn poll(self, wait: Duration) -> Option<Event> {
        let mut events = Vec::<TrevrpcEvent>::with_capacity(1);
        let mut count = 0;
        let millis = u32::try_from(wait.as_millis()).expect("a short wait");
        // SAFETY: there is room for one event, and the queue is alive.
        let polled = tokio::task::block_in_place(|| unsafe {
            trevrpc_queue_poll(self.0, events.as_mut_ptr(), 1, millis, &raw mut count)
        });
        assert_eq!(polled, TrevrpcResult::Ok);
        if count == 0 {
            return None;
        }
        // SAFETY: the poll wrote it, and what it points to is there until it is released.
        unsafe {
            events.set_len(1);
            let event = &mut events[0];
            let http = event.http.as_ref().map(|http| {
                assert_eq!(event.user_data, SERVER);
                let headers = if event.headers_len == 0 {
                    &[]
                } else {
                    std::slice::from_raw_parts(event.headers, event.headers_len)
                };
                let len = usize::try_from(http.address_len).expect("a length");
                Asked {
                    method: text(http.method),
                    authority: text(http.authority),
                    path: text(http.path),
                    version: http.version,
                    peer: (http.address[..len].to_vec(), http.port),
                    headers: headers
                        .iter()
                        .map(|header| (text(header.key), text(header.value)))
                        .collect(),
                }
            });
            let taken = Event {
                kind: event.kind,
                handle: event.handle,
                code: event.code,
                http,
            };
            trevrpc_event_release(event);
            assert!(event.http.is_null() && event.headers.is_null());
            Some(taken)
        }
    }

    /// Takes the next event, which must come and be of this kind.
    fn next(self, kind: TrevrpcEventKind) -> Event {
        let event = self.poll(LIMIT).expect("an event should come");
        assert_eq!(event.kind, kind, "{event:?}");
        event
    }

    /// Takes the next request.
    fn request(self) -> (u64, Asked) {
        let event = self.next(TrevrpcEventKind::HttpRequest);
        (event.handle, event.http.expect("what it asks for"))
    }

    /// Takes the last event of a request, which others may come before, and returns its code.
    fn ended(self, request: u64) -> u32 {
        loop {
            let event = self.poll(LIMIT).expect("an event should come");
            assert_eq!(event.handle, request, "{event:?}");
            if event.kind == TrevrpcEventKind::CallEnded {
                assert_eq!(self.poll(Duration::ZERO).map(|event| event.handle), None);
                return event.code;
            }
        }
    }

    fn respond(self, request: u64, status: u32, headers: &[(&str, &str)]) -> TrevrpcResult {
        let headers = headers.iter().map(|(name, value)| TrevrpcMetadata {
            key: bytes(name.as_bytes()),
            value: bytes(value.as_bytes()),
        });
        let headers = headers.collect::<Vec<_>>();
        // SAFETY: the queue is alive, and the headers are.
        unsafe { trevrpc_http_respond(self.0, request, status, headers.as_ptr(), headers.len()) }
    }

    fn send(self, request: u64, part: &[u8]) -> TrevrpcResult {
        // SAFETY: the queue is alive, and the part is.
        unsafe { trevrpc_call_send(self.0, request, bytes(part), ptr::null()) }
    }

    fn end(self, request: u64, code: u32, last: &[u8]) -> TrevrpcResult {
        // SAFETY: zeros are what it has unless they are set.
        let mut end: TrevrpcCallEnd = unsafe { std::mem::zeroed() };
        end.code = code;
        end.message = bytes(last);
        // SAFETY: the queue is alive, and the last part is.
        unsafe { trevrpc_call_end(self.0, request, &raw const end) }
    }

    /// The parts of the body that arrived.
    fn receive(self, request: u64) -> Vec<Vec<u8>> {
        let mut messages = std::mem::MaybeUninit::<TrevrpcMessages>::uninit();
        // SAFETY: there is room for the messages, which are written and not released before they are
        // copied.
        unsafe {
            let received = trevrpc_call_receive(self.0, request, messages.as_mut_ptr());
            assert_eq!(received, TrevrpcResult::Ok);
            let mut messages = messages.assume_init();
            let parts = if messages.len == 0 {
                Vec::new()
            } else {
                std::slice::from_raw_parts(messages.items, messages.len)
                    .iter()
                    .map(|message| copy(message.body))
                    .collect()
            };
            trevrpc_messages_release(&raw mut messages);
            parts
        }
    }

    /// The whole body.
    fn body(self, request: u64) -> Vec<u8> {
        let mut body = Vec::new();
        loop {
            let event = self.poll(LIMIT).expect("an event should come");
            assert_eq!(event.handle, request, "{event:?}");
            match event.kind {
                TrevrpcEventKind::Readable => body.extend(self.receive(request).concat()),
                TrevrpcEventKind::RequestsEnded => {
                    assert_eq!(event.code, 0);
                    return body;
                }
                _ => panic!("{event:?}"),
            }
        }
    }
}

/// A server that takes HTTP requests, in two queues.
struct Served {
    runtime: *mut TrevrpcRuntime,
    queues: [Queue; 2],
    certificate: *mut TrevrpcDevelopmentCertificate,
    server: u64,
    udp: SocketAddr,
    tcp: SocketAddr,
}

impl Served {
    /// Whose requests go to the first `queues` of the two.
    fn new(queues: usize, set: impl FnOnce(&mut TrevrpcServerOptions)) -> Self {
        let runtime = trevrpc_runtime_new(1);
        // SAFETY: the runtime was just made.
        let made = [(); 2].map(|()| Queue(unsafe { trevrpc_queue_new(runtime) }));
        let mut certificate = ptr::null_mut();
        let host = bytes(b"localhost");
        // SAFETY: there is one host, and room for a pointer.
        let new = unsafe {
            trevrpc_development_certificate_new(&raw const host, 1, &raw mut certificate)
        };
        assert_eq!(new, TrevrpcResult::Ok);
        let taking = [made[0].0.cast_const(), made[1].0.cast_const()];
        // SAFETY: zeros are what the options have unless they are set.
        let mut options: TrevrpcServerOptions = unsafe { std::mem::zeroed() };
        options.address = bytes(b"127.0.0.1");
        options.development_certificate = certificate;
        options.http_requests = 1;
        options.queues = taking.as_ptr();
        options.queues_len = queues;
        options.user_data = SERVER;
        set(&mut options);
        let (mut server, mut udp, mut tcp) = (0, 0, 0);
        // SAFETY: the options are valid, and there is room for a handle.
        let started =
            unsafe { trevrpc_server_start(made[0].0, &raw const options, &raw mut server) };
        assert_eq!(started, TrevrpcResult::Ok);
        made[0].next(TrevrpcEventKind::ServerListening);
        // SAFETY: there is room for the ports.
        let ports = unsafe { trevrpc_server_ports(made[0].0, server, &raw mut udp, &raw mut tcp) };
        assert_eq!(ports, TrevrpcResult::Ok);
        let at = |port| SocketAddr::from((Ipv4Addr::LOCALHOST, u16::try_from(port).expect("one")));
        Self {
            runtime,
            queues: made,
            certificate,
            server,
            udp: at(udp),
            tcp: at(tcp),
        }
    }

    fn tls(&self, alpn: &[u8]) -> ClientConfig {
        let mut pem = vec![0; 16 * 1024];
        let mut len = 0;
        // SAFETY: there is room for as much as it says, and for the length.
        let read = unsafe {
            trevrpc_development_certificate_pem(
                self.certificate,
                pem.as_mut_ptr(),
                pem.len(),
                &raw mut len,
            )
        };
        assert_eq!(read, TrevrpcResult::Ok);
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(&pem[..len]) {
            roots
                .add(certificate.expect("a certificate"))
                .expect("a root");
        }
        let mut tls = trevrpc::crypto::client_config_builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![alpn.to_vec()];
        tls
    }

    async fn connect_tls(&self, alpn: &[u8]) -> tokio_rustls::client::TlsStream<TcpStream> {
        let stream = TcpStream::connect(self.tcp).await.expect("a connection");
        let connector = tokio_rustls::TlsConnector::from(Arc::new(self.tls(alpn)));
        let name = ServerName::try_from("localhost").expect("a name");
        connector.connect(name, stream).await.expect("a handshake")
    }

    async fn http2(&self) -> SendRequest<Bytes> {
        let tls = self.connect_tls(b"h2").await;
        let (sender, connection) = h2::client::handshake(tls).await.expect("HTTP/2");
        tokio::spawn(connection);
        sender
    }

    fn stop(&self) {
        // SAFETY: the queue is alive.
        let stopping = unsafe { trevrpc_server_stop(self.queues[0].0, self.server) };
        assert_eq!(stopping, TrevrpcResult::Ok);
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        // SAFETY: nothing uses them any more. A queue that a test freed is null.
        tokio::task::block_in_place(|| unsafe {
            for queue in self.queues {
                trevrpc_queue_free(queue.0);
            }
            trevrpc_development_certificate_free(self.certificate);
            trevrpc_runtime_free(self.runtime);
        });
    }
}

fn request(method: &str, path: &str) -> Request<()> {
    Request::builder()
        .method(method)
        .uri(format!("https://localhost{path}"))
        .header("x-test", "value")
        .body(())
        .expect("a request")
}

async fn read(mut body: h2::RecvStream) -> Result<Vec<u8>, h2::Error> {
    let mut read = Vec::new();
    while let Some(part) = body.data().await {
        let part = part?;
        body.flow_control().release_capacity(part.len())?;
        read.extend_from_slice(&part);
    }
    Ok(read)
}

/// Sends a request over HTTP/2 whose body is `body`, and returns the response's.
async fn exchange2(
    sender: &SendRequest<Bytes>,
    request: Request<()>,
    body: &'static [u8],
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut sender = sender.clone().ready().await.expect("a connection");
    let (response, mut send) = sender.send_request(request, false).expect("a stream");
    send.send_data(Bytes::from_static(body), true)
        .expect("a stream that takes a body");
    let response = response.await.expect("a response");
    let (head, body) = response.into_parts();
    let body = read(body).await.expect("a whole body");
    (head.status, head.headers, body)
}

/// Answers a request, and tries what it does not allow. Returns what the client asked for.
fn answer(queue: Queue) -> (Asked, Vec<u8>) {
    let (handle, asked) = queue.request();
    let body = queue.body(handle);
    assert_eq!(queue.receive(handle), Vec::<Vec<u8>>::new());

    // The head comes first, and once.
    assert_eq!(queue.send(handle, b"x"), TrevrpcResult::InvalidArgument);
    for status in [0, 100, 199, 1000, 65736] {
        let refused = queue.respond(handle, status, &[]);
        assert_eq!(refused, TrevrpcResult::InvalidArgument, "{status}");
    }
    for header in [("no spaces", "x"), ("", "x"), ("name", "line\nbreak")] {
        let refused = queue.respond(handle, 200, &[header]);
        assert_eq!(refused, TrevrpcResult::InvalidArgument, "{header:?}");
    }
    let headers = [("Set-Cookie", "a=1"), ("set-cookie", "b=2")];
    assert_eq!(queue.respond(handle, 404, &headers), TrevrpcResult::Ok);
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Finished);
    // It is no call.
    let mut info = std::mem::MaybeUninit::<TrevrpcCallInfo>::uninit();
    // SAFETY: there is room for it.
    let info = unsafe { trevrpc_call_info(queue.0, handle, info.as_mut_ptr()) };
    assert_eq!(info, TrevrpcResult::InvalidArgument);

    assert_eq!(queue.send(handle, b"one "), TrevrpcResult::Ok);
    assert_eq!(queue.send(handle, b""), TrevrpcResult::Ok);
    assert_eq!(queue.send(handle, b"two "), TrevrpcResult::Ok);
    assert_eq!(queue.end(handle, 0, b"three"), TrevrpcResult::Ok);
    // Which releases it.
    assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ended);
    assert_eq!(queue.send(handle, b"four"), TrevrpcResult::Ended);
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ended);
    (asked, body)
}

fn check(asked: &Asked, authority: &str, version: u32) {
    assert_eq!(asked.method, "POST");
    assert_eq!(asked.path, "/a%20path?query=1&more");
    assert_eq!((&*asked.authority, asked.version), (authority, version));
    assert_eq!(asked.peer.0, [127, 0, 0, 1]);
    assert_ne!(asked.peer.1, 0);
    let tests = asked.headers.iter().filter(|(name, _)| name == "x-test");
    let tests = tests.map(|(_, value)| &**value).collect::<Vec<_>>();
    assert_eq!(tests, ["value"]);
}

fn check_reply(status: StatusCode, headers: &HeaderMap, body: &[u8]) {
    assert_eq!(status, StatusCode::NOT_FOUND);
    let cookies = headers.get_all("set-cookie").iter().collect::<Vec<_>>();
    assert_eq!(cookies, ["a=1", "b=2"]);
    assert_eq!(body, b"one two three");
}

const PATH: &str = "/a%20path?query=1&more";

#[tokio::test(flavor = "multi_thread")]
async fn a_request_over_http1_is_answered() {
    let served = Served::new(1, |_| {});
    let mut tls = served.connect_tls(b"http/1.1").await;
    let head = format!(
        "POST {PATH} HTTP/1.1\r\nHost: localhost:9\r\nX-Test: value\r\nConnection: close\r\n\
         Content-Length: 4\r\n\r\nbody"
    );
    tls.write_all(head.as_bytes())
        .await
        .expect("a sent request");
    let (asked, body) = answer(served.queues[0]);
    check(&asked, "localhost:9", 1);
    assert_eq!(body, b"body");
    let mut response = String::new();
    soon(tls.read_to_string(&mut response))
        .await
        .expect("a response");
    assert!(
        response.starts_with("HTTP/1.1 404 Not Found\r\n"),
        "{response}"
    );
    assert!(response.contains("set-cookie: a=1\r\nset-cookie: b=2\r\n"));
    assert!(response.contains("three"), "{response}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_over_http2_is_answered() {
    let served = Served::new(1, |_| {});
    let sender = served.http2().await;
    let exchange =
        tokio::spawn(async move { exchange2(&sender, request("POST", PATH), b"body").await });
    let (asked, body) = answer(served.queues[0]);
    check(&asked, "localhost", 2);
    assert_eq!(body, b"body");
    let (status, headers, body) = soon(exchange).await.expect("a response");
    check_reply(status, &headers, &body);
}

type Sender3 = h3::client::SendRequest<h3_quinn::trev_quinn::OpenStreams, Bytes>;
type Stream3 = h3::client::RequestStream<h3_quinn::trev_quinn::BidiStream<Bytes>, Bytes>;

/// An HTTP/3 connection, and the endpoint that it needs.
async fn http3(served: &Served) -> (quinn::Endpoint, Sender3) {
    let endpoint =
        quinn::Endpoint::client(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("an endpoint");
    let tls = QuicClientConfig::try_from(served.tls(b"h3")).expect("a TLS configuration");
    let config = quinn::ClientConfig::new(Arc::new(tls));
    let connection = endpoint
        .connect_with(config, served.udp, "localhost")
        .expect("a connection attempt")
        .await
        .expect("a connection");
    let connection = h3_quinn::trev_quinn::Connection::new(connection);
    let (mut driver, sender) = h3::client::new(connection).await.expect("HTTP/3");
    tokio::spawn(async move {
        let _ = driver.wait_idle().await;
    });
    (endpoint, sender)
}

async fn read3(stream: &mut Stream3) -> (Response<()>, Vec<u8>) {
    let response = soon(stream.recv_response()).await.expect("a response");
    let mut body = Vec::new();
    while let Some(mut part) = soon(stream.recv_data()).await.expect("a whole body") {
        body.extend_from_slice(&part.copy_to_bytes(part.remaining()));
    }
    (response, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_over_http3_is_answered() {
    let served = Served::new(1, |_| {});
    let (_endpoint, mut sender) = http3(&served).await;
    let mut stream = sender
        .send_request(request("POST", PATH))
        .await
        .expect("a stream");
    stream
        .send_data(Bytes::from_static(b"body"))
        .await
        .expect("a sent body");
    stream.finish().await.expect("a finished body");
    let (asked, body) = answer(served.queues[0]);
    check(&asked, "localhost", 3);
    assert_eq!(body, b"body");
    let (response, body) = read3(&mut stream).await;
    check_reply(response.status(), response.headers(), &body);
}

/// Without `http_requests`, nothing changes: there is no HTTP/2, nor HTTP/3, nor an event.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_takes_no_requests_unless_told_to() {
    let served = Served::new(1, |options| options.http_requests = 0);
    let stream = TcpStream::connect(served.tcp).await.expect("a connection");
    let connector = tokio_rustls::TlsConnector::from(Arc::new(served.tls(b"h2")));
    let name = ServerName::try_from("localhost").expect("a name");
    assert!(soon(connector.connect(name, stream)).await.is_err());
}

/// The size of the bodies that are larger than what is read or sent ahead.
const LARGE: usize = 8 << 20;

/// What a server reads ahead of a body, and a part that joins that.
const AHEAD: usize = (64 << 10) + (16 << 10);

#[tokio::test(flavor = "multi_thread")]
async fn a_large_request_body_waits_for_the_application() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let mut sender = served.http2().await.ready().await.expect("a connection");
    let (response, mut send) = sender
        .send_request(request("POST", "/"), false)
        .expect("a stream");
    let upload = tokio::spawn(async move {
        let mut left = LARGE;
        while left > 0 {
            send.reserve_capacity(left);
            let room = std::future::poll_fn(|cx| send.poll_capacity(cx))
                .await
                .expect("an open stream")
                .expect("room");
            let part = room.min(left);
            left -= part;
            send.send_data(Bytes::from(vec![1; part]), left == 0)
                .expect("an open stream");
        }
    });
    let (handle, _) = queue.request();
    let mut received = 0;
    loop {
        let event = queue.poll(LIMIT).expect("an event should come");
        if event.kind == TrevrpcEventKind::RequestsEnded {
            break;
        }
        assert_eq!(event.kind, TrevrpcEventKind::Readable);
        let len = queue.receive(handle).iter().map(Vec::len).sum::<usize>();
        assert!(len <= AHEAD, "{len} bytes were read ahead");
        received += len;
    }
    assert_eq!(received, LARGE);
    soon(upload).await.expect("a sent body");
    assert_eq!(queue.respond(handle, 204, &[]), TrevrpcResult::Ok);
    assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ok);
    let response = soon(response).await.expect("a response");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let body = soon(read(response.into_body())).await;
    assert_eq!(body.expect("a whole body"), b"");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_response_body_waits_for_the_client() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let mut sender = served.http2().await.ready().await.expect("a connection");
    let (response, _) = sender
        .send_request(request("GET", "/"), true)
        .expect("a stream");
    let (handle, _) = queue.request();
    queue.next(TrevrpcEventKind::RequestsEnded);
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
    let part = vec![1; 16 << 10];
    let mut sent = 0;
    // The client takes no more than its window, and the server keeps a little.
    loop {
        match queue.send(handle, &part) {
            TrevrpcResult::Ok => sent += part.len(),
            TrevrpcResult::WouldBlock => {
                // What is on its way makes room until the window is full.
                if queue.poll(Duration::from_millis(200)).is_none() {
                    break;
                }
            }
            result => panic!("{result:?}"),
        }
        assert!(sent < LARGE, "the client reads nothing");
    }
    let response = soon(response).await.expect("a response");
    let reading = tokio::spawn(read(response.into_body()));
    queue.next(TrevrpcEventKind::SendReady);
    while sent < LARGE {
        match queue.send(handle, &part) {
            TrevrpcResult::Ok => sent += part.len(),
            TrevrpcResult::WouldBlock => {
                queue.next(TrevrpcEventKind::SendReady);
            }
            result => panic!("{result:?}"),
        }
    }
    assert_eq!(queue.end(handle, 0, b"end"), TrevrpcResult::Ok);
    let body = soon(reading).await.expect("a task").expect("a whole body");
    assert_eq!(body.len(), sent + 3);
}

/// A client that goes away ends its request, before the head of the response as well as after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_ends_with_its_client() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let ended = |handle| {
        assert_eq!(queue.ended(handle), CANCELLED);
        assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ended);
        assert_eq!(queue.send(handle, b"x"), TrevrpcResult::Ended);
    };

    let mut tls = served.connect_tls(b"http/1.1").await;
    tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("a sent request");
    let (handle, _) = queue.request();
    drop(tls);
    ended(handle);

    // Over a connection that goes on.
    let sender = served.http2().await;
    for headed in [false, true] {
        let mut sender = sender.clone().ready().await.expect("a connection");
        let (response, send) = sender
            .send_request(request("GET", "/"), false)
            .expect("a stream");
        let (handle, _) = queue.request();
        if headed {
            assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
            let response = soon(response).await.expect("a response");
            drop(response);
        } else {
            drop(response);
        }
        drop(send);
        ended(handle);
    }

    let (_endpoint, mut sender) = http3(&served).await;
    for headed in [false, true] {
        let sending = sender.send_request(request("GET", "/"));
        let mut stream = sending.await.expect("a stream");
        let (handle, _) = queue.request();
        if headed {
            assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
            soon(stream.recv_response()).await.expect("a response");
        }
        stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
        ended(handle);
    }
}

/// An answer that crosses the end of its request says so, and the event of the end still comes.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_ended_before_its_answer_still_says_how() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let mut tls = served.connect_tls(b"http/1.1").await;
    tls.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("a sent request");
    let (handle, _) = queue.request();
    queue.next(TrevrpcEventKind::RequestsEnded);
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
    drop(tls);
    // Without taking an event, until the library knows.
    soon(async {
        while queue.send(handle, b"") != TrevrpcResult::Ended {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ended);
    assert_eq!(queue.ended(handle), CANCELLED);
    assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ended);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_response_is_500_or_cut_off() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let sender = served.http2().await;
    // Without a head, it is a failure however it ends.
    for code in [0, INTERNAL] {
        let sender = sender.clone();
        let exchange =
            tokio::spawn(async move { exchange2(&sender, request("GET", "/"), b"").await });
        let (handle, _) = queue.request();
        queue.next(TrevrpcEventKind::RequestsEnded);
        assert_eq!(queue.end(handle, code, b"unsaid"), TrevrpcResult::Ok);
        let (status, _, body) = soon(exchange).await.expect("a response");
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body, b"");
    }

    let mut sender = sender.ready().await.expect("a connection");
    let (response, _) = sender
        .send_request(request("GET", "/"), true)
        .expect("a stream");
    let (handle, _) = queue.request();
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
    assert_eq!(queue.send(handle, b"part"), TrevrpcResult::Ok);
    let mut body = soon(response).await.expect("a response").into_body();
    let part = soon(body.data()).await.expect("a part").expect("a part");
    assert_eq!(part, &b"part"[..]);
    assert_eq!(queue.end(handle, INTERNAL, b""), TrevrpcResult::Ok);
    assert!(
        soon(body.data()).await.expect("an end").is_err(),
        "the client should see that the body is cut off"
    );
}

/// Stopping ends the requests that run at once, though the server would give them time.
#[tokio::test(flavor = "multi_thread")]
async fn stopping_ends_requests() {
    let served = Served::new(1, |_| {});
    let queue = served.queues[0];
    let mut sender = served.http2().await.ready().await.expect("a connection");
    let (unanswered, _) = sender
        .send_request(request("GET", "/"), true)
        .expect("a stream");
    let (first, _) = queue.request();
    queue.next(TrevrpcEventKind::RequestsEnded);
    let mut sender = sender.ready().await.expect("a connection");
    let (cut, _) = sender
        .send_request(request("GET", "/"), true)
        .expect("a stream");
    let (second, _) = queue.request();
    queue.next(TrevrpcEventKind::RequestsEnded);
    assert_eq!(queue.respond(second, 200, &[]), TrevrpcResult::Ok);
    let mut body = soon(cut).await.expect("a response").into_body();

    served.stop();
    let mut ended = [(); 2].map(|()| {
        let event = queue.next(TrevrpcEventKind::CallEnded);
        assert_eq!(event.code, UNAVAILABLE);
        event.handle
    });
    ended.sort_unstable();
    assert_eq!(ended, [first, second]);
    let response = soon(unanswered).await.expect("a response");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(soon(body.data()).await.expect("an end").is_err());
    let stopped = queue.next(TrevrpcEventKind::ServerStopped);
    assert_eq!((stopped.handle, stopped.code), (served.server, 0));
}

/// Requests take turns among the queues, and those of a queue that is freed go to the other, or to
/// nobody.
#[tokio::test(flavor = "multi_thread")]
async fn queues_that_are_freed_answer_their_requests() {
    let mut served = Served::new(2, |_| {});
    let sender = served.http2().await;
    let exchange = |sender: &SendRequest<Bytes>| {
        let sender = sender.clone();
        tokio::spawn(async move { exchange2(&sender, request("GET", "/"), b"").await.0 })
    };
    let first = exchange(&sender);
    let (handle, _) = served.queues[0].request();
    let second = exchange(&sender);
    served.queues[1].request();

    let freed = std::mem::replace(&mut served.queues[1], Queue(ptr::null_mut()));
    // SAFETY: nothing uses it any more.
    tokio::task::block_in_place(|| unsafe { trevrpc_queue_free(freed.0) });
    let status = soon(second).await.expect("a response");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let queue = served.queues[0];
    queue.next(TrevrpcEventKind::RequestsEnded);
    assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
    assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ok);
    assert_eq!(soon(first).await.expect("a response"), StatusCode::OK);
    for _ in 0..2 {
        let next = exchange(&sender);
        let (handle, _) = queue.request();
        queue.next(TrevrpcEventKind::RequestsEnded);
        assert_eq!(queue.respond(handle, 200, &[]), TrevrpcResult::Ok);
        assert_eq!(queue.end(handle, 0, b""), TrevrpcResult::Ok);
        assert_eq!(soon(next).await.expect("a response"), StatusCode::OK);
    }
}

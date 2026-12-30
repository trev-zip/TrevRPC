//! The server that trevrpc-py's tests call, over loopback QUIC and `QMux` over TLS.
//!
//! It writes its certificate to the file its argument names, serves, and prints
//! `{"quic": <port>, "tcp": <port>}`. Each line on stdin is then a command, which it answers with a
//! line, until stdin ends:
//!
//! - `stats` answers with what the routes saw since it was last asked: `calls` and `cancelled`, by
//!   method.
//! - `stop` closes every connection and both listeners, and `start` serves again on the same ports,
//!   as a server that restarts and forgot its sessions.
//! - `priority` waits until the call of `Prioritized` carries another priority than the last
//!   answer, and answers with it, as `"<urgency> <incremental>"`.
//!
//! The methods of `/test.Echo` take and return `google.protobuf.StringValue`:
//!
//! - `Unary` echoes the value with the `suffix` metadata appended. `fail:<code>:<message>` fails
//!   with that status, trailing metadata `{t: 2}` and a `google.rpc.RetryInfo` of 1.5 seconds;
//!   `headers` sends headers `{h: 1}` and trailers `{t: 2}`; `hang` never answers; `peer` answers
//!   with the client's address.
//! - `Early` is `Unary` for early data, and answers `early` or `late`.
//! - `Invalid` fails as a validating server does, with a `buf.validate.Violations` detail.
//! - `Undecodable` answers with bytes that are no message.
//! - `ServerStream` sends the value's number of responses `0`, `1`, ..., `fail` in place of a number
//!   fails after two, and `flood` sends 64 KiB responses for as long as the client takes them.
//! - `ClientStream` joins the requests, and fails as `Unary` does.
//! - `Bidi` echoes each request, and fails as `Unary` does. With the `headers` metadata it sends
//!   headers `{h: 1}` before any response, with `hold` it answers nothing until the requests end,
//!   and with `stall` it never reads any. Its trailers are `{received: <requests>}`.
//! - `Droppable` and `Unreliable` are `Bidi` for those deliveries, whose trailers also have
//!   `streams` and `datagrams`, the requests that came as each.
//! - `Compressed` is `Bidi` for stream compression, whose trailers also have `compressed`, the
//!   requests that came stream-compressed.
//! - `Prioritized` is `ServerStream`, with one response by default, that then runs until it is
//!   cancelled.
#![allow(
    clippy::expect_used,
    clippy::significant_drop_tightening,
    reason = "a test's server, which may fail loudly and whose locks nobody waits for"
)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use prost::Message as _;
use quinn::rustls::ServerConfig;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use trevrpc::server::{
    DevelopmentCertificate, RequestContext, RouteOptions, Server, ServerOptions,
};
use trevrpc::tcp::TcpFallback;
use trevrpc::udp::QuicEndpoint;
use trevrpc::{
    BoxStream, Code, CompressMessages, CompressStream, Detail, Error, MethodDelivery, Priority,
    RpcKind, Status,
};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What the routes saw, by method.
#[derive(Default)]
struct Seen {
    calls: BTreeMap<String, u64>,
    cancelled: BTreeMap<String, u64>,
}

#[derive(Clone)]
struct State {
    seen: Arc<Mutex<Seen>>,
    priority: watch::Sender<Option<Priority>>,
}

impl State {
    fn count(&self, context: &RequestContext) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let count = seen.calls.entry(context.method().to_owned()).or_default();
        *count = count.saturating_add(1);
    }

    /// Counts the call as cancelled once it is.
    fn watch(&self, context: &RequestContext) {
        let (state, cancellation) = (self.clone(), context.cancellation().clone());
        let method = context.method().to_owned();
        tokio::spawn(async move {
            cancellation.cancelled().await;
            let mut seen = state.seen.lock().unwrap_or_else(PoisonError::into_inner);
            let count = seen.cancelled.entry(method).or_default();
            *count = count.saturating_add(1);
        });
    }

    fn take_seen(&self) -> String {
        let seen = std::mem::take(&mut *self.seen.lock().unwrap_or_else(PoisonError::into_inner));
        let object = |counts: &BTreeMap<String, u64>| {
            let mut object = String::new();
            for (method, count) in counts {
                let comma = if object.is_empty() { "" } else { "," };
                write!(object, "{comma}\"{method}\":{count}").expect("a string takes it");
            }
            object
        };
        format!(
            "{{\"calls\":{{{}}},\"cancelled\":{{{}}}}}",
            object(&seen.calls),
            object(&seen.cancelled)
        )
    }
}

fn text(body: Bytes) -> Result<String, Error> {
    Ok(String::decode(body)?)
}

fn message(text: &str) -> Vec<u8> {
    text.to_owned().encode_to_vec()
}

/// The failure that a request asks for.
fn failure(request: &str) -> Option<Status> {
    let (code, message) = request.strip_prefix("fail:")?.split_once(':')?;
    let code = Code::from_u32(code.parse().ok()?);
    Some(
        Status::new(code, message)
            .with_metadata([("t".to_owned(), b"2".to_vec())].into())
            .with_retry_delay(Duration::from_millis(1500)),
    )
}

async fn unary(state: State, context: RequestContext, body: Bytes) -> Result<Vec<u8>, Error> {
    state.count(&context);
    let request = text(body)?;
    if let Some(status) = failure(&request) {
        return Err(status.into());
    }
    match request.as_str() {
        "headers" => {
            context.set_response_header("h", "1")?;
            context.set_response_metadata("t", "2")?;
        }
        "hang" => {
            state.watch(&context);
            std::future::pending::<()>().await;
        }
        "peer" => {
            let peer = context
                .remote_addr()
                .ok_or_else(|| Status::internal("no client address"))?;
            return Ok(message(&peer.to_string()));
        }
        _ => {}
    }
    let suffix = context.metadata().get("suffix").cloned();
    let suffix = String::from_utf8(suffix.unwrap_or_default()).unwrap_or_default();
    Ok(message(&(request + &suffix)))
}

fn server_stream(
    state: &State,
    context: &RequestContext,
    body: Bytes,
) -> Result<BoxStream<Vec<u8>>, Error> {
    state.count(context);
    let request = text(body)?;
    if request == "flood" {
        state.watch(context);
        let large = message(&"x".repeat(64 * 1024));
        return Ok(Box::pin(futures_util::stream::repeat_with(move || {
            Ok(large.clone())
        })));
    }
    if request == "fail" {
        let responses = [
            Ok(message("0")),
            Ok(message("1")),
            Err(Status::aborted("stopped").into()),
        ];
        return Ok(Box::pin(futures_util::stream::iter(responses)));
    }
    let count: u32 = request
        .parse()
        .map_err(|_| Status::invalid_argument("not a number"))?;
    Ok(Box::pin(futures_util::stream::iter(
        (0..count).map(|index| Ok(message(&index.to_string()))),
    )))
}

async fn client_stream(
    state: State,
    context: RequestContext,
    mut requests: BoxStream<Bytes>,
) -> Result<BoxStream<Vec<u8>>, Error> {
    state.count(&context);
    state.watch(&context);
    let mut joined = String::new();
    while let Some(request) = requests.next().await {
        let request = text(request?)?;
        if let Some(status) = failure(&request) {
            return Err(status.into());
        }
        joined += &request;
    }
    Ok(Box::pin(futures_util::stream::iter([Ok(message(&joined))])))
}

/// `Bidi` and the methods like it.
fn bidi(
    state: &State,
    context: RequestContext,
    requests: BoxStream<Bytes>,
) -> Result<BoxStream<Vec<u8>>, Error> {
    state.count(&context);
    state.watch(&context);
    if context.metadata().contains_key("headers") {
        context.set_response_header("h", "1")?;
    }
    if context.metadata().contains_key("stall") {
        return Ok(Box::pin(futures_util::stream::once(async move {
            let _unread = requests;
            std::future::pending().await
        })));
    }
    let wait = context.metadata().contains_key("hold");
    let start = (context, requests, 0_u64, Vec::new());
    Ok(Box::pin(futures_util::stream::unfold(
        Some(start),
        move |call| async move {
            let (context, mut requests, mut received, mut held) = call?;
            loop {
                let Some(request) = requests.next().await else {
                    for (key, value) in [
                        ("received", received),
                        ("datagrams", context.datagram_requests_received()),
                        ("streams", context.message_stream_requests_received()),
                        ("compressed", context.stream_compressed_requests_received()),
                    ] {
                        let _ = context.set_response_metadata(key, value.to_string());
                    }
                    let last = held.pop()?;
                    // Newest first, so that a test sees that they were held.
                    let ended: BoxStream<Bytes> = Box::pin(futures_util::stream::empty());
                    return Some((Ok(last), Some((context, ended, received, held))));
                };
                received = received.saturating_add(1);
                let request = match request.and_then(text) {
                    Ok(request) => request,
                    Err(error) => return Some((Err(error), None)),
                };
                if let Some(status) = failure(&request) {
                    return Some((Err(status.into()), None));
                }
                let answer = message(&request);
                if wait {
                    held.push(answer);
                } else {
                    return Some((Ok(answer), Some((context, requests, received, held))));
                }
            }
        },
    )))
}

/// The responses asked for, and then the call's priority whenever it changes, for the `priority` command.
fn prioritized(
    state: State,
    context: RequestContext,
    body: Bytes,
) -> Result<BoxStream<Vec<u8>>, Error> {
    state.count(&context);
    state.watch(&context);
    let count: u32 = text(body)?.parse().unwrap_or(1);
    let first = futures_util::stream::iter((0..count).map(|index| Ok(message(&index.to_string()))));
    let rest = futures_util::stream::unfold((state, context), |(state, context)| async move {
        loop {
            let priority = context.request_priority();
            state.priority.send_if_modified(|last| {
                let changed = *last != priority;
                *last = priority;
                changed
            });
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        #[allow(unreachable_code, reason = "it says what the stream is of")]
        None::<(Result<Vec<u8>, Error>, (State, RequestContext))>
    });
    Ok(Box::pin(first.chain(rest)))
}

fn routes(state: &State) -> Server {
    let mut server = Server::new();
    server.set_options(
        ServerOptions::new()
            .with_early_data(true)
            // Above the clients' default, for a test that raises its own.
            .with_max_frame_size(16 * 1024 * 1024)
            .with_graceful_shutdown_timeout(Some(Duration::ZERO)),
    );
    let shared = state.clone();
    server.route_with_context("/test.Echo/Unary", move |context, body| {
        unary(shared.clone(), context, body)
    });
    let shared = state.clone();
    let early = RouteOptions::new().with_early_data();
    server.route_with_options("/test.Echo/Early", early, move |context, _| {
        shared.count(&context);
        let early = if context.early_data() {
            "early"
        } else {
            "late"
        };
        async move { Ok(message(early)) }
    });
    server.route("/test.Echo/Invalid", |_| async {
        // violations {
        //   field { elements { field_name: "name" } }
        //   rule_id: "string.min_len"
        //   message: "must be at least 1 characters"
        // }
        let violations = [
            &b"\x0a\x39\x2a\x08\x0a\x06\x12\x04name\x12\x0estring.min_len"[..],
            &b"\x1a\x1dmust be at least 1 characters"[..],
        ];
        let detail = Detail::new("buf.validate.Violations", violations.concat());
        Err(Status::invalid_argument("invalid")
            .with_details([detail])
            .into())
    });
    server.route("/test.Echo/Undecodable", |_| async {
        Ok(b"\xff\xff".to_vec())
    });
    let shared = state.clone();
    server.route_streaming_with_context(
        "/test.Echo/ServerStream",
        RpcKind::ServerStreaming,
        move |context, body, _| std::future::ready(server_stream(&shared, &context, body)),
    );
    let shared = state.clone();
    server.route_streaming_with_context(
        "/test.Echo/ClientStream",
        RpcKind::ClientStreaming,
        move |context, _, requests| client_stream(shared.clone(), context, requests),
    );
    let shared = state.clone();
    server.route_streaming_with_context(
        "/test.Echo/Prioritized",
        RpcKind::ServerStreaming,
        move |context, body, _| std::future::ready(prioritized(shared.clone(), context, body)),
    );
    let compressed = RouteOptions::new()
        .with_compress(CompressMessages::BOTH)
        .with_compress_stream(CompressStream::BOTH);
    for (path, options) in [
        ("/test.Echo/Bidi", RouteOptions::new()),
        (
            "/test.Echo/Droppable",
            RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        ),
        (
            "/test.Echo/Unreliable",
            RouteOptions::new().with_delivery(MethodDelivery::UNRELIABLE),
        ),
        ("/test.Echo/Compressed", compressed),
    ] {
        let shared = state.clone();
        server.route_streaming_with_options(
            path,
            RpcKind::BidirectionalStreaming,
            options,
            move |context, _, requests| std::future::ready(bidi(&shared, context, requests)),
        );
    }
    server
}

/// A server that runs until it is stopped.
struct Running {
    quic: SocketAddr,
    tcp: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<trevrpc::Result<()>>,
}

impl Running {
    async fn start(
        state: &State,
        tls: &ServerConfig,
        quic: SocketAddr,
        tcp: SocketAddr,
    ) -> Result<Self, BoxError> {
        let server = routes(state);
        // A configuration of its own, whose ticket keys no earlier server had.
        let mut tls = tls.clone();
        tls.session_storage = quinn::rustls::server::ServerSessionMemoryCache::new(256);
        let config = server.quic_config(tls.clone())?;
        let endpoint = QuicEndpoint::server(config, quic, Vec::new())?;
        let listener = TcpListener::bind(tcp).await?;
        let (quic, tcp) = (endpoint.endpoint().local_addr()?, listener.local_addr()?);
        let fallback = TcpFallback::new(listener, server.tcp_tls_config(tls));
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.serve_with_tcp(endpoint, fallback, async move {
            let _ = stopped.await;
        }));
        Ok(Self {
            quic,
            tcp,
            stop,
            task,
        })
    }

    /// Starts on ports that a stopped server had, whose UDP one is free once its connections have
    /// drained.
    async fn restart(
        state: &State,
        tls: &ServerConfig,
        quic: SocketAddr,
        tcp: SocketAddr,
    ) -> Result<Self, BoxError> {
        for _ in 0..500 {
            if let Ok(running) = Self::start(state, tls, quic, tcp).await {
                return Ok(running);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Self::start(state, tls, quic, tcp).await
    }

    async fn stop(self) -> Result<(), BoxError> {
        let _ = self.stop.send(());
        self.task.await??;
        Ok(())
    }
}

fn answer(line: &str) -> std::io::Result<()> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: test_server CERTIFICATE_FILE")?;
    let certificate = DevelopmentCertificate::for_hosts(["localhost"])?;
    let tls = trevrpc::crypto::server_config_builder()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(certificate.clone()));
    std::fs::write(path, certificate.pem()?)?;

    let state = State {
        seen: Arc::default(),
        priority: watch::channel(None).0,
    };
    let mut priorities = state.priority.subscribe();
    let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let first = Running::start(&state, &tls, any, any).await?;
    let (quic, tcp) = (first.quic, first.tcp);
    let mut running = Some(first);
    answer(&format!(
        "{{\"quic\":{},\"tcp\":{}}}",
        quic.port(),
        tcp.port()
    ))?;

    let (lines, mut commands) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if lines.send(line).is_err() {
                return;
            }
        }
    });
    while let Some(command) = commands.recv().await {
        match command.trim() {
            "stats" => answer(&state.take_seen())?,
            "stop" => {
                if let Some(server) = running.take() {
                    server.stop().await?;
                }
                answer("\"stopped\"")?;
            }
            "start" => {
                running = Some(Running::restart(&state, &tls, quic, tcp).await?);
                answer("\"started\"")?;
            }
            "priority" => {
                priorities.changed().await?;
                let priority = priorities.borrow_and_update().unwrap_or_default();
                answer(&format!(
                    "\"{} {}\"",
                    priority.urgency(),
                    priority.incremental()
                ))?;
            }
            command => return Err(format!("unknown command {command:?}").into()),
        }
    }
    Ok(())
}

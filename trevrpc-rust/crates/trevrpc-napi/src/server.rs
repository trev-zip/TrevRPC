//! Servers, whose handlers run in JavaScript.
//!
//! A call goes to JavaScript as an event with its request message, or with the messages of its
//! request stream as they arrive, and JavaScript answers with `respond`, `succeed` and `fail`, of
//! which the last two release the call. A call that ends before its handler does is cancelled in
//! JavaScript, which asks about it a last time and releases it then: a handler that goes on anyway
//! must not keep the connection. JavaScript counts such a handler against the limit of concurrent
//! requests until it is done.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use napi::bindgen_prelude::{Result, Uint8Array};
use napi_derive::napi;
use quinn::rustls;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use trevrpc::fallback::HttpFallback;
use trevrpc::server::{
    AddressValidation, CancellationSource, DevelopmentCertificate, RequestContext, RouteOptions,
    Server, ServerOptions, WebTransportAdmission,
};
use trevrpc::tcp::{IpPrefix, TcpFallback};
use trevrpc::udp::{self, QuicEndpoint, SocketClosing};
use trevrpc::{BoxStream, Delivery, MessageOptions, RpcKind, Status};

use crate::Bridge;
use crate::client::{Kind, MethodInfo, MethodOptions, sent};
use crate::convert::{
    self, CompressionOptions, bytes_size, invalid, limit, thrown, timeout_option,
};
use crate::events::{Cancelled, Event, Queue};
use crate::flow::{Credit, poll_stream};
use crate::http::Fallback;
use crate::runtime::{lock, runtime};
use crate::tls::Identity;

/// How many reliable messages, and bytes, of a response may wait to be sent before the next one
/// waits. Messages that newer ones may supersede wait one by one, as only those that `trevrpc` took
/// are found.
const RESPOND_AHEAD: usize = 64;
const RESPOND_AHEAD_BYTES: usize = 256 * 1024;

/// How long a stopped server waits for its UDP socket to close, so that the next one can bind it
/// right away.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(1);

/// A self-signed certificate for local development, which rotates.
#[napi]
pub struct NativeDevelopmentCertificate(DevelopmentCertificate);

#[napi]
impl NativeDevelopmentCertificate {
    #[napi(constructor)]
    pub fn new(hosts: Vec<String>) -> Result<Self> {
        DevelopmentCertificate::for_hosts(hosts)
            .map(Self)
            .map_err(|error| thrown(&error.into_status()))
    }

    /// The SHA-256 hashes of the current and the next certificate.
    #[napi]
    pub fn hashes(&self) -> Result<Vec<Uint8Array>> {
        let hashes = self.0.hashes();
        Ok(hashes
            .map_err(|error| thrown(&error.into_status()))?
            .iter()
            .map(|hash| Uint8Array::from(hash.to_vec()))
            .collect())
    }

    /// The current and the next certificate in PEM.
    #[napi]
    pub fn pem(&self) -> Result<String> {
        self.0.pem().map_err(|error| thrown(&error.into_status()))
    }
}

/// The options of a server besides its certificate and routes. Times are in milliseconds, and a
/// zero turns a timeout or limit off.
#[napi(object, object_to_js = false)]
pub struct NativeServerOptions {
    pub http: bool,
    pub web_transport: bool,
    /// Whether requests that are no calls go to JavaScript.
    pub fetch: bool,
    pub path: Option<String>,
    /// The origins whose pages may open browser sessions, besides the server's own, or none for
    /// every origin.
    pub allowed_origins: Option<Vec<String>>,
    pub early_data: bool,
    pub max_frame_size: Option<f64>,
    pub max_connections: Option<u32>,
    pub max_streams_per_connection: Option<u32>,
    pub max_concurrent_requests: Option<u32>,
    pub max_stream_messages: Option<u32>,
    pub max_stream_body_size: Option<u32>,
    pub initial_request_timeout: Option<f64>,
    pub stream_idle_timeout: Option<f64>,
    pub connection_idle_timeout: Option<f64>,
    pub shutdown_timeout: Option<f64>,
    pub misdirected_request_check: Option<bool>,
    /// The attempts to connect per second above which clients must prove their address, or zero for
    /// always.
    pub address_validation_rate: Option<u32>,
    pub trusted_udp_proxies: Vec<String>,
    pub trusted_tcp_proxies: Vec<String>,
    pub compression: Option<CompressionOptions>,
    pub stream_compression_memory: Option<f64>,
    pub field_compression: bool,
    /// `"cubic"` or `"bbr3"`, or none for the default.
    pub congestion_controller: Option<String>,
}

fn server_options(options: &mut NativeServerOptions) -> Result<ServerOptions> {
    let mut server = ServerOptions::new()
        .with_compression(convert::compression(options.compression.take())?)
        .with_field_compression(options.field_compression)
        .with_early_data(options.early_data)
        .with_congestion_control(convert::congestion_control(
            options.congestion_controller.as_deref(),
        )?)
        .with_http_enabled(options.http)
        .with_webtransport_enabled(options.web_transport);
    if let Some(path) = &options.path {
        server = server.with_http_path(path);
    }
    if options.web_transport {
        let admission = match &options.allowed_origins {
            Some(origins) => WebTransportAdmission::same_origin(origins)
                .map_err(|error| thrown(&error.into_status()))?,
            None => WebTransportAdmission::new(|_| true),
        };
        server = server.with_webtransport_admission(Some(admission));
    }
    if let Some(size) = options.max_frame_size {
        server = server.with_max_frame_size(bytes_size(size)?);
    }
    if let Some(value) = options.max_connections {
        server = server.with_max_concurrent_connections(limit(value));
    }
    if let Some(value) = options.max_streams_per_connection {
        server = server.with_max_concurrent_streams_per_connection(limit(value));
    }
    if let Some(value) = options.max_concurrent_requests {
        server = server.with_max_concurrent_requests(limit(value));
    }
    if let Some(value) = options.max_stream_messages {
        server = server.with_max_stream_messages(limit(value));
    }
    if let Some(value) = options.max_stream_body_size {
        server = server.with_max_stream_body_size(limit(value));
    }
    if let Some(value) = options.initial_request_timeout {
        server = server.with_initial_request_timeout(timeout_option(value));
    }
    if let Some(value) = options.stream_idle_timeout {
        server = server.with_stream_idle_timeout(timeout_option(value));
    }
    if let Some(value) = options.connection_idle_timeout {
        server = server.with_connection_idle_timeout(timeout_option(value));
    }
    if let Some(value) = options.shutdown_timeout {
        server = server.with_graceful_shutdown_timeout(timeout_option(value));
    }
    if let Some(enabled) = options.misdirected_request_check {
        server = server.with_misdirected_request_check(enabled);
    }
    if let Some(rate) = options.address_validation_rate {
        server = server.with_address_validation(
            NonZeroU32::new(rate).map_or(AddressValidation::Always, AddressValidation::AboveRate),
        );
    }
    if let Some(bytes) = options.stream_compression_memory {
        server = server.with_stream_compression_memory(bytes_size(bytes)?);
    }
    Ok(server)
}

fn prefixes(prefixes: &[String]) -> Result<Vec<IpPrefix>> {
    prefixes
        .iter()
        .map(|prefix| {
            prefix.parse().map_err(|_| {
                invalid(format!(
                    "{prefix:?} is not an IP network such as 10.0.0.0/8"
                ))
            })
        })
        .collect()
}

/// What a server presents.
#[derive(Clone)]
enum Presented {
    Identity(Arc<Identity>),
    Development(DevelopmentCertificate),
}

impl Presented {
    fn config(&self) -> rustls::ServerConfig {
        match self {
            Self::Identity(identity) => trevrpc::crypto::server_config_builder()
                .with_no_client_auth()
                .with_cert_resolver(Arc::<Identity>::clone(identity)),
            Self::Development(certificate) => certificate.server_config(),
        }
    }
}

/// The certificate chain and private key of a server, in PEM or DER.
#[napi(object, object_to_js = false)]
pub struct IdentityOptions {
    pub cert: Uint8Array,
    pub key: Uint8Array,
}

/// A server. bridge.js numbers it.
#[napi]
pub struct NativeServer {
    queue: Arc<Queue>,
    runtime: &'static Runtime,
    server: Server,
    presented: Presented,
    udp_proxies: Vec<IpPrefix>,
    tcp_proxies: Vec<IpPrefix>,
    stopping: Arc<AtomicBool>,
    /// Stops the server once sent to, or dropped.
    stop: Mutex<Option<oneshot::Sender<()>>>,
}

#[napi]
impl NativeServer {
    /// A server with one route for each of `methods`, whose calls name its index.
    #[napi(constructor)]
    pub fn new(
        bridge: &Bridge,
        id: i64,
        mut options: NativeServerOptions,
        identity: Option<IdentityOptions>,
        development: Option<&NativeDevelopmentCertificate>,
        methods: Vec<MethodOptions>,
    ) -> Result<Self> {
        let mut settings = server_options(&mut options)?;
        let calls = Calls {
            queue: Arc::clone(&bridge.queue),
            table: Arc::clone(&bridge.calls),
            server: id,
            stopping: Arc::default(),
        };
        let presented = match (identity, development) {
            (Some(identity), _) => Presented::Identity(Arc::new(
                Identity::new(&identity.cert, &identity.key).map_err(|status| thrown(&status))?,
            )),
            (None, Some(certificate)) => {
                settings = settings.with_development_certificate(Some(certificate.0.clone()));
                Presented::Development(certificate.0.clone())
            }
            (None, None) => return Err(invalid("a server needs a certificate")),
        };
        if options.fetch {
            let fallback = Fallback::new(calls.clone(), Arc::clone(&bridge.requests));
            settings = settings.with_http_fallback(Some(HttpFallback::new(fallback)));
        }
        let mut server = Server::new();
        server.set_options(settings);
        for (index, method) in methods.into_iter().enumerate() {
            register(&mut server, &calls, index, MethodInfo::new(method)?)?;
        }
        Ok(Self {
            queue: Arc::clone(&bridge.queue),
            runtime: runtime()?,
            server,
            presented,
            udp_proxies: prefixes(&options.trusted_udp_proxies)?,
            tcp_proxies: prefixes(&options.trusted_tcp_proxies)?,
            stopping: calls.stopping,
            stop: Mutex::new(None),
        })
    }

    /// Listens on `host` and the UDP port, and on the TCP port, which is the same one if it is free
    /// unless it is given. Ends operation `id` with the two ports, and operation `stopped` once the
    /// server stopped.
    #[napi]
    pub fn listen(
        &self,
        id: i64,
        stopped: i64,
        host: String,
        port: u16,
        tcp: bool,
        tcp_port: Option<u16>,
    ) -> Result<()> {
        let ip: IpAddr = host
            .parse()
            .map_err(|_| invalid(format!("host {host:?} is not an IP address")))?;
        let (stop, mut stopping) = oneshot::channel();
        *lock(&self.stop) = Some(stop);
        let server = self.server.clone();
        let presented = self.presented.clone();
        let udp_proxies = self.udp_proxies.clone();
        let tcp_proxies = self.tcp_proxies.clone();
        let queue = Arc::clone(&self.queue);
        self.runtime.spawn(async move {
            let address = SocketAddr::new(ip, port);
            let endpoint = match server.quic_config(presented.config()) {
                Ok(config) => {
                    // A server of this process that stopped may hold the port for a while.
                    let stopped = async {
                        let _ = (&mut stopping).await;
                    };
                    udp::bind_retrying(Duration::ZERO, stopped, || {
                        QuicEndpoint::server(config.clone(), address, udp_proxies.iter().copied())
                    })
                    .await
                    .map_err(|error| not_listening("UDP", address, &error))
                }
                Err(error) => Err(error.into_status()),
            };
            let listening = match endpoint {
                Ok(endpoint) => {
                    let any_port = port == 0 && tcp_port.is_none();
                    listen_tcp(&endpoint, tcp.then_some((ip, tcp_port)), any_port)
                        .map(|(udp, listener)| (endpoint, udp, listener))
                }
                Err(status) => Err(status),
            };
            let (endpoint, udp, listener) = match listening {
                Ok(listening) => listening,
                Err(status) => return queue.push(Event::Failed { id, status }),
            };
            let tcp_port = listener.as_ref().map_or(0, |(_, port)| *port);
            queue.push(Event::Done {
                id,
                values: [udp, tcp_port],
            });
            let closing = OnceLock::new();
            let shutdown = async {
                let _ = stopping.await;
                closing.get_or_init(SocketClosing::new);
            };
            let socket = endpoint.socket();
            let result = match listener {
                Some((listener, _)) => {
                    let tls = server.tcp_tls_config(presented.config());
                    let tcp = TcpFallback::new(listener, tls).with_trusted_proxies(tcp_proxies);
                    server.serve_with_tcp(endpoint, tcp, shutdown).await
                }
                None => server.serve_with_shutdown(endpoint, shutdown).await,
            };
            let closing = closing.into_inner().unwrap_or_else(SocketClosing::new);
            // The next server may take the port, after this timeout too, as listen tries it again
            // while this socket is open.
            socket.closed_within(closing, SOCKET_TIMEOUT).await;
            queue.push(match result {
                Ok(()) => Event::Done {
                    id: stopped,
                    values: [0, 0],
                },
                Err(error) => Event::Failed {
                    id: stopped,
                    status: error.into_status(),
                },
            });
        });
        Ok(())
    }

    /// How many calls may run at a time, or none for any number.
    #[napi(getter)]
    pub fn max_concurrent_requests(&self) -> Option<u32> {
        let limit = self.server.options().max_concurrent_requests()?;
        Some(u32::try_from(limit).unwrap_or(u32::MAX))
    }

    /// Stops the server, which cancels the calls that run.
    #[napi]
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        let stop = lock(&self.stop).take();
        if let Some(stop) = stop {
            let _ = stop.send(());
        }
    }

    /// Presents another certificate to the clients that connect from now on.
    #[napi]
    pub fn set_identity(&self, identity: IdentityOptions) -> Result<()> {
        match &self.presented {
            Presented::Identity(current) => current
                .replace(&identity.cert, &identity.key)
                .map_err(|status| thrown(&status)),
            Presented::Development(_) => Err(invalid("the server has a development certificate")),
        }
    }
}

fn not_listening(protocol: &str, address: SocketAddr, error: &std::io::Error) -> Status {
    Status::unavailable(format!("cannot listen on {protocol} {address}: {error}"))
}

/// The UDP port of `endpoint`, and a TCP listener with its port if there is to be one.
fn listen_tcp(
    endpoint: &QuicEndpoint,
    tcp: Option<(IpAddr, Option<u16>)>,
    any_port: bool,
) -> std::result::Result<(u16, Option<(TcpListener, u16)>), Status> {
    let failed = |error: &std::io::Error| Status::unavailable(format!("cannot listen: {error}"));
    let udp = endpoint
        .endpoint()
        .local_addr()
        .map_err(|error| failed(&error))?
        .port();
    let Some((ip, port)) = tcp else {
        return Ok((udp, None));
    };
    let address = SocketAddr::new(ip, port.unwrap_or(udp));
    let listener = match trevrpc::tcp::bind(address) {
        // Nobody asked for that port, which the system gave the UDP socket.
        Err(error) if any_port && error.kind() == std::io::ErrorKind::AddrInUse => {
            trevrpc::tcp::bind(SocketAddr::new(ip, 0))
        }
        bound => bound,
    }
    .map_err(|error| not_listening("TCP", address, &error))?;
    let port = listener
        .local_addr()
        .map_err(|error| failed(&error))?
        .port();
    Ok((udp, Some((listener, port))))
}

/// Registers the route of a method, whose calls name `index`.
fn register(server: &mut Server, calls: &Calls, index: usize, method: MethodInfo) -> Result<()> {
    let mut options = RouteOptions::new()
        .with_compress(method.compress)
        .with_compress_stream(method.compress_stream)
        .with_delivery(method.delivery)
        .with_message_types(method.request, method.response);
    if let Some(priority) = method.priority {
        options = options.with_priority(priority);
    }
    if trevrpc::wire::split_method_path(&method.path).is_none() {
        return Err(invalid("not a method path"));
    }
    if method.early_data {
        if matches!(method.kind, Kind::ClientStreaming | Kind::Bidirectional) {
            return Err(invalid(
                "a method that streams requests takes no early data",
            ));
        }
        options = options.with_early_data();
    }
    let calls = calls.clone();
    let kind = match method.kind {
        Kind::Unary => {
            server.route_with_options(method.path, options, move |context, body| {
                let call = Dispatched::new(&calls, index, context, Some(body), true);
                async move { Ok(call.end().await?.unwrap_or_default()) }
            });
            return Ok(());
        }
        Kind::ClientStreaming => RpcKind::ClientStreaming,
        Kind::ServerStreaming => RpcKind::ServerStreaming,
        Kind::Bidirectional => RpcKind::BidirectionalStreaming,
    };
    let ahead = method.delivery.responses == Delivery::Reliable;
    // The runtime times the response once it has begun, which it has not while the handler may
    // still set headers. A client-streaming handler has no response to send until its last one.
    let idle_timeout = server
        .options()
        .stream_idle_timeout()
        .filter(|_| !matches!(kind, RpcKind::ClientStreaming));
    server.route_streaming_with_options(
        method.path,
        kind,
        options,
        move |context, body, requests| {
            let body = matches!(kind, RpcKind::ServerStreaming).then_some(body);
            let streams_requests = body.is_none();
            let dispatched = Dispatched::new(&calls, index, context, body, ahead);
            if streams_requests {
                dispatched.forward(requests);
            }
            async move {
                match idle_timeout {
                    None => dispatched.started().await,
                    Some(timeout) => tokio::time::timeout(timeout, dispatched.started())
                        .await
                        .map_err(|_| Status::unavailable("response stream idle timeout"))?,
                }
                let responses: BoxStream<Vec<u8>> = Box::pin(Responses::new(dispatched));
                Ok(responses)
            }
        },
    );
    Ok(())
}

/// The calls that JavaScript has not released.
pub type Table = Arc<Mutex<HashMap<i64, Arc<ServerCall>>>>;

/// What a server's calls go through to JavaScript.
#[derive(Clone)]
pub struct Calls {
    pub queue: Arc<Queue>,
    pub table: Table,
    pub server: i64,
    /// Whether the server stops, which ends its calls before it says why.
    pub stopping: Arc<AtomicBool>,
}

/// An ID that no other call to a server, or request, has.
pub fn next_id() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    LAST.fetch_sub(1, Ordering::Relaxed).saturating_sub(1)
}

pub struct ServerCall {
    id: i64,
    pub context: RequestContext,
    pub credit: Credit,
    /// Whether messages may wait for the ones before them.
    ahead: bool,
    state: Mutex<CallState>,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct CallState {
    messages: VecDeque<(Vec<u8>, Option<MessageOptions>)>,
    bytes: usize,
    /// Whether the headers may go out: the handler sent them, a message or the end.
    started: bool,
    end: Option<std::result::Result<Option<Vec<u8>>, Status>>,
    /// Whether the end is in, though the runtime may have taken it.
    ended: bool,
    /// Whether the runtime is done with the call.
    closed: bool,
    /// Whether JavaScript waits to be told that there is room.
    waiting: bool,
    waker: Option<Waker>,
}

impl ServerCall {
    /// Changes the state, and wakes the runtime's side to look at it.
    fn change<T>(&self, change: impl FnOnce(&mut CallState) -> T) -> T {
        let (changed, waker) = {
            let mut state = lock(&self.state);
            let changed = change(&mut state);
            (changed, state.waker.take())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        changed
    }

    /// Sends a response message.
    pub fn respond(&self, body: Vec<u8>, options: Option<MessageOptions>) -> u8 {
        self.change(|state| {
            if state.closed || state.ended {
                return sent::CLOSED;
            }
            state.started = true;
            state.bytes = state.bytes.saturating_add(body.len());
            state.messages.push_back((body, options));
            let full = !self.ahead
                || state.messages.len() >= RESPOND_AHEAD
                || state.bytes >= RESPOND_AHEAD_BYTES;
            state.waiting |= full;
            if full { sent::WAIT } else { sent::DONE }
        })
    }

    /// Lets the response headers go out.
    pub fn start(&self) {
        self.change(|state| state.started = true);
    }

    /// Ends the call, unless it ended already.
    pub fn end(&self, end: std::result::Result<Option<Vec<u8>>, Status>) {
        self.change(|state| {
            if !state.ended {
                state.ended = true;
                state.started = true;
                state.end = Some(end);
            }
        });
    }
}

/// The runtime's side of a call. Dropping it before the handler answered cancels the handler.
struct Dispatched {
    call: Arc<ServerCall>,
    queue: Arc<Queue>,
    stopping: Arc<AtomicBool>,
    /// The task that passes the requests on.
    requests: Mutex<Option<AbortHandle>>,
}

impl Dispatched {
    fn new(
        calls: &Calls,
        route: usize,
        context: RequestContext,
        body: Option<Bytes>,
        ahead: bool,
    ) -> Self {
        let id = next_id();
        let event = Event::Call {
            id,
            server: calls.server,
            route,
            body,
            metadata: context.metadata().clone(),
            timeout: context.time_remaining(),
            transport: context.transport(),
            early_data: context.early_data(),
        };
        let call = Arc::new(ServerCall {
            id,
            context,
            credit: Credit::default(),
            ahead,
            state: Mutex::default(),
        });
        lock(&calls.table).insert(id, Arc::clone(&call));
        calls.queue.push(event);
        Self {
            call,
            queue: Arc::clone(&calls.queue),
            stopping: Arc::clone(&calls.stopping),
            requests: Mutex::new(None),
        }
    }

    /// Passes the request messages to JavaScript.
    fn forward(&self, mut requests: BoxStream<Bytes>) {
        let call = Arc::clone(&self.call);
        let queue = Arc::clone(&self.queue);
        let task = tokio::spawn(async move {
            let end = call
                .credit
                .forward(&queue, call.id, |cx| {
                    poll_stream(&mut requests, cx)
                        .map(|next| next.map(|message| message.map(|body| (body, None))))
                })
                .await;
            queue.push(Event::End {
                id: call.id,
                status: end.map_or_else(trevrpc::Error::into_status, |()| Status::ok()),
            });
        });
        *lock(&self.requests) = Some(task.abort_handle());
    }

    /// Waits for the end of a call with one response message.
    async fn end(&self) -> std::result::Result<Option<Vec<u8>>, Status> {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.call.state);
            if let Some(end) = state.end.take() {
                return Poll::Ready(end);
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Waits until the headers may go out.
    async fn started(&self) {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.call.state);
            if state.started {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

impl Drop for Dispatched {
    fn drop(&mut self) {
        let (cancelled, waiting) = {
            let mut state = lock(&self.call.state);
            state.closed = true;
            let cancelled = !std::mem::replace(&mut state.ended, true);
            state.messages.clear();
            (cancelled, std::mem::take(&mut state.waiting))
        };
        let requests = lock(&self.requests).take();
        if let Some(requests) = requests {
            requests.abort();
        }
        let id = self.call.id;
        if cancelled {
            let reason = match self.call.context.cancellation_source() {
                Some(CancellationSource::Deadline) => Cancelled::Deadline,
                Some(CancellationSource::ConnectionLost) => Cancelled::ConnectionLost,
                Some(CancellationSource::ServerShutdown) => Cancelled::Shutdown,
                None if self.stopping.load(Ordering::Acquire) => Cancelled::Shutdown,
                Some(CancellationSource::PeerReset) | None => Cancelled::Client,
            };
            self.queue.push(Event::Cancelled { id, reason });
        }
        if waiting {
            self.queue.push(Event::Room { id, closed: true });
        }
    }
}

/// The response messages of a call, as its handler sends them.
struct Responses {
    dispatched: Dispatched,
    /// Whether the last message had options of its own.
    tagged: bool,
    finished: bool,
}

impl Responses {
    const fn new(dispatched: Dispatched) -> Self {
        Self {
            dispatched,
            tagged: false,
            finished: false,
        }
    }
}

impl Stream for Responses {
    type Item = trevrpc::Result<Vec<u8>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        let call = Arc::clone(&self.dispatched.call);
        let mut state = lock(&call.state);
        if let Some((body, options)) = state.messages.pop_front() {
            state.bytes = state.bytes.saturating_sub(body.len());
            let room = state.waiting
                && state.messages.len() <= RESPOND_AHEAD / 2
                && state.bytes <= RESPOND_AHEAD_BYTES / 2
                && (call.ahead || state.messages.is_empty());
            if room {
                state.waiting = false;
            }
            drop(state);
            if room {
                self.dispatched.queue.push(Event::Room {
                    id: call.id,
                    closed: false,
                });
            }
            if options.is_some() || self.tagged {
                self.tagged = options.is_some();
                call.context
                    .set_message_options(options.unwrap_or_default());
            }
            return Poll::Ready(Some(Ok(body)));
        }
        let Some(end) = state.end.take() else {
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        };
        drop(state);
        self.finished = true;
        Poll::Ready(match end {
            Ok(body) => body.map(Ok),
            Err(status) => Some(Err(status.into())),
        })
    }
}

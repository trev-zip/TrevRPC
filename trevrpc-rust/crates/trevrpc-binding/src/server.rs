//! Servers whose handlers run in another language: where they listen, and their calls.
//!
//! A call has two sides. [`ServerCall`] is what the other language answers through, from any of its
//! threads. [`Dispatched`] is the runtime's: it is dropped once the runtime is done with the call,
//! whether or not that was answered, which [`Handler::gone`] says.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use quinn::rustls::ServerConfig;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::AbortHandle;
use trevrpc::server::{CancellationSource, RequestContext, RouteOptions, Server};
use trevrpc::tcp::{self, IpPrefix, TcpFallback};
use trevrpc::udp::{self, QuicEndpoint, SocketClosing};
use trevrpc::{BoxStream, Error, MessageOptions, RpcKind, Status};

use crate::ahead::{Ahead, BYTES, Ready, Taken, poll_batch};
use crate::{Wake, lock};

/// How long a stopped server waits for its UDP socket to close, so that the next one can bind it
/// right away.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(1);

/// Stops a server once told to, or dropped.
#[derive(Default)]
pub struct Stop {
    stopping: Arc<AtomicBool>,
    sender: Mutex<Option<oneshot::Sender<()>>>,
    watched: watch::Sender<bool>,
}

impl Stop {
    /// Whether the server stops, which it says before it drops its calls.
    #[must_use]
    pub fn stopping(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopping)
    }

    /// Completes once the server is to stop, for [`listen`].
    #[must_use]
    pub fn requested(&self) -> oneshot::Receiver<()> {
        let (sender, requested) = oneshot::channel();
        *lock(&self.sender) = Some(sender);
        requested
    }

    /// Becomes true once the server is to stop, for what the server lets finish otherwise, as it does
    /// HTTP requests.
    #[must_use]
    pub fn watch(&self) -> watch::Receiver<bool> {
        self.watched.subscribe()
    }

    /// Stops the server, which cancels the calls that run.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.watched.send_replace(true);
        let sender = lock(&self.sender).take();
        if let Some(sender) = sender {
            let _ = sender.send(());
        }
    }
}

/// The port of a server's TCP listener.
#[derive(Clone, Copy)]
pub enum TcpPort {
    /// It has none.
    None,
    /// The UDP socket's.
    Same,
    /// The UDP socket's, or another one when that is in use.
    SameOrAny,
    Port(u16),
}

/// Where a server listens.
pub struct Listen {
    pub address: SocketAddr,
    pub tcp: TcpPort,
    /// The load balancers in front of it.
    pub udp_proxies: Vec<IpPrefix>,
    pub tcp_proxies: Vec<IpPrefix>,
    /// How long to try a port in use, besides while a server of this process that stopped may still
    /// hold it.
    pub bind_timeout: Duration,
}

/// Why a server does not listen.
#[derive(Debug)]
pub enum ListenError {
    /// The TLS configuration does not do.
    Config(Error),
    Bind {
        protocol: &'static str,
        address: SocketAddr,
        error: std::io::Error,
    },
}

impl From<ListenError> for Status {
    fn from(error: ListenError) -> Self {
        match error {
            ListenError::Config(error) => error.into_status(),
            ListenError::Bind {
                protocol,
                address,
                error,
            } => Self::unavailable(format!("cannot listen on {protocol} {address}: {error}")),
        }
    }
}

/// A server that listens, and serves once told to.
pub struct Listening {
    server: Server,
    endpoint: QuicEndpoint,
    tcp: Option<TcpFallback>,
    stop: oneshot::Receiver<()>,
    pub udp_port: u16,
    pub tcp_port: Option<u16>,
}

/// Listens with `server`, which presents what `quic` and `tcp` say, until `stop` completes.
///
/// # Errors
///
/// When it cannot.
pub async fn listen(
    server: Server,
    quic: ServerConfig,
    tcp: ServerConfig,
    options: Listen,
    mut stop: oneshot::Receiver<()>,
) -> Result<Listening, ListenError> {
    let Listen {
        address,
        bind_timeout,
        ..
    } = options;
    let bind = |protocol, address| {
        move |error| ListenError::Bind {
            protocol,
            address,
            error,
        }
    };
    let config = server.quic_config(quic).map_err(ListenError::Config)?;
    let mut stopped = pin!(async {
        let _ = (&mut stop).await;
    });
    let endpoint = udp::bind_retrying(bind_timeout, &mut stopped, || {
        QuicEndpoint::server(config.clone(), address, options.udp_proxies.iter().copied())
    })
    .await
    .map_err(bind("UDP", address))?;
    let udp_port = endpoint
        .endpoint()
        .local_addr()
        .map_err(bind("UDP", address))?
        .port();
    let on = |port| SocketAddr::new(address.ip(), port);
    let listener: Option<std::io::Result<TcpListener>> = match options.tcp {
        TcpPort::None => None,
        TcpPort::Same => Some(tcp::bind(on(udp_port))),
        TcpPort::SameOrAny => Some(match tcp::bind(on(udp_port)) {
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => tcp::bind(on(0)),
            bound => bound,
        }),
        TcpPort::Port(port) => {
            Some(udp::bind_retrying(bind_timeout, stopped, || tcp::bind(on(port))).await)
        }
    };
    let tcp_address = on(match options.tcp {
        TcpPort::Port(port) => port,
        _ => udp_port,
    });
    let listener = listener
        .transpose()
        .map_err(bind("TCP", tcp_address))?
        .map(|listener| listener.local_addr().map(|local| (listener, local.port())))
        .transpose()
        .map_err(bind("TCP", tcp_address))?;
    let tcp_port = listener.as_ref().map(|(_, port)| *port);
    let tcp = listener.map(|(listener, _)| {
        TcpFallback::new(listener, server.tcp_tls_config(tcp))
            .with_trusted_proxies(options.tcp_proxies)
    });
    Ok(Listening {
        server,
        endpoint,
        tcp,
        stop,
        udp_port,
        tcp_port,
    })
}

impl Listening {
    /// Serves until the server is told to stop, and then until its port is free.
    ///
    /// # Errors
    ///
    /// When it stopped because of one.
    pub async fn serve(self) -> Result<(), Error> {
        let closing = std::sync::OnceLock::new();
        let stop = self.stop;
        let shutdown = async {
            let _ = stop.await;
            closing.get_or_init(SocketClosing::new);
        };
        let socket = self.endpoint.socket();
        let result = match self.tcp {
            Some(tcp) => {
                self.server
                    .serve_with_tcp(self.endpoint, tcp, shutdown)
                    .await
            }
            None => {
                self.server
                    .serve_with_shutdown(self.endpoint, shutdown)
                    .await
            }
        };
        let closing = closing.into_inner().unwrap_or_else(SocketClosing::new);
        // The next server may take the port, after this timeout too, as listen tries it again while
        // this socket is open.
        socket.closed_within(closing, SOCKET_TIMEOUT).await;
        result
    }
}

/// Why a call ended before it was answered.
#[derive(Clone, Debug)]
pub enum Cancelled {
    Client,
    Deadline,
    ConnectionLost,
    Shutdown,
    /// The server refused a request, such as one that is too large, and answered with this.
    Refused(Status),
}

impl From<CancellationSource> for Cancelled {
    fn from(source: CancellationSource) -> Self {
        match source {
            CancellationSource::Deadline => Self::Deadline,
            CancellationSource::PeerReset => Self::Client,
            CancellationSource::ConnectionLost => Self::ConnectionLost,
            CancellationSource::ServerShutdown => Self::Shutdown,
        }
    }
}

/// How the other language hears what becomes of a call, or of an HTTP request that is none.
pub trait Handler: Send + Sync + 'static {
    /// The call takes responses again, after one that said to wait.
    fn room(&self);

    /// The runtime is done with the call, which was `cancelled` if it was not answered. `waiting`
    /// says that somebody waits for room, of which there will be none.
    fn gone(&self, cancelled: Option<Cancelled>, waiting: bool);
}

/// How many response messages, and bytes, of a call may wait to be sent before the next one waits.
#[derive(Clone, Copy)]
pub struct Limit {
    messages: usize,
    bytes: usize,
}

impl Limit {
    pub const MANY: Self = Self {
        messages: 64,
        bytes: 256 * 1024,
    };
    /// For messages that newer ones may supersede, as only those that `trevrpc` took are found.
    pub const ONE: Self = Self {
        messages: 1,
        bytes: usize::MAX,
    };

    pub(crate) const fn is_full(self, messages: usize, bytes: usize) -> bool {
        messages >= self.messages || bytes >= self.bytes
    }

    /// Whether a handler that waits may go on: once half is free, so that it does not wait again for
    /// every message.
    pub(crate) const fn has_room(self, messages: usize, bytes: usize) -> bool {
        messages <= self.messages / 2 && bytes <= self.bytes / 2
    }
}

/// What became of a response message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Responded {
    /// It was taken.
    Taken,
    /// The next one should wait for [`Handler::room`].
    Wait,
    /// The call is over.
    Closed,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct Responding {
    messages: VecDeque<(Vec<u8>, Option<MessageOptions>)>,
    bytes: usize,
    /// Whether the headers may go out: the handler sent them, a message or the end.
    started: bool,
    end: Option<Result<Option<Vec<u8>>, Status>>,
    /// Whether the end is in, though the runtime may have taken it.
    ended: bool,
    /// Whether the runtime is done with the call.
    closed: bool,
    /// Whether the handler waits to be told that there is room.
    waiting: bool,
    waker: Option<Waker>,
}

impl Responding {
    fn is_full(&self, limit: Limit) -> bool {
        limit.is_full(self.messages.len(), self.bytes)
    }

    fn has_room(&self, limit: Limit) -> bool {
        limit.has_room(self.messages.len(), self.bytes)
    }

    fn push(&mut self, body: Vec<u8>, options: Option<MessageOptions>) {
        self.started = true;
        self.bytes = self.bytes.saturating_add(body.len());
        self.messages.push_back((body, options));
    }
}

/// A call to a server, as its handler answers it.
pub struct ServerCall<H> {
    context: RequestContext,
    handler: H,
    limit: Limit,
    state: Mutex<Responding>,
}

impl<H> ServerCall<H> {
    pub fn new(context: RequestContext, handler: H, limit: Limit) -> Arc<Self> {
        Arc::new(Self {
            context,
            handler,
            limit,
            state: Mutex::default(),
        })
    }

    pub const fn context(&self) -> &RequestContext {
        &self.context
    }

    pub const fn handler(&self) -> &H {
        &self.handler
    }

    /// Why the call ended, if it did before its handler. Whoever reads the requests knows from this
    /// whether an error of theirs is the end of the call, or one that the handler may still answer,
    /// such as that of the stream idle timeout.
    pub fn cancelled(&self) -> Option<Cancelled> {
        if let Some(source) = self.context.cancellation_source() {
            return Some(source.into());
        }
        let failure = self.context.request_failure()?;
        Some(match failure.source {
            Some(source) => source.into(),
            None => Cancelled::Refused(failure.status.clone()),
        })
    }

    /// Whether the runtime is done with the call.
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    /// Whether the headers went out, or may at any time.
    pub fn has_started(&self) -> bool {
        lock(&self.state).started
    }

    /// Changes the state, and wakes the runtime's side to look at it.
    fn change<T>(&self, change: impl FnOnce(&mut Responding) -> T) -> T {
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

    /// Sends a response message, which is taken unless the call is over.
    pub fn respond(&self, body: Vec<u8>, options: Option<MessageOptions>) -> Responded {
        self.respond_all(std::iter::once((body, options)))
    }

    /// Sends response messages in one go, all of which are taken unless the call is over, however
    /// many the limit allows: what it says of the last is what [`Self::respond`] says.
    pub fn respond_all(
        &self,
        messages: impl IntoIterator<Item = (Vec<u8>, Option<MessageOptions>)>,
    ) -> Responded {
        self.change(|state| {
            if state.closed || state.ended {
                return Responded::Closed;
            }
            for (body, options) in messages {
                state.push(body, options);
            }
            if state.is_full(self.limit) {
                state.waiting = true;
                Responded::Wait
            } else {
                Responded::Taken
            }
        })
    }

    /// Sends a response message if there is room for it now. With [`Responded::Wait`], it was not
    /// taken.
    pub fn try_respond(&self, body: &[u8], options: Option<MessageOptions>) -> Responded {
        self.change(|state| {
            if state.closed || state.ended {
                return Responded::Closed;
            }
            if state.is_full(self.limit) {
                state.waiting = true;
                return Responded::Wait;
            }
            state.push(body.to_vec(), options);
            Responded::Taken
        })
    }

    /// Lets the response headers go out.
    pub fn start(&self) {
        self.change(|state| state.started = true);
    }

    /// Ends the call, after `Ok`'s message if it has one, and returns whether it had not ended.
    pub fn end(&self, end: Result<Option<Vec<u8>>, Status>) -> bool {
        self.change(|state| {
            if state.ended {
                return false;
            }
            state.ended = true;
            state.started = true;
            state.end = Some(end);
            true
        })
    }
}

/// The runtime's side of a call. Dropping it before the handler answered cancels the handler.
pub struct Dispatched<H: Handler> {
    call: Arc<ServerCall<H>>,
    /// Whether the server stops, which drops its calls before it says why.
    stopping: Arc<AtomicBool>,
    /// The task that passes the requests on.
    requests: Option<AbortHandle>,
}

impl<H: Handler> Dispatched<H> {
    #[must_use]
    pub const fn new(call: Arc<ServerCall<H>>, stopping: Arc<AtomicBool>) -> Self {
        Self {
            call,
            stopping,
            requests: None,
        }
    }

    /// Aborts `task`, which passes the requests on, once the runtime is done with the call.
    #[must_use]
    pub fn with_requests(mut self, task: AbortHandle) -> Self {
        self.requests = Some(task);
        self
    }

    /// Waits for the end of a call with one response message.
    async fn end(&self) -> Result<Option<Vec<u8>>, Status> {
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

impl<H: Handler> Drop for Dispatched<H> {
    fn drop(&mut self) {
        let (cancelled, waiting) = {
            let mut state = lock(&self.call.state);
            state.closed = true;
            let cancelled = !std::mem::replace(&mut state.ended, true);
            state.messages.clear();
            (cancelled, std::mem::take(&mut state.waiting))
        };
        if let Some(requests) = self.requests.take() {
            requests.abort();
        }
        let cancelled = cancelled.then(|| match self.call.cancelled() {
            Some(cancelled) => cancelled,
            None if self.stopping.load(Ordering::Acquire) => Cancelled::Shutdown,
            None => Cancelled::Client,
        });
        self.call.handler.gone(cancelled, waiting);
    }
}

/// The response messages of a call, as its handler sends them.
struct Responses<H: Handler> {
    dispatched: Dispatched<H>,
    /// Whether the last message had options of its own.
    tagged: bool,
    finished: bool,
}

impl<H: Handler> Stream for Responses<H> {
    type Item = trevrpc::Result<Vec<u8>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        let call = Arc::clone(&self.dispatched.call);
        let mut state = lock(&call.state);
        if let Some((body, options)) = state.messages.pop_front() {
            state.bytes = state.bytes.saturating_sub(body.len());
            let room = state.waiting && state.has_room(call.limit);
            if room {
                state.waiting = false;
            }
            drop(state);
            if room {
                call.handler.room();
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

/// A call that arrived.
pub struct Incoming {
    pub context: RequestContext,
    /// The request message, of a method that has one.
    pub body: Option<Bytes>,
    /// The request messages, of a method that streams them.
    pub requests: Option<BoxStream<Bytes>>,
}

/// Registers a method of `server`, whose calls `dispatch` hands to the other language.
pub fn route<H: Handler>(
    server: &mut Server,
    path: String,
    kind: RpcKind,
    options: RouteOptions,
    dispatch: impl Fn(Incoming) -> Dispatched<H> + Send + Sync + 'static,
) {
    if matches!(kind, RpcKind::Unary) {
        server.route_with_options(path, options, move |context, body| {
            let call = dispatch(Incoming {
                context,
                body: Some(body),
                requests: None,
            });
            async move { Ok(call.end().await?.unwrap_or_default()) }
        });
        return;
    }
    // The runtime times the response once it has begun, which it has not while the handler may still
    // set headers. A client-streaming handler has no response to send until its last one.
    let idle_timeout = server
        .options()
        .stream_idle_timeout()
        .filter(|_| !matches!(kind, RpcKind::ClientStreaming));
    server.route_streaming_with_options(path, kind, options, move |context, body, requests| {
        let (body, requests) = if matches!(kind, RpcKind::ServerStreaming) {
            (Some(body), None)
        } else {
            (None, Some(requests))
        };
        let dispatched = dispatch(Incoming {
            context,
            body,
            requests,
        });
        async move {
            match idle_timeout {
                None => dispatched.started().await,
                Some(timeout) => tokio::time::timeout(timeout, dispatched.started())
                    .await
                    .map_err(|_| Status::unavailable("response stream idle timeout"))?,
            }
            let responses: BoxStream<Vec<u8>> = Box::pin(Responses {
                dispatched,
                tagged: false,
                finished: false,
            });
            Ok(responses)
        }
    });
}

/// The request messages of a call, read ahead of its handler.
pub struct Requests<W: Wake> {
    wake: W,
    state: Mutex<RequestState<W::Waiter>>,
}

struct RequestState<T> {
    /// The messages, and how they ended: with `OK` once the client finished them.
    ahead: Ahead,
    waiters: Vec<T>,
}

impl<W: Wake> Requests<W> {
    pub fn new(wake: W) -> Self {
        Self::reading_ahead(wake, BYTES)
    }

    /// Some of which this many bytes are read ahead.
    pub(crate) fn reading_ahead(wake: W, bytes: usize) -> Self {
        Self {
            wake,
            state: Mutex::new(RequestState {
                ahead: Ahead::new(bytes),
                waiters: Vec::new(),
            }),
        }
    }

    /// Reads `messages` until they end, as far ahead as there is room.
    pub async fn read(&self, mut messages: BoxStream<Bytes>) {
        let mut batch = Vec::new();
        loop {
            let room = std::future::poll_fn(|cx| lock(&self.state).ahead.poll_room(cx)).await;
            let end = std::future::poll_fn(|cx| {
                poll_batch(&mut messages, cx, &mut batch, room, |body| (body, None))
            })
            .await;
            let ended = end.is_some();
            let waiters = {
                let mut state = lock(&self.state);
                state.ahead.add(&mut batch);
                if let Some(end) = end {
                    let status = end.map_or_else(Error::into_status, |()| Status::ok());
                    state.ahead.end = Some(status);
                }
                std::mem::take(&mut state.waiters)
            };
            self.wake.wake(waiters);
            if ended {
                return;
            }
        }
    }

    /// Takes every message read so far, or how they ended after the last of them.
    #[must_use]
    pub fn take(&self) -> Taken {
        let (taken, reader) = lock(&self.state).ahead.take();
        if let Some(reader) = reader {
            reader.wake();
        }
        taken
    }

    /// What [`Self::take`] would find now, which leaves it there.
    pub fn ready(&self) -> Ready {
        lock(&self.state).ahead.ready()
    }

    /// Has `waiter` woken once there is something to take, or returns it when there is already.
    pub fn wait(&self, waiter: W::Waiter) -> Option<W::Waiter> {
        let mut state = lock(&self.state);
        if state.ahead.is_ready() {
            return Some(waiter);
        }
        state.waiters.push(waiter);
        None
    }
}

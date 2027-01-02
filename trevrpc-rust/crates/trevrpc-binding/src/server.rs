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
use trevrpc::server::{CancellationSource, RequestContext, RequestStream, RouteOptions, Server};
use trevrpc::tcp::{self, IpPrefix, TcpFallback};
use trevrpc::udp::{self, QuicEndpoint, SocketClosing};
use trevrpc::{BoxStream, Error, MessageOptions, RpcKind, Status};

use crate::ahead::{Ahead, BYTES, Ready, Taken, poll_batch};
use crate::attention::{Attended, Attention};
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
    /// The server ended it by itself and answered with this: it refused a request, such as one that
    /// is too large, or a response, or the handler sent none for longer than the idle timeout.
    Failed(Status),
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
        // Before how the requests failed, as those of a call that this ended may fail after it.
        if let Some(status) = self.context.response_failure() {
            return Some(Cancelled::Failed(status.clone()));
        }
        let failure = self.context.request_failure()?;
        Some(match failure.source {
            Some(source) => source.into(),
            None => Cancelled::Failed(failure.status.clone()),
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
    pub requests: Option<RequestStream>,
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
    server.route_request_stream(path, kind, options, move |context, body, requests| {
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
                Some(timeout) => {
                    let started = tokio::time::timeout(timeout, dispatched.started()).await;
                    if started.is_err() {
                        let status = Status::unavailable("response stream idle timeout");
                        // Before the return drops `dispatched`, which tells the handler why.
                        dispatched.call.context.fail_response(&status);
                        return Err(status.into());
                    }
                }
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
    /// For a call with an idle timeout, whether the handler waits for a message.
    attention: Option<Attention>,
}

struct RequestState<T> {
    /// The messages, and how they ended: with `OK` once the client finished them.
    ahead: Ahead,
    waiters: Vec<T>,
    /// How many messages were taken, of a call with an idle timeout.
    taken: u64,
}

impl<W: Wake> Requests<W> {
    /// Those of a call, for [`Self::read_call`] to read `requests`.
    pub fn new(wake: W, requests: &RequestStream) -> Self {
        Self::reading_ahead(wake, BYTES, Attention::to(requests))
    }

    /// Some of which this many bytes are read ahead.
    pub(crate) fn reading_ahead(wake: W, bytes: usize, attention: Option<Attention>) -> Self {
        Self {
            wake,
            state: Mutex::new(RequestState {
                ahead: Ahead::new(bytes),
                waiters: Vec::new(),
                taken: 0,
            }),
            attention,
        }
    }

    /// Reads the requests of a call until they end, as far ahead as there is room. Their idle timeout
    /// counts only while the handler [awaits](Self::awaits) them.
    pub async fn read_call(&self, requests: RequestStream) {
        self.read(Attended::new(requests, self.attention.as_ref()))
            .await;
    }

    /// Reads `messages` until they end, as far ahead as there is room.
    pub async fn read(&self, mut messages: impl Stream<Item = Result<Bytes, Error>> + Unpin) {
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
        let (taken, reader) = {
            let mut state = lock(&self.state);
            let taken = state.ahead.take();
            if let (Some(_), (Taken::Messages(messages), _)) = (&self.attention, &taken) {
                let messages = u64::try_from(messages.len()).unwrap_or(u64::MAX);
                state.taken = state.taken.saturating_add(messages);
            }
            taken
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        taken
    }

    /// Says that the handler, which took every message so far, waits for the next one, until that
    /// arrives or [`Self::gives_up`] says that it does no longer.
    pub fn awaits(&self) {
        if let Some(attention) = &self.attention {
            let taken = lock(&self.state).taken;
            attention.wants(taken.saturating_add(1));
        }
    }

    /// Says that the handler waits no longer, though no message came.
    pub fn gives_up(&self) {
        if let Some(attention) = &self.attention {
            attention.gives_up();
        }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{Instant, sleep, timeout};
    use trevrpc::server::{RouteOptions, Server, ServerOptions};
    use trevrpc::{Code, ResponseFrame, RpcKind, RpcRequest, Status};

    use super::{Cancelled, Dispatched, Handler, Limit, Requests, ServerCall, route};
    use crate::Taken;
    use crate::testing::{IDLE, Signals, idling_requests};

    /// Tells the test how its call ended.
    struct Gone(mpsc::UnboundedSender<Option<Cancelled>>);

    impl Handler for Gone {
        fn room(&self) {}

        fn gone(&self, cancelled: Option<Cancelled>, _waiting: bool) {
            self.0.send(cancelled).expect("the test waits");
        }
    }

    /// Calls a method whose handler does what `answer` does, and then nothing more. Returns the
    /// status that the client gets, and what the handler hears.
    async fn unanswered(
        options: ServerOptions,
        answer: impl Fn(&ServerCall<Gone>) + Send + Sync + 'static,
    ) -> (Status, Option<Cancelled>) {
        const PATH: &str = "/test.Service/Method";
        let kind = RpcKind::ServerStreaming;
        let mut server = Server::new();
        server.set_options(options);
        let (heard, mut ends) = mpsc::unbounded_channel();
        let (path, options) = (PATH.to_owned(), RouteOptions::new());
        route(&mut server, path, kind, options, move |incoming| {
            let call = ServerCall::new(incoming.context, Gone(heard.clone()), Limit::MANY);
            answer(&call);
            Dispatched::new(call, Arc::new(AtomicBool::new(false)))
        });
        let request = RpcRequest::new(PATH).with_kind(kind);
        let requests = futures_util::stream::empty().boxed();
        let mut frames = server
            .handle_streaming_request(request, Bytes::new(), requests)
            .await;
        let status = loop {
            match frames.next().await.expect("a status") {
                Ok(ResponseFrame::Status(status)) => break status,
                Ok(_) => {}
                Err(error) => break error.into_status(),
            }
        };
        drop(frames);
        (status, ends.recv().await.expect("the end of the call"))
    }

    #[tokio::test(start_paused = true)]
    async fn a_handler_hears_the_status_that_the_server_ended_its_call_with() {
        let idle = || ServerOptions::new().with_stream_idle_timeout(Some(IDLE));
        let one = ServerOptions::new().with_max_stream_messages(Some(1));
        let ends = [
            // Before the headers may go out, which the binding times, and after, which the runtime does.
            unanswered(idle(), |_| {}).await,
            unanswered(idle(), ServerCall::start).await,
            unanswered(one, |call| {
                call.respond(vec![1], None);
                call.respond(vec![2], None);
            })
            .await,
        ];
        let codes = [
            Code::Unavailable,
            Code::Unavailable,
            Code::ResourceExhausted,
        ];
        for ((status, cancelled), code) in ends.into_iter().zip(codes) {
            assert_eq!(status.code(), code);
            let Some(Cancelled::Failed(heard)) = cancelled else {
                panic!("the server ended the call, not {cancelled:?}");
            };
            assert_eq!(heard.code(), code);
            assert_eq!(heard.message(), status.message());
        }
    }

    /// A client-streaming handler answers once, after the requests, though its headers may go out
    /// before them.
    #[tokio::test(start_paused = true)]
    async fn a_client_streaming_handler_takes_its_time_after_the_headers() {
        const PATH: &str = "/test.Service/Method";
        let kind = RpcKind::ClientStreaming;
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_stream_idle_timeout(Some(IDLE)));
        let (heard, mut ends) = mpsc::unbounded_channel();
        let (path, options) = (PATH.to_owned(), RouteOptions::new());
        route(&mut server, path, kind, options, move |incoming| {
            let call = ServerCall::new(incoming.context, Gone(heard.clone()), Limit::MANY);
            call.start();
            let answering = Arc::clone(&call);
            tokio::spawn(async move {
                sleep(IDLE.saturating_mul(5)).await;
                answering.end(Ok(Some(vec![1])));
            });
            Dispatched::new(call, Arc::new(AtomicBool::new(false)))
        });
        let request = RpcRequest::new(PATH).with_kind(kind);
        let requests = futures_util::stream::pending().boxed();
        let frames = server
            .handle_streaming_request(request, Bytes::new(), requests)
            .await;
        let frames: Vec<_> = frames.collect().await;
        assert!(
            matches!(
                frames.as_slice(),
                [Ok(ResponseFrame::Message(_)), Ok(ResponseFrame::Status(status))]
                    if status.code() == Code::Ok
            ),
            "{frames:?}"
        );
        assert!(ends.recv().await.expect("the end of the call").is_none());
    }

    /// The requests of a call with an idle timeout, on the test's own paused runtime, that a task
    /// reads ahead of the handler, which is the test.
    struct Reading {
        requests: Arc<Requests<Signals>>,
        sent: mpsc::UnboundedSender<Bytes>,
    }

    impl Reading {
        async fn start() -> Self {
            let (sent, stream) = idling_requests().await;
            let requests = Arc::new(Requests::new(Signals, &stream));
            let reading = Arc::clone(&requests);
            tokio::spawn(async move { reading.read_call(stream).await });
            Self { requests, sent }
        }

        fn send(&self) {
            self.sent.send(Bytes::new()).expect("the call reads");
        }

        /// Checks that there is nothing, not even an end, after more than the timeout.
        async fn stays_quiet(&self) {
            sleep(IDLE.saturating_mul(5)).await;
            assert!(matches!(self.requests.take(), Taken::Nothing));
        }

        /// Waits for something to take.
        async fn next(&self) -> Taken {
            let (waiter, woken) = oneshot::channel();
            if self.requests.wait(waiter).is_none() {
                let woken = timeout(IDLE.saturating_mul(100), woken).await;
                woken.expect("something in time").expect("a waker");
            }
            self.requests.take()
        }

        /// Checks that so many messages are there, or come next.
        async fn takes(&self, messages: usize) {
            let taken = self.next().await;
            assert!(matches!(taken, Taken::Messages(taken) if taken.len() == messages));
        }

        /// Checks that the requests fail once the handler waited for `left`.
        async fn ends_after(&self, left: Duration) {
            let started = Instant::now();
            self.requests.awaits();
            let Taken::End(end) = self.next().await else {
                panic!("the requests should end");
            };
            assert_eq!(started.elapsed(), left);
            assert_eq!(end.code(), Code::Unavailable);
            assert_eq!(end.message(), "request stream idle timeout");
        }
    }

    /// A client that waits for the handler, which takes its time, did not stop sending.
    #[tokio::test(start_paused = true)]
    async fn the_idle_timeout_counts_only_while_the_handler_waits() {
        let reading = Reading::start().await;
        reading.stays_quiet().await;
        for _ in 0..2 {
            reading.requests.awaits();
            sleep(IDLE / 2).await;
            reading.send();
            reading.takes(1).await;
            reading.stays_quiet().await;
        }
        reading.ends_after(IDLE).await;
    }

    #[tokio::test(start_paused = true)]
    async fn only_the_waits_of_a_handler_add_up_after_one_was_given_up() {
        let reading = Reading::start().await;
        for _ in 0..2 {
            reading.requests.awaits();
            sleep(IDLE / 4).await;
            reading.requests.gives_up();
            reading.stays_quiet().await;
        }
        reading.ends_after(IDLE / 2).await;
    }

    /// The handler says that it waits, but there is a message already that it was not told of.
    #[tokio::test(start_paused = true)]
    async fn a_handler_does_not_wait_for_a_message_that_arrived() {
        let reading = Reading::start().await;
        reading.send();
        reading.send();
        reading.requests.awaits();
        sleep(IDLE.saturating_mul(5)).await;
        reading.requests.awaits();
        sleep(IDLE.saturating_mul(5)).await;
        reading.takes(2).await;
        reading.stays_quiet().await;
        reading.ends_after(IDLE).await;
    }
}

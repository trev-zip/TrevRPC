//! Channels, and the calls on them.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use napi::bindgen_prelude::{Result, Uint8Array};
use napi_derive::napi;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use trevrpc::client::{
    Call, CallOptions, Channel, ChannelConfig, ChannelPhase, ExponentialBackoff, RequestSender,
    ResponseStream, TransportPolicy, bidirectional_streaming, client_streaming, server_streaming,
    unary,
};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{
    CompressMessages, CompressStream, Delivery, Error, MessageOptions, Metadata, MethodDelivery,
    Priority, Status, SupersedeFilter,
};
use trevrpc_binding::{Attention, Wire};

use crate::Bridge;
use crate::backup::NativeBackupPaths;
use crate::convert::{
    self, CompressionOptions, Stats, bytes_size, count, delivery, intern, invalid, thrown, timeout,
    timeout_option, whole,
};
use crate::events::{Event, Queue};
use crate::flow::{Credit, poll_stream};
use crate::runtime::{lock, runtime};
use crate::tls::{Trust, Verify};

/// How many reliable messages, and bytes, of a call may wait for the ones before them before the
/// next send waits. Messages that newer ones may supersede do not wait here, unless JavaScript sends
/// them without waiting.
const SEND_AHEAD: usize = 64;
const SEND_AHEAD_BYTES: usize = 256 * 1024;

/// What a call does, as `RpcKind` numbers it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Unary,
    ClientStreaming,
    ServerStreaming,
    Bidirectional,
}

impl Kind {
    pub fn from_wire(kind: u8) -> Result<Self> {
        match kind {
            0 => Ok(Self::Unary),
            1 => Ok(Self::ClientStreaming),
            2 => Ok(Self::ServerStreaming),
            3 => Ok(Self::Bidirectional),
            _ => Err(invalid("not a method kind")),
        }
    }
}

/// A method, as method-options.js reads its descriptor.
#[napi(object, object_to_js = false)]
pub struct MethodOptions {
    pub path: String,
    pub kind: u8,
    pub request_type: String,
    pub response_type: String,
    pub request_delivery: u8,
    pub response_delivery: u8,
    pub compress_requests: bool,
    pub compress_responses: bool,
    pub stream_requests: bool,
    pub stream_responses: bool,
    pub early_data: bool,
    /// The default priority of a server's responses.
    pub priority: Option<u8>,
}

/// A method's checked options.
pub struct MethodInfo {
    pub path: String,
    pub kind: Kind,
    pub request: &'static str,
    pub response: &'static str,
    pub delivery: MethodDelivery,
    pub compress: CompressMessages,
    pub compress_stream: CompressStream,
    pub early_data: bool,
    pub priority: Option<Priority>,
}

impl MethodInfo {
    pub fn new(options: MethodOptions) -> Result<Self> {
        Ok(Self {
            path: options.path,
            kind: Kind::from_wire(options.kind)?,
            request: intern(options.request_type),
            response: intern(options.response_type),
            delivery: MethodDelivery::new(
                delivery(options.request_delivery)?,
                delivery(options.response_delivery)?,
            ),
            compress: CompressMessages {
                requests: options.compress_requests,
                responses: options.compress_responses,
            },
            compress_stream: CompressStream {
                requests: options.stream_requests,
                responses: options.stream_responses,
            },
            early_data: options.early_data,
            priority: options.priority.map(convert::priority),
        })
    }

    fn prepare<'a, S>(&self, call: Call<'a, Channel, S>) -> Call<'a, Channel, S> {
        let call = call
            .default_delivery(self.delivery)
            .message_types(self.request, self.response)
            .compress(self.compress)
            .compress_stream(self.compress_stream);
        if self.early_data {
            call.early_data()
        } else {
            call
        }
    }
}

/// A method that a client calls, made once per method so that a call passes one object.
#[napi]
pub struct ClientMethod(Arc<MethodInfo>);

#[napi]
impl ClientMethod {
    #[napi(constructor)]
    pub fn new(options: MethodOptions) -> Result<Self> {
        MethodInfo::new(options).map(|info| Self(Arc::new(info)))
    }
}

/// How to connect a channel.
#[napi(object, object_to_js = false)]
pub struct ChannelOptions {
    /// `https://host:port`.
    pub url: String,
    pub server_name: Option<String>,
    /// Whether to connect over `QMux` over TLS instead of QUIC.
    pub qmux: bool,
    /// The `host:port` of the server's TCP listener, unless it is the URL's.
    pub tcp_address: Option<String>,
    /// How long an attempt to connect may take, in milliseconds like the other timeouts.
    pub connect_timeout: Option<f64>,
    /// How long the server may stay silent; zero leaves it to the server.
    pub idle_timeout: Option<f64>,
    /// How long data sent over TCP may stay unacknowledged; zero leaves it to the kernel.
    pub tcp_user_timeout: Option<f64>,
    pub min_quic_connections: Option<f64>,
    pub max_quic_connections: Option<f64>,
    pub max_frame_size: Option<f64>,
    pub early_data: bool,
    /// Certificates to trust, in PEM or DER, instead of Mozilla's roots, or with them.
    pub ca: Vec<Uint8Array>,
    pub mozilla: bool,
    /// The SHA-256 hashes of the certificates to trust, instead of any root.
    pub certificate_hashes: Option<Vec<Uint8Array>>,
    pub verify: bool,
    pub cert: Option<Uint8Array>,
    pub key: Option<Uint8Array>,
    pub compression: Option<CompressionOptions>,
    pub stream_compression_memory: Option<f64>,
    pub field_compression: bool,
    pub connection_metadata: Option<Uint8Array>,
    /// `"cubic"` or `"bbr3"`, or none for the default.
    pub congestion_controller: Option<String>,
}

impl ChannelOptions {
    fn trust(&self) -> Trust {
        let bytes = |list: &[Uint8Array]| list.iter().map(|item| item.to_vec()).collect();
        Trust {
            verify: match &self.certificate_hashes {
                Some(hashes) => Verify::Hashes(bytes(hashes)),
                None if !self.verify => Verify::Anyone,
                None => Verify::Roots {
                    mozilla: self.mozilla,
                    extra: bytes(&self.ca),
                },
            },
            identity: self
                .cert
                .as_ref()
                .zip(self.key.as_ref())
                .map(|(cert, key)| (cert.to_vec(), key.to_vec())),
        }
    }

    fn config(&mut self) -> Result<ChannelConfig> {
        let mut config = ChannelConfig::new()
            .with_transport_policy(if self.qmux {
                TransportPolicy::TcpOnly
            } else {
                TransportPolicy::QuicOnly
            })
            .with_compression(convert::compression(self.compression.take())?)
            .with_field_compression(self.field_compression)
            .with_connection_metadata(convert::metadata(self.connection_metadata.as_deref())?)
            .with_early_data(self.early_data)
            .with_congestion_control(convert::congestion_control(
                self.congestion_controller.as_deref(),
            )?);
        if let Some(size) = self.max_frame_size {
            config = config.with_max_frame_size(bytes_size(size)?);
        }
        if let Some(bytes) = self.stream_compression_memory {
            config = config.with_stream_compression_memory(bytes_size(bytes)?);
        }
        if let Some(address) = &self.tcp_address {
            let (host, port) = host_and_port(address)
                .ok_or_else(|| invalid(format!("tcpAddress {address:?} is not host:port")))?;
            config = config.with_tcp_host(host, port);
        }
        if let Some(timeout) = self.connect_timeout.and_then(timeout_option) {
            config = config.with_connect_timeout(timeout);
        }
        if let Some(milliseconds) = self.idle_timeout {
            // One that is no duration is too long for a connection too, which says so.
            let timeout = timeout(Some(milliseconds)).unwrap_or(Duration::MAX);
            config = config.with_idle_timeout(timeout);
        }
        if let Some(timeout) = self.tcp_user_timeout {
            config = config.with_tcp_user_timeout(timeout_option(timeout));
        }
        if let Some(value) = self.min_quic_connections {
            config = config.with_min_quic_connections(connections(value, "minQuicConnections")?);
        }
        if let Some(value) = self.max_quic_connections {
            config = config.with_max_quic_connections(connections(value, "maxQuicConnections")?);
        }
        Ok(config)
    }
}

/// The host and port of `host:port`, whose host has brackets if it is an IPv6 address.
fn host_and_port(address: &str) -> Option<(&str, u16)> {
    let (host, port) = address.rsplit_once(':')?;
    let port = port.parse().ok().filter(|&port| port != 0)?;
    let host = match host.strip_prefix('[') {
        Some(host) => host.strip_suffix(']')?,
        None if host.contains(':') => return None,
        None => host,
    };
    (!host.is_empty()).then_some((host, port))
}

/// A number of QUIC connections, of which there is always one.
fn connections(value: f64, name: &str) -> Result<usize> {
    whole(value)
        .filter(|&connections| connections > 0)
        .ok_or_else(|| invalid(format!("{name} must be a whole number above zero")))
}

/// How long a channel waits before it reconnects, which is longer than it lives: [`watch`] closes it
/// when it loses its connection, since channel.js reconnects by connecting another one.
const NEVER: Duration = Duration::from_hours(24);

/// Tells JavaScript when `channel` loses its connection, unless it is closed before.
async fn watch(channel: Channel, queue: Arc<Queue>, id: i64) {
    let mut states = channel.subscribe_state();
    loop {
        match states.borrow_and_update().phase() {
            ChannelPhase::Ready => {}
            ChannelPhase::Reconnecting => break,
            ChannelPhase::Closed => return,
        }
        if states.changed().await.is_err() {
            return;
        }
    }
    channel.close();
    queue.push(Event::End {
        id,
        status: Status::unavailable("the connection to the server was lost"),
    });
}

/// A channel to a server, for as long as it has the connection it made. bridge.js numbers it.
#[napi]
pub struct NativeChannel {
    queue: Arc<Queue>,
    streams: Streams,
    runtime: &'static Runtime,
    id: i64,
    channel: Arc<OnceLock<Channel>>,
}

/// The streaming calls that have not ended, and the unary ones that can be cancelled.
pub type Streams = Arc<Mutex<HashMap<i64, Running>>>;

pub enum Running {
    Unary(AbortHandle),
    Stream(Arc<Stream>, AbortHandle),
}

impl Drop for NativeChannel {
    fn drop(&mut self) {
        // JavaScript dropped it, or is gone.
        if let Some(channel) = self.channel.get() {
            channel.close();
        }
    }
}

/// How a call is made, in one array: its timeout in milliseconds or minus one, its priority or minus
/// one, and its largest response or minus one.
type Numbers = (f64, i32, f64);

/// The limits on a response stream: its most messages, the most bytes of all of them, and the
/// longest wait for the next one in milliseconds, each minus one for none.
type Limits = (f64, f64, f64);

fn call_options((time, priority, size): Numbers, metadata: Option<&[u8]>) -> Result<CallOptions> {
    let mut options = CallOptions::new();
    if let Some(timeout) = timeout(Some(time).filter(|time| *time >= 0.0)) {
        options = options.with_timeout(timeout);
    }
    if let Ok(priority) = u8::try_from(priority) {
        options = options.with_priority(convert::priority(priority));
    }
    if size >= 0.0 {
        options = options.with_max_response_body_size(bytes_size(size)?);
    }
    if metadata.is_some() {
        options = options.with_metadata_map(convert::metadata(metadata)?);
    }
    Ok(options)
}

fn with_limits(options: CallOptions, (messages, size, idle): Limits) -> CallOptions {
    // One that is absurdly large is as good as the largest.
    let limit = |value: f64| (value >= 0.0).then(|| whole(value).unwrap_or(usize::MAX));
    options
        .with_max_response_messages(limit(messages))
        .with_max_response_stream_body_size(limit(size))
        .with_stream_idle_timeout(timeout(Some(idle).filter(|idle| *idle >= 0.0)))
}

#[napi]
impl NativeChannel {
    #[napi(constructor)]
    pub fn new(bridge: &Bridge, id: i64) -> Result<Self> {
        Ok(Self {
            queue: Arc::clone(&bridge.queue),
            streams: Arc::clone(&bridge.streams),
            runtime: runtime()?,
            id,
            channel: Arc::default(),
        })
    }

    /// Throws what is wrong with `options`, as connecting with them does.
    #[napi]
    pub fn check(mut options: ChannelOptions) -> Result<()> {
        let configs = options.trust().config().map_err(|status| thrown(&status))?;
        let _ = Channel::builder(&options.url).map_err(|error| thrown(&error.into_status()))?;
        options
            .config()?
            .quic_config(configs.quic)
            .map(drop)
            .map_err(|error| thrown(&error.into_status()))
    }

    /// Connects, and ends operation `id`. Cancelling it gives up. With `backups`, QUIC connections use
    /// several paths if the server does too, and keep those.
    #[napi]
    pub fn connect(
        &self,
        id: i64,
        mut options: ChannelOptions,
        backups: Option<&NativeBackupPaths>,
    ) -> Result<()> {
        let configs = options.trust().config().map_err(|status| thrown(&status))?;
        let mut config = options
            .config()?
            .with_reconnect_backoff(ExponentialBackoff::new(NEVER, NEVER));
        if options.qmux {
            config = config.with_tcp_fallback(configs.tcp);
        }
        if let Some(backups) = backups {
            config = config.with_backup_paths(backups.paths.clone());
        }
        let mut builder = Channel::builder(&options.url)
            .map_err(|error| thrown(&error.into_status()))?
            .config(config)
            .tcp_fallback(false)
            .tls(configs.quic);
        if let Some(name) = options.server_name {
            builder = builder.server_name(name);
        }
        let queue = Arc::clone(&self.queue);
        let cell = Arc::clone(&self.channel);
        let streams = Arc::clone(&self.streams);
        let channel_id = self.id;
        let mut running = lock(&self.streams);
        let task = self.runtime.spawn(async move {
            let event = match Box::pin(builder.connect()).await {
                Ok(channel) => {
                    tokio::spawn(watch(channel.clone(), Arc::clone(&queue), channel_id));
                    let _ = cell.set(channel);
                    Event::Done { id, values: [0, 0] }
                }
                Err(error) => Event::Failed {
                    id,
                    status: error.into_status(),
                },
            };
            lock(&streams).remove(&id);
            queue.push(event);
        });
        running.insert(id, Running::Unary(task.abort_handle()));
        drop(running);
        Ok(())
    }

    /// Closes the channel, and ends operation `id` once the server was told, or could not be (see
    /// [`Channel::close_flushed`]).
    #[napi]
    pub fn close(&self, id: i64) {
        let flushed = self.channel.get().map(Channel::close_flushed);
        let queue = Arc::clone(&self.queue);
        self.runtime.spawn(async move {
            if let Some(flushed) = flushed {
                flushed.await;
            }
            queue.push(Event::Done { id, values: [0, 0] });
        });
    }

    /// Replaces the connection metadata, given as `RpcHeaders`.
    #[napi]
    pub fn set_connection_metadata(&self, metadata: Option<&[u8]>) -> Result<()> {
        if let Some(channel) = self.channel.get() {
            channel
                .set_connection_metadata(convert::metadata(metadata)?)
                .map_err(|error| thrown(&error.into_status()))?;
        }
        Ok(())
    }

    #[napi]
    pub fn stats(&self) -> Option<Stats> {
        let channel = self.channel.get()?;
        channel
            .is_ready()
            .then(|| Stats::from(channel.connection_stats()))
    }

    /// The UDP payload bytes the QUIC connections sent and received, and the DATAGRAM frames they
    /// received, for the bench and interop clients.
    #[napi]
    pub fn wire(&self) -> (f64, f64, f64) {
        let wire = self.channel.get().map(Wire::of).unwrap_or_default();
        (
            count(wire.sent),
            count(wire.received),
            count(wire.datagrams),
        )
    }

    /// Starts unary call `id`. Only a `cancellable` one can be cancelled. Returns false when the
    /// channel is not connected.
    #[napi]
    pub fn unary(
        &self,
        id: i64,
        method: &ClientMethod,
        body: &[u8],
        numbers: Numbers,
        metadata: Option<&[u8]>,
        cancellable: bool,
    ) -> Result<bool> {
        let Some(channel) = self.ready() else {
            return Ok(false);
        };
        let options = call_options(numbers, metadata)?;
        let request = RawMessage::new(body.to_vec());
        let method = Arc::clone(&method.0);
        let queue = Arc::clone(&self.queue);
        let streams = cancellable.then(|| Arc::clone(&self.streams));
        let call = async move {
            let call = unary::<_, _, Bytes, _>(&channel, &method.path, &request, options, Raw);
            let result = method.prepare(call).with_response().await;
            if let Some(streams) = streams {
                lock(&streams).remove(&id);
            }
            queue.push(match result {
                Ok(response) => {
                    let (body, headers, trailers) = response.into_parts();
                    Event::Response {
                        id,
                        body,
                        headers,
                        trailers,
                    }
                }
                Err(error) => Event::Failed {
                    id,
                    status: error.into_status(),
                },
            });
        };
        if cancellable {
            let mut streams = lock(&self.streams);
            let task = self.runtime.spawn(call).abort_handle();
            streams.insert(id, Running::Unary(task));
        } else {
            self.runtime.spawn(call);
        }
        Ok(true)
    }

    /// Starts streaming call `id`, whose `body` is the request of a server-streaming one. Returns
    /// false when the channel is not connected.
    #[napi]
    #[allow(
        clippy::too_many_arguments,
        reason = "one call beats building an options object for each"
    )]
    pub fn stream(
        &self,
        id: i64,
        method: &ClientMethod,
        body: Option<&[u8]>,
        numbers: Numbers,
        metadata: Option<&[u8]>,
        timed: bool,
        priority_updates: bool,
        limits: Option<Limits>,
    ) -> Result<bool> {
        let Some(channel) = self.ready() else {
            return Ok(false);
        };
        let mut options = call_options(numbers, metadata)?;
        let deadline = options
            .timeout()
            .and_then(|timeout| Instant::now().checked_add(timeout));
        if timed {
            options = options.with_message_timing();
        }
        if priority_updates {
            options = options.with_priority_updates();
        }
        if let Some(limits) = limits {
            options = with_limits(options, limits);
        }
        let request = RawMessage::new(body.map(<[u8]>::to_vec).unwrap_or_default());
        let method = Arc::clone(&method.0);
        let (changes, updates) = mpsc::unbounded_channel();
        let stream = Arc::new(Stream {
            id,
            queue: Arc::clone(&self.queue),
            runtime: self.runtime,
            credit: Credit::default(),
            attention: options.stream_idle_timeout().map(|_| Attention::default()),
            ahead: method.delivery.requests == Delivery::Reliable,
            requests: Mutex::new(Requests {
                phase: if method.kind == Kind::ServerStreaming {
                    Phase::Closed
                } else {
                    Phase::Opening
                },
                messages: VecDeque::new(),
                bytes: 0,
                finish: false,
                waiting: false,
                updates: changes,
            }),
        });
        let running = Arc::clone(&stream);
        let streams = Arc::clone(&self.streams);
        let mut table = lock(&self.streams);
        let task = self.runtime.spawn(async move {
            let run = running.run(&channel, &method, request, options, updates);
            // trevrpc keeps the deadline while the responses are read, but not while they wait for
            // JavaScript to take the ones before.
            let result = match deadline {
                None => run.await,
                Some(deadline) => tokio::time::timeout_at(deadline.into(), run)
                    .await
                    .unwrap_or_else(|_| {
                        Err(Status::deadline_exceeded("RPC deadline exceeded").into())
                    }),
            };
            let status = result.unwrap_or_else(Error::into_status);
            lock(&streams).remove(&id);
            running.queue.push(Event::End { id, status });
            running.end();
        });
        table.insert(id, Running::Stream(stream, task.abort_handle()));
        drop(table);
        Ok(true)
    }
}

impl NativeChannel {
    fn ready(&self) -> Option<Channel> {
        self.channel
            .get()
            .filter(|channel| channel.is_ready())
            .cloned()
    }
}

type Sender = RequestSender<RawMessage, Raw>;

/// A send that waits for room in the call's queue.
type Sending = Pin<Box<dyn Future<Output = trevrpc::Result<()>> + Send>>;

enum Phase {
    /// The call has not opened yet.
    Opening,
    /// Messages go to the call at once.
    Open(Sender),
    /// A task sends the messages, one after the other, as the call has room for them.
    Pumping(Sender),
    /// The requests ended, or the call did.
    Closed,
}

/// The request side of a call.
struct Requests {
    phase: Phase,
    /// What waits for the call to open, or for the pump.
    messages: VecDeque<(Vec<u8>, MessageOptions)>,
    bytes: usize,
    /// Whether the requests end after those that wait.
    finish: bool,
    /// Whether JavaScript waits to be told that there is room.
    waiting: bool,
    /// Priority changes of a call whose request side does not take them.
    updates: mpsc::UnboundedSender<Priority>,
}

/// What a send did.
#[napi]
pub mod sent {
    /// The message is on its way.
    #[napi]
    pub const DONE: u8 = 0;
    /// The message was taken, and the next one should wait for room.
    #[napi]
    pub const WAIT: u8 = 1;
    /// The message was not taken, as the requests or the call ended.
    #[napi]
    pub const CLOSED: u8 = 2;
}

/// A streaming call.
pub struct Stream {
    id: i64,
    queue: Arc<Queue>,
    runtime: &'static Runtime,
    pub credit: Credit,
    /// For a call with an idle timeout, whether JavaScript waits.
    pub attention: Option<Attention>,
    /// Whether messages may wait here for the ones before them.
    ahead: bool,
    requests: Mutex<Requests>,
}

impl Stream {
    /// Runs the call to its end, and returns the status it ended with.
    async fn run(
        self: &Arc<Self>,
        channel: &Channel,
        method: &MethodInfo,
        request: RawMessage,
        options: CallOptions,
        updates: mpsc::UnboundedReceiver<Priority>,
    ) -> trevrpc::Result<Status> {
        let path = &method.path;
        let response = match method.kind {
            Kind::Unary | Kind::ServerStreaming => {
                let call =
                    server_streaming::<_, _, Bytes, _>(channel, path, &request, options, Raw);
                method.prepare(call).await?
            }
            Kind::ClientStreaming => {
                let call = client_streaming::<_, RawMessage, Bytes, _>(channel, path, options, Raw);
                let (sender, response) = method.prepare(call).await?.split();
                self.opened(sender);
                response
            }
            Kind::Bidirectional => {
                let call =
                    bidirectional_streaming::<_, RawMessage, Bytes, _>(channel, path, options, Raw);
                let (sender, response) = method.prepare(call).await?.split();
                self.opened(sender);
                response
            }
        };
        self.read(response, updates).await
    }

    async fn read(
        &self,
        mut response: ResponseStream<Bytes, Raw>,
        mut updates: mpsc::UnboundedReceiver<Priority>,
    ) -> trevrpc::Result<Status> {
        let headers = std::future::poll_fn(|cx| {
            self.before_poll(&mut response, &mut updates, cx);
            // Waiting keeps nothing between polls but in the response itself.
            let headers = std::pin::pin!(response.headers());
            headers.poll(cx).map(trevrpc::Result::<&Metadata>::cloned)
        })
        .await?;
        self.delivered();
        self.queue.push(Event::Headers {
            id: self.id,
            headers,
        });
        let mut response = response.timed();
        self.credit
            .forward(&self.queue, self.id, |cx| {
                self.before_poll(response.get_mut(), &mut updates, cx);
                let next = poll_stream(&mut response, cx);
                if matches!(next, Poll::Ready(Some(Ok(_)))) {
                    self.delivered();
                }
                next
            })
            .await?;
        let status = response.get_mut().terminal_status().cloned();
        Ok(status.unwrap_or_else(Status::ok))
    }

    /// Passes on the priority changes made meanwhile, and whether JavaScript waits.
    fn before_poll(
        &self,
        response: &mut ResponseStream<Bytes, Raw>,
        updates: &mut mpsc::UnboundedReceiver<Priority>,
        cx: &mut Context<'_>,
    ) {
        while let Poll::Ready(Some(priority)) = updates.poll_recv(cx) {
            response.set_priority(priority);
        }
        if let Some(attention) = &self.attention {
            response.set_awaited(attention.attend(cx));
        }
    }

    /// The headers or another message go to JavaScript.
    fn delivered(&self) {
        if let Some(attention) = &self.attention {
            attention.delivered();
        }
    }

    /// Takes the sender of the opened call, and sends what waited for it.
    fn opened(self: &Arc<Self>, sender: Sender) {
        let mut requests = lock(&self.requests);
        if matches!(requests.phase, Phase::Closed) {
            // Cancelled meanwhile: dropping the sender resets the request stream.
            return;
        }
        requests.phase = Phase::Open(sender);
        self.advance(&mut requests);
    }

    /// Sends what waits until something has to wait for the call, for which a task then waits.
    fn advance(self: &Arc<Self>, requests: &mut Requests) {
        let Phase::Open(sender) = &requests.phase else {
            return;
        };
        while let Some((body, options)) = requests.messages.pop_front() {
            requests.bytes = requests.bytes.saturating_sub(body.len());
            let mut sending: Sending = Box::pin(sender.send_with(RawMessage::new(body), options));
            // A send that has to wait may start a timer.
            let sent = {
                let _entered = self.runtime.enter();
                sending
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
            };
            match sent {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return self.fail(requests, error),
                Poll::Pending => {
                    if let Phase::Open(sender) =
                        std::mem::replace(&mut requests.phase, Phase::Closed)
                    {
                        requests.phase = Phase::Pumping(sender);
                    }
                    self.runtime.spawn(pump(Arc::clone(self), sending));
                    return;
                }
            }
        }
        if requests.finish
            && let Phase::Open(sender) = std::mem::replace(&mut requests.phase, Phase::Closed)
        {
            // It never fails.
            let _ = sender.finish();
        }
        self.room(requests);
    }

    /// Whether little enough waits for JavaScript to send more, if messages may wait.
    fn has_room(requests: &Requests) -> bool {
        requests.messages.len() <= SEND_AHEAD / 2 && requests.bytes <= SEND_AHEAD_BYTES / 2
    }

    /// Tells JavaScript that there is room, if it waits for it and there is.
    fn room(&self, requests: &mut Requests) {
        let closed = matches!(requests.phase, Phase::Closed) && !requests.finish;
        let room = Self::has_room(requests)
            && (self.ahead || !matches!(requests.phase, Phase::Pumping(_)));
        if requests.waiting && (closed || room) {
            requests.waiting = false;
            self.queue.push(Event::Room {
                id: self.id,
                closed,
            });
        }
    }

    /// Ends the request side after a message that was not sent, and says why.
    fn fail(&self, requests: &mut Requests, error: Error) {
        self.queue.push(Event::SendFailed {
            id: self.id,
            status: error.into_status(),
        });
        self.close(requests);
    }

    /// Ends the request side of a call that takes no more messages.
    fn close(&self, requests: &mut Requests) {
        requests.phase = Phase::Closed;
        requests.finish = false;
        requests.messages.clear();
        requests.bytes = 0;
        self.room(requests);
    }

    /// Ends the request side with the call, which resets the request stream unless it ended.
    pub fn end(&self) {
        self.close(&mut lock(&self.requests));
    }

    /// Sends `messages`, in order. Returns one of `sent`, for the last of them.
    pub fn send(
        self: &Arc<Self>,
        messages: impl IntoIterator<Item = (Vec<u8>, Option<MessageOptions>)>,
    ) -> u8 {
        let mut requests = lock(&self.requests);
        if requests.finish || matches!(requests.phase, Phase::Closed) {
            return sent::CLOSED;
        }
        for (body, options) in messages {
            requests.bytes = requests.bytes.saturating_add(body.len());
            requests
                .messages
                .push_back((body, options.unwrap_or_default()));
        }
        self.advance(&mut requests);
        let full = match requests.phase {
            Phase::Open(_) => false,
            Phase::Opening => true,
            Phase::Pumping(_) => {
                !self.ahead
                    || requests.messages.len() >= SEND_AHEAD
                    || requests.bytes >= SEND_AHEAD_BYTES
            }
            Phase::Closed => return sent::CLOSED,
        };
        requests.waiting |= full;
        if full { sent::WAIT } else { sent::DONE }
    }

    /// Ends the requests after those that were sent.
    pub fn finish(self: &Arc<Self>) {
        let mut requests = lock(&self.requests);
        if !matches!(requests.phase, Phase::Closed) {
            requests.finish = true;
            self.advance(&mut requests);
        }
    }

    /// Abandons the unfinished messages that any of `filters` selects, or all without any: those
    /// that `trevrpc` has, and those that still wait here for the pump, as JavaScript may send
    /// several without waiting for room.
    pub fn supersede(&self, filters: &[SupersedeFilter]) {
        let mut requests = lock(&self.requests);
        let requests = &mut *requests;
        let (Phase::Open(sender) | Phase::Pumping(sender)) = &requests.phase else {
            return;
        };
        sender.supersede_requests_matching(filters);
        let waited = requests.messages.len();
        requests
            .messages
            .retain(|(body, options)| !sender.supersede_abandons(filters, body, *options));
        if requests.messages.len() < waited {
            requests.bytes = requests.messages.iter().map(|(body, _)| body.len()).sum();
            // The sends of the messages that were dropped are done, although the pump may never
            // get to the end of a queue that JavaScript keeps adding to.
            if requests.waiting && Self::has_room(requests) {
                requests.waiting = false;
                self.queue.push(Event::Room {
                    id: self.id,
                    closed: false,
                });
            }
        }
    }

    pub fn set_priority(&self, priority: Priority) {
        let requests = lock(&self.requests);
        match &requests.phase {
            Phase::Open(sender) | Phase::Pumping(sender) => sender.set_priority(priority),
            Phase::Opening | Phase::Closed => {
                let _ = requests.updates.send(priority);
            }
        }
    }
}

/// Waits for `sending`, and then sends what waits behind it.
async fn pump(stream: Arc<Stream>, mut sending: Sending) {
    loop {
        let sent = sending.await;
        let mut requests = lock(&stream.requests);
        if let Err(error) = sent {
            return stream.fail(&mut requests, error);
        }
        let Phase::Pumping(sender) = std::mem::replace(&mut requests.phase, Phase::Closed) else {
            return;
        };
        let Some((body, options)) = requests.messages.pop_front() else {
            requests.phase = Phase::Open(sender);
            return stream.advance(&mut requests);
        };
        requests.bytes = requests.bytes.saturating_sub(body.len());
        sending = Box::pin(sender.send_with(RawMessage::new(body), options));
        requests.phase = Phase::Pumping(sender);
        stream.room(&mut requests);
        drop(requests);
    }
}

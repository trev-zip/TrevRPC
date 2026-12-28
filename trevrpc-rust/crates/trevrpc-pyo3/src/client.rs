//! Channels, method descriptors and unary calls.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt as _;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use trevrpc::client::{
    Call, CallOptions, Channel, ChannelConfig, TransportPolicy, server_streaming, unary,
};
use trevrpc::client::{bidirectional_streaming, client_streaming};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{
    Code, CompressMessages, CompressStream, Compression, Delivery, Detail, Dictionary, Error,
    Metadata, MethodDelivery, Priority, Status,
};

use crate::reactor::{Queue, Reactor, Ready};
use crate::runtime::{lock, runtime};
use crate::stream::{Kind, Stream, epoch};
use crate::tls::{Session, Sessions, Trust};

/// The most that closing a channel waits for its connections to say so.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

/// The one copy of a message type's name that lives as long as the process, which `trevrpc` wants
/// since generated Rust passes literals. There are as many as the program has message types.
fn intern(name: String) -> &'static str {
    static NAMES: Mutex<Option<HashSet<&'static str>>> = Mutex::new(None);
    let mut names = lock(&NAMES);
    let names = names.get_or_insert_default();
    if let Some(name) = names.get(name.as_str()) {
        return name;
    }
    let name: &'static str = Box::leak(name.into_boxed_str());
    names.insert(name);
    name
}

fn seconds(value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|error| PyValueError::new_err(error.to_string()))
}

fn delivery(value: u8) -> PyResult<Delivery> {
    match value {
        0 => Ok(Delivery::Reliable),
        1 => Ok(Delivery::Droppable),
        2 => Ok(Delivery::Unreliable),
        _ => Err(PyValueError::new_err("not a delivery")),
    }
}

pub struct MethodInfo {
    path: String,
    kind: Kind,
    request: &'static str,
    response: &'static str,
    delivery: MethodDelivery,
    compress: CompressMessages,
    compress_stream: CompressStream,
    early_data: bool,
}

/// A method's descriptor, made once per method so that a call passes one object.
#[pyclass(frozen)]
pub struct Method(Arc<MethodInfo>);

#[pymethods]
impl Method {
    #[new]
    fn new(
        path: String,
        kind: u8,
        request: String,
        response: String,
        request_delivery: u8,
        response_delivery: u8,
        compress: (bool, bool),
        compress_stream: (bool, bool),
        early_data: bool,
    ) -> PyResult<Self> {
        Ok(Self(Arc::new(MethodInfo {
            path,
            kind: Kind::from_wire(kind)?,
            request: intern(request),
            response: intern(response),
            delivery: MethodDelivery::new(
                delivery(request_delivery)?,
                delivery(response_delivery)?,
            ),
            compress: CompressMessages {
                requests: compress.0,
                responses: compress.1,
            },
            compress_stream: CompressStream {
                requests: compress_stream.0,
                responses: compress_stream.1,
            },
            early_data,
        })))
    }
}

impl MethodInfo {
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

/// Cancels a unary call.
#[pyclass(frozen)]
pub struct Cancel(AbortHandle);

#[pymethods]
impl Cancel {
    fn cancel(&self) {
        self.0.abort();
    }
}

fn call_options(
    timeout: Option<f64>,
    metadata: Option<Metadata>,
    priority: Option<(u8, bool)>,
    max_frame_size: usize,
) -> PyResult<CallOptions> {
    let mut options = CallOptions::new().with_max_response_body_size(max_frame_size);
    if let Some(timeout) = timeout {
        options = options.with_timeout(seconds(timeout)?);
    }
    if let Some(metadata) = metadata {
        options = options.with_metadata_map(metadata);
    }
    if let Some((urgency, incremental)) = priority {
        options = options.with_priority(Priority::new(urgency, incremental));
    }
    Ok(options)
}

/// Waits for `channel` to have a connection, which `options` bound too. Usually it has one.
async fn connected(channel: &Channel, options: CallOptions) -> Result<CallOptions, Error> {
    if let Some(connected) = channel.connected().now_or_never() {
        return connected.map(|()| options);
    }
    let Some(timeout) = options.timeout() else {
        channel.connected().await?;
        return Ok(options);
    };
    let started = tokio::time::Instant::now();
    tokio::time::timeout(timeout, channel.connected())
        .await
        .map_err(|_| Status::deadline_exceeded("deadline exceeded"))??;
    Ok(options.with_timeout(timeout.saturating_sub(started.elapsed())))
}

/// Whether [`Client::close`] closed the channel.
#[derive(Clone)]
pub struct Closed(Arc<watch::Sender<bool>>);

impl Closed {
    fn new() -> Self {
        Self(Arc::new(watch::channel(false).0))
    }

    /// The status of a call that ends with `error` now, on this side: `CANCELLED` when it lost its
    /// connection to the channel being closed.
    pub fn status(&self, error: Error) -> Status {
        let status = error.into_status();
        if status.code() == Code::Unavailable && *self.0.borrow() {
            return Self::cancelled();
        }
        status
    }

    /// Resolves with the status of a call that the closing ends, once the channel is closed.
    pub async fn ended(&self) -> Status {
        // The sender is this one, so it cannot be gone.
        let _ = self.0.subscribe().wait_for(|closed| *closed).await;
        Self::cancelled()
    }

    fn cancelled() -> Status {
        Status::cancelled("channel closed")
    }
}

/// Waits until each connection that was just closed has told its server so, so that the process may
/// exit. quinn sends that at once, and then keeps the connection for a while to answer late
/// packets, which nobody has to wait for. It does not say when it sent it, but a closed connection
/// sends nothing else, so it is there once `datagrams`, the number sent before the close, grew.
async fn closes_sent(connections: Vec<(quinn::Connection, u64)>) {
    for (connection, datagrams) in connections {
        let mut turns = 0_u32;
        while connection.stats().udp_tx.datagrams <= datagrams {
            // It usually takes a few turns of another thread.
            if turns < 100 {
                turns = turns.saturating_add(1);
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}

/// Validated compression settings: the zstd level, and dictionaries with the message types each
/// compresses.
#[pyclass(frozen, name = "Compression")]
pub struct CompressionSettings(Compression);

#[pymethods]
impl CompressionSettings {
    #[new]
    fn new(level: i32, dictionaries: Vec<(Vec<u8>, Vec<String>)>) -> PyResult<Self> {
        let compression = dictionaries.into_iter().fold(
            Compression::new().with_level(level),
            |compression, (data, messages)| {
                compression.with_dictionary(Dictionary::new(data).with_messages(messages))
            },
        );
        compression
            .check()
            .map_err(|error| PyValueError::new_err(error.into_status().message().to_owned()))?;
        Ok(Self(compression))
    }
}

/// The delay in seconds of an encoded `google.rpc.RetryInfo`, unless it has none or is invalid.
#[pyfunction]
pub fn retry_delay(detail: Vec<u8>) -> Option<f64> {
    Status::unavailable("")
        .with_details([Detail::new("google.rpc.RetryInfo", detail)])
        .retry_delay()
        .map(|delay| delay.as_secs_f64())
}

/// A channel. It connects once, and then reconnects by itself.
#[pyclass(frozen)]
pub struct Client {
    queue: Arc<Queue>,
    runtime: &'static Runtime,
    sessions: Arc<Sessions>,
    channel: Arc<OnceLock<Channel>>,
    closed: Closed,
}

impl Client {
    fn channel(&self) -> PyResult<Channel> {
        self.channel
            .get()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err("the channel is not connected"))
    }
}

#[pymethods]
impl Client {
    #[new]
    fn new(reactor: &Reactor, session: Option<Bound<'_, Session>>) -> PyResult<Self> {
        let session = session.map(|session| session.get().clone());
        Ok(Self {
            queue: Arc::clone(&reactor.queue),
            runtime: runtime()?,
            sessions: Sessions::new(Arc::clone(&reactor.queue), session),
            channel: Arc::default(),
            closed: Closed::new(),
        })
    }

    /// Connects, and resolves `future` with `None` or the status it failed with. `roots` are the
    /// DER certificates to trust, or `None` for the system's, unless `verify` is false, which trusts
    /// everyone.
    fn connect(
        &self,
        future: Py<PyAny>,
        address: String,
        server_name: String,
        roots: Option<Vec<Vec<u8>>>,
        verify: bool,
        transport: &str,
        tcp_address: Option<String>,
        connect_timeout: f64,
        fallback_delay: f64,
        reprobe_interval: f64,
        idle_timeout: f64,
        tcp_user_timeout: f64,
        max_frame_size: usize,
        compression: &CompressionSettings,
        stream_compression_memory: usize,
        field_compression: bool,
        metadata: Metadata,
        early_data: bool,
        congestion_control: &str,
    ) -> PyResult<Cancel> {
        let mut config = ChannelConfig::new()
            .with_transport_policy(match transport {
                "quic" => TransportPolicy::QuicOnly,
                "tcp" => TransportPolicy::TcpOnly,
                _ => TransportPolicy::Auto,
            })
            .with_fallback_delay(seconds(fallback_delay)?)
            .with_reprobe_interval(seconds(reprobe_interval)?)
            .with_tcp_user_timeout(
                Some(seconds(tcp_user_timeout)?).filter(|timeout| !timeout.is_zero()),
            )
            .with_idle_timeout(seconds(idle_timeout)?)
            .with_max_frame_size(max_frame_size)
            .with_compression(compression.0.clone())
            .with_stream_compression_memory(stream_compression_memory)
            .with_field_compression(field_compression)
            .with_connection_metadata(metadata)
            .with_early_data(early_data)
            .with_congestion_control(congestion_control.parse().map_err(
                |error: trevrpc::Error| {
                    PyValueError::new_err(error.into_status().message().to_owned())
                },
            )?);
        if let Some(address) = tcp_address {
            let address = address
                .parse()
                .map_err(|_| PyValueError::new_err("tcp_address is not an IP address and port"))?;
            config = config.with_tcp_addr(address);
        }
        let connect_timeout = seconds(connect_timeout)?;
        let quic_only = transport == "quic";
        let trust = match roots {
            _ if !verify => Trust::Anyone,
            Some(roots) => Trust::Roots(roots),
            None => Trust::System,
        };
        let sessions = Arc::clone(&self.sessions);
        let connect = async move {
            let mut tls = if trust == Trust::System {
                // It reads the system's store the first time.
                tokio::task::spawn_blocking(|| trust.config())
                    .await
                    .map_err(|error| Status::internal(error.to_string()))??
            } else {
                trust.config()?
            };
            if !quic_only {
                // QMux over TLS resumes no sessions: a ticket from it is none for QUIC.
                let mut tcp = tls.clone();
                tcp.resumption = quinn::rustls::client::Resumption::disabled();
                config = config.with_tcp_fallback(tcp);
            }
            tls.resumption = sessions.resumption();
            let builder = Channel::builder(&address)?
                .config(config)
                .server_name(server_name)
                .connect_timeout(connect_timeout)
                .tcp_fallback(false)
                .tls(tls);
            Box::pin(builder.connect()).await
        };
        let queue = Arc::clone(&self.queue);
        let cell = Arc::clone(&self.channel);
        let task = self.runtime.spawn(async move {
            let failure = match connect.await {
                Ok(channel) => {
                    let _ = cell.set(channel);
                    None
                }
                Err(error) => Some(Error::into_status(error)),
            };
            queue.push(Ready::Done(future, failure));
        });
        Ok(Cancel(task.abort_handle()))
    }

    /// Closes the channel, and resolves `future` once it told the server, or could not for
    /// [`CLOSE_TIMEOUT`].
    fn close(&self, future: Py<PyAny>) {
        // Before any call can end because of it.
        self.closed.0.send_replace(true);
        let mut closing = Vec::new();
        if let Some(channel) = self.channel.get() {
            closing = channel
                .quic_connections()
                .into_iter()
                // One that ended before says nothing more.
                .filter(|connection| connection.close_reason().is_none())
                .map(|connection| {
                    let datagrams = connection.stats().udp_tx.datagrams;
                    (connection, datagrams)
                })
                .collect();
            channel.close();
        }
        self.sessions.wake();
        let queue = Arc::clone(&self.queue);
        self.runtime.spawn(async move {
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, closes_sent(closing)).await;
            queue.push(Ready::Done(future, None));
        });
    }

    /// The TLS session the next QUIC connection resumes.
    fn session(&self) -> Option<Session> {
        self.sessions.newest()
    }

    /// Resolves `future` once there is a session or the channel closed, or returns false when there
    /// is a session already.
    fn wait_session(&self, future: Py<PyAny>) -> bool {
        self.sessions.wait(future)
    }

    /// Drops a future that `wait_session` took and nobody awaits any more.
    fn forget_session(&self, future: Py<PyAny>) {
        self.sessions.forget(&future);
    }

    fn set_connection_metadata(&self, metadata: Metadata) {
        if let Some(channel) = self.channel.get() {
            // Python checked it.
            let _ = channel.set_connection_metadata(metadata);
        }
    }

    fn transport(&self) -> Option<&'static str> {
        let channel = self.channel.get()?;
        channel.transport().map(trevrpc::TransportKind::as_str)
    }

    /// The fields of `trevrpc.ConnectionStats` after the transport.
    #[expect(clippy::type_complexity, reason = "a tuple for one caller")]
    fn stats(
        &self,
    ) -> Option<(
        Option<f64>,
        Option<f64>,
        Option<f64>,
        Option<f64>,
        Option<u64>,
        Option<u64>,
        Option<u64>,
        Option<u64>,
        Option<u64>,
    )> {
        let stats = self.channel.get()?.connection_stats();
        let seconds = |time: Option<Duration>| time.as_ref().map(Duration::as_secs_f64);
        Some((
            seconds(stats.smoothed_rtt),
            seconds(stats.min_rtt),
            seconds(stats.latest_rtt),
            seconds(stats.rtt_variation),
            stats.congestion_window,
            stats.bytes_sent,
            stats.packets_sent,
            stats.bytes_lost,
            stats.packets_lost,
        ))
    }

    /// The UDP payload bytes the QUIC connections sent and received, and the DATAGRAM frames they
    /// received, for the bench and interop clients.
    fn wire(&self) -> (u64, u64, u64) {
        let connections = self
            .channel
            .get()
            .map(Channel::quic_connections)
            .unwrap_or_default();
        connections.iter().map(quinn::Connection::stats).fold(
            (0, 0, 0),
            |(sent, received, datagrams), stats| {
                (
                    stats.udp_tx.bytes.saturating_add(sent),
                    stats.udp_rx.bytes.saturating_add(received),
                    stats.frame_rx.datagram.saturating_add(datagrams),
                )
            },
        )
    }

    /// Starts a unary call, which resolves `future` with the response's bytes, or with
    /// `(bytes, headers, trailers)` when the server sent either, or with the status it failed
    /// with.
    fn unary(
        &self,
        future: Py<PyAny>,
        method: &Method,
        body: &[u8],
        timeout: Option<f64>,
        metadata: Option<Metadata>,
        priority: Option<(u8, bool)>,
        max_frame_size: usize,
    ) -> PyResult<Cancel> {
        let channel = self.channel()?;
        let options = call_options(timeout, metadata, priority, max_frame_size)?;
        let request = RawMessage::new(body.to_vec());
        let method = Arc::clone(&method.0);
        let queue = Arc::clone(&self.queue);
        let closed = self.closed.clone();
        let task = self.runtime.spawn(async move {
            let result = async move {
                let options = connected(&channel, options).await?;
                let call = unary::<_, _, Bytes, _>(&channel, &method.path, &request, options, Raw);
                method.prepare(call).with_response().await
            }
            .await;
            queue.push(Ready::Unary(
                future,
                result.map_err(|error| closed.status(error)),
            ));
        });
        Ok(Cancel(task.abort_handle()))
    }

    /// Starts a streaming call. `body` is the request of a server-streaming one, and `clock`
    /// tells the event loop's time, for a call whose messages come with when they arrived.
    fn stream(
        &self,
        method: &Method,
        body: Option<&[u8]>,
        timeout: Option<f64>,
        metadata: Option<Metadata>,
        priority: Option<(u8, bool)>,
        max_frame_size: usize,
        clock: Option<Bound<'_, PyAny>>,
        priority_updates: bool,
    ) -> PyResult<Stream> {
        let channel = self.channel()?;
        let mut options = call_options(timeout, metadata, priority, max_frame_size)?;
        if clock.is_some() {
            options = options.with_message_timing();
        }
        if priority_updates {
            options = options.with_priority_updates();
        }
        let request = RawMessage::new(body.unwrap_or_default().to_vec());
        let method = Arc::clone(&method.0);
        let kind = method.kind;
        let queue = Arc::clone(&self.queue);
        Ok(Stream::start(
            queue,
            self.runtime,
            self.closed.clone(),
            kind,
            clock.map(|clock| epoch(&clock)).transpose()?,
            move |mut call| async move {
                let options = connected(&channel, options).await?;
                call.bound(options.timeout());
                match kind {
                    Kind::ServerStreaming => {
                        let opening = server_streaming::<_, _, Bytes, _>(
                            &channel,
                            &method.path,
                            &request,
                            options,
                            Raw,
                        );
                        let response = method.prepare(opening).await?;
                        call.read(response).await
                    }
                    Kind::ClientStreaming => {
                        let opening = client_streaming::<_, RawMessage, Bytes, _>(
                            &channel,
                            &method.path,
                            options,
                            Raw,
                        );
                        let (sender, response) = method.prepare(opening).await?.split();
                        call.opened(sender);
                        call.read(response).await
                    }
                    Kind::Bidirectional => {
                        let opening = bidirectional_streaming::<_, RawMessage, Bytes, _>(
                            &channel,
                            &method.path,
                            options,
                            Raw,
                        );
                        let (sender, response) = method.prepare(opening).await?.split();
                        call.opened(sender);
                        call.read(response).await
                    }
                }
            },
        ))
    }
}

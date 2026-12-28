//! Channels, method descriptors and unary calls.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::FutureExt as _;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use tokio::runtime::Runtime;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, Channel, ChannelConfig, TransportPolicy};
use trevrpc::codec::RawMessage;
use trevrpc::{
    CompressMessages, CompressStream, Compression, Delivery, Detail, Dictionary, Error, Metadata,
    MethodDelivery, Priority, RpcKind, Status,
};
use trevrpc_binding::{Closed, Connect, Sessions, bounded};

use crate::reactor::{Queue, Reactor, Ready};
use crate::runtime::runtime;
use crate::stream::{Stream, epoch};
use crate::tls::{Session, Trust};

/// The most that closing a channel waits for its connections to say so.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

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

/// A method's descriptor, made once per method so that a call passes one object.
#[pyclass(frozen)]
pub struct Method(Arc<trevrpc_binding::Method>);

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
        let kind = RpcKind::try_from(i32::from(kind))
            .map_err(|_| PyValueError::new_err("not a method kind"))?;
        let method = trevrpc_binding::Method::new(path, kind, request, response)
            .with_delivery(MethodDelivery::new(
                delivery(request_delivery)?,
                delivery(response_delivery)?,
            ))
            .with_compression(
                CompressMessages {
                    requests: compress.0,
                    responses: compress.1,
                },
                CompressStream {
                    requests: compress_stream.0,
                    responses: compress_stream.1,
                },
            )
            .with_early_data(early_data);
        Ok(Self(Arc::new(method)))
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
    let ((), options) = bounded(options, channel.connected()).await?;
    Ok(options)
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
    sessions: Arc<Sessions<Arc<Queue>>>,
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
        let session = session.map(|session| session.get().0.clone());
        Ok(Self {
            queue: Arc::clone(&reactor.queue),
            runtime: runtime()?,
            sessions: Sessions::new(Arc::clone(&reactor.queue), session),
            channel: Arc::default(),
            closed: Closed::default(),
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
        let connect = Connect {
            address,
            server_name,
            timeout: seconds(connect_timeout)?,
            config,
            quic_only: transport == "quic",
        };
        let trust = match roots {
            _ if !verify => Trust::Anyone,
            Some(roots) => Trust::Roots(roots),
            None => Trust::System,
        };
        let sessions = Arc::clone(&self.sessions);
        let connect = async move {
            let tls = if trust == Trust::System {
                // It reads the system's store the first time.
                tokio::task::spawn_blocking(|| trust.config())
                    .await
                    .map_err(|error| Status::internal(error.to_string()))??
            } else {
                trust.config()?
            };
            connect.connect(tls, &sessions).await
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
        self.closed.close();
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
        self.sessions.close();
        let queue = Arc::clone(&self.queue);
        self.runtime.spawn(async move {
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, closes_sent(closing)).await;
            queue.push(Ready::Done(future, None));
        });
    }

    /// The TLS session the next QUIC connection resumes.
    fn session(&self) -> Option<Session> {
        self.sessions.newest().map(Session)
    }

    /// Resolves `future` once there is a session or the channel closed, or returns false when that
    /// is so already.
    fn wait_session(&self, future: Py<PyAny>) -> bool {
        self.sessions.wait(future).is_none()
    }

    /// Drops a future that `wait_session` took and nobody awaits any more.
    fn forget_session(&self, future: Py<PyAny>) {
        self.sessions.forget(|waiter| waiter.is(&future));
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
                method.unary(&channel, request, options).await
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
        let epoch = clock.map(|clock| epoch(&clock)).transpose()?;
        let call = trevrpc_binding::Stream::start(
            Arc::clone(&self.queue),
            self.runtime,
            self.closed.clone(),
            method.kind(),
            move |call| async move {
                let options = connected(&channel, options).await?;
                method.stream(&channel, request, options, call).await
            },
        );
        Ok(Stream::new(call, epoch))
    }
}

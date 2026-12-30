//! Choosing a transport for each connection generation: QUIC first, `QMux` over TLS as the
//! fallback for networks that block UDP.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt as _, StreamExt as _};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::backup_paths::{BackupPaths, KeptPaths};
use super::early::EarlyGeneration;
use super::pool::{DEFAULT_CROWDED_DIAL_WAIT, QuicPool};
use super::resolve::{Route, Target, happy_eyeballs, resolve_host};
use super::{CallInfo, QmuxTransport, QuicTransport, RpcTransport, StreamingRpcTransport};
use crate::compression::{CompressionConfig, StreamBudget};
use crate::connection_metadata::ConnectionMetadataSource;
use crate::early_data::Handshake;
use crate::sync::MutexExt as _;
use bytes::Bytes;

use crate::{
    BoxStream, ConnectionStats, Error, ResponseEnvelope, ResponseFrame, Result, RpcRequest, Status,
    TransportKind,
};

pub const DEFAULT_FALLBACK_DELAY: Duration = Duration::from_millis(300);
pub const DEFAULT_REPROBE_INTERVAL: Duration = Duration::from_mins(5);

/// Which transports a [`super::Channel`] connects with.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum TransportPolicy {
    /// Prefer QUIC and fall back to `QMux` over TLS when QUIC does not connect within the
    /// fallback delay. Without [`super::ChannelConfig::with_tcp_fallback`] this is QUIC only.
    #[default]
    Auto,
    /// Connect over QUIC only.
    QuicOnly,
    /// Connect over `QMux` over TLS only. Requires [`super::ChannelConfig::with_tcp_fallback`].
    TcpOnly,
}

/// The established transport of one connection generation.
#[derive(Clone)]
pub enum GenerationTransport {
    /// One or more QUIC connections; see [`QuicPool`].
    Quic(QuicPool),
    Qmux(QmuxTransport),
    /// A QUIC connection whose server has yet to answer, while the dial goes on.
    Early(EarlyGeneration),
}

impl GenerationTransport {
    /// The transport's kind: [`TransportKind::Quic`] or [`TransportKind::Qmux`].
    pub(crate) fn kind(&self) -> TransportKind {
        match self {
            Self::Quic(_) => TransportKind::Quic,
            Self::Qmux(_) => TransportKind::Qmux,
            Self::Early(early) => match early.outcome() {
                Some(Ok(winner)) => winner.kind(),
                _ => TransportKind::Quic,
            },
        }
    }

    /// Reads a snapshot of the stats of the generation's connection: over QUIC, of the
    /// generation's own connection, the first of its pool.
    pub(crate) fn connection_stats(&self) -> ConnectionStats {
        match self {
            Self::Quic(pool) => super::quic::quic_connection_stats(pool.primary()),
            Self::Qmux(transport) => transport.connection_stats(),
            Self::Early(early) => match early.outcome() {
                Some(Ok(winner)) => winner.connection_stats(),
                _ => super::quic::quic_connection_stats(early.connection()),
            },
        }
    }

    /// Whether the generation's own connection has ended, which the channel may not have acted on
    /// yet. Connections the pool added do not count: calls go on without them.
    pub(crate) fn has_ended(&self) -> bool {
        match self {
            Self::Quic(pool) => pool.primary().close_reason().is_some(),
            Self::Qmux(transport) => transport.closed().now_or_never().is_some(),
            Self::Early(early) => match early.outcome() {
                Some(Ok(winner)) => winner.has_ended(),
                Some(Err(_)) => true,
                None => false,
            },
        }
    }

    /// Resolves once the connection has ended.
    pub(crate) async fn closed(&self) {
        match self {
            Self::Quic(pool) => {
                pool.primary().closed().await;
            }
            Self::Qmux(transport) => {
                transport.closed().await;
            }
            Self::Early(early) => {
                if let Ok(winner) = early.settled().await {
                    Box::pin(winner.closed()).await;
                }
            }
        }
    }

    pub(crate) fn close(&self, reason: &[u8]) {
        match self {
            Self::Quic(pool) => pool.close(reason),
            Self::Qmux(transport) => transport.close(),
            Self::Early(early) => early.close(reason),
        }
    }

    /// Every QUIC connection of the generation, its own first.
    pub(crate) fn quic_connections(&self) -> Vec<quinn::Connection> {
        match self {
            Self::Quic(pool) => pool.connections(),
            Self::Qmux(_) => Vec::new(),
            Self::Early(early) => match early.outcome() {
                Some(Ok(winner)) => winner.quic_connections(),
                _ => vec![early.connection().clone()],
            },
        }
    }
}

#[crate::async_trait]
impl RpcTransport for GenerationTransport {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        match self {
            Self::Quic(transport) => transport.call(request, body).await,
            Self::Qmux(transport) => transport.call(request, body).await,
            Self::Early(transport) => transport.call(request, body).await,
        }
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        match self {
            Self::Quic(transport) => transport.call_with_info(request, body, info).await,
            Self::Qmux(transport) => transport.call_with_info(request, body, info).await,
            Self::Early(transport) => transport.call_with_info(request, body, info).await,
        }
    }
}

#[crate::async_trait]
impl StreamingRpcTransport for GenerationTransport {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        match self {
            Self::Quic(transport) => transport.streaming_call(request, request_body).await,
            Self::Qmux(transport) => transport.streaming_call(request, request_body).await,
            Self::Early(transport) => transport.streaming_call(request, request_body).await,
        }
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        // Whether the call gets a datagram flow, and its dictionaries, is decided by the
        // transport the race chose.
        match self {
            Self::Quic(transport) => {
                transport
                    .streaming_call_with_info(request, request_body, info)
                    .await
            }
            Self::Qmux(transport) => {
                transport
                    .streaming_call_with_info(request, request_body, info)
                    .await
            }
            Self::Early(transport) => {
                transport
                    .streaming_call_with_info(request, request_body, info)
                    .await
            }
        }
    }
}

/// How to reach a server's TCP listener.
#[derive(Clone)]
pub struct TcpDialer {
    pub(crate) addr: Option<SocketAddr>,
    /// The listener's host name and port, resolved before every dial, which win over `addr`.
    pub(crate) host: Option<(String, u16)>,
    pub(crate) tls: quinn::rustls::ClientConfig,
    /// The connection's `TCP_USER_TIMEOUT`.
    pub(crate) user_timeout: Option<Duration>,
    /// The client's idle timeout.
    pub(crate) idle_timeout: Option<Duration>,
}

impl TcpDialer {
    /// The addresses of the TCP listener, or `None` for the channel's own.
    async fn resolve(&self) -> Result<Option<Vec<SocketAddr>>> {
        match (&self.host, self.addr) {
            (Some((host, port)), _) => resolve_host(host, *port).await.map(Some),
            (None, Some(addr)) => Ok(Some(vec![addr])),
            (None, None) => Ok(None),
        }
    }
}

/// Dials every connection generation of a channel.
#[derive(Clone)]
pub struct Dialer {
    pub(crate) target: Target,
    /// The channel's most recent connection.
    pub(crate) route: Arc<Mutex<Route>>,
    pub(crate) server_name: String,
    /// The channel's dictionaries, which every connection negotiates afresh.
    pub(crate) compression: Option<Arc<CompressionConfig>>,
    /// The memory the channel's stream compression may hold, shared by every connection.
    pub(crate) stream_budget: Option<Arc<StreamBudget>>,
    /// The channel's connection metadata, which every connection offers afresh.
    pub(crate) connection_metadata: Arc<ConnectionMetadataSource>,
    pub(crate) max_frame_size: usize,
    pub(crate) policy: TransportPolicy,
    pub(crate) tcp: Option<TcpDialer>,
    pub(crate) fallback_delay: Duration,
    pub(crate) reprobe_interval: Duration,
    /// Bounds each dial, or `None` for no bound beyond the transports' own.
    pub(crate) connect_timeout: Option<Duration>,
    /// The most QUIC connections a generation spreads its calls over.
    pub(crate) max_quic_connections: usize,
    /// The QUIC connections a generation keeps open and spreads every call over.
    pub(crate) min_quic_connections: usize,
    /// How long a connection a generation added may go unused before it closes.
    pub(crate) quic_idle_timeout: Duration,
    /// How many calls per second, per connection, a generation spreads and grows at.
    pub(crate) quic_call_rate: u64,
    /// How many bytes per second, per connection, a generation spreads and grows at.
    pub(crate) quic_byte_rate: u64,
    /// How long a streaming call that finds every connection crowded waits for the dials.
    pub(crate) quic_crowded_dial_wait: Duration,
    /// When QUIC last lost a race, or `None` while QUIC is preferred.
    pub(crate) quic_failed_at: Arc<Mutex<Option<Instant>>>,
    /// Whether QUIC connections that resume a session send early data; see
    /// [`super::ChannelConfig::with_early_data`].
    pub(crate) early_data: bool,
    /// The backup paths that every QUIC connection keeps open, or `None` without multipath.
    pub(crate) backup_paths: Option<BackupPaths>,
}

impl Dialer {
    /// Connects, or returns a connection that can carry early data as soon as there is one, behind
    /// which the dial goes on; see [`EarlyGeneration`].
    pub(crate) async fn dial_early(&self) -> Result<GenerationTransport> {
        if !self.early_data {
            return self.dial().await;
        }
        let (early, first) = EarlySlot::new(self.connect_timeout);
        let dialer = self.clone();
        let mut dial = Box::pin(async move { dialer.dial_answered(&early).await });
        let (quic, handshake) = tokio::select! {
            biased;
            connected = &mut dial => return connected,
            Ok(first) = first => first,
        };
        Ok(GenerationTransport::Early(EarlyGeneration::new(
            quic, handshake, dial,
        )))
    }

    /// Connects to a server that answers.
    pub(crate) async fn dial(&self) -> Result<GenerationTransport> {
        self.dial_answered(&EarlySlot::default()).await
    }

    /// Connects to a server that answers, within the connect timeout. `early` takes the first
    /// connection that can carry early data before that.
    async fn dial_answered(&self, early: &EarlySlot) -> Result<GenerationTransport> {
        let Some(timeout) = self.connect_timeout else {
            return self.dial_unbounded(early).await;
        };
        tokio::time::timeout(timeout, self.dial_unbounded(early))
            .await
            .map_err(|_| {
                Error::from(Status::unavailable(format!(
                    "transport unavailable: connecting timed out after {timeout:?}"
                )))
            })?
    }

    async fn dial_unbounded(&self, early: &EarlySlot) -> Result<GenerationTransport> {
        match (self.policy, &self.tcp) {
            (TransportPolicy::QuicOnly, _) | (TransportPolicy::Auto, None) => {
                self.dial_quic(&self.target.resolve().await?, early).await
            }
            (TransportPolicy::TcpOnly, Some(tcp)) => {
                let addrs = match tcp.resolve().await? {
                    Some(addrs) => addrs,
                    None => self.target.resolve().await?,
                };
                self.dial_tcp_to(tcp, &addrs).await
            }
            (TransportPolicy::TcpOnly, None) => Err(Error::from(Status::invalid_argument(
                "TransportPolicy::TcpOnly requires ChannelConfig::with_tcp_fallback",
            ))),
            (TransportPolicy::Auto, Some(tcp)) => {
                let addrs = self.target.resolve().await?;
                let remembered = *self.quic_failed_at.lock_unpoisoned();
                if remembered.is_some_and(|failed| failed.elapsed() < self.reprobe_interval) {
                    return self.dial_tcp(tcp, &addrs).await;
                }
                let transport = self.race(tcp, &addrs, early).await?;
                *self.quic_failed_at.lock_unpoisoned() =
                    transport.kind().is_tcp_fallback().then(Instant::now);
                Ok(transport)
            }
        }
    }

    /// Starts QUIC, adds the TCP fallback once QUIC fails or the fallback delay passes, and
    /// returns the first to connect. Dropping the loser abandons its connection attempt.
    async fn race(
        &self,
        tcp: &TcpDialer,
        addrs: &[SocketAddr],
        early: &EarlySlot,
    ) -> Result<GenerationTransport> {
        let quic = self.dial_quic(addrs, early);
        tokio::pin!(quic);
        let quic_error = tokio::select! {
            result = &mut quic => match result {
                Ok(transport) => return Ok(transport),
                Err(error) => Some(error),
            },
            () = tokio::time::sleep(self.fallback_delay) => None,
        };
        let fallback = self.dial_tcp(tcp, addrs);
        tokio::pin!(fallback);
        if let Some(quic_error) = quic_error {
            return fallback
                .await
                .map_err(|tcp_error| both_failed(&quic_error, &tcp_error));
        }
        tokio::select! {
            result = &mut quic => match result {
                Ok(transport) => Ok(transport),
                Err(quic_error) => fallback
                    .await
                    .map_err(|tcp_error| both_failed(&quic_error, &tcp_error)),
            },
            result = &mut fallback => match result {
                Ok(transport) => Ok(transport),
                Err(tcp_error) => quic
                    .await
                    .map_err(|quic_error| both_failed(&quic_error, &tcp_error)),
            },
        }
    }

    /// Dials the generation's QUIC connections, the minimum of them in parallel, to the first of
    /// `addrs` to answer. The first to connect is the generation's own; the others join its pool,
    /// and those that fail are dialed again later.
    ///
    /// It waits for all of them, unless `early` took one, whose calls wait meanwhile: then it waits
    /// for the others only a little longer than for the first, and those that take longer join the
    /// pool once they are answered. The one that `early` took is the generation's own if it is
    /// answered by then, so that its calls stay.
    async fn dial_quic(
        &self,
        addrs: &[SocketAddr],
        early: &EarlySlot,
    ) -> Result<GenerationTransport> {
        // One address keeps the minimum's dials parallel; with more, the first finds the address.
        let (dialer, mut connections) = if let [addr] = addrs {
            (self.to(*addr)?, Vec::new())
        } else {
            let (addr, transport) = happy_eyeballs(addrs, |addr| async move {
                self.to(addr)?.dial_quic_transport(early).await
            })
            .await?;
            (self.to(addr)?, vec![transport])
        };
        let mut dials: FuturesUnordered<QuicDial> = (connections.len()
            ..self.min_quic_connections.max(1))
            .map(|_| {
                let (dialer, early) = (dialer.clone(), early.clone());
                let dial: QuicDial =
                    Box::pin(async move { dialer.dial_quic_transport(&early).await });
                dial
            })
            .collect();
        let mut failure = None;
        let mut until = None;
        loop {
            let next = if connections.is_empty() || early.taken().is_none() {
                dials.next().await
            } else {
                let until = *until.get_or_insert_with(|| {
                    let now = Instant::now();
                    let started = early.started().unwrap_or(now);
                    let fallback = started.checked_add(self.fallback_delay);
                    siblings_until(
                        now,
                        self.quic_crowded_dial_wait,
                        fallback.unwrap_or(now),
                        early.deadline(),
                    )
                });
                let Ok(next) = tokio::time::timeout_at(until, dials.next()).await else {
                    break;
                };
                next
            };
            match next {
                Some(Ok(transport)) => connections.push(transport),
                Some(Err(error)) => failure = failure.or(Some(error)),
                None => break,
            }
        }
        if let Some(taken) = early.taken()
            && let Some(index) = connections
                .iter()
                .position(|transport| transport.connection().stable_id() == taken)
        {
            connections.swap(0, index);
        }
        let mut connections = connections.into_iter();
        let Some(primary) = connections.next() else {
            return Err(failure.unwrap_or_else(|| {
                Error::from(Status::unavailable("no QUIC connection was dialed"))
            }));
        };
        if let Target::Addr { endpoint, addr } = &dialer.target {
            *self.route.lock_unpoisoned() = Route {
                addr: *addr,
                endpoint: Some(endpoint.clone()),
            };
        }
        let pool = QuicPool::new(primary, dialer, connections);
        pool.join(dials, early.deadline());
        Ok(GenerationTransport::Quic(pool))
    }

    /// Keeps the channel's backup paths open on `connection`, which this dialer, a pinned one, made.
    pub(crate) fn keep_backup_paths(&self, connection: &quinn::Connection) -> Option<KeptPaths> {
        let Target::Addr { endpoint, .. } = &self.target else {
            return None;
        };
        let paths = self.backup_paths.as_ref()?;
        Some(paths.keep(connection, endpoint))
    }

    /// This dialer, pinned to `addr`: the connections a generation adds go where its first went.
    fn to(&self, addr: SocketAddr) -> Result<Self> {
        Ok(Self {
            target: Target::Addr {
                endpoint: self.target.endpoint(addr)?,
                addr,
            },
            ..self.clone()
        })
    }

    /// Dials one QUIC connection, with the channel's settings, to a pinned dialer's address, and
    /// waits until the server answered. `early` takes the connection before that if it can carry
    /// early data.
    pub(crate) async fn dial_quic_transport(&self, early: &EarlySlot) -> Result<QuicTransport> {
        let Target::Addr { endpoint, addr } = &self.target else {
            return Err(Error::from(Status::internal(
                "a QUIC connection was dialed without an address",
            )));
        };
        let connecting = endpoint
            .quinn
            .connect(*addr, &self.server_name)
            .map_err(Error::transport)?;
        // A connection that resumes a session can send early data before its handshake.
        let (connection, handshake) = if self.early_data {
            match connecting.into_0rtt() {
                Ok(connection) => {
                    let handshake = Handshake::new(&connection);
                    (connection, Some(handshake))
                }
                Err(connecting) => (connecting.await.map_err(Error::transport)?, None),
            }
        } else {
            (connecting.await.map_err(Error::transport)?, None)
        };
        let transport = QuicTransport::new(connection)
            .with_early_handshake(handshake.clone())
            .with_max_frame_size(self.max_frame_size)
            .with_compression_config(self.compression.clone())
            .with_stream_budget(self.stream_budget.clone())
            .with_connection_metadata(Arc::clone(&self.connection_metadata));
        let Some(handshake) = handshake else {
            return Ok(transport);
        };
        if early.fill(&transport, &handshake) {
            *self.route.lock_unpoisoned() = Route {
                addr: *addr,
                endpoint: Some(endpoint.clone()),
            };
        }
        let answered = handshake.completed().await;
        answered.map_err(|error| {
            let reason = transport.connection().close_reason();
            reason.map_or(error, Error::transport)
        })?;
        Ok(transport)
    }

    /// Connects `QMux` over TLS to the TCP listener, at its own addresses or else at `addrs`.
    async fn dial_tcp(&self, tcp: &TcpDialer, addrs: &[SocketAddr]) -> Result<GenerationTransport> {
        match tcp.resolve().await? {
            Some(own) => self.dial_tcp_to(tcp, &own).await,
            None => self.dial_tcp_to(tcp, addrs).await,
        }
    }

    /// Connects `QMux` over TLS to the first of `addrs` to answer.
    async fn dial_tcp_to(
        &self,
        tcp: &TcpDialer,
        addrs: &[SocketAddr],
    ) -> Result<GenerationTransport> {
        let (addr, transport) = happy_eyeballs(addrs, |addr| {
            QmuxTransport::connect_with_options(
                addr,
                &self.server_name,
                tcp.tls.clone(),
                self.max_frame_size,
                tcp.user_timeout,
                tcp.idle_timeout,
            )
        })
        .await?;
        self.route.lock_unpoisoned().addr = addr;
        Ok(GenerationTransport::Qmux(
            transport
                .with_compression_config(self.compression.clone())
                .with_stream_budget(self.stream_budget.clone())
                .with_connection_metadata(Arc::clone(&self.connection_metadata)),
        ))
    }
}

/// A dial of one QUIC connection.
pub type QuicDial = Pin<Box<dyn Future<Output = Result<QuicTransport>> + Send>>;

type EarlySender = oneshot::Sender<(QuicTransport, Handshake)>;

/// Takes the first connection of a dial that can carry early data, before its server has answered.
/// The default takes none.
#[derive(Clone, Default)]
pub struct EarlySlot(Option<Arc<Slot>>);

struct Slot {
    sender: Mutex<Option<EarlySender>>,
    /// The connection it took, by its stable ID.
    taken: OnceLock<usize>,
    started: Instant,
    /// When the dial times out.
    deadline: Option<Instant>,
}

impl EarlySlot {
    /// For a dial that starts now and may take `timeout`.
    fn new(timeout: Option<Duration>) -> (Self, oneshot::Receiver<(QuicTransport, Handshake)>) {
        let (sender, first) = oneshot::channel();
        let started = Instant::now();
        let slot = Slot {
            sender: Mutex::new(Some(sender)),
            taken: OnceLock::new(),
            started,
            deadline: timeout.and_then(|timeout| started.checked_add(timeout)),
        };
        (Self(Some(Arc::new(slot))), first)
    }

    /// Returns whether it took the connection, as the first one.
    fn fill(&self, transport: &QuicTransport, handshake: &Handshake) -> bool {
        let Some(slot) = &self.0 else { return false };
        let Some(sender) = slot.sender.lock_unpoisoned().take() else {
            return false;
        };
        let id = transport.connection().stable_id();
        slot.taken.get_or_init(|| id);
        sender.send((transport.clone(), handshake.clone())).is_ok()
    }

    /// The stable ID of the connection it took.
    fn taken(&self) -> Option<usize> {
        self.0.as_ref()?.taken.get().copied()
    }

    fn started(&self) -> Option<Instant> {
        Some(self.0.as_ref()?.started)
    }

    fn deadline(&self) -> Option<Instant> {
        self.0.as_ref()?.deadline
    }
}

/// Until when a dial whose first QUIC connection was answered at `now` waits for its other ones.
///
/// That is `wait`, for which streams wait for further connections too, but at least the default of
/// that: the connection with early data may be answered right after another, and is then kept. It
/// ends when the TCP `fallback` starts, which would otherwise win against a connection that was
/// answered, unless that is within the default: on a path that slow, connecting over TCP takes
/// longer. It leaves half of what is left until the dial's `deadline`.
fn siblings_until(
    now: Instant,
    wait: Duration,
    fallback: Instant,
    deadline: Option<Instant>,
) -> Instant {
    let after = |wait| now.checked_add(wait).unwrap_or(fallback);
    let until = after(wait)
        .min(fallback)
        .max(after(DEFAULT_CROWDED_DIAL_WAIT));
    deadline.map_or(until, |deadline| {
        until.min(after(deadline.duration_since(now).mul_f32(0.5)))
    })
}

fn both_failed(quic: &Error, tcp: &Error) -> Error {
    Error::from(Status::unavailable(format!(
        "transport unavailable: QUIC: {quic}; QMux over TLS: {tcp}"
    )))
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_CROWDED_DIAL_WAIT, siblings_until};
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn the_wait_for_siblings_is_bounded_on_both_sides() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let default = DEFAULT_CROWDED_DIAL_WAIT;
        let wait = |wait, fallback, deadline: Option<Duration>| {
            let deadline = deadline.map(|deadline| now + deadline);
            siblings_until(now, wait, now + fallback, deadline) - now
        };
        // The setting counts between the default and the start of the fallback.
        assert_eq!(wait(ms(200), ms(290), None), ms(200));
        assert_eq!(wait(Duration::ZERO, ms(290), None), default);
        assert_eq!(wait(Duration::from_secs(10), ms(290), None), ms(290));
        // On a slow path the fallback starts first.
        assert_eq!(wait(ms(200), Duration::ZERO, None), default);
        // The dial still has time to end.
        assert_eq!(wait(ms(200), ms(290), Some(ms(100))), ms(50));
    }
}

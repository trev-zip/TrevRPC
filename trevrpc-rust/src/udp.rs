//! The QUIC side of a server: a Quinn endpoint, and the UDP load balancers in front of it that
//! name the client with a PROXY protocol header on every datagram. Every endpoint this crate binds,
//! client or server, also gets larger socket buffers than the system's defaults; see
//! [`client_endpoint`].
//!
//! A UDP load balancer cannot open a connection with a PROXY header, so a trusted one puts a
//! version 2 header in front of every datagram it forwards instead. The endpoint's socket strips
//! it before Quinn reads the datagram, so QUIC keeps talking to the load balancer, and remembers
//! the client it names for the address the datagram came from. The server reports that client as
//! the connection's [`RequestContext::remote_addr`](crate::server::RequestContext::remote_addr).

use std::collections::HashMap;
use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, RwLock};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, UdpSender};
use tokio::sync::watch;

use crate::proxy_protocol;
use crate::server::{AddressValidation, canonical_addr};
use crate::sync::{MutexExt as _, RwLockExt as _};
use crate::tcp::{self, IpPrefix};

/// How long the client of an address is remembered after its last datagram. Every datagram names
/// the client again, and the server looks it up as the streams and requests of a datagram arrive,
/// so it only has to outlast their processing.
const FLOW_TIMEOUT: Duration = Duration::from_secs(60);
/// How often the addresses whose datagrams stopped are forgotten.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);
/// How many addresses of trusted proxies are remembered. Datagrams from further addresses are
/// dropped.
const MAX_FLOWS: usize = 1 << 18;
/// How often dropped datagrams are logged.
const DROP_REPORT_INTERVAL: Duration = Duration::from_secs(10);
/// The receive and send buffer sizes asked for on every UDP socket this crate binds, as quic-go
/// asks for. Quinn leaves the system's defaults, about 208 KiB on Linux, and a socket that small
/// drops datagrams when a burst arrives faster than the endpoint reads them, as when a Wi-Fi or
/// cellular link delivers aggregated frames: every drop then cuts the sender's congestion window.
/// Linux caps the request at `net.core.rmem_max` and `net.core.wmem_max`, and reports twice what
/// it grants.
const SOCKET_BUFFER_BYTES: usize = 7 << 20;

/// Binds a client endpoint on `addr`, as [`quinn::Endpoint::client`] does, with receive and send
/// buffers of 7 MiB where the system allows them. An IPv6 address binds a dual-stack socket where
/// the system allows it, so `[::]:0` can dial IPv4 servers too.
///
/// The system's default buffers drop the bursts that Wi-Fi and cellular links deliver, and each
/// drop slows the connection as congestion would. Linux caps the buffers at `net.core.rmem_max`
/// and `net.core.wmem_max`; when that leaves the receive buffer smaller, this logs a warning, once
/// per process.
///
/// # Errors
///
/// When the socket cannot be bound, or there is no async runtime.
pub fn client_endpoint(addr: SocketAddr) -> io::Result<quinn::Endpoint> {
    let runtime =
        quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))?;
    quinn::Endpoint::new(
        quinn::EndpointConfig::default(),
        None,
        bind_socket(addr)?,
        runtime,
    )
}

/// Has an IPv6 `socket` for `addr` take IPv4 too where the system allows it. Linux and macOS do so by
/// default, and Windows does not.
pub(crate) fn dual_stack(socket: &socket2::Socket, addr: SocketAddr) {
    if addr.is_ipv6()
        && let Err(error) = socket.set_only_v6(false)
    {
        tracing::debug!(%error, "unable to make the socket dual-stack");
    }
}

/// Binds a UDP socket for a QUIC endpoint, [dual-stack](dual_stack), and sizes its buffers.
pub(crate) fn bind_socket(addr: SocketAddr) -> io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    dual_stack(&socket, addr);
    socket.bind(&addr.into())?;
    let socket = socket.into();
    size_buffers(&socket);
    Ok(socket)
}

/// Asks for [`SOCKET_BUFFER_BYTES`] buffers. A socket the system will not resize keeps working
/// with smaller ones.
fn size_buffers(socket: &std::net::UdpSocket) {
    let Ok(state) = quinn::udp::UdpSocketState::new(socket.into()) else {
        return;
    };
    let _ = state.set_recv_buffer_size(socket.into(), SOCKET_BUFFER_BYTES);
    let _ = state.set_send_buffer_size(socket.into(), SOCKET_BUFFER_BYTES);
    if let Ok(reported) = state.recv_buffer_size(socket.into())
        && granted_buffer(reported) < SOCKET_BUFFER_BYTES
    {
        static WARNED: Once = Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                granted = granted_buffer(reported),
                wanted = SOCKET_BUFFER_BYTES,
                "the UDP receive buffer is smaller than QUIC needs to absorb bursts without \
                 loss; raise net.core.rmem_max"
            );
        });
    }
}

/// The buffer size a system granted, from the size it reports: Linux reports twice what it grants,
/// keeping the rest for its own bookkeeping.
fn granted_buffer(reported: usize) -> usize {
    if cfg!(target_os = "linux") {
        reported / 2
    } else {
        reported
    }
}

/// A Quinn endpoint for [`Server::serve`](crate::server::Server::serve) and its variants, which
/// also take a bare [`quinn::Endpoint`].
pub struct QuicEndpoint {
    endpoint: quinn::Endpoint,
    /// The clients trusted proxies name, or `None` when none are trusted.
    clients: Option<Arc<ProxiedClients>>,
    /// The socket, unless a bare endpoint came with one of its own.
    socket: EndpointSocket,
}

/// Tells when the UDP socket of a [`QuicEndpoint`] is closed (see [`QuicEndpoint::socket`]).
#[derive(Clone)]
pub struct EndpointSocket(Option<watch::Receiver<()>>);

impl EndpointSocket {
    /// Waits until the socket is closed, so that its port is free to bind again. The endpoint keeps
    /// it for a moment after a server that served it returned, and for as long as there is a clone
    /// of it. Returns at once for the socket of an endpoint that was not bound with
    /// [`QuicEndpoint::server`].
    pub async fn closed(self) {
        if let Some(mut open) = self.0 {
            // Nothing is ever sent: it fails once the last sender, a part of the socket, is gone.
            while open.changed().await.is_ok() {}
        }
    }

    /// Waits up to `timeout` for the socket to close, as [`closed`](Self::closed) does, and
    /// returns whether it did. `closing` lasts until the socket is closed, after the timeout too, so
    /// that [`bind_retrying`] goes on trying its port meanwhile.
    pub async fn closed_within(self, closing: SocketClosing, timeout: Duration) -> bool {
        let closed = tokio::spawn(async move {
            self.closed().await;
            drop(closing);
        });
        tokio::time::timeout(timeout, closed).await.is_ok()
    }
}

/// How long [`bind_retrying`] tries a port in use while a socket of this process closes. Quinn
/// keeps a socket for three probe timeouts of every connection that was open, which are 3 seconds
/// for one whose round-trip time it had not measured yet, and more on a busy machine.
const CLOSING_BIND_TIMEOUT: Duration = Duration::from_secs(5);
/// How often it does.
const BIND_INTERVAL: Duration = Duration::from_millis(10);

/// How many [`SocketClosing`] there are.
static CLOSING: AtomicUsize = AtomicUsize::new(0);

/// A socket of this process that is about to close, from when its server starts to stop until the
/// socket is closed (see [`EndpointSocket::closed_within`]). While there is one, [`bind_retrying`]
/// tries a port in use for longer, as it may be that socket's.
#[must_use = "the socket counts as closing only while this lives"]
pub struct SocketClosing(());

impl SocketClosing {
    pub fn new() -> Self {
        CLOSING.fetch_add(1, Ordering::AcqRel);
        Self(())
    }
}

impl Default for SocketClosing {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SocketClosing {
    fn drop(&mut self) {
        CLOSING.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Binds with `bind`, which is tried again while the port is in use, for up to `timeout`, or for up
/// to 5 seconds while a socket of this process closes (see [`SocketClosing`]): a server that just
/// stopped may still hold the port. Waiting ends early, with the last failure, once `give_up`
/// completes.
///
/// # Errors
///
/// What the last attempt failed with.
pub async fn bind_retrying<T>(
    timeout: Duration,
    give_up: impl Future<Output = ()>,
    bind: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    bind_retrying_while(&CLOSING, timeout, give_up, bind).await
}

/// [`bind_retrying`], with `closing` as the number of sockets that close.
async fn bind_retrying_while<T>(
    closing: &AtomicUsize,
    timeout: Duration,
    give_up: impl Future<Output = ()>,
    mut bind: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let start = tokio::time::Instant::now();
    let mut give_up = std::pin::pin!(give_up);
    loop {
        let limit = if closing.load(Ordering::Acquire) > 0 {
            CLOSING_BIND_TIMEOUT.max(timeout)
        } else {
            timeout
        };
        match bind() {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse && start.elapsed() < limit => {
                tokio::select! {
                    () = tokio::time::sleep(BIND_INTERVAL) => {}
                    () = &mut give_up => return Err(error),
                }
            }
            bound => return bound,
        }
    }
}

impl QuicEndpoint {
    /// Binds a server endpoint on `addr`, as [`quinn::Endpoint::server`] does, behind the UDP
    /// load balancers in `trusted_proxies`, with the larger socket buffers of [`client_endpoint`].
    /// An IPv6 address such as `[::]` also takes IPv4 where the system allows it, on Windows too.
    ///
    /// Every datagram from a trusted proxy must start with a PROXY protocol version 2 header,
    /// which is stripped. The source address of the headers from a proxy's address when the
    /// connection on it completes its handshake becomes the connection's
    /// [`RequestContext::remote_addr`](crate::server::RequestContext::remote_addr), looked up
    /// again only when the connection's address changes, while QUIC keeps talking to the proxy. A datagram from a trusted proxy
    /// without a valid header is dropped and logged, at most once every 10 seconds; one from
    /// anywhere else is never read for a header. A `LOCAL` header, or one for an address family
    /// other than UDP over IPv4 or IPv6, leaves the proxy's own address.
    ///
    /// The header takes up to 52 bytes of every datagram, plus any extensions, which the path
    /// between the proxy and the endpoint must have room for.
    ///
    /// # Errors
    ///
    /// When the socket cannot be bound, or there is no async runtime.
    pub fn server(
        config: quinn::ServerConfig,
        addr: SocketAddr,
        trusted_proxies: impl IntoIterator<Item = IpPrefix>,
    ) -> io::Result<Self> {
        let trusted: Vec<IpPrefix> = trusted_proxies.into_iter().collect();
        let socket = bind_socket(addr)?;
        let runtime =
            quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))?;
        let mut socket = runtime.wrap_udp_socket(socket)?;
        let mut clients = None;
        if !trusted.is_empty() {
            let trusted_clients = Arc::new(ProxiedClients::new(trusted));
            socket = Box::new(ProxiedSocket {
                inner: socket,
                clients: Arc::clone(&trusted_clients),
                flows: Flows::default(),
            });
            clients = Some(trusted_clients);
        }
        let (open, closed) = watch::channel(());
        let socket = Box::new(TrackedSocket {
            inner: socket,
            open,
        });
        let endpoint = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            Some(config),
            socket,
            runtime,
        )?;
        Ok(Self {
            endpoint,
            clients,
            socket: EndpointSocket(Some(closed)),
        })
    }

    /// The Quinn endpoint, for its address and statistics.
    #[must_use]
    pub const fn endpoint(&self) -> &quinn::Endpoint {
        &self.endpoint
    }

    /// The endpoint's socket, to wait for its end once a server has served it.
    #[must_use]
    pub fn socket(&self) -> EndpointSocket {
        self.socket.clone()
    }

    pub(crate) fn into_parts(self) -> (quinn::Endpoint, Option<Arc<ProxiedClients>>) {
        (self.endpoint, self.clients)
    }
}

impl From<quinn::Endpoint> for QuicEndpoint {
    /// An endpoint behind no trusted proxies.
    fn from(endpoint: quinn::Endpoint) -> Self {
        Self {
            endpoint,
            clients: None,
            socket: EndpointSocket(None),
        }
    }
}

impl fmt::Debug for QuicEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QuicEndpoint")
            .field("proxied", &self.clients.is_some())
            .finish_non_exhaustive()
    }
}

/// A socket whose end an [`EndpointSocket`] waits for. Quinn owns the receiving half, and every
/// connection has a sender of its own that keeps the system's socket open too.
#[derive(Debug)]
struct TrackedSocket {
    inner: Box<dyn AsyncUdpSocket>,
    /// Declared after `inner`, so that it is dropped once `inner` is.
    open: watch::Sender<()>,
}

impl AsyncUdpSocket for TrackedSocket {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(TrackedSender {
            inner: self.inner.create_sender(),
            _open: self.open.clone(),
        })
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        self.inner.poll_recv(cx, bufs, meta)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    fn max_receive_segments(&self) -> usize {
        self.inner.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.inner.may_fragment()
    }
}

/// A sender of a [`TrackedSocket`].
#[derive(Debug)]
struct TrackedSender {
    inner: Pin<Box<dyn UdpSender>>,
    /// Declared after `inner`, so that it is dropped once `inner` is.
    _open: watch::Sender<()>,
}

impl UdpSender for TrackedSender {
    fn poll_send(
        mut self: Pin<&mut Self>,
        transmit: &Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner.as_mut().poll_send(transmit, cx)
    }

    fn max_transmit_segments(&self) -> usize {
        self.inner.max_transmit_segments()
    }
}

/// The client of one QUIC connection behind trusted proxies.
pub(crate) struct ProxiedPeer {
    clients: Arc<ProxiedClients>,
    /// The connection's remote address when its client was last found, and the client.
    last: Mutex<(SocketAddr, SocketAddr)>,
}

impl ProxiedPeer {
    /// Looks up the client of `connection`, which has completed its handshake.
    pub(crate) fn new(clients: Arc<ProxiedClients>, connection: &quinn::Connection) -> Self {
        Self::at(clients, connection.remote_address())
    }

    fn at(clients: Arc<ProxiedClients>, peer: SocketAddr) -> Self {
        let client = clients.client_of(peer).unwrap_or(peer);
        Self {
            clients,
            last: Mutex::new((peer, client)),
        }
    }

    /// The client of `connection`: the client the PROXY headers of a trusted proxy at its remote
    /// address name, or that address itself. It is looked up when the connection has completed
    /// its handshake, and again only when its remote address changes, so a header forged later in
    /// the name of the proxy does not move a connection to another client.
    ///
    /// With several paths, the server may turn to one that nothing arrived on for so long that its
    /// client was forgotten. Until something does, the client is the one from before.
    pub(crate) fn client_addr(&self, connection: &quinn::Connection) -> SocketAddr {
        self.client_at(connection.remote_address())
    }

    fn client_at(&self, peer: SocketAddr) -> SocketAddr {
        let mut last = self.last.lock_unpoisoned();
        if last.0 != peer
            && let Some(client) = self.clients.client_of(peer)
        {
            *last = (peer, client);
        }
        let client = last.1;
        drop(last);
        canonical_addr(client)
    }
}

/// Decides which connection attempts from addresses QUIC has not validated must prove them with a
/// Retry first, as [`AddressValidation`] says.
pub(crate) struct RetryPolicy {
    validation: AddressValidation,
    /// The attempts that may still pass, in billionths, for [`AddressValidation::AboveRate`]: a
    /// token bucket that holds a second's worth.
    tokens: u128,
    last: Instant,
}

/// What one attempt costs from [`RetryPolicy::tokens`].
const ATTEMPT: u128 = 1_000_000_000;

impl RetryPolicy {
    pub(crate) fn new(validation: AddressValidation, now: Instant) -> Self {
        let mut policy = Self {
            validation,
            tokens: 0,
            last: now,
        };
        policy.tokens = policy.capacity();
        policy
    }

    fn capacity(&self) -> u128 {
        match self.validation {
            AddressValidation::AboveRate(rate) => u128::from(rate.get()).saturating_mul(ATTEMPT),
            _ => 0,
        }
    }

    /// Whether an attempt at `now` from an address that is not validated must validate it.
    pub(crate) fn should_retry(&mut self, now: Instant) -> bool {
        let rate = match self.validation {
            AddressValidation::Off => return false,
            AddressValidation::Always => return true,
            AddressValidation::AboveRate(rate) => u128::from(rate.get()),
        };
        let elapsed = now.saturating_duration_since(self.last).as_nanos();
        if elapsed > 0 {
            self.tokens = self
                .tokens
                .saturating_add(elapsed.saturating_mul(rate))
                .min(self.capacity());
            self.last = now;
        }
        match self.tokens.checked_sub(ATTEMPT) {
            Some(tokens) => {
                self.tokens = tokens;
                false
            }
            None => true,
        }
    }
}

/// The addresses that trusted proxies forward datagrams from, and the clients their PROXY
/// headers name.
pub(crate) struct ProxiedClients {
    trusted: Vec<IpPrefix>,
    /// Those that datagrams arrived from lately. One whose header names no client is its own.
    clients: RwLock<HashMap<SocketAddr, SocketAddr>>,
}

impl ProxiedClients {
    fn new(trusted: Vec<IpPrefix>) -> Self {
        Self {
            trusted,
            clients: RwLock::default(),
        }
    }

    fn trusts(&self, peer: SocketAddr) -> bool {
        tcp::trusts(&self.trusted, peer.ip())
    }

    /// The client the datagrams from `peer` were last forwarded for, which is `peer` itself when
    /// it is no trusted proxy or their headers name none, or `None` when none arrived lately.
    fn client_of(&self, peer: SocketAddr) -> Option<SocketAddr> {
        if !self.trusts(peer) {
            return Some(peer);
        }
        self.clients.read_unpoisoned().get(&peer).copied()
    }

    /// Records `changes`; one without a client forgets its address.
    fn apply(&self, changes: &mut Vec<(SocketAddr, Option<SocketAddr>)>) {
        let mut clients = self.clients.write_unpoisoned();
        for (peer, client) in changes.drain(..) {
            match client {
                Some(client) => clients.insert(peer, client),
                None => clients.remove(&peer),
            };
        }
    }
}

/// The socket of an endpoint behind trusted proxies. It strips the PROXY header of every
/// datagram from them, and drops the ones without a valid header. Datagrams from anywhere else
/// are not read for one, and sends go to the socket unchanged.
struct ProxiedSocket {
    inner: Box<dyn AsyncUdpSocket>,
    clients: Arc<ProxiedClients>,
    flows: Flows,
}

impl fmt::Debug for ProxiedSocket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxiedSocket")
            .field("inner", &self.inner)
            .field("trusted", &self.clients.trusted)
            .finish_non_exhaustive()
    }
}

impl AsyncUdpSocket for ProxiedSocket {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        self.inner.create_sender()
    }

    fn poll_recv(
        &mut self,
        context: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let count = ready!(self.inner.poll_recv(context, bufs, meta))?;
        let mut received = None;
        for (buf, meta) in bufs.iter_mut().zip(meta.iter_mut()).take(count) {
            if !self.clients.trusts(meta.addr) {
                continue;
            }
            let now = *received.get_or_insert_with(Instant::now);
            self.flows.strip(buf, meta, now);
        }
        if let Some(now) = received {
            self.flows.finish(now, &self.clients);
        }
        Poll::Ready(Ok(count))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    fn max_receive_segments(&self) -> usize {
        self.inner.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.inner.may_fragment()
    }
}

/// What the socket knows of the addresses of trusted proxies.
#[derive(Default)]
struct Flows {
    by_peer: HashMap<SocketAddr, Flow>,
    /// Clients changed since they were last published, `None` for an address forgotten.
    changes: Vec<(SocketAddr, Option<SocketAddr>)>,
    last_sweep: Option<Instant>,
    /// The datagrams dropped since the last report, the last of them from this address for this
    /// reason.
    dropped: u64,
    last_drop: Option<(SocketAddr, &'static str)>,
    last_report: Option<Instant>,
}

/// One address of a trusted proxy.
struct Flow {
    /// The client the last header named, or the address itself when it named none.
    client: SocketAddr,
    seen: Instant,
}

impl Flows {
    /// Strips the PROXY header of every datagram in `buf`, as `meta` describes them, from a
    /// trusted proxy at `now`, and records the clients they name.
    ///
    /// With GRO, the buffer holds several datagrams from one address, each `meta.stride` bytes but
    /// the last, which may be shorter. Their payloads are moved together, and the stride becomes
    /// the payload length of the first. A datagram without a valid header, or whose payload cannot
    /// take that stride, is dropped; one with only a header, such as a health check, has nothing
    /// to keep.
    fn strip(&mut self, buf: &mut [u8], meta: &mut RecvMeta, now: Instant) {
        let len = meta.len.min(buf.len());
        let stride = if meta.stride == 0 { len } else { meta.stride };
        let mut read = 0_usize;
        let mut written = 0_usize;
        let mut new_stride = None;
        while read < len {
            let end = read.saturating_add(stride).min(len);
            let datagram = buf.get(read..end).unwrap_or_default();
            match self.header(datagram, meta.addr, now) {
                Ok(header_len) => {
                    let payload = end.saturating_sub(read).saturating_sub(header_len);
                    let fits = match new_stride {
                        _ if payload == 0 => false,
                        None => true,
                        // Only the last datagram may be shorter than the stride.
                        Some(new_stride) => {
                            payload == new_stride || (end == len && payload < new_stride)
                        }
                    };
                    if fits {
                        buf.copy_within(read.saturating_add(header_len)..end, written);
                        written = written.saturating_add(payload);
                        new_stride.get_or_insert(payload);
                    } else if payload > 0 {
                        self.dropped(meta.addr, "PROXY v2 headers of different lengths");
                    }
                }
                Err(reason) => self.dropped(meta.addr, reason),
            }
            read = end;
        }
        meta.len = written;
        if let Some(new_stride) = new_stride {
            meta.stride = new_stride;
        }
    }

    /// Parses the header of `datagram`, from `peer` at `now`, records the client it names, and
    /// returns its length.
    fn header(
        &mut self,
        datagram: &[u8],
        peer: SocketAddr,
        now: Instant,
    ) -> Result<usize, &'static str> {
        let (client, header_len) = proxy_protocol::parse_datagram(datagram)?;
        let client = client.map_or(peer, canonical_addr);
        let flows_len = self.by_peer.len();
        match self.by_peer.get_mut(&peer) {
            Some(flow) => {
                if flow.client != client {
                    flow.client = client;
                    self.changes.push((peer, Some(client)));
                }
                flow.seen = now;
            }
            None if flows_len >= MAX_FLOWS => {
                return Err("too many addresses of trusted UDP proxies");
            }
            None => {
                self.by_peer.insert(peer, Flow { client, seen: now });
                self.changes.push((peer, Some(client)));
            }
        }
        Ok(header_len)
    }

    fn dropped(&mut self, peer: SocketAddr, reason: &'static str) {
        self.dropped = self.dropped.saturating_add(1);
        self.last_drop = Some((peer, reason));
    }

    /// Ends a receive whose datagrams from trusted proxies arrived at `now`: forgets the addresses
    /// that went quiet, publishes the clients that changed to `clients`, and logs the dropped
    /// datagrams when a report is due.
    fn finish(&mut self, now: Instant, clients: &ProxiedClients) {
        if self
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= SWEEP_INTERVAL)
        {
            let changes = &mut self.changes;
            self.by_peer.retain(|peer, flow| {
                let live = now.saturating_duration_since(flow.seen) <= FLOW_TIMEOUT;
                if !live {
                    changes.push((*peer, None));
                }
                live
            });
            self.last_sweep = Some(now);
        }
        if !self.changes.is_empty() {
            clients.apply(&mut self.changes);
        }
        if let Some((peer, reason)) = self.last_drop
            && self
                .last_report
                .is_none_or(|last| now.saturating_duration_since(last) >= DROP_REPORT_INTERVAL)
        {
            tracing::warn!(
                dropped = self.dropped,
                %peer,
                reason,
                "dropped datagrams from trusted UDP proxies"
            );
            self.dropped = 0;
            self.last_drop = None;
            self.last_report = Some(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    use quinn::udp::RecvMeta;

    use super::{
        AddressValidation, FLOW_TIMEOUT, Flows, MAX_FLOWS, ProxiedClients, ProxiedPeer,
        RetryPolicy, SWEEP_INTERVAL, SocketClosing, bind_retrying, bind_retrying_while,
    };

    fn addr(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }

    /// A certificate for `localhost` and its key.
    type Identity = (quinn::rustls::pki_types::CertificateDer<'static>, Vec<u8>);

    fn identity() -> Identity {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        (certified.cert.into(), certified.signing_key.serialize_der())
    }

    /// A server endpoint on `addr` that presents `cert`.
    fn endpoint((cert, key): &Identity, addr: SocketAddr) -> std::io::Result<super::QuicEndpoint> {
        let key = quinn::rustls::pki_types::PrivatePkcs8KeyDer::from(key.clone());
        let tls = crate::crypto::server_config_builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key.into())
            .unwrap();
        let config = crate::server::Server::new().quic_config(tls).unwrap();
        super::QuicEndpoint::server(config, addr, [])
    }

    /// Once the socket of a dropped endpoint is closed, its port can be bound again. A connection
    /// keeps it open.
    #[tokio::test]
    async fn a_closed_socket_frees_its_port() {
        let identity = identity();
        let bind = |addr| endpoint(&identity, addr);
        let first = bind(addr("127.0.0.1:0")).unwrap();
        let bound = first.endpoint().local_addr().unwrap();
        assert!(bind(bound).is_err(), "the port is taken");

        let mut roots = quinn::rustls::RootCertStore::empty();
        roots.add(identity.0.clone()).unwrap();
        let tls = crate::crypto::client_config_builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let config = crate::client::ChannelConfig::new()
            .quic_config(tls)
            .unwrap();
        let client = super::client_endpoint(addr("127.0.0.1:0")).unwrap();
        let connecting = client.connect_with(config, bound, "localhost").unwrap();
        let accepting = async { first.endpoint().accept().await.unwrap().await };
        let (connected, accepted) = tokio::join!(connecting, accepting);
        let (_connected, accepted) = (connected.unwrap(), accepted.unwrap());

        let socket = first.socket();
        drop(first);
        let early = tokio::time::timeout(Duration::from_millis(50), socket.clone().closed()).await;
        assert!(early.is_err(), "the connection keeps the socket open");
        assert!(bind(bound).is_err(), "the port is still taken");

        drop(accepted);
        tokio::time::timeout(Duration::from_secs(5), socket.closed())
            .await
            .expect("the socket closes in time");
        bind(bound).expect("the port is free");
    }

    /// A socket that outlives the wait for it still counts as closing, so that the next server
    /// gets its port once it is closed.
    #[tokio::test]
    async fn a_socket_that_closes_late_frees_its_port_for_a_server_that_waits() {
        let identity = identity();
        let first = endpoint(&identity, addr("127.0.0.1:0")).unwrap();
        let bound = first.endpoint().local_addr().unwrap();
        // A clone keeps the endpoint, and with it the socket.
        let clone = first.endpoint().clone();
        let socket = first.socket();
        drop(first);
        assert!(
            !socket
                .closed_within(SocketClosing::new(), Duration::from_millis(20))
                .await,
            "the socket is open"
        );
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(clone);
        });
        let second = bind_retrying(Duration::ZERO, std::future::pending(), || {
            endpoint(&identity, bound)
        })
        .await
        .expect("the port is free once the socket closed");
        assert_eq!(second.endpoint().local_addr().unwrap(), bound);
        release.await.unwrap();
    }

    /// Without a timeout, a port in use is tried once while no socket closes, and again while one
    /// does.
    #[tokio::test]
    async fn a_port_in_use_is_tried_again_only_while_a_socket_closes() {
        // Not the count of the process, in which other tests' sockets close.
        for (closing, tries) in [(0, 1), (1, 3)] {
            let mut tried = 0;
            let bound = bind_retrying_while(
                &AtomicUsize::new(closing),
                Duration::ZERO,
                std::future::pending(),
                || {
                    tried += 1;
                    if tried < 3 {
                        Err(std::io::ErrorKind::AddrInUse.into())
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
            assert_eq!(tried, tries, "{closing} sockets close");
            assert_eq!(bound.is_ok(), closing > 0);
        }
    }

    /// A port in use is tried again for as long as asked to, and the wait ends once given up.
    #[tokio::test]
    async fn a_port_in_use_is_tried_again_until_given_up() {
        let held = std::net::UdpSocket::bind(addr("127.0.0.1:0")).unwrap();
        let bound = held.local_addr().unwrap();
        let start = Instant::now();
        let failed = bind_retrying(
            Duration::from_secs(60),
            tokio::time::sleep(Duration::from_millis(50)),
            || std::net::UdpSocket::bind(bound),
        )
        .await
        .expect_err("the port stays in use");
        assert_eq!(failed.kind(), std::io::ErrorKind::AddrInUse);
        assert!(
            start.elapsed() >= Duration::from_millis(50),
            "it tried again"
        );
        assert!(start.elapsed() < Duration::from_secs(30), "it gave up");
    }

    /// Linux grants a buffer request up to `net.core.rmem_max` or `net.core.wmem_max`, and
    /// reports twice what it grants.
    #[cfg(target_os = "linux")]
    #[test]
    fn sockets_ask_for_large_buffers_up_to_the_system_limit() {
        let limit = |name: &str| -> usize {
            std::fs::read_to_string(format!("/proc/sys/net/core/{name}"))
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        };
        let socket = super::bind_socket(addr("127.0.0.1:0")).unwrap();
        let state = quinn::udp::UdpSocketState::new((&socket).into()).unwrap();
        let received = state.recv_buffer_size((&socket).into()).unwrap();

        assert_eq!(
            2 * super::SOCKET_BUFFER_BYTES.min(limit("rmem_max")),
            received
        );
        assert_eq!(
            2 * super::SOCKET_BUFFER_BYTES.min(limit("wmem_max")),
            state.send_buffer_size((&socket).into()).unwrap()
        );
        assert_eq!(
            super::SOCKET_BUFFER_BYTES.min(limit("rmem_max")),
            super::granted_buffer(received)
        );
    }

    /// The warning compares what Linux granted, half of what it reports, with what was asked for:
    /// a 4 MiB `rmem_max` grants 4 MiB and reports 8 MiB, which is still short.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_buffer_capped_below_the_request_is_short() {
        assert!(super::granted_buffer(2 * (4 << 20)) < super::SOCKET_BUFFER_BYTES);
        assert_eq!(
            super::SOCKET_BUFFER_BYTES,
            super::granted_buffer(2 * super::SOCKET_BUFFER_BYTES)
        );
    }

    #[test]
    fn sockets_on_ipv6_take_ipv4_too() {
        let Ok(socket) = super::bind_socket(addr("[::]:0")) else {
            return; // No IPv6 here.
        };
        let socket = socket2::SockRef::from(&socket);

        assert!(!socket.only_v6().unwrap());
    }

    const PROXY: &str = "127.0.0.1:5000";

    /// A version 2 header for a datagram over UDP from `client` to 127.0.0.1:443, with `extra`
    /// bytes of extensions.
    fn header(client: &str, extra: usize) -> Vec<u8> {
        let client = addr(client);
        let mut header = b"\r\n\r\n\0\r\nQUIT\n\x21".to_vec();
        let mut block = Vec::new();
        match client {
            SocketAddr::V4(v4) => {
                header.push(0x12);
                block.extend_from_slice(&v4.ip().octets());
                block.extend_from_slice(&[127, 0, 0, 1]);
            }
            SocketAddr::V6(v6) => {
                header.push(0x22);
                block.extend_from_slice(&v6.ip().octets());
                block.extend_from_slice(&[0; 15]);
                block.push(1);
            }
        }
        block.extend_from_slice(&client.port().to_be_bytes());
        block.extend_from_slice(&443_u16.to_be_bytes());
        // PP2_TYPE_NOOP.
        if extra > 0 {
            block.extend_from_slice(&[0x04, 0]);
            let value = extra.checked_sub(3).unwrap();
            block.push(u8::try_from(value).unwrap());
            block.resize(block.len().checked_add(value).unwrap(), 0);
        }
        header.extend_from_slice(&u16::try_from(block.len()).unwrap().to_be_bytes());
        header.extend_from_slice(&block);
        header
    }

    /// The clients of trusted proxies on loopback, where [`PROXY`] is.
    fn proxied_clients() -> ProxiedClients {
        ProxiedClients::new(vec!["127.0.0.0/8".parse().unwrap()])
    }

    fn datagram(client: &str, payload: &[u8]) -> Vec<u8> {
        let mut datagram = header(client, 0);
        datagram.extend_from_slice(payload);
        datagram
    }

    fn meta(len: usize, stride: usize) -> RecvMeta {
        meta_from(addr(PROXY), len, stride)
    }

    fn meta_from(peer: SocketAddr, len: usize, stride: usize) -> RecvMeta {
        let mut meta = RecvMeta::default();
        meta.addr = peer;
        meta.len = len;
        meta.stride = stride;
        meta
    }

    /// Strips `buf`, received as one buffer of datagrams `stride` bytes apart, and returns the
    /// datagrams that remain.
    fn strip(flows: &mut Flows, mut buf: Vec<u8>, stride: usize, now: Instant) -> Vec<Vec<u8>> {
        let mut meta = meta(buf.len(), stride);
        flows.strip(&mut buf, &mut meta, now);
        buf.truncate(meta.len);
        buf.chunks(meta.stride.max(1)).map(<[u8]>::to_vec).collect()
    }

    #[test]
    fn strips_one_datagram_and_names_its_client() {
        let clients = proxied_clients();
        let mut flows = Flows::default();
        let now = Instant::now();
        let got = strip(&mut flows, datagram("203.0.113.7:4242", b"quic"), 0, now);
        flows.finish(now, &clients);
        assert_eq!(got, [b"quic".to_vec()]);
        assert_eq!(
            clients.client_of(addr(PROXY)),
            Some(addr("203.0.113.7:4242"))
        );
        assert_eq!(clients.client_of(addr("127.0.0.1:5001")), None);

        // IPv4-mapped clients are reported as IPv4, and a client that moves is followed.
        strip(&mut flows, datagram("[::ffff:203.0.113.8]:1", b"q"), 0, now);
        flows.finish(now, &clients);
        assert_eq!(clients.client_of(addr(PROXY)), Some(addr("203.0.113.8:1")));

        // A LOCAL header leaves the proxy's own address.
        let mut local = b"\r\n\r\n\0\r\nQUIT\n\x20\x00\x00\x00".to_vec();
        local.extend_from_slice(b"quic");
        assert_eq!(strip(&mut flows, local, 0, now), [b"quic".to_vec()]);
        flows.finish(now, &clients);
        assert_eq!(clients.client_of(addr(PROXY)), Some(addr(PROXY)));

        // An address that is no trusted proxy is its own client.
        let direct = addr("203.0.113.9:1");
        assert_eq!(clients.client_of(direct), Some(direct));
    }

    /// A connection may turn to a path on its own, before anything arrives there again.
    #[test]
    fn a_connection_keeps_its_client_until_the_next_one_is_known() {
        let clients = Arc::new(proxied_clients());
        let mut flows = Flows::default();
        let now = Instant::now();
        strip(&mut flows, datagram("203.0.113.7:4242", b"quic"), 0, now);
        flows.finish(now, &clients);
        let peer = ProxiedPeer::at(Arc::clone(&clients), addr(PROXY));
        let first = addr("203.0.113.7:4242");
        assert_eq!(peer.client_at(addr(PROXY)), first);

        let other = addr("127.0.0.1:5001");
        assert_eq!(peer.client_at(other), first);
        let mut buf = datagram("198.51.100.7:1", b"quic");
        let mut meta = meta_from(other, buf.len(), 0);
        flows.strip(&mut buf, &mut meta, now);
        flows.finish(now, &clients);
        assert_eq!(peer.client_at(other), addr("198.51.100.7:1"));

        // One that no longer comes through a proxy is known at once.
        let direct = addr("203.0.113.9:1");
        assert_eq!(peer.client_at(direct), direct);
    }

    #[test]
    fn drops_datagrams_without_a_header() {
        let mut flows = Flows::default();
        let now = Instant::now();
        assert_eq!(
            strip(&mut flows, vec![0xc0, 0, 0, 0, 1], 0, now),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(flows.dropped, 1);
        // A header alone, as a health check may send, leaves nothing but is not an error.
        assert_eq!(
            strip(&mut flows, header("203.0.113.7:1", 0), 0, now),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(flows.dropped, 1);
        flows.finish(now, &proxied_clients());
        assert_eq!(flows.dropped, 0, "the drop was reported");
    }

    #[test]
    fn strips_every_datagram_of_a_gro_buffer() {
        let mut flows = Flows::default();
        let now = Instant::now();
        let client = "203.0.113.7:4242";
        // Three full datagrams and a shorter last one, with a bad one in the middle.
        let mut buf = Vec::new();
        buf.extend(datagram(client, &[1; 100]));
        buf.extend(datagram(client, &[2; 100]));
        buf.extend([0xc0; 128]);
        buf.extend(datagram(client, &[3; 100]));
        buf.extend(datagram(client, &[4; 40]));
        let got = strip(&mut flows, buf, 128, now);
        assert_eq!(got, [vec![1; 100], vec![2; 100], vec![3; 100], vec![4; 40]]);
        assert_eq!(flows.dropped, 1);
    }

    #[test]
    fn drops_gro_datagrams_that_break_the_stride() {
        let mut flows = Flows::default();
        let now = Instant::now();
        let client = "203.0.113.7:4242";
        // The second header is longer, so its payload is shorter than the first's, but it is not
        // the last datagram.
        let mut buf = datagram(client, &[1; 100]);
        let mut longer = header(client, 8);
        longer.extend_from_slice(&[2; 92]);
        buf.extend(longer);
        buf.extend(datagram(client, &[3; 100]));
        let got = strip(&mut flows, buf, 128, now);
        assert_eq!(got, [vec![1; 100], vec![3; 100]]);
        assert_eq!(flows.dropped, 1);

        // A shorter payload is fine for the last datagram.
        let mut buf = datagram(client, &[1; 100]);
        let mut longer = header(client, 8);
        longer.extend_from_slice(&[2; 92]);
        buf.extend(longer);
        assert_eq!(
            strip(&mut flows, buf, 128, now),
            [vec![1; 100], vec![2; 92]]
        );

        // Headers of different lengths in the first datagram set the stride.
        let mut buf = header(client, 8);
        buf.extend_from_slice(&[1; 92]);
        buf.extend(datagram(client, &[2; 100]));
        let got = strip(&mut flows, buf, 128, now);
        assert_eq!(got, [vec![1; 92]]);
    }

    #[test]
    fn forgets_quiet_addresses() {
        let clients = proxied_clients();
        let mut flows = Flows::default();
        let start = Instant::now();
        let quiet = addr("127.0.0.1:5000");
        let busy = addr("127.0.0.1:5001");
        let send = |flows: &mut Flows, peer, client, at| {
            let mut buf = datagram(client, b"q");
            let mut meta = meta_from(peer, buf.len(), buf.len());
            flows.strip(&mut buf, &mut meta, at);
            flows.finish(at, &clients);
        };
        send(&mut flows, quiet, "203.0.113.1:1", start);
        send(&mut flows, busy, "203.0.113.2:2", start);
        let mut elapsed = SWEEP_INTERVAL;
        while elapsed <= FLOW_TIMEOUT + 2 * SWEEP_INTERVAL {
            send(&mut flows, busy, "203.0.113.2:2", start + elapsed);
            elapsed += SWEEP_INTERVAL;
        }
        assert_eq!(clients.client_of(quiet), None);
        assert_eq!(clients.client_of(busy), Some(addr("203.0.113.2:2")));
        assert_eq!(flows.by_peer.len(), 1);
    }

    #[test]
    fn retry_policy_lets_its_rate_through() {
        let start = Instant::now();
        let mut policy = RetryPolicy::new(
            AddressValidation::AboveRate(std::num::NonZeroU32::new(2).unwrap()),
            start,
        );
        let burst: Vec<bool> = (0..3).map(|_| policy.should_retry(start)).collect();
        assert_eq!(burst, [false, false, true]);
        let half = start + std::time::Duration::from_millis(500);
        assert!(!policy.should_retry(half));
        assert!(policy.should_retry(half));
        // Quiet time refills up to a second's worth, not more.
        let later = half + std::time::Duration::from_secs(3600);
        let burst: Vec<bool> = (0..3).map(|_| policy.should_retry(later)).collect();
        assert_eq!(burst, [false, false, true]);

        assert!(!RetryPolicy::new(AddressValidation::Off, start).should_retry(start));
        assert!(RetryPolicy::new(AddressValidation::Always, start).should_retry(start));
    }

    #[test]
    fn bounds_the_addresses() {
        let mut flows = Flows::default();
        let now = Instant::now();
        for port in 0..MAX_FLOWS {
            let [a, b, c, d] = u32::try_from(port).unwrap().to_be_bytes();
            let peer = SocketAddr::from(([127, b, c, d], u16::from(a)));
            flows.by_peer.insert(
                peer,
                super::Flow {
                    client: peer,
                    seen: now,
                },
            );
        }
        assert_eq!(
            strip(&mut flows, datagram("203.0.113.7:1", b"q"), 0, now),
            Vec::<Vec<u8>>::new()
        );
        assert_eq!(flows.dropped, 1);
    }
}

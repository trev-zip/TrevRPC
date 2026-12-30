//! Where a channel's connections go: one address through the caller's endpoint, or a host name
//! resolved before every dial, whose addresses are tried Happy Eyeballs style (RFC 8305).

use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt as _, StreamExt as _};

use crate::networks::{Network, NetworkSocket, NetworkSockets};
use crate::sync::MutexExt as _;
use crate::{Error, Result, Status};

/// How long an attempt to connect to one address has before the next address is tried alongside
/// it, the Connection Attempt Delay RFC 8305 recommends.
pub const CONNECTION_ATTEMPT_DELAY: Duration = Duration::from_millis(250);

/// An endpoint that a channel dials from.
#[derive(Clone)]
pub struct DialEndpoint {
    pub(crate) quinn: quinn::Endpoint,
    /// Its sockets on the networks of backup paths, or `None` for one that takes none: without
    /// multipath, and for the caller's own endpoint, whose socket is not the channel's to choose.
    networks: Option<NetworkSockets>,
}

impl DialEndpoint {
    /// The caller's own endpoint.
    pub const fn callers(quinn: quinn::Endpoint) -> Self {
        Self {
            quinn,
            networks: None,
        }
    }

    /// Binds one on `addr`, which takes backup networks with `multipath`.
    fn bind(addr: SocketAddr, multipath: bool) -> io::Result<Self> {
        if !multipath {
            return crate::udp::client_endpoint(addr).map(Self::callers);
        }
        let networks = NetworkSockets::default();
        let runtime = runtime()?;
        let socket = runtime.wrap_udp_socket(crate::udp::bind_socket(addr)?)?;
        let quinn = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            None,
            networks.wrap(socket),
            runtime,
        )?;
        Ok(Self {
            quinn,
            networks: Some(networks),
        })
    }

    /// Whether it takes backup networks.
    pub const fn takes_networks(&self) -> bool {
        self.networks.is_some()
    }

    /// Replaces its own socket, and keeps those of the networks.
    pub fn rebind(&self, socket: UdpSocket) -> io::Result<()> {
        match &self.networks {
            None => self.quinn.rebind(socket),
            Some(networks) => {
                let socket = runtime()?.wrap_udp_socket(socket)?;
                self.quinn.rebind_abstract(networks.wrap(socket))
            }
        }
    }

    /// Opens its socket on `network`, which lasts for as long as somebody holds it.
    pub fn open(&self, network: &Network) -> io::Result<Arc<NetworkSocket>> {
        let Some(networks) = &self.networks else {
            return Err(io::ErrorKind::Unsupported.into());
        };
        networks.open(network, self.quinn.local_addr()?.is_ipv6())
    }
}

fn runtime() -> io::Result<Arc<dyn quinn::Runtime>> {
    quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))
}

/// Where a channel's connections go.
#[derive(Clone)]
pub enum Target {
    /// One address, through the caller's endpoint.
    Addr {
        endpoint: DialEndpoint,
        addr: SocketAddr,
    },
    /// A host name, resolved before every dial.
    Host(Arc<HostTarget>),
}

/// A host name and port, with an endpoint for each address family, bound when an address of that
/// family is first dialed.
pub struct HostTarget {
    host: String,
    port: u16,
    quic: quinn::ClientConfig,
    multipath: bool,
    v4: Mutex<Option<DialEndpoint>>,
    v6: Mutex<Option<DialEndpoint>>,
}

impl HostTarget {
    /// `quic` is every endpoint's client configuration, which has multipath on or not as `multipath`
    /// says.
    pub fn new(host: String, port: u16, quic: quinn::ClientConfig, multipath: bool) -> Self {
        Self {
            host,
            port,
            quic,
            multipath,
            v4: Mutex::new(None),
            v6: Mutex::new(None),
        }
    }

    /// The endpoint for `addr`'s address family. Binding fails where the family is unavailable,
    /// such as IPv6 in some sandboxes; it is tried again on the next dial.
    ///
    /// An endpoint stops for good when its socket fails, as iOS makes the sockets of an app it
    /// suspended do, and another one takes its place.
    fn endpoint(&self, addr: SocketAddr) -> Result<DialEndpoint> {
        let (slot, local) = if addr.is_ipv4() {
            (&self.v4, SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
        } else {
            (&self.v6, SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)))
        };
        let mut slot = slot.lock_unpoisoned();
        if let Some(endpoint) = &*slot
            && !has_stopped(&endpoint.quinn)
        {
            return Ok(endpoint.clone());
        }
        let endpoint = DialEndpoint::bind(local, self.multipath).map_err(Error::transport)?;
        endpoint.quinn.set_default_client_config(self.quic.clone());
        *slot = Some(endpoint.clone());
        drop(slot);
        Ok(endpoint)
    }
}

/// Whether the driver of `endpoint`, one that accepts no connections, is gone: only then does an
/// accept on it end.
fn has_stopped(endpoint: &quinn::Endpoint) -> bool {
    endpoint.accept().now_or_never().is_some()
}

impl Target {
    /// The addresses to dial, in the order to try them.
    pub async fn resolve(&self) -> Result<Vec<SocketAddr>> {
        match self {
            Self::Addr { addr, .. } => Ok(vec![*addr]),
            Self::Host(host) => resolve_host(&host.host, host.port).await,
        }
    }

    /// Waits until no endpoint of the target has a connection.
    pub async fn wait_idle(&self) {
        match self {
            Self::Addr { endpoint, .. } => endpoint.quinn.wait_idle().await,
            Self::Host(host) => {
                let endpoints = [&host.v4, &host.v6]
                    .into_iter()
                    .filter_map(|slot| slot.lock_unpoisoned().clone())
                    .collect::<Vec<_>>();
                futures_util::future::join_all(
                    endpoints.iter().map(|endpoint| endpoint.quinn.wait_idle()),
                )
                .await;
            }
        }
    }

    /// The endpoint that dials `addr`.
    pub fn endpoint(&self, addr: SocketAddr) -> Result<DialEndpoint> {
        match self {
            Self::Addr { endpoint, .. } => Ok(endpoint.clone()),
            Self::Host(host) => host.endpoint(addr),
        }
    }
}

/// The address of a channel's most recent connection, and the endpoint of its most recent QUIC
/// connection.
#[derive(Clone)]
pub struct Route {
    pub(crate) addr: SocketAddr,
    pub(crate) endpoint: Option<DialEndpoint>,
}

/// The addresses of a host name, in the order to try them.
pub async fn resolve_host(host: &str, port: u16) -> Result<Vec<SocketAddr>> {
    let addrs = tokio::net::lookup_host((host, port))
        .await
        .map_err(|error| {
            Error::from(Status::unavailable(format!(
                "cannot resolve {host}: {error}"
            )))
        })?;
    let addrs = interleave(addrs);
    if addrs.is_empty() {
        return Err(Error::from(Status::unavailable(format!(
            "{host} has no addresses"
        ))));
    }
    Ok(addrs)
}

/// Orders resolved addresses for Happy Eyeballs: without duplicates, alternating between address
/// families, starting with the family of the resolver's first, most preferred address.
pub fn interleave(addrs: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut first = Vec::new();
    let mut second = Vec::new();
    let mut first_is_ipv4 = None;
    for addr in addrs {
        if first.contains(&addr) || second.contains(&addr) {
            continue;
        }
        if *first_is_ipv4.get_or_insert_with(|| addr.is_ipv4()) == addr.is_ipv4() {
            first.push(addr);
        } else {
            second.push(addr);
        }
    }
    let mut ordered = Vec::with_capacity(first.len().saturating_add(second.len()));
    let mut second = second.into_iter();
    for addr in first {
        ordered.push(addr);
        ordered.extend(second.next());
    }
    ordered.extend(second);
    ordered
}

/// Connects to the first of `addrs` to answer. Attempts start [`CONNECTION_ATTEMPT_DELAY`] apart,
/// or as soon as the one before fails; the first to connect wins, and the others are dropped.
/// When every attempt fails, a single address's error is returned as it is.
pub async fn happy_eyeballs<T, F, Fut>(
    addrs: &[SocketAddr],
    mut connect: F,
) -> Result<(SocketAddr, T)>
where
    F: FnMut(SocketAddr) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut pending = addrs.iter().copied().peekable();
    let mut attempts = FuturesUnordered::new();
    let mut failures = Vec::new();
    let mut start = |attempts: &mut FuturesUnordered<_>, addr: SocketAddr| {
        let attempt = connect(addr);
        attempts.push(async move { (addr, attempt.await) });
    };
    if let Some(addr) = pending.next() {
        start(&mut attempts, addr);
    }
    let mut more = pending.peek().is_some();
    while !attempts.is_empty() {
        tokio::select! {
            Some((addr, result)) = attempts.next() => match result {
                Ok(connection) => return Ok((addr, connection)),
                Err(error) => {
                    failures.push((addr, error));
                    if let Some(addr) = pending.next() {
                        start(&mut attempts, addr);
                    }
                }
            },
            () = tokio::time::sleep(CONNECTION_ATTEMPT_DELAY), if more => {
                if let Some(addr) = pending.next() {
                    start(&mut attempts, addr);
                }
            }
        }
        more = pending.peek().is_some();
    }
    Err(every_attempt_failed(failures))
}

fn every_attempt_failed(mut failures: Vec<(SocketAddr, Error)>) -> Error {
    if failures.len() == 1
        && let Some((_, error)) = failures.pop()
    {
        return error;
    }
    if failures.is_empty() {
        return Error::from(Status::unavailable("no address to connect to"));
    }
    let failures = failures
        .iter()
        .map(|(addr, error)| format!("{addr}: {error}"))
        .collect::<Vec<_>>()
        .join("; ");
    Error::from(Status::unavailable(format!(
        "transport unavailable: {failures}"
    )))
}

#[cfg(test)]
mod tests {
    use super::{CONNECTION_ATTEMPT_DELAY, HostTarget, happy_eyeballs, interleave};
    use crate::{Error, Status};
    use std::io::{ErrorKind, IoSliceMut};
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::time::Instant;

    fn addr(text: &str) -> SocketAddr {
        text.parse()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    /// An endpoint whose driver ended, as one whose socket failed does, is replaced by the next
    /// dial, and a running one is kept.
    #[test]
    fn a_stopped_endpoint_is_replaced() {
        let tls = crate::crypto::client_config_builder()
            .with_root_certificates(quinn::rustls::RootCertStore::empty())
            .with_no_client_auth();
        let quic = crate::client::ChannelConfig::new()
            .quic_config(tls)
            .unwrap();
        let target = HostTarget::new("localhost".to_owned(), 1, quic, false);
        let dialed = addr("127.0.0.1:1");
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };

        // The driver ends with the runtime it runs on.
        let stopped = runtime().block_on(async { target.endpoint(dialed).unwrap().quinn });
        let connect = |endpoint: &quinn::Endpoint| endpoint.connect(dialed, "localhost").map(drop);
        assert_eq!(
            connect(&stopped),
            Err(quinn::ConnectError::EndpointStopping)
        );

        runtime().block_on(async {
            let replaced = target.endpoint(dialed).unwrap().quinn;
            assert_eq!(connect(&replaced), Ok(()));
            let kept = target.endpoint(dialed).unwrap().quinn;
            assert_eq!(kept.local_addr().unwrap(), replaced.local_addr().unwrap());
        });
    }

    /// A socket that fails, as those of an app that iOS suspended do.
    #[derive(Debug)]
    struct FailedSocket;

    impl quinn::UdpSender for FailedSocket {
        fn poll_send(
            self: Pin<&mut Self>,
            _transmit: &quinn::udp::Transmit<'_>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Err(ErrorKind::NotConnected.into()))
        }
    }

    impl quinn::AsyncUdpSocket for FailedSocket {
        fn create_sender(&self) -> Pin<Box<dyn quinn::UdpSender>> {
            Box::pin(Self)
        }

        fn poll_recv(
            &mut self,
            _cx: &mut Context<'_>,
            _bufs: &mut [IoSliceMut<'_>],
            _meta: &mut [quinn::udp::RecvMeta],
        ) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Err(ErrorKind::NotConnected.into()))
        }

        fn local_addr(&self) -> std::io::Result<SocketAddr> {
            Ok(addr("127.0.0.1:1"))
        }
    }

    #[tokio::test]
    async fn an_endpoint_whose_socket_fails_stops() {
        let endpoint = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            None,
            Box::new(FailedSocket),
            Arc::new(quinn::TokioRuntime),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(30), async {
            while !super::has_stopped(&endpoint) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the endpoint goes on without its socket");
    }

    #[test]
    fn interleave_alternates_families_from_the_first() {
        let addrs = [
            "[::1]:1",
            "[::2]:1",
            "[::1]:1",
            "10.0.0.1:1",
            "10.0.0.2:1",
            "10.0.0.3:1",
        ]
        .map(addr);
        let ordered = [
            "[::1]:1",
            "10.0.0.1:1",
            "[::2]:1",
            "10.0.0.2:1",
            "10.0.0.3:1",
        ]
        .map(addr);
        assert_eq!(interleave(addrs), ordered);

        let addrs = ["10.0.0.1:1", "[::1]:1", "[::2]:1", "[::3]:1"].map(addr);
        let ordered = ["10.0.0.1:1", "[::1]:1", "[::2]:1", "[::3]:1"].map(addr);
        assert_eq!(interleave(addrs), ordered);
    }

    /// Records when each address was attempted, relative to the start, and answers after its
    /// delay, connecting when it has no error.
    async fn race(
        plan: &[(&str, Duration, bool)],
    ) -> (crate::Result<(SocketAddr, ())>, Vec<(SocketAddr, Duration)>) {
        let started = Instant::now();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let addrs = plan.iter().map(|(text, ..)| addr(text)).collect::<Vec<_>>();
        let plan = plan
            .iter()
            .map(|&(text, delay, connects)| (addr(text), (delay, connects)))
            .collect::<std::collections::HashMap<_, _>>();
        let result = happy_eyeballs(&addrs, |addr| {
            attempts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((addr, started.elapsed()));
            let (delay, connects) = plan.get(&addr).copied().unwrap_or_default();
            async move {
                tokio::time::sleep(delay).await;
                if connects {
                    Ok(())
                } else {
                    Err(Error::from(Status::unavailable(format!("{addr} refused"))))
                }
            }
        })
        .await;
        let attempts = std::mem::take(
            &mut *attempts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        (result, attempts)
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_attempt_starts_the_next_at_once() {
        let ms = Duration::from_millis;
        let (result, attempts) =
            race(&[("[::1]:1", ms(10), false), ("10.0.0.1:1", ms(10), true)]).await;
        assert_eq!(result.ok().map(|(addr, ())| addr), Some(addr("10.0.0.1:1")));
        assert_eq!(
            attempts,
            [(addr("[::1]:1"), ms(0)), (addr("10.0.0.1:1"), ms(10))]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_attempt_is_joined_after_the_delay_and_loses() {
        let ms = Duration::from_millis;
        let (result, attempts) = race(&[
            ("[::1]:1", ms(10_000), true),
            ("10.0.0.1:1", ms(10), true),
            ("10.0.0.2:1", ms(10), true),
        ])
        .await;
        assert_eq!(result.ok().map(|(addr, ())| addr), Some(addr("10.0.0.1:1")));
        assert_eq!(
            attempts,
            [
                (addr("[::1]:1"), ms(0)),
                (addr("10.0.0.1:1"), CONNECTION_ATTEMPT_DELAY)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn every_failure_is_reported() {
        let ms = Duration::from_millis;
        let (result, _) = race(&[("10.0.0.1:1", ms(1), false)]).await;
        let message = result
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(message.contains("10.0.0.1:1 refused"), "{message}");
        assert!(!message.contains("transport unavailable"), "{message}");

        let (result, _) = race(&[("10.0.0.1:1", ms(1), false), ("[::1]:1", ms(1), false)]).await;
        let message = result
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(message.contains("10.0.0.1:1 refused"), "{message}");
        assert!(message.contains("[::1]:1 refused"), "{message}");
    }
}

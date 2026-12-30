//! One QUIC endpoint over several networks: a socket that sends and receives through one more socket
//! for each network that a backup path needs.
//!
//! The source address of a packet does not decide which network it takes everywhere: Android routes
//! by the network that a socket belongs to, and Linux by the destination unless a rule says otherwise.
//! So a path over another network gets a socket of its own there. Quinn tells paths apart by their
//! local address, which is a label here: every [`Network`] has one, from a range that no interface
//! has addresses of.

use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, UdpSender};
use tokio::time::Sleep;

use crate::sync::MutexExt as _;

/// The start of `100::/64`, which RFC 6666 sets aside for discarding packets.
const LABELS: [u16; 4] = [0x100, 0, 0, 0];

type Attach = dyn Fn(&UdpSocket) -> io::Result<()> + Send + Sync;

/// A network that a channel can keep a backup path over; see
/// [`Channel::set_backup_networks`](crate::client::Channel::set_backup_networks).
///
/// Clones are the same network, and two that were made apart never are.
#[derive(Clone)]
pub struct Network {
    label: IpAddr,
    attach: Arc<Attach>,
}

impl Network {
    /// A network that `attach` makes a UDP socket use, which is bound to the unspecified address and
    /// a port. It is called for each socket the channel opens, and again when it failed.
    #[must_use]
    pub fn new(attach: impl Fn(&UdpSocket) -> io::Result<()> + Send + Sync + 'static) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let [a, b, c, d] = LABELS;
        let prefix = Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0).to_bits();
        let label = prefix | u128::from(NEXT.fetch_add(1, Ordering::Relaxed));
        Self {
            label: IpAddr::V6(Ipv6Addr::from_bits(label)),
            attach: Arc::new(attach),
        }
    }

    /// The network of the interface `name`, such as `wlan0`. The system needs a route to the server
    /// through it, as the default route that network managers give each interface.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[must_use]
    pub fn interface(name: impl Into<String>) -> Self {
        let name = name.into();
        Self::new(move |socket| socket2::SockRef::from(socket).bind_device(Some(name.as_bytes())))
    }

    /// What Quinn knows it by.
    pub(crate) const fn label(&self) -> IpAddr {
        self.label
    }
}

impl PartialEq for Network {
    fn eq(&self, other: &Self) -> bool {
        self.label == other.label
    }
}

impl Eq for Network {}

impl fmt::Debug for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Network").field(&self.label).finish()
    }
}

fn is_label(ip: IpAddr) -> bool {
    matches!(ip, IpAddr::V6(ip) if ip.segments().starts_with(&LABELS))
}

/// The sockets of one endpoint on further networks, which its [`NetworkedSocket`] uses.
#[derive(Clone, Default)]
pub struct NetworkSockets(Arc<Mutex<Shared>>);

#[derive(Default)]
struct Shared {
    /// Those that somebody holds.
    sockets: Vec<(IpAddr, Weak<NetworkSocket>)>,
    /// The endpoint's task, which has to look at a socket that was added.
    receiver: Option<Waker>,
}

/// An endpoint's socket on a network, which closes once nobody holds it.
pub struct NetworkSocket(Mutex<Box<dyn AsyncUdpSocket>>);

impl NetworkSockets {
    /// Opens a socket on `network`, or returns the one there is. `ipv6` is the family of the
    /// endpoint's own socket. Has to run in the endpoint's runtime.
    ///
    /// # Errors
    ///
    /// When the socket cannot be bound or attached to the network, as when that is gone.
    pub fn open(&self, network: &Network, ipv6: bool) -> io::Result<Arc<NetworkSocket>> {
        let label = network.label();
        if let Some(socket) = self.get(label) {
            return Ok(socket);
        }
        let any: IpAddr = if ipv6 {
            Ipv6Addr::UNSPECIFIED.into()
        } else {
            Ipv4Addr::UNSPECIFIED.into()
        };
        // Without the lock, which the endpoint and its connections take: attaching asks the system, or
        // whatever the caller wants.
        let socket = crate::udp::bind_socket(SocketAddr::new(any, 0))?;
        (network.attach)(&socket)?;
        let runtime =
            quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))?;
        Ok(self.insert(label, runtime.wrap_udp_socket(socket)?))
    }

    /// Adds `socket`, unless another connection added one for the same network meanwhile, which it
    /// returns then.
    fn insert(&self, label: IpAddr, socket: Box<dyn AsyncUdpSocket>) -> Arc<NetworkSocket> {
        let mut shared = self.0.lock_unpoisoned();
        shared
            .sockets
            .retain(|(_, socket)| socket.strong_count() > 0);
        let open = shared.sockets.iter().find(|(other, _)| *other == label);
        if let Some(socket) = open.and_then(|(_, socket)| socket.upgrade()) {
            return socket;
        }
        let socket = Arc::new(NetworkSocket(Mutex::new(socket)));
        shared.sockets.push((label, Arc::downgrade(&socket)));
        let receiver = shared.receiver.take();
        drop(shared);
        if let Some(receiver) = receiver {
            receiver.wake();
        }
        socket
    }

    fn get(&self, label: IpAddr) -> Option<Arc<NetworkSocket>> {
        self.0
            .lock_unpoisoned()
            .sockets
            .iter()
            .find(|(other, _)| *other == label)
            .and_then(|(_, socket)| socket.upgrade())
    }

    /// Wraps `main`, the endpoint's own socket, to use these too.
    pub fn wrap(&self, main: Box<dyn AsyncUdpSocket>) -> Box<dyn AsyncUdpSocket> {
        Box::new(NetworkedSocket {
            main,
            networks: self.clone(),
            next: 0,
            retry: None,
        })
    }
}

impl fmt::Debug for NetworkSockets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shared = self.0.lock_unpoisoned();
        f.debug_list()
            .entries(shared.sockets.iter().map(|(label, _)| label))
            .finish()
    }
}

/// An endpoint's own socket, with those of its [`NetworkSockets`].
#[derive(Debug)]
struct NetworkedSocket {
    main: Box<dyn AsyncUdpSocket>,
    networks: NetworkSockets,
    /// Which socket to receive from first: 0 is the endpoint's own, and the others follow. Quinn
    /// receives for as long as there is something, so a busy one would keep the others from it.
    next: usize,
    /// When to look again at a socket that kept failing, as nothing else tells.
    retry: Option<Pin<Box<Sleep>>>,
}

/// How often a socket may fail in a row before it is left alone for [`RECEIVE_RETRY`]. An error is
/// mostly reported once, and what arrived is behind it.
const RECEIVE_ATTEMPTS: usize = 4;
const RECEIVE_RETRY: Duration = Duration::from_millis(100);

impl NetworkedSocket {
    /// Receives from the sockets on further networks, but the first `skip`.
    fn poll_networks(
        &mut self,
        skip: usize,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<usize> {
        let mut shared = self.networks.0.lock_unpoisoned();
        let mut failing = false;
        for (index, (label, socket)) in shared.sockets.iter().enumerate().skip(skip) {
            let Some(socket) = socket.upgrade() else {
                continue;
            };
            let mut socket = socket.0.lock_unpoisoned();
            let mut attempts = 0_usize;
            loop {
                match socket.poll_recv(cx, bufs, meta) {
                    Poll::Ready(Ok(received)) => {
                        for meta in meta.iter_mut().take(received) {
                            meta.dst_ip = Some(*label);
                        }
                        // The one after it, where the endpoint's own is 0.
                        self.next = index.saturating_add(2);
                        return Poll::Ready(received);
                    }
                    Poll::Pending => break,
                    // An error here would end the endpoint. It leaves the socket ready, without
                    // having registered to be woken, so it has to be asked again.
                    Poll::Ready(Err(error)) => {
                        tracing::debug!(%label, %error, "cannot receive on a backup network");
                        attempts = attempts.saturating_add(1);
                        if attempts == RECEIVE_ATTEMPTS {
                            failing = true;
                            break;
                        }
                    }
                }
            }
        }
        shared.receiver = Some(cx.waker().clone());
        drop(shared);
        if failing && self.retry.is_none() {
            self.retry = Some(Box::pin(tokio::time::sleep(RECEIVE_RETRY)));
        }
        Poll::Pending
    }
}

impl AsyncUdpSocket for NetworkedSocket {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(NetworkedSender {
            main: self.main.create_sender(),
            networks: self.networks.clone(),
            others: Vec::new(),
        })
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        if let Some(retry) = &mut self.retry
            && retry.as_mut().poll(cx).is_ready()
        {
            self.retry = None;
        }
        // Those from the next one on, the endpoint's own, and then the others.
        let first = self.next;
        if let Some(skip) = first.checked_sub(1)
            && let Poll::Ready(received) = self.poll_networks(skip, cx, bufs, meta)
        {
            return Poll::Ready(Ok(received));
        }
        if let Poll::Ready(received) = self.main.poll_recv(cx, bufs, meta) {
            self.next = 1;
            return Poll::Ready(received);
        }
        self.next = 0;
        let received = self.poll_networks(0, cx, bufs, meta).map(Ok);
        // Registers for the time to look again, if that was set just now.
        if received.is_pending()
            && let Some(retry) = &mut self.retry
            && retry.as_mut().poll(cx).is_ready()
        {
            self.retry = None;
            cx.waker().wake_by_ref();
        }
        received
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.main.local_addr()
    }

    // Quinn asks for these once, when there are no others yet, which are of the same kind.

    fn max_receive_segments(&self) -> usize {
        self.main.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.main.may_fragment()
    }
}

/// A sender of a [`NetworkedSocket`].
#[derive(Debug)]
struct NetworkedSender {
    main: Pin<Box<dyn UdpSender>>,
    networks: NetworkSockets,
    /// Of the networks that this one sent on.
    others: Vec<NetworkSender>,
}

struct NetworkSender {
    label: IpAddr,
    /// The socket is closed once nobody holds it: a sender alone does not count.
    socket: Weak<NetworkSocket>,
    sender: Pin<Box<dyn UdpSender>>,
}

impl fmt::Debug for NetworkSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.label.fmt(f)
    }
}

impl NetworkedSender {
    /// The sender for the network of `label`, or `None` if its socket is gone.
    fn other(&mut self, label: IpAddr) -> Option<&mut NetworkSender> {
        self.others.retain(|other| other.socket.strong_count() > 0);
        if !self.others.iter().any(|other| other.label == label) {
            let socket = self.networks.get(label)?;
            let sender = socket.0.lock_unpoisoned().create_sender();
            self.others.push(NetworkSender {
                label,
                socket: Arc::downgrade(&socket),
                sender,
            });
        }
        self.others.iter_mut().find(|other| other.label == label)
    }
}

impl UdpSender for NetworkedSender {
    fn poll_send(
        mut self: Pin<&mut Self>,
        transmit: &Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(label) = transmit.src_ip.filter(|ip| is_label(*ip)) else {
            return self.main.as_mut().poll_send(transmit, cx);
        };
        let Some(other) = self.other(label) else {
            // As if the network had lost it, which the path's end is already on the way for.
            return Poll::Ready(Ok(()));
        };
        let transmit = Transmit {
            src_ip: None,
            ..transmit.clone()
        };
        match other.sender.as_mut().poll_send(&transmit, cx) {
            Poll::Ready(Err(error)) => {
                // An error would end the connection, which has other paths.
                tracing::debug!(%label, %error, "cannot send on a backup network");
                Poll::Ready(Ok(()))
            }
            sent => sent,
        }
    }

    fn max_transmit_segments(&self) -> usize {
        let others = self.others.iter();
        others
            .map(|other| other.sender.max_transmit_segments())
            .fold(self.main.max_transmit_segments(), usize::min)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::poll_fn;
    use std::io::{self, IoSliceMut};
    use std::net::{IpAddr, SocketAddr};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    use quinn::udp::RecvMeta;

    use super::{Network, NetworkSockets, RECEIVE_RETRY, is_label};

    #[test]
    fn networks_have_labels_of_their_own() {
        let (one, other) = (Network::new(|_| Ok(())), Network::new(|_| Ok(())));
        assert_eq!(one, one.clone());
        assert_ne!(one, other);
        assert!(is_label(one.label()) && is_label(other.label()));
        for ip in ["::1", "2001:db8::1", "192.0.2.1", "fe80::1"] {
            assert!(!is_label(ip.parse::<IpAddr>().unwrap()), "{ip}");
        }
    }

    /// What a fake socket has to receive, in order: datagrams, by how many come at once, and errors.
    /// The last goes on for ever if `endless`.
    #[derive(Debug)]
    struct Script {
        steps: VecDeque<Result<usize, io::ErrorKind>>,
        endless: bool,
        polls: Arc<AtomicUsize>,
    }

    impl Script {
        fn new(steps: impl IntoIterator<Item = Result<usize, io::ErrorKind>>) -> Self {
            Self {
                steps: steps.into_iter().collect(),
                endless: false,
                polls: Arc::default(),
            }
        }

        fn endless(step: Result<usize, io::ErrorKind>) -> Self {
            Self {
                endless: true,
                ..Self::new([step])
            }
        }
    }

    impl quinn::AsyncUdpSocket for Script {
        fn create_sender(&self) -> Pin<Box<dyn quinn::UdpSender>> {
            quinn::Runtime::wrap_udp_socket(
                &quinn::TokioRuntime,
                std::net::UdpSocket::bind("127.0.0.1:0").unwrap(),
            )
            .unwrap()
            .create_sender()
        }

        fn poll_recv(
            &mut self,
            _cx: &mut Context<'_>,
            _bufs: &mut [IoSliceMut<'_>],
            _meta: &mut [RecvMeta],
        ) -> Poll<io::Result<usize>> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            let step = if self.endless {
                self.steps.front().copied()
            } else {
                self.steps.pop_front()
            };
            step.map_or(Poll::Pending, |step| Poll::Ready(step.map_err(Into::into)))
        }

        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok(SocketAddr::from(([127, 0, 0, 1], 1)))
        }
    }

    /// What `socket` receives next: how many datagrams, or `None` for nothing yet.
    async fn receive(socket: &mut Box<dyn quinn::AsyncUdpSocket>) -> Option<usize> {
        poll_fn(|cx| {
            let received = socket.poll_recv(cx, &mut [], &mut []);
            Poll::Ready(match received {
                Poll::Ready(received) => Some(received.unwrap()),
                Poll::Pending => None,
            })
        })
        .await
    }

    #[tokio::test]
    async fn a_busy_socket_leaves_the_others_their_turn() {
        let sockets = NetworkSockets::default();
        let mut socket = sockets.wrap(Box::new(Script::endless(Ok(1))));
        assert_eq!(receive(&mut socket).await, Some(1), "it works alone");
        let labels = [(); 2].map(|()| Network::new(|_| Ok(())).label());
        let _one = sockets.insert(labels[0], Box::new(Script::endless(Ok(2))));
        let _other = sockets.insert(labels[1], Box::new(Script::endless(Ok(3))));
        let mut received = Vec::new();
        for _ in 0..6 {
            received.push(receive(&mut socket).await);
        }
        assert_eq!(received, [2, 3, 1, 2, 3, 1].map(Some));
    }

    #[tokio::test(start_paused = true)]
    async fn a_socket_that_fails_is_asked_again() {
        let sockets = NetworkSockets::default();
        let mut socket = sockets.wrap(Box::new(Script::new([])));
        let down = Err(io::ErrorKind::NetworkDown);

        // What arrived is behind the error.
        let label = Network::new(|_| Ok(())).label();
        let held = sockets.insert(label, Box::new(Script::new([down, Ok(1)])));
        assert_eq!(receive(&mut socket).await, Some(1));
        drop(held);

        // One that goes on failing is left alone for a while, and costs no more than that.
        let failing = Script::endless(down);
        let polls = Arc::clone(&failing.polls);
        let _held = sockets.insert(label, Box::new(failing));
        let waiting = poll_fn(|cx| socket.poll_recv(cx, &mut [], &mut []).map(drop));
        let ended = tokio::time::timeout(10 * RECEIVE_RETRY, waiting).await;
        assert!(ended.is_err(), "there is nothing to receive");
        let polls = polls.load(Ordering::Relaxed);
        assert!((20..=120).contains(&polls), "asked {polls} times");
    }

    /// Attaching may take long, or use the channel, whose connections send and receive meanwhile.
    #[tokio::test]
    async fn sockets_work_while_a_network_is_attached() {
        let sockets = NetworkSockets::default();
        let within = sockets.clone();
        let network = Network::new(move |_| {
            assert!(within.0.try_lock().is_ok(), "the sockets are locked");
            Ok(())
        });
        assert!(sockets.open(&network, false).is_ok());
    }

    #[tokio::test]
    async fn a_network_has_one_socket_until_nobody_holds_it() {
        let sockets = NetworkSockets::default();
        let network = Network::new(|_| Ok(()));
        let socket = sockets.open(&network, false).unwrap();
        assert!(Arc::ptr_eq(
            &socket,
            &sockets.open(&network, false).unwrap()
        ));
        assert!(sockets.get(network.label()).is_some());
        drop(socket);
        assert!(sockets.get(network.label()).is_none());

        let gone = Network::new(|_| Err(io::ErrorKind::NetworkDown.into()));
        assert!(sockets.open(&gone, false).is_err());
        assert!(sockets.get(gone.label()).is_none());
    }
}

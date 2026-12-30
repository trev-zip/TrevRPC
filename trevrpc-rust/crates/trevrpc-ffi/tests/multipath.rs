//! Backup paths of a channel, and of the connections to a server, which take them unless told not to.
//! Every address of 127.0.0.0/8 is local on Linux, so each stands for a network interface there.
#![cfg(all(feature = "server", target_os = "linux"))]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

#[path = "support/client.rs"]
mod client;

use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use quinn::rustls::pki_types::CertificateDer;
use quinn::rustls::pki_types::pem::PemObject as _;
use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, Runtime as _, UdpSender};
use tokio::sync::{Notify, watch};
use trevrpc::Status;
use trevrpc::client::{Channel, ChannelConfig};
use trevrpc::server::{DevelopmentCertificate, Server};
use trevrpc_ffi::server::{
    TrevrpcDevelopmentCertificate, TrevrpcServerOptions, trevrpc_development_certificate_free,
    trevrpc_development_certificate_new, trevrpc_development_certificate_pem, trevrpc_server_ports,
    trevrpc_server_start,
};
use trevrpc_ffi::{
    TrevrpcBytes, TrevrpcEventKind, TrevrpcResult, trevrpc_channel_close,
    trevrpc_channel_set_backup_addresses,
};

use client::{Made, QUIC, Queue, bytes};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAIN: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const BACKUP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

/// What becomes of the datagrams between the server and the client's addresses.
struct Network {
    /// Whether those from and to `MAIN` are lost, which nobody is told.
    main_fails: AtomicBool,
    /// How many came from `BACKUP`.
    from_backup: watch::Sender<u64>,
}

/// The server's socket on that network.
struct NetworkSocket {
    socket: Box<dyn AsyncUdpSocket>,
    network: Arc<Network>,
}

struct NetworkSender {
    sender: Pin<Box<dyn UdpSender>>,
    network: Arc<Network>,
}

impl Network {
    fn loses(&self, client: IpAddr) -> bool {
        client == MAIN && self.main_fails.load(Ordering::Relaxed)
    }
}

impl std::fmt::Debug for NetworkSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkSocket").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for NetworkSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkSender").finish_non_exhaustive()
    }
}

impl AsyncUdpSocket for NetworkSocket {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(NetworkSender {
            sender: self.socket.create_sender(),
            network: Arc::clone(&self.network),
        })
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        // One at a time, so that a lost one is not in the middle of others.
        let one = bufs.len().min(1);
        loop {
            let received = self.socket.poll_recv(
                cx,
                bufs.get_mut(..one).unwrap_or_default(),
                meta.get_mut(..one).unwrap_or_default(),
            );
            let Poll::Ready(Ok(1)) = received else {
                return received;
            };
            let client = meta.first().map_or(MAIN, |meta| meta.addr.ip());
            if client == BACKUP {
                self.network
                    .from_backup
                    .send_modify(|count| *count = count.saturating_add(1));
            }
            if !self.network.loses(client) {
                return received;
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    fn max_receive_segments(&self) -> usize {
        self.socket.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.socket.may_fragment()
    }
}

impl UdpSender for NetworkSender {
    fn poll_send(
        mut self: Pin<&mut Self>,
        transmit: &Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        if self.network.loses(transmit.destination.ip()) {
            return Poll::Ready(Ok(()));
        }
        self.sender.as_mut().poll_send(transmit, cx)
    }

    fn max_transmit_segments(&self) -> usize {
        self.sender.max_transmit_segments()
    }
}

/// A server that answers with the client's IP address, on a network that can fail.
struct Serving {
    url: String,
    roots: String,
    network: Arc<Network>,
    /// Lets a call that sent `hold` have its answer.
    release: Arc<Notify>,
    /// Told when such a call arrived.
    held: Arc<Notify>,
    task: tokio::task::JoinHandle<trevrpc::Result<()>>,
}

const METHOD: &str = "/test.Client/Address";
const HOLD: &[u8] = b"hold";

impl Serving {
    fn start() -> Self {
        let certificate = DevelopmentCertificate::new().expect("a certificate");
        let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut server = Server::new();
        server.route_with_context(METHOD, {
            let (held, release) = (Arc::clone(&held), Arc::clone(&release));
            move |context, body| {
                let (held, release) = (Arc::clone(&held), Arc::clone(&release));
                async move {
                    if *body == *HOLD {
                        held.notify_one();
                        release.notified().await;
                    }
                    let client = context
                        .remote_addr()
                        .ok_or_else(|| Status::internal("no client address"))?;
                    Ok(client.ip().to_string().into_bytes())
                }
            }
        });
        let config = server
            .quic_config(certificate.server_config())
            .expect("a QUIC configuration");
        let network = Arc::new(Network {
            main_fails: AtomicBool::new(false),
            from_backup: watch::Sender::new(0),
        });
        let runtime = Arc::new(quinn::TokioRuntime);
        let socket = std::net::UdpSocket::bind((MAIN, 0)).expect("a socket");
        let addr = socket.local_addr().expect("a local address");
        let socket = NetworkSocket {
            socket: runtime.wrap_udp_socket(socket).expect("a Tokio socket"),
            network: Arc::clone(&network),
        };
        let endpoint = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            Some(config),
            Box::new(socket),
            runtime,
        )
        .expect("an endpoint");
        Self {
            url: format!("https://{addr}"),
            roots: certificate.pem().expect("a PEM certificate"),
            network,
            release,
            held,
            task: tokio::spawn(server.serve(endpoint)),
        }
    }
}

fn set_backups(queue: Queue, channel: u64, addresses: &[&[u8]]) -> TrevrpcResult {
    let addresses: Vec<TrevrpcBytes> = addresses.iter().map(|address| bytes(address)).collect();
    // SAFETY: the queue is alive, and the addresses are valid.
    unsafe {
        trevrpc_channel_set_backup_addresses(queue.0, channel, addresses.as_ptr(), addresses.len())
    }
}

/// Takes the end of a call, which must be the next event and a success, and returns the client's
/// address as the server saw it.
async fn answer(queue: Queue) -> IpAddr {
    let (kind, code, message) = queue.next().await;
    assert_eq!((kind, code), (TrevrpcEventKind::CallEnded, 0));
    let address = String::from_utf8(message).expect("text");
    address.parse().expect("an IP address")
}

/// Makes calls, none of which may fail, until the server sees that they come from `expected`.
async fn calls_come_from(made: &Made, channel: u64, expected: IpAddr) {
    let arrived = async {
        loop {
            made.queue.call(channel, made.method, b"");
            if answer(made.queue).await == expected {
                return;
            }
        }
    };
    tokio::time::timeout(TEST_TIMEOUT, arrived)
        .await
        .expect("calls should move to the path");
}

async fn connected(queue: Queue) {
    let (kind, ..) = queue.next().await;
    assert_eq!(kind, TrevrpcEventKind::ChannelConnected);
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_go_on_over_a_backup_path() {
    let serving = Serving::start();
    let network = &serving.network;
    let made = Made::new(METHOD);
    let queue = made.queue;
    let channel = queue.connect(&serving.url, &serving.roots, |options| {
        options.transport = QUIC;
        options.multipath = 1;
    });
    connected(queue).await;
    let backup = BACKUP.to_string();
    assert_eq!(
        set_backups(queue, channel, &[backup.as_bytes()]),
        TrevrpcResult::Ok
    );
    // The first opens the path, and the client answers the server's challenge with another.
    let mut from_backup = network.from_backup.subscribe();
    tokio::time::timeout(TEST_TIMEOUT, from_backup.wait_for(|count| *count >= 2))
        .await
        .expect("the client should open the path")
        .expect("the server's socket is there");
    queue.call(channel, made.method, b"");
    assert_eq!(answer(queue).await, MAIN, "a backup path is not used");

    // Neither a call under way nor the later ones fail, and no event says that the connection did.
    queue.call(channel, made.method, HOLD);
    tokio::time::timeout(TEST_TIMEOUT, serving.held.notified())
        .await
        .expect("the call should arrive");
    network.main_fails.store(true, Ordering::Relaxed);
    serving.release.notify_one();
    answer(queue).await;
    calls_come_from(&made, channel, BACKUP).await;

    // They return to the first path once that works again.
    network.main_fails.store(false, Ordering::Relaxed);
    calls_come_from(&made, channel, MAIN).await;

    made.free().await;
    serving.task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn backup_addresses_are_checked() {
    let serving = Serving::start();
    let made = Made::new(METHOD);
    let queue = made.queue;
    let connect = |url: &str, multipath| {
        queue.connect(url, &serving.roots, |options| {
            options.transport = QUIC;
            options.multipath = multipath;
        })
    };
    let channel = connect(&serving.url, 1);
    connected(queue).await;
    for refused in [
        &[b"nonsense".as_slice()][..],
        &[b""],
        &[b"\xff"],
        &[b"127.0.0.2:443"],
        // No interface has it.
        &[b"0.0.0.0"],
        // Too many.
        &[b"127.0.0.2", b"127.0.0.3", b"127.0.0.4"],
    ] {
        let set = set_backups(queue, channel, refused);
        assert_eq!(set, TrevrpcResult::InvalidArgument, "{refused:?}");
    }
    for taken in [&[b"127.0.0.2".as_slice(), b"2001:db8::1"][..], &[]] {
        let set = set_backups(queue, channel, taken);
        assert_eq!(set, TrevrpcResult::Ok, "{taken:?}");
    }

    let without = connect(&serving.url, 0);
    connected(queue).await;
    let set = set_backups(queue, without, &[b"127.0.0.2"]);
    assert_eq!(set, TrevrpcResult::InvalidArgument);

    // Nobody answers there.
    let silent = std::net::UdpSocket::bind((MAIN, 0)).expect("a socket");
    let url = format!("https://{}", silent.local_addr().expect("an address"));
    let connecting = connect(&url, 1);
    let set = set_backups(queue, connecting, &[b"127.0.0.2"]);
    assert_eq!(set, TrevrpcResult::NotConnected);
    // SAFETY: the queue is alive.
    let closed = unsafe { trevrpc_channel_close(queue.0, connecting) };
    assert_eq!(closed, TrevrpcResult::Ok);
    let set = set_backups(queue, connecting, &[b"127.0.0.2"]);
    assert_eq!(set, TrevrpcResult::Ended);

    made.free().await;
    serving.task.abort();
}

/// Makes a certificate for a server, and its PEM.
fn development_certificate() -> (*mut TrevrpcDevelopmentCertificate, Vec<u8>) {
    let mut certificate = std::ptr::null_mut();
    let mut pem = vec![0; 8192];
    let mut len = 0;
    // SAFETY: the pointers are valid, and there is as much room as is said.
    unsafe {
        let made = trevrpc_development_certificate_new(std::ptr::null(), 0, &raw mut certificate);
        assert_eq!(made, TrevrpcResult::Ok);
        let read = trevrpc_development_certificate_pem(
            certificate,
            pem.as_mut_ptr(),
            pem.len(),
            &raw mut len,
        );
        assert_eq!(read, TrevrpcResult::Ok);
    }
    assert!(len <= pem.len(), "room for the certificates");
    pem.truncate(len);
    (certificate, pem)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_takes_backup_paths_unless_told_not_to() {
    let made = Made::new(METHOD);
    let queue = made.queue;
    let (certificate, pem) = development_certificate();
    let roots = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<Vec<_>, _>>()
        .expect("PEM certificates");
    for no_multipath in [0, 1] {
        // SAFETY: zeros are what the options have unless they are set.
        let mut options: TrevrpcServerOptions = unsafe { std::mem::zeroed() };
        options.address = bytes(b"127.0.0.1");
        options.no_tcp = 1;
        options.development_certificate = certificate;
        options.no_multipath = no_multipath;
        let (mut server, mut port) = (0, 0);
        // SAFETY: the pointers are valid.
        let started = unsafe { trevrpc_server_start(queue.0, &raw const options, &raw mut server) };
        assert_eq!(started, TrevrpcResult::Ok);
        let (kind, ..) = queue.next().await;
        assert_eq!(kind, TrevrpcEventKind::ServerListening);
        // SAFETY: as above.
        let read =
            unsafe { trevrpc_server_ports(queue.0, server, &raw mut port, std::ptr::null_mut()) };
        assert_eq!(read, TrevrpcResult::Ok);

        let channel = Channel::builder(&format!("https://127.0.0.1:{port}"))
            .expect("a URL")
            .add_root_certificates(roots.clone())
            .tcp_fallback(false)
            .config(ChannelConfig::new().with_multipath(true))
            .connect()
            .await
            .expect("the server should take connections");
        let connection = channel.quic_connection().expect("a connection");
        assert_eq!(connection.is_multipath_enabled(), no_multipath == 0);
        channel.close();
    }
    // SAFETY: the servers keep what they need of it.
    unsafe { trevrpc_development_certificate_free(certificate) };
    made.free().await;
}

//! Backup paths of a channel's QUIC connections. Every address of 127.0.0.0/8 is local on Linux, so
//! each stands for a network interface there.

use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::StreamExt as _;
use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, Runtime as _, UdpSender};
use tokio::time::MissedTickBehavior;
use trevrpc::client::{BackupPaths, Channel, ChannelConfig, MAX_BACKUP_PATHS, Network};
use trevrpc::server::{RequestContext, Server, ServerOptions};
use trevrpc::{BoxStream, Code, Status};

use crate::greeter::{self, GreeterClient, HelloReply, HelloRequest};
use crate::support::{self, Serving, TestResult};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAIN: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const BACKUP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
const OTHER_BACKUP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3));
/// An address for documentation, which no interface has.
const MISSING: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));

/// A socket whose main network can fail without anybody noticing: it then loses every datagram that
/// does not name a backup address.
#[derive(Debug)]
struct Networks {
    socket: Box<dyn AsyncUdpSocket>,
    main_fails: Arc<AtomicBool>,
}

#[derive(Debug)]
struct NetworksSender {
    sender: Pin<Box<dyn UdpSender>>,
    main_fails: Arc<AtomicBool>,
}

impl AsyncUdpSocket for Networks {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(NetworksSender {
            sender: self.socket.create_sender(),
            main_fails: Arc::clone(&self.main_fails),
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
            let lost = matches!(received, Poll::Ready(Ok(1)))
                && self.main_fails.load(Ordering::Relaxed)
                && meta.first().and_then(|meta| meta.dst_ip) == Some(MAIN);
            if !lost {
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

impl UdpSender for NetworksSender {
    fn poll_send(
        mut self: Pin<&mut Self>,
        transmit: &Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        if transmit.src_ip.is_none() && self.main_fails.load(Ordering::Relaxed) {
            return Poll::Ready(Ok(()));
        }
        self.sender.as_mut().poll_send(transmit, cx)
    }

    fn max_transmit_segments(&self) -> usize {
        self.sender.max_transmit_segments()
    }
}

/// Answers with the client's address, echoes, and counts requests.
struct Greeter;

#[trevrpc::async_trait]
impl greeter::Greeter for Greeter {
    async fn say_hello(
        &self,
        context: RequestContext,
        _request: HelloRequest,
    ) -> Result<HelloReply, Status> {
        let client = context
            .remote_addr()
            .ok_or_else(|| Status::internal("no client address"))?;
        Ok(HelloReply {
            message: client.to_string(),
        })
    }

    async fn lots_of_replies(
        &self,
        _context: RequestContext,
        _request: HelloRequest,
    ) -> Result<BoxStream<HelloReply>, Status> {
        Err(Status::unimplemented("not used"))
    }

    async fn lots_of_greetings(
        &self,
        _context: RequestContext,
        mut requests: BoxStream<HelloRequest>,
    ) -> Result<HelloReply, Status> {
        let mut count = 0_usize;
        while let Some(request) = requests.next().await {
            request?;
            count = count.saturating_add(1);
        }
        Ok(HelloReply {
            message: count.to_string(),
        })
    }

    async fn bidi_hello(
        &self,
        _context: RequestContext,
        requests: BoxStream<HelloRequest>,
    ) -> Result<BoxStream<HelloReply>, Status> {
        Ok(Box::pin(requests.map(|request| {
            request.map(|request| HelloReply {
                message: request.name,
            })
        })))
    }
}

struct Test {
    channel: Channel,
    server: Serving,
    main_fails: Arc<AtomicBool>,
}

impl Test {
    /// Connects a channel with `config` to a server that has multipath if `server_multipath`.
    async fn connect(server_multipath: bool, config: ChannelConfig) -> TestResult<Self> {
        let mut server = Server::new();
        server.set_options(ServerOptions::new().with_multipath(server_multipath));
        greeter::register_greeter(&mut server, Greeter);
        let server = support::serve(server, support::self_signed()?).await?;

        let main_fails = Arc::new(AtomicBool::new(false));
        let runtime = Arc::new(quinn::TokioRuntime);
        let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
        let endpoint = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            None,
            Box::new(Networks {
                socket: runtime.wrap_udp_socket(socket)?,
                main_fails: Arc::clone(&main_fails),
            }),
            runtime,
        )?;
        let tls = support::client_tls(&server.cert, &[trevrpc::ALPN])?;
        endpoint.set_default_client_config(config.quic_config(tls)?);
        let channel =
            Channel::connect_with_config(endpoint, server.udp, "localhost", config).await?;
        Ok(Self {
            channel,
            server,
            main_fails,
        })
    }

    async fn multipath() -> TestResult<Self> {
        Self::connect(true, ChannelConfig::new().with_multipath(true)).await
    }

    /// The client's IP address, as the server sees it.
    async fn client_ip(&self) -> TestResult<IpAddr> {
        Ok(client_addr(&self.channel).await?.ip())
    }

    async fn stop(self) -> TestResult {
        self.channel.close();
        self.server.stop(TEST_TIMEOUT).await
    }
}

/// The address of the client on `channel`, as the server sees it.
async fn client_addr(channel: &Channel) -> TestResult<SocketAddr> {
    let client = GreeterClient::new(channel.clone());
    let reply = client.say_hello(&HelloRequest::default()).await?;
    Ok(reply.message.parse()?)
}

/// The local addresses of the backup paths of `connection` that work.
fn backups(connection: &quinn::Connection) -> Vec<IpAddr> {
    let mut backups: Vec<_> = connection
        .paths()
        .into_iter()
        .filter(|path| path.is_established() == Ok(true))
        .filter_map(|path| path.local_ip().ok().flatten())
        .collect();
    backups.sort_unstable();
    backups
}

/// Waits until every connection of `channel`, `connections` of them, has the backup paths `expected`.
async fn wait_for_backups(channel: &Channel, connections: usize, expected: &[IpAddr]) {
    loop {
        let open = channel.quic_connections();
        if open.len() == connections && open.iter().all(|one| backups(one) == expected) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn calls_go_on_over_a_backup_path() -> TestResult {
    let test = Test::multipath().await?;
    test.channel.set_backup_addrs([BACKUP])?;
    within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, &[BACKUP]))?;
    ensure_eq!(test.client_ip().await?, MAIN, "a backup path is not used");

    let client = GreeterClient::new(test.channel.clone());
    let (sender, mut replies) = client.bidi_hello().await?.split();
    for round in 0..100 {
        if round == 10 {
            test.main_fails.store(true, Ordering::Relaxed);
        }
        let name = round.to_string();
        sender.send(HelloRequest { name: name.clone() }).await?;
        let reply = within!(TEST_TIMEOUT, replies.next())?.ok_or("the call ended")??;
        ensure_eq!(reply.message, name);
    }
    ensure_eq!(test.client_ip().await?, BACKUP);
    ensure_eq!(test.channel.state().generation(), 1);

    // The connection returns to its first path once that works again.
    test.main_fails.store(false, Ordering::Relaxed);
    within!(TEST_TIMEOUT, async {
        while test.client_ip().await? != MAIN {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        TestResult::Ok(())
    })??;
    test.stop().await
}

/// Nothing comes back meanwhile, so only the client can notice, although it goes on sending. Quinn used
/// to do so once the congestion window was full.
#[tokio::test]
async fn small_messages_do_not_hold_up_the_backup_path() -> TestResult {
    let test = Test::multipath().await?;
    test.channel.set_backup_addrs([BACKUP])?;
    within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, &[BACKUP]))?;
    let connection = test.channel.quic_connection().ok_or("no connection")?;

    let client = GreeterClient::new(test.channel.clone());
    let greetings = client.lots_of_greetings().await?;
    let mut sent = 0_usize;
    // Messages are sent more often than a probe timeout takes, which is at least 25 ms.
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    // Those that a stall delays do not all go out at once, which would count against the limit below.
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut greet = async || {
        interval.tick().await;
        sent = sent.saturating_add(1);
        greetings.send(HelloRequest::default()).await
    };
    for _ in 0..20 {
        greet().await?;
    }
    test.main_fails.store(true, Ordering::Relaxed);
    let mut unanswered = 0;
    while connection.active_path().local_ip()? != Some(BACKUP) {
        // About 10 are usual, and 290 fill the window.
        ensure!(unanswered < 150, "the path is still in use");
        unanswered += 1;
        greet().await?;
    }
    let reply = within!(TEST_TIMEOUT, greetings.close_and_recv())??;
    ensure_eq!(reply.message, sent.to_string());
    ensure_eq!(test.channel.state().generation(), 1);
    test.stop().await
}

#[tokio::test]
async fn every_connection_opens_its_backup_paths() -> TestResult {
    let config = ChannelConfig::new()
        .with_multipath(true)
        .with_min_quic_connections(2);
    let test = Test::connect(true, config).await?;
    test.channel.set_backup_addrs([BACKUP])?;
    within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 2, &[BACKUP]))?;

    // So do those of the next generation.
    let lost = test.channel.quic_connection().ok_or("no connection")?;
    lost.close(0_u32.into(), b"lost");
    within!(TEST_TIMEOUT, async {
        while test.channel.state().generation() == 1 || !test.channel.is_ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wait_for_backups(&test.channel, 2, &[BACKUP]).await;
    })?;
    test.stop().await
}

#[tokio::test]
async fn backup_addresses_can_change() -> TestResult {
    let test = Test::multipath().await?;
    let wait = async |expected: &[IpAddr]| {
        within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, expected))
    };
    test.channel.set_backup_addrs([BACKUP])?;
    wait(&[BACKUP]).await?;
    test.channel.set_backup_addrs([BACKUP, OTHER_BACKUP])?;
    wait(&[BACKUP, OTHER_BACKUP]).await?;
    // More often than there are paths, each of which counts for a while after it is closed.
    for _ in 0..3 {
        test.channel.set_backup_addrs([OTHER_BACKUP])?;
        wait(&[OTHER_BACKUP]).await?;
        test.channel.set_backup_addrs([BACKUP])?;
        wait(&[BACKUP]).await?;
    }
    test.channel.set_backup_addrs([])?;
    wait(&[]).await?;

    ensure_eq!(test.client_ip().await?, MAIN);
    ensure_eq!(test.channel.state().generation(), 1);
    test.stop().await
}

#[tokio::test]
async fn channels_share_backup_paths() -> TestResult {
    let paths = BackupPaths::new();
    // Before any of them is there.
    paths.set_addrs([BACKUP])?;
    let config = || ChannelConfig::new().with_backup_paths(paths.clone());
    let first = Test::connect(true, config()).await?;
    let second = Test::connect(true, config()).await?;
    let wait = async |expected: &[IpAddr]| {
        for test in [&first, &second] {
            within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, expected))?;
        }
        TestResult::Ok(())
    };
    wait(&[BACKUP]).await?;
    paths.set_addrs([OTHER_BACKUP])?;
    wait(&[OTHER_BACKUP]).await?;
    first.channel.set_backup_addrs([])?;
    wait(&[]).await?;
    first.stop().await?;
    second.stop().await
}

/// An address that no interface has neither ends the connection nor keeps others from working.
#[tokio::test]
async fn a_missing_backup_address_does_no_harm() -> TestResult {
    let test = Test::multipath().await?;
    test.channel.set_backup_addrs([MISSING, BACKUP])?;
    within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, &[BACKUP]))?;
    ensure_eq!(test.client_ip().await?, MAIN);

    let too_many = (0..=MAX_BACKUP_PATHS).map(|index| {
        let last = u8::try_from(index).unwrap_or(u8::MAX);
        IpAddr::from([127, 0, 1, last])
    });
    let refused = test.channel.set_backup_addrs(too_many);
    ensure_eq!(
        refused.map_err(|error| error.into_status().code()),
        Err(Code::InvalidArgument)
    );
    ensure_eq!(
        backups(&test.channel.quic_connection().ok_or("no connection")?),
        [BACKUP]
    );
    test.stop().await
}

#[tokio::test]
async fn backup_paths_outlast_a_migration() -> TestResult {
    let test = Test::multipath().await?;
    test.channel.set_backup_addrs([BACKUP])?;
    within!(TEST_TIMEOUT, wait_for_backups(&test.channel, 1, &[BACKUP]))?;
    let before = test.channel.local_addr()?;
    test.channel.migrate()?;
    ensure!(test.channel.local_addr()? != before);

    // The backup path carries the calls from the new socket when the first is closed.
    ensure_eq!(within!(TEST_TIMEOUT, test.client_ip())??, MAIN);
    let connection = test.channel.quic_connection().ok_or("no connection")?;
    connection
        .active_path()
        .close(quinn::TransportErrorCode::APPLICATION_ABANDON_PATH)?;
    ensure_eq!(within!(TEST_TIMEOUT, test.client_ip())??, BACKUP);
    ensure_eq!(test.channel.state().generation(), 1);
    test.stop().await
}

#[tokio::test]
async fn multipath_needs_both_ends() -> TestResult {
    for (server, client) in [(false, true), (true, false)] {
        let config = ChannelConfig::new().with_multipath(client);
        let test = Test::connect(server, config).await?;
        let set = test.channel.set_backup_addrs([BACKUP]);
        ensure_eq!(
            set.map_err(|error| error.into_status().code()),
            if client {
                Ok(())
            } else {
                Err(Code::FailedPrecondition)
            }
        );
        ensure_eq!(test.client_ip().await?, MAIN);
        let connection = test.channel.quic_connection().ok_or("no connection")?;
        ensure!(!connection.is_multipath_enabled());
        ensure_eq!(connection.paths().len(), 1);
        test.stop().await?;
    }
    Ok(())
}

/// A channel with an endpoint of its own, which can have sockets on further networks.
async fn connect_builder() -> TestResult<(Channel, Serving)> {
    let mut server = Server::new();
    greeter::register_greeter(&mut server, Greeter);
    let server = support::serve(server, support::self_signed()?).await?;
    let channel = Channel::builder(&format!("https://127.0.0.1:{}", server.udp.port()))?
        .server_name("localhost")
        .add_root_certificates([server.cert.clone()])
        .config(ChannelConfig::new().with_multipath(true))
        .connect()
        .await?;
    Ok((channel, server))
}

/// Waits until the connection of `channel` has `expected` backup paths that work.
async fn wait_for_networks(channel: &Channel, expected: usize) -> TestResult {
    within!(TEST_TIMEOUT, async {
        while channel
            .quic_connection()
            .is_none_or(|connection| backups(&connection).len() != expected)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })?;
    Ok(())
}

/// Closes the path that the calls of `channel` use, as if its network was lost.
fn close_active_path(channel: &Channel) -> TestResult {
    let connection = channel.quic_connection().ok_or("no connection")?;
    connection
        .active_path()
        .close(quinn::TransportErrorCode::APPLICATION_ABANDON_PATH)?;
    Ok(())
}

#[tokio::test]
async fn a_backup_network_has_a_socket_of_its_own() -> TestResult {
    let (channel, server) = connect_builder().await?;
    let main = client_addr(&channel).await?;
    ensure_eq!(main.port(), channel.local_addr()?.port());

    let attached = Arc::new(std::sync::Mutex::new(Vec::new()));
    let network = Network::new({
        let attached = Arc::clone(&attached);
        move |socket| {
            let port = socket.local_addr()?.port();
            attached
                .lock()
                .map_err(|_| io::Error::other("poisoned"))?
                .push(port);
            Ok(())
        }
    });
    channel.set_backup_networks([network.clone()])?;
    wait_for_networks(&channel, 1).await?;
    ensure_eq!(client_addr(&channel).await?, main, "a backup is not used");

    // Another socket for the channel itself leaves the network's alone.
    channel.migrate()?;
    let moved = within!(TEST_TIMEOUT, client_addr(&channel))??;
    ensure!(moved != main);
    ensure_eq!(backups(&channel.quic_connection().ok_or("none")?).len(), 1);

    close_active_path(&channel)?;
    let backup = within!(TEST_TIMEOUT, client_addr(&channel))??;
    let ports = attached.lock().map_err(|_| "poisoned")?.clone();
    ensure_eq!(ports, [backup.port()]);
    ensure_eq!(channel.state().generation(), 1);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
#[tokio::test]
async fn an_interface_carries_calls() -> TestResult {
    let loopback = if cfg!(target_os = "linux") {
        "lo"
    } else {
        "lo0"
    };
    let (channel, server) = connect_builder().await?;
    channel.set_backup_networks([Network::interface("trevrpc0"), Network::interface(loopback)])?;
    // There is no interface of the first name.
    wait_for_networks(&channel, 1).await?;
    let main = client_addr(&channel).await?;
    close_active_path(&channel)?;
    ensure!(within!(TEST_TIMEOUT, client_addr(&channel))?? != main);
    ensure_eq!(channel.state().generation(), 1);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn backup_networks_come_and_go() -> TestResult {
    let (channel, server) = connect_builder().await?;
    // One that is not up yet is tried again.
    let up = Arc::new(AtomicBool::new(false));
    let late = Network::new({
        let up = Arc::clone(&up);
        move |_| {
            if up.swap(true, Ordering::Relaxed) {
                Ok(())
            } else {
                Err(io::ErrorKind::NetworkDown.into())
            }
        }
    });
    channel.set_backup_networks([late.clone()])?;
    wait_for_networks(&channel, 1).await?;
    ensure!(up.load(Ordering::Relaxed));

    let other = Network::new(|_| Ok(()));
    channel.set_backup_networks([late, other.clone()])?;
    wait_for_networks(&channel, 2).await?;
    channel.set_backup_networks([other])?;
    wait_for_networks(&channel, 1).await?;
    channel.set_backup_networks([])?;
    wait_for_networks(&channel, 0).await?;
    client_addr(&channel).await?;
    ensure_eq!(channel.state().generation(), 1);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn backup_networks_need_an_endpoint_of_the_channel() -> TestResult {
    let test = Test::multipath().await?;
    let refused = test
        .channel
        .set_backup_networks([Network::new(|_| Ok(()))])
        .map_err(|error| error.into_status().code());
    ensure_eq!(refused, Err(Code::FailedPrecondition));
    test.stop().await
}

/// The calls stay on a backup network that is no longer wanted for as long as there is no other path.
#[tokio::test]
async fn the_last_path_keeps_its_socket() -> TestResult {
    let (channel, server) = connect_builder().await?;
    channel.set_backup_networks([Network::new(|_| Ok(()))])?;
    wait_for_networks(&channel, 1).await?;
    close_active_path(&channel)?;
    let first = within!(TEST_TIMEOUT, client_addr(&channel))??;

    channel.set_backup_networks([])?;
    // Longer than a socket outlasts its path.
    let until = tokio::time::Instant::now() + Duration::from_secs(4);
    while tokio::time::Instant::now() < until {
        ensure_eq!(within!(TEST_TIMEOUT, client_addr(&channel))??, first);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // It goes once there is another.
    channel.set_backup_networks([Network::new(|_| Ok(()))])?;
    within!(TEST_TIMEOUT, async {
        while client_addr(&channel).await? == first {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        TestResult::Ok(())
    })??;
    wait_for_networks(&channel, 1).await?;
    ensure_eq!(channel.state().generation(), 1);
    channel.close();
    server.stop(TEST_TIMEOUT).await
}

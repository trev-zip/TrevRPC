//! Quinn helpers shared by the native client and the server.

use std::future::Future;
use std::net::SocketAddr;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;

use crate::connection_stats::StatsSource;
use crate::datagram::{DatagramTransport, Unsent};
use crate::framed::Chunked;
use crate::message_flow::StreamLink;
use crate::mux::{CANCELLED_STREAM_CODE, MuxConnection, MuxRecvStream, MuxSendStream};
use crate::request_pump::RequestTransportEvent;
use crate::server::canonical_addr;
use crate::udp::{ProxiedClients, ProxiedPeer};
use crate::{ClientCertificates, Error, Result, TransportKind};

/// The longest `TrevRPC` frame header: a type and a length, each a QUIC variable-length integer
/// of at most eight bytes.
const FRAME_HEADER_LEN: u64 = 16;

/// The stream receive window that fits one maximum-size frame and its header.
pub fn frame_receive_window(max_frame_size: usize) -> u64 {
    saturating_usize_to_u64(max_frame_size).saturating_add(FRAME_HEADER_LEN)
}

/// The largest connection receive window derived from stream windows, unless a smaller bound
/// applies.
pub const MAX_CONNECTION_RECEIVE_WINDOW: u64 = 16 * 1024 * 1024;

/// The connection receive window for `streams` concurrent streams with `stream_window` each: their
/// sum, at most `bound`, and never less than one stream window.
pub fn connection_receive_window(stream_window: u64, streams: u64, bound: u64) -> u64 {
    stream_window
        .saturating_mul(streams)
        .min(bound)
        .max(stream_window)
}

/// How many streams' windows a client's connection receive window holds, as far as
/// [`MAX_CONNECTION_RECEIVE_WINDOW`] allows.
///
/// One stream must not be able to take all of the connection's credit. A stream that may hold a
/// whole frame unread otherwise fills the connection window by itself, and then every other
/// response on the connection waits for credit: some QUIC stacks, upstream's Quinn among them, admit
/// a write against the connection's credit before they apply stream priorities, so a server writing
/// a bulk response keeps winning the credit each `MAX_DATA` frame brings, and the other calls'
/// responses wait for as long as it runs.
const CLIENT_RECEIVE_STREAMS: u64 = 64;

/// The stream and connection receive windows of a client connection, QUIC or `QMux`, whose largest
/// frame is `max_frame_size`.
pub fn client_receive_windows(max_frame_size: usize) -> (u64, u64) {
    let stream_window = frame_receive_window(max_frame_size);
    let connection_window = connection_receive_window(
        stream_window,
        CLIENT_RECEIVE_STREAMS,
        MAX_CONNECTION_RECEIVE_WINDOW,
    );
    (stream_window, connection_window)
}

/// The longest a client with an idle timeout of its own goes without a keep-alive: well within the
/// 30 seconds after which Quinn and quic-go give a connection up by default. Quinn does not adapt
/// the interval to a server whose idle timeout is the shorter one.
const MAX_CLIENT_KEEP_ALIVE: Duration = Duration::from_secs(10);

/// How many paths (RFC 10069) a connection may have at once when multipath is on, on either end: the
/// one it was made on, [`crate::client::MAX_BACKUP_PATHS`] backups, and one that is being replaced,
/// which counts until a while after it was abandoned. Each costs the server connection IDs as soon as
/// a client that has multipath on connects, and a congestion controller and the like once it is
/// open.
pub const MAX_PATHS: u32 = 4;

/// How often a client whose connections have an idle timeout of its own, `idle_timeout`, sends
/// keep-alives, QUIC or `QMux`: often enough that a lost or late answer does not end a connection.
/// A zero timeout is none.
pub fn client_keep_alive(idle_timeout: Duration) -> Option<Duration> {
    idle_timeout
        .checked_div(3)
        .filter(|interval| !interval.is_zero())
        .map(|interval| interval.min(MAX_CLIENT_KEEP_ALIVE))
}

pub fn saturating_usize_to_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

pub fn varint(value: u64) -> quinn::VarInt {
    quinn::VarInt::from_u64(value).unwrap_or(quinn::VarInt::MAX)
}

/// Returns the ALPN protocol the TLS handshake negotiated for `connection`.
pub fn negotiated_protocol(connection: &quinn::Connection) -> Option<Vec<u8>> {
    connection
        .handshake_data()
        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|data| data.protocol)
}

/// Returns the server name (SNI) the client sent in the TLS handshake of `connection`, if any.
pub fn server_name(connection: &quinn::Connection) -> Option<String> {
    connection
        .handshake_data()
        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|data| data.server_name)
}

impl MuxConnection for quinn::Connection {
    type SendStream = QuicSendStream;
    type RecvStream = Chunked<quinn::RecvStream>;
    type Datagrams = Self;

    async fn accept_stream(&self) -> Option<(QuicSendStream, Chunked<quinn::RecvStream>)> {
        let (send, recv) = self.accept_bi().await.ok()?;
        Some((QuicSendStream::new(send), Chunked::new(recv)))
    }

    async fn open_stream(&self) -> Result<(QuicSendStream, Chunked<quinn::RecvStream>)> {
        let (send, recv) = self.open_bi().await.map_err(Error::transport)?;
        Ok((QuicSendStream::new(send), Chunked::new(recv)))
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        // Read for every call: the client may have migrated since the connection was accepted.
        Some(canonical_addr(self.remote_address()))
    }

    fn transport(&self) -> TransportKind {
        TransportKind::Quic
    }

    fn connection_stats(&self) -> Option<StatsSource> {
        Some(StatsSource::Quic(self.clone()))
    }

    fn close_connection(&self, reason: &'static [u8]) {
        self.close(0_u32.into(), reason);
    }

    async fn connection_lost(&self) -> Error {
        Error::transport(self.closed().await)
    }

    fn datagrams(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn message_streams(&self) -> Option<StreamLink> {
        Some(StreamLink::native(self.clone(), CANCELLED_STREAM_CODE))
    }
}

/// A connection the server accepted, which knows the clients that the trusted proxies in front of
/// its endpoint name.
#[derive(Clone)]
pub struct ServerConnection {
    connection: quinn::Connection,
    /// The client behind a trusted proxy, or `None` when the endpoint trusts none.
    proxied: Option<Arc<ProxiedPeer>>,
    /// The client's certificates, once something asked for them.
    client_certificates: Arc<OnceLock<ClientCertificates>>,
}

impl ServerConnection {
    /// Wraps `connection` and looks up its client among `clients`. A connection behind trusted
    /// proxies has completed its handshake; another may still carry 0-RTT early data.
    pub fn new(connection: quinn::Connection, clients: Option<Arc<ProxiedClients>>) -> Self {
        let proxied = clients.map(|clients| Arc::new(ProxiedPeer::new(clients, &connection)));
        Self {
            connection,
            proxied,
            client_certificates: Arc::default(),
        }
    }

    /// The client's address (see [`crate::server::RequestContext::remote_addr`]). Read it for
    /// every call: the client may have migrated since the connection was accepted.
    pub fn client_addr(&self) -> SocketAddr {
        match &self.proxied {
            Some(proxied) => proxied.client_addr(&self.connection),
            None => canonical_addr(self.connection.remote_address()),
        }
    }

    /// The client's certificates (see [`crate::server::RequestContext::client_certificates`]), which
    /// the calls of the connection share. They do not change once there is a call: one that runs
    /// before the handshake completed is of a resumed session, which came with its certificates.
    pub fn client_certificates(&self) -> ClientCertificates {
        self.client_certificates
            .get_or_init(|| ClientCertificates::of_quic(&self.connection))
            .clone()
    }

    /// Where the stats of the connection come from; see
    /// [`crate::server::RequestContext::connection_stats`].
    pub fn stats(&self) -> StatsSource {
        StatsSource::Quic(self.connection.clone())
    }
}

impl Deref for ServerConnection {
    type Target = quinn::Connection;

    fn deref(&self) -> &quinn::Connection {
        &self.connection
    }
}

impl MuxConnection for ServerConnection {
    type SendStream = QuicSendStream;
    type RecvStream = Chunked<quinn::RecvStream>;
    type Datagrams = quinn::Connection;

    fn accept_stream(
        &self,
    ) -> impl Future<Output = Option<(QuicSendStream, Chunked<quinn::RecvStream>)>> + Send {
        MuxConnection::accept_stream(&self.connection)
    }

    fn open_stream(
        &self,
    ) -> impl Future<Output = Result<(QuicSendStream, Chunked<quinn::RecvStream>)>> + Send {
        MuxConnection::open_stream(&self.connection)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        Some(self.client_addr())
    }

    fn client_certificates(&self) -> ClientCertificates {
        Self::client_certificates(self)
    }

    fn transport(&self) -> TransportKind {
        TransportKind::Quic
    }

    fn connection_stats(&self) -> Option<StatsSource> {
        Some(self.stats())
    }

    fn close_connection(&self, reason: &'static [u8]) {
        MuxConnection::close_connection(&self.connection, reason);
    }

    fn connection_lost(&self) -> impl Future<Output = Error> + Send {
        MuxConnection::connection_lost(&self.connection)
    }

    fn datagrams(&self) -> Option<quinn::Connection> {
        Some(self.connection.clone())
    }

    fn message_streams(&self) -> Option<StreamLink> {
        Some(StreamLink::native(
            self.connection.clone(),
            CANCELLED_STREAM_CODE,
        ))
    }
}

/// Native QUIC datagrams: DATAGRAM frames whose payload is the whole datagram.
impl DatagramTransport for quinn::Connection {
    fn max_size(&self) -> Option<usize> {
        self.max_datagram_size()
    }

    async fn send(&self, datagram: Bytes) -> std::result::Result<(), Unsent> {
        self.send_datagram_wait(datagram).await.map_err(|_| Unsent)
    }

    async fn recv(&self, batch: &mut [Bytes]) -> Option<usize> {
        self.read_datagrams(batch).await.ok()
    }
}

/// The datagrams of one `WebTransport` session, framed by this crate on the raw QUIC connection.
///
/// A `WebTransport` datagram is a QUIC DATAGRAM frame that starts with the session's quarter
/// stream ID (RFC 9297). This crate adds and checks that prefix itself instead of using the h3
/// crates' datagram support, so that one [`crate::datagram::Demux`] serves native QUIC and
/// `WebTransport` alike and no h3 buffer sits between Quinn and a call.
///
/// Quinn's `read_datagrams` has a single consumer, so nothing else may read this connection's
/// datagrams: the HTTP/3 and `WebTransport` code must never call the session's
/// `datagram_reader()` or `datagram_sender()`.
pub struct SessionDatagrams {
    connection: quinn::Connection,
    /// The session's quarter stream ID as a variable-length integer.
    prefix: Bytes,
}

impl SessionDatagrams {
    /// The datagrams of the session whose CONNECT request is stream `session_id`.
    pub fn new(connection: quinn::Connection, session_id: u64) -> Option<Self> {
        Some(Self {
            connection,
            prefix: quarter_stream_id(session_id)?,
        })
    }
}

/// The quarter stream ID that starts the datagrams of the session whose CONNECT request is stream
/// `session_id`: the stream ID divided by four, as a variable-length integer (RFC 9297,
/// section 2.1).
fn quarter_stream_id(session_id: u64) -> Option<Bytes> {
    let mut prefix = bytes::BytesMut::with_capacity(crate::varint::MAX_LEN);
    crate::varint::push(&mut prefix, session_id / 4).ok()?;
    Some(prefix.freeze())
}

impl DatagramTransport for SessionDatagrams {
    fn prefix(&self) -> &[u8] {
        &self.prefix
    }

    fn max_size(&self) -> Option<usize> {
        self.connection.max_datagram_size()
    }

    async fn send(&self, datagram: Bytes) -> std::result::Result<(), Unsent> {
        self.connection
            .send_datagram_wait(datagram)
            .await
            .map_err(|_| Unsent)
    }

    async fn recv(&self, batch: &mut [Bytes]) -> Option<usize> {
        self.connection.read_datagrams(batch).await.ok()
    }
}

type Stopped = Pin<
    Box<
        dyn Future<Output = std::result::Result<Option<quinn::VarInt>, quinn::StoppedError>> + Send,
    >,
>;

/// The sending half of a native QUIC stream.
///
/// It keeps the future that waits for the peer's `STOP_SENDING` across calls to
/// [`MuxSendStream::peer_stopped`]: a server selects on that for every response frame its handler
/// is not ready with, and each new Quinn `stopped()` future takes the connection lock when first
/// polled, while one that is already waiting takes none.
pub struct QuicSendStream {
    pub(crate) stream: quinn::SendStream,
    stopped: Option<Stopped>,
}

impl QuicSendStream {
    const fn new(stream: quinn::SendStream) -> Self {
        Self {
            stream,
            stopped: None,
        }
    }
}

impl MuxSendStream for QuicSendStream {
    async fn peer_stopped(&mut self) -> Result<()> {
        let stream = &self.stream;
        let stopped = self
            .stopped
            .get_or_insert_with(|| Box::pin(stream.stopped()));
        let result = stopped.as_mut().await;
        // Quinn keeps the outcome with the stream, so a later call resolves just as fast.
        self.stopped = None;
        result.map(|_| ()).map_err(Error::transport)
    }

    fn reset_stream(&mut self, code: u32) {
        let _ = self.stream.reset(code.into());
    }

    /// Quinn's `finish` does nothing on a stream that a rejection of 0-RTT discarded: the reads of
    /// the response say so, and have the call sent again.
    fn finish_stream(&mut self) -> Result<()> {
        self.stream.finish().map_err(Error::transport)
    }

    fn set_priority(&mut self, priority: i32) {
        // Fails only on a stream that has ended, whose priority no longer matters.
        let _ = self.stream.set_priority(priority);
    }
}

impl MuxRecvStream for Chunked<quinn::RecvStream> {
    fn stop_stream(&mut self, code: u32) {
        let _ = self.source.stop(code.into());
    }

    /// Waits for the peer to reset the stream without consuming any of its data.
    async fn peer_reset(&mut self) -> Option<RequestTransportEvent> {
        match self.source.received_reset().await {
            Ok(Some(code)) => Some(RequestTransportEvent::peer_reset(code.into_inner())),
            // The request ended cleanly or was stopped locally: the reads that follow report
            // whatever remains.
            Ok(None) => std::future::pending().await,
            Err(error) => Some(RequestTransportEvent::connection_lost(
                quinn::ReadError::from(error),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use bytes::Bytes;
    use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};

    use super::{QuicSendStream, SessionDatagrams, client_receive_windows, quarter_stream_id};
    use crate::datagram::{DatagramTransport, RECEIVE_BATCH};
    use crate::early_data::rejected_early;
    use crate::framed::{Chunked, FrameRead as _};
    use crate::mux::MuxSendStream as _;

    #[tokio::test]
    async fn a_stream_that_a_rejection_of_early_data_discarded_says_so_once_finished() {
        let certified =
            rcgen::generate_simple_self_signed(["localhost".to_owned()]).expect("a certificate");
        let cert = CertificateDer::from(certified.cert.clone());
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        // Two servers with one certificate, of which neither knows the other's sessions. Each
        // opens a stream once it has sent its tickets.
        let server = || {
            let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
            let mut tls = crate::crypto::server_config_builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key)
                .expect("a server certificate");
            tls.max_early_data_size = u32::MAX;
            let crypto =
                quinn::crypto::rustls::QuicServerConfig::try_from(tls).expect("a QUIC config");
            let config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
            let endpoint = quinn::Endpoint::server(config, local).expect("a server endpoint");
            let accepting = endpoint.clone();
            tokio::spawn(async move {
                while let Some(incoming) = accepting.accept().await {
                    let connection = incoming.await.expect("a handshake");
                    let mut stream = connection.open_uni().await.expect("a stream");
                    stream.write_all(b"x").await.expect("a write");
                    connection.closed().await;
                }
            });
            endpoint
        };
        let (first, second) = (server(), server());

        let mut roots = quinn::rustls::RootCertStore::empty();
        roots.add(cert.clone()).expect("the certificate is a root");
        let mut tls = crate::crypto::client_config_builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.enable_early_data = true;
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("a QUIC config");
        let client = quinn::Endpoint::client(local).expect("a client endpoint");
        client.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));

        let connect = |server: &quinn::Endpoint| {
            let addr = server.local_addr().expect("the server's address");
            client.connect(addr, "localhost").expect("a connection")
        };
        let connection = connect(&first).await.expect("a handshake");
        let mut opened = connection.accept_uni().await.expect("the server's stream");
        opened.read_exact(&mut [0]).await.expect("its data");

        let Ok(connection) = connect(&second).into_0rtt() else {
            panic!("no session to resume");
        };
        let (send, recv) = connection.open_bi().await.expect("an early stream");
        let mut send = QuicSendStream::new(send);
        send.stream.write_all(b"x").await.expect("an early write");
        connection.authenticated().await.expect("a handshake");
        send.finish_stream().expect("a finish that does nothing");
        let error = Chunked::new(recv)
            .read_frame_bytes(&mut [0])
            .await
            .expect_err("the stream is gone");
        assert!(rejected_early(&error), "{error}");
    }

    /// Sends more datagrams than fit a batch on `client`, waits until all have arrived on `server`,
    /// and checks that `transport`, which reads them there, takes them in full batches, in order.
    async fn takes_a_burst_in_batches(
        client: &quinn::Connection,
        server: &quinn::Connection,
        transport: &impl DatagramTransport,
    ) {
        let arrived = || server.stats().frame_rx.datagram;
        let before = arrived();
        let sent: Vec<Bytes> = (0..=u8::try_from(2 * RECEIVE_BATCH).unwrap())
            .map(|index| Bytes::from(vec![index]))
            .collect();
        for datagram in &sent {
            client.send_datagram(datagram.clone()).unwrap();
        }
        let expected = before.saturating_add(sent.len().try_into().unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while arrived() < expected {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the datagrams arrive");

        let mut batch = [const { Bytes::new() }; RECEIVE_BATCH];
        let mut received = Vec::new();
        for expected in [RECEIVE_BATCH, RECEIVE_BATCH, 1] {
            assert_eq!(transport.recv(&mut batch).await, Some(expected));
            received.extend(batch.iter_mut().take(expected).map(std::mem::take));
        }
        assert_eq!(received, sent);
    }

    #[tokio::test]
    async fn a_burst_of_datagrams_is_taken_in_batches() {
        let (_client, _server, connection, server) = crate::test_io::quic_pair().await;
        takes_a_burst_in_batches(&connection, &server, &server).await;
        let session = SessionDatagrams::new(server.clone(), 0).unwrap();
        takes_a_burst_in_batches(&connection, &server, &session).await;

        connection.close(0_u32.into(), b"done");
        let mut batch = [const { Bytes::new() }; RECEIVE_BATCH];
        assert_eq!(session.recv(&mut batch).await, None);
    }

    #[test]
    fn a_client_connection_window_holds_many_frames_up_to_16_mib() {
        // The default 4 MiB frames: four of them fill the 16 MiB bound.
        assert_eq!(
            client_receive_windows(4 * 1024 * 1024),
            (4 * 1024 * 1024 + 16, 16 * 1024 * 1024)
        );
        // Small frames: 64 of them.
        assert_eq!(client_receive_windows(1024), (1040, 64 * 1040));
        // A frame larger than the bound still fits.
        assert_eq!(
            client_receive_windows(32 * 1024 * 1024),
            (32 * 1024 * 1024 + 16, 32 * 1024 * 1024 + 16)
        );
        assert_eq!(client_receive_windows(usize::MAX), (u64::MAX, u64::MAX));
    }

    #[test]
    fn a_session_prefix_is_its_stream_id_divided_by_four() {
        assert_eq!(quarter_stream_id(0).as_deref(), Some(&[0x00][..]));
        // The second request stream of a connection, and the first one that is not stream 0.
        assert_eq!(quarter_stream_id(4).as_deref(), Some(&[0x01][..]));
        assert_eq!(quarter_stream_id(8).as_deref(), Some(&[0x02][..]));
        // Past six bits the integer takes two bytes.
        assert_eq!(
            quarter_stream_id(4 * 64).as_deref(),
            Some(&[0x40, 0x40][..])
        );
        // Stream IDs are below 2^62, so their quarters always fit.
        assert!(quarter_stream_id((1 << 62) - 4).is_some());
    }
}

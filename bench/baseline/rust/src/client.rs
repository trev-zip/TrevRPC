//! The Echo calls the scenario workers make, over tonic or over connect-rust, each on one HTTP/2
//! connection with TLS that every worker shares, or over REST (`rest.rs`), with the library's
//! defaults except where `README.md` says otherwise.

use std::sync::Arc;
use std::time::Duration;

use connectrpc::CompressionRegistry;
use connectrpc::client::{
    BidiStream, ClientConfig, ClientTransport, Http2Connection, ServerStream, SharedHttp2Connection,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tonic::codec::CompressionEncoding;
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::BoxError;
use crate::bench::{Config, Moments};
use crate::payload::{Extent, Message, Payload, Record};
use crate::proto::{connect, grpc};
use crate::rest::{self, RestClient, RestResponses};
use crate::server::every_message;
use crate::sessions::SignalledTickets;
use crate::wire::{CountingStream, WireCounter};

/// How long connecting, the TCP and TLS handshakes and HTTP/2's preface, may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The request metadata key of `--metadata-size`.
pub const PAD_KEY: &str = "bench-pad";
/// How many requests of a client stream may wait in its channel for the library to take them, as
/// grpc-go's Send returns once a message is buffered for the transport. One stream's requests are
/// fed from its worker's task, so that the connection's task does not generate them.
const STREAM_BUFFER: usize = 16;
/// How many requests may wait at once for connect-rust's shared connection to take them, the
/// bound its documentation suggests for one connection (`Http2Connection::shared`).
const SHARED_BOUND: usize = 1024;
/// The error of a REST client's request streams, which `Config::parse` keeps it from opening.
const NO_REQUEST_STREAMS: &str = "REST has no request streams";

type ConnectTransport = SharedHttp2Connection;
type ConnectBody = <ConnectTransport as ClientTransport>::ResponseBody;

/// One connection, which every worker's clone of the client shares. Each worker keeps its clone
/// for the whole run, so the variants' sizes do not matter.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
pub enum Client {
    Grpc {
        client: grpc::echo_client::EchoClient<Channel>,
        pad: Option<AsciiMetadataValue>,
    },
    Connect(connect::EchoClient<ConnectTransport>),
    /// reqwest's pool of connections: one HTTP/2 connection over `rest`, and up to one HTTP/1.1
    /// connection per worker over `rest-h1`.
    Rest(RestClient),
}

/// Connects over `config.transport` and returns the client and the connection's wire counter,
/// which counts nothing over REST (see `README.md`). Connecting is never part of a measurement,
/// and a failure says it could not connect, which `run.py` runs a cell again on.
pub async fn dial(config: &Config) -> Result<(Client, Arc<WireCounter>), BoxError> {
    let ca = std::fs::read(&config.ca)?;
    let counter = Arc::new(WireCounter::default());
    let client = dial_with(config, &ca, Arc::clone(&counter), None).await?;
    if let Client::Rest(rest) = &client {
        // One call establishes the connection the workers will share, or over rest-h1 the first
        // of the pool's, whose others open during the warmup.
        let empty = Message {
            text: String::new(),
            records: Vec::new(),
        };
        tokio::time::timeout(CONNECT_TIMEOUT, rest.unary(empty))
            .await
            .map_err(|err| could_not_connect(&config.addr, &err))?
            .map_err(|err| could_not_connect(&config.addr, err.as_ref()))?;
    }
    Ok((client, counter))
}

/// A client of `config.transport`: with tonic's own TLS for gRPC, or with `tls` over our
/// connector for either, connected; or over REST, with `tls`, not yet connected.
async fn dial_with(
    config: &Config,
    ca: &[u8],
    counter: Arc<WireCounter>,
    tls: Option<Arc<rustls::ClientConfig>>,
) -> Result<Client, BoxError> {
    if rest::is_rest(&config.transport) {
        let tls = match tls {
            Some(tls) => Arc::unwrap_or_clone(tls),
            None => tls_config(ca)?,
        };
        return Ok(Client::Rest(RestClient::new(config, tls)?));
    }
    // gRPC metadata values must be printable ASCII, so the pad is made of 'x'.
    let pad = (config.metadata_size > 0).then(|| "x".repeat(config.metadata_size));
    if config.transport == "connect" {
        let tls = match tls {
            Some(tls) => tls,
            None => Arc::new(tls_config(ca)?),
        };
        dial_connect(config, tls, counter, pad).await
    } else {
        dial_grpc(config, ca, counter, pad, tls).await
    }
}

/// Dials a new connection for every operation of the first-call scenarios, which measure what the
/// first call on a connection costs (see "First calls" in `bench/README.md`).
///
/// gRPC and Connect run over our TLS connector, and REST over reqwest with our rustls
/// configuration, whose session store the run controls: rustls' default store lives in the
/// `ClientConfig`, which tonic builds itself and every clone of ours shares. The base configuration
/// resumes nothing; an operation that resumes takes a copy with the worker's store.
pub struct Redialer {
    config: Config,
    ca: Vec<u8>,
    tls: rustls::ClientConfig,
}

impl Redialer {
    pub fn new(config: &Config) -> Result<Self, BoxError> {
        let ca = std::fs::read(&config.ca)?;
        let mut tls = tls_config(&ca)?;
        tls.resumption = rustls::client::Resumption::disabled();
        Ok(Self {
            config: config.clone(),
            ca,
            tls,
        })
    }

    /// Connects over a new TCP connection with a TLS handshake that resumes the sessions of
    /// `tickets`, or nothing without it.
    pub async fn dial(&self, tickets: Option<&Arc<SignalledTickets>>) -> Result<Client, BoxError> {
        let mut tls = self.tls.clone();
        if let Some(tickets) = tickets {
            tls.resumption = tickets.resumption();
        }
        let counter = Arc::new(WireCounter::default());
        dial_with(&self.config, &self.ca, counter, Some(Arc::new(tls))).await
    }
}

fn could_not_connect(addr: &str, err: &(dyn std::error::Error + 'static)) -> BoxError {
    format!("could not connect to {addr}: {}", crate::error_chain(err)).into()
}

/// A tonic `Channel`, which multiplexes every call over one HTTP/2 connection with tonic's defaults
/// (h2's 64 KiB initial windows, no adaptive window). tonic adds TLS, with its own configuration,
/// over the counting TCP connection.
async fn dial_grpc(
    config: &Config,
    ca: &[u8],
    counter: Arc<WireCounter>,
    pad: Option<String>,
    tls: Option<Arc<rustls::ClientConfig>>,
) -> Result<Client, BoxError> {
    let channel = if let Some(tls) = tls {
        // Our connector makes the TLS connection, so tonic's endpoint is plain.
        let endpoint = Endpoint::from_shared(format!("http://{}", config.addr))?
            .connect_timeout(CONNECT_TIMEOUT);
        let connector = tls_connector(config, counter, tls)?;
        tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect_with_connector(connector)).await
    } else {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .domain_name(config.server_name.clone());
        let endpoint = Endpoint::from_shared(format!("https://{}", config.addr))?
            .connect_timeout(CONNECT_TIMEOUT)
            .tls_config(tls)?;
        let addr = config.addr.clone();
        let connector = tower::service_fn(move |_| {
            let (addr, counter) = (addr.clone(), Arc::clone(&counter));
            async move {
                CountingStream::connect(&addr, counter)
                    .await
                    .map(TokioIo::new)
            }
        });
        tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect_with_connector(connector)).await
    }
    .map_err(|err| could_not_connect(&config.addr, &err))?
    .map_err(|err| could_not_connect(&config.addr, &err))?;
    let mut client = grpc::echo_client::EchoClient::new(channel);
    if let Some(encoding) = grpc_encoding(&config.compression) {
        client = client.send_compressed(encoding).accept_compressed(encoding);
    }
    let pad = pad
        .map(|pad| MetadataValue::try_from(pad.as_str()))
        .transpose()?;
    Ok(Client::Grpc { client, pad })
}

/// The tonic encoding of a compression mode, which compresses every request and asks the server
/// to compress its responses with it; none asks for nothing.
fn grpc_encoding(compression: &str) -> Option<CompressionEncoding> {
    match compression {
        "gzip" => Some(CompressionEncoding::Gzip),
        "zstd" => Some(CompressionEncoding::Zstd),
        _ => None,
    }
}

/// A connect-rust client of the Connect protocol, with its binary protobuf codec, over one
/// `Http2Connection` shared by every worker: the transport its documentation recommends for a
/// client that knows it speaks HTTP/2, and the one that keeps to one connection. A connector of
/// our own makes the TLS connection, with rustls' defaults and ALPN h2 as connect-rust's own TLS
/// connector does, over the counting TCP connection.
async fn dial_connect(
    config: &Config,
    tls: Arc<rustls::ClientConfig>,
    counter: Arc<WireCounter>,
    pad: Option<String>,
) -> Result<Client, BoxError> {
    let connector = tls_connector(config, counter, tls)?;
    let uri: http::Uri = format!("https://{}", config.addr).parse()?;
    let connection = Http2Connection::builder()
        .establishment_timeout(CONNECT_TIMEOUT)
        .connect_with_connector(connector, uri.clone())
        .await
        .map_err(|err| could_not_connect(&config.addr, &err))?
        .shared(SHARED_BOUND);

    // Only the mode's encoding is registered, so that the server compresses responses only when a
    // mode asks: with connect-rust's default registry, the client would accept gzip and zstd and
    // the server compress every response of 1 KiB or more.
    let mut client_config = ClientConfig::new(uri);
    client_config = match config.compression.as_str() {
        "gzip" => client_config
            .with_compression(
                CompressionRegistry::new().register(connectrpc::compression::GzipProvider::new()),
            )
            .compress_requests("gzip")
            .with_compression_policy(every_message()),
        "zstd" => client_config
            .with_compression(
                CompressionRegistry::new().register(connectrpc::compression::ZstdProvider::new()),
            )
            .compress_requests("zstd")
            .with_compression_policy(every_message()),
        _ => client_config.with_compression(CompressionRegistry::new()),
    };
    if let Some(pad) = pad {
        client_config = client_config.with_default_header(PAD_KEY, pad);
    }
    Ok(Client::Connect(connect::EchoClient::new(
        connection,
        client_config,
    )))
}

/// rustls' defaults with the roots of the PEM `ca`, and ALPN `h2`, as connect-rust's own TLS
/// connector sets them.
fn tls_config(ca: &[u8]) -> Result<rustls::ClientConfig, BoxError> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        roots.add(cert?)?;
    }
    let mut tls = rustls::ClientConfig::builder_with_provider(crate::crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    Ok(tls)
}

/// A connector that makes a TCP connection to `config.addr`, counting its bytes into `counter`,
/// and a TLS connection over it with `tls`, which must have negotiated ALPN `h2`.
fn tls_connector(
    config: &Config,
    counter: Arc<WireCounter>,
    tls: Arc<rustls::ClientConfig>,
) -> Result<
    impl tower::Service<
        http::Uri,
        Response = TokioIo<TlsStream<CountingStream>>,
        Error = std::io::Error,
        Future: Send,
    > + Clone
    + Send
    + 'static,
    BoxError,
> {
    let tls = TlsConnector::from(tls);
    let server_name = ServerName::try_from(config.server_name.clone())?;
    let addr = config.addr.clone();
    Ok(tower::service_fn(move |_: http::Uri| {
        let (addr, counter, tls, server_name) = (
            addr.clone(),
            Arc::clone(&counter),
            tls.clone(),
            server_name.clone(),
        );
        async move {
            let tcp = CountingStream::connect(&addr, counter).await?;
            let stream = tls.connect(server_name, tcp).await?;
            if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
                return Err(std::io::Error::other("the server did not negotiate h2"));
            }
            Ok(TokioIo::new(stream))
        }
    }))
}

/// A response's message bytes and records, and its index.
pub struct Echo {
    pub extent: Extent,
    pub index: u32,
}

/// The request that carries `message`, and asks for `count` responses.
pub fn grpc_echo(message: Message, count: u32) -> grpc::EchoRequest {
    grpc::EchoRequest {
        message: message.text,
        count,
        records: message.records.iter().map(grpc_record).collect(),
        ..Default::default()
    }
}

/// [`grpc_echo`] for connect-rust's messages.
pub fn connect_echo(message: Message, count: u32) -> connect::EchoRequest {
    connect::EchoRequest {
        message: message.text,
        count,
        records: message.records.iter().map(connect_record).collect(),
        ..Default::default()
    }
}

fn grpc_record(record: &Record) -> grpc::LogRecord {
    grpc::LogRecord {
        ts: record.ts,
        service: record.service.to_owned(),
        region: record.region.to_owned(),
        method: record.method.to_owned(),
        route: record.route.to_owned(),
        status: record.status,
        latency_ms: record.latency_ms,
        trace: record.trace().to_owned(),
        user: record.user,
    }
}

fn connect_record(record: &Record) -> connect::LogRecord {
    connect::LogRecord {
        ts: record.ts,
        service: record.service.to_owned(),
        region: record.region.to_owned(),
        method: record.method.to_owned(),
        route: record.route.to_owned(),
        status: record.status,
        latency_ms: record.latency_ms,
        trace: record.trace().to_owned(),
        user: record.user,
        ..Default::default()
    }
}

impl Client {
    fn grpc_request<T>(pad: Option<&AsciiMetadataValue>, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        if let Some(pad) = pad {
            request.metadata_mut().insert(PAD_KEY, pad.clone());
        }
        request
    }

    pub async fn unary(&self, message: Message) -> Result<Echo, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let request = grpc_echo(message, 0);
                let response = client
                    .clone()
                    .unary(Self::grpc_request(pad.as_ref(), request))
                    .await?
                    .into_inner();
                Ok(Echo {
                    extent: Extent::new(response.message.len(), response.records.len()),
                    index: response.index,
                })
            }
            Self::Connect(client) => {
                let response = client.unary(connect_echo(message, 0)).await?;
                let view = response.view();
                Ok(Echo {
                    extent: Extent::new(view.message.len(), view.records.len()),
                    index: view.index,
                })
            }
            Self::Rest(client) => client.unary(message).await,
        }
    }

    pub async fn server_stream(&self, message: Message, count: u32) -> Result<Responses, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let request = grpc_echo(message, count);
                let responses = client
                    .clone()
                    .server_stream(Self::grpc_request(pad.as_ref(), request))
                    .await?
                    .into_inner();
                Ok(Responses::Grpc(responses))
            }
            Self::Connect(client) => {
                let responses = client.server_stream(connect_echo(message, count)).await?;
                Ok(Responses::Connect(responses))
            }
            Self::Rest(client) => Ok(Responses::Rest(client.server_stream(message, count).await?)),
        }
    }

    /// Sends `messages` requests from `payload` on one call, noting in `moments` when each was
    /// handed to the library, and returns the response with how much the messages held in all.
    pub async fn client_stream(
        &self,
        messages: usize,
        payload: &mut Payload,
        moments: &mut Moments,
    ) -> Result<(Echo, Extent), BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let request = Self::grpc_request(pad.as_ref(), ReceiverStream::new(rx));
                let mut client = client.clone();
                let call = async move { client.client_stream(request).await };
                let (sent, response) = tokio::join!(
                    feed(tx, messages, payload, moments, |m| grpc_echo(m, 0)),
                    call
                );
                let response = response?.into_inner();
                let echo = Echo {
                    extent: Extent::new(response.message.len(), response.records.len()),
                    index: response.index,
                };
                Ok((echo, sent))
            }
            Self::Connect(client) => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let call = client.client_stream(ReceiverStream::new(rx));
                let (sent, response) = tokio::join!(
                    feed(tx, messages, payload, moments, |m| connect_echo(m, 0)),
                    call
                );
                let response = response?;
                let view = response.view();
                let echo = Echo {
                    extent: Extent::new(view.message.len(), view.records.len()),
                    index: view.index,
                };
                Ok((echo, sent))
            }
            Self::Rest(_) => Err(NO_REQUEST_STREAMS.into()),
        }
    }

    /// Opens a `Bidi` call, which the worker keeps open for the whole run.
    pub async fn bidi(&self) -> Result<Bidi, BoxError> {
        match self {
            Self::Grpc { client, pad } => {
                let (tx, rx) = mpsc::channel(STREAM_BUFFER);
                let request = Self::grpc_request(pad.as_ref(), ReceiverStream::new(rx));
                // tonic's call returns once the response headers arrive, which a server may send
                // only with its first echo, as grpc-go does: the call runs on a task of its own,
                // which sends the request headers now, and the first round trip waits for it.
                let mut client = client.clone();
                let call = tokio::spawn(async move { client.bidi(request).await });
                Ok(Bidi::Grpc {
                    tx: Some(tx),
                    responses: GrpcResponses::Opening(call),
                })
            }
            Self::Connect(client) => Ok(Bidi::Connect(Box::new(client.bidi().await?))),
            Self::Rest(_) => Err(NO_REQUEST_STREAMS.into()),
        }
    }
}

/// Sends `messages` requests made by `make` from `payload` into `tx`, noting each in `moments`,
/// and returns how much they held in all. It stops early if the call ended, whose status then says
/// why.
async fn feed<T>(
    tx: mpsc::Sender<T>,
    messages: usize,
    payload: &mut Payload,
    moments: &mut Moments,
    make: impl Fn(Message) -> T,
) -> Extent {
    let mut sent = Extent::default();
    for _ in 0..messages {
        let message = payload.next();
        sent.add(message.extent());
        if tx.send(make(message)).await.is_err() {
            break;
        }
        moments.moved();
    }
    sent
}

/// A server stream's responses, which live on their worker's stack for one call.
#[allow(clippy::large_enum_variant)]
pub enum Responses {
    Grpc(tonic::Streaming<grpc::EchoResponse>),
    Connect(ServerStream<ConnectBody, connect::EchoResponseView<'static>>),
    Rest(RestResponses),
}

impl Responses {
    /// The next response, or `None` once the call ended with OK.
    pub async fn next(&mut self) -> Result<Option<Echo>, BoxError> {
        match self {
            Self::Grpc(responses) => Ok(responses.message().await?.map(|response| Echo {
                extent: Extent::new(response.message.len(), response.records.len()),
                index: response.index,
            })),
            Self::Connect(responses) => Ok(responses
                .message::<connect::EchoResponse>()
                .await?
                .map(|response| Echo {
                    extent: Extent::new(response.message().len(), response.records().len()),
                    index: response.index(),
                })),
            Self::Rest(responses) => responses.next().await,
        }
    }
}

/// An open `Bidi` call. Dropping it ends the call.
pub enum Bidi {
    Grpc {
        // None once the requests have ended.
        tx: Option<mpsc::Sender<grpc::EchoRequest>>,
        responses: GrpcResponses,
    },
    Connect(Box<BidiStream<ConnectBody, connect::EchoRequest, connect::EchoResponseView<'static>>>),
}

impl Bidi {
    /// Sends one request and waits for its echo.
    pub async fn round_trip(&mut self, message: Message) -> Result<Echo, BoxError> {
        match self {
            Self::Grpc { tx, responses } => {
                let request = grpc_echo(message, 0);
                let sent = match tx {
                    Some(tx) => tx.send(request).await.is_ok(),
                    None => false,
                };
                let responses = responses.open().await?;
                if !sent {
                    // The call has ended; its status says why.
                    responses.message().await?;
                    return Err("the bidi call ended".into());
                }
                let response = responses
                    .message()
                    .await?
                    .ok_or("the bidi call ended before its echo")?;
                Ok(Echo {
                    extent: Extent::new(response.message.len(), response.records.len()),
                    index: response.index,
                })
            }
            Self::Connect(call) => {
                call.send(connect_echo(message, 0)).await?;
                let response = call
                    .message::<connect::EchoResponse>()
                    .await?
                    .ok_or("the bidi call ended before its echo")?;
                Ok(Echo {
                    extent: Extent::new(response.message().len(), response.records().len()),
                    index: response.index(),
                })
            }
        }
    }

    /// Ends the requests, as a client that is done does.
    pub fn close(&mut self) {
        match self {
            Self::Grpc { tx, .. } => {
                // Dropping the only sender ends the request stream.
                tx.take();
            }
            Self::Connect(call) => call.close_send(),
        }
    }
}

/// A tonic `Bidi` call's responses: the task of the call until its response headers arrive, then
/// its stream.
pub enum GrpcResponses {
    Opening(JoinHandle<Result<tonic::Response<tonic::Streaming<grpc::EchoResponse>>, Status>>),
    Open(tonic::Streaming<grpc::EchoResponse>),
}

impl GrpcResponses {
    /// The responses, once the call's response headers have arrived.
    async fn open(&mut self) -> Result<&mut tonic::Streaming<grpc::EchoResponse>, BoxError> {
        if let Self::Opening(call) = self {
            *self = Self::Open(call.await??.into_inner());
        }
        match self {
            Self::Open(responses) => Ok(responses),
            Self::Opening(_) => Err("the bidi call did not open".into()),
        }
    }
}

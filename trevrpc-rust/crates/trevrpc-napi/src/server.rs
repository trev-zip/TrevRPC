//! Servers, whose handlers run in JavaScript.
//!
//! A call goes to JavaScript as an event with its request message, or with the messages of its
//! request stream as they arrive, and JavaScript answers with `respond`, `succeed` and `fail`, of
//! which the last two release the call. A call that ends before its handler does is cancelled in
//! JavaScript, which asks about it a last time and releases it then: a handler that goes on anyway
//! must not keep the connection. JavaScript counts such a handler against the limit of concurrent
//! requests until it is done.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use napi::bindgen_prelude::{Result, Uint8Array};
use napi_derive::napi;
use quinn::rustls;
use tokio::runtime::Runtime;
use tokio::task::AbortHandle;
use trevrpc::server::{
    AddressValidation, DevelopmentCertificate, RouteOptions, Server, ServerOptions,
    WebTransportAdmission,
};
use trevrpc::tcp::IpPrefix;
use trevrpc::{BoxStream, Delivery, RpcKind, Status};
use trevrpc_binding::{
    Cancelled, Certificates, ClientAuth, Dispatched, Handler, Identity, Incoming, Limit, Listen,
    Reported, ReportedCalls, Stop, TcpPort, authorize, listen, report_calls, route,
};

use crate::Bridge;
use crate::admission::{self, admit};
use crate::authorize::{ask, kept};
use crate::client::{Kind, MethodInfo, MethodOptions};
use crate::convert::{
    self, CompressionOptions, bytes_size, invalid, limit, thrown, timeout_option,
};
use crate::events::{Event, Queue};
use crate::flow::{Credit, poll_stream};
use crate::http::fallback;
use crate::runtime::{lock, runtime};

/// A self-signed certificate for local development, which rotates.
#[napi]
pub struct NativeDevelopmentCertificate(DevelopmentCertificate);

#[napi]
impl NativeDevelopmentCertificate {
    #[napi(constructor)]
    pub fn new(hosts: Vec<String>) -> Result<Self> {
        DevelopmentCertificate::for_hosts(hosts)
            .map(Self)
            .map_err(|error| thrown(&error.into_status()))
    }

    /// The SHA-256 hashes of the current and the next certificate.
    #[napi]
    pub fn hashes(&self) -> Result<Vec<Uint8Array>> {
        let hashes = self.0.hashes();
        Ok(hashes
            .map_err(|error| thrown(&error.into_status()))?
            .iter()
            .map(|hash| Uint8Array::from(hash.to_vec()))
            .collect())
    }

    /// The current and the next certificate in PEM.
    #[napi]
    pub fn pem(&self) -> Result<String> {
        self.0.pem().map_err(|error| thrown(&error.into_status()))
    }
}

/// The options of a server besides its certificate and routes. Times are in milliseconds, and a
/// zero turns a timeout or limit off.
#[napi(object, object_to_js = false)]
pub struct NativeServerOptions {
    pub web_transport: bool,
    /// Whether JavaScript authorizes the calls.
    pub authorize: bool,
    /// Whether requests that are no calls go to JavaScript.
    pub fetch: bool,
    /// Whether JavaScript hears of every call that starts, and of every one that ends.
    pub report_starts: bool,
    pub report_ends: bool,
    pub path: Option<String>,
    /// The origins whose pages may open browser sessions, besides the server's own, or none for
    /// every origin.
    pub allowed_origins: Option<Vec<String>>,
    /// Whether JavaScript admits the browser sessions of these origins.
    pub admit: bool,
    pub early_data: bool,
    pub max_frame_size: Option<f64>,
    pub max_connections: Option<u32>,
    pub max_streams_per_connection: Option<u32>,
    pub max_concurrent_requests: Option<u32>,
    pub max_stream_messages: Option<u32>,
    pub max_stream_body_size: Option<u32>,
    pub initial_request_timeout: Option<f64>,
    pub stream_idle_timeout: Option<f64>,
    pub connection_idle_timeout: Option<f64>,
    pub shutdown_timeout: Option<f64>,
    pub misdirected_request_check: Option<bool>,
    /// Whether clients may keep backup paths open.
    pub multipath: bool,
    /// The attempts to connect per second above which clients must prove their address, or zero for
    /// always.
    pub address_validation_rate: Option<u32>,
    pub trusted_udp_proxies: Vec<String>,
    pub trusted_tcp_proxies: Vec<String>,
    pub compression: Option<CompressionOptions>,
    pub stream_compression_memory: Option<f64>,
    pub field_compression: bool,
    /// `"cubic"` or `"bbr3"`, or none for the default.
    pub congestion_controller: Option<String>,
    /// Which clients the server accepts, or none for all.
    pub client_certificates: Option<ClientCertificateOptions>,
}

/// The certificates that a server asks its clients for.
#[napi(object, object_to_js = false)]
pub struct ClientCertificateOptions {
    /// The authorities that issue them, in PEM or DER.
    pub ca: Vec<Uint8Array>,
    /// Whether clients without one are refused.
    pub required: bool,
}

fn client_auth(options: Option<ClientCertificateOptions>) -> Result<ClientAuth> {
    let Some(ClientCertificateOptions { ca, required }) = options else {
        return Ok(ClientAuth::default());
    };
    ClientAuth::new(ca, required).map_err(|status| thrown(&status))
}

/// `sessions` are those that wait for JavaScript to admit them, which hears of them through `calls`.
fn server_options(
    options: &mut NativeServerOptions,
    calls: &Calls,
    sessions: admission::Table,
) -> Result<ServerOptions> {
    let mut server = ServerOptions::new()
        .with_compression(convert::compression(options.compression.take())?)
        .with_field_compression(options.field_compression)
        .with_early_data(options.early_data)
        .with_multipath(options.multipath)
        .with_congestion_control(convert::congestion_control(
            options.congestion_controller.as_deref(),
        )?)
        .with_webtransport_enabled(options.web_transport);
    if let Some(path) = &options.path {
        server = server.with_http_path(path);
    }
    if options.web_transport {
        let admission = match &options.allowed_origins {
            Some(origins) => WebTransportAdmission::same_origin(origins)
                .map_err(|error| thrown(&error.into_status()))?,
            None => WebTransportAdmission::new(|_| true),
        };
        let admission = if options.admit {
            admit(calls.clone(), sessions, admission)
        } else {
            admission
        };
        server = server.with_webtransport_admission(Some(admission));
    }
    if let Some(size) = options.max_frame_size {
        server = server.with_max_frame_size(bytes_size(size)?);
    }
    if let Some(value) = options.max_connections {
        server = server.with_max_concurrent_connections(limit(value));
    }
    if let Some(value) = options.max_streams_per_connection {
        server = server.with_max_concurrent_streams_per_connection(limit(value));
    }
    if let Some(value) = options.max_concurrent_requests {
        server = server.with_max_concurrent_requests(limit(value));
    }
    if let Some(value) = options.max_stream_messages {
        server = server.with_max_stream_messages(limit(value));
    }
    if let Some(value) = options.max_stream_body_size {
        server = server.with_max_stream_body_size(limit(value));
    }
    if let Some(value) = options.initial_request_timeout {
        server = server.with_initial_request_timeout(timeout_option(value));
    }
    if let Some(value) = options.stream_idle_timeout {
        server = server.with_stream_idle_timeout(timeout_option(value));
    }
    if let Some(value) = options.connection_idle_timeout {
        server = server.with_connection_idle_timeout(timeout_option(value));
    }
    if let Some(value) = options.shutdown_timeout {
        server = server.with_graceful_shutdown_timeout(timeout_option(value));
    }
    if let Some(enabled) = options.misdirected_request_check {
        server = server.with_misdirected_request_check(enabled);
    }
    if let Some(rate) = options.address_validation_rate {
        server = server.with_address_validation(
            NonZeroU32::new(rate).map_or(AddressValidation::Always, AddressValidation::AboveRate),
        );
    }
    if let Some(bytes) = options.stream_compression_memory {
        server = server.with_stream_compression_memory(bytes_size(bytes)?);
    }
    Ok(server)
}

fn prefixes(prefixes: &[String]) -> Result<Vec<IpPrefix>> {
    prefixes
        .iter()
        .map(|prefix| {
            prefix.parse().map_err(|_| {
                invalid(format!(
                    "{prefix:?} is not an IP network such as 10.0.0.0/8"
                ))
            })
        })
        .collect()
}

/// What a server presents.
#[derive(Clone)]
enum Presented {
    Identity(Arc<Identity>),
    Development(DevelopmentCertificate),
}

impl Presented {
    /// The TLS configurations for QUIC and for the TCP listener.
    fn configs(&self, clients: &ClientAuth) -> [rustls::ServerConfig; 2] {
        match self {
            Self::Identity(identity) => [
                identity.server_config(clients),
                identity.tcp_server_config(clients),
            ],
            Self::Development(certificate) => {
                [(); 2].map(|()| clients.server_config(Arc::new(certificate.clone())))
            }
        }
    }

    /// The certificates that can be replaced, which a development certificate cannot.
    fn identity(&self) -> Result<&Identity> {
        match self {
            Self::Identity(identity) => Ok(identity),
            Self::Development(_) => Err(invalid("the server has a development certificate")),
        }
    }
}

/// The certificate chain and private key of a server, in PEM or DER, and those for the clients that
/// ask for certain server names.
#[napi(object, object_to_js = false)]
pub struct IdentityOptions {
    pub cert: Uint8Array,
    pub key: Uint8Array,
    pub server_names: Vec<NamedIdentity>,
}

/// What a server presents to the clients that ask for the server name `name`.
#[napi(object, object_to_js = false)]
pub struct NamedIdentity {
    pub name: String,
    pub cert: Uint8Array,
    pub key: Uint8Array,
}

fn certificates(identity: &IdentityOptions) -> Result<Certificates> {
    let default = Certificates::new(&identity.cert, &identity.key);
    let all = identity.server_names.iter().fold(
        default,
        |certificates, NamedIdentity { name, cert, key }| certificates?.with_name(name, cert, key),
    );
    all.map_err(|status| thrown(&status))
}

/// A server. bridge.js numbers it.
#[napi]
pub struct NativeServer {
    queue: Arc<Queue>,
    runtime: &'static Runtime,
    server: Server,
    presented: Presented,
    clients: ClientAuth,
    udp_proxies: Vec<IpPrefix>,
    tcp_proxies: Vec<IpPrefix>,
    stop: Stop,
    reported: ReportedCalls,
}

/// How long a server that stopped waits for the reports of calls that it had to abort.
const REPORTS_TIMEOUT: Duration = Duration::from_secs(1);

#[napi]
impl NativeServer {
    /// A server with one route for each of `methods`, whose calls name its index.
    #[napi(constructor)]
    pub fn new(
        bridge: &Bridge,
        id: i64,
        mut options: NativeServerOptions,
        identity: Option<IdentityOptions>,
        development: Option<&NativeDevelopmentCertificate>,
        methods: Vec<MethodOptions>,
    ) -> Result<Self> {
        let stop = Stop::default();
        let calls = Calls {
            queue: Arc::clone(&bridge.queue),
            table: Arc::clone(&bridge.calls),
            authorizations: Arc::clone(&bridge.authorizations),
            server: id,
            stopping: stop.stopping(),
        };
        let mut settings = server_options(&mut options, &calls, Arc::clone(&bridge.admissions))?;
        let presented = match (identity, development) {
            (Some(identity), _) => Presented::Identity(Arc::new(certificates(&identity)?.into())),
            (None, Some(certificate)) => {
                settings = settings.with_development_certificate(Some(certificate.0.clone()));
                Presented::Development(certificate.0.clone())
            }
            // It has none yet.
            (None, None) => Presented::Identity(Arc::default()),
        };
        if options.fetch {
            let fallback = fallback(calls.clone(), Arc::clone(&bridge.requests));
            settings = settings.with_http_fallback(Some(fallback));
        }
        let mut server = Server::new();
        server.set_options(settings);
        if options.authorize {
            let calls = calls.clone();
            authorize(&mut server, stop.stopping(), move |request| {
                Ok(ask(&calls, request))
            });
        }
        let reported = Reported {
            starts: options.report_starts,
            ends: options.report_ends,
        };
        let queue = Arc::clone(&bridge.queue);
        let reported = report_calls(&mut server, reported, move |report| {
            queue.push(Event::Report {
                id,
                report: Box::new(report),
            });
        });
        for (index, method) in methods.into_iter().enumerate() {
            register(&mut server, &calls, index, MethodInfo::new(method)?)?;
        }
        Ok(Self {
            queue: Arc::clone(&bridge.queue),
            runtime: runtime()?,
            server,
            presented,
            clients: client_auth(options.client_certificates)?,
            udp_proxies: prefixes(&options.trusted_udp_proxies)?,
            tcp_proxies: prefixes(&options.trusted_tcp_proxies)?,
            stop,
            reported,
        })
    }

    /// Listens on `host` and the UDP port, and on the TCP port, which is the same one if it is free
    /// unless it is given. Ends operation `id` with the two ports, and operation `stopped` once the
    /// server stopped.
    #[napi]
    pub fn listen(
        &self,
        id: i64,
        stopped: i64,
        host: String,
        port: u16,
        tcp: bool,
        tcp_port: Option<u16>,
    ) -> Result<()> {
        let ip: IpAddr = host
            .parse()
            .map_err(|_| invalid(format!("host {host:?} is not an IP address")))?;
        let options = Listen {
            address: SocketAddr::new(ip, port),
            tcp: match tcp_port {
                _ if !tcp => TcpPort::None,
                Some(port) => TcpPort::Port(port),
                // Nobody asked for the port that the system gives the UDP socket.
                None if port == 0 => TcpPort::SameOrAny,
                None => TcpPort::Same,
            },
            udp_proxies: self.udp_proxies.clone(),
            tcp_proxies: self.tcp_proxies.clone(),
            bind_timeout: Duration::ZERO,
        };
        let [quic, tcp] = self.presented.configs(&self.clients);
        let listening = listen(
            self.server.clone(),
            quic,
            tcp,
            options,
            self.stop.requested(),
        );
        let queue = Arc::clone(&self.queue);
        let mut reported = self.reported.clone();
        self.runtime.spawn(async move {
            let listening = match listening.await {
                Ok(listening) => listening,
                Err(error) => {
                    let status = error.into();
                    return queue.push(Event::Failed { id, status });
                }
            };
            queue.push(Event::Done {
                id,
                values: [listening.udp_port, listening.tcp_port.unwrap_or(0)],
            });
            let served = listening.serve().await;
            // Nobody hears of a call after the server stopped.
            reported.ended(REPORTS_TIMEOUT).await;
            queue.push(match served {
                Ok(()) => Event::Done {
                    id: stopped,
                    values: [0, 0],
                },
                Err(error) => Event::Failed {
                    id: stopped,
                    status: error.into_status(),
                },
            });
        });
        Ok(())
    }

    /// How many calls may run at a time, or none for any number.
    #[napi(getter)]
    pub fn max_concurrent_requests(&self) -> Option<u32> {
        let limit = self.server.options().max_concurrent_requests()?;
        Some(u32::try_from(limit).unwrap_or(u32::MAX))
    }

    /// How many connections may be open at a time, or none for any number.
    #[napi(getter)]
    pub fn max_connections(&self) -> Option<u32> {
        let limit = self.server.options().max_concurrent_connections()?;
        Some(u32::try_from(limit).unwrap_or(u32::MAX))
    }

    /// How many milliseconds the calls that run have to end once the server stops, or none for any
    /// number.
    #[napi(getter)]
    pub fn shutdown_timeout(&self) -> Option<f64> {
        let timeout = self.server.options().graceful_shutdown_timeout()?;
        Some(timeout.as_secs_f64() * 1000.0)
    }

    /// Stops the server, which cancels the calls that run.
    #[napi]
    pub fn stop(&self) {
        self.stop.stop();
    }

    /// Throws what is wrong with the certificates, as a server does that is given them.
    #[napi]
    pub fn check_identity(identity: IdentityOptions) -> Result<()> {
        certificates(&identity).map(drop)
    }

    /// Presents other certificates to the clients that connect from now on.
    #[napi]
    pub fn set_identity(&self, identity: IdentityOptions) -> Result<()> {
        let current = self.presented.identity()?;
        current.present(certificates(&identity)?);
        Ok(())
    }

    /// Answers the TLS-ALPN-01 challenges for a server name with this certificate from now on.
    #[napi]
    pub fn set_challenge(&self, challenge: NamedIdentity) -> Result<()> {
        let NamedIdentity { name, cert, key } = challenge;
        self.presented
            .identity()?
            .set_challenge(&name, &cert, &key)
            .map_err(|status| thrown(&status))
    }

    /// Fails the challenges for a server name again.
    #[napi]
    pub fn remove_challenge(&self, name: String) -> Result<()> {
        self.presented.identity()?.remove_challenge(&name);
        Ok(())
    }
}

/// Registers the route of a method, whose calls name `index`.
fn register(server: &mut Server, calls: &Calls, index: usize, method: MethodInfo) -> Result<()> {
    let mut options = RouteOptions::new()
        .with_compress(method.compress)
        .with_compress_stream(method.compress_stream)
        .with_delivery(method.delivery)
        .with_message_types(method.request, method.response);
    if let Some(priority) = method.priority {
        options = options.with_priority(priority);
    }
    if trevrpc::wire::split_method_path(&method.path).is_none() {
        return Err(invalid("not a method path"));
    }
    if method.early_data {
        if matches!(method.kind, Kind::ClientStreaming | Kind::Bidirectional) {
            return Err(invalid(
                "a method that streams requests takes no early data",
            ));
        }
        options = options.with_early_data();
    }
    let calls = calls.clone();
    let kind = match method.kind {
        Kind::Unary => RpcKind::Unary,
        Kind::ClientStreaming => RpcKind::ClientStreaming,
        Kind::ServerStreaming => RpcKind::ServerStreaming,
        Kind::Bidirectional => RpcKind::BidirectionalStreaming,
    };
    let limit = if method.delivery.responses == Delivery::Reliable {
        Limit::MANY
    } else {
        Limit::ONE
    };
    route(server, method.path, kind, options, move |incoming| {
        calls.dispatch(index, limit, incoming)
    });
    Ok(())
}

/// The calls that JavaScript has not released.
pub type Table = Arc<Mutex<HashMap<i64, Arc<ServerCall>>>>;

/// What a server's calls go through to JavaScript.
#[derive(Clone)]
pub struct Calls {
    pub queue: Arc<Queue>,
    pub table: Table,
    pub authorizations: crate::authorize::Table,
    pub server: i64,
    /// Whether the server stops, which ends its calls before it says why.
    pub stopping: Arc<AtomicBool>,
}

/// An ID that no other call to a server, question about one, browser session, or HTTP request has.
pub fn next_id() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    LAST.fetch_sub(1, Ordering::Relaxed).saturating_sub(1)
}

/// A call as JavaScript hears of it and answers it.
pub type ServerCall = trevrpc_binding::ServerCall<Reports>;

/// Tells JavaScript what becomes of a call, or of an HTTP request that is none.
pub struct Reports {
    pub id: i64,
    pub queue: Arc<Queue>,
    pub credit: Credit,
}

impl Handler for Reports {
    fn room(&self) {
        let (id, closed) = (self.id, false);
        self.queue.push(Event::Room { id, closed });
    }

    fn gone(&self, cancelled: Option<Cancelled>, waiting: bool) {
        let id = self.id;
        if let Some(reason) = cancelled {
            self.queue.push(Event::Cancelled { id, reason });
        }
        if waiting {
            self.queue.push(Event::Room { id, closed: true });
        }
    }
}

impl Calls {
    /// Hands a call to JavaScript.
    fn dispatch(&self, route: usize, limit: Limit, incoming: Incoming) -> Dispatched<Reports> {
        let Incoming {
            context,
            body,
            requests,
        } = incoming;
        let id = next_id();
        let event = Event::Call {
            id,
            server: self.server,
            authorization: kept(&context),
            route,
            body,
            metadata: context.metadata().clone(),
            timeout: context.time_remaining(),
            transport: context.transport(),
            early_data: context.early_data(),
        };
        let reports = Reports {
            id,
            queue: Arc::clone(&self.queue),
            credit: Credit::default(),
        };
        let call = ServerCall::new(context, reports, limit);
        lock(&self.table).insert(id, Arc::clone(&call));
        self.queue.push(event);
        let dispatched = Dispatched::new(Arc::clone(&call), Arc::clone(&self.stopping));
        match requests {
            Some(requests) => dispatched.with_requests(forward(call, requests)),
            None => dispatched,
        }
    }
}

/// Passes the request messages of a call to JavaScript.
fn forward(call: Arc<ServerCall>, mut requests: BoxStream<bytes::Bytes>) -> AbortHandle {
    let task = tokio::spawn(async move {
        let Reports { id, queue, credit } = call.handler();
        let end = credit
            .forward(queue, *id, |cx| {
                poll_stream(&mut requests, cx)
                    .map(|next| next.map(|message| message.map(|body| (body, None))))
            })
            .await;
        let id = *id;
        queue.push(match end {
            Ok(()) => Event::End {
                id,
                status: Status::ok(),
            },
            // One event for the end of the call, so that no handler sees its requests fail with it
            // before its signal aborts.
            Err(error) => call.cancelled().map_or_else(
                || Event::End {
                    id,
                    status: error.into_status(),
                },
                |reason| Event::Cancelled { id, reason },
            ),
        });
    });
    task.abort_handle()
}

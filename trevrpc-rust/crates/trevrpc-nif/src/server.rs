//! Servers: their options, routes and listeners.

use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rustler::{Atom, Encoder, Env, Error, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::oneshot;
use trevrpc::fallback::HttpFallback;
use trevrpc::server::{
    AddressValidation, AdmissionHeader, HttpAdmission, HttpAdmissionRequest, RouteOptions, Server,
    ServerOptions, WebTransportAdmission, WebTransportAdmissionRequest,
};
use trevrpc::tcp::{self, IpPrefix, TcpFallback};
use trevrpc::udp::QuicEndpoint;
use trevrpc::{
    BoxStream, CompressMessages, CompressStream, Delivery, MethodDelivery, RpcKind, Status,
};

use crate::call::{Dispatched, Dispatchers, Responses};
use crate::hooks::{ErlangAuthorizer, Finishes, Telemetry, admission};
use crate::http::{Fallback, protocol};
use crate::runtime;
use crate::term::{
    Failure, atoms, binary, compression, congestion_control, decode_priority, encode_addr, intern,
    limit, lock, option, optional, optional_term, send, text, timeout,
};
use crate::tls::{Credentials, Development, certified_key};

/// The bits of `modes`, how a method's messages travel, for the client too.
pub mod modes {
    pub const COMPRESS_REQUESTS: u32 = 1;
    pub const COMPRESS_RESPONSES: u32 = 1 << 1;
    pub const STREAM_REQUESTS: u32 = 1 << 2;
    pub const STREAM_RESPONSES: u32 = 1 << 3;
    pub const DROPPABLE_REQUESTS: u32 = 1 << 4;
    pub const DROPPABLE_RESPONSES: u32 = 1 << 5;
    pub const UNRELIABLE_REQUESTS: u32 = 1 << 6;
    pub const UNRELIABLE_RESPONSES: u32 = 1 << 7;
    pub const EARLY_DATA: u32 = 1 << 8;
    pub const PRIORITY_UPDATES: u32 = 1 << 9;
    pub const MESSAGE_TIMING: u32 = 1 << 10;
}

pub const fn compress(modes: u32) -> CompressMessages {
    CompressMessages {
        requests: modes & modes::COMPRESS_REQUESTS != 0,
        responses: modes & modes::COMPRESS_RESPONSES != 0,
    }
}

pub const fn compress_stream(modes: u32) -> CompressStream {
    CompressStream {
        requests: modes & modes::STREAM_REQUESTS != 0,
        responses: modes & modes::STREAM_RESPONSES != 0,
    }
}

pub const fn delivery(modes: u32) -> MethodDelivery {
    const fn direction(modes: u32, droppable: u32, unreliable: u32) -> Delivery {
        if modes & unreliable != 0 {
            Delivery::Unreliable
        } else if modes & droppable != 0 {
            Delivery::Droppable
        } else {
            Delivery::Reliable
        }
    }
    MethodDelivery::new(
        direction(modes, modes::DROPPABLE_REQUESTS, modes::UNRELIABLE_REQUESTS),
        direction(
            modes,
            modes::DROPPABLE_RESPONSES,
            modes::UNRELIABLE_RESPONSES,
        ),
    )
}

pub struct RunningServer {
    pub dispatchers: Arc<Dispatchers>,
    /// Stops the server once dropped or sent to.
    stop: Mutex<Option<oneshot::Sender<()>>>,
}

#[rustler::resource_impl]
impl rustler::Resource for RunningServer {
    /// The server's process is gone, which stopped the server unless it was killed.
    fn down<'a>(&'a self, _env: Env<'a>, _owner: LocalPid, _monitor: Monitor) {
        self.stop();
    }
}

impl RunningServer {
    fn stop(&self) {
        self.dispatchers.stop();
        let stop = lock(&self.stop).take();
        if let Some(stop) = stop {
            let _ = stop.send(());
        }
    }
}

/// How long a stopped server waits for its UDP socket to close.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a new server tries a port in use: a server that was killed may be about to stop.
const BIND_TIMEOUT: Duration = Duration::from_millis(200);
/// How long it does while another server of this library closes its sockets. Quinn keeps the socket
/// for three probe timeouts of every connection that was open, which are 3 seconds for one whose
/// round-trip time it had not measured yet.
const CLOSING_TIMEOUT: Duration = Duration::from_secs(5);
/// How often it does.
const BIND_INTERVAL: Duration = Duration::from_millis(10);

/// How many servers stop, or stopped and have not closed their sockets yet.
static CLOSING: AtomicUsize = AtomicUsize::new(0);

/// A server that counts in [`CLOSING`].
struct Closing;

impl Closing {
    fn new() -> Self {
        CLOSING.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        CLOSING.fetch_sub(1, Ordering::AcqRel);
    }
}

type Route<'a> = (Term<'a>, u8, Term<'a>, u32, Term<'a>);

/// Registers route `index`: `{Path, Kind, {RequestType, ResponseType} | undefined, Modes,
/// Priority | undefined}`.
fn register(
    server: &mut Server,
    dispatchers: &Arc<Dispatchers>,
    index: usize,
    route: Route<'_>,
) -> NifResult<()> {
    let (path, kind, types, modes, priority) = route;
    let path = text(path)?;
    let mut options = RouteOptions::new()
        .with_compress(compress(modes))
        .with_compress_stream(compress_stream(modes))
        .with_delivery(delivery(modes));
    if let Some((request, response)) = optional::<(Term<'_>, Term<'_>)>(types)? {
        options = options.with_message_types(intern(request)?, intern(response)?);
    }
    if let Some(priority) = optional(priority)? {
        options = options.with_priority(decode_priority(priority));
    }
    if modes & modes::EARLY_DATA != 0 {
        options = options.with_early_data();
    }
    let dispatchers = Arc::clone(dispatchers);
    let kind = match kind {
        0 => {
            server.route_with_options(path, options, move |context, body| {
                let call = Dispatched::new(&dispatchers, index, context, Some(body), None);
                async move { Ok(call.end().await?.unwrap_or_default()) }
            });
            return Ok(());
        }
        1 => RpcKind::ClientStreaming,
        2 => RpcKind::ServerStreaming,
        3 => RpcKind::BidirectionalStreaming,
        _ => return Err(Error::BadArg),
    };
    let streams_requests = !matches!(kind, RpcKind::ServerStreaming);
    // The runtime times the response once it has begun, which it has not while the handler may
    // still send headers. A client-streaming handler has no response to send until its last one.
    let idle_timeout = server
        .options()
        .stream_idle_timeout()
        .filter(|_| !matches!(kind, RpcKind::ClientStreaming));
    server.route_streaming_with_options(path, kind, options, move |context, body, requests| {
        let (body, requests) = if streams_requests {
            (None, Some(requests))
        } else {
            (Some(body), None)
        };
        let dispatched = Dispatched::new(&dispatchers, index, context, body, requests);
        async move {
            match idle_timeout {
                None => dispatched.started().await,
                Some(timeout) => tokio::time::timeout(timeout, dispatched.started())
                    .await
                    .map_err(|_| Status::unavailable("response stream idle timeout"))?,
            }
            let responses: BoxStream<Vec<u8>> = Box::pin(Responses::new(dispatched));
            Ok(responses)
        }
    });
    Ok(())
}

/// The options of a server besides its addresses and certificate.
fn server_options(options: Term<'_>, owner: LocalPid) -> NifResult<ServerOptions> {
    let mut server = ServerOptions::new().with_compression(compression(options)?);
    if let Some(size) = option(options, atoms::max_frame_size())? {
        server = server.with_max_frame_size(size);
    }
    if let Some(limit) = limit(options, atoms::max_connections())? {
        server = server.with_max_concurrent_connections(limit);
    }
    if let Some(limit) = limit(options, atoms::max_streams_per_connection())? {
        server = server.with_max_concurrent_streams_per_connection(limit);
    }
    if let Some(limit) = limit(options, atoms::max_concurrent_requests())? {
        server = server.with_max_concurrent_requests(limit);
    }
    if let Some(limit) = limit(options, atoms::max_stream_messages())? {
        server = server.with_max_stream_messages(limit);
    }
    if let Some(limit) = limit(options, atoms::max_stream_body_size())? {
        server = server.with_max_stream_body_size(limit);
    }
    if let Some(timeout) = timeout(options, atoms::initial_request_timeout())? {
        server = server.with_initial_request_timeout(timeout);
    }
    if let Some(timeout) = timeout(options, atoms::stream_idle_timeout())? {
        server = server.with_stream_idle_timeout(timeout);
    }
    if let Some(timeout) = timeout(options, atoms::connection_idle_timeout())? {
        server = server.with_connection_idle_timeout(timeout);
    }
    if let Some(timeout) = timeout(options, atoms::graceful_shutdown_timeout())? {
        server = server.with_graceful_shutdown_timeout(timeout);
    }
    if let Some(bytes) = option(options, atoms::stream_compression_memory())? {
        server = server.with_stream_compression_memory(bytes);
    }
    if let Some(enabled) = option(options, atoms::field_compression())? {
        server = server.with_field_compression(enabled);
    }
    if let Some(control) = congestion_control(options)? {
        server = server.with_congestion_control(control);
    }
    if let Some(timeout) = timeout(options, atoms::tcp_user_timeout())? {
        server = server.with_tcp_user_timeout(timeout);
    }
    if let Some(enabled) = option(options, atoms::misdirected_request_check())? {
        server = server.with_misdirected_request_check(enabled);
    }
    if option(options, atoms::validate_all_addresses())?.unwrap_or(false) {
        server = server.with_address_validation(AddressValidation::Always);
    } else if let Some(rate) = option(options, atoms::address_validation_rate())? {
        let rate = NonZeroU32::new(rate).ok_or(Error::BadArg)?;
        server = server.with_address_validation(AddressValidation::AboveRate(rate));
    }
    if let Some(path) = option::<Term<'_>>(options, atoms::http_path())? {
        server = server.with_http_path(text(path)?);
    }
    if option(options, atoms::webtransport_admission())?.unwrap_or(false) {
        let admission = WebTransportAdmission::new(move |request| admit_session(owner, request));
        server = server.with_webtransport_admission(Some(admission));
    }
    if option(options, atoms::http_admission())?.unwrap_or(false) {
        let admission = HttpAdmission::new(move |request| admit_http(owner, request));
        server = server.with_http_admission(Some(admission));
    }
    Ok(server
        .with_early_data(option(options, atoms::early_data())?.unwrap_or(false))
        .with_http_enabled(option(options, atoms::http())?.unwrap_or(false))
        .with_webtransport_enabled(option(options, atoms::webtransport())?.unwrap_or(false)))
}

fn admit_session(owner: LocalPid, request: &WebTransportAdmissionRequest<'_>) -> bool {
    // A WebSocket upgrade over HTTP/1.1 comes here too.
    let upgrade = request
        .headers
        .iter()
        .any(|header| header.name.eq_ignore_ascii_case("upgrade"));
    let version = if upgrade {
        ("GET", "HTTP/1.1")
    } else {
        ("CONNECT", "HTTP/3.0")
    };
    admission::ask(owner, atoms::webtransport(), |env| {
        encode_admission(
            env,
            version,
            request.path,
            request.authority,
            request.origin,
            request.secure,
            request.headers,
            request.remote_addr,
        )
    })
}

fn admit_http(owner: LocalPid, request: &HttpAdmissionRequest<'_>) -> bool {
    let origin = request.request.headers().get(http::header::ORIGIN);
    let origin = origin.and_then(|origin| origin.to_str().ok());
    admission::ask(owner, atoms::http(), |env| {
        encode_admission(
            env,
            (
                request.request.method().as_str(),
                protocol(request.request.version()),
            ),
            request.path,
            request.authority,
            origin,
            request.secure,
            request.headers,
            request.remote_addr,
        )
    })
}

#[expect(clippy::too_many_arguments, reason = "each is a field of the request")]
fn encode_admission<'a>(
    env: Env<'a>,
    (method, protocol): (&str, &str),
    path: &str,
    authority: Option<&str>,
    origin: Option<&str>,
    secure: bool,
    headers: &[AdmissionHeader<'_>],
    remote_addr: SocketAddr,
) -> Term<'a> {
    let headers = headers
        .iter()
        .map(|header| {
            (
                binary(env, header.name.as_bytes()),
                binary(env, header.value),
            )
        })
        .collect::<Vec<_>>();
    let string =
        |value: Option<&str>| optional_term(env, value, |env, value| binary(env, value.as_bytes()));
    (
        (
            binary(env, method.as_bytes()),
            binary(env, protocol.as_bytes()),
        ),
        binary(env, path.as_bytes()),
        string(authority),
        string(origin),
        secure,
        headers,
        encode_addr(env, remote_addr),
    )
        .encode(env)
}

/// Where a server listens.
struct Addresses {
    quic: SocketAddr,
    /// The TCP listener's port, `None` for the UDP socket's if it is free.
    tcp_port: Option<u16>,
    tcp: bool,
    udp_proxies: Vec<IpPrefix>,
    tcp_proxies: Vec<IpPrefix>,
}

/// The networks of an option, as strings.
fn prefixes(options: Term<'_>, name: Atom) -> NifResult<Vec<IpPrefix>> {
    option::<Vec<Term<'_>>>(options, name)?
        .unwrap_or_default()
        .into_iter()
        .map(|prefix| text(prefix)?.parse().map_err(|_| Error::BadArg))
        .collect()
}

fn addresses(options: Term<'_>) -> NifResult<Addresses> {
    let ip = text(option(options, atoms::ip())?.ok_or(Error::BadArg)?)?;
    let ip: IpAddr = ip.parse().map_err(|_| Error::BadArg)?;
    Ok(Addresses {
        quic: SocketAddr::new(ip, option(options, atoms::port())?.unwrap_or(0)),
        tcp_port: option(options, atoms::tcp_port())?,
        tcp: option(options, atoms::tcp())?.unwrap_or(true),
        udp_proxies: prefixes(options, atoms::trusted_udp_proxies())?,
        tcp_proxies: prefixes(options, atoms::trusted_tcp_proxies())?,
    })
}

struct Listening {
    server: Server,
    endpoint: QuicEndpoint,
    tcp: Option<TcpFallback>,
    ports: (u16, Option<u16>),
}

/// Binds with `bind`, which is tried again for a while when the port is in use, as by a server that
/// just stopped.
async fn bind<T>(mut bind: impl AsyncFnMut() -> std::io::Result<T>) -> std::io::Result<T> {
    let start = tokio::time::Instant::now();
    loop {
        let bound = bind().await;
        let timeout = if CLOSING.load(Ordering::Acquire) > 0 {
            CLOSING_TIMEOUT
        } else {
            BIND_TIMEOUT
        };
        match bound {
            Err(error)
                if error.kind() == std::io::ErrorKind::AddrInUse && start.elapsed() < timeout =>
            {
                tokio::time::sleep(BIND_INTERVAL).await;
            }
            bound => return bound,
        }
    }
}

async fn listen(
    server: Server,
    addresses: Addresses,
    credentials: &Credentials,
) -> Result<Listening, Failure> {
    let config = server.quic_config(credentials.server_config(false))?;
    let endpoint = bind(async || {
        QuicEndpoint::server(
            config.clone(),
            addresses.quic,
            addresses.udp_proxies.iter().copied(),
        )
    })
    .await?;
    let udp = endpoint.endpoint().local_addr()?.port();
    if !addresses.tcp {
        return Ok(Listening {
            server,
            endpoint,
            tcp: None,
            ports: (udp, None),
        });
    }
    let ip = addresses.quic.ip();
    let listener = if let Some(port) = addresses.tcp_port {
        bind(async || tcp::bind((ip, port).into())).await?
    } else {
        match tcp::bind((ip, udp).into()) {
            // Nobody asked for that port in particular.
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                tcp::bind((ip, 0).into())?
            }
            bound => bound?,
        }
    };
    let ports = (udp, Some(listener.local_addr()?.port()));
    let tls = server.tcp_tls_config(credentials.server_config(true));
    let tcp = TcpFallback::new(listener, tls).with_trusted_proxies(addresses.tcp_proxies);
    Ok(Listening {
        server,
        endpoint,
        tcp: Some(tcp),
        ports,
    })
}

/// What the server presents: `{fixed, [Certificate], Key}`, `{development, Certificate}` or
/// `{resolver, Acme}`.
fn credentials(term: Term<'_>, owner: LocalPid) -> NifResult<Result<Credentials, Failure>> {
    if let Ok((kind, certificates, key)) = term.decode::<(Atom, Vec<Term<'_>>, Term<'_>)>() {
        if kind != atoms::fixed() {
            return Err(Error::BadArg);
        }
        let key = certified_key(certificates, key)?;
        return Ok(key.map(|key| Credentials::Fixed(Arc::new(key))));
    }
    let (kind, value): (Atom, Term<'_>) = term.decode()?;
    Ok(Ok(if kind == atoms::development() {
        let certificate: ResourceArc<Development> = value.decode()?;
        Credentials::Development(certificate.0.clone())
    } else if kind == atoms::resolver() {
        Credentials::Resolver {
            owner,
            acme: value.decode()?,
        }
    } else {
        return Err(Error::BadArg);
    }))
}

/// Starts a server that the calling process owns, which hears `{trevrpc_nif, stopped, Reason}` once
/// it ends. The dispatchers and the processes that wait for calls get `closed` then, whether or not the
/// owner still runs. `processes` are the dispatchers, and the processes that emit telemetry, if any.
#[rustler::nif(schedule = "DirtyIo")]
fn server_start<'a>(
    env: Env<'a>,
    options: Term<'a>,
    presented: Term<'a>,
    routes: Vec<Route<'a>>,
    processes: (Vec<LocalPid>, Vec<LocalPid>),
) -> NifResult<Term<'a>> {
    let owner = env.pid();
    let (dispatchers, telemetry) = processes;
    let dispatchers = Dispatchers::new(dispatchers);
    let credentials = match credentials(presented, owner)? {
        Ok(credentials) => credentials,
        Err(error) => return Ok(env.error_tuple(error)),
    };
    let mut settings = server_options(options, owner)?;
    if let Credentials::Development(certificate) = &credentials {
        settings = settings.with_development_certificate(Some(certificate.clone()));
    }
    if option(options, atoms::http_fallback())?.unwrap_or(false) {
        let fallback = Fallback(Arc::clone(&dispatchers));
        settings = settings.with_http_fallback(Some(HttpFallback::new(fallback)));
    }
    let mut server = Server::new();
    server.set_options(settings);
    if option(options, atoms::authorizer())?.unwrap_or(false) {
        server.set_authorizer(ErlangAuthorizer(Arc::clone(&dispatchers)));
    }
    if option(options, atoms::interceptors())?.unwrap_or(false) {
        server.add_interceptor(Finishes(Arc::clone(&dispatchers)));
    }
    if !telemetry.is_empty() {
        server.set_metrics(Telemetry(telemetry));
    }
    for (index, route) in (1..).zip(routes) {
        register(&mut server, &dispatchers, index, route)?;
    }
    let listening = runtime().block_on(listen(server, addresses(options)?, &credentials));
    let Listening {
        server,
        endpoint,
        tcp,
        ports: (udp_port, tcp_port),
    } = match listening {
        Ok(listening) => listening,
        Err(error) => return Ok(env.error_tuple(error)),
    };
    let (stop, stopped) = oneshot::channel();
    let running = ResourceArc::new(RunningServer {
        dispatchers: Arc::clone(&dispatchers),
        stop: Mutex::new(Some(stop)),
    });
    if running.monitor(Some(env), &owner).is_none() {
        running.stop();
    }
    runtime().spawn(async move {
        let closing = OnceLock::new();
        let shutdown = async {
            let _ = stopped.await;
            closing.get_or_init(Closing::new);
        };
        let socket = endpoint.socket();
        let result = match tcp {
            Some(tcp) => server.serve_with_tcp(endpoint, tcp, shutdown).await,
            None => server.serve_with_shutdown(endpoint, shutdown).await,
        };
        let closing = closing.into_inner().unwrap_or_else(Closing::new);
        let closed = runtime().spawn(async move {
            socket.closed().await;
            drop(closing);
        });
        // The next server may take the port.
        let _ = tokio::time::timeout(SOCKET_TIMEOUT, closed).await;
        dispatchers.close();
        send(owner, |env| {
            let reason = result.map_or_else(
                |error| binary(env, error.to_string().as_bytes()),
                |()| atoms::ok().encode(env),
            );
            (atoms::trevrpc_nif(), atoms::stopped(), reason).encode(env)
        });
    });
    let tcp_port = optional_term(env, tcp_port, |env, port| port.encode(env));
    Ok((atoms::ok(), running, udp_port, tcp_port).encode(env))
}

/// Checks compression settings, as starting a server or a channel with them does.
#[rustler::nif(schedule = "DirtyCpu")]
fn compression_check<'a>(env: Env<'a>, settings: Term<'a>) -> NifResult<Term<'a>> {
    Ok(match compression(settings)?.check() {
        Ok(()) => atoms::ok().encode(env),
        Err(error) => env.error_tuple(binary(env, error.into_status().message().as_bytes())),
    })
}

#[rustler::nif]
fn server_stop(server: ResourceArc<RunningServer>) -> Atom {
    server.stop();
    atoms::ok()
}

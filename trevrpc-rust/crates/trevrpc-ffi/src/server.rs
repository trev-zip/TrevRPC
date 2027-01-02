//! The C ABI of servers.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use trevrpc::server::{
    AddressValidation, DevelopmentCertificate, ServerOptions, WebTransportAdmission,
};
use trevrpc::tcp::IpPrefix;
use trevrpc::{Code, Detail, Metadata, Priority, Status};
use trevrpc_binding::{
    Certificates, ClientAuth, Listen, Presented, Reported, TcpPort, certificate_is_for,
};

use crate::serving::{Route, ServeOptions, Settings};
use crate::{
    TREVRPC_UNKNOWN, TrevrpcBytes, TrevrpcDictionary, TrevrpcMetadata, TrevrpcMethod, TrevrpcQueue,
    TrevrpcResult, TrevrpcStats, address, array, compression, congestion_control, count, free,
    guard, kind_number, nanoseconds, priority, queue_ref, read_metadata, texts, transport_number,
};

/// As a timeout or a limit of a server, that there is none.
pub const TREVRPC_NONE: u32 = u32::MAX;

/// How many bytes the SHA-256 hash of a certificate has.
pub const TREVRPC_HASH_LEN: usize = 32;

/// A self-signed certificate for local development, which replaces itself before it expires. Browsers
/// take it by its hash, and other clients as a root.
pub struct TrevrpcDevelopmentCertificate(DevelopmentCertificate);

/// A method that a server takes calls of. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcRoute {
    /// The server keeps what it needs of it.
    pub method: *const TrevrpcMethod,
    /// Nonzero for responses to have the priority below among those of their connection, unless the
    /// client gave the call one.
    pub has_priority: u32,
    /// From 0, the most urgent, to 7.
    pub urgency: u32,
    /// Nonzero to share the connection with other calls as urgent instead of taking turns.
    pub incremental: u32,
    /// Returned in the events of the calls.
    pub user_data: u64,
}

/// The certificate of a server for the clients that ask for one server name.
#[repr(C)]
pub struct TrevrpcNamedCertificate {
    /// A DNS name, or one such as `*.example.com` for all names with one label in place of the `*` that
    /// have no certificate of their own.
    pub server_name: TrevrpcBytes,
    /// The certificate and those that signed it, and the private key, in PEM.
    pub certificate: TrevrpcBytes,
    pub private_key: TrevrpcBytes,
}

/// How to serve. Zero every field that is not set. As a timeout or a limit, `TREVRPC_NONE` is none,
/// and 0 the default.
#[repr(C)]
pub struct TrevrpcServerOptions {
    /// The IP address to listen on, or empty for all of the machine's.
    pub address: TrevrpcBytes,
    /// The UDP port, or 0 for one that is free.
    pub port: u32,
    /// The TCP port, for clients whose network blocks UDP, or 0 for the UDP port's number. If `port`
    /// is 0 too, it is another one when that is in use.
    pub tcp_port: u32,
    /// Nonzero to not listen on TCP.
    pub no_tcp: u32,
    /// The certificate and those that signed it, and the private key, in PEM, for all clients but those
    /// that ask for a name that has another one.
    pub certificate: TrevrpcBytes,
    pub private_key: TrevrpcBytes,
    /// The certificates for other server names.
    pub named_certificates: *const TrevrpcNamedCertificate,
    pub named_certificates_len: usize,
    /// Nonzero to start also when there are none of these, such as for an ACME client to get the first
    /// certificate (see `trevrpc_server_set_challenge`). No client can connect until
    /// `trevrpc_server_set_certificate`.
    pub certificate_later: u32,
    /// Or a certificate for local development, of which the server keeps what it needs.
    pub development_certificate: *const TrevrpcDevelopmentCertificate,
    /// Nonzero to ask clients for a certificate that one of `client_authorities` issued, on both ports,
    /// and to refuse those with another or without one.
    pub verify_clients: u32,
    /// The certificates of these authorities, in PEM. Without any, or an invalid one, the server does not
    /// start, nor with these without `verify_clients`.
    pub client_authorities: TrevrpcBytes,
    /// Nonzero to let in clients without a certificate. `trevrpc_call_client_certificate` tells them apart.
    pub optional_client_certificates: u32,
    pub routes: *const TrevrpcRoute,
    pub routes_len: usize,
    /// The queues that take the calls, so that each thread of a program can handle its share, or none
    /// for the queue that starts the server. A call goes to the queue with the least events to poll,
    /// then with the least calls to answer, and in turns where that is the same. A queue that is freed
    /// takes no more.
    pub queues: *const *const TrevrpcQueue,
    pub queues_len: usize,
    /// Nonzero to take calls over WebTransport and WebSocket, for browsers.
    pub web_transport: u32,
    /// The path that browsers call at, or empty for `/trevrpc`.
    pub http_path: TrevrpcBytes,
    /// The origins whose pages may call, such as `https://example.com`, besides the server's own.
    pub allowed_origins: *const TrevrpcBytes,
    pub allowed_origins_len: usize,
    /// Nonzero for the pages of every origin to.
    pub allow_any_origin: u32,
    /// Nonzero to take calls of methods that allow it from clients that reconnect, before the
    /// connection is up. Somebody on the path can repeat them.
    pub early_data: u32,
    /// The most bytes of a message, or 0 for the default, 4 MiB.
    pub max_message_size: usize,
    /// The most connections at a time. The default is 256.
    pub max_connections: u32,
    /// The most calls of a connection at a time. The default is 64.
    pub max_calls_per_connection: u32,
    /// The most calls at a time. The default is 1024.
    pub max_calls: u32,
    /// The most request messages of a call. The default is none.
    pub max_call_messages: u32,
    /// The most bytes of all request messages of a call. The default is none.
    pub max_call_bytes: u32,
    /// How long a client may take to send the start of a call. The default is 10 seconds.
    pub request_timeout_ms: u32,
    /// How long a streaming call may go without a request while its handler waits for one, which
    /// `trevrpc_call_await` says, and, if it streams responses, without a response. It then fails as
    /// `UNAVAILABLE` (14). The default is none.
    pub stream_idle_timeout_ms: u32,
    /// How long a connection hears nothing of its client before it counts as lost. The default is 30
    /// seconds.
    pub idle_timeout_ms: u32,
    /// How long stopping waits for connections to close. The default is 30 seconds.
    pub shutdown_timeout_ms: u32,
    /// How long sent data may go unacknowledged on TCP before the connection counts as lost. The
    /// default is `idle_timeout_ms`.
    pub tcp_user_timeout_ms: u32,
    /// Nonzero to take HTTP requests for names that the certificate is not for.
    pub no_misdirected_request_check: u32,
    /// Nonzero to take the HTTP requests that are no calls, such as those of a browser for a web page,
    /// over HTTP/3, HTTP/2 and HTTP/1.1. They arrive as `HTTP_REQUEST` events, in the same
    /// queues as the calls. Otherwise the server has no HTTP besides that of `web_transport`.
    pub http_requests: u32,
    /// After how many attempts to connect in a second the next clients must prove their address
    /// first, which takes a round trip and keeps a flood of made-up addresses out, or 0 for never.
    pub address_validation_rate: u32,
    /// Nonzero for every client to have to.
    pub validate_all_addresses: u32,
    /// The networks, such as `10.0.0.0/8`, of the load balancers that say with the PROXY protocol
    /// whom they speak for.
    pub trusted_udp_proxies: *const TrevrpcBytes,
    pub trusted_udp_proxies_len: usize,
    pub trusted_tcp_proxies: *const TrevrpcBytes,
    pub trusted_tcp_proxies_len: usize,
    /// A `TrevrpcCongestionControl`.
    pub congestion_control: u32,
    /// Nonzero to not let clients keep backup paths open on a QUIC connection, with which their calls
    /// go on when the network they use fails.
    pub no_multipath: u32,
    /// The zstd level of the messages that methods compress, or 0 for the default, 1.
    pub compression_level: i32,
    /// Nonzero to not compress the fields that the schema marks for it.
    pub no_field_compression: u32,
    pub dictionaries: *const TrevrpcDictionary,
    pub dictionaries_len: usize,
    /// The most bytes that calls whose streams are compressed keep for that, or 0 for the default.
    pub stream_compression_memory: usize,
    /// Nonzero for the application to authorize every call before the server looks up its method, so
    /// that callers it refuses cannot tell which methods there are. A `CALL_AUTHORIZE` event asks it
    /// to, in the queue that the call then goes on in. A client may send a call again whose
    /// compression the server does not take, which is authorized again.
    pub authorize: u32,
    /// Nonzero for a `CALL_STARTED` event of every call, in the queue that starts the server, for
    /// metrics. It costs some time for each call.
    pub report_starts: u32,
    /// The same for a `CALL_FINISHED` event.
    pub report_ends: u32,
    /// Returned in the server's events.
    pub user_data: u64,
}

/// What is known of a call to a server.
#[repr(C)]
pub struct TrevrpcCallInfo {
    /// A `TrevrpcTransport`.
    pub transport: u32,
    /// The client's IP address: the first 4 bytes, or all 16 of an IPv6 one, as `address_len` says,
    /// which is 0 if it is not known.
    pub address: [u8; 16],
    pub address_len: u32,
    pub port: u32,
    /// Nonzero if somebody on the path may have repeated the call, as it came before the connection
    /// was up.
    pub early_data: u32,
    /// Nonzero if the client gave the call the priority below, or changed it to that.
    pub has_priority: u32,
    pub urgency: u32,
    pub incremental: u32,
    /// The nanoseconds until the call's deadline, or `TREVRPC_UNKNOWN` if it has none.
    pub time_left: u64,
    /// The `TrevrpcMethodKind` that the client called the method as.
    pub kind: u32,
}

/// How many requests of a call to a server that streams them arrived in which way so far. One may count
/// more than once.
#[repr(C)]
pub struct TrevrpcRequestsReceived {
    /// As datagrams.
    pub datagrams: u64,
    /// On streams of their own.
    pub message_streams: u64,
    /// Compressed against the earlier ones of the call.
    pub stream_compressed: u64,
    /// With field compression. These count as `stream_compressed` too.
    pub field_compressed: u64,
    /// Compressed on their own, without a dictionary and with one.
    pub plain_compressed: u64,
    pub dictionary_compressed: u64,
}

/// How a call to a server ends. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcCallEnd {
    /// 0 for success, or the status code, numbered as gRPC's.
    pub code: u32,
    /// The status message, in UTF-8, of a failure.
    pub text: TrevrpcBytes,
    /// The encoded response of a unary or client-streaming call that succeeds, or the last part of the
    /// body of an HTTP response.
    pub message: TrevrpcBytes,
    /// The metadata of the status, which an HTTP response has not.
    pub trailers: *const TrevrpcMetadata,
    pub trailers_len: usize,
    /// The details of the status, of a failure.
    pub details: *const TrevrpcMetadata,
    pub details_len: usize,
}

/// Sets a timeout or limit of a server, or that it has none.
type With<T> = fn(ServerOptions, Option<T>) -> ServerOptions;

/// Sets the timeouts or limits in `values` that are not the default, which `convert` makes of numbers.
fn with_bounds<T, const N: usize>(
    server: ServerOptions,
    convert: impl Fn(u32) -> T,
    values: [(u32, With<T>); N],
) -> ServerOptions {
    values
        .into_iter()
        .filter(|(value, _)| *value != 0)
        .fold(server, |server, (value, with)| {
            with(server, (value != TREVRPC_NONE).then(|| convert(value)))
        })
}

fn port(value: u32) -> Result<u16, TrevrpcResult> {
    u16::try_from(value).map_err(|_| TrevrpcResult::InvalidArgument)
}

/// The networks in `prefixes`.
fn networks(prefixes: Vec<String>) -> Result<Vec<IpPrefix>, Status> {
    let network = |prefix: String| {
        prefix.parse().map_err(|_| {
            Status::invalid_argument(format!("{prefix:?} is not a network such as 10.0.0.0/8"))
        })
    };
    prefixes.into_iter().map(network).collect()
}

/// The text and lists of a server's options.
struct Strings {
    address: String,
    http_path: String,
    origins: Vec<String>,
    udp_proxies: Vec<String>,
    tcp_proxies: Vec<String>,
}

/// The limits and timeouts of a server, and what it takes.
fn server_options(options: &TrevrpcServerOptions) -> Result<ServerOptions, TrevrpcResult> {
    let mut server = ServerOptions::new()
        .with_congestion_control(congestion_control(options.congestion_control)?)
        .with_field_compression(options.no_field_compression == 0)
        .with_early_data(options.early_data != 0)
        .with_multipath(options.no_multipath == 0)
        .with_webtransport_enabled(options.web_transport != 0)
        .with_misdirected_request_check(options.no_misdirected_request_check == 0);
    if options.max_message_size != 0 {
        server = server.with_max_frame_size(options.max_message_size);
    }
    if options.stream_compression_memory != 0 {
        server = server.with_stream_compression_memory(options.stream_compression_memory);
    }
    server = with_bounds(
        server,
        count,
        [
            (
                options.max_connections,
                ServerOptions::with_max_concurrent_connections,
            ),
            (
                options.max_calls_per_connection,
                ServerOptions::with_max_concurrent_streams_per_connection,
            ),
            (
                options.max_calls,
                ServerOptions::with_max_concurrent_requests,
            ),
            (
                options.max_call_messages,
                ServerOptions::with_max_stream_messages,
            ),
            (
                options.max_call_bytes,
                ServerOptions::with_max_stream_body_size,
            ),
        ],
    );
    server = with_bounds(
        server,
        |milliseconds| Duration::from_millis(milliseconds.into()),
        [
            (
                options.request_timeout_ms,
                ServerOptions::with_initial_request_timeout,
            ),
            (
                options.stream_idle_timeout_ms,
                ServerOptions::with_stream_idle_timeout,
            ),
            (
                options.idle_timeout_ms,
                ServerOptions::with_connection_idle_timeout,
            ),
            (
                options.shutdown_timeout_ms,
                ServerOptions::with_graceful_shutdown_timeout,
            ),
            (
                options.tcp_user_timeout_ms,
                ServerOptions::with_tcp_user_timeout,
            ),
        ],
    );
    if options.validate_all_addresses != 0 {
        server = server.with_address_validation(AddressValidation::Always);
    } else if let Some(rate) = NonZeroU32::new(options.address_validation_rate) {
        server = server.with_address_validation(AddressValidation::AboveRate(rate));
    }
    Ok(server)
}

/// What a server is, or what is wrong with it.
fn settings(
    mut server: ServerOptions,
    options: &TrevrpcServerOptions,
    strings: Strings,
    (udp_port, tcp): (u16, TcpPort),
    presented: Result<Presented, Status>,
    clients: Result<ClientAuth, Status>,
) -> Result<Settings, Status> {
    let (presented, clients) = (presented?, clients?);
    if let Presented::Development(certificate) = &presented {
        server = server.with_development_certificate(Some(certificate.clone()));
    }
    if !strings.http_path.is_empty() {
        server = server.with_http_path(strings.http_path);
    }
    if options.web_transport != 0 {
        let admission = if options.allow_any_origin == 0 {
            WebTransportAdmission::same_origin(strings.origins)
                .map_err(trevrpc::Error::into_status)?
        } else {
            WebTransportAdmission::new(|_| true)
        };
        server = server.with_webtransport_admission(Some(admission));
    }
    let ip = if strings.address.is_empty() {
        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
    } else {
        strings.address.parse().map_err(|_| {
            Status::invalid_argument(format!("{:?} is not an IP address", strings.address))
        })?
    };
    Ok(Settings {
        options: server,
        http_requests: options.http_requests != 0,
        presented,
        clients,
        listen: Listen {
            address: SocketAddr::new(ip, udp_port),
            tcp,
            udp_proxies: networks(strings.udp_proxies)?,
            tcp_proxies: networks(strings.tcp_proxies)?,
            bind_timeout: Duration::ZERO,
        },
    })
}

/// The certificates that a server presents, or what is wrong with them.
///
/// # Safety
///
/// The bytes of all of them are valid.
unsafe fn certificates(
    certificate: TrevrpcBytes,
    private_key: TrevrpcBytes,
    named: &[TrevrpcNamedCertificate],
) -> Result<Result<Certificates, Status>, TrevrpcResult> {
    // SAFETY: the caller's.
    let (chain, key) = unsafe { (certificate.as_slice()?, private_key.as_slice()?) };
    if chain.is_empty() || key.is_empty() {
        return Ok(Err(Status::invalid_argument(
            "a server needs a certificate and its private key",
        )));
    }
    let mut certificates = Certificates::new(chain, key);
    for named in named {
        // SAFETY: the caller's.
        let (name, chain, key) = unsafe {
            (
                named.server_name.to_text()?,
                named.certificate.as_slice()?,
                named.private_key.as_slice()?,
            )
        };
        certificates = certificates.and_then(|others| others.with_name(&name, chain, key));
    }
    Ok(certificates)
}

/// Which clients a server lets in, or what is wrong with that.
fn clients(options: &TrevrpcServerOptions, authorities: &[u8]) -> Result<ClientAuth, Status> {
    if options.verify_clients != 0 {
        return ClientAuth::new([authorities], options.optional_client_certificates == 0);
    }
    if authorities.is_empty() && options.optional_client_certificates == 0 {
        return Ok(ClientAuth::default());
    }
    // Rather than to let in everyone.
    Err(Status::invalid_argument(
        "client_authorities and optional_client_certificates need verify_clients",
    ))
}

/// What a server is started with.
///
/// # Safety
///
/// What `options` points to is valid.
unsafe fn serve_options(options: &TrevrpcServerOptions) -> Result<ServeOptions, TrevrpcResult> {
    // SAFETY: the caller's.
    let (strings, compression, routes, queues, named, authorities, development) = unsafe {
        let strings = Strings {
            address: options.address.to_text()?,
            http_path: options.http_path.to_text()?,
            origins: texts(options.allowed_origins, options.allowed_origins_len)?,
            udp_proxies: texts(options.trusted_udp_proxies, options.trusted_udp_proxies_len)?,
            tcp_proxies: texts(options.trusted_tcp_proxies, options.trusted_tcp_proxies_len)?,
        };
        (
            strings,
            compression(
                options.compression_level,
                options.dictionaries,
                options.dictionaries_len,
            )?,
            array(options.routes, options.routes_len)?,
            array(options.queues, options.queues_len)?,
            array(options.named_certificates, options.named_certificates_len)?,
            options.client_authorities.as_slice()?,
            options.development_certificate.as_ref(),
        )
    };
    let routes = routes.iter().map(|route| {
        // SAFETY: the caller's.
        let method = unsafe { route.method.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        Ok(Route {
            method: Arc::clone(&method.0),
            priority: priority(route.has_priority, route.urgency, route.incremental)?,
            user_data: route.user_data,
        })
    });
    let queues = queues.iter().map(|queue| {
        // SAFETY: the caller's.
        unsafe { queue_ref(*queue) }.map(|queue| Arc::clone(&queue.shared))
    });
    let (udp_port, tcp_port) = (port(options.port)?, port(options.tcp_port)?);
    let tcp = match (options.no_tcp, tcp_port) {
        (0, 0) if udp_port == 0 => TcpPort::SameOrAny,
        (0, 0) => TcpPort::Same,
        (0, port) => TcpPort::Port(port),
        _ => TcpPort::None,
    };
    let presented = match development {
        Some(certificate) => Ok(Presented::Development(certificate.0.clone())),
        None if options.certificate_later != 0
            && options.certificate.len == 0
            && options.private_key.len == 0
            && named.is_empty() =>
        {
            Ok(Presented::Identity(Arc::default()))
        }
        None => {
            // SAFETY: the caller's.
            unsafe { certificates(options.certificate, options.private_key, named) }?
                .map(|certificates| Presented::Identity(Arc::new(certificates.into())))
        }
    };
    let clients = clients(options, authorities);
    let server = server_options(options)?.with_compression(compression);
    Ok(ServeOptions {
        routes: routes.collect::<Result<_, TrevrpcResult>>()?,
        queues: queues.collect::<Result<_, TrevrpcResult>>()?,
        settings: settings(
            server,
            options,
            strings,
            (udp_port, tcp),
            presented,
            clients,
        ),
        authorize: options.authorize != 0,
        reported: Reported {
            starts: options.report_starts != 0,
            ends: options.report_ends != 0,
        },
        user_data: options.user_data,
    })
}

/// Makes a certificate for local development, for the DNS names and IP addresses in `hosts`, or for
/// `localhost`, `127.0.0.1` and `::1` without any, and writes it to `certificate`.
///
/// # Safety
///
/// `hosts` points to `len` texts whose bytes are valid, and `certificate` has room for a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_development_certificate_new(
    hosts: *const TrevrpcBytes,
    len: usize,
    certificate: *mut *mut TrevrpcDevelopmentCertificate,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let hosts = unsafe { texts(hosts, len) }?;
        if certificate.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let made =
            DevelopmentCertificate::for_hosts(hosts).map_err(|_| TrevrpcResult::InvalidArgument)?;
        let made = Box::new(TrevrpcDevelopmentCertificate(made));
        // SAFETY: the caller's; it is not null.
        unsafe { certificate.write(Box::into_raw(made)) };
        Ok(())
    })
}

/// Writes up to `capacity` bytes of the current certificate and the next one, in PEM, to `pem`, and
/// how many they are to `len`. Clients trust them as roots.
///
/// # Safety
///
/// `certificate` came from `trevrpc_development_certificate_new` and is not freed. `pem` has room for
/// `capacity` bytes, and `len` for a number.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_development_certificate_pem(
    certificate: *const TrevrpcDevelopmentCertificate,
    pem: *mut u8,
    capacity: usize,
    len: *mut usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let certificate = unsafe { certificate.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        let text = certificate.0.pem().map_err(|_| TrevrpcResult::Internal)?;
        // SAFETY: the caller's.
        unsafe { copy_bytes(text.as_bytes(), pem, capacity, len) }
    })
}

/// Writes the SHA-256 hashes of the current certificate and the next one, of `TREVRPC_HASH_LEN` bytes
/// each, to `hashes`, for the `serverCertificateHashes` of browsers.
///
/// # Safety
///
/// `certificate` came from `trevrpc_development_certificate_new` and is not freed. `hashes` has room
/// for both.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_development_certificate_hashes(
    certificate: *const TrevrpcDevelopmentCertificate,
    hashes: *mut u8,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let certificate = unsafe { certificate.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        if hashes.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let both: [[u8; TREVRPC_HASH_LEN]; 2] = certificate
            .0
            .hashes()
            .map_err(|_| TrevrpcResult::Internal)?;
        let both = both.as_flattened();
        // SAFETY: the caller's; it is not null.
        unsafe { ptr::copy_nonoverlapping(both.as_ptr(), hashes, both.len()) };
        Ok(())
    })
}

/// Frees a development certificate. Servers that present it go on.
///
/// # Safety
///
/// `certificate` is null, or came from `trevrpc_development_certificate_new` and no other function is
/// using it, or uses it afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_development_certificate_free(
    certificate: *mut TrevrpcDevelopmentCertificate,
) {
    // SAFETY: the caller's.
    unsafe { free(certificate) }
}

/// Starts a server, and writes its handle to `server`. A `SERVER_LISTENING` or `SERVER_STOPPED` event
/// follows, the latter also when something is wrong with the certificate, an address or a route, as
/// its `text` says.
///
/// # Safety
///
/// `queue`, and those in `options`, came from `trevrpc_queue_new`, of the same runtime, and are not
/// freed. `options` points to options, and what it points to is valid. `server` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_start(
    queue: *const TrevrpcQueue,
    options: *const TrevrpcServerOptions,
    server: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        if server.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        // SAFETY: the caller's.
        let handle = queue.serve(unsafe { serve_options(options) }?);
        // SAFETY: the caller's; it is not null.
        unsafe { server.write(handle) };
        Ok(())
    })
}

/// Writes the ports of a server that listens to `udp` and `tcp`, each of which may be null. The TCP one
/// is 0 if there is none.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `udp` and `tcp` are null or have room for a
/// number.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_ports(
    queue: *const TrevrpcQueue,
    server: u64,
    udp: *mut u32,
    tcp: *mut u32,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let ports = unsafe { queue_ref(queue) }?.ports(server)?;
        // SAFETY: the caller's.
        let (udp, tcp) = unsafe { (udp.as_mut(), tcp.as_mut()) };
        if let Some(udp) = udp {
            *udp = ports.udp.into();
        }
        if let Some(tcp) = tcp {
            *tcp = ports.tcp.unwrap_or(0).into();
        }
        Ok(())
    })
}

/// Has a server present other certificates, in PEM, to the clients that connect from now on, such as
/// when one is renewed. They take the place of all that it has, also of those for server names, of which
/// `named` has the `named_len` new ones. With `INVALID_ARGUMENT` it keeps those it has. The challenges
/// stay.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. The bytes of `certificate` and
/// `private_key` are valid. `named` points to `named_len` certificates, unless it is null, whose bytes
/// are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_set_certificate(
    queue: *const TrevrpcQueue,
    server: u64,
    certificate: TrevrpcBytes,
    private_key: TrevrpcBytes,
    named: *const TrevrpcNamedCertificate,
    named_len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, certificates) = unsafe {
            (
                queue_ref(queue)?,
                certificates(certificate, private_key, array(named, named_len)?)?,
            )
        };
        queue.set_certificates(server, certificates)
    })
}

/// Has a server that listens answer the TLS-ALPN-01 challenges (RFC 8737) of an ACME certificate
/// authority for `server_name`, a DNS name, with this certificate, in PEM, which an ACME client makes.
/// It does so until `trevrpc_server_remove_challenge` or another certificate for the name. Only
/// connections over TCP that offer the protocol of these challenges, `acme-tls/1`, and no other see it.
///
/// It returns `INVALID_ARGUMENT` also for a server that does not listen on TCP or has a development
/// certificate.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. The bytes of `server_name`, `certificate` and
/// `private_key` are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_set_challenge(
    queue: *const TrevrpcQueue,
    server: u64,
    server_name: TrevrpcBytes,
    certificate: TrevrpcBytes,
    private_key: TrevrpcBytes,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, name, certificate, key) = unsafe {
            (
                queue_ref(queue)?,
                server_name.to_text()?,
                certificate.as_slice()?,
                private_key.as_slice()?,
            )
        };
        queue.set_challenge(server, &name, certificate, key)
    })
}

/// Has a server fail the challenges for `server_name` again, as it does for every name that
/// `trevrpc_server_set_challenge` did not name.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. The bytes of `server_name` are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_remove_challenge(
    queue: *const TrevrpcQueue,
    server: u64,
    server_name: TrevrpcBytes,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, name) = unsafe { (queue_ref(queue)?, server_name.to_text()?) };
        queue.remove_challenge(server, &name)
    })
}

/// Stops a server, which cancels its calls and HTTP requests, and tells its clients. A `SERVER_STOPPED`
/// event follows once its ports are free.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_server_stop(
    queue: *const TrevrpcQueue,
    server: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| unsafe { queue_ref(queue) }?.stop_server(server))
}

/// Writes what is known of a call to a server, or of one that is to be authorized, to `info`.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `info` has room for it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_info(
    queue: *const TrevrpcQueue,
    call: u64,
    info: *mut TrevrpcCallInfo,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if info.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let caller = queue.caller(call)?;
        let (address, address_len, port) = address(caller.address);
        let read = TrevrpcCallInfo {
            transport: transport_number(caller.transport),
            address,
            address_len,
            port,
            early_data: caller.early_data.into(),
            has_priority: caller.priority.is_some().into(),
            urgency: caller
                .priority
                .map_or(0, |priority| priority.urgency().into()),
            incremental: caller.priority.is_some_and(Priority::incremental).into(),
            time_left: caller
                .time_left
                .map_or(TREVRPC_UNKNOWN, |left| nanoseconds(Some(left))),
            kind: kind_number(caller.kind),
        };
        // SAFETY: the caller's; it is not null.
        unsafe { info.write(read) };
        Ok(())
    })
}

/// Writes a certificate, in DER, of the client of a call to a server, of one that is to be authorized, or
/// of an HTTP request, to `certificate`, up to `capacity` bytes of it, and how many it has to `len`. The
/// one at `index` 0 is the client's own, and the others are what it sent along, such as those of
/// intermediate authorities. `len` is 0 after the last. There are only certificates that the server
/// verified, with `verify_clients`, and they stay the same.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `certificate` has room for `capacity` bytes,
/// and `len` for a number.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_client_certificate(
    queue: *const TrevrpcQueue,
    call: u64,
    index: usize,
    certificate: *mut u8,
    capacity: usize,
    len: *mut usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        let certificates = queue.client_certificates(call)?;
        let read = certificates.get(index).map_or(&[][..], AsRef::as_ref);
        // SAFETY: the caller's.
        unsafe { copy_bytes(read, certificate, capacity, len) }
    })
}

/// Returns 1 if a certificate, in DER, is for `name`, a DNS name or an IP address, by its subject
/// alternative names, and 0 otherwise, also for an invalid one. It verifies nothing: this tells apart the
/// clients whose certificates `trevrpc_call_client_certificate` gives.
///
/// # Safety
///
/// The bytes of `certificate` and `name` are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_certificate_is_for(
    certificate: TrevrpcBytes,
    name: TrevrpcBytes,
) -> u32 {
    let is_for = guard(|| {
        // SAFETY: the caller's.
        let (certificate, name) = unsafe { (certificate.as_slice()?, name.to_text()?) };
        if certificate_is_for(certificate, &name) {
            Ok(())
        } else {
            Err(TrevrpcResult::InvalidArgument)
        }
    });
    u32::from(is_for == TrevrpcResult::Ok)
}

/// Copies up to `capacity` of `bytes` to `to`, and writes how many they are to `len`.
///
/// # Safety
///
/// `to` has room for `capacity` bytes, and `len` for a number, unless they are null.
unsafe fn copy_bytes(
    bytes: &[u8],
    to: *mut u8,
    capacity: usize,
    len: *mut usize,
) -> Result<(), TrevrpcResult> {
    if len.is_null() || (to.is_null() && capacity != 0) {
        return Err(TrevrpcResult::InvalidArgument);
    }
    // SAFETY: the caller's; `len` is not null, nor is `to` if anything is copied.
    unsafe {
        len.write(bytes.len());
        if capacity != 0 {
            ptr::copy_nonoverlapping(bytes.as_ptr(), to, bytes.len().min(capacity));
        }
    }
    Ok(())
}

/// Reads what the transport knows about the connection of a call to a server into `stats`.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `stats` has room for them.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_stats(
    queue: *const TrevrpcQueue,
    call: u64,
    stats: *mut TrevrpcStats,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if stats.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let read = queue.incoming(call, |call| Ok(call.context().connection_stats()))?;
        // SAFETY: the caller's; it is not null.
        unsafe { stats.write(read.into()) };
        Ok(())
    })
}

/// Counts how the requests of a call to a server arrived into `received`, for tests and to see what the
/// settings of clients do.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `received` has room for the counts.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_requests_received(
    queue: *const TrevrpcQueue,
    call: u64,
    received: *mut TrevrpcRequestsReceived,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if received.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let read = queue.incoming(call, |call| {
            let context = call.context();
            Ok(TrevrpcRequestsReceived {
                datagrams: context.datagram_requests_received(),
                message_streams: context.message_stream_requests_received(),
                stream_compressed: context.stream_compressed_requests_received(),
                field_compressed: context.field_compressed_requests_received(),
                plain_compressed: context.plain_compressed_requests_received(),
                dictionary_compressed: context.dictionary_compressed_requests_received(),
            })
        })?;
        // SAFETY: the caller's; it is not null.
        unsafe { received.write(read) };
        Ok(())
    })
}

/// Says whether the handler of a call to a server waits for a request message. The call reads ahead of
/// the handler, so only this tells a client that is silent from one that waits for the handler:
/// `stream_idle_timeout_ms` counts for the requests while the handler waits, and never if nobody says so.
/// Without that option, this does nothing.
///
/// Call it with `waits` nonzero once the handler wants a message and `trevrpc_call_receive` had none. That
/// holds until the next message arrives, or until this is called with 0, by a handler that gives up. The
/// waits for one message add up. Once they took as long as the timeout, a `REQUESTS_ENDED` event says that
/// the requests failed.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_await(
    queue: *const TrevrpcQueue,
    call: u64,
    waits: u32,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        queue.incoming(call, |call| call.reports().set_awaited(waits != 0))
    })
}

/// Sends the response headers of a call to a server, once, before its first response. Those of a unary
/// or client-streaming one go with the response. Without this, a call has none.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `headers` points to `len` entries whose
/// bytes are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_send_headers(
    queue: *const TrevrpcQueue,
    call: u64,
    headers: *const TrevrpcMetadata,
    len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, headers) = unsafe { (queue_ref(queue)?, read_metadata(headers, len)?) };
        queue.incoming(call, |call| call.send_headers(headers))
    })
}

/// Answers an HTTP request with the head of a response: a status from 200 to 999, and headers, of which
/// several can have the same name. The body follows with `trevrpc_call_send` and `trevrpc_call_end`.
/// Returns `FINISHED` when the request has a head already, and `INVALID_ARGUMENT`, which sends nothing,
/// for what HTTP does not allow. A response with a body whose length is known should say so with
/// `content-length`, and one to `HEAD`, or with status 204 or 304, must have no body. Over HTTP/1.1,
/// such a request is over once the head went out, which `CALL_ENDED` says if `trevrpc_call_end` did not
/// come before, so call that right away.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `headers` points to `len` entries whose
/// bytes are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_http_respond(
    queue: *const TrevrpcQueue,
    request: u64,
    status: u32,
    headers: *const TrevrpcMetadata,
    len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, headers) = unsafe { (queue_ref(queue)?, http_headers(headers, len)?) };
        let status = u16::try_from(status)
            .ok()
            .and_then(|status| StatusCode::from_u16(status).ok())
            // The others announce a response, and are none.
            .filter(|status| !status.is_informational())
            .ok_or(TrevrpcResult::InvalidArgument)?;
        queue.respond_http(request, status, headers)
    })
}

/// The `len` headers at `entries`.
///
/// # Safety
///
/// `entries` points to `len` entries, unless it is null, whose bytes are valid.
unsafe fn http_headers(
    entries: *const TrevrpcMetadata,
    len: usize,
) -> Result<HeaderMap, TrevrpcResult> {
    let mut headers = HeaderMap::new();
    // SAFETY: the caller's.
    for entry in unsafe { array(entries, len) }? {
        // SAFETY: the caller's.
        let (name, value) = unsafe { (entry.key.as_slice()?, entry.value.as_slice()?) };
        let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name), HeaderValue::from_bytes(value))
        else {
            return Err(TrevrpcResult::InvalidArgument);
        };
        headers
            .try_append(name, value)
            .map_err(|_| TrevrpcResult::InvalidArgument)?;
    }
    Ok(headers)
}

/// Lets a call go on that a `CALL_AUTHORIZE` event asks to authorize. `CALL_RECEIVED` follows if the
/// server has its method, and `CALL_ENDED` otherwise. Leave the call alone until then. Returns `ENDED`
/// when the call ended before, which its `CALL_ENDED` event says too, and `FINISHED` when it was
/// accepted already.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_accept(
    queue: *const TrevrpcQueue,
    call: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| unsafe { queue_ref(queue) }?.accept(call))
}

/// Ends a call to a server, after the responses it took, and releases its handle: no event of the call
/// follows. Returns `ENDED` when the call ended before. Its `CALL_ENDED` event, which says how, then
/// still follows unless it came already, and releases the handle. `end` may be null for a success
/// without a message or metadata.
///
/// It ends the response of an HTTP request in the same way, with `message` as the last part of the body,
/// for which there is always room. With a `code` that is not 0, or without a head, the client gets
/// status 500, or, after the head, sees that the body was cut off.
///
/// This also refuses a call that a `CALL_AUTHORIZE` event asks to authorize. A success is an
/// `INVALID_ARGUMENT` then: `trevrpc_call_accept` lets it go on.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `end` is null or points to an end, and what
/// it points to is valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_end(
    queue: *const TrevrpcQueue,
    call: u64,
    end: *const TrevrpcCallEnd,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        // SAFETY: the caller's.
        let end = match unsafe { end.as_ref() } {
            // SAFETY: the caller's.
            Some(end) => unsafe { call_end(end) }?,
            None => Ok((Vec::new(), Metadata::new())),
        };
        queue.answer(call, end)
    })
}

/// What a call ends with.
///
/// # Safety
///
/// What `end` points to is valid.
unsafe fn call_end(
    end: &TrevrpcCallEnd,
) -> Result<Result<(Vec<u8>, Metadata), Status>, TrevrpcResult> {
    // SAFETY: the caller's.
    let (text, message, trailers, details) = unsafe {
        (
            end.text.to_text()?,
            end.message.as_slice()?,
            read_metadata(end.trailers, end.trailers_len)?,
            array(end.details, end.details_len)?,
        )
    };
    if end.code == 0 {
        return Ok(Ok((message.to_vec(), trailers)));
    }
    let details = details.iter().map(|detail| {
        // SAFETY: the caller's.
        let (name, value) = unsafe { (detail.key.to_text()?, detail.value.as_slice()?) };
        Ok(Detail::new(name, value))
    });
    let details = details.collect::<Result<Vec<_>, TrevrpcResult>>()?;
    Ok(Err(Status::new(Code::from_u32(end.code), text)
        .with_metadata(trailers)
        .with_details(details)))
}

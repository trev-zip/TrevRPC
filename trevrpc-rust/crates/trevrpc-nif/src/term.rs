//! Conversions between Erlang terms and the types of `trevrpc`, and messages to processes.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use bytes::Bytes;
use rustler::types::tuple::make_tuple;
use rustler::{
    Atom, Binary, Decoder, Encoder, Env, Error, LocalPid, MapIterator, NewBinary, NifResult,
    OwnedEnv, ResourceArc, Term,
};
use trevrpc::{
    ClientCertificates, Code, Compression, CongestionControl, ConnectionStats, Detail, Dictionary,
    MessageOptions, Metadata, Priority, Status, SupersedeFilter, TransportKind,
};
use trevrpc_binding::ListenError;
pub use trevrpc_binding::lock;

pub mod atoms {
    rustler::atoms! {
        trevrpc, trevrpc_nif,
        // Results.
        ok, error, eof, more, undefined, wait, closed, cancelled, ended, eaddrinuse, no_certificate,
        // Events.
        call, cancel, shutdown, authorize, finish, started, finished, admit, certificate, log, given_up,
        headers, opened, room, stopped, connected, failed, state, ready, connecting, request, body,
        // Transports.
        quic, qmux, webtransport, websocket, unknown,
        // What a server presents.
        fixed, development, resolver,
        // Options.
        ip, port, tcp, tcp_port, webtransport_admission, http_path,
        http_fallback, early_data, max_frame_size, max_connections, max_streams_per_connection,
        max_concurrent_requests, max_stream_messages, max_stream_body_size,
        initial_request_timeout, stream_idle_timeout, connection_idle_timeout,
        graceful_shutdown_timeout, stream_compression_memory, field_compression,
        tcp_user_timeout, misdirected_request_check, validate_all_addresses,
        address_validation_rate, trusted_tcp_proxies, trusted_udp_proxies, authorizer,
        interceptors, dictionaries, level, url, tcp_host, transport, server_name, connect_timeout,
        idle_timeout, fallback_delay, reprobe_interval, min_quic_connections,
        max_quic_connections, quic_connection_call_rate, quic_connection_byte_rate,
        quic_crowded_dial_wait, quic_connection_idle_timeout, connection_metadata, sessions,
        before_group, from_layer, infinity, auto, congestion_control, client_cacerts,
        client_certificate_required,
    }
}

/// Why a server or a channel could not start, as Erlang gets it.
pub enum Failure {
    AddrInUse,
    Other(String),
}

impl Encoder for Failure {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Self::AddrInUse => atoms::eaddrinuse().encode(env),
            Self::Other(message) => binary(env, message.as_bytes()),
        }
    }
}

impl From<std::io::Error> for Failure {
    fn from(error: std::io::Error) -> Self {
        if error.kind() == std::io::ErrorKind::AddrInUse {
            Self::AddrInUse
        } else {
            Self::Other(error.to_string())
        }
    }
}

impl From<ListenError> for Failure {
    fn from(error: ListenError) -> Self {
        match error {
            ListenError::Config(error) => error.into(),
            ListenError::Bind { error, .. } => error.into(),
        }
    }
}

impl From<trevrpc::Error> for Failure {
    fn from(error: trevrpc::Error) -> Self {
        Self::Other(error.to_string())
    }
}

impl From<Status> for Failure {
    fn from(status: Status) -> Self {
        Self::Other(status.message().to_owned())
    }
}

impl From<quinn::rustls::Error> for Failure {
    fn from(error: quinn::rustls::Error) -> Self {
        Self::Other(error.to_string())
    }
}

thread_local! {
    /// The environment the thread's messages are built in, kept because allocating one costs more
    /// than a small message.
    static ENV: RefCell<OwnedEnv> = RefCell::new(OwnedEnv::new());
}

/// Sends the message `build` makes to `pid`, from a thread of the runtime.
pub fn send(pid: LocalPid, build: impl for<'a> FnOnce(Env<'a>) -> Term<'a>) {
    ENV.with_borrow_mut(|env| {
        // It fails only when the process is gone.
        let _ = env.send_and_clear(&pid, build);
    });
}

pub fn binary<'a>(env: Env<'a>, data: &[u8]) -> Term<'a> {
    NewBinary::from_slice(env, data).into()
}

/// A list of binaries.
pub fn binaries<'a>(env: Env<'a>, messages: &[Bytes]) -> Term<'a> {
    let mut list = Term::list_new_empty(env);
    for message in messages.iter().rev() {
        list = list.list_prepend(binary(env, message));
    }
    list
}

/// The bytes of iodata.
pub fn iodata(term: Term<'_>) -> NifResult<Vec<u8>> {
    Ok(Binary::from_iolist(term)?.as_slice().to_vec())
}

pub fn text(term: Term<'_>) -> NifResult<String> {
    String::from_utf8(iodata(term)?).map_err(|_| Error::BadArg)
}

pub fn encode_metadata<'a>(env: Env<'a>, metadata: &Metadata) -> Term<'a> {
    let empty = Term::map_new(env);
    metadata.iter().fold(empty, |map, (key, value)| {
        map.map_put(binary(env, key.as_bytes()), binary(env, value))
            .unwrap_or(map)
    })
}

pub fn decode_metadata(term: Term<'_>) -> NifResult<Metadata> {
    MapIterator::new(term)
        .ok_or(Error::BadArg)?
        .map(|(key, value)| Ok((text(key)?, iodata(value)?)))
        .collect()
}

/// `{Code, Message, Metadata, Details}`, which `trevrpc_nif` turns into a status map.
pub fn encode_status<'a>(env: Env<'a>, status: &Status) -> Term<'a> {
    let details = status
        .details()
        .iter()
        .map(|detail| {
            (
                binary(env, detail.type_name().as_bytes()),
                binary(env, detail.value()),
            )
                .encode(env)
        })
        .collect::<Vec<_>>();
    (
        status.code().as_u32(),
        binary(env, status.message().as_bytes()),
        encode_metadata(env, status.metadata()),
        details,
    )
        .encode(env)
}

pub fn decode_status(term: Term<'_>) -> NifResult<Status> {
    let (code, message, metadata, details): (u32, Term<'_>, Term<'_>, Vec<(Term<'_>, Term<'_>)>) =
        term.decode()?;
    let details = details
        .into_iter()
        .map(|(name, value)| Ok(Detail::new(text(name)?, iodata(value)?)))
        .collect::<NifResult<Vec<_>>>()?;
    Ok(Status::new(Code::from_u32(code), text(message)?)
        .with_metadata(decode_metadata(metadata)?)
        .with_details(details))
}

pub fn encode_transport(transport: Option<TransportKind>) -> Atom {
    match transport {
        Some(TransportKind::Quic) => atoms::quic(),
        Some(TransportKind::Qmux) => atoms::qmux(),
        Some(TransportKind::WebTransport) => atoms::webtransport(),
        Some(TransportKind::WebSocket) => atoms::websocket(),
        _ => atoms::unknown(),
    }
}

pub fn encode_addr(env: Env<'_>, addr: SocketAddr) -> Term<'_> {
    fn tuple<'a, T: Encoder>(env: Env<'a>, values: &[T]) -> Term<'a> {
        let terms = values
            .iter()
            .map(|value| value.encode(env))
            .collect::<Vec<_>>();
        make_tuple(env, &terms)
    }
    let ip = match addr.ip() {
        IpAddr::V4(ip) => tuple(env, &ip.octets()),
        IpAddr::V6(ip) => tuple(env, &ip.segments()),
    };
    (ip, addr.port()).encode(env)
}

/// `{Transport, [SmoothedRtt, MinRtt, LatestRtt, RttVariation, CongestionWindow, BytesSent,
/// PacketsSent, BytesLost, PacketsLost]}`, with RTTs in microseconds, and `undefined` for what the
/// transport does not know.
pub fn encode_stats<'a>(env: Env<'a>, stats: &ConnectionStats) -> Term<'a> {
    let micros = |time: Option<Duration>| {
        time.map(|time| u64::try_from(time.as_micros()).unwrap_or(u64::MAX))
    };
    let fields = [
        micros(stats.smoothed_rtt),
        micros(stats.min_rtt),
        micros(stats.latest_rtt),
        micros(stats.rtt_variation),
        stats.congestion_window,
        stats.bytes_sent,
        stats.packets_sent,
        stats.bytes_lost,
        stats.packets_lost,
    ];
    let fields = fields
        .map(|field| optional_term(env, field, |env, field| field.encode(env)))
        .to_vec();
    (encode_transport(stats.transport), fields).encode(env)
}

/// The certificates of a client, which the binaries of [`encode_certificates`] point into.
struct Certificates(ClientCertificates);

#[rustler::resource_impl]
impl rustler::Resource for Certificates {}

/// The certificates of a client in DER, as a list of binaries. They are not copied: the terms refer to
/// the chain that the calls of the client's connection share.
pub fn encode_certificates<'a>(env: Env<'a>, certificates: &ClientCertificates) -> Term<'a> {
    let mut list = Term::list_new_empty(env);
    if certificates.is_empty() {
        return list;
    }
    let shared = ResourceArc::new(Certificates(certificates.clone()));
    for index in (0..certificates.len()).rev() {
        let binary = shared.make_binary(env, |Certificates(chain)| {
            chain.get(index).map_or(&[], |certificate| certificate)
        });
        list = list.list_prepend(binary);
    }
    list
}

/// A value, or `undefined`.
pub fn optional_term<'a, T>(
    env: Env<'a>,
    value: Option<T>,
    encode: impl FnOnce(Env<'a>, T) -> Term<'a>,
) -> Term<'a> {
    match value {
        Some(value) => encode(env, value),
        None => atoms::undefined().encode(env),
    }
}

/// `undefined`, or a value.
pub fn optional<'a, T: Decoder<'a>>(term: Term<'a>) -> NifResult<Option<T>> {
    if is(term, atoms::undefined()) {
        Ok(None)
    } else {
        term.decode().map(Some)
    }
}

pub fn is(term: Term<'_>, atom: Atom) -> bool {
    atom == term
}

/// An option of a map, `None` when it is absent.
pub fn option<'a, T: Decoder<'a>>(options: Term<'a>, name: Atom) -> NifResult<Option<T>> {
    options
        .map_get(name)
        .map_or(Ok(None), |value| value.decode().map(Some))
}

/// The congestion controller that the `congestion_control` option names, `cubic` or `bbr3`, or
/// `None` when it is absent.
pub fn congestion_control(options: Term<'_>) -> NifResult<Option<CongestionControl>> {
    option::<Term<'_>>(options, atoms::congestion_control())?
        .map(|name| {
            let name = name.atom_to_string().map_err(|_| Error::BadArg)?;
            name.parse().map_err(|_| Error::BadArg)
        })
        .transpose()
}

/// A limit: a number, or `infinity`, or `None` when it is absent.
#[expect(
    clippy::option_option,
    reason = "an absent limit is not a limit of none"
)]
pub fn limit<'a, T: Decoder<'a>>(options: Term<'a>, name: Atom) -> NifResult<Option<Option<T>>> {
    match options.map_get(name) {
        Err(_) => Ok(None),
        Ok(value) if is(value, atoms::infinity()) => Ok(Some(None)),
        Ok(value) => value.decode().map(|value| Some(Some(value))),
    }
}

/// A timeout in milliseconds, as [`limit`].
#[expect(
    clippy::option_option,
    reason = "an absent limit is not a limit of none"
)]
pub fn timeout(options: Term<'_>, name: Atom) -> NifResult<Option<Option<Duration>>> {
    let limit = limit::<u64>(options, name)?;
    Ok(limit.map(|limit| limit.map(Duration::from_millis)))
}

/// Dictionaries, as `[{Data, [Type]}]`, and a level.
pub fn compression(options: Term<'_>) -> NifResult<Compression> {
    let dictionaries: Vec<(Term<'_>, Vec<Term<'_>>)> =
        option(options, atoms::dictionaries())?.unwrap_or_default();
    let mut compression =
        Compression::new().with_level(option(options, atoms::level())?.unwrap_or_default());
    for (data, messages) in dictionaries {
        let messages = messages
            .into_iter()
            .map(text)
            .collect::<NifResult<Vec<_>>>()?;
        compression =
            compression.with_dictionary(Dictionary::new(iodata(data)?).with_messages(messages));
    }
    Ok(compression)
}

/// A priority as its urgency times two, plus one if it is incremental.
pub const fn encode_priority(priority: Priority) -> u8 {
    priority.urgency().saturating_mul(2) | if priority.incremental() { 1 } else { 0 }
}

pub const fn decode_priority(priority: u8) -> Priority {
    Priority::new(priority >> 1, priority & 1 == 1)
}

/// The tag `trevrpc_message_options` makes: `{Group, Layer, Urgency | undefined}`.
pub fn message_options(term: Term<'_>) -> NifResult<MessageOptions> {
    let (group, layer, urgency): (u64, u8, Term<'_>) = term.decode()?;
    let options = MessageOptions::new().with_group(group).with_layer(layer);
    Ok(match optional(urgency)? {
        Some(urgency) => options.with_urgency(urgency),
        None => options,
    })
}

pub fn supersede_filters(filters: Vec<(Atom, u64)>) -> NifResult<Vec<SupersedeFilter>> {
    filters
        .into_iter()
        .map(|(name, value)| {
            if name == atoms::before_group() {
                Ok(SupersedeFilter::before_group(value))
            } else if name == atoms::from_layer() {
                let layer = u8::try_from(value).map_err(|_| Error::BadArg)?;
                Ok(SupersedeFilter::from_layer(layer))
            } else {
                Err(Error::BadArg)
            }
        })
        .collect()
}

type Interned = HashMap<Box<[u8]>, &'static str>;

static INTERNED: RwLock<Option<Interned>> = RwLock::new(None);

/// A message type's name for as long as the VM runs, as `trevrpc` takes them, since generated Rust
/// code has them as literals. A program has only so many message types.
pub fn intern(term: Term<'_>) -> NifResult<&'static str> {
    let name: Binary<'_> = term.decode()?;
    let known = INTERNED
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .and_then(|names| names.get(name.as_slice()).copied());
    if let Some(known) = known {
        return Ok(known);
    }
    let text = std::str::from_utf8(name.as_slice()).map_err(|_| Error::BadArg)?;
    let mut names = INTERNED.write().unwrap_or_else(PoisonError::into_inner);
    Ok(names
        .get_or_insert_default()
        .entry(name.as_slice().into())
        .or_insert_with(|| Box::leak(text.into())))
}

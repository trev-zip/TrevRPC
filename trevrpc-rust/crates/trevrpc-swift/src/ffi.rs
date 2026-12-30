//! The C ABI. Its functions copy what they are given before they return, and never wait.
//!
//! Every object belongs to Swift until its `_free` function takes it back, and may be used from any
//! thread until then. A pointer or slice that a function returns lives as long as the object it
//! came from, unless the function says that it is Swift's.
#![allow(
    clippy::missing_safety_doc,
    reason = "every function wants the same: pointers from this ABI that are not freed, and slices \
              and options whose memory is valid"
)]

use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, ChannelConfig, TransportPolicy};
use trevrpc::codec::RawMessage;
use trevrpc::{
    CompressMessages, CompressStream, Compression, CongestionControl, Delivery, Detail, Dictionary,
    MessageOptions, MessageTiming, Metadata, MethodDelivery, Priority, RpcKind, Status,
    SupersedeFilter, TransportKind,
};
use trevrpc_binding::{
    Connect, Done, Event, Message, Method, Sent, Session, Stream, Taken, UnaryResult, Wire,
};

use crate::channel::{Client, Settings};
use crate::runtime::runtime;
use crate::tls::Trust;
use crate::waiter::{Waiter, Wake};

/// The version of this ABI, which `trv_abi_version` returns. It changes when a struct or a function
/// does.
pub const TRV_ABI_VERSION: u32 = 4;

/// A time, in nanoseconds, or a limit, that there is none of.
pub const TRV_NONE: u64 = u64::MAX;

/// Resumes the Swift continuation that `context` points to. Called exactly once, from any thread,
/// possibly before the function that took it returns.
pub type TrvWake = unsafe extern "C" fn(context: *mut c_void);

/// Bytes, or UTF-8 text. `data` may be null when `len` is 0.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrvSlice {
    pub data: *const u8,
    pub len: usize,
}

impl TrvSlice {
    const fn of(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    unsafe fn bytes<'a>(self) -> &'a [u8] {
        if self.data.is_null() {
            return &[];
        }
        // SAFETY: the caller's slices are valid.
        unsafe { std::slice::from_raw_parts(self.data, self.len) }
    }

    /// Swift's strings are UTF-8.
    unsafe fn text(self) -> String {
        // SAFETY: the caller's slices are valid.
        String::from_utf8_lossy(unsafe { self.bytes() }).into_owned()
    }
}

/// An entry of metadata, or a status detail: its type and value.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrvEntry {
    pub key: TrvSlice,
    pub value: TrvSlice,
}

unsafe fn array<'a, T>(items: *const T, len: usize) -> &'a [T] {
    if items.is_null() {
        return &[];
    }
    // SAFETY: the caller's arrays are valid.
    unsafe { std::slice::from_raw_parts(items, len) }
}

unsafe fn metadata(entries: *const TrvEntry, len: usize) -> Metadata {
    // SAFETY: the caller's arrays and slices are valid.
    unsafe { array(entries, len) }
        .iter()
        // SAFETY: as above.
        .map(|entry| unsafe { (entry.key.text(), entry.value.bytes().to_vec()) })
        .collect()
}

/// The time of `nanoseconds`, unless it is `TRV_NONE`.
fn time(nanoseconds: u64) -> Option<Duration> {
    (nanoseconds != TRV_NONE).then(|| Duration::from_nanos(nanoseconds))
}

/// A limit, of which one that does not fit the platform's sizes is as good as the largest.
fn count(limit: u64) -> Option<usize> {
    (limit != TRV_NONE).then(|| usize::try_from(limit).unwrap_or(usize::MAX))
}

fn nanoseconds(time: Option<Duration>) -> u64 {
    time.map_or(TRV_NONE, |time| {
        u64::try_from(time.as_nanos()).unwrap_or(TRV_NONE)
    })
}

/// Runs `body`, or returns `otherwise` if it panics, which must not unwind into Swift.
fn guard<T>(otherwise: T, body: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or(otherwise)
}

fn boxed<T>(value: T) -> *mut T {
    Box::into_raw(Box::new(value))
}

unsafe fn free<T>(value: *mut T) {
    if !value.is_null() {
        // SAFETY: it came from `boxed`, and the caller frees it once.
        guard((), || drop(unsafe { Box::from_raw(value) }));
    }
}

/// Metadata, in entries.
pub struct TrvMetadata(Vec<(String, Vec<u8>)>);

impl TrvMetadata {
    fn new(metadata: &Metadata) -> Self {
        let entries = metadata.iter();
        Self(entries.map(|(k, v)| (k.clone(), v.clone())).collect())
    }

    fn entry(&self, index: usize) -> TrvEntry {
        self.0
            .get(index)
            .map_or_else(empty_entry, |(key, value)| TrvEntry {
                key: TrvSlice::of(key.as_bytes()),
                value: TrvSlice::of(value),
            })
    }
}

const fn empty_entry() -> TrvEntry {
    TrvEntry {
        key: TrvSlice::of(&[]),
        value: TrvSlice::of(&[]),
    }
}

/// How a call or another operation ended.
pub struct TrvStatus {
    status: Status,
    metadata: TrvMetadata,
}

impl TrvStatus {
    fn new(status: Status) -> Self {
        Self {
            metadata: TrvMetadata::new(status.metadata()),
            status,
        }
    }
}

/// Hands `status` to Swift through `out`.
unsafe fn report(out: *mut *mut TrvStatus, status: Status) {
    if !out.is_null() {
        // SAFETY: the caller's `out` has room for a pointer.
        unsafe { out.write(boxed(TrvStatus::new(status))) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn trv_abi_version() -> u32 {
    TRV_ABI_VERSION
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_metadata_count(metadata: *const TrvMetadata) -> usize {
    unsafe { &*metadata }.0.len()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_metadata_entry(
    metadata: *const TrvMetadata,
    index: usize,
) -> TrvEntry {
    unsafe { &*metadata }.entry(index)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_metadata_free(metadata: *mut TrvMetadata) {
    unsafe { free(metadata) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_code(status: *const TrvStatus) -> u32 {
    unsafe { &*status }.status.code().as_u32()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_message(status: *const TrvStatus) -> TrvSlice {
    TrvSlice::of(unsafe { &*status }.status.message().as_bytes())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_metadata(status: *const TrvStatus) -> *const TrvMetadata {
    &raw const unsafe { &*status }.metadata
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_detail_count(status: *const TrvStatus) -> usize {
    unsafe { &*status }.status.details().len()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_detail(status: *const TrvStatus, index: usize) -> TrvEntry {
    let details = unsafe { &*status }.status.details();
    details
        .get(index)
        .map_or_else(empty_entry, |detail| TrvEntry {
            key: TrvSlice::of(detail.type_name().as_bytes()),
            value: TrvSlice::of(detail.value()),
        })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_status_free(status: *mut TrvStatus) {
    unsafe { free(status) }
}

/// The delay of an encoded `google.rpc.RetryInfo`. Returns false when it has none or is invalid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_retry_delay(
    detail: TrvSlice,
    seconds: *mut u64,
    nanoseconds: *mut u32,
) -> bool {
    let value = unsafe { detail.bytes() }.to_vec();
    let delay = guard(None, || {
        Status::unavailable("")
            .with_details([Detail::new("google.rpc.RetryInfo", value)])
            .retry_delay()
    });
    let Some(delay) = delay else {
        return false;
    };
    unsafe {
        seconds.write(delay.as_secs());
        nanoseconds.write(delay.subsec_nanos());
    }
    true
}

/// A zstd dictionary, and the names of the message types it compresses.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrvDictionary {
    pub data: TrvSlice,
    pub messages: *const TrvSlice,
    pub message_count: usize,
}

/// Validated compression settings.
pub struct TrvCompression(Compression);

/// Returns null for invalid settings, with the reason in `failure`, which is then Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_compression_new(
    level: i32,
    dictionaries: *const TrvDictionary,
    dictionary_count: usize,
    failure: *mut *mut TrvStatus,
) -> *mut TrvCompression {
    let dictionaries = unsafe { array(dictionaries, dictionary_count) };
    let compression = dictionaries.iter().fold(
        Compression::new().with_level(level),
        |compression, dictionary| {
            let messages = unsafe { array(dictionary.messages, dictionary.message_count) };
            let messages = messages.iter().map(|name| unsafe { name.text() });
            let data = unsafe { dictionary.data.bytes() }.to_vec();
            compression.with_dictionary(Dictionary::new(data).with_messages(messages))
        },
    );
    match guard(Ok(()), || compression.check()) {
        Ok(()) => boxed(TrvCompression(compression)),
        Err(error) => {
            unsafe { report(failure, error.into_status()) };
            ptr::null_mut()
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_compression_free(compression: *mut TrvCompression) {
    unsafe { free(compression) }
}

/// Which transports a channel uses.
#[repr(C)]
pub enum TrvTransport {
    /// None, for a channel without a connection.
    None = 0,
    /// QUIC, with `QMux` over TLS as the fallback. Not the transport of a connection.
    Auto = 1,
    Quic = 2,
    /// `QMux` over TLS.
    Qmux = 3,
}

/// The congestion controller of a channel's QUIC connections, which decides how fast the client
/// sends.
#[repr(C)]
pub enum TrvCongestionControl {
    Cubic = 0,
    /// `BBRv3`, which is experimental.
    Bbr3 = 1,
}

/// How a channel connects. Times are in nanoseconds.
#[repr(C)]
pub struct TrvChannelOptions {
    /// The server's `host:port`, an IPv6 host in brackets.
    pub address: TrvSlice,
    pub server_name: TrvSlice,
    /// PEM certificates to trust instead of whom the system trusts, or null.
    pub roots: *const TrvSlice,
    /// A `TrvTransport`.
    pub transport: u8,
    /// The host of the TCP listener, an IPv6 one without brackets, empty for the channel's address.
    pub tcp_host: TrvSlice,
    pub tcp_port: u16,
    pub connect_timeout: u64,
    pub idle_timeout: u64,
    /// `TRV_NONE` leaves it to the kernel.
    pub tcp_user_timeout: u64,
    pub fallback_delay: u64,
    pub reprobe_interval: u64,
    pub max_frame_size: usize,
    /// 0 for the client's default, as in the next one, and `TRV_NONE` in the four after them.
    pub max_quic_connections: usize,
    pub min_quic_connections: usize,
    pub quic_connection_call_rate: u64,
    pub quic_connection_byte_rate: u64,
    pub quic_crowded_dial_wait: u64,
    pub quic_connection_idle_timeout: u64,
    /// A `TrvCongestionControl`.
    pub congestion_control: u8,
    /// Whether QUIC connections may keep a backup path (see `trv_channel_set_backup_interface`).
    pub multipath: bool,
    pub compression: *const TrvCompression,
    pub stream_compression_memory: usize,
    pub field_compression: bool,
    pub early_data: bool,
    /// A session for the first QUIC connection to resume, or null.
    pub session: *const TrvSession,
    pub metadata: *const TrvEntry,
    pub metadata_count: usize,
}

/// A TLS session that a QUIC connection can resume.
pub struct TrvSession {
    session: Session,
    server_name: String,
}

/// The server name the session is for.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_session_server_name(session: *const TrvSession) -> TrvSlice {
    TrvSlice::of(unsafe { &*session }.server_name.as_bytes())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_session_free(session: *mut TrvSession) {
    unsafe { free(session) }
}

/// The session that the channel's next QUIC connection resumes, or null. It is Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_session(channel: *const TrvChannel) -> *mut TrvSession {
    let session = unsafe { &*channel }.0.session();
    session.map_or(ptr::null_mut(), |session| {
        boxed(TrvSession {
            server_name: session.server_name(),
            session,
        })
    })
}

/// Calls `wake` with `context` once the channel has a session or closed, or at once if so.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_wait_session(
    channel: *const TrvChannel,
    context: *mut c_void,
    wake: TrvWake,
) {
    let waiter = unsafe { Waiter::new(context, wake) };
    unsafe { &*channel }.0.wait_session(waiter);
}

/// Wakes everyone who waits for a session of the channel, so that the one whose task was cancelled
/// stops waiting.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_wake_sessions(channel: *const TrvChannel) {
    unsafe { &*channel }.0.wake_sessions();
}

/// A channel, which connects at its first call.
pub struct TrvChannel(Client);

/// Returns null for an unknown congestion controller, or if the client's threads do not start, with
/// the reason in `failure`, which is then Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_new(
    options: *const TrvChannelOptions,
    failure: *mut *mut TrvStatus,
) -> *mut TrvChannel {
    let runtime = match runtime() {
        Ok(runtime) => runtime,
        Err(error) => {
            let status = Status::internal(format!("the client's threads: {error}"));
            unsafe { report(failure, status) };
            return ptr::null_mut();
        }
    };
    let options = unsafe { &*options };
    let Some(congestion_control) = congestion_control(options.congestion_control) else {
        let status = Status::invalid_argument(format!(
            "unknown congestion controller {}",
            options.congestion_control
        ));
        unsafe { report(failure, status) };
        return ptr::null_mut();
    };
    let duration = Duration::from_nanos;
    let quic_only = options.transport == TrvTransport::Quic.id();
    let mut config = ChannelConfig::new()
        .with_transport_policy(if quic_only {
            TransportPolicy::QuicOnly
        } else if options.transport == TrvTransport::Qmux.id() {
            TransportPolicy::TcpOnly
        } else {
            TransportPolicy::Auto
        })
        .with_fallback_delay(duration(options.fallback_delay))
        .with_reprobe_interval(duration(options.reprobe_interval))
        .with_tcp_user_timeout(time(options.tcp_user_timeout))
        .with_idle_timeout(duration(options.idle_timeout))
        .with_max_frame_size(options.max_frame_size)
        .with_congestion_control(congestion_control)
        .with_multipath(options.multipath)
        .with_compression(unsafe { &*options.compression }.0.clone())
        .with_stream_compression_memory(options.stream_compression_memory)
        .with_field_compression(options.field_compression)
        .with_early_data(options.early_data);
    if options.max_quic_connections > 0 {
        config = config.with_max_quic_connections(options.max_quic_connections);
    }
    if options.min_quic_connections > 0 {
        config = config.with_min_quic_connections(options.min_quic_connections);
    }
    if options.quic_connection_call_rate != TRV_NONE {
        config = config.with_quic_connection_call_rate(options.quic_connection_call_rate);
    }
    if options.quic_connection_byte_rate != TRV_NONE {
        config = config.with_quic_connection_byte_rate(options.quic_connection_byte_rate);
    }
    if let Some(wait) = time(options.quic_crowded_dial_wait) {
        config = config.with_quic_crowded_dial_wait(wait);
    }
    if let Some(timeout) = time(options.quic_connection_idle_timeout) {
        config = config.with_quic_connection_idle_timeout(timeout);
    }
    if options.tcp_host.len > 0 {
        config = config.with_tcp_host(unsafe { options.tcp_host.text() }, options.tcp_port);
    }
    let trust = unsafe { options.roots.as_ref() }.map_or(Trust::System, |roots| {
        Trust::Roots(unsafe { roots.bytes() }.to_vec())
    });
    let connect = Connect {
        address: unsafe { options.address.text() },
        server_name: Some(unsafe { options.server_name.text() }),
        timeout: Some(duration(options.connect_timeout)),
        config,
        quic_only,
    };
    let metadata = unsafe { metadata(options.metadata, options.metadata_count) };
    let session = unsafe { options.session.as_ref() }.map(|session| session.session.clone());
    boxed(TrvChannel(Client::new(
        runtime, connect, trust, metadata, session,
    )))
}

impl TrvTransport {
    const fn id(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Auto => 1,
            Self::Quic => 2,
            Self::Qmux => 3,
        }
    }
}

/// The controller of a `TrvCongestionControl`, unless `value` is none.
const fn congestion_control(value: u8) -> Option<CongestionControl> {
    match value {
        0 => Some(CongestionControl::Cubic),
        1 => Some(CongestionControl::Bbr3),
        _ => None,
    }
}

/// Connects the channel unless it is connected, and then calls `done` with null, or the status it
/// failed with, which is then Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_connect(
    channel: *const TrvChannel,
    context: *mut c_void,
    done: unsafe extern "C" fn(context: *mut c_void, failure: *mut TrvStatus),
) {
    let client = unsafe { &*channel }.0.clone();
    let done = Answer::new(context, done, |result: Result<(), Status>| {
        result.map_or_else(|status| boxed(TrvStatus::new(status)), |()| ptr::null_mut())
    });
    client.runtime().spawn(async move {
        let result = client.connected().await.map(drop);
        // Swift may free the channel as soon as it hears.
        drop(client);
        done.finish(result);
    });
}

/// Closes the channel. Its calls fail with `CANCELLED`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_close(channel: *const TrvChannel) {
    let client = &unsafe { &*channel }.0;
    // Closing connections wants the runtime.
    let _entered = client.runtime().enter();
    guard((), || client.close());
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_is_closed(channel: *const TrvChannel) -> bool {
    unsafe { &*channel }.0.is_closed()
}

/// Closes and frees the channel.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_free(channel: *mut TrvChannel) {
    if !channel.is_null() {
        unsafe {
            trv_channel_close(channel);
            free(channel);
        }
    }
}

/// The transport of the channel's connection, as a `TrvTransport`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_transport(channel: *const TrvChannel) -> u8 {
    let client = &unsafe { &*channel }.0;
    let transport = guard(None, || client.current()?.transport());
    transport.map_or(TrvTransport::None, transport_kind).id()
}

const fn transport_kind(kind: TransportKind) -> TrvTransport {
    match kind {
        TransportKind::Qmux => TrvTransport::Qmux,
        // A native client has no other.
        _ => TrvTransport::Quic,
    }
}

/// Replaces the metadata of the channel's calls, which Swift checked.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_set_metadata(
    channel: *const TrvChannel,
    entries: *const TrvEntry,
    count: usize,
) {
    let metadata = unsafe { metadata(entries, count) };
    let client = &unsafe { &*channel }.0;
    let _ = guard(Ok(()), || client.set_metadata(metadata));
}

/// Moves the channel's QUIC connection to the network that is the system's default now.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_network_changed(channel: *const TrvChannel) {
    let client = &unsafe { &*channel }.0;
    // Without a socket the connection stays on the old network for as long as that works.
    let _ = guard(Ok(()), || client.network_changed());
}

/// Has the channel's QUIC connections keep a backup path over the network interface `name`, or none if
/// it is empty. It does nothing without `multipath`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_set_backup_interface(
    channel: *const TrvChannel,
    name: TrvSlice,
) {
    let name = Some(unsafe { name.text() }).filter(|name| !name.is_empty());
    let client = &unsafe { &*channel }.0;
    let _ = guard(Ok(()), || client.set_backup_interface(name));
}

/// What the transport knows about a connection: times in nanoseconds, and `TRV_NONE` for what it
/// does not know.
#[repr(C)]
pub struct TrvStats {
    pub smoothed_rtt: u64,
    pub min_rtt: u64,
    pub latest_rtt: u64,
    pub rtt_variation: u64,
    pub congestion_window: u64,
    pub bytes_sent: u64,
    pub packets_sent: u64,
    pub bytes_lost: u64,
    pub packets_lost: u64,
}

/// Reads the stats of the channel's connection into `stats`, and returns its transport, as a
/// `TrvTransport`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_stats(channel: *const TrvChannel, stats: *mut TrvStats) -> u8 {
    let client = &unsafe { &*channel }.0;
    let read = guard(None, || {
        let channel = client.current()?;
        Some((channel.transport()?, channel.connection_stats()))
    });
    let Some((transport, read)) = read else {
        return TrvTransport::None.id();
    };
    let count = |count: Option<u64>| count.unwrap_or(TRV_NONE);
    let stats_out = TrvStats {
        smoothed_rtt: nanoseconds(read.smoothed_rtt),
        min_rtt: nanoseconds(read.min_rtt),
        latest_rtt: nanoseconds(read.latest_rtt),
        rtt_variation: nanoseconds(read.rtt_variation),
        congestion_window: count(read.congestion_window),
        bytes_sent: count(read.bytes_sent),
        packets_sent: count(read.packets_sent),
        bytes_lost: count(read.bytes_lost),
        packets_lost: count(read.packets_lost),
    };
    unsafe { stats.write(stats_out) };
    transport_kind(transport).id()
}

/// The DATAGRAM frames that the channel's open QUIC connections received.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_channel_datagrams_received(channel: *const TrvChannel) -> u64 {
    let client = &unsafe { &*channel }.0;
    guard(0, || {
        let wire = client.current().as_ref().map(Wire::of);
        wire.unwrap_or_default().datagrams
    })
}

/// A method's descriptor.
#[repr(C)]
pub struct TrvMethodOptions {
    /// `/<package>.<Service>/<Method>`.
    pub path: TrvSlice,
    /// 0 for unary, 1 for client-streaming, 2 for server-streaming and 3 for bidirectional.
    pub kind: u8,
    /// The full names of the message types.
    pub request: TrvSlice,
    pub response: TrvSlice,
    /// 0 for reliable, 1 for droppable and 2 for unreliable.
    pub request_delivery: u8,
    pub response_delivery: u8,
    /// Whether messages may be compressed, and against the call's earlier ones.
    pub compress_requests: bool,
    pub compress_responses: bool,
    pub compress_request_stream: bool,
    pub compress_response_stream: bool,
    pub early_data: bool,
}

pub struct TrvMethod(Arc<Method>);

const fn delivery(value: u8) -> Delivery {
    match value {
        1 => Delivery::Droppable,
        2 => Delivery::Unreliable,
        _ => Delivery::Reliable,
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_method_new(options: *const TrvMethodOptions) -> *mut TrvMethod {
    let options = unsafe { &*options };
    let (path, request, response) = unsafe {
        (
            options.path.text(),
            options.request.text(),
            options.response.text(),
        )
    };
    let kind =
        RpcKind::try_from(i32::from(options.kind)).unwrap_or(RpcKind::BidirectionalStreaming);
    let method = Method::new(path, kind, request, response)
        .with_delivery(MethodDelivery::new(
            delivery(options.request_delivery),
            delivery(options.response_delivery),
        ))
        .with_compression(
            CompressMessages {
                requests: options.compress_requests,
                responses: options.compress_responses,
            },
            CompressStream {
                requests: options.compress_request_stream,
                responses: options.compress_response_stream,
            },
        )
        .with_early_data(options.early_data);
    boxed(TrvMethod(Arc::new(method)))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_method_free(method: *mut TrvMethod) {
    unsafe { free(method) }
}

/// The options of a call, which Swift checked.
#[repr(C)]
pub struct TrvCallOptions {
    /// In nanoseconds, `TRV_NONE` for none.
    pub timeout: u64,
    pub max_frame_size: usize,
    pub metadata: *const TrvEntry,
    pub metadata_count: usize,
    pub has_priority: bool,
    pub urgency: u8,
    pub incremental: bool,
    pub priority_updates: bool,
    pub message_timing: bool,
    /// The most messages of a response stream, `TRV_NONE` for no limit.
    pub max_response_messages: u64,
    /// The most bytes of all of them, `TRV_NONE` for no limit.
    pub max_response_stream_body_size: u64,
    /// The longest wait for the next one, in nanoseconds, `TRV_NONE` for no limit.
    pub stream_idle_timeout: u64,
}

unsafe fn settings(options: *const TrvCallOptions) -> Settings {
    let options = unsafe { &*options };
    let mut call = CallOptions::new()
        .with_max_response_body_size(options.max_frame_size)
        .with_max_response_messages(count(options.max_response_messages))
        .with_max_response_stream_body_size(count(options.max_response_stream_body_size))
        .with_stream_idle_timeout(time(options.stream_idle_timeout));
    if let Some(timeout) = time(options.timeout) {
        call = call.with_timeout(timeout);
    }
    if options.metadata_count > 0 {
        let metadata = unsafe { metadata(options.metadata, options.metadata_count) };
        call = call.with_metadata_map(metadata);
    }
    if options.has_priority {
        call = call.with_priority(Priority::new(options.urgency, options.incremental));
    }
    if options.priority_updates {
        call = call.with_priority_updates();
    }
    Settings {
        options: call,
        timed: options.message_timing,
    }
}

/// How a unary call ended.
pub struct TrvResponse {
    body: Bytes,
    headers: TrvMetadata,
    trailers: TrvMetadata,
    failure: Option<TrvStatus>,
}

impl TrvResponse {
    fn new(result: UnaryResult) -> Self {
        match result {
            Ok(response) => {
                let (body, headers, trailers) = response.into_parts();
                Self {
                    body,
                    headers: TrvMetadata::new(&headers),
                    trailers: TrvMetadata::new(&trailers),
                    failure: None,
                }
            }
            Err(status) => Self {
                body: Bytes::new(),
                headers: TrvMetadata(Vec::new()),
                trailers: TrvMetadata(Vec::new()),
                failure: Some(TrvStatus::new(status)),
            },
        }
    }
}

/// The status the call failed with, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_response_failure(response: *const TrvResponse) -> *const TrvStatus {
    let failure = unsafe { &*response }.failure.as_ref();
    failure.map_or(ptr::null(), ptr::from_ref)
}

/// The encoded response message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_response_body(response: *const TrvResponse) -> TrvSlice {
    TrvSlice::of(&unsafe { &*response }.body)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_response_headers(response: *const TrvResponse) -> *const TrvMetadata {
    &raw const unsafe { &*response }.headers
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_response_trailers(response: *const TrvResponse) -> *const TrvMetadata {
    &raw const unsafe { &*response }.trailers
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_response_free(response: *mut TrvResponse) {
    unsafe { free(response) }
}

/// Calls a Swift function with the result of something, exactly once: dropped without one, as when
/// its task was cancelled, it says so.
struct Answer<T, R> {
    context: *mut c_void,
    done: unsafe extern "C" fn(*mut c_void, *mut R),
    convert: fn(Result<T, Status>) -> *mut R,
    answered: bool,
}

// SAFETY: Swift lets any thread resume a continuation.
unsafe impl<T, R> Send for Answer<T, R> {}

impl<T, R> Answer<T, R> {
    const fn new(
        context: *mut c_void,
        done: unsafe extern "C" fn(*mut c_void, *mut R),
        convert: fn(Result<T, Status>) -> *mut R,
    ) -> Self {
        Self {
            context,
            done,
            convert,
            answered: false,
        }
    }

    fn answer(&mut self, result: Result<T, Status>) {
        self.answered = true;
        let result = (self.convert)(result);
        // SAFETY: the function that made this was told that it may be called so once.
        unsafe { (self.done)(self.context, result) }
    }

    fn finish(mut self, result: Result<T, Status>) {
        self.answer(result);
    }
}

impl<T, R> Drop for Answer<T, R> {
    fn drop(&mut self) {
        if !self.answered {
            self.answer(Err(Status::internal("the client stopped")));
        }
    }
}

/// Cancels a unary call.
pub struct TrvCancel(AbortHandle);

/// Starts a unary call, and calls `done` once it ended, with the response, which is then Swift's.
/// `done` may be called before this returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_unary(
    channel: *const TrvChannel,
    method: *const TrvMethod,
    request: TrvSlice,
    options: *const TrvCallOptions,
    context: *mut c_void,
    done: unsafe extern "C" fn(context: *mut c_void, response: *mut TrvResponse),
) -> *mut TrvCancel {
    let client = &unsafe { &*channel }.0;
    let method = Arc::clone(&unsafe { &*method }.0);
    let request = RawMessage::new(unsafe { request.bytes() }.to_vec());
    let answer = Answer::new(context, done, |result| boxed(TrvResponse::new(result)));
    let done = Done::new(move |result| answer.finish(result));
    let settings = unsafe { settings(options) };
    boxed(TrvCancel(client.unary(method, request, settings, done)))
}

/// Cancels the call unless it ended.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_cancel(cancel: *const TrvCancel) {
    unsafe { &*cancel }.0.abort();
}

/// Frees the handle. The call goes on.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_cancel_free(cancel: *mut TrvCancel) {
    unsafe { free(cancel) }
}

/// A streaming call.
pub struct TrvStream {
    call: Stream<Wake>,
    /// When the call started, which the times of its messages count from.
    started: Instant,
}

impl Drop for TrvStream {
    fn drop(&mut self) {
        self.call.cancel(CANCELLED);
    }
}

/// How a call that Swift cancels ends.
const CANCELLED: &str = "call cancelled";

/// Starts a streaming call. `request` is the message of a server-streaming one.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_new(
    channel: *const TrvChannel,
    method: *const TrvMethod,
    request: TrvSlice,
    options: *const TrvCallOptions,
) -> *mut TrvStream {
    let client = &unsafe { &*channel }.0;
    let method = Arc::clone(&unsafe { &*method }.0);
    let request = RawMessage::new(unsafe { request.bytes() }.to_vec());
    let settings = unsafe { settings(options) };
    boxed(TrvStream {
        call: client.stream(method, request, settings),
        started: Instant::now(),
    })
}

/// Cancels the call unless it ended, and frees it. Nothing may wait for it any more.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_free(stream: *mut TrvStream) {
    unsafe { free(stream) }
}

/// Cancels the call unless it ended, and returns whether it did. The responses not taken yet are
/// dropped with it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_cancel(stream: *const TrvStream) -> bool {
    let stream = &unsafe { &*stream }.call;
    guard(false, || stream.cancel(CANCELLED))
}

/// How long ago the call started, in nanoseconds.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_age(stream: *const TrvStream) -> u64 {
    nanoseconds(Some(unsafe { &*stream }.started.elapsed()))
}

/// Whether the call stopped reading, as nobody took what it read ahead. For tests.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_is_paused(stream: *const TrvStream) -> bool {
    unsafe { &*stream }.call.is_paused()
}

/// Whether a message that `trv_stream_send` took still waits for room. For tests.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_is_sending(stream: *const TrvStream) -> bool {
    unsafe { &*stream }.call.is_sending()
}

/// Response messages.
pub struct TrvBatch {
    messages: Vec<Message>,
    started: Instant,
}

/// A response message. Its times are in nanoseconds since the call started.
#[repr(C)]
pub struct TrvMessage {
    pub body: TrvSlice,
    pub has_timing: bool,
    pub first_byte_at: u64,
    pub last_byte_at: u64,
    pub wire_size: usize,
    pub later_bytes: usize,
}

/// What `trv_stream_take` found.
#[repr(C)]
pub enum TrvTaken {
    /// No response yet.
    Nothing = 0,
    /// Every response read so far, in `batch`.
    Messages = 1,
    /// The call's end, after its last response, in `status`.
    End = 2,
}

/// Takes the responses read so far, or how the call ended after the last of them. What it writes to
/// `batch` or `status` is Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_take(
    stream: *const TrvStream,
    batch: *mut *mut TrvBatch,
    status: *mut *mut TrvStatus,
) -> TrvTaken {
    let stream = unsafe { &*stream };
    match stream.call.take() {
        Taken::Nothing => TrvTaken::Nothing,
        Taken::Messages(messages) => {
            let taken = TrvBatch {
                messages: messages.into(),
                started: stream.started,
            };
            unsafe { batch.write(boxed(taken)) };
            TrvTaken::Messages
        }
        Taken::End(end) => {
            unsafe { report(status, end) };
            TrvTaken::End
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_batch_count(batch: *const TrvBatch) -> usize {
    unsafe { &*batch }.messages.len()
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_batch_message(batch: *const TrvBatch, index: usize) -> TrvMessage {
    let batch = unsafe { &*batch };
    let since = |at: Instant| nanoseconds(Some(at.saturating_duration_since(batch.started)));
    let (body, timing) = batch
        .messages
        .get(index)
        .map_or((&[][..], None), |(body, timing)| (body, *timing));
    let message = TrvMessage {
        body: TrvSlice::of(body),
        has_timing: timing.is_some(),
        first_byte_at: 0,
        last_byte_at: 0,
        wire_size: 0,
        later_bytes: 0,
    };
    timing.map_or(message, |timing: MessageTiming| TrvMessage {
        body: TrvSlice::of(body),
        has_timing: true,
        first_byte_at: since(timing.first_byte_at),
        last_byte_at: since(timing.last_byte_at),
        wire_size: timing.wire_size,
        later_bytes: timing.later_bytes,
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_batch_free(batch: *mut TrvBatch) {
    unsafe { free(batch) }
}

/// The response headers, once they, a response or the end arrived, or null. They are Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_headers(stream: *const TrvStream) -> *mut TrvMetadata {
    let headers = unsafe { &*stream }.call.headers();
    headers.map_or(ptr::null_mut(), |headers| boxed(TrvMetadata::new(&headers)))
}

/// How the call ended, or null while it goes on. It is Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_status(stream: *const TrvStream) -> *mut TrvStatus {
    let status = unsafe { &*stream }.call.status();
    status.map_or(ptr::null_mut(), |status| boxed(TrvStatus::new(status)))
}

/// What a wait is for. Each is over once the call ended, too.
#[repr(C)]
pub enum TrvEvent {
    /// `trv_stream_take` has something.
    Response = 0,
    /// The response headers.
    Headers = 1,
    /// The end of the call.
    End = 2,
    /// `trv_stream_send` may take a message again.
    Send = 3,
    /// The message that `trv_stream_send` took is queued or failed.
    Sent = 4,
    /// As `TRV_EVENT_HEADERS`, for a callback: the call's idle timeout counts only the waits for the
    /// first three, which are the application's.
    ReportHeaders = 5,
    /// As `TRV_EVENT_END`, for a callback.
    ReportEnd = 6,
}

/// Calls `wake` with `context` once `event` happened, or at once if it has.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_wait(
    stream: *const TrvStream,
    event: TrvEvent,
    context: *mut c_void,
    wake: TrvWake,
) {
    let waiter = unsafe { Waiter::new(context, wake) };
    let event = match event {
        TrvEvent::Response => Event::Response,
        TrvEvent::Headers => Event::Headers,
        TrvEvent::End => Event::End,
        TrvEvent::Send => Event::Send,
        TrvEvent::Sent => Event::Sent,
        TrvEvent::ReportHeaders => Event::ReportHeaders,
        TrvEvent::ReportEnd => Event::ReportEnd,
    };
    // One that is returned wakes as it is dropped.
    drop(unsafe { &*stream }.call.wait(event, waiter));
}

/// What `trv_stream_send` did.
#[repr(C)]
pub enum TrvSent {
    /// The message is queued.
    Queued = 0,
    /// The message was taken, and is queued or failed (see `trv_stream_send_failure`) after
    /// `TRV_EVENT_SENT`.
    Taken = 1,
    /// The message was not taken, and may be sent again after `TRV_EVENT_SEND`.
    Refused = 2,
    /// The message was not sent, for the reason in `failure`.
    Failed = 3,
}

/// The options of a request message.
#[repr(C)]
pub struct TrvMessageOptions {
    pub group: u64,
    pub layer: u8,
    pub has_urgency: bool,
    pub urgency: u8,
}

/// Sends a message. What it writes to `failure` is Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_send(
    stream: *const TrvStream,
    message: TrvSlice,
    options: TrvMessageOptions,
    failure: *mut *mut TrvStatus,
) -> TrvSent {
    let mut tag = MessageOptions::new()
        .with_group(options.group)
        .with_layer(options.layer);
    if options.has_urgency {
        tag = tag.with_urgency(options.urgency);
    }
    let stream = &unsafe { &*stream }.call;
    let message = unsafe { message.bytes() };
    let internal = || Sent::Failed(Status::internal("the client panicked"));
    let sent = catch_unwind(AssertUnwindSafe(|| stream.send(message, tag)));
    match sent.unwrap_or_else(|_| internal()) {
        Sent::Queued => TrvSent::Queued,
        Sent::Taken => TrvSent::Taken,
        Sent::Refused => TrvSent::Refused,
        Sent::Failed(status) => {
            unsafe { report(failure, status) };
            TrvSent::Failed
        }
    }
}

/// What the last message that was taken but not queued at once failed with, once, or null. It is
/// Swift's.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_send_failure(stream: *const TrvStream) -> *mut TrvStatus {
    let failure = unsafe { &*stream }.call.send_failure();
    failure.map_or(ptr::null_mut(), |status| boxed(TrvStatus::new(status)))
}

/// Ends the requests, after those that were taken.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_finish(stream: *const TrvStream) {
    let stream = &unsafe { &*stream }.call;
    guard((), || stream.finish());
}

/// A supersede filter: the messages of the groups before `value`, or with `layer`, those of the
/// layers from `value` on.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrvFilter {
    pub layer: bool,
    pub value: u64,
}

/// Abandons the unfinished request messages that any of the filters selects, or all without any.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_supersede(
    stream: *const TrvStream,
    filters: *const TrvFilter,
    count: usize,
) {
    let filters = unsafe { array(filters, count) }
        .iter()
        .map(|filter| {
            if filter.layer {
                SupersedeFilter::from_layer(u8::try_from(filter.value).unwrap_or(u8::MAX))
            } else {
                SupersedeFilter::before_group(filter.value)
            }
        })
        .collect::<Vec<_>>();
    let stream = &unsafe { &*stream }.call;
    guard((), || stream.supersede(&filters));
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn trv_stream_set_priority(
    stream: *const TrvStream,
    urgency: u8,
    incremental: bool,
) {
    let stream = &unsafe { &*stream }.call;
    guard((), || {
        stream.set_priority(Priority::new(urgency, incremental));
    });
}

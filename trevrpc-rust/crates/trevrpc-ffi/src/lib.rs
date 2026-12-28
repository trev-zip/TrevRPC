//! The `TrevRPC` client behind a C ABI, for the bindings of game engines.
//!
//! See `README.md` for the model, and `include/trevrpc.h` for the header `cbindgen` makes of this
//! file.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose where a task looks for what its creator is still adding, \
              and the lint also takes a reference to the runtime for something with a drop"
)]

mod events;
mod runtime;

use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::OwnedSemaphorePermit;
use trevrpc::client::CallOptions;
use trevrpc::{
    CongestionControl, Delivery, Detail, MessageOptions, Metadata, MethodDelivery, SupersedeFilter,
};

use events::{Event, Wake};
use runtime::{Connect, Runtime};

/// The version of this ABI, which `trevrpc_abi_version` returns. It changes when a struct or a
/// function does.
pub const TREVRPC_ABI_VERSION: u32 = 3;

/// What a function did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum TrevrpcResult {
    Ok = 0,
    /// The call has no room for the message, which was not taken. A `SEND_READY` event says when to
    /// try again.
    WouldBlock = 1,
    /// A null pointer, text that is not UTF-8, or a value out of range.
    InvalidArgument = 2,
    /// The channel or call has ended, or never existed.
    Ended = 3,
    /// The channel has not connected yet.
    NotConnected = 4,
    /// The call takes no more messages: it is unary, or its requests were finished.
    Finished = 5,
    /// A bug in the client.
    Internal = 6,
}

/// What happened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum TrevrpcEventKind {
    /// The channel connected and takes calls. It reconnects by itself from now on.
    ChannelConnected = 1,
    /// The channel ended: `code` and `data` say why it could not connect, and `code` is 0 when it
    /// was closed. The last event of a channel, which every channel gets exactly once.
    ChannelClosed = 2,
    /// The call received a message, `data`.
    Message = 3,
    /// The call took messages again when this was queued, after a send that returned
    /// `WOULD_BLOCK`. Sends since then may have filled it, so a send can be refused again, which
    /// another of these follows.
    SendReady = 4,
    /// The call ended with the status `code`, whose message is `data`. The last event of a call,
    /// which every call gets exactly once.
    CallEnded = 5,
    /// The server sent response headers, which `trevrpc_event_metadata` returns. It comes before
    /// the call's first message, and only when there are any.
    Headers = 6,
}

/// How the messages of a direction travel.
#[repr(C)]
pub enum TrevrpcDelivery {
    /// In order, none lost.
    Reliable = 0,
    /// Each on a stream of its own.
    Droppable = 1,
    /// In datagrams where they fit.
    Unreliable = 2,
}

/// The congestion controller of a channel's QUIC connections, which decides how fast the client
/// sends. The server picks its own for what it sends, and the TCP fallback uses the kernel's.
#[repr(C)]
pub enum TrevrpcCongestionControl {
    /// Cubic, the default.
    Cubic = 0,
    /// `BBRv3`, which is experimental. It paces packets to the bandwidth it measures, and is
    /// meant for links that lose packets without being congested, such as Wi-Fi and cellular.
    Bbr3 = 1,
}

/// Bytes the caller owns, which a function reads only until it returns. Text is UTF-8 and needs
/// no terminating zero. `data` may be null when `len` is 0.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrevrpcBytes {
    pub data: *const u8,
    pub len: usize,
}

/// A metadata entry. Its key is text, which may have ASCII letters, digits, '.', '_' and '-', and
/// is sent in lowercase.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrevrpcMetadata {
    pub key: TrevrpcBytes,
    pub value: TrevrpcBytes,
}

/// What a message is, for `trevrpc_call_supersede`. It stays with the client, and matters only to
/// messages on streams of their own: those of a DROPPABLE direction, and of an UNRELIABLE one that
/// do not fit a datagram. Zero every field that is not set.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrevrpcMessageOptions {
    /// Which run of messages it belongs to, such as the game's tick. Groups should increase.
    pub group: u64,
    /// How little the other messages need it, from 0 to 255.
    pub layer: u32,
    /// Nonzero for the message to have the urgency below instead of the call's.
    pub has_urgency: u32,
    /// From 0, the most urgent, to 7.
    pub urgency: u32,
}

/// How to connect a channel. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcChannelOptions {
    /// `https://host:port`, `https://host` or `host:port`.
    pub url: TrevrpcBytes,
    /// The name to verify the server's certificate against, or empty for the URL's host.
    pub server_name: TrevrpcBytes,
    /// PEM certificates to trust besides the Mozilla roots, or empty.
    pub root_certificates: TrevrpcBytes,
    /// Bounds each connection attempt, or 0 for the default.
    pub connect_timeout_ms: u32,
    /// Nonzero to never fall back to TCP where UDP is blocked.
    pub quic_only: u32,
    /// A `TrevrpcCongestionControl`.
    pub congestion_control: u32,
    /// Metadata that joins every call's own, such as a token, and that each connection sends once.
    /// `trevrpc_channel_set_metadata` changes it.
    pub metadata: *const TrevrpcMetadata,
    pub metadata_len: usize,
    /// Returned in the channel's events.
    pub user_data: u64,
}

/// How to make a call. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcCallOptions {
    /// `/package.Service/Method`.
    pub method: TrevrpcBytes,
    /// A `TrevrpcDelivery`, for the messages a bidirectional call sends.
    pub request_delivery: u32,
    /// A `TrevrpcDelivery`, for the messages a bidirectional call receives.
    pub response_delivery: u32,
    /// The call's deadline from now, or 0 for none.
    pub timeout_ms: u32,
    /// The call's metadata, which wins over the channel's for a key both have.
    pub metadata: *const TrevrpcMetadata,
    pub metadata_len: usize,
    /// Returned in the call's events.
    pub user_data: u64,
}

/// What keeps the data of an event alive.
pub struct TrevrpcBuffer {
    #[expect(dead_code, reason = "held for its memory")]
    body: Bytes,
    metadata: Vec<(String, Vec<u8>)>,
    details: Vec<Detail>,
    #[expect(dead_code, reason = "held for the call's room that it takes")]
    credit: Option<OwnedSemaphorePermit>,
}

/// Something that happened to a channel or a call. Release it with `trevrpc_event_release`.
#[repr(C)]
pub struct TrevrpcEvent {
    pub kind: TrevrpcEventKind,
    /// The status code of `CHANNEL_CLOSED` and `CALL_ENDED`, numbered as gRPC's, otherwise 0.
    pub code: u32,
    /// The channel or call.
    pub handle: u64,
    /// The `user_data` of the channel's or call's options.
    pub user_data: u64,
    /// The message or the status message, valid until the event is released, even after the
    /// runtime is freed. Null when it is empty.
    pub data: *const u8,
    pub len: usize,
    /// How many entries `trevrpc_event_metadata` returns: the response headers of HEADERS, and the
    /// trailing metadata of `CALL_ENDED`.
    pub metadata_len: usize,
    /// How many status details `trevrpc_event_detail` returns.
    pub details_len: usize,
    /// Private.
    pub buffer: *mut TrevrpcBuffer,
}

/// A client: its threads, channels, calls and queued events. Every function that takes one may be
/// called from any thread, at the same time as others, except `trevrpc_runtime_free`.
pub struct TrevrpcRuntime(Runtime);

impl From<Event> for TrevrpcEvent {
    fn from(event: Event) -> Self {
        let Event {
            kind,
            handle,
            user_data,
            code,
            body,
            metadata,
            details,
            credit,
        } = event;
        let (data, len) = (body.as_ptr(), body.len());
        let (metadata_len, details_len) = (metadata.len(), details.len());
        Self {
            kind,
            code,
            handle,
            user_data,
            data: if len == 0 { ptr::null() } else { data },
            len,
            metadata_len,
            details_len,
            // The bytes stay where they are when their owner moves into the box.
            buffer: if len == 0 && metadata_len == 0 && details_len == 0 && credit.is_none() {
                ptr::null_mut()
            } else {
                Box::into_raw(Box::new(TrevrpcBuffer {
                    body,
                    metadata: metadata.into_iter().collect(),
                    details,
                    credit,
                }))
            },
        }
    }
}

/// Runs `body`, and turns a panic, which must not unwind into C, into a result.
fn guard(body: impl FnOnce() -> Result<(), TrevrpcResult>) -> TrevrpcResult {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(())) => TrevrpcResult::Ok,
        Ok(Err(result)) => result,
        Err(_) => TrevrpcResult::Internal,
    }
}

const fn done(result: TrevrpcResult) -> Result<(), TrevrpcResult> {
    match result {
        TrevrpcResult::Ok => Ok(()),
        result => Err(result),
    }
}

/// The runtime behind `runtime`.
///
/// # Safety
///
/// `runtime` is null or came from `trevrpc_runtime_new` and is not freed before `'a` ends.
unsafe fn runtime_ref<'a>(runtime: *const TrevrpcRuntime) -> Result<&'a Runtime, TrevrpcResult> {
    // SAFETY: the caller's.
    unsafe { runtime.as_ref() }
        .map(|runtime| &runtime.0)
        .ok_or(TrevrpcResult::InvalidArgument)
}

impl TrevrpcBytes {
    /// The bytes.
    ///
    /// # Safety
    ///
    /// `data` points to `len` bytes, which nothing changes before `'a` ends, unless it is null.
    const unsafe fn as_slice<'a>(self) -> Result<&'a [u8], TrevrpcResult> {
        if self.len == 0 {
            return Ok(&[]);
        }
        if self.data.is_null() || self.len > isize::MAX.unsigned_abs() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        // SAFETY: the caller's; it is not null, and no longer than a slice may be.
        Ok(unsafe { std::slice::from_raw_parts(self.data, self.len) })
    }

    /// The bytes as text.
    ///
    /// # Safety
    ///
    /// As for [`Self::as_slice`].
    unsafe fn to_text(self) -> Result<String, TrevrpcResult> {
        // SAFETY: the caller's.
        let bytes = unsafe { self.as_slice() }?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| TrevrpcResult::InvalidArgument)
    }
}

impl From<&[u8]> for TrevrpcBytes {
    fn from(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            len: bytes.len(),
        }
    }
}

/// The `len` metadata entries at `entries`.
///
/// # Safety
///
/// `entries` points to `len` entries, unless it is null, whose bytes are valid.
unsafe fn read_metadata(
    entries: *const TrevrpcMetadata,
    len: usize,
) -> Result<Metadata, TrevrpcResult> {
    if len == 0 {
        return Ok(Metadata::new());
    }
    if entries.is_null() || len > trevrpc::wire::MAX_METADATA_ENTRIES {
        return Err(TrevrpcResult::InvalidArgument);
    }
    // SAFETY: the caller's; it is not null, and no longer than a slice may be.
    let entries = unsafe { std::slice::from_raw_parts(entries, len) };
    entries
        .iter()
        .map(|entry| {
            // SAFETY: the caller's.
            let (key, value) = unsafe { (entry.key.to_text()?, entry.value.as_slice()?) };
            Ok((trevrpc::wire::normalize_metadata_key(&key), value.to_vec()))
        })
        .collect()
}

fn millis(milliseconds: u32) -> Option<Duration> {
    (milliseconds != 0).then(|| Duration::from_millis(milliseconds.into()))
}

const fn congestion_control(value: u32) -> Result<CongestionControl, TrevrpcResult> {
    match value {
        0 => Ok(CongestionControl::Cubic),
        1 => Ok(CongestionControl::Bbr3),
        _ => Err(TrevrpcResult::InvalidArgument),
    }
}

const fn delivery(value: u32) -> Result<Delivery, TrevrpcResult> {
    match value {
        0 => Ok(Delivery::Reliable),
        1 => Ok(Delivery::Droppable),
        2 => Ok(Delivery::Unreliable),
        _ => Err(TrevrpcResult::InvalidArgument),
    }
}

fn layer(value: u32) -> Result<u8, TrevrpcResult> {
    u8::try_from(value).map_err(|_| TrevrpcResult::InvalidArgument)
}

fn message_options(options: TrevrpcMessageOptions) -> Result<MessageOptions, TrevrpcResult> {
    let message = MessageOptions::new()
        .with_group(options.group)
        .with_layer(layer(options.layer)?);
    if options.has_urgency == 0 {
        return Ok(message);
    }
    match u8::try_from(options.urgency) {
        Ok(urgency @ 0..=7) => Ok(message.with_urgency(urgency)),
        _ => Err(TrevrpcResult::InvalidArgument),
    }
}

/// The method path and options of a call.
fn call_options(options: &TrevrpcCallOptions) -> Result<(String, CallOptions), TrevrpcResult> {
    // SAFETY: the caller of the function that got the options vouches for their bytes.
    let method = unsafe { options.method.to_text() }?;
    if method.is_empty() {
        return Err(TrevrpcResult::InvalidArgument);
    }
    // SAFETY: as above.
    let metadata = unsafe { read_metadata(options.metadata, options.metadata_len) }?;
    let mut call = CallOptions::new()
        .with_metadata_map(metadata)
        .with_delivery(MethodDelivery::new(
            delivery(options.request_delivery)?,
            delivery(options.response_delivery)?,
        ));
    if let Some(timeout) = millis(options.timeout_ms) {
        call = call.with_timeout(timeout);
    }
    Ok((method, call))
}

/// Returns `TREVRPC_ABI_VERSION` as the library was built with. A binding loaded at run time checks
/// it first.
#[unsafe(no_mangle)]
pub const extern "C" fn trevrpc_abi_version() -> u32 {
    TREVRPC_ABI_VERSION
}

/// Creates a runtime with this many network threads, or one for 0. Returns null when the system
/// gives it no threads.
#[unsafe(no_mangle)]
#[must_use]
pub extern "C" fn trevrpc_runtime_new(worker_threads: u32) -> *mut TrevrpcRuntime {
    let threads = usize::try_from(worker_threads).unwrap_or(usize::MAX);
    match catch_unwind(|| Runtime::new(threads)) {
        Ok(Ok(runtime)) => Box::into_raw(Box::new(TrevrpcRuntime(runtime))),
        Ok(Err(_)) | Err(_) => ptr::null_mut(),
    }
}

/// Cancels every call, closes every channel and stops the runtime's threads. Waits up to 1.25
/// seconds, and usually far less. Events that were polled stay valid; the others are gone.
///
/// A host name lookup that the system holds up for longer keeps its thread until it returns, in
/// the library's code. So do not unload the library afterwards: that would crash the process.
///
/// # Safety
///
/// `runtime` is null, or came from `trevrpc_runtime_new` and no other function is using it, or
/// uses it afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_runtime_free(runtime: *mut TrevrpcRuntime) {
    if runtime.is_null() {
        return;
    }
    // SAFETY: the caller's.
    let runtime = unsafe { Box::from_raw(runtime) };
    let _ = catch_unwind(AssertUnwindSafe(|| drop(runtime)));
}

/// Moves up to `capacity` queued events to `events`, and their number to `count`. Waits up to
/// `timeout_ms` milliseconds for the first; 0 returns at once, as a game's frame wants. Each
/// event is then the caller's to release.
///
/// Events of one channel or call arrive in order. A call stops reading while about 64 of its
/// messages are not polled and released, which holds its server back. While one of its sends waits
/// for room, it reads on for the status that may have ended the call, up to 4096 messages or 16 MiB
/// more.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `events` has room for `capacity`
/// events, and `count` for a number.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_runtime_poll(
    runtime: *const TrevrpcRuntime,
    events: *mut TrevrpcEvent,
    capacity: usize,
    timeout_ms: u32,
    count: *mut usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        if count.is_null() || (events.is_null() && capacity != 0) {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let timeout = Duration::from_millis(timeout_ms.into());
        let taken = runtime.poll(capacity, timeout);
        // SAFETY: the caller's; it is not null.
        unsafe { count.write(taken.len()) };
        for (index, event) in taken.into_iter().enumerate() {
            // SAFETY: the caller's; at most `capacity` events were taken.
            unsafe { events.add(index).write(event.into()) };
        }
        Ok(())
    })
}

/// Has the runtime call `wake` with `context` when an event arrives and none was queued, for an
/// application that waits for other things too, in an event loop, and so cannot wait in
/// `trevrpc_runtime_poll`. Null calls nothing, as at first.
///
/// Once woken, poll until fewer events come than there was room for: `wake` is not called for
/// events that join others. It is called at once, on this thread, if there are events already, and
/// may be called when there are none any more.
///
/// When this returns, the `wake` set before is not running and will not be called again. The same
/// is true of the last one when `trevrpc_runtime_free` returns.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `wake` is null or a function that any
/// thread may call with `context`, which it does while it holds locks of the runtime. So `wake`
/// must be quick, call no function of this library and not wait for a thread that does: all it
/// should do is signal the event loop. It must not unwind either.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_runtime_set_wake(
    runtime: *const TrevrpcRuntime,
    wake: Option<unsafe extern "C" fn(context: *mut c_void)>,
    context: *mut c_void,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        runtime.set_wake(wake.map(|call| Wake { call, context }));
        Ok(())
    })
}

/// Frees the data of an event, and empties the event so that releasing it again does nothing.
///
/// # Safety
///
/// `event` is null or an event that `trevrpc_runtime_poll` wrote, of which no other copy was
/// released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_event_release(event: *mut TrevrpcEvent) {
    // SAFETY: the caller's.
    let Some(event) = (unsafe { event.as_mut() }) else {
        return;
    };
    let buffer = std::mem::replace(&mut event.buffer, ptr::null_mut());
    event.data = ptr::null();
    event.len = 0;
    event.metadata_len = 0;
    event.details_len = 0;
    if !buffer.is_null() {
        // SAFETY: it came from Box::into_raw, and the event no longer has it.
        drop(unsafe { Box::from_raw(buffer) });
    }
}

/// Points `key` and `value` to the metadata entry `index` of an event, in no particular order,
/// until the event is released. Returns `INVALID_ARGUMENT` when it has no such entry.
///
/// # Safety
///
/// `event` is an event that `trevrpc_runtime_poll` wrote, and `key` and `value` have room for
/// bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_event_metadata(
    event: *const TrevrpcEvent,
    index: usize,
    key: *mut TrevrpcBytes,
    value: *mut TrevrpcBytes,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let buffer = unsafe { event_buffer(event) }?;
        let (name, content) = buffer
            .metadata
            .get(index)
            .ok_or(TrevrpcResult::InvalidArgument)?;
        // SAFETY: the caller's.
        unsafe { write_pair(key, name, value, content) }
    })
}

/// Points `type_name` to the full protobuf name of the status detail `index` of an event, and
/// `value` to the encoded message, until the event is released. Returns `INVALID_ARGUMENT` when it
/// has no such detail.
///
/// # Safety
///
/// `event` is an event that `trevrpc_runtime_poll` wrote, and `type_name` and `value` have room
/// for bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_event_detail(
    event: *const TrevrpcEvent,
    index: usize,
    type_name: *mut TrevrpcBytes,
    value: *mut TrevrpcBytes,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let buffer = unsafe { event_buffer(event) }?;
        let detail = buffer
            .details
            .get(index)
            .ok_or(TrevrpcResult::InvalidArgument)?;
        // SAFETY: the caller's.
        unsafe { write_pair(type_name, detail.type_name(), value, detail.value()) }
    })
}

/// What the event at `event` holds.
///
/// # Safety
///
/// `event` is null or an event that `trevrpc_runtime_poll` wrote and that is not released before
/// `'a` ends.
unsafe fn event_buffer<'a>(event: *const TrevrpcEvent) -> Result<&'a TrevrpcBuffer, TrevrpcResult> {
    // SAFETY: the caller's; the buffer of an event is null or alive.
    unsafe { event.as_ref().and_then(|event| event.buffer.as_ref()) }
        .ok_or(TrevrpcResult::InvalidArgument)
}

/// Points `name` and `value` to a named value.
///
/// # Safety
///
/// Both are null or have room for bytes.
unsafe fn write_pair(
    name: *mut TrevrpcBytes,
    text: &str,
    value: *mut TrevrpcBytes,
    bytes: &[u8],
) -> Result<(), TrevrpcResult> {
    if name.is_null() || value.is_null() {
        return Err(TrevrpcResult::InvalidArgument);
    }
    // SAFETY: the caller's; they are not null.
    unsafe {
        name.write(text.as_bytes().into());
        value.write(bytes.into());
    }
    Ok(())
}

/// Starts connecting a channel, and writes its handle to `channel`. A `CHANNEL_CONNECTED` or
/// `CHANNEL_CLOSED` event follows.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `options` points to options whose
/// bytes are valid, and `channel` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_connect(
    runtime: *const TrevrpcRuntime,
    options: *const TrevrpcChannelOptions,
    channel: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        if channel.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        // SAFETY: the caller's.
        let (url, server_name, roots, metadata) = unsafe {
            (
                options.url.to_text()?,
                options.server_name.to_text()?,
                options.root_certificates.as_slice()?.to_vec(),
                read_metadata(options.metadata, options.metadata_len)?,
            )
        };
        let connect = Connect {
            url,
            server_name: (!server_name.is_empty()).then_some(server_name),
            roots,
            timeout: millis(options.connect_timeout_ms),
            tcp_fallback: options.quic_only == 0,
            congestion_control: congestion_control(options.congestion_control)?,
            metadata,
        };
        let handle = runtime.connect(connect, options.user_data);
        // SAFETY: the caller's; it is not null.
        unsafe { channel.write(handle) };
        Ok(())
    })
}

/// Replaces the metadata that joins every call of a channel, for the calls that start from now on,
/// such as when a token is renewed.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `metadata` points to `len` entries
/// whose bytes are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_set_metadata(
    runtime: *const TrevrpcRuntime,
    channel: u64,
    metadata: *const TrevrpcMetadata,
    len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (runtime, metadata) = unsafe { (runtime_ref(runtime)?, read_metadata(metadata, len)?) };
        done(runtime.set_metadata(channel, metadata))
    })
}

/// Closes a channel, or gives up connecting it. Its calls fail. A `CHANNEL_CLOSED` event follows.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_close(
    runtime: *const TrevrpcRuntime,
    channel: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { runtime_ref(runtime) }?.close_channel(channel)))
}

/// Starts a unary call that sends `request`, an encoded message, and writes its handle to `call`.
/// A `MESSAGE` event follows if it succeeds, and then `CALL_ENDED`.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `options` points to options whose
/// bytes are valid, as are those of `request`, and `call` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_unary(
    runtime: *const TrevrpcRuntime,
    channel: u64,
    options: *const TrevrpcCallOptions,
    request: TrevrpcBytes,
    call: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        // SAFETY: the caller's.
        let request = unsafe { request.as_slice() }?.to_vec();
        if call.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let (method, call_options) = call_options(options)?;
        let handle = runtime.unary(channel, method, request, call_options, options.user_data)?;
        // SAFETY: the caller's; it is not null.
        unsafe { call.write(handle) };
        Ok(())
    })
}

/// Starts a bidirectional-streaming call, and writes its handle to `call`. It takes messages at
/// once. `MESSAGE` and `SEND_READY` events follow, and then `CALL_ENDED`.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. `options` points to options whose
/// bytes are valid, and `call` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_bidi(
    runtime: *const TrevrpcRuntime,
    channel: u64,
    options: *const TrevrpcCallOptions,
    call: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        if call.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let (method, call_options) = call_options(options)?;
        let handle = runtime.bidi(channel, method, call_options, options.user_data)?;
        // SAFETY: the caller's; it is not null.
        unsafe { call.write(handle) };
        Ok(())
    })
}

/// Sends an encoded message on a bidirectional-streaming call. It copies the message and never
/// waits: with `WOULD_BLOCK` the message was not taken, and a `SEND_READY` event follows once the
/// call takes messages again. `options` may be null.
///
/// Do not take `WOULD_BLOCK` for a sign of a slow network: seconds of messages may be on their way
/// before a call has no room. A game that sends state that each tick replaces should make it
/// DROPPABLE, give each tick a group, and call `trevrpc_call_supersede` before each send.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed. The bytes of `message` are valid,
/// and `options` is null or points to options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_send(
    runtime: *const TrevrpcRuntime,
    call: u64,
    message: TrevrpcBytes,
    options: *const TrevrpcMessageOptions,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (runtime, message) = unsafe { (runtime_ref(runtime)?, message.as_slice()?) };
        // SAFETY: the caller's.
        let options = match unsafe { options.as_ref() } {
            Some(options) => message_options(*options)?,
            None => MessageOptions::new(),
        };
        done(runtime.send(call, message, options))
    })
}

/// Abandons the messages of a call that are not fully sent yet and that newer ones replace: those
/// of the groups below `before_group`, if it is not 0, and those of the layer `from_layer` and
/// above, if it is not 0. With both 0 it abandons them all. Call it before sending the newer one.
///
/// Groups last: a message of a group below `before_group` that is still queued, or sent later, is
/// dropped as well. So give every message of the call a group, or none. Without a group, messages
/// that are still queued in the client are not abandoned.
///
/// It reaches only the messages that `TrevrpcMessageOptions` describes, and does nothing for the
/// others.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_supersede(
    runtime: *const TrevrpcRuntime,
    call: u64,
    before_group: u64,
    from_layer: u32,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let runtime = unsafe { runtime_ref(runtime) }?;
        let from_layer = layer(from_layer)?;
        let filters = [
            (before_group != 0).then(|| SupersedeFilter::before_group(before_group)),
            (from_layer != 0).then(|| SupersedeFilter::from_layer(from_layer)),
        ];
        let filters = filters.into_iter().flatten().collect::<Vec<_>>();
        done(runtime.supersede(call, &filters))
    })
}

/// Finishes the requests of a bidirectional-streaming call, after the messages it took. The
/// server may still send.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_finish(
    runtime: *const TrevrpcRuntime,
    call: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { runtime_ref(runtime) }?.finish(call)))
}

/// Cancels a call. Its `CALL_ENDED` event follows, with the code CANCELLED (1) unless the call
/// ended first, after the messages that were already queued.
///
/// # Safety
///
/// `runtime` came from `trevrpc_runtime_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_cancel(
    runtime: *const TrevrpcRuntime,
    call: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { runtime_ref(runtime) }?.cancel(call)))
}

//! The `TrevRPC` client and server behind a C ABI, for the bindings of game engines and of languages
//! that call C.
//!
//! See `README.md` for the model, and `include/trevrpc.h` for the header `cbindgen` makes of this
//! file and `server.rs`.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose where a task looks for what its creator is still adding, \
              and the lint also takes a reference to the runtime for something with a drop"
)]

#[cfg_attr(
    not(feature = "server"),
    allow(dead_code, reason = "as for `serving`, below")
)]
mod authorizing;
mod events;
#[cfg_attr(
    not(feature = "server"),
    allow(
        dead_code,
        reason = "the linker drops what no function of the library leads to"
    )
)]
mod http;
mod queue;
mod runtime;
#[cfg(feature = "server")]
pub mod server;
#[cfg_attr(
    not(feature = "server"),
    allow(
        dead_code,
        reason = "the linker drops what no function of the library leads to"
    )
)]
mod serving;

use std::ffi::c_void;
use std::net::{IpAddr, SocketAddr};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use trevrpc::client::{CallOptions, ChannelConfig, TransportPolicy};
use trevrpc::codec::RawMessage;
use trevrpc::{
    CompressMessages, CompressStream, Compression, CongestionControl, ConnectionStats, Delivery,
    Dictionary, MessageOptions, Metadata, MethodDelivery, Priority, RpcKind, SupersedeFilter,
    TransportKind,
};
use trevrpc_binding::{Connect, Message, Method, Session};

use self::http::HttpHead;
use events::WakeFunction;
use queue::{ConnectOptions, Event, Queue};
use runtime::{Runtime, Trust};

/// The version of this ABI, which `trevrpc_abi_version` returns. It changes when a struct or a
/// function does.
pub const TREVRPC_ABI_VERSION: u32 = 10;

/// A number that is not known, or a time that has none.
pub const TREVRPC_UNKNOWN: u64 = u64::MAX;

/// What a function did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum TrevrpcResult {
    Ok = 0,
    /// The call has no room for the message, which was not taken, and a `SEND_READY` event says when to
    /// try again. Or the channel has no session yet, and a `CHANNEL_SESSION` event says when it has.
    WouldBlock = 1,
    /// A null pointer, text that is not UTF-8, a value out of range, or a handle of another kind than
    /// the function is for.
    InvalidArgument = 2,
    /// The channel, server or call has ended, or never existed.
    Ended = 3,
    /// The channel has not connected yet, or the server does not listen yet.
    NotConnected = 4,
    /// The call takes no more messages: it has only one, or they were finished. Or its headers, or the
    /// head of an HTTP response, were sent already, or it was accepted already.
    Finished = 5,
    /// A bug in the library.
    Internal = 6,
}

/// What happened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum TrevrpcEventKind {
    /// The channel has a connection: the first, after which it takes calls, or one that replaces a
    /// lost one, which it does by itself.
    ChannelConnected = 1,
    /// The channel ended: `code` and `text` say why it could not connect, and `code` is 0 when it
    /// was closed. The last event of a channel, which every channel gets exactly once.
    ChannelClosed = 2,
    /// The call has messages, which `trevrpc_call_receive` takes. The next event of this kind, and
    /// `CALL_ENDED`, or `REQUESTS_ENDED` of a call to a server, only come after that.
    Readable = 3,
    /// The call took messages again when this was queued, after a send that returned
    /// `WOULD_BLOCK`. Sends since then may have filled it, so a send can be refused again, which
    /// another of these follows.
    SendReady = 4,
    /// The call ended with the status `code`, whose message is `text`, and `trailers`. A unary call
    /// that succeeded has its response in `message`, and `headers`. The last event of a call, which
    /// every call that this side started gets exactly once.
    ///
    /// A call to a server only gets it when it ended before `trevrpc_call_end` did that: the client
    /// cancelled it (1) or is gone (14), its deadline passed (4), the server stops (14), or the
    /// library ended it, with the code and message that it answered with. That is 8 for a request or
    /// response that is too large, 3 for a request that is not valid, and 14 for a call that streams
    /// responses and got none for longer than `stream_idle_timeout_ms`. One that `trevrpc_call_accept` accepted gets it, with the
    /// code CANCELLED (1), when it ends without `CALL_RECEIVED`: the server does not have its method
    /// or has `max_calls` already, or the client has to send the call again, which then is another one.
    CallEnded = 5,
    /// The server sent `headers`, on a streaming call. It comes before the call's first message, and
    /// only when there are any.
    Headers = 6,
    /// The channel lost its connection. It reconnects by itself, which `CHANNEL_CONNECTED` follows.
    /// Calls started meanwhile have it try to connect at once, and fail if that attempt does.
    ChannelDisconnected = 7,
    /// The server takes calls, at the ports that `trevrpc_server_ports` says.
    ServerListening = 8,
    /// The server ended: `code` and `text` say why it could not listen, or failed, and `code` is 0
    /// when it was stopped. The last event of a server, which every server gets exactly once. Its
    /// calls ended before, but their events may be in other queues.
    ServerStopped = 9,
    /// A call to a server arrived: `handle` is the call, `user_data` its route's, and `headers` the
    /// metadata of the request. A method that takes one message has it in `message`. The others have
    /// `READABLE` events, and then `REQUESTS_ENDED`. Answer it with `trevrpc_call_end`, after
    /// `trevrpc_call_send` if the method streams its responses.
    CallReceived = 10,
    /// The client finished the requests of a call to a server, if `code` is 0. Otherwise they failed,
    /// as `text` says. It comes after the last message.
    RequestsEnded = 11,
    /// The channel has a session, after a `trevrpc_channel_session` that returned `WOULD_BLOCK`. A
    /// connection of the channel may have resumed it since, which another of these follows.
    ChannelSession = 12,
    /// An HTTP request that is no call arrived at a server with `http_requests`: `handle` is the
    /// request, `user_data` the server's, `http` what it asks for, and `headers` its headers, of which
    /// several can have the same name.
    ///
    /// Its handle is used as that of a call to the server. `trevrpc_call_receive` takes the parts of
    /// its body, after `READABLE` events, and `REQUESTS_ENDED` says that there are no more. Answer it
    /// with `trevrpc_http_respond`, then with `trevrpc_call_send` for each part of the body, and with
    /// `trevrpc_call_end`. A `CALL_ENDED` event says that it ended before that, as its client gave it
    /// up or is gone (1), or the server stops (14).
    HttpRequest = 13,
    /// A call arrived at a server with `authorize`: `handle` is the call, `user_data` the server's,
    /// `text` the path of the method, which the server may not have, and `headers` the metadata.
    /// `trevrpc_call_info` says the rest. Accept it with `trevrpc_call_accept`, or refuse it with
    /// `trevrpc_call_end`, after which nothing more is heard of it.
    ///
    /// `CALL_RECEIVED` follows with the same handle, in the same queue, if it was accepted and the
    /// server has the method. Otherwise, and when the call ends before it is decided on, `CALL_ENDED`
    /// does.
    CallAuthorize = 14,
    /// A call to a server with `report_starts` started, as `report` says: any call, also of a method that
    /// the server does not have, or one that is refused. `handle` is the server, whose queue gets these.
    ///
    /// When 16384 of these and of `CALL_FINISHED` wait to be polled, the calls that start are left out,
    /// with both of their events, and counted in the `unreported` of the others.
    CallStarted = 15,
    /// A call to a server with `report_ends` finished, with `code` and `text`, which may say what the
    /// client does not hear. Every one that a `CALL_STARTED` event was of does, before `SERVER_STOPPED`.
    CallFinished = 16,
}

/// The version of HTTP that a request came over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum TrevrpcHttpVersion {
    /// HTTP/1.1 or 1.0, over TLS on TCP.
    Http1 = 1,
    /// HTTP/2, over TLS on TCP.
    Http2 = 2,
    /// HTTP/3, over QUIC.
    Http3 = 3,
}

/// What a method's calls send and receive.
#[repr(C)]
pub enum TrevrpcMethodKind {
    /// One message each way.
    Unary = 0,
    /// Messages to the server, and one back.
    ClientStreaming = 1,
    /// One message to the server, and messages back.
    ServerStreaming = 2,
    /// Messages both ways, at the same time.
    BidirectionalStreaming = 3,
}

/// How a connection reaches its peer. A channel takes the first three.
#[repr(C)]
pub enum TrevrpcTransport {
    /// QUIC, and `QMux` over TLS on TCP where UDP is blocked. As the transport of a connection, that
    /// there is none.
    Auto = 0,
    Quic = 1,
    /// `QMux` over TLS on TCP.
    Qmux = 2,
    /// WebTransport, for browsers.
    WebTransport = 3,
    /// `QMux` over WebSocket on TCP, for browsers.
    WebSocket = 4,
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

/// The congestion controller of QUIC connections, which decides how fast this side sends. The peer
/// picks its own for what it sends, and connections over TCP use the kernel's.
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

/// An entry of metadata, or a status detail. The key of metadata is text, which may have ASCII letters,
/// digits, '.', '_' and '-', and is sent in lowercase. The key of a detail is the full protobuf name of
/// the encoded message that is its value.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrevrpcMetadata {
    pub key: TrevrpcBytes,
    pub value: TrevrpcBytes,
}

/// What a message is, for `trevrpc_call_supersede`. It stays with the sender, and matters only to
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

/// A zstd dictionary, in zstd's format, and the full protobuf names of the messages that it
/// compresses.
#[repr(C)]
pub struct TrevrpcDictionary {
    pub data: TrevrpcBytes,
    pub messages: *const TrevrpcBytes,
    pub messages_len: usize,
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
    /// Nonzero to trust `root_certificates` alone.
    pub only_root_certificates: u32,
    /// The client's own certificate and those that signed it, and its private key, in PEM, for servers
    /// that ask for one. Both or neither.
    pub certificate: TrevrpcBytes,
    pub private_key: TrevrpcBytes,
    /// A `TrevrpcTransport`.
    pub transport: u32,
    /// Where the server listens on TCP, if that is not the URL's host and port. Both or neither.
    pub tcp_host: TrevrpcBytes,
    pub tcp_port: u32,
    /// Bounds each connection attempt, or 0 for the default, as in the next four.
    pub connect_timeout_ms: u32,
    /// How long a connection hears nothing of its server before it counts as lost.
    pub idle_timeout_ms: u32,
    /// How long sent data may go unacknowledged on TCP before the connection counts as lost.
    pub tcp_user_timeout_ms: u32,
    /// How long QUIC gets before TCP is tried next to it.
    pub fallback_delay_ms: u32,
    /// How often a channel that fell back to TCP tries QUIC again.
    pub reprobe_interval_ms: u32,
    /// A `TrevrpcCongestionControl`.
    pub congestion_control: u32,
    /// The least and the most QUIC connections that a busy channel spreads its calls over, or 0 for
    /// the default.
    pub min_quic_connections: u32,
    pub max_quic_connections: u32,
    /// Nonzero for QUIC connections to keep backup paths open, from the addresses that
    /// `trevrpc_channel_set_backup_addresses` names, so that calls go on when the network they use
    /// fails. The server has to support it too.
    pub multipath: u32,
    /// The most bytes of a message, or 0 for the default, 4 MiB.
    pub max_message_size: usize,
    /// The zstd level of the messages that methods compress, or 0 for the default, 1.
    pub compression_level: i32,
    /// Nonzero to not compress the fields that the schema marks for it.
    pub no_field_compression: u32,
    pub dictionaries: *const TrevrpcDictionary,
    pub dictionaries_len: usize,
    /// The most bytes that calls whose streams are compressed keep for that, or 0 for the default.
    pub stream_compression_memory: usize,
    /// Nonzero for calls of methods that allow it to be sent a round trip early when the channel
    /// reconnects.
    pub early_data: u32,
    /// A session of an earlier channel to the same server name that trusted the same roots, and had the
    /// same certificate, for the first QUIC connection to resume, or null. It is only read until the
    /// function returns.
    pub session: *const TrevrpcSession,
    /// Metadata that joins every call's own, such as a token, and that each connection sends once.
    /// `trevrpc_channel_set_metadata` changes it.
    pub metadata: *const TrevrpcMetadata,
    pub metadata_len: usize,
    /// Returned in the channel's events.
    pub user_data: u64,
}

/// What a method is, as its schema says. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcMethodOptions {
    /// `/package.Service/Method`.
    pub path: TrevrpcBytes,
    /// A `TrevrpcMethodKind`.
    pub kind: u32,
    /// The full protobuf names of the messages, by which the dictionaries of a channel are for them,
    /// or empty.
    pub request_type: TrevrpcBytes,
    pub response_type: TrevrpcBytes,
    /// A `TrevrpcDelivery` each, for the messages of a direction that streams them.
    pub request_delivery: u32,
    pub response_delivery: u32,
    /// Nonzero to compress the messages of a direction.
    pub compress_requests: u32,
    pub compress_responses: u32,
    /// Nonzero to compress the messages of a direction against the earlier ones of the call.
    pub compress_request_stream: u32,
    pub compress_response_stream: u32,
    /// Nonzero if a call may be sent early, which somebody on the path can repeat (see
    /// `TrevrpcChannelOptions` and `TrevrpcServerOptions`).
    pub early_data: u32,
}

/// How to make a call. Zero every field that is not set.
#[repr(C)]
pub struct TrevrpcCallOptions {
    /// The call's deadline from now, or 0 for none.
    pub timeout_ms: u32,
    /// Nonzero for the call to have the priority below among those of its connection.
    pub has_priority: u32,
    /// From 0, the most urgent, to 7.
    pub urgency: u32,
    /// Nonzero to share the connection with other calls as urgent instead of taking turns.
    pub incremental: u32,
    /// Nonzero if `trevrpc_call_set_priority` will change the priority.
    pub priority_updates: u32,
    /// Nonzero for the messages of a streaming call to say when they arrived.
    pub message_timing: u32,
    /// The call's metadata, which wins over the channel's for a key both have.
    pub metadata: *const TrevrpcMetadata,
    pub metadata_len: usize,
    /// Returned in the call's events.
    pub user_data: u64,
}

/// What the transport knows about a connection, and `TREVRPC_UNKNOWN` for what it does
/// not. Times are in nanoseconds.
#[repr(C)]
pub struct TrevrpcStats {
    /// A `TrevrpcTransport`, `AUTO` while the channel has no connection.
    pub transport: u32,
    pub smoothed_rtt: u64,
    pub min_rtt: u64,
    pub latest_rtt: u64,
    pub rtt_variation: u64,
    /// In bytes.
    pub congestion_window: u64,
    pub bytes_sent: u64,
    pub packets_sent: u64,
    pub bytes_lost: u64,
    pub packets_lost: u64,
}

/// What the open QUIC connections of a channel carried, which is nothing over `QMux`.
#[repr(C)]
pub struct TrevrpcWire {
    /// The bytes of the UDP payloads they sent and received.
    pub bytes_sent: u64,
    pub bytes_received: u64,
    /// The DATAGRAM frames they received, one for each message that came as a datagram.
    pub datagrams_received: u64,
}

/// A message that arrived. Its times are in nanoseconds since the call started, and `TREVRPC_UNKNOWN`
/// unless the call has `message_timing`, which one to a server has not.
#[repr(C)]
pub struct TrevrpcMessage {
    /// Null when it is empty.
    pub body: TrevrpcBytes,
    pub first_byte_at: u64,
    pub last_byte_at: u64,
    /// The bytes of the message as it was sent, compressed if it was.
    pub wire_size: usize,
    /// The bytes of it that arrived after the read that brought its first one.
    pub later_bytes: usize,
}

/// What keeps messages alive.
pub struct TrevrpcMessagesBuffer {
    #[expect(dead_code, reason = "held for its memory")]
    messages: Vec<TrevrpcMessage>,
    #[expect(dead_code, reason = "held for its memory")]
    bodies: Vec<Bytes>,
}

/// Messages that arrived, in order. Release them with `trevrpc_messages_release`.
#[repr(C)]
pub struct TrevrpcMessages {
    /// Null when there are none.
    pub items: *const TrevrpcMessage,
    pub len: usize,
    /// Private.
    pub buffer: *mut TrevrpcMessagesBuffer,
}

/// What a server reports of a call. `CALL_STARTED` and `CALL_FINISHED` have one each.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct TrevrpcCallReport {
    /// A number that both events have, and those of no other call. It is not a handle.
    pub call: u64,
    /// The path of the method, or empty if the call named none.
    pub path: TrevrpcBytes,
    /// Nonzero if the server has the method. Otherwise the path is whatever the client sent, up to 256
    /// bytes of it. So do not count calls by it, or clients can have you keep any number of counters.
    pub registered: u32,
    /// The `TrevrpcMethodKind` that the client called the method as, or `TREVRPC_NONE` if its request
    /// could not be read.
    pub kind: u32,
    /// A `TrevrpcTransport`.
    pub transport: u32,
    /// The client's address, as in `TrevrpcCallInfo`.
    pub address: [u8; 16],
    pub address_len: u32,
    pub port: u32,
    /// The bytes of the request message, of a method that takes one.
    pub request_size: usize,
    /// The bytes of all response messages, once the call finished.
    pub response_size: usize,
    /// The nanoseconds that the call took, once it finished.
    pub elapsed: u64,
    /// How many calls the server left out so far, as too many of these events waited.
    pub unreported: u64,
}

/// What an HTTP request asks for.
#[repr(C)]
pub struct TrevrpcHttpRequest {
    /// Such as `GET`.
    pub method: TrevrpcBytes,
    /// The host that the client names, with the port if it does so, or empty.
    pub authority: TrevrpcBytes,
    /// The path, and the query after a '?' if there is one, as they were sent.
    pub path: TrevrpcBytes,
    /// A `TrevrpcHttpVersion`, which also says whether the connection is over QUIC or TCP.
    pub version: u32,
    /// The client's IP address, as in `TrevrpcCallInfo`.
    pub address: [u8; 16],
    pub address_len: u32,
    pub port: u32,
}

/// What an HTTP request asks for, and what it points to.
struct HttpBuffer {
    request: TrevrpcHttpRequest,
    #[expect(dead_code, reason = "held for its memory")]
    owned: (String, Vec<u8>, String),
}

impl HttpBuffer {
    fn new(head: HttpHead) -> (Self, Entries) {
        let (address, address_len, port) = address(head.address);
        // The text and bytes stay where they are when their owners move.
        let request = TrevrpcHttpRequest {
            method: head.method.as_bytes().into(),
            authority: head.authority.as_slice().into(),
            path: head.path.as_bytes().into(),
            version: head.version,
            address,
            address_len,
            port,
        };
        let owned = (head.method, head.authority, head.path);
        (Self { request, owned }, Entries::new(head.headers))
    }
}

/// An IP address, how long it is, and a port, as `TrevrpcCallInfo` has them.
fn address(address: Option<SocketAddr>) -> ([u8; 16], u32, u32) {
    let mut bytes = [0; 16];
    let len = match address.map(|address| address.ip()) {
        Some(IpAddr::V4(ip)) => {
            bytes[..4].copy_from_slice(&ip.octets());
            4
        }
        Some(IpAddr::V6(ip)) => {
            bytes = ip.octets();
            16
        }
        None => 0,
    };
    (
        bytes,
        len,
        address.map_or(0, |address| address.port().into()),
    )
}

/// What keeps the data of an event alive.
#[derive(Default)]
pub struct TrevrpcEventBuffer {
    http: Option<HttpBuffer>,
    path: String,
    report: Option<TrevrpcCallReport>,
    message: Bytes,
    text: String,
    headers: Entries,
    trailers: Entries,
    details: Entries,
}

/// Entries, and what they point to.
#[derive(Default)]
struct Entries {
    entries: Vec<TrevrpcMetadata>,
    #[expect(dead_code, reason = "held for its memory")]
    owned: Vec<(String, Vec<u8>)>,
}

impl Entries {
    fn new(owned: Vec<(String, Vec<u8>)>) -> Self {
        // The text and bytes stay where they are when their owners move.
        let entries = owned.iter().map(|(key, value)| TrevrpcMetadata {
            key: key.as_bytes().into(),
            value: value.as_slice().into(),
        });
        Self {
            entries: entries.collect(),
            owned,
        }
    }

    const fn as_ptr(&self) -> *const TrevrpcMetadata {
        if self.entries.is_empty() {
            ptr::null()
        } else {
            self.entries.as_ptr()
        }
    }
}

/// Something that happened to a channel, a server or a call. What it points to is valid until
/// `trevrpc_event_release`, even after the queue and the runtime are freed.
#[repr(C)]
pub struct TrevrpcEvent {
    pub kind: TrevrpcEventKind,
    /// The status code of `CHANNEL_CLOSED`, `CALL_ENDED`, `CALL_FINISHED`, `SERVER_STOPPED` and
    /// `REQUESTS_ENDED`, numbered as gRPC's, otherwise 0.
    pub code: u32,
    /// The channel, server or call, or the HTTP request.
    pub handle: u64,
    /// The `user_data` of the channel's, server's or call's options, or of the route of a call to a
    /// server, or of the server of an HTTP request. A call that is to be authorized has the server's,
    /// also when it ends.
    pub user_data: u64,
    /// The status message, in UTF-8, or the path of the method of `CALL_AUTHORIZE`.
    pub text: TrevrpcBytes,
    /// The response of a unary call that succeeded, or the request of `CALL_RECEIVED`.
    pub message: TrevrpcBytes,
    /// The response headers, of `HEADERS`, and of a unary call that succeeded, or the metadata of
    /// `CALL_RECEIVED` and `CALL_AUTHORIZE`, or the headers of `HTTP_REQUEST`.
    pub headers: *const TrevrpcMetadata,
    pub headers_len: usize,
    /// The metadata of the status.
    pub trailers: *const TrevrpcMetadata,
    pub trailers_len: usize,
    /// The details of the status.
    pub details: *const TrevrpcMetadata,
    pub details_len: usize,
    /// What an `HTTP_REQUEST` asks for, otherwise null.
    pub http: *const TrevrpcHttpRequest,
    /// What `CALL_STARTED` and `CALL_FINISHED` report, otherwise null.
    pub report: *const TrevrpcCallReport,
    /// Private.
    pub buffer: *mut TrevrpcEventBuffer,
}

/// The network threads that carry the channels and servers of its queues. A process needs only one.
pub struct TrevrpcRuntime(Runtime);

/// Channels, servers, calls and their events. Every function that takes one may be called from any
/// thread, at the same time as others, except `trevrpc_queue_free`. A program that has an event loop
/// on each of several threads gives each a queue of its own.
pub struct TrevrpcQueue(Queue);

/// A TLS session, with which a connection to the same server takes a round trip less, and a call of a
/// method that allows it can be sent early (see `TrevrpcChannelOptions`). Only one connection can
/// resume it.
pub struct TrevrpcSession(Session);

/// A method, which any number of calls on any channel, and of servers, can be of.
pub struct TrevrpcMethod(Arc<Method>);

impl From<Event> for TrevrpcEvent {
    fn from(event: Event) -> Self {
        let entries = |metadata: Metadata| Entries::new(metadata.into_iter().collect());
        let mut code = 0;
        let mut buffer = TrevrpcEventBuffer {
            message: event.body,
            text: event.path,
            headers: entries(event.headers),
            ..TrevrpcEventBuffer::default()
        };
        if let Some(head) = event.http {
            let (http, headers) = HttpBuffer::new(*head);
            (buffer.http, buffer.headers) = (Some(http), headers);
        }
        if let Some(status) = event.status {
            let details = status.details().iter();
            let details =
                details.map(|detail| (detail.type_name().to_owned(), detail.value().to_vec()));
            buffer.details = Entries::new(details.collect());
            buffer.trailers = entries(status.metadata().clone());
            let (status_code, text) = status.into_parts();
            code = status_code.as_u32();
            buffer.text = text;
        }
        if let Some((report, unreported)) = event.report {
            let (address, address_len, port) = address(report.address);
            let end = report.end.as_ref();
            buffer.report = Some(TrevrpcCallReport {
                call: report.call,
                path: TrevrpcBytes::EMPTY,
                registered: report.registered.into(),
                kind: report.kind.map_or(u32::MAX, kind_number),
                transport: transport_number(report.transport),
                address,
                address_len,
                port,
                request_size: report.request_size,
                response_size: end.map_or(0, |end| end.response_size),
                elapsed: end.map_or(0, |end| nanoseconds(Some(end.elapsed))),
                unreported,
            });
            buffer.path = report.path;
        }
        let mut raw = Self {
            kind: event.kind,
            code,
            handle: event.handle,
            user_data: event.user_data,
            text: TrevrpcBytes::EMPTY,
            message: TrevrpcBytes::EMPTY,
            headers: ptr::null(),
            headers_len: 0,
            trailers: ptr::null(),
            trailers_len: 0,
            details: ptr::null(),
            details_len: 0,
            http: ptr::null(),
            report: ptr::null(),
            buffer: ptr::null_mut(),
        };
        // Most events have nothing to keep.
        if buffer.is_empty() {
            return raw;
        }
        if let Some(report) = &mut buffer.report {
            report.path = buffer.path.as_bytes().into();
        }
        let buffer = Box::new(buffer);
        raw.text = buffer.text.as_bytes().into();
        raw.message = buffer.message.as_ref().into();
        raw.headers = buffer.headers.as_ptr();
        raw.headers_len = buffer.headers.entries.len();
        raw.trailers = buffer.trailers.as_ptr();
        raw.trailers_len = buffer.trailers.entries.len();
        raw.details = buffer.details.as_ptr();
        raw.details_len = buffer.details.entries.len();
        let buffer = Box::into_raw(buffer);
        // SAFETY: it was just made, and only the event has it. Nothing changes or frees it before the
        // event is released.
        let (http, report) = unsafe { (&(*buffer).http, &(*buffer).report) };
        raw.http = http
            .as_ref()
            .map_or_else(ptr::null, |http| &raw const http.request);
        raw.report = report.as_ref().map_or_else(ptr::null, ptr::from_ref);
        raw.buffer = buffer;
        raw
    }
}

impl TrevrpcEventBuffer {
    fn is_empty(&self) -> bool {
        self.http.is_none()
            && self.message.is_empty()
            && self.text.is_empty()
            && self.report.is_none()
            && [&self.headers, &self.trailers, &self.details]
                .iter()
                .all(|entries| entries.entries.is_empty())
    }
}

fn nanoseconds(duration: Option<Duration>) -> u64 {
    duration.map_or(TREVRPC_UNKNOWN, |duration| {
        u64::try_from(duration.as_nanos()).unwrap_or(TREVRPC_UNKNOWN)
    })
}

impl From<ConnectionStats> for TrevrpcStats {
    fn from(stats: ConnectionStats) -> Self {
        let count = |count: Option<u64>| count.unwrap_or(TREVRPC_UNKNOWN);
        Self {
            transport: transport_number(stats.transport),
            smoothed_rtt: nanoseconds(stats.smoothed_rtt),
            min_rtt: nanoseconds(stats.min_rtt),
            latest_rtt: nanoseconds(stats.latest_rtt),
            rtt_variation: nanoseconds(stats.rtt_variation),
            congestion_window: count(stats.congestion_window),
            bytes_sent: count(stats.bytes_sent),
            packets_sent: count(stats.packets_sent),
            bytes_lost: count(stats.bytes_lost),
            packets_lost: count(stats.packets_lost),
        }
    }
}

/// The `TrevrpcTransport` of a connection.
const fn transport_number(transport: Option<TransportKind>) -> u32 {
    match transport {
        None => 0,
        Some(TransportKind::Quic) => 1,
        Some(TransportKind::Qmux) => 2,
        Some(TransportKind::WebTransport) => 3,
        Some(TransportKind::WebSocket) => 4,
    }
}

/// The `TrevrpcMethodKind` of a call.
const fn kind_number(kind: RpcKind) -> u32 {
    match kind {
        RpcKind::Unary => 0,
        RpcKind::ClientStreaming => 1,
        RpcKind::ServerStreaming => 2,
        RpcKind::BidirectionalStreaming => 3,
    }
}

impl TrevrpcMessages {
    const NONE: Self = Self {
        items: ptr::null(),
        len: 0,
        buffer: ptr::null_mut(),
    };

    fn new(messages: impl IntoIterator<Item = Message>, started: Instant) -> Self {
        let since = |at: Instant| nanoseconds(Some(at.saturating_duration_since(started)));
        let (messages, bodies): (Vec<_>, Vec<_>) = messages
            .into_iter()
            .map(|(body, timing)| {
                let message = TrevrpcMessage {
                    // The bytes stay where they are when their owner moves.
                    body: body.as_ref().into(),
                    first_byte_at: timing.map_or(TREVRPC_UNKNOWN, |at| since(at.first_byte_at)),
                    last_byte_at: timing.map_or(TREVRPC_UNKNOWN, |at| since(at.last_byte_at)),
                    wire_size: timing.map_or(0, |timing| timing.wire_size),
                    later_bytes: timing.map_or(0, |timing| timing.later_bytes),
                };
                (message, body)
            })
            .unzip();
        if messages.is_empty() {
            return Self::NONE;
        }
        Self {
            items: messages.as_ptr(),
            len: messages.len(),
            buffer: Box::into_raw(Box::new(TrevrpcMessagesBuffer { messages, bodies })),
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

/// The queue behind `queue`.
///
/// # Safety
///
/// `queue` is null or came from `trevrpc_queue_new` and is not freed before `'a` ends.
unsafe fn queue_ref<'a>(queue: *const TrevrpcQueue) -> Result<&'a Queue, TrevrpcResult> {
    // SAFETY: the caller's.
    unsafe { queue.as_ref() }
        .map(|queue| &queue.0)
        .ok_or(TrevrpcResult::InvalidArgument)
}

/// The `len` items at `items`.
///
/// # Safety
///
/// `items` points to `len` items, which nothing changes before `'a` ends, unless it is null.
const unsafe fn array<'a, T>(items: *const T, len: usize) -> Result<&'a [T], TrevrpcResult> {
    if len == 0 {
        return Ok(&[]);
    }
    match len.checked_mul(size_of::<T>()) {
        Some(size) if size <= isize::MAX.unsigned_abs() && !items.is_null() => {}
        _ => return Err(TrevrpcResult::InvalidArgument),
    }
    // SAFETY: the caller's; it is not null, and no longer than a slice may be.
    Ok(unsafe { std::slice::from_raw_parts(items, len) })
}

impl TrevrpcBytes {
    const EMPTY: Self = Self {
        data: ptr::null(),
        len: 0,
    };

    /// The bytes.
    ///
    /// # Safety
    ///
    /// `data` points to `len` bytes, which nothing changes before `'a` ends, unless it is null.
    const unsafe fn as_slice<'a>(self) -> Result<&'a [u8], TrevrpcResult> {
        // SAFETY: the caller's.
        unsafe { array(self.data, self.len) }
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
        if bytes.is_empty() {
            return Self::EMPTY;
        }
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
    if len > trevrpc::wire::MAX_METADATA_ENTRIES {
        return Err(TrevrpcResult::InvalidArgument);
    }
    // SAFETY: the caller's.
    unsafe { array(entries, len) }?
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
    Ok(message.with_urgency(to_urgency(options.urgency)?))
}

fn to_urgency(value: u32) -> Result<u8, TrevrpcResult> {
    match u8::try_from(value) {
        Ok(urgency @ 0..=7) => Ok(urgency),
        _ => Err(TrevrpcResult::InvalidArgument),
    }
}

/// The options of a call.
///
/// # Safety
///
/// The metadata of `options` is valid.
unsafe fn call_options(options: &TrevrpcCallOptions) -> Result<CallOptions, TrevrpcResult> {
    // SAFETY: the caller's.
    let metadata = unsafe { read_metadata(options.metadata, options.metadata_len) }?;
    let mut call = CallOptions::new().with_metadata_map(metadata);
    if let Some(timeout) = millis(options.timeout_ms) {
        call = call.with_timeout(timeout);
    }
    if let Some(priority) = priority(options.has_priority, options.urgency, options.incremental)? {
        call = call.with_priority(priority);
    }
    if options.priority_updates != 0 {
        call = call.with_priority_updates();
    }
    if options.message_timing != 0 {
        call = call.with_message_timing();
    }
    Ok(call)
}

fn count(value: u32) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

/// How messages are compressed at `level`, or the default for 0.
///
/// # Safety
///
/// `dictionaries` points to `len` dictionaries, unless it is null, and what they point to is valid.
unsafe fn compression(
    level: i32,
    dictionaries: *const TrevrpcDictionary,
    len: usize,
) -> Result<Compression, TrevrpcResult> {
    let mut compression = Compression::new().with_level(level);
    // SAFETY: the caller's.
    for dictionary in unsafe { array(dictionaries, len) }? {
        // SAFETY: the caller's.
        let (data, messages) = unsafe {
            (
                dictionary.data.as_slice()?,
                texts(dictionary.messages, dictionary.messages_len)?,
            )
        };
        compression = compression.with_dictionary(Dictionary::new(data).with_messages(messages));
    }
    Ok(compression)
}

/// The `len` texts at `items`.
///
/// # Safety
///
/// `items` points to `len` texts whose bytes are valid, unless it is null.
unsafe fn texts(items: *const TrevrpcBytes, len: usize) -> Result<Vec<String>, TrevrpcResult> {
    // SAFETY: the caller's.
    let items = unsafe { array(items, len) }?;
    items
        .iter()
        // SAFETY: the caller's.
        .map(|item| unsafe { item.to_text() })
        .collect()
}

/// The priority of a call, if it `has` one.
fn priority(has: u32, urgency: u32, incremental: u32) -> Result<Option<Priority>, TrevrpcResult> {
    if has == 0 {
        return Ok(None);
    }
    Ok(Some(Priority::new(to_urgency(urgency)?, incremental != 0)))
}

/// What a channel is connected with.
///
/// # Safety
///
/// What `options` points to is valid.
unsafe fn connect_options(
    options: &TrevrpcChannelOptions,
) -> Result<ConnectOptions, TrevrpcResult> {
    let policy = match options.transport {
        0 => TransportPolicy::Auto,
        1 => TransportPolicy::QuicOnly,
        2 => TransportPolicy::TcpOnly,
        _ => return Err(TrevrpcResult::InvalidArgument),
    };
    // SAFETY: the caller's.
    let session = unsafe { options.session.as_ref() }.map(|session| session.0.clone());
    // SAFETY: the caller's.
    let (url, server_name, roots, certificate, key, tcp_host, metadata, compression) = unsafe {
        (
            options.url.to_text()?,
            options.server_name.to_text()?,
            options.root_certificates.as_slice()?.to_vec(),
            options.certificate.as_slice()?.to_vec(),
            options.private_key.as_slice()?.to_vec(),
            options.tcp_host.to_text()?,
            read_metadata(options.metadata, options.metadata_len)?,
            compression(
                options.compression_level,
                options.dictionaries,
                options.dictionaries_len,
            )?,
        )
    };
    let mut config = ChannelConfig::new()
        .with_transport_policy(policy)
        .with_congestion_control(congestion_control(options.congestion_control)?)
        .with_compression(compression)
        .with_field_compression(options.no_field_compression == 0)
        .with_early_data(options.early_data != 0)
        .with_multipath(options.multipath != 0)
        .with_connection_metadata(metadata);
    if let Some(timeout) = millis(options.idle_timeout_ms) {
        config = config.with_idle_timeout(timeout);
    }
    if let Some(timeout) = millis(options.tcp_user_timeout_ms) {
        config = config.with_tcp_user_timeout(Some(timeout));
    }
    if let Some(delay) = millis(options.fallback_delay_ms) {
        config = config.with_fallback_delay(delay);
    }
    if let Some(interval) = millis(options.reprobe_interval_ms) {
        config = config.with_reprobe_interval(interval);
    }
    if options.min_quic_connections != 0 {
        config = config.with_min_quic_connections(count(options.min_quic_connections));
    }
    if options.max_quic_connections != 0 {
        config = config.with_max_quic_connections(count(options.max_quic_connections));
    }
    if options.max_message_size != 0 {
        config = config.with_max_frame_size(options.max_message_size);
    }
    if options.stream_compression_memory != 0 {
        config = config.with_stream_compression_memory(options.stream_compression_memory);
    }
    match u16::try_from(options.tcp_port) {
        Ok(0) if tcp_host.is_empty() => {}
        Ok(port) if port != 0 && !tcp_host.is_empty() => {
            config = config.with_tcp_host(tcp_host, port);
        }
        _ => return Err(TrevrpcResult::InvalidArgument),
    }
    Ok(ConnectOptions {
        connect: Connect {
            address: url,
            server_name: (!server_name.is_empty()).then_some(server_name),
            timeout: millis(options.connect_timeout_ms),
            config,
            quic_only: matches!(policy, TransportPolicy::QuicOnly),
        },
        trust: Trust {
            mozilla: options.only_root_certificates == 0,
            roots,
            // One without the other is an error once it is read.
            identity: (!certificate.is_empty() || !key.is_empty()).then_some((certificate, key)),
        },
        max_message_size: (options.max_message_size != 0).then_some(options.max_message_size),
        session,
        user_data: options.user_data,
    })
}

/// Returns `TREVRPC_ABI_VERSION` as the library was built with. A binding loaded at run time checks
/// it first.
#[unsafe(no_mangle)]
pub const extern "C" fn trevrpc_abi_version() -> u32 {
    TREVRPC_ABI_VERSION
}

/// The network threads of a runtime that is not told how many, unless `TREVRPC_WORKER_THREADS` says
/// otherwise. With many calls at once, one alone is the limit long before an event loop such as Nim's.
const WORKER_THREADS: usize = 2;

/// Creates a runtime with this many network threads. For 0, they are as many as the environment
/// variable `TREVRPC_WORKER_THREADS` says, or two. Returns null when the system gives it none.
#[unsafe(no_mangle)]
#[must_use]
pub extern "C" fn trevrpc_runtime_new(worker_threads: u32) -> *mut TrevrpcRuntime {
    let threads = || match count(worker_threads) {
        0 => trevrpc_binding::worker_threads(WORKER_THREADS),
        threads => threads,
    };
    match catch_unwind(|| Runtime::new(threads())) {
        Ok(Ok(runtime)) => Box::into_raw(Box::new(TrevrpcRuntime(runtime))),
        Ok(Err(_)) | Err(_) => ptr::null_mut(),
    }
}

/// Stops the runtime's threads. Free its queues first: what they start afterwards ends at once.
/// Waits up to 1.25 seconds, and usually far less, for the peers of channels and servers to hear that
/// these closed, and for the threads to end.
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
    // SAFETY: the caller's.
    unsafe { free(runtime) }
}

/// Frees what a function of this library made, unless it is null.
///
/// # Safety
///
/// `value` is null or came from `Box::into_raw`, and nothing uses it any more.
unsafe fn free<T>(value: *mut T) {
    if value.is_null() {
        return;
    }
    // SAFETY: the caller's.
    let value = unsafe { Box::from_raw(value) };
    let _ = catch_unwind(AssertUnwindSafe(|| drop(value)));
}

/// Creates a queue on the threads of `runtime`. Returns null when `runtime` is.
///
/// # Safety
///
/// `runtime` is null, or came from `trevrpc_runtime_new` and is not freed.
#[unsafe(no_mangle)]
#[must_use]
pub unsafe extern "C" fn trevrpc_queue_new(runtime: *const TrevrpcRuntime) -> *mut TrevrpcQueue {
    // SAFETY: the caller's.
    let Some(runtime) = (unsafe { runtime.as_ref() }) else {
        return ptr::null_mut();
    };
    let queue = Queue::new(Arc::clone(&runtime.0.threads));
    Box::into_raw(Box::new(TrevrpcQueue(queue)))
}

/// Cancels the calls of a queue, closes its channels, stops its servers and frees it, without waiting
/// for anything. Servers of other queues go on without it.
/// Events and messages that were taken stay valid; the others are gone.
///
/// # Safety
///
/// `queue` is null, or came from `trevrpc_queue_new` and no other function is using it, or uses it
/// afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_queue_free(queue: *mut TrevrpcQueue) {
    // SAFETY: the caller's.
    unsafe { free(queue) }
}

/// Moves up to `capacity` events to `events`, and their number to `count`: fewer mean that there are
/// no more. Waits up to `timeout_ms` milliseconds for the first; 0 returns at once, as a game's frame
/// wants. Each event is then the caller's to release.
///
/// Events of one channel, server or call arrive in order.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `events` has room for `capacity` events,
/// and `count` for a number.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_queue_poll(
    queue: *const TrevrpcQueue,
    events: *mut TrevrpcEvent,
    capacity: usize,
    timeout_ms: u32,
    count: *mut usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if count.is_null() || (events.is_null() && capacity != 0) {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let taken = queue.poll(capacity, Duration::from_millis(timeout_ms.into()));
        // SAFETY: the caller's; it is not null.
        unsafe { count.write(taken.len()) };
        for (index, event) in taken.into_iter().enumerate() {
            // SAFETY: the caller's; at most `capacity` events were taken.
            unsafe { events.add(index).write(event.into()) };
        }
        Ok(())
    })
}

/// Has the queue call `wake` with `context` when an event arrives and none was queued, for an
/// application that waits for other things too, in an event loop, and so cannot wait in
/// `trevrpc_queue_poll`. Null calls nothing, as at first.
///
/// Once woken, poll until fewer events come than there was room for: `wake` is not called for
/// events that join others. It is called at once, on this thread, if there are events already, and
/// may be called when there are none any more.
///
/// When this returns, the `wake` set before is not running and will not be called again. The same
/// is true of the last one when `trevrpc_queue_free` returns.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `wake` is null or a function that any
/// thread may call with `context`, which it does while it holds locks of the queue. So `wake` must
/// be quick, call no function of this library and not wait for a thread that does: all it should do
/// is signal the event loop. It must not unwind either.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_queue_set_wake(
    queue: *const TrevrpcQueue,
    wake: Option<unsafe extern "C" fn(context: *mut c_void)>,
    context: *mut c_void,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        queue.set_wake(wake.map(|call| WakeFunction { call, context }));
        Ok(())
    })
}

/// Frees the data of an event, and empties the event so that releasing it again does nothing.
///
/// # Safety
///
/// `event` is null or an event that `trevrpc_queue_poll` wrote, of which no other copy was released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_event_release(event: *mut TrevrpcEvent) {
    // SAFETY: the caller's.
    let Some(event) = (unsafe { event.as_mut() }) else {
        return;
    };
    let buffer = std::mem::replace(&mut event.buffer, ptr::null_mut());
    event.text = TrevrpcBytes::EMPTY;
    event.message = TrevrpcBytes::EMPTY;
    event.headers = ptr::null();
    event.headers_len = 0;
    event.trailers = ptr::null();
    event.trailers_len = 0;
    event.details = ptr::null();
    event.details_len = 0;
    event.http = ptr::null();
    event.report = ptr::null();
    // SAFETY: it came from Box::into_raw, and the event no longer has it.
    unsafe { free(buffer) }
}

/// Starts connecting a channel, and writes its handle to `channel`. A `CHANNEL_CONNECTED` or
/// `CHANNEL_CLOSED` event follows.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `options` points to options, and what it
/// points to is valid. `channel` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_connect(
    queue: *const TrevrpcQueue,
    options: *const TrevrpcChannelOptions,
    channel: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        if channel.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        // SAFETY: the caller's.
        let handle = queue.connect(unsafe { connect_options(options) }?);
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
/// `queue` came from `trevrpc_queue_new` and is not freed. `metadata` points to `len` entries whose
/// bytes are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_set_metadata(
    queue: *const TrevrpcQueue,
    channel: u64,
    metadata: *const TrevrpcMetadata,
    len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, metadata) = unsafe { (queue_ref(queue)?, read_metadata(metadata, len)?) };
        done(queue.set_metadata(channel, metadata))
    })
}

/// Replaces the local IP addresses, two at most, that each QUIC connection of a channel with
/// `multipath` keeps a backup path from, such as that of a second network interface. None closes the
/// backup paths. When the path in use fails, calls go on over a backup path, and they return once the
/// first path works again.
///
/// Call it once the channel has connected, which a path needs anyway: before that it returns
/// `NOT_CONNECTED`. The channel keeps the addresses when it reconnects. An address may be named before
/// an interface has it, as the channel tries again. One of the other IP version than the server's
/// address is not used.
///
/// The system's routing decides which interface packets leave through. Linux sends them all through
/// the default route unless a rule for the address says otherwise (`ip rule add from`).
///
/// With `INVALID_ARGUMENT` the addresses stay as they were: there are too many, one is not an address
/// that an interface can have, or the channel was connected without `multipath`.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `addresses` points to `len` texts whose
/// bytes are valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_set_backup_addresses(
    queue: *const TrevrpcQueue,
    channel: u64,
    addresses: *const TrevrpcBytes,
    len: usize,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, addresses) = unsafe { (queue_ref(queue)?, texts(addresses, len)?) };
        let addresses = addresses
            .iter()
            .map(|address| address.parse().map_err(|_| TrevrpcResult::InvalidArgument))
            .collect::<Result<Vec<IpAddr>, _>>()?;
        done(queue.set_backup_addresses(channel, addresses))
    })
}

/// Reads what the transport knows about a channel's connection into `stats`.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `stats` has room for them.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_stats(
    queue: *const TrevrpcQueue,
    channel: u64,
    stats: *mut TrevrpcStats,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if stats.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let read = queue.stats(channel)?.into();
        // SAFETY: the caller's; it is not null.
        unsafe { stats.write(read) };
        Ok(())
    })
}

/// Reads what a channel's open QUIC connections carried into `wire`.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `wire` has room for it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_wire(
    queue: *const TrevrpcQueue,
    channel: u64,
    wire: *mut TrevrpcWire,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if wire.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let read = queue.wire(channel)?;
        let read = TrevrpcWire {
            bytes_sent: read.sent,
            bytes_received: read.received,
            datagrams_received: read.datagrams,
        };
        // SAFETY: the caller's; it is not null.
        unsafe { wire.write(read) };
        Ok(())
    })
}

/// Writes the TLS session that the channel's next QUIC connection would resume to `session`, for
/// another channel to resume it instead. A server sends one soon after a connection is up: until then
/// this returns `WOULD_BLOCK`, and a `CHANNEL_SESSION` event follows once there is one. Over `QMux`
/// there is none. It is the caller's to free.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `session` has room for a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_session(
    queue: *const TrevrpcQueue,
    channel: u64,
    session: *mut *mut TrevrpcSession,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if session.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let newest = Box::new(TrevrpcSession(queue.session(channel)?));
        // SAFETY: the caller's; it is not null.
        unsafe { session.write(Box::into_raw(newest)) };
        Ok(())
    })
}

/// Frees a session. Channels that were connected with it keep it.
///
/// # Safety
///
/// `session` is null, or came from `trevrpc_channel_session` and is used by nothing any more.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_session_free(session: *mut TrevrpcSession) {
    // SAFETY: the caller's.
    unsafe { free(session) }
}

/// Closes a channel, or gives up connecting it. Its calls end as cancelled. A `CHANNEL_CLOSED` event
/// follows.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_channel_close(
    queue: *const TrevrpcQueue,
    channel: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { queue_ref(queue) }?.close_channel(channel)))
}

/// Describes a method once for all of its calls, and writes it to `method`.
///
/// # Safety
///
/// `options` points to options whose bytes are valid, and `method` has room for a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_method_new(
    options: *const TrevrpcMethodOptions,
    method: *mut *mut TrevrpcMethod,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let options = unsafe { options.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        // SAFETY: the caller's.
        let (path, request, response) = unsafe {
            (
                options.path.to_text()?,
                options.request_type.to_text()?,
                options.response_type.to_text()?,
            )
        };
        if method.is_null() || path.is_empty() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let kind = match options.kind {
            0 => RpcKind::Unary,
            1 => RpcKind::ClientStreaming,
            2 => RpcKind::ServerStreaming,
            3 => RpcKind::BidirectionalStreaming,
            _ => return Err(TrevrpcResult::InvalidArgument),
        };
        let made = Method::new(path, kind, request, response)
            .with_delivery(MethodDelivery::new(
                delivery(options.request_delivery)?,
                delivery(options.response_delivery)?,
            ))
            .with_compression(
                CompressMessages {
                    requests: options.compress_requests != 0,
                    responses: options.compress_responses != 0,
                },
                CompressStream {
                    requests: options.compress_request_stream != 0,
                    responses: options.compress_response_stream != 0,
                },
            )
            .with_early_data(options.early_data != 0);
        // SAFETY: the caller's; it is not null.
        unsafe { method.write(Box::into_raw(Box::new(TrevrpcMethod(Arc::new(made))))) };
        Ok(())
    })
}

/// Frees a method. Its calls go on.
///
/// # Safety
///
/// `method` is null, or came from `trevrpc_method_new` and no other function is using it, or uses it
/// afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_method_free(method: *mut TrevrpcMethod) {
    // SAFETY: the caller's.
    unsafe { free(method) }
}

/// Starts a call, and writes its handle to `call`. `request` is the encoded message of a unary or
/// server-streaming one, and empty for the others. `options` may be null.
///
/// A unary call has one event, `CALL_ENDED`, with its response. The others have `HEADERS`, `READABLE`
/// and `SEND_READY` events before that. One that sends messages takes the first once it opened: a send
/// before that is refused, and a `SEND_READY` event follows.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and `method` from `trevrpc_method_new`, and neither is
/// freed. The bytes of `request` are valid. `options` is null or points to options, and what it points
/// to is valid. `call` has room for a handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_start(
    queue: *const TrevrpcQueue,
    channel: u64,
    method: *const TrevrpcMethod,
    request: TrevrpcBytes,
    options: *const TrevrpcCallOptions,
    call: *mut u64,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, request) = unsafe { (queue_ref(queue)?, request.as_slice()?) };
        // SAFETY: the caller's.
        let method = unsafe { method.as_ref() }.ok_or(TrevrpcResult::InvalidArgument)?;
        // SAFETY: the caller's.
        let (options, user_data) = match unsafe { options.as_ref() } {
            // SAFETY: the caller's.
            Some(options) => (unsafe { call_options(options) }?, options.user_data),
            None => (CallOptions::new(), 0),
        };
        if call.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        let request = RawMessage::new(request.to_vec());
        let method = Arc::clone(&method.0);
        let handle = queue.start(channel, method, request, options, user_data)?;
        // SAFETY: the caller's; it is not null.
        unsafe { call.write(handle) };
        Ok(())
    })
}

/// Takes the messages of a streaming call that arrived, all at once, and writes them to `messages`:
/// none, if none did. They are the responses, or the requests of a call to a server, or parts of the
/// body of an HTTP request. They are then the caller's to release, and the call says with a `READABLE`
/// event when there are more, or that they ended.
///
/// A call reads up to 128 messages or 1 MiB ahead of this, and an HTTP request 128 parts or 64 KiB, and
/// then holds its peer back. So only take messages when there is somebody to have them.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. `messages` has room for them.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_receive(
    queue: *const TrevrpcQueue,
    call: u64,
    messages: *mut TrevrpcMessages,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        if messages.is_null() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        // SAFETY: the caller's; it is not null.
        unsafe { messages.write(TrevrpcMessages::NONE) };
        let (taken, started) = queue.receive(call)?;
        // SAFETY: as above.
        unsafe { messages.write(TrevrpcMessages::new(taken, started)) };
        Ok(())
    })
}

/// Frees messages, and empties `messages` so that releasing them again does nothing.
///
/// # Safety
///
/// `messages` is null or messages that `trevrpc_call_receive` wrote, of which no other copy was
/// released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_messages_release(messages: *mut TrevrpcMessages) {
    // SAFETY: the caller's.
    let Some(messages) = (unsafe { messages.as_mut() }) else {
        return;
    };
    let taken = std::mem::replace(messages, TrevrpcMessages::NONE);
    // SAFETY: it came from Box::into_raw, and the messages no longer have it.
    unsafe { free(taken.buffer) }
}

/// Sends an encoded message on a client- or bidirectional-streaming call, or a response of a call to a
/// server whose method streams them, or part of the body of an HTTP response, after its head. It copies
/// the message and never waits: with `WOULD_BLOCK` the message was not taken, and a `SEND_READY` event
/// follows once the call takes messages again. `options` may be null.
///
/// Do not take `WOULD_BLOCK` for a sign of a slow network: seconds of messages may be on their way
/// before a call has no room. A game that sends state that each tick replaces should make it
/// DROPPABLE, give each tick a group, and call `trevrpc_call_supersede` before each send.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed. The bytes of `message` are valid, and
/// `options` is null or points to options.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_send(
    queue: *const TrevrpcQueue,
    call: u64,
    message: TrevrpcBytes,
    options: *const TrevrpcMessageOptions,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let (queue, message) = unsafe { (queue_ref(queue)?, message.as_slice()?) };
        // SAFETY: the caller's.
        let options = match unsafe { options.as_ref() } {
            Some(options) => message_options(*options)?,
            None => MessageOptions::new(),
        };
        done(queue.send(call, message, options))
    })
}

/// Abandons the messages of a call that are not fully sent yet and that newer ones replace: those
/// of the groups below `before_group`, if it is not 0, and those of the layer `from_layer` and
/// above, if it is not 0. With both 0 it abandons them all. Call it before sending the newer one.
///
/// Groups last: a message of a group below `before_group` that is still queued, or sent later, is
/// dropped as well. So give every message of the call a group, or none. Without a group, messages
/// that are still queued here are not abandoned.
///
/// It reaches only the messages that `TrevrpcMessageOptions` describes, and does nothing for the
/// others.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_supersede(
    queue: *const TrevrpcQueue,
    call: u64,
    before_group: u64,
    from_layer: u32,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        let from_layer = layer(from_layer)?;
        let filters = [
            (before_group != 0).then(|| SupersedeFilter::before_group(before_group)),
            (from_layer != 0).then(|| SupersedeFilter::from_layer(from_layer)),
        ];
        let filters = filters.into_iter().flatten().collect::<Vec<_>>();
        done(queue.supersede(call, &filters))
    })
}

/// Changes the priority of a streaming call among those of its connection, which the call's options
/// say with `priority_updates`, or of the responses of a call to a server: `urgency` is from 0, the most urgent, to 7, and `incremental` nonzero
/// to share the connection with calls as urgent instead of taking turns.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_set_priority(
    queue: *const TrevrpcQueue,
    call: u64,
    urgency: u32,
    incremental: u32,
) -> TrevrpcResult {
    guard(|| {
        // SAFETY: the caller's.
        let queue = unsafe { queue_ref(queue) }?;
        let priority = Priority::new(to_urgency(urgency)?, incremental != 0);
        done(queue.set_priority(call, priority))
    })
}

/// Finishes the requests of a client- or bidirectional-streaming call, after the messages it took. The
/// server may still send. A call to a server ends with `trevrpc_call_end` instead.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_finish(
    queue: *const TrevrpcQueue,
    call: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { queue_ref(queue) }?.finish(call)))
}

/// Cancels a call, and drops the messages that were not taken. Its `CALL_ENDED` event follows, with
/// the code CANCELLED (1) unless the call ended first. A call to a server ends with
/// `trevrpc_call_end` instead.
///
/// # Safety
///
/// `queue` came from `trevrpc_queue_new` and is not freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn trevrpc_call_cancel(
    queue: *const TrevrpcQueue,
    call: u64,
) -> TrevrpcResult {
    // SAFETY: the caller's.
    guard(|| done(unsafe { queue_ref(queue) }?.cancel(call)))
}

//! What tokio's threads tell JavaScript: a queue of events that JavaScript takes in batches.
//!
//! Only the event that finds the queue empty wakes JavaScript, which then takes everything queued. A
//! batch crosses as one array of numbers and a few buffers that hold the bodies, so that what it
//! costs hardly depends on how many events it has. trevrpc-js/src/node/bridge.js reads it.

use std::net::SocketAddr;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use napi::bindgen_prelude::{ArrayBuffer, Env, Float64ArraySlice, Result};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use prost::Message as _;
use trevrpc::{
    Code, MessageTiming, Metadata, RpcHeaders, RpcKind, RpcStatus, Status, TransportKind,
};
pub use trevrpc_binding::Cancelled;
use trevrpc_binding::{LogEvent, Report};

use crate::runtime::lock;

/// A body of at most this many bytes shares a buffer with others, of at most `CHUNK` bytes: a view
/// of a buffer is cheaper than a buffer, but keeps all of it alive.
const SHARED_BODY: usize = 16 * 1024;
const CHUNK: usize = 64 * 1024;

/// How many log events wait for JavaScript at most. The runtime can log faster than it takes them.
const MOST_LOGS: usize = 1024;

/// Something that happened, for JavaScript. `id` is the operation or call it happened to: JavaScript
/// numbers its own from one up, and calls to its servers are numbered from minus one down.
pub enum Event {
    /// An operation succeeded, with the numbers it is about.
    Done { id: i64, values: [u16; 2] },
    /// An operation, or a unary call, failed.
    Failed { id: i64, status: Status },
    /// A unary call succeeded.
    Response {
        id: i64,
        body: Bytes,
        headers: Metadata,
        trailers: Metadata,
    },
    /// The response headers of a streaming call.
    Headers { id: i64, headers: Metadata },
    /// Messages of a call's incoming side.
    Messages {
        id: i64,
        messages: Vec<(Bytes, Option<MessageTiming>)>,
    },
    /// The incoming side of a call ended, after its messages, or a channel lost its connection.
    End { id: i64, status: Status },
    /// A call that said it was full takes messages again, or, if `closed`, never will.
    Room { id: i64, closed: bool },
    /// A message that waited in a call's outgoing side was not sent, nor will any more be.
    SendFailed { id: i64, status: Status },
    /// A server has to authorize a call, of the method at `path`, which it may not have.
    Authorize {
        id: i64,
        server: i64,
        path: String,
        kind: RpcKind,
        metadata: Metadata,
        address: Option<SocketAddr>,
        timeout: Option<Duration>,
        transport: Option<TransportKind>,
        early_data: bool,
    },
    /// A server has to admit a browser session. `head` is that of its request, as [`crate::http`]
    /// encodes it, without the HTTP version.
    Admit {
        id: i64,
        server: i64,
        head: Vec<u8>,
        origin: Option<String>,
        address: SocketAddr,
    },
    /// A client called a server. `authorization` is the ID of the [`Event::Authorize`] whose answer
    /// kept something for the handler, or zero.
    Call {
        id: i64,
        server: i64,
        authorization: i64,
        route: usize,
        body: Option<Bytes>,
        metadata: Metadata,
        timeout: Option<Duration>,
        transport: Option<TransportKind>,
        early_data: bool,
    },
    /// A call to a server ended before its handler or authorizer did, or after the authorizer kept
    /// something for a handler that it does not get to. Or a session ended before it was admitted.
    Cancelled { id: i64, reason: Cancelled },
    /// An HTTP request that is no call arrived at a server. `head` is its head, as
    /// [`crate::http`] encodes it.
    Request { id: i64, server: i64, head: Vec<u8> },
    /// A call of the server `id` started or ended, for its metrics.
    Report { id: i64, report: Box<Report> },
    /// The runtime logged something, which is about no operation or call.
    Log(LogEvent),
}

/// Wakes JavaScript. It does not keep the event loop running: bridge.js does, while it waits for
/// something.
pub type Wake = ThreadsafeFunction<(), (), (), napi::Status, false, true>;

pub struct Queue {
    waiting: Mutex<Waiting>,
    wake: Wake,
}

#[derive(Default)]
struct Waiting {
    events: Vec<Event>,
    /// How many of them are log events, and how many more there were.
    logs: usize,
    lost_logs: usize,
}

impl Queue {
    pub fn new(wake: Wake) -> Self {
        Self {
            waiting: Mutex::default(),
            wake,
        }
    }

    pub fn push(&self, event: Event) {
        let first = {
            let mut waiting = lock(&self.waiting);
            waiting.events.push(event);
            waiting.events.len() == 1
        };
        self.wake_if(first);
    }

    /// Queues a log event, unless too many wait, which is then logged instead.
    pub fn push_log(&self, event: LogEvent) {
        let first = {
            let mut waiting = lock(&self.waiting);
            if waiting.logs >= MOST_LOGS {
                waiting.lost_logs = waiting.lost_logs.saturating_add(1);
                return;
            }
            waiting.logs = waiting.logs.saturating_add(1);
            waiting.events.push(Event::Log(event));
            waiting.events.len() == 1
        };
        self.wake_if(first);
    }

    fn wake_if(&self, first: bool) {
        if first {
            // It fails only once the environment is gone.
            self.wake.call((), ThreadsafeFunctionCallMode::NonBlocking);
        }
    }

    pub fn take(&self) -> Batch {
        let Waiting {
            events, lost_logs, ..
        } = std::mem::take(&mut *lock(&self.waiting));
        let mut batch = Batch::default();
        for event in events {
            batch.add(event);
        }
        if lost_logs > 0 {
            batch.add(Event::Log(LogEvent {
                level: 2,
                target: "trevrpc_napi::events",
                message: "log events were left out, as too many waited for the event loop"
                    .to_owned(),
                fields: vec![("count", lost_logs.to_string())],
            }));
        }
        batch
    }
}

/// The time that the runtime's clock counts from.
static ANCHOR: OnceLock<Instant> = OnceLock::new();

/// `time` in milliseconds on the runtime's clock, which JavaScript compares to its own.
pub fn clock(time: Instant) -> f64 {
    let anchor = *ANCHOR.get_or_init(Instant::now);
    time.checked_duration_since(anchor).map_or_else(
        || -anchor.saturating_duration_since(time).as_secs_f64(),
        |after| after.as_secs_f64(),
    ) * 1000.0
}

/// The names of transports by the numbers that events give them.
pub const TRANSPORTS: [TransportKind; 4] = [
    TransportKind::Quic,
    TransportKind::Qmux,
    TransportKind::WebTransport,
    TransportKind::WebSocket,
];

/// The number of a transport, from one, or zero for none.
fn transport_number(transport: Option<TransportKind>) -> usize {
    transport
        .and_then(|transport| TRANSPORTS.iter().position(|other| *other == transport))
        .map_or(0, |index| index.saturating_add(1))
}

enum Chunk {
    Shared(Vec<u8>),
    Own(Bytes),
}

/// Events as JavaScript takes them. Each is a run of numbers: what it is, whom it is about, and
/// what that needs, where bytes are three numbers: the buffer they are in, or minus one for none,
/// where they start, and how many there are.
#[derive(Default)]
pub struct Batch {
    words: Vec<f64>,
    chunks: Vec<Chunk>,
}

/// A length or an index, which are far below the 2^53 that a number holds.
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "nothing in memory has 2^53 bytes"
)]
const fn size(value: usize) -> f64 {
    value as f64
}

/// How many calls there were, which take centuries to get to 2^53.
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "2^53 calls take centuries"
)]
const fn count(calls: u64) -> f64 {
    calls as f64
}

/// An ID, which are given out one by one.
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "2^53 calls take centuries"
)]
const fn id_number(id: i64) -> f64 {
    id as f64
}

impl Batch {
    fn event(&mut self, kind: u8, id: i64) {
        self.words.push(f64::from(kind));
        self.words.push(id_number(id));
    }

    fn body(&mut self, body: &Bytes) {
        if body.len() > SHARED_BODY {
            self.words
                .extend([size(self.chunks.len()), 0.0, size(body.len())]);
            self.chunks.push(Chunk::Own(body.clone()));
        } else {
            self.bytes(body);
        }
    }

    /// Bytes that share a buffer, unless there are too many.
    fn bytes(&mut self, bytes: &[u8]) {
        if let Some(Chunk::Shared(chunk)) = self.chunks.last_mut()
            && chunk.len().saturating_add(bytes.len()) <= CHUNK
        {
            let start = chunk.len();
            chunk.extend_from_slice(bytes);
            let index = self.chunks.len().saturating_sub(1);
            self.words
                .extend([size(index), size(start), size(bytes.len())]);
            return;
        }
        self.words
            .extend([size(self.chunks.len()), 0.0, size(bytes.len())]);
        self.chunks.push(Chunk::Shared(bytes.to_vec()));
    }

    fn none(&mut self) {
        self.words.extend([-1.0, 0.0, 0.0]);
    }

    /// Metadata as the payload of a HEADERS frame, which JavaScript decodes already.
    fn metadata(&mut self, metadata: Metadata) {
        if metadata.is_empty() {
            self.none();
        } else {
            self.bytes(&RpcHeaders { metadata }.encode_to_vec());
        }
    }

    /// A status as the payload of a STATUS frame, or nothing for a plain `OK`.
    fn status(&mut self, status: Status) {
        if status.code() == Code::Ok && status.metadata().is_empty() {
            self.none();
        } else {
            self.bytes(&RpcStatus::from(status).encode_to_vec());
        }
    }

    /// An IP address, as text, and a port.
    fn address(&mut self, address: Option<SocketAddr>) {
        if let Some(address) = address {
            self.bytes(address.ip().to_string().as_bytes());
        } else {
            self.none();
        }
        self.words
            .push(address.map_or(0.0, |address| f64::from(address.port())));
    }

    /// What is left of a call's timeout, or minus one without one, and how the call arrived.
    fn origin(
        &mut self,
        timeout: Option<Duration>,
        transport: Option<TransportKind>,
        early_data: bool,
    ) {
        self.words.extend([
            timeout.map_or(-1.0, |timeout| timeout.as_secs_f64() * 1000.0),
            size(transport_number(transport)),
            f64::from(u8::from(early_data)),
        ]);
    }

    /// What is known of a call that started, and how it ended if it did.
    fn report(&mut self, report: &Report) {
        self.words.extend([
            count(report.call),
            count(report.taken()),
            f64::from(report.kind.map_or(-1, i32::from)),
            f64::from(u8::from(report.registered)),
            size(transport_number(report.transport)),
            size(report.request_size),
        ]);
        self.bytes(report.path.as_bytes());
        self.address(report.address);
        if let Some(end) = &report.end {
            self.words.extend([
                size(end.response_size),
                end.elapsed.as_secs_f64() * 1000.0,
                f64::from(end.code.as_u32()),
            ]);
            self.bytes(end.message.as_bytes());
        }
    }

    #[expect(clippy::too_many_lines, reason = "an arm for each kind of event")]
    fn add(&mut self, event: Event) {
        match event {
            Event::Done { id, values } => {
                self.event(1, id);
                self.words.extend(values.map(f64::from));
            }
            Event::Failed { id, status } => {
                self.event(2, id);
                self.status(status);
            }
            Event::Response {
                id,
                body,
                headers,
                trailers,
            } => {
                self.event(3, id);
                self.body(&body);
                self.metadata(headers);
                self.metadata(trailers);
            }
            Event::Headers { id, headers } => {
                self.event(4, id);
                self.metadata(headers);
            }
            Event::Messages { id, messages } => {
                for (body, timing) in &messages {
                    self.event(if timing.is_some() { 6 } else { 5 }, id);
                    self.body(body);
                    if let Some(timing) = timing {
                        self.words.extend([
                            clock(timing.first_byte_at),
                            clock(timing.last_byte_at),
                            size(timing.wire_size),
                            size(timing.later_bytes),
                        ]);
                    }
                }
            }
            Event::End { id, status } => {
                self.event(7, id);
                self.status(status);
            }
            Event::Room { id, closed } => {
                self.event(8, id);
                self.words.push(f64::from(u8::from(closed)));
            }
            Event::SendFailed { id, status } => {
                self.event(9, id);
                self.status(status);
            }
            Event::Authorize {
                id,
                server,
                path,
                kind,
                metadata,
                address,
                timeout,
                transport,
                early_data,
            } => {
                self.event(13, id);
                self.words
                    .extend([id_number(server), f64::from(i32::from(kind))]);
                self.bytes(path.as_bytes());
                self.metadata(metadata);
                self.address(address);
                self.origin(timeout, transport, early_data);
            }
            Event::Admit {
                id,
                server,
                head,
                origin,
                address,
            } => {
                self.event(17, id);
                self.words.push(id_number(server));
                self.bytes(&head);
                match origin {
                    Some(origin) => self.bytes(origin.as_bytes()),
                    None => self.none(),
                }
                self.address(Some(address));
            }
            Event::Call {
                id,
                server,
                authorization,
                route,
                body,
                metadata,
                timeout,
                transport,
                early_data,
            } => {
                self.event(10, id);
                self.words
                    .extend([id_number(server), id_number(authorization), size(route)]);
                match body {
                    Some(body) => self.body(&body),
                    None => self.none(),
                }
                self.metadata(metadata);
                self.origin(timeout, transport, early_data);
            }
            Event::Cancelled { id, reason } => {
                self.event(11, id);
                let (reason, status) = match reason {
                    Cancelled::Client => (0.0, None),
                    Cancelled::Deadline => (1.0, None),
                    Cancelled::ConnectionLost => (2.0, None),
                    Cancelled::Shutdown => (3.0, None),
                    Cancelled::Refused(status) => (4.0, Some(status)),
                };
                self.words.push(reason);
                self.status(status.unwrap_or_else(Status::ok));
            }
            Event::Request { id, server, head } => {
                self.event(12, id);
                self.words.push(id_number(server));
                self.bytes(&head);
            }
            Event::Report { id, report } => {
                self.event(if report.end.is_some() { 15 } else { 14 }, id);
                self.report(&report);
            }
            Event::Log(event) => {
                self.event(16, 0);
                self.words.push(f64::from(event.level));
                self.bytes(event.target.as_bytes());
                self.bytes(event.message.as_bytes());
                self.words.push(size(event.fields.len()));
                for (name, value) in event.fields {
                    self.bytes(name.as_bytes());
                    self.bytes(value.as_bytes());
                }
            }
        }
    }

    /// The batch as JavaScript's numbers and buffers.
    pub fn into_js(self, env: &Env) -> Result<(Float64ArraySlice<'_>, Vec<ArrayBuffer<'_>>)> {
        let chunks = self
            .chunks
            .iter()
            .map(|chunk| match chunk {
                Chunk::Shared(bytes) => ArrayBuffer::copy_from(env, bytes),
                Chunk::Own(bytes) => ArrayBuffer::copy_from(env, bytes),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((Float64ArraySlice::copy_from(env, &self.words)?, chunks))
    }
}

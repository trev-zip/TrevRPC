//! The `TrevRPC` client and server as `@trevrpc/native`, the Node-API addon that trevrpc-js runs on
//! in Node.js.
//!
//! Everything runs on tokio's threads, which never touch JavaScript. What happens there reaches it
//! through a queue of events, of which one wakes the event loop for however many are queued.
//! Messages stay JavaScript's: they cross as encoded protobuf, copied once each way, but for small
//! ones on the way to JavaScript, which are first gathered in a buffer that they share. JavaScript
//! encodes the small ones that it streams into one buffer too, and sends several at a time.
//! `trevrpc-js/src/node/bridge.js` is the other half, and nothing else uses the addon.
#![allow(
    clippy::missing_errors_doc,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    clippy::struct_excessive_bools,
    reason = "bridge.js is the only caller, napi passes converted arguments by value, and options \
              are what they are"
)]
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose for a whole change of state"
)]

mod admission;
mod authorize;
mod backup;
mod client;
mod convert;
mod events;
mod flow;
mod http;
mod log;
mod runtime;
mod server;
mod tls;

use std::sync::Arc;
use std::time::Instant;

use napi::bindgen_prelude::{ArrayBuffer, Env, Float64ArraySlice, Function, Result, Uint8Array};
use napi_derive::napi;
use trevrpc::MessageOptions;
use trevrpc_binding::Responded;

use crate::client::{Running, Stream, Streams, sent};
use crate::convert::{Stats, count, invalid, message_options, supersede_filters};
use crate::events::Queue;
use crate::runtime::lock;
use crate::server::ServerCall;

/// The version of what bridge.js and the addon expect of each other. It goes up with every change to
/// it, so that a pair of different releases fails when it loads.
#[napi]
pub const ABI: u32 = 12;

/// What a server's handler asks about its call.
#[napi(object, object_from_js = false)]
pub struct CallInfo {
    pub address: Option<String>,
    pub port: Option<u16>,
    /// How many requests arrived as datagrams, on message streams, stream-compressed,
    /// field-compressed, and compressed on their own without a dictionary.
    pub received: Vec<f64>,
    pub stats: Stats,
    /// The priority the client gave the call last.
    pub priority: Option<u8>,
}

/// The address of the client of a server's call.
#[napi(object, object_from_js = false)]
pub struct CallAddress {
    pub address: String,
    pub port: u16,
}

/// The way between one JavaScript environment and the runtime. Numbers name the calls: positive ones
/// those that JavaScript started, and negative ones those that arrived at its servers.
#[napi]
pub struct Bridge {
    queue: Arc<Queue>,
    streams: Streams,
    calls: server::Table,
    authorizations: authorize::Table,
    admissions: admission::Table,
    requests: http::Table,
}

impl Drop for Bridge {
    fn drop(&mut self) {
        log::leave(&self.queue);
        // The environment is gone, and its handlers with it: whoever waits for them is told so.
        for (_, running) in lock(&self.streams).drain() {
            let (Running::Unary(task) | Running::Stream(_, task)) = running;
            task.abort();
        }
        let gone = || trevrpc::Status::unavailable("the server is gone");
        for (_, call) in lock(&self.calls).drain() {
            call.end(Err(gone()));
        }
        for (_, authorization) in lock(&self.authorizations).drain() {
            authorization.answer(Err(gone()));
        }
        for (_, session) in lock(&self.admissions).drain() {
            session.answer(false);
        }
        for (_, request) in lock(&self.requests).drain() {
            request.fail();
        }
    }
}

impl Bridge {
    fn stream(&self, id: i64) -> Option<Arc<Stream>> {
        match lock(&self.streams).get(&id)? {
            Running::Stream(stream, _) => Some(Arc::clone(stream)),
            Running::Unary(_) => None,
        }
    }

    fn call(&self, id: i64) -> Option<Arc<ServerCall>> {
        lock(&self.calls).get(&id).cloned()
    }

    fn request(&self, id: i64) -> Option<Arc<http::Exchange>> {
        lock(&self.requests).get(&id).cloned()
    }

    /// Sends messages of one call, in order. Returns one of `sent`, for the last of them.
    fn send_run(
        &self,
        id: i64,
        messages: impl IntoIterator<Item = (Vec<u8>, Option<MessageOptions>)>,
    ) -> u8 {
        if id > 0 {
            return self
                .stream(id)
                .map_or(sent::CLOSED, |stream| stream.send(messages));
        }
        self.call(id)
            .map_or(sent::CLOSED, |call| match call.respond_all(messages) {
                Responded::Taken => sent::DONE,
                Responded::Wait => sent::WAIT,
                Responded::Closed => sent::CLOSED,
            })
    }
}

#[napi]
impl Bridge {
    /// `wake` is called when there are events to take.
    #[napi(constructor)]
    pub fn new(wake: Function<'_, (), ()>) -> Result<Self> {
        let wake = wake
            .build_threadsafe_function::<()>()
            .callee_handled::<false>()
            .weak::<true>()
            .build()?;
        Ok(Self {
            queue: Arc::new(Queue::new(wake)),
            streams: Streams::default(),
            calls: server::Table::default(),
            authorizations: authorize::Table::default(),
            admissions: admission::Table::default(),
            requests: http::Table::default(),
        })
    }

    /// The events since the last time: their numbers, and the buffers those point into.
    #[napi]
    pub fn take<'env>(
        &self,
        env: &'env Env,
    ) -> Result<(Float64ArraySlice<'env>, Vec<ArrayBuffer<'env>>)> {
        self.queue.take().into_js(env)
    }

    /// Has the log events of the runtime up to `level`, from 0 for none to 4 for debug events, come to
    /// this environment, rather than to another one if it `asked` for them.
    #[napi]
    pub fn log(&self, level: u8, asked: bool) {
        log::listen(&self.queue, level, asked);
    }

    /// The time on the clock of message timings, in milliseconds.
    #[napi]
    pub fn clock(&self) -> f64 {
        events::clock(Instant::now())
    }

    /// Cancels an operation or a client's call, about which nothing more is heard.
    #[napi]
    pub fn cancel(&self, id: i64) {
        let running = lock(&self.streams).remove(&id);
        match running {
            Some(Running::Unary(task)) => task.abort(),
            Some(Running::Stream(stream, task)) => {
                task.abort();
                // Resets the request stream.
                stream.end();
            }
            None => {}
        }
    }

    /// Sends a message of a call, with options if it is `tagged`. Returns one of `sent`.
    #[napi]
    pub fn send(
        &self,
        id: i64,
        body: &[u8],
        tagged: bool,
        group: i64,
        layer: u8,
        urgency: i32,
    ) -> u8 {
        let options = tagged.then(|| message_options(group, layer, urgency));
        self.send_run(id, std::iter::once((body.to_vec(), options)))
    }

    /// Sends messages of any calls, without options, in this order. The first `count` pairs of
    /// `words` are the call and the length of each, and `bodies` begins with their bodies, one after
    /// the other. Returns the number of the last message of each run of one call's that did not end
    /// with `sent::DONE`, if there is any.
    #[napi]
    pub fn send_gathered(
        &self,
        words: &[f64],
        count: u32,
        bodies: &[u8],
    ) -> Result<Option<Vec<u32>>> {
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        let messages = words
            .as_chunks()
            .0
            .get(..count)
            .ok_or_else(|| invalid("fewer messages than their count"))?;
        let mut rest = bodies;
        let mut last = 0_u32;
        let mut full = Vec::new();
        for run in messages.chunk_by(|[one, _], [next, _]| one.to_bits() == next.to_bits()) {
            let mut bodies = Vec::with_capacity(run.len());
            for &[_, length] in run {
                let (body, after) = rest
                    .split_at_checked(convert::bytes_size(length)?)
                    .ok_or_else(|| invalid("fewer bytes than the messages have"))?;
                bodies.push((body.to_vec(), None));
                rest = after;
                last = last.saturating_add(1);
            }
            let id = run.first().map_or(0, |&[id, _]| convert::call_id(id));
            if self.send_run(id, bodies) != sent::DONE {
                full.push(last.saturating_sub(1));
            }
        }
        Ok((!full.is_empty()).then_some(full))
    }

    /// Ends the requests of a client's call.
    #[napi]
    pub fn finish(&self, id: i64) {
        if let Some(stream) = self.stream(id) {
            stream.finish();
        }
    }

    /// Says that the application took `messages` of `bytes` in all from the incoming side of a call
    /// or request.
    #[napi]
    pub fn consumed(&self, id: i64, messages: u32, bytes: f64) -> Result<()> {
        let messages = usize::try_from(messages).unwrap_or(usize::MAX);
        let bytes = convert::bytes_size(bytes)?;
        if id > 0 {
            if let Some(stream) = self.stream(id) {
                stream.credit.consumed(messages, bytes);
            }
        } else if let Some(call) = self.call(id) {
            call.handler().credit.consumed(messages, bytes);
        } else if let Some(request) = self.request(id) {
            request.handler().credit.consumed(messages, bytes);
        }
        Ok(())
    }

    /// Says that the application waits for the parts of a call's incoming side up to `part`, counted
    /// from one. In a client's call the first is the headers, and the messages follow; in one to a
    /// server they are the messages. For a call with an idle timeout, which counts only then.
    #[napi]
    pub fn awaits(&self, id: i64, part: f64) -> Result<()> {
        let part = convert::whole(part).ok_or_else(|| convert::invalid("not a part"))?;
        let part = u64::try_from(part).unwrap_or(u64::MAX);
        if id > 0 {
            if let Some(stream) = self.stream(id)
                && let Some(attention) = &stream.attention
            {
                attention.wants(part);
            }
        } else if let Some(call) = self.call(id)
            && let Some(attention) = &call.handler().attention
        {
            attention.wants(part);
        }
        Ok(())
    }

    /// Abandons the unfinished messages of a call's outgoing side: `all`, or those of the groups
    /// below `before_group` and of the layers from `from_layer`.
    #[napi]
    pub fn supersede(&self, id: i64, all: bool, before_group: i64, from_layer: u32) {
        let filters = supersede_filters(all, before_group, from_layer);
        if id > 0 {
            if let Some(stream) = self.stream(id) {
                stream.supersede(&filters);
            }
        } else if let Some(call) = self.call(id) {
            call.context().supersede_responses_matching(&filters);
        }
    }

    /// Changes the priority of a call.
    #[napi]
    pub fn set_priority(&self, id: i64, priority: u8) {
        let priority = convert::priority(priority);
        if id > 0 {
            if let Some(stream) = self.stream(id) {
                stream.set_priority(priority);
            }
        } else if let Some(call) = self.call(id) {
            call.context().set_priority(priority);
        }
    }

    /// Accepts a call that a server had to authorize, or refuses it with a status, given as
    /// `RpcStatus`. `keep` says that JavaScript keeps something for the call's handler, so that it is
    /// told if the call never gets to one.
    #[napi]
    pub fn authorize(&self, id: i64, keep: bool, refusal: Option<&[u8]>) -> Result<()> {
        let answer = match refusal {
            Some(status) => Err(convert::status(Some(status))?),
            None => Ok(()),
        };
        let authorization = lock(&self.authorizations).remove(&id);
        if let Some(authorization) = authorization {
            authorization.asked().keep(keep);
            authorization.answer(answer);
        }
        Ok(())
    }

    /// Admits a browser session that a server had to decide on, or refuses it.
    #[napi]
    pub fn admit(&self, id: i64, admitted: bool) {
        let session = lock(&self.admissions).remove(&id);
        if let Some(session) = session {
            session.answer(admitted);
        }
    }

    /// Sets response headers of a server's call, given as `RpcHeaders`, and lets them go out.
    #[napi]
    pub fn send_headers(&self, id: i64, headers: Option<&[u8]>) -> Result<()> {
        if let Some(call) = self.call(id) {
            for (key, value) in convert::metadata(headers)? {
                call.context()
                    .set_response_header(&key, value)
                    .map_err(|status| invalid(status.message()))?;
            }
            call.start();
        }
        Ok(())
    }

    /// Ends a server's call with `OK`, after `body` if it has one response message, and releases it.
    #[napi]
    pub fn succeed(
        &self,
        id: i64,
        body: Option<&[u8]>,
        headers: Option<&[u8]>,
        trailers: Option<&[u8]>,
    ) -> Result<()> {
        let Some(call) = lock(&self.calls).remove(&id) else {
            return Ok(());
        };
        let set = || -> std::result::Result<(), trevrpc::Status> {
            let internal = |error: napi::Error| trevrpc::Status::internal(error.reason);
            for (key, value) in convert::metadata(headers).map_err(internal)? {
                call.context().set_response_header(&key, value)?;
            }
            for (key, value) in convert::metadata(trailers).map_err(internal)? {
                call.context().set_response_metadata(&key, value)?;
            }
            Ok(())
        };
        call.end(set().map(|()| body.map(<[u8]>::to_vec)));
        Ok(())
    }

    /// Ends a server's call with a status, given as `RpcStatus`, and releases it.
    #[napi]
    pub fn fail(&self, id: i64, status: &[u8]) -> Result<()> {
        let call = lock(&self.calls).remove(&id);
        if let Some(call) = call {
            call.end(Err(convert::status(Some(status))?));
        }
        Ok(())
    }

    /// The address of the client of a server's call that is not released. Unlike `call_info`, it
    /// costs no look at the connection's stats.
    #[napi]
    pub fn call_address(&self, id: i64) -> Option<CallAddress> {
        let address = self.call(id)?.context().remote_addr()?;
        Some(CallAddress {
            address: address.ip().to_string(),
            port: address.port(),
        })
    }

    /// The certificates in DER of the client of a server's call, of a call that is being authorized or
    /// of an HTTP request, or null once that is over.
    #[napi]
    pub fn client_certificates(&self, id: i64) -> Option<Vec<Uint8Array>> {
        let certificates = if let Some(call) = self.call(id) {
            call.handler().client_certificates.clone()
        } else if let Some(request) = self.request(id) {
            request.handler().client_certificates.clone()
        } else {
            let authorizations = lock(&self.authorizations);
            authorizations.get(&id)?.asked().client_certificates.clone()
        };
        Some(
            certificates
                .iter()
                .map(|certificate| Uint8Array::from(certificate.to_vec()))
                .collect(),
        )
    }

    /// What the runtime knows about a server's call that is not released.
    #[napi]
    pub fn call_info(&self, id: i64) -> Option<CallInfo> {
        let call = self.call(id)?;
        let context = call.context();
        let address = context.remote_addr();
        Some(CallInfo {
            address: address.map(|address| address.ip().to_string()),
            port: address.map(|address| address.port()),
            received: [
                context.datagram_requests_received(),
                context.message_stream_requests_received(),
                context.stream_compressed_requests_received(),
                context.field_compressed_requests_received(),
                context.plain_compressed_requests_received(),
            ]
            .map(count)
            .to_vec(),
            stats: context.connection_stats().into(),
            priority: context.request_priority().map(convert::priority_code),
        })
    }

    /// Answers an HTTP request with a head, whose `headers` are names and values in turns.
    #[napi]
    pub fn respond_head(&self, id: i64, status: u16, headers: Vec<String>) -> Result<()> {
        self.request(id).map_or(Ok(()), |request| {
            http::respond(&request, status, &headers).map_err(|error| invalid(error.to_string()))
        })
    }

    /// Sends part of the body of an HTTP response. Returns one of `sent`.
    #[napi]
    pub fn respond_part(&self, id: i64, part: &[u8]) -> u8 {
        self.request(id)
            .map_or(sent::CLOSED, |request| http::send(&request, part))
    }

    /// Ends an HTTP response, or resets it if it failed, and releases it.
    #[napi]
    pub fn respond_end(&self, id: i64, failed: bool) {
        let request = lock(&self.requests).remove(&id);
        if let Some(request) = request {
            if failed {
                request.fail();
            } else {
                request.finish(bytes::Bytes::new());
            }
        }
    }
}

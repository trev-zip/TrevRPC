//! The calls of a server, whose handlers run in Erlang processes.
//!
//! A call goes as a message to a process that waits for one, or, when none does, to one of the
//! server's dispatchers, which spawns a process for it. That process registers with `call_start`,
//! gets the call's request messages in batches, and answers with `call_send`, `call_finish` and
//! `call_fail`. A call that ends before its handler does, because the client cancelled it, its
//! deadline passed or the server stops, has a dispatcher stop the process. A process that dies
//! without answering fails the call: one that registered is monitored, and one that did not drops
//! the call's resource.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures_util::Stream;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;
use trevrpc::server::{CancellationSource, RequestContext};
use trevrpc::{BoxStream, MessageOptions, Metadata, Status};

use crate::hooks::{Authorized, Registered, encode_left};
use crate::server::RunningServer;
use crate::term::{
    atoms, binaries, binary, decode_metadata, decode_priority, decode_status, encode_addr,
    encode_metadata, encode_priority, encode_stats, encode_status, encode_transport, iodata, is,
    lock, message_options, optional_term, send, supersede_filters,
};
use crate::{BATCHES, gather, next_id, runtime};

/// The most messages, and bytes, of a call that wait to be sent before its next send waits.
pub const QUEUE_MESSAGES: usize = 64;
pub const QUEUE_BYTES: usize = 256 * 1024;

/// The processes that calls go to: one that waits for a call, or, when none does, one of the
/// dispatchers, which take turns.
pub struct Dispatchers {
    pids: Vec<LocalPid>,
    next: AtomicUsize,
    /// The processes that wait for a call, until the server ends.
    idle: Mutex<Option<Vec<LocalPid>>>,
    /// Whether the server stops.
    stopping: AtomicBool,
}

impl Dispatchers {
    pub fn new(pids: Vec<LocalPid>) -> Arc<Self> {
        Arc::new(Self {
            pids,
            next: AtomicUsize::new(0),
            idle: Mutex::new(Some(Vec::new())),
            stopping: AtomicBool::new(false),
        })
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    /// Tells the processes that no more calls come.
    pub fn close(&self) {
        let idle = lock(&self.idle).take().unwrap_or_default();
        for pid in self.pids.iter().chain(&idle) {
            send(*pid, |env| atoms::closed().encode(env));
        }
    }

    pub fn idle(&self) -> Option<LocalPid> {
        lock(&self.idle).as_mut()?.pop()
    }

    pub fn next(&self) -> Option<LocalPid> {
        let turn = self.next.fetch_add(1, Ordering::Relaxed);
        self.pids.get(turn.checked_rem(self.pids.len())?).copied()
    }
}

/// What a handler's process holds. The runtime holds only what is inside, so that this is dropped
/// once the process is gone, however it ended.
pub struct ServerCall(Arc<Call>);

#[rustler::resource_impl]
impl rustler::Resource for ServerCall {
    /// The handler's process is gone, though another may still hold the call.
    fn down<'a>(&'a self, _env: Env<'a>, _handler: LocalPid, _monitor: Monitor) {
        self.exited();
    }
}

impl ServerCall {
    /// Fails the call, unless its handler answered.
    fn exited(&self) {
        self.0
            .end(Err(Status::internal("the handler exited without a result")));
    }

    /// The finish functions of the call's interceptors, if the server has any.
    pub fn registered(&self) -> Option<&Registered> {
        let registered = self.0.context.extensions().get::<Arc<Registered>>();
        registered.map(Arc::as_ref)
    }
}

impl Drop for ServerCall {
    fn drop(&mut self) {
        self.exited();
    }
}

struct Call {
    id: u64,
    context: RequestContext,
    state: Mutex<CallState>,
    /// The batches of requests the runtime may send.
    credit: Semaphore,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct CallState {
    handler: Option<LocalPid>,
    /// The request messages, until the handler's process registers.
    requests: Option<BoxStream<Bytes>>,
    forwarder: Option<AbortHandle>,
    queue: VecDeque<(Vec<u8>, Option<MessageOptions>)>,
    queued_bytes: usize,
    /// Whether the headers may go out: the handler sent them, a message or the end.
    started: bool,
    end: Option<Result<Option<Vec<u8>>, Status>>,
    /// Whether the end is in, though the runtime may have taken it.
    ended: bool,
    /// Whether the runtime is done with the call.
    closed: bool,
    /// Whether the handler waits for room.
    waiting: bool,
    waker: Option<Waker>,
}

impl CallState {
    /// Whether the handler may send on.
    fn has_room(&self) -> bool {
        self.queue.len() < QUEUE_MESSAGES && self.queued_bytes < QUEUE_BYTES
    }

    /// Whether a handler that waits may go on: once half the queue is free, so that it does not wait
    /// again for every message.
    fn has_much_room(&self) -> bool {
        self.queue.len() <= QUEUE_MESSAGES / 2 && self.queued_bytes <= QUEUE_BYTES / 2
    }
}

impl Call {
    /// Changes the state, and wakes the runtime's side to look at it.
    fn change<T>(&self, change: impl FnOnce(&mut CallState) -> T) -> T {
        let mut state = lock(&self.state);
        let changed = change(&mut state);
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
        changed
    }

    /// Ends the call, unless it ended already.
    fn end(&self, end: Result<Option<Vec<u8>>, Status>) {
        self.change(|state| {
            if !state.ended {
                state.ended = true;
                state.started = true;
                state.end = Some(end);
            }
        });
    }
}

/// The runtime's side of a call. Dropping it before the handler answered stops the handler.
pub struct Dispatched {
    call: Arc<Call>,
    dispatchers: Arc<Dispatchers>,
    dispatcher: Option<LocalPid>,
}

impl Dispatched {
    /// Sends the call to a process, with its request message if it has only one.
    pub fn new(
        dispatchers: &Arc<Dispatchers>,
        route: usize,
        context: RequestContext,
        body: Option<Bytes>,
        requests: Option<BoxStream<Bytes>>,
    ) -> Self {
        // The one that authorized the call runs it.
        let authorized = context.extensions().get::<Arc<Authorized>>();
        let authorized = authorized.and_then(|authorized| authorized.take());
        let call = Arc::new(Call {
            id: next_id(),
            context,
            state: Mutex::new(CallState {
                requests,
                ..CallState::default()
            }),
            credit: Semaphore::new(BATCHES),
        });
        let dispatcher = dispatchers.next();
        let pid = authorized.or_else(|| dispatchers.idle()).or(dispatcher);
        if let Some(pid) = pid {
            send(pid, |env| {
                (
                    atoms::call(),
                    route,
                    ResourceArc::new(ServerCall(Arc::clone(&call))),
                    call.id,
                    optional_term(env, body, |env, body| binary(env, &body)),
                    encode_metadata(env, call.context.metadata()),
                    encode_left(env, call.context.time_remaining()),
                )
                    .encode(env)
            });
        }
        Self {
            call,
            dispatchers: Arc::clone(dispatchers),
            dispatcher,
        }
    }

    /// Waits for the end of a call with one response message.
    pub async fn end(&self) -> Result<Option<Vec<u8>>, Status> {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.call.state);
            if let Some(end) = state.end.take() {
                return Poll::Ready(end);
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Waits until the headers may go out.
    pub async fn started(&self) {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.call.state);
            if state.started {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

impl Drop for Dispatched {
    fn drop(&mut self) {
        let mut state = lock(&self.call.state);
        state.closed = true;
        let requests = state.requests.take();
        let forwarder = state.forwarder.take();
        let handler = state.handler.filter(|_| !state.ended);
        state.ended = true;
        drop(state);
        drop(requests);
        if let Some(forwarder) = forwarder {
            forwarder.abort();
        }
        if let (Some(handler), Some(dispatcher)) = (handler, &self.dispatcher) {
            // A server that stops gives its handlers time to clean up. It drops the calls before it
            // says why.
            let stop = match self.call.context.cancellation_source() {
                Some(CancellationSource::ServerShutdown) => atoms::shutdown(),
                None if self.dispatchers.stopping.load(Ordering::Acquire) => atoms::shutdown(),
                _ => atoms::cancel(),
            };
            send(*dispatcher, |env| (stop, handler).encode(env));
        }
    }
}

/// The response messages of a call, as its handler sends them.
pub struct Responses {
    dispatched: Dispatched,
    /// Whether the last message had options of its own.
    tagged: bool,
    finished: bool,
}

impl Responses {
    pub const fn new(dispatched: Dispatched) -> Self {
        Self {
            dispatched,
            tagged: false,
            finished: false,
        }
    }
}

impl Stream for Responses {
    type Item = trevrpc::Result<Vec<u8>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        let call = Arc::clone(&self.dispatched.call);
        let mut state = lock(&call.state);
        if let Some((message, options)) = state.queue.pop_front() {
            state.queued_bytes = state.queued_bytes.saturating_sub(message.len());
            let waiting = if state.waiting && state.has_much_room() {
                state.waiting = false;
                state.handler
            } else {
                None
            };
            drop(state);
            if let Some(handler) = waiting {
                send(handler, |env| {
                    (atoms::trevrpc(), call.id, atoms::room()).encode(env)
                });
            }
            if options.is_some() || self.tagged {
                self.tagged = options.is_some();
                call.context
                    .set_message_options(options.unwrap_or_default());
            }
            return Poll::Ready(Some(Ok(message)));
        }
        let Some(end) = state.end.take() else {
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        };
        drop(state);
        self.finished = true;
        Poll::Ready(match end {
            Ok(message) => message.map(Ok),
            Err(status) => Some(Err(status.into())),
        })
    }
}

/// Sends the request messages to the handler, in batches of what has arrived.
async fn forward(call: Arc<Call>, handler: LocalPid, mut requests: BoxStream<Bytes>) {
    let mut batch = Vec::new();
    loop {
        if let Ok(credit) = call.credit.acquire().await {
            credit.forget();
        }
        let end = gather(&mut requests, Bytes::len, &mut batch).await;
        send(handler, |env| {
            let end = match &end {
                None => atoms::more().encode(env),
                Some(Ok(())) => atoms::eof().encode(env),
                Some(Err(status)) => (atoms::error(), encode_status(env, status)).encode(env),
            };
            (atoms::trevrpc(), call.id, binaries(env, &batch), end).encode(env)
        });
        if end.is_some() {
            return;
        }
        batch.clear();
    }
}

/// Sends the next call to the calling process, unless the server ended.
#[rustler::nif]
fn server_wait(env: Env<'_>, server: ResourceArc<RunningServer>) -> Atom {
    match &mut *lock(&server.dispatchers.idle) {
        Some(idle) => {
            idle.push(env.pid());
            atoms::ok()
        }
        None => atoms::closed(),
    }
}

/// Makes the calling process the call's handler, unless the call ended already.
#[rustler::nif]
fn call_start(env: Env<'_>, call: ResourceArc<ServerCall>) -> Atom {
    let handler = env.pid();
    if lock(&call.0.state).closed {
        return atoms::cancelled();
    }
    // It runs, so this does not fail.
    let _ = call.monitor(Some(env), &handler);
    let call = &call.0;
    let mut state = lock(&call.state);
    if state.closed {
        return atoms::cancelled();
    }
    state.handler = Some(handler);
    if let Some(requests) = state.requests.take() {
        let forwarder = runtime().spawn(forward(Arc::clone(call), handler, requests));
        state.forwarder = Some(forwarder.abort_handle());
    }
    drop(state);
    atoms::ok()
}

/// Says that the handler took a batch of requests.
#[rustler::nif]
fn call_ack(call: ResourceArc<ServerCall>) -> Atom {
    call.0.credit.add_permits(1);
    atoms::ok()
}

/// Queues a response message. `wait` means that it is queued, and that the next one should wait for
/// `{trevrpc, Id, room}`.
fn queue_response(
    _env: Env<'_>,
    call: ResourceArc<ServerCall>,
    message: Term<'_>,
    options: Term<'_>,
) -> NifResult<Atom> {
    let message = iodata(message)?;
    let options = if is(options, atoms::undefined()) {
        None
    } else {
        Some(message_options(options)?)
    };
    Ok(call.0.change(|state| {
        if state.closed || state.ended {
            return atoms::closed();
        }
        state.started = true;
        state.queued_bytes = state.queued_bytes.saturating_add(message.len());
        state.queue.push_back((message, options));
        if state.has_room() {
            atoms::ok()
        } else {
            state.waiting = true;
            atoms::wait()
        }
    }))
}

by_size! { call_send_small, call_send_large:
    queue_response(
        call: [ResourceArc<ServerCall>],
        message: [Term<'a>],
        options: [Term<'a>]
    ) -> [NifResult<Atom>]
}

/// Sends the response headers now.
#[rustler::nif]
fn call_headers<'a>(
    env: Env<'a>,
    call: ResourceArc<ServerCall>,
    headers: Term<'a>,
) -> NifResult<Term<'a>> {
    let call = &call.0;
    if lock(&call.state).started {
        let status = Status::internal("response headers already sent");
        return Ok(env.error_tuple(encode_status(env, &status)));
    }
    for (key, value) in decode_metadata(headers)? {
        if let Err(status) = call.context.set_response_header(&key, value) {
            return Ok(env.error_tuple(encode_status(env, &status)));
        }
    }
    call.change(|state| state.started = true);
    Ok(atoms::ok().encode(env))
}

/// Ends the call with OK, after `message` if it has one response message.
fn finish(
    _env: Env<'_>,
    call: ResourceArc<ServerCall>,
    message: Term<'_>,
    trailers: Term<'_>,
) -> NifResult<Atom> {
    let message = if is(message, atoms::undefined()) {
        None
    } else {
        Some(iodata(message)?)
    };
    let trailers: Metadata = decode_metadata(trailers)?;
    let set = trailers
        .into_iter()
        .try_for_each(|(key, value)| call.0.context.set_response_metadata(&key, value));
    call.0.end(set.map(|()| message));
    Ok(atoms::ok())
}

by_size! { call_finish_small, call_finish_large:
    finish(
        call: [ResourceArc<ServerCall>],
        message: [Term<'a>],
        trailers: [Term<'a>]
    ) -> [NifResult<Atom>]
}

/// Ends the call with a status.
#[rustler::nif]
fn call_fail(call: ResourceArc<ServerCall>, status: Term<'_>) -> NifResult<Atom> {
    call.0.end(Err(decode_status(status)?));
    Ok(atoms::ok())
}

/// `{Transport, Peer | undefined, EarlyData}`.
#[rustler::nif]
fn call_info(env: Env<'_>, call: ResourceArc<ServerCall>) -> Term<'_> {
    let context = &call.0.context;
    let peer = optional_term(env, context.remote_addr(), encode_addr);
    (
        encode_transport(context.transport()),
        peer,
        context.early_data(),
    )
        .encode(env)
}

/// The stats of the call's connection now.
#[rustler::nif]
fn call_stats(env: Env<'_>, call: ResourceArc<ServerCall>) -> Term<'_> {
    encode_stats(env, &call.0.context.connection_stats())
}

/// How many requests arrived as datagrams, on message streams, stream-compressed, field-compressed,
/// and compressed on their own, without a dictionary and with one.
#[rustler::nif]
fn call_counts(call: ResourceArc<ServerCall>) -> (u64, u64, u64, u64, u64, u64) {
    let context = &call.0.context;
    (
        context.datagram_requests_received(),
        context.message_stream_requests_received(),
        context.stream_compressed_requests_received(),
        context.field_compressed_requests_received(),
        context.plain_compressed_requests_received(),
        context.dictionary_compressed_requests_received(),
    )
}

#[rustler::nif]
fn call_priority(env: Env<'_>, call: ResourceArc<ServerCall>) -> Term<'_> {
    call.0.context.request_priority().map_or_else(
        || atoms::undefined().encode(env),
        |priority| encode_priority(priority).encode(env),
    )
}

#[rustler::nif]
fn call_set_priority(call: ResourceArc<ServerCall>, priority: u8) -> Atom {
    call.0.context.set_priority(decode_priority(priority));
    atoms::ok()
}

/// Abandons the response messages that `trevrpc` took. It takes them as soon as it has room, so the
/// ones still queued here are at most those of one full queue.
#[rustler::nif]
fn call_supersede(call: ResourceArc<ServerCall>, filters: Vec<(Atom, u64)>) -> NifResult<Atom> {
    let filters = supersede_filters(filters)?;
    call.0.context.supersede_responses_matching(&filters);
    Ok(atoms::ok())
}

//! The calls of a server, whose handlers run in Erlang processes.
//!
//! A call goes as a message to a process that waits for one, or, when none does, to one of the
//! server's dispatchers, which spawns a process for it. That process registers with `call_start`,
//! gets the call's request messages in batches, and answers with `call_send`, `call_finish` and
//! `call_fail`. A call that ends before its handler does, because the client cancelled it, its
//! deadline passed or the server stops, has a dispatcher stop the process. A process that dies
//! without answering fails the call: one that registered is monitored, and one that did not drops
//! the call's resource.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;
use trevrpc::server::RequestStream;
use trevrpc::{Metadata, Status};
use trevrpc_binding::{
    Attended, Attention, Cancelled, Dispatched, Handler, Incoming, Limit, Responded, authorized,
};

use crate::hooks::{Authorizing, Registered, encode_left};
use crate::server::RunningServer;
use crate::term::{
    atoms, binaries, binary, decode_metadata, decode_priority, decode_status, encode_addr,
    encode_certificates, encode_metadata, encode_priority, encode_stats, encode_status,
    encode_transport, iodata, is, lock, message_options, optional_term, send, supersede_filters,
};
use crate::{BATCHES, gather, next_id, runtime};

/// The processes that calls go to: one that waits for a call, or, when none does, one of the
/// dispatchers, which take turns.
pub struct Dispatchers {
    pids: Vec<LocalPid>,
    next: AtomicUsize,
    /// The processes that wait for a call, until the server ends.
    idle: Mutex<Option<Vec<LocalPid>>>,
}

impl Dispatchers {
    pub fn new(pids: Vec<LocalPid>) -> Arc<Self> {
        Arc::new(Self {
            pids,
            next: AtomicUsize::new(0),
            idle: Mutex::new(Some(Vec::new())),
        })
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

type Call = trevrpc_binding::ServerCall<Process>;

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
        let registered = self.0.context().extensions().get::<Arc<Registered>>();
        registered.map(Arc::as_ref)
    }
}

impl Drop for ServerCall {
    fn drop(&mut self) {
        self.exited();
    }
}

/// The process that handles a call, and the requests it gets.
pub struct Process {
    id: u64,
    /// The dispatcher that stops it.
    dispatcher: Option<LocalPid>,
    state: Mutex<ProcessState>,
    /// The batches of requests the runtime may send.
    credit: Semaphore,
    /// For a call whose requests have an idle timeout, which messages the process waits for.
    attention: Option<Attention>,
}

#[derive(Default)]
struct ProcessState {
    /// The process, once it registered.
    pid: Option<LocalPid>,
    /// The request messages, until then.
    requests: Option<RequestStream>,
    forwarder: Option<AbortHandle>,
}

impl Handler for Process {
    fn room(&self) {
        let pid = lock(&self.state).pid;
        if let Some(pid) = pid {
            send(pid, |env| {
                (atoms::trevrpc(), self.id, atoms::room()).encode(env)
            });
        }
    }

    fn gone(&self, cancelled: Option<Cancelled>, _waiting: bool) {
        let ProcessState {
            pid,
            requests,
            forwarder,
        } = std::mem::take(&mut *lock(&self.state));
        drop(requests);
        if let Some(forwarder) = forwarder {
            forwarder.abort();
        }
        if let (Some(cancelled), Some(pid), Some(dispatcher)) = (cancelled, pid, self.dispatcher) {
            stop(dispatcher, pid, Some(&cancelled));
        }
    }
}

/// Has `dispatcher` stop `process`, whose call ended.
pub fn stop(dispatcher: LocalPid, process: LocalPid, cancelled: Option<&Cancelled>) {
    // A server that stops gives its handlers time to clean up.
    let stop = match cancelled {
        Some(Cancelled::Shutdown) => atoms::shutdown(),
        _ => atoms::cancel(),
    };
    send(dispatcher, |env| (stop, process).encode(env));
}

/// Sends the call to a process, with its request message if it has only one.
pub fn dispatch(
    dispatchers: &Dispatchers,
    stopping: Arc<AtomicBool>,
    route: usize,
    incoming: Incoming,
) -> Dispatched<Process> {
    let Incoming {
        context,
        body,
        requests,
    } = incoming;
    // The one that authorized the call runs it.
    let authorized = authorized::<Authorizing>(&context);
    let authorized = authorized.and_then(|authorized| authorized.asked().process());
    let dispatcher = dispatchers.next();
    let process = Process {
        id: next_id(),
        dispatcher,
        attention: requests.as_ref().and_then(Attention::to),
        state: Mutex::new(ProcessState {
            requests,
            ..ProcessState::default()
        }),
        credit: Semaphore::new(BATCHES),
    };
    let call = Call::new(context, process, Limit::MANY);
    let pid = authorized.or_else(|| dispatchers.idle()).or(dispatcher);
    if let Some(pid) = pid {
        send(pid, |env| {
            (
                atoms::call(),
                route,
                ResourceArc::new(ServerCall(Arc::clone(&call))),
                call.handler().id,
                optional_term(env, body, |env, body| binary(env, &body)),
                encode_metadata(env, call.context().metadata()),
                encode_left(env, call.context().time_remaining()),
            )
                .encode(env)
        });
    }
    Dispatched::new(call, stopping)
}

/// Sends the request messages to the handler, in batches of what has arrived.
async fn forward(call: Arc<Call>, handler: LocalPid, requests: RequestStream) {
    let process = call.handler();
    let mut requests = Attended::new(requests, process.attention.as_ref());
    let mut batch = Vec::new();
    loop {
        if let Ok(credit) = process.credit.acquire().await {
            credit.forget();
        }
        let end = gather(&mut requests, Bytes::len, &mut batch).await;
        send(handler, |env| {
            let end = match &end {
                None => atoms::more().encode(env),
                Some(Ok(())) => atoms::eof().encode(env),
                Some(Err(status)) => (atoms::error(), encode_status(env, status)).encode(env),
            };
            (atoms::trevrpc(), process.id, binaries(env, &batch), end).encode(env)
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
    if call.0.is_closed() {
        return atoms::cancelled();
    }
    // It runs, so this does not fail.
    let _ = call.monitor(Some(env), &handler);
    let call = &call.0;
    let mut state = lock(&call.handler().state);
    // Once it is closed, `gone` looks here for whom to stop, which it finds or has done already.
    if call.is_closed() {
        return atoms::cancelled();
    }
    state.pid = Some(handler);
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
    call.0.handler().credit.add_permits(1);
    atoms::ok()
}

/// Says that the handler waits for the request messages up to `message`, counted from one. For a call
/// with an idle timeout, which counts only then.
#[rustler::nif]
fn call_await(call: ResourceArc<ServerCall>, message: u64) -> Atom {
    if let Some(attention) = &call.0.handler().attention {
        attention.wants(message);
    }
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
    Ok(match call.0.respond(message, options) {
        Responded::Taken => atoms::ok(),
        Responded::Wait => atoms::wait(),
        Responded::Closed => atoms::closed(),
    })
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
    if call.has_started() {
        let status = Status::internal("response headers already sent");
        return Ok(env.error_tuple(encode_status(env, &status)));
    }
    for (key, value) in decode_metadata(headers)? {
        if let Err(status) = call.context().set_response_header(&key, value) {
            return Ok(env.error_tuple(encode_status(env, &status)));
        }
    }
    call.start();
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
        .try_for_each(|(key, value)| call.0.context().set_response_metadata(&key, value));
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
    let context = &call.0.context();
    let peer = optional_term(env, context.remote_addr(), encode_addr);
    (
        encode_transport(context.transport()),
        peer,
        context.early_data(),
    )
        .encode(env)
}

/// The certificates of the call's client.
#[rustler::nif]
fn call_client_certificates(env: Env<'_>, call: ResourceArc<ServerCall>) -> Term<'_> {
    encode_certificates(env, call.0.context().client_certificates())
}

/// The stats of the call's connection now.
#[rustler::nif]
fn call_stats(env: Env<'_>, call: ResourceArc<ServerCall>) -> Term<'_> {
    encode_stats(env, &call.0.context().connection_stats())
}

/// How many requests arrived as datagrams, on message streams, stream-compressed, field-compressed,
/// and compressed on their own, without a dictionary and with one.
#[rustler::nif]
fn call_counts(call: ResourceArc<ServerCall>) -> (u64, u64, u64, u64, u64, u64) {
    let context = &call.0.context();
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
    call.0.context().request_priority().map_or_else(
        || atoms::undefined().encode(env),
        |priority| encode_priority(priority).encode(env),
    )
}

#[rustler::nif]
fn call_set_priority(call: ResourceArc<ServerCall>, priority: u8) -> Atom {
    call.0.context().set_priority(decode_priority(priority));
    atoms::ok()
}

/// Abandons the response messages that `trevrpc` took. It takes them as soon as it has room, so the
/// ones still queued here are at most those of one full queue.
#[rustler::nif]
fn call_supersede(call: ResourceArc<ServerCall>, filters: Vec<(Atom, u64)>) -> NifResult<Atom> {
    let filters = supersede_filters(filters)?;
    call.0.context().supersede_responses_matching(&filters);
    Ok(atoms::ok())
}

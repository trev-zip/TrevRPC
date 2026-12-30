//! What a server asks and tells Erlang around its calls: the authorizer, the finish functions of the
//! interceptors, and telemetry.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rustler::env::SavedTerm;
use rustler::{Atom, Encoder, Env, LocalPid, NifResult, OwnedEnv, ResourceArc, Term};
use trevrpc::Status;
use trevrpc::server::{
    AuthorizationRequest, Finish, Interceptor, Metrics, RequestContext, RpcFinished, RpcStarted,
};
use trevrpc_binding::{Asked, Cancelled};

use crate::call::{Dispatchers, ServerCall, stop};
use crate::clock;
use crate::term::{
    atoms, binary, decode_status, encode_addr, encode_certificates, encode_metadata, encode_status,
    encode_transport, is, lock, optional_term, send,
};

/// The process that authorizes a call, and then waits to handle it, so that what the authorizer found
/// stays in Erlang.
pub struct Authorizing {
    /// The process, once it registered.
    process: Mutex<Option<LocalPid>>,
    /// The dispatcher that stops it.
    dispatcher: Option<LocalPid>,
}

impl Authorizing {
    pub fn process(&self) -> Option<LocalPid> {
        *lock(&self.process)
    }
}

impl Asked for Authorizing {
    fn gone(&self, cancelled: Option<Cancelled>) {
        if let (Some(process), Some(dispatcher)) = (self.process(), self.dispatcher) {
            stop(dispatcher, process, cancelled.as_ref());
        }
    }
}

/// What the authorizing process holds.
pub struct Authorization(Arc<trevrpc_binding::Authorization<Authorizing>>);

#[rustler::resource_impl]
impl rustler::Resource for Authorization {}

impl Drop for Authorization {
    fn drop(&mut self) {
        // Nothing, unless the process never answered.
        self.0.answer(Err(Status::internal(
            "the authorizer exited without an answer",
        )));
    }
}

/// How long is left of a call's timeout in milliseconds, or `infinity`.
pub fn encode_left(env: Env<'_>, left: Option<Duration>) -> Term<'_> {
    left.map_or_else(
        || atoms::infinity().encode(env),
        |left| {
            u64::try_from(left.as_millis())
                .unwrap_or(u64::MAX)
                .encode(env)
        },
    )
}

/// Has a process authorize a call.
pub fn ask(
    dispatchers: &Dispatchers,
    request: &AuthorizationRequest<'_>,
) -> Result<Arc<trevrpc_binding::Authorization<Authorizing>>, Status> {
    let dispatcher = dispatchers.next();
    let Some(pid) = dispatchers.idle().or(dispatcher) else {
        return Err(Status::unavailable("server is shutting down"));
    };
    let asked = trevrpc_binding::Authorization::new(Authorizing {
        process: Mutex::new(None),
        dispatcher,
    });
    let rpc = request.request;
    send(pid, |env| {
        let left = request
            .deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let kind: u8 = u8::try_from(i32::from(rpc.rpc_kind())).unwrap_or_default();
        let info = (
            binary(env, rpc.method.as_bytes()),
            kind,
            encode_metadata(env, &rpc.metadata),
            (
                optional_term(env, request.remote_addr, encode_addr),
                encode_certificates(env, request.client_certificates),
            ),
            encode_transport(request.transport),
            request.early_data,
            encode_left(env, left),
        );
        let authorization = ResourceArc::new(Authorization(Arc::clone(&asked)));
        (atoms::authorize(), authorization, info).encode(env)
    });
    Ok(asked)
}

/// Makes the calling process the one that authorizes a call, unless the call ended already.
#[rustler::nif]
fn authorization_start(env: Env<'_>, authorization: ResourceArc<Authorization>) -> Atom {
    let authorization = &authorization.0;
    let mut process = lock(&authorization.asked().process);
    // Once it is closed, `gone` looks here for whom to stop, which it finds or has done already.
    if authorization.is_closed() {
        return atoms::cancelled();
    }
    *process = Some(env.pid());
    drop(process);
    atoms::ok()
}

/// Accepts a call with `ok`, or rejects it with a status.
#[rustler::nif]
fn authorization_reply(
    authorization: ResourceArc<Authorization>,
    answer: Term<'_>,
) -> NifResult<Atom> {
    authorization.0.answer(if is(answer, atoms::ok()) {
        Ok(())
    } else {
        Err(decode_status(answer)?)
    });
    Ok(atoms::ok())
}

/// Keeps the finish functions that a call's interceptors register, which are Erlang functions that
/// run before its handler in the handler's process, and hands them over with how the call ended.
pub struct Finishes(pub Arc<Dispatchers>);

/// The finish functions of a call.
pub struct Registered(Mutex<Registry>);

enum Registry {
    /// The functions, the last registered first, in the environment that holds them.
    Open(Option<(OwnedEnv, Vec<SavedTerm>)>),
    Ended(Ended),
}

#[derive(Clone)]
struct Ended {
    error: Option<Status>,
    elapsed: Duration,
}

impl Ended {
    /// `{Status | ok, Microseconds}`.
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        (
            encode_end(env, self.error.as_ref()),
            u64::try_from(self.elapsed.as_micros()).unwrap_or(u64::MAX),
        )
            .encode(env)
    }
}

/// The status a call ended with, `ok` for none.
fn encode_end<'a>(env: Env<'a>, error: Option<&Status>) -> Term<'a> {
    error.map_or_else(
        || atoms::ok().encode(env),
        |status| encode_status(env, status),
    )
}

#[trevrpc::async_trait]
impl Interceptor for Finishes {
    async fn intercept(&self, context: &mut RequestContext) -> Result<Option<Finish>, Status> {
        let registered = Arc::new(Registered(Mutex::new(Registry::Open(None))));
        context.extensions_mut().insert(Arc::clone(&registered));
        let dispatcher = self.0.next();
        let method = context.full_method().to_owned();
        let kind = u8::try_from(i32::from(context.kind())).unwrap_or_default();
        Ok(Some(Box::new(move |finished: &RpcFinished| {
            let ended = Ended {
                error: finished.error.clone(),
                elapsed: finished.elapsed,
            };
            let registry =
                std::mem::replace(&mut *lock(&registered.0), Registry::Ended(ended.clone()));
            if let (Registry::Open(Some((mut env, functions))), Some(dispatcher)) =
                (registry, &dispatcher)
            {
                let _ = env.send_and_clear(dispatcher, |env| {
                    let functions = functions
                        .iter()
                        .rev()
                        .map(|function| function.load(env))
                        .collect::<Vec<_>>();
                    let method = binary(env, method.as_bytes());
                    (atoms::finish(), functions, method, kind, ended.encode(env))
                });
            }
        })))
    }
}

/// Registers a finish function of a call, which a process gets to run when the call ends. Returns
/// `{ended, {Status, Microseconds}}` if it ended already.
#[rustler::nif]
fn call_on_finish<'a>(env: Env<'a>, call: ResourceArc<ServerCall>, function: Term<'a>) -> Term<'a> {
    let Some(registered) = call.registered() else {
        return atoms::ok().encode(env);
    };
    let mut registry = lock(&registered.0);
    match &mut *registry {
        Registry::Open(open) => {
            let (kept, functions) = open.get_or_insert_with(|| (OwnedEnv::new(), Vec::new()));
            functions.push(kept.save(function));
            atoms::ok().encode(env)
        }
        Registry::Ended(ended) => (atoms::ended(), ended.encode(env)).encode(env),
    }
}

/// Sends the start and the end of every call to processes that emit them as telemetry events, both
/// to the same one.
pub struct Telemetry(pub Vec<LocalPid>);

impl Telemetry {
    fn process(&self, call: u64) -> Option<&LocalPid> {
        let index = usize::try_from(call).ok()?.checked_rem(self.0.len())?;
        self.0.get(index)
    }
}

impl Metrics for Telemetry {
    fn rpc_started(&self, event: &RpcStarted) {
        let Some(process) = self.process(event.call) else {
            return;
        };
        send(*process, |env| {
            let kind = event
                .kind
                .map(|kind| u8::try_from(i32::from(kind)).unwrap_or_default());
            let meta = (
                binary(env, event.service.as_bytes()),
                binary(env, event.method.as_bytes()),
                optional_term(env, kind, |env, kind| kind.encode(env)),
                event.registered,
                optional_term(env, event.remote_addr, encode_addr),
                encode_transport(event.transport),
            );
            let now = clock(Instant::now());
            (atoms::started(), event.call, now, meta).encode(env)
        });
    }

    fn rpc_finished(&self, event: &RpcFinished) {
        let Some(process) = self.process(event.call) else {
            return;
        };
        send(*process, |env| {
            (
                atoms::finished(),
                event.call,
                u64::try_from(event.elapsed.as_nanos()).unwrap_or(u64::MAX),
                encode_end(env, event.error.as_ref()),
                event.request_body_len,
                event.response_body_len,
            )
                .encode(env)
        });
    }
}

/// A browser session that a server's process was asked about.
pub struct Session {
    owner: LocalPid,
    /// The process that decides, which the server's started for it.
    process: Mutex<Option<LocalPid>>,
}

impl Asked for Session {
    fn gone(&self, _cancelled: Option<Cancelled>) {
        // A client that asks for sessions and leaves would otherwise have ever more of them run.
        let process = *lock(&self.process);
        if let Some(process) = process {
            send(self.owner, |env| {
                (atoms::trevrpc_nif(), atoms::given_up(), process).encode(env)
            });
        }
    }
}

/// What the process that decides holds.
pub struct Admission(Arc<trevrpc_binding::Admission<Session>>);

#[rustler::resource_impl]
impl rustler::Resource for Admission {}

impl Drop for Admission {
    fn drop(&mut self) {
        // Nothing, unless the process never answered.
        self.0.answer(false);
    }
}

/// Sends `{trevrpc_nif, admit, Admission, Request}` to a server's process, for the answer, and
/// `{trevrpc_nif, given_up, Process}` if nobody waits any more for what `Process` decides.
pub fn ask_admission(
    owner: LocalPid,
    request: impl for<'a> FnOnce(Env<'a>) -> Term<'a>,
) -> Arc<trevrpc_binding::Admission<Session>> {
    let asked = trevrpc_binding::Admission::new(Session {
        owner,
        process: Mutex::new(None),
    });
    send(owner, |env| {
        let admission = ResourceArc::new(Admission(Arc::clone(&asked)));
        (
            atoms::trevrpc_nif(),
            atoms::admit(),
            admission,
            request(env),
        )
            .encode(env)
    });
    asked
}

/// Says that `process` decides on a session, unless nobody waits for that any more.
#[rustler::nif]
fn admission_start(admission: ResourceArc<Admission>, process: LocalPid) -> Atom {
    let admission = &admission.0;
    let mut deciding = lock(&admission.asked().process);
    // Once it is closed, `gone` looks here for whom to stop, which it finds or has done already.
    if admission.is_closed() {
        return atoms::cancelled();
    }
    *deciding = Some(process);
    drop(deciding);
    atoms::ok()
}

#[rustler::nif]
fn admission_reply(admission: ResourceArc<Admission>, admitted: bool) -> Atom {
    admission.0.answer(admitted);
    atoms::ok()
}

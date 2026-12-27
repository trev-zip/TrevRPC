//! What a server asks and tells Erlang around its calls: the authorizer, the finish functions of the
//! interceptors, and telemetry.

use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use rustler::env::SavedTerm;
use rustler::{Atom, Encoder, Env, LocalPid, NifResult, OwnedEnv, ResourceArc, Term};
use trevrpc::Status;
use trevrpc::server::{
    AuthorizationRequest, Authorizer, Finish, Interceptor, Metrics, RequestContext, RpcFinished,
    RpcStarted,
};

use crate::call::{Dispatchers, ServerCall};
use crate::clock;
use crate::term::{
    atoms, binary, decode_status, encode_addr, encode_metadata, encode_status, encode_transport,
    is, lock, optional_term, send,
};

/// Has a process authorize each call, which then runs its handler, so that what the authorizer found
/// stays in Erlang.
pub struct ErlangAuthorizer(pub Arc<Dispatchers>);

/// A call that a process authorizes, or authorized and waits to handle.
struct Pending {
    state: Mutex<PendingState>,
    dispatcher: Option<LocalPid>,
}

#[derive(Default)]
struct PendingState {
    process: Option<LocalPid>,
    answer: Option<Result<(), Status>>,
    waker: Option<Waker>,
    /// Whether nobody waits for the answer any more, or the process got its call.
    closed: bool,
}

impl Pending {
    fn answer(&self, answer: Result<(), Status>) {
        let mut state = lock(&self.state);
        if state.answer.is_none() {
            state.answer = Some(answer);
        }
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// The runtime's side of an authorization. Dropping it stops the process, unless it got its call.
pub struct Authorized(Arc<Pending>);

impl Authorized {
    /// The process that authorized the call, which gets it.
    pub fn take(&self) -> Option<LocalPid> {
        let mut state = lock(&self.0.state);
        if std::mem::replace(&mut state.closed, true) {
            return None;
        }
        state.process
    }
}

impl Drop for Authorized {
    fn drop(&mut self) {
        if let (Some(process), Some(dispatcher)) = (self.take(), &self.0.dispatcher) {
            send(*dispatcher, |env| (atoms::cancel(), process).encode(env));
        }
    }
}

/// What the authorizing process holds.
pub struct Authorization(Arc<Pending>);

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

#[trevrpc::async_trait]
impl Authorizer for ErlangAuthorizer {
    async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        self.authorize_with_extensions(request, &mut http::Extensions::new())
            .await
    }

    async fn authorize_with_extensions(
        &self,
        request: &AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> Result<(), Status> {
        let dispatcher = self.0.next();
        let pending = Arc::new(Pending {
            state: Mutex::default(),
            dispatcher,
        });
        let authorized = Authorized(Arc::clone(&pending));
        let Some(pid) = self.0.idle().or(dispatcher) else {
            return Err(Status::unavailable("server is shutting down"));
        };
        let rpc = request.request;
        send(pid, |env| {
            let left = (rpc.timeout_nanos != 0).then(|| Duration::from_nanos(rpc.timeout_nanos));
            let kind: u8 = u8::try_from(i32::from(rpc.rpc_kind())).unwrap_or_default();
            let info = (
                binary(env, rpc.method.as_bytes()),
                kind,
                encode_metadata(env, &rpc.metadata),
                optional_term(env, request.remote_addr, encode_addr),
                encode_transport(request.transport),
                request.early_data,
                encode_left(env, left),
            );
            let authorization = ResourceArc::new(Authorization(Arc::clone(&pending)));
            (atoms::authorize(), authorization, info).encode(env)
        });
        std::future::poll_fn(|cx| {
            let mut state = lock(&pending.state);
            if let Some(answer) = &state.answer {
                return Poll::Ready(answer.clone());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await?;
        // Kept with the call, and shared by the clones of its context.
        extensions.insert(Arc::new(authorized));
        Ok(())
    }
}

/// Makes the calling process the one that authorizes a call, unless the call ended already.
#[rustler::nif]
fn authorization_start(env: Env<'_>, authorization: ResourceArc<Authorization>) -> Atom {
    let mut state = lock(&authorization.0.state);
    if state.closed {
        return atoms::cancelled();
    }
    state.process = Some(env.pid());
    drop(state);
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

/// Asks a server's process a question with a yes or no answer, from a synchronous callback: the
/// thread waits, and its other tasks move to another one meanwhile.
pub mod admission {
    use std::sync::mpsc;
    use std::time::Duration;

    use rustler::{Atom, Encoder, Env, LocalPid, ResourceArc, Term};

    use crate::term::{atoms, send};

    /// How long an admission function has to answer.
    const TIMEOUT: Duration = Duration::from_secs(5);

    pub struct Admission(mpsc::SyncSender<bool>);

    #[rustler::resource_impl]
    impl rustler::Resource for Admission {}

    /// Sends `{trevrpc_nif, admit, Kind, Admission, Request}` and waits.
    pub fn ask(
        owner: LocalPid,
        kind: Atom,
        request: impl for<'a> FnOnce(Env<'a>) -> Term<'a>,
    ) -> bool {
        let (answer, answered) = mpsc::sync_channel(1);
        send(owner, |env| {
            let admission = ResourceArc::new(Admission(answer));
            (
                atoms::trevrpc_nif(),
                atoms::admit(),
                kind,
                admission,
                request(env),
            )
                .encode(env)
        });
        tokio::task::block_in_place(|| answered.recv_timeout(TIMEOUT)).unwrap_or(false)
    }

    #[rustler::nif]
    fn admission_reply(admission: ResourceArc<Admission>, admitted: bool) -> Atom {
        let _ = admission.0.try_send(admitted);
        atoms::ok()
    }
}

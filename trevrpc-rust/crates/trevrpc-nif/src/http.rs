//! The HTTP fallback: the requests that `TrevRPC` does not claim, which Erlang processes answer.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode, Version};
use http_body::{Body, Frame};
use http_body_util::BodyExt as _;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::Notify;
use trevrpc::fallback::{BoxError, FallbackBody, RemoteAddr};

use crate::call::Dispatchers;
use crate::client::QUEUE_BYTES;
use crate::term::{atoms, binary, encode_addr, iodata, lock, optional_term, send};
use crate::{next_id, runtime};

/// The service that hands requests to processes.
#[derive(Clone)]
pub struct Fallback(pub Arc<Dispatchers>);

/// A request, and its response as its process gives it.
struct Exchange {
    id: u64,
    state: Mutex<State>,
    /// Tells the task that reads the request body that the client is gone, or got everything.
    gone: Notify,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct State {
    process: Option<LocalPid>,
    /// The request body, unless a task reads it.
    body: Option<FallbackBody>,
    /// The response head, until it goes out.
    head: Option<(StatusCode, HeaderMap)>,
    answered: bool,
    queue: VecDeque<Bytes>,
    queued: usize,
    finished: bool,
    aborted: bool,
    /// Whether the client is gone, or got everything.
    closed: bool,
    /// Whether the process waits for room.
    waiting: bool,
    waker: Option<Waker>,
}

impl Exchange {
    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let mut state = lock(&self.state);
        let changed = change(&mut state);
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
        changed
    }
}

/// What the request's process holds.
pub struct HttpRequest(Arc<Exchange>);

#[rustler::resource_impl]
impl rustler::Resource for HttpRequest {
    /// The request's process is gone, though another may still hold the request.
    fn down<'a>(&'a self, _env: Env<'a>, _process: LocalPid, _monitor: Monitor) {
        self.exited();
    }
}

impl HttpRequest {
    /// Aborts the response, unless its process ended it.
    fn exited(&self) {
        self.0.change(|state| state.aborted |= !state.finished);
    }
}

impl Drop for HttpRequest {
    fn drop(&mut self) {
        self.exited();
    }
}

/// The runtime's side of a request. Dropping it before the response ended stops the process.
struct Client {
    exchange: Arc<Exchange>,
    dispatcher: Option<LocalPid>,
}

impl Drop for Client {
    fn drop(&mut self) {
        let mut state = lock(&self.exchange.state);
        state.closed = true;
        let body = state.body.take();
        let process = state.process.filter(|_| !state.finished);
        drop(state);
        drop(body);
        // Kept for a task that does not wait yet.
        self.exchange.gone.notify_one();
        if let (Some(process), Some(dispatcher)) = (process, &self.dispatcher) {
            send(*dispatcher, |env| (atoms::cancel(), process).encode(env));
        }
    }
}

impl tower_service::Service<Request<FallbackBody>> for Fallback {
    type Response = Response<Reply>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<FallbackBody>) -> Self::Future {
        let dispatcher = self.0.next();
        let (parts, body) = request.into_parts();
        let exchange = Arc::new(Exchange {
            id: next_id(),
            state: Mutex::new(State {
                body: Some(body),
                ..State::default()
            }),
            gone: Notify::new(),
        });
        if let Some(pid) = self.0.idle().or(dispatcher) {
            send(pid, |env| encode_request(env, &exchange, &parts));
        }
        let client = Client {
            exchange,
            dispatcher,
        };
        Box::pin(async move {
            let (status, headers) = std::future::poll_fn(|cx| client.poll_head(cx)).await?;
            let mut response = Response::new(Reply(client));
            *response.status_mut() = status;
            *response.headers_mut() = headers;
            Ok(response)
        })
    }
}

pub const fn protocol(version: Version) -> &'static str {
    match version {
        Version::HTTP_3 => "HTTP/3.0",
        Version::HTTP_2 => "HTTP/2.0",
        _ => "HTTP/1.1",
    }
}

/// `{request, Request, Id, {Method, Path, Query, Headers, Authority, Protocol, Peer}}`.
fn encode_request<'a>(
    env: Env<'a>,
    exchange: &Arc<Exchange>,
    parts: &http::request::Parts,
) -> Term<'a> {
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| {
            (
                binary(env, name.as_str().as_bytes()),
                binary(env, value.as_bytes()),
            )
        })
        .collect::<Vec<_>>();
    let authority = parts.uri.authority().map_or_else(
        || {
            let host = parts.headers.get(http::header::HOST);
            host.map_or(&b""[..], HeaderValue::as_bytes)
        },
        |authority| authority.as_str().as_bytes(),
    );
    let peer = parts.extensions.get::<RemoteAddr>();
    let request = (
        binary(env, parts.method.as_str().as_bytes()),
        binary(env, parts.uri.path().as_bytes()),
        binary(env, parts.uri.query().unwrap_or_default().as_bytes()),
        headers,
        binary(env, authority),
        binary(env, protocol(parts.version).as_bytes()),
        optional_term(env, peer, |env, peer| encode_addr(env, peer.0)),
    );
    let resource = ResourceArc::new(HttpRequest(Arc::clone(exchange)));
    (atoms::request(), resource, exchange.id, request).encode(env)
}

impl Client {
    fn poll_head(&self, cx: &Context<'_>) -> Poll<Result<(StatusCode, HeaderMap), BoxError>> {
        let mut state = lock(&self.exchange.state);
        if let Some(head) = state.head.take() {
            return Poll::Ready(Ok(head));
        }
        if state.aborted {
            return Poll::Ready(Err("the handler exited without a response".into()));
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// The body of a response.
pub struct Reply(Client);

impl Body for Reply {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let exchange = &self.0.exchange;
        let mut state = lock(&exchange.state);
        if let Some(data) = state.queue.pop_front() {
            state.queued = state.queued.saturating_sub(data.len());
            let waiting = if state.waiting && state.queued <= QUEUE_BYTES / 2 {
                state.waiting = false;
                state.process
            } else {
                None
            };
            drop(state);
            if let Some(process) = waiting {
                send(process, |env| {
                    (atoms::trevrpc(), exchange.id, atoms::room()).encode(env)
                });
            }
            return Poll::Ready(Some(Ok(Frame::data(data))));
        }
        if state.finished {
            return Poll::Ready(None);
        }
        if state.aborted {
            return Poll::Ready(Some(Err("the handler did not end its response".into())));
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        let state = lock(&self.0.exchange.state);
        state.finished && state.queue.is_empty()
    }
}

/// Makes the calling process the one that answers the request, unless its client is gone.
#[rustler::nif]
fn http_start(env: Env<'_>, request: ResourceArc<HttpRequest>) -> Atom {
    let mut state = lock(&request.0.state);
    if state.closed {
        return atoms::cancelled();
    }
    state.process = Some(env.pid());
    drop(state);
    // It runs, so this does not fail.
    let _ = request.monitor(Some(env), &env.pid());
    atoms::ok()
}

/// What a read of the request body came to.
enum Part {
    Data(Bytes),
    Eof,
    Failed(trevrpc::Error),
    Closed,
}

/// Has the calling process get the next part of the request body, as `{trevrpc, Id, body, Data |
/// eof | {error, Reason}}`, where the reason is `closed` once the client is gone or got everything.
#[rustler::nif]
fn http_read(env: Env<'_>, request: ResourceArc<HttpRequest>) -> Atom {
    let exchange = Arc::clone(&request.0);
    let Some(mut body) = lock(&exchange.state).body.take() else {
        return atoms::closed();
    };
    let pid = env.pid();
    runtime().spawn(async move {
        // Trailers are left out.
        let read = async {
            loop {
                match body.frame().await {
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            break Part::Data(data);
                        }
                    }
                    Some(Err(error)) => break Part::Failed(error),
                    None => break Part::Eof,
                }
            }
        };
        // The end of the response does not end the request, whose client may never finish it.
        let next = tokio::select! {
            biased;
            part = read => part,
            () = exchange.gone.notified() => Part::Closed,
        };
        let mut state = lock(&exchange.state);
        if !state.closed {
            state.body = Some(body);
        }
        drop(state);
        send(pid, |env| {
            let part = match &next {
                Part::Data(data) => binary(env, data),
                Part::Eof => atoms::eof().encode(env),
                Part::Failed(error) => env.error_tuple(binary(env, error.to_string().as_bytes())),
                Part::Closed => env.error_tuple(atoms::closed()),
            };
            (atoms::trevrpc(), exchange.id, atoms::body(), part).encode(env)
        });
    });
    atoms::ok()
}

/// Answers with a response head. A name or value that HTTP does not allow is an error.
#[rustler::nif]
fn http_respond<'a>(
    env: Env<'a>,
    request: ResourceArc<HttpRequest>,
    status: u32,
    headers: Vec<(Term<'a>, Term<'a>)>,
) -> NifResult<Term<'a>> {
    // Rustler would cut a larger one down to a u16.
    let status = u16::try_from(status).map_err(|_| rustler::Error::BadArg)?;
    let Ok(status) = StatusCode::from_u16(status) else {
        return Err(rustler::Error::BadArg);
    };
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(&iodata(name)?);
        let value = HeaderValue::from_bytes(&iodata(value)?);
        let (Ok(name), Ok(value)) = (name, value) else {
            return Err(rustler::Error::BadArg);
        };
        map.append(name, value);
    }
    let sent = request.0.change(|state| {
        if state.closed {
            return atoms::closed();
        }
        if !std::mem::replace(&mut state.answered, true) {
            state.head = Some((status, map));
        }
        atoms::ok()
    });
    Ok(sent.encode(env))
}

/// Sends part of the response body. `wait` means that it was taken, and that the next part should
/// wait for `{trevrpc, Id, room}`.
fn send_body(
    _env: Env<'_>,
    request: ResourceArc<HttpRequest>,
    data: Term<'_>,
    fin: bool,
) -> NifResult<Atom> {
    let data = Bytes::from(iodata(data)?);
    Ok(request.0.change(|state| {
        if state.closed {
            return atoms::closed();
        }
        if !data.is_empty() {
            state.queued = state.queued.saturating_add(data.len());
            state.queue.push_back(data);
        }
        state.finished |= fin;
        if state.queued < QUEUE_BYTES || fin {
            atoms::ok()
        } else {
            state.waiting = true;
            atoms::wait()
        }
    }))
}

by_size! { http_send_small, http_send_large:
    send_body(
        request: [ResourceArc<HttpRequest>],
        data: [Term<'a>],
        fin: [bool]
    ) -> [NifResult<Atom>]
}

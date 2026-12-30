//! The HTTP fallback: the requests that `TrevRPC` does not claim, which Erlang processes answer.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::StreamExt as _;
use http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, Version};
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::Notify;
use trevrpc::ClientCertificates;
use trevrpc::fallback::{FallbackBody, HttpFallback, RemoteAddr};
use trevrpc_binding::{
    Cancelled, Handler, Headed, HttpBody, HttpDispatched, HttpExchange, Responded, http_authority,
    http_fallback,
};

use crate::call::Dispatchers;
use crate::term::{
    atoms, binary, encode_addr, encode_certificates, iodata, lock, optional_term, send,
};
use crate::{next_id, runtime};

/// Hands requests to processes.
pub struct Fallback(pub Arc<Dispatchers>);

impl Fallback {
    pub fn into_service(self) -> HttpFallback {
        http_fallback(move |request| self.dispatch(request))
    }

    fn dispatch(&self, request: Request<FallbackBody>) -> HttpDispatched<Process> {
        let dispatcher = self.0.next();
        let (parts, body) = request.into_parts();
        let exchange = Exchange::new(Process {
            id: next_id(),
            dispatcher,
            pid: Mutex::default(),
            body: Mutex::new(Some(HttpBody::new(body))),
            gone: Notify::new(),
        });
        if let Some(pid) = self.0.idle().or(dispatcher) {
            send(pid, |env| encode_request(env, &exchange, &parts));
        }
        // Why a request ends does not matter to its process.
        HttpDispatched::new(exchange, Arc::default())
    }
}

/// A request, and its response as its process gives it.
type Exchange = HttpExchange<Process>;

/// The process that answers a request, and the request body it reads.
struct Process {
    id: u64,
    /// The dispatcher that stops it.
    dispatcher: Option<LocalPid>,
    /// The process, once it registered.
    pid: Mutex<Option<LocalPid>>,
    /// The request body, unless a task reads it or the runtime is done with the request.
    body: Mutex<Option<HttpBody>>,
    /// Tells the task that reads the request body that the client is gone, or got everything.
    gone: Notify,
}

impl Handler for Process {
    fn room(&self) {
        let pid = *lock(&self.pid);
        if let Some(pid) = pid {
            send(pid, |env| {
                (atoms::trevrpc(), self.id, atoms::room()).encode(env)
            });
        }
    }

    fn gone(&self, cancelled: Option<Cancelled>, _waiting: bool) {
        let body = lock(&self.body).take();
        drop(body);
        // Kept for a task that does not wait yet.
        self.gone.notify_one();
        let pid = *lock(&self.pid);
        if let (Some(_), Some(pid), Some(dispatcher)) = (cancelled, pid, &self.dispatcher) {
            send(*dispatcher, |env| (atoms::cancel(), pid).encode(env));
        }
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
    /// Cuts the response off, unless its process ended it.
    fn exited(&self) {
        self.0.fail();
    }
}

impl Drop for HttpRequest {
    fn drop(&mut self) {
        self.exited();
    }
}

const fn protocol(version: Version) -> &'static str {
    match version {
        Version::HTTP_3 => "HTTP/3.0",
        Version::HTTP_2 => "HTTP/2.0",
        _ => "HTTP/1.1",
    }
}

/// `{request, Request, Id, {Method, Path, Query, Headers, Authority, Protocol, {Peer,
/// ClientCertificates}}}`.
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
    let peer = parts.extensions.get::<RemoteAddr>();
    let certificates = parts.extensions.get::<ClientCertificates>();
    let certificates = certificates.map_or_else(
        || Term::list_new_empty(env),
        |certificates| encode_certificates(env, certificates),
    );
    let request = (
        binary(env, parts.method.as_str().as_bytes()),
        binary(env, parts.uri.path().as_bytes()),
        binary(env, parts.uri.query().unwrap_or_default().as_bytes()),
        headers,
        binary(env, http_authority(parts)),
        binary(env, protocol(parts.version).as_bytes()),
        (
            optional_term(env, peer, |env, peer| encode_addr(env, peer.0)),
            certificates,
        ),
    );
    let resource = ResourceArc::new(HttpRequest(Arc::clone(exchange)));
    (atoms::request(), resource, exchange.handler().id, request).encode(env)
}

/// Makes the calling process the one that answers the request, unless its client is gone.
#[rustler::nif]
fn http_start(env: Env<'_>, request: ResourceArc<HttpRequest>) -> Atom {
    {
        // Held until it is decided who sees the other: this, or the end of the request.
        let mut pid = lock(&request.0.handler().pid);
        if request.0.is_over() {
            return atoms::cancelled();
        }
        *pid = Some(env.pid());
    }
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
    let Some(mut body) = lock(&exchange.handler().body).take() else {
        return atoms::closed();
    };
    let pid = env.pid();
    runtime().spawn(async move {
        let process = exchange.handler();
        // The end of the response does not end the request, whose client may never finish it.
        let next = tokio::select! {
            biased;
            part = body.next() => match part {
                Some(Ok(part)) => Part::Data(part),
                Some(Err(error)) => Part::Failed(error),
                None => Part::Eof,
            },
            () = process.gone.notified() => Part::Closed,
        };
        {
            let mut kept = lock(&process.body);
            if !exchange.is_closed() {
                *kept = Some(body);
            }
        }
        send(pid, |env| {
            let part = match &next {
                Part::Data(data) => binary(env, data),
                Part::Eof => atoms::eof().encode(env),
                Part::Failed(error) => env.error_tuple(binary(env, error.to_string().as_bytes())),
                Part::Closed => env.error_tuple(atoms::closed()),
            };
            (atoms::trevrpc(), process.id, atoms::body(), part).encode(env)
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
    let sent = match request.0.respond(status, map) {
        Headed::Taken | Headed::Twice => atoms::ok(),
        Headed::Closed => atoms::closed(),
    };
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
    if fin {
        return Ok(if request.0.finish(data) {
            atoms::ok()
        } else {
            atoms::closed()
        });
    }
    Ok(match request.0.send(data) {
        Responded::Taken => atoms::ok(),
        Responded::Wait => atoms::wait(),
        Responded::Closed => atoms::closed(),
    })
}

by_size! { http_send_small, http_send_large:
    send_body(
        request: [ResourceArc<HttpRequest>],
        data: [Term<'a>],
        fin: [bool]
    ) -> [NifResult<Atom>]
}

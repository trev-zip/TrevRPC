//! Servers, and the calls that queues have of them.

use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use trevrpc::server::{RequestContext, Server, ServerOptions};
use trevrpc::{Delivery, MessageOptions, Metadata, Priority, RpcKind, Status};
use trevrpc_binding::{
    Authorization, Cancelled, Certificates, ClientAuth, Dispatched, Event as Wait, Handler,
    Identity, Incoming, Limit, Listen, Message, Method, Presented, Ready, Reported, Requests,
    Responded, ServerCall, Stop, Taken, authorize, authorized, listen, lock, report_calls,
};

use crate::authorizing::{Question, ask};
use crate::events::{EventQueue, Item, Waiter};
use crate::http::{HttpHead, Origin, fallback};
use crate::queue::{Call, End, Event, Queue, Shared};
use crate::{TrevrpcEventKind, TrevrpcResult};

/// A method that a server takes calls of.
pub struct Route {
    pub method: Arc<Method>,
    pub priority: Option<Priority>,
    pub user_data: u64,
}

/// What a server is, besides its routes.
pub struct Settings {
    pub options: ServerOptions,
    /// Whether the application takes the HTTP requests that are no calls.
    pub http_requests: bool,
    pub presented: Presented,
    pub clients: ClientAuth,
    pub listen: Listen,
}

/// How to serve.
pub struct ServeOptions {
    /// Or what is wrong with them.
    pub settings: Result<Settings, Status>,
    pub routes: Vec<Route>,
    /// The queues that take the calls, or none for the server's own.
    pub queues: Vec<Arc<Shared>>,
    /// Whether the application authorizes calls.
    pub authorize: bool,
    /// What the server reports of its calls.
    pub reported: Reported,
    pub user_data: u64,
}

/// The queues that take calls: each call goes to the one that has the least to do, and those that have
/// as little as each other take turns. The thread of one may be busy with a handler that computes for
/// long, which calls should go past: one at most ends up behind it, as others then have less to do.
pub struct Turns {
    queues: Box<[Arc<Shared>]>,
    turn: AtomicUsize,
}

impl Turns {
    pub fn new(queues: Vec<Arc<Shared>>) -> Arc<Self> {
        Arc::new(Self {
            queues: queues.into(),
            turn: AtomicUsize::new(0),
        })
    }

    /// The queues, starting with the one that is to take the next call.
    pub fn next(&self) -> impl Iterator<Item = &Arc<Shared>> {
        let queues = self.queues.len();
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        let turn = turn.checked_rem(queues).unwrap_or_default();
        let in_turn = self.queues.iter().cycle().skip(turn);
        let least = if queues > 1 {
            // The first of them.
            let loads = in_turn.clone().take(queues).map(|queue| queue.load());
            let least = loads.enumerate().min_by_key(|(_, load)| *load);
            least.map_or(0, |(index, _)| index)
        } else {
            0
        };
        in_turn.skip(least).take(queues)
    }

    /// Has the next queue that is still there `receive` what arrived, or goes on with that if none is.
    pub fn take<T, D>(
        &self,
        arrived: T,
        receive: impl Fn(T, &Arc<Shared>) -> ControlFlow<D, T>,
    ) -> ControlFlow<D, T> {
        self.next().try_fold(arrived, receive)
    }
}

/// The ports of a server that listens.
#[derive(Clone, Copy)]
pub struct Ports {
    pub udp: u16,
    pub tcp: Option<u16>,
}

pub struct ServerEntry {
    stop: Stop,
    ports: Arc<OnceLock<Ports>>,
    /// What it presents, unless that is a development certificate.
    identity: Option<Arc<Identity>>,
    task: JoinHandle<()>,
}

impl ServerEntry {
    /// Stops the server, and returns the task that does.
    pub fn close(self) -> JoinHandle<()> {
        self.stop.stop();
        self.task
    }
}

impl Queue {
    /// Starts a server.
    pub fn serve(&self, options: ServeOptions) -> u64 {
        // Held until the server is in the table, which its events are looked up in.
        let mut handles = lock(&self.shared.handles);
        let id = handles.next();
        let kind = TrevrpcEventKind::ServerStopped;
        let end = End::new(&self.shared, kind, id, options.user_data);
        let (stop, ports) = (Stop::default(), Arc::<OnceLock<Ports>>::default());
        let settings = options.settings.as_ref().ok();
        let identity = settings.and_then(|settings| settings.presented.identity().ok().cloned());
        let running = run(
            options,
            Stopping {
                requested: stop.requested(),
                cancels: stop.stopping(),
                watched: stop.watch(),
            },
            Arc::clone(&ports),
            end,
        );
        let task = self.threads.handle.spawn(running);
        handles.servers.insert(
            id,
            ServerEntry {
                stop,
                ports,
                identity,
                task,
            },
        );
        id
    }

    /// Runs `body` with a server that has not ended.
    fn with_server<T>(
        &self,
        server: u64,
        body: impl FnOnce(&ServerEntry) -> Result<T, TrevrpcResult>,
    ) -> Result<T, TrevrpcResult> {
        let handles = lock(&self.shared.handles);
        body(handles.servers.get(&server).ok_or(TrevrpcResult::Ended)?)
    }

    pub fn stop_server(&self, server: u64) -> Result<(), TrevrpcResult> {
        self.with_server(server, |server| {
            server.stop.stop();
            Ok(())
        })
    }

    pub fn ports(&self, server: u64) -> Result<Ports, TrevrpcResult> {
        self.with_server(server, |server| {
            server
                .ports
                .get()
                .copied()
                .ok_or(TrevrpcResult::NotConnected)
        })
    }

    /// What a server presents that can be replaced.
    fn identity(&self, server: u64) -> Result<Arc<Identity>, TrevrpcResult> {
        self.with_server(server, |server| {
            let identity = server.identity.as_ref();
            identity.cloned().ok_or(TrevrpcResult::InvalidArgument)
        })
    }

    /// Has a server present `certificates`, unless something is wrong with them.
    pub fn set_certificates(
        &self,
        server: u64,
        certificates: Result<Certificates, Status>,
    ) -> Result<(), TrevrpcResult> {
        let identity = self.identity(server)?;
        identity.present(certificates.map_err(|_| TrevrpcResult::InvalidArgument)?);
        Ok(())
    }

    pub fn set_challenge(
        &self,
        server: u64,
        name: &str,
        chain: &[u8],
        key: &[u8],
    ) -> Result<(), TrevrpcResult> {
        let identity = self.identity(server)?;
        // Where the challenges come, so that they do not fail without a word.
        if self.ports(server)?.tcp.is_none() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        identity
            .set_challenge(name, chain, key)
            .map_err(|_| TrevrpcResult::InvalidArgument)
    }

    pub fn remove_challenge(&self, server: u64, name: &str) -> Result<(), TrevrpcResult> {
        self.identity(server)?.remove_challenge(name);
        Ok(())
    }

    /// Runs `body` with a call to a server, which may have ended.
    pub fn incoming<T>(
        &self,
        call: u64,
        body: impl FnOnce(&Answering) -> Result<T, TrevrpcResult>,
    ) -> Result<T, TrevrpcResult> {
        match self.call(call)? {
            Call::Incoming(call) => body(&call),
            Call::Unary(_) | Call::Streaming(_) | Call::Http(_) | Call::Asking(_) => {
                Err(TrevrpcResult::InvalidArgument)
            }
        }
    }

    /// Answers an HTTP request with a head.
    pub fn respond_http(
        &self,
        request: u64,
        status: StatusCode,
        headers: HeaderMap,
    ) -> Result<(), TrevrpcResult> {
        match self.call(request)? {
            Call::Http(request) => request.respond(status, headers),
            _ => Err(TrevrpcResult::InvalidArgument),
        }
    }

    /// Ends a call to a server, or the response of an HTTP request, of which nothing more is heard,
    /// unless it ended before: then its last event says how. `end` is what it ends with, and the
    /// metadata that follows a success. A call that was to be authorized is refused so, and has no
    /// success.
    pub fn answer(
        &self,
        id: u64,
        end: Result<(Vec<u8>, Metadata), Status>,
    ) -> Result<(), TrevrpcResult> {
        match self.call(id)? {
            Call::Asking(_) => {
                let refusal = end.err().ok_or(TrevrpcResult::InvalidArgument)?;
                self.decide(id, Err(refusal))
            }
            Call::Http(request) => {
                let end = match end {
                    Ok((last, trailers)) if trailers.is_empty() => Ok(last),
                    Ok(_) => return Err(TrevrpcResult::InvalidArgument),
                    Err(status) => Err(status),
                };
                self.release(id, || request.end(end))
            }
            Call::Incoming(call) => {
                let end = call.end(end)?;
                self.release(id, || call.call.end(end))
            }
            Call::Unary(_) | Call::Streaming(_) => Err(TrevrpcResult::InvalidArgument),
        }
    }

    /// Releases a call if `end` ends it.
    fn release(&self, id: u64, end: impl FnOnce() -> bool) -> Result<(), TrevrpcResult> {
        let ended = {
            // Held until the call is released, so that no event of it is taken in between.
            let mut handles = lock(&self.shared.handles);
            // Otherwise the runtime or another thread was first.
            if handles.calls.contains_key(&id) && end() {
                handles.calls.remove(&id)
            } else {
                None
            }
        };
        ended.map(drop).ok_or(TrevrpcResult::Ended)
    }
}

/// How a server hears that it is to stop.
struct Stopping {
    requested: oneshot::Receiver<()>,
    /// Says why calls end then.
    cancels: Arc<AtomicBool>,
    /// Ends the HTTP requests.
    watched: watch::Receiver<bool>,
}

/// Listens, and serves until told to stop.
async fn run(options: ServeOptions, stop: Stopping, ports: Arc<OnceLock<Ports>>, mut end: End) {
    let served = async {
        let Settings {
            options: mut settings,
            http_requests,
            presented,
            clients,
            listen: at,
        } = options.settings?;
        let turns = Turns::new(if options.queues.is_empty() {
            vec![Arc::clone(&end.shared)]
        } else {
            options.queues
        });
        if http_requests {
            let origin = Origin {
                user_data: options.user_data,
                stopping: Arc::clone(&stop.cancels),
                stop: stop.watched,
            };
            let fallback = fallback(Arc::clone(&turns), origin);
            settings = settings.with_http_fallback(Some(fallback));
        }
        let mut server = Server::new();
        server.set_options(settings);
        if options.authorize {
            authorize_calls(&mut server, options.user_data, &turns, &stop.cancels);
        }
        let mut reported = {
            let (events, id) = (Arc::clone(&end.shared.events), end.id);
            report_calls(&mut server, options.reported, move |report| {
                events.push(Item::Report {
                    server: id,
                    user_data: options.user_data,
                    report: Box::new(report),
                });
            })
        };
        register(&mut server, options.routes, &turns, &stop.cancels)?;
        let [quic, tcp] = presented.configs(&clients);
        let listening = listen(server, quic, tcp, at, stop.requested).await?;
        let _ = ports.set(Ports {
            udp: listening.udp_port,
            tcp: listening.tcp_port,
        });
        end.push(TrevrpcEventKind::ServerListening);
        let end = listening.serve().await;
        // Nothing is heard of a call after the server's end.
        reported.ended().await;
        end.map_err(trevrpc::Error::into_status)
    };
    let served: Result<(), Status> = served.await;
    end.status = served.err();
}

/// Has the application authorize the calls of `server`.
pub fn authorize_calls(
    server: &mut Server,
    user_data: u64,
    turns: &Arc<Turns>,
    stopping: &Arc<AtomicBool>,
) {
    let turns = Arc::clone(turns);
    authorize(server, Arc::clone(stopping), move |request| {
        ask(&turns, user_data, request)
    });
}

pub fn register(
    server: &mut Server,
    routes: Vec<Route>,
    turns: &Arc<Turns>,
    stopping: &Arc<AtomicBool>,
) -> Result<(), Status> {
    for route in routes {
        let options = route.method.route_options(route.priority)?;
        let (path, kind) = (route.method.path().to_owned(), route.method.kind());
        let before = server.route_count();
        let twice = format!("two routes for {path}");
        let (turns, stopping) = (Arc::clone(turns), Arc::clone(stopping));
        trevrpc_binding::route(server, path, kind, options, move |incoming| {
            dispatch(&turns, &route, &stopping, incoming)
        });
        if server.route_count() == before {
            return Err(Status::invalid_argument(twice));
        }
    }
    Ok(())
}

/// Hands a call to the queue that authorized it, which has what the application found, or else to the
/// one with the least to do that is still there.
fn dispatch(
    turns: &Turns,
    route: &Route,
    stopping: &Arc<AtomicBool>,
    incoming: Incoming,
) -> Dispatched<Reports> {
    let received = match authorized::<Question>(&incoming.context) {
        Some(question) => match question.asked().place() {
            Some((id, queue)) => queue.receive(route, stopping, incoming, Some((id, question))),
            None => ControlFlow::Continue(incoming),
        },
        None => turns.take(incoming, |incoming, queue| {
            queue.receive(route, stopping, incoming, None)
        }),
    };
    let context = match received {
        ControlFlow::Break(dispatched) => return dispatched,
        ControlFlow::Continue(incoming) => incoming.context,
    };
    let call = ServerCall::new(context, Reports::nobodys(), Limit::ONE);
    call.end(Err(gone()));
    Dispatched::new(call, Arc::clone(stopping))
}

/// How calls end that nobody answers any more.
pub fn gone() -> Status {
    Status::unavailable("the server is gone")
}

/// How calls end that were not answered before.
pub fn why(cancelled: Cancelled) -> Status {
    match cancelled {
        Cancelled::Client => Status::cancelled("the client cancelled the call"),
        Cancelled::Deadline => Status::deadline_exceeded("the deadline passed"),
        Cancelled::ConnectionLost => Status::unavailable("the connection was lost"),
        Cancelled::Shutdown => Status::unavailable("the server stops"),
        Cancelled::Refused(status) => status,
    }
}

impl Shared {
    /// How much the application has to do here. First the events that it has not taken: while there
    /// are any, its thread is busy with something else, or about to take them. Then the calls that it
    /// has not answered, of which some only wait. A queue that is gone comes last.
    fn load(&self) -> (usize, usize) {
        let calls = {
            let handles = lock(&self.handles);
            if handles.closed {
                return (usize::MAX, usize::MAX);
            }
            handles.calls.len()
        };
        (self.events.waiting(), calls)
    }

    /// Queues a call for the application, or returns it when the queue is gone. `authorized` is the
    /// handle of one that the application authorized, which it keeps, and what it was asked.
    fn receive(
        self: &Arc<Self>,
        route: &Route,
        stopping: &Arc<AtomicBool>,
        incoming: Incoming,
        authorized: Option<(u64, Arc<Authorization<Question>>)>,
    ) -> ControlFlow<Dispatched<Reports>, Incoming> {
        let method = &route.method;
        let limit = if method.delivery().responses == Delivery::Reliable {
            Limit::MANY
        } else {
            Limit::ONE
        };
        let (call, requests) = {
            let mut handles = lock(&self.handles);
            if handles.closed {
                return ControlFlow::Continue(incoming);
            }
            let (id, question) = match authorized {
                Some((id, question)) => (id, Some(question)),
                None => (handles.next(), None),
            };
            let Incoming {
                context,
                body,
                requests,
            } = incoming;
            let ahead = requests
                .as_ref()
                .map(|requests| Requests::new(Arc::clone(&self.events), requests));
            let reports = Reports::new(self, id, route.user_data, ahead);
            let call = ServerCall::new(context, reports, limit);
            let answering = Answering {
                call: Arc::clone(&call),
                method: Arc::clone(method),
                question,
                unannounced: Mutex::new(Some(body.unwrap_or_default())),
            };
            let answering = Arc::new(answering);
            handles
                .calls
                .insert(id, Call::Incoming(Arc::clone(&answering)));
            (answering, requests)
        };
        let id = call.reports().id;
        self.events.push(Item::Incoming(id));
        let dispatched = Dispatched::new(Arc::clone(&call.call), Arc::clone(stopping));
        let Some(messages) = requests else {
            return ControlFlow::Break(dispatched);
        };
        // After the call was queued.
        call.reports().resume();
        let task = tokio::spawn(async move {
            if let Some(requests) = &call.reports().requests {
                requests.read_call(messages).await;
            }
        });
        ControlFlow::Break(dispatched.with_requests(task.abort_handle()))
    }

    /// A call or an HTTP request that the application is told of now, unless it ended before.
    pub fn announce(&self, id: u64) -> Option<Announced> {
        // Held until it is decided who releases the call: this, or the call's end.
        let mut handles = lock(&self.handles);
        let (over, announced) = match handles.calls.get(&id)? {
            Call::Incoming(call) => {
                // Asked once, as the runtime ends calls without this lock.
                let over = call.is_closed();
                if over && call.question.is_some() {
                    // Its end is on the way, which the application waits for.
                    return None;
                }
                let body = call.announce();
                (
                    over,
                    body.map(|body| Announced::Call(Arc::clone(call), body)),
                )
            }
            Call::Http(request) => (
                request.is_over(),
                request
                    .announce()
                    .map(|head| Announced::Http(request.reports().user_data, head)),
            ),
            Call::Unary(_) | Call::Streaming(_) | Call::Asking(_) => return None,
        };
        if over {
            // Nobody heard of it, so nobody needs to hear that it ended.
            handles.calls.remove(&id);
            return None;
        }
        announced
    }

    /// Releases a call that ended before the application was told of it, with all it has, and returns
    /// whether it was one. Its place in the queue stays, which is only its number: a queue that nobody
    /// polls for a while must not keep what clients sent and gave up, which no limit counts.
    ///
    /// The application waits for one that it authorized, and has to hear that it ended. So that is no
    /// more than the question again, whose end is told.
    fn release_unannounced(&self, id: u64) -> bool {
        let released = {
            let mut handles = lock(&self.handles);
            let unannounced = match handles.calls.get(&id) {
                Some(Call::Incoming(call)) => lock(&call.unannounced).is_some(),
                Some(Call::Http(request)) => request.is_unannounced(),
                // Released by `announce`.
                None => return true,
                Some(Call::Unary(_) | Call::Streaming(_) | Call::Asking(_)) => false,
            };
            if !unannounced {
                return false;
            }
            let released = handles.calls.remove(&id);
            if let Some(Call::Incoming(call)) = &released
                && let Some(question) = &call.question
            {
                handles.calls.insert(id, Call::Asking(Arc::clone(question)));
            }
            released
        };
        !matches!(released, Some(Call::Incoming(call)) if call.question.is_some())
    }
}

/// What the application is told of.
pub enum Announced {
    /// A call, with its request message if it has only one.
    Call(Arc<Answering>, Bytes),
    /// An HTTP request, with the `user_data` of its server.
    Http(u64, Box<HttpHead>),
}

/// Queues what becomes of a call to a server, or of an HTTP request.
pub struct Reports {
    /// The queue, which has the call.
    shared: Weak<Shared>,
    events: Arc<EventQueue>,
    id: u64,
    pub user_data: u64,
    /// The request messages, of a method that streams them, or the parts of an HTTP request's body.
    pub requests: Option<Requests<Arc<EventQueue>>>,
    /// Whether the call says by itself when there are requests or they ended: an event of that is
    /// waited for or queued, or the end was reported. Otherwise the application has it, and `receive`
    /// starts over.
    waiting: AtomicBool,
}

impl Reports {
    pub fn new(
        shared: &Arc<Shared>,
        id: u64,
        user_data: u64,
        requests: Option<Requests<Arc<EventQueue>>>,
    ) -> Self {
        Self {
            shared: Arc::downgrade(shared),
            events: Arc::clone(&shared.events),
            id,
            user_data,
            requests,
            waiting: AtomicBool::new(false),
        }
    }

    /// Those of a call that no queue has.
    pub fn nobodys() -> Self {
        Self {
            shared: Weak::new(),
            events: Arc::default(),
            id: 0,
            user_data: 0,
            requests: None,
            waiting: AtomicBool::new(false),
        }
    }

    /// What `waiter` waited for, unless that is over.
    pub fn event(&self, waiter: Waiter) -> Option<Event> {
        let event = |kind| Event::new(kind, waiter.call, self.user_data);
        if matches!(waiter.event, Wait::Send) {
            return Some(event(TrevrpcEventKind::SendReady));
        }
        let requests = self.requests.as_ref()?;
        match requests.ready() {
            Ready::Messages => {
                self.waiting.store(false, Ordering::SeqCst);
                Some(event(TrevrpcEventKind::Readable))
            }
            Ready::End(status) => Some(Event {
                status: Some(status),
                ..event(TrevrpcEventKind::RequestsEnded)
            }),
            Ready::Nothing => {
                // The application took them before it was told.
                self.wait(requests, waiter);
                None
            }
        }
    }

    fn wait(&self, requests: &Requests<Arc<EventQueue>>, waiter: Waiter) {
        if let Some(waiter) = requests.wait(waiter) {
            self.events.push(Item::Call(waiter));
        }
    }

    /// Has the call say again when there are requests or they ended, unless it does.
    pub fn resume(&self) {
        let Some(requests) = &self.requests else {
            return;
        };
        if !self.waiting.swap(true, Ordering::SeqCst) {
            let (call, event) = (self.id, Wait::Response);
            self.wait(requests, Waiter { call, event });
        }
    }

    /// The request messages that arrived.
    pub fn receive(&self) -> Result<VecDeque<Message>, TrevrpcResult> {
        let requests = self.requests.as_ref();
        let requests = requests.ok_or(TrevrpcResult::InvalidArgument)?;
        let messages = match requests.take() {
            Taken::Messages(messages) => messages,
            // The end comes as an event.
            Taken::Nothing | Taken::End(_) => VecDeque::new(),
        };
        self.resume();
        Ok(messages)
    }

    /// Whether the application waits for the next request message, on which the call's idle timeout
    /// depends.
    pub fn set_awaited(&self, awaited: bool) -> Result<(), TrevrpcResult> {
        let requests = self.requests.as_ref();
        let requests = requests.ok_or(TrevrpcResult::InvalidArgument)?;
        if awaited {
            requests.awaits();
        } else {
            requests.gives_up();
        }
        Ok(())
    }
}

impl Handler for Reports {
    fn room(&self) {
        let (call, event) = (self.id, Wait::Send);
        self.events.push(Item::Call(Waiter { call, event }));
    }

    fn gone(&self, cancelled: Option<Cancelled>, _waiting: bool) {
        // One that the application answered ended for it then.
        let Some(cancelled) = cancelled else {
            return;
        };
        let shared = self.shared.upgrade();
        if shared.is_none_or(|shared| shared.release_unannounced(self.id)) {
            return;
        }
        let (call, status) = (self.id, why(cancelled));
        self.events.push(Item::Cancelled { call, status });
    }
}

/// A call to a server, which the application answers.
pub struct Answering {
    call: Arc<ServerCall<Reports>>,
    method: Arc<Method>,
    /// What the application was asked before, of a call that it authorized.
    question: Option<Arc<Authorization<Question>>>,
    /// The request message, or an empty one if the call has none or streams them, until the
    /// application is told of the call.
    unannounced: Mutex<Option<Bytes>>,
}

impl Answering {
    pub fn context(&self) -> &RequestContext {
        self.call.context()
    }

    pub fn reports(&self) -> &Reports {
        self.call.handler()
    }

    pub fn is_closed(&self) -> bool {
        self.call.is_closed()
    }

    fn announce(&self) -> Option<Bytes> {
        lock(&self.unannounced).take()
    }

    /// Whether the end of the call has its only response message.
    pub fn has_one_response(&self) -> bool {
        matches!(
            self.method.kind(),
            RpcKind::Unary | RpcKind::ClientStreaming
        )
    }

    /// Ends the call as its queue goes.
    pub fn abandon(&self) {
        self.call.end(Err(gone()));
    }

    /// What the call ends with, whose trailers are set.
    fn end(
        &self,
        end: Result<(Vec<u8>, Metadata), Status>,
    ) -> Result<Result<Option<Vec<u8>>, Status>, TrevrpcResult> {
        let (body, trailers) = match end {
            Ok(end) => end,
            Err(status) => return Ok(Err(status)),
        };
        if !self.has_one_response() && !body.is_empty() {
            return Err(TrevrpcResult::InvalidArgument);
        }
        for (key, value) in trailers {
            self.context()
                .set_response_metadata(&key, value)
                .map_err(|_| TrevrpcResult::InvalidArgument)?;
        }
        Ok(Ok(self.has_one_response().then_some(body)))
    }

    pub fn respond(&self, body: &[u8], options: MessageOptions) -> TrevrpcResult {
        if self.has_one_response() {
            return TrevrpcResult::Finished;
        }
        let options = (options != MessageOptions::new()).then_some(options);
        match self.call.try_respond(body, options) {
            Responded::Taken => TrevrpcResult::Ok,
            Responded::Wait => TrevrpcResult::WouldBlock,
            Responded::Closed => TrevrpcResult::Ended,
        }
    }

    /// Sends the response headers.
    pub fn send_headers(&self, headers: Metadata) -> Result<(), TrevrpcResult> {
        if self.is_closed() {
            return Err(TrevrpcResult::Ended);
        }
        if self.call.has_started() {
            return Err(TrevrpcResult::Finished);
        }
        for (key, value) in headers {
            self.context()
                .set_response_header(&key, value)
                .map_err(|_| TrevrpcResult::InvalidArgument)?;
        }
        self.call.start();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use trevrpc::wire::RpcRequest;

    use super::*;
    use crate::runtime::Runtime;

    /// A queue, and a call to a server that arrived in it.
    fn received(runtime: &Runtime) -> (Queue, Dispatched<Reports>) {
        let queue = Queue::new(Arc::clone(&runtime.threads));
        let dispatched = arrive(&queue.shared);
        (queue, dispatched)
    }

    /// Has a call to a server arrive in a queue.
    fn arrive(shared: &Arc<Shared>) -> Dispatched<Reports> {
        let path = "/test.v1.Test/Unary".to_owned();
        let route = Route {
            method: Arc::new(Method::new(
                path,
                RpcKind::Unary,
                String::new(),
                String::new(),
            )),
            priority: None,
            user_data: 9,
        };
        let incoming = Incoming {
            context: RequestContext::new(&RpcRequest::default(), None),
            body: Some(Bytes::from_static(b"request")),
            requests: None,
        };
        let ControlFlow::Break(dispatched) =
            shared.receive(&route, &Arc::default(), incoming, None)
        else {
            panic!("the queue should take the call");
        };
        dispatched
    }

    /// Some queues, and what gives them their turns.
    fn taking_turns(runtime: &Runtime, queues: usize) -> (Vec<Queue>, Arc<Turns>) {
        let new = || Queue::new(Arc::clone(&runtime.threads));
        let queues = std::iter::repeat_with(new).take(queues).collect::<Vec<_>>();
        let shared = queues.iter().map(|queue| Arc::clone(&queue.shared));
        let turns = Turns::new(shared.collect());
        (queues, turns)
    }

    /// The queues that take the next calls, by their index, if none of these does anything.
    fn takers(queues: &[Queue], turns: &Turns, calls: usize) -> Vec<Option<usize>> {
        let mut taker = || {
            let next = turns.next().next()?;
            let same = |queue: &Queue| Arc::ptr_eq(&queue.shared, next);
            queues.iter().position(same)
        };
        std::iter::repeat_with(&mut taker).take(calls).collect()
    }

    #[test]
    fn queues_with_as_much_to_do_take_turns() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queues, turns) = taking_turns(&runtime, 3);
        let expected = [0, 1, 2, 0, 1, 2].map(Some);
        assert_eq!(takers(&queues, &turns, 6), expected);
    }

    #[test]
    fn a_queue_whose_thread_is_busy_gets_no_more_calls_while_others_are_free() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queues, turns) = taking_turns(&runtime, 2);
        // Its thread took the call, and computes.
        let first = arrive(&queues[0].shared);
        let handle = queues[0].poll(1, Duration::ZERO).pop().expect("the call");
        assert_eq!(takers(&queues, &turns, 4), [Some(1); 4]);
        // The other one has more calls, but took them all. A call that nobody took counts for more.
        let waiting = [(); 3].map(|()| arrive(&queues[1].shared));
        assert_eq!(queues[1].poll(8, Duration::ZERO).len(), 3);
        let second = arrive(&queues[0].shared);
        assert_eq!(takers(&queues, &turns, 4), [Some(1); 4]);
        // Once it took that and answered both, it has the least to do.
        let other = queues[0].poll(1, Duration::ZERO).pop().expect("the call");
        for event in [handle, other] {
            let response = Ok((Vec::new(), Metadata::new()));
            assert_eq!(queues[0].answer(event.handle, response), Ok(()));
        }
        assert_eq!(takers(&queues, &turns, 4), [Some(0); 4]);
        drop((first, second, waiting));
    }

    #[test]
    fn a_queue_that_is_gone_comes_last() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (mut queues, turns) = taking_turns(&runtime, 3);
        drop(queues.remove(0));
        let mut calls = Vec::new();
        for index in [0, 1, 0, 1] {
            calls.push(arrive(&queues[index].shared));
        }
        for taker in takers(&queues, &turns, 6) {
            assert!(taker.is_some(), "a queue that is there should be next");
        }
        drop(calls);
    }

    /// The kinds and messages of the events that are there.
    fn events(queue: &Queue) -> Vec<(TrevrpcEventKind, Bytes)> {
        let events = queue.poll(8, Duration::ZERO);
        events
            .into_iter()
            .map(|event| (event.kind, event.body))
            .collect()
    }

    #[test]
    fn a_call_that_ended_before_it_was_announced_keeps_nothing() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        let answering = match lock(&queue.shared.handles).calls.values().next() {
            Some(Call::Incoming(call)) => Arc::downgrade(call),
            _ => panic!("the queue should have the call"),
        };
        drop(dispatched);
        // Without a poll.
        assert!(lock(&queue.shared.handles).calls.is_empty());
        assert!(answering.upgrade().is_none(), "nothing keeps its request");
        assert_eq!(events(&queue), [], "nobody hears of it");
    }

    #[test]
    fn a_call_that_ends_after_it_was_announced_says_so() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        let request = Bytes::from_static(b"request");
        assert_eq!(events(&queue), [(TrevrpcEventKind::CallReceived, request)]);
        drop(dispatched);
        assert_eq!(
            events(&queue),
            [(TrevrpcEventKind::CallEnded, Bytes::new())]
        );
        assert!(lock(&queue.shared.handles).calls.is_empty());
    }

    #[test]
    fn a_call_that_ended_before_its_answer_still_says_how() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        let event = queue.poll(1, Duration::ZERO).pop().expect("the call");
        drop(dispatched);
        let answer = || queue.answer(event.handle, Ok((Vec::new(), Metadata::new())));
        assert_eq!(answer(), Err(TrevrpcResult::Ended));
        assert_eq!(
            events(&queue),
            [(TrevrpcEventKind::CallEnded, Bytes::new())]
        );
        assert!(lock(&queue.shared.handles).calls.is_empty());
        assert_eq!(answer(), Err(TrevrpcResult::Ended));
        assert_eq!(events(&queue), [], "it is said once");
    }

    #[test]
    fn nothing_is_heard_of_a_call_after_its_answer() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        let event = queue.poll(1, Duration::ZERO).pop().expect("the call");
        let answer = queue.answer(event.handle, Ok((Vec::new(), Metadata::new())));
        assert_eq!(answer, Ok(()));
        drop(dispatched);
        assert!(lock(&queue.shared.handles).calls.is_empty());
        assert_eq!(events(&queue), []);
    }
}

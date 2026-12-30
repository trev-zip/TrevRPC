//! Servers, and the calls that queues have of them.

use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use bytes::Bytes;
use quinn::rustls::ServerConfig;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use trevrpc::server::{DevelopmentCertificate, RequestContext, Server, ServerOptions};
use trevrpc::{Delivery, MessageOptions, Metadata, Priority, RpcKind, Status};
use trevrpc_binding::{
    Cancelled, Dispatched, Event as Wait, Handler, Identity, Incoming, Limit, Listen, Message,
    Method, Ready, Requests, Responded, ServerCall, Stop, Taken, listen, lock,
};

use crate::events::{EventQueue, Item, Waiter};
use crate::queue::{Call, End, Event, Queue, Shared};
use crate::{TrevrpcEventKind, TrevrpcResult};

/// What a server presents.
pub enum Presented {
    Identity(Arc<Identity>),
    Development(DevelopmentCertificate),
}

impl Presented {
    fn config(&self) -> ServerConfig {
        match self {
            Self::Identity(identity) => identity.server_config(),
            Self::Development(certificate) => certificate.server_config(),
        }
    }
}

/// A method that a server takes calls of.
pub struct Route {
    pub method: Arc<Method>,
    pub priority: Option<Priority>,
    pub user_data: u64,
}

/// What a server is, besides its routes.
pub struct Settings {
    pub options: ServerOptions,
    pub presented: Presented,
    pub listen: Listen,
}

/// How to serve.
pub struct ServeOptions {
    /// Or what is wrong with them.
    pub settings: Result<Settings, Status>,
    pub routes: Vec<Route>,
    /// The queues that take the calls, in turns, besides none for the server's own.
    pub queues: Vec<Arc<Shared>>,
    pub user_data: u64,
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
        let identity = match &options.settings {
            Ok(Settings {
                presented: Presented::Identity(identity),
                ..
            }) => Some(Arc::clone(identity)),
            _ => None,
        };
        let running = run(
            options,
            stop.stopping(),
            stop.requested(),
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

    pub fn set_certificate(
        &self,
        server: u64,
        chain: &[u8],
        key: &[u8],
    ) -> Result<(), TrevrpcResult> {
        let identity = self.with_server(server, |server| {
            let identity = server.identity.as_ref();
            identity.cloned().ok_or(TrevrpcResult::InvalidArgument)
        })?;
        identity
            .replace(chain, key)
            .map_err(|_| TrevrpcResult::InvalidArgument)
    }

    /// Runs `body` with a call to a server, which may have ended.
    pub fn incoming<T>(
        &self,
        call: u64,
        body: impl FnOnce(&Answering) -> Result<T, TrevrpcResult>,
    ) -> Result<T, TrevrpcResult> {
        match self.call(call)? {
            Call::Incoming(call) => body(&call),
            Call::Unary(_) | Call::Streaming(_) => Err(TrevrpcResult::InvalidArgument),
        }
    }

    /// Ends a call to a server, of which nothing more is heard, unless it ended before: then its last
    /// event says how. `end` is what it ends with, and the metadata that follows a success.
    pub fn answer(
        &self,
        id: u64,
        end: Result<(Vec<u8>, Metadata), Status>,
    ) -> Result<(), TrevrpcResult> {
        let end = self.incoming(id, |call| {
            let (body, trailers) = match end {
                Ok(end) => end,
                Err(status) => return Ok(Err(status)),
            };
            if !call.has_one_response() && !body.is_empty() {
                return Err(TrevrpcResult::InvalidArgument);
            }
            for (key, value) in trailers {
                call.context()
                    .set_response_metadata(&key, value)
                    .map_err(|_| TrevrpcResult::InvalidArgument)?;
            }
            Ok(Ok(call.has_one_response().then_some(body)))
        })?;
        let ended = {
            // Held until the call is released, so that no event of it is taken in between.
            let mut handles = lock(&self.shared.handles);
            match handles.calls.get(&id) {
                Some(Call::Incoming(call)) if call.call.end(end) => handles.calls.remove(&id),
                // The runtime or another thread was first.
                _ => None,
            }
        };
        ended.map(drop).ok_or(TrevrpcResult::Ended)
    }
}

/// Listens, and serves until told to stop.
async fn run(
    options: ServeOptions,
    stopping: Arc<AtomicBool>,
    stop: oneshot::Receiver<()>,
    ports: Arc<OnceLock<Ports>>,
    mut end: End,
) {
    let served = async {
        let Settings {
            options: settings,
            presented,
            listen: at,
        } = options.settings?;
        let mut server = Server::new();
        server.set_options(settings);
        let queues: Arc<[_]> = if options.queues.is_empty() {
            [Arc::clone(&end.shared)].into()
        } else {
            options.queues.into()
        };
        register(&mut server, options.routes, &queues, &stopping)?;
        let (quic, tcp) = (presented.config(), presented.config());
        let listening = listen(server, quic, tcp, at, stop).await?;
        let _ = ports.set(Ports {
            udp: listening.udp_port,
            tcp: listening.tcp_port,
        });
        end.push(TrevrpcEventKind::ServerListening);
        listening.serve().await.map_err(trevrpc::Error::into_status)
    };
    let served: Result<(), Status> = served.await;
    end.status = served.err();
}

fn register(
    server: &mut Server,
    routes: Vec<Route>,
    queues: &Arc<[Arc<Shared>]>,
    stopping: &Arc<AtomicBool>,
) -> Result<(), Status> {
    let turn = Arc::new(AtomicUsize::new(0));
    for route in routes {
        let options = route.method.route_options(route.priority)?;
        let (path, kind) = (route.method.path().to_owned(), route.method.kind());
        let before = server.route_count();
        let twice = format!("two routes for {path}");
        let (queues, stopping, turn) =
            (Arc::clone(queues), Arc::clone(stopping), Arc::clone(&turn));
        trevrpc_binding::route(server, path, kind, options, move |incoming| {
            dispatch(&queues, &turn, &route, &stopping, incoming)
        });
        if server.route_count() == before {
            return Err(Status::invalid_argument(twice));
        }
    }
    Ok(())
}

/// Hands a call to the next queue that is still there.
fn dispatch(
    queues: &[Arc<Shared>],
    turn: &AtomicUsize,
    route: &Route,
    stopping: &Arc<AtomicBool>,
    incoming: Incoming,
) -> Dispatched<Reports> {
    let turn = turn.fetch_add(1, Ordering::Relaxed);
    let first = turn.checked_rem(queues.len()).unwrap_or_default();
    let (before, after) = queues.split_at(first);
    let context = match after
        .iter()
        .chain(before)
        .try_fold(incoming, |incoming, queue| {
            queue.receive(route, stopping, incoming)
        }) {
        ControlFlow::Break(dispatched) => return dispatched,
        ControlFlow::Continue(incoming) => incoming.context,
    };
    let reports = Reports {
        shared: Weak::new(),
        events: Arc::default(),
        id: 0,
        requests: None,
    };
    let call = ServerCall::new(context, reports, Limit::ONE);
    call.end(Err(gone()));
    Dispatched::new(call, Arc::clone(stopping))
}

/// How calls end that nobody answers any more.
fn gone() -> Status {
    Status::unavailable("the server is gone")
}

impl Shared {
    /// Queues a call for the application, or returns it when the queue is gone.
    fn receive(
        self: &Arc<Self>,
        route: &Route,
        stopping: &Arc<AtomicBool>,
        incoming: Incoming,
    ) -> ControlFlow<Dispatched<Reports>, Incoming> {
        let method = &route.method;
        let limit = if method.delivery().responses == Delivery::Reliable {
            Limit::MANY
        } else {
            Limit::ONE
        };
        let events = Arc::clone(&self.events);
        let (call, requests) = {
            let mut handles = lock(&self.handles);
            if handles.closed {
                return ControlFlow::Continue(incoming);
            }
            let id = handles.next();
            let Incoming {
                context,
                body,
                requests,
            } = incoming;
            let reports = Reports {
                shared: Arc::downgrade(self),
                events,
                id,
                requests: requests
                    .is_some()
                    .then(|| Requests::new(Arc::clone(&self.events))),
            };
            let call = ServerCall::new(context, reports, limit);
            let answering = Answering {
                call: Arc::clone(&call),
                method: Arc::clone(method),
                user_data: route.user_data,
                unannounced: Mutex::new(Some(body.unwrap_or_default())),
                waiting: AtomicBool::new(false),
            };
            let answering = Arc::new(answering);
            handles
                .calls
                .insert(id, Call::Incoming(Arc::clone(&answering)));
            (answering, requests)
        };
        let id = call.call.handler().id;
        self.events.push(Item::Incoming(id));
        let dispatched = Dispatched::new(Arc::clone(&call.call), Arc::clone(stopping));
        let Some(messages) = requests else {
            return ControlFlow::Break(dispatched);
        };
        // After the call was queued.
        call.resume();
        let task = tokio::spawn(async move {
            if let Some(requests) = &call.call.handler().requests {
                requests.read(messages).await;
            }
        });
        ControlFlow::Break(dispatched.with_requests(task.abort_handle()))
    }

    /// A call that the application is told of now, and its request message if it has only one, unless
    /// it ended before.
    pub fn announce(&self, id: u64) -> Option<(Arc<Answering>, Bytes)> {
        // Held until it is decided who releases the call: this, or the call's end.
        let mut handles = lock(&self.handles);
        let Some(Call::Incoming(call)) = handles.calls.get(&id).cloned() else {
            return None;
        };
        if call.is_closed() {
            // Nobody heard of it, so nobody needs to hear that it ended.
            handles.calls.remove(&id);
            return None;
        }
        let body = lock(&call.unannounced).take()?;
        Some((call, body))
    }

    /// Releases a call that ended before the application was told of it, with all it has, and returns
    /// whether it was one. Its place in the queue stays, which is only its number: a queue that nobody
    /// polls for a while must not keep what clients sent and gave up, which no limit counts.
    fn release_unannounced(&self, id: u64) -> bool {
        let released = {
            let mut handles = lock(&self.handles);
            match handles.calls.get(&id) {
                Some(Call::Incoming(call)) if lock(&call.unannounced).is_some() => {
                    handles.calls.remove(&id)
                }
                // Released by `announce`.
                None => return true,
                _ => None,
            }
        };
        released.is_some()
    }
}

/// Queues what becomes of a call to a server.
pub struct Reports {
    /// The queue, which has the call.
    shared: Weak<Shared>,
    events: Arc<EventQueue>,
    id: u64,
    /// The request messages, of a method that streams them.
    requests: Option<Requests<Arc<EventQueue>>>,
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
        let status = match cancelled {
            Cancelled::Client => Status::cancelled("the client cancelled the call"),
            Cancelled::Deadline => Status::deadline_exceeded("the deadline passed"),
            Cancelled::ConnectionLost => Status::unavailable("the connection was lost"),
            Cancelled::Shutdown => Status::unavailable("the server stops"),
            Cancelled::Refused(status) => status,
        };
        let call = self.id;
        self.events.push(Item::Cancelled { call, status });
    }
}

/// A call to a server, which the application answers.
pub struct Answering {
    call: Arc<ServerCall<Reports>>,
    method: Arc<Method>,
    pub user_data: u64,
    /// The request message, or an empty one if the call has none or streams them, until the
    /// application is told of the call.
    unannounced: Mutex<Option<Bytes>>,
    /// Whether the call says by itself when there are requests or they ended: an event of that is
    /// waited for or queued, or the end was reported. Otherwise the application has it, and `receive`
    /// starts over.
    waiting: AtomicBool,
}

impl Answering {
    pub fn context(&self) -> &RequestContext {
        self.call.context()
    }

    pub fn is_closed(&self) -> bool {
        self.call.is_closed()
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

    /// What `waiter` waited for, unless that is over.
    pub fn event(&self, waiter: Waiter) -> Option<Event> {
        let event = |kind| Event::new(kind, waiter.call, self.user_data);
        if matches!(waiter.event, Wait::Send) {
            return Some(event(TrevrpcEventKind::SendReady));
        }
        let requests = self.call.handler().requests.as_ref()?;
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
            self.call.handler().events.push(Item::Call(waiter));
        }
    }

    /// Has the call say again when there are requests or they ended, unless it does.
    fn resume(&self) {
        let Some(requests) = &self.call.handler().requests else {
            return;
        };
        if !self.waiting.swap(true, Ordering::SeqCst) {
            let (call, event) = (self.call.handler().id, Wait::Response);
            self.wait(requests, Waiter { call, event });
        }
    }

    /// The request messages that arrived.
    pub fn receive(&self) -> Result<VecDeque<Message>, TrevrpcResult> {
        let requests = self.call.handler().requests.as_ref();
        let requests = requests.ok_or(TrevrpcResult::InvalidArgument)?;
        let messages = match requests.take() {
            Taken::Messages(messages) => messages,
            // The end comes as an event.
            Taken::Nothing | Taken::End(_) => VecDeque::new(),
        };
        self.resume();
        Ok(messages)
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
            queue.shared.receive(&route, &Arc::default(), incoming)
        else {
            panic!("the queue should take the call");
        };
        (queue, dispatched)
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

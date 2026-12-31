//! Calls that the application authorizes, before the server looks up their method.
//!
//! A call has its handle from then on. The application accepts it, after which its queue gets the call
//! itself or hears that it ended, or ends it with a status.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use trevrpc::server::{AuthorizationRequest, RequestContext};
use trevrpc::{ClientCertificates, Metadata, Priority, RpcKind, Status, TransportKind};
use trevrpc_binding::{Asked, Authorization, Cancelled, lock};

use crate::TrevrpcResult;
use crate::events::Item;
use crate::queue::{Call, Queue, Shared};
use crate::serving::{Turns, gone, why};

/// Who called, and how.
#[derive(Clone)]
pub struct Caller {
    pub kind: RpcKind,
    pub transport: Option<TransportKind>,
    pub address: Option<std::net::SocketAddr>,
    pub early_data: bool,
    pub priority: Option<Priority>,
    pub time_left: Option<Duration>,
    pub certificates: ClientCertificates,
}

impl Caller {
    fn of(context: &RequestContext) -> Self {
        Self {
            kind: context.kind(),
            transport: context.transport(),
            address: context.remote_addr(),
            early_data: context.early_data(),
            priority: context.request_priority(),
            time_left: context.time_remaining(),
            certificates: context.client_certificates().clone(),
        }
    }
}

/// What the application is asked with.
pub struct Question {
    /// The queue, which has the call.
    shared: Weak<Shared>,
    id: u64,
    /// The server's.
    pub user_data: u64,
    /// Without the time that is left.
    caller: Caller,
    deadline: Option<Instant>,
    /// The path of the method and the metadata, until the application is told of the call.
    unannounced: Mutex<Option<(String, Metadata)>>,
    /// Changed while the queue's handles are locked.
    accepted: AtomicBool,
}

impl Question {
    fn caller(&self) -> Caller {
        let left = |deadline: Instant| deadline.saturating_duration_since(Instant::now());
        Caller {
            time_left: self.deadline.map(left),
            ..self.caller.clone()
        }
    }

    /// The handle of the call, and the queue that it goes on in.
    pub fn place(&self) -> Option<(u64, Arc<Shared>)> {
        Some((self.id, self.shared.upgrade()?))
    }
}

impl Asked for Question {
    fn gone(&self, cancelled: Option<Cancelled>) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        {
            // Held until it is decided who releases the call, as in `announce_question`.
            let mut handles = lock(&shared.handles);
            if lock(&self.unannounced).is_some() {
                // Nobody heard of it, so nobody needs to hear that it ended. Its place in the queue
                // stays, which is only its number.
                handles.calls.remove(&self.id);
                return;
            }
        }
        let status = cancelled.map_or_else(
            || Status::cancelled("the call ended without a handler"),
            why,
        );
        let call = self.id;
        shared.events.push(Item::Cancelled { call, status });
    }
}

/// Has the application authorize a call, in the queue with the least to do that is still there.
pub fn ask(
    turns: &Turns,
    user_data: u64,
    request: &AuthorizationRequest<'_>,
) -> Result<Arc<Authorization<Question>>, Status> {
    turns
        .next()
        .find_map(|queue| queue.ask(user_data, request))
        .ok_or_else(gone)
}

impl Shared {
    /// Queues a call to authorize, unless the queue is gone.
    fn ask(
        self: &Arc<Self>,
        user_data: u64,
        request: &AuthorizationRequest<'_>,
    ) -> Option<Arc<Authorization<Question>>> {
        let rpc = request.request;
        let (id, authorization) = {
            let mut handles = lock(&self.handles);
            if handles.closed {
                return None;
            }
            let id = handles.next();
            let authorization = Authorization::new(Question {
                shared: Arc::downgrade(self),
                id,
                user_data,
                caller: Caller {
                    kind: rpc.rpc_kind(),
                    transport: request.transport,
                    address: request.remote_addr,
                    early_data: request.early_data,
                    priority: rpc.priority(),
                    time_left: None,
                    certificates: request.client_certificates.clone(),
                },
                deadline: request.deadline,
                unannounced: Mutex::new(Some((rpc.method.clone(), rpc.metadata.clone()))),
                accepted: AtomicBool::new(false),
            });
            let call = Call::Asking(Arc::clone(&authorization));
            handles.calls.insert(id, call);
            (id, authorization)
        };
        self.events.push(Item::Authorize(id));
        Some(authorization)
    }

    /// A call that the application is asked to authorize now, with the path of its method and its
    /// metadata, unless it ended before.
    pub fn announce_question(
        &self,
        id: u64,
    ) -> Option<(Arc<Authorization<Question>>, String, Metadata)> {
        // Held until it is decided who releases the call: this, or the call's end.
        let mut handles = lock(&self.handles);
        let Some(Call::Asking(question)) = handles.calls.get(&id).cloned() else {
            return None;
        };
        if question.is_closed() {
            handles.calls.remove(&id);
            return None;
        }
        let (path, metadata) = lock(&question.asked().unannounced).take()?;
        Some((question, path, metadata))
    }
}

impl Queue {
    /// Who called, of a call to a server that arrived or is to be authorized.
    pub fn caller(&self, call: u64) -> Result<Caller, TrevrpcResult> {
        match self.call(call)? {
            Call::Incoming(call) => Ok(Caller::of(call.context())),
            Call::Asking(question) => Ok(question.asked().caller()),
            Call::Unary(_) | Call::Streaming(_) | Call::Http(_) => {
                Err(TrevrpcResult::InvalidArgument)
            }
        }
    }

    /// The verified certificates of the client of a call, or of an HTTP request.
    pub fn client_certificates(&self, id: u64) -> Result<ClientCertificates, TrevrpcResult> {
        match self.call(id)? {
            Call::Http(request) => Ok(request.certificates().clone()),
            _ => self.caller(id).map(|caller| caller.certificates),
        }
    }

    /// Lets a call go on that was to be authorized.
    pub fn accept(&self, id: u64) -> Result<(), TrevrpcResult> {
        self.decide(id, Ok(()))
    }

    /// Accepts a call that was to be authorized, or refuses it, after which nothing more is heard of
    /// it. If it ended before, its last event says how.
    pub fn decide(&self, id: u64, answer: Result<(), Status>) -> Result<(), TrevrpcResult> {
        // Held until the call is released, so that no event of it is taken in between.
        let mut handles = lock(&self.shared.handles);
        let question = match handles.calls.get(&id) {
            Some(Call::Asking(question)) => Arc::clone(question),
            // It has its handler.
            Some(Call::Incoming(_)) => return Err(TrevrpcResult::Finished),
            Some(_) => return Err(TrevrpcResult::InvalidArgument),
            None => return Err(TrevrpcResult::Ended),
        };
        let accepted = &question.asked().accepted;
        if accepted.load(Ordering::Relaxed) {
            return Err(TrevrpcResult::Finished);
        }
        if question.is_closed() {
            return Err(TrevrpcResult::Ended);
        }
        if answer.is_ok() {
            accepted.store(true, Ordering::Relaxed);
        } else {
            handles.calls.remove(&id);
        }
        question.answer(answer);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use tokio::task::JoinHandle;
    use trevrpc::server::Server;
    use trevrpc::{Code, RpcRequest};
    use trevrpc_binding::Method;

    use super::*;
    use crate::TrevrpcEventKind::{self, CallAuthorize, CallEnded, CallReceived};
    use crate::queue::Event;
    use crate::runtime::Runtime;
    use crate::serving::{Route, authorize_calls, register};

    const KNOWN: &str = "/test.v1.Test/Known";
    const UNKNOWN: &str = "/test.v1.Test/Unknown";
    /// The `user_data` of the server, and of its route.
    const SERVER: u64 = 7;
    const ROUTE: u64 = 9;
    const WAIT: Duration = Duration::from_secs(10);

    /// A server with the method `KNOWN`, whose queues take the calls, without a network.
    struct Served {
        runtime: Runtime,
        server: Arc<Server>,
        queues: Vec<Queue>,
    }

    impl Served {
        fn new(queues: usize) -> Self {
            let runtime = Runtime::new(1).expect("a runtime");
            let new = || Queue::new(Arc::clone(&runtime.threads));
            let queues = std::iter::repeat_with(new).take(queues).collect::<Vec<_>>();
            let shared = queues.iter().map(|queue| Arc::clone(&queue.shared));
            let turns = Turns::new(shared.collect());
            let stopping = Arc::default();
            let mut server = Server::new();
            authorize_calls(&mut server, SERVER, &turns, &stopping);
            let route = Route {
                method: Arc::new(Method::new(
                    KNOWN.to_owned(),
                    RpcKind::Unary,
                    String::new(),
                    String::new(),
                )),
                priority: None,
                user_data: ROUTE,
            };
            register(&mut server, vec![route], &turns, &stopping).expect("a route");
            Self {
                runtime,
                server: Arc::new(server),
                queues,
            }
        }

        fn call(&self, path: &str) -> JoinHandle<Result<Vec<u8>, Status>> {
            let server = Arc::clone(&self.server);
            let request = RpcRequest::new(path);
            self.runtime.threads.handle.spawn(async move {
                let response = server.handle_request(request, Bytes::new()).await?;
                Ok(response.into_parts().0)
            })
        }

        fn result<T: Send + 'static>(&self, call: JoinHandle<T>) -> T {
            let result = async { tokio::time::timeout(WAIT, call).await };
            let result = self.runtime.threads.handle.block_on(result);
            result.expect("the call should end").expect("no panic")
        }

        fn code(&self, call: JoinHandle<Result<Vec<u8>, Status>>) -> Code {
            self.result(call).expect_err("a failure").code()
        }
    }

    fn next(queue: &Queue, kind: TrevrpcEventKind) -> Event {
        let event = queue.poll(1, WAIT).pop().expect("an event");
        assert_eq!(event.kind, kind);
        event
    }

    /// Nothing is left of any call.
    fn is_over(queue: &Queue) {
        assert!(lock(&queue.shared.handles).calls.is_empty());
        assert_eq!(queue.poll(1, Duration::ZERO).len(), 0);
    }

    #[test]
    fn an_accepted_call_keeps_its_handle_and_its_queue() {
        let served = Served::new(3);
        // Each queue its turn, though the calls are only accepted in the end.
        let calls = [0, 1, 2].map(|_| served.call(KNOWN));
        let asked = served.queues.iter().map(|queue| {
            let event = next(queue, CallAuthorize);
            assert_eq!((event.path.as_str(), event.user_data), (KNOWN, SERVER));
            (queue, event.handle)
        });
        for (queue, call) in asked.collect::<Vec<_>>().into_iter().rev() {
            assert_eq!(queue.accept(call), Ok(()));
            let event = next(queue, CallReceived);
            assert_eq!((event.handle, event.user_data), (call, ROUTE));
            assert_eq!(queue.accept(call), Err(TrevrpcResult::Finished));
            assert_eq!(queue.answer(call, Ok((vec![1], Metadata::new()))), Ok(()));
            assert_eq!(queue.accept(call), Err(TrevrpcResult::Ended));
            is_over(queue);
        }
        for call in calls {
            assert_eq!(served.result(call).expect("a response"), [1]);
        }
    }

    #[test]
    fn nothing_is_heard_of_a_call_after_its_refusal() {
        let served = Served::new(1);
        let queue = &served.queues[0];
        for path in [KNOWN, UNKNOWN] {
            let call = served.call(path);
            let asked = next(queue, CallAuthorize).handle;
            // A success is no answer, and must not let it pass.
            let success = queue.answer(asked, Ok((Vec::new(), Metadata::new())));
            assert_eq!(success, Err(TrevrpcResult::InvalidArgument));
            let refusal = || Err(Status::unauthenticated("who?"));
            assert_eq!(queue.answer(asked, refusal()), Ok(()));
            assert_eq!(queue.answer(asked, refusal()), Err(TrevrpcResult::Ended));
            assert_eq!(queue.accept(asked), Err(TrevrpcResult::Ended));
            assert_eq!(served.code(call), Code::Unauthenticated);
            is_over(queue);
        }
    }

    #[test]
    fn an_accepted_call_without_a_method_ends() {
        let served = Served::new(1);
        let queue = &served.queues[0];
        let call = served.call(UNKNOWN);
        let asked = next(queue, CallAuthorize).handle;
        assert_eq!(queue.accept(asked), Ok(()));
        let ended = next(queue, CallEnded);
        assert_eq!((ended.handle, ended.user_data), (asked, SERVER));
        let code = ended.status.expect("a status").code();
        assert_eq!(code, Code::Cancelled);
        assert_eq!(served.code(call), Code::Unimplemented);
        is_over(queue);
    }

    /// As the application, which has heard of the call, waits for it.
    #[test]
    fn an_accepted_call_that_ends_before_it_is_received_says_so() {
        let served = Served::new(1);
        let queue = &served.queues[0];
        let call = served.call(KNOWN);
        let asked = next(queue, CallAuthorize).handle;
        assert_eq!(queue.accept(asked), Ok(()));
        // Without a poll that takes it.
        let started = Instant::now();
        while matches!(
            lock(&queue.shared.handles).calls.get(&asked),
            Some(Call::Asking(_))
        ) {
            assert!(started.elapsed() < WAIT, "the call should be received");
            std::thread::yield_now();
        }
        call.abort();
        assert!(served.runtime.threads.handle.block_on(call).is_err());
        let ended = next(queue, CallEnded);
        assert_eq!((ended.handle, ended.user_data), (asked, SERVER));
        assert_eq!(queue.accept(asked), Err(TrevrpcResult::Ended));
        is_over(queue);
    }

    #[test]
    fn a_call_that_ends_before_the_decision_says_so_once() {
        let served = Served::new(1);
        let queue = &served.queues[0];
        let call = served.call(KNOWN);
        let asked = next(queue, CallAuthorize).handle;
        call.abort();
        let ended = next(queue, CallEnded);
        assert_eq!((ended.handle, ended.user_data), (asked, SERVER));
        assert_eq!(queue.accept(asked), Err(TrevrpcResult::Ended));
        is_over(queue);
    }

    #[test]
    fn a_call_that_ended_before_it_was_asked_about_keeps_nothing() {
        let served = Served::new(1);
        let queue = &served.queues[0];
        let call = served.call(KNOWN);
        // Without a poll that takes it.
        let started = Instant::now();
        while lock(&queue.shared.handles).calls.is_empty() {
            assert!(started.elapsed() < WAIT, "the call should arrive");
            std::thread::yield_now();
        }
        call.abort();
        assert!(served.runtime.threads.handle.block_on(call).is_err());
        is_over(queue);
    }

    #[test]
    fn calls_of_a_queue_that_is_freed_are_refused() {
        let mut served = Served::new(2);
        let calls = [served.call(KNOWN), served.call(KNOWN)];
        let freed = served.queues.remove(0);
        next(&freed, CallAuthorize);
        let left = next(&served.queues[0], CallAuthorize).handle;
        drop(freed);
        // The other queue does not have what the first one found, and goes on.
        assert_eq!(served.queues[0].accept(left), Ok(()));
        assert_eq!(next(&served.queues[0], CallReceived).handle, left);
        let response = Ok((vec![1], Metadata::new()));
        assert_eq!(served.queues[0].answer(left, response), Ok(()));
        let mut results = calls.map(|call| served.result(call).map_err(|error| error.code()));
        results.sort_by_key(Result::is_err);
        assert_eq!(results, [Ok(vec![1]), Err(Code::Unavailable)]);
        // Later ones all go there.
        for _ in 0..2 {
            let call = served.call(UNKNOWN);
            let asked = next(&served.queues[0], CallAuthorize).handle;
            assert_eq!(served.queues[0].accept(asked), Ok(()));
            next(&served.queues[0], CallEnded);
            assert_eq!(served.code(call), Code::Unimplemented);
        }
        is_over(&served.queues[0]);
    }

    /// The queue goes after it accepted the call, which has not got there yet.
    #[test]
    fn an_accepted_call_goes_to_no_other_queue() {
        let mut served = Served::new(2);
        let call = served.call(KNOWN);
        let first = served.queues.remove(0);
        let asked = next(&first, CallAuthorize).handle;
        // The only thread is held up meanwhile.
        let (go, held) = std::sync::mpsc::channel::<()>();
        let (started, is_held) = std::sync::mpsc::channel();
        served.runtime.threads.handle.spawn(async move {
            let _ = started.send(());
            let _ = held.recv();
        });
        is_held.recv_timeout(WAIT).expect("the thread");
        assert_eq!(first.accept(asked), Ok(()));
        // It is decided, whatever comes next.
        assert_eq!(first.accept(asked), Err(TrevrpcResult::Finished));
        let refusal = Err(Status::unauthenticated("who?"));
        assert_eq!(first.answer(asked, refusal), Err(TrevrpcResult::Finished));
        drop(first);
        drop(go);
        assert_eq!(served.code(call), Code::Unavailable);
        is_over(&served.queues[0]);
    }
}

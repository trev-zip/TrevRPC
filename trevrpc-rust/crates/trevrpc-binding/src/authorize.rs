//! Authorizers in another language.
//!
//! Like a call, an authorization has two sides. [`Authorization`] is what the other language answers
//! through, from any of its threads. The runtime's side waits for the answer, and stays with a call
//! that was accepted until [`authorized`] takes it for the handler. If it is dropped before that,
//! [`Asked::gone`] says so: nobody waits for the answer any more, or the call goes no further.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Instant;

use trevrpc::Status;
use trevrpc::server::{
    AuthorizationRequest, Authorizer, CancellationToken, RequestContext, Server,
};

use crate::{Cancelled, lock};

/// What the other language was asked with, and how it hears that this was in vain.
pub trait Asked: Send + Sync + 'static {
    /// The call ended before it was answered, as `cancelled` says, or was accepted and then ends
    /// without a handler: its method does not exist, say, or the client has to send it again.
    /// Whatever was kept for its handler can go. Nothing is said of calls that were refused.
    fn gone(&self, cancelled: Option<Cancelled>);
}

/// A call that the other language authorizes.
pub struct Authorization<A> {
    asked: A,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    answer: Option<Result<(), Status>>,
    waker: Option<Waker>,
    /// Whether the runtime's side is gone, or the call has its handler.
    closed: bool,
}

impl<A> Authorization<A> {
    pub fn new(asked: A) -> Arc<Self> {
        Arc::new(Self {
            asked,
            state: Mutex::default(),
        })
    }

    pub const fn asked(&self) -> &A {
        &self.asked
    }

    /// Whether nobody waits for the answer any more.
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    /// Accepts the call, or refuses it with a status. Only the first answer counts.
    pub fn answer(&self, answer: Result<(), Status>) {
        let waker = {
            let mut state = lock(&self.state);
            if state.answer.is_none() {
                state.answer = Some(answer);
            }
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    async fn answered(&self) -> Result<(), Status> {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.state);
            if let Some(answer) = &state.answer {
                return Poll::Ready(answer.clone());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// The runtime's side of an authorization.
struct Asking<A: Asked> {
    authorization: Arc<Authorization<A>>,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    /// Whether the server stops, which can drop its calls before it says why.
    stopping: Arc<AtomicBool>,
}

impl<A: Asked> Asking<A> {
    fn cancelled(&self) -> Cancelled {
        if let Some(source) = self.cancellation.source() {
            source.into()
        } else if self
            .deadline
            .is_some_and(|deadline| deadline <= Instant::now())
        {
            Cancelled::Deadline
        } else if self.stopping.load(Ordering::Acquire) {
            Cancelled::Shutdown
        } else {
            Cancelled::Client
        }
    }
}

impl<A: Asked> Drop for Asking<A> {
    fn drop(&mut self) {
        let answer = {
            let mut state = lock(&self.authorization.state);
            if std::mem::replace(&mut state.closed, true) {
                return;
            }
            state.answer.clone()
        };
        match answer {
            None => self.authorization.asked.gone(Some(self.cancelled())),
            Some(Ok(())) => self.authorization.asked.gone(None),
            Some(Err(_)) => {}
        }
    }
}

struct Asks<A, F> {
    ask: F,
    stopping: Arc<AtomicBool>,
    asked: PhantomData<fn() -> A>,
}

#[trevrpc::async_trait]
impl<A, F> Authorizer for Asks<A, F>
where
    A: Asked,
    F: Fn(&AuthorizationRequest<'_>) -> Result<Arc<Authorization<A>>, Status>
        + Send
        + Sync
        + 'static,
{
    async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        self.authorize_with_extensions(request, &mut http::Extensions::new())
            .await
    }

    async fn authorize_with_extensions(
        &self,
        request: &AuthorizationRequest<'_>,
        extensions: &mut http::Extensions,
    ) -> Result<(), Status> {
        let asking = Asking {
            authorization: (self.ask)(request)?,
            deadline: request.deadline,
            cancellation: request.cancellation.clone(),
            stopping: Arc::clone(&self.stopping),
        };
        asking.authorization.answered().await?;
        // Kept with the call, and shared by the clones of its context.
        extensions.insert(Arc::new(asking));
        Ok(())
    }
}

/// Has the other language authorize the calls of `server`, of which `ask` tells it. `stopping` says
/// whether the server stops, as that of [`crate::Stop`] does.
pub fn authorize<A: Asked>(
    server: &mut Server,
    stopping: Arc<AtomicBool>,
    ask: impl Fn(&AuthorizationRequest<'_>) -> Result<Arc<Authorization<A>>, Status>
    + Send
    + Sync
    + 'static,
) {
    server.set_authorizer(Asks {
        ask,
        stopping,
        asked: PhantomData,
    });
}

/// Takes the authorization of a call that arrived for its handler, once.
#[must_use]
pub fn authorized<A: Asked>(context: &RequestContext) -> Option<Arc<Authorization<A>>> {
    let asking = context.extensions().get::<Arc<Asking<A>>>()?;
    let mut state = lock(&asking.authorization.state);
    if std::mem::replace(&mut state.closed, true) {
        return None;
    }
    Some(Arc::clone(&asking.authorization))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use bytes::Bytes;
    use trevrpc::server::Server;
    use trevrpc::{Code, RpcRequest, Status};

    use super::{Asked, Authorization, authorize, authorized};
    use crate::Cancelled;
    use crate::testing::runtime;

    /// Says what it hears, named for the call's method.
    struct Question(String, mpsc::Sender<String>);

    impl Asked for Question {
        fn gone(&self, cancelled: Option<Cancelled>) {
            let _ = self.1.send(format!("{} {cancelled:?}", self.0));
        }
    }

    type Pending = Arc<Authorization<Question>>;

    /// A server with the method `/s/Known`, which returns the method it was authorized as, the
    /// authorizations it asks for, and what these hear.
    fn server() -> (
        Arc<Server>,
        mpsc::Receiver<Pending>,
        mpsc::Receiver<String>,
        Arc<AtomicBool>,
    ) {
        let (asks, asked) = mpsc::channel();
        let (says, said) = mpsc::channel();
        let asks = Mutex::new(asks);
        let says = Mutex::new(says);
        let stopping = Arc::new(AtomicBool::new(false));
        let mut server = Server::new();
        authorize(&mut server, Arc::clone(&stopping), move |request| {
            let says = says.lock().expect("a sender").clone();
            let pending = Authorization::new(Question(request.request.method.clone(), says));
            let _ = asks.lock().expect("a sender").send(Arc::clone(&pending));
            Ok(pending)
        });
        server.route_with_context("/s/Known", |context, _body| async move {
            let taken = authorized::<Question>(&context).expect("its authorization");
            assert!(authorized::<Question>(&context).is_none(), "taken twice");
            Ok(taken.asked().0.clone().into_bytes())
        });
        (Arc::new(server), asked, said, stopping)
    }

    const WAIT: Duration = Duration::from_secs(10);

    #[test]
    fn a_handler_gets_the_authorization_of_its_call() {
        let (server, asked, said, _) = server();
        let call = runtime().spawn(async move {
            server
                .handle_request(RpcRequest::new("/s/Known"), Bytes::new())
                .await
        });
        let pending = asked.recv_timeout(WAIT).expect("a question");
        assert!(!pending.is_closed());
        pending.answer(Ok(()));
        // Only the first one counts.
        pending.answer(Err(Status::unauthenticated("late")));
        let response = runtime()
            .block_on(call)
            .expect("no panic")
            .expect("a response");
        assert_eq!(response.into_parts().0, b"/s/Known");
        assert!(pending.is_closed());
        assert!(said.try_recv().is_err(), "the handler has it");
    }

    #[test]
    fn a_refused_call_ends_with_the_status_and_nothing_more_is_said() {
        let (server, asked, said, _) = server();
        let call = runtime().spawn(async move {
            server
                .handle_request(RpcRequest::new("/s/Unknown"), Bytes::new())
                .await
        });
        let pending = asked.recv_timeout(WAIT).expect("a question");
        pending.answer(Err(Status::unauthenticated("who?")));
        let status = runtime()
            .block_on(call)
            .expect("no panic")
            .expect_err("it was refused");
        assert_eq!(status.code(), Code::Unauthenticated);
        assert!(said.try_recv().is_err());
    }

    #[test]
    fn an_accepted_call_without_a_handler_is_gone() {
        let (server, asked, said, _) = server();
        let call = runtime().spawn(async move {
            server
                .handle_request(RpcRequest::new("/s/Unknown"), Bytes::new())
                .await
        });
        let pending = asked.recv_timeout(WAIT).expect("a question");
        pending.answer(Ok(()));
        let status = runtime()
            .block_on(call)
            .expect("no panic")
            .expect_err("there is no such method");
        assert_eq!(status.code(), Code::Unimplemented);
        assert_eq!(said.recv_timeout(WAIT).expect("the end"), "/s/Unknown None");
        assert!(pending.is_closed());
    }

    #[test]
    fn a_call_that_ends_first_says_why() {
        let (server, asked, said, stopping) = server();
        let call = |timeout: Duration| {
            let server = Arc::clone(&server);
            let nanos = u64::try_from(timeout.as_nanos()).expect("a timeout");
            let request = RpcRequest::new("/s/Known").with_timeout_nanos(nanos);
            runtime().spawn(async move { server.handle_request(request, Bytes::new()).await })
        };

        // Long enough for the call to get to the authorizer on a busy machine.
        let timed_out = call(Duration::from_secs(1));
        assert_eq!(
            said.recv_timeout(WAIT).expect("the end"),
            "/s/Known Some(Deadline)"
        );
        let status = runtime()
            .block_on(timed_out)
            .expect("no panic")
            .expect_err("its deadline passed");
        assert_eq!(status.code(), Code::DeadlineExceeded);
        let pending = asked.recv_timeout(WAIT).expect("a question");
        assert!(pending.is_closed());
        // It has no effect any more.
        pending.answer(Ok(()));

        let aborted = call(Duration::ZERO);
        let _pending = asked.recv_timeout(WAIT).expect("a question");
        aborted.abort();
        assert_eq!(
            said.recv_timeout(WAIT).expect("the end"),
            "/s/Known Some(Client)"
        );

        stopping.store(true, std::sync::atomic::Ordering::Release);
        let stopped = call(Duration::ZERO);
        let _pending = asked.recv_timeout(WAIT).expect("a question");
        stopped.abort();
        assert_eq!(
            said.recv_timeout(WAIT).expect("the end"),
            "/s/Known Some(Shutdown)"
        );
    }
}

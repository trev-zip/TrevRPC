//! The HTTP requests that are no calls, whose handlers run in another language.
//!
//! A request has two sides, as a call does. [`HttpExchange`] is what the other language answers
//! through, from any of its threads. [`HttpDispatched`] is the runtime's: it is dropped once the
//! runtime is done with the request, whether or not that was answered, which [`Handler::gone`] says.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker, ready};

use bytes::Bytes;
use futures_util::Stream;
use http::request::Parts;
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, header};
use http_body::{Body, Frame};
use tokio::task::AbortHandle;
use trevrpc::Error;
use trevrpc::fallback::{BoxError, FallbackBody, HttpFallback};

use crate::server::{Cancelled, Handler, Limit, Responded};
use crate::{Wake, lock};

/// How many bytes of a request body [`crate::Requests`] should read ahead of its handler. No limit
/// counts these requests but that of a connection's streams, so this is less than for calls.
const BODY_AHEAD: usize = 64 * 1024;

/// How many parts, and bytes, of a response body may wait to be sent before the next one waits.
const LIMIT: Limit = Limit::MANY;

/// What became of a response head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Headed {
    /// It was taken.
    Taken,
    /// The response has one already.
    Twice,
    /// The request is over.
    Closed,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct Responding {
    /// The head, until it goes out.
    head: Option<(StatusCode, HeaderMap)>,
    /// Whether the handler gave a head.
    headed: bool,
    parts: VecDeque<Bytes>,
    bytes: usize,
    ended: bool,
    /// Whether it ended before its body did.
    failed: bool,
    /// Whether the runtime is done with the request.
    closed: bool,
    /// Whether the handler waits to be told that there is room.
    waiting: bool,
    waker: Option<Waker>,
}

impl Responding {
    const fn is_over(&self) -> bool {
        self.closed || self.ended
    }

    fn push(&mut self, part: Bytes) {
        // An empty one would say nothing.
        if !part.is_empty() {
            self.bytes = self.bytes.saturating_add(part.len());
            self.parts.push_back(part);
        }
    }

    fn is_full(&self) -> bool {
        LIMIT.is_full(self.parts.len(), self.bytes)
    }

    /// Ends the response, and returns whether it had not ended.
    fn end(&mut self, failed: bool) -> bool {
        if self.is_over() {
            return false;
        }
        self.ended = true;
        self.failed = failed;
        true
    }
}

/// A request, as its handler answers it.
pub struct HttpExchange<H> {
    handler: H,
    state: Mutex<Responding>,
}

impl<H> HttpExchange<H> {
    pub fn new(handler: H) -> Arc<Self> {
        Arc::new(Self {
            handler,
            state: Mutex::default(),
        })
    }

    pub const fn handler(&self) -> &H {
        &self.handler
    }

    /// Whether nothing the handler does matters any more: the response ended, or the runtime is done
    /// with the request.
    pub fn is_over(&self) -> bool {
        lock(&self.state).is_over()
    }

    /// Whether the runtime is done with the request. Its body can still be read when only the response
    /// ended.
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    /// Whether the handler gave a head.
    pub fn is_headed(&self) -> bool {
        lock(&self.state).headed
    }

    /// Changes the state, and wakes the runtime's side to look at it.
    fn change<T>(&self, change: impl FnOnce(&mut Responding) -> T) -> T {
        let (changed, waker) = {
            let mut state = lock(&self.state);
            let changed = change(&mut state);
            (changed, state.waker.take())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        changed
    }

    /// Answers with a head, which the parts of the body follow.
    pub fn respond(&self, status: StatusCode, headers: HeaderMap) -> Headed {
        self.change(|state| {
            if state.is_over() {
                return Headed::Closed;
            }
            if std::mem::replace(&mut state.headed, true) {
                return Headed::Twice;
            }
            state.head = Some((status, headers));
            Headed::Taken
        })
    }

    /// Sends part of the body, which is taken unless the request is over.
    pub fn send(&self, part: Bytes) -> Responded {
        self.change(|state| {
            if state.is_over() {
                return Responded::Closed;
            }
            state.push(part);
            if state.is_full() {
                state.waiting = true;
                Responded::Wait
            } else {
                Responded::Taken
            }
        })
    }

    /// Sends part of the body if there is room for it now. With [`Responded::Wait`], it was not taken.
    pub fn try_send(&self, part: &[u8]) -> Responded {
        self.change(|state| {
            if state.is_over() {
                return Responded::Closed;
            }
            if state.is_full() {
                state.waiting = true;
                return Responded::Wait;
            }
            state.push(Bytes::copy_from_slice(part));
            Responded::Taken
        })
    }

    /// Ends the response, after `last` if that has something, and returns whether it had not ended.
    /// Without a head, the client gets status 500.
    pub fn finish(&self, last: Bytes) -> bool {
        self.change(|state| {
            let ended = state.end(false);
            if ended {
                state.push(last);
            }
            ended
        })
    }

    /// Ends the response as its handler failed, and returns whether it had not ended. The client gets
    /// status 500, or, after the head, sees the body cut off.
    pub fn fail(&self) -> bool {
        self.change(|state| state.end(true))
    }

    /// Ends the response as nobody will answer the request, and returns whether it had not ended. The
    /// client gets status 503, or, after the head, sees the body cut off.
    pub fn give_up(&self) -> bool {
        self.change(|state| {
            let failed = std::mem::replace(&mut state.headed, true);
            let ended = state.end(failed);
            if ended && !failed {
                state.head = Some((StatusCode::SERVICE_UNAVAILABLE, HeaderMap::new()));
            }
            ended
        })
    }
}

/// The runtime's side of a request. Dropping it before the response ended cancels the handler.
pub struct HttpDispatched<H: Handler> {
    exchange: Arc<HttpExchange<H>>,
    /// Whether the server stops, which drops its requests before it says why.
    stopping: Arc<AtomicBool>,
    /// The task that passes the request body on.
    body: Option<AbortHandle>,
}

impl<H: Handler> HttpDispatched<H> {
    #[must_use]
    pub const fn new(exchange: Arc<HttpExchange<H>>, stopping: Arc<AtomicBool>) -> Self {
        Self {
            exchange,
            stopping,
            body: None,
        }
    }

    /// Aborts `task`, which passes the request body on, once the runtime is done with the request.
    #[must_use]
    pub fn with_body(mut self, task: AbortHandle) -> Self {
        self.body = Some(task);
        self
    }

    fn poll_head(&self, cx: &Context<'_>) -> Poll<Result<(StatusCode, HeaderMap), BoxError>> {
        let mut state = lock(&self.exchange.state);
        if let Some(head) = state.head.take() {
            return Poll::Ready(Ok(head));
        }
        if state.ended {
            return Poll::Ready(Err("the handler gave no response".into()));
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl<H: Handler> Drop for HttpDispatched<H> {
    fn drop(&mut self) {
        let (cancelled, waiting) = {
            let mut state = lock(&self.exchange.state);
            state.closed = true;
            state.head = None;
            state.parts.clear();
            (
                !std::mem::replace(&mut state.ended, true),
                std::mem::take(&mut state.waiting),
            )
        };
        if let Some(body) = self.body.take() {
            body.abort();
        }
        let cancelled = cancelled.then(|| {
            if self.stopping.load(Ordering::Acquire) {
                Cancelled::Shutdown
            } else {
                Cancelled::Client
            }
        });
        self.exchange.handler.gone(cancelled, waiting);
    }
}

/// The body of a response.
struct Reply<H: Handler>(HttpDispatched<H>);

impl<H: Handler> Body for Reply<H> {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let exchange = &self.0.exchange;
        let mut state = lock(&exchange.state);
        if state.failed {
            return Poll::Ready(Some(Err("the response failed".into())));
        }
        if let Some(part) = state.parts.pop_front() {
            state.bytes = state.bytes.saturating_sub(part.len());
            let room = state.waiting && LIMIT.has_room(state.parts.len(), state.bytes);
            if room {
                state.waiting = false;
            }
            drop(state);
            if room {
                exchange.handler.room();
            }
            return Poll::Ready(Some(Ok(Frame::data(part))));
        }
        if state.ended {
            return Poll::Ready(None);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        let state = lock(&self.0.exchange.state);
        state.ended && !state.failed && state.parts.is_empty()
    }
}

/// The service that `dispatch` hands requests to the other language for.
struct Service<D>(Arc<D>);

impl<D> Clone for Service<D> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<D, H> tower_service::Service<Request<FallbackBody>> for Service<D>
where
    D: Fn(Request<FallbackBody>) -> HttpDispatched<H>,
    H: Handler,
{
    type Response = Response<Reply<H>>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<FallbackBody>) -> Self::Future {
        let dispatched = (self.0)(request);
        Box::pin(async move {
            let (status, headers) = std::future::poll_fn(|cx| dispatched.poll_head(cx)).await?;
            let mut response = Response::new(Reply(dispatched));
            *response.status_mut() = status;
            *response.headers_mut() = headers;
            Ok(response)
        })
    }
}

/// The fallback of a server whose requests `dispatch` hands to the other language.
pub fn http_fallback<H: Handler>(
    dispatch: impl Fn(Request<FallbackBody>) -> HttpDispatched<H> + Send + Sync + 'static,
) -> HttpFallback {
    HttpFallback::new(Service(Arc::new(dispatch)))
}

/// The body of a request in parts, none of which is empty, without its trailers.
pub struct HttpBody(FallbackBody);

impl HttpBody {
    #[must_use]
    pub const fn new(body: FallbackBody) -> Self {
        Self(body)
    }
}

impl Stream for HttpBody {
    type Item = Result<Bytes, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match ready!(Pin::new(&mut self.0).poll_frame(cx)) {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data()
                        && !data.is_empty()
                    {
                        return Poll::Ready(Some(Ok(data)));
                    }
                }
                Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                None => return Poll::Ready(None),
            }
        }
    }
}

impl<W: Wake> crate::Requests<W> {
    /// The body of an HTTP request, for [`Self::read`] to read an [`HttpBody`].
    pub fn http(wake: W) -> Self {
        Self::reading_ahead(wake, BODY_AHEAD, None)
    }
}

/// The host, with its port, that a request is for, as its client named it.
#[must_use]
pub fn authority(parts: &Parts) -> &[u8] {
    parts.uri.authority().map_or_else(
        || {
            let host = parts.headers.get(header::HOST);
            host.map_or(&b""[..], HeaderValue::as_bytes)
        },
        |authority| authority.as_str().as_bytes(),
    )
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt as _;

    use super::*;

    /// Counts what it is told.
    #[derive(Default)]
    struct Told(Mutex<Vec<String>>);

    impl Handler for Told {
        fn room(&self) {
            lock(&self.0).push("room".to_owned());
        }

        fn gone(&self, cancelled: Option<Cancelled>, waiting: bool) {
            lock(&self.0).push(format!("gone {cancelled:?} {waiting}"));
        }
    }

    impl HttpExchange<Told> {
        fn told(&self) -> Vec<String> {
            std::mem::take(&mut *lock(&self.handler.0))
        }
    }

    fn dispatched() -> (Arc<HttpExchange<Told>>, HttpDispatched<Told>) {
        let exchange = HttpExchange::new(Told::default());
        let dispatched = HttpDispatched::new(Arc::clone(&exchange), Arc::default());
        (exchange, dispatched)
    }

    async fn head(dispatched: &HttpDispatched<Told>) -> Result<StatusCode, BoxError> {
        std::future::poll_fn(|cx| dispatched.poll_head(cx))
            .await
            .map(|(status, _)| status)
    }

    fn ok(exchange: &HttpExchange<Told>) -> Headed {
        exchange.respond(StatusCode::OK, HeaderMap::new())
    }

    #[tokio::test]
    async fn a_response_goes_out_in_order() {
        let (exchange, dispatched) = dispatched();
        assert_eq!(ok(&exchange), Headed::Taken);
        assert_eq!(ok(&exchange), Headed::Twice);
        assert_eq!(exchange.try_send(b"one "), Responded::Taken);
        assert_eq!(exchange.send(Bytes::from_static(b"two ")), Responded::Taken);
        assert!(exchange.finish(Bytes::from_static(b"three")));
        assert!(!exchange.finish(Bytes::new()) && !exchange.fail() && !exchange.give_up());
        assert_eq!(ok(&exchange), Headed::Closed);
        assert_eq!(exchange.try_send(b"four"), Responded::Closed);

        assert_eq!(head(&dispatched).await.expect("a head"), StatusCode::OK);
        let body = Reply(dispatched).collect().await.expect("a body");
        assert_eq!(body.to_bytes(), &b"one two three"[..]);
        assert_eq!(exchange.told(), ["gone None false"]);
    }

    #[tokio::test]
    async fn a_full_body_takes_more_once_half_of_it_went_out() {
        let (exchange, dispatched) = dispatched();
        ok(&exchange);
        let part = vec![0; 64 * 1024];
        for _ in 0..4 {
            assert_eq!(exchange.try_send(&part), Responded::Taken);
        }
        assert_eq!(exchange.try_send(&part), Responded::Wait);
        let mut reply = Reply(dispatched);
        assert!(reply.frame().await.is_some_and(|frame| frame.is_ok()));
        assert_eq!(exchange.told(), [""; 0]);
        assert!(reply.frame().await.is_some_and(|frame| frame.is_ok()));
        assert_eq!(exchange.told(), ["room"]);
        assert_eq!(exchange.try_send(&part), Responded::Taken);
    }

    #[tokio::test]
    async fn a_response_without_a_head_fails() {
        let end: [fn(&HttpExchange<Told>) -> bool; 2] =
            [|exchange| exchange.finish(Bytes::new()), HttpExchange::fail];
        for end in end {
            let (exchange, dispatched) = dispatched();
            assert!(end(&exchange));
            assert!(head(&dispatched).await.is_err());
            drop(dispatched);
            assert_eq!(exchange.told(), ["gone None false"]);
        }
    }

    #[tokio::test]
    async fn a_response_that_fails_is_cut_off() {
        let end: [fn(&HttpExchange<Told>) -> bool; 2] = [HttpExchange::fail, HttpExchange::give_up];
        for end in end {
            let (exchange, dispatched) = dispatched();
            ok(&exchange);
            exchange.try_send(b"part");
            assert!(end(&exchange));
            assert_eq!(head(&dispatched).await.expect("a head"), StatusCode::OK);
            assert!(Reply(dispatched).collect().await.is_err());
        }
    }

    #[tokio::test]
    async fn a_request_that_nobody_answers_gets_503() {
        let (exchange, dispatched) = dispatched();
        assert!(exchange.give_up());
        assert_eq!(
            head(&dispatched).await.expect("a head"),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let body = Reply(dispatched).collect().await.expect("a body");
        assert!(body.to_bytes().is_empty());
    }

    #[test]
    fn a_client_that_goes_cancels_the_handler() {
        let (exchange, dispatched) = dispatched();
        ok(&exchange);
        while exchange.try_send(&[0; 8 * 1024]) != Responded::Wait {}
        drop(dispatched);
        assert_eq!(exchange.told(), ["gone Some(Client) true"]);
        assert!(exchange.is_over() && !exchange.finish(Bytes::new()));

        let exchange = HttpExchange::new(Told::default());
        let stopping = Arc::new(AtomicBool::new(true));
        drop(HttpDispatched::new(Arc::clone(&exchange), stopping));
        assert_eq!(exchange.told(), ["gone Some(Shutdown) false"]);
    }
}

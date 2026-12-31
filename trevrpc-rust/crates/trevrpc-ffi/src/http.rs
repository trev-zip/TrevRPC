//! The HTTP requests that are no calls, which queues have as they do calls to a server.

use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, StatusCode, Version};
use tokio::sync::watch;
use trevrpc::fallback::{FallbackBody, HttpFallback, RemoteAddr};
use trevrpc::{ClientCertificates, Status};
use trevrpc_binding::{
    Cancelled, Handler as _, Headed, HttpBody, HttpDispatched, HttpExchange, Requests, Responded,
    http_authority, http_fallback, lock,
};

use crate::TrevrpcResult;
use crate::events::Item;
use crate::queue::{Call, Shared};
use crate::serving::{Reports, Turns};

/// What a client asks for, as the application is told.
pub struct HttpHead {
    pub method: String,
    pub authority: Vec<u8>,
    pub path: String,
    /// A `TrevrpcHttpVersion`.
    pub version: u32,
    pub address: Option<SocketAddr>,
    pub headers: Vec<(String, Vec<u8>)>,
}

impl From<&Parts> for HttpHead {
    fn from(parts: &Parts) -> Self {
        let path = parts.uri.path_and_query();
        let headers = parts.headers.iter();
        let headers =
            headers.map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()));
        Self {
            method: parts.method.as_str().to_owned(),
            authority: http_authority(parts).to_vec(),
            path: path.map_or_else(String::new, |path| path.as_str().to_owned()),
            version: match parts.version {
                Version::HTTP_3 => 3,
                Version::HTTP_2 => 2,
                _ => 1,
            },
            address: parts.extensions.get::<RemoteAddr>().map(|peer| peer.0),
            headers: headers.collect(),
        }
    }
}

/// An HTTP request, which the application answers.
pub struct HttpRequest {
    exchange: Arc<HttpExchange<Reports>>,
    /// What it asks for, until the application is told.
    unannounced: Mutex<Option<Box<HttpHead>>>,
    certificates: ClientCertificates,
}

/// A server whose requests queues have.
pub struct Origin {
    pub user_data: u64,
    /// Whether it stops, which ends its requests before it says why.
    pub stopping: Arc<AtomicBool>,
    /// Becomes true once it is to stop.
    pub stop: watch::Receiver<bool>,
}

/// The fallback of the server that is `origin`, whose requests go to the queues in `turns`.
pub fn fallback(turns: Arc<Turns>, origin: Origin) -> HttpFallback {
    http_fallback(move |request| {
        if let ControlFlow::Break(dispatched) = turns.take(request, |request, queue| {
            queue.receive_http(&origin, request)
        }) {
            return dispatched;
        }
        let exchange = HttpExchange::new(Reports::nobodys());
        exchange.give_up();
        HttpDispatched::new(exchange, Arc::default())
    })
}

impl Shared {
    /// Queues a request for the application, or returns it when the queue is gone.
    fn receive_http(
        self: &Arc<Self>,
        origin: &Origin,
        request: http::Request<FallbackBody>,
    ) -> ControlFlow<HttpDispatched<Reports>, http::Request<FallbackBody>> {
        let (parts, body) = request.into_parts();
        let head = Box::new(HttpHead::from(&parts));
        let certificates = parts.extensions.get().cloned().unwrap_or_default();
        let (id, exchange) = {
            let mut handles = lock(&self.handles);
            if handles.closed {
                return ControlFlow::Continue(http::Request::from_parts(parts, body));
            }
            let id = handles.next();
            let requests = Requests::http(Arc::clone(&self.events));
            let reports = Reports::new(self, id, origin.user_data, Some(requests));
            let exchange = HttpExchange::new(reports);
            let request = HttpRequest {
                exchange: Arc::clone(&exchange),
                unannounced: Mutex::new(Some(head)),
                certificates,
            };
            handles.calls.insert(id, Call::Http(Arc::new(request)));
            (id, exchange)
        };
        self.events.push(Item::Incoming(id));
        // After the request was queued.
        exchange.handler().resume();
        let task = tokio::spawn(run(
            Arc::clone(&exchange),
            HttpBody::new(body),
            origin.stop.clone(),
        ));
        let dispatched = HttpDispatched::new(exchange, Arc::clone(&origin.stopping));
        ControlFlow::Break(dispatched.with_body(task.abort_handle()))
    }
}

/// Reads the body of a request, until the runtime is done with it or the server is to stop. The server
/// would let the request finish then, for as long as that may take, but it cancels calls.
async fn run(
    exchange: Arc<HttpExchange<Reports>>,
    body: HttpBody,
    mut stop: watch::Receiver<bool>,
) {
    let read = async {
        if let Some(requests) = &exchange.handler().requests {
            requests.read(body).await;
        }
        std::future::pending::<()>().await;
    };
    tokio::select! {
        () = read => {}
        // Or the server is gone.
        _ = stop.wait_for(|stop| *stop) => {
            if exchange.give_up() {
                exchange.handler().gone(Some(Cancelled::Shutdown), false);
            }
        }
    }
}

impl HttpRequest {
    pub fn reports(&self) -> &Reports {
        self.exchange.handler()
    }

    pub const fn certificates(&self) -> &ClientCertificates {
        &self.certificates
    }

    pub fn is_over(&self) -> bool {
        self.exchange.is_over()
    }

    pub fn is_unannounced(&self) -> bool {
        lock(&self.unannounced).is_some()
    }

    /// What it asks for, once.
    pub fn announce(&self) -> Option<Box<HttpHead>> {
        lock(&self.unannounced).take()
    }

    /// Ends the response as its queue goes.
    pub fn abandon(&self) {
        self.exchange.give_up();
    }

    pub fn respond(&self, status: StatusCode, headers: HeaderMap) -> Result<(), TrevrpcResult> {
        match self.exchange.respond(status, headers) {
            Headed::Taken => Ok(()),
            Headed::Twice => Err(TrevrpcResult::Finished),
            Headed::Closed => Err(TrevrpcResult::Ended),
        }
    }

    pub fn send(&self, part: &[u8]) -> TrevrpcResult {
        // It would wait for a head to go out first.
        if !self.exchange.is_headed() && !self.exchange.is_over() {
            return TrevrpcResult::InvalidArgument;
        }
        match self.exchange.try_send(part) {
            Responded::Taken => TrevrpcResult::Ok,
            Responded::Wait => TrevrpcResult::WouldBlock,
            Responded::Closed => TrevrpcResult::Ended,
        }
    }

    /// Ends the response, after `Ok`'s last part, or cuts it off. Returns whether it had not ended.
    pub fn end(&self, end: Result<Vec<u8>, Status>) -> bool {
        match end {
            Ok(last) => self.exchange.finish(Bytes::from(last)),
            Err(_) => self.exchange.fail(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TrevrpcEventKind;
    use crate::queue::Queue;
    use crate::runtime::Runtime;

    /// A queue, and a request that arrived in it.
    fn received(runtime: &Runtime) -> (Queue, HttpDispatched<Reports>) {
        let queue = Queue::new(Arc::clone(&runtime.threads));
        let (parts, ()) = http::Request::new(()).into_parts();
        let requests = Requests::http(Arc::clone(&queue.shared.events));
        let exchange = HttpExchange::new(Reports::new(&queue.shared, 1, 9, Some(requests)));
        let request = HttpRequest {
            exchange: Arc::clone(&exchange),
            unannounced: Mutex::new(Some(Box::new(HttpHead::from(&parts)))),
            certificates: ClientCertificates::default(),
        };
        lock(&queue.shared.handles)
            .calls
            .insert(1, Call::Http(Arc::new(request)));
        queue.shared.events.push(Item::Incoming(1));
        (queue, HttpDispatched::new(exchange, Arc::default()))
    }

    fn events(queue: &Queue) -> Vec<TrevrpcEventKind> {
        let events = queue.poll(8, std::time::Duration::ZERO);
        events.into_iter().map(|event| event.kind).collect()
    }

    #[test]
    fn a_request_that_ended_before_it_was_announced_keeps_nothing() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        drop(dispatched);
        // Without a poll.
        assert!(lock(&queue.shared.handles).calls.is_empty());
        assert_eq!(events(&queue), [], "nobody hears of it");
    }

    #[test]
    fn a_request_that_ends_after_it_was_announced_says_so() {
        let runtime = Runtime::new(1).expect("a runtime");
        let (queue, dispatched) = received(&runtime);
        assert_eq!(events(&queue), [TrevrpcEventKind::HttpRequest]);
        drop(dispatched);
        assert_eq!(events(&queue), [TrevrpcEventKind::CallEnded]);
        assert!(lock(&queue.shared.handles).calls.is_empty());
    }
}

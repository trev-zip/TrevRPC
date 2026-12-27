//! The HTTP requests that are no calls, which JavaScript answers.
//!
//! A request goes to JavaScript as an event with its head, and its body as the messages of a call do.
//! JavaScript answers with a head, and then with the parts of a body.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode, Version};
use http_body::{Body, Frame};
use tokio::task::AbortHandle;
use trevrpc::Status;
use trevrpc::fallback::{BoxError, FallbackBody};

use crate::client::sent;
use crate::events::{Cancelled, Event, Queue};
use crate::flow::Credit;
use crate::runtime::lock;
use crate::server::{Calls, next_id};

/// How many bytes of a response body may wait to be sent before the next part waits.
const RESPOND_AHEAD_BYTES: usize = 256 * 1024;

/// The requests that JavaScript has not released.
pub type Table = Arc<Mutex<HashMap<i64, Arc<Exchange>>>>;

/// The service that hands requests to JavaScript.
#[derive(Clone)]
pub struct Fallback {
    calls: Calls,
    table: Table,
}

impl Fallback {
    pub const fn new(calls: Calls, table: Table) -> Self {
        Self { calls, table }
    }
}

/// A request, and its response as JavaScript gives it.
pub struct Exchange {
    id: i64,
    pub credit: Credit,
    state: Mutex<State>,
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each says a thing of its own"
)]
struct State {
    /// The response head, until it goes out.
    head: Option<(StatusCode, HeaderMap)>,
    parts: VecDeque<Bytes>,
    bytes: usize,
    finished: bool,
    aborted: bool,
    /// Whether the client is gone, or got everything.
    closed: bool,
    /// Whether JavaScript waits to be told that there is room.
    waiting: bool,
    waker: Option<Waker>,
}

impl Exchange {
    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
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

    /// Answers with a head, whose `headers` are names and values in turns. Fails for a status, name
    /// or value that HTTP does not allow.
    pub fn respond(&self, status: u16, headers: &[String]) -> Result<(), BoxError> {
        let status = StatusCode::from_u16(status)?;
        let mut map = HeaderMap::new();
        for [name, value] in headers.as_chunks().0 {
            map.append(
                HeaderName::from_bytes(name.as_bytes())?,
                HeaderValue::from_bytes(&latin1(value)?)?,
            );
        }
        self.change(|state| state.head = Some((status, map)));
        Ok(())
    }

    /// Sends part of the response body.
    pub fn send(&self, part: &[u8]) -> u8 {
        self.change(|state| {
            if state.closed || state.finished {
                return sent::CLOSED;
            }
            if !part.is_empty() {
                state.bytes = state.bytes.saturating_add(part.len());
                state.parts.push_back(Bytes::copy_from_slice(part));
            }
            if state.bytes < RESPOND_AHEAD_BYTES {
                sent::DONE
            } else {
                state.waiting = true;
                sent::WAIT
            }
        })
    }

    /// Ends the response, or resets it if `aborted`.
    pub fn finish(&self, aborted: bool) {
        self.change(|state| {
            if aborted && !state.finished {
                state.aborted = true;
            }
            state.finished = true;
        });
    }
}

/// The bytes of a header value, whose characters JavaScript has as code points up to 255.
fn latin1(value: &str) -> Result<Vec<u8>, BoxError> {
    value
        .chars()
        .map(|character| {
            u8::try_from(u32::from(character)).map_err(|_| "a header value is not Latin-1".into())
        })
        .collect()
}

/// The runtime's side of a request. Dropping it before the response ended cancels the handler.
struct Client {
    exchange: Arc<Exchange>,
    queue: Arc<Queue>,
    /// The task that passes the request body on.
    body: AbortHandle,
}

impl Drop for Client {
    fn drop(&mut self) {
        let (cancelled, waiting) = {
            let mut state = lock(&self.exchange.state);
            state.closed = true;
            state.parts.clear();
            (!state.finished, std::mem::take(&mut state.waiting))
        };
        self.body.abort();
        let id = self.exchange.id;
        if cancelled {
            self.queue.push(Event::Cancelled {
                id,
                reason: Cancelled::Client,
            });
        }
        if waiting {
            self.queue.push(Event::Room { id, closed: true });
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
        let (parts, body) = request.into_parts();
        let id = next_id();
        let exchange = Arc::new(Exchange {
            id,
            credit: Credit::default(),
            state: Mutex::default(),
        });
        let queue = Arc::clone(&self.calls.queue);
        lock(&self.table).insert(id, Arc::clone(&exchange));
        queue.push(Event::Request {
            id,
            server: self.calls.server,
            head: encode_head(&parts),
        });
        let task = tokio::spawn(forward_body(
            Arc::clone(&exchange),
            Arc::clone(&queue),
            body,
        ));
        let client = Client {
            exchange,
            queue,
            body: task.abort_handle(),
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

/// Passes the request body to JavaScript, without its trailers.
async fn forward_body(exchange: Arc<Exchange>, queue: Arc<Queue>, mut body: FallbackBody) {
    let end = exchange
        .credit
        .forward(&queue, exchange.id, |cx| {
            loop {
                match Pin::new(&mut body).poll_frame(cx) {
                    Poll::Ready(Some(Ok(frame))) => {
                        if let Ok(data) = frame.into_data() {
                            return Poll::Ready(Some(Ok((data, None))));
                        }
                    }
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await;
    queue.push(Event::End {
        id: exchange.id,
        status: end.map_or_else(trevrpc::Error::into_status, |()| Status::ok()),
    });
}

/// The head of a request as strings, each after its length in 32 little-endian bits: the method,
/// the authority, the path with its query, the HTTP version, and the names and values of its headers.
fn encode_head(parts: &http::request::Parts) -> Vec<u8> {
    let mut head = Vec::new();
    let mut add = |string: &[u8]| {
        let length = u32::try_from(string.len()).unwrap_or(u32::MAX);
        head.extend_from_slice(&length.to_le_bytes());
        head.extend_from_slice(string);
    };
    add(parts.method.as_str().as_bytes());
    add(parts.uri.authority().map_or_else(
        || {
            let host = parts.headers.get(http::header::HOST);
            host.map_or(&b""[..], HeaderValue::as_bytes)
        },
        |authority| authority.as_str().as_bytes(),
    ));
    add(parts
        .uri
        .path_and_query()
        .map_or("/", http::uri::PathAndQuery::as_str)
        .as_bytes());
    add(match parts.version {
        Version::HTTP_3 => b"HTTP/3",
        Version::HTTP_2 => b"HTTP/2",
        _ => b"HTTP/1.1",
    });
    for (name, value) in &parts.headers {
        add(name.as_str().as_bytes());
        add(value.as_bytes());
    }
    head
}

impl Client {
    fn poll_head(&self, cx: &Context<'_>) -> Poll<Result<(StatusCode, HeaderMap), BoxError>> {
        let mut state = lock(&self.exchange.state);
        if let Some(head) = state.head.take() {
            return Poll::Ready(Ok(head));
        }
        if state.finished {
            return Poll::Ready(Err("the handler gave no response".into()));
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
        if state.aborted {
            return Poll::Ready(Some(Err("the response failed".into())));
        }
        if let Some(part) = state.parts.pop_front() {
            state.bytes = state.bytes.saturating_sub(part.len());
            let room = state.waiting && state.bytes <= RESPOND_AHEAD_BYTES / 2;
            if room {
                state.waiting = false;
            }
            drop(state);
            if room {
                self.0.queue.push(Event::Room {
                    id: exchange.id,
                    closed: false,
                });
            }
            return Poll::Ready(Some(Ok(Frame::data(part))));
        }
        if state.finished {
            return Poll::Ready(None);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        let state = lock(&self.0.exchange.state);
        state.finished && !state.aborted && state.parts.is_empty()
    }
}

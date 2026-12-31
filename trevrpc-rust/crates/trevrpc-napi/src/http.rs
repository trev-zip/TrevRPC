//! The HTTP requests that are no calls, which JavaScript answers.
//!
//! A request goes to JavaScript as an event with its head, and its body as the messages of a call do.
//! JavaScript answers with a head, and then with the parts of a body.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, Version};
use trevrpc::Status;
use trevrpc::fallback::{BoxError, FallbackBody, HttpFallback};
use trevrpc_binding::{
    HttpBody, HttpDispatched, HttpExchange, Responded, http_authority, http_fallback,
};

use crate::client::sent;
use crate::events::Event;
use crate::flow::{Credit, poll_stream};
use crate::runtime::lock;
use crate::server::{Calls, Reports, next_id};

/// A request, and its response as JavaScript gives it.
pub type Exchange = HttpExchange<Reports>;

/// The requests that JavaScript has not released.
pub type Table = Arc<Mutex<HashMap<i64, Arc<Exchange>>>>;

/// The fallback that hands requests to JavaScript, which has them in `table`.
pub fn fallback(calls: Calls, table: Table) -> HttpFallback {
    http_fallback(move |request| dispatch(&calls, &table, request))
}

fn dispatch(
    calls: &Calls,
    table: &Table,
    request: Request<FallbackBody>,
) -> HttpDispatched<Reports> {
    let (parts, body) = request.into_parts();
    let id = next_id();
    let queue = Arc::clone(&calls.queue);
    let exchange = Exchange::new(Reports {
        id,
        queue: Arc::clone(&queue),
        credit: Credit::default(),
        attention: None,
        client_certificates: parts.extensions.get().cloned().unwrap_or_default(),
    });
    lock(table).insert(id, Arc::clone(&exchange));
    queue.push(Event::Request {
        id,
        server: calls.server,
        head: encode_parts(&parts),
    });
    let dispatched = HttpDispatched::new(Arc::clone(&exchange), Arc::clone(&calls.stopping));
    let task = tokio::spawn(forward_body(exchange, HttpBody::new(body)));
    dispatched.with_body(task.abort_handle())
}

/// Answers with a head, whose `headers` are names and values in turns. Fails for a status, name or
/// value that HTTP does not allow.
pub fn respond(exchange: &Exchange, status: u16, headers: &[String]) -> Result<(), BoxError> {
    let status = StatusCode::from_u16(status)?;
    let mut map = HeaderMap::new();
    for [name, value] in headers.as_chunks().0 {
        map.append(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_bytes(&latin1(value)?)?,
        );
    }
    exchange.respond(status, map);
    Ok(())
}

/// Sends part of the response body. Returns one of [`sent`].
pub fn send(exchange: &Exchange, part: &[u8]) -> u8 {
    match exchange.send(Bytes::copy_from_slice(part)) {
        Responded::Taken => sent::DONE,
        Responded::Wait => sent::WAIT,
        Responded::Closed => sent::CLOSED,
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

/// Passes the request body to JavaScript.
async fn forward_body(exchange: Arc<Exchange>, mut body: HttpBody) {
    let Reports {
        id, queue, credit, ..
    } = exchange.handler();
    let end = credit
        .forward(queue, *id, |cx| {
            poll_stream(&mut body, cx).map(|next| next.map(|part| part.map(|part| (part, None))))
        })
        .await;
    queue.push(Event::End {
        id: *id,
        status: end.map_or_else(trevrpc::Error::into_status, |()| Status::ok()),
    });
}

/// The head of a request as strings, each after its length in 32 little-endian bits: the method,
/// the authority, the path with its query, the HTTP version, and the names and values of its headers.
pub fn encode_head<'a>(
    line: [&[u8]; 4],
    headers: impl Iterator<Item = (&'a str, &'a [u8])>,
) -> Vec<u8> {
    let mut head = Vec::new();
    let mut add = |string: &[u8]| {
        let length = u32::try_from(string.len()).unwrap_or(u32::MAX);
        head.extend_from_slice(&length.to_le_bytes());
        head.extend_from_slice(string);
    };
    for string in line {
        add(string);
    }
    for (name, value) in headers {
        add(name.as_bytes());
        add(value);
    }
    head
}

fn encode_parts(parts: &http::request::Parts) -> Vec<u8> {
    encode_head(
        [
            parts.method.as_str().as_bytes(),
            http_authority(parts),
            parts
                .uri
                .path_and_query()
                .map_or("/", http::uri::PathAndQuery::as_str)
                .as_bytes(),
            match parts.version {
                Version::HTTP_3 => b"HTTP/3",
                Version::HTTP_2 => b"HTTP/2",
                _ => b"HTTP/1.1",
            },
        ],
        parts
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    )
}

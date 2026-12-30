//! Authorizers in JavaScript.
//!
//! JavaScript hears of each call to authorize, and answers with `authorize`. What its authorizer found
//! stays there, under the ID of the question, which the call's event then names.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use trevrpc::ClientCertificates;
use trevrpc::server::{AuthorizationRequest, RequestContext};
use trevrpc_binding::{Asked, Authorization, Cancelled, authorized};

use crate::events::{Event, Queue};
use crate::runtime::lock;
use crate::server::{Calls, next_id};

/// The questions that JavaScript has not answered.
pub type Table = Arc<Mutex<HashMap<i64, Arc<Authorization<Question>>>>>;

/// A call that JavaScript was asked to authorize.
pub struct Question {
    id: i64,
    queue: Arc<Queue>,
    table: Table,
    /// The certificates of the call's client.
    pub client_certificates: ClientCertificates,
    /// Whether JavaScript keeps something for the call's handler.
    keeps: AtomicBool,
}

impl Question {
    pub fn keep(&self, keep: bool) {
        self.keeps.store(keep, Ordering::Release);
    }
}

impl Asked for Question {
    fn gone(&self, cancelled: Option<Cancelled>) {
        let id = self.id;
        lock(&self.table).remove(&id);
        if cancelled.is_some() || self.keeps.load(Ordering::Acquire) {
            let reason = cancelled.unwrap_or(Cancelled::Client);
            self.queue.push(Event::Cancelled { id, reason });
        }
    }
}

/// Has JavaScript authorize a call.
pub fn ask(calls: &Calls, request: &AuthorizationRequest<'_>) -> Arc<Authorization<Question>> {
    let id = next_id();
    let question = Authorization::new(Question {
        id,
        queue: Arc::clone(&calls.queue),
        table: Arc::clone(&calls.authorizations),
        client_certificates: request.client_certificates.clone(),
        keeps: AtomicBool::new(false),
    });
    lock(&calls.authorizations).insert(id, Arc::clone(&question));
    let rpc = request.request;
    calls.queue.push(Event::Authorize {
        id,
        server: calls.server,
        path: rpc.method.clone(),
        kind: rpc.rpc_kind(),
        metadata: rpc.metadata.clone(),
        address: request.remote_addr,
        timeout: request
            .deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now())),
        transport: request.transport,
        early_data: request.early_data,
    });
    question
}

/// The ID of the question whose answer kept something for the call's handler, or zero.
pub fn kept(context: &RequestContext) -> i64 {
    authorized::<Question>(context)
        .filter(|question| question.asked().keeps.load(Ordering::Acquire))
        .map_or(0, |question| question.asked().id)
}

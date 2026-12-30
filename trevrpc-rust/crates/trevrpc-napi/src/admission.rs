//! Admission of browser sessions in JavaScript.
//!
//! JavaScript hears of each session of an origin that is allowed, and answers with `admit`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use trevrpc::server::{WebTransportAdmission, WebTransportAdmissionRequest};
use trevrpc_binding::{Admission, Asked, Cancelled, admission};

use crate::events::{Event, Queue};
use crate::http::encode_head;
use crate::runtime::lock;
use crate::server::{Calls, next_id};

/// The sessions that JavaScript has not decided on.
pub type Table = Arc<Mutex<HashMap<i64, Arc<Admission<Session>>>>>;

/// A session that JavaScript was asked to admit.
pub struct Session {
    id: i64,
    queue: Arc<Queue>,
    table: Table,
}

impl Asked for Session {
    fn gone(&self, cancelled: Option<Cancelled>) {
        let id = self.id;
        lock(&self.table).remove(&id);
        if let Some(reason) = cancelled {
            self.queue.push(Event::Cancelled { id, reason });
        }
    }
}

/// Has JavaScript admit the sessions that `origins` admits, which are in `table` meanwhile.
pub fn admit(calls: Calls, table: Table, origins: WebTransportAdmission) -> WebTransportAdmission {
    admission(Arc::clone(&calls.stopping), move |request| {
        origins
            .admits(request)
            .then(|| ask(&calls, &table, request))
    })
}

fn ask(
    calls: &Calls,
    table: &Table,
    request: &WebTransportAdmissionRequest<'_>,
) -> Arc<Admission<Session>> {
    let id = next_id();
    let session = Admission::new(Session {
        id,
        queue: Arc::clone(&calls.queue),
        table: Arc::clone(table),
    });
    lock(table).insert(id, Arc::clone(&session));
    let headers = request
        .headers
        .iter()
        .map(|header| (header.name, header.value));
    calls.queue.push(Event::Admit {
        id,
        server: calls.server,
        head: encode_head(
            [
                request.method.as_bytes(),
                request.authority.unwrap_or_default().as_bytes(),
                request.path.as_bytes(),
                // Sessions open over one version of HTTP each, which the method tells.
                b"",
            ],
            headers,
        ),
        origin: request.origin.map(ToOwned::to_owned),
        address: request.remote_addr,
    });
    session
}

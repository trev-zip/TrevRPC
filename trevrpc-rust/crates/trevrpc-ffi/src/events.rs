//! The events that a runtime's threads queue and the application polls.

use std::collections::VecDeque;
use std::ffi::c_void;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use trevrpc::{ResponseEnvelope, Status};
use trevrpc_binding::{Report, lock};

use crate::TrevrpcEventKind;

/// Something that happened, whose details are only looked up once it is polled: what a streaming call
/// has then, rather than when it was queued.
pub enum Item {
    /// A channel has a connection, or lost it, or has a session, or a server listens.
    Changed {
        kind: TrevrpcEventKind,
        handle: u64,
        user_data: u64,
    },
    /// A channel or a server ended, as `kind` says.
    Ended {
        kind: TrevrpcEventKind,
        handle: u64,
        user_data: u64,
        status: Status,
    },
    /// A unary call ended.
    Unary {
        call: u64,
        user_data: u64,
        result: Result<ResponseEnvelope<Bytes>, Status>,
    },
    /// Something that a call waited for happened.
    Call(Waiter),
    /// A call to a server started or finished, which the server reports.
    Report {
        server: u64,
        user_data: u64,
        report: Box<Report>,
    },
    /// A call to a server is to be authorized.
    Authorize(u64),
    /// A call to a server arrived.
    Incoming(u64),
    /// A call to a server ended before it was answered.
    Cancelled { call: u64, status: Status },
}

/// What a call waits for.
#[derive(Clone, Copy)]
pub struct Waiter {
    pub call: u64,
    pub event: trevrpc_binding::Event,
}

/// Whom to tell that the queue is no longer empty.
pub struct WakeFunction {
    pub call: unsafe extern "C" fn(context: *mut c_void),
    pub context: *mut c_void,
}

// SAFETY: who sets it says that any thread may call it with its context.
unsafe impl Send for WakeFunction {}

#[derive(Default)]
pub struct EventQueue {
    items: Mutex<VecDeque<Item>>,
    arrived: Condvar,
    /// Locked while it is called, so that nothing calls it once it is replaced.
    wake: Mutex<Option<WakeFunction>>,
}

impl EventQueue {
    /// Adds to the locked queue, unlocks it and tells who waits for an event.
    fn add(
        &self,
        mut queued: MutexGuard<'_, VecDeque<Item>>,
        items: impl IntoIterator<Item = Item>,
    ) {
        let first = queued.is_empty();
        queued.extend(items);
        let any = !queued.is_empty();
        drop(queued);
        if any {
            self.arrived.notify_one();
        }
        if first && any {
            self.call_wake();
        }
    }

    pub fn push(&self, item: Item) {
        self.add(lock(&self.items), [item]);
    }

    /// How many items wait to be taken.
    pub fn waiting(&self) -> usize {
        lock(&self.items).len()
    }

    fn call_wake(&self) {
        if let Some(wake) = &*lock(&self.wake) {
            // SAFETY: who set it says that it may be called until it is replaced, which takes the
            // lock.
            unsafe { (wake.call)(wake.context) };
        }
    }

    /// Replaces whom the queue wakes, after which it never calls the one before. The new one is
    /// called at once if there are events, since only the first of them would.
    pub fn set_wake(&self, wake: Option<WakeFunction>) {
        *lock(&self.wake) = wake;
        if !lock(&self.items).is_empty() {
            self.call_wake();
        }
    }

    /// Takes up to `max` items, waiting up to `timeout` for the first.
    pub fn take(&self, max: usize, timeout: Duration) -> VecDeque<Item> {
        let mut queued = lock(&self.items);
        if queued.is_empty() && !timeout.is_zero() {
            queued = self
                .arrived
                .wait_timeout_while(queued, timeout, |queued| queued.is_empty())
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        if queued.len() <= max {
            return std::mem::take(&mut queued);
        }
        queued.drain(..max).collect()
    }
}

/// Queues what somebody waits for, once it happened.
pub struct Later(pub Arc<EventQueue>);

impl trevrpc_binding::Wake for Later {
    type Waiter = Item;

    fn wake(&self, waiters: Vec<Item>) {
        self.0.add(lock(&self.0.items), waiters);
    }
}

impl trevrpc_binding::Wake for EventQueue {
    type Waiter = Waiter;

    fn wake(&self, waiters: Vec<Waiter>) {
        self.add(lock(&self.items), waiters.into_iter().map(Item::Call));
    }
}

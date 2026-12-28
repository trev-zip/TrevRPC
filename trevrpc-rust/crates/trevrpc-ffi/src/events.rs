//! The queue of events that the runtime's threads fill and the application polls.

use std::collections::VecDeque;
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::OwnedSemaphorePermit;
use trevrpc::{Detail, Metadata};

use crate::TrevrpcEventKind;

/// Something that happened to a channel or a call.
pub struct Event {
    pub kind: TrevrpcEventKind,
    pub handle: u64,
    pub user_data: u64,
    /// The status code of an event that ends its handle, otherwise 0.
    pub code: u32,
    /// The message, or the status message of an event that ends its handle.
    pub body: Bytes,
    /// The response headers, or the trailing metadata of the event that ends a call.
    pub metadata: Metadata,
    /// The status details of an event that ends its handle.
    pub details: Vec<Detail>,
    /// The call's room for this message, which releasing the event gives back.
    pub credit: Option<OwnedSemaphorePermit>,
}

impl Event {
    /// An event that says only what happened, and to what.
    pub fn new(kind: TrevrpcEventKind, handle: u64, user_data: u64) -> Self {
        Self {
            kind,
            handle,
            user_data,
            code: 0,
            body: Bytes::new(),
            metadata: Metadata::new(),
            details: Vec::new(),
            credit: None,
        }
    }
}

/// Whom to tell that the queue is no longer empty.
pub struct Wake {
    pub call: unsafe extern "C" fn(context: *mut c_void),
    pub context: *mut c_void,
}

// SAFETY: who sets it says that any thread may call it with its context.
unsafe impl Send for Wake {}

#[derive(Default)]
pub struct EventQueue {
    events: Mutex<VecDeque<Event>>,
    arrived: Condvar,
    /// Locked while it is called, so that nothing calls it once it is replaced.
    wake: Mutex<Option<Wake>>,
}

impl EventQueue {
    fn lock(&self) -> MutexGuard<'_, VecDeque<Event>> {
        self.events.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds an event to the locked queue, unlocks it and tells who waits for one.
    fn add(&self, mut events: MutexGuard<'_, VecDeque<Event>>, event: Event) {
        let first = events.is_empty();
        events.push_back(event);
        drop(events);
        self.arrived.notify_one();
        if first {
            self.wake();
        }
    }

    fn wake(&self) {
        let wake = self.wake.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(wake) = &*wake {
            // SAFETY: who set it says that it may be called until it is replaced, which takes the
            // lock.
            unsafe { (wake.call)(wake.context) };
        }
    }

    /// Replaces whom the queue wakes, after which it never calls the one before. The new one is
    /// called at once if there are events, since only the first of them would.
    pub fn set_wake(&self, wake: Option<Wake>) {
        *self.wake.lock().unwrap_or_else(PoisonError::into_inner) = wake;
        if !self.lock().is_empty() {
            self.wake();
        }
    }

    pub fn push(&self, event: Event) {
        self.add(self.lock(), event);
    }

    /// Queues the last event of a handle, after which [`Self::push_unless`] queues nothing for it.
    pub fn push_last(&self, event: Event, ended: &AtomicBool) {
        let events = self.lock();
        ended.store(true, Ordering::Relaxed);
        self.add(events, event);
    }

    /// Queues an event of a handle unless its last event is already queued. The queue's lock
    /// orders the two.
    pub fn push_unless(&self, event: Event, ended: &AtomicBool) {
        let events = self.lock();
        if !ended.load(Ordering::Relaxed) {
            self.add(events, event);
        }
    }

    /// Takes up to `max` events, waiting up to `timeout` for the first.
    pub fn take(&self, max: usize, timeout: Duration) -> Vec<Event> {
        let events = self.lock();
        let mut events = if timeout.is_zero() {
            events
        } else {
            self.arrived
                .wait_timeout_while(events, timeout, |events| events.is_empty())
                .unwrap_or_else(PoisonError::into_inner)
                .0
        };
        let count = max.min(events.len());
        events.drain(..count).collect()
    }
}

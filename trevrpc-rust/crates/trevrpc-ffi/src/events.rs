//! The queue of events that the runtime's threads fill and the application polls.

use std::collections::VecDeque;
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
    /// The call's room for this event in the queue, which taking the event gives back.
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

#[derive(Default)]
pub struct EventQueue {
    events: Mutex<VecDeque<Event>>,
    arrived: Condvar,
}

impl EventQueue {
    fn lock(&self) -> MutexGuard<'_, VecDeque<Event>> {
        self.events.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn push(&self, event: Event) {
        self.lock().push_back(event);
        self.arrived.notify_one();
    }

    /// Queues the last event of a handle, after which [`Self::push_unless`] queues nothing for it.
    pub fn push_last(&self, event: Event, ended: &AtomicBool) {
        let mut events = self.lock();
        ended.store(true, Ordering::Relaxed);
        events.push_back(event);
        drop(events);
        self.arrived.notify_one();
    }

    /// Queues an event of a handle unless its last event is already queued. The queue's lock
    /// orders the two.
    pub fn push_unless(&self, event: Event, ended: &AtomicBool) {
        let mut events = self.lock();
        if ended.load(Ordering::Relaxed) {
            return;
        }
        events.push_back(event);
        drop(events);
        self.arrived.notify_one();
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

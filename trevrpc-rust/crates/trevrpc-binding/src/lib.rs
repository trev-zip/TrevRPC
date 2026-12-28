//! What the runtimes of the clients in other languages share: see the README.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose for a whole change of state"
)]

mod channel;
mod method;
mod stream;
mod tls;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use channel::{Closed, Connect, bounded};
pub use method::Method;
pub use stream::{Event, Message, Reading, Sent, Stream, Taken};
pub use tls::{Configs, Session, Sessions};

/// How a binding wakes those who wait for something to happen.
pub trait Wake: Send + Sync + 'static {
    /// Someone who waits.
    type Waiter: Send + 'static;

    /// Wakes `waiters`, who look again at what they wait for. It runs on any thread, and never while
    /// this crate holds a lock.
    fn wake(&self, waiters: Vec<Self::Waiter>);
}

impl<W: Wake> Wake for Arc<W> {
    type Waiter = W::Waiter;

    fn wake(&self, waiters: Vec<Self::Waiter>) {
        self.as_ref().wake(waiters);
    }
}

/// Locks `mutex`, also after a panic: what it guards is changed whole.
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How many threads carry the channels of the process: what the `TREVRPC_WORKER_THREADS` environment
/// variable says, or else `default`.
#[must_use]
pub fn worker_threads(default: usize) -> usize {
    std::env::var("TREVRPC_WORKER_THREADS")
        .ok()
        .and_then(|threads| threads.parse().ok())
        .filter(|&threads| threads > 0)
        .unwrap_or(default)
}

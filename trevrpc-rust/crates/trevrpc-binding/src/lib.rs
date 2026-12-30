//! What the runtimes of the clients and servers in other languages share: see the README.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose for a whole change of state"
)]

mod ahead;
mod authorize;
mod channel;
mod http;
mod lazy;
mod method;
mod networks;
mod report;
mod server;
mod stream;
mod tls;
mod unary;
mod waiters;
mod wire;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use ahead::{Message, Ready, Taken};
pub use authorize::{Asked, Authorization, authorize, authorized};
pub use channel::{Closed, Connect, bounded, connected};
pub use http::{
    Headed, HttpBody, HttpDispatched, HttpExchange, authority as http_authority, http_fallback,
};
pub use lazy::LazyChannel;
pub use method::Method;
pub use networks::BackupNetworks;
pub use report::{End, Report, Reported, ReportedCalls, report_calls};
pub use server::{
    Cancelled, Dispatched, Handler, Incoming, Limit, Listen, ListenError, Listening, Requests,
    Responded, ServerCall, Stop, TcpPort, listen, route,
};
pub use stream::{Event, Reading, Sent, Stream};
pub use tls::{Configs, Identity, Session, Sessions, add_roots, certificates, private_key};
pub use unary::{Done, UnaryResult};
pub use waiters::Waiters;
pub use wire::Wire;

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

/// Has a write to a TCP connection that its server closed fail with `EPIPE`, on this thread, instead
/// of raising `SIGPIPE`, which ends a process that does not ignore it. For the threads of a runtime in
/// a process that may not, as most languages' do not. The rest of the process keeps its signals: it
/// is not a library's to ignore one for the whole of it.
pub fn block_sigpipe() {
    #[cfg(unix)]
    {
        let mut signals = std::mem::MaybeUninit::uninit();
        // SAFETY: `sigemptyset` initializes the set that the others take, and only this thread's mask
        // changes.
        unsafe {
            libc::sigemptyset(signals.as_mut_ptr());
            libc::sigaddset(signals.as_mut_ptr(), libc::SIGPIPE);
            libc::pthread_sigmask(libc::SIG_BLOCK, signals.as_ptr(), std::ptr::null_mut());
        }
    }
}

#[cfg(test)]
mod testing {
    use std::sync::OnceLock;

    use tokio::runtime::{Builder, Runtime};

    pub fn runtime() -> &'static Runtime {
        static RUNTIME: OnceLock<Runtime> = OnceLock::new();
        RUNTIME.get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("a runtime")
        })
    }
}

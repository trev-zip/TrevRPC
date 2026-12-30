//! What the runtimes of the clients and servers in other languages share: see the README.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose for a whole change of state"
)]

mod admission;
mod ahead;
mod authorize;
mod channel;
mod http;
mod identity;
mod lazy;
mod log;
mod method;
mod networks;
mod question;
mod report;
mod server;
mod stream;
mod tls;
mod unary;
mod waiters;
mod wire;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use admission::{Admission, admission};
pub use ahead::{Message, Ready, Taken};
pub use authorize::{Authorization, authorize, authorized};
pub use channel::{Closed, Connect, bounded, connected};
pub use http::{
    Headed, HttpBody, HttpDispatched, HttpExchange, authority as http_authority, http_fallback,
};
pub use identity::{
    ACME_TLS_ALPN, Certificates, ClientAuth, Identity, challenge_key, is_acme_challenge,
};
pub use lazy::LazyChannel;
pub use log::{LogEvent, forward_log, set_log_level};
pub use method::Method;
pub use networks::BackupNetworks;
pub use question::{Asked, Question};
pub use report::{End, Report, Reported, ReportedCalls, report_calls};
pub use server::{
    Cancelled, Dispatched, Handler, Incoming, Limit, Listen, ListenError, Listening, Requests,
    Responded, ServerCall, Stop, TcpPort, listen, route,
};
pub use stream::{Event, Reading, Sent, Stream};
pub use tls::{Configs, Session, Sessions, add_roots, certificates, private_key};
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

/// Blocks every signal on this thread but those of its own faults. For the threads of a runtime, which
/// the rest of the process knows nothing about: one that is sent to the process goes to any thread that
/// does not block it. So on these it would miss who waits for it on another thread, as an event loop
/// does with `signalfd`, and end the process instead.
///
/// That includes `SIGPIPE`, so that a write to a TCP connection that its peer closed fails with `EPIPE`.
/// The rest of the process keeps its signals: it is not a library's to change those.
pub fn block_signals() {
    #[cfg(unix)]
    {
        let mut signals = std::mem::MaybeUninit::uninit();
        // SAFETY: `sigfillset` initializes the set that the others take, and only this thread's mask
        // changes.
        unsafe {
            libc::sigfillset(signals.as_mut_ptr());
            for fault in [
                libc::SIGABRT,
                libc::SIGBUS,
                libc::SIGFPE,
                libc::SIGILL,
                libc::SIGSEGV,
                libc::SIGSYS,
                libc::SIGTRAP,
            ] {
                libc::sigdelset(signals.as_mut_ptr(), fault);
            }
            libc::pthread_sigmask(libc::SIG_BLOCK, signals.as_ptr(), std::ptr::null_mut());
        }
    }
}

/// Runs `start` with the signals blocked as [`block_signals`] does, and then has them as before. The
/// threads that it starts have them blocked from their first moment, before they could do so
/// themselves.
pub fn with_signals_blocked<T>(start: impl FnOnce() -> T) -> T {
    #[cfg(unix)]
    let _restored = {
        struct Restored(libc::sigset_t);
        impl Drop for Restored {
            fn drop(&mut self) {
                // SAFETY: the set is one that `pthread_sigmask` wrote.
                unsafe {
                    libc::pthread_sigmask(
                        libc::SIG_SETMASK,
                        &raw const self.0,
                        std::ptr::null_mut(),
                    );
                }
            }
        }
        let mut before = std::mem::MaybeUninit::uninit();
        // SAFETY: without a set to change to, this only writes the mask that the thread has.
        let before = unsafe {
            libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), before.as_mut_ptr());
            before.assume_init()
        };
        block_signals();
        Restored(before)
    };
    start()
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

#[cfg(all(test, unix))]
mod tests {
    use super::{block_signals, with_signals_blocked};

    fn blocks(signal: libc::c_int) -> bool {
        let mut mask = std::mem::MaybeUninit::uninit();
        // SAFETY: without a set to change to, this only writes the mask that the thread has.
        unsafe {
            libc::pthread_sigmask(libc::SIG_BLOCK, std::ptr::null(), mask.as_mut_ptr());
            libc::sigismember(mask.as_ptr(), signal) == 1
        }
    }

    fn is_blocked() -> [bool; 4] {
        [libc::SIGTERM, libc::SIGCHLD, libc::SIGPIPE, libc::SIGSEGV].map(blocks)
    }

    #[test]
    fn threads_get_no_signals_of_the_process() {
        let spawn = || std::thread::spawn(is_blocked);
        // On a thread of its own, whose mask nobody else has.
        let test = std::thread::spawn(move || {
            assert_eq!(is_blocked(), [false; 4]);
            let blocked = with_signals_blocked(spawn).join();
            assert_eq!(blocked.expect("no panic"), [true, true, true, false]);
            assert_eq!(is_blocked(), [false; 4], "this thread has them again");
            block_signals();
            assert_eq!(is_blocked(), [true, true, true, false]);
        });
        test.join().expect("no panic");
    }
}

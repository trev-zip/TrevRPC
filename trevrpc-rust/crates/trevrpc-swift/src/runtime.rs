//! The tokio runtime every channel of the process shares.

use std::sync::{Mutex, OnceLock};

use tokio::runtime::{Builder, Runtime};
use trevrpc_binding::{lock, worker_threads};

/// The most threads that carry every channel, on a device with as many cores, unless
/// `TREVRPC_WORKER_THREADS` says otherwise. Messages are encoded and decoded on Swift's threads, but
/// compressed on these: with two, 64 bidirectional calls at once were 11% to 28% slower than with
/// four, and unary calls one at a time 3% to 5% faster.
const MAX_WORKER_THREADS: usize = 4;

/// The runtime of this process, which lives as long as it does.
pub fn runtime() -> std::io::Result<&'static Runtime> {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    static BUILDING: Mutex<()> = Mutex::new(());
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let _building = lock(&BUILDING);
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let runtime = Builder::new_multi_thread()
        .worker_threads(worker_threads(cores.min(MAX_WORKER_THREADS)))
        .thread_name("trevrpc")
        .on_thread_start(block_sigpipe)
        .enable_all()
        .build()?;
    Ok(RUNTIME.get_or_init(|| runtime))
}

/// Has a write to a TCP connection that its server closed fail with `EPIPE`, on this thread, instead
/// of raising `SIGPIPE`, which ends a process that does not ignore it, as Swift's do not. The rest of
/// the process keeps its signals: it is not a library's to ignore one for the whole of it.
fn block_sigpipe() {
    let mut signals = std::mem::MaybeUninit::uninit();
    // SAFETY: `sigemptyset` initializes the set that the others take, and only this thread's mask
    // changes.
    unsafe {
        libc::sigemptyset(signals.as_mut_ptr());
        libc::sigaddset(signals.as_mut_ptr(), libc::SIGPIPE);
        libc::pthread_sigmask(libc::SIG_BLOCK, signals.as_ptr(), std::ptr::null_mut());
    }
}

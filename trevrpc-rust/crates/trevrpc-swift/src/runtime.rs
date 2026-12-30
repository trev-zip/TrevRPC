//! The tokio runtime every channel of the process shares.

use std::sync::{Mutex, OnceLock};

use tokio::runtime::{Builder, Runtime};
use trevrpc_binding::{block_signals, lock, with_signals_blocked, worker_threads};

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
    let mut builder = Builder::new_multi_thread();
    builder
        .worker_threads(worker_threads(cores.min(MAX_WORKER_THREADS)))
        .thread_name("trevrpc")
        .on_thread_start(block_signals)
        .enable_all();
    let runtime = with_signals_blocked(|| builder.build())?;
    Ok(RUNTIME.get_or_init(|| runtime))
}

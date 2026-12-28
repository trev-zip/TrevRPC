//! The tokio runtime every channel of the process shares.

use std::io;
use std::sync::Mutex;

use tokio::runtime::{Builder, Runtime};
use trevrpc_binding::{lock, worker_threads};

/// The threads that carry every channel, unless `TREVRPC_WORKER_THREADS` says otherwise. The event
/// loop's own thread is the limit long before they are.
const WORKER_THREADS: usize = 2;

/// The runtime of this process, which lives as long as it does. Its threads never touch Python, so
/// they need not stop before the interpreter does.
///
/// A process that was forked has none of its parent's threads, so it gets a runtime of its own.
/// Channels keep the one they were made with: the parent's do not work in the child, as nothing
/// else of its event loop does.
pub fn runtime() -> io::Result<&'static Runtime> {
    static RUNTIME: Mutex<Option<(u32, &'static Runtime)>> = Mutex::new(None);
    let process = std::process::id();
    let mut current = lock(&RUNTIME);
    if let Some((owner, runtime)) = *current
        && owner == process
    {
        return Ok(runtime);
    }
    let runtime = Builder::new_multi_thread()
        .worker_threads(worker_threads(WORKER_THREADS))
        .thread_name("trevrpc")
        .enable_all()
        .build()?;
    let runtime: &'static Runtime = Box::leak(Box::new(runtime));
    *current = Some((process, runtime));
    Ok(runtime)
}

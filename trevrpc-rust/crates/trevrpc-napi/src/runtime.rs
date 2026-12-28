//! The tokio runtime that every channel and server of the process shares.

use std::io;
use std::sync::Mutex;

use tokio::runtime::{Builder, Runtime};
pub use trevrpc_binding::lock;
use trevrpc_binding::worker_threads;

/// The threads that carry every channel and server, unless `TREVRPC_WORKER_THREADS` says otherwise.
/// JavaScript's own thread is the limit long before they are.
const WORKER_THREADS: usize = 2;

/// The runtime, which starts with the first channel or server and lives as long as the process: its
/// threads never touch JavaScript, so they need not stop before an environment does.
pub fn runtime() -> io::Result<&'static Runtime> {
    static RUNTIME: Mutex<Option<&'static Runtime>> = Mutex::new(None);
    let mut current = lock(&RUNTIME);
    if let Some(runtime) = *current {
        return Ok(runtime);
    }
    let runtime = Builder::new_multi_thread()
        .worker_threads(worker_threads(WORKER_THREADS))
        .thread_name("trevrpc")
        .enable_all()
        .build()?;
    let runtime: &'static Runtime = Box::leak(Box::new(runtime));
    *current = Some(runtime);
    drop(current);
    Ok(runtime)
}

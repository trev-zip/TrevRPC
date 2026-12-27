//! The tokio runtime that every channel and server of the process shares.

use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::runtime::{Builder, Runtime};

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
    let threads = std::env::var("TREVRPC_WORKER_THREADS")
        .ok()
        .and_then(|threads| threads.parse().ok())
        .filter(|&threads| threads > 0)
        .unwrap_or(WORKER_THREADS);
    let runtime = Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name("trevrpc")
        .enable_all()
        .build()?;
    let runtime: &'static Runtime = Box::leak(Box::new(runtime));
    *current = Some(runtime);
    drop(current);
    Ok(runtime)
}

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

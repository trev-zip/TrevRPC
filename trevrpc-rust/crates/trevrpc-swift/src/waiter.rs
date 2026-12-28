//! How Swift hears of what happens on tokio's threads.

use std::ffi::c_void;

/// A Swift continuation that waits: `wake` resumes the one `context` points to. Dropping it wakes
/// it, so that whatever becomes of a call, no continuation is left behind or resumed twice.
///
/// `wake` runs on any thread, and only schedules the Swift task, so it may run under a lock.
pub struct Waiter {
    context: *mut c_void,
    wake: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: Swift lets any thread resume a continuation.
unsafe impl Send for Waiter {}

impl Waiter {
    /// # Safety
    ///
    /// `wake` may be called with `context` once, from any thread, at any time from now on.
    pub const unsafe fn new(context: *mut c_void, wake: unsafe extern "C" fn(*mut c_void)) -> Self {
        Self { context, wake }
    }
}

/// Wakes the waiters of the shared half of the client.
pub struct Wake;

impl trevrpc_binding::Wake for Wake {
    type Waiter = Waiter;

    fn wake(&self, waiters: Vec<Waiter>) {
        // Which wakes them.
        drop(waiters);
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        // SAFETY: `new`'s caller allowed it, and a waiter is dropped once.
        unsafe { (self.wake)(self.context) }
    }
}

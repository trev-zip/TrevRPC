//! A client that calls the C ABI from Rust, for tests that need more of the server than a program in C
//! can have.
#![allow(clippy::indexing_slicing, reason = "a test fails by panicking")]

use std::ptr;

use trevrpc_ffi::{
    TrevrpcBytes, TrevrpcChannelOptions, TrevrpcEvent, TrevrpcEventKind, TrevrpcMethod,
    TrevrpcMethodOptions, TrevrpcQueue, TrevrpcResult, TrevrpcRuntime, trevrpc_call_start,
    trevrpc_channel_connect, trevrpc_event_release, trevrpc_method_free, trevrpc_method_new,
    trevrpc_queue_free, trevrpc_queue_new, trevrpc_queue_poll, trevrpc_runtime_free,
    trevrpc_runtime_new,
};

/// A `TrevrpcTransport` each.
pub const QUIC: u32 = 1;
#[allow(dead_code, reason = "some tests use QUIC alone")]
pub const QMUX_TCP: u32 = 2;

pub const fn bytes(text: &[u8]) -> TrevrpcBytes {
    TrevrpcBytes {
        data: text.as_ptr(),
        len: text.len(),
    }
}

/// A queue, which is used from the test's thread and those that block for it.
#[derive(Clone, Copy)]
pub struct Queue(pub *mut TrevrpcQueue);

// SAFETY: any thread may use a queue, and this is freed last.
unsafe impl Send for Queue {}

impl Queue {
    /// Takes the next event, which must come, and returns its kind, status code and message.
    pub async fn next(self) -> (TrevrpcEventKind, u32, Vec<u8>) {
        let (_, kind, code, message) = self.next_with_handle().await;
        (kind, code, message)
    }

    /// As `next`, and the handle of what the event is about first.
    pub async fn next_with_handle(self) -> (u64, TrevrpcEventKind, u32, Vec<u8>) {
        tokio::task::spawn_blocking(move || {
            let queue = self;
            let mut events = Vec::<TrevrpcEvent>::with_capacity(1);
            let mut count = 0;
            // SAFETY: there is room for one event, and the queue is alive.
            let polled = unsafe {
                trevrpc_queue_poll(queue.0, events.as_mut_ptr(), 1, 30_000, &raw mut count)
            };
            assert_eq!(
                (polled, count),
                (TrevrpcResult::Ok, 1),
                "an event should come"
            );
            // SAFETY: the poll wrote it, and what it points to is there until it is released.
            unsafe {
                events.set_len(1);
                let event = &mut events[0];
                let message = if event.message.len == 0 {
                    Vec::new()
                } else {
                    std::slice::from_raw_parts(event.message.data, event.message.len).to_vec()
                };
                let taken = (event.handle, event.kind, event.code, message);
                trevrpc_event_release(event);
                taken
            }
        })
        .await
        .expect("the poll should not panic")
    }

    /// Starts connecting a channel to a server for `localhost` that `roots` signed, with the options
    /// that `set` sets too.
    pub fn connect(
        self,
        url: &str,
        roots: &str,
        set: impl FnOnce(&mut TrevrpcChannelOptions),
    ) -> u64 {
        // SAFETY: zeros are what the options have unless they are set.
        let mut options: TrevrpcChannelOptions = unsafe { std::mem::zeroed() };
        options.url = bytes(url.as_bytes());
        options.server_name = bytes(b"localhost");
        options.root_certificates = bytes(roots.as_bytes());
        set(&mut options);
        let mut channel = 0;
        // SAFETY: the pointers are valid.
        let connecting =
            unsafe { trevrpc_channel_connect(self.0, &raw const options, &raw mut channel) };
        assert_eq!(connecting, TrevrpcResult::Ok);
        channel
    }

    /// Starts a unary call.
    pub fn call(self, channel: u64, method: *const TrevrpcMethod, request: &[u8]) {
        let mut call = 0;
        // SAFETY: the pointers are valid.
        let started = unsafe {
            trevrpc_call_start(
                self.0,
                channel,
                method,
                bytes(request),
                ptr::null(),
                &raw mut call,
            )
        };
        assert_eq!(started, TrevrpcResult::Ok);
    }
}

/// What a test made of the library, to free.
pub struct Made {
    pub queue: Queue,
    runtime: *mut TrevrpcRuntime,
    /// A unary one.
    pub method: *mut TrevrpcMethod,
}

// SAFETY: any thread may free them.
unsafe impl Send for Made {}

impl Made {
    /// A queue, and the unary method at `path`.
    pub fn new(path: &str) -> Self {
        let runtime = trevrpc_runtime_new(1);
        // SAFETY: the runtime was just made.
        let queue = Queue(unsafe { trevrpc_queue_new(runtime) });
        assert!(!queue.0.is_null(), "a queue");
        // SAFETY: zeros are what the options have unless they are set.
        let mut options: TrevrpcMethodOptions = unsafe { std::mem::zeroed() };
        options.path = bytes(path.as_bytes());
        let mut method = ptr::null_mut();
        // SAFETY: the pointers are valid.
        let made = unsafe { trevrpc_method_new(&raw const options, &raw mut method) };
        assert_eq!(made, TrevrpcResult::Ok);
        Self {
            queue,
            runtime,
            method,
        }
    }

    pub async fn free(self) {
        tokio::task::spawn_blocking(move || {
            let made = self;
            // SAFETY: nothing uses them any more.
            unsafe {
                trevrpc_method_free(made.method);
                trevrpc_queue_free(made.queue.0);
                trevrpc_runtime_free(made.runtime);
            }
        })
        .await
        .expect("freeing should not panic");
    }
}

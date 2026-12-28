//! The `TrevRPC` client behind the C ABI that trevrpc-swift runs on.
//!
//! The client runs on tokio's threads, which never run Swift code beyond resuming a continuation:
//! what a Swift task waits for is a `waiter::Waiter`, and what it then takes is a call's state.
//! `ffi` is the ABI, `include/trevrpc_swift.h` its header, and `trevrpc-swift/Sources/TrevRPC/Native`
//! the other half.
#![allow(
    clippy::significant_drop_tightening,
    reason = "locks are held on purpose for a whole change of state"
)]

mod channel;
pub mod ffi;
mod runtime;
mod tls;
mod waiter;

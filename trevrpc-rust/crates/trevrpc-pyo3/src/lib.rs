//! The `TrevRPC` client as `trevrpc._native`, the extension module that trevrpc-py runs on.
//!
//! The client runs on tokio's threads, which never take the GIL. What happens there reaches the
//! asyncio event loop through a `Reactor`: a queue of futures to resolve, and a socket
//! that wakes the loop once for however many are queued. `trevrpc/_call.py` is the other half.
#![allow(
    clippy::needless_pass_by_value,
    clippy::significant_drop_tightening,
    clippy::too_many_arguments,
    reason = "PyO3 passes extracted arguments by value, one call beats building an options object \
              per RPC, and locks are held on purpose for a whole change of state"
)]

mod client;
mod codec;
mod convert;
mod reactor;
mod runtime;
mod stream;
mod tls;

use pyo3::prelude::*;

/// The native half of the `trevrpc` package.
#[pymodule(gil_used = false)]
mod _native {
    #[pymodule_export]
    use crate::client::{Cancel, Client, CompressionSettings, Method, retry_delay};
    #[pymodule_export]
    use crate::reactor::Reactor;
    #[pymodule_export]
    use crate::stream::Stream;
    #[pymodule_export]
    use crate::tls::Session;
}

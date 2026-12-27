//! The `TrevRPC` client and server as an Erlang NIF, on a tokio runtime of their own.
//!
//! No function waits, but those that run on dirty schedulers. What happens later arrives as
//! messages: `{trevrpc, Id, ...}` to the process of call `Id`, and `{trevrpc_nif, ...}` to the
//! processes that own servers and channels. Messages cross as encoded protobuf, copied once each
//! way.

#![expect(
    clippy::needless_pass_by_value,
    reason = "the VM's arguments are decoded into values of their own"
)]

/// The two functions of `trevrpc_nif` that take a message as `$run` does: `$small`, and `$large`, for
/// one whose copy would hold a scheduler up, on a dirty scheduler.
macro_rules! by_size {
    ($small:ident, $large:ident: $run:ident($($argument:ident: [$($kind:tt)*]),*) -> [$($result:tt)*]) => {
        #[rustler::nif]
        fn $small<'a>(env: rustler::Env<'a>, $($argument: $($kind)*),*) -> $($result)* {
            $run(env, $($argument),*)
        }

        #[rustler::nif(schedule = "DirtyCpu")]
        fn $large<'a>(env: rustler::Env<'a>, $($argument: $($kind)*),*) -> $($result)* {
            $run(env, $($argument),*)
        }
    };
}

mod call;
mod client;
mod hooks;
mod http;
mod log;
mod server;
mod term;
mod tls;

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use futures_util::{FutureExt as _, Stream, StreamExt as _};

use tokio::runtime::{Builder, Runtime};
use trevrpc::Status;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// How many batches of messages a call sends its process ahead of the ones it acknowledged.
const BATCHES: usize = 4;
/// The most messages, and about the most bytes, in one batch.
const BATCH_MESSAGES: usize = 64;
const BATCH_BYTES: usize = 256 * 1024;

/// The runtime, which `load` started.
#[expect(clippy::expect_used, reason = "no function runs before load")]
fn runtime() -> &'static Runtime {
    RUNTIME.get().expect("the NIF is loaded")
}

/// An ID no other call has.
fn next_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

/// The time that [`clock`] counts from.
static ANCHOR: OnceLock<Instant> = OnceLock::new();

/// A time on the runtime's clock, in nanoseconds. A process turns it into Erlang's monotonic time
/// with `now`, which it reads next to its own clock: the two run at slightly different rates.
fn clock(time: Instant) -> i64 {
    let anchor = *ANCHOR.get_or_init(Instant::now);
    let nanos =
        |duration: std::time::Duration| i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX);
    match time.checked_duration_since(anchor) {
        Some(after) => nanos(after),
        None => nanos(anchor.saturating_duration_since(time)).saturating_neg(),
    }
}

/// The time now on the runtime's clock.
#[rustler::nif]
fn now() -> i64 {
    clock(Instant::now())
}

/// Waits for the next item of `stream`, and adds it to `batch` with those that are there already, up
/// to the size of a batch. Returns how the stream ended, if it did.
async fn gather<T>(
    stream: &mut (impl Stream<Item = trevrpc::Result<T>> + Unpin),
    size: impl Fn(&T) -> usize,
    batch: &mut Vec<T>,
) -> Option<Result<(), Status>> {
    let mut bytes = 0_usize;
    let mut next = stream.next().await;
    loop {
        match next {
            Some(Ok(item)) => {
                bytes = bytes.saturating_add(size(&item));
                batch.push(item);
            }
            Some(Err(error)) => return Some(Err(error.into_status())),
            None => return Some(Ok(())),
        }
        if batch.len() >= BATCH_MESSAGES || bytes >= BATCH_BYTES {
            return None;
        }
        next = stream.next().now_or_never()?;
    }
}

/// Starts the runtime.
fn load(_env: rustler::Env<'_>, _info: rustler::Term<'_>) -> bool {
    Builder::new_multi_thread()
        .thread_name("trevrpc")
        .enable_all()
        .build()
        .is_ok_and(|runtime| RUNTIME.set(runtime).is_ok())
}

rustler::init!("trevrpc_nif", load = load);

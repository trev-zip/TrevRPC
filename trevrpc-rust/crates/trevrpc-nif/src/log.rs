//! The runtime's log events, which go to Erlang's logger.

use rustler::{Atom, Encoder, LocalPid};
use tokio::sync::mpsc;
use trevrpc_binding::{LogEvent, forward_log, set_log_level};

use crate::runtime;
use crate::term::{atoms, binary, send};

/// Sends the runtime's events up to `level` to the calling process, as `{trevrpc_nif, log, Level,
/// Target, Message, Fields}`. Only the first caller gets them; a later call changes the level.
#[rustler::nif]
fn log_events(env: rustler::Env<'_>, level: u8) -> Atom {
    let pid = env.pid();
    // An event can happen on a scheduler's thread, which cannot send messages as the runtime's threads
    // do, so a task of those sends them.
    let (events, received) = mpsc::unbounded_channel();
    let task = runtime().spawn(forward(pid, received));
    forward_log(move |event| {
        // It fails only once the runtime is gone.
        let _ = events.send(event);
    });
    // Unless this is the first call, nobody has the sender, and the task is done.
    drop(task);
    set_log_level(level);
    atoms::ok()
}

async fn forward(pid: LocalPid, mut events: mpsc::UnboundedReceiver<LogEvent>) {
    while let Some(event) = events.recv().await {
        send(pid, |env| {
            let fields = event
                .fields
                .iter()
                .map(|(name, value)| (binary(env, name.as_bytes()), binary(env, value.as_bytes())))
                .collect::<Vec<_>>();
            (
                atoms::trevrpc_nif(),
                atoms::log(),
                event.level,
                binary(env, event.target.as_bytes()),
                binary(env, event.message.as_bytes()),
                fields,
            )
                .encode(env)
        });
    }
}

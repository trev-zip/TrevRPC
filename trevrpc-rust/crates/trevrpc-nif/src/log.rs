//! The runtime's `tracing` events, which go to Erlang's logger.

use std::fmt::{self, Write as _};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

use rustler::{Atom, Encoder, LocalPid};
use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

use crate::runtime;
use crate::term::{atoms, binary, send};

/// The most verbose level that is forwarded: 0 for none, 1 for errors, up to 4 for debug events.
static LEVEL: AtomicU8 = AtomicU8::new(0);
static EVENTS: OnceLock<mpsc::UnboundedSender<Entry>> = OnceLock::new();

struct Entry {
    level: u8,
    target: &'static str,
    message: String,
    fields: Vec<(&'static str, String)>,
}

const fn number(level: Level) -> u8 {
    match level {
        Level::ERROR => 1,
        Level::WARN => 2,
        Level::INFO => 3,
        Level::DEBUG => 4,
        Level::TRACE => 5,
    }
}

const fn filter(level: u8) -> LevelFilter {
    match level {
        0 => LevelFilter::OFF,
        1 => LevelFilter::ERROR,
        2 => LevelFilter::WARN,
        3 => LevelFilter::INFO,
        _ => LevelFilter::DEBUG,
    }
}

/// Hands every event to a task, since an event can happen on a scheduler's thread, which cannot send
/// messages as the runtime's threads do.
struct Forwarder;

impl Subscriber for Forwarder {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && number(*metadata.level()) <= LEVEL.load(Ordering::Relaxed)
            && metadata.target().starts_with("trevrpc")
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(filter(LEVEL.load(Ordering::Relaxed)))
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut entry = Entry {
            level: number(*event.metadata().level()),
            target: event.metadata().target(),
            message: String::new(),
            fields: Vec::new(),
        };
        event.record(&mut entry);
        if let Some(events) = EVENTS.get() {
            // It fails only once the runtime is gone.
            let _ = events.send(entry);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

impl Visit for Entry {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            value.clone_into(&mut self.message);
        } else {
            self.fields.push((field.name(), value.to_owned()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let mut text = String::new();
        // Writing to a string does not fail.
        let _ = write!(text, "{value:?}");
        self.record_str(field, &text);
    }
}

/// Sends the runtime's events up to `level` to the calling process, as `{trevrpc_nif, log, Level,
/// Target, Message, Fields}`. Only the first caller gets them; a later call changes the level.
#[rustler::nif]
fn log_events(env: rustler::Env<'_>, level: u8) -> Atom {
    let pid = env.pid();
    LEVEL.store(level, Ordering::Relaxed);
    let (events, received) = mpsc::unbounded_channel();
    if EVENTS.set(events).is_ok() {
        runtime().spawn(forward(pid, received));
        // It fails only if the process has a subscriber already, which gets the events then.
        let _ = tracing::subscriber::set_global_default(Forwarder);
    }
    tracing::callsite::rebuild_interest_cache();
    atoms::ok()
}

async fn forward(pid: LocalPid, mut events: mpsc::UnboundedReceiver<Entry>) {
    while let Some(entry) = events.recv().await {
        send(pid, |env| {
            let fields = entry
                .fields
                .iter()
                .map(|(name, value)| (binary(env, name.as_bytes()), binary(env, value.as_bytes())))
                .collect::<Vec<_>>();
            (
                atoms::trevrpc_nif(),
                atoms::log(),
                entry.level,
                binary(env, entry.target.as_bytes()),
                binary(env, entry.message.as_bytes()),
                fields,
            )
                .encode(env)
        });
    }
}

//! The runtime's `tracing` events, for the log of the other language: the trouble that no call can
//! report, such as connections that a server turns away, and what becomes of each connection.
//!
//! They are the process's, whatever client or server they come from, as the runtime is. Those that are
//! more verbose than the level cost next to nothing: `tracing` skips them where they would happen.

use std::fmt::{self, Write as _};
use std::sync::Once;
use std::sync::atomic::{AtomicU8, Ordering};

use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

/// The most bytes of a message, and of a field. Clients choose what is in some, such as the method they
/// called.
const MOST_TEXT: usize = 4096;

/// The most verbose level that is forwarded.
static LEVEL: AtomicU8 = AtomicU8::new(0);

/// Something that happened in the runtime.
#[derive(Debug)]
pub struct LogEvent {
    /// How bad it is: 1 for an error, 2 for a warning, 3 for information and 4 for a debug event.
    pub level: u8,
    /// Where in the runtime it happened, such as `trevrpc::connections`.
    pub target: &'static str,
    pub message: String,
    /// What the message is about, as text.
    pub fields: Vec<(&'static str, String)>,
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

/// Hands every event to `F`.
struct Forwarder<F>(F);

impl<F: Fn(LogEvent) + Send + Sync + 'static> Subscriber for Forwarder<F> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && *metadata.level() <= filter(LEVEL.load(Ordering::Relaxed))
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
        let mut entry = LogEvent {
            level: number(*event.metadata().level()),
            target: event.metadata().target(),
            message: String::new(),
            fields: Vec::new(),
        };
        event.record(&mut entry);
        (self.0)(entry);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

impl Visit for LogEvent {
    fn record_str(&mut self, field: &Field, value: &str) {
        let value = value
            .get(..value.floor_char_boundary(MOST_TEXT))
            .unwrap_or_default()
            .to_owned();
        if field.name() == "message" {
            self.message = value;
        } else {
            self.fields.push((field.name(), value));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let mut text = String::new();
        // Writing to a string does not fail.
        let _ = write!(text, "{value:?}");
        self.record_str(field, &text);
    }
}

/// Sets the most verbose level of the events that are forwarded: 0 for none, 1 for errors, up to 4 for
/// debug events.
pub fn set_log_level(level: u8) {
    LEVEL.store(level, Ordering::Relaxed);
    tracing::callsite::rebuild_interest_cache();
}

/// Has the runtime's events go to `forward`, once [`set_log_level`] asks for any. Only the first call
/// does something. `forward` runs on whichever thread the event happens, perhaps one of the other
/// language's while it calls into the runtime, so it only queues it.
pub fn forward_log(forward: impl Fn(LogEvent) + Send + Sync + 'static) {
    static FORWARDED: Once = Once::new();
    FORWARDED.call_once(|| {
        // It fails only if the process has a subscriber already, which gets the events then.
        let _ = tracing::subscriber::set_global_default(Forwarder(forward));
    });
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    // One test, as the level is the process's.
    #[test]
    fn events_up_to_the_level_are_forwarded() {
        let (events, received) = mpsc::channel();
        let forwarder = Forwarder(move |event| events.send(event).expect("a receiver"));
        let happen = || {
            let _span = tracing::error_span!(target: "trevrpc::server", "a span").entered();
            tracing::error!(target: "trevrpc::server", "error");
            tracing::warn!(target: "trevrpc::tcp", error = %"bad\nheader", port = 80, "warning {}", 1);
            tracing::info!(target: "trevrpc::server", "info");
            tracing::debug!(target: "trevrpc::connections", peer = ?Some(1), "debug");
            tracing::trace!(target: "trevrpc::server", "trace");
            tracing::error!(target: "quinn", "of a dependency");
        };
        let expected = [
            (1, "trevrpc::server", "error", vec![]),
            (
                2,
                "trevrpc::tcp",
                "warning 1",
                vec![("error", "bad\nheader"), ("port", "80")],
            ),
            (3, "trevrpc::server", "info", vec![]),
            (
                4,
                "trevrpc::connections",
                "debug",
                vec![("peer", "Some(1)")],
            ),
        ];
        tracing::subscriber::with_default(forwarder, || {
            // Up and down again, as a level can change while the runtime runs.
            for level in [0, 2, 4, 3, 1, 0] {
                set_log_level(level);
                happen();
                let events: Vec<_> = received.try_iter().collect();
                assert_eq!(events.len(), usize::from(level));
                for (event, (level, target, message, fields)) in events.iter().zip(&expected) {
                    assert_eq!((event.level, event.target), (*level, *target));
                    assert_eq!(event.message, *message);
                    let seen = event
                        .fields
                        .iter()
                        .map(|(name, value)| (*name, value.as_str()));
                    assert!(seen.eq(fields.iter().copied()), "{event:?}");
                }
            }

            // Cut between characters.
            set_log_level(1);
            let method = "ü".repeat(MOST_TEXT);
            tracing::error!(target: "trevrpc::server", x = 1, method, "error");
            let event = received.try_recv().expect("an event");
            let (_, method) = event.fields.last().expect("a field");
            assert_eq!(method.len(), MOST_TEXT);
            set_log_level(0);
        });
    }
}

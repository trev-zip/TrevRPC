//! The idle timeout of one direction of a streaming call.

use std::time::Duration;

use tokio::time::Instant;

/// How long whoever reads a stream has waited for its next item, which has a limit. The time runs
/// only while they wait, and their waits for one item add up.
///
/// Whoever polls the stream is taken to wait for it, unless a wrapper that reads ahead of them says
/// otherwise with [`Self::set_awaited`].
pub struct IdleTime {
    timeout: Option<Duration>,
    awaited: bool,
    /// When it runs out, once the stream had nothing for who waits.
    at: Option<Instant>,
    /// What was left of it when they stopped waiting.
    left: Option<Duration>,
}

impl IdleTime {
    pub const fn new(timeout: Option<Duration>) -> Self {
        Self {
            timeout,
            awaited: true,
            at: None,
            left: None,
        }
    }

    /// Says whether somebody waits for the stream, and returns whether that changed.
    pub fn set_awaited(&mut self, awaited: bool) -> bool {
        if self.awaited == awaited {
            return false;
        }
        self.awaited = awaited;
        if let Some(at) = self.at.take() {
            self.left = Some(at.saturating_duration_since(Instant::now()));
        }
        true
    }

    /// The stream yielded an item, so the time starts over.
    pub const fn restart(&mut self) {
        self.at = None;
        self.left = None;
    }

    /// When the time runs out for a stream that has nothing now, if somebody waits for it. It starts
    /// here, if it does not run already.
    pub fn runs_out(&mut self) -> Option<Instant> {
        if self.awaited && self.at.is_none() {
            let left = self.left.take().or(self.timeout)?;
            self.at = Instant::now().checked_add(left);
        }
        self.at
    }
}

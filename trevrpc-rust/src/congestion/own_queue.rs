//! Keeps a connection from filling a deep queue that is its own, on top of a controller that grows
//! its window until packets are lost.
//!
//! In front of a slow link with a deep queue, nothing is lost for seconds, and all that the window
//! grows by meanwhile is the time every message waits in the queue. [`OwnQueue`] caps the window
//! once round trips are long enough to tell that a queue stands somewhere on the path.
//!
//! A long round trip does not say whose queue it is, though. Next to a download that fills the
//! link's queue anyway, a sender that holds back only gives up its share, and when the queue is on
//! the way back, or the path became longer, holding back does not help at all. So each cut of the
//! cap is an experiment: it compares the round trip of the last packet sent before the cut with
//! that of the first one sent after it. If the queue is the connection's own, the round trip falls
//! by as much as the cap was cut. If not, [`OwnQueue`] lifts the cap, which leaves the wrapped
//! controller as it was, and tries again some seconds later.
//!
//! An experiment must not change what it measures. Quinn keeps a connection's acknowledgements back
//! while the window keeps its data back, so a cut that stops the sender for a while also stops its
//! peer, whose queue then shortens. The cap therefore comes down while the sender goes on at half
//! its rate, and the two ends of a connection do not start experimenting at the same time.

use std::time::{Duration, Instant};

use super::Side;

/// How long round trips may be without counting as a queue, besides twice the shortest one. It
/// covers delayed acknowledgements and the jitter of wireless links.
const ALLOWED_QUEUE: Duration = Duration::from_millis(100);
/// How many round trips in a row have to be long before a client's cut, so that a burst's queue is
/// left to drain on its own.
const CLIENT_PATIENCE: u32 = 2;
/// The same for the first cut of a server. The two ends of a connection share its round trip, and an
/// experiment of one spoils that of the other, so the server gives the client the time to shorten
/// the queue on its side. A client that never does, because it only reacts to loss, needs answers
/// for all it sends, and by then the server's window has grown to what those take.
const SERVER_PATIENCE: u32 = 5;
/// The part of what is in flight that a cut leaves at least, in percent: little is lost if the
/// queue turns out to be someone else's.
const FIRST_CUT: u64 = 75;
/// The same for the cuts after one that proved the queue to be the connection's own.
const NEXT_CUT: u64 = 50;
/// How much of a cut has to show in the round trip, in percent, to prove the queue to be the
/// connection's own.
const PROOF: u64 = 90;
/// How much a cap that is used up grows by in each round trip that is short enough, in percent.
const GROWTH: u64 = 25;
/// The least a cap allows, in full-size packets: enough for the peer to acknowledge without delay.
const MIN_PACKETS: u64 = 4;
/// How many full-size packets of a cap may be free while it still counts as used up.
const SPARE_PACKETS: u64 = 3;
/// How long the best delivery rate counts, at least; at most twice as long. The capacity of a
/// cellular link changes from one tenth of a second to the next, and a cap that follows it down is
/// in the way when it comes back.
const RATE_MEMORY: Duration = Duration::from_secs(4);
/// How long the cap stays lifted after an experiment that failed, doubled with each further one in
/// a row up to [`MAX_DOUBLINGS`] times.
const LIFTED: Duration = Duration::from_secs(1);
const MAX_DOUBLINGS: u32 = 3;

/// What a connection has in flight, in bytes.
#[derive(Clone, Copy)]
pub(super) struct Flight {
    pub(super) now: u64,
    /// The most there was in the last two round trips.
    pub(super) peak: u64,
    /// What the wrapped controller allows.
    pub(super) window: u64,
    /// The size of a full packet.
    pub(super) mtu: u64,
}

/// The cap on a connection's window; see the [module](self).
#[derive(Clone)]
pub(super) struct OwnQueue {
    /// How many round trips in a row have to be long before an experiment.
    patience: u32,
    state: State,
    /// The bytes acknowledged so far.
    delivered: u64,
    round: Option<Round>,
    /// When the newest packet was sent of those that the batch of acknowledgements has so far.
    newest: Option<Instant>,
    /// The shortest round trip of the connection.
    shortest: Duration,
    /// The most that was wanted in flight since `since`, and in the [`RATE_MEMORY`] before that.
    wanted: [u64; 2],
    since: Option<Instant>,
    /// How many round trips in a row were long.
    long_rounds: u32,
    /// How many experiments in a row failed.
    failures: u32,
}

/// From when a packet is sent until it, or a later one, is acknowledged.
#[derive(Clone, Copy)]
struct Round {
    start: Instant,
    /// [`OwnQueue::delivered`] at the start.
    delivered: u64,
    /// The round trip of a packet sent since the start, once one is acknowledged.
    trip: Option<Duration>,
}

#[derive(Clone, Copy)]
enum State {
    /// No queue stands: there is no cap.
    Open,
    /// There is a cap.
    Capped {
        cap: u64,
        /// The experiment that is under way.
        cut: Option<Cut>,
    },
    /// The queue is not the connection's own. The cap grows quickly until it no longer matters,
    /// and is then `None`.
    Lifted { until: Instant, cap: Option<u64> },
}

/// A cut of the cap.
#[derive(Clone, Copy)]
struct Cut {
    at: Instant,
    /// [`OwnQueue::delivered`] then.
    delivered: u64,
    /// Whether the cap has come down to `to`.
    done: bool,
    /// What was in flight then, and the cap it was cut to.
    from: u64,
    to: u64,
    /// The round trip of the last packet sent before the cut.
    before: Option<Duration>,
    /// Whether an earlier cut proved the queue to be the connection's own.
    proven: bool,
}

impl Cut {
    /// The cap on its way down to `to`, once `delivered` bytes are acknowledged: for every two of
    /// them one more may be sent, as after a loss in RFC 6937.
    fn cap(&self, delivered: u64) -> u64 {
        let since = delivered.saturating_sub(self.delivered);
        self.from.saturating_sub(since / 2).max(self.to)
    }

    /// Whether a round trip of `after`, for a packet sent after the cut, shows that the queue is
    /// not the connection's own. Its own queue shortens with what is in flight, in proportion.
    fn failed(&self, after: Duration) -> bool {
        self.before.is_some_and(|before| {
            let expected = before.saturating_sub(scale_time(before, self.to, self.from));
            after > before.saturating_sub(scale_time(expected, PROOF, 100))
        })
    }
}

impl OwnQueue {
    pub(super) fn new(side: Side) -> Self {
        Self {
            patience: match side {
                Side::Client => CLIENT_PATIENCE,
                Side::Server => SERVER_PATIENCE,
            },
            state: State::Open,
            delivered: 0,
            round: None,
            newest: None,
            shortest: Duration::ZERO,
            wanted: [0; 2],
            since: None,
            long_rounds: 0,
            failures: 0,
        }
    }

    /// The most bytes that may be in flight, or `None` if the wrapped controller alone decides.
    pub(super) fn cap(&self) -> Option<u64> {
        match self.state {
            State::Open => None,
            State::Capped { cap, cut } => Some(cut.map_or(cap, |cut| cut.cap(self.delivered))),
            State::Lifted { cap, .. } => cap,
        }
    }

    /// Whether the wrapped controller must not grow its `window`, because the cap keeps the
    /// connection from using what it allows. It may during the first experiment, so that one that
    /// fails costs little.
    pub(super) fn holds_back(&self, window: u64) -> bool {
        let unproven = matches!(self.state, State::Capped { cut: Some(cut), .. } if !cut.proven);
        !unproven && self.cap().is_some_and(|cap| cap < window)
    }

    /// Records that packets were sent.
    pub(super) fn on_sent(&mut self, now: Instant) {
        self.round.get_or_insert(Round {
            start: now,
            delivered: self.delivered,
            trip: None,
        });
    }

    /// Records that a packet of `bytes` was acknowledged. `shortest` is the shortest round trip of
    /// the connection.
    pub(super) fn on_ack(&mut self, sent: Instant, bytes: u64, shortest: Duration) {
        self.delivered = self.delivered.saturating_add(bytes);
        self.shortest = shortest;
        self.newest = self.newest.max(Some(sent));
    }

    /// Takes the round trip of a batch of acknowledgements: that of its newest packet, as RFC 9002
    /// does. The others also waited for the acknowledgement to be sent.
    fn measure(&mut self, now: Instant) {
        let Some(sent) = self.newest.take() else {
            return;
        };
        let trip = now.saturating_duration_since(sent);
        if let State::Capped { cut: Some(cut), .. } = &mut self.state
            && sent <= cut.at
        {
            cut.before = Some(trip);
        } else if let Some(round) = &mut self.round
            && sent >= round.start
        {
            round.trip = Some(trip);
        }
    }

    /// Ends a batch of acknowledgements, after which there is `flight`. Only this changes the cap.
    pub(super) fn on_end_acks(&mut self, now: Instant, flight: Flight) {
        self.measure(now);
        if let State::Capped { cut: Some(cut), .. } = &mut self.state
            && !cut.done
        {
            // What tells is the round trip of what is sent from here on.
            cut.done = cut.cap(self.delivered) <= cut.to;
            self.round = None;
            return;
        }
        let Some(round) = self.round else { return };
        let Some(trip) = round.trip else { return };
        self.round = None;
        let target = self
            .shortest
            .saturating_mul(2)
            .saturating_add(ALLOWED_QUEUE);
        // What would be in flight at the rate of this round if round trips took the target. The
        // round can be longer than the round trip: it starts with whatever is sent, and a sender
        // that is held back still sends acknowledgements, which are not acknowledged themselves.
        let wanted = scale(
            self.delivered.saturating_sub(round.delivered),
            nanos(target),
            nanos(now.saturating_duration_since(round.start)),
        )
        .max(flight.mtu.saturating_mul(MIN_PACKETS));
        let wanted = self.remember(now, wanted);

        // The cap settles between the target and this.
        self.state = if trip <= scale_time(target, 125, 100) {
            self.long_rounds = 0;
            self.failures = 0;
            self.after_short_round(wanted, flight)
        } else {
            self.long_rounds = self.long_rounds.saturating_add(1);
            self.after_long_round(now, trip, wanted, flight)
        };
    }

    /// The most that was `wanted` lately, which is what the best delivery rate asks for.
    fn remember(&mut self, now: Instant, wanted: u64) -> u64 {
        let since = *self.since.get_or_insert(now);
        let age = now.saturating_duration_since(since);
        let [latest, before] = self.wanted;
        if age >= RATE_MEMORY {
            // Nothing is left to remember after a pause.
            let before = if age < RATE_MEMORY.saturating_mul(2) {
                latest
            } else {
                0
            };
            self.wanted = [wanted, before];
            self.since = Some(now);
        } else {
            self.wanted = [latest.max(wanted), before];
        }
        self.wanted.into_iter().max().unwrap_or(wanted)
    }

    fn after_short_round(&self, wanted: u64, flight: Flight) -> State {
        let spare = flight.mtu.saturating_mul(SPARE_PACKETS);
        let cap = match self.state {
            State::Capped { cap, .. } if flight.peak.saturating_add(spare) >= cap => cap
                .max(wanted)
                .saturating_add(scale(cap, GROWTH.into(), 100)),
            State::Capped { cap, .. } | State::Lifted { cap: Some(cap), .. } => cap,
            State::Open | State::Lifted { cap: None, .. } => return State::Open,
        };
        if cap < flight.window {
            State::Capped { cap, cut: None }
        } else {
            State::Open
        }
    }

    fn after_long_round(
        &mut self,
        now: Instant,
        trip: Duration,
        wanted: u64,
        flight: Flight,
    ) -> State {
        // Cuts the cap to what is wanted, but leaves `percent` of what is in flight.
        let delivered = self.delivered;
        let cut = |percent: u64, proven: bool| {
            let cap = wanted.max(scale(flight.now, percent.into(), 100));
            State::Capped {
                cap,
                cut: (cap < flight.now).then_some(Cut {
                    at: now,
                    delivered,
                    done: false,
                    from: flight.now,
                    to: cap,
                    before: None,
                    proven,
                }),
            }
        };
        // A sender that leaves half of what it may send unused does not make the queue, and what it
        // has in flight says nothing about what it needs. Such as one that answers each message:
        // while its peer fills the way there, its acknowledgements wait behind that.
        let idle = |allowed: u64| flight.peak < allowed / 2;
        let patient = self.long_rounds >= self.patience;
        match self.state {
            State::Open if !patient || idle(flight.window) => State::Open,
            State::Capped { cap, .. } if idle(cap) => State::Capped { cap, cut: None },
            State::Capped { cut: Some(cut), .. } if cut.failed(trip) => {
                let doublings = self.failures.min(MAX_DOUBLINGS);
                self.failures = self.failures.saturating_add(1);
                // The other end had its time before the first experiment.
                self.long_rounds = self.patience.saturating_sub(CLIENT_PATIENCE);
                let lifted = LIFTED.saturating_mul(1_u32.wrapping_shl(doublings));
                State::Lifted {
                    until: now.checked_add(lifted).unwrap_or(now),
                    cap: Some(cut.from).filter(|&cap| cut.proven && !fills(cap, flight)),
                }
            }
            State::Capped { cut: Some(_), .. } => cut(NEXT_CUT, true),
            State::Lifted { until, cap } if now < until || !patient || idle(flight.window) => {
                State::Lifted {
                    until,
                    cap: cap
                        .map(|cap| cap.saturating_mul(2))
                        .filter(|&cap| cap < flight.window),
                }
            }
            State::Open | State::Capped { cut: None, .. } | State::Lifted { .. } => {
                cut(FIRST_CUT, false)
            }
        }
    }
}

/// Whether `cap` allows about as much as the wrapped controller does.
fn fills(cap: u64, flight: Flight) -> bool {
    cap.saturating_add(flight.mtu.saturating_mul(MIN_PACKETS)) >= flight.window
}

fn nanos(duration: Duration) -> u128 {
    duration.as_nanos()
}

/// `value * numerator / denominator`, or `value` if the denominator is zero.
fn scale(value: u64, numerator: u128, denominator: u128) -> u64 {
    u128::from(value)
        .saturating_mul(numerator)
        .checked_div(denominator)
        .map_or(value, |scaled| u64::try_from(scaled).unwrap_or(u64::MAX))
}

/// The same for a duration.
fn scale_time(duration: Duration, numerator: u64, denominator: u64) -> Duration {
    let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(scale(nanos, numerator.into(), denominator.into()))
}

#[cfg(test)]
mod tests;

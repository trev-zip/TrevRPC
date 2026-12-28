//! Congestion control for the QUIC connections this crate configures: Quinn's Cubic, except that a
//! sender that recently used much of its window counts as limited by it.
//!
//! Cubic grows the window only while the window limits the sender, and Quinn counts a sender as
//! limited only when the window blocked the last packet it wanted to send. A paced sender, such as
//! one sending datagram messages for real-time traffic, almost always empties its queue before the
//! window fills, so its window never grows past what it has in flight: every loss then cuts the
//! window below that, and the next packets wait a round trip for acknowledgements. On a 20 ms
//! round trip with 1% loss that delayed one message in ten by a round trip.
//!
//! As RFC 7661 does for TCP, this counts the window as used while the most the sender had in
//! flight in the last two round trips reaches half of it, and, like quic-go, while it comes
//! within [`HEADROOM_PACKETS`] of it. The window then grows to about twice the sender's bursts,
//! so a loss's cut leaves it room for the next one. Bulk senders, which fill the window anyway,
//! see no change.
//!
//! Cubic also grows the window until packets are lost, which on a slow link with a deep queue takes
//! seconds, and every message then waits as long in that queue. [`OwnQueue`] caps the window before
//! that, unless the queue is not the connection's own.
//!
//! It also learns, with every acknowledgement, whether quinn had sent everything it was given,
//! which quinn tells no one else. [`Progress`] passes that on to the message streams, whose writer
//! keeps a message to itself, where it can still be abandoned, until then (see
//! [`crate::message_flow`]).

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quinn::RttEstimator;
use quinn::congestion::{Controller, ControllerFactory, ControllerMetrics, CubicConfig};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use self::own_queue::{Flight, OwnQueue};

mod own_queue;

/// How many full-size packets of room in the window still count as being limited by it: quic-go's
/// maximum burst.
const HEADROOM_PACKETS: u64 = 3;

/// Which end of the connection a controller is for.
#[derive(Clone, Copy, Debug)]
pub enum Side {
    Client,
    Server,
}

/// The controller factory of every QUIC connection this crate configures.
pub fn factory(side: Side) -> Arc<dyn ControllerFactory + Send + Sync> {
    Arc::new(HeadroomFactory {
        inner: Arc::new(CubicConfig::default()),
        side,
    })
}

/// What a connection's controller tells those who write message streams on it, without a lock or
/// a clone of the controller, which is all that quinn hands out.
#[derive(Debug, Default)]
pub(crate) struct Progress {
    /// The congestion window, in bytes.
    window: AtomicU64,
    /// As of the last acknowledgements, quinn had sent everything it was given, and the window has
    /// room for another packet.
    drained: AtomicBool,
    /// A message stream was handed to quinn, which has sent nothing since.
    handed: AtomicBool,
    /// A writer has [`Self::claim`]ed the room, and has neither used it nor given it back.
    claimed: AtomicBool,
    /// Wakes one writer that waits, when acknowledgements leave the connection drained.
    room: Notify,
}

impl Progress {
    /// The congestion window, as of the last acknowledgements or losses. One that differs from the
    /// connection's is of a controller that the connection no longer uses, as after its peer
    /// moved to another address.
    pub(crate) fn window(&self) -> u64 {
        self.window.load(Ordering::Acquire)
    }

    /// Records that a message stream is about to be written: the connection does not count as
    /// drained until acknowledgements after it say so.
    pub(crate) fn handing(&self) {
        self.handed.store(true, Ordering::Release);
    }

    /// Takes the connection's room for one message, if it is drained: of the writers that wait,
    /// one goes, and the others when acknowledgements leave it drained again. The writer either
    /// calls [`Self::handing_claimed`] or gives the room back with [`Self::release`]. Until then
    /// what the connection sends of its own does not count as the message.
    ///
    /// Only message streams count as handed over at once. What else the connection was given since
    /// the last acknowledgements, on the calls' streams or in datagrams, may still wait in quinn's
    /// buffers.
    pub(crate) fn claim(&self) -> bool {
        // Looked at first, so that a writer that finds no room never keeps another from it.
        if !self.has_room() || self.claimed.swap(true, Ordering::AcqRel) {
            return false;
        }
        // The writer that had claimed the room may have used it in between.
        let room = self.has_room();
        if !room {
            self.release();
        }
        room
    }

    fn has_room(&self) -> bool {
        // In the opposite order of `Headroom::on_sent`, which stores `drained` before it clears
        // `handed`: whoever sees a message as sent also sees that the connection is not drained.
        !self.handed.load(Ordering::Acquire) && self.drained.load(Ordering::Acquire)
    }

    /// Does what [`Self::handing`] does for the message that the room was claimed for.
    pub(crate) fn handing_claimed(&self) {
        self.handing();
        self.claimed.store(false, Ordering::Release);
    }

    /// Gives back the room of a [`Self::claim`] whose message was dropped before it was written.
    pub(crate) fn release(&self) {
        self.claimed.store(false, Ordering::Release);
        self.pass_on();
    }

    /// Wakes the next writer that waits, for one that may have been woken in its place and has
    /// nothing to write. It leaves the room to whoever claimed it, and a writer that is woken for
    /// nothing waits again.
    pub(crate) fn pass_on(&self) {
        self.room.notify_one();
    }

    /// Resolves when the connection may have room to [`Self::claim`].
    pub(crate) fn room(&self) -> Notified<'_> {
        self.room.notified()
    }
}

/// What the controller of `connection` tells, or `None` if it is not one of [`factory`]'s. This
/// clones the controller, so its result is to be kept.
pub(crate) fn progress(connection: &quinn::Connection) -> Option<Arc<Progress>> {
    let headroom = connection
        .congestion_state()
        .into_any()
        .downcast::<Headroom>()
        .ok()?;
    Some(headroom.progress)
}

struct HeadroomFactory {
    inner: Arc<CubicConfig>,
    side: Side,
}

impl ControllerFactory for HeadroomFactory {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        let controller = Headroom {
            inner: Arc::clone(&self.inner).build(now, current_mtu),
            in_flight: 0,
            peak: 0,
            peak_at: now,
            rtt: Duration::ZERO,
            mtu: u64::from(current_mtu),
            own_queue: OwnQueue::new(self.side),
            drained: false,
            progress: Arc::default(),
        };
        controller.publish();
        Box::new(controller)
    }
}

/// Wraps a controller so that a sender that recently used much of its window is not
/// application-limited.
///
/// It passes on what Cubic takes. The other methods of [`Controller`], about single packets and
/// about pacing, have defaults, so a controller that needs them, such as `BBRv3`, does not work in
/// here until they are passed on too.
struct Headroom {
    inner: Box<dyn Controller>,
    /// The bytes in flight as of the last acknowledgements, plus those sent and minus those acked
    /// or lost since. Quinn reports the exact figure after every batch of acknowledgements.
    in_flight: u64,
    /// The most bytes in flight within the last two round trips, and when that was.
    peak: u64,
    peak_at: Instant,
    /// The smoothed round trip, as of the last acknowledgement.
    rtt: Duration,
    mtu: u64,
    own_queue: OwnQueue,
    /// As of the last acknowledgements, quinn had sent everything it was given, and neither the
    /// window nor the pacer held anything back.
    drained: bool,
    progress: Arc<Progress>,
}

impl Headroom {
    /// Tells the message streams' writers the window and whether the connection is drained, and
    /// returns the latter.
    fn publish(&self) -> bool {
        let window = self.window();
        // Quinn holds back a packet that would fill the window.
        let drained = self.drained && self.in_flight.saturating_add(self.mtu) < window;
        self.progress.window.store(window, Ordering::Release);
        self.progress.drained.store(drained, Ordering::Release);
        drained
    }

    /// Whether the sender counts as application-limited: Quinn says it is, and the most it had in
    /// flight recently left more than half the window, and more than [`HEADROOM_PACKETS`], free. So
    /// does one that [`OwnQueue`] holds back: it does not use what the window already allows.
    fn app_limited(&self, app_limited: bool) -> bool {
        let window = self.inner.window();
        if self.own_queue.holds_back(window) {
            return true;
        }
        let room = window.saturating_sub(self.peak.max(self.in_flight));
        app_limited && room > self.mtu.saturating_mul(HEADROOM_PACKETS) && room > window / 2
    }
}

impl Controller for Headroom {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        self.in_flight = self.in_flight.saturating_add(bytes);
        let stale = now.saturating_duration_since(self.peak_at) > self.rtt.saturating_mul(2);
        if stale || self.in_flight >= self.peak {
            self.peak = self.in_flight;
            self.peak_at = now;
        }
        // What was handed over is on its way, and may not have gone whole: the next
        // acknowledgements tell.
        let handed = self.progress.handed.load(Ordering::Acquire);
        self.drained &= !handed;
        self.own_queue.on_sent(now);
        self.inner.on_sent(now, bytes, last_packet_number);
        self.publish();
        // After `drained`: see `Progress::has_room`.
        if handed {
            self.progress.handed.store(false, Ordering::Release);
        }
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        self.rtt = rtt.get();
        let app_limited = self.app_limited(app_limited);
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
        self.own_queue.on_ack(sent, bytes, rtt.min());
        self.in_flight = self.in_flight.saturating_sub(bytes);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        self.in_flight = in_flight;
        self.drained = app_limited;
        let app_limited = self.app_limited(app_limited);
        self.inner
            .on_end_acks(now, in_flight, app_limited, largest_packet_num_acked);
        self.own_queue.on_end_acks(
            now,
            Flight {
                now: in_flight,
                peak: self.peak,
                window: self.inner.window(),
                mtu: self.mtu,
            },
        );
        // Nothing else makes a connection drained, so nothing else has to wake a writer.
        if self.publish() {
            self.progress.room.notify_one();
        }
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        is_ecn: bool,
        lost_bytes: u64,
    ) {
        self.in_flight = self.in_flight.saturating_sub(lost_bytes);
        // What was lost waits to be sent again.
        self.drained &= lost_bytes == 0;
        self.inner
            .on_congestion_event(now, sent, is_persistent_congestion, is_ecn, lost_bytes);
        self.publish();
    }

    fn on_spurious_congestion_event(&mut self) {
        // Everything that counted as lost arrived after all: Cubic takes its window back.
        self.inner.on_spurious_congestion_event();
        self.publish();
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.mtu = u64::from(new_mtu);
        self.inner.on_mtu_update(new_mtu);
        self.publish();
    }

    fn window(&self) -> u64 {
        let window = self.inner.window();
        self.own_queue.cap().map_or(window, |cap| cap.min(window))
    }

    fn metrics(&self) -> ControllerMetrics {
        let mut metrics = self.inner.metrics();
        metrics.congestion_window = self.window();
        metrics
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            in_flight: self.in_flight,
            peak: self.peak,
            peak_at: self.peak_at,
            rtt: self.rtt,
            mtu: self.mtu,
            own_queue: self.own_queue.clone(),
            drained: self.drained,
            progress: Arc::clone(&self.progress),
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A controller with a fixed window that records what it is told.
    #[derive(Clone)]
    struct Fixed {
        window: u64,
        app_limited: Arc<std::sync::Mutex<Vec<bool>>>,
    }

    impl Controller for Fixed {
        fn on_end_acks(&mut self, _: Instant, _: u64, app_limited: bool, _: Option<u64>) {
            self.app_limited.lock().unwrap().push(app_limited);
        }

        fn on_congestion_event(&mut self, _: Instant, _: Instant, _: bool, _: bool, _: u64) {}

        fn on_mtu_update(&mut self, _: u16) {}

        fn window(&self) -> u64 {
            self.window
        }

        fn clone_box(&self) -> Box<dyn Controller> {
            Box::new(self.clone())
        }

        fn initial_window(&self) -> u64 {
            self.window
        }

        fn into_any(self: Box<Self>) -> Box<dyn Any> {
            self
        }
    }

    const MTU: u64 = 1200;

    fn headroom(window: u64, now: Instant) -> (Headroom, Arc<std::sync::Mutex<Vec<bool>>>) {
        let app_limited = Arc::default();
        let inner = Fixed {
            window,
            app_limited: Arc::clone(&app_limited),
        };
        let controller = Headroom {
            inner: Box::new(inner),
            in_flight: 0,
            peak: 0,
            peak_at: now,
            rtt: Duration::from_millis(20),
            mtu: MTU,
            own_queue: OwnQueue::new(Side::Client),
            drained: false,
            progress: Arc::default(),
        };
        (controller, app_limited)
    }

    #[test]
    fn a_sender_that_used_half_the_window_is_limited_by_it() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        controller.on_sent(now, 9 * MTU, 0);
        assert!(controller.app_limited(true));
        controller.on_sent(now, MTU, 1);
        assert!(!controller.app_limited(true));
        // Quinn's own verdict that the window blocked the sender stands.
        controller.on_end_acks(now, 0, false, None);
        assert!(!controller.app_limited(false));
    }

    #[test]
    fn a_sender_within_three_packets_of_a_small_window_is_limited_by_it() {
        let now = Instant::now();
        let (mut controller, _) = headroom(6 * MTU, now);
        controller.on_sent(now, 2 * MTU, 0);
        assert!(controller.app_limited(true));
        controller.on_sent(now, MTU, 1);
        assert!(!controller.app_limited(true));
    }

    #[test]
    fn a_burst_counts_until_two_round_trips_have_passed() {
        let now = Instant::now();
        let (mut controller, recorded) = headroom(20 * MTU, now);
        controller.on_sent(now, 12 * MTU, 0);
        // Acknowledged: nothing is in flight, but the burst was recent.
        controller.on_end_acks(now, 0, true, Some(0));
        assert!(!controller.app_limited(true));
        let later = now + Duration::from_millis(50);
        controller.on_sent(later, MTU, 1);
        assert!(controller.app_limited(true));
        assert_eq!(*recorded.lock().unwrap(), [false]);
    }

    #[test]
    fn losses_leave_the_flight() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        controller.on_sent(now, 12 * MTU, 0);
        controller.on_congestion_event(now, now, false, false, 12 * MTU);
        assert_eq!(controller.in_flight, 0);
    }

    /// Acknowledgements that leave `in_flight` bytes, `app_limited` as quinn's last transmit was.
    fn acknowledge(controller: &mut Headroom, in_flight: u64, app_limited: bool) {
        controller.on_end_acks(Instant::now(), in_flight, app_limited, Some(0));
    }

    fn drained(controller: &Headroom) -> bool {
        controller.progress.drained.load(Ordering::Acquire)
            && !controller.progress.handed.load(Ordering::Acquire)
    }

    #[test]
    fn a_connection_is_drained_once_quinn_had_nothing_left_to_send() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        assert!(!drained(&controller));
        // The window or the pacer held something back when the acknowledgements arrived.
        acknowledge(&mut controller, 5 * MTU, false);
        assert!(!drained(&controller));
        acknowledge(&mut controller, 2 * MTU, true);
        assert!(drained(&controller));
        // Probes and acknowledgements that it sends of its own leave it drained.
        controller.on_sent(now, MTU, 1);
        assert!(drained(&controller));
        // They may leave no room for another packet, though.
        controller.on_sent(now, 16 * MTU, 2);
        assert!(!drained(&controller));
        assert_eq!(controller.progress.window(), 20 * MTU);
    }

    #[test]
    fn a_connection_that_was_handed_a_message_is_not_drained_until_acknowledgements_say_so() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        acknowledge(&mut controller, 0, true);
        controller.progress.handing();
        assert!(!drained(&controller));
        // Acknowledgements of what went before it do not tell.
        acknowledge(&mut controller, 0, true);
        assert!(!drained(&controller));
        // Quinn sent some of it: whether it sent all, the acknowledgement before cannot tell.
        controller.on_sent(now, 10 * MTU, 1);
        assert!(!drained(&controller));
        acknowledge(&mut controller, 4 * MTU, true);
        assert!(drained(&controller));
    }

    #[test]
    fn a_connection_that_lost_packets_is_not_drained_until_it_has_sent_them_again() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        acknowledge(&mut controller, 5 * MTU, true);
        // A mark of congestion on packets that arrived loses nothing.
        controller.on_congestion_event(now, now, false, true, 0);
        assert!(drained(&controller));
        controller.on_congestion_event(now, now, false, false, 2 * MTU);
        assert!(!drained(&controller));
    }

    #[test]
    fn a_loss_that_turns_out_spurious_gives_the_window_back() {
        let now = Instant::now();
        let mut controller = factory(Side::Client).build(now, 1200);
        let progress = Arc::clone(
            &controller
                .clone_box()
                .into_any()
                .downcast::<Headroom>()
                .unwrap()
                .progress,
        );
        let before = controller.window();
        controller.on_sent(now, 10 * MTU, 9);
        controller.on_congestion_event(now, now, false, false, MTU);
        assert!(controller.window() < before);
        controller.on_spurious_congestion_event();
        assert_eq!(controller.window(), before);
        assert_eq!(progress.window(), before);
    }

    #[test]
    fn one_writer_claims_the_room_of_a_drained_connection() {
        let (mut controller, _) = headroom(20 * MTU, Instant::now());
        let progress = Arc::clone(&controller.progress);
        assert!(!progress.claim());
        acknowledge(&mut controller, 0, true);
        assert!(progress.claim());
        assert!(!progress.claim());
        // Its message was dropped before it was written.
        progress.release();
        assert!(progress.claim());
    }

    #[test]
    fn writers_that_claim_at_once_get_the_room_one_at_a_time() {
        let (mut controller, _) = headroom(20 * MTU, Instant::now());
        let progress = Arc::clone(&controller.progress);
        for _ in 0..200 {
            controller.on_sent(Instant::now(), MTU, 1);
            acknowledge(&mut controller, 0, true);
            let claims = AtomicU64::new(0);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        if progress.claim() {
                            progress.handing_claimed();
                            claims.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
            assert_eq!(claims.into_inner(), 1);
        }
    }

    #[test]
    fn a_claim_outlasts_what_the_connection_sends_of_its_own() {
        let now = Instant::now();
        let (mut controller, _) = headroom(20 * MTU, now);
        let progress = Arc::clone(&controller.progress);
        acknowledge(&mut controller, 0, true);
        assert!(progress.claim());
        // An acknowledgement of its own goes out, and one arrives, while the writer waits for
        // stream credit: the room stays the writer's, and is there once it gives it back.
        controller.on_sent(now, MTU, 1);
        acknowledge(&mut controller, 0, true);
        controller.on_sent(now, MTU, 2);
        assert!(!progress.claim());
        progress.release();
        assert!(progress.claim());

        // Its message is written: there is room again once acknowledgements after it say so.
        progress.handing_claimed();
        assert!(!progress.claim());
        controller.on_sent(now, MTU, 3);
        assert!(!progress.claim());
        acknowledge(&mut controller, 0, true);
        assert!(progress.claim());
    }

    #[test]
    fn only_acknowledgements_that_leave_room_wake_a_writer_and_they_wake_one() {
        use futures_util::FutureExt as _;

        let (mut controller, _) = headroom(20 * MTU, Instant::now());
        let progress = Arc::clone(&controller.progress);
        let mut first = std::pin::pin!(progress.room());
        let mut second = std::pin::pin!(progress.room());
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        acknowledge(&mut controller, 5 * MTU, false);
        acknowledge(&mut controller, 20 * MTU, true);
        assert!(first.as_mut().now_or_never().is_none());
        acknowledge(&mut controller, 5 * MTU, true);
        assert!(first.as_mut().now_or_never().is_some());
        assert!(second.as_mut().now_or_never().is_none());
        // A writer that dropped its message lets the next one go.
        progress.release();
        assert!(second.as_mut().now_or_never().is_some());
    }
}

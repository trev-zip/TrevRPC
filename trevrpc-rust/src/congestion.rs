//! Congestion control for the QUIC connections this crate configures: the controller that
//! [`CongestionControl`] picks, behind a wrapper that tells the message streams how far the
//! connection got.
//!
//! The default, Quinn's Cubic, has two changes. First, a sender that recently used much of its
//! window counts as limited by it. Cubic grows the window only while the window limits the sender,
//! and Quinn counts a sender as limited only when the window blocked the last packet it wanted to
//! send. A paced sender, such as one sending datagram messages for real-time traffic, almost always
//! empties its queue before the window fills, so its window never grows past what it has in flight:
//! every loss then cuts the window below that, and the next packets wait a round trip for
//! acknowledgements. On a 20 ms round trip with 1% loss that delayed one message in ten by a round
//! trip.
//!
//! As RFC 7661 does for TCP, this counts the window as used while the most the sender had in
//! flight in the last two round trips reaches half of it, and, like quic-go, while it comes
//! within [`HEADROOM_PACKETS`] of it. The window then grows to about twice the sender's bursts,
//! so a loss's cut leaves it room for the next one. Bulk senders, which fill the window anyway,
//! see no change.
//!
//! Second, Cubic grows the window until packets are lost, which on a slow link with a deep queue
//! takes seconds, and every message then waits as long in that queue. [`OwnQueue`] caps the window
//! before that, unless the queue is not the connection's own.
//!
//! `BBRv3` gets neither change. It measures the bandwidth and paces to it rather than growing the
//! window until the window limits the sender, and it keeps the queue short by itself.
//!
//! Whichever controller runs, the wrapper also learns, with every acknowledgement, whether quinn had
//! sent everything it was given, which quinn tells no one else. [`Progress`] passes that on to the
//! message streams, whose writer keeps a message to itself, where it can still be abandoned, until
//! then (see [`crate::message_flow`]).

use std::any::Any;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quinn::RttEstimator;
use quinn::congestion::{
    Bbr3Config, Controller, ControllerFactory, ControllerMetrics, CubicConfig, Pacing, PacketState,
};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use self::own_queue::{Flight, OwnQueue};
use crate::{Error, Status};

mod own_queue;

/// How many full-size packets of room in the window still count as being limited by it: quic-go's
/// maximum burst.
const HEADROOM_PACKETS: u64 = 3;

/// The congestion controller of a channel's or a server's QUIC connections, which decides how
/// fast each connection sends.
///
/// Each end controls what it sends, so a client and its server can each use another. `QMux` over
/// TLS and the other TCP transports use the kernel's TCP congestion control instead.
///
/// The names that [`Self::as_str`] gives and [`FromStr`] reads, `cubic` and `bbr3`, are those
/// that the runtimes on this crate take.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum CongestionControl {
    /// Cubic (RFC 9438), the default. It grows the window until packets are lost, then cuts it by
    /// 30%. On top of Quinn's Cubic, a sender that used much of its window recently counts as
    /// limited by it, so paced senders (datagram messages, for instance) can still grow their
    /// window. The window also stops growing before the connection fills a deep queue of its own
    /// on a slow link.
    #[default]
    Cubic,
    /// `BBRv3` (`draft-ietf-ccwg-bbr-07`). It measures the path's bandwidth and round-trip time and
    /// paces packets to match them. Loss and ECN marks bound that model instead of cutting the
    /// window at every loss, and it stops probing for more once a round trip loses more than
    /// about 2% of its packets. It is designed to keep its throughput on links that drop packets
    /// without being congested, such as Wi-Fi and cellular, and to keep queues short on links
    /// with deep buffers.
    ///
    /// The draft is experimental, and so is the controller (from `trev-quinn`). In `TrevRPC`'s
    /// benchmarks it was faster than Cubic for downloads over LTE and under bursts of loss, and
    /// about level elsewhere, with a longer tail for small calls that fill LTE's uplink, and
    /// slightly slower downloads on LTE while driving. Next to a Cubic flow it took more than half
    /// of a link with a short queue. In front of a deep queue it took less than half at first, and
    /// more after a minute. A flow with a longer round trip than others took most of such a link.
    Bbr3,
}

impl CongestionControl {
    /// Returns the controller's name: `cubic` or `bbr3`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cubic => "cubic",
            Self::Bbr3 => "bbr3",
        }
    }
}

impl fmt::Display for CongestionControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CongestionControl {
    type Err = Error;

    /// Reads a controller's name, `cubic` or `bbr3`, and fails with `InvalidArgument` on any other.
    fn from_str(name: &str) -> Result<Self, Error> {
        match name {
            "cubic" => Ok(Self::Cubic),
            "bbr3" => Ok(Self::Bbr3),
            _ => Err(Error::from(Status::invalid_argument(format!(
                "unknown congestion control {name:?}: expected \"cubic\" or \"bbr3\""
            )))),
        }
    }
}

/// Which end of the connection a controller is for.
#[derive(Clone, Copy, Debug)]
pub enum Side {
    Client,
    Server,
}

/// The controller factory of every QUIC connection this crate configures.
pub fn factory(side: Side, control: CongestionControl) -> Arc<dyn ControllerFactory + Send + Sync> {
    let inner: Arc<dyn ControllerFactory + Send + Sync> = match control {
        CongestionControl::Cubic => Arc::new(CubicConfig::default()),
        CongestionControl::Bbr3 => Arc::new(Bbr3Config::default()),
    };
    Arc::new(WrapperFactory {
        inner,
        side,
        control,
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
        // In the opposite order of `Wrapper::on_sent`, which stores `drained` before it clears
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
    let wrapper = connection
        .congestion_state()
        .into_any()
        .downcast::<Wrapper>()
        .ok()?;
    Some(wrapper.progress)
}

struct WrapperFactory {
    inner: Arc<dyn ControllerFactory + Send + Sync>,
    side: Side,
    control: CongestionControl,
}

impl ControllerFactory for WrapperFactory {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        let cubic = self.control == CongestionControl::Cubic;
        let controller = Wrapper {
            inner: Arc::clone(&self.inner).build(now, current_mtu),
            headroom: cubic,
            in_flight: 0,
            peak: 0,
            peak_at: now,
            rtt: Duration::ZERO,
            mtu: u64::from(current_mtu),
            own_queue: cubic.then(|| OwnQueue::new(self.side)),
            drained: false,
            progress: Arc::default(),
        };
        controller.publish();
        Box::new(controller)
    }
}

/// Wraps the controller that [`CongestionControl`] picks. It passes every call on, and tells the
/// message streams' writers the window and whether quinn had sent everything it was given (see
/// [`Progress`]).
///
/// For Cubic, it also counts a sender that recently used much of its window as limited by it,
/// and caps the window with [`OwnQueue`].
struct Wrapper {
    inner: Box<dyn Controller>,
    /// Whether a sender that recently used much of its window counts as limited by it (see
    /// [`Self::app_limited`]): for Cubic only, which grows the window only while it limits the
    /// sender.
    headroom: bool,
    /// The bytes in flight as of the last acknowledgements, plus those sent and minus those acked
    /// or lost since. Quinn reports the exact figure after every batch of acknowledgements.
    in_flight: u64,
    /// The most bytes in flight within the last two round trips, and when that was.
    peak: u64,
    peak_at: Instant,
    /// The smoothed round trip, as of the last acknowledgement.
    rtt: Duration,
    mtu: u64,
    /// For Cubic only: a controller that paces to the bandwidth it measures, such as `BBRv3`, keeps
    /// the queue short by itself.
    own_queue: Option<OwnQueue>,
    /// As of the last acknowledgements, quinn had sent everything it was given, and neither the
    /// window nor the pacer held anything back.
    drained: bool,
    progress: Arc<Progress>,
}

impl Wrapper {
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

    /// Whether the sender counts as application-limited. With [`Self::headroom`], that is when
    /// Quinn says it is, and the most it had in flight recently left more than half the window,
    /// and more than [`HEADROOM_PACKETS`], free; without, it is when Quinn says it is. A sender
    /// that [`OwnQueue`] holds back counts as application-limited either way: it does not use
    /// what the window already allows.
    fn app_limited(&self, app_limited: bool) -> bool {
        let window = self.inner.window();
        if self
            .own_queue
            .as_ref()
            .is_some_and(|own_queue| own_queue.holds_back(window))
        {
            return true;
        }
        if !self.headroom {
            return app_limited;
        }
        let room = window.saturating_sub(self.peak.max(self.in_flight));
        app_limited && room > self.mtu.saturating_mul(HEADROOM_PACKETS) && room > window / 2
    }
}

impl Controller for Wrapper {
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
        if let Some(own_queue) = &mut self.own_queue {
            own_queue.on_sent(now);
        }
        self.inner.on_sent(now, bytes, last_packet_number);
        self.publish();
        // After `drained`: see `Progress::has_room`.
        if handed {
            self.progress.handed.store(false, Ordering::Release);
        }
    }

    fn on_packet_sent(
        &mut self,
        now: Instant,
        bytes: u64,
        in_flight: u64,
    ) -> Option<Box<PacketState>> {
        self.inner.on_packet_sent(now, bytes, in_flight)
    }

    fn on_packet_acked(&mut self, now: Instant, sent: Instant, bytes: u64, packet: &PacketState) {
        self.inner.on_packet_acked(now, sent, bytes, packet);
    }

    fn on_packet_lost(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        in_flight: u64,
        packet: &PacketState,
    ) {
        self.inner
            .on_packet_lost(now, sent, bytes, in_flight, packet);
    }

    fn on_lost_packet_acked(&mut self, now: Instant, sent: Instant, bytes: u64) {
        self.inner.on_lost_packet_acked(now, sent, bytes);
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
        if let Some(own_queue) = &mut self.own_queue {
            own_queue.on_ack(sent, bytes, rtt.min());
        }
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
        if let Some(own_queue) = &mut self.own_queue {
            own_queue.on_end_acks(
                now,
                Flight {
                    now: in_flight,
                    peak: self.peak,
                    window: self.inner.window(),
                    mtu: self.mtu,
                },
            );
        }
        // What the acknowledgements tell is published once Quinn has also looked for the losses
        // and the ECN marks they reveal, in `on_ack_processed`.
    }

    fn on_ack_processed(&mut self, now: Instant, in_flight: u64) {
        self.in_flight = in_flight;
        // `BBRv3` updates its model here rather than in `on_ack` and `on_end_acks`, so this is
        // also where its window changes.
        self.inner.on_ack_processed(now, in_flight);
        // Nothing else makes a connection drained, so nothing else has to wake a writer.
        if self.publish() {
            self.progress.room.notify_one();
        }
    }

    fn on_app_limited(&mut self, in_flight: u64) {
        self.inner.on_app_limited(in_flight);
    }

    fn on_cwnd_limited(&mut self) {
        self.inner.on_cwnd_limited();
    }

    fn on_ack_frequency_requested(
        &mut self,
        ack_eliciting_threshold: u64,
        max_ack_delay: Duration,
    ) {
        self.inner
            .on_ack_frequency_requested(ack_eliciting_threshold, max_ack_delay);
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
        // Everything that counted as lost arrived after all: the controller may take its window
        // back, as Cubic does.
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
        self.own_queue
            .as_ref()
            .and_then(OwnQueue::cap)
            .map_or(window, |cap| cap.min(window))
    }

    fn pacing(&self) -> Option<Pacing> {
        self.inner.pacing()
    }

    fn metrics(&self) -> ControllerMetrics {
        let mut metrics = self.inner.metrics();
        metrics.congestion_window = self.window();
        metrics
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            headroom: self.headroom,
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

    fn headroom(window: u64, now: Instant) -> (Wrapper, Arc<std::sync::Mutex<Vec<bool>>>) {
        let app_limited = Arc::default();
        let inner = Fixed {
            window,
            app_limited: Arc::clone(&app_limited),
        };
        let controller = Wrapper {
            inner: Box::new(inner),
            headroom: true,
            in_flight: 0,
            peak: 0,
            peak_at: now,
            rtt: Duration::from_millis(20),
            mtu: MTU,
            own_queue: Some(OwnQueue::new(Side::Client)),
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

    /// Acknowledgements that leave `in_flight` bytes, `app_limited` as quinn's last transmit was,
    /// in the calls quinn makes for them.
    fn acknowledge(controller: &mut Wrapper, in_flight: u64, app_limited: bool) {
        let now = Instant::now();
        controller.on_end_acks(now, in_flight, app_limited, Some(0));
        controller.on_ack_processed(now, in_flight);
    }

    fn drained(controller: &Wrapper) -> bool {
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
        let mut controller = factory(Side::Client, CongestionControl::Cubic).build(now, 1200);
        let progress = Arc::clone(
            &controller
                .clone_box()
                .into_any()
                .downcast::<Wrapper>()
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

    /// A controller that records which of its methods were called.
    #[derive(Clone, Default)]
    struct Recording {
        calls: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl Recording {
        fn record(&self, call: &'static str) {
            self.calls.lock().unwrap().push(call);
        }
    }

    impl Controller for Recording {
        fn on_sent(&mut self, _: Instant, _: u64, _: u64) {
            self.record("on_sent");
        }

        fn on_packet_sent(&mut self, _: Instant, _: u64, _: u64) -> Option<Box<PacketState>> {
            self.record("on_packet_sent");
            None
        }

        fn on_packet_acked(&mut self, _: Instant, _: Instant, _: u64, _: &PacketState) {
            self.record("on_packet_acked");
        }

        fn on_packet_lost(&mut self, _: Instant, _: Instant, _: u64, _: u64, _: &PacketState) {
            self.record("on_packet_lost");
        }

        fn on_lost_packet_acked(&mut self, _: Instant, _: Instant, _: u64) {
            self.record("on_lost_packet_acked");
        }

        fn on_ack_processed(&mut self, _: Instant, _: u64) {
            self.record("on_ack_processed");
        }

        fn on_app_limited(&mut self, _: u64) {
            self.record("on_app_limited");
        }

        fn on_cwnd_limited(&mut self) {
            self.record("on_cwnd_limited");
        }

        fn on_ack_frequency_requested(&mut self, _: u64, _: Duration) {
            self.record("on_ack_frequency_requested");
        }

        fn on_ack(&mut self, _: Instant, _: Instant, _: u64, _: bool, _: &RttEstimator) {
            self.record("on_ack");
        }

        fn on_end_acks(&mut self, _: Instant, _: u64, _: bool, _: Option<u64>) {
            self.record("on_end_acks");
        }

        fn on_congestion_event(&mut self, _: Instant, _: Instant, _: bool, _: bool, _: u64) {
            self.record("on_congestion_event");
        }

        fn on_spurious_congestion_event(&mut self) {
            self.record("on_spurious_congestion_event");
        }

        fn on_mtu_update(&mut self, _: u16) {
            self.record("on_mtu_update");
        }

        fn window(&self) -> u64 {
            20 * MTU
        }

        fn pacing(&self) -> Option<Pacing> {
            self.record("pacing");
            None
        }

        fn metrics(&self) -> ControllerMetrics {
            self.record("metrics");
            ControllerMetrics::default()
        }

        fn clone_box(&self) -> Box<dyn Controller> {
            Box::new(self.clone())
        }

        fn initial_window(&self) -> u64 {
            self.record("initial_window");
            20 * MTU
        }

        fn into_any(self: Box<Self>) -> Box<dyn Any> {
            self
        }
    }

    #[test]
    fn every_call_reaches_the_controller() {
        let now = Instant::now();
        let recording = Recording::default();
        let mut controller = Wrapper {
            inner: Box::new(recording.clone()),
            headroom: false,
            in_flight: 0,
            peak: 0,
            peak_at: now,
            rtt: Duration::from_millis(20),
            mtu: MTU,
            own_queue: None,
            drained: false,
            progress: Arc::default(),
        };
        // Only `BBRv3` hands out the state of a packet.
        let packet = Arc::new(Bbr3Config::default())
            .build(now, 1200)
            .on_packet_sent(now, MTU, MTU)
            .unwrap();
        // `on_ack` is left out: only quinn can make the `RttEstimator` it takes.
        controller.on_sent(now, MTU, 0);
        controller.on_packet_sent(now, MTU, MTU);
        controller.on_packet_acked(now, now, MTU, &packet);
        controller.on_packet_lost(now, now, MTU, 0, &packet);
        controller.on_lost_packet_acked(now, now, MTU);
        controller.on_end_acks(now, 0, true, Some(0));
        controller.on_ack_processed(now, 0);
        controller.on_app_limited(0);
        controller.on_cwnd_limited();
        controller.on_ack_frequency_requested(2, Duration::from_millis(25));
        controller.on_congestion_event(now, now, false, false, MTU);
        controller.on_spurious_congestion_event();
        controller.on_mtu_update(1400);
        let _ = controller.pacing();
        let _ = controller.metrics();
        let _ = controller.initial_window();

        assert_eq!(
            *recording.calls.lock().unwrap(),
            [
                "on_sent",
                "on_packet_sent",
                "on_packet_acked",
                "on_packet_lost",
                "on_lost_packet_acked",
                "on_end_acks",
                "on_ack_processed",
                "on_app_limited",
                "on_cwnd_limited",
                "on_ack_frequency_requested",
                "on_congestion_event",
                "on_spurious_congestion_event",
                "on_mtu_update",
                "pacing",
                "metrics",
                "initial_window",
            ]
        );
    }

    #[test]
    fn a_bbr3_connection_paces_without_cubics_changes_and_tells_the_writers() {
        let now = Instant::now();
        let mut controller = factory(Side::Server, CongestionControl::Bbr3).build(now, 1200);
        assert!(controller.on_packet_sent(now, MTU, MTU).is_some());
        assert!(controller.pacing().is_some());
        let wrapper = controller.into_any().downcast::<Wrapper>().unwrap();
        assert!(!wrapper.headroom);
        assert!(wrapper.own_queue.is_none());
        assert_eq!(wrapper.progress.window(), wrapper.inner.window());
    }

    /// The writers fetch the controller's [`Progress`] again whenever its window is not the
    /// connection's, which clones the controller.
    #[test]
    fn a_bbr3_connection_tells_the_writers_each_new_window() {
        let start = Instant::now();
        let mut controller = factory(Side::Server, CongestionControl::Bbr3).build(start, 1200);
        let progress = Arc::clone(
            &controller
                .clone_box()
                .into_any()
                .downcast::<Wrapper>()
                .unwrap()
                .progress,
        );
        let initial = controller.window();
        for round in 0..5 {
            let sent = start + Duration::from_millis(20) * round;
            let packets: Vec<_> = (1..=8)
                .map(|count| {
                    let packet = controller.on_packet_sent(sent, MTU, count * MTU).unwrap();
                    controller.on_sent(sent, MTU, count);
                    packet
                })
                .collect();
            let acked = sent + Duration::from_millis(20);
            for packet in &packets {
                controller.on_packet_acked(acked, sent, MTU, packet);
            }
            controller.on_end_acks(acked, 0, true, Some(8));
            controller.on_ack_processed(acked, 0);
            assert_eq!(progress.window(), controller.window());
            assert!(
                progress.claim(),
                "round {round} left the connection drained"
            );
            progress.release();
        }
        assert!(controller.window() > initial, "the window never changed");
        controller.on_congestion_event(start, start, true, false, 0);
        assert_eq!(progress.window(), controller.window());
    }

    #[test]
    fn a_cubic_connection_has_both_changes() {
        let controller =
            factory(Side::Client, CongestionControl::default()).build(Instant::now(), 1200);
        let wrapper = controller.into_any().downcast::<Wrapper>().unwrap();
        assert!(wrapper.headroom);
        assert!(wrapper.own_queue.is_some());
        assert!(wrapper.inner.pacing().is_none());
    }

    #[test]
    fn congestion_controls_are_read_by_their_names() {
        for control in [CongestionControl::Cubic, CongestionControl::Bbr3] {
            assert_eq!(
                control.as_str().parse::<CongestionControl>().unwrap(),
                control
            );
            assert_eq!(control.to_string(), control.as_str());
        }
        let error = "reno".parse::<CongestionControl>().unwrap_err();
        assert_eq!(error.into_status().code(), crate::Code::InvalidArgument);
    }

    /// Whether the controller of `connection` has Cubic's changes, as only Cubic's does.
    fn runs_cubic(connection: &quinn::Connection) -> bool {
        connection
            .congestion_state()
            .into_any()
            .downcast::<Wrapper>()
            .unwrap_or_else(|_| panic!("the connection runs another controller than the crate's"))
            .headroom
    }

    #[tokio::test]
    async fn channels_and_servers_give_their_connections_the_controller_they_were_set_to() {
        use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};

        let loopback = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let key = PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
        let cert = CertificateDer::from(certified.cert);
        for (client_control, server_control) in [
            (CongestionControl::Cubic, CongestionControl::Bbr3),
            (CongestionControl::Bbr3, CongestionControl::Cubic),
        ] {
            let tls = crate::crypto::server_config_builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key.clone_key())
                .unwrap();
            let mut server = crate::server::Server::new();
            server.set_options(
                crate::server::ServerOptions::new().with_congestion_control(server_control),
            );
            let server =
                quinn::Endpoint::server(server.quic_config(tls).unwrap(), loopback).unwrap();

            let mut roots = quinn::rustls::RootCertStore::empty();
            roots.add(cert.clone()).unwrap();
            let tls = crate::crypto::client_config_builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let client = quinn::Endpoint::client(loopback).unwrap();
            client.set_default_client_config(
                crate::client::ChannelConfig::new()
                    .with_congestion_control(client_control)
                    .quic_config(tls)
                    .unwrap(),
            );

            let accepting = server.clone();
            let accepted =
                tokio::spawn(async move { accepting.accept().await.unwrap().await.unwrap() });
            let connection = client
                .connect(server.local_addr().unwrap(), "localhost")
                .unwrap()
                .await
                .unwrap();
            let server_connection = accepted.await.unwrap();
            assert_eq!(
                runs_cubic(&connection),
                client_control == CongestionControl::Cubic
            );
            assert_eq!(
                runs_cubic(&server_connection),
                server_control == CongestionControl::Cubic
            );
        }
    }
}

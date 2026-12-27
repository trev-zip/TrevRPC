//! Runs [`OwnQueue`] in virtual time against a link with a queue.

#![expect(
    clippy::arithmetic_side_effects,
    clippy::unchecked_time_subtraction,
    reason = "the numbers are the tests' own"
)]

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use super::*;

const MTU: u64 = 1200;
/// The link's rate, in bytes per second: 2 Mbit/s.
const RATE: u64 = 250_000;
/// The round trip without a queue.
const PATH: Duration = Duration::from_millis(50);
/// How long a flow's round trip may be when it alone fills the link. The target is 200 ms, and a
/// cap that is still short enough at 250 ms grows by a quarter, twice before that shows.
const SHORT: Duration = Duration::from_millis(500);

/// A controller that, like Cubic, only reacts to loss: slow start, and past it one packet more in
/// each round trip.
struct LossBased {
    window: u64,
    slow_start: bool,
    /// A loss of a packet sent before this belongs to the last cut.
    recovered: Instant,
}

struct Flow {
    controller: LossBased,
    /// Without one, the flow is what this crate competes with.
    own_queue: Option<OwnQueue>,
    /// Whether it still has something to send.
    sending: bool,
    in_flight: u64,
    shortest: Duration,
    delivered: u64,
    last_trip: Duration,
}

impl Flow {
    fn new(now: Instant, own_queue: Option<OwnQueue>) -> Self {
        Self {
            controller: LossBased {
                window: MTU.saturating_mul(10),
                slow_start: true,
                recovered: now,
            },
            own_queue,
            sending: true,
            in_flight: 0,
            shortest: Duration::MAX,
            delivered: 0,
            last_trip: Duration::ZERO,
        }
    }

    fn cap(&self) -> Option<u64> {
        self.own_queue.as_ref().and_then(OwnQueue::cap)
    }

    fn window(&self) -> u64 {
        self.cap().map_or(self.controller.window, |cap| {
            cap.min(self.controller.window)
        })
    }

    fn acknowledged(&mut self, now: Instant, sent: Instant) {
        let trip = now.saturating_duration_since(sent);
        let peak = self.in_flight;
        self.last_trip = trip;
        self.shortest = self.shortest.min(trip);
        self.in_flight = self.in_flight.saturating_sub(MTU);
        self.delivered = self.delivered.saturating_add(MTU);
        let held_back = self
            .own_queue
            .as_ref()
            .is_some_and(|own_queue| own_queue.holds_back(self.controller.window));
        if !held_back {
            let grown = if self.controller.slow_start {
                MTU
            } else {
                scale(MTU, MTU.into(), self.controller.window.into())
            };
            self.controller.window = self.controller.window.saturating_add(grown);
        }
        if let Some(own_queue) = &mut self.own_queue {
            own_queue.on_ack(sent, MTU, self.shortest);
            own_queue.on_end_acks(
                now,
                Flight {
                    now: self.in_flight,
                    peak,
                    window: self.controller.window,
                    mtu: MTU,
                },
            );
        }
    }

    fn lost(&mut self, now: Instant, sent: Instant) {
        self.in_flight = self.in_flight.saturating_sub(MTU);
        if sent >= self.controller.recovered {
            self.controller.window = scale(self.controller.window, 7, 10).max(MTU);
            self.controller.slow_start = false;
            self.controller.recovered = now;
        }
    }
}

/// Flows that send as much as they may, over one link.
struct Link {
    start: Instant,
    now: Instant,
    rate: u64,
    path: Duration,
    /// The most the link queues, in bytes.
    limit: u64,
    /// When the link has carried all that is queued.
    free_at: Instant,
    flows: Vec<Flow>,
    /// When a flow hears of a packet, which flow, when it was sent, and whether it arrived.
    news: BinaryHeap<Reverse<(Instant, usize, Instant, bool)>>,
}

impl Link {
    /// A link with room for a `queue` this long, and a flow for each of `sides`: one with the
    /// [`OwnQueue`] of that side, or one that only reacts to loss.
    fn new(queue: Duration, sides: &[Option<Side>]) -> Self {
        let now = Instant::now();
        let flow = |side: &Option<Side>| Flow::new(now, side.map(OwnQueue::new));
        Self {
            start: now,
            now,
            rate: RATE,
            path: PATH,
            limit: scale(RATE, nanos(queue), nanos(Duration::from_secs(1))),
            free_at: now,
            flows: sides.iter().map(flow).collect(),
            news: BinaryHeap::new(),
        }
    }

    fn carry(&self, bytes: u64) -> Duration {
        Duration::from_nanos(scale(bytes, 1_000_000_000, self.rate.into()))
    }

    fn send(&mut self, index: usize) {
        while let Some(flow) = self.flows.get_mut(index)
            && flow.sending
            && flow.in_flight.saturating_add(MTU) <= flow.window()
        {
            flow.in_flight = flow.in_flight.saturating_add(MTU);
            if let Some(own_queue) = &mut flow.own_queue {
                own_queue.on_sent(self.now);
            }
            let begin = self.free_at.max(self.now);
            let arrives = begin.saturating_duration_since(self.now) <= self.carry(self.limit);
            let end = if arrives {
                begin + self.carry(MTU)
            } else {
                begin
            };
            self.free_at = end;
            self.news
                .push(Reverse((end + self.path, index, self.now, arrives)));
        }
    }

    /// Runs until `seconds` after the start, and returns what each flow delivered meanwhile, in
    /// percent of what the link carries.
    fn run_until(&mut self, seconds: u64) -> Vec<u64> {
        let (from, until) = (self.now, self.start + Duration::from_secs(seconds));
        let before: Vec<u64> = self.flows.iter().map(|flow| flow.delivered).collect();
        for index in 0..self.flows.len() {
            self.send(index);
        }
        while let Some(&Reverse((at, index, sent, arrived))) = self.news.peek()
            && at <= until
        {
            self.news.pop();
            self.now = at;
            if arrived {
                self.flows[index].acknowledged(at, sent);
            } else {
                self.flows[index].lost(at, sent);
            }
            self.send(index);
        }
        let carried = scale(self.rate, nanos(self.now - from), 1_000_000_000);
        self.flows
            .iter()
            .zip(before)
            .map(|(flow, before)| scale(flow.delivered - before, 100, carried.into()))
            .collect()
    }
}

#[test]
fn a_flow_alone_keeps_a_deep_queue_short_and_the_link_busy() {
    let mut link = Link::new(Duration::from_secs(4), &[None]);
    link.run_until(30);
    let uncapped = link.flows[0].last_trip;
    assert!(uncapped > Duration::from_secs(1), "{uncapped:?}");

    // A server waits longer before it cuts, and has a longer queue to shorten then.
    for (side, settled) in [(Side::Client, 10), (Side::Server, 45)] {
        let mut link = Link::new(Duration::from_secs(4), &[Some(side)]);
        link.run_until(settled);
        for second in settled + 1..settled + 50 {
            let used = link.run_until(second)[0];
            let trip = link.flows[0].last_trip;
            assert!(used >= 95, "{side:?}: {used}% in second {second}");
            assert!(trip < SHORT, "{side:?}: {trip:?} in second {second}");
        }
    }
}

#[test]
fn a_short_queue_is_left_to_the_controller() {
    let mut link = Link::new(Duration::from_millis(100), &[Some(Side::Client)]);
    for second in 1..30 {
        link.run_until(second);
        assert_eq!(link.flows[0].cap(), None, "in second {second}");
    }
}

#[test]
fn a_flow_keeps_its_share_next_to_one_that_fills_the_queue() {
    let mut link = Link::new(Duration::from_secs(1), &[Some(Side::Client), None]);
    link.run_until(30);
    let shares = link.run_until(330);
    assert!(shares[0] >= 35, "{shares:?}");
}

#[test]
fn a_flow_shortens_the_queue_again_once_it_is_alone() {
    let mut link = Link::new(Duration::from_secs(1), &[Some(Side::Client), None]);
    link.run_until(60);
    link.flows[1].sending = false;
    link.run_until(100);
    let used = link.run_until(110)[0];
    let trip = link.flows[0].last_trip;
    assert!(used >= 95, "{used}%");
    assert!(trip < SHORT, "{trip:?}");
}

#[test]
fn a_longer_path_is_not_taken_for_a_queue() {
    let mut link = Link::new(Duration::from_millis(500), &[Some(Side::Client)]);
    link.run_until(20);
    // Such as after a change of route, which leaves the shortest round trip out of date.
    link.path = Duration::from_millis(400);
    link.run_until(40);
    let used = link.run_until(100)[0];
    assert!(used >= 85, "{used}%");
}

/// A cap that allows more than the controller does must not keep it from growing its window, or it
/// never would again while round trips stay long.
#[test]
fn a_window_that_losses_took_far_below_the_cap_grows_again() {
    let mut link = Link::new(Duration::from_secs(4), &[Some(Side::Client)]);
    link.run_until(20);
    assert!(link.flows[0].cap().is_some_and(|cap| cap > 20 * MTU));
    link.flows[0].controller.window = 5 * MTU;
    link.flows[0].controller.slow_start = false;
    link.path = Duration::from_millis(400);
    link.run_until(70);
    let used = link.run_until(100)[0];
    assert!(used >= 85, "{used}%");
}

#[test]
fn a_flow_follows_the_links_rate() {
    let mut link = Link::new(Duration::from_secs(4), &[Some(Side::Client)]);
    link.run_until(20);
    link.rate = RATE / 10;
    link.run_until(60);
    let trip = link.flows[0].last_trip;
    assert!(trip < Duration::from_millis(600), "{trip:?}");
    link.rate = RATE;
    link.run_until(63);
    let used = link.run_until(70)[0];
    assert!(used >= 95, "{used}%");
}

/// Acknowledges a packet of each round trip in `trips`, with `flight` left after it, and returns
/// the caps.
fn caps(own_queue: &mut OwnQueue, trips: &[u64], flight: Flight) -> Vec<Option<u64>> {
    let mut now = Instant::now();
    trips
        .iter()
        .map(|&trip| {
            let sent = now + Duration::from_millis(1);
            own_queue.on_sent(sent);
            now = sent + Duration::from_millis(trip);
            own_queue.on_ack(sent, flight.now, PATH);
            own_queue.on_end_acks(now, flight);
            own_queue.cap()
        })
        .collect()
}

const FLIGHT: Flight = Flight {
    now: 100 * MTU,
    peak: 100 * MTU,
    window: 150 * MTU,
    mtu: MTU,
};

#[test]
fn one_long_round_trip_does_not_cut() {
    let mut own_queue = OwnQueue::new(Side::Client);
    assert_eq!(
        caps(&mut own_queue, &[900, 250, 900, 900], FLIGHT),
        // The start of the cut, which comes down as packets are acknowledged.
        [None, None, None, Some(100 * MTU)]
    );
    // What fills the target of 200 ms at the rate of the second.
    assert_eq!(caps(&mut own_queue, &[900], FLIGHT), [Some(80 * MTU)]);
}

#[test]
fn a_server_leaves_the_client_time_to_shorten_the_round_trip() {
    let mut own_queue = OwnQueue::new(Side::Server);
    let caps = caps(&mut own_queue, &[900, 900, 900, 900, 900], FLIGHT);
    assert_eq!(caps, [None, None, None, None, Some(100 * MTU)]);
}

/// The capacity of a cellular link comes back as quickly as it goes.
#[test]
fn a_dip_of_the_delivery_rate_is_forgotten_only_in_time() {
    let mut own_queue = OwnQueue::new(Side::Client);
    let start = Instant::now();
    let mut remember = |ms, wanted| own_queue.remember(start + Duration::from_millis(ms), wanted);
    assert_eq!(remember(0, 80), 80);
    assert_eq!(remember(3900, 20), 80);
    assert_eq!(remember(4000, 30), 80);
    assert_eq!(remember(7900, 20), 80);
    assert_eq!(remember(8000, 20), 30);
    // After a pause, nothing before it counts.
    assert_eq!(remember(20_000, 10), 10);
}

/// Quinn keeps acknowledgements back while the window keeps data back, so a sender that stopped
/// until enough had been acknowledged would stop its peer as well.
#[test]
fn a_cut_lets_the_sender_go_on_at_half_its_rate() {
    let mut own_queue = OwnQueue::new(Side::Client);
    caps(&mut own_queue, &[900, 900], FLIGHT);
    let mut now = Instant::now();
    let mut acknowledge = |packets: u64| {
        now += Duration::from_millis(1);
        own_queue.on_ack(now - Duration::from_millis(900), packets * MTU, PATH);
        own_queue.on_end_acks(now, FLIGHT);
        own_queue.cap()
    };
    assert_eq!(acknowledge(10), Some(95 * MTU));
    assert_eq!(acknowledge(30), Some(80 * MTU));
    assert_eq!(acknowledge(10), Some(75 * MTU));
    assert_eq!(acknowledge(10), Some(75 * MTU));
}

/// The other packets waited for the acknowledgement as well.
#[test]
fn only_the_newest_packet_of_a_batch_tells_the_round_trip() {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut own_queue = OwnQueue::new(Side::Client);
    own_queue.state = State::Capped {
        cap: 75 * MTU,
        cut: Some(Cut {
            at: at(1000),
            delivered: 0,
            done: true,
            from: 100 * MTU,
            to: 75 * MTU,
            before: Some(Duration::from_millis(900)),
            proven: false,
        }),
    };
    own_queue.on_sent(at(1500));
    // Sent before the cut and after it, and acknowledged together: the cut did not help.
    own_queue.on_ack(at(1000), MTU, PATH);
    own_queue.on_ack(at(1500), MTU, PATH);
    own_queue.on_end_acks(at(2400), FLIGHT);
    assert!(matches!(own_queue.state, State::Lifted { cap: None, .. }));
}

/// The wrapped controller loses nothing by an experiment that fails, but must not grow its window
/// without end while the connection does not use it.
#[test]
fn only_the_first_experiment_lets_the_window_grow() {
    let mut own_queue = OwnQueue::new(Side::Client);
    assert!(!own_queue.holds_back(FLIGHT.window));
    caps(&mut own_queue, &[900, 900], FLIGHT);
    assert!(own_queue.cap().is_some());
    assert!(!own_queue.holds_back(FLIGHT.window));
    // The round trip fell with the cut.
    let mut own_queue = OwnQueue::new(Side::Client);
    caps(&mut own_queue, &[900, 900, 900, 600], FLIGHT);
    assert!(own_queue.cap().is_some());
    assert!(own_queue.holds_back(FLIGHT.window));
    // Losses took the window to the cap, which limits nothing then.
    assert!(!own_queue.holds_back(own_queue.cap().unwrap_or_default()));
}

/// Such as a server that answers each message of an upload, whose acknowledgements wait behind the
/// upload.
#[test]
fn a_sender_that_leaves_half_its_window_unused_is_not_cut() {
    let mut own_queue = OwnQueue::new(Side::Client);
    let answers = Flight {
        now: 5 * MTU,
        peak: 74 * MTU,
        ..FLIGHT
    };
    assert_eq!(caps(&mut own_queue, &[900; 4], answers), [None; 4]);

    // Nor is a cap that it no longer needs.
    let cap = 40 * MTU;
    own_queue.state = State::Capped { cap, cut: None };
    let answers = Flight {
        peak: 19 * MTU,
        ..answers
    };
    assert_eq!(caps(&mut own_queue, &[900; 4], answers), [Some(cap); 4]);
}

#[test]
fn a_cap_never_falls_below_a_few_packets() {
    let mut own_queue = OwnQueue::new(Side::Client);
    let flight = Flight {
        now: MTU,
        peak: 3 * MTU,
        window: 6 * MTU,
        ..FLIGHT
    };
    assert_eq!(
        caps(&mut own_queue, &[9000, 9000], flight),
        [None, Some(MIN_PACKETS * MTU)]
    );
}

/// A sender that a cut holds back still acknowledges what it receives. The round that such a packet
/// starts lasts until the next data packet is acknowledged, and all that is delivered meanwhile
/// must not count as delivered in that packet's round trip.
#[test]
fn a_round_that_an_acknowledgement_starts_does_not_raise_the_cap() {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut own_queue = OwnQueue {
        state: State::Capped {
            cap: 10 * MTU,
            cut: None,
        },
        ..OwnQueue::new(Side::Client)
    };
    let flight = Flight {
        now: 9 * MTU,
        peak: 10 * MTU,
        ..FLIGHT
    };
    own_queue.on_sent(start);
    for ms in 1..=20 {
        own_queue.on_ack(start - Duration::from_secs(1), MTU, PATH);
        own_queue.on_end_acks(at(ms * 50), flight);
    }
    // Twenty packets in 1.1 seconds, or about four in the target of 200 ms.
    own_queue.on_ack(at(1000), MTU, PATH);
    own_queue.on_end_acks(at(1100), flight);
    assert_eq!(own_queue.cap(), Some(scale(10 * MTU, 125, 100)));
}

#[test]
fn a_cut_failed_unless_the_round_trip_fell_with_it() {
    let ms = Duration::from_millis;
    let mut cut = Cut {
        at: Instant::now(),
        delivered: 0,
        done: true,
        from: 100 * MTU,
        to: 75 * MTU,
        before: Some(ms(1000)),
        proven: false,
    };
    assert!(!cut.failed(ms(750)));
    assert!(!cut.failed(ms(775)));
    assert!(cut.failed(ms(776)));
    assert!(cut.failed(ms(1200)));
    // Nothing to compare with.
    cut.before = None;
    assert!(!cut.failed(ms(1200)));
}

#[test]
fn failures_in_a_row_lift_the_cap_for_longer() {
    let mut own_queue = OwnQueue::new(Side::Client);
    let mut now = Instant::now();
    let mut lifted = Vec::new();
    let mut since = None;
    while lifted.len() < 6 {
        // Every packet takes a second, whatever the cap.
        let sent = now;
        now += Duration::from_millis(100);
        own_queue.on_sent(sent);
        own_queue.on_ack(now - Duration::from_secs(1), 10 * MTU, PATH);
        own_queue.on_end_acks(now, FLIGHT);
        match own_queue.state {
            State::Lifted { until, .. } if since != Some(until) => {
                since = Some(until);
                lifted.push((until - now).as_secs());
            }
            _ => {}
        }
    }
    assert_eq!(lifted, [1, 2, 4, 8, 8, 8]);
}

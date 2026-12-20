//! The `aimd` controller on a modelled line: a rate limit with a queue in front of
//! it, a round trip, and the sender's account of its packets.

use std::collections::VecDeque;

use cerastream_bitrate::{
    AimdConfig, BalancerInput, BalancerKind, BalancerOutput, BalancerRunner, Config, Delivery,
};

const TICK_MS: u64 = 20;
const PKT_BITS: f64 = 1316.0 * 8.0;

struct Line {
    runner: BalancerRunner,
    now: u64,
    /// What the line carries, in bps.
    capacity: f64,
    base_rtt: f64,
    queue_bits: f64,
    sent: f64,
    acked: f64,
    rate: f64,
    input: BalancerInput,
    delivery: Delivery,
    /// The stream is held back because the peer doesn't answer.
    held: bool,
}

impl Line {
    fn new(capacity_kbps: f64, base_rtt: f64) -> Self {
        Self::with(capacity_kbps, base_rtt, 2_000, AimdConfig::default())
    }

    fn with(capacity_kbps: f64, base_rtt: f64, latency: i32, aimd: AimdConfig) -> Self {
        let cfg = Config {
            balancer: BalancerKind::Aimd,
            aimd,
            ..Config::default()
        };
        Self {
            runner: BalancerRunner::new(&cfg, None, latency, 1316).expect("runner init"),
            now: 1_000,
            capacity: capacity_kbps * 1_000.0,
            base_rtt,
            queue_bits: 0.0,
            sent: 0.0,
            acked: 0.0,
            rate: 6_000_000.0,
            input: BalancerInput {
                buffer_size: 0,
                rtt: base_rtt,
                send_rate_mbps: 0.0,
                timestamp: 0,
                pkt_loss_total: 0,
                pkt_retrans_total: 0,
            },
            delivery: Delivery::default(),
            held: false,
        }
    }

    /// Moves the media of one tick and brings the readings up to date.
    fn carry(&mut self) {
        let offered = self.rate * TICK_MS as f64 / 1_000.0;
        let room = self.capacity * TICK_MS as f64 / 1_000.0;
        let through = room.min(self.queue_bits + offered);
        self.queue_bits += offered - through;
        self.sent += offered / PKT_BITS;
        self.acked += through / PKT_BITS;
        self.input.rtt = self.base_rtt + self.queue_bits / self.capacity * 1_000.0;
        let in_flight = self.queue_bits + through * self.base_rtt / TICK_MS as f64;
        self.input.buffer_size = (in_flight / PKT_BITS) as i32;
        self.delivery.sent_pkts = self.sent as u64;
        self.delivery.acked_pkts = self.acked as u64;
        self.delivery.oldest_unacked_ms = self.input.rtt as u64;
    }

    /// Hands the readings as they are to the controller.
    fn control(&mut self) -> BalancerOutput {
        self.now += TICK_MS;
        self.input.timestamp = self.now;
        let out = self
            .runner
            .step_with_delivery(&self.input, Some(&self.delivery), self.held);
        self.rate = f64::from(out.new_bitrate);
        out
    }

    /// Runs the line for `ms` and returns the targets in kbit/s.
    fn run(&mut self, ms: u64) -> Vec<i32> {
        self.run_with(ms, |_| {})
    }

    /// The same, with the readings changed before each step.
    fn run_with(&mut self, ms: u64, mut change: impl FnMut(&mut Self)) -> Vec<i32> {
        (0..ms / TICK_MS)
            .map(|_| {
                self.carry();
                change(self);
                self.control().new_bitrate / 1_000
            })
            .collect()
    }

    /// Nothing comes back for `ms`: the readings stand still and the buffer is full.
    fn cut(&mut self, ms: u64, held: bool) -> Vec<i32> {
        self.input.buffer_size = 1_000;
        self.held = held;
        let targets = (0..ms / TICK_MS)
            .map(|_| {
                self.delivery.oldest_unacked_ms += TICK_MS;
                self.control().new_bitrate / 1_000
            })
            .collect();
        self.held = false;
        targets
    }
}

fn mean(targets: &[i32]) -> f64 {
    targets.iter().map(|t| f64::from(*t)).sum::<f64>() / targets.len() as f64
}

fn lowest(targets: &[i32]) -> i32 {
    *targets.iter().min().expect("a target")
}

/// How long it took until the target was at `kbps` for the first time.
fn reached(targets: &[i32], kbps: i32) -> u64 {
    let step = targets.iter().position(|t| *t >= kbps);
    step.expect("the target is reached") as u64 * TICK_MS
}

#[test]
fn a_line_with_room_gets_the_full_rate_at_any_round_trip() {
    for rtt in [5.3, 47.5, 180.0, 600.0] {
        assert_eq!(
            lowest(&Line::new(8_000.0, rtt).run(60_000)),
            6_000,
            "{rtt} ms"
        );
    }
}

/// On a local network the round trip is a few milliseconds and moves by several
/// times its own size without any queue.
#[test]
fn jitter_on_a_short_path_is_not_a_queue() {
    let mut line = Line::new(100_000.0, 1.0);
    let mut tick = 0_u32;
    let targets = line.run_with(60_000, |l| {
        tick += 1;
        l.input.rtt += f64::from(tick / 5 * 7 % 20);
    });
    assert_eq!(lowest(&targets[500..]), 6_000);
}

#[test]
fn a_full_line_is_used_without_a_standing_queue() {
    for capacity in [5_000.0, 3_000.0, 1_500.0] {
        let mut line = Line::new(capacity, 60.0);
        line.run(20_000);
        let mut queues = Vec::new();
        let targets = line.run_with(60_000, |line| queues.push(line.input.rtt - 60.0));
        let share = mean(&targets) / capacity;
        assert!((0.80..=1.0).contains(&share), "{capacity}: {share:.2}");
        let mean_queue = queues.iter().sum::<f64>() / queues.len() as f64;
        assert!(mean_queue < 75.0, "{capacity}: {mean_queue:.0} ms");
    }
}

/// The first cut goes to what the peer acknowledged, not by a fixed step.
#[test]
fn a_cut_follows_the_measured_delivery() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.capacity = 2_000_000.0;
    let targets = line.run(3_000);
    let first = *targets.iter().find(|t| **t < 6_000).expect("a cut");
    // The window still holds some of the faster time.
    assert!((1_000..=4_000).contains(&first), "{first}");
    let settled = lowest(&targets);
    assert!((1_000..=1_900).contains(&settled), "{settled}");
}

/// While a cut takes effect the queue is still long. That is no reason for another.
#[test]
fn a_draining_queue_is_left_to_drain() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    // A queue of a second, on a line that carries 3 Mbit/s from now on.
    line.capacity = 3_000_000.0;
    line.queue_bits = 3_000_000.0;
    let targets = line.run(8_000);
    assert!(lowest(&targets) >= 1_000, "{}", lowest(&targets));
}

/// The same without a measurement to hold on to, because packets are missing.
#[test]
fn guesses_do_not_add_up_while_a_queue_drains() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.capacity = 3_000_000.0;
    line.queue_bits = 3_000_000.0;
    let targets = line.run_with(2_500, |line| line.input.pkt_loss_total += 1);
    assert!(lowest(&targets) >= 2_000, "{}", lowest(&targets));
}

/// Answers that come in at once after a hole show more than was sent.
#[test]
fn a_burst_of_answers_does_not_prevent_a_cut() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    let mut extra = 0;
    let targets = line.run_with(1_000, |line| {
        extra += 12;
        line.delivery.acked_pkts += extra;
        if extra > 12 * 35 {
            line.input.rtt = 260.0;
        }
    });
    assert!(lowest(&targets) < 5_500, "{}", lowest(&targets));
}

#[test]
fn an_interruption_says_nothing_about_the_line() {
    for held in [true, false] {
        let mut line = Line::new(8_000.0, 60.0);
        line.run(10_000);
        let during = line.cut(2_000, held);
        assert_eq!(lowest(&during), 6_000, "held {held}");
        // The backlog is two seconds old and takes a second to go.
        let mut left = 2_000;
        let after = line.run_with(1_000, |line| {
            left -= 40;
            line.delivery.backlog_ms = left;
            line.delivery.oldest_unacked_ms = left;
            line.input.buffer_size = 400;
            line.delivery.retransmitted_pkts += 10;
        });
        assert_eq!(lowest(&after), 6_000, "held {held}");
        assert_eq!(lowest(&line.run(10_000)), 6_000, "held {held}");
    }
}

/// Nothing to send for two seconds, then `burst_ms` of media at once.
fn resume_after_a_pause(line: &mut Line, burst_ms: f64) {
    let rate = line.rate;
    line.rate = 0.0;
    line.queue_bits = 0.0;
    for _ in 0..100 {
        line.input.rtt = line.base_rtt;
        line.input.buffer_size = 0;
        line.delivery.oldest_unacked_ms = 0;
        assert_eq!(f64::from(line.control().new_bitrate), rate);
        line.rate = 0.0;
    }
    line.rate = rate;
    line.queue_bits = rate * burst_ms / 1_000.0;
}

/// The input paused and returns with a burst. It waits in the socket and is old
/// before its turn comes, though the line has room.
#[test]
fn a_burst_after_a_pause_of_the_input_does_not_cut() {
    for burst_ms in [600.0, 1_000.0, 2_000.0] {
        let mut line = Line::new(8_000.0, 60.0);
        line.run(10_000);
        resume_after_a_pause(&mut line, burst_ms);
        let after = line.run_with(8_000, |line| line.input.rtt = line.base_rtt);
        assert_eq!(lowest(&after), 6_000, "{burst_ms} ms");
    }
}

/// A line that got slower during the pause is still noticed.
#[test]
fn a_pause_of_the_input_does_not_hide_a_full_line() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    resume_after_a_pause(&mut line, 500.0);
    line.capacity = 3_000_000.0;
    let after = line.run(20_000);
    assert!(lowest(&after[..75]) < 3_000, "{}", lowest(&after[..75]));
    let settled = mean(&after[500..]);
    assert!((2_000.0..3_100.0).contains(&settled), "{settled}");
}

/// The probes of a held link are answered now and then. It stays an interruption.
#[test]
fn an_answered_probe_does_not_end_a_hold() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    for _ in 0..12 {
        line.delivery.acked_pkts += 1;
        line.input.rtt += 15.0;
        assert_eq!(lowest(&line.cut(260, true)), 6_000);
    }
}

/// Reported losses are answers as well: a link that only loses is no dead one.
#[test]
fn a_link_that_reports_losses_is_not_interrupted() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    let mut lowest_target = 6_000;
    for _ in 0..15 {
        line.input.pkt_loss_total += 3;
        lowest_target = lowest_target.min(lowest(&line.cut(100, false)));
    }
    assert!(lowest_target < 5_000, "{lowest_target}");
}

/// The backlog of an interruption is excused for ten seconds. If it is still there
/// then, the line can't carry the rate.
#[test]
fn a_backlog_that_does_not_shrink_counts_in_the_end() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.cut(2_000, true);
    let targets = line.run_with(15_000, |line| {
        line.delivery.backlog_ms = 1_500;
        line.delivery.oldest_unacked_ms = 1_500;
    });
    assert_eq!(lowest(&targets[..450]), 6_000, "the first nine seconds");
    assert!(lowest(&targets) < 5_000, "{}", lowest(&targets));
}

/// More media would only keep the backlog of an interruption alive.
#[test]
fn the_rate_waits_for_the_backlog() {
    let mut line = Line::new(8_000.0, 60.0);
    line.runner.update_bounds(300_000, 2_000_000);
    line.run(10_000);
    line.cut(2_000, true);
    line.runner.update_bounds(300_000, 6_000_000);
    let draining = line.run_with(3_000, |line| line.delivery.backlog_ms = 1_500);
    assert_eq!(draining.iter().max(), Some(&2_000));
    line.delivery.backlog_ms = 0;
    assert!(reached(&line.run(5_000), 6_000) <= 2_500);
}

/// A queue that the line builds after an interruption is still a queue.
#[test]
fn a_line_that_comes_back_slower_is_noticed() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.cut(2_000, true);
    line.capacity = 2_000_000.0;
    let targets = line.run(3_000);
    assert!(lowest(&targets) < 2_000, "{}", lowest(&targets));
}

/// One of two links died: no queue shows, but packets of it stay missing.
#[test]
fn late_packets_without_a_queue_cut_the_rate() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    let targets = line.run_with(200, |line| line.delivery.oldest_unacked_ms = 500);
    assert_eq!(lowest(&targets), 6_000, "within the margin");
    let targets = line.run_with(200, |line| line.delivery.oldest_unacked_ms = 600);
    let cut = lowest(&targets);
    assert!((3_000..=4_200).contains(&cut), "{cut}");
}

/// The margin shrinks with the latency, but never to what every line needs.
#[test]
fn a_short_latency_is_not_used_up() {
    let after = |latency, rtt, age| {
        let mut line = Line::with(8_000.0, rtt, latency, AimdConfig::default());
        line.run(5_000);
        lowest(&line.run_with(1_000, |line| line.delivery.oldest_unacked_ms = age))
    };
    assert_eq!(after(500, 60.0, 390), 6_000);
    assert!(after(500, 60.0, 420) < 6_000);
    assert_eq!(after(500, 450.0, 540), 6_000);
}

#[test]
fn the_queue_limit_stays_under_a_third_of_the_latency() {
    let with_queue = |latency, rtt| {
        let mut line = Line::with(8_000.0, rtt, latency, AimdConfig::default());
        line.run(5_000);
        lowest(&line.run_with(1_000, |line| line.input.rtt = rtt + 120.0))
    };
    assert_eq!(with_queue(2_000, 60.0), 6_000);
    assert!(with_queue(300, 60.0) < 6_000);
    // A long round trip varies more.
    let mut line = Line::new(8_000.0, 400.0);
    line.run(5_000);
    let targets = line.run_with(1_000, |line| line.input.rtt = 620.0);
    assert_eq!(lowest(&targets), 6_000);
}

#[test]
fn many_repairs_mean_a_full_line_but_a_lossy_radio_does_not() {
    let with_repairs = |share: f64| {
        let mut line = Line::new(8_000.0, 60.0);
        line.run(10_000);
        let mut repairs = 0.0;
        lowest(&line.run_with(5_000, |line| {
            repairs += line.rate / PKT_BITS * 0.02 * share;
            line.delivery.retransmitted_pkts = repairs as u64;
            line.input.pkt_loss_total = repairs as i64;
        }))
    };
    assert_eq!(with_repairs(0.10), 6_000);
    assert!(with_repairs(0.80) < 5_500);
}

/// Acknowledgements stop at a missing packet. The rate they show then is not the
/// one of the line.
#[test]
fn a_hole_is_not_taken_for_a_dead_line() {
    for dropped_by_sender in [true, false] {
        let mut line = Line::new(8_000.0, 60.0);
        line.run(10_000);
        let acked = line.delivery.acked_pkts;
        let mut n = 0;
        let targets = line.run_with(700, |line| {
            n += 1;
            // One packet a tick gets through while the hole is open.
            line.delivery.acked_pkts = acked + n;
            if dropped_by_sender {
                line.delivery.dropped_pkts = n;
            } else {
                line.input.pkt_loss_total = n as i64;
            }
            if n > 25 {
                line.input.rtt = 260.0;
            }
        });
        assert!(lowest(&targets) >= 3_300, "{}", lowest(&targets));
        assert!(lowest(&targets) < 6_000);
    }
}

/// After a dip the rate is back near the last known ceiling within two seconds.
#[test]
fn the_way_back_is_fast_up_to_what_the_line_proved_to_carry() {
    let mut line = Line::new(5_000.0, 60.0);
    line.run(30_000);
    line.run_with(2_000, |line| line.delivery.oldest_unacked_ms = 900);
    assert!(line.rate < 3_000_000.0, "{}", line.rate);
    let after = line.run(10_000);
    assert!(
        reached(&after, 4_000) <= 3_000,
        "{}",
        reached(&after, 4_000)
    );
}

#[test]
fn a_new_socket_starts_a_new_account() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    // The new route has a longer round trip, and every counter starts again.
    line.base_rtt = 260.0;
    line.sent = 0.0;
    line.acked = 0.0;
    line.delivery.connection += 1;
    assert_eq!(lowest(&line.run(20_000)), 6_000);
}

/// The lowest round trip is forgotten after a while, so a new route is accepted.
#[test]
fn a_longer_route_is_accepted_in_time() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.base_rtt = 260.0;
    line.run(60_000);
    assert_eq!(lowest(&line.run(10_000)), 6_000);
}

#[test]
fn new_bounds_apply_at_once_and_keep_what_is_known() {
    let mut line = Line::new(4_000.0, 60.0);
    line.run(30_000);
    line.runner.update_bounds(300_000, 2_000_000);
    assert_eq!(line.run(TICK_MS), [2_000]);
    line.runner.update_bounds(300_000, 9_000_000);
    let after = line.run(20_000);
    assert!(
        after[0] <= 3_000,
        "a raised maximum is no target: {}",
        after[0]
    );
    let peak = after[..150].iter().max().expect("a target");
    assert!(*peak < 5_500, "the line was known to carry 4000: {peak}");
    assert!(mean(&after[500..]) > 3_000.0);
    line.runner.update_bounds(5_000_000, 9_000_000);
    assert_eq!(line.run(TICK_MS), [5_000]);
}

/// The maximum was the limit before, so nothing speaks against the new one.
#[test]
fn a_raised_maximum_is_reached_in_seconds() {
    let mut line = Line::new(20_000.0, 60.0);
    line.runner.update_bounds(300_000, 2_000_000);
    line.run(10_000);
    line.runner.update_bounds(300_000, 12_000_000);
    let after = line.run(10_000);
    assert!(after[0] < 12_000);
    assert!(
        reached(&after, 12_000) <= 2_000,
        "{}",
        reached(&after, 12_000)
    );
}

/// Standby sends next to nothing, so its deliveries don't measure the line.
#[test]
fn the_standby_rate_does_not_count_as_what_the_line_carries() {
    let mut line = Line::new(20_000.0, 60.0);
    line.run(5_000);
    line.runner.update_bounds(300_000, 300_000);
    line.run(5_000);

    line.runner
        .resume(300_000, 6_000_000, Some(6_000_000), line.now);
    assert_eq!(line.run(TICK_MS), [6_000]);
    line.capacity = 2_000_000.0;
    let after = line.run(10_000);
    assert!(lowest(&after) >= 1_000, "{}", lowest(&after));
    assert!(mean(&after[250..]) > 1_300.0, "{}", mean(&after[250..]));
}

/// The last live rate is known to fit, anything above it is not.
#[test]
fn after_standby_the_rate_grows_carefully() {
    let mut line = Line::new(20_000.0, 60.0);
    line.runner.update_bounds(300_000, 300_000);
    line.run(5_000);
    line.runner
        .resume(300_000, 6_000_000, Some(3_000_000), line.now);
    let after = line.run(10_000);
    assert_eq!(after[0], 3_000);
    assert!(reached(&after, 4_500) >= 1_500);
    assert_eq!(after.last(), Some(&6_000));
}

/// `[aimd]` files written for the old controller stay valid. Their cut settings
/// only count where they are stricter than the controller's own.
#[test]
fn the_config_can_only_make_cuts_stricter() {
    let late = |aimd: AimdConfig, ms| {
        let mut line = Line::with(8_000.0, 60.0, 2_000, aimd);
        line.run(10_000);
        lowest(&line.run_with(ms, |line| {
            line.delivery.oldest_unacked_ms = 900;
            line.input.buffer_size = 500;
        }))
    };
    let default = AimdConfig::default();
    let one = late(default, 300);
    assert_eq!(
        late(
            AimdConfig {
                decr_mult: 0.95,
                ..default
            },
            300
        ),
        one
    );
    assert!(
        late(
            AimdConfig {
                decr_mult: 0.4,
                ..default
            },
            300
        ) < one
    );

    let two = late(default, 1_500);
    assert!(two < one, "a second cut follows");
    assert_eq!(
        late(
            AimdConfig {
                decr_interval: 10,
                ..default
            },
            1_500
        ),
        two
    );
    assert_eq!(
        late(
            AimdConfig {
                decr_interval: 3_000,
                ..default
            },
            1_500
        ),
        one
    );
}

#[test]
fn the_config_sets_the_pace_of_growth() {
    let time_to = |aimd: AimdConfig| {
        let mut line = Line::with(1_000.0, 60.0, 2_000, aimd);
        line.run(30_000);
        line.capacity = 20_000_000.0;
        reached(&line.run(60_000), 4_000)
    };
    let default = AimdConfig::default();
    let usual = time_to(default);
    assert!(
        time_to(AimdConfig {
            incr_step: 500,
            ..default
        }) < usual
    );
    assert!(
        time_to(AimdConfig {
            incr_interval: 2_000,
            ..default
        }) > usual
    );
}

/// Transports without an account of their packets get the delay signal alone.
#[test]
fn the_round_trip_alone_is_enough_to_find_a_full_line() {
    let cfg = Config {
        balancer: BalancerKind::Aimd,
        ..Config::default()
    };
    let mut runner = BalancerRunner::new(&cfg, None, 2_000, 1316).expect("runner init");
    let mut input = BalancerInput {
        buffer_size: 200,
        rtt: 47.5,
        send_rate_mbps: 0.0,
        timestamp: 0,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };
    // Steady for a long time, which is not an interruption here.
    for _ in 0..500 {
        input.timestamp += TICK_MS;
        assert_eq!(runner.step(&input).new_bitrate, 6_000_000);
    }
    input.rtt = 400.0;
    for _ in 0..10 {
        input.timestamp += TICK_MS;
        runner.step(&input);
    }
    let cut = runner.step(&input).new_bitrate;
    assert!(cut < 4_500_000, "{cut}");
    input.rtt = 47.5;
    for _ in 0..500 {
        input.timestamp += TICK_MS;
        runner.step(&input);
    }
    assert_eq!(runner.step(&input).new_bitrate, 6_000_000);
}

#[test]
fn what_the_controller_saw_is_reported() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(5_000);
    line.carry();
    let out = line.control();
    assert_eq!((out.rtt, out.rtt_th_min, out.rtt_th_max), (60, 60, 210));
    assert!(
        (5.8e6..6.2e6).contains(&out.throughput),
        "{}",
        out.throughput
    );
    assert_eq!(out.bs, line.input.buffer_size);
}

/// A line whose queue is short: what doesn't fit is lost and sent again a round
/// trip later. The round trip then says little about a full line.
struct ShortQueue {
    line: Line,
    queue_ms: f64,
    /// Share of the packets that the radio loses, whatever the load.
    radio_loss: f64,
    /// Media on its way: when it was produced and the bits still missing.
    open: VecDeque<(u64, f64)>,
    /// Lost bits, when they are sent again and when they were produced.
    lost: VecDeque<(u64, f64, u64)>,
    repairs: f64,
    losses: f64,
    oldest_ms: u64,
}

impl ShortQueue {
    fn new(capacity_kbps: f64, base_rtt: f64, latency: i32, queue_ms: f64) -> Self {
        Self {
            line: Line::with(capacity_kbps, base_rtt, latency, AimdConfig::default()),
            queue_ms,
            radio_loss: 0.0,
            open: VecDeque::new(),
            lost: VecDeque::new(),
            repairs: 0.0,
            losses: 0.0,
            oldest_ms: 0,
        }
    }

    fn tick(&mut self) -> (i32, u64) {
        let line = &mut self.line;
        let now = line.now;
        let media = line.rate * TICK_MS as f64 / 1_000.0;
        self.open.push_back((now, media));
        let mut parts = vec![(media, now, false)];
        // Repairs get what the pacing leaves beside the media, as in libsrt.
        let mut pace = media * 0.32;
        while pace > 0.0 && self.lost.front().is_some_and(|(at, _, _)| *at <= now) {
            let (at, bits, produced) = self.lost.pop_front().expect("a lost part");
            parts.push((bits.min(pace), produced, true));
            if bits > pace {
                self.lost.push_front((at, bits - pace, produced));
            }
            pace -= bits;
        }
        let offered: f64 = parts.iter().map(|p| p.0).sum();
        let through = line.capacity * TICK_MS as f64 / 1_000.0;
        let space = through + self.queue_ms / 1_000.0 * line.capacity - line.queue_bits;
        let full = 1.0 - (space / offered).clamp(0.0, 1.0);
        let share = (full + self.radio_loss).min(1.0);
        line.queue_bits = (line.queue_bits + offered * (1.0 - full) - through).max(0.0);
        let queue_ms = line.queue_bits / line.capacity * 1_000.0;
        let trip = (line.base_rtt + queue_ms) as u64;
        for (bits, produced, again) in parts {
            let gone = bits * share;
            if again {
                self.repairs += bits;
            } else {
                line.sent += bits / PKT_BITS;
            }
            self.losses += gone;
            if gone > PKT_BITS / 100.0 {
                self.lost.push_back((now + trip, gone, produced));
            }
            let open = self.open.iter_mut().find(|o| o.0 == produced);
            if let Some(open) = open {
                open.1 -= bits;
                if gone > PKT_BITS / 100.0 {
                    open.1 += gone;
                }
            }
        }
        // Acknowledged is what has no hole before it.
        while self
            .open
            .front()
            .is_some_and(|o| o.1 < 1.0 && o.0 + trip <= now)
        {
            self.open.pop_front();
        }
        self.oldest_ms = self.open.front().map_or(0, |o| now - o.0);
        let waiting = self.open.len() as f64 * media / PKT_BITS;
        line.input.rtt = line.base_rtt + queue_ms;
        line.input.buffer_size = waiting as i32;
        line.input.pkt_loss_total = (self.losses / PKT_BITS) as i64;
        line.delivery.sent_pkts = line.sent as u64;
        line.delivery.acked_pkts = line
            .delivery
            .acked_pkts
            .max((line.sent - waiting).max(0.0) as u64);
        line.delivery.retransmitted_pkts = (self.repairs / PKT_BITS) as u64;
        line.delivery.oldest_unacked_ms = self.oldest_ms;
        (line.control().new_bitrate / 1_000, self.oldest_ms)
    }

    fn run(&mut self, ms: u64) -> Vec<(i32, u64)> {
        (0..ms / TICK_MS).map(|_| self.tick()).collect()
    }
}

/// A short queue adds little to the round trip, so the age of the media has to
/// end the growth, and with a short latency before it is too late.
#[test]
fn a_short_queue_is_not_overrun_when_the_latency_is_short() {
    for (queue_ms, radio_loss) in [(10.0, 0.0), (30.0, 0.02), (75.0, 0.0), (30.0, 0.1)] {
        let mut line = ShortQueue::new(4_000.0, 100.0, 500, queue_ms);
        line.radio_loss = radio_loss;
        line.run(20_000);
        let steps = line.run(60_000);
        let targets: Vec<i32> = steps.iter().map(|step| step.0).collect();
        let expired = steps.iter().filter(|step| step.1 > 500).count();
        let name = format!("{queue_ms} ms, {radio_loss} lost");
        let peak = targets.iter().max().expect("a target");
        assert!(*peak < 4_800, "{name}: up to {peak}");
        assert!(mean(&targets) > 2_800.0, "{name}: {}", mean(&targets));
        assert!(expired < 300, "{name}: {expired} of {}", steps.len());
    }
}

/// The age of the oldest packet grows while nothing comes back. Before that is an
/// interruption, it is not yet a sign of a full line either.
#[test]
fn the_start_of_an_interruption_does_not_cut() {
    let mut line = Line::with(8_000.0, 250.0, 500, AimdConfig::default());
    line.runner.update_bounds(300_000, 1_000_000);
    line.run(10_000);
    let targets: Vec<i32> = (0..50)
        .map(|_| {
            line.delivery.oldest_unacked_ms += TICK_MS;
            line.delivery.sent_pkts += 2;
            line.input.buffer_size += 2;
            line.control().new_bitrate / 1_000
        })
        .collect();
    assert_eq!(lowest(&targets), 1_000);
}

/// Media that waits before the socket is as late as media inside it.
#[test]
fn a_backlog_before_the_socket_counts_as_late() {
    let with_backlog = |ms| {
        let mut line = Line::new(8_000.0, 60.0);
        line.run(5_000);
        lowest(&line.run_with(1_000, |line| line.delivery.backlog_ms = ms))
    };
    assert_eq!(with_backlog(400), 6_000);
    assert!(with_backlog(600) < 5_000);
}

/// What was sent and what is buffered are two readings. Packets between them can
/// make the count of the delivered go back a little.
#[test]
fn a_count_that_goes_back_is_no_new_line_and_no_answer() {
    let mut line = Line::new(4_000.0, 60.0);
    line.run(30_000);
    let mut back = false;
    let flickering = line.run_with(20_000, |line| {
        back = !back;
        line.delivery.acked_pkts -= 10 * u64::from(back);
    });
    let mut steady = Line::new(4_000.0, 60.0);
    steady.run(30_000);
    let steady = steady.run(20_000);
    assert!(
        (mean(&flickering) - mean(&steady)).abs() < 200.0,
        "{} and {}",
        mean(&flickering),
        mean(&steady)
    );

    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.input.buffer_size = 1_000;
    let acked = line.delivery.acked_pkts;
    line.delivery.oldest_unacked_ms = 1_900;
    let targets: Vec<i32> = (0..100)
        .map(|step| {
            line.delivery.acked_pkts = acked - step % 2;
            line.control().new_bitrate / 1_000
        })
        .collect();
    assert_eq!(lowest(&targets[13..]), lowest(&targets[..13]));
}

/// Other transports measure no round trip. Nothing then speaks against the maximum,
/// also after a standby at the minimum.
#[test]
fn without_a_round_trip_the_rate_returns_to_the_maximum() {
    let cfg = Config {
        balancer: BalancerKind::Aimd,
        ..Config::default()
    };
    let mut runner = BalancerRunner::new(&cfg, None, 2_000, 1316).expect("runner init");
    let mut input = BalancerInput {
        buffer_size: 0,
        rtt: 0.0,
        send_rate_mbps: 0.0,
        timestamp: 0,
        pkt_loss_total: 0,
        pkt_retrans_total: 0,
    };
    let mut run = |runner: &mut BalancerRunner, ms: u64| -> Vec<i32> {
        (0..ms / TICK_MS)
            .map(|_| {
                input.timestamp += TICK_MS;
                runner.step(&input).new_bitrate / 1_000
            })
            .collect()
    };
    assert_eq!(lowest(&run(&mut runner, 2_000)), 6_000);
    runner.update_bounds(300_000, 300_000);
    assert_eq!(run(&mut runner, 2_000).last(), Some(&300));
    runner.update_bounds(300_000, 6_000_000);
    let back = run(&mut runner, 10_000);
    assert!(reached(&back, 6_000) <= 5_000, "{}", reached(&back, 6_000));
}

/// With the account of a connection, a missing round trip is a reading that failed.
#[test]
fn a_failed_reading_is_no_reason_to_grow() {
    let mut line = Line::new(4_000.0, 60.0);
    line.run(30_000);
    let before = line.rate as i32 / 1_000;
    line.input.rtt = 0.0;
    for _ in 0..100 {
        let target = line.control().new_bitrate / 1_000;
        assert!(target <= before, "{target} after {before}");
    }
}

/// A library without the packet account still knows that the peer doesn't answer.
/// The frozen round trip of the dead link is then no reason to cut, and a missing
/// one no reason to grow.
#[test]
fn a_hold_counts_without_an_account_of_the_packets() {
    let mut line = Line::new(8_000.0, 60.0);
    line.run(10_000);
    line.input.rtt = 900.0;
    line.input.buffer_size = 1_000;
    let held = |line: &mut Line, ms: u64| -> Vec<i32> {
        (0..ms / TICK_MS)
            .map(|_| {
                line.now += TICK_MS;
                line.input.timestamp = line.now;
                let out = line.runner.step_with_delivery(&line.input, None, true);
                out.new_bitrate / 1_000
            })
            .collect()
    };
    assert_eq!(lowest(&held(&mut line, 3_000)), 6_000);

    let mut line = Line::new(4_000.0, 60.0);
    line.run(30_000);
    let before = line.rate as i32 / 1_000;
    line.input.rtt = 0.0;
    let during = held(&mut line, 10_000);
    assert_eq!(during.iter().max(), Some(&before));
}

/// Growth speeds up while a line takes it. Time spent at the maximum is no growth.
#[test]
fn time_at_the_maximum_does_not_speed_up_growth() {
    let first_raise = |at_maximum_ms| {
        let mut line = Line::new(20_000.0, 60.0);
        line.runner.update_bounds(300_000, 3_000_000);
        line.run(at_maximum_ms);
        line.runner
            .resume(300_000, 3_000_000, Some(3_000_000), line.now);
        line.run(at_maximum_ms);
        line.runner.update_bounds(300_000, 12_000_000);
        let after = line.run(5_000);
        after
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .find(|raise| *raise > 0)
    };
    assert_eq!(first_raise(30_000), first_raise(1_000));
}

/// Counters and clocks come from the transport. None of them may overflow.
#[test]
fn counters_at_their_limit_are_survived() {
    let mut line = Line::new(8_000.0, 60.0);
    line.now = u64::MAX - 10_000;
    line.run(5_000);
    line.input.pkt_loss_total = i64::MAX;
    line.delivery.dropped_pkts = u64::MAX;
    // Too slow for the minimum, so the cuts go on until the clock ends.
    line.capacity = 200_000.0;
    let last = line.run((u64::MAX - line.now) / TICK_MS * TICK_MS);
    assert_eq!(last.last(), Some(&300));
}

//! The picture goes dark, so the encoder sends almost nothing, and comes back.
//! The target must not grow meanwhile: the quiet line shows nothing about what it
//! carries, and the stream would resume at a rate that was never tried.
//!
//! The controllers run on a modelled line with a rate limit, a queue that loses
//! what does not fit, and the repairs of those losses. The steps around them are
//! the ones of the engine's control loop.

use cerastream_bitrate::{BalancerInput, BalancerKind, BalancerRunner, Config, Delivery};

const TICK_MS: u64 = 20;
const TICK_S: f64 = TICK_MS as f64 / 1_000.0;
const PKT_BITS: f64 = 1_316.0 * 8.0;
const BASE_RTT: f64 = 30.0;
const QUEUE_MS: f64 = 800.0;
const FLOOR: i32 = 300_000;
const CEILING: i32 = 10_000_000;

/// What the encoder makes of its target with a picture, without one, and in the
/// first second after the picture came back.
const PICTURE: f64 = 1.1;
const DARK_BPS: f64 = 216_000.0;
const RETURN: f64 = 1.35;

/// The source is dark for this long before the program leaves it.
const UNNOTICED_MS: u64 = 9_600;

const MEASURING: [BalancerKind; 2] = [BalancerKind::Adaptive, BalancerKind::Aimd];

struct Stream {
    runner: BalancerRunner,
    now: u64,
    capacity: f64,
    queue: f64,
    repairs: f64,
    sent: f64,
    repaired: f64,
    acked: f64,
    lost: f64,
    target: i32,
    saved: i32,
}

impl Stream {
    fn new(balancer: BalancerKind, capacity_kbps: f64) -> Self {
        let cfg = Config {
            balancer,
            min_bitrate: FLOOR / 1_000,
            max_bitrate: CEILING / 1_000,
            ..Config::default()
        };
        Self {
            runner: BalancerRunner::new(&cfg, None, 2_000, 1_316).expect("runner init"),
            now: 1_000,
            capacity: capacity_kbps * 1_000.0,
            queue: 0.0,
            repairs: 0.0,
            sent: 0.0,
            repaired: 0.0,
            acked: 0.0,
            lost: 0.0,
            target: CEILING,
            saved: CEILING,
        }
    }

    /// Starts at `bps` instead of at the ceiling.
    fn starting_at(mut self, bps: i32) -> Self {
        self.runner.resume(FLOOR, CEILING, Some(bps), self.now);
        self.target = bps;
        self
    }

    /// One tick with `media_bps` from the encoder.
    fn tick(&mut self, media_bps: f64) {
        let media = media_bps * TICK_S;
        let repairs = std::mem::take(&mut self.repairs);
        let room = self.capacity * TICK_S;
        let waiting = self.queue + media + repairs;
        let through = waiting.min(room);
        let longest = self.capacity * QUEUE_MS / 1_000.0;
        self.queue = (waiting - through).min(longest);
        let lost = waiting - through - self.queue;
        self.repairs = lost;
        self.lost += lost;
        self.sent += media;
        self.repaired += repairs;
        self.acked += through;

        self.now += TICK_MS;
        let rtt = BASE_RTT + self.queue / self.capacity * 1_000.0;
        let packets = |bits: f64| (bits / PKT_BITS) as u64;
        let input = BalancerInput {
            buffer_size: packets(self.queue + through * BASE_RTT / TICK_MS as f64) as i32,
            rtt,
            send_rate_mbps: (media + repairs) / TICK_S / 1e6,
            timestamp: self.now,
            pkt_loss_total: packets(self.lost) as i64,
            pkt_retrans_total: packets(self.repaired) as i64,
        };
        let delivery = Delivery {
            connection: 1,
            backlog_ms: 0,
            oldest_unacked_ms: rtt as u64,
            sent_pkts: packets(self.sent),
            retransmitted_pkts: packets(self.repaired),
            acked_pkts: packets(self.acked),
            dropped_pkts: 0,
        };
        self.target = self
            .runner
            .step_with_delivery(&input, Some(&delivery), false)
            .new_bitrate;
    }

    /// `ms` with a stream of `share` of the target; returns the targets.
    fn picture(&mut self, ms: u64, share: f64) -> Vec<i32> {
        self.run(ms, |target| f64::from(target) * share)
    }

    fn dark(&mut self, ms: u64) -> Vec<i32> {
        self.run(ms, |_| DARK_BPS)
    }

    fn run(&mut self, ms: u64, media: impl Fn(i32) -> f64) -> Vec<i32> {
        (0..ms / TICK_MS)
            .map(|_| {
                self.tick(media(self.target));
                self.saved = self.target.min(self.runner.proven_bps());
                self.target
            })
            .collect()
    }

    fn standby(&mut self, ms: u64) {
        self.runner.update_bounds(FLOOR, FLOOR);
        for _ in 0..ms / TICK_MS {
            self.tick(DARK_BPS);
        }
        self.runner
            .resume(FLOOR, CEILING, Some(self.saved), self.now);
        // The controllers hand out full steps of 100 kbit/s.
        self.target = self.saved / 100_000 * 100_000;
    }
}

/// One increase at most: the last one before the gap shows.
fn one_step_above(bps: i32) -> i32 {
    bps + bps / 4 + 100_000
}

fn highest(targets: &[i32]) -> i32 {
    targets.iter().copied().max().expect("a target")
}

fn lowest(targets: &[i32]) -> i32 {
    targets.iter().copied().min().expect("a target")
}

#[test]
fn the_target_does_not_grow_while_the_picture_is_dark() {
    for balancer in MEASURING {
        for dark_ms in [UNNOTICED_MS, 60_000] {
            let mut stream = Stream::new(balancer, 4_000.0);
            stream.picture(20_000, PICTURE);
            let before = stream.target;
            let dark = highest(&stream.dark(dark_ms));
            assert!(
                dark <= one_step_above(before),
                "{balancer:?}: {before} to {dark} in {dark_ms} ms"
            );
        }
    }
}

#[test]
fn a_returning_picture_resumes_at_a_rate_the_line_has_carried() {
    for balancer in MEASURING {
        let mut stream = Stream::new(balancer, 4_000.0);
        stream.picture(20_000, PICTURE);
        for flap in 1..=10 {
            let before = stream.target;
            let overloaded = stream.queue > stream.capacity * 0.2;
            let dark = lowest(&stream.dark(UNNOTICED_MS));
            // The cut for a queue from before the gap may fall into it.
            let carried = if overloaded { dark.min(before) } else { before };
            stream.standby(1_000);
            let resumed = stream.target;
            assert!(
                (carried / 5 * 4..=before).contains(&resumed),
                "{balancer:?}, flap {flap}: {carried} of {before} before, {resumed} after"
            );

            let lost = stream.lost;
            let mut after = stream.picture(1_000, RETURN);
            after.extend(stream.picture(2_000, PICTURE));
            if f64::from(resumed) * RETURN < stream.capacity * (1.0 + QUEUE_MS / 1_000.0) {
                assert_eq!(stream.lost, lost, "{balancer:?}, flap {flap}: losses");
            }
            after.extend(stream.picture(11_000, PICTURE));
            assert!(
                balancer == BalancerKind::Aimd || lowest(&after) > FLOOR,
                "{balancer:?}, flap {flap}: fell to the floor from {resumed}"
            );
        }
    }
}

/// A short dark time passes without standby.
#[test]
fn growth_goes_on_with_the_picture() {
    for balancer in MEASURING {
        let mut stream = Stream::new(balancer, 20_000.0).starting_at(3_000_000);
        stream.picture(2_000, PICTURE);
        let dark = *stream.dark(5_000).last().expect("a target");
        let back = highest(&stream.picture(1_500, PICTURE));
        assert!(back > dark, "{balancer:?}: still {back}");
    }
}

/// An encoder rarely hits its target. One that stays somewhat below it still gets
/// the growth of one that does, also where the rounding of a target weighs most.
#[test]
fn a_stream_somewhat_below_its_target_grows_as_one_at_it() {
    for balancer in MEASURING {
        for start in [FLOOR, 330_000, 2_000_000] {
            let grown = |share| {
                Stream::new(balancer, 50_000.0)
                    .starting_at(start)
                    .picture(60_000, share)
            };
            let full = grown(1.0);
            assert_eq!(full.last(), Some(&CEILING), "{balancer:?} from {start}");
            assert_eq!(grown(0.8), full, "{balancer:?} from {start}");
        }
    }
}

/// RTMP and RIST report no round trip and no current send rate.
#[test]
fn a_transport_without_measurements_grows_on() {
    for balancer in MEASURING {
        let mut runner = Stream::new(balancer, 4_000.0).runner;
        runner.resume(FLOOR, CEILING, Some(1_000_000), 1_000);
        let target = (1..=3_000)
            .map(|tick| {
                let input = BalancerInput {
                    buffer_size: 0,
                    rtt: 0.0,
                    send_rate_mbps: 0.1,
                    timestamp: 1_000 + tick * TICK_MS,
                    pkt_loss_total: 0,
                    pkt_retrans_total: 0,
                };
                runner.step_with_delivery(&input, None, false).new_bitrate
            })
            .last();
        assert_eq!(target, Some(CEILING), "{balancer:?}");
    }
}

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
/// A still picture on H.265 at its least.
const STILL: f64 = 0.55;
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
    /// Every target with the source on, the last at the end.
    targets: Vec<i32>,
    bounds: (i32, i32),
    /// The peer doesn't answer, so the egress holds the media back.
    held: bool,
    /// Share of the send rate that the sampled reading shows.
    sampled: f64,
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
            targets: Vec::new(),
            bounds: (FLOOR, CEILING),
            held: false,
            sampled: 1.0,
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
            send_rate_mbps: (media + repairs) / TICK_S / 1e6 * self.sampled,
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
            .step_with_delivery(&input, Some(&delivery), self.held)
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
                self.targets.push(self.target);
                self.target
            })
            .collect()
    }

    /// Ends with the first target after it.
    fn standby(&mut self, ms: u64) {
        self.runner.update_bounds(FLOOR, FLOOR);
        for _ in 0..ms / TICK_MS {
            self.tick(DARK_BPS);
        }
        let (min, max) = self.bounds;
        self.runner.resume(min, max, Some(self.saved), self.now);
        self.tick(DARK_BPS);
    }

    fn limit(&mut self, min: i32, max: i32) {
        self.bounds = (min, max);
        self.runner.retune(min, max);
    }
}

/// The times of the increases, in ms from the start of `targets`, and their results.
fn increases(before: i32, targets: &[i32]) -> Vec<(u64, i32)> {
    let mut last = before;
    let mut increases = Vec::new();
    for (tick, &target) in (1..).zip(targets) {
        if target > last {
            increases.push((tick * TICK_MS, target));
        }
        last = target;
    }
    increases
}

/// The target after the first cut, or the one before where there is none.
fn after_first_cut(before: i32, targets: &[i32]) -> i32 {
    let mut last = before;
    for &target in targets {
        if target < last {
            return target.min(before);
        }
        last = target;
    }
    before
}

fn lowest(targets: &[i32]) -> i32 {
    targets.iter().copied().min().expect("a target")
}

#[test]
fn the_target_does_not_grow_while_the_picture_is_dark() {
    for balancer in MEASURING {
        for (picture_ms, dark_ms) in [
            (20_000, UNNOTICED_MS),
            (10_740, UNNOTICED_MS),
            (20_000, 60_000),
        ] {
            let mut stream = Stream::new(balancer, 4_000.0);
            stream.picture(picture_ms, PICTURE);
            let before = stream.target;
            let dark = increases(before, &stream.dark(dark_ms));
            // The one that was due, while the stream from before still counts.
            let step = if balancer == BalancerKind::Adaptive {
                before / 30 + 30_000 + 100_000
            } else {
                before / 4 + 100_000
            };
            assert!(
                dark.len() <= 1
                    && dark
                        .iter()
                        .all(|&(at, target)| at <= 300 && target <= before + step),
                "{balancer:?}: {before}, then {dark:?} in {dark_ms} ms"
            );
        }
    }
}

/// A queue this long before the gap has a cut pending, which may fall into the gap.
/// The target before it was more than the line carried.
const OVERLOAD_MS: f64 = 200.0;

/// A raised target has to be filled for this long to count as carried.
const PROOF_MS: u64 = 300;

/// One gap and the standby it leads to. The rate after it is at most the last one
/// with a picture, and at least four fifths of the last one carried.
fn flap(stream: &mut Stream, context: &str) {
    let before = stream.target;
    let overloaded = stream.queue > stream.capacity * OVERLOAD_MS / 1_000.0;
    let latest = stream.targets.len() - (PROOF_MS / TICK_MS) as usize;
    let mut carried = lowest(&stream.targets[latest..]);
    let dark = stream.dark(UNNOTICED_MS);
    if overloaded {
        carried = after_first_cut(carried, &dark);
    }
    stream.standby(1_000);
    let resumed = stream.target;
    assert!(
        (carried / 5 * 4..=before).contains(&resumed),
        "{context}: {carried} carried, {before} before, {resumed} after"
    );
}

#[test]
fn a_returning_picture_resumes_at_a_rate_the_line_has_carried() {
    for balancer in MEASURING {
        let mut stream = Stream::new(balancer, 4_000.0);
        stream.picture(20_000, PICTURE);
        for number in 1..=10 {
            let context = format!("{balancer:?}, flap {number}");
            flap(&mut stream, &context);

            let resumed = stream.target;
            let lost = stream.lost;
            let mut after = stream.picture(1_000, RETURN);
            after.extend(stream.picture(2_000, PICTURE));
            if f64::from(resumed) * RETURN < stream.capacity * (1.0 + QUEUE_MS / 1_000.0) {
                assert_eq!(stream.lost, lost, "{context}: losses");
            }
            after.extend(stream.picture(11_000, PICTURE));
            assert!(
                balancer == BalancerKind::Aimd || lowest(&after) > FLOOR,
                "{context}: fell to the floor from {resumed}"
            );
        }
    }
}

/// The gap can begin at any point of the growth, also right at an increase.
#[test]
fn the_moment_of_the_gap_makes_no_difference() {
    for balancer in MEASURING {
        for picture_ms in (10_000..16_000).step_by(TICK_MS as usize) {
            let mut stream = Stream::new(balancer, 4_000.0);
            stream.picture(picture_ms, PICTURE);
            flap(&mut stream, &format!("{balancer:?} after {picture_ms} ms"));
        }
    }
}

/// A floor lifts the target without asking what the line carries.
#[test]
fn a_floor_raised_in_the_dark_is_no_rate_to_resume_at() {
    for balancer in MEASURING {
        let mut stream = Stream::new(balancer, 4_000.0).starting_at(3_000_000);
        stream.picture(2_000, PICTURE);
        let before = stream.target;
        stream.limit(8_000_000, CEILING);
        stream.dark(UNNOTICED_MS);
        stream.limit(FLOOR, CEILING);
        stream.dark(100);
        stream.standby(1_000);
        let resumed = stream.target;
        assert!(
            (before / 5 * 4..=before).contains(&resumed),
            "{balancer:?}: {before} before, {resumed} after"
        );
    }
}

/// A cut counts though the stream never filled its target.
#[test]
fn a_half_filled_target_resumes_no_higher_than_it_was() {
    for balancer in MEASURING {
        let mut stream = Stream::new(balancer, 4_000.0);
        stream.picture(20_000, 0.5);
        let before = stream.target;
        assert!(before < CEILING, "{balancer:?}: no cut");
        stream.standby(1_000);
        assert!(stream.target <= before, "{balancer:?}: {}", stream.target);
    }
}

/// A short dark time passes without standby.
#[test]
fn growth_goes_on_within_a_second_of_the_picture() {
    for balancer in MEASURING {
        for share in [PICTURE, 0.8, STILL] {
            for dark_ms in [5_000, UNNOTICED_MS] {
                let mut stream = Stream::new(balancer, 20_000.0).starting_at(3_000_000);
                stream.picture(2_000, PICTURE);
                let dark = *stream.dark(dark_ms).last().expect("a target");
                let back = stream.picture(1_000, share);
                assert!(
                    !increases(dark, &back).is_empty(),
                    "{balancer:?}: still {dark} at a share of {share}"
                );
            }
        }
    }
}

/// The growth of a filled stream before this check existed: the first increases from
/// 2 Mbit/s on an empty line.
const GROWTH: [(BalancerKind, [(u64, i32); 6]); 2] = [
    (
        BalancerKind::Adaptive,
        [
            (1_040, 2_100_000),
            (1_560, 2_200_000),
            (2_080, 2_400_000),
            (2_600, 2_500_000),
            (3_120, 2_600_000),
            (3_640, 2_700_000),
        ],
    ),
    (
        BalancerKind::Aimd,
        [
            (500, 2_100_000),
            (1_000, 2_300_000),
            (1_500, 2_600_000),
            (2_000, 3_100_000),
            (2_500, 3_900_000),
            (3_000, 4_900_000),
        ],
    ),
];

/// An encoder rarely hits its target. One that stays somewhat below it still grows as
/// one that does.
#[test]
fn a_stream_somewhat_below_its_target_keeps_its_growth() {
    for (balancer, growth) in GROWTH {
        for share in [STILL, 0.8, 1.0, PICTURE] {
            let start = 2_000_000;
            let mut stream = Stream::new(balancer, 50_000.0).starting_at(start);
            let grown = increases(start, &stream.picture(10_000, share));
            assert_eq!(grown[..growth.len()], growth, "{balancer:?} at {share}");
        }
    }
}

/// The handed-out target is a full step of 100 kbit/s, and near the floor that is a
/// large share of it.
#[test]
fn a_stream_near_the_floor_reaches_the_ceiling() {
    for balancer in MEASURING {
        for start in [FLOOR, 330_000] {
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

/// A tick in which the media is held back doesn't start the count over.
#[test]
fn short_holds_do_not_stop_the_growth() {
    for balancer in MEASURING {
        let start = 3_000_000;
        let mut stream = Stream::new(balancer, 20_000.0).starting_at(start);
        for _ in 0..6 {
            stream.picture(500, PICTURE);
            stream.held = true;
            stream.picture(TICK_MS, PICTURE);
            stream.held = false;
        }
        assert!(
            stream.target >= start + 500_000,
            "{balancer:?}: {}",
            stream.target
        );
    }
}

/// Two threads read the socket's counters, and each read starts the sampled rate over,
/// so a reading may miss most of a burst.
#[test]
fn a_sampled_rate_that_reads_low_does_not_stop_the_growth() {
    for balancer in MEASURING {
        let grown = |sampled| {
            let mut stream = Stream::new(balancer, 20_000.0).starting_at(3_000_000);
            stream.sampled = sampled;
            stream.picture(10_000, PICTURE)
        };
        assert_eq!(grown(0.3), grown(1.0), "{balancer:?}");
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

/// Nothing is sent while the media is held back, so the window of before stays full.
#[test]
fn the_target_does_not_grow_while_the_media_is_held_back() {
    for balancer in MEASURING {
        for share in [0.8, PICTURE] {
            let mut stream = Stream::new(balancer, 4_000.0).starting_at(3_000_000);
            stream.picture(2_000, share);
            let before = stream.target;
            stream.held = true;
            let held = increases(before, &stream.run(UNNOTICED_MS, |_| 0.0));
            stream.held = false;
            assert_eq!(held, [], "{balancer:?} from {before}");
            let back = stream.picture(1_000, RETURN);
            assert!(lowest(&back) > FLOOR, "{balancer:?}: fell to the floor");
        }
    }
}

/// With increases closer together than a target takes to prove itself, the ones before
/// the latest still count.
#[test]
fn quick_increases_do_not_put_off_the_proof() {
    for balancer in MEASURING {
        for interval in [100, 200, 280] {
            let mut cfg = Config {
                balancer,
                min_bitrate: FLOOR / 1_000,
                max_bitrate: CEILING / 1_000,
                ..Config::default()
            };
            cfg.adaptive.incr_interval = interval;
            cfg.aimd.incr_interval = interval;
            let mut stream = Stream::new(balancer, 20_000.0);
            stream.runner = BalancerRunner::new(&cfg, None, 2_000, 1_316).expect("runner init");
            let mut stream = stream.starting_at(3_000_000);
            stream.picture(1_400, PICTURE);
            assert!(stream.target > 3_000_000, "{balancer:?}: no growth");
            flap(&mut stream, &format!("{balancer:?}, every {interval} ms"));
        }
    }
}

/// Less than half the target is no picture to grow on, however long it lasts.
#[test]
fn a_stream_below_half_its_target_does_not_grow() {
    for balancer in MEASURING {
        let start = 2_000_000;
        let mut stream = Stream::new(balancer, 50_000.0).starting_at(start);
        let grown = increases(start, &stream.picture(10_000, 0.45));
        assert!(
            grown.iter().all(|&(at, _)| at <= 600),
            "{balancer:?}: {grown:?}"
        );
    }
}

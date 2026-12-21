use std::time::Instant;

use super::*;

const TARGET: u32 = 3_600;
const MIN: u32 = 300;
const TICK: u64 = 20;
/// A keyframe every 60 frames, as the engine's encoders run.
const GOP: u64 = 60;

/// A picture by its frame sizes, in bytes.
#[derive(Debug, Clone, Copy)]
struct Picture {
    key: u64,
    other: u64,
}

/// Fills a 3600 kbit/s target at 30 frames a second.
const MOTION: Picture = Picture {
    key: 120_000,
    other: 15_000,
};
/// Black at 1080p, as MPP codes it on H.264 and H.265.
const BLACK: Picture = Picture {
    key: 430,
    other: 80,
};
/// A still card: a large keyframe, and frames after it smaller than black's
/// threshold.
const STILL: Picture = Picture {
    key: 100_000,
    other: 300,
};

/// The encoder's frames and the guard, stepped together.
struct Run {
    meter: CodedMeter,
    burst: CutBurst,
    now: u64,
    /// Frames since the session began, at 30 a second.
    frame: u64,
    since_key: u64,
    /// A keyframe the guard asked for, coded with the next frame.
    key_asked: bool,
    /// Whether the encoder codes a keyframe it was asked for.
    honours_asks: bool,
    asks: usize,
    /// The controller's minimum.
    min: u32,
}

impl Run {
    fn new() -> Self {
        let meter = CodedMeter::new(Instant::now());
        meter.start(0);
        Self {
            meter,
            burst: CutBurst::default(),
            now: 0,
            frame: 0,
            since_key: 0,
            key_asked: false,
            honours_asks: true,
            asks: 0,
            min: MIN,
        }
    }

    fn frame_ms(frame: u64) -> u64 {
        frame * 1_000 / 30
    }

    /// Steps `ms` showing `picture`; the plan of every tick.
    fn run(&mut self, ms: u64, target: u32, picture: Picture) -> Vec<Plan> {
        self.run_frames(
            ms,
            target,
            |_, key| {
                if key {
                    picture.key
                } else {
                    picture.other
                }
            },
        )
    }

    /// Steps `ms`, frame `n` of the run `bytes(n, key)` large.
    fn run_frames(&mut self, ms: u64, target: u32, bytes: impl Fn(u64, bool) -> u64) -> Vec<Plan> {
        let end = self.now + ms;
        let first = self.frame;
        let mut plans = Vec::new();
        while self.now < end {
            self.now += TICK;
            while Self::frame_ms(self.frame) <= self.now {
                let key =
                    self.since_key.is_multiple_of(GOP) || (self.key_asked && self.honours_asks);
                if key {
                    self.since_key = 0;
                    self.key_asked = false;
                }
                self.since_key += 1;
                self.meter.push(
                    Self::frame_ms(self.frame),
                    bytes(self.frame - first, key),
                    key,
                );
                self.frame += 1;
            }
            let plan = self.burst.plan(self.now, target, self.min, &self.meter);
            if plan.keyframe {
                self.asks += 1;
                self.key_asked = true;
            }
            plans.push(plan);
        }
        plans
    }
}

fn live(plan: &Plan) -> bool {
    plan.encoder_kbps == TARGET && !plan.floor
}

fn resting(plan: &Plan) -> bool {
    plan.encoder_kbps == TARGET / 4 && plan.floor
}

/// A run that rests on black after two seconds of motion.
fn rested() -> Run {
    let mut run = Run::new();
    run.run(2_000, TARGET, MOTION);
    let plans = run.run(3_000, TARGET, BLACK);
    assert!(plans.last().is_some_and(resting), "{plans:?}");
    run.asks = 0;
    run
}

#[test]
fn a_picture_that_fills_its_target_never_rests() {
    let mut run = Run::new();
    assert!(run.run(10_000, TARGET, MOTION).iter().all(live));
    // A still card that fills half of it, as H.265 does, neither.
    let half = Picture {
        key: 60_000,
        other: 7_500,
    };
    assert!(run.run(10_000, TARGET, half).iter().all(live));
    assert_eq!(run.asks, 0);
}

#[test]
fn a_still_picture_after_motion_never_rests_and_asks_a_keyframe_every_ten_seconds() {
    let mut run = Run::new();
    run.run(2_000, TARGET, MOTION);
    let plans = run.run(20_000, TARGET, STILL);
    assert!(plans.iter().all(live), "{plans:?}");
    // Its frames look like black; its keyframe does not. The ask comes once when
    // it goes dark and again once [`LIVE_ASK_MS`] has passed.
    assert_eq!(run.asks, 2);
}

/// The reviewed case: a still asked about, motion, then black shorter than the
/// ten seconds between live asks. The motion rearms the ask, so the black rests
/// before the motion comes back.
#[test]
fn black_after_motion_after_an_asked_still_rests_before_the_motion_returns() {
    let mut run = Run::new();
    let cut = |n: u64, key: bool| {
        let picture = match n {
            0..=31 => STILL,
            32..=92 => MOTION,
            93..=137 => BLACK,
            _ => MOTION,
        };
        if key {
            picture.key
        } else {
            picture.other
        }
    };
    let plans = run.run_frames(6_000, TARGET, cut);
    let at = |ms: u64| &plans[(ms / TICK - 1) as usize];
    // The still asked once; so does the black, whose answer is black, and the
    // motion that wakes the rest.
    assert_eq!(run.asks, 3);
    let back = Run::frame_ms(138);
    assert!(at(back).floor, "{plans:?}");
    let rested = plans.iter().position(|p| p.floor).expect("rests") as u64 * TICK;
    assert!(rested > Run::frame_ms(93), "{rested}");
}

/// The reviewed case: at a 200 kbit/s target with a 50 kbit/s minimum the rest
/// request is 50 kbit/s, and black's own 19 kbit/s must not wake it. A picture at
/// that request does.
#[test]
fn black_at_a_low_target_stays_resting_and_a_picture_at_its_request_wakes() {
    let mut run = Run::new();
    run.min = 50;
    let target = 200;
    // Fills 200 kbit/s.
    let low = Picture {
        key: 8_000,
        other: 700,
    };
    run.run(2_000, target, low);
    let plans = run.run(3_000, target, BLACK);
    let first_rest = plans.iter().position(|p| p.floor).expect("rests");
    assert!(plans[first_rest..].iter().all(|p| p.floor));
    assert_eq!(plans[first_rest].encoder_kbps, 50);
    let plans = run.run(10_000, target, BLACK);
    assert!(plans.iter().all(|p| p.floor), "{plans:?}");
    // At the rest request: 208 bytes a frame, keyframes below black's line.
    let at_request = Picture {
        key: 1_500,
        other: 208,
    };
    let plans = run.run(3_000, target, at_request);
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    assert!(wake as u64 * TICK <= WAKE_WINDOW_MS + 2 * TICK, "{wake}");
}

#[test]
fn a_dark_picture_asks_a_keyframe_and_rests_on_a_black_one() {
    let mut run = Run::new();
    // The last natural keyframe is one of the motion's.
    run.run(2_500, TARGET, MOTION);
    let plans = run.run(3_000, TARGET, BLACK);
    let first_rest = plans.iter().position(|p| p.floor).expect("rests");
    let asked = plans.iter().position(|p| p.keyframe).expect("asks");
    assert_eq!(run.asks, 1);
    // Once the window holds no more than a tenth of the target: about 0.9 s of
    // black, then the asked keyframe.
    let rested_after = first_rest as u64 * TICK;
    assert!(rested_after <= REST_WINDOW_MS + 3 * TICK, "{rested_after}");
    assert!(first_rest > asked && first_rest - asked <= 3, "{plans:?}");
    assert!(plans[first_rest..].iter().all(resting));
    assert!(plans[first_rest..].iter().all(|p| !p.keyframe));
}

#[test]
fn a_dark_picture_on_an_encoder_that_ignores_the_ask_rests_on_its_next_keyframe() {
    let mut run = Run::new();
    run.honours_asks = false;
    run.run(2_500, TARGET, MOTION);
    let plans = run.run(5_000, TARGET, BLACK);
    let first_rest = plans.iter().position(|p| p.floor).expect("rests");
    assert_eq!(run.asks, 1);
    // The natural keyframe at 4 s is the first black one.
    let rested_at = 2_500 + (first_rest as u64 + 1) * TICK;
    assert!(
        (4_000..=4_000 + 2 * TICK).contains(&rested_at),
        "{rested_at}"
    );
}

#[test]
fn a_still_picture_after_black_wakes_on_its_keyframe_and_stays_live() {
    let mut run = rested();
    // The first frame after the cut is coded at the floor, then the still's own.
    let still = |n: u64, key: bool| match (n, key) {
        (_, true) => STILL.key,
        (0, false) => 200_000,
        _ => STILL.other,
    };
    let plans = run.run_frames(15_000, TARGET, still);
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    // The large frame asks a keyframe; the keyframe is not black.
    assert!(wake as u64 * TICK <= 3 * TICK + 2 * 34, "{wake}");
    // That one, and one once it is live again and its keyframe has left the window.
    assert!(run.asks <= 2, "{}", run.asks);
    let back = plans.iter().position(live).expect("comes back");
    let hold = (back - wake) as u64 * TICK;
    assert!((HOLD_MS..=HOLD_MS + TICK).contains(&hold), "{hold}");
    // A held still picture is dark by its bits but not by its keyframe.
    assert!(plans[wake..back]
        .iter()
        .all(|p| !p.floor && p.encoder_kbps == TARGET / 4));
    assert!(plans[back..].iter().all(live), "{plans:?}");
}

#[test]
fn a_still_picture_after_black_wakes_on_its_natural_keyframe_without_the_ask() {
    let mut run = rested();
    run.honours_asks = false;
    let plans = run.run(5_000, TARGET, STILL);
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    // At the latest one keyframe interval in.
    assert!(wake as u64 * TICK <= GOP * 1_000 / 30 + 2 * TICK, "{wake}");
    assert!(plans.iter().skip(wake).all(|p| !p.floor));
}

#[test]
fn the_picture_lifts_the_floor_and_the_target_returns_after_the_hold() {
    let mut run = rested();
    let plans = run.run(3_000, TARGET, MOTION);
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    assert!(wake as u64 * TICK <= 3 * TICK + 2 * 34, "{wake}");
    let back = plans.iter().position(live).expect("comes back");
    let hold = (back - wake) as u64 * TICK;
    assert!((HOLD_MS..=HOLD_MS + TICK).contains(&hold), "{hold}");
    assert!(plans[back..].iter().all(live));
}

/// The reviewed case: an H.265 still at about half the rest request, every frame
/// 2063 bytes, its keyframes as small as black's threshold.
#[test]
fn a_still_at_half_the_rest_request_wakes_on_its_sustained_output() {
    let mut run = rested();
    let frame = 2_063;
    assert!(frame * 8 * 1_000 <= BLACK_KEYFRAME_BITS_PER_KPIXEL * DEFAULT_PIXELS);
    let plans = run.run(
        5_000,
        TARGET,
        Picture {
            key: frame,
            other: frame,
        },
    );
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    assert!(wake as u64 * TICK <= WAKE_WINDOW_MS + TICK, "{wake}");
    assert!(plans[wake..].iter().all(|p| !p.floor), "{plans:?}");
    assert!(plans.last().is_some_and(live));
}

#[test]
fn a_lone_spike_on_black_never_lifts_the_floor() {
    let mut run = rested();
    // A 30 kB frame every two seconds on black, between its keyframes: alone, past
    // the wake threshold.
    let spike = |n: u64, key: bool| match (key, n % 60) {
        (true, _) => BLACK.key,
        (false, 30) => 30_000,
        _ => BLACK.other,
    };
    assert!(30_000 * 8 >= u64::from(TARGET / 4) * WAKE_WINDOW_MS * WAKE_FROM_PERCENT / 100);
    let plans = run.run_frames(10_000, TARGET, spike);
    assert!(plans.iter().all(|p| p.floor), "{plans:?}");
    // Each spike asks a keyframe; each answer is black.
    assert!((4..=5).contains(&run.asks), "{}", run.asks);
}

#[test]
fn keyframe_asks_while_resting_come_at_most_once_a_second() {
    let mut run = rested();
    run.honours_asks = false;
    // A 3 kB frame every third of a second: larger than black, too few to wake.
    let flicker = |n: u64, key: bool| match (key, n % 10) {
        (true, _) => BLACK.key,
        (false, 5) => 3_000,
        _ => BLACK.other,
    };
    let plans = run.run_frames(5_000, TARGET, flicker);
    assert!(plans.iter().all(|p| p.floor));
    let asks: Vec<usize> = plans
        .iter()
        .enumerate()
        .filter_map(|(i, p)| p.keyframe.then_some(i))
        .collect();
    assert!((4..=6).contains(&asks.len()), "{asks:?}");
    assert!(asks
        .windows(2)
        .all(|w| (w[1] - w[0]) as u64 * TICK >= KEYFRAME_ASK_MS));
}

#[test]
fn a_frame_too_small_for_a_picture_keeps_it_resting() {
    let mut run = rested();
    // Noise on a dark picture: a fifth of the rest request, every frame below
    // black's keyframe threshold.
    let noise = Picture {
        key: 700,
        other: 700,
    };
    assert!(700 * 8 * 30 < u64::from(TARGET / 4) * WAKE_FROM_PERCENT * 10);
    assert!(run.run(5_000, TARGET, noise).iter().all(|p| p.floor));
    assert_eq!(run.asks, 0);
}

#[test]
fn a_held_picture_that_goes_dark_with_a_black_keyframe_rests_at_once() {
    let mut run = rested();
    // Sustained output with black-sized keyframes wakes the guard; black follows.
    let blip = |n: u64, _key: bool| if n < 20 { 2_063 } else { BLACK.other };
    let plans = run.run_frames(3_000, TARGET, blip);
    let wake = plans.iter().position(|p| !p.floor).expect("wakes");
    let rest = wake
        + plans[wake..]
            .iter()
            .position(|p| p.floor)
            .expect("rests again");
    // Once the blip has left the window, before the hold ends.
    let blip_ends = 20 * 1_000 / 30;
    let rested_at = rest as u64 * TICK;
    assert!(
        rested_at <= blip_ends + DARK_AGAIN_WINDOW_MS + 2 * TICK,
        "{rested_at}"
    );
    assert!(((rest - wake) as u64 * TICK) < HOLD_MS);
    assert!(plans[wake..].iter().all(|p| p.encoder_kbps == TARGET / 4));
    // The output that ended the hold does not end the rest after it: the floor,
    // once back, stays for the black that follows.
    assert!(
        plans[rest..].iter().all(|p| p.floor),
        "{:?}",
        &plans[rest..]
    );
}

#[test]
fn a_picture_at_the_dark_line_asks_a_keyframe_at_most_every_ten_seconds() {
    let mut run = Run::new();
    // Just at the dark line of a 3600 kbit/s target: the frames other than
    // keyframes cross it back and forth, and every keyframe is a picture's.
    let pattern = |n: u64, key: bool| {
        if key {
            100_000
        } else if n % 4 < 2 {
            2_900
        } else {
            80
        }
    };
    let plans = run.run_frames(12_000, TARGET, pattern);
    assert!(plans.iter().all(live), "{plans:?}");
    assert!(run.asks <= 2, "{} asks", run.asks);
}

#[test]
fn a_still_that_spends_seconds_on_each_side_of_the_dark_line_keeps_the_ask_gap() {
    let mut run = Run::new();
    // A still at a 3600 kbit/s target whose frames other than keyframes code
    // 1200 bytes for 1.5 s, under the dark line, then 1700 for 2.5 s, over it but
    // far from filling the target. Every keyframe is a picture's.
    let pattern = |n: u64, key: bool| {
        if key {
            100_000
        } else if n % 120 < 45 {
            1_200
        } else {
            1_700
        }
    };
    let plans = run.run_frames(20_000, TARGET, pattern);
    assert!(plans.iter().all(live), "{plans:?}");
    assert!(run.asks <= 2, "{} asks", run.asks);
}

#[test]
fn the_rest_request_never_goes_below_the_minimum_or_above_the_target() {
    let mut run = Run::new();
    // Standby: the controller's bounds are the floor, so the target is the minimum.
    let plans = run.run(
        3_000,
        MIN,
        Picture {
            key: 400,
            other: 10,
        },
    );
    let rest = plans.last().copied().expect("plans");
    assert_eq!(
        rest,
        Plan {
            encoder_kbps: MIN,
            floor: true,
            keyframe: false,
        }
    );
    // Leaving standby raises the target while still resting.
    let plans = run.run(
        100,
        TARGET,
        Picture {
            key: 400,
            other: 10,
        },
    );
    assert!(plans.iter().all(resting));
}

#[test]
fn a_young_meter_says_nothing_and_a_silent_session_asks_a_keyframe() {
    let meter = CodedMeter::new(Instant::now());
    assert_eq!(meter.bits_within(5_000, 200), None);
    meter.start(1_000);
    assert_eq!(meter.bits_within(1_100, 200), None);
    assert_eq!(meter.bits_within(1_200, 200), Some(0));
    meter.push(1_150, 10, false);
    meter.push(1_200, 5, false);
    assert_eq!(meter.bits_within(1_200, 200), Some(120));
    assert_eq!(meter.bits_within(1_200, 40), Some(40));
    // A session that has no frames for a second asks for a keyframe, and rests on
    // a black one.
    let mut burst = CutBurst::default();
    let plan = burst.plan(2_200, TARGET, MIN, &meter);
    assert!(plan.keyframe && !plan.floor, "{plan:?}");
    assert!(!burst.plan(2_220, TARGET, MIN, &meter).keyframe);
    meter.push(2_230, 430, true);
    assert!(burst.plan(2_240, TARGET, MIN, &meter).floor);
}

#[test]
fn a_keyframe_is_black_by_its_size_per_pixel() {
    let meter = CodedMeter::new(Instant::now());
    meter.push(0, 2_000, true);
    assert!(meter.last_key().is_some_and(|key| key.black));
    // At 720p the same keyframe is a picture.
    meter.set_pixels(1_280 * 720);
    meter.push(10, 2_000, true);
    assert!(meter.last_key().is_some_and(|key| !key.black));
    assert!(meter.last_key().is_some_and(|key| key.at_ms == 10));
}

#[test]
fn an_encoder_without_mpp_qp_properties_takes_no_floor() {
    gst::init().expect("gstreamer");
    let identity = gst::ElementFactory::make("identity")
        .build()
        .expect("identity");
    assert!(EncoderFloor::of(&identity).is_none());
}

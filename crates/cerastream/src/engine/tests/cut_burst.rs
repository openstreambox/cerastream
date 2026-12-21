use std::time::Instant;

use super::*;

const TARGET: u32 = 3_600;
const MIN: u32 = 300;
const TICK: u64 = 20;
/// 30 frames a second.
const FRAME_MS: u64 = 33;

/// The encoder's frames and the guard, stepped together.
struct Run {
    meter: CodedMeter,
    burst: CutBurst,
    now: u64,
    next_frame: u64,
}

impl Run {
    fn new() -> Self {
        let meter = CodedMeter::new(Instant::now());
        meter.start(0);
        Self {
            meter,
            burst: CutBurst::default(),
            now: 0,
            next_frame: 0,
        }
    }

    /// Steps `ms` with every frame `bytes` large; the plan of every tick.
    fn run(&mut self, ms: u64, target: u32, bytes: u64) -> Vec<Plan> {
        let end = self.now + ms;
        let mut plans = Vec::new();
        while self.now < end {
            self.now += TICK;
            while self.next_frame <= self.now {
                self.meter.push(self.next_frame, bytes);
                self.next_frame += FRAME_MS;
            }
            let (meter, now) = (&self.meter, self.now);
            plans.push(
                self.burst
                    .plan(now, target, MIN, |w| meter.bits_within(now, w)),
            );
        }
        plans
    }
}

/// A frame that fills a 3600 kbit/s target at 30 frames a second.
const FULL: u64 = 15_000;
/// A black frame.
const BLACK: u64 = 80;

fn live(plan: &Plan) -> bool {
    *plan
        == Plan {
            encoder_kbps: TARGET,
            floor: false,
        }
}

#[test]
fn a_picture_that_fills_its_target_never_rests() {
    let mut run = Run::new();
    assert!(run.run(10_000, TARGET, FULL).iter().all(live));
    // A still card that fills half of it, as H.265 does, neither.
    assert!(run.run(10_000, TARGET, FULL / 2).iter().all(live));
}

#[test]
fn a_dark_picture_rests_after_a_second_with_the_floor_and_a_quarter_of_the_target() {
    let mut run = Run::new();
    run.run(2_000, TARGET, FULL);
    let plans = run.run(3_000, TARGET, BLACK);
    let first_rest = plans.iter().position(|p| p.floor).expect("rests");
    // Once the window holds no more than a tenth of the target: about 0.9 s of black.
    let rested_after = first_rest as u64 * TICK;
    let dark_share = REST_WINDOW_MS * (100 - REST_BELOW_PERCENT) / 100;
    assert!(rested_after >= dark_share - 2 * FRAME_MS, "{rested_after}");
    assert!(rested_after <= REST_WINDOW_MS + TICK, "{rested_after}");
    assert!(plans[first_rest..].iter().all(|p| *p
        == Plan {
            encoder_kbps: TARGET / 4,
            floor: true
        }));
}

#[test]
fn the_picture_lifts_the_floor_at_once_and_the_target_returns_after_the_hold() {
    let mut run = Run::new();
    run.run(2_000, TARGET, FULL);
    run.run(3_000, TARGET, BLACK);
    // The first frame after the cut, coded at the floor, then normal frames.
    let plans = run.run(3_000, TARGET, 27_000);
    assert_eq!(
        plans[0],
        Plan {
            encoder_kbps: TARGET / 4,
            floor: false
        }
    );
    let back = plans.iter().position(live).expect("comes back");
    let hold = back as u64 * TICK;
    assert!((HOLD_MS..=HOLD_MS + TICK).contains(&hold), "{hold}");
    assert!(plans[..back]
        .iter()
        .all(|p| !p.floor && p.encoder_kbps == TARGET / 4));
    assert!(plans[back..].iter().all(live));
}

#[test]
fn a_frame_too_small_for_a_picture_keeps_it_resting() {
    let mut run = Run::new();
    run.run(2_000, TARGET, BLACK);
    // Noise on a dark picture: far below half the rest request.
    assert!(run.run(5_000, TARGET, 1_000).iter().all(|p| p.floor));
}

#[test]
fn the_rest_request_never_goes_below_the_minimum_or_above_the_target() {
    let mut run = Run::new();
    // Standby: the controller's bounds are the floor, so the target is the minimum.
    let plans = run.run(3_000, MIN, 10);
    let rest = plans.last().copied().expect("plans");
    assert_eq!(
        rest,
        Plan {
            encoder_kbps: MIN,
            floor: true
        }
    );
    // Leaving standby raises the target while still resting.
    let plans = run.run(100, TARGET, 10);
    assert!(plans.iter().all(|p| *p
        == Plan {
            encoder_kbps: TARGET / 4,
            floor: true
        }));
}

#[test]
fn a_young_meter_says_nothing() {
    let meter = CodedMeter::new(Instant::now());
    assert_eq!(meter.bits_within(5_000, 200), None);
    meter.start(1_000);
    assert_eq!(meter.bits_within(1_100, 200), None);
    assert_eq!(meter.bits_within(1_200, 200), Some(0));
    meter.push(1_150, 10);
    meter.push(1_200, 5);
    assert_eq!(meter.bits_within(1_200, 200), Some(120));
    assert_eq!(meter.bits_within(1_200, 40), Some(40));
    // A session that has no frames for a second rests on its first.
    let mut burst = CutBurst::default();
    assert!(
        burst
            .plan(2_000, TARGET, MIN, |w| meter.bits_within(2_000, w))
            .floor
    );
}

#[test]
fn an_encoder_without_mpp_qp_properties_takes_no_floor() {
    gst::init().expect("gstreamer");
    let identity = gst::ElementFactory::make("identity")
        .build()
        .expect("identity");
    assert!(EncoderFloor::of(&identity).is_none());
}

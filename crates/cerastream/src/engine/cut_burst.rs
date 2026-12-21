//! Bounds the encoder's burst when a picture comes back after black or standby.
//!
//! The Rockchip MPP encoder in CBR lowers its QP towards `qp-min` (10 by default)
//! while the picture is black: a black frame costs nothing even at the finest
//! quantiser. The first frames of the picture that follows are then coded at that
//! QP, and MPP's rate control climbs only a few QP steps per frame. Measured on an
//! RK3588 at a 3600 kbit/s target, 1080p30: the first four frames after a cut from
//! black are 1.2, 1.0, 0.8 and 0.5 MB, about 29 Mbit/s over the first second on
//! H.264 and H.265 alike. On a 4 Mbit/s line that queues more than half a second,
//! and the controller cuts the target to its floor.
//!
//! No encoder setting holds this alone: super-frame, drop and scene modes, VBR,
//! debreath and a lower bitrate set at the cut leave the first frames as large.
//! What does hold it is a QP floor that is in place before the cut, together with a
//! lower rate request while the picture is dark:
//!
//! - **Rest.** Once the encoder has sent less than [`REST_BELOW_PERCENT`] of its
//!   target for [`REST_WINDOW_MS`], `qp-init`, `qp-min` and `qp-min-i` go to
//!   [`FLOOR_QP`] and the encoder is asked for [`REST_SHARE_PERCENT`] of the
//!   target. A dark frame stays as small as before.
//! - **Wake.** Coded frames that reach [`WAKE_FROM_PERCENT`] of the rest request
//!   over [`WAKE_WINDOW_MS`], not counting the largest of them, lift the floor. The
//!   first frame after the cut was coded at [`FLOOR_QP`]: about 0.2 MB instead of
//!   1.2 MB. One large frame alone (a flash or a keyframe on black) wakes nothing,
//!   so the floor does not toggle, and restart MPP's rate model, on every spike.
//! - **Hold.** The encoder keeps the rest request for [`HOLD_MS`], then gets the
//!   full target again. Every property change restarts MPP's rate model, so the
//!   floor and the rate come back in two steps rather than in a ramp. A picture
//!   that goes dark again during the hold rests again at once.
//!
//! Measured with the same cut (ROCK 5B+, 3600 kbit/s, 1080p30), the bits sent over
//! the target in the two seconds after the cut fall from +23 to +24 Mbit to about
//! 0 to +4 Mbit on both codecs.
//!
//! Only the encoder's own request changes. The controller's target, the transport's
//! target and its pacing floor are left as they are, and a picture that fills its
//! target (a still card included) never rests. [`EncoderRequest`] keeps the
//! controller's target apart from what the encoder was asked for, so a live
//! command reads and caps the controller's target, never the rest request, and
//! its write to the encoder goes through the same guard.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use cerastream_hal::BitrateUnit;
use cerastream_ipc::error::EngineError;
use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use parking_lot::Mutex;

use super::bitrate_bounds::LiveBitrateBounds;
use super::encode::set_encoder_bitrate;

/// How long the encoder must stay below [`REST_BELOW_PERCENT`] to rest.
pub(crate) const REST_WINDOW_MS: u64 = 1_000;
/// The share of its target below which a picture counts as dark. A black frame
/// costs well under 1 % of a 3600 kbit/s target, and a still card fills most of it.
pub(crate) const REST_BELOW_PERCENT: u64 = 10;
/// The encoder's request while resting and holding, in percent of the target.
pub(crate) const REST_SHARE_PERCENT: u32 = 25;
/// The window a returning picture is seen in.
pub(crate) const WAKE_WINDOW_MS: u64 = 200;
/// The share of the rest request that counts as a picture again.
pub(crate) const WAKE_FROM_PERCENT: u64 = 50;
/// How long the rest request stands after the picture came back.
pub(crate) const HOLD_MS: u64 = 1_000;
/// The QP the encoder is held at or above while resting.
pub(crate) const FLOOR_QP: u32 = 30;
/// The window in which a held picture that went dark again is seen.
pub(crate) const DARK_AGAIN_WINDOW_MS: u64 = 400;

/// The coded frames of the last moments: when each left the encoder and its size.
#[derive(Debug)]
pub(crate) struct CodedMeter {
    origin: Instant,
    inner: Mutex<MeterInner>,
}

#[derive(Debug, Default)]
struct MeterInner {
    /// When the meter began to count, in ms since `origin`.
    since_ms: Option<u64>,
    frames: VecDeque<(u64, u64)>,
}

impl CodedMeter {
    pub(crate) fn new(origin: Instant) -> Self {
        Self {
            origin,
            inner: Mutex::new(MeterInner::default()),
        }
    }

    pub(crate) fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    /// Starts counting at `now_ms`, if it hasn't yet.
    pub(crate) fn start(&self, now_ms: u64) {
        self.inner.lock().since_ms.get_or_insert(now_ms);
    }

    pub(crate) fn push(&self, now_ms: u64, bytes: u64) {
        let mut inner = self.inner.lock();
        inner.since_ms.get_or_insert(now_ms);
        inner.frames.push_back((now_ms, bytes));
        let keep_from = now_ms.saturating_sub(REST_WINDOW_MS);
        while inner.frames.front().is_some_and(|(at, _)| *at < keep_from) {
            inner.frames.pop_front();
        }
    }

    /// What was coded in the last `window_ms` before `now_ms`, or nothing while
    /// the meter hasn't counted that long.
    pub(crate) fn coded_within(&self, now_ms: u64, window_ms: u64) -> Option<Coded> {
        let inner = self.inner.lock();
        let since = inner.since_ms?;
        if now_ms.saturating_sub(since) < window_ms {
            return None;
        }
        let from = now_ms.saturating_sub(window_ms);
        let mut coded = Coded::default();
        for (_, bytes) in inner
            .frames
            .iter()
            .filter(|(at, _)| *at > from && *at <= now_ms)
        {
            coded.bits += bytes * 8;
            coded.largest_bits = coded.largest_bits.max(bytes * 8);
        }
        Some(coded)
    }

    /// The bits coded in the last `window_ms` before `now_ms`.
    #[cfg(test)]
    pub(crate) fn bits_within(&self, now_ms: u64, window_ms: u64) -> Option<u64> {
        self.coded_within(now_ms, window_ms).map(|coded| coded.bits)
    }
}

/// The frames of one window: all their bits, and those of the largest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Coded {
    pub(crate) bits: u64,
    pub(crate) largest_bits: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Live,
    Rest,
    Hold { until_ms: u64 },
}

/// What the encoder is asked for in one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) encoder_kbps: u32,
    pub(crate) floor: bool,
}

/// When to rest and wake, apart from the element it acts on.
#[derive(Debug, Clone)]
pub(crate) struct CutBurst {
    phase: Phase,
}

impl Default for CutBurst {
    fn default() -> Self {
        Self { phase: Phase::Live }
    }
}

impl CutBurst {
    /// One step. `target_kbps` is what the controller hands the encoder, already at
    /// or above `min_kbps`. `coded(window)` is what the encoder coded in the last
    /// `window` ms, or nothing while that is not known yet.
    pub(crate) fn plan(
        &mut self,
        now_ms: u64,
        target_kbps: u32,
        min_kbps: u32,
        coded: impl Fn(u64) -> Option<Coded>,
    ) -> Plan {
        let rest_kbps = u64::from(rest_kbps(target_kbps, min_kbps));
        match self.phase {
            Phase::Live => {
                let dark_below = u64::from(target_kbps) * REST_WINDOW_MS * REST_BELOW_PERCENT / 100;
                if coded(REST_WINDOW_MS).is_some_and(|c| c.bits < dark_below) {
                    self.phase = Phase::Rest;
                }
            }
            Phase::Rest => {
                let wake_from = rest_kbps * WAKE_WINDOW_MS * WAKE_FROM_PERCENT / 100;
                if coded(WAKE_WINDOW_MS).is_some_and(|c| c.bits - c.largest_bits >= wake_from) {
                    self.phase = Phase::Hold {
                        until_ms: now_ms + HOLD_MS,
                    };
                }
            }
            Phase::Hold { until_ms } => {
                let dark_below = rest_kbps * DARK_AGAIN_WINDOW_MS * REST_BELOW_PERCENT / 100;
                if coded(DARK_AGAIN_WINDOW_MS).is_some_and(|c| c.bits < dark_below) {
                    self.phase = Phase::Rest;
                } else if now_ms >= until_ms {
                    self.phase = Phase::Live;
                }
            }
        }
        self.request(target_kbps, min_kbps)
    }

    /// What the encoder is asked for in the current phase, without a step.
    pub(crate) fn request(&self, target_kbps: u32, min_kbps: u32) -> Plan {
        match self.phase {
            Phase::Live => Plan {
                encoder_kbps: target_kbps,
                floor: false,
            },
            Phase::Rest => Plan {
                encoder_kbps: rest_kbps(target_kbps, min_kbps),
                floor: true,
            },
            Phase::Hold { .. } => Plan {
                encoder_kbps: rest_kbps(target_kbps, min_kbps),
                floor: false,
            },
        }
    }
}

/// The request while resting: a share of the target, never below the minimum or
/// above the target.
fn rest_kbps(target_kbps: u32, min_kbps: u32) -> u32 {
    (u64::from(target_kbps) * u64::from(REST_SHARE_PERCENT) / 100)
        .max(u64::from(min_kbps))
        .max(1)
        .min(u64::from(target_kbps.max(1))) as u32
}

const QP_INIT: &str = "qp-init";
const QP_MIN: &str = "qp-min";
const QP_MIN_I: &str = "qp-min-i";

/// The QP properties of an MPP encoder, as they were before the first rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct QpSettings {
    init: u32,
    min: u32,
    min_i: u32,
}

fn uint_property(encoder: &gst::Element, name: &str) -> Option<u32> {
    let spec = encoder.find_property(name)?;
    (spec.value_type() == glib::Type::U32).then(|| encoder.property::<u32>(name))
}

/// Puts the QP floor on an encoder and takes it off again.
pub(crate) struct EncoderFloor {
    encoder: gst::Element,
    before: QpSettings,
    on: bool,
}

impl EncoderFloor {
    /// Only an encoder with MPP's `qp-init`, `qp-min` and `qp-min-i` takes a floor.
    pub(crate) fn of(encoder: &gst::Element) -> Option<Self> {
        let before = QpSettings {
            init: uint_property(encoder, QP_INIT)?,
            min: uint_property(encoder, QP_MIN)?,
            min_i: uint_property(encoder, QP_MIN_I)?,
        };
        Some(Self {
            encoder: encoder.clone(),
            before,
            on: false,
        })
    }

    /// MPP drops a QP range whose `qp-init` lies outside it, so `qp-init` goes up
    /// first and comes down last. Each property applies with the next frame.
    pub(crate) fn set(&mut self, on: bool) {
        if on == self.on {
            return;
        }
        self.on = on;
        if on {
            self.encoder
                .set_property(QP_INIT, FLOOR_QP.max(self.before.init));
            self.encoder
                .set_property(QP_MIN, FLOOR_QP.max(self.before.min));
            self.encoder
                .set_property(QP_MIN_I, FLOOR_QP.max(self.before.min_i));
        } else {
            self.encoder.set_property(QP_MIN_I, self.before.min_i);
            self.encoder.set_property(QP_MIN, self.before.min);
            self.encoder.set_property(QP_INIT, self.before.init);
        }
        cerastream_core::jlog!(
            Info,
            "encoder QP floor {}",
            if on {
                "on: dark picture"
            } else {
                "off: picture back"
            }
        );
    }
}

/// Counts every coded buffer that leaves `encoder` into `meter`.
pub(crate) fn meter_encoder(encoder: &gst::Element, meter: &Arc<CodedMeter>) -> bool {
    let Some(pad) = encoder.static_pad("src") else {
        return false;
    };
    let meter_for_probe = Arc::clone(meter);
    let probe = pad.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
        if let Some(buffer) = info.buffer() {
            meter_for_probe.push(meter_for_probe.now_ms(), buffer.size() as u64);
        }
        gst::PadProbeReturn::Ok
    });
    if probe.is_some() {
        meter.start(meter.now_ms());
    }
    probe.is_some()
}

/// The one way to an encoder's bitrate while its bitrate loop runs. It keeps the
/// controller's target apart from the encoder's request: during a rest the
/// encoder property holds the rest request, which a command must never read back
/// as the running target.
pub(crate) struct EncoderRequest {
    encoder: gst::Element,
    property: &'static str,
    unit: BitrateUnit,
    bounds: Arc<LiveBitrateBounds>,
    meter: Arc<CodedMeter>,
    state: Mutex<RequestState>,
}

struct RequestState {
    /// `None` for an encoder that takes the target as it is.
    burst: Option<CutBurst>,
    floor: Option<EncoderFloor>,
    target_kbps: Option<u32>,
}

impl EncoderRequest {
    /// An MPP encoder gets the burst bound; any other encoder gets the target as it
    /// is.
    pub(crate) fn new(
        encoder: gst::Element,
        property: &'static str,
        unit: BitrateUnit,
        bounds: Arc<LiveBitrateBounds>,
        origin: Instant,
    ) -> Arc<Self> {
        let meter = Arc::new(CodedMeter::new(origin));
        let floor = EncoderFloor::of(&encoder).filter(|_| meter_encoder(&encoder, &meter));
        let burst = floor.is_some().then(CutBurst::default);
        Arc::new(Self {
            encoder,
            property,
            unit,
            bounds,
            meter,
            state: Mutex::new(RequestState {
                burst,
                floor,
                target_kbps: None,
            }),
        })
    }

    /// The controller's last target, as the loop or a command set it.
    pub(crate) fn target_kbps(&self) -> Option<u32> {
        self.state.lock().target_kbps
    }

    /// The loop's step: the guard advances and the encoder gets its request.
    pub(crate) fn tick(&self, target_kbps: u32) -> Result<(), EngineError> {
        let now_ms = self.meter.now_ms();
        let min_kbps = self.bounds.get().min_kbps;
        let mut state = self.state.lock();
        state.target_kbps = Some(target_kbps);
        let plan = match state.burst.as_mut() {
            Some(burst) => burst.plan(now_ms, target_kbps, min_kbps, |window| {
                self.meter.coded_within(now_ms, window)
            }),
            None => Plan {
                encoder_kbps: target_kbps,
                floor: false,
            },
        };
        self.write(&mut state, plan)
    }

    /// A live command's new target, under the bounds it is about to commit. The
    /// guard keeps its phase: a resting encoder gets the rest request of the new
    /// target.
    pub(crate) fn command(&self, target_kbps: u32, min_kbps: u32) -> Result<(), EngineError> {
        let mut state = self.state.lock();
        state.target_kbps = Some(target_kbps);
        let plan = match state.burst.as_ref() {
            Some(burst) => burst.request(target_kbps, min_kbps),
            None => Plan {
                encoder_kbps: target_kbps,
                floor: false,
            },
        };
        self.write(&mut state, plan)
    }

    fn write(&self, state: &mut RequestState, plan: Plan) -> Result<(), EngineError> {
        if let Some(floor) = state.floor.as_mut() {
            floor.set(plan.floor);
        }
        set_encoder_bitrate(&self.encoder, self.property, self.unit, plan.encoder_kbps)
    }
}

/// A request whose guard starts in `phase`, for an encoder without MPP's QP
/// properties: the commands' tests drive a resting or holding encoder with it.
#[cfg(test)]
impl EncoderRequest {
    pub(crate) fn resting(
        encoder: gst::Element,
        property: &'static str,
        unit: BitrateUnit,
        bounds: Arc<LiveBitrateBounds>,
        target_kbps: u32,
        holding: bool,
    ) -> Arc<Self> {
        let phase = if holding {
            Phase::Hold { until_ms: u64::MAX }
        } else {
            Phase::Rest
        };
        let request = Self::new(encoder, property, unit, bounds, Instant::now());
        {
            let mut state = request.state.lock();
            state.burst = Some(CutBurst { phase });
            state.target_kbps = Some(target_kbps);
        }
        request
    }
}

#[cfg(test)]
#[path = "tests/cut_burst.rs"]
mod tests;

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
//! - **Black, not still.** A still picture codes almost nothing between its
//!   keyframes, just as black does, so the bits sent alone cannot tell them apart.
//!   The keyframe can: a black keyframe is tiny at any QP (420 to 560 bytes at
//!   1080p, about 2 bits per thousand pixels), while a still card's is tens to
//!   hundreds of kB. A keyframe up to [`BLACK_KEYFRAME_BITS_PER_KPIXEL`] counts as
//!   black.
//! - **Rest.** Once the encoder's frames other than keyframes have sent less than
//!   [`REST_BELOW_PERCENT`] of its target for [`REST_WINDOW_MS`] and a black
//!   keyframe lies within that window, `qp-init`, `qp-min` and `qp-min-i` go to
//!   [`FLOOR_QP`] and the encoder is asked for [`REST_SHARE_PERCENT`] of the
//!   target. A dark frame stays as small as before. A dark window without a black
//!   keyframe asks the encoder for one, at most every [`LIVE_ASK_MS`]: a picture
//!   that hovers at the dark line, or a still one, costs one extra keyframe in
//!   that time. A picture whose frames other than keyframes code
//!   [`REARM_ABOVE_PERCENT`] of its target for [`REST_WINDOW_MS`] was not that
//!   still, so its next dark spell may ask at once. A cut to black within
//!   the time rests at the encoder's own next keyframe, as does one on an encoder
//!   that ignores the ask. A dark window whose keyframe is large is a still
//!   picture: it stays live and fills its target.
//! - **Wake.** A keyframe larger than black lifts the floor, and so does output
//!   coded since the rest began that reaches [`WAKE_FROM_PERCENT`] of the rest
//!   request over [`WAKE_WINDOW_MS`]. That output counts what each frame codes
//!   above a black frame's [`BLACK_FRAME_BYTES`], so black never wakes itself at
//!   a low target, and leaves out the largest frame. A frame larger than a black
//!   keyframe that is not itself a keyframe asks for one, at most every
//!   [`KEYFRAME_ASK_MS`]: a still picture after black wakes on that keyframe,
//!   where its own frames after the first are too small to wake it. The first frame after the cut was coded at
//!   [`FLOOR_QP`]: about 0.2 MB instead of 1.2 MB. A lone large frame on black, a
//!   flash, wakes nothing, so the floor does not toggle, and restart MPP's rate
//!   model, on every spike.
//! - **Hold.** The encoder keeps the rest request for [`HOLD_MS`], then gets the
//!   full target again. Every property change restarts MPP's rate model, so the
//!   floor and the rate come back in two steps rather than in a ramp. A picture
//!   that goes dark again during the hold, with a black last keyframe, rests again
//!   at once.
//!
//! Measured with the same cut (ROCK 5B+, 3600 kbit/s, 1080p30), the bits sent over
//! the target in the two seconds after the cut fall from +23 to +24 Mbit to about
//! 0 to +4 Mbit on both codecs.
//!
//! Only the encoder's own request changes. The controller's target, the transport's
//! target and its pacing floor are left as they are, and a picture that fills its
//! target, or a still one, never rests. [`EncoderRequest`] keeps the controller's
//! target apart from what the encoder was asked for, so a live command reads and
//! caps the controller's target, never the rest request, and its write to the
//! encoder goes through the same guard.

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
use super::pipeline::Step;

/// How long the encoder must stay below [`REST_BELOW_PERCENT`] to rest.
pub(crate) const REST_WINDOW_MS: u64 = 1_000;
/// The share of its target below which a picture counts as dark. A black frame
/// costs well under 1 % of a 3600 kbit/s target.
pub(crate) const REST_BELOW_PERCENT: u64 = 10;
/// The share of its target a picture's frames other than keyframes code before
/// its next dark spell may ask a keyframe again, well above [`REST_BELOW_PERCENT`]
/// so a still that hovers around the dark line keeps the [`LIVE_ASK_MS`] gap.
pub(crate) const REARM_ABOVE_PERCENT: u64 = 50;
/// The largest keyframe that counts as black, in bits per thousand pixels: 2 kB at
/// 1080p. Measured on an RK3588 at 1080p, a black keyframe is 417 to 438 bytes on
/// H.264 and 547 to 557 on H.265 (1.6 to 2.2 bits per thousand pixels) at any QP,
/// a moving picture's keyframe at QP 38 3.5 kB on H.265 and 8.6 kB on H.264, and
/// a still card's 21 to 426 kB.
pub(crate) const BLACK_KEYFRAME_BITS_PER_KPIXEL: u64 = 8;
/// The pixels assumed while the encoder's caps give no size: 1080p.
pub(crate) const DEFAULT_PIXELS: u64 = 1_920 * 1_080;
/// The encoder's request while resting and holding, in percent of the target.
pub(crate) const REST_SHARE_PERCENT: u32 = 25;
/// The window sustained output is seen in.
pub(crate) const WAKE_WINDOW_MS: u64 = 1_000;
/// The share of the rest request that counts as sustained output, in what the
/// frames code above [`BLACK_FRAME_BYTES`] each.
pub(crate) const WAKE_FROM_PERCENT: u64 = 25;
/// What a black frame other than a keyframe codes at most, which sustained output
/// does not count. Measured on an RK3588 at 1080p, 76 to 79 bytes on H.264 and 40
/// to 44 on H.265 at any QP. Black alone so never wakes a rest, however low the
/// target and however many frames a second, while a picture at a 50 kbit/s rest
/// request, 208 bytes a frame at 30 frames a second, does.
pub(crate) const BLACK_FRAME_BYTES: u64 = 128;
/// The shortest time between two keyframe asks while resting.
pub(crate) const KEYFRAME_ASK_MS: u64 = 1_000;
/// The shortest time between two keyframe asks of a live picture that went dark.
pub(crate) const LIVE_ASK_MS: u64 = 10_000;
/// How long the rest request stands after the picture came back.
pub(crate) const HOLD_MS: u64 = 1_000;
/// The QP the encoder is held at or above while resting.
pub(crate) const FLOOR_QP: u32 = 30;
/// The window in which a held picture that went dark again is seen.
pub(crate) const DARK_AGAIN_WINDOW_MS: u64 = 400;

/// One coded frame: when it left the encoder, its size, and what it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) at_ms: u64,
    pub(crate) bytes: u64,
    pub(crate) key: bool,
    /// No larger than a black keyframe of the picture's size.
    pub(crate) black: bool,
}

/// The coded frames of the last moments, and the last keyframe however old.
#[derive(Debug)]
pub(crate) struct CodedMeter {
    origin: Instant,
    inner: Mutex<MeterInner>,
}

#[derive(Debug, Default)]
struct MeterInner {
    /// When the meter began to count, in ms since `origin`.
    since_ms: Option<u64>,
    /// The picture's size, once the encoder's caps gave it.
    pixels: Option<u64>,
    frames: VecDeque<Frame>,
    last_key: Option<Frame>,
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

    /// The size of the picture the next frames code.
    pub(crate) fn set_pixels(&self, pixels: u64) {
        self.inner.lock().pixels = Some(pixels).filter(|p| *p > 0);
    }

    pub(crate) fn push(&self, now_ms: u64, bytes: u64, key: bool) {
        let mut inner = self.inner.lock();
        inner.since_ms.get_or_insert(now_ms);
        let pixels = inner.pixels.unwrap_or(DEFAULT_PIXELS);
        let frame = Frame {
            at_ms: now_ms,
            bytes,
            key,
            black: bytes * 8 * 1_000 <= BLACK_KEYFRAME_BITS_PER_KPIXEL * pixels,
        };
        if key {
            inner.last_key = Some(frame);
        }
        inner.frames.push_back(frame);
        let keep_from = now_ms.saturating_sub(REST_WINDOW_MS.max(WAKE_WINDOW_MS));
        while inner.frames.front().is_some_and(|f| f.at_ms < keep_from) {
            inner.frames.pop_front();
        }
    }

    /// What was coded in the last `window_ms` before `now_ms`, or nothing while
    /// the meter hasn't counted that long.
    pub(crate) fn coded_within(&self, now_ms: u64, window_ms: u64) -> Option<Coded> {
        self.coded_after(now_ms, window_ms, 0)
    }

    /// What was coded in the last `window_ms` before `now_ms` and after
    /// `after_ms`, or nothing while the meter hasn't counted `window_ms`.
    pub(crate) fn coded_after(&self, now_ms: u64, window_ms: u64, after_ms: u64) -> Option<Coded> {
        let inner = self.inner.lock();
        let since = inner.since_ms?;
        if now_ms.saturating_sub(since) < window_ms {
            return None;
        }
        let from = now_ms.saturating_sub(window_ms).max(after_ms);
        let mut coded = Coded::default();
        for frame in inner
            .frames
            .iter()
            .filter(|f| f.at_ms > from && f.at_ms <= now_ms)
        {
            coded.bits += frame.bytes * 8;
            coded.above_black_bits += frame.bytes.saturating_sub(BLACK_FRAME_BYTES) * 8;
            coded.largest_bits = coded.largest_bits.max(frame.bytes * 8);
            if frame.key {
                coded.key_bits += frame.bytes * 8;
            }
        }
        Some(coded)
    }

    /// The last keyframe the encoder coded.
    pub(crate) fn last_key(&self) -> Option<Frame> {
        self.inner.lock().last_key
    }

    /// Whether a frame that is not a keyframe, coded after `from_ms`, is larger
    /// than black.
    pub(crate) fn picture_since(&self, from_ms: u64) -> bool {
        self.inner
            .lock()
            .frames
            .iter()
            .any(|f| f.at_ms > from_ms && !f.key && !f.black)
    }

    /// The bits coded in the last `window_ms` before `now_ms`.
    #[cfg(test)]
    pub(crate) fn bits_within(&self, now_ms: u64, window_ms: u64) -> Option<u64> {
        self.coded_within(now_ms, window_ms).map(|coded| coded.bits)
    }
}

/// The frames of one window: all their bits, those above a black frame's, those of
/// the largest, and those of its keyframes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Coded {
    pub(crate) bits: u64,
    pub(crate) above_black_bits: u64,
    pub(crate) largest_bits: u64,
    pub(crate) key_bits: u64,
}

impl Coded {
    /// What the frames coded above black's, without the largest frame: one large
    /// frame is a flash, not a picture.
    fn sustained_bits(&self) -> u64 {
        let largest = self.largest_bits.saturating_sub(BLACK_FRAME_BYTES * 8);
        self.above_black_bits.saturating_sub(largest)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Live,
    /// `since_ms`: when the rest began. `asked_ms`: the last keyframe ask.
    Rest {
        since_ms: u64,
        asked_ms: Option<u64>,
    },
    Hold {
        until_ms: u64,
    },
}

/// What the encoder is asked for in one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) encoder_kbps: u32,
    pub(crate) floor: bool,
    /// Ask the encoder for a keyframe now.
    pub(crate) keyframe: bool,
}

/// When to rest and wake, apart from the element it acts on.
#[derive(Debug, Clone)]
pub(crate) struct CutBurst {
    phase: Phase,
    /// The last keyframe ask of a live picture that went dark, until the picture
    /// has coded [`REARM_ABOVE_PERCENT`] of its target for [`REST_WINDOW_MS`].
    live_asked_ms: Option<u64>,
    /// Since when a live picture has coded [`REARM_ABOVE_PERCENT`] of its target
    /// without a break.
    lit_since_ms: Option<u64>,
}

impl Default for CutBurst {
    fn default() -> Self {
        Self {
            phase: Phase::Live,
            live_asked_ms: None,
            lit_since_ms: None,
        }
    }
}

impl CutBurst {
    /// One step. `target_kbps` is what the controller hands the encoder, already at
    /// or above `min_kbps`; `meter` is what the encoder coded.
    pub(crate) fn plan(
        &mut self,
        now_ms: u64,
        target_kbps: u32,
        min_kbps: u32,
        meter: &CodedMeter,
    ) -> Plan {
        let rest_kbps = u64::from(rest_kbps(target_kbps, min_kbps));
        let coded = |window| meter.coded_within(now_ms, window);
        let mut keyframe = false;
        match self.phase {
            Phase::Live => {
                // Keyframes are judged on their own: a still picture's are large,
                // its other frames as small as black ones.
                let dark_below = u64::from(target_kbps) * REST_WINDOW_MS * REST_BELOW_PERCENT / 100;
                let lit_from = u64::from(target_kbps) * REST_WINDOW_MS * REARM_ABOVE_PERCENT / 100;
                let window = coded(REST_WINDOW_MS);
                let dark = window.is_some_and(|c| c.bits - c.key_bits < dark_below);
                if window.is_some_and(|c| c.bits - c.key_bits >= lit_from) {
                    // A picture that filled its target for a whole window was
                    // not the still that was asked about: its next dark spell
                    // may ask again. One that only crosses the dark line keeps
                    // the gap.
                    let lit_since = *self.lit_since_ms.get_or_insert(now_ms);
                    if now_ms >= lit_since + REST_WINDOW_MS {
                        self.live_asked_ms = None;
                    }
                } else {
                    self.lit_since_ms = None;
                }
                let window_from = now_ms.saturating_sub(REST_WINDOW_MS);
                let key = meter.last_key().filter(|key| key.at_ms > window_from);
                let may_ask = self
                    .live_asked_ms
                    .is_none_or(|at| now_ms >= at + LIVE_ASK_MS);
                if dark && key.is_some_and(|key| key.black) {
                    self.phase = Phase::Rest {
                        since_ms: now_ms,
                        asked_ms: None,
                    };
                } else if dark && may_ask {
                    // No keyframe in the window, or one from before the picture
                    // went dark: a fresh one tells black from a still.
                    keyframe = true;
                    self.live_asked_ms = Some(now_ms);
                }
            }
            Phase::Rest { since_ms, asked_ms } => {
                let wake_from = rest_kbps * WAKE_WINDOW_MS * WAKE_FROM_PERCENT / 100;
                let picture_key = meter
                    .last_key()
                    .is_some_and(|key| key.at_ms > since_ms && !key.black);
                // Only what was coded since the rest began: the output that
                // ended a hold must not end the rest that follows it.
                let sustained = meter
                    .coded_after(now_ms, WAKE_WINDOW_MS, since_ms)
                    .is_some_and(|c| c.sustained_bits() >= wake_from);
                if picture_key || sustained {
                    self.phase = Phase::Hold {
                        until_ms: now_ms + HOLD_MS,
                    };
                } else {
                    let seen_from = asked_ms.unwrap_or(since_ms).max(since_ms);
                    let may_ask = asked_ms.is_none_or(|at| now_ms >= at + KEYFRAME_ASK_MS);
                    if may_ask && meter.picture_since(seen_from) {
                        keyframe = true;
                        self.phase = Phase::Rest {
                            since_ms,
                            asked_ms: Some(now_ms),
                        };
                    }
                }
            }
            Phase::Hold { until_ms } => {
                let dark_below = rest_kbps * DARK_AGAIN_WINDOW_MS * REST_BELOW_PERCENT / 100;
                let dark = coded(DARK_AGAIN_WINDOW_MS).is_some_and(|c| c.bits < dark_below);
                if dark && meter.last_key().is_none_or(|key| key.black) {
                    self.phase = Phase::Rest {
                        since_ms: now_ms,
                        asked_ms: None,
                    };
                } else if now_ms >= until_ms {
                    self.phase = Phase::Live;
                    self.lit_since_ms = None;
                }
            }
        }
        Plan {
            keyframe,
            ..self.request(target_kbps, min_kbps)
        }
    }

    /// What the encoder is asked for in the current phase, without a step.
    pub(crate) fn request(&self, target_kbps: u32, min_kbps: u32) -> Plan {
        let (encoder_kbps, floor) = match self.phase {
            Phase::Live => (target_kbps, false),
            Phase::Rest { .. } => (rest_kbps(target_kbps, min_kbps), true),
            Phase::Hold { .. } => (rest_kbps(target_kbps, min_kbps), false),
        };
        Plan {
            encoder_kbps,
            floor,
            keyframe: false,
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

/// The picture size the pad's caps give.
fn caps_pixels(pad: &gst::Pad) -> Option<u64> {
    let caps = pad.current_caps()?;
    let structure = caps.structure(0)?;
    let width = structure.get::<i32>("width").ok()?;
    let height = structure.get::<i32>("height").ok()?;
    (width > 0 && height > 0).then(|| width as u64 * height as u64)
}

/// Counts every coded buffer that leaves `encoder` into `meter`.
pub(crate) fn meter_encoder(encoder: &gst::Element, meter: &Arc<CodedMeter>) -> bool {
    let Some(pad) = encoder.static_pad("src") else {
        return false;
    };
    let meter_for_probe = Arc::clone(meter);
    let probe = pad.add_probe(gst::PadProbeType::BUFFER, move |pad, info| {
        if let Some(buffer) = info.buffer() {
            let key = !buffer.flags().contains(gst::BufferFlags::DELTA_UNIT);
            if key {
                if let Some(pixels) = caps_pixels(pad) {
                    meter_for_probe.set_pixels(pixels);
                }
            }
            meter_for_probe.push(meter_for_probe.now_ms(), buffer.size() as u64, key);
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

    /// The loop's step: the guard advances and the encoder gets its request. Only a
    /// new target from the controller becomes the running target: a tick without
    /// stats hands on the one in force, clamped to the bounds of the moment, and a
    /// standby clamp must not outlast the standby.
    pub(crate) fn tick(&self, step: Step) -> Result<(), EngineError> {
        let now_ms = self.meter.now_ms();
        let min_kbps = self.bounds.get().min_kbps;
        let target_kbps = step.kbps();
        let plan = {
            let mut state = self.state.lock();
            if let Step::Target(kbps) = step {
                state.target_kbps = Some(kbps);
            }
            let plan = match state.burst.as_mut() {
                Some(burst) => burst.plan(now_ms, target_kbps, min_kbps, &self.meter),
                None => Plan {
                    encoder_kbps: target_kbps,
                    floor: false,
                    keyframe: false,
                },
            };
            self.write(&mut state, plan)?;
            plan
        };
        if plan.keyframe {
            self.ask_keyframe();
        }
        Ok(())
    }

    /// Asks the encoder for a keyframe, as `request-keyframe` does: the guard
    /// judges a dark picture by its keyframe's size. The event goes from a
    /// GStreamer worker, never from the tick: the loop holds the bounds writer, and
    /// a slow event handler must not hold up a live bitrate edit.
    fn ask_keyframe(&self) {
        self.encoder.call_async(|encoder| {
            if let Some(src) = encoder.static_pad("src") {
                let event = gstreamer_video::UpstreamForceKeyUnitEvent::builder()
                    .all_headers(true)
                    .build();
                src.send_event(event);
            }
        });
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
                keyframe: false,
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
            Phase::Rest {
                since_ms: 0,
                asked_ms: None,
            }
        };
        let request = Self::new(encoder, property, unit, bounds, Instant::now());
        {
            let mut state = request.state.lock();
            state.burst = Some(CutBurst {
                phase,
                ..CutBurst::default()
            });
            state.target_kbps = Some(target_kbps);
        }
        request
    }
}

#[cfg(test)]
#[path = "tests/cut_burst.rs"]
mod tests;

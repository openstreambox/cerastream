//! ALSA capture stays sample-continuous while the program keeps its own clock.

use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_ipc::error::EngineError;
use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;

use super::encode::{link, make, property_error};

/// Phase error past which the loop stops slewing and re-anchors (or sheds).
const RESYNC_THRESHOLD: gst::ClockTime = gst::ClockTime::from_mseconds(200);
/// How long the error must stay past the threshold. A capture backlog delivered in
/// one burst (at most the ALSA ring, 200 ms by default) clears itself inside this.
const RESYNC_CONFIRM: gst::ClockTime = gst::ClockTime::from_mseconds(500);

/// What to do with one delivered buffer.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Timing {
    Stamp {
        pts: gst::ClockTime,
        rate: Option<f32>,
        discont: bool,
    },
    /// Capture is ahead of the clock past the threshold: drop this buffer.
    Shed,
}

struct Drift {
    first_delivery: Option<(gst::ClockTime, gst::ClockTime)>,
    delivered: gst::ClockTime,
    last_update: gst::ClockTime,
    filtered_phase: f32,
    rate: f32,
    /// When the error left the threshold, and whether capture was ahead then. A
    /// reversal (a burst's lead followed by a stall) restarts the window.
    outside_since: Option<(gst::ClockTime, bool)>,
    shedding: bool,
    resyncs: u32,
}

impl Default for Drift {
    fn default() -> Self {
        Self {
            first_delivery: None,
            delivered: gst::ClockTime::ZERO,
            last_update: gst::ClockTime::ZERO,
            filtered_phase: 0.0,
            rate: 1.0,
            outside_since: None,
            shedding: false,
            resyncs: 0,
        }
    }
}

impl Drift {
    /// Stamp one buffer, or shed it. Within [`RESYNC_THRESHOLD`] the rate loop in
    /// [`Self::update`] slews the error away. Past it for [`RESYNC_CONFIRM`] the
    /// rate clamp could take many minutes (a 2 s stall at 0.2 % is 17 minutes), so
    /// a capture that fell behind is re-anchored to the clock and one that ran
    /// ahead drops whole buffers until the clock catches up. PTS only moves forward.
    fn step(&mut self, now: gst::ClockTime, duration: gst::ClockTime) -> Timing {
        let mut resumed = false;
        if let Some((first_clock, first_duration)) = self.first_delivery {
            let elapsed = now.saturating_sub(first_clock);
            // What `update` will count once this buffer is in.
            let delivered = (self.delivered + duration).saturating_sub(first_duration);
            let behind = elapsed.saturating_sub(delivered);
            let ahead = delivered.saturating_sub(elapsed);
            if self.shedding {
                if ahead > gst::ClockTime::ZERO {
                    return Timing::Shed;
                }
                self.shedding = false;
                self.outside_since = None;
                self.filtered_phase = 0.0;
                self.rate = 1.0;
                resumed = true;
            } else if behind > RESYNC_THRESHOLD || ahead > RESYNC_THRESHOLD {
                let is_ahead = ahead > RESYNC_THRESHOLD;
                let since = match self.outside_since {
                    Some((since, was_ahead)) if was_ahead == is_ahead => since,
                    _ => {
                        self.outside_since = Some((now, is_ahead));
                        now
                    }
                };
                if now.saturating_sub(since) >= RESYNC_CONFIRM {
                    let resyncs = self.resyncs.saturating_add(1);
                    if is_ahead {
                        // PTS must never step back: drop whole buffers until the
                        // clock has caught up with what was delivered.
                        self.resyncs = resyncs;
                        self.shedding = true;
                        return Timing::Shed;
                    }
                    // Capture fell behind (stall, xrun, paused HDMI audio): re-anchor.
                    *self = Self {
                        resyncs,
                        ..Self::default()
                    };
                    let (pts, _) = self.update(now, duration);
                    return Timing::Stamp {
                        pts,
                        rate: Some(1.0),
                        discont: true,
                    };
                }
            } else {
                self.outside_since = None;
            }
        }
        let (pts, rate) = self.update(now, duration);
        if resumed {
            return Timing::Stamp {
                pts,
                rate: Some(1.0),
                discont: true,
            };
        }
        Timing::Stamp {
            pts,
            rate,
            discont: false,
        }
    }

    fn update(
        &mut self,
        now: gst::ClockTime,
        duration: gst::ClockTime,
    ) -> (gst::ClockTime, Option<f32>) {
        self.delivered += duration;
        let (first_clock, first_duration) = *self.first_delivery.get_or_insert_with(|| {
            self.last_update = now;
            (now, duration)
        });
        let pts = first_clock.saturating_sub(first_duration) + self.delivered - duration;
        let interval = now.saturating_sub(self.last_update);
        if interval < gst::ClockTime::SECOND {
            return (pts, None);
        }
        let elapsed = now.saturating_sub(first_clock);
        let delivered = self.delivered - first_duration;
        let phase = if delivered >= elapsed {
            std::time::Duration::from(delivered - elapsed).as_secs_f32()
        } else {
            -std::time::Duration::from(elapsed - delivered).as_secs_f32()
        };
        // Average packet jitter; a 30 s loop leaves 16.5 ms error at 550 ppm.
        self.filtered_phase += (phase - self.filtered_phase) * 0.1;
        let desired = (1.0 + self.filtered_phase / 30.0).clamp(0.998, 1.002);
        let step = std::time::Duration::from(interval).as_secs_f32() * 0.00005;
        self.rate = desired.clamp(self.rate - step, self.rate + step);
        self.last_update = now;
        (pts, Some(self.rate))
    }
}

pub(super) fn source(source: gst::Element) -> Result<gst::Element, EngineError> {
    let bin = gst::Bin::new();
    let convert = make("audioconvert")?;
    let resample = make("audioresample")?;
    let capsfilter = make("capsfilter")?;
    let caps = "audio/x-raw,format=F32LE,layout=interleaved,rate=48000,channels=2"
        .parse::<gst::Caps>()
        .map_err(|error| EngineError::Internal(format!("ALSA drift caps: {error}")))?;
    capsfilter
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    let rate = make("capssetter")?;
    rate.set_property_checked(
        "caps",
        gst::Caps::builder("audio/x-raw")
            .field("rate", 48000i32)
            .build(),
    )
    .map_err(property_error)?;
    let compensation = make("audioresample")?;
    let output_caps = make("capsfilter")?;
    output_caps
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    bin.add_many([
        &source,
        &convert,
        &resample,
        &capsfilter,
        &rate,
        &compensation,
        &output_caps,
    ])
    .map_err(|error| EngineError::Internal(format!("add ALSA drift elements: {error}")))?;
    link(&source, &convert)?;
    link(&convert, &resample)?;
    link(&resample, &capsfilter)?;
    link(&capsfilter, &rate)?;
    link(&rate, &compensation)?;
    link(&compensation, &output_caps)?;

    rate.static_pad("src")
        .ok_or_else(|| EngineError::Internal("ALSA rate adapter has no src pad".into()))?
        .add_probe(gst::PadProbeType::BUFFER, |_, info| {
            if let Some(buffer) = info.buffer_mut() {
                // Capture-clock PTS is invalid after rate relabelling. The output
                // owns time; retaining this PTS would trigger resampler flushes.
                let buffer = buffer.make_mut();
                buffer.set_pts(gst::ClockTime::NONE);
                buffer.set_dts(gst::ClockTime::NONE);
            }
            gst::PadProbeReturn::Ok
        });

    let output = output_caps
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("ALSA drift has no src pad".into()))?;
    let weak_output = output_caps.downgrade();
    let weak_rate = rate.downgrade();
    let state = Mutex::new((Drift::default(), 0u64));
    output.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
        let (Some(output), Some(rate), Some(buffer)) = (
            weak_output.upgrade(),
            weak_rate.upgrade(),
            info.buffer_mut(),
        ) else {
            return gst::PadProbeReturn::Remove;
        };
        let Some(now) = output.current_running_time() else {
            gst::element_error!(
                output,
                gst::StreamError::Failed,
                ("ALSA drift output has no clock")
            );
            return gst::PadProbeReturn::Drop;
        };
        let (frames, duration) = match u64::try_from(buffer.size() / 8).and_then(|frames| {
            u64::try_from(u128::from(frames) * 1_000_000_000 / 48000)
                .map(|ns| (frames, gst::ClockTime::from_nseconds(ns)))
        }) {
            Ok(timing) => timing,
            Err(error) => {
                gst::element_error!(
                    output,
                    gst::StreamError::Failed,
                    ("ALSA drift frame duration overflow: {error}")
                );
                return gst::PadProbeReturn::Drop;
            }
        };
        let mut state = state.lock();
        let Timing::Stamp {
            pts,
            rate: adjustment,
            discont,
        } = state.0.step(now, duration)
        else {
            return gst::PadProbeReturn::Drop;
        };
        let buffer = buffer.make_mut();
        buffer.set_pts(pts);
        buffer.set_duration(duration);
        buffer.set_offset(state.1);
        state.1 += frames;
        buffer.set_offset_end(state.1);
        if discont {
            buffer.set_flags(gst::BufferFlags::DISCONT);
            cerastream_core::jlog!(
                Info,
                "WARN alsa-drift-resync: capture was off the clock past {RESYNC_THRESHOLD}; count={}",
                state.0.resyncs
            );
        }
        drop(state);
        // Rate CAPS reset audioresample's timestamp origin. The program timeline
        // instead follows every frame it actually delivered, including drains.
        if let Some(adjustment) = adjustment {
            let wanted = (48000.0 * f64::from(adjustment)).round().to_value();
            let wanted = match wanted.transform::<i32>().and_then(|value| {
                value
                    .get::<i32>()
                    .map_err(|error| gst::glib::bool_error!("{error}"))
            }) {
                Ok(wanted) => wanted,
                Err(error) => {
                    gst::element_error!(
                        output,
                        gst::StreamError::Failed,
                        ("ALSA drift rate conversion failed: {error}")
                    );
                    return gst::PadProbeReturn::Drop;
                }
            };
            rate.set_property(
                "caps",
                gst::Caps::builder("audio/x-raw")
                    .field("rate", wanted)
                    .build(),
            );
        }
        gst::PadProbeReturn::Ok
    });
    let ghost = gst::GhostPad::with_target(&output)
        .map_err(|error| EngineError::Internal(format!("ALSA drift output pad: {error}")))?;
    bin.add_pad(&ghost)
        .map_err(|error| EngineError::Internal(format!("add ALSA drift output: {error}")))?;
    Ok(bin.upcast())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_packet_delivery_offset_does_not_change_the_clock_rate() {
        let [early, late] = [1, 500].map(|first_delivery_ms| {
            let mut drift = Drift::default();
            let mut observed = Vec::new();
            for tick in 0..=600 {
                let now = gst::ClockTime::from_mseconds(first_delivery_ms + tick * 10);
                let (_, rate) = drift.update(now, gst::ClockTime::from_mseconds(10));
                if let Some(rate) = rate {
                    assert!(
                        (rate - 1.0).abs() <= f32::EPSILON,
                        "fixed delivery offset changed rate to {rate}"
                    );
                    observed.push(rate);
                }
            }
            assert!(
                !observed.is_empty(),
                "no rate update for initial delivery at {first_delivery_ms} ms"
            );
            observed
        });
        assert_eq!(early, late);
    }

    const MS10: gst::ClockTime = gst::ClockTime::from_mseconds(10);

    /// Signed `pts + duration - now` in ms: how far delivery is ahead of the clock.
    fn lead_ms(pts: gst::ClockTime, duration: gst::ClockTime, now: gst::ClockTime) -> f64 {
        let end = (pts + duration).nseconds() as f64;
        (end - now.nseconds() as f64) / 1e6
    }

    /// A capture clock `ppm` off the program clock, behind the real compensation:
    /// every 10 ms of clock delivers `10 ms x (1 + ppm) / rate` of output.
    struct Capture {
        drift: Drift,
        now: gst::ClockTime,
        rate: f32,
        ppm: f64,
        last_pts: Option<gst::ClockTime>,
        worst_ms: f64,
    }

    impl Capture {
        fn new(ppm: f64) -> Self {
            Self {
                drift: Drift::default(),
                now: gst::ClockTime::from_mseconds(1),
                rate: 1.0,
                ppm,
                last_pts: None,
                worst_ms: 0.0,
            }
        }

        fn tick(&mut self) -> Timing {
            self.now += MS10;
            let ns = 10e6 * (1.0 + self.ppm * 1e-6) / f64::from(self.rate);
            let duration = gst::ClockTime::from_nseconds(ns.round() as u64);
            let timing = self.drift.step(self.now, duration);
            if let Timing::Stamp { pts, rate, .. } = timing {
                if let Some(last) = self.last_pts {
                    assert!(pts > last, "PTS stepped back from {last} to {pts}");
                }
                self.last_pts = Some(pts);
                if let Some(rate) = rate {
                    self.rate = rate;
                }
                self.worst_ms = self.worst_ms.max(lead_ms(pts, duration, self.now).abs());
            }
            timing
        }
    }

    #[test]
    fn stall_reanchors_after_confirm() {
        let mut drift = Drift::default();
        let mut now = gst::ClockTime::ZERO;
        let mut last = gst::ClockTime::ZERO;
        for _ in 0..6_000 {
            now += MS10;
            let Timing::Stamp { pts, .. } = drift.step(now, MS10) else {
                panic!("shed on a steady link");
            };
            assert!(pts >= last);
            last = pts;
        }
        // Capture stalls for 2 s, then delivers in real time again.
        now += gst::ClockTime::from_seconds(2);
        let resumed_at = now;
        let mut reanchored = None;
        while now < resumed_at + gst::ClockTime::from_seconds(60) {
            let timing = drift.step(now, MS10);
            let Timing::Stamp { pts, rate, discont } = timing else {
                panic!("shed while behind");
            };
            assert!(pts > last, "PTS stepped back");
            last = pts;
            let waited = now - resumed_at;
            if waited < gst::ClockTime::from_mseconds(490) {
                assert!(!discont, "re-anchored after {waited}");
                assert!(lead_ms(pts, MS10, now) < -1_900.0);
            } else if discont && reanchored.is_none() {
                assert!(waited >= gst::ClockTime::from_mseconds(500));
                assert_eq!(rate, Some(1.0));
                assert_eq!(pts, now - MS10);
                reanchored = Some(waited);
            }
            now += MS10;
        }
        assert!(reanchored.is_some(), "still {:.0} ms behind after 60 s", {
            -lead_ms(last, MS10, now - MS10)
        });
        assert_eq!(drift.resyncs, 1);
    }

    #[test]
    fn backlog_burst_does_not_resync() {
        let mut drift = Drift::default();
        let mut now = gst::ClockTime::ZERO;
        for _ in 0..1_000 {
            now += MS10;
            assert!(matches!(
                drift.step(now, MS10),
                Timing::Stamp { discont: false, .. }
            ));
        }
        // A 300 ms stall whose backlog arrives in one burst.
        now += gst::ClockTime::from_mseconds(300);
        for _ in 0..30 {
            assert!(matches!(
                drift.step(now, MS10),
                Timing::Stamp { discont: false, .. }
            ));
        }
        for _ in 0..1_000 {
            now += MS10;
            assert!(matches!(
                drift.step(now, MS10),
                Timing::Stamp { discont: false, .. }
            ));
        }
        assert_eq!(drift.resyncs, 0);
    }

    #[test]
    fn reversed_error_restarts_the_confirm_window() {
        let mut drift = Drift::default();
        let mut now = gst::ClockTime::ZERO;
        for _ in 0..1_000 {
            now += MS10;
            drift.step(now, MS10);
        }
        // A burst puts capture 240 ms ahead; it stays there for 450 ms, short of
        // the confirm window.
        for _ in 0..24 {
            assert!(matches!(
                drift.step(now, MS10),
                Timing::Stamp { discont: false, .. }
            ));
        }
        for _ in 0..45 {
            now += MS10;
            assert!(matches!(
                drift.step(now, MS10),
                Timing::Stamp { discont: false, .. }
            ));
        }
        // Then capture stalls 800 ms and lands 560 ms behind. The lead never
        // confirmed, so the lag needs its own full window before a re-anchor.
        now += gst::ClockTime::from_mseconds(800);
        let resumed_at = now;
        let mut reanchored = None;
        while now < resumed_at + gst::ClockTime::from_seconds(2) {
            let Timing::Stamp { discont, .. } = drift.step(now, MS10) else {
                panic!("shed while behind");
            };
            if discont {
                reanchored = Some(now - resumed_at);
                break;
            }
            now += MS10;
        }
        let waited = reanchored.expect("never re-anchored a 560 ms lag");
        assert!(
            waited >= RESYNC_CONFIRM,
            "re-anchored {waited} after the lag began"
        );
        assert_eq!(drift.resyncs, 1);
    }

    #[test]
    fn fast_capture_sheds_and_never_steps_back() {
        let mut drift = Drift::default();
        let mut now = gst::ClockTime::SECOND;
        let step = gst::ClockTime::from_nseconds(9_900_000);
        let mut last = gst::ClockTime::ZERO;
        let mut shed = 0;
        let mut resumed = false;
        for _ in 0..60_000 {
            now += step;
            match drift.step(now, MS10) {
                Timing::Shed => shed += 1,
                Timing::Stamp { pts, rate, discont } => {
                    assert!(pts > last, "PTS stepped back");
                    last = pts;
                    if shed > 0 {
                        assert!(discont);
                        assert_eq!(rate, Some(1.0));
                        assert!(lead_ms(pts, MS10, now) <= 0.0);
                        resumed = true;
                        break;
                    }
                    assert!(lead_ms(pts, MS10, now) < 210.0);
                }
            }
        }
        assert!(resumed, "never shed a capture running 1 % fast");
        assert!((15..=30).contains(&shed), "shed {shed} buffers");
        assert_eq!(drift.resyncs, 1);
    }

    #[test]
    fn steady_550ppm_never_trips() {
        for ppm in [550.0, -550.0] {
            let mut capture = Capture::new(ppm);
            for tick in 0..180_000 {
                assert!(matches!(
                    capture.tick(),
                    Timing::Stamp { discont: false, .. }
                ));
                if tick == 120_000 {
                    capture.worst_ms = 0.0; // settled
                }
            }
            assert_eq!(capture.drift.resyncs, 0, "{ppm} ppm");
            assert!(
                capture.worst_ms < 20.0,
                "{ppm} ppm: {} ms",
                capture.worst_ms
            );
        }
    }

    #[test]
    fn beyond_clamp_error_is_bounded() {
        for ppm in [2_500.0, -2_500.0] {
            let mut capture = Capture::new(ppm);
            for _ in 0..360_000 {
                capture.tick();
            }
            assert!(
                capture.worst_ms < 260.0,
                "{ppm} ppm: {:.0} ms off the clock",
                capture.worst_ms
            );
            assert!(capture.drift.resyncs > 0, "{ppm} ppm");
        }
    }
}

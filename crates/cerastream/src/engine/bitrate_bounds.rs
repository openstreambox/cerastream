//! The live `(min, max)` bitrate pair: resolved and validated as a COMPLETE pair
//! before it is installed, then published to the 20 ms balancer loop as ONE
//! atomic word.
//!
//! Two properties this module exists to guarantee, both of which the previous
//! two-field arrangement could not:
//!
//! 1. **A partial update is completed before it is judged.** `reload-config`
//!    carries `min_bitrate` and `max_bitrate` independently, so "is this request
//!    valid?" is a question about the pair the session would END UP with, never
//!    about the one or two numbers the request happens to carry. Resolving the
//!    complete pair first is what makes `min > max` — including the half of it
//!    that comes from the session already in force — rejectable at all.
//! 2. **The loop can never read a half-applied pair.** The balancer re-derives
//!    its bounds from this value on every 20 ms tick, and `min` and `max` are
//!    only meaningful together: a `min` from one reload against a `max` from
//!    another is a range no caller ever asked for. One `AtomicU64` holding both
//!    halves makes a bounds update a single store, so the loop observes either
//!    the old pair or the new one.
//!
//! The pair is also what reaches the loop at all. Before this, `min` was copied
//! into the bitrate thread once at spawn time and the running balancer only
//! re-read `max`, so a min-only reload updated the session and nothing else.

use std::sync::atomic::{AtomicU64, Ordering};

use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::{
    AppliedBitrate, BitrateControl, SetBitrateParams, SetBitrateResult,
};

use super::encode::{encoder_bitrate_kbps, floor_bitrate_kbps, set_encoder_bitrate};
use super::pipeline::kbps_to_bps_i32;
use super::{Inner, Session};

/// Hard ceiling on either bitrate bound (Kbps); above it a request is an
/// out-of-range error rather than a silent clamp.
pub(crate) const MAX_BITRATE_CEILING_KBPS: u32 = 100_000;

/// The floor standby clamps both bounds to (Kbps): the stream keeps producing a
/// non-zero SRT stream during standby, never below this, even when the session's
/// own configured minimum is lower.
pub(crate) const STANDBY_BITRATE_FLOOR_KBPS: u32 = 300;

/// A complete, already-validated bitrate range in Kbps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BitrateBounds {
    pub(crate) min_kbps: u32,
    pub(crate) max_kbps: u32,
}

impl BitrateBounds {
    pub(crate) const fn new(min_kbps: u32, max_kbps: u32) -> Self {
        Self { min_kbps, max_kbps }
    }

    /// The ceiling as the encoder-facing bits-per-second `i32` the balancer takes.
    pub(crate) fn max_bps_i32(self) -> i32 {
        kbps_to_bps_i32(self.max_kbps)
    }

    /// The floor as the encoder-facing bits-per-second `i32` the balancer takes.
    pub(crate) fn min_bps_i32(self) -> i32 {
        kbps_to_bps_i32(self.min_kbps)
    }

    const fn pack(self) -> u64 {
        ((self.min_kbps as u64) << 32) | (self.max_kbps as u64)
    }

    const fn unpack(word: u64) -> Self {
        Self {
            min_kbps: (word >> 32) as u32,
            max_kbps: (word & 0xFFFF_FFFF) as u32,
        }
    }
}

/// The session's live bitrate range, shared with the balancer thread.
///
/// ONE atomic, not two: see the module note — the loop reads both halves in a
/// single load, so a bounds change is observed whole or not at all.
#[derive(Debug)]
pub(crate) struct LiveBitrateBounds {
    pair: AtomicU64,
    // Serialize the encoder read/modify/write with the loop's target write.
    // The loop never takes the engine lock or polls the socket under this lock.
    pub(super) writer: parking_lot::Mutex<Option<BitrateBounds>>,
}

impl LiveBitrateBounds {
    // Validated rates fit in 17 bits. Distinguish temporary standby from a
    // user setting equal bounds, even if both encode the same bitrate.
    const STANDBY: u64 = 1 << 63;

    pub(crate) fn new(bounds: BitrateBounds) -> Self {
        Self {
            pair: AtomicU64::new(bounds.pack()),
            writer: parking_lot::Mutex::new(None),
        }
    }

    // Standby uses the floor for both controller bounds. Keep the operator's
    // ceiling in the other half of the same word for the bitrate event.
    pub(super) fn snapshot(&self) -> (BitrateBounds, Option<u32>) {
        let word = self.pair.load(Ordering::Relaxed);
        let bounds = BitrateBounds::unpack(word & !Self::STANDBY);
        if word & Self::STANDBY == 0 {
            (bounds, None)
        } else {
            let floor = bounds.min_kbps;
            (BitrateBounds::new(floor, floor), Some(bounds.max_kbps))
        }
    }

    pub(crate) fn get(&self) -> BitrateBounds {
        self.snapshot().0
    }

    pub(crate) fn set(&self, bounds: BitrateBounds) {
        self.pair.store(bounds.pack(), Ordering::Relaxed);
    }

    pub(super) fn standby(&self, floor: u32, ceiling: u32) {
        self.pair.store(
            BitrateBounds::new(floor, ceiling).pack() | Self::STANDBY,
            Ordering::Relaxed,
        );
    }
}

/// Validate one supplied bound in isolation: a zero cannot drive the balancer and
/// a value past the ceiling is an out-of-range request, not something to clamp.
fn check_bound(label: &str, kbps: u32) -> Result<(), EngineError> {
    if kbps == 0 {
        return Err(EngineError::ParamsInvalid(format!(
            "bitrate.{label} must be >= 1"
        )));
    }
    if kbps > MAX_BITRATE_CEILING_KBPS {
        return Err(EngineError::ParamsInvalid(format!(
            "bitrate.{label} ({kbps}) exceeds the {MAX_BITRATE_CEILING_KBPS} Kbps ceiling"
        )));
    }
    Ok(())
}

/// Resolve what a partial `reload-config` bitrate update would leave in force,
/// rejecting a resulting pair that cannot drive the balancer.
///
/// `current` is the pair already installed (`None` when no session is live).
/// Returns `Ok(None)` when the request proposes no change the engine can act on:
/// either it carried no bound at all, or it carried only one half and there is no
/// live pair to complete it against — in which case there is nothing to mutate
/// either.
///
/// # Errors
/// [`EngineError::ParamsInvalid`] for a zero, out-of-range, or inverted pair.
/// The check runs BEFORE any session mutation, so a rejected reload leaves the
/// session exactly as it was.
pub(crate) fn resolve_reload_bounds(
    current: Option<BitrateBounds>,
    requested_min: Option<u32>,
    requested_max: Option<u32>,
) -> Result<Option<BitrateBounds>, EngineError> {
    if let Some(min) = requested_min {
        check_bound("min_bitrate", min)?;
    }
    if let Some(max) = requested_max {
        check_bound("max_bitrate", max)?;
    }
    let (Some(min_kbps), Some(max_kbps)) = (
        requested_min.or(current.map(|c| c.min_kbps)),
        requested_max.or(current.map(|c| c.max_kbps)),
    ) else {
        return Ok(None);
    };
    if requested_min.is_none() && requested_max.is_none() {
        return Ok(None);
    }
    if min_kbps > max_kbps {
        return Err(EngineError::ParamsInvalid(format!(
            "bitrate.min_bitrate ({min_kbps}) must not exceed bitrate.max_bitrate ({max_kbps})"
        )));
    }
    Ok(Some(BitrateBounds::new(min_kbps, max_kbps)))
}

impl Session {
    /// Configured bounds, not the temporary standby clamp the balancer sees.
    pub(super) fn configured_bounds(&self) -> BitrateBounds {
        self.standby_saved_bounds
            .unwrap_or_else(|| self.bounds.get())
    }

    /// The controller's running target. While a dark picture rests, the encoder
    /// property holds the rest request instead, so it is read only before the
    /// bitrate loop has set a target.
    pub(super) fn running_target_kbps(&self, encoder: &gstreamer::Element) -> u32 {
        self.encoder_request
            .as_ref()
            .and_then(|request| request.target_kbps())
            .unwrap_or_else(|| {
                encoder_bitrate_kbps(encoder, self.bitrate_property, self.bitrate_unit)
            })
    }

    /// A live command's new target for the encoder, through the burst guard when
    /// the bitrate loop runs. `min_kbps` is the floor the command commits.
    pub(super) fn command_target_kbps(
        &self,
        encoder: &gstreamer::Element,
        target_kbps: u32,
        min_kbps: u32,
    ) -> Result<(), EngineError> {
        match &self.encoder_request {
            Some(request) => request.command(target_kbps, min_kbps),
            None => set_encoder_bitrate(
                encoder,
                self.bitrate_property,
                self.bitrate_unit,
                target_kbps,
            ),
        }
    }

    /// Enter the standby bitrate floor (Todo 7): save the pair currently in
    /// force, then clamp both bounds to `max(session_min, STANDBY_BITRATE_FLOOR_KBPS)`
    /// so the SRT stream keeps producing a non-zero feed while on standby.
    /// Idempotent — a second call before the matching exit never overwrites the
    /// already-saved pair with the clamped one.
    pub(crate) fn enter_standby_bitrate_floor(&mut self) {
        let current = self.bounds.get();
        let saved = *self.standby_saved_bounds.get_or_insert(current);
        let floor = saved.min_kbps.max(STANDBY_BITRATE_FLOOR_KBPS);
        self.bounds.standby(floor, saved.max_kbps);
    }

    /// Restore the pair standby saved — possibly reload-adjusted while standby
    /// was active, see `reload.rs` — the moment standby exits. No-op outside
    /// standby (nothing saved).
    pub(crate) fn exit_standby_bitrate_floor(&mut self) {
        if let Some(saved) = self.standby_saved_bounds.take() {
            self.bounds.set(saved);
        }
    }
}

impl Inner {
    /// Commit only the complete pair the live command admitted. The running
    /// projection and operator intent must agree with what the encoder will use.
    pub(super) fn commit_live_bounds(
        &mut self,
        bounds: BitrateBounds,
        pending: &mut Option<BitrateBounds>,
    ) {
        if let Some(session) = self.session.as_mut() {
            session
                .egress
                .ring
                .set_max_bitrate(u64::from(bounds.max_kbps) * 1_000);
            if let Some(saved) = session.standby_saved_bounds.as_mut() {
                *saved = bounds;
                session
                    .bounds
                    .standby(session.bounds.get().min_kbps, bounds.max_kbps);
            } else {
                // Compose every clamp since the last successful stats read.
                // Widening the range again must not undo an intervening cut.
                let previous = pending.unwrap_or(bounds);
                *pending = Some(BitrateBounds::new(
                    previous.min_kbps.clamp(bounds.min_kbps, bounds.max_kbps),
                    previous.max_kbps.clamp(bounds.min_kbps, bounds.max_kbps),
                ));
                session.bounds.set(bounds);
            }
            self.remember_live_params(super::intent::LiveField::Bitrate, |params| {
                params.bitrate.min_bitrate = bounds.min_kbps;
                params.bitrate.max_bitrate = bounds.max_kbps;
            });
        }
    }
}

impl super::Engine {
    /// Set the transcode ceiling; standby keeps its clamp until it exits.
    pub(super) fn set_bitrate_impl(
        &self,
        params: &SetBitrateParams,
    ) -> Result<SetBitrateResult, EngineError> {
        let mut inner = self.inner.lock();
        let session = inner.session.as_mut().ok_or(EngineError::NotStreaming)?;
        // Passthrough has no encoder to drive: return the typed non-applied result
        // (`applied` echoes the request, but `bitrate_control: source-fixed` +
        // `reason: passthrough` report it was NOT applied) rather than dereference a
        // `None` encoder or silently pretend adaptation happened.
        let Some(encoder) = session.encoder.as_ref() else {
            return Ok(SetBitrateResult {
                applied: AppliedBitrate {
                    max_bitrate: params.max_bitrate,
                },
                bitrate_control: Some(BitrateControl::SourceFixed),
                reason: Some("passthrough".to_string()),
            });
        };
        let live = session.configured_bounds();
        if params.max_bitrate < live.min_kbps || params.max_bitrate > MAX_BITRATE_CEILING_KBPS {
            return Err(EngineError::BitrateOutOfRange {
                min: live.min_kbps,
                max: MAX_BITRATE_CEILING_KBPS,
                got: params.max_bitrate,
            });
        }
        let bounds = session.bounds.clone();
        let mut writer = bounds.writer.lock();
        let current_kbps = session.running_target_kbps(encoder);
        let current_bitrate = if session.standby_saved_bounds.is_some() {
            current_kbps
        } else {
            // Cap the running target without raising it to the ceiling.
            let target = floor_bitrate_kbps(current_kbps.min(params.max_bitrate), live.min_kbps);
            session.command_target_kbps(encoder, target, live.min_kbps)?;
            session.egress.set_target_kbps(target);
            target
        };
        inner.commit_live_bounds(
            BitrateBounds::new(live.min_kbps, params.max_bitrate),
            &mut writer,
        );
        self.publish(Event::Bitrate {
            seq: 0,
            current_bitrate,
            max_bitrate: params.max_bitrate,
        });
        drop(writer);
        drop(inner);
        Ok(SetBitrateResult {
            applied: AppliedBitrate {
                max_bitrate: params.max_bitrate,
            },
            bitrate_control: Some(BitrateControl::Encoder),
            reason: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE: Option<BitrateBounds> = Some(BitrateBounds::new(1_000, 6_000));

    /// `EngineError` carries no `PartialEq`, so an accepted resolution is
    /// compared on its VALUE and a rejection is matched on its variant.
    fn accepted(
        current: Option<BitrateBounds>,
        min: Option<u32>,
        max: Option<u32>,
    ) -> Option<BitrateBounds> {
        resolve_reload_bounds(current, min, max).expect("the pair must be accepted")
    }

    fn rejected(current: Option<BitrateBounds>, min: Option<u32>, max: Option<u32>) -> bool {
        matches!(
            resolve_reload_bounds(current, min, max),
            Err(EngineError::ParamsInvalid(_))
        )
    }

    #[test]
    fn an_atomic_pair_round_trips_both_halves() {
        let live = LiveBitrateBounds::new(BitrateBounds::new(1_000, 6_000));
        assert_eq!(live.get(), BitrateBounds::new(1_000, 6_000));
        live.set(BitrateBounds::new(2_500, 9_000));
        assert_eq!(live.get(), BitrateBounds::new(2_500, 9_000));
        assert_eq!(live.get().max_bps_i32(), 9_000_000);
        assert_eq!(live.get().min_bps_i32(), 2_500_000);
    }

    #[test]
    fn a_min_only_update_keeps_the_live_ceiling() {
        assert_eq!(
            accepted(LIVE, Some(2_000), None),
            Some(BitrateBounds::new(2_000, 6_000))
        );
    }

    #[test]
    fn a_max_only_update_keeps_the_live_floor() {
        assert_eq!(
            accepted(LIVE, None, Some(8_000)),
            Some(BitrateBounds::new(1_000, 8_000))
        );
    }

    #[test]
    fn an_atomic_pair_update_installs_both_halves() {
        assert_eq!(
            accepted(LIVE, Some(3_000), Some(9_000)),
            Some(BitrateBounds::new(3_000, 9_000))
        );
    }

    /// The finding's core case: a min-only update whose floor crosses the ceiling
    /// ALREADY in force. Neither number is invalid on its own, which is exactly
    /// why the pair has to be resolved before it is judged.
    #[test]
    fn a_min_only_update_that_crosses_the_live_ceiling_is_rejected() {
        assert!(rejected(LIVE, Some(9_000), None));
    }

    #[test]
    fn a_max_only_update_that_falls_under_the_live_floor_is_rejected() {
        assert!(rejected(LIVE, None, Some(500)));
    }

    #[test]
    fn an_inverted_pair_is_rejected_with_no_live_session_to_complete_it() {
        assert!(rejected(None, Some(6_000), Some(500)));
    }

    #[test]
    fn a_zero_or_out_of_range_bound_is_rejected_on_either_side() {
        for (min, max) in [
            (Some(0), None),
            (None, Some(0)),
            (Some(MAX_BITRATE_CEILING_KBPS + 1), None),
            (None, Some(MAX_BITRATE_CEILING_KBPS + 1)),
        ] {
            assert!(
                rejected(LIVE, min, max),
                "min={min:?} max={max:?} must be rejected"
            );
        }
    }

    #[test]
    fn a_bitrate_block_carrying_no_bound_proposes_nothing() {
        assert_eq!(accepted(LIVE, None, None), None);
        assert_eq!(accepted(None, None, None), None);
    }

    /// A partial update with no live pair to complete it has nothing to install —
    /// and nothing to mutate either, so it is a no-op rather than an error.
    #[test]
    fn a_partial_update_with_no_live_pair_installs_nothing() {
        assert_eq!(accepted(None, Some(2_000), None), None);
        assert_eq!(accepted(None, None, Some(9_000)), None);
    }
}

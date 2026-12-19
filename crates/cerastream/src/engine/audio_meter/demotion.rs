//! Delivery-confirmation demotion (ADR-0007 §10): the judgement that a candidate
//! whose sidecar owns its capture source without producing fresh samples is not
//! metering, and the bounded re-arm that lets such a card back in.
//!
//! Split out of [`super`] alongside [`super::barrier`] so the coordinator keeps
//! only the lease/lifecycle behaviour. [`crate::engine::meter_select`] answers
//! "which cards, in what order"; this answers "which of them actually works".

use std::time::{Duration, Instant};

use cerastream_core::preview::{AudioMeterHost, MeterSidecar};

use crate::engine::meter_select::MeterTarget;

use super::quarantine::CaptureRoute;
use super::{AudioMeter, SidecarFactory};

/// How long a candidate may own the sidecar source without a fresh sample before
/// it is demoted. Generous enough for a slow USB card to start (the
/// sidecar's own open budget is 1500 ms) and short enough that an operator sees the
/// meter settle on a working card within a couple of seconds of boot or hotplug.
pub(super) const SILENT_PROBE_WINDOW: Duration = Duration::from_secs(2);

/// How long the meter stays parked once EVERY candidate has been demoted, before it
/// re-probes them all. Bounds the open/close churn of a board whose only audio card
/// is switched off, while still picking that card up on its own once it is switched
/// on — no operator action, no restart.
pub(super) const SILENT_RETRY_WINDOW: Duration = Duration::from_secs(10);

/// The live meter for one selected device.
pub(super) struct Live<S: MeterSidecar> {
    pub(super) host: AudioMeterHost<S>,
    pub(super) route: CaptureRoute,
    /// When the sidecar most recently became the confirmed owner. Only time spent
    /// owning the handle counts toward [`SILENT_PROBE_WINDOW`] — time spent
    /// streaming or mid-handoff was never this device's chance to deliver a sample.
    pub(super) owning_since: Option<Instant>,
}

impl<S: MeterSidecar> Live<S> {
    pub(super) fn note_owner_window(&mut self, now: Instant) {
        if self.host.is_metering() {
            self.owning_since.get_or_insert(now);
        } else {
            self.owning_since = None;
        }
    }

    /// The card has held the handle for the whole probe window without a delivery.
    pub(super) fn is_untriggered(&self, now: Instant) -> bool {
        let Some(owning_since) = self.owning_since else {
            return false;
        };
        let delivery_floor = self
            .host
            .last_sidecar_delivery()
            .filter(|delivered| *delivered >= owning_since)
            .unwrap_or(owning_since);
        now.saturating_duration_since(delivery_floor) >= SILENT_PROBE_WINDOW
    }
}

impl<F: SidecarFactory> AudioMeter<F> {
    /// Keep the sole PipeWire candidate's silent sidecar open once it has had its one
    /// fresh-proxy retry, instead of reopening it every probe window.
    ///
    /// A retained sidecar that delivers again means its source came back (an HDMI
    /// input after a reconnect). The retry mark is cleared at that point, so if the
    /// sidecar stalls again (a pipewiresrc that outlived the gap gives one level and
    /// then nothing) it earns a fresh sidecar rather than staying silent for good.
    /// Opens stay bounded by how often the source returns, not by elapsed time.
    pub(super) fn retain_silent_pipewire_candidate(
        &mut self,
        candidates: &[MeterTarget],
        now: Instant,
    ) -> bool {
        let retained = self.retainable_silent_pipewire_candidate(candidates);
        let Some(live) = self.live.as_mut().filter(|_| retained) else {
            self.silent_retained_since = None;
            return false;
        };
        if live.is_untriggered(now) {
            self.silent_retained_since.get_or_insert(now);
            live.host.note_sidecar_unavailable();
            return true;
        }
        let returned = self.silent_retained_since.take().is_some_and(|since| {
            live.host
                .last_sidecar_delivery()
                .is_some_and(|delivered| delivered >= since)
        });
        if returned {
            self.pipewire_retried_targets
                .remove(&live.route.capture_target);
        }
        false
    }

    /// The live sidecar is the sole PipeWire candidate, owns its source and has
    /// already had its fresh-proxy retry.
    fn retainable_silent_pipewire_candidate(&self, candidates: &[MeterTarget]) -> bool {
        if self.backend != cerastream_core::config::AudioBackend::Pipewire {
            return false;
        }
        let [target] = candidates else {
            return false;
        };
        self.live.as_ref().is_some_and(|live| {
            live.route.device == target.device
                && live.route.capture_target == target.capture_target
                && live.host.is_metering()
                && live.host.holds_device()
                && self
                    .pipewire_retried_targets
                    .contains(&live.route.capture_target)
        })
    }

    /// Demote a device that has owned the handle for the whole probe window without
    /// delivering a sample. Gated on `is_idle_stable()` — the same window a device
    /// swap already requires — so a demotion can never land mid-handoff or while the
    /// program pipeline owns the device (ADR-0007 §5).
    pub(super) fn demote_untriggered_live(&mut self, now: Instant) {
        let Some(live) = self.live.as_ref() else {
            return;
        };
        if live.host.is_idle_stable() && live.is_untriggered(now) {
            if self.backend == cerastream_core::config::AudioBackend::Pipewire
                && self
                    .pipewire_retried_targets
                    .insert(live.route.capture_target.clone())
            {
                self.retire_live(now);
                return;
            }
            self.untriggered.insert(live.route.device.clone());
        }
    }

    /// Every candidate has been demoted: there is nothing to meter, so the live host
    /// parks with a reason (never a frozen level) and the whole set is re-armed after
    /// a cool-down. Re-arming is safe precisely here — no working device is being
    /// interrupted — and it is what lets a receiver switched on later be picked up.
    pub(super) fn rearm_when_no_candidate_can_deliver(
        &mut self,
        candidates: &[MeterTarget],
        now: Instant,
    ) {
        let all_demoted = !candidates.is_empty()
            && candidates
                .iter()
                .all(|c| self.untriggered.contains(&c.device));
        if !all_demoted {
            self.retry_at = None;
            return;
        }
        match self.retry_at {
            None => self.retry_at = Some(now + SILENT_RETRY_WINDOW),
            // Dropping the host closes its ALSA handle before `reconcile` opens the
            // re-probed one, so the re-arm still holds exactly one handle. Deferred
            // while the lease is mid-handoff or the program owns the device: the
            // same idle-stable gate every other reselection uses.
            Some(at)
                if now >= at
                    && self
                        .live
                        .as_ref()
                        .is_none_or(|live| live.host.is_idle_stable()) =>
            {
                self.untriggered.clear();
                self.retry_at = None;
                self.retire_live(now);
            }
            Some(_) => {}
        }
    }

    /// The operator's preferred card was demoted while another card delivers: give
    /// it a fresh probe every [`SILENT_RETRY_WINDOW`]. Without this a preferred HDMI
    /// input that went silent for a few seconds (a source switched off, a cable
    /// reseated) stayed demoted for as long as the stand-in card delivered, so the
    /// meter never returned to it. The probe lifts only the demotion: `reconcile`
    /// then retires the stand-in through the quarantine and realizes a fresh
    /// sidecar for the preferred card, and a probe that stays silent for
    /// [`SILENT_PROBE_WINDOW`] demotes it again. That bounds the cost of a source
    /// that stays off to one open of each card per cycle.
    pub(super) fn reprobe_demoted_preference(&mut self, candidates: &[MeterTarget], now: Instant) {
        let demoted_preference = candidates
            .first()
            .filter(|candidate| {
                self.is_preferred(candidate) && self.untriggered.contains(&candidate.device)
            })
            .map(|candidate| candidate.device.clone());
        let stand_in = candidates
            .iter()
            .any(|candidate| !self.untriggered.contains(&candidate.device));
        let Some(device) = demoted_preference.filter(|_| stand_in) else {
            self.preference_retry_at = None;
            return;
        };
        match self.preference_retry_at {
            None => self.preference_retry_at = Some(now + SILENT_RETRY_WINDOW),
            Some(at)
                if now >= at
                    && self
                        .live
                        .as_ref()
                        .is_none_or(|live| live.host.is_idle_stable()) =>
            {
                self.untriggered.remove(&device);
                self.preference_retry_at = None;
            }
            Some(_) => {}
        }
    }
}

#[cfg(test)]
mod tests;

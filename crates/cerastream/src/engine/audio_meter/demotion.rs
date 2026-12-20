//! Delivery-confirmation demotion (ADR-0007 §10): the judgement that a candidate
//! whose sidecar owns its capture source without producing fresh samples is not
//! metering, and the bounded re-arm that lets such a card back in.
//!
//! Split out of [`super`] alongside [`super::barrier`] so the coordinator keeps
//! only the lease/lifecycle behaviour. [`crate::engine::meter_select`] answers
//! "which cards, in what order"; this answers "which of them actually works".

use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{AudioMeterHost, MeterSidecar};

use crate::engine::meter_select::MeterTarget;

use super::quarantine::CaptureRoute;
use super::{AudioMeter, SidecarFactory, SourceNode};

/// How long a candidate may own the sidecar source without a fresh sample before
/// it is demoted. Generous enough for a slow USB card to start (the
/// sidecar's own open budget is 1500 ms) and short enough that an operator sees the
/// meter settle on a working card within a couple of seconds of boot or hotplug.
pub(super) const SILENT_PROBE_WINDOW: Duration = Duration::from_secs(2);

/// The longest a PipeWire capture's probe window waits for the first answer about
/// its source node. Until that answer its silence is held back, so the window
/// starts only then; the bound covers several inputs queued behind a slow
/// `pw-dump` (one query at a time, each killed after a second) and keeps a
/// capture that is never answered from waiting for good.
pub(super) const NODE_ANSWER_WAIT: Duration = Duration::from_secs(5);

/// How long the meter stays parked once EVERY candidate has been demoted, before it
/// re-probes them all. Bounds the open/close churn of a board whose only audio card
/// is switched off, while still picking that card up on its own once it is switched
/// on — no operator action, no restart.
pub(super) const SILENT_RETRY_WINDOW: Duration = Duration::from_secs(10);

/// The longest wait between re-probes of a demoted preferred card whose source
/// stays off. Bounds how long a returning source waits for the meter, and keeps
/// the stand-in's interruptions to one probe window a minute.
pub(super) const PREFERENCE_PROBE_MAX: Duration = Duration::from_secs(60);

/// The live meter for one selected device.
pub(super) struct Live<S: MeterSidecar> {
    pub(super) host: AudioMeterHost<S>,
    pub(super) route: CaptureRoute,
    /// When the sidecar most recently became the confirmed owner. Only time spent
    /// owning the handle counts toward [`SILENT_PROBE_WINDOW`] — time spent
    /// streaming or mid-handoff was never this device's chance to deliver a sample.
    pub(super) owning_since: Option<Instant>,
    /// When this owner window first learned whether its PipeWire source node runs
    /// (an answer, or signal). The probe window starts then, see
    /// [`NODE_ANSWER_WAIT`].
    pub(super) node_answered: Option<Instant>,
    /// The last answer about the source node said it is stopped (not merely
    /// unanswered), and no signal has come since.
    pub(super) node_stopped: bool,
}

impl<S: MeterSidecar> Live<S> {
    pub(super) fn note_owner_window(&mut self, now: Instant) {
        if self.host.is_metering() {
            self.owning_since.get_or_insert(now);
        } else {
            self.owning_since = None;
            self.node_answered = None;
            self.node_stopped = false;
        }
    }

    /// Ask whether a PipeWire capture's source node runs while the capture carries
    /// no signal.
    ///
    /// Every PipeWire capture joins the `pipewire.dummy` group (ADR-0010), so a
    /// source node that never started (left suspended or in error while our link
    /// stays active) does not starve the stream: the Dummy-Driver keeps clocking it
    /// with zero-filled buffers, which delivery confirmation would otherwise take
    /// for a quiet source. A node reported stopped makes those buffers count as no
    /// delivery, so the usual retry and `unavailable` path applies. The question
    /// is asked from a capture's first tick and only an answer read since this
    /// owner window began is used, so a capture is judged by its own node, not a
    /// namesake from before a reconnect. Until that first answer its silence is
    /// held back (signal never is), so a fresh capture of a stopped node never
    /// counts a buffer, and its probe window waits for that answer (bounded by
    /// [`NODE_ANSWER_WAIT`]). Recent signal proves the node runs and needs no
    /// question; once it fades, that proof stands until an answer asked for
    /// on a later tick.
    pub(super) fn check_pipewire_source<F: SidecarFactory>(
        &mut self,
        factory: &mut F,
        now: Instant,
    ) {
        if self.route.backend != AudioBackend::Pipewire {
            return;
        }
        let last_signal = self
            .host
            .last_sidecar_signal()
            .filter(|signal| self.owning_since.is_some_and(|since| *signal >= since));
        let signal = last_signal
            .is_some_and(|signal| now.saturating_duration_since(signal) < SILENT_PROBE_WINDOW);
        if signal || !self.host.is_metering() {
            self.host.set_source_stopped(false);
            self.node_stopped = false;
            if signal {
                self.node_answered.get_or_insert(now);
            }
            return;
        }
        // Only evidence read during this owner window counts: an answer from
        // before it may describe a node that has since gone and come back. Likewise
        // signal outlasts every answer asked for before it or on its own tick, where
        // the question goes out before the levels are read.
        let since = last_signal
            .map(|signal| signal + Duration::from_nanos(1))
            .or(self.owning_since)
            .unwrap_or(now);
        let node = factory.pipewire_source_node(&self.route.capture_target, since, now);
        let stopped = match node {
            SourceNode::Stopped => true,
            // Signal earlier in this window already showed the node running, which
            // stands until an answer replaces it.
            SourceNode::Unanswered => self.node_answered.is_none(),
            SourceNode::Running | SourceNode::Unknown => false,
        };
        if node != SourceNode::Unanswered {
            self.node_answered.get_or_insert(now);
            self.node_stopped = stopped;
        }
        self.host.set_source_stopped(stopped);
    }

    /// The card has held the handle for the whole probe window without a delivery.
    ///
    /// A PipeWire capture's window starts once its source node is first answered
    /// (at most [`NODE_ANSWER_WAIT`] into the owner window): until then its silence
    /// is held back for want of evidence, which is not a failure to deliver. A
    /// capture that received no buffer at all has nothing held back, so its window
    /// starts with its ownership like any other card's.
    pub(super) fn is_untriggered(&self, now: Instant) -> bool {
        let Some(owning_since) = self.owning_since else {
            return false;
        };
        let withheld = self
            .host
            .last_withheld_silence()
            .is_some_and(|withheld| withheld >= owning_since);
        let window_start = if withheld {
            let bound = owning_since + NODE_ANSWER_WAIT;
            self.node_answered
                .map_or(bound, |answered| answered.min(bound))
        } else {
            owning_since
        };
        let delivery_floor = self
            .host
            .last_sidecar_delivery()
            .filter(|delivered| *delivered >= owning_since)
            .unwrap_or(owning_since)
            .max(window_start);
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
    ///
    /// [`Self::retire_stopped_pipewire_candidate`] is the exception.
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
        // Checked before the silence: a tick that comes a probe window or more
        // after the one returning level must still see it.
        let returned = self.silent_retained_since.is_some_and(|since| {
            live.host
                .last_sidecar_delivery()
                .is_some_and(|delivered| delivered >= since)
        });
        if returned {
            self.silent_retained_since = None;
            self.pipewire_retried_targets
                .remove(&live.route.capture_target);
            return false;
        }
        if live.is_untriggered(now) {
            self.silent_retained_since.get_or_insert(now);
            live.host.note_sidecar_unavailable();
            return true;
        }
        self.silent_retained_since = None;
        false
    }

    /// A source node known to be stopped is not started again by PipeWire under a
    /// capture that stays linked to it, so waiting cannot bring it back: a retained
    /// sidecar gives way to a fresh one every [`SILENT_RETRY_WINDOW`]. A node that runs
    /// silently, or whose state is unknown, is never reopened for that.
    ///
    /// Judged after this tick's own answer and levels, so that a source which runs
    /// again by now keeps its sidecar.
    pub(super) fn retire_stopped_pipewire_candidate(&mut self, now: Instant) {
        let due = self
            .silent_retained_since
            .is_some_and(|since| now.saturating_duration_since(since) >= SILENT_RETRY_WINDOW);
        let stopped = self.live.as_ref().is_some_and(|live| {
            live.route.backend == AudioBackend::Pipewire
                && live.node_stopped
                && live.host.is_metering()
                && live.is_untriggered(now)
        });
        if due && stopped && !self.barred(self.backend) {
            self.silent_retained_since = None;
            self.retire_live(now);
        }
    }

    /// The live sidecar is the sole PipeWire candidate, owns its source and has
    /// already had its fresh-proxy retry.
    fn retainable_silent_pipewire_candidate(&self, candidates: &[MeterTarget]) -> bool {
        if self.backend != AudioBackend::Pipewire {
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
            if self.backend == AudioBackend::Pipewire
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
    /// it a fresh probe on a backed-off cadence. Without this a preferred HDMI
    /// input that went silent for a few seconds (a source switched off, a cable
    /// reseated) stayed demoted for as long as the stand-in card delivered, so the
    /// meter never returned to it.
    ///
    /// The stand-in is retired only for a probe that can run: a preferred target
    /// still blocked by its own release keeps the stand-in metering, and a probe
    /// the factory cannot open leaves the card demoted, so `reconcile` restores the
    /// stand-in. A probe that stays silent for [`SILENT_PROBE_WINDOW`] demotes the
    /// card again. The first probe comes [`SILENT_RETRY_WINDOW`] after the
    /// demotion; each probe that does not deliver doubles the wait, up to
    /// [`PREFERENCE_PROBE_MAX`], until the card delivers again. A source that
    /// stays off costs one open of each card per cycle and a growing cycle.
    pub(super) fn reprobe_demoted_preference(&mut self, candidates: &[MeterTarget], now: Instant) {
        let Some(preferred) = candidates.first().filter(|c| self.is_preferred(c)) else {
            self.preference_retry_at = None;
            self.preference_probes = 0;
            return;
        };
        if !self.untriggered.contains(&preferred.device) {
            self.preference_retry_at = None;
            let delivered = self.live.as_ref().is_some_and(|live| {
                live.route.device == preferred.device && live.host.last_sidecar_delivery().is_some()
            });
            if delivered {
                self.preference_probes = 0;
            }
            return;
        }
        let stand_in = candidates
            .iter()
            .any(|candidate| !self.untriggered.contains(&candidate.device));
        if !stand_in {
            self.preference_retry_at = None;
            return;
        }
        let interval = self.preference_probe_interval();
        let due = *self.preference_retry_at.get_or_insert(now + interval);
        let idle = self
            .live
            .as_ref()
            .is_none_or(|live| live.host.is_idle_stable());
        if now < due || !idle {
            return;
        }
        self.preference_probes = self.preference_probes.saturating_add(1);
        self.preference_retry_at = Some(now + self.preference_probe_interval());
        if self.target_blocked(self.backend, preferred, now) {
            return;
        }
        self.retire_live(now);
        if let Some(probe) = self.build_live(preferred, now) {
            self.untriggered.remove(&preferred.device);
            self.preference_retry_at = None;
            self.live = Some(probe);
        }
    }

    /// The wait before the next re-probe of the demoted preferred card.
    fn preference_probe_interval(&self) -> Duration {
        let doublings = self.preference_probes.min(3);
        SILENT_RETRY_WINDOW
            .saturating_mul(1 << doublings)
            .min(PREFERENCE_PROBE_MAX)
    }
}

#[cfg(test)]
mod tests;

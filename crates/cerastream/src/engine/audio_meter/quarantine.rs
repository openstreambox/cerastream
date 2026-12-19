//! Bounded quarantine for a sidecar whose release did not complete when it was
//! retired, plus the per-target backoff that stops the meter re-opening a
//! target whose release keeps failing.
//!
//! Board evidence (task-35 follow-up, 2026-09-20/21): `reconcile` used to
//! retire the current live sidecar by simply overwriting or clearing
//! `self.live`, dropping whatever was there. [`MeterSidecarPipeline`]'s own
//! `Drop` drives its NULL transition on a scratch thread with a bounded wait —
//! but on TIMEOUT that thread keeps running, still holding a clone of the
//! `gst::Pipeline`, for as long as the transition takes to finish. Against a
//! capture node stuck permanently in an error state (the HDMI-RX case; the
//! same mechanism reproduces for ANY node that never lets its source element's
//! streaming task exit), that transition never finishes, so every retire that
//! landed on a plain drop abandoned one whole pipeline — GStreamer streaming
//! thread, PipeWire stream/node, ~8-9 fds — forever, and the reconcile loop
//! kept retrying the same target every cycle, leaking one more each time.
//!
//! [`super::AudioMeter::retire_sidecar`] is the fix's other half of this
//! module: instead of dropping, it polls once (non-blocking — see
//! [`MeterSidecar::poll_release`]) and, only if that poll is not already done,
//! quarantines the sidecar here rather than abandoning it to `Drop`.
//! [`super::AudioMeter::poll_quarantine`] reaps a quarantined entry the moment
//! its release actually completes, so a transition that eventually finishes is
//! reclaimed promptly. [`AudioMeter::target_blocked`] refuses to reopen a
//! target while its own quarantined release is still outstanding, which is
//! what turns "one abandoned pipeline every cycle" into "at most one
//! outstanding release per target, ever" — a constant cost instead of a linear
//! one. The consecutive-failure counter below adds the second half of the
//! fix's brief: once a target has failed to release cleanly
//! [`MAX_CONSECUTIVE_RELEASE_FAILURES`] times in a row, the meter stops
//! retrying it at all for [`RELEASE_BACKOFF_WINDOW`], rather than re-arming on
//! the very next reconcile the moment the quarantine happens to clear.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::audio_lease::RELEASE_TIMEOUT;
use cerastream_core::preview::MeterSidecar;
use cerastream_core::sources::AlsaPcmSpec;

use crate::engine::meter_select::MeterTarget;

use super::{AudioMeter, SidecarFactory};

/// How many consecutive retirements of a target may fail to release cleanly
/// before the meter stops opening a fresh sidecar against it. Small on
/// purpose: a target that is genuinely wedged fails every single time, so this
/// exists to absorb a couple of merely-slow-but-real releases (a device that
/// takes slightly over [`crate::engine::audio_meter`]'s bounded window to
/// close) without mistaking them for a permanent fault.
const MAX_CONSECUTIVE_RELEASE_FAILURES: u32 = 3;

/// How long a target stays blocked once it trips the failure count. Long
/// enough that a wedged node cannot re-trip the breaker every reconcile tick
/// (which is what reproduced the original leak at a ~30 s cadence); short
/// enough that a target which genuinely recovers — a cable reseated, a service
/// restarted — is not locked out for the life of the process.
const RELEASE_BACKOFF_WINDOW: Duration = Duration::from_secs(300);

/// The selected endpoint and native address of a capture, both fixed at open time.
pub(super) struct CaptureRoute {
    pub(super) backend: AudioBackend,
    pub(super) device: String,
    pub(super) capture_target: String,
}

impl CaptureRoute {
    pub(super) fn new(backend: AudioBackend, target: &MeterTarget) -> Self {
        Self {
            backend,
            device: target.device.clone(),
            capture_target: target.capture_target.clone(),
        }
    }

    fn conflicts(&self, backend: AudioBackend, target: &MeterTarget) -> bool {
        self.backend == backend
            && (self.capture_target == target.capture_target || target.same_endpoint(&self.device))
    }
}

fn release_key(backend: AudioBackend, device: &str) -> (&'static str, String) {
    let endpoint = match AlsaPcmSpec::classify(device) {
        AlsaPcmSpec::Card { card_id, .. } => format!("hw:CARD={card_id}"),
        AlsaPcmSpec::Opaque(pcm) => pcm,
    };
    (backend.as_str(), endpoint)
}

/// Retain both the sidecar and the ownership it still holds until release is confirmed.
pub(super) struct Quarantined<S> {
    sidecar: S,
    route: CaptureRoute,
    retired_at: Instant,
}

/// A target's recent release history: how many retirements in a row failed to
/// release cleanly, and — once that streak trips the breaker — the deadline
/// before the meter will try it again.
#[derive(Default)]
pub(super) struct TargetHealth {
    consecutive_failures: u32,
    blocked_until: Option<Instant>,
}

impl<F: SidecarFactory> AudioMeter<F> {
    /// Retire `self.live`, if any, through the quarantine. The single path
    /// every `self.live = …` retirement site goes through — never assign over
    /// or clear `self.live` directly, or the old sidecar's `Drop` may abandon
    /// its still-releasing pipeline exactly as described above.
    pub(super) fn retire_live(&mut self, now: Instant) {
        if let Some(live) = self.live.take() {
            self.retire_sidecar(live.host.into_sidecar(), live.route, now);
        }
    }

    /// Retire one sidecar for `target`. A poll that completes immediately costs
    /// nothing (the pipeline is at NULL; dropping it here spawns no thread and
    /// releases every resource normally). A poll that has not completed is
    /// quarantined rather than dropped, and the target's failure streak is
    /// recorded so a target that keeps failing eventually backs off.
    pub(super) fn retire_sidecar(
        &mut self,
        mut sidecar: F::Sidecar,
        route: CaptureRoute,
        now: Instant,
    ) {
        let released_cleanly = sidecar.poll_release();
        self.record_release_outcome(&route, released_cleanly, now);
        if !released_cleanly {
            self.quarantine.push(Quarantined {
                sidecar,
                route,
                retired_at: now,
            });
        }
    }

    /// Poll every quarantined sidecar, reaping the ones whose release has since
    /// completed. Called on every tick so a transition that eventually
    /// finishes is reclaimed promptly rather than sitting quarantined for the
    /// life of the process.
    ///
    /// The retire-time poll never waits, so a live pipeline's ordinary NULL
    /// transition is always still in flight there and was counted as a failure.
    /// One that completes within [`RELEASE_TIMEOUT`], the bound a blocking
    /// `close()` would have waited, was a clean release after all and clears the
    /// target's streak. Only a release that overran the bound, or never ends, keeps
    /// counting toward the backoff, so routine swaps between cards never trip it.
    ///
    /// A release is judged by when it reached NULL, as the sidecar reports it, not
    /// by when this poll saw it: a bounded open in the same tick can hold the loop
    /// for longer than the bound, and the release may have finished early or late
    /// within that wait. `now` stands in only for a sidecar that cannot tell.
    pub(super) fn poll_quarantine(&mut self, now: Instant) {
        let mut quarantine = std::mem::take(&mut self.quarantine);
        quarantine.retain_mut(|held| {
            if !held.sidecar.poll_release() {
                return true;
            }
            let released_at = held.sidecar.released_at().unwrap_or(now);
            if released_at.saturating_duration_since(held.retired_at) <= RELEASE_TIMEOUT {
                self.release_health
                    .remove(&release_key(held.route.backend, &held.route.device));
            }
            false
        });
        self.quarantine = quarantine;
    }

    /// Give every quarantined capture the program in flight bars its bounded release;
    /// one that completes leaves the quarantine.
    pub(super) fn close_barred_quarantine(&mut self) {
        let mut quarantine = std::mem::take(&mut self.quarantine);
        quarantine.retain_mut(|held| !(self.barred(held.route.backend) && held.sidecar.close()));
        self.quarantine = quarantine;
    }

    /// Whether a quarantined capture may still hold a card a launching program needs.
    pub(super) fn barred_release_outstanding(&self) -> bool {
        self.quarantine
            .iter()
            .any(|held| self.barred(held.route.backend))
    }

    /// Refuse another idle capture while its device or native address is still owned.
    pub(super) fn target_blocked(
        &self,
        backend: AudioBackend,
        target: &MeterTarget,
        now: Instant,
    ) -> bool {
        if self
            .live
            .iter()
            .chain(self.targets.owners())
            .any(|live| live.host.holds_device() && live.route.conflicts(backend, target))
            || self
                .quarantine
                .iter()
                .any(|held| held.route.conflicts(backend, target))
        {
            return true;
        }
        self.release_health
            .get(&release_key(backend, &target.device))
            .and_then(|health| health.blocked_until)
            .is_some_and(|until| now < until)
    }

    /// Forget release history for targets no longer among the current
    /// candidates, mirroring [`super::demotion`]'s own retain rule: a demotion
    /// (and, here, a release-failure streak) lasts only as long as the device
    /// stays enumerated, so an unplug/replug always earns a fresh probe rather
    /// than inheriting a stale backoff for a device that is not even the same
    /// physical unit any more.
    pub(super) fn prune_release_health(&mut self, candidates: &[MeterTarget]) {
        self.release_health.retain(|(backend, endpoint), _| {
            *backend != self.backend.as_str()
                || candidates
                    .iter()
                    .any(|candidate| candidate.same_endpoint(endpoint))
        });
    }

    fn record_release_outcome(
        &mut self,
        route: &CaptureRoute,
        released_cleanly: bool,
        now: Instant,
    ) {
        let key = release_key(route.backend, &route.device);
        if released_cleanly {
            self.release_health.remove(&key);
            return;
        }
        let health = self.release_health.entry(key).or_default();
        health.consecutive_failures += 1;
        if health.consecutive_failures >= MAX_CONSECUTIVE_RELEASE_FAILURES {
            let blocked_until = now + RELEASE_BACKOFF_WINDOW;
            health.blocked_until = Some(blocked_until);
            let target = &route.capture_target;
            cerastream_core::jlog!(
                Info,
                "WARN meter-sidecar-backoff: {target} failed to release cleanly \
                 {} times in a row — pausing retries for {RELEASE_BACKOFF_WINDOW:?}",
                health.consecutive_failures,
            );
        }
    }
}

/// The two fields [`AudioMeter`] carries for this module — declared here so the
/// struct definition and its field list stay next to the behaviour that owns
/// them, the same split [`super::barrier`] and [`super::demotion`] use for
/// their own state.
pub(super) type Quarantine<S> = Vec<Quarantined<S>>;
pub(super) type ReleaseHealth = BTreeMap<(&'static str, String), TargetHealth>;

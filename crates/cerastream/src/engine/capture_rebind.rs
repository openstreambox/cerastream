//! Mid-stream capture-leg rebind (Todo 35, L6): the run-loop tick that reconciles
//! the live session's capture legs against the hotplug `DeviceRegistry` — tearing
//! down a leg whose device vanished and re-splicing a degraded device that
//! returned, under bounded slow-lane retries. It reuses the SAME device-monitor
//! stream `list-devices` and the audio meter consume; there is no parallel
//! hotplug mechanism. `docs/notes/capture-leg-resilience.md` records the policy.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;

use cerastream_core::sources::{stable_identity, DiscoveredDevice};
use cerastream_ipc::error::{
    CaptureCause, CaptureCauseEntry, EngineError, ProcessErrorCode, ProcessErrorSource,
};
use cerastream_ipc::events::Event;

use super::authority::CutIn;
use super::capture::{
    probe_capture_leg_spec, realize_capture_leg_into, CaptureIntent, CaptureLegBuild,
    CaptureLegTarget, RealizedCaptureLeg,
};
use super::capture_resilience::loss_policy::{
    plan_capture_loss, LossDisposition, LossTrigger, SessionShape,
};
use super::capture_resilience::recovery_lanes::{
    dedupe_rejoins, repromote_due, should_reset_on_added, RecoveryLane,
};
use super::capture_resilience::{
    capture_degraded_notice, capture_promoted_notice, capture_rejoined_notice,
    plan_capture_start_with_origin, plan_rejoins, reconcile_capture_legs, ActiveIntent,
    CaptureLegOutcome, CaptureStartPlan, LegReadiness, OwnedCaptureLegBuild, StartOrigin,
};
use super::composition::{op, JobCustody};
use super::devices::capture_video_devices;
use super::held_devices::{held_for, merge_held};
use super::mic_routes::CaptureRelease;
use super::{Engine, Leg, Session, SessionMode, STANDBY_LEG_ID};

/// The session shape [`plan_capture_loss`] needs to disposition a loss, derived
/// from live session state. Shared by all three loss triggers (bus error,
/// hotplug vanish, HDMI source change) so they can never disagree about which
/// session mode they are deciding for.
pub(super) fn session_shape(session: &Session) -> SessionShape {
    match session.mode {
        SessionMode::Composition => SessionShape::Composition {
            primary: session
                .composition
                .as_ref()
                .map(|c| c.primary_input_id.clone())
                .unwrap_or_default(),
            secondary: session
                .composition
                .as_ref()
                .map(|c| c.secondary_input_id.clone()),
            down: session.composition.as_ref().is_some_and(|c| c.is_down()),
        },
        SessionMode::Passthrough => SessionShape::Passthrough,
        SessionMode::Transcode => SessionShape::Switching,
    }
}

/// Post-splice bus-error attribution + degrade: the same reconciliation this tick
/// performs, driven by a leg's own GStreamer failure instead of a hotplug vanish.
pub(super) mod bus_error;
mod source_change;

/// The pre-flight probe bound at start (the full negotiation budget, matching the
/// audio `probe_alsa_open`). A returned device's fast tries use a shorter bound so
/// the supervision-loop tick that probes it stays responsive; its slow-lane tries
/// are seconds apart and wait this long too, or a camera whose first picture takes
/// longer than the short bound would start but never come back.
pub(super) const START_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
pub(super) enum CaptureProbe<'a> {
    Start(Option<&'a CaptureRelease>),
    /// A rejoin: every native step is admitted afresh on the job's graph.
    Rebind(&'a JobCustody, Duration),
}

/// Test seam: the capture spec a rejoin on this pipeline realizes instead of
/// the device's own, so the production probe and splice run on the host.
#[cfg(test)]
pub(super) static REJOIN_SPEC: parking_lot::Mutex<
    Vec<(gst::Pipeline, cerastream_core::graph::GraphSpec)>,
> = parking_lot::Mutex::new(Vec::new());

mod edits;
mod rejoin;
mod secondary;
pub(in crate::engine) use edits::CameraEdits;
use rejoin::RebindJob;
pub(in crate::engine) use secondary::PreparedSecondary;
#[cfg(test)]
pub(super) use secondary::PUSH_HELD;
const REBIND_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

pub(super) enum ProbedCaptureLeg {
    Playable(RealizedCaptureLeg),
    Unavailable(CaptureCause),
}

/// The owned build context a capture-leg transcode session keeps so the rebind can
/// re-splice a returned device's leg with the same parameters the start used, plus
/// the per-device recovery lane that bounds the rebind loop.
pub(crate) struct CaptureRebindCtx {
    pub source_changes:
        BTreeMap<String, std::sync::Arc<super::capture::hdmirx::node::SourceChanges>>,
    pub builds: BTreeMap<String, OwnedCaptureLegBuild>,
    pub lanes: BTreeMap<String, RecoveryLane>,
    pub previous_present: BTreeSet<String>,
    pub last_self_release: BTreeMap<String, Instant>,
    pub committed_at: BTreeMap<String, Instant>,
    #[cfg(test)]
    pub test_clock: Option<std::sync::Arc<dyn Fn() -> Instant + Send + Sync>>,
    /// The operator's intended active source (Todo 36), distinct from the CURRENT
    /// active leg (a fallback after a degrade): the re-promotion target.
    pub operator_active: Option<ActiveIntent>,
    /// Reboot-stable identity per capture leg id, so a degraded id's remembered
    /// identity resolves a renumbered return.
    pub identities: BTreeMap<String, Option<String>>,
    /// The discovery row of each of them. One that is out keeps it here, so a rebuild
    /// can go on waiting for it.
    pub cameras: BTreeMap<String, DiscoveredDevice>,
    /// The identity of the camera the session mode and input format were chosen
    /// for. Another camera that takes over its id opens at a mode of its own.
    pub chosen_identity: Option<String>,
    /// The operator's OWN selection when it degraded at start, so the start
    /// notice can say the stream is holding rather than silently switching.
    pub degraded_selected: Option<String>,
    pub capture_causes: BTreeMap<String, CaptureCause>,
}

impl CaptureRebindCtx {
    fn now(&self) -> Instant {
        #[cfg(test)]
        if let Some(clock) = &self.test_clock {
            return clock();
        }
        Instant::now()
    }

    fn record_self_release(&mut self, id: &str) {
        let key = self
            .identities
            .get(id)
            .and_then(Clone::clone)
            .unwrap_or_else(|| id.to_string());
        self.last_self_release.insert(key, self.now());
    }

    fn observe_present(&mut self, registry: &[DiscoveredDevice], now: Instant) {
        let present: BTreeSet<String> = registry
            .iter()
            .map(|device| stable_identity(device).unwrap_or_else(|| device.id.clone()))
            .collect();
        for added in present.difference(&self.previous_present) {
            if should_reset_on_added(now, self.last_self_release.get(added).copied()) {
                for (id, identity) in &self.identities {
                    if identity.as_deref().unwrap_or(id) == added {
                        self.lanes.entry(id.clone()).or_default().reset();
                    }
                }
            }
        }
        self.previous_present = present;
    }

    #[cfg(test)]
    /// A minimal context carrying only the start-policy record, for tests that
    /// drive the start notices on a fake session.
    pub(crate) fn fake_degraded_selected(id: &str) -> Self {
        let mut capture_causes = BTreeMap::new();
        capture_causes.insert(id.to_string(), CaptureCause::NoSignal);
        Self {
            source_changes: BTreeMap::new(),
            builds: BTreeMap::new(),
            lanes: BTreeMap::new(),
            previous_present: BTreeSet::new(),
            last_self_release: BTreeMap::new(),
            committed_at: BTreeMap::new(),
            test_clock: None,
            operator_active: None,
            identities: BTreeMap::new(),
            cameras: BTreeMap::new(),
            chosen_identity: None,
            degraded_selected: Some(id.to_string()),
            capture_causes,
        }
    }
}

impl Session {
    /// Drop one live capture leg out of the program and record it degraded — the
    /// SINGLE path into [`Self::degraded_inputs`], shared by the hotplug-vanish
    /// teardown below and the post-splice bus-error degrade
    /// (`engine::capture_bus_error`). Recording the id is what hands the leg to
    /// `plan_rejoins`, so a leg that skips this is unrecoverable for the session.
    /// Idempotent: a leg both reconcilers reach is recorded once.
    fn plan_degrade(&mut self, id: &str, edits: &mut CameraEdits) {
        edits.remove(self, id, true);
        if !self.degraded_inputs.iter().any(|d| d == id) {
            self.degraded_inputs.push(id.to_string());
        }
    }

    #[cfg(test)]
    pub(super) fn degrade_capture_leg(&mut self, id: &str) {
        let mut edits = CameraEdits::default();
        self.plan_degrade(id, &mut edits);
        edits.run(None, None);
    }

    /// The `LossDisposition::EnterStandby` handler (Todo 7): the last real
    /// capture input is lost, by any trigger. `id` degrades exactly like any
    /// other lost leg — it lands in `degraded_inputs` and stays REJOINABLE, the
    /// existing rejoin machinery is what brings it back — but the program keeps
    /// producing by falling over to the passive [`STANDBY_LEG_ID`] leg instead of
    /// going dark, and the bitrate floor clamps down so the SRT stream survives
    /// on a non-zero feed. Publishes exactly ONE notice, reusing the existing
    /// `capture_video_error` code.
    fn plan_standby(
        &mut self,
        id: &str,
        cause: Option<CaptureCause>,
        edits: &mut CameraEdits,
    ) -> Event {
        self.plan_degrade(id, edits);
        self.set_active_leg(STANDBY_LEG_ID, edits);
        self.standby_since = Some(std::time::SystemTime::now());
        if let Some(cause) = cause {
            if let Some(ctx) = self.rebind.as_mut() {
                ctx.capture_causes.insert(id.to_string(), cause);
            }
        }
        self.enter_standby_bitrate_floor();
        Event::Error {
            seq: 0,
            code: ProcessErrorCode::CaptureVideoError,
            source: ProcessErrorSource::Engine,
            reason: Some(
                "all capture inputs unavailable; streaming standby until a camera returns"
                    .to_string(),
            ),
            selected: false,
            capture_cause: cause,
        }
    }

    #[cfg(test)]
    pub(super) fn enter_standby(&mut self, id: &str, cause: Option<CaptureCause>) -> Event {
        let mut edits = CameraEdits::default();
        let notice = self.plan_standby(id, cause, &mut edits);
        edits.run(None, None);
        notice
    }

    /// Record a composition fault — the compositor refused a frame, or its
    /// PRIMARY leg failed — as ONE event against the input that actually broke.
    ///
    /// Degrading the primary is what makes recovery possible at all:
    /// [`Self::degraded_inputs`] is the only input to `plan_rejoins`, and an
    /// onboard HDMI-RX never leaves the device registry (losing cable signal is
    /// not a device-vanish event), so nothing else in this tick could ever see it
    /// as torn down. Surfacing the error instead left it in exactly the untracked
    /// limbo this module exists to abolish.
    ///
    /// This is the ONLY primary-loss handler: both a genuine compositor-origin
    /// refusal and an attributed primary-leg bus error/vanish take this path
    /// and latch [`CompositionSession::mark_down`], so [`Self::resume_composition`]
    /// always rebuilds the flushed secondary pad on rejoin. Composition
    /// primary-loss continuity beyond this raw latch (a black in-graph floor,
    /// or an internal suspend to the secondary alone) is
    /// `engine/composition_suspend.rs`'s job, keyed off `mark_down`'s
    /// timestamp — see that module's doc comment.
    fn fault_composition(&mut self, reason: &str, edits: &mut CameraEdits) -> Option<Event> {
        let primary = self.composition.as_mut().map(|composition| {
            composition.mark_down();
            composition.primary_input_id.clone()
        })?;
        self.plan_degrade(&primary, edits);
        Some(capture_degraded_notice(
            &primary,
            &format!("composition primary lost: {reason}"),
            None,
        ))
    }

    /// The composition primary rejoined: clear the latch and queue the
    /// secondary for rebuild.
    ///
    /// The secondary is rebuilt even though it never failed. Its aggregator pad is
    /// still latched at `NOT_NEGOTIATED` — only a freshly requested pad or a
    /// `STREAM_START` clears one (gstaggregator.c:1965-1985) — and its own source
    /// task already stopped on that flow return, so without a rebuild the
    /// composition re-refuses the very next frame. It is degraded SILENTLY: this
    /// is part of the primary's recovery, not an independent capture failure.
    fn resume_composition(&mut self, rejoined: &str, edits: &mut CameraEdits) {
        let secondary = match self.composition.as_mut() {
            Some(composition)
                if composition.is_down() && composition.primary_input_id == rejoined =>
            {
                composition.mark_up();
                composition.secondary_input_id.clone()
            }
            _ => return,
        };
        if self.legs.iter().any(|leg| leg.id == secondary) {
            self.plan_degrade(&secondary, edits);
            if let Some(ctx) = self.rebind.as_mut() {
                ctx.lanes.entry(secondary).or_default().reset();
            }
        }
    }
}

impl Engine {
    /// Probe one capture leg to PLAYING readiness and, when playable, splice it —
    /// the production probe-then-splice the degrade/rebind paths share. `Ok(None)`
    /// means signal-less (degrade), `Err` a build failure. Delegated to the test
    /// realizer when one is installed so the behavior runs without hardware.
    pub(super) fn realize_capture_leg_probed(
        &self,
        pipeline: &gst::Pipeline,
        target: &CaptureLegTarget,
        build: &CaptureLegBuild,
        device: &DiscoveredDevice,
        index: usize,
        probe: CaptureProbe<'_>,
    ) -> Result<ProbedCaptureLeg, EngineError> {
        #[cfg(test)]
        let test_realizer = self.test_leg_realizer.lock().clone();
        #[cfg(test)]
        if let Some(realizer) = test_realizer {
            return realizer(pipeline, target.element(), &device.id, index).map(|leg| match leg {
                Some(leg) => ProbedCaptureLeg::Playable(leg),
                None => ProbedCaptureLeg::Unavailable(CaptureCause::NoSignal),
            });
        }
        let rejoin = match probe {
            CaptureProbe::Rebind(job, _) => Some(job),
            CaptureProbe::Start(_) => None,
        };
        let prepare = rejoin
            .map(|job| job.next::<op::Prepare>("rejoin-prepare"))
            .transpose()?;
        // Each native entry reads the fence first: on RK3588 the spec already
        // reads an HDMI receiver.
        if let Some(cause) = self.refuse_open(device, rejoin.is_some())? {
            return Ok(ProbedCaptureLeg::Unavailable(cause));
        }
        #[cfg(test)]
        let seam = REJOIN_SPEC
            .lock()
            .iter()
            .find(|(at, _)| at == pipeline)
            .map(|(_, spec)| spec.clone());
        #[cfg(not(test))]
        let seam = None;
        let spec = match seam.map_or_else(|| bus_error::named_capture_leg_spec(build, device), Ok) {
            Ok(spec) => spec,
            Err(super::capture::CaptureLegSpecError::Unavailable(cause)) => {
                return Ok(ProbedCaptureLeg::Unavailable(cause));
            }
            Err(super::capture::CaptureLegSpecError::Engine(error)) => return Err(error),
        };
        drop(prepare);
        let (timeout, owner) = match probe {
            CaptureProbe::Start(owner) => (START_PROBE_TIMEOUT, owner),
            CaptureProbe::Rebind(_, timeout) => (timeout, Some(self.kept_capture.as_ref())),
        };
        if let Some(owner) = owner {
            owner.admit()?;
        }
        if self.inner.lock().operator_stop_matched() {
            return Err(EngineError::StartCancelled);
        }
        let probing = rejoin
            .map(|job| job.next::<op::Probe>("rejoin-probe"))
            .transpose()?;
        if let Some(cause) = self.refuse_open(device, rejoin.is_some())? {
            return Ok(ProbedCaptureLeg::Unavailable(cause));
        }
        let readiness = probe_capture_leg_spec(&spec, timeout, owner)?;
        drop(probing);
        match readiness {
            LegReadiness::Unavailable(cause) => Ok(ProbedCaptureLeg::Unavailable(cause)),
            LegReadiness::Playable => {
                if let Some(owner) = owner {
                    owner.admit()?;
                }
                if self.inner.lock().operator_stop_matched() {
                    return Err(EngineError::StartCancelled);
                }
                let _attach = rejoin
                    .map(|job| job.next::<op::Attach>("rejoin-attach"))
                    .transpose()?;
                realize_capture_leg_into(pipeline, target, &spec, index)
                    .map(ProbedCaptureLeg::Playable)
            }
        }
    }

    /// Probe and splice the discoverable capture legs, applying the degrade policy
    /// (Todo 35): playable legs are pushed onto `legs`; the signal-less ids are
    /// returned as the degraded set. A build failure of the explicitly-selected
    /// device stays fatal; when NO capture leg can play the typed
    /// `capture-source-unavailable` error is returned (only-source-missing).
    #[allow(
        clippy::too_many_arguments,
        reason = "origin extends the existing capture-splice seam without reshaping prior recovery paths"
    )]
    pub(super) fn splice_capture_legs(
        &self,
        origin: StartOrigin,
        pipeline: &gst::Pipeline,
        switch: &gst::Element,
        build: &CaptureLegBuild,
        devices: &[DiscoveredDevice],
        legs: &mut Vec<Leg>,
        capture_targets: &mut BTreeMap<String, CaptureLegTarget>,
        owner: Option<&CaptureRelease>,
    ) -> Result<Vec<CaptureCauseEntry>, EngineError> {
        let mut outcomes: Vec<CaptureLegOutcome> = Vec::new();
        let target = CaptureLegTarget::Switch(switch.clone());
        for device in devices {
            capture_targets.insert(device.id.clone(), target.clone());
            let (overrides, source_mode) = build.per_device(device);
            let device_build = CaptureLegBuild {
                overrides: &overrides,
                ..*build
            };
            let probed = self.realize_capture_leg_probed(
                pipeline,
                &target,
                &device_build,
                device,
                legs.len(),
                CaptureProbe::Start(owner),
            );
            if let Some(owner) = owner {
                if owner
                    .build_deadline()
                    .is_some_and(|end| Instant::now() >= end)
                {
                    return Err(super::change_policy::build_timeout());
                }
                if !owner.can_open() {
                    return Err(EngineError::Internal(
                        "guarded video probe release unconfirmed".into(),
                    ));
                }
            }
            match probed {
                Ok(ProbedCaptureLeg::Playable(realized)) => {
                    legs.push(Leg {
                        id: device.id.clone(),
                        sink_pad: realized.sink_pad,
                        elements: realized.elements,
                        is_capture: true,
                        held_device: held_for(&device_build, device),
                        source_mode,
                    });
                    outcomes.push(CaptureLegOutcome::playable(device.id.clone()));
                }
                Ok(ProbedCaptureLeg::Unavailable(cause)) => outcomes.push(match cause {
                    CaptureCause::NoSignal => CaptureLegOutcome::signal_less(device.id.clone()),
                    CaptureCause::NegotiationFailed
                    | CaptureCause::DeviceBusy
                    | CaptureCause::NoSiliconConverter
                    | CaptureCause::CompositionUnsupported
                    | CaptureCause::SecondaryUnavailable
                    | CaptureCause::DecoderUnavailable
                    | CaptureCause::UnsupportedFormat
                    | CaptureCause::InterlacedUnsupported
                    | CaptureCause::SourceChanged
                    | CaptureCause::SoftwarePixelPathRejected => {
                        CaptureLegOutcome::unavailable(device.id.clone(), cause)
                    }
                }),
                Err(e) if build.selected == Some(device.id.as_str()) => return Err(e),
                Err(e) => cerastream_core::jlog!(
                    Error,
                    "capture device '{}' unavailable, skipping: {e}",
                    device.id
                ),
            }
        }
        if outcomes.is_empty() && origin == StartOrigin::Operator {
            return Err(EngineError::CaptureUnavailable {
                message: "capture-source-unavailable: no capture input reached PLAYING".to_string(),
                capture_causes: Vec::new(),
            });
        }
        match plan_capture_start_with_origin(origin, &outcomes) {
            CaptureStartPlan::Fatal { unavailable } => Err(EngineError::CaptureUnavailable {
                message: format!(
                    "capture-source-unavailable: no capture input reached PLAYING ({})",
                    unavailable
                        .iter()
                        .map(|entry| entry.device.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                capture_causes: unavailable,
            }),
            CaptureStartPlan::StandbyStart { unavailable } => Ok(unavailable),
            CaptureStartPlan::Degraded { degraded } => Ok(degraded),
            CaptureStartPlan::Proceed => Ok(Vec::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_leg_realizer(&self, realizer: std::sync::Arc<super::LegRealizer>) {
        *self.test_leg_realizer.lock() = Some(realizer);
    }

    /// Reconcile the live session's capture legs against the hotplug registry:
    /// tear down a leg whose device vanished (degrade + fail over to the remaining
    /// legs / pattern fill) and re-splice a degraded device that returned and
    /// probes playable, paced by the per-device recovery lane. Idle/passthrough/
    /// test-pattern sessions (no rebind context) are a no-op. Driven from `run.rs`.
    ///
    /// The lock is held for the DECISIONS only. Each rejoin's probe waits up to its
    /// job's `probe_timeout` on real GStreamer negotiation, and the facade is
    /// built on short `inner` critical sections — `list-devices`, the watchdog
    /// health read and every IPC control take the same mutex — so probing under it
    /// let one returning device stall all of them, serially, once per rejoin. The
    /// probe and realize now run OUTSIDE it against a snapshot, and the result is
    /// committed only if the session that asked is still the live one.
    pub fn capture_rebind_tick(&self) {
        // A close a camera refused earlier is tried again before this pass plans.
        self.kept_capture.retry_unconfirmed();
        let registry: Vec<DiscoveredDevice> = capture_video_devices(&self.device_registry_guard());

        let source_events = self.poll_source_changes();
        let mut edits = CameraEdits::default();
        let (mut notices, work) = self.plan_rebind_tick(registry, source_events, &mut edits);
        edits.run(Some(&self.kept_capture), Some((&self.inner, CutIn::Camera)));
        for job in work {
            // Custody of the job on its exact graph: refused once a matched Stop
            // cuts into camera work, and that graph's teardown waits for it.
            let (_release_owner, custody) = {
                let inner = self.inner.lock();
                let Some(session) = inner
                    .session
                    .as_ref()
                    .filter(|session| session.session_id == job.session_id)
                else {
                    continue;
                };
                let Ok(custody) =
                    self.admit_native(&inner, &job.pipeline, &session.native, CutIn::Camera, None)
                else {
                    continue;
                };
                (self.kept_capture.hold_job(), custody)
            };
            let outcome = self.realize_rebind_job(&job, &custody);
            notices.extend(self.commit_rebind_job(&job, outcome));
        }
        for notice in notices {
            self.publish(notice);
        }
    }

    /// The locked half of the tick: teardowns, the rejoin plan, and a SNAPSHOT of
    /// everything each rejoin's probe will need. Returns with the lock released.
    fn plan_rebind_tick(
        &self,
        registry: Vec<DiscoveredDevice>,
        source_events: Option<source_change::SourceEvents>,
        edits: &mut CameraEdits,
    ) -> (Vec<Event>, Vec<RebindJob>) {
        let mut notices: Vec<Event> = Vec::new();
        let mut work: Vec<RebindJob> = Vec::new();
        {
            let mut inner = self.inner.lock();
            // A matched Stop leaves this session's cameras to its retirement.
            if inner.change_in_flight || inner.operator_stop_matched() {
                return (notices, work);
            }
            let Some(session) = inner.session.as_mut() else {
                return (notices, work);
            };
            if session.rebind.is_none() {
                return (notices, work);
            }
            let now = session
                .rebind
                .as_ref()
                .map(CaptureRebindCtx::now)
                .unwrap_or_else(Instant::now);
            if let Some(events) = source_events {
                notices.extend(events.apply_to(session, edits));
            }

            if let Some(ctx) = session.rebind.as_mut() {
                ctx.observe_present(&registry, now);
            }

            // A libuvc-driven leg detaches the kernel driver, so its device is
            // absent from the v4l2 registry for as long as the leg holds it.
            // Counting it present is what stops this tick reading the engine's
            // OWN open as an unplug and tearing the leg down (see `held_devices`).
            let present = merge_held(registry, &session.held_devices());
            let present_ids: Vec<String> = present.iter().map(|d| d.id.clone()).collect();

            let live_capture: Vec<String> = session
                .legs
                .iter()
                .filter(|l| l.is_capture)
                .map(|l| l.id.clone())
                .collect();
            let actions = reconcile_capture_legs(&live_capture, &present_ids);

            // Todo 7: route every vanish through the SAME `plan_capture_loss`
            // bus-error and HDMI source-change already use, so all three
            // triggers agree on when the last real camera enters standby versus
            // an ordinary degrade. `live` is recomputed each iteration — an
            // earlier id's teardown in this same loop changes what "live" means
            // for the next one.
            let shape = session_shape(session);
            for id in &actions.teardown {
                let live = session.live_capture_ids();
                let disposition = plan_capture_loss(
                    LossTrigger::Vanished,
                    Some(id),
                    &shape,
                    &live,
                    &session.degraded_inputs,
                );
                if disposition == LossDisposition::EnterStandby {
                    notices.push(session.plan_standby(id, None, edits));
                } else if disposition == LossDisposition::CompositionPrimaryLost {
                    if let Some(event) =
                        session.fault_composition("device vanished mid-stream", edits)
                    {
                        notices.push(event);
                    }
                } else {
                    session.plan_degrade(id, edits);
                    notices.push(capture_degraded_notice(
                        id,
                        "device vanished mid-stream",
                        None,
                    ));
                }
            }
            if session.mode != super::SessionMode::Composition
                && session.active != STANDBY_LEG_ID
                && actions.teardown.iter().any(|id| id == &session.active)
            {
                session.plan_failover(edits);
            }

            let present_identity: Vec<(String, Option<String>)> = present
                .iter()
                .map(|d| (d.id.clone(), stable_identity(d)))
                .collect();
            for device in &present {
                if session.maybe_promote_operator_active(device, now, edits) {
                    notices.push(capture_promoted_notice(&device.id));
                    break;
                }
            }
            let rejoins = dedupe_rejoins(plan_rejoins(
                &session.degraded_inputs,
                &present_identity,
                |id| session.remembered_identity(id),
                |id| {
                    session
                        .rebind
                        .as_ref()
                        .is_none_or(|ctx| ctx.lanes.get(id).is_none_or(|lane| lane.probe_due(now)))
                },
            ));
            for rj in &rejoins {
                let Some(device) = present.iter().find(|d| d.id == rj.present_id) else {
                    continue;
                };
                if session.legs.iter().any(|leg| leg.id == device.id) {
                    continue;
                }
                let route_id = rj
                    .cleared_degraded_id
                    .as_deref()
                    .unwrap_or(rj.present_id.as_str());
                let Some(build) = session
                    .rebind
                    .as_ref()
                    .and_then(|context| context.snapshot_build(route_id))
                else {
                    continue;
                };
                let original = build.leg_build();
                let source_build = if original.selected != Some(route_id) {
                    original
                } else if session.is_another_camera(device) {
                    // The chosen camera's mode and format say nothing about this
                    // one: like every camera that was not chosen, it uses its own.
                    CaptureLegBuild {
                        selected: None,
                        intent: CaptureIntent::Auto,
                        ..original
                    }
                } else {
                    CaptureLegBuild {
                        selected: Some(device.id.as_str()),
                        ..original
                    }
                };
                let (overrides, source_mode) = source_build.per_device(device);
                let adjusted_build = CaptureLegBuild {
                    overrides: &overrides,
                    ..source_build
                };
                let build = OwnedCaptureLegBuild::from_build(&adjusted_build);
                let Some(target) = session.capture_targets.get(route_id).cloned() else {
                    continue;
                };
                let slow_lane = session
                    .rebind
                    .as_ref()
                    .and_then(|ctx| ctx.lanes.get(route_id))
                    .is_some_and(|lane| lane.is_slow());
                work.push(RebindJob {
                    session_id: session.session_id.clone(),
                    device: device.clone(),
                    pipeline: session.pipeline.clone(),
                    target,
                    build,
                    source_mode,
                    route_id: route_id.to_string(),
                    index: session.legs.len() + work.len(),
                    probe_timeout: if slow_lane {
                        START_PROBE_TIMEOUT
                    } else {
                        REBIND_PROBE_TIMEOUT
                    },
                });
            }
        }
        (notices, work)
    }
}

impl Session {
    /// Whether `device` is known to be a different camera than the one the
    /// operator chose. An identity neither side can name proves nothing.
    fn is_another_camera(&self, device: &DiscoveredDevice) -> bool {
        let chosen = self
            .rebind
            .as_ref()
            .and_then(|ctx| ctx.chosen_identity.as_ref());
        chosen.is_some() && stable_identity(device).is_some_and(|id| Some(&id) != chosen)
    }

    /// Prefer a ranked capture input; fall over to the passive standby leg when
    /// none remains (Todo 7 closes the gap todo 6 deliberately left open — before
    /// standby existed this second tier was `legs.first()`, i.e. synthetic `a`).
    fn plan_failover(&mut self, edits: &mut CameraEdits) {
        let Some(first) = self.select_failover_leg().or_else(|| {
            self.legs
                .iter()
                .any(|leg| leg.id == STANDBY_LEG_ID)
                .then(|| STANDBY_LEG_ID.to_string())
        }) else {
            return;
        };
        self.set_active_leg(&first, edits);
    }

    #[cfg(test)]
    pub(super) fn repoint_active_to_first_leg(&mut self) {
        let mut edits = CameraEdits::default();
        self.plan_failover(&mut edits);
        edits.run(None, None);
    }

    /// The single active-pad actuator both the degrade fail-over and the
    /// operator-source re-promotion route through.
    fn set_active_leg(&mut self, id: &str, edits: &mut CameraEdits) -> bool {
        let pad = self.leg_pad(id).cloned();
        let (Some(switch), Some(pad)) = (&self.switch, pad) else {
            return false;
        };
        let mut next_switch = self.switch_engine.clone();
        if let Err(error) = next_switch.switch_to(id) {
            cerastream_core::jlog!(Error, "capture automatic switch refused '{id}': {error}");
            return false;
        }
        if !edits.select(self, switch, pad) {
            return false;
        }
        self.switch_engine = next_switch;
        self.active = id.to_string();
        self.automatic_failover = Some(super::rate_adapt::AutomaticFailover {
            input_id: id.to_string(),
            since: Instant::now(),
        });
        true
    }

    /// Record an operator `switch-input` as the new intended active source (a
    /// non-capture target clears it), so a later return of the previous device does
    /// NOT clobber the operator's choice.
    pub(crate) fn note_operator_switch(&mut self, input_id: &str) {
        if let Some(ctx) = self.rebind.as_mut() {
            ctx.operator_active = ctx.identities.get(input_id).map(|stable_id| ActiveIntent {
                id: input_id.to_string(),
                stable_id: stable_id.clone(),
            });
        }
    }

    /// Re-promote a rejoined `device` to active when it is the operator's intended
    /// source (matched by stable identity); no-op if already active or switched away.
    fn maybe_promote_operator_active(
        &mut self,
        device: &DiscoveredDevice,
        now: Instant,
        edits: &mut CameraEdits,
    ) -> bool {
        let Some(intent) = self.rebind.as_ref().and_then(|c| c.operator_active.clone()) else {
            return false;
        };
        let sid = stable_identity(device);
        if self.active == device.id || !intent.matches(&device.id, sid.as_deref()) {
            return false;
        }
        // The intended camera is on the air, and nothing takes the picture from
        // it. Away from its own node it still gives way to a second one of the
        // same model there: the two share an identity, only the node tells them
        // apart.
        let on_air = self
            .rebind
            .as_ref()
            .and_then(|ctx| ctx.identities.get(&self.active));
        let twin = intent.stable_id.is_none() || sid == intent.stable_id;
        if on_air == Some(&intent.stable_id) && (self.active == intent.id || !twin) {
            return false;
        }
        if !self
            .rebind
            .as_ref()
            .and_then(|ctx| ctx.committed_at.get(&device.id))
            .is_some_and(|committed| repromote_due(*committed, now))
        {
            return false;
        }
        if !self.set_active_leg(&device.id, edits) {
            return false;
        }
        if let Some(ctx) = self.rebind.as_mut() {
            ctx.operator_active = Some(ActiveIntent {
                id: device.id.clone(),
                // A different camera on its node only stands in for it.
                stable_id: intent.stable_id.or(sid),
            });
        }
        true
    }

    /// A degraded leg id's remembered reboot-stable identity (for renumber matching).
    fn remembered_identity(&self, id: &str) -> Option<String> {
        self.rebind
            .as_ref()
            .and_then(|c| c.identities.get(id).cloned())
            .flatten()
    }
}

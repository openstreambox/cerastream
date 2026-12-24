//! Transactional live config change (Todo 9) — `change-config`.
//!
//! There is no live-mutation path for capture geometry: resolution, framerate,
//! codec, pipeline profile and input device are all baked into the graph at build
//! time. Changing any of them therefore means REPLACING the session, and a naive
//! stop-then-start leaves the operator with a dead stream whenever the new
//! settings turn out to be unrealizable on the actual hardware.
//!
//! This module makes that replacement a TRANSACTION with exactly three possible
//! endings, each published as a typed `config-change` event:
//!
//! ```text
//!            ┌──────────┐
//!            │ applying │  (published once, after the lifecycle mutex is held)
//!            └────┬─────┘
//!    teardown → build → connect → PLAYING → outcome gate
//!                 │                              │
//!          gate satisfied                   gate failed
//!                 │                              │
//!            ┌────▼────┐                 known-good?  ── no ──┐
//!            │ applied │                      │ yes           │
//!            └─────────┘            teardown → restart → gate │
//!                                        │            │       │
//!                                    satisfied      failed    │
//!                                        │            │       │
//!                                  ┌─────▼────┐  ┌────▼───────▼────┐
//!                                  │ reverted │  │ rollback_failed │
//!                                  └──────────┘  └─────────────────┘
//!                                                   engine → Idle
//! ```
//!
//! Four properties are load-bearing, and each has a named test:
//!
//! 1. **The outcome gate is not "PLAYING".** A GStreamer pipeline reaches PLAYING
//!    long before anyone knows whether the capture device honours the requested
//!    mode; a camera asked for a format it cannot produce sits in PLAYING emitting
//!    nothing. `applied`/`reverted` are published only after the session PRODUCES
//!    frames — see [`super::change_policy::GateSample`].
//! 2. **No blind rollback.** The rollback target is a config that satisfied that
//!    same gate this process lifetime. With no such config, a failure goes STRAIGHT
//!    to `rollback_failed` — restarting against never-proven params would just be a
//!    second guess dressed up as a recovery.
//! 3. **Exactly ONE rollback attempt.** If the restore also fails, the engine goes
//!    Idle and says so. A retry loop would hold the capture device hostage for an
//!    unbounded time and destroy the worst-case bound.
//! 4. **Every phase is bounded**, so the whole transaction has a worst-case bound
//!    the CeraUI-side orchestrator sizes its own timeout from — see
//!    [`super::change_policy::ChangeDeadlines`].

use std::sync::Arc;

use parking_lot::Mutex;
use tokio::time::Instant;

use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::{
    ChangeConfigParams, ChangeConfigResult, ConfigChangePhase, StartParams, StreamState,
    REASON_TEARDOWN_TIMEOUT,
};

use cerastream_core::sources::mode_barrier::{
    REASON_MODE_BARRIER_IDENTITY, REASON_MODE_BARRIER_TIMEOUT,
};
use cerastream_core::sources::{
    BarrierOutcome, DeviceKind, DiscoveredDevice, InputKind, UsbIdentity,
};

/// Whether a live capture-MODE switch needs the release → re-enumeration-barrier
/// transaction, and the bounded barrier that proves the node came back.
pub(crate) mod mode_switch;
/// The settings' input when the chosen camera came back on another node.
mod moved_camera;
/// The Apply's terminal exits: the rollback that ends Idle, and a Stop's cut-in.
mod terminal;
#[cfg(test)]
pub(in crate::engine) use terminal::{change_panic, CHANGE_PANIC, CLAIM_HELD};

use super::audio_mix::rebind::copy_bindings;
use super::capture::{
    network_leg, requested_capture_mode, resolve_input_kind_in_mode, CaptureIntent,
};
use super::capture_resilience::StartOrigin;
use super::change_policy::{
    merge_delta, ChangeDeadlines, REASON_GATE_TIMEOUT, REASON_NO_KNOWN_GOOD,
    REASON_SESSION_VANISHED,
};
use super::devices::CaptureFamily;
use super::lifecycle::Launch;
use super::session::resolve_session_encode;
use super::stop_ledger::verdict::Terminal;
use super::teardown::TeardownTimeout;
use super::{Engine, Inner, Session};
use mode_switch::{await_mode_switch_node, plan_mode_switch, usb_identity_of, ModeSwitchPlan};

#[cfg(test)]
#[path = "config_change/executor_tests.rs"]
mod executor_tests;

/// Native I/O replacements only; the real transaction and acceptance writers run.
#[cfg(test)]
type ChangeStart = dyn Fn(&Engine, &StartParams) -> Result<(), String> + Send + Sync;

#[cfg(test)]
pub(super) struct TestChangeIo {
    barrier: Option<UsbIdentity>,
    outcome: BarrierOutcome,
    start: Box<ChangeStart>,
    /// Retire the running session for real.
    retire: bool,
}

#[cfg(test)]
impl TestChangeIo {
    /// The real transaction and retirement, over `start` in place of the new graph.
    pub(super) fn starting(start: Box<ChangeStart>) -> Self {
        Self {
            barrier: None,
            outcome: BarrierOutcome::Timeout,
            start,
            retire: true,
        }
    }
}

/// Operator intent and the running projection may differ during a suspension.
struct PreparedChange {
    intended: StartParams,
    projection: StartParams,
    /// The intent both were derived from.
    claimed: Option<super::intent::LiveSnapshot>,
}

/// How often the outcome gate re-samples the session.
const GATE_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// Releases the in-flight claim on EVERY exit path, including a panic — a stuck
/// claim would refuse every future `change-config` for the life of the process.
/// A native job's custody shares it, so it drops with its last holder: what the
/// verdict still owes goes out, then the verdict and the claim go (r18 B2.5).
pub(in crate::engine) struct ChangeClaim {
    inner: Arc<Mutex<Inner>>,
    bus: Arc<std::sync::OnceLock<cerastream_ipc::EventBus>>,
    /// Set in the section that claims: the guard exists before the claim, so an
    /// unwind anywhere after it drops `inner` first and then releases it here.
    attempt: std::sync::OnceLock<String>,
}

/// The camera a barrier waits for. Every unit of a model can share its `identity`, so
/// the input picked decides between them.
fn released_camera<'a>(
    cameras: &'a mut [DiscoveredDevice],
    identity: &UsbIdentity,
    input_id: Option<&str>,
) -> Option<&'a mut DiscoveredDevice> {
    cameras.iter_mut().find(|camera| {
        input_id.is_none_or(|id| id == camera.id)
            && usb_identity_of(camera).as_ref() == Some(identity)
    })
}

impl Drop for ChangeClaim {
    fn drop(&mut self) {
        let Some(attempt) = self.attempt.get() else {
            return;
        };
        let mut inner = self.inner.lock();
        terminal::release_change(&self.bus, &mut inner, attempt);
        inner.change_in_flight = false;
        inner.rebuild_cameras = Vec::new();
        inner.lost_cameras = Vec::new();
        inner.on_air_camera = None;
        super::authority::publish_authority(&self.bus, &inner);
    }
}

impl Engine {
    /// Awaited straight through: never wrap it in a `timeout`, `select!` or abort.
    pub(crate) async fn change_config_impl(
        &self,
        delta: ChangeConfigParams,
    ) -> Result<ChangeConfigResult, EngineError> {
        if delta.is_empty() {
            return Err(EngineError::ParamsInvalid(
                "change-config requires at least one field to change".to_string(),
            ));
        }
        // Declared first so a permit still held at exit drops after `claim`: the
        // claim's fallback announcement goes out before the lifecycle release
        // kicks the runner (r18 B2.5). A live camera swap releases the permit
        // earlier, once its splice is staged (`camera_swap.rs`), so a Stop can
        // retire the session while the claim is still held. A Stop accepted on
        // this change's stream and path before the install decides `stopped` and
        // announces it in its accepting section; the swap then rolls back its
        // capture leg and returns that verdict without writing the layout back.
        let mut lifecycle;
        let claim = Arc::new(ChangeClaim {
            inner: Arc::clone(&self.inner),
            bus: Arc::clone(&self.bus),
            attempt: std::sync::OnceLock::new(),
        });
        // Claim the transaction BEFORE reaching for the lifecycle mutex. Queueing a
        // second change behind the first would double the worst-case bound the
        // orchestrator sizes on, so a concurrent change is refused, not delayed.
        let (attempt_id, base, claimed, generation, suspension, live_composition) = {
            let mut inner = self.inner.lock();
            if inner.stop_cuts_in(super::authority::CutIn::Apply)
                || delta
                    .stream_id
                    .as_ref()
                    .is_some_and(|id| !inner.is_current_stream(id))
            {
                return Err(EngineError::NotStreaming);
            }
            if inner.change_in_flight {
                return Err(EngineError::AlreadyStreaming);
            }
            if inner.session.is_none() || inner.state != StreamState::Streaming {
                return Err(EngineError::NotStreaming);
            }
            self.follow_moved_camera(&mut inner);
            let Some(running) = inner.current_params.as_ref() else {
                return Err(EngineError::NotStreaming);
            };
            let base = inner.intent.merge_base(running);
            let suspension = inner.intent.suspension;
            let live_composition =
                suspension.is_none() && delta.is_composition_only() && base.composition.is_some();
            let receipt = inner.stop_ledger.change.receipts.admission(&delta)?;
            inner.change_counter += 1;
            let attempt = delta
                .attempt_id
                .clone()
                .map_or_else(|| format!("cc-{}", inner.change_counter), String::from);
            let stream = inner.current_stream().map(|(stream, _)| stream);
            // The verdict: bound to the stream current now, cut on its own path.
            let path = if live_composition {
                super::authority::CutIn::Layout
            } else {
                super::authority::CutIn::Apply
            };
            if !inner
                .stop_ledger
                .change
                .admit(&attempt, stream.clone(), path, receipt)
            {
                return Err(EngineError::AlreadyStreaming);
            }
            let _ = claim.attempt.set(attempt.clone());
            inner.claim_in_flight();
            #[cfg(test)]
            terminal::change_panic(self, "claimed");
            if let Some(stream) = stream {
                self.preview_leg
                    .capture_geometry()
                    .register(stream, attempt.clone());
            }
            self.publish_authority(&inner);
            let claimed = inner.intent.live_snapshot();
            (
                attempt,
                base,
                claimed,
                inner.counter,
                suspension,
                live_composition,
            )
        };
        #[cfg(test)]
        terminal::reach_claimed(self).await;
        let mut cameras = self.present_devices();
        cameras.retain(|device| device.kind == DeviceKind::Video);
        {
            let mut inner = self.inner.lock();
            inner.lost_cameras = inner
                .session
                .as_ref()
                .map(Session::lost_cameras)
                .unwrap_or_default();
            inner.on_air_camera = inner
                .session
                .as_ref()
                .and_then(Session::camera_on_air)
                .filter(|_| inner.absent_network_camera(&base).is_none());
            inner.rebuild_cameras = cameras;
        }

        let merged = merge_delta(&base, &delta);
        if !live_composition {
            let inner = self.inner.lock();
            let missing = inner
                .missing_composition_primary(&merged)
                .or_else(|| inner.absent_network_camera(&merged));
            if let Some(camera) = missing {
                return Err(EngineError::DeviceNotFound(camera.to_string()));
            }
        }
        let projection = super::intent::project(
            &merged,
            suspension,
            self.source_default_resolution(&merged)?,
        );
        // Prevention first (the rollback is only the backstop): an unrealizable
        // request is refused with the stream STILL RUNNING and no `config-change`
        // event published at all, so a typo never costs a restart.
        resolve_session_encode(self.platform, &projection)?;
        let primary_input_id = if live_composition {
            self.inner
                .lock()
                .session
                .as_ref()
                .and_then(|session| session.composition.as_ref())
                .map(|composition| composition.primary_input_id.clone())
        } else {
            projection.input_id.clone()
        };
        if live_composition {
            if let Some(config) = projection.composition.as_ref() {
                super::composition::validate_request_with(
                    self.plan,
                    primary_input_id.as_deref(),
                    config,
                    &self.build_cameras(),
                    true, // the existing live compositor already passed READY
                )?;
            }
        } else {
            let _trial = self.lifecycle.trial();
            self.resolve_composition(
                primary_input_id.as_deref(),
                projection.composition.as_ref(),
                |_| self.admit_change_trial(&attempt_id),
            )?;
        }

        let deadlines = *self.change_deadlines.lock();
        lifecycle = Some(self.lifecycle.lock().await);
        self.lifecycle_jobs.check_open()?;
        // A `stop` may have won the lifecycle race while we waited for it: its
        // verdict refuses `applying`, which otherwise goes out in this section.
        {
            let mut inner = self.inner.lock();
            if inner.session.is_none()
                || inner.state != StreamState::Streaming
                || inner.counter != generation
                || !inner.stop_ledger.change.mark_applying(&attempt_id)
            {
                return Err(EngineError::NotStreaming);
            }
            self.publish(Event::config_change(
                &attempt_id,
                ConfigChangePhase::Applying,
                None,
            ));
        }
        let live = delta.composition.filter(|_| live_composition).flatten();
        let work = async {
            if let Some(composition) = live {
                let live = || {
                    self.live_change(
                        &attempt_id,
                        projection,
                        merged,
                        composition,
                        Some((&claim, &mut lifecycle)),
                    )
                };
                return if tokio::runtime::Handle::current().runtime_flavor()
                    == tokio::runtime::RuntimeFlavor::MultiThread
                {
                    tokio::task::block_in_place(live)
                } else {
                    live()
                };
            }
            self.apply_change(
                &attempt_id,
                PreparedChange {
                    intended: merged,
                    projection,
                    claimed,
                },
                deadlines,
            )
            .await
        };
        match terminal::Unwinding(Box::pin(work)).await {
            Ok(result) => Ok(result),
            Err(_) => {
                cerastream_core::jlog!(Error, "change-config {attempt_id}: its work unwound");
                Ok(self.change_unwound(&attempt_id).await)
            }
        }
    }

    /// Test entry: an Apply driven without `change-config`'s claim holds its own
    /// verdict for the run.
    #[cfg(test)]
    async fn run_change(
        &self,
        attempt_id: &str,
        change: PreparedChange,
        deadlines: ChangeDeadlines,
    ) -> ChangeConfigResult {
        self.admit_unclaimed(attempt_id, super::authority::CutIn::Apply);
        self.inner.lock().claim_in_flight();
        let result = self.apply_change(attempt_id, change, deadlines).await;
        let mut inner = self.inner.lock();
        inner.stop_ledger.change.release(attempt_id);
        inner.change_in_flight = false;
        result
    }

    async fn apply_change(
        &self,
        attempt_id: &str,
        change: PreparedChange,
        deadlines: ChangeDeadlines,
    ) -> ChangeConfigResult {
        let PreparedChange {
            mut intended,
            mut projection,
            claimed,
        } = change;
        // Resolved BEFORE the teardown, while the outgoing session's device is
        // still identifiable: after the teardown the leg is gone and with it the
        // only record of which physical unit was being held.
        let mut barrier = self.pending_mode_barrier(&projection);
        if let Some(stopped) = self.change_stopped(attempt_id) {
            return stopped;
        }
        if self.teardown_for_change(deadlines).await.is_err() {
            return self
                .terminal_idle(attempt_id, REASON_TEARDOWN_TIMEOUT, None)
                .await;
        }
        if let Some(stopped) = self.change_stopped(attempt_id) {
            return stopped;
        }
        // The old session is retired, so this is all that was changed on it live.
        let retired = {
            let inner = self.inner.lock();
            let planned = projection.input_id.clone();
            for params in [&mut intended, &mut projection] {
                inner.intent.carry_live(claimed.as_ref(), params);
            }
            barrier = barrier.filter(|_| projection.input_id == planned);
            inner.intent.live_snapshot()
        };
        // The libuvc hold is released only now that the teardown is complete. The
        // node returns asynchronously and possibly renumbered, so the incoming
        // v4l2 leg must not open ANYTHING until the device is proven back.
        if let Some(identity) = barrier {
            let outcome = self
                .await_change_barrier(attempt_id, &identity, projection.input_id.as_deref())
                .await;
            if let Some(stopped) = self.change_stopped(attempt_id) {
                return stopped;
            }
            match outcome {
                BarrierOutcome::Resolved { node } => {
                    let input_id =
                        self.follow_camera(&identity, projection.input_id.as_deref(), node);
                    if intended.input_id.is_some() && intended.input_id == projection.input_id {
                        intended.input_id = Some(input_id.clone());
                    }
                    projection.input_id = Some(input_id);
                }
                BarrierOutcome::Timeout => {
                    return self
                        .rollback(attempt_id, REASON_MODE_BARRIER_TIMEOUT, deadlines)
                        .await;
                }
                BarrierOutcome::IdentityChanged => {
                    return self
                        .rollback(attempt_id, REASON_MODE_BARRIER_IDENTITY, deadlines)
                        .await;
                }
            }
        }
        let binding = self.inner.lock().intent.bound_audio.clone();
        match self
            .start_and_gate(
                attempt_id,
                &projection,
                StartOrigin::Operator,
                binding.clone(),
                deadlines,
            )
            .await
        {
            Ok(()) => {
                let input_identity = self.capture_input_identity(&projection);
                let geometry = super::session::resolve_overrides(&projection);
                let applied = Terminal {
                    phase: ConfigChangePhase::Applied,
                    reason: None,
                };
                {
                    let mut inner = self.inner.lock();
                    // The irrevocable point: only infallible swaps follow it.
                    if let Err(decided) = inner
                        .stop_ledger
                        .change
                        .reserve_install(attempt_id, applied.clone())
                    {
                        return self.finish_change(&mut inner, attempt_id, decided);
                    }
                    // What the operator changed on the candidate while it was proving itself.
                    inner.intent.carry_live(retired.as_ref(), &mut intended);
                    super::intent::copy_live_controls(&intended, &mut projection);
                    self.known_good
                        .lock()
                        .confirm(super::change_policy::KnownGoodTarget {
                            params: projection.clone(),
                            input_identity,
                            bound_audio: binding,
                        });
                    if let Ok(geometry) = geometry {
                        self.preview_leg.capture_geometry().apply(&geometry);
                    }
                    let policy = intended.failover_rate_policy.unwrap_or_default();
                    inner.failover_rate_policy = policy;
                    if let Some(session) = inner.session.as_mut() {
                        session.failover_rate_policy = policy;
                    }
                    if let Some(running) = inner.current_params.as_mut() {
                        running.failover_rate_policy = intended.failover_rate_policy;
                    }
                    inner.intent.set_intended(intended, &projection);
                    inner.settle_claimed();
                    self.announce_owed_locked(&mut inner);
                }
                let preview = self.preview_leg.capture_geometry();
                if let Err(error) = tokio::task::spawn_blocking(move || preview.persist()).await {
                    cerastream_core::jlog!(Error, "preview persistence worker: {error}");
                }
                self.finish_change(&mut self.inner.lock(), attempt_id, applied)
            }
            Err(reason) => self.rollback(attempt_id, &reason, deadlines).await,
        }
    }

    /// The single rollback attempt. Never a loop: if the restore also fails the
    /// engine goes Idle and reports it, because a stopped stream the operator can
    /// see is better than an unbounded fight for the capture device. A camera or
    /// microphone that is out does not fail it: the stream was on air, so the old
    /// graph waits for it on air, as after any other loss (`StartOrigin::Internal`).
    async fn rollback(
        &self,
        attempt_id: &str,
        cause: &str,
        deadlines: ChangeDeadlines,
    ) -> ChangeConfigResult {
        if let Some(stopped) = self.change_stopped(attempt_id) {
            return stopped;
        }
        // The refused graph can hold, through libuvc, the node the old one opens.
        let proven = self.known_good.lock().confirmed_target();
        let barrier = proven.and_then(|good| {
            let identity = self.pending_mode_barrier(&good.params)?;
            Some((identity, good.params.input_id))
        });
        let Ok(teardown_end) = self.teardown_for_change(deadlines).await else {
            return self
                .terminal_idle(attempt_id, REASON_TEARDOWN_TIMEOUT, None)
                .await;
        };
        if let Some(stopped) = self.change_stopped(attempt_id) {
            return stopped;
        }
        if let Some((identity, input_id)) = barrier {
            let outcome = self
                .await_change_barrier(attempt_id, &identity, input_id.as_deref())
                .await;
            if let Some(stopped) = self.change_stopped(attempt_id) {
                return stopped;
            }
            // Without the node the old graph's own open fails, and says why.
            if let BarrierOutcome::Resolved { node } = outcome {
                self.follow_camera(&identity, input_id.as_deref(), node);
            }
        }
        let confirmed = self.known_good.lock().confirmed_target();
        let Some(mut good) = confirmed else {
            return self
                .terminal_idle(
                    attempt_id,
                    &format!("{cause}; {REASON_NO_KNOWN_GOOD}"),
                    Some(teardown_end),
                )
                .await;
        };
        let (retired, same_binding) = {
            let inner = self.inner.lock();
            let current = &inner.intent.bound_audio;
            let same = match (current, &good.bound_audio) {
                (Some(current), Some(previous)) => Arc::ptr_eq(current, previous),
                (None, None) => true,
                _ => false,
            };
            if current.is_some() && good.bound_audio.is_none() {
                // An implicit rollback may restore quiet/embedded audio, not authorize
                // an ordinary local open in a stream that required proof.
                good.bound_audio = Some(Arc::new(super::mic_routes::BoundAudio::no_local()));
            }
            if let Some(intended) = inner.intent.intended.as_ref() {
                // The failed candidate never installed its intent. Restore the
                // proven graph with the tuning that really took effect live.
                super::intent::copy_live_controls(intended, &mut good.params);
            }
            (inner.intent.intended.clone(), same)
        };
        match self
            .start_and_gate(
                attempt_id,
                &good.params,
                StartOrigin::Internal,
                good.bound_audio.clone(),
                deadlines,
            )
            .await
        {
            Ok(()) => {
                let reverted = Terminal {
                    phase: ConfigChangePhase::Reverted,
                    reason: Some(cause.to_string()),
                };
                {
                    let mut inner = self.inner.lock();
                    // The irrevocable point: only infallible swaps follow it.
                    if let Err(decided) = inner
                        .stop_ledger
                        .change
                        .reserve_install(attempt_id, reverted.clone())
                    {
                        return self.finish_change(&mut inner, attempt_id, decided);
                    }
                    if let Some(intended) = inner.intent.intended.as_ref() {
                        super::intent::copy_live_controls(intended, &mut good.params);
                    }
                    if let Some(running) = inner.current_params.as_mut() {
                        running.failover_rate_policy = good.params.failover_rate_policy;
                    }
                    self.known_good.lock().confirm(good.clone());
                    let inner = &mut *inner;
                    inner.intent.bound_audio.clone_from(&good.bound_audio);
                    if let Some(intended) = inner.intent.intended.as_mut() {
                        // Unless the operator switched it while the restore proved itself.
                        let as_retired = retired.is_some_and(|r| r.input_id == intended.input_id);
                        if intended.input_id.is_some() && as_retired {
                            intended.input_id = good.params.input_id.clone();
                        }
                        // The picture put back goes with the sound the restored session
                        // runs, not with what was bound for the other picture.
                        if let Some(running) = inner.current_params.as_ref() {
                            if same_binding {
                                copy_bindings(running, intended);
                            } else {
                                intended.audio.clone_from(&running.audio);
                            }
                        }
                    }
                    inner.intent.projection_diverged = inner
                        .intent
                        .intended
                        .as_ref()
                        .is_some_and(|intended| intended != &good.params);
                    inner.settle_claimed();
                    self.finish_change(inner, attempt_id, reverted)
                }
            }
            Err(rollback_cause) => {
                if let Some(stopped) = self.change_stopped(attempt_id) {
                    return stopped;
                }
                let Ok(teardown_end) = self.teardown_for_change(deadlines).await else {
                    return self
                        .terminal_idle(attempt_id, REASON_TEARDOWN_TIMEOUT, None)
                        .await;
                };
                self.terminal_idle(
                    attempt_id,
                    &format!("{cause}; rollback: {rollback_cause}"),
                    Some(teardown_end),
                )
                .await
            }
        }
    }

    /// The Apply's READY trial (r18 B5 site 1): admitted only while its verdict
    /// is open, and registered with the live graph's teardown until the probe
    /// is back at NULL.
    pub(in crate::engine) fn admit_change_trial(
        &self,
        attempt: &str,
    ) -> Result<super::audio_mix::Opening, EngineError> {
        #[cfg(test)]
        super::composition::reach_ready_trial(self);
        let inner = self.inner.lock();
        if !inner.stop_ledger.change.is_open(attempt) {
            return Err(EngineError::NotStreaming);
        }
        inner
            .session
            .as_ref()
            .and_then(|session| session.native.steps().open())
            .ok_or(EngineError::NotStreaming)
    }

    /// The re-enumeration barrier this change needs, resolved against the LIVE
    /// session, or `None` when the ordinary teardown → rebuild path is safe.
    ///
    /// Returns the held destination's stable USB identity, including when its
    /// node has vanished from the registry. Wire omission/null is not ownership.
    fn pending_mode_barrier(&self, merged: &StartParams) -> Option<UsbIdentity> {
        #[cfg(test)]
        if let Some(io) = self.test_change_io.lock().as_ref() {
            let v4l2 = merged.pipeline == "usb_mjpeg";
            return io.barrier.clone().filter(|_| v4l2);
        }
        let resolved = resolve_session_encode(self.platform, merged).ok()?;
        if matches!(resolved.intent, CaptureIntent::TestPattern)
            || network_leg(resolved.intent).is_some()
        {
            return None;
        }
        let mut devices = self.present_devices();
        devices.retain(|device| device.kind == DeviceKind::Video);
        devices.sort_by(|left, right| left.id.cmp(&right.id));
        let selected = merged
            .input_id
            .as_deref()
            .or_else(|| devices.first().map(|d| d.id.as_str()))?;
        let device = devices.iter().find(|device| device.id == selected)?;
        let held = self.inner.lock().session.as_ref()?.held_devices();
        if !held.iter().any(|held| held.id == selected) {
            return None;
        }
        let kind = resolve_input_kind_in_mode(
            resolved.intent,
            device,
            &resolved.overrides,
            resolved.video,
            requested_capture_mode(merged.input_mode).ok()?,
        )
        .ok()?;
        let to = match kind {
            InputKind::UvcH264 { .. } => CaptureFamily::UvcH264,
            InputKind::UvcH265 { .. } => CaptureFamily::UvcH265,
            InputKind::Mjpeg { .. } => CaptureFamily::Mjpeg,
            InputKind::HdmiV4l2 { .. } | InputKind::Camlink { .. } => CaptureFamily::Raw,
            InputKind::RtmpLocalhost
            | InputKind::SrtIngest { .. }
            | InputKind::TestPattern { .. }
            | InputKind::Audio { .. } => return None,
        };
        // A held-device receipt proves libuvc ownership; both libuvc families
        // have the same release policy, independent of the outgoing wire mode.
        if plan_mode_switch(Some(CaptureFamily::UvcH264), Some(to))
            != ModeSwitchPlan::ReleaseThenBarrier
        {
            return None;
        }
        usb_identity_of(device)
    }

    /// Bind the selected device while its discovery/held record still names it.
    pub(super) fn capture_input_identity(&self, params: &StartParams) -> Option<UsbIdentity> {
        let intent = super::capture::capture_intent_from_pipeline(&params.pipeline).ok()?;
        if matches!(intent, CaptureIntent::TestPattern) || network_leg(intent).is_some() {
            return None;
        }
        let (selected, held) = {
            let inner = self.inner.lock();
            let selected = params
                .input_id
                .clone()
                .or_else(|| inner.session.as_ref().map(|session| session.active.clone()))?;
            let held = inner.session.as_ref().and_then(|session| {
                session
                    .held_devices()
                    .into_iter()
                    .find(|device| device.id == selected)
            });
            (selected, held)
        };
        let device = held.or_else(|| self.device_registry_guard().get(&selected).cloned())?;
        usb_identity_of(&device)
    }

    /// The camera is proven back at `node`, which can be another number than it left:
    /// what is built next, and the rollback target, follow it there.
    fn follow_camera(
        &self,
        identity: &UsbIdentity,
        input_id: Option<&str>,
        node: String,
    ) -> String {
        // Use discovery's node -> id owner; never alias the stale path.
        let fresh = DiscoveredDevice::new(DeviceKind::Video, "", Some(node), None);
        self.known_good
            .lock()
            .relocate_confirmed_input(identity, input_id, &fresh.id);
        let mut inner = self.inner.lock();
        if let Some(camera) = released_camera(&mut inner.rebuild_cameras, identity, input_id) {
            camera.id.clone_from(&fresh.id);
            camera.path = fresh.path;
        }
        fresh.id
    }

    async fn await_change_barrier(
        &self,
        attempt: &str,
        identity: &UsbIdentity,
        input_id: Option<&str>,
    ) -> BarrierOutcome {
        #[cfg(test)]
        if let Some(io) = self.test_change_io.lock().as_ref() {
            return io.outcome.clone();
        }
        let port = released_camera(&mut self.inner.lock().rebuild_cameras, identity, input_id)
            .and_then(|camera| camera.physical_group_id.clone());
        let identity = identity.clone();
        let mut wait =
            tokio::task::spawn_blocking(move || await_mode_switch_node(&identity, port.as_deref()));
        loop {
            tokio::select! {
                outcome = &mut wait => return outcome.unwrap_or(BarrierOutcome::Timeout),
                () = tokio::time::sleep(GATE_POLL) => {
                    if !self.inner.lock().stop_ledger.change.is_open(attempt) {
                        // This task only polls sysfs and holds no capture.
                        return BarrierOutcome::Timeout;
                    }
                }
            }
        }
    }

    /// Release the live session under the teardown deadline. Mirrors `stop`'s
    /// ordered unwind but publishes NO `Stopping`/`Idle` status: mid-transaction the
    /// stream is being REPLACED, not stopped, and a status flash would make every
    /// consumer render a stop that never happened.
    async fn teardown_for_change(
        &self,
        deadlines: ChangeDeadlines,
    ) -> Result<Instant, TeardownTimeout> {
        let deadline = Instant::now() + deadlines.teardown();
        self.known_good.lock().forget_candidate();
        #[cfg(test)]
        if self
            .test_change_io
            .lock()
            .as_ref()
            .is_some_and(|io| !io.retire)
        {
            let mut inner = self.inner.lock();
            inner.current_params = None;
            let step = inner.holding_step();
            self.project(&mut inner, StreamState::Idle, step);
            return Ok(deadline);
        }
        self.retire_session();
        self.teardown_until(deadline).await?;
        Ok(deadline)
    }

    /// Build → connect → PLAYING through the SAME proven start path (device
    /// handoff, audio-meter lease, control threads), then hold the result against
    /// the outcome gate.
    async fn start_and_gate(
        &self,
        attempt: &str,
        params: &StartParams,
        origin: StartOrigin,
        binding: Option<Arc<super::mic_routes::BoundAudio>>,
        deadlines: ChangeDeadlines,
    ) -> Result<(), String> {
        #[cfg(test)]
        {
            let io = self.test_change_io.lock().clone();
            if let Some(io) = io {
                return (io.start)(self, params);
            }
        }
        self.start_locked(params.clone(), origin, Launch::Apply, binding)
            .await
            .map_err(|e| e.to_string())?;
        self.await_gate(attempt, deadlines).await
    }

    /// Wait for the committed session to PROVE itself: PLAYING, frames actually
    /// advancing, and (when a transport is connected) at least one successful
    /// egress send.
    async fn await_gate(&self, attempt: &str, deadlines: ChangeDeadlines) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + deadlines.gate();
        loop {
            let sample = {
                let inner = self.inner.lock();
                if !inner.stop_ledger.change.is_open(attempt) {
                    return Err("stopped".into());
                }
                inner.session.as_ref().map(Session::gate_sample)
            };
            match sample {
                None => return Err(REASON_SESSION_VANISHED.to_string()),
                Some(sample) if sample.satisfied() => return Ok(()),
                Some(_) => {}
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(REASON_GATE_TIMEOUT.to_string());
            }
            tokio::time::sleep_until(deadline.min(now + GATE_POLL)).await;
        }
    }

    /// Run-loop tick: promote a pending candidate once the LIVE session has
    /// satisfied the same outcome gate a config change uses.
    ///
    /// This is what gives a plain `start` a rollback target without making `start`
    /// itself block on the gate — the alternative would add the gate window to every
    /// start latency, for a value only `change-config` ever reads.
    pub fn known_good_tick(&self) {
        // Leave gate samples and candidate promotion on the same lifecycle turn.
        let Some(_lifecycle) = self.lifecycle.try_lock_quiet() else {
            return;
        };
        if !self.known_good.lock().has_candidate() {
            return;
        }
        let satisfied = self
            .inner
            .lock()
            .session
            .as_ref()
            .is_some_and(|session| session.gate_sample().satisfied());
        if satisfied {
            self.known_good.lock().confirm_candidate();
        }
    }

    /// Test seam: hold a verdict for a change driven without `change-config`'s
    /// claim, admitted as the claim section admits one; a Stop that already cut
    /// into the identity decides it `stopped` before anything runs.
    #[cfg(test)]
    pub(in crate::engine) fn admit_unclaimed(&self, attempt: &str, path: super::authority::CutIn) {
        let mut inner = self.inner.lock();
        let stream = inner.current_stream().map(|(stream, _)| stream);
        assert!(
            inner.stop_ledger.change.admit(attempt, stream, path, false),
            "another change holds the verdict"
        );
        if inner.stop_cuts_in(path) {
            inner
                .stop_ledger
                .change
                .decide(attempt, Terminal::stopped());
        }
    }

    /// Test seam: claim a change as `change-config`'s claim section does, with
    /// `applying` out, and return the RPC's handle on its claim.
    #[cfg(test)]
    pub(in crate::engine) fn test_claim_change(
        &self,
        attempt: &str,
        path: super::authority::CutIn,
    ) -> Arc<ChangeClaim> {
        let mut inner = self.inner.lock();
        let stream = inner.current_stream().map(|(stream, _)| stream);
        assert!(inner.stop_ledger.change.admit(attempt, stream, path, false));
        assert!(inner.stop_ledger.change.mark_applying(attempt));
        inner.claim_in_flight();
        Arc::new(ChangeClaim {
            inner: Arc::clone(&self.inner),
            bus: Arc::clone(&self.bus),
            attempt: std::sync::OnceLock::from(attempt.to_string()),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_change_deadlines(&self, deadlines: ChangeDeadlines) {
        *self.change_deadlines.lock() = deadlines;
    }

    #[cfg(test)]
    pub(crate) fn known_good_confirmed(&self) -> Option<StartParams> {
        self.known_good.lock().confirmed()
    }

    #[cfg(test)]
    pub(crate) fn force_known_good(&self, params: StartParams) {
        let input_identity = self.capture_input_identity(&params);
        let mut known_good = self.known_good.lock();
        known_good.propose(params, input_identity);
        known_good.confirm_candidate();
    }
}

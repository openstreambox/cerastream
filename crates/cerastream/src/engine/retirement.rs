//! Program-session retirement ownership, independent of the RPC waiter's lifetime.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{LegControl, PreviewActivation, PreviewSourceFailure};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{Event, StopCause, StopOutcome};
use cerastream_ipc::messages::StreamState;
use cerastream_ipc::start_attempt::StartAttemptId;
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::lifecycle::Step;
use super::mic_routes::CaptureRelease;
use super::runner::Runner;
use super::start_attempt::{AttemptOwner, LegacyStream};
use super::stop_ledger::{Holder, StopRecord};
use super::teardown::TeardownTimeout;
use super::{Engine, Inner, Session, SharedPreviewLeg};
use crate::watchdog::Health;

mod legacy_launch;
mod native;

/// A lifecycle holder making no progress, or a change's pre-lock READY trial
/// running longer than twice the published change bound, is treated as stuck:
/// withholding the ping lets systemd restart the engine instead of leaving every
/// Stop queued behind the lifecycle lock.
const STUCK_HOLD_MS: u64 = 2 * super::CHANGE_CONFIG_WORST_CASE_BOUND_MS;

/// Separate from the RPC reply budget: a slow release can still finish after a
/// pending reply, but a slot must not retain an unpublished Stop indefinitely.
pub(super) const NATIVE_RETIREMENT_LIMIT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReleaseAudio {
    KeepBackend,
    RestoreBackend,
    QuietShutdown,
}

type TaskResult = Result<Option<AudioBackend>, RetirementFailure>;
type TaskCell = Arc<Mutex<Option<TaskResult>>>;

/// Stores one slot task's result, then signals. Dropped unfinished (a panic, or a
/// task cancelled before it ran), it reports the task abandoned and still signals.
struct Completion {
    cell: TaskCell,
    runner: Arc<Runner>,
    finished: bool,
}

impl Completion {
    fn finish(mut self, result: TaskResult) {
        self.finished = true;
        self.runner
            .slot_completed(|| *self.cell.lock() = Some(result));
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        if !self.finished {
            self.runner
                .slot_completed(|| *self.cell.lock() = Some(Err(RetirementFailure::Abandoned)));
        }
    }
}

pub(super) struct SessionRetirement {
    /// Task custody: abort on drop. Completion is read from `pending` cells.
    task: JoinSet<()>,
    pending: Vec<TaskCell>,
    runner: Arc<Runner>,
    failure: Option<RetirementFailure>,
    attempt: Option<Arc<AttemptOwner>>,
    /// A legacy identity this slot retired; it keeps the stream named until release.
    legacy: Option<LegacyStream>,
    /// A failed launch's initial unwind is still in native custody. Never retry NULL.
    _unconfirmed_launch: Option<Box<Session>>,
    stop_pending: bool,
    restore_audio: bool,
    pub(super) quiet_shutdown: bool,
    deadline: Instant,
    native_deadline: Instant,
    _publication_deadline: Option<std::sync::mpsc::Sender<()>>,
    deadline_owner: Arc<()>,
    media: Option<super::authority::StopMedia>,
    native_released: Option<Arc<OnceLock<bool>>>,
    applied_backend: Option<AudioBackend>,
    idle_reload: Option<IdleReload>,
    runtime: tokio::runtime::Handle,
}

enum IdleReload {
    Pending {
        backend: AudioBackend,
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    Settling,
}

impl IdleReload {
    fn fail_request(&mut self, error: EngineError) {
        if let Self::Pending { reply, .. } = std::mem::replace(self, Self::Settling) {
            let _caller = reply.send(Err(error));
        }
    }
}

enum Unreleased {
    Session { _session: Box<Session> },
    Capture { _capture: Arc<CaptureRelease> },
}

enum RetirementFailure {
    Native {
        _held: Unreleased,
    },
    BackendApply {
        error: EngineError,
        agreement: Option<AudioBackend>,
    },
    Unconfirmed {
        stage: &'static str,
        reason: &'static str,
        _keep: std::sync::mpsc::Sender<()>,
    },
    Deadline,
    NullUnconfirmed,
    /// The task ended without a result: it panicked or never ran.
    Abandoned,
}

impl SessionRetirement {
    pub(super) fn has_idle_reload(&self) -> bool {
        self.idle_reload.is_some()
    }

    fn can_retry_idle_reload(&self) -> bool {
        self.has_idle_reload()
            && matches!(self.failure, Some(RetirementFailure::BackendApply { .. }))
    }

    fn new(restore_audio: bool, deadline: Instant, runner: &Arc<Runner>) -> Self {
        let native_limit = NATIVE_RETIREMENT_LIMIT;
        #[cfg(test)]
        let native_limit = runner
            .seams
            .retirement_limit
            .lock()
            .take()
            .unwrap_or(native_limit);
        let native_deadline = Instant::now() + native_limit;
        let deadline_owner = Arc::new(());
        let owner = Arc::clone(&deadline_owner);
        let publication_deadline =
            runner.deadline(native_deadline, move |engine| engine.expire_slot(&owner));
        Self {
            task: JoinSet::new(),
            pending: Vec::new(),
            runner: Arc::clone(runner),
            failure: None,
            attempt: None,
            legacy: None,
            _unconfirmed_launch: None,
            stop_pending: false,
            restore_audio,
            quiet_shutdown: false,
            deadline,
            native_deadline,
            _publication_deadline: publication_deadline,
            deadline_owner,
            media: None,
            native_released: None,
            applied_backend: None,
            idle_reload: None,
            runtime: tokio::runtime::Handle::current(),
        }
    }

    fn completion(&mut self) -> Completion {
        let cell = TaskCell::default();
        self.pending.push(Arc::clone(&cell));
        Completion {
            cell,
            runner: Arc::clone(&self.runner),
            finished: false,
        }
    }

    fn spawn_native(
        &mut self,
        stage: &'static str,
        body: impl FnOnce() -> TaskResult + Send + 'static,
    ) {
        let completion = self.completion();
        let work = native::run(self.native_deadline, stage, body);
        self.task.spawn_on(
            async move {
                let result = work.await;
                #[cfg(not(test))]
                completion.finish(result);
                // The test seam parks after storing the result, before its kick.
                #[cfg(test)]
                if let Err(error) =
                    tokio::task::spawn_blocking(move || completion.finish(result)).await
                {
                    std::panic::resume_unwind(error.into_panic());
                }
            },
            &self.runtime,
        );
    }

    fn apply_backend(
        &mut self,
        engine: &Engine,
        backend: AudioBackend,
        before_commit: impl Future<Output = ()> + Send + 'static,
    ) {
        let monitor = Arc::clone(&engine.audio_monitor);
        let meter = Arc::clone(&engine.audio_meter);
        #[cfg(test)]
        let passes = Arc::clone(&engine.restore_passes);
        let completion = self.completion();
        let inner = Arc::clone(&engine.inner);
        let after_pass = engine.runner.in_pass().then(|| Arc::clone(&engine.runner));
        let deadline = self.native_deadline;
        #[cfg(test)]
        let waits = after_pass
            .as_ref()
            .and_then(|_| engine.runner.seams.restore_waits.lock().take());
        #[cfg(test)]
        let before_quiet = after_pass
            .as_ref()
            .and_then(|_| engine.runner.seams.before_quiet.lock().take());
        let apply = async move {
            // A pass's restore starts once that pass, any re-run it owes and the
            // kicks still owed by the results it took have ended. A kick this
            // wait cannot see (an acceptance, a lifecycle release, a lost-lifecycle
            // re-run, a later completion) can still start a pass that briefly
            // takes `inner` while the restore runs natively. No pass waits on a
            // restore, so this wait is bounded by the passes.
            if let Some(runner) = after_pass {
                #[cfg(test)]
                {
                    if let Some(waits) = waits {
                        let _ = waits.send(());
                    }
                    if let Some((entered, resume)) = before_quiet {
                        let _ = entered.send(());
                        let _ = resume.await;
                    }
                }
                runner.quiet().await;
            }
            native::run(deadline, "audio-backend-restore", move || {
                // Never wait for a holder of the engine lock on a Tokio worker.
                drop(inner.lock());
                super::audio_backend::apply_audio_backend(&monitor, &meter, backend).map_err(
                    |error| {
                        let active = monitor.lock().active_backend();
                        let agreement =
                            active.filter(|backend| meter.lock().configured_backend() == *backend);
                        RetirementFailure::BackendApply { error, agreement }
                    },
                )?;
                Ok(Some(backend))
            })
            .await?;
            #[cfg(test)]
            passes.fetch_add(1, Ordering::SeqCst);
            before_commit.await;
            Ok(Some(backend))
        };
        self.task.spawn_on(
            async move {
                let result = tokio::time::timeout_at(deadline, apply)
                    .await
                    .unwrap_or(Err(RetirementFailure::Deadline));
                completion.finish(result);
            },
            &self.runtime,
        );
    }

    pub(super) fn track_attempt(&mut self, owner: Arc<AttemptOwner>) {
        self.attempt = Some(owner);
    }

    pub(super) fn retained_record(&self) -> Option<&Arc<StopRecord>> {
        self.attempt
            .as_ref()
            .map(|owner| &owner.record)
            .or_else(|| self.legacy.as_ref().map(|legacy| &legacy.record))
    }

    /// The retained identity's record and live time, for its end.
    fn identity(&self) -> Option<(Arc<StopRecord>, u64)> {
        if let Some(owner) = self.attempt.as_ref() {
            return Some((Arc::clone(&owner.record), owner.live_ms()));
        }
        self.legacy
            .as_ref()
            .map(|legacy| (Arc::clone(&legacy.record), legacy.live_ms()))
    }

    pub(super) fn attempt_owner(&self) -> Option<&Arc<AttemptOwner>> {
        self.attempt.as_ref()
    }

    pub(super) fn track_legacy(&mut self, legacy: LegacyStream) {
        self.legacy = Some(legacy);
    }

    pub(super) fn retained_legacy_id(&self) -> Option<&StartAttemptId> {
        self.legacy.as_ref().map(|legacy| &legacy.id)
    }

    /// The stream this slot still holds, borrowed.
    pub(super) fn retained_id(&self) -> Option<&StartAttemptId> {
        self.attempt
            .as_ref()
            .map(|owner| &owner.id)
            .or_else(|| self.retained_legacy_id())
    }

    pub(super) fn failed(&self) -> bool {
        self.failure.is_some()
    }

    /// Neither failed nor past the wait its caller was promised.
    fn within_budget(&self) -> bool {
        !self.failed() && Instant::now() < self.deadline
    }

    pub(super) fn ready_to_reap(&self) -> bool {
        self.retained_id().is_none() || self.pending.iter().any(|cell| cell.lock().is_some())
    }

    pub(super) fn keep_quarantined(&mut self) {
        if !self.failed() {
            self.fail(RetirementFailure::Deadline);
        }
    }

    /// Every task stored its result, consumed or not.
    #[cfg(test)]
    pub(super) fn tasks_finished(&self) -> bool {
        self.pending.iter().all(|cell| cell.lock().is_some())
    }

    pub(super) fn cut_in_media(&self) {
        if let Some(media) = &self.media {
            media.close();
        }
    }

    /// The stream this slot still holds, if any.
    pub(super) fn retained_identity(&self) -> Option<(StartAttemptId, Option<StopCause>)> {
        if let Some(owner) = self.attempt.as_ref() {
            return Some((owner.id.clone(), owner.cause()));
        }
        self.legacy
            .as_ref()
            .map(|legacy| (legacy.id.clone(), legacy.cause()))
    }

    /// What a pass can consume here: the results not yet taken, and the failure.
    pub(super) fn progress(&self) -> (usize, bool) {
        (self.pending.len(), self.failure.is_some())
    }

    /// Complete once every task stored its result, joined or not. The first
    /// failure is kept; later results stay in their cells, held, not dropped.
    fn poll(&mut self) -> bool {
        if self.failure.is_some() {
            return false;
        }
        while self.task.try_join_next().is_some() {}
        let mut index = 0;
        while index < self.pending.len() {
            let result = self.pending[index].lock().take();
            match result {
                None => index += 1,
                Some(Ok(applied)) => {
                    if let Some(applied) = applied {
                        self.applied_backend = Some(applied);
                    }
                    self.pending.remove(index);
                }
                Some(Err(failure)) => {
                    self.pending.remove(index);
                    self.fail(failure);
                    return false;
                }
            }
        }
        self.pending.is_empty()
    }

    fn fail(&mut self, failure: RetirementFailure) {
        self.cut_in_media();
        if let Some(native) = &self.native_released {
            native.get_or_init(|| false);
        }
        match &failure {
            RetirementFailure::Native { .. } => cerastream_core::jlog!(
                Error,
                "session retirement failed; capture remains fenced until service restart"
            ),
            RetirementFailure::BackendApply { error, .. } => {
                cerastream_core::jlog!(Error, "audio backend settlement apply failed: {error}")
            }
            RetirementFailure::Unconfirmed { stage, reason, .. } => cerastream_core::jlog!(
                Error,
                "session retirement at {stage}: {reason}; lifecycle remains fenced"
            ),
            RetirementFailure::Deadline => cerastream_core::jlog!(
                Error,
                "session retirement exceeded the deadline; lifecycle remains fenced"
            ),
            RetirementFailure::NullUnconfirmed => cerastream_core::jlog!(
                Error,
                "failed launch did not reach NULL; lifecycle remains fenced"
            ),
            RetirementFailure::Abandoned => cerastream_core::jlog!(
                Error,
                "session retirement task ended without a result; lifecycle remains fenced"
            ),
        }
        self.failure = Some(failure);
    }
}

impl Engine {
    pub(super) async fn settle_legacy_stop(
        &self,
        target: StartAttemptId,
    ) -> Result<cerastream_ipc::messages::StopResult, EngineError> {
        if let Some(deadline) = self.retirement_deadline() {
            let _settled = self.teardown_until(deadline).await;
        }
        let mut inner = self.inner.lock();
        self.reap_session_retirement(&mut inner);
        if let Some(slot) = inner
            .retiring
            .as_ref()
            .filter(|slot| slot.retained_legacy_id() == Some(&target))
        {
            return Err(if slot.failed() {
                EngineError::Internal("legacy stream release unconfirmed".into())
            } else {
                EngineError::StopRetiring(target)
            });
        }
        Ok(cerastream_ipc::messages::StopResult::idle())
    }

    /// Terminal paths restore the current preference; an intermediate graph
    /// replacement only waits for native release and keeps its bound backend.
    /// Returns true when native release has already settled and only restore is owed.
    fn request_terminal_audio_restore(&self, inner: &mut Inner, deadline: Instant) -> bool {
        let restore_only = inner.retiring.is_none();
        let retiring = inner
            .retiring
            .get_or_insert_with(|| SessionRetirement::new(false, deadline, &self.runner));
        self.start_handback(retiring);
        restore_only
    }

    fn start_handback(&self, retiring: &mut SessionRetirement) {
        if std::mem::replace(&mut retiring.restore_audio, true) || retiring.failure.is_some() {
            return;
        }
        let native = retiring.native_released.clone();
        let kept = Arc::clone(&self.kept_capture);
        let preview = Arc::clone(&self.preview_leg);
        let meter = Arc::clone(&self.audio_meter);
        let bus = Arc::clone(&self.bus);
        let deadline = retiring.native_deadline;
        #[cfg(test)]
        let hold = self.runner.seams.handback.lock().take();
        retiring.spawn_native("capture-preview-handback", move || {
            #[cfg(test)]
            super::runner::seams::park(hold);
            if native.is_some_and(|released| !*released.wait()) {
                // The native job itself reports the failure, retaining its resources.
                return Ok(None);
            }
            native::release_detached_capture(kept, deadline)?;
            super::meter_bridge::release_stream_meter(&meter, &bus);
            if Instant::now() >= deadline {
                return Err(RetirementFailure::Deadline);
            }
            preview.leave_session();
            Ok(None)
        });
    }

    /// A Stop of any cause cut in: the launch token goes, and a graphless identity
    /// moves into the slot that proves its release.
    pub(super) fn leave_to_stop(&self, inner: &mut Inner) {
        inner.rebuild_cancel = None;
        if inner.session.is_none() {
            self.transfer_graphless(inner);
        }
    }

    /// A matched identity whose graph is gone moves into the slot that proves its
    /// release: the slot already holding its old graph, or a new handback slot.
    pub(super) fn transfer_graphless(&self, inner: &mut Inner) {
        // Once per identity: a second call after the move (or the reap) has nothing to move.
        if inner.current_record().is_none() {
            return;
        }
        let deadline = inner
            .last_release_deadline
            .unwrap_or_else(|| Instant::now() + self.change_deadlines.lock().teardown());
        self.request_terminal_audio_restore(inner, deadline);
        inner.assembling = None;
        self.project(inner, StreamState::Stopping, Step::Ending);
        self.end_current(inner, None);
    }

    pub(super) fn retirement_deadline(&self) -> Option<Instant> {
        self.inner
            .lock()
            .retiring
            .as_ref()
            .map(|slot| slot.deadline)
    }
    /// Save without applying when a launch or retirement already owns audio.
    pub(super) fn can_save_next_audio_backend(inner: &Inner) -> bool {
        inner.session.is_some()
            || inner
                .retiring
                .as_ref()
                .is_some_and(|owner| !owner.can_retry_idle_reload())
            || inner.state == StreamState::Starting
    }

    pub(super) fn save_next_audio_backend(&self, inner: &mut Inner, backend: AudioBackend) {
        self.cfg.lock().audio.backend = backend;
        if let Some(reload) = inner
            .retiring
            .as_mut()
            .and_then(|owner| owner.idle_reload.as_mut())
        {
            reload.fail_request(EngineError::AudioBackendReloadSuperseded);
        }
    }

    /// Install under lifecycle before yielding it. The same slot that fences
    /// Start during retirement now owns the apply and its pending preference.
    pub(super) fn install_idle_audio_reload(
        &self,
        backend: AudioBackend,
        before_commit: impl Future<Output = ()> + Send + 'static,
    ) -> oneshot::Receiver<Result<(), EngineError>> {
        let (reply, receipt) = oneshot::channel();
        let mut owner = SessionRetirement::new(
            true,
            Instant::now() + self.change_deadlines.lock().teardown(),
            &self.runner,
        );
        owner.idle_reload = Some(IdleReload::Pending { backend, reply });
        let mut inner = self.inner.lock();
        owner.apply_backend(self, backend, before_commit);
        inner.retiring = Some(owner);
        self.publish_authority(&inner);
        receipt
    }

    /// Called under lifecycle, which also orders idle backend owner installation.
    /// The terminal stream moves into the restore slot in the section that requests
    /// the restore, so it ends only when the reaper's final backend comparison
    /// matches. Clean terminals can settle before replying, but restoration only
    /// gets the time left in teardown. A late release keeps the request on its slot.
    pub(super) async fn settle_terminal_audio(&self, deadline: Option<Instant>) -> bool {
        let native_released = {
            let mut inner = self.inner.lock();
            let native_released = self.request_terminal_audio_restore(
                &mut inner,
                deadline
                    .unwrap_or_else(|| Instant::now() + self.change_deadlines.lock().teardown()),
            );
            // A Stop accepted after the caller's Idle: the handoff projects Stopping.
            if inner.state == StreamState::Idle {
                self.project(&mut inner, StreamState::Idle, Step::Ending);
            }
            self.end_current(&mut inner, None);
            native_released
        };
        if let Some(deadline) = deadline.filter(|_| native_released) {
            let _settlement = self.teardown_until(deadline).await;
        }
        #[cfg(test)]
        {
            let barrier = self.terminal_settled.lock().take();
            if let Some((entered, resume)) = barrier {
                entered.send(()).expect("terminal observer");
                resume.await.expect("resume terminal");
            }
        }
        native_released
    }

    // lifecycle → inner. The task never locks inner, and the slot is installed
    // before releasing inner; cancellation at any later await cannot lose it.
    // A change's outgoing graph enters retirement. A Stop that cuts into the
    // change projects Stopping, with its edge, in this section; an ordinary
    // change's replacement stays Idle and unpublished (I5).
    pub(super) fn retire_session(&self) {
        let mut inner = self.inner.lock();
        inner.current_params = None;
        if let Some(session) = inner.session.take() {
            self.install_retirement(&mut inner, session, ReleaseAudio::KeepBackend);
        }
        let step = inner.holding_step();
        self.project(&mut inner, StreamState::Idle, step);
    }

    /// Transfer a graph even if it never reached `Inner.session`.
    pub(super) fn install_retirement(
        &self,
        inner: &mut Inner,
        mut session: Session,
        audio: ReleaseAudio,
    ) {
        let media = super::authority::StopMedia::from_session(&session);
        session.cancel_reconnect();
        let kept = Arc::clone(&self.kept_capture);
        self.install_release(inner, audio, move || {
            if !session.teardown_retained(&kept) {
                return Err(Unreleased::Session {
                    _session: Box::new(session),
                });
            }
            // A release is not acknowledged until the independent captures and
            // the transport's field-owned reaper are gone as well.
            if let Some(capture) = session.mic_release.take() {
                if !capture.release_all() {
                    session.mic_release = Some(capture);
                    return Err(Unreleased::Session {
                        _session: Box::new(session),
                    });
                }
            }
            drop(session);
            crate::memory_policy::after_session_drop();
            Ok(())
        });
        if let Some(slot) = &mut inner.retiring {
            slot.media = Some(media);
        }
    }

    pub(super) fn install_capture_retirement(
        &self,
        inner: &mut Inner,
        capture: Arc<CaptureRelease>,
        audio: ReleaseAudio,
    ) {
        self.install_release(inner, audio, move || {
            if capture.release_all() {
                Ok(())
            } else {
                Err(Unreleased::Capture { _capture: capture })
            }
        });
    }

    fn install_release(
        &self,
        inner: &mut Inner,
        audio: ReleaseAudio,
        release: impl FnOnce() -> Result<(), Unreleased> + Send + 'static,
    ) {
        struct NativeReceipt(Arc<OnceLock<bool>>);
        impl Drop for NativeReceipt {
            fn drop(&mut self) {
                self.0.get_or_init(|| false);
            }
        }
        let deadline = Instant::now() + self.change_deadlines.lock().teardown();
        inner.last_release_deadline = Some(deadline);
        let mut retiring = SessionRetirement::new(false, deadline, &self.runner);
        let native = Arc::new(OnceLock::new());
        retiring.native_released = Some(Arc::clone(&native));
        let receipt = NativeReceipt(native);
        let stop_meter =
            (audio != ReleaseAudio::QuietShutdown).then(|| self.retirement_meter_stop());
        let quiet_capture =
            (audio == ReleaseAudio::QuietShutdown).then(|| Arc::clone(&self.kept_capture));
        let native_deadline = retiring.native_deadline;
        // A graph handed to its release is no longer a settled live owner: revoke
        // its proof before the release can start, ahead of the caller's projection.
        inner.proofs.revoke();
        retiring.spawn_native("session-release", move || {
            let receipt = receipt;
            if let Some(stop_meter) = stop_meter {
                stop_meter();
            }
            release().map_err(|held| RetirementFailure::Native { _held: held })?;
            if let Some(kept) = quiet_capture {
                native::release_detached_capture(kept, native_deadline)?;
            }
            receipt.0.get_or_init(|| true);
            Ok(None)
        });
        if audio == ReleaseAudio::RestoreBackend {
            self.start_handback(&mut retiring);
        }
        inner.retiring = Some(retiring);
    }

    /// The caller holds lifecycle, so supervision cannot reap between deciding
    /// Stop is pending and arming its terminal edge on the retained owner.
    pub(super) async fn settle_scoped_stop(
        &self,
        owner: &Arc<AttemptOwner>,
        started_retirement: bool,
    ) -> Result<(), EngineError> {
        let committed = owner.committed.load(Ordering::Acquire);
        // A committed owner already in retirement (including after a transition)
        // has had its bounded wait. Keep the existing partial-Start behavior.
        let wait = (started_retirement || !committed || owner.record.accepted())
            && self
                .inner
                .lock()
                .retiring
                .as_ref()
                .is_some_and(|retiring| retiring.failure.is_none());
        if let Some(deadline) = self.retirement_deadline().filter(|_| wait) {
            let _outcome = self.teardown_until(deadline).await;
        }
        let mut inner = self.inner.lock();
        self.reap_session_retirement(&mut inner);
        let tracked = inner
            .retiring
            .as_ref()
            .and_then(SessionRetirement::attempt_owner)
            .is_some_and(|current| Arc::ptr_eq(current, owner));
        match owner.record.published() {
            Some(StopOutcome::Released)
                if inner.retiring.is_none()
                    && inner.session.is_none()
                    && inner.state == StreamState::Idle =>
            {
                Ok(())
            }
            None if tracked && committed => {
                if inner.session.is_some()
                    || inner.attempt_owner.is_some()
                    || !matches!(inner.state, StreamState::Idle | StreamState::Stopping)
                {
                    return Err(inconsistent_stop());
                }
                let retiring = inner
                    .retiring
                    .as_mut()
                    .filter(|retiring| {
                        retiring.failure.is_none()
                            && retiring
                                .attempt_owner()
                                .is_some_and(|current| Arc::ptr_eq(current, owner))
                    })
                    .ok_or_else(inconsistent_stop)?;
                retiring.stop_pending = true;
                if inner.state == StreamState::Idle {
                    // Transaction Idle was not a release receipt. Explicit Stop now
                    // projects the still-fenced owner until its release settles.
                    self.project(&mut inner, StreamState::Stopping, Step::Ending);
                }
                Err(EngineError::StopRetiring(owner.id.clone()))
            }
            Some(StopOutcome::Released) => Err(inconsistent_stop()),
            _ => owner.release_result(),
        }
    }

    pub(crate) async fn teardown_bounded(&self, deadline: Duration) -> Result<(), TeardownTimeout> {
        self.teardown_until(Instant::now() + deadline).await
    }

    pub(super) async fn teardown_until(&self, deadline: Instant) -> Result<(), TeardownTimeout> {
        tokio::time::timeout_at(deadline, self.await_session_retirement())
            .await
            .map_err(|_| TeardownTimeout)?;
        if self.inner.lock().retiring.is_some() {
            return Err(TeardownTimeout);
        }
        Ok(())
    }

    /// Whether the unit is healthy for a WATCHDOG=1 ping: never while the
    /// lifecycle holder's last progress or a change's READY trial is past
    /// `STUCK_HOLD_MS`; idle is healthy only after outstanding session
    /// retirement completes; streaming requires program
    /// production and either accepted payload or bounded reconnect progress.
    /// A retirement still within its budget is told apart from a failure;
    /// neither is eligible for a ping.
    pub(crate) fn watchdog_health(&self) -> Health {
        self.watchdog_health_with_clock(|| self.now_ms())
    }

    #[cfg(test)]
    pub(crate) fn watchdog_healthy(&self) -> bool {
        self.watchdog_health() == Health::Healthy
    }

    #[cfg(test)]
    pub(crate) fn watchdog_healthy_at(&self, now: u64) -> bool {
        self.watchdog_health_with_clock(|| now) == Health::Healthy
    }

    fn watchdog_health_with_clock(&self, now_ms: impl FnOnce() -> u64) -> Health {
        let inner = self.inner.lock();
        if inner.quarantined() {
            return Health::Unhealthy;
        }
        if let Some(retiring) = &inner.retiring {
            return if retiring.within_budget() {
                Health::Releasing
            } else {
                Health::Unhealthy
            };
        }
        let now = now_ms();
        let since = self
            .lifecycle
            .stuck_since()
            .map(|at| at.saturating_duration_since(self.origin).as_millis() as u64);
        if since.is_some_and(|since| now.saturating_sub(since) > STUCK_HOLD_MS) {
            return Health::Unhealthy;
        }
        match &inner.session {
            Some(s) if !s.watchdog_healthy_at(now) => Health::Unhealthy,
            _ => Health::Healthy,
        }
    }

    #[cfg(test)]
    pub(super) fn after_end_commit_for_test(&self) {
        let fail = self.runner.seams.fail_after_commit.lock().take();
        if let Some(committed) = fail {
            committed.send(()).expect("commit observer");
            panic!("injected unwind after the end's Bus commit");
        }
    }
}

mod reap;

#[cfg(test)]
#[path = "tests/retirement_completion.rs"]
mod completion_tests;

fn inconsistent_stop() -> EngineError {
    EngineError::Internal("Start attempt release disagrees with the current lifecycle".into())
}

pub(super) struct SessionPreviewControl {
    pub(super) inner: Arc<Mutex<Inner>>,
    pub(super) preview: Arc<SharedPreviewLeg>,
}

impl LegControl for SessionPreviewControl {
    fn activate(&self, input_id: Option<&str>) -> PreviewActivation {
        if self.inner.lock().retiring.is_some() {
            return PreviewActivation::Failed(PreviewSourceFailure::DeviceBusy);
        }
        self.preview.activate(input_id)
    }

    fn session_failure(&self) -> Option<PreviewSourceFailure> {
        self.preview.session_failure()
    }

    fn deactivate(&self) {
        self.preview.deactivate();
    }

    fn mse_consumer_started(&self) {
        self.preview.mse_consumer_started();
    }

    fn mse_consumer_stopped(&self) {
        self.preview.mse_consumer_stopped();
    }
}

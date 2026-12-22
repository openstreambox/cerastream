use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::{AuthorityView, StopCause, StopOutcome};
use cerastream_ipc::messages::StreamState;
use cerastream_ipc::start_attempt::{
    CancelStart, PrepareStartResult, StartAttemptId, StartConnection,
};
use tokio::time::Instant;

use super::stop_ledger::StopRecord;
use super::{Engine, Inner};

const ATTEMPT_TTL_MS: u64 = 30_000;
const ATTEMPT_CAPACITY: usize = 64;

#[derive(Default)]
pub(super) struct Reservations(HashMap<StartAttemptId, (StartConnection, Instant)>);

impl Reservations {
    fn prune(&mut self, now: Instant) {
        self.0.retain(|_, (_, expiry)| now < *expiry);
    }

    fn prepare(
        &mut self,
        connection: StartConnection,
        now: Instant,
    ) -> Result<PrepareStartResult, EngineError> {
        self.prune(now);
        if self.0.len() >= ATTEMPT_CAPACITY {
            return Err(EngineError::AttemptCapacity);
        }
        let attempt_id = new_id()?;
        match self.0.entry(attempt_id.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((connection, now + Duration::from_millis(ATTEMPT_TTL_MS)));
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(EngineError::AttemptCapacity);
            }
        }
        Ok(PrepareStartResult {
            attempt_id,
            expires_in_ms: ATTEMPT_TTL_MS,
        })
    }

    pub(super) fn check(
        &mut self,
        id: &StartAttemptId,
        connection: StartConnection,
    ) -> Result<(), EngineError> {
        self.prune(Instant::now());
        match self.0.get(id) {
            Some((current, _)) if *current == connection => Ok(()),
            _ => Err(EngineError::NotOwner),
        }
    }

    pub(super) fn consume(&mut self, id: &StartAttemptId) {
        self.0.remove(id);
    }

    pub(super) fn prune_now(&mut self) {
        self.prune(Instant::now());
    }

    pub(super) fn is_empty(&mut self) -> bool {
        self.prune_now();
        self.0.is_empty()
    }

    /// Remove a prepared id that never started; returns whether it was reserved.
    pub(super) fn remove(&mut self, id: &StartAttemptId) -> bool {
        self.0.remove(id).is_some()
    }

    pub(super) fn release_connection(&mut self, connection: StartConnection) {
        self.0.retain(|_, (owner, _)| *owner != connection);
    }

    #[cfg(test)]
    pub(super) fn connection_for_test(&self, id: &StartAttemptId) -> StartConnection {
        self.0[id].0
    }
}

fn new_id() -> Result<StartAttemptId, EngineError> {
    // The Linux kernel supplies a fresh UUIDv4 on each read.
    let value = std::fs::read_to_string("/proc/sys/kernel/random/uuid")
        .map_err(|error| EngineError::Internal(format!("generate Start attempt ID: {error}")))?;
    StartAttemptId::try_from(value.trim_end().to_string())
        .map_err(|error| EngineError::Internal(error.to_string()))
}

pub(super) struct AttemptOwner {
    pub(super) id: StartAttemptId,
    connection: StartConnection,
    pub(super) cancelled: AtomicBool,
    pub(super) committed: AtomicBool,
    pub(super) record: Arc<StopRecord>,
    mark: parking_lot::Mutex<StreamMark>,
}

/// How long an ended stream was live.
#[derive(Default)]
struct StreamMark {
    committed_at: Option<std::time::Instant>,
}

impl StreamMark {
    fn mark_committed(&mut self) {
        self.committed_at
            .get_or_insert_with(std::time::Instant::now);
    }

    fn committed(&self) -> bool {
        self.committed_at.is_some()
    }

    fn live_ms(&self) -> u64 {
        self.committed_at.map_or(0, |at| {
            u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX)
        })
    }
}

impl AttemptOwner {
    pub(super) fn new(id: StartAttemptId, connection: StartConnection) -> Arc<Self> {
        Arc::new(Self {
            record: StopRecord::new(id.clone(), true),
            id,
            connection,
            cancelled: AtomicBool::new(false),
            committed: AtomicBool::new(false),
            mark: parking_lot::Mutex::new(StreamMark::default()),
        })
    }

    pub(super) fn cause(&self) -> Option<StopCause> {
        self.record.cause()
    }

    pub(super) fn mark_committed(&self) {
        self.mark.lock().mark_committed();
    }

    pub(super) fn live_ms(&self) -> u64 {
        self.mark.lock().live_ms()
    }

    /// Claim cancellation under `inner`, the same lock used to commit Start.
    pub(super) fn cancel_initial(&self) {
        if !self.committed.load(Ordering::Relaxed) {
            self.cancelled.store(true, Ordering::Release);
        }
    }

    pub(super) fn release_result(&self) -> Result<(), EngineError> {
        match self.record.published() {
            Some(StopOutcome::Released) => Ok(()),
            Some(StopOutcome::Quarantined) => Err(EngineError::Internal(
                "Start attempt release is quarantined".into(),
            )),
            None => Err(EngineError::Internal(
                "Start attempt release is still retiring".into(),
            )),
        }
    }
}

/// The engine identity of an unscoped (legacy) Start, created at its claim.
pub(super) struct LegacyStream {
    pub(super) id: StartAttemptId,
    pub(super) record: Arc<StopRecord>,
    mark: StreamMark,
}

impl LegacyStream {
    pub(super) fn new() -> Result<Self, EngineError> {
        let id = new_id()?;
        Ok(Self {
            record: StopRecord::new(id.clone(), false),
            id,
            mark: StreamMark::default(),
        })
    }

    pub(super) fn cause(&self) -> Option<StopCause> {
        self.record.cause()
    }

    pub(super) fn mark_committed(&mut self) {
        self.mark.mark_committed();
    }

    pub(super) fn live_ms(&self) -> u64 {
        self.mark.live_ms()
    }
}

impl Inner {
    pub(super) fn attempt_id(&self) -> Option<StartAttemptId> {
        self.attempt_owner.as_ref().map(|owner| owner.id.clone())
    }

    /// Whether the current identity is still in its own launch (not committed).
    pub(super) fn launching(&self) -> bool {
        match (&self.attempt_owner, &self.legacy_stream) {
            (Some(owner), _) => !owner.mark.lock().committed(),
            (None, Some(legacy)) => !legacy.mark.committed(),
            (None, None) => false,
        }
    }

    /// The current identity's record: its owner or its legacy stream.
    pub(super) fn current_record(&self) -> Option<&Arc<StopRecord>> {
        self.attempt_owner
            .as_ref()
            .map(|owner| &owner.record)
            .or_else(|| self.legacy_stream.as_ref().map(|legacy| &legacy.record))
    }

    /// The current identity, or the one its retained slot still holds.
    pub(super) fn held_record(&self) -> Option<&Arc<StopRecord>> {
        self.current_record().or_else(|| {
            self.retiring
                .as_ref()
                .and_then(super::retirement::SessionRetirement::retained_record)
        })
    }

    /// The current identity, if an accepted Stop is still owed its end.
    pub(super) fn accepted_current(&self) -> Option<Arc<StopRecord>> {
        self.current_record()
            .filter(|record| record.stop_owed())
            .cloned()
    }

    pub(super) fn stop_owed(&self) -> bool {
        self.held_record().is_some_and(|record| record.stop_owed())
    }

    /// The current identity, still held by `inner`, for an end with no slot.
    pub(super) fn current_identity(&self) -> Option<(Arc<StopRecord>, u64)> {
        if let Some(owner) = self.attempt_owner.as_ref() {
            return Some((Arc::clone(&owner.record), owner.live_ms()));
        }
        self.legacy_stream
            .as_ref()
            .map(|legacy| (Arc::clone(&legacy.record), legacy.mark.live_ms()))
    }

    /// The current identity leaves `inner` in the step that stores its end.
    pub(super) fn take_current_identity(&mut self) {
        if self.attempt_owner.take().is_none() {
            self.legacy_stream = None;
        }
    }

    /// Whether `id` names the engine's current stream, compared without cloning.
    pub(super) fn is_current_stream(&self, id: &StartAttemptId) -> bool {
        let current = match (&self.attempt_owner, &self.legacy_stream) {
            (Some(owner), _) => Some(&owner.id),
            (None, Some(legacy)) => Some(&legacy.id),
            (None, None) => self
                .retiring
                .as_ref()
                .and_then(super::retirement::SessionRetirement::retained_id),
        };
        current == Some(id)
    }

    /// The engine's current stream: its owner, its legacy identity, or the
    /// identity its retained slot still holds.
    pub(super) fn current_stream(&self) -> Option<(StartAttemptId, Option<StopCause>)> {
        if let Some(owner) = self.attempt_owner.as_ref() {
            return Some((owner.id.clone(), owner.cause()));
        }
        if let Some(legacy) = self.legacy_stream.as_ref() {
            return Some((legacy.id.clone(), legacy.cause()));
        }
        self.retiring
            .as_ref()
            .and_then(super::retirement::SessionRetirement::retained_identity)
    }

    /// Nothing owns the program, a Start fence or a change.
    pub(super) fn vacant(&self) -> bool {
        self.state == StreamState::Idle
            && self.session.is_none()
            && self.retiring.is_none()
            && self.attempt_owner.is_none()
            && self.legacy_stream.is_none()
            && !self.change_in_flight
    }

    pub(super) fn authority(&self) -> AuthorityView {
        // While an unwound end resumes, frames keep the view its publication commits.
        self.authority_after(self.stop_ledger.pending_releases_slot())
    }

    /// The authority view, as it stands once the retirement slot is dropped when
    /// `slot_released`: an end is published with the projection it creates.
    pub(super) fn authority_after(&self, slot_released: bool) -> AuthorityView {
        let (stream_id, stop_cause) = if slot_released {
            self.current_record()
                .map(|record| (record.id.clone(), record.cause()))
        } else {
            self.current_stream()
        }
        .unzip();
        AuthorityView {
            capture_transition_active: stream_id
                .as_ref()
                .is_some_and(|id| self.capture_transition_for(id)),
            stream_id,
            vacant: self.vacant() || (slot_released && self.vacant_after_slot()),
            stop_cause: stop_cause.flatten(),
            last_end: self.last_end.clone(),
        }
    }

    fn vacant_after_slot(&self) -> bool {
        self.state == StreamState::Idle
            && self.session.is_none()
            && self.attempt_owner.is_none()
            && self.legacy_stream.is_none()
            && !self.change_in_flight
    }

    /// An untargeted Stop records `client` on whatever stream it stops.
    pub(super) fn record_untargeted_stop(&mut self) {
        if let Some(record) = self.held_record().cloned() {
            self.stop_ledger.record_untargeted(&record);
        }
    }
}

impl Engine {
    pub(super) fn close_start_connection(&self, connection: StartConnection) {
        let mut inner = self.inner.lock();
        inner.reservations.release_connection(connection);
        if let Some(owner) = inner
            .attempt_owner
            .as_ref()
            .filter(|owner| owner.connection == connection)
        {
            // The tracked Start already owns partial-graph retirement. Only
            // claim its cancel bit here; Drop cannot await the release receipt.
            owner.cancel_initial();
        }
    }

    pub(super) fn prepare_start_impl(
        &self,
        connection: StartConnection,
    ) -> Result<PrepareStartResult, EngineError> {
        self.lifecycle_jobs.while_open(|| {
            self.inner
                .lock()
                .reservations
                .prepare(connection, Instant::now())
        })
    }

    pub(super) async fn cancel_start_impl(
        &self,
        request: CancelStart,
    ) -> Result<CancelStart, EngineError> {
        let owner = {
            let mut inner = self.inner.lock();
            inner.reservations.prune(Instant::now());
            if inner.reservations.0.remove(&request.attempt_id).is_some() {
                return Ok(request);
            }
            if let Some(owner) = inner
                .attempt_owner
                .as_ref()
                .filter(|owner| owner.id == request.attempt_id)
            {
                owner.cancel_initial();
                Arc::clone(owner)
            } else {
                inner
                    .retiring
                    .as_ref()
                    .and_then(|retiring| retiring.attempt_owner())
                    .filter(|owner| owner.id == request.attempt_id)
                    .cloned()
                    .ok_or(EngineError::NotOwner)?
            }
        };

        let deadlines = *self.change_deadlines.lock();
        {
            let _lifecycle = self.lifecycle.lock().await;
            let still_current = self
                .inner
                .lock()
                .attempt_owner
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &owner));
            if still_current {
                self.retire_current_stream(super::lifecycle::RetireFor::LegacyStop);
            }
            let retiring_this_attempt = self
                .inner
                .lock()
                .retiring
                .as_ref()
                .and_then(|retiring| retiring.attempt_owner())
                .is_some_and(|retiring| Arc::ptr_eq(retiring, &owner));
            if retiring_this_attempt {
                let _outcome = self.teardown_bounded(deadlines.teardown()).await;
            }
        }
        owner.release_result()?;
        Ok(request)
    }
}

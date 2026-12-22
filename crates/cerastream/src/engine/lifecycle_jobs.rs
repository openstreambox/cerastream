use std::sync::Arc;

use cerastream_ipc::error::EngineError;
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::Engine;

/// Admission and task lifetime, independent of the response waiter.
#[derive(Default)]
pub(super) struct LifecycleJobs {
    state: Mutex<State>,
    empty: Notify,
}

#[derive(Default)]
struct State {
    sealed: bool,
    leaving: bool,
    accepted: usize,
}

pub(super) struct Permit(Arc<LifecycleJobs>);

#[cfg(test)]
pub(super) type TestBarrier = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

impl LifecycleJobs {
    pub(super) fn admit(self: &Arc<Self>) -> Result<Permit, EngineError> {
        let mut state = self.state.lock();
        if state.sealed {
            return Err(shutting_down());
        }
        state.accepted += 1;
        Ok(Permit(Arc::clone(self)))
    }

    pub(super) fn check_open(&self) -> Result<(), EngineError> {
        self.while_open(|| Ok(()))
    }

    /// Order the admission decision with sealing, not with completion of the
    /// already-admitted native work. The closure must not await or open media.
    pub(super) fn while_open<T>(
        &self,
        admit: impl FnOnce() -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let state = self.state.lock();
        if state.sealed {
            return Err(shutting_down());
        }
        admit()
    }

    /// Seal admission so that the process can be replaced, unless a job is admitted
    /// or `vacant` refuses. Whatever is admitted first keeps the engine; after the
    /// seal nothing is.
    pub(super) fn leave_if(&self, vacant: impl FnOnce() -> bool) -> bool {
        let mut state = self.state.lock();
        if state.sealed || state.accepted != 0 || !vacant() {
            return false;
        }
        state.sealed = true;
        state.leaving = true;
        true
    }

    pub(super) fn leaving(&self) -> bool {
        self.state.lock().leaving
    }

    #[cfg(test)]
    pub(super) fn has_work(&self) -> bool {
        self.state.lock().accepted != 0
    }

    pub(super) async fn seal_and_drain(&self) {
        self.state.lock().sealed = true;
        loop {
            let empty = self.empty.notified();
            if self.state.lock().accepted == 0 {
                return;
            }
            empty.await;
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.accepted -= 1;
        if state.accepted == 0 {
            self.0.empty.notify_one();
        }
    }
}

fn shutting_down() -> EngineError {
    EngineError::Internal("engine is shutting down".to_string())
}

impl Engine {
    /// SIGTERM shutdown: after the caller stops IPC accepts, seal connection
    /// jobs, drain accepted work, then tear down in the ADR-0005 order.
    pub async fn shutdown(&self) {
        self.lifecycle_jobs.seal_and_drain().await;
        self.close_runner().await;
        {
            let mut inner = self.inner.lock();
            inner.intent.clear_transaction();
            inner.intent.projection_diverged = false;
            inner.transition_scheduled = false;
            inner.cancel_capture_transition();
        }
        let _lifecycle = self.lifecycle.lock().await;
        let retire = {
            let inner = self.inner.lock();
            inner.session.is_some() || inner.current_record().is_some()
        };
        if retire {
            self.retire_current_stream(super::lifecycle::RetireFor::Shutdown);
        }
        self.await_session_retirement().await;
    }

    /// Once shutdown has drained admission, a failed slot stays quarantined.
    pub(crate) fn retirement_failed(&self) -> bool {
        self.inner
            .lock()
            .retiring
            .as_ref()
            .is_some_and(|slot| slot.failed())
    }
}

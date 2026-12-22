//! Whether the engine is idle, and leaving it only while it is.

use super::Engine;

impl Engine {
    /// Nothing streams, starts, reconnects, stops, changes or is about to start. A
    /// prepared Start counts: its caller has been promised the engine. The idle
    /// preview does not: it is not an output, and its viewer connects again.
    pub(crate) fn is_idle(&self) -> bool {
        let mut inner = self.inner.lock();
        inner.check_vacant().is_ok()
            && !inner.change_in_flight
            && !inner.transition_scheduled
            && inner.intent.pending.is_none()
            && inner.reservations.is_empty()
    }

    /// Close the engine to every request that could start or change a stream, if it
    /// is idle. This and a Start's admission exclude each other under one lock: a Start
    /// that comes first keeps the engine, and one that comes later finds it gone (see
    /// `EngineControl::leaving`), never half started.
    pub(crate) fn leave_if_idle(&self) -> bool {
        // Held by work that is not an admitted job, such as a config reload.
        let Some(_lifecycle) = self.lifecycle.try_lock_quiet() else {
            return false;
        };
        self.lifecycle_jobs.leave_if(|| self.is_idle())
    }
}

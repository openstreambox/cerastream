//! What a rollback starts, and the intent it leaves behind. Both are the confirmed
//! settings, unless those are a picture in picture that cannot start now. A change that
//! is applied while the picture in picture is suspended leaves the same kind of intent.

use cerastream_ipc::events::TransitionKind;
use cerastream_ipc::messages::StartParams;

use crate::engine::audio_mix::rebind::copy_bindings;
use crate::engine::change_policy::KnownGoodTarget;
use crate::engine::{Engine, Inner};

impl Engine {
    /// The settings that put the picture from before the change back on air: `good`, or
    /// one camera alone where `good` is a picture in picture with a camera out. `moved_to`
    /// is the ID the camera it opens came back under; `good` has that one already.
    pub(super) fn put_back(&self, good: &StartParams, moved_to: Option<String>) -> StartParams {
        let Some(mut alone) = self.inner.lock().composition_stand_in(good) else {
            return good.clone();
        };
        if moved_to.is_some() {
            alone.input_id = moved_to;
        }
        alone
    }
}

impl Inner {
    /// `applied` is on air for the change to `intended`. A change to a suspended picture in
    /// picture starts one camera alone, so the suspension stays: it brings the rest back.
    pub(super) fn keep_applied(&mut self, intended: StartParams, applied: &StartParams) {
        let waits = intended.composition.is_some() && applied.composition.is_none();
        let suspended = self.intent.suspension.filter(|_| waits);
        self.intent.set_intended(intended, applied);
        if let Some(suspended) = suspended {
            self.record_suspension(suspended.kind, suspended.since_ms);
        }
    }

    /// `back` is on air again for `good`. `retired` is the intent from before the restore
    /// proved itself, and `same_binding` says whether the sound is bound as it was then.
    pub(super) fn keep_put_back(
        &mut self,
        good: &KnownGoodTarget,
        back: &StartParams,
        retired: Option<&StartParams>,
        same_binding: bool,
        now_ms: u64,
    ) {
        self.intent.bound_audio.clone_from(&good.bound_audio);
        if let Some(intended) = self.intent.intended.as_mut() {
            // Unless the operator switched it while the restore proved itself.
            let as_retired = retired.is_some_and(|r| r.input_id == intended.input_id);
            if intended.input_id.is_some() && as_retired {
                // An Apply during suspension confirms only the single-camera graph.
                // That graph cannot tell us which camera the full layout picked.
                if intended.composition.is_none() {
                    intended.input_id.clone_from(&back.input_id);
                } else if good.params.composition.is_some() {
                    intended.input_id.clone_from(&good.params.input_id);
                }
            }
            // The picture put back goes with the sound the restored session
            // runs, not with what was bound for the other picture.
            if let Some(running) = self.current_params.as_ref() {
                if same_binding {
                    copy_bindings(running, intended);
                } else {
                    intended.audio.clone_from(&running.audio);
                }
            }
        }
        let intended = self.intent.intended.as_ref();
        self.intent.projection_diverged = intended.is_some_and(|params| params != back);
        if back.composition.is_none() && intended.is_some_and(|i| i.composition.is_some()) {
            // The new session needs its own dwell even if both legs are already live.
            let (kind, since) = self
                .intent
                .suspension
                .map_or((TransitionKind::Suspend, now_ms), |s| (s.kind, s.since_ms));
            self.record_suspension(kind, since);
        }
    }
}

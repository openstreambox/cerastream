use cerastream_ipc::error::CaptureCause;
use gstreamer::prelude::*;

use crate::engine::capture::{prepare_capture_leg, CaptureLegSpecError, PreparedCaptureLeg};
use crate::engine::composition::{
    op, secondary_capture_unavailable, secondary_unavailable, ChangeFailure, Restoration,
    SECONDARY_PAD_INDEX,
};
use crate::engine::{authority::CutIn, config_change::ChangeClaim};
use std::sync::Arc;

use super::rejoin::{prepare_switch, record_attached};
use super::{
    bus_error, capture_video_devices, probe_capture_leg_spec, CaptureLegTarget, Engine,
    EngineError, Event, LegReadiness, RebindJob, Session, REBIND_PROBE_TIMEOUT,
};

/// A probed replacement not yet enrolled in the live pipeline.
pub(in crate::engine) struct PreparedSecondary {
    job: RebindJob,
    leg: PreparedCaptureLeg,
}

impl Engine {
    pub(in crate::engine) fn prepare_composition_secondary(
        &self,
        input_id: &str,
        alpha: Option<f64>,
        claim: Option<Arc<ChangeClaim>>,
    ) -> Result<Option<PreparedSecondary>, EngineError> {
        let device = capture_video_devices(&self.device_registry_guard())
            .into_iter()
            .find(|device| device.id == input_id)
            .ok_or_else(|| secondary_unavailable(input_id))?;
        let (job, custody) = {
            let inner = self.inner.lock();
            let session = inner.session.as_ref().ok_or(EngineError::NotStreaming)?;
            let composition = session
                .composition
                .as_ref()
                .ok_or_else(|| EngineError::ParamsInvalid("composition is not active".into()))?;
            if composition.secondary_input_id == input_id {
                return Ok(None);
            }
            let custody = self.admit_native(
                &inner,
                &session.pipeline,
                &session.native,
                CutIn::Camera,
                claim,
            )?;
            let route_id = composition.secondary_input_id.clone();
            let build = session
                .rebind
                .as_ref()
                .and_then(|context| context.snapshot_build(&route_id))
                .ok_or_else(|| {
                    EngineError::Internal("composition secondary has no rebind route".into())
                })?
                .with_selected(input_id.to_string());
            let target = CaptureLegTarget::Compositor {
                element: composition.element.clone(),
                pad_index: SECONDARY_PAD_INDEX,
                alpha,
                rectangle: session
                    .capture_targets
                    .get(&route_id)
                    .and_then(CaptureLegTarget::rectangle),
            };
            let job = RebindJob {
                session_id: session.session_id.clone(),
                device,
                pipeline: session.pipeline.clone(),
                target,
                build,
                source_mode: None,
                route_id,
                index: SECONDARY_PAD_INDEX as usize,
                probe_timeout: REBIND_PROBE_TIMEOUT,
            };
            (job, custody)
        };

        #[cfg(test)]
        self.pause_swap_preparation();
        // A camera whose earlier close is still unconfirmed is not opened again,
        // read before the spec (it may read the device: HDMI timings) and the probe.
        let held = || {
            self.camera_held(&job.device)
                .then(|| secondary_capture_unavailable(&job.device.id, CaptureCause::DeviceBusy))
        };
        if let Some(busy) = held() {
            return Err(busy);
        }
        let prepare = custody.next::<op::Prepare>("swap-prepare")?;
        #[cfg(test)]
        let spec = self.layout_test_spec.lock().take();
        #[cfg(not(test))]
        let spec = None;
        let spec = match spec.map_or_else(
            || bus_error::named_capture_leg_spec(&job.build.leg_build(), &job.device),
            Ok,
        ) {
            Ok(spec) => spec,
            Err(CaptureLegSpecError::Unavailable(cause)) => {
                return Err(secondary_capture_unavailable(&job.device.id, cause));
            }
            Err(CaptureLegSpecError::Engine(error)) => return Err(error),
        };
        drop(prepare);
        if let Some(busy) = held() {
            return Err(busy);
        }
        #[cfg(test)]
        self.pause_swap_preparation();
        let _probe = custody.next::<op::Probe>("swap-probe")?;
        let leg = match probe_capture_leg_spec(&spec, job.probe_timeout, Some(&self.kept_capture))?
        {
            LegReadiness::Playable => prepare_capture_leg(&spec)?,
            LegReadiness::Unavailable(cause) => {
                return Err(secondary_capture_unavailable(&job.device.id, cause));
            }
        };
        Ok(Some(PreparedSecondary { job, leg }))
    }

    #[cfg(test)]
    fn pause_swap_preparation(&self) {
        let barrier = self.layout_probe_barrier.lock().take();
        if let Some((entered, resume)) = barrier {
            let _ = entered.send(());
            let _ = resume.recv_timeout(std::time::Duration::from_secs(5));
        }
    }
}

impl PreparedSecondary {
    pub(in crate::engine) fn plan(self, session: &Session) -> Result<SecondarySwap, ChangeFailure> {
        if session.session_id != self.job.session_id || session.pipeline != self.job.pipeline {
            return Err(EngineError::NotStreaming.into());
        }
        let admitted = session
            .native
            .steps()
            .open()
            .ok_or(EngineError::StartCancelled)?;
        let switch = prepare_switch(session, &self.job)
            .map_err(|e| EngineError::Internal(format!("composition secondary refused: {e}")))?;
        let old_pad = session
            .legs
            .iter()
            .find(|leg| leg.id == self.job.route_id)
            .map(|leg| leg.sink_pad.clone());
        Ok(SecondarySwap {
            prepared: self,
            admitted,
            switch,
            old_pad,
        })
    }
}

pub(in crate::engine) struct SecondarySwap {
    prepared: PreparedSecondary,
    admitted: crate::engine::audio_mix::Opening,
    switch: cerastream_core::switching::SwitchEngine,
    old_pad: Option<gstreamer::Pad>,
}

pub(in crate::engine) struct StagedSecondary {
    job: RebindJob,
    admitted: crate::engine::audio_mix::Opening,
    switch: cerastream_core::switching::SwitchEngine,
    leg: super::RealizedCaptureLeg,
    old_stream: Option<HeldPush>,
    old_peer: Option<gstreamer::Pad>,
    reused: bool,
}

impl SecondarySwap {
    pub(in crate::engine) fn stage(
        self,
        engine: &Engine,
    ) -> Result<StagedSecondary, ChangeFailure> {
        let Self {
            prepared: PreparedSecondary { job, leg },
            admitted,
            switch,
            old_pad,
        } = self;
        let old_peer = old_pad.as_ref().and_then(gstreamer::Pad::peer);
        let reused = old_pad.is_some();
        // An unlinked push would stop the old camera's streaming task before
        // rollback had a chance to restore the peer. That task owns its pad's
        // stream lock while it runs, so its next push is held at the pad
        // instead. A Stop may retire the session meanwhile, but the graph's
        // teardown waits for the graph permit.
        let old_stream = old_peer.as_ref().map(HeldPush::at);
        let mut relinked = Restoration::NeverChanged;
        let attached = if let Some(pad) = &old_pad {
            leg.attach_with(&job.pipeline, |tail| {
                if let Some(old) = &old_peer {
                    old.unlink(pad)
                        .map_err(|e| EngineError::Internal(format!("unlink old secondary: {e}")))?;
                }
                if let Err(error) = tail.link(pad) {
                    relinked = relink(old_peer.as_ref(), pad);
                    return Err(EngineError::Internal(format!(
                        "link replacement secondary: {error}"
                    )));
                }
                Ok(pad.clone())
            })
        } else {
            leg.attach(&job.pipeline, &job.target, job.index)
        };
        let leg = attached.map_err(|error| ChangeFailure {
            reason: error.to_string(),
            restoration: relinked,
        })?;
        let staged = StagedSecondary {
            job,
            admitted,
            switch,
            leg,
            old_stream,
            old_peer,
            reused,
        };
        if let Err(error) = staged.leg.elements.iter().rev().try_for_each(|element| {
            element
                .sync_state_with_parent()
                .map_err(|e| EngineError::Internal(format!("start composition secondary: {e}")))
        }) {
            return Err(ChangeFailure {
                reason: error.to_string(),
                restoration: staged.rollback(engine),
            });
        }
        Ok(staged)
    }
}

impl StagedSecondary {
    pub(in crate::engine) fn matches(&self, session: &Session) -> bool {
        session.session_id == self.job.session_id
            && session.pipeline == self.job.pipeline
            && session.composition.is_some()
            && session
                .legs
                .iter()
                .find(|leg| leg.id == self.job.route_id)
                .map(|leg| &leg.sink_pad)
                == self.reused.then_some(&self.leg.sink_pad)
    }

    pub(in crate::engine) fn rollback(self, engine: &Engine) -> Restoration {
        if let Some(peer) = self.leg.sink_pad.peer() {
            let _ = peer.unlink(&self.leg.sink_pad);
        }
        if !self.reused {
            self.job.target.release_pad(&self.leg.sink_pad);
        }
        let restoration = relink(self.old_peer.as_ref(), &self.leg.sink_pad);
        drop(self.old_stream);
        let mut edits = super::CameraEdits::default();
        edits.discard(self.admitted, self.job.pipeline, self.leg.elements);
        edits.run(
            Some(&engine.kept_capture),
            Some((&engine.inner, CutIn::Layout)),
        );
        restoration
    }

    pub(in crate::engine) fn install(
        mut self,
        session: &mut Session,
        edits: &mut super::CameraEdits,
    ) -> Vec<Event> {
        edits.remove(session, &self.job.route_id, !self.reused);
        if let Some(held) = self.old_stream.take() {
            held.until_closed();
        }
        let _ = self.switch.source_lost(&self.job.route_id);
        session.switch_engine = self.switch;
        let mut notices = Vec::new();
        record_attached(&mut notices, session, &self.job, self.leg, edits);
        notices
    }
}

/// The old camera's next push, held at its pad until this is dropped.
struct HeldPush(gstreamer::Pad, Option<gstreamer::PadProbeId>);

impl HeldPush {
    fn at(pad: &gstreamer::Pad) -> Self {
        let probe = pad.add_probe(gstreamer::PadProbeType::BLOCK_DOWNSTREAM, |_pad, _info| {
            #[cfg(test)]
            if matches!(_info.data, Some(gstreamer::PadProbeData::Buffer(_))) {
                reached_held(_pad);
            }
            gstreamer::PadProbeReturn::Ok
        });
        Self(pad.clone(), probe)
    }

    /// Never let it into the unlinked pad: the old camera's close flushes it.
    fn until_closed(mut self) {
        self.1 = None;
    }
}

impl Drop for HeldPush {
    fn drop(&mut self) {
        if let Some(probe) = self.1.take() {
            self.0.remove_probe(probe);
        }
    }
}

/// Test seam: signal once a buffer reaches this held pad, just before it parks.
#[cfg(test)]
pub(in crate::engine) static PUSH_HELD: parking_lot::Mutex<
    Vec<(gstreamer::Pad, tokio::sync::oneshot::Sender<()>)>,
> = parking_lot::Mutex::new(Vec::new());

#[cfg(test)]
fn reached_held(pad: &gstreamer::Pad) {
    let reached = {
        let mut held = PUSH_HELD.lock();
        held.iter()
            .position(|(at, _)| at == pad)
            .map(|index| held.remove(index).1)
    };
    if let Some(reached) = reached {
        let _ = reached.send(());
    }
}

/// Put the old secondary's link back; only a link that succeeded is restored.
fn relink(old: Option<&gstreamer::Pad>, sink: &gstreamer::Pad) -> Restoration {
    #[cfg(test)]
    if crate::engine::composition::relink_refused(sink) {
        return Restoration::NotRestored(
            "composition secondary link not restored: injected relink refusal".into(),
        );
    }
    match old.map(|old| old.link(sink)) {
        Some(Err(error)) => {
            Restoration::NotRestored(format!("composition secondary link not restored: {error}"))
        }
        Some(Ok(_)) | None => Restoration::Restored,
    }
}

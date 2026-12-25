//! A returned camera's rejoin outside `inner`: the probe and realize, then the
//! commit back under `inner` against the session that asked.

use super::*;

impl Engine {
    /// The UNLOCKED half: probe the returned device and, when it is playable,
    /// realize its leg. This is the part that waits on GStreamer.
    pub(super) fn realize_rebind_job(
        &self,
        job: &RebindJob,
        custody: &JobCustody,
    ) -> Option<RealizedCaptureLeg> {
        let outcome = match self.realize_rebind_job_result(job, custody) {
            Ok(outcome) => outcome,
            // Stopped, or another stream has begun since: nothing went wrong.
            Err(EngineError::StartCancelled | EngineError::NotStreaming) => return None,
            Err(error) => {
                cerastream_core::jlog!(
                    Error,
                    "capture rebind of '{}' failed: {error}",
                    job.device.id
                );
                return None;
            }
        };
        match outcome {
            ProbedCaptureLeg::Playable(leg) => Some(leg),
            ProbedCaptureLeg::Unavailable(cause) => {
                let notice = {
                    let mut inner = self.inner.lock();
                    inner
                        .session
                        .as_mut()
                        .filter(|session| session.session_id == job.session_id)
                        .and_then(|session| session.rebind.as_mut())
                        .and_then(|ctx| {
                            let previous = ctx.capture_causes.insert(job.route_id.clone(), cause);
                            (previous != Some(cause)).then(|| {
                                capture_degraded_notice(
                                    &job.device.id,
                                    "capture renegotiation refused",
                                    Some(cause),
                                )
                            })
                        })
                };
                if let Some(notice) = notice {
                    self.publish(notice);
                }
                None
            }
        }
    }

    fn realize_rebind_job_result(
        &self,
        job: &RebindJob,
        custody: &JobCustody,
    ) -> Result<ProbedCaptureLeg, EngineError> {
        let outcome = self.realize_capture_leg_probed(
            &job.pipeline,
            &job.target,
            &job.build.leg_build(),
            &job.device,
            job.index,
            CaptureProbe::Rebind(custody, job.probe_timeout),
        );
        {
            let mut inner = self.inner.lock();
            if let Some(ctx) = inner
                .session
                .as_mut()
                .filter(|session| session.session_id == job.session_id)
                .and_then(|session| session.rebind.as_mut())
            {
                ctx.record_self_release(&job.route_id);
            }
        }
        let outcome = outcome?;
        if let ProbedCaptureLeg::Playable(leg) = &outcome {
            // Activate consumers before a live source can push into an inactive pad.
            // Each start is its own admission: once a Stop matches, none follows.
            for element in leg.elements.iter().rev() {
                let Ok(_start) = custody.next::<op::Activate>("rejoin-activate") else {
                    break;
                };
                let _ = element.sync_state_with_parent();
            }
        }
        Ok(outcome)
    }

    /// Reacquire the lock and commit — but only if the answer is still ABOUT the
    /// session that asked, and that session still wants this device back.
    ///
    /// Both conditions are real: a `stop` or a `change-config` can replace the
    /// session while the probe runs, and the bus-error degrade path can move the
    /// device meanwhile. A leg realized for a session that no longer exists is torn
    /// back out rather than spliced into whatever is live now.
    pub(super) fn commit_rebind_job(
        &self,
        job: &RebindJob,
        leg: Option<RealizedCaptureLeg>,
    ) -> Vec<Event> {
        let mut notices = Vec::new();
        let mut inner = self.inner.lock();
        // A change in flight may still move this route's rectangle or opacity,
        // and one that changed either since the plan leaves the attached pad
        // stale: the next tick attaches again with the current target.
        let stale = inner.operator_stop_matched()
            || inner.change_in_flight
            || inner.session.as_ref().is_none_or(|session| {
                session.session_id != job.session_id
                    || session.capture_targets.get(&job.route_id) != Some(&job.target)
            });
        if stale {
            drop(inner);
            discard_realized_leg(&job.pipeline, &job.target, leg, &self.kept_capture);
            return notices;
        }
        let Some(session) = inner.session.as_mut() else {
            return notices;
        };
        let Some(leg) = leg else {
            if let Some(ctx) = session.rebind.as_mut() {
                let now = ctx.now();
                ctx.lanes
                    .entry(job.route_id.clone())
                    .or_default()
                    .on_failed_probe(now);
            }
            return notices;
        };
        let mut edits = CameraEdits::default();
        match commit_attached(&mut notices, session, job, leg, &mut edits) {
            Ok(()) => {
                drop(inner);
                edits.run(
                    Some(&self.kept_capture),
                    Some((&self.inner, crate::engine::authority::CutIn::Camera)),
                );
            }
            Err(leg) => {
                drop(inner);
                discard_realized_leg(&job.pipeline, &job.target, Some(leg), &self.kept_capture);
            }
        }
        notices
    }
}

fn commit_attached(
    notices: &mut Vec<Event>,
    session: &mut Session,
    job: &RebindJob,
    leg: RealizedCaptureLeg,
    edits: &mut CameraEdits,
) -> Result<(), RealizedCaptureLeg> {
    match prepare_switch(session, job) {
        Ok(switch) => session.switch_engine = switch,
        Err(error) => {
            cerastream_core::jlog!(
                Error,
                "capture rebind FSM refused '{}': {error}",
                job.device.id
            );
            if let Some(ctx) = session.rebind.as_mut() {
                let now = ctx.now();
                ctx.lanes
                    .entry(job.route_id.clone())
                    .or_default()
                    .on_failed_probe(now);
            }
            return Err(leg);
        }
    }
    record_attached(notices, session, job, leg, edits);
    Ok(())
}

pub(super) fn prepare_switch(
    session: &Session,
    job: &RebindJob,
) -> Result<cerastream_core::switching::SwitchEngine, cerastream_core::switching::SwitchError> {
    let mut switch = session.switch_engine.clone();
    if switch.state(&job.device.id).is_some() {
        switch.source_reattached(&job.device.id)?;
    } else {
        switch.add_source(&job.device.id)?;
    }
    switch.pre_rolled(&job.device.id)?;
    Ok(switch)
}

pub(super) fn record_attached(
    notices: &mut Vec<Event>,
    session: &mut Session,
    job: &RebindJob,
    leg: RealizedCaptureLeg,
    edits: &mut CameraEdits,
) {
    session.legs.push(Leg {
        id: job.device.id.clone(),
        sink_pad: leg.sink_pad,
        elements: leg.elements,
        is_capture: true,
        held_device: held_for(&job.build.leg_build(), &job.device),
        source_mode: job.source_mode,
    });
    session
        .capture_targets
        .insert(job.device.id.clone(), job.target.clone());
    session.degraded_inputs.retain(|d| d != &job.device.id);
    session.degraded_inputs.retain(|d| d != &job.route_id);
    if let Some(ctx) = session.rebind.as_mut() {
        let now = ctx.now();
        ctx.committed_at.insert(job.device.id.clone(), now);
        if job.route_id == job.device.id {
            ctx.lanes.entry(job.device.id.clone()).or_default().reset();
            ctx.capture_causes.remove(&job.device.id);
            ctx.remember(&job.device);
        } else {
            ctx.replace_route(&job.route_id, &job.device, job.build.clone());
            session.capture_targets.remove(&job.route_id);
            // Legal only in this branch: a same-id return needs the `Lost`
            // entry teardown leaves behind, and this route has moved to a
            // different id.
            if let Err(error) = session.switch_engine.remove_source(&job.route_id) {
                cerastream_core::jlog!(
                    Error,
                    "capture rebind kept '{}' in the switch engine: {error}",
                    job.route_id
                );
            }
        }
    }
    session.resume_composition(&job.device.id, edits);
    notices.push(capture_rejoined_notice(&job.device.id));
    // Standby exit is the ONE re-promotion case with no dwell (Todo 7): a
    // real camera returning while the program is on the passive standby leg
    // re-promotes IMMEDIATELY, unlike the general re-promotion dwell todo 8
    // adds elsewhere. Reuses the EXISTING promoted notice — never a second
    // notice type — naming whichever leg the ranked selector actually chose,
    // which need not be this rejoin's own device if a higher-ranked backup
    // also rejoined earlier this tick.
    if session.active == STANDBY_LEG_ID {
        session.standby_since = None;
        session.exit_standby_bitrate_floor();
        session.plan_failover(edits);
        if session.active != STANDBY_LEG_ID {
            let promoted = session.active.clone();
            notices.push(capture_promoted_notice(&promoted));
        }
    } else if session.maybe_promote_operator_active(
        &job.device,
        session
            .rebind
            .as_ref()
            .map(CaptureRebindCtx::now)
            .unwrap_or_else(Instant::now),
        edits,
    ) {
        notices.push(capture_promoted_notice(&job.device.id));
    }
}

/// One returned device's rebind, hoisted out of the engine mutex.
///
/// Everything the probe and the realize need is copied in, so the slow work
/// borrows nothing from `Inner`. `session_id` is the generation that makes the
/// commit checkable: it changes on every `start`, so an answer produced for a
/// session that has since been stopped or replaced is recognisably stale.
pub(super) struct RebindJob {
    pub(super) session_id: String,
    pub(super) device: DiscoveredDevice,
    pub(super) pipeline: gst::Pipeline,
    pub(super) target: CaptureLegTarget,
    pub(super) build: OwnedCaptureLegBuild,
    pub(super) source_mode: Option<crate::engine::capture::source_mode::SourceMode>,
    pub(super) route_id: String,
    pub(super) index: usize,
    pub(super) probe_timeout: Duration,
}

/// Undo a leg realized for a session that is no longer live: back to NULL, its
/// switch pad released, out of the pipeline. Without this a stale probe would
/// leave orphaned elements running inside a graph nobody is reading.
fn discard_realized_leg(
    pipeline: &gst::Pipeline,
    target: &CaptureLegTarget,
    leg: Option<RealizedCaptureLeg>,
    kept: &CaptureRelease,
) {
    let Some(leg) = leg else {
        return;
    };
    if let Some(peer) = leg.sink_pad.peer() {
        let _ = peer.unlink(&leg.sink_pad);
    }
    target.release_pad(&leg.sink_pad);
    for element in &leg.elements {
        kept.close(element);
        let _ = pipeline.remove(element);
    }
}

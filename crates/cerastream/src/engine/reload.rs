//! The `reload-config` handler — the idle-safe partial-update surface.
//!
//! Extracted from the engine facade so the surface can carry settings that are
//! not bitrate/SRT/audio without pushing the facade past its pure-LOC ceiling.
//! No behaviour changed in the move.
//!
//! Every field here must be safe to set while a stream is LIVE *or* idle. That
//! is the line between this and `change-config`, which transactionally replaces
//! a running session: `reload-config` either applies immediately (bitrate, audio
//! delay) or records a persistent fact the next session build reads
//! ([`ReloadConfigParams::preview_encode`]).

use std::borrow::Cow;
use std::future::Future;
use std::sync::Arc;

use cerastream_core::config::AudioBackend;
use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::FailoverRatePolicy;
use cerastream_ipc::messages::{
    clamp_audio_delay_ms_signed, BitrateControl, ReloadApplies, ReloadAudioConfig, ReloadBitrate,
    ReloadConfigParams, ReloadConfigResult, ReloadLive,
};
use cerastream_ipc::start_attempt::StartAttemptId;
use gstreamer::prelude::*;
use tokio::time::{timeout_at, Instant};

use super::bitrate_bounds::{resolve_reload_bounds, BitrateBounds};
use super::encode::{clamp_audio_delay_ms, floor_bitrate_kbps};
use super::intent::LiveField;
use super::preview_encode::config_mode_from_wire;
use super::{Engine, Inner, Session};

impl Engine {
    pub(crate) async fn reload_config_impl(
        &self,
        params: ReloadConfigParams,
    ) -> Result<ReloadConfigResult, EngineError> {
        self.reload_config_with_commit_hooks(params, || {}, std::future::ready(()))
            .await
    }

    pub(super) async fn reload_config_with_commit_hooks(
        &self,
        params: ReloadConfigParams,
        before_bitrate_commit: impl FnOnce(),
        before_backend_commit: impl Future<Output = ()> + Send + 'static,
    ) -> Result<ReloadConfigResult, EngineError> {
        let (mut result, committed) = if let Some(stream) = params.live_target() {
            #[cfg(test)]
            self.live_reload_pause().await;
            self.reload_live(stream, &params, before_bitrate_commit)?
        } else {
            self.reload_legacy(&params, before_bitrate_commit, before_backend_commit)
                .await?
        };
        // Meter work takes the meter before `inner` and outlives a dropped caller.
        // A failed ancillary write cannot turn an already committed live write
        // into an RPC refusal; omit just the meter field in that case.
        if let Some((audio, device)) = result.applied.audio.as_mut().and_then(|audio| {
            let device = audio.meter_device.clone()?;
            Some((audio, device))
        }) {
            if let Err(error) = self.set_meter_preference(device).await {
                if !committed {
                    return Err(error);
                }
                cerastream_core::jlog!(Warning, "reload-config meter preference: {error}");
                audio.meter_device = None;
            }
        }
        #[cfg(test)]
        self.live_reload_report(result.live);
        Ok(result)
    }

    async fn reload_legacy(
        &self,
        params: &ReloadConfigParams,
        before_bitrate_commit: impl FnOnce(),
        before_backend_commit: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(ReloadConfigResult, bool), EngineError> {
        let Some(backend) = requested_backend(params) else {
            return self.commit_reload(
                &mut self.inner.lock(),
                params,
                None,
                None,
                before_bitrate_commit,
            );
        };
        #[cfg(test)]
        self.pause_legacy_backend_admission().await;
        let target = {
            let mut inner = self.inner.lock();
            if Self::can_save_next_audio_backend(&inner) {
                return self.commit_reload(
                    &mut inner,
                    params,
                    None,
                    Some(backend),
                    before_bitrate_commit,
                );
            }
            // No live graph to mutate. Still reject invalid requests before
            // taking lifecycle or installing the idle backend job.
            if let Some(bitrate) = params.bitrate.as_ref() {
                plan_bitrate(&inner, bitrate)?;
            }
            inner.held_record().map(|record| record.id.clone())
        };
        let end = Instant::now() + self.change_deadlines.lock().teardown();
        // A clean rebuild gap is not idle ownership.
        let lifecycle = timeout_at(end, self.lifecycle.lock()).await.map_err(|_| {
            EngineError::Internal("idle audio backend reload admission timed out".into())
        })?;
        {
            let mut inner = self.inner.lock();
            if Self::can_save_next_audio_backend(&inner) {
                let params = legacy_controls_for(&inner, target.as_ref(), params);
                return self.commit_reload(
                    &mut inner,
                    &params,
                    None,
                    Some(backend),
                    before_bitrate_commit,
                );
            }
        }
        let mut receipt = self
            .lifecycle_jobs
            .while_open(|| Ok(self.install_idle_audio_reload(backend, before_backend_commit)))?;
        drop(lifecycle);
        timeout_at(end, async {
            let mut reap = tokio::time::interval(std::time::Duration::from_millis(2));
            loop {
                tokio::select! {
                    result = &mut receipt => return result.map_err(|_| {
                        EngineError::Internal("idle audio backend settlement lost".into())
                    })?,
                    _ = reap.tick() => self.session_retirement_tick(),
                }
            }
        })
        .await
        .map_err(|_| {
            EngineError::Internal(
                "idle audio backend apply timed out; settlement is pending".into(),
            )
        })??;
        // A Start can also win after the idle job releases, before its reply.
        let mut inner = self.inner.lock();
        let mut idle = legacy_controls_for(&inner, target.as_ref(), params).into_owned();
        idle.bitrate = None;
        let (mut result, _) =
            self.commit_reload(&mut inner, &idle, None, None, before_bitrate_commit)?;
        result.applies = Some(ReloadApplies::NextSession);
        Ok((result, true))
    }

    /// A `live_only` reload: all or nothing against the named stream, in one
    /// `inner` section with no await. It never installs an idle reload, so it never
    /// waits for the lifecycle lock. `at_audio_boundary` runs inside the section,
    /// between the bitrate and audio writes. The caller sets an applied reload's
    /// meter preference after it.
    fn reload_live(
        &self,
        stream: &StartAttemptId,
        params: &ReloadConfigParams,
        at_audio_boundary: impl FnOnce(),
    ) -> Result<(ReloadConfigResult, bool), EngineError> {
        let backend = requested_backend(params);
        let mut inner = self.inner.lock();
        if !inner.is_current_stream(stream) {
            return Ok((
                live_result(ReloadLive::NotLive, ReloadConfigParams::default()),
                false,
            ));
        }
        if inner.session.is_none() {
            // The stream still owns its Start, rebuild or retained slot: save only
            // the backend preference its restore or next Start reads.
            let Some(backend) = params.audio.as_ref().and_then(|audio| audio.backend) else {
                return Ok((
                    live_result(ReloadLive::NotLive, ReloadConfigParams::default()),
                    false,
                ));
            };
            self.cfg.lock().audio.backend = super::audio_backend::backend_from_wire(backend);
            let mut result = live_result(
                ReloadLive::NextOnly,
                ReloadConfigParams {
                    audio: Some(ReloadAudioConfig {
                        backend: Some(backend),
                        ..ReloadAudioConfig::default()
                    }),
                    ..ReloadConfigParams::default()
                },
            );
            result.applies = Some(ReloadApplies::NextSession);
            return Ok((result, true));
        }
        self.commit_reload(
            &mut inner,
            params,
            Some(ReloadLive::Applied),
            backend,
            at_audio_boundary,
        )
    }

    /// Inside one admission: resolve before the first write, then acknowledge
    /// only applied settings. The checked encoder write is the last fallible step.
    fn commit_reload(
        &self,
        inner: &mut Inner,
        params: &ReloadConfigParams,
        live: Option<ReloadLive>,
        backend: Option<AudioBackend>,
        at_boundary: impl FnOnce(),
    ) -> Result<(ReloadConfigResult, bool), EngineError> {
        let scoped = live.is_some();
        let delay = params
            .audio
            .as_ref()
            .map(|audio| live_delay(audio, scoped))
            .transpose()?
            .flatten();
        let delay_state = match (delay, inner.session.as_ref()) {
            (Some(_), Some(session)) => Some(Arc::clone(&session.audio_delay_ms)),
            _ => None,
        };
        // Serialize pad discovery and the offset update with a late network
        // audio branch reading its initial delay.
        let mut live_delay = delay_state.as_ref().map(|state| state.lock());
        let pads = match (live_delay.as_ref(), inner.session.as_ref()) {
            (Some(_), Some(session)) => {
                Some(super::audio_mix::track_delay_pads(&session.pipeline)?)
            }
            _ => None,
        };
        let plan = params
            .bitrate
            .as_ref()
            .map(|bitrate| plan_bitrate(inner, bitrate))
            .transpose()?
            .flatten();
        let after_bitrate = match (live, params.bitrate.is_some()) {
            (None, true) => {
                at_boundary();
                None
            }
            (None, false) => None,
            (Some(_), _) => Some(at_boundary),
        };
        let (bitrate_control, reason) = match params.bitrate.as_ref() {
            Some(bitrate) => commit_bitrate(inner, bitrate, plan)?,
            None => (None, None),
        };
        if let Some(hook) = after_bitrate {
            hook();
        }
        let mut committed = plan.is_some() && bitrate_control == Some(BitrateControl::Encoder);
        let mut applied = params.clone();
        if live.is_some() {
            applied.live_only = None;
            applied.stream_id = None;
            applied.srt = None;
            if bitrate_control == Some(BitrateControl::SourceFixed) {
                applied.bitrate = None;
            } else if let Some(bitrate) = applied.bitrate.as_mut() {
                bitrate.balancer = None;
            }
        }
        if let Some(delay) = delay {
            if let Some((pads, mut state)) = pads.zip(live_delay.take()) {
                for pad in pads {
                    pad.set_offset(i64::from(delay) * 1_000_000);
                }
                *state = delay;
                drop(state);
                inner.remember_live_params(LiveField::Audio, |saved| {
                    saved.audio.get_or_insert_with(Default::default).delay_ms = Some(delay);
                });
                committed = true;
            }
            if let Some(audio) = applied.audio.as_mut() {
                if scoped && audio.delay_ms_signed.is_some() {
                    audio.delay_ms_signed = inner.session.is_some().then_some(delay);
                    audio.delay_ms = None;
                } else {
                    // Keep the legacy clamped unsigned reply even when idle.
                    audio.delay_ms = u32::try_from(delay).ok();
                }
            }
        }
        if let Some(backend) = backend {
            if live.is_some() {
                self.cfg.lock().audio.backend = backend;
            } else {
                self.save_next_audio_backend(inner, backend);
            }
            committed = true;
        }
        // A live session keeps its realized preview encoder. The builder reads this.
        if let Some(mode) = params.preview_encode {
            self.cfg.lock().preview.preview_encode = config_mode_from_wire(mode);
            committed = true;
        }
        if let Some(policy) = params.failover_rate_policy {
            // Policy is effective at graph installation even in a rebuild gap.
            commit_policy(inner, policy);
            committed = true;
        }
        Ok((
            ReloadConfigResult {
                live,
                applied,
                bitrate_control,
                reason,
                applies: backend.map(|_| ReloadApplies::NextSession),
            },
            committed,
        ))
    }
}

/// An unscoped request that waited may still save preferences, not retune a successor.
fn legacy_controls_for<'a>(
    inner: &Inner,
    target: Option<&StartAttemptId>,
    params: &'a ReloadConfigParams,
) -> Cow<'a, ReloadConfigParams> {
    if inner.held_record().map(|record| &record.id) == target {
        return Cow::Borrowed(params);
    }
    let mut prefs = params.clone();
    prefs.bitrate = None;
    prefs.failover_rate_policy = None;
    if let Some(audio) = prefs.audio.as_mut() {
        audio.delay_ms = None;
    }
    Cow::Owned(prefs)
}

fn requested_backend(params: &ReloadConfigParams) -> Option<AudioBackend> {
    params
        .audio
        .as_ref()?
        .backend
        .map(super::audio_backend::backend_from_wire)
}

fn live_result(live: ReloadLive, applied: ReloadConfigParams) -> ReloadConfigResult {
    ReloadConfigResult {
        live: Some(live),
        applied,
        bitrate_control: None,
        reason: None,
        applies: None,
    }
}

fn plan_bitrate(
    inner: &Inner,
    bitrate: &ReloadBitrate,
) -> Result<Option<BitrateBounds>, EngineError> {
    resolve_reload_bounds(
        inner.session.as_ref().map(Session::configured_bounds),
        bitrate.min_bitrate,
        bitrate.max_bitrate,
    )
}

/// Apply a planned bitrate reload; a passthrough graph reports it source-fixed.
fn commit_bitrate(
    inner: &mut Inner,
    bitrate: &ReloadBitrate,
    proposed: Option<BitrateBounds>,
) -> Result<(Option<BitrateControl>, Option<String>), EngineError> {
    let source_fixed = || {
        (
            Some(BitrateControl::SourceFixed),
            Some("passthrough".to_string()),
        )
    };
    let Some(session) = inner.session.as_ref() else {
        return Ok((None, None));
    };
    let Some(encoder) = session.encoder.as_ref() else {
        return Ok(source_fixed());
    };
    // Unlike set-bitrate, a reload can raise the target immediately. Validate
    // the write before growing the ring, but grow before the encoder can emit.
    if let Some(higher) = proposed.filter(|b| b.max_kbps > session.configured_bounds().max_kbps) {
        if session.standby_saved_bounds.is_none() {
            encoder
                .check_property_writable(session.bitrate_property)
                .map_err(super::encode::property_error)?;
            session
                .egress
                .ring
                .set_max_bitrate(u64::from(higher.max_kbps) * 1_000);
        }
    }
    if let Some(bounds) = proposed {
        let live = session.bounds.clone();
        let mut writer = live.writer.lock();
        if session.standby_saved_bounds.is_none() {
            // A reload can repeat the ceiling while changing an unrelated field.
            // A rebuilt encoder can still report zero before its first tick.
            // There is no running target to preserve in that case.
            let fixed = inner.current_params.as_ref().is_some_and(|p| {
                p.bitrate.balancer == cerastream_ipc::messages::BalancerAlgorithm::Fixed
            });
            let current = session.running_target_kbps(encoder);
            let target = match bitrate.max_bitrate {
                Some(max) if fixed || current == 0 => max,
                _ => current.min(bounds.max_kbps),
            };
            let target = floor_bitrate_kbps(target, bounds.min_kbps);
            session.command_target_kbps(encoder, target, bounds.min_kbps)?;
            session.egress.set_target_kbps(target);
        }
        inner.commit_live_bounds(bounds, &mut writer);
    }
    Ok((Some(BitrateControl::Encoder), None))
}

/// Unscoped reloads echo the signed field for compatibility; only scoped
/// reloads can actuate it in preference to the unsigned field.
fn live_delay(audio: &ReloadAudioConfig, scoped: bool) -> Result<Option<i32>, EngineError> {
    match (audio.delay_ms_signed.filter(|_| scoped), audio.delay_ms) {
        (Some(signed), _) => Ok(Some(clamp_audio_delay_ms_signed(signed))),
        (None, Some(unsigned)) => signed_delay(clamp_audio_delay_ms(unsigned)).map(Some),
        (None, None) => Ok(None),
    }
}

fn signed_delay(clamped: u32) -> Result<i32, EngineError> {
    i32::try_from(clamped)
        .map_err(|error| EngineError::Internal(format!("clamped audio delay: {error}")))
}

fn commit_policy(inner: &mut Inner, policy: FailoverRatePolicy) {
    if policy == FailoverRatePolicy::Retime {
        inner.withdraw_rate_adaptation();
    }
    inner.failover_rate_policy = policy;
    if let Some(session) = inner.session.as_mut() {
        session.failover_rate_policy = policy;
    }
    if inner.session.is_some() || inner.current_record().is_some() {
        inner.remember_live_params(LiveField::Policy, |saved| {
            saved.failover_rate_policy = Some(policy)
        });
    }
    inner.rate_adapt_dwell = None;
}

/// Test seam: entered, resume, and the reply's `live` once the section ran.
#[cfg(test)]
pub(super) type LiveReloadBarrier = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<Option<cerastream_ipc::messages::ReloadLive>>,
);

#[cfg(test)]
type BackendBarrier = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(test)]
pub(super) static LEGACY_BACKEND_ADMISSION: parking_lot::Mutex<Vec<(usize, BackendBarrier)>> =
    parking_lot::Mutex::new(Vec::new());

#[cfg(test)]
impl Engine {
    async fn pause_legacy_backend_admission(&self) {
        let key = std::ptr::from_ref(self) as usize;
        let barrier = {
            let mut barriers = LEGACY_BACKEND_ADMISSION.lock();
            barriers
                .iter()
                .position(|(owner, _)| *owner == key)
                .map(|index| barriers.remove(index).1)
        };
        if let Some((entered, resume)) = barrier {
            entered.send(()).expect("backend admission observer");
            resume.await.expect("resume backend admission");
        }
    }

    async fn live_reload_pause(&self) {
        let barrier = self.live_reload_barrier.lock().take();
        if let Some((entered, resume, done)) = barrier {
            *self.live_reload_done.lock() = Some(done);
            entered.send(()).expect("live reload observer");
            resume.await.expect("resume live reload");
        }
    }

    fn live_reload_report(&self, live: Option<cerastream_ipc::messages::ReloadLive>) {
        let done = self.live_reload_done.lock().take();
        if let Some(done) = done {
            let _caller = done.send(live);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    use cerastream_core::config::Config;
    use cerastream_hal::HardwareKind;
    use cerastream_ipc::messages::ReloadBitrate;
    use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};

    use super::super::bitrate_bounds::BitrateBounds;
    use super::super::cut_burst::EncoderRequest;
    use super::super::encode::{encoder_bitrate_kbps, set_encoder_bitrate};
    use super::super::Session;
    use super::*;

    struct NoopTransport;
    impl Transport for NoopTransport {
        fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
            Ok(())
        }
        fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
            Ok(payload.len())
        }
        fn stats(&self) -> Result<TransportStats, TransportError> {
            Ok(TransportStats::default())
        }
        fn stop(&self) {}
    }

    fn engine_with_fake_session() -> Engine {
        let _ = gstreamer::init();
        let engine = Engine::new(Config::default(), HardwareKind::Generic);
        let transport: Arc<dyn Transport> = Arc::new(NoopTransport);
        engine.inner.lock().session = Some(Session::fake(transport));
        engine
    }

    fn live_bounds(engine: &Engine) -> BitrateBounds {
        engine
            .inner
            .lock()
            .session
            .as_ref()
            .map(|s| s.bounds.get())
            .expect("a fake session is installed")
    }

    fn reload_bitrate(min: Option<u32>, max: Option<u32>) -> ReloadConfigParams {
        ReloadConfigParams {
            bitrate: Some(ReloadBitrate {
                min_bitrate: min,
                max_bitrate: max,
                balancer: None,
            }),
            ..ReloadConfigParams::default()
        }
    }

    #[tokio::test]
    async fn inverted_partial_bitrate_bounds_are_rejected_before_session_mutation() {
        let engine = Engine::new(Config::default(), HardwareKind::Generic);

        assert!(matches!(
            engine
                .reload_config_impl(reload_bitrate(Some(6_000), Some(500)))
                .await,
            Err(EngineError::ParamsInvalid(_))
        ));
    }

    /// The rejection must leave the live pair exactly as it was — a reload that
    /// mutated `min` and only then discovered `max` was smaller would install the
    /// inverted range it just refused.
    #[tokio::test]
    async fn a_rejected_reload_leaves_the_live_bounds_untouched() {
        let engine = engine_with_fake_session();
        let before = live_bounds(&engine);

        assert!(matches!(
            engine
                .reload_config_impl(reload_bitrate(Some(before.max_kbps + 1), None))
                .await,
            Err(EngineError::ParamsInvalid(_))
        ));

        assert_eq!(live_bounds(&engine), before);
    }

    /// A min-only reload used to update `Session::min_kbps` and nothing else, so
    /// the running balancer kept its spawn-time floor forever. The pair the loop
    /// reads is the assertion, because the loop is the consumer that was wrong.
    #[tokio::test]
    async fn a_min_only_reload_reaches_the_live_pair_the_balancer_reads() {
        let engine = engine_with_fake_session();
        let max = live_bounds(&engine).max_kbps;

        engine
            .reload_config_impl(reload_bitrate(Some(2_500), None))
            .await
            .expect("a min-only update inside the live ceiling is accepted");

        assert_eq!(live_bounds(&engine), BitrateBounds::new(2_500, max));
    }

    #[tokio::test]
    async fn reloading_a_ceiling_cannot_raise_a_backed_off_target() {
        let engine = engine_with_fake_session();
        {
            let inner = engine.inner.lock();
            let session = inner.session.as_ref().unwrap();
            set_encoder_bitrate(
                session.encoder.as_ref().unwrap(),
                session.bitrate_property,
                session.bitrate_unit,
                1_200,
            )
            .unwrap();
            session.egress.set_target_kbps(6_000);
        }
        for max in [6_000, 4_000, 8_000] {
            engine
                .reload_config_impl(reload_bitrate(None, Some(max)))
                .await
                .unwrap();
            let inner = engine.inner.lock();
            let session = inner.session.as_ref().unwrap();
            let encoder = session.encoder.as_ref().unwrap();
            assert_eq!(
                encoder_bitrate_kbps(encoder, session.bitrate_property, session.bitrate_unit),
                1_200
            );
            assert_eq!(
                session
                    .egress
                    .target_bps
                    .load(std::sync::atomic::Ordering::Relaxed),
                1_200_000
            );
            assert_eq!(session.bounds.get().max_kbps, max);
        }

        let bus = cerastream_ipc::EventBus::new();
        let mut events = bus.subscribe();
        engine.set_bus(bus);
        engine
            .set_bitrate_impl(&cerastream_ipc::messages::SetBitrateParams { max_bitrate: 5_000 })
            .unwrap();
        assert!(matches!(
            events.try_recv().unwrap().params,
            cerastream_ipc::events::Event::Bitrate {
                current_bitrate: 1_200,
                max_bitrate: 5_000,
                ..
            }
        ));
    }

    /// A resting encoder holds a quarter of the controller's target. Starts a
    /// session whose guard rests (or holds) at a 3600 kbit/s target.
    fn engine_with_resting_encoder(holding: bool) -> Engine {
        let engine = engine_with_fake_session();
        {
            let mut inner = engine.inner.lock();
            let session = inner.session.as_mut().unwrap();
            let request = EncoderRequest::resting(
                session.encoder.clone().unwrap(),
                session.bitrate_property,
                session.bitrate_unit,
                Arc::clone(&session.bounds),
                3_600,
                holding,
            );
            request
                .command(3_600, session.bounds.get().min_kbps)
                .unwrap();
            session.encoder_request = Some(request);
            session.egress.set_target_kbps(3_600);
        }
        engine
    }

    /// The encoder's request, the transport's target, and the controller's target.
    fn rates(engine: &Engine) -> (u32, u64, Option<u32>) {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        let encoder = session.encoder.as_ref().unwrap();
        (
            encoder_bitrate_kbps(encoder, session.bitrate_property, session.bitrate_unit),
            session
                .egress
                .target_bps
                .load(std::sync::atomic::Ordering::Relaxed)
                / 1_000,
            session.encoder_request.as_ref().unwrap().target_kbps(),
        )
    }

    #[tokio::test]
    async fn commands_cap_the_controller_target_and_never_the_rest_request() {
        for holding in [false, true] {
            let engine = engine_with_resting_encoder(holding);
            assert_eq!(rates(&engine), (900, 3_600, Some(3_600)), "{holding}");
            let bus = cerastream_ipc::EventBus::new();
            let mut events = bus.subscribe();
            engine.set_bus(bus);

            // A ceiling above the running target changes neither target.
            engine
                .set_bitrate_impl(&cerastream_ipc::messages::SetBitrateParams {
                    max_bitrate: 5_000,
                })
                .unwrap();
            assert!(matches!(
                events.try_recv().unwrap().params,
                cerastream_ipc::events::Event::Bitrate {
                    current_bitrate: 3_600,
                    max_bitrate: 5_000,
                    ..
                }
            ));
            assert_eq!(rates(&engine), (900, 3_600, Some(3_600)), "{holding}");

            // A ceiling below it caps the controller's target; the encoder keeps
            // resting on a quarter of the new one.
            engine
                .set_bitrate_impl(&cerastream_ipc::messages::SetBitrateParams {
                    max_bitrate: 2_000,
                })
                .unwrap();
            assert!(matches!(
                events.try_recv().unwrap().params,
                cerastream_ipc::events::Event::Bitrate {
                    current_bitrate: 2_000,
                    max_bitrate: 2_000,
                    ..
                }
            ));
            assert_eq!(rates(&engine), (500, 2_000, Some(2_000)), "{holding}");

            // A reload of the ceiling: the same.
            engine
                .reload_config_impl(reload_bitrate(None, Some(6_000)))
                .await
                .unwrap();
            assert_eq!(rates(&engine), (500, 2_000, Some(2_000)), "{holding}");
            engine
                .reload_config_impl(reload_bitrate(None, Some(1_600)))
                .await
                .unwrap();
            assert_eq!(rates(&engine), (500, 1_600, Some(1_600)), "{holding}");
        }
    }

    #[tokio::test]
    async fn a_fixed_reload_raises_the_controller_target_and_the_encoder_keeps_resting() {
        for holding in [false, true] {
            let engine = engine_with_resting_encoder(holding);
            let params: cerastream_ipc::messages::StartParams =
                serde_json::from_value(serde_json::json!({
                    "pipeline": "auto", "input_id": "chosen", "resolution": "1920x1080",
                    "framerate": 30, "video_passthrough": "off",
                    "srt": {"host": "127.0.0.1", "port": 9000, "latency_ms": 200},
                    "bitrate": {"min_bitrate": 500, "max_bitrate": 6000, "balancer": "fixed"},
                    "audio": {"mode": "none"}
                }))
                .expect("valid intent");
            engine.inner.lock().current_params = Some(params);
            engine
                .reload_config_impl(reload_bitrate(None, Some(8_000)))
                .await
                .unwrap();
            assert_eq!(rates(&engine), (2_000, 8_000, Some(8_000)), "{holding}");
        }
    }

    #[tokio::test]
    async fn a_max_only_reload_keeps_the_live_floor() {
        let engine = engine_with_fake_session();
        let min = live_bounds(&engine).min_kbps;

        engine
            .reload_config_impl(reload_bitrate(None, Some(9_000)))
            .await
            .expect("a max-only update above the live floor is accepted");

        assert_eq!(live_bounds(&engine), BitrateBounds::new(min, 9_000));
    }

    #[tokio::test]
    async fn refused_ceiling_increase_keeps_the_original_recovery_budget() {
        let engine = engine_with_fake_session();
        let ring = {
            let mut inner = engine.inner.lock();
            let session = inner.session.as_mut().unwrap();
            session.encoder = Some(gstreamer::ElementFactory::make("queue").build().unwrap());
            session.bitrate_property = "current-level-buffers";
            Arc::clone(&session.egress.ring)
        };
        let capacity = ring.capacity_bytes();
        let result = engine
            .reload_config_impl(reload_bitrate(None, Some(12_000)))
            .await;
        assert!(
            matches!(result, Err(EngineError::Internal(message)) if message.contains("read-only"))
        );
        assert_eq!(ring.capacity_bytes(), capacity);
        assert_eq!(ring.rewind_bitrate_bps(), 6_000_000);
    }

    #[tokio::test]
    async fn standby_reload_sizes_recovery_for_the_saved_ceiling() {
        let engine = engine_with_fake_session();
        let ring = {
            let mut inner = engine.inner.lock();
            let session = inner.session.as_mut().unwrap();
            session.enter_standby_bitrate_floor();
            Arc::clone(&session.egress.ring)
        };
        let floor = live_bounds(&engine);
        engine
            .reload_config_impl(reload_bitrate(None, Some(12_000)))
            .await
            .unwrap();
        assert_eq!(live_bounds(&engine), floor);
        assert_eq!(ring.capacity_bytes(), 3_750_000);
        assert_eq!(ring.rewind_bitrate_bps(), 12_000_000);

        engine
            .reload_config_impl(reload_bitrate(None, Some(4_000)))
            .await
            .unwrap();
        assert_eq!(ring.rewind_bitrate_bps(), 4_000_000);
        assert_eq!(ring.capacity_bytes(), 3_750_000);
        assert!(engine
            .reload_config_impl(reload_bitrate(Some(16_000), Some(15_000)))
            .await
            .is_err());
        assert_eq!(ring.rewind_bitrate_bps(), 4_000_000);
        assert_eq!(ring.capacity_bytes(), 3_750_000);
    }

    #[tokio::test]
    async fn an_atomic_pair_reload_installs_both_halves_at_once() {
        let engine = engine_with_fake_session();

        engine
            .reload_config_impl(reload_bitrate(Some(3_000), Some(12_000)))
            .await
            .expect("a complete valid pair is accepted");

        assert_eq!(live_bounds(&engine), BitrateBounds::new(3_000, 12_000));
    }

    /// Pause one reload after resolution: the non-vacuity check proves it still
    /// owns `inner` there, while a concurrent partial reload proves the final pair
    /// composes instead of restoring an omitted half from a stale snapshot.
    #[test]
    fn concurrent_partial_reloads_compose_without_losing_an_omitted_bound() {
        let engine = Arc::new(engine_with_fake_session());
        let expected = BitrateBounds::new(2_500, 9_000);
        let (paused_tx, paused_rx) = mpsc::sync_channel(0);
        let (release_tx, release_rx) = mpsc::sync_channel(0);

        let min_engine = Arc::clone(&engine);
        let min_task = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(min_engine.reload_config_with_commit_hooks(
                    reload_bitrate(Some(2_500), None),
                    move || {
                        paused_tx.send(()).expect("signal the paused reload");
                        release_rx.recv().expect("release the paused reload");
                    },
                    std::future::ready(()),
                ))
        });
        paused_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("the min-only reload reaches its commit boundary");

        let guard_held_at_commit = engine.inner.try_lock().is_none();
        let (max_started_tx, max_started_rx) = mpsc::sync_channel(0);
        let max_engine = Arc::clone(&engine);
        let max_task = std::thread::spawn(move || {
            max_started_tx
                .send(())
                .expect("signal the concurrent reload");
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(max_engine.reload_config_impl(reload_bitrate(None, Some(9_000))))
        });
        max_started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("the max-only reload starts while the min-only reload is paused");

        release_tx.send(()).expect("resume the min-only reload");
        min_task
            .join()
            .expect("the min reload task does not panic")
            .expect("the min-only reload is valid");
        max_task
            .join()
            .expect("the max reload task does not panic")
            .expect("the max-only reload is valid");

        assert!(
            guard_held_at_commit,
            "bounds resolution and commit must share one inner guard"
        );
        assert_eq!(live_bounds(&engine), expected);
    }
}

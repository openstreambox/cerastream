//! Opt-in program audio: one resilient source per input, one encoder per track.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cerastream_core::config::AudioBackend;
use cerastream_core::graph::properties::CheckedPropertyExt;
use cerastream_core::graph::ElementSpec;
use cerastream_core::sources::{DeviceKind, DeviceRegistry};
use cerastream_core::switching::{DEFAULT_AUDIO_CAPS, DEFAULT_FAILOVER_TIMEOUT_MS};
use cerastream_ipc::constants::{
    AUDIO_DELAY_MAX_MS, AUDIO_GAIN_DB_MAX, AUDIO_GAIN_DB_MIN, AUDIO_MIX_MAX_INPUTS,
    AUDIO_MIX_MAX_TRACKS, AUDIO_SILENCE_INPUT_ID, AUDIO_SILENT_SOURCE_INPUT_ID,
    AUDIO_SOURCE_INPUT_ID,
};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::{
    AudioConfig, AudioInputConfig, AudioLaunch, AudioMode, StreamState,
};
use gst::prelude::*;
use gstreamer as gst;
use parking_lot::Mutex;

use super::audio::{
    build_audio_leg_chain, build_audio_leg_chain_named, build_program_audio_tail_named,
    can_reprobe, fix_program_clock, initial_audio_delay_ms, make_audio_encode_pair,
    make_silence_source, probe_program_audio, realize_audio_source, resolve_selected_audio,
    AudioSafety, AudioSourceFactory, ProgramAudioBranch, AUDIO_SILENCE_LEG_ID,
};
use super::audio_meter::mode::MeterMode;
use super::capture_resilience::StartOrigin;
use super::encode::{link, make, property_error, set_audio_delay_signed};
use super::mic_routes::BoundAudio;
use super::network::resolve_network_audio_branch;
use super::{Engine, AUDIO_DELAY_ELEMENT, PROGRAM_LEVEL_ELEMENT, PROGRAM_LEVEL_INTERVAL_NS};
use crate::audio::{resolve_audio_plan, AudioAction, AudioActuator, AudioLeg, AudioPlan};

mod fence;
mod graph;
pub(super) mod levels;
mod live;
pub(super) mod rebind;

pub(super) use fence::{Fence, Opening};
use graph::{CaptureOpen, Leg, MixGraph};

#[derive(Clone)]
pub(super) struct ProgramAudioMix {
    pub input_ids: Vec<String>,
    graph: Arc<Mutex<MixGraph>>,
    /// Serializes physical links and EOS enrollment with retirement, never the idle wait.
    routing: Arc<Mutex<()>>,
    factory: Arc<AudioSourceFactory>,
    backend: AudioBackend,
    bound: Option<Arc<BoundAudio>>,
    /// One re-bind at a time, in request order.
    rebinding: Arc<tokio::sync::Mutex<()>>,
    fence: Arc<Fence>,
    safety: AudioSafety,
    /// Steps where a test holds the next re-bind that gets there.
    #[cfg(test)]
    holds: Arc<Mutex<Vec<RebindHold>>>,
}

#[cfg(test)]
type RebindHold = (
    &'static str,
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl ProgramAudioMix {
    pub(super) fn admission(&self) -> Arc<Fence> {
        Arc::clone(&self.fence)
    }
    /// Device captures in open order, for the actuator that drives their switches.
    pub(super) fn device_branches(&self) -> Vec<(u64, Arc<Mutex<ProgramAudioBranch>>)> {
        let graph = self.graph.lock();
        let mut branches: Vec<_> = graph
            .captures
            .values()
            .filter_map(|capture| Some((capture.serial, Arc::clone(capture.branch.as_ref()?))))
            .collect();
        branches.sort_by_key(|(serial, _)| *serial);
        branches
    }

    /// Stop's first step: nothing opens from here on, and no re-bind waits on this graph.
    pub(super) fn retire(&self) {
        self.fence.retire();
        let _routing = self.routing.lock();
        let graph = self.graph.lock();
        for (key, capture) in &graph.captures {
            if !graph.reads_capture(key) {
                capture.program_eos(false);
            }
        }
    }

    /// Wait for the one open a re-bind may have under way.
    pub(super) fn wait_opened(&self) {
        self.fence.wait_opened(
            self.bound
                .as_ref()
                .is_some_and(|bound| bound.backend().is_some()),
        );
    }

    /// Close every device capture, also those a re-bind still holds. A PipeWire capture
    /// runs outside the program, so stopping that does not stop it.
    pub(super) fn close(&self, pipeline: &gst::Pipeline) {
        let (branches, live) = {
            let mut graph = self.graph.lock();
            let branches = graph.open_branches();
            let live = if pipeline.current_state() == gst::State::Null {
                // Live-opened readers belong to Stop through EOS and NULL, not
                // to the job that lost ownership of their route.
                graph.take_live_captures()
            } else {
                Vec::new()
            };
            (branches, live)
        };
        for branch in branches {
            branch.lock().release();
        }
        for capture in live {
            graph::discard(pipeline, &capture, &self.safety);
        }
    }

    /// Keeps the next re-bind waiting its turn until dropped.
    #[cfg(test)]
    pub(super) async fn hold_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.rebinding).lock_owned().await
    }

    #[cfg(test)]
    pub(super) fn fence_owners(&self) -> usize {
        Arc::strong_count(&self.fence)
    }

    /// Keeps a re-bind from touching the graph until dropped.
    #[cfg(test)]
    pub(super) fn hold_graph(&self) -> impl Drop + '_ {
        self.graph.lock()
    }

    /// Holds the next re-bind at `step` until the sender is dropped; the receiver says
    /// that it got there.
    #[cfg(test)]
    pub(super) fn hold_at(
        &self,
        step: &'static str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (reached, at_step) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        self.holds.lock().push((step, reached, held));
        (at_step, release)
    }

    #[cfg(test)]
    pub(super) fn reach(&self, step: &str) {
        let hold = {
            let mut holds = self.holds.lock();
            let index = holds.iter().position(|(held, ..)| *held == step);
            index.map(|index| holds.remove(index))
        };
        if let Some((_, reached, held)) = hold {
            let _ = reached.send(());
            let _ = held.recv_timeout(std::time::Duration::from_secs(20));
        }
    }

    #[cfg(test)]
    pub(super) fn active_ids(&self) -> Vec<String> {
        self.device_branches()
            .iter()
            .map(|(_, branch)| branch.lock().active_id())
            .collect()
    }
}

impl super::Inner {
    /// The running session and its mix, until its Stop begins.
    pub(super) fn running_mix(&self) -> Option<(&super::Session, &ProgramAudioMix)> {
        let session = self
            .session
            .as_ref()
            .filter(|_| self.state != StreamState::Stopping)?;
        Some((session, session.audio_mix.as_ref()?))
    }
}

/// What a session launched for audio, fixed when it is built (`audio_launch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SessionLaunch {
    None,
    Silence,
    /// One leg: a device id, or `embedded` for a network source's audio.
    Single(String),
    Mix,
}

/// `seq` is the start counter at commit, zero before it; no `kind` means unknown.
#[derive(Default)]
pub(super) struct LaunchReport {
    pub seq: u64,
    pub kind: Option<SessionLaunch>,
    /// The network input's own sound is lost (`network::EmbeddedSound`).
    pub embedded_silenced: Arc<AtomicBool>,
}

impl LaunchReport {
    pub(super) fn with_embedded(self, embedded_silenced: Arc<AtomicBool>) -> Self {
        Self {
            embedded_silenced,
            ..self
        }
    }
}

impl super::Session {
    /// The `session_seq` and effective audio launch `start` and `status` report.
    pub(crate) fn audio_report(&self) -> cerastream_ipc::messages::SessionAudio {
        let (audio_launch, audio_device, audio_silenced) = match &self.launch.kind {
            None => (None, None, None),
            Some(SessionLaunch::None) => (Some(AudioLaunch::None), None, None),
            Some(SessionLaunch::Silence) => (Some(AudioLaunch::Silence), None, None),
            Some(SessionLaunch::Mix) => (Some(AudioLaunch::Mix), None, None),
            Some(SessionLaunch::Single(device)) => (
                Some(AudioLaunch::Single),
                Some(device.clone()),
                match &self.audio {
                    // A branch busy rebuilding leaves the selected leg unknown, never blocks status.
                    Some(branch) => branch
                        .try_lock()
                        .map(|branch| branch.active_id() == AUDIO_SILENCE_LEG_ID),
                    None => Some(self.launch.embedded_silenced.load(Ordering::Relaxed)),
                },
            ),
        };
        cerastream_ipc::messages::SessionAudio {
            session_seq: (self.launch.seq > 0).then_some(self.launch.seq),
            audio_launch,
            audio_device,
            audio_silenced,
        }
    }
}

/// Whether this input reads a network source's embedded audio, or is a Source leg a later
/// re-bind may put (back) on it.
pub(super) fn may_read_embedded(input: &AudioInputConfig) -> bool {
    [input.input_id.as_str(), capture_key(input)].contains(&"embedded")
        || [AUDIO_SOURCE_INPUT_ID, AUDIO_SILENT_SOURCE_INPUT_ID].contains(&input.input_id.as_str())
}

/// What an input captures: `silence`, `embedded` or a device id. Its leg keeps `input_id`.
pub(super) fn capture_key(input: &AudioInputConfig) -> &str {
    if input.silent == Some(true) {
        return AUDIO_SILENCE_INPUT_ID;
    }
    input.device.as_deref().unwrap_or(&input.input_id)
}

fn track_name(base: &str, track: u8) -> String {
    if track == 1 {
        base.to_string()
    } else {
        format!("{base}_{track}")
    }
}

fn element(pipeline: &gst::Pipeline, name: &str) -> Result<gst::Element, EngineError> {
    pipeline
        .by_name(name)
        .ok_or_else(|| EngineError::Internal(format!("active mix is missing {name}")))
}

/// Card recovery for one input: `None` when the input cannot be recovered,
/// otherwise the returned node target and the remaining open budget.
pub(super) type AudioRecovery<'a> =
    dyn Fn(&str) -> Option<Result<(String, Duration), EngineError>> + 'a;

/// Open one input source for its target, with any remaining recovery budget.
pub(super) type AudioOpen =
    dyn Fn(&ElementSpec, &str, Option<Duration>) -> Result<gst::Element, EngineError> + Send + Sync;

pub(super) struct ProgramAudioBuild<'a> {
    pub pipeline: &'a gst::Pipeline,
    pub mux: &'a gst::Element,
    pub audio: Option<&'a AudioConfig>,
    pub is_network: bool,
    pub backend: AudioBackend,
    pub origin: StartOrigin,
    pub bound: Option<&'a Arc<BoundAudio>>,
    pub safety: &'a AudioSafety,
}

pub(super) struct SessionAudio {
    pub legacy: Option<Arc<Mutex<ProgramAudioBranch>>>,
    pub mix: Option<ProgramAudioMix>,
    pub launch: LaunchReport,
    pub mic_release: Option<Arc<super::mic_routes::CaptureRelease>>,
}

pub(super) struct MixBuild<'a> {
    pub pipeline: &'a gst::Pipeline,
    pub mux: &'a gst::Element,
    pub audio: &'a AudioConfig,
    pub is_network: bool,
    pub backend: AudioBackend,
    pub origin: StartOrigin,
    /// Inputs whose card re-probe returned a node; only these bypass the listing check.
    pub recovered: &'a BTreeSet<String>,
}

pub(super) fn available_with(has_factory: impl Fn(&str) -> bool) -> bool {
    has_factory("audiomixer") && has_factory("volume")
}

pub(super) fn available() -> bool {
    gst::init().is_ok() && available_with(|factory| gst::ElementFactory::find(factory).is_some())
}

pub(super) fn mix_meter_mode(audio: Option<&AudioConfig>) -> Option<MeterMode> {
    let inputs = audio?
        .inputs
        .as_deref()
        .filter(|inputs| !inputs.is_empty())?;
    // The first input that captures something holds the program meter.
    let primary = inputs
        .iter()
        .map(capture_key)
        .find(|key| *key != AUDIO_SILENCE_INPUT_ID);
    Some(match primary {
        Some(device) if device != "embedded" => MeterMode::Device(device.to_string()),
        _ => MeterMode::ProgramAudio,
    })
}

fn invalid(token: &str) -> EngineError {
    EngineError::ParamsInvalid(format!("{token}: invalid audio mix configuration"))
}

pub(super) fn validate(audio: Option<&AudioConfig>, is_network: bool) -> Result<(), EngineError> {
    let Some(audio) = audio else { return Ok(()) };
    let Some(inputs) = audio.inputs.as_ref() else {
        return Ok(());
    };
    if inputs.is_empty() {
        return Err(invalid("audio-mix-empty"));
    }
    if inputs.len() > usize::from(AUDIO_MIX_MAX_INPUTS) {
        return Err(invalid("audio-mix-too-many-inputs"));
    }
    if audio.device.is_some() {
        return Err(invalid("audio-mix-with-device"));
    }
    if audio.mode == Some(AudioMode::None) {
        return Err(invalid("audio-mix-with-mode-none"));
    }
    let mut ids = BTreeSet::new();
    let mut tracks = BTreeSet::new();
    for input in inputs {
        if !ids.insert(&input.input_id) {
            return Err(invalid("audio-mix-duplicate-input"));
        }
        if input.silent == Some(true) && input.device.is_some() {
            return Err(invalid("audio-mix-silent-with-device"));
        }
        if capture_key(input) == "embedded" && !is_network {
            return Err(invalid("audio-mix-embedded-without-network-source"));
        }
        let mut assigned = BTreeSet::new();
        if input.tracks.is_empty()
            || input.tracks.iter().any(|&track| {
                !(1..=AUDIO_MIX_MAX_TRACKS).contains(&track) || !assigned.insert(track)
            })
        {
            return Err(invalid("audio-tracks-invalid"));
        }
        tracks.extend(assigned);
        let gain = input.gain_db.unwrap_or(0.0);
        if !gain.is_finite() || !(AUDIO_GAIN_DB_MIN..=AUDIO_GAIN_DB_MAX).contains(&gain) {
            return Err(invalid("audio-gain-range"));
        }
        if input.delay_ms.unwrap_or(0) > AUDIO_DELAY_MAX_MS {
            return Err(invalid("audio-delay-range"));
        }
    }
    if !tracks
        .iter()
        .copied()
        .eq(1..=u8::try_from(tracks.len()).map_err(|_| invalid("audio-tracks-gap"))?)
    {
        return Err(invalid("audio-tracks-gap"));
    }
    Ok(())
}

pub(super) fn validate_devices(
    audio: Option<&AudioConfig>,
    registry: &DeviceRegistry,
    origin: StartOrigin,
    admitted: &dyn Fn(&str) -> bool,
) -> Result<(), EngineError> {
    if origin == StartOrigin::Operator {
        for input in audio
            .and_then(|audio| audio.inputs.as_deref())
            .unwrap_or_default()
        {
            let key = capture_key(input);
            if key != "embedded"
                && input.silent != Some(true)
                && !registry
                    .list()
                    .iter()
                    .any(|device| device.kind == DeviceKind::Audio && device.id == key)
                && !admitted(key)
            {
                return Err(EngineError::AudioDeviceNotFound(key.to_string()));
            }
        }
    }
    Ok(())
}

impl Engine {
    pub(super) fn build_session_audio(
        &self,
        build: ProgramAudioBuild<'_>,
    ) -> Result<SessionAudio, EngineError> {
        let backend = build.backend;
        let registry = &self.device_registry;
        let safety = build.safety.clone();
        self.build_session_audio_with(
            build,
            &|input_id| {
                can_reprobe(input_id).then(|| {
                    resolve_selected_audio(backend, input_id, registry)
                        .map(|(resolved, remaining)| (resolved.target().to_string(), remaining))
                })
            },
            Arc::new(move |spec, target, budget| {
                probe_program_audio(backend, target, budget, &safety)?;
                realize_audio_source(spec)
            }),
        )
    }

    pub(super) fn build_session_audio_with(
        &self,
        build: ProgramAudioBuild<'_>,
        recover: &AudioRecovery<'_>,
        open: Arc<AudioOpen>,
    ) -> Result<SessionAudio, EngineError> {
        let Some(audio) = build.audio.filter(|audio| audio.inputs.is_some()) else {
            let (legacy, active) = self.build_single_program_audio(&build)?;
            let plan = resolve_audio_plan(
                build.audio.and_then(|audio| audio.mode),
                build.audio.and_then(|audio| audio.device.as_deref()),
                build.is_network,
            );
            let launch = match (&legacy, active.as_deref()) {
                (Some(branch), _) => SessionLaunch::Single(branch.lock().device().to_string()),
                (None, Some(AUDIO_SILENCE_LEG_ID)) => SessionLaunch::Silence,
                (None, None) if plan == Ok(AudioPlan::NetworkEmbedded) => {
                    SessionLaunch::Single("embedded".to_string())
                }
                _ => SessionLaunch::None,
            };
            return Ok(SessionAudio {
                legacy,
                mix: None,
                mic_release: build.bound.and_then(|plan| plan.capture_owner()),
                launch: LaunchReport {
                    kind: Some(launch),
                    ..LaunchReport::default()
                },
            });
        };
        validate(Some(audio), build.is_network)?;
        let backend = build.backend;
        // Missing kernel-backed inputs need a node before the pure mix builder
        // can resolve them. Keep the registry unlocked throughout recovery.
        // A failed or unproductive recovery leaves the input on today's path.
        let mut recovery_deadlines = BTreeMap::new();
        let mut recovered = BTreeSet::new();
        if backend == AudioBackend::Pipewire && build.bound.is_none() {
            for input in audio.inputs.as_deref().unwrap_or_default() {
                let key = capture_key(input);
                let missing = key != "embedded"
                    && input.silent != Some(true)
                    && self.device_registry_guard().pipewire_target(key).is_none();
                if missing {
                    build.safety.admit()?;
                    if let Some(Ok((target, remaining))) = recover(key) {
                        recovery_deadlines.insert(target, Instant::now() + remaining);
                        recovered.insert(key.to_string());
                    }
                }
            }
        }
        let recovery_deadlines = Mutex::new(recovery_deadlines);
        let factory = Arc::new(move |spec: &ElementSpec| {
            let target = spec
                .prop_value(match backend {
                    AudioBackend::Alsa => "device",
                    AudioBackend::Pipewire => "target-object",
                })
                .ok_or_else(|| EngineError::Internal("audio source has no target".into()))?;
            let budget = recovery_deadlines
                .lock()
                .remove(target)
                .map(|deadline| deadline.saturating_duration_since(Instant::now()));
            open(spec, target, budget)
        });
        let mix = build_program_mix(
            MixBuild {
                pipeline: build.pipeline,
                mux: build.mux,
                audio,
                is_network: build.is_network,
                backend,
                origin: build.origin,
                recovered: &recovered,
            },
            &self.device_registry,
            factory,
            build.bound,
            build.safety.clone(),
        )?;
        Ok(SessionAudio {
            legacy: None,
            mix: Some(mix),
            mic_release: build.bound.and_then(|plan| plan.capture_owner()),
            launch: LaunchReport {
                kind: Some(SessionLaunch::Mix),
                ..LaunchReport::default()
            },
        })
    }
}

#[cfg(test)]
pub(super) fn build_program_mix_with_factory(
    build: MixBuild<'_>,
    registry: &std::sync::Mutex<DeviceRegistry>,
    factory: Arc<AudioSourceFactory>,
) -> Result<ProgramAudioMix, EngineError> {
    build_program_mix(build, registry, factory, None, AudioSafety::default())
}

fn build_program_mix(
    build: MixBuild<'_>,
    registry: &std::sync::Mutex<DeviceRegistry>,
    factory: Arc<AudioSourceFactory>,
    bound: Option<&Arc<BoundAudio>>,
    safety: AudioSafety,
) -> Result<ProgramAudioMix, EngineError> {
    let inputs = build
        .audio
        .inputs
        .as_deref()
        .ok_or_else(|| invalid("audio-mix-empty"))?;
    validate_devices(
        Some(build.audio),
        &registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        build.origin,
        &|input_id| {
            build.recovered.contains(input_id) || bound.is_some_and(|plan| plan.contains(input_id))
        },
    )?;
    if !available() {
        return Err(invalid("audio-mix-unsupported"));
    }
    fix_program_clock(build.pipeline, build.backend);
    let track_count = inputs
        .iter()
        .flat_map(|input| &input.tracks)
        .copied()
        .max()
        .unwrap_or(0);
    let queue_ns = u64::from(
        inputs
            .iter()
            .filter_map(|input| input.delay_ms)
            .max()
            .unwrap_or(0)
            + 1000,
    ) * 1_000_000;
    let mut mixers = Vec::new();
    let branch = resolve_network_audio_branch(Some(build.audio));
    for track in 1..=track_count {
        let mixer = named("audiomixer", &format!("a_mix_{track}"))?;
        // A live delay segment must not also release a hidden timestamp discontinuity.
        mixer
            .set_property_checked("discont-wait", 0u64)
            .map_err(property_error)?;
        let caps = named("capsfilter", &format!("a_mix_caps_{track}"))?;
        set_caps(&caps)?;
        build
            .pipeline
            .add_many([&mixer, &caps])
            .map_err(|e| EngineError::Internal(e.to_string()))?;
        link(&mixer, &caps)?;
        let (encoder, parser) = make_audio_encode_pair(&branch)?;
        build_program_audio_tail_named(
            build.pipeline,
            build.mux,
            &caps,
            &encoder,
            &parser,
            &track_name(PROGRAM_LEVEL_ELEMENT, track),
            &track_name(AUDIO_DELAY_ELEMENT, track),
        )?;
        mixers.push(mixer);
    }
    let mut graph = MixGraph::default();
    let mut input_ids = Vec::with_capacity(inputs.len());
    let open = CaptureOpen {
        pipeline: build.pipeline,
        backend: build.backend,
        origin: build.origin,
        factory: &factory,
        bound: bound.map(Arc::as_ref),
        safety: &safety,
    };
    for (index, input) in inputs.iter().enumerate() {
        input_ids.push(input.input_id.clone());
        let key = capture_key(input).to_string();
        if !graph.captures.contains_key(&key) {
            let capture = open.capture(&key, graph.next_serial, registry, true)?;
            graph.next_serial += 1;
            graph.insert(key.clone(), capture);
        }
        let volume = named("volume", &format!("a_in_vol_{index}"))?;
        volume
            .set_property_checked("volume", 10.0f64.powf(input.gain_db.unwrap_or(0.0) / 20.0))
            .map_err(property_error)?;
        volume
            .set_property_checked("mute", input.mute.unwrap_or(false))
            .map_err(property_error)?;
        let level = named("level", &format!("a_in_level_{index}"))?;
        level
            .set_property_checked("post-messages", true)
            .map_err(property_error)?;
        level
            .set_property_checked("interval", PROGRAM_LEVEL_INTERVAL_NS)
            .map_err(property_error)?;
        let delay = named("identity", &format!("a_in_delay_{index}"))?;
        // Serialized, the query would hold a joining capture's thread behind all the audio
        // this delay holds back.
        delay
            .set_property_checked("drop-allocation", true)
            .map_err(property_error)?;
        source_pad(&delay)?.set_offset(i64::from(input.delay_ms.unwrap_or(0)) * 1_000_000);
        let tee = named("tee", &format!("a_in_tee_{index}"))?;
        build
            .pipeline
            .add_many([&volume, &level, &delay, &tee])
            .map_err(|e| EngineError::Internal(e.to_string()))?;
        for (from, to) in [(&volume, &level), (&level, &delay), (&delay, &tee)] {
            link(from, to)?;
        }
        let upstream = graph
            .captures
            .get(&key)
            .ok_or_else(|| EngineError::Internal("audio mix capture is missing".into()))?
            .branch_to(&volume)?;
        for &track in &input.tracks {
            let queue = named("queue", &format!("a_in_queue_{index}_{track}"))?;
            queue
                .set_property_checked("max-size-time", queue_ns)
                .map_err(property_error)?;
            queue
                .set_property_checked("max-size-buffers", 0u32)
                .map_err(property_error)?;
            queue
                .set_property_checked("max-size-bytes", 0u32)
                .map_err(property_error)?;
            build
                .pipeline
                .add(&queue)
                .map_err(|e| EngineError::Internal(e.to_string()))?;
            link(&tee, &queue)?;
            link(&queue, &mixers[usize::from(track - 1)])?;
        }
        graph.legs.push(Leg::new(
            &input.input_id,
            key,
            &input.tracks,
            upstream,
            &volume,
            source_pad(&delay)?,
            &tee,
        )?);
    }
    let embedded = build.is_network && inputs.iter().any(may_read_embedded);
    if embedded && !graph.captures.contains_key("embedded") {
        let capture = open.capture("embedded", graph.next_serial, registry, true)?;
        graph.next_serial += 1;
        graph.insert("embedded".to_string(), capture);
    }
    for (leg, track) in graph::suppressed(&graph.legs, None) {
        graph::mixer_pad(build.pipeline, leg, track)?
            .set_property_checked("mute", true)
            .map_err(property_error)?;
    }
    set_audio_delay_signed(build.pipeline, initial_audio_delay_ms(Some(build.audio)))?;
    graph.first_live_serial = graph.next_serial;
    Ok(ProgramAudioMix {
        input_ids,
        graph: Arc::new(Mutex::new(graph)),
        routing: Arc::default(),
        factory,
        backend: build.backend,
        bound: bound.cloned(),
        rebinding: Arc::default(),
        fence: Arc::default(),
        safety,
        #[cfg(test)]
        holds: Arc::default(),
    })
}

fn named(factory: &str, name: &str) -> Result<gst::Element, EngineError> {
    let element = make(factory)?;
    element
        .set_property_checked("name", name)
        .map_err(property_error)?;
    Ok(element)
}

fn set_caps(filter: &gst::Element) -> Result<(), EngineError> {
    let caps: gst::Caps = DEFAULT_AUDIO_CAPS
        .parse()
        .map_err(|e| EngineError::Internal(format!("audio mix caps: {e}")))?;
    filter
        .set_property_checked("caps", caps)
        .map_err(property_error)
}

fn source_pad(element: &gst::Element) -> Result<gst::Pad, EngineError> {
    element
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal(format!("{} has no source pad", element.name())))
}

fn build_embedded_switch(pipeline: &gst::Pipeline) -> Result<gst::Element, EngineError> {
    let switch = named("fallbackswitch", "a_in_embedded_switch")?;
    switch
        .set_property_checked("auto-switch", true)
        .map_err(property_error)?;
    switch
        .set_property_checked("timeout", DEFAULT_FAILOVER_TIMEOUT_MS * 1_000_000)
        .map_err(property_error)?;
    pipeline
        .add(&switch)
        .map_err(|e| EngineError::Internal(e.to_string()))?;
    let (_, embedded_pad) =
        build_audio_leg_chain_named(pipeline, &switch, 0, Some("a_in_embedded_head"))?;
    super::capture_eos::contain(&embedded_pad, |_| {});
    let silence = make_silence_source(pipeline)?;
    pipeline
        .add(&silence)
        .map_err(|e| EngineError::Internal(e.to_string()))?;
    let (silence_head, silence_pad) = build_audio_leg_chain(pipeline, &switch, 1)?;
    link(&silence, &silence_head)?;
    switch
        .set_property_checked("active-pad", silence_pad)
        .map_err(property_error)?;
    Ok(switch)
}

/// Where a network source's embedded sound enters a mix that reads it.
pub(super) fn embedded_mix_head(pipeline: &gst::Pipeline) -> Option<Result<gst::Pad, EngineError>> {
    pipeline.by_name("a_in_embedded_switch")?;
    let sink = element(pipeline, "a_in_embedded_head").and_then(|head| {
        head.static_pad("sink")
            .ok_or_else(|| EngineError::Internal("embedded audio mix head has no sink".into()))
    });
    Some(sink)
}

pub(super) fn set_track_delays(pipeline: &gst::Pipeline, offset: i64) -> Result<(), EngineError> {
    for pad in track_delay_pads(pipeline)? {
        pad.set_offset(offset);
    }
    Ok(())
}

pub(super) fn track_delay_pads(pipeline: &gst::Pipeline) -> Result<Vec<gst::Pad>, EngineError> {
    let mut pads = Vec::new();
    for track in 1..=AUDIO_MIX_MAX_TRACKS {
        if let Some(delay) = pipeline.by_name(&track_name(AUDIO_DELAY_ELEMENT, track)) {
            pads.push(source_pad(&delay)?);
        }
    }
    Ok(pads)
}

pub(super) fn mix_actuator_loop(
    mix: ProgramAudioMix,
    registry: Arc<std::sync::Mutex<DeviceRegistry>>,
    stop: Arc<AtomicBool>,
) {
    let started = Instant::now();
    // Keyed by capture serial: a re-bind opens and releases captures while this runs.
    let mut actuators: BTreeMap<u64, AudioActuator> = BTreeMap::new();
    while !stop.load(Ordering::Relaxed) {
        thread::sleep(std::time::Duration::from_millis(250));
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let branches = mix.device_branches();
        actuators.retain(|serial, _| branches.iter().any(|(live, _)| live == serial));
        for (serial, branch) in &branches {
            let actuator = actuators.entry(*serial).or_default();
            let (healthy, present) = {
                let registry = registry
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut branch = branch.lock();
                (
                    branch.observed_healthy(&registry),
                    branch.device_present(&registry),
                )
            };
            let mut branch = branch.lock();
            let now_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let result = match actuator.poll(healthy, now_ms) {
                AudioAction::None => Ok(()),
                AudioAction::SelectSilence => branch.select(AudioLeg::Silence),
                AudioAction::SelectDevice => branch.select(AudioLeg::Device),
                AudioAction::RebuildDevice => {
                    if present {
                        if let Err(error) = branch.rebuild() {
                            branch.report_rebuild_failure(&error, Instant::now());
                        }
                    }
                    Ok(())
                }
            };
            if let Err(error) = result {
                cerastream_core::jlog!(Error, "audio mix automatic switch refused: {error}");
            }
        }
    }
}

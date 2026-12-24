//! Program audio branch (device<->silence switch), audio-leg assembly, and the
//! health actuator loop, extracted from the engine facade (E5, no behavior change).
//!
//! The device-open pre-flight — the bounded ALSA probe and the typed
//! `audio-device-unavailable:` failure it produces — lives in [`preflight`]: it runs
//! before any program pipeline exists and shares no state with the three concerns
//! above, so it is re-exported here rather than written here.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::encode::property_error;
use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;

use cerastream_core::config::AudioBackend;
use cerastream_core::graph::{properties::apply_properties, AudioCodec, ElementSpec};
use cerastream_core::sources::{spec::audio_capture_source, AlsaPcmSpec, DeviceRegistry};
use cerastream_core::switching::{DEFAULT_AUDIO_CAPS, DEFAULT_FAILOVER_TIMEOUT_MS};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::{clamp_audio_delay_ms_signed, AudioConfig};

use crate::audio::{AudioAction, AudioActuator, AudioLeg};

mod delay_queue;
#[cfg(test)]
#[path = "audio/drift_tests.rs"]
mod drift_tests;
mod preflight;
mod source_watch;
mod target;

use source_watch::{Delivery, SourceWatch};

use super::audio_bridge::{attach_capture, fix_clock, program_source as pipewire_program_source};
use super::encode::{link, make, make_from_spec, set_audio_delay_signed};
use super::mic_routes::CaptureRelease;
use super::network::NetworkAudioBranch;
use super::{AUDIO_DELAY_ELEMENT, PROGRAM_LEVEL_ELEMENT, PROGRAM_LEVEL_INTERVAL_NS};

pub(super) use preflight::probe_program_audio;
pub(super) use preflight::probe_verified_audio;
pub(crate) use preflight::{audio_device_unavailable, can_reprobe, resolve_selected_audio};
#[cfg(test)]
pub(crate) use preflight::{resolve_with_reprobe, Reprobe};
pub(super) use target::AudioSafety;
pub(crate) use target::{resolve_audio_device, ResolvedAudioDevice};

/// Switch-pad id of the silence companion leg (`switch-audio` targets it, and the
/// actuator names it on failover).
pub(crate) const AUDIO_SILENCE_LEG_ID: &str = "silence";

pub(super) fn initial_audio_delay_ms(audio: Option<&AudioConfig>) -> i32 {
    clamp_audio_delay_ms_signed(audio.and_then(|audio| audio.delay_ms).unwrap_or(0))
}

const OPAQUE_REBUILD_LOG_INTERVAL: Duration = Duration::from_secs(30);
pub(super) const PIPEWIRE_BRIDGE_OPEN_TIMEOUT: Duration = Duration::from_secs(3);
const PIPEWIRE_BRIDGE_CHANNEL: &str = "cerastream-program-audio";
/// Longer than any silence buffer the companion may still have on its way out of the
/// switch when the device is selected again.
const COMPANION_TAIL_NS: u64 = 100_000_000;

pub(super) type AudioSourceFactory =
    dyn Fn(&ElementSpec) -> Result<gst::Element, EngineError> + Send + Sync;

pub(super) struct DeviceAudioAttach<'a> {
    pub(super) device_id: &'a str,
    pub(super) device: &'a ResolvedAudioDevice,
    pub(super) branch: &'a NetworkAudioBranch,
    pub(super) delay_ms: i32,
}

pub(super) fn realize_audio_source(spec: &ElementSpec) -> Result<gst::Element, EngineError> {
    let source = make_from_spec(spec)?;
    apply_properties(&source, spec).map_err(|error| {
        EngineError::Internal(format!("configure program audio source: {error}"))
    })?;
    Ok(source)
}

pub(super) fn program_audio_source_spec(backend: AudioBackend, selection: &str) -> ElementSpec {
    let spec = audio_capture_source(backend, selection);
    match backend {
        AudioBackend::Alsa => spec
            .prop("provide-clock", "false")
            .prop("slave-method", "none"),
        AudioBackend::Pipewire => spec,
    }
}

#[derive(Default)]
struct FailureLogLimiter {
    last: Option<Instant>,
}

impl FailureLogLimiter {
    fn should_emit(&mut self, now: Instant) -> bool {
        if self
            .last
            .is_some_and(|last| now.saturating_duration_since(last) < OPAQUE_REBUILD_LOG_INTERVAL)
        {
            return false;
        }
        self.last = Some(now);
        true
    }
}

/// A device⇄silence audio `fallbackswitch` branch owned by the PROGRAM pipeline
/// and feeding an `mpegtsmux` request pad. The health actuator reads the device
/// leg's `is-healthy`, drives `active-pad`, and rebuilds the selected backend
/// source in place on a starve.
pub(crate) struct ProgramAudioBranch {
    /// Where this branch's elements live: the program itself, or a mix capture's own bin.
    container: gst::Bin,
    switch: gst::Element,
    device_id: String,
    device: ResolvedAudioDevice,
    device_pad: gst::Pad,
    silence_pad: gst::Pad,
    device_head: gst::Element,
    source_spec: ElementSpec,
    source: gst::Element,
    capture_bridge: Option<gst::Pipeline>,
    source_factory: Arc<AudioSourceFactory>,
    active: AudioLeg,
    rebuild_failure_log: Option<FailureLogLimiter>,
    availability: AudioDeviceAvailability,
    delivery: Arc<Delivery>,
    source_watch: SourceWatch,
    /// Running time from which the output carries only the device, or `u64::MAX` while it
    /// carries the silence companion.
    device_since: Arc<AtomicU64>,
    /// Set once a mix re-bind or Stop closes this capture; later actuator ticks leave it
    /// closed.
    released: bool,
}

#[derive(Default)]
struct AudioDeviceAvailability {
    rebuild_required: bool,
    delivery_floor: Option<u64>,
}

struct BlockedPad {
    pad: gst::Pad,
    probe: Option<gst::PadProbeId>,
}

impl BlockedPad {
    fn install(pad: gst::Pad) -> Result<Self, EngineError> {
        let probe = pad
            .add_probe(gst::PadProbeType::IDLE, |_, _| gst::PadProbeReturn::Ok)
            .ok_or_else(|| EngineError::Internal("block audio device leg for rebuild".into()))?;
        Ok(Self {
            pad,
            probe: Some(probe),
        })
    }
}

impl Drop for BlockedPad {
    fn drop(&mut self) {
        if let Some(probe) = self.probe.take() {
            self.pad.remove_probe(probe);
        }
    }
}

impl AudioDeviceAvailability {
    fn health(&mut self, present: bool, pad_healthy: bool, delivered_buffers: u64) -> bool {
        if !present {
            self.rebuild_required = true;
            return false;
        }
        let delivered_since_rebuild = self
            .delivery_floor
            .is_none_or(|floor| delivered_buffers != floor);
        !self.rebuild_required && delivered_since_rebuild && pad_healthy
    }

    fn note_rebuilt(&mut self, delivered_buffers: u64) {
        self.rebuild_required = false;
        self.delivery_floor = Some(delivered_buffers);
    }
}

impl ProgramAudioBranch {
    /// The `fallbackswitch` verdict for the device leg — the actuator's health
    /// input.
    fn device_healthy(&self) -> bool {
        self.device_pad.property::<bool>("is-healthy")
    }

    pub(super) fn device_present(&self, registry: &DeviceRegistry) -> bool {
        if self.device.release().is_some() {
            // The roster can contradict the binding, but never supply a replacement.
            return self.device.roster_agrees(registry);
        }
        match self.device.backend() {
            AudioBackend::Alsa => match AlsaPcmSpec::classify(self.device.selection()) {
                AlsaPcmSpec::Card { card_id, .. } => registry.list().iter().any(|device| {
                    device
                        .alsa_card_id
                        .as_deref()
                        .is_some_and(|candidate| candidate == card_id)
                }),
                AlsaPcmSpec::Opaque(_) => true,
            },
            AudioBackend::Pipewire => registry.pipewire_target(self.device.selection()).is_some(),
        }
    }

    pub(super) fn observed_healthy(&mut self, registry: &DeviceRegistry) -> bool {
        let present = self.device_present(registry);
        if self.device.backend() == AudioBackend::Pipewire {
            if let Some(target) = self.device.refresh_roster_target(registry) {
                self.source_spec = program_audio_source_spec(AudioBackend::Pipewire, target);
                self.availability.rebuild_required = true;
            }
            if let Some(bus) = self.capture_bridge.as_ref().and_then(|bridge| bridge.bus()) {
                while let Some(message) = bus.pop() {
                    if matches!(
                        message.view(),
                        gst::MessageView::Error(_) | gst::MessageView::Eos(_)
                    ) {
                        self.availability.rebuild_required = true;
                    }
                }
            }
        }
        let stopped = self.capture_bridge.is_some()
            && self
                .source_watch
                .stopped(self.device.target(), &self.delivery, Instant::now());
        let healthy =
            self.availability
                .health(present, self.device_healthy(), self.delivery.buffers());
        healthy && !stopped
    }

    /// Point `active-pad` at `leg` and record it (so reporting/`switch-audio`
    /// agree with the actuator).
    pub(super) fn select(&mut self, leg: AudioLeg) -> Result<(), EngineError> {
        if self.released {
            return Ok(());
        }
        let pad = match leg {
            AudioLeg::Device => &self.device_pad,
            AudioLeg::Silence => {
                self.device_since.store(u64::MAX, Ordering::Release);
                &self.silence_pad
            }
        };
        self.switch
            .set_property_checked("active-pad", pad)
            .map_err(property_error)?;
        if leg == AudioLeg::Device && self.active != leg {
            let now = self
                .container
                .current_running_time()
                .unwrap_or_default()
                .nseconds();
            self.device_since
                .store(now + COMPANION_TAIL_NS, Ordering::Release);
        }
        self.active = leg;
        Ok(())
    }

    /// When the output last became the device's alone, readable while the branch is busy.
    pub(super) fn device_since(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.device_since)
    }

    /// The operator device selection this branch opened (`hw:CARD=…`).
    pub(crate) fn device(&self) -> &str {
        self.device.selection()
    }

    /// The wire id of the currently active leg (device id or `silence`).
    pub(crate) fn active_id(&self) -> String {
        match self.active {
            AudioLeg::Device => self.device_id.clone(),
            AudioLeg::Silence => AUDIO_SILENCE_LEG_ID.to_string(),
        }
    }

    /// Manually point the switch at a leg named by `id` (the device id or
    /// `silence`) — the `switch-audio` path.
    pub(crate) fn set_active_by_id(&mut self, id: &str) -> Result<String, EngineError> {
        let leg = if id == self.device_id {
            AudioLeg::Device
        } else if id == AUDIO_SILENCE_LEG_ID {
            AudioLeg::Silence
        } else {
            return Err(EngineError::AudioDeviceNotFound(id.to_string()));
        };
        self.select(leg)?;
        Ok(self.active_id())
    }

    /// Recreate the backend source, re-link it into the leg head, and sync its
    /// state — the explicit recovery a starved/errored source cannot do itself.
    pub(super) fn rebuild(&mut self) -> Result<(), EngineError> {
        if self.released {
            return Ok(());
        }
        if self.device.backend() == AudioBackend::Pipewire {
            return self.rebuild_pipewire_bridge();
        }
        let device_head_sink = self
            .device_head
            .static_pad("sink")
            .ok_or_else(|| EngineError::Internal("audio device leg head has no sink pad".into()))?;
        let _blocked_device_leg = BlockedPad::install(device_head_sink)?;
        close_capture(&self.source, self.device.release(), &self.device.safety)?;
        let _ = self.container.remove(&self.source);
        self.device.safety.admit()?;
        let raw = (self.source_factory)(&self.source_spec)?;
        let held = self.device.release().map(|release| release.guard(&raw));
        let src = super::alsa_drift::source(raw)?;
        let wrapped = self.device.release().map(|release| release.guard(&src));
        self.container
            .add(&src)
            .map_err(|e| EngineError::Internal(format!("re-add audio source: {e}")))?;
        link(&src, &self.device_head)?;
        let safety = self.device.safety.clone();
        let synced = if let Some(release) = self.device.release() {
            release.transition(&src, PIPEWIRE_BRIDGE_OPEN_TIMEOUT, move |src| {
                safety.admit().is_ok() && src.sync_state_with_parent().is_ok()
            }) == Some(true)
        } else {
            safety.admit().is_ok() && src.sync_state_with_parent().is_ok()
        };
        if !synced {
            let _ = close_capture(&src, self.device.release(), &self.device.safety);
            let _ = self.container.remove(&src);
            return Err(EngineError::Internal("sync rebuilt audio source".into()));
        }
        for guard in [held, wrapped].into_iter().flatten() {
            guard.transfer();
        }
        self.source = src;
        self.availability.note_rebuilt(self.delivery.buffers());
        Ok(())
    }

    fn rebuild_pipewire_bridge(&mut self) -> Result<(), EngineError> {
        if self.capture_bridge.is_some()
            && !self.availability.rebuild_required
            && !self.source_watch.needs_reopen()
        {
            return Ok(());
        }
        // Until the new capture is open, also when opening it fails.
        self.availability.rebuild_required = true;
        if let Some(bridge) = self.capture_bridge.as_ref() {
            close_capture(bridge, self.device.release(), &self.device.safety)?;
            self.capture_bridge = None;
        }
        let bridge = build_pipewire_capture_bridge(
            &self.device,
            &self.source_spec,
            Arc::clone(&self.source_factory),
            &self.source,
        )?;
        self.capture_bridge = bridge.into_owned();
        self.source_watch.note_opened(Instant::now());
        self.availability.note_rebuilt(self.delivery.buffers());
        Ok(())
    }

    pub(super) fn report_rebuild_failure(&mut self, error: &EngineError, now: Instant) {
        let emit = self
            .rebuild_failure_log
            .as_mut()
            .is_none_or(|limiter| limiter.should_emit(now));
        if emit {
            cerastream_core::jlog!(Error, "audio device rebuild failed: {error}");
        }
    }

    pub(super) fn output(&self) -> &gst::Element {
        &self.switch
    }

    #[cfg(test)]
    pub(super) fn end_capture_bridge(&self) {
        self.capture_bridge
            .as_ref()
            .expect("active PipeWire bridge")
            .post_message(gst::message::Eos::builder().build())
            .expect("bridge bus");
    }

    /// Close the capture for good: neither `select` nor `rebuild` reopens it.
    pub(super) fn release(&mut self) {
        self.released = true;
        let _ = close_capture(&self.source, self.device.release(), &self.device.safety);
        if let Some(bridge) = self.capture_bridge.take() {
            let _ = close_capture(&bridge, self.device.release(), &self.device.safety);
        }
    }
}

impl Drop for ProgramAudioBranch {
    fn drop(&mut self) {
        self.release();
    }
}

/// Resolve the wire audio-codec id onto the graph `AudioCodec`. An unknown id
/// falls back to AAC (audio is best-effort — it never fails `start`) with a log,
/// per the same "audio plugin absence must not fail start" rule.
pub(crate) fn resolve_audio_codec(codec: Option<&str>) -> AudioCodec {
    match codec.map(|c| c.trim().to_ascii_lowercase()).as_deref() {
        Some("opus") => AudioCodec::Opus,
        None | Some("aac") => AudioCodec::Aac,
        Some(other) => {
            cerastream_core::jlog!(Info, "unknown audio codec {other:?}; falling back to AAC");
            AudioCodec::Aac
        }
    }
}

/// Build a normalized audio leg head (`audioconvert → audioresample →
/// capsfilter(S16LE/48k/stereo) → queue`) into `pipeline`, link its queue src into
/// a fresh `switch` sink pad at `priority`, and return the (head sink element,
/// switch sink pad).
pub(crate) fn build_audio_leg_chain(
    container: &impl IsA<gst::Bin>,
    switch: &gst::Element,
    priority: u32,
) -> Result<(gst::Element, gst::Pad), EngineError> {
    build_audio_leg_chain_named(container, switch, priority, None)
}

pub(super) fn build_audio_leg_chain_named(
    container: &impl IsA<gst::Bin>,
    switch: &gst::Element,
    priority: u32,
    name: Option<&str>,
) -> Result<(gst::Element, gst::Pad), EngineError> {
    let convert = make("audioconvert")?;
    if let Some(name) = name {
        convert
            .set_property_checked("name", name)
            .map_err(property_error)?;
    }
    let resample = make("audioresample")?;
    let capsfilter = make("capsfilter")?;
    let caps = gst::Caps::from_str(DEFAULT_AUDIO_CAPS)
        .map_err(|e| EngineError::Internal(format!("audio caps '{DEFAULT_AUDIO_CAPS}': {e}")))?;
    capsfilter
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    let queue = make("queue")?;
    for e in [&convert, &resample, &capsfilter, &queue] {
        container
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add audio leg element: {err}")))?;
    }
    link(&convert, &resample)?;
    link(&resample, &capsfilter)?;
    link(&capsfilter, &queue)?;

    let sink_pad = switch
        .request_pad_simple("sink_%u")
        .ok_or_else(|| EngineError::Internal("fallbackswitch denied an audio sink pad".into()))?;
    sink_pad
        .set_property_checked("priority", priority)
        .map_err(property_error)?;
    let queue_src = queue
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("audio leg queue has no src pad".into()))?;
    queue_src
        .link(&sink_pad)
        .map_err(|e| EngineError::Internal(format!("link audio leg into switch: {e}")))?;
    Ok((convert, sink_pad))
}

fn watch_audio_delivery(head: &gst::Element) -> Result<Arc<Delivery>, EngineError> {
    let sink = head
        .static_pad("sink")
        .ok_or_else(|| EngineError::Internal("audio device leg head has no sink pad".into()))?;
    Ok(Delivery::watch(&sink))
}

fn build_pipewire_capture_bridge<'a>(
    device: &'a ResolvedAudioDevice,
    source_spec: &ElementSpec,
    source_factory: Arc<AudioSourceFactory>,
    input: &gst::Element,
) -> Result<OpenBridge<'a>, EngineError> {
    device.safety.admit()?;
    let pipeline = gst::Pipeline::new();
    let source = source_factory(source_spec)?;
    let leaf = device.release().map(|release| release.guard(&source));
    let bridge = OpenBridge(
        Some(pipeline.clone()),
        device.release(),
        device.safety.clone(),
    );
    let sink = attach_capture(&pipeline, &source, input)?;
    if let Some(release) = device.release() {
        release.retain(&pipeline);
    }
    if let Some(leaf) = leaf {
        leaf.transfer();
    }
    let delivery = watch_audio_delivery(&sink)?;
    let safety = device.safety.clone();
    let playing = move |element: &gst::Element| {
        safety.admit().is_ok() && element.set_state(gst::State::Playing).is_ok()
    };
    let started = match device.release() {
        None => playing(pipeline.upcast_ref()),
        Some(release) => {
            release.transition(&pipeline, PIPEWIRE_BRIDGE_OPEN_TIMEOUT, playing) == Some(true)
        }
    };
    let target = device.target();
    if !started {
        return Err(audio_device_unavailable(AudioBackend::Pipewire, target));
    }
    let deadline = device.release().map_or_else(
        || Instant::now() + PIPEWIRE_BRIDGE_OPEN_TIMEOUT,
        |release| release.deadline(PIPEWIRE_BRIDGE_OPEN_TIMEOUT),
    );
    while delivery.buffers() == 0 {
        if Instant::now() >= deadline {
            return Err(audio_device_unavailable(AudioBackend::Pipewire, target));
        }
        thread::sleep(
            Duration::from_millis(10).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
    Ok(bridge)
}

/// A capture bridge until a branch owns it: an open that fails later stops it.
#[derive(Default)]
struct OpenBridge<'a>(
    Option<gst::Pipeline>,
    Option<&'a CaptureRelease>,
    AudioSafety,
);

impl OpenBridge<'_> {
    fn into_owned(mut self) -> Option<gst::Pipeline> {
        self.0.take()
    }
}

impl Drop for OpenBridge<'_> {
    fn drop(&mut self) {
        if let Some(bridge) = self.0.take() {
            let _ = close_capture(&bridge, self.1, &self.2);
        }
    }
}

fn close_capture(
    element: &impl IsA<gst::Element>,
    release: Option<&CaptureRelease>,
    safety: &AudioSafety,
) -> Result<(), EngineError> {
    if let Some(release) = release {
        if !release.close(element) {
            return Err(EngineError::Internal(
                "verified microphone release unconfirmed".into(),
            ));
        }
    } else {
        if !safety.close(element.upcast_ref()) {
            return Err(EngineError::Internal(
                "microphone release unconfirmed".into(),
            ));
        }
    }
    Ok(())
}

/// Build the shared audio tail `queue → level → a_delay(identity) → encoder →
/// parser → mpegtsmux.sink_%d` from `head` into `mux` using PRE-MADE
/// `encoder`/`parser` (so a missing factory fails before the pipeline is mutated),
/// returning the mux request pad. The `a_delay` identity keeps
/// [`set_audio_delay_signed`] functional on the program
/// pipeline.
///
/// The `level` element is the ACTIVE-state meter source ADR-0007 §4 routes
/// (`Active ⇒ Meter(StreamingLeg)`). It sits on the shared tail rather than on the
/// ALSA leg so every program-audio shape — device, silence, and passthrough alike —
/// is metered by exactly one tap, and what it reports is the audio actually being
/// encoded (a failover to the silence companion reads as the floor, truthfully).
pub(crate) fn build_program_audio_tail(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    head: &gst::Element,
    encoder: &gst::Element,
    parser: &gst::Element,
) -> Result<gst::Pad, EngineError> {
    build_program_audio_tail_named(
        pipeline,
        mux,
        head,
        encoder,
        parser,
        PROGRAM_LEVEL_ELEMENT,
        AUDIO_DELAY_ELEMENT,
    )
}

pub(super) fn build_program_audio_tail_named(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    head: &gst::Element,
    encoder: &gst::Element,
    parser: &gst::Element,
    level_name: &str,
    delay_name: &str,
) -> Result<gst::Pad, EngineError> {
    let queue = delay_queue::make_delay_queue()?;
    let level = make_program_level()?;
    level
        .set_property_checked("name", level_name)
        .map_err(property_error)?;
    let a_delay = make("identity")?;
    a_delay
        .set_property_checked("name", delay_name)
        .map_err(property_error)?;
    for e in [&queue, &level, &a_delay, encoder, parser] {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add audio tail element: {err}")))?;
    }
    link(head, &queue)?;
    link(&queue, &level)?;
    link(&level, &a_delay)?;
    link(&a_delay, encoder)?;
    link(encoder, parser)?;

    let mux_sink = mux
        .request_pad_simple("sink_%d")
        .ok_or_else(|| EngineError::Internal("mpegtsmux denied an audio sink pad".into()))?;
    let parser_src = parser
        .static_pad("src")
        .ok_or_else(|| EngineError::Internal("audio parser has no src pad".into()))?;
    parser_src
        .link(&mux_sink)
        .map_err(|e| EngineError::Internal(format!("link program audio into mux: {e}")))?;
    Ok(mux_sink)
}

/// The program-audio `level` tap: same 100 ms post interval as the idle sidecar and
/// the host's `LevelThrottle`, so the ≤10 Hz meter contract holds on both owners.
///
/// Shared with `network::attach_embedded_audio`, which builds its chain lazily on
/// `pad-added` and so cannot reuse [`build_program_audio_tail`]. One factory, so the
/// two shapes cannot drift into metering under different names or cadences.
pub(super) fn make_program_level() -> Result<gst::Element, EngineError> {
    let level = make("level")?;
    level
        .set_property_checked("name", PROGRAM_LEVEL_ELEMENT)
        .map_err(property_error)?;
    level
        .set_property_checked("post-messages", true)
        .map_err(property_error)?;
    level
        .set_property_checked("interval", PROGRAM_LEVEL_INTERVAL_NS)
        .map_err(property_error)?;
    Ok(level)
}

/// Make the encode `(encoder, parser)` pair for a program audio branch up front —
/// a missing factory fails here, before any pipeline mutation, so a best-effort
/// caller can degrade to video-only without leaving orphaned elements.
pub(crate) fn make_audio_encode_pair(
    branch: &NetworkAudioBranch,
) -> Result<(gst::Element, gst::Element), EngineError> {
    Ok((make(branch.encoder)?, make(branch.parser)?))
}

/// Attach a single silent-audio leg (`audiotestsrc wave=silence`) into the program
/// mux. A valid, always-present audio track that is NEVER a test tone — the
/// `default`/no-device capture case and the device-branch's own companion source.
/// In a running `program` it stamps from the current running time: from zero it would
/// replay everything the program has run so far before it is of any use.
pub(crate) fn make_silence_source(
    program: &impl IsA<gst::Element>,
) -> Result<gst::Element, EngineError> {
    let src = make("audiotestsrc")?;
    src.set_property_checked("is-live", true)
        .map_err(property_error)?;
    src.set_property_from_str_checked("wave", "silence")
        .map_err(property_error)?;
    if let Some(now) = program.current_running_time() {
        src.set_property_checked(
            "timestamp-offset",
            i64::try_from(now.nseconds()).unwrap_or(i64::MAX),
        )
        .map_err(property_error)?;
    }
    Ok(src)
}

/// Fix the program's clock while it is built, for every capture opened now or later: an
/// open on the running program takes its clock and base time as they are.
pub(super) fn fix_program_clock(pipeline: &gst::Pipeline, backend: AudioBackend) {
    match backend {
        AudioBackend::Alsa => pipeline.use_clock(Some(&gst::SystemClock::obtain())),
        AudioBackend::Pipewire => fix_clock(pipeline),
    }
}

/// Attach the silence-only program audio branch (no switch, no actuator) into
/// `mux` and apply the initial signed A/V delay.
pub(crate) fn attach_silence_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    branch: &NetworkAudioBranch,
    delay_ms: i32,
) -> Result<(), EngineError> {
    let src = make_silence_source(pipeline)?;
    let convert = make("audioconvert")?;
    let resample = make("audioresample")?;
    let capsfilter = make("capsfilter")?;
    let caps = gst::Caps::from_str(DEFAULT_AUDIO_CAPS)
        .map_err(|e| EngineError::Internal(format!("audio caps '{DEFAULT_AUDIO_CAPS}': {e}")))?;
    capsfilter
        .set_property_checked("caps", &caps)
        .map_err(property_error)?;
    let (encoder, parser) = make_audio_encode_pair(branch)?;
    for e in [&src, &convert, &resample, &capsfilter] {
        pipeline
            .add(e)
            .map_err(|err| EngineError::Internal(format!("add silence element: {err}")))?;
    }
    link(&src, &convert)?;
    link(&convert, &resample)?;
    link(&resample, &capsfilter)?;
    build_program_audio_tail(pipeline, mux, &capsfilter, &encoder, &parser)?;
    set_audio_delay_signed(pipeline, delay_ms)?;
    Ok(())
}

/// Attach the device⇄silence program audio branch into `mux`: a backend-specific
/// device leg (priority 0) and an `audiotestsrc wave=silence` companion (priority
/// one) into a manual `fallbackswitch`, then the shared tail. The device leg starts
/// active; the actuator drives the switch thereafter.
pub(crate) fn attach_device_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    device_id: &str,
    device: &ResolvedAudioDevice,
    branch: &NetworkAudioBranch,
    delay_ms: i32,
) -> Result<ProgramAudioBranch, EngineError> {
    attach_device_audio_with_factory(
        pipeline,
        mux,
        DeviceAudioAttach {
            device_id,
            device,
            branch,
            delay_ms,
        },
        Arc::new(realize_audio_source),
    )
}

/// Start an unavailable explicit target on the existing device/silence switch.
/// Its real source factory remains installed for the actuator's ordinary
/// device-present rebuild cadence; the initial placeholder never opens it.
pub(crate) fn attach_lost_device_audio(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    device_id: &str,
    device: &ResolvedAudioDevice,
    branch: &NetworkAudioBranch,
    delay_ms: i32,
) -> Result<ProgramAudioBranch, EngineError> {
    attach_device_audio_initial(
        pipeline,
        mux,
        DeviceAudioAttach {
            device_id,
            device,
            branch,
            delay_ms,
        },
        Arc::new(realize_audio_source),
        true,
    )
}

pub(super) fn attach_device_audio_with_factory(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    attach: DeviceAudioAttach<'_>,
    source_factory: Arc<AudioSourceFactory>,
) -> Result<ProgramAudioBranch, EngineError> {
    attach_device_audio_initial(pipeline, mux, attach, source_factory, false)
}

pub(super) fn attach_device_audio_initial(
    pipeline: &gst::Pipeline,
    mux: &gst::Element,
    attach: DeviceAudioAttach<'_>,
    source_factory: Arc<AudioSourceFactory>,
    initially_lost: bool,
) -> Result<ProgramAudioBranch, EngineError> {
    let (encoder, parser) = make_audio_encode_pair(attach.branch)?;
    fix_program_clock(pipeline, attach.device.backend());
    let branch = build_device_audio_source(
        pipeline,
        attach.device_id,
        attach.device,
        source_factory,
        initially_lost,
        PIPEWIRE_BRIDGE_CHANNEL,
    )?;
    build_program_audio_tail(pipeline, mux, branch.output(), &encoder, &parser)?;
    set_audio_delay_signed(pipeline, attach.delay_ms)?;
    Ok(branch)
}

/// Build the device/silence branch inside `container`, whose program's clock is fixed
/// ([`fix_program_clock`]).
pub(super) fn build_device_audio_source(
    container: &impl IsA<gst::Bin>,
    device_id: &str,
    device: &ResolvedAudioDevice,
    source_factory: Arc<AudioSourceFactory>,
    initially_lost: bool,
    channel: &str,
) -> Result<ProgramAudioBranch, EngineError> {
    let container = container.upcast_ref::<gst::Bin>();
    let switch = make("fallbackswitch")?;
    switch
        .set_property_checked("auto-switch", false)
        .map_err(property_error)?;
    switch
        .set_property_checked("timeout", DEFAULT_FAILOVER_TIMEOUT_MS * 1_000_000)
        .map_err(property_error)?;
    container
        .add(&switch)
        .map_err(|e| EngineError::Internal(format!("add audio fallbackswitch: {e}")))?;

    let source_spec = program_audio_source_spec(device.backend(), device.target());
    let mut leaf = None;
    let (source, capture_bridge) = if initially_lost {
        let source = match device.backend() {
            AudioBackend::Alsa => make_silence_source(container)?,
            AudioBackend::Pipewire => pipewire_program_source(container, channel)?,
        };
        (source, OpenBridge::default())
    } else {
        match device.backend() {
            AudioBackend::Alsa => {
                let source = source_factory(&source_spec).map_err(|error| {
                    if device.release().is_some() {
                        error
                    } else {
                        audio_device_unavailable(device.backend(), device.selection())
                    }
                })?;
                leaf = device.release().map(|release| release.guard(&source));
                (super::alsa_drift::source(source)?, OpenBridge::default())
            }
            AudioBackend::Pipewire => {
                let source = pipewire_program_source(container, channel)?;
                let bridge = build_pipewire_capture_bridge(
                    device,
                    &source_spec,
                    Arc::clone(&source_factory),
                    &source,
                )?;
                (source, bridge)
            }
        }
    };
    container
        .add(&source)
        .map_err(|e| EngineError::Internal(format!("add audio source: {e}")))?;
    let (device_head, device_pad) = build_audio_leg_chain(container, &switch, 0)?;
    if device.backend() == AudioBackend::Alsa {
        // Rebuild replaces the source, not this converter and its queue.
        let input = device_head
            .static_pad("sink")
            .ok_or_else(|| EngineError::Internal("audio device leg head has no sink pad".into()))?;
        super::capture_eos::contain(&input, |_| {});
    }
    let delivery = watch_audio_delivery(&device_head)?;
    link(&source, &device_head)?;

    let silence = make_silence_source(container)?;
    container
        .add(&silence)
        .map_err(|e| EngineError::Internal(format!("add silence source: {e}")))?;
    let (silence_head, silence_pad) = build_audio_leg_chain(container, &switch, 1)?;
    link(&silence, &silence_head)?;

    switch
        .set_property_checked(
            "active-pad",
            if initially_lost {
                &silence_pad
            } else {
                &device_pad
            },
        )
        .map_err(property_error)?;

    if let Some(leaf) = leaf {
        leaf.transfer();
    }
    Ok(ProgramAudioBranch {
        container: container.clone(),
        switch,
        device_id: device_id.to_string(),
        device: device.clone(),
        device_pad,
        silence_pad,
        device_head,
        source_spec,
        source,
        capture_bridge: capture_bridge.into_owned(),
        source_factory,
        active: if initially_lost {
            AudioLeg::Silence
        } else {
            AudioLeg::Device
        },
        rebuild_failure_log: matches!(
            AlsaPcmSpec::classify(device.selection()),
            AlsaPcmSpec::Opaque(_)
        )
        .then(FailureLogLimiter::default),
        availability: AudioDeviceAvailability {
            rebuild_required: initially_lost,
            delivery_floor: None,
        },
        delivery,
        source_watch: SourceWatch::new(Instant::now()),
        device_since: Arc::new(AtomicU64::new(if initially_lost { u64::MAX } else { 0 })),
        released: false,
    })
}

/// The session-owned actuator loop: poll the device leg's health every 250 ms and
/// drive the device⇄silence switch (failover to silence on starve, re-select the
/// device on recovery, rebuild the selected backend source while failed). Torn down with the
/// session via `stop`.
pub(crate) fn audio_actuator_loop(
    branch: Arc<Mutex<ProgramAudioBranch>>,
    registry: Arc<std::sync::Mutex<DeviceRegistry>>,
    stop: Arc<AtomicBool>,
) {
    let started = Instant::now();
    let mut actuator = AudioActuator::new();
    while !stop.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(250));
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let now_ms = started.elapsed().as_millis() as u64;
        let healthy = {
            let registry = registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            branch.lock().observed_healthy(&registry)
        };
        let result = match actuator.poll(healthy, now_ms) {
            AudioAction::None => Ok(()),
            AudioAction::SelectSilence => branch.lock().select(AudioLeg::Silence),
            AudioAction::SelectDevice => branch.lock().select(AudioLeg::Device),
            AudioAction::RebuildDevice => {
                let present = {
                    let registry = registry
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    branch.lock().device_present(&registry)
                };
                if !present {
                    continue;
                }
                let mut branch = branch.lock();
                if let Err(error) = branch.rebuild() {
                    branch.report_rebuild_failure(&error, Instant::now());
                }
                Ok(())
            }
        };
        if let Err(error) = result {
            cerastream_core::jlog!(Error, "audio automatic switch refused: {error}");
            break;
        }
    }
}

#[cfg(test)]
mod failure_log_tests {
    use super::*;

    #[test]
    fn unchanged_pipewire_bridge_is_reused_over_twenty_retry_intervals() {
        gst::init().expect("GStreamer");
        let opens = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&opens);
        let factory: Arc<AudioSourceFactory> = Arc::new(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            let source = make("audiotestsrc")?;
            source.set_property("is-live", true);
            Ok(source)
        });
        let pipeline = gst::Pipeline::new();
        let mux = make("mpegtsmux").expect("mux");
        pipeline.add(&mux).expect("add mux");
        let device = ResolvedAudioDevice::new(AudioBackend::Pipewire, "test", "test");
        let encoder = NetworkAudioBranch {
            encoder: "opusenc",
            parser: "opusparse",
        };
        let mut branch = attach_device_audio_with_factory(
            &pipeline,
            &mux,
            DeviceAudioAttach {
                device_id: "test",
                device: &device,
                branch: &encoder,
                delay_ms: 0,
            },
            factory,
        )
        .expect("capture bridge");
        let mut weak = vec![branch.capture_bridge.as_ref().expect("bridge").downgrade()];
        let mut actuator = AudioActuator::new();
        assert_eq!(actuator.poll(false, 0), AudioAction::None);
        assert_eq!(actuator.poll(false, 1000), AudioAction::SelectSilence);
        for cycle in 1..=20 {
            assert_eq!(
                actuator.poll(false, 1000 + cycle * 3000),
                AudioAction::RebuildDevice
            );
            branch.rebuild().expect("retry");
            let bridge = branch.capture_bridge.as_ref().expect("bridge");
            if weak.last().and_then(|w| w.upgrade()).as_ref() != Some(bridge) {
                weak.push(bridge.downgrade());
            }
            let alive = weak.iter().filter(|w| w.upgrade().is_some()).count();
            eprintln!(
                "C4 cycle={cycle} opens={} retained={alive}",
                opens.load(Ordering::Relaxed)
            );
            assert_eq!(alive, 1);
        }
        assert_eq!(
            opens.load(Ordering::Relaxed),
            1,
            "unchanged bridge must be reused"
        );
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("test", "test").with_pipewire_node(PipeWireNodeIdentity {
                node_name: Some("test".into()),
                ..Default::default()
            }),
            now,
        );
        registry.flush(now);
        branch
            .capture_bridge
            .as_ref()
            .expect("bridge")
            .bus()
            .expect("bus")
            .post(gst::message::Error::builder(gst::ResourceError::Read, "capture failed").build())
            .expect("post error");
        assert!(!branch.observed_healthy(&registry));
        branch.rebuild().expect("error recovery");
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert!(weak.iter().all(|w| w.upgrade().is_none()));
        weak.push(
            branch
                .capture_bridge
                .as_ref()
                .expect("rebuilt bridge")
                .downgrade(),
        );
        registry.observe_added(
            DiscoveredDevice::audio("test", "test").with_pipewire_node(PipeWireNodeIdentity {
                node_name: Some("replacement".into()),
                alsa_card_id: Some("test".into()),
                ..Default::default()
            }),
            now + Duration::from_millis(1),
        );
        registry.flush(now + Duration::from_millis(1));
        assert!(!branch.observed_healthy(&registry));
        branch.rebuild().expect("new target");
        assert_eq!(
            branch.source_spec.prop_value("target-object"),
            Some("replacement")
        );
        assert_eq!(opens.load(Ordering::Relaxed), 3);
        weak.push(
            branch
                .capture_bridge
                .as_ref()
                .expect("new target bridge")
                .downgrade(),
        );
        let (final_tx, final_rx) = std::sync::mpsc::channel();
        branch
            .capture_bridge
            .as_ref()
            .expect("final bridge")
            .add_weak_ref_notify(move || {
                let _ = final_tx.send(());
            });
        drop(branch);
        final_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("capture bridge finalized");
        assert!(weak.iter().all(|w| w.upgrade().is_none()));
    }

    use cerastream_core::config::AudioBackend;
    use cerastream_core::sources::{DiscoveredDevice, NullSink, PipeWireNodeIdentity};

    const BACKENDS: [AudioBackend; 2] = [AudioBackend::Alsa, AudioBackend::Pipewire];

    #[test]
    fn opaque_rebuild_failures_are_rate_limited_beyond_the_retry_cadence() {
        let start = Instant::now();
        let mut limiter = FailureLogLimiter::default();

        assert!(limiter.should_emit(start));
        assert!(!limiter.should_emit(start + Duration::from_secs(3)));
        assert!(!limiter.should_emit(start + Duration::from_secs(27)));
        assert!(limiter.should_emit(start + OPAQUE_REBUILD_LOG_INTERVAL));
    }

    #[test]
    fn both_backends_share_preflight_attach_failover_and_rebuild_behavior() {
        if gst::init().is_err()
            || [
                "mpegtsmux",
                "fallbackswitch",
                "audiotestsrc",
                "audioconvert",
                "audioresample",
                "capsfilter",
                "opusenc",
                "opusparse",
                "identity",
                "queue",
                "level",
                "fakesink",
                "appsrc",
                "appsink",
            ]
            .into_iter()
            .any(|factory| gst::ElementFactory::find(factory).is_none())
        {
            eprintln!("SKIP program-audio backend table: GStreamer test factories unavailable");
            return;
        }

        for backend in BACKENDS {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let seen_by_factory = Arc::clone(&seen);
            let device_head_sink = Arc::new(Mutex::new(None::<gst::Pad>));
            let device_head_sink_by_factory = Arc::clone(&device_head_sink);
            let rebuild_saw_blocked_pad = Arc::new(AtomicBool::new(false));
            let rebuild_saw_blocked_pad_by_factory = Arc::clone(&rebuild_saw_blocked_pad);
            let factory: Arc<AudioSourceFactory> = Arc::new(move |spec| {
                seen_by_factory.lock().push(spec.clone());
                if let Some(pad) = device_head_sink_by_factory.lock().as_ref() {
                    rebuild_saw_blocked_pad_by_factory.store(pad.is_blocked(), Ordering::Relaxed);
                }
                let source = make("audiotestsrc")?;
                source.set_property("is-live", true);
                Ok(source)
            });

            preflight::probe_audio_open_with_factory(
                backend,
                "hw:CARD=program",
                Duration::from_millis(100),
                Arc::clone(&factory),
            )
            .unwrap_or_else(|error| panic!("{backend} preflight must pass: {error}"));

            let pipeline = gst::Pipeline::new();
            let mux = make("mpegtsmux").expect("mpegtsmux");
            pipeline.add(&mux).expect("add mux");
            let encoder = NetworkAudioBranch {
                encoder: "opusenc",
                parser: "opusparse",
            };
            let resolved = ResolvedAudioDevice::new(backend, "hw:CARD=program", "hw:CARD=program");
            let mut branch = attach_device_audio_with_factory(
                &pipeline,
                &mux,
                DeviceAudioAttach {
                    device_id: "program",
                    device: &resolved,
                    branch: &encoder,
                    delay_ms: 0,
                },
                factory,
            )
            .unwrap_or_else(|error| panic!("{backend} attach must pass: {error}"));

            assert_eq!(branch.active_id(), "program");
            if backend == AudioBackend::Pipewire {
                assert_eq!(
                    branch.delivery.buffers(),
                    0,
                    "bridge delivery cannot stand in for delivery through the stable program leg"
                );
            }
            branch.select(AudioLeg::Silence).expect("select silence");
            assert_eq!(branch.active_id(), AUDIO_SILENCE_LEG_ID);
            let original_device_pad = branch.device_pad.clone();
            let original_program_source = branch.source.clone();
            *device_head_sink.lock() = branch.device_head.static_pad("sink");
            branch.availability.rebuild_required = true;
            branch
                .rebuild()
                .unwrap_or_else(|error| panic!("{backend} rebuild must pass: {error}"));
            assert_eq!(branch.device_pad, original_device_pad);
            assert_eq!(
                branch.source == original_program_source,
                backend == AudioBackend::Pipewire,
                "PipeWire recovery must rebuild only its isolated capture bridge; ALSA preserves its direct source replacement"
            );
            assert_eq!(
                rebuild_saw_blocked_pad.load(Ordering::Relaxed),
                backend == AudioBackend::Alsa,
                "ALSA isolates its stable direct leg; PipeWire commits a separate complete leg"
            );
            assert!(
                !device_head_sink
                    .lock()
                    .as_ref()
                    .is_some_and(gst::Pad::is_blocked),
                "{backend} rebuild must resume the device leg after replacement"
            );
            assert_eq!(
                branch.active_id(),
                AUDIO_SILENCE_LEG_ID,
                "rebuild must preserve sticky silence until health recovery"
            );
            branch.select(AudioLeg::Device).expect("select device");
            assert_eq!(branch.active_id(), "program");

            let seen = seen.lock();
            let expected_source_opens = match backend {
                AudioBackend::Alsa => 3,
                AudioBackend::Pipewire => 3,
            };
            assert_eq!(
                seen.len(),
                expected_source_opens,
                "PipeWire recovery rebuilds its isolated capture bridge; ALSA preserves its direct single-handle rebuild"
            );
            let expected_factory = match backend {
                AudioBackend::Alsa => "alsasrc",
                AudioBackend::Pipewire => "pipewiresrc",
            };
            assert!(seen.iter().all(|spec| spec.factory == expected_factory));
            let _ = pipeline.set_state(gst::State::Null);
        }
    }

    #[test]
    fn a_cardless_pipewire_node_recovers_through_program_audio_presence_and_actuation() {
        const BT_NODE_NAME: &str = "bluez_input.AA_BB_CC_DD_EE_FF.headset-head-unit";

        if gst::init().is_err()
            || [
                "mpegtsmux",
                "fallbackswitch",
                "audiotestsrc",
                "audioconvert",
                "audioresample",
                "capsfilter",
                "opusenc",
                "opusparse",
                "identity",
                "queue",
                "level",
                "fakesink",
                "appsrc",
                "appsink",
            ]
            .into_iter()
            .any(|factory| gst::ElementFactory::find(factory).is_none())
        {
            eprintln!("SKIP cardless PipeWire recovery: GStreamer test factories unavailable");
            return;
        }

        // Given a selected PipeWire node with no ALSA card properties.
        let cardless_node = || {
            DiscoveredDevice::audio("Bluetooth microphone", BT_NODE_NAME).with_pipewire_node(
                PipeWireNodeIdentity {
                    node_name: Some(BT_NODE_NAME.to_string()),
                    object_serial: Some("104".to_string()),
                    ..PipeWireNodeIdentity::default()
                },
            )
        };
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(cardless_node(), now);
        registry.flush(now);
        let resolved = resolve_audio_device(AudioBackend::Pipewire, BT_NODE_NAME, &registry)
            .expect("the cardless node resolves through its own address");

        let source_opens = Arc::new(AtomicU64::new(0));
        let source_opens_by_factory = Arc::clone(&source_opens);
        let factory: Arc<AudioSourceFactory> = Arc::new(move |_| {
            source_opens_by_factory.fetch_add(1, Ordering::Relaxed);
            let source = make("audiotestsrc")?;
            source.set_property("is-live", true);
            Ok(source)
        });
        let pipeline = gst::Pipeline::new();
        let mux = make("mpegtsmux").expect("mpegtsmux");
        let sink = make("fakesink").expect("fakesink");
        sink.set_property("sync", false);
        pipeline.add_many([&mux, &sink]).expect("add mux and sink");
        link(&mux, &sink).expect("link mux to sink");
        let encoder = NetworkAudioBranch {
            encoder: "opusenc",
            parser: "opusparse",
        };
        let mut branch = attach_device_audio_with_factory(
            &pipeline,
            &mux,
            DeviceAudioAttach {
                device_id: BT_NODE_NAME,
                device: &resolved,
                branch: &encoder,
                delay_ms: 0,
            },
            factory,
        )
        .expect("attach cardless PipeWire program audio");
        pipeline
            .set_state(gst::State::Playing)
            .expect("program pipeline reaches PLAYING");
        let healthy_deadline = Instant::now() + Duration::from_secs(2);
        while !branch.observed_healthy(&registry) && Instant::now() < healthy_deadline {
            thread::sleep(Duration::from_millis(5));
        }

        // When the node disappears, returns, and reaches the rebuild cadence.
        assert!(
            branch.device_present(&registry),
            "a cardless node selected by node.name is present"
        );
        let mut actuator = AudioActuator::new();
        assert_eq!(
            actuator.poll(branch.observed_healthy(&registry), 0),
            AudioAction::None
        );
        registry.observe_removed(BT_NODE_NAME, now + Duration::from_millis(1));
        registry.flush(now + Duration::from_millis(1));
        assert!(!branch.device_present(&registry));
        assert_eq!(
            actuator.poll(branch.observed_healthy(&registry), 100),
            AudioAction::None
        );
        let failover = actuator.poll(branch.observed_healthy(&registry), 1_100);
        assert_eq!(failover, AudioAction::SelectSilence);
        branch.select(AudioLeg::Silence).expect("select silence");

        registry.observe_added(cardless_node(), now + Duration::from_millis(2));
        registry.flush(now + Duration::from_millis(2));
        assert!(
            branch.device_present(&registry),
            "the returned cardless node is present before its bridge rebuild"
        );
        let rebuild = actuator.poll(branch.observed_healthy(&registry), 4_100);
        assert_eq!(rebuild, AudioAction::RebuildDevice);
        branch
            .rebuild()
            .expect("rebuild the returned PipeWire bridge");
        let recovered_deadline = Instant::now() + Duration::from_secs(2);
        while !branch.observed_healthy(&registry) && Instant::now() < recovered_deadline {
            thread::sleep(Duration::from_millis(5));
        }

        // Then a fresh buffer satisfies recovery hysteresis and re-selects the device.
        assert_eq!(
            actuator.poll(branch.observed_healthy(&registry), 4_200),
            AudioAction::None
        );
        let recovery = actuator.poll(branch.observed_healthy(&registry), 6_200);
        assert_eq!(recovery, AudioAction::SelectDevice);
        branch.select(AudioLeg::Device).expect("select device");
        assert_eq!(branch.active_id(), BT_NODE_NAME);
        assert_eq!(
            source_opens.load(Ordering::Relaxed),
            2,
            "initial attach and recovery each open one isolated PipeWire bridge"
        );
        let _ = pipeline.set_state(gst::State::Null);
    }

    #[test]
    fn unmappable_explicit_pipewire_selection_is_typed_and_never_substituted() {
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("Other microphone", "hw:CARD=other")
                .with_alsa_card_id("other")
                .with_pipewire_node(PipeWireNodeIdentity {
                    node_name: Some("alsa_input.other".to_string()),
                    alsa_card_id: Some("other".to_string()),
                    ..PipeWireNodeIdentity::default()
                }),
            now,
        );
        registry.flush(now);

        let error = resolve_audio_device(AudioBackend::Pipewire, "hw:CARD=missing", &registry)
            .expect_err("an explicit unknown card must fail before preflight");

        assert!(matches!(
            error,
            EngineError::ParamsInvalid(ref message)
                if message == "audio-device-unavailable: PipeWire capture device 'hw:CARD=missing' is busy or unavailable"
        ));
        assert_eq!(
            registry.pipewire_target("hw:CARD=other").as_deref(),
            Some("alsa_input.other"),
            "the alternate live node proves substitution was possible but forbidden"
        );
    }

    #[test]
    fn pipewire_program_preserves_an_explicit_opaque_target_verbatim() {
        let registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        let target = "custom-source:studio-mic";

        let resolved = resolve_audio_device(AudioBackend::Pipewire, target, &registry)
            .expect("opaque targets do not require a card-registry row");

        assert_eq!(resolved.selection(), target);
        assert_eq!(resolved.target(), target);
    }
}

#[cfg(test)]
mod registry_availability_tests {
    use super::*;

    #[test]
    fn a_registry_removal_forces_silence_until_a_present_device_is_rebuilt() {
        let mut availability = AudioDeviceAvailability::default();

        assert!(availability.health(true, true, 7));
        assert!(!availability.health(false, true, 7));
        assert!(
            !availability.health(true, true, 7),
            "a stale pad-health bit cannot re-promote the returned device"
        );

        availability.note_rebuilt(7);
        assert!(
            !availability.health(true, true, 7),
            "a rebuilt source must deliver a new buffer before re-promotion"
        );
        assert!(availability.health(true, true, 8));
    }
}

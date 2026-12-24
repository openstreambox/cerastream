//! The bin-side `EngineControl` adapter — the "first boot" assembly (Task 29).
//!
//! This is the seam ADR-0002 (`cerastream-ipc::engine`) defines: the IPC server
//! dispatches the eight v1 control methods into an [`EngineControl`], and the
//! engine produces runtime events through the [`EventBus`]. It lives in the bin
//! rather than `cerastream-core` because it must wire `cerastream-hal` and
//! `cerastream-transport`, both of which depend on core — so a core-side impl
//! would be a dependency cycle (ARCHITECTURE §1; ADR-0002 permits a bin adapter).
//!
//! It composes the live program graph the crate primitives describe but never
//! assemble together: two caps-normalized `videotestsrc` legs into one
//! `fallbackswitch` (the input switcher, §4), the HAL-selected encoder (§3), and
//! `mpegtsmux → appsink`, whose callback hands each encoded buffer to a
//! `dyn Transport` (the ADR-0001 egress seam). A 20 ms `BalancerRunner` thread
//! reads `Transport::stats` and writes the encoder bitrate; a switch-src pad probe
//! meters the ≤2-frame switch gap (§4); the `SwitchEngine` carries switch
//! state/ordering. Generic profile only (x264enc) — real capture sources plug in
//! behind the same `SwitchEngine`/`fallbackswitch` seam on hardware.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::Instant;

use async_trait::async_trait;
use cerastream_core::graph::properties::CheckedPropertyExt;
use gstreamer as gst;
use gstreamer::prelude::*;
use parking_lot::Mutex;
use tokio::sync::broadcast;

use cerastream_core::config::Config;
use cerastream_core::graph::{Overrides, Resolution, VideoCodec};
use cerastream_core::liveness::FrameLiveness;
use cerastream_core::preview::{PreviewEvent, RemoteSessionManager, StunConfig};
use cerastream_core::sources::{
    DeviceEvent, DeviceRegistry, DiscoveredDevice, EventSink, InputKind,
};
use cerastream_core::switching::SwitchEngine;
use cerastream_hal::{BitrateUnit, HardwareKind};
use cerastream_ipc::events::{DeviceChange, Event, RetimeCounters};
use cerastream_ipc::messages::{
    AckChangeReceiptResult, ChangeConfigParams, ChangeConfigResult, ChangeReceipt,
    ChangeReceiptKey, GetCapabilitiesResult, ListDevicesParams, ListDevicesResult, MediaClass,
    PreviewAvailability, PreviewSessionParams, PreviewSessionResult, ReloadConfigParams,
    ReloadConfigResult, RequestKeyframeResult, SetBitrateParams, SetBitrateResult,
    SetEdidProfileParams, SetEdidProfileResult, SetMeterTargetsParams, SetMeterTargetsResult,
    StartParams, StartResult, StopParams, StopResult, StreamState, SwitchAudioParams,
    SwitchAudioResult, SwitchInputParams, SwitchInputResult, VideoPassthrough,
};
use cerastream_ipc::EventBus;
use cerastream_ipc::{engine::EngineControl, error::EngineError};
use cerastream_transport::reconnect::ReconnectEpisode;
use cerastream_transport::{Transport, TransportConfig, TransportError};

use crate::spool::DiskSpool;

mod encoder_probe;
mod preview;
mod preview_leg;
mod preview_publish;
mod session;
mod session_switch;
mod transport;
#[cfg(test)]
pub(crate) use self::session::{resolve_overrides, resolve_session_encode, ResolvedEncode};
#[cfg(test)]
pub(crate) use self::transport::{map_protocol, ReconnectArm};
mod allocation_router;
mod alsa_drift;
mod audio;
mod audio_backend;
mod audio_bridge;
mod audio_meter;
mod audio_mix;
mod authority;
mod bitrate_bounds;
mod buffering;
mod build;
mod capture;
mod capture_eos;
mod capture_rebind;
mod capture_resilience;
mod capture_state;
mod catchup;
mod change_policy;
mod composition;
mod composition_suspend;
mod config_change;
mod converter_preflight;
mod cut_burst;
mod devices;
mod egress;
mod egress_signals;
mod encode;
mod encoder_health;
#[cfg(test)]
#[path = "engine/tests/encoder_health.rs"]
mod encoder_health_tests;
mod retime_watch;

mod hardware;
mod hdmirx;
#[cfg(test)]
#[path = "engine/tests/hdmirx_formats.rs"]
mod hdmirx_formats_tests;
mod held_devices;
mod idle;
mod intent;
mod internal_transition;
#[cfg(test)]
#[path = "engine/tests/internal_transition.rs"]
mod internal_transition_tests;
mod lifecycle;
mod lifecycle_jobs;
#[cfg(test)]
#[path = "engine/tests/memory_cycles.rs"]
mod memory_cycles;
mod meter_bridge;
mod meter_select;
mod mic_routes;
mod network;
mod passthrough_suspend;
#[cfg(test)]
#[path = "engine/tests/passthrough_suspend.rs"]
mod passthrough_suspend_tests;
mod pipeline;
mod platform_plan;
#[cfg(test)]
#[path = "engine/tests/platform_plan.rs"]
mod platform_plan_tests;
mod play_state;
mod preview_encode;
mod probe;
mod rate_adapt;
#[cfg(test)]
#[path = "engine/tests/rate_adapt.rs"]
mod rate_adapt_tests;
mod reconnect_watchdog;
mod reload;
mod reporting;
#[cfg(test)]
#[path = "engine/tests/retime_watch.rs"]
mod retime_watch_tests;
mod retirement;
mod runner;
mod start_attempt;
mod state;
mod stop_ledger;
mod teardown;
mod types;
pub(crate) mod video_discovery;
pub(crate) use self::preview_leg::SharedPreviewLeg;
#[cfg(test)]
pub(crate) use self::preview_leg::{IdleBuildOutcome, IdlePreviewBuilder};
#[cfg(test)]
pub(crate) use self::preview_publish::select_idle_device;

struct DeviceEventPublisher {
    bus: Arc<OnceLock<EventBus>>,
}

impl EventSink for DeviceEventPublisher {
    fn emit(&self, event: DeviceEvent) {
        let Some(bus) = self.bus.get() else {
            return;
        };
        let (change, device) = match event {
            DeviceEvent::DeviceAdded(device) => (DeviceChange::Added, device),
            DeviceEvent::DeviceRemoved(device) => (DeviceChange::Removed, device),
            DeviceEvent::SourceLost(_) => return,
        };
        let Some(device) = devices::map_devices(&[device]).into_iter().next() else {
            return;
        };
        bus.publish(Event::Device {
            seq: 0,
            change,
            device,
        });
    }
}
// The moved tests reach these `cerastream-core` preview types through `super::`;
// they have no non-test caller left in `engine.rs`, so gate the re-export.
#[cfg(test)]
pub(crate) use cerastream_core::preview::{LegControl, PreviewActivation, PreviewSourceFailure};
// Session-build helpers moved to `engine::session`; these external symbols now
// have only `#[cfg(test)]` callers left in `engine.rs` (Session::fake) or in the
// moved test modules (reached via `super::`), so gate them to the test build.
#[cfg(test)]
pub(crate) use cerastream_core::liveness::DEFAULT_STALL_MS;
#[cfg(test)]
pub(crate) use cerastream_core::preview::{splice_preview, PreviewLegSpec};
#[cfg(test)]
pub(crate) use cerastream_core::switching::SwitchPolicy;
#[cfg(test)]
pub(crate) use cerastream_ipc::events::ActiveEncode;
#[cfg(test)]
pub(crate) use cerastream_ipc::messages::clamp_audio_delay_ms_signed;

pub(crate) use self::state::{
    decide_passthrough, static_passthrough_eligibility, GopProbe, PassthroughDecision, SessionMode,
};
pub(crate) use self::types::{mark_chunk_discontinuous, reconnect_reject_reason};
// These re-exports have no production caller; the moved test modules reach them
// through `super::*`, so gate them to the test build to avoid unused-import errors.
#[cfg(test)]
pub(crate) use self::state::PassthroughIneligible;
#[cfg(test)]
pub(crate) use self::types::{
    set_discontinuity_indicator, DiscontinuityError, TS_DISCONTINUITY_BIT, TS_PACKET_LEN,
};

// Public API surface preserved for `run.rs` (crate::engine::…).
pub use self::hardware::{
    hardware_override_warning, resolve_board, resolve_hardware_kind, HardwareProbes,
};
use self::platform_plan::PlatformPlan;

/// Upper bound on ONE `change-config` attempt, in ms (Todo 9).
pub const CHANGE_CONFIG_ATTEMPT_BOUND_MS: u64 =
    change_policy::ChangeDeadlines::PRODUCTION.attempt_bound_ms();

/// DECLARED WORST-CASE TRANSACTION BOUND for `change-config`, in ms: one failing
/// attempt plus the single rollback attempt. CeraUI's orchestrator sizes its own
/// deadline from THIS number — it is a published contract, not an implementation
/// detail, so changing any phase deadline changes it and must be re-published.
pub const CHANGE_CONFIG_WORST_CASE_BOUND_MS: u64 =
    change_policy::ChangeDeadlines::PRODUCTION.worst_case_bound_ms();

/// DECLARED WORST-CASE BOUND for an internal capture transition (Todo 10): the
/// SAME shape as [`CHANGE_CONFIG_WORST_CASE_BOUND_MS`] — at most three ordered
/// teardowns (the outgoing session, a failed primary candidate, a failed
/// safe-harbor candidate) and two start attempts (primary, safe harbor) — so it
/// is DERIVED from the identical [`change_policy::ChangeDeadlines`] formula
/// rather than hardcoded, and a test asserts it equals both
/// `CHANGE_CONFIG_WORST_CASE_BOUND_MS` and the `cerastream-ipc` published
/// constant of the same name.
pub const INTERNAL_TRANSITION_WORST_CASE_BOUND_MS: u64 =
    change_policy::ChangeDeadlines::PRODUCTION.worst_case_bound_ms();

// The engine facade's own production use of relocated helpers.
use self::audio::ProgramAudioBranch;
use self::bitrate_bounds::{BitrateBounds, LiveBitrateBounds};
use self::pipeline::wait_switch_gap;

// The moved #[cfg(test)] test modules reach these relocated items through
// `super::`; they have no non-test caller left in engine.rs, so gate the
// re-exports (which the pure-LOC counter excludes) to avoid unused-import errors.
#[cfg(test)]
pub(crate) use self::audio::{attach_device_audio, attach_silence_audio, resolve_audio_codec};
#[cfg(test)]
pub(crate) use self::capture::{
    auto_input_kind, capture_input_codec_token, capture_intent_from_pipeline, explicit_input_kind,
    input_kind_decoder_codec, libuvc_matched_kind, network_leg, resolve_input_kind, CaptureIntent,
};
#[cfg(test)]
pub(crate) use self::devices::{
    advertised_features, caps_for, capture_family_from_caps, capture_video_devices, current_modes,
    device_capture_kind, driver_is_hdmi_rx, map_devices_with, CaptureFamily, MAX_CAPS_PER_DEVICE,
};
#[cfg(test)]
pub(crate) use self::encode::{
    build_composition_tail_spec, build_encode_tail_spec, clamp_audio_delay_ms,
    encoder_bitrate_property, encoder_bitrate_unit, floor_bitrate_kbps, leg_output_caps, make,
    resolved_encode_wire, set_audio_delay_signed, streaming_status, video_codec_label,
};
#[cfg(test)]
pub(crate) use self::hardware::{
    default_video_codec, detect_hardware_kind, resolve_video_codec, source_kind_from_pipeline,
};
#[cfg(test)]
pub(crate) use self::meter_bridge::StreamingLevelTap;
#[cfg(test)]
pub(crate) use self::network::{
    attach_embedded_audio, build_network_video_branch, install_predecode_codec_sniffer,
    network_embedded_audio_enabled, network_source_elements, resolve_network_audio_branch,
    NetworkAudioBranch,
};
#[cfg(test)]
pub(crate) use self::pipeline::{bitrate_loop, bus_loop, egress_chunk, EgressOutcome};
#[cfg(test)]
pub(crate) use self::probe::{
    classify_gop, network_input_codec_token, NetworkCodecCell, GOP_PROBE_MAX,
};
#[cfg(test)]
pub(crate) use cerastream_core::switching::DEFAULT_AUDIO_CAPS;

/// The historical override-less leg caps on a software platform — the byte-freeze
/// [`engine::encode::leg_output_caps`] is pinned against, and the caps the
/// hardware-free tests build their legs with. Production reads the caps from
/// `leg_output_caps`, whose pixel format is the platform's.
#[cfg(test)]
const OUTPUT_CAPS: &str = "video/x-raw,format=I420,width=640,height=480,framerate=30/1";

/// The two test-pattern legs the generic first-boot profile exposes.
const LEG_A: (&str, &str) = ("a", "ball");
const LEG_B: (&str, &str) = ("b", "smpte");

/// The passive black standby leg id (Todo 7): built alongside `LEG_A`/`LEG_B` for
/// every non-composition, non-passthrough session, but excluded from
/// `live_capture_ids`, `switchable_leg`/`switch_targets` and `switch-input`
/// admission — it exists only as the `set_active_leg` target while every real
/// capture input is lost.
pub(crate) const STANDBY_LEG_ID: &str = "standby";

/// GStreamer name of the `Role::AudioDelay` identity element (set by the graph
/// builder via `identity_named("a_delay", Role::AudioDelay)`).
const AUDIO_DELAY_ELEMENT: &str = "a_delay";

/// GStreamer name of the program-audio `level` tap that feeds the meter while a
/// stream owns the ALSA device (ADR-0007 §4 `Active ⇒ Meter(StreamingLeg)`).
const PROGRAM_LEVEL_ELEMENT: &str = "program_level";

/// `level` post interval for that tap: 100 ms ⇒ ≤10 Hz, matching the idle
/// sidecar's own interval and `LevelThrottle::MIN_EMIT_INTERVAL_US`.
const PROGRAM_LEVEL_INTERVAL_NS: u64 = 100_000_000;

/// One measured manual switch: the inter-buffer gap at the `fallbackswitch` src
/// pad between the last pre-switch buffer and the first post-switch buffer.
#[derive(Default)]
struct SwitchMetrics {
    last_buffer: Option<Instant>,
    pending: Option<(String, Instant)>,
    last_gap_ms: Option<f64>,
}

pub(crate) struct Leg {
    id: String,
    sink_pad: gst::Pad,
    /// The leg's source-subtree elements, retained so a mid-stream capture-leg
    /// teardown (a vanished device) can bring them to NULL and drop them from the
    /// pipeline. Populated for capture legs; empty for the test-pattern and
    /// network legs, which are never hotplug-reconciled.
    elements: Vec<gst::Element>,
    /// Whether this is a device-backed capture leg (subject to hotplug rebind),
    /// as opposed to a test-pattern fallback or a network ingest leg.
    is_capture: bool,
    /// The device this leg holds open through libuvc — its v4l2 node is gone for
    /// the leg's life. `None` for v4l2-driven legs. See [`held_devices`].
    held_device: Option<Box<DiscoveredDevice>>,
    source_mode: Option<capture::source_mode::SourceMode>,
}

/// A live, streaming session: pipeline + transport + control threads.
pub(crate) struct Session {
    pipeline: gst::Pipeline,
    /// The program `appsink`, held so teardown can ask whether the EOS it pushed
    /// reached the end of the graph. The BUS cannot answer that here: `bus_loop`
    /// is the only party allowed to pop it (see [`teardown::drain_pipeline_eos`]).
    program_sink: gst::Element,
    allocation_router: Option<allocation_router::AllocationRouter>,
    /// Which graph shape is live. `Passthrough` sessions carry no [`Self::switch`]
    /// or [`Self::encoder`], start no bitrate thread, and report
    /// `active_encode.passthrough = true`.
    mode: SessionMode,
    /// The input `fallbackswitch` — `None` in a passthrough session (a single
    /// source is muxed straight through, so there is no switch to drive).
    switch: Option<gst::Element>,
    composition: Option<composition::CompositionSession>,
    native: composition::NativeOwner,
    /// The program encoder — `None` in a passthrough session (no re-encode). Every
    /// bitrate write site guards on this being `Some`.
    encoder: Option<gst::Element>,
    /// The watch on [`Self::encoder`]'s own `encoder-restarts` / `kernel-faults`
    /// counters (`engine::encoder_health`). `None` whenever there is nothing to
    /// watch — a passthrough session, a software encoder, or a Rockchip plugin
    /// predating the counters — and never a fabricated zero.
    encoder_health: Option<encoder_health::EncoderHealth>,
    retime: Option<RetimeCounters>,
    duplicated_advanced: bool,
    capture_suspension: Option<cerastream_ipc::events::CaptureSuspension>,
    failover_rate_policy: cerastream_ipc::events::FailoverRatePolicy,
    automatic_failover: Option<rate_adapt::AutomaticFailover>,
    bitrate_unit: BitrateUnit,
    /// The encoder's real GObject bitrate property name, resolved from the HAL
    /// at build time so every bitrate write targets the property the element
    /// actually exposes independently of its value unit.
    bitrate_property: &'static str,
    legs: Vec<Leg>,
    /// The camera a passthrough session holds open through libuvc: it has no
    /// [`Leg`] to record it on. `None` in every other mode. See [`held_devices`].
    passthrough_camera: Option<Box<DiscoveredDevice>>,
    capture_targets: BTreeMap<String, capture::CaptureLegTarget>,
    transport: Arc<dyn Transport>,
    /// The connect parameters the appsink negotiated, kept so an in-process
    /// reconnect can re-`start` the SAME transport without a config round-trip.
    transport_cfg: TransportConfig,
    /// In-process reconnect policy (ported backoff + bounded attempt window),
    /// driven by the exclusive egress worker when `reconnect_request` is raised.
    reconnect: ReconnectEpisode,
    reconnect_watchdog: reconnect_watchdog::ReconnectWatchdog,
    /// Raised (non-blocking) by the egress worker on a send failure or by the
    /// `SRTO_SNDDATA` detector; drained by the SAME worker (ADR-0009 §7.2).
    reconnect_request: Arc<AtomicBool>,
    /// The catch-up ring and the egress flags every survivability surface shares
    /// (see [`egress::EgressHandles`]).
    egress: egress::EgressHandles,
    egress_thread: Option<JoinHandle<()>>,
    switch_engine: SwitchEngine,
    metrics: Arc<Mutex<SwitchMetrics>>,
    liveness: Arc<FrameLiveness>,
    /// Chunks this session's appsink handed to the catch-up ring — what the
    /// pipeline PRODUCED, before anything downstream judged whether a link was up
    /// to carry it. Distinct from [`Self::liveness`] on purpose: that one is the
    /// ADR-0009 egress contract and only a delivered chunk advances it, so reading
    /// it as production made an all-links-down start look like a bad capture
    /// configuration.
    produced: Arc<AtomicU64>,
    /// Copied in so the session can evaluate frame liveness for its own
    /// `pipeline_playing` report without an engine handle.
    origin: Instant,
    /// Program-owned device⇄silence audio branch feeding the program `mpegtsmux`
    /// (Task 17). Present only for the `device` audio plan (a selected ALSA leg
    /// with a silence failover companion); the `default`/silence and network
    /// embedded plans mux audio without a runtime-driven switch, and `none` builds
    /// no audio at all. A session-owned actuator thread drives its `active-pad`.
    audio: Option<Arc<Mutex<ProgramAudioBranch>>>,
    audio_mix: Option<audio_mix::ProgramAudioMix>,
    mic_release: Option<Arc<mic_routes::CaptureRelease>>,
    launch: audio_mix::LaunchReport,
    /// Serialize live delay writes with the network pad handler's late tail build.
    audio_delay_ms: Arc<Mutex<i32>>,
    audio_stop: Arc<AtomicBool>,
    audio_thread: Option<JoinHandle<()>>,
    /// The incoming (pre-decode) codec token of the active source, reported as
    /// `active_encode.input_codec`. Shared behind a mutex so a network leg's pad
    /// handler (a GStreamer streaming thread with no engine handle) can resolve it
    /// after the initial status publish; a compressed capture seeds it statically
    /// at build, a raw capture leaves it `None`.
    input_codec: Arc<Mutex<Option<String>>>,
    /// The live `(min, max)` bitrate range, shared with the balancer thread as ONE
    /// atomic word so a bounds change reaches the loop whole (see
    /// [`bitrate_bounds`]). Both halves are live: the loop re-reads the pair every
    /// tick, so a min-only `reload-config` takes effect without a restart.
    bounds: Arc<LiveBitrateBounds>,
    bitrate_stop: Arc<AtomicBool>,
    bitrate_thread: Option<JoinHandle<()>>,
    /// The way to the encoder's bitrate while the bitrate loop runs: it holds the
    /// controller's target apart from the encoder's request (see [`cut_burst`]).
    /// `None` before the loop starts and in a passthrough session.
    encoder_request: Option<Arc<cut_burst::EncoderRequest>>,
    bus_stop: Arc<AtomicBool>,
    bus_thread: Option<JoinHandle<()>>,
    session_id: String,
    active: String,
    /// The active SRT receive profile / config the stream is running under (the
    /// `start.pipeline` profile name), reported on the streaming `Status` stream
    /// so CeraUI can show the operative config.
    active_profile: String,
    /// RESOLVED egress codec label (`"h264"`/`"h265"`) actually encoding, from the
    /// graph-resolved [`VideoCodec`] — reported as `active_encode.codec`, never the
    /// requested `StartParams.codec`. The reporter-of-record contract (Todo 10):
    /// the whole `encode_*` group mirrors the realized graph, set once in
    /// `build_session`.
    encode_codec: String,
    /// Realized resolution as wire `"WxH"` pixels (the [`leg_output_caps`] value,
    /// default `640x480` when unset) — `active_encode.resolution`.
    encode_resolution: String,
    /// Realized framerate in fps (the leg caps, default `30.0`) —
    /// `active_encode.framerate`.
    encode_framerate: f64,
    /// Runtime-selected decode element when transcoding a compressed capture
    /// (Todo 8's decoder-selection result); `None` for a source needing no decode.
    /// Reported as `active_encode.decoder`.
    encode_decoder: Option<String>,
    /// Disk-backed egress spool ring (Task 29), present only when `[spool]
    /// enabled`. `None` ⇒ flag OFF ⇒ the appsink→transport path is byte-identical
    /// to a build without the spool. While online the ring is bypassed and stays
    /// empty. The appsink callback holds its own `Arc` clone; this handle lets the
    /// reconnect seam drain the ring on recovery (marking the first replayed
    /// packet discontinuous). Engaging it on all-links-down is Task 31's job.
    spool: Option<Arc<DiskSpool>>,
    /// Replay-in-progress: set when a reconnect recovers an engaged spool, so the
    /// supervision loop drains the ring in bounded batches (`drain_tick`) instead
    /// of blocking the loop with one big flush. Cleared once the ring catches up
    /// (then the spool is back to live) or a mid-drain failure re-buffers.
    draining: bool,
    /// True until the first packet of the CURRENT drain session has been marked
    /// discontinuous — guarantees exactly one discontinuity rewrite across the
    /// whole (multi-tick) replay.
    drain_first_packet: bool,
    /// The GOP-preflight outcome (`"eligible"`/`"ineligible"`/`"unknown"`/
    /// `"skipped"`) reported as `active_encode.gop_probe_outcome`.
    gop_probe_outcome: &'static str,
    /// The transcode decision, retained across reconnects. Other modes name
    /// their route directly when projected onto the wire.
    transcode_reason: Option<&'static str>,
    /// The GOP-preflight duration in ms when a probe ran; `None` when skipped.
    /// Reported as `active_encode.gop_probe_ms`.
    gop_probe_ms: Option<u64>,
    /// Capture inputs currently degraded (signal-less at start, or vanished
    /// mid-stream): they are absent from [`Self::legs`] but retain their device id
    /// so the hotplug rebind can restore them (Todo 35). The stream continues on
    /// the remaining legs; this list is the "degraded, not dead" record surfaced
    /// as a non-fatal `Event::Error` notice.
    degraded_inputs: Vec<String>,
    /// The context the mid-stream rebind re-splices a returned device's leg with —
    /// `Some` only for a capture-leg transcode session, `None` for test-pattern,
    /// network, and passthrough sessions (which are never hotplug-reconciled).
    rebind: Option<capture_rebind::CaptureRebindCtx>,
    /// Set the moment every real capture input is lost and the program falls
    /// back to the passive [`STANDBY_LEG_ID`] leg; cleared the moment a real
    /// camera rejoins. Wall-clock (not monotonic) so `CaptureStatus.standby_since_ms`
    /// can report it directly as unix millis.
    standby_since: Option<std::time::SystemTime>,
    /// The `(min, max)` bitrate pair in force just before standby clamped
    /// [`Self::bounds`] to the floor, restored verbatim (or reload-adjusted, see
    /// `reload.rs`) the moment standby exits. `None` outside standby.
    standby_saved_bounds: Option<BitrateBounds>,
    /// What this session's preview branch resolved its encoder to, and why. Fixed
    /// at build time — the graph pins the element, so it never changes mid-session.
    preview_encode: preview_encode::PreviewEncodeResolution,
    pixel_audit: Option<cerastream_core::graph::Rk3588PipelineAudit>,
}

/// Test-only builder for a plugin-light session: an empty pipeline, two `identity`
/// stand-ins, and a caller-supplied transport whose `start()`/`stop()` the
/// lifecycle tests observe. No real encoder or egress — just enough structure for
/// the offloaded connect/play/teardown to run end to end.
#[cfg(test)]
impl Session {
    fn fake(transport: Arc<dyn Transport>) -> Session {
        let pipeline = gst::Pipeline::new();
        let switch = gst::ElementFactory::make("identity")
            .build()
            .expect("identity is a core GStreamer element");
        let encoder = gst::ElementFactory::make("identity")
            .build()
            .expect("identity is a core GStreamer element");
        Session {
            allocation_router: None,
            pipeline,
            program_sink: gst::ElementFactory::make("appsink")
                .build()
                .expect("appsink ships with gst-plugins-base"),
            mode: SessionMode::Transcode,
            switch: Some(switch),
            composition: None,
            native: Default::default(),
            // `identity` exposes no `encoder-restarts`, so the watch is correctly
            // absent here — the same answer a software encoder gives in production.
            encoder_health: encoder_health::EncoderHealth::probe(&encoder),
            retime: None,
            duplicated_advanced: false,
            capture_suspension: None,
            failover_rate_policy: cerastream_ipc::events::FailoverRatePolicy::Retime,
            automatic_failover: None,
            encoder: Some(encoder),
            bitrate_unit: BitrateUnit::KilobitsPerSecond,
            // `identity` stands in for the encoder, and it has no `bitrate`: naming
            // the one `guint` property it DOES carry lets the bitrate write and
            // read-back path run for real here instead of panicking on a missing
            // (or wrongly-typed) GObject property.
            bitrate_property: "sleep-time",
            legs: Vec::new(),
            passthrough_camera: None,
            capture_targets: BTreeMap::new(),
            transport,
            transport_cfg: TransportConfig::loopback(9000),
            reconnect: ReconnectEpisode::default(),
            reconnect_watchdog: Default::default(),
            reconnect_request: Arc::new(AtomicBool::new(false)),
            egress: egress::EgressHandles::for_session(2_000, 6_000_000),
            egress_thread: None,
            switch_engine: SwitchEngine::new(SwitchPolicy::default()),
            metrics: Arc::new(Mutex::new(SwitchMetrics::default())),
            liveness: Arc::new(FrameLiveness::new(DEFAULT_STALL_MS, 0)),
            produced: Arc::new(AtomicU64::new(0)),
            origin: Instant::now(),
            audio: None,
            audio_mix: None,
            mic_release: None,
            launch: audio_mix::LaunchReport::default(),
            audio_delay_ms: Arc::new(Mutex::new(0)),
            audio_stop: Arc::new(AtomicBool::new(false)),
            audio_thread: None,
            input_codec: Arc::new(Mutex::new(None)),
            bounds: Arc::new(LiveBitrateBounds::new(BitrateBounds::new(500, 6000))),
            bitrate_stop: Arc::new(AtomicBool::new(false)),
            bitrate_thread: None,
            encoder_request: None,
            bus_stop: Arc::new(AtomicBool::new(false)),
            bus_thread: None,
            session_id: String::new(),
            active: LEG_A.0.to_string(),
            active_profile: String::new(),
            encode_codec: "h264".to_string(),
            encode_resolution: "640x480".to_string(),
            encode_framerate: 30.0,
            encode_decoder: None,
            spool: None,
            draining: false,
            drain_first_packet: false,
            gop_probe_outcome: "skipped",
            transcode_reason: Some("not-compressed"),
            gop_probe_ms: None,
            degraded_inputs: Vec::new(),
            rebind: None,
            standby_since: None,
            standby_saved_bounds: None,
            preview_encode: preview_encode::PreviewEncodeResolution::default(),
            pixel_audit: None,
        }
    }

    /// A fake session whose frame counter the TEST owns, so the config-change
    /// outcome gate can be driven deterministically: pre-record frames for a
    /// session that proves itself, record none for a PLAYING-but-frozen one.
    fn fake_with_liveness(transport: Arc<dyn Transport>, liveness: Arc<FrameLiveness>) -> Session {
        let mut session = Self::fake(transport);
        session.liveness = liveness;
        session
    }

    /// A fake session whose PRODUCTION counter and egress liveness the test owns
    /// SEPARATELY — the only way to build the case the config gate used to get
    /// wrong: a graph producing normally while every egress link is down.
    fn fake_with_gate(
        transport: Arc<dyn Transport>,
        produced: Arc<AtomicU64>,
        liveness: Arc<FrameLiveness>,
    ) -> Session {
        let mut session = Self::fake_with_liveness(transport, liveness);
        session.produced = produced;
        session
    }

    /// A test-only PASSTHROUGH session: no encoder, no switch, `mode = Passthrough`.
    /// Exercises the passthrough guards (`set-bitrate`/`reload-config` non-applied,
    /// `switch-input` restart-required) and the spawn-threads split without hardware.
    fn fake_passthrough(transport: Arc<dyn Transport>) -> Session {
        let mut session = Self::fake(transport);
        session.mode = SessionMode::Passthrough;
        session.transcode_reason = None;
        session.switch = None;
        session.encoder = None;
        session.encoder_health = None;
        session.legs = Vec::new();
        session.input_codec = Arc::new(Mutex::new(Some("h264".to_string())));
        session.encode_codec = "h264".to_string();
        session.gop_probe_outcome = "eligible";
        session.gop_probe_ms = Some(1200);
        session
    }
}

/// The hook `start` builds its session through under test (see
/// [`Engine::test_session_factory`]); production always uses `build_session`.
#[cfg(test)]
type SessionFactory = dyn Fn() -> Result<Session, EngineError> + Send + Sync;

/// Test hook that stands in for the real probe-then-splice of one capture leg:
/// `Ok(Some(_))` = playable and spliced, `Ok(None)` = signal-less (degrade),
/// `Err` = a build failure. Keyed by device id so the degrade/rebind paths run
/// without hardware; production uses [`capture::probe_capture_leg_spec`] +
/// [`capture::realize_capture_leg`].
#[cfg(test)]
type LegRealizer = dyn Fn(
        &gst::Pipeline,
        &gst::Element,
        &str,
        usize,
    ) -> Result<Option<self::capture::RealizedCaptureLeg>, EngineError>
    + Send
    + Sync;

pub(crate) struct Inner {
    session: Option<Session>,
    reservations: start_attempt::Reservations,
    attempt_owner: Option<Arc<start_attempt::AttemptOwner>>,
    /// The unscoped (legacy) Start's engine identity, from its claim to its end.
    legacy_stream: Option<start_attempt::LegacyStream>,
    /// The latest stream end; cleared only when a new identity is created.
    last_end: Option<cerastream_ipc::events::StreamEnd>,
    /// The codec slot of the unscoped build being assembled, until it commits or fails.
    assembling: Option<Arc<Mutex<Option<String>>>>,
    retiring: Option<retirement::SessionRetirement>,
    last_release_deadline: Option<tokio::time::Instant>,
    state: StreamState,
    counter: u64,
    /// Session generation whose encode may be used as settled authority evidence.
    settled_encode_generation: u64,
    /// The epoch that revokes, and the memo of, the proof a publication carries.
    proofs: lifecycle::Proofs,
    /// The in-flight launch's cancel, and the path kind a Stop must cut to cancel it.
    rebuild_cancel: Option<(Arc<cerastream_transport::ReconnectCancel>, authority::CutIn)>,
    /// Cameras that were here when the change in flight claimed the stream, at least
    /// those the old graph held through libuvc. Discovery lists one of these again
    /// only after the new graph has looked for it. Empty when no change is in flight.
    rebuild_cameras: Vec<DiscoveredDevice>,
    /// The cameras that stream had already lost and was waiting for. The new one goes on
    /// waiting for them, except for a picked camera it needs at once.
    lost_cameras: Vec<DiscoveredDevice>,
    /// The camera on air as the change began. The new graph keeps it there while the
    /// picked one cannot play. `None` when no change is in flight.
    on_air_camera: Option<String>,
    stop_ledger: stop_ledger::StopLedger,
    /// The `StartParams` the live session was built from, so a `change-config`
    /// delta has something to merge onto. `None` whenever `session` is `None`.
    current_params: Option<StartParams>,
    /// Monotonic counter behind `attempt_id` on the config-change transaction.
    change_counter: u64,
    /// A `change-config` OR internal transition is between its claim and its
    /// terminal outcome. Claimed BEFORE the lifecycle mutex is taken, so a
    /// second change fails fast with the typed busy error instead of queueing
    /// behind the first — queueing would double the worst-case bound the
    /// orchestrator sizes on. Shared by both transaction kinds (Todo 10).
    change_in_flight: bool,
    /// Operator intent vs. the running projection, plus the queued
    /// internal-transition request (Todo 10) — see `engine::intent`.
    intent: intent::IntentState,
    failover_rate_policy: cerastream_ipc::events::FailoverRatePolicy,
    rate_adapt_dwell: Option<rate_adapt::AdaptDwell>,
    rate_adapt_projection: Option<StartParams>,
    rate_adapt_origin: Option<capture_resilience::ActiveIntent>,
    rate_adapt_restore_pending: bool,
    /// Failed rate-adapted restores since the last one that held. Kept apart
    /// from the resume counter passthrough and composition suspension share:
    /// their failures must not spend this budget, nor theirs this one.
    rate_adapt_attempts: u32,
    /// When the last rate-adapted restore failed; the exhausted budget
    /// refills one attempt after `RESTORE_REFILL` without another failure.
    rate_adapt_last_failure: Option<Instant>,
    /// The recovery claim and the stream it belongs to, across graph rebuilds.
    capture_transition: Option<internal_transition::ActiveTransition>,
    /// A tick already dispatched the pending request but its task has not yet
    /// claimed `change_in_flight`; prevents duplicate tasks in that gap.
    transition_scheduled: bool,
}

#[derive(Default)]
struct BufferingState {
    engaged: bool,
    warning: bool,
    last_publish_ms: u64,
}

pub struct Engine {
    cfg: Mutex<Config>,
    platform: HardwareKind,
    plan: PlatformPlan,
    inner: Arc<Mutex<Inner>>,
    bus: Arc<OnceLock<EventBus>>,
    origin: Instant,
    /// On-demand WebRTC remote-preview sessions: the concurrent cap, signaling
    /// state, and per-session ICE-failure deadline (Task 30, ADR-0002 §5).
    remote_preview: Mutex<RemoteSessionManager>,
    /// STUN config the remote tier hands to `webrtcbin` (from the unified config).
    stun: StunConfig,
    /// Local preview WebSocket availability (enabled/port/bound), set once by
    /// `run.rs` after it attempts the bind, and reported verbatim on
    /// `get-capabilities` (Todo 13). Unset (tests, no server) reports `None`.
    preview_availability: OnceLock<PreviewAvailability>,
    /// Access-unit bus the spliced preview leg pushes onto (Todo 14). Set once by
    /// `run.rs` to the preview server's publisher; unset (tests, no server) means
    /// `build_session` splices no preview leg at all (byte-identical CI path).
    preview_publisher: OnceLock<broadcast::Sender<PreviewEvent>>,
    /// Shared activation bridge between the preview server's `LegControl` and the
    /// per-session live `PreviewLeg` (Todo 14). Created once; the same handle is
    /// handed to the server in `run.rs` and populated per session here.
    preview_leg: Arc<SharedPreviewLeg>,
    /// Committed snapshot `list-devices` reads. The hotplug `GstDeviceMonitor`
    /// (`cerastream-core::sources`) feeds it; the engine only reads — it never
    /// probes hardware, and reports an empty list until a monitor commits. Held as
    /// an `Arc<std::sync::Mutex<_>>` (not the engine's parking_lot `Mutex`) so
    /// `run.rs` can hand the SAME registry to `DeviceMonitor::start`, whose worker
    /// thread commits discovered devices into it.
    device_registry: Arc<std::sync::Mutex<DeviceRegistry>>,
    /// Restartable owner of the backend-bound device monitor. It shares
    /// `device_registry` with `list-devices` and reseeds it before a backend
    /// change is acknowledged.
    audio_monitor: audio_backend::SharedAudioMonitorController,
    mic_proof: Option<Arc<mic_routes::ProofState>>,
    kept_capture: Arc<mic_routes::CaptureRelease>,
    /// Last-published egress-spool telemetry for the rate-limited buffering
    /// `Status` stream (Task 32), owned by [`Engine::buffering_tick`].
    buffering: Mutex<BufferingState>,
    /// The always-on audio-meter coordinator (ADR-0007, Todo 21): owns the idle
    /// `alsasrc → level → fakesink` sidecar + the lease FSM, driven by the run-loop
    /// tick and the stream start/stop lifecycle.
    audio_meter: Arc<Mutex<audio_meter::AudioMeter>>,
    /// Latest program-audio `level` sample, published by the session's GStreamer bus
    /// thread and consumed by [`Engine::audio_meter_tick`]. This is what keeps the
    /// meter alive while a stream owns the ALSA device (ADR-0007 §4 `Active`).
    streaming_levels: meter_bridge::StreamingLevelTap,
    meter_gate: meter_bridge::MeterGate,
    /// Monotonic ms of the last periodic liveness `Status` heartbeat, owned by
    /// [`Engine::liveness_status_tick`]. `0` until the first heartbeat fires.
    liveness_heartbeat_ms: AtomicU64,
    /// Serializes graph-changing work, so a teardown can never interleave with an
    /// in-flight build (the C2 race) and the offloaded blocking sections of one
    /// lifecycle call cannot overlap the next (C4). A legacy `start` holds it for
    /// its whole call; a scoped Start, an untargeted `stop` and `shutdown` take it
    /// after their first steps and hold it until they return; `cancel-start` holds
    /// it only to retire and tear down. A targeted Stop never takes it: the runner
    /// retires its stream under it. The short `inner` critical sections still nest
    /// INSIDE this lock and are never held across an `.await` or the blocking
    /// build/teardown.
    /// `tokio::sync::Mutex` (not `std`) keeps the guard `Send` and legal to hold
    /// across the `spawn_blocking().await` offloads. The responsive controls
    /// (`list-devices`, `set-bitrate`, `switch-*`) do NOT take it, so they stay
    /// answerable while a `start`/`stop` is mid-flight.
    lifecycle: runner::Lifecycle,
    runner: Arc<runner::Runner>,
    lifecycle_jobs: Arc<lifecycle_jobs::LifecycleJobs>,
    #[cfg(test)]
    start_validation_barrier: Mutex<Option<lifecycle_jobs::TestBarrier>>,
    #[cfg(test)]
    start_meter_barrier: Mutex<Option<lifecycle_jobs::TestBarrier>>,
    #[cfg(test)]
    start_commit_barrier: Mutex<Option<lifecycle_jobs::TestBarrier>>,
    #[cfg(test)]
    stop_match_barrier: Mutex<Option<lifecycle_jobs::TestBarrier>>,
    /// Test seam: hold a terminal path once its audio restore settled.
    #[cfg(test)]
    terminal_settled: Mutex<Option<lifecycle_jobs::TestBarrier>>,
    #[cfg(test)]
    recovery_clear_barrier: Mutex<Option<internal_transition::RecoveryClearBarrier>>,
    #[cfg(test)]
    restore_passes: Arc<std::sync::atomic::AtomicUsize>,
    /// Test seam: hold a `live_only` reload before its section, then report it.
    #[cfg(test)]
    live_reload_barrier: Mutex<Option<reload::LiveReloadBarrier>>,
    #[cfg(test)]
    live_reload_done:
        Mutex<Option<tokio::sync::oneshot::Sender<Option<cerastream_ipc::messages::ReloadLive>>>>,
    /// Test seam: Stop signals its lock entry and reports what it found there.
    #[cfg(test)]
    stop_lock_witness: Mutex<Option<lifecycle::StopLockWitness>>,
    /// Test seam: a preview capability the host platform's profile does not declare.
    #[cfg(test)]
    preview_capability_override: Mutex<Option<cerastream_hal::PreviewEncoderSpec>>,
    known_good: Mutex<change_policy::KnownGood>,
    /// Per-phase deadlines the config-change transaction runs under. Production
    /// uses [`change_policy::ChangeDeadlines::PRODUCTION`]; tests shrink them so
    /// the FSM is exercised in milliseconds rather than the real worst case.
    change_deadlines: Mutex<change_policy::ChangeDeadlines>,
    /// Test seam: when set, `start` builds its session through this hook (which
    /// can hand back a fake session whose transport sleeps in the offloaded
    /// connect, widening the lifecycle race) instead of the real
    /// GStreamer/transport assembly. Never compiled into the shipped binary.
    #[cfg(test)]
    test_session_factory: Mutex<Option<Arc<SessionFactory>>>,
    /// Test seam: when set, one capture leg's probe-then-splice is delegated to
    /// this hook (keyed by device id) instead of the real GStreamer probe/splice,
    /// so the degrade/rebind paths run without hardware. Never in the shipped
    /// binary.
    #[cfg(test)]
    test_leg_realizer: Mutex<Option<Arc<LegRealizer>>>,
    #[cfg(test)]
    layout_probe_barrier: Mutex<Option<internal_transition::RecoveryClearBarrier>>,
    #[cfg(test)]
    layout_test_spec: Mutex<Option<cerastream_core::graph::GraphSpec>>,
    #[cfg(test)]
    test_change_io: Mutex<Option<Arc<config_change::TestChangeIo>>>,
}

impl Engine {
    /// Build an idle engine around a loaded config and a resolved hardware
    /// platform (Todo 38). Production callers pass
    /// [`resolve_hardware_kind`]'s result; the `Generic` (x264enc) profile drives
    /// the software first-boot test-pattern path.
    #[must_use]
    pub fn new(cfg: Config, platform: HardwareKind) -> Self {
        let audio_backend = cfg.audio.backend;
        let stun = match cfg.preview.stun_server.clone() {
            Some(uri) => StunConfig::new(uri),
            None => StunConfig::disabled(),
        };
        let max_remote = cfg.preview.max_remote_sessions.max(1);
        let bus = Arc::new(OnceLock::new());
        let runner = Arc::new(runner::Runner::default());
        let device_registry = Arc::new(std::sync::Mutex::new(DeviceRegistry::new(Arc::new(
            DeviceEventPublisher {
                bus: Arc::clone(&bus),
            },
        ))));
        Self {
            cfg: Mutex::new(cfg),
            platform,
            plan: PlatformPlan::new(platform),
            inner: Arc::new(Mutex::new(Inner {
                session: None,
                reservations: start_attempt::Reservations::default(),
                attempt_owner: None,
                legacy_stream: None,
                last_end: None,
                assembling: None,
                retiring: None,
                last_release_deadline: None,
                state: StreamState::Idle,
                counter: 0,
                settled_encode_generation: 0,
                proofs: lifecycle::Proofs::default(),
                rebuild_cancel: None,
                rebuild_cameras: Vec::new(),
                lost_cameras: Vec::new(),
                on_air_camera: None,
                stop_ledger: stop_ledger::StopLedger::default(),
                current_params: None,
                change_counter: 0,
                change_in_flight: false,
                intent: intent::IntentState::default(),
                failover_rate_policy: cerastream_ipc::events::FailoverRatePolicy::Retime,
                rate_adapt_dwell: None,
                rate_adapt_projection: None,
                rate_adapt_origin: None,
                rate_adapt_restore_pending: false,
                rate_adapt_attempts: 0,
                rate_adapt_last_failure: None,
                capture_transition: None,
                transition_scheduled: false,
            })),
            bus: Arc::clone(&bus),
            origin: Instant::now(),
            remote_preview: Mutex::new(RemoteSessionManager::with_capacity(max_remote)),
            stun,
            preview_availability: OnceLock::new(),
            preview_publisher: OnceLock::new(),
            preview_leg: Arc::new(SharedPreviewLeg::new()),
            device_registry: Arc::clone(&device_registry),
            audio_monitor: Arc::new(Mutex::new(
                audio_backend::AudioMonitorController::production(device_registry),
            )),
            mic_proof: mic_routes::ProofState::for_service().map(Arc::new),
            buffering: Mutex::new(BufferingState::default()),
            audio_meter: Arc::new(Mutex::new(audio_meter::AudioMeter::with_backend(
                audio_backend,
            ))),
            streaming_levels: meter_bridge::StreamingLevelTap::default(),
            meter_gate: meter_bridge::MeterGate::default(),
            liveness_heartbeat_ms: AtomicU64::new(0),
            lifecycle: runner::Lifecycle::new(Arc::clone(&runner)),
            runner,
            lifecycle_jobs: Arc::new(lifecycle_jobs::LifecycleJobs::default()),
            #[cfg(test)]
            start_validation_barrier: Mutex::new(None),
            #[cfg(test)]
            start_meter_barrier: Mutex::new(None),
            #[cfg(test)]
            start_commit_barrier: Mutex::new(None),
            #[cfg(test)]
            stop_match_barrier: Mutex::new(None),
            #[cfg(test)]
            terminal_settled: Mutex::new(None),
            #[cfg(test)]
            recovery_clear_barrier: Mutex::new(None),
            #[cfg(test)]
            restore_passes: Arc::default(),
            #[cfg(test)]
            live_reload_barrier: Mutex::new(None),
            #[cfg(test)]
            live_reload_done: Mutex::new(None),
            #[cfg(test)]
            stop_lock_witness: Mutex::new(None),
            #[cfg(test)]
            preview_capability_override: Mutex::new(None),
            known_good: Mutex::new(change_policy::KnownGood::default()),
            kept_capture: Arc::default(),
            change_deadlines: Mutex::new(change_policy::ChangeDeadlines::PRODUCTION),
            #[cfg(test)]
            test_session_factory: Mutex::new(None),
            #[cfg(test)]
            test_leg_realizer: Mutex::new(None),
            #[cfg(test)]
            layout_probe_barrier: Mutex::new(None),
            #[cfg(test)]
            layout_test_spec: Mutex::new(None),
            #[cfg(test)]
            test_change_io: Mutex::new(None),
        }
    }

    /// Build an idle engine with the board's quirks in its session plan.
    #[must_use]
    pub fn with_board(
        cfg: Config,
        platform: HardwareKind,
        board: Option<cerastream_hal::platform::BoardId>,
    ) -> Self {
        let mut engine = Self::new(cfg, platform);
        engine.plan = PlatformPlan::with_board(platform, board);
        engine
    }

    /// Attach the IPC event bus so the engine can publish runtime events. Called
    /// once, after the server is built and before it serves.
    pub fn set_bus(&self, bus: EventBus) {
        bus.initialize_lifecycle();
        let _ = self.bus.set(bus);
    }

    /// The shared device registry `list-devices` reads, handed to
    /// `DeviceMonitor::start` in `run.rs` so the hotplug worker commits discovered
    /// capture devices into the SAME registry the engine reports from.
    #[must_use]
    pub fn device_registry(&self) -> Arc<std::sync::Mutex<DeviceRegistry>> {
        Arc::clone(&self.device_registry)
    }

    /// Committed registry entries only — unlike `list-devices` this does NOT
    /// merge libuvc-held devices, so it reports discovery progress, not the
    /// operator-visible list.
    #[must_use]
    pub fn device_count(&self) -> usize {
        self.device_registry_guard().len()
    }

    fn device_registry_guard(&self) -> std::sync::MutexGuard<'_, DeviceRegistry> {
        self.device_registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn publish(&self, event: Event) {
        if let Some(bus) = self.bus.get() {
            bus.publish(event);
        }
    }

    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }
}

#[async_trait]
impl EngineControl for Engine {
    fn serving(self: Arc<Self>) {
        self.runner.install(&self);
    }

    fn authority_snapshot(&self, bus: &EventBus) -> Option<cerastream_ipc::events::EventEnvelope> {
        self.read_authority_snapshot(bus)
    }

    fn lifecycle_permit(&self) -> Result<Option<Box<dyn Send>>, EngineError> {
        let permit = self.lifecycle_jobs.admit()?;
        Ok(Some(Box::new(permit)))
    }

    fn leaving(&self) -> bool {
        self.lifecycle_jobs.leaving()
    }

    async fn prepare_start(
        &self,
        connection: cerastream_ipc::start_attempt::StartConnection,
    ) -> Result<cerastream_ipc::start_attempt::PrepareStartResult, EngineError> {
        self.prepare_start_impl(connection)
    }

    fn start_connection_closed(&self, connection: cerastream_ipc::start_attempt::StartConnection) {
        self.close_start_connection(connection);
    }

    async fn start_attempt(
        &self,
        params: StartParams,
        id: cerastream_ipc::start_attempt::StartAttemptId,
        connection: cerastream_ipc::start_attempt::StartConnection,
    ) -> Result<StartResult, EngineError> {
        self.start_attempt_impl(params, id, connection, None).await
    }

    async fn start_verified_attempt(
        &self,
        params: StartParams,
        id: cerastream_ipc::start_attempt::StartAttemptId,
        connection: cerastream_ipc::start_attempt::StartConnection,
        proofs: Vec<String>,
    ) -> Result<StartResult, EngineError> {
        self.start_attempt_impl(params, id, connection, Some(proofs))
            .await
    }

    async fn cancel_start(
        &self,
        params: cerastream_ipc::start_attempt::CancelStart,
    ) -> Result<cerastream_ipc::start_attempt::CancelStart, EngineError> {
        self.cancel_start_impl(params).await
    }

    async fn set_audio_mix(
        &self,
        params: cerastream_ipc::messages::SetAudioMixParams,
    ) -> Result<cerastream_ipc::messages::SetAudioMixResult, EngineError> {
        self.set_audio_mix_impl(params)
    }

    async fn get_audio_mix(
        &self,
    ) -> Result<cerastream_ipc::messages::GetAudioMixResult, EngineError> {
        self.get_audio_mix_impl()
    }

    async fn start(&self, params: StartParams) -> Result<StartResult, EngineError> {
        self.start_impl(params).await
    }

    async fn check_mic_routes(
        &self,
        params: cerastream_ipc::mic_routes::CheckMicRoutesParams,
    ) -> Result<cerastream_ipc::mic_routes::CheckMicRoutesResult, EngineError> {
        self.check_mic_routes_impl(params).await
    }

    async fn stop(&self, params: Option<StopParams>) -> Result<StopResult, EngineError> {
        self.stop_impl(params).await
    }

    async fn reload_config(
        &self,
        params: ReloadConfigParams,
    ) -> Result<ReloadConfigResult, EngineError> {
        self.reload_config_impl(params).await
    }

    async fn set_bitrate(&self, params: SetBitrateParams) -> Result<SetBitrateResult, EngineError> {
        self.set_bitrate_impl(&params)
    }

    async fn request_keyframe(&self) -> Result<RequestKeyframeResult, EngineError> {
        let encoder = {
            let inner = self.inner.lock();
            let session = inner.session.as_ref().ok_or(EngineError::NotStreaming)?;
            session.encoder.clone().ok_or_else(|| {
                EngineError::ParamsInvalid(
                    "passthrough-restart-required: request-keyframe is unavailable during a \
                     same-codec passthrough stream; restart with transcoding to force a keyframe"
                        .to_string(),
                )
            })?
        };
        let src = encoder.static_pad("src").ok_or_else(|| {
            EngineError::Internal("program encoder has no static src pad".to_string())
        })?;
        let event = gstreamer_video::UpstreamForceKeyUnitEvent::builder()
            .all_headers(true)
            .build();
        let applied = src.send_event(event);
        Ok(RequestKeyframeResult { applied })
    }

    async fn change_config(
        &self,
        params: ChangeConfigParams,
    ) -> Result<ChangeConfigResult, EngineError> {
        self.change_config_impl(params).await
    }

    async fn get_change_receipt(
        &self,
        key: ChangeReceiptKey,
    ) -> Result<ChangeReceipt, EngineError> {
        Ok(self.change_receipt(&key))
    }

    async fn ack_change_receipt(
        &self,
        key: ChangeReceiptKey,
    ) -> Result<AckChangeReceiptResult, EngineError> {
        Ok(self.acknowledge_change_receipt(&key))
    }

    async fn switch_input(
        &self,
        params: SwitchInputParams,
    ) -> Result<SwitchInputResult, EngineError> {
        // The gap wait spins up to 500 ms — it must run OUTSIDE the `inner`
        // lock (or every other IPC call and the watchdog ping block on it) and
        // off the async worker (it sleeps), hence the metrics Arc extraction
        // and spawn_blocking.
        let metrics = {
            let mut inner = self.inner.lock();
            let session = inner.session.as_mut().ok_or(EngineError::NotStreaming)?;
            // Passthrough and composition deliberately have no program switch;
            // each refuses this unrelated actuator with its own stable remedy.
            let Some(switch) = session.switch.clone() else {
                let reason = match session.mode {
                    SessionMode::Passthrough => {
                        "passthrough-restart-required: switch-input is unavailable during a \
                         same-codec passthrough stream; restart the stream to change source"
                    }
                    SessionMode::Composition => {
                        "composition-restart-required: switch-input does not change composition; \
                         use change-config.composition to replace the secondary input"
                    }
                    SessionMode::Transcode => {
                        "switch-input unavailable: transcode session has no video switch"
                    }
                };
                return Err(EngineError::ParamsInvalid(reason.to_string()));
            };
            let pad = session
                .switch_target_pad(&params.input_id)
                .cloned()
                .ok_or_else(|| EngineError::DeviceNotFound(params.input_id.clone()))?;
            let mut next_switch = session.switch_engine.clone();
            next_switch
                .switch_to(&params.input_id)
                .map_err(|e| EngineError::Internal(format!("switch: {e}")))?;
            {
                let mut m = session.metrics.lock();
                let pre = m.last_buffer.unwrap_or_else(Instant::now);
                switch
                    .set_property_checked("active-pad", &pad)
                    .map_err(encode::property_error)?;
                m.pending = Some((params.input_id.clone(), pre));
            }
            session.switch_engine = next_switch;
            session.active = params.input_id.clone();
            session.note_operator_switch(&params.input_id);
            let metrics = Arc::clone(&session.metrics);
            inner.intent.on_switch_input(&params.input_id);
            metrics
        };
        let gap_ms = tokio::task::spawn_blocking(move || wait_switch_gap(&metrics))
            .await
            .unwrap_or(None);
        cerastream_core::jlog!(
            Info,
            "switch-input -> {} gap_ms={:.2}",
            params.input_id,
            gap_ms.unwrap_or(f64::NAN)
        );
        self.publish(Event::Switch {
            seq: 0,
            active_input: params.input_id.clone(),
            mode: params.mode,
            reason: Some("manual".to_string()),
            media_class: None,
        });
        Ok(SwitchInputResult {
            active_input: params.input_id,
            mode: params.mode,
        })
    }

    async fn list_switch_targets(
        &self,
    ) -> Result<cerastream_ipc::session_switch::ListSwitchTargetsResult, EngineError> {
        Ok(self
            .inner
            .lock()
            .session
            .as_ref()
            .map(Session::list_switch_targets)
            .unwrap_or_default())
    }

    async fn set_meter_targets(
        &self,
        params: SetMeterTargetsParams,
    ) -> Result<SetMeterTargetsResult, EngineError> {
        self.apply_meter_targets(params).await
    }

    async fn switch_audio(
        &self,
        params: SwitchAudioParams,
    ) -> Result<SwitchAudioResult, EngineError> {
        if let Some(leg) = params.input_id.clone() {
            return self.rebind_audio_leg(leg, params).await;
        }
        let mode = params.mode.unwrap_or_default();
        // Held through the event, so no switch of a stopped session is announced.
        let inner = self.inner.lock();
        let session = inner
            .session
            .as_ref()
            .filter(|_| inner.state != StreamState::Stopping)
            .ok_or(EngineError::NotStreaming)?;
        if session.audio_mix.is_some() {
            return Err(EngineError::ParamsInvalid(
                "audio-mix-active: switch-audio is unavailable while mixing inputs".into(),
            ));
        }
        let branch = session
            .audio
            .as_ref()
            .ok_or_else(|| EngineError::AudioDeviceNotFound(params.audio_input_id.clone()))?;
        let active = branch.lock().set_active_by_id(&params.audio_input_id)?;
        self.publish(Event::Switch {
            seq: 0,
            active_input: active.clone(),
            mode,
            reason: Some("manual".to_string()),
            media_class: Some(MediaClass::Audio),
        });
        Ok(SwitchAudioResult {
            active_audio_input: active,
            mode,
            bound_device: None,
        })
    }

    async fn list_devices(
        &self,
        _params: Option<ListDevicesParams>,
    ) -> Result<ListDevicesResult, EngineError> {
        Ok(self.list_devices_result())
    }

    async fn set_edid_profile(
        &self,
        params: SetEdidProfileParams,
    ) -> Result<SetEdidProfileResult, EngineError> {
        self.set_edid_profile_impl(params).await
    }

    async fn preview_session(
        &self,
        params: PreviewSessionParams,
    ) -> Result<PreviewSessionResult, EngineError> {
        match params {
            PreviewSessionParams::Start { tier } => self.preview_start(tier),
            PreviewSessionParams::Signal {
                session_id,
                sdp,
                ice,
            } => self.preview_signal(session_id, sdp, ice),
            PreviewSessionParams::Stop { session_id } => self.preview_stop(session_id),
        }
    }

    async fn get_capabilities(&self) -> Result<GetCapabilitiesResult, EngineError> {
        self.capabilities_impl()
    }

    async fn audio_meter_snapshot(&self) -> Option<Event> {
        self.meter_hydration()
    }
}

// Tests live under `engine/tests/` (a `tests` dir the pure-LOC counter excludes)
// yet stay DIRECT children of `engine` via `#[path]`, so their `use super::*` is
// unchanged. File-scope `#[path]` is relative to this file's dir (`src/`).
#[cfg(test)]
#[path = "engine/tests/general.rs"]
mod tests;

#[cfg(test)]
#[path = "engine/tests/assembly_freeze.rs"]
mod assembly_freeze_tests;

#[cfg(test)]
#[path = "engine/tests/output_route.rs"]
mod output_route_tests;

#[cfg(test)]
#[path = "engine/tests/audio_mix_wire.rs"]
mod audio_mix_wire_tests;

#[cfg(test)]
#[path = "engine/tests/audio_mix.rs"]
mod audio_mix_tests;

#[cfg(test)]
#[path = "engine/tests/audio_delay.rs"]
mod audio_delay_tests;

#[cfg(test)]
#[path = "engine/tests/session_switch.rs"]
mod session_switch_tests;

#[cfg(test)]
#[path = "engine/tests/audio_backend.rs"]
mod audio_backend_tests;

#[cfg(test)]
#[path = "engine/tests/discontinuity.rs"]
mod discontinuity_tests;

/// The stop tail — the three bounded drains that make a teardown end on an
/// access-unit boundary (`teardown.rs`).
#[cfg(test)]
#[path = "engine/tests/stop_tail.rs"]
mod stop_tail_tests;

/// Todo 8 — the live preview branch's HAL-routed encoder selection: the four-way
/// fallback taxonomy, the semantic `reload-config` round trip, and default-off.
#[cfg(test)]
#[path = "engine/tests/preview_encode.rs"]
mod preview_encode_tests;

/// Task 31 — all-links-down detection + spool/drain coordination. These drive the
/// real production seams (`egress_chunk` producer, `drain_next`/`mark_chunk_
/// discontinuous`, and `Engine::{reconnect_tick,drain_tick}`) end to end.
#[cfg(test)]
#[path = "engine/tests/spool_coordination.rs"]
mod spool_coordination_tests;

/// Todo 8 — dynamic capture-format resolution + canonical input ids. Pure and
/// hardware-free: the format matrix, the explicit-override rule, the intent
/// reverse-map, the engine-typed device kind, and the `list-devices` ⊆
/// `switch-input` id-namespace contract (no GStreamer, no devices required).
#[cfg(test)]
#[path = "engine/tests/capture_source.rs"]
mod capture_source_tests;

/// Todo 35 (L6) — capture-leg resilience. The characterization proves the
/// fatal-signal-less-leg bug (one `not-negotiated` leg fails the whole switched
/// pipeline); the behavior tests prove the probe-before-splice degrade policy
/// (signal-less start survives with a playable leg, only-source-missing keeps the
/// typed failure, vanish→return rejoins on hotplug).
#[cfg(test)]
#[path = "engine/tests/capture_resilience.rs"]
mod capture_resilience_tests;

#[cfg(test)]
#[path = "engine/tests/capture_failover.rs"]
mod capture_failover;

#[cfg(test)]
#[path = "engine/tests/capture_failover_matrix.rs"]
mod capture_failover_matrix;

/// Todo 9 (device-quality wave 3) — the `change-config` transaction FSM: the pure
/// policy half (deadlines, outcome gate, known-good, delta merge) and every path
/// through the transaction against a planned fake-session factory.
#[cfg(test)]
#[path = "engine/tests/config_change.rs"]
mod config_change_tests;

#[cfg(test)]
#[path = "engine/tests/composition_geometry_native.rs"]
mod composition_geometry_native_tests;
#[cfg(test)]
#[path = "engine/tests/composition_geometry.rs"]
mod composition_geometry_tests;
/// Media-island composition mode — graph shape, property-only layout changes,
/// secondary rebind routing, typed refusals, and READY-trial feature gating.
#[cfg(test)]
#[path = "engine/tests/composition.rs"]
mod composition_tests;

/// Todo 11b — composition suspend/resume: the grace-then-suspend,
/// stable-dwell-then-resume, max-attempts-then-stay-suspended state machine
/// riding todo 10's internal-transition primitive.
#[cfg(test)]
#[path = "engine/tests/composition_suspend.rs"]
mod composition_suspend_tests;

/// `hdmirx.setEdidProfile` — the write/verify/persist transaction over a fake
/// receiver, both independent capture-active refusals, restore-on-verify-failure,
/// and the fail-soft persisted config.
#[cfg(test)]
#[path = "engine/tests/hdmirx.rs"]
mod hdmirx_tests;

/// Todo 21 (device-quality wave 3) — ADR-0009 transport survivability: the RAM
/// catch-up ring's sizing/overflow/skip-to-live/discontinuity contract, the
/// exclusive egress worker's liveness + resume + terminal semantics, and the
/// concurrency stress cases (blocked send during stop, rapid reconnect,
/// producer-faster-than-drain, clear-vs-append).
#[cfg(test)]
#[path = "engine/tests/transport_survivability.rs"]
mod transport_survivability_tests;

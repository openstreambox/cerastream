use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cerastream_core::config::{AudioBackend, Config};
use cerastream_core::graph::{
    self, AudioCodec, EncodeSpec, Framerate, GraphSpec, Overrides, PlatformProfile, Resolution,
    Role, SourceKind, VideoCodec,
};
use cerastream_core::preview::{MPP_ENCODERS, MPP_TAP_FORMAT};
use cerastream_core::sources::InputKind;
use cerastream_core::sources::{
    mode_from_bt, BtTimings, CapsEntry, CapsSummary, DeviceKind, DeviceRegistry, DiscoveredDevice,
    DvProbe, NullSink, PlatformHints,
};
use cerastream_hal::{BitrateUnit, HardwareKind, VideoSourceDescriptor};
use cerastream_ipc::constants::{PIPEWIRE_CAPTURE_FEATURE, VIDEO_PASSTHROUGH_ON_FEATURE};
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::DeviceChange;
use cerastream_ipc::messages::{
    BalancerAlgorithm, BitrateConfig as IpcBitrate, BitrateControl, CaptureDeviceKind,
    DeviceTransport, EncoderGateStatus, GetCapabilitiesResult, InputMode, PreviewAvailability,
    ReloadConfigParams, SetBitrateParams, SrtConfig, StartParams, StreamState, SwitchInputParams,
    VideoCodec as WireVideoCodec, VideoPassthrough,
};
use cerastream_ipc::EventBus;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gstreamer as gst;
use gstreamer::prelude::*;
use tokio::sync::Notify;

use cerastream_core::sources::DeliverableModes;

use crate::engine::audio::ResolvedAudioDevice;
use crate::engine::devices::no_deliverable_verdict;
use crate::engine::egress::EgressHandles;

use super::{
    advertised_features, build_encode_tail_spec, caps_for, capture_intent_from_pipeline,
    classify_gop, current_modes, decide_passthrough, default_video_codec, detect_hardware_kind,
    device_capture_kind, driver_is_hdmi_rx, encoder_bitrate_property, encoder_bitrate_unit,
    hardware_override_warning, leg_output_caps, libuvc_matched_kind, map_devices_with,
    resolve_hardware_kind, resolve_overrides, resolve_session_encode, resolve_video_codec,
    resolved_encode_wire, select_idle_device, source_kind_from_pipeline, splice_preview,
    static_passthrough_eligibility, streaming_status, video_codec_label, ActiveEncode,
    CaptureIntent, Engine, Event, GopProbe, HardwareProbes, IdleBuildOutcome, IdlePreviewBuilder,
    LegControl, PassthroughDecision, PassthroughIneligible, PreviewActivation, PreviewLegSpec,
    PreviewSourceFailure, ResolvedEncode, Session, SessionFactory, SharedPreviewLeg,
    StreamingLevelTap, GOP_PROBE_MAX, OUTPUT_CAPS,
};

/// Todo 7 (device-quality wave 3) — GREEN-FIRST characterization of the whole
/// `list-devices` wire projection against committed fixtures, so ADR-0008's
/// `physical_group_id` can be proven ADDITIVE: nothing already on the wire may
/// move when the field lands. Declared here, beside the other `map_devices_with`
/// projection tests, rather than in `engine.rs` — a `#[path]` mod declaration
/// costs PURE LOC there, and `engine.rs` is at its no-regrowth register ceiling.
#[path = "device_projection_snapshots.rs"]
mod device_projection_snapshots;

#[tokio::test]
async fn registry_hotplug_transitions_reach_device_event_subscribers() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let event_bus = EventBus::new();
    engine.set_bus(event_bus.clone());
    let mut events = event_bus.subscribe();
    let device =
        DiscoveredDevice::audio("DJI MIC MINI", "hw:CARD=USB Audio").with_alsa_card_id("USB Audio");
    let now = Instant::now();

    {
        let registry = engine.device_registry();
        let mut registry = registry.lock().expect("device registry lock");
        registry.observe_added(device.clone(), now);
        registry.flush(now + Duration::from_secs(1));
    }
    let added = tokio::time::timeout(Duration::from_secs(1), events.recv())
        .await
        .expect("a committed registry add must reach the IPC device topic")
        .expect("event bus remains open");
    assert!(matches!(
        added.params,
        Event::Device {
            change: DeviceChange::Added,
            ..
        }
    ));

    {
        let registry = engine.device_registry();
        let mut registry = registry.lock().expect("device registry lock");
        registry.observe_removed(&device.id, now + Duration::from_secs(2));
        registry.flush(now + Duration::from_secs(3));
    }
    let removed = tokio::time::timeout(Duration::from_secs(1), events.recv())
        .await
        .expect("a committed registry removal must reach the IPC device topic")
        .expect("event bus remains open");
    assert!(matches!(
        removed.params,
        Event::Device {
            change: DeviceChange::Removed,
            ..
        }
    ));
}

/// A registry holding `device` as a committed entry, hardware-free: a
/// zero-debounce window so a single observe+flush commits immediately.
fn registry_with(device: DiscoveredDevice) -> DeviceRegistry {
    registry_with_devices(vec![device])
}

fn registry_with_devices(devices: Vec<DiscoveredDevice>) -> DeviceRegistry {
    let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
    let now = Instant::now();
    for device in devices {
        registry.observe_added(device, now);
    }
    registry.flush(now);
    registry
}

/// Observable hooks the lifecycle tests share: a `transport.stop()` counter
/// (proof a committed session was actually torn down), a controllable connect
/// delay so `start`'s offloaded connect stays in flight while the test probes
/// concurrency, an entry signal, and an overlap flag a teardown sets if it ever
/// runs while the connect is still mid-flight.
struct SpyTransport {
    stopped: Arc<AtomicUsize>,
    connect_delay: Duration,
    in_connect: Arc<AtomicBool>,
    connect_started: Arc<Notify>,
    overlap: Arc<AtomicBool>,
}

impl Transport for SpyTransport {
    fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
        self.in_connect.store(true, Ordering::SeqCst);
        self.connect_started.notify_one();
        if !self.connect_delay.is_zero() {
            std::thread::sleep(self.connect_delay);
        }
        self.in_connect.store(false, Ordering::SeqCst);
        Ok(())
    }
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        // Err every tick keeps the bitrate loop off the fake (`identity`)
        // encoder, which has no `bitrate` property.
        Err(TransportError::NotConnected)
    }
    fn stop(&self) {
        if self.in_connect.load(Ordering::SeqCst) {
            self.overlap.store(true, Ordering::SeqCst);
        }
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }
}

/// The shared atomics a test reads after driving the engine, plus a factory
/// that builds `start`'s session around a [`SpyTransport`] carrying them.
struct LifecycleProbe {
    stopped: Arc<AtomicUsize>,
    in_connect: Arc<AtomicBool>,
    connect_started: Arc<Notify>,
    overlap: Arc<AtomicBool>,
}

fn lifecycle_probe(connect_delay: Duration) -> (LifecycleProbe, Arc<SessionFactory>) {
    let stopped = Arc::new(AtomicUsize::new(0));
    let in_connect = Arc::new(AtomicBool::new(false));
    let connect_started = Arc::new(Notify::new());
    let overlap = Arc::new(AtomicBool::new(false));
    let probe = LifecycleProbe {
        stopped: Arc::clone(&stopped),
        in_connect: Arc::clone(&in_connect),
        connect_started: Arc::clone(&connect_started),
        overlap: Arc::clone(&overlap),
    };
    let factory: Arc<SessionFactory> = Arc::new(move || {
        let transport: Arc<dyn Transport> = Arc::new(SpyTransport {
            stopped: Arc::clone(&stopped),
            connect_delay,
            in_connect: Arc::clone(&in_connect),
            connect_started: Arc::clone(&connect_started),
            overlap: Arc::clone(&overlap),
        });
        Ok(Session::fake(transport))
    });
    (probe, factory)
}

fn race_start_params() -> StartParams {
    StartParams {
        pipeline: "generic_test_pattern".to_string(),
        srt: SrtConfig {
            host: "127.0.0.1".to_string(),
            port: 9000,
            streamid: None,
            latency_ms: 200,
            latency_max_ms: None,
            reduced_packet_size: None,
            fec: None,
            receiver_supports_fec: false,
        },
        bitrate: IpcBitrate {
            min_bitrate: 500,
            max_bitrate: 6000,
            balancer: BalancerAlgorithm::Adaptive,
        },
        input_id: None,
        codec: None,
        resolution: None,
        framerate: None,
        audio: None,
        video_passthrough: None,
        input_mode: None,
        composition: None,
        failover_rate_policy: None,
    }
}

#[path = "attempt_start.rs"]
mod attempt_start;
#[path = "capture_default_geometry.rs"]
mod capture_default_geometry;
#[path = "live_apply_camera_return.rs"]
mod live_apply_camera_return;
#[path = "network_default_geometry.rs"]
mod network_default_geometry;
#[path = "network_srt_retry.rs"]
mod network_srt_retry;
#[path = "passthrough_probe.rs"]
mod passthrough_probe;
#[path = "passthrough_start.rs"]
mod passthrough_start;

#[tokio::test]
async fn cancel_unknown_attempt_cannot_stop_a_live_legacy_stream() {
    use cerastream_ipc::dispatch::{handle_method, HandshakeConfig};

    gstreamer::init().unwrap();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let (probe, factory) = lifecycle_probe(Duration::ZERO);
    engine.set_test_session_factory(factory);
    engine.start(race_start_params()).await.unwrap();

    let outcome = handle_method(
        &engine,
        &HandshakeConfig::default(),
        true,
        "cancel-start",
        Some(serde_json::json!({"attempt_id": "987fa037-ff9a-4dfa-b1e3-1c23ef05a6ca"})),
    )
    .await;
    let stop_count_before_operator_stop = probe.stopped.load(Ordering::SeqCst);
    let state_before_operator_stop = engine.inner.lock().state;
    engine.stop(None).await.unwrap();
    let refusal = serde_json::to_value(outcome.unwrap_err().into_response(None)).unwrap();
    assert_eq!(
        refusal["error"]["data"]["code"],
        "cerastream.state.not_owner"
    );
    assert_eq!(refusal["error"]["code"], -32007);
    assert_eq!(state_before_operator_stop, StreamState::Streaming);
    assert_eq!(stop_count_before_operator_stop, 0);
    assert_eq!(probe.stopped.load(Ordering::SeqCst), 1);
}

fn encoder_factory(resolved: &ResolvedEncode) -> String {
    let idx = resolved
        .base
        .role_index(Role::Encoder)
        .expect("graph builder produced an encoder");
    resolved.base.elements[idx].factory.clone()
}

#[test]
fn codec_field_selects_hw_encoder_per_resolved_platform() {
    let h264 = [
        (HardwareKind::Rk3588, "mpph264enc"),
        (HardwareKind::N100, "qsvh264enc"),
        (HardwareKind::Jetson, "nvv4l2h264enc"),
        (HardwareKind::Generic, "x264enc"),
    ];
    for (platform, expected) in h264 {
        let mut params = race_start_params();
        params.codec = Some(WireVideoCodec::H264);
        let resolved = resolve_session_encode(platform, &params).expect("h264 encode resolves");
        assert_eq!(encoder_factory(&resolved), expected, "{platform:?} h264");
    }

    let hw_h265 = [
        (HardwareKind::Rk3588, "mpph265enc"),
        (HardwareKind::N100, "qsvh265enc"),
        (HardwareKind::Jetson, "nvv4l2h265enc"),
    ];
    for (platform, expected) in hw_h265 {
        let mut params = race_start_params();
        params.codec = Some(WireVideoCodec::H265);
        let resolved = resolve_session_encode(platform, &params).expect("h265 encode resolves");
        assert_eq!(encoder_factory(&resolved), expected, "{platform:?} h265");
    }
}

#[test]
fn unsupported_codec_is_a_named_params_refusal_while_supported_codec_resolves() {
    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H264);
    assert!(resolve_session_encode(HardwareKind::Rk3588, &params).is_ok());

    params.codec = Some(WireVideoCodec::Av1);
    let error = resolve_session_encode(HardwareKind::Rk3588, &params)
        .expect_err("AV1 has no RK3588 encoder capability");
    assert!(
        matches!(error, EngineError::ParamsInvalid(ref message) if message.starts_with("codec-unsupported:") && message.contains("av1")),
        "the refusal must be typed and name the codec: {error:?}"
    );
}

#[test]
fn encoder_bitrate_property_is_the_real_gobject_name_per_platform() {
    let expected: &[(HardwareKind, &str)] = &[
        (HardwareKind::Rk3588, "bitrate"),
        (HardwareKind::N100, "bitrate"),
        (HardwareKind::Generic, "bitrate"),
    ];
    for (platform, property) in expected {
        assert_eq!(
            encoder_bitrate_property(
                super::platform_plan::PlatformPlan::new(*platform),
                VideoCodec::H264,
            ),
            *property,
            "{platform:?} h264"
        );
    }
    for platform in [HardwareKind::Rk3588, HardwareKind::N100] {
        assert_eq!(
            encoder_bitrate_property(
                super::platform_plan::PlatformPlan::new(platform),
                VideoCodec::H265,
            ),
            "bitrate",
            "{platform:?} h265"
        );
    }
}

#[test]
fn resolution_framerate_overrides_reach_leg_caps_via_config_mapping() {
    let mut params = race_start_params();
    params.resolution = Some("1920x1080".to_string());
    params.framerate = Some(29.97);
    let overrides = resolve_overrides(&params).expect("supported res/fps");
    let caps = leg_output_caps(&overrides, HardwareKind::Generic);
    assert!(caps.contains("width=1920"), "{caps}");
    assert!(caps.contains("height=1080"), "{caps}");
    assert!(
        caps.contains("framerate=7013/234"),
        "29.97 lands as the exact corpus fraction: {caps}"
    );

    let mut params = race_start_params();
    params.framerate = Some(59.94);
    let overrides = resolve_overrides(&params).expect("supported fps");
    assert!(
        leg_output_caps(&overrides, HardwareKind::Generic).contains("framerate=60000/1001"),
        "59.94 lands as 60000/1001"
    );
}

#[test]
fn unsupported_resolution_or_framerate_is_typed_params_invalid() {
    let mut params = race_start_params();
    params.resolution = Some("1024x768".to_string());
    assert!(matches!(
        resolve_overrides(&params),
        Err(EngineError::ParamsInvalid(_))
    ));

    let mut params = race_start_params();
    params.framerate = Some(24.0);
    match resolve_overrides(&params) {
        Err(EngineError::ParamsInvalid(_)) => {}
        other => panic!("expected ParamsInvalid, got {other:?}"),
    }
}

#[test]
fn absent_encode_fields_keep_prior_defaults() {
    assert_eq!(
        leg_output_caps(&Overrides::default(), HardwareKind::Generic),
        OUTPUT_CAPS
    );
    assert_eq!(
        default_video_codec(PlatformProfile::Generic),
        VideoCodec::H264
    );
    let resolved = resolve_session_encode(HardwareKind::Generic, &race_start_params())
        .expect("generic default encode resolves");
    assert_eq!(
        encoder_factory(&resolved),
        "x264enc",
        "generic default encoder stays x264enc"
    );
    assert_eq!(
        encoder_bitrate_unit(&resolved.base),
        BitrateUnit::KilobitsPerSecond
    );
}

#[test]
fn active_encode_wire_reflects_resolved_codec_and_dimensions() {
    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H264);
    let resolved = resolve_session_encode(HardwareKind::Generic, &params).expect("h264 resolves");
    assert_eq!(
        video_codec_label(resolved.video),
        "h264",
        "reports the resolved codec, not the request"
    );
    assert_eq!(
        resolved_encode_wire(&resolved.overrides),
        ("640x480".to_string(), 30.0),
        "no override → the realized leg-caps default is reported"
    );

    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H265);
    params.resolution = Some("1920x1080".to_string());
    params.framerate = Some(29.97);
    let resolved = resolve_session_encode(HardwareKind::Rk3588, &params).expect("h265 resolves");
    assert_eq!(video_codec_label(resolved.video), "h265");
    let (res, fps) = resolved_encode_wire(&resolved.overrides);
    assert_eq!(res, "1920x1080", "override reported via config_mapping");
    assert!((fps - 29.97).abs() < f64::EPSILON, "override fps {fps}");
}

#[test]
fn streaming_status_carries_active_encode_payload() {
    let ae = ActiveEncode {
        codec: "h265".to_string(),
        resolution: "1920x1080".to_string(),
        framerate: 29.97,
        active_input: Some("b".to_string()),
        switch_targets: None,
        decoder: Some("mppvideodec".to_string()),
        input_codec: Some("h264".to_string()),
        passthrough: Some(false),
        route_reason: None,
        gop_probe_outcome: Some("skipped".to_string()),
        gop_probe_ms: None,
        frames_emitted: Some(42),
        pipeline_playing: Some(true),
        encoder_restarts: Some(0),
        kernel_faults: Some(0),
        skip_to_live: None,
        capture: None,
    };
    match streaming_status(
        Some("b".to_string()),
        "balanced".to_string(),
        ae.clone(),
        None,
        Default::default(),
    ) {
        Event::Status {
            state,
            streaming,
            active_input,
            active_profile,
            active_encode,
            ..
        } => {
            assert_eq!(state, StreamState::Streaming);
            assert!(streaming);
            assert_eq!(active_input.as_deref(), Some("b"));
            assert_eq!(active_profile.as_deref(), Some("balanced"));
            assert_eq!(active_encode.as_deref(), Some(&ae));
        }
        other => panic!("expected a streaming Status, got {other:?}"),
    }
}

#[test]
fn generic_h265_is_typed_reject_not_silent_h264() {
    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H265);
    match resolve_session_encode(HardwareKind::Generic, &params) {
        Err(EngineError::ParamsInvalid(msg)) => {
            assert!(msg.contains("generic"), "reason names the platform: {msg}");
            assert!(msg.contains("h265"), "reason names the codec: {msg}");
        }
        other => panic!("expected ParamsInvalid for Generic+H265, got {other:?}"),
    }
}

#[tokio::test]
async fn generic_capabilities_offer_only_h264_and_start_rejects_h265() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let caps = engine.get_capabilities().await.expect("get-capabilities");

    assert!(!caps.platform.supports_h265, "supports_h265 == true");
    assert_eq!(caps.encoder.codecs, ["h264"]);
    assert_eq!(caps.encoders.len(), 1);
    assert_eq!(caps.encoders[0].codec, "h264");

    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H265);
    let error = engine
        .start(params)
        .await
        .expect_err("Generic refuses H.265");
    assert!(
        matches!(error, EngineError::ParamsInvalid(ref message)
            if message.starts_with("codec-unsupported:")
                && message.contains("generic")
                && message.contains("h265")),
        "expected typed codec-unsupported for Generic H.265, got {error:?}"
    );
}

#[test]
fn pipeline_reverse_map_resolves_aliases_and_typed_rejects_garbage() {
    for alias in ["", "test", "test_pattern", "generic_test_pattern"] {
        assert_eq!(
            source_kind_from_pipeline(alias).unwrap(),
            SourceKind::TestPattern,
            "{alias}"
        );
    }
    assert_eq!(source_kind_from_pipeline("hdmi").unwrap(), SourceKind::Hdmi);
    assert_eq!(
        source_kind_from_pipeline("libuvc_h264").unwrap(),
        SourceKind::LibuvcH264
    );
    assert!(matches!(
        source_kind_from_pipeline("totally-bogus-id"),
        Err(EngineError::ParamsInvalid(_))
    ));
}

/// Every VideoSource id the HAL advertises, paired with the [`SourceKind`] a
/// `start.pipeline` carrying it must resolve to. Stated independently of the
/// engine's own alias tables so a wrong alias row fails rather than agrees.
const ADVERTISED_SOURCE_IDS: [(&str, SourceKind); 8] = [
    ("camlink", SourceKind::Camlink),
    ("hdmi", SourceKind::Hdmi),
    ("libuvch264", SourceKind::LibuvcH264),
    ("usb_mjpeg", SourceKind::UsbMjpeg),
    ("v4l_mjpeg", SourceKind::V4lMjpeg),
    ("rtmp", SourceKind::RtmpLocalhost),
    ("srt", SourceKind::SrtPort4000),
    ("test", SourceKind::TestPattern),
];

/// The four HAL boards, read through the SAME accessor `capabilities_impl` uses
/// to fill `get-capabilities` `sources[].id` (`engine/devices.rs`).
fn advertised_boards() -> [(&'static str, &'static [VideoSourceDescriptor]); 4] {
    use cerastream_hal::PlatformProfile as _;
    [
        ("generic", cerastream_hal::Generic.supported_source_kinds()),
        ("jetson", cerastream_hal::Jetson.supported_source_kinds()),
        ("n100", cerastream_hal::N100.supported_source_kinds()),
        ("rk3588", cerastream_hal::Rk3588.supported_source_kinds()),
    ]
}

/// The linchpin cross-table invariant: an id the engine ADVERTISES over
/// `get-capabilities` must be an id the engine ACCEPTS on `streaming.start`.
///
/// CeraUI builds its offered-pipeline registry from `sources[].id` verbatim and
/// echoes the operator's pick back as `start.pipeline`, so any drift between the
/// HAL tables and `source_kind_from_pipeline` is an immediately operator-visible
/// `unknown pipeline id` reject. Before `HAL_SOURCE_ID_ALIASES` this failed on
/// `libuvch264`, `rtmp`, and `srt` — every UVC-H.264/H.265 camera and both
/// network ingests were unstartable on all four boards.
#[test]
fn every_advertised_source_id_is_accepted_by_start() {
    let mut drift = Vec::new();
    for (board, descriptors) in advertised_boards() {
        for descriptor in descriptors {
            let id = descriptor.id;
            let Some((_, expected)) = ADVERTISED_SOURCE_IDS.iter().find(|(row, _)| *row == id)
            else {
                drift.push(format!(
                    "{board}/{id}: advertised, but this test's expectation table \
                     has no row for it — add one"
                ));
                continue;
            };

            match source_kind_from_pipeline(id) {
                Err(err) => drift.push(format!(
                    "{board}/{id}: advertised over get-capabilities, but \
                     streaming.start rejects it: {err:?}"
                )),
                Ok(resolved) if resolved != *expected => drift.push(format!(
                    "{board}/{id}: resolved to {:?}, expected {expected:?}",
                    resolved
                )),
                Ok(_) => {}
            }

            let expected_intent = match *expected {
                SourceKind::TestPattern => CaptureIntent::TestPattern,
                kind => CaptureIntent::Explicit(kind),
            };
            match capture_intent_from_pipeline(id) {
                Ok(intent) if intent == expected_intent => {}
                other => drift.push(format!(
                    "{board}/{id}: capture intent {other:?}, expected {expected_intent:?}"
                )),
            }
        }
    }
    assert!(
        drift.is_empty(),
        "the engine advertises source ids it will not accept on start:\n  {}",
        drift.join("\n  ")
    );
}

/// Guards the expectation table from the other side: a row naming an id no board
/// advertises any more is stale and must be dropped, not left to rot.
#[test]
fn advertised_source_id_expectations_have_no_stale_rows() {
    for (id, _) in ADVERTISED_SOURCE_IDS {
        assert!(
            advertised_boards()
                .iter()
                .any(|(_, descriptors)| descriptors.iter().any(|d| d.id == id)),
            "expectation table names {id:?}, which no HAL board advertises"
        );
    }
}

/// Keeps the fix minimal: an alias row is only warranted for an id whose HAL
/// spelling actually differs from [`SourceKind::as_str`]. A row that duplicates a
/// canonical spelling is dead weight and hides the real vocabulary.
#[test]
fn hal_alias_rows_are_all_genuinely_non_canonical() {
    for (id, kind) in super::hardware::HAL_SOURCE_ID_ALIASES {
        assert_ne!(
            id,
            kind.as_str(),
            "alias row {id:?} duplicates the canonical spelling"
        );
        assert!(
            !super::hardware::TEST_PATTERN_ALIASES.contains(&id),
            "alias row {id:?} is already covered by TEST_PATTERN_ALIASES"
        );
    }
}

/// The canonical `as_str` spellings keep resolving — the alias table is additive,
/// so nothing that worked before this fix regresses.
#[test]
fn canonical_source_kind_spellings_still_resolve() {
    for kind in super::hardware::ALL_SOURCE_KINDS {
        assert_eq!(
            source_kind_from_pipeline(kind.as_str()).unwrap(),
            kind,
            "canonical spelling {:?} stopped resolving",
            kind.as_str()
        );
    }
}

#[test]
fn wire_codec_maps_1to1_and_defaults_by_platform() {
    assert_eq!(
        resolve_video_codec(Some(WireVideoCodec::H264), PlatformProfile::Rk3588)
            .expect("h264 is supported"),
        VideoCodec::H264
    );
    assert_eq!(
        resolve_video_codec(Some(WireVideoCodec::H265), PlatformProfile::Rk3588)
            .expect("h265 is supported"),
        VideoCodec::H265
    );
    assert_eq!(
        resolve_video_codec(None, PlatformProfile::Generic).expect("generic default resolves"),
        VideoCodec::H264
    );
    assert_eq!(
        resolve_video_codec(None, PlatformProfile::Rk3588).expect("rk3588 default resolves"),
        VideoCodec::H265
    );
}

#[test]
fn encode_tail_spec_uses_codec_parser_and_preserves_terminal_shape() {
    let generic = resolve_session_encode(HardwareKind::Generic, &race_start_params()).unwrap();
    let tail = build_encode_tail_spec(&generic.base, generic.video).unwrap();
    let factories: Vec<&str> = tail.elements.iter().map(|e| e.factory.as_str()).collect();
    for expected in [
        "fallbackswitch",
        "queue",
        "h264parse",
        "mpegtsmux",
        "appsink",
    ] {
        assert!(factories.contains(&expected), "tail missing {expected}");
    }
    let enc = &tail.elements[tail.role_index(Role::Encoder).unwrap()];
    assert!(
        enc.props
            .iter()
            .any(|(k, v)| k == "tune" && v == "zerolatency"),
        "x264enc keeps the live zerolatency tuning"
    );
    let mux = &tail.elements[tail.role_index(Role::Mux).unwrap()];
    assert!(
        mux.props.iter().any(|(k, v)| k == "alignment" && v == "7"),
        "mpegtsmux keeps alignment=7 for SRT payload sizing"
    );

    let mut params = race_start_params();
    params.codec = Some(WireVideoCodec::H265);
    let rk = resolve_session_encode(HardwareKind::Rk3588, &params).unwrap();
    let tail = build_encode_tail_spec(&rk.base, rk.video).unwrap();
    assert!(
        tail.elements.iter().any(|e| e.factory == "h265parse"),
        "h265 tail uses h265parse"
    );
    assert_eq!(
        encoder_bitrate_unit(&rk.base),
        BitrateUnit::BitsPerSecond,
        "rk3588 hardware encoder is bps-unit (venc_bps)"
    );
}

/// C4 (a): while a `start()` is parked in its offloaded connect, an unrelated
/// `list-devices` RPC must stay answerable and return promptly — the proof the
/// blocking handshake no longer occupies the async worker. Pre-C4 the connect
/// ran inline on the worker driving `start`, starving co-scheduled RPCs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_start_does_not_block_list_devices() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP long_start_does_not_block_list_devices: gstreamer init failed");
        return;
    }
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let (probe, factory) = lifecycle_probe(Duration::from_millis(500));
    engine.set_test_session_factory(factory);

    let start_engine = Arc::clone(&engine);
    let start_task = tokio::spawn(async move { start_engine.start(race_start_params()).await });

    probe.connect_started.notified().await;
    assert!(
        !start_task.is_finished(),
        "start finished before the connect window — test cannot observe concurrency",
    );

    let probe_at = Instant::now();
    let listed = engine.list_devices(None).await.expect("list-devices ok");
    let waited = probe_at.elapsed();

    assert!(listed.devices.is_empty());
    assert!(
        waited < Duration::from_millis(200),
        "list-devices waited {waited:?} behind the in-flight start connect",
    );
    assert!(
        !start_task.is_finished(),
        "start completed before list-devices returned — connect was not concurrent",
    );

    let started = start_task.await.expect("start task joined");
    assert!(started.is_ok(), "start should still complete: {started:?}");
    engine.stop(None).await.expect("stop ok");
}

/// C4 (b): a `stop()` issued while `start()` is parked in its offloaded connect
/// must NOT interleave — the `lifecycle` mutex makes stop wait out the whole
/// start, then tear the committed session down. Without it stop sees the
/// transient `session: None`, no-ops to Idle, and the late commit is orphaned
/// (`stopped` == 0).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn start_and_stop_blocking_sections_cannot_interleave() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP start_and_stop_blocking_sections_cannot_interleave: gst init failed");
        return;
    }
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let (probe, factory) = lifecycle_probe(Duration::from_millis(300));
    engine.set_test_session_factory(factory);

    let start_engine = Arc::clone(&engine);
    let start_task = tokio::spawn(async move { start_engine.start(race_start_params()).await });

    probe.connect_started.notified().await;
    let stopped = engine.stop(None).await.expect("stop ok");
    assert_eq!(stopped.state, StreamState::Idle);

    let started = start_task.await.expect("start task joined");
    assert!(started.is_ok(), "start should still complete: {started:?}");

    {
        let inner = engine.inner.lock();
        assert!(inner.session.is_none(), "a live session survived stop");
        assert_eq!(inner.state, StreamState::Idle);
    }
    assert_eq!(
        probe.stopped.load(Ordering::SeqCst),
        1,
        "stop did not tear down the session start committed (orphaned)",
    );
    assert!(
        !probe.overlap.load(Ordering::SeqCst),
        "stop's teardown interleaved with start's in-flight connect",
    );
    assert!(
        !probe.in_connect.load(Ordering::SeqCst),
        "connect still marked in-flight after both calls settled",
    );
}

#[tokio::test]
async fn list_devices_maps_registry_device_with_media_type() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let device = DiscoveredDevice::video("HDMI Capture", "/dev/video0").with_caps_entries(vec![
        CapsEntry::new("video/x-h265")
            .dims(1920, 1080)
            .framerate("30/1"),
    ]);
    *engine.device_registry.lock().unwrap() = registry_with(device);

    let result = engine.list_devices(None).await.expect("list-devices ok");

    assert_eq!(result.devices.len(), 1);
    let dev = &result.devices[0];
    assert_eq!(dev.input_id, "/dev/video0");
    assert_eq!(dev.device_path, "/dev/video0");
    let caps = dev.caps.as_ref().expect("caps present");
    assert_eq!(caps.len(), 1);
    assert_eq!(caps[0].media_type.as_deref(), Some("video/x-h265"));
    assert_eq!(caps[0].width, Some(1920));
    assert_eq!(caps[0].height, Some(1080));
    assert_eq!(caps[0].framerate.as_deref(), Some("30/1"));
}

#[tokio::test]
async fn alsa_boundary_listed_pipewire_ids_round_trip_through_meter_dispatch() {
    use cerastream_core::sources::PipeWireNodeIdentity;
    use cerastream_ipc::{handle_method, Dispatch, HandshakeConfig};
    use serde_json::json;

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    for (name, alias) in [
        ("bluez_input.02:00:00:00:00:01", None),
        ("bluez_input.02_00_00_00_00_01.0", None),
        ("alsa_input.usb-mic", Some("RØDE NT-USB Mini")),
        ("alsa_input.usb-dji", Some("DJI MIC 2 (RX)")),
    ] {
        let node = PipeWireNodeIdentity {
            node_name: Some(name.into()),
            alsa_card_name: alias.map(str::to_owned),
            ..Default::default()
        };
        let id = node
            .persisted_device()
            .unwrap_or_else(|| node.node_address().unwrap().into());
        let row = DiscoveredDevice::audio("Headset", &id).with_pipewire_node(node);
        *engine.device_registry.lock().unwrap() = registry_with(row);
        let listed = engine.list_devices(None).await.unwrap().devices.remove(0);
        assert_eq!(listed.input_id, id);
        let targets = json!([{"input_id":"mic","device":listed.input_id,"backend":"pipewire"}]);
        let reply = handle_method(
            &engine,
            &HandshakeConfig::default(),
            true,
            "set-meter-targets",
            Some(json!({"targets":targets})),
        )
        .await
        .unwrap();
        let Dispatch::Reply(reply) = reply else {
            panic!("missing meter reply")
        };
        assert_eq!(reply["targets"], targets);
        let selected = reply["targets"][0]["device"].as_str().unwrap();
        assert_eq!(
            engine
                .device_registry
                .lock()
                .unwrap()
                .pipewire_target(selected)
                .as_deref(),
            Some(name)
        );
    }
}

#[tokio::test]
async fn list_devices_empty_registry_returns_empty() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let result = engine.list_devices(None).await.expect("list-devices ok");
    assert!(result.devices.is_empty());
}

/// The Todo-20 naming projection through the real `list-devices` RPC: two of the
/// SAME microphone model (identical product name, generic GStreamer display name)
/// surface distinct de-duplicated product names, a USB transport tag, and stable
/// hardware identities keyed on the serial — never the reorder-fragile node path.
#[tokio::test]
async fn list_devices_surfaces_real_names_transport_and_deduped_stable_identity() {
    let usb_mic = |serial: &str, port: &str, path: &str| {
        DiscoveredDevice::new(
            DeviceKind::Audio,
            "USB Audio",
            Some(path.to_string()),
            Some(serial.to_string()),
        )
        .with_alsa_card_id("NT-USB")
        .with_hints(PlatformHints {
            api: Some("alsa".to_string()),
            driver: Some("snd_usb_audio".to_string()),
            bus: Some(format!("NT-USB at {port}, high speed")),
            vendor_id: Some("19f7".to_string()),
            product_id: Some("0003".to_string()),
            object_path: None,
        })
    };
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    *engine.device_registry.lock().unwrap() = registry_with_devices(vec![
        usb_mic("SN-A", "usb-xhci-hcd.0-1.2", "hw:1,0"),
        usb_mic("SN-B", "usb-xhci-hcd.0-1.3", "hw:2,0"),
    ]);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    assert_eq!(result.devices.len(), 2);

    let by_id = |id: &str| {
        result
            .devices
            .iter()
            .find(|d| d.stable_id.as_deref() == Some(id))
            .unwrap_or_else(|| panic!("device {id} present"))
    };
    let a = by_id("usb:19f7:0003:SN-A");
    let b = by_id("usb:19f7:0003:SN-B");

    // Real product name replaces the generic display label, de-duplicated by
    // stable identity (SN-A sorts first ⇒ #1) rather than enumeration order.
    assert_eq!(a.display_name, "USB Audio");
    assert_eq!(a.product_name.as_deref(), Some("NT-USB #1"));
    assert_eq!(b.product_name.as_deref(), Some("NT-USB #2"));
    assert_eq!(a.transport, Some(DeviceTransport::Usb));
    assert_eq!(b.transport, Some(DeviceTransport::Usb));
    // Stable identity is the hardware handle, never the node path.
    assert!(!a.stable_id.as_deref().unwrap().contains("hw:"));
}

/// A UVC capture dongle whose PRODUCT STRING contains "HDMI" (e.g. a RØDE
/// HDMI-to-USB-C or an Elgato Cam Link) must be classified by its probed media
/// type / kernel driver — NEVER promoted to the `Hdmi` family by a name
/// heuristic. `Hdmi` denotes the SoC's dedicated hdmirx port ONLY (see
/// [`device_capture_kind`] / [`driver_is_hdmi_rx`]). Regression lock for the
/// capability-first-live-experience truthfulness contract (Todo 8).
#[test]
fn uvc_dongle_named_hdmi_is_never_classified_hdmi() {
    // A USB-attached capture dongle: kernel driver `uvcvideo`, NOT the SoC's
    // hdmirx driver — regardless of what its marketing name says.
    let uvc_hints = || PlatformHints {
        driver: Some("uvcvideo".to_string()),
        ..PlatformHints::default()
    };

    // 1. RØDE HDMI-to-USB-C delivers hardware H.264 → uvc_h264, not hdmi.
    let h264 = DiscoveredDevice::video("RØDE HDMI-to-USB-C", "/dev/video0")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-h264")
            .dims(1920, 1080)
            .framerate("30/1")]))
        .with_hints(uvc_hints());
    assert_eq!(device_capture_kind(&h264), CaptureDeviceKind::UvcH264);

    // 2. A UVC dongle delivering H.265 → uvc_h265.
    let h265 = DiscoveredDevice::video("Generic HDMI Capture", "/dev/video1")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-h265")]))
        .with_hints(uvc_hints());
    assert_eq!(device_capture_kind(&h265), CaptureDeviceKind::UvcH265);

    // 3. A UVC dongle delivering MJPEG → mjpeg.
    let mjpeg = DiscoveredDevice::video("HDMI To USB 2.0 Video", "/dev/video2")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("image/jpeg")]))
        .with_hints(uvc_hints());
    assert_eq!(device_capture_kind(&mjpeg), CaptureDeviceKind::Mjpeg);

    // 4. An Elgato Cam Link-style raw-YUY2 USB dongle (name says HDMI, driver
    //    is `uvcvideo` NOT hdmirx) → camlink, never hdmi.
    let raw = DiscoveredDevice::video("Cam Link 4K", "/dev/video3")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-raw")]))
        .with_hints(PlatformHints {
            vendor_id: Some("0fd9".into()),
            product_id: Some("0066".into()),
            ..uvc_hints()
        });
    assert_eq!(device_capture_kind(&raw), CaptureDeviceKind::Camlink);

    // 5. A raw USB dongle with NO driver hint at all still must not become hdmi
    //    off its name — an unknown driver defaults away from the SoC port.
    let raw_no_hint = DiscoveredDevice::video("HDMI Capture", "/dev/video4")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-raw")]));
    assert_eq!(
        device_capture_kind(&raw_no_hint),
        CaptureDeviceKind::RawVideo
    );
}

/// The ONLY device that classifies `Hdmi` is the SoC's dedicated hdmirx port —
/// identified by its KERNEL DRIVER (`rk_hdmirx` / `hdmirx` / `hdmi_rx`), never
/// by its display name. Complements
/// [`uvc_dongle_named_hdmi_is_never_classified_hdmi`] from the other side.
///
/// This test asserts only the classification arm — it hand-builds the driver
/// hint. That the DISCOVERY path actually populates that hint from the property
/// keys GStreamer's v4l2 provider emits is locked separately, in
/// `cerastream-core` `sources::monitor` — the two halves must both stay green
/// for the wire `kind` to be right on real hardware.
#[test]
fn only_soc_hdmirx_kernel_driver_classifies_hdmi() {
    for driver in ["rk_hdmirx", "hdmirx", "rockchip-hdmi_rx"] {
        let dev = DiscoveredDevice::video("HDMI", "/dev/hdmirx")
            .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-raw")
                .dims(1920, 1080)
                .framerate("60/1")]))
            .with_hints(PlatformHints {
                driver: Some(driver.to_string()),
                ..PlatformHints::default()
            });
        assert!(driver_is_hdmi_rx(&dev), "driver {driver:?} marks hdmirx");
        assert_eq!(
            device_capture_kind(&dev),
            CaptureDeviceKind::Hdmi,
            "the SoC hdmirx port (driver {driver:?}) is the only Hdmi source"
        );
        assert_eq!(
            cerastream_core::sources::device_transport(&dev),
            Some(cerastream_core::sources::Transport::Hdmi),
            "driver {driver:?} is the SoC port, so its transport is hdmi not onboard"
        );
    }

    // A `uvcvideo`-driven node named "HDMI" is NOT the SoC hdmirx port.
    let uvc = DiscoveredDevice::video("HDMI", "/dev/video0").with_hints(PlatformHints {
        driver: Some("uvcvideo".to_string()),
        bus: Some("usb-xhci-hcd.17.auto-1".to_string()),
        ..PlatformHints::default()
    });
    assert!(!driver_is_hdmi_rx(&uvc));
    assert_eq!(
        cerastream_core::sources::device_transport(&uvc),
        Some(cerastream_core::sources::Transport::Usb),
        "a USB dongle is `usb`, never the `onboard` catch-all"
    );
}

/// The full `list-devices` wire path for the SoC HDMI-RX: raw caps plus the
/// `rk_hdmirx` kernel driver must surface as `kind: hdmi` AND `transport: hdmi`.
/// Both fields were wrong on real hardware (`camlink` / `onboard`) for the one
/// reason — the driver hint never survived discovery — and CeraUI drops a device
/// whose `kind` has no coarse source entry, which is how the operator lost the
/// HDMI Capture row entirely.
#[tokio::test]
async fn list_devices_kind_and_transport_for_soc_hdmirx_are_hdmi() {
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let device = DiscoveredDevice::video("rk_hdmirx", "/dev/video0")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-raw")
            .dims(1920, 1080)
            .framerate("60000/1001")]))
        .with_hints(PlatformHints {
            api: Some("v4l2".to_string()),
            driver: Some("rk_hdmirx".to_string()),
            bus: Some("fdee0000.hdmirx-controller".to_string()),
            ..PlatformHints::default()
        });
    *engine.device_registry.lock().unwrap() = registry_with(device);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    assert_eq!(result.devices.len(), 1);
    assert_eq!(
        result.devices[0].kind,
        Some(CaptureDeviceKind::Hdmi),
        "the SoC hdmirx port is `hdmi` on the wire, never the camlink fallback"
    );
    assert_eq!(
        result.devices[0].transport,
        Some(DeviceTransport::Hdmi),
        "the SoC hdmirx port is `hdmi` transport, never the onboard catch-all"
    );
}

/// The SoC HDMI-RX's caps, verbatim from `list-devices` on the shipping RK3588:
/// v4l2 RANGE bounds, because a receiver has no discrete modes to enumerate
/// (`VIDIOC_ENUM_FRAMESIZES`/`_FRAMEINTERVALS` both fail on `rk_hdmirx`, so
/// GStreamer falls back to the driver's declared `[min, max]`).
fn soc_hdmirx_range_caps() -> Vec<CapsEntry> {
    vec![
        CapsEntry::new("video/x-raw")
            .dims(32768, 32768)
            .framerate("0/1")
            .framerate("2147483647/1"),
        CapsEntry::new("video/x-raw")
            .dims(1920, 1080)
            .framerate("0/1")
            .framerate("2147483647/1"),
    ]
}

fn soc_hdmirx_device() -> DiscoveredDevice {
    DiscoveredDevice::video("rk_hdmirx", "/dev/video0")
        .with_caps_entries(soc_hdmirx_range_caps())
        .with_hints(PlatformHints {
            api: Some("v4l2".to_string()),
            driver: Some("rk_hdmirx".to_string()),
            bus: Some("fdee0000.hdmirx-controller".to_string()),
            ..PlatformHints::default()
        })
}

/// `v4l2-ctl -d /dev/video0 --query-dv-timings` on the board with the operator's
/// camera plugged in: 1920x1080p, 148352000 Hz over a 2200x1125 frame = 59.94.
fn board_dv_signal() -> DvProbe {
    DvProbe::Locked(
        mode_from_bt(&BtTimings {
            width: 1920,
            height: 1080,
            interlaced: false,
            pixelclock: 148_352_000,
            hfrontporch: 88,
            hsync: 44,
            hbackporch: 148,
            vfrontporch: 4,
            vsync: 5,
            vbackporch: 36,
            ..BtTimings::default()
        })
        .expect("board timings resolve"),
    )
}

/// A live HDMI signal projects as the mode the cable is carrying — NOT the
/// driver's range bounds. Reported as-is those bounds gave CeraUI a `2160p`
/// ceiling with NO legal framerate at all (`Device max: 4K (3840×2160) · —`,
/// FPS control `aria-invalid`), because `0/1` and `2147483647/1` snap to no rung.
#[test]
fn a_live_hdmi_signal_projects_as_the_mode_on_the_cable_not_the_range_bounds() {
    let modes = current_modes(
        &soc_hdmirx_device(),
        |_| board_dv_signal(),
        no_deliverable_verdict,
    );
    let caps = caps_for(&modes).expect("a locked signal has modes");

    assert_eq!(caps.len(), 1, "a receiver carries exactly one current mode");
    assert_eq!(caps[0].width, Some(1920));
    assert_eq!(caps[0].height, Some(1080));
    assert_eq!(caps[0].framerate.as_deref(), Some("60000/1001"));
    assert!(
        !caps
            .iter()
            .any(|c| c.width == Some(32768) || c.framerate.as_deref() == Some("0/1")),
        "no range bound survives onto the wire"
    );
}

/// Todo 35's contract, preserved: a receiver with nothing plugged in reports NO
/// modes — the signal-less/degraded state — rather than a mode with an empty or
/// nonsense framerate. `caps: None` is the shape `list-devices` already uses for
/// a device that enumerated nothing.
#[test]
fn a_signal_less_receiver_reports_no_modes_rather_than_a_broken_one() {
    let modes = current_modes(
        &soc_hdmirx_device(),
        |_| DvProbe::NoSignal,
        no_deliverable_verdict,
    );
    assert!(caps_for(&modes).is_none());
}

/// A device that does not speak DV timings is never rewritten and never opened
/// twice: a UVC camera's enumerated modes are the truth and pass through whole.
#[test]
fn a_uvc_camera_is_never_probed_and_never_rewritten() {
    let uvc = DiscoveredDevice::video("RØDE HDMI to USB-C", "/dev/video1").with_caps_entries(vec![
        fake_v4l2_enumerate("image/jpeg", &[(1920, 1080)], &["60/1", "30/1"]),
    ]);
    let probed = std::cell::Cell::new(false);
    let modes = current_modes(
        &uvc,
        |_| {
            probed.set(true);
            DvProbe::NoSignal
        },
        no_deliverable_verdict,
    );
    assert!(!probed.get(), "discrete caps are never worth an ioctl");
    assert_eq!(modes, uvc.caps_entries);
}

/// The DJI Osmo Pocket 3 as it enumerates on the board: a v4l2 ladder that
/// advertises 4K at 60, 50 and 48 fps, none of which the camera can stream.
/// `gstlibuvch264src`'s `2ca3:0023` quirk row excludes exactly those three
/// (`max_pixel_rate = 248832000`, i.e. 3840×2160×30).
fn osmo_advertised_ladder() -> DiscoveredDevice {
    DiscoveredDevice::video("DJIPocket3: OsmoPocket3", "/dev/video1").with_caps_entries(vec![
        fake_v4l2_enumerate("video/x-h264", &[(3840, 2160)], &["60/1", "50/1", "30/1"]),
        fake_v4l2_enumerate("video/x-h264", &[(1920, 1080)], &["30/1", "25/1"]),
    ])
}

/// What the element answers for that camera: the 4K row keeps only 30 fps.
fn osmo_deliverable_verdict(_device: &DiscoveredDevice) -> DeliverableModes {
    DeliverableModes::accepted(
        &["video/x-h264", "video/x-h265"],
        vec![
            fake_v4l2_enumerate("video/x-h264", &[(3840, 2160)], &["30/1"]),
            fake_v4l2_enumerate("video/x-h264", &[(1920, 1080)], &["30/1", "25/1"]),
        ],
    )
}

/// THE DEFECT, at the layer that publishes it. Discovery walked the raw v4l2
/// ladder, so `list-devices` advertised 4K@50 for a camera whose own quirk row
/// guarantees `negotiate()` will refuse it — which is exactly what the operator
/// hit on 2026-07-30 (twelve requests, twelve `Unable to negotiate common caps`,
/// and a stream that never started). The element's verdict must reach the wire.
#[test]
fn an_undeliverable_mode_never_reaches_the_wire() {
    let modes = current_modes(
        &osmo_advertised_ladder(),
        |_| DvProbe::Unsupported,
        osmo_deliverable_verdict,
    );
    let caps = caps_for(&modes).expect("the camera still has deliverable modes");

    let rate_at = |w: u32, fps: &str| {
        caps.iter()
            .any(|c| c.width == Some(w) && c.framerate.as_deref() == Some(fps))
    };

    assert!(!rate_at(3840, "60/1"), "4K@60 is undeliverable: {caps:?}");
    assert!(
        !rate_at(3840, "50/1"),
        "4K@50 is the rate that lost a stream"
    );
    assert!(
        rate_at(3840, "30/1"),
        "4K@30 is board-proven and must survive"
    );
    assert!(rate_at(1920, "30/1"), "1080p30 must survive");
    assert!(rate_at(1920, "25/1"), "1080p25 must survive");
}

/// The same projection through the whole `list-devices` wire mapping, because
/// `CaptureDevice.caps` — not `current_modes` — is what CeraUI renders the
/// Encoder dialog's resolution and framerate axes from.
#[test]
fn the_list_devices_projection_offers_only_deliverable_modes() {
    let wire = map_devices_with(
        &[osmo_advertised_ladder()],
        |_| DvProbe::Unsupported,
        osmo_deliverable_verdict,
    );
    let caps = wire[0].caps.as_ref().expect("the camera reports modes");

    assert_eq!(
        wire[0].kind,
        Some(CaptureDeviceKind::UvcH264),
        "the row must still classify as a UVC H.264 camera"
    );
    assert!(
        !caps
            .iter()
            .any(|c| matches!(c.framerate.as_deref(), Some("60/1") | Some("50/1"))),
        "no undeliverable rate may reach the wire: {caps:?}"
    );
    assert!(
        caps.iter()
            .any(|c| c.width == Some(3840) && c.framerate.as_deref() == Some("30/1")),
        "4K@30 must still be offered: {caps:?}"
    );
}

/// The asymmetry that keeps this fix from becoming an outage: when the element
/// gives NO verdict — the plugin is not installed, or is older than the filter
/// contract — the advertised ladder stands untouched. Reporting fewer modes than
/// a camera really has is a worse failure than reporting one too many.
#[test]
fn no_verdict_leaves_the_advertised_ladder_alone() {
    let device = osmo_advertised_ladder();
    let modes = current_modes(&device, |_| DvProbe::Unsupported, no_deliverable_verdict);

    assert_eq!(
        modes, device.caps_entries,
        "an absent capture plugin must not subtract modes"
    );
}

/// The whole `list-devices` wire projection with a live signal: the HDMI row
/// keeps its `hdmi` kind AND carries exactly one real mode, which is what CeraUI
/// needs to offer a valid resolution AND framerate in the Encoder dialog.
#[test]
fn the_list_devices_projection_carries_the_current_hdmi_signal() {
    let wire = map_devices_with(
        &[soc_hdmirx_device()],
        |_| board_dv_signal(),
        no_deliverable_verdict,
    );
    let dev = &wire[0];
    assert_eq!(dev.kind, Some(CaptureDeviceKind::Hdmi));

    let caps = dev.caps.as_ref().expect("a locked signal has modes");
    assert_eq!(caps.len(), 1);
    assert_eq!(
        (caps[0].width, caps[0].height, caps[0].framerate.as_deref()),
        (Some(1920), Some(1080), Some("60000/1001"))
    );
}

/// The same projection with the cable pulled: no modes at all, which is Todo 35's
/// signal-less state, NOT a mode CeraUI would render as an empty framerate.
#[test]
fn the_list_devices_projection_reports_no_modes_when_the_cable_is_out() {
    let wire = map_devices_with(
        &[soc_hdmirx_device()],
        |_| DvProbe::NoSignal,
        no_deliverable_verdict,
    );
    assert_eq!(wire[0].kind, Some(CaptureDeviceKind::Hdmi));
    assert!(wire[0].caps.is_none(), "no signal means no modes");
}

/// The full `list-devices` wire path: the engine-typed `kind` field advertised
/// for an HDMI-named UVC dongle is `uvc_h264`, proving the name never leaks into
/// the family the whole discovery → map_device → wire chain produces (Todo 8).
#[tokio::test]
async fn list_devices_kind_for_hdmi_named_uvc_dongle_is_uvc_h264() {
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let device = DiscoveredDevice::video("RØDE HDMI-to-USB-C", "/dev/video0")
        .with_caps(CapsSummary::from_entries(&[CapsEntry::new("video/x-h264")
            .dims(1920, 1080)
            .framerate("30/1")]))
        .with_hints(PlatformHints {
            driver: Some("uvcvideo".to_string()),
            ..PlatformHints::default()
        });
    *engine.device_registry.lock().unwrap() = registry_with(device);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    assert_eq!(result.devices.len(), 1);
    assert_eq!(
        result.devices[0].kind,
        Some(CaptureDeviceKind::UvcH264),
        "an HDMI-named UVC dongle is uvc_h264 on the wire, never hdmi"
    );
}

/// The get-capabilities `sources[]` an RK3588 engine advertises must report
/// `supports_audio: true` for both `rtmp` and `srt`: a network publish carries
/// its OWN muxed audio (RTMP `flvdemux` exposes an audio pad; the SRT loopback
/// re-ingest `decodebin` demuxes A/V), so the caps must say so truthfully (Todo 8).
#[tokio::test]
async fn get_capabilities_network_sources_advertise_embedded_audio() {
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let caps = engine
        .get_capabilities()
        .await
        .expect("get-capabilities ok");
    for id in ["rtmp", "srt"] {
        let src = caps
            .sources
            .iter()
            .find(|s| s.id == id)
            .unwrap_or_else(|| panic!("rk3588 caps must advertise the {id} source"));
        assert!(
            src.supports_audio,
            "network source {id} carries embedded/muxed audio and must advertise it"
        );
    }
}

/// `get-capabilities` echoes the resolved hardware kind for every
/// [`HardwareKind`], and reports `source: "detected"` when no
/// `[platform].hardware` override is configured — the additive fields CeraUI's
/// hardware-identity provider consumes over the live socket.
#[tokio::test]
async fn get_capabilities_reports_detected_hardware_kind_for_each_kind() {
    for platform in [
        HardwareKind::Rk3588,
        HardwareKind::Jetson,
        HardwareKind::N100,
        HardwareKind::Generic,
    ] {
        let engine = Engine::new(Config::default(), platform);
        let caps = engine
            .get_capabilities()
            .await
            .expect("get-capabilities ok");
        assert_eq!(
            caps.platform.hardware_kind.as_deref(),
            Some(platform.as_str()),
            "hardware_kind mirrors the resolved platform"
        );
        assert_eq!(
            caps.platform.source.as_deref(),
            Some("detected"),
            "a default config resolves the kind by auto-detection"
        );
    }
}

/// When `[platform].hardware` pins the kind, `get-capabilities` reports
/// `source: "override"` — so a forced profile is distinguishable on the wire
/// from an auto-detected one.
#[tokio::test]
async fn get_capabilities_reports_override_source_when_config_pins_hardware() {
    let engine = Engine::new(cfg_with_hardware("rk3588"), HardwareKind::Rk3588);
    let caps = engine
        .get_capabilities()
        .await
        .expect("get-capabilities ok");
    assert_eq!(caps.platform.hardware_kind.as_deref(), Some("rk3588"));
    assert_eq!(caps.platform.source.as_deref(), Some("override"));
}

/// A fake v4l2 enumerator standing in for the ioctl chain the GStreamer v4l2
/// provider drives on a real device: `VIDIOC_ENUM_FMT` (one media type) →
/// `VIDIOC_ENUM_FRAMESIZES` (`sizes`) → `VIDIOC_ENUM_FRAMEINTERVALS`
/// (`intervals`). It yields one [`CapsEntry`] per size — exactly the
/// per-structure shape the monitor hands the engine — so the projection under
/// test runs against realistic enumerated modes without any hardware.
fn fake_v4l2_enumerate(media_type: &str, sizes: &[(u32, u32)], intervals: &[&str]) -> CapsEntry {
    let mut entry = CapsEntry::new(media_type);
    for &(w, h) in sizes {
        entry = entry.dims(w, h);
    }
    for fr in intervals {
        entry = entry.framerate(fr);
    }
    entry
}

/// Tier-2 caps population from an enumerated device: 2 sizes × 2 intervals of
/// one media type project into the full 4-mode `caps[]` cross-product, each
/// carrying the correct media type — the real per-mode data, not a single
/// headline summary row. Prints the populated payload for the evidence file.
#[tokio::test]
async fn list_devices_populates_caps_from_v4l2_enumeration() {
    let sizes = [(1920, 1080), (1280, 720)];
    let intervals = ["60/1", "30/1"];
    let entries = vec![
        fake_v4l2_enumerate("video/x-h265", &[sizes[0]], &intervals),
        fake_v4l2_enumerate("video/x-h265", &[sizes[1]], &intervals),
    ];

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let device =
        DiscoveredDevice::video("UVC HDMI Capture", "/dev/video0").with_caps_entries(entries);
    *engine.device_registry.lock().unwrap() = registry_with(device);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    let dev = &result.devices[0];
    let caps = dev.caps.as_ref().expect("caps present");

    println!(
        "EVIDENCE list-devices caps[] payload:\n{}",
        serde_json::to_string_pretty(&result).expect("serialize list-devices result")
    );

    assert_eq!(caps.len(), 4, "2 sizes × 2 intervals → 4 enumerated modes");
    assert!(
        caps.iter()
            .all(|c| c.media_type.as_deref() == Some("video/x-h265")),
        "every enumerated mode carries its media type"
    );
    let modes: Vec<(Option<u32>, Option<u32>, Option<&str>)> = caps
        .iter()
        .map(|c| (c.width, c.height, c.framerate.as_deref()))
        .collect();
    for &(w, h) in &sizes {
        for fr in &intervals {
            assert!(
                modes.contains(&(Some(w), Some(h), Some(fr))),
                "missing enumerated mode {w}x{h}@{fr}"
            );
        }
    }
}

/// A device whose enumeration yielded nothing (a broken/slow node the monitor
/// probed to empty caps) is emitted WITHOUT caps — never dropped, never an
/// error — and a healthy device in the SAME registry still reports its full
/// enumerated modes. One device's failure cannot suppress the others.
#[tokio::test]
async fn list_devices_failed_enumeration_emits_no_caps_and_spares_others() {
    let healthy = DiscoveredDevice::video("Healthy UVC", "/dev/video0").with_caps_entries(vec![
        fake_v4l2_enumerate("image/jpeg", &[(1280, 720)], &["30/1", "60/1"]),
    ]);
    let broken = DiscoveredDevice::video("Broken Capture", "/dev/video1");

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    *engine.device_registry.lock().unwrap() = registry_with_devices(vec![healthy, broken]);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    let by_path = |p: &str| {
        result
            .devices
            .iter()
            .find(|d| d.device_path == p)
            .unwrap_or_else(|| panic!("device {p} present"))
    };

    assert_eq!(result.devices.len(), 2, "both devices are listed");
    assert_eq!(
        by_path("/dev/video0")
            .caps
            .as_ref()
            .expect("healthy device keeps its caps")
            .len(),
        2,
        "the healthy device still enumerates 1 size × 2 intervals",
    );
    assert!(
        by_path("/dev/video1").caps.is_none(),
        "the failed device is emitted with caps: None, not an error",
    );
}

/// The per-device mode list is bounded so a pathological device advertising a
/// huge enumeration can never bloat the wire payload (or slow the projection
/// of the OTHER devices).
#[tokio::test]
async fn list_devices_bounds_caps_per_device() {
    let intervals: Vec<String> = (1..=200).map(|n| format!("{n}/1")).collect();
    let interval_refs: Vec<&str> = intervals.iter().map(String::as_str).collect();
    let entries = vec![fake_v4l2_enumerate(
        "video/x-raw",
        &[(1920, 1080)],
        &interval_refs,
    )];

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let device = DiscoveredDevice::video("Pathological", "/dev/video0").with_caps_entries(entries);
    *engine.device_registry.lock().unwrap() = registry_with(device);

    let result = engine.list_devices(None).await.expect("list-devices ok");
    let caps = result.devices[0].caps.as_ref().expect("caps present");
    let bound = super::MAX_CAPS_PER_DEVICE;
    assert!(
        caps.len() <= bound,
        "caps count {} exceeds the per-device bound {bound}",
        caps.len(),
    );
}

#[tokio::test]
async fn get_capabilities_emits_profiles_fec_and_latency_range() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let caps = engine
        .get_capabilities()
        .await
        .expect("get-capabilities ok");

    assert_eq!(caps.fec_capable, Some(true), "FEC encode is now offered");
    assert_eq!(
        caps.supported_profiles.as_deref(),
        Some(
            [
                "balanced".to_string(),
                "low-latency".to_string(),
                "resilient".to_string(),
                "classic".to_string(),
                "low-latency-fec".to_string(),
            ]
            .as_slice()
        ),
        "the five v1 presets are advertised"
    );
    assert_eq!(
        caps.profile_catalog_version.as_deref(),
        Some(cerastream_ipc::constants::PROFILE_CATALOG_VERSION)
    );
    let range = caps.latency_range.expect("latency range present");
    assert_eq!(range.min, cerastream_ipc::constants::LATENCY_MIN_MS);
    assert_eq!(range.max, cerastream_ipc::constants::LATENCY_MAX_MS);
    assert!(
        caps.features
            .as_deref()
            .is_some_and(|features| features.iter().any(|feature| feature == "audio-pcm-spec")),
        "opaque ALSA PCM support must be negotiated explicitly"
    );
}

#[test]
fn encoder_capability_ladder_is_engine_owned_and_unmeasured_4k60_stays_untested() {
    let expected = [
        (
            HardwareKind::Jetson,
            "3840x2160",
            "NV12",
            &["h265", "h264"][..],
        ),
        (
            HardwareKind::Rk3588,
            "3840x2160",
            "NV12",
            &["h265", "h264"][..],
        ),
        (
            HardwareKind::N100,
            "1920x1080",
            "NV12",
            &["h265", "h264"][..],
        ),
        (HardwareKind::Generic, "1920x1080", "I420", &["h264"][..]),
    ];

    for (hardware, max_resolution, format, codecs) in expected {
        let engine = Engine::new(Config::default(), hardware);
        let caps = engine
            .capabilities_with_composition_for_test(false)
            .expect("get-capabilities");

        assert_eq!(
            caps.encoders.len(),
            codecs.len(),
            "{hardware:?} codec ladder"
        );
        assert_eq!(
            caps.encoders
                .iter()
                .map(|encoder| encoder.codec.as_str())
                .collect::<Vec<_>>(),
            codecs,
            "{hardware:?} codec ladder"
        );
        for encoder in caps.encoders {
            assert_eq!(encoder.max_resolution, max_resolution, "{hardware:?}");
            assert_eq!(encoder.max_framerate, 60, "{hardware:?}");
            assert_eq!(encoder.formats, [format], "{hardware:?}");
            assert_eq!(encoder.gates.four_k_60, EncoderGateStatus::Untested);
            assert_eq!(
                encoder.gates.reason.as_deref(),
                Some("board drill todo 36 pending")
            );
        }
    }
}

fn capabilities_for_audio_backend(backend: AudioBackend) -> GetCapabilitiesResult {
    let mut cfg = Config::default();
    cfg.audio.backend = backend;
    let engine = Engine::new(cfg, HardwareKind::Generic);
    engine.capabilities_impl().expect("get-capabilities ok")
}

/// `features` is a claim about the RUNNING configuration, not a build constant.
/// A consumer gates fail-closed on the wire token, so a token naming a capture
/// backend this engine is not running must never appear — the ALSA arm's response
/// is the byte-for-byte evidence of that.
#[test]
fn the_features_array_is_gated_by_the_configured_audio_backend() {
    let mut features = Vec::new();
    for backend in [AudioBackend::Alsa, AudioBackend::Pipewire] {
        let caps = capabilities_for_audio_backend(backend);
        println!(
            "--- backend={backend} get-capabilities ---\n{}",
            serde_json::to_string_pretty(&caps).expect("serialize capabilities")
        );
        features.push(caps.features.expect("features are advertised"));
    }

    let (alsa, pipewire) = (&features[0], &features[1]);
    assert!(
        !alsa.contains(&PIPEWIRE_CAPTURE_FEATURE.to_string()),
        "the ALSA arm must not advertise PipeWire capture: {alsa:?}"
    );
    for both in [alsa, pipewire] {
        assert!(
            both.contains(&VIDEO_PASSTHROUGH_ON_FEATURE.to_string()),
            "`video_passthrough: on` needs no build or backend: {both:?}"
        );
    }
    for legacy in ["video-passthrough", "input-mode", "audio-pcm-spec"] {
        assert!(alsa.contains(&legacy.to_string()), "{legacy} is unchanged");
        assert!(
            pipewire.contains(&legacy.to_string()),
            "{legacy} is additive"
        );
    }
    if cerastream_core::graph::audio_backend_available(AudioBackend::Pipewire) {
        assert!(
            pipewire.contains(&PIPEWIRE_CAPTURE_FEATURE.to_string()),
            "a configured pipewire arm on an image carrying pipewiresrc advertises it"
        );
    } else {
        eprintln!("SKIP pipewire-arm emission: pipewiresrc is not installed");
        assert!(
            !pipewire.contains(&PIPEWIRE_CAPTURE_FEATURE.to_string()),
            "without the factory the token is withheld even when configured"
        );
    }
}

/// Host-independent half of the gate: the filter itself, both ways.
#[test]
fn the_feature_catalog_is_filtered_not_reordered() {
    use cerastream_ipc::constants::{
        COMPOSITION_GEOMETRY_FEATURE, ENGINE_FEATURES, MIC_ROUTE_CHECK_FEATURE,
    };
    let with = advertised_features(true, true, false);
    let without = advertised_features(false, true, false);
    let withheld = [COMPOSITION_GEOMETRY_FEATURE, MIC_ROUTE_CHECK_FEATURE];

    assert_eq!(with.len() + withheld.len(), ENGINE_FEATURES.len());
    assert_eq!(
        with,
        ENGINE_FEATURES
            .into_iter()
            .filter(|feature| !withheld.contains(feature))
            .collect::<Vec<_>>()
    );
    assert!(!with.contains(&MIC_ROUTE_CHECK_FEATURE.to_string()));
    assert!(!with.contains(&"composition-geometry".to_string()));
    assert!(with.contains(&"capture-standby".to_string()));
    assert!(with.contains(&"failover-rate-policy".to_string()));
    assert_eq!(without.len(), with.len() - 1);
    assert!(with.contains(&PIPEWIRE_CAPTURE_FEATURE.to_string()));
    assert!(!without.contains(&PIPEWIRE_CAPTURE_FEATURE.to_string()));
    assert_eq!(
        without,
        with.iter()
            .filter(|feature| *feature != PIPEWIRE_CAPTURE_FEATURE)
            .cloned()
            .collect::<Vec<_>>(),
        "withholding one token must not disturb the order of the rest"
    );
}

/// Todo 11: the engine advertises idle per-input meters, and the real RPC changes
/// what the meter reports, not only the reply. None of these devices is opened.
#[tokio::test]
async fn idle_input_meter_targets_are_advertised_and_applied() {
    use cerastream_ipc::constants::AUDIO_IDLE_INPUT_METERS_FEATURE;
    use cerastream_ipc::dispatch::{handle_method, Dispatch, HandshakeConfig};
    use cerastream_ipc::events::MeterInputState;
    use serde_json::json;

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let caps = engine.get_capabilities().await.expect("get-capabilities");
    assert!(caps
        .features
        .unwrap_or_default()
        .iter()
        .any(|feature| feature == AUDIO_IDLE_INPUT_METERS_FEATURE));

    let mic = json!({ "input_id": "mic", "device": "hw:CARD=CerastreamNoSuchMic" });
    let net = json!({ "input_id": "net", "device": "embedded" });
    let swapped = json!({ "input_id": "mic", "device": "embedded" });
    for (targets, expected) in [
        (
            json!([mic, net]),
            vec![
                ("mic", MeterInputState::Absent),
                ("net", MeterInputState::Unsupported),
            ],
        ),
        (json!([net]), vec![("net", MeterInputState::Unsupported)]),
        (
            json!([swapped]),
            vec![("mic", MeterInputState::Unsupported)],
        ),
    ] {
        let reply = handle_method(
            &engine,
            &HandshakeConfig::default(),
            true,
            "set-meter-targets",
            Some(json!({ "targets": targets })),
        )
        .await;
        assert!(
            matches!(&reply, Ok(Dispatch::Reply(reply)) if reply["targets"] == targets),
            "set-meter-targets refused {targets}"
        );

        engine.audio_meter_tick();

        let Some(Event::AudioLevel { input_states, .. }) = engine.audio_meter_snapshot().await
        else {
            panic!("the meter reports nothing for {targets}");
        };
        let observed: Vec<(&str, MeterInputState)> = input_states
            .iter()
            .map(|state| (state.input_id.as_str(), state.state))
            .collect();
        assert_eq!(observed, expected, "the meter's own state after {targets}");
    }
}

/// A level published before the targets changed is fenced for every existing subscriber; a
/// re-sent list, another topic and anything published later are not.
#[tokio::test]
async fn changed_meter_targets_fence_the_levels_already_queued() {
    use cerastream_ipc::events::MeterOwner as Owner;
    use cerastream_ipc::messages::{MeterTarget, SetMeterTargetsParams};

    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let bus = EventBus::new();
    engine.set_bus(bus.clone());
    let mut events = bus.subscribe();
    let level = || Event::audio_level(Owner::Sidecar, None, &[-11.0], &[-11.0]);
    let targets = |device: &str| SetMeterTargetsParams {
        targets: vec![MeterTarget {
            input_id: "x".to_string(),
            device: device.to_string(),
            backend: None,
        }],
    };

    for (device, fenced) in [
        ("hw:CARD=CerastreamNoSuchA", true),
        ("hw:CARD=CerastreamNoSuchA", false),
        ("hw:CARD=CerastreamNoSuchB", true),
    ] {
        bus.publish(Event::Bitrate {
            seq: 0,
            current_bitrate: 1,
            max_bitrate: 2,
        });
        bus.publish(level());
        engine
            .set_meter_targets(targets(device))
            .await
            .expect("set-meter-targets");
        bus.publish(level());
        let other = events.recv().await.expect("bitrate");
        let old = events.recv().await.expect("the old level");
        let new = events.recv().await.expect("the new level");

        assert!(!bus.is_fenced(&other), "{device}: another topic");
        assert_eq!(bus.is_fenced(&old), fenced, "{device}: the queued level");
        assert!(!bus.is_fenced(&new), "{device}: a later level");
    }
}

fn preview_encoder_factory(video: VideoCodec, platform: PlatformProfile) -> String {
    let base = graph::build(
        platform,
        SourceKind::TestPattern,
        EncodeSpec::new(video, AudioCodec::Aac),
        &Overrides::default(),
    )
    .expect("base encode graph");
    let mut tail = build_encode_tail_spec(&base, video).expect("encode tail");
    splice_preview(&mut tail, &PreviewLegSpec::default()).expect("splice preview leg");
    tail.elements
        .iter()
        .find(|e| e.name.as_deref() == Some("preview_enc"))
        .map(|e| e.factory.clone())
        .expect("preview encoder element present")
}

#[test]
fn preview_leg_encode_is_h264_regardless_of_egress_codec() {
    assert_eq!(
        preview_encoder_factory(VideoCodec::H265, PlatformProfile::Rk3588),
        "x264enc",
        "H.265 egress still taps a software x264 preview"
    );
    assert_eq!(
        preview_encoder_factory(VideoCodec::H264, PlatformProfile::Generic),
        "x264enc"
    );

    let base = graph::build(
        PlatformProfile::Rk3588,
        SourceKind::TestPattern,
        EncodeSpec::new(VideoCodec::H265, AudioCodec::Aac),
        &Overrides::default(),
    )
    .expect("rk3588 h265 base");
    let mut tail = build_encode_tail_spec(&base, VideoCodec::H265).expect("tail");
    splice_preview(&mut tail, &PreviewLegSpec::default()).expect("splice");
    assert!(
        tail.elements
            .iter()
            .any(|e| e.name.as_deref() == Some("preview_parse") && e.factory == "h264parse"),
        "preview parser is h264parse regardless of egress codec"
    );
}

#[test]
fn preview_leg_keyframe_wait_is_bounded_and_program_encode_untouched() {
    let base = graph::build(
        PlatformProfile::Generic,
        SourceKind::TestPattern,
        EncodeSpec::new(VideoCodec::X264, AudioCodec::Aac),
        &Overrides::default(),
    )
    .expect("base encode graph");
    let mut tail = build_encode_tail_spec(&base, VideoCodec::X264).expect("encode tail");

    // Snapshot the whole PROGRAM encoder element before the preview splice; the
    // splice must leave the program encode byte-identical.
    let program_enc = tail.role_index(Role::Encoder).expect("program encoder");
    let program_before = tail.elements[program_enc].clone();

    splice_preview(&mut tail, &PreviewLegSpec::default()).expect("splice preview leg");

    // (d) The preview leg's keyframe wait is bounded ≤ 15 frames (≤0.5 s @ 30 fps)
    // so a fresh MSE/WebCodecs consumer gets a decodable keyframe promptly.
    let preview_key_int: u32 = tail
        .elements
        .iter()
        .find(|e| e.name.as_deref() == Some("preview_enc"))
        .and_then(|e| e.props.iter().find(|(k, _)| k == "key-int-max"))
        .and_then(|(_, v)| v.parse().ok())
        .expect("preview encoder carries a key-int-max");
    assert!(
        preview_key_int <= 15,
        "preview key-int-max must be ≤ 15 (got {preview_key_int})"
    );

    // The PROGRAM encoder element is unchanged across the splice — the preview
    // change never touches the program encode (its index is stable because splice
    // only appends the preview elements and re-points links).
    assert_eq!(
        tail.role_index(Role::Encoder).expect("program encoder"),
        program_enc,
        "program encoder index is stable across the splice"
    );
    assert_eq!(
        tail.elements[program_enc], program_before,
        "program encoder element must be byte-identical after the preview splice"
    );
}

/// The chain feeding the program encoder after a preview splice, tee-first.
fn program_input_chain(tail: &GraphSpec) -> Vec<String> {
    let mut idx = tail.role_index(Role::Encoder).expect("program encoder");
    let mut chain = Vec::new();
    while let Some(link) = tail.links.iter().find(|l| l.to == idx) {
        idx = link.from;
        let e = &tail.elements[idx];
        chain.push(e.name.clone().unwrap_or_else(|| e.factory.clone()));
        if e.name.as_deref() == Some("preview_tee") {
            break;
        }
    }
    chain.reverse();
    chain
}

fn spliced_tail(platform: PlatformProfile, video: VideoCodec) -> GraphSpec {
    let base = graph::build(
        platform,
        SourceKind::TestPattern,
        EncodeSpec::new(video, AudioCodec::Aac),
        &Overrides::default(),
    )
    .expect("base encode graph");
    let mut tail = build_encode_tail_spec(&base, video).expect("encode tail");
    splice_preview(&mut tail, &PreviewLegSpec::default()).expect("splice preview leg");
    tail
}

/// A `tee` never forwards a downstream buffer pool, so tapping the preview in
/// front of an MPP encoder costs the program path its zero-copy dmabuf import and
/// forces a per-frame librga stride-pad blit that fails outright on an RK3588 with
/// RAM above 4 GiB. The splice must restore a real (non-passthrough) `videoconvert`
/// so the encoder is fed from its own proposed MPP pool again.
#[test]
fn preview_splice_restores_the_mpp_program_pool_path() {
    let tail = spliced_tail(PlatformProfile::Rk3588, VideoCodec::H265);
    assert_eq!(
        program_input_chain(&tail),
        vec!["preview_tee", "program_mpp_convert", "program_mpp_caps"],
        "an MPP program encoder must be fed through the tee's format tap"
    );

    let caps = tail
        .elements
        .iter()
        .find(|e| e.name.as_deref() == Some("program_mpp_caps"))
        .and_then(|e| e.prop_value("caps"))
        .expect("program tap capsfilter carries caps");
    assert_eq!(caps, format!("video/x-raw,format={MPP_TAP_FORMAT}"));
    assert!(
        tail.elements.iter().any(
            |e| e.name.as_deref() == Some("program_mpp_convert") && e.factory == "videoconvert"
        ),
        "the tap element must be a videoconvert (it is what allocates from the MPP pool)"
    );
}

/// The tap is MPP-only: every other encoder either negotiates its own pool through
/// the tee happily or takes system memory natively, so a convert would be pure cost.
#[test]
fn preview_splice_leaves_a_non_mpp_program_encoder_on_the_tee() {
    for (platform, video) in [
        (PlatformProfile::Generic, VideoCodec::X264),
        (PlatformProfile::N100, VideoCodec::H265),
    ] {
        let tail = spliced_tail(platform, video);
        assert_eq!(
            program_input_chain(&tail),
            vec!["preview_tee"],
            "{platform:?}/{video:?} must stay linked straight off the tee"
        );
        assert!(
            !tail
                .elements
                .iter()
                .any(|e| e.name.as_deref() == Some("program_mpp_convert")),
            "{platform:?}/{video:?} must not gain an MPP format tap"
        );
    }
}

/// The tap only restores the pool because `videoconvert` has a real format change
/// to do — a same-format `videoconvert` stays in passthrough, allocates nothing,
/// and the RGA failure returns silently. So a tap must never be spliced in front
/// of a leg that already carries the tap's own format: either the formats differ
/// and the tap works, or they agree and the platform must not be asking for one.
#[test]
fn an_inert_passthrough_mpp_tap_is_never_spliced() {
    for platform in [HardwareKind::Generic, HardwareKind::Rk3588] {
        let mut overrides = Overrides::default();
        let all_legs = [leg_output_caps(&overrides, platform), {
            overrides.resolution = Some(Resolution::P1080);
            overrides.framerate = Some(Framerate::F60);
            leg_output_caps(&overrides, platform)
        }];
        let taps = cerastream_hal::profile(platform)
            .capture_normalization()
            .feeds_encoder_natively();
        for caps in all_legs {
            assert!(
                caps.contains("format="),
                "leg caps `{caps}` must pin a format for the tap decision to be checkable"
            );
            let collides = caps.contains(&format!("format={MPP_TAP_FORMAT}"));
            assert!(
                !collides || taps,
                "{platform:?} leg caps `{caps}` carry the MPP tap format `{MPP_TAP_FORMAT}` \
                 while still requesting a tap, which puts the tap's videoconvert into \
                 passthrough and silently reintroduces the RK3588 librga failure"
            );
        }
    }
    assert_eq!(MPP_ENCODERS, ["mpph264enc", "mpph265enc"]);
}

/// The counterpart the platform half owes: a board whose capture legs already
/// hand the encoder its native format out of an importable pool must not gain a
/// tap at all — the encoder imports the leg's buffer directly.
#[test]
fn a_natively_fed_program_encoder_keeps_the_bare_tee() {
    let leg = PreviewLegSpec {
        program_input_is_encoder_native: true,
        ..PreviewLegSpec::default()
    };
    let base = graph::build(
        PlatformProfile::Rk3588,
        SourceKind::TestPattern,
        EncodeSpec::new(VideoCodec::H265, AudioCodec::Aac),
        &Overrides::default(),
    )
    .expect("rk3588 base builds");
    let mut tail = build_encode_tail_spec(&base, VideoCodec::H265).expect("encode tail");
    splice_preview(&mut tail, &leg).expect("splice preview leg");
    assert_eq!(
        program_input_chain(&tail),
        vec!["preview_tee"],
        "a natively-fed MPP encoder must stay linked straight off the tee"
    );
}

/// A builder that counts invocations and yields the given typed failure (no
/// real gst object) so the director's transitions are pure-testable. Each
/// invocation records the applied id it was asked to build for.
fn counting_builder(
    builds: Arc<std::sync::atomic::AtomicUsize>,
    seen: Arc<parking_lot::Mutex<Vec<String>>>,
    failure: PreviewSourceFailure,
) -> IdlePreviewBuilder {
    Box::new(move |id: &str| {
        builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        seen.lock().push(id.to_owned());
        IdleBuildOutcome::Failed(failure)
    })
}

#[test]
fn shared_preview_leg_tracks_desired_active_without_a_leg() {
    let leg = SharedPreviewLeg::new();
    assert!(!leg.desired_active());
    assert!(!leg.has_leg());

    assert_eq!(leg.activate(Some("/dev/video0")), PreviewActivation::Active);
    assert!(leg.desired_active(), "activation intent is remembered");
    assert!(!leg.has_leg(), "activate never conjures a program leg");

    leg.deactivate();
    assert!(!leg.desired_active());
}

#[test]
fn idle_preview_builder_runs_only_while_idle_and_desired() {
    use std::sync::atomic::Ordering;

    let leg = SharedPreviewLeg::new();
    let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    leg.set_idle_builder(counting_builder(
        Arc::clone(&builds),
        Arc::clone(&seen),
        PreviewSourceFailure::PipelineFailed,
    ));

    // Idle + a consumer connects with an applied source → the idle builder runs.
    leg.activate(Some("/dev/video1"));
    assert_eq!(
        builds.load(Ordering::SeqCst),
        1,
        "idle-activate builds one idle pipeline"
    );
    assert!(!leg.session_active());
    assert_eq!(seen.lock().as_slice(), ["/dev/video1"]);

    // A stream session starts → session mode; a re-activation must NOT build an
    // idle pipeline (the device belongs to the program graph).
    leg.enter_session().expect("no idle pipeline to suspend");
    assert!(leg.session_active());
    leg.activate(Some("/dev/video1"));
    assert_eq!(
        builds.load(Ordering::SeqCst),
        1,
        "no idle pipeline is built while a session holds the device"
    );

    // The session stops with the consumer still connected → idle re-arms.
    leg.leave_session();
    assert!(!leg.session_active());
    assert_eq!(
        builds.load(Ordering::SeqCst),
        2,
        "leaving a session re-arms the idle preview for the still-connected consumer"
    );

    // The last consumer leaves → no rebuild on the next cycle until a consumer
    // reconnects.
    leg.deactivate();
    assert_eq!(
        builds.load(Ordering::SeqCst),
        2,
        "deactivation does not build"
    );
}

#[test]
fn leaving_a_session_without_a_consumer_does_not_build_idle() {
    use std::sync::atomic::Ordering;

    let leg = SharedPreviewLeg::new();
    let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    leg.set_idle_builder(counting_builder(
        Arc::clone(&builds),
        seen,
        PreviewSourceFailure::PipelineFailed,
    ));

    leg.enter_session().expect("nothing to suspend");
    leg.leave_session();
    assert_eq!(
        builds.load(Ordering::SeqCst),
        0,
        "no consumer wants preview, so leaving a session builds nothing"
    );
}

#[test]
fn director_transition_table_idle_session_suspended() {
    use std::sync::atomic::Ordering;

    let leg = SharedPreviewLeg::new();
    let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    leg.set_idle_builder(counting_builder(
        Arc::clone(&builds),
        Arc::clone(&seen),
        PreviewSourceFailure::PipelineFailed,
    ));

    // IDLE, no consumer: nothing runs.
    assert!(!leg.session_active());
    assert!(!leg.has_idle());
    assert_eq!(builds.load(Ordering::SeqCst), 0);

    // IDLE → consumer connects: the idle builder is invoked for the applied id.
    leg.activate(Some("/dev/video2"));
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    assert_eq!(seen.lock().last().map(String::as_str), Some("/dev/video2"));

    // IDLE → SESSION (enter_session): session mode, device leased away.
    leg.enter_session().expect("no idle pipeline to suspend");
    assert!(leg.session_active(), "entered session mode");
    assert!(
        !leg.has_idle(),
        "idle pipeline suspended for the program graph"
    );

    // SESSION → IDLE (leave_session): re-arms idle for the still-connected
    // consumer (a fresh build for the remembered applied source).
    leg.leave_session();
    assert!(!leg.session_active());
    assert_eq!(
        builds.load(Ordering::SeqCst),
        2,
        "idle re-armed on session exit"
    );
    assert_eq!(
        seen.lock().last().map(String::as_str),
        Some("/dev/video2"),
        "re-arm reuses the remembered applied source"
    );

    // IDLE → last consumer leaves: torn down, no rebuild.
    leg.deactivate();
    assert!(!leg.has_idle());
    assert_eq!(builds.load(Ordering::SeqCst), 2);
}

#[test]
fn idle_preview_lease_releases_before_stream_build() {
    use std::sync::atomic::Ordering;

    // The start-while-preview-active race: a consumer is previewing idle when a
    // stream starts. enter_session MUST take session mode + release the device
    // BEFORE build_session opens it, and a WS-thread activate racing in during
    // the session must NOT build a second pipeline onto the leased device.
    let leg = SharedPreviewLeg::new();
    let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    leg.set_idle_builder(counting_builder(
        Arc::clone(&builds),
        seen,
        PreviewSourceFailure::PipelineFailed,
    ));

    leg.activate(Some("/dev/video0"));
    let builds_before = builds.load(Ordering::SeqCst);

    leg.enter_session().expect("suspend the idle pipeline");
    assert!(leg.session_active());
    assert!(
        !leg.has_idle(),
        "device released before the program graph opens it"
    );

    // A racing WS activate during the session is absorbed as Active (program tap
    // serves), never a second idle build contending for the leased device.
    assert_eq!(leg.activate(Some("/dev/video0")), PreviewActivation::Active);
    assert_eq!(
        builds.load(Ordering::SeqCst),
        builds_before,
        "no idle build races the program graph for the capture device"
    );
}

#[test]
fn an_idle_preview_encoder_release_race_fails_start_typed_busy() {
    let error = super::lifecycle::preview_lease_error(
        super::preview_leg::CaptureLeaseError::PreviewEncoderBusy,
    );
    match error {
        EngineError::ParamsInvalid(message) => assert!(
            message.starts_with("preview-encoder-busy:"),
            "release race must retain the stable reason: {message}"
        ),
        other => panic!("expected params.invalid, got {other:?}"),
    }
}

#[test]
fn activate_without_applied_source_yields_no_source_applied() {
    let leg = SharedPreviewLeg::new();
    let builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    leg.set_idle_builder(counting_builder(
        Arc::clone(&builds),
        seen,
        PreviewSourceFailure::PipelineFailed,
    ));

    // A consumer connects but CeraUI applied no source → typed failure, no build.
    assert_eq!(
        leg.activate(None),
        PreviewActivation::Failed(PreviewSourceFailure::NoSourceApplied)
    );
    assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(
        leg.last_failure(),
        Some(PreviewSourceFailure::NoSourceApplied)
    );
}

#[test]
fn applied_source_selection_prefers_applied_over_first_device() {
    let devices = vec![
        DiscoveredDevice::video("First Cam", "/dev/video0"),
        DiscoveredDevice::video("Applied Cam", "/dev/video2"),
    ];
    // The applied id selects its device, NEVER the first discovered one.
    let picked = select_idle_device(&devices, "/dev/video2").expect("applied device found");
    assert_eq!(picked.id, "/dev/video2");
    assert_ne!(
        picked.id, devices[0].id,
        "never falls back to the first device"
    );
    // An unknown id is a typed source-unavailable failure, not a silent fallback.
    assert_eq!(
        select_idle_device(&devices, "/dev/nope"),
        Err(PreviewSourceFailure::SourceUnavailable)
    );
}

#[tokio::test]
async fn get_capabilities_reports_set_preview_availability() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    assert!(
        engine
            .get_capabilities()
            .await
            .expect("caps")
            .preview
            .is_none(),
        "an unbound preview reports no block (legacy-tolerant)"
    );

    engine.set_preview_availability(PreviewAvailability {
        enabled: true,
        port: Some(9997),
        bound: true,
        preview_hw_capability: None,
    });
    let preview = engine
        .get_capabilities()
        .await
        .expect("caps")
        .preview
        .expect("preview availability reported");
    assert!(preview.enabled && preview.bound);
    assert_eq!(preview.port, Some(9997));
    // The bind site leaves the capability unset; the engine stamps it, so an IDLE
    // capability fetch always carries a stated answer rather than "unknown".
    assert_eq!(
        preview.preview_hw_capability,
        Some(super::preview_encode::preview_capability(engine.platform).is_some()),
        "get-capabilities states this platform's hardware-preview capability"
    );
}

#[test]
fn audio_delay_sets_ts_offset_and_clamps_on_a_delay() {
    use gstreamer::prelude::*;
    gstreamer::init().expect("gst init");
    let pipeline = gstreamer::Pipeline::new();
    let a_delay = gstreamer::ElementFactory::make("identity")
        .name(super::AUDIO_DELAY_ELEMENT)
        .build()
        .expect("identity");
    pipeline.add(&a_delay).expect("add a_delay");

    super::set_audio_delay_signed(&pipeline, 120).expect("audio delay");
    assert_eq!(a_delay.static_pad("src").unwrap().offset(), 120 * 1_000_000);

    let max = cerastream_ipc::constants::AUDIO_DELAY_MAX_MS;
    let clamped = super::clamp_audio_delay_ms(max + 5_000);
    assert_eq!(clamped, max);
    super::set_audio_delay_signed(&pipeline, i32::try_from(clamped).unwrap()).expect("audio delay");
    assert_eq!(
        a_delay.static_pad("src").unwrap().offset(),
        i64::from(max) * 1_000_000
    );
}

#[test]
fn audio_delay_is_a_noop_without_a_delay_element() {
    gstreamer::init().expect("gst init");
    let pipeline = gstreamer::Pipeline::new();
    super::set_audio_delay_signed(&pipeline, 120).expect("absent delay is a no-op");
}

#[tokio::test]
async fn reload_config_clamps_audio_delay_in_applied() {
    use cerastream_ipc::messages::{ReloadAudioConfig, ReloadConfigParams};
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let res = engine
        .reload_config(ReloadConfigParams {
            live_only: None,
            stream_id: None,
            bitrate: None,
            srt: None,
            audio: Some(ReloadAudioConfig {
                backend: None,
                delay_ms: Some(999_999),
                delay_ms_signed: None,
                meter_device: None,
            }),
            preview_encode: None,
            failover_rate_policy: None,
        })
        .await
        .expect("reload-config ok");
    assert_eq!(
        res.applied.audio.expect("audio echoed").delay_ms,
        Some(cerastream_ipc::constants::AUDIO_DELAY_MAX_MS)
    );
}

#[tokio::test]
async fn reload_config_preserves_in_range_audio_delay() {
    use cerastream_ipc::messages::{ReloadAudioConfig, ReloadConfigParams};
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let res = engine
        .reload_config(ReloadConfigParams {
            live_only: None,
            stream_id: None,
            bitrate: None,
            srt: None,
            audio: Some(ReloadAudioConfig {
                backend: None,
                delay_ms: Some(120),
                delay_ms_signed: None,
                meter_device: None,
            }),
            preview_encode: None,
            failover_rate_policy: None,
        })
        .await
        .expect("reload-config ok");
    assert_eq!(res.applied.audio.expect("audio echoed").delay_ms, Some(120));
}

/// The idle meter's device preference must reach the engine while it is IDLE —
/// that is the whole point (`switch-audio` answers `not_streaming` there). All
/// three wire states are accepted and echoed verbatim.
#[tokio::test]
async fn reload_config_accepts_the_idle_meter_device_preference() {
    use cerastream_ipc::messages::{ReloadAudioConfig, ReloadConfigParams};
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    for wanted in [None, Some(Some("hw:CARD=usbaudio".to_string())), Some(None)] {
        let res = engine
            .reload_config(ReloadConfigParams {
                live_only: None,
                stream_id: None,
                bitrate: None,
                srt: None,
                audio: Some(ReloadAudioConfig {
                    backend: None,
                    delay_ms: None,
                    delay_ms_signed: None,
                    meter_device: wanted.clone(),
                }),
                preview_encode: None,
                failover_rate_policy: None,
            })
            .await
            .expect("reload-config is idle-safe");
        assert_eq!(
            res.applied.audio.expect("audio echoed").meter_device,
            wanted
        );
    }
}

#[test]
fn relay_protocol_default_preserves_direct_srt() {
    use cerastream_core::config::RelayProtocol;
    assert_eq!(Config::default().srt.relay_protocol, RelayProtocol::Srt);
}

#[test]
fn relay_protocol_maps_onto_the_transport_seam() {
    use cerastream_core::config::RelayProtocol;
    use cerastream_transport::RelayProtocol as TransportProtocol;
    assert_eq!(
        super::map_protocol(RelayProtocol::Srtla),
        TransportProtocol::Srtla
    );
    assert_eq!(
        super::map_protocol(RelayProtocol::Srt),
        TransportProtocol::Srt
    );
    assert_eq!(
        super::map_protocol(RelayProtocol::Rist),
        TransportProtocol::Rist
    );
}

#[test]
fn program_audio_device_branch_muxes_device_and_silence_legs() {
    use std::str::FromStr;

    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP program_audio_device_branch: gstreamer init failed");
        return;
    }
    for f in [
        "mpegtsmux",
        "fallbackswitch",
        "alsasrc",
        "audiotestsrc",
        "audioconvert",
        "audioresample",
        "capsfilter",
        "opusenc",
        "opusparse",
        "identity",
        "queue",
    ] {
        if gstreamer::ElementFactory::find(f).is_none() {
            eprintln!("SKIP program_audio_device_branch: '{f}' unavailable");
            return;
        }
    }

    let pipeline = gstreamer::Pipeline::new();
    let mux = gstreamer::ElementFactory::make("mpegtsmux")
        .name("mux")
        .build()
        .expect("mpegtsmux");
    pipeline.add(&mux).expect("add mux");
    let enc = super::NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };

    let device = ResolvedAudioDevice::new(
        cerastream_core::config::AudioBackend::Alsa,
        "default",
        "default",
    );
    let mut branch = super::attach_device_audio(&pipeline, &mux, "usbaudio", &device, &enc, -120)
        .expect("device branch builds and links into the program mux");

    // Two switch legs (device + silence) both reach the mux; the a_delay
    // identity carries the initial signed delay for the reload path.
    assert_eq!(branch.active_id(), "usbaudio");
    let a_delay = pipeline
        .by_name(super::AUDIO_DELAY_ELEMENT)
        .expect("a_delay identity present on the program pipeline");
    assert_eq!(
        a_delay.static_pad("src").unwrap().offset(),
        -120 * 1_000_000
    );

    // switch-audio drives device⇄silence by id; an unknown id is typed.
    assert_eq!(branch.set_active_by_id("silence").unwrap(), "silence");
    assert_eq!(branch.active_id(), "silence");
    assert_eq!(branch.set_active_by_id("usbaudio").unwrap(), "usbaudio");
    assert!(matches!(
        branch.set_active_by_id("ghost"),
        Err(EngineError::AudioDeviceNotFound(_))
    ));

    let _ = gstreamer::Caps::from_str(super::DEFAULT_AUDIO_CAPS).expect("caps parse");
    let _ = pipeline.set_state(gstreamer::State::Null);
}

#[test]
fn opaque_pcm_reaches_program_alsasrc_verbatim() {
    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP opaque_pcm_program_audio: gstreamer init failed");
        return;
    }
    for factory in [
        "mpegtsmux",
        "fallbackswitch",
        "alsasrc",
        "audiotestsrc",
        "audioconvert",
        "audioresample",
        "capsfilter",
        "opusenc",
        "opusparse",
        "identity",
        "queue",
        "level",
    ] {
        if gstreamer::ElementFactory::find(factory).is_none() {
            eprintln!("SKIP opaque_pcm_program_audio: '{factory}' unavailable");
            return;
        }
    }

    let pcm = "bluealsa:DEV=AA:BB:CC:DD:EE:FF,PROFILE=sco";
    let pipeline = gstreamer::Pipeline::new();
    let mux = gstreamer::ElementFactory::make("mpegtsmux")
        .name("mux")
        .build()
        .expect("mpegtsmux");
    pipeline.add(&mux).expect("add mux");
    let enc = super::NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };

    let device = ResolvedAudioDevice::new(cerastream_core::config::AudioBackend::Alsa, pcm, pcm);
    let branch = super::attach_device_audio(&pipeline, &mux, pcm, &device, &enc, 0)
        .expect("opaque device branch builds");
    assert_eq!(branch.device(), pcm);
    let mut elements = pipeline.iterate_recurse();
    let mut alsasrc = None;
    while let Ok(Some(element)) = elements.next() {
        if element
            .factory()
            .is_some_and(|factory| factory.name() == "alsasrc")
        {
            alsasrc = Some(element);
            break;
        }
    }
    let alsasrc = alsasrc.expect("program alsasrc");
    assert_eq!(alsasrc.property::<String>("device"), pcm);
    let _ = pipeline.set_state(gstreamer::State::Null);
}

/// FU-41-A regression (board soak, 2026-07-26): the meter went completely dark for
/// a whole live session because the program graph carried NO `level` element at all
/// — `splice_audio_level` keys on a `Role::AudioEncoder` in the encode-tail SPEC,
/// and the program audio branch is assembled imperatively AFTER realization, so that
/// splice was a permanent no-op on every real device pipeline. Every program-audio
/// shape must carry the tap that ADR-0007 §4's `Active` state routes to.
#[test]
fn every_program_audio_shape_carries_the_meter_level_tap() {
    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP program_audio_level_tap: gstreamer init failed");
        return;
    }
    for f in [
        "mpegtsmux",
        "alsasrc",
        "audiotestsrc",
        "audioconvert",
        "audioresample",
        "capsfilter",
        "fallbackswitch",
        "level",
        "opusenc",
        "opusparse",
        "identity",
        "queue",
    ] {
        if gstreamer::ElementFactory::find(f).is_none() {
            eprintln!("SKIP program_audio_level_tap: '{f}' unavailable");
            return;
        }
    }

    let enc = super::NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };

    for shape in ["device", "silence", "embedded"] {
        let pipeline = gstreamer::Pipeline::new();
        let mux = gstreamer::ElementFactory::make("mpegtsmux")
            .name("mux")
            .build()
            .expect("mpegtsmux");
        pipeline.add(&mux).expect("add mux");
        let device = ResolvedAudioDevice::new(
            cerastream_core::config::AudioBackend::Alsa,
            "default",
            "default",
        );
        match shape {
            "device" => {
                super::attach_device_audio(&pipeline, &mux, "usbaudio", &device, &enc, 0)
                    .map(|_| ())
                    .expect("device branch builds");
            }
            "embedded" => {
                let src = gstreamer::ElementFactory::make("audiotestsrc")
                    .name("ingest_audio")
                    .build()
                    .expect("audiotestsrc");
                pipeline.add(&src).expect("add fake ingest audio source");
                let src_pad = src.static_pad("src").expect("audiotestsrc src pad");
                super::attach_embedded_audio(&pipeline, &mux, &enc, &src_pad, 0)
                    .map(|_| ())
                    .expect("embedded branch builds");
            }
            _ => super::attach_silence_audio(&pipeline, &mux, &enc, 0)
                .expect("silence branch builds"),
        }

        let level = pipeline
            .by_name(super::PROGRAM_LEVEL_ELEMENT)
            .unwrap_or_else(|| {
                panic!("{shape} program audio must carry the '{}' meter tap — without it the meter goes dark for the whole session", super::PROGRAM_LEVEL_ELEMENT)
            });
        assert!(
            level.property::<bool>("post-messages"),
            "{shape}: the tap must POST its levels — a silent level element meters nothing"
        );
        assert_eq!(
            level.property::<u64>("interval"),
            super::PROGRAM_LEVEL_INTERVAL_NS,
            "{shape}: the tap posts at the same 10 Hz the host's throttle expects"
        );
        for direction in ["sink", "src"] {
            assert!(
                level
                    .static_pad(direction)
                    .and_then(|pad| pad.peer())
                    .is_some(),
                "{shape}: the tap must be LINKED IN-LINE on the audio path ({direction} pad) — \
                 an orphaned level element is parented, named, and meters nothing"
            );
        }
        let _ = pipeline.set_state(gstreamer::State::Null);
    }
}

#[test]
fn silence_only_audio_muxes_a_single_leg() {
    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP silence_only_audio: gstreamer init failed");
        return;
    }
    for f in [
        "mpegtsmux",
        "audiotestsrc",
        "audioconvert",
        "audioresample",
        "capsfilter",
        "opusenc",
        "opusparse",
        "identity",
        "queue",
    ] {
        if gstreamer::ElementFactory::find(f).is_none() {
            eprintln!("SKIP silence_only_audio: '{f}' unavailable");
            return;
        }
    }
    let pipeline = gstreamer::Pipeline::new();
    let mux = gstreamer::ElementFactory::make("mpegtsmux")
        .name("mux")
        .build()
        .expect("mpegtsmux");
    pipeline.add(&mux).expect("add mux");
    let enc = super::NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };
    super::attach_silence_audio(&pipeline, &mux, &enc, 0)
        .expect("silence-only audio builds and links into the mux");
    assert!(
        pipeline.by_name(super::AUDIO_DELAY_ELEMENT).is_some(),
        "silence branch also carries the a_delay identity"
    );
    let _ = pipeline.set_state(gstreamer::State::Null);
}

#[test]
fn embedded_audio_pad_links_into_mpegtsmux_request_pad() {
    use std::str::FromStr;

    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP embedded_audio_pad_links_into_mpegtsmux: gstreamer init failed");
        return;
    }
    for f in [
        "mpegtsmux",
        "audiotestsrc",
        "capsfilter",
        "audioconvert",
        "audioresample",
        "opusenc",
        "opusparse",
    ] {
        if gstreamer::ElementFactory::find(f).is_none() {
            eprintln!("SKIP embedded_audio_pad_links_into_mpegtsmux: '{f}' unavailable");
            return;
        }
    }

    let pipeline = gstreamer::Pipeline::new();
    let mux = gstreamer::ElementFactory::make("mpegtsmux")
        .build()
        .expect("mpegtsmux");
    pipeline.add(&mux).expect("add mux");

    let src = gstreamer::ElementFactory::make("audiotestsrc")
        .build()
        .expect("audiotestsrc");
    let caps_el = gstreamer::ElementFactory::make("capsfilter")
        .build()
        .expect("capsfilter");
    let caps = gstreamer::Caps::from_str(super::DEFAULT_AUDIO_CAPS).expect("audio caps");
    caps_el.set_property("caps", &caps);
    pipeline.add(&src).expect("add audiotestsrc");
    pipeline.add(&caps_el).expect("add capsfilter");
    src.link(&caps_el).expect("link audiotestsrc -> capsfilter");
    let audio_pad = caps_el.static_pad("src").expect("capsfilter src pad");

    let before = mux.sink_pads().len();
    let branch = super::NetworkAudioBranch {
        encoder: "opusenc",
        parser: "opusparse",
    };
    let mux_sink = super::attach_embedded_audio(&pipeline, &mux, &branch, &audio_pad, 0)
        .expect("embedded audio splices into the mux");

    assert_eq!(
        mux.sink_pads().len(),
        before + 1,
        "the program mux gained exactly one audio request sink pad"
    );
    assert!(
        mux.sink_pads().iter().any(|p| p.name() == mux_sink.name()),
        "the returned pad is the muxer's new audio sink pad"
    );
    assert!(
        audio_pad.is_linked(),
        "the source audio pad linked into the encode branch"
    );

    let _ = pipeline.set_state(gstreamer::State::Null);
}

#[test]
fn network_video_branch_requests_a_switch_sink_pad() {
    use std::str::FromStr;

    use gstreamer::prelude::*;

    if gstreamer::init().is_err() {
        eprintln!("SKIP network_video_branch: gstreamer init failed");
        return;
    }
    for f in [
        "fallbackswitch",
        "videoconvert",
        "videoscale",
        "videorate",
        "capsfilter",
        "queue",
    ] {
        if gstreamer::ElementFactory::find(f).is_none() {
            eprintln!("SKIP network_video_branch: '{f}' unavailable");
            return;
        }
    }

    let pipeline = gstreamer::Pipeline::new();
    let switch = gstreamer::ElementFactory::make("fallbackswitch")
        .build()
        .expect("fallbackswitch");
    pipeline.add(&switch).expect("add switch");
    let caps = gstreamer::Caps::from_str(OUTPUT_CAPS).expect("output caps");

    let before = switch.sink_pads().len();
    let (head, switch_pad) = super::build_network_video_branch(
        &pipeline,
        &switch,
        &caps,
        0,
        super::platform_plan::PlatformPlan::new(HardwareKind::Generic),
    )
    .expect("network video branch splices into the switch");

    assert_eq!(
        switch.sink_pads().len(),
        before + 1,
        "the switch gained exactly one network video sink pad"
    );
    assert!(
        switch
            .sink_pads()
            .iter()
            .any(|p| p.name() == switch_pad.name()),
        "the returned pad is the switch's new sink pad"
    );
    assert_eq!(
        head.direction(),
        gstreamer::PadDirection::Sink,
        "the branch head sink pad awaits the demux video pad"
    );

    let _ = pipeline.set_state(gstreamer::State::Null);
}

#[test]
fn program_audio_encoder_follows_the_requested_codec() {
    use cerastream_core::graph::AudioCodec;
    use cerastream_ipc::messages::AudioConfig;

    assert_eq!(super::resolve_audio_codec(Some("opus")), AudioCodec::Opus);
    assert_eq!(super::resolve_audio_codec(Some("AAC")), AudioCodec::Aac);
    assert_eq!(super::resolve_audio_codec(None), AudioCodec::Aac);
    assert_eq!(super::resolve_audio_codec(Some("flac")), AudioCodec::Aac);

    let opus = super::resolve_network_audio_branch(Some(&AudioConfig {
        codec: Some("opus".to_string()),
        ..Default::default()
    }));
    assert_eq!(opus.encoder, "opusenc");
    assert_eq!(opus.parser, "opusparse");

    let unknown = super::resolve_network_audio_branch(Some(&AudioConfig {
        codec: Some("weird-codec".to_string()),
        ..Default::default()
    }));
    assert_eq!(unknown.encoder, "voaacenc");
    assert_eq!(unknown.parser, "aacparse");
}

#[test]
fn audio_delay_signed_sets_ts_offset_and_clamps() {
    use gstreamer::prelude::*;
    gstreamer::init().expect("gst init");
    let pipeline = gstreamer::Pipeline::new();
    let a_delay = gstreamer::ElementFactory::make("identity")
        .name(super::AUDIO_DELAY_ELEMENT)
        .build()
        .expect("identity");
    pipeline.add(&a_delay).expect("add a_delay");

    super::set_audio_delay_signed(&pipeline, -120).expect("signed delay");
    assert_eq!(
        a_delay.static_pad("src").unwrap().offset(),
        -120 * 1_000_000
    );

    let max = i32::try_from(cerastream_ipc::constants::AUDIO_DELAY_MAX_MS).unwrap();

    let over = super::clamp_audio_delay_ms_signed(999_999);
    assert_eq!(over, max);
    super::set_audio_delay_signed(&pipeline, over).expect("signed delay");
    assert_eq!(
        a_delay.static_pad("src").unwrap().offset(),
        i64::from(max) * 1_000_000
    );

    let under = super::clamp_audio_delay_ms_signed(-999_999);
    assert_eq!(under, -max);
}

#[tokio::test]
async fn panic_while_holding_inner_lock_does_not_poison_the_engine() {
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));

    let poisoner = Arc::clone(&engine);
    let handle = thread::spawn(move || {
        let _guard = poisoner.inner.lock();
        panic!("simulated panic while the inner lock is held");
    });
    assert!(handle.join().is_err(), "the poisoner thread must panic");

    // RED on the pre-fix `std::sync::Mutex`: the panic above would have
    // POISONED `inner`, so this `watchdog_healthy()` would re-panic on its
    // `.lock().expect("engine inner poisoned")` and take down the watchdog
    // gate. `parking_lot::Mutex` released the guard cleanly on unwind, so the
    // engine still answers (GREEN).
    assert!(
        engine.watchdog_healthy(),
        "watchdog must stay healthy after a panic released the inner lock"
    );

    let stopped = engine
        .stop(None)
        .await
        .expect("stop re-locks inner and must succeed after recovery");
    assert_eq!(stopped.state, StreamState::Idle);

    let devices = engine
        .list_devices(None)
        .await
        .expect("list-devices re-locks device_registry and must succeed");
    assert!(devices.devices.is_empty());
}

#[test]
fn floor_bitrate_kbps_never_returns_zero() {
    assert_eq!(super::floor_bitrate_kbps(0, 0), 1);
    assert_eq!(super::floor_bitrate_kbps(0, 300), 300);
    assert_eq!(super::floor_bitrate_kbps(250, 300), 300);
    assert_eq!(super::floor_bitrate_kbps(4000, 300), 4000);
    assert_eq!(super::floor_bitrate_kbps(4000, 0), 4000);
}

#[test]
fn floor_bitrate_kbps_covers_zero_one_min_max() {
    // 0: floored to 1 when no higher minimum applies.
    assert_eq!(super::floor_bitrate_kbps(0, 0), 1);
    // 1: the absolute floor.
    assert_eq!(super::floor_bitrate_kbps(1, 0), 1);
    assert_eq!(super::floor_bitrate_kbps(0, 1), 1);
    // min: a sub-minimum target is raised to the configured minimum.
    assert_eq!(super::floor_bitrate_kbps(1, 500), 500);
    // max: the largest representable target passes through unchanged.
    assert_eq!(super::floor_bitrate_kbps(u32::MAX, 500), u32::MAX);
    assert_eq!(super::floor_bitrate_kbps(u32::MAX, u32::MAX), u32::MAX);
}

// C9: the 20 ms loop must never write a 0 bitrate to the encoder, even when the
// balancer's 100 Kbps rounding drives its output to 0 and the configured floor
// is 0. Pre-fix this recorded `bitrate=0`; the floor guarantees `>= 1`.
#[test]
fn bitrate_loop_never_sets_encoder_below_floor() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::engine::bitrate_bounds::{BitrateBounds, LiveBitrateBounds};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use cerastream_bitrate::{
        AdaptiveConfig, AimdConfig, BalancerKind, BalancerRunner, Config as BitrateConfig,
    };
    use cerastream_transport::{
        Transport, TransportConfig, TransportError, TransportStats, PAYLOAD_FULL,
    };

    struct StubTransport;
    impl Transport for StubTransport {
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

    // A fixed balancer whose max sits below the 100 Kbps rounding step: its
    // output rounds straight to 0 bps — the exact edge that wedged the encoder.
    let cfg = BitrateConfig {
        min_bitrate: 0,
        max_bitrate: 50,
        balancer: BalancerKind::Fixed,
        srt_latency: 2000,
        adaptive: AdaptiveConfig::default(),
        aimd: AimdConfig::default(),
    };
    let runner = BalancerRunner::new(&cfg, None, 2000, PAYLOAD_FULL as i32).unwrap();

    let seen = Arc::new(Mutex::new(Vec::<u32>::new()));
    let spy = {
        let seen = Arc::clone(&seen);
        move |step: crate::engine::pipeline::Step| {
            seen.lock().unwrap().push(step.kbps());
            Ok(())
        }
    };

    let transport: Arc<dyn Transport> = Arc::new(StubTransport);
    let bounds = Arc::new(LiveBitrateBounds::new(BitrateBounds::new(0, 50)));
    let stop = Arc::new(AtomicBool::new(false));

    let handle = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let egress = EgressHandles::for_session(2_000, 6_000_000);
            super::bitrate_loop(
                transport,
                spy,
                || None,
                runner,
                bounds,
                egress,
                None,
                Instant::now(),
                stop,
            );
        })
    };

    std::thread::sleep(Duration::from_millis(100));
    stop.store(true, Ordering::Release);
    handle.join().unwrap();

    let seen = seen.lock().unwrap();
    assert!(
        !seen.is_empty(),
        "the bitrate loop should have applied at least one bitrate"
    );
    assert!(
        seen.iter().all(|&kbps| kbps >= 1),
        "encoder bitrate was driven below the floor: {seen:?}"
    );
}

// C8: an EOS on the pipeline bus must be surfaced as a terminal Status event,
// not silently swallowed (which would stall the stream with no signal).
#[tokio::test]
async fn bus_loop_publishes_terminal_status_on_eos() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use cerastream_ipc::events::Event;
    use cerastream_ipc::messages::StreamState;
    use cerastream_ipc::EventBus;

    if gstreamer::init().is_err() {
        eprintln!("SKIP bus_loop_publishes_terminal_status_on_eos: gstreamer init failed");
        return;
    }

    let gst_bus = gstreamer::Bus::new();
    gst_bus
        .post(gstreamer::message::Eos::new())
        .expect("post EOS to test bus");

    let event_bus = EventBus::new();
    let mut rx = event_bus.subscribe();

    let stop = Arc::new(AtomicBool::new(false));
    let handle = {
        let stop = Arc::clone(&stop);
        let event_bus = event_bus.clone();
        std::thread::spawn(move || {
            super::bus_loop(
                gst_bus,
                Some(event_bus),
                StreamingLevelTap::default(),
                super::capture_rebind::bus_error::CaptureErrorRouter::default(),
                stop,
            );
        })
    };

    let envelope = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("a terminal event should be published within 2s")
        .expect("event channel open");

    stop.store(true, Ordering::Release);
    handle.join().unwrap();

    match &envelope.params {
        Event::Status {
            state,
            streaming,
            active_input,
            ..
        } => {
            assert_eq!(*state, StreamState::Idle);
            assert!(!*streaming, "EOS must surface as not-streaming");
            assert!(active_input.is_none());
        }
        other => panic!("expected a terminal Status event on EOS, got {other:?}"),
    }
}

// ---- Todo 16: passthrough eligibility matrix + guards (layers A/B/C) ----

fn dual_codec_device() -> DiscoveredDevice {
    let entries: Vec<CapsEntry> = ["video/x-h264", "video/x-h265", "image/jpeg"]
        .iter()
        .map(|m| CapsEntry::new(m).dims(1920, 1080).framerate("30/1"))
        .collect();
    DiscoveredDevice::video("UVC Dual", "/dev/video0")
        .with_caps(CapsSummary::from_entries(&entries))
        .with_caps_entries(entries)
}

fn uvc_h264() -> InputKind {
    InputKind::UvcH264 {
        index: None,
        resolution: None,
        framerate: None,
        profile_high: false,
    }
}

fn uvc_h265() -> InputKind {
    InputKind::UvcH265 {
        index: None,
        resolution: None,
        framerate: None,
    }
}

// (A) Codec-matched source selection against synthetic device caps.
#[test]
fn layer_a_matches_capture_codec_to_output_codec() {
    let dev = dual_codec_device();
    let ovr = Overrides::default();
    assert!(
        matches!(
            libuvc_matched_kind(VideoCodec::H265, &dev, &ovr),
            InputKind::UvcH265 { .. }
        ),
        "H.265 output + device offers H.265 ⇒ capture H.265"
    );
    assert!(
        matches!(
            libuvc_matched_kind(VideoCodec::H264, &dev, &ovr),
            InputKind::UvcH264 { .. }
        ),
        "H.264 output + device offers H.264 ⇒ capture H.264"
    );
}

#[test]
fn layer_a_falls_back_to_the_only_offered_codec() {
    let h265_only = {
        let entries = [CapsEntry::new("video/x-h265")
            .dims(1920, 1080)
            .framerate("30/1")];
        DiscoveredDevice::video("UVC 265", "/dev/video0")
            .with_caps(CapsSummary::from_entries(&entries))
    };
    // H.264 requested but device offers only H.265: capture H.265 (cross-codec).
    assert!(matches!(
        libuvc_matched_kind(VideoCodec::H264, &h265_only, &Overrides::default()),
        InputKind::UvcH265 { .. }
    ));
}

// (C) Static eligibility gates.
#[test]
fn static_eligibility_passes_same_codec_no_overlay_native_caps() {
    let dev = dual_codec_device();
    let ovr = Overrides::default();
    assert_eq!(
        static_passthrough_eligibility(
            Some(&uvc_h264()),
            Some(&dev),
            VideoCodec::H264,
            false,
            &ovr
        ),
        Ok(uvc_h264())
    );
}

#[test]
fn static_eligibility_rejects_overlay_cross_codec_caps_and_non_compressed() {
    let dev = dual_codec_device();
    let ovr = Overrides::default();
    // same-codec + overlay ⇒ OverlayEnabled
    assert_eq!(
        static_passthrough_eligibility(Some(&uvc_h264()), Some(&dev), VideoCodec::H264, true, &ovr),
        Err(PassthroughIneligible::OverlayEnabled)
    );
    // cross-codec (H.264 capture, H.265 output) ⇒ CrossCodec
    assert_eq!(
        static_passthrough_eligibility(
            Some(&uvc_h264()),
            Some(&dev),
            VideoCodec::H265,
            false,
            &ovr
        ),
        Err(PassthroughIneligible::CrossCodec)
    );
    // forced caps change (device offers no 720p entry) ⇒ CapsChange
    let scaled = Overrides {
        resolution: Some(Resolution::P720),
        ..Default::default()
    };
    assert_eq!(
        static_passthrough_eligibility(
            Some(&uvc_h264()),
            Some(&dev),
            VideoCodec::H264,
            false,
            &scaled
        ),
        Err(PassthroughIneligible::CapsChange)
    );
    // no compressed kind (test/network/raw) ⇒ NotCompressed
    assert_eq!(
        static_passthrough_eligibility(None, None, VideoCodec::H264, false, &ovr),
        Err(PassthroughIneligible::NotCompressed)
    );
}

// (C) The full mode × adaptive × static × GOP-probe consequence matrix.
fn eligible_probe() -> GopProbe {
    GopProbe::Eligible {
        duration_ms: 1200,
        mode: Some((1920, 1080, 30.0)),
    }
}
fn ineligible_probe() -> GopProbe {
    GopProbe::Ineligible { duration_ms: 900 }
}
fn unknown_probe() -> GopProbe {
    GopProbe::Unknown { duration_ms: 50 }
}
fn release_late_probe() -> GopProbe {
    GopProbe::ReleaseLate { duration_ms: 1300 }
}

#[test]
fn matrix_same_codec_overlay_resolves_to_transcode() {
    // Overlay makes static ineligible; on ⇒ transcode (no probe run).
    let d = decide_passthrough(
        VideoPassthrough::On,
        false,
        Err(PassthroughIneligible::OverlayEnabled),
        || panic!("probe must NOT run when static-ineligible under on"),
    );
    assert!(matches!(d, PassthroughDecision::Transcode { .. }));
}

#[test]
fn matrix_adaptive_active_on_transcodes_without_probe() {
    let d = decide_passthrough(VideoPassthrough::On, true, Ok(uvc_h264()), || {
        panic!("adaptive-active on must NOT probe")
    });
    match d {
        PassthroughDecision::Transcode { log_reason, .. } => {
            assert_eq!(log_reason, "adaptive-active")
        }
        other => panic!("expected transcode, got {other:?}"),
    }
}

/// Released CeraUI sends `auto` on every Start and a saved `force` as it is, so
/// neither, nor `off`, may stream the camera's own bitrate: only `on` can.
#[test]
fn matrix_only_on_can_pass_through() {
    for mode in [
        VideoPassthrough::Auto,
        VideoPassthrough::Force,
        VideoPassthrough::Off,
    ] {
        for (adaptive, reason) in [(false, "passthrough-off"), (true, "adaptive-active")] {
            let reason = if mode == VideoPassthrough::Off {
                "passthrough-off"
            } else {
                reason
            };
            assert_eq!(
                decide_passthrough(mode, adaptive, Ok(uvc_h264()), || {
                    panic!("{mode:?} must NOT probe")
                }),
                PassthroughDecision::Transcode {
                    gop_probe_outcome: "skipped",
                    gop_probe_ms: None,
                    log_reason: reason,
                },
                "{mode:?} adaptive={adaptive}"
            );
        }
    }
    assert!(matches!(
        decide_passthrough(VideoPassthrough::On, false, Ok(uvc_h264()), eligible_probe),
        PassthroughDecision::Passthrough { .. }
    ));
}

#[test]
fn matrix_on_gop_too_long_and_unknown_transcode() {
    let long = decide_passthrough(
        VideoPassthrough::On,
        false,
        Ok(uvc_h264()),
        ineligible_probe,
    );
    match long {
        PassthroughDecision::Transcode {
            gop_probe_outcome, ..
        } => assert_eq!(gop_probe_outcome, "ineligible"),
        other => panic!("{other:?}"),
    }
    let unknown = decide_passthrough(VideoPassthrough::On, false, Ok(uvc_h264()), unknown_probe);
    match unknown {
        PassthroughDecision::Transcode {
            gop_probe_outcome, ..
        } => assert_eq!(gop_probe_outcome, "unknown"),
        other => panic!("{other:?}"),
    }
}

/// A camera that cannot pass through re-encodes, naming why; no Start is refused.
#[test]
fn matrix_on_never_refuses_a_start() {
    let cases = [
        (
            Err(PassthroughIneligible::OverlayEnabled),
            eligible_probe as fn() -> GopProbe,
            "overlay-enabled",
        ),
        (
            Err(PassthroughIneligible::CapsChange),
            eligible_probe,
            "caps-change",
        ),
        (Ok(uvc_h264()), ineligible_probe, "gop-too-long"),
        (Ok(uvc_h264()), unknown_probe, "gop-unknown"),
        (Ok(uvc_h264()), release_late_probe, "camera-close-slow"),
    ];
    for (static_result, probe, reason) in cases {
        match decide_passthrough(VideoPassthrough::On, false, static_result, probe) {
            PassthroughDecision::Transcode { log_reason, .. } => assert_eq!(log_reason, reason),
            other => panic!("{reason}: expected transcode, got {other:?}"),
        }
    }
}

#[test]
fn matrix_passthrough_off_transcodes_without_probe() {
    let d = decide_passthrough(VideoPassthrough::Off, false, Ok(uvc_h265()), || {
        panic!("off must NOT probe")
    });
    match d {
        PassthroughDecision::Transcode {
            gop_probe_outcome,
            gop_probe_ms,
            log_reason,
        } => {
            assert_eq!(gop_probe_outcome, "skipped");
            assert_eq!(gop_probe_ms, None);
            assert_eq!(log_reason, "passthrough-off");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn matrix_eligible_probe_enters_passthrough_with_the_matched_kind() {
    let d = decide_passthrough(VideoPassthrough::On, false, Ok(uvc_h265()), eligible_probe);
    match d {
        PassthroughDecision::Passthrough {
            kind,
            gop_probe_ms,
            mode,
        } => {
            assert!(matches!(kind, InputKind::UvcH265 { .. }));
            assert_eq!(gop_probe_ms, 1200);
            assert_eq!(mode, Some((1920, 1080, 30.0)), "the probe's measured mode");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn classify_gop_thresholds() {
    // ≤2s widest gap between ≥2 keyframes ⇒ eligible.
    assert!(matches!(
        classify_gop(
            &[0, 1_000_000_000, 2_000_000_000],
            true,
            2500,
            Some((1280, 720, 30.0))
        ),
        GopProbe::Eligible {
            mode: Some((1280, 720, _)),
            ..
        }
    ));
    // >2s gap ⇒ ineligible.
    assert!(matches!(
        classify_gop(&[0, 3_000_000_000], true, 3100, None),
        GopProbe::Ineligible { .. }
    ));
    // frames seen but no cadence within the full window ⇒ ineligible (too long).
    assert!(matches!(
        classify_gop(&[], true, GOP_PROBE_MAX.as_millis() as u64, None),
        GopProbe::Ineligible { .. }
    ));
    // nothing observed ⇒ unknown.
    assert!(matches!(
        classify_gop(&[], false, 40, None),
        GopProbe::Unknown { .. }
    ));
}

// (E) set-bitrate during passthrough returns the typed non-applied result.
#[tokio::test]
async fn set_bitrate_during_passthrough_is_typed_no_op() {
    let engine = started_passthrough_engine().await;
    let res = engine
        .set_bitrate(SetBitrateParams { max_bitrate: 4000 })
        .await
        .expect("set-bitrate returns a typed result, not an error");
    assert_eq!(res.applied.max_bitrate, 4000, "applied echoes the request");
    assert_eq!(res.bitrate_control, Some(BitrateControl::SourceFixed));
    assert_eq!(res.reason.as_deref(), Some("passthrough"));
    engine.shutdown().await;
}

// (E) a bitrate-bearing reload-config during passthrough returns non-applied.
#[tokio::test]
async fn reload_config_bitrate_during_passthrough_is_typed_no_op() {
    let engine = started_passthrough_engine().await;
    let params = ReloadConfigParams {
        live_only: None,
        stream_id: None,
        bitrate: Some(cerastream_ipc::messages::ReloadBitrate {
            min_bitrate: None,
            max_bitrate: Some(5000),
            balancer: None,
        }),
        srt: None,
        audio: None,
        preview_encode: None,
        failover_rate_policy: None,
    };
    let res = engine.reload_config(params).await.expect("typed result");
    assert_eq!(res.bitrate_control, Some(BitrateControl::SourceFixed));
    assert_eq!(res.reason.as_deref(), Some("passthrough"));
    engine.shutdown().await;
}

// (E) switch-input during passthrough fails with the machine-stable reason.
#[tokio::test]
async fn switch_input_during_passthrough_requires_restart() {
    let engine = started_passthrough_engine().await;
    let err = engine
        .switch_input(SwitchInputParams {
            input_id: "anything".to_string(),
            mode: InputMode::Manual,
        })
        .await
        .expect_err("switch-input must fail during passthrough");
    match err {
        EngineError::ParamsInvalid(msg) => {
            assert!(
                msg.starts_with("passthrough-restart-required:"),
                "machine-stable reason, got: {msg}"
            );
        }
        other => panic!("expected params.invalid, got {other:?}"),
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn passthrough_refuses_keyframe_typed() {
    let engine = started_passthrough_engine().await;
    let error = engine
        .request_keyframe()
        .await
        .expect_err("passthrough has no encoder to force");
    match error {
        EngineError::ParamsInvalid(message) => assert!(
            message.starts_with("passthrough-restart-required:"),
            "typed refusal must match switch-input's class: {message}"
        ),
        other => panic!("expected params.invalid, got {other:?}"),
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn request_keyframe_sends_force_key_unit() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let _ = gst::init();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let encoder = gst::ElementFactory::make("identity")
        .build()
        .expect("identity factory");
    let source = gst::ElementFactory::make("identity")
        .build()
        .expect("identity source factory");
    let observed = Arc::new(AtomicBool::new(false));
    let observed_in_probe = Arc::clone(&observed);
    encoder
        .static_pad("src")
        .expect("encoder source pad")
        .add_probe(gst::PadProbeType::EVENT_UPSTREAM, move |_, info| {
            if let Some(gst::PadProbeData::Event(event)) = info.data.as_ref() {
                if let Ok(force) = gstreamer_video::UpstreamForceKeyUnitEvent::parse(event) {
                    observed_in_probe.store(force.all_headers, Ordering::SeqCst);
                    return gst::PadProbeReturn::Handled;
                }
            }
            gst::PadProbeReturn::Ok
        });
    let mut session = Session::fake(Arc::new(StubTransport));
    session
        .pipeline
        .add_many([&source, &encoder])
        .expect("test encoder chain added");
    source.link(&encoder).expect("source linked to encoder");
    session
        .pipeline
        .set_state(gst::State::Playing)
        .expect("test encoder chain playing");
    session.encoder = Some(encoder);
    engine.inner.lock().session = Some(session);

    let result = engine.request_keyframe().await.expect("force key unit");

    assert!(result.applied);
    assert!(
        observed.load(Ordering::SeqCst),
        "all-headers force event must enter the encoder, not bypass it upstream"
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn request_keyframe_reports_encoder_refusal() {
    gst::init().expect("GStreamer init");
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let encoder = gst::ElementFactory::make("identity")
        .build()
        .expect("identity factory");
    let mut session = Session::fake(Arc::new(StubTransport));
    session.pipeline.add(&encoder).expect("encoder added");
    session
        .pipeline
        .set_state(gst::State::Playing)
        .expect("playing");
    // An unlinked identity cannot handle a keyframe request. The same event
    // succeeds on the handled encoder-src probe in the positive test above.
    session.encoder = Some(encoder);
    engine.inner.lock().session = Some(session);

    let result = engine.request_keyframe().await.expect("request result");

    engine.shutdown().await;
    assert!(
        !result.applied,
        "a refused event must not be reported as applied"
    );
}

// (E) the bus watch is alive in passthrough (error surfaces) with NO bitrate thread.
#[tokio::test]
async fn passthrough_bus_watch_alive_without_a_bitrate_thread() {
    if gstreamer::init().is_err() {
        eprintln!("SKIP passthrough_bus_watch_alive: gstreamer init failed");
        return;
    }
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    let event_bus = EventBus::new();
    engine.set_bus(event_bus.clone());
    let mut rx = event_bus.subscribe();

    let transport: Arc<dyn Transport> = Arc::new(StubTransport);
    let mut session = Session::fake_passthrough(transport);
    let gst_bus = session.pipeline.bus().expect("pipeline bus");
    engine.spawn_threads(&mut session, BalancerAlgorithm::Adaptive);

    assert!(
        session.bitrate_thread.is_none(),
        "passthrough starts NO adaptive-bitrate thread"
    );
    assert!(
        session.bus_thread.is_some(),
        "passthrough retains the bus watch"
    );

    gst_bus
        .post(gst::message::Error::new(
            gst::CoreError::Failed,
            "synthetic passthrough bus error",
        ))
        .expect("post error to the passthrough bus");

    let envelope = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("the bus watch should surface the error within 2s")
        .expect("event channel open");
    assert!(
        matches!(envelope.params, Event::Error { .. }),
        "passthrough bus watch surfaces pipeline errors while no bitrate thread runs"
    );
    session.teardown();
}

struct StubTransport;
impl Transport for StubTransport {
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

/// An engine whose next `start` installs a fake PASSTHROUGH session (no encoder,
/// no switch), so the passthrough guards can be exercised without hardware.
fn passthrough_engine() -> Engine {
    let _ = gstreamer::init();
    let engine = Engine::new(Config::default(), HardwareKind::Rk3588);
    engine.set_test_session_factory(Arc::new(|| {
        Ok(Session::fake_passthrough(Arc::new(StubTransport)))
    }));
    engine
}

/// `passthrough_engine` + a completed `start`, so `inner.session` holds the live
/// passthrough session the guard tests act on.
async fn started_passthrough_engine() -> Engine {
    let engine = passthrough_engine();
    engine
        .start(race_start_params())
        .await
        .expect("passthrough fake session starts");
    engine
}

fn probes(model: Option<&str>, dmi: Option<&str>) -> HardwareProbes {
    probes_full(None, model, dmi)
}

fn probes_full(compatible: Option<&str>, model: Option<&str>, dmi: Option<&str>) -> HardwareProbes {
    let compatible = compatible.map(str::to_string);
    let model = model.map(str::to_string);
    let dmi = dmi.map(str::to_string);
    HardwareProbes {
        device_tree_compatible: Box::new(move || compatible.clone()),
        device_tree_model: Box::new(move || model.clone()),
        dmi_product_name: Box::new(move || dmi.clone()),
    }
}

fn cfg_with_hardware(token: &str) -> Config {
    let mut cfg = Config::default();
    cfg.platform.hardware = Some(token.to_string());
    cfg
}

#[test]
fn config_hardware_key_wins_without_probing_hardware() {
    let panicking = HardwareProbes {
        device_tree_compatible: Box::new(|| panic!("config key must win without probing hardware")),
        device_tree_model: Box::new(|| panic!("config key must win without probing hardware")),
        dmi_product_name: Box::new(|| panic!("config key must win without probing hardware")),
    };
    assert_eq!(
        resolve_hardware_kind(&cfg_with_hardware("rk3588"), &panicking),
        HardwareKind::Rk3588
    );
}

#[test]
fn config_rk3588_builds_engine_with_rk_encoder_profile() {
    let platform = resolve_hardware_kind(&cfg_with_hardware("rk3588"), &probes(None, None));
    let engine = Engine::new(Config::default(), platform);
    assert_eq!(engine.platform, HardwareKind::Rk3588);
    let profile = cerastream_hal::profile(engine.platform);
    assert!(profile.capabilities().hardware_accelerated);
    assert_eq!(profile.h265_encoder().element, "mpph265enc");
}

#[test]
fn autodetect_rockchip_device_tree_resolves_rk3588() {
    let resolved = resolve_hardware_kind(
        &Config::default(),
        &probes(Some("Rockchip RK3588 EVB"), None),
    );
    assert_eq!(resolved, HardwareKind::Rk3588);
}

#[test]
fn autodetect_rk3588_from_compatible_when_model_omits_soc() {
    let resolved = resolve_hardware_kind(
        &Config::default(),
        &probes_full(
            Some("radxa,rock-5b-plus\0rockchip,rk3588\0"),
            Some("Radxa ROCK 5B+"),
            None,
        ),
    );
    assert_eq!(resolved, HardwareKind::Rk3588);
}

#[test]
fn autodetect_orangepi5plus_from_compatible_when_model_omits_soc() {
    let resolved = resolve_hardware_kind(
        &Config::default(),
        &probes_full(
            Some("xunlong,orangepi-5-plus\0rockchip,rk3588"),
            Some("Xunlong Orange Pi 5 Plus"),
            None,
        ),
    );
    assert_eq!(resolved, HardwareKind::Rk3588);
}

#[test]
fn autodetect_rk3588s_from_compatible_resolves_rk3588() {
    for compatible in ["rockchip,rk3588s", "xunlong,orangepi-5\0rockchip,rk3588s"] {
        let resolved = resolve_hardware_kind(
            &Config::default(),
            &probes_full(Some(compatible), Some("Xunlong Orange Pi 5"), None),
        );
        assert_eq!(resolved, HardwareKind::Rk3588, "{compatible:?}");
    }
}

#[test]
fn autodetect_rk3576_resolves_generic() {
    let resolved = resolve_hardware_kind(
        &Config::default(),
        &probes_full(
            Some("radxa,rock-4d\0rockchip,rk3576"),
            Some("Radxa ROCK 4D"),
            None,
        ),
    );
    assert_eq!(resolved, HardwareKind::Generic);
}

#[test]
fn autodetect_rk3568_resolves_generic() {
    let resolved = resolve_hardware_kind(
        &Config::default(),
        &probes_full(Some("rockchip,rk3568"), None, None),
    );
    assert_eq!(resolved, HardwareKind::Generic);
}

#[test]
fn autodetect_jetson_device_tree_resolves_jetson() {
    let p = probes(Some("NVIDIA Jetson Orin Nano Developer Kit"), None);
    assert_eq!(detect_hardware_kind(&p), HardwareKind::Jetson);
}

#[test]
fn autodetect_n100_dmi_resolves_n100() {
    let p = probes(Some("Default string"), Some("Intel N100 Mini PC"));
    assert_eq!(detect_hardware_kind(&p), HardwareKind::N100);
}

#[test]
fn autodetect_unknown_host_resolves_generic() {
    let p = probes(Some("Acme Board v2"), Some("Acme Desktop"));
    assert_eq!(
        resolve_hardware_kind(&Config::default(), &p),
        HardwareKind::Generic
    );
}

#[test]
fn autodetect_unreadable_probes_resolve_generic() {
    assert_eq!(
        detect_hardware_kind(&probes(None, None)),
        HardwareKind::Generic
    );
}

#[test]
fn config_generic_key_overrides_device_tree_markers() {
    let p = probes(Some("Rockchip RK3588 EVB"), None);
    assert_eq!(
        resolve_hardware_kind(&cfg_with_hardware("generic"), &p),
        HardwareKind::Generic
    );
}

#[test]
fn config_hardware_tokens_lockstep_with_hal_parser() {
    for token in cerastream_core::config::PLATFORM_HARDWARE_TOKENS {
        assert!(
            HardwareKind::from_identity(token).is_ok(),
            "hal must accept config token {token:?}"
        );
    }
}

#[test]
fn hardware_override_warning_names_both_override_and_detected() {
    let detects_rk3588 = probes_full(Some("rockchip,rk3588"), None, None);
    let warning = hardware_override_warning(&cfg_with_hardware("generic"), &detects_rk3588)
        .expect("an active override must produce a warning");
    assert!(
            warning.contains("generic") && warning.contains("rk3588"),
            "the warning names BOTH the override ('generic') and the detected ('rk3588') value: {warning}"
        );
}

#[test]
fn hardware_override_warning_absent_without_override() {
    let detects_rk3588 = probes_full(Some("rockchip,rk3588"), None, None);
    assert!(
        hardware_override_warning(&Config::default(), &detects_rk3588).is_none(),
        "no override configured ⇒ detection is authoritative ⇒ no warning"
    );
}

mod reconnect {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use cerastream_core::liveness::{FrameLiveness, DEFAULT_STALL_MS};
    use cerastream_transport::reconnect::{
        ReconnectEpisode, ReconnectOutcome, ReconnectStep, RECONNECT_DEFAULT_MAX_ATTEMPTS,
    };
    use cerastream_transport::{
        ReconnectCancel, Transport, TransportConfig, TransportError, TransportStats,
    };

    use crate::engine::ReconnectArm;

    /// Pump one episode exactly the way `reconnect_step` does: poll, run AT MOST
    /// one attempt, and jump the clock to the next deadline instead of sleeping.
    /// Returns the outcome, the virtual time it landed at, and how many polls
    /// yielded without attempting — the turns on which the driving loop is free to
    /// do other work.
    fn pump_episode(
        transport: &Arc<dyn Transport>,
        cfg: &TransportConfig,
        episode: &mut ReconnectEpisode,
        start_ms: u64,
    ) -> (ReconnectOutcome, u64, u32) {
        episode.begin();
        let mut now = start_ms;
        let mut yields = 0;
        let mut backoff_ms = 1_000;
        let cancel = ReconnectCancel::default();
        loop {
            match episode.poll(now) {
                ReconnectStep::Exhausted { attempts } => {
                    return (ReconnectOutcome::Exhausted { attempts }, now, yields)
                }
                ReconnectStep::Wait => {
                    yields += 1;
                    now += backoff_ms;
                    backoff_ms = (backoff_ms * 2).min(30_000);
                }
                ReconnectStep::Attempt => {
                    let arm = ReconnectArm {
                        transport,
                        cfg,
                        episode,
                    };
                    if let Some(outcome) = arm.attempt(&cancel) {
                        return (outcome, now, yields);
                    }
                }
            }
        }
    }

    struct SpyTransport {
        start_calls: AtomicUsize,
        stop_calls: AtomicUsize,
        fail_starts: usize,
        reason: i32,
    }

    impl SpyTransport {
        fn new(fail_starts: usize, reason: i32) -> Self {
            Self {
                start_calls: AtomicUsize::new(0),
                stop_calls: AtomicUsize::new(0),
                fail_starts,
                reason,
            }
        }
        fn starts(&self) -> usize {
            self.start_calls.load(Ordering::SeqCst)
        }
        fn stops(&self) -> usize {
            self.stop_calls.load(Ordering::SeqCst)
        }
    }

    impl Transport for SpyTransport {
        fn start(&self, _cfg: &TransportConfig) -> Result<(), TransportError> {
            let n = self.start_calls.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_starts {
                Err(TransportError::Connect(self.reason))
            } else {
                Ok(())
            }
        }

        fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
            Ok(payload.len())
        }

        fn stats(&self) -> Result<TransportStats, TransportError> {
            Ok(TransportStats::default())
        }

        fn stop(&self) {
            self.stop_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn transient_failure_reconnects_and_resumes() {
        // Given a transport that fails one connect then recovers, while frame
        // liveness has already stalled past the watchdog threshold.
        let spy = Arc::new(SpyTransport::new(1, -1));
        let transport: Arc<dyn Transport> = Arc::clone(&spy) as Arc<dyn Transport>;
        let cfg = TransportConfig::loopback(9000);
        let mut episode = ReconnectEpisode::default();
        let liveness = FrameLiveness::new(DEFAULT_STALL_MS, 0);
        let now_ms = DEFAULT_STALL_MS + 10_000;
        assert!(!liveness.advancing_at(now_ms), "precondition: stalled");

        // When the egress worker pumps an in-process reconnect episode.
        let (outcome, ended_ms, yields) = pump_episode(&transport, &cfg, &mut episode, now_ms);

        // Then the same transport is stopped+started until it reconnects.
        assert_eq!(outcome, ReconnectOutcome::Reconnected { attempts: 2 });
        assert_eq!(spy.starts(), 2, "start retried once then succeeded");
        assert_eq!(spy.stops(), 2, "stop called once per attempt before start");
        // Attempts land on the 1 s then 2 s backoff, and the loop got control
        // back before each one rather than sleeping through the window.
        assert_eq!(ended_ms, now_ms + 1_000 + 2_000);
        assert_eq!(yields, 2, "one yield per backoff");
        // ADR-0009 §7/§9.5: a connected socket does NOT re-arm frame liveness. The
        // first genuinely successful `transport.send` does — a strictly stronger
        // reading of ADR-0005's "re-arm on Reconnected", and the reason a socket
        // that connects and then immediately fails again cannot buy the stream
        // another watchdog window.
        assert!(
            !liveness.advancing_at(ended_ms),
            "the reconnect alone leaves liveness where it was"
        );
        assert_eq!(liveness.count(), 0, "no frame is invented by a connect");
        liveness.record(ended_ms);
        assert!(
            liveness.advancing_at(ended_ms),
            "a real delivered chunk is what re-arms it"
        );
    }

    #[test]
    fn persistent_failure_escalates_after_bounded_window() {
        // Given a transport whose connect never recovers.
        let spy = Arc::new(SpyTransport::new(usize::MAX, -1));
        let transport: Arc<dyn Transport> = Arc::clone(&spy) as Arc<dyn Transport>;
        let cfg = TransportConfig::loopback(9000);
        let mut episode = ReconnectEpisode::default();
        let liveness = FrameLiveness::new(DEFAULT_STALL_MS, 0);
        let now_ms = DEFAULT_STALL_MS + 10_000;

        // When the egress worker pumps the reconnect episode to completion.
        let (outcome, _ended_ms, yields) = pump_episode(&transport, &cfg, &mut episode, now_ms);

        // Then it stops after exactly the bounded window (never an infinite
        // loop) and leaves liveness stalled for the watchdog/systemd backstop.
        let attempts = RECONNECT_DEFAULT_MAX_ATTEMPTS;
        assert_eq!(outcome, ReconnectOutcome::Exhausted { attempts });
        assert_eq!(
            spy.starts() as i32,
            attempts,
            "bounded attempts, not infinite"
        );
        // Every attempt was preceded by a yield, so a window that outlives
        // WatchdogSec never parks the supervision thread.
        assert_eq!(yields as i32, attempts, "one yield per attempt");
        assert!(!liveness.advancing_at(now_ms), "liveness stays stalled");
        assert_eq!(
            liveness.count(),
            0,
            "no frame recorded on a failed reconnect"
        );
    }
}

fn spool_temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cerastream-engine-spool-{tag}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn spool_flag_off_yields_no_spool_so_egress_is_unchanged() {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let spool = engine.build_spool().expect("build_spool ok");
    assert!(
        spool.is_none(),
        "default config has spool OFF — the appsink→transport path stays byte-identical"
    );
}

#[test]
fn spool_flag_on_builds_disk_ring_online_and_empty() {
    let dir = spool_temp_dir("on");
    let mut cfg = Config::default();
    cfg.spool.enabled = true;
    cfg.spool.dir = dir.to_string_lossy().into_owned();
    let engine = Engine::new(cfg, HardwareKind::Generic);

    let spool = engine
        .build_spool()
        .expect("build_spool ok")
        .expect("spool present when enabled");
    assert!(!spool.is_engaged(), "ring starts online (bypassed)");
    assert!(spool.is_empty(), "ring is empty while online");
    assert!(
        dir.is_dir(),
        "segment dir created under the configured /data path"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

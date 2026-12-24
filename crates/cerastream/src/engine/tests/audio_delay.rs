//! Global delay is a running-time shift at the mux, not an identity property.

use std::sync::Arc;
use std::time::Duration;

use cerastream_core::config::{AudioBackend, Config};
use cerastream_hal::HardwareKind;
use cerastream_ipc::constants::AUDIO_DELAY_MAX_MS;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::messages::{
    ChangeConfigParams, ConfigChangePhase, ReloadAudioConfig, ReloadConfigParams, ReloadLive,
    StartParams, StreamState,
};
use gst::prelude::*;
use gstreamer as gst;

use super::{set_audio_delay_signed, Engine, Session, AUDIO_DELAY_ELEMENT};

#[path = "audio_delay/harness.rs"]
mod harness;
use harness::*;

#[test]
fn audio_delay_zero_preserves_running_time() {
    let h = Harness::tail();
    h.play();
    h.wait_delay(0, Duration::from_secs(5));
}

#[test]
fn audio_delay_signed_start_moves_audio_later() {
    let h = Harness::tail();
    set_audio_delay_signed(&h.pipeline, 300).unwrap();
    h.play();
    h.wait_delay(300, Duration::from_secs(5));
}

#[test]
fn audio_delay_signed_start_moves_audio_earlier() {
    let h = Harness::tail();
    set_audio_delay_signed(&h.pipeline, -120).unwrap();
    h.play();
    h.wait_delay(-120, Duration::from_secs(5));
}

#[tokio::test]
async fn audio_delay_live_reload_moves_and_resets_without_replacing_pipeline() {
    let h = Harness::tail();
    let engine = engine_for_pipeline(&h.pipeline, params("test", 0));
    h.play();
    h.wait_delay(0, Duration::from_secs(5));
    for delay in [800, 0] {
        h.drain();
        let applied = engine.reload_config_impl(reload(delay)).await.unwrap();
        assert_eq!(applied.applied.audio.unwrap().delay_ms, Some(delay));
        h.wait_segment_delay(i32::try_from(delay).unwrap());
        assert_eq!(
            engine.inner.lock().session.as_ref().unwrap().pipeline,
            h.pipeline
        );
        h.assert_no_error();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_signed_delay_echo_does_not_reach_the_graph_apply_or_rollback() {
    use super::config_change::TestChangeIo;

    let h = Harness::tail();
    let engine = engine_for_pipeline(&h.pipeline, params("test", 0));
    engine.force_known_good(params("test", 0));
    h.play();
    h.wait_delay(0, Duration::from_secs(5));
    let pad = h
        .pipeline
        .by_name(AUDIO_DELAY_ELEMENT)
        .unwrap()
        .static_pad("src")
        .unwrap();
    // CeraUI sends signed only. If both fields are present, only unsigned actuates.
    for (unsigned, expected) in [(None, 0), (Some(300), 300)] {
        h.drain();
        let request = ReloadConfigParams {
            audio: Some(ReloadAudioConfig {
                delay_ms: unsigned,
                delay_ms_signed: Some(-120),
                ..Default::default()
            }),
            ..Default::default()
        };
        let reply = engine
            .reload_config(request)
            .await
            .unwrap()
            .applied
            .audio
            .unwrap();
        assert_eq!(pad.offset(), i64::from(expected) * 1_000_000);
        assert_eq!(
            (reply.delay_ms, reply.delay_ms_signed),
            (unsigned, Some(-120))
        );
        let inner = engine.inner.lock();
        assert_eq!(
            *inner.session.as_ref().unwrap().audio_delay_ms.lock(),
            expected,
        );
        for saved in [
            inner.current_params.as_ref(),
            inner.intent.intended.as_ref(),
        ] {
            assert_eq!(
                saved.unwrap().audio.as_ref().unwrap().delay_ms,
                Some(expected)
            );
        }
    }
    h.wait_segment_delay(300);
    h.assert_no_error();

    let delays = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = Arc::clone(&delays);
    *engine.test_change_io.lock() = Some(Arc::new(TestChangeIo::starting(Box::new(
        move |_, params| {
            let mut seen = seen.lock();
            seen.push(params.audio.as_ref().and_then(|audio| audio.delay_ms));
            if seen.len() == 1 {
                Err("candidate intentionally refused".into())
            } else {
                Ok(())
            }
        },
    ))));
    let result = engine
        .change_config(ChangeConfigParams {
            resolution: Some("1280x720".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.phase, ConfigChangePhase::Reverted);
    assert_eq!(*delays.lock(), [Some(300), Some(300)]);
}

/// A `live_only` reload of CeraUI's real settings payload: the signed delay reaches
/// the live graph and the saved stream state, and `applied` names only what was
/// applied. `srt` and `bitrate.balancer` are not live-reloadable and are left out.
#[tokio::test]
async fn a_live_only_reload_applies_the_signed_delay_and_reports_only_what_it_applied() {
    let h = Harness::tail();
    let engine = engine_for_pipeline(&h.pipeline, params("test", 0));
    let legacy = super::start_attempt::LegacyStream::new().unwrap();
    let id = legacy.id.clone();
    engine.inner.lock().legacy_stream = Some(legacy);
    let initial = engine.cfg.lock().audio.backend;
    let other = match initial {
        AudioBackend::Alsa => AudioBackend::Pipewire,
        AudioBackend::Pipewire => AudioBackend::Alsa,
    };
    h.play();
    h.wait_delay(0, Duration::from_secs(5));
    h.drain();
    let request: ReloadConfigParams = serde_json::from_value(serde_json::json!({
        "live_only": true,
        "stream_id": id,
        "failover_rate_policy": "adapt",
        "bitrate": {"min_bitrate": 500, "max_bitrate": 1000, "balancer": "adaptive"},
        "srt": {"latency_ms": 2000},
        "audio": {"backend": other, "delay_ms_signed": -120}
    }))
    .unwrap();
    let result = engine.reload_config_impl(request).await.unwrap();
    assert_eq!(result.live, Some(ReloadLive::Applied), "{result:?}");
    {
        let inner = engine.inner.lock();
        let session = inner.session.as_ref().unwrap();
        assert_eq!(
            *session.audio_delay_ms.lock(),
            -120,
            "the live stream's delay"
        );
        for saved in [
            inner.current_params.as_ref(),
            inner.intent.intended.as_ref(),
        ] {
            assert_eq!(saved.unwrap().audio.as_ref().unwrap().delay_ms, Some(-120));
        }
    }
    h.wait_segment_delay(-120);
    assert_eq!(
        engine.inner.lock().session.as_ref().unwrap().pipeline,
        h.pipeline
    );
    assert_eq!(engine.cfg.lock().audio.backend, other);
    assert_eq!(
        serde_json::to_value(&result.applied).unwrap(),
        serde_json::json!({
            "failover_rate_policy": "adapt",
            "bitrate": {"min_bitrate": 500, "max_bitrate": 1000},
            "audio": {"backend": other, "delay_ms_signed": -120}
        })
    );
    h.assert_no_error();
}

#[test]
fn audio_delay_muxed_packets_and_decoded_ticks_follow_signed_start() {
    let zero = capture(0, None);
    let later = capture(300, None);
    let earlier = capture(-120, None);
    for (capture, expected, packet_expected) in [(&later, 300.0, 300.0), (&earlier, -120.0, 0.0)] {
        let packet_shift = capture.first_audio_minus_video_ms - zero.first_audio_minus_video_ms;
        let tick_shift = capture.interior_tick_ms - zero.interior_tick_ms;
        eprintln!(
            "audio_delay capture requested={expected}ms packet_shift={packet_shift:.3}ms \
             decoded_tick_shift={tick_shift:.3}ms video_packets={}",
            capture.video_packets
        );
        // The mux clips negative running time at start; interior ticks still advance.
        assert!(
            (packet_shift - packet_expected).abs() <= 40.0,
            "{packet_shift}ms"
        );
        assert!((tick_shift - expected).abs() <= 40.0, "{tick_shift}ms");
        assert_eq!(capture.video_packets, zero.video_packets);
        assert_eq!(capture.video_packets, 120);
    }
    for (initial, updated, expected) in [(0, 800, 800.0), (300, 0, 0.0)] {
        let changed = capture(initial, Some(updated));
        let shift = changed.interior_tick_ms - zero.interior_tick_ms;
        eprintln!(
            "audio_delay live unsigned {initial}->{updated}ms decoded_tick_shift={shift:.3}ms"
        );
        assert!((shift - expected).abs() <= 40.0, "{shift}ms");
        assert_eq!(changed.video_packets, zero.video_packets);
    }
}

#[test]
fn audio_delay_at_its_limit_keeps_the_microphone_whole() {
    let limit = i32::try_from(AUDIO_DELAY_MAX_MS).unwrap();
    let missing = missing_microphone_sound(limit, Duration::from_secs(8));
    // A busy test machine alone can cost some tenths of a second.
    assert!(missing < Duration::from_millis(1500), "{missing:?} missing");
}

#[test]
fn audio_delay_embedded_start_and_live_use_the_same_running_time_shift() {
    let h = Harness::embedded(300);
    h.play();
    h.wait_delay(300, Duration::from_secs(5));
    h.drain();
    set_audio_delay_signed(&h.pipeline, 800).unwrap();
    h.wait_segment_delay(800);
    h.assert_no_error();
}

#[tokio::test]
async fn audio_delay_reload_before_network_pad_is_used_when_audio_arrives() {
    gst::init().unwrap();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let start = params("srt", -120);
    let session = engine.build_session(&start).unwrap();
    let pipeline = session.pipeline.clone();
    let _stop = PipelineStop(pipeline.clone());
    let demux = pipeline
        .iterate_elements()
        .into_iter()
        .map(Result::unwrap)
        .find(|e| e.factory().is_some_and(|f| f.name() == "decodebin"))
        .expect("production network demux");
    for element in pipeline.iterate_elements().into_iter().map(Result::unwrap) {
        if element.factory().is_some_and(|f| f.name() == "srtsrc") {
            element.set_locked_state(true);
        }
    }
    {
        let mut inner = engine.inner.lock();
        inner.session = Some(session);
        inner.current_params = Some(start.clone());
        inner.intent.on_operator_start(start);
        inner.state = StreamState::Streaming;
    }
    assert!(pipeline.by_name(AUDIO_DELAY_ELEMENT).is_none());
    let applied = engine.reload_config_impl(reload(300)).await.unwrap();
    assert_eq!(applied.applied.audio.unwrap().delay_ms, Some(300));
    let source = live_source();
    pipeline.add(&source).unwrap();
    demux.emit_by_name::<()>("pad-added", &[&source.static_pad("src").unwrap()]);
    let mux_pad = audio_mux_pad(&pipeline);
    let observer = Observer::new(&pipeline, &mux_pad);
    pipeline.set_state(gst::State::Playing).unwrap();
    observer.wait_delay(300, Duration::from_secs(5));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audio_delay_change_config_rebuild_keeps_the_live_reload() {
    gst::init().unwrap();
    let receiver = SrtReceiver::new();
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let mut start = params("test", 300);
    start.srt.port = receiver.port;
    engine.start(start).await.unwrap();
    let original = engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .pipeline
        .clone();
    let _original_stop = PipelineStop(original.clone());
    let before = Observer::new(&original, &audio_mux_pad(&original));
    let initial_delay = before.next_delay(Duration::from_secs(5));
    engine.reload_config_impl(reload(800)).await.unwrap();
    // The baseline must reach the rebuild even while the old setter moves nothing.
    let result = engine
        .change_config(ChangeConfigParams {
            resolution: Some("1280x720".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.phase, ConfigChangePhase::Applied);
    let rebuilt = engine
        .inner
        .lock()
        .session
        .as_ref()
        .unwrap()
        .pipeline
        .clone();
    let _rebuilt_stop = PipelineStop(rebuilt.clone());
    assert_ne!(original, rebuilt);
    let observer = Observer::new(&rebuilt, &audio_mux_pad(&rebuilt));
    // Stop the actual engine even if the timing assertion below fails.
    let measured = observer.next_delay(Duration::from_secs(5));
    eprintln!("audio_delay rebuild initial={initial_delay}ns rebuilt={measured}ns");
    engine.stop(None).await.unwrap();
    assert_delay(measured, 800);
    assert_delay(initial_delay, 300);
    let inner = engine.inner.lock();
    assert!(inner.session.is_none());
}

fn reload(delay: u32) -> ReloadConfigParams {
    ReloadConfigParams {
        audio: Some(ReloadAudioConfig {
            delay_ms: Some(delay),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn params(pipeline: &str, delay: i32) -> StartParams {
    serde_json::from_value(serde_json::json!({
        "pipeline": pipeline,
        "srt": {"host":"127.0.0.1", "port":9000, "latency_ms":200},
        "bitrate": {"min_bitrate":500, "max_bitrate":1000, "balancer":"fixed"},
        "video_passthrough": "off",
        "audio": {"codec":"opus", "delay_ms":delay}
    }))
    .unwrap()
}

fn engine_for_pipeline(pipeline: &gst::Pipeline, start: StartParams) -> Engine {
    let engine = Engine::new(Config::default(), HardwareKind::Generic);
    let mut session = Session::fake(Arc::new(NoopTransport));
    session.pipeline = pipeline.clone();
    let mut inner = engine.inner.lock();
    inner.session = Some(session);
    inner.current_params = Some(start.clone());
    inner.intent.on_operator_start(start);
    inner.state = StreamState::Streaming;
    drop(inner);
    engine
}

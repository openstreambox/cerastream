use std::sync::Arc;
use std::time::Duration;

use cerastream_core::config::{AudioBackend, Config};
use cerastream_core::sources::{DeviceRegistry, DiscoveredDevice, EventSink};
use cerastream_hal::HardwareKind;
use cerastream_ipc::messages::{
    AudioBackendWire, AudioConfig, BalancerAlgorithm, BitrateConfig, ReloadApplies,
    ReloadAudioConfig, ReloadConfigParams, SrtConfig, StartParams,
};

use super::audio_backend::{
    effective_audio_backend, AudioMonitorController, AudioMonitorFactory, AudioMonitorHandle,
};
use super::session::resolve_session_encode_with_audio_backend;
use super::*;

struct NoopTransport;

impl cerastream_transport::Transport for NoopTransport {
    fn start(
        &self,
        _config: &cerastream_transport::TransportConfig,
    ) -> Result<(), cerastream_transport::TransportError> {
        Ok(())
    }

    fn send(&self, payload: &[u8]) -> Result<usize, cerastream_transport::TransportError> {
        Ok(payload.len())
    }

    fn stats(
        &self,
    ) -> Result<cerastream_transport::TransportStats, cerastream_transport::TransportError> {
        Ok(cerastream_transport::TransportStats::default())
    }

    fn stop(&self) {}
}

#[derive(Default)]
struct NullSink;

impl EventSink for NullSink {
    fn emit(&self, _event: cerastream_core::sources::DeviceEvent) {}
}

#[derive(Default)]
struct FakeMonitorFactory {
    starts: parking_lot::Mutex<Vec<AudioBackend>>,
    stops: Arc<std::sync::atomic::AtomicUsize>,
    held: Arc<std::sync::atomic::AtomicBool>,
}

struct FakeMonitorHandle {
    stops: Arc<std::sync::atomic::AtomicUsize>,
    held: Arc<std::sync::atomic::AtomicBool>,
    registry: Arc<std::sync::Mutex<DeviceRegistry>>,
}

impl AudioMonitorHandle for FakeMonitorHandle {
    fn wait_initial_enumeration(&self, _bound: Duration) -> bool {
        let mut registry = self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let settled = std::time::Instant::now() + registry.debounce_window();
        registry.flush(settled);
        !self.held.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn retarget(&self, _backend: AudioBackend) -> bool {
        self.held.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn stop(&mut self) {
        self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl AudioMonitorFactory for FakeMonitorFactory {
    fn start(
        &self,
        registry: Arc<std::sync::Mutex<DeviceRegistry>>,
        backend: AudioBackend,
    ) -> Result<Box<dyn AudioMonitorHandle>, String> {
        self.starts.lock().push(backend);
        let mut guard = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = std::time::Instant::now();
        let display_name = format!("{} monitor device", backend.as_str());
        let id = format!("{}-device", backend.as_str());
        guard.observe_added(DiscoveredDevice::audio(&display_name, &id), now);
        guard.flush(now);
        drop(guard);
        Ok(Box::new(FakeMonitorHandle {
            stops: Arc::clone(&self.stops),
            held: Arc::clone(&self.held),
            registry: Arc::clone(&registry),
        }))
    }
}

fn registry() -> Arc<std::sync::Mutex<DeviceRegistry>> {
    Arc::new(std::sync::Mutex::new(DeviceRegistry::with_debounce(
        Duration::ZERO,
        Arc::new(NullSink),
    )))
}

fn start_params(backend: Option<AudioBackendWire>) -> StartParams {
    StartParams {
        pipeline: "test".to_string(),
        srt: SrtConfig {
            host: "relay".to_string(),
            port: 8890,
            streamid: None,
            latency_ms: 1500,
            latency_max_ms: None,
            reduced_packet_size: None,
            fec: None,
            receiver_supports_fec: false,
        },
        bitrate: BitrateConfig {
            min_bitrate: 500,
            max_bitrate: 6000,
            balancer: BalancerAlgorithm::Fixed,
        },
        input_id: None,
        codec: None,
        resolution: None,
        framerate: None,
        audio: Some(AudioConfig {
            backend,
            ..AudioConfig::default()
        }),
        video_passthrough: None,
        input_mode: None,
        composition: None,
        failover_rate_policy: None,
    }
}

#[test]
fn per_start_override_restarts_monitor_reseeds_registry_and_matches_graph() {
    let registry = registry();
    let factory = Arc::new(FakeMonitorFactory::default());
    let mut controller = AudioMonitorController::new(Arc::clone(&registry), factory.clone());
    controller
        .start_initial(AudioBackend::Pipewire)
        .expect("initial monitor starts");

    let params = start_params(Some(AudioBackendWire::Alsa));
    let backend = effective_audio_backend(AudioBackend::Pipewire, params.audio.as_ref());
    controller
        .apply(backend)
        .expect("override monitor reconfiguration applies");
    let resolved =
        resolve_session_encode_with_audio_backend(HardwareKind::Generic, &params, backend, None)
            .expect("effective graph resolves");

    assert_eq!(controller.active_backend(), Some(AudioBackend::Alsa));
    assert_eq!(resolved.audio_backend, AudioBackend::Alsa);
    assert_eq!(factory.stops.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .list()
            .iter()
            .map(|device| device.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alsa-device"],
        "the old backend's registry rows are cleared before reseeding"
    );
}

/// Stopping a held start leaves its worker behind, so a change must not do that.
#[test]
fn repeated_backend_changes_keep_the_one_monitor_whose_providers_are_held() {
    use std::sync::atomic::Ordering;

    let factory = Arc::new(FakeMonitorFactory::default());
    factory.held.store(true, Ordering::SeqCst);
    let mut controller = AudioMonitorController::new(registry(), factory.clone());
    assert_eq!(controller.start_initial(AudioBackend::Pipewire), Ok(false));
    for _ in 0..20 {
        for backend in [AudioBackend::Alsa, AudioBackend::Pipewire] {
            assert_eq!(controller.apply(backend), Ok(false));
            assert_eq!(controller.active_backend(), Some(backend));
            assert_eq!(controller.observed_generation(), None);
        }
    }
    assert_eq!(*factory.starts.lock(), [AudioBackend::Pipewire]);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 0);

    factory.held.store(false, Ordering::SeqCst);
    assert_eq!(controller.apply(AudioBackend::Alsa), Ok(true));
    assert_eq!(factory.starts.lock().len(), 2);
    assert_eq!(factory.stops.load(Ordering::SeqCst), 1);
}

#[test]
fn absent_wire_backend_uses_persisted_toml_backend() {
    let params = start_params(None);
    let backend = effective_audio_backend(AudioBackend::Alsa, params.audio.as_ref());
    let resolved =
        resolve_session_encode_with_audio_backend(HardwareKind::Generic, &params, backend, None)
            .expect("persisted backend graph resolves");

    assert_eq!(backend, AudioBackend::Alsa);
    assert_eq!(resolved.audio_backend, AudioBackend::Alsa);
}

#[tokio::test]
async fn idle_reload_persists_backend_restarts_monitor_and_reports_next_session() {
    let mut cfg = Config::default();
    cfg.audio.backend = AudioBackend::Pipewire;
    let engine = Engine::new(cfg, HardwareKind::Generic);
    let factory = Arc::new(FakeMonitorFactory::default());
    engine
        .install_test_audio_monitor(factory.clone())
        .expect("initial fake monitor starts");

    let result = engine
        .reload_config_impl(ReloadConfigParams {
            audio: Some(ReloadAudioConfig {
                backend: Some(AudioBackendWire::Alsa),
                ..ReloadAudioConfig::default()
            }),
            ..ReloadConfigParams::default()
        })
        .await
        .expect("idle backend reload applies");

    assert_eq!(result.applies, Some(ReloadApplies::NextSession));
    assert_eq!(engine.cfg.lock().audio.backend, AudioBackend::Alsa);
    assert_eq!(engine.monitor_backend(), Some(AudioBackend::Alsa));
    assert_eq!(factory.stops.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        factory.starts.lock().as_slice(),
        [AudioBackend::Pipewire, AudioBackend::Alsa]
    );
    assert_eq!(
        engine
            .device_registry_guard()
            .list()
            .iter()
            .map(|device| device.id.as_str())
            .collect::<Vec<_>>(),
        vec!["alsa-device"]
    );

    let next = start_params(None);
    let backend = effective_audio_backend(engine.cfg.lock().audio.backend, next.audio.as_ref());
    let resolved =
        resolve_session_encode_with_audio_backend(HardwareKind::Generic, &next, backend, None)
            .expect("the next graph reads the persisted reload");
    assert_eq!(resolved.audio_backend, engine.monitor_backend().unwrap());
}

#[tokio::test]
async fn live_reload_persists_for_next_session_without_touching_monitor_or_graph() {
    gstreamer::init().expect("GStreamer initializes for the fake session");
    let mut cfg = Config::default();
    cfg.audio.backend = AudioBackend::Pipewire;
    let engine = Engine::new(cfg, HardwareKind::Generic);
    let factory = Arc::new(FakeMonitorFactory::default());
    engine
        .install_test_audio_monitor(factory.clone())
        .expect("initial fake monitor starts");
    engine.inner.lock().session = Some(Session::fake(Arc::new(NoopTransport)));

    let result = engine
        .reload_config_impl(ReloadConfigParams {
            audio: Some(ReloadAudioConfig {
                backend: Some(AudioBackendWire::Alsa),
                ..ReloadAudioConfig::default()
            }),
            ..ReloadConfigParams::default()
        })
        .await
        .expect("live backend reload records the next-session setting");

    assert_eq!(result.applies, Some(ReloadApplies::NextSession));
    assert_eq!(engine.cfg.lock().audio.backend, AudioBackend::Alsa);
    assert_eq!(engine.monitor_backend(), Some(AudioBackend::Pipewire));
    assert_eq!(factory.stops.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// The program opens its cards through the backend its launch resolved. A reload that moves
/// the meter between that and the meter handoff does not change what the barrier records.
#[tokio::test]
async fn a_reload_during_a_start_never_changes_what_the_barrier_records() {
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    const BOUND: Duration = Duration::from_secs(5);
    gstreamer::init().expect("GStreamer initializes for the fake session");
    for (program, reloaded) in [
        (AudioBackend::Alsa, AudioBackendWire::Pipewire),
        (AudioBackend::Pipewire, AudioBackendWire::Alsa),
    ] {
        let mut cfg = Config::default();
        cfg.audio.backend = program;
        let engine = Arc::new(Engine::new(cfg, HardwareKind::Generic));
        engine.set_test_session_factory(Arc::new(|| Ok(Session::fake(Arc::new(NoopTransport)))));
        let (entered, at_handoff) = oneshot::channel();
        let (resume_handoff, resume) = oneshot::channel();
        *engine.start_meter_barrier.lock() = Some((entered, resume));
        let (entered, at_commit) = oneshot::channel();
        let (resume_commit, resume) = oneshot::channel();
        *engine.start_commit_barrier.lock() = Some((entered, resume));
        let mut params = start_params(None);
        params.pipeline = "rtmp".to_string();
        let start = tokio::spawn({
            let engine = Arc::clone(&engine);
            async move { engine.start_impl(params).await }
        });
        timeout(BOUND, at_handoff)
            .await
            .expect("bounded")
            .expect("the start fixed its backend");

        engine
            .reload_config_impl(ReloadConfigParams {
                audio: Some(ReloadAudioConfig {
                    backend: Some(reloaded),
                    ..ReloadAudioConfig::default()
                }),
                ..ReloadConfigParams::default()
            })
            .await
            .expect("a reload during a start applies");
        resume_handoff.send(()).expect("the start waits");
        timeout(BOUND, at_commit)
            .await
            .expect("bounded")
            .expect("the program plays");

        let barred = |backend| engine.audio_meter.lock().barred(backend);
        assert!(barred(AudioBackend::Alsa), "{program}: an ALSA capture");
        assert_eq!(
            barred(AudioBackend::Pipewire),
            program == AudioBackend::Alsa,
            "{program}: a PipeWire capture"
        );

        resume_commit.send(()).expect("the start waits");
        start.await.expect("joined").expect("the start commits");
        engine.stop_impl(None).await.expect("stopped");
        assert!(!barred(AudioBackend::Alsa), "{program}: gone");
    }
}

#[test]
fn capabilities_list_factory_supported_backends_and_effective_active_backend() {
    let mut cfg = Config::default();
    cfg.audio.backend = AudioBackend::Alsa;
    let engine = Engine::new(cfg, HardwareKind::Generic);

    let audio = engine
        .capabilities_impl()
        .expect("capabilities resolve")
        .audio_backends
        .expect("new producer advertises audio backends");

    assert_eq!(audio.active, AudioBackendWire::Alsa);
    assert!(audio.supported.contains(&AudioBackendWire::Alsa));
    assert_eq!(
        audio.supported.contains(&AudioBackendWire::Pipewire),
        cerastream_core::graph::audio_backend_available(AudioBackend::Pipewire)
    );
}

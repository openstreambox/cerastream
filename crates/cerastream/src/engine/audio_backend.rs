//! Effective audio-backend selection and restartable device-monitor ownership.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use cerastream_core::config::AudioBackend;
use cerastream_core::sources::{
    DeviceMonitor, DeviceRegistry, MonitorConfig, INITIAL_ENUMERATION_BOUND,
};
use cerastream_ipc::error::EngineError;
use cerastream_ipc::messages::{AudioBackendWire, AudioConfig};

pub(crate) trait AudioMonitorHandle: Send {
    fn wait_initial_enumeration(&self, bound: Duration) -> bool;
    fn initial_enumeration_settled(&self) -> bool {
        false
    }
    /// List for another backend, if the devices' providers have yet to start.
    fn retarget(&self, _backend: AudioBackend) -> bool {
        false
    }
    fn started_late(&self) -> bool {
        false
    }
    fn stop(&mut self);
}

impl AudioMonitorHandle for DeviceMonitor {
    fn wait_initial_enumeration(&self, bound: Duration) -> bool {
        Self::wait_initial_enumeration(self, bound)
    }

    fn initial_enumeration_settled(&self) -> bool {
        Self::initial_enumeration_settled(self)
    }

    fn retarget(&self, backend: AudioBackend) -> bool {
        Self::retarget(self, backend)
    }

    fn started_late(&self) -> bool {
        Self::started_late(self)
    }

    fn stop(&mut self) {
        Self::stop(self);
    }
}

pub(crate) trait AudioMonitorFactory: Send + Sync {
    fn start(
        &self,
        registry: Arc<std::sync::Mutex<DeviceRegistry>>,
        backend: AudioBackend,
    ) -> Result<Box<dyn AudioMonitorHandle>, String>;
}

struct GstAudioMonitorFactory;

impl AudioMonitorFactory for GstAudioMonitorFactory {
    fn start(
        &self,
        registry: Arc<std::sync::Mutex<DeviceRegistry>>,
        backend: AudioBackend,
    ) -> Result<Box<dyn AudioMonitorHandle>, String> {
        DeviceMonitor::start(
            registry,
            MonitorConfig {
                audio_backend: backend,
                video: false,
                ..MonitorConfig::default()
            },
        )
        .map(|monitor| Box::new(monitor) as Box<dyn AudioMonitorHandle>)
    }
}

struct RunningMonitor {
    backend: AudioBackend,
    handle: Box<dyn AudioMonitorHandle>,
    enumerated: bool,
}

pub(crate) struct AudioMonitorController {
    registry: Arc<std::sync::Mutex<DeviceRegistry>>,
    factory: Arc<dyn AudioMonitorFactory>,
    running: Option<RunningMonitor>,
    initialized: bool,
    generation: u64,
}

impl AudioMonitorController {
    pub(crate) fn production(registry: Arc<std::sync::Mutex<DeviceRegistry>>) -> Self {
        Self::new(registry, Arc::new(GstAudioMonitorFactory))
    }

    pub(crate) fn new(
        registry: Arc<std::sync::Mutex<DeviceRegistry>>,
        factory: Arc<dyn AudioMonitorFactory>,
    ) -> Self {
        Self {
            registry,
            factory,
            running: None,
            initialized: false,
            generation: 0,
        }
    }

    pub(crate) fn start_initial(&mut self, backend: AudioBackend) -> Result<bool, String> {
        self.initialized = true;
        self.restart(backend)
    }

    pub(crate) fn apply(&mut self, backend: AudioBackend) -> Result<bool, String> {
        if !self.initialized || self.active_backend() == Some(backend) {
            return Ok(true);
        }
        self.restart(backend)
    }

    fn restart(&mut self, backend: AudioBackend) -> Result<bool, String> {
        self.generation = self.generation.wrapping_add(1);
        if let Some(running) = &mut self.running {
            if running.handle.retarget(backend) {
                running.backend = backend;
                return Ok(false);
            }
        }
        let previous_backend = self.active_backend();
        if let Some(mut running) = self.running.take() {
            running.handle.stop();
        }
        DeviceRegistry::clear_shared_audio(&self.registry);
        let handle = match self.factory.start(Arc::clone(&self.registry), backend) {
            Ok(handle) => handle,
            Err(error) => {
                if let Some(previous) = previous_backend {
                    DeviceRegistry::clear_shared_audio(&self.registry);
                    if let Ok(handle) = self.factory.start(Arc::clone(&self.registry), previous) {
                        let enumerated = handle.wait_initial_enumeration(INITIAL_ENUMERATION_BOUND);
                        self.running = Some(RunningMonitor {
                            backend: previous,
                            handle,
                            enumerated,
                        });
                    }
                }
                return Err(error);
            }
        };
        let enumerated = handle.wait_initial_enumeration(INITIAL_ENUMERATION_BOUND);
        self.running = Some(RunningMonitor {
            backend,
            handle,
            enumerated,
        });
        Ok(enumerated)
    }

    pub(crate) fn active_backend(&self) -> Option<AudioBackend> {
        self.running.as_ref().map(|running| running.backend)
    }

    pub(super) fn observed_generation(&self) -> Option<(AudioBackend, u64)> {
        let running = self.running.as_ref()?;
        (running.enumerated || running.handle.initial_enumeration_settled())
            .then_some((running.backend, self.generation))
    }
}

pub(crate) const fn backend_from_wire(backend: AudioBackendWire) -> AudioBackend {
    match backend {
        AudioBackendWire::Alsa => AudioBackend::Alsa,
        AudioBackendWire::Pipewire => AudioBackend::Pipewire,
    }
}

pub(crate) const fn backend_to_wire(backend: AudioBackend) -> AudioBackendWire {
    match backend {
        AudioBackend::Alsa => AudioBackendWire::Alsa,
        AudioBackend::Pipewire => AudioBackendWire::Pipewire,
    }
}

pub(crate) fn effective_audio_backend(
    persisted: AudioBackend,
    audio: Option<&AudioConfig>,
) -> AudioBackend {
    audio
        .and_then(|config| config.backend)
        .map_or(persisted, backend_from_wire)
}

impl super::Engine {
    pub(crate) fn start_device_monitor(&self) -> Result<bool, String> {
        let backend = self.cfg.lock().audio.backend;
        self.audio_monitor.lock().start_initial(backend)
    }

    /// Whether the device monitor's providers did not start in time, also if they have
    /// started since. `false` while the backend is being changed: that holds the monitor for
    /// seconds, and the caller's tick must not wait for it.
    pub(crate) fn device_providers_are_late(&self) -> bool {
        self.audio_monitor.try_lock().is_some_and(|monitor| {
            monitor
                .running
                .as_ref()
                .is_some_and(|running| running.handle.started_late())
        })
    }

    /// Whether audio comes from PipeWire. `false` while the backend is being changed.
    pub(crate) fn uses_pipewire(&self) -> bool {
        self.audio_monitor
            .try_lock()
            .is_some_and(|monitor| monitor.active_backend() == Some(AudioBackend::Pipewire))
    }

    pub(super) async fn prepare_audio_backend(
        &self,
        audio: Option<&AudioConfig>,
        bound: Option<AudioBackend>,
    ) -> Result<AudioBackend, EngineError> {
        let backend =
            bound.unwrap_or_else(|| effective_audio_backend(self.cfg.lock().audio.backend, audio));
        let monitor = Arc::clone(&self.audio_monitor);
        let meter = Arc::clone(&self.audio_meter);
        // Keep matching control requests while the old monitor stops and the
        // replacement lists devices. The launch still owns the lifecycle turn.
        tokio::task::spawn_blocking(move || apply_audio_backend(&monitor, &meter, backend))
            .await
            .map_err(|error| EngineError::Internal(format!("audio monitor worker: {error}")))??;
        Ok(backend)
    }

    /// Off the caller's worker: the monitor's native reconfigure can wait up to
    /// `INITIAL_ENUMERATION_BOUND`, and the meter after it.
    pub(crate) fn apply_audio_backend(&self, backend: AudioBackend) -> Result<(), EngineError> {
        #[cfg(test)]
        super::meter_bridge::seam::entering(&self.audio_meter);
        super::meter_bridge::off_worker(|| {
            apply_audio_backend(&self.audio_monitor, &self.audio_meter, backend)
        })
    }

    #[cfg(test)]
    pub(crate) fn install_test_audio_monitor(
        &self,
        factory: Arc<dyn AudioMonitorFactory>,
    ) -> Result<bool, String> {
        let backend = self.cfg.lock().audio.backend;
        let mut controller = AudioMonitorController::new(self.device_registry(), factory);
        let enumerated = controller.start_initial(backend)?;
        *self.audio_monitor.lock() = controller;
        Ok(enumerated)
    }

    #[cfg(test)]
    pub(crate) fn monitor_backend(&self) -> Option<AudioBackend> {
        self.audio_monitor.lock().active_backend()
    }
}

pub(crate) type SharedAudioMonitorController = Arc<Mutex<AudioMonitorController>>;

pub(super) fn apply_audio_backend(
    monitor: &Mutex<AudioMonitorController>,
    meter: &Mutex<super::audio_meter::AudioMeter>,
    backend: AudioBackend,
) -> Result<(), EngineError> {
    let enumerated = monitor
        .lock()
        .apply(backend)
        .map_err(|error| EngineError::Internal(format!("device monitor reconfigure: {error}")))?;
    if !enumerated {
        cerastream_core::jlog!(Info,
            "device enumeration did not settle within {} ms after audio backend changed to {backend}",
            INITIAL_ENUMERATION_BOUND.as_millis()
        );
    }
    meter.lock().reconfigure_backend(backend);
    Ok(())
}

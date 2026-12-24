//! Fresh-process host probe: synthetic switching/encode, counting egress, no devices.

use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_hal::HardwareKind;
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::messages::StartParams;
use cerastream_transport::{Transport, TransportConfig, TransportError, TransportStats};
use gstreamer as gst;
use parking_lot::{Condvar, Mutex};

use super::Engine;

#[path = "ownership.rs"]
mod ownership;

#[derive(Default)]
struct CountingTransport {
    chunks: Mutex<u64>,
    delivered: Condvar,
}

impl Transport for CountingTransport {
    fn start(&self, _: &TransportConfig) -> Result<(), TransportError> {
        Ok(())
    }
    fn stop(&self) {}
    fn send(&self, payload: &[u8]) -> Result<usize, TransportError> {
        assert!(!payload.is_empty());
        *self.chunks.lock() += 1;
        self.delivered.notify_one();
        Ok(payload.len())
    }
    fn stats(&self) -> Result<TransportStats, TransportError> {
        Ok(TransportStats::default())
    }
}

impl CountingTransport {
    fn wait_for_media(&self, target: u64) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut chunks = self.chunks.lock();
        while *chunks < target {
            assert!(
                !self.delivered.wait_until(&mut chunks, deadline).timed_out(),
                "no encoded media"
            );
        }
    }
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/smaps_rollup")
        .expect("Linux smaps_rollup")
        .lines()
        .find_map(|line| line.strip_prefix("Rss:"))
        .expect("Rss field")
        .split_whitespace()
        .next()
        .expect("Rss value")
        .parse()
        .expect("numeric KiB")
}

#[test]
#[ignore = "process-global tracer: run via scripts/check_memory_cycles.py, never concurrently in libtest"]
fn host_memory_cycles() {
    // Given one fresh process and the real synthetic engine, with no hardware discovery.
    let cycles: u32 = std::env::var("CERASTREAM_TEST_CYCLES")
        .unwrap_or_else(|_| "20".into())
        .parse()
        .expect("cycle count");
    assert!((1..=320).contains(&cycles));
    let retain = match std::env::var("CERASTREAM_TEST_RETAIN").as_deref() {
        Ok("pool") => true,
        Err(std::env::VarError::NotPresent) => false,
        _ => panic!("CERASTREAM_TEST_RETAIN must be absent or pool"),
    };
    let policy = crate::memory_policy::initialize().expect("product allocator initialization");
    println!("MEMORY-POLICY {policy:?}");
    gst::init().expect("GStreamer required, no skip");
    let tracer = ownership::OwnershipTracer::start();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
    let transport = Arc::new(CountingTransport::default());
    let params: StartParams = serde_json::from_value(serde_json::json!({
        "pipeline": "test", "resolution": "1280x720", "framerate": 30,
        "audio": {"mode":"none"},
        "srt": {"host":"127.0.0.1", "port":9000, "latency_ms":200},
        "bitrate": {"min_bitrate":1000, "max_bitrate":1000}
    }))
    .expect("start params");
    let owner = Arc::downgrade(&engine);
    let sink = transport.clone();
    let build_params = params.clone();
    engine.set_test_session_factory(Arc::new(move || {
        let engine = owner.upgrade().expect("engine owns factory");
        let backend = engine.cfg.lock().audio.backend;
        let mut session = engine.build_session_with_audio_backend(&build_params, backend)?;
        session.transport = sink.clone();
        Ok(session)
    }));
    let mut held = Vec::with_capacity(usize::try_from(cycles).expect("cycle capacity"));
    let mut failures = 0;
    println!("MEMORY-BASELINE rss_kib={}", rss_kib());
    for cycle in 1..=cycles {
        let before = tracer.snapshot();
        let target = *transport.chunks.lock() + 3;
        let started = Instant::now();
        // When real start produces encoded TS and the real stop destroys the session.
        runtime
            .block_on(engine.start(params.clone()))
            .expect("start");
        transport.wait_for_media(target);
        if retain {
            held.push(gst::BufferPool::new());
        }
        runtime.block_on(engine.stop(None)).expect("stop");
        let elapsed_us = started.elapsed().as_micros();
        let rss = rss_kib();
        let after = tracer.snapshot();
        // Then every exercised ownership class must balance at EVERY stop.
        for (kind, name) in ownership::CLASSES.iter().enumerate() {
            let result = if kind == 2 && after[kind].created == 0 {
                // The host's system allocator is process-scoped, not a per-cycle RGA allocator.
                Ok(())
            } else {
                ownership::check(before[kind], after[kind])
            };
            println!(
                "OWNERSHIP cycle={cycle} kind={name} created={} freed={} survivors={}",
                after[kind].created,
                after[kind].freed,
                after[kind].created.saturating_sub(after[kind].freed)
            );
            if let Err(error) = result {
                failures += 1;
                println!("OWNERSHIP-FAIL cycle={cycle} kind={name} reason={error:?}");
            }
        }
        println!("MEMORY-SAMPLE cycle={cycle} rss_kib={rss} elapsed_us={elapsed_us}");
    }
    drop(held);
    let trim_calls = crate::memory_policy::TRIM_CALLS.load(std::sync::atomic::Ordering::Relaxed);
    let expected_trim_calls = match policy {
        crate::memory_policy::Policy::Periodic
        | crate::memory_policy::Policy::PeriodicThresholds
        | crate::memory_policy::Policy::Trim
        | crate::memory_policy::Policy::Combined => u64::from(cycles),
        crate::memory_policy::Policy::System
        | crate::memory_policy::Policy::Arena
        | crate::memory_policy::Policy::Thresholds => 0,
    };
    assert_eq!(
        trim_calls, expected_trim_calls,
        "product stop hook must actually run"
    );
    println!("MEMORY-TRIM calls={trim_calls}");
    assert_eq!(failures, 0, "cycle-scoped ownership criterion failed");
    println!(
        "OWNERSHIP-PASS cycles={cycles} allocator_exercised={}",
        tracer.snapshot()[2].created != 0
    );
}

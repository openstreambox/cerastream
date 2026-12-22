//! The `run --config` lifecycle (ADR-0002 / ADR-0005).
//!
//! Loads the engine config, brings up the JSON-RPC control plane on `control.sock`
//! and the engine behind it, sends `READY=1` once the control plane is up, and pets
//! `WATCHDOG=1` on cadence — gated on frame liveness while a stream is live, always
//! healthy while idle (an idle control plane produces no frames). On `SIGTERM` it
//! tears down in the mandated order: IPC stop → pipeline NULL → transport close →
//! `STOPPING=1`.
//!
//! `run` *without* `--config` stays in [`crate::supervise`] (the simulated
//! supervision contract the systemd smokes and `notify_integration` drive); this is
//! the real-engine path the e2e lifecycle test exercises.
//!
//! `SIGUSR1` (or `CERASTREAM_DEBUG_STALL[_AFTER_MS]`) engages
//! [`crate::watchdog::StallHook`] to withhold the `WATCHDOG=1` ping while
//! otherwise healthy — the boot-parity CHECK 3 frame-stall hook that drives a
//! `Result=watchdog` systemd restart.

use std::env;
use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cerastream_core::config::Config;
use cerastream_core::preview::{
    preview_bind_port, PreviewServer, StunConfig, PREVIEW_HEIGHT, PREVIEW_WIDTH,
};
use cerastream_ipc::engine::EngineControl;
use cerastream_ipc::messages::PreviewAvailability;
use cerastream_ipc::server::{bind_at, control_socket_path, IpcServer};
use cerastream_ipc::HandshakeConfig;
use tokio::net::TcpListener;

use crate::engine::{
    hardware_override_warning, resolve_board, resolve_hardware_kind, Engine, HardwareProbes,
};
use crate::idle_restart::{self, IdleRestart};
use crate::notify::{self, Notifier, State};
use crate::stream_history;
use crate::watchdog;

// Leave time for retirement, history and runtime shutdown, but do not wait
// indefinitely for the main loop, an accepted job, or native destruction.
const PROCESS_EXIT_LIMIT: Duration = Duration::from_secs(20);

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn preview_listen_addr(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

/// The control server as `run` serves it: a peer that reads nothing while a
/// Stop's reply is owed is closed after the engine's stall limit.
fn control_server(engine: Arc<Engine>, handshake: HandshakeConfig) -> IpcServer {
    IpcServer::new(engine as Arc<dyn EngineControl>, handshake)
        .with_output_stall_limit(Engine::STOP_REPLY_STALL_LIMIT)
}

/// Run the engine + control plane until `SIGTERM`. Generic over [`Notifier`] so the
/// e2e test can drive the real binary against a fake `$NOTIFY_SOCKET`.
pub fn run<N: Notifier>(notifier: &N, config_path: &Path) -> ExitCode {
    let term = Arc::new(AtomicBool::new(false));
    let stall = watchdog::StallHook::new(env::var("CERASTREAM_DEBUG_STALL").as_deref() == Ok("1"));
    if let Err(error) = install_signals(&term, &stall) {
        cerastream_core::jlog!(Error, "could not install service signal handlers: {error}");
        return ExitCode::FAILURE;
    }
    let history_path = stream_history::path();
    let cfg = match Config::load(config_path) {
        Ok(c) => c,
        Err(e) => {
            cerastream_core::jlog!(
                Error,
                "error: failed to load config {}: {e}",
                config_path.display()
            );
            return ExitCode::FAILURE;
        }
    };

    let probes = HardwareProbes::real();
    let platform = resolve_hardware_kind(&cfg, &probes);
    let _plugin_view = match crate::gst_startup::initialize(platform) {
        Ok(view) => view,
        Err(error) => {
            cerastream_core::jlog!(Error, "GStreamer startup failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    let previous_stream = history_path.clone().and_then(stream_history::start_read);
    cerastream_core::jlog!(Info, "hardware platform: {platform:?}");
    if let Some(warning) = hardware_override_warning(&cfg, &probes) {
        cerastream_core::jlog!(Warning, "{warning}");
    }
    let preview_enabled = cfg.preview.enabled;
    let preview_port = cfg.preview.port;
    let preview_max_remote = cfg.preview.max_remote_sessions;
    let preview_stun = match cfg.preview.stun_server.clone() {
        Some(uri) => StunConfig::new(uri),
        None => StunConfig::disabled(),
    };
    let engine = Arc::new(Engine::with_board(cfg, platform, resolve_board(&probes)));

    let enumeration_started = Instant::now();
    let video_discovery = match crate::engine::video_discovery::VideoDiscovery::start(&engine) {
        Ok(discovery) => discovery,
        Err(error) => {
            cerastream_core::jlog!(Error, "V4L2 discovery unavailable: {error}");
            return ExitCode::FAILURE;
        }
    };
    let mut idle_restart = IdleRestart::start(Duration::from_millis(env_u64(
        "CERASTREAM_PIPEWIRE_RESTART_SPACING_MS",
        idle_restart::SPACING.as_millis() as u64,
    )));
    let device_enumeration = match engine.start_device_monitor() {
        Ok(settled) => Some(settled),
        Err(e) => {
            cerastream_core::jlog!(
                Error,
                "device monitor unavailable: {e}; list-devices will be empty"
            );
            None
        }
    };
    if let Some(restart) = &idle_restart {
        restart.check_providers(&engine);
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            cerastream_core::jlog!(Error, "error: failed to build Tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let path = control_socket_path();
    let serve = {
        let engine = Arc::clone(&engine);
        let path = path.clone();
        runtime.block_on(async move {
            let listener = bind_at(&path)?;
            let previous_stream = match previous_stream {
                Some(history) => history.resolve().await,
                None => None,
            };
            let server = control_server(
                engine.clone(),
                HandshakeConfig {
                    previous_stream,
                    ..HandshakeConfig::default()
                },
            );
            let bus = server.event_bus();
            let writer = history_path.and_then(|path| stream_history::Writer::attach(&bus, path));
            engine.set_bus(bus.clone());
            Ok::<_, std::io::Error>((tokio::spawn(server.serve(listener)), bus, writer))
        })
    };
    let (serve, bus, writer) = match serve {
        Ok(handle) => handle,
        Err(e) => {
            cerastream_core::jlog!(
                Error,
                "error: failed to bind control socket {}: {e}",
                path.display()
            );
            return ExitCode::FAILURE;
        }
    };
    cerastream_core::jlog!(Info, "control plane listening at {}", path.display());

    // Local preview WebSocket (Todo 13): bind on the configured port when enabled.
    // A bind failure NEVER blocks READY=1 — it is reported as `bound: false` on
    // get-capabilities and the engine stays up. It is closed LAST at shutdown
    // (IPC stop -> pipeline NULL -> transport close -> preview close).
    // `preview_hw_capability` is deliberately unset here: this site knows the BIND
    // outcome, and the engine stamps the PLATFORM capability onto the same block
    // when it answers get-capabilities.
    let preview_serve = match preview_bind_port(preview_enabled, preview_port) {
        Some(port) => match runtime.block_on(TcpListener::bind(preview_listen_addr(port))) {
            Ok(listener) => {
                let server = Arc::new(
                    PreviewServer::with_leg(
                        PREVIEW_WIDTH,
                        PREVIEW_HEIGHT,
                        engine.preview_leg_control(),
                    )
                    .with_remote_preview(preview_max_remote, preview_stun),
                );
                engine.set_preview_publisher(server.publisher());
                engine.set_preview_availability(PreviewAvailability {
                    enabled: preview_enabled,
                    port: Some(port),
                    bound: true,
                    preview_hw_capability: None,
                });
                cerastream_core::jlog!(Info, "preview WebSocket listening on 127.0.0.1:{port}");
                Some(runtime.spawn(server.serve(listener)))
            }
            Err(e) => {
                cerastream_core::jlog!(
                    Error,
                    "preview WebSocket bind failed on port {port}: {e}; preview unavailable"
                );
                engine.set_preview_availability(PreviewAvailability {
                    enabled: preview_enabled,
                    port: Some(port),
                    bound: false,
                    preview_hw_capability: None,
                });
                None
            }
        },
        None => {
            engine.set_preview_availability(PreviewAvailability {
                enabled: preview_enabled,
                port: preview_port,
                bound: false,
                preview_hw_capability: None,
            });
            cerastream_core::jlog!(Info, "preview WebSocket disabled");
            None
        }
    };

    let stall_after_ms: Option<u64> = env::var("CERASTREAM_DEBUG_STALL_AFTER_MS")
        .ok()
        .and_then(|v| v.parse().ok());

    // Give device enumeration a bounded head start for restart restoration.
    // READY=1 signals control-plane readiness even if the inventory is incomplete.
    let video_settled = video_discovery.wait_initial(
        cerastream_core::sources::INITIAL_ENUMERATION_BOUND
            .saturating_sub(enumeration_started.elapsed()),
    );
    if let Some(settled) = device_enumeration.map(|audio| audio && video_settled) {
        if settled {
            cerastream_core::jlog!(
                Info,
                "device enumeration settled after {} ms ({} device(s))",
                enumeration_started.elapsed().as_millis(),
                engine.device_count(),
            );
        } else {
            cerastream_core::jlog!(
                Info,
                "device enumeration did not settle within the bounded wait; \
                 becoming ready anyway (list-devices may fill in late)",
            );
        }
    }

    let _ = notifier.notify(State::Ready);
    cerastream_core::jlog!(Info, "READY=1 (control plane up)");
    // The number a `change-config` caller must size its own timeout from. Logged
    // at boot so it is discoverable on any device without reading the source.
    cerastream_core::jlog!(
        Info,
        "change-config worst-case transaction bound: {} ms (attempt {} ms + one rollback)",
        crate::engine::CHANGE_CONFIG_WORST_CASE_BOUND_MS,
        crate::engine::CHANGE_CONFIG_ATTEMPT_BOUND_MS,
    );
    cerastream_core::jlog!(
        Info,
        "internal capture transition worst-case transaction bound: {} ms",
        crate::engine::INTERNAL_TRANSITION_WORST_CASE_BOUND_MS,
    );

    let ping_default = env_u64(
        "CERASTREAM_WATCHDOG_PING_MS",
        watchdog::DEFAULT_PING_INTERVAL_MS,
    );
    let loop_tick = env_u64("CERASTREAM_RUN_TICK_MS", 200);
    let ping_interval = Duration::from_millis(watchdog::ping_interval_ms(
        ping_default,
        notify::watchdog_usec(),
    ));

    let loop_origin = Instant::now();
    let mut watchdog_schedule = watchdog::WatchdogSchedule::new();
    let mut allocator_maintenance =
        crate::memory_policy::maintenance::Maintenance::new(crate::memory_policy::current());
    let mut leaving = false;
    while !term.load(Ordering::Relaxed) {
        if idle_restart
            .as_mut()
            .is_some_and(|restart| restart.tick(&engine, limit_exit))
        {
            leaving = true;
            break;
        }
        if let Some(after) = stall_after_ms {
            if loop_origin.elapsed().as_millis() as u64 >= after && !stall.is_engaged() {
                stall.engage();
                cerastream_core::jlog!(
                    Info,
                    "debug: stall injected after {after} ms (frame-liveness gate forced)"
                );
            }
        }

        engine.session_retirement_tick();
        // Backstop: any authority change no publication site sent yet.
        engine.authority_tick();
        pet_watchdog(
            &engine,
            notifier,
            &mut watchdog_schedule,
            WatchdogTick {
                elapsed: loop_origin.elapsed(),
                interval: ping_interval,
                stalled: stall.is_engaged(),
            },
        );
        // No egress work runs here (ADR-0009 §7.6): reconnect and replay live on
        // the session's exclusive egress worker, so this thread never sits behind
        // a blocking `srt_send` while it owes systemd a watchdog ping.
        engine.sweep_preview_timeouts();
        engine.buffering_tick();
        engine.liveness_status_tick();
        engine.audio_meter_tick();
        engine.known_good_tick();
        engine.capture_rebind_tick();
        engine.composition_suspend_tick();
        engine.passthrough_suspend_tick();
        engine.rate_adapt_tick();
        engine.internal_transition_tick(runtime.handle());
        engine.preview_idle_vanish_tick();
        allocator_maintenance.tick(loop_origin.elapsed(), runtime.handle());
        thread::sleep(Duration::from_millis(loop_tick));
    }

    // Close admission to new IPC peers, then seal and drain engine jobs
    // (including jobs from existing peers) before retiring the graph.
    // The preview server closes after release or quarantine. If shutdown stalls,
    // the independent signal thread requests process exit without joining it.
    serve.abort();
    drop(video_discovery);
    // Drop aborts queued maintenance; an already-running native call cannot be
    // cancelled and remains covered by the existing runtime shutdown timeout.
    drop(allocator_maintenance);
    runtime.block_on(engine.shutdown());
    if let Some(writer) = writer {
        writer.finish(&bus);
    }
    if let Some(preview_serve) = preview_serve {
        preview_serve.abort();
    }
    runtime.shutdown_timeout(Duration::from_millis(500));
    let _ = std::fs::remove_file(&path);

    let finished = finish_shutdown(&engine, notifier);
    // Only a failure makes the service manager start the engine again. A stop that was
    // asked for in the meantime stands.
    if leaving && !term.load(Ordering::Relaxed) {
        return ExitCode::FAILURE;
    }
    finished
}

pub(crate) fn finish_shutdown(engine: &Engine, notifier: &impl Notifier) -> ExitCode {
    let _ = notifier.notify(State::Stopping);
    if engine.retirement_failed() {
        // A deadline ends the wait, not the native worker. Do not run libsrt
        // cleanup or C++ destructors concurrently with its sends or stats.
        signal_hook::low_level::exit(1);
    }
    cerastream_core::jlog!(Info, "STOPPING=1 (service shutdown finished)");
    ExitCode::SUCCESS
}

pub(crate) struct WatchdogTick {
    pub elapsed: Duration,
    pub interval: Duration,
    pub stalled: bool,
}

/// One supervision tick: the attempt it made, if one was due.
pub(crate) fn pet_watchdog(
    engine: &Engine,
    notifier: &impl Notifier,
    schedule: &mut watchdog::WatchdogSchedule,
    tick: WatchdogTick,
) -> Option<watchdog::Tick> {
    let health = engine.watchdog_health();
    if !tick.stalled && schedule.holds_for(health) {
        return None;
    }
    let ping_eligible = !tick.stalled && health == watchdog::Health::Healthy;
    if !schedule.should_attempt(tick.elapsed, tick.interval, ping_eligible) {
        return None;
    }
    Some(if tick.stalled {
        cerastream_core::jlog!(
            Info,
            "WATCHDOG withheld: stall-injected (boot-parity CHECK 3 test hook)"
        );
        watchdog::Tick::Withhold(watchdog::WithholdReason::StallInjected)
    } else if ping_eligible {
        let _ = notifier.notify(State::Watchdog);
        watchdog::Tick::Ping
    } else {
        cerastream_core::jlog!(
            Info,
            "WATCHDOG withheld: frames-not-advancing (streaming stalled)"
        );
        watchdog::Tick::Withhold(watchdog::WithholdReason::FramesNotAdvancing)
    })
}

/// Bound a shutdown that no signal asked for like one that a signal did.
fn limit_exit() {
    let watch = thread::Builder::new()
        .name("shutdown-deadline".into())
        .spawn(|| {
            thread::sleep(PROCESS_EXIT_LIMIT);
            signal_hook::low_level::exit(1);
        });
    if let Err(error) = watch {
        cerastream_core::jlog!(Warning, "this shutdown has no time limit: {error}");
    }
}

fn install_signals(term: &Arc<AtomicBool>, stall: &watchdog::StallHook) -> std::io::Result<()> {
    use signal_hook::consts::{SIGINT, SIGTERM, SIGUSR1};
    signal_hook::flag::register(SIGUSR1, stall.flag())?;
    let mut signals = signal_hook::iterator::Signals::new([SIGTERM, SIGINT])?;
    let term = Arc::clone(term);
    let limit = PROCESS_EXIT_LIMIT;
    #[cfg(test)]
    let limit = TEST_EXIT_LIMIT.get().copied().unwrap_or(limit);
    let _watch = thread::Builder::new()
        .name("shutdown-deadline".into())
        .spawn(move || {
            if signals.forever().next().is_some() {
                term.store(true, Ordering::Relaxed);
                thread::sleep(limit);
                // No destructors, C exit hooks or journal locks on this path.
                signal_hook::low_level::exit(1);
            }
        })?;
    Ok(())
}

#[cfg(test)]
static TEST_EXIT_LIMIT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cerastream_core::config::Config;
    use cerastream_hal::HardwareKind;
    use cerastream_ipc::HandshakeConfig;

    use super::{control_server, preview_listen_addr};
    use crate::engine::Engine;

    #[test]
    fn sigterm_bounds_process_exit_even_if_the_main_thread_cannot_unwind() {
        use std::process::Command;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        const CHILD: &str = "CERASTREAM_TEST_HOLD_SHUTDOWN";
        if std::env::var_os(CHILD).is_some() {
            super::TEST_EXIT_LIMIT
                .set(Duration::from_millis(200))
                .unwrap();
            let term = Arc::new(AtomicBool::new(false));
            super::install_signals(&term, &crate::watchdog::StallHook::new(false)).unwrap();
            signal_hook::low_level::raise(signal_hook::consts::SIGTERM).unwrap();
            let (_release, blocked) = std::sync::mpsc::channel::<()>();
            blocked.recv().unwrap();
            panic!("the held teardown unexpectedly returned");
        }
        let status = Command::new("timeout")
            .args(["--signal=KILL", "5s"])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                concat!(
                    module_path!(),
                    "::sigterm_bounds_process_exit_even_if_the_main_thread_cannot_unwind"
                )
                .split_once("::")
                .unwrap()
                .1,
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(1),
            "SIGTERM did not bound exit: {status}"
        );
    }

    #[test]
    fn preview_listener_is_loopback_only() {
        assert_eq!(preview_listen_addr(9997).ip().to_string(), "127.0.0.1");
        assert_eq!(preview_listen_addr(9997).port(), 9997);
    }

    /// W4: the server `run` serves closes a peer that stalls an owed Stop reply.
    #[tokio::test]
    async fn the_control_server_carries_the_stop_reply_stall_limit() {
        gstreamer::init().unwrap();
        let engine = Arc::new(Engine::new(Config::default(), HardwareKind::Generic));
        let server = control_server(engine, HandshakeConfig::default());
        assert_eq!(
            server.output_stall_limit(),
            Some(Engine::STOP_REPLY_STALL_LIMIT)
        );
    }
}

//! An idle engine that lost PipeWire ends with a failure once PipeWire is back, so that
//! the service manager starts it again, each time in a row after a longer spacing.

use std::fs::DirBuilder;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use rustix::time::{clock_gettime, ClockId};

mod common;
#[path = "common/pipewire_daemon.rs"]
mod pipewire_daemon;

use common::{
    control_socket, engine_command, read_log, sigterm_wait, wait_for_path, wait_with_timeout,
    TestDir,
};
use pipewire_daemon::Daemon;

const START: Duration = Duration::from_secs(30);
const STEADY: Duration = Duration::from_secs(15);
const LEAVING: &str = "restarting the idle engine to reconnect to PipeWire";

/// The engine under test, killed if the test fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The service manager's runtime directory of the engine, with its permissions.
fn runtime(dir: &TestDir) -> PathBuf {
    let runtime = dir.join("engine");
    if !runtime.exists() {
        DirBuilder::new().mode(0o700).create(&runtime).unwrap();
    }
    runtime
}

fn marker(dir: &TestDir) -> PathBuf {
    dir.join("engine.pipewire-restart")
}

/// The restarts in a row that the marker counts.
fn counted(dir: &TestDir) -> String {
    let written = std::fs::read_to_string(marker(dir)).unwrap();
    written.split_once(' ').unwrap().1.to_owned()
}

fn command(dir: &TestDir, spacing_ms: Option<u64>) -> Command {
    let config = dir.write_config("[general]\n");
    let mut command = engine_command(dir, &config, None);
    command
        // An engine that is not supervised never leaves; nothing listens here.
        .env("NOTIFY_SOCKET", dir.join("notify"))
        .env("RUNTIME_DIRECTORY", runtime(dir))
        .env("PIPEWIRE_REMOTE", dir.join("pipewire-0"))
        // Only the engine's own connection is under test.
        .env("GST_PLUGIN_FEATURE_RANK", "pipewiredeviceprovider:NONE");
    if let Some(ms) = spacing_ms {
        command.env("CERASTREAM_PIPEWIRE_RESTART_SPACING_MS", ms.to_string());
    }
    command
}

fn start(dir: &TestDir, spacing_ms: Option<u64>) -> Running {
    spawn(dir, &mut command(dir, spacing_ms))
}

fn spawn(dir: &TestDir, command: &mut Command) -> Running {
    let running = Running(command.spawn().unwrap());
    assert!(
        wait_for_path(&control_socket(dir), START),
        "{}",
        read_log(dir)
    );
    running
}

#[test]
fn a_daemon_restart_ends_the_idle_engine_once_with_a_failure() {
    let dir = TestDir::new("idle-restart");
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let daemon = Daemon::run(&socket);
    let mut engine = start(&dir, Some(0));
    let deadline = Instant::now() + START;
    while daemon.questions() == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_secs(1));
    drop(daemon);
    assert_eq!(
        wait_with_timeout(&mut engine.0, Duration::from_secs(4)),
        None
    );
    let back = Instant::now();
    let daemon = Daemon::run(&socket);
    let code = wait_with_timeout(&mut engine.0, START);
    let log = read_log(&dir);
    assert_eq!(code, Some(1), "{log}");
    assert!(back.elapsed() >= STEADY, "{:?}", back.elapsed());
    assert_eq!(log.matches(LEAVING).count(), 1, "{log}");
    assert!(log.contains("PipeWire was restarted"), "{log}");
    assert_eq!(counted(&dir), "1");

    // The next engine has PipeWire, and nothing to restart for.
    let mut engine = start(&dir, Some(0));
    assert!(!marker(&dir).exists());
    let budget = STEADY + Duration::from_secs(5);
    assert_eq!(wait_with_timeout(&mut engine.0, budget), None);
    assert_eq!(sigterm_wait(&mut engine.0, START), Some(0));
    let log = read_log(&dir);
    assert!(!log.contains(LEAVING), "{log}");
    drop(daemon);
}

/// The connections outlive a stall, so nothing is lost by it.
#[test]
fn a_daemon_that_stalls_and_continues_does_not_end_the_engine() {
    let dir = TestDir::new("idle-restart-stall");
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let daemon = Daemon::run(&socket);
    let mut engine = start(&dir, Some(0));
    let deadline = Instant::now() + START;
    while daemon.questions() < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    daemon.freeze(true);
    std::thread::sleep(Duration::from_secs(4));
    let asked = daemon.questions();
    daemon.freeze(false);
    let budget = STEADY + Duration::from_secs(8);
    assert_eq!(wait_with_timeout(&mut engine.0, budget), None);
    assert!(daemon.questions() > asked);
    assert_eq!(sigterm_wait(&mut engine.0, START), Some(0));
    let log = read_log(&dir);
    assert!(!log.contains("the engine restarts to reconnect"), "{log}");
}

#[test]
fn an_engine_restarted_without_pipewire_tries_again_after_a_longer_spacing() {
    let dir = TestDir::new("idle-restart-row");
    let now = Duration::try_from(clock_gettime(ClockId::Boottime)).unwrap();
    std::fs::write(marker(&dir), format!("{} 2", now.as_millis())).unwrap();
    let begun = Instant::now();
    let mut engine = start(&dir, Some(8_000));
    assert!(!marker(&dir).exists());
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let _daemon = Daemon::run(&socket);
    let code = wait_with_timeout(&mut engine.0, START * 2);
    let log = read_log(&dir);
    assert_eq!(code, Some(1), "{log}");
    let spacing = Duration::from_secs(4 * 8);
    assert!(begun.elapsed() >= spacing, "{:?}\n{log}", begun.elapsed());
    assert!(log.contains("PipeWire was not running when"), "{log}");
    assert!(log.contains("(restart 3 in a row)"), "{log}");
    assert_eq!(counted(&dir), "3");
}

/// The plugin gets a daemon that dies while the engine starts. Only a watch that was
/// connected before the plugin has seen that daemon.
#[test]
fn a_daemon_lost_while_the_device_providers_start_is_a_loss() {
    let dir = TestDir::new("idle-restart-start");
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let frozen = Daemon::run_frozen(&socket);
    let mut command = command(&dir, Some(0));
    command.env_remove("GST_PLUGIN_FEATURE_RANK");
    let mut engine = Running(command.spawn().unwrap());
    let deadline = Instant::now() + START;
    while frozen.questions() < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let clients = frozen.before_first_sync();
    assert!(
        matches!(clients[..], [Some(1), Some(2..)]),
        "not the watch and then the plugin: {clients:?}"
    );
    drop(frozen);
    let _next = Daemon::run(&socket);
    let code = wait_with_timeout(&mut engine.0, START);
    let log = read_log(&dir);
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("PipeWire was restarted"), "{log}");
}

/// Nobody reads the engine's log, so the first line after the engine has closed itself
/// blocks for good.
#[test]
fn a_closed_engine_ends_even_if_its_log_is_stuck() {
    let dir = TestDir::new("idle-restart-stuck");
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let daemon = Daemon::run(&socket);
    let (log, stuck) = std::io::pipe().unwrap();
    let mut command = command(&dir, Some(0));
    command.stderr(stuck.try_clone().unwrap());
    let mut engine = Running(command.spawn().unwrap());
    drop(command);
    let mut log = BufReader::new(log);
    let mut read_until = |text: &str| {
        let mut line = String::new();
        while !line.contains(text) {
            line.clear();
            assert_ne!(log.read_line(&mut line).unwrap(), 0, "no {text}");
        }
    };
    read_until("listening");
    drop(daemon);
    read_until("PipeWire was restarted");
    std::thread::spawn(move || {
        let mut stuck = stuck;
        while stuck.write_all(&[b'\n'; 4096]).is_ok() {}
    });
    let _daemon = Daemon::run(&socket);
    let deadline = Instant::now() + START;
    while !marker(&dir).exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(marker(&dir).exists(), "the engine did not close itself");
    let closed = Instant::now();
    assert_eq!(wait_with_timeout(&mut engine.0, START), Some(1));
    assert!(
        closed.elapsed() > Duration::from_secs(15),
        "it was not stuck"
    );
}

#[test]
fn a_new_engine_does_not_restart_in_its_first_minutes() {
    let dir = TestDir::new("idle-restart-early");
    let mut engine = start(&dir, None);
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let _daemon = Daemon::run(&socket);
    let budget = STEADY + Duration::from_secs(10);
    assert_eq!(wait_with_timeout(&mut engine.0, budget), None);
    assert_eq!(sigterm_wait(&mut engine.0, START), Some(0));
    assert!(!read_log(&dir).contains(LEAVING));
}

#[test]
fn an_engine_nothing_would_start_again_stays_up() {
    let dir = TestDir::new("idle-restart-unsupervised");
    let mut engine = spawn(&dir, command(&dir, Some(0)).env_remove("NOTIFY_SOCKET"));
    let socket = UnixListener::bind(dir.join("pipewire-0")).unwrap();
    let daemon = Daemon::run(&socket);
    let budget = STEADY + Duration::from_secs(10);
    assert_eq!(wait_with_timeout(&mut engine.0, budget), None);
    assert_eq!(sigterm_wait(&mut engine.0, START), Some(0));
    assert_eq!(daemon.accepted(), 0);
}

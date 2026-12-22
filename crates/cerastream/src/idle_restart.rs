//! Restarts an idle engine that has lost PipeWire.
//!
//! The GStreamer plugin cannot be moved to a new PipeWire daemon within a process (see
//! [`crate::pipewire_watch`]), so after a daemon restart the audio meter stays dead and
//! a PipeWire source cannot be started until the engine itself starts again. An engine
//! that nobody uses does that by itself: it exits with a failure, and the service
//! manager starts the next one. An engine in use never does.
//!
//! Every loss leads to a restart, one that would have healed by itself too. Only the
//! spacing holds a loop off: it grows with each restart in a row.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rustix::time::{clock_gettime, ClockId};

use crate::engine::Engine;
use crate::pipewire_watch::{self, Loss, Seen, Watch};

/// How long PipeWire must have answered before a restart is worth it.
const STEADY: Duration = Duration::from_secs(15);
/// How long the engine must have been idle, so a finished stream's last replies and
/// events are out.
const IDLE: Duration = Duration::from_secs(5);
/// The least time between an engine start and its own restart, doubled for each restart
/// in a row before it. Even the shortest never uses up the service manager's start limit.
pub(crate) const SPACING: Duration = Duration::from_secs(5 * 60);
const MAX_SPACING: Duration = Duration::from_secs(60 * 60);

/// The extension that makes the marker a sibling of the engine's runtime directory,
/// which the service manager empties between two engines. Both are in memory: writing
/// there cannot wait for a disk, and nothing is left of it after a reboot.
const MARKER: &str = "pipewire-restart";
/// An engine that starts later than this after the marker was written is not the one
/// it was written for. An exit is limited to 20 s and the next start follows after 5 s.
const RESPAWN: Duration = Duration::from_secs(2 * 60);

/// A decision to restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Restart {
    loss: Loss,
    /// How many restarts in a row this one makes.
    in_a_row: u32,
}

struct Policy {
    started: Instant,
    spacing: Duration,
    /// How many restarts in a row led to this engine.
    in_a_row: u32,
    idle_since: Option<Instant>,
}

impl Policy {
    fn new(started: Instant, spacing: Duration, in_a_row: u32) -> Self {
        let factor = 2_u32.saturating_pow(in_a_row);
        Self {
            started,
            spacing: spacing.saturating_mul(factor).min(MAX_SPACING),
            in_a_row,
            idle_since: None,
        }
    }

    /// Asked on every tick; `idle` says whether the engine can go and needs PipeWire.
    fn decide(&mut self, now: Instant, seen: Seen, idle: impl FnOnce() -> bool) -> Option<Restart> {
        let (loss, lost_at) = seen.lost?;
        if !idle() {
            self.idle_since = None;
            return None;
        }
        let idle_since = *self.idle_since.get_or_insert(now);
        let due = now.saturating_duration_since(idle_since) >= IDLE
            && self.uptime(now) >= self.spacing
            && seen
                .steady
                .is_some_and(|run| run.last.saturating_duration_since(run.first) >= STEADY);
        // An engine that kept PipeWire for its whole spacing ends the row.
        let before = if self.uptime(lost_at) > self.spacing {
            0
        } else {
            self.in_a_row
        };
        due.then(|| Restart {
            loss,
            in_a_row: before.saturating_add(1),
        })
    }

    /// Whether a restart that the next engine will not know of may go ahead. It would
    /// start that one at the shortest spacing, so only the longest keeps a loop off.
    fn may_go_uncounted(&self, now: Instant) -> bool {
        self.uptime(now) >= MAX_SPACING
    }

    fn uptime(&self, at: Instant) -> Duration {
        at.saturating_duration_since(self.started)
    }
}

/// How an engine tells the next one the restarts in a row.
struct Count {
    marker: PathBuf,
    told: bool,
}

impl Count {
    /// Write the count, then close the engine with `leave`. In this order, because an
    /// engine that is closed cannot stay up for a count that failed.
    fn hand_over(&mut self, in_a_row: u32, uncounted: bool, leave: impl FnOnce() -> bool) -> bool {
        let written = write_marker(&self.marker, uptime(), in_a_row);
        if let Err(error) = &written {
            if !std::mem::replace(&mut self.told, true) {
                cerastream_core::jlog!(
                    Warning,
                    "cannot count restarts in {}, so the engine does not restart in its \
                     first {} s: {error}",
                    self.marker.display(),
                    MAX_SPACING.as_secs()
                );
            }
        }
        let left = (written.is_ok() || uncounted) && leave();
        if !left || written.is_err() {
            let _ = std::fs::remove_file(&self.marker);
        }
        left
    }
}

pub(crate) struct IdleRestart {
    watch: Watch,
    policy: Policy,
    count: Count,
    told: bool,
}

impl IdleRestart {
    /// Start following PipeWire. Call it before the device monitor starts. `None` when
    /// no service manager would start the engine again or PipeWire's socket is unknown.
    pub(crate) fn start(spacing: Duration) -> Option<Self> {
        std::env::var_os("NOTIFY_SOCKET")?;
        let marker = PathBuf::from(std::env::var_os("RUNTIME_DIRECTORY")?).with_extension(MARKER);
        let sockets = pipewire_watch::sockets(|name| std::env::var_os(name));
        if sockets.is_empty() {
            return None;
        }
        let in_a_row = take_marker(&marker, uptime());
        match Watch::start(sockets) {
            Ok(watch) => Some(Self {
                watch,
                policy: Policy::new(Instant::now(), spacing, in_a_row),
                count: Count {
                    marker,
                    told: false,
                },
                told: false,
            }),
            Err(error) => {
                cerastream_core::jlog!(Warning, "PipeWire is not watched: {error}");
                None
            }
        }
    }

    /// Device providers that did not start in time are a loss, also if they still come.
    pub(crate) fn check_providers(&self, engine: &Engine) {
        if engine.device_providers_are_late() {
            self.watch.unanswered();
        }
    }

    /// Whether the engine has just been closed for a restart. The caller then shuts it
    /// down and exits with a failure. `limit_exit` bounds how long that takes. It is
    /// called before anything else can hold the closed engine, a log line included.
    pub(crate) fn tick(&mut self, engine: &Engine, limit_exit: impl FnOnce()) -> bool {
        self.check_providers(engine);
        let now = Instant::now();
        let seen = self.watch.seen();
        if let Some((loss, _)) = seen.lost.filter(|_| !self.told && engine.uses_pipewire()) {
            self.told = true;
            cerastream_core::jlog!(
                Warning,
                "{}; the engine restarts to reconnect once PipeWire is steady and nothing \
                 streams, in {} s at the earliest",
                reason(loss),
                self.policy
                    .spacing
                    .saturating_sub(self.policy.uptime(now))
                    .as_secs()
            );
        }
        let idle = || engine.uses_pipewire() && engine.is_idle();
        let Some(restart) = self.policy.decide(now, seen, idle) else {
            return false;
        };
        let leave = || engine.leave_if_idle();
        let uncounted = self.policy.may_go_uncounted(now);
        if !self.count.hand_over(restart.in_a_row, uncounted, leave) {
            return false;
        }
        limit_exit();
        cerastream_core::jlog!(
            Warning,
            "restarting the idle engine to reconnect to PipeWire: {} (restart {} in a row)",
            reason(restart.loss),
            restart.in_a_row
        );
        true
    }
}

const fn reason(loss: Loss) -> &'static str {
    match loss {
        Loss::Restarted => "PipeWire was restarted",
        Loss::Absent => "PipeWire was not running when the engine started",
        Loss::Unanswered => "PipeWire did not answer the engine in time",
    }
}

/// The time since boot, suspended or not.
fn uptime() -> Duration {
    Duration::try_from(clock_gettime(ClockId::Boottime)).unwrap_or_default()
}

fn write_marker(marker: &Path, now: Duration, in_a_row: u32) -> std::io::Result<()> {
    std::fs::write(marker, format!("{} {in_a_row}", now.as_millis()))
}

/// How many restarts in a row led to this engine: 0 unless the previous one left for it
/// just now. The first start uses the marker up.
fn take_marker(marker: &Path, now: Duration) -> u32 {
    let written = std::fs::read_to_string(marker).unwrap_or_default();
    let _ = std::fs::remove_file(marker);
    let parse = || {
        let (at, in_a_row) = written.split_once(' ')?;
        let age = now.checked_sub(Duration::from_millis(at.parse().ok()?))?;
        (age <= RESPAWN).then_some(in_a_row.parse().ok()?)
    };
    parse().unwrap_or(0)
}

#[cfg(test)]
#[path = "idle_restart/tests.rs"]
mod tests;

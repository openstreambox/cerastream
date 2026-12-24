//! Low-frequency allocator maintenance driven by the existing supervision loop.

use std::time::Duration;
use tokio::{runtime::Handle, task::JoinSet};

use super::{trim_free_pages, Policy, TrimReport};

const INTERVAL: Duration = Duration::from_secs(30);

pub(crate) struct Maintenance {
    enabled: bool,
    last_started: Duration,
    tasks: JoinSet<TrimReport>,
}

impl Maintenance {
    pub(crate) fn new(policy: Policy) -> Self {
        Self {
            enabled: matches!(policy, Policy::Periodic | Policy::PeriodicThresholds)
                && cfg!(all(target_os = "linux", target_env = "gnu")),
            last_started: Duration::ZERO,
            tasks: JoinSet::new(),
        }
    }

    pub(crate) fn tick(&mut self, elapsed: Duration, runtime: &Handle) {
        while let Some(result) = self.tasks.try_join_next() {
            if let Err(error) = result {
                cerastream_core::jlog!(Error, "WARN allocator-trim: worker failed: {error}");
            }
        }
        if !self.enabled
            || !self.tasks.is_empty()
            || elapsed.saturating_sub(self.last_started) < INTERVAL
        {
            return;
        }
        self.last_started = elapsed;
        // Never hold an engine lock or stall watchdog/IPC on glibc's arena locks.
        // One task maximum, including queued work; missed intervals never catch up.
        self.tasks.spawn_blocking_on(
            || {
                let report = trim_free_pages();
                cerastream_core::jlog!(
                    Info,
                    "allocator-trim: trigger=periodic released={} elapsed_us={}",
                    report.released,
                    report.elapsed.as_micros(),
                );
                report
            },
            runtime,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_policy::Policy;
    use std::time::Duration;

    #[tokio::test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    async fn trims_only_at_the_interval_boundary_and_never_catches_up() {
        // Given a fresh periodic scheduler and a real blocking executor.
        let mut maintenance = Maintenance::new(Policy::default());
        let runtime = tokio::runtime::Handle::current();
        // When driven before, at, and far beyond the deadline.
        maintenance.tick(Duration::from_secs(29), &runtime);
        assert!(maintenance.tasks.is_empty());
        maintenance.tick(Duration::from_secs(30), &runtime);
        assert_eq!(maintenance.tasks.len(), 1);
        maintenance.tasks.join_next().await.unwrap().unwrap();
        maintenance.tick(Duration::from_secs(59), &runtime);
        assert!(maintenance.tasks.is_empty());
        maintenance.tick(Duration::from_secs(300), &runtime);
        maintenance.tasks.join_next().await.unwrap().unwrap();
        maintenance.tick(Duration::from_secs(301), &runtime);
        // Then missed periods produce no burst of reclamation work.
        assert!(maintenance.tasks.is_empty());
    }

    #[tokio::test]
    async fn pending_work_prevents_another_trim_without_blocking_the_tick() {
        // Given a worker held at an explicit barrier (no timing sleeps).
        let mut maintenance = Maintenance::new(Policy::Periodic);
        let runtime = tokio::runtime::Handle::current();
        let (release, wait) = std::sync::mpsc::channel();
        maintenance.tasks.spawn_blocking(move || {
            wait.recv().unwrap();
            super::super::trim_free_pages()
        });
        // When several deadlines pass while that worker is occupied.
        for seconds in [30, 60, 90] {
            maintenance.tick(Duration::from_secs(seconds), &runtime);
        }
        // Then there is still exactly one task, and the caller reached this line.
        assert_eq!(maintenance.tasks.len(), 1);
        release.send(()).unwrap();
        maintenance.tasks.join_next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn historical_profiles_never_schedule_periodic_work() {
        // Given all pre-existing policies; when time advances; then none spawns.
        let runtime = tokio::runtime::Handle::current();
        for policy in [
            Policy::System,
            Policy::Arena,
            Policy::Thresholds,
            Policy::Trim,
            Policy::Combined,
        ] {
            let mut maintenance = Maintenance::new(policy);
            maintenance.tick(Duration::from_secs(300), &runtime);
            assert!(maintenance.tasks.is_empty(), "{policy:?}");
        }
    }

    #[tokio::test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    async fn periodic_worker_calls_native_trim_and_preserves_live_bytes() {
        // Given live data and a count at the real glibc FFI boundary.
        let live = vec![0x5a_u8; 1024 * 1024];
        let before = super::super::TRIM_CALLS.load(std::sync::atomic::Ordering::Relaxed);
        let mut maintenance = Maintenance::new(Policy::Periodic);
        // When the production worker finishes its first scheduled trim.
        maintenance.tick(Duration::from_secs(30), &tokio::runtime::Handle::current());
        maintenance.tasks.join_next().await.unwrap().unwrap();
        // Then it reached malloc_trim, without modifying an application allocation.
        assert!(super::super::TRIM_CALLS.load(std::sync::atomic::Ordering::Relaxed) > before);
        assert!(live.iter().all(|byte| *byte == 0x5a));
    }

    #[tokio::test]
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    async fn unsupported_targets_do_not_dispatch_native_work() {
        // Given a non-glibc build; when overdue; then the fallback stays inert.
        let mut maintenance = Maintenance::new(Policy::Periodic);
        maintenance.tick(Duration::from_secs(300), &tokio::runtime::Handle::current());
        assert!(maintenance.tasks.is_empty());
    }
}

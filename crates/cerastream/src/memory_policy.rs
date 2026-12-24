//! glibc reclamation policy: fixed allocation thresholds plus a periodic trim.
//!
//! Left to itself glibc raises both thresholds after the first freed video frame
//! (about 3 MB at 1080p). Later frames can then come from the arenas of the
//! streaming threads, and free memory at the top of those stays resident:
//! `malloc_trim` shortens the top of the main arena only.

use std::sync::OnceLock;

pub(crate) mod maintenance;

static POLICY: OnceLock<Policy> = OnceLock::new();
#[cfg(test)]
pub(crate) static TRIM_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PolicyError {
    Unknown(String),
    Environment,
    Unsupported,
    Reinitialized,
    Rejected { parameter: i32, value: i32 },
}

impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "allocator policy: {self:?}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Policy {
    System,
    Periodic,
    PeriodicThresholds,
    Arena,
    Thresholds,
    Trim,
    Combined,
}

impl Default for Policy {
    fn default() -> Self {
        if cfg!(all(target_os = "linux", target_env = "gnu")) {
            Self::PeriodicThresholds
        } else {
            Self::System
        }
    }
}

impl Policy {
    fn parse(value: &str) -> Result<Self, PolicyError> {
        match value {
            "system" => Ok(Self::System),
            "periodic" => Ok(Self::Periodic),
            "periodic-thresholds" => Ok(Self::PeriodicThresholds),
            "arena" => Ok(Self::Arena),
            "thresholds" => Ok(Self::Thresholds),
            "trim" => Ok(Self::Trim),
            "combined" => Ok(Self::Combined),
            other => Err(PolicyError::Unknown(other.to_owned())),
        }
    }

    const fn settings(self) -> (bool, bool, bool) {
        match self {
            Self::System => (false, false, false),
            Self::Periodic => (false, false, true),
            Self::PeriodicThresholds => (false, true, true),
            Self::Arena => (true, false, false),
            Self::Thresholds => (false, true, false),
            Self::Trim => (false, false, true),
            Self::Combined => (true, true, true),
        }
    }
}

pub(crate) fn initialize() -> Result<Policy, PolicyError> {
    let policy = match std::env::var("CERASTREAM_ALLOCATOR_POLICY") {
        Ok(value) => Policy::parse(&value)?,
        Err(std::env::VarError::NotPresent) => Policy::default(),
        Err(std::env::VarError::NotUnicode(_)) => return Err(PolicyError::Environment),
    };
    if POLICY.get().is_some() {
        return Err(PolicyError::Reinitialized);
    }
    apply(policy)?;
    POLICY.set(policy).map_err(|_| PolicyError::Reinitialized)?;
    Ok(policy)
}

pub(crate) fn current() -> Policy {
    POLICY.get().copied().unwrap_or(Policy::System)
}

fn apply(policy: Policy) -> Result<(), PolicyError> {
    if policy == Policy::System {
        return Ok(());
    }
    if !cfg!(all(target_os = "linux", target_env = "gnu")) {
        return Err(PolicyError::Unsupported);
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let (arena, thresholds, _) = policy.settings();
        for (enabled, parameter, value) in [
            (arena, libc::M_ARENA_MAX, 4),
            (thresholds, libc::M_TRIM_THRESHOLD, 128 * 1024),
            (thresholds, libc::M_MMAP_THRESHOLD, 128 * 1024),
        ] {
            if enabled {
                // SAFETY: glibc's integer-only API accepts these documented constants;
                // production initialization runs before any engine/runtime worker exists.
                if unsafe { libc::mallopt(parameter, value) } != 1 {
                    return Err(PolicyError::Rejected { parameter, value });
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn after_session_drop() {
    let trim = POLICY.get().is_some_and(|policy| policy.settings().2);
    if !trim {
        return;
    }
    let report = trim_free_pages();
    cerastream_core::jlog!(
        Info,
        "allocator-trim: trigger=session-drop released={} elapsed_us={}",
        report.released,
        report.elapsed.as_micros(),
    );
}

#[derive(Debug)]
pub(crate) struct TrimReport {
    pub released: bool,
    pub elapsed: std::time::Duration,
}

fn trim_free_pages() -> TrimReport {
    let started = std::time::Instant::now();
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    let released = {
        // SAFETY: malloc_trim is MT-Safe and takes only a padding size, not pointers.
        // Zero returned means no pages were releasable, not a failed stream stop.
        let released = unsafe { libc::malloc_trim(0) } != 0;
        #[cfg(test)]
        TRIM_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        released
    };
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    let released = false;
    TrimReport {
        released,
        elapsed: started.elapsed(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_is_portable_and_fixes_the_thresholds() {
        // Given a build target; when selecting its default; then only glibc is tuned.
        let expected = if cfg!(all(target_os = "linux", target_env = "gnu")) {
            Policy::PeriodicThresholds
        } else {
            Policy::System
        };
        assert_eq!(Policy::default(), expected);
        assert_eq!(Policy::PeriodicThresholds.settings(), (false, true, true));
        assert_eq!(
            Policy::parse("periodic-thresholds"),
            Ok(Policy::PeriodicThresholds)
        );
    }

    /// Frames freed on worker threads must not stay resident under the default
    /// policy. Under `periodic` each worker's arena keeps its frame here.
    #[test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn frames_freed_on_worker_threads_go_back_to_the_system() {
        const CHILD: &str = "CERASTREAM_TEST_ALLOCATOR_CHILD";
        const NAME: &str =
            "memory_policy::tests::frames_freed_on_worker_threads_go_back_to_the_system";
        // `mallopt` is per process: measure in a child, away from the other tests.
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME, "--nocapture"])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        apply(Policy::default()).unwrap();
        // Given arenas that have already seen one mapped frame come and go.
        drop(std::hint::black_box(vec![1_u8; FRAME]));
        let before = resident();
        let (freed, hold) = (
            std::sync::Barrier::new(WORKERS + 1),
            std::sync::Barrier::new(WORKERS + 1),
        );
        std::thread::scope(|scope| {
            for _ in 0..WORKERS {
                scope.spawn(|| {
                    // When each live thread uses and frees a frame of its own.
                    drop(std::hint::black_box(vec![1_u8; FRAME]));
                    freed.wait();
                    hold.wait();
                });
            }
            freed.wait();
            trim_free_pages();
            // Then less than one frame stays behind, not one per thread.
            let kept = resident().saturating_sub(before);
            hold.wait();
            assert!(kept < FRAME, "{kept} bytes stayed resident");
        });
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    const FRAME: usize = 1920 * 1080 * 3 / 2;
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    const WORKERS: usize = 8;

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn resident() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|line| line.starts_with("VmRSS:"));
        let kib = line.unwrap().split_whitespace().nth(1).unwrap();
        kib.parse::<usize>().unwrap() * 1024
    }

    #[test]
    fn fixed_profiles_have_independent_effects() {
        // Given the declared matrix; when parsed; then every effect is explicit.
        for (name, policy, settings) in [
            ("system", Policy::System, (false, false, false)),
            ("periodic", Policy::Periodic, (false, false, true)),
            ("arena", Policy::Arena, (true, false, false)),
            ("thresholds", Policy::Thresholds, (false, true, false)),
            ("trim", Policy::Trim, (false, false, true)),
            ("combined", Policy::Combined, (true, true, true)),
        ] {
            assert_eq!(Policy::parse(name), Ok(policy));
            assert_eq!(policy.settings(), settings);
        }
    }

    #[test]
    fn typo_cannot_silently_select_a_different_policy() {
        // Given malformed configuration; when parsed; then startup must refuse.
        assert!(Policy::parse("combind").is_err());
    }
}

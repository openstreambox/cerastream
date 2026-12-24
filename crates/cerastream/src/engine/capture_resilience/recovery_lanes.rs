use std::collections::HashSet;
use std::time::{Duration, Instant};

use super::{Rejoin, REBIND_ATTEMPT_BUDGET};
use crate::engine::capture::source_mode::SourceModeClass;

pub(crate) const SLOW_LANE_BACKOFF_MS: [u64; 5] = [2000, 4000, 8000, 16000, 30000];
pub(crate) const SELF_CAUSED_ADD_WINDOW_MS: u64 = 3000;
pub(crate) const REPROMOTE_DWELL_MS: u64 = 3000;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RecoveryLane {
    pub fast_attempts: u32,
    pub slow_step: usize,
    pub next_due: Option<Instant>,
}

impl RecoveryLane {
    pub(crate) fn on_failed_probe(&mut self, now: Instant) {
        self.fast_attempts = self.fast_attempts.saturating_add(1);
        if self.fast_attempts >= REBIND_ATTEMPT_BUDGET {
            let delay = SLOW_LANE_BACKOFF_MS[self.slow_step.min(SLOW_LANE_BACKOFF_MS.len() - 1)];
            self.next_due = Some(now + Duration::from_millis(delay));
            self.slow_step = self.slow_step.saturating_add(1);
        }
    }

    pub(crate) fn probe_due(&self, now: Instant) -> bool {
        self.next_due.is_none_or(|due| now >= due)
    }

    /// The fast tries are used up: the lane now waits between its tries.
    pub(crate) fn is_slow(&self) -> bool {
        self.next_due.is_some()
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }
}

pub(crate) fn should_reset_on_added(now: Instant, last_self_release: Option<Instant>) -> bool {
    last_self_release.is_none_or(|released| {
        now.checked_duration_since(released)
            .is_some_and(|elapsed| elapsed >= Duration::from_millis(SELF_CAUSED_ADD_WINDOW_MS))
    })
}

pub(crate) fn dedupe_rejoins(rejoins: Vec<Rejoin>) -> Vec<Rejoin> {
    let mut seen = HashSet::new();
    rejoins
        .into_iter()
        .filter(|rejoin| seen.insert(rejoin.present_id.clone()))
        .collect()
}

pub(crate) fn repromote_due(committed_at: Instant, now: Instant) -> bool {
    now.checked_duration_since(committed_at)
        .is_some_and(|elapsed| elapsed >= Duration::from_millis(REPROMOTE_DWELL_MS))
}

#[derive(Debug, Clone)]
pub(crate) struct FailoverCandidate {
    pub id: String,
    pub is_intent: bool,
    pub is_capture: bool,
    pub is_standby: bool,
    pub class: SourceModeClass,
    pub source_fps: f64,
    pub discovery_index: usize,
}

pub(crate) fn rank_failover_candidates(candidates: &[FailoverCandidate]) -> Vec<String> {
    let mut eligible: Vec<_> = candidates
        .iter()
        .filter(|candidate| candidate.is_capture || candidate.is_standby)
        .collect();
    eligible.sort_by(|a, b| {
        let priority = |candidate: &FailoverCandidate| {
            if candidate.is_standby {
                2
            } else if candidate.is_intent {
                0
            } else {
                1
            }
        };
        priority(a)
            .cmp(&priority(b))
            .then_with(|| {
                (b.class == SourceModeClass::Native).cmp(&(a.class == SourceModeClass::Native))
            })
            .then_with(|| b.source_fps.total_cmp(&a.source_fps))
            .then_with(|| a.discovery_index.cmp(&b.discovery_index))
    });
    eligible
        .into_iter()
        .map(|candidate| candidate.id.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_lanes_five_fast_failures_then_slow_backoff_caps_at_thirty_seconds() {
        let mut lane = RecoveryLane::default();
        let mut now = Instant::now();
        for _ in 0..4 {
            assert!(lane.probe_due(now));
            lane.on_failed_probe(now);
            assert!(lane.probe_due(now));
        }
        for delay in [2000, 4000, 8000, 16000, 30000, 30000] {
            assert!(lane.probe_due(now));
            lane.on_failed_probe(now);
            assert!(!lane.probe_due(now));
            assert!(!lane.probe_due(now + Duration::from_millis(delay - 1)));
            now += Duration::from_millis(delay);
            assert!(lane.probe_due(now));
        }
        lane.reset();
        assert!(lane.probe_due(now));
        assert_eq!(lane.fast_attempts, 0);
        assert_eq!(lane.slow_step, 0);
        assert_eq!(lane.next_due, None);
    }

    #[test]
    fn recovery_lanes_add_reset_requires_a_genuine_add_outside_self_release_window() {
        let released = Instant::now();
        let now = released + Duration::from_millis(3000);
        assert!(should_reset_on_added(now, None));
        assert!(!should_reset_on_added(now, Some(now)));
        assert!(!should_reset_on_added(
            now,
            Some(released + Duration::from_millis(1))
        ));
        assert!(should_reset_on_added(now, Some(released)));
        assert!(!should_reset_on_added(
            now,
            Some(now + Duration::from_millis(1))
        ));
    }

    #[test]
    fn recovery_lanes_dedupe_rejoins_keeps_first_present_id() {
        let input = vec![
            Rejoin {
                present_id: "new".into(),
                cleared_degraded_id: Some("old".into()),
            },
            Rejoin {
                present_id: "other".into(),
                cleared_degraded_id: None,
            },
            Rejoin {
                present_id: "new".into(),
                cleared_degraded_id: None,
            },
        ];
        assert_eq!(
            dedupe_rejoins(input),
            vec![
                Rejoin {
                    present_id: "new".into(),
                    cleared_degraded_id: Some("old".into())
                },
                Rejoin {
                    present_id: "other".into(),
                    cleared_degraded_id: None
                },
            ]
        );
    }

    #[test]
    fn recovery_lanes_repromotion_requires_full_stable_dwell() {
        let earlier = Instant::now();
        let committed = earlier + Duration::from_millis(1);
        assert!(!repromote_due(committed, committed));
        assert!(!repromote_due(
            committed,
            committed + Duration::from_millis(2999)
        ));
        assert!(repromote_due(
            committed,
            committed + Duration::from_millis(3000)
        ));
        assert!(!repromote_due(committed, earlier));
    }

    fn candidate(id: &str, class: SourceModeClass, fps: f64, index: usize) -> FailoverCandidate {
        FailoverCandidate {
            id: id.into(),
            is_intent: false,
            is_capture: true,
            is_standby: false,
            class,
            source_fps: fps,
            discovery_index: index,
        }
    }

    #[test]
    fn recovery_lanes_rank_intent_native_rate_discovery_then_standby() {
        let mut intent = candidate("intent", SourceModeClass::RetimedRescaled, 15.0, 7);
        intent.is_intent = true;
        let mut synthetic = candidate("synthetic", SourceModeClass::Native, 60.0, 0);
        synthetic.is_capture = false;
        let mut network = candidate("network", SourceModeClass::Native, 60.0, 0);
        network.is_capture = false;
        let mut standby = candidate("standby", SourceModeClass::Native, 60.0, 0);
        standby.is_capture = false;
        standby.is_standby = true;
        let ranked = rank_failover_candidates(&[
            standby,
            candidate("slow", SourceModeClass::Retimed, 25.0, 4),
            candidate("native", SourceModeClass::Native, 24.0, 5),
            candidate("late", SourceModeClass::Rescaled, 30.0, 9),
            candidate("early", SourceModeClass::RetimedRescaled, 30.0, 2),
            intent,
            synthetic,
            network,
        ]);
        assert_eq!(
            ranked,
            ["intent", "native", "early", "late", "slow", "standby"]
        );
    }

    #[test]
    fn recovery_lanes_never_promotes_a_non_capture_intent_or_standby_over_a_camera() {
        let mut synthetic_intent = candidate("a", SourceModeClass::Native, 60.0, 0);
        synthetic_intent.is_capture = false;
        synthetic_intent.is_intent = true;
        let mut standby_intent = candidate("standby", SourceModeClass::Native, 60.0, 0);
        standby_intent.is_standby = true;
        standby_intent.is_intent = true;
        assert_eq!(
            rank_failover_candidates(&[
                synthetic_intent,
                standby_intent,
                candidate("camera", SourceModeClass::Retimed, 25.0, 3)
            ]),
            ["camera", "standby"]
        );
    }
}

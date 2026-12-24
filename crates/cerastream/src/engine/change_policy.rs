//! Policy half of the transactional config change (Todo 9) — the deadlines, the
//! outcome gate, the known-good store, and the delta merge.
//!
//! Deliberately PURE: no GStreamer, no engine handle, no clock. Every rule the
//! transaction in [`super::config_change`] enforces is decided here, so the FSM's
//! hard parts (what counts as success, what may be rolled back to, how long the
//! whole thing can possibly take) are unit-testable without hardware.

use std::time::Duration;

use cerastream_core::sources::UsbIdentity;
use cerastream_ipc::messages::{ChangeConfigParams, StartParams};

/// Frames a session must have produced for the frame leg of the gate to pass.
///
/// Two, not one: a single buffer can be a flush artefact of the state change. Two
/// means the pipeline produced, then produced AGAIN — it is running, not twitching.
pub(crate) const GATE_MIN_FRAMES: u64 = 2;

/// The new config reached PLAYING but never produced frames inside the gate window.
pub(crate) const REASON_GATE_TIMEOUT: &str = "gate_timeout";

/// The live session disappeared mid-transaction (a supervision teardown raced us).
pub(crate) const REASON_SESSION_VANISHED: &str = "session_vanished";

/// No config has ever satisfied the outcome gate this process lifetime, so there
/// was nothing honest to roll back TO.
pub(crate) const REASON_NO_KNOWN_GOOD: &str = "no_known_good";

pub(super) fn build_timeout() -> cerastream_ipc::error::EngineError {
    cerastream_ipc::error::EngineError::Internal("guarded build deadline exhausted".into())
}

/// Per-phase deadlines of one `change-config` attempt.
///
/// ## Where the numbers come from, and what enforces them
///
/// | phase      | ms      | enforced by                                           | dominates                                    |
/// |------------|---------|-------------------------------------------------------|----------------------------------------------|
/// | `teardown` | `5_000` | an explicit `tokio::time::timeout` added by this todo  | previously UNBOUNDED (runs up to 3× — see [`MAX_TEARDOWNS`]) |
/// | `build`    | `8_000` | one absolute deadline for a graph with verified local audio | GOP, encoder, video frame and audio waits share the budget |
/// | `connect`  | `8_000` | `SRTO_CONNTIMEO`, set per transport role               | `SRTLA_FEED_CONNECT_TIMEOUT_MS` = 6 000 ms   |
/// | `play`     | `6_000` | the PLAYING state wait in the start path               | 5 000 ms                                     |
/// | `gate`     | `3_000` | `Engine::await_gate`                                   | `DEFAULT_STALL_MS` = 3 000 ms                |
///
/// A guarded graph applies the absolute build deadline at the probe owners,
/// not as a timeout around the graph future. A native probe that has not
/// released stays with retirement. `connect` and `play` keep their internal
/// waits; `teardown` and `gate` have explicit timers around their own phases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChangeDeadlines {
    pub(crate) teardown_ms: u64,
    pub(crate) build_ms: u64,
    pub(crate) connect_ms: u64,
    pub(crate) play_ms: u64,
    pub(crate) gate_ms: u64,
}

/// Teardowns one transaction can run, worst case: the live session, the failed
/// replacement, and the failed rollback session.
///
/// THREE, not two — the third is easy to miss and it is not optional. A rollback
/// session that reached PLAYING but failed the gate is still committed; dropping
/// it without an ordered unwind would leave its bus/bitrate/audio threads running
/// and its pipeline out of NULL, so the capture device would never be released.
pub(crate) const MAX_TEARDOWNS: u64 = 3;

/// Build→connect→play→gate sequences one transaction can run: the replacement and
/// the single rollback. There is no retry loop.
pub(crate) const MAX_START_ATTEMPTS: u64 = 2;

impl super::Engine {
    /// The shipped stall limit for a connection owed a Stop reply.
    pub(crate) const STOP_REPLY_STALL_LIMIT: Duration =
        ChangeDeadlines::PRODUCTION.stop_stall_limit();
}

impl ChangeDeadlines {
    /// The shipped deadlines ⇒ WORST-CASE TRANSACTION BOUND **65 000 ms**, the
    /// number CeraUI's orchestrator sizes on.
    pub(crate) const PRODUCTION: Self = Self {
        teardown_ms: 5_000,
        build_ms: 8_000,
        connect_ms: 8_000,
        play_ms: 6_000,
        gate_ms: 3_000,
    };

    /// Upper bound on ONE start attempt: build + connect + play + gate.
    #[must_use]
    pub(crate) const fn start_bound_ms(self) -> u64 {
        self.build_ms + self.connect_ms + self.play_ms + self.gate_ms
    }

    /// Upper bound on ONE attempt: a teardown plus the start that follows it.
    #[must_use]
    pub(crate) const fn attempt_bound_ms(self) -> u64 {
        self.teardown_ms + self.start_bound_ms()
    }

    /// Upper bound on the WHOLE transaction, derived from the transaction's real
    /// shape rather than from `attempt × 2`: at most [`MAX_TEARDOWNS`] teardowns
    /// and [`MAX_START_ATTEMPTS`] starts. A concurrent change is refused rather
    /// than queued, so nothing else can extend this.
    #[must_use]
    pub(crate) const fn worst_case_bound_ms(self) -> u64 {
        MAX_TEARDOWNS * self.teardown_ms + MAX_START_ATTEMPTS * self.start_bound_ms()
    }

    pub(crate) const fn teardown(self) -> Duration {
        Duration::from_millis(self.teardown_ms)
    }

    /// How long a connection owed a Stop reply may make no write progress before
    /// the server closes it (W4): the teardown budget that Stop may take, never
    /// under 1 s, so a short budget never closes a merely slow reader.
    pub(crate) const fn stop_stall_limit(self) -> Duration {
        Duration::from_millis(if self.teardown_ms < 1_000 {
            1_000
        } else {
            self.teardown_ms
        })
    }

    pub(super) const fn build(self) -> Duration {
        Duration::from_millis(self.build_ms)
    }

    pub(crate) const fn gate(self) -> Duration {
        Duration::from_millis(self.gate_ms)
    }
}

/// What the outcome gate observes about a session.
///
/// Production and egress are counted SEPARATELY, and conflating them is the
/// defect this shape exists to prevent. `frames` is what the pipeline produced at
/// the appsink; `egress_frames` is what the transport actually delivered. A
/// replacement graph that is producing perfectly well while every link is down
/// can never reach a second successful send, so a single fused counter judged it
/// a bad capture configuration and rolled it back — a link outage is not a config
/// fault and must never trigger a rollback.
///
/// With the links UP the egress leg is a real requirement (bytes must be
/// leaving); with them DOWN there is no connected transport, so it is waived and
/// the frame leg carries the decision on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GateSample {
    pub(crate) playing: bool,
    /// Chunks the appsink handed downstream — production, link-independent.
    pub(crate) frames: u64,
    /// Chunks the transport delivered — the ADR-0009 egress-liveness counter.
    pub(crate) egress_frames: u64,
    pub(crate) links_down: bool,
}

impl GateSample {
    #[must_use]
    pub(crate) const fn frames_leg(self) -> bool {
        self.frames >= GATE_MIN_FRAMES
    }

    #[must_use]
    pub(crate) const fn egress_leg(self) -> bool {
        self.links_down || self.egress_frames >= GATE_MIN_FRAMES
    }

    #[must_use]
    pub(crate) const fn satisfied(self) -> bool {
        self.playing && self.frames_leg() && self.egress_leg()
    }
}

/// The rollback target: the last [`StartParams`] that PROVED itself, plus the
/// candidate still waiting for that proof.
///
/// In-memory and per process by design. Persisting it would make a config that
/// was good on the last boot (different cable, different camera) look proven on
/// this one — the opposite of what the gate is for.
#[derive(Debug, Default)]
pub(crate) struct KnownGood {
    candidate: Option<KnownGoodTarget>,
    confirmed: Option<KnownGoodTarget>,
}

/// Identity is captured with the proof, before a node can be reused.
#[derive(Debug, Clone)]
pub(crate) struct KnownGoodTarget {
    pub(crate) params: StartParams,
    pub(crate) input_identity: Option<UsbIdentity>,
    pub(super) bound_audio: Option<std::sync::Arc<super::mic_routes::BoundAudio>>,
}

impl KnownGood {
    /// A session was just committed; it is not proven yet.
    pub(super) fn propose(&mut self, params: StartParams, input_identity: Option<UsbIdentity>) {
        self.propose_target(KnownGoodTarget {
            params,
            input_identity,
            bound_audio: None,
        });
    }

    pub(super) fn propose_target(&mut self, target: KnownGoodTarget) {
        self.candidate = Some(target);
    }

    /// The pending candidate satisfied the gate.
    pub(crate) fn confirm_candidate(&mut self) {
        if let Some(candidate) = self.candidate.take() {
            self.confirmed = Some(candidate);
        }
    }

    /// These params satisfied the gate under direct observation.
    pub(crate) fn confirm(&mut self, target: KnownGoodTarget) {
        self.candidate = None;
        self.confirmed = Some(target);
    }

    /// Whether a candidate is still awaiting proof.
    #[must_use]
    pub(crate) fn has_candidate(&self) -> bool {
        self.candidate.is_some()
    }

    /// The proven rollback target, if any.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn confirmed(&self) -> Option<StartParams> {
        self.confirmed.as_ref().map(|target| target.params.clone())
    }

    pub(crate) fn confirmed_target(&self) -> Option<KnownGoodTarget> {
        self.confirmed.clone()
    }

    /// A proven physical relocation changes the address, not the proven config. Every
    /// unit of a model can share its `identity`, so a target on another input than
    /// `from` is another camera.
    pub(crate) fn relocate_confirmed_input(
        &mut self,
        identity: &UsbIdentity,
        from: Option<&str>,
        input_id: &str,
    ) {
        if let Some(target) = self.confirmed.as_mut() {
            let picked = target.params.input_id.as_deref();
            let other = from
                .zip(picked)
                .is_some_and(|(from, picked)| from != picked);
            if !other && target.input_identity.as_ref() == Some(identity) {
                target.params.input_id = Some(input_id.to_owned());
            }
        }
    }

    /// The picked camera is on another node now: its address moves, not the settings.
    pub(super) fn follow_input(&mut self, from: &str, to: &str) {
        for target in [&mut self.candidate, &mut self.confirmed]
            .into_iter()
            .flatten()
        {
            if target.params.input_id.as_deref() == Some(from) {
                target.params.input_id = Some(to.to_owned());
            }
        }
    }

    /// The session is gone; nothing is pending proof any more.
    pub(crate) fn forget_candidate(&mut self) {
        self.candidate = None;
    }
}

/// Merge a `change-config` delta onto the params of the live session. An absent
/// field keeps the live value; `input_id` is included, so a SOURCE change rides
/// this transaction rather than the live `switch-input` path (which cannot
/// renegotiate caps).
#[must_use]
pub(crate) fn merge_delta(base: &StartParams, delta: &ChangeConfigParams) -> StartParams {
    let mut merged = base.clone();
    if let Some(pipeline) = &delta.pipeline {
        merged.pipeline = pipeline.clone();
    }
    if delta.resolution.is_some() {
        merged.resolution = delta.resolution.clone();
    }
    if delta.framerate.is_some() {
        merged.framerate = delta.framerate;
    }
    if delta.codec.is_some() {
        merged.codec = delta.codec;
    }
    if let Some(input_id) = &delta.input_id {
        merged.input_id = input_id.clone();
    }
    if let Some(input_mode) = delta.input_mode {
        merged.input_mode = input_mode;
    }
    if let Some(composition) = &delta.composition {
        merged.composition = composition.clone();
    }
    if delta.failover_rate_policy.is_some() {
        merged.failover_rate_policy = delta.failover_rate_policy;
    }
    merged
}

#[cfg(test)]
mod stall_limit_tests {
    use super::*;

    /// W4: a connection owed a Stop reply may stall for that Stop's teardown
    /// budget, 5 s as shipped, and never for less than 1 s.
    #[test]
    fn a_stop_reply_may_stall_for_the_teardown_budget_and_never_under_one_second() {
        assert_eq!(
            crate::engine::Engine::STOP_REPLY_STALL_LIMIT,
            Duration::from_secs(5),
            "the shipped limit is the 5 s teardown budget"
        );
        let short = ChangeDeadlines {
            teardown_ms: 200,
            ..ChangeDeadlines::PRODUCTION
        };
        assert_eq!(
            short.stop_stall_limit(),
            Duration::from_secs(1),
            "a short teardown budget is floored at 1 s"
        );
    }
}

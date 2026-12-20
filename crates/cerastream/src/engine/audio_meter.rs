//! The engine-side coordinator that runs the always-on audio meter (ADR-0007,
//! Todo 21): it owns the pure [`AudioMeterHost`] + the live
//! [`MeterSidecarPipeline`], selects the idle ALSA device from the hotplug
//! registry, applies the configured capture backend across stream start/stop, and
//! turns the host's [`MeterObservation`]s into `audio-level` [`Event`]s the engine
//! publishes.
//!
//! ALSA cannot share one capture handle, so that backend retains the acknowledged
//! lease and a barrier over the whole session. PipeWire can: its sidecar stays open while
//! a PipeWire program captures concurrently, and only program-tail reporting is selected
//! once the stream reaches PLAYING. Device delivery, preference, parking, and
//! streaming attribution remain backend-independent signal-truth rules.

mod barrier;
mod demotion;
pub(super) mod mode;
pub(super) mod node_state;
mod program_report;
mod quarantine;
mod targets;

use std::collections::BTreeSet;
use std::time::Instant;

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{AudioMeterHost, MeterSidecar, MeterSidecarPipeline, StartFailure};
use cerastream_core::sources::{DeviceRegistry, DiscoveredDevice};
use cerastream_ipc::events::Event;

use self::barrier::{Barrier, Program};
use self::demotion::Live;
use self::mode::MeterMode;
use self::quarantine::{CaptureRoute, Quarantine, ReleaseHealth};
use super::meter_bridge::{drain_events, observation_to_event};
use super::meter_select::{idle_candidates, idle_devices, MeterTarget, MeterTargetKind};

/// The registry's devices, copied under its lock; a tick selects only the backends it
/// needs, after the lock is released.
pub(super) struct MeterCandidates(Vec<DiscoveredDevice>);

impl MeterCandidates {
    pub(super) fn read(registry: &DeviceRegistry) -> Self {
        Self(idle_devices(registry))
    }

    fn of(&self, backend: AudioBackend) -> Vec<MeterTarget> {
        idle_candidates(&self.0, backend)
    }
}

/// How the coordinator realizes the idle sidecar for a device. Abstracted behind a
/// trait so selection and lifecycle policy are exercised against fake devices —
/// production realizes the configured backend source followed by `level → fakesink`.
pub(crate) trait SidecarFactory {
    type Sidecar: MeterSidecar;

    /// Realize and open `device` through `backend`. A failed open hands back the
    /// sidecar it realized, when there is one, so its release is retired, never dropped.
    fn open(
        &mut self,
        backend: AudioBackend,
        device: &str,
    ) -> Result<Self::Sidecar, Option<Self::Sidecar>>;

    /// [`Self::open`] for a pinned target, whose stream must never be moved to
    /// another device. A factory whose backend cannot reroute needs no override.
    fn open_pinned(
        &mut self,
        backend: AudioBackend,
        device: &str,
    ) -> Result<Self::Sidecar, Option<Self::Sidecar>> {
        self.open(backend, device)
    }

    /// What is known of the PipeWire node `target` from answers read no earlier
    /// than `since` (the asking capture's owner window). Asked about a PipeWire
    /// capture that carries no recent signal (see [`demotion`]); a factory that
    /// cannot tell answers [`SourceNode::Unknown`], which leaves every delivery
    /// counted.
    fn pipewire_source_node(
        &mut self,
        _target: &str,
        _since: Instant,
        _now: Instant,
    ) -> SourceNode {
        SourceNode::Unknown
    }
}

/// What is known of a PipeWire capture's source node in one owner window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourceNode {
    /// Seen running: its silence is real.
    Running,
    /// Seen not running (suspended or in error): its buffers are zero-filled.
    Stopped,
    /// Nobody could tell: every delivery counts.
    Unknown,
    /// No answer yet in this window: silence waits for the first one.
    Unanswered,
}

/// The production factory: the live backend-specific gst meter sidecar.
///
/// A sidecar whose target never actually opened is refused, so no host is built
/// for it. That matters because [`AudioMeterHost::new`] declares
/// `IdleMeter`/`MeterOwner::Sidecar` on the strength of HAVING a sidecar: a closed
/// one handed through would report a device the meter never acquired as its
/// confirmed owner. The refused sidecar is handed back rather than dropped: its
/// failed PLAYING attempt may still be releasing, and only the quarantine may own
/// a release that has not finished.
#[derive(Default)]
pub(crate) struct GstSidecarFactory {
    nodes: node_state::NodeStates,
}

fn opened<S: MeterSidecar, E>(realized: Result<S, E>) -> Result<S, Option<S>> {
    let mut sidecar = realized.map_err(|_| None)?;
    if sidecar.open() {
        Ok(sidecar)
    } else {
        Err(Some(sidecar))
    }
}

impl SidecarFactory for GstSidecarFactory {
    type Sidecar = MeterSidecarPipeline;

    fn open(
        &mut self,
        backend: AudioBackend,
        device: &str,
    ) -> Result<Self::Sidecar, Option<Self::Sidecar>> {
        opened(MeterSidecarPipeline::realize_with_backend(backend, device))
    }

    fn open_pinned(
        &mut self,
        backend: AudioBackend,
        device: &str,
    ) -> Result<Self::Sidecar, Option<Self::Sidecar>> {
        opened(MeterSidecarPipeline::realize_pinned(backend, device))
    }

    fn pipewire_source_node(&mut self, target: &str, since: Instant, now: Instant) -> SourceNode {
        self.nodes.state(target, since, now)
    }
}

/// The engine's always-on audio-meter coordinator. `None` live host until a capture
/// target is selected; parked/rebuilt as devices come and go.
pub(crate) struct AudioMeter<F: SidecarFactory = GstSidecarFactory> {
    factory: F,
    backend: AudioBackend,
    live: Option<Live<F::Sidecar>>,
    /// Devices that owned the handle without ever delivering a sample. Skipped while
    /// any candidate can still deliver, so one dead card never shadows a working one.
    untriggered: BTreeSet<String>,
    /// PipeWire targets already given one fresh-proxy retry after opening without
    /// delivering. Keyed by the resolved target so a metadata refresh earns a new try.
    pipewire_retried_targets: BTreeSet<String>,
    /// When to re-arm every demotion, set only while EVERY candidate is demoted.
    retry_at: Option<Instant>,
    /// When to re-probe the operator's preferred card, set only while it is demoted
    /// and another card stands in for it (see [`demotion`]).
    preference_retry_at: Option<Instant>,
    /// Re-probes of the preferred card since it last delivered; each one that
    /// stays silent doubles the wait before the next (see [`demotion`]).
    preference_probes: u32,
    /// When the live PipeWire sidecar was first held open silent after its retry;
    /// a delivery after this instant means its source came back (see [`demotion`]).
    silent_retained_since: Option<Instant>,
    /// The device the operator picked in CeraUI's audio-source selector, which the
    /// meter should try FIRST. `None` = the picker is on Auto.
    preferred: Option<String>,
    /// The ALSA device the PROGRAM pipeline opened for this session, set while a
    /// stream owns the handle. Levels metered off the program tail belong to this
    /// card, which is not necessarily the one the idle sidecar had settled on.
    streaming_device: Option<String>,
    /// The stable identity of [`Self::streaming_device`], re-resolved each tick from
    /// the same candidate list the idle meter uses.
    streaming_identity: Option<String>,
    /// The CURRENT stream as its launch fixed it, `None` while none is in flight: its
    /// ADR-0007 §7 row, its own backend and its barrier (see [`barrier`]). Every
    /// lease-lifecycle call consults the row, so `none`/silence performs no handoff and
    /// publishes no program-tail level (see [`mode`]); every capture that cannot share
    /// the program's cards stands aside while the barrier is up.
    program: Option<Program>,
    /// Sidecars retired while their release was still outstanding, retained
    /// (never dropped) until [`AudioMeter::poll_quarantine`] confirms NULL —
    /// see [`quarantine`] for why a plain drop is unsafe here.
    quarantine: Quarantine<F::Sidecar>,
    /// The client's idle per-input meter targets; while any are set they replace
    /// the single-preference selection above (see [`targets`]).
    targets: targets::Targets<F::Sidecar>,
    /// Per-target consecutive-release-failure streaks and the backoff they
    /// trip; see [`quarantine`].
    release_health: ReleaseHealth,
    /// The end marker a program's Stop published while no idle host or roster reported:
    /// nothing else retains it, so hydration reproduces it from here. Cleared only when
    /// something newer is published, the roster changes, or a program that took the
    /// lease reaches PLAYING.
    ended: Option<Event>,
    /// Test-only: the last `audio-level` event the bridge published, cleared at a roster
    /// fence; [`Self::check_hydration`] holds hydration to it.
    #[cfg(test)]
    pub(in crate::engine) sent: Option<Event>,
}

impl<F: SidecarFactory + Default> Default for AudioMeter<F> {
    fn default() -> Self {
        Self::with_factory(AudioBackend::Alsa, F::default())
    }
}

impl AudioMeter<GstSidecarFactory> {
    pub(crate) fn with_backend(backend: AudioBackend) -> Self {
        Self::with_factory(backend, GstSidecarFactory::default())
    }
}

impl<F: SidecarFactory> AudioMeter<F> {
    pub(super) fn configured_backend(&self) -> AudioBackend {
        self.backend
    }

    fn with_factory(backend: AudioBackend, factory: F) -> Self {
        Self {
            factory,
            backend,
            live: None,
            untriggered: BTreeSet::new(),
            pipewire_retried_targets: BTreeSet::new(),
            retry_at: None,
            preference_retry_at: None,
            preference_probes: 0,
            silent_retained_since: None,
            preferred: None,
            streaming_device: None,
            streaming_identity: None,
            program: None,
            quarantine: Vec::new(),
            release_health: ReleaseHealth::new(),
            targets: targets::Targets::new(),
            ended: None,
            #[cfg(test)]
            sent: None,
        }
    }

    pub(crate) fn reconfigure_backend(&mut self, backend: AudioBackend) {
        if self.backend == backend {
            return;
        }
        self.retire_live(std::time::Instant::now());
        self.backend = backend;
        self.untriggered.clear();
        self.pipewire_retried_targets.clear();
        self.retry_at = None;
        self.preference_retry_at = None;
        self.preference_probes = 0;
        self.silent_retained_since = None;
        self.regroup_targets();
    }

    const fn uses_exclusive_lease(&self) -> bool {
        matches!(self.backend, AudioBackend::Alsa)
    }

    /// Reconcile the selected device against the registry and advance the meter one
    /// tick, returning the `audio-level` events to publish. Reselection requires an
    /// idle-stable host: ALSA is not stable mid-handoff/program-owned, while a
    /// concurrent PipeWire sidecar remains independently stable.
    /// Point the idle meter at the device the operator selected, or back to the
    /// engine's own pick when the selector is on Auto (`None`). The preference only
    /// REORDERS candidates — [`Self::reconcile`]'s delivery-confirmation still
    /// demotes it if it cannot produce audio.
    #[cfg(test)]
    pub(crate) fn preferred_device(&self) -> Option<&str> {
        self.preferred.as_deref()
    }

    pub(crate) fn set_preferred_device(&mut self, preferred: Option<String>) {
        if self.preferred == preferred {
            return;
        }
        self.preferred = preferred;
        // An explicit operator choice re-opens the question for every card: a
        // demotion earned under the previous ordering must not veto the new pick,
        // and the newly selected card has to earn its own probe window.
        self.untriggered.clear();
        self.pipewire_retried_targets.clear();
        self.retry_at = None;
        self.preference_retry_at = None;
        self.preference_probes = 0;
        self.silent_retained_since = None;
    }

    /// Move the operator's selected card to the head of the candidate list. Only
    /// the ORDER changes — `reconcile` still walks the list and skips a demoted
    /// entry, so this cannot pin the meter to a card that delivers nothing.
    fn preferred_first(&self, candidates: &mut Vec<MeterTarget>) {
        let Some(preferred) = self.preferred.as_deref() else {
            return;
        };
        match cerastream_core::sources::AlsaPcmSpec::classify(preferred) {
            cerastream_core::sources::AlsaPcmSpec::Card { .. } => {
                candidates.sort_by_key(|candidate| !self.is_preferred(candidate));
            }
            cerastream_core::sources::AlsaPcmSpec::Opaque(device) => {
                if !candidates
                    .iter()
                    .any(|candidate| candidate.device == device)
                {
                    candidates.insert(0, MeterTarget::opaque(device));
                }
            }
        }
    }

    /// Whether `candidate` is the card the operator selected, matched on the card
    /// identity like [`Self::preferred_first`].
    fn is_preferred(&self, candidate: &MeterTarget) -> bool {
        let Some(preferred) = self.preferred.as_deref() else {
            return false;
        };
        match cerastream_core::sources::AlsaPcmSpec::classify(preferred) {
            cerastream_core::sources::AlsaPcmSpec::Card { card_id, .. } => matches!(
                &candidate.kind,
                MeterTargetKind::Card { card_id: candidate_id } if candidate_id == &card_id
            ),
            cerastream_core::sources::AlsaPcmSpec::Opaque(device) => candidate.device == device,
        }
    }

    /// The ALSA device the program pipeline opened for the session that is starting,
    /// or `None` once the engine reports it gone. Levels metered off the program tail are
    /// attributed to THIS card — the idle sidecar may have settled on another one
    /// (a demoted preference, ADR-0007 §10), and mislabelling them would make CeraUI
    /// suppress the operator's own audio as a foreign-card reading.
    pub(crate) fn set_streaming_device(&mut self, device: Option<String>) {
        self.streaming_device = device;
        self.streaming_identity = None;
    }

    /// Feed one program-audio `level` sample. Ignored unless the streaming leg is the
    /// lease's confirmed owner, so a sample still in flight when a stream stops can
    /// never be published against the idle sidecar.
    ///
    /// A `none`/silence stream is refused here as well as at the lease: its tail
    /// carries a `level` tap like every other program shape, and the sample it posts
    /// is the SYNTHETIC floor of an `audiotestsrc wave=silence`. Publishing that as a
    /// streaming level is precisely the "never a real level" row of ADR-0007 §7
    /// reporting one.
    #[cfg(test)]
    pub(crate) fn note_streaming_level(
        &mut self,
        level: cerastream_core::preview::AudioLevel,
        now: Instant,
    ) -> Vec<Event> {
        self.note_program_delivery(now);
        self.publish_program_level((level, Vec::new()), None, now)
    }

    /// Whether the stream in flight (if any) hands the meter to its streaming leg.
    /// `true` with no stream at all, so the idle path is untouched by this gate.
    fn program_takes_the_lease(&self) -> bool {
        self.program
            .as_ref()
            .is_none_or(|program| program.mode.takes_the_lease())
    }

    #[cfg(test)]
    pub(crate) fn tick(&mut self, registry: &DeviceRegistry, now: Instant) -> Vec<Event> {
        let events = self.tick_with(&MeterCandidates::read(registry), now);
        self.tick_report(events, now)
    }

    /// [`Self::tick`]'s device work, over candidates already read from the registry so
    /// it runs without the registry lock. The program is reported by
    /// [`Self::tick_report`], after the Stop fence.
    pub(super) fn tick_with(&mut self, registry: &MeterCandidates, now: Instant) -> Vec<Event> {
        self.poll_quarantine(now);
        self.expire_barrier(now);
        self.drain_retiring_targets(now);
        let selected = registry.of(self.backend);
        // Targets resolve in enumeration order; only the single preference is reordered.
        let (mut candidates, targeted) = if self.targets.is_active() {
            (selected.clone(), Some(selected))
        } else {
            (selected, None)
        };
        self.preferred_first(&mut candidates);
        self.resolve_streaming_identity(&candidates);
        if !self.targets.is_active() {
            self.reconcile(&candidates, now);
        } else if self.barrier().is_none() {
            // Targets replace the single-preference sidecar, which must not share their cards.
            if let Some(live) = self.live.take() {
                self.retire_closing(live, now);
            }
        }
        let mut events = Vec::new();
        let engine_resolves_handoff = self.engine_resolves_handoff();
        if let Some(live) = self.live.as_mut() {
            live.check_pipewire_source(&mut self.factory, now);
            // The barrier's own expiry is the liveness backstop for a caller that
            // never resolves the handoff.
            if !engine_resolves_handoff {
                live.host.tick(now);
            }
            live.note_owner_window(now);
            events = drain_events(&mut live.host);
        }
        self.retire_stopped_pipewire_candidate(now);
        events.extend(self.tick_targets(registry, targeted, now));
        // A release retired this tick can finish while a bounded open blocks the
        // tick; reap it now rather than after the next tick's wait. It is judged by
        // when it reached NULL, so the blocked open neither hides nor adds delay.
        self.poll_quarantine(now);
        events
    }

    fn resolve_streaming_identity(&mut self, candidates: &[MeterTarget]) {
        let Some(device) = self.streaming_device.as_deref() else {
            self.streaming_identity = None;
            return;
        };
        let wanted = cerastream_core::sources::AlsaPcmSpec::classify(device);
        self.streaming_identity = candidates
            .iter()
            .find(|candidate| candidate.same_endpoint(wanted.device()))
            .and_then(|c| c.identity.clone());
    }

    /// The stream is starting and will open its cards through `backend`, whatever the
    /// meter uses by now. An ALSA program bars and releases every capture; a PipeWire one
    /// leaves PipeWire captures alone because the two consumers may coexist. `Err` (typed
    /// `audio.device_busy`/`audio.start_failed`) means the caller must fail the
    /// start. `Ok` events are published by the caller.
    ///
    /// The barrier is raised FIRST and on every path, including the one where the
    /// meter holds no sidecar at all: ordering the handoff means the cards are
    /// off-limits to the meter for the whole launch window, not merely closed once at
    /// the top of it.
    ///
    /// The `none`/silence row returns here immediately, having done nothing: it
    /// opens no ALSA card, so there is nothing to bar and no reason to give up
    /// a healthy idle sidecar. Driving the handoff anyway put a stream with no real
    /// audio into the streaming-owner state — the defect this gate closes.
    pub(crate) fn begin_stream(
        &mut self,
        mode: &MeterMode,
        backend: AudioBackend,
        now: Instant,
    ) -> Result<Vec<Event>, &'static str> {
        self.program = Some(Program::new(mode.clone(), backend));
        if !mode.takes_the_lease() {
            return Ok(Vec::new());
        }
        self.raise_barrier(now)?;
        if !self.uses_exclusive_lease() {
            return Ok(Vec::new());
        }
        let Some(live) = self.live.as_mut() else {
            return Ok(Vec::new());
        };
        let outcome = live.host.begin_stream_handoff(now);
        // The lease acked a release; the device layer is the one that has to agree.
        // Handing the program a card we still hold would turn our own handle into the
        // operator's `audio-device-unavailable`, so an unreleased sidecar fails the
        // start closed instead of racing it.
        let unreleased = outcome.is_ok() && live.host.holds_device();
        if unreleased {
            live.host.cancel_stream_handoff(now);
        }
        let events = drain_events(&mut live.host);
        if let Err(failure) = outcome {
            self.lower_barrier();
            return Err(failure.as_str());
        }
        if unreleased {
            self.lower_barrier();
            return Err(StartFailure::DeviceBusy.as_str());
        }
        Ok(events)
    }

    /// The program pipeline reached PLAYING (`started`) or failed to start. ALSA
    /// resolves ownership; PipeWire only selects concurrent program-tail reporting.
    pub(crate) fn confirm_stream(&mut self, started: bool, now: Instant) -> Vec<Event> {
        let metered = self.program_takes_the_lease();
        if !started {
            self.program = None;
        }
        if !metered {
            return Vec::new();
        }
        if started {
            self.confirm_barrier(now);
            // A new lifecycle: the previous Stop's marker is not this program's state.
            self.ended = None;
        } else {
            self.targets.forget_published();
        }
        if self.uses_exclusive_lease() {
            return self.with_host(|host| host.confirm_capture_started(started, now));
        }
        Vec::new()
    }

    /// A stream stop began. The barrier stays up until the engine reports the teardown
    /// finished; PipeWire immediately returns reporting to the still-open sidecar.
    pub(crate) fn stream_stopping(&mut self, now: Instant) -> Vec<Event> {
        if !self.program_takes_the_lease() {
            return Vec::new();
        }
        let owned = matches!(self.barrier(), Some(Barrier::Playing(_)));
        let prior = self.barrier_teardown(now);
        let idle = self.hand_back(owned, |host| host.on_stream_stopping(now));
        self.report_program_end(prior, idle)
    }

    /// The engine reports the program gone (see [`barrier`] for what that report
    /// verifies). The barrier drops and ALSA reacquires; PipeWire clears logical program
    /// routing without touching the sidecar.
    pub(crate) fn stream_released(&mut self, now: Instant) -> Vec<Event> {
        let metered = self.program_takes_the_lease();
        let owned = matches!(self.barrier(), Some(Barrier::Playing(_)));
        let prior = self.program.take().and_then(Program::into_last_report);
        if !metered {
            return Vec::new();
        }
        self.targets.forget_published();
        if self.targets.is_active() {
            // The sidecar must not reopen on a card a target is about to re-acquire.
            if let Some(live) = self.live.take() {
                self.retire_closing(live, now);
            }
            return self.report_program_end(prior, Vec::new());
        }
        let idle = self.hand_back(owned, |host| host.on_stream_released(now));
        self.report_program_end(prior, idle)
    }

    /// The idle host's report as a program hands the meter back. While the program
    /// `owned` the topic, reported or not, `tick_report` kept the shared idle host's
    /// observations private: they are replaced, never restored.
    fn hand_back(
        &mut self,
        owned: bool,
        lease: impl FnOnce(&mut AudioMeterHost<F::Sidecar>),
    ) -> Vec<Event> {
        if self.uses_exclusive_lease() {
            self.with_host(lease)
        } else if owned {
            self.with_host(AudioMeterHost::resume_idle_reporting)
        } else {
            Vec::new()
        }
    }

    /// The meter's current state: the playing program's report, the targets' aggregate or
    /// the live host's state, `None` when there is none. Subscribers are hydrated from
    /// [`Self::hydration`], which adds the retained end marker.
    pub(crate) fn snapshot(&self) -> Option<Event> {
        if let Some(Barrier::Playing(report)) = self.barrier() {
            return report.last.clone();
        }
        if self.live.is_none() || (self.targets.is_active() && self.barrier().is_none()) {
            return self.targets.snapshot();
        }
        self.live
            .as_ref()
            .map(|live| observation_to_event(&live.host.snapshot(), live.host.identity()))
    }

    /// What a subscriber is told on joining: the snapshot, or else the end marker a Stop
    /// published while nothing else reported, so it never keeps an ended level.
    pub(crate) fn hydration(&self) -> Option<Event> {
        self.snapshot().or_else(|| self.ended.clone())
    }

    /// Test-only: a roster fence invalidates what the roster or the idle host last
    /// reported, never a playing program's report, which a roster edit does not replace.
    #[cfg(test)]
    pub(in crate::engine) fn note_roster_fence(&mut self) {
        if !matches!(self.barrier(), Some(Barrier::Playing(_))) {
            self.sent = None;
        }
    }

    /// Test-only reader check: hydration serves what the subscribers were last sent, or
    /// nothing; while that is the retained end marker, it serves something. The one
    /// exception is ADR-0007 §8's synthesized `unavailable` of a live host that has
    /// delivered nothing yet (E3 r5 sweep row 15), which is never published.
    #[cfg(test)]
    pub(in crate::engine) fn check_hydration(&self, served: Option<&Event>) {
        let unsequenced = |event: &Event| {
            let mut value = serde_json::to_value(event).expect("an event serializes");
            value.as_object_mut().map(|fields| fields.remove("seq"));
            value
        };
        let Some(served) = served else {
            assert!(
                self.ended.is_none() || self.ended != self.sent,
                "the end marker is the last state the subscribers were sent, yet hydration serves nothing"
            );
            return;
        };
        let sent = self
            .sent
            .as_ref()
            .is_some_and(|sent| unsequenced(sent) == unsequenced(served));
        let fresh = self.live.as_ref().is_some_and(|live| {
            let marker = live.host.snapshot();
            !live.host.has_produced_level()
                && matches!(
                    marker,
                    cerastream_core::preview::MeterObservation::Unavailable { .. }
                )
                && observation_to_event(&marker, live.host.identity()) == *served
        });
        assert!(
            sent || fresh,
            "hydration serves a meter state the subscribers were not last sent: {served:?}; last sent: {:?}",
            self.sent
        );
    }

    /// The bridge published `events`: anything but the retained end marker is newer.
    /// An empty batch changes nothing.
    pub(in crate::engine) fn note_published(&mut self, events: &[Event]) {
        if events
            .iter()
            .any(|event| self.ended.as_ref() != Some(event))
        {
            self.ended = None;
        }
    }

    /// (Re)build the live host when the selected device changes, but only while the
    /// host is idle-stable. ALSA is not stable while program-owned; PipeWire remains
    /// stable because its independent sidecar keeps running concurrently.
    fn reconcile(&mut self, candidates: &[MeterTarget], now: Instant) {
        // A demotion lasts only as long as the device stays enumerated, so an
        // unplug/replug always earns a fresh probe.
        self.untriggered
            .retain(|device| candidates.iter().any(|c| &c.device == device));
        self.pipewire_retried_targets.retain(|target| {
            candidates
                .iter()
                .any(|candidate| &candidate.capture_target == target)
        });
        self.prune_release_health(candidates);
        // A program in flight owns the cards: nothing below opens, swaps or drops a
        // sidecar under it.
        if self.barred(self.backend) {
            return;
        }
        if self.retain_silent_pipewire_candidate(candidates, now) {
            return;
        }
        self.demote_untriggered_live(now);
        self.rearm_when_no_candidate_can_deliver(candidates, now);
        self.reprobe_demoted_preference(candidates, now);

        let target = candidates
            .iter()
            .find(|c| !self.untriggered.contains(&c.device));
        match (target, self.live.as_mut()) {
            (Some(t), Some(live)) if live.route.device == t.device => {
                let target_changed = self.backend == AudioBackend::Pipewire
                    && live.route.capture_target != t.capture_target;
                if target_changed {
                    self.retire_live(now);
                    self.live = self.build_live(t, now);
                    return;
                }
                // Already on the wanted device. A host that parked while the device
                // was away takes the ADR's confirmation-gated re-entry rather than
                // reporting a present device as unavailable forever.
                if live.host.is_parked() {
                    match self.backend {
                        AudioBackend::Alsa => live.host.on_device_returned(now),
                        // A PipeWire source proxy remains tied to the vanished node
                        // even after NULL -> PLAYING. Re-realize it against the fresh
                        // registry record so target-object binds the new node.
                        AudioBackend::Pipewire => {
                            self.retire_live(now);
                            self.live = self.build_live(t, now);
                        }
                    }
                }
            }
            (Some(t), Some(live)) if live.host.is_idle_stable() => {
                self.retire_live(now);
                self.live = self.build_live(t, now);
            }
            (Some(_), Some(_)) => {}
            (Some(t), None) => {
                self.live = self.build_live(t, now);
            }
            (None, Some(live)) if live.host.is_idle_stable() => {
                live.host.on_device_removed(now);
            }
            (None, _) => {}
        }
    }

    /// Realize the sidecar for `device` and wrap it in a host, opening it. On a
    /// build failure the meter stays absent (a parked meter would report a phantom
    /// device).
    fn build_live(&mut self, target: &MeterTarget, now: Instant) -> Option<Live<F::Sidecar>> {
        // A target whose own release is still quarantined, or whose release has
        // failed enough times in a row to trip the backoff, is refused a fresh
        // sidecar entirely — this is what caps a permanently-errored node's cost
        // at one outstanding pipeline instead of one more every reconcile cycle.
        if self.target_blocked(self.backend, target, now) {
            return None;
        }
        let sidecar = match self.factory.open(self.backend, &target.capture_target) {
            Ok(sidecar) => sidecar,
            Err(failed) => {
                if let Some(sidecar) = failed {
                    self.retire_sidecar(sidecar, CaptureRoute::new(self.backend, target), now);
                }
                return None;
            }
        };
        Some(Live {
            host: AudioMeterHost::new(sidecar, target.identity.clone()),
            route: CaptureRoute::new(self.backend, target),
            owning_since: None,
            node_answered: None,
            node_stopped: false,
        })
    }

    fn with_host(&mut self, f: impl FnOnce(&mut AudioMeterHost<F::Sidecar>)) -> Vec<Event> {
        match self.live.as_mut() {
            Some(live) => {
                f(&mut live.host);
                drain_events(&mut live.host)
            }
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::path::{Path, PathBuf};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    use cerastream_core::sources::{DiscoveredDevice, NullSink, PipeWireNodeIdentity};
    use cerastream_core::{config::AudioBackend, preview::AudioLevel};
    use cerastream_ipc::events::MeterOwner as WireOwner;

    use cerastream_core::preview::audio_lease::RELEASE_TIMEOUT;

    use super::barrier::LAUNCH_BARRIER_MAX;
    use super::*;

    pub(super) const TICK: Duration = Duration::from_millis(200);

    #[test]
    fn retained_pipewire_meter_recovers_delivery_and_still_releases_on_removal() {
        let t0 = Instant::now();
        let present = registry(&[("audio0", "hdmirx")], t0);
        let gone = registry(&[], t0);
        let factory = FakeFactory::default().with("hw:CARD=hdmirx", Card::RecoversAfterLongPause);
        let closes = Rc::clone(&factory.close_calls);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);
        for tick in 0..1599 {
            meter.tick(&present, t0 + TICK * tick);
        }
        assert!(meter.snapshot().as_ref().is_some_and(is_unavailable));
        let events = meter.tick(&present, t0 + TICK * 1599);
        assert_eq!(last_level(&events), Some((Some("card:hdmirx".into()), 2)));
        assert_eq!(opened.borrow().len(), 2);
        meter.tick(&gone, t0 + TICK * 1600);
        // 2, not 1: the retire-through-quarantine path (`AudioMeter::retire_live`)
        // now always attempts a real release before abandoning a sidecar, so the
        // earlier demotion-driven rebuild (the recovery retry that produced the
        // second `opened` entry above) counts a close too, on top of this
        // removal's. Before the leak fix that first rebuild dropped its sidecar
        // raw, without ever calling `close()` — exactly the bug this file fixes.
        assert_eq!(closes.get(), 2);
        assert!(meter.snapshot().as_ref().is_some_and(is_unavailable));
        meter.tick(&present, t0 + TICK * 1601);
        assert_eq!(opened.borrow().len(), 3);
    }

    #[test]
    #[ignore = "requires the private cs-silent PipeWire fixture; never use the desktop daemon"]
    fn private_pipewire_meter_keeps_one_real_proxy_over_twenty_windows() {
        use gstreamer::prelude::*;
        fn client_count() -> usize {
            let output = std::process::Command::new("pw-dump")
                .output()
                .expect("pw-dump");
            assert!(output.status.success());
            let objects: serde_json::Value =
                serde_json::from_slice(&output.stdout).expect("PipeWire JSON");
            let pid = std::process::id();
            objects
                .as_array()
                .expect("object list")
                .iter()
                .filter(|object| {
                    let owner = &object["info"]["props"]["application.process.id"];
                    object["type"] == "PipeWire:Interface:Client"
                        && (*owner == serde_json::json!(pid)
                            || *owner == serde_json::json!(pid.to_string()))
                })
                .count()
        }
        struct ObservedFactory {
            weak: Vec<gstreamer::glib::WeakRef<gstreamer::Pipeline>>,
        }
        impl SidecarFactory for ObservedFactory {
            type Sidecar = MeterSidecarPipeline;
            fn open(
                &mut self,
                backend: AudioBackend,
                target: &str,
            ) -> Result<Self::Sidecar, Option<Self::Sidecar>> {
                let sidecar = MeterSidecarPipeline::realize_open_with_backend(backend, target)
                    .expect("private PipeWire source opens");
                self.weak.push(sidecar.pipeline().downgrade());
                Ok(sidecar)
            }
        }
        assert_eq!(
            std::env::var("PIPEWIRE_REMOTE").as_deref(),
            Ok("sidecar-test")
        );
        gstreamer::init().expect("GStreamer");
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("silent", "cs-silent").with_pipewire_node(
                PipeWireNodeIdentity {
                    node_name: Some("cs-silent".into()),
                    ..Default::default()
                },
            ),
            now,
        );
        registry.flush(now);
        let mut meter =
            AudioMeter::with_factory(AudioBackend::Pipewire, ObservedFactory { weak: Vec::new() });
        for cycle in 0..20 {
            for tick in 0..75 {
                meter.tick(&registry, now + TICK * (cycle * 75 + tick));
            }
            let retained = meter
                .factory
                .weak
                .iter()
                .filter(|w| w.upgrade().is_some())
                .count();
            eprintln!(
                "C5-real cycle={} opens={} retained={retained}",
                cycle + 1,
                meter.factory.weak.len()
            );
            assert_eq!(retained, 1);
            let deadline = Instant::now() + Duration::from_secs(2);
            let expected_clients = usize::from(
                meter
                    .live
                    .as_ref()
                    .is_some_and(|live| live.host.holds_device()),
            );
            let mut clients = client_count();
            while clients != expected_clients && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
                clients = client_count();
            }
            eprintln!("C5-real clients={clients}");
            assert_eq!(
                clients, expected_clients,
                "daemon clients must match the owned open sidecar"
            );
        }
        assert!(
            meter.live.is_some(),
            "the private PipeWire sidecar remains live"
        );
        let opens = meter.factory.weak.len();
        let weak = std::mem::take(&mut meter.factory.weak);
        drop(meter);
        assert!(weak.iter().all(|w| w.upgrade().is_none()));
        assert_eq!(opens, 2, "unchanged real PipeWire proxy must stay open");
    }

    #[test]
    fn unchanged_silent_pipewire_meter_stays_open_over_twenty_cooldowns() {
        let t0 = Instant::now();
        let registry = registry(&[("audio0", "hdmirx")], t0);
        let factory = FakeFactory::default().with("hw:CARD=hdmirx", Card::NeverTriggers);
        let instances = Rc::clone(&factory.live_instances);
        let closes = Rc::clone(&factory.close_calls);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);
        let mut unavailable = false;
        for cycle in 0..20 {
            for tick in 0..75 {
                unavailable |= meter
                    .tick(&registry, t0 + TICK * (cycle * 75 + tick))
                    .iter()
                    .any(is_unavailable);
            }
            eprintln!(
                "C5 cycle={} opens={} closes={} retained={}",
                cycle + 1,
                opened.borrow().len(),
                closes.get(),
                instances.get()
            );
            assert_eq!(instances.get(), 1);
        }
        assert!(unavailable, "no samples must still report unavailable");
        assert_eq!(
            opened.borrow().len(),
            2,
            "one recovery retry, not perpetual reopen churn"
        );
        // 1, not 0: the ONE recovery retry above now attempts a real release
        // before its rebuild (`AudioMeter::retire_live`), same as the previous
        // test's updated count. Every cycle AFTER that first retry short-circuits
        // through `retain_silent_pipewire_candidate` (the single-candidate carve
        // out `pipewire_retried_targets` already covers), which is what keeps
        // this at 1 rather than growing over 20 cycles — the property this test
        // exists to pin ("an unchanged last candidate stays open") is unchanged.
        assert_eq!(
            closes.get(),
            1,
            "an unchanged last candidate stays open for delivery recovery"
        );
        drop(meter);
        assert_eq!(instances.get(), 0);
    }

    /// A sole input whose PipeWire node failed gets a fresh capture on a slow
    /// cadence: only a capture opened after the fault cleared starts the node again.
    #[test]
    fn a_stopped_sole_pipewire_source_is_reopened_slowly_until_it_runs() {
        const HDMI: &str = "hw:CARD=hdmirx";
        let t0 = Instant::now();
        let registry = registry(&[("audio0", "hdmirx")], t0);
        let factory = FakeFactory::default().with(HDMI, Card::DigitalSilence);
        let running = Rc::clone(&factory.node_running);
        running.borrow_mut().insert(HDMI.into(), false);
        let instances = Rc::clone(&factory.live_instances);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        let mut at = t0;
        let mut states = Vec::new();
        for _ in 0..300 {
            states.extend(meter.tick(&registry, at));
            assert!(instances.get() <= 1);
            at += TICK;
        }
        assert!(!states.is_empty() && states.iter().all(is_unavailable));
        // The first capture and its one retry, then one every 10 s plus a probe window.
        let failed = opened.borrow().len();
        assert!((5..=7).contains(&failed), "{failed} opens in 60 s");

        // The fault clears, but the capture that is open stays dead.
        while opened.borrow().len() == failed {
            assert!(at < t0 + Duration::from_secs(75), "never reopened");
            assert!(meter.tick(&registry, at).iter().all(is_unavailable));
            at += TICK;
        }
        running.borrow_mut().insert(HDMI.into(), true);
        let mut levels = Vec::new();
        for _ in 0..300 {
            levels.extend(meter.tick(&registry, at));
            at += TICK;
        }
        assert!(!levels.is_empty() && !levels.iter().any(is_unavailable));
        assert_eq!(opened.borrow().len(), failed + 1);
    }

    /// The answer that counts is the one of the retry's own tick: a source that runs
    /// again by then keeps the capture it has.
    #[test]
    fn a_stopped_sole_pipewire_source_that_runs_again_at_the_retry_is_not_reopened() {
        const HDMI: &str = "hw:CARD=hdmirx";
        // The tick in which each capture closed.
        let closings = |recovers: Option<u32>| {
            let t0 = Instant::now();
            let registry = registry(&[("audio0", "hdmirx")], t0);
            let factory = FakeFactory::default().with(HDMI, Card::DigitalSilence);
            let running = Rc::clone(&factory.node_running);
            running.borrow_mut().insert(HDMI.into(), false);
            let closes = Rc::clone(&factory.close_calls);
            let (mut meter, _) = meter_with_backend(factory, AudioBackend::Pipewire);
            let mut ticks = Vec::new();
            for tick in 0..200 {
                if recovers == Some(tick) {
                    running.borrow_mut().insert(HDMI.into(), true);
                }
                meter.tick(&registry, t0 + TICK * tick);
                if closes.get() > ticks.len() {
                    ticks.push(tick);
                }
            }
            ticks
        };
        // The second capture is the one fresh copy. It is retained for the slow retry.
        let stopped = closings(None);
        assert!(stopped.len() > 2, "{stopped:?}");
        for before in 0..3 {
            let recovers = stopped[1] - before;
            assert_eq!(closings(Some(recovers)), stopped[..1], "{before} before");
        }
    }

    /// Silence alone never costs a source its capture: one that runs, or whose node
    /// nothing is known about, keeps it.
    #[test]
    fn a_silent_sole_pipewire_source_that_is_not_stopped_is_never_reopened() {
        const HDMI: &str = "hw:CARD=hdmirx";
        for (node, card, opens) in [
            (Some(true), Card::DigitalSilence, 1),
            (None, Card::DigitalSilence, 1),
            // No buffer at all: the one fresh capture, then it stays open.
            (Some(true), Card::NeverTriggers, 2),
            (None, Card::NeverTriggers, 2),
        ] {
            let t0 = Instant::now();
            let registry = registry(&[("audio0", "hdmirx")], t0);
            let factory = FakeFactory::default().with(HDMI, card);
            if let Some(runs) = node {
                factory.node_running.borrow_mut().insert(HDMI.into(), runs);
            }
            let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);
            for tick in 0..600 {
                meter.tick(&registry, t0 + TICK * tick);
            }
            assert_eq!(opened.borrow().len(), opens, "node running: {node:?}");
        }
    }

    /// What a fake ALSA card hands back per poll: nothing at all, the exact
    /// zero-channel sample the board's untriggered DJI receiver produced, or a real
    /// two-channel reading.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum Card {
        NeverTriggers,
        StopsAfterFirstLevel,
        ZeroChannels,
        Producing,
        /// Delivers, but every channel peaks below the quiet floor.
        Quiet,
        /// Delivers zero-filled buffers: every channel at the `-inf` floor.
        DigitalSilence,
        /// This many levels with signal, then zero-filled buffers.
        SignalThenSilence(u32),
        /// Silent polls, signal on this one (counted from 1), then silence again.
        PulseOnPoll(u32),
        StaleAfterReopen,
        ReadyOnSecondRealization,
        RecoversAfterLongPause,
    }

    /// Which devices are open RIGHT NOW, shared with the factory that made them.
    /// The `opened` log answers "was it ever opened"; a launch race is about the
    /// instant of overlap, which only a live holder set can witness.
    pub(super) type Held = Rc<RefCell<BTreeSet<String>>>;

    pub(super) struct FakeSidecar {
        card: Card,
        open: bool,
        device: String,
        held: Held,
        open_calls: Rc<Cell<usize>>,
        close_calls: Rc<Cell<usize>>,
        level_polls: Rc<Cell<usize>>,
        reopened: bool,
        live_instances: Rc<Cell<usize>>,
        delivered_once: bool,
        signal_levels: u32,
    }

    impl MeterSidecar for FakeSidecar {
        fn open(&mut self) -> bool {
            self.open_calls.set(self.open_calls.get() + 1);
            self.open = true;
            self.reopened = true;
            self.held.borrow_mut().insert(self.device.clone());
            true
        }

        fn close(&mut self) -> bool {
            self.close_calls.set(self.close_calls.get() + 1);
            self.open = false;
            self.held.borrow_mut().remove(&self.device);
            true
        }

        fn poll_level(&mut self) -> Option<AudioLevel> {
            self.level_polls.set(self.level_polls.get() + 1);
            if !self.open {
                return None;
            }
            match self.card {
                Card::RecoversAfterLongPause if self.level_polls.get() < 1600 => None,
                Card::RecoversAfterLongPause => {
                    Some(AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]))
                }
                Card::NeverTriggers | Card::ReadyOnSecondRealization => None,
                Card::StopsAfterFirstLevel if self.delivered_once => None,
                Card::StopsAfterFirstLevel => {
                    self.delivered_once = true;
                    Some(AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]))
                }
                Card::ZeroChannels => Some(AudioLevel::new(0, Vec::new(), Vec::new())),
                Card::Producing => Some(AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0])),
                Card::Quiet => Some(AudioLevel::new(0, vec![-72.0, -73.0], vec![-66.0, -67.0])),
                Card::PulseOnPoll(poll) => {
                    self.signal_levels += 1;
                    let db = if self.signal_levels == poll {
                        -12.0
                    } else {
                        -350.0
                    };
                    Some(AudioLevel::new(0, vec![db; 2], vec![db; 2]))
                }
                Card::SignalThenSilence(levels) if self.signal_levels < levels => {
                    self.signal_levels += 1;
                    Some(AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]))
                }
                Card::DigitalSilence | Card::SignalThenSilence(_) => Some(AudioLevel::new(
                    0,
                    vec![f64::NEG_INFINITY; 2],
                    vec![f64::NEG_INFINITY; 2],
                )),
                Card::StaleAfterReopen if self.reopened => None,
                Card::StaleAfterReopen => {
                    Some(AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]))
                }
            }
        }

        fn is_open(&self) -> bool {
            self.open
        }
    }

    /// Serves a scripted card per `hw:CARD=…` string and records every open, so a
    /// test can assert both WHICH device the meter settled on and how often it
    /// rebuilt a sidecar.
    #[derive(Default)]
    pub(super) struct FakeFactory {
        cards: BTreeMap<String, Card>,
        pub(super) opened: Rc<RefCell<Vec<String>>>,
        /// Every open with the backend it went through.
        pub(super) routes: Rc<RefCell<Vec<(AudioBackend, String)>>>,
        /// The opens that asked for a stream pinned to its device.
        pub(super) pinned: Rc<RefCell<Vec<String>>>,
        pub(super) held: Held,
        pub(super) open_calls: Rc<Cell<usize>>,
        close_calls: Rc<Cell<usize>>,
        level_polls: Rc<Cell<usize>>,
        live_instances: Rc<Cell<usize>>,
        overlapping_opens: Rc<Cell<usize>>,
        /// The PipeWire node state the probe reports per capture target: `false` is a
        /// source that never started (suspended or in error). Unlisted: unknown.
        pub(super) node_running: Rc<RefCell<BTreeMap<String, bool>>>,
        /// How often the coordinator asked for a node's state.
        pub(super) node_probes: Rc<Cell<usize>>,
        /// When set, node states come through the production cache and queue,
        /// each answer arriving a delay after it was asked.
        delayed_nodes: Option<node_state::NodeStates<node_state::DelayedProbe>>,
    }

    impl FakeFactory {
        pub(super) fn with(mut self, device: &str, card: Card) -> Self {
            self.cards.insert(device.to_string(), card);
            self
        }

        /// Answer node states from [`Self::node_running`] through the production
        /// cache and queue, each answer `delay` after its query; returns the targets
        /// in the order they were queried.
        pub(super) fn with_node_delay(
            mut self,
            delay: Duration,
        ) -> (Self, Rc<RefCell<Vec<String>>>) {
            let probe = node_state::DelayedProbe::new(Rc::clone(&self.node_running), delay);
            let asked = Rc::clone(&probe.asked);
            self.delayed_nodes = Some(node_state::NodeStates::with_probe(probe));
            (self, asked)
        }
    }

    impl SidecarFactory for FakeFactory {
        type Sidecar = FakeSidecar;

        fn open(
            &mut self,
            backend: AudioBackend,
            device: &str,
        ) -> Result<FakeSidecar, Option<FakeSidecar>> {
            let configured = *self.cards.get(device).ok_or(None)?;
            let card = match configured {
                Card::ReadyOnSecondRealization
                    if self.opened.borrow().iter().any(|opened| opened == device) =>
                {
                    Card::Producing
                }
                Card::ReadyOnSecondRealization => Card::NeverTriggers,
                other => other,
            };
            if self.live_instances.get() > 0 {
                self.overlapping_opens.set(self.overlapping_opens.get() + 1);
            }
            self.live_instances.set(self.live_instances.get() + 1);
            self.opened.borrow_mut().push(device.to_string());
            self.routes.borrow_mut().push((backend, device.to_string()));
            self.held.borrow_mut().insert(device.to_string());
            Ok(FakeSidecar {
                card,
                open: true,
                device: device.to_string(),
                held: Rc::clone(&self.held),
                open_calls: Rc::clone(&self.open_calls),
                close_calls: Rc::clone(&self.close_calls),
                level_polls: Rc::clone(&self.level_polls),
                reopened: false,
                live_instances: Rc::clone(&self.live_instances),
                delivered_once: false,
                signal_levels: 0,
            })
        }

        fn open_pinned(
            &mut self,
            backend: AudioBackend,
            device: &str,
        ) -> Result<FakeSidecar, Option<FakeSidecar>> {
            self.pinned.borrow_mut().push(device.to_string());
            self.open(backend, device)
        }

        fn pipewire_source_node(
            &mut self,
            target: &str,
            since: Instant,
            now: Instant,
        ) -> SourceNode {
            self.node_probes.set(self.node_probes.get() + 1);
            if let Some(nodes) = self.delayed_nodes.as_mut() {
                return nodes.state(target, since, now);
            }
            match self.node_running.borrow().get(target) {
                Some(true) => SourceNode::Running,
                Some(false) => SourceNode::Stopped,
                None => SourceNode::Unknown,
            }
        }
    }

    impl Drop for FakeSidecar {
        fn drop(&mut self) {
            if self.open {
                self.held.borrow_mut().remove(&self.device);
            }
            self.live_instances.set(self.live_instances.get() - 1);
        }
    }

    /// A sidecar that holds a REAL file descriptor while open, so a teardown
    /// assertion can be made at the fd boundary — the thing that actually leaked on
    /// hardware — instead of on a call count. It always delivers a sample, which is
    /// what makes `has_produced_level` sticky and demotion unable to fire.
    struct FdSidecar {
        path: PathBuf,
        handle: Option<File>,
    }

    impl MeterSidecar for FdSidecar {
        fn open(&mut self) -> bool {
            self.handle = File::open(&self.path).ok();
            self.handle.is_some()
        }

        fn close(&mut self) -> bool {
            self.handle = None;
            true
        }

        fn poll_level(&mut self) -> Option<AudioLevel> {
            self.handle
                .as_ref()
                .map(|_| AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]))
        }

        fn is_open(&self) -> bool {
            self.handle.is_some()
        }
    }

    struct FdFactory {
        path: PathBuf,
    }

    impl SidecarFactory for FdFactory {
        type Sidecar = FdSidecar;

        fn open(
            &mut self,
            _backend: AudioBackend,
            _device: &str,
        ) -> Result<FdSidecar, Option<FdSidecar>> {
            let mut sidecar = FdSidecar {
                path: self.path.clone(),
                handle: None,
            };
            if sidecar.open() {
                Ok(sidecar)
            } else {
                Err(None)
            }
        }
    }

    /// A sidecar standing in for a capture node whose NULL transition never
    /// completes — the errored-PipeWire-node mechanism from the task-35 board
    /// evidence. `close`/the default `poll_release` always report the release as
    /// unresolved, so a correct coordinator must retain (never drop) this
    /// struct once opened. Holds a REAL fd, like [`FdSidecar`], so the leak this
    /// models is measurable at the same boundary the board evidence used.
    struct WedgedFdSidecar {
        path: PathBuf,
        handle: Option<File>,
        /// Where the handle goes if this struct is dropped while `handle` is
        /// still `Some` — the only way that can happen is a caller abandoning an
        /// unreleased sidecar to `Drop` instead of retiring it through
        /// `poll_release`, which is exactly the defect under test. A correct
        /// coordinator never reaches this `Drop` with a live handle, so this sink
        /// stays empty for the whole test.
        abandoned: Rc<RefCell<Vec<File>>>,
    }

    impl MeterSidecar for WedgedFdSidecar {
        fn open(&mut self) -> bool {
            self.handle = File::open(&self.path).ok();
            self.handle.is_some()
        }

        fn close(&mut self) -> bool {
            false
        }

        fn poll_level(&mut self) -> Option<AudioLevel> {
            None
        }

        fn is_open(&self) -> bool {
            self.handle.is_some()
        }
    }

    impl Drop for WedgedFdSidecar {
        fn drop(&mut self) {
            if let Some(handle) = self.handle.take() {
                self.abandoned.borrow_mut().push(handle);
            }
        }
    }

    struct WedgedFdFactory {
        path: PathBuf,
        abandoned: Rc<RefCell<Vec<File>>>,
        opened: Rc<RefCell<Vec<String>>>,
    }

    impl SidecarFactory for WedgedFdFactory {
        type Sidecar = WedgedFdSidecar;

        fn open(
            &mut self,
            _backend: AudioBackend,
            device: &str,
        ) -> Result<WedgedFdSidecar, Option<WedgedFdSidecar>> {
            self.opened.borrow_mut().push(device.to_string());
            let mut sidecar = WedgedFdSidecar {
                path: self.path.clone(),
                handle: None,
                abandoned: Rc::clone(&self.abandoned),
            };
            if sidecar.open() {
                Ok(sidecar)
            } else {
                Err(None)
            }
        }
    }

    /// The scratch file, its parent scratch dir, and the two shared sinks a
    /// [`wedged_fd_meter`] test reads: how many sidecars were ever opened, and
    /// how many handles were ever abandoned to `Drop` still held.
    type WedgedFdMeter = (
        AudioMeter<WedgedFdFactory>,
        PathBuf,
        PathBuf,
        Rc<RefCell<Vec<String>>>,
        Rc<RefCell<Vec<File>>>,
    );

    /// A meter wired to [`WedgedFdFactory`], plus the scratch file and the two
    /// shared sinks a test reads: how many sidecars were ever opened, and how
    /// many handles were ever abandoned to `Drop` still held.
    fn wedged_fd_meter(tag: &str) -> WedgedFdMeter {
        let dir = std::env::temp_dir().join(format!(
            "cerastream-meter-wedged-{tag}-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("scratch dir");
        let node = dir.join("pcm-capture");
        std::fs::write(&node, b"pcm").expect("scratch capture node");
        let node = node.canonicalize().expect("canonical scratch path");
        let opened = Rc::new(RefCell::new(Vec::new()));
        let abandoned = Rc::new(RefCell::new(Vec::new()));
        let meter = AudioMeter::with_factory(
            AudioBackend::Alsa,
            WedgedFdFactory {
                path: node.clone(),
                abandoned: Rc::clone(&abandoned),
                opened: Rc::clone(&opened),
            },
        );
        (meter, node, dir, opened, abandoned)
    }

    /// A sidecar whose release fails exactly once, then succeeds on every later
    /// poll — a target that is genuinely, if slowly, releasing rather than
    /// permanently wedged. Isolates the consecutive-failure backoff
    /// ([`quarantine::MAX_CONSECUTIVE_RELEASE_FAILURES`]) from the quarantine's
    /// own outstanding-release block: each instance is reaped from quarantine
    /// on its second poll, so by the time the next one retires, the streak
    /// counter — not a lingering quarantine entry — is the only thing that can
    /// still be blocking the target.
    struct FailsOnceThenReleases {
        polls: Cell<u32>,
    }

    impl MeterSidecar for FailsOnceThenReleases {
        fn open(&mut self) -> bool {
            true
        }

        fn close(&mut self) -> bool {
            self.poll_release()
        }

        fn poll_level(&mut self) -> Option<AudioLevel> {
            None
        }

        fn is_open(&self) -> bool {
            true
        }

        fn poll_release(&mut self) -> bool {
            let polls = self.polls.get() + 1;
            self.polls.set(polls);
            polls > 1
        }
    }

    #[derive(Default)]
    struct FailsOnceThenReleasesFactory;

    impl SidecarFactory for FailsOnceThenReleasesFactory {
        type Sidecar = FailsOnceThenReleases;

        fn open(
            &mut self,
            _backend: AudioBackend,
            _device: &str,
        ) -> Result<FailsOnceThenReleases, Option<FailsOnceThenReleases>> {
            Ok(FailsOnceThenReleases {
                polls: Cell::new(0),
            })
        }
    }

    /// The other half of the fix's brief: a target need not be permanently
    /// wedged to earn a backoff — one that fails to release cleanly
    /// [`quarantine::MAX_CONSECUTIVE_RELEASE_FAILURES`] times IN A ROW is
    /// refused a fresh sidecar for [`quarantine::RELEASE_BACKOFF_WINDOW`],
    /// exactly the "stop retrying every fixed interval forever" requirement —
    /// not merely "never grow while this one release is outstanding" (which
    /// [`an_unreleasable_capture_node_costs_a_bounded_number_of_pipelines_not_one_per_retry`]
    /// already covers).
    #[test]
    fn a_target_with_a_release_failure_streak_backs_off_and_later_recovers() {
        let mut meter: AudioMeter<FailsOnceThenReleasesFactory> =
            AudioMeter::with_factory(AudioBackend::Alsa, FailsOnceThenReleasesFactory);
        let t0 = Instant::now();
        let target = MeterTarget::opaque(DJI.to_string());

        // Each release completes on its second poll, but only after the bound a
        // blocking close would have waited: slow, not routine.
        let overran = RELEASE_TIMEOUT + TICK;
        for i in 0..3 {
            let sidecar = FailsOnceThenReleases {
                polls: Cell::new(0),
            };
            meter.retire_sidecar(
                sidecar,
                CaptureRoute::new(AudioBackend::Alsa, &target),
                t0 + TICK * i,
            );
            meter.poll_quarantine(t0 + TICK * i + overran);
        }
        assert!(
            meter.quarantine.is_empty(),
            "every quarantined instance in this test resolves on its second \
             poll, so nothing should still be outstanding here",
        );

        assert!(
            meter.target_blocked(AudioBackend::Alsa, &target, t0 + TICK * 3),
            "three consecutive release failures in a row must trip the backoff",
        );
        assert!(
            meter.target_blocked(AudioBackend::Alsa, &target, t0 + Duration::from_secs(299)),
            "and the backoff must still hold just before its window elapses",
        );
        assert!(
            !meter.target_blocked(AudioBackend::Alsa, &target, t0 + Duration::from_secs(301)),
            "but clear once the window has elapsed, so a target that recovers \
             is retried again rather than staying blocked for the process's life",
        );
    }

    /// A live pipeline's NULL transition is never done at the retire-time poll,
    /// which does not wait. One that completes within [`RELEASE_TIMEOUT`] is an
    /// ordinary release: however many swaps a card goes through, it never backs off.
    #[test]
    fn releases_that_complete_within_the_bound_never_trip_the_backoff() {
        let mut meter: AudioMeter<FailsOnceThenReleasesFactory> =
            AudioMeter::with_factory(AudioBackend::Alsa, FailsOnceThenReleasesFactory);
        let t0 = Instant::now();
        let target = MeterTarget::opaque(DJI.to_string());

        for i in 0..10 {
            let retired = t0 + TICK * (2 * i);
            meter.retire_sidecar(
                FailsOnceThenReleases {
                    polls: Cell::new(0),
                },
                CaptureRoute::new(AudioBackend::Alsa, &target),
                retired,
            );
            meter.poll_quarantine(retired + TICK);
        }

        assert!(meter.quarantine.is_empty());
        assert!(
            !meter.target_blocked(AudioBackend::Alsa, &target, t0 + TICK * 20),
            "ten timely releases in a row are not a failure streak"
        );
    }

    /// How many of this process's open fds resolve to `path` — the same evidence that
    /// proved the hardware leak (`/proc/<pid>/fd/31 -> /dev/snd/pcmC5D0c (deleted)`).
    pub(super) fn open_fd_count(path: &Path) -> usize {
        let Ok(entries) = std::fs::read_dir("/proc/self/fd") else {
            return 0;
        };
        entries
            .filter_map(Result::ok)
            .filter(|e| std::fs::read_link(e.path()).is_ok_and(|target| target == path))
            .count()
    }

    /// A scratch file standing in for the ALSA capture node, plus a meter wired to it.
    fn fd_meter(tag: &str) -> (AudioMeter<FdFactory>, PathBuf, PathBuf) {
        let dir =
            std::env::temp_dir().join(format!("cerastream-meter-fd-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("scratch dir");
        let node = dir.join("pcm-capture");
        std::fs::write(&node, b"pcm").expect("scratch capture node");
        let node = node.canonicalize().expect("canonical scratch path");
        let meter = AudioMeter::with_factory(AudioBackend::Alsa, FdFactory { path: node.clone() });
        (meter, node, dir)
    }

    fn meter(factory: FakeFactory) -> (AudioMeter<FakeFactory>, Rc<RefCell<Vec<String>>>) {
        let opened = Rc::clone(&factory.opened);
        (
            AudioMeter::with_factory(AudioBackend::Alsa, factory),
            opened,
        )
    }

    fn meter_with_backend(
        factory: FakeFactory,
        backend: AudioBackend,
    ) -> (AudioMeter<FakeFactory>, Rc<RefCell<Vec<String>>>) {
        let opened = Rc::clone(&factory.opened);
        (AudioMeter::with_factory(backend, factory), opened)
    }

    /// Two working cards; the second is the one the operator selected.
    fn two_live_cards() -> FakeFactory {
        FakeFactory::default()
            .with("hw:CARD=MINI", Card::Producing)
            .with("hw:CARD=usbaudio", Card::Producing)
    }

    fn run(
        meter: &mut AudioMeter<FakeFactory>,
        registry: &DeviceRegistry,
        t0: Instant,
    ) -> Vec<Event> {
        let mut events = Vec::new();
        for i in 0..40 {
            events.extend(meter.tick(registry, t0 + TICK * i));
        }
        events
    }

    /// A registry committing immediately (zero debounce), so a test controls
    /// enumeration ORDER through the device ids the `BTreeMap` sorts on.
    pub(super) fn registry(cards: &[(&str, &str)], now: Instant) -> DeviceRegistry {
        let mut r = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        for (id, card) in cards {
            let selection = format!("hw:CARD={card}");
            r.observe_added(
                DiscoveredDevice::audio(card, id)
                    .with_alsa_card_id(card)
                    .with_pipewire_node(PipeWireNodeIdentity {
                        node_name: Some(selection),
                        alsa_card_id: Some((*card).to_string()),
                        ..PipeWireNodeIdentity::default()
                    }),
                now,
            );
        }
        r.flush(now);
        r
    }

    fn meter_and_held(
        factory: FakeFactory,
    ) -> (AudioMeter<FakeFactory>, Rc<RefCell<Vec<String>>>, Held) {
        let held = Rc::clone(&factory.held);
        let (meter, opened) = meter(factory);
        (meter, opened, held)
    }

    const DJI: &str = "hw:CARD=DJIPocket3";
    const BLUEALSA: &str = "bluealsa:DEV=AA:BB:CC:DD:EE:FF,PROFILE=sco";

    fn device_row(device: &str) -> MeterMode {
        MeterMode::Device(device.to_string())
    }

    #[test]
    fn mode_none_does_not_release_an_idle_sidecar_to_a_synthetic_program() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));
        meter.tick(&registry, t0);

        meter
            .begin_stream(&MeterMode::ModeNone, AudioBackend::Alsa, t0 + TICK)
            .expect("mode-none needs no device handoff");

        assert!(
            held.borrow().contains(DJI),
            "none/silence must not hand the idle sidecar to synthetic program audio"
        );
    }

    /// The other half of ADR-0007 §7's `none`/silence row. A silence branch carries
    /// the SAME program-tail `level` tap every other audio shape does, so the bus
    /// loop keeps feeding the coordinator the synthetic floor of an `audiotestsrc
    /// wave=silence`. Publishing it would be the "never a real level" row reporting
    /// a level.
    #[test]
    fn mode_none_publishes_no_program_tail_level_and_never_owns_the_meter() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));
        meter.tick(&registry, t0);

        meter
            .begin_stream(&MeterMode::ModeNone, AudioBackend::Alsa, t0 + TICK)
            .expect("mode-none needs no device handoff");
        meter.confirm_stream(true, t0 + TICK * 2);

        let published = meter.note_streaming_level(
            AudioLevel::new(0, vec![-60.0, -60.0], vec![-60.0, -60.0]),
            t0 + TICK * 3,
        );
        assert!(
            published.is_empty(),
            "the synthetic silence floor must not reach the wire as a level: {published:?}"
        );
        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.is_metering()),
            "the idle sidecar stays the confirmed owner throughout a mode-none stream"
        );

        meter.stream_stopping(t0 + TICK * 4);
        meter.stream_released(t0 + TICK * 5);
        assert!(
            held.borrow().contains(DJI),
            "a mode-none stream returns nothing because it took nothing"
        );
    }

    /// The embedded row is NOT the parked one: a network source with no card of its
    /// own still hands the meter to its streaming leg, so its levels are real.
    #[test]
    fn embedded_program_audio_keeps_its_live_meter_path() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, _held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));
        meter.tick(&registry, t0);

        meter
            .begin_stream(&MeterMode::ProgramAudio, AudioBackend::Alsa, t0 + TICK)
            .expect("the embedded row still performs the handoff");
        meter.confirm_stream(true, t0 + TICK * 2);

        let published = meter.note_streaming_level(
            AudioLevel::new(0, vec![-12.0, -12.0], vec![-6.0, -6.0]),
            t0 + TICK * 3,
        );
        assert_eq!(
            streaming_levels(&published)
                .iter()
                .map(|(owner, _)| *owner)
                .collect::<Vec<_>>(),
            vec![WireOwner::Streaming],
            "an embedded program's own level must reach the wire: {published:?}"
        );
    }

    /// PipeWire multiplexes the selected device, so the idle sidecar keeps polling
    /// while the program tail is the live meter source. Both producers must be live
    /// in the same window; keeping only the sidecar or only the program would make
    /// this assertion vacuous.
    #[test]
    fn pipewire_sidecar_and_program_produce_levels_concurrently() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let factory = FakeFactory::default().with(DJI, Card::Producing);
        let held = Rc::clone(&factory.held);
        let close_calls = Rc::clone(&factory.close_calls);
        let level_polls = Rc::clone(&factory.level_polls);
        let (mut meter, _) = meter_with_backend(factory, AudioBackend::Pipewire);

        meter.tick(&registry, t0);
        let polls_before_stream = level_polls.get();
        meter
            .begin_stream(&device_row(DJI), AudioBackend::Pipewire, t0 + TICK)
            .expect("shared capture needs no exclusive handoff");
        meter.set_streaming_device(Some(DJI.to_string()));
        meter.confirm_stream(true, t0 + TICK * 2);

        let program = meter.note_streaming_level(
            AudioLevel::new(0, vec![-12.0, -13.0], vec![-6.0, -7.0]),
            t0 + TICK * 3,
        );
        meter.tick(&registry, t0 + TICK * 4);

        let program_levels = streaming_levels(&program).len();
        assert!(
            held.borrow().contains(DJI),
            "the PipeWire sidecar must stay open while the program uses the same device"
        );
        assert_eq!(
            close_calls.get(),
            0,
            "stream launch must not close the sidecar"
        );
        assert!(
            level_polls.get() > polls_before_stream,
            "the sidecar must keep producing while the program is live"
        );
        assert_eq!(
            program_levels, 1,
            "the unchanged program-tail level must be published as streaming audio"
        );
        eprintln!(
            "pipewire concurrent capture: sidecar_open=true sidecar_polls={} program_levels={program_levels} close_calls={}",
            level_polls.get(),
            close_calls.get()
        );
    }

    #[test]
    fn pipewire_stream_lifecycle_never_hands_off_or_reacquires_the_sidecar() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let factory = FakeFactory::default().with(DJI, Card::Producing);
        let held = Rc::clone(&factory.held);
        let open_calls = Rc::clone(&factory.open_calls);
        let close_calls = Rc::clone(&factory.close_calls);
        let (mut meter, _) = meter_with_backend(factory, AudioBackend::Pipewire);

        meter.tick(&registry, t0);
        meter
            .begin_stream(&device_row(DJI), AudioBackend::Pipewire, t0 + TICK)
            .expect("shared capture needs no exclusive handoff");
        meter.set_streaming_device(Some(DJI.to_string()));
        meter.confirm_stream(true, t0 + TICK * 2);
        meter.stream_stopping(t0 + TICK * 3);
        meter.set_streaming_device(None);
        meter.stream_released(t0 + TICK * 4);

        assert_eq!(
            close_calls.get(),
            0,
            "no release occurs at stream start or stop"
        );
        assert_eq!(
            open_calls.get(),
            0,
            "an unreleased sidecar is never reacquired"
        );
        assert!(
            held.borrow().contains(DJI),
            "the sidecar remains the same continuously-open consumer"
        );
    }

    #[test]
    fn pipewire_keeps_delivery_confirmed_sidecar_demotion() {
        const DEAD: &str = "hw:CARD=dead";
        const LIVE: &str = "hw:CARD=live";
        let t0 = Instant::now();
        let registry = registry(&[("a-dead", "dead"), ("b-live", "live")], t0);
        let factory = FakeFactory::default()
            .with(DEAD, Card::NeverTriggers)
            .with(LIVE, Card::Producing);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        let levels = run(&mut meter, &registry, t0);

        assert_eq!(
            last_level(&levels),
            Some((Some("card:live".to_string()), 2)),
            "PipeWire sharing does not make an untriggered node a truthful meter"
        );
        assert_eq!(
            *opened.borrow(),
            vec![DEAD.to_string(), DEAD.to_string(), LIVE.to_string()],
            "the silent candidate gets one fresh-proxy retry, then is demoted before the delivering one wins"
        );
    }

    #[test]
    fn pipewire_sidecar_opens_the_resolved_node_while_retaining_card_identity() {
        const SELECTION: &str = "hw:CARD=DJIPocket3";
        const TARGET: &str = "alsa_input.usb-DJI_Pocket3.analog-stereo";
        let now = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("DJI Pocket 3", SELECTION)
                .with_alsa_card_id("DJIPocket3")
                .with_pipewire_node(PipeWireNodeIdentity {
                    node_name: Some(TARGET.to_string()),
                    alsa_card_id: Some("DJIPocket3".to_string()),
                    ..PipeWireNodeIdentity::default()
                }),
            now,
        );
        registry.flush(now);
        let factory = FakeFactory::default().with(TARGET, Card::Producing);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        meter.tick(&registry, now);

        assert_eq!(&*opened.borrow(), &[TARGET.to_string()]);
        assert_eq!(
            meter.live.as_ref().map(|live| live.route.device.as_str()),
            Some(SELECTION),
            "reporting and preferences retain the persisted card vocabulary"
        );
    }

    #[test]
    fn pipewire_preserves_an_explicit_opaque_target_verbatim() {
        const TARGET: &str = "custom-source:studio-mic";
        let now = Instant::now();
        let registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        let factory = FakeFactory::default().with(TARGET, Card::Producing);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);
        meter.set_preferred_device(Some(TARGET.to_string()));

        meter.tick(&registry, now);

        assert_eq!(&*opened.borrow(), &[TARGET.to_string()]);
    }

    #[test]
    fn opaque_pcm_survives_hotplug_and_the_full_stream_lease_cycle() {
        use crate::audio::{AudioAction, AudioActuator};

        let t0 = Instant::now();
        let empty = registry(&[], t0);
        let changed_cards = registry(&[("a-mini", "MINI")], t0);
        let (mut meter, opened, held) = meter_and_held(
            FakeFactory::default()
                .with(BLUEALSA, Card::Producing)
                .with("hw:CARD=MINI", Card::Producing),
        );
        meter.set_preferred_device(Some(BLUEALSA.to_string()));

        meter.tick(&empty, t0);
        assert_eq!(&*held.borrow(), &BTreeSet::from([BLUEALSA.to_string()]));
        meter.tick(&changed_cards, t0 + TICK);
        assert_eq!(
            *opened.borrow(),
            vec![BLUEALSA.to_string()],
            "physical-card hotplug must not evict or reopen an opaque target"
        );

        meter
            .begin_stream(&device_row(BLUEALSA), AudioBackend::Alsa, t0 + TICK * 2)
            .expect("opaque sidecar releases");
        assert!(held.borrow().is_empty(), "program may now take the PCM");
        assert!(held.borrow_mut().insert(BLUEALSA.to_string()));
        meter.set_streaming_device(Some(BLUEALSA.to_string()));
        meter.confirm_stream(true, t0 + TICK * 2);

        let mut actuator = AudioActuator::new();
        assert_eq!(actuator.poll(false, 0), AudioAction::None);
        assert_eq!(actuator.poll(false, 1000), AudioAction::SelectSilence);
        assert_eq!(actuator.poll(false, 4000), AudioAction::RebuildDevice);
        assert_eq!(actuator.poll(true, 4500), AudioAction::None);
        assert_eq!(actuator.poll(true, 6500), AudioAction::SelectDevice);

        meter.stream_stopping(t0 + TICK * 3);
        assert!(held.borrow_mut().remove(BLUEALSA));
        meter.set_streaming_device(None);
        meter.stream_released(t0 + TICK * 4);

        assert_eq!(&*held.borrow(), &BTreeSet::from([BLUEALSA.to_string()]));
        assert_eq!(
            *opened.borrow(),
            vec![BLUEALSA.to_string()],
            "the same sidecar identity is reacquired without rebuilding the coordinator"
        );
    }

    /// The board's own failure, as a fixture. The idle meter holds the DJI receiver,
    /// the operator starts a stream that needs the same card, and the meter is ticked
    /// throughout the launch — including past the lease's 3 s acquire bound, which
    /// every real board start (4.7 s, 5.0 s measured) runs past.
    ///
    /// Pre-fix the acquire timeout fired mid-launch and reopened the sidecar, and the
    /// program's ALSA pre-flight then failed `audio-device-unavailable` against our
    /// OWN handle.
    #[test]
    fn the_launch_card_is_never_retaken_while_the_start_is_in_flight() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        meter.tick(&registry, t0);
        assert!(
            held.borrow().contains(DJI),
            "the idle meter holds the card before the launch"
        );

        meter
            .begin_stream(&device_row(DJI), AudioBackend::Alsa, t0)
            .expect("the handoff releases the card");
        assert!(
            !held.borrow().contains(DJI),
            "the handoff must release before the program opens, not race it"
        );

        for i in 1..40 {
            meter.tick(&registry, t0 + TICK * i);
            assert!(
                !held.borrow().contains(DJI),
                "the meter retook the launch's card {} ms into a start that has not resolved",
                (TICK * i).as_millis()
            );
        }
        assert_eq!(
            *opened.borrow(),
            vec![DJI.to_string()],
            "one open, taken before the launch and never repeated during it"
        );
    }

    /// The other half of the same race: a meter holding NO sidecar has nothing to
    /// release, so a bare release is a no-op and the next reconcile is free to claim
    /// the very card the launch is opening. Reachable on hardware whenever the meter
    /// has just parked or re-armed its demotions.
    #[test]
    fn a_meter_with_no_sidecar_never_claims_the_launch_card() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        meter
            .begin_stream(&device_row(DJI), AudioBackend::Alsa, t0)
            .expect("no sidecar, nothing to release");

        for i in 1..20 {
            meter.tick(&registry, t0 + TICK * i);
            assert!(
                !held.borrow().contains(DJI),
                "the meter claimed the launch's card {} ms into the start",
                (TICK * i).as_millis()
            );
        }
        assert!(opened.borrow().is_empty(), "a barred card is never opened");
    }

    #[test]
    fn a_failed_launch_returns_the_card_to_the_idle_meter() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        meter.tick(&registry, t0);
        meter
            .begin_stream(&device_row(DJI), AudioBackend::Alsa, t0)
            .expect("released");
        meter.confirm_stream(false, t0);

        assert!(
            held.borrow().contains(DJI),
            "a definitively failed launch lifts the barrier immediately"
        );
    }

    #[test]
    fn a_stopped_stream_returns_the_card_to_the_idle_meter() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        meter.tick(&registry, t0);
        meter
            .begin_stream(&device_row(DJI), AudioBackend::Alsa, t0)
            .expect("released");
        meter.set_streaming_device(Some(DJI.to_string()));
        meter.confirm_stream(true, t0);
        assert!(
            !held.borrow().contains(DJI),
            "the program owns the card for the whole session"
        );

        meter.stream_stopping(t0 + TICK);
        meter.stream_released(t0 + TICK * 2);
        assert!(
            held.borrow().contains(DJI),
            "a stopped stream gives the card back once the engine reports the program gone"
        );
    }

    /// The barrier must not outlive a caller that dies mid-launch: a permanently barred
    /// card would be a permanently dead meter.
    #[test]
    fn an_abandoned_launch_reservation_expires_and_the_meter_recovers() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        meter
            .begin_stream(&device_row(DJI), AudioBackend::Alsa, t0)
            .expect("no sidecar, nothing to release");
        let before_expiry = (t0 + LAUNCH_BARRIER_MAX)
            .checked_sub(TICK)
            .expect("the launch backstop exceeds one test tick");
        meter.tick(&registry, before_expiry);
        assert!(
            !held.borrow().contains(DJI),
            "still barred right up to the backstop"
        );

        meter.tick(&registry, t0 + LAUNCH_BARRIER_MAX);
        assert!(
            held.borrow().contains(DJI),
            "the backstop returns the card to the meter when no launch ever resolves"
        );
    }

    /// The RETURN half of the same handoff, and the residual the launch
    /// reservation never covered. A real session outlives the launch backstop, so by
    /// the time the operator stops, nothing is holding the program's card off the
    /// meter any more — and teardown (thread joins plus a GStreamer NULL transition,
    /// hundreds of ms on an SBC) is precisely the phase that runs past the lease's
    /// 1.5 s restore bound. The timer then parks the lease, the very next reconcile
    /// sees a parked host on a present, unreserved card, and the idle sidecar
    /// reopens the device the program is still closing.
    #[test]
    fn the_meter_never_retakes_the_card_while_the_program_is_still_tearing_down() {
        let t0 = Instant::now();
        let registry = registry(&[("a-dji", "DJIPocket3")], t0);
        let (mut meter, _opened, held) =
            meter_and_held(FakeFactory::default().with(DJI, Card::Producing));

        go_live(&mut meter, &registry, DJI, t0);

        // A session that lasts longer than the launch backstop — which every real
        // one does.
        let stop_at = t0 + LAUNCH_BARRIER_MAX + Duration::from_secs(5);
        let mut now = t0 + TICK;
        while now < stop_at {
            meter.tick(&registry, now);
            assert!(
                !held.borrow().contains(DJI),
                "the meter retook the card while the program was streaming from it"
            );
            now += TICK;
        }

        meter.stream_stopping(stop_at);
        for i in 1..20 {
            meter.tick(&registry, stop_at + TICK * i);
            assert!(
                !held.borrow().contains(DJI),
                "the meter reopened the card {} ms into a teardown that has not released it",
                (TICK * i).as_millis()
            );
        }

        meter.stream_released(stop_at + TICK * 20);
        assert!(
            held.borrow().contains(DJI),
            "the idle meter takes the card back once the engine reports the program gone"
        );
    }

    /// The other residual: the meter's live card and the launch's card need not be
    /// the same one. A candidate that never delivers is demoted and the meter falls
    /// back to the next card (ADR-0007 §10) — while the program still launches on the
    /// card the operator's config names. Keying the launch's timer suppression on
    /// "the live device IS the reserved device" therefore misses the whole demoted
    /// case: the lease's 3 s acquire bound fires in the middle of a start every real
    /// board start runs past (4.7 s, 5.0 s measured), reopens the fallback sidecar,
    /// and the launch's own `confirm_stream` arrives as an out-of-order transition
    /// the FSM drops. The session then never publishes a single program level — the
    /// operator watches a live stream with a dead meter.
    #[test]
    fn a_launch_from_a_demoted_card_is_still_the_one_that_resolves_the_handoff() {
        const DEAD: &str = "hw:CARD=dead";
        const SPARE: &str = "hw:CARD=spare";
        let t0 = Instant::now();
        let registry = registry(&[("a-dead", "dead"), ("b-spare", "spare")], t0);
        let (mut meter, _opened, held) = meter_and_held(
            FakeFactory::default()
                .with(DEAD, Card::NeverTriggers)
                .with(SPARE, Card::Producing),
        );

        // The first candidate owns the handle without ever delivering, so the meter
        // demotes it and settles on the spare.
        run(&mut meter, &registry, t0);
        assert!(
            held.borrow().contains(SPARE) && !held.borrow().contains(DEAD),
            "the meter falls back off the silent card"
        );

        // The program launches on the card the config names — the demoted one.
        let t1 = t0 + TICK * 40;
        meter
            .begin_stream(&device_row(DEAD), AudioBackend::Alsa, t1)
            .expect("sidecar released");
        for i in 1..25 {
            meter.tick(&registry, t1 + TICK * i);
        }
        let t2 = t1 + TICK * 25;
        meter.set_streaming_device(Some(DEAD.to_string()));
        meter.confirm_stream(true, t2);

        let events = meter.note_streaming_level(
            AudioLevel::new(0, vec![-24.0, -25.0], vec![-11.0, -12.0]),
            t2 + TICK,
        );
        assert!(
            !streaming_levels(&events).is_empty(),
            "the program's own levels must reach the operator for the whole session"
        );
    }

    /// The identity + channel count of the last real level in a batch of events.
    fn last_level(events: &[Event]) -> Option<(Option<String>, u8)> {
        events.iter().rev().find_map(|e| match e {
            Event::AudioLevel {
                source: Some(source),
                channels: Some(channels),
                ..
            } => Some((source.identity.clone(), *channels)),
            _ => None,
        })
    }

    /// Every `(owner, identity)` pair the batch published a real level for.
    fn streaming_levels(events: &[Event]) -> Vec<(WireOwner, Option<String>)> {
        events
            .iter()
            .filter_map(|e| match e {
                Event::AudioLevel {
                    source: Some(source),
                    channels: Some(_),
                    ..
                } => Some((source.owner, source.identity.clone())),
                _ => None,
            })
            .filter(|(owner, _)| *owner == WireOwner::Streaming)
            .collect()
    }

    /// Drive the coordinator through a go-live handoff onto `device`.
    fn go_live(
        meter: &mut AudioMeter<FakeFactory>,
        registry: &DeviceRegistry,
        device: &str,
        t0: Instant,
    ) {
        meter.tick(registry, t0);
        meter
            .begin_stream(&device_row(device), AudioBackend::Alsa, t0)
            .expect("sidecar released");
        meter.set_streaming_device(Some(device.to_string()));
        meter.confirm_stream(true, t0);
    }

    fn is_unavailable(event: &Event) -> bool {
        matches!(
            event,
            Event::AudioLevel {
                unavailable: Some(true),
                ..
            }
        )
    }

    /// The board bug (evidence: topup-deploy 2026-07-25 §7). Two cards are present;
    /// the FIRST-enumerated one opens but never triggers (a wireless receiver with
    /// its transmitter off) while the second delivers real audio. The meter must end
    /// up reporting the second card, not park silently on the first.
    #[test]
    fn a_first_candidate_that_never_delivers_a_sample_yields_to_one_that_does() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let (mut meter, opened) = meter(
            FakeFactory::default()
                .with("hw:CARD=MINI", Card::NeverTriggers)
                .with("hw:CARD=usbaudio", Card::Producing),
        );

        let mut levels = Vec::new();
        for i in 0..40 {
            levels.extend(meter.tick(&registry, t0 + TICK * i));
        }

        assert_eq!(
            last_level(&levels),
            Some((Some("card:usbaudio".to_string()), 2)),
            "the meter must settle on the card that actually delivers samples, got {levels:?}"
        );
        assert!(
            opened.borrow().contains(&"hw:CARD=usbaudio".to_string()),
            "the producing card was never opened: {:?}",
            opened.borrow()
        );
    }

    /// The exact wire symptom from the board: a single `Level` with zero channels,
    /// then permanent silence. A reading with no channels is not a reading — the
    /// meter must say `unavailable` instead of publishing it.
    #[test]
    fn a_card_that_never_triggers_reports_unavailable_not_a_zero_channel_level() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI")], t0);
        let (mut meter, _) = meter(FakeFactory::default().with("hw:CARD=MINI", Card::ZeroChannels));

        let mut events = Vec::new();
        for i in 0..40 {
            events.extend(meter.tick(&registry, t0 + TICK * i));
        }

        assert!(
            !events.iter().any(|e| matches!(
                e,
                Event::AudioLevel {
                    channels: Some(0),
                    ..
                }
            )),
            "a zero-channel level is never a real reading, got {events:?}"
        );
        assert!(
            events.iter().any(is_unavailable),
            "a card that never delivers must be reported unavailable, got {events:?}"
        );
    }

    /// The live-board scheduling failure after the source had already proved itself:
    /// the PipeWire proxy remains connected/open but stops receiving process callbacks.
    /// A one-time delivery must not exempt that proxy from every future delivery window.
    #[test]
    fn a_pipewire_proxy_that_delivered_then_lost_scheduling_is_retried_and_parked_honestly() {
        let t0 = Instant::now();
        let registry = registry(&[("a-hdmi", "hdmirx")], t0);
        let factory = FakeFactory::default().with("hw:CARD=hdmirx", Card::StopsAfterFirstLevel);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        // Given a connected proxy that delivers once and then receives no callbacks.
        // When the coordinator advances beyond both delivery-confirmation windows.
        let events = run(&mut meter, &registry, t0);

        // Then it performs exactly one fresh-proxy retry and states unavailability.
        assert_eq!(
            *opened.borrow(),
            vec!["hw:CARD=hdmirx".to_string(), "hw:CARD=hdmirx".to_string()],
            "a once-working proxy that stops callbacks still receives exactly one fresh-proxy retry"
        );
        assert!(
            events.iter().any(is_unavailable),
            "two connected proxies that stop delivering must park honestly, got {events:?}"
        );
    }

    /// A sole PipeWire candidate whose capture carries only digital silence, with
    /// its node reported as `running` (`true`) or never started (`false`).
    fn silent_pipewire_source(running: bool) -> (AudioMeter<FakeFactory>, FakeFactory) {
        let factory = FakeFactory::default().with("hw:CARD=hdmirx", Card::DigitalSilence);
        factory
            .node_running
            .borrow_mut()
            .insert("hw:CARD=hdmirx".to_string(), running);
        let handles = FakeFactory {
            opened: Rc::clone(&factory.opened),
            node_running: Rc::clone(&factory.node_running),
            node_probes: Rc::clone(&factory.node_probes),
            ..FakeFactory::default()
        };
        let (meter, _) = meter_with_backend(factory, AudioBackend::Pipewire);
        (meter, handles)
    }

    fn is_level(event: &Event) -> bool {
        matches!(
            event,
            Event::AudioLevel {
                channels: Some(1..),
                ..
            }
        )
    }

    fn tick_for(
        meter: &mut AudioMeter<FakeFactory>,
        registry: &DeviceRegistry,
        from: u32,
        ticks: u32,
        t0: Instant,
    ) -> Vec<Event> {
        (from..from + ticks)
            .flat_map(|i| meter.tick(registry, t0 + TICK * i))
            .collect()
    }

    /// The field fault behind a meter that stays silently linked to a dead node: the
    /// selected source fails to start (its ALSA PCM refuses the negotiated format,
    /// the node is left suspended), yet the meter's stream, clocked by the
    /// `pipewire.dummy` driver, keeps receiving zero-filled buffers. Those are not
    /// samples from the source. The meter must say `unavailable`, not publish an
    /// endless silent level that the client cannot tell from a quiet input.
    #[test]
    fn a_pipewire_source_that_never_started_reads_unavailable_not_silence() {
        let t0 = Instant::now();
        let registry = registry(&[("a-hdmi", "hdmirx")], t0);
        let (mut meter, handles) = silent_pipewire_source(false);

        let events = tick_for(&mut meter, &registry, 0, 60, t0);

        let parked = events
            .iter()
            .rposition(is_unavailable)
            .unwrap_or_else(|| panic!("a stopped source must read unavailable, got {events:?}"));
        assert!(
            !events[parked..].iter().any(is_level),
            "no silent level may follow the unavailable marker, got {:?}",
            &events[parked..]
        );
        assert_eq!(
            *handles.opened.borrow(),
            vec!["hw:CARD=hdmirx".to_string(), "hw:CARD=hdmirx".to_string()],
            "a stopped source still earns exactly one fresh-proxy retry, then stays open"
        );
    }

    /// The source starts after all (its producer released the device, the operator
    /// fixed the format): the retained capture's buffers are real again and the
    /// meter resumes without a reopen.
    #[test]
    fn a_stopped_pipewire_source_that_starts_resumes_metering() {
        let t0 = Instant::now();
        let registry = registry(&[("a-hdmi", "hdmirx")], t0);
        let (mut meter, handles) = silent_pipewire_source(false);
        let parked = tick_for(&mut meter, &registry, 0, 60, t0);
        assert!(parked.iter().any(is_unavailable), "got {parked:?}");

        handles
            .node_running
            .borrow_mut()
            .insert("hw:CARD=hdmirx".to_string(), true);
        let resumed = tick_for(&mut meter, &registry, 60, 75, t0);

        assert!(
            resumed.last().is_some_and(is_level),
            "a source that started meters again, got {resumed:?}"
        );
        assert_eq!(
            handles.opened.borrow().len(),
            2,
            "resumed on the retained capture"
        );
    }

    /// Digital silence from a running source (an HDMI input with nothing playing) is
    /// a real reading: it stays a level on the one capture.
    #[test]
    fn a_running_pipewire_source_that_is_silent_keeps_its_level() {
        let t0 = Instant::now();
        let registry = registry(&[("a-hdmi", "hdmirx")], t0);
        let (mut meter, handles) = silent_pipewire_source(true);

        let events = tick_for(&mut meter, &registry, 0, 60, t0);

        assert!(!events.iter().any(is_unavailable), "got {events:?}");
        assert!(events.last().is_some_and(is_level), "got {events:?}");
        assert_eq!(handles.opened.borrow().len(), 1);
        assert!(
            handles.node_probes.get() > 0,
            "a silent capture checks its node"
        );
    }

    /// A capture carrying signal proves its source runs: past its first tick, before
    /// any sample, the node is never queried again.
    #[test]
    fn a_pipewire_capture_carrying_signal_stops_querying_its_node() {
        let t0 = Instant::now();
        let registry = registry(&[("a-hdmi", "hdmirx")], t0);
        let factory = FakeFactory::default().with("hw:CARD=hdmirx", Card::Producing);
        let probes = Rc::clone(&factory.node_probes);
        let (mut meter, _) = meter_with_backend(factory, AudioBackend::Pipewire);

        let events = tick_for(&mut meter, &registry, 0, 60, t0);

        assert!(events.last().is_some_and(is_level), "got {events:?}");
        assert_eq!(
            probes.get(),
            1,
            "asked once, on the tick before the first sample"
        );
    }

    /// ADR-0007 §5: a reselection may only land in the idle-stable window. A silent
    /// first candidate must NOT be swapped out from under a live stream — the
    /// program pipeline owns the ALSA handle there, and rebuilding a sidecar would
    /// double-open it.
    #[test]
    fn a_silent_candidate_is_never_swapped_while_the_stream_owns_the_device() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let (mut meter, opened) = meter(
            FakeFactory::default()
                .with("hw:CARD=MINI", Card::NeverTriggers)
                .with("hw:CARD=usbaudio", Card::Producing),
        );

        meter.tick(&registry, t0);
        meter
            .begin_stream(&device_row("hw:CARD=MINI"), AudioBackend::Alsa, t0)
            .expect("sidecar released");
        meter.confirm_stream(true, t0);

        for i in 1..40 {
            meter.tick(&registry, t0 + TICK * i);
        }

        assert_eq!(
            *opened.borrow(),
            vec!["hw:CARD=MINI".to_string()],
            "no sidecar may be built while the program pipeline owns the device"
        );
    }

    /// Wave-H drill (Todos 40/41): the working card is unplugged and replugged. The
    /// meter reports `unavailable` while it is gone and resumes real levels on its
    /// return, without an operator action.
    #[test]
    fn a_replugged_card_resumes_metering() {
        let t0 = Instant::now();
        let present = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let unplugged = registry(&[("a-mini", "MINI")], t0);
        let (mut meter, _) = meter(
            FakeFactory::default()
                .with("hw:CARD=MINI", Card::NeverTriggers)
                .with("hw:CARD=usbaudio", Card::Producing),
        );

        for i in 0..40 {
            meter.tick(&present, t0 + TICK * i);
        }
        let mut gone = Vec::new();
        for i in 40..60 {
            gone.extend(meter.tick(&unplugged, t0 + TICK * i));
        }
        assert!(
            gone.iter().any(is_unavailable),
            "unplugging the metered card must report unavailable, got {gone:?}"
        );

        let mut back = Vec::new();
        for i in 60..100 {
            back.extend(meter.tick(&present, t0 + TICK * i));
        }
        assert_eq!(
            last_level(&back),
            Some((Some("card:usbaudio".to_string()), 2)),
            "the meter must resume on the replugged card, got {back:?}"
        );
    }

    /// The board bug this change fixes (live QA, 2026-07-25): the operator selected
    /// the RØDE in the audio-source picker, both cards were healthy, and the meter
    /// still reported the DJI because it enumerates first. Enumeration order must
    /// not outrank an explicit operator choice.
    #[test]
    fn the_operator_selected_card_is_metered_over_an_earlier_enumerated_one() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);

        let (mut auto, _) = meter(two_live_cards());
        assert_eq!(
            last_level(&run(&mut auto, &registry, t0)),
            Some((Some("card:MINI".to_string()), 2)),
            "baseline: with the picker on Auto the engine keeps its enumeration-order pick"
        );

        let (mut picked, opened) = meter(two_live_cards());
        picked.set_preferred_device(Some("hw:CARD=usbaudio".to_string()));
        let levels = run(&mut picked, &registry, t0);

        assert_eq!(
            last_level(&levels),
            Some((Some("card:usbaudio".to_string()), 2)),
            "the meter must follow the operator's audio-source selection, got {levels:?}"
        );
        assert_eq!(
            *opened.borrow(),
            vec!["hw:CARD=usbaudio".to_string()],
            "the selected card is opened directly — the unselected one is never probed"
        );
    }

    /// PR #71's contract survives the preference: a selected card that opens but
    /// never clocks a sample is STILL demoted, so an operator who picks a
    /// powered-off receiver gets a working meter rather than a permanently dead one.
    #[test]
    fn an_operator_selected_card_that_never_delivers_is_still_demoted() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let (mut meter, _) = meter(
            FakeFactory::default()
                .with("hw:CARD=MINI", Card::NeverTriggers)
                .with("hw:CARD=usbaudio", Card::Producing),
        );
        meter.set_preferred_device(Some("hw:CARD=MINI".to_string()));

        let levels = run(&mut meter, &registry, t0);

        assert_eq!(
            last_level(&levels),
            Some((Some("card:usbaudio".to_string()), 2)),
            "a preference is not a pin — a card that cannot deliver must still yield, got {levels:?}"
        );
    }

    /// Returning the picker to Auto hands selection back to the engine, and a
    /// preference naming a card that is not present is simply inert.
    #[test]
    fn clearing_or_missing_a_preference_falls_back_to_the_engines_own_pick() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);

        let (mut cleared, _) = meter(two_live_cards());
        cleared.set_preferred_device(Some("hw:CARD=usbaudio".to_string()));
        run(&mut cleared, &registry, t0);
        cleared.set_preferred_device(None);
        assert_eq!(
            last_level(&run(&mut cleared, &registry, t0 + TICK * 40)),
            Some((Some("card:MINI".to_string()), 2)),
            "Auto must restore the engine's own delivery-based pick"
        );

        let (mut absent, _) = meter(two_live_cards());
        absent.set_preferred_device(Some("hw:CARD=ghost".to_string()));
        assert_eq!(
            last_level(&run(&mut absent, &registry, t0)),
            Some((Some("card:MINI".to_string()), 2)),
            "a preference for an unplugged card must not silence the meter"
        );
    }

    /// CeraUI resolves the selector to `hw:CARD=<id>`, but the same card is spelled
    /// several ways in ALSA. Matching keys on the card identity, never the literal.
    #[test]
    fn a_preference_matches_the_card_identity_not_the_literal_device_string() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);

        for spelling in ["usbaudio", "plughw:CARD=usbaudio", "hw:CARD=usbaudio,DEV=0"] {
            let (mut meter, _) = meter(two_live_cards());
            meter.set_preferred_device(Some(spelling.to_string()));
            assert_eq!(
                last_level(&run(&mut meter, &registry, t0)),
                Some((Some("card:usbaudio".to_string()), 2)),
                "{spelling:?} names the same card as hw:CARD=usbaudio"
            );
        }
    }

    /// FU-41-A (30-min RØDE soak, 2026-07-26): the coordinator published NOTHING on
    /// `audio-level` for a whole live session — the lease routed the streaming leg
    /// but nothing ever fed it, so the operator lost level monitoring for exactly the
    /// period it matters. Program-tail samples must reach the wire as real levels.
    #[test]
    fn program_audio_levels_are_published_throughout_a_live_session() {
        let t0 = Instant::now();
        let registry = registry(&[("b-usb", "usbaudio")], t0);
        let (mut meter, _) =
            meter(FakeFactory::default().with("hw:CARD=usbaudio", Card::Producing));
        go_live(&mut meter, &registry, "hw:CARD=usbaudio", t0);

        let mut published = Vec::new();
        for i in 1..40 {
            let now = t0 + TICK * i;
            published.extend(meter.note_streaming_level(
                AudioLevel::new(0, vec![-18.0, -20.0], vec![-9.0, -11.0]),
                now,
            ));
            published.extend(meter.tick(&registry, now));
        }

        let levels = streaming_levels(&published);
        assert!(
            levels.len() >= 30,
            "the meter must publish streaming levels for the whole session, got {} in {published:?}",
            levels.len()
        );
        assert!(
            !published.iter().any(is_unavailable),
            "a delivering program leg must never report a gap, got {published:?}"
        );
    }

    /// The published level must name the card the PROGRAM opened. CeraUI drops a
    /// level whose identity is not the operator's selected card (its foreign-card
    /// gate), so mislabelling a streaming level as the sidecar's card would suppress
    /// the operator's own audio on a board where the two differ.
    #[test]
    fn a_streaming_level_names_the_card_the_program_opened() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let (mut meter, _) = meter(two_live_cards());
        // The idle sidecar settles on MINI (enumeration order, picker on Auto) while
        // the program is started against the OTHER card.
        go_live(&mut meter, &registry, "plughw:CARD=usbaudio,DEV=0", t0);

        let mut published = Vec::new();
        for i in 1..10 {
            let now = t0 + TICK * i;
            published.extend(meter.tick(&registry, now));
            published.extend(
                meter.note_streaming_level(AudioLevel::new(0, vec![-12.0], vec![-6.0]), now),
            );
        }

        assert_eq!(
            streaming_levels(&published).last(),
            Some(&(WireOwner::Streaming, Some("card:usbaudio".to_string()))),
            "a streaming level names the program's card, not the idle sidecar's, got {published:?}"
        );
    }

    /// Releasing the device clears the program attribution, so the next idle level
    /// cannot inherit a stale streaming identity.
    #[test]
    fn releasing_the_stream_clears_the_program_attribution() {
        let t0 = Instant::now();
        let registry = registry(&[("b-usb", "usbaudio")], t0);
        let (mut meter, _) =
            meter(FakeFactory::default().with("hw:CARD=usbaudio", Card::Producing));
        go_live(&mut meter, &registry, "hw:CARD=usbaudio", t0);
        meter.stream_stopping(t0);
        meter.set_streaming_device(None);
        meter.stream_released(t0);

        let levels = run(&mut meter, &registry, t0 + TICK);
        assert_eq!(
            last_level(&levels),
            Some((Some("card:usbaudio".to_string()), 2)),
            "the idle sidecar resumes on its own card, got {levels:?}"
        );
        assert!(
            streaming_levels(&levels).is_empty(),
            "no level is attributed to the streaming leg once it released, got {levels:?}"
        );
    }

    /// ADR-0007 §5 again: the preference is a selection policy above the lease, so a
    /// selection made mid-stream may not rebuild a sidecar while the program
    /// pipeline owns the ALSA handle.
    #[test]
    fn a_preference_set_mid_stream_never_reopens_the_device() {
        let t0 = Instant::now();
        let registry = registry(&[("a-mini", "MINI"), ("b-usb", "usbaudio")], t0);
        let (mut meter, opened) = meter(two_live_cards());

        meter.tick(&registry, t0);
        meter
            .begin_stream(&device_row("hw:CARD=MINI"), AudioBackend::Alsa, t0)
            .expect("sidecar released");
        meter.confirm_stream(true, t0);
        meter.set_preferred_device(Some("hw:CARD=usbaudio".to_string()));

        for i in 1..40 {
            meter.tick(&registry, t0 + TICK * i);
        }

        assert_eq!(
            *opened.borrow(),
            vec!["hw:CARD=MINI".to_string()],
            "no sidecar may be built while the program pipeline owns the device"
        );
    }

    /// The hardware leak (F16), asserted at the fd boundary: a card that DELIVERED
    /// audio and was then unplugged must not leave its capture handle open.
    ///
    /// Delivery matters — it is what made this leak invisible. `has_produced_level`
    /// is sticky, so the delivery-confirmation demotion that would eventually drop a
    /// dead sidecar can never fire for a card that once worked. On the board the
    /// handle survived three re-enumerations: `fd/31 -> /dev/snd/pcmC5D0c (deleted)`,
    /// inode 844, while the live recreated node was inode 930.
    #[test]
    fn a_vanished_card_that_had_delivered_audio_closes_its_capture_fd() {
        let (mut meter, node, dir) = fd_meter("vanish");
        let t0 = Instant::now();

        let present = registry(&[("audio0", "DJIPocket3")], t0);
        meter.tick(&present, t0);
        meter.tick(&present, t0 + TICK);

        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.has_produced_level()),
            "the card must have delivered a sample, or the leak condition is not modelled",
        );
        assert_eq!(
            open_fd_count(&node),
            1,
            "the idle sidecar holds exactly one capture fd while metering",
        );

        let gone = registry(&[], t0 + TICK * 2);
        meter.tick(&gone, t0 + TICK * 2);

        assert_eq!(
            open_fd_count(&node),
            0,
            "the capture fd must be CLOSED once the device is gone, not pinned for the \
             life of the process",
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The other half of the fix: the meter re-acquires the card when it comes back,
    /// so the reconnected device is metered again instead of reporting a dead handle
    /// as healthy (the mechanism behind the `Meter unavailable` symptom, F14).
    #[test]
    fn a_returning_card_reopens_the_capture_fd() {
        let (mut meter, node, dir) = fd_meter("return");
        let t0 = Instant::now();

        let present = registry(&[("audio0", "DJIPocket3")], t0);
        meter.tick(&present, t0);
        meter.tick(&present, t0 + TICK);
        assert_eq!(open_fd_count(&node), 1, "metering the card");

        let gone = registry(&[], t0 + TICK * 2);
        meter.tick(&gone, t0 + TICK * 2);
        assert_eq!(open_fd_count(&node), 0, "released while absent");

        // Re-enumerated under the same ALSA card id, exactly as the board saw it.
        let back = registry(&[("audio0", "DJIPocket3")], t0 + TICK * 3);
        meter.tick(&back, t0 + TICK * 3);

        assert_eq!(
            open_fd_count(&node),
            1,
            "the returning card is re-opened, so the meter comes back to life",
        );
        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.is_metering()),
            "and the lease is metering again, not parked on a dead handle",
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The task-35 follow-up defect, reproduced host-side: a capture node whose
    /// release never completes (the errored-HDMI-RX-via-PipeWire mechanism, but
    /// modelled generically — nothing here is HDMI- or PipeWire-specific) must
    /// cost a BOUNDED number of pipelines, not one more every demotion/retry
    /// cycle forever. Pre-fix, `reconcile` retired a stuck sidecar by dropping
    /// it outright: every ~(`SILENT_PROBE_WINDOW` + `SILENT_RETRY_WINDOW`) ≈ 12 s
    /// cycle abandoned one handle (`abandoned` growing) and opened a fresh one
    /// (`opened` growing) — unboundedly, for as long as the process ran. Driven
    /// for 300 ticks (five such cycles) this test proves the fixed coordinator
    /// opens exactly one sidecar for the whole run and abandons none: the
    /// unresolved release is quarantined and retried forever within, never
    /// dropped, and no second sidecar is ever opened against the same target.
    #[test]
    fn an_unreleasable_capture_node_costs_a_bounded_number_of_pipelines_not_one_per_retry() {
        let (mut meter, _node, dir, opened, abandoned) = wedged_fd_meter("bounded");
        let t0 = Instant::now();
        let present = registry(&[("audio0", "WEDGED")], t0);

        for i in 0..300 {
            meter.tick(&present, t0 + TICK * i);
        }

        assert_eq!(
            *opened.borrow(),
            vec!["hw:CARD=WEDGED".to_string()],
            "five retry cycles' worth of ticks must not open a second sidecar \
             against a target whose own release is still unresolved",
        );
        assert!(
            abandoned.borrow().is_empty(),
            "no handle may be dropped while its release has not completed — \
             found {} abandoned across five retry cycles",
            abandoned.borrow().len(),
        );
        assert_eq!(
            meter.quarantine.len(),
            1,
            "the one outstanding release stays tracked, not forgotten",
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_returning_pipewire_node_rebuilds_the_sidecar_instead_of_reusing_its_stale_proxy() {
        let t0 = Instant::now();
        let present = registry(&[("audio0", "DJIPocket3")], t0);
        let factory = FakeFactory::default().with(DJI, Card::StaleAfterReopen);
        let overlapping_opens = Rc::clone(&factory.overlapping_opens);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        meter.tick(&present, t0);
        meter.tick(&present, t0 + TICK);
        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.has_produced_level()),
            "the first realized PipeWire proxy delivers"
        );

        let gone = registry(&[], t0 + TICK * 2);
        meter.tick(&gone, t0 + TICK * 2);
        let back = registry(&[("audio0", "DJIPocket3")], t0 + TICK * 3);
        meter.tick(&back, t0 + TICK * 3);
        meter.tick(&back, t0 + TICK * 4);

        assert_eq!(
            &*opened.borrow(),
            &[DJI.to_string(), DJI.to_string()],
            "a re-enumerated PipeWire node needs a fresh source proxy"
        );
        assert_eq!(
            overlapping_opens.get(),
            0,
            "the vanished proxy must be dropped before its replacement is realized"
        );
        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.has_produced_level()),
            "the rebuilt sidecar resumes delivery"
        );
    }

    #[test]
    fn a_pipewire_metadata_refresh_rebuilds_a_changed_capture_target() {
        const TARGET: &str = "alsa_input.usb-DJI_MIC_MINI.analog-stereo";
        let t0 = Instant::now();
        let mut registry = DeviceRegistry::with_debounce(Duration::ZERO, Arc::new(NullSink));
        registry.observe_added(
            DiscoveredDevice::audio("DJI MIC MINI", "audio0")
                .with_alsa_card_id("DJIPocket3")
                .with_pipewire_node(PipeWireNodeIdentity {
                    object_serial: Some("71".to_string()),
                    alsa_card_id: Some("DJIPocket3".to_string()),
                    ..PipeWireNodeIdentity::default()
                }),
            t0,
        );
        registry.flush(t0);
        let factory = FakeFactory::default()
            .with("71", Card::NeverTriggers)
            .with(TARGET, Card::Producing);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);
        meter.tick(&registry, t0);

        registry.observe_added(
            DiscoveredDevice::audio("DJI MIC MINI", "audio0")
                .with_alsa_card_id("DJIPocket3")
                .with_pipewire_node(PipeWireNodeIdentity {
                    node_name: Some(TARGET.to_string()),
                    object_serial: Some("72".to_string()),
                    alsa_card_id: Some("DJIPocket3".to_string()),
                    ..PipeWireNodeIdentity::default()
                }),
            t0 + TICK,
        );
        registry.flush(t0 + TICK);
        meter.tick(&registry, t0 + TICK);

        assert_eq!(
            &*opened.borrow(),
            &["71".to_string(), TARGET.to_string()],
            "a silent metadata refresh must replace the proxy when its resolved target changes"
        );
        assert!(
            meter
                .live
                .as_ref()
                .is_some_and(|live| live.host.has_produced_level()),
            "the replacement target delivers without a process restart"
        );
    }

    #[test]
    fn pipewire_retries_one_fresh_realization_before_demoting_a_returned_target() {
        let t0 = Instant::now();
        let registry = registry(&[("audio0", "DJIPocket3")], t0);
        let factory = FakeFactory::default().with(DJI, Card::ReadyOnSecondRealization);
        let (mut meter, opened) = meter_with_backend(factory, AudioBackend::Pipewire);

        let levels = run(&mut meter, &registry, t0);

        assert_eq!(
            &*opened.borrow(),
            &[DJI.to_string(), DJI.to_string()],
            "the first delivery timeout retries a fresh PipeWire proxy"
        );
        assert_eq!(
            last_level(&levels),
            Some((Some("card:DJIPocket3".to_string()), 2)),
            "the second realization recovers before the normal demotion cooldown"
        );
    }
}

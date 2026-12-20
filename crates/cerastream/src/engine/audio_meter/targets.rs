//! Idle metering of every local input a client names (todo 11, ADR-0007 §14).
//!
//! `set-meter-targets` replaces the single-preference selection with a pinned list:
//! one capture per distinct device and backend, each reporting its own state under
//! the `input_id`s it serves and never another card's level. The coordinator above
//! still owns the program-tail meter of a live session.
//!
//! A capture that cannot share its card with the program (an ALSA capture, or any
//! capture under an ALSA program) is released at the launch barrier and re-acquired
//! only once the engine reports the program gone (see [`super::barrier`]); a PipeWire
//! capture under a PipeWire program keeps running beside it. While a lease-taking
//! session is in flight the program owns the `audio-level` topic, so no idle state is
//! published; a session without audio opens no card and changes nothing here.

use std::time::Instant;

use cerastream_core::config::AudioBackend;
use cerastream_core::preview::{AudioMeterHost, MeterObservation, MeterOwner, MeterSidecar};
use cerastream_core::sources::AlsaPcmSpec;
use cerastream_ipc::constants::AUDIO_SILENCE_INPUT_ID;
use cerastream_ipc::events::{
    AudioInputLevel, AudioInputMeterState, Event, MeterInputState, MeterOwner as WireOwner,
    MeterUnavailableReason, AUDIO_LEVEL_FLOOR_DB,
};
use cerastream_ipc::messages::MeterTarget as WireTarget;

use super::super::audio_backend::backend_from_wire;
use super::super::meter_select::{MeterTarget, MeterTargetKind};
use super::demotion::{Live, SILENT_PROBE_WINDOW, SILENT_RETRY_WINDOW};
use super::program_report::EMIT_INTERVAL;
use super::quarantine::CaptureRoute;
use super::{AudioMeter, MeterCandidates, SidecarFactory};

/// The peak under which a delivering input reads `quiet`: the -60 dBFS floor the
/// operator's meter draws as an empty bar.
const QUIET_PEAK_DB: f64 = -60.0;

/// Why a capture holds no live sidecar.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Idle {
    Absent,
    Busy,
    Unsupported,
}

/// One idle capture, shared by every target naming its device through its backend.
pub(super) struct Capture<S: MeterSidecar> {
    input_ids: Vec<String>,
    device: String,
    backend: AudioBackend,
    live: Option<Live<S>>,
    idle: Idle,
    /// Nothing was delivered for a whole probe window; only a delivery clears it.
    silent: bool,
    /// No fresh open before this instant.
    retry_at: Option<Instant>,
    /// The PipeWire target already given its one fresh realization while silent.
    pipewire_retried: Option<String>,
    /// The latest sample, kept only while the capture delivers.
    reading: Option<(Vec<f64>, Vec<f64>)>,
    /// A sample arrived since the last publication.
    fresh: bool,
}

impl<S: MeterSidecar> Capture<S> {
    fn new(device: &str, backend: AudioBackend) -> Self {
        Self {
            input_ids: Vec::new(),
            device: device.to_string(),
            backend,
            live: None,
            idle: Idle::Absent,
            silent: false,
            retry_at: None,
            pipewire_retried: None,
            reading: None,
            fresh: false,
        }
    }

    fn serves(&self, backend: AudioBackend, device: &str) -> bool {
        self.backend == backend
            && AlsaPcmSpec::classify(&self.device).same_endpoint(&AlsaPcmSpec::classify(device))
    }

    /// A sample arrived during the current owner window, inside the freshness window.
    fn delivering(live: &Live<S>, now: Instant) -> bool {
        let Some(since) = live.owning_since else {
            return false;
        };
        live.host.last_sidecar_delivery().is_some_and(|at| {
            at >= since && now.saturating_duration_since(at) < SILENT_PROBE_WINDOW
        })
    }

    /// Advance the live sidecar one tick and judge its delivery. `true` asks for a
    /// fresh realization: once for a silent PipeWire node, every retry window for a
    /// silent ALSA card or a PipeWire node known to be stopped. Never a substitute
    /// card.
    fn poll(&mut self, target: &MeterTarget, now: Instant) -> bool {
        let Some(live) = self.live.as_mut() else {
            return false;
        };
        live.host.tick(now);
        live.note_owner_window(now);
        for observation in live.host.drain() {
            if let MeterObservation::Level {
                owner: MeterOwner::Sidecar,
                rms_db,
                peak_db,
            } = observation
            {
                self.reading = Some((rms_db, peak_db));
                self.fresh = true;
            }
        }
        if Self::delivering(live, now) {
            self.silent = false;
            self.retry_at = None;
            self.pipewire_retried = None;
            return false;
        }
        if !live.is_untriggered(now) {
            return false;
        }
        self.silent = true;
        self.reading = None;
        let retry = match self.backend {
            AudioBackend::Pipewire
                if self.pipewire_retried.as_deref() != Some(target.capture_target.as_str()) =>
            {
                true
            }
            // Only a fresh capture starts a stopped node again.
            AudioBackend::Pipewire if live.node_stopped => {
                *self.retry_at.get_or_insert(now + SILENT_RETRY_WINDOW) <= now
            }
            AudioBackend::Pipewire => {
                self.retry_at = None;
                false
            }
            AudioBackend::Alsa => *self.retry_at.get_or_insert(now + SILENT_RETRY_WINDOW) <= now,
        };
        if retry {
            if self.backend == AudioBackend::Pipewire {
                self.pipewire_retried = Some(target.capture_target.clone());
            }
            self.retry_at = None;
        }
        retry
    }

    /// Advance a capture and hand any displaced owner back for retirement.
    fn advance(&mut self, resolved: &Result<MeterTarget, Idle>, now: Instant) -> Option<Live<S>> {
        let target = match resolved {
            Ok(target) => target,
            Err(idle) => {
                self.idle = *idle;
                self.silent = false;
                self.retry_at = None;
                self.reading = None;
                return self.live.take();
            }
        };
        if let Some(live) = self.live.as_ref() {
            let parked = live.host.is_parked();
            if parked || live.route.capture_target != target.capture_target {
                // A parked host hit a device error on a listed device: no signal,
                // retried at the silent cadence rather than every tick.
                if parked {
                    self.silent = true;
                    self.retry_at = Some(now + SILENT_RETRY_WINDOW);
                }
                self.reading = None;
                return self.live.take();
            }
        }
        if self.poll(target, now) {
            return self.live.take();
        }
        None
    }

    fn state(&self, now: Instant) -> MeterInputState {
        let Some(live) = self.live.as_ref() else {
            if self.silent {
                return MeterInputState::NoSignal;
            }
            return match self.idle {
                Idle::Absent => MeterInputState::Absent,
                Idle::Busy => MeterInputState::Busy,
                Idle::Unsupported => MeterInputState::Unsupported,
            };
        };
        if !live.host.is_metering() {
            return MeterInputState::Stale;
        }
        match &self.reading {
            Some((_, peak)) if Self::delivering(live, now) => {
                if peak.iter().all(|db| !db.is_finite() || *db < QUIET_PEAK_DB) {
                    MeterInputState::Quiet
                } else {
                    MeterInputState::Level
                }
            }
            _ if self.silent || live.is_untriggered(now) => MeterInputState::NoSignal,
            _ => MeterInputState::Stale,
        }
    }
}

pub(super) struct Targets<S: MeterSidecar> {
    list: Vec<WireTarget>,
    captures: Vec<Capture<S>>,
    /// Captures a list change dropped, closed on the next tick because a bounded
    /// close may block and `set-meter-targets` must not.
    retiring: Vec<Live<S>>,
    published: Option<Vec<AudioInputMeterState>>,
    last_emit: Option<Instant>,
    last_event: Option<Event>,
}

impl<S: MeterSidecar> Targets<S> {
    pub(super) const fn new() -> Self {
        Self {
            list: Vec::new(),
            captures: Vec::new(),
            retiring: Vec::new(),
            published: None,
            last_emit: None,
            last_event: None,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        !self.list.is_empty()
    }

    pub(super) fn owners(&self) -> impl Iterator<Item = &Live<S>> {
        self.captures
            .iter()
            .filter_map(|capture| capture.live.as_ref())
            .chain(&self.retiring)
    }

    /// The last idle roster report for a late subscriber.
    pub(super) fn snapshot(&self) -> Option<Event> {
        self.last_event.clone()
    }

    /// Publish every state again, and hydrate nobody with what was published before.
    pub(super) fn forget_published(&mut self) {
        self.published = None;
        self.last_event = None;
    }
}

/// The capture a target names, and never another one: only the exact endpoint the
/// client pinned can satisfy it.
fn resolve(
    device: &str,
    backend: AudioBackend,
    candidates: &[MeterTarget],
    registry_lists_cards: bool,
) -> Result<MeterTarget, Idle> {
    let device = device.trim();
    if device.is_empty() {
        return Err(Idle::Absent);
    }
    if device == "embedded" || device == AUDIO_SILENCE_INPUT_ID {
        return Err(Idle::Unsupported);
    }
    if let Some(found) = candidates
        .iter()
        .find(|candidate| candidate.same_endpoint(device))
    {
        return Ok(found.clone());
    }
    match (backend, AlsaPcmSpec::classify(device)) {
        (AudioBackend::Alsa, AlsaPcmSpec::Opaque(pcm)) => Ok(MeterTarget::opaque(pcm)),
        // A PipeWire engine's registry projects PipeWire nodes only, so an ALSA-only
        // card (HDMI-IN with no node) is opened directly and the open decides.
        (AudioBackend::Alsa, AlsaPcmSpec::Card { device, card_id }) if !registry_lists_cards => {
            Ok(MeterTarget {
                capture_target: device.clone(),
                device,
                identity: None,
                kind: MeterTargetKind::Card { card_id },
            })
        }
        _ => Err(Idle::Absent),
    }
}

fn floored(values: &[f64]) -> Vec<f64> {
    values
        .iter()
        .map(|db| {
            if db.is_finite() {
                *db
            } else {
                AUDIO_LEVEL_FLOOR_DB
            }
        })
        .collect()
}

const fn unavailable_reason(state: MeterInputState) -> MeterUnavailableReason {
    match state {
        MeterInputState::Busy => MeterUnavailableReason::DeviceBusy,
        MeterInputState::NoSignal | MeterInputState::Absent | MeterInputState::Unsupported => {
            MeterUnavailableReason::NoDevice
        }
        MeterInputState::Level
        | MeterInputState::Quiet
        | MeterInputState::Muted
        | MeterInputState::Stale => MeterUnavailableReason::Handoff,
    }
}

impl<F: SidecarFactory> AudioMeter<F> {
    /// Replace the idle meter targets (`set-meter-targets`). A capture still named
    /// keeps its open handle; the rest close on the next tick. An empty list returns
    /// the meter to the single preference. `true` when the list changed.
    pub(crate) fn set_targets(&mut self, targets: &[WireTarget]) -> bool {
        let changed = self.targets.list != targets;
        self.targets.list = targets.to_vec();
        self.regroup_targets();
        if changed {
            self.ended = None;
        }
        changed
    }

    /// Recompute the captures from the list and the engine backend, reusing every
    /// capture that still serves a target.
    pub(super) fn regroup_targets(&mut self) {
        let mut previous = std::mem::take(&mut self.targets.captures);
        let mut captures: Vec<Capture<F::Sidecar>> = Vec::new();
        for target in &self.targets.list {
            let backend = target.backend.map_or(self.backend, backend_from_wire);
            if let Some(shared) = captures
                .iter_mut()
                .find(|capture| capture.serves(backend, &target.device))
            {
                shared.input_ids.push(target.input_id.clone());
                continue;
            }
            let mut capture = match previous
                .iter()
                .position(|capture| capture.serves(backend, &target.device))
            {
                Some(index) => previous.swap_remove(index),
                None => Capture::new(&target.device, backend),
            };
            capture.input_ids = vec![target.input_id.clone()];
            captures.push(capture);
        }
        self.targets
            .retiring
            .extend(previous.into_iter().filter_map(|capture| capture.live));
        self.targets.captures = captures;
        // An `input_id` may now name another device: its cached reading must not
        // hydrate a subscriber that arrives after this change is acknowledged.
        self.targets.forget_published();
    }

    /// Close what a list change dropped. Runs first in the tick, before any capture
    /// opens, so a card is never held twice.
    pub(super) fn drain_retiring_targets(&mut self, now: Instant) {
        for live in std::mem::take(&mut self.targets.retiring) {
            self.retire_closing(live, now);
        }
    }

    /// Close a live capture within the sidecar's bound and retire it through the
    /// quarantine, so a release that has not finished is retained there, never dropped.
    pub(super) fn retire_closing(&mut self, live: Live<F::Sidecar>, now: Instant) {
        let mut sidecar = live.host.into_sidecar();
        sidecar.close();
        self.retire_sidecar(sidecar, live.route, now);
    }

    /// `selected` is the configured backend's candidates, `None` with no targets.
    pub(super) fn tick_targets(
        &mut self,
        registry: &MeterCandidates,
        selected: Option<Vec<MeterTarget>>,
        now: Instant,
    ) -> Vec<Event> {
        let Some(selected) = selected else {
            return Vec::new();
        };
        let (alsa, pipewire) = match self.backend {
            AudioBackend::Alsa => (selected, registry.of(AudioBackend::Pipewire)),
            AudioBackend::Pipewire => (registry.of(AudioBackend::Alsa), selected),
        };
        let registry_lists_cards = self.backend == AudioBackend::Alsa;
        // Retire displaced owners before any new admission, independent of roster order.
        let mut openings = Vec::new();
        for index in 0..self.targets.captures.len() {
            let backend = self.targets.captures[index].backend;
            if self.barred(backend) {
                continue;
            }
            let candidates = match backend {
                AudioBackend::Alsa => &alsa,
                AudioBackend::Pipewire => &pipewire,
            };
            let capture = &mut self.targets.captures[index];
            if let Some(live) = capture.live.as_mut() {
                live.check_pipewire_source(&mut self.factory, now);
            }
            let resolved = resolve(&capture.device, backend, candidates, registry_lists_cards);
            let retiring = capture.advance(&resolved, now);
            if let Ok(target) = resolved {
                if capture.live.is_none() && capture.retry_at.is_none_or(|at| now >= at) {
                    openings.push((index, target));
                }
            }
            if let Some(live) = retiring {
                self.retire_closing(live, now);
            }
        }
        for (index, target) in openings {
            self.open_capture(index, &target, now);
        }
        if self.barrier().is_some() {
            return Vec::new();
        }
        self.publish_targets(now)
    }

    fn open_capture(&mut self, index: usize, target: &MeterTarget, now: Instant) {
        let backend = self.targets.captures[index].backend;
        if self.target_blocked(backend, target, now) {
            self.targets.captures[index].idle = Idle::Busy;
            return;
        }
        match self.factory.open_pinned(backend, &target.capture_target) {
            Ok(sidecar) => {
                self.targets.captures[index].live = Some(Live {
                    host: AudioMeterHost::new(sidecar, target.identity.clone()),
                    route: CaptureRoute::new(backend, target),
                    owning_since: None,
                    node_answered: None,
                    node_stopped: false,
                });
            }
            Err(failed) => {
                if let Some(sidecar) = failed {
                    self.retire_sidecar(sidecar, CaptureRoute::new(backend, target), now);
                }
                let capture = &mut self.targets.captures[index];
                capture.idle = Idle::Busy;
                capture.silent = false;
                capture.retry_at = Some(now + SILENT_PROBE_WINDOW);
            }
        }
    }

    /// One `audio-level` event with every target's state, published when a state
    /// changed or a fresh sample is due. The top level mirrors the FIRST target, the
    /// client's main input: its own level, or `unavailable` when it has none.
    fn publish_targets(&mut self, now: Instant) -> Vec<Event> {
        let mut states = Vec::with_capacity(self.targets.list.len());
        let mut inputs = Vec::new();
        let mut primary = None;
        for target in &self.targets.list {
            let Some(capture) = self
                .targets
                .captures
                .iter()
                .find(|capture| capture.input_ids.contains(&target.input_id))
            else {
                continue;
            };
            let state = capture.state(now);
            let reading = capture
                .reading
                .as_ref()
                .filter(|_| matches!(state, MeterInputState::Level | MeterInputState::Quiet));
            if let Some((rms, peak)) = reading {
                inputs.push(AudioInputLevel {
                    input_id: target.input_id.clone(),
                    channels: u8::try_from(rms.len().max(peak.len())).unwrap_or(u8::MAX),
                    rms_db: floored(rms),
                    peak_db: floored(peak),
                });
            }
            if states.is_empty() {
                let identity = capture
                    .live
                    .as_ref()
                    .and_then(|live| live.host.identity())
                    .map(str::to_owned);
                primary = Some((state, reading.cloned(), identity));
            }
            states.push(AudioInputMeterState {
                input_id: target.input_id.clone(),
                state,
            });
        }
        let fresh = self.targets.captures.iter().any(|capture| capture.fresh);
        let due = fresh
            && self
                .targets
                .last_emit
                .is_none_or(|at| now.saturating_duration_since(at) >= EMIT_INTERVAL);
        if self.targets.published.as_ref() == Some(&states) && !due {
            return Vec::new();
        }
        let mut event = match primary {
            Some((_, Some((rms, peak)), identity)) => {
                Event::audio_level(WireOwner::Sidecar, identity, &rms, &peak)
            }
            Some((state, None, _)) => Event::audio_level_unavailable(unavailable_reason(state)),
            None => Event::audio_level_unavailable(MeterUnavailableReason::NoDevice),
        };
        if let Event::AudioLevel {
            inputs: slot,
            input_states,
            ..
        } = &mut event
        {
            *slot = inputs;
            input_states.clone_from(&states);
        }
        for capture in &mut self.targets.captures {
            capture.fresh = false;
        }
        self.targets.last_emit = Some(now);
        self.targets.published = Some(states);
        self.targets.last_event = Some(event.clone());
        vec![event]
    }

    /// Give every capture the program in flight bars its bounded release, including one
    /// a list change dropped and one whose earlier release is still quarantined.
    pub(super) fn release_barred_captures(&mut self, now: Instant) {
        self.targets.forget_published();
        self.close_barred_quarantine();
        self.drain_retiring_targets(now);
        for index in 0..self.targets.captures.len() {
            if !self.barred(self.targets.captures[index].backend) {
                continue;
            }
            if let Some(live) = self.targets.captures[index].live.take() {
                self.retire_closing(live, now);
                let capture = &mut self.targets.captures[index];
                capture.idle = Idle::Busy;
                capture.reading = None;
            }
        }
    }
}

#[cfg(test)]
#[path = "targets/tests/busy_meter.rs"]
mod busy_meter;
#[cfg(test)]
mod tests;

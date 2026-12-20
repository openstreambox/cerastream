//! How the always-on meter host turns a reading into a PUBLISHED observation
//! (ADR-0007 §8): the `unavailable` reason ladder, the identical-marker coalescer,
//! the zero-channel drop, and the ≤10 Hz throttle gate.
//!
//! Split out of [`super::audio_meter`] so that module holds only the lease host's
//! own behaviour — the same reason [`super::meter_types`] was split out. These are
//! a second `impl` block on [`AudioMeterHost`], not a new type, so nothing about
//! the host's API or its call sites changes.

use std::time::Instant;

use super::audio_lease::LeaseState;
use super::audio_meter::AudioMeterHost;
use super::levels::AudioLevel;
use super::meter_types::{MeterObservation, MeterOwner, MeterSidecar, UnavailableReason};

impl<S: MeterSidecar> AudioMeterHost<S> {
    /// Report missing sidecar delivery without surrendering a still-valid shared
    /// capture handle. Fresh samples recover normally.
    pub fn note_sidecar_unavailable(&mut self) {
        self.emit_lease_unavailable(Some(UnavailableReason::NoDevice));
    }

    /// Discard private idle observations made while the caller reported a program.
    /// Report the handoff instead of restoring a cached idle level.
    pub fn resume_idle_reporting(&mut self) {
        self.last = None;
        self.pending.clear();
        self.emit_lease_unavailable(None);
    }

    pub(super) fn emit_lease_unavailable(&mut self, reason: Option<UnavailableReason>) {
        let reason = reason
            .or(self.fail_reason)
            .unwrap_or_else(|| self.unavailable_reason());
        self.emit_unavailable_reason(reason);
    }

    pub(super) fn emit_unavailable_reason(&mut self, reason: UnavailableReason) {
        let reason = if self.mode_none {
            UnavailableReason::ModeNone
        } else {
            reason
        };
        let obs = MeterObservation::Unavailable { reason };
        // Coalesce a run of identical `unavailable` markers (e.g. Meter(Unavailable)
        // immediately followed by ParkUnavailable) into a single event.
        if self.last.as_ref() == Some(&obs) {
            return;
        }
        self.last = Some(obs.clone());
        self.pending.push(obs);
    }

    pub(super) fn emit_level(&mut self, owner: MeterOwner, level: AudioLevel, now: Instant) {
        // A level with no channels carries no reading. Publishing it would claim a
        // live meter for a device that has produced nothing — the same "never a
        // fabricated level" rule ADR-0007 §8 states for silence. Dropped before the
        // throttle so it cannot consume a real sample's emit slot either.
        if level.rms_db.is_empty() && level.peak_db.is_empty() {
            return;
        }
        // Delivery is what the flag records, so it is set before the rate limiter:
        // a sample dropped by the throttle still proves the device is running.
        // Sidecar-only: §10's demotion judges whether THIS host's own device can be
        // opened and clocked, and the program leg may well be on a different card.
        if owner == MeterOwner::Sidecar {
            let silent = level.is_digital_silence();
            if silent && self.source_stopped {
                self.last_withheld_silence = Some(now);
                return;
            }
            self.produced_level = true;
            self.last_sidecar_delivery = Some(now);
            if !silent {
                self.last_sidecar_signal = Some(now);
            }
        }
        if !self.throttle.should_emit(self.now_us(now)) {
            return;
        }
        let obs = MeterObservation::Level {
            owner,
            rms_db: level.rms_db,
            peak_db: level.peak_db,
        };
        self.last = Some(obs.clone());
        self.pending.push(obs);
    }

    /// The reason an `unavailable` carries when no `FailStart` dictates one: a
    /// none/silence host is always `ModeNone`; a parked machine (device gone or
    /// unconfirmed) is `NoDevice`; a transient handoff gap is `Handoff`.
    pub(super) fn unavailable_reason(&self) -> UnavailableReason {
        if self.mode_none {
            return UnavailableReason::ModeNone;
        }
        match self.machine.state() {
            LeaseState::Unavailable => UnavailableReason::NoDevice,
            _ => UnavailableReason::Handoff,
        }
    }

    fn now_us(&self, now: Instant) -> i64 {
        i64::try_from(now.saturating_duration_since(self.origin).as_micros()).unwrap_or(i64::MAX)
    }
}

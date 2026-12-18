//! Transport concern extracted from the engine facade (E4).
//!
//! Owns SRT transport resolution/config and the in-process reconnect episode the
//! exclusive egress worker drives after a send failure ([`reconnect_step`]). As a
//! child module it reaches the engine's private session state directly; the
//! backoff/attempt policy itself stays in [`cerastream_transport::reconnect`].

use std::sync::atomic::Ordering;
use std::sync::Arc;

use cerastream_core::config::RelayProtocol;
use cerastream_ipc::error::{EngineError, ProcessErrorCode, ProcessErrorSource};
use cerastream_ipc::events::Event;
use cerastream_ipc::messages::StartParams;
use cerastream_transport::reconnect::{
    reason_is_permanent, ReconnectEpisode, ReconnectOutcome, ReconnectState, ReconnectStep,
};
use cerastream_transport::{
    make_transport, RelayProtocol as TransportProtocol, Transport, TransportConfig, TransportStats,
};

use super::egress::EgressCtx;
use super::{reconnect_reject_reason, Engine};

// === FREE ITEMS ===
/// Bridge the config relay protocol onto the transport seam's enum (two distinct
/// crates, identical variant set).
pub(crate) fn map_protocol(protocol: RelayProtocol) -> TransportProtocol {
    match protocol {
        RelayProtocol::Srtla => TransportProtocol::Srtla,
        RelayProtocol::Srt => TransportProtocol::Srt,
        RelayProtocol::Rist => TransportProtocol::Rist,
    }
}

/// The transport-reconnect arm the egress worker drives after a send failure: it
/// borrows exactly what one `stop`→`start` attempt needs. The backoff/attempt
/// policy itself stays in `cerastream_transport::reconnect` (the ported
/// [`ReconnectEpisode`]).
pub(crate) struct ReconnectArm<'a> {
    pub(crate) transport: &'a Arc<dyn Transport>,
    pub(crate) cfg: &'a TransportConfig,
    pub(crate) episode: &'a mut ReconnectEpisode,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum EgressReconnectOutcome {
    Recovered,
    Finished(ReconnectOutcome),
}

/// How long a detector-armed episode may keep the original socket past its
/// reconnect deadline while libsrt still reports it connected. A live receiver
/// answers the first hold probe that reaches it within a few hundred
/// milliseconds of the line coming back; a socket still silent 3000 ms after the
/// alarm is replaced, before libsrt's own `SRTO_PEERIDLETIMEO` (5000 ms by
/// default, not set by cerastream) would break it. That bounds a dead link, a
/// restarted receiver and a peer that keeps the session alive without
/// acknowledging anything to the same replacement point.
pub(crate) const DETECTOR_HOLD_CAP_MS: u64 = 3_000;

/// What the §3.5 detector saw on the original socket when it declared the
/// egress down. Only a detector alarm carries one; a hard send failure does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DetectorAlarm {
    /// Engine clock at the alarm.
    pub(crate) at_ms: u64,
    /// `SRTO_SNDDATA` at the alarm.
    pub(crate) depth: i32,
    /// The peer's cumulative ACK+NAK count at the alarm, when known.
    pub(crate) feedback: Option<u64>,
    /// Whether a due reconnect is already being held back (logged once).
    pub(crate) holding: bool,
    /// Whether the worker has offered the held socket a probe chunk. A send
    /// lets libsrt drop its own expired packets, so from then on a smaller
    /// backlog no longer proves that the peer acknowledged anything.
    pub(crate) probed: bool,
}

impl DetectorAlarm {
    pub(crate) fn new(at_ms: u64, depth: i32, feedback: Option<u64>) -> Self {
        Self {
            at_ms,
            depth,
            feedback,
            holding: false,
            probed: false,
        }
    }
}

impl ReconnectArm<'_> {
    pub(crate) fn poll(
        mut self,
        now_ms: u64,
        alarm: &mut Option<DetectorAlarm>,
    ) -> Option<EgressReconnectOutcome> {
        match self.episode.poll(now_ms) {
            ReconnectStep::Wait => {
                // An absent or failed read is unknown, never a recovery.
                alarm.as_ref()?;
                let stats = self.transport.stats().ok()?;
                self.recovered(alarm, &stats)
            }
            ReconnectStep::Exhausted { attempts } => {
                alarm.take();
                Some(EgressReconnectOutcome::Finished(
                    ReconnectOutcome::Exhausted { attempts },
                ))
            }
            ReconnectStep::Attempt => {
                if let Some(held) = self.hold(now_ms, alarm) {
                    return held;
                }
                // Replacing the socket ends the original one's chance to recover.
                alarm.take();
                self.attempt().map(EgressReconnectOutcome::Finished)
            }
        }
    }

    /// Decide a due attempt of a detector-armed episode on one fresh read of
    /// the original socket: release it if the peer answered, hold it while
    /// libsrt still reports it connected, or let the attempt run (`None`).
    ///
    /// A cut longer than the 1 s backoff is still running at the deadline, but
    /// the socket survives it: libsrt keeps the session for `SRTO_PEERIDLETIMEO`
    /// and the peer answers the first probe chunk (see `HOLD_PROBE_MS` in the
    /// egress worker) that reaches it after the line comes back.
    /// Replacing it there costs more than the cut: the receiver may hold the old
    /// session until its own idle timeout before it accepts the new one (5 s on
    /// `srt-live-transmit`), and the decoder resynchronises on a new stream.
    /// SRT bstats fails on a broken or closing socket, so a dead link is still
    /// replaced at the first poll after libsrt gives up on it.
    fn hold(
        &mut self,
        now_ms: u64,
        alarm: &mut Option<DetectorAlarm>,
    ) -> Option<Option<EgressReconnectOutcome>> {
        let at_ms = alarm.as_ref()?.at_ms;
        let stats = self.transport.stats().ok()?;
        if let Some(recovered) = self.recovered(alarm, &stats) {
            return Some(Some(recovered));
        }
        if now_ms.saturating_sub(at_ms) >= DETECTOR_HOLD_CAP_MS {
            eprintln!(
                "egress reconnect: original socket still silent after \
                 {DETECTOR_HOLD_CAP_MS} ms; replacing it"
            );
            return None;
        }
        let alarm = alarm.as_mut()?;
        if !alarm.holding {
            alarm.holding = true;
            eprintln!(
                "egress reconnect held: original socket still connected; \
                 waiting for the peer to answer"
            );
        }
        self.episode.hold_due(now_ms);
        Some(None)
    }

    /// Whether the detector's original socket hears from its peer again.
    ///
    /// Checked on every poll of a detector-armed episode: a short stall ends
    /// long before the 1 s backoff, and waiting it out would hold the stream for
    /// the rest of that second. Two signals count, both read from a connected
    /// socket (SRT bstats rejects disconnected/broken ones):
    ///
    /// * the backlog fell below the alarm depth, until the worker probes. The
    ///   worker queues nothing else while it is blocked, so the peer
    ///   acknowledged some of it. A probe send lets libsrt drop packets older
    ///   than its drop threshold from the same buffer, which lowers the depth
    ///   with no peer involved, so after a probe only the second signal counts;
    /// * the peer's ACK/NAK count moved past its value at the alarm. After a
    ///   cut the backlog cannot fall on its own: the receiver never saw the
    ///   packets lost in the cut, so it reports no loss, and a repeated ACK
    ///   does not move the count. The worker's probe chunks reveal the gap:
    ///   the first one to arrive makes the receiver report the loss at once.
    ///
    /// An absent depth or counter is unknown, never progress, and a counter
    /// below its baseline (a reset) is not progress either.
    fn recovered(
        &mut self,
        alarm: &mut Option<DetectorAlarm>,
        stats: &TransportStats,
    ) -> Option<EgressReconnectOutcome> {
        let at_alarm = (*alarm)?;
        let drained = !at_alarm.probed
            && stats
                .send_buf_pkts
                .is_some_and(|depth| (0..at_alarm.depth).contains(&depth));
        let answered = matches!(
            (at_alarm.feedback, stats.peer_feedback_packets),
            (Some(before), Some(now)) if now > before
        );
        if !(drained || answered) {
            return None;
        }
        alarm.take();
        self.episode.succeeded();
        eprintln!(
            "egress reconnect cancelled: original socket connected and {}; \
             alarm_depth={} current_depth={:?}",
            if drained {
                "backlog reduced"
            } else {
                "peer answering again"
            },
            at_alarm.depth,
            stats.send_buf_pkts,
        );
        Some(EgressReconnectOutcome::Recovered)
    }

    /// Run exactly ONE `stop`→`start` connect attempt. Returns `Some` when the
    /// episode ended, `None` to retry on a later worker iteration.
    ///
    /// It deliberately does NOT touch frame liveness. ADR-0009 §7 makes a real
    /// successful `transport.send` the only thing that records egress liveness —
    /// a strictly stronger reading of ADR-0005's "re-arm on `Reconnected`", since
    /// a socket that connects and then immediately fails again must not buy the
    /// stream another watchdog window.
    ///
    /// `transport.stop()` here DISCARDS whatever libsrt had buffered (the live
    /// transtype sets `SRTO_LINGER = 0`); the catch-up ring is what makes that
    /// survivable, because it still holds those chunks and replays them.
    pub(crate) fn attempt(self) -> Option<ReconnectOutcome> {
        self.transport.stop();
        match self.transport.start(self.cfg) {
            Ok(()) => {
                let attempts = self.episode.attempt_count();
                self.episode.succeeded();
                Some(ReconnectOutcome::Reconnected { attempts })
            }
            Err(e) => {
                let reason = reconnect_reject_reason(&e);
                if reason_is_permanent(reason) {
                    self.episode.end();
                    Some(ReconnectOutcome::Permanent { reason })
                } else {
                    None
                }
            }
        }
    }
}

/// Advance the in-process transport reconnect by AT MOST ONE connect attempt.
///
/// Runs on the exclusive egress worker (ADR-0009 §7.2 — nothing else in the
/// process may call `start`/`stop` on a live session) and is NON-BLOCKING: the
/// backoff is a deadline carried in the session's [`ReconnectEpisode`], never a
/// sleep.
///
/// Two ADR-0009 corrections live here:
///
/// * §9.3 — a `Reconnected` outcome publishes NOTHING. The resume is announced by
///   the worker's first genuinely successful `transport.send`, so the event means
///   what CeraUI already renders it to mean.
/// * §9.1 — an `Exhausted`/`Permanent` outcome latches `egress_terminal`. The
///   `Failed` short-circuit itself is untouched (an ADR-0005 constraint); the
///   escalation is added BESIDE it, and it is what stops the zombie: with the
///   worker no longer sending and no longer recording liveness, the stall window
///   runs out and the watchdog/systemd backstop fires for real.
pub(crate) fn reconnect_step(
    ctx: &EgressCtx,
    alarm: &mut Option<DetectorAlarm>,
) -> Option<EgressReconnectOutcome> {
    let now_ms = ctx.now_ms();
    let (transport, cfg, mut episode, spool, terminal) = {
        let mut inner = ctx.inner.lock();
        let session = inner.session.as_mut()?;
        let requested = session.reconnect_request.swap(false, Ordering::AcqRel);
        // A prior episode already exhausted the window: the backstop owns
        // recovery from here, and re-arming would reset it (begin()).
        if session.reconnect.state() == ReconnectState::Failed {
            session.egress.terminal.store(true, Ordering::Release);
            return None;
        }
        if requested {
            session.reconnect.begin();
        }
        if !session.reconnect.is_active() {
            return None;
        }
        (
            Arc::clone(&session.transport),
            session.transport_cfg.clone(),
            session.reconnect,
            session.spool.clone(),
            Arc::clone(&session.egress.terminal),
        )
    };

    let outcome = ReconnectArm {
        transport: &transport,
        cfg: &cfg,
        episode: &mut episode,
    }
    .poll(now_ms, alarm);

    // A successful reconnect with a disk spool that engaged BEHIND the ring opens
    // a drain session: that tier holds the older content, so the worker replays it
    // before the ring's. The spool stays engaged until it catches up, preserving
    // FIFO order against anything still arriving.
    let start_drain = matches!(
        outcome,
        Some(EgressReconnectOutcome::Recovered)
            | Some(EgressReconnectOutcome::Finished(
                ReconnectOutcome::Reconnected { .. }
            ))
    ) && spool.as_ref().is_some_and(|s| s.is_engaged());
    {
        let mut inner = ctx.inner.lock();
        if let Some(session) = inner.session.as_mut() {
            session.reconnect = episode;
            if start_drain {
                session.draining = true;
                session.drain_first_packet = true;
            }
        }
    }

    let outcome = outcome?;
    if matches!(
        outcome,
        EgressReconnectOutcome::Finished(
            ReconnectOutcome::Exhausted { .. } | ReconnectOutcome::Permanent { .. }
        )
    ) {
        terminal.store(true, Ordering::Release);
        ctx.publish(Event::Error {
            seq: 0,
            code: ProcessErrorCode::SrtConnectionLost,
            source: ProcessErrorSource::Engine,
            reason: Some(
                "transport reconnect exhausted; egress is terminal and no longer records \
                 liveness — deferring to the watchdog restart"
                    .to_string(),
            ),
            selected: false,
            capture_cause: None,
        });
    }
    Some(outcome)
}

// === IMPL ENGINE (methods) ===
impl Engine {
    pub(crate) fn transport_config(&self, params: &StartParams) -> TransportConfig {
        let mut cfg = TransportConfig::new(params.srt.host.clone(), params.srt.port)
            .with_latency_ms(params.srt.latency_ms as i32);
        if let Some(max) = params.srt.latency_max_ms {
            cfg = cfg.with_latency_max_ms(max);
        }
        if let Some(id) = &params.srt.streamid {
            cfg = cfg.with_stream_id(id.clone());
        }
        if params.srt.reduced_packet_size == Some(true) {
            cfg = cfg.reduced_packet_size();
        }
        if let Some(filter) = &params.srt.fec {
            cfg = cfg
                .with_fec(filter.clone())
                .with_receiver_supports_fec(params.srt.receiver_supports_fec);
        }
        cfg
    }

    /// Resolve and instantiate the transport for the configured relay protocol,
    /// WITHOUT connecting: the blocking `start`/connect is offloaded to a
    /// `spawn_blocking` thread by [`EngineControl::start`] (C4), since on a flaky
    /// link the SRT/SRTLA handshake can stall the async worker for seconds.
    pub(crate) fn make_transport_unconnected(&self) -> Result<Arc<dyn Transport>, EngineError> {
        // The relay protocol is a device config setting (CeraUI's relay.schema.ts),
        // so the engine resolves the transport through the one make_transport seam
        // rather than naming a concrete one. `rist` resolves only when built
        // --features rist; otherwise it surfaces a typed NotImplemented here.
        let protocol = self.cfg.lock().srt.relay_protocol;
        let proto = map_protocol(protocol);
        let transport = make_transport(proto)
            .map_err(|e| EngineError::Internal(format!("{proto} transport unavailable: {e}")))?;
        Ok(Arc::from(transport))
    }

    /// Drive ONE reconnect step against the live session.
    ///
    /// ADR-0009 §7.6 took every egress action off the `run` supervision loop, so
    /// production reaches [`reconnect_step`] from the egress worker instead. This
    /// shim carries no logic of its own; it exists so a caller holding only an
    /// `Engine` — the coordination tests — drives byte-for-byte the same code.
    #[cfg(test)]
    pub fn reconnect_tick(&self) -> Option<ReconnectOutcome> {
        match reconnect_step(&self.egress_ctx(), &mut None) {
            Some(EgressReconnectOutcome::Finished(outcome)) => Some(outcome),
            Some(EgressReconnectOutcome::Recovered) | None => None,
        }
    }
}

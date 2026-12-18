//! Egress-spool drain/buffering telemetry ticks and the spool builder, extracted
//! from the engine facade (E5, no behavior change).

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cerastream_ipc::error::EngineError;
use cerastream_ipc::events::Event;

use crate::spool::{DiskSpool, DrainStep, SpoolBudget};

use super::egress::EgressCtx;
use super::encode::streaming_status;
use super::{mark_chunk_discontinuous, Engine};

/// Cadence for the periodic liveness `Status` heartbeat
/// ([`Engine::liveness_status_tick`]): 2 s, so a consumer observes the
/// `active_encode.frames_emitted` counter advance across two consecutive reads
/// within its freshness window. Matches CeraUI's health derivation contract (a
/// 5 s freshness threshold ⇒ stale = degraded).
pub(crate) const LIVENESS_HEARTBEAT_MS: u64 = 2000;

/// Heartbeat cadence for the buffering `Status` stream while the ring is engaged
/// — the 1 s SRT-stats cadence, so a long outage refreshes spooled/headroom
/// without spamming the bus.
pub(crate) const BUFFERING_HEARTBEAT_MS: u64 = 1000;

/// Spool usage (as a percent of the effective budget) at which the disk-usage
/// warning is raised.
pub(crate) const SPOOL_WARN_PERCENT: u64 = 80;

/// Whether spooled bytes have crossed the disk-usage warning threshold
/// ([`SPOOL_WARN_PERCENT`] of the effective budget). Always false at a 0 budget
/// (low-space: the ring is not accepting writes anyway).
pub(crate) fn spool_disk_warning(spooled: u64, budget: u64) -> bool {
    budget > 0 && spooled.saturating_mul(100) >= budget.saturating_mul(SPOOL_WARN_PERCENT)
}

/// How a single bounded drain batch ([`Engine::drain_tick`]) ended.
pub(crate) enum DrainBatch {
    /// The batch limit was hit with chunks still buffered — keep draining next tick.
    More,
    /// The ring caught up and the spool returned to live (replay complete).
    Done,
    /// A replay `transport.send` failed — re-buffer (the ring stays engaged) and
    /// re-request a reconnect.
    SendFailed,
    /// A spool read failed (disk error) — drop the rest of the ring and resume live.
    ReadFailed,
}

/// Replay the engaged disk spool back to the transport, from the exclusive
/// egress worker. Returns `true` while the drain session is still open — the
/// caller has more to do — and `false` once it settled.
///
/// `slice` bounds how long ONE call spends replaying before handing control back;
/// `None` replays to completion. It is deliberately a wall-clock slice and NOT a
/// chunk budget: nothing inside it caps how many chunks go out, so it cannot
/// re-create the 13.468 Mbps ceiling. Its only job is to let the caller keep the
/// RAM ring drained into this spool's TAIL while the replay runs, so content
/// produced during a long replay stays in FIFO order behind it instead of ageing
/// out of the ring's window.
///
/// There is deliberately NO per-iteration chunk budget: the old
/// `DRAIN_BATCH_CHUNKS = 256`-per-200 ms-tick cap was a pure software ceiling of
/// 13.468 Mbps (measured, ADR-0009 §3.3), which at a 12 Mbps encode leaves
/// 1.47 Mbps of headroom and 8.16 s of catch-up per second of backlog — a backlog
/// that can essentially never be repaid. It is REMOVED rather than retuned
/// (§6.3), which is safe only because this no longer runs on the supervision
/// thread that pets `WatchdogSec` and observes SIGTERM.
///
/// The first replayed TS packet of the session is marked discontinuous (Task 30);
/// the spool stays engaged — so anything still arriving queues behind it,
/// preserving FIFO order — until [`DiskSpool::drain_next`] disengages it under the
/// ring lock and a resumed-streaming status is published. The blocking
/// `transport.send`s run WITHOUT holding `inner`.
pub(crate) fn drain_step(
    ctx: &EgressCtx,
    stop: &AtomicBool,
    slice: Option<Duration>,
    ring: Option<&Arc<super::catchup::CatchUpRing>>,
) -> bool {
    let (transport, liveness, spool, mut first_packet, generation, closed, payload_size) = {
        let inner = ctx.inner.lock();
        let Some(session) = inner.session.as_ref() else {
            return false;
        };
        if !session.draining || ring.is_some_and(|ring| !Arc::ptr_eq(ring, &session.egress.ring)) {
            return false;
        }
        let Some(spool) = session.spool.clone() else {
            return false;
        };
        (
            Arc::clone(&session.transport),
            Arc::clone(&session.liveness),
            spool,
            session.drain_first_packet,
            inner.counter,
            Arc::clone(&session.egress.sends_closed),
            session.transport_cfg.effective_payload_size(),
        )
    };

    let now = || {
        #[cfg(test)]
        if ctx.clock.is_some() {
            return ctx.origin + Duration::from_millis(ctx.now_ms());
        }
        Instant::now()
    };
    let deadline = slice.map(|slice| now() + slice);
    let mut result = DrainBatch::More;
    while !stop.load(Ordering::Acquire) && !closed.load(Ordering::Acquire) {
        if deadline.is_some_and(|at| now() >= at) {
            break;
        }
        match spool.drain_next() {
            Ok(DrainStep::Chunk(mut chunk, gap)) => {
                let marker = if first_packet || gap {
                    mark_chunk_discontinuous(&mut chunk)
                } else {
                    None
                };
                first_packet = false;
                let sent = ctx.send_media(
                    transport.as_ref(),
                    &liveness,
                    &chunk,
                    // The disk keeps no production time.
                    Duration::ZERO,
                    payload_size,
                    &closed,
                    marker.as_ref(),
                );
                if sent < chunk.len() {
                    if !closed.load(Ordering::Acquire) {
                        chunk.drain(..sent);
                        spool.retry_front(chunk);
                    }
                    result = DrainBatch::SendFailed;
                    break;
                }
            }
            Ok(DrainStep::Done) => {
                result = DrainBatch::Done;
                break;
            }
            Err(e) => {
                cerastream_core::jlog!(Error, "spool drain read failed: {e}");
                result = DrainBatch::ReadFailed;
                break;
            }
        }
    }

    {
        let mut inner = ctx.inner.lock();
        if closed.load(Ordering::Acquire)
            || inner.counter != generation
            || (inner.attempt_owner.is_some()
                && inner.state != cerastream_ipc::messages::StreamState::Streaming)
        {
            return false;
        }
        let attempt_id = inner.attempt_id();
        if let Some(session) = inner.session.as_mut() {
            session.drain_first_packet = first_packet;
            if !matches!(result, DrainBatch::More) {
                session.draining = false;
            }
            if matches!(result, DrainBatch::SendFailed) {
                session.reconnect_request.store(true, Ordering::Release);
            }
            if matches!(result, DrainBatch::Done | DrainBatch::ReadFailed) {
                ctx.publish(
                    streaming_status(
                        None,
                        session.active_profile.clone(),
                        session.active_encode(),
                        session.preview_encoder_realized(),
                        session.audio_report(),
                    )
                    .with_attempt(attempt_id),
                );
            }
        }
    }
    matches!(result, DrainBatch::More)
}

impl Engine {
    pub(crate) fn build_spool(&self) -> Result<Option<Arc<DiskSpool>>, EngineError> {
        let (enabled, max_bytes, data_reserve_bytes, dir) = {
            let cfg = self.cfg.lock();
            (
                cfg.spool.enabled,
                cfg.spool.max_bytes,
                cfg.spool.data_reserve_bytes,
                cfg.spool.dir.clone(),
            )
        };
        if !enabled {
            return Ok(None);
        }
        let budget = SpoolBudget {
            max_bytes,
            data_reserve_bytes,
        };
        let spool = DiskSpool::open(PathBuf::from(dir), budget)
            .map_err(|e| EngineError::Internal(format!("spool open: {e}")))?;
        Ok(Some(Arc::new(spool)))
    }

    /// Drive the disk-spool replay against the live session.
    ///
    /// The production driver is the egress worker (ADR-0009 §7.6); this shim
    /// carries no logic of its own and exists so a caller holding only an `Engine`
    /// — the coordination tests — drives byte-for-byte the same replay code.
    #[cfg(test)]
    pub fn drain_tick(&self) {
        let never = AtomicBool::new(false);
        drain_step(&self.egress_ctx(), &never, None, None);
    }

    /// Publish rate-limited egress-spool buffering telemetry (Task 32). Driven
    /// each supervision-loop iteration; emits a `Status` only on a state edge —
    /// the ring engaging (buffering starts) or draining (recovered), or a newly
    /// crossed disk-usage warning — or on the 1 s heartbeat while buffering, so
    /// the bus is never spammed (the SRT-stats cadence). A no-op with no session.
    /// Reads the ring/spool snapshots WITHOUT holding `inner` across their locks,
    /// mirroring `drain_step`.
    pub fn buffering_tick(&self) {
        let Some((ring, spool, down)) = ({
            let inner = self.inner.lock();
            inner.session.as_ref().map(|s| {
                (
                    Arc::clone(&s.egress.ring),
                    s.spool.clone(),
                    s.egress.down.load(Ordering::Acquire),
                )
            })
        }) else {
            let mut st = self.buffering.lock();
            st.engaged = false;
            st.warning = false;
            return;
        };

        // ADR-0009 §10.1: the RAM catch-up window reports through the SAME
        // `Status` shape the disk spool does — no new IPC field. "Buffering" now
        // means the egress is down or the ring is holding an unsent backlog, which
        // is true whether or not an operator opted into the disk tier.
        let stats = ring.stats();
        let mut engaged = down || stats.backlog_chunks > 0;
        let mut spooled = stats.bytes;
        let mut headroom = ring.capacity_bytes().saturating_sub(stats.bytes);
        let mut warning = false;
        if let Some(spool) = spool {
            let disk = spool.spooled_bytes();
            let budget = spool.effective_budget();
            engaged = engaged || spool.is_engaged();
            spooled = spooled.saturating_add(disk);
            headroom = headroom.saturating_add(budget.saturating_sub(disk));
            warning = spool_disk_warning(disk, budget);
        }
        let now = self.now_ms();
        let inner = self.inner.lock();
        let current = inner
            .session
            .as_ref()
            .is_some_and(|session| Arc::ptr_eq(&ring, &session.egress.ring));
        if !current
            || (inner.attempt_owner.is_some()
                && inner.state != cerastream_ipc::messages::StreamState::Streaming)
        {
            return;
        }

        let publish = {
            let mut st = self.buffering.lock();
            let engage_edge = engaged && !st.engaged;
            let disengage_edge = !engaged && st.engaged;
            let warning_edge = engaged && warning && !st.warning;
            let heartbeat =
                engaged && now.saturating_sub(st.last_publish_ms) >= BUFFERING_HEARTBEAT_MS;
            let should = engage_edge || disengage_edge || warning_edge || heartbeat;
            if should {
                st.engaged = engaged;
                st.warning = engaged && warning;
                st.last_publish_ms = now;
            }
            should
        };

        if publish {
            self.publish(
                Event::buffering_status(engaged, spooled, headroom, warning)
                    .with_attempt(inner.attempt_id()),
            );
        }
    }

    /// Publish a periodic streaming `Status` liveness heartbeat carrying the
    /// resolved `active_encode` (with the monotonic `frames_emitted` counter and
    /// `pipeline_playing`), so a consumer can detect frame advancement across two
    /// consecutive reads without waiting for a reconnect/start edge. A no-op with
    /// no active session; rate-limited to [`LIVENESS_HEARTBEAT_MS`]. Reads the
    /// session under `inner` and publishes outside the lock — `active_encode()`'s
    /// reads (the cached pipeline state and the relaxed liveness counter) are
    /// non-blocking.
    ///
    /// It is also where the program encoder's own restart/fault counters are
    /// polled (`engine::encoder_health`). That rides HERE rather than on a loop
    /// of its own for two reasons: the counters have no `g_object_notify`, so
    /// something must poll them, and they are read exactly when the status that
    /// carries them is built, so a heartbeat can never report a value older than
    /// its own tick. The read happens under `inner` alongside `active_encode()`'s
    /// existing element reads; the resulting warning is emitted after the lock is
    /// released, the same shape the publish already uses.
    pub fn liveness_status_tick(&self) {
        let now = self.now_ms();
        if now.saturating_sub(self.liveness_heartbeat_ms.load(Ordering::Relaxed))
            < LIVENESS_HEARTBEAT_MS
        {
            return;
        }
        let (restart, subject) = {
            let mut inner = self.inner.lock();
            if inner.quarantined()
                || (inner.attempt_owner.is_some()
                    && inner.state != cerastream_ipc::messages::StreamState::Streaming)
            {
                return;
            }
            let attempt_id = inner.attempt_id();
            let Some(session) = inner.session.as_mut() else {
                return;
            };
            let restart = session.observe_encoder_health();
            session.observe_retime();
            let subject = session
                .encoder_health_subject()
                .unwrap_or_default()
                .to_string();
            let active = Some(session.active.clone());
            let profile = session.active_profile.clone();
            let encode = session.active_encode();
            let preview = session.preview_encoder_realized();
            let audio = session.audio_report();
            // The proof's template follows the encode this heartbeat publishes.
            inner.refresh_live_proof(&encode);
            self.publish(
                streaming_status(active, profile, encode, preview, audio).with_attempt(attempt_id),
            );
            (restart, subject)
        };
        self.liveness_heartbeat_ms.store(now, Ordering::Relaxed);
        if let Some(delta) = restart {
            cerastream_core::jlog!(
                Info,
                "WARN encoder-restart: {subject} recreated its MPP context — \
                 encoder-restarts {} -> {} (+{}), kernel-faults {}",
                delta.previous_restarts,
                delta.restarts,
                delta.restarts_delta,
                delta.kernel_faults_report(),
            );
        }
    }
}

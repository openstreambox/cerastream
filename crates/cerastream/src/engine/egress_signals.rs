//! The pure signal and policy half of the egress worker (ADR-0009 §3.5, §5, §6.4):
//! when to declare the link down, how far a replay rewinds, and how loudly to say
//! so. Split from the worker loop so each half stays independently testable — none
//! of this touches a socket, a lock or a thread.

use cerastream_transport::PAYLOAD_FULL;

/// `SRTO_SNDDATA` depth (packets) at which the early detector fires. ≈263 KB ≈
/// 350 ms of 6 Mbps against a 4–13 packet steady state, so it trips ~450 ms after
/// an all-links-down event — about 4.7 s before `send()` admits anything is
/// wrong (ADR-0009 §3.5).
pub(crate) const SND_BUF_ALARM_PKTS: i32 = 200;

/// How many consecutive samples an unchanged RTT must corroborate the depth
/// alarm for. At the 20 ms cadence that is 200 ms of frozen RTT — long enough
/// that a single stalled ACK cannot trip it, short enough to stay inside the
/// ~450 ms detection budget.
pub(crate) const RTT_STALE_SAMPLES: u32 = 10;

/// Cadence of the worker's `transport.stats()` poll — the same 20 ms the bitrate
/// loop already uses, so the detector reads exactly the signal ADR-0009 §3.5
/// measured.
pub(crate) const STATS_POLL_MS: u64 = 20;

/// The shortest time after a hold in which the backlog is released in steps, and
/// the longest the release waits for a socket that takes nothing. A line that stays
/// too slow for the target must not be throttled for ever, as a backlog kept in the
/// ring never gets deep enough for the detector.
pub(crate) const RELEASE_MAX_MS: u64 = 4_000;

/// How much media, beyond one round trip, may wait in the socket during a release.
pub(crate) const RELEASE_AHEAD_MS: f64 = 250.0;

/// A backlog of fewer chunks than this is ordinary sending, not a backlog.
const RELEASE_DONE_CHUNKS: u64 = 8;

/// The release of a backlog into the socket that a hold kept.
///
/// libsrt retransmits a lost packet only when it has no new packet to send. A
/// backlog handed over at once therefore postpones every repair of what the cut
/// swallowed until the backlog is out, and by then the receiver has skipped it.
/// Keeping the socket shallow lets repairs through and leaves the backlog in the
/// ring, where the part that became too old can still be dropped.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Release {
    until_ms: u64,
    stuck_ms: u64,
}

impl Release {
    /// The release lasts for the latency, if that's longer than the minimum: what
    /// the hold kept has been sent or has expired by then.
    pub(crate) fn starting_at(now_ms: u64, latency_ms: u32) -> Self {
        Self {
            until_ms: now_ms + u64::from(latency_ms).max(RELEASE_MAX_MS),
            stuck_ms: now_ms + RELEASE_MAX_MS,
        }
    }

    /// The socket took media.
    pub(crate) fn moved_on(&mut self, now_ms: u64) {
        self.stuck_ms = now_ms + RELEASE_MAX_MS;
    }

    pub(crate) fn is_over(self, now_ms: u64, backlog_chunks: u64) -> bool {
        now_ms >= self.until_ms.min(self.stuck_ms) || backlog_chunks < RELEASE_DONE_CHUNKS
    }

    /// The oldest unsent media still worth sending: it needs half a round trip to
    /// reach the receiver inside the latency.
    pub(crate) fn age_limit_ms(latency_ms: u32, rtt_ms: f64) -> u64 {
        let one_way = if rtt_ms.is_finite() {
            (rtt_ms.max(0.0) / 2.0) as u64
        } else {
            0
        };
        u64::from(latency_ms).saturating_sub(one_way)
    }

    /// How many more packets the socket may take now. Less than one chunk is none,
    /// and an empty socket always takes one.
    pub(crate) fn room_pkts(
        target_bps: u64,
        min_rtt_ms: f64,
        snd_buf_pkts: i32,
        packets_per_chunk: usize,
    ) -> i64 {
        let rtt_ms = if min_rtt_ms.is_finite() {
            min_rtt_ms.max(0.0)
        } else {
            0.0
        };
        let bytes = target_bps as f64 / 8_000.0 * (rtt_ms + RELEASE_AHEAD_MS);
        let chunks = bytes / PAYLOAD_FULL as f64;
        let packets = (chunks * packets_per_chunk as f64) as i64;
        packets.max(packets_per_chunk as i64) - i64::from(snd_buf_pkts.max(0))
    }
}

/// How often an OPEN reconnect episode is pumped while the worker still has
/// productive work to do (a disk spool absorbing behind the ring). Bounding it
/// keeps the per-chunk `inner` lock traffic off the IPC's back; a blocked worker
/// pumps it every iteration instead.
pub(crate) const RECONNECT_POLL_MS: u64 = 20;

/// While the link stays down the edge log repeats at most this often, so the
/// per-chunk `eprintln!` that would otherwise fire ~570×/s at 6 Mbps becomes two
/// lines and a heartbeat (ADR-0009 §5).
const LINK_DOWN_LOG_REPEAT_MS: u64 = 5_000;

/// The `SRTO_SNDDATA`-depth + stale-RTT detector (ADR-0009 §3.5). Edge-triggered:
/// it reports the transition into the alarm, once, and re-arms when the signal
/// clears or a reconnect lands.
#[derive(Debug, Default)]
pub(crate) struct SendBufferDetector {
    last_rtt_ms: f64,
    last_peer_feedback: Option<u64>,
    stale_samples: u32,
    latched: bool,
    /// Deepest the buffer has been during the current stale-RTT run. A dead peer
    /// acks nothing, so depth only ever grows; anything shallower than this means
    /// the socket is still draining and the run is not evidence of a dead link.
    run_peak_pkts: i32,
}

impl SendBufferDetector {
    pub(crate) fn observe_peer_feedback(&mut self, feedback: Option<u64>) {
        if self
            .last_peer_feedback
            .zip(feedback)
            .is_some_and(|(previous, current)| current > previous)
        {
            self.stale_samples = 0;
            self.latched = false;
        }
        self.last_peer_feedback = feedback;
    }

    /// Feed one 20 ms sample; `true` exactly on the sample that declares the
    /// egress down.
    pub(crate) fn observe(&mut self, snd_buf_pkts: i32, rtt_ms: f64) -> bool {
        // A catch-up replay is deep AND stale-RTT too, so those two alone cannot
        // separate it from a dead peer. Drainage can: measured on the board, a
        // replay burst otherwise declares its own catch-up a link failure ~280 ms
        // after the reconnect that started it.
        if snd_buf_pkts < self.run_peak_pkts {
            self.stale_samples = 0;
            self.latched = false;
            self.run_peak_pkts = snd_buf_pkts;
            self.last_rtt_ms = rtt_ms;
            return false;
        }
        self.run_peak_pkts = snd_buf_pkts;
        if (rtt_ms - self.last_rtt_ms).abs() < f64::EPSILON {
            self.stale_samples = self.stale_samples.saturating_add(1);
        } else {
            self.last_rtt_ms = rtt_ms;
            self.stale_samples = 0;
        }
        let alarm = snd_buf_pkts >= SND_BUF_ALARM_PKTS && self.stale_samples >= RTT_STALE_SAMPLES;
        if !alarm {
            self.latched = false;
            return false;
        }
        if self.latched {
            return false;
        }
        self.latched = true;
        true
    }

    pub(crate) fn rearm(&mut self) {
        self.latched = false;
        self.stale_samples = 0;
        self.run_peak_pkts = 0;
        self.last_peer_feedback = None;
    }
}

/// How far back the replay resumes after a reconnect (ADR-0009 §6.4): the
/// packets still sitting in the send buffer at detection, plus `latency_ms` worth
/// of chunks — a packet can leave the send buffer and still be discarded by the
/// receiver's playout deadline, and the sender cannot tell the two apart.
#[must_use]
pub(crate) fn resume_rewind_chunks(
    snd_buf_pkts: i32,
    latency_ms: u32,
    max_bitrate_bps: u64,
    payload_size: usize,
) -> usize {
    let payload = (payload_size as u64).max(1);
    let in_flight = u64::try_from(snd_buf_pkts.max(0)).unwrap_or(0);
    let margin_bytes = u64::from(latency_ms).saturating_mul(max_bitrate_bps) / 8_000;
    usize::try_from(in_flight + margin_bytes / payload).unwrap_or(usize::MAX)
}

/// Edge-triggered, rate-limited link-state logging (ADR-0009 §5): one line when
/// the link goes down, one when it comes back, and at most one heartbeat every
/// [`LINK_DOWN_LOG_REPEAT_MS`] in between.
#[derive(Debug, Default)]
pub(crate) struct LinkEdgeLog {
    down: bool,
    last_ms: u64,
}

impl LinkEdgeLog {
    /// `true` when this call actually emitted a line.
    pub(crate) fn note_down(&mut self, now_ms: u64, why: &str) -> bool {
        let due = !self.down || now_ms.saturating_sub(self.last_ms) >= LINK_DOWN_LOG_REPEAT_MS;
        if due {
            cerastream_core::jlog!(Info, "egress link down: {why}");
            self.down = true;
            self.last_ms = now_ms;
        }
        due
    }

    /// `true` when this call actually emitted a line.
    pub(crate) fn note_up(&mut self, now_ms: u64) -> bool {
        if !self.down {
            return false;
        }
        cerastream_core::jlog!(Info, "egress link up: transport resumed");
        self.down = false;
        self.last_ms = now_ms;
        true
    }
}

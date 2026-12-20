<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

# cerastream

**Capture loss never stops the picture [EXISTS — host-verified; board rows per todo 17, all OWED, no board access this execution].**
Losing the last real camera mid-stream is typed black standby, not a raw error, a
restart into Idle or a colour-bars promotion; recovery keeps probing on slow lanes
for the whole session; composition and passthrough survive their primary/only
source's loss through an internal suspend/resume; a backup camera opens at its
real mode and reports it. **A previously-shipped in-graph black composition
floor was reverted at todo 17** (its board-verification row, R-F, was OWED
with no board access at all in this execution, and the plan's own floor
decision rule requires removing an OWED-or-failed floor) — composition
primary-loss recovery relies SOLELY on the suspend/resume transition below; a
primary loss genuinely freezes composition output for up to
`COMPOSITION_SUSPEND_GRACE_MS` before the secondary-only rebuild completes.
The canonical write-up is the section "…STANDBY, SUSPENSIONS, INTERNAL
TRANSITIONS" below; the policy record is
[`capture-leg-resilience.md` §9 to §12](../notes/capture-leg-resilience.md#9-standby--the-last-camera-never-stops-the-picture).
No board has run any of it.

**Capture-failover IPC contract [PARTIAL].** Schema `0.21.0` / bindings
`2026.9.11` (published 2026-09-23) add optional `active_encode.capture`, per-target source dimensions/rate,
and optional `failover_rate_policy` on start/reload/change. The engine now implements
standby and adaptation and advertises both feature tokens. Inside capture status,
TS token strings
are open and malformed blocks fall back to absent without losing the event; input
policy is closed. `INTERNAL_TRANSITION_WORST_CASE_BOUND_MS = 65_000` mirrors TS.
See [`schema.md` 0.21.0](../adr/schema.md#0210--capture-standby-suspension-and-backup-source-modes).
Merge the producer on main before CeraUI consumes new fields; never shadow wire types.

**Program-session retirement is retained [EXISTS].** A `change-config` teardown
deadline is not a capture-release receipt. `engine/retirement.rs` owns one retained
task in `Inner` before removing the live session from admission. The existing
supervision loop reaps it nonblockingly; start stays `AlreadyStreaming`, preview
activation stays `device-busy`, EDID stays capture-active, and audio-backend reload
remains next-session-only while retirement is outstanding. The worker includes
egress completion, Session field destruction and preview/meter handback. A failed
or panicked unwind remains fenced; watchdog pings are withheld until successful
release is reaped. The 5,000 ms teardown deadline, `rollback_failed` /
`teardown_timeout` vocabulary and wire Idle outcome are unchanged. Ordinary stop's
bounded-egress trade-off is unchanged. Host evidence and limits:
[`session-retirement.md`](../notes/session-retirement.md).

**Skip-to-live reporting:** `status.active_encode.skip_to_live` projects the
EXISTING `RingStats` counter: RAM backlogs that lost chunks to age in this session,
once each, not capacity drops or outages. Only the late chunks go. It is present for
software/passthrough too;
absent is unknown, zero is not loss-free delivery. Reconnect preserves it; replacing
the session resets it. No ring policy or journal event changed. Contract and tests:
[`skip-to-live-observability.md`](../notes/skip-to-live-observability.md).

**After a hold:** the worker releases the backlog in steps the socket can drain
(`Release` in `engine/egress_signals.rs`, `Releasing` in `engine/egress.rs`) and
stamps each chunk with its production time. Late chunks leave before the first send.
The age limit and the release use the latency the socket connected with, not the
requested one. Design and limits:
[`egress-reconnect-recovery.md`](../notes/egress-reconnect-recovery.md#after-the-hold-production-time-and-a-paced-release).

Raw capture classification is identity-based: only `0fd9:0066` plus the
corroborating Cam Link card name yields `camlink`. Other raw video is `raw_video`
(present, not streamable); capless video is `unknown`, except identified HDMI-RX.
Schema 0.19.0 / bindings 2026.9.9 (published 2026-09-18) require coordinated consumer rollout:
[classification decision and evidence](../notes/uvc-raw-classification.md).

Parent: [`../AGENTS.md`](https://github.com/CERALIVE/ceralive/blob/master/AGENTS.md)

**ADR-0009 drill interpretation:** `engine/egress.rs` already logs every successful
age-based skip-to-live; a missing IPC counter is not a missing instrument. Count
the exact event within one boot/PID/cell, never infer zero from positive ring
credit. The 78 ms clean floor is a historical HDMI/H.264 observation and the
81.063 s spool watchdog offset is relative to one cut's ping phase. See
[`transport-drill-20260919.md`](../notes/transport-drill-20260919.md) and
ADR-0009 §8.1.7 before retuning behavior to match either number.


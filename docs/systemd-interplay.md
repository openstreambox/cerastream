# systemd ↔ cerastream supervision interplay

The single reference for the systemd lifecycle windows that CeraUI's connect-retry
and notification-suppression logic reasons about (device-quality-wave2 Todo 28).
`cerastream` is a systemd-owned `Type=notify` daemon (ADR-0005); CeraUI **connects**
to its control socket and never spawns it, so CeraUI must model the OS-supervisor
timing to tell a transient restart apart from a terminal failure.

Values below are the authoritative directives in
[`packaging/systemd/cerastream.service`](../packaging/systemd/cerastream.service).
Keep this table and that unit in lockstep.

## Unit directives

| Directive | Value | Meaning |
|-----------|-------|---------|
| `Type` | `notify` | The unit reaches `active` only when the engine sends `sd_notify(READY=1)`. |
| `NotifyAccess` | `main` | Only the main PID may notify. |
| `Restart` | `on-failure` | systemd respawns on a non-zero exit **or** a watchdog timeout. A clean exit (code 0) is NOT restarted. |
| `RestartSec` | `5` s | Delay between a failure and the respawn. The control socket is **absent or stale for ~5 s** across a crash-restart. |
| `WatchdogSec` | `90` s | Time since the last accepted `WATCHDOG=1` notification before systemd kills the process (`Result=watchdog`) and `Restart=` respawns it. |
| `StartLimitIntervalSec` | `60` s | Crash-loop measurement window. |
| `StartLimitBurst` | `5` | ≥ 5 failures within `StartLimitIntervalSec` ⇒ systemd STOPS respawning and parks the unit `failed` — a terminal, operator-visible state. |
| `RuntimeDirectory` | `cerastream` | `/run/cerastream` (0750) holds `control.sock` and a fresh 0700 GStreamer plugin view and registry shared with encoder probes. systemd removes the directory on stop, including before restart. Preview uses loopback TCP. |
| `KillMode` | `process` | Only the main process is signalled. This lets libuvc's kernel-driver reattach helper finish. A helper that outlives one stop can make the next start log `Found left-over process … Ignoring`. The registry builder and encoder probe are separate, time-limited children. |
| `TimeoutStopSec` | unset (90 s default) | Service manager stop budget. The engine separately requests process exit 20 seconds after observing SIGTERM or SIGINT. See [shutdown limits](notes/session-retirement.md#known-stop-and-shutdown-limits). |

For direct runs without systemd's `RUNTIME_DIRECTORY`, the engine uses
`XDG_RUNTIME_DIR` or, if unset, `HOME`. The parent must belong to the
effective user and not allow group or other writes. The engine never searches
old views or uses `TMPDIR`. Normal shutdown drops its own view; after a crash,
standalone runs may leave a private `cerastream-gst-*` directory behind.

## The READY contract (what "active" means)

`READY=1` is sent as soon as the **control plane (the IPC control socket) is bound
and initial device enumeration has settled or reached its bounded wait**. See
`crate::run` and ADR-0005. **An idle daemon is fully ready.** Readiness does not wait
for a live stream: a non-streaming device must reach `active` at boot so systemd
ordering (`After=network-online.target srtla-send.service`) and the control socket
come up.

## The WATCHDOG contract

Readiness and watchdog eligibility are separate. A live session needs recent
program output and either recent accepted media sends or progress within a
bounded reconnect. Live and retained RAM sends and disk replay all count when
the transport accepts bytes, not when the receiver acknowledges them. Buffering,
failed writes and a handshake without media do not count as sends. The exclusive
egress worker performs reconnect and replay; the supervision loop does not wait
for them. See [ADR-0005](adr/ADR-0005-supervision.md) for the retry and handoff
deadlines.

Stalled production, stalled egress without retry progress, permanent rejection,
and exhausted retries suppress notifications. Idle is eligible only after any
outstanding retirement is reaped. A lifecycle-lock holder without progress (taking
the lock, entering transport connect, resolving the SRT host, returning from a
failed SRT dial, or returning from an inline audio-backend restore pass) suppresses
them in any state after twice the published change bound (130 s). The same limit
applies to a change's READY trial before that lock. The live loop's `frames-not-advancing` log label
also covers egress, retirement and stuck-change failures; it is not proof of an
encoder stall. A retirement that began while the engine was eligible is not reported
under that label while it is within its teardown budget (5 s): notifications are
withheld as before, and the attempt that falls due waits until the retirement ends,
fails or runs past the budget. One that began while notifications were already
withheld keeps their cadence. Withheld attempts follow the configured cadence; the first transition
back to eligible notifies immediately.

## Connect-error codes → which window is in play

`@ceraui/cerastream`'s `connect()` classifies a connect-phase failure onto
`CerastreamConnectionError.code`, and a handshake rejection onto
`CerastreamRpcError` (numeric + string `dataCode`). Map each to the lifecycle
window so retry/suppression can decide:

| Symptom | Binding surface | Likely window | CeraUI class (Todo 25) |
|---------|-----------------|---------------|------------------------|
| Socket path absent (ENOENT) | `CerastreamConnectionError.code === "absent"` | Boot before first bind, or the `RestartSec=5` gap during a restart. | `engine_unavailable` / `engine_restarting` |
| Socket present, connection refused (stale socket) | `CerastreamConnectionError.code === "refused"` | A crashed/`SIGKILL`ed instance left the socket; systemd is mid-`RestartSec`/re-`bind`. On rebind the server logs `replaced a stale control socket`. | `engine_restarting` / `engine_unavailable` |
| Any other connect failure (EACCES, …) | `CerastreamConnectionError.code === "unreachable"` | Misconfig / permissions — usually terminal. | `engine_unavailable` |
| Established connection dropped mid-request | `CerastreamConnectionError.code === "lost"` | The engine crashed after accepting; a restart is likely in flight. | `engine_unavailable` / `engine_restarting` |
| `hello` rejected (protocol/version mismatch) | `CerastreamRpcError` (`code` −32000, `dataCode` `cerastream.protocol.unsupported_version`) | Engine is UP but incompatible — deterministic. | `protocol_incompatible` |

## Suppression guidance for CeraUI (Todo 28)

- **Restart window.** After a crash, expect `absent`/`refused`/`lost` for roughly
  `RestartSec` (5 s) plus the engine's own boot-to-READY time. A bounded retry that
  spans this window recovers with no operator action — show a calm "engine
  starting…" state, not an error, while retrying.
- **Crash-loop ceiling.** Once systemd hits `StartLimitBurst` (5) failures within
  `StartLimitIntervalSec` (60 s) it parks the unit `failed` and stops respawning.
  Beyond this the socket stays absent indefinitely: a persistent `absent`/`refused`
  past the retry budget is TERMINAL (`engine_unavailable`) — escalate with a journal
  pointer (`journalctl -u cerastream.service`), do not keep suppressing.
- **`protocol_incompatible` is never retriable.** The same binaries never negotiate
  on retry — surface an update prompt, not a spinner.
- **Watchdog restarts** (streaming stall → `WatchdogSec=90` kill) present exactly
  like a crash-restart from CeraUI's side (a dropped connection then a restart
  window); the same suppression applies.

## References

- ADR-0005 — process supervision & reconnect (systemd is the sole restart authority).
- `docs/boot-parity-gate.md` — CHECK 1/2/3 (active, time-to-READY, watchdog restart).
- CeraUI `packages/rpc/src/schemas/streaming-lifecycle.schema.ts` — the taxonomy
  classes the codes above feed (`engine_unavailable`, `engine_restarting`,
  `protocol_incompatible`, …).

<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## ROBUSTNESS FIXES (2026-06-19)

### Detector-driven reconnect rechecks the original socket [EXISTS — host and OPi tested]

The early detector now observes cumulative peer ACK + NAK counts in addition to
RTT and backlog. Advancing feedback resets its stale window: repeated NAKs prove
the peer is requesting repair even when cumulative ACK progress and RTT are frozen.
This is internal `TransportStats` metadata, not a wire-schema addition and not proof
of media delivery. Missing, unchanged or regressed counters retain the existing
depth/RTT detector; hard send failures retain the reconnect path. The 200-packet
threshold and one-second deadline are unchanged. An Orange Pi H.265 reproduction
proved the engine originated SHUTDOWN while NAKs still arrived. The follow-up then
passed one-hour HDMI 4K59.94 rows for both codecs on `30f2299`, with zero decoded
PTS gaps over 25 ms and zero dropped packets in those acceptance rows. An earlier
H.265 hour on that same candidate had a separate 17-packet late-drop/decoder gap;
it remains recorded, not relabelled as a pass. The original board build was restored.

The egress detector is a suspicion, not permission to close a socket later without
checking it. `engine/transport.rs::ReconnectArm` checks fresh SRT stats on
every poll of a detector-armed episode, before and after the first reconnect deadline
(1000 ms). Successful stats plus either signal cancels the episode at once: a known,
non-negative `send_buf_pkts` below the alarm depth (only until the worker has probed,
see below), or the peer's cumulative ACK+NAK count above its value at the alarm. The
worker resumes only its unsent tail, without stop/start or the replacement-socket
rewind. At the deadline a socket libsrt still reports connected is held, not replaced
(`ReconnectEpisode::hold_due`, no backoff step spent), up to `DETECTOR_HOLD_CAP_MS`
(3000 ms) after the alarm. While held, the worker offers the original socket one
pending ring chunk every `HOLD_PROBE_MS` (250 ms) so a receiver whose uplink came back
sees the gap and NAKs it; a probe records no liveness and adds its packets to the
rewind depth. A probe goes out only while the socket's send buffer, read fresh, stays
within `HOLD_PROBE_MAX_SND_BUF_PKTS` (4096 packets, half of libsrt's default), so it
cannot wait inside libsrt past the cap, and never when a disk spool is configured: the
spool takes only the unsent tail, so a probed chunk would be lost if the spool engaged.
It pauses ordinary socket feeding during that backoff even when a disk spool is
configured.
Hard send failures, unreadable or failed stats and a hold that reaches the cap keep
the existing bounded reconnect path.
A Stop cancels the reconnect lane before the next socket read, which ends the hold and
its probes. The watchdog evidence of a hold is the cap fixed at the alarm plus one stall
window, so polling a hold cannot extend it.
No start-RPC phase, typed failure, retry budget, IPC schema or wire protocol changes.

The 200-packet threshold is unchanged and is NOT allocated-buffer saturation.
This fixes amplification of a transient interruption, not the initial network loss.
Item 28's bounded one-hour rows are now measured; the separate residual loss-recovery
observation is not claimed fixed. Tests, signal limits and board evidence:
[`docs/notes/egress-reconnect-recovery.md`](../notes/egress-reconnect-recovery.md).

Five behavior changes landed in the robustness pass. Each is documented here and in the
affected ADR. The code lives on separate `robustness/c*` branches; this docs branch
(`robustness/c-docs`) rides the same PR batch.

### C1 — RIST lifecycle guard (`crates/cerastream-transport/src/rist.rs`)

**Before:** `AtomicPtr<rist_ctx>` — `stop()`/`start()` could call `rist_destroy` inline
on the caller thread while a concurrent `send()` held a raw pointer to the same context
(use-after-free).

**After:** `parking_lot::RwLock<Option<Arc<RistHandle>>>` + a dedicated `rist-reaper`
mpsc thread.

- `send()` clones the session under the read guard, drops the guard, then
  serializes writes with that session's mutex. `stats()` reads its byte count
  and start time under the read guard without entering librist.
- `start()` / `connect()`: run with **no guard held** (avoids a deadlock if connect
  blocks).
- `stop()` / `Drop`: take the write guard only long enough to swap the slot to `None`,
  hand the old `Arc` to the reaper thread. The reaper calls `rist_destroy` only once
  `Arc::strong_count == 1` — never on the streaming thread, never while a live `send`
  holds a clone.

`parking_lot` is added to `crates/cerastream-transport/Cargo.toml` (dep + WHY comment).

### C7 — SRT socket lifecycle guard (`crates/cerastream-transport/src/srt_transport.rs`)

Same bug class as C1 on the SRT path. `AtomicI32` holding a raw `SRTSOCKET` was
swapped and `srt_close` called inline on the caller thread while `send`/`stats` threads
could still hold the old socket value.

**After:** `parking_lot::RwLock<Option<Arc<SrtHandle>>>` + a dedicated `srt-reaper`
mpsc thread. Pattern is identical to C1:

- `send()` and `stats()`: read guard → `Arc::clone` → release guard → FFI through clone.
  (`stats()` polls `srt_bstats` + `SRTO_SNDDATA` through the clone, unlike RIST's
  push-callback stats which only confirm a live handle.)
- `start()` / `srt_connect`: runs with **no guard held**.
- `stop()` / `Drop`: write guard to swap slot, old `Arc` to reaper; reaper calls
  `srt_close` once `strong_count == 1`. If either transport loses its reaper
  channel the final owner drops the handle instead.

`SrtHandle` is auto `Send + Sync`; no `unsafe impl` needed. A refused pacing
floor is retried on a send after one second; a new target can apply immediately.
`payload_size` moved from a top-level `AtomicUsize` on `SrtTransport` into
`SrtHandle::Live` (bound to the socket it was negotiated with).

### C10 — Reconnect on send failure (`crates/cerastream/src/engine.rs`)

**Before:** when the appsink callback's `tx.send()` returned `Err` (receiver dropped),
the engine returned `FlowError::Error` and waited for the watchdog/systemd restart path.

**After:** `tx.send()` `Err` raises a non-blocking `Arc<AtomicBool>` reconnect request
(Release store) in addition to returning `FlowError::Error`. The `run` loop drains it
each tick via `Engine::reconnect_tick()`, which advances one episode through the existing
`ReconnectController` (`cerastream-transport::reconnect`) by **at most one attempt per
tick**:

1. exponential backoff, carried as a *deadline* in `ReconnectSchedule` (the tick returns
   immediately until it comes due)
2. `transport.stop()`
3. `transport.start(cfg)`

On `ReconnectOutcome::Reconnected`, `FrameLiveness` is re-armed so the watchdog gets a
fresh stall window and the resumed flow is not immediately killed. On `Exhausted` or
`Permanent` (after the `with_defaults()` 10-attempt window), the engine publishes a
terminal `Event::Error { SrtConnectionLost }` and leaves liveness stalled, deferring to
the watchdog/systemd restart backstop.

`reconnect_tick` must **never block the supervision thread**, and does not hold `inner`
while working (watchdog pings and IPC calls take `inner`). It snapshots `{transport Arc,
cfg clone, episode, liveness Arc}` under a short lock, drops it, runs at most one connect
attempt, then re-acquires briefly to write the advanced episode back. `ReconnectEpisode`
(the controller + its schedule) derives `Copy`, making that copy-out/advance/copy-back
clean.

Releasing `inner` is necessary but **not sufficient** — the thread that pets the watchdog
and observes SIGTERM is the same thread that calls `reconnect_tick`. The bounded window
sums to ~181 s, past both `WatchdogSec=90` and the default 90 s `TimeoutStopSec`, so
sleeping it out inside one call made systemd SIGABRT the engine mid-window (no `WATCHDOG
withheld`, no `SrtConnectionLost`) and turned `systemctl stop` into a 90 s timeout +
SIGKILL. Keep the backoff a deadline; `drive_reconnect`'s blocking form is for the pure
conformance tests only.

### C8 — EOS handling (`crates/cerastream/src/engine.rs`)

**Before:** pipeline EOS messages in `bus_loop` were silently swallowed (no arm for
`gst::MessageView::Eos`).

**After:** `bus_loop` has an `Eos` arm that publishes
`Event::Status { state: Idle, streaming: false }` (ADR-0002, no new event types).
Emit-only: no auto-teardown or reconnect is triggered. The pipeline state after EOS is
left for the caller (IPC `stop` or watchdog) to handle.

### C9 — Encoder bitrate floor (`crates/cerastream/src/engine.rs`)

**Before:** the bitrate loop could compute a target of 0 kbps and call
`set_property("bitrate", 0)`. GObject clamps `x264enc`'s `bitrate` property to 1 at the
GLib layer, but the intent was wrong and other encoders may not clamp.

**After:** a `floor_bitrate_kbps(target, min) = target.max(min).max(1)` helper is
applied at all three encoder write sites:

- `bitrate_loop` (the 20 ms control loop)
- `reload_config` (live config reload; `min` applied before `max` so the floor sees the
  new minimum)
- `set_bitrate` (direct IPC command; ceiling computed in kbps space, then floored)

No config validation change: sub-100 kbps values are not rejected at parse time. The
floor is a runtime clamp only.


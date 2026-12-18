<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## EGRESS SPOOL RING (Tasks 29–32) [EXISTS]

A disk-backed bounded **spool ring** at egress, default **OFF**. It is an
**app-side** ring (`crates/cerastream/src/spool/`), **not** a GStreamer buffer
element — it sits BESIDE the `appsink → transport` path, never inside the
pipeline, so it can never block upstream capture/encode. The egress topology
stays `mpegtsmux → appsink → libsrt FFI` UNCHANGED. Task 29 shipped the seam,
Task 30 the discontinuity rewrite, **Task 31 the all-links-down engage + drain
coordination**, **Task 32 the buffering `Status` event + disk-usage telemetry**
(below).

- **Flag + keys** (`[spool]` in `crates/cerastream-core/src/config/mod.rs`):
  `enabled` (default `false`), `max_bytes` (default `1073741824` = 1 GiB =
  `SPOOL_MAX_BYTES`), `data_reserve_bytes` (default `536870912` = 512 MiB =
  `SPOOL_DATA_RESERVE_BYTES`), `dir` (default `/data/ceralive/spool`). Legacy-INI
  migration parity in `config/ini.rs`.
- **Effective budget** = `min(max_bytes, free(dir) − data_reserve_bytes)`, read
  live via a `statvfs` free-space probe (injectable for tests). `0` ⇒ the
  reserve is breached (low-space).
- **Producer**: `attach_appsink` in `engine/pipeline.rs` counts production and
  pushes into `CatchUpRing`. Only the egress worker sends, reconnects and moves
  data to disk. Without a spool, a failed send stays in the bounded RAM window.
- **Engagement**: On a failed or short live send, `egress_chunk_guarded` sends
  only the unaccepted suffix to the configured disk tier and requests reconnect.
  `egress_loop` also engages it
  when an unsent backlog ages out while down but not terminal. The early
  detector needs elevated `SRTO_SNDDATA` and stale RTT. A falling queue or
  advancing peer feedback resets the stale run. A smaller valid queue or a peer
  that answers again allows recovery on the original socket without rewind, up to
  3000 ms after the alarm. A worker with a spool sends no hold probes.
- **FIFO replay**: `reconnect_step` opens a drain on recovery or replacement.
  `drain_spool` runs `drain_step` on the worker in 50 ms slices, not fixed
  batches. It transfers the RAM backlog to the disk tail between slices.
  `drain_tick` is a test shim. `DiskSpool::drain_next` disengages under the
  ring lock when caught up. A read error retires the whole queue before
  returning to live. A failed send keeps the unaccepted suffix ahead of
  later records for the next reconnect.
- **Watchdog**: `EgressCtx::send_media` records positive transport acceptance
  at completion, including replay. That is not proof of receiver delivery.
  Buffering, drops and handshakes never advance that counter. After startup,
  `Session::watchdog_healthy_at` requires recent production and either recent
  acceptance or an unexpired reconnect allowance. Terminal reconnect fails it.
- **Buffering `Status` event + disk-usage telemetry (Task 32)** — `buffering_tick`
  (driven by supervision) publishes a `Status` event over the IPC event bus.
  A down link, unsent RAM backlog or engaged spool means
  `buffering: true` with `spooled_bytes` + `data_headroom_bytes`; drain/recover →
  `buffering: false`; plus a `disk_warning` flag once spool usage crosses
  `SPOOL_WARN_PERCENT` (80%) of the effective disk budget. Byte totals combine
  RAM and disk. It is **rate-limited** — only
  edges and a 1 s heartbeat while buffering reach the bus (the SRT-stats cadence),
  never every iteration (`BufferingState` holds the last-published snapshot). The
  IPC contract is **additive**: the four fields are new optional members of the
  existing `Status` event (`Event::status`/`Event::buffering_status` in
  `cerastream-ipc`, mirrored in the `statusEventSchema` Zod), so existing
  `@ceraui/cerastream` consumers are unaffected.
- **LOW-SPACE** (`free(dir) < data_reserve_bytes` ⇒ budget `0`): `try_spool`
  returns `DroppedLowSpace` (drop incoming, producer never blocks); the ring keeps
  draining.
- **Bounded ring / drop-oldest**: fixed-size segment files (`SEGMENT_BYTES` =
  4 MiB) with an in-memory index; at budget the oldest segment is evicted (ring
  overwrite, never blocks the producer). Each record is a `u32`-LE length prefix +
  chunk or its unsent suffix. Live and replay paths offer
  at most one effective transport payload per send so
  an error on a later part cannot hide acceptance of an earlier part.
- **Discontinuity marking**: `Session.drain_first_packet` spans slices.
  Preserve every payload byte on RAM rewinds, disk replay and gaps inside
  a queue. Set an existing adaptation flags byte's high bit or send a separate
  adaptation-only TS packet first. Its PID matches the following payload and
  its counter precedes that payload's counter modulo 16. Never count a marker
  as media progress, liveness or disk usage. `Segment.gaps` tracks offsets
  until replay or eviction. See [egress](../EGRESS.md).
- **Cannot fill `/data`**: 1 GiB ring + 512 MiB reserve against the 2048 MiB
  `/data` floor (`image-building-pipeline/docs/partition-contract.md`).
- **`libc`** is added to the bin (`statvfs(3)` only, libc-only like `sd-notify`,
  so it still cross-compiles to the aarch64 image).

Anti-patterns: don't put the spool in the GStreamer graph (it must never block
upstream); keep segments on `/data`; never send or write segments from the
appsink or supervision loop; never hold the engine or spool lock across a send;
don't disengage before replay catches up unless abandoning an unreadable queue.


# Periodic glibc free-page reclamation

**Implementation candidate, not an RSS-row pass.** Todo 31's literal
`slope <= 0 KiB/cycle` remains unproven for this change. Neither its 20-cycle nor
its separate 40-cycle OPi HDMI+BRIO census was run: the board was idle and
reachable, with HDMI locked, but the BRIO was absent from both V4L2 and USB.
No candidate was installed and no board service was restarted. Rock was not
contacted. The PR must remain open for review and hardware qualification.

**Status update, 2026-09-20.** The paragraph above describes the state at merge
time. The OPi HDMI+BRIO census was run afterwards on the merged artifact, and a
synthetic-source Rock matrix beside it: `periodic` lowers the resident level
measurably but the literal slope stays positive at 40 cycles on both boards,
and the investigation was then closed as an accepted trade-off. Numbers,
limits and the decision record are in
[`host-memory-cycles.md`](host-memory-cycles.md#closeout-2026-09-20-accepted-as-a-documented-low-severity-trade-off).

## Policy

`CERASTREAM_ALLOCATOR_POLICY` is still parsed once before GStreamer/Tokio start.
The default on `target_os=linux,target_env=gnu` is `periodic-thresholds` (since
December 2026, before that `periodic`), and `system` everywhere else. Explicit
`system` restores the no-tuning/no-trimming behavior and `periodic` the former
default. The `arena`, `thresholds`, `trim`, and `combined` experiments retain
their allocator effects and do not acquire a periodic timer.

`periodic-thresholds` fixes `M_TRIM_THRESHOLD` and `M_MMAP_THRESHOLD` at 128 KiB
at startup ([why](#why-the-thresholds-are-fixed-too)). Both periodic policies call
`malloc_trim(0)`:

- Every **30 seconds**, driven by the existing 200 ms supervision loop, while
  idle or streaming. There is no frame callback and no additional polling thread.
  Work runs on the existing Tokio blocking pool, outside every engine lock and
  outside the watchdog/IPC executor. At most one periodic job is queued/running;
  missed intervals are skipped, never replayed in a burst.
- After ordinary stop/shutdown has torn down and **dropped** the session, on the
  existing blocking teardown worker. This reuses PR #173's hook and returns the
  released graph's reusable pages without waiting for the next timer. It is not
  inserted into the bounded `change-config` transaction.

Dropping the maintenance owner aborts queued work. An already-running native
call is not cancellable; the existing runtime shutdown timeout bounds waiting,
not the call itself. A concurrent ordinary stop can also trim: glibc provides
thread safety, but this does not eliminate allocator-lock contention.

Every completion logs `allocator-trim: trigger=periodic|session-drop
released=true|false elapsed_us=N`. `released` is the native boolean return,
**not bytes**; false is a normal no-pages-to-release outcome, never a failed stop.
Journal timestamps and `elapsed_us` allow subsequent board measurements to
locate trim windows. Worker failure is warned, not silently dropped.

## Why explicit trimming

The existing [OPi census](host-memory-cycles.md#real-board-follow-up-2026-09-19-the-growth-is-allocator-high-water-mark)
found reclaimable free pages in 33 arenas. glibc's `malloc_trim(0)` visits all
arenas and can discard whole free pages inside chunks, not only arena tops. It
does not free live objects, change the allocation strategy, or promise to empty
per-thread tcache. Thirty seconds is a conservative initial cadence, **not an
empirically established optimum**. Stop-time reclamation handles the known
large lifecycle release without making periodic work more frequent.

`M_ARENA_MAX` reduces the number of independent free pools, but can increase
allocation contention and does not dismantle arenas already created.
`M_TRIM_THRESHOLD` controls automatic top-chunk trimming; it is not equivalent
to explicitly discarding interior free pages, so the trim stays.

## Why the thresholds are fixed too

`malloc_trim(0)` discards free pages inside the chunks of every arena, but it
shortens the *top* of the main arena only. Another arena shrinks when a free pushes
its top over the trim threshold, and glibc raises that threshold by itself: freeing
one mapped block of up to 32 MiB sets the mmap threshold to its size and the trim
threshold to twice that. A freed 1080p NV12 frame (3.1 MB) is enough. From then on
such buffers can come from the arenas of the streaming threads, and what is free at
the top of those arenas stays resident. Every session starts new threads, which
share up to 8 arenas per core (64 on an RK3588).

Setting either threshold switches that adaptation off. A buffer above 128 KiB that
does not fit into free arena space then gets a mapping of its own, which goes back
to the system when it is freed, on whichever thread that happens. A lower trim
threshold also shortens the other arenas more often. The price is mapping and
zeroing pages for such a buffer.

Measured on a ROCK 5B+ (RK3588, glibc 2.41) with a 1080p30 H.264 camera over SRT
that left and came back 200 times, same schedule in each run. RSS is taken with the
picture on, in the first camera session and over the last five:

| Policy | Dials of an absent camera | RSS first session | RSS after 200 returns | Arena memory | Memory in use |
| --- | --- | --- | --- | --- | --- |
| `periodic` | unpaced | 85 MB | 207 MB | 17 to 239 MB | 22.7 to 23.4 MB |
| `thresholds` (no trim at all) | unpaced | 84 MB | 135 MB | 16 to 60 MB | 22.0 to 24.3 MB |
| `periodic` | every 200 ms | 84 MB | 175 MB | 20 to 153 MB | 24.1 to 23.1 MB |
| `periodic-thresholds` | every 200 ms | 85 MB | 91 MB | 16 to 31 MB | 22.8 to 23.0 MB |

The last two rows differ in the policy only. Their engine also paused between dials
of an absent SRT publisher, which is a separate change; fewer dials alone do not
stop the growth.

"Memory in use" is `uordblks + hblkhd`. It stays level, so the growth is free memory
that the process keeps. These runs cannot exclude a leak of a few kilobytes per
session, and they say nothing about 4K input. After an absence of up to 3 s the
picture was back within a median of 3.0 s in all of them.

Sources: [malloc_trim(3)](https://man7.org/linux/man-pages/man3/malloc_trim.3.html),
[mallopt(3)](https://man7.org/linux/man-pages/man3/mallopt.3.html),
[glibc tunables](https://sourceware.org/glibc/manual/html_node/Memory-Allocation-Tunables.html),
[Tokio JoinSet](https://docs.rs/tokio/1.53.1/tokio/task/struct.JoinSet.html).
Context7 retrieval was attempted but its quota was exhausted; authoritative docs
were used directly. The existing GNU-only FFI wrapper is reused; no new library,
plugin, MPP change, signal handler, preload, or IPC schema is introduced.

## Evidence boundary

The board preflight on 2026-09-19 reported glibc **2.41**, kernel
`7.2.0-ceralive-rk3588`, HDMI 3840x2160 progressive/59.94, engine
`2026.9.5+b08f1b5` SHA-256
`3f208b2301046e732d59344393a6f2064de2dc101bc11db8a0620211d823e850`,
PID 1327535, NRestarts 0, boot
`6c11aa3d-2f71-434a-bd29-4fdfd748c8d6`. No Logitech USB device was present.
The engine differs from the prior census's released `153031f1…` binary:
a future comparison needs a fresh baseline, not an attribution across that change.

The earlier trim control's byte-identical `uordblks` proves no live-allocation
change **during those calls**, not across all cycles. Its measured steady-state
live slope was +6.60 KiB/cycle. Likewise `VmRSS - arena - hblkhd` is only a residual
proxy: arena address-space accounting is not arena residency after page discard.
No claim that every byte of RSS growth disappears follows from either finding.

Host tests cover interval boundaries, delayed ticks without catch-up, one pending
job, explicit opt-out profiles, real native invocation, and intact live bytes.
The real-binary integration test waits for the unshortened 30-second event and
then checks IPC and graceful exit; forcing its scheduler to `system` makes it
fail on the missing event. These are mechanism proofs, **not hardware throughput
or RSS-slope proofs**.

Verification on this tree: seven focused allocator tests passed; the real process
test completed in 30.70 s (`released=true`, native call 33 µs on this host).
Separate synthetic 20/40-cycle ownership tests recorded exactly 20/40 stop trims
and balanced pipelines/pools. Native build and `clippy --all-targets -D warnings`
passed. The aarch64 release build with `webrtc` passed with a maximum GLIBC_2.39
import against the device's 2.41 ceiling. Miri passed three pure policy tests but
refused the unsupported foreign `malloc_trim` call; the focused ASAN test passed
with leak detection disabled. ASAN allocator behavior is not glibc RSS evidence,
and no non-glibc target was compiled in this verification.

## Required hardware rerun

Restore the OPi HDMI+BRIO fixture and acquire one continuous canonical OPi lock;
do not borrow Rock. Keep `census.sh`, `rpc.pl`, `rss-control.pl`, original live
session dwell times, fixed +3-second post-stop samples, 250 ms lateness ceiling, HDMI-primary
and BRIO-secondary 1080p30 PiP/H.265 parameters unchanged. Resolve devices afresh;
the old harness refuses a moved HDMI index rather than silently sampling another
node. Candidate selection/provenance in the launcher must be explicit, never
bypassed by deleting unrelated runtime drop-ins.

Compare fresh matched engine processes with `system` and `periodic`, separately
for **20 and 40 cycles**, changing only the policy. Report all-cohort OLS slopes
without discarding warmup or rounding toward zero. Preserve independent validity
controls: loaded dma-buf occupancy, zero post-stop occupancy, decoded frame counts,
media bytes, HDMI lock, boundary lateness and one PID. Capture output inter-frame
arrival timing across trim windows and matched untrimmed windows; presentation
timestamps or a successful decode alone cannot exclude a wall-clock hitch.
Keep the runtime-only diagnostic shim out of both arms unless it is identically
armed in both. No RSS, dma-buf, decoded-frame, or trim/jitter qualification is
claimed until those measurements exist.

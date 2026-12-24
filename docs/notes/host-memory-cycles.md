# Host lifecycle ownership and allocator policy

Item 31's literal `RSS slope <= 0` row still **fails as written** on both boards
under every tested policy, and as of 2026-09-20 that residual is an
**accepted, documented trade-off** rather than an open investigation; see the
closeout section at the end of this note. No resident-byte budget is adopted
here. The two RGA ownership leaks were fixed in gstreamer-rockchip #37/#38; the
later Rock campaign and three 2026-09-19 source audits ruled out a further
accumulating allocation site. Nothing here reopens that hunt.

## A runnable, non-vacuous ownership criterion

```sh
python3 scripts/check_memory_cycles.py check /tmp/cerastream-memory-unique-run
```

Use a new output directory per run; existing transcripts are never overwritten.
The CI Rust job runs this command separately from nextest, because a process-wide
GStreamer tracer cannot run alongside unrelated tests in a shared libtest process.
It requires Linux procfs, the normal Rust/GStreamer build prerequisites,
`fallbackswitch`, x264 and the MPEG-TS plugins. Missing prerequisites fail, not skip.

The probe drives real `EngineControl::start/stop`, synthetic 1280x720/30 video,
the Generic H.264 encoder and MPEG-TS appsink. Only transport is replaced by a
counting sink; each cycle must deliver three nonempty encoded TS chunks. Audio
is explicitly video-only, preview has no consumer, and no device monitor starts.

For every stop, creations must have occurred and cumulative creations must equal
destructions for **pipelines and buffer pools**. The tracer also observes allocator
objects and checks them when exercised. This host uses a process-global system
allocator initialized before tracking: `allocator_exercised=false` explicitly
means the per-cycle allocator arm was **not exercised**, not an RGA allocator pass.
The address map contains only outstanding identities, removes them on destruction,
and refuses reused-live addresses. It neither enumerates allocation sites nor
uses glibc `uordblks` as a live-payload count.

The same checker must reject a second process that retains one real pool per
cycle: survivors 1/2/3, nonzero exit. A compilation failure, missing sample, missing
counter, unchanged counter, or unrelated panic is not a successful negative control.
The normal 20-cycle process must pass. No RSS observation can excuse a survivor.
An isolated allocator control also constructs three fresh DMA-BUF allocator
objects (no device or FD is opened): the same checker rejects retained counts 1/2/3, then
observes 3 destructions after releasing the handles. That tests the allocator
instrument without pretending the synthetic engine created an RGA allocator.
This is stronger than a slope test **for the observed ownership classes**; it is
not an all-heap leak detector and does not claim plugin behavior unavailable here.

## Product-side opt-in allocator experiment

This section records the original experiment. The newer production default is
[`periodic-thresholds`](allocator-maintenance.md): Linux/glibc runs with the fixed
128 KiB thresholds below and trims on a 30-second cadence and after ordinary
session destruction. The five explicit profiles below retain
their allocator effects, so the historical comparison remains reproducible.

`CERASTREAM_ALLOCATOR_POLICY` is parsed once in `main`, before engine/GStreamer/
Tokio workers. At the time of this experiment, unset meant `system`, with no
allocator API calls. Invalid values fail startup; explicitly requested non-system
policies are refused outside Linux/glibc, where unset still selects `system`.

| Value | Startup `mallopt` | After ordinary stop/shutdown session destruction |
|---|---|---|
| `system` | none | none |
| `arena` | `M_ARENA_MAX=4` | none |
| `thresholds` | `M_TRIM_THRESHOLD=131072`, `M_MMAP_THRESHOLD=131072` | none |
| `trim` | none | `malloc_trim(0)` |
| `combined` | all three settings above | `malloc_trim(0)` |

The call runs on the existing blocking teardown worker, **after `drop(session)`**.
The bounded config-change teardown is unchanged; no trim is inserted into a live
stream or into that transaction's published deadline. Trim returning zero means
no pages were releasable, not an error. A test-only call counter proves the stop
hook ran once per stopped session on trim profiles and zero times otherwise.

No policy override is enabled in packaging and no release/version/production dependency pin changes.
The matching GStreamer allocators binding is test-only, for the negative control.
Combined tuning is **opt-in**, not a new device default: an arena cap can increase
contention, fixed thresholds disable glibc's adaptive thresholds, and trimming
can cost time or have no effect on cached chunks. Host cycle latency is recorded;
sustained hardware throughput/preview contention still needs qualification.

References: [mallopt(3)](https://man7.org/linux/man-pages/man3/mallopt.3.html),
[malloc_trim(3)](https://man7.org/linux/man-pages/man3/malloc_trim.3.html).

## Fixed before/after measurement

```sh
python3 scripts/check_memory_cycles.py measure /tmp/cerastream-memory-matrix-unique
```

Three fresh-process repetitions of the five policies, in normal, reversed and
rotated order: 4,800 cycles. The sampler only reads post-stop
`/proc/self/smaps_rollup` `Rss:`. It never tunes or trims. All 320 samples stay in
each transcript. `summary.csv` reports OLS slopes for the **first 20** and all
320 cycles, endpoints, maximum RSS and median cycle time. Cycle 0 is separately
recorded, not fitted: it is not a completed stream. No warmup samples are removed.
Ambient malloc/preload/tracer overrides are refused rather than silently erased.

2026-09-18, x86-64, glibc 2.44, GStreamer 1.28.7, debug test build:

| Policy | First-20 slopes, three runs (KiB/cycle) | Median 20 | Median 320 |
|---|---|---:|---:|
| system | 1419.368, 1840.277, 2285.311 | 1840.277 | 165.620 |
| arena | 279.711, 1924.902, 2650.674 | 1924.902 | 98.534 |
| thresholds | 294.283, 249.988, 304.033 | 294.283 | 22.243 |
| trim | 312.728, 89.949, 997.137 | 312.728 | -38.620 |
| combined | 41.976, 49.976, 33.296 | 41.976 | 3.431 |

Predeclared collapse rule: all treatment first-20 slopes below all system slopes,
and median reduced at least 75%; otherwise `NO-MEASURABLE-GAIN` under this rule.
Combined is **COLLAPSES-RESIDUAL**, a 97.719% median reduction. Thresholds and
trim also meet the rule; arena alone is **NO-MEASURABLE-GAIN** in the acceptance
window despite lower long-window slope. This does not mean statistical equality.
Combined's maximum post-stop resident size across all three 320-cycle runs was
34,708 KiB; that is a measurement, **not a passing budget**. All ownership runs
balanced 320 pipelines and 960 pools. These short Generic/x264 cycles are not
the Rock's two-source RGA/H.265 composition workload; their slopes are not
comparable to its +94.854 KiB/cycle.

## Two gaps remain open

1. **Fragmentation is not proven.** Neither RSS reclamation nor the Rock's tcache
   accounting proves free chunks failed to satisfy requests. Closing that claim
   requires direct request-size/free-chunk/reuse evidence, not another RSS fit.
2. **Coverage does not transfer.** The Rock receipt was synthetic plugin ownership,
   not full cerastream IPC/preview/transport. This host probe adds real engine
   lifecycle coverage but uses counting egress and no preview/IPC clients. Closing
   the full row requires artifact-bound real IPC, preview and transport lifecycle
   evidence on each required board, including independent OPi evidence. None is
   inferred here and no board was contacted for this work.

   Gap 2's OPi half was measured on 2026-09-19; see the next section. Gap 1 is
   untouched by it.

## Real-board follow-up (2026-09-19): the growth is allocator high-water mark

Everything above this heading was measured on a synthetic x86-64 host harness and
said so. This section is the real-hardware measurement that the earlier sections
explicitly did not have. It was taken on the shipped, untuned engine, under the
full IPC/preview/transport lifecycle on real capture hardware.

**Verdict: the post-stop RSS growth is glibc allocator high-water mark. It is
reclaimable and it is not a leak.** The mechanism is ordinary glibc behavior
(per-thread arenas keep freed chunks resident until trimmed); what is new is that
it is now measured, on the board, as the cause of the specific slope this note
has been tracking. Nothing here is a novel allocator finding.

### Tuple and method

- Board: Orange Pi 5 Plus (OPi). `cerastream 2026.9.5` (sha `153031f13af…`),
  kernel `7.2.0-ceralive-rk3588`, released librga R1 `1.10.5+ceralive.1`,
  gstreamer-rockchip plugin `.6`, `librockchip-mpp1 1.5.0-1`,
  `gstreamer1.0-libuvcsrc 2026.9.0`, boot id `6c11aa3d…`, kernel taint 0
  throughout. Same boot id as the 40-cycle census that preceded it, so this is a
  controlled continuation, not a fresh board state.
- Workload: real HDMI (`/dev/video0`, `snps_hdmirx`, locked 3840x2160) plus a
  Logitech BRIO (`/dev/video1`) in `composition.pip-top-right`, driven over the
  real control IPC. 602 to 604 decoded HEVC frames per cycle.
- Run `run-20260919T063921Z`, `RUN_DONE rc=0`. 55 cycles: 40 pristine, then 10,
  then 5, with a `malloc_trim(0)` between blocks. 0 cycles INVALID. One engine
  PID (`965435`).
- Instrument: a `malloc_census.so` shim (sha256 `70d78b8680e3656b…`) that exports
  no symbols and interposes nothing. It reads `mallinfo2()` and calls
  `malloc_trim(0)` on `SIGRTMIN+0` (34) and `SIGRTMIN+1` (35), signal numbers read
  off the board rather than assumed (cerastream owns SIGUSR1 for its debug-stall
  hook and was never at risk). Armed through a runtime-only
  `/run/systemd/system/cerastream.service.d/95-allocator-census.conf` drop-in;
  the A/B slot was never touched and the shim was confirmed unmapped afterwards.
- The shim did not change what it measured. All-40 OLS `+357.883` KiB/cycle
  against the prior unshimmed run's `+343.417`; steady-state c11 to 40 `+148.181`
  [+87.35, +209.01] against `+178.051` [+150.66, +205.45], overlapping CIs.
  Threads 24 = 23+1 and fds 57 = 55+2, both constant with slope `0.0000`: the
  shim is a constant offset (its one thread and two `FILE*`s), not a growth
  source.

### Decomposition of the pristine 40-cycle growth

Total post-stop RSS growth over cycles 1 to 40: **+20,400 KiB**.

| Component | Delta | Share | Meaning |
|---|---:|---:|---|
| `fordblks` | +17,129 KiB | 84.0 % | free chunks held by arenas, not in use |
| `uordblks` | +511 KiB | 2.5 % | live allocations |
| `hblkhd` | 0 (constant 736 KiB) | 0 % | mmap'd chunks |
| non-malloc RSS | +2,760 KiB | 13.5 % | everything `mallinfo2` cannot see |

`uordblks` on the pre-registered steady-state window (c11 to 40) grows
**+6.60 KiB/cycle** (t=17.37), late/whole ratio 0.42, so it is saturating. Its
share of the steady-state RSS slope is 6.60 / 148.181 = 4.45 %. The analyser's
verdict on the pristine cohort is NOT LIVE.

The non-malloc component was checked rather than assumed. `mallinfo2` is blind to
direct `mmap` (MPP/RGA, dma-buf, thread stacks), and the tool warned that malloc
covered only 52.5 % of RSS. The blind half was computed per cycle as
`VmRSS - arena - hblkhd`: 27,044 KiB at c1, 26,168 at c10, 30,028 at c20, 29,804
at c40, **28,580 at c55**, lower at c55 than at c20. It is step-then-flat and
declining, not growing. `VmSize` was perfectly constant at 2,395,572 kB from c10
to c40, reproducing the prior run, and dma-buf objects were 0 after every stop.

### The decisive measurement: four independent trims

`malloc_trim(0)` cannot free live memory, so `uordblks` must not move across a
trim. It was **byte-identical before and after all four calls**. That control is
what makes the RSS deltas readable.

| Trim after | RSS returned | Share of free pool |
|---|---:|---:|
| 3 cycles (throwaway validation engine) | 8,560 KiB | 54.7 % |
| 40 cycles | **12,832 KiB = 12.53 MiB** (RSS 62,732 to 49,900) | 48.8 % |
| 50 cycles | 11,996 KiB | 46.5 % |
| 55 cycles | 11,708 KiB | 49.0 % |

The 12,832 KiB reclaimed after 40 cycles is **62.9 % of this run's own 40-cycle
growth** and **66.9 % of the 19,188 KiB the preceding unshimmed 40-cycle census
measured**, released by one call, repeatably, after the series had appeared to
plateau.

Regrowth closes the argument. **One** cycle after the 40-cycle trim recovered
76 % of what the trim released (c41 = 59,628 KiB from 49,900), and one cycle
after the 50-cycle trim recovered 92 % (c51 = 60,068 from 49,084). Freed leaked
memory does not come back; a working set does. The pre-registered prediction
expected regrowth over 5 to 10 cycles, and the observed single-cycle recovery is
the stronger form of the same signature.

### Three readings that look wrong and are not

1. `fordblks` barely moves across a trim while RSS drops about 12 MiB (identical
   at tags 911 and 921). That is the high-water signature, not a contradiction:
   `malloc_trim` applies `MADV_DONTNEED` to whole free pages inside free chunks,
   so the chunks stay on the free lists and only their residency is given up. An
   unchanged `fordblks` does not mean the trim did nothing.
2. `heaps` = **33, constant across all 55 cycles**. The pre-registered prediction
   said 8 to 16. The miss is the mechanism: 33 per-arena free pools, each trimmed
   independently, is exactly what produces a ~25.6 MiB `fordblks`
   (`fordblks/arena` = 81.4 %). That is the quantity `M_ARENA_MAX` and
   `M_TRIM_THRESHOLD` act on, and it is consistent with the host-only 97.719 %
   slope reduction the `combined` policy showed above.
3. The 52.5 % malloc-coverage warning was closed by the non-malloc computation in
   the previous section, not by argument.

### Pre-registered falsification test

Scored 6/7. Ratio 0.42 < 0.50 PASS; `uordblks` slope 6.60 < 36 KiB/cycle PASS;
arena count 33 vs 8 to 16 MISS (see above); `fordblks` 25.6 MiB >= 8 PASS;
`fordblks/arena` 81.4 % >= 20 % PASS; trim 12.53 MiB inside the predicted 8 to
20 MiB band PASS; regrowth in 1 cycle vs 5 to 10 PASS. The falsifier
(`uordblks` >= 89 KiB/cycle AND ratio >= 0.50) was not met: the steady slope is
13.5x below that threshold, the final-15-cycle slope 60.5x below it.

### What this settles, and what it does not

- **Settled:** the positive post-stop RSS slope on this board and tuple has a
  measured, non-leak cause. This is real-board evidence for the same mechanism the
  host-only experiment above measured on a synthetic harness, and it supersedes
  that experiment's "not board-tested" caveat for the OPi full-IPC workload.
- **Not settled: the `RSS slope <= 0` acceptance row.** It still fails as
  literally written (`+357.883` KiB/cycle all-40, `+148.181` steady-state). This
  finding explains why the slope is positive; it does not make the numeric
  criterion pass, and no criterion, threshold or cycle count was changed. The
  proposed replacement criterion and the 64 MiB resident budget remain
  owner-gated and unadopted.
- **Not flat:** `uordblks` grows +6.60 KiB/cycle steady and +1.47 KiB/cycle over
  the final 15 cycles (c40 6,008 to c55 6,030 KiB, +22 KiB total). That is
  consistent in magnitude with the already-recorded ~2.6 KiB/cycle clean-teardown
  residue and far below the falsification threshold, but it is non-zero. Whether
  it is bounded over thousands of cycles is not answered here.
- **Not board-validated: the remediation.** `CERASTREAM_ALLOCATOR_POLICY=combined`
  (the opt-in above) is the available lever if the free-pool footprint is ever
  worth reducing operationally. This run measured the **shipped, untuned**
  allocator only. The policy has not been tried on this board or tuple, and its
  throughput and preview-contention cost on hardware is unmeasured. That is a
  clearly separate follow-up, not something this note claims.
- **Not transferred:** one board, one tuple, one 55-cycle run. Nothing here
  qualifies a Rock, another tuple or a fresh image. Gap 1 (fragmentation) is
  untouched.

### Harness note for future RSS-domain cohorts

This run verified each session's decoded-frame count with `ffprobe` inline and
deleted the `.ts` afterwards, forced by disk (55 files of ~11 MB against
1,078,268 KiB free). That reclaims clean file-backed pages between cycles and
made this run's `VmRSS` noisier (residual sd 3,085 KiB). It cannot perturb the
allocator counters, which are bookkeeping rather than residency, so the verdict
stands. A future cohort whose primary variable is RSS must keep the
batch-verify-at-end pattern.

Evidence lives in the image-pipeline orchestration tree:
`.omo/evidence/task-31-opi-allocator-census-20260919/REPORT.md` and
`run-20260919T063921Z/{board.tar,census-out/cerastream.965435.tsv,census-out/cerastream.965435.xml}`,
plus `analysis-census.log` and `analysis-rss.json`. Instrument source:
`cerastream-rss-classification/allocator-census/`.

## Closeout (2026-09-20): accepted as a documented, low-severity trade-off

This is the terminal entry for the post-stop RSS investigation that ran from
2026-09-16 to 2026-09-20. Todo 31's literal `RSS slope <= 0` acceptance row
does not pass on either supported board under any policy that was tested, and
the orchestrator and the human operator have jointly decided to stop
investigating and record the residual growth as an accepted, known trade-off.
That is a scoped risk decision, not a scientific closure. This section is
written so that a reader who sees nothing else understands what was tried,
what is proven, what is still genuinely open, and why the work stopped here.

### What is established

**The dominant mechanism is glibc per-thread arena high-water retention, and it
is reclaimable.** The 2026-09-19 real-board decomposition in the section above
is the intervention-backed finding: over 40 pristine OPi cycles the post-stop
RSS grew +20,400 KiB, of which `fordblks` (free chunks held by arenas, not in
use) accounted for +17,129 KiB, or 84.0 %, while live `uordblks` accounted for
+511 KiB. One `malloc_trim(0)` after cycle 40 returned 12,832 KiB (12.53 MiB),
with `uordblks` byte-identical before and after all four trims, and the
released residency came back within one cycle (76 % after the 40-cycle trim,
92 % after the 50-cycle trim). Freed leaked memory does not return; a working
set does. Nothing in the later runs contradicts this.

**The final clean OPi result (real HDMI + BRIO composition, 2026-09-20).**
Six fresh-process cohorts on the unchanged PR #188 artifact
(`cerastream 2026.9.5+ae2f2c9`, SHA256 `da40f115…`, kernel
`7.2.0-ceralive-rk3588`, glibc 2.41, one boot id across all six), 0 of 180
acceptance cycles invalid, 605 to 609 decoded HEVC frames per cycle, zero
post-stop DMA-BUF objects every cycle. All-cohort OLS, KiB/cycle:

| Arm | 20 cycles | 40 cycles | Literal `slope <= 0` |
|---|---:|---:|---|
| `system` (no tuning, no trim) | +571.365 | +263.648 | FAIL / FAIL |
| `combined` (arena cap 4, 128 KiB thresholds, trim after session drop) | +110.286 | +20.840 | FAIL / FAIL |
| composed: `periodic` + the same three glibc tunables via environment | **-40.159** | +72.995 | **PASS** / FAIL |

Maximum post-stop RSS: `system` 56,300 / 58,320 KiB, `combined` 40,496 /
40,792 KiB, composed 40,224 / 42,768 KiB (20 / 40 cycles). Each fresh process
started from the same baseline (`system` c1 = 40,872 and 40,816 KiB), so the
20- and 40-cycle numbers are separate processes, not one series extended. The
one PASS is a single 20-cycle process whose 40-cycle sibling fails; it does not
clear the two-length criterion the run preregistered. Evidence:
`.omo/evidence/task-31-combined-opi-20260920/REPORT.md` and
`run2/independent-ols.json`.

**The final clean Rock result (synthetic source, 2026-09-20).** Same artifact,
production slot B, one boot, 180 of 180 primary cycles valid, FD and thread
slopes exactly 0 in every cohort, zero post-stop DMA-BUF objects. All-cohort
OLS, KiB/cycle:

| Arm | 20 cycles | 40 cycles | Post-stop RSS range, KiB |
|---|---:|---:|---|
| `system` | +450.565 | +94.808 | 34,092 to 43,892 / 34,104 to 42,324 |
| `combined` | +57.104 | +32.300 | 32,100 to 36,708 / 31,668 to 36,056 |
| tuned `periodic` (glibc tunables + the shipped timer) | +41.477 | +27.615 | 31,544 to 35,656 / 31,616 to 35,356 |

Every slope is positive; all six FAIL. Evidence:
`.omo/evidence/task-31-rock-synthetic-run-20260920/REPORT.md`, `summary.txt`
and `per-cycle.tsv`.

**Why the Rock run used `videotestsrc` and why that is admissible here.** The
Rock had no Osmo attached at the time (the pre-mutation cached-sysfs inventory
found no `2ca3:0023` and no `/dev/video1`), and the task was explicitly barred
from opening, probing or manipulating that camera. The measured mechanism is
session-lifecycle and allocator-level: it is the residency of arena free pools
across `start`/`stop`, not a property of any one capture source. The synthetic
leg still drives the real RK3588 `rgaconvert`, `fallbackswitch`, hardware H.265
encode, `mpegtsmux` and loopback SRT at 1920x1080/30, so the allocation pattern
the allocator sees per session is the real one minus the capture driver. That
makes the run a valid characterization of the policy effect on this board. It
is not a substitute for a real-UVC, composition or preview-client
qualification, and the report says so. The Rock's synthetic slopes are lower
than the OPi's real-camera slopes at every arm, which is consistent with a
per-session working set that scales with what the session allocates.

**Three source-code hunts found no accumulating allocation, and one unrelated
real bug.** All three were read-only audits recorded in
`.omo/notepads/media-stack-convergence/decisions.md` under 2026-09-19:

1. A hypothesis-free pattern sweep across all six `cerastream` crates,
   `gstreamer-rockchip` and `librga` for explicit leaks, growable
   statics, grow-without-eviction collections and refcounted clones into
   collections. It verified matching eviction for the meter emit queue, the
   preview and WebRTC session maps, the device registry, the catch-up ring and
   spool, `gstkmsallocator::mem_cache`, `gstmppenc::frames` and
   `gstmppdec::ready_frames`. The three "grows without visible eviction" shapes
   it named (the finite-keyed `encoder_probe.rs` cache, the switching engine's
   per-source-id state, and a per-format-tuple `GArray` in the RGA plugin) are
   bounded by construction and none matched the OPi rate.
2. A five-axis Rust heap-ownership audit of the engine (Arc cycles, unbounded
   channels, no-eviction caches, buffer accumulation, escaped
   `Weak::upgrade`), closed negative: the two genuine `Arc<Mutex<Inner>>`
   back-edges are severed by `stop_locked` before teardown joins, the one
   `unbounded_channel` is `webrtc`-gated behind a WebSocket the drills never
   open, and the `EventBus` ring saturates once at about 410 KiB and contributes
   nothing afterwards.
3. An audit of the librga userspace and the island's kernel handle path, which
   found no process-side cache or pool that grows across session lifecycles;
   the only handle store is the kernel's deduplicated, explicitly released
   `memory_idr`.

The one real defect surfaced alongside this work is `gst_rga_convert_stop()`'s
unbounded ownership-drain loop in the RGA converter, introduced with the async
quarantine at `455ee6f8`. It is fixed in `gstreamer-rockchip` PR #47 (a
five-second monotonic stop deadline with an element-independent fence
quarantine), which at the time of writing is an open draft with one gate
review APPROVE and green hosted CI on both suites; it is not merged. It is
unrelated to the RSS slope by magnitude and by shape: a stuck stop is a
multi-second stall on a single cycle, whereas the measured growth is a smooth
few-hundred-KiB drift per cycle, and no RSS cohort ever showed such a stall.
Post-stop boundary lateness was 10 to 40 ms against a 250 ms ceiling in every
one of the 360 clean cycles, and the Rock per-cycle stop latency sat between
343 and 405 ms.

### Real-world magnitude

The per-cycle slopes on the real-camera OPi workload, untuned or under the
shipped `periodic` default, fall in a band of roughly +250 to +450 KiB per
completed start/stop cycle (`system` +263.6 at 40 cycles, the 2026-09-19
census +357.9 over 40, `periodic` +292.6 / +252.9 at 20 / 40 in the matched
rerun). The tuned arms and the synthetic Rock arms sit well below that. A
straight-line projection at that band, which is pessimistic because in five
of the six arm pairs above the 40-cycle slope is smaller than its 20-cycle
sibling (the exception is the OPi composed arm, whose 20-cycle slope was
negative to begin with):

| Stream start/stop cycles | Per month | At +250 KiB/cycle | At +450 KiB/cycle |
|---|---:|---:|---:|
| 1 per day | 30 | 7.3 MiB | 13.2 MiB |
| 3 per day | 90 | 22.0 MiB | 39.6 MiB |
| 10 per day | 300 | 73.2 MiB | 131.8 MiB |

For the usage patterns these devices actually see, that is a few MiB to a few
tens of MiB per month of extra resident memory in one process, on top of an
observed post-stop maximum of about 58 MiB untuned. A heavy operator who
cycles ten times a day every day is the one row where the straight-line
number reaches three figures, and that is precisely the case where the next
property matters.

### Full recovery on restart, unconditionally

Every cohort in both matrices started from a fresh process, and every fresh
process began at the same baseline regardless of how far its predecessor had
grown: OPi `system` c1 = 40,872 KiB after a 20-cycle run that ended at 56,300,
and 40,816 KiB for the 40-cycle run that ended at 58,320; Rock `system` c1 =
34,092 and 34,104 KiB. The retained memory is arena free-pool residency inside
one process. A `cerastream.service` restart, a watchdog respawn, or a device
reboot returns it to zero. Nothing persists to disk, nothing is carried across
processes, and there is no accumulation across restarts.

### What this decision does not claim

- **It does not claim the residual is bounded.** The dominant component is
  proven reclaimable, and `uordblks` is small (+6.60 KiB/cycle on the
  2026-09-19 steady-state window), but whether the non-reclaimable remainder
  is bounded over thousands of cycles is not answered. The 2026-09-19
  synthesis memo (`.omo/evidence/task-31-rss-synthesis-20260919/MEMO.md`)
  shows that a settling transient plus a small constant drift reproduces the
  measured 20/40 slope pairs exactly, and that two slopes carry no information
  about an asymptote. That question is left open on purpose.
- **It does not claim PR #188 passes the criterion.** `periodic` measurably
  lowers the resident level (OPi maxima 40,224 to 42,768 KiB composed versus
  56,300 to 58,320 KiB untuned) and it stays in place as a partial mitigation.
  It does not make the literal slope non-positive at 40 cycles on either board.
- **It does not claim any functional impact was found.** Across the 360 clean
  cycles there was no crash, no hang, no data corruption, no invalid cycle,
  no kernel taint, no fault signature, and every session delivered its media
  in full. This is a bounded resident-memory accounting question and nothing
  else.
- **It does not adopt a resident-byte budget or change the criterion.** The
  literal row stays FAIL as written. No plan checkbox moved.

### The decision

The orchestrator and the human operator explicitly agreed, together, to stop
investigating and accept this as a documented, low-severity trade-off. The
grounds are the four facts above: the mechanism is measured and mostly
reclaimable, three independent source audits found nothing to fix, the
magnitude under real usage is a few MiB to tens of MiB per month, and a
restart clears all of it. Continuing to chase a literal `slope <= 0` on a
saturating-but-positive series would spend board time on a criterion the
synthesis memo already showed is a poor stand-alone test of boundedness. The
`periodic` default shipped in PR #188 remains the mitigation in force; the
`combined` tuning stays opt-in and is not promoted.

### If the literal criterion is ever revisited

The synthesis memo's own proposal is the documented path, and it is recorded
here as a proposal rather than an adopted contract: replace the sign test with
a resident-byte budget (its candidate figure is 64 MiB = 65,536 KiB post-stop,
uninstrumented, from cycle 1 onward) and qualify it with three independently
restarted 320-cycle cohorts per required board on one hash-identified
artifact and its declared capture/codec/preview/audio workload, retaining
every sample with the existing media, DMA-BUF, PID, HDMI-lock and lateness
gates, and reporting the OLS slopes as diagnostics rather than as a veto. That
qualification has not been run. Whoever reopens this should pair the RSS
campaign with a matched `mallinfo2`/allocator-XML diagnostic cohort so that a
small continuing live component can be told apart from free-pool residency,
and should not re-run the three source audits above.

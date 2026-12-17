# Preserve an SRT socket that recovers during reconnect backoff

Status: [EXISTS] — host-tested policy fix; board validation outstanding.

## Defect and scope

The egress worker could declare a link down from elevated `SRTO_SNDDATA`, stale
RTT and non-decreasing depth, pause sending, then unconditionally stop/start the
transport 1000 ms later. Closing the old SRT socket emits SHUTDOWN even if it has
recovered by then. The supplied host investigation recorded both endpoints
CONNECTED and sender depth zero immediately before that close, followed by the
receiver becoming BROKEN.

This change addresses the engine **amplifying a transient interruption into a fatal
disconnect**. It does **not identify what causes the initial interruption on the
Orange Pi**. That upstream trigger remains unmeasured, and **item 28 remains
blocked**. Neither bench board was contacted for this change; the supplied packet
reproduction was not rerun here.

## Deadline policy

`engine/egress.rs` records the depth of a detector alarm and stops offering bytes
to the original socket during backoff, whether or not an optional disk spool is
configured. Already-engaged spooling can continue absorbing the ring's tail.

`engine/transport.rs::ReconnectArm::poll` shares the production reconnect schedule
and reads fresh stats on every worker poll up to and including the existing first
deadline, before `stop()`:

| Fresh observation | Before the deadline | At the deadline |
|---|---|---|
| SRT stats succeed, depth is known and `0 <= depth < alarm_depth` | Cancel the episode and retain the socket | Same |
| Connected but depth is unchanged or growing | Keep waiting | Stop/start as before |
| Stats fail, depth is absent or negative | Keep waiting | Recovery unproven; stop/start as before |
| Episode came from a hard send failure, not a detector alarm | Keep waiting | Unchanged reconnect policy |

The first version read the stats only at the deadline. A stall of a few hundred
milliseconds, just long enough to trip the detector, then held the stream for the
rest of that second although the peer had already acknowledged the backlog. SRT
stamps a packet when it is submitted, so the hold moved the timestamps and receiver
latency could not hide it: viewers saw a gap of about one second.

A cut that ends close to the deadline is a race, not a decision. The deadline is
absolute, but each poll's stats read is followed by a relative 20 ms worker sleep,
and lock and sampling time shift the last read before the deadline. A cut that ends
about one second after the alarm can therefore fall on either side of it. In one
bench series, three of twelve 1.3 s cuts were replaced instead of released early and
took about one second longer. That is attributed to this race in the unchanged
deadline path, but those runs did not record cut end, first returning ACK, final
read and handshake times, so the attribution is plausible, not proven. Neither the
replacement counts nor the aggregate gaps show whether the early release makes the
race more or less likely; repeated boundary runs with those four timestamps would.

The alarm-depth candidate is consumed by that cancellation or at the deadline, even
if the subsequent start fails. It cannot leak into a replacement socket's retry window. There is no
extra timer, busy-wait, deadline extension or unbounded deferral. Existing attempt
limits, exponential backoff and terminal/watchdog escalation remain intact.

`Recovered` is an engine-local outcome, distinct from replacement success. It
re-arms the detector and unblocks sending but does **not** rewind retained-sent
chunks into the surviving socket. Liveness and the resumed-streaming announcement
still require a successful send, not merely the recovery verdict. No start-RPC
phases, typed capture failures, IPC/binding schemas, CeraUI retry agreement or
SRT/SRTLA wire protocol changed.

### What the signal proves

The SRT adapter's `stats()` calls `srt_bstats()` before reading `SRTO_SNDDATA`.
CeraLive libsrt rejects `bstats` on a disconnected, broken or closing socket
([source](https://github.com/CERALIVE/srt/blob/2b9443dd5481e5bc009b52c15d084a61b2f774b5/srtcore/core.cpp#L7746-L7751)).
Consequently success plus lower depth establishes an internally connected socket
and reduced backlog at that moment. It does not prove receiver delivery or future
reachability. SRT can also remove queued packets through too-late packet drop
([statistics contract](https://github.com/CERALIVE/srt/blob/2b9443dd5481e5bc009b52c15d084a61b2f774b5/docs/API/statistics.md#L600-L614)).
It does that inside a send call, and the worker makes none while it is blocked, so a
drop during the backoff itself is not expected to lower the depth.
The worker therefore resumes ordinary monitoring and sending; a subsequent real
failure still reconnects. This is not an ACK-confirmed delivery guarantee.

## Threshold assessment — separate tuning proposal, not implemented

`SND_BUF_ALARM_PKTS = 200`, ten stale-RTT samples and the 20 ms cadence are unchanged.
At 1316 payload bytes, 200 packets hold about 263 KB: approximately 350 ms at
6 Mbit/s, but 175 ms at 12 Mbit/s. That fixed packet count neither measures libsrt's
allocated capacity nor establishes a time-to-overflow bound. An unchanged RTT
estimate is not itself a last-ACK timestamp. The diagnostic now says **elevated
backlog**, not **saturating**.

For a separate measured tuning change:

- Use `byteAvailSndBuf` with the effective `SRTO_SNDBUF` capacity (matching units
  and libsrt's allocation accounting) to describe actual capacity pressure.
- For link-loss suspicion, combine sustained lack of ACK progress with queue
  growth/age and socket state. Correlate ACK activity with `pktSndDrop`/`byteSndDrop`
  so local expiry cannot masquerade as delivery.
- Calibrate observation duration and headroom across bitrates, latency settings,
  replay bursts and reverse-path interruptions. Use cumulative counters or a
  single sampling owner: the bitrate loop and egress worker both currently call
  `srt_bstats(clear=1)`, so independent delta readers would steal observations.

No replacement threshold or observation duration is justified by this fix's host
tests alone. Changing one here would conflate trigger tuning with the proven
unconditional-close defect.

## Regression evidence

Before any production edit, on integration parent `bdb050f` with only the new test:

```text
$ cargo test -p cerastream recovered_during_detector_backoff_keeps_the_original_socket -- --nocapture
egress link down: send buffer saturating (SRTO_SNDDATA) with a stale RTT
egress link up: transport resumed, replaying the catch-up window
assertion `left == right` failed: a recovered socket must not be closed
  left: 1
 right: 0
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 544 filtered out
```

After the fix, the survivability suite passes **48 tests**, including seven new
tests: recovered-backoff worker tests with and without a configured spool, the
dead-link worker test (failed first replacement followed by a successful retry),
and four virtual-clock deadline tests. The recovered worker tests assert zero
stop/start calls, resumed sending, a closed episode and byte-exact unsent-tail
delivery with no duplicate replay. The deadline tests exercise partial/full drain,
stalled/growing/invalid/absent depth, failed stats and a non-detector send failure;
they assert no close at 999 ms and one decision at 1000 ms. Three later tests cover
the early release: the next poll after the backlog drops cancels the episode, a
silent, unknown or broken socket still waits for the deadline, and the production
worker sends again within 500 ms of a short stall. A fourth drives one episode through
an unchanged depth at 0 ms, a failed read at 20 ms and a reduced depth at 40 ms, and
asserts the release at 40 ms, so a regression that probes less often than every poll
fails it.

```bash
cargo test -p cerastream engine::transport_survivability_tests -- --nocapture
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all
```

Host gate environment: the initial workspace run failed the unrelated decodebin
pad-link test. A `GST_DEBUG=2` rerun showed automatic selection of `nvh264dec`,
which failed every frame with `CUDA_ERROR_NO_DEVICE`. This host has an installed
`openh264dec` factory but no `avdec_h264`. The host-only gate uses the
process-scoped `GST_PLUGIN_FEATURE_RANK=nvh264dec:0` override to exclude the
unusable CUDA decoder from autoplugging; it does not change a test, device config,
plugin installation or production decoder policy. The normal soak duration is
unchanged (`CERASTREAM_E2E_SECS` unset).

## Remaining scope

The synchronized capture below settles first-close direction, and the final rows
meet the one-hour criterion. The initial network packet-loss trigger and the separate
late-drop observation remain distinct from the engine's premature close; neither is
claimed fixed merely because a subsequent bounded row passes.

## Peer feedback during loss recovery (2026-09-13)

The subsequent Orange Pi HDMI H.265 drill settled close ordering with captures on
engine loopback, the board uplink and the receiver host, all with zero kernel capture
drops. The engine alarm at 08:45:42.312471 UTC preceded its loopback SHUTDOWN at
08:45:43.317236. The same packet left the uplink at .321587 and reached the receiver
at .322754; receiver input I/O error followed at .422355. Measured board-minus-host
clock bounds before/after the row fit inside [-1.733, +0.227] ms. The sender's
reconnect decision, not receiver termination, closed this session.

During that terminal interval, cumulative ACK progress stopped at a missing data
sequence, but repeated NAKs reached the engine. A frozen RTT is therefore not
equivalent to a silent peer. The initial alarm's pause was followed by catch-up and
another alarm. The follow-up feeds cumulative received ACK + NAK counts from the
existing SRT stats read into the detector; an advancing count resets its stale
window. No new socket operation, retry delay, queue threshold or wire field is added.
Missing/unchanged/regressed counters do not reset that window. This is evidence of
peer activity only, not a claim that outstanding media was delivered. Hard send
failures and the original reconnect-deadline fallback remain intact.

The detector regression first failed at tick 10 under a 60 ms peer-loss-report
cadence with depth 450 and RTT 22.641 ms. A separate production-worker regression
fails when the feedback-consumption line is removed. Existing deadline tests stay
unchanged. The one-hour H.265/H.264 acceptance rows are recorded below.

Encoded-frame comparison, not an average-rate inference: the failing H.265 row had
79 I-frames (median 188,358 B, maximum 296,792 B), while the retained prior H.264 row
had 930 (median 51,007 B, maximum 162,894 B). Both had exactly 120-frame GOP spacing.
The H.264 comparison is historical, not a simultaneous identical-scene control;
larger HEVC bursts are measured, but are not by themselves proof of the initial
packet-loss cause. The fixture has one active Ethernet uplink and establishes no
multi-link bonding result.

## One-hour board acceptance

Orange Pi 5+, sole HDMI capture `/dev/video0`, 3840×2160 at 60000/1001 fps,
one active board Ethernet uplink, SRTLA receiver followed by ffmpeg/ffprobe.
The receiver host's route is Wi-Fi: this is not an end-to-end wired fixture.
Receiver latency remained pinned at 1500 ms. No SRT buffer threshold, latency,
late-drop, retransmission setting, encoder GOP or driver setting was changed.

Candidate: `2026.9.2+30f2299`, running-executable SHA-256
`fcc13dfd76a832129d4777987434c7312ef4bccee8e5c6169bfab7bda03160ac`.
Built from the isolated branch based on `d3b80da`, deployed through the documented
staging route, explicitly restarted, and `/proc/<MainPID>/exe` hash-matched before
each Start. The following are separate complete rows, not stitched windows:

| Row (UTC Start click → receiver process exit) | Decoded span | Frames | RX loss / drop / NAK | Sender retransmissions |
|---|---:|---:|---|---:|
| H.264, 10:24:24 → 11:24:35 | 3604.984711 s | 216,084 | 891 / 0 / 250 | 1,254 |
| H.265, 11:25:36 → 12:25:46 | 3604.984711 s | 216,084 | 1,249 / 0 / 472 | 1,881 |

Both rows have the same complete-media-second FPS histogram: 216 seconds at
59 frames and 3,388 seconds at 60 frames. Maximum decoded PTS gap is 16.689 ms;
non-monotonic PTS and gaps over 25 ms are both zero. There are no steady-state
demux or decoder errors. ffmpeg logged parameter-set acquisition errors before
opening its output; those startup messages are retained and are not counted as
steady-state decode success. Every captured packet stream reported zero kernel
capture drops.

Both rows stopped **by design** at ffmpeg's 3605-second media limit. Packet evidence
shows receiver-origin SHUTDOWN at 11:24:34.156674 and 12:25:45.623420 respectively;
the engine's later send failure is the consequence of that planned close. No natural
termination beyond the limit is claimed. The actual ffmpeg/tee/ffprobe pipeline
statuses were `0 0 0`, captured immediately after that pipeline.

The same-candidate frame-size comparison retains 1,801 I-frames per row and exactly
120-frame GOP spacing: H.265 median/max 142,948/307,584 B versus H.264
64,116/155,872 B. Engine-to-proxy UDP traffic, including protocol headers and
retransmissions, averaged 3.264 versus 3.538 Mbit/s over the captures; its 10 ms
window p99/max was 7.504/72.896 versus 6.477/53.645 Mbit/s. These are wall-clock
transport bursts, not measurements at the MPP encoder's output pad.

### Failed runs remain failures

Before the follow-up, H.265 failed at 241.391 and 156.289 progress seconds; H.264
also failed naturally at 1629.111 decoded seconds. H.264 is therefore not immune;
the earlier 30-minute planned stops did not prove a codec-specific boundary.

The first full H.265 hour on `30f2299` stayed connected without a detector alarm or
reconnect but lost 17 packets, causing a 1.434778-second decoded gap. That row is a
media failure. The originals were present at board loopback and uplink, absent at
receiver ingress; repeated NAKs reached the engine but no corresponding retransmit
preceded sender DROPREQ. Stock libsrt 1.5.6's pending-original priority is consistent
with starvation, but continuous pending-original state was not instrumented, so
that library mechanism is **not a confirmed cause**. No tuning was used to hide it.
The unchanged-candidate H.265 repeat above passed despite 1,249 reported losses.

### Instrument resolution and restoration

Engine observation interposed only its existing stats calls; receiver stats used a
20 ms sampler, and both logged `srt_close` as an event. IPC subscriptions were
event-driven; sender telemetry retained its native one-second publication cadence,
with its stats file observed every 20 ms. Packet captures, not sample proximity,
settled first-close direction. Receiver sample p99 was below 21 ms in both final
rows, but isolated host scheduling gaps reached 55/136 ms; a strict maximum 50 ms
sampling guarantee is not claimed. Engine merged-sample maximum stayed below 23 ms.
The failed ordering row's measured clock bounds are above; final post-row
board-minus-host offsets were -1.324 ±0.579 ms and -1.791 ±0.540 ms.

After the drill, the candidate extension and instrumentation drop-in were removed,
and original config, capture state and authorized keys were byte-restored. Both
services were running on original `2026.9.2+5261ecc`; its running-executable SHA-256
again matched `01f48e13a53279179310ed8bfe2d4d947480c914c35cbc5be4fdeb6cdf00b096`.
This is validation evidence, not a release or device-image publication claim.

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
and reads fresh stats on every worker poll of a detector-armed episode, before any
`stop()`:

| Fresh observation | Before the deadline | At or after the deadline |
|---|---|---|
| SRT stats succeed, depth is known, `0 <= depth < alarm depth` and no probe was sent | Cancel the episode and retain the socket | Same |
| SRT stats succeed and the peer's ACK+NAK count moved past its value at the alarm | Cancel the episode and retain the socket | Same |
| Connected, but neither signal moved (or one is absent or reset) | Keep waiting | Hold the socket and probe it every 250 ms, up to 3000 ms after the alarm; then stop/start |
| Stats fail (broken, closing or unreadable socket) | Keep waiting | Stop/start at that poll |
| Episode came from a hard send failure, not a detector alarm | Keep waiting | Unchanged reconnect policy |

The first version read the stats only at the deadline. A stall of a few hundred
milliseconds, just long enough to trip the detector, then held the stream for the
rest of that second although the peer had already acknowledged the backlog. SRT
stamps a packet when it is submitted, so the hold moved the timestamps and receiver
latency could not hide it: viewers saw a gap of about one second. (Packets now carry
their production time, see [below](#after-the-hold-production-time-and-a-paced-release).)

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

### Holding a connected socket through a cut

Replacing the socket at the first deadline made a 2 s cut cost about 6 s of
picture. On a bench line (8 Mbit/s, 20 ms each way, SRTLA feed, `srt-live-transmit`
receiver, 2 s latency) a cut of 2.0 s starting at 30.0 s stopped data at 30.8 s; the
detector alarmed at about 30.7 s and the deadline at about 31.7 s still fell inside
the cut. `stop()` lost its SHUTDOWN to the cut, and the new connect's handshakes went
unanswered from 31.8 s to 34.7 s, while the receiver kept repeating its last ACK to
the closed socket from 32.06 s on, about 20 per second. The receiver serves one
caller and accepts the next only after the old session times out on its side
(`SRTO_PEERIDLETIMEO`, 5000 ms after the last data): the handshake was answered at
35.8 s, data resumed at 35.9 s and the decoder resynchronised on a new stream around
37.9 s. The old socket was still connected throughout and would have carried the
stream again from about 32.1 s.

Two changes follow. A detector-armed episode does not replace a socket that libsrt
still reports connected when the deadline comes: it holds the due attempt without
spending a backoff step and decides again on every poll. And the release no longer
waits for the depth to fall. After a cut the depth cannot fall while the worker is
blocked: the receiver reports no loss for packets it never saw, and nothing new is
sent that would reveal the gap. The receiver does repeat its last unanswered ACK
about every RTT once the line is back, so a cumulative ACK+NAK count above its value
at the alarm releases the egress, on the same socket. The detector alarm only fires
after ten 20 ms samples without such feedback, so the count stands still at the
alarm by construction.

A cut that took only the uplink defeated that release. The receiver had heard
nothing since the cut and had no gap to report, and the sender sent nothing while
it was blocked, so the count stood still after the line came back. On the bench
line a 1 s uplink-only cut held the socket to the 5000 ms cap and then replaced it:
6.5 s without picture, against 3.1 s when the socket was replaced at the first
deadline. So the worker now probes a held socket: while a detector alarm blocks
it and no disk spool is configured, it sends one pending ring chunk every 250 ms
(`HOLD_PROBE_MS` in `engine/egress.rs`). A probe that reaches the receiver shows it
the gap, the receiver NAKs the loss at once, and the moved count releases the
egress on the same socket. A probe records no liveness and keeps the egress down;
it is marked sent in the ring and its packets are added to the rewind depth, so a
later replacement still replays it. Once a probe went out, a smaller backlog no
longer counts as an answer: a send lets libsrt drop its own packets older than the
drop threshold from the same buffer, which lowers the depth with no peer involved.

A probe uses the same send path as regular media, with the same discontinuity marker
and the same handling of a partial send: what the socket accepted is trimmed from the
ring record, and the next send carries only the rest. Once a Stop has cancelled the
reconnect lane the worker neither polls nor probes the held socket.

Two limits keep a probe from costing more than it helps. A probe is a plain send,
and a send that does not fit the socket's send buffer waits inside libsrt, where
the worker would never reach the cap. So the worker reads `SRTO_SNDDATA` before
each probe and skips it unless the depth plus the chunk stays within 4096 packets
(`HOLD_PROBE_MAX_SND_BUF_PKTS`, half of libsrt's default 8192; cerastream does not
set `SRTO_SNDBUF`). Only the worker adds to that buffer, so the depth can only fall
between the read and the send; an unknown depth skips the probe. libsrt drops its
own expired packets on every send, so at the shipped bitrates a cut's backlog
stays far below the bound and keeps its probes. And a worker with a disk spool
configured sends no probe: a probe marks its chunk sent, and when the cut outlasts
the catch-up window the spool takes only the unsent tail and its resume floor keeps
a replacement from replaying the probed chunks. Rewinding to the first probe when
the spool engages does not help, because those chunks are older than the aged
backlog and the ring evicts them as stale sent chunks. With a spool configured, an
uplink-only cut is held until the receiver answers on its own or the cap, as before
probes existed.

A dead link still ends the hold. A socket still silent 3000 ms after the alarm
(`DETECTOR_HOLD_CAP_MS`) is replaced as the episode's first attempt, before libsrt
would break it itself at `SRTO_PEERIDLETIMEO` (5000 ms by default; cerastream does
not set it); a socket whose stats read fails, because libsrt or the receiver closed
it, is replaced at the next poll. The same cap ends a hold whose receiver restarted
during the cut: the restarted receiver has no session for the old socket and never
answers its probes. Costs: on a link that really died, or behind a restarted
receiver, the first connect starts up to two seconds later than before (3000 ms
after the alarm rather than 1000 ms); behind an SRTLA feed the local `srtla_send`
owns path changes, so an early replacement rarely helps there, while direct SRT
after a local address change waits for the same cap. A transient ACK on a failing
link releases the egress into another detection cycle rather than a replacement.
Hard send failures and the backoff, attempt limits and terminal/watchdog escalation
after the first attempt are unchanged.

### How far away the next dial is

A link that comes back during a dial is used at once: the handshake is repeated every
250 ms for the 6 s a dial may take. A link that comes back between two dials waits for
the next one, however good it is, so every second of pause can be a second without a
picture. What a pause saves depends on the peer. The direct SRT path keeps its pauses of
1, 2, 4, 8, 16 and 30 s. The feed into the local `srtla_send` pauses 4 s at most while
nobody answers: with its links down a dial never leaves the box
(`SrtRole::reconnect_episode`, [ADR-0005](../adr/ADR-0005-supervision.md)).

Seconds from "links back" to the first media at the receiver, three runs each:

| Cut | Pauses up to 30 s | Pauses up to 4 s |
|---|---|---|
| 25 s | 4.0 to 4.7 | 3.9 to 5.2 |
| 31 s | 9.2 to 9.3 | 5.2 to 5.3 |
| 45 s | 17.2 to 17.3 | 3.6 to 4.2 |
| 67 s | 31.3 to 31.5 | 1.8 to 2.4 |
| 70 s | 28.3 | 6.4 to 8.8 |
| 120 s | 14.3 to 14.4 | 0.5 to 7.0 |

Measured on a workstation, not on a board: the engine binary, `srtla_send` over three
loopback addresses, `srtla_rec` and a libsrt receiver with 2000 ms latency, all links cut
and restored together. The engine was never restarted. What is left is the sender's own
registration, one attempt every 5 s, and the latency of the receiver when the dial begins
after the return.

A refused dial keeps the long pauses. It came over links that work, and `srtla_rec`
counts it as a failed login: five within a minute lock the sender's address out for
60 s. With short pauses after refusals as well, a receiver that had refused for 200 s and
then accepted again got its first media 45 s later (two runs), because the address was
locked out again and again. With the long pauses it was 15 s (two runs, refused for 185
and for 200 s).

### After the hold: production time and a paced release

Holding the socket kept the session, but the cut still showed at the receiver in two
ways, and both came from how the backlog was handed over.

**The time stamp.** libsrt stamps a packet when it is submitted, and the receiver
plays it one latency after that. A chunk that had waited 2 s in the ring was therefore
played 2 s late, so the gap was as long as the hold even when every packet arrived.
The worker now passes each chunk's age to `Transport::send_at`, and the SRT transport
gives `srt_sendmsg2` the production time as `srctime`. Three limits apply: the time
never goes back, never lies in the future, and never lies before the connection, which
is the oldest time libsrt accepts. Media that waited less than the latency then plays
on time. A replacement socket starts its clock when it connects, so a replay into it
is stamped from there.

**The order.** libsrt retransmits a lost packet only when no new packet waits. A 2 s
backlog submitted at once postponed every repair of what the cut had swallowed until
the backlog was out, and by then the receiver had skipped the holes. After a hold the
worker now keeps the socket shallow (`Release` in `engine/egress_signals.rs`): one
lowest round trip plus 250 ms of the encoder's current target may wait in it, and the
rest stays in the ring. Chunks older than the latency minus half a round trip can no
longer arrive in time and are dropped there (`CatchUpRing::drop_late`); skip-to-live
no longer discards the younger chunks with them. That happens before the first chunk
goes out. The latency here is the requested one after the engine's own limit. A receiver
that asks for more doesn't change it.

A chunk only goes when the socket has room for all its packets: two where the payload is
reduced or error correction takes part of it. The release ends when fewer than eight
chunks wait, after the latency (at least 4 s), when the socket had no room for 4 s, at
a new alarm, or when a send fails: from then on the reconnect rules keep the backlog. After one latency everything the hold kept is sent or too old. A backlog
kept in the ring never gets deep enough for the detector, which is why the release has
an end. A missing depth doesn't end it: one chunk goes every 5 ms until the depth is
known again.

There is no release after a replacement, because a new socket has nothing to repair,
and none with a disk spool, whose purpose is completeness and not liveness.

**The pacing.** With `SRTO_MAXBW` 0 libsrt paces by the input rate it measured, about
once a second, so after a rate step the encoder is ahead of it for up to a second. The
bitrate loop keeps `SRTO_MININPUTBW` at 110 % of its target, as audio and packaging come
on top of the video. It is a lower limit for the estimate: lowering it doesn't slow the
socket at once.

What the bitrate control makes of an interruption is in
[`crates/cerastream-bitrate/README.md`](../../crates/cerastream-bitrate/README.md#aimd).

The alarm is consumed by that cancellation or when the replacement runs, even if the
subsequent start fails. It cannot leak into a replacement socket's retry window.
There is no extra timer or busy-wait: the hold and its probes run on the worker's
existing 20 ms polls and are bounded by the cap. The cap bounds one episode: a hold
released by a probe's answer re-arms the detector, and a fresh alarm starts a new
episode with its own cap. On a link that really died no probe is answered, so the
first episode is replaced at its cap.

The first version of the hold capped it at 5000 ms. On the bench line (ROCK 5B+,
SRTLA through an 8 Mbit/s, 20 ms line model into `srtla_rec` and
`srt-live-transmit`), a receiver restarted 0.5 s into a 2 s cut then lost 7.8 s of
picture, against 3.9 to 4.0 s when the socket was replaced at the first deadline.
With the 3000 ms cap the same case lost 4.9 to 5.0 s (two runs), while a 2 s full
cut (2.1 s, against 5.4 s) and 1 s and 2 s uplink-only cuts (1.2 s and 2.2 s,
against 3.1 s and 5.4 s) kept the hold's gain.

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

The hold changed what the deadline tests expect of a connected socket that stays
silent: it is held at 1000 ms and replaced at the 3000 ms cap. New tests cover a 2 s
cut released by the first repeated ACK at 2000 ms with no stop or start, a held
socket that breaks at 2300 ms and is replaced at that poll as the first attempt, a
counter that resets or is absent (not an answer), an ACK-only release before the
deadline, the schedule's hold spending no attempt, and the production worker keeping
its socket through 1.5 s of silence after the alarm. Two worker tests whose fake
socket was silent but connected now break it explicitly, as libsrt does after the
peer idle timeout. Two more cover the probe limits: a held socket one packet under
the bound is probed and one at the bound is not, and a held socket with a disk
spool configured sends nothing before the spool engages and loses no chunk to it.
Both fail on the earlier probe code (five probes at the bound; seven chunks sent
before the engage).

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

# ADR-0009: Transport Survivability — Drop-Through, a RAM Catch-Up Ring, and the Measured Recovery Contract

## Status

Accepted. **Implemented** — every item of §12's checklist has landed, each with a
red-first test (`crates/cerastream/src/engine/tests/transport_survivability.rs`).
The implementation map is §14.

Contract cells C5–C7 — the **before**-picture on the shipping stack — are
**MEASURED** on the board (§2.3): five all-uplinks-down cells at 2 s / 5 s / 15 s
plus a clean-run rig proof. C1–C4 — the contract this implementation must meet —
are **MEASURED** on the same board, same rig, against this change (§8.1). Nothing
in this ADR is guessed.

## Context

`spool-default-analysis.md` traced a defect chain that starts at one line
(`engine/pipeline.rs:158-189`, `egress_chunk`) and ends in an unattended hang. Its
recommendation was **drop-through**: keep the pipeline alive on a send failure,
retain nothing, and do not count a discarded chunk as frame liveness.

That recommendation rested on an unverified premise: that a `transport.send()`
failure is the moment the outage becomes visible, and that everything the socket
already accepted was delivered. **A feasibility spike run against the real
`srtla_send` → `srtla_rec` chain shows both halves of that premise are false**, and
the correction changes the design. This ADR records the measurements, the design
they force, and the numeric contract the link-drill (todo 26) measures against.

The spike also confirms — empirically, to three decimal places — the
`13.48 Mbps` drain ceiling that `spool-default-analysis.md:§3.1` derived
arithmetically. It is real, it is a software cap, and it applies no matter how much
uplink is available.

---

## 1. The receiver rig

Everything below was measured on a rig that is reproducible from this section
alone. §1.1–§1.4 run entirely on a dev host — **no board is required** — because
the SRT sender, the SRTLA sender, the SRTLA receiver and the SRT receiver all run
locally and the "network" between them is a kernel firewall rule that can be
dropped and restored at a known instant. §1.5 is the same receiver, the same three
metrics and the same kind of gate, with the **real board** as the sender; it is
what §2.3 was measured on.

### 1.1 Topology

```
SRT sender ──SRT/UDP:19100──▶ srtla_send ──SRTLA/UDP:15000──▶ srtla_rec ──UDP:14001──▶ srt-live-transmit ──▶ out.ts
 (libsrt caller)               3 bonded uplinks                 (de-bond)                (SRT listener)
                            127.0.0.2/.3/.4
                                    ▲
                            the blackhole gate cuts HERE
```

`srtla_rec` is built from the `srtla` checkout; `srtla_send` is the Rust sender
from `srtla-send-rs`; both are the real release binaries, not stand-ins. The three
bonded uplinks are three loopback source addresses — Linux routes all of
`127.0.0.0/8` to `lo`, so a genuine three-link bond needs no interface setup.

> Ports are deliberately **not** the defaults (5000/4001). A long-running receiver
> may already own those on a shared dev host; colliding with it silently produces a
> capture that measures someone else's stream.

### 1.2 Exact commands

Bring the rig up (receiver first, so nothing races the listener bind):

```bash
printf '127.0.0.2\n127.0.0.3\n127.0.0.4\n' > ips.txt

srt-live-transmit -ll:error \
  'srt://0.0.0.0:14001?mode=listener&latency=2000' file://con > out.ts &

srtla_rec --srtla_port 15000 --srt_hostname 127.0.0.1 --srt_port 14001 \
          --log_level info &

srtla_send 19100 127.0.0.1 15000 ips.txt --verbose &
```

Capture both legs (the bonded SRTLA leg and the de-bonded SRT leg):

```bash
sudo tshark -i lo -q -w cap.pcapng -f 'udp port 14001 or udp port 15000'
```

Push a signal. For the rig proof this is a real H.264/AAC MPEG-TS, paced at real
time, muxed exactly as the device muxes it:

```bash
ffmpeg -re \
  -f lavfi -i 'testsrc2=size=1280x720:rate=30' \
  -f lavfi -i 'sine=frequency=1000:sample_rate=48000' -t 22 \
  -c:v libx264 -preset veryfast -tune zerolatency \
  -b:v 6000k -minrate 6000k -maxrate 6000k -bufsize 3000k -g 60 -pix_fmt yuv420p \
  -c:a aac -b:a 128k \
  -f mpegts 'srt://127.0.0.1:19100?latency=2000&mode=caller'
```

Cut and restore **all** uplinks at a recorded instant. The rule matches the SRTLA
port in both directions, so the sender ↔ `srtla_send` loopback and the
`srtla_rec` → SRT-listener leg are untouched; only the bonded network path
disappears — which is what "all links down" means to the encoder:

```bash
date -u +%s.%N                                                    # CUT_WALL
sudo iptables -I INPUT 1 -p udp --dport 15000 -j DROP
sudo iptables -I INPUT 1 -p udp --sport 15000 -j DROP
# ... outage ...
date -u +%s.%N                                                    # HEAL_WALL
sudo iptables -D INPUT -p udp --dport 15000 -j DROP
sudo iptables -D INPUT -p udp --sport 15000 -j DROP
```

### 1.3 The three receiver metrics

| Metric | How | Source |
|---|---|---|
| **TS continuity-counter gaps** | walk `out.ts` on the 188-byte lattice; per-PID `cc` must advance by 1 for every packet with payload, unless the adaptation field sets `discontinuity_indicator` | `out.ts` |
| **PTS deltas** | `ffprobe -v error -show_packets -print_format json out.ts`; per stream, sort `pts`, diff, flag any delta > 3× the median cadence | `out.ts` |
| **wall-clock gap at the receiver** | `tshark -r cap.pcapng -Y 'udp.dstport==14001' -T fields -e frame.time_epoch`; the largest inter-arrival gap | `cap.pcapng` |

### 1.4 Clean-run capture

One 22 s run at 6 Mbps, SRT latency 2000 ms, with a single deliberate 3 s cut:

| Metric | Value |
|---|---|
| Wall-clock gap on the de-bonded UDP leg | **3.109 s** (next-largest gap 0.045 s) |
| Video PTS gap (`stream_0`) | **1433.33 ms** (median delta 33.33 ms — 30 fps, as configured) |
| Audio PTS gap (`stream_1`) | **1557.33 ms** (median delta 21.33 ms) |
| TS CC discontinuity events | **4** — one per active PID (0, 17, 256, 4096) |
| Frames captured on the receiver leg | 18 598 over 21.57 s |

The rig resolves all three metrics, they agree with each other, and they agree with
the injected fault. **It also produces the first contract-relevant number:** a
3.109 s wall-clock outage cost only **1.43 s of media**. SRT's own ARQ, inside the
2000 ms latency window, recovered the difference. The receiver absorbs *something*
— §3 measures exactly how much, and it is much less than this run suggests.

### 1.5 The board variant of the rig

Identical receiver, identical metrics; the sender is the shipping device.

```
BOARD  v4l2src(/dev/video0, HDMI-RX 1920x1080p59.94) → mpph264enc (MPP, CBR)
       → mpegtsmux → appsink → SRT/UDP 127.0.0.1:9000
       → srtla_send ──SRTLA/UDP──▶ 192.168.78.227:5000
                             ▲ the board-side nft gate cuts HERE
HOST   srtla_rec(:5000) ──UDP:4001──▶ srt-live-transmit ──▶ <tag>.recv.ts
```

Receiver side (ports 5000/4001 — the srtla defaults, which is what the board is
*already* configured for, so the drill changes no board config):

```bash
tshark -i any -p -q -w cap.pcapng -f 'udp port 5000 or udp port 4001'   # needs root
srt-live-transmit -ll:error 'srt://0.0.0.0:4001?mode=listener&latency=2000' \
  file://con > recv.ts &
srtla_rec --srtla_port 5000 --srt_hostname 127.0.0.1 --srt_port 4001 --log_level info &
```

Sender side — the operator path, not a test harness: `auth.login` then
`streaming.start` over CeraUI's `ws://<board>/ws`, with the board's own persisted
config (`pipeline: hdmi`, `source: /dev/video0`, `resolution: 1080p`,
`framerate: 30`, `max_br: 4500`, `srt_latency: 2000`, `relay_protocol: srtla`).
CeraUI spawns the real sender:

```
/usr/bin/srtla_send 9000 192.168.78.227 5000 /run/ceralive/srtla_ips \
  --stats-file /tmp/srtla-send-stats-9000.json \
  --control-socket /tmp/srtla-send-control-9000.sock
```

**The gate is port-scoped, never interface-scoped**, and that is a safety
requirement rather than a convenience: the board's only uplink (`eth0`) is also the
SSH management path, so dropping the *interface* would drop the drill's own control
channel. Every rule matches `udp` and the receiver address only, so TCP/22 is
untouched by construction. Cut and heal are each ONE atomic `nft` transaction into
a dedicated table, so the blackhole appears and disappears at a single instant:

```bash
nft add table inet dqw3_transport
nft add chain inet dqw3_transport output '{ type filter hook output priority -20; policy accept; }'
nft add chain inet dqw3_transport input  '{ type filter hook input  priority -20; policy accept; }'

date -u +%s.%N                                      # CUT_WALL (board clock)
nft -f - <<'EOF'
add rule inet dqw3_transport output ip daddr 192.168.78.227 udp dport 5000 counter drop
add rule inet dqw3_transport input  ip saddr 192.168.78.227 udp sport 5000 counter drop
EOF
# ... outage ...
date -u +%s.%N                                      # HEAL_WALL
nft -f - <<'EOF'
flush chain inet dqw3_transport output
flush chain inet dqw3_transport input
EOF
```

A `dqw3-net-restore` transient timer (`systemd-run --unit=dqw3-net-restore
--on-active=<outage+45>s --collect …`) is armed **before** every cut and removes the
whole table unconditionally, so an aborted drill cannot leave the uplink severed.

**Clock alignment.** Board-side instants are stamped by the board's own clock
(chrony, 0.22 ms RMS offset, 1.13 ms fast of NTP); receiver-side instants come from
the dev host (systemd-timesyncd, +575 µs offset, 10.6 ms jitter). Cross-host
alignment is therefore good to roughly ±15 ms — three orders of magnitude below the
seconds-scale quantities in §2.3.

**Board rig proof — one clean run, no cut**, 1080p59.94 HDMI in, 30 fps transcode
at 4500 kbps, one bonded uplink:

| Metric | Value |
|---|---|
| TS CC discontinuity events | **0** over 46 116 packets (PIDs 0, 32, 65, 66) |
| Video PTS (`stream_0`) | median 33.33 ms, **max 33.34 ms**, zero gaps > 3× median |
| Audio PTS (`stream_1`) | median 21.33 ms, **max 21.34 ms**, zero gaps > 3× median |
| Largest inter-arrival, de-bonded UDP leg | **78 ms** over a 56.61 s steady window (11 199 frames) |
| Session | `healthy`, frames advancing, `reconnectCount` 0, no restart |

That is the noise floor every number in §2.3 is measured against.

---

## 2. The feasibility spike

### 2.1 Why a spike was needed

`spool-default-analysis.md` could reason about the code but not about libsrt's
runtime behaviour. Three questions it could not answer from the source:

1. When does `transport.send()` actually fail?
2. What happens to bytes libsrt accepted but had not yet delivered when
   `transport.stop()` closes the socket?
3. Can replayed content be delivered at all, or does the receiver's playout
   deadline reject it?

Each one changes the design, so each was measured.

### 2.2 The harness (disposable, never merged)

A standalone binary outside every checkout, path-depending on
`cerastream-transport` so **every byte goes through the production `SrtTransport`**
— the same `srt_send` framing, the same `start`/`stop` lifecycle, the same sockopts
(`SRTO_MAXBW = 0`, `SRTO_OHEADBW = 20`, `SRTO_LATENCY`, `SRTO_RETRANSMITALGO = 1`,
and — critically — **no** `SRTO_SNDSYN`, `SRTO_SNDTIMEO`, `SRTO_PEERIDLETIMEO`,
`SRTO_SNDBUF` or `SRTO_FC` override).

It implements the design this ADR proposes (§5–§6), so the spike validates the
candidate rather than a toy: one bounded deque, one exclusive egress worker,
non-blocking bounded producer push, event-driven replay. `--window-secs 0` collapses
it to pure drop-through, which is the A/B.

Every TS packet carries a big-endian `u64` index in its payload, so the receiver
side can name **exactly** which packets arrived and which vanished, and the
`tshark` capture dates each one's arrival. The harness is **throwaway by
construction and is never merged into any CeraLive repo.**

### 2.3 (b1) — current-stack baseline, measured on the board

Five cells on the shipping stack (`cerastream 2026.7.2+5ef348c`, `srtla-send-rs
3.2.0`, `libsrt1.5-ceralive 1.5.6+ceralive.1`, Radxa ROCK 5B+ / RK3588), rig §1.5,
HDMI source, one bonded uplink. 2 s and 5 s were each run twice: once with a 75 s
observation tail, once with 165 s so the watchdog outcome is *measured* rather than
extrapolated from the 15 s cell.

| Cell | Outage (measured) | `send()` errors at | Media resumes? | Largest receiver gap | systemd kill | Restart | Session survives? |
|---|---|---|---|---|---|---|---|
| 2 s (run 1) | **2.060 s** | **+5.129 s** | no | 6.330 s | — (drill stopped the session at +75 s, before the deadline) | — | **NO** |
| 2 s (run 2) | **2.063 s** | **+5.107 s** | **no — 0 media packets after the cut, ever** | 6.291 s | **+75.606 s** | +81.126 s | **NO** |
| 5 s (run 1) | **5.058 s** | **+5.119 s** | no | 7.070 s | — (stopped at +75 s) | — | **NO** |
| 5 s (run 2) | **5.068 s** | **+5.107 s** | **no — 0 media packets after the cut** | 6.180 s | **+99.073 s** | +104.515 s | **NO** |
| 15 s | **15.054 s** | **+5.116 s** | **no — 0 media packets after the cut** | 17.505 s | **+86.476 s** | +92.032 s | **NO** |

All offsets are relative to the cut. Every cell: TS CC discontinuity events **0**,
video PTS max delta **33.34 ms**, audio PTS max delta **21.34 ms** — see the warning
about those three zeros below.

**The headline: session survival is NO at every duration, including 2 s.** The
current stack does not degrade with outage length; it fails identically at 2 s and
at 15 s, and the stream never comes back on its own.

The measured causal chain, identical in all five cells:

| t (rel. cut) | Event |
|---|---|
| 0.000 s | gate closes; last media packet reaches the receiver 20–40 ms *before* this |
| **+5.107 … +5.129 s** | `transport send failed: SRT send failed (code 2001)` — `SRT_ECONNLOST` |
| +5.13 … +5.15 s | `pipeline error: Internal data stream error … /GstAlsaSrc:alsasrcN: streaming stopped, reason error (-5)` **and** the same on `/GstQueue:queueN` |
| ≈ +5.9 s | `srtla_rec` logs `conn_added` for a **new** connection from `srtla_send` |
| ≈ +16.4 s | `srtla_rec` logs `conn_removed … reason=timeout` for the old connection |
| every ~3 s thereafter | a fresh `alsasrcN` is built and immediately errors again (44–62 error lines per cell) |
| +26 s, +56 s, … | `WATCHDOG withheld: frames-not-advancing (streaming stalled)` |
| **+75.6 / +86.5 / +99.1 s** | `Main process exited, code=killed, status=6/ABRT`; `Failed with result 'watchdog'` |
| +81.1 / +92.0 / +104.5 s | `Started cerastream.service` — and the engine comes up **idle**. The stream does not resume. |

Five things this establishes that the dev-host spike could not:

1. **The ~5.2 s detection delay is real on the board, to within 20 ms.** 5107–5129 ms
   across five cells at 4500 kbps, against 5185.7–5215.2 ms on the dev host at
   4/6/12 Mbps (§3.1). Same error, same code, same mechanism. §3.1's number was not
   a loopback artefact.

2. **§3.1's "an outage shorter than ~5.2 s produces no error at all" does NOT hold on
   the board, and the reason matters.** On the dev host a 3.11 s cut healed before
   libsrt's peer-idle timer expired, so nothing errored. On the board, healing the
   *uplink* at +2.06 s did not heal the *bonded path*: `srtla_send` had already lost
   its link, and `srtla_rec` did not see a usable replacement connection until
   ≈ +5.9 s — past SRT's 5 s peer-idle budget. **Restoring the uplink is not the same
   event as restoring the bond**, and the gap between them is wider than the budget
   that decides whether the session lives. A 2 s blip is therefore indistinguishable
   from a 15 s one at the encoder, which is why outage duration does not appear
   anywhere in the outcome column above.

3. **The appsink → `alsasrc`/`v4l2src` back-pressure coupling — the thing (b1)
   exists to observe — behaves exactly as `spool-default-analysis.md:§2.2, §4`
   predicted, and it is worse in practice than on paper.** One failed
   `transport.send()` returns `false` from `egress_chunk`, the appsink returns
   `FlowError::Error`, and 20–40 ms later the *audio* leg is what reports the fault:
   `GstAlsaSrc … reason error (-5)`. The 3 s `audio_actuator_loop` then rebuilds
   `alsasrc` on a loop for as long as the process lives. **A transport outage is
   surfaced to the operator as a capture-audio failure** — the precise misdiagnosis
   §9.4 exists to fix, now reproduced on demand rather than recalled from PR #75.

4. **The three receiver metrics reading zero is not a clean bill of health, and the
   contract must not be read that way.** TS CC gaps 0, PTS max delta 33.34 ms, audio
   21.34 ms — because the capture simply *ends* at the cut. There is no "after" to be
   discontinuous with. `media_packets_after_cut` is **0** in every cell that measured
   it. **The receiver gap for C5–C7 is unbounded, not the 6.18–17.5 s largest
   inter-arrival**; the packets that arrive after the gap are SRT/SRTLA control and
   keepalive traffic, not media. Any drill that reports only CC/PTS would score this
   catastrophic failure as perfect.

5. **The watchdog backstop works, and its real window is wider than §8 assumed.**
   Kill at 75.606 / 86.476 / 99.073 s from the cut (n = 3), restart 5.4–5.5 s later.
   §8's C3 previously said "~60–90 s"; the measured spread is **75.6–99.1 s**, and
   C3 is corrected to that below. The variance is where the stall lands inside the
   ping cadence, not jitter in `WatchdogSec`.

**One honest limitation, stated rather than smoothed over.** The board has a single
uplink (`eth0`; `wlan0` is the AP, not a link), so "all uplinks down" here is a
one-link bond going down, not N links failing together. That is the strictly harder
case for the *encoder* — there is no surviving link to carry anything — but it does
not exercise SRTLA's partial-loss rebalancing. The dev-host rig's three bonded links
(§1.1) cover the multi-link shape; neither rig covers a partial failure, and this
ADR claims nothing about one.

---

## 3. (b2) The four numbers

All runs: real `srtla_send` → `srtla_rec` chain, SRT latency 2000 ms, three bonded
loopback uplinks, all-uplinks-down for the stated duration.

### 3.1 (i) First-failure detection delay

| Encode | Outage | `send()` errored? | Detection delay | Bytes silently absorbed | Of those, vanished |
|---|---|---|---|---|---|
| 6 Mbps | 3.11 s | **NO — never** | — | 13 527 164 B accepted, zero errors | see §3.2 |
| 4 Mbps | 10 s | yes | **5185.7 ms** | **2 592 520 B** (2.47 MiB) | 2 570 148 B (**99.14 %**) |
| 6 Mbps | 10 s | yes | **5213.0 ms** | **3 909 836 B** (3.73 MiB) | 3 869 040 B (**98.96 %**) |
| 6 Mbps (4 s ring) | 10 s | yes | **5188.5 ms** | 3 890 096 B | 3 861 144 B (99.26 %) |
| 6 Mbps (8 s ring) | 10 s | yes | **5189.4 ms** | 3 891 412 B | 3 854 564 B (99.05 %) |
| 12 Mbps | 10 s | yes | **5215.2 ms** | **7 822 304 B** (7.46 MiB) | 7 752 556 B (**99.11 %**) |

Findings:

- **The detection delay is a fixed ~5.2 s of wall clock, independent of bitrate**
  (5185.7 – 5215.2 ms across 4/6/12 Mbps). That is libsrt's default
  `SRTO_PEERIDLETIMEO` (5000 ms) plus the loop's own latency. The error is
  `SRT_ECONNLOST` (code 2001).
- **An outage shorter than ~5.2 s produces no error at all — on this rig.** The
  3.11 s run accepted every single chunk with `Ok` and raised zero errors.
  `reconnect_request` is never set, the spool never engages, the pipeline never
  dies — the engine has no idea anything happened. Roughly one in ten seconds of
  media evaporates and every surface reports health. **This does not carry to the
  board**, where a 2 s outage still errors at +5.1 s because the bond takes ≈ 5.9 s
  to re-form even after the uplink returns; see §2.3 finding 2. Both failure shapes
  are silent-then-fatal, and both are removed by the same detector.
- The bytes absorbed scale linearly with bitrate at ≈ `5.2 s × bitrate`, and
  **≈ 99 % of them never reach the receiver.**
- `max_block_us` on the erroring call was 102–172 µs — the failure surfaces
  promptly once libsrt decides, so the *detector*, not the *call*, is the problem.

### 3.2 (ii) Accepted-but-undelivered loss

| Run | Encode | Ring | Undelivered bytes | % of accepted | Window (rel. cut) |
|---|---|---|---|---|---|
| A6-cut3 | 6 Mbps | none | **2 064 804 B** | 10.59 % | +0.054 s → +3.172 s |
| B6-cut10 | 6 Mbps | none (0 s) | **3 869 040 B** | 18.44 % | +0.054 s → +5.211 s |
| D6w4-cut10 | 6 Mbps | 4 s | **3 861 144 B** | 15.61 % | +0.040 s → +5.187 s |
| G6w8-cut10 | 6 Mbps | 8 s | **3 854 564 B** | 15.12 % | +0.049 s → +5.187 s |
| F4-cut10 | 4 Mbps | none | **2 570 148 B** | 18.37 % | +0.046 s → +5.184 s |
| E12-cut10 | 12 Mbps | none | **7 752 556 B** | 17.84 % | +0.046 s → +5.214 s |

Two facts decide the whole design:

1. **The hole is ~5.2 s of content wide** — it starts ~50 ms after the cut and ends
   at the detection instant, because every byte offered in between is accepted by
   `srt_send` and then discarded inside libsrt.
2. **The hole is IDENTICAL at ring sizes 0 s, 4 s and 8 s** (3 869 040 / 3 861 144 /
   3 854 564 B — a 0.4 % spread). An application-level ring that only holds chunks
   the worker has *not yet successfully sent* cannot touch it, because those bytes
   were already handed over and already acknowledged as `Ok`.

Per-second loss profile of a 3.11 s outage (A6-cut3), relative to the cut:

| t | chunks sent | lost | lost % |
|---|---|---|---|
| 0 s | 1139 | 539 | 47.3 % |
| 1 s | 570 | 506 | 88.8 % |
| 2 s | 570 | 445 | 78.1 % |
| 3 s | 570 | 79 | 13.9 % |

And of a 10 s outage (B6-cut10): 47.3 %, then **100 % for every second up to the
detection instant.**

### 3.3 (iii) Catch-up throughput and headroom

Measured through the real chain, unpaced, 8 s per sample:

| Drain model | 4 Mbps target | 6 Mbps target | 12 Mbps target | max single `send` block |
|---|---|---|---|---|
| **tick-bound** — 256 chunks per 200 ms loop tick (today) | **13.468 Mbps** | **13.468 Mbps** | **13.469 Mbps** | 106–246 µs |
| **event-driven** — no tick binding (proposed) | **70.556 Mbps** | **61.074 Mbps** | **45.298 Mbps** | **~2.0 s** |

- The `13.48 Mbps` figure `spool-default-analysis.md:§3.1` derived arithmetically is
  **confirmed empirically at 13.468 Mbps**, and it is *invariant across target
  bitrates to three decimal places*. It is a pure software cap
  (`DRAIN_BATCH_CHUNKS = 256` × 1316 B ÷ `CERASTREAM_RUN_TICK_MS = 200`), utterly
  indifferent to how much uplink is available.
- Removing the tick binding is worth **3.4×–5.2×**.
- Headroom `D − E` and catch-up time `T × E/(D − E)` for a `T`-second backlog:

  | Encode | tick-bound headroom | catch-up per second of backlog | event-driven headroom | catch-up per second |
  |---|---|---|---|---|
  | 4 Mbps | 9.47 Mbps | 0.42 s | 66.6 Mbps | 0.06 s |
  | 6 Mbps | 7.47 Mbps | 0.80 s | 55.1 Mbps | 0.11 s |
  | 12 Mbps | **1.47 Mbps** | **8.16 s** | 33.3 Mbps | 0.36 s |

- **A single unpaced `srt_send` blocked for ~2.0 s.** `SRTO_SNDSYN` is never
  cleared, so the socket is in blocking mode with no send timeout; once the send
  buffer fills, the calling thread sits there. Today's `drain_tick` runs **on the
  supervision loop** — the same thread that pets `WatchdogSec = 90` and observes
  SIGTERM — and is safe only because the 256/200 ms cap keeps the buffer from ever
  filling. An event-driven drain on that thread would be a 2 s stall per call. This
  is why §6's "one exclusive egress worker, never the supervision thread" is
  load-bearing rather than tidy.

> **Loopback caveat, stated honestly.** These ceilings are the *software* ceiling.
> In the field `D = min(software ceiling, available uplink)`, and on a bonded
> cellular rig just back from an all-links-down event the uplink is the weaker
> constraint. The measurement's value is that it isolates the part we control: a
> 13.47 Mbps cap that binds even when the link does not.

### 3.4 (iv) Receiver playout deadline vs replay arrival

Lateness = receiver-leg arrival minus the sender's `transport.send()` wall clock.

| Run | p50 | p99 | **max lateness of a DELIVERED packet** |
|---|---|---|---|
| A6-cut3 (in-session recovery, latency 2000 ms) | 6.3 ms | 2025.3 ms | **2035.4 ms** |
| smoke (in-session recovery, latency 2000 ms) | 6.4 ms | 2027.1 ms | **2036.1 ms** |
| B6-cut10 (connection broke, no in-session recovery) | 6.2 ms | 15.2 ms | 16.6 ms |
| D6w4-cut10 (replay across a reconnect) | 7.1 ms | 33.9 ms | **323.3 ms** |
| G6w8-cut10 (replay across a reconnect) | 7.6 ms | 69.7 ms | **325.8 ms** |

- **Within one SRT session the playout deadline is `latency_ms` + ~35 ms.** Two
  independent runs put the maximum delivered lateness at 2035.4 ms and 2036.1 ms
  against a configured 2000 ms. Nothing later is ever delivered; the receiver's
  TLPKTDROP discards it. That is the receiver's absorption capacity, measured.
- **Across a reconnect the deadline RESETS.** A new socket carries a new timebase,
  so replayed content is delivered as fresh live data:

  | Run | Ring lag min / p50 / **max** | Replayed chunks | Landed |
  |---|---|---|---|
  | D6w4-cut10 (4 s window) | 502 / 2750 / **4998 ms** | 2574 (3 387 384 B) | **2574 — 100.0 %** |
  | G6w8-cut10 (8 s window) | 502 / 3271 / **6039 ms** | 3168 (4 169 088 B) | **3168 — 100.0 %** |

  Content produced **6.04 s** before it was sent arrived and was accepted, in full.
  The oldest replayed chunk's production-to-arrival span was ≈ 6365 ms.

**This is the enabling fact for the entire retention design.** SRT does not reject
old replayed bytes after a reconnect; the only deadline that binds replay is the
downstream consumer's, and CeraLive's downstream is `irl-srt-server` re-serving SRT
— which treats a resumed session as a resumed session.

### 3.5 A fifth number the spike produced: the outage is visible in ~450 ms

The 20 ms `bitrate_loop` already polls `SRTO_SNDDATA` (`srt.rs::snd_data`, surfaced
as `TransportStats::send_buf_pkts`). Sampled at that same cadence through a 10 s
all-links-down event at 6 Mbps:

| t (rel. cut) | `snd_buf_pkts` | `rtt_ms` |
|---|---|---|
| −1.0 s | 13 | 4.65 |
| −0.5 s | 4 | 6.86 |
| −0.0 s | 9 | 5.93 |
| **+0.5 s** | **234** | 4.74 (frozen) |
| +1.0 s | 521 | 4.74 (frozen) |
| +2.0 s | 1094 | 4.74 (frozen) |
| +2.5 s … +5.0 s | 1152 (saturated) | 4.74 (frozen) |

Steady state is 4–13 packets. A threshold at 200 packets (≈ 263 KB ≈ 350 ms of
6 Mbps) fires at **t ≈ +0.45 s — about 4.7 s before `send()` admits anything is
wrong** — and the RTT going stale corroborates it. **This uses only a signal
production already reads.** It requires no new sockopt, no new thread, and — per
§10 — no new IPC field.

**Recovery-policy amendment (2026-09-13, host-tested).** That threshold is a
backlog heuristic, not proof of allocated-buffer saturation or a permanently dead
socket. A detector-armed reconnect now rechecks fresh SRT stats on every poll up to
its existing 1000 ms deadline: a still-connected socket whose backlog reduced is
retained at once, without rewinding already-sent media; otherwise the existing
bounded replacement path runs at the deadline. (As first landed the recheck ran only
at the deadline, which held the stream for a full second after a stall of a few
hundred milliseconds.) Hard-send-failure episodes are unchanged. The threshold itself is not
retuned. The [regression record](../notes/egress-reconnect-recovery.md) describes
the decision, signal limitations and separate tuning proposal. This fixes
engine amplification of an interruption; it does not explain the initial Orange Pi
interruption, and item 28 remains blocked on measuring that trigger.

**Hold amendment (2026-12-18, host- and board-tested).** A cut longer than the 1000 ms deadline was still
replaced at the deadline, and the replacement cost more than the cut: a receiver
that serves one caller accepts the new session only after the old one idles out on
its side (5 s), so a 2 s cut lost about 6 s of picture. A detector-armed episode now
holds a socket that libsrt still reports connected past the deadline, and releases
it when the peer's cumulative ACK+NAK count moves past its value at the alarm (the
receiver repeats its last unanswered ACK once the line is back) or the backlog
falls. While it holds, the worker offers the socket one pending ring chunk every
250 ms: after a cut that took only the uplink the receiver saw no gap and has nothing
new to report, and the probe that reaches it makes it NAK the loss. After a probe,
a smaller backlog no longer counts as an answer, because the send lets libsrt drop
its own expired packets. A probe goes out only while the send buffer stays within
4096 packets, so it cannot wait inside libsrt, and never with a disk spool
configured, where a probed chunk would fall outside what the spool keeps. A broken
socket is replaced at the next poll; a connected
but silent one at 3000 ms after the alarm. The [regression record](../notes/egress-reconnect-recovery.md)
has the timeline and the costs on a dead link.

---

## 4. Decision: a CONTINUOUSLY-RETAINED shadow window

The rule stated up front, then applied:

> If the accepted-but-undelivered hole exceeds what a receiver absorbs, the design
> is a **continuously-retained shadow window** — always holding the last
> `window_secs` of *sent* chunks — with an explicit duplicate/resume policy.
> Otherwise the simpler engage-on-failure ring suffices.

Applying it:

| Quantity | Measured |
|---|---|
| Accepted-but-undelivered hole @ 6 Mbps | **3 854 564 – 3 869 040 B** (≈ 5.2 s of content) |
| What the receiver absorbs (in-session) | **`latency_ms` + ~35 ms** = 2035 ms ⇒ ≈ 1 526 000 B @ 6 Mbps |
| Hole ÷ absorption | **≈ 2.5×** |

At 12 Mbps the hole is 7 752 556 B against ≈ 3 053 000 B of absorption — the same
2.5× ratio, because both scale with bitrate. **The hole exceeds what the receiver
absorbs at every bitrate in CeraLive's operating range. The rule selects the
continuously-retained shadow window.**

The engage-on-failure ring is rejected on direct evidence, not on preference: rings
of 0 s, 4 s and 8 s that engage on failure produced an identical hole (§3.2, 0.4 %
spread), because at engage time those bytes are already inside the socket. Only a
window that keeps a copy of chunks *after* a successful `send()` can replay them.

**Corollary — the early detector is part of the decision, not an optimisation.**
With a 5.2 s detection blind spot, the window that would have to be retained to
cover it is ≥ 5.2 s + the reconnect interval, which at 12 Mbps is ≈ 9.8 MB and
exceeds what `clamp(latency, 2s..8s)` yields at any realistic latency setting.
Adding the `SRTO_SNDDATA` detector (§3.5) collapses the blind spot from ~5200 ms to
~450 ms, and **that is what makes the prescribed window sizing sufficient.** The two
ship together or neither works.

**What the board's ≈ 5.9 s bond re-formation (§2.3) does to this, stated explicitly.**
Detecting at +450 ms does not make the link return sooner; on the board the bonded
path is unusable until `srtla_send` re-registers, ≈ 5.9 s after the cut. At the
shipped `latency = 2000 ms` the window is `clamp(2 s, 2..8) = 2 s`, so a 5.9 s bond
outage **exceeds the window and skip-to-live (§6.5) fires** — landing in C2, not C1:
gap == outage, one discontinuity mark, **and no restart**. That is the correct and
intended behaviour, and it is still a categorical improvement on the measured
before-picture, where the same event is permanent. C1 applies to outages the bond
actually recovers from inside `window_secs`; the board baseline says a full
all-links-down event on this hardware is usually not one of them. An operator who
wants more of these events to land in C1 raises `srt_latency` — the window follows
it, up to the 8 s clamp — and pays the latency for it. The ADR does not change the
default to buy that.

**Store-and-forward is still not the answer, and this ADR does not revisit that.**
`spool-default-analysis.md:§1` and `§6.4` stand: `spool.enabled` stays `false`
(§9). The shadow window is *seconds* of RAM whose purpose is to return to live
without a hole; the disk spool is *minutes* of eMMC whose purpose is completeness at
the cost of liveness. Different products, different modes.

---

## 5. Decoupling `egress_chunk`'s three fused concerns

`spool-default-analysis.md:§2.2, §4` names the defect: one `bool` decides three
independent things.

| Concern | Question | Decided today by | Decided after this ADR by |
|---|---|---|---|
| **Survivability** | should the pipeline keep running? | `return true/false` | **always `true`** — the appsink never returns `FlowError::Error` for a transport fault |
| **Retention** | should these bytes be kept for replay? | whether a spool exists | the **shadow window**, always on, independent of the send result |
| **Liveness** | does this count as "the encoder is alive"? | the same `return true/false` | **only a successful `transport.send()`** (§7) |

Concretely, `egress_chunk` stops being the failure handler. The appsink callback
(`engine/pipeline.rs:100-139`) does one thing: a **non-blocking bounded push** onto
the deque, then returns `Ok(FlowSuccess::Ok)`. It never calls `transport.send`, never
observes a transport error, and never decides liveness. `alsasrc` and `v4l2src`
therefore never see a flow error, which also removes the 3 s `audio_actuator_loop`
rebuild storm and the journald flood that came with it
(`spool-default-analysis.md:§4`).

The per-chunk `eprintln!` at the failure edge becomes **edge-triggered** — one line
when the link goes down, one when it comes back. Under drop-through it would
otherwise fire ~570×/s at 6 Mbps.

---

## 6. The RAM catch-up ring

### 6.1 Sizing

```
window_secs  = clamp(configured SRT latency, 2 s ..= 8 s)
window_bytes = window_secs × max_configured_bitrate × 1.25
ABSOLUTE CAP = 64 MiB
```

- **Preallocated** at session start. When a live edit raises the configured
  ceiling beyond the previous high, the control path allocates the extra
  payload buffers before taking the ring lock to install them. Keep that
  budget until stop so a later reduction cannot evict queued media.
- **Drop-oldest** at capacity, always. The producer never blocks and never fails.
- The `1.25` factor is the same 25 % headroom the sizing already assumes for
  bitrate overshoot; the spike shows it is not tight. At `window_secs = 8`,
  6 Mbps, the formula budgets 7 500 000 B and the measured high-water through a 10 s
  outage was **4 529 672 B** (60 % of budget, zero ring drops). At
  `window_secs = 4` it budgets 3 750 000 B against a measured **3 749 284 B**
  high-water — within 0.02 % of the formula, which is the sizing behaving exactly
  as specified.
- **The 64 MiB cap is a safety net, not an operating limit.** It binds only above
  `64 MiB × 8 ÷ (8 s × 1.25) ≈ 53.7 Mbps`, far outside CeraLive's 4–12 Mbps range.
  At the worst in-range configuration (8 s, 12 Mbps) the formula yields 15 MB.

### 6.2 What the window holds

The last `window_secs` of chunks **that have been handed to `transport.send()`**,
plus any chunks not yet sent. It is one FIFO; the boundary between "already sent,
retained for replay" and "not yet sent" is a single index into it, not a second
container.

Retention is **continuous** — a chunk enters the window when it is produced and
leaves it when it ages out, regardless of whether the link is up. There is no
engage step and no engaged/disengaged state to race.

### 6.3 Replay policy — event-driven, never tick-bound

On a successful reconnect the worker drains from the resume point **as fast as the
link accepts bytes**, in its own loop, with no `thread::sleep` and no supervision
tick in the path. It then slides straight into live chunks — same deque, same code
path, no mode switch and no "switch to live" instant to get wrong.

**The 13.48 Mbps accident must be impossible by construction**
(`spool-default-analysis.md:§3.1`, confirmed at 13.468 Mbps in §3.3). The
implementation therefore must not contain a per-tick chunk budget for replay at all.
`DRAIN_BATCH_CHUNKS` does not survive into the new path; it is not retuned, it is
removed from the replay loop. A reviewer checking this change should grep for any
constant bounding chunks-per-iteration on the egress path and reject it.

### 6.4 Resume point and the duplicate policy

Blind replay of the whole window would duplicate everything already delivered. The
resume point is derived from a signal we already poll:

> On detection, read `SRTO_SNDDATA` (`send_buf_pkts`). It is the number of packets
> still sitting unsent/unacknowledged in the socket. **Resume replay from
> `snd_buf_pkts` chunks back** from the last chunk handed to `send()`, plus a safety
> margin of `latency_ms` worth of chunks.

To convert latency to chunks, take the highest of the current configured
ceiling and the ceilings recorded for retained, replayable sent chunks.
This preserves the margin across a live reduction until the older media
leaves the replay window. Temporary standby clamps do not change the budget.

The margin exists because a packet can leave the send buffer and still be dropped by
the receiver's playout deadline; it cannot be distinguished from the sender side. At
6 Mbps / 2000 ms / the measured saturation depth of 1152 packets, the margin bounds
duplication at roughly 1.5 MB + 1.5 MB ≈ 4 s of content on a reconnect.

**Duplicate tolerance, stated explicitly:**

- A replayed TS packet may be delivered **at most once more** — exactly one
  duplicate per packet, never two. The resume point is monotonic within an outage
  episode; a second reconnect resumes from the new resume point, never from further
  back.
- The duplicate is **not adjacent** to its original (a whole window intervenes), so
  it does not satisfy MPEG-TS's adjacent-duplicate allowance and will read as a CC
  discontinuity to a strict analyser. That is accepted and declared: the first
  replayed chunk of every resume carries the adaptation-field
  `discontinuity_indicator` (`mark_chunk_discontinuous`, already implemented and
  already applied to the first drained packet today), which is the standard signal
  that the CC sequence is not to be trusted across that point.
- Downstream is `srtla_rec` → `irl-srt-server` re-serving SRT. A resumed session
  with one marked discontinuity is the case that path already handles; the rig
  proof (§1.4) shows exactly four CC events for one outage and a decodable file
  either side.

### 6.5 Skip-to-live

> **If the backlog age exceeds `window_secs` at any instant, discard the chunks
> that are older than the window, mark the next one discontinuous, and go on with it.**

*Amended: this used to discard the entire backlog. The chunks inside the window are
stamped with their production time and can still arrive in time, so they stay. See
[`egress-reconnect-recovery.md`](../notes/egress-reconnect-recovery.md#after-the-hold-production-time-and-a-paced-release).
Sections 8 and 9 measured the earlier rule.*

Evaluated on every worker iteration, not on a timer. This is the escape hatch
`spool-default-analysis.md:§3.2` found missing from the disk spool ("nothing in the
current design ever *abandons* the backlog to get back to live"). It is what keeps
the ring from becoming a latency debt the stream never repays, and it is why the
event-driven drain rate matters: with the tick-bound 13.47 Mbps ceiling at a 12 Mbps
encode, headroom is 1.47 Mbps and catch-up takes 8.16 s per second of backlog — a
window would essentially always age out and skip-to-live would fire on every outage,
making retention pointless. At the event-driven rate the same backlog clears in
0.36 s per second and the window does its job.

Skip-to-live is a **single atomic operation on the deque** — discard + set the
discontinuity flag under one lock acquisition. There is no intermediate state in
which the discard is half done or the flag is set without it having happened.

#### 6.5.1 With a disk spool configured, the age check ENGAGES that tier (2026-09-20)

Skip-to-live discards the backlog. An operator who enabled `[spool]` asked for the
opposite, so when a disk tier exists **and the egress is already reported down**
the age check is the moment the backlog moves **down a tier**, not the moment it
is thrown away: the worker engages the spool, absorbs the ring into it, and never
reaches the discard. With no spool configured the behaviour above is unchanged.

**The `down` gate is normative, not defensive.** This edge is an OUTAGE edge and
must never become a CONGESTION one. A link that is merely slow — peer answering,
RTT fresh, send buffer too shallow for §3.5's detector, `send()` still returning
`Ok` — also ages its backlog past the window, and engaging there strands the
stream permanently: the spool absorbs the ring, `egress_chunk` then diverts every
later chunk to disk, that path returns `Absorbed` which sets `down`/`reconnecting`
but never `reconnect_request`, `reconnect_step` only `begin()`s a REQUESTED
episode, and `start_drain` needs a `Recovered`/`Reconnected` outcome — so no
episode opens, the spool never drains and never disengages, absorbed bytes record
no liveness, and §9.1 restarts the engine at 90 s with `Ring::open` clearing the
segments. The media is destroyed and the stream was dark throughout, on a link
that never failed. §6.5's discard is the CORRECT answer to congestion; the disk
tier is for a link that is actually down. Locked by
`a_congested_but_alive_link_discards_its_aged_backlog_and_never_engages_the_spool`
(mutation-verified RED with the gate removed).

**The `!terminal` gate is the same principle applied to §9.1.** The original engage
site sits BELOW the terminal check, so once the bounded reconnect window is spent
nothing could previously *start* absorbing. This edge must not create an engagement
the old one could not: a terminal worker never polls a reconnect again, so the drain
session that is the only thing which replays the spool can never open, and a first
engagement there would write media nobody can ever read before `Ring::open` clears
it at the §9.1 restart. An **already-engaged** spool keeps absorbing past the latch,
which is pre-existing behaviour and deliberately unchanged. Locked by
`a_terminal_session_never_engages_the_spool_it_could_no_longer_drain`
(mutation-verified RED).

This is a second engage site, and it is necessary rather than tidy. The original
one is a `transport.send` failure inside `egress_chunk` — but §3.5's early detector
declares the egress down from the **send-buffer signal alone** and then BLOCKS the
worker, so `egress_chunk` is never called for the whole outage and the only engage
site is unreachable. Measured on an Orange Pi 5+ (real HDMI-RX, 4500 kbps, 200 s
all-links-down, spool enabled with 117 MB of effective budget): the detector fired
**0.361 s** after the cut, the spool absorbed **0 bytes** at every 0.5 s sample for
the whole cell, and §6.5 discarded the backlog **9 times** — against §8.1.1's own
`c4` row of 10.6 MB absorbed and 0 skips.

The same cell at **300 kbps** on the same board, same source, same config, is the
control: 263 KB of `SRTO_SNDDATA` takes ~7 s to accumulate at that rate, so §3.1's
~5.2 s `send()` window wins the race instead, the engine logged `transport send
failed; the disk spool behind the ring is absorbing` at **+5.126 s**, and the spool
absorbed **3,727,680 bytes with 0 skips**. Only the bitrate changed. This is also
why Rock never reproduced it: its synthetic ~155 kbps source cannot reach the
200-packet alarm depth before `send()` starts failing.

The §9.1 anti-zombie property is unaffected — absorbed bytes still record no
liveness, so the `WatchdogSec` backstop still fires and the engine still restarts
idle (both board cells above were killed by the watchdog at ~+89 s).

---

## 7. Concurrency ownership

Non-negotiable, and validated by the spike (the harness is built this way):

1. **ONE bounded deque is the ONLY buffer.** Retained and live chunks share it
   FIFO. No second queue may exist — in particular no unbounded "live" queue
   alongside the "replay" one. This is what makes ordering trivially correct and
   makes the memory bound a single number.
2. **ONE exclusive egress worker owns ALL of `transport.send` / `stop` / `start`.**
   Reconnect, drain and live egress all execute on that one thread. Nothing else in
   the process may call those three methods on a live session.
3. **The appsink producer only does a non-blocking bounded push.** It never sends,
   never blocks, never waits on a lock held across I/O, and cannot fail. At
   capacity it drops the oldest and continues.
4. **Skip-to-live is atomic on the deque** (§6.5).
5. **Shutdown is bounded** — the worker is joined with a deadline. This matters
   because §3.3 measured a single blocking `srt_send` at **~2.0 s**: an unbounded
   join could sit through one, and `TimeoutStopSec` does not forgive.
6. **The supervision loop no longer performs egress work.** `drain_tick`'s
   replay responsibility moves to the worker. The loop keeps its watchdog ping,
   SIGTERM handling and telemetry ticks — the things that must never be behind a
   2 s blocking call.

**Liveness rule, stated separately because it is the load-bearing one:**

> **ONLY a successful `transport.send()` — live or replay — records egress
> liveness. Retained bytes and dropped bytes NEVER do.**

**Supervision follow-up:** [ADR-0005](ADR-0005-supervision.md) now gates watchdog
eligibility on recent program output plus either recent accepted sends or
independently expiring reconnect progress. The send-only eligibility used for the
historical drills below let systemd end a producing stream before its retry budget
was spent. Terminal reconnect still withholds pings; buffering still never records
an accepted send.

---

## 8. The declared contract table

**This is the table todo 26's link-drill measures against.** C1–C4 are the declared
contract for the *implemented* stack, derived from §3. **C5–C7 are the measured
before-picture** on the shipping stack (§2.3) — they are what the implementation has
to beat, not predictions.

Definitions: *outage* = wall-clock all-uplinks-down duration. *receiver gap* = the
media gap observed at the receiver by §1.3's metrics. *window* = `window_secs` from
§6.1. *watchdog window* = **75.6–99.1 s measured** (§2.3, n = 3) — stall detection +
ping cadence + `WatchdogSec = 90`.

| # | Condition | Declared outcome | Receiver gap | Restart? | Basis |
|---|---|---|---|---|---|
| C1 | outage ≤ `window_secs` (spike-validated bound) | detect ≤ 450 ms; reconnect; replay from the `SNDDATA` resume point | **≤ 450 ms** — the pre-detection hole, NOT zero. **SUPERSEDED by measurement: 1.13 s on the board, and unreachable at the shipped 2 s window — see §8.1.4** | no | §3.5 detector at +0.45 s; §3.4 replay landed 100 % at ring lags to 6039 ms |
| C2 | `window` < outage < watchdog window | skip-to-live fires; resume at live | **== outage** (± one chunk) was the estimate; **superseded by the board measurements and interpretation in §8.1.7** | **no** | §6.5; §3.4 deadline resets on reconnect |
| C3 | outage ≥ watchdog window (**75.6–99.1 s measured**) | liveness lapses, ping withheld, **deliberate** systemd restart | == outage + 5.4–5.5 s restart | **yes — and this is a PASS** | §7; §2.3 measured the full kill→restart path on the board; PR #75 proved it clean |
| C4 | any restart **inside** C1 or C2 | contract violation | — | — | **FAIL** |
| C5 | outage 2 s, board, **current stack** | `SRT_ECONNLOST` at **+5.107/+5.129 s**; appsink flow-error kills the pipeline; `alsasrc` rebuild storm; **stream never resumes** | **unbounded** — 0 media packets after the cut (largest inter-arrival 6.29/6.33 s is control traffic) | **yes — watchdog kill +75.606 s, restart +81.126 s, and it comes up idle** | (b1) §2.3 |
| C6 | outage 5 s, board, **current stack** | identical to C5 — `SRT_ECONNLOST` at **+5.107/+5.119 s** | **unbounded** — 0 media packets after the cut | **yes — kill +99.073 s, restart +104.515 s, idle** | (b1) §2.3 |
| C7 | outage 15 s, board, **current stack** | identical to C5 — `SRT_ECONNLOST` at **+5.116 s** | **unbounded** — 0 media packets after the cut | **yes — kill +86.476 s, restart +92.032 s, idle** | (b1) §2.3 |

**C5–C7 are all C4-shaped on the current stack.** Every one of them restarts inside
what C1/C2 declare must not restart, so the before-picture fails the contract at
every duration tested — which is the justification for the change, stated as a
measurement instead of an assertion. Note also that outage length does not
discriminate: 2 s and 15 s produce the same terminal state, because the quantity
that decides the outcome is the 5.1 s detection delay, not the outage (§2.3 finding 2).

**C3 reconciles the older "no crash" wording.** A deliberate, bounded, declared
watchdog restart is not a crash; it is the backstop doing its job. What is forbidden
is a restart *within* C1 or C2 — that is C4, and it is a FAIL. C5–C7 show today's
stack doing exactly the forbidden thing.

**C1–C4 are now measured on the board (§8.1), not merely declared.** C2, C3 and the §9.1 backstop PASS as written. C1 is measured and out of its originally declared 450 ms, for a reason the drill names: the board's bond re-formation floor (≈ 6.2 s) exceeds the 2 s window the shipped `srt_latency` permits, so C1's own precondition cannot be met there. §8.1.4 supersedes the estimate with the measurement.

**C1 does not claim zero, because zero was not proven.** The measured floor is the
~450 ms of content the detector cannot see. The QA framing for this todo said it
plainly: if the spike shows zero-gap is impossible, the contract records the measured
achievable bound honestly and the implementation targets THAT, never a fictional
zero. It does, and it is ~450 ms.

Numeric baselines the drill can assert against directly:

| Quantity | 4 Mbps | 6 Mbps | 12 Mbps |
|---|---|---|---|
| Silently-absorbed bytes before `send()` errors (today) | 2 592 520 | 3 909 836 | 7 822 304 |
| Fraction of those that vanish (today) | 99.14 % | 98.96 % | 99.11 % |
| Detection delay (today) | 5185.7 ms | 5213.0 ms | 5215.2 ms |
| Detection delay (with §3.5 detector) | ~450 ms | ~450 ms | ~450 ms |
| Replay ceiling, tick-bound (today) | 13.468 Mbps | 13.468 Mbps | 13.469 Mbps |
| Replay ceiling, event-driven | 70.556 Mbps | 61.074 Mbps | 45.298 Mbps |
| In-session receiver playout deadline | `latency_ms` + ~35 ms | same | same |
| `window_bytes` @ `window_secs = 2` | 1 250 000 | 1 875 000 | 3 750 000 |
| `window_bytes` @ `window_secs = 8` | 5 000 000 | 7 500 000 | 15 000 000 |

And the board's own numbers, at its shipped 4500 kbps ceiling (§2.3, n = 5 cells):

| Quantity | Board, current stack |
|---|---|
| Detection delay | **5107–5129 ms** (spread 22 ms across 2 s / 5 s / 15 s outages) |
| Bond re-formation after the uplink returns | **≈ 5.9 s** (`srtla_rec` `conn_added`); stale connection reaped at ≈ 16.4 s |
| Media packets delivered after the cut | **0**, at every outage duration |
| Time from `send()` error to pipeline death | **20–40 ms** (`GstAlsaSrc … reason error (-5)`) |
| `alsasrc` rebuild cadence while dead | one every ~3 s, indefinitely |
| Watchdog kill | **75.6 / 86.5 / 99.1 s** after the cut |
| Restart after kill | **5.4–5.5 s**, and the engine returns **idle** — no stream |
| Receiver noise floor, clean run | CC gaps 0; video PTS max 33.34 ms; largest inter-arrival 78 ms |

---

## 8.1 The C1–C4 board link-drill — measured against this implementation

Same board, same rig (§1.5), same receiver binaries, same port-scoped `nft` gate and
`dqw3-net-restore` safety timer as §2.3's before-picture. What changed is the engine:
`cerastream 2026.7.2+313132d`, HDMI-RX `/dev/video0` at 1080p59.94, `max_br 4500`,
one bonded uplink.

**Read this section together with §2.3.** The comparison is the point: every cell
below is the same fault injection that killed the session outright before.

### 8.1.1 Result table

`window` = `window_secs` from §6.1, which the shipped `srt_latency = 2000` clamps to
its **2 s minimum**. The 8 s rows raise `srt_latency` to 8000 — an ordinary operator
knob, no board config surgery — because §8.1.4 explains why 2 s cannot satisfy C1's
own precondition on this hardware.

| Cell | Outage | Window | Media pkts after cut | Wall gap at receiver | Media-time gap | Ring credit | Restart | skip-to-live | Verdict |
|---|---|---|---|---|---|---|---|---|---|
| `clean` (no cut) | — | 2 s | n/a | max inter-arrival **78 ms** | **0 gaps** | — | **no** | 0 | rig floor reproduced exactly |
| `c1-2s-shipped` | **2.069 s** | 2 s | **10 536** | 6.18 s | 4.13 s | **2.05 s** | **no** | 1 | **C1 — see §8.1.4** |
| `c1w-2s-lat8000-v2` | **2.070 s** | 8 s | **11 935** | 6.20 s | **1.13 s** | **5.07 s** | **no** | **0** | **C1 — see §8.1.4** |
| `c2-30s-v2` | **30.068 s** | 8 s | **11 081** | 35.25 s | 38.17 s | — | **no** | 4 | **C2 PASS** |
| `c3-110s` | **110.08 s** | 8 s | 0 *(by design)* | — | — | — | **yes, +88.043 s** | 9 | **C3 PASS** |
| `c4-spool-200s` (spool **ON**) | **200.055 s** | 8 s | 0 *(by design)* | — | — | — | **yes, +81.063 s** | **0** | **§9.1 PASS** |

*Ring credit* = wall gap − media-time gap: how much media the RAM window actually
put back. It lands at **2.05 s** against a 2 s window and **5.07 s** against an 8 s
one — the ring returns its window, and the formula in §6.1 is doing exactly what it
says.

*"0 by design"* for C3/C4: those outages outlive the watchdog, so the process is
deliberately killed before the uplink returns. **That is the declared C3 outcome, not
the §2.3 failure** — §8.1.3 separates the two, because on the metrics alone they look
identical, which is precisely the trap §2.3 flagged.

### 8.1.2 The before/after, one line per claim

| | §2.3 — shipping stack | §8.1 — this implementation |
|---|---|---|
| Media delivered after the cut | **0**, at every duration | **10 536 – 11 935** at 2 s and 30 s |
| Session survives a 2 s outage | **NO** | **YES**, no restart |
| Session survives a 30 s outage | **NO** | **YES**, no restart |
| Receiver gap | **unbounded** — never resumes | **bounded**: 6.2 s at a 2 s outage, 35.3 s at a 30 s outage |
| Pipeline killed by the appsink flow error | every cell | **0 occurrences, every cell** |
| `GstAlsaSrc … reason error (-5)` misdiagnosis | 22–31 lines/cell | **0 lines, every cell** (§9.4) |
| Outcome of a 2 s vs a 15 s outage | byte-identical death | genuinely different, and proportionate |

The `alsasrc` row is §9.4 landing: a transport outage is no longer reported as a
capture-audio fault. It is the misread PR #75 burned time on, and it is gone.

### 8.1.3 C3 and the §9.1 zombie, measured

`c3-110s`, all offsets from the cut:

| t | Event |
|---|---|
| +2.071 s | `egress link down: send buffer saturating (SRTO_SNDDATA) with a stale RTT` |
| +27.976 s, +58.039 s | `WATCHDOG withheld: frames-not-advancing (streaming stalled)` |
| **+87.995 s** | `Watchdog timeout (limit 1min 30s)!` → `SIGABRT` |
| +88.043 s | `Failed with result 'watchdog'` |
| +93.531 s | `READY=1` — engine back, **idle** |

The kill lands at **88.043 s**, inside §2.3's measured 75.6–99.1 s window, and the
restart follows in **5.5 s** — both exactly as C3 declares. The two `WATCHDOG
withheld` lines are the §7 liveness rule working: **retention did not count as
liveness**, so the stall window ran out. Under the pre-change rule this is the case
that hung forever.

`c4-spool-200s` is the §9.1 scenario with the disk tier **enabled**:

- the spool absorbed **0 → 10 563 632 B** (10.6 MB) over 81 s, bounded far under its
  1 GiB budget and 512 MiB `/data` reserve;
- **`skip_to_live` fired 0 times** — §6.5 correctly does not age the ring out while
  the spool absorbs behind it (the refinement §14 records), so nothing the operator
  opted to keep was discarded;
- the watchdog still killed at **+81.063 s**. **That is the anti-zombie proof**: the
  pre-change engine counted every spooled chunk as liveness and would have sat behind
  a dead transport indefinitely;
- `egress link down` logged **14 times in 81 s** — the §11 rate limiter holding at one
  line per 5 s, against the ~570/s `eprintln` hazard it replaced;
- `spool.enabled` was restored to **`false`** afterwards and verified.

The `Exhausted` branch's terminal event did **not** fire in either cell, and that is
correct rather than missing: the reconnect window is ~181 s and the watchdog backstop
preempts it at ~81–88 s. The branch stays locked by
`reconnect_exhausted_while_engaged` in the test suite.

### 8.1.4 C1 is not reachable at the shipped `srt_latency`, and the reason is measurable

C1 declares a **≤ 450 ms** gap for an outage inside the window. On this board:

- the detector declares the egress down at **+2.07 … +2.15 s**, not the ~450 ms §3.5
  projected from the dev-host rig;
- healing the *uplink* does not heal the *bond*: `srtla_rec` re-registers a connection
  at **cut + 5.28 … 5.38 s** (§2.3 finding 2), and media follows ~0.8 s later.

So the shortest egress outage this hardware can produce is **≈ 6.2 s**, whatever the
uplink does. An outage can therefore never be "≤ `window_secs`" while `window_secs` is
the 2 s the shipped `srt_latency = 2000` clamps it to. **C1's precondition is
unsatisfiable at the shipped config** — not because the ring fails, but because the
window is smaller than the floor the bond imposes.

Raising `srt_latency` to 8000 makes the window 8 s > that 6.2 s floor, and the cell
then behaves as C1 intends: **no skip-to-live at all**, one discontinuity, and the
media-time gap collapses from **4.13 s to 1.13 s**. The residual 1.13 s is content the
socket accepted before detection and never delivered (§3.2), beyond the reach of the
§6.4 resume point.

**Superseding the estimate with the measurement**, exactly as §2.3 did for the
watchdog window:

| Quantity | Declared (dev-host derived) | **Measured on the board** |
|---|---|---|
| Detection delay | ~450 ms | **2.07 – 2.15 s** |
| C1 receiver gap | ≤ 450 ms | **1.13 s** at an 8 s window; **4.13 s** at the shipped 2 s |
| Minimum achievable egress outage | not stated | **≈ 6.2 s** (bond re-formation floor) |

C1 is therefore recorded as **measured and out of its originally declared bound**, with
the cause named. The ADR's own rule applies: the contract records the measured
achievable bound honestly, never a fictional one.

**Consequence for operators, stated plainly:** on hardware with a multi-second bond
re-formation floor, `srt_latency` is not only a receiver-buffer knob — it sizes the
catch-up window, and setting it below that floor guarantees skip-to-live on every
outage. §6.1's coupling of `window_secs` to `srt_latency` is what makes this true, and
decoupling them is the obvious follow-up; it is deliberately **not** done here, because
this drill is the first evidence that it matters and the change deserves its own ADR.

### 8.1.5 A receiver-side coupling the drill exposed

`c1-2s-v2` ran the sender at `srt_latency = 8000` while the receiver still listened at
`latency=2000`, and its media-time gap was **8.0 s** — worse than the same cell with
both ends at 2000. Replayed content that arrives later than the receiver's own playout
deadline is dropped *at the receiver*, so a catch-up window wider than the receiver's
buffer buys nothing. §8's "in-session receiver playout deadline = `latency_ms` + ~35 ms"
row predicts this; the drill is the first time it was observed end to end. Every
contract row above therefore has the two latencies matched.

### 8.1.6 What the drill found that 866 green unit tests did not

Two defects, both fixed in the same change, both locked red-first:

1. **The early detector armed no reconnect.** `reconnect_step` opens an episode only
   when the session-level `reconnect_request` flag is set, and only the `send()`
   -failure path set it. A detector-declared outage therefore polled an episode that
   was never opened — the 30 s cell never recovered and died to the watchdog at
   +73.6 s with **3** media packets after the cut. The 2 s cell had passed purely
   because its uplink healed before the detector's 200 ms staleness run completed,
   dropping it onto the `send()` path that works. Locked by
   `the_early_detector_alone_arms_a_reconnect_and_the_stream_returns`.

2. **The replay burst declared itself a link failure.** A catch-up replay is deep and
   reports a constant freshly-handshaked RTT, so it is indistinguishable from a dead
   peer on §3.5's two signals alone; the detector re-fired ~280 ms after its own
   reconnect, costing a second reconnect and a second receiver discontinuity for one
   outage — violating §6.6. Drainage is the discriminator: a dead peer acks nothing so
   depth only grows, while a replay drains. Locked by
   `a_draining_send_buffer_never_trips_the_detector_during_a_replay_burst` and
   `a_send_buffer_that_only_grows_still_trips_the_detector`.

Both live at seams *between* components that were each individually correct and
individually tested — which is the argument for this drill being a merge gate rather
than a formality.

### 8.1.7 Reading the measurements as measurements (2026-09-19 correction)

The values in §8.1.1 are the July HDMI/H.264 fixture's observations, not universal
point targets with a symmetric percentage tolerance. Keep those historical numbers;
do not replace them with the latest passing sample. The September Rock reruns use
different source/codec/software tuples. Their literal ±10% comparisons are retained
in their evidence, but cannot by themselves establish a functional regression.

**Clean floor: fixture-specific, not reconnect latency.** The 78 ms was genuinely
achieved on this hardware class (§1.5); calling it impossible on Rock would be
false. It measured a no-cut HDMI/H.264 stream, not a handshake, DNS lookup or
encoder restart. A fresh September 19 run of the released `2026.9.5+eb86f16`
synthetic H.265/no-audio fixture measured **105.814 ms**, versus that morning's
184.244 ms, with **zero CC gaps, zero PTS gaps and a 33.344 ms maximum PTS delta**
in both runs. The fresh recording is only 161.7 kbps despite a configured
4500-kbps ceiling. Seven-TS-packet mux alignment and sparse compressed output make
datagram cadence different from frame cadence. This is an unmatched noise-floor
comparison, not evidence of slower reconnect. The exact split of batching and
scheduling in the morning's maximum is not measured. Establish a matched source,
codec, actual payload rate, capture window and receiver baseline before claiming
a wall-jitter regression; retain the continuity checks independently.

**C2: skip-to-live is observable, and less lost media is not a regression.** There
is no IPC skip counter, but `engine/egress.rs::egress_loop` already emits one
`egress backlog aged past the catch-up window; resuming at live` line for every
successful `CatchUpRing::skip_to_live`. (Since the §6.5 amendment: one line per
backlog that lost chunks.) The morning journal records **three** such
events, not zero, before recovery at +38.202 s; its receiver media gap is 33.100 s.
The fresh identical harness records **four**, the last at +38.208 s before recovery
at +40.239 s; its media gap is 41.266656 s. Both survive without a process restart.
The whole-window discard plus the phase of the reconnect changes the gap
discontinuously: it is not a fixed 38.17 s quantity. A positive wall-minus-media
"ring credit" does **not** prove there were no skips earlier in the outage.
Count the existing events in the correct boot/PID/cell interval and report missing
or suppressed journal coverage as unknown. Do not manufacture extra loss to put a
favourable result inside a symmetric band. The fresh longer wall gap and the
unqualified high-rate workload remain visible; this correction grants no blanket
latency or todo-31 PASS.

**Spool: measure the watchdog deadline from its last accepted ping.** The 81.063 s
row is one cut-to-failure observation, not a spool-specific timeout. The existing
§2.3/§8 explanation already attributes the 75.6–99.1 s observed spread to ping
phase. The shipped policy is still successful-send-only liveness, a 3000 ms stall
threshold, a 30 s ping cadence and `WatchdogSec=90`. In the fresh spool cell,
systemd's last accepted ping is approximately cut +0.259 s; the timeout follows
**90.028149 s after that ping**, and the failure record is at cut +90.290381 s.
Disk absorption continues without refreshing that timestamp. Nothing is spending
an extra nine seconds in spool recovery. The backstop deliberately restarts the
process **idle**, rather than resuming the stream. Capture
`WatchdogTimestampMonotonic` before the kill and compare it with the journal's
`__MONOTONIC_TIMESTAMP` in the same boot; retain cut-to-timeout, failure and READY
as separate observations. Do not shorten a service timeout to reproduce the phase
of one historical cut.

The missing piece was the drill's use of existing diagnostics, not an engine
instrument. No runtime timing, ring, retry, IPC, plugin or MPP change is justified
by these three reported failures. Exact tuple, extracted event offsets, limitations
and the reproducible journal query: [September recovery interpretation](../notes/transport-drill-20260919.md).

---

## 9. The five named fixes

### 9.1 The zombie: reconnect-exhausted-while-engaged (§5.1)

Today, once `ReconnectState::Failed` is reached, `reconnect_tick` short-circuits
(`engine/transport.rs:136-138`) and no further attempt is ever made — while spooled
chunks keep recording liveness, so the watchdog never fires. The engine sits forever
with a dead transport, `buffering: true` on the bus, and a published error promising
a restart that cannot happen.

**Fix design.** The `Exhausted` / `Permanent` branch sets a session-level
`egress_terminal` flag. While it is set, **retention stops counting as liveness** —
which under §7 it already never did, so concretely: the flag makes the worker stop
attempting sends and stop touching `liveness`, so the stall window runs out and the
backstop fires for real. The `Failed` short-circuit itself is **not** weakened (an
ADR-0005 constraint); the escalation is added beside it. This closes the case
`engine/tests/spool_coordination.rs` never covered, and the implementation must add
that test: *reconnect exhausted while chunks are still retained ⇒ `watchdog_healthy()`
goes false within `DEFAULT_STALL_MS`.*

### 9.2 `pipeline_playing` truthfulness (§5.2)

`reporting.rs:44` computes `pipeline_playing` as
`self.pipeline.current_state() == gst::State::Playing`. A `FlowError::Error` pauses
the streaming task and posts a bus ERROR but does **not** change element state, so
the flag reports `true` on a functionally dead pipeline while `frames_emitted`
silently stops.

**Fix design.** `pipeline_playing` must mean "this pipeline is producing", i.e.
`current_state() == Playing` **AND** egress liveness is advancing
(`liveness.advancing_at(now)`). This reporting gate is unchanged by the later
watchdog eligibility split (§7). `frames_emitted` stays exactly as it is; the
documented two-read advancement check keeps working. This is a *semantic correction
to an existing field*, not a new one (§10).

Note that under §5 this defect largely stops being reachable — the appsink no
longer returns `FlowError::Error` for a transport fault — but the flag would still
lie for a genuine capture-side flow error, which is precisely when an operator most
needs it to be true.

### 9.3 Resume status only on real egress (§5.3)

`engine/transport.rs:190-192` publishes `streaming_status(...)` unconditionally on
`ReconnectOutcome::Reconnected`, announcing a resume before a single byte has been
delivered.

**Fix design.** Move the publish to the **first successful `transport.send()` after
a reconnect**, emitted by the egress worker. A reconnect that connects and then
immediately fails again never publishes a resume. This makes the event mean what
CeraUI already renders it to mean.

### 9.4 Egress bus errors classified as transport, not capture (§5.4)

`raw_capture_error` (`engine/capture_rebind/bus_error.rs:203-210`) maps every
non-degradable pipeline bus ERROR to `ProcessErrorCode::CaptureVideoError`. An
egress-induced "Internal data stream error" is therefore surfaced to CeraUI as a
*capture* fault — the exact misdiagnosis the PR #75 investigation burned time on
(`alsasrc reason error (-5)` first read as an ALSA problem).

**Fix design.** `CaptureErrorRouter::route` gains a classification step ahead of
`raw_capture_error`: a bus error attributed to the egress leg (the program
`appsink`, or an error raised while the session's egress is known-down) publishes
`ProcessErrorCode::SrtConnectionLost` with `ProcessErrorSource::Engine` instead.
`SrtConnectionLost` is an **existing** variant (`cerastream-ipc/src/error.rs:141`) —
no new code, no new field (§10). Errors that cannot be attributed to egress keep
today's behaviour byte-for-byte, and the degradable-capture-leg path (Todo 35) is
untouched. The routing stays emit-only per ADR-0002.

### 9.5 ADR-0005 Consequences corrected (§5.5)

ADR-0005's "Consequences / Positive" claims transient transport blips "recover
in-process without a full systemd restart cycle". `spool-default-analysis.md:§0`
showed this is false whenever `spool.enabled = false`, which is the shipped default:
the pipeline is already dead when the reconnect succeeds.

**Fix design.** Amend ADR-0005's Consequences to state the precondition as it
shipped, and add a forward reference to this ADR as the change that makes the claim
true. ADR-0005's four binding constraints are **unaffected** by this ADR: CeraUI
still never respawns the engine; `reconnect_tick` still neither blocks nor holds
`inner`; the 10-attempt `with_defaults()` window is still not reset after
exhaustion (§9.1 escalates beside it, not through it); liveness is still re-armed on
`Reconnected` — and under §7 it is re-armed by the *first successful send*, which is
a strictly stronger reading of the same constraint.

---

## 10. Constraints this ADR binds

### 10.1 NO new IPC or binding fields

**Subsequent observability amendment (2026-09-19):** this constraint describes
the original recovery implementation. Independently of the settled §8.1.7 drill
interpretation, the existing ring counter is now projected as additive-optional
`status.active_encode.skip_to_live`. No recovery behavior changes. The historical
measurements used journal events, not this field. See
[the session-count contract](../notes/skip-to-live-observability.md).

**The implementation adds no field, method or event to the control IPC or to the
CeraUI client.** Telemetry reuses the existing vocabulary:

| What the operator needs to know | Existing surface |
|---|---|
| egress is down / buffering | `Event::buffering_status(engaged, spooled_bytes, headroom, warning)` — the RAM window reports through the same `Status` shape the disk spool does |
| the stream resumed | `streaming_status(...)`, now published on real egress (§9.3) |
| the transport is the fault, not capture | `ProcessErrorCode::SrtConnectionLost` (existing variant, §9.4) |
| the pipeline is genuinely producing | `active_encode.pipeline_playing` + `frames_emitted` (§9.2) |

The `SRTO_SNDDATA` detector (§3.5) reads a value already surfaced internally as
`TransportStats::send_buf_pkts` and already published as
`Event::SrtStats { send_buffer, .. }`. It needs nothing new on the wire.

### 10.2 `spool.enabled` stays `false`, and the disk spool sits BEHIND the RAM ring

- The default does not change. `spool-default-analysis.md:§6.4` item 4 stands.
- Store-and-forward remains **opt-in**, and when enabled it sits **behind** the RAM
  ring: the shadow window is the first line, the disk spool is what absorbs an
  outage longer than `window_secs` for operators who have chosen completeness over
  liveness. It is never the survivability mechanism — §5 makes survivability
  unconditional, which is the correction `spool-default-analysis.md:§2.2` asked for
  ("the load-bearing contribution to recoverability is the `return true`, not the
  disk write").
- Enabling the disk spool remains gated on §9.1 being fixed first.

### 10.3 No receiver-side changes

Nothing in `srtla`, `srtla-send-rs` or `irl-srt-server` changes. The rig in §1 is
built from their released binaries unmodified, and the design depends on no
receiver behaviour beyond what §3.4 measured.

---

## 11. Consequences

**Positive.**

- A successful reconnect actually resumes the stream, in-process, at real time —
  finally delivering what ADR-0005 promised (§9.5).
- The ~5.2 s silent-loss blind spot (§3.1) collapses to ~450 ms, using a signal
  already polled.
- Outages shorter than the detection delay stop being invisible. On the dev-host rig
  a 3 s all-links-down event produces zero errors, zero events, and 2 MB of lost
  media with every surface reporting health (§3.1, A6-cut3). **On the board the same
  blind spot is not merely lossy, it is terminal**: a 2 s outage kills the session
  outright and it never returns (§2.3, C5).
- The 13.47 Mbps replay ceiling — confirmed real (§3.3) — is removed by
  construction, not retuned.
- `alsasrc`'s 3 s rebuild storm and its journald flood disappear, because the flow
  error that triggers them no longer occurs (§5). **This is measured, not
  anticipated**: §2.3 recorded 44–62 `GstAlsaSrc … reason error (-5)` lines per cell,
  one fresh `alsasrcN` every ~3 s for as long as the process survived.
- Memory cost is bounded, declared and preallocated: 1.25–15 MB across the whole
  4–12 Mbps × 2–8 s configuration space, against a 64 MiB cap that never binds in
  range (§6.1). Zero disk, zero eMMC writes.
- The watchdog/systemd backstop is untouched and still bounds the worst case (§7).

**Negative / accepted.**

- A reconnect duplicates up to ~4 s of content (§6.4). Accepted, bounded, marked
  with `discontinuity_indicator`, and declared.
- C1's gap is ~450 ms, not zero. Declared honestly rather than claimed (§8).
- One more thread (the egress worker). Justified by §3.3's 2.0 s blocking `send`:
  that work cannot live on the supervision loop.
- The board's (b1) baseline was taken on a **single-uplink** bond (§2.3), so no
  measurement here covers SRTLA rebalancing across a *partial* link failure. The
  contract makes no claim about that case.
- **Bond re-formation (≈ 5.9 s, §2.3) is upstream of everything this ADR changes.**
  The detector, the ring and the replay all sit in `cerastream`; they cannot make
  `srtla_send` re-register faster. C1/C2 are therefore contracts about not *dying*
  and not *losing* media, not about the link returning sooner.

**Neutral.**

- ADR-0001's transport boundary is unchanged — the seam is still
  `appsink → Transport::send`; only *which thread* calls it moves.
- ADR-0002's control IPC is unchanged (§10.1), and teardown/restart stays the
  supervisor's call.

---

## 12. What the implementation must do

A checklist for the change that follows, and for its reviewer:

1. Appsink callback: non-blocking bounded push only. Never calls `transport.send`;
   never returns `FlowError::Error` for a transport fault. (§5)
2. One preallocated bounded deque, sized by §6.1, drop-oldest, holding sent and
   unsent chunks in one FIFO. (§6.1, §6.2, §7.1)
3. One exclusive egress worker owning `send`/`start`/`stop`; supervision loop does
   no egress work; bounded join on shutdown. (§7)
4. Failure detection from `SRTO_SNDDATA` depth + stale RTT at the existing 20 ms
   cadence, threshold ≈ 200 packets. (§3.5)
5. Event-driven replay with **no** per-tick chunk budget anywhere on the egress
   path; `DRAIN_BATCH_CHUNKS` removed from the replay loop. (§6.3)
6. Resume point from `snd_buf_pkts` + a `latency_ms` margin; first replayed chunk
   marked discontinuous. (§6.4)
7. Skip-to-live as one atomic deque operation when backlog age > `window_secs`.
   (§6.5)
8. Liveness recorded **only** on a successful `transport.send()`. (§7)
9. The five fixes of §9, each with a test — including the
   reconnect-exhausted-while-retaining case that no test covers today. (§9.1)
10. Zero new IPC/binding fields; `spool.enabled` still `false`. (§10.1, §10.2)
11. Edge-triggered link-down/link-up logging, not per-chunk. (§5)

---

## 13. Source map

| Claim | Location |
|---|---|
| `egress_chunk` fuses survivability/retention/liveness | `crates/cerastream/src/engine/pipeline.rs:158-189` |
| Liveness recorded iff `egress_chunk` returns true | `crates/cerastream/src/engine/pipeline.rs:100-139` |
| `DRAIN_BATCH_CHUNKS = 256` | `crates/cerastream/src/engine/buffering.rs:62` |
| Drain runs on the supervision loop, then sleeps `loop_tick` | `crates/cerastream/src/run.rs:232`, `:238` |
| `CERASTREAM_RUN_TICK_MS` default 200 | `crates/cerastream/src/run.rs:203` |
| `reconnect_tick`, `Failed` short-circuit, unconditional resume publish | `crates/cerastream/src/engine/transport.rs:126-204` |
| `pipeline_playing` from `current_state()` | `crates/cerastream/src/engine/reporting.rs:44` |
| Bus errors → `CaptureVideoError` | `crates/cerastream/src/engine/capture_rebind/bus_error.rs:203-210` |
| `ProcessErrorCode::SrtConnectionLost` exists already | `crates/cerastream-ipc/src/error.rs:141` |
| `DEFAULT_STALL_MS = 3000` | `crates/cerastream-core/src/liveness.rs:43` |
| `watchdog_healthy()` | `crates/cerastream/src/engine.rs:632-639` |
| SRT sockopts set at connect (no `SNDSYN`/`SNDTIMEO`/`PEERIDLETIMEO`) | `crates/cerastream-transport/src/srt.rs:232-278` |
| `SRT_MAX_OHEAD = 20` | `crates/cerastream-transport/src/srt.rs:21` |
| `SRTO_SNDDATA` read (`send_buf_pkts`) | `crates/cerastream-transport/src/srt.rs:344-358`, `srt_transport.rs:164-187` |
| `srt_send` framing at `payload_size` (1316 / 1128) | `crates/cerastream-transport/src/srt_transport.rs:133-158` |
| Reconnect window 1+2+4+8+16+30×5 ≈ 181 s | `crates/cerastream-transport/src/reconnect/mod.rs:19-24` |
| Design substrate: fused concerns, drop-through, §5.1–§5.5, 13.48 Mbps | `spool-default-analysis.md` §2.2, §3.1, §4, §5, §6.4 |
| In-process reconnect decision + its four binding constraints | `docs/adr/ADR-0005-supervision.md` |
| Transport boundary (`appsink → Transport::send`) | `docs/adr/ADR-0001-transport-boundary.md` |
| Control IPC additive-only rule | `docs/adr/ADR-0002-control-ipc.md` |

---

## 14. Where the implementation landed

| §12 item | Where |
|---|---|
| 1. Appsink pushes only, never fails the pipeline | `engine/pipeline.rs::attach_appsink` |
| 2. One preallocated bounded deque, drop-oldest, sent + unsent in one FIFO | `engine/catchup.rs::CatchUpRing` |
| 3. One exclusive worker; supervision loop does no egress work; bounded join | `engine/egress.rs::{egress_loop, join_bounded}`, `run.rs`, `engine/teardown.rs` |
| 4. `SRTO_SNDDATA` + stale-RTT detection at 20 ms, ≈200 packets | `engine/egress_signals.rs::SendBufferDetector` |
| 5. Event-driven replay, no per-tick chunk budget | `engine/buffering.rs::drain_step` (`DRAIN_BATCH_CHUNKS` deleted) |
| 6. Resume point + first replayed chunk marked | `engine/egress_signals.rs::resume_rewind_chunks`, `CatchUpRing::rewind` |
| 7. Skip-to-live as one atomic deque operation | `CatchUpRing::skip_to_live` |
| 8. Liveness only on a successful send | `engine/egress.rs` (`EgressOutcome::Sent` arm) |
| 9.1 zombie | `engine/transport.rs::reconnect_step` → `EgressHandles::terminal` |
| 9.2 `pipeline_playing` | `engine/reporting.rs::Session::is_producing` |
| 9.3 resume on real egress | `engine/egress.rs` (first `Sent` after a reconnect) |
| 9.4 egress bus errors as transport | `engine/capture_rebind/bus_error.rs::egress_transport_error` |
| 9.5 ADR-0005 consequences | `docs/adr/ADR-0005-supervision.md` |
| 10. Zero new IPC/binding fields; `spool.enabled` still `false` | `bindings/` untouched; `Config::default()` unchanged |
| 11. Edge-triggered link logging | `engine/egress_signals.rs::LinkEdgeLog` |

**Two defects the board link-drill found after the suite was green, both fixed here
and both locked red-first** (the narrative is §8.1.6):

| Defect | Fix | Test |
|---|---|---|
| The `SNDDATA` detector declared the egress down but never armed a reconnect episode — a 30 s board outage never recovered | the detector path now sets the session-level `reconnect_request` `reconnect_step` needs to `begin()` (`engine/egress.rs`) | `the_early_detector_alone_arms_a_reconnect_and_the_stream_returns` |
| A catch-up replay tripped the detector on its own burst, producing a second discontinuity for one outage | drainage discriminates: a stale-RTT run resets whenever depth falls below its peak, because a dead peer's buffer only grows (`engine/egress_signals.rs`) | `a_draining_send_buffer_never_trips_the_detector_during_a_replay_burst`, `a_send_buffer_that_only_grows_still_trips_the_detector` |

**Two refinements the implementation made, both deliberate and both tested.**

1. **The detector reads `transport.stats()` on the egress worker, not on the
   `bitrate_loop`.** §3.5 described the signal and its 20 ms cadence, which are
   unchanged; the reader moved because `bitrate_loop` only runs for a *transcode*
   session — a passthrough session has no encoder to drive and would therefore have
   had no early detection at all. The worker also owns the reconnect it triggers, so
   the signal and the action it arms no longer live on different threads. No new
   thread: the worker is the one §7 already sanctions.

2. **The RAM ring is not aged out while the disk spool is engaged behind it, and it
   keeps handing its tail to that spool during a replay.** §6.5's skip-to-live exists
   so the ring never becomes a latency debt the stream cannot repay. With the opt-in
   disk tier engaged the ring is not the last line — it is a hand-off queue to a tier
   whose entire purpose is completeness over liveness — so ageing it out there would
   discard exactly the media that operator asked to keep. The end-to-end
   `store_and_forward` test found this: replaying the disk backlog to completion first
   left everything encoded meanwhile unsent and stale, producing a second
   discontinuity for one outage. The replay now interleaves on a wall-clock slice,
   which is not a chunk budget and caps no throughput.

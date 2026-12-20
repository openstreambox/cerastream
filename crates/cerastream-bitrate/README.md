# cerastream-bitrate

The 20 ms bitrate-control loop for cerastream. `adaptive` and `fixed` are a **parity
port** of ceracoder's C bitrate controller (`src/core/bitrate_control.c`,
`balancer_{adaptive,fixed}.c`, `balancer_runner.c`, `config.c`); `aimd` keeps
ceracoder's name and config section and has its own controller. The crate is
decoupled from libsrt: it takes a transport-agnostic `LinkStats`, optionally a
`Delivery` account of the packets, and emits a target bitrate. See
[`../../docs/ARCHITECTURE.md`](../../docs/ARCHITECTURE.md) §1, §5.

## Algorithms

| Balancer | Behaviour |
|----------|-----------|
| `adaptive` (default) | RTT + send-buffer EMA control. Increase `30 Kbps + 3.3%` every ≥500 ms when stable and the stream fills the target; light decrease `100 Kbps` every ≥200 ms; heavy decrease `100 Kbps + 10%` every ≥250 ms; emergency drop to `min` on RTT ≥ latency/3 or buffer > `bs_th3`. Packet-loss congestion at `loss_rate > 0.5`. |
| `fixed` | Emits `max_bitrate` (rounded to 100 Kbps) unconditionally. |
| `aimd` | Cuts to what the peer acknowledged when a queue builds, keeps the rate through an interruption, and goes back fast to what the line last carried. See [below](#aimd). |

All defaults and bounds match `ceracoder.conf.example` / `config.c`
(`min 300`, `max 6000`, latency `2000`, adaptive `incr 30 / decr 100 / 500 / 200`,
aimd `incr 50 / decr_mult 0.75 / 500 / 200`, loss threshold `0.5`). Output is clamped to
`[min, max]` and floored to the nearest 100 Kbps, exactly as the C does.

### `aimd`

ceracoder's `aimd` reads a full send buffer as a full line. While a link is away the
buffer is always full, so that controller cuts several times a second, goes on
until the backlog is gone, and then needs about half a minute to come back. This one
tells the two apart.

| What it sees | What it does |
|--------------|--------------|
| Round trip above the lowest one of the last 30 s by 150 ms or 60 % of it, whichever is more (at most a third of the latency), for 60 ms | Cuts below the acknowledged rate, further the longer the queue is. The next cut waits a round trip and 700 ms, and a queue that shrinks is left alone. |
| Over 30 % of the packets are repairs | Cuts to 90 % of what was acknowledged. A radio's own loss stays far below that. |
| The oldest packet is undelivered for a round trip and 450 ms (at most 80 % of the latency), without a queue | Cuts to 70 %. One of several links has died. |
| Nothing comes back for a round trip and 200 ms, or the egress holds the media | Keeps the rate: an interruption says nothing about the line. Its backlog doesn't count for up to 10 s, its repairs for 3 s. |
| The encoder sends less than three quarters of the target (over 600 ms) | Does not grow: the line looks empty at any target. Cuts still happen. |
| None of these | Grows by half every 300 ms up to 95 % of what the line last carried, then by 6 % a step, and faster with every step that holds. |

Below a latency of 2 s a missing packet has fewer repairs before it is late. There the
rate grows past the known ceiling by 3 % a step, it only grows while the oldest packet is
young enough for a repair (a fifth of the way to late, or a round trip and 60 ms), and
the cut for late packets is to 55 %.

A round trip of 0 means that the transport doesn't measure one, as RTMP and RIST don't.
Then it decides nothing, and without a `Delivery` account the rate goes up to the
maximum. The account names its connection, and a new one starts the measurements over.

New bounds keep what is known about the line. When standby ends, the rate starts at the
last live one that the stream filled (see [Live limits](#live-limits)) and that counts as
what the line last carried; after a long standby it starts at the maximum. The round trip
seen during standby stays.

Acknowledgements are cumulative and stop at the first missing packet, so they only
measure the line while no packet is missing. With a hole, a cut is at most 25 % of the
rate.

The `[aimd]` settings keep their names. With the old defaults they change nothing, and the
cut settings count only where they are stricter than the controller's own:

| Setting | Meaning |
|---------|---------|
| `incr_step` | Smallest growth step near the ceiling |
| `incr_interval` | Least pause between growth steps near the ceiling |
| `decr_mult` | Share of the rate that stays after a cut for late packets, where below 0.7 |
| `decr_interval` | Least pause between cuts, where above 700 ms |

Without a `Delivery` account (a transport that keeps none) the round trip is the only
signal.

## Parity contract

This covers `adaptive` and `fixed`. Their arithmetic is reproduced
operation-for-operation, including the `int`/`double` truncation points and the
`f64 == 0.0` first-sample sentinels. Apart from the `adaptive` deviations below, the Rust
output equals the C controller's for any input. Of the eight registered cmocka cases in
ceracoder's `tests/test_balancer.c`, the six for these balancers are transcribed 1:1 in
[`tests/balancer_parity.rs`](tests/balancer_parity.rs); the file header carries the
cmocka-name → cargo-name map. The two for `aimd` test the old controller and are left out.

### Deliberate semantic deviations

**`adaptive`: the previous RTT sample keeps its fraction.** The C controller takes the RTT
as a `double` but stores the previous sample in an `int`. At a steady 47.5 ms every step then
sees a rise of 0.5 ms, the smoothed RTT trend settles at +0.5 ms, above the 0.01 ms increase
gate, and the bitrate stays at the floor after one congestion event. Here both samples are `f64`, so a
steady RTT gives a trend of zero. At whole-millisecond RTTs this change alone leaves the
output unchanged.

What the increase gate guarantees is narrower than "no increase while the RTT rises": it
lets a smoothed rise below 0.01 ms per 20 ms step (0.5 ms/s) through. The C controller
rarely met that gate at a fractional RTT, so with the fraction kept, two states it never
reached in practice became reachable. The next two deviations close them:

**`adaptive`: no increase while a decrease condition holds.** The C controller checks the
increase last, so it reaches it whenever a decrease is due but its deadline is still closed.
After a heavy cut, a queue that stays above `bs_th2` could then raise the rate on the next
step. Here an increase also needs every decrease condition (`bs_th1`, `bs_th2`, `bs_th3`,
`rtt_th_max`, `srt_latency / 5`, `srt_latency / 3`, loss) to be clear, including the
emergency ones at the floor, where they cannot cut any further.

**`adaptive`: a light cut does not hold back a heavy one.** The C controller has one decrease
deadline. A light cut set it 200 ms ahead, so a loss burst right after it could decay below
the loss threshold before the heavy cut was allowed. Here the heavy cut has its own deadline,
moved only by heavy cuts and the floor; the light deadline is never earlier than it.

Both change only the decisions made in congested steps; a later clean step can still differ
because it starts from the state those decisions left. The cmocka cases are unchanged.
[`tests/adaptive_rtt_trend.rs`](tests/adaptive_rtt_trend.rs) covers these three deviations.

**`adaptive`: no increase while the stream does not fill the target.** The C controller
raises the target on an empty line, whatever the encoder makes of it. A dark picture takes
almost no bitrate, so the target climbs to rates nobody tried, and the returning picture
overruns the line. Here an increase also needs a stream that sent at least three quarters of
the handed-out target over the last 600 ms ([`src/fill.rs`](src/fill.rs)). The runner counts
the sent packets of the `Delivery` account for it. The sampled send rate won't do: every
reader of the socket's statistics starts it over. Nothing grows while the stream is held
back, and that time doesn't count afterwards. An encoder that stays somewhat below its
target keeps the growth it had. Without a `Delivery` account the check is off. `aimd` grows
under the same condition.
[`tests/dark_picture.rs`](tests/dark_picture.rs) covers both.

Two structural notes that are *not* behaviour changes:

- **`LinkStats.loss` → `pkt_loss_total` mapping.** The C controller takes
  `pkt_loss_total` and `pkt_retrans_total` separately but only ever uses their *sum*
  (`loss_delta + retrans_delta`). The transport-facing `LinkStats` exposes a single
  cumulative `loss` channel; the adapter feeds it as `pkt_loss_total` with
  `pkt_retrans_total = 0`. Because only the sum matters, this is mathematically exact.
- **Pathological-input hardening.** `LinkStats::into_balancer_input` clamps an
  out-of-`i32`-range `snd_buf`, substitutes `0.0` for non-finite `rtt`/`send_rate`, and
  treats a missing (`None`) `loss` as no new loss — each reported via a typed
  `StatsWarning`. These guards only ever fire on inputs the C never receives (it reads
  fixed-width SRT counters); on valid inputs the adapter is a pass-through.

## Tests

```bash
cargo test -p cerastream-bitrate          # parity, aimd, RTT trend, pathological, proptest
cargo clippy -p cerastream-bitrate -- -D warnings
```

- [`tests/balancer_parity.rs`](tests/balancer_parity.rs) — the 6 transcribed cmocka cases.
- [`tests/adaptive_rtt_trend.rs`](tests/adaptive_rtt_trend.rs) — recovery from the floor at
  fractional RTTs, no increase on any step while the RTT climbs or the queue stays above
  the heavy threshold, and a heavy cut right after a light one.
- [`tests/dark_picture.rs`](tests/dark_picture.rs) — a modelled line whose picture goes
  dark and returns: no growth meanwhile, no resume above what the line carried whenever
  the gap begins, and unchanged growth for a stream that fills its target.
- [`tests/proptest_bounds.rs`](tests/proptest_bounds.rs) — 10 000 random stat sequences;
  output is always within `[min, max]` and a 100 Kbps multiple.
- [`tests/pathological.rs`](tests/pathological.rs) — `rtt=0`, `loss=None`,
  `snd_buf=u64::MAX`: no panic, output clamped, typed warnings emitted.

## Live limits

`BalancerRunner::update_bounds` still resets `adaptive` and `fixed` as in ceracoder,
except for the baselines of SRT's cumulative loss counters. `aimd` keeps what it knows.
For live edits, `retune` accepts the new limits in bps and clamps the internal
target before rounding. Adaptive and AIMD keep their sample history and timers.
Fixed takes the new maximum.

`resume` leaves standby: it resets the controller like `update_bounds`, then starts
it from a given rate instead of the ceiling. The seed is clamped min-then-max, no
increase runs for one full interval, and adaptive also starts its throughput
estimate at the seed, because a zero estimate puts the heavy-cut buffer limit at
zero and the first in-flight packets would cut the seeded rate. Fixed ignores the
seed. [`tests/standby_seed.rs`](tests/standby_seed.rs) covers it.

`proven_bps` is the seed to save: the last target that the stream filled, or the current
one where that is less. A target counts once the stream has filled it, or a higher one,
for 300 ms. Until a stream fills any, the rate it started at stands in.

## Clock

Timing is timestamp-driven (millisecond stamps on `BalancerInput`). The injectable
`Clock` trait provides `MonotonicClock` for production and `ManualClock` for
deterministic timing tests; the control tick is `BITRATE_UPDATE_INTERVAL_MS = 20`.

# cerastream-bitrate

The 20 ms bitrate-control loop for cerastream. A **parity port** of
ceracoder's C bitrate controller (`src/core/bitrate_control.c`,
`balancer_{adaptive,fixed,aimd}.c`, `balancer_runner.c`, `config.c`). The crate is
decoupled from libsrt: it takes a transport-agnostic `LinkStats` and emits a target
bitrate. See [`../../docs/ARCHITECTURE.md`](../../docs/ARCHITECTURE.md) §1, §5.

## Algorithms

| Balancer | Behaviour (ported from ceracoder) |
|----------|-----------------------------------|
| `adaptive` (default) | RTT + send-buffer EMA control. Increase `30 Kbps + 3.3%` every ≥500 ms when stable; light decrease `100 Kbps` every ≥200 ms; heavy decrease `100 Kbps + 10%` every ≥250 ms; emergency drop to `min` on RTT ≥ latency/3 or buffer > `bs_th3`. Packet-loss congestion at `loss_rate > 0.5`. |
| `fixed` | Emits `max_bitrate` (rounded to 100 Kbps) unconditionally. |
| `aimd` | Additive increase `50 Kbps`/500 ms; multiplicative decrease `×0.75`/200 ms; emergency drop to `min` on RTT ≥ latency/3. |

All defaults and bounds match `ceracoder.conf.example` / `config.c`
(`min 300`, `max 6000`, latency `2000`, adaptive `incr 30 / decr 100 / 500 / 200`,
aimd `incr 50 / decr_mult 0.75 / 500 / 200`, loss threshold `0.5`). Output is clamped to
`[min, max]` and floored to the nearest 100 Kbps, exactly as the C does.

## Parity contract

The arithmetic is reproduced operation-for-operation, including the `int`/`double`
truncation points and the `f64 == 0.0` first-sample sentinels. Apart from the `adaptive`
deviations below, the Rust output equals the C controller's for any input. The eight registered
cmocka cases in ceracoder's `tests/test_balancer.c` are transcribed 1:1 in
[`tests/balancer_parity.rs`](tests/balancer_parity.rs); the file header carries the
cmocka-name → cargo-name map that proves full coverage.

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
because it starts from the state those decisions left. The eight cmocka cases are unchanged.
[`tests/adaptive_rtt_trend.rs`](tests/adaptive_rtt_trend.rs) covers all three deviations.

**`aimd`: the RTT threshold keeps its fraction and a 3 ms margin.** The C controller
truncates `1.5 x baseline` to whole milliseconds. Under a 2 ms baseline that puts the
threshold at or below the baseline itself (a 0.6 ms baseline gives 0), so a quiet LAN
path reads congested on almost every sample and AIMD sits at its floor. Here the
threshold is `max(1.5 x baseline, baseline + 3 ms)` in `f64`. At a baseline of 6 ms or
more it is the C's value without the truncation; `rtt_th_max` still reports it
truncated. [`tests/aimd_thresholds.rs`](tests/aimd_thresholds.rs) covers it.

**`aimd`: optional send-buffer threshold scaled by rate x RTT (`aimd_bdp_threshold`,
off by default).** `SRTO_SNDDATA` counts the packets in flight as well as the queue, and
in flight is about rate x RTT: 10 Mbps over 300 ms is 285 packets of 1316 bytes, so the
fixed 100 cuts a healthy long path on every step. With the flag on the threshold is the
in-flight count at the current rate and a minimum-RTT estimate, times
`max(1.5, 1 / decr_mult + 0.1)` (so one cut clears the in-flight data from before it),
capped at `latency / 3` worth of data and never below 100. The minimum-RTT estimate
follows a lower sample at once and drifts up 0.1 % per step, so a standing queue does
not raise its own threshold. The engine gives this threshold the session's applied
latency and the mean bytes per SRT packet (`BalancerRunner::set_send_path`): a reduced or
FEC payload sends each 1316-byte mux buffer as two packets, 658 bytes on average, which
doubles the packet count for the same data. Off, the output is the C's. The same test
file covers it.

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
cargo test -p cerastream-bitrate          # parity, RTT trend, pathological, proptest
cargo clippy -p cerastream-bitrate -- -D warnings
```

- [`tests/balancer_parity.rs`](tests/balancer_parity.rs) — the 8 transcribed cmocka cases.
- [`tests/adaptive_rtt_trend.rs`](tests/adaptive_rtt_trend.rs) — recovery from the floor at
  fractional RTTs, no increase on any step while the RTT climbs or the queue stays above
  the heavy threshold, and a heavy cut right after a light one.
- [`tests/proptest_bounds.rs`](tests/proptest_bounds.rs) — 10 000 random stat sequences;
  output is always within `[min, max]` and a 100 Kbps multiple.
- [`tests/pathological.rs`](tests/pathological.rs) — `rtt=0`, `loss=None`,
  `snd_buf=u64::MAX`: no panic, output clamped, typed warnings emitted.

## Live limits

`BalancerRunner::update_bounds` still resets the controller as in ceracoder.
For live edits, `retune` accepts the new limits in bps and clamps the internal
target before rounding. Adaptive and AIMD keep their sample history and timers.
Fixed takes the new maximum.

`resume` leaves standby: it resets the controller like `update_bounds`, then starts
it from a given rate instead of the ceiling. The seed is clamped min-then-max, no
increase runs for one full interval, and adaptive also starts its throughput
estimate at the seed, because a zero estimate puts the heavy-cut buffer limit at
zero and the first in-flight packets would cut the seeded rate. Fixed ignores the
seed. [`tests/standby_seed.rs`](tests/standby_seed.rs) covers it.

## Clock

Timing is timestamp-driven (millisecond stamps on `BalancerInput`). The injectable
`Clock` trait provides `MonotonicClock` for production and `ManualClock` for
deterministic timing tests; the control tick is `BITRATE_UPDATE_INTERVAL_MS = 20`.

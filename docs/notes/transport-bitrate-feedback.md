# Local transport feedback to encoder bitrate [EXISTS]

## Verification at `2c92693`

The reported missing connection is present on this revision. The production
mapping in `crates/cerastream/src/engine/pipeline.rs::bitrate_loop` is attributed
by Git to `8dfeb62e` (2026-07-21). The detector in `engine/egress.rs` is a separate
consumer, not the only path that reads socket statistics.

The transcode-session wire is:

1. `engine/lifecycle.rs::spawn_threads` constructs the existing `BalancerRunner`
   and starts `bitrate_loop`, with the session transport and encoder setter.
2. `cerastream-transport/src/srt_transport.rs` reads `srt_bstats` and
   `SRTO_SNDDATA` from the local SRT socket.
3. `engine/pipeline.rs::bitrate_loop` maps RTT in milliseconds, send-buffer depth
   in packets, send rate in Mbps and loss to `LinkStats`. Its conversion supplies
   a millisecond timestamp to `BalancerRunner::step_with_delivery`, with the
   transport's `DeliveryStats` where it keeps them and, separately, whether the egress
   holds the media back. AIMD judges the line by those two. Adaptive only grows by them:
   like AIMD, it raises no target that the packets sent don't fill.
4. Each successful tick reads the floor, ceiling and standby flag together from
   `LiveBitrateBounds`. Initial setup and transitions into or out of standby use
   `runner.update_bounds`. Live edits use `runner.retune` so Adaptive and AIMD
   keep their congestion history and clamp the target to the new range. Fixed
   follows the ceiling. If several edits arrive between samples, the controller
   applies their combined clamp before resuming under the final limits.
   The loop converts bps to Kbps and applies the floor
   before `set_encoder_bitrate` writes the encoder property.
5. Commands and ticks publish the encoder target separately from the configured
   ceiling, and hand it to the egress worker, which sizes a paced release by it. During standby, a live edit updates the reported ceiling and the
   limits to restore without lifting the temporary floor.
6. The loop saves the rate to resume from on every tick outside standby: the target, but
   at most `runner.proven_bps`, the last one the stream filled. The camera can be dark for
   seconds before standby begins, and the target says nothing about the line then.

Passthrough has no encoder and starts no bitrate thread. A throttle is neither a
start failure nor a reconnect request. No detector threshold, reconnect deadline,
ACK+NAK detector logic, algorithm threshold, GOP setting or SRT option changes in
this verification. No second stats-file or srtla JSON-RPC consumer is needed.

## ACK disposition

`TransportStats.peer_feedback_packets` exposes received **ACK + NAK** packets.
It cannot supply an ACK-only total: NAK traffic is peer activity, not ACK traffic.
The raw SRT performance structure has separate counters, but the current transport
interface combines them before returning the snapshot.

`LinkStats.ack_total` remains zero, now explained at the mapping site. It is not
read by `into_balancer_input`, and `BalancerInput` has no ACK field, so changing it
would not change adaptation. An ACK-only field would require an explicit
transport-interface extension; the combined detector counter must not be relabeled
or changed for this purpose.

## Host seam tests

`crates/cerastream/src/engine/tests/transport_bitrate.rs` runs the production
20 ms loop with the real adaptive runner and real `x264enc` GObject property.
Only the `Transport` source of statistics is simulated. Each callback reads the
actual property after the production setter writes it. Sample-count termination
requires no test-side sleep or polling thread.

```sh
cargo test -p cerastream --bin cerastream engine::pipeline::transport_bitrate -- --nocapture
```

- **Pressure:** 100 samples at 300 ms RTT, 1000 queued packets and 2 Mbps send
  rate. With 1000–6000 Kbps bounds, the observed property fell **6000 → 2000 Kbps**.
- **Recovery:** the same runner then receives 200 samples at 20 ms RTT, an empty
  buffer and 6 Mbps send rate. The property rose **2000 → 2800 Kbps**, without a
  controller restart or bounds reset. Assertions require direction and bounds,
  not those timing-dependent exact values. Real links report fractional RTTs;
  `crates/cerastream-bitrate/tests/adaptive_rtt_trend.rs` covers recovery at a
  steady fractional RTT, which needs the previous sample kept as `f64`.
- **Live bounds:** under continued pressure, the existing atomic pair changes
  from 1000–6000 to 2550–4050 Kbps. Subsequent writes stay inside the complete new
  range and reach its non-round 2550 Kbps floor.

### RED provenance: mutation, not an unfixed production bug

The pressure test passed before any production change. There is therefore **no
baseline RED for missing wiring** on `2c92693`. To prove regression sensitivity,
the mapping was temporarily changed to feed zero RTT and zero send-buffer depth
while still polling the simulated transport. The pressure test then reported:

```text
sustained transport pressure: 6000 -> 6000 kbps
transport pressure never lowered the encoder
test result: FAILED. 0 passed; 1 failed
```

The mutation was restored; it is not part of the change. The committed production
mapping is behaviorally unchanged. The deliverable is seam coverage and corrected
architectural documentation, not a newly connected controller.

### Full host gate

`cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and Rust
diagnostics on both changed source files passed. The complete test suite,
including parity and the default 60-second streaming E2E, passed with:

```sh
GST_PLUGIN_FEATURE_RANK=nvh264dec:0 cargo test --all
```

Without that process-local override, the host's auto-selected `nvh264dec` failed
`decodebin_deferred_link_completes_on_pad_added`. The core-only test reproduced
the failure without compiling the changed engine module; a standalone
`videotestsrc → x264enc → h264parse → decodebin → fakesink` pipeline identified
`nvh264dec` reporting `No valid frames decoded before end of stream`. Disabling
that decoder's auto-selection let the existing test decode successfully. No test
or assertion was changed, and no decoder rank was persisted in code or config.
Existing hardware-only ignored tests remain ignored; this gate claims no board
coverage.

## Evidence limits

These tests prove encoder **property** reduction and recovery from simulated
transport pressure. They do not run a live media pipeline, prove emitted bitrate,
reproduce hardware I-frame bursts, or qualify thresholds over SRTLA. Neither bench
board was contacted. Hardware investigation remains separate; this result does
not explain why adaptation appeared ineffective in the reported board run.

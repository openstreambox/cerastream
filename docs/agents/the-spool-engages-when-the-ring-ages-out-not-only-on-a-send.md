<!-- Moved verbatim from AGENTS.md on 2026-10-05 by lean-rules-docs-landing-latam -->

## THE SPOOL ENGAGES WHEN THE RING AGES OUT, NOT ONLY ON A SEND FAILURE (2026-09-20) [EXISTS — board-reproduced on an Orange Pi 5+, fix is host-verified]

A 200 s all-links-down spool cell on a real HDMI-RX source at 4500 kbps absorbed
**0 bytes** into the configured disk spool and discarded the backlog **9 times**,
against ADR-0009 §8.1.1's own `c4` row of 10.6 MB absorbed and 0 skips. Reproduced
2/2 in the original drill and again on a fresh run with a 0.5 s sampler: across 463
samples covering the whole cell the spool directory held **0 files, 0 bytes**, so
this was never "drained before the measurement".

**`/data` headroom was not the cause**, and the fresh run measured it rather than
assuming: `min(max_bytes, free − data_reserve_bytes)` = **117,121,024 bytes** of
effective budget at cut time. The earlier "the full 1 GiB must fit above the
reserve" hypothesis is refuted by `DiskSpool::effective_budget`'s `min`.

**The cause is that the spool had exactly ONE engage site and the outage never
reached it.** `egress_chunk` engages the spool when `transport.send` fails — but
ADR-0009 §3.5's early detector declares the egress down from the **`SRTO_SNDDATA`
depth alone** and sets `blocked = true`, and a blocked worker never offers the
socket a chunk, so `egress_chunk` is not called for the entire outage. §6.5 then
ages the ring out with the disk tier still empty. The board journal is unambiguous:

```
+0.361  egress link down: send backlog elevated (SRTO_SNDDATA) with a stale RTT
+8.393  egress backlog aged past the catch-up window; resuming at live     (×9)
+88.853 Watchdog timeout (limit 1min 30s)!
```

Zero `the disk spool behind the ring is absorbing` lines in the whole cell.

**The fix is a second engage site at the age check** (`egress_loop`): when a spool
exists and `CatchUpRing::backlog_aged` is true, engage it and absorb instead of
discarding. `backlog_aged` is `skip_to_live`'s test without its discard — asking
`skip_to_live` is not an option, because asking it is what destroys the backlog.
Four things about it are deliberate:

- **It cannot fire on a healthy stream, and the `down` gate is what guarantees
  that.** The predicate is exactly the one §6.5 already evaluated every iteration,
  so nothing new runs until the backlog has aged past `window_secs` — but ageing
  alone is NOT enough, because a merely congested link ages its backlog too. The
  edge additionally requires the egress to be reported `down`. Without that gate a
  slow-but-alive link engages the spool, `egress_chunk` diverts every later chunk
  to disk, the `Absorbed` arm never sets `reconnect_request`, no reconnect episode
  opens, `start_drain` never fires, the spool never drains or disengages, and §9.1
  restarts the engine at 90 s with `Ring::open` wiping the segments — a dark
  stream and destroyed media on a link that never failed. §6.5's discard is the
  CORRECT answer to congestion. Locked by
  `a_congested_but_alive_link_discards_its_aged_backlog_and_never_engages_the_spool`.
- **It cannot create an engagement the ORIGINAL site could not**, which is why it
  also requires `!terminal`. `egress_chunk` sits BELOW the §9.1 terminal check, so
  once the bounded reconnect window is spent nothing could previously start
  absorbing — and a terminal worker never polls a reconnect again, so the drain
  session can never open and a first engagement there writes media nobody can read
  before `Ring::open` clears it at the restart. An already-engaged spool keeps
  absorbing past the latch: pre-existing, deliberately unchanged. Locked by
  `a_terminal_session_never_engages_the_spool_it_could_no_longer_drain`.
- **It does not touch the detector's recovery path.** `ReconnectArm`
  rechecks the original socket on every poll, and a socket released before the
  1000 ms deadline is back long before the 2–8 s age check engages anything. A
  hold can last up to 3000 ms after the alarm, longer than a short ring window, so
  the age check may engage the spool during a hold. A worker with a spool
  configured sends no probe chunk at all, so the hold ends on the peer's own
  ACK/NAK, a failed stats read or the cap, and no probed chunk can fall between
  the ring and the spool. `recovered_during_detector_backoff_with_spool_keeps_the_original_socket`
  is byte-unaffected.
- **The anti-zombie property is untouched.** Absorbed bytes still record no
  liveness, so the `WatchdogSec = 90` backstop still fires and the engine still
  restarts idle — both board cells below died to the watchdog at ~+89 s.
- **Engaging is logged**, because the defect's whole signature was an outage with
  no spool evidence in the journal at all.

**The discriminator ran on the same board, same source, same config — only the
bitrate changed.** At **300 kbps**, 263 KB of `SRTO_SNDDATA` takes ~7 s to
accumulate, so §3.1's ~5.2 s `send()` window wins the race instead: the engine
logged `transport send failed; the disk spool behind the ring is absorbing` at
**+5.126 s** and absorbed **3,727,680 bytes with 0 skips**. That is also why Rock
never reproduced it — its synthetic ~155 kbps source cannot reach the 200-packet
alarm depth before `send()` starts failing, so Rock has only ever exercised the
send-failure engage site.

Regression lock:
`a_detector_blocked_worker_spools_its_aged_backlog_instead_of_discarding_it`
(mutation-verified RED, and its stderr reproduces the board's exact two-line
signature) plus `backlog_aged_answers_skip_to_lives_question_without_destroying_the_backlog`.
`a_ram_only_outage_does_abandon_a_backlog_older_than_the_window` is the negative
control: with no spool the discard is unchanged.

**Proof boundary.** The defect is board-reproduced and the mechanism is proven on
hardware by the bitrate discriminator. The fix was then **verified on an Orange Pi
5+**: the exact 4500 kbps cell absorbed **52,068,720 B across 13 segments with 0
skips** against its own parent's **0 B / 9 skips**, the 300 kbps send-failure
control still engaged with 0 skips, the §9.1 watchdog still fired at cut+88.456 s
(identical to the base, so absorbed bytes still record no liveness), and a
short outage under the window never engaged at all.

Two limits are stated rather than smoothed over. **The 52 MB was never delivered
to a receiver inside that cell** — the watchdog restarted the engine at cut+88.5 s
by design, so the session ended before the post-heal window; "absorbed" is proven,
"delivered end-to-end from a 200 s outage" is not claimed. And the board ran the
**unguarded** build: the `down` gate above was added afterwards, in review. That
gate provably cannot alter any cell the board ran, because §3.5's detector stores
`down` before it `continue`s and the age edge is only reachable on a later
iteration — every hardware-observed behaviour is preserved, and the board's own
regression test still passes with the gate in place.

**A separate latent defect this investigation surfaced and did NOT fix:**
`buffering::drain_step`'s replay `transport.send` records no egress liveness, so a
spool replay longer than the remaining watchdog window would be killed mid-replay
even though real bytes are reaching the receiver. It is unreachable in the 200 s
cell (the watchdog preempts at 90 s) and is out of scope here.


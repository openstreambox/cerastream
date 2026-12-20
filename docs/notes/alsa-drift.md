# ALSA capture clock drift

## Characterization boundary

ALSA is the alternative program-audio backend. PipeWire remains the default.
The program's clock must remain independent of the capture oscillator, including
when the device disappears. Physical HDMI, USB and board qualification is separate
from the host measurements described here.

The starting engine revision is `5d373a78cfb7c10d95d7df511414ac10f9b00296`.
Its ALSA program leg connects `alsasrc` directly to the shared normalization
chain and uses GstAudioBaseSrc's default skew slaving. Upstream
[`gstaudiobasesrc.c`](https://github.com/GStreamer/gstreamer/blob/1.28.0/subprojects/gst-plugins-base/gst-libs/gst/audio/gstaudiobasesrc.c)
implements `resample` with the same skew algorithm, rather than a resampler.
That algorithm moves the ring-buffer read position when its clock error reaches
the buffer length. It cannot establish continuity by changing timestamps alone.

The image already installs `gstreamer1.0-plugins-bad`. Its
[trixie arm64 file list](https://packages.debian.org/trixie/arm64/gstreamer1.0-plugins-bad/filelist)
includes `libgstsoundtouch.so`, which provides the `pitch` factory. The host has
that factory in GStreamer 1.28.9. A controller steering its floating-point `rate`
property is therefore the first candidate, without an image package addition.
The second candidate, only if the first fails the fixed limits, changes an
integer input rate through `capssetter` before `audioresample`.

## Host method

The baseline fixture derives from the real GstAudioSrc. Its ring buffer and
clock-slaving algorithm are native GStreamer; only the hardware read and
pipeline clock are simulated. The post-capture acceptance driver instead uses
standard GStreamer appsrc, matching the sample-counter timestamps and data
produced after native skew slaving is disabled. It generates the same smooth
source-time quadrature signal and advances a GstTestClock by the elapsed time
for the requested oscillator error. It has no custom producer/consumer read
credit scheduler. Neither sleeps nor workstation scheduling determine the skew.
Separate tests check the native ALSA source properties and exercise the actual
initial/rebuilt program-source construction.

The four cases are +100, -100, +550 and -550 ppm over four simulated hours.
The source uses stereo F32LE at 8 kHz and 100 ms read segments to bound host work.
This is an accelerated functional test, not a wall-clock soak or a load test.
The two channels carry cosine and sine of source time. Their phase witnesses
sample-time jumps independently of presentation timestamps. Every delivered frame
is checked; exact phase re-anchoring at each buffer prevents accumulation of the
small-angle approximation used for ordinary adjacent frames. Large jumps use
exact `atan2`. The sensor test detects both a missing and a repeated 20-frame
region across a phase wrap. Presentation timestamps are compared with decoded
source time and the independent video-clock timeline; offset slope is fitted
by least squares.

The fixed limits are zero discontinuities longer than 2 ms, absolute offset at
most 80 ms, and absolute fitted slope at most 5 ms per hour. The fixture is not
a listening test and does not qualify real ADC latency, hardware timestamp
accuracy, transport, receiver latency, kernel overruns, Bluetooth, or physical
hotplug.

An initial sawtooth marker was rejected as a sensor: its intentional jumps
ring through an interpolating filter. It confused marker edges with drift
corrections. The smooth quadrature signal removes those input discontinuities.
Phase starts in the signed interval around zero, including filter pre-ringing;
mapping a tiny negative initial phase to an entire positive cycle would add an
artificial one-second offset.

## Baseline

With the controller disabled, the test exercises the original GstAudioBaseSrc
skew path against an independent pipeline clock. These November 15, 2026
measurements use GStreamer 1.28.9; every case covers at least 14,400 seconds of
the simulated pipeline clock.

| Capture error | Jumps over 2 ms | Largest jump (ms) | Largest absolute offset (ms) | Fitted slope (ms/hour) |
| --- | ---: | ---: | ---: | ---: |
| +100 ppm | 1 | 100.000000 | 1440.016087 | 359.962914 |
| -100 ppm | 8 | 100.000002 | 200.010060 | -3.510818 |
| +550 ppm | 1 | 100.000000 | 7920.098979 | 1978.910511 |
| -550 ppm | 40 | 100.000002 | 200.055036 | -0.362756 |

The two negative cases illustrate why a small fitted drift slope is insufficient:
large periodic corrections can hold the mean offset while breaking continuity.
The contract test rejects all four cases.

## Candidate evidence and mechanism

M1 used the same slow clock loop to steer SoundTouch `pitch.rate`, bounded to
2000 ppm with a 50 ppm/second slew. After replacing the custom post-capture driver, all
four cases were repeated with standard appsrc and the actual normalized
48 kHz program format:

| Capture error | Jumps over 2 ms | Largest jump (ms) | Largest absolute offset (ms) | Fitted slope (ms/hour) |
| --- | ---: | ---: | ---: | ---: |
| +100 ppm | 8816 | 66.712529 | 82.603225 | 0.120859 |
| -100 ppm | 1774 | 81.756330 | 99.328389 | 0.008748 |
| +550 ppm | 75 | 61.686590 | 86.504296 | 0.089384 |
| -550 ppm | 0 | 0.010796 | 4.193074 | -0.033102 |

Every case completed four simulated hours. Three failed their continuity
limits; M1 is rejected. Smooth rate commands and small fitted slopes do not
establish source-time continuity through pitch on this input. These are PCM
timecode results, not listening results or a physical-device claim.

M2 relabels a normalized 48 kHz input in integer-Hz steps through `capssetter`
and resamples back to 48 kHz. Both factories already ship in the image's
`gstreamer1.0-plugins-good` and base plugin packages; no package is added.
RK3588 audits every element added to the program for software pixel paths. It
admits this `capssetter` because its caps are audio only and `join` is on, so it
cannot change video caps, and refuses it once either changes (see `docs/PREVIEW.md`).
Keep both when changing the adapter.
The rate range is 47904 through 48096 Hz. The controller compares elapsed time
from the first delivery with the corresponding delivered frame time, averages
packet jitter over updates and uses a 30-second proportional loop. Integer-Hz
quantization is part of the measured plant, not an assumption of exact ratios.

The compensating resampler keeps its default sinc quality and table policy.
A full-table experiment did not resolve a fixture handoff stall and was not
retained. The acceptance driver now uses the platform's appsrc scheduling
instead of that custom handoff. No deadline or continuity budget is enlarged.
Board CPU, memory and overrun behavior still require qualification.

M2 is selected. The standard-source run completed four simulated hours for each
skew with GStreamer 1.28.9:

| Capture error | Jumps over 2 ms | Largest jump (ms) | Largest absolute offset (ms) | Fitted slope (ms/hour) | Delivered-time/clock difference (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| +100 ppm | 0 | 0.689246 | 6.846901 | 0.071644 | 0.632485 |
| -100 ppm | 0 | 0.689276 | 4.148130 | 0.185554 | 4.122333 |
| +550 ppm | 0 | 0.688923 | 20.570742 | 0.062056 | 15.452601 |
| -550 ppm | 0 | 0.689590 | 28.108812 | 0.069033 | 18.208833 |

The final column independently compares total delivered frame time with the
simulated clock, preventing a periodic timecode from hiding whole-period loss.
All fixed limits pass. The native source-policy, early-packet, initial/rebuilt
source-construction and black-video/silence loss regressions also pass. No
physical or subjective listening result follows from these numbers.

Nominal capture PTS cannot describe the relabelled sample rate. Retaining it
would eventually cross audioresample's timestamp-discontinuity threshold and
flush the filter. The adapter removes that internal PTS/DTS and reconstructs
duration, contiguous offsets and program PTS from actual F32 stereo frame
counts. Rate-CAPS changes drain and reset audioresample's own timestamp origin;
the adapter's output timeline includes those drained frames instead of jumping
back to capture-clock timestamps.

A separate failing-first unit regression established a startup bug: a fixed
packet-availability offset changed the requested rate to 1.00003. Clock
comparison now subtracts the first delivered packet on both sides. An early
synthetic packet and a later packet therefore produce the same rate, without
requiring a negative program timestamp.

The four fixed cases run concurrently inside the test. Only the engine package's
test profile is optimized; debug assertions and overflow checks remain enabled.
Nextest reserves all its slots for this case so other live media tests do not
compete with its workers. Each pipeline must reach EOS and cover the full
simulated horizon. The bus wait checks synthetic-clock progress every 60 seconds.
If progress stops just after a check, the next check can still see progress, so
detection can take up to two intervals after the last clock advance. On a stall,
the test process exits nonzero before attempting to stop the native pipeline.
Nextest retains a 10-minute last-resort kill for hangs outside the bus wait,
including setup and teardown. That cap is more than twice the slowest observed
pass: 277.02 seconds at 40% of one CPU, compared with about 214 seconds hosted.
Other nextest timeouts, retry policies and all acceptance thresholds are unchanged.

## Reproduction and qualification

```sh
cargo test -p cerastream --test alsa_drift -j 8 -- --nocapture
CERASTREAM_ALSA_DRIFT_BASELINE=1 cargo test -p cerastream --test alsa_drift -j 8 four_hour_capture -- --nocapture
cargo test -p cerastream --bin cerastream -j 8 engine::audio::drift_tests -- --nocapture
```

The baseline switch belongs to the host fixture. It disables the adapter and
restores default native skew slaving. This negative probe runs ten simulated
seconds, enough to expose its 100 ms discontinuity, and is expected to fail.
The normal four-skew qualification always runs four simulated hours per case.
The earlier full-horizon baseline observations are retained above. This switch
is not a production fallback or operator setting.
The device-loss regression exercises the real program audio actuator while a
black video source and the system clock continue running.

A separate two-minute +550 ppm case supplies driver-clock timestamps before
normalization. It checks continuity and the 80 ms offset bound without treating
its short startup interval as a four-hour fitted-slope measurement.

The bench must still establish absolute HDMI/USB A/V offset, drift over real
four-hour runs, missing or shortened beeps, capture drops, hotplug and no-signal
boot recovery on both shipped boards and both backends. It must include mixed
HDMI/USB capture, a 44.1 kHz source when available, and Bluetooth on PipeWire.
ALSA Bluetooth support is not expanded. Receiver behavior and audible artifacts
on real program material are also outside this host fixture's proof.

## Resync

The proportional loop only corrects drift inside its 2000 ppm clamp, and its
slew limit means a large phase error takes many minutes to remove: a 2-second
capture stall would otherwise stay audible as A/V offset for about 17 minutes.
The program audio adapter therefore re-anchors when capture stays more than
200 ms off the pipeline clock for 500 ms. A capture that fell behind is
re-stamped at the clock with the rate reset to nominal and the buffer marked
DISCONT, so downstream sees one forward gap. A capture that ran ahead sheds
whole buffers until it is back on the clock, so PTS never steps backwards.
Short backlog bursts that settle inside the confirm window do not trigger it.
Each resync logs `alsa-drift-resync` with a running count. How the mixer and
encoder fill the forward gap is a bench question, not covered here.

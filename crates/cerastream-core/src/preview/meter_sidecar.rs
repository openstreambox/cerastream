//! The always-on meter's idle **sidecar** pipeline (ADR-0007/ADR-0010): capture
//! source → `level → fakesink` on the selected audio device.
//! [`build_meter_sidecar_spec_with_backend`] is pure
//! `GraphSpec` surgery (unit tested without gst); the feature-gated live
//! [`MeterSidecarPipeline`] realizes it, opens/closes the capture source with a
//! bounded NULL join (mirroring [`super::idle`]'s fail-closed release), and drains
//! the `level` element's bus messages into [`super::levels::AudioLevel`] samples —
//! the source of the idle-meter levels the [`super::audio_meter::AudioMeterHost`]
//! throttles to ≤10 Hz.

use crate::config::AudioBackend;
use crate::graph::spec::{ElementSpec, GraphSpec};
use crate::sources::spec::audio_capture_source;
use crate::switching::DEFAULT_AUDIO_CAPS;

/// The `level` element's post interval (100 ms ⇒ ≤10 Hz), matching the streaming
/// leg's `splice_audio_level` and the throttle's `MIN_EMIT_INTERVAL_US`.
const LEVEL_INTERVAL_NS: &str = "100000000";

mod names {
    pub const SRC: &str = "meter_alsasrc";
    pub const LEVEL: &str = "meter_level";
    pub const SINK: &str = "meter_sink";
}

/// Build the idle meter sidecar spec for the selected ALSA `device`
/// (`hw:CARD=…`): `alsasrc → level(post-messages) → fakesink`. The `alsasrc` is
/// `provide-clock=false` so the headless sidecar never becomes the pipeline clock
/// master, and low-latency buffered so a device open is fast to release.
#[must_use]
pub fn build_meter_sidecar_spec(device: &str) -> GraphSpec {
    build_meter_sidecar_spec_with_backend(AudioBackend::Alsa, device)
}

/// Build the idle meter sidecar through `backend`. Only the capture source differs;
/// level cadence and sink remain identical.
#[must_use]
pub fn build_meter_sidecar_spec_with_backend(backend: AudioBackend, device: &str) -> GraphSpec {
    let mut g = GraphSpec::new();
    let source = audio_capture_source(backend, device).with_name(names::SRC);
    let source = match backend {
        AudioBackend::Alsa => source
            .prop("provide-clock", "false")
            .prop("buffer-time", "50000"),
        AudioBackend::Pipewire => source,
    };
    let src = g.push(source);
    let meter_input = match backend {
        AudioBackend::Alsa => src,
        AudioBackend::Pipewire => {
            let convert = g.push(ElementSpec::new("audioconvert"));
            g.link(src, convert);
            let resample = g.push(ElementSpec::new("audioresample"));
            g.link(convert, resample);
            let caps = g.push(ElementSpec::new("capsfilter").prop("caps", DEFAULT_AUDIO_CAPS));
            g.link(resample, caps);
            caps
        }
    };
    let level = g.push(
        ElementSpec::new("level")
            .with_name(names::LEVEL)
            .prop("post-messages", "true")
            .prop("interval", LEVEL_INTERVAL_NS),
    );
    g.link(meter_input, level);
    let sink = g.push(
        ElementSpec::new("fakesink")
            .with_name(names::SINK)
            .prop("sync", "false")
            .prop("async", "false"),
    );
    g.link(level, sink);
    g
}

/// Stream properties that keep a PipeWire stream on its `target.object`. In WirePlumber
/// 0.5.8 (the image's) and 0.5.19, `linking/find-defined-target.lua` otherwise lets a
/// missing target fall through to the default source, and lets metadata replace the
/// target; with these, a missing target is an error and the stream is destroyed.
/// `node.dont-reconnect` is not ours to set or omit: `pipewiresrc` 1.4.2 (the image's)
/// always connects with `PW_STREAM_FLAG_DONT_RECONNECT`, which `pw_stream` turns into
/// that property. With it, 0.5.8 `linking/prepare-link.lua` never links a handled stream
/// again and reports nothing, so if the target is back before the policy looks, the
/// stream stays silent until the meter re-realizes it.
const PINNED_STREAM_PROPERTIES: &str =
    ",node.dont-fallback=(string)true,node.dont-move=(string)true";

/// Build the sidecar of a pinned idle target: the same graph, on a stream that errors
/// rather than move to another device.
#[must_use]
pub fn build_pinned_meter_sidecar_spec(backend: AudioBackend, device: &str) -> GraphSpec {
    let mut graph = build_meter_sidecar_spec_with_backend(backend, device);
    for (key, value) in &mut graph.elements[0].props {
        if key == "stream-properties" {
            value.push_str(PINNED_STREAM_PROPERTIES);
        }
    }
    graph
}

#[cfg(feature = "gst")]
pub use live::{end_open_sources, MeterSidecarPipeline};

#[cfg(feature = "gst")]
mod live {
    use std::time::{Duration, Instant};

    use gstreamer as gst;
    use gstreamer::prelude::*;

    #[cfg(test)]
    use super::build_meter_sidecar_spec;
    use super::{build_meter_sidecar_spec_with_backend, build_pinned_meter_sidecar_spec};
    use crate::config::AudioBackend;
    use crate::graph::spec::GraphSpec;
    use crate::graph::{GraphError, RealizedGraph};
    use crate::preview::audio_lease::{REACQUIRE_TIMEOUT, RELEASE_TIMEOUT};
    use crate::preview::audio_meter::MeterSidecar;
    use crate::preview::levels::AudioLevel;

    /// What ONE pass over the pipeline bus yielded.
    ///
    /// The sidecar has TWO interested readers on a single bus — the device-error
    /// check and the level poll — and a `GstBus` pop is destructive not just for
    /// the message it returns but for every message it walks past:
    /// `gst_bus_timed_pop_filtered` unrefs each non-matching message while it
    /// searches for the mask. Two type-filtered drains therefore cannibalise each
    /// other. Polling errors first (as [`AudioMeterHost::tick`] does) looped until
    /// the bus was empty and threw away EVERY queued `level` message, so the meter
    /// starved on a card that was clocking audio perfectly well.
    ///
    /// One unfiltered drain, classified here, is the only safe discipline. Anything
    /// added to this pipeline that also wants bus messages must be routed through
    /// this struct — never through a second filtered pop.
    ///
    /// [`AudioMeterHost::tick`]: crate::preview::AudioMeterHost::tick
    #[derive(Default)]
    struct BusDrain {
        /// An ERROR was posted: the in-band "this device is gone" signal.
        errored: bool,
        /// The most recent reading. Only the latest matters — the meter publishes at
        /// ≤10 Hz and a backlog of older levels is stale by definition.
        level: Option<AudioLevel>,
    }

    /// Where the sidecar's ONE ALSA handle is, as an explicit state rather than a
    /// boolean plus an assumption.
    ///
    /// [`SidecarState::ReleaseInFlight`] is the variant that earns the type. A
    /// bounded NULL transition runs on a scratch thread, and when it overran its
    /// deadline the join handle was simply dropped — so the pipeline was left with
    /// a state change still in progress and nothing recording it. Every later
    /// `open`, `close`, or `Drop` then started ANOTHER transition against the same
    /// pipeline, which is exactly the single-effect-owner guarantee this file
    /// exists to keep. Retaining the receiver means the next caller RESUMES the
    /// outstanding release instead of racing it.
    enum SidecarState {
        /// The pipeline is at NULL and holds no device.
        Closed,
        /// The pipeline confirmed PLAYING and holds the device.
        Open,
        /// A release overran [`RELEASE_TIMEOUT`], or a start overran
        /// [`REACQUIRE_TIMEOUT`] and its starter will release it once the start
        /// ends; that worker is still running, and the retained receiver is the
        /// only way to learn the outcome.
        ReleaseInFlight(std::sync::mpsc::Receiver<Released>),
        /// A release ended without reaching NULL: it failed, or its worker was lost.
        /// Nothing is in flight, and nothing says the device was let go either.
        Unconfirmed,
    }

    /// A realized `alsasrc → level → fakesink` sidecar. Implements [`MeterSidecar`]:
    /// `open` brings it to PLAYING (acquiring the ALSA handle) with a bounded wait
    /// that distinguishes a real open from an `EBUSY`; `close` returns it to NULL
    /// with a bounded join (fail-closed — an un-released device is reported as
    /// still held, never optimistically "released"); `poll_level` and
    /// `take_device_error` both read from the single shared [`BusDrain`].
    pub struct MeterSidecarPipeline {
        realized: RealizedGraph,
        device: String,
        release: ReleaseWorker,
        state: SidecarState,
        /// When the last confirmed release reached NULL, as its worker saw it.
        released_at: Option<Instant>,
        drain: BusDrain,
    }

    /// What a release worker reports: when the pipeline reached NULL, or `None`
    /// when it did not. The worker takes the time itself, so a caller that could
    /// only look later still learns how long the release really took.
    type Released = Option<Instant>;

    /// Starts driving a pipeline to NULL and returns where the outcome will arrive.
    type ReleaseWorker = fn(&gst::Pipeline) -> std::sync::mpsc::Receiver<Released>;

    /// How a bounded start ended.
    enum Start {
        /// PLAYING with no error: the device is held.
        Held,
        /// The start failed within the bound, and the pipeline is the caller's to
        /// release.
        Failed,
        /// The start request overran the bound and is still running; its starter
        /// owns the release.
        Overran,
        /// No starter thread could be made, so nothing was requested and the
        /// pipeline is still where it was.
        NotStarted,
    }

    /// How the PLAYING request itself ended, before any state confirmation.
    enum Begun {
        /// The request returned within the budget, with whether it succeeded.
        Returned(bool),
        /// The request is still running past the budget; its starter releases it.
        Overran,
        /// No starter thread could be made, so nothing was requested.
        NotStarted,
    }

    #[cfg(test)]
    thread_local! {
        /// Lets a test make the starter thread fail to spawn on this thread.
        static REFUSE_STARTER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    fn spawn_starter(work: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
        #[cfg(test)]
        if REFUSE_STARTER.with(std::cell::Cell::get) {
            return Err(std::io::Error::other("starter refused by a test"));
        }
        std::thread::Builder::new()
            .name("meter-start".into())
            .spawn(work)
            .map(drop)
    }

    impl MeterSidecarPipeline {
        /// Realize the sidecar for `device` (`hw:CARD=…`) WITHOUT starting it.
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization (missing `alsasrc`/`level`).
        pub fn realize(device: &str) -> Result<Self, GraphError> {
            Self::realize_with_backend(AudioBackend::Alsa, device)
        }

        /// Realize the sidecar through `backend` WITHOUT starting it.
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization.
        pub fn realize_with_backend(
            backend: AudioBackend,
            device: &str,
        ) -> Result<Self, GraphError> {
            Self::realize_spec(
                backend,
                &build_meter_sidecar_spec_with_backend(backend, device),
                device,
            )
        }

        /// Realize the sidecar of a pinned target WITHOUT starting it: its stream never
        /// leaves `device`.
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization.
        pub fn realize_pinned(backend: AudioBackend, device: &str) -> Result<Self, GraphError> {
            Self::realize_spec(
                backend,
                &build_pinned_meter_sidecar_spec(backend, device),
                device,
            )
        }

        /// Realize `spec` with the release worker its capture `backend` needs: a
        /// PipeWire source is sent EOS before NULL (see [`end_open_sources`]), an
        /// ALSA source is not.
        fn realize_spec(
            backend: AudioBackend,
            spec: &GraphSpec,
            device: &str,
        ) -> Result<Self, GraphError> {
            let release: ReleaseWorker = match backend {
                AudioBackend::Pipewire => Self::spawn_release_ending_sources,
                AudioBackend::Alsa => Self::spawn_release,
            };
            Self::realize_with_release_for_test(spec, device, release)
        }

        /// Realize `spec` with a scripted release outcome. Exposed as
        /// `#[doc(hidden)] pub` (rather than `#[cfg(test)]`) so the engine's tests, a
        /// separate crate, can drive a real pipeline whose release never confirms.
        /// Not part of any supported public API.
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization.
        #[doc(hidden)]
        pub fn realize_with_release_for_test(
            spec: &GraphSpec,
            device: &str,
            release: fn(&gst::Pipeline) -> std::sync::mpsc::Receiver<Option<Instant>>,
        ) -> Result<Self, GraphError> {
            Ok(Self {
                realized: RealizedGraph::realize(spec)?,
                release,
                device: device.to_string(),
                state: SidecarState::Closed,
                released_at: None,
                drain: BusDrain::default(),
            })
        }

        /// Realize and open the sidecar in one step (the always-on idle default).
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization, and
        /// [`GraphError::NotPlaying`] when the device could not actually be opened.
        pub fn realize_open(device: &str) -> Result<Self, GraphError> {
            Self::realize_open_with_backend(AudioBackend::Alsa, device)
        }

        /// Realize and open the sidecar through `backend` in one step.
        ///
        /// # Errors
        /// Propagates [`GraphError`] from realization, and
        /// [`GraphError::NotPlaying`] when the target could not be opened.
        pub fn realize_open_with_backend(
            backend: AudioBackend,
            device: &str,
        ) -> Result<Self, GraphError> {
            Self::realize_with_backend(backend, device)?.confirm_initial_open()
        }

        /// Open the freshly-realized sidecar and REFUSE it if the device did not
        /// actually come up.
        ///
        /// This is the factory boundary, and the refusal is the point: the caller
        /// wraps whatever it gets back in a host that declares `IdleMeter` /
        /// `MeterOwner::Sidecar` on the strength of having one at all. Handing it a
        /// sidecar whose ALSA open failed makes a failed open indistinguishable
        /// from a confirmed owner — the meter reports a device it never acquired,
        /// and the lease's positive-ack discipline is bypassed before it starts.
        ///
        /// # Errors
        /// [`GraphError::NotPlaying`] naming the device.
        fn confirm_initial_open(mut self) -> Result<Self, GraphError> {
            if self.play_settled() {
                self.state = SidecarState::Open;
                return Ok(self);
            }
            Err(GraphError::NotPlaying(format!(
                "meter sidecar on '{}'",
                self.device
            )))
        }

        /// [`Self::play_bounded`], with a failed start already on its way to NULL:
        /// released in the bound when it failed in time, or left in flight with
        /// its starter when it overran.
        fn play_settled(&mut self) -> bool {
            match self.play_bounded() {
                Start::Held => true,
                Start::Failed => {
                    self.release_failed_play();
                    false
                }
                Start::Overran | Start::NotStarted => false,
            }
        }

        /// Bring the pipeline to PLAYING within [`REACQUIRE_TIMEOUT`]: `Held` only
        /// if it confirmed PLAYING with no `Busy`/error posted. A slow async preroll
        /// with no error also counts as held.
        fn play_bounded(&mut self) -> Start {
            match self.start_within(REACQUIRE_TIMEOUT) {
                Begun::NotStarted => return Start::NotStarted,
                Begun::Overran => return Start::Overran,
                Begun::Returned(false) => return Start::Failed,
                Begun::Returned(true) => {}
            }
            let clock = gst::ClockTime::from_nseconds(
                u64::try_from(REACQUIRE_TIMEOUT.as_nanos()).unwrap_or(u64::MAX),
            );
            let (res, current, _) = self.realized.pipeline().state(clock);
            if (res.is_ok() && current == gst::State::Playing) || !self.take_error() {
                Start::Held
            } else {
                Start::Failed
            }
        }

        /// Request PLAYING on a scratch thread and wait at most `budget` for the
        /// request to return, with whether it succeeded.
        ///
        /// When no thread can be made, nothing is requested and the pipeline stays
        /// at NULL, so the caller has nothing to release (and a release worker
        /// would need a thread of its own).
        ///
        /// The request itself is not bounded by GStreamer: `pipewiresrc` waits up to
        /// 30 s inside its READY to PAUSED change for a stream that does not
        /// connect, and the engine opens the meter from its supervision thread
        /// while it holds the meter, so every control request that needs the meter
        /// would wait that long too. On an overrun this returns `None` with the
        /// sidecar fenced as [`SidecarState::ReleaseInFlight`]: the starter keeps
        /// the pipeline's transitions, and once its request has ended it releases
        /// the pipeline through the sidecar's release and reports that outcome.
        /// Nothing starts a second transition meanwhile.
        fn start_within(&mut self, budget: Duration) -> Begun {
            let pipeline = self.realized.pipeline().clone();
            let release = self.release;
            let (started_tx, started) = std::sync::mpsc::channel();
            let (kept, kept_rx) = std::sync::mpsc::channel::<()>();
            let (released_tx, released) = std::sync::mpsc::channel();
            let starter = spawn_starter(move || {
                let _ = started_tx.send(pipeline.set_state(gst::State::Playing).is_ok());
                // The caller gave up on this start: no one else may touch the
                // pipeline until it is back at NULL.
                if kept_rx.recv().is_err() {
                    let released = release(&pipeline).recv().unwrap_or(None);
                    let _ = released_tx.send(released);
                }
            });
            if starter.is_err() {
                return Begun::NotStarted;
            }
            if let Ok(started) = started.recv_timeout(budget) {
                let _ = kept.send(());
                return Begun::Returned(started);
            }
            drop(kept);
            self.state = SidecarState::ReleaseInFlight(released);
            Begun::Overran
        }

        /// GstBin undoes a failed transition only to the state that step began in,
        /// so a failed PLAYING attempt can leave every element at READY, still
        /// holding what its open acquired. Drive it to NULL like any release; one
        /// that overruns the bound stays in flight for the caller to retain.
        fn release_failed_play(&mut self) {
            self.state = SidecarState::Open;
            let _ = self.release_bounded();
        }

        /// Pop EVERY queued bus message exactly once and file it under
        /// [`BusDrain`]. Deliberately UNFILTERED — see [`BusDrain`].
        fn drain_bus(&mut self) {
            let Some(bus) = self.realized.pipeline().bus() else {
                return;
            };
            while let Some(msg) = bus.pop() {
                match msg.view() {
                    gst::MessageView::Error(_) => self.drain.errored = true,
                    gst::MessageView::Element(_) => {
                        if let Some(level) = msg.structure().and_then(AudioLevel::from_structure) {
                            self.drain.level = Some(level);
                        }
                    }
                    _ => {}
                }
            }
        }

        /// Drain the bus and take the error flag, LEAVING any reading the same pass
        /// collected for [`MeterSidecar::poll_level`].
        fn take_error(&mut self) -> bool {
            self.drain_bus();
            std::mem::take(&mut self.drain.errored)
        }

        /// Discard everything queued, including a reading from the handle we are
        /// about to replace: a reopen must inherit neither the dead device's error
        /// nor its last level.
        fn flush_bus(&mut self) {
            self.drain_bus();
            self.drain = BusDrain::default();
        }

        /// Drive the pipeline to NULL under [`RELEASE_TIMEOUT`], reporting whether
        /// it positively reached it, and NEVER starting a second transition while
        /// one is still outstanding.
        ///
        /// The state change runs on a scratch thread because it is not bounded by
        /// GStreamer: an `alsasrc` whose device was unplugged can sit in its read
        /// retry loop, and the engine drives the meter from the same single
        /// supervision thread as the video capture rebind — so a blocking release
        /// here would stall every other tick-driven recovery.
        fn release_bounded(&mut self) -> bool {
            self.release_within(RELEASE_TIMEOUT)
        }

        /// Resume (or start) the release with a caller-chosen wait budget. Shared by
        /// [`Self::release_bounded`] (the normal bounded wait used by `open`/`close`/
        /// `Drop`) and [`MeterSidecar::poll_release`] (a ZERO-duration wait used by a
        /// caller that must never block on a NULL transition inline — see there for
        /// why that caller cannot simply call `close()`).
        fn release_within(&mut self, budget: std::time::Duration) -> bool {
            if self.verify_unconfirmed() {
                return true;
            }
            let rx = match std::mem::replace(&mut self.state, SidecarState::Unconfirmed) {
                // At NULL already: there is nothing to transition, and spawning a
                // redundant one is the overlap this method exists to avoid.
                SidecarState::Closed => {
                    self.state = SidecarState::Closed;
                    return true;
                }
                SidecarState::ReleaseInFlight(rx) => rx,
                // An unconfirmed release left no worker behind, so a new attempt
                // overlaps nothing.
                SidecarState::Open | SidecarState::Unconfirmed => {
                    (self.release)(self.realized.pipeline())
                }
            };
            let (released, state) = resolve_release(rx, budget);
            self.state = state;
            if released.is_some() {
                self.released_at = released;
            }
            released.is_some() || self.verify_unconfirmed()
        }

        /// Whether a release that ended unconfirmed is now verified at NULL, the only
        /// thing that lifts its fence. Never consulted while a worker is running.
        fn verify_unconfirmed(&mut self) -> bool {
            let verified = matches!(self.state, SidecarState::Unconfirmed)
                && at_null(self.realized.pipeline());
            if verified {
                self.state = SidecarState::Closed;
                self.released_at = Some(Instant::now());
            }
            verified
        }

        fn spawn_release(pipeline: &gst::Pipeline) -> std::sync::mpsc::Receiver<Released> {
            Self::release_on_worker(pipeline, false)
        }

        fn spawn_release_ending_sources(
            pipeline: &gst::Pipeline,
        ) -> std::sync::mpsc::Receiver<Released> {
            Self::release_on_worker(pipeline, true)
        }

        /// Drive `pipeline` to NULL on a named scratch thread, first ending its open
        /// sources when `end_sources` is set. A thread that cannot be started drops
        /// the sender, which [`resolve_release`] reads as an unconfirmed release.
        fn release_on_worker(
            pipeline: &gst::Pipeline,
            end_sources: bool,
        ) -> std::sync::mpsc::Receiver<Released> {
            let pipeline = pipeline.clone();
            let (tx, rx) = std::sync::mpsc::channel();
            let _ = std::thread::Builder::new()
                .name("meter-release".into())
                .spawn(move || {
                    if end_sources {
                        end_open_sources(&pipeline);
                    }
                    let reached =
                        pipeline.set_state(gst::State::Null).is_ok() && at_null(&pipeline);
                    let _ = tx.send(reached.then(Instant::now));
                });
            rx
        }

        /// The device string this sidecar opens (`hw:CARD=…`).
        #[must_use]
        pub fn device(&self) -> &str {
            &self.device
        }

        /// The realized pipeline, for sidecar lifecycle diagnostics.
        #[must_use]
        pub fn pipeline(&self) -> &gst::Pipeline {
            self.realized.pipeline()
        }
    }

    /// Resolve ONE outstanding bounded release against its receiver, returning the
    /// outcome and the state to adopt.
    ///
    /// Split out of [`MeterSidecarPipeline::release_bounded`] so the overlap rule
    /// is testable without a pipeline that really hangs: a timeout must RETAIN the
    /// receiver (so the next call resumes this transition rather than starting a
    /// second one). Only a release that reached NULL is `Closed`: one that did not, or
    /// whose worker vanished, is `Unconfirmed`, which waits on nothing and acknowledges
    /// nothing.
    fn resolve_release(
        rx: std::sync::mpsc::Receiver<Released>,
        budget: std::time::Duration,
    ) -> (Released, SidecarState) {
        match rx.recv_timeout(budget) {
            Ok(Some(at)) => (Some(at), SidecarState::Closed),
            Ok(None) => (None, SidecarState::Unconfirmed),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                (None, SidecarState::ReleaseInFlight(rx))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                (None, SidecarState::Unconfirmed)
            }
        }
    }

    /// Send EOS to every source of `pipeline` that is at PAUSED or PLAYING, so a
    /// `pipewiresrc` cannot strand its streaming thread when the pipeline goes to NULL
    /// soon after PLAYING. The meter's release worker and the engine's audio probes
    /// both call it, for the PipeWire backend only.
    ///
    /// `pipewiresrc` (1.4.2 on the device image, unchanged through 1.6 and PipeWire
    /// master) waits for a buffer in `create` with an untimed `pw_thread_loop_wait` and
    /// leaves that wait only on `flushing` or `eos`. `GstBaseSrc` defers the
    /// `unlock_stop` of PAUSED -> PLAYING to the streaming thread's next `create`. When
    /// the NULL transition's two `unlock`s run before that deferred call, it clears the
    /// flushing flag again, `create` waits on a stream that was already made inactive,
    /// and `set_state(Null)` blocks for good in `gst_pad_stop_task`: two threads lost,
    /// the source's streaming thread and the one tearing it down. `pipewiresrc` handles
    /// EOS itself, without chaining up to `GstBaseSrc`: it sets the flag under the loop
    /// lock, checks it before every buffer wait and clears it only in `stop`, after the
    /// streaming task has ended, so no unlock order can undo it. (The earlier format
    /// negotiation wait in `create` does not look at `eos`, but it is timed.)
    ///
    /// The stream is opened at NULL -> READY; only a source at PAUSED or above has a
    /// streaming thread that can be parked in that wait, so those are the ones marked.
    /// ALSA sources must not be sent EOS: `GstBaseSrc`'s own EOS handling waits for
    /// `create` to return, which an `alsasrc` stuck in its read retry loop never does.
    ///
    /// `pipewiresrc`'s EOS handler takes the event and never releases it, so each call
    /// leaks one EOS event (about a hundred bytes). It is not released here: a plugin
    /// that does release it would then free it twice.
    pub fn end_open_sources(pipeline: &gst::Pipeline) {
        for source in pipeline.iterate_sources().into_iter().flatten() {
            if matches!(
                source.current_state(),
                gst::State::Paused | gst::State::Playing
            ) {
                let _ = source.send_event(gst::event::Eos::new());
            }
        }
    }

    /// Whether the pipeline AND every element in it is at NULL. The bin's own state does
    /// not prove that its capture source let the device go.
    fn at_null(pipeline: &gst::Pipeline) -> bool {
        pipeline.current_state() == gst::State::Null
            && pipeline
                .iterate_recurse()
                .into_iter()
                .all(|element| element.is_ok_and(|e| e.current_state() == gst::State::Null))
    }

    impl MeterSidecar for MeterSidecarPipeline {
        fn open(&mut self) -> bool {
            // Re-acquiring the device means a full NULL -> PLAYING cycle, never a
            // bare re-assert of PLAYING: `set_state(Playing)` on a pipeline already
            // in PLAYING succeeds without touching the device, so an `alsasrc` still
            // holding a handle to a removed (and since recreated) node would report a
            // healthy reopen while reading the dead handle forever. Cycling through
            // NULL forces `alsasrc` to close and reopen the ALSA device.
            //
            // Fail closed: a handle we could not release must not be reported as a
            // fresh open, or the lease re-enters `IdleMeter` on a dead device — and
            // an outstanding release still owns this pipeline's transitions.
            if !self.release_bounded() {
                return false;
            }
            // Discard the dead device's errors before replaying. GStreamer does not
            // flush the bus on a state change, so an ERROR posted when the node
            // disappeared would otherwise still be queued and `take_device_error`
            // would tear the fresh handle straight back down.
            self.flush_bus();
            let held = self.play_settled();
            if held {
                self.state = SidecarState::Open;
            }
            held
        }

        fn close(&mut self) -> bool {
            self.release_bounded()
        }

        fn poll_release(&mut self) -> bool {
            self.release_within(Duration::ZERO)
        }

        fn released_at(&self) -> Option<Instant> {
            self.released_at
                .filter(|_| matches!(self.state, SidecarState::Closed))
        }

        fn poll_level(&mut self) -> Option<AudioLevel> {
            if !self.is_open() {
                return None;
            }
            self.drain_bus();
            self.drain.level.take()
        }

        fn is_open(&self) -> bool {
            matches!(self.state, SidecarState::Open)
        }

        fn may_hold_device(&self) -> bool {
            !matches!(self.state, SidecarState::Closed)
        }

        fn take_device_error(&mut self) -> bool {
            self.take_error()
        }
    }

    impl Drop for MeterSidecarPipeline {
        /// Release within the bound; a pipeline whose release is not confirmed is
        /// held rather than disposed (see [`unreleased`]). That includes one at NULL
        /// whose release is still in flight: the worker or starter thread can
        /// still move it above NULL and then drop the last reference there.
        fn drop(&mut self) {
            if self.release_bounded() {
                return;
            }
            unreleased::hold(self.realized.pipeline().clone());
        }
    }

    /// Pipelines that dropped sidecars could not bring to NULL.
    ///
    /// Disposing a pipeline that is still above NULL is a GStreamer-CRITICAL, and
    /// its streaming threads keep running against elements that are being
    /// finalized, which can crash the process. A release that did not confirm
    /// (its worker reported failure or vanished, or it overran the bound) leaves
    /// the pipeline in that state, so a dropped sidecar parks its reference here
    /// instead. Its bus is flushed first: nothing reads it any more, and a PLAYING
    /// meter would otherwise queue ten `level` messages a second on it for as long
    /// as it is held. Each new hold lets go of entries that have reached NULL and
    /// that no release worker or starter thread still references. The list only
    /// grows while releases keep failing, one pipeline per failure; the engine's
    /// meter quarantine already refuses to reopen a target while its release is
    /// outstanding, so a wedged device adds at most one entry per retirement it
    /// gives up on.
    mod unreleased {
        use std::sync::{Mutex, PoisonError};

        use gstreamer as gst;
        use gstreamer::prelude::*;

        static HELD: Mutex<Vec<gst::Pipeline>> = Mutex::new(Vec::new());

        pub(super) fn hold(pipeline: gst::Pipeline) {
            if let Some(bus) = pipeline.bus() {
                bus.set_flushing(true);
            }
            let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
            // Sole ownership first: once no worker or starter holds a reference,
            // nothing can move the pipeline any more, so NULL read then stays true.
            // Read the other way round, a starter could reach PLAYING and drop its
            // reference between the two checks.
            held.retain(|kept| !(kept.ref_count() == 1 && super::at_null(kept)));
            held.push(pipeline);
            crate::jlog!(
                Warning,
                "meter-sidecar-unreleased: a dropped meter pipeline is above NULL; held {}",
                held.len()
            );
        }

        #[cfg(test)]
        pub(super) fn holds(pipeline: &gst::Pipeline) -> bool {
            HELD.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(pipeline)
        }
    }

    #[cfg(test)]
    mod pipewire_teardown_tests;

    #[cfg(test)]
    mod tests {
        use std::time::{Duration, Instant};

        use super::*;
        use crate::graph::spec::ElementSpec;
        use crate::preview::audio_lease::StartFailure;
        use crate::preview::audio_meter::AudioMeterHost;

        /// Enough `audiotestsrc` buffers (1024 samples @ 44.1 kHz ⇒ ~23 ms each) to
        /// cross the `level` element's 100 ms post interval many times over.
        const TONE_BUFFERS: u32 = 200;

        const DRAIN_BUDGET: Duration = Duration::from_secs(5);

        /// The production sidecar over a FINITE, non-live tone instead of a capture
        /// device. Only element 0 changes: the real `level` properties, the real
        /// links, the real `fakesink`, and every line of the bus-draining code under
        /// test are untouched.
        ///
        /// A finite source is what makes the assertion below exact rather than timed
        /// — once it has run dry, nothing can post to the bus, so what a poll finds
        /// is decided entirely by the drain discipline.
        fn finite_tone_sidecar() -> Option<MeterSidecarPipeline> {
            sidecar_with(
                ElementSpec::new("audiotestsrc")
                    .with_name(super::super::names::SRC)
                    .prop("is-live", "false")
                    .prop("num-buffers", TONE_BUFFERS.to_string()),
                "audiotestsrc",
            )
            .and_then(|me| me.confirm_initial_open().ok())
        }

        /// The production sidecar with element 0 swapped for `src`, realized but
        /// NOT started — so a test owns the open step and can assert on its
        /// outcome. Every other element, link and line of the code under test is
        /// the shipped one.
        fn sidecar_with(src: ElementSpec, device: &str) -> Option<MeterSidecarPipeline> {
            gst::init().ok()?;
            for factory in [src.factory.as_str(), "level", "fakesink"] {
                if gst::ElementFactory::find(factory).is_none() {
                    eprintln!("skipping: '{factory}' is not installed");
                    return None;
                }
            }
            let mut spec = build_meter_sidecar_spec("unused");
            spec.elements[0] = src;
            MeterSidecarPipeline::realize_spec(AudioBackend::Alsa, &spec, device).ok()
        }

        /// The properties must reach `pipewiresrc` as the string fields it copies onto
        /// its stream, so parse them the way the element does and read them back from
        /// a real one where it is installed. NULL only: nothing connects to a daemon.
        #[test]
        fn pinned_stream_properties_reach_the_source_as_string_fields() {
            use std::str::FromStr;

            if gst::init().is_err() {
                return;
            }
            let spec = build_pinned_meter_sidecar_spec(AudioBackend::Pipewire, "no-such-node");
            let check = |fields: &gst::StructureRef| {
                for key in ["node.dont-fallback", "node.dont-move"] {
                    assert_eq!(fields.get::<&str>(key).ok(), Some("true"), "{key}");
                }
                assert_eq!(
                    fields.get::<&str>("node.group").ok(),
                    Some("pipewire.dummy")
                );
            };
            let value = spec.elements[0].prop_value("stream-properties");
            check(&gst::Structure::from_str(value.expect("set")).expect("a structure"));
            if gst::ElementFactory::find("pipewiresrc").is_none() {
                eprintln!("skipping the element read-back: 'pipewiresrc' is not installed");
                return;
            }
            let sidecar =
                MeterSidecarPipeline::realize_pinned(AudioBackend::Pipewire, "no-such-node")
                    .expect("realizes without connecting");
            let source = sidecar
                .pipeline()
                .by_name(super::super::names::SRC)
                .expect("the capture source");
            check(&source.property::<gst::Structure>("stream-properties"));
        }

        /// GstBin undoes a failed transition only back to the state that step began
        /// in. A source whose READY -> PAUSED start fails (`filesrc` on a missing file
        /// here; `pipewiresrc` connecting its stream on a device) therefore leaves
        /// every element at READY, holding what its open acquired. A failed open must
        /// take the pipeline to NULL itself: an element disposed above NULL skips
        /// its own cleanup, which is how a failed open leaks.
        #[test]
        fn a_failed_open_leaves_every_element_at_null() {
            const MISSING: &str = "/nonexistent/cerastream-meter-capture";
            let Some(mut sidecar) = sidecar_with(
                ElementSpec::new("filesrc")
                    .with_name(super::super::names::SRC)
                    .prop("location", MISSING),
                MISSING,
            ) else {
                return;
            };

            assert!(!sidecar.open(), "a card that does not exist never opens");

            assert!(!sidecar.is_open());
            let mut raised = Vec::new();
            let mut elements = sidecar.pipeline().iterate_elements();
            while let Ok(Some(element)) = elements.next() {
                if element.current_state() != gst::State::Null {
                    raised.push(element.name().to_string());
                }
            }
            assert!(raised.is_empty(), "elements left above NULL: {raised:?}");
        }

        /// The regression this file exists for. `AudioMeterHost::tick` asks for the
        /// device error BEFORE the level, and a type-filtered `GstBus` pop unrefs
        /// every message it walks past — so the error poll used to destroy the whole
        /// `level` backlog and the meter starved on a healthy card forever.
        ///
        /// The pass condition is a pair, and the second half is what makes it exact:
        /// `first` proves the error poll left a reading behind, and `second` being
        /// empty proves NOTHING was producing at the time — so `first` cannot have
        /// been a lucky race against a live source.
        #[test]
        fn polling_for_a_device_error_does_not_consume_the_queued_levels() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };

            let deadline = Instant::now() + DRAIN_BUDGET;
            loop {
                let errored = sidecar.take_device_error();
                let first = sidecar.poll_level();
                sidecar.take_device_error();
                let second = sidecar.poll_level();

                match (&first, &second) {
                    (Some(level), None) => {
                        assert!(
                            !level.rms_db.is_empty() && level.is_valid(),
                            "a reading must carry real per-channel dBFS, got {level:?}"
                        );
                        return;
                    }
                    // Still rendering: a fresh reading arrived between the polls, so
                    // this round proves nothing either way. Try again once it is dry.
                    (Some(_), Some(_)) => {}
                    (None, _) => assert!(
                        Instant::now() < deadline,
                        "the error poll consumed every queued level: a drained source \
                         left {TONE_BUFFERS} buffers' worth of `level` messages on the \
                         bus and the sidecar reported none (device error: {errored})"
                    ),
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        /// A reopen must not serve the replaced handle's last reading: after
        /// `flush_bus` the meter has to earn a fresh sample, or a dead card would
        /// look alive on the strength of a stale level.
        #[test]
        fn a_reopen_discards_the_previous_handles_queued_level() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };
            std::thread::sleep(Duration::from_millis(300));

            assert!(sidecar.open(), "the tone source reopens");
            assert!(
                sidecar.drain.level.is_none(),
                "a reopen must start with no carried-over reading"
            );
        }

        /// A source that cannot reach PLAYING (its file does not exist), standing in
        /// for the ALSA card that is absent or `EBUSY`.
        fn unopenable_sidecar() -> Option<MeterSidecarPipeline> {
            sidecar_with(
                ElementSpec::new("filesrc")
                    .with_name(super::super::names::SRC)
                    .prop("location", "/nonexistent/cerastream-meter-sidecar-probe"),
                "unopenable",
            )
        }

        /// The factory boundary. `realize_open` used to store the open result and
        /// return `Ok` regardless, so the engine's factory — which only checks that
        /// it got a sidecar — wrapped a FAILED open in a host that immediately
        /// declares `IdleMeter`/`MeterOwner::Sidecar`. A device that was never
        /// acquired became a confirmed owner.
        #[test]
        fn a_sidecar_that_cannot_open_is_refused_rather_than_handed_back_closed() {
            let Some(sidecar) = unopenable_sidecar() else {
                return;
            };
            match sidecar.confirm_initial_open() {
                Err(GraphError::NotPlaying(detail)) => {
                    assert!(
                        detail.contains("unopenable"),
                        "the refusal names the device, got {detail:?}"
                    );
                }
                Err(other) => panic!("expected a NotPlaying refusal, got {other:?}"),
                Ok(_) => panic!("a sidecar whose device never opened must not be handed back"),
            }
        }

        /// A release that overran its bound used to drop its join handle, leaving
        /// the pipeline mid-transition with nothing recording it — so the next
        /// `open`/`close`/`Drop` started a SECOND NULL transition against it. The
        /// receiver must be retained instead, and the outstanding release resumed.
        #[test]
        fn a_timed_out_release_retains_its_handle_and_is_resumed_not_restarted() {
            let (tx, rx) = std::sync::mpsc::channel::<Released>();

            let (reached, state) = resolve_release(rx, Duration::from_millis(20));
            assert!(
                reached.is_none(),
                "an unfinished release is never reported released"
            );
            let SidecarState::ReleaseInFlight(retained) = state else {
                panic!("a timed-out release must retain its receiver");
            };

            // The original worker finally finishes: the RETAINED handle is what
            // learns it, which is the whole point of keeping it.
            tx.send(Some(Instant::now()))
                .expect("the worker reports its outcome");
            let (reached, state) = resolve_release(retained, Duration::from_millis(500));
            assert!(
                reached.is_some(),
                "the resumed release reports the real outcome"
            );
            assert!(matches!(state, SidecarState::Closed));
        }

        /// A vanished worker is neither in flight nor confirmed released.
        #[test]
        fn a_release_worker_that_disappears_is_unconfirmed_rather_than_in_flight() {
            let (tx, rx) = std::sync::mpsc::channel::<Released>();
            drop(tx);
            let (reached, state) = resolve_release(rx, Duration::from_secs(5));
            assert!(reached.is_none());
            assert!(matches!(state, SidecarState::Unconfirmed));
        }

        /// The two ways a release can end without a positive acknowledgement.
        fn reports_failure(_: &gst::Pipeline) -> std::sync::mpsc::Receiver<Released> {
            let (tx, rx) = std::sync::mpsc::channel();
            tx.send(None).expect("the receiver is alive");
            rx
        }

        fn vanishes(_: &gst::Pipeline) -> std::sync::mpsc::Receiver<Released> {
            std::sync::mpsc::channel().1
        }

        const UNCONFIRMED: [(&str, ReleaseWorker); 2] =
            [("reports false", reports_failure), ("is lost", vanishes)];

        /// A live, playing tone whose release ends as `release` scripts it.
        fn unconfirmed_tone(release: ReleaseWorker) -> Option<MeterSidecarPipeline> {
            let mut sidecar = sidecar_with(
                ElementSpec::new("audiotestsrc").prop("is-live", "true"),
                "audiotestsrc",
            )?;
            assert!(sidecar.open());
            sidecar.release = release;
            Some(sidecar)
        }

        #[test]
        fn an_unconfirmed_release_stays_fenced_until_null_is_verified() {
            for (outcome, release) in UNCONFIRMED {
                let Some(mut sidecar) = unconfirmed_tone(release) else {
                    return;
                };
                for attempt in 0..2 {
                    assert!(!sidecar.close(), "{outcome}: close {attempt}");
                    assert!(!sidecar.poll_release(), "{outcome}: poll {attempt}");
                }
                assert!(!sidecar.open(), "{outcome}: never reopened unreleased");
                assert!(!sidecar.is_open(), "{outcome}");
                assert!(sidecar.may_hold_device(), "{outcome}: may still hold it");

                sidecar
                    .pipeline()
                    .set_state(gst::State::Null)
                    .expect("the pipeline reaches NULL");
                assert!(sidecar.poll_release(), "{outcome}: NULL is verified");
                assert!(!sidecar.may_hold_device(), "{outcome}");
            }
        }

        /// A sidecar dropped after its release went unconfirmed must not dispose a
        /// pipeline that is still PLAYING: GStreamer refuses to tear down a running
        /// bin (GStreamer-CRITICAL), and its streaming thread can then crash the
        /// process. Nothing reads the held pipeline's bus, so `level` messages must
        /// not pile up on it.
        #[test]
        fn sidecar_drop_after_refused_null_never_disposes_playing() {
            for (outcome, release) in UNCONFIRMED {
                let Some(sidecar) = unconfirmed_tone(release) else {
                    return;
                };
                let weak = sidecar.pipeline().downgrade();
                drop(sidecar);
                let held = weak
                    .upgrade()
                    .unwrap_or_else(|| panic!("{outcome}: a PLAYING pipeline was disposed"));
                assert_eq!(held.current_state(), gst::State::Playing, "{outcome}");
                std::thread::sleep(Duration::from_millis(300));
                assert!(
                    !held.bus().expect("a pipeline has a bus").have_pending(),
                    "{outcome}: the held pipeline's bus is flushed"
                );
                held.set_state(gst::State::Null)
                    .expect("the pipeline reaches NULL");
            }
        }

        /// A pipeline held for being above NULL is let go once it has reached NULL.
        #[test]
        fn held_pipeline_is_let_go_once_null() {
            let Some(first) = unconfirmed_tone(reports_failure) else {
                return;
            };
            let first_weak = first.pipeline().downgrade();
            drop(first);
            first_weak
                .upgrade()
                .expect("held while PLAYING")
                .set_state(gst::State::Null)
                .expect("the pipeline reaches NULL");
            let Some(second) = unconfirmed_tone(reports_failure) else {
                return;
            };
            let second_weak = second.pipeline().downgrade();
            drop(second);
            assert!(
                first_weak.upgrade().is_none(),
                "a held pipeline at NULL is let go by the next hold"
            );
            second_weak
                .upgrade()
                .expect("held while PLAYING")
                .set_state(gst::State::Null)
                .expect("the pipeline reaches NULL");
        }

        /// A starter or release worker that still has the pipeline can take it
        /// above NULL and drop the last reference there, so a sidecar dropped with
        /// its release in flight holds the pipeline even at NULL, and no later hold
        /// lets go of it while that thread still references it.
        #[test]
        fn a_release_in_flight_holds_the_pipeline_until_its_thread_lets_go() {
            let Some(mut sidecar) = sidecar_with(
                ElementSpec::new("audiotestsrc").prop("is-live", "true"),
                "audiotestsrc",
            ) else {
                return;
            };
            let worker = sidecar.pipeline().clone();
            let (_report, in_flight) = std::sync::mpsc::channel::<Released>();
            sidecar.state = SidecarState::ReleaseInFlight(in_flight);
            let weak = sidecar.pipeline().downgrade();
            drop(sidecar);
            assert!(
                unreleased::holds(&weak.upgrade().expect("the worker still has it")),
                "held although at NULL"
            );

            let Some(other) = unconfirmed_tone(reports_failure) else {
                return;
            };
            let other_weak = other.pipeline().downgrade();
            drop(other);
            assert!(
                unreleased::holds(&weak.upgrade().expect("the worker still has it")),
                "not let go while the worker references it"
            );

            drop(worker);
            other_weak
                .upgrade()
                .expect("held while PLAYING")
                .set_state(gst::State::Null)
                .expect("the pipeline reaches NULL");
            let Some(third) = unconfirmed_tone(reports_failure) else {
                return;
            };
            let third_weak = third.pipeline().downgrade();
            drop(third);
            assert!(weak.upgrade().is_none(), "let go once only the list has it");
            assert!(other_weak.upgrade().is_none());
            third_weak
                .upgrade()
                .expect("held while PLAYING")
                .set_state(gst::State::Null)
                .expect("the pipeline reaches NULL");
        }

        #[test]
        fn a_host_refuses_every_start_until_its_unconfirmed_release_is_verified() {
            for (outcome, release) in UNCONFIRMED {
                let Some(sidecar) = unconfirmed_tone(release) else {
                    return;
                };
                let pipeline = sidecar.pipeline().clone();
                let mut host = AudioMeterHost::new(sidecar, None);
                let now = Instant::now();
                for attempt in 0..3 {
                    assert_eq!(
                        host.begin_stream_handoff(now).err(),
                        Some(StartFailure::DeviceBusy),
                        "{outcome}: start {attempt}"
                    );
                    host.confirm_stream_started(false, now);
                }

                pipeline
                    .set_state(gst::State::Null)
                    .expect("the pipeline reaches NULL");
                assert!(host.begin_stream_handoff(now).is_ok(), "{outcome}");
            }
        }

        /// With the SHIPPED release worker: a bin reaches NULL without a child whose state
        /// is locked, so the bin's own state never proves that the source let go.
        #[test]
        fn a_release_is_not_confirmed_while_the_capture_source_is_above_null() {
            let Some(mut sidecar) = sidecar_with(
                ElementSpec::new("audiotestsrc")
                    .with_name(super::super::names::SRC)
                    .prop("is-live", "true"),
                "audiotestsrc",
            ) else {
                return;
            };
            assert!(sidecar.open());
            let source = sidecar
                .pipeline()
                .by_name(super::super::names::SRC)
                .expect("the capture source");
            source.set_locked_state(true);

            let acknowledged = sidecar.close();
            let polled = sidecar.poll_release();
            let held = source.current_state();
            let bin = sidecar.pipeline().current_state();
            source.set_locked_state(false);
            source.set_state(gst::State::Null).expect("NULL");

            assert_eq!(bin, gst::State::Null, "the bin itself reached NULL");
            assert_ne!(held, gst::State::Null, "its source did not");
            assert!(
                !acknowledged,
                "the bounded release is not an acknowledgement"
            );
            assert!(!polled, "nor is the next poll");
            assert!(sidecar.close(), "verified once every element is at NULL");
        }

        /// The rule through the public surface: while a release is outstanding the
        /// sidecar reports itself neither open nor reopenable, so no caller can
        /// start a competing transition against the same pipeline.
        #[test]
        fn no_second_transition_starts_while_a_release_is_outstanding() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };
            let (_tx, never_answers) = std::sync::mpsc::channel::<Released>();
            sidecar.state = SidecarState::ReleaseInFlight(never_answers);

            assert!(!sidecar.is_open(), "an in-flight release holds no device");
            assert!(
                sidecar.poll_level().is_none(),
                "and reports no level from a handle it may not own"
            );
            assert!(
                !sidecar.open(),
                "a reopen must refuse while the release is outstanding"
            );
            assert!(
                matches!(sidecar.state, SidecarState::ReleaseInFlight(_)),
                "and the outstanding release is still the one being awaited"
            );

            sidecar.state = SidecarState::Closed;
        }

        /// The property the engine's `AudioMeter` coordinator quarantine (a
        /// different crate) depends on: polling a release that is still
        /// outstanding must never block for anywhere near [`RELEASE_TIMEOUT`] —
        /// a caller polling every tick could not afford that. Proven by
        /// wall-clock budget rather than call count, against a receiver that
        /// will never answer.
        #[test]
        fn poll_release_never_blocks_on_an_outstanding_release() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };
            let (_tx, never_answers) = std::sync::mpsc::channel::<Released>();
            sidecar.state = SidecarState::ReleaseInFlight(never_answers);

            let started = Instant::now();
            let reached = MeterSidecar::poll_release(&mut sidecar);
            let elapsed = started.elapsed();

            assert!(!reached, "an outstanding release is never reported done");
            assert!(
                elapsed < RELEASE_TIMEOUT / 4,
                "poll_release must not wait anywhere near the bounded release \
                 budget — took {elapsed:?}",
            );
            assert!(
                matches!(sidecar.state, SidecarState::ReleaseInFlight(_)),
                "and the outstanding release is retained, not abandoned"
            );
        }

        /// The other half: a release that finishes AFTER a caller already timed
        /// out on it once must still be reachable — `poll_release` resumes the
        /// SAME retained receiver rather than starting a redundant transition,
        /// exactly like `resolve_release` itself (see
        /// `a_timed_out_release_retains_its_handle_and_is_resumed_not_restarted`),
        /// but reached through the public, non-blocking trait method the
        /// coordinator's quarantine actually calls.
        #[test]
        fn poll_release_reaps_a_release_that_finishes_later() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };
            let (tx, rx) = std::sync::mpsc::channel::<Released>();
            sidecar.state = SidecarState::ReleaseInFlight(rx);

            assert!(!MeterSidecar::poll_release(&mut sidecar));
            assert!(matches!(sidecar.state, SidecarState::ReleaseInFlight(_)));

            tx.send(Some(Instant::now()))
                .expect("the worker reports its outcome");
            assert!(
                MeterSidecar::poll_release(&mut sidecar),
                "the now-finished release must be observed on the next poll"
            );
            assert!(matches!(sidecar.state, SidecarState::Closed));
        }

        /// The negative control for the state itself: a healthy sidecar still
        /// closes, reports it, and reopens.
        #[test]
        fn a_healthy_sidecar_still_closes_and_reopens() {
            let Some(mut sidecar) = finite_tone_sidecar() else {
                return;
            };
            assert!(sidecar.is_open());
            assert!(sidecar.close(), "a live pipeline reaches NULL in the bound");
            assert!(!sidecar.is_open());
            assert!(
                sidecar.close(),
                "closing an already-closed sidecar is a no-op"
            );
            assert!(sidecar.open(), "and it reopens");
            assert!(sidecar.is_open());
        }
    }

    #[cfg(test)]
    mod stalled_start_tests;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_spec_is_alsasrc_level_fakesink_on_the_device() {
        let g = build_meter_sidecar_spec("hw:CARD=usbaudio");
        let src = g
            .elements
            .iter()
            .find(|e| e.factory == "alsasrc")
            .expect("sidecar opens an alsasrc");
        assert_eq!(
            src.prop_value("device"),
            Some("hw:CARD=usbaudio"),
            "the sidecar opens the selected ALSA device"
        );
        let level = g
            .elements
            .iter()
            .find(|e| e.factory == "level")
            .expect("sidecar taps a level element");
        assert_eq!(level.prop_value("post-messages"), Some("true"));
        assert_eq!(
            level.prop_value("interval"),
            Some("100000000"),
            "the level posts at 10 Hz, matching the throttle"
        );
        assert!(
            g.elements.iter().any(|e| e.factory == "fakesink"),
            "the sidecar terminates in a fakesink (headless meter)"
        );
    }

    #[test]
    fn sidecar_backends_keep_the_same_meter_and_sink_semantics() {
        use crate::config::AudioBackend;

        let alsa = build_meter_sidecar_spec_with_backend(AudioBackend::Alsa, "hw:CARD=usbaudio");
        let pipewire =
            build_meter_sidecar_spec_with_backend(AudioBackend::Pipewire, "hw:CARD=usbaudio");

        assert_eq!(alsa.elements[0].factory, "alsasrc");
        assert_eq!(
            alsa.elements[0].prop_value("device"),
            Some("hw:CARD=usbaudio")
        );
        assert_eq!(pipewire.elements[0].factory, "pipewiresrc");
        assert_eq!(
            pipewire.elements[0].prop_value("target-object"),
            Some("hw:CARD=usbaudio")
        );
        for graph in [&alsa, &pipewire] {
            let level = graph
                .elements
                .iter()
                .find(|element| element.factory == "level")
                .expect("both backends retain the level meter");
            assert_eq!(level.prop_value("post-messages"), Some("true"));
            assert_eq!(level.prop_value("interval"), Some(LEVEL_INTERVAL_NS));
            assert_eq!(
                graph
                    .elements
                    .last()
                    .map(|element| element.factory.as_str()),
                Some("fakesink")
            );
        }
    }

    #[test]
    fn pipewire_sidecar_negotiates_the_program_audio_caps_before_level_metering() {
        use crate::config::AudioBackend;
        use crate::switching::DEFAULT_AUDIO_CAPS;

        let graph = build_meter_sidecar_spec_with_backend(
            AudioBackend::Pipewire,
            "alsa_input.usb-DJI_Mic.analog-stereo",
        );
        let factories: Vec<&str> = graph
            .elements
            .iter()
            .map(|element| element.factory.as_str())
            .collect();

        assert_eq!(
            factories,
            vec![
                "pipewiresrc",
                "audioconvert",
                "audioresample",
                "capsfilter",
                "level",
                "fakesink",
            ],
            "a bare pipewiresrc stalls in PAUSED on the device image and never posts idle levels"
        );
        assert_eq!(
            graph.elements[3].prop_value("caps"),
            Some(DEFAULT_AUDIO_CAPS)
        );
    }

    /// WirePlumber re-targets a stream whose `target.object` is missing, and one
    /// moved by metadata, unless the stream itself forbids both. A pinned meter that
    /// allowed either would report another card's level under its own input id.
    #[test]
    fn a_pinned_pipewire_meter_forbids_fallback_and_moves() {
        use crate::config::AudioBackend;

        let graph = build_pinned_meter_sidecar_spec(AudioBackend::Pipewire, "alsa_input.usb-mic");

        assert_eq!(
            graph.elements[0].prop_value("target-object"),
            Some("alsa_input.usb-mic")
        );
        assert_eq!(
            graph.elements[0].prop_value("stream-properties"),
            Some(
                "props,node.group=(string)pipewire.dummy,\
                 node.dont-fallback=(string)true,node.dont-move=(string)true"
            )
        );
    }

    #[test]
    fn pinning_leaves_the_program_and_single_preference_streams_unchanged() {
        use crate::config::AudioBackend;

        let program = audio_capture_source(AudioBackend::Pipewire, "alsa_input.usb-mic");
        assert_eq!(
            program.props,
            [
                (
                    "target-object".to_string(),
                    "alsa_input.usb-mic".to_string()
                ),
                (
                    "stream-properties".to_string(),
                    "props,node.group=(string)pipewire.dummy".to_string()
                ),
            ]
        );
        let preference =
            build_meter_sidecar_spec_with_backend(AudioBackend::Pipewire, "alsa_input.usb-mic");
        assert_eq!(preference.elements[0].props, program.props);
        let alsa = build_pinned_meter_sidecar_spec(AudioBackend::Alsa, "hw:CARD=usbaudio");
        assert_eq!(
            alsa.elements[0].props,
            build_meter_sidecar_spec("hw:CARD=usbaudio").elements[0].props,
            "an ALSA capture already names one exclusive device"
        );
    }

    #[test]
    fn sidecar_spec_is_fully_linked_src_to_sink() {
        let g = build_meter_sidecar_spec("hw:CARD=usbaudio");
        for (i, e) in g.elements.iter().enumerate() {
            if e.factory != "fakesink" {
                assert!(
                    g.links.iter().any(|l| l.from == i),
                    "element {i} ({}) has no outgoing link",
                    e.factory
                );
            }
        }
    }
}

//! Whether a PipeWire capture's source node is running, for
//! [`super::SidecarFactory::pipewire_source_node`].
//!
//! A capture in the `pipewire.dummy` group keeps receiving zero-filled buffers
//! after its source node failed to start (see [`super::demotion`]), so the samples
//! alone cannot tell a stopped source from a quiet one. The node's own state can:
//! a source that feeds our link is `running`; one whose start failed is left
//! `suspended` or `error` while the link stays active. A source whose card fails later
//! keeps reading `running`, so the kernel's state of its ALSA capture counts too. A
//! source that joined a running driver can keep reading `idle` while it is scheduled;
//! its ALSA capture running in the kernel tells it apart from a stopped one.
//!
//! The state is read with one `pw-dump` of the target, bounded by a kill timer,
//! an output cap and run off the engine tick on its own thread. Answers are
//! cached per target and stamped with the tick that asked, so an answer is never
//! younger than the state it reports. At most one query is in flight;
//! targets wait their turn in the order they first asked, so with several
//! stopped inputs each is answered within one query per input. A silent capture
//! costs one short-lived process per [`STOPPED_TTL`] or [`RUNNING_TTL`] (plus
//! its turn in the queue), and a capture with signal none.

use std::collections::BTreeMap;
use std::io;
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::super::mic_routes::read_bounded;
use super::demotion::SILENT_RETRY_WINDOW;
use super::SourceNode;

/// The longest one `pw-dump` may run before it is killed.
const QUERY_BOUND: Duration = Duration::from_secs(1);

/// How long after a first "not running" the source is read again, within the same
/// [`QUERY_BOUND`].
const CONFIRM_AFTER: Duration = Duration::from_millis(250);

/// How long a stopped or unknown answer goes before it is asked again: about how
/// long a source that starts waits before its capture is metered again.
const STOPPED_TTL: Duration = Duration::from_secs(1);

/// How long a running answer goes before it is asked again: about how long a
/// silent source that stops can go unnoticed.
const RUNNING_TTL: Duration = SILENT_RETRY_WINDOW;

/// Answers older than this are dropped, so a long-gone target holds no entry; a
/// target that has not asked for this long leaves the queue.
const FORGET_AFTER: Duration = Duration::from_secs(60);

/// A node state (`None`: unknown) and the tick that asked for it.
pub(in crate::engine) type Observation = (Instant, Option<bool>);

/// One node-state query at a time.
pub(in crate::engine) trait Probe {
    /// Start reading `target`'s node state; `false` if no query could start.
    fn ask(&mut self, target: &str, now: Instant) -> bool;
    /// The started query's answer once it has one.
    fn answer(&mut self, now: Instant) -> Option<Observation>;
}

/// The production probe: a bounded `pw-dump` on its own thread.
#[derive(Default)]
pub(in crate::engine) struct PwDump {
    answer: Option<Receiver<Observation>>,
}

impl PwDump {
    /// Run `read` on its own thread. Its answer carries the tick `now`: the thread
    /// starts later, when the tick may already have read levels newer than the node.
    fn start(
        &mut self,
        now: Instant,
        read: impl FnOnce() -> Option<bool> + Send + 'static,
    ) -> bool {
        let (send, answer) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("meter-node-state".into())
            .spawn(move || {
                let _ = send.send((now, read()));
            });
        self.answer = spawned.is_ok().then_some(answer);
        self.answer.is_some()
    }
}

impl Probe for PwDump {
    fn ask(&mut self, target: &str, now: Instant) -> bool {
        let queried = target.to_owned();
        self.start(now, move || {
            settled(QUERY_BOUND, |bound| query(&queried, bound))
        })
    }

    fn answer(&mut self, now: Instant) -> Option<Observation> {
        let observation = match self.answer.as_ref()?.try_recv() {
            Ok(observation) => observation,
            Err(TryRecvError::Empty) => return None,
            Err(TryRecvError::Disconnected) => (now, None),
        };
        self.answer = None;
        Some(observation)
    }
}

impl Probe for Box<dyn Probe + Send> {
    fn ask(&mut self, target: &str, now: Instant) -> bool {
        (**self).ask(target, now)
    }

    fn answer(&mut self, now: Instant) -> Option<Observation> {
        (**self).answer(now)
    }
}

/// Cached node states, the targets waiting for a query and the one in flight.
#[derive(Default)]
pub(in crate::engine) struct NodeStates<P: Probe = PwDump> {
    probe: P,
    answers: BTreeMap<String, Observation>,
    /// Per waiting target: when it joined the queue and when it last asked.
    waiting: BTreeMap<String, (Instant, Instant)>,
    pending: Option<String>,
}

impl<P: Probe> NodeStates<P> {
    pub(in crate::engine) fn with_probe(probe: P) -> Self {
        Self {
            probe,
            answers: BTreeMap::new(),
            waiting: BTreeMap::new(),
            pending: None,
        }
    }

    /// What `target`'s node last read, from answers asked for no earlier than
    /// `since`. Every such answer counts from the moment it is collected,
    /// however long its query took; its age only decides when the next query is
    /// queued. Without one yet, a query is queued and the state is `Unanswered`.
    pub(in crate::engine) fn state(
        &mut self,
        target: &str,
        since: Instant,
        now: Instant,
    ) -> SourceNode {
        self.collect(now);
        let answer = self
            .answers
            .get(target)
            .copied()
            .filter(|(at, _)| *at >= since);
        let current = answer.is_some_and(|(at, running)| {
            let ttl = if running == Some(true) {
                RUNNING_TTL
            } else {
                STOPPED_TTL
            };
            now.saturating_duration_since(at) < ttl
        });
        if !current && self.pending.as_deref() != Some(target) {
            self.waiting
                .entry(target.to_owned())
                .and_modify(|(_, asked)| *asked = now)
                .or_insert((now, now));
            self.dispatch(now);
        }
        match answer {
            None => SourceNode::Unanswered,
            Some((_, Some(true))) => SourceNode::Running,
            Some((_, Some(false))) => SourceNode::Stopped,
            Some((_, None)) => SourceNode::Unknown,
        }
    }

    fn collect(&mut self, now: Instant) {
        if self.pending.is_none() {
            return;
        }
        let Some(observation) = self.probe.answer(now) else {
            return;
        };
        let Some(target) = self.pending.take() else {
            return;
        };
        self.answers
            .retain(|_, (at, _)| now.saturating_duration_since(*at) < FORGET_AFTER);
        self.answers.insert(target, observation);
        self.dispatch(now);
    }

    /// Start the query for the target that has waited longest.
    fn dispatch(&mut self, now: Instant) {
        if self.pending.is_some() {
            return;
        }
        self.waiting
            .retain(|_, (_, asked)| now.saturating_duration_since(*asked) < FORGET_AFTER);
        let Some(next) = self
            .waiting
            .iter()
            .min_by_key(|(name, (queued, _))| (*queued, *name))
            .map(|(name, _)| name.clone())
        else {
            return;
        };
        self.waiting.remove(&next);
        if self.probe.ask(&next, now) {
            self.pending = Some(next);
        } else {
            // No query could start: unknown, so nothing is held back for it.
            self.answers.insert(next, (now, None));
        }
    }
}

/// A probe for tests whose answers arrive a fixed delay after they were asked,
/// read from a shared map of node states at the moment of asking.
#[cfg(test)]
pub(super) struct DelayedProbe {
    pub(super) states: std::rc::Rc<std::cell::RefCell<BTreeMap<String, bool>>>,
    pub(super) delay: Duration,
    pub(super) asked: std::rc::Rc<std::cell::RefCell<Vec<String>>>,
    in_flight: Option<(Instant, Observation)>,
}

#[cfg(test)]
impl DelayedProbe {
    pub(super) fn new(
        states: std::rc::Rc<std::cell::RefCell<BTreeMap<String, bool>>>,
        delay: Duration,
    ) -> Self {
        Self {
            states,
            delay,
            asked: std::rc::Rc::default(),
            in_flight: None,
        }
    }
}

#[cfg(test)]
impl Probe for DelayedProbe {
    fn ask(&mut self, target: &str, now: Instant) -> bool {
        self.asked.borrow_mut().push(target.to_owned());
        let state = self.states.borrow().get(target).copied();
        self.in_flight = Some((now + self.delay, (now, state)));
        true
    }

    fn answer(&mut self, now: Instant) -> Option<Observation> {
        let (ready, _) = self.in_flight?;
        if now < ready {
            return None;
        }
        self.in_flight.take().map(|(_, observation)| observation)
    }
}

/// A source that reads not running is read again after [`CONFIRM_AFTER`] and only the
/// second reading counts, so one caught between two states is not called stopped.
/// Both readings share `bound`, so waiting targets wait no longer for it; when the
/// first one leaves no time for a second, the state is unknown.
fn settled(bound: Duration, mut read: impl FnMut(Duration) -> Option<bool>) -> Option<bool> {
    let started = Instant::now();
    match read(bound) {
        Some(false) => {
            std::thread::sleep(CONFIRM_AFTER);
            read(bound.checked_sub(started.elapsed())?)
        }
        state => state,
    }
}

/// `bound` as an argument of `timeout`, which takes zero for no limit at all: a bound
/// too short to be written down is none.
fn timeout_argument(bound: Duration) -> Option<String> {
    let millis = bound.as_millis();
    (millis > 0).then(|| format!("{}.{:03}s", millis / 1000, millis % 1000))
}

/// One `pw-dump` of `target`, killed after `bound`. It inherits the engine's environment, which
/// is also how the meter's `pipewiresrc` finds its daemon, so both see one graph
/// (`pw-dump` may connect through that daemon's manager socket; the answer is the
/// same).
fn query(target: &str, bound: Duration) -> Option<bool> {
    let mut child = Command::new("/usr/bin/timeout")
        .args([
            "-s",
            "KILL",
            &timeout_argument(bound)?,
            "/usr/bin/pw-dump",
            "--",
            target,
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .ok()?;
    // Oversized output reads as unknown; dropping the pipe ends the dump.
    let bytes = child.stdout.take().and_then(read_bounded);
    let status = child.wait().ok()?;
    if !status.success() {
        return None;
    }
    node_running(&bytes?, target, |path| std::fs::read_to_string(path))
}

/// Whether the one node `pw-dump` lists under `target` (its `node.name` or
/// `object.serial`, as `target-object` accepts) is `running`. `pw-dump` matches
/// its argument loosely, so only an exact, unambiguous match answers.
///
/// A node whose card fails while it runs keeps reading `running`, so the kernel's
/// state of its ALSA capture decides then ([`pcm_running`]). A node that reads `idle` is
/// running only when PipeWire is known to run its capture ([`pipewire_runs_capture`]).
/// `read` reads one `/proc` file.
fn node_running(
    dump: &[u8],
    target: &str,
    read: impl Fn(&str) -> io::Result<String>,
) -> Option<bool> {
    let rows: Vec<Value> = serde_json::from_slice(dump).ok()?;
    let mut nodes = rows
        .iter()
        .filter(|row| row["type"] == "PipeWire:Interface:Node")
        .filter(|row| {
            let props = &row["info"]["props"];
            props["node.name"].as_str() == Some(target)
                || match &props["object.serial"] {
                    Value::Number(serial) => serial.to_string() == target,
                    Value::String(serial) => serial == target,
                    _ => false,
                }
        })
        .map(|row| &row["info"]);
    let node = nodes.next()?;
    if nodes.next().is_some() {
        return None;
    }
    match node["state"].as_str()? {
        "running" => pcm_running(&node["props"], read),
        // PipeWire can leave a source that joined a running driver reading `idle`
        // while the driver schedules it every cycle. Only its capture running in the
        // kernel under PipeWire makes it running.
        "idle" if alsa_capture(&node["props"]).is_some() => {
            Some(pipewire_runs_capture(&node["props"], read))
        }
        _ => Some(false),
    }
}

/// One open substream of a node's ALSA capture: its kernel state, and whether PipeWire
/// holds it (`None` when its owner cannot be told).
struct Substream {
    state: String,
    pipewire: Option<bool>,
}

/// The open substreams of an ALSA capture, or `None` when a status cannot be read or
/// lacks its state.
fn substreams(
    (card, device): (u64, u64),
    read: impl Fn(&str) -> io::Result<String>,
) -> Option<Vec<Substream>> {
    let mut open = Vec::new();
    for sub in 0_u32.. {
        let path = format!("/proc/asound/card{card}/pcm{device}c/sub{sub}/status");
        let status = match read(&path) {
            Ok(status) => status,
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(_) => return None,
        };
        if status.trim() == "closed" {
            continue;
        }
        let field = |name: &str| {
            status.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                (key.trim() == name).then(|| value.trim())
            })
        };
        let state = field("state")?.to_owned();
        let pipewire = field("owner_pid")
            .and_then(|pid| read(&format!("/proc/{pid}/comm")).ok())
            .map(|owner| owner.trim() == "pipewire");
        open.push(Substream { state, pipewire });
    }
    Some(open)
}

/// The card and device of a node's ALSA capture.
fn alsa_capture(props: &Value) -> Option<(u64, u64)> {
    let index = |key: &str| match &props[key] {
        Value::Number(number) => number.as_u64(),
        Value::String(number) => number.parse().ok(),
        _ => None,
    };
    if props["api.alsa.pcm.stream"] != "capture" {
        return None;
    }
    Some((index("alsa.card")?, index("alsa.device")?))
}

/// Whether the kernel runs the ALSA capture of a node that reads `running`. A card that
/// failed and could not be started again is left open but stopped.
///
/// Another program may hold a substream of the same capture, so those whose owner is
/// known not to be PipeWire are left out. The state is unknown unless every other open
/// substream agrees, and if any status cannot be read. A capture that runs but gets no
/// samples counts as running; it resumes by itself. A node without an ALSA capture has
/// only its own state.
fn pcm_running(props: &Value, read: impl Fn(&str) -> io::Result<String>) -> Option<bool> {
    let Some(capture) = alsa_capture(props) else {
        return Some(true);
    };
    let mut running = None;
    for sub in substreams(capture, read)? {
        if sub.pipewire == Some(false) {
            continue;
        }
        let runs = !matches!(
            sub.state.as_str(),
            "SETUP" | "PREPARED" | "XRUN" | "SUSPENDED" | "DISCONNECTED"
        );
        if *running.get_or_insert(runs) != runs {
            return None;
        }
    }
    running
}

/// Whether PipeWire runs the ALSA capture of a node that reads `idle`, which only the
/// kernel can show: PipeWire is known to hold at least one open substream, every one it
/// holds reads `RUNNING`, and every other open one is known to belong to another program.
/// Anything less, an unknown owner or an unreadable status included, leaves the node
/// stopped, as `idle` always was.
fn pipewire_runs_capture(props: &Value, read: impl Fn(&str) -> io::Result<String>) -> bool {
    let Some(open) = alsa_capture(props).and_then(|capture| substreams(capture, read)) else {
        return false;
    };
    open.iter().any(|sub| sub.pipewire == Some(true))
        && open.iter().all(|sub| match sub.pipewire {
            Some(true) => sub.state == "RUNNING",
            Some(false) => true,
            None => false,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, serial: u64, state: &str) -> Value {
        serde_json::json!({
            "id": 40,
            "type": "PipeWire:Interface:Node",
            "info": {
                "state": state,
                "error": if state == "error" { Value::from("Start error: Input/output error") } else { Value::Null },
                "props": {
                    "node.name": name,
                    "object.serial": serial,
                    "media.class": "Audio/Source",
                },
            },
        })
    }

    fn dump(rows: &[Value]) -> Vec<u8> {
        serde_json::to_vec(rows).expect("json")
    }

    #[test]
    fn a_running_source_is_running() {
        let rows = dump(&[node("alsa_input.hdmi", 81, "running")]);
        assert_eq!(
            node_running(&rows, "alsa_input.hdmi", no_status),
            Some(true)
        );
    }

    /// The field fault: the source's start failed, its node is left suspended (or
    /// in error) while the meter's link to it stays active.
    #[test]
    fn a_suspended_or_failed_source_is_not_running() {
        for state in ["suspended", "error", "idle", "creating"] {
            let rows = dump(&[node("alsa_input.hdmi", 81, state)]);
            assert_eq!(
                node_running(&rows, "alsa_input.hdmi", no_status),
                Some(false),
                "{state}"
            );
        }
    }

    #[test]
    fn a_target_given_by_serial_matches_the_serial() {
        let rows = dump(&[node("alsa_input.hdmi", 81, "suspended")]);
        assert_eq!(node_running(&rows, "81", no_status), Some(false));
    }

    #[test]
    fn only_an_exact_unambiguous_node_answers() {
        let other = dump(&[
            node("alsa_input.hdmi-2", 82, "running"),
            serde_json::json!({"id": 3, "type": "PipeWire:Interface:Link", "info": {"state": "active"}}),
        ]);
        assert_eq!(node_running(&other, "alsa_input.hdmi", no_status), None);
        let twice = dump(&[
            node("alsa_input.hdmi", 81, "running"),
            node("alsa_input.hdmi", 83, "suspended"),
        ]);
        assert_eq!(node_running(&twice, "alsa_input.hdmi", no_status), None);
        assert_eq!(
            node_running(b"not json", "alsa_input.hdmi", no_status),
            None
        );
    }

    fn no_status(_: &str) -> io::Result<String> {
        Err(io::ErrorKind::NotFound.into())
    }

    fn hdmi_node(state: &str) -> Vec<u8> {
        let mut row = node("alsa_input.hdmi", 81, state);
        let props = &mut row["info"]["props"];
        props["api.alsa.pcm.stream"] = "capture".into();
        props["alsa.card"] = 3.into();
        props["alsa.device"] = "0".into();
        dump(&[row])
    }

    /// The `/proc` files of the HDMI capture: the status of each substream in order,
    /// `None` for one that cannot be read, and the programs that hold them.
    fn proc_files(
        substreams: &'static [Option<&'static str>],
    ) -> impl Fn(&str) -> io::Result<String> {
        move |path| {
            match path {
                "/proc/812/comm" => return Ok("pipewire\n".to_owned()),
                "/proc/977/comm" => return Ok("recorder\n".to_owned()),
                "/proc/13/comm" => return Err(io::ErrorKind::PermissionDenied.into()),
                _ => {}
            }
            let sub = path
                .strip_prefix("/proc/asound/card3/pcm0c/sub")
                .and_then(|rest| rest.strip_suffix("/status"))
                .unwrap_or_else(|| panic!("read {path}"));
            let sub: usize = sub.parse().expect("substream");
            match substreams.get(sub) {
                Some(Some(text)) => Ok((*text).to_owned()),
                Some(None) => Err(io::ErrorKind::PermissionDenied.into()),
                None => Err(io::ErrorKind::NotFound.into()),
            }
        }
    }

    const CLOSED: Option<&str> = Some("closed\n");
    const PREPARED: Option<&str> = Some("state: PREPARED\nowner_pid   : 812\n");
    const RUNNING: Option<&str> = Some("state: RUNNING\nowner_pid   : 812\n");
    const OTHER_PREPARED: Option<&str> = Some("state: PREPARED\nowner_pid   : 977\n");
    const OTHER_RUNNING: Option<&str> = Some("state: RUNNING\nowner_pid   : 977\n");
    const PAUSED: Option<&str> = Some("state: PAUSED\nowner_pid   : 812\n");
    const DRAINING: Option<&str> = Some("state: DRAINING\nowner_pid   : 812\n");
    const OPEN: Option<&str> = Some("state: OPEN\nowner_pid   : 812\n");
    const UNOWNED_RUNNING: Option<&str> = Some("state: RUNNING\nowner_pid   : 13\n");
    const OWNERLESS_RUNNING: Option<&str> = Some("state: RUNNING\n");

    fn hdmi_running(substreams: &'static [Option<&'static str>]) -> Option<bool> {
        node_running(
            &hdmi_node("running"),
            "alsa_input.hdmi",
            proc_files(substreams),
        )
    }

    /// The fault: an I/O error on the running card. PipeWire cannot start it again,
    /// its node still reads `running` and the kernel keeps the capture `PREPARED`.
    #[test]
    fn a_running_node_whose_card_stopped_is_not_running() {
        for (substreams, running) in [
            (&[PREPARED][..], Some(false)),
            (&[Some("state: XRUN\nowner_pid   : 812\n")], Some(false)),
            (&[RUNNING], Some(true)),
            (&[CLOSED], None),
            (&[Some("")], None),
            (&[None], None),
            (&[], None),
        ] {
            assert_eq!(hdmi_running(substreams), running, "{substreams:?}");
        }
        let suspended = hdmi_node("suspended");
        assert_eq!(
            node_running(&suspended, "alsa_input.hdmi", proc_files(&[CLOSED])),
            Some(false)
        );
    }

    /// PipeWire 1.4 can leave a source that joined a running driver reading `idle`
    /// while the driver schedules it every cycle: a healthy silent input. Only its
    /// capture known to run in the kernel under PipeWire makes it running: not a paused,
    /// draining or merely open one, nor one whose owner cannot be told.
    #[test]
    fn an_idle_node_whose_capture_runs_is_running() {
        for (substreams, running) in [
            (&[RUNNING][..], Some(true)),
            (&[CLOSED, RUNNING], Some(true)),
            (&[OTHER_PREPARED, RUNNING], Some(true)),
            (&[RUNNING, RUNNING], Some(true)),
            (&[PREPARED], Some(false)),
            (&[CLOSED], Some(false)),
            (&[CLOSED, OTHER_RUNNING], Some(false)),
            (&[PREPARED, RUNNING], Some(false)),
            (&[PAUSED], Some(false)),
            (&[DRAINING], Some(false)),
            (&[OPEN], Some(false)),
            (&[UNOWNED_RUNNING], Some(false)),
            (&[CLOSED, UNOWNED_RUNNING], Some(false)),
            (&[RUNNING, UNOWNED_RUNNING], Some(false)),
            (&[OWNERLESS_RUNNING], Some(false)),
            (&[RUNNING, OWNERLESS_RUNNING], Some(false)),
            (&[None], Some(false)),
            (&[RUNNING, None], Some(false)),
            (&[], Some(false)),
        ] {
            assert_eq!(
                node_running(
                    &hdmi_node("idle"),
                    "alsa_input.hdmi",
                    proc_files(substreams)
                ),
                running,
                "{substreams:?}"
            );
        }
        for state in ["suspended", "error", "creating"] {
            assert_eq!(
                node_running(&hdmi_node(state), "alsa_input.hdmi", proc_files(&[RUNNING])),
                Some(false),
                "{state}"
            );
        }
        let unread = |path: &str| -> io::Result<String> { panic!("read {path}") };
        let rows = dump(&[node("bluez_input.mic", 90, "idle")]);
        assert_eq!(node_running(&rows, "bluez_input.mic", unread), Some(false));
    }

    /// Another program on the same capture must neither fail a healthy source nor hide
    /// a stopped one.
    #[test]
    fn only_the_substream_pipewire_holds_decides() {
        for (substreams, running) in [
            (&[OTHER_PREPARED, RUNNING][..], Some(true)),
            (&[RUNNING, OTHER_PREPARED], Some(true)),
            (&[PREPARED, OTHER_RUNNING], Some(false)),
            (&[OTHER_RUNNING, PREPARED], Some(false)),
            (&[CLOSED, RUNNING], Some(true)),
            (&[CLOSED, OTHER_RUNNING], None),
            (&[CLOSED, OTHER_PREPARED], None),
        ] {
            assert_eq!(hdmi_running(substreams), running, "{substreams:?}");
        }
    }

    #[test]
    fn incomplete_or_conflicting_substreams_are_unknown() {
        const UNOWNED_PREPARED: Option<&str> = Some("state: PREPARED\nowner_pid   : 13\n");
        for (substreams, running) in [
            (&[PREPARED, None][..], None),
            (&[None, PREPARED], None),
            (&[UNOWNED_PREPARED, RUNNING], None),
            (&[PREPARED, RUNNING], None),
            (&[UNOWNED_PREPARED], Some(false)),
        ] {
            assert_eq!(hdmi_running(substreams), running, "{substreams:?}");
        }
    }

    #[test]
    fn a_node_without_an_alsa_capture_reads_no_kernel_status() {
        let unread = |path: &str| -> io::Result<String> { panic!("read {path}") };
        let rows = dump(&[node("bluez_input.mic", 90, "running")]);
        assert_eq!(node_running(&rows, "bluez_input.mic", unread), Some(true));
    }

    #[test]
    fn a_source_between_two_states_is_read_again() {
        let settle = |mut readings: Vec<Option<bool>>| {
            let state = settled(QUERY_BOUND, |_| readings.pop().expect("reading"));
            assert!(readings.is_empty());
            state
        };
        assert_eq!(settle(vec![Some(true), Some(false)]), Some(true));
        assert_eq!(settle(vec![Some(false), Some(false)]), Some(false));
        assert_eq!(settle(vec![Some(true)]), Some(true));
    }

    /// Other targets wait for this query, so reading twice must not make it longer.
    #[test]
    fn both_readings_share_one_bound() {
        let started = Instant::now();
        let mut bounds = Vec::new();
        let state = settled(QUERY_BOUND, |bound| {
            bounds.push(bound);
            std::thread::sleep(Duration::from_millis(300));
            Some(false)
        });
        assert_eq!(state, Some(false));
        assert_eq!(bounds[0], QUERY_BOUND);
        assert!(bounds[1] <= Duration::from_millis(450), "{bounds:?}");
        assert!(started.elapsed() < QUERY_BOUND);

        let mut readings = 0;
        let slow = settled(Duration::from_millis(300), |_| {
            readings += 1;
            std::thread::sleep(Duration::from_millis(100));
            Some(false)
        });
        assert_eq!((slow, readings), (None, 1), "no time left to read it again");
    }

    /// `timeout 0.000s` would never end a hung dump, and every target waits for it.
    #[test]
    fn a_query_without_time_left_is_not_started_without_a_limit() {
        for (micros, argument) in [
            (1_000_000, Some("1.000s")),
            (749_800, Some("0.749s")),
            (1_000, Some("0.001s")),
            (999, None),
            (200, None),
            (0, None),
        ] {
            assert_eq!(
                timeout_argument(Duration::from_micros(micros)).as_deref(),
                argument
            );
        }
        assert_eq!(query("alsa_input.hdmi", Duration::from_micros(200)), None);
    }

    const HDMI: &str = "alsa_input.hdmi";
    const STEP: Duration = Duration::from_millis(200);

    fn delayed(states: &[(&str, bool)], delay: Duration) -> NodeStates<DelayedProbe> {
        let map = states
            .iter()
            .map(|(name, running)| ((*name).to_owned(), *running))
            .collect();
        NodeStates::with_probe(DelayedProbe::new(
            std::rc::Rc::new(std::cell::RefCell::new(map)),
            delay,
        ))
    }

    #[test]
    fn an_answer_is_collected_once_and_then_cached() {
        let t0 = Instant::now();
        let mut states = delayed(&[(HDMI, false)], STEP);
        assert_eq!(states.state(HDMI, t0, t0), SourceNode::Unanswered);
        assert_eq!(
            states.state(HDMI, t0, t0),
            SourceNode::Unanswered,
            "in flight"
        );
        assert_eq!(states.state(HDMI, t0, t0 + STEP), SourceNode::Stopped);
        assert!(states.pending.is_none(), "a fresh answer asks nothing");
        assert_eq!(states.answers.get(HDMI), Some(&(t0, Some(false))));
        assert_eq!(*states.probe.asked.borrow(), [HDMI]);
    }

    /// Review finding: with one query in flight and the inputs visited in a fixed
    /// order every tick, the first input won every free slot and the last was never
    /// asked. Waiting inputs are now served in the order they first asked.
    #[test]
    fn several_stopped_inputs_are_each_answered_in_turn() {
        let names = ["a", "b", "c", "d"];
        let t0 = Instant::now();
        let mut states = delayed(&names.map(|name| (name, false)), Duration::from_millis(500));
        let mut answered = BTreeMap::new();
        for step in 0..60u32 {
            let now = t0 + STEP * step;
            for name in names {
                if states.state(name, t0, now) == SourceNode::Stopped {
                    answered.entry(name).or_insert(step);
                }
            }
        }
        assert_eq!(
            answered.keys().copied().collect::<Vec<_>>(),
            names,
            "every input answered, asked: {:?}",
            states.probe.asked.borrow()
        );
        assert!(answered.values().all(|step| *step <= 12), "{answered:?}");
        let asked = states.probe.asked.borrow();
        for name in names {
            let count = asked.iter().filter(|asked| *asked == name).count();
            assert!(count >= 3, "{name} asked {count} times in {asked:?}");
        }
    }

    /// Review finding: an answer collected long after its query, or read before
    /// the capture that asks began, must not stand for that capture.
    #[test]
    fn an_answer_from_before_the_capture_is_never_used() {
        let t0 = Instant::now();
        let mut states = delayed(&[(HDMI, false)], STEP);
        assert_eq!(states.state(HDMI, t0, t0), SourceNode::Unanswered);
        // The capture goes away before the answer is collected; the same name
        // returns 90 s later, now running.
        let back = t0 + Duration::from_secs(90);
        states.probe.states.borrow_mut().insert(HDMI.into(), true);
        assert_eq!(states.state(HDMI, back, back), SourceNode::Unanswered);
        assert_eq!(
            states.answers.get(HDMI),
            Some(&(t0, Some(false))),
            "the old answer keeps its own time"
        );
        assert_eq!(states.state(HDMI, back, back + STEP), SourceNode::Running);
        // An answer read just before a new capture began is not used either.
        let replaced = back + STEP * 2;
        assert_eq!(
            states.state(HDMI, replaced, replaced),
            SourceNode::Unanswered
        );
    }

    #[test]
    fn an_expired_answer_stands_while_it_is_asked_again() {
        let t0 = Instant::now();
        let mut states = delayed(&[(HDMI, false)], STEP);
        states.state(HDMI, t0, t0);
        assert_eq!(states.state(HDMI, t0, t0 + STEP), SourceNode::Stopped);
        let expired = t0 + STOPPED_TTL;
        states.probe.states.borrow_mut().insert(HDMI.into(), true);
        assert_eq!(states.state(HDMI, t0, expired), SourceNode::Stopped);
        assert_eq!(states.pending.as_deref(), Some(HDMI));
        assert_eq!(states.state(HDMI, t0, expired + STEP), SourceNode::Running);
    }

    /// Fix-check finding: a query that ran into the kill bound came back already
    /// older than the unknown TTL, so it never counted and the capture's silence
    /// stayed held back. Each timed-out query must read unknown.
    #[test]
    fn a_query_that_times_out_reads_unknown_every_time() {
        let t0 = Instant::now();
        // No state for the target: the probe answers unknown, after the full bound.
        let mut states = delayed(&[], QUERY_BOUND);
        assert_eq!(states.state(HDMI, t0, t0), SourceNode::Unanswered);
        for step in 1..40u32 {
            let now = t0 + QUERY_BOUND + STEP * step;
            assert_eq!(states.state(HDMI, t0, now), SourceNode::Unknown, "{step}");
        }
        assert!(states.probe.asked.borrow().len() >= 4);
    }

    /// An answer is dated by the tick that asked, not by when its thread got going:
    /// levels polled later in that tick must count as newer than the answer.
    #[test]
    fn an_answer_is_dated_by_the_tick_that_asked_for_it() {
        let tick = Instant::now();
        std::thread::sleep(Duration::from_millis(5));
        let mut probe = PwDump::default();
        assert!(probe.start(tick, || Some(false)));
        let deadline = tick + Duration::from_secs(5);
        let answer = loop {
            if let Some(observation) = probe.answer(Instant::now()) {
                break observation;
            }
            assert!(Instant::now() < deadline, "the query never ended");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(answer, (tick, Some(false)));
    }

    /// Fix-check finding: a stopped answer whose query took 900 ms was collected
    /// at the stopped TTL and never replaced a running verdict.
    #[test]
    fn a_slow_stopped_answer_replaces_a_running_one() {
        let t0 = Instant::now();
        let mut states = delayed(&[(HDMI, true)], Duration::from_millis(900));
        let mut seen = Vec::new();
        for step in 0..100u32 {
            if step == 10 {
                states.probe.states.borrow_mut().insert(HDMI.into(), false);
            }
            seen.push(states.state(HDMI, t0, t0 + STEP * step));
        }
        assert_eq!(seen[5], SourceNode::Running);
        let stopped = seen.iter().position(|state| *state == SourceNode::Stopped);
        let stopped = stopped.unwrap_or_else(|| panic!("never stopped: {seen:?}"));
        // The running answer is asked again after RUNNING_TTL (50 steps) and read
        // within one query (5 steps).
        assert!(stopped <= 56, "stopped only at step {stopped}");
        assert!(seen[stopped..]
            .iter()
            .all(|state| *state == SourceNode::Stopped));
    }

    #[test]
    fn a_query_that_cannot_start_reads_unknown() {
        struct Refused;
        impl Probe for Refused {
            fn ask(&mut self, _target: &str, _now: Instant) -> bool {
                false
            }
            fn answer(&mut self, _now: Instant) -> Option<Observation> {
                None
            }
        }
        let t0 = Instant::now();
        let mut states = NodeStates::with_probe(Refused);
        assert_eq!(states.state(HDMI, t0, t0), SourceNode::Unanswered);
        assert_eq!(states.state(HDMI, t0, t0), SourceNode::Unknown);
    }
}

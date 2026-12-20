//! Whether a PipeWire capture's source node is running, for
//! [`super::SidecarFactory::pipewire_source_node`].
//!
//! A capture in the `pipewire.dummy` group keeps receiving zero-filled buffers
//! after its source node failed to start (see [`super::demotion`]), so the samples
//! alone cannot tell a stopped source from a quiet one. The node's own state can:
//! a source that feeds our link is `running`; one whose start failed is left
//! `suspended` or `error` while the link stays active.
//!
//! The state is read with one `pw-dump` of the target, bounded by a kill timer,
//! an output cap and run off the engine tick on its own thread. Answers are
//! cached per target and stamped with when the query started, so an answer is
//! never younger than the state it reports. At most one query is in flight;
//! targets wait their turn in the order they first asked, so with several
//! stopped inputs each is answered within one query per input. A silent capture
//! costs one short-lived process per [`STOPPED_TTL`] or [`RUNNING_TTL`] (plus
//! its turn in the queue), and a capture with signal none.

use std::collections::BTreeMap;
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::super::mic_routes::read_bounded;
use super::demotion::SILENT_RETRY_WINDOW;
use super::SourceNode;

/// The longest one `pw-dump` may run before it is killed.
const QUERY_BOUND: Duration = Duration::from_secs(1);

/// How long a stopped or unknown answer stands: about how long a source that
/// starts waits before its capture is metered again.
const STOPPED_TTL: Duration = Duration::from_secs(1);

/// How long a running answer stands: how long a silent source that stops can go
/// unnoticed.
const RUNNING_TTL: Duration = SILENT_RETRY_WINDOW;

/// Answers older than this are dropped, so a long-gone target holds no entry; a
/// target that has not asked for this long leaves the queue.
const FORGET_AFTER: Duration = Duration::from_secs(60);

/// A node state (`None`: unknown) and when the query that read it started.
pub(super) type Observation = (Instant, Option<bool>);

/// One node-state query at a time.
pub(super) trait Probe {
    /// Start reading `target`'s node state; `false` if no query could start.
    fn ask(&mut self, target: &str, now: Instant) -> bool;
    /// The started query's answer once it has one.
    fn answer(&mut self, now: Instant) -> Option<Observation>;
}

/// The production probe: a bounded `pw-dump` on its own thread.
#[derive(Default)]
pub(super) struct PwDump {
    answer: Option<Receiver<Observation>>,
}

impl Probe for PwDump {
    fn ask(&mut self, target: &str, _now: Instant) -> bool {
        let (send, answer) = mpsc::channel();
        let queried = target.to_owned();
        let spawned = std::thread::Builder::new()
            .name("meter-node-state".into())
            .spawn(move || {
                let started = Instant::now();
                let _ = send.send((started, query(&queried)));
            });
        self.answer = spawned.is_ok().then_some(answer);
        self.answer.is_some()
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

/// Cached node states, the targets waiting for a query and the one in flight.
#[derive(Default)]
pub(super) struct NodeStates<P: Probe = PwDump> {
    probe: P,
    answers: BTreeMap<String, Observation>,
    /// Per waiting target: when it joined the queue and when it last asked.
    waiting: BTreeMap<String, (Instant, Instant)>,
    pending: Option<String>,
}

impl<P: Probe> NodeStates<P> {
    #[cfg(test)]
    pub(super) fn with_probe(probe: P) -> Self {
        Self {
            probe,
            answers: BTreeMap::new(),
            waiting: BTreeMap::new(),
            pending: None,
        }
    }

    /// What is known of `target`'s node from answers read no earlier than `since`.
    /// Without a current answer a query is queued, and the state says whether an
    /// earlier answer of this window stands meanwhile.
    pub(super) fn state(&mut self, target: &str, since: Instant, now: Instant) -> SourceNode {
        self.collect(now);
        let answer = self
            .answers
            .get(target)
            .copied()
            .filter(|(at, _)| *at >= since);
        if let Some((at, running)) = answer {
            let ttl = if running == Some(true) {
                RUNNING_TTL
            } else {
                STOPPED_TTL
            };
            if now.saturating_duration_since(at) < ttl {
                return match running {
                    Some(true) => SourceNode::Running,
                    Some(false) => SourceNode::Stopped,
                    None => SourceNode::Unknown,
                };
            }
        }
        if self.pending.as_deref() != Some(target) {
            self.waiting
                .entry(target.to_owned())
                .and_modify(|(_, asked)| *asked = now)
                .or_insert((now, now));
        }
        self.dispatch(now);
        if answer.is_some() {
            SourceNode::Refreshing
        } else {
            SourceNode::Unanswered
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

/// One bounded `pw-dump` of `target`. It inherits the engine's environment, which
/// is also how the meter's `pipewiresrc` finds its daemon, so both see one graph
/// (`pw-dump` may connect through that daemon's manager socket; the answer is the
/// same).
fn query(target: &str) -> Option<bool> {
    let mut child = Command::new("/usr/bin/timeout")
        .args([
            "-s",
            "KILL",
            &format!("{:.3}s", QUERY_BOUND.as_secs_f64()),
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
    node_running(&bytes?, target)
}

/// Whether the one node `pw-dump` lists under `target` (its `node.name` or
/// `object.serial`, as `target-object` accepts) is `running`. `pw-dump` matches
/// its argument loosely, so only an exact, unambiguous match answers.
fn node_running(dump: &[u8], target: &str) -> Option<bool> {
    let rows: Vec<Value> = serde_json::from_slice(dump).ok()?;
    let mut states = rows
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
        .map(|row| row["info"]["state"].as_str());
    let state = states.next()??;
    if states.next().is_some() {
        return None;
    }
    Some(state == "running")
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
        assert_eq!(node_running(&rows, "alsa_input.hdmi"), Some(true));
    }

    /// The field fault: the source's start failed, its node is left suspended (or
    /// in error) while the meter's link to it stays active.
    #[test]
    fn a_suspended_or_failed_source_is_not_running() {
        for state in ["suspended", "error", "idle", "creating"] {
            let rows = dump(&[node("alsa_input.hdmi", 81, state)]);
            assert_eq!(
                node_running(&rows, "alsa_input.hdmi"),
                Some(false),
                "{state}"
            );
        }
    }

    #[test]
    fn a_target_given_by_serial_matches_the_serial() {
        let rows = dump(&[node("alsa_input.hdmi", 81, "suspended")]);
        assert_eq!(node_running(&rows, "81"), Some(false));
    }

    #[test]
    fn only_an_exact_unambiguous_node_answers() {
        let other = dump(&[
            node("alsa_input.hdmi-2", 82, "running"),
            serde_json::json!({"id": 3, "type": "PipeWire:Interface:Link", "info": {"state": "active"}}),
        ]);
        assert_eq!(node_running(&other, "alsa_input.hdmi"), None);
        let twice = dump(&[
            node("alsa_input.hdmi", 81, "running"),
            node("alsa_input.hdmi", 83, "suspended"),
        ]);
        assert_eq!(node_running(&twice, "alsa_input.hdmi"), None);
        assert_eq!(node_running(b"not json", "alsa_input.hdmi"), None);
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
    fn an_expired_answer_is_refreshed_not_returned() {
        let t0 = Instant::now();
        let mut states = delayed(&[(HDMI, false)], STEP);
        states.state(HDMI, t0, t0);
        assert_eq!(states.state(HDMI, t0, t0 + STEP), SourceNode::Stopped);
        let expired = t0 + STOPPED_TTL;
        assert_eq!(states.state(HDMI, t0, expired), SourceNode::Refreshing);
        assert_eq!(states.pending.as_deref(), Some(HDMI));
        assert_eq!(states.state(HDMI, t0, expired + STEP), SourceNode::Stopped);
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

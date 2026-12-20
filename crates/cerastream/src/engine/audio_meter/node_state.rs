//! Whether a PipeWire capture's source node is running, for
//! [`super::SidecarFactory::pipewire_source_running`].
//!
//! A capture in the `pipewire.dummy` group keeps receiving zero-filled buffers
//! after its source node failed to start (see [`super::demotion`]), so the samples
//! alone cannot tell a stopped source from a quiet one. The node's own state can:
//! a source that feeds our link is `running`; one whose start failed is left
//! `suspended` or `error` while the link stays active.
//!
//! The state is read with one `pw-dump` of the target, bounded by a kill timer and
//! run off the engine tick on its own thread. Answers are cached per target, and
//! at most one query is in flight, so a silent capture costs one short-lived
//! process per [`STOPPED_TTL`] or [`RUNNING_TTL`], and a capture with signal none.

use std::collections::BTreeMap;
use std::process::{Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::demotion::SILENT_RETRY_WINDOW;

/// The longest one `pw-dump` may run before it is killed.
const QUERY_BOUND: Duration = Duration::from_secs(1);

/// How long a stopped or unknown answer stands: about how long a source that
/// starts waits before its capture is metered again.
const STOPPED_TTL: Duration = Duration::from_secs(1);

/// How long a running answer stands: how long a silent source that stops can go
/// unnoticed.
const RUNNING_TTL: Duration = SILENT_RETRY_WINDOW;

/// Answers older than this are dropped, so a long-gone target holds no entry.
const FORGET_AFTER: Duration = Duration::from_secs(60);

/// Cached node states and the query in flight.
#[derive(Default)]
pub(super) struct NodeStates {
    answers: BTreeMap<String, (Instant, Option<bool>)>,
    pending: Option<(String, Receiver<Option<bool>>)>,
}

impl NodeStates {
    /// The last answer for `target` (`None` while unknown), asking again once
    /// it has expired.
    pub(super) fn running(&mut self, target: &str, now: Instant) -> Option<bool> {
        self.collect(now);
        let cached = self.answers.get(target).copied();
        let expired = cached.is_none_or(|(at, running)| {
            let ttl = if running == Some(true) {
                RUNNING_TTL
            } else {
                STOPPED_TTL
            };
            now.saturating_duration_since(at) >= ttl
        });
        if expired && self.pending.is_none() {
            self.ask(target);
        }
        cached.and_then(|(_, running)| running)
    }

    fn collect(&mut self, now: Instant) {
        let Some((target, answer)) = self.pending.as_ref() else {
            return;
        };
        let answer = match answer.try_recv() {
            Ok(answer) => answer,
            Err(TryRecvError::Empty) => return,
            Err(TryRecvError::Disconnected) => None,
        };
        let target = target.clone();
        self.pending = None;
        self.answers
            .retain(|_, (at, _)| now.saturating_duration_since(*at) < FORGET_AFTER);
        self.answers.insert(target, (now, answer));
    }

    fn ask(&mut self, target: &str) {
        let (send, answer) = mpsc::channel();
        let queried = target.to_owned();
        let spawned = std::thread::Builder::new()
            .name("meter-node-state".into())
            .spawn(move || {
                let _ = send.send(query(&queried));
            });
        if spawned.is_ok() {
            self.pending = Some((target.to_owned(), answer));
        }
    }
}

/// One bounded `pw-dump` of `target`. It inherits the engine's environment, which
/// is also how the meter's `pipewiresrc` finds its daemon, so both see one graph
/// (`pw-dump` may connect through that daemon's manager socket; the answer is the
/// same).
fn query(target: &str) -> Option<bool> {
    let output = Command::new("/usr/bin/timeout")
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
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    node_running(&output.stdout, target)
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

    #[test]
    fn an_answer_is_collected_once_and_then_cached() {
        let t0 = Instant::now();
        let mut states = NodeStates::default();
        let (send, answer) = mpsc::channel();
        states.pending = Some(("alsa_input.hdmi".into(), answer));
        assert_eq!(
            states.running("alsa_input.hdmi", t0),
            None,
            "still in flight"
        );
        send.send(Some(false)).expect("send");
        assert_eq!(states.running("alsa_input.hdmi", t0), Some(false));
        assert!(states.pending.is_none(), "a fresh answer asks nothing");
        assert_eq!(
            states.answers.get("alsa_input.hdmi"),
            Some(&(t0, Some(false)))
        );
    }
}

use std::os::unix::net::UnixListener;

use super::*;

#[path = "../../tests/common/pipewire_daemon.rs"]
mod daemon;
use daemon::Daemon;

const BUDGET: Duration = Duration::from_secs(10);

struct Socket {
    dir: tempfile::TempDir,
    held: UnixListener,
}

impl Socket {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let held =
            UnixListener::bind(dir.path().join(DEFAULT_REMOTE)).expect("the test's own setup");
        Self { dir, held }
    }

    fn watch(&self) -> Watch {
        Watch::start(vec![self.dir.path().join(DEFAULT_REMOTE)]).expect("the test's own setup")
    }
}

fn kind(seen: Seen) -> Option<Loss> {
    seen.lost.map(|(loss, _)| loss)
}

#[track_caller]
fn until(watch: &Watch, what: &str, holds: impl Fn(Seen) -> bool) -> Seen {
    let deadline = Instant::now() + BUDGET;
    loop {
        let seen = watch.seen();
        if holds(seen) {
            return seen;
        }
        assert!(Instant::now() < deadline, "never {what}: {seen:?}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_daemon_that_answers_is_steady_and_not_lost() {
    let socket = Socket::new();
    let daemon = Daemon::run(&socket.held);
    let watch = socket.watch();
    let first = until(&watch, "steady", |seen| seen.steady.is_some());
    thread::sleep(ASK_EVERY * 5 / 2);
    let later = watch.seen();
    assert_eq!(later.lost, None);
    let run = later.steady.expect("steady");
    assert_eq!(run.first, first.steady.expect("steady").first);
    assert!(run.last >= run.first + ASK_EVERY * 2);
    assert_eq!(daemon.accepted(), 1);
    assert!(
        (3..=4).contains(&daemon.questions()),
        "{}",
        daemon.questions()
    );
}

#[test]
fn a_daemon_restart_is_a_loss_that_stays_and_the_next_daemon_becomes_steady() {
    let socket = Socket::new();
    let daemon = Daemon::run(&socket.held);
    let watch = socket.watch();
    until(&watch, "steady", |seen| seen.steady.is_some());
    drop(daemon);
    let lost = until(&watch, "lost", |seen| seen.lost.is_some());
    assert_eq!(kind(lost), Some(Loss::Restarted));
    assert!(lost.steady.is_none());
    let restarted = Instant::now();
    let _daemon = Daemon::run(&socket.held);
    let back = until(&watch, "steady again", |seen| seen.steady.is_some());
    assert!(back.steady.expect("steady").first >= restarted);
    assert_eq!(back.lost, lost.lost, "the first loss, for good");
}

#[test]
fn a_daemon_that_was_absent_at_the_start_is_a_loss() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join(DEFAULT_REMOTE);
    let watch = Watch::start(vec![path.clone()]).expect("the test's own setup");
    let lost = watch.seen();
    assert_eq!(kind(lost), Some(Loss::Absent));
    let _daemon = Daemon::run(&UnixListener::bind(path).expect("the test's own setup"));
    let seen = until(&watch, "steady", |seen| seen.steady.is_some());
    assert_eq!(seen.lost, lost.lost);
}

/// The queue of a daemon that accepts nothing is full, so the watch cannot connect. The
/// plugin might get that daemon, and the watch would only ever see the next one.
#[test]
fn a_first_connection_that_comes_too_late_is_a_loss() {
    let socket = Socket::new();
    rustix::net::listen(&socket.held, 0).expect("the test's own setup");
    let path = socket.dir.path().join(DEFAULT_REMOTE);
    let _queued = UnixStream::connect(&path).expect("the test's own setup");
    let begun = Instant::now();
    let watch = socket.watch();
    assert!((FIRST_CONNECT..FIRST_CONNECT * 3).contains(&begun.elapsed()));
    let lost = watch.seen();
    assert_eq!(kind(lost), Some(Loss::Unanswered));
    let _next = Daemon::run(&socket.held);
    let seen = until(&watch, "steady", |seen| seen.steady.is_some());
    assert_eq!(seen.lost, lost.lost);
}

#[test]
fn a_frozen_daemon_holds_neither_the_start_nor_more_than_one_question() {
    let socket = Socket::new();
    let daemon = Daemon::run_frozen(&socket.held);
    let begun = Instant::now();
    let watch = socket.watch();
    assert!(begun.elapsed() < FIRST_CONNECT);
    assert_eq!(watch.seen().lost, None, "the providers decide that");
    watch.unanswered();
    let lost = watch.seen();
    assert_eq!(kind(lost), Some(Loss::Unanswered));
    thread::sleep(ANSWER * 3 / 2);
    assert!(watch.seen().steady.is_none());
    assert_eq!((daemon.accepted(), daemon.questions()), (1, 1));
    daemon.freeze(false);
    let seen = until(&watch, "steady", |seen| seen.steady.is_some());
    assert_eq!(seen.lost, lost.lost, "a late answer clears nothing");
}

/// Whether the daemon answered before the providers gave up, after it or never.
#[test]
fn a_daemon_that_goes_after_the_providers_gave_up_leaves_the_first_loss() {
    for answers in ["before", "after", "never"] {
        let socket = Socket::new();
        let daemon = Daemon::run_frozen(&socket.held);
        let watch = socket.watch();
        let answer = || {
            daemon.freeze(false);
            until(&watch, answers, |seen| seen.steady.is_some());
        };
        if answers == "before" {
            answer();
        }
        watch.unanswered();
        let lost = watch.seen();
        if answers == "after" {
            answer();
        }
        drop(daemon);
        let gone = Instant::now();
        let _next = Daemon::run(&socket.held);
        let seen = until(&watch, "steady again", |seen| {
            seen.steady.is_some_and(|run| run.first > gone)
        });
        assert_eq!(kind(seen), Some(Loss::Unanswered));
        assert_eq!(seen.lost, lost.lost);
    }
}

#[test]
fn a_late_answer_starts_a_new_run() {
    let first = Instant::now();
    let [last, due, late] = [1, 3, 4].map(|after| first + Duration::from_secs(after));
    let run = Some(Steady { first, last });
    assert_eq!(Steady::next(run, due, due), Steady { first, last: due });
    let new = Steady {
        first: late,
        last: late,
    };
    assert_eq!(Steady::next(run, due, late), new);
    assert_eq!(Steady::next(None, due, late), new);
}

#[test]
fn other_traffic_does_not_put_off_the_deadline_of_an_answer() {
    let socket = Socket::new();
    let daemon = Daemon::run(&socket.held);
    let watch = socket.watch();
    until(&watch, "steady", |seen| seen.steady.is_some());
    daemon.chatter(true);
    daemon.freeze(true);
    let frozen = Instant::now();
    until(&watch, "unsteady", |seen| seen.steady.is_none());
    assert!(frozen.elapsed() < ASK_EVERY + ANSWER * 2);
    daemon.freeze(false);
    until(&watch, "steady again", |seen| seen.steady.is_some());
}

#[test]
fn a_daemon_that_freezes_ends_the_steady_run_but_is_not_lost() {
    let socket = Socket::new();
    let daemon = Daemon::run(&socket.held);
    let watch = socket.watch();
    let first = until(&watch, "steady", |seen| seen.steady.is_some());
    daemon.freeze(true);
    until(&watch, "unsteady", |seen| seen.steady.is_none());
    daemon.freeze(false);
    let again = until(&watch, "steady again", |seen| seen.steady.is_some());
    assert!(again.steady.expect("steady").first > first.steady.expect("steady").last);
    assert_eq!(again.lost, None);
    assert_eq!(daemon.accepted(), 1);
}

#[test]
fn only_the_cores_done_event_is_an_answer() {
    let done = message(DONE, 9, &[0, 0]);
    let mut other_object = done.clone();
    other_object[..4].copy_from_slice(&3_u32.to_ne_bytes());
    let mut received = [message(0, 1, &[1, 2, 3]), other_object].concat();
    assert!(!answered(&mut received));
    assert!(received.is_empty());
    for cut in 0..done.len() {
        received.extend_from_slice(&done[..cut]);
        assert!(!answered(&mut received), "{cut} bytes are no answer");
        received.extend_from_slice(&done[cut..]);
        assert!(answered(&mut received));
        assert!(received.is_empty());
    }
}

#[test]
fn the_socket_is_the_one_the_plugin_connects_to() {
    let resolve = |set: &[(&str, &str)]| {
        sockets(|name| {
            set.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(value))
        })
    };
    let paths = |paths: &[&str]| paths.iter().map(PathBuf::from).collect::<Vec<_>>();
    assert_eq!(resolve(&[]), paths(&["/run/pipewire/pipewire-0"]));
    assert_eq!(
        resolve(&[("PIPEWIRE_RUNTIME_DIR", "/a"), ("XDG_RUNTIME_DIR", "/b")]),
        paths(&["/a/pipewire-0", "/run/pipewire/pipewire-0"])
    );
    assert_eq!(
        resolve(&[("PIPEWIRE_REMOTE", "side"), ("XDG_RUNTIME_DIR", "/b")]),
        paths(&["/b/side", "/run/pipewire/side"])
    );
    assert_eq!(resolve(&[("PIPEWIRE_REMOTE", "/x/y")]), paths(&["/x/y"]));
    for spelled in ["@abstract", "[ a, b ]", "a,b", "{ x = y }"] {
        assert!(resolve(&[("PIPEWIRE_REMOTE", spelled)]).is_empty());
    }
}

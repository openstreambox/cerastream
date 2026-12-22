//! Follows the PipeWire daemon on a connection of the engine's own.
//!
//! The GStreamer plugin keeps one daemon connection for the whole process. The device
//! provider holds it for as long as a device monitor runs, a daemon restart included,
//! and nothing tells the engine: capture opened after that gets the dead connection,
//! lists nothing and reports nothing. This watch connects before the plugin does, so no
//! daemon the plugin could lose goes unnoticed, and asks for an answer once a second,
//! which says whether PipeWire is back for good.
//!
//! It does not guess whether the plugin came through a loss after all: a loss stays.

use std::ffi::OsString;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

const DEFAULT_REMOTE: &str = "pipewire-0";
const SYSTEM_RUNTIME_DIR: &str = "/run/pipewire";

/// How long the engine's start waits for the first connection attempt. It fails or
/// succeeds at once unless the queue of a daemon that accepts nothing is full.
const FIRST_CONNECT: Duration = Duration::from_secs(1);
const ASK_EVERY: Duration = Duration::from_secs(1);
/// An answer later than this ends the steady run. It is no loss: the connection is still
/// there, and so is the plugin's.
const ANSWER: Duration = Duration::from_secs(2);
const RECONNECT_EVERY: Duration = Duration::from_secs(2);

/// PipeWire's native protocol: every message starts with the object id, the opcode above
/// a 24 bit body size, a sequence number and a descriptor count, in native byte order.
const HEADER: usize = 16;
/// Core methods.
const HELLO: u32 = 1;
const SYNC: u32 = 2;
/// The core event that answers a sync.
const DONE: u32 = 1;
const PROTOCOL_VERSION: i32 = 3;
const SPA_INT: u32 = 4;
const SPA_STRUCT: u32 = 14;

/// Why the plugin's connection may be unusable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loss {
    /// The daemon the engine started with has gone.
    Restarted,
    /// There was no daemon when the engine started.
    Absent,
    /// The daemon accepted no connection in time, or the device providers' start took too
    /// long.
    Unanswered,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Seen {
    /// The first loss in this process and when it was noticed. Nothing clears it.
    pub lost: Option<(Loss, Instant)>,
    pub steady: Option<Steady>,
}

impl Seen {
    fn lose(&mut self, loss: Loss) {
        self.lost.get_or_insert_with(|| (loss, Instant::now()));
    }
}

/// A run of questions that PipeWire answered in time, all on one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Steady {
    pub first: Instant,
    pub last: Instant,
}

impl Steady {
    /// The run after an answer that came at `now` and was due at `due`.
    fn next(run: Option<Self>, due: Instant, now: Instant) -> Self {
        let first = run.filter(|_| now <= due).map_or(now, |run| run.first);
        Self { first, last: now }
    }
}

pub(crate) struct Watch {
    seen: Arc<Mutex<Seen>>,
}

impl Watch {
    /// Connect, then keep following the daemon on a thread of its own, which ends with
    /// the process. Call it before anything opens the plugin's connection. If it is not
    /// connected on return, the plugin may get a daemon that the watch never sees, so
    /// that is a loss already.
    pub(crate) fn start(sockets: Vec<PathBuf>) -> std::io::Result<Self> {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let shared = Arc::clone(&seen);
        let (tried, first) = mpsc::channel();
        thread::Builder::new()
            .name("pipewire-watch".into())
            .spawn(move || follow(&sockets, &shared, &tried))?;
        let watch = Self { seen };
        if first.recv_timeout(FIRST_CONNECT).is_err() {
            watch.unanswered();
        }
        Ok(watch)
    }

    pub(crate) fn seen(&self) -> Seen {
        *self.seen.lock()
    }

    /// The daemon kept the engine waiting for too long.
    pub(crate) fn unanswered(&self) {
        self.seen.lock().lose(Loss::Unanswered);
    }
}

fn follow(sockets: &[PathBuf], seen: &Mutex<Seen>, tried: &mpsc::Sender<()>) {
    let mut link = connect(sockets);
    if link.is_none() {
        seen.lock().lose(Loss::Absent);
    }
    let _ = tried.send(());
    loop {
        if let Some(link) = link.take() {
            // Any end of a connection is the daemon's: this side never closes one.
            let _ = question(link, seen);
            let mut seen = seen.lock();
            seen.steady = None;
            seen.lose(Loss::Restarted);
        }
        thread::sleep(RECONNECT_EVERY);
        link = connect(sockets);
    }
}

fn connect(sockets: &[PathBuf]) -> Option<UnixStream> {
    sockets
        .iter()
        .find_map(|path| UnixStream::connect(path).ok())
}

/// Ask until the daemon hangs up. One question is outstanding at most, so a daemon that
/// stopped answering finds a single one when it continues.
fn question(mut link: UnixStream, seen: &Mutex<Seen>) -> std::io::Result<()> {
    let mut received = Vec::new();
    let mut buffer = [0; 4096];
    link.write_all(&message(HELLO, 0, &[PROTOCOL_VERSION]))?;
    for number in 1.. {
        let due = Instant::now() + ANSWER;
        link.write_all(&message(SYNC, number, &[0, 0]))?;
        while !answered(&mut received) {
            // Whatever else the daemon sends does not put the answer's time off. Once
            // that is over, the wait has no end but the answer or the hang-up.
            let left = due.saturating_duration_since(Instant::now());
            if left.is_zero() {
                seen.lock().steady = None;
            }
            link.set_read_timeout((!left.is_zero()).then_some(left))?;
            match link.read(&mut buffer) {
                Ok(0) => return Ok(()),
                Ok(length) => received.extend_from_slice(&buffer[..length]),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
        let now = Instant::now();
        {
            let mut seen = seen.lock();
            seen.steady = Some(Steady::next(seen.steady, due, now));
        }
        thread::sleep(ASK_EVERY);
    }
    Ok(())
}

/// A message to the core, whose body is a struct of integers.
fn message(opcode: u32, number: u32, values: &[i32]) -> Vec<u8> {
    let mut fields = Vec::new();
    for value in values {
        for word in [4, SPA_INT] {
            fields.extend_from_slice(&word.to_ne_bytes());
        }
        fields.extend_from_slice(&value.to_ne_bytes());
        fields.extend_from_slice(&[0; 4]);
    }
    let size = fields.len() as u32;
    let mut message = Vec::with_capacity(HEADER + 8 + fields.len());
    for word in [0, opcode << 24 | (size + 8), number, 0, size, SPA_STRUCT] {
        message.extend_from_slice(&word.to_ne_bytes());
    }
    message.extend_from_slice(&fields);
    message
}

/// Drop every complete message, and tell whether one of them was the answer.
fn answered(received: &mut Vec<u8>) -> bool {
    let mut answered = false;
    while let Some(header) = received.first_chunk::<HEADER>() {
        let [a, b, c, d, e, f, g, h, ..] = *header;
        let object = u32::from_ne_bytes([a, b, c, d]);
        let word = u32::from_ne_bytes([e, f, g, h]);
        let end = HEADER + (word & 0x00ff_ffff) as usize;
        if received.len() < end {
            break;
        }
        answered |= (object, word >> 24) == (0, DONE);
        received.drain(..end);
    }
    answered
}

/// Where the plugin connects, in its order. Empty when the remote is spelled in a form
/// only the PipeWire library can resolve.
pub(crate) fn sockets(env: impl Fn(&str) -> Option<OsString>) -> Vec<PathBuf> {
    let set = |name: &str| env(name).filter(|value| !value.is_empty());
    let remote = set("PIPEWIRE_REMOTE").unwrap_or_else(|| DEFAULT_REMOTE.into());
    let spelled = remote.to_string_lossy();
    if spelled.starts_with(['@', '[', '{']) || spelled.contains(',') {
        return Vec::new();
    }
    let remote = PathBuf::from(&remote);
    if remote.is_absolute() {
        return vec![remote];
    }
    ["PIPEWIRE_RUNTIME_DIR", "XDG_RUNTIME_DIR", "USERPROFILE"]
        .into_iter()
        .find_map(set)
        .into_iter()
        .chain([SYSTEM_RUNTIME_DIR.into()])
        .map(|directory| PathBuf::from(directory).join(&remote))
        .collect()
}

#[cfg(test)]
#[path = "pipewire_watch/tests.rs"]
mod tests;

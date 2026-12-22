//! A stand-in for the PipeWire daemon that answers syncs and nothing else.

#![allow(dead_code)]

use std::io::{ErrorKind, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const PAUSE: Duration = Duration::from_millis(5);
const SYNC: u32 = 2;
const DONE: u32 = 1;
/// A whole message without a body, to an object that is not the core.
const OTHER_EVENT: [u8; 16] = [9, 9, 9, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

#[derive(Default)]
struct Shared {
    ended: AtomicBool,
    frozen: AtomicBool,
    chatter: AtomicBool,
    accepted: AtomicUsize,
    questions: AtomicUsize,
    before_first_sync: Mutex<Vec<Option<usize>>>,
    links: Mutex<Vec<UnixStream>>,
}

/// One run of the daemon. It accepts on a socket somebody else holds, as systemd holds
/// PipeWire's, so what connects between two runs waits for the next one.
pub struct Daemon {
    shared: Arc<Shared>,
    accepting: Option<thread::JoinHandle<()>>,
}

impl Daemon {
    pub fn run(socket: &UnixListener) -> Self {
        Self::with(socket, false)
    }

    pub fn run_frozen(socket: &UnixListener) -> Self {
        Self::with(socket, true)
    }

    fn with(socket: &UnixListener, frozen: bool) -> Self {
        let socket = socket.try_clone().unwrap();
        socket.set_nonblocking(true).unwrap();
        let shared = Arc::new(Shared::default());
        shared.frozen.store(frozen, Ordering::SeqCst);
        let state = Arc::clone(&shared);
        let accepting = thread::spawn(move || {
            while !state.ended.load(Ordering::SeqCst) {
                match socket.accept() {
                    Ok((link, _)) => {
                        link.set_nonblocking(false).unwrap();
                        state.links.lock().unwrap().push(link.try_clone().unwrap());
                        state.before_first_sync.lock().unwrap().push(None);
                        let nth = state.accepted.fetch_add(1, Ordering::SeqCst);
                        let state = Arc::clone(&state);
                        thread::spawn(move || state.answer(nth, link));
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => thread::sleep(PAUSE),
                    Err(error) => panic!("accept: {error}"),
                }
            }
        });
        Self {
            shared,
            accepting: Some(accepting),
        }
    }

    pub fn freeze(&self, frozen: bool) {
        self.shared.frozen.store(frozen, Ordering::SeqCst);
    }

    /// While frozen, keep sending the bytes of an event that is no answer.
    pub fn chatter(&self, chatter: bool) {
        self.shared.chatter.store(chatter, Ordering::SeqCst);
    }

    pub fn accepted(&self) -> usize {
        self.shared.accepted.load(Ordering::SeqCst)
    }

    /// Syncs received, answered or not.
    pub fn questions(&self) -> usize {
        self.shared.questions.load(Ordering::SeqCst)
    }

    /// For each connection, in the order they were accepted, how many messages it sent
    /// before its first sync. This tells clients apart: the engine's watch sends one.
    pub fn before_first_sync(&self) -> Vec<Option<usize>> {
        self.shared.before_first_sync.lock().unwrap().clone()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.shared.ended.store(true, Ordering::SeqCst);
        let ended = self.accepting.take().unwrap().join();
        for link in self.shared.links.lock().unwrap().drain(..) {
            let _ = link.shutdown(Shutdown::Both);
        }
        if !thread::panicking() {
            ended.unwrap();
        }
    }
}

impl Shared {
    fn answer(&self, nth: usize, mut link: UnixStream) {
        let mut header = [0; 16];
        let mut others = 0;
        while link.read_exact(&mut header).is_ok() {
            let word = |at: usize| u32::from_ne_bytes(header[at..at + 4].try_into().unwrap());
            let mut body = vec![0; (word(4) & 0x00ff_ffff) as usize];
            if link.read_exact(&mut body).is_err() {
                return;
            }
            if (word(0), word(4) >> 24) != (0, SYNC) {
                others += 1;
                continue;
            }
            self.before_first_sync.lock().unwrap()[nth].get_or_insert(others);
            self.questions.fetch_add(1, Ordering::SeqCst);
            let mut other = OTHER_EVENT.iter().cycle();
            let mut sent = 0;
            while self.frozen.load(Ordering::SeqCst) || sent % OTHER_EVENT.len() != 0 {
                if self.ended.load(Ordering::SeqCst) {
                    return;
                }
                if self.chatter.load(Ordering::SeqCst) {
                    let _ = link.write_all(&[*other.next().unwrap()]);
                    sent += 1;
                }
                thread::sleep(PAUSE);
            }
            // The event carries the same two integers as the question.
            let mut done = header;
            done[4..8].copy_from_slice(&(DONE << 24 | body.len() as u32).to_ne_bytes());
            done[12..].fill(0);
            if link
                .write_all(&done)
                .and_then(|()| link.write_all(&body))
                .is_err()
            {
                return;
            }
        }
    }
}

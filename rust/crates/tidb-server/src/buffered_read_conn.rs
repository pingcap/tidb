// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/server/internal/util/buffered_read_conn.go` (f611a281c40): the
//! client connection's buffered read side, whose liveness is what the
//! connection's reader has observed.
//!
//! Go reads a `net.Conn` with deadlines. Here every read is one non-blocking
//! attempt ([`ClientStream::read_nonblocking`]), and a wait is a `poll` on
//! the socket and on a wake socket, so a deadline change or [`ReadConnState::close`]
//! wakes a blocked read the way Go's `SetReadDeadline(time.Now())` does,
//! and a TLS read never holds the stream while it waits for the client.
//!
//! Go's deadline is a runtime timer: setting it costs no system call. The
//! wake socket is written only when it changes what a blocked `poll` must
//! do: the reader is waiting and the new deadline ends that wait sooner, or
//! the connection closes. A later or removed deadline leaves the wait alone;
//! the reader recomputes its deadline whenever `poll` returns.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Instant;

use crate::client_socket::ClientSocket;
use crate::mysql_tls::ClientStream;

/// Go `DefaultReaderSize`.
pub(crate) const DEFAULT_READER_SIZE: usize = 16 * 1024;

/// The state Go's `BufferedReadConn` shares between its reader and every
/// other goroutine (the handler, the SQL killer's liveness probe). Go's
/// `AbortReads` has no counterpart: KILL shuts the socket down, which ends
/// every later read for good.
pub(crate) struct ReadConnState {
    /// Go `alive`: -1 before the read loop starts, 1 while it runs, 0 once
    /// the reader saw the connection end or the connection closed.
    alive: AtomicI32,
    /// Go `done`: `Close` has begun.
    done: AtomicBool,
    /// Go `deadline`, under Go's `mu`, with the reader's wait.
    deadline: Mutex<Deadline>,
    /// Wakes a reader blocked in `poll`; a goroutine reader has none.
    wake: Option<UnixStream>,
    /// The reader is a goroutine: it waits on its worker's reactor and is
    /// woken through `interrupt`, not the wake socket.
    goroutine: bool,
    interrupt: tidb_goruntime::notify::Notify,
}

/// Go `deadline`, and the deadline a reader blocked in `poll` waits for.
#[derive(Default)]
struct Deadline {
    deadline: Option<Instant>,
    /// `Some(d)` while the reader is in `poll` with deadline `d`.
    polling: Option<Option<Instant>>,
}

impl Deadline {
    /// Whether the reader's `poll` must return early for `deadline`.
    fn shortens_wait(&self, deadline: Option<Instant>) -> bool {
        match (self.polling, deadline) {
            (Some(None), Some(_)) => true,
            (Some(Some(waiting)), Some(deadline)) => deadline < waiting,
            _ => false,
        }
    }
}

impl ReadConnState {
    fn lock_deadline(&self) -> tidb_goruntime::sync::MutexGuard<'_, Deadline> {
        self.deadline.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `IsAlive`: 1 alive, 0 gone, -1 unknown (the reader never started).
    pub(crate) fn is_alive(&self) -> i32 {
        self.alive.load(Ordering::SeqCst)
    }

    /// Go `Done()`: whether `Close` has begun.
    pub(crate) fn is_done(&self) -> bool {
        self.done.load(Ordering::SeqCst)
    }

    /// Go `readStopped`.
    fn read_stopped(&self) -> io::Result<()> {
        if self.is_done() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "use of closed network connection",
            ));
        }
        Ok(())
    }

    /// Go `SetReadDeadline`: `None` is no deadline; a past one wakes a
    /// blocked read with a timeout.
    pub(crate) fn set_read_deadline(&self, deadline: Option<Instant>) -> io::Result<()> {
        let mut current = self.lock_deadline();
        self.read_stopped()?;
        current.deadline = deadline;
        let wake = current.shortens_wait(deadline);
        drop(current);
        if wake {
            self.poke();
        }
        Ok(())
    }

    /// Go `Close`'s state half: the reader stops, and liveness reads gone.
    pub(crate) fn close(&self) {
        let current = self.lock_deadline();
        if !self.done.swap(true, Ordering::SeqCst) {
            self.alive.store(0, Ordering::SeqCst);
        }
        let wake = current.polling.is_some();
        drop(current);
        if wake {
            self.poke();
        }
    }

    /// Enters the reader's `poll`: the deadline it waits for, recorded so a
    /// change that shortens it (or `close`) pokes the wake socket.
    fn begin_poll(&self) -> io::Result<Option<Instant>> {
        let mut current = self.lock_deadline();
        self.read_stopped()?;
        if let Some(deadline) = current.deadline {
            if Instant::now() >= deadline {
                return Err(deadline_exceeded());
            }
        }
        current.polling = Some(current.deadline);
        Ok(current.deadline)
    }

    fn end_poll(&self) {
        self.lock_deadline().polling = None;
    }

    fn poke(&self) {
        if self.goroutine {
            self.interrupt.notify_one();
            return;
        }
        // Non-blocking: a full wake buffer already has a wakeup pending.
        if let Some(wake) = &self.wake {
            let _ = (&*wake).write(&[1]);
        }
    }

    pub(crate) fn mark_started(&self) {
        let _ = self.alive.compare_exchange(-1, 1, Ordering::SeqCst, Ordering::SeqCst);
    }

    pub(crate) fn mark_gone(&self) {
        self.alive.store(0, Ordering::SeqCst);
    }
}

/// Go `os.ErrDeadlineExceeded` (`i/o timeout`), a timeout as `net.Error`.
fn deadline_exceeded() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")
}

fn is_timeout(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)
}

/// Go `terminalReadErr`: the reader's end, kept for the reads after it.
enum TerminalRead {
    Eof,
    Error(io::ErrorKind, String),
}

impl TerminalRead {
    fn error(&self) -> io::Error {
        match self {
            Self::Eof => io::Error::from(io::ErrorKind::UnexpectedEof),
            Self::Error(kind, message) => io::Error::new(*kind, message.clone()),
        }
    }
}

/// Go `BufferedReadConn`'s read side: a `bufio.Reader` over the
/// connection. Only the connection's reader owns it.
pub(crate) struct BufferedReadConn {
    stream: ClientStream,
    /// TLS was established (before the reader starts): decrypted bytes may
    /// wait in the session with no socket readiness to report them.
    tls: bool,
    /// The socket `poll` waits on (a handle on the stream's socket).
    socket: ClientSocket,
    /// The wake socket a reader on a plain thread polls beside the client's
    /// socket; a goroutine reader is woken through its reactor and has none
    /// (the pair was two descriptors a connection never used).
    wake: Option<UnixStream>,
    buf: Box<[u8]>,
    start: usize,
    end: usize,
    terminal: Option<TerminalRead>,
    state: Arc<ReadConnState>,
}

impl BufferedReadConn {
    /// Go `NewBufferedReadConn`.
    pub(crate) fn new(stream: ClientStream) -> io::Result<Self> {
        let socket = stream.socket_handle()?;
        let goroutine = tidb_goruntime::proc::is_goroutine();
        let (wake, poke) = if goroutine {
            (None, None)
        } else {
            let (wake, poke) = UnixStream::pair()?;
            wake.set_nonblocking(true)?;
            poke.set_nonblocking(true)?;
            (Some(wake), Some(poke))
        };
        Ok(Self {
            tls: stream.is_tls(),
            stream,
            socket,
            wake,
            buf: vec![0; DEFAULT_READER_SIZE].into_boxed_slice(),
            start: 0,
            end: 0,
            terminal: None,
            state: Arc::new(ReadConnState {
                alive: AtomicI32::new(-1),
                done: AtomicBool::new(false),
                deadline: Mutex::new(Deadline::default()),
                wake: poke,
                goroutine,
                interrupt: tidb_goruntime::notify::Notify::new(),
            }),
        })
    }

    /// The state other threads read and signal.
    pub(crate) fn state(&self) -> &Arc<ReadConnState> {
        &self.state
    }

    /// Go `Buffered`.
    pub(crate) fn buffered(&self) -> usize {
        self.end - self.start
    }

    /// Go `Size`.
    pub(crate) fn size(&self) -> usize {
        self.buf.len()
    }

    /// Go `Peek`: the next `n` bytes, left for the decoder.
    pub(crate) fn peek(&mut self, n: usize) -> io::Result<&[u8]> {
        self.state.read_stopped()?;
        let n = n.min(self.size());
        while self.buffered() < n {
            if let Some(terminal) = &self.terminal {
                return Err(terminal.error());
            }
            if self.size() - self.start < n {
                self.buf.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
            }
            self.fill()?;
        }
        Ok(&self.buf[self.start..self.start + n])
    }

    /// One transport read into the buffer's free tail, waiting while the
    /// client sends nothing; observes the connection's end.
    fn fill(&mut self) -> io::Result<()> {
        let result = loop {
            self.state.read_stopped()?;
            // Go `netFD.Read` on a goroutine: the deadline first, then reads
            // only as the netpoller reports the socket readable (a short read
            // clears the readiness: `Fd::wait_read`). A TLS session may hold
            // decrypted bytes the socket cannot report, so it reads first.
            let speculative = !self.state.goroutine || self.tls;
            if speculative {
                match self.stream.read_nonblocking(&mut self.buf[self.end..]) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    result => break result,
                }
            }
            if self.state.goroutine {
                // Go's netpoller: the goroutine waits on its worker's
                // reactor. A poke or the old deadline's timer ends the wait;
                // the loop then rereads the deadline.
                let deadline = match self.state.begin_poll() {
                    Ok(deadline) => deadline,
                    Err(error) => break Err(error),
                };
                let (stream, buf) = (&self.stream, &mut self.buf[self.end..]);
                let len = buf.len();
                let waited = self.socket.wait_readable(deadline, &self.state.interrupt, len, || stream.read_nonblocking(buf));
                self.state.end_poll();
                match waited {
                    Err(error) if matches!(error.kind(), io::ErrorKind::Interrupted | io::ErrorKind::TimedOut) => {}
                    result => break result,
                }
                continue;
            }
            if let Err(error) = self.wait_readable() {
                break Err(error);
            }
        };
        match result {
            Ok(0) => {
                // Go `observeReadError(io.EOF)`.
                self.terminal = Some(TerminalRead::Eof);
                self.state.mark_gone();
                Ok(())
            }
            Ok(read) => {
                self.end += read;
                Ok(())
            }
            Err(error) => {
                // Go `observeReadError`: a timeout is not the connection's end.
                if !is_timeout(&error) {
                    self.terminal = Some(TerminalRead::Error(error.kind(), error.to_string()));
                    self.state.mark_gone();
                }
                Err(error)
            }
        }
    }

    /// Waits until the socket is readable, the deadline passes (a timeout)
    /// or another thread pokes the wake socket.
    fn wait_readable(&mut self) -> io::Result<()> {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let timeout = self.state.begin_poll()?.map(|deadline| {
            let left = deadline.saturating_duration_since(Instant::now());
            Timespec {
                tv_sec: left.as_secs() as _,
                tv_nsec: left.subsec_nanos() as _,
            }
        });
        let wake = self.wake.as_ref().expect("a reader on a plain thread has a wake socket");
        let mut fds = [
            PollFd::new(&self.socket, PollFlags::IN),
            PollFd::new(wake, PollFlags::IN),
        ];
        let polled = poll(&mut fds, timeout.as_ref());
        self.state.end_poll();
        match polled {
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
        if !fds[1].revents().is_empty() {
            let mut drain = [0_u8; 64];
            while matches!((&*wake).read(&mut drain), Ok(read) if read > 0) {}
        }
        Ok(())
    }
}

impl Read for BufferedReadConn {
    /// Go `Read`.
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        self.state.read_stopped()?;
        if data.is_empty() {
            return Ok(0);
        }
        if self.buffered() == 0 {
            match &self.terminal {
                Some(TerminalRead::Eof) => return Ok(0),
                Some(terminal) => return Err(terminal.error()),
                None => {}
            }
            self.start = 0;
            self.end = 0;
            self.fill()?;
            if self.buffered() == 0 {
                return Ok(0);
            }
        }
        let read = data.len().min(self.buffered());
        data[..read].copy_from_slice(&self.buf[self.start..self.start + read]);
        self.start += read;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Read};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use super::BufferedReadConn;
    use crate::mysql_tls::ClientStream;

    fn connection() -> (BufferedReadConn, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (BufferedReadConn::new(ClientStream::plain(server)).unwrap(), client)
    }

    /// A goroutine's reader waits on its worker's reactor and is woken
    /// through it: it opens no wake socket pair (two descriptors for every
    /// client connection), where a plain thread's reader polls one.
    #[test]
    fn a_goroutine_reader_opens_no_wake_socket() {
        let (plain, _client) = connection();
        assert!(plain.wake.is_some() && plain.state.wake.is_some());
        let wakes = tidb_goruntime::proc::spawn(1 << 20, || {
            let (conn, _client) = connection();
            (conn.wake.is_some(), conn.state.wake.is_some())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(wakes, (false, false));
    }

    fn pending_wakes(conn: &BufferedReadConn) -> usize {
        let mut drain = [0_u8; 64];
        match conn.wake.as_ref().expect("a plain thread's reader").read(&mut drain) {
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => 0,
            Err(error) => panic!("{error}"),
        }
    }

    /// Go's `SetReadDeadline` is a timer update: with no reader waiting, a
    /// deadline change writes nothing to the wake socket.
    #[test]
    fn deadline_changes_without_a_waiting_reader_do_not_wake() {
        let (conn, _client) = connection();
        let state = conn.state().clone();
        state.set_read_deadline(Some(Instant::now())).unwrap();
        state.set_read_deadline(None).unwrap();
        state.set_read_deadline(Some(Instant::now() + Duration::from_secs(60))).unwrap();
        state.set_read_deadline(None).unwrap();
        assert_eq!(pending_wakes(&conn), 0);
    }

    fn eventually_polling(state: &super::ReadConnState) {
        let start = Instant::now();
        while state.lock_deadline().polling.is_none() {
            assert!(start.elapsed() < Duration::from_secs(10), "reader never waited");
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
    }

    /// Go `SetReadDeadline(time.Now())` wakes a blocked read with a timeout.
    #[test]
    fn an_expired_deadline_wakes_a_blocked_read() {
        let (mut conn, _client) = connection();
        let state = conn.state().clone();
        state.set_read_deadline(Some(Instant::now() + Duration::from_secs(60))).unwrap();
        let reader = std::thread::spawn(move || conn.peek(1).map(|_| ()).unwrap_err().kind());
        eventually_polling(&state);
        let woken = Instant::now();
        state.set_read_deadline(Some(Instant::now())).unwrap();
        assert_eq!(reader.join().unwrap(), io::ErrorKind::TimedOut);
        assert!(woken.elapsed() < Duration::from_secs(30), "the read waited out its old deadline");
    }

    /// A later deadline lets the blocked read keep waiting; data still ends it.
    #[test]
    fn a_later_deadline_keeps_the_blocked_read_waiting() {
        let (mut conn, mut client) = connection();
        let state = conn.state().clone();
        state.set_read_deadline(Some(Instant::now() + Duration::from_millis(200))).unwrap();
        let reader = std::thread::spawn(move || conn.peek(1).map(<[u8]>::to_vec));
        eventually_polling(&state);
        state.set_read_deadline(Some(Instant::now() + Duration::from_secs(60))).unwrap();
        tidb_goruntime::proc::sleep(Duration::from_millis(400));
        std::io::Write::write_all(&mut client, b"x").unwrap();
        assert_eq!(reader.join().unwrap().unwrap(), b"x");
    }

    /// On a goroutine the reader waits on its worker's reactor: an expired
    /// deadline, a later one and close behave as on a thread, and a
    /// deadline change with no waiting reader pokes nothing.
    #[test]
    fn a_goroutine_reader_honours_deadlines_and_close() {
        let (expired, extended, closed) = tidb_goruntime::proc::spawn(1 << 20, || {
            // An expired deadline ends the wait at once.
            let (mut conn, _client) = connection();
            let state = conn.state().clone();
            state.set_read_deadline(Some(Instant::now() + Duration::from_secs(60))).unwrap();
            let reader = tidb_goruntime::proc::spawn_local(1 << 20, move || conn.peek(1).map(|_| ()).unwrap_err().kind()).unwrap();
            eventually_polling_on_goroutine(&state);
            let woken = Instant::now();
            state.set_read_deadline(Some(Instant::now())).unwrap();
            let expired = (reader.join().unwrap(), woken.elapsed() < Duration::from_secs(30));
            // A later deadline keeps it waiting until data comes.
            let (mut conn, mut client) = connection();
            let state = conn.state().clone();
            state.set_read_deadline(Some(Instant::now() + Duration::from_millis(50))).unwrap();
            let reader = tidb_goruntime::proc::spawn_local(1 << 20, move || conn.peek(1).map(<[u8]>::to_vec)).unwrap();
            eventually_polling_on_goroutine(&state);
            state.set_read_deadline(Some(Instant::now() + Duration::from_secs(60))).unwrap();
            tidb_goruntime::proc::sleep(Duration::from_millis(150));
            std::io::Write::write_all(&mut client, b"x").unwrap();
            let extended = reader.join().unwrap().unwrap();
            // Close ends it.
            let (mut conn, _client) = connection();
            let state = conn.state().clone();
            let reader = tidb_goruntime::proc::spawn_local(1 << 20, move || conn.peek(1).map(|_| ()).unwrap_err().kind()).unwrap();
            eventually_polling_on_goroutine(&state);
            state.close();
            (expired, extended, reader.join().unwrap())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(expired, (io::ErrorKind::TimedOut, true));
        assert_eq!(extended, b"x");
        assert_eq!(closed, io::ErrorKind::NotConnected);
    }

    /// Go `netFD.Read` checks the deadline before it reads: on a goroutine an
    /// expired deadline times the read out even with bytes waiting, and the
    /// bytes stay for the next read.
    #[test]
    fn a_goroutine_read_checks_the_deadline_before_reading() {
        let (timed_out, then) = tidb_goruntime::proc::spawn(1 << 20, || {
            let (mut conn, mut client) = connection();
            std::io::Write::write_all(&mut client, b"x").unwrap();
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
            let state = conn.state().clone();
            state.set_read_deadline(Some(Instant::now())).unwrap();
            let timed_out = conn.peek(1).map(|_| ()).unwrap_err().kind();
            state.set_read_deadline(None).unwrap();
            (timed_out, conn.peek(1).unwrap().to_vec())
        })
        .unwrap()
        .join()
        .unwrap();
        assert_eq!(timed_out, io::ErrorKind::TimedOut);
        assert_eq!(then, b"x");
    }

    fn eventually_polling_on_goroutine(state: &super::ReadConnState) {
        let start = Instant::now();
        while state.lock_deadline().polling.is_none() {
            assert!(start.elapsed() < Duration::from_secs(10), "reader never waited");
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
    }

    /// Go `Close` ends a blocked read.
    #[test]
    fn close_wakes_a_blocked_read() {
        let (mut conn, _client) = connection();
        let state = conn.state().clone();
        let reader = std::thread::spawn(move || conn.peek(1).map(|_| ()).unwrap_err().kind());
        eventually_polling(&state);
        state.close();
        assert_eq!(reader.join().unwrap(), io::ErrorKind::NotConnected);
    }
}

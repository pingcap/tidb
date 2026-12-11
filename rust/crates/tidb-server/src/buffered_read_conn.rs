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
//! client connection's buffered read side, whose liveness is what its reads
//! and the liveness probe's read-ahead have observed.
//!
//! Go reads a `net.Conn` with deadlines. Here every read is one non-blocking
//! attempt ([`ClientStream::read_nonblocking`]), and a wait is a `poll` on
//! the socket and on a wake socket, so a deadline change or [`ReadConnState::close`]
//! wakes a blocked read the way Go's `SetReadDeadline(time.Now())` does,
//! and a TLS read never holds the stream while it waits for the client.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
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
    /// Go `alive`: -1 before the handshake ends, 1 after, 0 once a read saw
    /// the connection end or the connection closed.
    alive: AtomicI32,
    /// Go `done`: `Close` has begun.
    done: AtomicBool,
    /// Go `deadline`, under Go's `mu`, with whether the reader waits on it.
    deadline: Mutex<DeadlineState>,
    /// Wakes a reader blocked in `poll`.
    wake: UnixStream,
}

impl ReadConnState {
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
    ///
    /// The reader is woken only when it waits and the deadline changed: the
    /// connection sets the deadline several times per command, mostly from
    /// the reader itself, and each wakeup is a write to the wake socket.
    pub(crate) fn set_read_deadline(&self, deadline: Option<Instant>) -> io::Result<()> {
        let mut current = self.deadline.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.read_stopped()?;
        let wake = current.reader_waiting && current.deadline != deadline;
        current.deadline = deadline;
        drop(current);
        if wake {
            self.poke();
        }
        Ok(())
    }

    /// Go `Close`'s state half: the reader stops, and liveness reads gone.
    pub(crate) fn close(&self) {
        let _guard = self.deadline.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.done.swap(true, Ordering::SeqCst) {
            self.alive.store(0, Ordering::SeqCst);
        }
        self.poke();
    }

    /// The deadline a wait starts from; the reader counts as waiting until
    /// [`Self::end_wait`].
    fn begin_wait(&self) -> Option<Instant> {
        let mut state = self
            .deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.reader_waiting = true;
        state.deadline
    }

    fn end_wait(&self) {
        self.deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reader_waiting = false;
    }

    fn poke(&self) {
        // Non-blocking: a full wake buffer already has a wakeup pending.
        let _ = (&self.wake).write(&[1]);
    }

    pub(crate) fn mark_started(&self) {
        let _ = self.alive.compare_exchange(-1, 1, Ordering::SeqCst, Ordering::SeqCst);
    }

    pub(crate) fn mark_gone(&self) {
        self.alive.store(0, Ordering::SeqCst);
    }
}

/// The read deadline and whether the reader is in `poll` with a timeout
/// computed from it.
#[derive(Default)]
struct DeadlineState {
    deadline: Option<Instant>,
    /// Set (under the lock) when the reader reads the deadline for a wait,
    /// cleared when that wait ends. A reader not waiting reads the deadline
    /// afresh before its next wait, so only a waiting one needs waking.
    reader_waiting: bool,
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
/// connection. The connection's thread reads it, and a running
/// statement's liveness probe reads ahead in it.
pub(crate) struct BufferedReadConn {
    stream: ClientStream,
    /// The socket `poll` waits on (a handle on the stream's socket).
    socket: ClientSocket,
    wake: UnixStream,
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
        let (wake, poke) = UnixStream::pair()?;
        wake.set_nonblocking(true)?;
        poke.set_nonblocking(true)?;
        Ok(Self {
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
                deadline: Mutex::new(DeadlineState::default()),
                wake: poke,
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
    #[cfg(test)]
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
            match self.stream.read_nonblocking(&mut self.buf[self.end..]) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => break result,
            }
            if let Err(error) = self.wait_readable() {
                break Err(error);
            }
        };
        self.observe(result)
    }

    /// Go `waitForReadRequest`'s prefetch while no packet is requested, one
    /// pass that does not wait: what the socket already holds (decrypted,
    /// for TLS) moves into the buffer behind the bytes the decoder has not
    /// taken, so the client's end behind pending input is observed and that
    /// input stays for the decoder. As in Go, a full buffer stops it. It
    /// runs on the probe's thread and never waits: a stream another handle
    /// holds (a writer blocked on the client) is left unread.
    pub(crate) fn read_ahead(&mut self) {
        while self.terminal.is_none() && !self.state.is_done() {
            if self.end == self.size() {
                if self.start == 0 {
                    return;
                }
                self.buf.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
            }
            let Some(result) = self.stream.try_read_nonblocking(&mut self.buf[self.end..]) else {
                return;
            };
            match result {
                Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => {
                    return;
                }
                result => {
                    if self.observe(result).is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Takes one transport read's result into the buffer, or records the
    /// connection's end.
    fn observe(&mut self, result: io::Result<usize>) -> io::Result<()> {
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
        let result = self.wait_readable_once();
        self.state.end_wait();
        result
    }

    fn wait_readable_once(&mut self) -> io::Result<()> {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let timeout = match self.state.begin_wait() {
            None => None,
            Some(deadline) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(deadline_exceeded());
                }
                let left = deadline - now;
                Some(Timespec {
                    tv_sec: left.as_secs() as _,
                    tv_nsec: left.subsec_nanos() as _,
                })
            }
        };
        let mut fds = [
            PollFd::new(&self.socket, PollFlags::IN),
            PollFd::new(&self.wake, PollFlags::IN),
        ];
        match poll(&mut fds, timeout.as_ref()) {
            Ok(_) | Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(error.into()),
        }
        if !fds[1].revents().is_empty() {
            let mut drain = [0_u8; 64];
            while matches!((&self.wake).read(&mut drain), Ok(read) if read > 0) {}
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
    use std::sync::{mpsc, Arc};
    use std::time::{Duration, Instant};

    use super::{BufferedReadConn, ReadConnState};
    use crate::mysql_tls::ClientStream;

    fn connection() -> (BufferedReadConn, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (
            BufferedReadConn::new(ClientStream::plain(server)).unwrap(),
            client,
        )
    }

    fn reader_waiting(state: &ReadConnState) -> bool {
        state.deadline.lock().unwrap().reader_waiting
    }

    /// The deadline changes a command makes while no read waits leave no
    /// wakeup behind: the next read reads the deadline afresh.
    #[test]
    fn deadline_changes_without_a_waiting_read_write_no_wakeup() {
        let (mut conn, _client) = connection();
        let state = Arc::clone(conn.state());
        state.set_read_deadline(Some(Instant::now())).unwrap();
        state.set_read_deadline(None).unwrap();
        state
            .set_read_deadline(Some(Instant::now() + Duration::from_secs(60)))
            .unwrap();
        let mut byte = [0_u8; 1];
        let pending = (&conn.wake).read(&mut byte);
        assert!(
            matches!(&pending, Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "a deadline change woke a reader that was not waiting: {pending:?}"
        );
        // A read that starts afterwards still honors the deadline it finds.
        state.set_read_deadline(Some(Instant::now())).unwrap();
        let error = conn.peek(1).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    }

    fn wake_bytes(conn: &BufferedReadConn) -> usize {
        let mut drain = [0_u8; 64];
        let mut total = 0;
        loop {
            match (&conn.wake).read(&mut drain) {
                Ok(0) => return total,
                Ok(read) => total += read,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return total,
                Err(error) => panic!("{error}"),
            }
        }
    }

    /// A past deadline set while a read waits wakes it with a timeout (Go
    /// `SetReadDeadline(time.Now())`), and setting the same deadline again
    /// does not.
    #[test]
    fn a_deadline_set_while_a_read_waits_wakes_it() {
        let (mut conn, _client) = connection();
        let state = Arc::clone(conn.state());

        // While a read waits, the first setting of a deadline writes one
        // wake byte and setting the same deadline again writes none. The
        // test holds the waiting state itself so the wake socket is not
        // drained under it.
        let deadline = Some(Instant::now());
        assert_eq!(state.begin_wait(), None);
        state.set_read_deadline(deadline).unwrap();
        assert_eq!(wake_bytes(&conn), 1, "the changed deadline wakes the read");
        state.set_read_deadline(deadline).unwrap();
        assert_eq!(
            wake_bytes(&conn),
            0,
            "the same deadline again woke the read"
        );
        state.end_wait();
        state.set_read_deadline(None).unwrap();
        assert_eq!(wake_bytes(&conn), 0);

        // A real waiting read is woken and times out.
        let (done, finished) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let kind = conn.peek(1).unwrap_err().kind();
            done.send(kind).unwrap();
            conn
        });
        let started = Instant::now();
        while !reader_waiting(&state) {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "the read never waited"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let deadline = Some(Instant::now());
        state.set_read_deadline(deadline).unwrap();
        state.set_read_deadline(deadline).unwrap();
        let kind = finished
            .recv_timeout(Duration::from_secs(5))
            .expect("the deadline change did not wake the waiting read");
        assert_eq!(kind, io::ErrorKind::TimedOut);
        let conn = reader.join().unwrap();
        assert!(
            !reader_waiting(&state),
            "the finished read still counts as waiting"
        );
        // The woken read drained its wakeup; the repeated setting left none.
        assert_eq!(wake_bytes(&conn), 0);
    }
}

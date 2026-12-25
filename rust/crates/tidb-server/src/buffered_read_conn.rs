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
//! client connection's buffered read side.
//!
//! Go reads a `net.Conn` with deadlines. Here every read is one non-blocking
//! attempt ([`ClientStream::read_nonblocking`]), and the wait for the client
//! is the netpoller's on a goroutine and a `poll` on a plain thread, so a TLS
//! read never holds the stream while it waits.
//!
//! Go keeps a reader goroutine on every connection, which reads ahead while
//! a statement runs so that the statement's liveness probe learns of the
//! client's end. The probe looks at most once a second, so here it reads
//! ahead itself ([`ConnLiveness::is_alive`]): it sees what Go's reader would
//! have seen by then, and a command costs no handover between goroutines.

use std::io::{self, Read};
use std::sync::{Arc, TryLockError, Weak};
use std::time::Instant;
use tidb_goruntime::sync::{Mutex, MutexGuard};

use crate::client_socket::ClientSocket;
use crate::mysql_tls::ClientStream;

/// Go `DefaultReaderSize`.
const DEFAULT_READER_SIZE: usize = 16 * 1024;

/// Go `os.ErrDeadlineExceeded` (`i/o timeout`), a timeout as `net.Error`.
fn deadline_exceeded() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")
}

/// Go `terminalReadErr`: the connection's end, kept for the reads after it.
enum TerminalRead {
    Eof,
    Error(io::ErrorKind, String),
}

/// Go `BufferedReadConn`'s read side: a `bufio.Reader` over the connection.
pub(crate) struct BufferedReadConn {
    stream: ClientStream,
    /// TLS was established (before the first read): decrypted bytes may wait
    /// in the session with no socket readiness to report them.
    tls: bool,
    /// The socket a read waits on (a handle on the stream's socket).
    socket: ClientSocket,
    buf: Box<[u8]>,
    start: usize,
    end: usize,
    terminal: Option<TerminalRead>,
    /// Go `deadline`.
    deadline: Option<Instant>,
}

impl BufferedReadConn {
    /// Go `NewBufferedReadConn`.
    pub(crate) fn new(stream: ClientStream) -> io::Result<Self> {
        Ok(Self {
            tls: stream.is_tls(),
            socket: stream.socket_handle()?,
            stream,
            buf: vec![0; DEFAULT_READER_SIZE].into_boxed_slice(),
            start: 0,
            end: 0,
            terminal: None,
            deadline: None,
        })
    }

    /// Go `SetReadDeadline`: `None` is no deadline.
    pub(crate) fn set_read_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    /// Reads what the client has already sent into the buffer's free space,
    /// waiting for nothing: the client's end is seen behind pending input,
    /// which stays for the decoder. As in Go, a full buffer hides the end
    /// until the decoder takes some of it.
    fn read_ahead(&mut self) {
        if self.start > 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        while self.terminal.is_none() && self.end < self.buf.len() {
            let read = self.stream.probe_read(&mut self.buf[self.end..]);
            if matches!(&read, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                return;
            }
            let _ = self.observe(read);
        }
    }

    /// One transport read into the empty buffer, waiting while the client
    /// sends nothing.
    fn fill(&mut self) -> io::Result<()> {
        self.start = 0;
        self.end = 0;
        let read = self.wait_and_read();
        self.observe(read)
    }

    fn wait_and_read(&mut self) -> io::Result<usize> {
        // Go `netFD.Read`: the deadline first, then reads only as the
        // netpoller reports the socket readable (a short read clears the
        // readiness: `Fd::wait_read`). A TLS session may hold decrypted
        // bytes the socket cannot report, so it reads first.
        if self.deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(deadline_exceeded());
        }
        let goroutine = tidb_goruntime::proc::is_goroutine();
        let (stream, buf) = (&self.stream, &mut self.buf[..]);
        if self.tls || !goroutine {
            match stream.read_nonblocking(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                read => return read,
            }
        }
        if goroutine {
            let len = buf.len();
            return self.socket.wait_readable(self.deadline, len, || stream.read_nonblocking(buf)).map_err(|error| {
                if error.kind() == io::ErrorKind::TimedOut { deadline_exceeded() } else { error }
            });
        }
        loop {
            poll_readable(&self.socket, self.deadline)?;
            match stream.read_nonblocking(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                read => return read,
            }
        }
    }

    /// Go `observeReadError`: keeps the bytes read, or the connection's end
    /// (a timeout is not one).
    fn observe(&mut self, read: io::Result<usize>) -> io::Result<()> {
        match read {
            Ok(0) => self.terminal = Some(TerminalRead::Eof),
            Ok(read) => self.end += read,
            Err(error) => {
                if error.kind() != io::ErrorKind::TimedOut {
                    self.terminal = Some(TerminalRead::Error(error.kind(), error.to_string()));
                }
                return Err(error);
            }
        }
        Ok(())
    }
}

/// On a plain thread: waits until the socket is readable or the deadline
/// passes (a timeout).
fn poll_readable(socket: &ClientSocket, deadline: Option<Instant>) -> io::Result<()> {
    use rustix::event::{poll, PollFd, PollFlags, Timespec};
    let timeout = match deadline.map(|deadline| deadline.saturating_duration_since(Instant::now())) {
        Some(left) if left.is_zero() => return Err(deadline_exceeded()),
        left => left.map(|left| Timespec { tv_sec: left.as_secs() as _, tv_nsec: left.subsec_nanos() as _ }),
    };
    match poll(&mut [PollFd::new(socket, PollFlags::IN)], timeout.as_ref()) {
        Ok(_) | Err(rustix::io::Errno::INTR) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

impl Read for BufferedReadConn {
    /// Go `Read`.
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        if self.start == self.end {
            if self.terminal.is_none() {
                self.fill()?;
            }
            match &self.terminal {
                Some(TerminalRead::Eof) => return Ok(0),
                Some(TerminalRead::Error(kind, message)) => return Err(io::Error::new(*kind, message.clone())),
                None => {}
            }
        }
        let read = data.len().min(self.end - self.start);
        data[..read].copy_from_slice(&self.buf[self.start..self.start + read]);
        self.start += read;
        Ok(read)
    }
}

/// The connection as its decoder and its liveness probe share it.
#[derive(Clone)]
pub(crate) struct SharedReadConn(Arc<Mutex<BufferedReadConn>>);

impl SharedReadConn {
    pub(crate) fn new(conn: BufferedReadConn) -> Self {
        Self(Arc::new(Mutex::new(conn)))
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, BufferedReadConn> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The probe a statement's SQL killer asks.
    pub(crate) fn liveness(&self) -> ConnLiveness {
        ConnLiveness(Arc::downgrade(&self.0))
    }
}

impl Read for SharedReadConn {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        self.lock().read(data)
    }
}

/// Go `BufferedReadConn.IsAlive`. It does not keep a closed connection's
/// socket open.
pub(crate) struct ConnLiveness(Weak<Mutex<BufferedReadConn>>);

impl ConnLiveness {
    /// Whether the client is still there, by what it has sent until now.
    pub(crate) fn is_alive(&self) -> bool {
        let Some(conn) = self.0.upgrade() else {
            return false;
        };
        let mut conn = match conn.try_lock() {
            Ok(conn) => conn,
            Err(TryLockError::Poisoned(conn)) => conn.into_inner(),
            // The handler is reading the connection: it sees the end itself.
            Err(TryLockError::WouldBlock) => return true,
        };
        conn.read_ahead();
        conn.terminal.is_none()
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use super::{BufferedReadConn, SharedReadConn, DEFAULT_READER_SIZE};
    use crate::mysql_tls::ClientStream;

    include!("blocked_writer_test.rs");

    fn connection() -> (BufferedReadConn, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (BufferedReadConn::new(ClientStream::plain(server)).unwrap(), client)
    }

    /// Runs `body` on a plain thread and on a goroutine: one waits in
    /// `poll`, the other in the netpoller.
    fn on_both(body: fn()) {
        body();
        tidb_goruntime::proc::spawn(1 << 20, body).unwrap().join().unwrap();
    }

    fn eventually(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
    }

    /// A read waits until its deadline and times out; the connection is
    /// still there, and the next read takes what the client sends.
    #[test]
    fn a_read_times_out_at_its_deadline_and_the_next_one_reads() {
        on_both(|| {
            let (mut conn, mut client) = connection();
            let started = Instant::now();
            conn.set_read_deadline(Some(started + Duration::from_millis(50)));
            assert_eq!(conn.read(&mut [0; 4]).unwrap_err().kind(), io::ErrorKind::TimedOut);
            assert!(started.elapsed() >= Duration::from_millis(50));
            conn.set_read_deadline(Some(Instant::now() + Duration::from_secs(60)));
            client.write_all(b"x").unwrap();
            let mut data = [0; 4];
            assert_eq!(conn.read(&mut data).unwrap(), 1);
            assert_eq!(data[0], b'x');
        });
    }

    /// Go `netFD.Read` checks the deadline before it reads: an expired one
    /// times the read out even with bytes waiting, which stay for the next.
    #[test]
    fn a_read_checks_the_deadline_before_reading() {
        on_both(|| {
            let (mut conn, mut client) = connection();
            client.write_all(b"x").unwrap();
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
            conn.set_read_deadline(Some(Instant::now()));
            assert_eq!(conn.read(&mut [0; 4]).unwrap_err().kind(), io::ErrorKind::TimedOut);
            conn.set_read_deadline(None);
            assert_eq!(conn.read(&mut [0; 4]).unwrap(), 1);
        });
    }

    /// The probe reads ahead and keeps what it read, in order, for the
    /// decoder; a full buffer hides the end behind it until some is taken.
    #[test]
    fn the_probe_keeps_pending_input_and_sees_the_end_behind_it() {
        on_both(|| {
            let (conn, mut client) = connection();
            let mut conn = SharedReadConn::new(conn);
            let liveness = conn.liveness();
            assert!(liveness.is_alive(), "a quiet client is alive");
            let sent: Vec<u8> = (0..DEFAULT_READER_SIZE + 100).map(|i| (i % 251) as u8).collect();
            client.write_all(&sent).unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            eventually("the probe never filled the buffer", || {
                assert!(liveness.is_alive(), "the end is behind a full buffer");
                conn.lock().end == DEFAULT_READER_SIZE
            });
            let mut received = vec![0; 200];
            conn.read_exact(&mut received).unwrap();
            eventually("the probe never saw the end", || !liveness.is_alive());
            conn.read_to_end(&mut received).unwrap();
            assert_eq!(received, sent);
        });
    }

    /// A probe asked while the handler waits for the client's next bytes
    /// neither waits for it nor takes the connection for gone.
    #[test]
    fn a_probe_during_a_read_does_not_wait() {
        let (conn, mut client) = connection();
        let mut conn = SharedReadConn::new(conn);
        let liveness = conn.liveness();
        let reader = std::thread::spawn({
            let mut conn = conn.clone();
            move || conn.read(&mut [0; 4]).unwrap()
        });
        eventually("the read never started", || conn.0.try_lock().is_err());
        assert!(liveness.is_alive());
        client.write_all(b"xy").unwrap();
        assert_eq!(reader.join().unwrap(), 2);
        drop(client);
        assert_eq!(conn.read(&mut [0; 4]).unwrap(), 0);
        assert!(!liveness.is_alive());
    }
}

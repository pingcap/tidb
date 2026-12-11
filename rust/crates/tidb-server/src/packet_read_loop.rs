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

//! Go `pkg/server/internal/packetio` (f611a281c40), the read half after the
//! handshake, without Go's reader goroutine (`reader.go` `StartReadLoop`).
//!
//! Go hands every packet read to one reader goroutine, which between
//! requests -- while a statement runs -- reads ahead into the buffer, so the
//! client's end of stream (or a TLS `close_notify`) is seen and the
//! statement's liveness probe reports the connection gone. A goroutine costs
//! Go nothing; here it would be an OS thread for each connection and two
//! kernel wake-ups for each command (the request and its result).
//!
//! So the connection's own thread decodes the packets it asks for, as Go's
//! `PacketIO.readPacket` does before `StartReadLoop`, and the read-ahead runs
//! when a statement asks whether the client is still there
//! ([`ConnAliveProbe::is_alive`], Go `BufferedReadConn.IsAlive`): one pass
//! of `waitForReadRequest`'s prefetch that does not wait. It moves what the
//! socket already holds into the buffer -- decrypting TLS records, so a
//! `close_notify` is seen where a raw-socket peek sees only pending bytes --
//! and observes the end behind it. Between statements nothing reads ahead,
//! and nothing asks.

use std::io::{self, Read};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError, Weak};
use std::time::{Duration, Instant};

use tidb_protocol::{CompressionAlgorithm, PacketError, PacketIoReader};

use crate::buffered_read_conn::{BufferedReadConn, ReadConnState};
use crate::mysql_tls::ClientStream;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The decoder's input: the buffered connection the liveness probe also
/// reads ahead into.
pub(crate) struct SharedReadConn(Arc<Mutex<BufferedReadConn>>);

impl Read for SharedReadConn {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        lock(&self.0).read(data)
    }
}

type PacketReadResult = Result<Vec<u8>, PacketError>;

/// Go `PacketIO`'s read half: the connection's thread decodes each packet
/// it reads, under the read timeout of the command it waits for.
pub(crate) struct PacketIo {
    decoder: PacketIoReader<SharedReadConn>,
    conn: Arc<Mutex<BufferedReadConn>>,
    read_timeout: Option<Duration>,
    state: Arc<ReadConnState>,
}

impl PacketIo {
    /// Go `packetio.New` over a `BufferedReadConn`, at the point Go calls
    /// `StartReadLoop`: the handshake is done.
    pub(crate) fn start(stream: ClientStream, compression: CompressionAlgorithm) -> io::Result<Self> {
        let conn = BufferedReadConn::new(stream)?;
        let state = Arc::clone(conn.state());
        let conn = Arc::new(Mutex::new(conn));
        let decoder = PacketIoReader::new(SharedReadConn(Arc::clone(&conn)), compression)
            .map_err(|error| io::Error::other(error.to_string()))?;
        // Go `runReadLoop`: handshake deadlines must not apply while the
        // handler executes SQL.
        let _ = state.set_read_deadline(None);
        state.mark_started();
        Ok(Self {
            decoder,
            conn,
            read_timeout: None,
            state,
        })
    }

    /// The probe SQLKiller checkpoints ask on any thread (Go `IsAlive`).
    pub(crate) fn alive_probe(&self) -> ConnAliveProbe {
        ConnAliveProbe {
            conn: Arc::downgrade(&self.conn),
            state: Arc::clone(&self.state),
        }
    }

    /// Go `PacketIO.readPacket` under `handleReadRequest`'s deadlines: every
    /// packet read waits at most the read timeout, and none stays armed
    /// while the command it carries runs.
    pub(crate) fn read_packet(&mut self) -> PacketReadResult {
        let result = match self.read_timeout {
            // Go `readOnePacket`'s `SetReadDeadline(now + readTimeout)`.
            Some(timeout) => self
                .state
                .set_read_deadline(Some(Instant::now() + timeout))
                .map_err(PacketError::Io),
            None => Ok(()),
        }
        .and_then(|()| self.decoder.read_packet());
        // Never leave wait_timeout armed during query execution.
        let cleared = self.state.set_read_deadline(None);
        match (result, cleared) {
            (Ok(_), Err(error)) => Err(PacketError::Io(error)),
            (result, _) => result,
        }
    }

    /// Go `SetReadTimeout`: every packet read waits at most `timeout`.
    pub(crate) fn set_read_timeout(&mut self, timeout: Option<Duration>) {
        self.read_timeout = timeout;
    }

    pub(crate) fn sequence(&self) -> u8 {
        self.decoder.sequence()
    }

    pub(crate) fn set_sequence(&mut self, sequence: u8) {
        self.decoder.set_sequence(sequence);
    }

    pub(crate) fn compressed_sequence(&self) -> Option<u8> {
        self.decoder.compressed_sequence()
    }

    pub(crate) fn set_compressed_sequence(&mut self, sequence: u8) {
        self.decoder.set_compressed_sequence(sequence);
    }

    pub(crate) fn set_max_allowed_packet(&mut self, max_allowed_packet: usize) {
        self.decoder.set_max_allowed_packet(max_allowed_packet);
    }
}

impl Drop for PacketIo {
    /// Go `BufferedReadConn.Close`'s state half: a probe asked afterwards
    /// reads the connection gone.
    fn drop(&mut self) {
        self.state.close();
    }
}

/// Go `BufferedReadConn.IsAlive`, asked from SQLKiller checkpoints on any
/// thread while a statement runs. It holds the connection weakly: a probe a
/// statement still holds never keeps the socket open.
pub(crate) struct ConnAliveProbe {
    conn: Weak<Mutex<BufferedReadConn>>,
    state: Arc<ReadConnState>,
}

impl ConnAliveProbe {
    /// 1 alive, 0 gone. First reads ahead what the client already sent
    /// (Go `waitForReadRequest`'s prefetch, once, without waiting). As Go's
    /// `IsAlive` only `TryLock`s, a probe that meets a packet read in
    /// progress -- a statement reading its client, as `LOAD DATA LOCAL`
    /// does -- reads nothing and answers what was seen last. So does one
    /// that meets the stream held by a writer blocked on the client.
    pub(crate) fn is_alive(&self) -> i32 {
        if let Some(conn) = self.conn.upgrade() {
            match conn.try_lock() {
                Ok(mut conn) => conn.read_ahead(),
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner().read_ahead(),
                Err(TryLockError::WouldBlock) => {}
            }
        }
        self.state.is_alive()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use tidb_protocol::{CompressionAlgorithm, PacketError, PacketWriter};

    use super::PacketIo;
    use crate::mysql_tls::ClientStream;

    fn connection() -> (PacketIo, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (PacketIo::start(ClientStream::plain(server), CompressionAlgorithm::None).unwrap(), client)
    }

    fn send(client: &mut TcpStream, payload: &[u8]) {
        let mut framed = Vec::new();
        let mut writer = PacketWriter::with_sequence(&mut framed, 0);
        writer.write_packet(payload).unwrap();
        writer.flush().unwrap();
        client.write_all(&framed).unwrap();
    }

    fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Go `TestPacketIOReadLoopTLSCloseAfterReadDeadline`'s plaintext
    /// half: the probe reads ahead past a pending command, so a client's end
    /// behind it reads gone, and the command is still decoded before the end
    /// of stream.
    #[test]
    fn a_client_end_behind_a_pending_command_reads_gone_and_keeps_the_command() {
        let (mut io, mut client) = connection();
        let probe = io.alive_probe();
        assert_eq!(probe.is_alive(), 1, "a quiet client is alive");
        send(&mut client, b"\x03select 42");
        client.shutdown(Shutdown::Write).unwrap();
        eventually("the probe never saw the client's end", || probe.is_alive() == 0);
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x03select 42");
        io.set_sequence(0);
        assert!(matches!(io.read_packet(), Err(PacketError::EndOfStream)), "the end follows the command");
    }

    /// Go `TestPacketIOReadLoopTLSCommands`' liveness: a quiet client and
    /// the probes between its commands leave the connection alive, and a
    /// read that outlives the read timeout times out without ending it.
    #[test]
    fn requests_and_read_timeouts_leave_a_quiet_client_alive() {
        let (mut io, mut client) = connection();
        let probe = io.alive_probe();
        for round in 0..16_u8 {
            let payload = [0x03, b'0' + round % 10];
            send(&mut client, &payload);
            assert_eq!(probe.is_alive(), 1);
            io.set_sequence(0);
            assert_eq!(io.read_packet().unwrap(), payload);
        }
        io.set_read_timeout(Some(Duration::from_millis(20)));
        io.set_sequence(0);
        let started = Instant::now();
        match io.read_packet() {
            Err(PacketError::Io(error)) => assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}"),
            other => panic!("expected the read timeout, got {other:?}"),
        }
        assert!(started.elapsed() >= Duration::from_millis(20));
        assert_eq!(probe.is_alive(), 1, "a read timeout must not mark the connection dead");
        io.set_read_timeout(None);
        send(&mut client, b"\x0e");
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x0e", "a timed-out read leaves the stream usable");
    }

    /// Go `IsAlive`'s `TryLock`: a probe that meets a packet read in
    /// progress neither waits for it nor reads, and answers what was seen
    /// last; the next probe sees the end.
    #[test]
    fn a_probe_during_a_packet_read_answers_without_waiting() {
        let (io, client) = connection();
        let probe = io.alive_probe();
        drop(client);
        {
            let _reading = io.conn.lock().unwrap();
            assert_eq!(probe.is_alive(), 1, "a busy reader is no end of stream");
        }
        eventually("the probe never saw the client's end", || probe.is_alive() == 0);
    }

    /// A KILL checkpoint's probe while the connection's writer is blocked
    /// on a client that stopped reading (a large result to a stalled
    /// client): the writer holds the shared stream until the client reads,
    /// so the probe must not wait for it. It answers "alive, not checked",
    /// as for a busy decoder, and the checkpoint returns at once.
    #[test]
    fn a_probe_beside_a_blocked_writer_answers_without_waiting() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let stream = ClientStream::plain(server);
        let io = PacketIo::start(stream.clone(), CompressionAlgorithm::None).unwrap();
        let probe = io.alive_probe();
        assert_eq!(probe.is_alive(), 1);

        // The connection's writer fills the client's window and blocks.
        let written = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let writer = {
            let written = written.clone();
            let mut stream = stream.clone();
            std::thread::spawn(move || {
                let chunk = vec![0_u8; 64 << 10];
                while stream.write_all(&chunk).is_ok() {
                    written.fetch_add(chunk.len(), std::sync::atomic::Ordering::SeqCst);
                }
            })
        };
        let mut seen = usize::MAX;
        loop {
            std::thread::sleep(Duration::from_millis(100));
            let now = written.load(std::sync::atomic::Ordering::SeqCst);
            if now == seen {
                break;
            }
            seen = now;
        }

        let (answered, answer) = std::sync::mpsc::channel();
        let checkpoint = std::thread::spawn(move || {
            let started = Instant::now();
            let alive = probe.is_alive();
            answered.send((alive, started.elapsed())).unwrap();
        });
        let answer = answer.recv_timeout(Duration::from_secs(2));
        // Unblock the writer (and, without the fix, the probe) either way.
        drop(client);
        writer.join().unwrap();
        checkpoint.join().unwrap();
        let (alive, took) = answer.expect("the probe waited for the blocked writer");
        assert_eq!(alive, 1, "a busy stream is alive, not checked");
        assert!(took < Duration::from_millis(500), "the probe took {took:?}");
        drop(io);
    }

    /// Dropping the connection's reader closes it: a probe still held reads
    /// it gone, and does not keep it open.
    #[test]
    fn dropping_the_reader_reads_gone() {
        let (io, _client) = connection();
        let probe = io.alive_probe();
        assert_eq!(probe.is_alive(), 1);
        let conn = std::sync::Arc::downgrade(&io.conn);
        drop(io);
        assert!(conn.upgrade().is_none(), "the probe kept the connection");
        assert_eq!(probe.is_alive(), 0);
    }
}

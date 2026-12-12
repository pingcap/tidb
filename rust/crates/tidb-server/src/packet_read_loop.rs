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

//! Go `pkg/server/internal/packetio/reader.go` (f611a281c40): after the
//! handshake one reader thread owns the connection's read side. It decodes
//! a packet when the handler asks for one, and between requests -- while a
//! statement runs -- it keeps reading ahead into the buffer, so the client's
//! end of stream (or a TLS `close_notify`) is seen at once and the
//! statement's liveness probe reports the connection gone.

use std::io::{self, Read};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tidb_goruntime::proc::block_on;
use tokio::sync::mpsc::{self, error::TryRecvError};

use tidb_protocol::{CompressionAlgorithm, PacketError, PacketIoReader};

use crate::buffered_read_conn::{BufferedReadConn, ReadConnState};
use crate::mysql_tls::ClientStream;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The decoder's input: the buffered connection the reader also prefetches
/// into.
pub(crate) struct SharedReadConn(Arc<Mutex<BufferedReadConn>>);

impl Read for SharedReadConn {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        lock(&self.0).read(data)
    }
}

type PacketReadResult = Result<Vec<u8>, PacketError>;

/// The reader goroutine's stack: decoding only (reserved, committed as
/// touched).
const READER_STACK_BYTES: usize = 2 << 20;

/// The reader: a goroutine beside a goroutine handler (Go's shape), else a
/// thread.
enum Reader {
    Goroutine(tidb_goruntime::proc::JoinHandle<()>),
    Thread(std::thread::JoinHandle<()>),
}

impl Reader {
    fn join(self) {
        match self {
            Self::Goroutine(reader) => drop(reader.join()),
            Self::Thread(reader) => drop(reader.join()),
        }
    }
}

/// Go `packetReadLoop`.
struct PacketReadLoop {
    requests: mpsc::Sender<()>,
    results: mpsc::Receiver<PacketReadResult>,
    /// Go `wakeMu`: orders a requester's wakeup before decoding starts.
    wake: Arc<Mutex<()>>,
    thread: Option<Reader>,
}

/// Go `PacketIO`'s read half once its read loop runs: the handler's packet
/// reads go through the reader thread, and its sequence and limit settings
/// go to the decoder, which the thread holds only while it decodes a
/// requested packet.
pub(crate) struct PacketIo {
    decoder: Arc<Mutex<PacketIoReader<SharedReadConn>>>,
    read_timeout: Arc<Mutex<Option<Duration>>>,
    state: Arc<ReadConnState>,
    read_loop: Option<PacketReadLoop>,
}

impl PacketIo {
    /// Go `packetio.New` over a `BufferedReadConn`, then `StartReadLoop`.
    pub(crate) fn start(stream: ClientStream, compression: CompressionAlgorithm) -> io::Result<Self> {
        let conn = BufferedReadConn::new(stream)?;
        let state = Arc::clone(conn.state());
        let conn = Arc::new(Mutex::new(conn));
        let decoder = PacketIoReader::new(SharedReadConn(Arc::clone(&conn)), compression)
            .map_err(|error| io::Error::other(error.to_string()))?;
        let decoder = Arc::new(Mutex::new(decoder));
        let read_timeout = Arc::new(Mutex::new(None));
        let (requests, mut request_rx) = mpsc::channel(1);
        let (result_tx, results) = mpsc::channel(1);
        let wake = Arc::new(Mutex::new(()));
        state.mark_started();
        let reader = {
            let decoder = Arc::clone(&decoder);
            let read_timeout = Arc::clone(&read_timeout);
            let state = Arc::clone(&state);
            let wake = Arc::clone(&wake);
            move || {
                run_read_loop(&conn, &decoder, &read_timeout, &mut request_rx, &result_tx, &wake, &state);
                // Go `defer conn.alive.Store(0)`.
                state.mark_gone();
            }
        };
        let thread = if tidb_goruntime::proc::is_goroutine() {
            Reader::Goroutine(tidb_goruntime::proc::spawn_local(READER_STACK_BYTES, reader)?)
        } else {
            Reader::Thread(std::thread::Builder::new().name("packet-reader".to_owned()).spawn(reader)?)
        };
        Ok(Self {
            decoder,
            read_timeout,
            state,
            read_loop: Some(PacketReadLoop {
                requests,
                results,
                wake,
                thread: Some(thread),
            }),
        })
    }

    /// The connection state the liveness probe reads (Go `IsAlive`).
    pub(crate) fn state(&self) -> &Arc<ReadConnState> {
        &self.state
    }

    /// Go `PacketIO.ReadPacket` after `StartReadLoop`: the reader thread
    /// decodes the next payload.
    pub(crate) fn read_packet(&mut self) -> PacketReadResult {
        let closed = || PacketError::Io(io::Error::new(io::ErrorKind::NotConnected, "use of closed network connection"));
        let Some(read_loop) = &mut self.read_loop else {
            return Err(closed());
        };
        {
            let _wake = lock(&read_loop.wake);
            if read_loop.requests.try_send(()).is_err() {
                return Err(closed());
            }
            // Wakes an idle read-ahead, even when a compressed envelope
            // already holds the next packet.
            let _ = self.state.set_read_deadline(Some(Instant::now()));
        }
        block_on(read_loop.results.recv()).unwrap_or_else(|| Err(closed()))
    }

    /// Go `SetReadTimeout`: every packet read waits at most `timeout`.
    pub(crate) fn set_read_timeout(&self, timeout: Option<Duration>) {
        *lock(&self.read_timeout) = timeout;
    }

    pub(crate) fn sequence(&self) -> u8 {
        lock(&self.decoder).sequence()
    }

    pub(crate) fn set_sequence(&mut self, sequence: u8) {
        lock(&self.decoder).set_sequence(sequence);
    }

    pub(crate) fn compressed_sequence(&self) -> Option<u8> {
        lock(&self.decoder).compressed_sequence()
    }

    pub(crate) fn set_compressed_sequence(&mut self, sequence: u8) {
        lock(&self.decoder).set_compressed_sequence(sequence);
    }

    pub(crate) fn set_max_allowed_packet(&mut self, max_allowed_packet: usize) {
        lock(&self.decoder).set_max_allowed_packet(max_allowed_packet);
    }
}

impl Drop for PacketIo {
    /// Go `BufferedReadConn.Close`'s wait for the read loop.
    fn drop(&mut self) {
        if let Some(mut read_loop) = self.read_loop.take() {
            self.state.close();
            drop(read_loop.requests);
            if let Some(thread) = read_loop.thread.take() {
                thread.join();
            }
        }
    }
}

/// Go `PacketIO.runReadLoop`.
fn run_read_loop(
    conn: &Mutex<BufferedReadConn>,
    decoder: &Mutex<PacketIoReader<SharedReadConn>>,
    read_timeout: &Mutex<Option<Duration>>,
    requests: &mut mpsc::Receiver<()>,
    results: &mpsc::Sender<PacketReadResult>,
    wake: &Mutex<()>,
    state: &ReadConnState,
) {
    // Handshake deadlines must not apply while the handler executes SQL.
    let _ = state.set_read_deadline(None);
    while wait_for_read_request(conn, requests, state) {
        let result = handle_read_request(decoder, read_timeout, wake, state);
        if block_on(results.send(result)).is_err() {
            return;
        }
    }
}

/// Go `waitForReadRequest`: reads ahead while no request is queued.
fn wait_for_read_request(conn: &Mutex<BufferedReadConn>, requests: &mut mpsc::Receiver<()>, state: &ReadConnState) -> bool {
    let mut prefetch_stopped = false;
    loop {
        // Prioritize queued requests over idle prefetch and shutdown.
        match requests.try_recv() {
            Ok(()) => return true,
            Err(TryRecvError::Disconnected) => return false,
            Err(TryRecvError::Empty) => {}
        }
        if state.is_done() {
            return false;
        }
        if !prefetch_stopped {
            let mut conn = lock(conn);
            if conn.buffered() < conn.size() {
                // One byte past what is buffered needs more input or an
                // error: the client's end is seen behind pending input, which
                // stays for the decoder. A request wakes this wait.
                let wanted = conn.buffered() + 1;
                prefetch_stopped = conn.peek(wanted).is_err();
                continue;
            }
        }
        return block_on(requests.recv()).is_some();
    }
}

/// Go `handleReadRequest` + `decodeRead`.
fn handle_read_request(
    decoder: &Mutex<PacketIoReader<SharedReadConn>>,
    read_timeout: &Mutex<Option<Duration>>,
    wake: &Mutex<()>,
    state: &ReadConnState,
) -> PacketReadResult {
    // The requester may have woken an idle read-ahead with an expired
    // deadline: wait until that wakeup is installed, then remove it.
    let cleared = {
        let _wake = lock(wake);
        state.set_read_deadline(None)
    };
    let result = cleared.map_err(PacketError::Io).and_then(|()| {
        // Go `readOnePacket`'s `SetReadDeadline(now + readTimeout)`.
        if let Some(timeout) = *lock(read_timeout) {
            state.set_read_deadline(Some(Instant::now() + timeout)).map_err(PacketError::Io)?;
        }
        lock(decoder).read_packet()
    });
    // Never leave wait_timeout armed during query execution.
    let cleared = state.set_read_deadline(None);
    match (result, cleared) {
        (Ok(_), Err(error)) => Err(PacketError::Io(error)),
        (result, _) => result,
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
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
    }

    /// Go `TestPacketIOReadLoopTLSCloseAfterReadDeadline`'s plaintext
    /// half: the reader reads ahead while no packet is requested, so a
    /// client's end behind a pending command reads gone at once, and the
    /// command is still decoded before the end of stream.
    #[test]
    fn a_client_end_behind_a_pending_command_reads_gone_and_keeps_the_command() {
        client_end_behind_a_pending_command();
    }

    #[test]
    fn a_goroutine_reader_sees_a_client_end_behind_a_pending_command() {
        on_goroutine(client_end_behind_a_pending_command);
    }

    /// The body runs on a goroutine: the handler, and so its reader, are
    /// goroutines on one worker.
    fn on_goroutine(body: fn()) {
        tidb_goruntime::proc::spawn(32 << 20, body).unwrap().join().unwrap();
    }

    fn client_end_behind_a_pending_command() {
        let (mut io, mut client) = connection();
        send(&mut client, b"\x03select 42");
        client.shutdown(Shutdown::Write).unwrap();
        let state = std::sync::Arc::clone(io.state());
        eventually("the reader never saw the client's end", || state.is_alive() == 0);
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x03select 42");
        io.set_sequence(0);
        assert!(matches!(io.read_packet(), Err(PacketError::EndOfStream)), "the end follows the command");
    }

    /// Go `TestPacketIOReadLoopTLSCommands`' liveness: a quiet client and
    /// the wakeups of every request leave the connection alive, and a read
    /// that outlives the read timeout times out without ending it.
    #[test]
    fn requests_and_read_timeouts_leave_a_quiet_client_alive() {
        quiet_client_stays_alive();
    }

    #[test]
    fn a_goroutine_reader_keeps_a_quiet_client_alive() {
        on_goroutine(quiet_client_stays_alive);
    }

    fn quiet_client_stays_alive() {
        let (mut io, mut client) = connection();
        for round in 0..16_u8 {
            let payload = [0x03, b'0' + round % 10];
            send(&mut client, &payload);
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
        assert_eq!(io.state().is_alive(), 1, "idle wakeups must not mark the connection dead");
        io.set_read_timeout(None);
        send(&mut client, b"\x0e");
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x0e", "a timed-out read leaves the stream usable");
    }

    /// A KILL checkpoint's probe while the connection's writer is blocked on
    /// a client that stopped reading (a large result to a stalled client):
    /// the writer holds the shared stream until the client reads, and the
    /// probe, which reads only what the reader has seen, answers at once.
    #[test]
    fn a_probe_beside_a_blocked_writer_answers_without_waiting() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let written = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (started, state) = std::sync::mpsc::channel();
        // The connection: a goroutine whose writer fills the client's window
        // and waits, beside its reader on the same worker.
        let connection = {
            let written = std::sync::Arc::clone(&written);
            tidb_goruntime::proc::spawn(4 << 20, move || {
                let mut stream = ClientStream::plain(server);
                let io = PacketIo::start(stream.clone(), CompressionAlgorithm::None).unwrap();
                started.send(std::sync::Arc::clone(io.state())).unwrap();
                let chunk = vec![0_u8; 64 << 10];
                while stream.write_all(&chunk).is_ok() {
                    written.fetch_add(chunk.len(), std::sync::atomic::Ordering::SeqCst);
                }
            })
            .unwrap()
        };
        let state = state.recv().unwrap();
        let mut seen = usize::MAX;
        loop {
            std::thread::sleep(Duration::from_millis(100));
            let now = written.load(std::sync::atomic::Ordering::SeqCst);
            if now == seen {
                break;
            }
            seen = now;
        }
        let asked = Instant::now();
        assert_eq!(state.is_alive(), 1, "a blocked writer is no end of stream");
        assert!(asked.elapsed() < Duration::from_millis(500), "the probe waited");
        drop(client);
        connection.join().unwrap();
        assert_eq!(state.is_alive(), 0);
    }

    /// Dropping the reader stops its thread even while it reads ahead.
    #[test]
    fn dropping_the_reader_ends_its_read_ahead() {
        drop_ends_read_ahead();
    }

    #[test]
    fn dropping_a_goroutine_reader_ends_its_read_ahead() {
        on_goroutine(drop_ends_read_ahead);
    }

    fn drop_ends_read_ahead() {
        let (io, _client) = connection();
        let state = std::sync::Arc::clone(io.state());
        tidb_goruntime::proc::sleep(Duration::from_millis(20));
        drop(io);
        assert_eq!(state.is_alive(), 0);
    }
}

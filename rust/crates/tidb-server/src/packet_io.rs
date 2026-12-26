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

//! Go `pkg/server/internal/packetio/reader.go` (f611a281c40): the packet
//! reads of a connection past its handshake.
//!
//! Go decodes on the reader goroutine that watches the client while a
//! statement runs; here the handler decodes, and the statement's liveness
//! probe watches (`crate::buffered_read_conn`).

use std::io;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use tidb_protocol::{CompressionAlgorithm, PacketError, PacketIoReader};
use tikv_client::metrics::ShardedCounter;

use crate::buffered_read_conn::{BufferedReadConn, ConnLiveness, SharedReadConn};
use crate::mysql_tls::ClientStream;

/// Go `server_metrics.InPacketBytes`.
static IN_PACKET_BYTES: LazyLock<ShardedCounter> =
    LazyLock::new(|| tidb_metrics::server::PACKET_IO_BYTES.with_label_values(&["In"]));

/// Go `server_metrics.OutPacketBytes`.
static OUT_PACKET_BYTES: LazyLock<ShardedCounter> =
    LazyLock::new(|| tidb_metrics::server::PACKET_IO_BYTES.with_label_values(&["Out"]));

/// Go `ReadPacket` counts the payload.
pub(crate) fn count_read(packet: Result<Vec<u8>, PacketError>) -> Result<Vec<u8>, PacketError> {
    if let Ok(payload) = &packet {
        IN_PACKET_BYTES.inc_by(payload.len() as u64);
    }
    packet
}

/// Go `WritePacket` counts the payload and one header.
pub(crate) fn count_written(bytes: usize) {
    OUT_PACKET_BYTES.inc_by(bytes as u64);
}

/// Go `PacketIO`'s read half once `StartReadLoop` has run.
pub(crate) struct PacketIo {
    decoder: PacketIoReader<SharedReadConn>,
    conn: SharedReadConn,
    read_timeout: Option<Duration>,
}

impl PacketIo {
    /// Go `packetio.New` over a `BufferedReadConn`, then `StartReadLoop`.
    pub(crate) fn start(stream: ClientStream, compression: CompressionAlgorithm) -> io::Result<Self> {
        let conn = SharedReadConn::new(BufferedReadConn::new(stream)?);
        let decoder = PacketIoReader::new(conn.clone(), compression)
            .map_err(|error| io::Error::other(error.to_string()))?;
        Ok(Self { decoder, conn, read_timeout: None })
    }

    /// What the liveness probe reads (Go `IsAlive`).
    pub(crate) fn liveness(&self) -> ConnLiveness {
        self.conn.liveness()
    }

    /// Go `PacketIO.ReadPacket`: the next payload.
    pub(crate) fn read_packet(&mut self) -> Result<Vec<u8>, PacketError> {
        // Go `readOnePacket`'s `SetReadDeadline(now + readTimeout)`.
        self.conn.lock().set_read_deadline(self.read_timeout.map(|timeout| Instant::now() + timeout));
        count_read(self.decoder.read_packet())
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
    /// half: the probe reads ahead while no packet is requested, so a
    /// client's end behind a pending command reads gone, and the command is
    /// still decoded before the end of stream.
    #[test]
    fn a_client_end_behind_a_pending_command_reads_gone_and_keeps_the_command() {
        client_end_behind_a_pending_command();
    }

    #[test]
    fn a_goroutine_sees_a_client_end_behind_a_pending_command() {
        on_goroutine(client_end_behind_a_pending_command);
    }

    /// The body, and so its reads, run on a goroutine.
    fn on_goroutine(body: fn()) {
        tidb_goruntime::proc::spawn(32 << 20, body).unwrap().join().unwrap();
    }

    fn client_end_behind_a_pending_command() {
        let (mut io, mut client) = connection();
        send(&mut client, b"\x03select 42");
        client.shutdown(Shutdown::Write).unwrap();
        let liveness = io.liveness();
        eventually("the probe never saw the client's end", || !liveness.is_alive());
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x03select 42");
        io.set_sequence(0);
        assert!(matches!(io.read_packet(), Err(PacketError::EndOfStream)), "the end follows the command");
    }

    /// Go `TestPacketIOReadLoopTLSCommands`' liveness: a quiet client and
    /// the probes between requests leave the connection alive, and a read
    /// that outlives the read timeout times out without ending it.
    #[test]
    fn requests_and_read_timeouts_leave_a_quiet_client_alive() {
        quiet_client_stays_alive();
    }

    #[test]
    fn a_goroutine_keeps_a_quiet_client_alive() {
        on_goroutine(quiet_client_stays_alive);
    }

    fn quiet_client_stays_alive() {
        let (mut io, mut client) = connection();
        for round in 0..16_u8 {
            let payload = [0x03, b'0' + round % 10];
            send(&mut client, &payload);
            io.set_sequence(0);
            assert!(io.liveness().is_alive());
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
        assert!(io.liveness().is_alive(), "a timeout must not mark the connection dead");
        io.set_read_timeout(None);
        send(&mut client, b"\x0e");
        io.set_sequence(0);
        assert_eq!(io.read_packet().unwrap(), b"\x0e", "a timed-out read leaves the stream usable");
    }

    /// Go `Close`: the probe of a closed connection reads gone, and does not
    /// keep its socket open.
    #[test]
    fn a_closed_connection_reads_gone() {
        let (io, mut client) = connection();
        let liveness = io.liveness();
        assert!(liveness.is_alive());
        drop(io);
        assert!(!liveness.is_alive());
        assert_eq!(std::io::Read::read(&mut client, &mut [0; 1]).unwrap(), 0, "the client sees the close");
    }
}

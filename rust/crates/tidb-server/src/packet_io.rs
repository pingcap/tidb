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
//! I/O of one connection.
//!
//! Go decodes on the reader goroutine that watches the client while a
//! statement runs; here the handler decodes, and the statement's liveness
//! probe watches (`crate::buffered_read_conn`).

use std::io::{self, Write};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use tidb_protocol::{CompressionAlgorithm, PacketError, PacketIoReader, PacketIoWriter, PacketReader};
use tikv_client::metrics::ShardedCounter;

use crate::buffered_read_conn::{BufferedReadConn, ConnLiveness, SharedReadConn};
use crate::mysql_tls::ClientStream;
use crate::resultset_writer::ResultSetSink;
use tidb_terror::MysqlError;

/// Buffered packets leave for the wire once this many bytes queue up, so a
/// huge result set streams instead of accumulating without bound.
const COALESCE_FLUSH_BYTES: usize = 256 * 1024;

/// Go `PacketIO`'s `bufio.Writer` bypasses staging for frames larger than
/// 16 KiB.
const DIRECT_WRITE_PAYLOAD_LIMIT: usize = 16 * 1024 - 4;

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

/// Go `PacketIO`'s read half once `StartReadLoop` has run.
pub(crate) struct PacketReadLoop {
    decoder: PacketIoReader<SharedReadConn>,
    conn: SharedReadConn,
    read_timeout: Option<Duration>,
}

impl PacketReadLoop {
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

/// Go `PacketIO`'s write half: the connection's packets, buffered until
/// [`Self::flush`].
pub(crate) struct PacketWriteHalf<W: Write> {
    writer: PacketIoWriter<W>,
    /// The packets' bytes, headers included, since the last flush.
    pending_bytes: usize,
}

impl<W: Write> PacketWriteHalf<W> {
    pub(crate) fn new(output: W, compression: CompressionAlgorithm) -> Result<Self, PacketError> {
        Ok(Self { writer: PacketIoWriter::new(output, compression)?, pending_bytes: 0 })
    }

    /// Go `WritePacket`: one packet under the connection's next sequence.
    pub(crate) fn write_packet(&mut self, payload: &[u8]) -> Result<(), PacketError> {
        if payload.len() > DIRECT_WRITE_PAYLOAD_LIMIT {
            self.writer.write_packet(payload)?;
        } else {
            self.writer.buffer_packet(payload)?;
        }
        self.pending_bytes += payload.len() + 4;
        if self.pending_bytes >= COALESCE_FLUSH_BYTES {
            // A compressed flush moves the packet sequence to the compressed
            // one; the response goes on with its own.
            let sequence = self.writer.sequence();
            self.flush()?;
            self.writer.set_sequence(sequence);
        }
        Ok(())
    }

    /// Go `Flush`.
    pub(crate) fn flush(&mut self) -> Result<(), PacketError> {
        // Go `WritePacket` counts the payload and one header.
        OUT_PACKET_BYTES.inc_by(std::mem::take(&mut self.pending_bytes) as u64);
        self.writer.flush()
    }
}

impl<W: Write> ResultSetSink for PacketWriteHalf<W> {
    fn write_payload(&mut self, payload: &[u8]) -> Result<(), MysqlError> {
        Ok(self.write_packet(payload).map_err(|error| error.to_string())?)
    }

    fn flush(&mut self) -> Result<(), MysqlError> {
        Ok(Self::flush(self).map_err(|error| error.to_string())?)
    }
}

/// Go `packetio.PacketIO`: both directions of one connection and their one
/// sequence. The writer's sequence is the connection's; a read takes it and
/// gives it back.
pub(crate) struct PacketIo {
    reader: ReadHalf,
    pub(crate) output: PacketWriteHalf<ClientStream>,
    compression: CompressionAlgorithm,
    max_allowed_packet: usize,
}

enum ReadHalf {
    /// Unbuffered: a TLS upgrade must find its first bytes in the socket.
    Handshake(PacketReader<ClientStream>),
    Loop(PacketReadLoop),
}

impl PacketIo {
    /// Go `packetio.New`.
    pub(crate) fn new(stream: ClientStream, max_allowed_packet: usize) -> Result<Self, PacketError> {
        Ok(Self {
            output: PacketWriteHalf::new(stream.clone(), CompressionAlgorithm::None)?,
            reader: ReadHalf::Handshake(PacketReader::with_max_allowed_packet(stream, max_allowed_packet)),
            compression: CompressionAlgorithm::None,
            max_allowed_packet,
        })
    }

    /// Go `SetCompressionAlgorithm`, before [`Self::start_read_loop`].
    pub(crate) fn set_compression_algorithm(&mut self, compression: CompressionAlgorithm) -> Result<(), PacketError> {
        self.output = PacketWriteHalf::new(self.output.writer.get_ref().clone(), compression)?;
        self.compression = compression;
        Ok(())
    }

    /// Go `SetZstdLevel`.
    pub(crate) fn set_zstd_level(&mut self, level: i32) {
        self.output.writer.set_zstd_level(level);
    }

    /// Go `StartReadLoop`: the buffered command stream, once TLS can no longer
    /// consume raw bytes.
    pub(crate) fn start_read_loop(&mut self) -> io::Result<()> {
        let mut reader = PacketReadLoop::start(self.output.writer.get_ref().clone(), self.compression)?;
        reader.set_max_allowed_packet(self.max_allowed_packet);
        self.reader = ReadHalf::Loop(reader);
        Ok(())
    }

    /// The read half of a connection past its handshake.
    pub(crate) fn read_loop(&mut self) -> &mut PacketReadLoop {
        match &mut self.reader {
            ReadHalf::Loop(reader) => reader,
            ReadHalf::Handshake(_) => unreachable!("the read loop starts before the first command"),
        }
    }

    /// Go `SetMaxAllowedPacket`.
    pub(crate) fn set_max_allowed_packet(&mut self, max_allowed_packet: usize) {
        if self.max_allowed_packet != max_allowed_packet {
            self.max_allowed_packet = max_allowed_packet;
            self.read_loop().set_max_allowed_packet(max_allowed_packet);
        }
    }

    /// Go `SetSequence(0)` and `SetCompressedSequence(0)`, after a command.
    pub(crate) fn reset_sequences(&mut self) {
        self.output.writer.set_sequence(0);
        self.output.writer.set_compressed_sequence(0);
    }

    /// Go `ReadPacket`.
    pub(crate) fn read_packet(&mut self) -> Result<Vec<u8>, PacketError> {
        let writer = &mut self.output.writer;
        match &mut self.reader {
            ReadHalf::Handshake(reader) => {
                reader.set_sequence(writer.sequence());
                let packet = count_read(reader.read_packet());
                writer.set_sequence(reader.sequence());
                packet
            }
            ReadHalf::Loop(reader) => {
                if let Some(sequence) = writer.compressed_sequence() {
                    reader.set_compressed_sequence(sequence);
                }
                reader.set_sequence(writer.sequence());
                let packet = reader.read_packet();
                if let Some(sequence) = reader.compressed_sequence() {
                    writer.set_compressed_sequence(sequence);
                }
                writer.set_sequence(reader.sequence());
                packet
            }
        }
    }

    /// Go `clientConn.writePacket`.
    pub(crate) fn write_packet(&mut self, payload: &[u8]) -> Result<(), PacketError> {
        self.output.write_packet(payload)
    }

    /// Go `clientConn.flush`'s `cc.pkt.Flush()`.
    pub(crate) fn flush(&mut self) -> Result<(), PacketError> {
        self.output.flush()
    }
}

/// Go `clientConn` as the `conn.AuthConn` of `authenticateWithPlugin`.
impl tidb_extension::AuthConn for PacketIo {
    /// Go `AuthConn.WriteAuthMoreData`.
    fn write_auth_more_data(&mut self, data: &[u8]) -> Result<(), String> {
        let mut packet = vec![1];
        packet.extend_from_slice(data);
        PacketIo::write_packet(self, &packet).map_err(|_| "authentication packet write failed".to_owned())
    }

    /// Go `AuthConn.ReadPacket`.
    fn read_packet(&mut self) -> Result<Vec<u8>, String> {
        PacketIo::read_packet(self).map_err(|_| "authentication packet read failed".to_owned())
    }

    /// Go `AuthConn.Flush`.
    fn flush(&mut self) -> Result<(), String> {
        PacketIo::flush(self).map_err(|_| "authentication packet write failed".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    use tidb_protocol::{CompressionAlgorithm, PacketError, PacketIoReader, PacketWriter};

    use super::{PacketReadLoop, PacketWriteHalf, COALESCE_FLUSH_BYTES, DIRECT_WRITE_PAYLOAD_LIMIT};
    use crate::mysql_tls::ClientStream;

    #[test]
    fn wide_packets_stream_after_the_buffered_ones() {
        let small = vec![b's'; DIRECT_WRITE_PAYLOAD_LIMIT];
        let wide = vec![b'w'; DIRECT_WRITE_PAYLOAD_LIMIT + 1];
        let mut output = PacketWriteHalf::new(Vec::new(), CompressionAlgorithm::None).unwrap();
        output.writer.set_sequence(254);
        output.write_packet(&small).unwrap();
        assert!(output.writer.get_ref().is_empty());
        output.write_packet(&wide).unwrap();
        assert_eq!(output.writer.get_ref().len(), small.len() + wide.len() + 8);
        assert_eq!(output.writer.sequence(), 0);
        output.write_packet(b"terminal").unwrap();
        output.flush().unwrap();

        let bytes = output.writer.into_inner();
        let mut reader = PacketIoReader::new(bytes.as_slice(), CompressionAlgorithm::None).unwrap();
        reader.set_sequence(254);
        for expected in [small.as_slice(), wide.as_slice(), b"terminal"] {
            assert_eq!(reader.read_packet().unwrap(), expected);
        }
        assert_eq!(reader.sequence(), 1);
    }

    /// A bounded flush in the middle of a response keeps its packets'
    /// sequence; the flush that ends it moves the sequence to the compressed
    /// one, as Go's `Flush` does.
    #[test]
    fn sequences_continue_across_bounded_compressed_flushes() {
        let large = vec![b'x'; COALESCE_FLUSH_BYTES];
        for algorithm in [CompressionAlgorithm::None, CompressionAlgorithm::Zlib, CompressionAlgorithm::Zstd] {
            let mut output = PacketWriteHalf::new(Vec::new(), algorithm).unwrap();
            output.writer.set_sequence(254);
            output.write_packet(b"metadata").unwrap();
            assert!(output.writer.get_ref().is_empty());
            output.write_packet(&large).unwrap();
            assert!(!output.writer.get_ref().is_empty());
            assert_eq!(output.writer.sequence(), 0);
            output.write_packet(b"").unwrap();
            output.write_packet(b"terminal").unwrap();
            assert_eq!(output.writer.sequence(), 2);
            output.flush().unwrap();
            assert_eq!(output.writer.sequence(), output.writer.compressed_sequence().unwrap_or(2));
            let bytes = output.writer.into_inner();
            let mut reader = PacketIoReader::new(bytes.as_slice(), algorithm).unwrap();
            reader.set_sequence(254);
            for expected in [b"metadata".as_slice(), large.as_slice(), b"", b"terminal"] {
                assert_eq!(reader.read_packet().unwrap(), expected);
            }
            assert_eq!(reader.sequence(), 2);
        }
    }

    fn connection() -> (PacketReadLoop, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (PacketReadLoop::start(ClientStream::plain(server), CompressionAlgorithm::None).unwrap(), client)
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

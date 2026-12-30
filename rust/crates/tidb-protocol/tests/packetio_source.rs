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

#![allow(missing_docs)]

use std::collections::VecDeque;
use std::io::{self, Cursor, IoSlice, Write};

use tidb_mysql::consts::MaxPayloadLen;
use tidb_protocol::{
    CompressedHeader, CompressedReader, CompressedWriter, CompressionAlgorithm, PacketError,
    PacketIoReader, PacketIoWriter, PacketReader, PacketWriter, DEFAULT_MAX_ALLOWED_PACKET,
    MAX_COMPRESSED_BATCH_SIZE, MIN_COMPRESS_LENGTH,
};

const QUERY_PAYLOAD: &[u8] =
    b"\x03SELECT 1 /* abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz */";

fn compressed_long_expected() -> Vec<u8> {
    let mut expected = b"\x03SELECT \"".to_vec();
    expected.resize(151, b'A');
    expected.push(b'"');
    expected
}

fn read_all_compressed(bytes: Vec<u8>, algorithm: CompressionAlgorithm, length: usize) -> Vec<u8> {
    let mut reader = CompressedReader::new(Cursor::new(bytes), algorithm).unwrap();
    let mut decoded = vec![0; length];
    let mut position = 0;
    while position < decoded.len() {
        position += reader.read_bytes(&mut decoded[position..]).unwrap();
    }
    decoded
}

#[test]
fn test_packet_io_write() {
    let mut writer =
        PacketIoWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::None).unwrap();
    writer.write_packet_buffer(&[0, 0, 0, 0, 1, 2, 3]).unwrap();
    writer.flush().unwrap();
    assert_eq!(writer.into_inner().into_inner(), vec![3, 0, 0, 0, 1, 2, 3]);

    let mut writer =
        PacketIoWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::None).unwrap();
    writer
        .write_packet_buffer(&vec![0; MaxPayloadLen + 4])
        .unwrap();
    writer.flush().unwrap();
    let encoded = writer.into_inner().into_inner();
    assert_eq!(&encoded[..4], &[0xff, 0xff, 0xff, 0]);
    assert_eq!(&encoded[MaxPayloadLen + 4..], &[0, 0, 0, 1]);
}

#[test]
fn test_packet_io_write_packets_preserves_each_logical_frame() {
    let payloads = [b"columns".as_slice(), b"row-1", b"eof"];
    let mut writer =
        PacketIoWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::None).unwrap();
    for payload in payloads {
        writer.buffer_packet(payload).unwrap();
    }
    writer.flush().unwrap();

    let encoded = writer.into_inner().into_inner();
    let mut reader = PacketReader::new(Cursor::new(encoded));
    assert_eq!(reader.read_packet().unwrap(), b"columns");
    assert_eq!(reader.read_packet().unwrap(), b"row-1");
    assert_eq!(reader.read_packet().unwrap(), b"eof");
    assert_eq!(reader.sequence(), 3);
}

#[test]
fn buffered_packets_preserve_compression_fragmentation_and_sequence_wrap() {
    let boundary = vec![b'x'; MaxPayloadLen];
    let payloads = [b"".as_slice(), b"row", boundary.as_slice(), b"end"];
    for algorithm in [CompressionAlgorithm::None, CompressionAlgorithm::Zlib, CompressionAlgorithm::Zstd] {
        let mut expected = PacketIoWriter::new(Vec::new(), algorithm).unwrap();
        let mut buffered = PacketIoWriter::new(Vec::new(), algorithm).unwrap();
        expected.set_sequence(254);
        buffered.set_sequence(254);
        expected.set_compressed_sequence(9);
        buffered.set_compressed_sequence(9);
        for payload in payloads {
            expected.write_packet(payload).unwrap();
            buffered.buffer_packet(payload).unwrap();
            assert_eq!(buffered.sequence(), expected.sequence());
        }
        if algorithm == CompressionAlgorithm::None {
            assert!(buffered.get_ref().is_empty());
        }
        expected.flush().unwrap();
        buffered.flush().unwrap();
        assert_eq!(buffered.sequence(), expected.sequence());
        assert_eq!(buffered.compressed_sequence(), expected.compressed_sequence());
        assert_eq!(buffered.into_inner(), expected.into_inner());
    }
}

#[test]
fn buffered_and_immediate_writes_keep_order_without_replaying_prior_batches() {
    let mut writer = PacketIoWriter::new(FrameTransport::default(), CompressionAlgorithm::None).unwrap();
    writer.buffer_packet(b"a").unwrap();
    writer.buffer_packet(b"b").unwrap();
    assert!(writer.get_ref().bytes.is_empty());
    writer.flush().unwrap();
    assert_eq!(writer.get_ref().scalar_writes, 1);
    writer.buffer_packet(b"c").unwrap();
    writer.write_packet(b"d").unwrap();
    writer.buffer_packet(b"e").unwrap();
    writer.buffer_packet(b"f").unwrap();
    writer.buffer_packet(b"").unwrap();
    writer.flush().unwrap();
    let mut reader = PacketReader::new(Cursor::new(writer.into_inner().bytes));
    for expected in [b"a".as_slice(), b"b", b"c", b"d", b"e", b"f", b""] {
        assert_eq!(reader.read_packet().unwrap(), expected);
    }
    assert_eq!(reader.sequence(), 7);
    assert!(reader.read_packet().is_err());
}

#[test]
fn a_failed_buffer_flush_never_replays_its_accepted_prefix() {
    let transport = FrameTransport {
        failure: Some((5, io::ErrorKind::BrokenPipe)),
        ..FrameTransport::default()
    };
    let mut writer = PacketIoWriter::new(transport, CompressionAlgorithm::None).unwrap();
    writer.buffer_packet(b"abc").unwrap();
    assert!(writer.flush().is_err());
    assert_eq!(writer.get_ref().bytes, b"\x03\x00\x00\x00a");
    writer.flush().unwrap();
    assert_eq!(writer.get_ref().bytes, b"\x03\x00\x00\x00a");
}

#[derive(Default)]
struct FrameTransport {
    bytes: Vec<u8>,
    scalar_writes: usize,
    vectored_writes: usize,
    accepts: VecDeque<io::Result<usize>>,
    failure: Option<(usize, io::ErrorKind)>,
}

impl FrameTransport {
    fn accept(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        let available = slices.iter().map(|slice| slice.len()).sum();
        let mut accepted = self
            .accepts
            .pop_front()
            .unwrap_or(Ok(available))?
            .min(available);
        if let Some((limit, kind)) = self.failure {
            if self.bytes.len() == limit {
                return if kind == io::ErrorKind::WriteZero {
                    Ok(0)
                } else {
                    Err(kind.into())
                };
            }
            accepted = accepted.min(limit - self.bytes.len());
        }
        let mut remaining = accepted;
        for slice in slices {
            let count = slice.len().min(remaining);
            self.bytes.extend_from_slice(&slice[..count]);
            remaining -= count;
        }
        Ok(accepted)
    }
}

impl Write for FrameTransport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.scalar_writes += 1;
        self.accept(&[IoSlice::new(bytes)])
    }

    fn write_vectored(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        self.vectored_writes += 1;
        self.accept(slices)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn each_uncompressed_frame_reaches_transport_as_one_write() {
    for mode_aware in [false, true] {
        for length in [3, 0, MaxPayloadLen, MaxPayloadLen + 1] {
            let payload = vec![b'x'; length];
            let mut transport = FrameTransport::default();
            let frame_count = length / MaxPayloadLen + 1;
            let expected_sequence = 255_u8.wrapping_add(frame_count as u8);
            if mode_aware {
                let mut writer =
                    PacketIoWriter::new(&mut transport, CompressionAlgorithm::None).unwrap();
                writer.set_sequence(255);
                writer.write_packet(&payload).unwrap();
                assert_eq!(writer.sequence(), expected_sequence);
            } else {
                let mut writer = PacketWriter::with_sequence(&mut transport, 255);
                writer.write_packet(&payload).unwrap();
                assert_eq!(writer.sequence(), expected_sequence);
            }
            assert_eq!(transport.scalar_writes, 0, "header/body must stay together");
            assert_eq!(transport.vectored_writes, frame_count);
            let mut reader = PacketReader::new(Cursor::new(transport.bytes));
            reader.set_sequence(255);
            assert_eq!(reader.read_packet().unwrap(), payload);
            assert_eq!(reader.sequence(), expected_sequence);
        }
    }
}

#[test]
fn frame_writes_retry_partial_and_interrupted_transfers_without_changing_bytes() {
    for mode_aware in [false, true] {
        let mut transport = FrameTransport {
            accepts: VecDeque::from([
                Ok(1),
                Err(io::ErrorKind::Interrupted.into()),
                Ok(2),
                Ok(2),
                Ok(1),
            ]),
            ..Default::default()
        };
        if mode_aware {
            let mut writer =
                PacketIoWriter::new(&mut transport, CompressionAlgorithm::None).unwrap();
            writer.set_sequence(255);
            writer.write_packet(b"abc").unwrap();
            assert_eq!(writer.sequence(), 0);
        } else {
            let mut writer = PacketWriter::with_sequence(&mut transport, 255);
            writer.write_packet(b"abc").unwrap();
            assert_eq!(writer.sequence(), 0);
        }
        assert_eq!(transport.bytes, [3, 0, 0, 255, b'a', b'b', b'c']);
    }
}

#[test]
fn failed_frame_writes_preserve_only_completed_frame_sequences() {
    let payload = vec![b'x'; MaxPayloadLen + 8];
    let mut expected = vec![255, 255, 255, 255];
    expected.extend_from_slice(&payload[..MaxPayloadLen]);
    expected.extend_from_slice(&[8, 0, 0, 0]);
    expected.extend_from_slice(&payload[MaxPayloadLen..]);
    for mode_aware in [false, true] {
        for limit in [0, 2, 7, MaxPayloadLen + 4, MaxPayloadLen + 6] {
            for kind in [io::ErrorKind::WriteZero, io::ErrorKind::BrokenPipe] {
                let mut transport = FrameTransport {
                    failure: Some((limit, kind)),
                    ..Default::default()
                };
                let (result, sequence) = if mode_aware {
                    let mut writer =
                        PacketIoWriter::new(&mut transport, CompressionAlgorithm::None).unwrap();
                    writer.set_sequence(255);
                    let result = writer.write_packet(&payload);
                    (result, writer.sequence())
                } else {
                    let mut writer = PacketWriter::with_sequence(&mut transport, 255);
                    let result = writer.write_packet(&payload);
                    (result, writer.sequence())
                };
                assert!(matches!(result, Err(PacketError::Io(error)) if error.kind() == kind));
                assert_eq!(sequence, if limit >= MaxPayloadLen + 4 { 0 } else { 255 });
                assert_eq!(transport.bytes, expected[..limit]);
            }
        }
    }
}

#[test]
fn frame_writes_keep_scalar_only_transports_supported() {
    struct ScalarOnly(Vec<u8>);
    impl Write for ScalarOnly {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let count = bytes.len().min(2);
            self.0.extend_from_slice(&bytes[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut writer =
        PacketIoWriter::new(ScalarOnly(Vec::new()), CompressionAlgorithm::None).unwrap();
    writer.write_packet(b"abc").unwrap();
    assert_eq!(writer.sequence(), 1);
    assert_eq!(writer.into_inner().0, [3, 0, 0, 0, b'a', b'b', b'c']);
}

#[test]
fn test_packet_io_write_compressed_batches_at_one_mib() {
    let mut writer =
        PacketIoWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::Zlib).unwrap();
    writer
        .write_packet_buffer(&vec![b'A'; 16 * 1024 * 1024])
        .unwrap();
    writer.flush().unwrap();
    let encoded = writer.into_inner().into_inner();
    let header = CompressedHeader::decode(encoded[..7].try_into().unwrap());
    assert_eq!(header.sequence, 0);
    assert_eq!(header.uncompressed_len, MAX_COMPRESSED_BATCH_SIZE);
    assert!(header.compressed_len < header.uncompressed_len);
    assert!(encoded.len() >= 7 + header.compressed_len);
}

#[test]
fn test_packet_io_read_uncompressed() {
    let mut reader =
        PacketIoReader::new(Cursor::new(vec![1, 0, 0, 0, 1]), CompressionAlgorithm::None).unwrap();
    assert_eq!(reader.read_packet().unwrap(), vec![1]);
    assert_eq!(reader.sequence(), 1);

    let mut encoded = vec![0; MaxPayloadLen + 9];
    encoded[..4].copy_from_slice(&[0xff, 0xff, 0xff, 0]);
    encoded[MaxPayloadLen + 4..MaxPayloadLen + 8].copy_from_slice(&[1, 0, 0, 1]);
    encoded[MaxPayloadLen + 8] = 0x0a;
    let mut reader = PacketIoReader::new(Cursor::new(encoded), CompressionAlgorithm::None).unwrap();
    let payload = reader.read_packet().unwrap();
    assert_eq!(reader.sequence(), 2);
    assert_eq!(payload.len(), MaxPayloadLen + 1);
    assert_eq!(payload[MaxPayloadLen], 0x0a);
}

#[test]
fn test_packet_io_read_compressed_short() {
    let bytes = vec![
        0x27, 0, 0, 0, 0, 0, 0, 0x23, 0, 0, 0, 0x03, 0, 0x01, 0x73, 0x65, 0x6c, 0x65, 0x63, 0x74,
        0x20, 0x40, 0x40, 0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x5f, 0x63, 0x6f, 0x6d, 0x6d,
        0x65, 0x6e, 0x74, 0x20, 0x6c, 0x69, 0x6d, 0x69, 0x74, 0x20, 0x31,
    ];
    let mut reader = PacketIoReader::new(Cursor::new(bytes), CompressionAlgorithm::Zlib).unwrap();
    assert_eq!(
        reader.read_packet().unwrap(),
        b"\x03\x00\x01select @@version_comment limit 1"
    );
    assert_eq!(
        (reader.sequence(), reader.compressed_sequence()),
        (1, Some(1))
    );
}

#[test]
fn test_packet_io_read_zlib() {
    let bytes = vec![
        0x39, 0, 0, 0, 0x49, 0, 0, 0x78, 0x5e, 0x73, 0x65, 0x60, 0x60, 0x60, 0x0e, 0x76, 0xf5,
        0x71, 0x75, 0x0e, 0x51, 0x30, 0x54, 0xd0, 0xd7, 0x52, 0x48, 0x4c, 0x4a, 0x4e, 0x49, 0x4d,
        0x4b, 0xcf, 0xc8, 0xcc, 0xca, 0xce, 0xc9, 0xcd, 0xcb, 0x2f, 0x28, 0x2c, 0x2a, 0x2e, 0x29,
        0x2d, 0x2b, 0xaf, 0xa8, 0xac, 0x8a, 0xc7, 0x2d, 0xa5, 0xa0, 0xa5, 0x0f, 0, 0x59, 0xd8,
        0x1a, 0x09,
    ];
    let mut reader = PacketIoReader::new(Cursor::new(bytes), CompressionAlgorithm::Zlib).unwrap();
    assert_eq!(reader.read_packet().unwrap(), QUERY_PAYLOAD);
}

#[test]
fn test_packet_io_read_zstd() {
    let bytes = vec![
        0x40, 0, 0, 0, 0x49, 0, 0, 0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x49, 0xbd, 0x01, 0, 0xf4, 0x02,
        0x45, 0, 0, 0, 0x03, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54, 0x20, 0x31, 0x20, 0x2f, 0x2a,
        0x20, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e,
        0x6f, 0x70, 0x71, 0x72, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0x5f, 0x20, 0x2a,
        0x2f, 0x01, 0, 0x74, 0x7b, 0x96, 0x01,
    ];
    let mut reader = PacketIoReader::new(Cursor::new(bytes), CompressionAlgorithm::Zstd).unwrap();
    assert_eq!(reader.read_packet().unwrap(), QUERY_PAYLOAD);
}

/// Go `TestCompressedWriterShort` and `TestCompressedWriterThreshold`
/// (8947a33f183): an envelope up to `minCompressLength` is sent verbatim,
/// one byte more is compressed, for both codecs.
#[test]
fn test_compressed_writer_short_and_threshold() {
    // Go master's `minCompressLength`; MySQL's own is 50.
    assert_eq!(MIN_COMPRESS_LENGTH, 512);
    for algorithm in [CompressionAlgorithm::Zlib, CompressionAlgorithm::Zstd] {
        for payload in [b"test_short".to_vec(), vec![b'a'; MIN_COMPRESS_LENGTH]] {
            let mut writer = CompressedWriter::new(Cursor::new(Vec::new()), algorithm).unwrap();
            writer.write_bytes(&payload).unwrap();
            writer.flush_envelope().unwrap();
            let encoded = writer.into_inner().into_inner();
            let header = CompressedHeader::decode(encoded[..7].try_into().unwrap());
            assert_eq!((header.compressed_len, header.uncompressed_len), (payload.len(), 0));
            assert_eq!(&encoded[7..], payload);
        }

        let payload = vec![b'a'; MIN_COMPRESS_LENGTH + 1];
        let mut writer = CompressedWriter::new(Cursor::new(Vec::new()), algorithm).unwrap();
        writer.write_bytes(&payload).unwrap();
        writer.flush_envelope().unwrap();
        let encoded = writer.into_inner().into_inner();
        let header = CompressedHeader::decode(encoded[..7].try_into().unwrap());
        assert_eq!(header.uncompressed_len, MIN_COMPRESS_LENGTH + 1);
        assert!(encoded.len() < MIN_COMPRESS_LENGTH);
        assert_eq!(read_all_compressed(encoded, algorithm, payload.len()), payload);
    }
}

#[test]
fn zlib_reused_encoder_switches_between_stored_and_compressed_envelopes() {
    let mut seed = 0x1a9dfb3_u32;
    let random: Vec<_> = (0..65_536)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    let repeated = random[..16_384].repeat(4);
    let short = b"result packet ".repeat(40);
    let mut writer = CompressedWriter::new(Vec::new(), CompressionAlgorithm::Zlib).unwrap();
    let inputs = [
        (random.as_slice(), false),
        (short.as_slice(), true),
        (repeated.as_slice(), true),
        (&random[..513], false),
        (&random[..600], false),
        (short.as_slice(), true),
        (random.as_slice(), false),
    ];
    for (sequence, (input, compressible)) in inputs.into_iter().enumerate() {
        let at = writer.get_ref().len();
        writer.write_bytes(input).unwrap();
        writer.flush_envelope().unwrap();
        let header = CompressedHeader::decode(writer.get_ref()[at..at + 7].try_into().unwrap());
        assert_eq!(usize::from(header.sequence), sequence);
        assert_eq!(header.uncompressed_len, input.len());
        if compressible {
            assert!(header.compressed_len < input.len() / 2);
        } else {
            assert!(header.compressed_len >= input.len());
        }
    }
    let mut reader = CompressedReader::new(Cursor::new(writer.into_inner()), CompressionAlgorithm::Zlib).unwrap();
    for (input, _) in inputs {
        let mut decoded = vec![0; input.len()];
        assert_eq!(reader.read_bytes(&mut decoded).unwrap(), input.len());
        assert_eq!(decoded, input);
    }
}

#[test]
fn compressed_batch_flushes_only_when_input_crosses_one_mib() {
    let mut writer =
        CompressedWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::Zlib).unwrap();
    writer
        .write_bytes(&vec![b'x'; MAX_COMPRESSED_BATCH_SIZE])
        .unwrap();
    assert!(writer.get_ref().get_ref().is_empty());
    writer.write_bytes(b"y").unwrap();
    assert!(!writer.get_ref().get_ref().is_empty());
    assert_eq!(writer.compressed_sequence(), 1);
}

/// Go `TestCompressedReaderRejectsABrokenPacket`'s zlib cases
/// (8947a33f183): `readZlibPayload` reads no more than the header's length
/// and refuses bytes after the stream's end or a bad checksum.
#[test]
fn compressed_reader_rejects_a_broken_zlib_payload() {
    let payload = b"abc".repeat(1000);
    let mut compressed = Vec::new();
    {
        let mut encoder = flate2::write::ZlibEncoder::new(&mut compressed, flate2::Compression::default());
        encoder.write_all(&payload).unwrap();
        encoder.finish().unwrap();
    }
    let packet = |uncompressed_len: usize, body: &[u8]| {
        let mut bytes = CompressedHeader { compressed_len: body.len(), sequence: 0, uncompressed_len }
            .encode()
            .unwrap()
            .to_vec();
        bytes.extend_from_slice(body);
        bytes
    };
    let read = |bytes: Vec<u8>| {
        let mut reader = CompressedReader::new(Cursor::new(bytes), CompressionAlgorithm::Zlib).unwrap();
        reader.read_bytes(&mut [0; 4]).unwrap_err().to_string()
    };
    assert!(read(packet(16, &compressed)).contains("the header says 16"));
    let mut trailing = compressed.clone();
    trailing.push(b'x');
    assert!(read(packet(payload.len(), &trailing)).contains("1 bytes after the end"));
    let mut corrupt = compressed.clone();
    *corrupt.last_mut().unwrap() ^= 0xff;
    read(packet(payload.len(), &corrupt));
    assert_eq!(read_all_compressed(packet(payload.len(), &compressed), CompressionAlgorithm::Zlib, payload.len()), payload);
}

/// Go `TestCompressedReaderRejectsABrokenPacket`'s zstd cases:
/// `readZstdPayload` decodes no more than the header's length and refuses a
/// payload of another length.
#[test]
fn compressed_reader_rejects_a_broken_zstd_payload() {
    let payload = b"abc".repeat(1000);
    let compressed = zstd::stream::encode_all(&payload[..], 3).unwrap();
    let packet = |uncompressed_len: usize, body: &[u8]| {
        let mut bytes = CompressedHeader { compressed_len: body.len(), sequence: 0, uncompressed_len }
            .encode()
            .unwrap()
            .to_vec();
        bytes.extend_from_slice(body);
        bytes
    };
    let read = |bytes: Vec<u8>| {
        let mut reader = CompressedReader::new(Cursor::new(bytes), CompressionAlgorithm::Zstd).unwrap();
        reader.read_bytes(&mut [0; 4]).unwrap_err().to_string()
    };
    assert_eq!(read(packet(16, &compressed)), "packet I/O failed: zstd payload is larger than the header says 16");
    assert_eq!(read(packet(4000, &compressed)), "packet I/O failed: zstd payload is 3000 bytes, the header says 4000");
    // A few kilobytes that decode to 256 MiB stop at the header's length.
    let bomb = {
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        let zeros = vec![0; 1 << 20];
        for _ in 0..256 {
            encoder.write_all(&zeros).unwrap();
        }
        encoder.finish().unwrap()
    };
    assert!(bomb.len() < 64 << 10, "{}", bomb.len());
    let start = std::time::Instant::now();
    assert_eq!(read(packet(1 << 20, &bomb)), "packet I/O failed: zstd payload is larger than the header says 1048576");
    eprintln!("the bomb was refused in {:?}", start.elapsed());
    assert_eq!(read_all_compressed(packet(payload.len(), &compressed), CompressionAlgorithm::Zstd, payload.len()), payload);
}

#[test]
fn test_compressed_writer_long_zlib_and_zstd() {
    for (algorithm, payload, expected_len) in [
        (
            CompressionAlgorithm::Zlib,
            b"test_zlib ".repeat(200),
            None::<usize>,
        ),
        (
            CompressionAlgorithm::Zstd,
            b"test_zstd ".repeat(200),
            None,
        ),
    ] {
        let mut writer = CompressedWriter::new(Cursor::new(Vec::new()), algorithm).unwrap();
        writer.write_bytes(&payload).unwrap();
        writer.flush_envelope().unwrap();
        let encoded = writer.into_inner().into_inner();
        let header = CompressedHeader::decode(encoded[..7].try_into().unwrap());
        assert_eq!(header.sequence, 0);
        assert_eq!(header.uncompressed_len, 2000);
        assert_eq!(header.compressed_len, encoded.len() - 7);
        assert!(header.compressed_len < header.uncompressed_len);
        if let Some(expected_len) = expected_len {
            assert_eq!(header.compressed_len, expected_len);
        }
        assert_eq!(
            read_all_compressed(encoded, algorithm, payload.len()),
            payload
        );
    }
}

#[test]
fn test_compressed_reader_short() {
    let bytes = vec![
        0x25, 0, 0, 0, 0, 0, 0, 0x21, 0, 0, 0, 0x03, 0x73, 0x65, 0x6c, 0x65, 0x63, 0x74, 0x20,
        0x40, 0x40, 0x76, 0x65, 0x72, 0x73, 0x69, 0x6f, 0x6e, 0x5f, 0x63, 0x6f, 0x6d, 0x6d, 0x65,
        0x6e, 0x74, 0x20, 0x6c, 0x69, 0x6d, 0x69, 0x74, 0x20, 0x31,
    ];
    let decoded = read_all_compressed(bytes, CompressionAlgorithm::Zlib, 37);
    assert_eq!(&decoded[..4], &[0x21, 0, 0, 0]);
    assert_eq!(&decoded[4..], b"\x03select @@version_comment limit 1");
}

#[test]
fn test_compressed_reader_long_zlib_and_zstd() {
    let zlib = vec![
        0x19, 0, 0, 0, 0x9c, 0, 0, 0x78, 0x5e, 0x9b, 0xc1, 0xc0, 0xc0, 0xc0, 0x1c, 0xec, 0xea,
        0xe3, 0xea, 0x1c, 0xa2, 0xa0, 0xe4, 0x38, 0xa8, 0x80, 0x12, 0, 0xbe, 0xe6, 0x26, 0xce,
    ];
    let zstd = vec![
        0x1f, 0, 0, 0, 0x9c, 0, 0, 0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x9c, 0xb5, 0, 0, 0x78, 0x98, 0,
        0, 0, 0x03, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54, 0x20, 0x22, 0x41, 0x22, 0x01, 0, 0x0a,
        0x0a, 0x28, 0x01,
    ];
    for (algorithm, bytes) in [
        (CompressionAlgorithm::Zlib, zlib),
        (CompressionAlgorithm::Zstd, zstd),
    ] {
        let decoded = read_all_compressed(bytes, algorithm, 156);
        assert_eq!(&decoded[..4], &[0x98, 0, 0, 0]);
        assert_eq!(&decoded[4..], compressed_long_expected());
    }
}

#[test]
fn test_inner_and_compressed_sequences_are_independent_then_flush_syncs() {
    let mut writer =
        PacketIoWriter::new(Cursor::new(Vec::new()), CompressionAlgorithm::Zlib).unwrap();
    writer.set_sequence(7);
    writer.set_compressed_sequence(23);
    writer.write_packet(b"select 1").unwrap();
    assert_eq!(
        (writer.sequence(), writer.compressed_sequence()),
        (8, Some(23))
    );
    writer.flush().unwrap();
    assert_eq!(
        (writer.sequence(), writer.compressed_sequence()),
        (24, Some(24))
    );
    assert_eq!(writer.get_ref().get_ref()[3], 23);
}

#[test]
fn test_sub_header_with_wrong_sequence_number() {
    let bytes = vec![
        0x0e, 0, 0, 0, 0, 0, 0, 0x0a, 0, 0, 0x01, 0x03, 0x73, 0x65, 0x6c, 0x65, 0x63, 0x74, 0x20,
        0x31, 0x3b,
    ];
    let mut reader = PacketIoReader::new(Cursor::new(bytes), CompressionAlgorithm::Zlib).unwrap();
    assert_eq!(reader.read_packet().unwrap(), b"\x03select 1;");
    assert_eq!(
        (reader.sequence(), reader.compressed_sequence()),
        (1, Some(1))
    );
}

#[test]
fn uncompressed_inner_and_compressed_outer_sequence_mismatches_remain_errors() {
    let mut reader = PacketIoReader::new(
        Cursor::new(vec![1, 0, 0, 1, b'x']),
        CompressionAlgorithm::None,
    )
    .unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::InvalidSequence {
            expected: 0,
            received: 1
        })
    ));

    let mut reader = PacketIoReader::new(
        Cursor::new(vec![0, 0, 0, 1, 0, 0, 0]),
        CompressionAlgorithm::Zlib,
    )
    .unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::InvalidCompressedSequence {
            expected: 0,
            received: 1
        })
    ));
}

#[test]
fn empty_envelope_does_not_end_the_compressed_inner_stream() {
    let bytes = vec![
        // Empty outer envelope, sequence 0.
        0, 0, 0, 0, 0, 0, 0,
        // Verbatim outer envelope containing an empty inner packet, sequence 1.
        4, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
    ];
    let mut reader = PacketIoReader::new(Cursor::new(bytes), CompressionAlgorithm::Zlib).unwrap();
    assert_eq!(reader.read_packet().unwrap(), Vec::<u8>::new());
    assert_eq!(
        (reader.sequence(), reader.compressed_sequence()),
        (1, Some(2))
    );
}

#[test]
fn clean_eof_and_truncated_headers_remain_distinct() {
    let mut reader =
        PacketIoReader::new(Cursor::new(Vec::new()), CompressionAlgorithm::None).unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::EndOfStream)
    ));

    let mut reader =
        PacketIoReader::new(Cursor::new(vec![1, 0]), CompressionAlgorithm::None).unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof
    ));

    let mut reader =
        PacketIoReader::new(Cursor::new(Vec::new()), CompressionAlgorithm::Zlib).unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::EndOfStream)
    ));

    let mut reader =
        PacketIoReader::new(Cursor::new(vec![1, 0]), CompressionAlgorithm::Zlib).unwrap();
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof
    ));
}

#[test]
fn packet_limit_is_checked_after_header_sequence_and_before_payload_read() {
    let mut reader =
        PacketIoReader::new(Cursor::new(vec![3, 0, 0, 0]), CompressionAlgorithm::None).unwrap();
    reader.set_max_allowed_packet(2);
    assert!(matches!(
        reader.read_packet(),
        Err(PacketError::PacketTooLarge {
            accumulated: 3,
            max_allowed: 2
        })
    ));
    assert_eq!(reader.sequence(), 1);
}

#[test]
fn legacy_uncompressed_facades_and_sequence_wrap_remain_compatible() {
    let mut writer = PacketWriter::with_sequence(Cursor::new(Vec::new()), u8::MAX);
    writer.write_packet(b"ok").unwrap();
    assert_eq!(writer.sequence(), 0);
    let encoded = writer.into_inner().into_inner();
    let mut reader = PacketReader::new(Cursor::new(encoded));
    reader.set_sequence(u8::MAX);
    assert_eq!(reader.read_packet().unwrap(), b"ok");
    assert_eq!(reader.sequence(), 0);
    assert_eq!(DEFAULT_MAX_ALLOWED_PACKET, 64 << 20);
    assert_eq!(MAX_COMPRESSED_BATCH_SIZE, 1 << 20);
}

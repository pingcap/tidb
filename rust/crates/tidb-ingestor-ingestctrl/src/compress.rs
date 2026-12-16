// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ingestor/ingestctrl/compress.go`.
use std::io::{Read, Write};

use tidb_compress::{GzipReaderPool, GzipWriterPool};

/// Go `gzipCompressor`.
pub struct GzipCompressor;
impl GzipCompressor {
    /// Go `gzipCompressor.Type`.
    pub fn type_name(&self) -> &'static str {
        "gzip"
    }
    /// Go `gzipCompressor.Do`: a pooled gzip writer, reset onto `output`.
    pub fn compress<W: Write + Send + 'static>(&self, output: W, input: &[u8]) -> std::io::Result<()> {
        let mut z = GzipWriterPool.get();
        z.reset(output);
        let result = z.write_all(input).and_then(|()| z.close());
        GzipWriterPool.put(z);
        result
    }
}
/// Go `gzipDecompressor`.
pub struct GzipDecompressor;
impl GzipDecompressor {
    /// Go `gzipDecompressor.Type`.
    pub fn type_name(&self) -> &'static str {
        "gzip"
    }
    /// Go `gzipDecompressor.Do`: a pooled gzip reader, reset onto `input`.
    pub fn decompress<R: Read + Send + 'static>(&self, input: R) -> std::io::Result<Vec<u8>> {
        let mut z = GzipReaderPool.get();
        if let Err(error) = z.reset(input) {
            GzipReaderPool.put(z);
            return Err(error);
        }
        let mut output = Vec::new();
        let result = z.read_to_end(&mut output).map(|_| output);
        let _ = z.close();
        GzipReaderPool.put(z);
        result
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    /// A writer whose bytes the test reads back after the pooled stream lets
    /// it go.
    struct Shared(std::sync::Arc<tidb_goruntime::sync::Mutex<Vec<u8>>>);
    impl Write for Shared {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    /// Go `TestGzipCompressor input fixture`.
    fn input() -> Vec<u8> {
        let mut n = 1u64;
        (0..1 << 20)
            .map(|_| {
                n ^= n << 13;
                n ^= n >> 7;
                n ^= n << 17;
                n as u8
            })
            .collect()
    }
    /// Go `TestGzipCompressor`.
    #[test]
    fn test_gzip_compressor() {
        let input = input();
        assert_eq!(GzipCompressor.type_name(), "gzip");
        let compressed = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        GzipCompressor.compress(Shared(std::sync::Arc::clone(&compressed)), &input).unwrap();
        let compressed = compressed.lock().unwrap().clone();
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(&compressed[..])
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(input, decoded);
    }
    /// Go `TestGzipDecompressor`.
    #[test]
    fn test_gzip_decompressor() {
        assert_eq!(GzipDecompressor.type_name(), "gzip");
        let input = input();
        let mut compressed = Vec::new();
        flate2::read::GzEncoder::new(&input[..], flate2::Compression::default())
            .read_to_end(&mut compressed)
            .unwrap();
        assert_eq!(GzipDecompressor.decompress(std::io::Cursor::new(compressed.clone())).unwrap(), input);
        assert!(GzipDecompressor.decompress(&b"invalid"[..]).is_err());
        compressed.pop();
        assert!(GzipDecompressor.decompress(std::io::Cursor::new(compressed)).is_err());
    }
}

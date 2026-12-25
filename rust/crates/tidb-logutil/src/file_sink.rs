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

//! The sinks `logutil`'s loggers write to: `pingcap/log`'s rotating file or a
//! raw stream.

use std::io::{self, Write};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_log::RotatingFile;

/// A log sink: either a rotating file or a raw stream (stdout/stderr).
pub enum Sink {
    /// Rotating file writer (lumberjack semantics).
    File(RotatingFile),
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

/// Shared, thread-safe sink handle. Loggers writing to the same filename
/// share one handle (the Go tests assert syncer identity).
pub type SharedSink = Arc<Mutex<Sink>>;

impl Sink {
    /// Writes one encoded log line, dropping write errors.
    pub fn write_line(&mut self, line: &str) {
        let _ = self.write_bytes(line.as_bytes());
    }

    /// Writes encoded bytes (zap `WriteSyncer.Write`).
    pub fn write_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Sink::File(f) => f.write(bytes),
            Sink::Stdout => io::stdout().write_all(bytes),
            Sink::Stderr => io::stderr().write_all(bytes),
        }
    }

    /// Flushes the sink (zap `WriteSyncer.Sync`; lumberjack has none, so zap's
    /// `AddSync` gives the file an empty one).
    pub fn sync(&mut self) -> io::Result<()> {
        match self {
            Sink::File(_) => Ok(()),
            Sink::Stdout => io::stdout().flush(),
            Sink::Stderr => io::stderr().flush(),
        }
    }
}

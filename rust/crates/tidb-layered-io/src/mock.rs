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

//! A file in memory, for the tests of the layers over a file.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use crate::{CloseWrite, ReadAt, ReadAtResult};

/// A file in memory. Its clones are handles of the one file.
#[derive(Clone, Default)]
pub struct MemoryFile(Arc<Mutex<Vec<u8>>>);

impl MemoryFile {
    /// A file that holds `bytes`.
    #[must_use]
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(Arc::new(Mutex::new(bytes.into())))
    }

    /// The file's whole content.
    #[must_use]
    pub fn bytes(&self) -> Vec<u8> {
        self.0.lock().expect("memory file").clone()
    }
}

impl Write for MemoryFile {
    fn write(&mut self, source: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("memory file").write(source)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl CloseWrite for MemoryFile {
    fn close(self) -> io::Result<()> {
        Ok(())
    }
}

impl ReadAt for MemoryFile {
    fn read_at(&self, destination: &mut [u8], offset: i64) -> ReadAtResult {
        let bytes = self.0.lock().expect("memory file");
        let held = usize::try_from(offset).ok().and_then(|offset| bytes.get(offset..)).unwrap_or_default();
        let copied = destination.len().min(held.len());
        destination[..copied].copy_from_slice(&held[..copied]);
        if copied < destination.len() {
            ReadAtResult::eof(copied)
        } else {
            ReadAtResult::ok(copied)
        }
    }
}

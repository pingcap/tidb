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

//! Go `pkg/executor/sortexec/sort_util.go`: the read cursor of a run on disk,
//! which a sort's and a TopN's runs share.

use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::{DataInDiskByChunks, DiskError};
use tidb_chunk::row::Row;

use crate::ExecError;

/// Go `dataCursor`: a place in a run on disk, one chunk of which is in memory.
#[derive(Default)]
pub(crate) struct DataCursor {
    /// The chunks read so far.
    read: usize,
    chunk: Option<Chunk>,
    row: usize,
}

impl DataCursor {
    /// Go `reloadCursor`, when the chunk in memory has no row left: whether the
    /// run has a row at the cursor.
    pub(crate) fn reload_cursor(&mut self, in_disk: &mut DataInDiskByChunks) -> Result<bool, ExecError> {
        while self.chunk.as_ref().is_none_or(|chunk| self.row >= chunk.num_rows()) {
            if self.read >= in_disk.num_chunks() {
                self.chunk = None;
                return Ok(false);
            }
            self.chunk = Some(in_disk.get_chunk(self.read).map_err(spill_error)?);
            self.read += 1;
            self.row = 0;
        }
        Ok(true)
    }

    /// How many chunks it has read.
    pub(crate) fn chunks_read(&self) -> usize {
        self.read
    }

    /// The row at the cursor, which [`Self::reload_cursor`] found.
    pub(crate) fn current(&self) -> Row<'_> {
        self.chunk.as_ref().expect("positioned chunk").get_row(self.row)
    }

    /// Go `next`.
    pub(crate) fn next(&mut self) {
        self.row += 1;
    }
}

/// A failure of the spill file.
pub(crate) fn spill_error(error: DiskError) -> ExecError {
    ExecError::SpillFailed(error.to_string())
}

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

//! Sources for the tests of executors.

use tidb_chunk::{chunk::Chunk, row::Row};

use crate::{BaseExecutorV2, ExecError, Executor};

/// A test-only source that emits one prebuilt chunk, then EOF.
pub struct OneChunkSource {
    /// The executor's schema and chunk sizes.
    pub meta: BaseExecutorV2,
    /// The chunk that is still to be answered.
    pub data: Option<Chunk>,
}

impl Executor for OneChunkSource {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if let Some(data) = self.data.take() {
            for r in 0..data.num_rows() {
                req.append_row(data.get_row(r));
            }
        }
        Ok(())
    }
    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn base(&self) -> &BaseExecutorV2 {
        &self.meta
    }
}

/// Opens `exec`, reads every row of its answer with `read`, and closes it.
pub fn drain<T>(exec: &mut dyn Executor, mut read: impl FnMut(Row<'_>) -> T) -> Vec<T> {
    exec.open().unwrap();
    let mut out = Vec::new();
    let mut req = exec.new_chunk();
    loop {
        exec.next(&mut req).unwrap();
        if req.num_rows() == 0 {
            break;
        }
        out.extend((0..req.num_rows()).map(|row| read(req.get_row(row))));
    }
    exec.close().unwrap();
    out
}

/// The integers of a row.
pub fn int_row(row: Row<'_>) -> Vec<Option<i64>> {
    (0..row.len()).map(|column| (!row.is_null(column)).then(|| row.get_int64(column))).collect()
}

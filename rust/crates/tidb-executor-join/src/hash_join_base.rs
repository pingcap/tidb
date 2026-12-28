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

//! Go `pkg/executor/join/hash_join_base.go`: what both hash joins' build
//! sides do.

use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

/// Where [`fetch_build_side_rows`] gets its chunks and leaves them.
pub(crate) trait BuildSideRows {
    type Error: From<ExecError>;

    /// Go `checkAndSpillRowTableIfNeeded`, which v1 calls without a helper.
    fn check_and_spill_row_table_if_needed(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Go `ChunkAllocPool.Alloc`.
    fn alloc(&mut self, build_side_exec: &dyn Executor) -> Result<Chunk, Self::Error>;

    /// Go `chkCh <- chk`.
    fn send(&mut self, chunk: Chunk) -> Result<(), Self::Error>;
}

/// Go `buildWorkerBase.fetchBuildSideRows`: hands every chunk of the build
/// side to `rows`.
pub(crate) fn fetch_build_side_rows<R: BuildSideRows>(
    build_side_exec: &mut dyn Executor,
    memory: &StatementMemory,
    tracker: &Arc<Tracker>,
    rows: &mut R,
) -> Result<(), R::Error> {
    let mut injected = Ok(());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue30289", |value| {
        if value.bool() {
            injected = Err(ExecError::internal("issue30289 build return error"));
        }
    });
    injected?;
    let mut stop = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue42662_1", |value| {
        if value.bool() {
            if memory.session_tracker().session_id.load(std::sync::atomic::Ordering::SeqCst) != 0 {
                // consume 170MB memory, this sql should be tracked into MemoryTop1Tracker
                let _ = tracker.consume(170 * 1024 * 1024);
            }
            stop = true;
        }
    });
    if stop {
        return Ok(());
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue51998", |value| {
        if value.bool() {
            tidb_goruntime::proc::sleep(std::time::Duration::from_secs(2));
        }
    });
    loop {
        rows.check_and_spill_row_table_if_needed()?;
        crate::issue59377_intest()?;
        crate::trigger_intest(2)?;
        let mut chunk = rows.alloc(build_side_exec)?;
        let mut fetched = build_side_exec.next(&mut chunk);
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue51998", |value| {
            if value.bool() {
                fetched = Err(ExecError::internal("issue51998 build return error"));
            }
        });
        fetched?;
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/errorFetchBuildSideRowsMockOOMPanic");
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
        if chunk.num_rows() == 0 {
            return Ok(());
        }
        rows.send(chunk)?;
    }
}

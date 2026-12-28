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

//! Go `HashJoinV2Exec.fetchAndBuildHashTable` and `BuildWorkerV2`: bounded
//! input admission, disjoint worker partitions, then merged-table linking.
//!
//! The coordinator is the fetcher and owns the build child; only owned chunks
//! cross queues. Go counts a chunk's use in `fetcherAndWorkerSyncer`; here the
//! worker sends the chunk back, which both reuses it and tells the fetcher
//! that it was consumed. A spill waits for every admitted chunk before the
//! coordinator borrows the workers' tables.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_chunk::{chunk::Chunk, chunk_in_disk::DataInDiskByChunks};
use tidb_codec::JoinKeyColumns;
use tidb_datatype::FieldType;
use tidb_driver_error::panic_recovery::{recover_and_log, recover_worker_panic};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::select_biased;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::worker_pool::LanePool;
use tidb_logutil::log_wait_group_panic;
use tidb_variable::mem_quota::StatementMemory;

use super::spill::{HashJoinSpill, SPILL_CHUNK_SIZE};
use super::{BuildWorkerV2, HashJoinV2Exec};
use crate::hash_table_v2::SharedHashTableSlots;
use crate::join_row_table::{RowLayoutMeta, RowTable, RowTableSegment};
use crate::row_table_builder::{BuildContext, BuildFilter, PartitionInfo, RowTableBuildError};
use crate::stats::SharedHashJoinRuntimeStatsV2;

/// Where a build round's rows come from: Go `HashJoinV2Exec.inRestore`.
pub enum BuildInput<'a> {
    /// The open build child, read through `Next`.
    Child(&'a mut dyn Executor),
    /// Go `restoredBuildInDisk`: one spilled file for each worker.
    Restored {
        /// The files, closed once their worker has read them.
        files: Vec<DataInDiskByChunks>,
        /// The columns of a spilled build chunk.
        fields: Vec<FieldType>,
    },
}

/// What one build worker writes. Its worker holds the lock for one chunk at a
/// time; the fetcher takes it only while no chunk is admitted.
type WorkerState = Arc<Mutex<(BuildWorkerV2, Vec<Option<RowTable>>)>>;

/// Locks every worker's tables, which no worker uses while the fetcher spills.
fn spill_rows(states: &[WorkerState], spill: &mut HashJoinSpill, remaining_only: bool) -> Result<(), ExecError> {
    let mut locked: Vec<_> = states
        .iter()
        .map(|state| state.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
        .collect();
    let mut tables: Vec<_> = locked.iter_mut().map(|state| state.1.as_mut_slice()).collect();
    spill.spill_rows(&mut tables, None, remaining_only)
}

fn build_error(error: RowTableBuildError) -> ExecError {
    match error {
        RowTableBuildError::Expression(error) => ExecError::Eval(error),
        RowTableBuildError::Killed(error) => ExecError::Killed(error),
        other => ExecError::internal(other.to_string()),
    }
}

/// A build worker's goroutine: what Go's `BuildWorkerV2` reaches through
/// `HashJoinCtx`, and the queues of `splitAndAppendToRowTable`.
#[derive(Clone)]
struct BuildWorkerRun {
    meta: Arc<RowLayoutMeta>,
    partition: PartitionInfo,
    key_serializer: Arc<JoinKeyColumns>,
    build_filter: Option<BuildFilter>,
    memory_tracker: Arc<tidb_memory::Tracker>,
    memory: StatementMemory,
    stats: Option<SharedHashJoinRuntimeStatsV2>,
    /// Go `srcChkCh`.
    input: Receiver<Chunk>,
    /// The consumed chunks on their way back.
    consumed: Sender<Chunk>,
    /// Go `errCh`.
    errors: Sender<ExecError>,
    /// Disconnected once the fetcher gave up.
    close: Receiver<()>,
    killed: Receiver<()>,
}

impl BuildWorkerRun {
    fn build_context(&self) -> BuildContext<'_> {
        let mut context = BuildContext::new(&self.meta, self.partition, &self.key_serializer);
        context.build_filter = self.build_filter.as_ref();
        context.memory_tracker = Some(&self.memory_tracker);
        context.sql_killer = Some(self.memory.sql_killer());
        context
    }

    /// The next admitted chunk, or `None` when the round is over.
    fn next_chunk(&self) -> Result<Option<Chunk>, ExecError> {
        let chunk = select_biased! {
            recv(self.close) -> _ => None,
            recv(self.killed) -> _ => None,
            recv(self.input) -> chunk => chunk.ok(),
        };
        self.memory.check().map_err(ExecError::from)?;
        Ok(chunk)
    }

    /// Go `fetcherAndWorkerSyncer.Done()`; `false` when the round is over.
    fn done(&self, mut chunk: Chunk) -> Result<bool, ExecError> {
        self.memory.check().map_err(ExecError::from)?;
        chunk.reset();
        let sent = select_biased! {
            recv(self.close) -> _ => false,
            recv(self.killed) -> _ => false,
            send(self.consumed, chunk) -> sent => sent.is_ok(),
        };
        self.memory.check().map_err(ExecError::from)?;
        Ok(sent)
    }

    /// Go `splitPartitionAndAppendToRowTableForRestore`: every admission lets
    /// the worker read one chunk of its own file.
    fn split_partition_and_append_to_row_table_for_restore(
        &self,
        state: &WorkerState,
        mut in_disk: DataInDiskByChunks,
        fields: &[FieldType],
        cost: &mut Duration,
    ) -> Result<(), ExecError> {
        let mut context = self.build_context();
        let mut restored_chk_buf = Chunk::new_chunk_with_capacity(fields, SPILL_CHUNK_SIZE);
        for index in 0..in_disk.num_chunks() {
            let Some(token) = self.next_chunk()? else { break };
            in_disk
                .fill_chunk(index, &mut restored_chk_buf)
                .map_err(|error| ExecError::SpillFailed(error.to_string()))?;
            crate::trigger_intest(3)?;
            {
                let mut state = state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let (worker, row_tables) = &mut *state;
                let started = Instant::now();
                worker
                    .process_one_restored_chunk(&restored_chk_buf, &mut context, row_tables)
                    .map_err(build_error)?;
                *cost += started.elapsed();
            }
            if !self.done(token)? {
                break;
            }
        }
        Ok(())
    }

    /// Go `splitPartitionAndAppendToRowTable`.
    fn split_partition_and_append_to_row_table(
        &self,
        state: &WorkerState,
        cost: &mut Duration,
    ) -> Result<(), ExecError> {
        let mut context = self.build_context();
        while let Some(chunk) = self.next_chunk()? {
            crate::trigger_intest(5)?;
            {
                let mut state = state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let (worker, row_tables) = &mut *state;
                let started = Instant::now();
                let processed = worker.process_one_chunk(&chunk, &mut context, row_tables);
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/splitPartitionPanic");
                *cost += started.elapsed();
                processed.map_err(build_error)?;
            }
            if !self.done(chunk)? {
                break;
            }
        }
        Ok(())
    }

    /// The goroutine `splitAndAppendToRowTable` starts for one worker.
    fn run(self, state: &WorkerState, restored: Option<(DataInDiskByChunks, Arc<[FieldType]>)>) -> Result<(), ExecError> {
        let mut cost = Duration::ZERO;
        let result = recover_and_log(log_wait_group_panic, || match restored {
            Some((in_disk, fields)) => {
                self.split_partition_and_append_to_row_table_for_restore(state, in_disk, &fields, &mut cost)
            }
            None => self.split_partition_and_append_to_row_table(state, &mut cost),
        });
        if let Some(stats) = &self.stats {
            stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .update_partition_data(cost);
        }
        if let Err(error) = &result {
            let _ = self.errors.send(error.clone());
        }
        result
    }
}

/// Why the fetcher stopped before its input ended.
enum FetchStop {
    /// The workers are gone; one of their results says why.
    WorkersStopped,
    Failed(ExecError),
}

impl From<ExecError> for FetchStop {
    fn from(error: ExecError) -> Self {
        Self::Failed(error)
    }
}

/// The producer side of a build round: Go `buildWorkerBase.fetchBuildSideRows`
/// and `controlWorkersForRestore`.
struct BuildSideFetcher<'a> {
    memory: &'a StatementMemory,
    spill: Option<&'a mut HashJoinSpill>,
    states: &'a [WorkerState],
    /// Go `srcChkCh`.
    input: Sender<Chunk>,
    consumed: Receiver<Chunk>,
    errors: Receiver<ExecError>,
    killed: Receiver<()>,
    /// At most one chunk for each worker, a queued one and the fetcher's own.
    spare: Vec<Chunk>,
    /// The admitted chunks: Go `fetcherAndWorkerSyncer`'s count.
    in_flight: usize,
}

impl BuildSideFetcher<'_> {
    fn kill_error(&self) -> FetchStop {
        match self.memory.check() {
            Err(error) => FetchStop::Failed(error.into()),
            Ok(()) => FetchStop::Failed(ExecError::internal("build killed without SQL signal")),
        }
    }

    /// Waits until a worker has consumed one admitted chunk.
    fn wait_one(&mut self) -> Result<(), FetchStop> {
        let chunk = select_biased! {
            recv(self.errors) -> error => match error {
                Ok(error) => return Err(error.into()),
                Err(_) => self.consumed.try_recv().ok(),
            },
            recv(self.killed) -> _ => return Err(self.kill_error()),
            recv(self.consumed) -> chunk => chunk.ok(),
        };
        self.spare.push(chunk.ok_or(FetchStop::WorkersStopped)?);
        self.in_flight -= 1;
        Ok(())
    }

    /// Go `fetcherAndWorkerSyncer.Wait()`.
    fn wait(&mut self) -> Result<(), FetchStop> {
        while self.in_flight > 0 {
            self.wait_one()?;
        }
        Ok(())
    }

    /// Go `checkAndSpillRowTableIfNeeded`.
    fn check_and_spill_row_table_if_needed(&mut self) -> Result<(), FetchStop> {
        self.memory.check().map_err(ExecError::from)?;
        if self.spill.as_ref().is_some_and(|spill| spill.action.is_spill_needed()) {
            // Wait for the stop of all workers.
            self.wait()?;
            if let Some(spill) = self.spill.as_deref_mut() {
                spill_rows(self.states, spill, false)?;
            }
        }
        Ok(())
    }

    /// Waits for the admitted chunks, then writes what the already spilled
    /// partitions still hold: Go `spillHelper.spillRemainingRows`.
    fn spill_remaining_rows(&mut self) -> Result<(), FetchStop> {
        self.wait()?;
        if let Some(spill) = self.spill.as_deref_mut() {
            if spill.spilled_partitions().iter().any(|&spilled| spilled) {
                spill_rows(self.states, spill, true)?;
            }
        }
        Ok(())
    }

    fn take_spare(&mut self) -> Result<Chunk, FetchStop> {
        if self.spare.is_empty() {
            self.wait_one()?;
        }
        Ok(self.spare.pop().expect("a consumed chunk was returned"))
    }

    /// Admits a chunk: Go `chkCh <- chk`.
    fn admit(&mut self, chunk: Chunk) -> Result<(), FetchStop> {
        select_biased! {
            recv(self.errors) -> error => return Err(error.map_or(FetchStop::WorkersStopped, FetchStop::Failed)),
            recv(self.killed) -> _ => return Err(self.kill_error()),
            send(self.input, chunk) -> sent => sent.map_err(|_| FetchStop::WorkersStopped)?,
        }
        self.in_flight += 1;
        Ok(())
    }

    /// Go `buildWorkerBase.fetchBuildSideRows`.
    fn fetch_build_side_rows(&mut self, child: &mut dyn Executor, tracker: &Arc<tidb_memory::Tracker>) -> Result<(), FetchStop> {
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
                if self.memory.session_tracker().session_id.load(std::sync::atomic::Ordering::SeqCst) != 0 {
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
                tidb_goruntime::proc::sleep(Duration::from_secs(2));
            }
        });
        for _ in 0..self.states.len() + 2 {
            self.spare.push(child.new_chunk());
        }
        loop {
            self.check_and_spill_row_table_if_needed()?;
            crate::issue59377_intest()?;
            crate::trigger_intest(2)?;
            let mut chunk = self.take_spare()?;
            let mut fetched = child.next(&mut chunk);
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue51998", |value| {
                if value.bool() {
                    fetched = Err(ExecError::internal("issue51998 build return error"));
                }
            });
            fetched?;
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/errorFetchBuildSideRowsMockOOMPanic");
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            if chunk.num_rows() == 0 {
                break;
            }
            self.admit(chunk)?;
        }
        self.spill_remaining_rows()
    }

    /// Go `controlWorkersForRestore`: admits one read for every chunk of the
    /// workers' files, between which a spill can stop them.
    fn control_workers_for_restore(&mut self, chunk_num: usize) -> Result<(), FetchStop> {
        for _ in 0..self.states.len() + 2 {
            self.spare.push(Chunk::new_empty_chunk(&[]));
        }
        for _ in 0..chunk_num {
            self.check_and_spill_row_table_if_needed()?;
            crate::trigger_intest(2)?;
            let token = self.take_spare()?;
            self.admit(token)?;
        }
        self.spill_remaining_rows()
    }
}

impl HashJoinV2Exec {
    /// Go `fetchAndBuildHashTable`: consumes the round's input and waits for
    /// both build stages. It neither opens nor closes the child, which the
    /// parent executor owns. `spill` is `None` without temporary storage.
    ///
    /// # Errors
    ///
    /// The child, a build worker or a spill failed, or the statement was
    /// killed; the build's memory is then released.
    pub fn fetch_and_build_hash_table(
        &mut self,
        source: BuildInput<'_>,
        context: &BuildContext<'_>,
        memory: &StatementMemory,
        mut spill: Option<&mut HashJoinSpill>,
    ) -> Result<usize, ExecError> {
        self.release_build_memory();
        self.hash_table_context
            .memory_tracker
            .attach_to(self.memory_tracker.as_ref().unwrap_or(memory.stmt_tracker()));
        if let Some(spill) = spill.as_deref_mut() {
            spill.action.set_can_spill(true);
        }
        let build_started = Instant::now();
        let result =
            recover_worker_panic(|| self.fetch_and_build_hash_table_impl(source, context, memory, spill.as_deref_mut()));
        // Go `fetchAndBuildHashTableImpl`'s deferred
        // `stats.fetchAndBuildHashTable += time.Since(start)`.
        if let Some(stats) = &self.ctx.stats {
            stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .add_fetch_and_build_hash_table(build_started.elapsed());
        }
        if result.is_err() {
            if let Some(spill) = spill {
                spill.action.set_can_spill(false);
            }
            self.release_build_memory();
        }
        result
    }

    fn fetch_and_build_hash_table_impl(
        &mut self,
        source: BuildInput<'_>,
        context: &BuildContext<'_>,
        memory: &StatementMemory,
        mut spill: Option<&mut HashJoinSpill>,
    ) -> Result<usize, ExecError> {
        self.begin_build(context.meta.null_map_length);
        self.split_and_append_to_row_table(source, context, memory, spill.as_deref_mut())?;
        memory.check().map_err(ExecError::from)?;
        let total_segment_cnt = match spill {
            Some(spill) => self
                .hash_table_context
                .merge_row_tables_with_spill(self.ctx.partition_number, spill)?,
            None => self
                .hash_table_context
                .merge_row_tables_to_hash_table(self.ctx.partition_number),
        };
        memory.check().map_err(ExecError::from)?;
        self.build_hash_table(total_segment_cnt, memory)?;
        if let Some(stats) = &self.ctx.hash_state_stats {
            stats.add_rows(self.hash_table_context.hash_state_rows());
        }
        Ok(total_segment_cnt)
    }

    /// Release all build buffers and their accounting together, after workers
    /// have joined. The tracker remains attached until the owning executor closes.
    pub fn release_build_memory(&mut self) {
        for worker in &mut self.build_workers {
            worker.builder = None;
        }
        for table in self.hash_table_context.row_tables.iter_mut().flatten() {
            *table = None;
        }
        for table in &mut self.hash_table_context.hash_table.tables {
            *table = None;
        }
        let tracker = &self.hash_table_context.memory_tracker;
        let _ = tracker.consume(-tracker.bytes_consumed());
    }

    /// Go `splitAndAppendToRowTable` over `fetchBuildSideRows`: the workers
    /// own their state while they run and give it back at the end, whatever
    /// the outcome.
    fn split_and_append_to_row_table(
        &mut self,
        source: BuildInput<'_>,
        context: &BuildContext<'_>,
        memory: &StatementMemory,
        spill: Option<&mut HashJoinSpill>,
    ) -> Result<(), ExecError> {
        let states: Vec<WorkerState> = std::mem::take(&mut self.build_workers)
            .into_iter()
            .zip(std::mem::take(&mut self.hash_table_context.row_tables))
            .map(|state| Arc::new(Mutex::new(state)))
            .collect();
        let worker_wg = LanePool::new("hash-join-build", states.len());
        let result = recover_worker_panic(|| self.run_build_workers(&worker_wg, &states, source, context, memory, spill));
        worker_wg.wait();
        for state in states {
            let (worker, row_tables) = Arc::try_unwrap(state)
                .unwrap_or_else(|_| panic!("build worker state retained after its goroutine ended"))
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.build_workers.push(worker);
            self.hash_table_context.row_tables.push(row_tables);
        }
        result
    }

    fn run_build_workers(
        &self,
        worker_wg: &LanePool,
        states: &[WorkerState],
        source: BuildInput<'_>,
        context: &BuildContext<'_>,
        memory: &StatementMemory,
        spill: Option<&mut HashJoinSpill>,
    ) -> Result<(), ExecError> {
        let concurrency = states.len();
        let (input_tx, input_rx) = bounded(1);
        let (consumed_tx, consumed_rx) = bounded(concurrency + 2);
        let (error_tx, error_rx) = bounded(concurrency);
        let (result_tx, result_rx) = bounded(concurrency);
        let (close, close_rx) = bounded::<()>(0);
        let killed = memory.sql_killer().get_kill_event_chan();
        let run = BuildWorkerRun {
            meta: Arc::new(context.meta.clone()),
            partition: context.partition,
            key_serializer: Arc::new(context.key_serializer.clone()),
            build_filter: context.build_filter.cloned(),
            memory_tracker: Arc::clone(&self.hash_table_context.memory_tracker),
            memory: memory.clone(),
            stats: self.ctx.stats.clone(),
            input: input_rx,
            consumed: consumed_tx,
            errors: error_tx,
            close: close_rx,
            killed: killed.clone(),
        };
        let (child, files, fields) = match source {
            BuildInput::Child(child) => (Some(child), Vec::new(), Vec::new()),
            BuildInput::Restored { files, fields } => {
                assert_eq!(files.len(), concurrency);
                (None, files, fields)
            }
        };
        let restored_chunk_num = files.iter().map(DataInDiskByChunks::num_chunks).sum();
        let fields: Arc<[FieldType]> = fields.into();
        let mut files = files.into_iter();
        for state in states {
            let (run, state, results) = (run.clone(), Arc::clone(state), result_tx.clone());
            let restored = files.next().map(|file| (file, Arc::clone(&fields)));
            worker_wg
                .submit(move || {
                    let result = run.run(&state, restored);
                    drop(state);
                    let _ = results.send(result);
                })
                .map_err(|()| ExecError::internal("hash-join build worker pool stopped"))?;
        }
        drop((run, result_tx));

        let mut fetcher = BuildSideFetcher {
            memory,
            spill,
            states,
            input: input_tx,
            consumed: consumed_rx,
            errors: error_rx,
            killed,
            spare: Vec::with_capacity(concurrency + 2),
            in_flight: 0,
        };
        let mut workers_stopped = false;
        let mut result = recover_worker_panic(|| {
            let fetched = match child {
                Some(child) => fetcher.fetch_build_side_rows(child, &self.hash_table_context.memory_tracker),
                None => fetcher.control_workers_for_restore(restored_chunk_num),
            };
            match fetched {
                Ok(()) => Ok(()),
                Err(FetchStop::WorkersStopped) => {
                    workers_stopped = true;
                    Ok(())
                }
                Err(FetchStop::Failed(error)) => Err(error),
            }
        });
        if result.is_err() || workers_stopped {
            drop(close);
        }
        // Go `close(chkCh)`, then `waitJobDone`. A queue that a failing worker
        // closed can win a selection before its error does: the workers'
        // results, not the queues, own the outcome.
        drop(fetcher);
        for _ in 0..concurrency {
            let completed = result_rx
                .recv()
                .map_err(|_| ExecError::internal("build worker stopped without a result"))?;
            result = result.and(completed);
        }
        if result.is_ok() && workers_stopped {
            memory.check().map_err(ExecError::from)?;
            return Err(ExecError::internal("build workers stopped without an error"));
        }
        result
    }

    /// Go `createBuildTasks` and `buildHashTable`: links the merged segments
    /// into the buckets on `Concurrency` goroutines.
    fn build_hash_table(
        &mut self,
        segment_count: usize,
        memory: &StatementMemory,
    ) -> Result<(), ExecError> {
        struct Task {
            partition: usize,
            slots: SharedHashTableSlots,
            segments: Vec<RowTableSegment>,
            atomic: bool,
        }
        let tasks = self.create_tasks(segment_count);
        let total_lengths: Vec<_> = self
            .hash_table_context
            .hash_table
            .tables
            .iter()
            .map(|table| table.as_ref().unwrap().row_data.segments.len())
            .collect();
        let mut partitions: Vec<_> = self
            .hash_table_context
            .hash_table
            .tables
            .iter_mut()
            .map(|table| {
                let table = table.as_mut().unwrap();
                (
                    table.shared_slots(),
                    std::mem::take(&mut table.row_data.segments).into_iter(),
                )
            })
            .collect();
        let concurrency = self.ctx.concurrency;
        let tag_helper = self.hash_table_context.tag_helper;
        let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Go's round-robin segment tasks are all ready after the merge barrier.
        // Move each disjoint range to its task, sharing only the atomic buckets.
        // Row buffers keep their allocation and synthetic addresses. Completed
        // ranges return in task order before any probe can read the table.
        let ready = tasks.into_iter().map(|task| {
            let (slots, remaining) = &mut partitions[task.partition_idx];
            let mut task = Task {
                partition: task.partition_idx,
                slots: slots.clone(),
                segments: remaining
                    .by_ref()
                    .take(task.seg_end_idx - task.seg_start_idx)
                    .collect(),
                atomic: task.seg_start_idx != 0
                    || task.seg_end_idx != total_lengths[task.partition_idx],
            };
            let stopped = std::sync::Arc::clone(&stopped);
            let memory = memory.clone();
            let stats = self.ctx.stats.clone();
            move || {
                use std::sync::atomic::Ordering;
                let started = std::time::Instant::now();
                let result = tidb_driver_error::panic_recovery::recover_and_log(tidb_logutil::log_wait_group_panic, || {
                    if stopped.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    memory.check().map_err(ExecError::from)?;
                    task.slots.as_slots().build_segments_with_mode(
                        &mut task.segments,
                        &tag_helper,
                        task.atomic,
                    );
                    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/buildHashTablePanic");
                    crate::trigger_intest(5)?;
                    memory.check().map_err(ExecError::from)
                });
                // Go `BuildWorkerV2.buildHashTable`'s deferred update; a
                // task here is one segment range, Go's worker drains several.
                if let Some(stats) = &stats {
                    stats
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .update_build_hash_table(started.elapsed());
                }
                if result.is_err() {
                    stopped.store(true, Ordering::Release);
                }
                (task.partition, task.segments, result)
            }
        });
        // Join and restore every owned range, including after the first error.
        let mut result = Ok(());
        for (partition, segments, outcome) in tidb_goruntime::worker_pool::map(ready, concurrency) {
            self.hash_table_context.hash_table.tables[partition]
                .as_mut()
                .unwrap()
                .row_data
                .segments
                .extend(segments);
            result = result.and(outcome);
        }
        result
    }
}

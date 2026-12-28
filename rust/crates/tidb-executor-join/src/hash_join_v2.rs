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

//! Go `pkg/executor/join/hash_join_v2.go`: the version 2 hash join.
//!
//! The build side's fetcher owns the build child, and only owned chunks cross
//! the workers' queues. Go counts a chunk's use in `fetcherAndWorkerSyncer`;
//! here a build worker sends the chunk back, which both reuses it and tells
//! the fetcher that it was consumed. A spill waits for every admitted chunk
//! before the fetcher borrows the workers' tables.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use tidb_chunk::{chunk::Chunk, chunk_in_disk::DataInDiskByChunks, column::get_fixed_len};
use tidb_codec::JoinKeyColumns;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags, RuntimeCollator};
use tidb_driver_error::panic_recovery::{recover_and_log, recover_worker_panic};
use tidb_driver_error::ExecError;
use tidb_execdetails::runtime_stats::{ExecutorRuntimeStatsSource, HashStateRuntimeStats, JoinedRowsRuntimeStats};
use tidb_execdetails::RuntimeStats;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::{expression::Expression, schema::Schema};
use tidb_exprctx::Columns;
use tidb_goruntime::chan::{bounded, Receiver, Sender, TryRecvError};
use tidb_goruntime::goroutine::GiveBack;
use tidb_goruntime::select_biased;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::wait_group::WaitGroup;
use tidb_goruntime::worker_pool::LanePool;
use tidb_logutil::log_wait_group_panic;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

use crate::base_join_probe::{JoinFilter, JoinOtherCondition, ProbeContext, ProbeV2};
use crate::base_semi_join::{
    AntiLeftOuterSemiJoinProbe, AntiSemiJoinProbe, LeftOuterSemiJoinProbe, SemiJoinProbe,
};
use crate::hash_join_base::{
    added, run_with_recover, BuildSideRows, HashJoinCtxBase, HashJoinRun, ProbeChkResource,
    ProbeSideTupleFetcherBase, ProbeWorkerChannels, ProbeWorkerOutput,
};
use crate::hash_join_spill_helper::{HashJoinSpill, RestorePartition, SPILL_CHUNK_SIZE};
use crate::hash_join_stats::{HashJoinRuntimeStatsV2, SharedHashJoinRuntimeStatsV2};
use crate::hash_table_v2::{
    get_hash_table_length_by_row_len, get_hash_table_length_by_row_table, get_hash_table_memory_usage, HashTableV2,
    SharedHashTableSlots, SubTable, MINIMAL_HASH_TABLE_LEN,
};
use crate::inner_join_probe::InnerJoinProbe;
use crate::join_row_table::{RowLayoutMeta, RowTable, RowTableSegment};
use crate::join_table_meta::{ColumnType, JoinTableMeta};
use crate::joiner::JoinType;
use crate::outer_join_probe::OuterJoinProbe;
use crate::row_table_builder::{BuildContext, BuildFilter, PartitionInfo, RowTableBuildError, RowTableBuilder};
use crate::tagged_ptr::TagPtrHelper;

/// Go `memory.LabelForHashTableInHashJoinV2` (`util/memory/tracker.go:934`).
pub const LABEL_FOR_HASH_TABLE_IN_HASH_JOIN_V2: i64 = -32;

/// Go `buildTask`: one contiguous run of segments of one partition, to be
/// linked into that partition's hash table by a single build call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BuildTask {
    /// Go `partitionIdx`.
    pub partition_idx: usize,
    /// Go `segStartIdx`, inclusive.
    pub seg_start_idx: usize,
    /// Go `segEndIdx`, exclusive.
    pub seg_end_idx: usize,
}

// ---------------------------------------------------------------------------
// hashTableContext (`hash_join_v2.go:70`)
// ---------------------------------------------------------------------------

/// Go `hashTableContext`: the per-worker row tables during the split stage,
/// and the merged hash table afterwards.
///
/// Not `Debug`: it owns a `memory.Tracker`, which is not `Debug` either.
pub struct HashTableContext {
    /// Go `rowTables`, indexed `[workerID][partitionID]`. `None` is Go's
    /// `nil` entry, which `appendRowSegment` fills lazily.
    pub row_tables: Vec<Vec<Option<RowTable>>>,
    /// Go `hashTable`. Its per-partition sub tables stay `None` until
    /// [`Self::merge_row_tables_to_hash_table`] allocates them, exactly as
    /// Go's `make([]*subTable, partitionNumber)` leaves them nil.
    pub hash_table: HashTableV2,
    /// Go `tagHelper`, initialized by the merge from the narrowest segment.
    pub tag_helper: TagPtrHelper,
    /// Go `memoryTracker`.
    pub memory_tracker: Arc<Tracker>,
}

impl HashTableContext {
    /// Go `hashTableContext.hashStateRows`: the valid keys every built
    /// partition admitted.
    #[must_use]
    pub fn hash_state_rows(&self) -> u64 {
        self.hash_table
            .tables
            .iter()
            .flatten()
            .map(|table| table.row_data.valid_key_count())
            .sum()
    }

    /// Go `(*HashJoinCtxV2).initHashTableContext`.
    #[must_use]
    pub fn new(concurrency: usize, partition_number: usize) -> Self {
        Self {
            row_tables: (0..concurrency)
                .map(|_| (0..partition_number).map(|_| None).collect())
                .collect(),
            hash_table: HashTableV2::new_empty(partition_number),
            tag_helper: TagPtrHelper::default(),
            memory_tracker: Tracker::new(LABEL_FOR_HASH_TABLE_IN_HASH_JOIN_V2, -1),
        }
    }

    /// Go `reset`.
    ///
    /// Go nils `rowTables`, `hashTable` and `tagHelper`; emptying them is the
    /// same release, and keeps the struct usable rather than half-nil.
    pub fn reset(&mut self) {
        self.row_tables.clear();
        self.hash_table.tables.clear();
        self.hash_table.partition_number = 0;
        self.tag_helper = TagPtrHelper::default();
        self.memory_tracker.detach();
    }

    /// Go `getAllMemoryUsageInHashTable`.
    #[must_use]
    pub fn get_all_memory_usage_in_hash_table(&self) -> i64 {
        (0..self.hash_table.tables.len())
            .map(|part_id| self.hash_table.get_partition_memory_usage(part_id))
            .sum()
    }

    /// Go `clearHashTable`.
    pub fn clear_hash_table(&mut self) {
        for part_id in 0..self.hash_table.tables.len() {
            self.hash_table.clear_partition_segments(part_id);
        }
    }

    /// Go `getPartitionMemoryUsage`: one partition's bytes, summed over every
    /// worker's row table.
    #[must_use]
    pub fn get_partition_memory_usage(&self, part_id: usize) -> i64 {
        self.row_tables
            .iter()
            .filter_map(|tables| tables.get(part_id).and_then(Option::as_ref))
            .map(RowTable::get_total_memory_usage)
            .sum()
    }

    /// Go `getSegmentsInRowTable`; the empty slice stands in for Go's `nil`.
    #[must_use]
    pub fn get_segments_in_row_table(
        &self,
        worker_id: usize,
        partition_id: usize,
    ) -> &[RowTableSegment] {
        self.row_tables[worker_id][partition_id]
            .as_ref()
            .map_or(&[], RowTable::get_segments)
    }

    /// Go `getAllSegmentsMemoryUsageInRowTable`.
    #[must_use]
    pub fn get_all_segments_memory_usage_in_row_table(&self) -> i64 {
        self.row_tables
            .iter()
            .flatten()
            .flatten()
            .map(RowTable::get_total_memory_usage)
            .sum()
    }

    /// Go `clearAllSegmentsInRowTable`.
    pub fn clear_all_segments_in_row_table(&mut self) {
        for table in self.row_tables.iter_mut().flatten().flatten() {
            table.clear_segments();
        }
    }

    /// Go `clearSegmentsInRowTable`.
    pub fn clear_segments_in_row_table(&mut self, worker_id: usize, partition_id: usize) {
        if let Some(table) = self.row_tables[worker_id][partition_id].as_mut() {
            table.clear_segments();
        }
    }

    /// Go `build`: link one task's segment range into its partition.
    ///
    /// # Panics
    ///
    /// Panics when the partition has no sub table, matching Go's nil
    /// dereference; `mergeRowTablesToHashTable` must have run.
    pub fn build(&mut self, task: &BuildTask) {
        let Self {
            hash_table,
            tag_helper,
            ..
        } = self;
        hash_table.tables[task.partition_idx]
            .as_mut()
            .expect("sub table of a merged partition")
            .build(task.seg_start_idx, task.seg_end_idx, tag_helper);
    }

    /// Go `lookup`: the bucket head for `hash_value` in one partition.
    #[must_use]
    pub fn lookup(&self, partition_index: usize, hash_value: u64) -> usize {
        self.hash_table
            .sub_table(partition_index)
            .lookup(hash_value, &self.tag_helper)
    }

    /// Go `appendRowSegment`.
    ///
    /// Drops empty segments, creates the worker's row table on first use, and
    /// derives the segment's tag width before it is stored -- the three steps
    /// Go performs in that order.
    pub fn append_row_segment(
        &mut self,
        worker_id: usize,
        partition_id: usize,
        segment: RowTableSegment,
    ) {
        append_row_segment(&mut self.row_tables[worker_id][partition_id], segment);
    }

    /// Go `calculateHashTableMemoryUsage`: the total, and the per-partition
    /// split the spill path needs.
    #[must_use]
    pub fn calculate_hash_table_memory_usage(row_tables: &[RowTable]) -> (i64, Vec<i64>) {
        let per_partition: Vec<i64> = row_tables
            .iter()
            .map(|table| get_hash_table_memory_usage(get_hash_table_length_by_row_table(table)))
            .collect();
        (per_partition.iter().sum(), per_partition)
    }

    /// Go `mergeRowTablesToHashTable`, `spillHelper == nil` arm.
    ///
    /// Concatenates every worker's tables into one table per partition,
    /// allocates the sub tables, and initializes [`Self::tag_helper`] from the
    /// narrowest segment. Returns Go's `totalSegmentCnt`.
    ///
    /// The pre-consume of the hash tables' memory that Go performs inside
    /// `tryToSpill` is done here instead, because it happens on the
    /// `spillHelper == nil` path too -- Go reaches it through `tryToSpill`'s
    /// unconditional `memoryTracker.Consume(totalMemoryUsage)`, which runs
    /// before the `spillHelper != nil` test.
    ///
    /// [`Self::merge_row_tables_with_spill`] supplies the spill-aware
    /// preallocation path used by the native build coordinator.
    pub fn merge_row_tables_to_hash_table(&mut self, partition_number: usize) -> usize {
        self.merge_row_tables_alloc(partition_number, true)
    }

    /// Go tryToSpill: account bucket arrays before allocating them, then spill
    /// row partitions and their projected buckets together. Rust computes the
    /// merged valid-key counts without copying/moving segments before the IO
    /// barrier, so each worker can still hand its own segments to its disk lane.
    pub fn merge_row_tables_with_spill(
        &mut self,
        partition_number: usize,
        spill: &mut HashJoinSpill,
    ) -> Result<usize, ExecError> {
        let hash_bytes: Vec<_> = (0..partition_number)
            .map(|id| {
                let count = self
                    .row_tables
                    .iter()
                    .filter_map(|tables| tables[id].as_ref())
                    .map(RowTable::valid_key_count)
                    .sum();
                get_hash_table_memory_usage(get_hash_table_length_by_row_len(
                    count,
                ))
            })
            .collect();
        self.memory_tracker.consume(hash_bytes.iter().sum())?;
        if spill.action.is_spill_needed() {
            let mut tables: Vec<_> = self.row_tables.iter_mut().map(Vec::as_mut_slice).collect();
            spill.spill_rows(&mut tables, Some(&hash_bytes), false)?;
            let empty_buckets =
                get_hash_table_memory_usage(MINIMAL_HASH_TABLE_LEN);
            self.memory_tracker.consume(
                empty_buckets
                    * spill
                        .spilled_partitions()
                        .iter()
                        .filter(|&&spilled| spilled)
                        .count() as i64,
            )?;
        }
        spill.action.set_can_spill(false);
        Ok(self.merge_row_tables_alloc(partition_number, false))
    }

    fn merge_row_tables_alloc(&mut self, partition_number: usize, charge_buckets: bool) -> usize {
        let mut row_tables: Vec<RowTable> =
            (0..partition_number).map(|_| RowTable::new()).collect();

        let mut total_segment_cnt = 0;
        for row_tables_per_worker in &mut self.row_tables {
            for (part_idx, table) in row_tables_per_worker.iter_mut().enumerate() {
                let Some(table) = table.take() else { continue };
                total_segment_cnt += table.segments.len();
                // Go merges the pointers and then nils the worker's slice in
                // `clearAllSegmentsInRowTable`; taking the table does both.
                row_tables[part_idx].merge(table);
            }
        }

        if charge_buckets {
            let (total_memory_usage, _per_partition) =
                Self::calculate_hash_table_memory_usage(&row_tables);
            let _ = self.memory_tracker.consume(total_memory_usage);
        }

        for (part_idx, table) in row_tables.into_iter().enumerate() {
            self.hash_table.tables[part_idx] = Some(SubTable::new(table));
        }

        let tagged_bits = self.hash_table.bind_row_addresses();
        self.tag_helper = TagPtrHelper::default();
        self.tag_helper.init(tagged_bits);
        total_segment_cnt
    }
}

// ---------------------------------------------------------------------------
// HashJoinCtxV2 (`hash_join_v2.go:262`)
// ---------------------------------------------------------------------------

/// Go `HashJoinCtxV2`, narrowed to the fields this file and the probe read.
///
/// Go embeds `hashJoinCtxBase` (channels, `SessCtx`, `Concurrency`,
/// `JoinType`, `finished`) and holds `expression.CNFExprs` for the three
/// filters. Filters appear here only as the booleans the layout and the probe
/// branch on; the expressions themselves are seams on the build and probe
/// sides ([`crate::row_table_builder::BuildFilter`],
/// [`crate::base_join_probe::ProbeFilter`]).
#[derive(Clone, Debug)]
pub struct HashJoinCtxV2 {
    /// Go `hashJoinCtxBase.Concurrency`.
    pub concurrency: usize,
    /// Go `hashJoinCtxBase.JoinType`.
    pub join_type: JoinType,
    /// Go `partitionNumber`, always a power of two.
    pub partition_number: usize,
    /// Go `partitionMaskOffset`.
    pub partition_mask_offset: usize,
    /// Go `RightAsBuildSide`.
    pub right_as_build_side: bool,
    /// Go `BuildFilter != nil`.
    pub has_build_filter: bool,
    /// Go `OtherCondition != nil`, i.e. `hasOtherCondition()`.
    pub has_other_condition: bool,
    /// Go `needScanRowTableAfterProbeDone`.
    pub need_scan_row_table_after_probe_done: bool,
    /// Go `maxSpillRound`.
    pub max_spill_round: usize,
    /// Go `hashJoinCtxBase.finished`: the join needs no more rows.
    pub finished: Arc<AtomicBool>,
    /// Go `HashJoinCtxV2.stats`, present while runtime stats are collected.
    pub stats: Option<SharedHashJoinRuntimeStatsV2>,
    /// Each probe worker's `joinRowCounter` (Go `ProbeWorkers[i].JoinProbe`),
    /// kept across probe rounds; present while runtime stats are collected.
    pub joined_rows: Option<Arc<Vec<Mutex<JoinedRowsRuntimeStats>>>>,
    /// Go `HashJoinV2Exec.hashStateStats`, which each build round adds to
    /// (`fetchAndBuildHashTable`); present while runtime stats are collected.
    pub hash_state_stats: Option<Arc<HashStateRuntimeStats>>,
}

impl HashJoinCtxV2 {
    /// A context with Go's post-`OpenSelf` defaults for one concurrency.
    ///
    /// Go builds this across `Open`/`OpenSelf`/`SetupPartitionInfo`; the
    /// pieces that survive the narrowing are exactly these.
    #[must_use]
    pub fn new(concurrency: usize, join_type: JoinType, right_as_build_side: bool) -> Self {
        let mut ctx = Self {
            concurrency,
            join_type,
            partition_number: 1,
            partition_mask_offset: 64,
            right_as_build_side,
            has_build_filter: false,
            has_other_condition: false,
            need_scan_row_table_after_probe_done: false,
            // Go `OpenSelf` sets `maxSpillRound = 1` unconditionally and only
            // raises it when temporary storage is enabled.
            max_spill_round: 1,
            finished: Arc::default(),
            stats: None,
            hash_state_stats: None,
            joined_rows: None,
        };
        ctx.setup_partition_info();
        ctx
    }

    /// Go `SetupPartitionInfo`.
    pub fn setup_partition_info(&mut self) {
        self.partition_number =
            crate::row_table_builder::gen_hash_join_partition_number(self.concurrency);
        self.partition_mask_offset =
            crate::row_table_builder::get_partition_mask_offset(self.partition_number);
    }

    /// Go `initHashTableContext`.
    #[must_use]
    pub fn init_hash_table_context(&self) -> HashTableContext {
        HashTableContext::new(self.concurrency, self.partition_number)
    }

    /// Go `resetHashTableContextForRestore`.
    ///
    /// Go's `intest.InTest` panic ("All rowTables in hashTableContext should
    /// be cleared") is kept as a debug assertion: it states an invariant of
    /// the merge, not a test-only behavior.
    ///
    /// # Panics
    ///
    /// In debug builds, when any per-worker row table still holds segments.
    pub fn reset_hash_table_context_for_restore(context: &mut HashTableContext) {
        debug_assert_eq!(
            context.get_all_segments_memory_usage_in_row_table(),
            0,
            "All rowTables in hashTableContext should be cleared"
        );
        let memory_usage = context.get_all_memory_usage_in_hash_table();
        context.clear_hash_table();
        let _ = context.memory_tracker.consume(-memory_usage);
    }

    /// Go `initMaxSpillRound`: how many re-partition rounds it takes for the
    /// partition count to exceed 1024.
    pub fn init_max_spill_round(&mut self) {
        if self.partition_number > 1024 {
            self.max_spill_round = 1;
            return;
        }
        self.max_spill_round =
            (f64::from(1024_u16).ln() / (self.partition_number as f64).ln()) as usize;
    }

    /// Go `(*ProbeSideTupleFetcherV2).shouldLimitProbeFetchSize`.
    ///
    /// True exactly when the probe side is the outer side of an outer join,
    /// so the fetcher can stop as soon as the required row count is met.
    #[must_use]
    pub const fn should_limit_probe_fetch_size(&self) -> bool {
        match self.join_type {
            JoinType::LeftOuter => self.right_as_build_side,
            JoinType::RightOuter => !self.right_as_build_side,
            _ => false,
        }
    }

    /// Go `canSkipProbeIfHashTableIsEmpty`.
    #[must_use]
    pub const fn can_skip_probe_if_hash_table_is_empty(&self) -> bool {
        match self.join_type {
            JoinType::Inner => true,
            JoinType::LeftOuter => !self.right_as_build_side,
            JoinType::RightOuter | JoinType::SemiJoin => self.right_as_build_side,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// BuildWorkerV2 (`hash_join_v2.go:415`)
// ---------------------------------------------------------------------------

fn append_row_segment(table: &mut Option<RowTable>, mut segment: RowTableSegment) {
    if segment.hash_values.is_empty() {
        return;
    }
    segment.init_tagged_bits();
    table
        .get_or_insert_with(RowTable::new)
        .segments
        .push(segment);
}

/// Go `BuildWorkerV2`, narrowed to its build-side state.
///
/// Child fetching stays with the coordinator; restored file reads run in each
/// build worker using the same bounded admission and spill barrier.
#[derive(Clone, Debug)]
pub struct BuildWorkerV2 {
    /// Go `WorkerID`.
    pub worker_id: usize,
    /// Go `buildWorkerBase.BuildKeyColIdx`.
    pub build_key_col_idx: Vec<usize>,
    /// Go `HasNullableKey`.
    pub has_nullable_key: bool,
    /// Go `builder`; `None` until [`Self::create_builder`] runs, as Go leaves
    /// it nil until `fetchAndBuildHashTableImpl`.
    pub builder: Option<RowTableBuilder>,
}

/// Go `NewJoinBuildWorkerV2`.
///
/// `build_column_not_null[i]` is Go's
/// `mysql.HasNotNullFlag(buildTypes[i].GetFlag())`.
#[must_use]
pub fn new_join_build_worker_v_2(
    worker_id: usize,
    build_key_col_idx: Vec<usize>,
    build_column_not_null: &[bool],
) -> BuildWorkerV2 {
    let has_nullable_key = build_key_col_idx
        .iter()
        .any(|&idx| !build_column_not_null[idx]);
    BuildWorkerV2 {
        worker_id,
        build_key_col_idx,
        has_nullable_key,
        builder: None,
    }
}

impl BuildWorkerV2 {
    /// Go's `createRowTableBuilder` call in `fetchAndBuildHashTableImpl`.
    pub fn create_builder(&mut self, ctx: &HashJoinCtxV2, null_map_length: usize) {
        self.builder = Some(RowTableBuilder::new(
            self.build_key_col_idx.clone(),
            ctx.partition_number,
            self.has_nullable_key,
            ctx.has_build_filter,
            ctx.need_scan_row_table_after_probe_done,
            null_map_length,
        ));
    }

    /// Go `processOneChunk`: pack one build chunk into this worker's partition
    /// slots. Disjoint mutable slices allow parallel workers without a global lock.
    ///
    /// Go's builder appends into `hashTableContext` from inside
    /// `rowTableBuilder.appendToRowTable`; the ported builder returns the
    /// segments instead (one per partition, in partition order), so the
    /// append happens here.
    ///
    /// # Errors
    ///
    /// [`RowTableBuildError`] when a column element or a serialized join key
    /// exceeds its 4-byte size prefix.
    ///
    /// # Panics
    ///
    /// Panics when [`Self::create_builder`] has not run, matching Go's nil
    /// `builder` dereference.
    pub fn process_one_chunk(
        &mut self,
        chunk: &Chunk,
        build_context: &mut BuildContext<'_>,
        row_tables: &mut [Option<RowTable>],
    ) -> Result<(), RowTableBuildError> {
        let builder = self.builder.as_mut().expect("builder created before use");
        let segments = builder.process_one_chunk(chunk, build_context)?;
        for (partition_id, segment) in segments.into_iter().enumerate() {
            append_row_segment(&mut row_tables[partition_id], segment);
        }
        Ok(())
    }

    /// Append restored segments without recomputing SQL expressions or keys.
    pub fn process_one_restored_chunk(
        &mut self,
        chunk: &Chunk,
        context: &mut BuildContext<'_>,
        row_tables: &mut [Option<RowTable>],
    ) -> Result<(), RowTableBuildError> {
        let segments = self
            .builder
            .as_mut()
            .expect("builder created before restore")
            .process_one_restored_chunk(chunk, context)?;
        for (partition, segment) in segments.into_iter().enumerate() {
            append_row_segment(&mut row_tables[partition], segment);
        }
        Ok(())
    }

    /// Go `buildHashTable`: consume build tasks and link their segments.
    pub fn build_hash_table(tasks: &[BuildTask], table_context: &mut HashTableContext) {
        for task in tasks {
            table_context.build(task);
        }
    }
}

// ---------------------------------------------------------------------------
// HashJoinV2Exec's build side
// ---------------------------------------------------------------------------

/// What Go's `HashJoinV2Exec` builds its hash table with; the probe workers
/// read it once it is built.
pub struct HashJoinV2Build {
    /// Go's embedded `*HashJoinCtxV2`.
    pub ctx: HashJoinCtxV2,
    /// Go `BuildWorkers`.
    pub build_workers: Vec<BuildWorkerV2>,
    /// Go `hashTableContext`.
    pub hash_table_context: HashTableContext,
    /// Go `HashJoinV2Exec.memTracker` (`NewTracker(e.ID(), -1)`), the hash
    /// table tracker's parent; `None` attaches it to the statement.
    pub memory_tracker: Option<Arc<Tracker>>,
}

impl HashJoinV2Build {
    /// Creates the hash table context and the `Concurrency` build workers.
    ///
    /// `build_column_not_null` is Go's per-build-column
    /// `mysql.HasNotNullFlag`; every worker shares it, as they share
    /// `BuildTypes`.
    #[must_use]
    pub fn new(
        ctx: HashJoinCtxV2,
        build_key_col_idx: &[usize],
        build_column_not_null: &[bool],
    ) -> Self {
        let build_workers = (0..ctx.concurrency)
            .map(|worker_id| {
                new_join_build_worker_v_2(
                    worker_id,
                    build_key_col_idx.to_vec(),
                    build_column_not_null,
                )
            })
            .collect();
        let hash_table_context = ctx.init_hash_table_context();
        Self {
            ctx,
            build_workers,
            hash_table_context,
            memory_tracker: None,
        }
    }

    /// Go `checkBalance`: whether every partition holds roughly the same
    /// number of segments, in which case each partition becomes one task.
    ///
    /// # Panics
    ///
    /// Panics when a partition has no sub table, i.e. before the merge.
    #[must_use]
    pub fn check_balance(&self, total_segment_cnt: usize) -> bool {
        if self.ctx.concurrency != self.ctx.partition_number {
            return false;
        }
        let avg_seg_cnt = total_segment_cnt / self.ctx.partition_number;
        // Go: `int(float64(avgSegCnt) * 0.8)`, i.e. truncated.
        let balance_threshold = (avg_seg_cnt as f64 * 0.8) as usize;
        (0..self.hash_table_context.hash_table.tables.len()).all(|part_id| {
            let segment_count = self
                .hash_table_context
                .hash_table
                .sub_table(part_id)
                .row_data
                .segments
                .len();
            // Go takes `math.Abs` of the difference; both operands are
            // integers, so a symmetric integer difference is the same test.
            segment_count.abs_diff(avg_seg_cnt) <= balance_threshold
        })
    }

    /// Go `createTasks`, returning the task list instead of feeding
    /// `buildTaskCh`.
    ///
    /// The balanced case emits one whole-partition task per partition. The
    /// unbalanced case walks the partitions round-robin in `segStep` slices,
    /// so consecutive tasks touch different partitions -- Go's comment says
    /// this is deliberate, so concurrent builders contend less. The
    /// round-robin is preserved because it determines which segments share a
    /// build call, and hence which build calls take the atomic path in
    /// [`SubTable::build`].
    ///
    /// # Panics
    ///
    /// Panics when a partition has no sub table, i.e. before the merge.
    #[must_use]
    pub fn create_tasks(&self, total_segment_cnt: usize) -> Vec<BuildTask> {
        let is_balanced = self.check_balance(total_segment_cnt);
        let seg_step = 1.max(total_segment_cnt / self.ctx.concurrency);
        let partition_count = self.hash_table_context.hash_table.tables.len();
        let segment_lengths: Vec<usize> = (0..partition_count)
            .map(|part_id| {
                self.hash_table_context
                    .hash_table
                    .sub_table(part_id)
                    .row_data
                    .segments
                    .len()
            })
            .collect();

        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/createTasksPanic");

        let mut tasks = Vec::new();
        if is_balanced {
            for (part_idx, &segments_len) in segment_lengths.iter().enumerate() {
                let _ = trigger_intest(5);
                tasks.push(BuildTask {
                    partition_idx: part_idx,
                    seg_start_idx: 0,
                    seg_end_idx: segments_len,
                });
            }
            return tasks;
        }

        let mut partition_start_index = vec![0_usize; partition_count];
        loop {
            let mut has_new_task = false;
            for part_idx in 0..partition_count {
                if partition_start_index[part_idx] < segment_lengths[part_idx] {
                    let start_index = partition_start_index[part_idx];
                    let end_index = (start_index + seg_step).min(segment_lengths[part_idx]);
                    tasks.push(BuildTask {
                        partition_idx: part_idx,
                        seg_start_idx: start_index,
                        seg_end_idx: end_index,
                    });
                    partition_start_index[part_idx] = end_index;
                    has_new_task = true;
                }
            }
            if !has_new_task {
                break;
            }
        }
        tasks
    }

    /// Initializes the per-worker builders before accepting the first chunk.
    pub fn begin_build(&mut self, null_map_length: usize) {
        for worker in &mut self.build_workers {
            worker.create_builder(&self.ctx, null_map_length);
        }
    }

    /// Consumes one worker's input chunk without retaining the input.
    /// Charge its row-table allocation before the fetcher admits another chunk.
    pub fn append_build_chunk(
        &mut self,
        worker_id: usize,
        chunk: &Chunk,
        build_context: &mut BuildContext<'_>,
    ) -> Result<(), RowTableBuildError> {
        let consumed_before = build_context.consumed_memory;
        let result = self.build_workers[worker_id].process_one_chunk(
            chunk,
            build_context,
            &mut self.hash_table_context.row_tables[worker_id],
        );
        if build_context.memory_tracker.is_none() {
            let _ = self.hash_table_context
                .memory_tracker
                .consume(build_context.consumed_memory - consumed_before);
        }
        result
    }

    /// Runs the post-build merge/link stages after every input worker finishes.
    /// Returns Go's total segment count; no probe may start before this barrier.
    pub fn finish_build(&mut self) -> usize {
        let total_segment_cnt = self
            .hash_table_context
            .merge_row_tables_to_hash_table(self.ctx.partition_number);
        let tasks = self.create_tasks(total_segment_cnt);
        BuildWorkerV2::build_hash_table(&tasks, &mut self.hash_table_context);
        total_segment_cnt
    }

    /// Go `resetProbeStatus`.
    pub fn reset_probe_status(probes: &mut [&mut dyn ProbeV2]) {
        for probe in probes {
            probe.reset_probe();
        }
    }
}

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
        .map(|state| state.lock().unwrap_or_else(PoisonError::into_inner))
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
    memory_tracker: Arc<Tracker>,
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
            trigger_intest(3)?;
            {
                let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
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
            trigger_intest(5)?;
            {
                let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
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
                .unwrap_or_else(PoisonError::into_inner)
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
    finished: &'a AtomicBool,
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

    /// Go `fetchBuildSideRows`, then its deferred spill of the remaining rows.
    fn fetch_child(&mut self, child: &mut dyn Executor, tracker: &Arc<Tracker>) -> Result<(), FetchStop> {
        for _ in 0..self.states.len() + 2 {
            self.spare.push(child.new_chunk());
        }
        crate::hash_join_base::fetch_build_side_rows(child, self.memory, tracker, self)?;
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
            trigger_intest(2)?;
            let token = self.take_spare()?;
            self.admit(token)?;
        }
        self.spill_remaining_rows()
    }
}

impl BuildSideRows for BuildSideFetcher<'_> {
    type Error = FetchStop;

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

    fn finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }

    /// A chunk a worker has consumed.
    fn alloc(&mut self, _build_side_exec: &dyn Executor) -> Result<Chunk, FetchStop> {
        self.take_spare()
    }

    fn send(&mut self, chunk: Chunk) -> Result<(), FetchStop> {
        self.admit(chunk)
    }
}

impl HashJoinV2Build {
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
                .unwrap_or_else(PoisonError::into_inner)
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
                .unwrap_or_else(PoisonError::into_inner);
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
            finished: &self.ctx.finished,
        };
        let mut workers_stopped = false;
        let mut result = recover_worker_panic(|| {
            let fetched = match child {
                Some(child) => fetcher.fetch_child(child, &self.hash_table_context.memory_tracker),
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
        let stopped = Arc::new(AtomicBool::new(false));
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
            let stopped = Arc::clone(&stopped);
            let memory = memory.clone();
            let stats = self.ctx.stats.clone();
            move || {
                let started = Instant::now();
                let result = recover_and_log(log_wait_group_panic, || {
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
                    trigger_intest(5)?;
                    memory.check().map_err(ExecError::from)
                });
                // Go `BuildWorkerV2.buildHashTable`'s deferred update; a
                // task here is one segment range, Go's worker drains several.
                if let Some(stats) = &stats {
                    stats
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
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

// ---------------------------------------------------------------------------
// HashJoinV2Exec (`hash_join_v2.go:608`)
// ---------------------------------------------------------------------------

/// What the physical join says: the children's key columns, the comparison
/// types, which include the equality expression's collation and flags, the
/// columns the join outputs and its conditions.
pub struct HashJoinV2Plan {
    /// Go `HashJoinCtxV2.Concurrency`.
    pub concurrency: usize,
    /// Go `JoinType`.
    pub join_type: JoinType,
    /// Go `RightAsBuildSide`.
    pub right_as_build_side: bool,
    /// The build child's key columns.
    pub build_key_indices: Vec<usize>,
    /// The probe child's key columns.
    pub probe_key_indices: Vec<usize>,
    /// The build keys' comparison types.
    pub build_key_types: Vec<FieldType>,
    /// The probe keys' comparison types.
    pub probe_key_types: Vec<FieldType>,
    /// Go `LUsed`: the left child's columns the join outputs.
    pub l_used: Vec<usize>,
    /// Go `RUsed`: the right child's columns the join outputs.
    pub r_used: Vec<usize>,
    /// Go `LUsedInOtherCondition`.
    pub l_used_in_other_condition: Vec<usize>,
    /// Go `RUsedInOtherCondition`.
    pub r_used_in_other_condition: Vec<usize>,
    /// Go `BuildFilter`.
    pub build_filter: Vec<Expression>,
    /// Go `ProbeFilter`.
    pub probe_filter: Vec<Expression>,
    /// Go `OtherCondition`.
    pub other_condition: Vec<Expression>,
    /// Whether filters evaluate column-wise.
    pub vectorized: bool,
}

/// What the goroutines of an open join read, which nothing changes after Go's
/// `OpenSelf`.
struct HashJoinV2Shared<C> {
    plan: Arc<HashJoinV2Plan>,
    context: C,
    memory: StatementMemory,
    ctx: HashJoinCtxV2,
    table_meta: JoinTableMeta,
    layout: RowLayoutMeta,
    build_keys: JoinKeyColumns,
    probe_keys: JoinKeyColumns,
    probe_key_nullable: Vec<bool>,
    build_filter: Option<BuildFilter>,
    probe_filter: Option<JoinFilter<'static>>,
    joined_types: Vec<FieldType>,
    max_chunk_size: usize,
}

impl<C: Columns + Clone + Send + Sync + 'static> HashJoinV2Shared<C> {
    /// Go `NewJoinProbe`, over the table a round has built.
    fn join_probe<'a>(&'a self, state: &'a BuildState, worker_id: usize) -> Box<dyn ProbeV2 + 'a> {
        let plan = &*self.plan;
        let build = &state.build;
        let ctx = ProbeContext {
            spill: Some(&state.spill),
            hash_table: &build.hash_table_context.hash_table,
            meta: &self.layout,
            column_count_needed_for_other_condition: self.table_meta.column_count_needed_for_other_condition,
            total_column_number: self.table_meta.total_column_number,
            tag_helper: build.hash_table_context.tag_helper,
            partition_number: build.ctx.partition_number,
            partition_mask_offset: build.ctx.partition_mask_offset,
            has_other_condition: build.ctx.has_other_condition,
            right_as_build_side: plan.right_as_build_side,
            l_used: plan.l_used.clone(),
            r_used: plan.r_used.clone(),
            l_used_in_other_condition: plan.l_used_in_other_condition.clone(),
            r_used_in_other_condition: plan.r_used_in_other_condition.clone(),
            concurrency: plan.concurrency,
            max_chunk_size: self.max_chunk_size,
        };
        let condition = (!plan.other_condition.is_empty()).then(|| {
            JoinOtherCondition::new(
                self.context.clone(),
                plan.other_condition.clone(),
                &self.joined_types,
                self.max_chunk_size,
                plan.vectorized,
            )
        });
        macro_rules! probe {
            ($kind:ident $(, $join_type:expr)?) => {
                Box::new($kind::new(
                    ctx,
                    worker_id,
                    $($join_type,)?
                    plan.probe_key_indices.clone(),
                    &self.probe_key_nullable,
                    plan.right_as_build_side,
                    self.probe_keys.clone(),
                    self.probe_filter.as_ref(),
                    condition,
                ))
            };
        }
        match plan.join_type {
            JoinType::Inner => probe!(InnerJoinProbe),
            JoinType::LeftOuter | JoinType::RightOuter => probe!(OuterJoinProbe, plan.join_type),
            JoinType::SemiJoin => probe!(SemiJoinProbe),
            JoinType::AntiSemiJoin => probe!(AntiSemiJoinProbe),
            JoinType::LeftOuterSemiJoin => probe!(LeftOuterSemiJoinProbe),
            JoinType::AntiLeftOuterSemiJoin => probe!(AntiLeftOuterSemiJoinProbe),
            JoinType::FullOuter => unreachable!("unsupported join type"),
        }
    }
}

/// Go's `hashTableContext` and `spillHelper`. Its end releases the table's
/// memory and the spilled files.
struct BuildState {
    build: HashJoinV2Build,
    spill: HashJoinSpill,
}

impl Drop for BuildState {
    fn drop(&mut self) {
        self.build.release_build_memory();
        self.spill.close();
        self.build.hash_table_context.memory_tracker.detach();
    }
}

impl BuildState {
    fn fetch_and_build_hash_table<C>(
        &mut self,
        shared: &HashJoinV2Shared<C>,
        input: BuildInput<'_>,
    ) -> Result<(), ExecError> {
        let partition = PartitionInfo::new(shared.plan.concurrency);
        let mut context = BuildContext::new(&shared.layout, partition, &shared.build_keys);
        context.build_filter = shared.build_filter.as_ref();
        self.build.fetch_and_build_hash_table(input, &context, &shared.memory, Some(&mut self.spill))?;
        Ok(())
    }

    fn is_spill_triggered(&self) -> bool {
        self.spill.spilled_partitions().contains(&true)
    }

    /// Go `collectSpillStats`.
    fn collect_spill_stats(&self, round: usize) {
        let Some(stats) = &self.build.ctx.stats else {
            return;
        };
        if !self.is_spill_triggered() {
            return;
        }
        stats.lock().unwrap_or_else(PoisonError::into_inner).collect_spill_stats(
            round,
            self.spill.build_spill_bytes(),
            get_hash_table_memory_usage(get_hash_table_length_by_row_len(self.spill.valid_spilled_rows())),
            self.spill.probe_spill_bytes(),
            self.spill.spilled_partitions().iter().filter(|&&spilled| spilled).count(),
        );
    }

    /// Go `reset`.
    fn reset(&mut self) {
        self.build.release_build_memory();
        if let Some(stats) = &self.build.ctx.stats {
            stats.lock().unwrap_or_else(PoisonError::into_inner).reset_current_round();
        }
    }
}

/// A round's table once its build has ended: Go's workers find it in their
/// `HashJoinCtxV2` after `buildFinished`.
type SharedBuildState = Arc<OnceLock<BuildState>>;

/// Go `HashJoinV2Exec`.
pub struct HashJoinV2Exec<C> {
    meta: ExecutorMeta,
    plan: Arc<HashJoinV2Plan>,
    /// Go `Children`, left then right; lent to the goroutines that read them.
    children: [Option<Box<dyn Executor>>; 2],
    context: C,
    memory: StatementMemory,
    children_open: bool,
    /// Go `StmtCtx.RuntimeStatsColl`.
    runtime_stats_source: Option<Arc<dyn ExecutorRuntimeStatsSource>>,
    /// Go `IsGA`.
    is_ga: bool,
    /// Go `memTracker`, which the first Open makes and later ones reuse.
    mem_tracker: Option<Arc<Tracker>>,
    /// Set from Open to Close.
    shared: Option<Arc<HashJoinV2Shared<C>>>,
    /// From Open to the first Next, which gives it to the goroutines.
    build_state: Option<BuildState>,
    /// The goroutines, once Go's `prepared` is true.
    run: Option<HashJoinRun>,
}

impl<C> HashJoinV2Exec<C> {
    /// Go `buildHashJoinV2FromChildExecs`' `&HashJoinV2Exec{…}`.
    pub fn new(
        meta: ExecutorMeta,
        plan: HashJoinV2Plan,
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        context: C,
        memory: StatementMemory,
    ) -> Self {
        Self {
            meta,
            plan: Arc::new(plan),
            children: [Some(left), Some(right)],
            context,
            memory,
            children_open: false,
            runtime_stats_source: None,
            is_ga: false,
            mem_tracker: None,
            shared: None,
            build_state: None,
            run: None,
        }
    }

    /// Go `e.RuntimeStats() != nil`: collect the join's runtime statistics and
    /// register them at Close, in their GA form when `is_ga`
    /// (`IsGAForHashJoinV2`).
    #[must_use]
    pub fn with_runtime_stats(mut self, source: Option<Arc<dyn ExecutorRuntimeStatsSource>>, is_ga: bool) -> Self {
        self.runtime_stats_source = source;
        self.is_ga = is_ga;
        self
    }

    /// Go `Close`, also of a join that was never opened or is closed already.
    fn close_owned(&mut self) -> Result<(), ExecError> {
        if let Some(run) = self.run.take() {
            run.close(&mut self.children);
        }
        self.build_state = None;
        let mut closed = Ok(());
        if std::mem::take(&mut self.children_open) {
            for child in self.children.iter_mut().flatten() {
                let child_closed = child.close();
                closed = closed.and(child_closed);
            }
        }
        self.register_stats();
        closed
    }

    /// Go `Close`'s registrations.
    fn register_stats(&mut self) {
        let (Some(shared), Some(source)) = (self.shared.take(), &self.runtime_stats_source) else {
            return;
        };
        let plan_id = self.meta.id();
        if let Some(stats) = &shared.ctx.hash_state_stats {
            source.register_stats(plan_id, stats.clone_box());
        }
        if let Some(stats) = &shared.ctx.stats {
            source.register_stats(plan_id, stats.lock().unwrap_or_else(PoisonError::into_inner).clone_box());
        }
        for rows in shared.ctx.joined_rows.iter().flat_map(|rows| rows.iter()) {
            source.register_stats(plan_id, Box::new(*rows.lock().unwrap_or_else(PoisonError::into_inner)));
        }
    }

    /// The child on the build side, or the one on the probe side.
    fn child_index(&self, build: bool) -> usize {
        usize::from(self.plan.right_as_build_side == build)
    }

    fn child_types(&self, build: bool) -> Result<&[FieldType], ExecError> {
        let child = self.children[self.child_index(build)].as_ref();
        Ok(child.ok_or_else(|| ExecError::internal("a hash join has lost a child"))?.ret_field_types())
    }

    /// The refusals of Go's planner and builder that this executor relies on.
    fn check_plan(plan: &HashJoinV2Plan) -> Result<(), ExecError> {
        if plan.concurrency == 0 || plan.build_key_indices.is_empty() {
            return Err(ExecError::internal("V2 requires workers and equality keys"));
        }
        if matches!(plan.join_type, JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin)
            && !plan.right_as_build_side
        {
            return Err(ExecError::internal("Go outer-semi V2 requires a right build child"));
        }
        let keys = plan.build_key_indices.len();
        if [plan.probe_key_indices.len(), plan.build_key_types.len(), plan.probe_key_types.len()] != [keys; 3] {
            return Err(ExecError::internal("V2 key indices and comparison types differ"));
        }
        Ok(())
    }

    /// Go `newTableMeta` over the build child, with the row layout it means.
    fn table_meta(&self, need_scan: bool) -> Result<(JoinTableMeta, RowLayoutMeta), ExecError> {
        let plan = &*self.plan;
        let build_types = self.child_types(true)?;
        let (used, other) = if plan.right_as_build_side {
            (&plan.r_used, &plan.r_used_in_other_condition)
        } else {
            (&plan.l_used, &plan.l_used_in_other_condition)
        };
        let mut table_meta = JoinTableMeta::new(
            &plan.build_key_indices,
            &field_categories(build_types)?,
            &field_categories(&plan.build_key_types)?,
            &field_categories(&plan.probe_key_types)?,
            (!plan.other_condition.is_empty()).then_some(other.as_slice()),
            Some(used),
            need_scan,
        );
        let widths: Vec<_> = table_meta
            .row_columns_order
            .iter()
            .map(|&column| usize::try_from(get_fixed_len(&build_types[column])).ok())
            .collect();
        // Native Float has four-byte row storage but an eight-byte encoded key.
        // Use the chunk ABI, not the abstract category's width, for saved rows.
        table_meta.is_fixed_length = widths.iter().all(Option::is_some);
        table_meta.row_length = if table_meta.is_fixed_length { widths.iter().flatten().sum() } else { 0 };
        let layout = RowLayoutMeta::from_join_table_meta(&table_meta, widths);
        Ok((table_meta, layout))
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> HashJoinV2Exec<C> {
    /// Go `OpenSelf`: opens the join over children its caller has opened, as
    /// an index join does with each task's inner executor; `Close` closes them.
    ///
    /// # Errors
    /// As [`Executor::open`].
    pub fn open_self(&mut self) -> Result<(), ExecError> {
        self.children_open = true;
        let plan = Arc::clone(&self.plan);
        Self::check_plan(&plan)?;
        let mut ctx = HashJoinCtxV2::new(plan.concurrency, plan.join_type, plan.right_as_build_side);
        ctx.has_build_filter = !plan.build_filter.is_empty();
        ctx.has_other_condition = !plan.other_condition.is_empty();
        ctx.need_scan_row_table_after_probe_done = match plan.join_type {
            JoinType::Inner | JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => false,
            JoinType::LeftOuter | JoinType::SemiJoin | JoinType::AntiSemiJoin => !plan.right_as_build_side,
            JoinType::RightOuter => plan.right_as_build_side,
            JoinType::FullOuter => return Err(ExecError::internal("a version 2 hash join is no full outer join")),
        };
        if self.runtime_stats_source.is_some() {
            ctx.stats = Some(HashJoinRuntimeStatsV2::shared(plan.concurrency, ctx.partition_number, self.is_ga));
            ctx.hash_state_stats = Some(Arc::new(HashStateRuntimeStats::new()));
            ctx.joined_rows = Some(Arc::new((0..plan.concurrency).map(|_| Mutex::default()).collect()));
        }
        if self.memory.tmp_storage_on_oom() && ctx.partition_number > 1 {
            ctx.init_max_spill_round();
        }
        let (table_meta, layout) = self.table_meta(ctx.need_scan_row_table_after_probe_done)?;
        let is_not_null = |field: &FieldType| field.flags() & FieldTypeFlags::NOT_NULL != 0;
        let not_null: Vec<_> = self.child_types(true)?.iter().map(is_not_null).collect();
        let mem_tracker =
            Arc::clone(self.mem_tracker.get_or_insert_with(|| self.memory.operator_tracker(self.meta.id())));
        let mut build = HashJoinV2Build::new(ctx.clone(), &plan.build_key_indices, &not_null);
        build.hash_table_context.memory_tracker.attach_to(&mem_tracker);
        build.memory_tracker = Some(mem_tracker);
        let spill = HashJoinSpill::new(
            plan.concurrency,
            ctx.partition_number,
            self.child_types(false)?,
            Arc::clone(&build.hash_table_context.memory_tracker),
            self.memory.clone(),
            self.meta.id(),
        );
        spill.register();
        self.build_state = Some(BuildState { build, spill });
        let keys = |indices: &[usize], types: &[FieldType]| JoinKeyColumns {
            indices: indices.to_vec(),
            types: types.to_vec(),
            modes: table_meta.serialize_modes.clone(),
        };
        let filter = |filter: &[Expression]| {
            (!filter.is_empty()).then(|| JoinFilter::new(self.context.clone(), filter.to_vec(), plan.vectorized))
        };
        self.shared = Some(Arc::new(HashJoinV2Shared {
            context: self.context.clone(),
            memory: self.memory.clone(),
            ctx,
            layout,
            build_keys: keys(&plan.build_key_indices, &plan.build_key_types),
            probe_keys: keys(&plan.probe_key_indices, &plan.probe_key_types),
            probe_key_nullable: plan.probe_key_types.iter().map(|field| !is_not_null(field)).collect(),
            build_filter: filter(&plan.build_filter).map(Arc::new),
            probe_filter: filter(&plan.probe_filter),
            joined_types: self
                .children
                .iter()
                .flatten()
                .flat_map(|child| child.ret_field_types().iter().cloned())
                .collect(),
            max_chunk_size: self.meta.max_chunk_size(),
            table_meta,
            plan,
        }));
        Ok(())
    }

    /// Go `Next`'s `!e.prepared` arm and `initializeForProbe`.
    fn start(&mut self, required_rows: usize) -> Result<HashJoinRun, ExecError> {
        let (Some(shared), Some(mut build_state)) = (&self.shared, self.build_state.take()) else {
            return Err(ExecError::internal("V2 Next before Open"));
        };
        let shared = Arc::clone(shared);
        let (build_index, probe_index) = (self.child_index(true), self.child_index(false));
        let (base, run) = HashJoinRun::new(shared.plan.concurrency, required_rows);
        build_state.build.ctx.finished = Arc::clone(&base.finished);
        let input = RoundInput::Children {
            build_side_exec: run.lend_child(&mut self.children, build_index)?,
            probe_side_exec: run.lend_child(&mut self.children, probe_index)?,
        };
        let outputs = (0..shared.plan.concurrency)
            .map(|_| ProbeWorkerOutput::new(base.clone(), shared.memory.clone(), self.meta.new_first_chunk()))
            .collect();
        let rounds =
            BuildAndProbe { shared, base: base.clone(), required_rows: Arc::clone(&run.required_rows), outputs };
        run_with_recover(
            &run.waiter_wg,
            move || rounds.start_build_and_probe(build_state, input),
            move |result| {
                if let Err(error) = result {
                    base.send_error(error);
                }
            },
        );
        Ok(run)
    }
}

/// Where a round's rows come from.
enum RoundInput {
    /// The children, which the join has back when the round's readers end.
    Children { build_side_exec: GiveBack<Box<dyn Executor>>, probe_side_exec: GiveBack<Box<dyn Executor>> },
    /// Go `inRestore`: a partition that earlier rounds spilled.
    Restored(RestorePartition),
}

/// Where a worker's probe rows come from.
enum ProbeSide {
    /// The probe side's fetcher.
    Fetched(ProbeWorkerChannels),
    /// Go `restoredProbeInDisk[workerID]`.
    Restored(DataInDiskByChunks),
}

/// The goroutine of Go's `startBuildAndProbe`.
struct BuildAndProbe<C> {
    shared: Arc<HashJoinV2Shared<C>>,
    base: HashJoinCtxBase,
    required_rows: Arc<AtomicUsize>,
    /// Go's `joinChkResourceCh` of each worker, kept from round to round.
    outputs: Vec<ProbeWorkerOutput>,
}

/// The goroutines of one round.
struct Round {
    /// Go `fetchAndProbeHashTable`'s `start`.
    start: Instant,
    /// Go `workerWg`.
    worker_wg: Arc<WaitGroup>,
    /// The fetcher and the workers, until the probe side is done.
    probe_wg: Arc<WaitGroup>,
    table: SharedBuildState,
    /// Go `buildSuccess`.
    build_success: Arc<AtomicBool>,
}

impl<C: Columns + Clone + Send + Sync + 'static> BuildAndProbe<C> {
    /// Go `startBuildAndProbe`: a round over the children, then one for each
    /// spilled partition.
    fn start_build_and_probe(mut self, mut build_state: BuildState, mut input: RoundInput) -> Result<(), ExecError> {
        let max_spill_round = self.shared.ctx.max_spill_round;
        let mut last_round = 0;
        while !self.base.finished.load(Ordering::SeqCst) {
            let Some(built) = self.build_and_probe(build_state, input)? else {
                break;
            };
            build_state = built;
            build_state.collect_spill_stats(last_round);
            build_state.reset();
            build_state.spill.prepare_for_restoring(last_round, max_spill_round)?;
            let Some(partition) = build_state.spill.pop_restore() else {
                break;
            };
            last_round = partition.round;
            if let Some(stats) = &self.shared.ctx.stats {
                stats.lock().unwrap_or_else(PoisonError::into_inner).set_spill_round(last_round);
            }
            input = RoundInput::Restored(partition);
        }
        Ok(())
    }

    /// One round: Go's `fetchAndBuildHashTable`, `fetchAndProbeHashTable` and
    /// the wait for both. The table comes back if it was built.
    fn build_and_probe(
        &mut self,
        mut build_state: BuildState,
        input: RoundInput,
    ) -> Result<Option<BuildState>, ExecError> {
        let mut round = Round {
            start: Instant::now(),
            worker_wg: Arc::new(WaitGroup::new()),
            probe_wg: Arc::new(WaitGroup::new()),
            table: SharedBuildState::default(),
            build_success: Arc::default(),
        };
        let probe_sides: Vec<_> = match input {
            RoundInput::Children { build_side_exec, probe_side_exec } => {
                let build_finished = self.fetch_and_build_hash_table(&round, build_state, build_side_exec);
                self.start_probe_fetcher(&mut round, probe_side_exec, build_finished)
            }
            RoundInput::Restored(partition) => {
                let (files, probe_files): (_, Vec<_>) =
                    partition.files.into_iter().map(|files| (files.build, files.probe)).unzip();
                let fields = build_state.spill.build_field_types().to_vec();
                // Go drops this error and ends the join without the
                // partition's rows; here the statement fails.
                build_state.fetch_and_build_hash_table(&self.shared, BuildInput::Restored { files, fields })?;
                let _ = round.table.set(build_state);
                round.build_success.store(true, Ordering::SeqCst);
                probe_files.into_iter().map(ProbeSide::Restored).collect()
            }
        };
        self.probe(&round, probe_sides);
        let Round { table, build_success, .. } = round;
        // Every goroutine that shared the table has ended.
        let build_state = Arc::into_inner(table).and_then(OnceLock::into_inner);
        Ok(build_state.filter(|_| build_success.load(Ordering::SeqCst)))
    }

    /// Go `fetchAndBuildHashTable`; the channel is its `buildFinished`.
    fn fetch_and_build_hash_table(
        &self,
        round: &Round,
        mut build_state: BuildState,
        mut build_side_exec: GiveBack<Box<dyn Executor>>,
    ) -> Receiver<ExecError> {
        let (build_finished_tx, build_finished) = bounded(1);
        let (shared, table) = (Arc::clone(&self.shared), Arc::clone(&round.table));
        run_with_recover(
            &round.worker_wg,
            move || {
                let input = BuildInput::Child(build_side_exec.get_mut().as_mut());
                let built = build_state.fetch_and_build_hash_table(&shared, input);
                let _ = table.set(build_state);
                built
            },
            // Go `handleFetchAndBuildHashTablePanic` closes `buildFinished`.
            move |built| {
                if let Err(error) = built {
                    let _ = build_finished_tx.send(error);
                }
            },
        );
        build_finished
    }

    /// Go `startProbeFetcher`.
    fn start_probe_fetcher(
        &self,
        round: &mut Round,
        probe_side_exec: GiveBack<Box<dyn Executor>>,
        build_finished: Receiver<ExecError>,
    ) -> Vec<ProbeSide> {
        let ctx = &self.shared.ctx;
        let (fetcher, channels) = ProbeSideTupleFetcherBase::initialize_for_probe(
            ctx.concurrency,
            self.base.clone(),
            probe_side_exec,
            Arc::clone(&self.required_rows),
            build_finished,
            self.shared.memory.clone(),
        );
        round.build_success = Arc::clone(&fetcher.build_success);
        let max_chunk_size = self.shared.max_chunk_size;
        let can_skip_if_build_empty = ctx.can_skip_probe_if_hash_table_is_empty();
        let need_scan_after_probe_done = ctx.need_scan_row_table_after_probe_done;
        let should_limit_probe_fetch_size = ctx.should_limit_probe_fetch_size();
        let (base, table, probed) = (self.base.clone(), Arc::clone(&round.table), added(&round.probe_wg));
        run_with_recover(
            &round.worker_wg,
            move || {
                let _probed = probed;
                fetcher.fetch_probe_side_chunks(
                    max_chunk_size,
                    || table.get().is_none_or(|state| state.build.hash_table_context.hash_table.is_hash_table_empty()),
                    || table.get().is_some_and(BuildState::is_spill_triggered),
                    can_skip_if_build_empty,
                    need_scan_after_probe_done,
                    should_limit_probe_fetch_size,
                )
            },
            move |fetched| {
                if let Err(error) = fetched {
                    base.send_error(error);
                }
            },
        );
        channels.into_iter().map(ProbeSide::Fetched).collect()
    }

    /// Go `startProbeJoinWorkers` and `waitJoinWorkers`. A worker keeps its
    /// probe, which borrows the table, for the scan after every worker's
    /// probe is done.
    fn probe(&mut self, round: &Round, probe_sides: Vec<ProbeSide>) {
        let (outputs_tx, outputs) = bounded(probe_sides.len());
        let (scan_ready_tx, scan_ready) = bounded(0);
        let probe_collision = Arc::new(AtomicU64::new(0));
        for (worker_id, (output, probe_side)) in self.outputs.drain(..).zip(probe_sides).enumerate() {
            let worker = ProbeWorkerV2 {
                worker_id,
                shared: Arc::clone(&self.shared),
                table: Arc::clone(&round.table),
                build_success: Arc::clone(&round.build_success),
                start: round.start,
                probe_collision: Arc::clone(&probe_collision),
                scan_ready: scan_ready.clone(),
            };
            let outputs_tx = outputs_tx.clone();
            let mut output = GiveBack::new(output, move |output| {
                let _ = outputs_tx.send(output);
            });
            let (base, probed) = (self.base.clone(), added(&round.probe_wg));
            run_with_recover(
                &round.worker_wg,
                move || worker.run(output.get_mut(), probe_side, probed),
                // Go `handleProbeWorkerPanic`, `joinResult.err`.
                move |result| {
                    if let Err(error) = result {
                        base.send_error(error);
                    }
                },
            );
        }
        round.probe_wg.wait();
        if let Some(stats) = &self.shared.ctx.stats {
            let probe_collision = probe_collision.load(Ordering::SeqCst);
            stats.lock().unwrap_or_else(PoisonError::into_inner).finish_probe(round.start, probe_collision);
        }
        drop(scan_ready_tx);
        round.worker_wg.wait();
        self.outputs.extend(outputs.try_iter());
    }
}

/// Go `ProbeWorkerV2`, for one round.
struct ProbeWorkerV2<C> {
    worker_id: usize,
    shared: Arc<HashJoinV2Shared<C>>,
    table: SharedBuildState,
    build_success: Arc<AtomicBool>,
    /// Go `startProbeJoinWorkers`' `start`.
    start: Instant,
    /// The sum of Go's `GetProbeCollision`.
    probe_collision: Arc<AtomicU64>,
    /// Disconnected once every worker has probed its rows.
    scan_ready: Receiver<()>,
}

impl<C: Columns + Clone + Send + Sync + 'static> ProbeWorkerV2<C> {
    /// Go `runJoinWorker` or `restoreAndProbe`, and then
    /// `scanRowTableAfterProbeDone`; `probed` ends with the first of them.
    fn run(
        self,
        output: &mut ProbeWorkerOutput,
        probe_side: ProbeSide,
        probed: GiveBack<Arc<WaitGroup>>,
    ) -> Result<(), ExecError> {
        let first = match &probe_side {
            ProbeSide::Fetched(channels) => Self::probe_side_result(output, channels),
            ProbeSide::Restored(_) => None,
        };
        // The build has ended once there is a chunk or there will be none.
        let Some(state) = self.table.get().filter(|_| self.build_success.load(Ordering::SeqCst)) else {
            return Ok(());
        };
        let mut probe = self.shared.join_probe(state, self.worker_id);
        let probe = probe.as_mut();
        let mut probe_time = Duration::ZERO;
        let result = match probe_side {
            ProbeSide::Fetched(channels) => self.run_join_worker(probe, output, first, &channels, &mut probe_time),
            ProbeSide::Restored(in_disk) => {
                let chk = Chunk::new_chunk_with_capacity(state.spill.probe_field_types(), SPILL_CHUNK_SIZE);
                self.restore_and_probe(probe, output, in_disk, chk, &mut probe_time)
            }
        };
        self.update_probe_statistic(probe, probe_time);
        if matches!(result, Ok(false)) {
            return Ok(());
        }
        // Go flushes even after a probe error; a spill failure replaces it.
        probe.spill_remaining_probe_chunks()?;
        result?;
        output.send_rest();
        if !probe.need_scan_row_table() {
            return Ok(());
        }
        drop(probed);
        select_biased! {
            recv(output.base.close_ch) -> _ => Ok(()),
            recv(self.scan_ready) -> _ => self.scan_row_table_after_probe_done(probe, output),
        }
    }

    /// Go `updateProbeStatistic`, with the worker's `joinedRows` and
    /// collisions.
    fn update_probe_statistic(&self, probe: &mut dyn ProbeV2, probe_time: Duration) {
        self.probe_collision.fetch_add(probe.get_probe_collision(), Ordering::SeqCst);
        if let Some(rows) = &self.shared.ctx.joined_rows {
            rows[self.worker_id].lock().unwrap_or_else(PoisonError::into_inner).add_rows(probe.take_joined_rows());
        }
        if let Some(stats) = &self.shared.ctx.stats {
            stats.lock().unwrap_or_else(PoisonError::into_inner).update_probe_statistic(self.start, probe_time);
        }
    }

    /// `<-w.probeResultCh`; `None` at the end of the probe side and when the
    /// join is closed.
    fn probe_side_result(output: &ProbeWorkerOutput, channels: &ProbeWorkerChannels) -> Option<Chunk> {
        let probe_side_result = select_biased! {
            recv(output.base.close_ch) -> _ => None,
            recv(channels.probe_result_ch) -> chk => chk.ok(),
        };
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
        probe_side_result
    }

    /// Go `runJoinWorker`; false when the join is closed.
    fn run_join_worker(
        &self,
        probe: &mut dyn ProbeV2,
        output: &mut ProbeWorkerOutput,
        first: Option<Chunk>,
        channels: &ProbeWorkerChannels,
        probe_time: &mut Duration,
    ) -> Result<bool, ExecError> {
        if !output.get_new_join_result() {
            return Ok(false);
        }
        let mut probe_side_result = first;
        while let Some(chk) = probe_side_result {
            trigger_intest(2)?;
            let start = Instant::now();
            probe.set_chunk_for_probe(chk)?;
            let Some(chk) = self.probe_and_send_result(probe, output, start, probe_time)? else {
                return Ok(false);
            };
            // Give back to probe fetcher
            let _ = channels.probe_chk_resource_ch.send(ProbeChkResource { chk, dest: self.worker_id });
            probe_side_result = Self::probe_side_result(output, channels);
        }
        Ok(true)
    }

    /// Go `restoreAndProbe`; false when the join is closed.
    fn restore_and_probe(
        &self,
        probe: &mut dyn ProbeV2,
        output: &mut ProbeWorkerOutput,
        mut in_disk: DataInDiskByChunks,
        mut restored_chk_buf: Chunk,
        probe_time: &mut Duration,
    ) -> Result<bool, ExecError> {
        if !output.get_new_join_result() {
            return Ok(false);
        }
        for index in 0..in_disk.num_chunks() {
            if !matches!(output.base.close_ch.try_recv(), Err(TryRecvError::Empty)) {
                return Ok(false);
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            in_disk
                .fill_chunk(index, &mut restored_chk_buf)
                .map_err(|error| ExecError::SpillFailed(error.to_string()))?;
            trigger_intest(2)?;
            let start = Instant::now();
            probe.set_restored_chunk_for_probe(restored_chk_buf)?;
            let Some(chk) = self.probe_and_send_result(probe, output, start, probe_time)? else {
                return Ok(false);
            };
            restored_chk_buf = chk;
        }
        Ok(true)
    }

    /// Go `probeAndSendResult`: joins the probe's chunk and gives it back
    /// empty; `None` when the join is closed.
    fn probe_and_send_result(
        &self,
        probe: &mut dyn ProbeV2,
        output: &mut ProbeWorkerOutput,
        start: Instant,
        probe_time: &mut Duration,
    ) -> Result<Option<Chunk>, ExecError> {
        let waited = output.wait_time;
        while !probe.is_current_chunk_probe_done() {
            probe.probe(output.chk(), self.shared.memory.sql_killer())?;
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/processOneProbeChunkPanic");
            if output.chk().is_full() && !output.sending_result() {
                return Ok(None);
            }
        }
        *probe_time += start.elapsed().saturating_sub(output.wait_time - waited);
        let mut chk = probe.take_probe_chunk().expect("a probe keeps its chunk until it is taken");
        chk.reset();
        Ok(Some(chk))
    }

    /// Go `scanRowTableAfterProbeDone`.
    fn scan_row_table_after_probe_done(
        &self,
        probe: &mut dyn ProbeV2,
        output: &mut ProbeWorkerOutput,
    ) -> Result<(), ExecError> {
        probe.init_for_scan_row_table();
        if !output.get_new_join_result() {
            return Ok(());
        }
        while !probe.is_scan_row_table_done() {
            probe.scan_row_table(output.chk(), self.shared.memory.sql_killer())?;
            trigger_intest(4)?;
            if output.chk().is_full() && !output.sending_result() {
                return Ok(());
            }
        }
        output.send_rest();
        Ok(())
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> Executor for HashJoinV2Exec<C> {
    /// Go `Open`.
    fn open(&mut self) -> Result<(), ExecError> {
        self.close_owned()?;
        self.children_open = true;
        for child in self.children.iter_mut().flatten() {
            child.open()?;
        }
        self.open_self()
    }

    /// Go `Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if self.run.is_none() {
            self.run = Some(self.start(req.required_rows())?);
        }
        self.run.as_ref().expect("the goroutines are started").next(req)
    }

    /// Go `Close`.
    fn close(&mut self) -> Result<(), ExecError> {
        self.close_owned()
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }
}

impl<C> Drop for HashJoinV2Exec<C> {
    /// A join dropped without its `Close` is closed here.
    fn drop(&mut self) {
        let _ = self.close_owned();
    }
}

fn field_categories(fields: &[FieldType]) -> Result<Vec<ColumnType>, ExecError> {
    fields
        .iter()
        .map(|field| {
            Ok(match field.code() {
                FieldTypeCode::Tiny
                | FieldTypeCode::Short
                | FieldTypeCode::Int24
                | FieldTypeCode::Long
                | FieldTypeCode::LongLong => {
                    if field.flags() & FieldTypeFlags::UNSIGNED != 0 {
                        ColumnType::UnsignedInt
                    } else {
                        ColumnType::Int
                    }
                }
                FieldTypeCode::Year => ColumnType::Year,
                FieldTypeCode::Duration => ColumnType::Duration,
                FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp => {
                    ColumnType::DateTime
                }
                FieldTypeCode::Float | FieldTypeCode::Double => ColumnType::Float,
                FieldTypeCode::Varchar
                | FieldTypeCode::VarString
                | FieldTypeCode::String
                | FieldTypeCode::Blob
                | FieldTypeCode::TinyBlob
                | FieldTypeCode::MediumBlob
                | FieldTypeCode::LongBlob => {
                    if field.runtime_collator().can_use_raw_mem_as_key() {
                        ColumnType::BinaryString
                    } else {
                        ColumnType::String
                    }
                }
                FieldTypeCode::NewDecimal => ColumnType::Decimal,
                FieldTypeCode::Enum => {
                    if field.flags() & FieldTypeFlags::ENUM_SET_AS_INT != 0 {
                        ColumnType::EnumInt
                    } else {
                        ColumnType::Enum
                    }
                }
                FieldTypeCode::Set => ColumnType::Set,
                FieldTypeCode::Json => ColumnType::Json,
                FieldTypeCode::VectorFloat32 => ColumnType::VectorFloat32,
                FieldTypeCode::Bit => ColumnType::Bit,
                FieldTypeCode::Null => ColumnType::Null,
                other => {
                    return Err(ExecError::unsupported(format!(
                        "V2 native row metadata for {other:?}"
                    )))
                }
            })
        })
        .collect()
}

/// Go `issue59377Intest`.
pub(crate) fn issue59377_intest() -> Result<(), ExecError> {
    let mut err = Ok(());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/Issue59377", |_| {
        err = Err(ExecError::internal("Random failpoint error is triggered"));
    });
    err
}

/// Go `triggerIntest`.
pub(crate) fn trigger_intest(err_probability: i32) -> Result<(), ExecError> {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/slowWorkers", |value| {
        if value.bool() {
            let num = tidb_go_rand::int31n(100_000);
            if num < 2 {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(num as u64));
            }
        }
    });

    let mut err = Ok(());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/panicOrError", |value| {
        if value.bool() {
            let num = tidb_go_rand::int31n(100_000);
            if num < err_probability / 2 {
                panic!("Random failpoint panic");
            } else if num < err_probability {
                err = Err(ExecError::internal("Random failpoint error is triggered"));
            }
        }
    });
    err
}

#[cfg(test)]
#[path = "executor/build_progress.rs"]
mod build_progress;

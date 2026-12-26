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

//! `pkg/executor/sortexec` `SortExec`: the `ORDER BY` operator.
//!
//! Like Go's `Open`, the executor sorts in parallel
//! ([`parallel_sort`]: `ExecutorConcurrency` workers, their runs merged, the
//! spill helper writing merged runs to disk); the unparallel mode of serial
//! sorted partitions stays as Go's test hook (`InitUnparallelModeForTest`).
//!
//! Nulls sort before non-NULL values ascending and after them descending.
//!
//! Row comparison is `tidb_expr::compare_datums` — the shared,
//! collation-aware datum comparator (Go `types/datum.go` `Datum.Compare`
//! via `pkg/util/chunk/compare.go` `GetCompareFunc`). A comparison error
//! (an unorderable key kind) is captured during the sort and returned from
//! `Next`, as Go returns it from `Next`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod parallel_sort;
pub mod topn;
pub mod topn_chunk_heap;
pub mod sort_partition;
pub mod topn_spill;

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_driver_error::ExecError;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::compare::ColumnCompareFunc;
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, FieldType};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_memory::{ArcAction, Tracker};

use tidb_variable::mem_quota::StatementMemory;
use tidb_driver_error::panic_recovery::recover_and_log;

use crate::parallel_sort::{
    ParallelSortContext, ParallelSortSpillAction, ParallelSortSpillHelper, SortKeys,
};
use crate::sort_partition::{spill_action, SortPartition, SPILL_CHUNK_SIZE};

use tidb_expression_aggregation::ByItems;

#[derive(Clone)]
struct MergeHead {
    partition_id: usize,
    key: Vec<Datum>,
}

/// Evaluates every supported by-item against `row`, producing an owned
/// merge-head key.
///
/// The in-memory sort does not call this: like Go, it compares cells in the
/// retained chunks directly. Owned keys are needed only while merging run
/// heads, including spilled rows whose source chunk can be reloaded.
pub fn eval_sort_key<C: Columns>(
    by_items: &[ByItems],
    ctx: &C,
    row: Row<'_>,
) -> Result<Vec<Datum>, ExecError> {
    let mut key = Vec::with_capacity(by_items.len());
    for item in by_items {
        match &item.expr {
            Expression::Column(_) => {
                key.push(item.expr.eval(ctx, row)?);
            }
            // Go's `buildKeyColumns` omits constants, so even a deferred
            // constant is never evaluated while sorting or merging rows.
            // Keep a positional placeholder for callers that zip keys with
            // by-items; `less_row` skips this slot below.
            Expression::Constant(_) => key.push(Datum::Null),
            _ => return Err(ExecError::unsupported("Get unexpected expression")),
        }
    }
    Ok(key)
}

/// Go `SortExec.buildKeyColumns`: only direct child columns and constants are
/// valid executor sort keys. Planner expressions must be materialized by a
/// projection before they reach this operator.
pub fn build_key_columns(by_items: &[ByItems]) -> Result<(), ExecError> {
    if by_items
        .iter()
        .any(|item| !matches!(&item.expr, Expression::Column(_) | Expression::Constant(_)))
    {
        return Err(ExecError::unsupported("Get unexpected expression"));
    }
    Ok(())
}

/// Go `lessRow`: the first non-equal by-item decides, and `Desc` negates it.
///
/// Each key compares under ITS OWN derived collation (Go builds `keyCmpFuncs`
/// from the by-item's `RetType`): `ORDER BY ci_col` orders `a, A, b, B`, not
/// the byte order `A, B, a, b`.
pub fn less_row(
    by_items: &[ByItems],
    a: &[Datum],
    b: &[Datum],
) -> Result<Ordering, ExecError> {
    for (i, item) in by_items.iter().enumerate() {
        if matches!(&item.expr, Expression::Constant(_)) {
            // Go's `buildKeyColumns` excludes constants, so they cannot affect
            // ordering and must not be evaluated (deferred constants included).
            continue;
        }
        // Go's key comparator comes from the by-item's type
        // (`chunk.GetCompareFunc`): an ENUM or SET orders by its ordinal
        // (`cmpNameValue`), not by its name.
        let mut cmp = match (&a[i], &b[i]) {
            (Datum::Enum(left, _), Datum::Enum(right, _)) => left.value().cmp(&right.value()),
            (Datum::Set(left, _), Datum::Set(right, _)) => left.value().cmp(&right.value()),
            (left, right) => tidb_expr::compare_datums_with_collation(
                left,
                right,
                tidb_expr::collation_derive::collation_of_node(&item.expr),
            )?,
        };
        if item.nulls_high && matches!(a[i], Datum::Null) != matches!(b[i], Datum::Null) {
            // The comparison sorts NULL as the smallest value.
            cmp = cmp.reverse();
        }
        if item.desc {
            cmp = cmp.reverse();
        }
        if cmp != Ordering::Equal {
            return Ok(cmp);
        }
    }
    Ok(Ordering::Equal)
}

/// Compiles Go `keyCmpFuncs` once for direct-column by-items.
///
/// Go's physical Sort accepts columns and constants. Constants are handled as
/// equal keys by `compare_rows`; the common physical-column path is
/// allocation-free just like Go's.
pub(crate) fn compile_compare_funcs(by_items: &[ByItems]) -> Vec<Option<ColumnCompareFunc>> {
    by_items
        .iter()
        .map(|item| {
            item.expr
                .as_column()
                .and_then(|column| column.get_static_type())
                .and_then(tidb_chunk::compare::get_column_compare_func)
        })
        .collect()
}

/// Go `lessRow`: compares two retained chunk rows without allocating keys.
pub fn compare_rows<C: Columns>(
    by_items: &[ByItems],
    compare_funcs: &[Option<ColumnCompareFunc>],
    ctx: &C,
    left: Row<'_>,
    right: Row<'_>,
) -> Result<Ordering, ExecError> {
    for (index, item) in by_items.iter().enumerate() {
        let mut ordering = match (&item.expr, &compare_funcs[index]) {
            (Expression::Column(column), Some(compare)) if column.index >= 0 => {
                let column = usize::try_from(column.index).unwrap_or(usize::MAX);
                if column < left.len() && column < right.len() {
                    let left_column = left
                        .chunk()
                        .expect("a non-empty row has a chunk")
                        .column(column);
                    let right_column = right
                        .chunk()
                        .expect("a non-empty row has a chunk")
                        .column(column);
                    compare(&left_column, left.idx(), &right_column, right.idx())
                } else {
                    let left = item.expr.eval(ctx, left)?;
                    let right = item.expr.eval(ctx, right)?;
                    tidb_expr::compare_datums_with_collation(
                        &left,
                        &right,
                        tidb_expr::collation_derive::collation_of_node(&item.expr),
                    )?
                }
            }
            // A constant has the same value for every input row and cannot
            // affect their order. Go omits it from `keyColumns`.
            (Expression::Constant(_), _) => Ordering::Equal,
            _ => return Err(ExecError::unsupported("Get unexpected expression")),
        };
        if item.desc {
            ordering = ordering.reverse();
        }
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

/// Go `SortExec`: one or more sorted runs, merged.
pub struct SortExec<C: Columns> {
    meta: ExecutorMeta,
    /// Shared immutable sort keys (by-items, compiled comparators, eval ctx,
    /// statement memory, output field types, spill storage) for parallel workers.
    keys: Arc<SortKeys<C>>,
    child: Box<dyn Executor>,
    /// Go `fetched`: whether the child has been drained and sorted.
    fetched: bool,
    /// Go `Unparallel.sortPartitions`: the sorted runs, in creation order.
    /// One entry, unspilled, is the common in-memory case.
    partitions: Vec<SortPartition>,
    /// Go `multiWayMergeImpl.elements`: one current head per live run.
    merge_heads: Vec<MergeHead>,
    /// Whether [`Self::merge_heads`] has been initialized from the runs.
    merge_initialized: bool,
    /// The statement's memory budget, which this operator's tracker hangs off
    /// and whose quota it checks after each `Consume`.
    memory: StatementMemory,
    /// Go `SortExec.memTracker` = `memory.NewTracker(e.ID(), -1)` attached to
    /// `StmtCtx.MemTracker`: this operator's own node in the tracker tree, so
    /// `SHOW`-style tree dumps attribute the bytes to the sort.
    tracker: Arc<Tracker>,
    /// Go `SortExec.diskTracker`.
    disk_tracker: Arc<tidb_disk::Tracker>,
    /// Go `enableTmpStorageOnOOM` = `vardef.EnableTmpStorageOnOOM.Load()`:
    /// `tidb_enable_tmp_storage_on_oom`. With it OFF the sort registers no
    /// spill action, so an overrun goes straight to the 8175 cancellation --
    /// which is exactly what this executor did before spilling existed.
    enable_tmp_storage_on_oom: bool,
    /// Go `spillLimit` = `MemTracker.GetBytesLimit() / 10`.
    spill_limit: i64,
    /// Raised by the current partition's spill action; see
    /// `crate::sort_partition`'s module doc for why a flag stands in for
    /// Go's spill goroutine.
    need_spill: Arc<AtomicBool>,
    /// The action currently registered on the session tracker, kept so
    /// `close` can unbind it.
    registered_action: Option<ArcAction>,
    /// Go `spillChunkSize` (a package var so tests can shrink it).
    spill_chunk_size: usize,
    /// Go `ExecutorConcurrency`, the parallel sort's worker count.
    concurrency: usize,
    /// Go `IsUnparallel`: `Open` clears it; only a test sets it.
    is_unparallel: bool,
    /// Go `Parallel.spillHelper`.
    parallel_helper: Option<Arc<ParallelSortSpillHelper>>,
    /// Whether the parallel result still comes from the merged in-memory run
    /// (Go `generateResultFromMemory`), which a spill request moves to disk.
    parallel_in_memory: bool,
    /// What the fetcher charged for the in-memory run (the workers'
    /// `totalMemoryUsage`), released when it spills.
    parallel_memory_usage: i64,
    /// Go `len(spillHelper.sortedRowsInDisk)` and their rows, for tests.
    parallel_spilled_runs: usize,
    parallel_spilled_rows: i64,
}

impl<C> SortExec<C>
where
    C: Columns + Clone + Send + Sync + 'static,
{
    /// Builds a sort of `child`'s rows by `by_items`, evaluated with `ctx`.
    /// `memory` is the statement's budget (Go: the `StmtCtx.MemTracker` the
    /// operator attaches to). It is a required argument rather than an
    /// optional one so a new call site cannot produce an UNACCOUNTED sort by
    /// omitting it.
    #[must_use]
    pub fn new(
        meta: ExecutorMeta,
        by_items: Vec<ByItems>,
        child: Box<dyn Executor>,
        ctx: C,
        memory: StatementMemory,
    ) -> Self {
        let compare_funcs = compile_compare_funcs(&by_items);
        let tracker = memory.operator_tracker(meta.id());
        let disk_tracker = memory.operator_disk_tracker(meta.id());
        let spill_limit = memory.quota() / 10;
        let enable_tmp_storage_on_oom = memory.tmp_storage_on_oom();
        let keys = Arc::new(SortKeys {
            by_items,
            compare_funcs,
            ctx,
            memory: memory.clone(),
            field_types: child.ret_field_types().into(),
            spill_storage: memory.spill_storage(),
        });
        SortExec {
            meta,
            keys,
            child,
            fetched: false,
            partitions: Vec::new(),
            merge_heads: Vec::new(),
            merge_initialized: false,
            memory,
            tracker,
            disk_tracker,
            enable_tmp_storage_on_oom,
            spill_limit,
            need_spill: Arc::new(AtomicBool::new(false)),
            registered_action: None,
            spill_chunk_size: SPILL_CHUNK_SIZE,
            concurrency: usize::try_from(tidb_vardef::defaults::DEF_EXECUTOR_CONCURRENCY)
                .unwrap_or(1),
            is_unparallel: false,
            parallel_helper: None,
            parallel_in_memory: false,
            parallel_memory_usage: 0,
            parallel_spilled_runs: 0,
            parallel_spilled_rows: 0,
        }
    }

    /// Go `ExecutorConcurrency` as `Open` reads it: the parallel sort's
    /// worker count.
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    /// Go `InitUnparallelModeForTest` with `IsUnparallel = true`, called after
    /// `Open` as Go's tests do.
    pub fn init_unparallel_mode_for_test(&mut self) {
        self.is_unparallel = true;
    }

    /// Go `IsSpillTriggeredInParallelSortForTest`.
    #[must_use]
    pub fn is_spill_triggered_in_parallel_sort_for_test(&self) -> bool {
        self.parallel_spilled_runs > 0
    }

    /// Go `GetSpilledRowNumInParallelSortForTest`.
    #[must_use]
    pub fn get_spilled_row_num_in_parallel_sort_for_test(&self) -> i64 {
        self.parallel_spilled_rows
    }

    /// Go `SetSmallSpillChunkSizeForTest`: shrink the spill chunk so a test
    /// can produce many spilled chunks without a large data set.
    pub fn set_spill_chunk_size_for_test(&mut self, size: usize) {
        self.spill_chunk_size = size;
    }

    /// Bytes this sort has written to spill files (Go `SortExec.diskTracker`).
    #[must_use]
    pub fn bytes_in_disk(&self) -> i64 {
        self.disk_tracker.bytes_consumed()
    }

    /// How many sorted runs the sort produced; more than one means the sort
    /// spilled. For tests and diagnostics.
    #[must_use]
    pub fn num_partitions(&self) -> usize {
        self.partitions.len()
    }

    /// Runs that actually hold rows. A spill that fires while the child is
    /// already exhausted leaves a trailing EMPTY run, so `num_partitions`
    /// alone does not prove the merge had anything to merge.
    #[must_use]
    pub fn num_non_empty_partitions(&self) -> usize {
        self.partitions
            .iter()
            .filter(|partition| partition.num_rows() > 0)
            .count()
    }

    /// Go `switchToNewSortPartition`: start a fresh run and point the spill
    /// action at it.
    fn new_partition(&mut self, fields: &[FieldType]) -> SortPartition {
        let mut partition =
            SortPartition::new(fields.to_vec(), &self.tracker, self.memory.spill_storage());
        partition.set_small_spill_chunk_size_for_test(self.spill_chunk_size);
        if self.enable_tmp_storage_on_oom {
            partition.attach_disk_tracker(&self.disk_tracker);
            let (action, need_spill) = spill_action(&partition, self.spill_limit);
            self.need_spill = need_spill;
            let action: ArcAction = action;
            self.memory
                .session_tracker()
                .fallback_old_and_set_new_action(Arc::clone(&action));
            self.registered_action = Some(action);
        }
        partition
    }

    /// Go `fetchChunksUnparallel` + `storeChunk`: drain the child into sorted
    /// runs, spilling whenever the memory action says to.
    fn fetch_and_sort(&mut self) -> Result<(), ExecError> {
        build_key_columns(&self.keys.by_items)?;

        let fields: Vec<FieldType> = self.meta.ret_field_types().to_vec();
        let mut current = self.new_partition(&fields);

        loop {
            let mut chunk = self.child.new_chunk();
            self.child.next(&mut chunk)?;
            if chunk.num_rows() == 0 {
                break;
            }
            // Accounting happens INSIDE the loop, which is what makes a query
            // over a large table spill (or stop) early instead of first
            // materializing everything and only then noticing.
            current.add(chunk)?;

            if self.need_spill.swap(false, SeqCst) {
                current.spill_to_disk_with_memory(
                    &self.keys.by_items,
                    &self.keys.compare_funcs,
                    &self.keys.ctx,
                    &self.memory,
                )?;
                self.partitions.push(current);
                current = self.new_partition(&fields);
            }
            // With tmp storage off (or with a partition too small to be worth
            // a file), the action fell through to the cancellation, and this
            // is where the statement stops with 8175.
            self.memory.check()?;

            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/executor/sortexec/unholdSyncLock",
                |value| {
                    if value.bool() {
                        // Ensure that spill can get `syncLock`.
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
                    }
                },
            );
        }

        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/sortexec/waitForSpill",
            |value| {
                if value.bool() {
                    // Ensure that spill is triggered before returning data.
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(50));
                }
            },
        );

        // Go `fetchChunksUnparallel`, before `handleCurrentPartitionBeforeExit`.
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort",
            |value| {
                if value.bool()
                    && self
                        .memory
                        .session_tracker()
                        .session_id
                        .load(std::sync::atomic::Ordering::SeqCst)
                        == 123456
                {
                    self.memory
                        .sql_killer()
                        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryMemoryExceeded);
                }
            },
        );
        current.sort_with_memory(&self.keys.by_items, &self.keys.compare_funcs, &self.keys.ctx, &self.memory)?;
        self.partitions.push(current);
        Ok(())
    }

    /// Go `fetchChunksParallel` and `generateResult`'s choice of source: the
    /// workers' runs merged in memory, or the spilled runs.
    fn fetch_chunks_parallel(&mut self) -> Result<(), ExecError> {
        build_key_columns(&self.keys.by_items)?;
        let helper = ParallelSortSpillHelper::new(Arc::clone(&self.tracker));
        // Go `Open`: `FallbackOldAndSetNewAction(e.Parallel.spillAction)`.
        if self.enable_tmp_storage_on_oom {
            let action = ParallelSortSpillAction::new(Arc::clone(&helper));
            self.memory
                .session_tracker()
                .fallback_old_and_set_new_action(Arc::clone(&action));
            self.registered_action = Some(action);
        }
        let sort = ParallelSortContext {
            helper: &helper,
            tracker: &self.tracker,
            disk_tracker: &self.disk_tracker,
            concurrency: self.concurrency,
            max_chunk_size: self.meta.max_chunk_size(),
            spill_chunk_size: self.spill_chunk_size,
        };
        let result = parallel_sort::fetch_chunks_parallel(&self.keys, self.child.as_mut(), &sort)?;
        if result.sorted_rows_in_disk.is_empty() {
            let merged = self.keys.merge(result.sorted_rows, |_| Ok(()))?;
            self.partitions = vec![merged];
            self.parallel_in_memory = true;
            self.parallel_memory_usage = result.memory_usage;
        } else {
            self.parallel_spilled_runs = result.sorted_rows_in_disk.len();
            self.parallel_spilled_rows =
                result.sorted_rows_in_disk.iter().map(|run| run.num_rows() as i64).sum();
            self.partitions = result.sorted_rows_in_disk;
        }
        self.parallel_helper = Some(helper);
        Ok(())
    }

    /// Go `generateResultFromMemory`'s tail and `generateResultFromDisk`'s
    /// failpoints after a batch: a spill request moves the rest of the
    /// in-memory run to disk (`spillSortedRowsInMemory`).
    fn after_parallel_batch(&mut self) -> Result<(), ExecError> {
        let in_memory = self.parallel_in_memory;
        recover_and_log(log_panic, || {
            parallel_sort::inject_parallel_sort_random_fail(if in_memory { 3 } else { 1 });
            Ok(())
        })?;
        let spill_needed = self
            .parallel_helper
            .as_ref()
            .is_some_and(|helper| helper.is_spill_needed());
        if !in_memory || !spill_needed {
            return Ok(());
        }
        self.parallel_in_memory = false;
        let helper = Arc::clone(self.parallel_helper.as_ref().expect("checked above"));
        let sort = ParallelSortContext {
            helper: &helper,
            tracker: &self.tracker,
            disk_tracker: &self.disk_tracker,
            concurrency: self.concurrency,
            max_chunk_size: self.meta.max_chunk_size(),
            spill_chunk_size: self.spill_chunk_size,
        };
        let mut runs = std::mem::take(&mut self.partitions);
        let merged = runs.pop().expect("the in-memory parallel result is one run");
        let mut sorted_rows_in_disk = Vec::new();
        let tracker = Arc::clone(&self.tracker);
        let memory_usage = self.parallel_memory_usage;
        let mut released = false;
        let result = recover_and_log(log_panic, || {
            parallel_sort::spill_impl(&sort, merged, &mut sorted_rows_in_disk, || {
                let _ = tracker.consume(-memory_usage);
                released = true;
            })
        });
        if released {
            self.parallel_memory_usage = 0;
        }
        self.parallel_spilled_runs = sorted_rows_in_disk.len();
        self.parallel_spilled_rows = sorted_rows_in_disk.iter().map(|run| run.num_rows() as i64).sum();
        self.partitions = sorted_rows_in_disk;
        result
    }


    /// Go `onePartitionSorting` with one run, `externalSorting` (the
    /// multi-way merge over the runs) with several.
    fn append_result(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        // Go's `SortExec.Next` fills the parent chunk until `req.IsFull()`;
        // preserve the caller's required-row bound rather than always
        // emitting a full executor-sized batch.
        let batch = req.required_rows().min(self.meta.max_chunk_size());
        if self.partitions.len() == 1 {
            return self.partitions[0].append_sorted_rows_into(req, batch);
        }
        let mut partitions = std::mem::take(&mut self.partitions);
        let result = (|| -> Result<(), ExecError> {
            if !self.merge_initialized {
                self.merge_heads.clear();
                for (partition_id, partition) in partitions.iter_mut().enumerate() {
                    partition.load_head(&self.keys.by_items, &self.keys.ctx)?;
                    if let Some(key) = partition.head_key() {
                        self.merge_heads.push(MergeHead {
                            partition_id,
                            key: key.to_vec(),
                        });
                    }
                }
                let mut compare_error = None;
                tidb_goruntime::go_heap::init(&mut self.merge_heads, &mut |left, right| {
                    match less_row(&self.keys.by_items, &left.key, &right.key) {
                        Ok(ordering) => ordering == Ordering::Less,
                        Err(error) => {
                            if compare_error.is_none() {
                                compare_error = Some(error);
                            }
                            false
                        }
                    }
                });
                if let Some(error) = compare_error {
                    return Err(error);
                }
                self.merge_initialized = true;
            }
            while req.num_rows() < batch {
                let Some(head) = self.merge_heads.first() else {
                    break;
                };
                let partition_id = head.partition_id;
                partitions[partition_id].take_head_into(req);
                partitions[partition_id].load_head(&self.keys.by_items, &self.keys.ctx)?;
                if let Some(key) = partitions[partition_id].head_key() {
                    self.merge_heads[0].key = key.to_vec();
                    let mut compare_error = None;
                    tidb_goruntime::go_heap::fix(
                        &mut self.merge_heads,
                        0,
                        &mut |left, right| match less_row(
                            &self.keys.by_items,
                            &left.key,
                            &right.key,
                        ) {
                            Ok(ordering) => ordering == Ordering::Less,
                            Err(error) => {
                                if compare_error.is_none() {
                                    compare_error = Some(error);
                                }
                                false
                            }
                        },
                    );
                    if let Some(error) = compare_error {
                        return Err(error);
                    }
                } else {
                    let mut compare_error = None;
                    tidb_goruntime::go_heap::remove(
                        &mut self.merge_heads,
                        0,
                        &mut |left, right| match less_row(
                            &self.keys.by_items,
                            &left.key,
                            &right.key,
                        ) {
                            Ok(ordering) => ordering == Ordering::Less,
                            Err(error) => {
                                if compare_error.is_none() {
                                    compare_error = Some(error);
                                }
                                false
                            }
                        },
                    );
                    if let Some(error) = compare_error {
                        return Err(error);
                    }
                }
            }
            Ok(())
        })();
        self.partitions = partitions;
        result
    }
}

impl<C> Executor for SortExec<C>
where
    C: Columns + Clone + Send + Sync + 'static,
{
    /// Go `Open`: resets the fetched state and opens the child.
    fn open(&mut self) -> Result<(), ExecError> {
        self.fetched = false;
        for partition in &mut self.partitions {
            partition.close();
        }
        self.partitions.clear();
        self.merge_heads.clear();
        self.merge_initialized = false;
        // Go `SortExec.Open`: `e.memTracker.ReplaceBytesUsed(0)` -- a re-opened
        // sort (an Apply's inner side re-runs per outer row) must not keep
        // charging for rows it has just dropped.
        self.tracker.replace_bytes_used(0)?;
        self.need_spill.store(false, SeqCst);
        // Go `Open`: `e.IsUnparallel = false`.
        self.is_unparallel = false;
        self.parallel_helper = None;
        self.parallel_in_memory = false;
        self.parallel_memory_usage = 0;
        self.parallel_spilled_runs = 0;
        self.parallel_spilled_rows = 0;
        self.child.open()
    }

    /// Go `Next`: the first call drains and sorts; every call then appends
    /// sorted rows until the chunk-size bound or exhaustion.
    ///
    /// With one run this is Go's `onePartitionSorting`; with several it is
    /// `externalSorting`, the multi-way merge over the runs.
    ///
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if !self.fetched {
            if self.is_unparallel {
                self.fetch_and_sort()?;
            } else {
                self.fetch_chunks_parallel()?;
            }
            self.fetched = true;
        }
        self.append_result(req)?;
        if !self.is_unparallel {
            self.after_parallel_batch()?;
        }
        Ok(())
    }

    /// Go `Close`: drops the runs and their spill files, unbinds the spill
    /// action, and gives the bytes back to the statement's budget.
    fn close(&mut self) -> Result<(), ExecError> {
        for partition in &mut self.partitions {
            partition.close();
        }
        self.partitions.clear();
        self.merge_heads.clear();
        self.merge_initialized = false;
        if let Some(action) = self.registered_action.take() {
            action.set_finished();
            self.memory
                .session_tracker()
                .unbind_action_from_hard_limit(&action);
        }
        self.parallel_helper = None;
        self.parallel_in_memory = false;
        self.tracker.replace_bytes_used(0)?;
        self.child.close()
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

/// The log of Go `processPanicAndLog`, whose error goes to the caller.
fn log_panic(panic: &(dyn std::any::Any + Send)) {
    tidb_logutil::bg_logger()
        .warn("executor panicked", &tidb_driver_error::panic_recovery::panic_fields("error", panic));
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_vardef::OomAction;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::constant::Constant;
    use tidb_expr::expression::Expression;
    use tidb_exprctx::NoColumns;
    use tidb_sqlkiller::KillSignal;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    /// A test-only source that emits one prebuilt chunk, then EOF (same
    /// helper pattern as the limit/selection tests).
    struct OneChunkSource {
        meta: ExecutorMeta,
        data: Option<Chunk>,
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

    /// A test-only source that emits `rows` in chunks of `chunk_size`, so a
    /// sort sees several child chunks -- which is what lets a spill produce
    /// more than one NON-EMPTY sorted run. A single-chunk source cannot: the
    /// spill fires after the only chunk is in, leaving one full run and one
    /// empty one, and a merge over that is not a merge at all.
    struct ManyChunkSource {
        meta: ExecutorMeta,
        rows: Vec<Vec<Option<i64>>>,
        emitted: usize,
        chunk_size: usize,
    }

    impl Executor for ManyChunkSource {
        fn open(&mut self) -> Result<(), ExecError> {
            self.emitted = 0;
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.emitted + self.chunk_size).min(self.rows.len());
            for row in &self.rows[self.emitted..end] {
                for (c, v) in row.iter().enumerate() {
                    match v {
                        Some(v) => req.append_int64(c, *v),
                        None => req.append_null(c),
                    }
                }
            }
            self.emitted = end;
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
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

    /// A sort over a MULTI-CHUNK source, which is what a spilling sort needs.
    fn multi_chunk_sorter(
        rows: &[Vec<Option<i64>>],
        by: Vec<ByItems>,
        chunk_size: usize,
        memory: StatementMemory,
    ) -> SortExec<NoColumns> {
        let n_cols = rows.first().map_or(1, Vec::len);
        let source = ManyChunkSource {
            meta: ExecutorMeta::new(schema_of(n_cols), 0, 4, chunk_size),
            rows: rows.to_vec(),
            emitted: 0,
            chunk_size,
        };
        SortExec::new(
            ExecutorMeta::new(schema_of(n_cols), 1, 4, 1024),
            by,
            Box::new(source),
            NoColumns,
            memory,
        )
    }

    fn schema_of(n_cols: usize) -> Schema {
        let cols = (0..n_cols)
            .map(|i| {
                let mut c = Column::new(i as i64 + 1, long());
                c.index = i as i64;
                c
            })
            .collect();
        Schema::new(cols)
    }

    fn col_expr(idx: usize) -> Expression {
        let mut c = Column::new(idx as i64 + 1, long());
        c.index = idx as i64;
        Expression::Column(c)
    }

    fn scalar_plus_col_expr(idx: usize) -> Expression {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "plus",
            long(),
            vec![
                col_expr(idx),
                Expression::Constant(Constant::new(Datum::Int(1), long())),
            ],
        ).unwrap()
    }

    /// Builds a sort over one chunk whose rows are given per column as
    /// `Option<i64>` (None = NULL).
    fn sort_over(rows: &[Vec<Option<i64>>], by: Vec<ByItems>) -> SortExec<NoColumns> {
        let n_cols = rows.first().map_or(1, Vec::len);
        let fields: Vec<FieldType> = (0..n_cols).map(|_| long()).collect();
        let mut data = Chunk::new_chunk_with_capacity(&fields, rows.len().max(1));
        for row in rows {
            for (c, v) in row.iter().enumerate() {
                match v {
                    Some(v) => data.append_int64(c, *v),
                    None => data.append_null(c),
                }
            }
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(schema_of(n_cols), 0, 4, 1024),
            data: Some(data),
        };
        SortExec::new(
            ExecutorMeta::new(schema_of(n_cols), 1, 4, 1024),
            by,
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        )
    }

    /// Same as [`sorter`] but with a caller-chosen budget, so a test can pick
    /// a quota the sort must cross.
    fn sorter_with_memory(
        n_cols: usize,
        rows: &[Vec<Option<i64>>],
        by: Vec<ByItems>,
        memory: StatementMemory,
    ) -> SortExec<NoColumns> {
        let fields: Vec<FieldType> = (0..n_cols).map(|_| long()).collect();
        let mut data = Chunk::new_chunk_with_capacity(&fields, rows.len().max(1));
        for row in rows {
            for (c, v) in row.iter().enumerate() {
                match v {
                    Some(v) => data.append_int64(c, *v),
                    None => data.append_null(c),
                }
            }
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(schema_of(n_cols), 0, 4, 1024),
            data: Some(data),
        };
        SortExec::new(
            ExecutorMeta::new(schema_of(n_cols), 1, 4, 1024),
            by,
            Box::new(source),
            NoColumns,
            memory,
        )
    }

    fn one_col_rows(n: i64) -> Vec<Vec<Option<i64>>> {
        (0..n).rev().map(|v| vec![Some(v)]).collect()
    }

    #[test]
    fn a_sort_accounts_its_materialized_rows_against_the_statement() {
        let memory = StatementMemory::default();
        let mut exec = sorter_with_memory(
            1,
            &one_col_rows(64),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
            memory.clone(),
        );
        assert_eq!(memory.bytes_consumed(), 0, "nothing before the fetch");
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        exec.next(&mut req).unwrap();
        let held = memory.bytes_consumed();
        // At least the retained chunk bytes plus one row cursor per row.
        assert!(
            held > tidb_chunk::row::ROW_SIZE * 64,
            "accounted only {held} bytes for 64 retained rows"
        );
        // Go `Close` releases the partition: the statement's budget must come
        // back down, or a session would leak its quota statement by statement.
        exec.close().unwrap();
        assert_eq!(memory.bytes_consumed(), 0);
    }

    #[test]
    fn crossing_the_quota_fails_the_sort_with_8175_under_cancel() {
        // A quota far below what 4096 retained rows need, with spilling OFF
        // (`tidb_enable_tmp_storage_on_oom = 0`). With it ON the same sort
        // spills and completes -- see
        // `a_sort_over_the_quota_spills_to_disk_and_returns_every_row`.
        let memory =
            StatementMemory::new(2048, OomAction::Cancel, 42).with_tmp_storage_on_oom(false);
        let mut exec = sorter_with_memory(
            1,
            &one_col_rows(4096),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
            memory.clone(),
        );
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        match exec.next(&mut req) {
            Err(ExecError::MemoryExceedForQuery { conn_id }) => assert_eq!(conn_id, 42),
            other => panic!("expected the quota to be enforced, got {other:?}"),
        }
    }

    #[test]
    fn the_same_sort_completes_under_log_however_far_it_overruns() {
        let memory = StatementMemory::new(2048, OomAction::Log, 42).with_tmp_storage_on_oom(false);
        let mut exec = sorter_with_memory(
            1,
            &one_col_rows(4096),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
            memory.clone(),
        );
        let out = collect(&mut exec);
        assert_eq!(out.len(), 4096);
        assert_eq!(out[0], vec![Some(0)]);
        assert_eq!(out[4095], vec![Some(4095)]);
    }

    fn collect(exec: &mut SortExec<NoColumns>) -> Vec<Vec<Option<i64>>> {
        exec.open().unwrap();
        let mut out = Vec::new();
        let mut req = exec.new_chunk();
        loop {
            exec.next(&mut req).unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for r in 0..req.num_rows() {
                let row = req.get_row(r);
                out.push(
                    (0..exec.ret_field_types().len())
                        .map(|c| {
                            if row.is_null(c) {
                                None
                            } else {
                                Some(row.get_int64(c))
                            }
                        })
                        .collect(),
                );
            }
        }
        exec.close().unwrap();
        out
    }

    fn rows1(vals: &[Option<i64>]) -> Vec<Vec<Option<i64>>> {
        vals.iter().map(|v| vec![*v]).collect()
    }

    #[test]
    fn ascending_int_sort() {
        let mut e = sort_over(
            &rows1(&[Some(3), Some(1), Some(2)]),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        assert_eq!(collect(&mut e), rows1(&[Some(1), Some(2), Some(3)]));
    }

    #[test]
    fn descending_int_sort() {
        let mut e = sort_over(
            &rows1(&[Some(3), Some(1), Some(2)]),
            vec![ByItems {
                expr: col_expr(0),
                desc: true,
                nulls_high: false,
            }],
        );
        assert_eq!(collect(&mut e), rows1(&[Some(3), Some(2), Some(1)]));
    }

    /// Go `SortExec.buildKeyColumns` accepts only columns and constants. A
    /// scalar by-item must be rejected before the child is drained rather than
    /// evaluated by a Rust-only fallback comparator.
    #[test]
    fn sort_rejects_non_column_by_item_like_go() {
        let mut e = sort_over(
            &rows1(&[Some(2), Some(1)]),
            vec![ByItems {
                expr: scalar_plus_col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        e.open().unwrap();
        let mut req = e.new_chunk();
        let error = e
            .next(&mut req)
            .expect_err("scalar sort keys must be rejected");
        assert!(
            matches!(error, ExecError::Unsupported(ref message) if message == "Get unexpected expression"),
            "unexpected error: {error:?}"
        );
        e.close().unwrap();
    }

    /// Go's `buildKeyColumns` accepts constants but excludes them from the
    /// comparison keys, so a deferred constant must never be evaluated while
    /// sorting. Its key slot stays positional and compares equal.
    #[test]
    fn sort_does_not_evaluate_constant_by_item_like_go() {
        let mut constant = Constant::new(Datum::Int(7), long());
        constant.deferred_expr = Some(Box::new(scalar_plus_col_expr(0)));
        let by = [ByItems {
            expr: Expression::Constant(constant),
            desc: false,
            nulls_high: false,
        }];
        let fields = vec![long()];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 1);
        chunk.append_int64(0, 1);

        let key = eval_sort_key(&by, &NoColumns, chunk.get_row(0)).unwrap();
        assert_eq!(key, vec![Datum::Null]);
        assert_eq!(
            less_row(&by, &[Datum::Null], &[Datum::Int(9)]).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn multi_key_ties_broken_by_second_key() {
        // (col0 asc, col1 desc): col0 ties resolved by larger col1 first.
        let mut e = sort_over(
            &[
                vec![Some(2), Some(1)],
                vec![Some(1), Some(5)],
                vec![Some(2), Some(9)],
                vec![Some(1), Some(7)],
            ],
            vec![
                ByItems {
                    expr: col_expr(0),
                    desc: false,
                    nulls_high: false,
                },
                ByItems {
                    expr: col_expr(1),
                    desc: true,
                    nulls_high: false,
                },
            ],
        );
        assert_eq!(
            collect(&mut e),
            vec![
                vec![Some(1), Some(7)],
                vec![Some(1), Some(5)],
                vec![Some(2), Some(9)],
                vec![Some(2), Some(1)],
            ]
        );
    }

    #[test]
    fn nulls_first_ascending() {
        // Go chunk.cmpNull: NULL is below every value.
        let mut e = sort_over(
            &rows1(&[Some(2), None, Some(1)]),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        assert_eq!(collect(&mut e), rows1(&[None, Some(1), Some(2)]));
    }

    #[test]
    fn nulls_last_descending() {
        // Desc negates the whole comparison, so NULLs move to the end.
        let mut e = sort_over(
            &rows1(&[Some(2), None, Some(1)]),
            vec![ByItems {
                expr: col_expr(0),
                desc: true,
                nulls_high: false,
            }],
        );
        assert_eq!(collect(&mut e), rows1(&[Some(2), Some(1), None]));
    }

    #[test]
    fn eof_after_emission() {
        let mut e = sort_over(
            &rows1(&[Some(2), Some(1)]),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        e.open().unwrap();
        let mut req = e.new_chunk();
        e.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 2);
        e.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
        e.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
        e.close().unwrap();
    }

    /// Go `executor_required_rows_test.go::TestSortRequiredRows`: one sorted
    /// run must stop at the parent's requested row count on every pull, not
    /// fill the executor's full max-sized chunk before returning.
    #[test]
    fn sort_honors_each_output_chunk_required_rows() {
        let mut e = sort_over(
            &rows1(&[
                Some(9),
                Some(8),
                Some(7),
                Some(6),
                Some(5),
                Some(4),
                Some(3),
                Some(2),
                Some(1),
                Some(0),
            ]),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        e.open().unwrap();
        let mut req = e.new_chunk();
        for (required, expected) in [(1, 1), (5, 5), (3, 3), (10, 1)] {
            req.set_required_rows(required, e.max_chunk_size());
            e.next(&mut req).unwrap();
            assert_eq!(req.num_rows(), expected, "required rows: {required}");
        }
        e.close().unwrap();
    }

    #[test]
    fn empty_child_is_empty() {
        let mut e = sort_over(
            &[],
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
        );
        assert_eq!(collect(&mut e), Vec::<Vec<Option<i64>>>::new());
    }

    /// `tmp-storage-path` is process-global, so the tests that redirect it
    /// must not run at the same time inside one test binary -- and that
    /// includes the aggregation's and the TopN's spill tests, which is why the
    /// lock is the CRATE's rather than this module's.
    use crate::test_temp_storage::{scratch_dir as scratch_temp_dir, storage as test_storage};

    fn spill_files_in(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| entry.path())
                    .filter(|path| {
                        path.file_name()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.contains("ChunkDataInDiskByChunks"))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Drains an executor into a flat list of first-column values.
    fn drain_first_col(exec: &mut SortExec<NoColumns>) -> Vec<i64> {
        let mut out = Vec::new();
        loop {
            let mut req = exec.new_chunk();
            exec.next(&mut req).expect("sort must not fail");
            if req.num_rows() == 0 {
                return out;
            }
            for r in 0..req.num_rows() {
                out.push(req.get_row(r).get_int64(0));
            }
        }
    }

    fn asc() -> Vec<ByItems> {
        vec![ByItems {
            expr: col_expr(0),
            desc: false,
            nulls_high: false,
        }]
    }

    /// Go's serial `sortPartition.keyColumnsLess` polls the SQL killer every
    /// 10,240 comparisons. Exercise the partition directly so the pending
    /// signal reaches the comparator checkpoint instead of the fetch loop's
    /// ordinary post-chunk check.
    /// Go `keyColumnsLess`'s `SignalCheckpointForSort`: each comparison
    /// counts 1025, so a killed statement stops a sort of a hundred rows,
    /// far fewer comparisons than `signalCheckpointForSort`.
    #[test]
    fn signal_checkpoint_for_sort_polls_the_killer_within_a_small_sort() {
        let fields = vec![long()];
        let sort_hundred = || {
            let memory = StatementMemory::default();
            let parent = Tracker::new(1, -1);
            let mut partition = SortPartition::new(fields.clone(), &parent, memory.spill_storage());
            let mut chunk = Chunk::new_chunk_with_capacity(&fields, 100);
            for row in 0..100 {
                chunk.append_int64(0, (row * 37) % 100);
            }
            partition.add(chunk).unwrap();
            memory
                .sql_killer()
                .send_kill_signal(KillSignal::QueryInterrupted);
            let by_items = asc();
            let compare_funcs = compile_compare_funcs(&by_items);
            partition.sort_with_memory(&by_items, &compare_funcs, &NoColumns, &memory)
        };
        assert!(
            sort_hundred().is_ok(),
            "without the failpoint no checkpoint is reached"
        );
        let _signal = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort",
            "return(true)",
        );
        assert!(matches!(sort_hundred(), Err(ExecError::Killed(_))));
    }

    /// Go `fetchChunksUnparallel`'s `SignalCheckpointForSort`: connection
    /// 123456's statement is killed for memory before its last run sorts.
    #[test]
    fn signal_checkpoint_for_sort_kills_connection_123456_before_the_unparallel_sort() {
        let _signal = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort",
            "return(true)",
        );
        let rows: Vec<Vec<Option<i64>>> = (0..20).map(|i| vec![Some(19 - i)]).collect();
        for (connection_id, killed) in [(123456, true), (1, false)] {
            let memory = StatementMemory::new(100_000_000, OomAction::Cancel, connection_id);
            let mut exec = multi_chunk_sorter(&rows, asc(), 4, memory);
            exec.open().unwrap();
            exec.init_unparallel_mode_for_test();
            let mut chunk = exec.new_chunk();
            let result = exec.next(&mut chunk);
            assert_eq!(
                matches!(
                    result,
                    Err(ExecError::MemoryExceedForQuery { conn_id: 123456 })
                ),
                killed,
                "{connection_id}: {result:?}"
            );
            exec.close().unwrap();
        }
    }

    /// Go `sortPartition.sortNoLock` recovers the injected panic into the
    /// sort's error.
    #[test]
    fn serial_sort_partition_recovers_a_sort_panic() {
        let _sort_error = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/sortexec/errorDuringSortRowContainer",
            "return(true)",
        );
        let fields = vec![long()];
        let memory = StatementMemory::default();
        let parent = Tracker::new(1, -1);
        let mut partition = SortPartition::new(fields.clone(), &parent, memory.spill_storage());
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 2);
        chunk.append_int64(0, 2);
        chunk.append_int64(0, 1);
        partition.add(chunk).unwrap();
        let by_items = asc();
        let compare_funcs = compile_compare_funcs(&by_items);
        let error = partition
            .sort_with_memory(&by_items, &compare_funcs, &NoColumns, &memory)
            .expect_err("the injected panic is the sort's error");
        assert!(
            format!("{error:?}").contains("sort meet error"),
            "{error:?}"
        );
    }

    #[test]
    fn serial_sort_partition_honors_query_kill_during_batch_sort() {
        let fields = vec![long()];
        let memory = StatementMemory::default();
        let parent = Tracker::new(1, -1);
        let mut partition = SortPartition::new(fields.clone(), &parent, memory.spill_storage());
        let batch_size = 8192usize;
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, batch_size);
        for row in 0..batch_size {
            let value = ((row * 7919) % batch_size) as i64;
            chunk.append_int64(0, value);
        }
        partition.add(chunk).unwrap();

        memory
            .sql_killer()
            .send_kill_signal(KillSignal::QueryInterrupted);
        let by_items = asc();
        let compare_funcs = compile_compare_funcs(&by_items);
        let result = partition.sort_with_memory(&by_items, &compare_funcs, &NoColumns, &memory);
        assert!(
            matches!(result, Err(ExecError::Killed(_))),
            "a killed serial partition sort must return an executor cancellation error: {result:?}"
        );
    }

    /// A single fetched chunk can exceed quota and must spill before sorting completes.
    #[test]
    fn a_single_chunk_input_over_quota_spills() {
        let dir = scratch_temp_dir("single-chunk-sortexec");
        let n = 600i64;
        let rows: Vec<Vec<Option<i64>>> = (0..n).map(|i| vec![Some((i * 7919) % n)]).collect();
        let mut expected: Vec<i64> = rows.iter().map(|r| r[0].expect("no nulls")).collect();
        expected.sort_unstable();

        let memory = StatementMemory::new(1 << 12, OomAction::Cancel, 44)
            .with_spill_storage(test_storage(&dir));
        // One fetched chunk holds every row.
        let mut exec = multi_chunk_sorter(&rows, asc(), 1024, memory);
        exec.open().unwrap();
        exec.init_unparallel_mode_for_test();
        assert_eq!(drain_first_col(&mut exec), expected);
        assert!(
            exec.bytes_in_disk() > 0,
            "a single chunk over quota must spill through the same action as the unparallel path"
        );
        assert!(
            exec.partitions
                .iter()
                .filter(|run| run.num_rows() > 0)
                .all(SortPartition::is_spill_triggered),
            "the non-empty run must be spilled; the fetch loop leaves an empty trailing run"
        );
        exec.close().unwrap();
        assert!(spill_files_in(&dir).is_empty());
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_unparallel_sort_spill_disk() {
        let dir = scratch_temp_dir("sortexec");

        let n = 8192i64;
        let rows: Vec<Vec<Option<i64>>> = (0..n).map(|i| vec![Some((i * 7919) % n)]).collect();
        let mut expected: Vec<i64> = rows.iter().map(|r| r[0].expect("no nulls")).collect();
        expected.sort_unstable();

        // The unspilled reference: a quota this sort fits inside.
        let mut reference = multi_chunk_sorter(&rows, asc(), 256, StatementMemory::default());
        reference.open().unwrap();
        assert_eq!(drain_first_col(&mut reference), expected);
        assert_eq!(reference.num_partitions(), 1);
        assert_eq!(reference.bytes_in_disk(), 0, "the reference must not spill");
        reference.close().unwrap();

        // Now the same sort under a quota it cannot hold, spilling enabled.
        let memory = StatementMemory::new(1 << 16, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = multi_chunk_sorter(&rows, asc(), 256, memory);
        // Small spill chunks so each run becomes many spilled chunks, the
        // shape Go's `SetSmallSpillChunkSizeForTest` produces.
        exec.set_spill_chunk_size_for_test(64);
        exec.open().unwrap();
        exec.init_unparallel_mode_for_test();

        let mut got = Vec::new();
        let mut saw_spill_file = false;
        loop {
            let mut req = exec.new_chunk();
            exec.next(&mut req).expect("a spilling sort must not fail");
            if req.num_rows() == 0 {
                break;
            }
            // DISK WAS ACTUALLY USED: a spill file exists while the sort is
            // still producing rows.
            saw_spill_file |= !spill_files_in(&dir).is_empty();
            for r in 0..req.num_rows() {
                got.push(req.get_row(r).get_int64(0));
            }
        }

        assert!(
            saw_spill_file,
            "no spill file was ever created -- this test proved nothing"
        );
        assert!(
            exec.bytes_in_disk() > 0,
            "the disk tracker must have counted the spilled bytes"
        );
        assert!(
            exec.num_non_empty_partitions() > 1,
            "a spilling sort must produce more than one NON-EMPTY sorted run, got {}",
            exec.num_non_empty_partitions()
        );
        assert_eq!(got, expected, "spilled sort must return the same rows");

        exec.close().unwrap();
        assert!(
            spill_files_in(&dir).is_empty(),
            "close must remove every spill file"
        );
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A DESCENDING spilled sort, so the merge's direction is exercised in
    /// both directions rather than only the one the ascending test pins.
    #[test]
    fn a_spilled_descending_sort_returns_every_row_in_order() {
        let dir = scratch_temp_dir("sortdesc");

        let n = 8192i64;
        let rows: Vec<Vec<Option<i64>>> = (0..n).map(|i| vec![Some((i * 7919) % n)]).collect();
        let mut expected: Vec<i64> = rows.iter().map(|r| r[0].expect("no nulls")).collect();
        expected.sort_unstable_by(|a, b| b.cmp(a));

        let memory = StatementMemory::new(1 << 16, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = multi_chunk_sorter(
            &rows,
            vec![ByItems {
                expr: col_expr(0),
                desc: true,
                nulls_high: false,
            }],
            256,
            memory,
        );
        exec.set_spill_chunk_size_for_test(64);
        exec.open().unwrap();
        let got = drain_first_col(&mut exec);
        assert!(exec.num_non_empty_partitions() > 1, "this test needs runs");
        assert_eq!(got, expected);
        exec.close().unwrap();
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The gate: with `tidb_enable_tmp_storage_on_oom = 0` the SAME sort under
    /// the SAME quota raises 8175 instead of spilling, and leaves no file.
    #[test]
    fn the_same_sort_raises_8175_when_tmp_storage_is_disabled() {
        let dir = scratch_temp_dir("sortgate");

        let memory = StatementMemory::new(1 << 15, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir))
            .with_tmp_storage_on_oom(false);
        let mut exec = sorter_with_memory(
            1,
            &one_col_rows(4096),
            vec![ByItems {
                expr: col_expr(0),
                desc: false,
                nulls_high: false,
            }],
            memory,
        );
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        match exec.next(&mut req) {
            Err(ExecError::MemoryExceedForQuery { conn_id }) => assert_eq!(conn_id, 42),
            other => panic!("expected 8175 with tmp storage disabled, got {other:?}"),
        }
        assert!(spill_files_in(&dir).is_empty(), "no file may be written");
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression test for `SortExec` spilling when the child carries extra
    /// sort-key columns beyond the sort's own output schema (e.g. a Projection
    /// that appends a hidden `ORDER BY` expression column). Spilled chunks must
    /// keep `child.ret_field_types()` so external merge can evaluate `by_items`.
    #[test]
    fn a_spilled_sort_with_hidden_child_key_column_keeps_all_child_columns() {
        let dir = scratch_temp_dir("sort_hidden_key");

        let n = 8192i64;
        // Column 0 is the visible output, column 1 is a hidden sort-key column
        // present in the child schema but omitted from the sort's output meta.
        let rows: Vec<Vec<Option<i64>>> = (0..n)
            .map(|i| {
                let key = (i * 7919) % n;
                vec![Some(i), Some(key)]
            })
            .collect();
        let mut pairs: Vec<(i64, i64)> = rows
            .iter()
            .map(|r| (r[0].expect("no nulls"), r[1].expect("no nulls")))
            .collect();
        pairs.sort_unstable_by_key(|&(_, key)| key);
        let expected: Vec<i64> = pairs.into_iter().map(|(val, _)| val).collect();

        let memory = StatementMemory::new(1 << 16, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let source = ManyChunkSource {
            meta: ExecutorMeta::new(schema_of(2), 0, 4, 256),
            rows,
            emitted: 0,
            chunk_size: 256,
        };
        let mut exec = SortExec::new(
            ExecutorMeta::new(schema_of(1), 1, 4, 256),
            vec![ByItems {
                expr: col_expr(1),
                desc: false,
                nulls_high: false,
            }],
            Box::new(source),
            NoColumns,
            memory,
        );
        exec.set_spill_chunk_size_for_test(64);
        exec.open().unwrap();
        let got = drain_first_col(&mut exec);
        assert!(exec.num_non_empty_partitions() > 1, "this test needs spilled runs");
        assert_eq!(got, expected);
        exec.close().unwrap();
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Spill storage for the tests.
#[cfg(test)]
pub mod test_temp_storage {
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use tidb_spill_storage::{SpillEncryptionMethod, SpillStorage, SpillStorageSpec};

    /// A fresh scratch directory named after the test.
    pub fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("tidb_rust_exec_spill_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch temp dir");
        dir
    }

    /// Opens one immutable authority over `path` for the test statement.
    pub fn storage(path: &Path) -> Arc<SpillStorage> {
        Arc::new(
            SpillStorage::open(SpillStorageSpec {
                path: path.to_owned(),
                quota_bytes: -1,
                encryption: SpillEncryptionMethod::Plaintext,
            })
            .expect("test spill storage"),
        )
    }
}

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

//! `pkg/executor/index_merge_reader.go`: `IndexMergeReaderExecutor` -- the
//! reader that runs several index (or table) access paths over one table and
//! combines their HANDLES by union or intersection before looking the rows up.
//!
//! # What this file owns
//!
//! Index merge is `IndexLookUpReader` with N probes instead of one. The three
//! stages Go names in its own doc comment are all here:
//!
//! 1. the partial workers, which fetch handle batches per access path
//!    (`partialIndexWorker.fetchHandles` :1777, `partialTableWorker.fetchHandles`
//!    :699, both ending in `buildTableTask` :1902/:805) -- modelled as the
//!    [`PartialHandleSource`] trait, because *how* a path produces handles is
//!    already the business of [`crate::access_path`] and
//!    [`crate::index_range`], not of this file;
//! 2. the process worker, which is the actual index-merge algebra
//!    (`fetchLoopUnion` :1245, `fetchLoopUnionWithOrderBy` :1111 with
//!    `handleHeap` :1016, `fetchLoopIntersection` :1577 with
//!    `intersectionProcessWorker.doIntersectionPerPartition` :1433 and
//!    `intersectionCollectWorker.doIntersectionLimitAndDispatch` :1360);
//! 3. the table scan worker, which turns a handle batch into rows
//!    (`indexMergeTableScanWorker.executeTask` :1988 via
//!    `buildFinalTableReader` :854).
//!
//! Stage 2's handle algebra lives here. Stages 1 and 3 reuse the retained
//! physical executor tree. Worker concurrency and handle-state memory
//! accounting remain separate package-parity obligations.
//!
//! # Reuse rather than restatement
//!
//! * [`tidb_table::tables::TableHandle`] identifies local row handles. Union
//!   deduplicates through the shared [`tidb_kv::HandleMap`]; intersection uses the
//!   shared [`tidb_kv::MemAwareHandleMap`] with Go's checkpoint accounting.
//! * [`FinalTableReader`] holds Go's `buildFinalTableReader` inputs: a
//!   reader over an already-known handle list. Stage 3 builds one per task
//!   and drains it, exactly as `executeTask` does.
//! * `tidb_expr::compare_datums_with_collation` is Go
//!   `chunk.GetCompareFunc(keyType)`, already used by [`tidb_executor_sortexec`]; the
//!   order-by heap calls it rather than growing a second comparator.
//! * Range building and key encoding are NOT here at all -- a partial path
//!   arrives as a [`PartialHandleSource`] that has already done that work
//!   through [`crate::index_range`] / [`tidb_table::tables`].
//!
//! # Sequential here, worker-parallel there
//!
//! Go's topology per statement is: one `partialIndexWorker` or
//! `partialTableWorker` goroutine per access path, all writing one `fetchCh`;
//! one `indexMergeProcessWorker` reading it (which, for intersection, fans out
//! again into `IndexMergeIntersectionConcurrency()` `intersectionProcessWorker`
//! goroutines plus an optional `intersectionCollectWorker`); then
//! `LookupTableTaskChannelSize`-buffered `workCh`/`resultCh` feeding several
//! `indexMergeTableScanWorker` goroutines, with the main `Next` goroutine
//! draining `resultCh` in order.
//!
//! This port runs all of that on one thread. What that costs, stage by stage:
//!
//! * **Partial workers.** Go interleaves the paths' batches into `fetchCh` in
//!   whatever order they arrive; this port drains path 0 fully, then path 1,
//!   and so on. Nothing downstream depends on the interleaving: the union
//!   dedup set, the intersection counter map, and the order-by heap are all
//!   order-insensitive over their whole input.
//! * **Intersection fan-out.** Go shards by `task.parTblIdx % workerCnt`, so
//!   each worker owns a disjoint set of partitions and its own handle map --
//!   there is no shared mutable state at all. It also collapses to ONE worker
//!   whenever `hasGlobalIndex`, precisely because a global index would break
//!   that disjointness. A single sequential map over `(partition, handle)`
//!   computes the identical multiset.
//! * **Table scan workers.** Unordered union runs ahead of the table tasks
//!   as Go's process worker does -- by the table workers' count plus
//!   `workCh`'s one slot -- retaining its dedup and LIMIT state across calls,
//!   so an outer LIMIT can close the pipeline without first draining every
//!   partial. Each table
//!   task completes its reader before exposing rows and owns the result chunks;
//!   tasks are handed to `resultCh` in the order the process worker created
//!   them, and `getResultTask` consumes `resultCh` in that order. So the
//!   *task* order is already deterministic in Go, and rows within a task come
//!   out in the task's handle order. Running the readers one at a time changes
//!   latency, not row order.
//!
//! Sequential execution does not establish parity for latency or concurrent
//! failure timing; memory follows Go's modal schedule, in which the partial
//! and process workers finish ahead of the table workers. For result ordering it
//! chooses one of the interleavings Go leaves unspecified:
//!
//! * **Union output order.** Go's first-writer-wins dedup means which of two
//!   duplicate handles' batch position survives depends on goroutine
//!   scheduling; with a pushed limit that decides which handles survive at
//!   all. Go makes no order promise for a union index merge without
//!   `ORDER BY` (the planner puts a `Sort` above when one is needed), so the
//!   path-0-first drain is one legal schedule. See
//!   [`IndexMergeReaderExecutor::pushed_limit`] for the one case where this is
//!   visible.
//! * **Intersection output order.** Go iterates `kv.MemAwareHandleMap.Range`,
//!   which promises no handle order. The shared Rust handle map has the same
//!   unordered traversal contract; a LIMIT without ORDER BY may select any
//!   corresponding prefix of that traversal.
//!
//! # Narrowings, all named
//!
//! * `keepOrder` re-sorting inside `executeTask` (:2030) is a no-op here.
//!   Go sorts each task's handles into KEY order before the coprocessor
//!   request (`buildTableReaderFromHandles`, `canReorderHandles = true`) and
//!   then puts the rows back into `indexOrder`;
//!   the final table reader uses the shared table request handoff to restore
//!   handle order before the retained table operators run.
//!   Unsupported remote shapes retain their native BatchGet fallback.
//! * Partitioning is modelled as an opaque `partition_index` on a batch, not
//!   as Go's `kv.PartitionHandle` wrapper. The dedup/count key is
//!   `(partition_index, handle)`, which is what wrapping achieves. Global
//!   indexes remap their encoded physical IDs in the storage cursor; the
//!   partial worker maps its pruned ordinals to the reader's partition map.
//!   Final row lookup retains that physical identity.
//! * `IndexMergeRuntimeStat` (:2060), the remaining ordered/task accounting, the
//!   `failpoint` injections, `handleWorkerPanic` (:939), `syncErr` (:1734),
//!   correlated-column range rebuilding (`rebuildRangeForCorCol` :201) have
//!   no counterpart in this tier. Index-usage reporting stays on each ordinary
//!   partial scan executor: closing the partials records the same per-plan
//!   coprocessor summaries that Go's root reporter reads in `Close` (:978).
//! * `fetchLoopIntersectionWithOrderBy` (:1569) is an empty `// todo` in Go
//!   itself. It is refused here for the same reason.

#[allow(unused_imports)]
use tidb_hack::collect::CollectResults;
use std::sync::Arc;
use tidb_expression_aggregation::ByItems;
use tidb_expr::expression::Expression;
use tidb_hack::GoCaseCompare;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_core_operator_physicalop::PhysicalTableScan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::builder::{embedded_index_scan, embedded_table_scan, meta, plan_schema};
use tidb_goruntime::go_heap;
use std::collections::{BTreeMap, HashMap, VecDeque};
#[cfg(test)]
use std::collections::BTreeSet;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_charset::Collation;
use tidb_expr::schema::Schema;

use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_driver_error::ExecError;
use tidb_table::tables::TableHandle;
use tidb_table::tables::RowDecodeContext;
use tidb_table::tables::TableCommon;

/// Go `physicalop.PushedDownLimit`: the `LIMIT count OFFSET offset` the
/// planner pushed into the index merge, counted in HANDLES rather than rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PushedDownLimit {
    /// Go `Offset`.
    pub offset: u64,
    /// Go `Count`.
    pub count: u64,
}

/// Go `pushedLimitCountingDown` (:1226): consume `handles` against `limit`,
/// mutating it in place.
///
/// Returns `true` when the whole batch fell inside the offset and the caller
/// should skip to the next one (Go's `next` return); otherwise the retained
/// prefix is returned.
fn pushed_limit_counting_down(
    limit: &mut PushedDownLimit,
    mut handles: Vec<HandleRef>,
) -> (bool, Vec<HandleRef>) {
    let len = handles.len() as u64;
    if len <= limit.offset {
        limit.offset -= len;
        return (true, Vec::new());
    }
    handles.drain(..limit.offset as usize);
    limit.offset = 0;

    let len = handles.len() as u64;
    if len > limit.count {
        handles.truncate(limit.count as usize);
    }
    limit.count -= limit.count.min(len);
    (false, handles)
}

/// A handle together with the physical partition it was read from.
///
/// Go achieves this by WRAPPING the handle in `kv.PartitionHandle` inside the
/// process worker (`fetchLoopUnion` :1284, `doIntersectionPerPartition` :1451)
/// so that the wrapped value is what the handle map keys on. Carrying the
/// partition beside the handle keys on the same pair without needing a third
/// `TableHandle` variant that only index merge would ever build.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct HandleRef {
    /// Go `indexMergeTableTask.parTblIdx`: an index into the pruned partition
    /// list, or `0` for a non-partitioned table.
    pub partition_index: usize,
    /// Go `kv.Handle`.
    pub handle: TableHandle,
}

impl HandleRef {
    /// A handle on a non-partitioned table.
    #[must_use]
    pub fn new(handle: TableHandle) -> Self {
        HandleRef {
            partition_index: 0,
            handle,
        }
    }
}

/// Storage sources have already resolved physical partition identity. Share
/// the KV package's integer/common identity within each resolved partition.
fn merge_handle_key(handle: TableHandle) -> Result<tidb_kv::Handle, ExecError> {
    match handle {
        TableHandle::Int(value) => Ok(tidb_kv::IntHandle::new(value).into()),
        TableHandle::Common(encoded) => tidb_kv::CommonHandle::new(encoded)
            .map(Into::into)
            .map_err(|error| ExecError::internal(format!("invalid merge common handle: {error}"))),
    }
}

/// Go's union HandleMap, with resolved partition ordinals outside the key.
/// Membership never determines output order: the first incoming handle wins.
#[derive(Default)]
struct MergeHandleSet {
    partitions: HashMap<usize, tidb_kv::HandleMap<()>>,
}

impl MergeHandleSet {
    fn insert(&mut self, handle: &HandleRef) -> Result<bool, ExecError> {
        self.insert_with_usage(handle).map(|(inserted, _)| inserted)
    }

    fn insert_with_usage(&mut self, handle: &HandleRef) -> Result<(bool, u64), ExecError> {
        let key = merge_handle_key(handle.handle.clone())?;
        let usage = key.mem_usage();
        let map = self.partitions.entry(handle.partition_index).or_default();
        if map.get(&key).is_some() {
            return Ok((false, usage));
        }
        map.set(key, ());
        Ok((true, usage))
    }
}

/// Typed ordering rows retained across partial, partition and process stages.
/// Materialized rows support dependency-closed sources without inventing field
/// types; production executor sources always preserve their declared types.
#[derive(Clone, Debug)]
pub enum MergeSortKeys {
    /// Rows supplied by materialized handle sources.
    Materialized(Vec<Vec<Datum>>),
    /// Columns with their original declared SQL types.
    Typed {
        /// Owned key columns.
        chunk: Chunk,
        /// Types used to decode each key column.
        fields: Vec<FieldType>,
    },
}

impl Default for MergeSortKeys {
    fn default() -> Self {
        Self::Materialized(Vec::new())
    }
}

impl From<Vec<Vec<Datum>>> for MergeSortKeys {
    fn from(rows: Vec<Vec<Datum>>) -> Self {
        Self::Materialized(rows)
    }
}

impl MergeSortKeys {
    fn typed(fields: Vec<FieldType>, capacity: usize) -> Self {
        Self::Typed {
            chunk: Chunk::new_chunk_with_capacity(&fields, capacity),
            fields,
        }
    }

    /// Number of ordering rows.
    pub fn len(&self) -> usize {
        match self {
            Self::Materialized(rows) => rows.len(),
            Self::Typed { chunk, .. } => chunk.num_rows(),
        }
    }

    /// Whether no ordering rows are retained.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn truncate(&mut self, maximum: usize) {
        match self {
            Self::Materialized(rows) => rows.truncate(maximum),
            Self::Typed { chunk, .. } if chunk.num_rows() > maximum => chunk.truncate_to(maximum),
            _ => {}
        }
    }

    fn datum(&self, row: usize, column: usize) -> Option<std::borrow::Cow<'_, Datum>> {
        match self {
            Self::Materialized(rows) => rows.get(row)?.get(column).map(std::borrow::Cow::Borrowed),
            Self::Typed { chunk, fields } => fields
                .get(column)
                .map(|field| std::borrow::Cow::Owned(chunk.get_row(row).get_datum(column, field))),
        }
    }

}

/// One `indexMergeTableTask` as produced by a partial worker's
/// `buildTableTask` (:1902 / :805).
#[derive(Clone, Debug, Default)]
pub struct PartialHandleBatch {
    /// Go `lookupTableTask.handles`.
    pub handles: Vec<HandleRef>,
    /// Go `lookupTableTask.idxRows`, already reduced to the by-item key
    /// columns -- that reduction is `pruneTableWorkerTaskIdxRows` (:1094),
    /// which for an index path is a no-op because the by-item columns are
    /// already leading.
    ///
    /// Empty unless the index merge has `byItems`; otherwise parallel to
    /// `handles`.
    pub sort_keys: MergeSortKeys,
}

/// Go's partial workers (`partialIndexWorker` :1717, `partialTableWorker`
/// :663) reduced to what the process worker actually consumes: a stream of
/// handle batches.
///
/// The batch-size growth Go performs in `extractTaskHandles` (:1830, doubling
/// `w.batchSize` up to `maxBatchSize`) and the per-path `pushedLimit`
/// short-circuit inside it belong to the implementor, because they are
/// properties of the scan, not of the merge.
pub trait PartialHandleSource: Send {
    /// Go `partial*Worker.fetchHandles` start-up (the `startPartial*Worker`
    /// wrappers, :380 / :518).
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }

    /// The next batch, or `None` at end of path. An empty batch is treated as
    /// end of path, matching `extractTaskHandles` returning no handles.
    fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError>;

    /// Remaining raw handles allowed by a union worker's pushed LIMIT.
    /// The partial workers use this before fetching, like Go's RequiredRows;
    /// a source of materialized batches need only retain the permitted
    /// prefix.
    fn next_batch_with_max_handles(
        &mut self,
        maximum: usize,
    ) -> Result<Option<PartialHandleBatch>, ExecError> {
        if maximum == 0 {
            return Ok(None);
        }
        let mut batch = self.next_batch()?;
        if let Some(batch) = &mut batch {
            batch.handles.truncate(maximum);
            batch.sort_keys.truncate(maximum);
        }
        Ok(batch)
    }

    /// Go `partial*Worker` teardown.
    fn close(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
}

/// One `plannerutil.ByItems` entry, reduced to what `handleHeap.Less` (:1031)
/// needs: the comparison Go picks with `chunk.GetCompareFunc(keyType)` and the
/// `Desc` flag that negates it.
#[derive(Clone, Copy, Debug)]
pub struct MergeByItem {
    /// The key column's derived collation, as [`tidb_executor_sortexec`] uses.
    pub collation: Collation,
    /// Go `ByItems.Desc`.
    pub desc: bool,
}

/// Compile Go's typed key comparators once for a process/partition worker.
/// Retain the originating types so heterogeneous fixture rows can safely use
/// the existing Datum comparator instead of interpreting a different layout.
#[derive(Default)]
struct MergeKeyComparators {
    compiled: std::sync::OnceLock<CompiledMergeComparators>,
}

struct CompiledMergeComparators {
    fields: Vec<FieldType>,
    functions: Vec<Option<tidb_chunk::compare::ColumnCompareFunc>>,
}

fn compare_merge_keys(
    comparators: &MergeKeyComparators,
    by_items: &[MergeByItem],
    a: (&MergeSortKeys, usize),
    b: (&MergeSortKeys, usize),
) -> Result<std::cmp::Ordering, ExecError> {
    let typed = match (a.0, b.0) {
        (
            MergeSortKeys::Typed {
                chunk: left,
                fields: left_fields,
            },
            MergeSortKeys::Typed {
                chunk: right,
                fields: right_fields,
            },
        ) if left_fields.len() >= by_items.len() && right_fields.len() >= by_items.len() => {
            let compiled = comparators
                .compiled
                .get_or_init(|| CompiledMergeComparators {
                    fields: left_fields[..by_items.len()].to_vec(),
                    functions: left_fields
                        .iter()
                        .zip(by_items)
                        .map(|(field, item)| {
                            let mut field = field.clone();
                            field.set_collation(item.collation);
                            tidb_chunk::compare::get_column_compare_func(&field)
                        })
                        .collect(),
                });
            (left_fields[..by_items.len()] == compiled.fields
                && right_fields[..by_items.len()] == compiled.fields)
                .then_some((left, right, &compiled.functions))
        }
        _ => None,
    };
    for (i, item) in by_items.iter().enumerate() {
        let mut order = if let Some((left, right, functions)) = typed {
            if let Some(compare) = &functions[i] {
                compare(&left.column(i), a.1, &right.column(i), b.1)
            } else {
                let left = a.0.datum(a.1, i).expect("typed key column");
                let right = b.0.datum(b.1, i).expect("typed key column");
                tidb_expr::compare_datums_with_collation(&left, &right, item.collation)?
            }
        } else {
            let (Some(left), Some(right)) = (a.0.datum(a.1, i), b.0.datum(b.1, i)) else {
                return Err(ExecError::internal(
                    "index merge by-item key is shorter than the by-item list",
                ));
            };
            tidb_expr::compare_datums_with_collation(&left, &right, item.collation)?
        };
        if item.desc {
            order = order.reverse();
        }
        if !order.is_eq() {
            return Ok(order);
        }
    }
    Ok(std::cmp::Ordering::Equal)
}

/// Go rowIdx. A global task ordinal replaces the pair of partial/task ordinals
/// because this owner receives each task once and never reorders its storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MergeRowIndex {
    task: usize,
    row: usize,
}

/// Go `handleHeap` (:1016).
///
/// Go keeps a `container/heap` whose `Less` is INVERTED for an ascending
/// by-item, so `heap.Pop` yields the currently *largest* key and popping while
/// `Len() > requiredCnt` retains the smallest `requiredCnt` keys. This keeps
/// the same binary-heap invariant as Go, with logarithmic insertion and
/// eviction instead of scanning the entire retained set for each row.
struct HandleHeap {
    /// Go `requiredCnt`; `0` means "keep everything".
    required_cnt: usize,
    by_items: Vec<MergeByItem>,
    key_comparators: MergeKeyComparators,
    /// Go taskMap: even duplicate and evicted rows remain owned until drain.
    tasks: Vec<PartialHandleBatch>,
    /// Heap entries borrow rows by stable indices, not Rust references, so
    /// growing task storage cannot invalidate them.
    entries: Vec<MergeRowIndex>,
    // Drop retained storage before detaching the process tracker.
    memory: Option<MergeProcessMemory>,
}

impl HandleHeap {
    fn new(by_items: Vec<MergeByItem>, pushed_limit: Option<PushedDownLimit>) -> Self {
        // Go separates the logical retention bound from its initial
        // allocation (issue 70910). Large LIMITs must retain every requested
        // candidate without preallocating their entire, possibly huge bound.
        let required_cnt =
            pushed_limit.map_or(0, |limit| limit.count.saturating_add(limit.offset) as usize);
        HandleHeap {
            required_cnt,
            by_items,
            key_comparators: MergeKeyComparators::default(),
            tasks: Vec::new(),
            entries: Vec::with_capacity(required_cnt.min(1024)),
            memory: None,
        }
    }

    fn with_memory(mut self, memory: &crate::StatementMemory, label: i64) -> Self {
        self.memory = Some(MergeProcessMemory::new(memory, label));
        self
    }

    fn consume(&self, bytes: i64) -> Result<(), ExecError> {
        self.memory
            .as_ref()
            .map_or(Ok(()), |memory| memory.consume(bytes))
    }

    fn charge_task(&self, task: usize) -> Result<(), ExecError> {
        // Materialized algebra fixtures have no producer-owned chunk. Real
        // ordered partial sources always provide the typed retained layout.
        if let MergeSortKeys::Typed { chunk, .. } = &self.tasks[task].sort_keys {
            self.consume(chunk.memory_usage())?;
        }
        Ok(())
    }

    /// Runs one heap operation under Go `handleHeap.Less`: the raw comparison
    /// is negated for an ASCENDING item, so "less" means "sorts later". The
    /// first failed comparison is the operation's error.
    fn sift<R>(
        &mut self,
        operation: impl FnOnce(&mut Vec<MergeRowIndex>, &mut dyn FnMut(&MergeRowIndex, &MergeRowIndex) -> bool) -> R,
    ) -> Result<R, ExecError> {
        let (comparators, by_items, tasks) = (&self.key_comparators, &self.by_items, &self.tasks);
        let mut failure = None;
        let result = operation(&mut self.entries, &mut |a, b| {
            failure.is_none()
                && compare_merge_keys(
                    comparators,
                    by_items,
                    (&tasks[a.task].sort_keys, a.row),
                    (&tasks[b.task].sort_keys, b.row),
                )
                .map_or_else(
                    |error| {
                        failure = Some(error);
                        false
                    },
                    |order| order.is_gt(),
                )
        });
        failure.map_or(Ok(result), Err)
    }

    fn retain_task(&mut self, task: PartialHandleBatch) -> usize {
        let index = self.tasks.len();
        self.tasks.push(task);
        index
    }

    /// Go `heap.Push` followed by the `Len() > requiredCnt` eviction (:1150).
    ///
    /// Returns `true` when the value just pushed is the one evicted -- Go's
    /// `top == the row just pushed` test, which is what lets it mark a partial
    /// path `useless`. The eviction itself is what matters; the `uselessMap`
    /// early-exit is a scan-shortening optimization over an already-sorted
    /// path and cannot change the retained set.
    fn push(&mut self, index: MergeRowIndex) -> Result<bool, ExecError> {
        self.sift(|entries, less| go_heap::push(entries, index, less))?;
        // Go charges unsafe.Sizeof(h.idx), a three-word slice header, for
        // each Push/Pop. This is its accounting contract, not Rust slot size.
        self.consume(24)?;
        if self.required_cnt == 0 || self.entries.len() <= self.required_cnt {
            return Ok(false);
        }
        let pushed = self.entries[0] == index;
        self.pop()?;
        Ok(pushed)
    }

    /// Go heap.Pop: remove the largest ordering key and restore the heap.
    fn pop(&mut self) -> Result<MergeRowIndex, ExecError> {
        let result = self.sift(|entries, less| go_heap::pop(entries, less))?.expect("a non-empty heap");
        self.consume(-24)?;
        Ok(result)
    }

    /// Go's final drain (:1172): pop `needCount` times into `fhs` back to
    /// front, which leaves the survivors in by-item order with the smallest
    /// `Offset` of them dropped.
    fn drain_sorted_handles(
        &mut self,
        pushed_limit: Option<PushedDownLimit>,
    ) -> Result<Vec<HandleRef>, ExecError> {
        let len = self.entries.len();
        let need = match pushed_limit {
            Some(limit) => len.saturating_sub(limit.offset as usize),
            None => len,
        };
        if need == 0 {
            return Ok(Vec::new());
        }
        let mut handles = Vec::with_capacity(need);
        for _ in 0..need {
            let index = self.pop()?;
            handles.push(self.tasks[index.task].handles[index.row].clone());
        }
        // Go fills the output backward while popping the largest keys.
        handles.reverse();
        Ok(handles)
    }
}

/// A merge worker's tracker and canonical statement cancellation authority.
/// Rust ownership mirrors Go's deferred Detach, including early error exits.
struct MergeProcessMemory {
    tracker: std::sync::Arc<tidb_memory::Tracker>,
    memory: crate::StatementMemory,
}

impl MergeProcessMemory {
    fn new(memory: &crate::StatementMemory, label: i64) -> Self {
        // Go's worker tracker attaches to the reader's `e.memTracker`, which
        // outlives the worker on the statement tracker.
        let tracker = tidb_memory::Tracker::new(label, -1);
        tracker.attach_to(&memory.persistent_operator_tracker(label));
        Self {
            tracker,
            memory: memory.clone(),
        }
    }

    fn consume(&self, bytes: i64) -> Result<(), ExecError> {
        self.tracker.consume(bytes)?;
        self.memory.check().map_err(ExecError::from)
    }
}

impl Drop for MergeProcessMemory {
    fn drop(&mut self) {
        self.tracker.detach();
    }
}

/// A partial worker's `w.memTracker`, which is the reader's own `e.memTracker`.
pub(crate) struct MergeReaderMemory {
    tracker: std::sync::Arc<tidb_memory::Tracker>,
    memory: crate::StatementMemory,
}

impl MergeReaderMemory {
    pub(crate) fn new(memory: &crate::StatementMemory, label: i64) -> Self {
        Self {
            tracker: memory.persistent_operator_tracker(label),
            memory: memory.clone(),
        }
    }

    pub(crate) fn tracker(&self) -> &std::sync::Arc<tidb_memory::Tracker> {
        &self.tracker
    }

    /// Go `extractTaskHandles`' `w.memTracker.Consume(memDelta)`. Its
    /// `defer w.memTracker.Consume(-memUsage)` evaluates `memUsage` when the
    /// defer is registered, still zero, so the charge is never released.
    pub(crate) fn consume_chunk(&self, bytes: i64) -> Result<(), ExecError> {
        self.tracker.consume(bytes)?;
        self.memory.check().map_err(ExecError::from)
    }
}

/// Go intersectionProcessWorker's batched map/counter accounting. Detach on
/// every exit, including quota errors, after the owned maps have been dropped.
struct IntersectionProcessMemory {
    tracker: MergeProcessMemory,
    rows: usize,
    delta: i64,
    batch_size: usize,
}

impl IntersectionProcessMemory {
    fn new(memory: &crate::StatementMemory, label: i64, batch_size: usize) -> Self {
        Self {
            tracker: MergeProcessMemory::new(memory, label),
            rows: 0,
            delta: 0,
            batch_size,
        }
    }

    fn insert(&mut self, map_delta: i64, extra: u64) {
        self.rows += 1;
        self.delta = self
            .delta
            .saturating_add(map_delta)
            .saturating_add(i64::try_from(extra).unwrap_or(i64::MAX));
    }

    fn finish_batch(&mut self) -> Result<(), ExecError> {
        if self.rows >= self.batch_size {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), ExecError> {
        let counters = i64::try_from(self.rows)
            .unwrap_or(i64::MAX)
            .saturating_mul(8);
        let bytes = self.delta.saturating_add(counters);
        self.rows = 0;
        self.delta = 0;
        self.tracker.consume(bytes)
    }
}

/// Persistent state of Go's union process worker between table tasks.
struct UnionProcess {
    partial: usize,
    seen: MergeHandleSet,
    pushed_limit: Option<PushedDownLimit>,
    initial_partial_budget: usize,
    remaining: usize,
    memory: MergeProcessMemory,
}

impl UnionProcess {
    fn new(limit: Option<PushedDownLimit>, memory: &crate::StatementMemory, label: i64) -> Self {
        let budget = limit.map_or(usize::MAX, |limit| {
            limit.offset.saturating_add(limit.count) as usize
        });
        Self {
            partial: 0,
            seen: MergeHandleSet::default(),
            pushed_limit: limit,
            initial_partial_budget: budget,
            remaining: budget,
            memory: MergeProcessMemory::new(memory, label),
        }
    }
}

/// Completed table-worker result. Stable row indices refer into owned chunks;
/// all backing storage and charges survive until replacement or reader Close.
struct MergeTableTask {
    handles: Vec<HandleRef>,
    chunks: Vec<Chunk>,
    rows: Vec<(usize, usize)>,
    cursor: usize,
    memory: MergeProcessMemory,
}

/// Go `IndexMergeReaderExecutor` (:89).
///
/// The partial paths are the union or intersection operands; the table is the
/// one every path indexes, and every surviving handle is read from it.
pub struct IndexMergeReaderExecutor {
    meta: ExecutorMeta,
    /// Go `table`.
    table: TableCommon,
    /// The statement's context, whose memory the merge charges.
    decode_context: RowDecodeContext,
    /// Go `partialPlans`, reduced to their handle output.
    partials: Vec<Box<dyn PartialHandleSource>>,
    /// Prefix whose Open was attempted and still needs teardown.
    opened_partials: usize,
    /// Partials already closed when their worker ran dry.
    closed_partials: Vec<bool>,
    /// Go `isIntersection`.
    is_intersection: bool,
    /// Go `byItems`. Empty selects `fetchLoopUnion`; non-empty selects
    /// `fetchLoopUnionWithOrderBy`.
    by_items: Vec<MergeByItem>,
    /// Go `pushedLimit`.
    ///
    /// This is the one place the sequential drain is observable: with a union
    /// and a pushed limit but no `byItems`, WHICH handles survive depends on
    /// the order batches reach the process worker, and Go's order is the
    /// goroutine schedule. Go does not promise a particular set here either --
    /// a `LIMIT` without `ORDER BY` has no promised membership in MySQL or in
    /// TiDB -- so draining path 0 first is a legal outcome, not a divergence.
    pushed_limit: Option<PushedDownLimit>,
    /// Go len(tblPlans) == 1: no table-side operator can remove rows.
    table_plan_is_scan: bool,
    /// Go `sessionVars.IndexLookupSize`: the handle count per table task.
    batch_size: usize,
    /// Go `workerStarted`.
    started: bool,
    /// Go `workCh`/`resultCh` contents, in creation order.
    tasks: VecDeque<Vec<HandleRef>>,
    /// Unordered union emits one task on demand instead of queuing its full input.
    union_process: Option<UnionProcess>,
    /// Go's `IndexLookupConcurrency()` table scan workers, which take tasks
    /// from `workCh` while the process worker runs ahead of them.
    table_workers: usize,
    /// Go resultCurr: completed rows retained until replacement or Close.
    current: Option<MergeTableTask>,
    /// Go `IndexMergeReaderExecutor.stats`, when collected.
    merge_stats: Option<crate::index_lookup_stats::IndexMergeStatsHandle>,
    /// Go `buildFinalTableReader`'s inputs.
    final_table_reader: Option<FinalTableReader>,
}

/// Go `buildFinalTableReader`'s inputs (`tableRequest`, `tblPlans`,
/// `columns`, `startTS`, `dataAvgRowSize`) and `executeTask`'s
/// `handleCols`: each task's rows are read by Go's `TableReaderExecutor`
/// over its handles.
pub(crate) struct FinalTableReader {
    /// Go `BuildNewBaseExecutorV2(..., e.Schema(), e.getTablePlanRootID())`.
    pub meta: ExecutorMeta,
    pub ctx: crate::StmtContext,
    pub client: std::sync::Arc<dyn tidb_kv::Client>,
    /// Go `tblPlans`, the table scan first.
    pub table_plans: Vec<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    pub columns: std::sync::Arc<[tidb_model::GoShared<tidb_model::ColumnInfo>]>,
    pub start_ts: u64,
    /// Go `dataAvgRowSize`.
    pub avg_row_size: f64,
    /// Go `getPhysicalTableID(e.table)`.
    pub physical_table_id: i64,
    pub is_common_handle: bool,
    /// The physical ID of each `HandleRef::partition_index`, when the table
    /// is partitioned (Go `task.partitionTable`).
    pub partition_ids: Option<Vec<i64>>,
    /// Go `keepOrder`'s `handleCols` over the reader's schema and its
    /// `_tidb_tid` column, which put each task's rows back in `indexOrder`.
    pub keep_order: Option<(tidb_planner_util::handle_cols::HandleCols, Option<usize>)>,
    /// Go `tableRequest`, built on `Open` and encoded once for every task.
    pub table_request: Option<crate::cop_reader::PreparedTableReadDag>,
}

/// The log of Go `handleWorkerPanic`: the recovered error alone.
fn log_recovered_worker(panic: &(dyn std::any::Any + Send)) {
    let [error, _stack] = tidb_driver_error::panic_recovery::panic_fields("error", panic);
    if let tidb_log::Value::Str(message) = error.value {
        tidb_logutil::bg_logger().warn(&message, &[]);
    }
}

/// The log of Go `syncErr`, through which a partial worker hands its failure
/// to the reader.
fn sync_err(error: &ExecError) {
    tidb_logutil::bg_logger()
        .error("IndexMergeReaderExecutor.syncErr", &[tidb_logutil::zap_error(error.error_string())]);
}

impl IndexMergeReaderExecutor {
    /// Builds the reader. `partials` are the access paths in plan order --
    /// intersection requires a handle to appear on ALL of them, so the count
    /// is load-bearing (Go: `*val == len(w.indexMerge.partialPlans)`, :1483).
    #[must_use]
    pub fn new(
        meta: ExecutorMeta,
        table: TableCommon,
        decode_context: RowDecodeContext,
        partials: Vec<Box<dyn PartialHandleSource>>,
        is_intersection: bool,
    ) -> Self {
        IndexMergeReaderExecutor {
            meta,
            table,
            decode_context,
            partials,
            opened_partials: 0,
            closed_partials: Vec::new(),
            is_intersection,
            by_items: Vec::new(),
            pushed_limit: None,
            table_plan_is_scan: true,
            merge_stats: None,
            batch_size: 20_000,
            started: false,
            tasks: VecDeque::new(),
            union_process: None,
            table_workers: 0,
            current: None,
            final_table_reader: None,
        }
    }

    /// Go's table side (`buildFinalTableReader`); `len(tblPlans) == 1`
    /// says no table-side operator can remove rows.
    #[must_use]
    pub(crate) fn with_final_table_reader(mut self, final_table_reader: FinalTableReader) -> Self {
        self.table_plan_is_scan = final_table_reader.table_plans.len() == 1;
        self.final_table_reader = Some(final_table_reader);
        self
    }

    /// Go `startIndexMergeTableScanWorker`'s worker count.
    #[must_use]
    pub(crate) fn with_table_workers(mut self, workers: usize) -> Self {
        self.table_workers = workers;
        self
    }

    /// Go `pushedLimit`.
    #[must_use]
    /// Go `e.RuntimeStats() != nil`: record the merge's runtime stats.
    
    pub(crate) fn with_runtime_stats(
        mut self,
        handle: Option<crate::index_lookup_stats::IndexMergeStatsHandle>,
    ) -> Self {
        self.merge_stats = handle;
        self
    }

    /// Go `IndexMergeReaderExecutor.pushedLimit`: the limit pushed into the merge.
    pub fn with_pushed_limit(mut self, limit: PushedDownLimit) -> Self {
        self.pushed_limit = Some(limit);
        self
    }

    /// Go `byItems`; only meaningful for a union, because Go's
    /// `fetchLoopIntersectionWithOrderBy` (:1569) is an unimplemented `todo`.
    #[must_use]
    pub fn with_by_items(mut self, by_items: Vec<MergeByItem>) -> Self {
        self.by_items = by_items;
        self
    }

    /// Go `sessionVars.IndexLookupSize`.
    #[must_use]
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Start partial sources. Unordered union streams tasks; ordered union
    /// and intersection finish their collection phase before probing rows.
    fn start_workers(&mut self) -> Result<(), ExecError> {
        self.started = true;
        let memory = self.decode_context.expression().statement_memory();
        let result = (|| {
            for partial in &mut self.partials {
                memory.check().map_err(ExecError::from)?;
                self.opened_partials += 1;
                partial.open().inspect_err(sync_err)?;
            }
            if self.is_intersection {
                if !self.by_items.is_empty() {
                    return Err(ExecError::unsupported(
                        "index merge intersection with an order-by is not implemented (Go: fetchLoopIntersectionWithOrderBy)",
                    ));
                }
                self.fetch_loop_intersection().map(Some)
            } else if self.by_items.is_empty() {
                // Go `indexMergeProcessWorker.fetchLoopUnion`.
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicProcessWorkerUnion");
                self.union_process = Some(UnionProcess::new(
                    self.pushed_limit,
                    &self.decode_context.expression().statement_memory(),
                    self.meta.id(),
                ));
                Ok(None)
            } else {
                self.fetch_loop_union_with_order_by().map(Some)
            }
        })();
        // Streaming union owns the open sources until exhaustion, error or
        // Close. Collection modes and failed startup release them here.
        if matches!(result, Ok(None)) {
            return Ok(());
        }
        let closed = self.close_partials();
        let handles = result?;
        closed?;
        self.tasks.extend(handles.into_iter().flatten());
        Ok(())
    }

    fn next_table_task(&mut self) -> Result<Option<Vec<HandleRef>>, ExecError> {
        // Go's process worker runs ahead of the table workers: each worker
        // holds a task it is executing and `workCh` buffers one more, so the
        // worker blocks only once those are all taken, and exits (detaching
        // its tracker) when the partials run dry.
        while self.union_process.is_some() && self.tasks.len() <= self.table_workers {
            let result = self.next_union_task();
            if let Ok(Some(task)) = result {
                self.tasks.push_back(task);
                continue;
            }
            self.union_process = None;
            let closed = self.close_partials();
            result?;
            closed?;
        }
        Ok(self.tasks.pop_front())
    }

    fn close_partials(&mut self) -> Result<(), ExecError> {
        let mut error = None;
        let opened = std::mem::take(&mut self.opened_partials);
        let closed = std::mem::take(&mut self.closed_partials);
        for (index, partial) in self.partials[..opened].iter_mut().enumerate() {
            if closed.get(index).copied().unwrap_or(false) {
                continue;
            }
            if let Err(err) = partial.close() {
                error.get_or_insert(err);
            }
        }
        error.map_or(Ok(()), Err)
    }

    /// Go `indexMergeProcessWorker.fetchLoopUnion` (:1245).
    ///
    /// First writer wins: a handle already in `hMap` is dropped, so a handle
    /// on several paths is read once. The pushed limit is applied to each
    /// batch AFTER dedup, which is why an entirely-duplicate batch does not
    /// consume any of the offset (Go `continue`s on `len(fhs) == 0` before
    /// touching `pushedLimit`).
    fn next_union_task(&mut self) -> Result<Option<Vec<HandleRef>>, ExecError> {
        let memory = self.decode_context.expression().statement_memory();
        let process = self.union_process.as_mut().expect("active union process");
        loop {
            memory.check().map_err(ExecError::from)?;
            if process.pushed_limit.is_some_and(|limit| limit.count == 0) {
                return Ok(None);
            }
            let Some(partial) = self.partials.get_mut(process.partial) else {
                return Ok(None);
            };
            let fetch_started = std::time::Instant::now();
            let batch = partial.next_batch_with_max_handles(process.remaining).inspect_err(sync_err)?;
            // Go partial workers' `FetchIdxTime` and their readers' basic
            // stats.
            if let Some(stats) = &self.merge_stats {
                let rows = batch.as_ref().map_or(0, |batch| batch.handles.len());
                stats.record_partial_batch(process.partial, fetch_started.elapsed(), rows);
                // Go's `extractTaskHandles` stops a short batch at the empty
                // chunk that ended the partial's stream.
                if rows > 0 && rows < process.remaining {
                    stats.record_partial_batch(process.partial, std::time::Duration::ZERO, 0);
                }
            }
            memory.check().map_err(ExecError::from)?;
            let Some(batch) = batch.filter(|batch| !batch.handles.is_empty()) else {
                process.partial += 1;
                process.remaining = process.initial_partial_budget;
                continue;
            };
            // Go charges raw task capacity before dedup or output LIMIT.
            // Keep the charge until the process exits, including skipped
            // duplicate-only batches and capacity beyond the populated rows.
            let bytes = i64::try_from(batch.handles.capacity())
                .unwrap_or(i64::MAX)
                .saturating_mul(8);
            process.memory.consume(bytes)?;
            process.remaining = process.remaining.saturating_sub(batch.handles.len());
            // Go `fetchLoopUnion`'s `IndexMergeProcess`: the dedup of a batch.
            let process_started = std::time::Instant::now();
            let mut fresh = Vec::with_capacity(batch.handles.len());
            for handle in batch.handles {
                if process.seen.insert(&handle)? {
                    fresh.push(handle);
                }
            }
            if let Some(stats) = &self.merge_stats {
                stats.stats.add_index_merge_process(process_started.elapsed());
            }
            if fresh.is_empty() {
                continue;
            }
            if let Some(limit) = process.pushed_limit.as_mut() {
                let (skip, kept) = pushed_limit_counting_down(limit, fresh);
                if skip {
                    continue;
                }
                fresh = kept;
            }
            return Ok(Some(fresh));
        }
    }

    /// Collect the same state transitions for dependency-closed algebra tests.
    #[cfg(test)]
    fn fetch_loop_union(&mut self) -> Result<Vec<Vec<HandleRef>>, ExecError> {
        self.union_process = Some(UnionProcess::new(
            self.pushed_limit,
            &self.decode_context.expression().statement_memory(),
            self.meta.id(),
        ));
        let mut tasks = Vec::new();
        while let Some(task) = self.next_union_task()? {
            tasks.push(task);
        }
        self.union_process = None;
        Ok(tasks)
    }

    /// Go `indexMergeProcessWorker.fetchLoopUnionWithOrderBy` (:1111).
    ///
    /// Every distinct handle across all paths enters the heap keyed by its
    /// by-item values; the heap keeps at most `requiredCnt` of them, and the
    /// survivors leave in by-item order, batched into `IndexLookupSize` tasks
    /// (Go additionally records `indexOrder` so the table worker can restore
    /// that order after the coprocessor reorders the batch -- see the module
    /// header for why this port needs no such restoration).
    fn fetch_loop_union_with_order_by(&mut self) -> Result<Vec<Vec<HandleRef>>, ExecError> {
        let memory = self.decode_context.expression().statement_memory();
        let mut heap = HandleHeap::new(self.by_items.clone(), self.pushed_limit)
            .with_memory(&memory, self.meta.id());
        let partition_handle_bytes = if self.table.partition().is_some() {
            24
        } else {
            0
        };
        let mut distinct = MergeHandleSet::default();
        self.closed_partials = vec![false; self.partials.len()];
        for (index, partial) in self.partials.iter_mut().enumerate() {
            let mut remaining = self.pushed_limit.map_or(usize::MAX, |limit| {
                limit.offset.saturating_add(limit.count) as usize
            });
            memory.check().map_err(ExecError::from)?;
            let mut next = partial.next_batch_with_max_handles(remaining).inspect_err(sync_err)?;
            'path: loop {
                memory.check().map_err(ExecError::from)?;
                let Some(batch) = next.take().filter(|batch| !batch.handles.is_empty()) else {
                    break;
                };
                remaining = remaining.saturating_sub(batch.handles.len());
                // Go's partial worker runs ahead of the process worker: it
                // fetches its next batch, and closes its results once it runs
                // dry, while the process worker handles this one.
                next = partial.next_batch_with_max_handles(remaining).inspect_err(sync_err)?;
                memory.check().map_err(ExecError::from)?;
                if next.as_ref().is_none_or(|batch| batch.handles.is_empty()) {
                    self.closed_partials[index] = true;
                    partial.close()?;
                }
                if batch.sort_keys.len() != batch.handles.len() {
                    return Err(ExecError::internal(
                        "index merge order-by needs one sort key per handle",
                    ));
                }
                let task = heap.retain_task(batch);
                let mut useless = false;
                for row in 0..heap.tasks[task].handles.len() {
                    let (inserted, usage) =
                        distinct.insert_with_usage(&heap.tasks[task].handles[row])?;
                    if inserted && heap.push(MergeRowIndex { task, row })? {
                        // Go breaks before charging the just-evicted handle,
                        // but still charges the whole retained chunk below.
                        useless = true;
                        break;
                    }
                    heap.consume(
                        i64::try_from(usage)
                            .unwrap_or(i64::MAX)
                            .saturating_add(partition_handle_bytes),
                    )?;
                }
                heap.charge_task(task)?;
                if useless {
                    break 'path;
                }
            }
        }
        let handles = heap.drain_sorted_handles(self.pushed_limit)?;
        Ok(handles
            .chunks(self.batch_size)
            .map(<[HandleRef]>::to_vec)
            .collect())
    }

    /// Go `indexMergeProcessWorker.fetchLoopIntersection` (:1577) together
    /// with `intersectionProcessWorker.doIntersectionPerPartition` (:1433) and
    /// `intersectionCollectWorker.doIntersectionLimitAndDispatch` (:1360).
    ///
    /// A handle survives when its occurrence count equals the number of
    /// partial paths. Note what this counts: `doIntersectionPerPartition`
    /// increments once per OCCURRENCE, not once per distinct path, so a path
    /// that yields the same handle twice contributes twice. That is Go's
    /// behavior and it is safe only because each path's handles are already
    /// distinct (an index scan visits each entry once); reproduced literally
    /// rather than de-duplicated per path.
    fn fetch_loop_intersection(&mut self) -> Result<Vec<Vec<HandleRef>>, ExecError> {
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicProcessWorkerIntersection");
        // Go `intersectionProcessWorker.doIntersectionPerPartition`, the one
        // worker here.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicPartitionTableIntersectionWorker");
        let memory = self.decode_context.expression().statement_memory();
        let path_count = self.partials.len();
        let mut accounting =
            IntersectionProcessMemory::new(&memory, self.meta.id(), self.batch_size);
        let mut counts: BTreeMap<
            usize,
            tidb_kv::MemAwareHandleMap<Box<std::cell::Cell<usize>>>,
        > = BTreeMap::new();
        for partial in &mut self.partials {
            loop {
                memory.check().map_err(ExecError::from)?;
                let batch = partial.next_batch().inspect_err(sync_err)?;
                memory.check().map_err(ExecError::from)?;
                let Some(batch) = batch else {
                    break;
                };
                if batch.handles.is_empty() {
                    break;
                }
                for handle in batch.handles {
                    // Physical partition identity is already resolved by the
                    // partial source, including global-index handles.
                    let map = counts.entry(handle.partition_index).or_default();
                    let key = merge_handle_key(handle.handle)?;
                    if let Some(count) = map.get(&key) {
                        count.set(count.get() + 1);
                    } else {
                        let extra = key.extra_mem_size();
                        let delta = map.set(key, Box::new(std::cell::Cell::new(1)));
                        accounting.insert(delta, extra);
                    }
                }
                accounting.finish_batch()?;
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergeIntersectionWorkerPanic");
            }
        }
        accounting.flush()?;
        // Like Go, do not charge the small intersection result separately.
        // Each partition owns an independent handle identity/count domain.
        let mut per_partition = Vec::with_capacity(counts.len());
        for (partition_index, map) in &counts {
            let mut survivors = Vec::new();
            map.range(|handle, count| {
                if count.get() == path_count {
                    let handle = match handle.int_value() {
                        Some(value) => TableHandle::Int(value),
                        None => TableHandle::Common(handle.encoded()),
                    };
                    survivors.push(HandleRef {
                        partition_index: *partition_index,
                        handle,
                    });
                }
                true
            });
            per_partition.push((*partition_index, survivors));
        }
        let mut pushed_limit = self.pushed_limit;
        let mut tasks = Vec::new();
        for (_, group) in per_partition {
            for chunk in group.chunks(self.batch_size) {
                memory.check().map_err(ExecError::from)?;
                let mut handles = chunk.to_vec();
                if let Some(limit) = pushed_limit.as_mut() {
                    if limit.count == 0 {
                        return Ok(tasks);
                    }
                    let (next, kept) = pushed_limit_counting_down(limit, handles);
                    if next {
                        continue;
                    }
                    handles = kept;
                }
                tasks.push(handles);
            }
        }
        Ok(tasks)
    }

    fn execute_table_task(&self, handles: Vec<HandleRef>) -> Result<MergeTableTask, ExecError> {
        // Go `indexMergeTableScanWorker.pickAndExecTask`: after the task is
        // fetched, before and after `executeTask`.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicTableScanWorker");
        let task = self.execute_task(handles)?;
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePickAndExecTaskPanic");
        Ok(task)
    }

    /// Go `indexMergeTableScanWorker.executeTask`.
    fn execute_task(&self, handles: Vec<HandleRef>) -> Result<MergeTableTask, ExecError> {
        let logger = self.final_table_reader.as_ref().map_or_else(tidb_logutil::bg_logger, |go| go.ctx.logger());
        let mut reader = self.build_final_table_reader(&handles).inspect_err(|error| {
            // Go logs it in `buildFinalTableReader` and again in `executeTask`.
            let error = tidb_logutil::zap_error(error.error_string());
            logger.error("build table reader from handles failed", std::slice::from_ref(&error));
            logger.error("build table reader failed", &[error]);
        })?;
        let memory = self.decode_context.expression().statement_memory();
        let mut task = MergeTableTask {
            rows: Vec::with_capacity(handles.len()),
            handles,
            chunks: Vec::new(),
            cursor: 0,
            memory: MergeProcessMemory::new(&memory, self.meta.id()),
        };
        let result: Result<(), ExecError> = (|| {
            task.memory.consume(
                i64::try_from(task.handles.capacity())
                    .unwrap_or(i64::MAX)
                    .saturating_mul(8),
            )?;
            loop {
                memory.check().map_err(ExecError::from)?;
                let mut chunk = reader.new_chunk();
                reader.next(&mut chunk).inspect_err(|error| {
                    logger.warn(
                        "table reader fetch next chunk failed",
                        &[tidb_logutil::zap_error(error.error_string())],
                    );
                })?;
                memory.check().map_err(ExecError::from)?;
                if chunk.num_rows() == 0 {
                    break;
                }
                task.memory.consume(chunk.memory_usage())?;
                let index = task.chunks.len();
                task.rows
                    .extend((0..chunk.num_rows()).map(|row| (index, row)));
                task.chunks.push(chunk);
            }
            // Go `executeTask`'s `keepOrder`: the rows put back in the
            // task's handle order (`indexOrder`).
            if let Some(go) = &self.final_table_reader {
                go.restore_index_order(&task.handles, &task.chunks, &mut task.rows)?;
            }
            // Go chunk.Row is a chunk pointer and row index on this target.
            task.memory.consume(
                i64::try_from(task.rows.capacity())
                    .unwrap_or(i64::MAX)
                    .saturating_mul(16),
            )?;
            if self.table_plan_is_scan && task.handles.len() != task.rows.len() {
                return Err(ExecError::internal(format!(
                    "handle count {} isn't equal to value count {}",
                    task.handles.len(), task.rows.len(),
                )));
            }
            Ok(())
        })();
        // Go defers Close and logs its error; a cleanup error must not replace
        // the task's execution error or turn its successful rows into failure.
        if let Err(error) = reader.close() {
            tidb_logutil::terror_log(error.error_string());
        }
        result?;
        Ok(task)
    }

    /// Go `buildFinalTableReader` (:854) + `executeTask` (:1988): the reader
    /// over one task's handles, ready to read (Go's is built with its
    /// request sent, never opened).
    fn build_final_table_reader(
        &self,
        handles: &[HandleRef],
    ) -> Result<Box<dyn Executor>, ExecError> {
        let go = self
            .final_table_reader
            .as_ref()
            .ok_or_else(|| ExecError::internal("an index merge has no final table reader"))?;
        go.build(handles).map(|reader| Box::new(reader) as Box<dyn Executor>)
    }
}

impl Executor for IndexMergeReaderExecutor {
    /// Go `Open` (:174). The process worker is not started here: Go starts its
    /// goroutines lazily on the first `Next` (`if !e.workerStarted`), and so
    /// does this port.
    fn open(&mut self) -> Result<(), ExecError> {
        self.started = false;
        self.tasks.clear();
        self.union_process = None;
        self.current = None;
        if let Some(go) = &mut self.final_table_reader {
            go.build_table_request(self.meta.schema().columns.len())?;
        }
        Ok(())
    }

    /// Go `Next` (:880) + `getResultTask` (:907).
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let result = (|| {
            let memory = self.decode_context.expression().statement_memory();
            if !self.started {
                tidb_driver_error::panic_recovery::recover_and_log(log_recovered_worker, || self.start_workers())?;
            }
            req.reset();
            loop {
                // Go `getResultTask`.
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergeMainReturnEarly").is_some() {
                    return Err(ExecError::internal("failpoint testIndexMergeMainReturnEarly"));
                }
                // Go's table tasks charge memory in `Consume`, which panics
                // on a kill; the task just executed here was charged.
                memory.check().map_err(ExecError::from)?;
                if let Some(task) = self.current.as_mut() {
                    let count = (task.rows.len() - task.cursor)
                        .min(self.meta.max_chunk_size() - req.num_rows());
                    for &(chunk, row) in &task.rows[task.cursor..task.cursor + count] {
                        req.append_row(task.chunks[chunk].get_row(row));
                    }
                    task.cursor += count;
                    if req.num_rows() >= self.meta.max_chunk_size() {
                        return Ok(());
                    }
                }
                let wait_started = std::time::Instant::now();
                let Some(handles) = tidb_driver_error::panic_recovery::recover_and_log(log_recovered_worker, || self.next_table_task())? else {
                    return Ok(());
                };
                let wait = wait_started.elapsed();
                let task_started = std::time::Instant::now();
                // Keep the exhausted previous task until the replacement is
                // complete, as Go getResultTask does while waiting on doneCh.
                let task = tidb_driver_error::panic_recovery::recover_and_log(log_recovered_worker, || self.execute_table_task(handles))?;
                if let Some(stats) = &self.merge_stats {
                    stats.record_table_task(wait, task_started, task.rows.len());
                }
                self.current = Some(task);
            }
        })();
        if result.is_err() {
            // A table-task failure must stop the still-live union sources.
            // Preserve the execution error if teardown also fails.
            let _ = self.close();
        }
        result
    }

    fn close(&mut self) -> Result<(), ExecError> {
        if self.started {
            if let Some(stats) = self.merge_stats.as_mut() {
                stats.register_and_reset();
            }
        }
        self.current = None;
        self.tasks.clear();
        self.union_process = None;
        self.close_partials()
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

/// Go `startPartialIndexWorker`'s worker over `partial`, whose index scan
/// is `scan`: `buildIndexReq`, `buildPartialWorkerKVRanges` and
/// `getRetTpsForIndexScan`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_partial_index_worker(
    plan: &PhysicalPlan,
    partial: &PhysicalPlan,
    scan: &tidb_planner_core_operator_physicalop::PhysicalIndexScan,
    table: &tidb_table::tables::TableCommon,
    table_info: &tidb_model::TableInfo,
    selected: &[usize],
    physical_ids: &[i64],
    handle_cols: tidb_planner_util::handle_cols::HandleCols,
    client: Arc<dyn tidb_kv::Client>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::index_merge_reader::PartialIndexWorker, DriverError> {
    let index = table_info
        .indices
        .iter_deref()
        .find(|index| index.read().id == scan.index_id)
        .map(|index| index.read().clone())
        .ok_or_else(|| DriverError::unsupported("an index-merge partial's index is absent from its table"))?;
    let partitioned = table_info.get_partition_info().is_some();
    // Go `e.partitionTableMode`: a dynamically pruned partitioned table.
    let partition_table_mode = partitioned && !ctx.static_partition_prune() && scan.physical_table_id == table_info.id;
    // Go `PhysicalIndexScan.NeedExtraOutputCol` and `needPartitionHandle`.
    let need_extra_output_col = partitioned && (index.global || (!scan.by_items.is_empty() && !ctx.static_partition_prune()));
    let need_partition_handle = (partition_table_mode && !scan.by_items.is_empty()) || index.global;
    let index_schema = scan.base.base.schema().ok_or_else(|| DriverError::unsupported("the index scan has no schema"))?;
    // Go `buildIndexScanOutputOffsets`.
    let mut output_offsets = Vec::new();
    let mut ret_types: Vec<FieldType> = Vec::new();
    let mut by_items = Vec::new();
    for item in &scan.by_items {
        let Expression::Column(column) = &item.expr else {
            return Err(DriverError::unsupported("Not support non-column in orderBy pushed down"));
        };
        let position = index_schema
            .columns
            .iter()
            .position(|candidate| candidate.id == column.id)
            .ok_or_else(|| DriverError::unsupported("Not found order by related columns in indexScan.schema"))?;
        output_offsets.push(position as u32);
        let field_type = column.ret_type.clone().unwrap_or_else(|| tidb_datatype::SharedFieldType::new(FieldType::new(tidb_datatype::FieldTypeCode::Null)));
        let mut key = column.clone();
        key.index = by_items.len() as i64;
        ret_types.push(FieldType::clone(&field_type));
        key.ret_type = Some(field_type);
        by_items.push(ByItems { expr: Expression::Column(key), desc: item.desc, nulls_high: item.nulls_high });
    }
    let index_columns = index.columns.len();
    let handle_len = handle_cols.num_cols();
    output_offsets.extend((0..handle_len).map(|i| (index_columns + i) as u32));
    if need_extra_output_col {
        output_offsets.push((index_columns + handle_len) as u32);
    }
    // Go `getRetTpsForIndexScan`.
    ret_types.extend(handle_cols.get_fields_types());
    if need_partition_handle {
        ret_types.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
    }
    // Go `buildPartialWorkerKVRanges`: each range group over each table.
    let grouped_ranges = if scan.grouped_ranges.is_empty() {
        vec![scan.ranges.to_vec()]
    } else {
        scan.grouped_ranges.clone()
    };
    let tables: Vec<i64> = if partition_table_mode && !index.global {
        selected.iter().map(|index| physical_ids[*index]).collect()
    } else if partition_table_mode {
        vec![table_info.id]
    } else {
        vec![scan.physical_table_id]
    };
    let zone = tidb_exprctx::Columns::time_zone(ctx);
    let mut kv_ranges = Vec::with_capacity(grouped_ranges.len() * tables.len());
    for ranges in &grouped_ranges {
        for &pid in &tables {
            let ranges = tidb_distsql::index_ranges_to_kv_ranges(Some(&zone), &[pid], scan.index_id, ranges)
                .map_err(|error| DriverError::unsupported(format!("{error:?}")))?;
            kv_ranges.push((pid, ranges.into_iter().flatten().collect()));
        }
    }
    let max_chunk_size = ctx.executor_chunk_sizes().1;
    Ok(crate::index_merge_reader::PartialIndexWorker {
        ctx: ctx.clone(),
        client,
        plans: tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(partial).into_iter().cloned().collect(),
        output_offsets,
        ret_types,
        by_items,
        kv_ranges,
        handle_cols,
        need_partition_handle,
        physical_ids: if partitioned { physical_ids.to_vec() } else { Vec::new() },
        desc: scan.desc,
        keep_order: scan.keep_order,
        start_ts: crate::statement_store_ref(ctx).start_ts(),
        net_data_size: partial.cop_net_data_size(true, crate::builder_utils::enable_chunk_rpc(ctx)),
        plan_id: i64::from(partial.id()),
        initial_batch_size: crate::access_path::calculate_lookup_batch_size_with_cap(
            scan.base.base.stats_info().map(|stats| stats.row_count()),
            max_chunk_size,
            false,
            ctx.index_lookup_size(),
        ),
        max_batch_size: ctx.index_lookup_size(),
        max_chunk_size,
        memory_label: i64::from(plan.id()),
        table: table.clone(),
        stats: crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
        index_id: scan.index_id,
        batch_size: 0,
        memory: None,
        results: Vec::new(),
        cur: 0,
        chunk: None,
        reported: false,
    })
}

/// Go `startPartialTableWorker`'s worker over `partial`, whose table scan
/// is `scan`: a `TableReaderExecutor` over the partial plan and the tables
/// it reads one after another (`tbls`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_partial_table_worker(
    plan: &PhysicalPlan,
    partial: &PhysicalPlan,
    scan: &PhysicalTableScan,
    reader: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    table: &tidb_table::tables::TableCommon,
    table_info: &tidb_model::TableInfo,
    selected: &[usize],
    physical_ids: &[i64],
    handle_cols: tidb_planner_util::handle_cols::HandleCols,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::index_merge_reader::PartialTableWorker, DriverError> {
    let partial_schema = plan_schema(partial)?;
    let partial_reader = crate::table_reader::TableReaderExecutor::over_plan(
        meta(ctx, partial, partial_schema),
        ctx,
        catalog,
        partial,
        tidb_kv::store_type::StoreType::TiKv,
        false,
    )
    .map_err(DriverError::from)?
    .with_scan_grouped_ranges();
    let partitioned = table_info.get_partition_info().is_some();
    // Go `e.partitionTableMode`.
    let partition_table_mode = partitioned && !ctx.static_partition_prune() && scan.physical_table_id == table_info.id;
    let pruned: Vec<i64> = selected.iter().map(|index| physical_ids[*index]).collect();
    // Go `tbls`: each pruned partition of an unordered merge, else the table
    // (its pruned partitions, sorted, merged by `byItems`).
    let tables = if partition_table_mode && reader.by_items.is_empty() {
        pruned.into_iter().map(|pid| (pid, None)).collect()
    } else if partition_table_mode {
        let mut pruned = pruned;
        pruned.sort_unstable();
        vec![(scan.physical_table_id, Some(pruned))]
    } else {
        vec![(scan.physical_table_id, None)]
    };
    let ret_types = partial_reader.ret_field_types().to_vec();
    // Go `pruneTableWorkerTaskIdxRows`: each by-item column's index in the
    // partial scan's schema.
    let schema = plan_schema(partial)?;
    let sort_key_columns = scan
        .by_items
        .iter()
        .map(|item| {
            let Expression::Column(column) = &item.expr else {
                return Err(DriverError::unsupported("Not support non-column in orderBy pushed down"));
            };
            usize::try_from(schema.column_index(column))
                .map_err(|_| DriverError::unsupported("an index-merge table partial's order column is absent from its scan"))
        })
        .collect_results()?;
    Ok(crate::index_merge_reader::PartialTableWorker {
        reader: partial_reader,
        tables,
        ret_types,
        handle_cols,
        need_partition_handle: partition_table_mode && !scan.by_items.is_empty(),
        sort_key_columns,
        physical_ids: if partitioned { physical_ids.to_vec() } else { Vec::new() },
        max_batch_size: ctx.index_lookup_size(),
        max_chunk_size: ctx.executor_chunk_sizes().1,
        ctx: ctx.clone(),
        memory_label: i64::from(plan.id()),
        memory: None,
        batch_size: 0,
        cur: 0,
        opened: false,
        chunk: None,
        table: table.clone(),
        stats: crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
        reported: false,
    })
}

pub(crate) fn index_merge_partition_indexes(
    plan: &PhysicalPlan,
    table: &crate::TableCommon,
) -> Result<Vec<usize>, DriverError> {
    let access = match plan {
        PhysicalPlan::TableScan(scan) => scan.dynamic_partition_access.as_ref(),
        PhysicalPlan::IndexScan(scan) => scan.dynamic_partition_access.as_ref(),
        _ => {
            return plan
                .children()
                .first()
                .ok_or_else(|| DriverError::unsupported("index-merge partial has no scan"))
                .and_then(|child| index_merge_partition_indexes(child, table));
        }
    };
    Ok(table
        .record_physical_ids()
        .iter()
        .enumerate()
        .filter_map(|(index, id)| {
            let selected = access.is_none_or(|access| {
                access.all_partitions
                    || table.read_meta().get_partition_info().is_some_and(|pi| {
                        pi.read().definitions.snapshot().iter().any(|definition| {
                            definition.id == *id
                                && access
                                    .partitions
                                    .iter()
                                    .any(|name| name.go_lower_eq(definition.name.original()))
                        })
                    })
            });
            selected.then_some(index)
        })
        .collect())
}

/// Go `IndexMergeReaderExecutor.buildPartialWorkerKVRanges` over the
/// reader's plan: each partial's range groups over the tables it reads --
/// a global index its table, a dynamically pruned partitioned table its
/// pruned partitions (`prunedPartitions`), else the scan's table.
pub(crate) fn build_partial_worker_kv_ranges(
    merge: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    table_info: &tidb_model::TableInfo,
    pruned_partitions: Option<&[i64]>,
    ctx: &crate::StmtContext,
) -> Result<Vec<Vec<(i64, Vec<tidb_kv::KeyRange>)>>, DriverError> {
    let zone = ctx.session_zone();
    let encoding = |error: tidb_distsql::KvRequestBuildError| DriverError::unsupported(format!("{error:?}"));
    merge
        .partial_plans_raw
        .iter()
        .map(|partial| {
            let mut partial_ranges = Vec::new();
            if let Some(scan) = embedded_index_scan(partial) {
                let grouped_ranges =
                    if scan.grouped_ranges.is_empty() { vec![scan.ranges.to_vec()] } else { scan.grouped_ranges.clone() };
                let global = table_info
                    .indices
                    .iter_deref()
                    .any(|index| index.read().id == scan.index_id && index.read().global);
                let tables = match pruned_partitions {
                    Some(_) if global => vec![table_info.id],
                    Some(partitions) => partitions.to_vec(),
                    None => vec![scan.physical_table_id],
                };
                for ranges in &grouped_ranges {
                    for &pid in &tables {
                        let kv_ranges = tidb_distsql::index_ranges_to_kv_ranges(Some(&zone), &[pid], scan.index_id, ranges)
                            .map_err(encoding)?;
                        partial_ranges.push((pid, kv_ranges.into_iter().flatten().collect()));
                    }
                }
            } else {
                let scan = embedded_table_scan(partial)
                    .ok_or_else(|| DriverError::unsupported("an index-merge partial has no scan"))?;
                let grouped_ranges =
                    if scan.grouped_ranges.is_empty() { vec![scan.ranges.to_vec()] } else { scan.grouped_ranges.clone() };
                let tables = pruned_partitions.map_or_else(|| vec![scan.physical_table_id], <[i64]>::to_vec);
                for ranges in &grouped_ranges {
                    for &pid in &tables {
                        let (first, second) = tidb_distsql::split_ranges_across_int64_boundary(
                            ranges.as_slice(),
                            false,
                            scan.desc,
                            table_info.is_common_handle,
                        );
                        // Go `TableHandleRangesToKVRanges` of each part.
                        let to_kv = |ranges: &[tidb_ranger::types::Range]| {
                            tidb_distsql::table_handle_ranges_to_kv_ranges(Some(&zone), pid, table_info.is_common_handle, ranges)
                        };
                        let mut combined = to_kv(&first).map_err(encoding)?;
                        combined.extend(to_kv(&second).map_err(encoding)?);
                        partial_ranges.push((pid, combined));
                    }
                }
            }
            Ok(partial_ranges)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A partial path whose handles are already materialized, which feeds the
    /// merge algebra batches directly.
    struct MaterializedHandleSource {
        batches: VecDeque<PartialHandleBatch>,
    }

    impl MaterializedHandleSource {
        /// A path that emits `batches` in order.
        fn new(batches: Vec<PartialHandleBatch>) -> Self {
            MaterializedHandleSource {
                batches: batches.into(),
            }
        }

        /// A path that emits one batch of int handles with no sort keys.
        fn from_int_handles(handles: &[i64]) -> Self {
            Self::new(vec![PartialHandleBatch {
                handles: handles
                    .iter()
                    .map(|h| HandleRef::new(TableHandle::Int(*h)))
                    .collect(),
                sort_keys: MergeSortKeys::default(),
            }])
        }
    }

    impl PartialHandleSource for MaterializedHandleSource {
        fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError> {
            Ok(self.batches.pop_front())
        }
    }

    /// WRITTEN test (Go's own coverage of index merge runs through
    /// `testkit`/`tests/integrationtest`, which is not dependency-closed
    /// here): the handle algebra of the process worker, driven directly.
    fn int_handles(values: &[i64]) -> Vec<HandleRef> {
        values
            .iter()
            .map(|v| HandleRef::new(TableHandle::Int(*v)))
            .collect()
    }

    fn source(values: &[i64]) -> Box<dyn PartialHandleSource> {
        Box::new(MaterializedHandleSource::from_int_handles(values))
    }

    fn batched_source(batches: &[&[i64]]) -> Box<dyn PartialHandleSource> {
        Box::new(MaterializedHandleSource::new(
            batches
                .iter()
                .map(|b| PartialHandleBatch {
                    handles: int_handles(b),
                    sort_keys: MergeSortKeys::default(),
                })
                .collect(),
        ))
    }

    fn ordered_source(rows: &[(i64, i64)]) -> Box<dyn PartialHandleSource> {
        Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
            handles: rows
                .iter()
                .map(|(h, _)| HandleRef::new(TableHandle::Int(*h)))
                .collect(),
            sort_keys: rows.iter().map(|(_, k)| vec![Datum::Int(*k)]).collect::<Vec<_>>().into(),
        }]))
    }

    /// A reader with no table behind it; only the process-worker stage runs.
    fn merge(
        partials: Vec<Box<dyn PartialHandleSource>>,
        intersection: bool,
    ) -> IndexMergeReaderExecutor {
        IndexMergeReaderExecutor::new(
            ExecutorMeta::new(Schema::new(Vec::new()), 1, 32, 1024),
            TableCommon::new(1, Vec::new()),
            RowDecodeContext::for_query(&crate::StmtContext::for_query()),
            partials,
            intersection,
        )
    }

    fn flatten(tasks: Vec<Vec<HandleRef>>) -> Vec<i64> {
        tasks
            .into_iter()
            .flatten()
            .map(|h| h.handle.int_value().expect("int handle"))
            .collect()
    }

    #[test]
    fn union_emits_every_handle_once_across_paths() {
        let mut exec = merge(vec![source(&[1, 3, 5]), source(&[3, 4, 5, 6])], false);
        let tasks = exec.fetch_loop_union().expect("union");
        // Path 0 first, then path 1's handles that path 0 did not already
        // claim: 3 and 5 are dropped as duplicates.
        assert_eq!(flatten(tasks), vec![1, 3, 5, 4, 6]);
    }

    #[test]
    fn union_drops_a_batch_that_is_entirely_duplicate() {
        let mut exec = merge(
            vec![source(&[1, 2]), batched_source(&[&[1, 2], &[7]])],
            false,
        );
        let tasks = exec.fetch_loop_union().expect("union");
        // The all-duplicate batch produces no task at all (Go `continue`s on
        // `len(fhs) == 0`), so the emitted tasks are [1,2] and [7].
        assert_eq!(tasks.len(), 2);
        assert_eq!(flatten(tasks), vec![1, 2, 7]);
    }

    #[test]
    fn ordered_merge_tracks_retained_chunks_handles_and_heap_until_exit() {
        for quota in [1, 40, 100, -1] {
            let memory = crate::StatementMemory::new(quota, crate::OomAction::Cancel, 7);
            let context = crate::StmtContext::for_query_with_memory(memory.clone());
            let fields = vec![FieldType::new(tidb_datatype::FieldTypeCode::LongLong)];
            let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
            chunk.append_datum(0, &Datum::Int(1));
            chunk.append_datum(0, &Datum::Int(2));
            let chunk_bytes = chunk.memory_usage();
            let partial = || -> Box<dyn PartialHandleSource> {
                // Build producer chunks at their declared capacity. Chunk's
                // deep Clone may compact backing vectors to populated length.
                let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
                chunk.append_datum(0, &Datum::Int(1));
                chunk.append_datum(0, &Datum::Int(2));
                Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
                    handles: int_handles(&[1, 2]),
                    sort_keys: MergeSortKeys::Typed {
                        chunk,
                        fields: fields.clone(),
                    },
                }]))
            };
            let mut exec = merge(vec![partial(), partial()], false);
            exec.decode_context = RowDecodeContext::for_query(&context);
            exec.by_items = vec![MergeByItem {
                collation: Collation::Binary,
                desc: false,
            }];
            let result = exec.start_workers();
            if quota > 0 {
                assert!(
                    matches!(result, Err(ExecError::MemoryExceedForQuery { conn_id: 7 })),
                    "{result:?}"
                );
                assert_eq!(
                    memory.stmt_tracker().max_consumed(),
                    match quota { 1 => 24, 40 => 56, _ => 64 + chunk_bytes }
                );
            } else {
                result.unwrap();
                assert_eq!(flatten(exec.tasks.drain(..).collect()), vec![1, 2]);
                // Two unique heap entries, four incoming integer handles
                // (including duplicates), and both retained key chunks.
                assert_eq!(
                    memory.stmt_tracker().max_consumed(),
                    2 * 24 + 4 * 8 + 2 * chunk_bytes
                );
            }
            assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
            exec.close().unwrap();
        }
    }

    #[test]
    fn ordered_merge_eviction_still_charges_retained_chunk() {
        let memory = crate::StatementMemory::default();
        let context = crate::StmtContext::for_query_with_memory(memory.clone());
        let fields = vec![FieldType::new(tidb_datatype::FieldTypeCode::LongLong)];
        let bytes = Chunk::new_chunk_with_capacity(&fields, 8).memory_usage();
        let partial = |id: i64| -> Box<dyn PartialHandleSource> {
            let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
            chunk.append_datum(0, &Datum::Int(id));
            Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
                handles: int_handles(&[id]),
                sort_keys: MergeSortKeys::Typed {
                    chunk,
                    fields: fields.clone(),
                },
            }]))
        };
        let mut exec =
            merge(vec![partial(1), partial(3)], false).with_pushed_limit(PushedDownLimit {
                offset: 0,
                count: 1,
            });
        exec.decode_context = RowDecodeContext::for_query(&context);
        exec.by_items = vec![MergeByItem {
            collation: Collation::Binary,
            desc: false,
        }];
        exec.start_workers().unwrap();
        assert_eq!(flatten(exec.tasks.drain(..).collect()), vec![1]);
        // The second handle was pushed and popped before its own charge.
        // Its chunk remains retained, despite the sorted-path early exit.
        assert_eq!(memory.stmt_tracker().max_consumed(), 24 + 8 + 2 * bytes);
        assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
        exec.close().unwrap();
    }

    #[test]
    fn typed_merge_comparison_preserves_null_collation_and_direction() {
        let fields = vec![FieldType::new(tidb_datatype::FieldTypeCode::VarString)];
        let values = vec![
            Datum::Null,
            Datum::new_string_datum("A"),
            Datum::new_string_datum("a"),
            Datum::new_string_datum("a "),
            Datum::new_string_datum("é"),
            Datum::new_string_datum("z".repeat(512)),
        ];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, values.len());
        for value in &values {
            chunk.append_datum(0, value);
        }
        let keys = MergeSortKeys::Typed { chunk, fields };
        for collation in [Collation::Binary, Collation::Utf8Mb4GeneralCi] {
            for desc in [false, true] {
                let compiled = MergeKeyComparators::default();
                let items = vec![MergeByItem { collation, desc }];
                for left in 0..values.len() {
                    for right in 0..values.len() {
                        let mut expected = tidb_expr::compare_datums_with_collation(
                            &values[left],
                            &values[right],
                            collation,
                        )
                        .unwrap();
                        if desc {
                            expected = expected.reverse();
                        }
                        assert_eq!(
                            compare_merge_keys(&compiled, &items, (&keys, left), (&keys, right))
                                .unwrap(),
                            expected
                        );
                    }
                }
                assert!(compiled.compiled.get().unwrap().functions[0].is_some());
            }
        }
    }


    #[test]
    fn union_handle_identity_is_shared_across_modes_and_partitions() {
        let common = tidb_codec::encode_key(&[Datum::Int(7)]).unwrap();
        let handles = [0, 1]
            .into_iter()
            .flat_map(|partition_index| {
                [TableHandle::Int(7), TableHandle::Common(common.clone())]
                    .into_iter()
                    .map(move |handle| HandleRef {
                        partition_index,
                        handle,
                    })
            })
            .collect::<Vec<_>>();
        for ordered in [false, true] {
            let partial = || -> Box<dyn PartialHandleSource> {
                Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
                    handles: handles.clone(),
                    sort_keys: (0..handles.len())
                        .map(|index| vec![Datum::Int(index as i64)])
                        .collect::<Vec<_>>().into(),
                }]))
            };
            let mut exec = merge(vec![partial(), partial()], false);
            let tasks = if ordered {
                exec.by_items = vec![MergeByItem {
                    desc: false,
                    collation: Collation::Binary,
                }];
                exec.fetch_loop_union_with_order_by().unwrap()
            } else {
                exec.fetch_loop_union().unwrap()
            };
            assert_eq!(tasks.into_iter().flatten().collect::<Vec<_>>(), handles);
        }
    }

    #[test]
    fn union_process_memory_lives_until_eof_error_or_close() {
        for quota in [20, -1] {
            let memory = crate::StatementMemory::new(quota, crate::OomAction::Cancel, 7);
            let context = crate::StmtContext::for_query_with_memory(memory.clone());
            let mut exec = merge(vec![batched_source(&[&[1, 2], &[1, 2], &[3]])], false);
            exec.decode_context = RowDecodeContext::for_query(&context);
            exec.start_workers().unwrap();
            assert_eq!(
                flatten(vec![exec.next_table_task().unwrap().unwrap()]),
                vec![1, 2]
            );
            assert_eq!(memory.stmt_tracker().bytes_consumed(), 16);
            let next = exec.next_table_task();
            if quota == 20 {
                assert!(
                    matches!(next, Err(ExecError::MemoryExceedForQuery { conn_id: 7 })),
                    "{next:?}"
                );
                assert_eq!(memory.stmt_tracker().max_consumed(), 32);
            } else {
                assert_eq!(flatten(vec![next.unwrap().unwrap()]), vec![3]);
                assert_eq!(memory.stmt_tracker().bytes_consumed(), 40);
                assert!(exec.next_table_task().unwrap().is_none());
            }
            assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
            exec.close().unwrap();
        }
        for finish in ["close", "drop", "cancel"] {
            let memory = crate::StatementMemory::default();
            let context = crate::StmtContext::for_query_with_memory(memory.clone());
            let mut handles = Vec::with_capacity(4);
            handles.push(HandleRef::new(TableHandle::Int(1)));
            let mut exec = merge(
                vec![Box::new(MaterializedHandleSource::new(vec![
                    PartialHandleBatch {
                        handles,
                        sort_keys: MergeSortKeys::default(),
                    },
                ]))],
                false,
            );
            exec.decode_context = RowDecodeContext::for_query(&context);
            exec.start_workers().unwrap();
            exec.next_table_task().unwrap().unwrap();
            // Go accounts input capacity, including duplicate batches and slack.
            assert_eq!(memory.stmt_tracker().bytes_consumed(), 32);
            match finish {
                "close" => exec.close().unwrap(),
                "drop" => drop(exec),
                _ => {
                    memory
                        .sql_killer()
                        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                    assert!(matches!(exec.next_table_task(), Err(ExecError::Killed(_))));
                    exec.close().unwrap();
                }
            }
            assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
        }
    }

    #[test]
    fn intersection_handle_memory_obeys_quota_and_releases_on_exit() {
        for batch_size in [1, 20_000] {
            for quota in [1, -1] {
                let memory = crate::StatementMemory::new(quota, crate::OomAction::Cancel, 7);
                let context = crate::StmtContext::for_query_with_memory(memory.clone());
                let handles = (0..32).collect::<Vec<_>>();
                let mut exec = merge(vec![source(&handles), source(&handles)], true)
                    .with_batch_size(batch_size);
                exec.decode_context = RowDecodeContext::for_query(&context);
                let result = exec.start_workers();
                if quota == 1 {
                    assert!(
                        matches!(result, Err(ExecError::MemoryExceedForQuery { conn_id: 7 })),
                        "{result:?}"
                    );
                    assert!(exec.tasks.is_empty());
                } else {
                    result.unwrap();
                    assert_eq!(exec.tasks.iter().map(Vec::len).sum::<usize>(), 32);
                }
                // Go charges 703 bytes for the two map checkpoints and 32
                // pointed-to int counters, then detaches the process tracker.
                assert_eq!(memory.stmt_tracker().max_consumed(), 703 + 32 * 8);
                assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
                exec.close().unwrap();
                assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
            }
        }
    }

    #[test]
    fn intersection_accounts_common_payloads_in_separate_partition_maps() {
        let memory = crate::StatementMemory::new(-1, crate::OomAction::Cancel, 7);
        let context = crate::StmtContext::for_query_with_memory(memory.clone());
        let mut expected = 2 * (694 + 1071) + 64 * 8;
        let mut handles = Vec::new();
        for partition_index in 0..2 {
            for index in 0..32 {
                let encoded = tidb_codec::encode_key(&[
                    Datum::Int(index),
                    Datum::new_string_datum("x".repeat(100)),
                ])
                .unwrap();
                let common = tidb_kv::CommonHandle::new(encoded.clone()).unwrap();
                expected += common.extra_mem_size() as i64;
                handles.push(HandleRef {
                    partition_index,
                    handle: TableHandle::Common(encoded),
                });
            }
        }
        let partial = || {
            Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
                handles: handles.clone(),
                sort_keys: MergeSortKeys::default(),
            }])) as Box<dyn PartialHandleSource>
        };
        let mut exec = merge(vec![partial(), partial()], true);
        exec.decode_context = RowDecodeContext::for_query(&context);
        exec.start_workers().unwrap();
        let actual = exec
            .tasks
            .iter()
            .flatten()
            .cloned()
            .collect::<BTreeSet<_>>();
        assert_eq!(actual, handles.into_iter().collect());
        assert_eq!(memory.stmt_tracker().max_consumed(), expected);
        assert_eq!(memory.stmt_tracker().bytes_consumed(), 0);
        exec.close().unwrap();
    }

    #[test]
    fn intersection_keeps_only_handles_on_every_path() {
        let mut exec = merge(
            vec![
                source(&[1, 2, 3, 4]),
                source(&[2, 3, 5]),
                source(&[3, 2, 9]),
            ],
            true,
        );
        let tasks = exec.fetch_loop_intersection().expect("intersection");
        // Go's handle map does not promise an order within the intersection.
        let mut handles = flatten(tasks);
        handles.sort_unstable();
        assert_eq!(handles, vec![2, 3]);
    }

    #[test]
    fn intersection_of_one_path_is_that_path() {
        let mut exec = merge(vec![source(&[4, 1, 4])], true);
        let tasks = exec.fetch_loop_intersection().expect("intersection");
        // The repeated 4 counts twice, so it does NOT equal `path_count == 1`
        // and is dropped -- Go's occurrence counting, reproduced.
        assert_eq!(flatten(tasks), vec![1]);
    }

    #[test]
    fn intersection_separates_partitions() {
        let partition = |values: &[(usize, i64)]| -> Box<dyn PartialHandleSource> {
            Box::new(MaterializedHandleSource::new(vec![PartialHandleBatch {
                handles: values
                    .iter()
                    .map(|(p, h)| HandleRef {
                        partition_index: *p,
                        handle: TableHandle::Int(*h),
                    })
                    .collect(),
                sort_keys: MergeSortKeys::default(),
            }]))
        };
        let mut exec = merge(
            vec![
                partition(&[(0, 1), (1, 1), (1, 2)]),
                partition(&[(1, 1), (0, 2)]),
            ],
            true,
        );
        let tasks = exec.fetch_loop_intersection().expect("intersection");
        // Handle 1 is on both paths only in partition 1; the (0,1)/(0,2) and
        // (1,2) entries each appear once.
        let survivors: Vec<(usize, i64)> = tasks
            .into_iter()
            .flatten()
            .map(|h| (h.partition_index, h.handle.int_value().expect("int")))
            .collect();
        assert_eq!(survivors, vec![(1, 1)]);
    }

    #[test]
    fn intersection_splits_survivors_into_batch_sized_tasks() {
        let all: Vec<i64> = (1..=7).collect();
        let mut exec = merge(vec![source(&all), source(&all)], true).with_batch_size(3);
        let tasks = exec.fetch_loop_intersection().expect("intersection");
        assert_eq!(
            tasks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
    }

    #[test]
    fn a_pushed_limit_counts_deduplicated_union_handles() {
        let mut exec = merge(vec![source(&[1, 2, 3]), source(&[2, 4, 5])], false)
            .with_pushed_limit(PushedDownLimit {
                offset: 1,
                count: 3,
            });
        let tasks = exec.fetch_loop_union().expect("union");
        // First batch [1,2,3] loses 1 to the offset, leaving [2,3] and count
        // 1; the second batch dedups to [4,5] and is truncated to [4].
        assert_eq!(flatten(tasks), vec![2, 3, 4]);
    }

    #[test]
    fn a_pushed_offset_can_swallow_a_whole_batch() {
        let mut exec = merge(vec![batched_source(&[&[1, 2], &[3, 4]])], false).with_pushed_limit(
            PushedDownLimit {
                offset: 2,
                count: 1,
            },
        );
        let tasks = exec.fetch_loop_union().expect("union");
        assert_eq!(flatten(tasks), vec![3]);
    }

    #[test]
    fn a_pushed_limit_of_zero_emits_nothing() {
        let mut exec = merge(vec![source(&[1, 2, 3])], false).with_pushed_limit(PushedDownLimit {
            offset: 0,
            count: 0,
        });
        assert_eq!(
            flatten(exec.fetch_loop_union().expect("union")),
            Vec::<i64>::new()
        );
    }

    #[test]
    fn an_intersection_pushed_limit_truncates_the_survivors() {
        let all: Vec<i64> = (1..=6).collect();
        let mut exec = merge(vec![source(&all), source(&all)], true)
            .with_batch_size(2)
            .with_pushed_limit(PushedDownLimit {
                offset: 1,
                count: 3,
            });
        let tasks = exec.fetch_loop_intersection().expect("intersection");
        let handles = flatten(tasks);
        assert_eq!(handles.len(), 3);
        assert!(handles.iter().all(|handle| (1..=6).contains(handle)));
        assert_eq!(handles.iter().collect::<BTreeSet<_>>().len(), 3);
    }

    fn asc() -> Vec<MergeByItem> {
        vec![MergeByItem {
            collation: Collation::Binary,
            desc: false,
        }]
    }

    #[test]
    fn union_with_order_by_merges_the_paths_in_key_order() {
        let mut exec = merge(
            vec![
                ordered_source(&[(10, 1), (20, 5)]),
                ordered_source(&[(30, 3), (40, 7)]),
            ],
            false,
        )
        .with_by_items(asc());
        let tasks = exec.fetch_loop_union_with_order_by().expect("order by");
        assert_eq!(flatten(tasks), vec![10, 30, 20, 40]);
    }

    #[test]
    fn union_with_order_by_desc_reverses_the_key_order() {
        let mut exec = merge(
            vec![
                ordered_source(&[(10, 1), (20, 5)]),
                ordered_source(&[(30, 3), (40, 7)]),
            ],
            false,
        )
        .with_by_items(vec![MergeByItem {
            collation: Collation::Binary,
            desc: true,
        }]);
        let tasks = exec.fetch_loop_union_with_order_by().expect("order by");
        assert_eq!(flatten(tasks), vec![40, 20, 30, 10]);
    }

    #[test]
    fn union_with_order_by_deduplicates_before_ordering() {
        let mut exec = merge(
            vec![
                ordered_source(&[(10, 1), (20, 5)]),
                ordered_source(&[(10, 1), (15, 2)]),
            ],
            false,
        )
        .with_by_items(asc());
        let tasks = exec.fetch_loop_union_with_order_by().expect("order by");
        assert_eq!(flatten(tasks), vec![10, 15, 20]);
    }



    #[test]
    fn cancellation_during_partial_fetch_stops_merge_and_closes_sources() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        struct CancellingSource {
            memory: crate::StatementMemory,
            reads: Arc<AtomicUsize>,
            closes: Arc<AtomicUsize>,
        }
        impl PartialHandleSource for CancellingSource {
            fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError> {
                let read = self.reads.fetch_add(1, Ordering::SeqCst);
                self.memory
                    .sql_killer()
                    .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                Ok((read == 0).then(|| PartialHandleBatch {
                    handles: int_handles(&[1]),
                    sort_keys: vec![vec![Datum::Int(1)]].into(),
                }))
            }
            fn close(&mut self) -> Result<(), ExecError> {
                self.closes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        for (intersection, ordered) in [(false, false), (false, true), (true, false)] {
            for before_open in [false, true] {
                let context = crate::StmtContext::for_query();
                let reads = Arc::new(AtomicUsize::new(0));
                let closes = Arc::new(AtomicUsize::new(0));
                let partials = (0..2)
                    .map(|_| {
                        Box::new(CancellingSource {
                            memory: context.statement_memory(),
                            reads: Arc::clone(&reads),
                            closes: Arc::clone(&closes),
                        }) as Box<dyn PartialHandleSource>
                    })
                    .collect();
                let mut exec = merge(partials, intersection);
                exec.decode_context = RowDecodeContext::for_query(&context);
                if ordered {
                    exec = exec.with_by_items(asc());
                }
                if before_open {
                    context
                        .statement_memory()
                        .sql_killer()
                        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                }
                let result = exec
                    .start_workers()
                    .and_then(|_| exec.next_table_task().map(|_| ()));
                assert!(matches!(result, Err(ExecError::Killed(_))), "{result:?}");
                assert_eq!(reads.load(Ordering::SeqCst), usize::from(!before_open));
                assert_eq!(
                    closes.load(Ordering::SeqCst),
                    if before_open { 0 } else { 2 }
                );
                assert!(exec.tasks.is_empty());
                exec.close().unwrap();
                assert_eq!(
                    closes.load(Ordering::SeqCst),
                    if before_open { 0 } else { 2 }
                );
            }
        }
    }


    #[test]
    fn ordered_handle_heap_matches_sorted_retention_with_bounded_allocation() {
        let huge = HandleHeap::new(
            Vec::new(),
            Some(PushedDownLimit {
                offset: 0,
                count: u64::MAX,
            }),
        );
        assert_eq!(huge.required_cnt, usize::MAX);
        assert_eq!(huge.entries.capacity(), 1024);
        for desc in [false, true] {
            for (offset, count) in [(0, 1), (7, 19), (1100, 1300), (0, 5000)] {
                let limit = PushedDownLimit { offset, count };
                let mut heap = HandleHeap::new(
                    vec![MergeByItem {
                        collation: Collation::Binary,
                        desc,
                    }],
                    Some(limit),
                );
                // A permutation exercises both sift directions, unlike one
                // already-sorted partial path with an early-exit opportunity.
                for index in 0..4096 {
                    let key = (index * 997 % 4096) as i64;
                    let task = heap.retain_task(PartialHandleBatch {
                        handles: vec![HandleRef::new(TableHandle::Int(key))],
                        sort_keys: vec![vec![Datum::Int(key)]].into(),
                    });
                    heap.push(MergeRowIndex { task, row: 0 }).unwrap();
                }
                // Go retains all input tasks even when the heap bound has
                // evicted most rows. Verify that entries only reference that
                // storage and that eviction did not shrink its lifetime.
                assert_eq!(heap.tasks.len(), 4096);
                assert_eq!(
                    heap.tasks.iter().map(|task| task.sort_keys.len()).sum::<usize>(),
                    4096
                );
                let actual = heap
                    .drain_sorted_handles(Some(limit))
                    .unwrap()
                    .into_iter()
                    .map(|handle| handle.handle.int_value().unwrap())
                    .collect::<Vec<_>>();
                let mut expected = (0..4096).collect::<Vec<i64>>();
                if desc {
                    expected.reverse();
                }
                let expected = expected
                    .into_iter()
                    .skip(offset as usize)
                    .take(count as usize)
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected);
            }
        }
    }


    #[test]
    fn union_with_order_by_offset_drops_the_smallest_keys() {
        let mut exec = merge(
            vec![ordered_source(&[(20, 1), (40, 3), (30, 5), (10, 9)])],
            false,
        )
        .with_by_items(asc())
        .with_pushed_limit(PushedDownLimit {
            offset: 2,
            count: 1,
        });
        let tasks = exec.fetch_loop_union_with_order_by().expect("order by");
        // The heap keeps `offset + count == 3` candidates -- keys 1, 3, 5 --
        // and the final drain drops the smallest `offset` of them.
        assert_eq!(flatten(tasks), vec![30]);
    }

    #[test]
    fn union_with_order_by_batches_at_the_lookup_size() {
        let rows: Vec<(i64, i64)> = (1..=5).map(|v| (v, v)).collect();
        let mut exec = merge(vec![ordered_source(&rows)], false)
            .with_by_items(asc())
            .with_batch_size(2);
        let tasks = exec.fetch_loop_union_with_order_by().expect("order by");
        assert_eq!(
            tasks.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
    }

    #[test]
    fn intersection_with_an_order_by_is_refused_as_go_leaves_it_unimplemented() {
        let mut exec = merge(vec![source(&[1]), source(&[1])], true).with_by_items(asc());
        let err = exec.start_workers().expect_err("refused");
        assert!(matches!(err, ExecError::Unsupported(_)));
    }

    /// Go TestIndexMergeError / TestIndexMergeCoprGoroutinesLeak: every opened
    /// partial is torn down even when another partial fails.
    #[test]
    fn index_merge_error_closes_all_started_partials() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        struct Source {
            opened: Arc<AtomicUsize>,
            closed: Arc<AtomicUsize>,
            failure: &'static str,
        }
        impl PartialHandleSource for Source {
            fn open(&mut self) -> Result<(), ExecError> {
                self.opened.fetch_add(1, Ordering::Relaxed);
                if self.failure == "open" {
                    return Err(ExecError::internal("open failure"));
                }
                Ok(())
            }
            fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError> {
                if self.failure == "read" {
                    return Err(ExecError::internal("read failure"));
                }
                Ok(None)
            }
            fn close(&mut self) -> Result<(), ExecError> {
                self.closed.fetch_add(1, Ordering::Relaxed);
                if self.failure == "close" {
                    return Err(ExecError::internal("close failure"));
                }
                Ok(())
            }
        }
        for failures in [
            ["", "", ""],
            ["close", "", ""],
            ["close", "read", ""],
            ["close", "open", ""],
        ] {
            let counts: Vec<_> = (0..3)
                .map(|_| (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))))
                .collect();
            let partials = counts
                .iter()
                .zip(failures)
                .map(|((opened, closed), failure)| {
                    Box::new(Source {
                        opened: opened.clone(),
                        closed: closed.clone(),
                        failure,
                    }) as Box<dyn PartialHandleSource>
                })
                .collect();
            let mut exec = merge(partials, false);
            exec.open().unwrap();
            let result = exec
                .start_workers()
                .and_then(|_| exec.next_table_task().map(|_| ()));
            match failures[1] {
                "open" => assert!(format!("{:?}", result.unwrap_err()).contains("open failure")),
                "read" => assert!(format!("{:?}", result.unwrap_err()).contains("read failure")),
                _ if failures[0] == "close" => {
                    assert!(format!("{:?}", result.unwrap_err()).contains("close failure"))
                }
                _ => result.unwrap(),
            }
            // Shutdown errors must not strand a later path or cause a
            // second Close of an already drained remote result.
            let _ = exec.close();
            let _ = exec.close();
            for (index, (opened, closed)) in counts.iter().enumerate() {
                let expected = usize::from(failures[1] != "open" || index < 2);
                assert_eq!(
                    (
                        opened.load(Ordering::Relaxed),
                        closed.load(Ordering::Relaxed)
                    ),
                    (expected, expected),
                    "{failures:?}, source {index}"
                );
            }
        }
    }

    #[test]
    fn counting_down_a_limit_reports_a_wholly_skipped_batch() {
        let mut limit = PushedDownLimit {
            offset: 5,
            count: 2,
        };
        let (next, kept) = pushed_limit_counting_down(&mut limit, int_handles(&[1, 2]));
        assert!(next);
        assert!(kept.is_empty());
        assert_eq!(limit.offset, 3);
        assert_eq!(limit.count, 2);
    }

    #[test]
    fn counting_down_a_limit_truncates_and_exhausts_the_count() {
        let mut limit = PushedDownLimit {
            offset: 1,
            count: 2,
        };
        let (next, kept) = pushed_limit_counting_down(&mut limit, int_handles(&[1, 2, 3, 4]));
        assert!(!next);
        assert_eq!(
            kept.iter()
                .map(|h| h.handle.int_value().expect("int"))
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(limit.offset, 0);
        assert_eq!(limit.count, 0);
    }
}

impl FinalTableReader {
    /// Go `buildTableReq(b, v.Schema().Len(), v.TablePlans)`, rebuilt on
    /// `Open` (`isCorColInTableFilter`).
    fn build_table_request(&mut self, output_len: usize) -> Result<(), ExecError> {
        let statement = crate::remote_scan::pushdown_statement_context(&self.ctx);
        let plans: Vec<&tidb_planner_core_operator_physicalop::PhysicalPlan> = self.table_plans.iter().collect();
        let mut table_request = crate::builder_utils::construct_dag_req(
            &self.ctx,
            &statement,
            &plans,
            tidb_kv::store_type::StoreType::TiKv,
        )
            .map_err(crate::builder_utils::plan_exec_error)?;
        table_request.output_offsets = (0..output_len as u32).collect();
        self.table_request =
            Some(crate::cop_reader::PreparedTableReadDag::new(&table_request).map_err(ExecError::internal)?);
        Ok(())
    }

    /// Go `buildFinalTableReader`: the `TableReaderExecutor` over one task's
    /// handles (`buildTableReaderFromHandles(..., canReorderHandles=true)`),
    /// a partitioned task's handles in their partitions.
    fn build(&self, handles: &[HandleRef]) -> Result<crate::table_reader::TableReaderExecutor, ExecError> {
        let mut kv_handles = handles
            .iter()
            .map(|handle| {
                let inner = match &handle.handle {
                    TableHandle::Int(value) => tidb_kv::Handle::Int(tidb_kv::IntHandle::new(*value)),
                    TableHandle::Common(encoded) => tidb_kv::CommonHandle::new(encoded.clone())
                        .map(tidb_kv::Handle::Common)
                        .map_err(|error| ExecError::internal(format!("{error:?}")))?,
                };
                Ok(match &self.partition_ids {
                    Some(ids) => {
                        let pid = *ids.get(handle.partition_index).ok_or_else(|| {
                            ExecError::internal("index-merge task references an unknown partition")
                        })?;
                        tidb_kv::Handle::Partition(tidb_kv::PartitionHandle::new(pid, Some(inner)))
                    }
                    None => inner,
                })
            })
            .collect::<Result<Vec<_>, ExecError>>()?;
        let table_request = self
            .table_request
            .as_ref()
            .ok_or_else(|| ExecError::internal("the index merge reader read before Open"))?;
        crate::table_reader::TableReaderExecutor::build_table_reader_from_handles(
            crate::table_reader::TableReaderForHandles {
                meta: self.meta.clone(),
                ctx: &self.ctx,
                client: std::sync::Arc::clone(&self.client),
                table_plan: self
                    .table_plans
                    .last()
                    .ok_or_else(|| ExecError::internal("the index merge reader has no table plans"))?,
                plan_ids: self.table_plans.iter().map(|plan| plan.id() as isize).collect(),
                dag: table_request,
                physical_table_id: self.physical_table_id,
                is_common_handle: self.is_common_handle,
                columns: self.columns.clone(),
                start_ts: self.start_ts,
                net_data_size: self.avg_row_size * handles.len() as f64,
            },
            &mut kv_handles,
        )
    }

    /// Go `executeTask`'s `keepOrder` branch: each row's handle (`BuildHandle`,
    /// a `PartitionHandle` over its `_tidb_tid` in partition table mode)
    /// located in the task's `indexOrder`, and the rows sorted by it.
    fn restore_index_order(
        &self,
        handles: &[HandleRef],
        chunks: &[Chunk],
        rows: &mut Vec<(usize, usize)>,
    ) -> Result<(), ExecError> {
        let Some((handle_cols, phys_tbl_id_idx)) = &self.keep_order else {
            return Ok(());
        };
        let partition_of = |handle: &HandleRef| -> Option<i64> {
            phys_tbl_id_idx.and(self.partition_ids.as_ref()).and_then(|ids| ids.get(handle.partition_index).copied())
        };
        let index_order: std::collections::HashMap<(Option<i64>, TableHandle), usize> = handles
            .iter()
            .enumerate()
            .map(|(position, handle)| ((partition_of(handle), handle.handle.clone()), position))
            .collect();
        let zone = tidb_exprctx::Columns::time_zone(&self.ctx);
        let mut row_idx = Vec::with_capacity(rows.len());
        for &(chunk, row) in rows.iter() {
            let row = chunks[chunk].get_row(row);
            let handle = handle_cols
                .build_handle(&zone, row)
                .map_err(|error| ExecError::internal(format!("{error:?}")))?;
            let handle = TableHandle::from(&handle);
            let partition = match (phys_tbl_id_idx, &self.partition_ids) {
                (Some(index), Some(_)) => Some(row.get_int64(*index)),
                _ => None,
            };
            let position = index_order
                .get(&(partition, handle))
                .copied()
                .ok_or_else(|| ExecError::internal("an index-merge row's handle is absent from its task"))?;
            row_idx.push(position);
        }
        let mut ordered: Vec<(usize, (usize, usize))> = row_idx.into_iter().zip(rows.iter().copied()).collect();
        ordered.sort_by_key(|(position, _)| *position);
        *rows = ordered.into_iter().map(|(_, row)| row).collect();
        Ok(())
    }
}

/// Go `partialIndexWorker` (:1717) with `startPartialIndexWorker`'s requests
/// (:380): one select result a
/// (range group x table) of `buildPartialWorkerKVRanges` over the partial
/// plan's `buildIndexReq`, merged by `byItems` when ordered
/// (`NewSortedSelectResults`), read by `extractTaskHandles`.
pub(crate) struct PartialIndexWorker {
    pub ctx: crate::StmtContext,
    pub client: std::sync::Arc<dyn tidb_kv::Client>,
    /// Go `e.partialPlans[workID]`, the index scan first.
    pub plans: Vec<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    /// Go `buildIndexScanOutputOffsets`.
    pub output_offsets: Vec<u32>,
    /// Go `getRetTpsForIndexScan`.
    pub ret_types: Vec<FieldType>,
    /// The leading by-item columns of an index row.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `partialWorkerKVRanges[workID]`: each request's physical table and
    /// key ranges.
    pub kv_ranges: Vec<(i64, Vec<tidb_kv::KeyRange>)>,
    /// Go `e.handleCols`.
    pub handle_cols: tidb_planner_util::handle_cols::HandleCols,
    /// Go `needPartitionHandle`.
    pub need_partition_handle: bool,
    /// The physical IDs `HandleRef::partition_index` names; empty for a table
    /// that is not partitioned.
    pub physical_ids: Vec<i64>,
    pub desc: bool,
    pub keep_order: bool,
    pub start_ts: u64,
    /// Go `partialNetDataSizes[workID]`.
    pub net_data_size: f64,
    /// Go `e.getPartitalPlanID(workID)`.
    pub plan_id: i64,
    /// Go `CalculateBatchSize(is.StatsCount(), ...)`, `IndexLookupSize`.
    pub initial_batch_size: usize,
    pub max_batch_size: usize,
    pub max_chunk_size: usize,
    /// The index merge reader's plan ID: Go's `e.memTracker`.
    pub memory_label: i64,
    /// What `Close` reports the index usage of.
    pub table: TableCommon,
    pub stats: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    pub index_id: i64,
    pub batch_size: usize,
    pub memory: Option<MergeReaderMemory>,
    /// The select results and each one's physical table (`None` once merged).
    pub results: Vec<(Option<i64>, crate::range_group_merge::ReaderResult)>,
    pub cur: usize,
    pub chunk: Option<Chunk>,
    pub reported: bool,
}

impl PartialIndexWorker {
    /// `HandleRef::partition_index` of `pid`.
    fn partition_index(&self, pid: i64) -> Result<usize, ExecError> {
        self.physical_ids
            .iter()
            .position(|id| *id == pid)
            .ok_or_else(|| ExecError::internal("index-merge partial read an unknown partition"))
    }

    /// Go `extractTaskHandles` (:1830) over the current result.
    fn extract_task_handles(&mut self, maximum: usize) -> Result<Option<PartialHandleBatch>, ExecError> {
        let zone = tidb_exprctx::Columns::time_zone(&self.ctx);
        while self.cur < self.results.len() {
            let target = self.batch_size.min(maximum);
            let mut handles = Vec::with_capacity(target);
            // Go `retChk = chunk.NewChunkWithCapacity(w.getRetTpsForIndexScan(handleCols),
            // w.batchSize)`: the whole index rows, the by-item columns first.
            let mut sort_keys = if self.by_items.is_empty() {
                MergeSortKeys::default()
            } else {
                MergeSortKeys::typed(self.ret_types.clone(), self.batch_size)
            };
            let mut chunk = self.chunk.take().expect("partial worker is open");
            let read = (|| {
                while handles.len() < target {
                    chunk.set_required_rows((target - handles.len()) as isize, self.max_chunk_size);
                    let (pid, result) = &mut self.results[self.cur];
                    let pid = *pid;
                    result.next(&mut chunk)?;
                    if chunk.num_rows() == 0 {
                        if let Some(v) =
                            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergeErrorPartialIndexWorker")
                        {
                            return Err(ExecError::internal(v.string()));
                        }
                        break;
                    }
                    self.memory.as_ref().expect("partial worker is open").consume_chunk(chunk.memory_usage())?;
                    // Every row of the chunk (a reused response chunk may hold
                    // more than were required), up to the pushed limit.
                    for row_index in 0..chunk.num_rows().min(maximum - handles.len()) {
                        let row = chunk.get_row(row_index);
                        let handle = if self.need_partition_handle {
                            self.handle_cols.build_partition_handle_from_index_row(&zone, row)
                        } else {
                            self.handle_cols.build_handle_from_index_row(&zone, row)
                        }
                        .map_err(|error| ExecError::internal(format!("{error:?}")))?;
                        let (partition, handle) = match handle {
                            tidb_kv::Handle::Partition(partition) => (
                                Some(partition.partition_id()),
                                partition.inner().clone(),
                            ),
                            handle => (pid, handle),
                        };
                        let partition_index = match partition {
                            Some(pid) if !self.physical_ids.is_empty() => self.partition_index(pid)?,
                            _ => 0,
                        };
                        let handle = TableHandle::from(&handle);
                        handles.push(HandleRef { handle, partition_index });
                        if let MergeSortKeys::Typed { chunk: keys, .. } = &mut sort_keys {
                            keys.append_row(row);
                        }
                    }
                }
                Ok::<(), ExecError>(())
            })();
            self.chunk = Some(chunk);
            read?;
            if handles.is_empty() {
                self.cur += 1;
                continue;
            }
            if handles.len() >= self.batch_size {
                self.batch_size = self.batch_size.saturating_mul(2).min(self.max_batch_size);
            }
            return Ok(Some(PartialHandleBatch { handles, sort_keys }));
        }
        Ok(None)
    }

    /// Go `SelectResult` over one request of the partial plan.
    fn select_result(
        &self,
        statement: &tidb_distsql::remote_scan::PushdownStatementContext,
        dag: tidb_proto::tipb::DagRequest,
        mut key_ranges: Vec<tidb_kv::KeyRange>,
        mem_tracker: std::sync::Arc<tidb_memory::Tracker>,
    ) -> Result<tidb_distsql::select_response::SelectResponseIter, ExecError> {
        // The key ranges should be ordered.
        key_ranges.sort_by(|a, b| a.start_key.cmp(&b.start_key));
        crate::cop_reader::open_table_read(
            self.client.as_ref(),
            statement,
            crate::cop_reader::TableRead {
                keep_order: self.keep_order,
                desc: self.desc,
                paging: statement.request.paging.holding_first_batch(self.batch_size as u64),
                net_data_size: self.net_data_size,
                cop_plan_ids: self.plans.iter().map(|plan| plan.id() as isize).collect(),
                root_plan_id: isize::try_from(self.plan_id).unwrap_or(0),
                mem_tracker: Some(mem_tracker),
                ..crate::cop_reader::TableRead::new(
                    statement,
                    dag,
                    tidb_kv::PartitionedKeyRanges::new_non_partitioned(key_ranges),
                    self.start_ts,
                    self.ret_types.clone(),
                )
            },
        )
        .map_err(|error| ExecError::Internal(error.into()))
        .inspect(|_| tidb_kv::storage::note_storage_op(|ops| ops.cop_scans += 1))
    }
}

impl PartialHandleSource for PartialIndexWorker {
    /// `startPartialIndexWorker`: the requests, all sent before any handle is
    /// read.
    fn open(&mut self) -> Result<(), ExecError> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/startPartialIndexWorkerErr").is_some() {
            return Err(ExecError::internal("inject an error before start partialIndexWorker"));
        }
        // Go's partial index worker goroutine.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicPartialIndexWorker");
        self.reported = false;
        self.cur = 0;
        self.batch_size = self.initial_batch_size;
        let memory = MergeReaderMemory::new(&self.ctx.statement_memory(), self.memory_label);
        let statement = crate::remote_scan::pushdown_statement_context(&self.ctx);
        // Go `buildIndexReq`: `ConstructDAGReq` over the partial plans (rebuilt
        // for `isCorColInPartialFilters`) with the index scan's output offsets.
        let plans: Vec<&tidb_planner_core_operator_physicalop::PhysicalPlan> = self.plans.iter().collect();
        let mut dag = crate::builder_utils::construct_dag_req(&self.ctx, &statement, &plans, tidb_kv::store_type::StoreType::TiKv)
            .map_err(crate::builder_utils::plan_exec_error)?;
        dag.output_offsets.clone_from(&self.output_offsets);
        dag.collect_range_counts = Some(false);
        let mut results = Vec::with_capacity(self.kv_ranges.len());
        for (pid, key_ranges) in &self.kv_ranges {
            let result = self.select_result(&statement, dag.clone(), key_ranges.clone(), std::sync::Arc::clone(memory.tracker()))?;
            results.push((Some(*pid), crate::range_group_merge::ReaderResult::One(result)));
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePartialIndexWorkerCoprLeak");
        }
        if results.len() > 1 && !self.by_items.is_empty() {
            let meta = ExecutorMeta::new(
                Schema::new(Vec::new()),
                self.plan_id,
                self.max_chunk_size,
                self.max_chunk_size,
            );
            let inputs = results
                .into_iter()
                .map(|(_, result)| match result {
                    crate::range_group_merge::ReaderResult::One(result) => result,
                    crate::range_group_merge::ReaderResult::Sorted(_) => unreachable!("one result a request"),
                })
                .collect();
            let merged = crate::range_group_merge::SortedSelectResults::new(meta, self.by_items.clone(), inputs, self.ctx.clone())?
                .with_mem_tracker(Some(std::sync::Arc::clone(memory.tracker())));
            results = vec![(None, crate::range_group_merge::ReaderResult::Sorted(merged))];
        }
        self.results = results;
        self.chunk = Some(Chunk::new(&self.ret_types, self.max_chunk_size, self.max_chunk_size));
        self.memory = Some(memory);
        Ok(())
    }

    fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError> {
        self.extract_task_handles(usize::MAX)
    }

    fn next_batch_with_max_handles(&mut self, maximum: usize) -> Result<Option<PartialHandleBatch>, ExecError> {
        if maximum == 0 {
            return Ok(None);
        }
        self.extract_task_handles(maximum)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        let scan_id = self.plans.first().map_or(0, |plan| plan.id());
        for (_, mut result) in self.results.drain(..) {
            if let Err(error) = result.close() {
                self.ctx.logger().error(
                    "close Select result failed",
                    &[tidb_logutil::zap_error(error.error_string())],
                );
            }
        }
        self.memory = None;
        self.chunk = None;
        if !self.reported {
            self.reported = true;
            // Go `ReportCopIndexUsageForTable(e.table, p.Index.ID, p.ID())`.
            tidb_executor_internal_exec::index_usage_reporter::IndexUsageReporter::new(
                self.ctx.index_usage_collector(),
                self.ctx.executor_runtime_stats_source(),
            )
            .report_cop_index_usage_for_table(&self.table, self.stats.as_ref(), self.index_id, scan_id as i64);
        }
        Ok(())
    }
}

/// Go `partialTableWorker` (:663) with `startPartialTableWorker` (:518) on a
/// store with a coprocessor client: Go's `TableReaderExecutor` over the
/// partial plan, opened once a table (`tbls`: each pruned partition, or the
/// table -- its pruned partitions merged by `byItems`), read by
/// `extractTaskHandles`.
pub(crate) struct PartialTableWorker {
    pub reader: crate::table_reader::TableReaderExecutor,
    /// Go `tbls`: each pass's physical table and the partitions it merges.
    pub tables: Vec<(i64, Option<Vec<i64>>)>,
    /// Go `exec.RetTypes(w.tableReader)`.
    pub ret_types: Vec<FieldType>,
    /// Go `e.handleCols`.
    pub handle_cols: tidb_planner_util::handle_cols::HandleCols,
    /// Go `needPartitionHandle`: `partitionTableMode && len(w.byItems) > 0`.
    pub need_partition_handle: bool,
    /// Go `pruneTableWorkerTaskIdxRows`: the by-item columns of the
    /// reader's rows (`retChk`), empty when the partial is not ordered.
    pub sort_key_columns: Vec<usize>,
    /// The physical IDs `HandleRef::partition_index` names; empty for a table
    /// that is not partitioned.
    pub physical_ids: Vec<i64>,
    pub max_batch_size: usize,
    pub max_chunk_size: usize,
    pub ctx: crate::StmtContext,
    /// The index merge reader's plan ID: Go's `e.memTracker`.
    pub memory_label: i64,
    pub memory: Option<MergeReaderMemory>,
    pub batch_size: usize,
    pub cur: usize,
    pub opened: bool,
    pub chunk: Option<Chunk>,
    /// What `Close` reports the clustered index's usage of
    /// (`ReportCopIndexUsageForHandle`), with the readers' cop counts.
    pub table: TableCommon,
    pub stats: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    pub reported: bool,
}

impl PartialTableWorker {
    /// Go `exec.Close(worker.tableReader)`.
    fn close_reader(&mut self) {
        if let Err(error) = self.reader.close() {
            self.ctx.logger().error(
                "close Select result failed:",
                &[tidb_logutil::zap_error(error.error_string())],
            );
        }
    }

    /// Go `extractTaskHandles` (:733) over the open table, an ordered
    /// partial's rows into `sort_keys` (Go `retChk`).
    fn extract_task_handles(&mut self, maximum: usize, sort_keys: &mut MergeSortKeys) -> Result<Vec<HandleRef>, ExecError> {
        let zone = tidb_exprctx::Columns::time_zone(&self.ctx);
        let target = self.batch_size.min(maximum);
        let mut handles = Vec::with_capacity(target);
        let mut chunk = self.chunk.take().expect("partial worker is open");
        let pass_pid = self.tables[self.cur].0;
        let read = (|| {
            while handles.len() < target {
                chunk.set_required_rows((target - handles.len()) as isize, self.max_chunk_size);
                self.reader.next(&mut chunk)?;
                if chunk.num_rows() == 0 {
                    if let Some(v) =
                        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergeErrorPartialTableWorker")
                    {
                        return Err(ExecError::internal(v.string()));
                    }
                    break;
                }
                self.memory.as_ref().expect("partial worker is open").consume_chunk(chunk.memory_usage())?;
                for row_index in 0..chunk.num_rows().min(maximum - handles.len()) {
                    let row = chunk.get_row(row_index);
                    let handle = if self.need_partition_handle {
                        self.handle_cols.build_partition_handle_from_index_row(&zone, row)
                    } else {
                        self.handle_cols.build_handle_from_index_row(&zone, row)
                    }
                    .map_err(|error| ExecError::internal(format!("{error:?}")))?;
                    let (pid, handle) = match handle {
                        tidb_kv::Handle::Partition(partition) => (partition.partition_id(), partition.inner().clone()),
                        handle => (pass_pid, handle),
                    };
                    let partition_index = if self.physical_ids.is_empty() {
                        0
                    } else {
                        self.physical_ids
                            .iter()
                            .position(|id| *id == pid)
                            .ok_or_else(|| ExecError::internal("index-merge partial read an unknown partition"))?
                    };
                    let handle = TableHandle::from(&handle);
                    handles.push(HandleRef { handle, partition_index });
                    if let MergeSortKeys::Typed { chunk: keys, .. } = sort_keys {
                        keys.append_row_by_col_idxs(row, Some(&self.sort_key_columns));
                    }
                }
            }
            Ok::<(), ExecError>(())
        })();
        self.chunk = Some(chunk);
        read?;
        Ok(handles)
    }
}

impl PartialHandleSource for PartialTableWorker {
    fn open(&mut self) -> Result<(), ExecError> {
        // Go's partial table worker goroutine.
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePanicPartialTableWorker");
        self.cur = 0;
        self.opened = false;
        self.reported = false;
        self.memory = Some(MergeReaderMemory::new(&self.ctx.statement_memory(), self.memory_label));
        // Go `w.tableReader.NewChunkWithCapacity(w.getRetTpsForTableScan(),
        // w.maxChunkSize, w.maxBatchSize)`.
        self.chunk = Some(Chunk::new(&self.ret_types, self.max_chunk_size, self.max_batch_size));
        Ok(())
    }

    fn next_batch(&mut self) -> Result<Option<PartialHandleBatch>, ExecError> {
        self.next_batch_with_max_handles(usize::MAX)
    }

    fn next_batch_with_max_handles(&mut self, maximum: usize) -> Result<Option<PartialHandleBatch>, ExecError> {
        if maximum == 0 {
            return Ok(None);
        }
        loop {
            if !self.opened {
                let Some((physical_table_id, partitions)) = self.tables.get(self.cur).cloned() else {
                    return Ok(None);
                };
                // Go `partialTableReader.table = tbl`, `exec.Open`, and the
                // batch size reset for each table.
                self.reader.set_table(physical_table_id, partitions);
                self.reader.open().inspect_err(|error| {
                    self.ctx.logger().error(
                        "open Select result failed:",
                        &[tidb_logutil::zap_error(error.error_string())],
                    );
                })?;
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/testIndexMergePartialTableWorkerCoprLeak");
                self.opened = true;
                self.batch_size = self.max_chunk_size.min(self.max_batch_size);
            }
            // Go's `retChk` (`exec.RetTypes(w.tableReader)`, capacity
            // `batchSize`) of an ordered partial, pruned to its by-item
            // columns (`pruneTableWorkerTaskIdxRows`).
            let mut sort_keys = if self.sort_key_columns.is_empty() {
                MergeSortKeys::default()
            } else {
                MergeSortKeys::typed(
                    self.sort_key_columns.iter().map(|column| self.ret_types[*column].clone()).collect(),
                    self.batch_size,
                )
            };
            let handles = self.extract_task_handles(maximum, &mut sort_keys)?;
            if handles.is_empty() {
                self.close_reader();
                self.opened = false;
                self.cur += 1;
                continue;
            }
            if handles.len() >= self.batch_size {
                self.batch_size = self.batch_size.saturating_mul(2).min(self.max_batch_size);
            }
            return Ok(Some(PartialHandleBatch { handles, sort_keys }));
        }
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.memory = None;
        self.chunk = None;
        if std::mem::take(&mut self.opened) {
            self.close_reader();
        }
        // Go `IndexMergeReaderExecutor.Close`'s
        // `ReportCopIndexUsageForHandle(e.table, p.ID())`.
        if !std::mem::replace(&mut self.reported, true) {
            if let (Some(index_id), Some(plan_id)) = (
                tidb_executor_internal_exec::index_usage_reporter::get_cluster_index_id(&self.table),
                self.reader.index_usage_plan_id(),
            ) {
                tidb_executor_internal_exec::index_usage_reporter::IndexUsageReporter::new(
                    self.ctx.index_usage_collector(),
                    self.ctx.executor_runtime_stats_source(),
                )
                .report_cop_index_usage_for_table(&self.table, self.stats.as_ref(), index_id, plan_id);
            }
        }
        Ok(())
    }
}

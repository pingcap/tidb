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

//! `pkg/executor/sortexec` `TopNExec`: the `ORDER BY ... LIMIT` operator.
//!
//! Go's optimizer fuses a `Limit` over a `Sort` into one `TopN`
//! (`pkg/planner/core/rule_topn_push_down.go` driving
//! `LogicalLimit.PushDownTopN` -> `LogicalSort.PushDownTopN`), and the
//! executor answers it with a BOUNDED max-heap of `offset + count` rows
//! instead of materializing and sorting the whole input.
//!
//! The three phases are Go's, in Go's order (`topn.go`):
//!
//! 1. `loadChunksUntilTotalLimit`: pull child chunks until the store holds at
//!    least `offset + count` rows (or the child is exhausted), then take a
//!    row pointer per stored row.
//! 2. `executeTopN`: `heap.Init` over those pointers as a MAX-heap ordered by
//!    [`TopNChunkHeap::greater_row`], `heap.Pop` down to exactly
//!    `offset + count`, then stream the rest of the child through
//!    [`TopNChunkHeap::process_chk`]: a row strictly smaller than the heap's
//!    max replaces it and the heap is fixed.
//!    Go's `doCompaction` rebuilds the store when it grew past
//!    `topNCompactionFactor` (4) times the retained row count.
//! 3. `generateTopNResults`: sort the surviving pointers ASCENDING and emit
//!    from index `offset`.
//!
//! # Where the heap lives
//!
//! The store AND the heap over it are [`crate::topn_chunk_heap::TopNChunkHeap`],
//! this crate's port of Go's own `topn_chunk_heap.go`; this file holds only what
//! `topn.go` holds -- the phase order, the compaction trigger, the memory
//! accounting, the spill segmentation, and the merge. An earlier revision
//! carried an executor-fused SECOND copy of the store and the sift rules; it is
//! gone, and the tests that pinned it (including
//! `the_heap_retains_the_rows_gos_heap_retains`, the recorded probe of Go's own
//! `container/heap`) now pin the ported heap through this operator.
//!
//! [`crate::topn_chunk_heap::TopNChunkHeap::greater_row`] returns FALSE for
//! equal keys, so a tie never evicts the incumbent. Which of several tied rows
//! survives at the `count` boundary is therefore decided by arrival order AND by
//! the shape of the heap, so the sift rules are reproduced from Go's
//! `container/heap` (`down`/`up`) rather than delegated to `BinaryHeap`, whose
//! sift order differs. A query with ties at the boundary returns the rows Go
//! returns.
//!
//! # Divergences, deliberate and named
//!
//! * **Keys are materialized.** Go's planner guarantees a `TopN`'s by-items
//!   are plain child columns (`buildKeyColumns` unwraps `*expression.Column`),
//!   so Go compares by re-reading the chunk cell. The executor rejects other
//!   expressions with Go's `Get unexpected expression` error; each supported
//!   stored row carries its evaluated column keys for spill merges; constants
//!   are positional placeholders because Go omits them, and the tracker
//!   reports that memory honestly.
//! * **The final sort is stable** where Go's `slices.SortFunc` is not; only
//!   the order of exactly-tying rows can differ, which Go does not guarantee.
//! * The prefix-key RankTopN path is represented by [`RankPrefix`]. It keeps
//!   the child read bounded to the first `offset + count` rows plus the rows
//!   sharing the boundary prefix, matching Go's `RankInfo` short-circuit.

use std::cmp::Ordering;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_driver_error::ExecError;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_memory::{ArcAction, Tracker};

use tidb_variable::mem_quota::StatementMemory;
use crate::{less_row, build_key_columns};
use tidb_expression_aggregation::ByItems;
use tidb_driver_error::panic_recovery::recover_worker_panic;
use crate::topn_chunk_heap::TopNChunkHeap;
use crate::topn_spill::{SpilledRun, TopNSpillAction, SPILL_CHUNK_SIZE};

/// Go `injectTopNRandomFail`.
pub(crate) fn inject_top_n_random_fail(trigger_factor: i32) {
    tidb_failpoint::inject(
        "github.com/pingcap/tidb/pkg/executor/sortexec/TopNRandomFail",
        |value| {
            if value.bool() && tidb_go_rand::int31n(10000) < trigger_factor {
                panic!("panic is triggered by random fail");
            }
        },
    );
}

/// Go `topNCompactionFactor`: rebuild the row store once it holds more than
/// this many times the retained row count.
const TOP_N_COMPACTION_FACTOR: usize = 4;

/// Go `sortexec.TopNExec`: bounded in memory until spill, then using the
/// statement's executor concurrency for its spill workers.
pub struct TopNExec<C: Columns> {
    meta: ExecutorMeta,
    /// Go `ByItems`.
    by_items: Vec<ByItems>,
    child: Box<dyn Executor>,
    /// Go `ColumnIdxsUsedByChild`: inline projection applied only while
    /// emitting retained child rows, after all ordering comparisons finish.
    column_idxs_used_by_child: Option<Vec<usize>>,
    ctx: C,
    /// Go `Limit.Offset`: how many of the ordered rows to drop.
    offset: u64,
    /// Go `Limit.Count`: a zero count is rewritten to a dual by the planner,
    /// so `Next` must not drain the child even when `offset` is nonzero.
    count: u64,
    /// Go `chkHeap.totalLimit` = `Limit.Offset + Limit.Count`, saturated the
    /// way `tidb_executor::limit::LimitExec` saturates its `end` (Go's planner
    /// clamps the count so the sum cannot wrap).
    total_limit: u64,
    /// Go `fetched`: whether the whole child has been consumed.
    fetched: bool,
    /// Go `TopNExec.chkHeap`: the retained rows, the pointers into them, the
    /// sift rules, and the emit cursor -- all of `topn_chunk_heap.go`.
    heap: TopNChunkHeap,
    /// Go `RankInfo`: present only when the planner found a prefix-ordered
    /// index path. RankTopN retains the boundary prefix group rather than
    /// materializing the entire child.
    rank_prefix: Option<RankPrefix>,
    memory: StatementMemory,
    /// Go `TopNExec.memTracker`.
    tracker: Arc<Tracker>,
    /// Go `TopNExec.diskTracker`.
    disk_tracker: Arc<tidb_disk::Tracker>,
    /// Go `enableTmpStorageOnOOM`: with `tidb_enable_tmp_storage_on_oom` off,
    /// no spill action is registered and an overrun goes straight to 8175.
    enable_tmp_storage_on_oom: bool,
    /// Raised by the spill action; see [`crate::topn_spill`].
    need_spill: Arc<AtomicBool>,
    /// The action registered on the session tracker, kept so `close` can
    /// unbind it.
    registered_action: Option<ArcAction>,
    /// Go `spillHelper.sortedRowsInDisk`: the sorted runs, in spill order.
    /// Empty means the TopN answered entirely in memory.
    runs: Vec<SpilledRun>,
    /// How many runs this execution spilled. It SURVIVES `close`, which drops
    /// the runs themselves -- so a test (or a diagnostic) can still tell a
    /// spilled execution from an in-memory one after the operator closed.
    spilled_runs: usize,
    /// Rows the merge has taken off the runs so far, including the `offset`
    /// rows it dropped -- Go's `outputRowNum`, which is compared against BOTH
    /// `offset` and `offset + count`.
    merged: u64,
    /// Go `multiWayMergeImpl.elements`: one current head per non-empty run,
    /// maintained as a min-heap throughout chunk-at-a-time result emission.
    merge_heads: Vec<TopNMergeHead>,
    merge_initialized: bool,
    /// Go `spillChunkSize` (a package var so tests can shrink it).
    spill_chunk_size: usize,
    /// Go `TopNExec.Concurrency`: workers are activated only after spilling
    /// starts; the ordinary in-memory TopN remains serial.
    /// Build the heap by sequential pushes (the cop `topNHeap` shape) rather
    /// than `heap.Init`: set when this executor IS the cop-layer TopN, whose
    /// observable tie order follows the push layout.
    cop_heap: bool,
    parallelism: usize,
    /// Per-worker input receipts retained for focused concurrency tests.
    parallel_worker_chunks: Vec<usize>,
}

struct ParallelTopNWorkerResult {
    runs: Vec<SpilledRun>,
    chunks: usize,
}

fn spill_parallel_worker_heap(
    heap: &mut TopNChunkHeap,
    field_types: &[FieldType],
    spill_chunk_size: usize,
    disk_tracker: &Arc<tidb_disk::Tracker>,
    memory: &StatementMemory,
    tracker: &Arc<Tracker>,
    accounted: &mut i64,
    runs: &mut Vec<SpilledRun>,
) -> Result<(), ExecError> {
    if !heap.is_row_ptrs_init() {
        heap.init_ptrs();
        heap.heap_init();
    }
    heap.take_cmp_err()?;
    heap.sort_row_ptrs_ascending(0)?;
    if !heap.is_empty() {
        runs.push(SpilledRun::write(
            field_types,
            heap.chunks(),
            heap.row_ptrs(),
            0,
            spill_chunk_size,
            disk_tracker,
            memory.spill_storage(),
            memory,
        )?);
    }
    heap.clear();
    if *accounted != 0 {
        tracker.consume(-*accounted)?;
        *accounted = 0;
    }
    Ok(())
}

struct TopNMergeHead {
    run_id: usize,
    key: Vec<Datum>,
}

/// The prefix-index keys that make Go's RankTopN safe to stop reading.
///
/// Go carries these as `RankInfo.TruncateKeyExprs`, field types, and prefix
/// lengths: `getPrefixKeys` builds one key per declared column and
/// `slices.Equal` compares every element. The physical TopN exposes one
/// `PrefixCol`/`PrefixLen` pair, so the executor stores the resolved child
/// column index and type instead of re-evaluating an expression on every row,
/// while the source package's multi-key surface keeps more than one.
#[derive(Clone, Debug)]
struct RankPrefix {
    columns: Vec<RankPrefixColumn>,
}

/// One `RankInfo.TruncateKeyExprs` entry resolved to a child column.
#[derive(Clone, Debug)]
struct RankPrefixColumn {
    column_idx: usize,
    prefix_len: i64,
    field_type: FieldType,
}

struct ParallelTopNWorker {
    heap: TopNChunkHeap,
    field_types: Vec<FieldType>,
    total_limit: u64,
    tracker: Arc<Tracker>,
    memory: StatementMemory,
    disk_tracker: Arc<tidb_disk::Tracker>,
    spill_chunk_size: usize,
    chunks: usize,
    accounted: i64,
    runs: Vec<SpilledRun>,
}

impl ParallelTopNWorker {
    fn process_chunk(&mut self, chunk: Chunk) -> Result<(), ExecError> {
        self.memory.check().map_err(ExecError::from)?;
        self.chunks += 1;
        if (self.heap.stored_len() as u64) < self.total_limit {
            self.heap.add_chunk(chunk);
        } else {
            if !self.heap.is_row_ptrs_init() {
                self.heap.init_ptrs();
                self.heap.heap_init();
            }
            self.heap.process_chk(&chunk);
            self.heap.take_cmp_err()?;
            if self.heap.stored_len() > self.heap.len() * TOP_N_COMPACTION_FACTOR {
                self.heap.do_compaction();
            }
        }
        let bytes = self.heap.memory_usage();
        let delta = bytes - self.accounted;
        self.accounted = bytes;
        self.tracker.consume(delta)?;
        self.memory.check().map_err(ExecError::from)
    }

    fn spill(&mut self) -> Result<(), ExecError> {
        spill_parallel_worker_heap(
            &mut self.heap,
            &self.field_types,
            self.spill_chunk_size,
            &self.disk_tracker,
            &self.memory,
            &self.tracker,
            &mut self.accounted,
            &mut self.runs,
        )
    }
}

impl Drop for ParallelTopNWorker {
    fn drop(&mut self) {
        self.heap.clear();
        let _ = self.tracker.consume(-self.accounted);
    }
}

type TopNCompletion = (ParallelTopNWorker, Result<(), ExecError>);

fn receive_topn_worker(
    completed: &tidb_goruntime::chan::Receiver<TopNCompletion>,
    idle: &mut Vec<ParallelTopNWorker>,
    in_flight: &mut usize,
) -> Result<(), ExecError> {
    let (worker, result) = match completed.recv() {
        Ok(completion) => completion,
        Err(_) => {
            // Every publishing task has exited; there is nothing left to join.
            *in_flight = 0;
            return Err(ExecError::internal(
                "parallel TopN worker dropped its result",
            ));
        }
    };
    *in_flight -= 1;
    idle.push(worker);
    result
}

fn join_topn_workers(
    completed: &tidb_goruntime::chan::Receiver<TopNCompletion>,
    idle: &mut Vec<ParallelTopNWorker>,
    in_flight: &mut usize,
) -> Result<(), ExecError> {
    let mut result = Ok(());
    while *in_flight > 0 {
        let next = receive_topn_worker(completed, idle, in_flight);
        result = result.and(next);
    }
    result
}

impl<C> TopNExec<C>
where
    C: Columns + Clone + Send + Sync + 'static,
{
    /// Builds a `TopN` over `child` keeping `count` rows from `offset` in
    /// `by_items` order.
    ///
    /// `memory` is required for the same reason [`crate::SortExec::new`]
    /// requires it: a call site must not be able to build an UNACCOUNTED
    /// row store by omitting it.
    #[must_use]
    pub fn new(
        meta: ExecutorMeta,
        by_items: Vec<ByItems>,
        child: Box<dyn Executor>,
        ctx: C,
        offset: u64,
        count: u64,
        memory: StatementMemory,
    ) -> Self {
        let count = count.min(u64::MAX - offset);
        let tracker = memory.operator_tracker(meta.id());
        let disk_tracker = memory.operator_disk_tracker(meta.id());
        let enable_tmp_storage_on_oom = memory.tmp_storage_on_oom();
        TopNExec {
            meta,
            by_items,
            child,
            column_idxs_used_by_child: None,
            ctx,
            offset,
            count,
            total_limit: offset + count,
            fetched: false,
            heap: TopNChunkHeap::new(),
            rank_prefix: None,
            memory,
            tracker,
            disk_tracker,
            enable_tmp_storage_on_oom,
            need_spill: Arc::new(AtomicBool::new(false)),
            registered_action: None,
            runs: Vec::new(),
            spilled_runs: 0,
            merged: 0,
            merge_heads: Vec::new(),
            merge_initialized: false,
            spill_chunk_size: SPILL_CHUNK_SIZE,
            cop_heap: false,
            parallelism: 1,
            parallel_worker_chunks: Vec::new(),
        }
    }

    /// Resolves Go `TopNExec.Concurrency` for this statement. It affects only
    /// the post-spill worker phase, matching Go's activation boundary.
    #[must_use]
    pub fn with_cop_heap(mut self, cop_heap: bool) -> Self {
        self.cop_heap = cop_heap;
        self
    }

    /// The spill workers' parallelism (at least one).
    pub fn with_parallelism(mut self, parallelism: usize) -> Self {
        self.parallelism = parallelism.max(1);
        self
    }

    /// Installs Go's inline projection from child columns to this TopN's
    /// output schema. `None` means both schemas have identical column order.
    #[must_use]
    pub fn with_output_offsets(mut self, offsets: Option<Vec<usize>>) -> Self {
        self.column_idxs_used_by_child = offsets;
        self
    }

    /// Enables Go's RankTopN read short-circuit for a planner-provided prefix
    /// column. `prefix_len` is the declared index key-part length in
    /// characters (or bytes for binary/ascii fields); `-1` means whole value.
    #[must_use]
    pub fn with_rank_prefix(
        mut self,
        column_idx: usize,
        prefix_len: i64,
        field_type: FieldType,
    ) -> Self {
        self.rank_prefix = Some(RankPrefix {
            columns: vec![RankPrefixColumn {
                column_idx,
                prefix_len,
                field_type,
            }],
        });
        self
    }

    /// Installs every Go `RankInfo.TruncateKeyExprs` entry at once, the source
    /// package's multi-column surface. An empty list is the source's
    /// `len(TruncateKeyExprs) == 0`, which does not take the RankTopN path.
    #[must_use]
    pub fn with_rank_prefixes<I>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = (usize, i64, FieldType)>,
    {
        let columns = columns
            .into_iter()
            .map(|(column_idx, prefix_len, field_type)| RankPrefixColumn {
                column_idx,
                prefix_len,
                field_type,
            })
            .collect::<Vec<_>>();
        self.rank_prefix = (!columns.is_empty()).then_some(RankPrefix { columns });
        self
    }

    #[cfg(test)]
    fn parallel_worker_chunks(&self) -> &[usize] {
        &self.parallel_worker_chunks
    }

    /// Go `SetSmallSpillChunkSizeForTest`.
    pub fn set_spill_chunk_size_for_test(&mut self, size: usize) {
        self.spill_chunk_size = size;
    }

    /// Bytes this TopN has written to spill files (Go `TopNExec.diskTracker`).
    #[must_use]
    pub fn bytes_in_disk(&self) -> i64 {
        self.disk_tracker.bytes_consumed()
    }

    /// How many sorted runs the TopN spilled; zero means it stayed in memory
    /// (Go `IsSpillTriggeredForTest` is `> 0`).
    #[must_use]
    pub fn num_spilled_runs(&self) -> usize {
        self.spilled_runs
    }

    /// How many rows the store holds (Go `chunk.List.Len`).
    fn stored_len(&self) -> usize {
        self.heap.stored_len()
    }

    /// Go `chkHeap.init`, which Go performs from `TopNExec.Open` and again
    /// after every spill (`chkHeap.clear` un-initializes it).
    ///
    /// The shape comes from the CHILD, not from `self`: Go's comment on `init`
    /// spells out that an inline projection changes the TopN's own schema while
    /// the store holds child rows.
    fn ensure_heap_init(&mut self) {
        if self.heap.is_initialized() {
            return;
        }
        self.heap.init(
            self.by_items.clone(),
            self.child.ret_field_types().to_vec(),
            self.child.init_cap(),
            self.child.max_chunk_size(),
            self.total_limit,
            0,
        );
    }

    /// Returns Go's truncated RankTopN prefix keys for one child row.
    fn rank_prefix_key(&self, row: tidb_chunk::row::Row<'_>) -> Vec<Datum> {
        let prefix = self.rank_prefix.as_ref().expect("rank prefix configured");
        prefix
            .columns
            .iter()
            .map(|column| {
                let mut value = row.get_datum(column.column_idx, &column.field_type);
                tidb_tablecodec::cut_datum_by_prefix_len(
                    &mut value,
                    column.prefix_len,
                    &column.field_type,
                );
                value
            })
            .collect()
    }

    /// Compares two truncated prefix-key vectors under each source column's
    /// rule. Go's `slices.Equal` requires equal lengths and equal elements;
    /// NULL remains equal to NULL and ordered below every value, exactly as
    /// Go's `truncateKey` marker behaves.
    fn rank_prefixes_equal(&self, left: &[Datum], right: &[Datum]) -> Result<bool, ExecError> {
        let prefix = self.rank_prefix.as_ref().expect("rank prefix configured");
        if left.len() != prefix.columns.len() || right.len() != prefix.columns.len() {
            return Ok(false);
        }
        for (index, column) in prefix.columns.iter().enumerate() {
            let equal = if column.prefix_len == tidb_datatype::UNSPECIFIED_LENGTH {
                // Go's `UnspecifiedLength` (`-1`) path compares the hash-encoded
                // complete datum, not its expression collation. In particular,
                // `utf8mb4_general_ci` values that differ only by case remain
                // distinct here; collation folding belongs only to a truncated key.
                left[index] == right[index]
            } else {
                tidb_expr::compare_datums_with_collation(
                    &left[index],
                    &right[index],
                    column.field_type.collation(),
                )? == Ordering::Equal
            };
            if !equal {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Go `chunk.List.Add`: takes a whole child chunk into the store.
    fn add_chunk(&mut self, chunk: Chunk) {
        self.heap.add_chunk(chunk);
    }

    /// Reports the store's current size to the statement budget and checks the
    /// quota, which is where Go's `Consume` fires the OOM action.
    ///
    /// Go attaches the chunk list's own tracker to the TopN's and moves it
    /// incrementally; this port asks the heap for its total and REPLACES the
    /// tracked value at the only points where the total moves, so it cannot
    /// drift.
    fn account(&mut self) -> Result<(), ExecError> {
        let bytes = self.heap.memory_usage();
        self.tracker.replace_bytes_used(bytes)?;
        self.memory.check().map_err(ExecError::from)
    }

    /// Go RankTopN retains the boundary prefix group before sorting results.
    fn fetch_rank_topn(&mut self) -> Result<(), ExecError> {
        self.ensure_heap_init();
        let mut boundary_prefix: Option<Vec<Datum>> = None;
        let mut boundary_complete = false;
        while !boundary_complete || (self.stored_len() as u64) < self.total_limit {
            let mut chunk = self.child.new_chunk();
            self.child.next(&mut chunk)?;
            if chunk.num_rows() == 0 {
                break;
            }
            for row_idx in 0..chunk.num_rows() {
                let row = chunk.get_row(row_idx);
                let prefix = self.rank_prefix_key(row);
                if let Some(boundary) = boundary_prefix.as_ref() {
                    if !self.rank_prefixes_equal(&prefix, boundary)? {
                        boundary_complete = true;
                        break;
                    }
                }
                self.heap.append_row(row);
                if (self.stored_len() as u64) == self.total_limit {
                    boundary_prefix = Some(prefix);
                }
            }
            self.account()?;
            inject_top_n_random_fail(1);
            if boundary_complete {
                break;
            }
        }
        self.heap.init_ptrs();
        self.sort_survivors_ascending()
    }

    /// Go `executeTopN` keeps the initial heap in memory until input ends or
    /// spilling starts, then hands remaining input to the spill workers.
    fn fetch_and_select(&mut self) -> Result<(), ExecError> {
        // Go's `AttachChild` turns a zero-count TopN into a dual, so this
        // operator is never asked for zero rows in Go. Answering it without
        // touching the child keeps the heap's `rowPtrs[0]` in bounds. Check
        // the count itself: OFFSET may be nonzero while LIMIT is zero.
        if self.count == 0 {
            return Ok(());
        }
        build_key_columns(&self.by_items)?;

        if self.rank_prefix.is_some() {
            return self.fetch_rank_topn();
        }

        if !self.run_one_segment()? {
            self.spill_heap()?;
            return self.fetch_parallel_remainder();
        }

        self.sort_survivors_ascending()
    }

    /// Go `executeTopNWhenSpillTriggered`: the caller keeps fetching child
    /// chunks while runnable chunk tasks each retain a bounded TopN heap.
    /// The fetcher joins admitted work before spilling every worker heap;
    /// after input EOF each worker's final heap becomes another sorted run,
    /// and the ordinary run merger combines all runs with the pre-spill run.
    fn fetch_parallel_remainder(&mut self) -> Result<(), ExecError> {
        let workers = self.parallelism;
        let field_types = self.child.ret_field_types().to_vec();
        let init_cap = self.child.init_cap();
        let max_chunk_size = self.child.max_chunk_size();
        let mut idle = Vec::with_capacity(workers);
        let (completed_tx, completed) = tidb_goruntime::chan::bounded(workers);
        let mut in_flight = 0;
        for _ in 0..workers {
            let mut heap = TopNChunkHeap::new();
            heap.init(
                self.by_items.clone(),
                field_types.clone(),
                init_cap,
                max_chunk_size,
                self.total_limit,
                0,
            );
            idle.push(ParallelTopNWorker {
                heap,
                field_types: field_types.clone(),
                total_limit: self.total_limit,
                tracker: Arc::clone(&self.tracker),
                memory: self.memory.clone(),
                disk_tracker: Arc::clone(&self.disk_tracker),
                spill_chunk_size: self.spill_chunk_size,
                chunks: 0,
                accounted: 0,
                runs: Vec::new(),
            });
        }

        let fetch_result = recover_worker_panic(|| {
            loop {
                self.memory.check().map_err(ExecError::from)?;
                let mut chunk = self.child.new_chunk();
                self.child.next(&mut chunk)?;
                if chunk.num_rows() == 0 {
                    break;
                }
                if idle.is_empty() {
                    receive_topn_worker(&completed, &mut idle, &mut in_flight)?;
                }
                let mut worker = idle.pop().expect("an available TopN heap");
                let completion_sender = completed_tx.clone();
                in_flight += 1;
                tidb_goruntime::worker_pool::enqueue_public(Box::new(move || {
                    let result = recover_worker_panic(|| worker.process_chunk(chunk));
                    // Exactly one completion per admitted worker, and capacity
                    // for all workers: publication never parks a CPU thread.
                    let _ = completion_sender.send((worker, result));
                }));

                inject_top_n_random_fail(10);
                // Go checkSpillAndExecute: no new input crosses a spill
                // barrier until every admitted chunk and every spill finishes.
                if self.need_spill.load(SeqCst) {
                    join_topn_workers(&completed, &mut idle, &mut in_flight)?;
                    let outcomes = tidb_goruntime::worker_pool::map(
                        std::mem::take(&mut idle).into_iter().map(|mut worker| {
                            move || {
                                let result = recover_worker_panic(|| worker.spill());
                                (worker, result)
                            }
                        }),
                        workers,
                    );
                    self.need_spill.store(false, SeqCst);
                    let mut spilled = Ok(());
                    for (worker, result) in outcomes {
                        idle.push(worker);
                        spilled = spilled.and(result);
                    }
                    spilled?;
                }
            }
            Ok(())
        });
        drop(completed_tx);
        let joined = join_topn_workers(&completed, &mut idle, &mut in_flight);

        // Go's deferred spillRemainingRowsWhenNeeded runs after the final
        // input barrier, even if fetching failed. All heaps join before their
        // memory is released, and the original fetch error remains primary.
        let results = tidb_goruntime::worker_pool::map(
            idle.into_iter().map(|mut worker| {
                move || {
                    recover_worker_panic(|| {
                        worker.spill()?;
                        Ok(ParallelTopNWorkerResult {
                            runs: std::mem::take(&mut worker.runs),
                            chunks: worker.chunks,
                        })
                    })
                }
            }),
            workers,
        );
        let mut worker_result = Ok(());
        self.parallel_worker_chunks.clear();
        for result in results {
            match result {
                Ok(result) => {
                    self.parallel_worker_chunks.push(result.chunks);
                    for run in result.runs {
                        self.runs.push(run);
                        self.spilled_runs += 1;
                    }
                }
                Err(error) if worker_result.is_ok() => worker_result = Err(error),
                Err(_) => {}
            }
        }
        self.need_spill.store(false, SeqCst);
        fetch_result.and(joined).and(worker_result)
    }

    /// One segment. Returns `true` when the child is exhausted (no spill is
    /// pending), `false` when the segment stopped because a spill is needed.
    fn run_one_segment(&mut self) -> Result<bool, ExecError> {
        if self.cop_heap {
            return self.run_cop_segment();
        }
        self.ensure_heap_init();

        // Go sortexec.TopNExec.loadChunksUntilTotalLimit reads full child
        // chunks (issue #62135). RequiredRows must not shrink the read, and
        // candidates beyond totalLimit must reach heap selection.
        while (self.stored_len() as u64) < self.total_limit {
            let mut chunk = self.child.new_chunk();
            self.child.next(&mut chunk)?;
            if chunk.num_rows() == 0 {
                break;
            }
            self.add_chunk(chunk);
            self.account()?;
            // Go `loadChunksUntilTotalLimit`: the load stops on a needed spill
            // even before the store is full.
            if self.need_spill.load(SeqCst) {
                break;
            }

            inject_top_n_random_fail(1);
        }
        self.heap.init_ptrs();
        self.account()?;

        // Phase 2: heapify, trim to `totalLimit`, then stream the rest of the
        // child through the heap. The cop-layer shape builds by pushes
        // instead (its tie layout is what go's coprocessor returns).
        if self.cop_heap {
            self.heap.build_by_pushes();
        } else {
            self.heap.heap_init();
        }
        self.heap.trim_to_total_limit();
        self.heap.take_cmp_err()?;
        if self.need_spill.load(SeqCst) {
            return Ok(false);
        }

        let mut child_chunk = self.child.new_chunk();
        loop {
            self.child.next(&mut child_chunk)?;
            if child_chunk.num_rows() == 0 {
                return Ok(true);
            }
            // Go `processChk`: one row at a time against the heap's max.
            self.heap.process_chk(&child_chunk);
            self.heap.take_cmp_err()?;
            if self.heap.stored_len() > self.heap.len() * TOP_N_COMPACTION_FACTOR {
                self.heap.do_compaction();
            }
            self.account()?;
            inject_top_n_random_fail(10);
            if self.need_spill.load(SeqCst) {
                return Ok(false);
            }
        }
    }

    /// A TopN that IS the coprocessor layer. Go's `topNProcessor.Process` hands
    /// the heap ONE ROW at a time: `topNHeap.tryToAddRow` pushes until the heap
    /// holds `limit` rows and afterwards admits a row only when it sorts
    /// STRICTLY before the root, so among equal keys the earliest rows survive
    /// and their layout is the push/fix layout. The root `TopNExec` instead
    /// loads whole chunks, heapifies and pops down to the limit, which lays
    /// ties out differently -- a child chunk larger than the limit made this
    /// layer answer `[1, 8, 3]` where Go's coprocessor answers `[5, 1, 3]`.
    fn run_cop_segment(&mut self) -> Result<bool, ExecError> {
        self.ensure_heap_init();
        let mut chunk = self.child.new_chunk();
        loop {
            self.child.next(&mut chunk)?;
            if chunk.num_rows() == 0 {
                return Ok(true);
            }
            for index in 0..chunk.num_rows() {
                if self.total_limit == 0 {
                    continue;
                }
                if (self.heap.len() as u64) < self.total_limit {
                    self.heap.push_row(chunk.get_row(index));
                } else {
                    self.heap.update(chunk.get_row(index));
                }
                self.heap.take_cmp_err()?;
            }
            if self.heap.stored_len() > self.heap.len() * TOP_N_COMPACTION_FACTOR {
                self.heap.do_compaction();
            }
            self.account()?;
            if self.need_spill.load(SeqCst) {
                return Ok(false);
            }
        }
    }

    /// Go `spillHeap`: sort the heap's retained rows ASCENDING, write them out
    /// as one run, and clear the heap (Go `chkHeap.clear`).
    fn spill_heap(&mut self) -> Result<(), ExecError> {
        self.sort_survivors_ascending()?;
        if !self.heap.is_empty() {
            let field_types = self.child.ret_field_types().to_vec();
            // The heap's store and its sorted pointers ARE the run: they are
            // read straight out rather than copied into a second store.
            let run = SpilledRun::write(
                &field_types,
                self.heap.chunks(),
                self.heap.row_ptrs(),
                self.heap.idx(),
                self.spill_chunk_size,
                &self.disk_tracker,
                self.memory.spill_storage(),
                &self.memory,
            )?;
            self.runs.push(run);
            self.spilled_runs += 1;
        }
        self.heap.clear();
        self.tracker.replace_bytes_used(0)?;
        self.need_spill.store(false, SeqCst);
        Ok(())
    }

    /// Go `generateTopNResultsWhenNoSpillTriggered` -> `spillHeap` when an
    /// external executor raises the spill flag during output. The heap's
    /// pointer order is already ascending; only the suffix at `idx` remains
    /// to be written, because rows before it have reached the caller.
    fn spill_remaining_heap(&mut self) -> Result<(), ExecError> {
        let start = self.heap.idx().min(self.heap.len());
        let remaining = self.heap.row_ptrs()[start..].to_vec();
        if !remaining.is_empty() {
            let field_types = self.child.ret_field_types().to_vec();
            let run = SpilledRun::write(
                &field_types,
                self.heap.chunks(),
                &remaining,
                start,
                self.spill_chunk_size,
                &self.disk_tracker,
                self.memory.spill_storage(),
                &self.memory,
            )?;
            self.runs.push(run);
            self.spilled_runs += 1;
        }
        self.heap.clear();
        self.tracker.replace_bytes_used(0)?;
        self.need_spill.store(false, SeqCst);
        Ok(())
    }

    /// Phase 3: ascending order over the survivors, then emit from `offset`
    /// (Go seeds `chkHeap.idx` with it).
    fn sort_survivors_ascending(&mut self) -> Result<(), ExecError> {
        let offset = usize::try_from(self.offset).unwrap_or(usize::MAX);
        self.heap.sort_row_ptrs_ascending(offset)
    }

    /// Go `generateResultWithMultiWayMerge`: merge the sorted runs, drop the
    /// first `offset` merged rows and stop at `offset + count`.
    ///
    /// ONE PATH for any number of runs, where Go splits out
    /// `GenerateTopNResultsWhenSpillOnlyOnce` for the single-run case. With
    /// one run the merge degenerates to a sequential read of that run, which
    /// is exactly what Go's shortcut does -- and this port's runs are never
    /// longer than `offset + count`, so the cut Go's shortcut omits can never
    /// fire either.
    ///
    /// Like Go's `multiWayMergeImpl`, the current run heads live in a
    /// persistent min-heap. Replacing one head is O(log runs), and the heap is
    /// retained when a result chunk fills so later `Next` calls resume without
    /// rebuilding it.
    fn next_merged(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let limit = self.total_limit;
        let mut runs = std::mem::take(&mut self.runs);
        let result = (|| -> Result<(), ExecError> {
            if !self.merge_initialized {
                self.merge_heads.clear();
                for (run_id, run) in runs.iter_mut().enumerate() {
                    run.load_head(&self.by_items, &self.ctx)?;
                    if let Some(key) = run.head_key() {
                        self.merge_heads.push(TopNMergeHead {
                            run_id,
                            key: key.to_vec(),
                        });
                    }
                }
                let mut compare_error = None;
                tidb_goruntime::go_heap::init(&mut self.merge_heads, &mut |left, right| {
                    match less_row(&self.by_items, &left.key, &right.key) {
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
            while !req.is_full() && self.merged < limit {
                let Some(head) = self.merge_heads.first() else {
                    break;
                };
                let run_id = head.run_id;
                if self.merged >= self.offset {
                    runs[run_id].take_head_into(req, self.column_idxs_used_by_child.as_deref());
                } else {
                    runs[run_id].drop_head();
                }
                self.merged += 1;
                runs[run_id].load_head(&self.by_items, &self.ctx)?;
                if let Some(key) = runs[run_id].head_key() {
                    self.merge_heads[0].key = key.to_vec();
                    let mut compare_error = None;
                    tidb_goruntime::go_heap::fix(
                        &mut self.merge_heads,
                        0,
                        &mut |left, right| match less_row(
                            &self.by_items,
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
                            &self.by_items,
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
        self.runs = runs;
        result
    }
}

impl<C> Executor for TopNExec<C>
where
    C: Columns + Clone + Send + Sync + 'static,
{
    fn open(&mut self) -> Result<(), ExecError> {
        self.fetched = false;
        self.heap.clear();
        for run in &mut self.runs {
            run.close();
        }
        self.runs.clear();
        self.spilled_runs = 0;
        self.parallel_worker_chunks.clear();
        self.merged = 0;
        self.merge_heads.clear();
        self.merge_initialized = false;
        self.need_spill.store(false, SeqCst);
        // Go `TopNExec.Open`: an operator re-opened by an Apply's inner side
        // must not keep charging for the rows it just dropped.
        self.tracker.replace_bytes_used(0)?;
        // Go `OpenSelf`: the spill action is registered on the session
        // tracker's HARD-limit slot, and only with
        // `tidb_enable_tmp_storage_on_oom` on.
        if let Some(action) = self.registered_action.take() {
            self.memory
                .session_tracker()
                .unbind_action_from_hard_limit(&action);
        }
        if self.enable_tmp_storage_on_oom {
            let (action, need_spill) = TopNSpillAction::new(&self.tracker);
            self.need_spill = need_spill;
            let action: ArcAction = action;
            self.memory
                .session_tracker()
                .fallback_old_and_set_new_action(Arc::clone(&action));
            self.registered_action = Some(action);
        }
        self.child.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if !self.fetched {
            // Go `fetchChunks` and `executeTopN` recover a panic into the
            // result channel.
            tidb_driver_error::panic_recovery::recover_executor_panic(|| self.fetch_and_select())?;
            self.fetched = true;
        }
        if !self.runs.is_empty() {
            if let [only] = self.runs.as_mut_slice() {
                only.generate_top_n_results_when_spill_only_once();
            }
            return tidb_driver_error::panic_recovery::recover_executor_panic(|| {
                self.next_merged(req)
            });
        }
        let output_limit = self.rank_prefix.as_ref().map_or(self.heap.len(), |_| {
            self.heap.len().min(self.total_limit as usize)
        });
        let remaining = output_limit.saturating_sub(self.heap.idx());
        let batch = req.required_rows().min(remaining);
        for _ in 0..batch {
            // Go polls the shared spill flag every ten output rows. If the
            // flag came from another executor, preserve already-emitted rows
            // and switch the rest of this request to the on-disk run. Its
            // `executeRankTopN` does not poll: the heap may hold ties past
            // the limit, which a run would return.
            if self.rank_prefix.is_none() && self.heap.idx() % 10 == 0 && self.need_spill.load(SeqCst) {
                self.spill_remaining_heap()?;
                self.merged = self.offset;
                return self.next_merged(req);
            }
            req.append_row_by_col_idxs(
                self.heap.row_at(self.heap.idx()),
                self.column_idxs_used_by_child.as_deref(),
            );
            self.heap.advance_idx();
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.heap.clear();
        for run in &mut self.runs {
            run.close();
        }
        self.runs.clear();
        self.merge_heads.clear();
        self.merge_initialized = false;
        if let Some(action) = self.registered_action.take() {
            self.memory
                .session_tracker()
                .unbind_action_from_hard_limit(&action);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_executor::limit::LimitExec;
    use tidb_vardef::OomAction;
    use crate::SortExec;
    use tidb_datatype::FieldTypeCode;
    use tidb_expr::column::Column;
    use tidb_expr::constant::Constant;
    use tidb_expr::expression::Expression;
    use tidb_exprctx::NoColumns;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    /// A test-only source that emits its rows `batch` at a time, so the
    /// operator's phase-2 loop (Go `processChk`) actually runs -- a one-chunk
    /// source would let phase 1 swallow everything and leave the heap untested.
    struct ChunkedSource {
        meta: ExecutorMeta,
        rows: Vec<Vec<Option<i64>>>,
        cursor: usize,
        batch: usize,
    }

    struct CountingSource {
        meta: ExecutorMeta,
        rows: Vec<Vec<i64>>,
        cursor: usize,
        batch: usize,
        emitted: Arc<AtomicUsize>,
    }

    impl Executor for CountingSource {
        fn open(&mut self) -> Result<(), ExecError> {
            self.cursor = 0;
            self.emitted.store(0, SeqCst);
            Ok(())
        }

        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.cursor + self.batch).min(self.rows.len());
            for row in &self.rows[self.cursor..end] {
                for (column, value) in row.iter().copied().enumerate() {
                    req.append_int64(column, value);
                }
            }
            self.emitted.fetch_add(end - self.cursor, SeqCst);
            self.cursor = end;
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

    impl Executor for ChunkedSource {
        fn open(&mut self) -> Result<(), ExecError> {
            self.cursor = 0;
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.cursor + self.batch).min(self.rows.len());
            for row in &self.rows[self.cursor..end] {
                for (c, v) in row.iter().enumerate() {
                    match v {
                        Some(v) => req.append_int64(c, *v),
                        None => req.append_null(c),
                    }
                }
            }
            self.cursor = end;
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

    pub fn schema_of(n_cols: usize) -> Schema {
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

    pub fn source(
        rows: &[Vec<Option<i64>>],
        n_cols: usize,
        batch: usize,
    ) -> Box<dyn Executor> {
        Box::new(ChunkedSource {
            meta: ExecutorMeta::new(schema_of(n_cols), 0, 4, 32),
            rows: rows.to_vec(),
            cursor: 0,
            batch,
        })
    }

    pub fn by(items: &[(usize, bool)]) -> Vec<ByItems> {
        items
            .iter()
            .map(|&(idx, desc)| ByItems {
                expr: col_expr(idx),
                desc,
                nulls_high: false,
            })
            .collect()
    }

    fn topn_over(
        rows: &[Vec<Option<i64>>],
        n_cols: usize,
        batch: usize,
        items: &[(usize, bool)],
        offset: u64,
        count: u64,
        memory: StatementMemory,
    ) -> TopNExec<NoColumns> {
        TopNExec::new(
            ExecutorMeta::new(schema_of(n_cols), 1, 4, 32),
            by(items),
            source(rows, n_cols, batch),
            NoColumns,
            offset,
            count,
            memory,
        )
    }

    #[test]
    fn rank_topn_stops_after_the_boundary_prefix_group() {
        let rows = vec![
            vec![1],
            vec![1],
            vec![2],
            vec![2],
            vec![2],
            vec![3],
            vec![3],
            vec![4],
        ];
        let emitted = Arc::new(AtomicUsize::new(0));
        let child = Box::new(CountingSource {
            meta: ExecutorMeta::new(schema_of(1), 0, 2, 4),
            rows,
            cursor: 0,
            batch: 2,
            emitted: Arc::clone(&emitted),
        });
        let mut exec = TopNExec::new(
            ExecutorMeta::new(schema_of(1), 1, 2, 4),
            by(&[(0, false)]),
            child,
            NoColumns,
            0,
            3,
            StatementMemory::default(),
        )
        .with_rank_prefix(0, -1, long());

        assert_eq!(
            drain(&mut exec),
            vec![vec![Some(1)], vec![Some(1)], vec![Some(2)]]
        );
        assert_eq!(
            emitted.load(SeqCst),
            6,
            "RankTopN must fetch the boundary group but not later prefix groups"
        );
    }

    /// A child of two string key columns and an integer payload, emitted
    /// `batch` rows at a time so the RankTopN boundary scan crosses chunk edges.
    struct RankPrefixSource {
        meta: ExecutorMeta,
        rows: Vec<(String, String, i64)>,
        cursor: usize,
        batch: usize,
        emitted: Arc<AtomicUsize>,
    }

    impl Executor for RankPrefixSource {
        fn open(&mut self) -> Result<(), ExecError> {
            self.cursor = 0;
            self.emitted.store(0, SeqCst);
            Ok(())
        }

        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.cursor + self.batch).min(self.rows.len());
            for (first, second, payload) in &self.rows[self.cursor..end] {
                req.append_string(0, first.as_str());
                req.append_string(1, second.as_str());
                req.append_int64(2, *payload);
            }
            self.emitted.fetch_add(end - self.cursor, SeqCst);
            self.cursor = end;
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

    fn rank_prefix_schema(field_type: &FieldType) -> Schema {
        let columns = [
            (0i64, field_type.clone()),
            (1, field_type.clone()),
            (2, long()),
        ]
        .into_iter()
        .map(|(index, field_type)| {
            let mut column = Column::new(index + 1, field_type);
            column.index = index;
            column
        })
        .collect();
        Schema::new(columns)
    }

    fn by_typed(items: &[(usize, bool, FieldType)]) -> Vec<ByItems> {
        items
            .iter()
            .map(|(idx, desc, field_type)| {
                let mut column = Column::new(*idx as i64 + 1, field_type.clone());
                column.index = *idx as i64;
                ByItems {
                    expr: Expression::Column(column),
                    desc: *desc,
                    nulls_high: false,
                }
            })
            .collect()
    }

    /// Reads only the payload column, which the string key columns make
    /// `drain` (all-int64) unusable for.
    fn drain_payload(exec: &mut dyn Executor) -> Vec<i64> {
        exec.open().unwrap();
        let mut out = Vec::new();
        let mut req = exec.new_chunk();
        loop {
            exec.next(&mut req).unwrap();
            if req.num_rows() == 0 {
                break;
            }
            for r in 0..req.num_rows() {
                out.push(req.get_row(r).get_int64(2));
            }
        }
        exec.close().unwrap();
        out
    }

    /// Go `TestRankTopN`'s second case: two `RankInfo.TruncateKeyExprs`
    /// entries with prefix counts `-1` (whole value) and `12`. Go builds one
    /// `truncateKey` per entry and compares all of them with `slices.Equal`,
    /// so a row differing only in EITHER column ends the boundary group.
    #[test]
    fn rank_topn_compares_every_declared_prefix_column() {
        let field_type = FieldType::new(FieldTypeCode::Varchar)
            .with_collation(tidb_charset::Collation::Utf8Mb4GeneralCi);

        // Scenario A: the first row after the boundary differs only in the
        // 12-character prefix of column 1, so an implementation that compared
        // only column 0 would keep reading later chunks.
        let scenario_a = vec![
            ("A".to_owned(), "0123456789ab_1".to_owned(), 1),
            ("A".to_owned(), "0123456789ab_2".to_owned(), 2),
            ("A".to_owned(), "0123456789cd_1".to_owned(), 3),
            ("A".to_owned(), "0123456789zz_1".to_owned(), 4),
            ("B".to_owned(), "0123456789ab_1".to_owned(), 5),
            ("B".to_owned(), "0123456789cd_1".to_owned(), 6),
        ];
        // Scenario B: the first row after the boundary differs only in column
        // 0, so an implementation that compared only column 1 would keep
        // reading later chunks.
        let scenario_b = vec![
            ("A".to_owned(), "0123456789ab_1".to_owned(), 1),
            ("A".to_owned(), "0123456789ab_2".to_owned(), 2),
            ("B".to_owned(), "0123456789ab_1".to_owned(), 3),
            ("B".to_owned(), "0123456789cd_1".to_owned(), 4),
        ];

        for (rows, label) in [(scenario_a, "column-1 prefix"), (scenario_b, "column 0")] {
            let emitted = Arc::new(AtomicUsize::new(0));
            let schema = rank_prefix_schema(&field_type);
            let child = Box::new(RankPrefixSource {
                meta: ExecutorMeta::new(schema.clone(), 0, 4, 1),
                rows,
                cursor: 0,
                batch: 1,
                emitted: Arc::clone(&emitted),
            });
            let mut exec = TopNExec::new(
                ExecutorMeta::new(schema, 1, 2, 1),
                by_typed(&[
                    (0, false, field_type.clone()),
                    (1, false, field_type.clone()),
                ]),
                child,
                NoColumns,
                0,
                2,
                StatementMemory::default(),
            )
            .with_rank_prefixes([(0, -1, field_type.clone()), (1, 12, field_type.clone())]);

            assert_eq!(
                drain_payload(&mut exec),
                vec![1, 2],
                "RankTopN must emit the boundary pair for the {label} scenario"
            );
            assert_eq!(
                emitted.load(SeqCst),
                3,
                "RankTopN must stop at the first row outside the boundary pair for the {label} scenario"
            );
        }
    }

    #[test]
    fn rank_topn_unspecified_prefix_uses_exact_value_equality() {
        let field_type = FieldType::new(FieldTypeCode::Varchar)
            .with_collation(tidb_charset::Collation::Utf8Mb4GeneralCi);
        let exec = TopNExec::new(
            ExecutorMeta::new(schema_of(1), 1, 2, 4),
            by(&[(0, false)]),
            source(&[vec![Some(1)]], 1, 1),
            NoColumns,
            0,
            1,
            StatementMemory::default(),
        )
        .with_rank_prefix(0, tidb_datatype::UNSPECIFIED_LENGTH, field_type);

        let upper = vec![Datum::new_collation_string_datum(
            b"Prefix".to_vec(),
            tidb_charset::Collation::Utf8Mb4GeneralCi,
        )];
        let lower = vec![Datum::new_collation_string_datum(
            b"prefix".to_vec(),
            tidb_charset::Collation::Utf8Mb4GeneralCi,
        )];
        assert!(!exec.rank_prefixes_equal(&upper, &lower).unwrap());
    }

    #[test]
    fn rank_topn_truncated_prefix_uses_column_collation() {
        let field_type = FieldType::new(FieldTypeCode::Varchar)
            .with_collation(tidb_charset::Collation::Utf8Mb4GeneralCi);
        let exec = TopNExec::new(
            ExecutorMeta::new(schema_of(1), 1, 2, 4),
            by(&[(0, false)]),
            source(&[vec![Some(1)]], 1, 1),
            NoColumns,
            0,
            1,
            StatementMemory::default(),
        )
        .with_rank_prefix(0, 3, field_type.clone());
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field_type), 2);
        chunk.append_string(0, "abcXYZ");
        chunk.append_string(0, "abcxyz");

        let left = exec.rank_prefix_key(chunk.get_row(0));
        let right = exec.rank_prefix_key(chunk.get_row(1));
        assert!(exec.rank_prefixes_equal(&left, &right).unwrap());
        assert_eq!(left[0].as_raw_bytes(), Some(&b"abc"[..]));
    }

    /// The INDEPENDENT oracle: the `Sort` + `Limit` pair this operator
    /// replaces, built from the same rows. It is a separately written
    /// implementation (`sort.rs` materializes and sorts everything), so
    /// agreeing with it is real evidence and not a round trip.
    fn sort_then_limit(
        rows: &[Vec<Option<i64>>],
        n_cols: usize,
        batch: usize,
        items: &[(usize, bool)],
        offset: u64,
        count: u64,
    ) -> LimitExec {
        let sort = SortExec::new(
            ExecutorMeta::new(schema_of(n_cols), 1, 4, 32),
            by(items),
            source(rows, n_cols, batch),
            NoColumns,
            StatementMemory::default(),
        );
        LimitExec::new(
            ExecutorMeta::new(schema_of(n_cols), 2, 4, 32),
            offset,
            count,
            Box::new(sort),
        )
    }

    pub fn drain(exec: &mut dyn Executor) -> Vec<Vec<Option<i64>>> {
        exec.open().unwrap();
        let n_cols = exec.ret_field_types().len();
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
                    (0..n_cols)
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

    /// A deterministic pseudo-random generator, so a failure is reproducible
    /// from the seed alone.
    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    #[test]
    fn topn_keeps_candidates_beyond_the_limit_in_the_first_child_chunk() {
        let rows = vec![vec![Some(3)], vec![Some(0)], vec![Some(1)]];
        for (descending, expected) in [(false, 0), (true, 3)] {
            let mut top = topn_over(
                &rows,
                1,
                rows.len(),
                &[(0, descending)],
                0,
                1,
                StatementMemory::default(),
            );
            assert_eq!(drain(&mut top), vec![vec![Some(expected)]]);
        }
    }

    #[test]
    fn topn_returns_what_sort_then_limit_returns() {
        // Keys are drawn from a small domain so ties are the common case, not
        // the exception -- ties are exactly where a bounded heap can diverge
        // from a full sort.
        let mut seed = 0x5eed_1234_u64;
        for n_rows in [0_usize, 1, 3, 7, 40, 100] {
            for &(offset, count) in &[(0, 1), (0, 3), (0, 100), (2, 3), (5, 2), (0, 0), (7, 0)] {
                for items in [
                    vec![(0_usize, false)],
                    vec![(0, true)],
                    vec![(0, false), (1, true)],
                ] {
                    let rows: Vec<Vec<Option<i64>>> = (0..n_rows)
                        .map(|_| {
                            vec![
                                match lcg(&mut seed) % 7 {
                                    0 => None,
                                    v => Some(v as i64 % 5),
                                },
                                Some((lcg(&mut seed) % 5) as i64),
                            ]
                        })
                        .collect();
                    for batch in [1_usize, 3, 1000] {
                        let mut top = topn_over(
                            &rows,
                            2,
                            batch,
                            &items,
                            offset,
                            count,
                            StatementMemory::default(),
                        );
                        let got = drain(&mut top);
                        let mut oracle = sort_then_limit(&rows, 2, batch, &items, offset, count);
                        let want = drain(&mut oracle);
                        // Only the KEY columns are guaranteed to agree: among
                        // tying rows either implementation may keep a
                        // different one, which is an order MySQL does not
                        // define either.
                        let key_of = |out: &Vec<Vec<Option<i64>>>| -> Vec<Vec<Option<i64>>> {
                            out.iter()
                                .map(|row| items.iter().map(|&(i, _)| row[i]).collect())
                                .collect()
                        };
                        assert_eq!(
                            key_of(&got),
                            key_of(&want),
                            "n_rows={n_rows} offset={offset} count={count} \
                             items={items:?} batch={batch}\nrows={rows:?}"
                        );
                    }
                }
            }
        }
    }

    /// Go `TopNExec.ColumnIdxsUsedByChild`: ordering uses the complete child
    /// row, while output applies the physical TopN's pruned/reordered schema.
    #[test]
    fn topn_applies_inline_projection_only_when_emitting_rows() {
        let rows = vec![
            vec![Some(10), Some(3), Some(100)],
            vec![Some(20), Some(1), Some(200)],
            vec![Some(30), Some(2), Some(300)],
        ];
        let child_schema = schema_of(3);
        let output_schema = Schema::new(vec![
            child_schema.columns[2].clone(),
            child_schema.columns[0].clone(),
        ]);
        let mut exec = TopNExec::new(
            ExecutorMeta::new(output_schema, 1, 4, 32),
            by(&[(1, false)]),
            source(&rows, 3, 2),
            NoColumns,
            0,
            2,
            StatementMemory::default(),
        )
        .with_output_offsets(Some(vec![2, 0]));

        assert_eq!(
            drain(&mut exec),
            vec![vec![Some(200), Some(20)], vec![Some(300), Some(30)]]
        );
    }

    #[test]
    fn nulls_order_below_every_value_and_desc_negates_that() {
        let rows = vec![
            vec![Some(2), Some(0)],
            vec![None, Some(0)],
            vec![Some(1), Some(0)],
        ];
        let mut asc = topn_over(&rows, 2, 1, &[(0, false)], 0, 2, StatementMemory::default());
        assert_eq!(
            drain(&mut asc)
                .into_iter()
                .map(|r| r[0])
                .collect::<Vec<_>>(),
            vec![None, Some(1)]
        );
        let mut desc = topn_over(&rows, 2, 1, &[(0, true)], 0, 2, StatementMemory::default());
        assert_eq!(
            drain(&mut desc)
                .into_iter()
                .map(|r| r[0])
                .collect::<Vec<_>>(),
            vec![Some(2), Some(1)]
        );
    }

    #[test]
    fn an_offset_past_the_end_returns_nothing() {
        let rows: Vec<Vec<Option<i64>>> = (0..5).map(|v| vec![Some(v), Some(0)]).collect();
        let mut exec = topn_over(
            &rows,
            2,
            2,
            &[(0, false)],
            10,
            3,
            StatementMemory::default(),
        );
        assert!(drain(&mut exec).is_empty());
    }

    /// A zero count never reaches the child: Go's `LogicalTopN.AttachChild`
    /// replaces the whole operator with a dual, so the heap's `rowPtrs[0]` is
    /// never indexed on an empty store. This remains true when OFFSET is
    /// nonzero; checking only `offset + count == 0` would drain the child.
    #[test]
    fn a_zero_count_returns_nothing_without_draining_the_child() {
        let rows: Vec<Vec<i64>> = (0..5).map(|v| vec![v, 0]).collect();
        let emitted = Arc::new(AtomicUsize::new(0));
        let child = Box::new(CountingSource {
            meta: ExecutorMeta::new(schema_of(2), 0, 2, 4),
            rows,
            cursor: 0,
            batch: 2,
            emitted: Arc::clone(&emitted),
        });
        let mut exec = TopNExec::new(
            ExecutorMeta::new(schema_of(2), 1, 2, 4),
            by(&[(0, false)]),
            child,
            NoColumns,
            7,
            0,
            StatementMemory::default(),
        );
        assert!(drain(&mut exec).is_empty());
        assert_eq!(
            emitted.load(SeqCst),
            0,
            "LIMIT 0 must not fetch rows even with a nonzero OFFSET"
        );
    }

    #[test]
    fn topn_honors_each_output_chunks_required_rows() {
        let rows: Vec<Vec<Option<i64>>> = (0..10).rev().map(|value| vec![Some(value)]).collect();
        let mut exec = topn_over(
            &rows,
            1,
            3,
            &[(0, false)],
            0,
            10,
            StatementMemory::default(),
        );
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        let mut output = Vec::new();
        for (requested, expected) in [(1_usize, 1_usize), (1, 1), (1, 1), (1, 1), (10, 6)] {
            req.set_required_rows(requested as isize, exec.max_chunk_size());
            exec.next(&mut req).unwrap();
            assert_eq!(req.num_rows(), expected);
            output.extend((0..req.num_rows()).map(|row| req.get_row(row).get_int64(0)));
        }
        assert_eq!(output, (0..10).collect::<Vec<_>>());
        exec.close().unwrap();
    }

    /// Go `TopNExec.initBeforeLoadingChunks` shares `buildKeyColumns` with
    /// `SortExec`: scalar by-items are rejected before the child is drained.
    #[test]
    fn topn_rejects_non_column_by_item_like_go() {
        let mut exec = TopNExec::new(
            ExecutorMeta::new(schema_of(1), 1, 4, 32),
            vec![ByItems {
                expr: scalar_plus_col_expr(0),
                desc: false,
                nulls_high: false,
            }],
            source(&[vec![Some(2)]], 1, 1),
            NoColumns,
            0,
            1,
            StatementMemory::default(),
        );
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        let error = exec
            .next(&mut req)
            .expect_err("scalar TopN keys must be rejected");
        assert!(
            matches!(error, ExecError::Unsupported(ref message) if message == "Get unexpected expression"),
            "unexpected error: {error:?}"
        );
        exec.close().unwrap();
    }

    /// The point of the operator: a `TopN` over many rows holds `offset +
    /// count` of them, so it completes under a quota the equivalent `Sort`
    /// cannot survive.
    #[test]
    fn topn_stays_within_a_quota_the_equivalent_sort_breaches() {
        let rows: Vec<Vec<Option<i64>>> = (0..4096).rev().map(|v| vec![Some(v), Some(0)]).collect();
        // Big enough for several child chunks -- so the bound being tested
        // is the SIZE OF THE STORE, not the size of one incoming chunk, which
        // both operators must be able to hold.
        // The sort stores compact row handles now, so use a quota that is
        // still comfortably above one child chunk but below the full store.
        let quota = 100_000;

        // Spilling OFF for the sort: the contrast this test draws is between
        // an operator that must HOLD every row and one that holds only `n`.
        // A spilling sort survives the same quota by writing rows out, which
        // is a different (and now covered) behavior -- see
        // `sort::tests::a_sort_over_the_quota_spills_to_disk_and_returns_every_row`.
        // The TopN's own spill is covered in `spill_tests` below; it does not
        // fire here, because a bounded heap does not reach this quota.
        let sort_memory =
            StatementMemory::new(quota, OomAction::Cancel, 42).with_tmp_storage_on_oom(false);
        let mut sort = SortExec::new(
            ExecutorMeta::new(schema_of(2), 1, 4, 32),
            by(&[(0, false)]),
            source(&rows, 2, 32),
            NoColumns,
            sort_memory,
        );
        sort.open().unwrap();
        let mut req = sort.new_chunk();
        assert!(
            matches!(
                sort.next(&mut req),
                Err(ExecError::MemoryExceedForQuery { .. })
            ),
            "the sort was expected to breach the quota this TopN survives"
        );

        let memory = StatementMemory::new(quota, OomAction::Cancel, 42);
        let mut exec = topn_over(&rows, 2, 32, &[(0, false)], 0, 3, memory.clone());
        let out = drain(&mut exec);
        assert_eq!(
            out.into_iter().map(|r| r[0]).collect::<Vec<_>>(),
            vec![Some(0), Some(1), Some(2)]
        );
        // Go's `Close` releases the store; a session must not leak its quota
        // statement by statement.
        assert_eq!(memory.bytes_consumed(), 0);
    }

    /// Compaction is what bounds the store while the heap keeps evicting: a
    /// descending input with an ascending TopN evicts on nearly every row.
    #[test]
    fn compaction_bounds_the_store_on_a_worst_case_input() {
        let rows: Vec<Vec<Option<i64>>> = (0..4096).rev().map(|v| vec![Some(v), Some(0)]).collect();
        let memory = StatementMemory::default();
        let mut exec = topn_over(&rows, 2, 32, &[(0, false)], 0, 3, memory.clone());
        exec.open().unwrap();
        let mut req = exec.new_chunk();
        exec.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 3);
        // Without `doCompaction` this store would hold all 4096 rows.
        assert!(
            exec.stored_len() <= 3 * TOP_N_COMPACTION_FACTOR,
            "store held {} rows for a count of 3",
            exec.stored_len()
        );
    }

    /// Re-opening (an Apply's inner side runs the operator once per outer row)
    /// must start from an empty store, not from the last run's rows.
    #[test]
    fn reopening_starts_from_an_empty_store() {
        let rows: Vec<Vec<Option<i64>>> = (0..10).map(|v| vec![Some(v), Some(0)]).collect();
        let mut exec = topn_over(&rows, 2, 3, &[(0, false)], 0, 2, StatementMemory::default());
        let first = drain(&mut exec);
        let second = drain(&mut exec);
        assert_eq!(first, second);
        assert_eq!(first.len(), 2);
    }

    /// Which rows a bounded max-heap RETAINS is not implied by the ordering:
    /// among tying keys it is decided by arrival order and by the heap's sift
    /// rules. This fixture is the answer Go gives -- produced by replaying
    /// `pkg/executor/sortexec`'s `topNChunkHeap` through Go's own
    /// `container/heap` over the same generated rows (see the probe recorded
    /// in the commit message) -- so agreeing with it is evidence that the
    /// ported `heap_down`/`heap_up` are Go's and not merely "a heap".
    ///
    /// Each case is `(row count, child batch size, offset + count, desc,
    /// surviving input row indexes ascending)`. The port is driven with
    /// `offset = 0` and `count = offset + count` because the retained SET
    /// depends only on that total, and with a zero offset every retained row
    /// is emitted and can be checked.
    const GO_HEAP_SURVIVORS: &[(usize, usize, u64, bool, &[i64])] = &[
        (1, 1, 1, false, &[0]),
        (1, 1, 1, true, &[0]),
        (1, 1, 3, false, &[0]),
        (1, 1, 3, true, &[0]),
        (1, 1, 5, false, &[0]),
        (1, 1, 5, true, &[0]),
        (1, 1, 7, false, &[0]),
        (1, 1, 7, true, &[0]),
        (1, 3, 1, false, &[0]),
        (1, 3, 1, true, &[0]),
        (1, 3, 3, false, &[0]),
        (1, 3, 3, true, &[0]),
        (1, 3, 5, false, &[0]),
        (1, 3, 5, true, &[0]),
        (1, 3, 7, false, &[0]),
        (1, 3, 7, true, &[0]),
        (1, 32, 1, false, &[0]),
        (1, 32, 1, true, &[0]),
        (1, 32, 3, false, &[0]),
        (1, 32, 3, true, &[0]),
        (1, 32, 5, false, &[0]),
        (1, 32, 5, true, &[0]),
        (1, 32, 7, false, &[0]),
        (1, 32, 7, true, &[0]),
        (3, 1, 1, false, &[0]),
        (3, 1, 1, true, &[1]),
        (3, 1, 3, false, &[0, 1, 2]),
        (3, 1, 3, true, &[0, 1, 2]),
        (3, 1, 5, false, &[0, 1, 2]),
        (3, 1, 5, true, &[0, 1, 2]),
        (3, 1, 7, false, &[0, 1, 2]),
        (3, 1, 7, true, &[0, 1, 2]),
        (3, 3, 1, false, &[0]),
        (3, 3, 1, true, &[1]),
        (3, 3, 3, false, &[0, 1, 2]),
        (3, 3, 3, true, &[0, 1, 2]),
        (3, 3, 5, false, &[0, 1, 2]),
        (3, 3, 5, true, &[0, 1, 2]),
        (3, 3, 7, false, &[0, 1, 2]),
        (3, 3, 7, true, &[0, 1, 2]),
        (3, 32, 1, false, &[0]),
        (3, 32, 1, true, &[1]),
        (3, 32, 3, false, &[0, 1, 2]),
        (3, 32, 3, true, &[0, 1, 2]),
        (3, 32, 5, false, &[0, 1, 2]),
        (3, 32, 5, true, &[0, 1, 2]),
        (3, 32, 7, false, &[0, 1, 2]),
        (3, 32, 7, true, &[0, 1, 2]),
        (7, 1, 1, false, &[1]),
        (7, 1, 1, true, &[2]),
        (7, 1, 3, false, &[1, 4, 5]),
        (7, 1, 3, true, &[0, 2, 3]),
        (7, 1, 5, false, &[0, 1, 4, 5, 6]),
        (7, 1, 5, true, &[0, 2, 3, 5, 6]),
        (7, 1, 7, false, &[0, 1, 2, 3, 4, 5, 6]),
        (7, 1, 7, true, &[0, 1, 2, 3, 4, 5, 6]),
        (7, 3, 1, false, &[1]),
        (7, 3, 1, true, &[2]),
        (7, 3, 3, false, &[1, 4, 5]),
        (7, 3, 3, true, &[0, 2, 3]),
        (7, 3, 5, false, &[0, 1, 4, 5, 6]),
        (7, 3, 5, true, &[0, 2, 3, 5, 6]),
        (7, 3, 7, false, &[0, 1, 2, 3, 4, 5, 6]),
        (7, 3, 7, true, &[0, 1, 2, 3, 4, 5, 6]),
        (7, 32, 1, false, &[1]),
        (7, 32, 1, true, &[2]),
        (7, 32, 3, false, &[1, 4, 5]),
        (7, 32, 3, true, &[0, 2, 3]),
        (7, 32, 5, false, &[0, 1, 4, 5, 6]),
        (7, 32, 5, true, &[0, 2, 3, 5, 6]),
        (7, 32, 7, false, &[0, 1, 2, 3, 4, 5, 6]),
        (7, 32, 7, true, &[0, 1, 2, 3, 4, 5, 6]),
        (40, 1, 1, false, &[8]),
        (40, 1, 1, true, &[2]),
        (40, 1, 3, false, &[8, 9, 12]),
        (40, 1, 3, true, &[2, 7, 19]),
        (40, 1, 5, false, &[8, 9, 12, 27, 28]),
        (40, 1, 5, true, &[2, 7, 19, 20, 22]),
        (40, 1, 7, false, &[8, 9, 12, 27, 28, 29, 30]),
        (40, 1, 7, true, &[2, 7, 19, 20, 22, 26, 38]),
        (40, 3, 1, false, &[8]),
        (40, 3, 1, true, &[2]),
        (40, 3, 3, false, &[8, 9, 12]),
        (40, 3, 3, true, &[2, 7, 19]),
        (40, 3, 5, false, &[8, 9, 12, 27, 28]),
        (40, 3, 5, true, &[2, 7, 19, 20, 22]),
        (40, 3, 7, false, &[8, 9, 12, 27, 28, 29, 30]),
        (40, 3, 7, true, &[2, 7, 19, 20, 22, 26, 38]),
        (40, 32, 1, false, &[12]),
        (40, 32, 1, true, &[19]),
        (40, 32, 3, false, &[12, 29, 30]),
        (40, 32, 3, true, &[2, 19, 20]),
        (40, 32, 5, false, &[9, 12, 28, 29, 30]),
        (40, 32, 5, true, &[2, 7, 19, 20, 22]),
        (40, 32, 7, false, &[8, 9, 12, 27, 28, 29, 30]),
        (40, 32, 7, true, &[2, 7, 19, 20, 22, 26, 38]),
        (100, 1, 1, false, &[2]),
        (100, 1, 1, true, &[8]),
        (100, 1, 3, false, &[2, 12, 28]),
        (100, 1, 3, true, &[8, 19, 25]),
        (100, 1, 5, false, &[2, 12, 28, 33, 34]),
        (100, 1, 5, true, &[8, 19, 25, 66, 73]),
        (100, 1, 7, false, &[2, 12, 28, 33, 34, 37, 46]),
        (100, 1, 7, true, &[8, 19, 25, 66, 73, 96, 98]),
        (100, 3, 1, false, &[2]),
        (100, 3, 1, true, &[8]),
        (100, 3, 3, false, &[2, 12, 28]),
        (100, 3, 3, true, &[8, 19, 25]),
        (100, 3, 5, false, &[2, 12, 28, 33, 34]),
        (100, 3, 5, true, &[8, 19, 25, 66, 73]),
        (100, 3, 7, false, &[2, 12, 28, 33, 34, 37, 46]),
        (100, 3, 7, true, &[8, 19, 25, 66, 73, 96, 98]),
        (100, 32, 1, false, &[2]),
        (100, 32, 1, true, &[19]),
        (100, 32, 3, false, &[2, 12, 28]),
        (100, 32, 3, true, &[8, 19, 25]),
        (100, 32, 5, false, &[2, 12, 28, 33, 34]),
        (100, 32, 5, true, &[8, 19, 25, 66, 73]),
        (100, 32, 7, false, &[2, 12, 28, 33, 34, 37, 46]),
        (100, 32, 7, true, &[8, 19, 25, 66, 73, 96, 98]),
    ];

    #[test]
    fn the_heap_retains_the_rows_gos_heap_retains() {
        // The Go probe drew every row set from ONE running generator, in this
        // order, so the row sets are rebuilt the same way rather than
        // re-seeded per case.
        let mut seed = 0xabcd_1234_u64;
        let mut inputs: Vec<(usize, Vec<Vec<Option<i64>>>)> = Vec::new();
        for n_rows in [1_usize, 3, 7, 40, 100] {
            let rows: Vec<Vec<Option<i64>>> = (0..n_rows)
                .map(|i| {
                    let v = lcg(&mut seed) % 7;
                    let key = if v == 0 { None } else { Some((v % 5) as i64) };
                    // Column 1 is the row's input index, so the emitted rows
                    // name exactly which inputs survived.
                    vec![key, Some(i as i64)]
                })
                .collect();
            inputs.push((n_rows, rows));
        }
        for &(n_rows, batch, total, desc, want) in GO_HEAP_SURVIVORS {
            let rows = &inputs
                .iter()
                .find(|(n, _)| *n == n_rows)
                .expect("every fixture row count is generated above")
                .1;
            let mut exec = topn_over(
                rows,
                2,
                batch,
                &[(0, desc)],
                0,
                total,
                StatementMemory::default(),
            );
            let mut got: Vec<i64> = drain(&mut exec)
                .into_iter()
                .map(|r| r[1].expect("the payload column is never NULL"))
                .collect();
            got.sort_unstable();
            assert_eq!(
                got, want,
                "n_rows={n_rows} batch={batch} total={total} desc={desc}"
            );
        }
    }
}

/// The TopN SPILL tests: an over-quota `ORDER BY ... LIMIT` must answer
/// exactly what the same TopN answers with room to spare, IN THE SAME ORDER.
///
/// The oracle is the dual run the aggregation's and the join's spill tests
/// use, plus the independent `Sort` + `Limit` pair the in-memory tests already
/// check against -- so a spilled TopN is pinned to a separately written
/// implementation, not only to itself.
#[cfg(test)]
mod spill_tests {
    use super::tests::{by, drain, schema_of, source};
    use super::*;
    use tidb_vardef::OomAction;
    use crate::test_temp_storage::{scratch_dir as scratch_temp_dir, storage as test_storage};
    use tidb_exprctx::NoColumns;
    use tidb_sqlkiller::KillSignal;

    fn topn(
        rows: &[Vec<Option<i64>>],
        items: &[(usize, bool)],
        offset: u64,
        count: u64,
        memory: StatementMemory,
    ) -> TopNExec<NoColumns> {
        TopNExec::new(
            ExecutorMeta::new(schema_of(2), 1, 4, 32),
            by(items),
            source(rows, 2, 32),
            NoColumns,
            offset,
            count,
            memory,
        )
    }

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

    /// Keys drawn from a domain SMALLER than the input, so ties straddle the
    /// `count` boundary, and shuffled by a stride so consecutive runs cover
    /// OVERLAPPING ranges -- which is what makes the multi-way merge load
    /// bearing rather than a concatenation.
    fn shuffled_rows(n: i64) -> Vec<Vec<Option<i64>>> {
        (0..n)
            .map(|i| vec![Some((i * 7919) % (n / 4)), Some(i)])
            .collect()
    }

    /// A quota this TopN's store cannot stay inside, but large enough that the
    /// operator's own bytes clear `hasEnoughDataToSpill`'s fifth.
    fn tight(dir: &std::path::Path) -> StatementMemory {
        StatementMemory::new(1 << 14, OomAction::Cancel, 42).with_spill_storage(test_storage(dir))
    }

    /// Go source of truth: `TestGenerateTopNResultsWhenSpillOnlyOnce` in
    /// `pkg/executor/sortexec/topn_spill_test.go`.
    ///
    /// Go has a shortcut for one spilled run while Rust deliberately sends
    /// one and many runs through the same merger. Exercise that one-run path
    /// with both one and several on-disk chunks, including every offset
    /// boundary Go pins.
    #[test]
    fn test_generate_topn_results_when_spill_only_once() {
        let dir = scratch_temp_dir("topn-single-run");
        let cases = [
            (64_i64, 0_u64),
            (64, 49),
            (64, 63),
            (64, 64),
            (202, 0),
            (202, 49),
            (202, 138),
            (202, 201),
            (202, 202),
        ];

        for (total, offset) in cases {
            let rows: Vec<Vec<Option<i64>>> = (0..total).map(|i| vec![Some(i), Some(i)]).collect();
            let count = u64::try_from(total).unwrap() - offset;
            let memory = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
                .with_spill_storage(test_storage(&dir));
            let mut exec = topn(&rows, &[(0, false)], offset, count, memory);
            exec.set_spill_chunk_size_for_test(64);
            exec.open().unwrap();

            assert!(
                exec.run_one_segment().unwrap(),
                "the manually spilled segment must consume all {total} rows"
            );
            exec.spill_heap().unwrap();
            assert_eq!(
                exec.num_spilled_runs(),
                1,
                "total={total} offset={offset} must exercise exactly one run"
            );
            exec.fetched = true;

            let mut got = Vec::new();
            loop {
                let mut req = exec.new_chunk();
                exec.next(&mut req).unwrap();
                if req.num_rows() == 0 {
                    break;
                }
                for row in 0..req.num_rows() {
                    got.push(req.get_row(row).get_int64(0));
                }
            }
            assert_eq!(got, (offset as i64..total).collect::<Vec<_>>());

            exec.close().unwrap();
            assert!(
                spill_files_in(&dir).is_empty(),
                "total={total} offset={offset} leaked its single run"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// THE TOPN SPILL TEST.
    #[test]
    fn an_over_quota_topn_returns_exactly_what_the_unspilled_one_returns() {
        let dir = scratch_temp_dir("topnexec");

        let rows = shuffled_rows(4096);
        let items = [(0, false), (1, false)];

        // The reference: a quota this TopN fits inside.
        let mut reference = topn(&rows, &items, 0, 300, StatementMemory::default());
        let expected = drain(&mut reference);
        assert_eq!(expected.len(), 300);
        assert_eq!(
            reference.num_spilled_runs(),
            0,
            "the reference must not spill"
        );

        let mut exec = topn(&rows, &items, 0, 300, tight(&dir));
        exec.set_spill_chunk_size_for_test(64);
        exec.open().unwrap();
        let mut got = Vec::new();
        let mut saw_spill_file = false;
        let mut req = exec.new_chunk();
        let required_rows = [1_usize, 5, 3, 10, 32];
        let mut request = 0;
        loop {
            let wanted = required_rows[request % required_rows.len()];
            req.set_required_rows(wanted as isize, exec.max_chunk_size());
            exec.next(&mut req).expect("a spilling TopN must not fail");
            assert_eq!(req.num_rows(), wanted.min(expected.len() - got.len()));
            if req.num_rows() == 0 {
                break;
            }
            saw_spill_file |= !spill_files_in(&dir).is_empty();
            for r in 0..req.num_rows() {
                let row = req.get_row(r);
                got.push(vec![Some(row.get_int64(0)), Some(row.get_int64(1))]);
            }
            request += 1;
        }

        assert!(
            exec.num_spilled_runs() > 1,
            "a spilling TopN must produce more than one run to merge, got {}",
            exec.num_spilled_runs()
        );
        assert!(saw_spill_file, "no spill file existed while the TopN ran");
        assert!(exec.bytes_in_disk() > 0, "the disk tracker counted nothing");
        assert_eq!(got, expected, "a spilled TopN changed its answer");
        exec.close().unwrap();
        assert!(
            spill_files_in(&dir).is_empty(),
            "close must remove every spill file"
        );
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `executeTopNWhenSpillTriggered`: once the first heap spills, child
    /// chunks are shared by `TopNExec.Concurrency` workers and their sorted
    /// heaps join the same multi-way merge.
    #[test]
    fn spilled_topn_uses_parallel_workers_and_preserves_the_answer() {
        let dir = scratch_temp_dir("topn-parallel-workers");
        let rows = shuffled_rows(4096);
        let items = [(0, false), (1, false)];

        let mut reference = topn(&rows, &items, 37, 300, StatementMemory::default());
        let expected = drain(&mut reference);

        // Go workers may outnumber runnable CPU threads. Waiting for input
        // must not occupy the pool and prevent later workers from starting.
        let concurrency = std::thread::available_parallelism().map_or(4, usize::from) + 1;
        // One worker uses the same post-spill lifecycle as multiple workers.
        for concurrency in [1, concurrency] {
            let mut exec = topn(&rows, &items, 37, 300, tight(&dir)).with_parallelism(concurrency);
            exec.set_spill_chunk_size_for_test(64);
            let got = drain(&mut exec);

            assert_eq!(got, expected);
            assert!(
                exec.num_spilled_runs() > 1,
                "the worker runs must be merged"
            );
            assert!(
                exec.parallel_worker_chunks()
                    .iter()
                    .filter(|&&chunks| chunks > 0)
                    .count()
                    >= concurrency.min(2),
                "post-spill input was not distributed: {:?}",
                exec.parallel_worker_chunks()
            );
            assert!(spill_files_in(&dir).is_empty(), "close leaked worker runs");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parallel_spill_preserves_rows_without_payload_columns() {
        // Go spillHeap copies complete rows without assuming a payload type
        // or a column at index zero. Virtual rows still count as input rows.
        let dir = scratch_temp_dir("topn-virtual-worker-spill");
        let memory = StatementMemory::default().with_spill_storage(test_storage(&dir));
        let mut heap = TopNChunkHeap::new();
        heap.init(Vec::new(), Vec::new(), 4, 4, 3, 0);
        let mut input = Chunk::new(&[], 4, 4);
        input.set_num_virtual_rows(3);
        heap.add_chunk(input);
        let disk_tracker = tidb_disk::new_tracker(0, -1);
        let mut runs = Vec::new();
        spill_parallel_worker_heap(
            &mut heap,
            &[],
            2,
            &disk_tracker,
            &memory,
            memory.session_tracker(),
            &mut 0,
            &mut runs,
        )
        .unwrap();
        assert!(heap.is_empty());
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].num_rows(), 3);
        runs[0].close();
        assert!(spill_files_in(&dir).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go's `fetchChunksFromChild` checks the shared spill flag after each
    /// dispatched chunk and `topNSpillHelper.spill` drains every worker heap
    /// before fetching more input. A trigger that arrives during the
    /// post-spill phase therefore creates an intermediate run, not only the
    /// one final run per worker. This regression records the fail-before
    /// evidence for that seam and guards the worker-round contract.
    #[test]
    fn parallel_topn_re_spills_worker_heaps_after_shared_trigger() {
        let dir = scratch_temp_dir("topn-parallel-repeat-spill");
        let rows = shuffled_rows(256);
        let memory = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = topn(&rows, &[(0, false)], 0, 32, memory).with_parallelism(2);
        exec.set_spill_chunk_size_for_test(8);
        exec.open().unwrap();

        // Simulate a shared session-quota trigger before the first worker
        // batch. Go responds by spilling both worker heaps, then continues
        // and spills their final heaps at EOF as a second round.
        exec.need_spill.store(true, SeqCst);
        exec.fetch_parallel_remainder().unwrap();

        assert!(
            exec.num_spilled_runs() > 2,
            "a repeated worker spill must create an intermediate run per worker; got {}",
            exec.num_spilled_runs()
        );
        exec.close().unwrap();
        assert!(spill_files_in(&dir).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The OFFSET path through the merge: Go counts every merged row against
    /// both `offset` and `offset + count`, so the rows dropped before the
    /// offset are the merged ones, not each run's own first rows.
    #[test]
    fn a_spilled_topn_with_an_offset_drops_the_same_rows() {
        let dir = scratch_temp_dir("topnoffset");

        let rows = shuffled_rows(4096);
        let items = [(0, false), (1, false)];
        let mut reference = topn(&rows, &items, 137, 200, StatementMemory::default());
        let expected = drain(&mut reference);
        assert_eq!(expected.len(), 200);

        let mut exec = topn(&rows, &items, 137, 200, tight(&dir));
        exec.set_spill_chunk_size_for_test(64);
        let got = drain(&mut exec);
        assert!(exec.num_spilled_runs() > 1, "this test needs a merge");
        assert_eq!(got, expected);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A DESCENDING spilled TopN, so the merge's direction is exercised both
    /// ways rather than only the one the ascending test pins.
    #[test]
    fn a_spilled_descending_topn_returns_the_same_rows() {
        let dir = scratch_temp_dir("topndesc");

        let rows = shuffled_rows(4096);
        let items = [(0, true), (1, true)];
        let mut reference = topn(&rows, &items, 0, 250, StatementMemory::default());
        let expected = drain(&mut reference);

        let mut exec = topn(&rows, &items, 0, 250, tight(&dir));
        exec.set_spill_chunk_size_for_test(64);
        let got = drain(&mut exec);
        assert!(exec.num_spilled_runs() > 1, "this test needs a merge");
        assert_eq!(got, expected);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The gate: with `tidb_enable_tmp_storage_on_oom` OFF the same TopN under
    /// the same quota raises 8175 and writes no file.
    #[test]
    fn the_same_topn_raises_8175_when_tmp_storage_is_disabled() {
        let dir = scratch_temp_dir("topngate");

        let rows = shuffled_rows(4096);
        let mut exec = topn(
            &rows,
            &[(0, false), (1, false)],
            0,
            300,
            tight(&dir).with_tmp_storage_on_oom(false),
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

    /// Go's STAGE-1 spill (`loadChunksUntilTotalLimit`'s `isSpillNeeded`
    /// break, which Go asserts through `isSpillTriggeredInStage1ForTest`): a
    /// `LIMIT` larger than the input means the load loop never reaches
    /// `totalLimit`, so it is the LOAD that has to notice the quota.
    ///
    /// Without that break the load runs to the end of the input and the TopN
    /// holds every row at once -- one run instead of several, and a peak this
    /// quota was supposed to bound. The answer is the same either way, which
    /// is exactly why the RUN COUNT is what this test asserts.
    #[test]
    fn a_limit_larger_than_the_input_still_spills_while_loading() {
        let dir = scratch_temp_dir("topnstage1");

        let rows = shuffled_rows(4096);
        let items = [(0, false), (1, false)];
        // Larger than the input: `loadChunksUntilTotalLimit` can never fill.
        let count = 8192;
        let mut reference = topn(&rows, &items, 0, count, StatementMemory::default());
        let expected = drain(&mut reference);
        assert_eq!(expected.len(), rows.len());
        assert_eq!(reference.num_spilled_runs(), 0);

        let mut exec = topn(&rows, &items, 0, count, tight(&dir));
        exec.set_spill_chunk_size_for_test(64);
        let got = drain(&mut exec);
        assert!(
            exec.num_spilled_runs() > 1,
            "the load loop did not stop on the spill flag: {} run(s)",
            exec.num_spilled_runs()
        );
        assert_eq!(got, expected);
        drop(exec);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go polls `isSpillNeeded` every ten rows while emitting an otherwise
    /// in-memory heap. A trigger raised by another executor must spill only
    /// the rows that have not already been emitted, then continue through the
    /// run without replaying earlier output.
    #[test]
    fn topn_spills_remaining_rows_when_triggered_during_output() {
        let dir = scratch_temp_dir("topn-output-trigger");
        let rows = (0..64).map(|i| vec![Some(i), Some(i)]).collect::<Vec<_>>();
        let memory = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = topn(&rows, &[(0, false)], 3, 61, memory);
        exec.set_spill_chunk_size_for_test(8);
        exec.open().unwrap();

        let mut req = exec.new_chunk();
        req.set_required_rows(5, exec.max_chunk_size());
        exec.next(&mut req).unwrap();
        assert_eq!(
            (0..req.num_rows())
                .map(|row| req.get_row(row).get_int64(0))
                .collect::<Vec<_>>(),
            (3..8).collect::<Vec<_>>(),
        );

        // Simulate another executor crossing the session quota while this
        // TopN is emitting. Go's result goroutine observes this on its next
        // ten-row poll; the Rust path must make the same transition.
        exec.need_spill.store(true, SeqCst);
        req.set_required_rows(20, exec.max_chunk_size());
        exec.next(&mut req).unwrap();
        assert_eq!(
            (0..req.num_rows())
                .map(|row| req.get_row(row).get_int64(0))
                .collect::<Vec<_>>(),
            (8..28).collect::<Vec<_>>(),
        );
        assert_eq!(exec.num_spilled_runs(), 1);

        let mut output = (0..req.num_rows())
            .map(|row| req.get_row(row).get_int64(0))
            .collect::<Vec<_>>();
        loop {
            req.set_required_rows(32, exec.max_chunk_size());
            exec.next(&mut req).unwrap();
            if req.num_rows() == 0 {
                break;
            }
            output.extend((0..req.num_rows()).map(|row| req.get_row(row).get_int64(0)));
        }
        assert_eq!(output, (8..64).collect::<Vec<_>>());
        exec.close().unwrap();
        assert!(spill_files_in(&dir).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go's `executeRankTopN` emits from memory and never looks at the spill
    /// flag: the heap also holds the rows past the limit that tie with it, so
    /// writing it out would return them.
    #[test]
    fn rank_topn_emits_only_its_limit_when_a_spill_is_requested() {
        let dir = scratch_temp_dir("topn-rank-output-trigger");
        // Rows 24..64 share the prefix of the limit's last row.
        let rows = (0..64).map(|i| vec![Some(i.min(24)), Some(i)]).collect::<Vec<_>>();
        let memory = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = topn(&rows, &[(0, false)], 0, 30, memory).with_rank_prefix(0, -1, FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        exec.set_spill_chunk_size_for_test(8);
        exec.open().unwrap();
        let mut output = Vec::new();
        let mut req = exec.new_chunk();
        loop {
            req.set_required_rows(5, exec.max_chunk_size());
            exec.next(&mut req).unwrap();
            if req.num_rows() == 0 {
                break;
            }
            output.extend((0..req.num_rows()).map(|row| req.get_row(row).get_int64(0)));
            exec.need_spill.store(true, SeqCst);
        }
        assert_eq!(output, (0..30).map(|i: i64| i.min(24)).collect::<Vec<_>>());
        assert_eq!(exec.num_spilled_runs(), 0);
        exec.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `TestKillSignalInTopN` (`topn_spill_test.go` through the exported
    /// helper in `topn_chunk_heap.go`): `topNSpillHelper.spillHeap` polls
    /// `SQLKiller.HandleSignal` every 100 retained rows while serializing a
    /// run, so a kill raised after the heap was filled aborts the write with
    /// the interruption and leaves no partial spill file behind.
    #[test]
    fn test_kill_signal_in_topn() {
        let dir = scratch_temp_dir("topn-spill-kill");
        let rows = shuffled_rows(256);
        let memory = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
            .with_spill_storage(test_storage(&dir));
        let mut exec = topn(&rows, &[(0, false)], 0, 128, memory);
        exec.set_spill_chunk_size_for_test(16);
        exec.open().unwrap();
        assert!(exec.run_one_segment().unwrap());

        exec.memory
            .sql_killer()
            .send_kill_signal(KillSignal::QueryInterrupted);
        let result = exec.spill_heap();
        assert!(
            matches!(result, Err(ExecError::Killed(_))),
            "a killed spill must return an executor cancellation error: {result:?}"
        );

        exec.close().unwrap();
        assert!(
            spill_files_in(&dir).is_empty(),
            "a cancelled spill must remove its partial run"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The budget must come back: a spilled run holds no statement memory, and
    /// `close` releases what the last segment's heap still held.
    #[test]
    fn a_spilled_topn_returns_every_byte_on_close() {
        let dir = scratch_temp_dir("topnbudget");

        let memory = tight(&dir);
        let mut exec = topn(
            &shuffled_rows(4096),
            &[(0, false), (1, false)],
            0,
            300,
            memory.clone(),
        );
        exec.set_spill_chunk_size_for_test(64);
        let _ = drain(&mut exec);
        assert!(exec.num_spilled_runs() > 0, "this test needs a spill");
        assert_eq!(memory.bytes_consumed(), 0);
        drop(exec);
        drop(memory);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `executeTopNInFailpoint`: drain until the end or the first error,
    /// then close; an injected failure surfaces as an error, never a panic
    /// out of `Next`, and `Close` always succeeds.
    fn execute_top_n_in_failpoint(exec: &mut TopNExec<NoColumns>) {
        exec.open().unwrap();
        loop {
            let mut req = exec.new_chunk();
            match exec.next(&mut req) {
                Ok(()) if req.num_rows() == 0 => break,
                Ok(()) => {}
                Err(error) => {
                    let message = format!("{error:?}");
                    assert!(
                        message.contains("panic is triggered by random fail")
                            || message.contains("random error is triggered"),
                        "{message}"
                    );
                    break;
                }
            }
        }
        exec.close().unwrap();
    }

    /// Go `TestTopNSpillDiskFailpoint`: random TopN panics and spill-file
    /// read errors, in memory and while spilling, leave no file behind.
    #[test]
    fn test_top_n_spill_disk_failpoint() {
        let dir = scratch_temp_dir("TestTopNSpillDiskFailpoint");
        let _random = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/sortexec/TopNRandomFail",
            "return(true)",
        );
        let _disk = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/chunk/ChunkInDiskError",
            "return(true)",
        );
        // Go `totalRowNum`.
        let total = 10000_i64;
        let rows = shuffled_rows(total);
        let offset = u64::try_from(total / 10).unwrap();
        let count = u64::try_from(total / 3).unwrap();
        for _ in 0..10 {
            let roomy = StatementMemory::new(1 << 30, OomAction::Cancel, 42)
                .with_spill_storage(test_storage(&dir));
            execute_top_n_in_failpoint(&mut topn(
                &rows,
                &[(0, false), (1, false)],
                0,
                count,
                roomy.clone(),
            ));
            execute_top_n_in_failpoint(&mut topn(
                &rows,
                &[(0, false), (1, false)],
                offset,
                count,
                roomy,
            ));
            execute_top_n_in_failpoint(&mut topn(
                &rows,
                &[(0, false), (1, false)],
                0,
                count,
                tight(&dir),
            ));
            execute_top_n_in_failpoint(&mut topn(
                &rows,
                &[(0, false), (1, false)],
                offset,
                count,
                tight(&dir),
            ));
        }
        assert!(spill_files_in(&dir).is_empty(), "util.CheckNoLeakFiles");
    }
}

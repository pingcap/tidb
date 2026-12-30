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

//! Go `pkg/executor/join/index_lookup_join.go`: `IndexLookUpJoin`.
//!
//! An outer worker reads the outer child into tasks (`buildTask`) and hands
//! each to the inner workers and, in order, to the result channel; an inner
//! worker builds the task's lookup contents, reads the inner rows they reach
//! and builds the task's lookup map (`handleTask`); `Next` takes the tasks in
//! order and joins each outer row with the inner rows its encoded key finds
//! through the [`Joiner`].

use tidb_gocontext::GoContext as _;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{Iterator4RowPtr, LendingIterator};
use tidb_chunk::list::{List, RowPtr};
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource;
use tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController;
use tidb_executor_internal_exec::fast_bytes_map::FastBytesMap;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::goroutine::GoHandle;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

use crate::index_lookup::{IndexJoinProbes, IndexJoinReaderBuilder, LookupProbeBound};
use crate::join_stats::IndexLookUpJoinRuntimeStats;
use crate::joiner::{Joiner, NAAJType};

/// The hash keys of one side: Go `HashCols` and `HashTypes`.
#[derive(Clone, Default)]
pub struct HashKeys {
    /// The key columns in the side's row.
    pub cols: Vec<usize>,
    /// The type each key column is hashed as.
    pub types: Vec<FieldType>,
}

/// Go `OuterCtx`.
pub struct OuterCtx {
    /// Go `RowTypes`.
    pub row_types: Vec<FieldType>,
    /// Go `HashCols` and `HashTypes`.
    pub hash: HashKeys,
    /// Go `Filter`: a row failing it looks nothing up (`outerMatch`), so the
    /// join treats it as unmatched.
    pub filter: Vec<Expression>,
}

/// Go `InnerCtx`.
pub struct InnerCtx {
    /// Go `ReaderBuilder`: builds the lookup side for each task.
    pub reader_builder: Arc<dyn IndexJoinReaderBuilder>,
    /// Go `RowTypes`: the inner child's, a string one without a length
    /// ("otherwise there would be truncate error", issue 21232).
    pub row_types: Vec<FieldType>,
    /// Go `HashCols` and `HashTypes`.
    pub hash: HashKeys,
    /// Go `HashIsNullEQ`: which hash keys are compared by `<=>`.
    pub hash_is_null_eq: Vec<bool>,
    /// Go `KeyCols`: the hash keys that decide the ranges read. Not all of
    /// them: a join whose index covers only the first of two keys looks up by
    /// one and matches on both.
    pub key_cols: Vec<usize>,
    /// Go `ColLens` of each of `key_cols`: the length a prefix index cuts it
    /// to, or `UnspecifiedLength`.
    pub col_lens: Vec<i64>,
    /// Go `LastColHelper`: the comparisons on the column after the key ones,
    /// evaluated over each outer row.
    pub last_col_helper: Vec<LookupProbeBound>,
}

impl InnerCtx {
    /// Go `hasNullInJoinKey`: whether a `=` key of the row is NULL. `hash` is
    /// this side's keys or the outer side's.
    pub(crate) fn has_null_in_join_key(&self, hash: &HashKeys, row: Row<'_>) -> bool {
        hash.cols.iter().zip(&self.hash_is_null_eq).any(|(col, null_eq)| !null_eq && row.is_null(*col))
    }
}

/// What [`IndexLookUpJoin::new`] takes from the physical join.
pub struct IndexLookUpJoinBuild<C: Columns> {
    /// The join's executor metadata.
    pub meta: ExecutorMeta,
    /// The outer child.
    pub outer: Box<dyn Executor>,
    /// Go `OuterCtx`.
    pub outer_ctx: OuterCtx,
    /// Go `InnerCtx`.
    pub inner_ctx: InnerCtx,
    /// Go `joiner`: emits the joined rows.
    pub joiner: Box<dyn Joiner>,
    /// Whether unmatched outer rows are kept.
    pub is_outer_join: bool,
    /// The statement's evaluation context.
    pub ctx: C,
    /// The statement's memory.
    pub memory: StatementMemory,
    /// Whether filters evaluate column-wise.
    pub vectorized: bool,
    /// Go `IndexLookupJoinConcurrency()`.
    pub concurrency: usize,
    /// Go `SessionVars.IndexJoinBatchSize`.
    pub max_batch_size: usize,
    /// Go `IndexRanges`, of which every inner worker keeps a copy.
    pub index_ranges: Vec<tidb_ranger::types::Range>,
    /// Where the join's runtime stats go, with its plan id.
    pub runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
    /// Go `AdaptiveLimitEligible`: `GetChildReqProps(outer).NeedKeepOrder()`.
    pub adaptive_limit_eligible: bool,
}

/// The pieces both index lookup joins build from an [`IndexLookUpJoinBuild`].
pub(crate) struct IndexLookUpJoinParts<C: Columns> {
    pub(crate) meta: ExecutorMeta,
    pub(crate) outer: Box<dyn Executor>,
    pub(crate) shared: Arc<IndexTaskShared<C>>,
    pub(crate) joiner: Box<dyn Joiner>,
    pub(crate) is_outer_join: bool,
    pub(crate) concurrency: usize,
    pub(crate) max_batch_size: usize,
    pub(crate) worker_ranges_bytes: i64,
    pub(crate) runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
    pub(crate) stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
}

impl<C: Columns + Clone + Send + Sync + 'static> IndexLookUpJoinParts<C> {
    /// `build_lookup_map`: see [`IndexTaskShared::build_lookup_map`].
    pub(crate) fn new(build: IndexLookUpJoinBuild<C>, build_lookup_map: bool) -> Self {
        let IndexLookUpJoinBuild {
            meta,
            outer,
            outer_ctx,
            inner_ctx,
            joiner,
            is_outer_join,
            ctx,
            memory,
            vectorized,
            concurrency,
            max_batch_size,
            index_ranges,
            runtime_stats,
            adaptive_limit_eligible: _,
        } = build;
        let concurrency = concurrency.max(1);
        let tracker = memory.operator_tracker(meta.id());
        let stats = runtime_stats.as_ref().map(|_| Arc::new(IndexLookUpJoinRuntimeStats::new(concurrency)));
        let shared = Arc::new(IndexTaskShared {
            build_lookup_map,
            vectorized,
            outer_ctx,
            inner_ctx,
            ctx,
            init_cap: meta.init_cap(),
            max_chunk_size: meta.max_chunk_size(),
            tracker,
            memory,
            stats: stats.clone(),
        });
        let worker_ranges_bytes = index_ranges
            .first()
            .map_or(0, |range| 2 * tidb_datatype::estimated_mem_usage(&range.low_val, index_ranges.len()));
        Self {
            meta,
            outer,
            shared,
            joiner,
            is_outer_join,
            concurrency,
            max_batch_size: max_batch_size.max(1),
            worker_ranges_bytes,
            runtime_stats,
            stats,
        }
    }
}

/// What the workers of either index lookup join share.
pub(crate) struct IndexTaskShared<C: Columns> {
    /// Whether a task builds the inner rows' lookup map (`IndexLookUpJoin`);
    /// Go's `IndexNestedLoopHashJoin` hashes the outer rows instead.
    pub(crate) build_lookup_map: bool,
    /// Go `SessionVars.EnableVectorizedExpression`, for the outer filter.
    pub(crate) vectorized: bool,
    pub(crate) outer_ctx: OuterCtx,
    pub(crate) inner_ctx: InnerCtx,
    pub(crate) ctx: C,
    pub(crate) init_cap: usize,
    pub(crate) max_chunk_size: usize,
    pub(crate) tracker: Arc<Tracker>,
    pub(crate) memory: StatementMemory,
    /// Go `innerWorker.stats`.
    pub(crate) stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
}

/// Go `lookUpJoinTask` as the outer worker builds it.
pub(crate) struct OuterResult {
    /// Go `outerResult`.
    pub(crate) rows: List,
    /// Go `outerMatch`: per outer chunk, whether each row passes the join's
    /// outer filter; empty without one.
    outer_match: Vec<Vec<bool>>,
    /// Go `encodedLookUpKeys`: per outer chunk, each row's `codec.EncodeKey`
    /// of its converted hash key, NULL for a row that looks nothing up.
    encoded_look_up_keys: Vec<Chunk>,
    /// The task's charge for `encoded_look_up_keys`.
    encoded_look_up_keys_charge: Option<TrackerCharge>,
}

impl OuterResult {
    fn new(types: &[FieldType], init_cap: usize, max_chunk_size: usize) -> Self {
        Self {
            rows: List::new(types, init_cap, max_chunk_size),
            outer_match: Vec::new(),
            encoded_look_up_keys: Vec::new(),
            encoded_look_up_keys_charge: None,
        }
    }

    /// Whether a row passes the outer filter.
    pub(crate) fn outer_matched(&self, ptr: RowPtr) -> bool {
        self.outer_match.get(ptr.chk_idx as usize).is_none_or(|matched| matched[ptr.row_idx as usize])
    }

    /// Every row's place, in the order the child produced them.
    pub(crate) fn ptrs(&self) -> impl Iterator<Item = RowPtr> + '_ {
        (0..self.rows.num_chunks()).flat_map(|chk_idx| {
            (0..self.rows.num_rows_of_chunk(chk_idx))
                .map(move |row_idx| RowPtr::new(chk_idx as u32, row_idx as u32))
        })
    }

    /// What Go's `task.memTracker` holds for the rows: their chunks, and each
    /// `outerMatch` slice's capacity, one byte per row.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.rows.chunks().iter().map(Chunk::memory_usage).sum::<i64>()
            + self.outer_match.iter().map(|matched| matched.len() as i64).sum::<i64>()
    }
}

/// Go `lookUpJoinTask` once its inner worker has handled it.
struct LookUpJoinTask {
    outer: OuterResult,
    /// Go `task.memTracker`'s charge for `outerResult`, released when the
    /// task is consumed (`task.memTracker.Detach()`).
    _outer_charge: TrackerCharge,
    inner: InnerResult,
}

/// Go `task.doneCh`.
type TaskDone = Receiver<Result<LookUpJoinTask, ExecError>>;

/// What the outer worker hands an inner worker.
type InnerTask = (OuterResult, TrackerCharge, Sender<Result<LookUpJoinTask, ExecError>>);

/// Go `IndexLookUpJoin`.
pub struct IndexLookUpJoin<C: Columns + Clone + Send + Sync + 'static> {
    meta: ExecutorMeta,
    /// Go `Children(0)`, lent to the outer worker while it runs.
    outer_child: Option<Box<dyn Executor>>,
    outer_worker: Option<GoHandle<Box<dyn Executor>>>,
    inner_workers: Vec<GoHandle<()>>,
    shared: Arc<IndexTaskShared<C>>,
    /// Go `resultCh`.
    result_ch: Option<Receiver<TaskDone>>,
    task: Option<LookUpJoinTask>,
    /// Go `task.cursor`.
    cursor: RowPtr,
    /// Go `innerIter` over `task.matchedInners`: its rows and cursor.
    inner_iter: Option<(Vec<RowPtr>, usize)>,
    /// Go `task.hasMatch` / `task.hasNull` for the row at `cursor`.
    has_match: bool,
    has_null: bool,
    joiner: Box<dyn Joiner>,
    is_outer_join: bool,
    /// Go `requiredRows`, read by the outer worker of an outer join.
    required_rows: Arc<AtomicUsize>,
    /// Go `Finished`.
    finished: Arc<AtomicBool>,
    concurrency: usize,
    max_batch_size: usize,
    /// What each inner worker's copy of Go `IndexRanges` weighs.
    worker_ranges_bytes: i64,
    /// Go `StmtCtx.RuntimeStatsColl` and the plan the stats register on.
    runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
    stats: Option<Arc<IndexLookUpJoinRuntimeStats>>,
    prepared: bool,
    /// Go `AdaptiveLimitEligible`: the outer physical property must keep
    /// order. The executor builder uses it only as an adaptive LIMIT
    /// eligibility gate.
    adaptive_limit_eligible: bool,
    /// Go `AdaptiveLimitController`: bounds outer tasks and, for a double
    /// read, is shared with the outer IndexLookUp.
    adaptive_limit_controller: Option<Arc<AdaptiveLimitController>>,
    /// Go `cancelFunc` of the workers' context.
    worker_cancel: Option<tidb_gocontext::CancelFunc>,
}

impl<C: Columns + Clone + Send + Sync + 'static> IndexLookUpJoin<C> {
    /// Go `executorBuilder.buildIndexLookUpJoin`'s executor.
    #[must_use]
    pub fn new(build: IndexLookUpJoinBuild<C>) -> Self {
        let adaptive_limit_eligible = build.adaptive_limit_eligible;
        let parts = IndexLookUpJoinParts::new(build, true);
        Self {
            meta: parts.meta,
            outer_child: Some(parts.outer),
            outer_worker: None,
            inner_workers: Vec::new(),
            shared: parts.shared,
            result_ch: None,
            task: None,
            cursor: RowPtr::new(0, 0),
            inner_iter: None,
            has_match: false,
            has_null: false,
            joiner: parts.joiner,
            is_outer_join: parts.is_outer_join,
            required_rows: Arc::new(AtomicUsize::new(0)),
            finished: Arc::new(AtomicBool::new(false)),
            concurrency: parts.concurrency,
            max_batch_size: parts.max_batch_size,
            worker_ranges_bytes: parts.worker_ranges_bytes,
            runtime_stats: parts.runtime_stats,
            stats: parts.stats,
            prepared: false,
            adaptive_limit_eligible,
            adaptive_limit_controller: None,
            worker_cancel: None,
        }
    }

    /// Go `AdaptiveLimitEligible`.
    pub fn adaptive_limit_eligible(&self) -> bool {
        self.adaptive_limit_eligible
    }

    /// Go `IndexLookUpJoin.AdaptiveLimitController != nil`.
    pub fn has_adaptive_limit_controller(&self) -> bool {
        self.adaptive_limit_controller.is_some()
    }

    /// Go `AdaptiveLimitController`: caps the outer fetch for a parent LIMIT.
    pub fn set_adaptive_limit_controller(&mut self, controller: Arc<AdaptiveLimitController>) {
        self.adaptive_limit_controller = Some(controller);
    }

    /// Go `Children(0)`, before the workers borrow it.
    pub fn outer_child_mut(&mut self) -> Option<&mut Box<dyn Executor>> {
        self.outer_child.as_mut()
    }

    /// Whether the task at hand has an outer row left to join.
    fn has_outer_row(&self) -> bool {
        self.task.as_ref().is_some_and(|task| (self.cursor.chk_idx as usize) < task.outer.rows.num_chunks())
    }

    /// Go `IndexLookUpJoin.Next`'s body; `progress` is its
    /// `pendingConsumedRows` / `pendingOutputRows`.
    fn next_join(&mut self, req: &mut Chunk, progress: &mut (usize, usize)) -> Result<(), ExecError> {
        if !self.prepared {
            self.start_workers(req.required_rows())?;
            self.prepared = true;
        }
        if self.is_outer_join {
            self.required_rows.store(req.required_rows(), Ordering::SeqCst);
        }
        req.reset();
        let adaptive = self.adaptive_limit_controller.is_some();
        loop {
            if adaptive && self.task.is_some() && !self.has_outer_row() {
                self.flush_adaptive_progress(progress);
            }
            if !self.get_finished_task()? {
                return Ok(());
            }
            let output_rows_before_probe = req.num_rows();
            let probe_started = std::time::Instant::now();
            let Self {
                task,
                cursor,
                inner_iter,
                has_match,
                has_null,
                joiner,
                ..
            } = self;
            let task = task.as_ref().expect("a finished task");
            let at_end = |iter: &Option<(Vec<RowPtr>, usize)>| {
                iter.as_ref()
                    .is_none_or(|(rows, at)| *at == 0 || *at > rows.len())
            };
            if at_end(inner_iter) {
                // Go `lookUpMatchedInners`.
                let key = task.outer.encoded_look_up_keys[cursor.chk_idx as usize].get_row(cursor.row_idx as usize);
                let matched = (!key.is_null(0))
                    .then(|| task.inner.lookup_map.get(&*key.get_bytes(0)).cloned())
                    .flatten()
                    .unwrap_or_default();
                let start = usize::from(!matched.is_empty());
                *inner_iter = Some((matched, start));
            }
            let (rows, at) = inner_iter.take().expect("an inner iterator");
            let mut iter = LendingIterator::RowPtr(Iterator4RowPtr::resume(task.inner.rows.chunks(), rows, at));
            let outer_row = task.outer.rows.get_row(*cursor);
            if iter.current().is_some() {
                let (matched, is_null) =
                    joiner.try_to_match_inners(outer_row, &mut iter, req, NAAJType::Unknown)?;
                *has_match |= matched;
                *has_null |= is_null;
            }
            let exhausted = iter.current().is_none();
            let LendingIterator::RowPtr(iter) = iter else {
                unreachable!("built as a row-pointer iterator")
            };
            *inner_iter = Some(iter.into_parts());
            if exhausted {
                if !*has_match {
                    joiner.on_miss_match(*has_null, outer_row, req);
                }
                cursor.row_idx += 1;
                if cursor.row_idx as usize == task.outer.rows.num_rows_of_chunk(cursor.chk_idx as usize) {
                    *cursor = RowPtr::new(cursor.chk_idx + 1, 0);
                }
                if adaptive {
                    progress.0 += 1;
                }
                *has_match = false;
                *has_null = false;
            }
            if let Some(stats) = &self.stats {
                stats.record_probe(probe_started.elapsed());
            }
            if adaptive {
                progress.1 += req.num_rows() - output_rows_before_probe;
            }
            if req.is_full() {
                return Ok(());
            }
        }
    }

    /// Go `flushAdaptiveProgress`.
    fn flush_adaptive_progress(&self, progress: &mut (usize, usize)) {
        let Some(controller) = self.adaptive_limit_controller.as_deref() else {
            return;
        };
        if *progress == (0, 0) {
            return;
        }
        controller.observe_join_progress(progress.0, progress.1);
        *progress = (0, 0);
    }

    /// Go `startWorkers`: one outer worker and `concurrency` inner workers.
    fn start_workers(&mut self, init_batch_size: usize) -> Result<(), ExecError> {
        let concurrency = self.concurrency;
        let (result_tx, result_rx) = bounded::<TaskDone>(concurrency);
        let (inner_tx, inner_rx) = bounded::<InnerTask>(concurrency);
        self.result_ch = Some(result_rx);
        let mut child = self
            .outer_child
            .take()
            .ok_or_else(|| ExecError::internal("index lookup join has no outer child"))?;
        // Go `e.ctx, e.cancelFunc = context.WithCancel(ctx)`.
        let (worker_ctx, worker_cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        self.worker_cancel = Some(worker_cancel);
        let inner_ctx = worker_ctx.clone();
        let outer = OuterWorker {
            adaptive: self
                .adaptive_limit_controller
                .clone()
                .map(|controller| AdaptiveOuter { controller, ctx: worker_ctx, pending: None }),
            shared: Arc::clone(&self.shared),
            batch_size: init_batch_size.min(self.max_batch_size),
            max_batch_size: self.max_batch_size,
            is_outer_join: self.is_outer_join,
            required_rows: Arc::clone(&self.required_rows),
            finished: Arc::clone(&self.finished),
        };
        let span = tidb_tracing::current_span();
        self.outer_worker = Some(
            tidb_goruntime::goroutine::go(move || {
                    let _span = tidb_tracing::with_thread_span(span);
                    outer.run(child.as_mut(), &inner_tx, &result_tx);
                    child
                })
                .map_err(|error| ExecError::internal(format!("index lookup join outer worker: {error}")))?,
        );
        for _ in 0..concurrency {
            // Go `newInnerWorker`.
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/inlNewInnerPanic", |value| {
                if value.bool() {
                    panic!("test inlNewInnerPanic");
                }
            });
            // Go `newInnerWorker`: each worker's copy of the ranges is
            // charged to the statement for as long as the statement runs.
            self.shared
                .memory
                .stmt_tracker()
                .consume(self.worker_ranges_bytes)?;
            let inner_rx = inner_rx.clone();
            let shared = Arc::clone(&self.shared);
            let ctx = inner_ctx.clone();
            let finished = Arc::clone(&self.finished);
            let span = tidb_tracing::current_span();
            self.inner_workers.push(
                tidb_goruntime::goroutine::go(move || {
                        let _span = tidb_tracing::with_thread_span(span);
                        inner_worker_run(&shared, &finished, &ctx, &inner_rx);
                    })
                    .map_err(|error| ExecError::internal(format!("index lookup join inner worker: {error}")))?,
            );
        }
        Ok(())
    }

    /// Go `getFinishedTask`: the current task while it has outer rows left,
    /// else the next one in order once its inner worker is done.
    fn get_finished_task(&mut self) -> Result<bool, ExecError> {
        if self.has_outer_row() {
            return Ok(true);
        }
        // The previous task has been processed, so release its memory.
        self.task = None;
        let Some(result_ch) = &self.result_ch else {
            return Ok(false);
        };
        let Ok(done) = result_ch.recv() else {
            return Ok(false);
        };
        match done.recv() {
            Ok(Ok(task)) => {
                self.task = Some(task);
                self.cursor = RowPtr::new(0, 0);
                Ok(true)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(ExecError::internal(
                "the index lookup join inner worker stopped without a result",
            )),
        }
    }
}

/// Go `outerWorker`.
pub(crate) struct OuterWorker<C: Columns> {
    /// Go `lookup.AdaptiveLimitController` and `pendingOuterChunk`.
    pub(crate) adaptive: Option<AdaptiveOuter>,
    pub(crate) shared: Arc<IndexTaskShared<C>>,
    pub(crate) batch_size: usize,
    pub(crate) max_batch_size: usize,
    pub(crate) is_outer_join: bool,
    pub(crate) required_rows: Arc<AtomicUsize>,
    pub(crate) finished: Arc<AtomicBool>,
}

/// Go `outerWorker`'s adaptive LIMIT state: the controller it reserves outer
/// rows from, the worker context a blocked reservation listens on, and
/// `pendingOuterChunk` / `pendingOuterRow`.
pub(crate) struct AdaptiveOuter {
    controller: Arc<AdaptiveLimitController>,
    ctx: tidb_gocontext::Context,
    /// A chunk the child returned beyond the admitted window: its next row,
    /// and its charge (released when it drains or the worker exits).
    pending: Option<(Chunk, usize, TrackerCharge)>,
}

impl AdaptiveOuter {
    /// Go `appendPendingOuterRows`.
    fn append_pending_outer_rows(
        &mut self,
        outer_result: &mut List,
        row_types: &[FieldType],
        max_rows: usize,
        max_chunk_size: usize,
    ) {
        let Some((pending, pending_row, _)) = self.pending.as_mut() else {
            return;
        };
        let end = (*pending_row + max_rows).min(pending.num_rows());
        let mut part = Chunk::new(row_types, end - *pending_row, max_chunk_size);
        for row in *pending_row..end {
            part.append_row(pending.get_row(row));
        }
        *pending_row = end;
        if end == pending.num_rows() {
            // Go `releasePendingOuterChunk`.
            self.pending = None;
        }
        outer_result.add(part);
    }
}

impl<C: Columns> OuterWorker<C> {
    /// Go `outerWorker.run`: a recovered panic or a build error reaches the
    /// main thread as a failed task; closing both channels ends the workers.
    fn run(mut self, child: &mut dyn Executor, inner_ch: &Sender<InnerTask>, result_ch: &Sender<TaskDone>) {
        let outcome = catch_unwind(AssertUnwindSafe(|| self.run_tasks(child, inner_ch, result_ch)));
        let error = match outcome {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error,
            Err(panic) => {
                self.finished.store(true, Ordering::SeqCst);
                tidb_logutil::bg_logger().warn(
                    "outerWorker panicked",
                    &tidb_driver_error::panic_recovery::panic_fields("recover", &*panic),
                );
                // Go `util.GetRecoverError(r)`.
                tidb_driver_error::panic_recovery::get_recover_error(panic.as_ref())
            }
        };
        let (done_tx, done_rx) = bounded(1);
        let _ = done_tx.send(Err(error));
        let _ = result_ch.send(done_rx);
    }

    fn run_tasks(
        &mut self,
        child: &mut dyn Executor,
        inner_ch: &Sender<InnerTask>,
        result_ch: &Sender<TaskDone>,
    ) -> Result<(), ExecError> {
        loop {
            if self.finished.load(Ordering::SeqCst) {
                return Ok(());
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/TestIssue30211");
            let Some(outer) = self.build_task(child)? else {
                return Ok(());
            };
            // The kill Go's `task.memTracker` meets as the task grows.
            let charge = TrackerCharge::new(&self.shared.tracker, outer.memory_usage())?;
            let (done_tx, done_rx) = bounded(1);
            if inner_ch.send((outer, charge, done_tx)).is_err() || result_ch.send(done_rx).is_err() {
                return Ok(());
            }
        }
    }

    /// Go `increaseBatchSize`.
    fn increase_batch_size(&mut self) {
        if self.batch_size < self.max_batch_size {
            self.batch_size *= 2;
        }
        self.batch_size = self.batch_size.min(self.max_batch_size);
    }

    /// Go `outerWorker.buildTask`: the outer child fills chunks of a doubling
    /// capacity until the batch's rows are read or a chunk comes back empty;
    /// the outer filter then marks each chunk's `outerMatch`. `None` at the
    /// end of the outer child.
    pub(crate) fn build_task(&mut self, outer_child: &mut dyn Executor) -> Result<Option<OuterResult>, ExecError> {
        let mut reserved_rows = 0;
        let mut required_rows = if let Some(adaptive) = &self.adaptive {
            let (reserved, ok) = adaptive
                .controller
                .reserve_outer(&adaptive.ctx, self.max_batch_size)
                .map_err(|error| ExecError::internal(error.to_string()))?;
            if !ok {
                return Ok(None);
            }
            reserved_rows = reserved;
            reserved
        } else {
            self.increase_batch_size();
            self.batch_size
        };
        if self.is_outer_join {
            // An outer join reads its parent's required rows, which are 0
            // until the first `Next`.
            let parent_required = self.required_rows.load(Ordering::SeqCst);
            if parent_required != 0 {
                required_rows =
                    if self.adaptive.is_some() { required_rows.min(parent_required) } else { parent_required };
            }
        }
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
        let (init_cap, max_chunk_size) = (outer_child.init_cap(), outer_child.max_chunk_size());
        let mut task = OuterResult::new(&self.shared.outer_ctx.row_types, init_cap, max_chunk_size);
        let fetched = self.fetch_outer_rows(outer_child, &mut task.rows, required_rows);
        // Go: commit converts the reservation to the actual fetched row count
        // on every exit path, releasing unused capacity after EOF or an error.
        if let Some(adaptive) = &self.adaptive {
            adaptive.controller.commit_outer(reserved_rows, task.rows.len());
        }
        fetched?;
        if task.rows.len() == 0 {
            return Ok(None);
        }
        let filter = &self.shared.outer_ctx.filter;
        if !filter.is_empty() {
            for chk in task.rows.chunks() {
                let selected = Vec::with_capacity(chk.num_rows());
                let (ctx, vectorized) = (&self.shared.ctx, self.shared.vectorized);
                let matched = tidb_expr::evaluator::vectorized_filter(ctx, vectorized, filter, chk, selected)?;
                task.outer_match.push(matched);
            }
        }
        Ok(Some(task))
    }

    /// Go `buildTask`'s fetch loop. Under adaptive admission the window is
    /// strict: a chunk larger than the remaining task capacity is admitted as
    /// a prefix and its tail saved for later reservations.
    fn fetch_outer_rows(
        &mut self,
        outer_child: &mut dyn Executor,
        outer_result: &mut List,
        required_rows: usize,
    ) -> Result<(), ExecError> {
        let row_types = &self.shared.outer_ctx.row_types;
        let max_chunk_size = outer_child.max_chunk_size();
        let mut next_chunk_cap = match outer_child.init_cap() {
            0 => tidb_chunk::chunk::INITIAL_CAPACITY,
            init_cap => init_cap,
        };
        while outer_result.len() < required_rows {
            let fetch_required_rows = (required_rows - outer_result.len()).min(max_chunk_size);
            if let Some(adaptive) = self.adaptive.as_mut().filter(|adaptive| adaptive.pending.is_some()) {
                if let Some(error) = adaptive.ctx.err() {
                    return Err(ExecError::internal(error.to_string()));
                }
                adaptive.append_pending_outer_rows(outer_result, row_types, fetch_required_rows, max_chunk_size);
                continue;
            }
            let chk_cap = next_chunk_cap.min(fetch_required_rows);
            let mut chk = Chunk::new(row_types, chk_cap, max_chunk_size);
            chk.set_required_rows(isize::try_from(fetch_required_rows).unwrap_or(isize::MAX), max_chunk_size);
            outer_child.next(&mut chk)?;
            let rows = chk.num_rows();
            if rows == 0 {
                break;
            }
            match &mut self.adaptive {
                Some(adaptive) if rows > fetch_required_rows => {
                    let charge = TrackerCharge::new(&self.shared.tracker, chk.memory_usage())?;
                    adaptive.pending = Some((chk, 0, charge));
                    adaptive.append_pending_outer_rows(outer_result, row_types, fetch_required_rows, max_chunk_size);
                }
                _ => outer_result.add(chk),
            }
            if rows >= chk_cap && next_chunk_cap < max_chunk_size {
                next_chunk_cap = (next_chunk_cap * 2).max(rows).min(max_chunk_size);
            }
        }
        Ok(())
    }
}

/// Go `innerWorker.run`: every task taken from `taskCh` gets its result;
/// the worker ends when `taskCh` closes or the workers' context is done.
fn inner_worker_run<C: Columns>(
    shared: &IndexTaskShared<C>,
    finished: &AtomicBool,
    ctx: &tidb_gocontext::Context,
    task_ch: &Receiver<InnerTask>,
) {
    let ctx_done = ctx.done();
    loop {
        let (mut outer, charge, done) = tidb_goruntime::select! {
            recv(task_ch) -> task => match task {
                Ok(task) => task,
                Err(_) => return,
            },
            recv(ctx_done) -> _ => return,
        };
        let result = catch_unwind(AssertUnwindSafe(|| shared.handle_task(&mut outer, None, |_, _, _| Ok(()))))
            .unwrap_or_else(|panic| {
                // Go `iw.lookup.Finished.Store(true)`.
                finished.store(true, Ordering::SeqCst);
                tidb_logutil::bg_logger().warn(
                    "innerWorker panicked",
                    &tidb_driver_error::panic_recovery::panic_fields("recover", &*panic),
                );
                // Go `util.GetRecoverError(r)`.
                Err(tidb_driver_error::panic_recovery::get_recover_error(panic.as_ref()))
            });
        let _ = done.send(result.map(|inner| LookUpJoinTask { outer, _outer_charge: charge, inner }));
    }
}

/// Go `IndexJoinLookUpContent`: the key values one lookup reads, and those of
/// Go `LastColHelper`'s comparisons.
#[derive(Clone)]
struct IndexJoinLookUpContent {
    keys: Vec<Datum>,
    bounds: Vec<Datum>,
}

/// Go `innerWorker`'s methods.
impl<C: Columns> IndexTaskShared<C> {
    /// Go `innerWorker.handleTask`: the task's lookup contents, and the inner
    /// rows they reach with the lookup map over them. The rows are read in
    /// windows of `max_fetch_rows` when set, each handed to `on_window` with
    /// whether it is the last. The inner worker's own charges end here.
    pub(crate) fn handle_task(
        &self,
        outer: &mut OuterResult,
        max_fetch_rows: Option<usize>,
        mut on_window: impl FnMut(&OuterResult, &InnerResult, bool) -> Result<(), ExecError>,
    ) -> Result<InnerResult, ExecError> {
        let worker_tracker = InnerWorkerTracker::new(&self.tracker);
        let contents = self.construct_lookup_content(outer, &worker_tracker.0)?;
        let (keys, bound_values) = contents.into_iter().map(|content| (content.keys, content.bounds)).unzip();
        let probes = IndexJoinProbes { keys, bound_values, mem_tracker: Some(Arc::clone(&worker_tracker.0)) };
        let mut inner_exec = self.inner_ctx.reader_builder.build_executor_for_index_join(probes)?;
        let mut inner = None;
        loop {
            let (window, done) = self.fetch_inner_results(&mut *inner_exec, max_fetch_rows, inner.take())?;
            on_window(outer, &window, done)?;
            if done {
                return Ok(window);
            }
            inner = Some(window);
        }
    }

    /// Go `constructLookupContent`: the lookup contents of an outer batch,
    /// each once. It also stores each outer row's encoded hash key in
    /// `encoded_look_up_keys` (NULL for a row that looks nothing up), charged
    /// to the task; the lookup values are charged to the worker.
    fn construct_lookup_content(
        &self,
        outer: &mut OuterResult,
        worker_tracker: &Arc<Tracker>,
    ) -> Result<Vec<IndexJoinLookUpContent>, ExecError> {
        let start = std::time::Instant::now();
        let blob = [FieldType::new(tidb_datatype::FieldTypeCode::Blob)];
        let mut contents = Vec::with_capacity(outer.rows.len());
        for (chk_idx, chk) in outer.rows.chunks().iter().enumerate() {
            let num_rows = chk.num_rows();
            let mut encoded = Chunk::new(&blob, num_rows, num_rows);
            for row_idx in 0..num_rows {
                let row = chk.get_row(row_idx);
                let selected = outer.outer_matched(RowPtr::new(chk_idx as u32, row_idx as u32));
                let hash_key = if selected { self.construct_datum_lookup_key(row)? } else { None };
                let Some(hash_key) = hash_key else {
                    encoded.append_null(0);
                    continue;
                };
                let inner_ctx = &self.inner_ctx;
                let mut keys: Vec<Datum> = inner_ctx.key_cols.iter().map(|at| hash_key[*at].clone()).collect();
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
                if row_idx == 0 {
                    worker_tracker.consume(tidb_datatype::estimated_mem_usage(&keys, num_rows))?;
                }
                let key = tidb_codec::encode_key(&hash_key)
                    .map_err(|_| ExecError::unsupported("a join key column has no comparable encoding"))?;
                // Store the encoded lookup key, so the matched inners are
                // looked up by it directly.
                encoded.append_bytes(0, &key);
                for (at, (value, len)) in keys.iter_mut().zip(&inner_ctx.col_lens).enumerate() {
                    if *len != tidb_datatype::UNSPECIFIED_LENGTH && !value.is_null() {
                        let field_type = &inner_ctx.row_types[inner_ctx.hash.cols[inner_ctx.key_cols[at]]];
                        tidb_tablecodec::cut_datum_by_prefix_len(value, *len, field_type);
                    }
                }
                if let Some(bounds) = self.last_col_bounds(row)? {
                    contents.push(IndexJoinLookUpContent { keys, bounds });
                }
            }
            outer.encoded_look_up_keys.push(encoded);
        }
        let encoded_bytes = outer.encoded_look_up_keys.iter().map(Chunk::memory_usage).sum();
        outer.encoded_look_up_keys_charge = Some(TrackerCharge::new(&self.tracker, encoded_bytes)?);
        self.sort_and_dedup_look_up_contents(&mut contents);
        if let Some(stats) = &self.stats {
            stats.record_construct(start.elapsed());
        }
        Ok(contents)
    }

    /// The values of `LastColHelper`'s comparisons for an outer row; `None`
    /// when one is NULL, which reads nothing.
    fn last_col_bounds(&self, row: Row<'_>) -> Result<Option<Vec<Datum>>, ExecError> {
        let mut bounds = Vec::with_capacity(self.inner_ctx.last_col_helper.len());
        for bound in &self.inner_ctx.last_col_helper {
            match bound.arg.eval(&self.ctx, row).map_err(ExecError::Eval)? {
                Datum::Null => return Ok(None),
                value => bounds.push(value),
            }
        }
        Ok(Some(bounds))
    }

    /// Go `sortAndDedupLookUpContents`.
    fn sort_and_dedup_look_up_contents(&self, contents: &mut Vec<IndexJoinLookUpContent>) {
        let inner_ctx = &self.inner_ctx;
        let key_collations: Vec<_> =
            inner_ctx.key_cols.iter().map(|at| inner_ctx.hash.types[*at].collation()).collect();
        let bound_collations = vec![tidb_charset::Collation::Binary; inner_ctx.last_col_helper.len()];
        let compare = |left: &IndexJoinLookUpContent, right: &IndexJoinLookUpContent| {
            compare_row(&left.keys, &right.keys, &key_collations)
                .then_with(|| compare_row(&left.bounds, &right.bounds, &bound_collations))
        };
        contents.sort_unstable_by(compare);
        contents.dedup_by(|left, right| compare(left, right).is_eq());
    }

    /// Go `innerWorker.constructDatumLookupKey`: each outer key value
    /// converted into the inner key's type (`ConvertTo` under the statement's
    /// type context), which must compare equal to the original under the inner
    /// key's collation; a NULL in a `=` key, a conversion that overflows, or
    /// one that changes the value looks nothing up (`None`), and neither does
    /// an invalid datetime. Truncation into an ENUM or SET keeps the converted
    /// value, as Go's `ErrTruncated` exception does.
    fn construct_datum_lookup_key(&self, row: Row<'_>) -> Result<Option<Vec<Datum>>, ExecError> {
        let (outer_ctx, inner_ctx) = (&self.outer_ctx, &self.inner_ctx);
        let mut hash_key = Vec::with_capacity(outer_ctx.hash.cols.len());
        for (i, &hash_col) in outer_ctx.hash.cols.iter().enumerate() {
            let value = row.get_datum(hash_col, &outer_ctx.row_types[hash_col]);
            if value.is_null() {
                if !inner_ctx.hash_is_null_eq[i] {
                    return Ok(None);
                }
                hash_key.push(value);
                continue;
            }
            let inner_type = &inner_ctx.row_types[inner_ctx.hash.cols[i]];
            match convert_lookup_key(&self.ctx, &value, inner_type, inner_ctx.hash.types[i].collation()) {
                Ok(Some(inner_value)) => hash_key.push(inner_value),
                Ok(None) => return Ok(None),
                // Go: "We ignore rows with invalid datetime."
                Err(ExecError::Eval(tidb_exprctx::EvalError::Conversion(error)))
                    if tidb_datatype::types_errors::ERR_WRONG_VALUE.equal(Some(&error)) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Some(hash_key))
    }

    /// Go `fetchInnerResults` and `buildLookUpMap`: the inner rows, up to
    /// `max_rows`, and whether they are the last. The same reader serves every
    /// window; `reuse` is the one before.
    pub(crate) fn fetch_inner_results(
        &self,
        inner_exec: &mut dyn Executor,
        max_rows: Option<usize>,
        reuse: Option<InnerResult>,
    ) -> Result<(InnerResult, bool), ExecError> {
        let start = std::time::Instant::now();
        // The inner executor is closed on errors and panics, including an OOM
        // while the results are collected; only a bounded window that stopped
        // short of EOF keeps it.
        let mut inner_exec = CloseInnerOnExit { inner_exec, need_close: true };
        let mut inner = reuse.unwrap_or_else(|| InnerResult::new(self));
        inner.rows.reset();
        inner.lookup_map.clear();
        let done = loop {
            self.memory.check()?;
            let mut chunk = inner.rows.alloc_chunk();
            let fetched = inner_exec.inner_exec.next(&mut chunk);
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            fetched?;
            let done = chunk.num_rows() == 0;
            if !done {
                inner.rows.add(chunk);
            }
            inner.account()?;
            self.memory.check()?;
            if done {
                break true;
            }
            if max_rows.is_some_and(|max| inner.rows.len() >= max) {
                break false;
            }
        };
        if let Some(stats) = &self.stats {
            stats.record_fetch(start.elapsed());
        }
        if self.build_lookup_map {
            let start = std::time::Instant::now();
            self.build_look_up_map(&mut inner)?;
            if let Some(stats) = &self.stats {
                stats.record_build(start.elapsed());
            }
        }
        inner_exec.need_close = done;
        Ok((inner, done))
    }

    /// Go `buildLookUpMap`: every inner row without a NULL in a `=` key, keyed
    /// by `codec.EncodeKey` of its hash-key datums, the encoding the outer
    /// rows' `encoded_look_up_keys` carry.
    fn build_look_up_map(&self, inner: &mut InnerResult) -> Result<(), ExecError> {
        let InnerCtx { row_types, hash, .. } = &self.inner_ctx;
        let mut key_datums = Vec::with_capacity(hash.cols.len());
        for (chk_idx, chk) in inner.rows.chunks().iter().enumerate() {
            for row_idx in 0..chk.num_rows() {
                let row = chk.get_row(row_idx);
                if self.inner_ctx.has_null_in_join_key(hash, row) {
                    continue;
                }
                key_datums.clear();
                key_datums.extend(hash.cols.iter().map(|col| row.get_datum(*col, &row_types[*col])));
                let key = tidb_codec::encode_key(&key_datums)
                    .map_err(|_| ExecError::unsupported("a join key column has no comparable encoding"))?;
                inner.lookup_map.entry(key).or_default().push(RowPtr::new(chk_idx as u32, row_idx as u32));
            }
        }
        Ok(())
    }
}

/// Go `compareRow`: "We only compare rows with the same type, no error to
/// return."
fn compare_row(left: &[Datum], right: &[Datum], collations: &[tidb_charset::Collation]) -> std::cmp::Ordering {
    left.iter()
        .zip(right)
        .zip(collations)
        .map(|((left, right), collation)| left.compare(right, *collation).unwrap_or(std::cmp::Ordering::Equal))
        .find(|order| order.is_ne())
        .unwrap_or(std::cmp::Ordering::Equal)
}

/// One key of Go `constructDatumLookupKey`: `outerValue.ConvertTo(sc.TypeCtx(),
/// innerColType)`, then `outerValue.Compare(&innerValue, HashCollator)`.
fn convert_lookup_key<C: Columns>(
    ctx: &C,
    value: &Datum,
    inner_type: &FieldType,
    collation: tidb_charset::Collation,
) -> Result<Option<Datum>, ExecError> {
    use tidb_datatype::types_errors::{ERR_OVERFLOW, ERR_TRUNCATED, ERR_WARN_DATA_OUT_OF_RANGE};
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let context = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let converted = value
        .convert_to_in_context(inner_type, &context, &zone)
        .map_err(|error| ExecError::internal(format!("index join lookup key conversion: {error}")))?;
    if let Some(error) = &converted.error {
        let enum_or_set = matches!(
            inner_type.code(),
            tidb_datatype::FieldTypeCode::Enum | tidb_datatype::FieldTypeCode::Set
        );
        if !(ERR_TRUNCATED.equal(Some(error)) && enum_or_set) {
            // "If the converted outerValue overflows or invalid to
            // innerValue, we don't need to lookup it."
            if ERR_OVERFLOW.equal(Some(error)) || ERR_WARN_DATA_OUT_OF_RANGE.equal(Some(error)) {
                return Ok(None);
            }
            return Err(ExecError::Eval(tidb_exprctx::EvalError::Conversion(error.clone())));
        }
    }
    let inner_value = converted.value;
    // "If the converted outerValue is not equal to the origin outerValue, we
    // don't need to lookup it."
    match value.compare(&inner_value, collation) {
        Ok(std::cmp::Ordering::Equal) => Ok(Some(inner_value)),
        Ok(_) => Ok(None),
        Err(error) => Err(ExecError::internal(format!("index join lookup key compare: {error}"))),
    }
}

/// A charge to a tracker, released when dropped.
pub(crate) struct TrackerCharge {
    tracker: Arc<Tracker>,
    bytes: i64,
}

impl TrackerCharge {
    pub(crate) fn new(tracker: &Arc<Tracker>, bytes: i64) -> Result<Self, tidb_memory::KillStop> {
        tracker.consume(bytes)?;
        Ok(Self {
            tracker: Arc::clone(tracker),
            bytes,
        })
    }
}

impl Drop for TrackerCharge {
    fn drop(&mut self) {
        let _ = self.tracker.consume(-self.bytes);
    }
}

/// Go `innerWorker.memTracker` (`LabelForIndexJoinInnerWorker`, attached to
/// the join's tracker) for the task in flight: charged with the task's lookup
/// datums and, through the inner reader, its ranges, and reset once the
/// task's inner rows and lookup map are built (`handleTask`'s defer).
struct InnerWorkerTracker(Arc<Tracker>);

impl InnerWorkerTracker {
    fn new(parent: &Arc<Tracker>) -> Self {
        let tracker = Tracker::new(tidb_memory::LABEL_FOR_INDEX_JOIN_INNER_WORKER, -1);
        tracker.attach_to(parent);
        Self(tracker)
    }
}

impl Drop for InnerWorkerTracker {
    fn drop(&mut self) {
        let _ = self.0.consume(-self.0.bytes_consumed());
        self.0.detach();
    }
}

/// Go `task.innerResult` and `task.lookupMap`, with their charge to the join.
pub(crate) struct InnerResult {
    pub(crate) rows: List,
    lookup_map: FastBytesMap<Vec<RowPtr>>,
    bytes: i64,
    tracker: Arc<Tracker>,
}

impl InnerResult {
    fn new<C: Columns>(shared: &IndexTaskShared<C>) -> Self {
        Self {
            rows: List::new(&shared.inner_ctx.row_types, shared.init_cap, shared.max_chunk_size),
            lookup_map: FastBytesMap::default(),
            bytes: 0,
            tracker: Arc::clone(&shared.tracker),
        }
    }

    fn account(&mut self) -> Result<(), ExecError> {
        let bytes = self.rows.mem_tracker().bytes_consumed();
        self.tracker.consume(bytes - self.bytes)?;
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for InnerResult {
    fn drop(&mut self) {
        let _ = self.tracker.consume(-self.bytes);
    }
}

/// Go `fetchInnerResults`' deferred close of `task.innerExec`, which runs
/// on unwind too.
struct CloseInnerOnExit<'a> {
    inner_exec: &'a mut dyn Executor,
    need_close: bool,
}

impl Drop for CloseInnerOnExit<'_> {
    fn drop(&mut self) {
        if self.need_close {
            // Go `terror.Log(exec.Close(task.innerExec))`: a Close error
            // never replaces the fetch result.
            let _ = self.inner_exec.close();
        }
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> Executor for IndexLookUpJoin<C> {
    /// Go `Open`: only the outer child; the inner side is read per task.
    fn open(&mut self) -> Result<(), ExecError> {
        self.outer_child
            .as_mut()
            .ok_or_else(|| ExecError::internal("index lookup join has no outer child"))?
            .open()?;
        self.finished.store(false, Ordering::SeqCst);
        self.prepared = false;
        // Go `Open`: `e.Joiner.resetJoinedRows(e.RuntimeStats() != nil)`.
        self.joiner.reset_joined_rows(self.runtime_stats.is_some());
        Ok(())
    }

    /// Go `IndexLookUpJoin.Next`. One outer row can produce output across
    /// several `Next` calls: output counts toward LIMIT progress at once, but
    /// a yield sample is reported only after its outer row is fully
    /// consumed.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let mut progress = (0, 0);
        let result = self.next_join(req, &mut progress);
        self.flush_adaptive_progress(&mut progress);
        result
    }

    /// Go `IndexLookUpJoin.Close`: registers the stats, stops and waits for
    /// the workers, then closes the outer child.
    fn close(&mut self) -> Result<(), ExecError> {
        if let (Some((source, plan_id)), Some(stats)) = (&self.runtime_stats, &self.stats) {
            let mut snapshot = stats.snapshot();
            snapshot.adaptive_limit_snapshot =
                self.adaptive_limit_controller.as_deref().map(|controller| controller.snapshot());
            source.register_stats(*plan_id, Box::new(snapshot));
        }
        self.finished.store(true, Ordering::SeqCst);
        if let Some(cancel) = self.worker_cancel.take() {
            cancel.cancel();
        }
        self.result_ch = None;
        self.task = None;
        self.inner_iter = None;
        if let Some(worker) = self.outer_worker.take() {
            match worker.join() {
                Ok(child) => self.outer_child = Some(child),
                Err(_) => return Err(ExecError::internal("the index lookup join outer worker panicked")),
            }
        }
        for worker in self.inner_workers.drain(..) {
            let _ = worker.join();
        }
        self.prepared = false;
        let child_closed = match self.outer_child.as_mut() {
            Some(child) => child.close(),
            None => Ok(()),
        };
        // Go `Close`'s first deferred call, which runs last.
        let (source, plan_id) = self
            .runtime_stats
            .as_ref()
            .map_or((None, 0), |(source, plan_id)| (Some(source.as_ref()), *plan_id));
        self.joiner.register_joined_rows(source, plan_id);
        child_closed
    }

    fn adaptive_limit_node(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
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
#[path = "index_lookup_join_tests.rs"]
mod tests;

#[cfg(test)]
mod worker_progress;

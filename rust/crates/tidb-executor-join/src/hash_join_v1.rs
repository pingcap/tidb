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

//! Go `pkg/executor/join/hash_join_v1.go`: `HashJoinV1Exec`, the hash join
//! for what the version 2 one does not do, and for
//! `tidb_hash_join_version = 'legacy'`.
//!
//! The build side is read by one goroutine and filed in the hash table by
//! another; the probe side is read by one and probed by `concurrency` ones,
//! whose joined chunks `Next` receives.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tidb_bitmap::ConcurrentBitmap;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{Iterator4RowPtr, LendingIterator};
use tidb_chunk::list::RowPtr;
use tidb_chunk::row::Row;
use tidb_chunk::row_container::RowContainer;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_execdetails::runtime_stats::{ExecutorRuntimeStatsSource, HashStateRuntimeStats};
use tidb_execdetails::RuntimeStats;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::evaluator::vectorized_filter_in_place;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::goroutine::GiveBack;
use tidb_goruntime::select_biased;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::wait_group::WaitGroup;
use tidb_memory::{ArcAction, Tracker, LABEL_FOR_BUILD_SIDE_RESULT};
use tidb_variable::mem_quota::StatementMemory;

use crate::hash_join_base::{
    fetch_build_side_rows, run_with_recover, BuildSideRows, HashJoinCtxBase, HashJoinWorkerResult, ProbeChkResource,
    ProbeSideTupleFetcherBase, ProbeWorkerChannels,
};
use crate::hash_table_v1::{HashContext, HashRowContainer, RowContainerForProbe};
use crate::joiner::{iterator_error, JoinType, Joiner, NAAJType, OuterRowStatusFlag};
use crate::stats::HashJoinRuntimeStats;

/// Go `IsChildCloseCalledForTest`: a hash join has closed its children.
pub static IS_CHILD_CLOSE_CALLED_FOR_TEST: AtomicBool = AtomicBool::new(false);

/// Go `HashJoinCtxV1`: what the plan says about the join.
pub struct HashJoinCtxV1<C> {
    /// The statement's evaluation context.
    pub ctx: C,
    /// The statement's memory.
    pub memory: StatementMemory,
    /// Go `EnableVectorizedExpression`.
    pub vectorized: bool,
    /// Go `Concurrency`: the number of probe workers.
    pub concurrency: usize,
    /// Go `JoinType`.
    pub join_type: JoinType,
    /// Go `IsNullEQ`: which keys are compared by `<=>`.
    pub is_null_eq: Vec<bool>,
    /// Go `IsNullAware`.
    pub is_null_aware: bool,
    /// Go `UseOuterToBuild`: the hash table is on the outer side.
    pub use_outer_to_build: bool,
    /// Go `IsOuterJoin`.
    pub is_outer_join: bool,
    /// Go `OuterFilter`.
    pub outer_filter: Vec<Expression>,
    /// Go `FullOuterJoinBuildFilter`.
    pub full_outer_join_build_filter: Vec<Expression>,
    /// Go `FullOuterJoinProbeFilter`.
    pub full_outer_join_probe_filter: Vec<Expression>,
}

/// The joiners of one Go `ProbeWorkerV1`.
pub struct ProbeJoiners {
    /// Go `Joiner`, and `FullJoinProbeJoiner`, which it is in a full outer
    /// join: the joiner for a probe row that matched nothing.
    pub joiner: Box<dyn Joiner>,
    /// Go `FullJoinBuildJoiner`: a full outer join's matched rows, and its
    /// build rows that matched nothing.
    pub full_join_build_joiner: Option<Box<dyn Joiner>>,
}

impl ProbeJoiners {
    /// The joiner for a build row that matched nothing.
    fn build_miss_match_joiner(&mut self) -> &mut dyn Joiner {
        self.full_join_build_joiner.as_mut().map_or(&mut *self.joiner, |build| &mut **build)
    }
}

/// The key columns of one side: Go `BuildKeyColIdx` and `BuildNAKeyColIdx`
/// with `BuildTypes`, or the probe side's.
#[derive(Clone)]
pub struct HashJoinKeys {
    /// One type for each key, those of `na_key_col_idx` when the join is a
    /// null-aware one.
    pub types: Vec<FieldType>,
    /// The key columns.
    pub key_col_idx: Vec<usize>,
    /// The null-aware key columns.
    pub na_key_col_idx: Vec<usize>,
}

impl HashJoinKeys {
    fn hash_context(&self) -> HashContext {
        HashContext::new(self.types.clone(), self.key_col_idx.clone(), self.na_key_col_idx.clone())
    }
}

/// What [`HashJoinV1Exec::new`] takes from the physical join.
pub struct HashJoinV1Build<C> {
    /// The join's executor metadata.
    pub meta: ExecutorMeta,
    /// The left child, then the right one.
    pub children: [Box<dyn Executor>; 2],
    /// Which child the hash table is on.
    pub build_child_idx: usize,
    /// The build side's keys.
    pub build_keys: HashJoinKeys,
    /// The probe side's keys.
    pub probe_keys: HashJoinKeys,
    /// Go `HashJoinCtxV1`.
    pub hash_join_ctx: HashJoinCtxV1<C>,
    /// The joiners, one set for each worker.
    pub joiners: Vec<ProbeJoiners>,
    /// Where the join's runtime stats go, with its plan id.
    pub runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
}

/// The build side once it is built. Go's probe workers read it from their
/// `HashJoinCtxV1` after `buildFinished`.
struct BuildSide {
    row_container: Arc<HashRowContainer>,
    /// Go `outerMatchedStatus`: the build rows that matched, by chunk, when
    /// the unmatched ones are wanted.
    outer_matched_status: Vec<ConcurrentBitmap>,
}

type SharedBuildSide = Arc<OnceLock<BuildSide>>;

/// Go `HashJoinV1Exec`.
pub struct HashJoinV1Exec<C> {
    meta: ExecutorMeta,
    /// Go `Children`, left then right; lent to the goroutines that read them.
    children: [Option<Box<dyn Executor>>; 2],
    build_child_idx: usize,
    build_keys: HashJoinKeys,
    probe_keys: HashJoinKeys,
    hash_join_ctx: Arc<HashJoinCtxV1<C>>,
    /// Go `ProbeWorkers`, while no goroutine runs them.
    joiners: Vec<ProbeJoiners>,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<tidb_disk::Tracker>,
    runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
    /// Go `stats`.
    stats: Option<Arc<Mutex<HashJoinRuntimeStats>>>,
    /// Go `hashStateStats`.
    hash_state_stats: Option<Arc<HashStateRuntimeStats>>,
    /// The goroutines, once Go's `Prepared` is true.
    run: Option<HashJoinRun>,
}

/// The goroutines of a join being read, as its consumer sees them.
struct HashJoinRun {
    /// Go `closeCh`.
    close_ch: Sender<()>,
    finished: Arc<AtomicBool>,
    join_result_ch: Receiver<Result<HashJoinWorkerResult, ExecError>>,
    /// Go `ProbeSideTupleFetcher.requiredRows`.
    required_rows: Arc<AtomicUsize>,
    /// Go `waiterWg`.
    waiter_wg: Arc<WaitGroup>,
    build_side: SharedBuildSide,
    /// The build side's rows, to close, and the tracker they are charged to.
    row_container: RowContainer,
    row_container_tracker: Arc<Tracker>,
    /// The children on their way back.
    children: Receiver<(usize, Box<dyn Executor>)>,
    /// Each worker's joiners on their way back, without the worker, which
    /// would hold `join_result_ch` open.
    joiners: Receiver<(usize, ProbeJoiners)>,
}

impl<C: Columns + Clone + Send + Sync + 'static> HashJoinV1Exec<C> {
    /// Go `buildHashJoinFromChildExecs`' `&HashJoinV1Exec{…}`.
    #[must_use]
    pub fn new(build: HashJoinV1Build<C>) -> Self {
        let HashJoinV1Build {
            meta,
            children,
            build_child_idx,
            build_keys,
            probe_keys,
            hash_join_ctx,
            joiners,
            runtime_stats,
        } = build;
        let memory = &hash_join_ctx.memory;
        Self {
            mem_tracker: memory.operator_tracker(meta.id()),
            disk_tracker: memory.operator_disk_tracker(meta.id()),
            meta,
            children: children.map(Some),
            build_child_idx,
            build_keys,
            probe_keys,
            hash_join_ctx: Arc::new(hash_join_ctx),
            joiners,
            runtime_stats,
            stats: None,
            hash_state_stats: None,
            run: None,
        }
    }

    /// Go `OpenSelf`: opens the join over children its caller has opened, as
    /// an index join does with each task's inner executor.
    pub fn open_self(&mut self) {
        let _ = self.mem_tracker.replace_bytes_used(0);
        let _ = self.disk_tracker.replace_bytes_used(0);
        let has_stats = self.runtime_stats.is_some();
        for joiners in &mut self.joiners {
            joiners.joiner.reset_joined_rows(has_stats);
        }
        self.stats = has_stats.then(|| {
            Arc::new(Mutex::new(HashJoinRuntimeStats {
                concurrent: self.hash_join_ctx.concurrency,
                ..HashJoinRuntimeStats::default()
            }))
        });
        self.hash_state_stats = has_stats.then(|| Arc::new(HashStateRuntimeStats::new()));
    }

    /// Lends a child to a goroutine, which gives it back when it ends.
    fn lend_child(
        &mut self,
        index: usize,
        back: &Sender<(usize, Box<dyn Executor>)>,
    ) -> Result<GiveBack<Box<dyn Executor>>, ExecError> {
        let child = self.children[index].take().ok_or_else(|| ExecError::internal("a hash join has lost a child"))?;
        let back = back.clone();
        Ok(GiveBack::new(child, move |child| {
            let _ = back.send((index, child));
        }))
    }

    /// Go `Next`'s `!e.Prepared` arm, `fetchAndProbeHashTable` and
    /// `initializeForProbe`: starts the goroutines.
    fn fetch_and_probe_hash_table(&mut self) -> Result<HashJoinRun, ExecError> {
        let hash_join_ctx = Arc::clone(&self.hash_join_ctx);
        let concurrency = hash_join_ctx.concurrency;
        let (close_tx, close_ch) = bounded(0);
        let (join_result_tx, join_result_ch) = bounded(concurrency + 1);
        let base = HashJoinCtxBase {
            join_result_ch: join_result_tx,
            close_ch,
            finished: Arc::new(AtomicBool::new(false)),
        };
        let (children_tx, children) = bounded(2);
        let build_side_exec = self.lend_child(self.build_child_idx, &children_tx)?;
        let probe_side_exec = self.lend_child(1 - self.build_child_idx, &children_tx)?;
        let mut row_container = HashRowContainer::new(
            self.build_keys.hash_context(),
            build_side_exec.get().ret_field_types(),
            self.meta.max_chunk_size(),
            hash_join_ctx.memory.spill_storage(),
        );
        let build_side = SharedBuildSide::default();
        let required_rows = Arc::new(AtomicUsize::new(self.meta.max_chunk_size()));
        let (build_finished_tx, build_finished) = bounded(1);
        let worker_wg = Arc::new(WaitGroup::new());
        let run_rows = row_container.row_container().shallow_copy();
        let run_tracker = Arc::clone(row_container.mem_tracker());
        self.track_build_side(&mut row_container);

        let build_worker = BuildWorkerV1 {
            hash_join_ctx: Arc::clone(&hash_join_ctx),
            base: base.clone(),
            build_side_exec,
            meta: self.meta.clone(),
            mem_tracker: Arc::clone(&self.mem_tracker),
            stats: self.stats.clone(),
            hash_state_stats: self.hash_state_stats.clone(),
            build_side: Arc::clone(&build_side),
            worker_wg: Arc::clone(&worker_wg),
        };
        run_with_recover(
            &worker_wg,
            move || build_worker.fetch_and_build_hash_table(row_container),
            // Go `handleFetchAndBuildHashTablePanic` closes `buildFinished`.
            move |built| {
                if let Err(error) = built {
                    let _ = build_finished_tx.send(error);
                }
            },
        );

        let (fetcher, channels) = ProbeSideTupleFetcherBase::initialize_for_probe(
            concurrency,
            base.clone(),
            probe_side_exec,
            Arc::clone(&required_rows),
            build_finished,
            hash_join_ctx.memory.clone(),
        );
        let max_chunk_size = self.meta.max_chunk_size();
        let fetcher_side = Arc::clone(&build_side);
        let can_skip_if_build_empty = matches!(hash_join_ctx.join_type, JoinType::Inner | JoinType::SemiJoin);
        let is_outer_join = hash_join_ctx.is_outer_join;
        let fetcher_base = base.clone();
        run_with_recover(
            &worker_wg,
            move || {
                fetcher.fetch_probe_side_chunks(
                    max_chunk_size,
                    || fetcher_side.get().is_none_or(|side| side.row_container.is_empty()),
                    can_skip_if_build_empty,
                    is_outer_join,
                )
            },
            move |fetched| {
                if let Err(error) = fetched {
                    fetcher_base.send_error(error);
                }
            },
        );

        let (probed_tx, probed) = bounded(concurrency);
        for (worker_id, (joiners, channels)) in std::mem::take(&mut self.joiners).into_iter().zip(channels).enumerate()
        {
            let ProbeWorkerChannels { probe_chk_resource_ch, probe_result_ch } = channels;
            let (join_chk_tx, join_chk_rx) = bounded(1);
            let worker = ProbeWorkerV1 {
                worker_id,
                hash_join_ctx: Arc::clone(&hash_join_ctx),
                joiners,
                h_ctx: self.probe_keys.hash_context(),
                build_side: Arc::clone(&build_side),
                output: ProbeWorkerOutput {
                    base: base.clone(),
                    memory: hash_join_ctx.memory.clone(),
                    join_chk_resource_ch: (join_chk_tx, join_chk_rx),
                    join_chk: Some(self.meta.new_first_chunk()),
                    wait_time: Duration::ZERO,
                },
                build_side_rows: Vec::new(),
                build_side_row_ptrs: Vec::new(),
            };
            let stats = self.stats.clone();
            let probed_tx = probed_tx.clone();
            let back = move |worker| {
                let _ = probed_tx.send(worker);
            };
            start_probe_worker(&worker_wg, worker, back, move |worker| {
                worker.run_join_worker(&probe_chk_resource_ch, &probe_result_ch, stats.as_deref())
            });
        }
        drop(probed_tx);

        let (joiners_tx, joiners) = bounded(concurrency);
        let waiter_wg = Arc::new(WaitGroup::new());
        let finished = Arc::clone(&base.finished);
        let scan_build_side = hash_join_ctx.use_outer_to_build || hash_join_ctx.join_type == JoinType::FullOuter;
        // `base` closes the result channel when the waiter ends.
        run_with_recover(
            &waiter_wg,
            move || {
                let _base = base;
                wait_join_workers_and_close_result_chan(&worker_wg, &probed, &joiners_tx, scan_build_side);
                Ok(())
            },
            |_| {},
        );
        Ok(HashJoinRun {
            close_ch: close_tx,
            finished,
            join_result_ch,
            required_rows,
            waiter_wg,
            build_side,
            row_container: run_rows,
            row_container_tracker: run_tracker,
            children,
            joiners,
        })
    }

    /// Go `BuildHashTableForList`'s trackers and spill action.
    fn track_build_side(&self, row_container: &mut HashRowContainer) {
        let memory = &self.hash_join_ctx.memory;
        row_container.mem_tracker().attach_to(&self.mem_tracker);
        row_container.mem_tracker().set_label(LABEL_FOR_BUILD_SIDE_RESULT);
        row_container.row_container().disk_tracker().attach_to(&self.disk_tracker);
        row_container.row_container().disk_tracker().set_label(LABEL_FOR_BUILD_SIDE_RESULT);
        if memory.tmp_storage_on_oom() {
            // Go `ActionSpillForTest` differs by a wait group for the
            // asynchronous spill; this spill is synchronous.
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/testRowContainerSpill", |_| {});
            let action: ArcAction = row_container.row_container().shallow_copy().action_spill();
            memory.session_tracker().fallback_old_and_set_new_action(action);
        }
    }

    /// Go `Close` when `Prepared`: ends the goroutines and takes back what
    /// they were lent.
    fn close_run(&mut self, run: HashJoinRun) {
        let HashJoinRun {
            close_ch,
            finished,
            join_result_ch,
            waiter_wg,
            build_side,
            mut row_container,
            row_container_tracker,
            children,
            joiners,
            ..
        } = run;
        drop(close_ch);
        finished.store(true, Ordering::SeqCst);
        drop(join_result_ch);
        waiter_wg.wait();
        while let Ok((index, child)) = children.try_recv() {
            self.children[index] = Some(child);
        }
        let mut joiners: Vec<_> = joiners.try_iter().collect();
        joiners.sort_unstable_by_key(|(worker_id, _)| *worker_id);
        self.joiners = joiners.into_iter().map(|(_, joiners)| joiners).collect();
        if let (Some(stats), Some(side)) = (&self.stats, build_side.get()) {
            let mut stats = stats.lock().unwrap();
            stats.probe_collision = side.row_container.probe_collision();
            stats.build_table_elapse = side.row_container.build_table_elapse();
        }
        drop(build_side);
        let action: ArcAction = row_container.action_spill();
        let _ = tidb_driver_error::panic_recovery::recover_and_log(tidb_logutil::log_wait_group_panic, || {
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/issue60926");
            Ok(())
        });
        row_container.close();
        row_container_tracker.detach();
        self.hash_join_ctx.memory.session_tracker().unbind_action_from_hard_limit(&action);
    }

    /// Go `Close`'s registrations.
    fn register_stats(&mut self) {
        let Some((source, plan_id)) = &self.runtime_stats else {
            return;
        };
        if let Some(stats) = self.hash_state_stats.take() {
            source.register_stats(*plan_id, stats.clone_box());
        }
        if let Some(stats) = self.stats.take() {
            source.register_stats(*plan_id, Box::new(stats.lock().unwrap().clone()));
        }
        for joiners in &mut self.joiners {
            joiners.joiner.register_joined_rows(Some(source.as_ref()), *plan_id);
        }
    }
}

/// Runs a probe worker on a goroutine that then gives it to `back`; its
/// failure (Go `handleProbeWorkerPanic`, `joinResult.err`) is a join result.
fn start_probe_worker<C: Send + Sync + 'static>(
    wg: &Arc<WaitGroup>,
    worker: ProbeWorkerV1<C>,
    back: impl FnOnce(ProbeWorkerV1<C>) + Send + 'static,
    run: impl FnOnce(&mut ProbeWorkerV1<C>) -> Result<(), ExecError> + Send + 'static,
) {
    let base = worker.output.base.clone();
    let mut worker = GiveBack::new(worker, back);
    run_with_recover(
        wg,
        move || run(worker.get_mut()),
        move |result| {
            if let Err(error) = result {
                base.send_error(error);
            }
        },
    );
}

/// Go `waitJoinWorkersAndCloseResultChan`: once the probe side is done, the
/// workers go over the build side's rows that matched nothing.
fn wait_join_workers_and_close_result_chan<C: Send + Sync + 'static>(
    worker_wg: &Arc<WaitGroup>,
    probed: &Receiver<ProbeWorkerV1<C>>,
    joiners: &Sender<(usize, ProbeJoiners)>,
    scan_build_side: bool,
) {
    worker_wg.wait();
    while let Ok(worker) = probed.try_recv() {
        let joiners = joiners.clone();
        let back = move |worker: ProbeWorkerV1<C>| {
            let _ = joiners.send((worker.worker_id, worker.joiners));
        };
        if scan_build_side {
            start_probe_worker(worker_wg, worker, back, ProbeWorkerV1::handle_unmatched_rows_from_hash_table);
        } else {
            back(worker);
        }
    }
    worker_wg.wait();
}

/// Go `BuildWorkerV1`, and what `fetchAndBuildHashTable` takes from the join.
struct BuildWorkerV1<C> {
    hash_join_ctx: Arc<HashJoinCtxV1<C>>,
    base: HashJoinCtxBase,
    build_side_exec: GiveBack<Box<dyn Executor>>,
    meta: ExecutorMeta,
    mem_tracker: Arc<Tracker>,
    stats: Option<Arc<Mutex<HashJoinRuntimeStats>>>,
    hash_state_stats: Option<Arc<HashStateRuntimeStats>>,
    build_side: SharedBuildSide,
    worker_wg: Arc<WaitGroup>,
}

/// The build side's rows on their way to the hash table. A chunk is allocated
/// at Go's `nextChunkCap`, which starts at `InitChunkSize` and grows to the
/// rows a full chunk returned.
struct BuildSideResults {
    base: HashJoinCtxBase,
    meta: ExecutorMeta,
    next_chunk_cap: usize,
    /// Go `chkCh`.
    chk_ch: Sender<Chunk>,
    /// Go `doneCh`: the hash table takes no more rows.
    done_ch: Receiver<()>,
}

/// Why no more of the build side is read.
enum FetchEnd {
    /// The join is closed, or the hash table has failed.
    Done,
    Failed(ExecError),
}

impl From<ExecError> for FetchEnd {
    fn from(error: ExecError) -> Self {
        Self::Failed(error)
    }
}

impl BuildSideRows for BuildSideResults {
    type Error = FetchEnd;

    fn finished(&self) -> bool {
        self.base.finished.load(Ordering::SeqCst)
    }

    fn alloc(&mut self, build_side_exec: &dyn Executor) -> Result<Chunk, FetchEnd> {
        let max_chunk_size = self.meta.max_chunk_size();
        Ok(self.meta.new_chunk_with_capacity(build_side_exec.ret_field_types(), self.next_chunk_cap, max_chunk_size))
    }

    fn send(&mut self, chunk: Chunk) -> Result<(), FetchEnd> {
        let rows = chunk.num_rows();
        if rows >= self.next_chunk_cap {
            self.next_chunk_cap = (self.next_chunk_cap * 2).max(rows).min(self.meta.max_chunk_size());
        }
        let sent = select_biased! {
            recv(self.done_ch) -> _ => false,
            recv(self.base.close_ch) -> _ => false,
            send(self.chk_ch, chunk) -> sent => sent.is_ok(),
        };
        if sent { Ok(()) } else { Err(FetchEnd::Done) }
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> BuildWorkerV1<C> {
    /// Go `fetchAndBuildHashTable`.
    fn fetch_and_build_hash_table(self, mut row_container: HashRowContainer) -> Result<(), ExecError> {
        let start = Instant::now();
        let Self { hash_join_ctx, base, mut build_side_exec, meta, mem_tracker, stats, hash_state_stats, .. } = self;
        let (chk_ch, build_side_result_ch) = bounded(1);
        let (done_tx, done_ch) = bounded(0);
        let (fetched_tx, fetch_build_side_rows_ok) = bounded(1);
        let max_chunk_size = meta.max_chunk_size();
        let mut results = BuildSideResults {
            base: base.clone(),
            next_chunk_cap: meta.init_cap().clamp(1, max_chunk_size),
            meta,
            chk_ch,
            done_ch,
        };
        let memory = hash_join_ctx.memory.clone();
        let tracker = Arc::clone(&mem_tracker);
        run_with_recover(
            &self.worker_wg,
            move || match fetch_build_side_rows(&mut **build_side_exec.get_mut(), &memory, &tracker, &mut results) {
                Ok(()) | Err(FetchEnd::Done) => Ok(()),
                Err(FetchEnd::Failed(error)) => Err(error),
            },
            move |fetched| {
                if let Err(error) = fetched {
                    let _ = fetched_tx.send(error);
                }
            },
        );
        let mut outer_matched_status = Vec::new();
        let mut built = build_hash_table_for_list(
            &hash_join_ctx,
            &base.finished,
            &mem_tracker,
            &build_side_result_ch,
            &mut row_container,
            &mut outer_matched_status,
        );
        // On an error the fetcher still running is told to stop.
        drop(done_tx);
        drop(build_side_result_ch);
        if built.is_ok() {
            if let Ok(error) = fetch_build_side_rows_ok.recv() {
                built = Err(error);
            }
        }
        if let Some(stats) = &hash_state_stats {
            stats.add_rows(row_container.hash_state_rows());
        }
        let _ = self.build_side.set(BuildSide { row_container: Arc::new(row_container), outer_matched_status });
        if let Some(stats) = &stats {
            stats.lock().unwrap().fetch_and_build_hash_table = start.elapsed();
        }
        built
    }
}

/// Go `BuildHashTableForList`: files the build side's chunks, noting the rows
/// to look at again when unmatched ones are wanted.
fn build_hash_table_for_list<C: Columns>(
    hash_join_ctx: &HashJoinCtxV1<C>,
    finished: &AtomicBool,
    mem_tracker: &Arc<Tracker>,
    build_side_result_ch: &Receiver<Chunk>,
    row_container: &mut HashRowContainer,
    outer_matched_status: &mut Vec<ConcurrentBitmap>,
) -> Result<(), ExecError> {
    let is_full_outer_join = hash_join_ctx.join_type == JoinType::FullOuter;
    let need_track_build_rows = hash_join_ctx.use_outer_to_build || is_full_outer_join;
    let build_filter: &[Expression] = if is_full_outer_join {
        &hash_join_ctx.full_outer_join_build_filter
    } else if hash_join_ctx.use_outer_to_build {
        &hash_join_ctx.outer_filter
    } else {
        &[]
    };
    let mut selected = Vec::new();
    while let Ok(mut chk) = build_side_result_ch.recv() {
        if finished.load(Ordering::SeqCst) {
            return Ok(());
        }
        if need_track_build_rows {
            let bit_map = ConcurrentBitmap::new(chk.num_rows() as isize);
            let bytes = bit_map.bytes_consumed();
            outer_matched_status.push(bit_map);
            mem_tracker.consume(bytes)?;
        }
        let put = if build_filter.is_empty() {
            row_container.put_chunk_selected(chk, None, &hash_join_ctx.is_null_eq)
        } else {
            selected = vectorized_filter_in_place(
                &hash_join_ctx.ctx,
                hash_join_ctx.vectorized,
                build_filter,
                &mut chk,
                std::mem::take(&mut selected),
            )?;
            row_container.put_chunk_selected(chk, Some(&selected), &hash_join_ctx.is_null_eq)
        };
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
        put?;
        // What the spill action's fallback, the cancellation, says.
        hash_join_ctx.memory.check()?;
    }
    Ok(())
}

/// Go `ProbeWorkerV1`.
struct ProbeWorkerV1<C> {
    worker_id: usize,
    hash_join_ctx: Arc<HashJoinCtxV1<C>>,
    joiners: ProbeJoiners,
    h_ctx: HashContext,
    build_side: SharedBuildSide,
    output: ProbeWorkerOutput,
    /// Go `buildSideRows`.
    build_side_rows: Vec<RowPtr>,
    /// Go `buildSideRowPtrs`.
    build_side_row_ptrs: Vec<RowPtr>,
}

/// The joined rows of a worker: Go's `joinResult` on its way through
/// `joinResultCh` and back through `joinChkResourceCh`.
struct ProbeWorkerOutput {
    base: HashJoinCtxBase,
    memory: StatementMemory,
    /// Go `joinChkResourceCh`.
    join_chk_resource_ch: (Sender<Chunk>, Receiver<Chunk>),
    /// Go `joinResult.chk`, while the worker has it.
    join_chk: Option<Chunk>,
    /// Go `waitTime`: how long the worker waited for its parent.
    wait_time: Duration,
}

impl ProbeWorkerOutput {
    /// The chunk joined rows go to.
    fn chk(&mut self) -> &mut Chunk {
        self.join_chk.as_mut().expect("a worker joins rows into a chunk")
    }

    /// Go `getNewJoinResult`; false when the join is closed.
    fn get_new_join_result(&mut self) -> bool {
        if self.join_chk.is_none() {
            self.join_chk = select_biased! {
                recv(self.base.close_ch) -> _ => None,
                recv(self.join_chk_resource_ch.1) -> chk => chk.ok(),
            };
        }
        self.join_chk.is_some()
    }

    /// Go `joinResultCh <- joinResult`.
    fn send(&mut self) -> bool {
        let Some(chk) = self.join_chk.take() else {
            return false;
        };
        self.base
            .join_result_ch
            .send(Ok(HashJoinWorkerResult { chk, src: self.join_chk_resource_ch.0.clone() }))
            .is_ok()
    }

    /// Go's last send of a worker: what its chunk still holds.
    fn send_rest(&mut self) {
        if self.join_chk.as_ref().is_some_and(|chk| chk.num_rows() > 0) {
            self.send();
        }
    }

    /// Go `sendingResult`.
    fn sending_result(&mut self) -> bool {
        let start = Instant::now();
        let ok = self.send() && self.get_new_join_result();
        self.wait_time += start.elapsed();
        ok
    }

    /// Go `sendingResultAndCheckSignal`, when the chunk is full; false when
    /// the join is closed.
    fn sending_result_and_check_signal(&mut self) -> Result<bool, ExecError> {
        if !self.chk().is_full() {
            return Ok(true);
        }
        if !self.sending_result() {
            return Ok(false);
        }
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/join/killedBeforeSendingResultSignalCheck",
            |value| {
                if value.bool() {
                    self.memory.sql_killer().send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
                }
            },
        );
        self.memory.check()?;
        Ok(true)
    }
}

/// Go's loops over `TryToMatchInners`: joins a probe row with the build rows
/// `rows` point to, all of them or, with `one`, up to the first match. Whether
/// one matched and whether one was NULL; `None` when the join is closed.
fn try_to_match_inners(
    joiner: &mut dyn Joiner,
    output: &mut ProbeWorkerOutput,
    chunks: &[Chunk],
    rows: &mut Vec<RowPtr>,
    probe_side_row: Row<'_>,
    opt: NAAJType,
    one: bool,
) -> Result<Option<(bool, bool)>, ExecError> {
    if rows.is_empty() {
        return Ok(Some((false, false)));
    }
    let mut iter = LendingIterator::RowPtr(Iterator4RowPtr::new(chunks, std::mem::take(rows)));
    iter.begin();
    let (mut has_match, mut has_null) = (false, false);
    let mut open = true;
    while open && iter.current().is_some() && !(one && has_match) {
        let (matched, is_null) = joiner.try_to_match_inners(probe_side_row, &mut iter, output.chk(), opt)?;
        iterator_error(&iter)?;
        has_match |= matched;
        has_null |= is_null;
        open = output.sending_result_and_check_signal()?;
    }
    if let LendingIterator::RowPtr(iter) = iter {
        *rows = iter.into_parts().0;
    }
    Ok(open.then_some((has_match, has_null)))
}

/// Go's loops over `TryToMatchOuters`: joins the build rows `rows` point to
/// with a probe row and marks the ones that matched. Whether one did; `None`
/// when the join is closed.
fn try_to_match_outers(
    joiner: &mut dyn Joiner,
    output: &mut ProbeWorkerOutput,
    outer_matched_status: &[ConcurrentBitmap],
    chunks: &[Chunk],
    (rows, row_ptrs): (&mut Vec<RowPtr>, &[RowPtr]),
    probe_side_row: Row<'_>,
) -> Result<Option<bool>, ExecError> {
    if rows.is_empty() {
        return Ok(Some(false));
    }
    let mut iter = LendingIterator::RowPtr(Iterator4RowPtr::new(chunks, std::mem::take(rows)));
    iter.begin();
    let mut outer_match_status = Vec::new();
    let mut row_ptrs = row_ptrs.iter();
    let mut has_match = false;
    let mut open = true;
    while open && iter.current().is_some() {
        joiner.try_to_match_outers(&mut iter, probe_side_row, output.chk(), &mut outer_match_status)?;
        iterator_error(&iter)?;
        for (status, ptr) in outer_match_status.iter().zip(row_ptrs.by_ref().take(outer_match_status.len())) {
            if *status == OuterRowStatusFlag::Matched {
                has_match = true;
                outer_matched_status[ptr.chk_idx as usize].set(ptr.row_idx as isize);
            }
        }
        open = output.sending_result_and_check_signal()?;
    }
    if let LendingIterator::RowPtr(iter) = iter {
        *rows = iter.into_parts().0;
    }
    Ok(open.then_some(has_match))
}

/// Go's kill check before a chunk's rows are joined, with its failpoint.
fn check_killed(memory: &StatementMemory, failpoint: &str) -> Result<(), ExecError> {
    let mut killed = memory.check().map_err(ExecError::from);
    tidb_failpoint::inject(failpoint, |value| {
        if value.bool() {
            killed = Err(ExecError::from(tidb_exeerrors::ERR_QUERY_INTERRUPTED.fast_gen_by_args(&[])));
        }
    });
    killed
}

impl<C> ProbeWorkerV1<C> {
    /// Go `handleUnmatchedRowsFromHashTable`: this worker's share of the build
    /// side's chunks.
    fn handle_unmatched_rows_from_hash_table(&mut self) -> Result<(), ExecError> {
        if !self.output.get_new_join_result() {
            return Ok(());
        }
        let Some(side) = self.build_side.get() else {
            return Ok(());
        };
        let joiner = self.joiners.build_miss_match_joiner();
        for i in (self.worker_id..side.row_container.num_chunks()).step_by(self.hash_join_ctx.concurrency) {
            let chk = side.row_container.get_chunk(i)?;
            for j in 0..chk.num_rows() {
                if !side.outer_matched_status[i].is_set(j as isize) {
                    joiner.on_miss_match(false, chk.get_row(j), self.output.chk());
                }
                if self.output.chk().is_full() && !self.output.sending_result() {
                    return Ok(());
                }
            }
        }
        self.output.send_rest();
        Ok(())
    }
}

impl<C: Columns> ProbeWorkerV1<C> {
    /// Go `runJoinWorker`.
    fn run_join_worker(
        &mut self,
        probe_chk_resource_ch: &Sender<ProbeChkResource>,
        probe_result_ch: &Receiver<Chunk>,
        stats: Option<&Mutex<HashJoinRuntimeStats>>,
    ) -> Result<(), ExecError> {
        let start = Instant::now();
        let mut probe_time = Duration::ZERO;
        let result = self.join_probe_side_results(probe_chk_resource_ch, probe_result_ch, &mut probe_time);
        if let Some(stats) = stats {
            stats.lock().unwrap().add_worker(start.elapsed(), probe_time);
        }
        result
    }

    fn join_probe_side_results(
        &mut self,
        probe_chk_resource_ch: &Sender<ProbeChkResource>,
        probe_result_ch: &Receiver<Chunk>,
        probe_time: &mut Duration,
    ) -> Result<(), ExecError> {
        let mut selected = Vec::with_capacity(tidb_chunk::chunk::INITIAL_CAPACITY);
        // The build side is there once the first probe chunk is.
        let mut row_container = None;
        while !self.output.base.finished.load(Ordering::SeqCst) {
            let probe_side_result = select_biased! {
                recv(self.output.base.close_ch) -> _ => return Ok(()),
                recv(probe_result_ch) -> chk => chk,
            };
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            let Ok(mut chk) = probe_side_result else {
                break;
            };
            let side = self.build_side.get().expect("the build side is built before it is probed");
            let rows = row_container.get_or_insert_with(|| RowContainerForProbe::new(Arc::clone(&side.row_container)));
            rows.start_chunk();
            let start = Instant::now();
            let waited = self.output.wait_time;
            let joined = if self.hash_join_ctx.use_outer_to_build {
                self.join2_chunk_for_outer_hash_join(&chk, rows)
            } else {
                self.join2_chunk(&mut chk, rows, &mut selected)
            };
            *probe_time += start.elapsed().saturating_sub(self.output.wait_time - waited);
            if !joined? {
                break;
            }
            chk.reset();
            let _ = probe_chk_resource_ch.send(ProbeChkResource { chk, dest: self.worker_id });
        }
        self.output.send_rest();
        Ok(())
    }

    /// Go `join2Chunk`; false when the join is closed.
    fn join2_chunk(
        &mut self,
        probe_side_chk: &mut Chunk,
        row_container: &mut RowContainerForProbe,
        selected: &mut Vec<bool>,
    ) -> Result<bool, ExecError> {
        let hash_join_ctx = Arc::clone(&self.hash_join_ctx);
        let is_full_outer_join = hash_join_ctx.join_type == JoinType::FullOuter;
        let probe_filter =
            if is_full_outer_join { &hash_join_ctx.full_outer_join_probe_filter } else { &hash_join_ctx.outer_filter };
        *selected = vectorized_filter_in_place(
            &hash_join_ctx.ctx,
            hash_join_ctx.vectorized,
            probe_filter,
            probe_side_chk,
            std::mem::take(selected),
        )?;
        let mut h_ctx = std::mem::take(&mut self.h_ctx);
        h_ctx.hash_chunk(probe_side_chk, Some(selected), &hash_join_ctx.is_null_eq)?;
        let is_na_aj = !h_ctx.na_key_col_idx.is_empty();
        check_killed(&self.output.memory, "github.com/pingcap/tidb/pkg/executor/join/killedInJoin2Chunk")?;
        let mut open = true;
        for (i, &selected) in selected.iter().enumerate() {
            let probe_row = probe_side_chk.get_row(i);
            open = if !selected || h_ctx.has_null[i] {
                self.joiners.joiner.on_miss_match(false, probe_row, self.output.chk());
                true
            } else if is_na_aj {
                self.join_naaj_match_probe_side_row2_chunk(i, probe_row, &h_ctx, row_container)?
            } else if is_full_outer_join {
                self.join_matched_probe_side_row2_chunk_for_full_join(i, probe_row, &h_ctx, row_container)?
            } else {
                self.join_matched_probe_side_row2_chunk(i, probe_row, &h_ctx, row_container)?
            } && self.output.sending_result_and_check_signal()?;
            if !open {
                break;
            }
        }
        self.h_ctx = h_ctx;
        Ok(open)
    }

    /// Go `join2ChunkForOuterHashJoin`: every probe row looks for the outer
    /// rows it matches.
    fn join2_chunk_for_outer_hash_join(
        &mut self,
        probe_side_chk: &Chunk,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        let mut h_ctx = std::mem::take(&mut self.h_ctx);
        h_ctx.hash_chunk(probe_side_chk, None, &[])?;
        check_killed(
            &self.output.memory,
            "github.com/pingcap/tidb/pkg/executor/join/killedInJoin2ChunkForOuterHashJoin",
        )?;
        let mut open = true;
        for i in 0..probe_side_chk.num_rows() {
            let probe_row = probe_side_chk.get_row(i);
            open = self.join_matched_probe_side_row2_chunk_for_outer_hash_join(i, probe_row, &h_ctx, row_container)?
                && self.output.sending_result_and_check_signal()?;
            if !open {
                break;
            }
        }
        self.h_ctx = h_ctx;
        Ok(open)
    }

    /// Go `joinMatchedProbeSideRow2Chunk`.
    fn join_matched_probe_side_row2_chunk(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        let probe_key = h_ctx.hash_vals[row_idx].sum64();
        let joiner = &mut *self.joiners.joiner;
        let rows = &mut self.build_side_rows;
        if joiner.is_semi_join_without_condition() {
            rows.clear();
            rows.extend(row_container.get_one_matched_row(probe_key, probe_side_row, h_ctx)?);
        } else {
            row_container.get_matched_rows_and_ptrs(probe_key, probe_side_row, h_ctx, rows, None)?;
        }
        let matched = try_to_match_inners(
            joiner,
            &mut self.output,
            row_container.chunks(),
            rows,
            probe_side_row,
            NAAJType::Unknown,
            false,
        )?;
        let Some((has_match, has_null)) = matched else {
            return Ok(false);
        };
        if !has_match {
            joiner.on_miss_match(has_null, probe_side_row, self.output.chk());
        }
        Ok(true)
    }

    /// Finds the build rows a probe row matches and marks them: the search of
    /// Go's `joinMatchedProbeSideRow2ChunkForOuterHashJoin` and `…ForFullJoin`.
    fn match_outers(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<Option<bool>, ExecError> {
        let (rows, row_ptrs) = (&mut self.build_side_rows, &mut self.build_side_row_ptrs);
        let probe_key = h_ctx.hash_vals[row_idx].sum64();
        row_container.get_matched_rows_and_ptrs(probe_key, probe_side_row, h_ctx, rows, Some(row_ptrs))?;
        let side = self.build_side.get().expect("the build side is built before it is probed");
        try_to_match_outers(
            self.joiners.build_miss_match_joiner(),
            &mut self.output,
            &side.outer_matched_status,
            row_container.chunks(),
            (rows, row_ptrs),
            probe_side_row,
        )
    }

    /// Go `joinMatchedProbeSideRow2ChunkForOuterHashJoin`.
    fn join_matched_probe_side_row2_chunk_for_outer_hash_join(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        Ok(self.match_outers(row_idx, probe_side_row, h_ctx, row_container)?.is_some())
    }

    /// Go `joinMatchedProbeSideRow2ChunkForFullJoin`.
    fn join_matched_probe_side_row2_chunk_for_full_join(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        let Some(has_match) = self.match_outers(row_idx, probe_side_row, h_ctx, row_container)? else {
            return Ok(false);
        };
        if !has_match {
            self.joiners.joiner.on_miss_match(false, probe_side_row, self.output.chk());
        }
        Ok(true)
    }

    /// Go `joinNAAJMatchProbeSideRow2Chunk`.
    fn join_naaj_match_probe_side_row2_chunk(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        if !self.hash_join_ctx.is_null_aware {
            return Ok(false);
        }
        match self.hash_join_ctx.join_type {
            JoinType::AntiSemiJoin => {
                self.join_naasj_match_probe_side_row2_chunk(row_idx, probe_side_row, h_ctx, row_container)
            }
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                self.join_na_outer_semi_match_probe_side_row2_chunk(row_idx, probe_side_row, h_ctx, row_container)
            }
            _ => Ok(false),
        }
    }

    /// Go `joinNAASJMatchProbeSideRow2Chunk`: `NOT IN` as an anti semi join.
    /// For it NULL and true are the same, "matched", and the null bucket is
    /// looked at first because one row there may settle the probe row.
    fn join_naasj_match_probe_side_row2_chunk(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        let rows = &mut self.build_side_rows;
        let null_bits = h_ctx.na_null_bits(row_idx);
        row_container.get_null_bucket_rows(h_ctx, probe_side_row, null_bits, rows)?;
        let (joiner, output) = (&mut *self.joiners.joiner, &mut self.output);
        let opt = NAAJType::Unknown;
        match try_to_match_inners(joiner, output, row_container.chunks(), rows, probe_side_row, opt, true)? {
            Some((false, _)) => {}
            settled => return Ok(settled.is_some()),
        }
        if null_bits.is_none() {
            // The same key, all of it not NULL: a valid `x NOT IN (y set)`
            // needs no match here.
            let probe_key = h_ctx.hash_vals[row_idx].sum64();
            row_container.get_matched_rows_and_ptrs(probe_key, probe_side_row, h_ctx, rows, None)?;
        } else {
            row_container.get_all_matched_rows(h_ctx, probe_side_row, null_bits, rows)?;
        }
        match try_to_match_inners(joiner, output, row_container.chunks(), rows, probe_side_row, opt, true)? {
            Some((false, _)) => joiner.on_miss_match(false, probe_side_row, output.chk()),
            settled => return Ok(settled.is_some()),
        }
        Ok(true)
    }

    /// Go `joinNAOuterSemiMatchProbeSideRow2Chunk`: `NOT IN` and `IN` whose
    /// value is wanted. A probe row without NULL looks at its key first, which
    /// decides true or false, then at the null bucket, which decides NULL; one
    /// with a NULL looks at the null bucket and then at every other row.
    fn join_na_outer_semi_match_probe_side_row2_chunk(
        &mut self,
        row_idx: usize,
        probe_side_row: Row<'_>,
        h_ctx: &HashContext,
        row_container: &mut RowContainerForProbe,
    ) -> Result<bool, ExecError> {
        let rows = &mut self.build_side_rows;
        let null_bits = h_ctx.na_null_bits(row_idx);
        let (joiner, output) = (&mut *self.joiners.joiner, &mut self.output);
        let opt = if null_bits.is_none() {
            let probe_key = h_ctx.hash_vals[row_idx].sum64();
            row_container.get_matched_rows_and_ptrs(probe_key, probe_side_row, h_ctx, rows, None)?;
            NAAJType::LeftNotNullRightNotNull
        } else {
            row_container.get_null_bucket_rows(h_ctx, probe_side_row, null_bits, rows)?;
            NAAJType::LeftHasNullRightHasNull
        };
        match try_to_match_inners(joiner, output, row_container.chunks(), rows, probe_side_row, opt, true)? {
            Some((false, _)) => {}
            settled => return Ok(settled.is_some()),
        }
        let opt = if null_bits.is_none() {
            row_container.get_null_bucket_rows(h_ctx, probe_side_row, null_bits, rows)?;
            NAAJType::LeftNotNullRightHasNull
        } else {
            row_container.get_all_matched_rows(h_ctx, probe_side_row, null_bits, rows)?;
            NAAJType::LeftHasNullRightNotNull
        };
        match try_to_match_inners(joiner, output, row_container.chunks(), rows, probe_side_row, opt, true)? {
            Some((false, _)) => joiner.on_miss_match(false, probe_side_row, output.chk()),
            settled => return Ok(settled.is_some()),
        }
        Ok(true)
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> Executor for HashJoinV1Exec<C> {
    /// Go `Open`.
    fn open(&mut self) -> Result<(), ExecError> {
        for child in self.children.iter_mut().flatten() {
            child.open()?;
        }
        self.open_self();
        Ok(())
    }

    /// Go `Next`.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if self.run.is_none() {
            self.run = Some(self.fetch_and_probe_hash_table()?);
        }
        let run = self.run.as_ref().expect("the goroutines are started");
        if self.hash_join_ctx.is_outer_join {
            run.required_rows.store(req.required_rows(), Ordering::SeqCst);
        }
        match run.join_result_ch.recv() {
            Err(_) => Ok(()),
            Ok(Err(error)) => {
                run.finished.store(true, Ordering::SeqCst);
                Err(error)
            }
            Ok(Ok(HashJoinWorkerResult { mut chk, src })) => {
                req.swap_columns(&mut chk);
                let _ = src.send(chk);
                Ok(())
            }
        }
    }

    /// Go `Close`.
    fn close(&mut self) -> Result<(), ExecError> {
        if let Some(run) = self.run.take() {
            self.close_run(run);
        }
        IS_CHILD_CLOSE_CALLED_FOR_TEST.store(true, Ordering::SeqCst);
        let mut closed = Ok(());
        for child in self.children.iter_mut().flatten() {
            let child_closed = child.close();
            closed = closed.and(child_closed);
        }
        self.register_stats();
        closed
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

impl<C> Drop for HashJoinV1Exec<C> {
    /// A join dropped without its `Close` lets its goroutines go.
    fn drop(&mut self) {
        if let Some(run) = self.run.take() {
            let HashJoinRun { close_ch, finished, join_result_ch, waiter_wg, .. } = run;
            drop(close_ch);
            finished.store(true, Ordering::SeqCst);
            drop(join_result_ch);
            waiter_wg.wait();
        }
    }
}

#[cfg(test)]
#[path = "hash_join_v1_tests.rs"]
pub(crate) mod tests;

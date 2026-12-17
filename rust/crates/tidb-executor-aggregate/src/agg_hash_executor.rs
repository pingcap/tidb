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

//! Go `pkg/executor/aggregate/agg_hash_executor.go`: `HashAggExec`, over
//! Go's `aggfuncs`.
//!
//! The serial `unparallelExec` (an aggregate-local ORDER BY, or both
//! concurrencies 1) keeps one `AggPartialResultMapper` and spills the rows of
//! groups it does not hold once the spill action raises `inSpillMode`. The
//! parallel path is Go's: a data fetcher, `partialConcurrency` partial
//! workers that each shuffle one mapper to every final worker, and
//! `finalConcurrency` final workers that merge and send -- each a thread, as
//! each is a goroutine in Go, connected by Go's channels.

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Instant;

use tidb_goruntime::goroutine::GiveBack;
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::select;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::{new_agg_partial_result_mapper, AggFunc, AggPartialResultMapper, PartialResult};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_goruntime::GoString;
use tidb_memory::{ActionOnExceed, ArcAction, Tracker};
use tidb_set::StringSetWithMemoryUsage;
use tidb_variable::mem_quota::StatementMemory;

use crate::agg_hash_base_worker::BaseHashAggWorker;
use crate::agg_hash_final_worker::HashAggFinalWorker;
use crate::agg_hash_partial_worker::{HashAggInput, HashAggPartialWorker, PartialWorkerSpillState};
use crate::agg_spill::{AggSpillDiskAction, ParallelAggSpillDiskAction, ParallelHashAggSpillHelper};
use crate::agg_util::{get_group_key, get_group_key_mem_usage, recover_hash_agg, AfFinalResult, GroupKeys, WaitGroup};
use crate::stats::HashAggRuntimeStats;

/// The construction a `HashAggExec` needs from Go's executor builder.
pub struct HashAggExecBuild {
    /// Go `PartialAggFuncs`: every function in the unparallel path, the
    /// partial halves in the parallel one.
    pub partial_agg_funcs: Vec<Box<dyn AggFunc>>,
    /// Go `FinalAggFuncs`.
    pub final_agg_funcs: Vec<Box<dyn AggFunc>>,
    /// Go `GroupByItems`.
    pub group_by_items: Vec<Expression>,
    /// Go `DefaultVal`.
    pub default_val: Option<Chunk>,
    /// Go `IsUnparallelExec`.
    pub is_unparallel_exec: bool,
    /// Go `HasDistinct`.
    pub has_distinct: bool,
    /// Go `HashAggPartialConcurrency()` and `HashAggFinalConcurrency()`.
    pub partial_concurrency: usize,
    pub final_concurrency: usize,
    /// Go `TrackAggregateMemoryUsage`.
    pub track_aggregate_memory_usage: bool,
    /// Go `EnableParallelHashaggSpill`.
    pub enable_parallel_hashagg_spill: bool,
}

/// The parallel path's channels and workers between `Open` and `Close`.
struct ParallelExec<C: Columns + Send + Sync + 'static> {
    /// Go `finishCh`; dropping it is Go's `close(e.finishCh)`.
    finish_ch: Option<Sender<()>>,
    final_output_ch: Receiver<AfFinalResult>,
    /// The workers and the fetcher's ends, started by the first `Next`.
    pending: Option<PendingWorkers<C>>,
    /// The child while the fetcher owns it: Go's `fetchChildData` calls
    /// `exec.Next(e.Children(0))` and the executor does not touch the child
    /// until `Close` has drained `finalOutputCh`, which closes only after
    /// the fetcher ends. The fetcher gives it back when it ends.
    child_back: Option<Receiver<Box<dyn Executor>>>,
}

struct PendingWorkers<C: Columns + Send + Sync + 'static> {
    input_ch: Receiver<HashAggInput>,
    partial_input_chs: Vec<Sender<Option<Chunk>>>,
    final_output_sender: Sender<AfFinalResult>,
    finish_rx: Receiver<()>,
    partial_workers: Vec<HashAggPartialWorker<C>>,
    final_workers: Vec<HashAggFinalWorker<C>>,
    partial_states: Vec<Arc<Mutex<PartialWorkerSpillState>>>,
    inflight_chunk_sync: Arc<WaitGroup>,
}

/// Go `HashAggExec`.
pub struct HashAggExec<C: Columns + Send + Sync + 'static> {
    meta: ExecutorMeta,
    /// `None` while the parallel path's fetcher owns it
    /// ([`ParallelExec::child_back`]).
    child: Option<Box<dyn Executor>>,
    child_schema: Schema,
    child_field_types: Vec<FieldType>,
    ctx: Arc<C>,
    memory: StatementMemory,

    partial_agg_funcs: Arc<Vec<Box<dyn AggFunc>>>,
    final_agg_funcs: Arc<Vec<Box<dyn AggFunc>>>,
    group_by_items: Arc<Vec<Expression>>,
    default_val: Option<Chunk>,
    /// Go `IsChildReturnEmpty`.
    is_child_return_empty: bool,
    is_unparallel_exec: bool,
    has_distinct: bool,
    partial_concurrency: usize,
    final_concurrency: usize,
    track_aggregate_memory_usage: bool,

    // The unparallel path.
    partial_result_map: AggPartialResultMapper,
    group_set: StringSetWithMemoryUsage,
    group_keys: Vec<GoString>,
    cursor_4_group_key: usize,
    group_key_buffer: GroupKeys,
    child_result: Chunk,
    prepared: bool,
    executed: bool,
    data_in_disk: Option<DataInDiskByChunks>,
    num_of_spilled_chks: usize,
    offset_of_spilled_chks: usize,
    /// Go `inSpillMode`, raised by the spill action.
    in_spill_mode: Arc<AtomicBool>,
    is_child_drained: bool,
    tmp_chk_for_spill: Chunk,
    spill_action: Option<Arc<AggSpillDiskAction>>,

    // The parallel path.
    parallel: Option<ParallelExec<C>>,
    parallel_exec_valid: bool,
    enable_parallel_hashagg_spill: bool,
    spill_helper: Option<Arc<ParallelHashAggSpillHelper>>,
    parallel_agg_spill_action: Option<Arc<ParallelAggSpillDiskAction>>,
    /// Remaining groups from a single-chunk inline parallel execution when the
    /// output exceeds one chunk's capacity.
    inline_remaining: Vec<Vec<PartialResult>>,
    inline_remaining_cursor: usize,
    inline_virtual_remaining: usize,

    mem_tracker: Arc<Tracker>,
    /// Go `e.diskTracker`: nil until the executor may spill.
    disk_tracker: Option<Arc<tidb_disk::Tracker>>,
    stats: Option<Arc<HashAggRuntimeStats>>,
    /// Go `hashStateStats`: the groups this `Open` admitted to its hash
    /// structures, when runtime stats are collected.
    hash_state_stats: Option<Arc<tidb_execdetails::runtime_stats::HashStateRuntimeStats>>,
    runtime_stats: Option<(Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>, i64)>,
}

impl<C: Columns + Send + Sync + 'static> HashAggExec<C> {
    /// Go `buildHashAggFromChildExec`'s executor.
    #[must_use]
    pub fn new(meta: ExecutorMeta, child: Box<dyn Executor>, ctx: C, memory: StatementMemory, build: HashAggExecBuild) -> Self {
        let child_schema = child.schema().clone();
        let child_field_types = child.ret_field_types().to_vec();
        // Go leaves `childResult` and `tmpChkForSpill` nil until
        // `initForUnparallelExec` takes them from the pool; a parallel
        // aggregate never does.
        let child_result = Chunk::new(&child_field_types, 0, 0);
        let tmp_chk_for_spill = Chunk::new(&child_field_types, 0, 0);
        let mem_tracker = memory.operator_tracker(meta.id());
        Self {
            meta,
            child: Some(child),
            child_schema,
            child_field_types,
            ctx: Arc::new(ctx),
            memory,
            partial_agg_funcs: Arc::new(build.partial_agg_funcs),
            final_agg_funcs: Arc::new(build.final_agg_funcs),
            group_by_items: Arc::new(build.group_by_items),
            default_val: build.default_val,
            is_child_return_empty: true,
            is_unparallel_exec: build.is_unparallel_exec,
            has_distinct: build.has_distinct,
            partial_concurrency: build.partial_concurrency,
            final_concurrency: build.final_concurrency,
            track_aggregate_memory_usage: build.track_aggregate_memory_usage,
            partial_result_map: new_agg_partial_result_mapper(),
            group_set: StringSetWithMemoryUsage::new(std::iter::empty::<GoString>()).0,
            group_keys: Vec::new(),
            cursor_4_group_key: 0,
            group_key_buffer: GroupKeys::new(),
            child_result,
            prepared: false,
            executed: false,
            data_in_disk: None,
            num_of_spilled_chks: 0,
            offset_of_spilled_chks: 0,
            in_spill_mode: Arc::new(AtomicBool::new(false)),
            is_child_drained: false,
            tmp_chk_for_spill,
            spill_action: None,
            parallel: None,
            parallel_exec_valid: false,
            enable_parallel_hashagg_spill: build.enable_parallel_hashagg_spill,
            spill_helper: None,
            parallel_agg_spill_action: None,
            inline_remaining: Vec::new(),
            inline_remaining_cursor: 0,
            inline_virtual_remaining: 0,
            mem_tracker,
            disk_tracker: None,
            stats: None,
            hash_state_stats: None,
            runtime_stats: None,
        }
    }

    /// Go `StmtCtx.RuntimeStatsColl` and the plan `Close` registers
    /// `HashAggRuntimeStats` on.
    pub fn set_runtime_stats(&mut self, source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>, plan_id: i64) {
        self.runtime_stats = source.map(|source| (source, plan_id));
    }

    fn stmt_child(&mut self) -> &mut Box<dyn Executor> {
        self.child.as_mut().expect("the executor owns its child outside the parallel run")
    }

    /// Go `OpenSelf`: the executor opened over its already open child
    /// (Go's index join builds one over each task's reader).
    ///
    /// # Errors
    /// As Go's.
    pub fn open_self(&mut self) -> Result<(), ExecError> {
        self.prepared = false;
        if self.runtime_stats.is_some() {
            self.hash_state_stats = Some(Arc::new(tidb_execdetails::runtime_stats::HashStateRuntimeStats::new()));
        }
        self.mem_tracker.reset();
        if self.track_aggregate_memory_usage {
            self.mem_tracker.attach_to(self.memory.stmt_tracker());
        }
        if self.is_unparallel_exec {
            self.init_for_unparallel_exec()?;
            return Ok(());
        }
        if self.partial_concurrency == 0 || self.final_concurrency == 0 {
            return Err(ExecError::internal("partialConcurrency or finalConcurrency is 0"));
        }
        self.is_child_return_empty = true;
        self.executed = false;
        self.parallel = None;
        self.parallel_exec_valid = false;
        self.stats = None;
        self.inline_remaining.clear();
        self.inline_remaining_cursor = 0;
        self.inline_virtual_remaining = 0;
        Ok(())
    }

    /// Go `initForUnparallelExec`.
    fn init_for_unparallel_exec(&mut self) -> Result<(), ExecError> {
        let (group_set, set_size) = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>());
        self.group_set = group_set;
        self.partial_result_map = new_agg_partial_result_mapper();
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
        self.mem_tracker.consume(self.partial_result_map.bytes() as i64 + set_size)?;
        self.group_key_buffer = GroupKeys::new();
        let child_result = self.stmt_child().new_chunk();
        self.child_result = child_result;
        self.mem_tracker.consume(self.child_result.memory_usage())?;

        self.offset_of_spilled_chks = 0;
        self.num_of_spilled_chks = 0;
        self.executed = false;
        self.is_child_drained = false;
        let data_in_disk = DataInDiskByChunks::new(self.child_field_types.clone(), "", self.memory.spill_storage());
        let tmp_chk_for_spill = self.stmt_child().new_chunk();
        self.tmp_chk_for_spill = tmp_chk_for_spill;
        if self.track_aggregate_memory_usage && self.memory.tmp_storage_on_oom() {
            let disk_tracker = self.reset_disk_tracker();
            disk_tracker.attach_to(self.memory.stmt_disk_tracker());
            data_in_disk.disk_tracker().attach_to(&disk_tracker);
            let (action, in_spill_mode) = AggSpillDiskAction::new(&self.mem_tracker);
            self.in_spill_mode = in_spill_mode;
            self.memory.session_tracker().fallback_old_and_set_new_action_for_soft_limit(Arc::clone(&action) as ArcAction);
            self.spill_action = Some(action);
        }
        self.data_in_disk = Some(data_in_disk);
        Ok(())
    }

    /// Go `initForParallelExec`, `initPartialWorkers` and `initFinalWorkers`.
    /// Go `if e.diskTracker != nil { e.diskTracker.Reset() } else {
    /// e.diskTracker = disk.NewTracker(e.ID(), -1) }`.
    fn reset_disk_tracker(&mut self) -> Arc<tidb_disk::Tracker> {
        match &self.disk_tracker {
            Some(tracker) => {
                tracker.reset();
                Arc::clone(tracker)
            }
            None => {
                let tracker = self.memory.new_operator_disk_tracker(self.meta.id());
                self.disk_tracker = Some(Arc::clone(&tracker));
                tracker
            }
        }
    }

    fn init_for_parallel_exec(&mut self) -> Result<(), ExecError> {
        let (partial_concurrency, final_concurrency) = (self.partial_concurrency, self.final_concurrency);
        if partial_concurrency == 0 || final_concurrency == 0 {
            return Err(ExecError::internal("partialConcurrency or finalConcurrency is 0"));
        }
        self.is_child_return_empty = true;
        let (final_output_sender, final_output_ch) = bounded(final_concurrency + partial_concurrency + 1);
        let (input_sender, input_ch) = bounded::<HashAggInput>(partial_concurrency);
        let (finish_sender, finish_rx) = bounded::<()>(1);
        let partial_input: Vec<(Sender<Option<Chunk>>, Receiver<Option<Chunk>>)> = (0..partial_concurrency).map(|_| bounded(1)).collect();
        let partial_output: Vec<(Sender<AggPartialResultMapper>, Receiver<AggPartialResultMapper>)> =
            (0..final_concurrency).map(|_| bounded(partial_concurrency)).collect();

        let inflight_chunk_sync = WaitGroup::new(0);
        let is_tracker_enabled = self.track_aggregate_memory_usage && self.memory.tmp_storage_on_oom();
        // The intermediate results spill too: one more column.
        let base_ret_type_num = self.meta.ret_field_types().len();
        let mut spill_chunk_field_types = vec![FieldType::new(tidb_datatype::FieldTypeCode::VarString); base_ret_type_num];
        spill_chunk_field_types.push(FieldType::new(tidb_datatype::FieldTypeCode::String));
        let spill_helper = Arc::new(ParallelHashAggSpillHelper::new(
            &self.mem_tracker,
            Arc::clone(&self.partial_agg_funcs),
            Arc::clone(&self.final_agg_funcs),
            spill_chunk_field_types,
            self.meta.init_cap(),
            self.meta.max_chunk_size(),
            self.memory.spill_storage(),
        )?);
        if is_tracker_enabled && self.enable_parallel_hashagg_spill {
            let disk_tracker = self.reset_disk_tracker();
            disk_tracker.attach_to(self.memory.stmt_disk_tracker());
            *spill_helper.disk_tracker.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(disk_tracker);
            let action = ParallelAggSpillDiskAction::new_for_helper(&self.mem_tracker, Arc::clone(&spill_helper));
            self.memory.session_tracker().fallback_old_and_set_new_action_for_soft_limit(Arc::clone(&action) as ArcAction);
            self.parallel_agg_spill_action = Some(action);
        }
        self.spill_helper = Some(Arc::clone(&spill_helper));

        // Go `initRuntimeStats`.
        // Go appends each worker's stats here, on Open's goroutine; they are
        // shared once Open is done.
        let mut stats = self.runtime_stats.as_ref().map(|_| HashAggRuntimeStats::new(partial_concurrency, final_concurrency));

        let max_chunk_size = self.meta.max_chunk_size();
        let mut mem_usage = 0;
        let mut partial_workers = Vec::with_capacity(partial_concurrency);
        let mut partial_states = Vec::with_capacity(partial_concurrency);
        for (id_for_test, (sender, receiver)) in partial_input.iter().enumerate() {
            let mut partial_results_map = Vec::with_capacity(final_concurrency);
            let mut sz = 0;
            for _ in 0..final_concurrency {
                let r = new_agg_partial_result_mapper();
                sz += r.bytes() as i64;
                partial_results_map.push(r);
            }
            let mut base = BaseHashAggWorker::new(finish_rx.clone(), Arc::clone(&self.partial_agg_funcs), max_chunk_size, Arc::clone(&self.mem_tracker));
            base.stats = stats.as_mut().map(HashAggRuntimeStats::partial_worker);
            // Go `e.NewChunkWithCapacity(e.Children(0).RetFieldTypes(), 0,
            // e.MaxChunkSize())`: the executor's `AllocPool`.
            let chk = self.meta.new_chunk_with_capacity(&self.child_field_types, 0, max_chunk_size);
            mem_usage += chk.memory_usage();
            let state = Arc::new(Mutex::new(PartialWorkerSpillState::new(partial_results_map)));
            partial_states.push(Arc::clone(&state));
            let mut worker = HashAggPartialWorker {
                partial_result_num_in_row: 0,
                state,
                spill_helper: Arc::clone(&spill_helper),
                inflight_chunk_sync: Arc::clone(&inflight_chunk_sync),
                input_closed: false,
                holding_inflight: false,
                id_for_test,
                base,
                ctx: Arc::clone(&self.ctx),
                input_ch: receiver.clone(),
                input_ch_sender: sender.clone(),
                output_chs: partial_output.iter().map(|(sender, _)| sender.clone()).collect(),
                global_output_ch: final_output_sender.clone(),
                give_back_ch: input_sender.clone(),
                group_by_items: Arc::clone(&self.group_by_items),
                group_key_buf: GroupKeys::new(),
                chk,
            };
            worker.partial_result_num_in_row = worker.base.get_partial_result_slice_len_consider_byte_align();
            // There is a bucket in each empty mapper.
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );
            self.mem_tracker.consume(sz)?;
            let input = HashAggInput { chk: Chunk::new(&self.child_field_types, 0, max_chunk_size), give_back_ch: sender.clone() };
            mem_usage += input.chk.memory_usage();
            input_sender.send(input).expect("inputCh holds one input per partial worker");
            partial_workers.push(worker);
        }
        self.mem_tracker.consume(mem_usage)?;

        let mut final_workers = Vec::with_capacity(final_concurrency);
        for (_, receiver) in &partial_output {
            let mut base = BaseHashAggWorker::new(finish_rx.clone(), Arc::clone(&self.final_agg_funcs), max_chunk_size, Arc::clone(&self.mem_tracker));
            base.stats = stats.as_mut().map(HashAggRuntimeStats::final_worker);
            let partial_result_map = new_agg_partial_result_mapper();
            // There is a bucket in the empty mapper.
            self.mem_tracker.consume(partial_result_map.bytes() as i64)?;
            let (holder_sender, holder_receiver) = bounded(1);
            holder_sender.send(Chunk::new(self.meta.ret_field_types(), 0, max_chunk_size)).expect("an empty holder channel");
            final_workers.push(HashAggFinalWorker {
                base,
                ctx: Arc::clone(&self.ctx),
                partial_result_map,
                input_ch: receiver.clone(),
                output_ch: final_output_sender.clone(),
                final_result_holder_ch: holder_receiver,
                final_result_holder_sender: holder_sender,
                spill_helper: Arc::clone(&spill_helper),
                restored_agg_result_mapper_mem: 0,
                hash_state_stats: self.hash_state_stats.clone(),
            });
        }
        self.parallel = Some(ParallelExec {
            finish_ch: Some(finish_sender),
            final_output_ch,
            pending: Some(PendingWorkers {
                input_ch,
                partial_input_chs: partial_input.into_iter().map(|(sender, _)| sender).collect(),
                final_output_sender,
                finish_rx,
                partial_workers,
                final_workers,
                partial_states,
                inflight_chunk_sync,
            }),
            child_back: None,
        });
        self.stats = stats.map(Arc::new);
        self.parallel_exec_valid = true;
        self.executed = false;
        Ok(())
    }

    /// Go `prepare4ParallelExec`: the fetcher, the partial workers and the
    /// final workers, each on its own lane (Go's goroutine).
    fn prepare_4_parallel_exec(&mut self, prefetched: Vec<Chunk>) {
        let Some(pending) = self.parallel.as_mut().and_then(|parallel| parallel.pending.take()) else {
            return;
        };
        let PendingWorkers { input_ch, partial_input_chs, final_output_sender, finish_rx, partial_workers, final_workers, partial_states, inflight_chunk_sync } = pending;
        let spill_helper = Arc::clone(self.spill_helper.as_ref().expect("the parallel path has its spill helper"));

        // Go `fetchChildData`.
        let (child_tx, child_rx) = bounded::<Box<dyn Executor>>(1);
        if let Some(parallel) = self.parallel.as_mut() {
            parallel.child_back = Some(child_rx);
        }
        // The fetcher's hold on the child: however the fetcher ends, the
        // child goes back.
        let fetcher_child = GiveBack::new(
            self.child.take().expect("the executor owns its child before the parallel run"),
            move |child| {
                let _ = child_tx.send(child);
            },
        );
        let fetcher = {
            let mut fetcher_child = fetcher_child;
            let mut prefetched = prefetched.into_iter();
            let mem_tracker = Arc::clone(&self.mem_tracker);
            let finish_rx = finish_rx.clone();
            let input_ch = input_ch.clone();
            let final_output_sender = final_output_sender.clone();
            // Go hands the fetcher `ctx`: its child's regions open under
            // this `Next`'s.
            let span = tidb_tracing::current_span();
            let inflight_chunk_sync = Arc::clone(&inflight_chunk_sync);
            let spill_helper = Arc::clone(&spill_helper);
            let agg_funcs = Arc::clone(&self.partial_agg_funcs);
            // Go `spill`: every partial worker's maps to disk, in parallel.
            let spill = {
                let spill_helper = Arc::clone(&spill_helper);
                let mem_tracker = Arc::clone(&mem_tracker);
                let final_output_sender = final_output_sender.clone();
                let partial_states = partial_states.clone();
                move || {
                    spill_helper.set_in_spilling();
                    let handles: Vec<_> = partial_states
                        .iter()
                        .map(|state| {
                            let (state, agg_funcs, spill_helper, mem_tracker, final_output_sender) =
                                (Arc::clone(state), Arc::clone(&agg_funcs), Arc::clone(&spill_helper), Arc::clone(&mem_tracker), final_output_sender.clone());
                            tidb_goruntime::worker_pool::spawn_lane("hashagg-spill", move || {
                                let output = final_output_sender.clone();
                                recover_hash_agg(&output, || {
                                    let mut state = state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                                    if let Err(error) = state.spill_data_to_disk(&agg_funcs, &spill_helper, &mem_tracker) {
                                        let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
                                        spill_helper.set_error();
                                    }
                                });
                            })
                        })
                        .collect();
                    for handle in handles {
                        let _ = handle.recv();
                    }
                    spill_helper.set_spill_triggered();
                }
            };
            move || {
                let _span = tidb_tracing::with_thread_span(span);
                let output = final_output_sender.clone();
                recover_hash_agg(&output, || loop {
                    let mut input = select! {
                        recv(finish_rx) -> _ => break,
                        recv(input_ch) -> input => match input {
                            Ok(input) => input,
                            Err(_) => break,
                        },
                    };
                    let m_size = input.chk.memory_usage();
                    if let Some(prefetched_chk) = prefetched.next() {
                        input.chk = prefetched_chk;
                    } else {
                        let result = fetcher_child.get_mut().next(&mut input.chk);
                        if let Err(error) = result {
                            let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(error), give_back_ch: None });
                            let _ = mem_tracker.consume(-m_size);
                            break;
                        }
                    }
                    if input.chk.num_rows() == 0 {
                        let _ = mem_tracker.consume(-m_size);
                        break;
                    }
                    tidb_failpoint::eval(
                        "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
                    );
                    // Go `recoveryHashAgg`: a kill met here is the fetcher's
                    // error on `finalOutputCh`.
                    if let Err(stop) = mem_tracker.consume(input.chk.memory_usage() - m_size) {
                        let _ = final_output_sender.send(AfFinalResult { chk: None, err: Some(stop.into()), give_back_ch: None });
                        break;
                    }
                    inflight_chunk_sync.add();
                    let _ = input.give_back_ch.send(Some(input.chk));
                    // Go `spillIfNeed`.
                    if spill_helper.check_error() {
                        let _ = mem_tracker.consume(-m_size);
                        break;
                    }
                    if spill_helper.check_need_spill() {
                        // Wait for every partial worker to finish its chunk.
                        inflight_chunk_sync.wait();
                        spill();
                    }
                });
                // Wait for every partial worker to finish its chunk.
                inflight_chunk_sync.wait();
                if !spill_helper.is_no_spill() && !spill_helper.check_error() {
                    // Spill the remaining data.
                    spill();
                    for state in &partial_states {
                        let ios = std::mem::take(&mut state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).spilled_chunks_io);
                        spill_helper.add_list_in_disks(ios);
                    }
                }
                // An error may leave disk files open.
                for state in &partial_states {
                    for io in &mut state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).spilled_chunks_io {
                        io.close();
                    }
                }
                // Go `close(e.partialInputChs[i])`.
                for partial_input_ch in partial_input_chs {
                    let _ = partial_input_ch.send(None);
                }
            }
        };
        tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-fetch", fetcher);

        let partial_wait_group = WaitGroup::new(partial_workers.len());
        let partial_start = Instant::now();
        for worker in partial_workers {
            let wait_group = Arc::clone(&partial_wait_group);
            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-partial", move || {
                worker.run();
                wait_group.done();
            });
        }
        // Go `waitPartialWorkerAndCloseOutputChs`: the inputs left in
        // `inputCh` release their chunks.
        {
            let wait_group = Arc::clone(&partial_wait_group);
            let mem_tracker = Arc::clone(&self.mem_tracker);
            let stats = self.stats.clone();
            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-wait", move || {
                wait_group.wait();
                while let Ok(input) = input_ch.try_recv() {
                    let _ = mem_tracker.consume(-input.chk.memory_usage());
                }
                if let Some(stats) = stats {
                    stats.add_partial_wall_time(partial_start);
                }
            });
        }

        let final_wait_group = WaitGroup::new(final_workers.len());
        let final_start = Instant::now();
        for worker in final_workers {
            let wait_group = Arc::clone(&final_wait_group);
            let partial_wait_group = Arc::clone(&partial_wait_group);
            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-final", move || {
                // Go: a final worker starts once every partial worker ends.
                partial_wait_group.wait();
                worker.run();
                wait_group.done();
            });
        }
        if let Some(stats) = self.stats.clone() {
            let wait_group = Arc::clone(&final_wait_group);
            tidb_goruntime::worker_pool::spawn_lane_detached("hashagg-wait", move || {
                wait_group.wait();
                stats.add_final_wall_time(final_start);
            });
        }
        drop(final_output_sender);
    }

    /// Executes a single-chunk input directly on the caller goroutine using
    /// one hash map and both `partial_agg_funcs` + `final_agg_funcs`, avoiding
    /// spawning parallel worker lanes and allocating worker channels/maps.
    fn parallel_exec_inline_single_chunk(
        &mut self,
        first: &Chunk,
        chk: &mut Chunk,
    ) -> Result<(), ExecError> {
        let partial_start = self.runtime_stats.as_ref().map(|_| Instant::now());
        let mem_size = get_group_key_mem_usage(&self.group_key_buffer);
        let key_result = get_group_key(
            &*self.ctx,
            first,
            &mut self.group_key_buffer,
            &self.group_by_items,
        );
        tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
        self.mem_tracker
            .consume(get_group_key_mem_usage(&self.group_key_buffer) - mem_size)?;
        key_result?;

        let mut map = new_agg_partial_result_mapper();
        self.mem_tracker.consume(map.bytes() as i64)?;
        let num_rows = self.group_key_buffer.len();
        let agg_count = self.partial_agg_funcs.len();
        let mut new_groups_mem_delta = 0i64;
        let mut update_mem_delta = 0i64;
        for i in 0..num_rows {
            let key_bytes = self.group_key_buffer.key(i);
            let mut alloc_delta = 0i64;
            let (partial_results, map_delta, inserted) = map.get_or_insert_with_borrowed(
                key_bytes,
                || GoString::from(key_bytes.to_vec()),
                || {
                    let mut results: Vec<PartialResult> = Vec::with_capacity(agg_count);
                    for af in self.partial_agg_funcs.iter() {
                        let (partial_result, mem_delta) = af.alloc_partial_result();
                        results.push(partial_result);
                        alloc_delta += mem_delta;
                    }
                    results
                },
            );
            if inserted {
                new_groups_mem_delta += alloc_delta + agg_count as i64 * 8 + key_bytes.len() as i64;
                if map_delta > 0 {
                    if let Err(err) = self.mem_tracker.consume(map_delta) {
                        if new_groups_mem_delta != 0 {
                            let _ = self.mem_tracker.consume(new_groups_mem_delta);
                        }
                        return Err(err.into());
                    }
                }
            }
            let rows = [first.get_row(i)];
            for (af, partial_result) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut())
            {
                match af.update_partial_result(&*self.ctx, &rows, partial_result) {
                    Ok(delta) => update_mem_delta += delta,
                    Err(err) => {
                        if new_groups_mem_delta != 0 {
                            let _ = self.mem_tracker.consume(new_groups_mem_delta);
                        }
                        return Err(err);
                    }
                }
            }
        }
        let all_mem_delta = new_groups_mem_delta + update_mem_delta;
        if all_mem_delta != 0 {
            self.mem_tracker.consume(all_mem_delta)?;
        }
        let group_count = map.len();
        if let Some(stats) = &self.hash_state_stats {
            stats.add_rows(group_count as u64);
        }
        let partial_elapsed = partial_start.map(|s| s.elapsed()).unwrap_or_default();

        let final_start = self.runtime_stats.as_ref().map(|_| Instant::now());
        if self.final_agg_funcs.is_empty() {
            let take = group_count.min(chk.capacity().max(1));
            chk.set_num_virtual_rows(take);
            self.inline_virtual_remaining = group_count - take;
            if self.inline_virtual_remaining == 0 {
                self.executed = true;
            }
        } else {
            let mut iter = map.into_iter();
            while let Some((_, mut results)) = iter.next() {
                for (j, af) in self.final_agg_funcs.iter().enumerate() {
                    if let Err(err) =
                        af.append_final_result_2_chunk(&*self.ctx, &mut results[j], chk)
                    {
                        chk.reset();
                        self.executed = true;
                        return Err(err);
                    }
                }
                if chk.is_full() {
                    self.inline_remaining = iter.map(|(_, res)| res).collect();
                    self.inline_remaining_cursor = 0;
                    break;
                }
            }
            if self.inline_remaining.is_empty() {
                self.executed = true;
            }
        }
        if chk.num_rows() > 0 {
            self.is_child_return_empty = false;
        }
        let final_elapsed = final_start.map(|s| s.elapsed()).unwrap_or_default();
        if self.runtime_stats.is_some() {
            self.stats = Some(Arc::new(HashAggRuntimeStats::new_inline(
                self.partial_concurrency,
                self.final_concurrency,
                partial_elapsed,
                final_elapsed,
                1,
            )));
        }
        Ok(())
    }

    fn drain_inline_remaining(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        if self.final_agg_funcs.is_empty() {
            if self.inline_virtual_remaining == 0 {
                self.executed = true;
                return Ok(());
            }
            let take = self.inline_virtual_remaining.min(chk.capacity().max(1));
            chk.set_num_virtual_rows(take);
            self.inline_virtual_remaining -= take;
            if self.inline_virtual_remaining == 0 {
                self.executed = true;
            }
            return Ok(());
        }
        while self.inline_remaining_cursor < self.inline_remaining.len() {
            let results = &mut self.inline_remaining[self.inline_remaining_cursor];
            for (j, af) in self.final_agg_funcs.iter().enumerate() {
                if let Err(err) =
                    af.append_final_result_2_chunk(&*self.ctx, &mut results[j], chk)
                {
                    chk.reset();
                    self.inline_remaining.clear();
                    self.inline_remaining_cursor = 0;
                    self.executed = true;
                    return Err(err);
                }
            }
            self.inline_remaining_cursor += 1;
            if chk.is_full() {
                if self.inline_remaining_cursor >= self.inline_remaining.len() {
                    self.inline_remaining.clear();
                    self.inline_remaining_cursor = 0;
                    self.executed = true;
                }
                return Ok(());
            }
        }
        self.inline_remaining.clear();
        self.inline_remaining_cursor = 0;
        self.executed = true;
        Ok(())
    }

    /// Go `parallelExec`.
    fn parallel_exec(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        let mut injected = Ok(());
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/aggregate/parallelHashAggError",
            |value| {
                if value.bool() {
                    injected = Err(ExecError::internal("HashAggExec.parallelExec error"));
                }
            },
        );
        injected?;
        if self.executed {
            return Ok(());
        }
        if !self.prepared {
            self.prepared = true;
            let max_chunk_size = self.meta.max_chunk_size();
            let mut first =
                self.meta
                    .new_chunk_with_capacity(&self.child_field_types, 0, max_chunk_size);
            self.stmt_child().next(&mut first)?;
            if first.num_rows() == 0 {
                self.executed = true;
                self.is_child_return_empty = true;
                if let Some(default_val) = &self.default_val {
                    chk.append_row(default_val.get_row(0));
                }
                if self.runtime_stats.is_some() {
                    self.stats = Some(Arc::new(HashAggRuntimeStats::new_inline(
                        self.partial_concurrency,
                        self.final_concurrency,
                        std::time::Duration::ZERO,
                        std::time::Duration::ZERO,
                        0,
                    )));
                }
                return Ok(());
            }
            let mut second = Chunk::new(&self.child_field_types, 0, max_chunk_size);
            self.stmt_child().next(&mut second)?;
            let prefer_parallel_for_spill = self.enable_parallel_hashagg_spill
                && self.memory.tmp_storage_on_oom()
                && {
                    let limit = self.memory.session_tracker().get_bytes_limit();
                    limit > 0 && first.memory_usage().saturating_mul(2) >= limit
                };
            if second.num_rows() == 0 && !prefer_parallel_for_spill {
                return self.parallel_exec_inline_single_chunk(&first, chk);
            }
            self.init_for_parallel_exec()?;
            let prefetched = if second.num_rows() > 0 {
                vec![first, second]
            } else {
                vec![first]
            };
            self.prepare_4_parallel_exec(prefetched);
        }
        if !self.parallel_exec_valid {
            return self.drain_inline_remaining(chk);
        }
        let final_output_ch = self.parallel.as_ref().expect("the parallel path is open").final_output_ch.clone();
        loop {
            let Ok(result) = final_output_ch.recv() else {
                self.executed = true;
                if self.is_child_return_empty {
                    if let Some(default_val) = &self.default_val {
                        chk.append_row(default_val.get_row(0));
                    }
                }
                return Ok(());
            };
            if let Some(error) = result.err {
                // A worker's kill panic carries the kill error's text; the
                // statement's killer holds the error itself.
                return Err(self.memory.check().err().map_or(error, ExecError::from));
            }
            let mut result_chk = result.chk.expect("a final result carries a chunk");
            chk.swap_columns(&mut result_chk);
            result_chk.reset();
            // So that the chunk is reused.
            if let Some(give_back_ch) = result.give_back_ch {
                let _ = give_back_ch.send(result_chk);
            }
            if chk.num_rows() > 0 {
                self.is_child_return_empty = false;
                return Ok(());
            }
        }
    }

    /// Go `unparallelExec`.
    fn unparallel_exec(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        chk.reset();
        loop {
            if self.prepared {
                // Return the groups in first-seen order, not the set's.
                while self.cursor_4_group_key < self.group_keys.len() {
                    if !self.partial_result_map.contains_key(&self.group_keys[self.cursor_4_group_key]) {
                        let key_ref = &self.group_keys[self.cursor_4_group_key];
                        Self::get_partial_results(
                            &mut self.partial_result_map,
                            &self.partial_agg_funcs,
                            &self.mem_tracker,
                            key_ref.as_bytes(),
                            Some(key_ref.clone()),
                        )?;
                    }
                    if self.partial_agg_funcs.is_empty() {
                        chk.set_num_virtual_rows(chk.num_rows() + 1);
                    } else {
                        let group_key = &self.group_keys[self.cursor_4_group_key];
                        let partial_results = self.partial_result_map.get_mut(group_key).expect("the group's results exist");
                        for (af, partial_result) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut()) {
                            af.append_final_result_2_chunk(&*self.ctx, partial_result, chk)?;
                        }
                    }
                    self.cursor_4_group_key += 1;
                    if chk.is_full() {
                        return Ok(());
                    }
                }
                self.reset_spill_mode();
            }
            if self.executed {
                return Ok(());
            }
            self.execute()?;
            if self.group_set.is_empty() && self.group_by_items.is_empty() {
                // No group by and no data: one empty group (`select
                // count(c) from t` answers [0]).
                self.mem_tracker.consume(self.group_set.insert(GoString::default()))?;
                if let Some(stats) = &self.hash_state_stats {
                    stats.add_rows(1);
                }
                self.group_keys.push(GoString::default());
            }
            self.prepared = true;
        }
    }

    /// Go `resetSpillMode`.
    fn reset_spill_mode(&mut self) {
        self.cursor_4_group_key = 0;
        self.group_keys.clear();
        let (group_set, set_size) = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>());
        self.group_set = group_set;
        self.partial_result_map = new_agg_partial_result_mapper();
        self.prepared = false;
        let num_chunks = self.data_in_disk.as_ref().map_or(0, DataInDiskByChunks::num_chunks);
        // No data spills again: every row is processed.
        self.executed = self.num_of_spilled_chks == num_chunks;
        self.num_of_spilled_chks = num_chunks;
        let _ = self.mem_tracker.replace_bytes_used(set_size);
        self.in_spill_mode.store(false, SeqCst);
    }

    /// Go `execute`: fetches the child's chunks and updates each group's
    /// partial results.
    fn execute(&mut self) -> Result<(), ExecError> {
        // Go's deferred AddRows: construction is accounted even when a
        // parent stops consuming the output.
        let before = self.group_set.len();
        let result = self.execute_rounds();
        if let Some(stats) = &self.hash_state_stats {
            stats.add_rows((self.group_set.len() - before) as u64);
        }
        if result.is_ok() && self.tmp_chk_for_spill.num_rows() > 0 {
            if let Some(data_in_disk) = self.data_in_disk.as_mut() {
                data_in_disk.add(&self.tmp_chk_for_spill).map_err(|error| ExecError::internal(error.to_string()))?;
            }
            self.tmp_chk_for_spill.reset();
        }
        result
    }

    fn execute_rounds(&mut self) -> Result<(), ExecError> {
        loop {
            let m_size = self.child_result.memory_usage();
            self.get_next_chunk()?;
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
            self.mem_tracker.consume(self.child_result.memory_usage() - m_size)?;

            let mut injected = Ok(());
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/executor/aggregate/unparallelHashAggError",
                |value| {
                    if value.bool() {
                        injected = Err(ExecError::internal("HashAggExec.unparallelExec error"));
                    }
                },
            );
            injected?;

            // No more data.
            if self.child_result.num_rows() == 0 {
                return Ok(());
            }
            get_group_key(&*self.ctx, &self.child_result, &mut self.group_key_buffer, &self.group_by_items)?;

            let mut all_mem_delta = 0;
            let num_rows = self.child_result.num_rows();
            let mut sel = Vec::new();
            for j in 0..num_rows {
                let key_bytes = self.group_key_buffer.key(j);
                let mut owned_key: Option<GoString> = None;
                if !self.group_set.contains_bytes(key_bytes) {
                    if self.in_spill_mode.load(SeqCst) && !self.group_set.is_empty() {
                        sel.push(j);
                        continue;
                    }
                    let key = GoString::from(key_bytes.to_vec());
                    all_mem_delta += self.group_set.insert(key.clone());
                    self.group_keys.push(key.clone());
                    owned_key = Some(key);
                }
                let partial_results = Self::get_partial_results(
                    &mut self.partial_result_map,
                    &self.partial_agg_funcs,
                    &self.mem_tracker,
                    key_bytes,
                    owned_key,
                )?;
                let rows = [self.child_result.get_row(j)];
                for (af, partial_result) in self.partial_agg_funcs.iter().zip(partial_results.iter_mut()) {
                    all_mem_delta += af.update_partial_result(&*self.ctx, &rows, partial_result)?;
                }
            }

            // Spill the unprocessed rows.
            if !sel.is_empty() {
                let is_full_chk = sel.len() == num_rows;
                self.child_result.set_sel(Some(sel));
                self.spill_unprocessed_data(is_full_chk)?;
            }
            tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
            );
            self.mem_tracker.consume(all_mem_delta)?;
        }
    }

    /// Go `spillUnprocessedData`.
    fn spill_unprocessed_data(&mut self, is_full_chk: bool) -> Result<(), ExecError> {
        let data_in_disk = self.data_in_disk.as_mut().expect("a spilling aggregation has its disk");
        let to_exec = |error: tidb_chunk::chunk_in_disk::DiskError| ExecError::internal(error.to_string());
        if is_full_chk {
            return data_in_disk.add(&self.child_result).map_err(to_exec);
        }
        for i in 0..self.child_result.num_rows() {
            self.tmp_chk_for_spill.append_row(self.child_result.get_row(i));
            if self.tmp_chk_for_spill.is_full() {
                data_in_disk.add(&self.tmp_chk_for_spill).map_err(to_exec)?;
                self.tmp_chk_for_spill.reset();
            }
        }
        Ok(())
    }

    /// Go `getNextChunk`: the child's next chunk, then each spilled one.
    fn get_next_chunk(&mut self) -> Result<(), ExecError> {
        self.child_result.reset();
        if !self.is_child_drained {
            self.child.as_mut().expect("the serial path owns its child").next(&mut self.child_result)?;
            if self.child_result.num_rows() != 0 {
                return Ok(());
            }
            self.is_child_drained = true;
        }
        if self.offset_of_spilled_chks < self.num_of_spilled_chks {
            let data_in_disk = self.data_in_disk.as_mut().expect("spilled chunks are on disk");
            self.child_result = data_in_disk.get_chunk(self.offset_of_spilled_chks).map_err(|error| ExecError::internal(error.to_string()))?;
            self.offset_of_spilled_chks += 1;
        }
        Ok(())
    }

    /// Go `getPartialResults`: the group's partial results, allocated the
    /// first time the group appears. Takes split fields so callers can hold
    /// `&mut Vec<PartialResult>` alongside `&self.partial_agg_funcs` and
    /// `&self.child_result` without a second map lookup.
    fn get_partial_results<'a>(
        partial_result_map: &'a mut AggPartialResultMapper,
        partial_agg_funcs: &[Box<dyn AggFunc>],
        mem_tracker: &Arc<Tracker>,
        key_bytes: &[u8],
        mut owned_key: Option<GoString>,
    ) -> Result<&'a mut Vec<PartialResult>, ExecError> {
        let mut alloc_delta = 0i64;
        let (partial_results, delta_bytes, inserted) =
            partial_result_map.get_or_insert_with_borrowed(
                key_bytes,
                || owned_key.take().unwrap_or_else(|| GoString::from(key_bytes.to_vec())),
                || {
                    let mut partial_results: Vec<PartialResult> =
                        Vec::with_capacity(partial_agg_funcs.len());
                    for af in partial_agg_funcs.iter() {
                        let (partial_result, mem_delta) = af.alloc_partial_result();
                        partial_results.push(partial_result);
                        alloc_delta += mem_delta;
                    }
                    partial_results
                },
            );
        if inserted {
            let insert_mem = alloc_delta + key_bytes.len() as i64;
            if delta_bytes > 0 {
                mem_tracker.consume(delta_bytes)?;
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic");
            mem_tracker.consume(insert_mem)?;
        }
        Ok(partial_results)
    }
}

impl<C: Columns + Send + Sync + 'static> Executor for HashAggExec<C> {
    fn agg_tree_input_empty(&self) -> bool {
        self.is_child_return_empty
    }

    fn open(&mut self) -> Result<(), ExecError> {
        let mut injected = Ok(());
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/aggregate/mockHashAggExecBaseExecutorOpenReturnedError", |value| {
            if value.as_bool() == Some(true) {
                injected = Err(ExecError::internal("mock HashAggExec.baseExecutor.Open returned error"));
            }
        });
        // Go `Open`: `e.hashStateStats = nil` before the child opens.
        self.hash_state_stats = None;
        injected?;
        self.stmt_child().open()?;
        self.open_self()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        if self.is_unparallel_exec {
            return self.unparallel_exec(req);
        }
        self.parallel_exec(req)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        if let (Some((source, plan_id)), Some(stats)) = (&self.runtime_stats, self.stats.take()) {
            source.register_stats(*plan_id, Box::new(stats.snapshot()));
        }
        if self.is_unparallel_exec {
            self.group_set = StringSetWithMemoryUsage::new(std::iter::empty::<GoString>()).0;
            self.partial_result_map = new_agg_partial_result_mapper();
            self.group_keys.clear();
            self.mem_tracker.replace_bytes_used(0)?;
            if let Some(data_in_disk) = self.data_in_disk.as_mut() {
                data_in_disk.close();
            }
            if let Some(action) = self.spill_action.take() {
                action.set_finished();
            }
            self.data_in_disk = None;
        } else if self.parallel_exec_valid {
            if let Some(mut parallel) = self.parallel.take() {
                // Go `close(e.finishCh)`, then `channel.Clear(e.finalOutputCh)`,
                // which returns once the fetcher and every worker have ended
                // and `waitAllWorkersAndCloseFinalOutputCh` closed it.
                parallel.pending = None;
                parallel.finish_ch = None;
                while parallel.final_output_ch.recv().is_ok() {}
                if let Some(child_back) = parallel.child_back.take() {
                    self.child = Some(child_back.recv().expect("the fetcher gives the child back when it ends"));
                }
            }
            self.executed = false;
            self.mem_tracker.replace_bytes_used(0)?;
            self.parallel_exec_valid = false;
            if let Some(action) = self.parallel_agg_spill_action.take() {
                action.set_finished();
                if let Some(spill_helper) = self.spill_helper.take() {
                    spill_helper.close();
                }
            }
        } else {
            self.inline_remaining.clear();
            self.inline_remaining_cursor = 0;
            self.inline_virtual_remaining = 0;
            self.executed = false;
            self.mem_tracker.replace_bytes_used(0)?;
        }
        let result = self.stmt_child().close();
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/aggregate/injectHashAggClosePanic",
            |value| {
                if value.bool() && self.memory.session_tracker().session_id.load(SeqCst) != 0 {
                    panic!("test");
                }
            },
        );
        // Go `Close`'s deferred `RegisterStats(e.ID(), e.hashStateStats)`.
        if let (Some((source, plan_id)), Some(stats)) = (&self.runtime_stats, &self.hash_state_stats) {
            source.register_stats(*plan_id, tidb_execdetails::RuntimeStats::clone_box(stats.as_ref()));
        }
        result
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
mod finalization_error_tests {
    use super::{HashAggExec, HashAggExecBuild};
    use std::sync::Arc;
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_driver_error::ExecError;
    use tidb_executor_aggfuncs::agg_func::{AggFunc, AggFuncUpdateContext, PartialResult};
    use tidb_executor_internal_exec::{Executor, ExecutorMeta};
    use tidb_expr::expression::Expression;
    use tidb_expr::schema::Schema;
    use tidb_exprctx::NoColumns;

    /// Go `finalizationErrorAggFunc`: the wrapped function, failing in
    /// `AppendFinalResult2Chunk`.
    struct FinalizationErrorAggFunc(Box<dyn AggFunc>);

    impl AggFunc for FinalizationErrorAggFunc {
        fn alloc_partial_result(&self) -> (PartialResult, i64) {
            self.0.alloc_partial_result()
        }
        fn reset_partial_result(&self, pr: &mut PartialResult) {
            self.0.reset_partial_result(pr);
        }
        fn update_partial_result(
            &self,
            sctx: &AggFuncUpdateContext,
            rows_in_group: &[tidb_chunk::row::Row<'_>],
            pr: &mut PartialResult,
        ) -> Result<i64, ExecError> {
            self.0.update_partial_result(sctx, rows_in_group, pr)
        }
        fn merge_partial_result(
            &self,
            sctx: &AggFuncUpdateContext,
            src: &mut PartialResult,
            dst: &mut PartialResult,
        ) -> Result<i64, ExecError> {
            self.0.merge_partial_result(sctx, src, dst)
        }
        fn append_final_result_2_chunk(
            &self,
            _sctx: &AggFuncUpdateContext,
            _pr: &mut PartialResult,
            _chk: &mut Chunk,
        ) -> Result<(), ExecError> {
            Err(ExecError::internal("finalization failed"))
        }
    }

    /// One chunk of `key` values, then the end.
    struct Rows {
        meta: ExecutorMeta,
        rows: Option<Vec<i64>>,
    }

    impl Executor for Rows {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            for key in self.rows.take().unwrap_or_default() {
                req.append_datum(0, &Datum::Int(key));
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

    fn meta(fields: &[FieldType]) -> ExecutorMeta {
        let schema = Schema::new(
            fields
                .iter()
                .enumerate()
                .map(|(index, field)| tidb_expr::column::Column::new(index as i64, field.clone()))
                .collect(),
        );
        ExecutorMeta::new(schema, 0, 32, 32)
    }

    /// Go `Tracker.Consume` panics with the kill a quota's cancel action
    /// raised, and the unparallel HashAgg's `Next` unwinds with it: the
    /// aggregation's own consumption reports 8175, over a child that never
    /// checks the killer.
    #[test]
    fn an_unparallel_hash_agg_stops_at_the_consumption_that_meets_the_kill() {
        let key_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, key_type.clone()));
        let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, "count", vec![key.clone()], false).unwrap();
        let partial_agg_funcs = vec![tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &desc, 0).unwrap()];
        let child = Rows { meta: meta(&[key_type.clone()]), rows: Some((0..1000).collect()) };
        let memory = tidb_variable::mem_quota::StatementMemory::new(2048, tidb_vardef::OomAction::Cancel, 7);
        let mut exec = HashAggExec::new(
            meta(&[FieldType::new(FieldTypeCode::LongLong)]),
            Box::new(child),
            NoColumns,
            memory,
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs: Vec::new(),
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: true,
                has_distinct: false,
                partial_concurrency: 1,
                final_concurrency: 1,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: false,
            },
        );
        exec.open().unwrap();
        let mut chunk = exec.new_chunk();
        let error = exec.next(&mut chunk).expect_err("the kill reaches Next");
        assert!(matches!(error, ExecError::MemoryExceedForQuery { conn_id: 7 }), "{error:?}");
        exec.close().unwrap();
    }

    /// Go `HashAggExec.hashStateStats` (db35d470666): every group the
    /// executor admits to its hash structures is hash-state work, counted
    /// once per execution and merged across executions of one plan
    /// (`TestParallelHashAggSpillWithMemoryPressure`'s `len(result)*2`); a
    /// scalar aggregation over no rows admits its one empty group.
    #[test]
    fn hash_agg_records_its_hash_state_rows() {
        let key_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, key_type.clone()));
        let run = |unparallel: bool, rows: Vec<i64>, group_by: bool, coll: &Arc<tidb_execdetails::runtime_stats::RuntimeStatsColl>| {
            let mut partial_agg_funcs = Vec::new();
            let mut final_agg_funcs: Vec<Box<dyn AggFunc>> = Vec::new();
            let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, "count", vec![key.clone()], false).unwrap();
            if unparallel {
                partial_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &desc, 0).unwrap());
            } else {
                let (partial_desc, final_desc) = desc.split(&[0]);
                partial_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, 0).unwrap());
                final_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, 0).unwrap());
            }
            let child = Rows { meta: meta(&[key_type.clone()]), rows: Some(rows) };
            let mut exec = HashAggExec::new(
                meta(&[FieldType::new(FieldTypeCode::LongLong)]),
                Box::new(child),
                NoColumns,
                tidb_variable::mem_quota::StatementMemory::default(),
                HashAggExecBuild {
                    partial_agg_funcs,
                    final_agg_funcs,
                    group_by_items: if group_by { vec![key.clone()] } else { Vec::new() },
                    default_val: None,
                    is_unparallel_exec: unparallel,
                    has_distinct: false,
                    partial_concurrency: 2,
                    final_concurrency: 2,
                    track_aggregate_memory_usage: true,
                    enable_parallel_hashagg_spill: false,
                },
            );
            exec.set_runtime_stats(Some(Arc::clone(coll) as _), 5);
            exec.open().unwrap();
            let mut chunk = exec.new_chunk();
            loop {
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
            }
            exec.close().unwrap();
        };
        for unparallel in [true, false] {
            let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
            let rows: Vec<i64> = (0..100).map(|row| row % 10).collect();
            run(unparallel, rows.clone(), true, &coll);
            assert_eq!(coll.get_root_hash_state_rows_snapshot(5).map(|s| s.rows), Some(10), "unparallel={unparallel}");
            run(unparallel, rows, true, &coll);
            assert_eq!(coll.get_root_hash_state_rows_snapshot(5).map(|s| s.rows), Some(20), "unparallel={unparallel}");
        }
        // Go `unparallelExec`: no group by and no data adds the empty group.
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        run(true, Vec::new(), false, &coll);
        assert_eq!(coll.get_root_hash_state_rows_snapshot(5).map(|s| s.rows), Some(1));
    }

    /// Go master `TestHashAggFinalizationErrorPropagation` (65cf2f0a62d,
    /// the unspilled case): a parallel HashAgg whose second final function
    /// fails after the first appended its column answers that error with
    /// no rows, rather than logging it and returning a short row.
    #[test]
    fn test_hash_agg_finalization_error_propagation() {
        let key_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, key_type.clone()));
        let mut partial_agg_funcs = Vec::new();
        let mut final_agg_funcs: Vec<Box<dyn AggFunc>> = Vec::new();
        for (i, name) in ["count", "count"].iter().enumerate() {
            let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, name, vec![key.clone()], false).unwrap();
            let (partial_desc, final_desc) = desc.split(&[i]);
            partial_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, i).unwrap());
            let final_func = tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, i).unwrap();
            final_agg_funcs.push(if i == 1 { Box::new(FinalizationErrorAggFunc(final_func)) } else { final_func });
        }
        let child = Rows { meta: meta(&[key_type.clone()]), rows: Some((0..100).map(|row| row % 10).collect()) };
        let out_type = FieldType::new(FieldTypeCode::LongLong);
        let mut exec = HashAggExec::new(
            meta(&[out_type.clone(), out_type]),
            Box::new(child),
            NoColumns,
            tidb_variable::mem_quota::StatementMemory::default(),
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 2,
                final_concurrency: 2,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: true,
            },
        );
        exec.open().unwrap();
        let mut chunk = exec.new_chunk();
        let error = exec.next(&mut chunk).expect_err("the finalization error reaches Next");
        assert!(matches!(&error, ExecError::Internal(message) if message == "finalization failed"), "{error:?}");
        assert_eq!(chunk.num_rows(), 0);
        exec.close().unwrap();
    }

    /// Go `generateData`'s shape: `row_num` rows over `ndv` random keys,
    /// each with a random value, in chunks of `chunk_size`.
    struct KeyValueRows {
        meta: ExecutorMeta,
        rows: Vec<(i64, i64)>,
        emitted: usize,
    }

    impl KeyValueRows {
        fn generate(row_num: usize, ndv: i32, chunk_size: usize) -> Self {
            let rows = (0..row_num)
                .map(|_| {
                    (
                        i64::from(tidb_go_rand::int31n(ndv)),
                        i64::from(tidb_go_rand::int31n(10_000_000)),
                    )
                })
                .collect();
            let key_type = FieldType::new(FieldTypeCode::LongLong);
            let schema = Schema::new(
                (0..2)
                    .map(|index| tidb_expr::column::Column::new(index, key_type.clone()))
                    .collect(),
            );
            Self {
                meta: ExecutorMeta::new(schema, 0, chunk_size, chunk_size),
                rows,
                emitted: 0,
            }
        }

        fn rewound(&self) -> Self {
            Self {
                meta: self.meta.clone(),
                rows: self.rows.clone(),
                emitted: 0,
            }
        }
    }

    impl Executor for KeyValueRows {
        fn open(&mut self) -> Result<(), ExecError> {
            self.emitted = 0;
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            let end = (self.emitted + self.meta.max_chunk_size()).min(self.rows.len());
            for &(key, value) in &self.rows[self.emitted..end] {
                req.append_datum(0, &Datum::Int(key));
                req.append_datum(1, &Datum::Int(value));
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

    fn spill_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("tidb_rust_agg_spill_test_{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch temp dir");
        dir
    }

    fn spill_memory(
        dir: &std::path::Path,
        hard_limit: i64,
    ) -> tidb_variable::mem_quota::StatementMemory {
        let storage = std::sync::Arc::new(
            tidb_spill_storage::SpillStorage::open(tidb_spill_storage::SpillStorageSpec {
                path: dir.to_owned(),
                quota_bytes: -1,
                encryption: tidb_spill_storage::SpillEncryptionMethod::Plaintext,
            })
            .expect("test spill storage"),
        );
        tidb_variable::mem_quota::StatementMemory::new(hard_limit, tidb_vardef::OomAction::Log, 0)
            .with_spill_storage(storage)
    }

    /// Go `buildHashAggExecutor`, with `sum(col1)` and `count(col1)` grouped
    /// by `col0`: a parallel HashAgg with five partial and five final
    /// workers that may spill.
    fn build_hash_agg_executor(
        child: KeyValueRows,
        memory: tidb_variable::mem_quota::StatementMemory,
    ) -> HashAggExec<NoColumns> {
        let int_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, int_type.clone()));
        let mut value_column = tidb_expr::column::Column::new(1, int_type.clone());
        value_column.index = 1;
        let value = Expression::Column(value_column);
        let mut partial_agg_funcs = Vec::new();
        let mut final_agg_funcs = Vec::new();
        let mut out_types = Vec::new();
        for (i, name) in ["sum", "count"].iter().enumerate() {
            let desc = tidb_expression_aggregation::AggFuncDesc::new(
                &NoColumns,
                name,
                vec![value.clone()],
                false,
            )
            .unwrap();
            out_types.push(desc.base.ret_type.clone());
            let (partial_desc, final_desc) = desc.split(&[i]);
            partial_agg_funcs.push(
                tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, i).unwrap(),
            );
            final_agg_funcs.push(
                tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, i).unwrap(),
            );
        }
        HashAggExec::new(
            meta(&out_types),
            Box::new(child),
            NoColumns,
            memory,
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: false,
                partial_concurrency: 5,
                final_concurrency: 5,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: true,
            },
        )
    }

    fn spill_files_in(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    /// Go `TestGetCorrectResult`: a parallel HashAgg that spills, with some
    /// partial workers slowed, answers every group's sum and count.
    #[test]
    fn test_get_correct_result() {
        let dir = spill_dir("TestGetCorrectResult");
        let source = KeyValueRows::generate(100_000, 50_000, 256);
        let mut expected: std::collections::BTreeMap<i64, (i64, i64)> =
            std::collections::BTreeMap::new();
        for &(key, value) in &source.rows {
            let entry = expected.entry(key).or_default();
            entry.0 += value;
            entry.1 += 1;
        }

        let _slow = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers",
            "return(true)",
        );
        for _ in 0..2 {
            let mut exec = build_hash_agg_executor(source.rewound(), spill_memory(&dir, 6_000_000));
            exec.open().unwrap();
            let mut got: Vec<(String, i64)> = Vec::new();
            loop {
                let mut chunk = exec.new_chunk();
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
                for row in 0..chunk.num_rows() {
                    let row = chunk.get_row(row);
                    let sum = String::from_utf8(row.get_my_decimal(0).to_string_bytes()).unwrap();
                    got.push((sum, row.get_int64(1)));
                }
            }
            // Go `IsSpillTriggeredForTest`, read before `Close` releases the
            // spill helper.
            assert!(exec
                .spill_helper
                .as_ref()
                .is_some_and(|helper| !helper.is_spilled_chunks_io_empty()));
            exec.close().unwrap();
            let mut got_counts: Vec<i64> = got.iter().map(|(_, count)| *count).collect();
            let mut want_counts: Vec<i64> = expected.values().map(|(_, count)| *count).collect();
            got_counts.sort_unstable();
            want_counts.sort_unstable();
            assert_eq!(got_counts, want_counts);
            let mut got_sums: Vec<String> = got.into_iter().map(|(sum, _)| sum).collect();
            let mut want_sums: Vec<String> = expected
                .values()
                .map(|(sum, _)| {
                    String::from_utf8(tidb_datatype::MyDecimal::from_int(*sum).to_string_bytes())
                        .unwrap()
                })
                .collect();
            got_sums.sort_unstable();
            want_sums.sort_unstable();
            assert_eq!(got_sums, want_sums);
        }
        assert_eq!(spill_files_in(&dir), 0, "util.CheckNoLeakFiles");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `buildDistinctHashAggExecutor`: `first_row(col0)`,
    /// `count(distinct col1)`, `count(distinct col0, col1)`,
    /// `sum(distinct col1)`, `avg(distinct col1)`, `var_pop(distinct col1)`,
    /// `stddev_samp(distinct col1)` and `approx_count_distinct(col1)` grouped
    /// by `col0`, over five partial and five final workers.
    fn build_distinct_hash_agg_executor(
        child: KeyValueRows,
        memory: tidb_variable::mem_quota::StatementMemory,
    ) -> (HashAggExec<NoColumns>, Vec<FieldType>) {
        let int_type = FieldType::new(FieldTypeCode::LongLong);
        let key = Expression::Column(tidb_expr::column::Column::new(0, int_type.clone()));
        let mut value_column = tidb_expr::column::Column::new(1, int_type.clone());
        value_column.index = 1;
        let value = Expression::Column(value_column);
        let descs = [
            ("firstrow", vec![key.clone()], false),
            ("count", vec![value.clone()], true),
            ("count", vec![key.clone(), value.clone()], true),
            ("sum", vec![value.clone()], true),
            ("avg", vec![value.clone()], true),
            ("var_pop", vec![value.clone()], true),
            ("stddev_samp", vec![value.clone()], true),
            ("approx_count_distinct", vec![value.clone()], false),
        ];
        let mut partial_agg_funcs = Vec::new();
        let mut final_agg_funcs = Vec::new();
        let mut out_types = Vec::new();
        let mut partial_ordinal = 0;
        for (i, (name, args, distinct)) in descs.into_iter().enumerate() {
            let desc = tidb_expression_aggregation::AggFuncDesc::new(&NoColumns, name, args, distinct).unwrap();
            out_types.push(desc.base.ret_type.clone());
            let mut ordinal = vec![partial_ordinal];
            partial_ordinal += 1;
            if name == "avg" {
                ordinal.push(partial_ordinal + 1);
                partial_ordinal += 1;
            }
            let (partial_desc, final_desc) = desc.split(&ordinal);
            partial_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &partial_desc, i).unwrap());
            final_agg_funcs.push(tidb_executor_aggfuncs::agg_builder::build(&NoColumns, &final_desc, i).unwrap());
        }
        let exec = HashAggExec::new(
            meta(&out_types),
            Box::new(child),
            NoColumns,
            memory,
            HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: vec![key],
                default_val: None,
                is_unparallel_exec: false,
                has_distinct: true,
                partial_concurrency: 5,
                final_concurrency: 5,
                track_aggregate_memory_usage: true,
                enable_parallel_hashagg_spill: true,
            },
        );
        (exec, out_types)
    }

    /// Go `generateDistinctResult` / `executeDistinctCorrectResultTest`'s
    /// run: every group's row, and whether the run spilled.
    fn run_distinct(
        source: &KeyValueRows,
        memory: tidb_variable::mem_quota::StatementMemory,
    ) -> (std::collections::BTreeMap<i64, Vec<Datum>>, bool) {
        let (mut exec, out_types) = build_distinct_hash_agg_executor(source.rewound(), memory);
        exec.open().unwrap();
        let mut rows = std::collections::BTreeMap::new();
        loop {
            let mut chunk = exec.new_chunk();
            exec.next(&mut chunk).unwrap();
            if chunk.num_rows() == 0 {
                break;
            }
            for row in 0..chunk.num_rows() {
                let datums = chunk.get_row(row).get_datum_row(&out_types);
                let Datum::Int(key) = datums[0] else { panic!("first_row(col0) is the key: {:?}", datums[0]) };
                assert!(rows.insert(key, datums).is_none(), "unexpected or duplicate group key {key}");
            }
        }
        let spilled = exec.spill_helper.as_ref().is_some_and(|helper| !helper.is_spilled_chunks_io_empty());
        exec.close().unwrap();
        (rows, spilled)
    }

    /// Go `checkDistinctResult`: exact counts, sums, averages and estimates;
    /// the variances within Go's tolerance.
    fn check_distinct_result(
        expect: &std::collections::BTreeMap<i64, Vec<Datum>>,
        actual: &std::collections::BTreeMap<i64, Vec<Datum>>,
    ) {
        assert_eq!(expect.len(), actual.len(), "row count mismatch");
        for (key, expected) in expect {
            let actual = actual.get(key).unwrap_or_else(|| panic!("missing group key {key}"));
            for col in [1, 2, 3, 4, 7] {
                assert_eq!(format!("{:?}", expected[col]), format!("{:?}", actual[col]), "key {key} col {col}");
            }
            for col in [5, 6] {
                match (&expected[col], &actual[col]) {
                    (Datum::Null, Datum::Null) => {}
                    (Datum::Real(expected_value), Datum::Real(actual_value)) => {
                        let tolerance = if expected_value.abs() > 1.0 { expected_value.abs() * 1e-12 } else { 1e-6 };
                        assert!((expected_value - actual_value).abs() <= tolerance, "float mismatch for key {key} col {col}: {expected_value} vs {actual_value}");
                    }
                    (expected_value, actual_value) => panic!("null mismatch for key {key} col {col}: {expected_value:?} vs {actual_value:?}"),
                }
            }
        }
    }

    /// Go `TestDistinctAggGetCorrectResult` (ea373a0d839): a parallel
    /// DISTINCT HashAgg that spills answers what the unspilled run answers.
    #[test]
    fn test_distinct_agg_get_correct_result() {
        let dir = spill_dir("TestDistinctAggGetCorrectResult");
        let source = KeyValueRows::generate(50_000, 10_000, 1024);
        let (result, spilled) = run_distinct(&source, spill_memory(&dir, -1));
        assert!(!spilled);

        let _slow = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/aggregate/slowSomePartialWorkers",
            "return(true)",
        );
        let (actual, spilled) = run_distinct(&source, spill_memory(&dir, 3_000_000));
        assert!(spilled);
        check_distinct_result(&result, &actual);
        assert_eq!(spill_files_in(&dir), 0, "util.CheckNoLeakFiles");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go `TestCheckChunkSpill`.
    #[test]
    fn test_check_chunk_spill() {
        use crate::agg_hash_partial_worker::{check_chunk_spill, SPILL_CHUNK_SIZE_THRESHOLD};
        let field_types = [FieldType::new(FieldTypeCode::VarString)];

        // empty chunk over threshold
        let memory_usage_per_column = Chunk::new(&field_types, 0, 2).used_memory_usage();
        let column_num = SPILL_CHUNK_SIZE_THRESHOLD / memory_usage_per_column + 1;
        let wide_field_types = vec![field_types[0].clone(); column_num as usize];
        let chk = Chunk::new(&wide_field_types, 0, 2);
        assert!(chk.used_memory_usage() >= SPILL_CHUNK_SIZE_THRESHOLD);
        assert_eq!(chk.num_rows(), 0);
        assert!(!check_chunk_spill(&chk));

        // nonempty chunk over threshold
        let mut chk = Chunk::new(&field_types, 0, 2);
        chk.append_bytes(0, &vec![0; SPILL_CHUNK_SIZE_THRESHOLD as usize]);
        assert_eq!(chk.num_rows(), 1);
        assert!(!chk.is_full());
        assert!(check_chunk_spill(&chk));

        // full chunk below threshold
        let mut chk = Chunk::new(&field_types, 1, 1);
        chk.append_string(0, "value");
        assert!(chk.used_memory_usage() < SPILL_CHUNK_SIZE_THRESHOLD);
        assert!(chk.is_full());
        assert!(check_chunk_spill(&chk));

        // non-full chunk below threshold
        let mut chk = Chunk::new(&field_types, 1, 2);
        chk.append_string(0, "value");
        assert!(chk.used_memory_usage() < SPILL_CHUNK_SIZE_THRESHOLD);
        assert!(!chk.is_full());
        assert!(!check_chunk_spill(&chk));
    }

    /// Go `TestRandomFail` / `randomFailTest`: injected panics, errors and
    /// spill-file read failures end each run with an error or the full
    /// result, never a hang, and `Close` always succeeds and leaves no file.
    #[test]
    fn test_random_fail() {
        let dir = spill_dir("TestRandomFail");
        let _intest = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/aggregate/enableAggSpillIntest",
            "return(true)",
        );
        let _disk = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/chunk/ChunkInDiskError",
            "return(true)",
        );
        let row_num = 100_000 + tidb_go_rand::int31n(100_000) as usize;
        let ndv = 50_000 + tidb_go_rand::int31n(50_000);
        let source = KeyValueRows::generate(row_num, ndv, 32);
        for _ in 0..10 {
            let mut exec = build_hash_agg_executor(source.rewound(), spill_memory(&dir, 5_000_000));
            exec.open().unwrap();
            loop {
                let mut chunk = exec.new_chunk();
                match exec.next(&mut chunk) {
                    Ok(()) if chunk.num_rows() == 0 => break,
                    Ok(()) => {}
                    Err(_) => break,
                }
            }
            exec.close().unwrap();
        }
        assert_eq!(spill_files_in(&dir), 0, "util.CheckNoLeakFiles");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

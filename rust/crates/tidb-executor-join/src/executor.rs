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

//! Owning Open/Next/Close lifecycle for native V2 build, probe and recursive
//! spill restore. SQL builder selection remains separate integration work.

use tidb_datatype::RuntimeCollator;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_chunk::{chunk::Chunk, chunk_in_disk::DataInDiskByChunks, column::get_fixed_len};
use tidb_codec::JoinKeyColumns;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_expr::{expression::Expression, schema::Schema};
use tidb_exprctx::Columns;

use super::build_worker::BuildInput;
use super::probe_stage::ProbeStage;
use super::spill::{HashJoinSpill, SPILL_CHUNK_SIZE};
use super::{
    AntiLeftOuterSemiJoinProbe, AntiSemiJoinProbe, HashJoinCtxV2, HashJoinV2Exec, InnerJoinProbe,
    JoinOtherCondition, LeftOuterSemiJoinProbe, OuterJoinProbe, ProbeV2, SemiJoinProbe,
};
use crate::base_join_probe::{JoinFilter, ProbeContext};
use crate::join_row_table::RowLayoutMeta;
use crate::join_table_meta::{ColumnType, JoinTableMeta};
use crate::joiner::JoinType;
use crate::row_table_builder::{BuildContext, PartitionInfo};
use tidb_driver_error::panic_recovery::recover_worker_panic;
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_executor_internal_exec::ExecutorMeta;
use tidb_variable::mem_quota::StatementMemory;

/// Go builder's resolved child indices, comparison types, projection and ON
/// conditions. Key types include the equality expression's collation and flags;
/// they must not be replaced by the unadjusted child types.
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

struct Runtime {
    build_state: Option<BuildState>,
    table_meta: JoinTableMeta,
    layout: RowLayoutMeta,
    build_keys: JoinKeyColumns,
    probe_keys: JoinKeyColumns,
    joined_types: Vec<FieldType>,
    /// Go `restoredBuildInDisk`, which the round's build workers take.
    restored_build_in_disk: Vec<DataInDiskByChunks>,
    /// Go `restoredProbeInDisk`; empty before the first restore round.
    restored_probe_in_disk: Vec<Mutex<DataInDiskByChunks>>,
    round: usize,
}

struct BuildState {
    build: HashJoinV2Exec,
    spill: HashJoinSpill,
}

/// The build coordinator exclusively owns the build child while the caller
/// fetches the first probe chunk. The probe stage moves the probe child into a
/// Go-equivalent fetcher after that first chunk and returns it before Close;
/// probe workers share only the completed table.
pub struct HashJoinV2Executor<C> {
    meta: ExecutorMeta,
    plan: Arc<HashJoinV2Plan>,
    children: [Option<Box<dyn Executor>>; 2],
    context: C,
    memory: StatementMemory,
    runtime: Option<Arc<Runtime>>,
    probe: Option<ProbeStage>,
    children_open: bool,
    finished: bool,
    /// Go `StmtCtx.RuntimeStatsColl` and `IsGA`: where Close registers
    /// [`super::stats::HashJoinRuntimeStatsV2`].
    runtime_stats_source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    is_ga: bool,
    /// Go `HashJoinV2Exec.stats`.
    stats: Option<super::stats::SharedHashJoinRuntimeStatsV2>,
    /// Go `HashJoinV2Exec.hashStateStats`.
    hash_state_stats: Option<Arc<tidb_execdetails::runtime_stats::HashStateRuntimeStats>>,
    /// Go `ProbeWorkers[i].JoinProbe`'s `joinRowCounter`s.
    joined_rows: Option<Arc<Vec<tidb_goruntime::sync::Mutex<tidb_execdetails::runtime_stats::JoinedRowsRuntimeStats>>>>,
    /// Go `HashJoinV2Exec.memTracker`, created by the first Open and kept
    /// on the statement tracker (later Opens reuse it, as Go's `Reset`).
    operator_tracker: Option<Arc<tidb_memory::Tracker>>,
}

impl<C> HashJoinV2Executor<C> {
    /// Go `e.RuntimeStats() != nil`: collect and register
    /// `hashJoinRuntimeStatsV2`, in its GA form when `is_ga`
    /// (`IsGAForHashJoinV2`).
    #[must_use]
    pub fn with_runtime_stats(
        mut self,
        source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
        is_ga: bool,
    ) -> Self {
        self.runtime_stats_source = source;
        self.is_ga = is_ga;
        self
    }

    /// Go `executorBuilder.buildHashJoinV2`'s executor over `plan`.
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
            runtime: None,
            probe: None,
            children_open: false,
            finished: false,
            runtime_stats_source: None,
            is_ga: false,
            stats: None,
            hash_state_stats: None,
            joined_rows: None,
            operator_tracker: None,
        }
    }

    fn close_owned(&mut self) -> Result<(), ExecError> {
        self.finished = true;
        // Go `HashJoinV2Exec.Close`'s deferred `RegisterStats(e.ID(), e.stats)`.
        if let (Some(source), Some(stats)) = (&self.runtime_stats_source, self.stats.take()) {
            let stats = stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            source.register_stats(self.meta.id(), Box::new(stats));
        }
        // Go `Close`'s deferred `RegisterStats(e.ID(), e.hashStateStats)`.
        if let (Some(source), Some(stats)) = (&self.runtime_stats_source, self.hash_state_stats.take()) {
            source.register_stats(self.meta.id(), tidb_execdetails::RuntimeStats::clone_box(stats.as_ref()));
        }
        // Go `Close`'s deferred `w.JoinProbe.registerJoinedRows` per worker.
        if let (Some(source), Some(slots)) = (&self.runtime_stats_source, self.joined_rows.take()) {
            for slot in slots.iter() {
                let rows = *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                source.register_stats(self.meta.id(), Box::new(rows));
            }
        }
        let probe_index = usize::from(!self.plan.right_as_build_side);
        let mut first_error = None;
        if let Some(mut stage) = self.probe.take() {
            if let Err(error) = stage.close() {
                first_error = Some(error);
            }
            if let Some(source) = stage.take_source() {
                debug_assert!(self.children[probe_index].is_none());
                self.children[probe_index] = Some(source);
            }
        }
        if let Some(runtime) = self.runtime.take() {
            // The only shared owners are the workers, all joined above.
            let mut runtime = Arc::try_unwrap(runtime)
                .unwrap_or_else(|_| panic!("V2 worker retained build state after Close"));
            let mut build_state = runtime
                .build_state
                .take()
                .expect("V2 build state missing before Close");
            build_state.build.release_build_memory();
            runtime.restored_build_in_disk.clear();
        runtime.restored_probe_in_disk.clear();
            build_state.spill.close();
            build_state.build.hash_table_context.memory_tracker.detach();
        }
        if std::mem::take(&mut self.children_open) {
            // BaseExecutor.Close visits both children and returns the first
            // error, including after a partially successful Open.
            for child in self.children.iter_mut().flatten() {
                if let Err(error) = child.close() {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Go `OpenSelf`'s body: the join's runtime over its open children.
    fn open_runtime(&mut self) -> Result<(), ExecError> {
        let plan = &self.plan;
        let right_build = plan.right_as_build_side;
        if plan.concurrency == 0 || plan.build_key_indices.is_empty() {
            return Err(ExecError::internal("V2 requires workers and equality keys"));
        }
        if matches!(
            plan.join_type,
            JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin
        ) && !right_build
        {
            return Err(ExecError::internal(
                "Go outer-semi V2 requires a right build child",
            ));
        }
        if plan.build_key_indices.len() != plan.probe_key_indices.len()
            || plan.build_key_indices.len() != plan.build_key_types.len()
            || plan.build_key_indices.len() != plan.probe_key_types.len()
        {
            return Err(ExecError::internal(
                "V2 key indices and comparison types differ",
            ));
        }
        let build_types = self.children[usize::from(right_build)]
            .as_ref()
            .expect("build child missing before Open")
            .ret_field_types();
        let categories = field_categories(build_types)?;
        let build_key_types = field_categories(&plan.build_key_types)?;
        let probe_key_types = field_categories(&plan.probe_key_types)?;
        let (used, other) = if right_build {
            (&plan.r_used, &plan.r_used_in_other_condition)
        } else {
            (&plan.l_used, &plan.l_used_in_other_condition)
        };
        let need_scan = match plan.join_type {
            JoinType::Inner | JoinType::LeftOuterSemiJoin | JoinType::AntiLeftOuterSemiJoin => {
                false
            }
            JoinType::LeftOuter | JoinType::SemiJoin | JoinType::AntiSemiJoin => !right_build,
            JoinType::RightOuter => right_build,
            JoinType::FullOuter => unreachable!("unsupported join type"),
        };
        let mut table_meta = JoinTableMeta::new(
            &plan.build_key_indices,
            &categories,
            &build_key_types,
            &probe_key_types,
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
        table_meta.row_length = if table_meta.is_fixed_length {
            widths.iter().flatten().sum()
        } else {
            0
        };
        let layout = RowLayoutMeta::from_join_table_meta(&table_meta, widths);
        let keys = |indices: &Vec<usize>, types: &Vec<FieldType>| JoinKeyColumns {
            indices: indices.clone(),
            types: types.clone(),
            modes: table_meta.serialize_modes.clone(),
        };
        let build_keys = keys(&plan.build_key_indices, &plan.build_key_types);
        let probe_keys = keys(&plan.probe_key_indices, &plan.probe_key_types);
        let not_null: Vec<_> = build_types
            .iter()
            .map(|field| field.flags() & FieldTypeFlags::NOT_NULL != 0)
            .collect();
        let mut ctx = HashJoinCtxV2::new(plan.concurrency, plan.join_type, right_build);
        ctx.has_build_filter = !plan.build_filter.is_empty();
        ctx.has_other_condition = !plan.other_condition.is_empty();
        ctx.need_scan_row_table_after_probe_done = need_scan;
        if self.runtime_stats_source.is_some() {
            // Go `OpenSelf`: `stats` with `concurrent`, then `reset` with
            // `spill.partitionNum` and `isHashJoinGA`.
            let stats = super::stats::HashJoinRuntimeStatsV2::shared(
                plan.concurrency,
                ctx.partition_number,
                self.is_ga,
            );
            ctx.stats = Some(Arc::clone(&stats));
            self.stats = Some(stats);
            // Go `OpenSelf`: `e.hashStateStats = NewHashStateRuntimeStats()`.
            let hash_state = Arc::new(tidb_execdetails::runtime_stats::HashStateRuntimeStats::new());
            ctx.hash_state_stats = Some(Arc::clone(&hash_state));
            self.hash_state_stats = Some(hash_state);
            // Go `OpenSelf`: `w.JoinProbe.resetJoinedRows(e.RuntimeStats() != nil)`.
            let joined_rows = Arc::new(
                (0..plan.concurrency)
                    .map(|_| tidb_goruntime::sync::Mutex::new(tidb_execdetails::runtime_stats::JoinedRowsRuntimeStats::default()))
                    .collect::<Vec<_>>(),
            );
            ctx.joined_rows = Some(Arc::clone(&joined_rows));
            self.joined_rows = Some(joined_rows);
        }
        let operator_tracker = Arc::clone(
            self.operator_tracker
                .get_or_insert_with(|| self.memory.operator_tracker(self.meta.id())),
        );
        let mut build = HashJoinV2Exec::new(ctx, &plan.build_key_indices, &not_null);
        build.memory_tracker = Some(Arc::clone(&operator_tracker));
        if self.memory.tmp_storage_on_oom() && build.ctx.partition_number > 1 {
            build.init_max_spill_round();
        }
        build
            .hash_table_context
            .memory_tracker
            .attach_to(&operator_tracker);
        let spill = HashJoinSpill::new(
            plan.concurrency,
            build.ctx.partition_number,
            self.children[usize::from(!right_build)]
                .as_ref()
                .expect("probe child missing before Open")
                .ret_field_types(),
            build.hash_table_context.memory_tracker.clone(),
            self.memory.clone(),
            self.meta.id(),
        );
        spill.register();
        self.runtime = Some(Arc::new(Runtime {
            build_state: Some(BuildState { build, spill }),
            restored_build_in_disk: Vec::new(),
            restored_probe_in_disk: Vec::new(),
            round: 0,
            table_meta,
            layout,
            build_keys,
            probe_keys,
            joined_types: self
                .children
                .iter()
                .filter_map(|child| child.as_ref())
                .flat_map(|child| child.ret_field_types().iter().cloned())
                .collect(),
        }));
        self.finished = false;
        Ok(())
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> HashJoinV2Executor<C> {
    fn prepare(&mut self, required_rows: usize) -> Result<(), ExecError> {
        let plan = &self.plan;
        let build_index = usize::from(plan.right_as_build_side);
        let runtime = Arc::get_mut(self.runtime.as_mut().expect("opened V2 runtime"))
            .expect("build starts before sharing the table");
        let filter: Option<Arc<JoinFilter<'static>>> = (!plan.build_filter.is_empty()).then(|| {
            Arc::new(JoinFilter::new(
                self.context.clone(),
                plan.build_filter.clone(),
                plan.vectorized,
            ))
        });
        let first_probe = if runtime.restored_probe_in_disk.is_empty() {
            let mut build_child = self.children[build_index]
                .take()
                .expect("build child missing before prepare");
            let probe = self.children[1 - build_index]
                .as_deref_mut()
                .expect("probe child missing before prepare");
            let mut build_state = runtime
                .build_state
                .take()
                .expect("V2 build state missing before build");
            // Go `hash_join_base.go` probe fetcher: `exec.NewFirstChunk`.
            let mut first_probe = tidb_executor_internal_exec::new_first_chunk(&*probe);
            if build_state.build.ctx.should_limit_probe_fetch_size() {
                first_probe.set_required_rows(required_rows as isize, probe.max_chunk_size());
            }
            let layout = runtime.layout.clone();
            let build_keys = runtime.build_keys.clone();
            let memory = self.memory.clone();
            let build_memory = memory.clone();
            let build_filter = filter.clone();
            let concurrency = plan.concurrency;
            let (build_result_tx, build_result_rx) = tidb_goruntime::chan::bounded::<(
                BuildState,
                Box<dyn Executor>,
                Result<usize, ExecError>,
            )>(1);
            let coordinator = tidb_goruntime::worker_pool::LanePool::new("hash-join-build-coordinator", 1);
            // Go starts fetchAndBuildHashTable independently, and its probe
            // fetcher calls Next BEFORE wait4BuildSide. Keep exactly that one
            // chunk (including EOF), and never probe an unfinished table.
            coordinator
                .submit(move || {
                    let build_result = tidb_driver_error::panic_recovery::recover_and_log(tidb_logutil::log_wait_group_panic, || {
                        let mut build_context = BuildContext::new(
                            &layout,
                            PartitionInfo::new(concurrency),
                            &build_keys,
                        );
                        build_context.build_filter = build_filter.as_ref();
                        build_state
                            .build
                            .fetch_and_build_hash_table(
                                BuildInput::Child(build_child.as_mut()),
                                &build_context,
                                &build_memory,
                                Some(&mut build_state.spill),
                            )
                    });
                    let _ = build_result_tx.send((build_state, build_child, build_result));
                })
                .map_err(|_| ExecError::internal("hash join build coordinator stopped"))?;
            let probe_result = recover_worker_panic(|| {
                let fetched = probe.next(&mut first_probe);
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
                fetched?;
                crate::trigger_intest(2)?;
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/join/issue30289", |value| {
                    if value.bool() {
                        first_probe.reset();
                    }
                });
                Ok(())
            });
            let (build_state, build_child, build_result) =
                build_result_rx.recv().map_err(|_| {
                    ExecError::internal("hash join build coordinator exited without a result")
                })?;
            runtime.build_state = Some(build_state);
            self.children[build_index] = Some(build_child);
            // Fetch errors precede wait4BuildSide in Go. Join ownership even
            // on failure before returning either error to the parent.
            probe_result?;
            build_result?;
            memory.check()?;
            drop(coordinator);
            Some(first_probe)
        } else {
            let build_state = runtime
                .build_state
                .as_mut()
                .expect("V2 build state missing before restore");
            let fields = build_state.spill.build_field_types().to_vec();
            let mut build_context = BuildContext::new(
                &runtime.layout,
                PartitionInfo::new(plan.concurrency),
                &runtime.build_keys,
            );
            build_context.build_filter = filter.as_ref();
            build_state.build.fetch_and_build_hash_table(
                BuildInput::Restored { files: std::mem::take(&mut runtime.restored_build_in_disk), fields },
                &build_context,
                &self.memory,
                Some(&mut build_state.spill),
            )?;
            None
        };

        let runtime = self.runtime.as_ref().expect("built V2 runtime");
        let shared = Arc::clone(runtime);
        let plan = Arc::clone(plan);
        let context = self.context.clone();
        let max_chunk_size = self.meta.max_chunk_size();
        let build_state = runtime
            .build_state
            .as_ref()
            .expect("V2 build state missing after build");
        self.probe = Some(ProbeStage::new_with_spill(
            &mut self.children[1 - build_index],
            &self.meta,
            &build_state.build,
            self.memory.clone(),
            build_state
                .spill
                .spilled_partitions()
                .iter()
                .any(|&part| part),
            !runtime.restored_probe_in_disk.is_empty(),
            first_probe,
            move |worker_id, worker, memory| {
                let runtime = &*shared;
                let build_state = runtime
                    .build_state
                    .as_ref()
                    .expect("V2 build state missing during probe");
                let build = &build_state.build;
                let ctx = ProbeContext {
                    spill: Some(&build_state.spill),
                    hash_table: &build.hash_table_context.hash_table,
                    meta: &runtime.layout,
                    column_count_needed_for_other_condition: runtime
                        .table_meta
                        .column_count_needed_for_other_condition,
                    total_column_number: runtime.table_meta.total_column_number,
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
                    max_chunk_size,
                };
                let filter = (!plan.probe_filter.is_empty()).then(|| {
                    JoinFilter::new(context.clone(), plan.probe_filter.clone(), plan.vectorized)
                });
                let condition = (!plan.other_condition.is_empty()).then(|| {
                    JoinOtherCondition::new(
                        context.clone(),
                        plan.other_condition.clone(),
                        &runtime.joined_types,
                        max_chunk_size,
                        plan.vectorized,
                    )
                });
                let nullable: Vec<_> = plan
                    .probe_key_types
                    .iter()
                    .map(|field| field.flags() & FieldTypeFlags::NOT_NULL == 0)
                    .collect();
                macro_rules! probe {
                    ($kind:ident) => {
                        Box::new($kind::new(
                            ctx,
                            worker_id,
                            plan.probe_key_indices.clone(),
                            &nullable,
                            plan.right_as_build_side,
                            runtime.probe_keys.clone(),
                            filter.as_ref(),
                            condition,
                        ))
                    };
                }
                let mut probe: Box<dyn ProbeV2> = match plan.join_type {
                    JoinType::Inner => probe!(InnerJoinProbe),
                    JoinType::LeftOuter | JoinType::RightOuter => Box::new(OuterJoinProbe::new(
                        ctx,
                        worker_id,
                        plan.join_type,
                        plan.probe_key_indices.clone(),
                        &nullable,
                        plan.right_as_build_side,
                        runtime.probe_keys.clone(),
                        filter.as_ref(),
                        condition,
                    )),
                    JoinType::SemiJoin => probe!(SemiJoinProbe),
                    JoinType::AntiSemiJoin => probe!(AntiSemiJoinProbe),
                    JoinType::LeftOuterSemiJoin => probe!(LeftOuterSemiJoinProbe),
                    JoinType::AntiLeftOuterSemiJoin => probe!(AntiLeftOuterSemiJoinProbe),
                    JoinType::FullOuter => unreachable!("unsupported join type"),
                };
                if runtime.restored_probe_in_disk.is_empty() {
                    worker.run(probe.as_mut(), memory);
                } else {
                    let mut in_disk = runtime.restored_probe_in_disk[worker_id].lock().unwrap();
                    let chunk = Chunk::new_chunk_with_capacity(
                        build_state.spill.probe_field_types(),
                        SPILL_CHUNK_SIZE,
                    );
                    worker.run_restored(probe.as_mut(), memory, &mut in_disk, chunk);
                }
            },
        )?);
        Ok(())
    }

    fn next_restore_partition(&mut self) -> Result<bool, ExecError> {
        if let Some(mut stage) = self.probe.take() {
            let close_result = stage.close();
            if let Some(source) = stage.take_source() {
                let probe_index = usize::from(!self.plan.right_as_build_side);
                debug_assert!(self.children[probe_index].is_none());
                self.children[probe_index] = Some(source);
            }
            close_result?;
        }
        // Go `HashJoinV2Exec.reset` after every round.
        if let Some(stats) = &self.stats {
            stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .reset_current_round();
        }
        let runtime = Arc::get_mut(self.runtime.as_mut().expect("opened V2 runtime"))
            .expect("round workers joined before restore");
        let build_state = runtime
            .build_state
            .as_mut()
            .expect("V2 build state missing before restore");
        build_state.build.release_build_memory();
        runtime.restored_build_in_disk.clear();
        runtime.restored_probe_in_disk.clear();
        build_state
            .spill
            .prepare_for_restoring(runtime.round, build_state.build.ctx.max_spill_round)?;
        let Some(partition) = build_state.spill.pop_restore() else {
            return Ok(false);
        };
        runtime.round = partition.round;
        if let Some(stats) = &self.stats {
            stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .set_spill_round(partition.round);
        }
        (runtime.restored_build_in_disk, runtime.restored_probe_in_disk) =
            partition.files.into_iter().map(|files| (files.build, Mutex::new(files.probe))).unzip();
        Ok(true)
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> HashJoinV2Executor<C> {
    /// Go `OpenSelf`: the join opened over children its caller already
    /// opened (Go's index join builds one over each task's inner executor);
    /// `Close` closes them.
    ///
    /// # Errors
    /// As [`Executor::open`].
    pub fn open_self(&mut self) -> Result<(), ExecError> {
        self.children_open = true;
        recover_worker_panic(|| self.open_runtime())
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> Executor for HashJoinV2Executor<C> {
    fn open(&mut self) -> Result<(), ExecError> {
        self.close_owned()?;
        self.children_open = true;
        for child in self.children.iter_mut().flatten() {
            child.open()?;
        }
        recover_worker_panic(|| self.open_runtime())
    }

    fn next(&mut self, output: &mut Chunk) -> Result<(), ExecError> {
        output.reset();
        if self.finished {
            return Ok(());
        }
        if self.runtime.is_none() {
            return Err(ExecError::internal("V2 Next before Open"));
        }
        let result = recover_worker_panic(|| {
            loop {
                if self.probe.is_none() {
                    self.prepare(output.required_rows())?;
                }
                self.probe
                    .as_mut()
                    .expect("prepared V2 probe")
                    .next(output)?;
                if output.num_rows() != 0 {
                    return Ok(());
                }
                if !self.next_restore_partition()? {
                    self.finished = true;
                    return Ok(());
                }
            }
        });
        if result.is_err() {
            self.finished = true;
            if let Some(mut stage) = self.probe.take() {
                let _ = stage.close();
                if let Some(source) = stage.take_source() {
                    let probe_index = usize::from(!self.plan.right_as_build_side);
                    debug_assert!(self.children[probe_index].is_none());
                    self.children[probe_index] = Some(source);
                }
            }
        }
        result
    }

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

impl<C> Drop for HashJoinV2Executor<C> {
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

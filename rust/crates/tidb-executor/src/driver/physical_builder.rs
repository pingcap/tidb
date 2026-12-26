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

//! Go `executorBuilder.build`: instantiate a retained physical SELECT tree.
//!
//! Fresh plans and plans rebuilt by `RebuildPlan4CachedPlan` enter the same
//! constructor switch. This module must not inspect the SQL AST to choose
//! access, aggregation, join, sort, or reader policy; the AST is used only
//! for client-visible result-column labels.

use tidb_planner::stmt_ctx::PlannerStmtCtx as _;
use crate::mem_table_retrieval::StmtMemTableRetrieval as _;
use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_goruntime::time::Instant;

use crate::access_path::{HandleOutputColumn, LookupProbePart};
use crate::batch_point_get::BatchPointGetExec;
use crate::point_get::PointGetExecutor;
use tidb_executor_join::index_lookup::LookupProbeBound;
use crate::apply::NestedLoopApplyExec;
use tidb_executor_internal_exec::index_usage_reporter::{CopIndexUsageExec, PointCommand, PointIndexUsageExec};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_executor_join::executor::{HashJoinV2Executor, HashJoinV2Plan};
use crate::index_merge_reader::{
    IndexMergeReaderExecutor, MergeByItem, PartialHandleSource,
    PushedDownLimit as ExecutorPushedDownLimit,
};
use tidb_executor_join::join::{IndexLookupPlan, IndexLookupSource, IndexProbeKeyDomain, JoinExec, JoinKind};
use tidb_executor_join::joiner::{new_joiner, JoinType as JoinerType, JoinerChunkSizes};
use tidb_table::tables::TableHandle;
use tidb_table::tables::RowDecodeContext;
use crate::limit::LimitExec;
use crate::mem_table::MemTableSourceExec;
use crate::physical_cte::{
    CteExec, CteProducer, CteTableReaderExec, SharedCteProducer, SharedCteStorage,
};
use crate::projection::ProjectionExec;
use crate::select_lock::{SelectLockExec, SelectedRecordKey};
use crate::selection::SelectionExec;
use tidb_executor_sortexec::SortExec;
use tidb_expression_aggregation::ByItems;
use crate::table_dual::TableDualExec;
use crate::table_sample::{EmptySampler, SampleOutputColumn, TableRegionSampler, TableSampleExecutor};
use tidb_executor_sortexec::topn::TopNExec;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expression_aggregation::{AggFuncDesc, AggFunctionMode};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_hack::GoCaseCompare;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::{
    BatchPointGetPlan, PhysicalIndexScan, PhysicalMemTable, PhysicalPlan, PointGetPlan,
    PhysicalTableSample, PhysicalTableScan,
};

use super::{SessionExtendedInfoSchema, DriverError};

/// Go `CTEStorages`: what one CTE's readers share.
#[derive(Default)]
struct CteStorages {
    /// Go `IterInTbl`, which the recursive part reads while the producer is
    /// still being built.
    iter_in: Mutex<Option<SharedCteStorage>>,
    /// Go `initOnce` and `Producer`: held while the producer is built, so
    /// that the other builders of this CTE wait for it.
    producer: Mutex<Option<SharedCteProducer>>,
}

/// Go `StmtCtx.CTEStorageMap`: a statement's CTE storages by
/// `IDForStorage`, shared by every builder of its executors -- those of a
/// parallel Apply's workers and of an index join's tasks too. A statement
/// without either allocates none.
#[derive(Default)]
struct CteStorageMap(std::sync::OnceLock<Arc<Mutex<HashMap<i32, Arc<CteStorages>>>>>);

impl CteStorageMap {
    /// The same map for another builder of the statement.
    fn share(&self) -> Self {
        Self(std::sync::OnceLock::from(Arc::clone(self.0.get_or_init(Arc::default))))
    }

    /// Go `loadCTEStorages`.
    fn load(&self, id: i32) -> Option<Arc<CteStorages>> {
        self.0.get()?.lock().unwrap().get(&id).cloned()
    }

    /// Go `loadOrStoreCTEStorages`.
    fn load_or_store(&self, id: i32) -> Arc<CteStorages> {
        Arc::clone(self.0.get_or_init(Arc::default).lock().unwrap().entry(id).or_default())
    }

    /// Every producer built so far.
    fn producers(&self) -> Vec<SharedCteProducer> {
        let Some(map) = self.0.get() else {
            return Vec::new();
        };
        let storages: Vec<_> = map.lock().unwrap().values().cloned().collect();
        storages.iter().filter_map(|storages| storages.producer.lock().unwrap().clone()).collect()
    }
}

#[derive(Default)]
struct BuildState {
    /// Go `handleCachedTable`'s `x.setDummy()`: the reader below a union
    /// scan over a cached table only provides its KV ranges.
    dummy_reader: bool,
    /// Building a `UnionScanExec`'s mem reader: Go's mem readers are not
    /// executors, so the copy records no `exec.Next` regions and no runtime
    /// statistics.
    untraced: bool,
    cte_storages: CteStorageMap,
    executor_runtime_stats_source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    /// Go `executorStats`' Top SQL registration of the statement being built.
    top_profiling: Option<Arc<dyn tidb_sessionctx::StatementHooks>>,
    /// Whether a `PhysicalProjection` may run Go's projection workers. Go
    /// keeps every projection serial inside INSERT/UPDATE/DELETE (its
    /// `inUpdateStmt`/`inDeleteStmt`/`inInsertStmt` builder flags, because
    /// those statements write the membuffer the workers would race).
    projection_workers_allowed: bool,
    /// Go `executorBuilder.hasLock`: a `SELECT ... FOR UPDATE` below keeps the
    /// projections above it serial for the same reason.
    has_lock: bool,
}

/// Go BasicRuntimeStats' lifecycle counters, which a write's root adds up
/// for its one `exec.Next` record.
#[derive(Clone, Copy, Default)]
struct PhysicalCallStats {
    open: Duration,
    next: Duration,
    close: Duration,
    loops: u64,
}

/// Go `UpdateExec` / `DeleteExec`'s own executor state, which this tier's
/// write drivers carry around the source they stream: the `memTracker` its
/// `Open` creates (`memory.NewTracker(e.ID(), -1)` attached to the statement
/// tracker) and, when runtime stats are collected, the `BasicRuntimeStats`
/// `exec.Open` / `exec.Next` / `exec.Close` record for the plan.
///
/// Building it is Go `Open`'s tracker creation and dropping it `Close`'s
/// deferred `memTracker.ReplaceBytesUsed(0)`; each is timed as that phase.
pub(crate) struct DmlExec {
    pub(crate) mem_tracker: tidb_variable::mem_quota::WriteMemory,
    /// Go `e.MaxChunkSize()`.
    pub(crate) max_chunk_size: usize,
    /// Go `e.AllocPool`, which `newDMLChildChunk` allocates the child chunk
    /// from.
    pub(crate) alloc_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    calls: Option<Mutex<PhysicalCallStats>>,
    /// Go `exec.Open` / `exec.Next` / `exec.Close`'s `BasicRuntimeStats` of
    /// the root in the statement's `RuntimeStatsColl`, which receives the
    /// one `Next` [`Self::calls`] adds up when the executor is dropped.
    runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
    /// The statement's `RuntimeStatsColl` and the root's plan id, which the
    /// executor's own stats groups register under.
    runtime_stats_source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    plan_id: i64,
    /// Go `InsertValues.stats` of an `InsertExec` / `ReplaceExec` whose
    /// runtime stats are collected (`collectRuntimeStatsEnabled`).
    insert: Option<Mutex<super::dml::InsertRuntimeStat>>,
    /// Go `UpdateExec.stats`, likewise.
    update: Option<super::dml::UpdateRuntimeStats>,
    /// Go `writeStats` (`InsertValues` / `UpdateExec` / `DeleteExec`):
    /// the processed DML work of this `Open`, when runtime stats are
    /// collected.
    write: Option<Mutex<tidb_execdetails::runtime_stats::WriteRuntimeStats>>,
}

impl DmlExec {
    /// Go `executorBuilder.buildUpdate` / `buildDelete` + `Open`'s tracker:
    /// the executor for the `Update_N` / `Delete_N` root `plan`, its basic
    /// stats registered under the plan when `runtime` collects them.
    pub(crate) fn new(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let runtime_stats = ctx
            .executor_runtime_stats_source()
            .and_then(|source| source.for_executor(i64::from(plan.id())));
        let calls = runtime_stats
            .is_some()
            .then(|| Mutex::new(PhysicalCallStats::default()));
        // Go `Open`'s `memory.NewTracker(e.ID(), -1)` + `AttachTo`.
        let start = Instant::now();
        let mem_tracker = ctx.statement_memory().write_accountant(i64::from(plan.id()));
        // Go `InsertExec` / `ReplaceExec` / `UpdateExec` / `DeleteExec.Open`:
        // `if e.RuntimeStats() != nil { e.writeStats = ... }`; the MView
        // delta executors keep none.
        let writes_rows = matches!(
            plan,
            PhysicalPlan::Dml(root) if matches!(root.go_operator.as_str(), "Insert" | "Update" | "Delete")
        );
        let write = (writes_rows && runtime_stats.is_some())
            .then(|| Mutex::new(tidb_execdetails::runtime_stats::WriteRuntimeStats::default()));
        if let Some(calls) = &calls {
            calls.lock().unwrap().open += start.elapsed();
        }
        Self {
            mem_tracker,
            max_chunk_size: ctx.executor_chunk_sizes().1,
            alloc_pool: ctx.chunk_allocator(),
            calls,
            runtime_stats,
            runtime_stats_source: ctx.executor_runtime_stats_source().cloned(),
            plan_id: i64::from(plan.id()),
            insert: None,
            update: None,
            write,
        }
    }

    /// Go `recordWriteCPUWork`: counts each processed target row even when
    /// no KV value changes. Clustered primary keys are part of the row key;
    /// columnar indexes add no KV index work.
    #[expect(clippy::cast_precision_loss, reason = "Go float64(rows) * float64(factor)")]
    pub(crate) fn record_write_cpu_work(&self, table: &tidb_model::TableInfo, rows: usize) {
        let Some(write) = &self.write else {
            return;
        };
        if rows == 0 {
            return;
        }
        // Walked in place: the indexes are the table's, which every session
        // shares, and a handle cloned per index would count on their lines.
        let mut factor = 1_usize;
        let _ = table.indices.visit_deref(|_, index| {
            if !(index.is_columnar_index() || (table.is_common_handle && index.primary)) {
                factor += 1;
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        write.lock().unwrap().cpu_work += rows as f64 * factor as f64;
    }

    /// [`Self::new`] for an `InsertExec` / `ReplaceExec`, whose collected
    /// stats also carry Go's `InsertRuntimeStat`.
    pub(crate) fn new_insert(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let mut dml = Self::new(plan, ctx);
        // Go `collectRuntimeStatsEnabled`: the statement collects runtime stats.
        if dml.runtime_stats.is_some() {
            dml.insert = Some(Mutex::new(super::dml::InsertRuntimeStat::default()));
        }
        dml
    }

    /// [`Self::new`] for an `UpdateExec`, whose collected stats also carry
    /// Go's `updateRuntimeStats`.
    pub(crate) fn new_update(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let mut dml = Self::new(plan, ctx);
        // Go `collectRuntimeStatsEnabled`: the statement collects runtime stats.
        if dml.runtime_stats.is_some() {
            dml.update = Some(super::dml::UpdateRuntimeStats::default());
        }
        dml
    }

    /// The `updateRuntimeStats` this executor's runtime stats carry.
    pub(crate) fn update_stats(&self) -> Option<&super::dml::UpdateRuntimeStats> {
        self.update.as_ref()
    }

    /// The `InsertRuntimeStat` this executor's runtime stats carry.
    pub(crate) fn insert_stats(&self) -> Option<&Mutex<super::dml::InsertRuntimeStat>> {
        self.insert.as_ref()
    }

    /// Go `exec.Open(ctx, e)`: the executor's `Open`, which opens its child.
    pub(crate) fn open<T>(&self, open: impl FnOnce() -> T) -> T {
        self.record(open, |calls, elapsed| calls.open += elapsed)
    }

    /// Go `exec.Next(ctx, e, req)`: (part of) the one `Next` that reads the
    /// child and writes every row. A driver that opens or closes the child
    /// inside the region -- one that reads its whole source before writing --
    /// has that time recorded by [`Self::open`] / [`Self::close`], not here.
    /// As in Go, a panic in it is the statement's error.
    pub(crate) fn next<T>(&self, next: impl FnOnce() -> Result<T, DriverError>) -> Result<T, DriverError> {
        let next = || tidb_driver_error::panic_recovery::recover_panic(next, DriverError::from);
        let Some(calls) = &self.calls else {
            return next();
        };
        let lifecycle = |calls: &PhysicalCallStats| calls.open + calls.close;
        let before = lifecycle(&calls.lock().unwrap());
        let start = Instant::now();
        let result = next();
        let elapsed = start.elapsed();
        let mut calls = calls.lock().unwrap();
        let nested = lifecycle(&calls).saturating_sub(before);
        calls.next += elapsed.saturating_sub(nested);
        calls.loops = 1;
        result
    }

    /// Go `exec.Close(e)`: the executor's `Close`, which closes its child.
    pub(crate) fn close<T>(&self, close: impl FnOnce() -> T) -> T {
        self.record(close, |calls, elapsed| calls.close += elapsed)
    }

    /// The root's open, its one `Next` (no rows: a write returns none) and
    /// its close, into the statement's `RuntimeStatsColl`, when the executor
    /// is dropped (its close time includes detaching its tracker).
    fn flush_runtime_stats(&mut self) {
        let (Some(stats), Some(calls)) = (&self.runtime_stats, &self.calls) else {
            return;
        };
        let calls = *calls.lock().unwrap();
        stats.record_open(calls.open);
        stats.record_next(calls.next, 0);
        stats.record_close(calls.close);
        // Go `InsertExec.Close` / `UpdateExec.Close`'s deferred
        // `RuntimeStatsColl.RegisterStats(e.ID(), e.stats)`.
        let Some(source) = self.runtime_stats_source.as_ref() else {
            return;
        };
        if let Some(insert) = self.insert.take() {
            source.register_stats(
                self.plan_id,
                Box::new(super::dml::RegisteredInsertRuntimeStat {
                    stat: insert,
                    basic_time: calls.open + calls.next + calls.close,
                }),
            );
        }
        if let Some(update) = self.update.take() {
            source.register_stats(self.plan_id, Box::new(super::dml::RegisteredUpdateRuntimeStats(update)));
        }
        // Go `Close`'s first deferred registration, `writeStats`, runs last.
        if let Some(write) = &self.write {
            source.register_stats(self.plan_id, Box::new(*write.lock().unwrap()));
        }
    }

    fn record<T>(&self, run: impl FnOnce() -> T, add: impl FnOnce(&mut PhysicalCallStats, Duration)) -> T {
        let Some(calls) = &self.calls else {
            return run();
        };
        let start = Instant::now();
        let result = run();
        add(&mut calls.lock().unwrap(), start.elapsed());
        result
    }
}

impl Drop for DmlExec {
    fn drop(&mut self) {
        let start = Instant::now();
        self.mem_tracker.replace_bytes_used(0);
        if let Some(calls) = &self.calls {
            calls.lock().unwrap().close += start.elapsed();
        }
        self.flush_runtime_stats();
    }
}

/// Go `RuntimeStatsColl.RegisterStats(id, &RuntimeStatsWithConcurrencyInfo{..})`
/// with one `name:num` (`name:OFF` for `num == 0`).
fn register_concurrency_info(ctx: &crate::StmtContext, plan: &PhysicalPlan, name: &str, num: usize) {
    let Some(source) = ctx.executor_runtime_stats_source() else {
        return;
    };
    let stats = tidb_execdetails::RuntimeStatsWithConcurrencyInfo::default();
    stats.set_concurrency_info(vec![tidb_execdetails::ConcurrencyInfo::new(
        name,
        i64::try_from(num).unwrap_or(i64::MAX),
    )]);
    source.register_stats(i64::from(plan.id()), Box::new(stats));
}

impl BuildState {
    /// Go `PointGetExecutor.Init` / `buildBatchPointGet`: with
    /// `RuntimeStats() != nil` (EXPLAIN ANALYZE, or execution-info collection),
    /// a point reader owns a `SnapshotRuntimeStats` its snapshot collects
    /// into, registered on the plan's runtime stats.
    fn point_snapshot_runtime_stats(&self) -> Option<Arc<tikv_client::SnapshotRuntimeStats>> {
        self.executor_runtime_stats_source
            .is_some()
            .then(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()))
    }

    /// Go `e.RuntimeStats() != nil`: an apply publishes its cache use when the
    /// statement collects stats.
    fn apply_runtime_sink(&self) -> Option<crate::apply::native::ApplyRuntimeSink> {
        self.executor_runtime_stats_source
            .is_some()
            .then(|| Arc::new(Mutex::new(None)))
    }

    fn meter(
        &mut self,
        plan: &PhysicalPlan,
        executor: Box<dyn Executor>,
        memory: crate::StatementMemory,
    ) -> Box<dyn Executor> {
        let next_region = go_executor_next_region(plan);
        self.meter_as(plan, executor, memory, next_region)
    }

    /// [`Self::meter`] for an executor whose Go `exec.Next` region is
    /// `next_region` (`<Go type>.Next`), `None` for a node Go builds no
    /// executor for.
    fn meter_as(
        &mut self,
        plan: &PhysicalPlan,
        mut executor: Box<dyn Executor>,
        memory: crate::StatementMemory,
        next_region: Option<&'static str>,
    ) -> Box<dyn Executor> {
        let next_region = next_region.filter(|_| !self.untraced);
        let plan_id = i64::from(plan.base().base.id());
        let runtime_stats = (plan_id > 0 && !self.untraced)
            .then(|| {
                self.executor_runtime_stats_source
                    .as_ref()
                    .and_then(|source| source.for_executor(plan_id))
            })
            .flatten();
        let trace = next_region.and_then(|_| GoExecutorTrace::for_plan(plan));
        executor = Box::new(SqlKillerCheckExec {
            child: executor,
            memory: Some(memory),
            runtime_stats,
            next_region,
            trace,
            top_profiling: self.top_profiling.clone(),
        });
        executor
    }
}

/// Applies Go `exec.Next`'s before/after SQL-killer checks to every operator
/// constructed from the retained physical tree. Child executors call their
/// trait methods directly, so each built node needs its own boundary.
struct SqlKillerCheckExec {
    child: Box<dyn Executor>,
    /// The statement's memory and killer; `None` while the executor is kept
    /// between executions ([`Executor::kept_for_reuse`]).
    memory: Option<crate::StatementMemory>,
    runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
    /// Go `exec.Next`'s `tracing.StartRegionEx(ctx, <type>.Next)` for the
    /// executor Go builds for the node.
    next_region: Option<&'static str>,
    /// The regions and events the node's Go executor adds itself.
    trace: Option<Box<GoExecutorTrace>>,
    /// Go `exec.Next`'s `RegisterSQLAndPlanInExecForTopProfiling`.
    top_profiling: Option<Arc<dyn tidb_sessionctx::StatementHooks>>,
}

/// The trace a node's Go executor adds to its own `Open`, `Next` and
/// `Close`.
#[derive(Default)]
struct GoExecutorTrace {
    /// The region its `Open` opens and whether the children's opens run
    /// under it (`StartRegionEx`): `TableReaderExecutor.Open`,
    /// `UnionScanExec.Open`, `TableSampleExecutor.Open`.
    open_region: Option<(&'static str, bool)>,
    /// The region its `Open` opens after its child's: `UnionScanExec.open`'s
    /// `buildMem*Reader` over the child reader. (Here the transaction's
    /// buffered rows are merged by the storage the reader reads.)
    after_open_region: Option<&'static str>,
    /// The `logutil.Eventf` its `Next` logs on every call: a table reader's
    /// `table scan table: <name>, range: <ranges>` (`%v` of its
    /// `[]*ranger.Range`), built only for a traced statement.
    next_event: Option<String>,
    /// `LimitExec.Close`'s `limitExec.Close` span, opened under the span
    /// its `Open` ran in when the close took over a millisecond.
    limit_close: bool,
    open_span: Option<tidb_tracing::Span>,
}

impl GoExecutorTrace {
    fn for_plan(plan: &PhysicalPlan) -> Option<Box<Self>> {
        let trace = match plan {
            PhysicalPlan::TableReader(reader) => Self {
                open_region: Some(("TableReaderExecutor.Open", true)),
                next_event: tidb_tracing::current_span()
                    .and_then(|_| reader.table_scan_plan())
                    .map(|scan| {
                        let ranges = scan
                            .ranges
                            .iter()
                            .map(tidb_ranger::types::Range::to_display_string)
                            .collect::<Vec<_>>()
                            .join(" ");
                        format!(
                            "table scan table: {}, range: [{ranges}]",
                            scan.table_name.to_lowercase()
                        )
                    }),
                ..Self::default()
            },
            PhysicalPlan::UnionScan(_) => {
                // A Selection the builder put over the reader for virtual
                // columns is looked through.
                let mut reader = plan.children().first();
                if let Some(PhysicalPlan::Selection(_)) = reader {
                    reader = reader.and_then(|selection| selection.children().first());
                }
                Self {
                    open_region: Some(("UnionScanExec.Open", true)),
                    after_open_region: Some(match reader {
                        Some(PhysicalPlan::IndexReader(_)) => "buildMemIndexReader",
                        Some(PhysicalPlan::IndexLookUpReader(_)) => "buildMemIndexLookUpReader",
                        Some(PhysicalPlan::IndexMergeReader(_)) => "buildMemIndexMergeReader",
                        _ => "buildMemTableReader",
                    }),
                    ..Self::default()
                }
            }
            PhysicalPlan::TableSample(_) => Self {
                open_region: Some(("TableSampleExecutor.Open", false)),
                ..Self::default()
            },
            PhysicalPlan::Limit(_) => Self {
                limit_close: true,
                ..Self::default()
            },
            _ => return None,
        };
        Some(Box::new(trace))
    }
}

/// Go `reflect.TypeOf(e).String() + ".Next"` for the executor
/// `executorBuilder.build` makes from `plan`; `None` for a node Go builds no
/// executor of its own for.
fn go_executor_next_region(plan: &PhysicalPlan) -> Option<&'static str> {
    Some(match plan {
        PhysicalPlan::Projection(_) => "*executor.ProjectionExec.Next",
        PhysicalPlan::Selection(_) => "*executor.SelectionExec.Next",
        PhysicalPlan::TableDual(_) => "*executor.TableDualExec.Next",
        PhysicalPlan::PointGet(_) => "*executor.PointGetExecutor.Next",
        PhysicalPlan::BatchPointGet(_) => "*executor.BatchPointGetExec.Next",
        PhysicalPlan::TableReader(_) => "*executor.TableReaderExecutor.Next",
        PhysicalPlan::IndexReader(_) => "*executor.IndexReaderExecutor.Next",
        PhysicalPlan::IndexLookUpReader(_) => "*executor.IndexLookUpExecutor.Next",
        PhysicalPlan::IndexMergeReader(_) => "*executor.IndexMergeReaderExecutor.Next",
        PhysicalPlan::Limit(_) => "*executor.LimitExec.Next",
        PhysicalPlan::TopN(_) => "*sortexec.TopNExec.Next",
        PhysicalPlan::Sort(_) => "*sortexec.SortExec.Next",
        PhysicalPlan::HashAgg(_) => "*aggregate.HashAggExec.Next",
        PhysicalPlan::StreamAgg(_) => "*aggregate.StreamAggExec.Next",
        PhysicalPlan::HashJoin(_) => "*join.HashJoinV1Exec.Next",
        PhysicalPlan::MergeJoin(_) => "*join.MergeJoinExec.Next",
        PhysicalPlan::Apply(_) => "*join.NestedLoopApplyExec.Next",
        PhysicalPlan::UnionAll(_) => "*unionexec.UnionExec.Next",
        PhysicalPlan::MaxOneRow(_) => "*executor.MaxOneRowExec.Next",
        PhysicalPlan::Show(_) => "*executor.ShowExec.Next",
        PhysicalPlan::Lock(_) => "*executor.SelectLockExec.Next",
        PhysicalPlan::CTE(_) => "*executor.CTEExec.Next",
        PhysicalPlan::CTETable(_) => "*executor.CTETableReaderExec.Next",
        PhysicalPlan::Sequence(_) => "*executor.SequenceExec.Next",
        PhysicalPlan::CalcFoundRows(_) => "*executor.CalcFoundRowsExec.Next",
        PhysicalPlan::UnionScan(_) => "*executor.UnionScanExec.Next",
        PhysicalPlan::TableSample(_) => "*executor.TableSampleExecutor.Next",
        PhysicalPlan::Expand(_) => "*executor.ExpandExec.Next",
        PhysicalPlan::Shuffle(_) => "*executor.ShuffleExec.Next",
        _ => return None,
    })
}

fn checked_executor(child: Box<dyn Executor>, memory: crate::StatementMemory) -> Box<dyn Executor> {
    checked_executor_with_stats(child, memory, None)
}

fn checked_executor_with_stats(
    child: Box<dyn Executor>,
    memory: crate::StatementMemory,
    runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
) -> Box<dyn Executor> {
    Box::new(SqlKillerCheckExec {
        child,
        memory: Some(memory),
        runtime_stats,
        next_region: None,
        trace: None,
        top_profiling: None,
    })
}

impl Executor for SqlKillerCheckExec {
    /// Not an executor of Go's: every optional hook answers as the executor
    /// it wraps does (Go's `Detach` included).
    fn transparent_child(&mut self) -> Option<&mut dyn Executor> {
        Some(self.child.as_mut())
    }

    fn transparent_child_ref(&self) -> Option<&dyn Executor> {
        Some(self.child.as_ref())
    }

    fn open(&mut self) -> Result<(), crate::ExecError> {
        let trace = self.trace.as_deref_mut();
        let _region = trace
            .as_ref()
            .and_then(|trace| trace.open_region)
            .map(|(name, enter)| {
                if enter {
                    tidb_tracing::start_thread_region_ex(name)
                } else {
                    tidb_tracing::start_thread_region(name)
                }
            });
        let after_open = trace.and_then(|trace| {
            if trace.limit_close {
                trace.open_span = tidb_tracing::current_span();
            }
            trace.after_open_region
        });
        let start = self.runtime_stats.as_ref().map(|_| Instant::now());
        let result = tidb_driver_error::panic_recovery::recover_executor_panic(|| self.child.open());
        if let (Some(stats), Some(start)) = (&self.runtime_stats, start) {
            stats.record_open(start.elapsed());
        }
        if result.is_ok() {
            if let Some(name) = after_open {
                tidb_tracing::start_thread_region(name).end();
            }
        }
        result
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
        let _region = self
            .next_region
            .map(tidb_tracing::start_thread_region_ex);
        if let Some(event) = self
            .trace
            .as_ref()
            .and_then(|trace| trace.next_event.as_ref())
        {
            tidb_tracing::thread_event(|| event.clone());
        }
        // A goroutine past its time slice yields between operators.
        tidb_goruntime::proc::preempt_point();
        let start = self.runtime_stats.as_ref().map(|_| Instant::now());
        if let Some(hooks) = &self.top_profiling {
            hooks.register_top_profiling();
        }
        let result = tidb_driver_error::panic_recovery::recover_executor_panic(|| {
            let check = |memory: &Option<crate::StatementMemory>| {
                memory.as_ref().map_or(Ok(()), |memory| memory.check().map_err(crate::ExecError::from))
            };
            check(&self.memory)?;
            self.child.next(req)?;
            check(&self.memory)
        });
        if let (Some(stats), Some(start)) = (&self.runtime_stats, start) {
            stats.record_next(start.elapsed(), req.num_rows() as i64);
        }
        result
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
        let close_started = Instant::now();
        let start = self.runtime_stats.as_ref().map(|_| close_started);
        let result = tidb_driver_error::panic_recovery::recover_executor_panic(|| self.child.close());
        if let (Some(stats), Some(start)) = (&self.runtime_stats, start) {
            stats.record_close(start.elapsed());
        }
        // Go `LimitExec.Close`: a close over a millisecond gets its own span
        // under the span its `Open` ran in, started when the close began.
        if let Some(parent) = self
            .trace
            .as_ref()
            .and_then(|trace| trace.open_span.as_ref())
        {
            let closing = close_started.elapsed();
            if closing > Duration::from_millis(1) {
                let tracer = parent.tracer();
                // The span takes wall time from std's clock.
                tracer
                    .start_span_child_of_at(
                        "limitExec.Close",
                        parent.context(),
                        tracer.system_time_of(std::time::Instant::now() - closing),
                    )
                    .finish();
            }
        }
        result
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.child.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.child.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.child.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.child.new_chunk()
    }

    /// Go `Recreated`'s new `BaseExecutor`: the statement's memory, runtime
    /// stats and profiling hooks for `exec.Next`.
    fn recreated(&mut self, recreate: &mut tidb_executor_internal_exec::Recreate<'_>) -> bool {
        let Some(parts) = recreate.builder.downcast_mut::<crate::point_get::PointGetRecreate>() else {
            return false;
        };
        let Some(crate::point_get::KillerCheckRecreate { memory, runtime_stats, top_profiling }) = parts.killer.take() else {
            return false;
        };
        if self.trace.is_some() {
            return false;
        }
        self.memory = Some(memory);
        self.runtime_stats = runtime_stats;
        self.top_profiling = top_profiling;
        self.child.recreated(recreate)
    }

    fn kept_for_reuse(&mut self) -> bool {
        if self.trace.is_some() || !self.child.kept_for_reuse() {
            return false;
        }
        self.memory = None;
        self.runtime_stats = None;
        self.top_profiling = None;
        true
    }
}

/// Go `BatchPointGetExec.initialize`'s `slices.SortFunc(e.handles, less)`.
/// Unsigned integer handles compare their stored bits, while signed and
/// common handles use their natural order.
fn sort_handles_for_keep_order(
    handles: &mut [TableHandle],
    desc: bool,
    unsigned_pk_is_handle: bool,
) {
    handles.sort_by(|left, right| {
        let ordering = if unsigned_pk_is_handle {
            match (left, right) {
                (TableHandle::Int(left), TableHandle::Int(right)) => {
                    (*left as u64).cmp(&(*right as u64))
                }
                _ => left.cmp(right),
            }
        } else {
            left.cmp(right)
        };
        if desc {
            ordering.reverse()
        } else {
            ordering
        }
    });
}

/// Go `MaxOneRowExec`: emit one row (NULL when the child is empty) and reject
/// a second row. The retained physical operator caps its child request at two;
/// this executor still performs the second pull because not every child fills
/// a requested chunk.
struct MaxOneRowExec {
    meta: ExecutorMeta,
    child: Box<dyn Executor>,
    evaluated: bool,
}

impl MaxOneRowExec {
    fn new(meta: ExecutorMeta, child: Box<dyn Executor>) -> Self {
        Self {
            meta,
            child,
            evaluated: false,
        }
    }
}

impl Executor for MaxOneRowExec {
    fn open(&mut self) -> Result<(), crate::ExecError> {
        self.evaluated = false;
        self.child.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
        req.reset();
        if self.evaluated {
            return Ok(());
        }
        self.evaluated = true;
        self.child.next(req)?;
        match req.num_rows() {
            0 => {
                if self.meta.schema().is_empty() {
                    req.set_num_virtual_rows(1);
                } else {
                    for column in 0..self.meta.schema().len() {
                        req.append_null(column);
                    }
                }
                Ok(())
            }
            1 => {
                let mut extra = self.child.new_chunk();
                self.child.next(&mut extra)?;
                if extra.num_rows() == 0 {
                    Ok(())
                } else {
                    Err(tidb_exeerrors::ERR_SUBQUERY_MORE_THAN1_ROW
                        .gen_with_stack_by_args(&[])
                        .into())
                }
            }
            _ => Err(tidb_exeerrors::ERR_SUBQUERY_MORE_THAN1_ROW
                .gen_with_stack_by_args(&[])
                .into()),
        }
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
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

/// Go `buildCheckTable`'s lookups: each reader built by
/// `buildNoRangeIndexLookUpReader` and armed by `buildIndexLookUpChecker`.
///
/// # Errors
/// A reader that does not build.
pub(crate) fn build_check_table_lookups(
    readers: &[PhysicalPlan],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<crate::index_lookup::IndexLookUpExecutor>, DriverError> {
    let mut reader_execs = Vec::with_capacity(readers.len());
    for plan in readers {
        let PhysicalPlan::IndexLookUpReader(reader) = plan else {
            return Err(DriverError::unsupported("an admin check reader is not an index lookup"));
        };
        let mut reader_exec = crate::index_lookup::IndexLookUpExecutor::build_no_range_index_look_up_reader(
            meta(ctx, plan, plan_schema(plan)?),
            ctx,
            catalog,
            reader,
        )
        .map_err(DriverError::from)?;
        reader_exec.build_index_look_up_checker(reader).map_err(DriverError::from)?;
        reader_execs.push(reader_exec);
    }
    Ok(reader_execs)
}

fn plan_schema_owned(plan: &PhysicalPlan) -> Result<Schema, DriverError> {
    plan_schema(plan).map(Arc::unwrap_or_clone)
}

fn plan_schema(plan: &PhysicalPlan) -> Result<Arc<Schema>, DriverError> {
    plan.schema_shared()
        .cloned()
        .ok_or_else(|| DriverError::unsupported("a physical operator has no schema"))
}

fn unary_schema(plan: &PhysicalPlan, child: &dyn Executor) -> Arc<Schema> {
    plan.base()
        .base
        .schema_shared()
        .cloned()
        .unwrap_or_else(|| Arc::new(child.schema().clone()))
}

/// Go `retrieveColumnIdxsUsedByChild`: returns the child-column projection
/// needed when a physical schema producer has pruned or reordered its output.
/// A missing column cancels inline projection, matching Go's executor builder.
fn inline_projection_offsets(output: &Schema, child: &Schema) -> Option<Vec<usize>> {
    let mut offsets = Vec::with_capacity(output.len());
    for column in &output.columns {
        offsets.push(position_in_child(column, child)?);
    }
    (offsets.len() != child.len()
        || offsets
            .iter()
            .enumerate()
            .any(|(output, child)| output != *child))
    .then_some(offsets)
}

fn meta(ctx: &crate::StmtContext, plan: &PhysicalPlan, schema: impl Into<Arc<Schema>>) -> ExecutorMeta {
    let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
    let schema = schema.into();
    let id = i64::from(plan.base().base.id());
    // The plan's own schema: its result types are kept beside it.
    let base = &plan.base().base;
    let kept = base
        .schema_shared()
        .filter(|own| Arc::ptr_eq(own, &schema))
        .and_then(|_| base.ret_types());
    match kept {
        Some(types) => ExecutorMeta::new_with_types(schema, Arc::clone(types), id, init_cap, max_chunk_size),
        None => ExecutorMeta::new_shared(schema, id, init_cap, max_chunk_size),
    }
    .with_alloc_pool(ctx.chunk_allocator())
}

fn only_child(plan: &PhysicalPlan) -> Result<&PhysicalPlan, DriverError> {
    let [child] = plan.children() else {
        return Err(DriverError::unsupported(
            "a unary physical operator has the wrong child count",
        ));
    };
    Ok(child)
}

fn resolve_expression(
    mut expression: Expression,
    schema: &Schema,
) -> Result<Expression, DriverError> {
    super::planner_bridge::materialize_physical_expression(&mut expression);
    resolve_by_identity_or_bound_position(&mut expression, schema)?;
    Ok(expression)
}

/// The position of `column` in its child's rows.
///
/// Go reads a column at the `Index` that `ResolveIndices` bound before
/// postOptimize (`physical.resolve_indices()` here). A built child may be
/// shaped differently from its plan, so a column whose identity is elsewhere
/// in the child is read there. One whose identity is no longer in the child
/// keeps Go's position: `eliminatePhysicalProjection` drops a strict identity
/// projection whose own columns are new identities over the same positions (a
/// `MAX(b)` grouped by the primary key, `buildProjection4Union`'s), and its
/// parent goes on reading those positions.
fn position_in_child(column: &Column, schema: &Schema) -> Option<usize> {
    let bound = usize::try_from(column.index).ok().filter(|at| *at < schema.len());
    if bound.is_some_and(|at| schema.columns[at].unique_id == column.unique_id) {
        return bound;
    }
    schema
        .columns
        .iter()
        .position(|candidate| candidate.unique_id == column.unique_id)
        .or(bound)
}

fn resolve_by_identity_or_bound_position(
    expression: &mut Expression,
    schema: &Schema,
) -> Result<(), DriverError> {
    match expression {
        Expression::Column(column) => {
            let at = position_in_child(column, schema).ok_or_else(|| {
                DriverError::unsupported("a physical expression does not resolve in its child")
            })?;
            column.index = at as i64;
            Ok(())
        }
        Expression::ScalarFunction(function) => {
            for arg in &mut function.args {
                resolve_by_identity_or_bound_position(arg, schema)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn resolve_expressions(
    expressions: &[Expression],
    schema: &Schema,
) -> Result<Vec<Expression>, DriverError> {
    expressions
        .iter()
        .cloned()
        .map(|expression| resolve_expression(expression, schema))
        .collect()
}

/// Whether any access condition reads a correlated column.
fn has_correlated_access(conditions: &[Expression]) -> bool {
    conditions
        .iter()
        .any(|condition| !tidb_expr::simple_expr::extract_cor_columns(condition).is_empty())
}

/// Go `SubstituteCorCol2Constant` over each access condition, with the
/// values the Apply bound for the current outer row.
fn substitute_correlated_access(
    conditions: &[Expression],
    ctx: &crate::StmtContext,
) -> Result<Vec<Expression>, tidb_driver_error::ExecError> {
    let builder = tidb_expr::expr_util::builder::RealFunctionBuilder::new(ctx);
    let options = tidb_expr::expr_util::substitute::SubstituteOptions::new(&builder);
    conditions
        .iter()
        .map(|condition| {
            let mut condition = condition.clone();
            super::planner_bridge::materialize_physical_expression(&mut condition);
            tidb_expr::expr_util::substitute::substitute_cor_col_2_constant(
                &condition, ctx, &options,
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))
        })
        .collect()
}

/// Go `rebuildIndexRanges` (`executor/distsql.go:160`): an index scan whose
/// access conditions read correlated columns rebuilds its ranges from them,
/// with every correlated column replaced by its current value, each time the
/// enclosing Apply reopens it.
pub(crate) fn correlated_index_range_rebuilder(
    scan: &PhysicalIndexScan,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::RangeRebuilder> {
    if !has_correlated_access(&scan.access_condition) {
        return None;
    }
    let (access_condition, idx_cols, idx_col_lens) =
        (scan.access_condition.clone(), scan.idx_cols.clone(), scan.idx_col_lens.clone());
    let ctx = ctx.clone();
    Some(std::sync::Arc::new(move || {
        let access = substitute_correlated_access(&access_condition, &ctx)?;
        // Disable memory fallback. Semantic fallback can still return
        // residuals, whose predicates the planner retains in filters
        // (including the suffix after a correlated TIMESTAMP equality); see
        // SplitCorColAccessCondFromFilters.
        let (ranges, _, _) =
            tidb_ranger::detacher::detach_simple_cond_and_build_range_for_index(
                &access,
                &idx_cols,
                &idx_col_lens,
                0,
                &tidb_ranger::points::StatementRangerEvaluator(&ctx),
                ctx.ranger_options(),
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?;
        Ok(ranges)
    }))
}

/// The handle a table scan's ranges are built over.
enum TableRangeHandle {
    /// The primary index's prefix columns and lengths.
    Common(Vec<tidb_expr::column::Column>, Vec<i64>),
    /// The integer handle's type: the primary key's, or the hidden row id's.
    /// `None` when the primary key is the handle and its column is missing.
    Int(Option<tidb_datatype::FieldType>),
}

/// Go `PhysicalTableScan.ResolveCorrelatedColumns`: a common handle's range
/// from `DetachCondAndBuildRangeForIndex` over the primary index's prefix
/// columns (`IndexInfo2PrefixCols(p.Columns, p.Schema().Columns, pkIdx)`),
/// an integer handle's from `BuildTableRange` over the primary key's type,
/// each over the access conditions with the correlated columns' current
/// values.
pub(crate) fn correlated_table_range_rebuilder(
    scan: &PhysicalTableScan,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::RangeRebuilder> {
    if !scan.have_cor_col() {
        return None;
    }
    let table = scan.table.as_ref()?.read();
    let access_condition = scan.access_condition.clone();
    let handle = if table.is_common_handle {
        let pk_idx = tidb_table::tables::scan_from_infos::find_primary_index(&table)?;
        let schema_columns = scan.base.base.schema().map_or(&[][..], |schema| &schema.columns[..]);
        let (idx_cols, idx_col_lens) =
            tidb_planner_util::column::index_info_2_prefix_cols(&scan.columns, schema_columns, &pk_idx.read()).into_iter().unzip();
        TableRangeHandle::Common(idx_cols, idx_col_lens)
    } else {
        // Go starts from `NewExtraHandleColInfo`: a table without an integer
        // primary key ranges over its hidden row id.
        TableRangeHandle::Int(if table.pk_is_handle {
            table.get_pk_col_info().map(|column| column.read().field_type.clone())
        } else {
            Some(tidb_model::ColumnInfo::new_extra_handle_col_info().field_type)
        })
    };
    let ctx = ctx.clone();
    Some(std::sync::Arc::new(move || {
        let access = substitute_correlated_access(&access_condition, &ctx)?;
        let evaluate = tidb_ranger::points::StatementRangerEvaluator(&ctx);
        let ranges = match &handle {
            TableRangeHandle::Int(None) => {
                return Err(tidb_driver_error::ExecError::internal("primary-key handle column is missing"));
            }
            TableRangeHandle::Int(Some(pk_tp)) => tidb_ranger::ranger::build_table_range_in(&access, pk_tp, 0, &evaluate)
                .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?
                .ranges,
            TableRangeHandle::Common(idx_cols, idx_col_lens) => tidb_ranger::detacher::detach_cond_and_build_range_for_index_in(
                &access,
                idx_cols,
                idx_col_lens,
                0,
                &evaluate,
                ctx.ranger_options(),
            )
            .map_err(|error| tidb_driver_error::ExecError::internal(format!("{error:?}")))?
            .ranges,
        };
        Ok(ranges)
    }))
}

#[inline(never)] // seldom run: kept out of its hot caller
fn build_table_sample(
    plan: &PhysicalPlan,
    sample: &PhysicalTableSample,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    // Go `buildTableSample`: `v.TableInfo.Meta().TempTableType` refuses a
    // local temporary table and samples nothing of a global one
    // (`emptySampler`).
    let temp_table_type = sample
        .table_info
        .as_ref()
        .map_or(tidb_model::TempTableType::NONE, |table| table.read().temp_table_type);
    if temp_table_type != tidb_model::TempTableType::NONE {
        if temp_table_type != tidb_model::TempTableType::GLOBAL {
            return Err(DriverError::unsupported(
                "TABLESAMPLE clause can not be applied to local temporary tables",
            ));
        }
        return Ok(Box::new(TableSampleExecutor::new(
            meta(ctx, plan, plan_schema(plan)?),
            Box::new(EmptySampler),
        )));
    }
    let physical_ids = if sample.table_sample_info.partition_ids.is_empty() {
        vec![sample.physical_table_id]
    } else {
        sample.table_sample_info.partition_ids.clone()
    };
    // Go samples `GetSnapshot(TxnCtx.StartTS)`, never the membuffer: the
    // table's storage reads its snapshot (`TableStorage::snapshot_first`).
    let tables = physical_ids
        .iter()
        .map(|physical_id| {
            catalog
                .physical_kv_table_by_id(*physical_id)
                .ok_or_else(|| {
                    DriverError::unsupported("physical table-sample ID is absent from the catalog")
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let table = tables
        .first()
        .ok_or_else(|| DriverError::unsupported("a physical table sample has no table"))?;
    let schema = plan_schema(plan)?;
    let output_columns = schema
        .columns
        .iter()
        .map(|column| {
            if column.id == tidb_model::column::EXTRA_HANDLE_ID {
                return Ok(SampleOutputColumn::ExtraHandle);
            }
            if column.id == tidb_model::column::EXTRA_COMMIT_TS_ID {
                return Ok(SampleOutputColumn::ExtraCommitTs);
            }
            table
                .columns()
                .iter()
                .position(|stored| stored.read().id == column.id)
                .map(SampleOutputColumn::Stored)
                .ok_or_else(|| {
                    DriverError::unsupported(format!(
                        "table-sample output column {} is absent from physical table {}",
                        column.id, table.table_id()
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let stores = tables
        .iter()
        .map(|_| crate::statement_store(ctx))
        .collect();
    let tables = tables
        .into_iter()
        .map(std::sync::Arc::unwrap_or_clone)
        .collect();
    Ok(Box::new(TableSampleExecutor::new(
        meta(ctx, plan, schema),
        Box::new(TableRegionSampler::new(
            ctx.region_store().clone(),
            physical_ids,
            tables,
            stores,
            output_columns,
            RowDecodeContext::for_query(ctx),
            sample.desc,
        )),
    )))
}

/// The declared columns and the rows a memory-table scan reads.
struct MemoryTableRows {
    column_names: Vec<String>,
    source: MemoryTableRowSource,
}

enum MemoryTableRowSource {
    /// The session retrieved them for this scan (Go `memtableRetriever`).
    Retrieved(std::sync::Arc<Vec<Vec<tidb_datatype::Datum>>>),
    /// The scan retrieves them itself when it is first read (Go
    /// `MemTableReaderExec` over its own `memTableRetriever`).
    Owned(
        crate::mem_table_retrieval::MemTableRead,
        std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
    ),
}

/// The rows a memory-table scan shapes, or the retriever that builds them when
/// the scan is first read.
enum MemoryTableRowsOrRetriever<'a> {
    Rows(&'a [Vec<tidb_datatype::Datum>]),
    Owned(
        crate::mem_table_retrieval::MemTableRead,
        std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
    ),
}

impl MemoryTableRows {
    fn rows(&self) -> MemoryTableRowsOrRetriever<'_> {
        match &self.source {
            MemoryTableRowSource::Retrieved(rows) => MemoryTableRowsOrRetriever::Rows(rows),
            MemoryTableRowSource::Owned(read, retriever) => {
                MemoryTableRowsOrRetriever::Owned(read.clone(), std::sync::Arc::clone(retriever))
            }
        }
    }
}

/// The retriever the executor owns for the virtual-table scan `plan`, when
/// the statement's session gave one that serves its table.
fn owned_mem_table_retriever(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Option<(
    crate::mem_table_retrieval::MemTableRead,
    std::sync::Arc<dyn crate::mem_table_retrieval::MemTableRetriever>,
)> {
    let read = mem_table_read_of(plan)?;
    if !matches!(
        catalog.table_in(&read.db_name, &read.table_name),
        Some(super::TableEntry::Kv(_))
    ) {
        return None;
    }
    let retriever = ctx.mem_table_retrieval().retriever_for(&read)?;
    Some((read, retriever))
}

/// Carries a retriever's failure into the executor that runs it.
fn retrieval_error(error: DriverError) -> crate::ExecError {
    crate::ExecError::Retrieval(Box::new(error))
}

/// Go's executors take the plan's `*IndexInfo`; a plan here names its index
/// by id, so a session's hypothetical index (which only a plain EXPLAIN
/// builds) joins the table it indexes for the build.
fn table_with_plan_index<'a>(
    mut table: std::borrow::Cow<'a, Arc<crate::TableCommon>>,
    index_id: Option<i64>,
    ctx: &crate::StmtContext,
) -> Result<std::borrow::Cow<'a, Arc<crate::TableCommon>>, DriverError> {
    let Some(index_id) = index_id else {
        return Ok(table);
    };
    if table.indexes().iter().any(|index| index.read().id == index_id) {
        return Ok(table);
    }
    let Some(hypo) = ctx.hypo_indexes().and_then(|hypo| hypo.index_by_id(index_id)) else {
        return Ok(table);
    };
    let index = tidb_table::table_from_meta::kv_index(&tidb_model::GoShared::new(hypo.clone()), table.deletable_columns())?;
    Arc::make_mut(table.to_mut()).add_index(index, false);
    Ok(table)
}

/// Resolves the rows of the memory-table scan `plan_id` over
/// `database`.`table`. A virtual table's rows are not stored: the session
/// retrieves them per scan, so a scan read before that fails with
/// [`DriverError::MemTableRetrievalNeeded`].
fn memory_table_rows(
    plan: &PhysicalPlan,
    database: &str,
    table: &str,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<MemoryTableRows, DriverError> {
    match catalog
        .table_in(database, table)
        .ok_or_else(|| DriverError::unsupported("memory table is absent from the catalog"))?
    {
        super::TableEntry::Kv(virtual_table) => {
            let column_names = virtual_table
                .columns()
                .iter()
                .map(|column| column.read().name.original().to_owned())
                .collect();
            if let Some((read, retriever)) = owned_mem_table_retriever(plan, catalog, ctx) {
                return Ok(MemoryTableRows {
                    column_names,
                    source: MemoryTableRowSource::Owned(read, retriever),
                });
            }
            let rows = match mem_table_read_of(plan).and_then(|read| ctx.mem_table_retrieval().rows(&read)) {
                Some(rows) => rows,
                // A plain EXPLAIN builds the reader and never reads it.
                None if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() => {
                    std::sync::Arc::new(Vec::new())
                }
                None => return Err(DriverError::MemTableRetrievalNeeded),
            };
            Ok(MemoryTableRows {
                column_names,
                source: MemoryTableRowSource::Retrieved(rows),
            })
        }
        _ => Err(DriverError::unsupported(
            "a memory-table scan resolved to a view or sequence",
        )),
    }
}

#[inline(never)] // seldom run: kept out of its hot caller
fn build_mem_table(
    plan: &PhysicalPlan,
    scan: &PhysicalMemTable,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    if scan.db_name.go_lower_eq("metrics_schema") {
        // Go's `buildMemTable` gives every `metrics_schema` table a
        // `MetricRetriever`, which queries when it is read, not when built.
        let Some(tidb_planner::memtable_predicate_extractor::MemTableExtractor::MetricTable(extractor)) =
            tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned()
        else {
            return Err(DriverError::unsupported(
                "a metrics_schema scan without its MetricTableExtractor",
            ));
        };
        let sysvar_int = |name: &str, default: i64| {
            tidb_exprctx::Columns::sysvar(ctx, None, name)
                .and_then(|value| value.sql_string().ok())
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        };
        let metric_schema_step = sysvar_int(
            tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_STEP,
            tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_STEP,
        );
        let metric_schema_range_duration = sysvar_int(
            tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_RANGE_DURATION,
            tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_RANGE_DURATION,
        );
        let table = scan.table.read().name.original().to_lowercase();
        let columns: Vec<String> = scan.columns.iter().map(|column| column.name.to_lowercase()).collect();
        let meta = meta(ctx, plan, plan_schema(plan)?);
        return Ok(Box::new(MemTableSourceExec::lazy(
            meta,
            Box::new(move || {
                let unknown = |error: String| {
                    retrieval_error(DriverError::Mysql(crate::driver::MysqlError::unknown(error)))
                };
                let rows = crate::metrics_reader::MetricRetriever {
                    table: &table,
                    extractor: &extractor,
                    metric_schema_step,
                    metric_schema_range_duration,
                }
                .retrieve()
                .map_err(unknown)?;
                // A row is in the table's column order (`genColumnInfos`).
                let names = crate::metrics_reader::column_names(&table);
                columns
                    .iter()
                    .map(|column| names.iter().position(|name| name == column))
                    .collect::<Option<Vec<_>>>()
                    .and_then(|offsets| {
                        rows.iter()
                            .map(|row| offsets.iter().map(|offset| row.get(*offset).cloned()).collect())
                            .collect::<Option<Vec<Vec<tidb_datatype::Datum>>>>()
                    })
                    .ok_or_else(|| {
                        retrieval_error(DriverError::unsupported(
                            "a metrics_schema row is not its table's columns",
                        ))
                    })
            }),
        )));
    }
    let table = memory_table_rows(plan, &scan.db_name, scan.table.read().name.original(), catalog, ctx)?;

    let offsets = scan
        .columns
        .iter()
        .map(|column| {
            table
                .column_names
                .iter()
                .position(|name| name.eq_ignore_ascii_case(&column.name))
                .ok_or_else(|| {
                    DriverError::unsupported(
                        "a physical memory-table output column is absent from its table",
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    // The extractor's claimed predicates left the Selection above this scan;
    // Go's reader requests only what they keep, so the whole materialized
    // table is filtered by them here.
    let column_names = table.column_names.clone();
    let extractor = tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned();
    let shape = move |rows: &[Vec<tidb_datatype::Datum>]| {
        let names: Vec<&str> = column_names.iter().map(String::as_str).collect();
        rows.iter()
            .filter(|row| {
                extractor
                    .as_ref()
                    .is_none_or(|extractor| extractor.keeps_row(&names, row))
            })
            .map(|row| {
                offsets
                    .iter()
                    .map(|offset| {
                        row.get(*offset).cloned().ok_or_else(|| {
                            DriverError::unsupported(
                                "a memory-table row is shorter than its declared schema",
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, DriverError>>()
    };
    let meta = meta(ctx, plan, plan_schema(plan)?);
    // Go's builder gives a `memtableRetriever` table's reader a tracker
    // (`memory.NewTracker(v.ID(), -1)` on the statement's), and the
    // retriever accounts every row it builds (`recordMemoryConsume`).
    let memory = (scan.db_name.go_lower_eq("information_schema")
        && MEMTABLE_RETRIEVER_TABLES
            .iter()
            .any(|name| scan.table.read().name.original().go_lower_eq(name)))
    .then(|| ctx.statement_memory().operator_tracker(i64::from(plan.base().base.id())))
    .filter(|_| {
        !MEMTABLE_RETRIEVER_UNCHARGED_TABLES
            .iter()
            .any(|name| scan.table.read().name.original().go_lower_eq(name))
    });
    let record_memory_consume = move |rows: &[Vec<tidb_datatype::Datum>]| {
        if let Some(tracker) = &memory {
            let _ = tracker.consume(rows.iter().map(|row| tidb_datatype::estimated_mem_usage(row, 1)).sum());
        }
    };
    Ok(match table.rows() {
        MemoryTableRowsOrRetriever::Rows(rows) => {
            let shaped = shape(rows)?;
            let rows = rows.to_vec();
            Box::new(MemTableSourceExec::lazy(
                meta,
                Box::new(move || {
                    record_memory_consume(&rows);
                    Ok(shaped)
                }),
            ))
        }
        MemoryTableRowsOrRetriever::Owned(read, retriever) => {
            let (snapshot, ctx) = (catalog.clone(), ctx.clone());
            Box::new(MemTableSourceExec::lazy(
                meta,
                Box::new(move || {
                    let rows = retriever
                        .retrieve(&read, &snapshot, &ctx)
                        .map_err(retrieval_error)?;
                    record_memory_consume(&rows);
                    shape(&rows).map_err(retrieval_error)
                }),
            ))
        }
    })
}

/// The tables Go's `buildMemTable` serves through a `memtableRetriever`,
/// whose reader carries a memory tracker.
const MEMTABLE_RETRIEVER_TABLES: &[&str] = &[
    "SCHEMATA", "STATISTICS", "TIDB_INDEXES", "VIEWS", "TABLES", "REFERENTIAL_CONSTRAINTS",
    "SEQUENCES", "PARTITIONS", "ENGINES", "COLLATIONS", "ANALYZE_STATUS", "CLUSTER_INFO",
    "PROFILING", "CHARACTER_SETS", "KEY_COLUMN_USAGE", "USER_PRIVILEGES", "METRICS_TABLES",
    "COLLATION_CHARACTER_SET_APPLICABILITY", "PROCESSLIST", "CLUSTER_PROCESSLIST",
    "TIKV_REGION_STATUS", "TIDB_HOT_REGIONS", "TABLE_CONSTRAINTS", "TIFLASH_REPLICA",
    "TIDB_SERVERS_INFO", "TIKV_STORE_STATUS", "CLIENT_ERRORS_SUMMARY_GLOBAL",
    "CLIENT_ERRORS_SUMMARY_BY_USER", "CLIENT_ERRORS_SUMMARY_BY_HOST", "ATTRIBUTES",
    "PLACEMENT_POLICIES", "TRX_SUMMARY", "VARIABLES_INFO", "USER_ATTRIBUTES",
    "CLUSTER_TRX_SUMMARY", "MEMORY_USAGE", "MEMORY_USAGE_OPS_HISTORY", "CLUSTER_MEMORY_USAGE",
    "CLUSTER_MEMORY_USAGE_OPS_HISTORY", "RESOURCE_GROUPS", "RUNAWAY_WATCHES",
    "CHECK_CONSTRAINTS", "TIDB_CHECK_CONSTRAINTS", "KEYWORDS", "TIDB_INDEX_USAGE",
    "TIDB_PLAN_CACHE", "CLUSTER_TIDB_PLAN_CACHE", "CLUSTER_TIDB_INDEX_USAGE", "KEYSPACE_META",
    "SCHEMATA_EXTENSIONS",
    "TIDB_MVIEWS", "TIDB_MLOGS", "TIDB_TABLE_MVIEW_DEPENDENCIES",
];

/// The `memtableRetriever` tables whose `setData*` never calls
/// `recordMemoryConsume`.
const MEMTABLE_RETRIEVER_UNCHARGED_TABLES: &[&str] =
    &["ANALYZE_STATUS", "USER_PRIVILEGES", "KEYSPACE_META"];

fn build_aggregation(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    stream: bool,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
    let register = !state.untraced;
    build_agg_from_child_exec(plan, descriptors, group_by, stream, child, ctx, register)
}

/// [`build_stream_agg_from_child_exec`] or [`build_hash_agg_from_child_exec`],
/// boxed.
fn agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    stream: bool,
    child: &Box<dyn Executor>,
    ctx: &crate::StmtContext,
    register: bool,
) -> Result<Option<Box<dyn FnOnce(Box<dyn Executor>) -> Box<dyn Executor>>>, DriverError> {
    Ok(if stream {
        build_stream_agg_from_child_exec(plan, descriptors, group_by, child, ctx)?
            .map(|build| Box::new(move |child| Box::new(build(child)) as Box<dyn Executor>) as Box<dyn FnOnce(_) -> _>)
    } else {
        build_hash_agg_from_child_exec(plan, descriptors, group_by, child, ctx, register)?
            .map(|build| Box::new(move |child| Box::new(build(child)) as Box<dyn Executor>) as Box<dyn FnOnce(_) -> _>)
    })
}

/// Go `buildStreamAggFromChildExec` / `buildHashAggFromChildExec`: a
/// TiDB-tier aggregate over an already built child.
fn build_agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    stream: bool,
    child: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    register: bool,
) -> Result<Box<dyn Executor>, DriverError> {
    match agg_from_child_exec(plan, descriptors, group_by, stream, &child, ctx, register)? {
        Some(executor) => Ok(executor(child)),
        None => Err(DriverError::unsupported("an aggregate function has no Go aggfuncs implementation")),
    }
}

/// Go `aggfuncs.Build` of each descriptor over `child_schema`, or `None`
/// where a function has no Go implementation (Go's nil).
fn go_agg_funcs(
    descriptors: &[AggFuncDesc],
    child_schema: &Schema,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Box<dyn tidb_executor_aggfuncs::agg_func::AggFunc>>>, DriverError> {
    let Some(resolved) = resolved_descriptors(descriptors, child_schema)? else {
        return Ok(None);
    };
    let mut agg_funcs = Vec::with_capacity(resolved.len());
    for (ordinal, descriptor) in resolved.iter().enumerate() {
        let Some(agg_func) = tidb_executor_aggfuncs::agg_builder::build(ctx, descriptor, ordinal) else {
            return Ok(None);
        };
        agg_funcs.push(agg_func);
    }
    Ok(Some(agg_funcs))
}

/// The descriptors with their arguments and ORDER BY items bound to
/// `child_schema`.
fn resolved_descriptors(descriptors: &[AggFuncDesc], child_schema: &Schema) -> Result<Option<Vec<AggFuncDesc>>, DriverError> {
    let mut resolved_all = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        let mut resolved = descriptor.clone();
        // The planner's COUNT(*) under an index reader is an id-less
        // synthetic column, not a child column: Go's COUNT(1).
        let count_star_synthetic = descriptor.base.name.eq_ignore_ascii_case("count")
            && descriptor.base.args.len() == 1
            && child_schema.is_empty()
            && matches!(
                &descriptor.base.args[0],
                Expression::Column(column) if column.id == 0 && column.orig_name.is_empty()
            );
        resolved.base.args = if count_star_synthetic {
            vec![Expression::Constant(tidb_expr::constant::Constant::new_one())].into()
        } else {
            resolve_expressions(&descriptor.base.args, child_schema)?.into()
        };
        for item in &mut resolved.order_by_items {
            item.expr = resolve_expression(item.expr.clone(), child_schema)?;
        }
        resolved_all.push(resolved);
    }
    Ok(Some(resolved_all))
}

/// Go `buildHashAggFromChildExec`: the HashAgg Go's TiDB tier runs, under
/// the same conditions as [`build_stream_agg_from_child_exec`]. A parallel
/// one splits each function into its partial and final halves (an AVG's
/// partial outputs two columns), sharing a GROUP_CONCAT's truncation flag.
fn build_hash_agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    child: &Box<dyn Executor>,
    ctx: &crate::StmtContext,
    register_runtime_stats: bool,
) -> Result<
    Option<Box<dyn FnOnce(Box<dyn Executor>) -> tidb_executor_aggregate::agg_hash_executor::HashAggExec<crate::StmtContext>>>,
    DriverError,
> {
    let output_schema = plan_schema(plan)?;
    if output_schema.len() != descriptors.len() {
        return Ok(None);
    }
    let child_schema = child.schema();
    let group_by = resolve_expressions(group_by, child_schema)?;
    let mut is_unparallel_exec = descriptors.iter().any(|descriptor| !descriptor.order_by_items.is_empty());
    let has_distinct = descriptors.iter().any(|descriptor| descriptor.has_distinct);
    let (partial_concurrency, final_concurrency) = ctx.hashagg_concurrency();
    // Both concurrencies at 1 (or non-positive): no parallel execution.
    if final_concurrency == 0 || partial_concurrency == 0 || (final_concurrency == 1 && partial_concurrency == 1) {
        is_unparallel_exec = true;
    }
    let Some(resolved) = resolved_descriptors(descriptors, child_schema)? else {
        return Ok(None);
    };
    let mut partial_agg_funcs = Vec::with_capacity(resolved.len());
    let mut final_agg_funcs = Vec::new();
    let mut partial_ordinal = 0;
    for (i, descriptor) in resolved.iter().enumerate() {
        if is_unparallel_exec {
            let Some(agg_func) = tidb_executor_aggfuncs::agg_builder::build(ctx, descriptor, i) else {
                return Ok(None);
            };
            partial_agg_funcs.push(agg_func);
            continue;
        }
        let mut ordinal = vec![partial_ordinal];
        partial_ordinal += 1;
        if descriptor.base.name == "avg" {
            ordinal.push(partial_ordinal + 1);
            partial_ordinal += 1;
        }
        let (partial_desc, final_desc) = descriptor.split(&ordinal);
        let (Some(partial_agg_func), Some(mut final_agg_func)) = (
            tidb_executor_aggfuncs::agg_builder::build(ctx, &partial_desc, i),
            tidb_executor_aggfuncs::agg_builder::build(ctx, &final_desc, i),
        ) else {
            return Ok(None);
        };
        if partial_desc.base.name == "group_concat" {
            // The two halves share one truncation sentinel.
            if let Some(truncated) = partial_agg_func.get_truncated() {
                final_agg_func.set_truncated(truncated);
            }
        }
        partial_agg_funcs.push(partial_agg_func);
        final_agg_funcs.push(final_agg_func);
    }
    let executor_meta = meta(ctx, plan, output_schema);
    let default_val = (group_by.is_empty()
        && !tidb_expression_aggregation::is_all_first_row(descriptors)
        && is_final_agg(descriptors))
    .then(|| {
        // Go `e.DefaultVal = e.AllocPool.Alloc(exec.RetTypes(e), 1, 1)`.
        let mut default_val = executor_meta.new_chunk_with_capacity(executor_meta.ret_field_types(), 1, 1);
        for (i, descriptor) in descriptors.iter().enumerate() {
            default_val.append_datum(i, &descriptor.base.get_default_value());
        }
        default_val
    });
    let track_aggregate_memory_usage = track_aggregate_memory_usage(ctx);
    let enable_parallel_hashagg_spill = tidb_exprctx::Columns::sysvar(ctx, None, "tidb_enable_parallel_hashagg_spill")
        .map_or(tidb_vardef::defaults::DEF_TIDB_ENABLE_PARALLEL_HASHAGG_SPILL, |value| {
            !matches!(value, tidb_datatype::Datum::Int(0) | tidb_datatype::Datum::UInt(0))
        });
    let plan_id = i64::from(plan.id());
    let memory = ctx.statement_memory();
    let runtime_stats = ctx.executor_runtime_stats_source().filter(|_| register_runtime_stats).cloned();
    let ctx = ctx.clone();
    tidb_metrics::executor::EXECUTOR_COUNTER_HASH_AGG_EXEC.inc();
    Ok(Some(Box::new(move |child| {
        let mut executor = tidb_executor_aggregate::agg_hash_executor::HashAggExec::new(
            executor_meta,
            child,
            ctx,
            memory,
            tidb_executor_aggregate::agg_hash_executor::HashAggExecBuild {
                partial_agg_funcs,
                final_agg_funcs,
                group_by_items: group_by,
                default_val,
                is_unparallel_exec,
                has_distinct,
                partial_concurrency,
                final_concurrency,
                track_aggregate_memory_usage,
                enable_parallel_hashagg_spill,
            },
        );
        executor.set_runtime_stats(runtime_stats, plan_id);
        executor
    })))
}

/// Go `basePhysicalAgg.IsFinalAgg`: the first function's mode is Final or
/// Complete.
fn is_final_agg(descriptors: &[AggFuncDesc]) -> bool {
    descriptors
        .first()
        .is_some_and(|descriptor| matches!(descriptor.mode, AggFunctionMode::Final | AggFunctionMode::Complete))
}

/// Go `TrackAggregateMemoryUsage`.
fn track_aggregate_memory_usage(ctx: &crate::StmtContext) -> bool {
    tidb_exprctx::Columns::sysvar(ctx, None, "tidb_track_aggregate_memory_usage")
        .map_or(tidb_vardef::defaults::DEF_TIDB_TRACK_AGGREGATE_MEMORY_USAGE, |value| {
            !matches!(value, tidb_datatype::Datum::Int(0) | tidb_datatype::Datum::UInt(0))
        })
}

/// Go `buildStreamAggFromChildExec`: the StreamAgg Go's TiDB tier runs --
/// every function in `Complete` or `Final` mode, its output exactly the
/// functions' results. The executor takes `child` once the caller has it.
fn build_stream_agg_from_child_exec(
    plan: &PhysicalPlan,
    descriptors: &[AggFuncDesc],
    group_by: &[Expression],
    child: &Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<
    Option<Box<dyn FnOnce(Box<dyn Executor>) -> tidb_executor_aggregate::agg_stream_executor::StreamAggExec<crate::StmtContext>>>,
    DriverError,
> {
    let output_schema = plan_schema(plan)?;
    if output_schema.len() != descriptors.len() {
        return Ok(None);
    }
    let child_schema = child.schema();
    let group_by = resolve_expressions(group_by, child_schema)?;
    let Some(agg_funcs) = go_agg_funcs(descriptors, child_schema, ctx)? else {
        return Ok(None);
    };
    let executor_meta = meta(ctx, plan, output_schema);
    // Go: only a final global aggregate that is not all FIRSTROW answers
    // a default row over no input (issues #35295, #30923).
    let default_val = (group_by.is_empty()
        && !tidb_expression_aggregation::is_all_first_row(descriptors)
        && is_final_agg(descriptors))
    .then(|| {
        // Go `e.DefaultVal = e.AllocPool.Alloc(exec.RetTypes(e), 1, 1)`.
        let mut default_val = executor_meta.new_chunk_with_capacity(executor_meta.ret_field_types(), 1, 1);
        for (i, descriptor) in descriptors.iter().enumerate() {
            default_val.append_datum(i, &descriptor.base.get_default_value());
        }
        default_val
    });
    let plan_id = i64::from(plan.id());
    // Go attaches the executor's tracker to the statement's when
    // `tidb_track_aggregate_memory_usage` is on.
    let track = track_aggregate_memory_usage(ctx);
    let memory = ctx.statement_memory();
    let mem_tracker = memory.operator_tracker(plan_id);
    let stmt_mem_tracker = track.then(|| std::sync::Arc::clone(memory.stmt_tracker()));
    let group_checker = tidb_executor_internal_vecgroupchecker::VecGroupChecker::new(group_by);
    let ctx = ctx.clone();
    tidb_metrics::executor::EXECUTOR_STREAM_AGG_EXEC.inc();
    Ok(Some(Box::new(move |child| {
        tidb_executor_aggregate::agg_stream_executor::StreamAggExec::new(
            executor_meta,
            child,
            ctx,
            group_checker,
            agg_funcs,
            default_val,
            mem_tracker,
            stmt_mem_tracker,
        )
    })))
}

/// Go `executorBuilder.buildWindow`: `windows.Build(sctx, v, childExec,
/// false)` over the window plan, its expressions resolved against the
/// child's schema (Go `PhysicalWindow.ResolveIndices`).
#[inline(never)] // seldom run: kept out of its hot caller
fn build_window(
    plan: &PhysicalPlan,
    window: &tidb_planner_core_operator_physicalop::PhysicalWindow,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
    let child_schema = child.schema();
    let output_schema = plan_schema(plan)?;
    let resolve_column = |column: &tidb_expr::column::Column| {
        match resolve_expression(Expression::Column(column.clone()), child_schema)? {
            Expression::Column(column) => Ok(column),
            _ => Err(DriverError::unsupported("a window ORDER BY item is not a column")),
        }
    };
    let partition_by = window
        .partition_by
        .iter()
        .map(|item| resolve_expression(Expression::Column(item.col.clone()), child_schema))
        .collect::<Result<Vec<_>, _>>()?;
    let order_by = window
        .order_by
        .iter()
        .map(|item| Ok((resolve_column(&item.col)?, item.desc)))
        .collect::<Result<Vec<_>, DriverError>>()?;
    let window_func_descs = window
        .window_func_descs
        .iter()
        .map(|descriptor| {
            let mut descriptor = descriptor.clone();
            descriptor.base.args = resolve_expressions(&descriptor.base.args, child_schema)?.into();
            Ok(descriptor)
        })
        .collect::<Result<Vec<_>, DriverError>>()?;
    let frame = window
        .frame
        .clone()
        .map(|mut frame| {
            for bound in frame.start.iter_mut().chain(frame.end.iter_mut()) {
                bound.calc_funcs = resolve_expressions(&bound.calc_funcs, child_schema)?;
            }
            Ok::<_, DriverError>(frame)
        })
        .transpose()?;
    // Go f5cf8f63376: the window executor's tracker, labelled with its plan
    // ID, attaches to the statement's on Open.
    let memory = ctx.statement_memory();
    let trackers = tidb_executor_windows::WindowTrackers {
        tracker: Some(memory.operator_tracker(i64::from(plan.id()))),
        stmt_tracker: Some(std::sync::Arc::clone(memory.stmt_tracker())),
    };
    tidb_executor_windows::build(
        meta(ctx, plan, output_schema),
        ctx.clone(),
        tidb_executor_windows::WindowPlan { partition_by, order_by, window_func_descs, frame },
        child,
        false,
        ctx.enable_pipelined_window_exec(),
        trackers,
    )
    .map_err(DriverError::from)
}

fn embedded_index_scan(plan: &PhysicalPlan) -> Option<&PhysicalIndexScan> {
    match plan {
        PhysicalPlan::IndexScan(scan) => Some(scan),
        _ => plan.children().iter().find_map(embedded_index_scan),
    }
}

/// Go `executorBuilder.attachAdaptiveLimitController`: the controller the
/// Limit over `child` shares with an eligible ordered IndexLookUpJoin or
/// IndexLookUp, attached to them; `None` when the shape is not supported.
fn attach_adaptive_limit_controller(
    demand_rows: u64,
    child: &mut dyn Executor,
    ctx: &crate::StmtContext,
) -> Option<Arc<tidb_executor_internal_exec::adaptive_limit_controller::AdaptiveLimitController>> {
    use tidb_executor_internal_exec::adaptive_limit_controller::{AdaptiveLimitConfig, AdaptiveLimitController};
    if !ctx.enable_adaptive_limit_scan() {
        return None;
    }
    let (init_chunk_size, max_chunk_size) = ctx.executor_chunk_sizes();
    let index_lookup_size = ctx.index_lookup_size();
    // Go `buildAdaptiveLimitConfig`.
    let lookup_config = |index_paging: bool| {
        let initial_lookup_window = adaptive_limit_initial_window(demand_rows, index_lookup_size);
        AdaptiveLimitConfig {
            demand_rows,
            initial_lookup_window,
            max_lookup_window: index_lookup_size as u64 * ctx.index_lookup_concurrency() as u64,
            initial_lookup_batch_size: adaptive_limit_initial_lookup_batch_size(
                initial_lookup_window,
                index_paging,
                max_chunk_size,
                index_lookup_size,
            ),
            max_lookup_batch_size: index_lookup_size as u64,
            ..AdaptiveLimitConfig::default()
        }
    };
    // Only projections may intervene between Limit and an eligible join or
    // reader.
    let root = child.adaptive_limit_node()?;
    if let Some(index_join) = root.downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>() {
        if !index_join.adaptive_limit_eligible() {
            return None;
        }
        let index_join_batch_size = ctx.index_join_batch_size();
        let initial_outer_window = adaptive_limit_initial_window(demand_rows, index_join_batch_size);
        let max_outer_window = index_join_batch_size as u64 * ctx.index_lookup_join_concurrency() as u64;
        let outer = index_join.outer_child_mut()?.adaptive_limit_node()?;
        let controller = if outer.is::<crate::index_lookup::IndexLookUpExecutor>() {
            let index_lookup = outer.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>()?;
            if !index_lookup.adaptive_limit_eligible() {
                return None;
            }
            let mut config = lookup_config(index_lookup.index_paging());
            config.initial_outer_window = initial_outer_window;
            config.max_outer_window = max_outer_window;
            let controller = Arc::new(AdaptiveLimitController::new(config));
            index_lookup.set_adaptive_limit_controller(Arc::clone(&controller), false);
            controller
        } else {
            let nested_joins = adaptive_limit_nested_index_joins(outer);
            if nested_joins == 0 && !adaptive_limit_single_read_eligible(outer) {
                return None;
            }
            let outer_window = initial_outer_window.min(max_chunk_size as u64);
            let controller = Arc::new(AdaptiveLimitController::new_outer_join(AdaptiveLimitConfig {
                demand_rows,
                initial_outer_window: outer_window,
                max_outer_window,
                ..AdaptiveLimitConfig::default()
            }));
            // Each nested join keeps its parent's window supplied, so
            // admission at the top join also bounds the lookups queued by the
            // joins below it.
            let mut parent = Arc::clone(&controller);
            let mut next: &mut dyn std::any::Any = outer;
            for _ in 0..nested_joins {
                let nested_join = next
                    .downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>()
                    .expect("checked by adaptive_limit_nested_index_joins");
                let nested = AdaptiveLimitController::new_nested_join(
                    AdaptiveLimitConfig {
                        demand_rows,
                        initial_outer_window: outer_window,
                        max_outer_window,
                        ..AdaptiveLimitConfig::default()
                    },
                    &parent,
                );
                nested_join.set_adaptive_limit_controller(Arc::clone(&nested));
                parent = nested;
                next = nested_join.outer_child_mut()?.adaptive_limit_node()?;
            }
            controller
        };
        index_join.set_adaptive_limit_controller(Arc::clone(&controller));
        return Some(controller);
    }
    let index_lookup = root.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>()?;
    if !index_lookup.adaptive_limit_eligible() {
        return None;
    }
    let mut config = lookup_config(index_lookup.index_paging());
    if index_lookup.index_paging() {
        let batch_floor = (init_chunk_size as u64).min(config.max_lookup_batch_size);
        if config.initial_lookup_batch_size < batch_floor {
            config.no_output_lookup_batch_size = batch_floor;
            config.no_output_lookup_window = batch_floor * ctx.index_lookup_concurrency() as u64;
        }
    }
    let controller = Arc::new(AdaptiveLimitController::new_lookup(config));
    index_lookup.set_adaptive_limit_controller(Arc::clone(&controller), true);
    Some(controller)
}

/// Go `adaptiveLimitInitialWindow`.
fn adaptive_limit_initial_window(demand_rows: u64, ceiling: usize) -> u64 {
    if demand_rows == 0 || ceiling <= 1 {
        return 1;
    }
    demand_rows.min(ceiling as u64)
}

/// Go `adaptiveLimitInitialLookupBatchSize`: paging tasks stay aligned with
/// the initial logical window; without paging, at least one chunk of
/// execution granularity within the configured lookup batch limit.
fn adaptive_limit_initial_lookup_batch_size(
    initial_window: u64,
    index_paging: bool,
    max_chunk_size: usize,
    max_batch_size: usize,
) -> u64 {
    if index_paging {
        return initial_window;
    }
    initial_window.max(max_chunk_size as u64).min(max_batch_size as u64)
}

/// Go `TestAdaptiveLimitEligibility`'s window and batch helpers.
#[cfg(test)]
#[test]
fn test_adaptive_limit_eligibility_windows() {
    assert_eq!(adaptive_limit_initial_window(7, 1024), 7);
    assert_eq!(adaptive_limit_initial_window(100_001, 1024), 1024);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1, true, 32, 20000), 1);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1, false, 32, 20000), 32);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1000, false, 32, 20000), 1000);
    assert_eq!(adaptive_limit_initial_lookup_batch_size(1000, false, 32, 128), 128);
}

/// Go `adaptiveLimitNestedIndexJoins`: the length of the chain of ordered
/// IndexJoins feeding the outer side of an adaptive IndexJoin, from the one
/// nearest the Limit down to the one that reads a single-read outer input; 0
/// unless every join in the chain keeps its outer order and the chain ends in
/// such a reader.
fn adaptive_limit_nested_index_joins(outer: &mut dyn std::any::Any) -> usize {
    let mut count = 0;
    let mut outer = outer;
    while outer.is::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>() {
        let nested_join = outer
            .downcast_mut::<tidb_executor_join::join::IndexLookUpJoin<crate::StmtContext>>()
            .expect("checked by is");
        if !nested_join.adaptive_limit_eligible() || nested_join.has_adaptive_limit_controller() {
            return 0;
        }
        count += 1;
        let Some(next) = nested_join.outer_child_mut().and_then(|child| child.adaptive_limit_node()) else {
            return 0;
        };
        outer = next;
    }
    if count == 0 || !adaptive_limit_single_read_eligible(outer) {
        return 0;
    }
    count
}

/// Go `adaptiveLimitSingleReadEligible`.
fn adaptive_limit_single_read_eligible(executor: &dyn std::any::Any) -> bool {
    if let Some(reader) = executor.downcast_ref::<crate::index_reader::IndexReaderExecutor>() {
        return reader.adaptive_limit_single_read_eligible();
    }
    if let Some(reader) = executor.downcast_ref::<crate::table_reader::TableReaderExecutor>() {
        return reader.adaptive_limit_single_read_eligible();
    }
    false
}

fn embedded_table_scan(plan: &PhysicalPlan) -> Option<&PhysicalTableScan> {
    match plan {
        PhysicalPlan::TableScan(scan) => Some(scan),
        _ => plan.children().iter().find_map(embedded_table_scan),
    }
}

fn join_kind(join_type: LogicalJoinType) -> Result<JoinKind, DriverError> {
    match join_type {
        LogicalJoinType::Inner => Ok(JoinKind::Inner),
        LogicalJoinType::LeftOuter => Ok(JoinKind::Left),
        LogicalJoinType::RightOuter => Ok(JoinKind::Right),
        LogicalJoinType::Semi => Ok(JoinKind::Semi),
        LogicalJoinType::AntiSemi => Ok(JoinKind::AntiSemi),
        LogicalJoinType::LeftOuterSemi => Ok(JoinKind::LeftOuterSemi),
        LogicalJoinType::AntiLeftOuterSemi => Ok(JoinKind::AntiLeftOuterSemi),
        LogicalJoinType::FullOuter => Ok(JoinKind::Full),
    }
}

fn joiner_type(join_type: LogicalJoinType) -> JoinerType {
    match join_type {
        LogicalJoinType::Inner => JoinerType::Inner,
        LogicalJoinType::LeftOuter => JoinerType::LeftOuter,
        LogicalJoinType::RightOuter => JoinerType::RightOuter,
        LogicalJoinType::Semi => JoinerType::SemiJoin,
        LogicalJoinType::AntiSemi => JoinerType::AntiSemiJoin,
        LogicalJoinType::LeftOuterSemi => JoinerType::LeftOuterSemiJoin,
        LogicalJoinType::AntiLeftOuterSemi => JoinerType::AntiLeftOuterSemiJoin,
        // Go master `NewJoiner`: a full outer join's hash join builds its two
        // joiners as a left and a right outer join.
        LogicalJoinType::FullOuter => panic!("unsupported join type in func NewJoiner()"),
    }
}

fn filtered_join_child(
    plan: &PhysicalPlan,
    child: Box<dyn Executor>,
    conditions: &[Expression],
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    if conditions.is_empty() {
        return Ok(child);
    }
    let schema = child.schema().clone();
    let filters = resolve_expressions(conditions, &schema)?;
    Ok(Box::new(SelectionExec::new(
        meta(ctx, plan, schema),
        filters,
        child,
        ctx.clone(),
        ctx.statement_memory(),
    )))
}

/// The equality of one join key pair over the joined row, comparing strings
/// under `collation` when one is given. Go binds each key to a position of
/// its own child ([`position_in_child`]), so each is looked up there.
fn join_key_equality(
    left: &Column,
    right: &Column,
    left_schema: &Schema,
    right_schema: &Schema,
    null_safe: bool,
    collation: Option<tidb_charset::Collation>,
) -> Result<Expression, DriverError> {
    let joined = |key: &Column, child: &Schema, start: usize| {
        let at = position_in_child(key, child)
            .ok_or_else(|| DriverError::unsupported("a physical join key does not resolve in its child"))?;
        let mut key = key.clone();
        key.index = (start + at) as i64;
        Ok::<_, DriverError>(Expression::Column(key))
    };
    let mut expression = tidb_expr::new_function(
        &tidb_exprctx::NoColumns,
        if null_safe { "nulleq" } else { "eq" },
        FieldType::new(FieldTypeCode::Tiny),
        vec![
            joined(left, left_schema, 0)?,
            joined(right, right_schema, left_schema.len())?,
        ],
    )
    .map_err(|error| DriverError::from(crate::ExecError::Eval(error)))?;
    if let (Some(collation), Expression::ScalarFunction(function)) = (collation, &mut expression) {
        function
            .collation
            .set_charset_and_collation(collation.charset().name(), collation.name());
    }
    super::planner_bridge::materialize_physical_expression(&mut expression);
    Ok(expression)
}

fn join_output_offsets(
    output_schema: &Schema,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<usize>, DriverError> {
    // `ResolveIndicesItself` bound each output to one position of the merged
    // children; Go `markChildrenUsedCols` reads that position alone.
    let merged_len = left_schema.len() + right_schema.len();
    output_schema
        .columns
        .iter()
        .map(|output| {
            usize::try_from(output.index)
                .ok()
                .filter(|index| *index < merged_len)
                .ok_or_else(|| {
                    DriverError::unsupported(
                        "a physical join output is absent from both child schemas",
                    )
                })
        })
        .collect()
}

/// The output offsets of a physical join. A `LeftOuterSemi` join appends its
/// 0/1 marker column AFTER the outer child's columns (`JoinExec`'s semi paths
/// call `append_datum(outer_row.len(), ...)`), so the marker is in neither
/// child schema and `join_output_offsets` cannot place it.
fn physical_join_output_offsets(
    plan: &PhysicalPlan,
    join_type: LogicalJoinType,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<usize>, DriverError> {
    let schema = plan_schema(plan)?;
    match join_type {
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            let mut offsets = schema.columns[..schema.len().saturating_sub(1)]
                .iter()
                .map(|output| {
                    position_in_child(output, left_schema).ok_or_else(|| {
                        DriverError::unsupported("semi join output is absent from its outer schema")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            offsets.push(left_schema.len());
            Ok(offsets)
        }
        _ => join_output_offsets(&schema, left_schema, right_schema),
    }
}

fn index_join_probe_shape(
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
) -> Result<(Vec<usize>, Vec<LookupProbePart>), DriverError> {
    let mut dynamic = join
        .key_off2_idx_off
        .iter()
        .copied()
        .enumerate()
        .filter_map(|(key, index)| usize::try_from(index).ok().map(|index| (index, key)))
        .collect::<Vec<_>>();
    // Go `buildIndexJoinInner2TableScan` maps every join key on the handle
    // to it but looks up by the first one only ("Add to newOuterJoinKeys
    // only once"); the join still compares every key pair.
    dynamic.sort_unstable();
    dynamic.dedup_by_key(|(index, _)| *index);
    // Go builds an index join with no join key on the index when its lookup
    // is the constant prefix plus a compare filter on the next column
    // (`t1.c_int in (?, ?)` and `t1.c_str <= t2.c_str`): each outer row then
    // contributes only its filter bounds.
    if dynamic.is_empty() && join.compare_filters.is_none() {
        return Err(DriverError::unsupported(
            "a physical index join retained no usable lookup key",
        ));
    }
    // Go's template width covers the join keys and the EQ/IN columns; a
    // comparison manager or a static next-column range owns the last slot.
    let prefix_len = match &join.compare_filters {
        Some(filters) => filters.target_index_offset,
        None => {
            let width = join.ranges.first().map_or(0, |range| range.low_val.len());
            let width = if index_join_template_has_tail(join) { width - 1 } else { width };
            width.max(dynamic.last().expect("non-empty above").0 + 1)
        }
    };
    if dynamic
        .last()
        .is_some_and(|(index, _)| *index >= prefix_len)
    {
        return Err(DriverError::unsupported(
            "a physical index-join CompareFilters target overlaps a lookup key",
        ));
    }
    let probe_keys = dynamic.iter().map(|(_, key)| *key).collect::<Vec<_>>();
    // A range's exclusion flags describe its last slot only.
    let has_tail = index_join_template_has_tail(join);
    let mut parts = Vec::with_capacity(prefix_len);
    for index in 0..prefix_len {
        if let Some((position, _)) = dynamic
            .iter()
            .enumerate()
            .find(|(_, (object_index, _))| *object_index == index)
        {
            parts.push(LookupProbePart::Dynamic(position));
            continue;
        }
        let values = join
            .ranges
            .iter()
            .map(|range| {
                let low = range.low_val.get(index)?;
                let high = range.high_val.get(index)?;
                (low == high && (has_tail || (!range.low_exclude && !range.high_exclude)))
                    .then(|| low.clone())
            })
            .collect::<Option<Vec<_>>>()
            .filter(|values| !values.is_empty())
            .ok_or_else(|| {
                DriverError::unsupported("an index-join lookup prefix has no fixed range template")
            })?;
        if values.iter().all(|value| value == &values[0]) {
            parts.push(LookupProbePart::Constant(values[0].clone()));
        } else {
            parts.push(LookupProbePart::Alternatives(values));
        }
    }
    Ok((probe_keys, parts))
}

/// Whether Go's template ranges end in a static next-column range
/// (`nextColRange`) rather than a point.
fn index_join_template_has_tail(join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin) -> bool {
    join.compare_filters.is_none()
        && join.ranges.iter().any(|range| {
            range.low_exclude
                || range.high_exclude
                || range.low_val.last() != range.high_val.last()
        })
}

fn index_join_probe_key_domains(
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    probe_parts: &[LookupProbePart],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<IndexProbeKeyDomain>, DriverError> {
    let table_id = join.inner_access_table_id.ok_or_else(|| {
        DriverError::unsupported("a physical index join has no retained inner table ID")
    })?;
    let table = catalog.physical_kv_table_ref_by_id(table_id).ok_or_else(|| {
        DriverError::unsupported("a physical index-join table ID is absent from the catalog")
    })?;
    let table = table_with_plan_index(table, join.inner_access_index_id, ctx)?.into_owned();
    let object_types = if let Some(index_id) = join.inner_access_index_id {
        let index = table
            .plan_indexes()
            .find(|index| index.read().id == index_id)
            .ok_or_else(|| {
                DriverError::unsupported("a physical index-join index ID is absent from its table")
            })?;
        let mut types = index
            .column_offsets
            .iter()
            .map(|offset| {
                table
                    .logical_columns()
                    .get(*offset)
                    .map(|column| column.read().field_type.clone())
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "an index-join key column is absent from its retained table",
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Go `fillIndexPath` (`DataSource::handle_cols_to_append`): a
        // non-unique, non-primary secondary index carries the table's handle
        // columns after its declared columns (either the integer handle or the
        // clustered common-handle columns when none of them already appear in
        // the index), which an index join may probe by.
        if !index.read().unique && !index.read().primary {
            if table.common_handle_offsets().is_empty() {
                types.push(
                    table
                        .pk_handle_offset()
                        .and_then(|offset| table.logical_columns().get(offset))
                        .map_or_else(
                            || FieldType::new(FieldTypeCode::LongLong),
                            |column| column.read().field_type.clone(),
                        ),
                );
            } else if !table
                .common_handle_offsets()
                .iter()
                .any(|offset| index.column_offsets.contains(offset))
            {
                for offset in table.common_handle_offsets() {
                    let field_type = table
                        .logical_columns()
                        .get(*offset)
                        .map(|column| column.read().field_type.clone())
                        .ok_or_else(|| {
                            DriverError::unsupported(
                                "a common-handle join key is absent from its retained table",
                            )
                        })?;
                    types.push(field_type);
                }
            }
        }
        types
    } else if !table.common_handle_offsets().is_empty() {
        table
            .common_handle_offsets()
            .iter()
            .map(|offset| {
                table
                    .logical_columns()
                    .get(*offset)
                    .map(|column| column.read().field_type.clone())
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "a common-handle join key is absent from its retained table",
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![table
            .pk_handle_offset()
            .and_then(|offset| table.logical_columns().get(offset))
            .map_or_else(
                || FieldType::new(FieldTypeCode::LongLong),
                |column| column.read().field_type.clone(),
            )]
    };

    let dynamic_count = probe_parts
        .iter()
        .filter(|part| matches!(part, LookupProbePart::Dynamic(_)))
        .count();
    let mut domains = vec![None; dynamic_count];
    for (object_offset, part) in probe_parts.iter().enumerate() {
        let LookupProbePart::Dynamic(dynamic_offset) = part else {
            continue;
        };
        let field_type = object_types.get(object_offset).cloned().ok_or_else(|| {
            DriverError::unsupported("an index-join lookup key exceeds its retained object")
        })?;
        let prefix_length = join
            .idx_col_lens
            .get(object_offset)
            .copied()
            .unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH);
        domains[*dynamic_offset] = Some(IndexProbeKeyDomain {
            field_type,
            prefix_length,
        });
    }
    domains
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| DriverError::unsupported("an index-join lookup key domain is incomplete"))
}

/// Go `indexJoinLookupChildIdx`: physical table IDs cannot distinguish aliases.
/// Every retained probe key must belong to exactly one child's logical schema.
fn index_join_lookup_child_idx(plan: &PhysicalPlan, keys: &[Column]) -> Option<usize> {
    let [left, right] = plan.children() else {
        return None;
    };
    if keys.is_empty() {
        return None;
    }
    let contains_keys = |child: &PhysicalPlan| {
        child
            .schema()
            .is_some_and(|schema| keys.iter().all(|key| schema.contains(key)))
    };
    match (contains_keys(left), contains_keys(right)) {
        (true, false) => Some(0),
        (false, true) => Some(1),
        _ => None,
    }
}

fn build_index_lookup_source(
    inner: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    _probe_parts: &[LookupProbePart],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<IndexLookupSource, DriverError> {
    let builder = DataReaderBuilder::new(inner, join, catalog, ctx, state)?.ok_or_else(|| {
        DriverError::unsupported(format!("physical {} cannot be built as an index-join inner plan", inner.tp()))
    })?;
    Ok(IndexLookupSource::Builder(Arc::new(builder)))
}

/// Go master `MViewDeltaMerge`'s full-update lookup as Go's executor
/// builder wraps it in a `dataReaderBuilder`: the template IndexJoin's inner
/// child, rebuilt for each changed group's key.
pub(crate) fn full_update_reader_builder(
    inner: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Arc<dyn tidb_executor_join::index_lookup::IndexJoinReaderBuilder>, DriverError> {
    let state = BuildState::default();
    let builder = DataReaderBuilder::new(inner, join, catalog, ctx, &state)?.ok_or_else(|| {
        DriverError::unsupported(format!("physical {} cannot be built as an index-join inner plan", inner.tp()))
    })?;
    Ok(Arc::new(builder))
}

/// Go `dataReaderBuilder` for an index join's inner side
/// (`BuildExecutorForIndexJoin`): the inner reader built anew for each task
/// over `buildKvRangesForIndexJoin`.
struct DataReaderBuilder {
    plan: PhysicalPlan,
    /// Go `innerCtx.rowTypes`.
    ret_types: Vec<FieldType>,
    ctx: crate::StmtContext,
    is: SessionExtendedInfoSchema,
    /// Go `PhysicalIndexJoin.Ranges`, `KeyOff2IdxOff` and `CompareFilters`.
    ranges: tidb_ranger::types::Ranges,
    /// Go `indexJoinKeyUniqueIDs`: the inner join keys, which locate a hash
    /// join's lookup child.
    index_join_keys: Vec<Column>,
    /// Go `IndexJoinLookUpContent.KeyColIDs`.
    key_col_ids: Vec<i64>,
    /// A dynamically pruned partitioned inner table, whose readers prune its
    /// partitions per task.
    partitioned: Option<Arc<tidb_table::tables::TableCommon>>,
    /// Whether the inner index is a global one.
    global_index: bool,
    key_off2_idx_off: Vec<i64>,
    compare_filters: Option<tidb_planner_core_operator_physicalop::ColWithCmpFuncManager>,
    /// Go `indexJoinPlanID`.
    index_join_plan_id: i64,
    /// The inner table's id, the index and the statistics `Close` reports
    /// the index usage under.
    logical_table_id: i64,
    usage_index_id: Option<i64>,
    stats: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    /// The statement's CTE storages, for a CTE a task's hash join reads.
    cte_storages: CteStorageMap,
    /// Where each task's executors record their basic stats.
    runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
}

impl DataReaderBuilder {
    /// The builder of `inner`, or `None` for a shape it does not build: Go
    /// `buildExecutorForIndexJoinInternal`'s Selection, Projection,
    /// UnionScan, HashAgg, StreamAgg and HashJoin arms over a reader (a
    /// hash join's lookup child being the one holding the join keys).
    fn new(
        inner: &PhysicalPlan,
        join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
        state: &BuildState,
    ) -> Result<Option<Self>, DriverError> {
        let mut leaf = inner;
        loop {
            leaf = match leaf {
                PhysicalPlan::Selection(_)
                | PhysicalPlan::Projection(_)
                | PhysicalPlan::UnionScan(_)
                | PhysicalPlan::HashAgg(_)
                | PhysicalPlan::StreamAgg(_) => only_child(leaf)?,
                PhysicalPlan::HashJoin(_) => match index_join_lookup_child_idx(leaf, &join.inner_join_keys) {
                    Some(child_idx) => &leaf.children()[child_idx],
                    None => return Ok(None),
                },
                _ => break,
            };
        }
        let index_plan = match leaf {
            PhysicalPlan::IndexReader(reader) => reader.index_plan.as_deref(),
            PhysicalPlan::IndexLookUpReader(reader) => reader.index_plan.as_deref(),
            _ => None,
        };
        // The scanned table and the index whose usage `Close` reports.
        let (table_id, usage_index_id) = match (leaf, index_plan.and_then(embedded_index_scan)) {
            (_, Some(scan)) => (scan.physical_table_id, Some(scan.index_id)),
            (PhysicalPlan::TableReader(reader), None) if reader.store_type == tidb_kv::store_type::StoreType::TiKv => {
                let Some(ts) = reader.table_plan.as_deref().and_then(embedded_table_scan) else {
                    return Ok(None);
                };
                (ts.physical_table_id, None)
            }
            _ => return Ok(None),
        };
        let table = catalog
            .physical_kv_table_by_id(table_id)
            .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
        let usage_index_id = usage_index_id
            .or_else(|| tidb_executor_internal_exec::index_usage_reporter::get_cluster_index_id(&table));
        // Go `KeyColIDs`, aligned with the probe keys, which arrive in the
        // index's column order.
        let mut key_col_ids: Vec<(i64, i64)> = join
            .key_off2_idx_off
            .iter()
            .zip(&join.inner_join_keys)
            .filter(|(off, _)| **off >= 0)
            .map(|(off, key)| (*off, key.id))
            .collect();
        key_col_ids.sort_unstable();
        let table_info = table.read_meta();
        let global_index = usage_index_id.is_some_and(|index_id| {
            table_info.indices.iter_deref().any(|index| index.read().id == index_id && index.read().global)
        });
        // Go `tbInfo.GetPartitionInfo() != nil && UseDynamicPartitionPrune()`.
        let partitioned =
            (table_info.get_partition_info().is_some() && !ctx.static_partition_prune()).then(|| Arc::clone(&table));
        Ok(Some(Self {
            key_col_ids: key_col_ids.into_iter().map(|(_, id)| id).collect(),
            partitioned,
            global_index,
            plan: inner.clone(),
            ret_types: meta(ctx, inner, plan_schema(inner)?).ret_field_types().to_vec(),
            ctx: ctx.clone(),
            is: catalog.clone(),
            ranges: join.ranges.clone(),
            index_join_keys: join.inner_join_keys.clone(),
            key_off2_idx_off: join.key_off2_idx_off.clone(),
            compare_filters: join.compare_filters.clone(),
            index_join_plan_id: i64::from(join.base.base.id()),
            logical_table_id: table.table_id(),
            usage_index_id,
            stats: crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
            cte_storages: state.cte_storages.share(),
            runtime_stats: (!state.untraced).then(|| ctx.executor_runtime_stats_source().cloned()).flatten(),
        }))
    }

    /// `executor` with Go's `exec.Next` / `exec.Close` stats of `plan`: a task's executor is a new one, its own basic stats under the
    /// plan (`initNewExecutorStats`, so tasks after the first make them
    /// `total_`); Go opens it directly, so no open time.
    fn metered(&self, plan: &PhysicalPlan, executor: Box<dyn Executor>) -> Box<dyn Executor> {
        Box::new(MeteredIndexJoinInner {
            inner: executor,
            runtime_stats: self
                .runtime_stats
                .as_ref()
                .map(|source| IndexJoinInnerStats::new(Arc::clone(source), i64::from(plan.id()))),
        })
    }

    /// Go `RecordIndexJoinRangeRows` in `buildKvRangesForIndexJoin` and
    /// `buildRangesForIndexJoin`: a batch of outer keys whose next-column
    /// ranges are built.
    fn record_range_rows(&self, probes: &tidb_executor_join::index_lookup::IndexJoinProbes) {
        if self.compare_filters.is_none() || self.ranges.is_empty() {
            return;
        }
        if let Some(coll) = self.ctx.executor_runtime_stats_source().and_then(|source| source.runtime_stats_coll()) {
            coll.record_index_join_range_rows(self.index_join_plan_id, probes.keys.len());
        }
    }

    /// Go `buildExecutorForIndexJoinInternal`.
    fn build_internal(
        &self,
        plan: &PhysicalPlan,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let driver = |error: DriverError| crate::ExecError::internal(error.to_string());
        match plan {
            PhysicalPlan::Selection(selection) => {
                let child = self.build_internal(only_child(plan).map_err(driver)?, probes)?;
                let filters = resolve_expressions(&selection.conditions, child.schema()).map_err(driver)?;
                let schema = unary_schema(plan, child.as_ref());
                let mut e = SelectionExec::new(
                    meta(&self.ctx, plan, schema),
                    filters,
                    child,
                    self.ctx.clone(),
                    self.ctx.statement_memory(),
                );
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildUnionScanForIndexJoin`: the union scan over the task's
            // reader (`buildUnionScanFromReader`, whose `handleCachedTable`
            // makes a cached table's reader a dummy), opened over it.
            PhysicalPlan::UnionScan(union_scan) => {
                let child_plan = only_child(plan).map_err(driver)?;
                let reader_plan = match child_plan {
                    PhysicalPlan::Selection(_) => only_child(child_plan).map_err(driver)?,
                    other => other,
                };
                if matches!(
                    reader_plan,
                    PhysicalPlan::PointGet(_)
                        | PhysicalPlan::BatchPointGet(_)
                        | PhysicalPlan::TableDual(_)
                        | PhysicalPlan::TableSample(_)
                ) {
                    return self.build_internal(child_plan, probes);
                }
                let source = union_scan_source(plan, union_scan, reader_plan, &self.is, &self.ctx)
                    .map_err(driver)?
                    .ok_or_else(|| crate::ExecError::internal(format!("unexpected operator {} under UnionScan", reader_plan.tp())))?;
                let mut child = self.build_internal(child_plan, probes)?;
                // Go `buildUnionScanFromReader`: when partition pruning turns the
                // underlying reader into a `TableDualExec`, skip UnionScan and
                // return the child directly.
                if child
                    .union_scan_reader()
                    .is_some_and(|reader| reader.is::<crate::table_dual::TableDualExec>())
                {
                    return Ok(child);
                }
                if source.cache_table.is_some() {
                    set_reader_dummy(child.as_mut());
                }
                let mut e = build_union_scan_from_reader(plan, union_scan, reader_plan, source, child, &self.is, &self.ctx)
                    .map_err(driver)?;
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildHashAggFromChildExec` over the task's inner
            // executor, then `OpenSelf`.
            PhysicalPlan::HashAgg(agg) => {
                let child = self.build_internal(only_child(plan).map_err(driver)?, probes)?;
                let build = build_hash_agg_from_child_exec(
                    plan,
                    &agg.agg_funcs,
                    &agg.group_by_items,
                    &child,
                    &self.ctx,
                    self.runtime_stats.is_some(),
                )
                .map_err(driver)?
                .ok_or_else(|| crate::ExecError::internal("an index join's inner aggregate has no Go aggfuncs"))?;
                let mut e = build(child);
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildStreamAggFromChildExec`, then `OpenSelf`.
            PhysicalPlan::StreamAgg(agg) => {
                let child = self.build_internal(only_child(plan).map_err(driver)?, probes)?;
                let build = build_stream_agg_from_child_exec(plan, &agg.agg_funcs, &agg.group_by_items, &child, &self.ctx)
                    .map_err(driver)?
                    .ok_or_else(|| crate::ExecError::internal("an index join's inner aggregate has no Go aggfuncs"))?;
                let mut e = build(child);
                e.open_self()?;
                Ok(self.metered(plan, Box::new(e)))
            }
            // Go `buildHashJoinForIndexJoin`: the lookup child built for the
            // task, the other child built and opened, then the hash join
            // over them opened with `OpenSelf`.
            PhysicalPlan::HashJoin(join) => {
                let child_idx = index_join_lookup_child_idx(plan, &self.index_join_keys)
                    .ok_or_else(|| crate::ExecError::internal("index join inner hash join cannot locate lookup child"))?;
                let mut children: [Option<Box<dyn Executor>>; 2] = [None, None];
                children[child_idx] = Some(self.build_internal(&plan.children()[child_idx], probes)?);
                let mut state = BuildState {
                    untraced: self.runtime_stats.is_none(),
                    cte_storages: self.cte_storages.share(),
                    ..BuildState::default()
                };
                let mut other = build_with_state(&plan.children()[1 - child_idx], &self.is, &self.ctx, &mut state)
                    .map_err(driver)?;
                other.open()?;
                children[1 - child_idx] = Some(other);
                let [Some(left), Some(right)] = children else {
                    unreachable!("both children are built");
                };
                let executor: Box<dyn Executor> = if self.ctx.optimizer_cost_env().session.use_hash_join_v2
                    && tidb_executor_join_joinversion::is_hash_join_v2_supported()
                    && can_use_hash_join_v2(join)
                {
                    build_hash_join_v2_from_child_execs(plan, join, left, right, &self.ctx, self.runtime_stats.is_some())
                        .map_err(driver)?
                        .into_opened_executor(&self.ctx)?
                } else {
                    let mut e = build_hash_join_from_child_execs(plan, join, left, right, &self.ctx).map_err(driver)?;
                    e.open_self();
                    Box::new(e)
                };
                Ok(self.metered(plan, executor))
            }
            // Go `buildProjectionForIndexJoin`.
            PhysicalPlan::Projection(projection) => {
                let child = self.build_internal(only_child(plan).map_err(driver)?, probes)?;
                let expressions = resolve_expressions(&projection.exprs, child.schema()).map_err(driver)?;
                let mut e = ProjectionExec::new(
                    meta(&self.ctx, plan, plan_schema(plan).map_err(driver)?),
                    expressions,
                    child,
                    self.ctx.clone(),
                );
                // Go's deferred `recover` turns the panic into the error.
                tidb_driver_error::panic_recovery::recover_worker_panic(|| {
                    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/buildProjectionForIndexJoinPanic", |val| {
                        if val.as_bool() == Some(true) {
                            panic!("buildProjectionForIndexJoinPanic");
                        }
                    });
                    e.open_self()
                })?;
                Ok(self.metered(plan, Box::new(e)))
            }
            _ => {
                let reader = self.build_reader(plan, probes)?;
                Ok(self.metered(plan, reader))
            }
        }
    }

    /// Go `buildIndexReaderForIndexJoin` / `buildIndexLookUpReaderForIndexJoin`
    /// / `buildTableReaderForIndexJoin`: the no-range reader, opened over the
    /// task's `buildKvRangesForIndexJoin`, reporting its index usage at
    /// `Close`.
    fn build_reader(
        &self,
        plan: &PhysicalPlan,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        let meta = meta(&self.ctx, plan, plan_schema(plan).map_err(|error| crate::ExecError::internal(error.to_string()))?);
        // Go's `TableDualExec{BaseExecutorV2: e.BaseExecutorV2}` when no
        // partition is left.
        let dual = |meta| Box::new(crate::table_dual::TableDualExec::new(meta, 0)) as Box<dyn Executor>;
        let kv_ranges = |(table_id, index_id)| {
            self.record_range_rows(probes);
            crate::index_join_reader::build_kv_ranges_for_index_join(
                &tidb_exprctx::Columns::time_zone(&self.ctx),
                table_id,
                index_id,
                probes,
                &self.ranges,
                &self.key_off2_idx_off,
                self.compare_filters.as_ref(),
                probes.mem_tracker.as_ref(),
            )
        };
        let reader: Box<dyn Executor> = match plan {
            PhysicalPlan::IndexReader(v) => {
                let Some(mut e) = crate::index_reader::IndexReaderExecutor::build_no_range(meta.clone(), &self.ctx, &self.is, v)? else {
                    return Ok(dual(meta));
                };
                match self.index_join_partition_ranges(v.plan_part_info.as_deref(), probes)? {
                    None => {
                        let ids = e.physical_table_id_and_index_id();
                        e.open_with_kv_ranges(kv_ranges(ids)?)?;
                    }
                    Some(None) => return Ok(dual(meta)),
                    Some(Some(r)) => e.open_for_index_join(r.partitions, r.ranges, r.range_map)?,
                }
                Box::new(e)
            }
            PhysicalPlan::IndexLookUpReader(v) => {
                let Some(mut e) = crate::index_lookup::IndexLookUpExecutor::build_no_range(meta.clone(), &self.ctx, &self.is, v)? else {
                    return Ok(dual(meta));
                };
                match self.index_join_partition_ranges(v.plan_part_info.as_deref(), probes)? {
                    None => {
                        let ids = e.physical_table_id_and_index_id();
                        e.open_with_kv_ranges(kv_ranges(ids)?)?;
                    }
                    Some(None) => return Ok(dual(meta)),
                    Some(Some(r)) => e.open_for_index_join(r.partitions, r.ranges, r.range_map)?,
                }
                Box::new(e)
            }
            // A common handle reads the ranges of its keys
            // (`buildTableReaderFromKvRanges`), an integer one its handles
            // (`dedupHandles`, `buildTableReaderFromHandles` with
            // `canReorderHandles`).
            PhysicalPlan::TableReader(v) => {
                let Some(mut e) = crate::table_reader::TableReaderExecutor::build_no_range(meta.clone(), &self.ctx, &self.is, v)? else {
                    return Ok(dual(meta));
                };
                let (table_id, common_handle) = e.physical_table_id_and_common_handle();
                if let Some(table) = &self.partitioned {
                    // Go `buildPartitionedTableReaderKVRangesForIndexJoin`
                    // over the condition-pruned partitions.
                    let table_info = table.read_meta();
                    let used = crate::index_reader::get_partition_ids_after_pruning(
                        &self.is,
                        &table_info,
                        v.plan_part_info.as_deref(),
                        &self.ctx,
                    )?;
                    let kv_ranges = self.build_partitioned_table_reader_kv_ranges_for_index_join(table, &used, probes, common_handle)?;
                    e.build_table_reader_base(kv_ranges, Vec::new())?;
                } else if common_handle {
                    e.build_table_reader_base(kv_ranges((table_id, -1))?, Vec::new())?;
                } else {
                    let mut handles = probes
                        .keys
                        .iter()
                        .filter_map(|keys| {
                            let handle = keys.first()?.get_int64();
                            keys.iter()
                                .all(|key| key.get_int64() == handle)
                                .then(|| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(handle)))
                        })
                        .collect::<Vec<_>>();
                    handles.sort_by(|a, b| a.compare(b).unwrap_or(std::cmp::Ordering::Equal));
                    let (kv_ranges, hints) = tidb_distsql::table_handles_to_kv_ranges(table_id, &handles);
                    e.build_table_reader_base(kv_ranges, hints)?;
                }
                Box::new(e)
            }
            _ => return Err(crate::ExecError::internal("an index join's reader builder reached no reader")),
        };
        Ok(Box::new(CopIndexUsageExec::new(
            reader,
            self.logical_table_id,
            self.stats.clone(),
            self.ctx.index_usage_collector().cloned(),
            self.ctx.executor_runtime_stats_source().cloned(),
            self.usage_index_id,
        )))
    }

    /// Go `buildIndexReaderForIndexJoin` / `buildIndexLookUpReaderForIndexJoin`
    /// over a dynamically pruned partitioned table: `None` for any other
    /// table; else a global index's ranges over its own table, or
    /// `buildIndexJoinPartitionRanges` -- `Some(None)` when no partition is
    /// left.
    fn index_join_partition_ranges(
        &self,
        plan_part_info: Option<&tidb_planner_core_operator_physicalop::PhysPlanPartInfo>,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Option<Option<IndexJoinPartitionRanges>>, crate::ExecError> {
        let Some(table) = &self.partitioned else {
            return Ok(None);
        };
        let cwc = self.compare_filters.as_ref();
        if self.global_index {
            self.record_range_rows(probes);
            let ranges =
                crate::index_join_reader::build_ranges_for_index_join(probes, &self.ranges, &self.key_off2_idx_off, cwc)?;
            return Ok(Some(Some(IndexJoinPartitionRanges { partitions: None, ranges, range_map: None })));
        }
        let (used_partition, can_prune, content_pos) =
            self.prune_partition_for_inner_executor(table, plan_part_info, probes)?;
        if used_partition.is_empty() {
            return Ok(Some(None));
        }
        if can_prune {
            let range_map = self.build_index_range_for_each_partition(&used_partition, &content_pos, probes)?;
            return Ok(Some(Some(IndexJoinPartitionRanges {
                partitions: Some(used_partition),
                ranges: self.ranges.clone(),
                range_map: Some(range_map),
            })));
        }
        self.record_range_rows(probes);
        let ranges = crate::index_join_reader::build_ranges_for_index_join(probes, &self.ranges, &self.key_off2_idx_off, cwc)?;
        Ok(Some(Some(IndexJoinPartitionRanges { partitions: Some(used_partition), ranges, range_map: None })))
    }

    /// Go `prunePartitionForInnerExecutor`: the condition-pruned partitions
    /// the task's contents route to (ascending), whether the contents could
    /// be routed, and each content's partition.
    fn prune_partition_for_inner_executor(
        &self,
        table: &tidb_table::tables::TableCommon,
        plan_part_info: Option<&tidb_planner_core_operator_physicalop::PhysPlanPartInfo>,
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<(Vec<i64>, bool, Vec<Option<i64>>), crate::ExecError> {
        let table_info = table.read_meta();
        let cond_prune_result =
            crate::index_reader::get_partition_ids_after_pruning(&self.is, &table_info, plan_part_info, &self.ctx)?;
        if probes.keys.is_empty() {
            return Ok((Vec::new(), false, Vec::new()));
        }
        let Some(key_col_offsets) = get_partition_key_col_offsets(&self.key_col_ids, table) else {
            return Ok((cond_prune_result, false, Vec::new()));
        };
        let mut partitions = std::collections::BTreeSet::new();
        let mut content_pos = Vec::with_capacity(probes.keys.len());
        for keys in &probes.keys {
            let pid = self.get_partition_by_row(table, &key_col_offsets, keys)?;
            if let Some(pid) = pid {
                partitions.insert(pid);
            }
            content_pos.push(pid);
        }
        let mut used_partition: Vec<i64> =
            cond_prune_result.into_iter().filter(|pid| partitions.contains(pid)).collect();
        // To make the final key ranges involving multiple partitions ordered.
        used_partition.sort_unstable();
        Ok((used_partition, true, content_pos))
    }

    /// Go `partitionTbl.GetPartitionByRow` over a row holding `keys` at
    /// `key_col_offsets`: `None` for `ErrNoPartitionForGivenValue`.
    fn get_partition_by_row(
        &self,
        table: &tidb_table::tables::TableCommon,
        key_col_offsets: &[usize],
        keys: &[tidb_datatype::Datum],
    ) -> Result<Option<i64>, crate::ExecError> {
        let mut locate_key = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (offset, data) in key_col_offsets.iter().zip(keys) {
            locate_key[*offset] = data.clone();
        }
        match table.locate_partition(&locate_key, &self.ctx) {
            Ok(pid) => Ok(Some(pid)),
            Err(tidb_table::tables::KvTableError::Mysql(error)) if error.code == 1526 => Ok(None),
            Err(error) => Err(crate::ExecError::internal(format!("{error:?}"))),
        }
    }

    /// Go `buildIndexRangeForEachPartition`: each used partition's ranges
    /// over its own contents.
    fn build_index_range_for_each_partition(
        &self,
        used_partitions: &[i64],
        content_pos: &[Option<i64>],
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>, crate::ExecError> {
        let mut next_range = std::collections::HashMap::with_capacity(used_partitions.len());
        for &pid in used_partitions {
            let contents: Vec<usize> = (0..content_pos.len()).filter(|&i| content_pos[i] == Some(pid)).collect();
            let contents = sub_probes(probes, &contents);
            self.record_range_rows(&contents);
            let ranges = crate::index_join_reader::build_ranges_for_index_join(
                &contents,
                &self.ranges,
                &self.key_off2_idx_off,
                self.compare_filters.as_ref(),
            )?;
            next_range.insert(pid, ranges);
        }
        Ok(next_range)
    }

    /// Go `buildPartitionedTableReaderKVRangesForIndexJoin`: the task's
    /// handles (or a common handle's key ranges) in the partitions they
    /// route to (`groupIndexJoinLookUpContentsByPartition`), or in every
    /// used partition when they cannot be routed, sorted by start key.
    fn build_partitioned_table_reader_kv_ranges_for_index_join(
        &self,
        table: &tidb_table::tables::TableCommon,
        used_partition_list: &[i64],
        probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
        is_common_handle: bool,
    ) -> Result<Vec<tidb_kv::KeyRange>, crate::ExecError> {
        // Go `dedupHandles`: the contents whose keys are one integer handle.
        let contents: Vec<usize> = if is_common_handle {
            (0..probes.keys.len()).collect()
        } else {
            (0..probes.keys.len())
                .filter(|&i| {
                    let keys = &probes.keys[i];
                    keys.first().is_some_and(|first| keys.iter().all(|key| key.get_int64() == first.get_int64()))
                })
                .collect()
        };
        // Go `groupIndexJoinLookUpContentsByPartition`.
        let mut contents_by_pid: Vec<(i64, Vec<usize>)> = Vec::new();
        let can_locate_by_key = match (contents.is_empty(), get_partition_key_col_offsets(&self.key_col_ids, table)) {
            (false, Some(offsets)) => {
                for &i in &contents {
                    let Some(pid) = self.get_partition_by_row(table, &offsets, &probes.keys[i])? else {
                        continue;
                    };
                    if !used_partition_list.contains(&pid) {
                        continue;
                    }
                    match contents_by_pid.iter_mut().find(|(p, _)| *p == pid) {
                        Some((_, group)) => group.push(i),
                        None => contents_by_pid.push((pid, vec![i])),
                    }
                }
                true
            }
            _ => false,
        };
        let zone = tidb_exprctx::Columns::time_zone(&self.ctx);
        let mut kv_ranges = Vec::new();
        if is_common_handle {
            // Keep the same memory tracking behavior as the previous branchy
            // implementation.
            let groups: Vec<(i64, tidb_executor_join::index_lookup::IndexJoinProbes)> = if can_locate_by_key {
                contents_by_pid.iter().map(|(pid, group)| (*pid, sub_probes(probes, group))).collect()
            } else {
                used_partition_list.iter().map(|pid| (*pid, sub_probes(probes, &contents))).collect()
            };
            for (pid, group) in &groups {
                let tracker = if can_locate_by_key { None } else { probes.mem_tracker.as_ref() };
                self.record_range_rows(group);
                kv_ranges.extend(crate::index_join_reader::build_kv_ranges_for_index_join(
                    &zone,
                    *pid,
                    -1,
                    group,
                    &self.ranges,
                    &self.key_off2_idx_off,
                    self.compare_filters.as_ref(),
                    tracker,
                )?);
            }
        } else if can_locate_by_key {
            for (pid, group) in &contents_by_pid {
                let part_handles: Vec<tidb_kv::Handle> = group
                    .iter()
                    .map(|&i| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(probes.keys[i][0].get_int64())))
                    .collect();
                kv_ranges.extend(tidb_distsql::table_handles_to_kv_ranges(*pid, &part_handles).0);
            }
        } else {
            let handles: Vec<tidb_kv::Handle> = contents
                .iter()
                .map(|&i| tidb_kv::Handle::Int(tidb_kv::IntHandle::new(probes.keys[i][0].get_int64())))
                .collect();
            for &pid in used_partition_list {
                kv_ranges.extend(tidb_distsql::table_handles_to_kv_ranges(pid, &handles).0);
            }
        }
        // Go `sortKVRangesByStartKey`.
        kv_ranges.sort_by(|a, b| a.start_key.cmp(&b.start_key));
        Ok(kv_ranges)
    }
}

impl tidb_executor_join::index_lookup::IndexJoinReaderBuilder for DataReaderBuilder {
    fn ret_field_types(&self) -> &[FieldType] {
        &self.ret_types
    }

    fn build_executor_for_index_join(
        &self,
        probes: tidb_executor_join::index_lookup::IndexJoinProbes,
    ) -> Result<Box<dyn Executor>, crate::ExecError> {
        self.build_internal(&self.plan, &probes)
    }
}

/// Go `indexJoinPartitionRanges`: the partitions an index join task's
/// reader reads (`None` keeps a global index's table), its ranges, and each
/// partition's own ranges when the contents could be routed.
struct IndexJoinPartitionRanges {
    partitions: Option<Vec<i64>>,
    ranges: Vec<tidb_ranger::types::Range>,
    range_map: Option<std::collections::HashMap<i64, Vec<tidb_ranger::types::Range>>>,
}

/// Go `getPartitionKeyColOffsets`: each key column's offset in the table's
/// columns, when every column the partition expression reads is a key.
fn get_partition_key_col_offsets(key_col_ids: &[i64], table: &tidb_table::tables::TableCommon) -> Option<Vec<usize>> {
    let columns = table.columns();
    let key_col_offsets = key_col_ids
        .iter()
        .map(|id| columns.iter().position(|column| column.read().id == *id))
        .collect::<Option<Vec<_>>>()?;
    let pe = table.partition()?;
    for name in &pe.dependencies {
        let offset = columns.iter().position(|column| column.read().name.original().eq_ignore_ascii_case(name))?;
        if !key_col_offsets.contains(&offset) {
            return None;
        }
    }
    Some(key_col_offsets)
}

/// The lookup contents at `indices` of `probes`.
fn sub_probes(
    probes: &tidb_executor_join::index_lookup::IndexJoinProbes,
    indices: &[usize],
) -> tidb_executor_join::index_lookup::IndexJoinProbes {
    tidb_executor_join::index_lookup::IndexJoinProbes {
        keys: indices.iter().map(|&i| probes.keys[i].clone()).collect(),
        bound_values: indices.iter().filter_map(|&i| probes.bound_values.get(i).cloned()).collect(),
        mem_tracker: probes.mem_tracker.clone(),
    }
}

/// Go `setDummy` on the reader below `executor`'s wrappers.
fn set_reader_dummy(executor: &mut dyn Executor) {
    let Some(reader) = executor.union_scan_reader() else {
        return;
    };
    if let Some(reader) = reader.downcast_mut::<crate::table_reader::TableReaderExecutor>() {
        reader.set_dummy();
    } else if let Some(reader) = reader.downcast_mut::<crate::index_reader::IndexReaderExecutor>() {
        reader.set_dummy();
    } else if let Some(reader) = reader.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>() {
        reader.set_dummy();
    }
}

/// A task's inner executor built by [`DataReaderBuilder`], with Go's
/// `exec.Next` / `exec.Close` stats of the inner plan (Go opens it directly,
/// so no open time).
struct MeteredIndexJoinInner {
    inner: Box<dyn Executor>,
    runtime_stats: Option<IndexJoinInnerStats>,
}

impl Executor for MeteredIndexJoinInner {
    fn open(&mut self) -> Result<(), crate::ExecError> {
        self.inner.open()
    }

    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        self.inner.union_scan_reader()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
        let start = Instant::now();
        let result = self.inner.next(req);
        if let Some(stats) = self.runtime_stats.as_ref().and_then(IndexJoinInnerStats::get) {
            stats.record_next(start.elapsed(), i64::try_from(req.num_rows()).unwrap_or(i64::MAX));
        }
        result
    }

    fn close(&mut self) -> Result<(), crate::ExecError> {
        let start = Instant::now();
        let result = self.inner.close();
        if let Some(stats) = self.runtime_stats.as_ref().and_then(IndexJoinInnerStats::get) {
            stats.record_close(start.elapsed());
        }
        result
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.inner.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.inner.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.inner.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.inner.new_chunk()
    }
}

/// Go's per-task inner reader stats for an index join's leaf
/// ([`build_index_lookup_source`]): every task -- the session's own reader
/// and the ones a lane opens from its fork -- records its `Next`s and
/// `Close` into the reader plan's stats.
/// The inner reader's `BasicRuntimeStats` in the statement's
/// `RuntimeStatsColl`, registered when a task first uses the reader: Go
/// registers them as `buildExecutorForIndexJoin` builds the reader for a
/// task, so an inner side no task reached has none.
#[derive(Clone)]
struct IndexJoinInnerStats {
    source: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
    plan_id: i64,
    stats: Arc<std::sync::OnceLock<Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>>>,
}

impl IndexJoinInnerStats {
    fn new(
        source: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
        plan_id: i64,
    ) -> Self {
        Self {
            source,
            plan_id,
            stats: Arc::default(),
        }
    }

    fn get(&self) -> Option<&Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>> {
        self.stats
            .get_or_init(|| self.source.for_executor(self.plan_id))
            .as_ref()
    }
}

/// Go `buildIndexLookUpJoin`, or, for a `PhysicalIndexHashJoin`
/// (`keep_outer_order` set), `buildIndexNestedLoopHashJoin`, which wraps the
/// same lookup join with one joiner per inner worker.
fn build_index_join(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    keep_outer_order: Option<bool>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let [left_plan, right_plan] = plan.children() else {
        return Err(DriverError::unsupported(
            "a physical index join has the wrong child count",
        ));
    };
    if join.inner_child_idx > 1 {
        return Err(DriverError::unsupported(
            "a physical index join has an invalid inner child",
        ));
    }
    let (inner_plan, outer_plan, inner_conditions, outer_conditions) = if join.inner_child_idx == 0
    {
        (
            left_plan,
            right_plan,
            &join.left_conditions,
            &join.right_conditions,
        )
    } else {
        (
            right_plan,
            left_plan,
            &join.right_conditions,
            &join.left_conditions,
        )
    };
    if !inner_conditions.is_empty() {
        return Err(DriverError::unsupported(
            "a physical index join retained a condition on its inner side",
        ));
    }
    // Go `OuterCtx.Filter`: the outer filter only marks `outerMatch`, so an
    // outer row that fails it looks nothing up and reaches the joiner's miss
    // path.
    let outer = build_with_state(outer_plan, catalog, ctx, state)?;
    let outer_filter = resolve_expressions(outer_conditions, outer.schema())?;
    let left_schema = plan_schema(left_plan)?;
    let right_schema = plan_schema(right_plan)?;
    let condition_schema = tidb_expr::schema::merge_schema(Some(&left_schema), Some(&right_schema))
        .ok_or_else(|| DriverError::unsupported("a physical index join has no condition schema"))?;
    let (left_keys, right_keys) = if join.outer_hash_keys.is_empty() {
        (&join.left_join_keys, &join.right_join_keys)
    } else if join.inner_child_idx == 0 {
        (&join.inner_hash_keys, &join.outer_hash_keys)
    } else {
        (&join.outer_hash_keys, &join.inner_hash_keys)
    };
    // Go `buildIndexLookUpJoin`: "Use the probe table's collation" -- the
    // lookup keys and the outer hash types both take the INNER key's
    // collation, so `ascii_bin` 'A' finds and matches `general_ci` 'a'.
    let inner_keys = if join.inner_child_idx == 0 {
        left_keys
    } else {
        right_keys
    };
    let equalities = left_keys
        .iter()
        .zip(right_keys)
        .enumerate()
        .map(|(index, (left, right))| {
            let collation = inner_keys
                .get(index)
                .and_then(|inner| inner.ret_type.as_deref())
                .filter(|field_type| field_type.eval_type() == tidb_datatype::EvalType::String)
                .map(FieldType::collation);
            join_key_equality(
                left,
                right,
                &left_schema,
                &right_schema,
                join.is_null_eq.get(index).copied().unwrap_or(false),
                collation,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let key_flags = |key: &tidb_expr::column::Column| key.ret_type.as_deref().map_or(0, FieldType::raw_flags);
    let hash_key_flags: Vec<(u64, u64)> = left_keys
        .iter()
        .zip(right_keys)
        .map(|(left, right)| (key_flags(left), key_flags(right)))
        .collect();
    let other_conditions = resolve_expressions(&join.other_conditions, &condition_schema)?;
    let (probe_keys, probe_parts) = index_join_probe_shape(join)?;
    let probe_key_domains = index_join_probe_key_domains(join, &probe_parts, catalog, ctx)?;
    let probe_bounds = join
        .compare_filters
        .as_ref()
        .map(|filters| {
            filters
                .ops
                .iter()
                .copied()
                .zip(&filters.args)
                .map(|(_, argument)| {
                    resolve_expression(argument.clone(), outer.schema())
                        .map(|arg| LookupProbeBound { arg })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    let source = build_index_lookup_source(inner_plan, join, &probe_parts, catalog, ctx, state)?;
    let lookup_is_left = join.inner_child_idx == 0;
    let lookup = IndexLookupPlan {
        lookup_is_left,
        probe_keys,
        probe_key_domains,
        source,
        outer_filter,
        outer_not_null: Vec::new(),
        inner_not_null: Vec::new(),
        probe_bounds,
    };
    let schema_types = |schema: &Schema| -> Vec<FieldType> {
        schema
            .columns
            .iter()
            .map(|column| {
                column
                    .ret_type
                    .as_deref()
                    .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone)
            })
            .collect()
    };
    let (left_types, right_types) = (schema_types(&left_schema), schema_types(&right_schema));
    let output_offsets =
        physical_join_output_offsets(plan, join.join_type, &left_schema, &right_schema)?;
    // Go's joiner appends the left child's columns before the right's; a
    // physical index join's schema is never interleaved.
    let Some(children_used) =
        index_join_children_used(join.join_type, &output_offsets, left_types.len())
    else {
        return Err(DriverError::unsupported(
            "an index join's output interleaves its children's columns",
        ));
    };
    tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_LOOKUP_JOIN.inc();
    build_index_look_up_join(
        plan,
        join,
        outer,
        lookup,
        equalities,
        hash_key_flags,
        other_conditions,
        left_types,
        right_types,
        children_used,
        keep_outer_order,
        ctx,
        state,
    )
}

/// Go `markChildrenUsedCols` over a physical join's output offsets into its
/// left-then-right row (a semi join's marker dropped): each child's used
/// columns in output order. `None` when an output interleaves the children,
/// which Go's joiner, appending the left columns before the right, cannot
/// produce.
fn index_join_children_used(
    join_type: LogicalJoinType,
    output_offsets: &[usize],
    left_width: usize,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let offsets = match join_type {
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            &output_offsets[..output_offsets.len().saturating_sub(1)]
        }
        _ => output_offsets,
    };
    let split = offsets.iter().position(|offset| *offset >= left_width).unwrap_or(offsets.len());
    let (left, right) = offsets.split_at(split);
    right.iter().all(|offset| *offset >= left_width).then(|| {
        (left.to_vec(), right.iter().map(|offset| offset - left_width).collect())
    })
}

/// Go `executorBuilder.buildIndexLookUpJoin` (and, for an `IndexHashJoin`,
/// `buildIndexNestedLoopHashJoin`): the executor over Go's `Joiner`
/// (`NewJoiner(..., v.OtherConditions, ..., childrenUsedSchema)`).
#[allow(clippy::too_many_arguments)]
fn build_index_look_up_join(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    outer: Box<dyn Executor>,
    lookup: IndexLookupPlan,
    equalities: Vec<Expression>,
    hash_key_flags: Vec<(u64, u64)>,
    other_conditions: Vec<Expression>,
    left_types: Vec<FieldType>,
    right_types: Vec<FieldType>,
    children_used: (Vec<usize>, Vec<usize>),
    keep_outer_order: Option<bool>,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let inner_width = if join.inner_child_idx == 0 {
        left_types.len()
    } else {
        right_types.len()
    };
    let default_values = if join.default_values.is_empty() {
        vec![tidb_datatype::Datum::Null; inner_width]
    } else {
        join.default_values.clone()
    };
    let joiner = new_joiner(
        ctx.clone(),
        joiner_type(join.join_type),
        join.inner_child_idx == 0,
        &default_values,
        other_conditions,
        &left_types,
        &right_types,
        Some(children_used),
        false,
        JoinerChunkSizes {
            vectorized: ctx.enable_vectorized_expression(),
            init_chunk_size: ctx.executor_chunk_sizes().0,
            max_chunk_size: ctx.executor_chunk_sizes().1,
        },
    );
    let build = tidb_executor_join::join::IndexLookUpJoinBuild {
        meta: meta(ctx, plan, plan_schema(plan)?),
        outer,
        plan: lookup,
        equalities,
        hash_key_flags,
        left_width: left_types.len(),
        joiner,
        is_outer_join: matches!(
            join.join_type,
            LogicalJoinType::LeftOuter
                | LogicalJoinType::RightOuter
                | LogicalJoinType::LeftOuterSemi
                | LogicalJoinType::AntiLeftOuterSemi
        ),
        ctx: ctx.clone(),
        memory: ctx.statement_memory(),
        vectorized: ctx.enable_vectorized_expression(),
        concurrency: ctx.index_lookup_join_concurrency(),
        max_batch_size: ctx.index_join_batch_size(),
        index_ranges: join.ranges.clone(),
        // Go `AdaptiveLimitEligible`: the outer physical property keeps order.
        adaptive_limit_eligible: plan
            .child_req_prop(1 - join.inner_child_idx)
            .is_some_and(tidb_planner_property::PhysicalProperty::need_keep_order),
        runtime_stats: ctx
            .executor_runtime_stats_source()
            .filter(|_| !state.untraced)
            .cloned()
            .map(|source| (source, i64::from(plan.id()))),
    };
    // Go `buildIndexNestedLoopHashJoin` wraps the same executor with one
    // joiner per inner worker.
    if let Some(keep_outer_order) = keep_outer_order {
        return Ok(Box::new(
            tidb_executor_join::join::IndexNestedLoopHashJoin::new(build, keep_outer_order)
                .map_err(DriverError::Exec)?,
        ));
    }
    Ok(Box::new(
        tidb_executor_join::join::IndexLookUpJoin::new(build).map_err(DriverError::Exec)?,
    ))
}

#[allow(clippy::too_many_arguments)]
#[inline(never)] // seldom run: kept out of its hot caller
fn build_join(
    plan: &PhysicalPlan,
    join_type: LogicalJoinType,
    left_join_keys: &[Column],
    right_join_keys: &[Column],
    is_null_eq: &[bool],
    left_conditions: &[Expression],
    right_conditions: &[Expression],
    other_conditions: &[Expression],
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<JoinExec<crate::StmtContext>, DriverError> {
    let [left_plan, right_plan] = plan.children() else {
        return Err(DriverError::unsupported(
            "a physical join has the wrong child count",
        ));
    };
    build_join_over_children(
        plan,
        join_type,
        left_join_keys,
        right_join_keys,
        is_null_eq,
        left_conditions,
        right_conditions,
        other_conditions,
        build_with_state(left_plan, catalog, ctx, state)?,
        build_with_state(right_plan, catalog, ctx, state)?,
        ctx,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_join_over_children(
    plan: &PhysicalPlan,
    join_type: LogicalJoinType,
    left_join_keys: &[Column],
    right_join_keys: &[Column],
    is_null_eq: &[bool],
    left_conditions: &[Expression],
    right_conditions: &[Expression],
    other_conditions: &[Expression],
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<JoinExec<crate::StmtContext>, DriverError> {
    // ON predicates on a preserved side control matching, not whether that
    // row exists. Go installs these as OuterFilter and emits failed rows
    // through the joiner's unmatched path.
    // A full outer join preserves both sides (Go master keeps both side
    // filters inside the hash join: `FullOuterJoinBuildFilter` /
    // `FullOuterJoinProbeFilter`).
    let preserve_left = matches!(
        join_type,
        LogicalJoinType::LeftOuter
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiSemi
            | LogicalJoinType::AntiLeftOuterSemi
            | LogicalJoinType::FullOuter
    );
    let preserve_right = matches!(join_type, LogicalJoinType::RightOuter | LogicalJoinType::FullOuter);
    let left = filtered_join_child(
        plan,
        left,
        if preserve_left { &[] } else { left_conditions },
        ctx,
    )?;
    let right = filtered_join_child(
        plan,
        right,
        if preserve_right {
            &[]
        } else {
            right_conditions
        },
        ctx,
    )?;
    let left_schema = left.schema().clone();
    let right_schema = right.schema().clone();
    let condition_schema =
        tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema()))
            .ok_or_else(|| DriverError::unsupported("a physical join has no condition schema"))?;
    let mut conditions = left_join_keys
        .iter()
        .zip(right_join_keys)
        .enumerate()
        .map(|(index, (left, right))| {
            // Go's hash-join builder takes the comparison collation from
            // EqualConditions, not from a freshly constructed boolean type.
            if let PhysicalPlan::HashJoin(join) = plan {
                if let Some(condition) = join.equal_conditions.get(index) {
                    return resolve_expression(
                        Expression::ScalarFunction(condition.clone()),
                        &condition_schema,
                    );
                }
            }
            join_key_equality(
                left,
                right,
                &left_schema,
                &right_schema,
                is_null_eq.get(index).copied().unwrap_or(false),
                None,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Go's null-aware anti-join keeps its `NAEQConditions` on its own field,
    // separate from `EqualConditions`/`OtherConditions`
    // (`buildHashJoinFromChildExecs`, `builder.go`); kept separate here too
    // (`JoinExec::set_na_conditions`, below) rather than folded into the
    // shared `conditions` list, so the executor never has to re-derive
    // which entries came from that field.
    let na_conditions = if let PhysicalPlan::HashJoin(join) = plan {
        join.na_equal_conditions
            .iter()
            .map(|condition| {
                resolve_expression(
                    Expression::ScalarFunction(condition.clone()),
                    &condition_schema,
                )
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    conditions.extend(resolve_expressions(other_conditions, &condition_schema)?);
    if preserve_left {
        conditions.extend(resolve_expressions(left_conditions, &condition_schema)?);
    }
    if preserve_right {
        conditions.extend(resolve_expressions(right_conditions, &condition_schema)?);
    }
    let mut executor = JoinExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        join_kind(join_type)?,
        conditions,
        left,
        right,
        ctx.clone(),
        ctx.statement_memory(),
    );
    if !na_conditions.is_empty() {
        executor.set_na_conditions(na_conditions);
    }
    let output_offsets =
        physical_join_output_offsets(plan, join_type, &left_schema, &right_schema)?;
    executor
        .set_output_offsets(output_offsets)
        .map_err(DriverError::Exec)?;
    Ok(executor)
}

/// Go `PhysicalHashJoin.CanUseHashJoinV2`: capability, not query size or
/// workload. Go master's switch leaves a full outer join on V1.
fn can_use_hash_join_v2(join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin) -> bool {
    if !is_ga_for_hash_join_v2(join) && !tidb_executor_join_joinversion::use_hash_join_v2_for_non_ga_join() {
        return false;
    }
    match join.join_type {
        LogicalJoinType::LeftOuter
        | LogicalJoinType::RightOuter
        | LogicalJoinType::Inner
        | LogicalJoinType::LeftOuterSemi
        | LogicalJoinType::Semi
        | LogicalJoinType::AntiSemi
        | LogicalJoinType::AntiLeftOuterSemi => {
            join.na_equal_conditions.is_empty()
                && !join.left_join_keys.is_empty()
                && !join.is_null_eq.iter().any(|&null_eq| null_eq)
        }
        LogicalJoinType::FullOuter => false,
    }
}

/// Go `physicalop.IsGAForHashJoinV2`.
fn is_ga_for_hash_join_v2(join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin) -> bool {
    join.na_equal_conditions.is_empty()
        && !join.left_join_keys.is_empty()
        && !join.is_null_eq.iter().any(|&null_eq| null_eq)
        && matches!(
            join.join_type,
            LogicalJoinType::Inner
                | LogicalJoinType::LeftOuter
                | LogicalJoinType::RightOuter
                | LogicalJoinType::Semi
                | LogicalJoinType::AntiSemi
        )
}

/// Go `buildHashJoinFromChildExecs`: the V1 hash join over children already
/// built.
#[inline(never)] // seldom run: kept out of its hot caller
fn build_hash_join_from_child_execs(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> Result<JoinExec<crate::StmtContext>, DriverError> {
    let mut executor = build_join_over_children(
        plan,
        join.join_type,
        &join.left_join_keys,
        &join.right_join_keys,
        &join.is_null_eq,
        &join.left_conditions,
        &join.right_conditions,
        &join.other_conditions,
        left,
        right,
        ctx,
    )?;
    // Go master `buildHashJoinFromChildExecs`.
    if join.join_type == LogicalJoinType::FullOuter && join.use_outer_to_build {
        return Err(DriverError::Mysql(
            tidb_terror::MysqlError::from_terror(&tidb_exeerrors::ERR_BUILD_EXECUTOR)
                .annotate("full outer join only supports UseOuterToBuild=false"),
        ));
    }
    let build_child_idx = if join.use_outer_to_build {
        1usize
            .checked_sub(join.inner_child_idx)
            .ok_or_else(|| DriverError::unsupported("a physical hash join has an invalid inner child"))?
    } else {
        join.inner_child_idx
    };
    executor.set_hash_build_is_left(build_child_idx == 0);
    executor.set_parallelism(join.concurrency);
    executor.set_default_values(join.default_values.clone()).map_err(DriverError::Exec)?;
    tidb_metrics::executor::EXECUTOR_COUNT_HASH_JOIN_EXEC.inc();
    Ok(executor)
}

/// Go `buildHashJoinV2`: the children, then
/// [`build_hash_join_v2_from_child_execs`].
#[inline(never)] // seldom run: kept out of its hot caller
fn build_hash_join_v2(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let [left_plan, right_plan] = plan.children() else {
        return Err(DriverError::unsupported(
            "a physical hash join has the wrong child count",
        ));
    };
    let left = build_with_state(left_plan, catalog, ctx, state)?;
    let right = build_with_state(right_plan, catalog, ctx, state)?;
    Ok(build_hash_join_v2_from_child_execs(plan, join, left, right, ctx, !state.untraced)?.into_executor(ctx))
}

/// Go `buildHashJoinV2FromChildExecs`' join, and the projection that puts
/// its output in the plan's column order (the V2 executor emits its
/// children's used columns in its own order).
struct HashJoinV2FromChildExecs {
    executor: HashJoinV2Executor<crate::StmtContext>,
    plan: PhysicalPlan,
    output_schema: Schema,
    output_order: Vec<usize>,
}

impl HashJoinV2FromChildExecs {
    /// Go `openIndexJoinHashJoinExec`'s `OpenSelf`, then the reordering
    /// projection over the open join, opened itself.
    fn into_opened_executor(mut self, ctx: &crate::StmtContext) -> Result<Box<dyn Executor>, crate::ExecError> {
        self.executor.open_self()?;
        let Self { executor, plan, output_schema, output_order } = self;
        if output_order.iter().enumerate().all(|(index, &source)| index == source) {
            return Ok(Box::new(executor));
        }
        let mut projection = reorder_projection(&plan, output_schema, &output_order, Box::new(executor), ctx);
        projection.open_self()?;
        Ok(Box::new(projection))
    }

    /// The join, under the reordering projection when its order differs.
    fn into_executor(self, ctx: &crate::StmtContext) -> Box<dyn Executor> {
        let Self { executor, plan, output_schema, output_order } = self;
        if output_order.iter().enumerate().all(|(index, &source)| index == source) {
            return Box::new(executor);
        }
        Box::new(reorder_projection(&plan, output_schema, &output_order, Box::new(executor), ctx))
    }
}

/// The projection that puts a V2 hash join's output (`output_order[i]` is
/// the plan column its `i`-th column is) in the plan's column order.
fn reorder_projection(
    plan: &PhysicalPlan,
    output_schema: Schema,
    output_order: &[usize],
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
) -> ProjectionExec<crate::StmtContext> {
    let mut expressions = vec![None; output_order.len()];
    for (source, &target) in output_order.iter().enumerate() {
        let mut column = output_schema.columns[target].clone();
        column.index = source as i64;
        expressions[target] = Some(Expression::Column(column));
    }
    ProjectionExec::new(
        meta(ctx, plan, output_schema),
        expressions.into_iter().map(Option::unwrap).collect(),
        executor,
        ctx.clone(),
    )
}

/// Go `buildHashJoinV2FromChildExecs`: preserve build/probe filters and compare
/// keys using the equality expression's collation and the logical key flags,
/// over children already built.
fn build_hash_join_v2_from_child_execs(
    plan: &PhysicalPlan,
    join: &tidb_planner_core_operator_physicalop::PhysicalHashJoin,
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    traced: bool,
) -> Result<HashJoinV2FromChildExecs, DriverError> {
    if join.inner_child_idx > 1 || join.left_join_keys.len() != join.right_join_keys.len() {
        return Err(DriverError::unsupported(
            "a physical hash join has invalid children or keys",
        ));
    }
    let (outer_conditions, outer_schema, inner_conditions) = if join.inner_child_idx == 1 {
        (&join.left_conditions, left.schema(), &join.right_conditions)
    } else {
        (
            &join.right_conditions,
            right.schema(),
            &join.left_conditions,
        )
    };
    if !inner_conditions.is_empty() {
        return Err(DriverError::unsupported(
            "hash join's inner condition should be empty",
        ));
    }
    let outer_filter = resolve_expressions(outer_conditions, outer_schema)?;
    let (build_filter, probe_filter) = if join.use_outer_to_build {
        (outer_filter, vec![])
    } else {
        (vec![], outer_filter)
    };
    let keys = join_key_offsets(
        &join.left_join_keys,
        &join.right_join_keys,
        left.schema(),
        right.schema(),
    )?;
    let mut left_types = Vec::with_capacity(keys.len());
    let mut right_types = Vec::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let mut left_type = left.ret_field_types()[key.left].clone().with_flags(
            join.left_join_keys[index]
                .ret_type
                .as_deref()
                .ok_or_else(|| DriverError::unsupported("a left hash join key has no type"))?
                .flags(),
        );
        let mut right_type = right.ret_field_types()[key.right].clone().with_flags(
            join.right_join_keys[index]
                .ret_type
                .as_deref()
                .ok_or_else(|| DriverError::unsupported("a right hash join key has no type"))?
                .flags(),
        );
        if let Some(equality) = join.equal_conditions.get(index) {
            let collation = equality.derived_collation();
            left_type = left_type.with_collation(collation);
            right_type = right_type.with_collation(collation);
        }
        left_types.push(left_type);
        right_types.push(right_type);
    }
    let right_as_build_side = (join.inner_child_idx == 1) != join.use_outer_to_build;
    let (build_key_indices, probe_key_indices, build_key_types, probe_key_types) =
        if right_as_build_side {
            (
                keys.iter().map(|key| key.right).collect(),
                keys.iter().map(|key| key.left).collect(),
                right_types,
                left_types,
            )
        } else {
            (
                keys.iter().map(|key| key.left).collect(),
                keys.iter().map(|key| key.right).collect(),
                left_types,
                right_types,
            )
        };
    let condition_schema =
        tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema())).ok_or_else(
            || DriverError::unsupported("a physical hash join has no condition schema"),
        )?;
    let other_condition = resolve_expressions(&join.other_conditions, &condition_schema)?;
    let mut l_used_in_other_condition = vec![];
    let mut r_used_in_other_condition = vec![];
    for column in tidb_expr::simple_expr::extract_columns_from_expressions(&other_condition, None) {
        let index = usize::try_from(column.index).map_err(|_| {
            DriverError::unsupported("a hash join condition has a negative column index")
        })?;
        if index < left.schema().len() {
            l_used_in_other_condition.push(index);
        } else {
            r_used_in_other_condition.push(index - left.schema().len());
        }
    }

    let output_schema = plan_schema_owned(plan)?;
    let offsets =
        physical_join_output_offsets(plan, join.join_type, left.schema(), right.schema())?;
    let outer_semi = matches!(
        join.join_type,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
    );
    let child_output_count = offsets.len() - usize::from(outer_semi);
    // Keep each side's requested order, as Go markChildrenUsedCols does.
    let (left_outputs, right_outputs): (Vec<_>, Vec<_>) = offsets[..child_output_count]
        .iter()
        .copied()
        .enumerate()
        .partition(|&(_, index)| index < left.schema().len());
    let l_used = left_outputs.iter().map(|&(_, index)| index).collect();
    let r_used = right_outputs
        .iter()
        .map(|&(_, index)| index - left.schema().len())
        .collect();
    let mut output_order: Vec<_> = left_outputs
        .iter()
        .chain(&right_outputs)
        .map(|&(index, _)| index)
        .collect();
    if outer_semi {
        output_order.push(child_output_count);
    }
    let native_schema = Schema::new(
        output_order
            .iter()
            .map(|&index| output_schema.columns[index].clone())
            .collect(),
    );
    let executor = HashJoinV2Executor::new(
        meta(ctx, plan, native_schema),
        HashJoinV2Plan {
            concurrency: join.concurrency,
            join_type: joiner_type(join.join_type),
            right_as_build_side,
            build_key_indices,
            probe_key_indices,
            build_key_types,
            probe_key_types,
            l_used,
            r_used,
            l_used_in_other_condition,
            r_used_in_other_condition,
            build_filter,
            probe_filter,
            other_condition,
            vectorized: ctx.enable_vectorized_expression(),
        },
        left,
        right,
        ctx.clone(),
        ctx.statement_memory(),
    )
    .with_runtime_stats(
        ctx.executor_runtime_stats_source()
            .filter(|_| traced)
            .cloned(),
        is_ga_for_hash_join_v2(join),
    );
    tidb_metrics::executor::EXECUTOR_COUNT_HASH_JOIN_EXEC.inc();
    Ok(HashJoinV2FromChildExecs { executor, plan: plan.clone(), output_schema, output_order })
}

/// Go `executorBuilder.buildApply`.
fn build_apply(
    plan: &PhysicalPlan,
    apply: &tidb_planner_core_operator_physicalop::PhysicalApply,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let [left_plan, right_plan] = plan.children() else {
        return Err(DriverError::unsupported(
            "a physical Apply has the wrong child count",
        ));
    };
    if apply.hash_join.inner_child_idx > 1 {
        return Err(DriverError::unsupported(
            "a physical Apply has an invalid inner child",
        ));
    }
    // Go Next gives both outerWorker and the inner workers workerCtx.
    // Capture that scope in both trees, including any nested outer Apply.
    let worker_ctx = (apply.concurrency > 1)
        .then(|| ctx.clone().with_coprocessor_worker_scope());
    let child_ctx = worker_ctx.as_ref().unwrap_or(ctx);
    let left = build_with_state(left_plan, catalog, child_ctx, state)?;
    let right = build_with_state(right_plan, catalog, child_ctx, state)?;
    let left_types = left.ret_field_types().to_vec();
    let right_types = right.ret_field_types().to_vec();
    let condition_schema =
        tidb_expr::schema::merge_schema(Some(left.schema()), Some(right.schema()))
            .ok_or_else(|| DriverError::unsupported("a physical Apply has no condition schema"))?;
    let mut conditions = apply
        .hash_join
        .equal_conditions
        .iter()
        .chain(&apply.hash_join.na_equal_conditions)
        .cloned()
        .map(Expression::from)
        .map(|condition| resolve_expression(condition, &condition_schema))
        .collect::<Result<Vec<_>, _>>()?;
    conditions.extend(resolve_expressions(
        &apply.hash_join.other_conditions,
        &condition_schema,
    )?);
    let left_filter = resolve_expressions(&apply.hash_join.left_conditions, left.schema())?;
    let right_filter = resolve_expressions(&apply.hash_join.right_conditions, right.schema())?;
    let inner_width = if apply.hash_join.inner_child_idx == 0 {
        left_types.len()
    } else {
        right_types.len()
    };
    let default_values = if apply.hash_join.default_values.is_empty() {
        vec![tidb_datatype::Datum::Null; inner_width]
    } else {
        apply.hash_join.default_values.clone()
    };
    if default_values.len() < inner_width {
        return Err(DriverError::unsupported(
            "a physical Apply has too few default inner values",
        ));
    }
    let worker_conditions = conditions.clone();
    let joiner = new_joiner(
        ctx.clone(),
        joiner_type(apply.hash_join.join_type),
        apply.hash_join.inner_child_idx == 0,
        &default_values,
        conditions,
        &left_types,
        &right_types,
        None,
        false,
        JoinerChunkSizes {
            vectorized: ctx.enable_vectorized_expression(),
            init_chunk_size: ctx.executor_chunk_sizes().0,
            max_chunk_size: ctx.executor_chunk_sizes().1,
        },
    );
    let (outer, inner, outer_filter, inner_filter) = if apply.hash_join.inner_child_idx == 0 {
        (right, left, right_filter, left_filter)
    } else {
        (left, right, left_filter, right_filter)
    };
    if apply.concurrency > 1 {
        use crate::apply::parallel::{
            ApplyWorker, ParallelNestedLoopApplyExec,
        };
        let inner_plan = if apply.hash_join.inner_child_idx == 0 {
            left_plan
        } else {
            right_plan
        };
        // Go `buildApply`: an inner tree `SafeClone` refuses runs serially.
        // Every other runs on the workers, a CTE correlated to the outer row
        // included: the workers share the one producer built from the
        // original inner plan (`CTEStorageMap`), whose correlated cells no
        // worker binds, so Go answers such a CTE from NULL bindings.
        if tidb_planner_core_operator_physicalop::safe_clone(inner_plan).is_ok() {
            let worker_ctx = child_ctx.clone();
            let mut workers = Vec::with_capacity(apply.concurrency);
            for _ in 0..apply.concurrency {
                let mut cloned = tidb_planner_core_operator_physicalop::clone_for_apply_worker(inner_plan);
                let columns =
                    tidb_planner_core_operator_physicalop::extract_cor_columns_by_schema_4_physical_plan(
                        &mut cloned,
                        outer.schema(),
                    );
                let mut worker_state = BuildState {
                    projection_workers_allowed: state.projection_workers_allowed,
                    has_lock: state.has_lock,
                    executor_runtime_stats_source: state.executor_runtime_stats_source.clone(),
                    // Every worker's CTE reads the producer the first build
                    // set up.
                    cte_storages: state.cte_storages.share(),
                    ..BuildState::default()
                };
                let Ok(worker_inner) = build_with_state(&cloned, catalog, &worker_ctx, &mut worker_state) else {
                    workers.clear();
                    break;
                };
                let mut worker_conditions = worker_conditions.clone();
                let mut worker_inner_filter = inner_filter.clone();
                tidb_planner_core_operator_physicalop::rebind_apply_worker_expressions(
                    &mut worker_conditions,
                    &columns,
                );
                tidb_planner_core_operator_physicalop::rebind_apply_worker_expressions(
                    &mut worker_inner_filter,
                    &columns,
                );
                let worker_joiner = new_joiner(
                    worker_ctx.clone(),
                    joiner_type(apply.hash_join.join_type),
                    apply.hash_join.inner_child_idx == 0,
                    &default_values,
                    worker_conditions,
                    &left_types,
                    &right_types,
                    None,
                    false,
                    JoinerChunkSizes {
                        vectorized: ctx.enable_vectorized_expression(),
                        init_chunk_size: ctx.executor_chunk_sizes().0,
                        max_chunk_size: ctx.executor_chunk_sizes().1,
                    },
                );
                workers.push(ApplyWorker::new(
                    worker_inner,
                    worker_inner_filter,
                    columns,
                    worker_joiner,
                ));
            }
            if workers.len() == apply.concurrency {
                let sink = state.apply_runtime_sink();
                let executor = Box::new(ParallelNestedLoopApplyExec::new(
                    meta(ctx, plan, plan_schema(plan)?),
                    outer,
                    outer_filter,
                    workers,
                    apply.hash_join.join_type != LogicalJoinType::Inner,
                    apply.keep_order,
                    apply.can_use_cache,
                    worker_ctx.clone(),
                    sink.clone(),
                ));
                return Ok(register_apply_stats_on_close(executor, ctx, plan, sink));
            }
        }
    }
    let executor = NestedLoopApplyExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        outer,
        inner,
        outer_filter,
        inner_filter,
        apply.outer_schema.clone(),
        joiner,
        apply.hash_join.join_type != LogicalJoinType::Inner,
        apply.can_use_cache,
        ctx.clone(),
    );
    tidb_metrics::executor::EXECUTOR_COUNTER_NESTED_LOOP_APPLY_EXEC.inc();
    let sink = state.apply_runtime_sink();
    let executor = Box::new(executor.with_runtime_sink(sink.clone()));
    Ok(register_apply_stats_on_close(executor, ctx, plan, sink))
}

/// Go `NestedLoopApplyExec.Close` / `ParallelNestedLoopApplyExec.Close`'s
/// deferred `RegisterStats(e.ID(), runtimeStats)` of a `joinRuntimeStats`
/// with the apply's concurrency and cache use.
fn register_apply_stats_on_close(
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    sink: Option<crate::apply::native::ApplyRuntimeSink>,
) -> Box<dyn Executor> {
    let Some(sink) = sink else {
        return executor;
    };
    crate::runtime_stats_groups::RegisterStatsOnClose::wrap(executor, ctx, i64::from(plan.id()), move || {
        let snapshot = (*sink.lock().unwrap_or_else(std::sync::PoisonError::into_inner)).unwrap_or_default();
        Box::new(crate::runtime_stats_groups::ApplyJoinRuntimeStats { snapshot })
    })
}

fn join_key_offsets(
    left_keys: &[Column],
    right_keys: &[Column],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Result<Vec<tidb_executor_join::merge_join_plan::MergeJoinKey>, DriverError> {
    left_keys
        .iter()
        .zip(right_keys)
        .map(|(left_key, right_key)| {
            let left = position_in_child(left_key, left_schema).ok_or_else(|| {
                DriverError::unsupported("a physical merge key is absent on the left")
            })?;
            let right = position_in_child(right_key, right_schema).ok_or_else(|| {
                DriverError::unsupported("a physical merge key is absent on the right")
            })?;
            // Go `GetCmpFunction(lhs, rhs)` compares strings under the
            // collation `CheckAndDeriveCollationFromExprs` derives from both.
            let fallback = left_key
                .ret_type
                .as_deref()
                .map_or(tidb_charset::Collation::Binary, |ty| ty.collation());
            let collation = tidb_expr::collation_derive::check_and_derive_collation_from_exprs(
                "",
                tidb_datatype::EvalType::Int,
                &[
                    tidb_expr::expression::Expression::Column(left_key.clone()),
                    tidb_expr::expression::Expression::Column(right_key.clone()),
                ],
            )
            .ok()
            .and_then(|derived| tidb_charset::Collation::from_name(&derived.collation))
            .unwrap_or(fallback);
            Ok(tidb_executor_join::merge_join_plan::MergeJoinKey {
                left,
                right,
                collation,
            })
        })
        .collect()
}

fn retained_table_id(plan: &PhysicalPlan) -> Result<i64, DriverError> {
    fn collect(plan: &PhysicalPlan, table_id: &mut Option<i64>) -> Result<(), DriverError> {
        let current = match plan {
            PhysicalPlan::TableScan(scan) => Some(scan.physical_table_id),
            PhysicalPlan::IndexScan(scan) => Some(scan.physical_table_id),
            _ => None,
        };
        if let Some(current) = current {
            match *table_id {
                Some(expected) if expected != current => {
                    return Err(DriverError::unsupported(
                        "an index-merge partial tree reads more than one table",
                    ));
                }
                None => *table_id = Some(current),
                _ => {}
            }
        }
        for child in plan.children() {
            collect(child, table_id)?;
        }
        Ok(())
    }

    let mut table_id = None;
    collect(plan, &mut table_id)?;
    table_id
        .ok_or_else(|| DriverError::unsupported("an index-merge physical tree has no table access"))
}

/// The plan's [`crate::point_get::PointOutput`], kept in its memo for the
/// table it was derived over: an execution over the same table shares it.
fn point_output(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<crate::point_get::PointOutput>, DriverError> {
    let kept = memo.read(|kept: &PointGetMemo| Arc::ptr_eq(&kept.table, table).then(|| Arc::clone(&kept.output)));
    if let Some(output) = kept.flatten() {
        return Ok(output);
    }
    Ok(Arc::clone(&compile_point_get_memo(memo, schema, table)?.output))
}

/// What a point plan's executor derives from the plan and its table, kept
/// with the (cached) plan: the output columns and their decoder, and Go's
/// `PlanCacheStmt.PointGet.Executor`.
pub(crate) struct PointGetMemo {
    table: Arc<crate::TableCommon>,
    output: Arc<crate::point_get::PointOutput>,
    /// Go `PsStmt.PointGet.Executor`: the tree a clean execution returned,
    /// taken by the next one.
    executor: std::sync::Mutex<Option<Box<dyn Executor>>>,
    /// The result's columns (Go `recordSet.Fields()`), which the plan fixes.
    columns: std::sync::OnceLock<super::record_set::ResultColumns>,
}

impl PointGetMemo {
    fn take_executor(&self) -> Option<Box<dyn Executor>> {
        self.executor.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }

    /// Keeps `executor`, closed cleanly, for the plan's next execution.
    pub(crate) fn keep_executor(&self, executor: Box<dyn Executor>) {
        *self.executor.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(executor);
    }
}

fn point_get_memo(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<PointGetMemo>, DriverError> {
    if let Some(kept) = memo.get::<PointGetMemo>() {
        if Arc::ptr_eq(&kept.table, table) {
            return Ok(kept);
        }
    }
    compile_point_get_memo(memo, schema, table)
}

/// [`point_get_memo`] of a plan's first execution over `table`.
#[inline(never)] // seldom run: kept out of its hot caller
fn compile_point_get_memo(
    memo: &tidb_planner_core_operator_physicalop::ExecMemo,
    schema: &Schema,
    table: &Arc<crate::TableCommon>,
) -> Result<Arc<PointGetMemo>, DriverError> {
    let output = Arc::new(crate::point_get::PointOutput::new(table, table_output_columns(schema, table)?));
    let kept = Arc::new(PointGetMemo {
        table: Arc::clone(table),
        output,
        executor: std::sync::Mutex::new(None),
        columns: std::sync::OnceLock::new(),
    });
    memo.set(Arc::clone(&kept));
    Ok(kept)
}

fn table_output_columns(
    schema: &Schema,
    table: &crate::TableCommon,
) -> Result<Vec<HandleOutputColumn>, DriverError> {
    schema
        .columns
        .iter()
        .map(|column| {
            if column.id == tidb_model::column::EXTRA_HANDLE_ID {
                return Ok(HandleOutputColumn::ExtraHandle);
            }
            if column.id == tidb_model::column::EXTRA_PHYS_TBL_ID {
                return Ok(HandleOutputColumn::PhysicalTableId);
            }
            if column.id == tidb_model::column::EXTRA_ROW_CHECKSUM_ID {
                return Ok(HandleOutputColumn::RowChecksum);
            }
            table
                .columns()
                .iter()
                .position(|stored| stored.read().id == column.id)
                .map(HandleOutputColumn::Stored)
                .ok_or_else(|| {
                    DriverError::unsupported(format!(
                        "retained table output column {} is absent from physical table {}",
                        column.id, table.table_id()
                    ))
                })
        })
        .collect()
}

fn point_range_values(
    range: &tidb_ranger::types::Range,
) -> Result<&[tidb_datatype::Datum], DriverError> {
    if range.low_exclude || range.high_exclude || range.low_val != range.high_val {
        return Err(DriverError::unsupported(
            "a retained point-get range is not one closed key",
        ));
    }
    Ok(&range.low_val)
}

fn point_handles(
    table: &crate::TableCommon,
    ranges: &tidb_ranger::types::Ranges,
    ctx: &crate::StmtContext,
) -> Result<Vec<tidb_table::tables::TableHandle>, DriverError> {
    ranges
        .iter()
        .map(|range| {
            let values = point_range_values(range)?;
            if !table.common_handle_offsets().is_empty() {
                if values.len() != table.common_handle_offsets().len()
                    || values.iter().any(tidb_datatype::Datum::is_null)
                {
                    return Err(DriverError::unsupported(
                        "a retained point-get range does not name one common handle",
                    ));
                }
                let encoded = tidb_codec::encode_key_in_timezone(&ctx.session_zone(), values)
                    .map_err(|_| {
                        DriverError::unsupported(
                            "a retained point-get common handle cannot be encoded",
                        )
                    })?;
                let handle = tidb_kv::CommonHandle::new(encoded).map_err(|_| {
                    DriverError::unsupported("a retained point-get common handle is invalid")
                })?;
                return Ok(tidb_table::tables::TableHandle::Common(
                    handle.encoded().to_vec(),
                ));
            }
            match values {
                [tidb_datatype::Datum::Int(value)] => Ok(tidb_table::tables::TableHandle::Int(*value)),
                [tidb_datatype::Datum::UInt(value)] => {
                    Ok(tidb_table::tables::TableHandle::Int(*value as i64))
                }
                _ => Err(DriverError::unsupported(
                    "a retained point-get range does not name one integer handle",
                )),
            }
        })
        .collect()
}

/// The casts of Go `EncodeUniqueIndexValuesForKey`: each key value in its
/// column's type. `false` is Go's `kv.ErrNotExist`: a value its column cannot
/// hold is in no index entry, as a NULL is in none.
fn cast_index_values_for_key(
    table: &crate::TableCommon,
    offsets: &[usize],
    values: &mut [tidb_datatype::Datum],
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    use tidb_datatype::{Datum, FieldTypeCode};
    for (&offset, value) in offsets.iter().zip(values) {
        let column = table.columns()[offset].read();
        let code = column.field_type.code();
        if matches!(code, FieldTypeCode::String | FieldTypeCode::VarString | FieldTypeCode::Varchar) {
            // `table.CastValue` pads a short BINARY value, which the index
            // entry's own value already is.
            continue;
        }
        let names_enum = code == FieldTypeCode::Enum
            && matches!(value, Datum::String(_) | Datum::Bytes(_) | Datum::BinaryLiteral(_));
        match tidb_table::column::cast_value_or_err(value.clone(), &column.field_type, column.name.original(), ctx) {
            Ok(cast) => *value = cast,
            Err(_) if names_enum => return Ok(false),
            Err(error) => {
                let error = error.to_mysql_error();
                if matches!(
                    error.code,
                    tidb_errno::errcode::ErrDataOutOfRange
                        | tidb_errno::errcode::ErrDataTooLong
                        | tidb_errno::errcode::WarnDataTruncated
                        | tidb_errno::errcode::ErrTruncatedWrongValue
                ) {
                    return Ok(false);
                }
                return Err(error.into());
            }
        }
    }
    Ok(true)
}

fn unique_index_point_values(
    table: &crate::TableCommon,
    index_id: i64,
    ranges: &tidb_ranger::types::Ranges,
    ctx: &crate::StmtContext,
    skip_null: bool,
    keep_order: bool,
    desc: bool,
) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
    let index = table
        .plan_indexes()
        .find(|index| index.read().id == index_id)
        .ok_or_else(|| DriverError::unsupported("physical point-get index ID is absent"))?;
    if !index.read().unique || index.has_prefix() {
        return Err(DriverError::unsupported(
            "a retained index point-get requires a non-prefix unique index",
        ));
    }
    let mut encoded_values = Vec::with_capacity(ranges.len());
    let mut seen = std::collections::HashSet::with_capacity(ranges.len());
    let mut kept_null = false;
    for range in ranges {
        let mut values = point_range_values(range)?.to_vec();
        if values.len() != index.column_offsets.len() {
            return Err(DriverError::unsupported(
                "a retained point-get key has the wrong unique-index width",
            ));
        }
        if values.iter().any(tidb_datatype::Datum::is_null)
            || !cast_index_values_for_key(table, &index.column_offsets, &mut values, ctx)?
        {
            if !skip_null && !kept_null {
                kept_null = true;
                encoded_values.push((None, vec![tidb_datatype::Datum::Null; values.len()]));
            }
            continue;
        }
        let encoded = tidb_codec::Encoder::new(table.use_new_collation())
            .encode_key_in_timezone(&ctx.session_zone(), &values)
            .map_err(|_| {
                DriverError::unsupported("a retained unique point-get key cannot be encoded")
            })?;
        if seen.insert(encoded.clone()) {
            encoded_values.push((Some(encoded), values));
        }
    }
    if keep_order {
        encoded_values.sort_by(|left, right| {
            let order = left.0.cmp(&right.0);
            if desc {
                order.reverse()
            } else {
                order
            }
        });
    }
    Ok(encoded_values
        .into_iter()
        .map(|(_, values)| values)
        .collect())
}

/// The physical table a point get reads, or `None` when Go's
/// `PrunePartitions` turns it into a TableDual.
fn point_partition_id(
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Option<i64>, DriverError> {
    let (is_table_dual, partition_idx) = point_prune_partitions(point, catalog, ctx)?;
    if is_table_dual {
        return Ok(None);
    }
    // Go `GetPhysID(tblInfo, PartitionIdx)`.
    let Some(idx) = partition_idx.and_then(|idx| usize::try_from(idx).ok()) else {
        return Ok(Some(point.table_id));
    };
    let table = catalog
        .physical_kv_table_by_id(point.table_id)
        .ok_or_else(|| DriverError::unsupported("point partition logical table is absent"))?;
    let pi = table
        .meta()
        .read()
        .get_partition_info()
        .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
    let id = pi.read().definitions.snapshot().get(idx).map(|definition| definition.id);
    id.map(Some).ok_or_else(|| DriverError::unsupported("point partition ordinal is out of range"))
}

/// Go `PointGetPlan.PrunePartitions`: `(isTableDual, PartitionIdx)`.
fn point_prune_partitions(
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(bool, Option<isize>), DriverError> {
    let Some(routing) = &point.partition else {
        return Ok((false, None));
    };
    let table = catalog
        .physical_kv_table_by_id(point.table_id)
        .ok_or_else(|| DriverError::unsupported("point partition logical table is absent"))?;
    table
        .partition()
        .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
    // Go: `_tidb_rowid` + one named partition reads that partition, or
    // nothing while the running DDL hides it (`IDsInDDLToIgnore`).
    if point.index_id.is_none() && !table.read_meta().has_clustered_index() && routing.names.len() == 1 {
        let pi = table
            .meta()
            .read()
            .get_partition_info()
            .ok_or_else(|| DriverError::unsupported("point partition metadata is absent"))?;
        let pi = pi.read();
        for (idx, definition) in pi.definitions.snapshot().iter().enumerate() {
            if definition.name.original().go_lower_eq(&routing.names[0]) {
                if pi.ids_in_ddl_to_ignore().snapshot().contains(&definition.id) {
                    return Ok((true, None));
                }
                return Ok((false, isize::try_from(idx).ok()));
            }
        }
        return Ok((false, None));
    }
    // A GLOBAL index entry names its row's partition, which the source checks
    // against the PARTITION clause; a LOCAL unique index is routed by its key
    // values, as Go's `PointGetPlan.PrunePartitions` does.
    let local_index = match point.index_id {
        Some(index_id) => {
            let index = table
                .plan_indexes()
                .find(|index| index.read().id == index_id)
                .ok_or_else(|| DriverError::unsupported("point partition index is absent"))?;
            if index.read().global {
                return Ok((false, None));
            }
            Some(index.column_offsets.clone())
        }
        None => None,
    };
    // Go `PointGetPlan.PrunePartitions` (`physical_batch_point_get.go:397-412`):
    // only rebuild non-sort-key values when at least one key column uses a
    // non-binary string collation; binary-collated values are already SQL
    // inputs. Flatten top-level CNF items (`AND(...)` from a single surviving
    // DNF arm) before calling `detach_cond_and_build_range_for_partition_in`.
    let needs_partition_rebuild = |columns: &[tidb_expr::column::Column]| {
        columns.iter().any(|column| {
            column.ret_type.as_deref().is_some_and(|ft| {
                ft.eval_type() == tidb_datatype::EvalType::String
                    && !tidb_datatype::is_bin_collation(ft.collation_name())
            })
        })
    };
    let flatten_access_conditions = |conditions: &[tidb_expr::expression::Expression]| {
        conditions
            .iter()
            .flat_map(tidb_expr::expr_util::normal_form::split_cnf_items)
            .collect::<Vec<_>>()
    };
    let route = if let Some(offsets) = local_index {
        let values = match &point.range_rebuild {
            // Original values, not collation sort keys, are the partition
            // expression's inputs.
            Some(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Index(rebuild))
                if needs_partition_rebuild(&rebuild.index_columns) =>
            {
                let access_conditions = flatten_access_conditions(&rebuild.access_conditions);
                let result =
                    tidb_ranger::detacher::detach_cond_and_build_range_for_partition_in(
                        &access_conditions,
                        &rebuild.index_columns,
                        &rebuild.index_column_lengths,
                        0,
                        &tidb_ranger::points::StatementRangerEvaluator(ctx),
                        ctx.ranger_options(),
                    )
                    .map_err(|error| {
                        DriverError::unsupported(format!("point partition range: {error:?}"))
                    })?;
                let [range] = result.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must rebuild one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
            _ => {
                let [range] = point.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must retain one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
        };
        if values.len() != offsets.len() {
            return Err(DriverError::unsupported(
                "partition point key width is invalid",
            ));
        }
        let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (&offset, value) in offsets.iter().zip(values) {
            row[offset] = value;
        }
        table.row_partition_route(&row, ctx).map_err(tidb_driver_error::ExecError::from)?
    } else if table.common_handle_offsets().is_empty() {
        let handles = point_handles(&table, &point.ranges, ctx)?;
        if handles.len() != 1 {
            return Err(DriverError::unsupported(
                "partition point must retain one handle",
            ));
        }
        table.handle_partition_routes(&handles, &ctx.session_zone(), ctx).map_err(tidb_driver_error::ExecError::from)?[0]
    } else {
        // Go PointGetPlan.PrunePartitions rebuilds original values only when a
        // key column uses a non-binary collation (whose range values are sort
        // keys rather than SQL partition expression inputs).
        let values = match &point.range_rebuild {
            Some(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Table(rebuild))
                if needs_partition_rebuild(&rebuild.common_handle_columns) =>
            {
                let access_conditions = flatten_access_conditions(&rebuild.access_conditions);
                let result = tidb_ranger::detacher::detach_cond_and_build_range_for_partition_in(
                    &access_conditions,
                    &rebuild.common_handle_columns,
                    &rebuild.common_handle_lengths,
                    0,
                    &tidb_ranger::points::StatementRangerEvaluator(ctx),
                    ctx.ranger_options(),
                )
                .map_err(|error| DriverError::unsupported(format!("point partition range: {error:?}")))?;
                let [range] = result.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must rebuild one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
            _ => {
                let [range] = point.ranges.as_slice() else {
                    return Err(DriverError::unsupported(
                        "partition point must retain one key",
                    ));
                };
                point_range_values(range)?.to_vec()
            }
        };
        if values.len() != table.common_handle_offsets().len() {
            return Err(DriverError::unsupported(
                "partition point key width is invalid",
            ));
        }
        let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
        for (&offset, value) in table.common_handle_offsets().iter().zip(values) {
            row[offset] = value;
        }
        table.row_partition_route(&row, ctx).map_err(tidb_driver_error::ExecError::from)?
    };
    // Go: no partition, or one outside the PARTITION clause, is a
    // TableDual with `PartitionIdx` -1.
    Ok(match route.and_then(|(ordinal, _)| {
        (routing.names.is_empty()
            || routing
                .names
                .iter()
                .any(|name| {
                    table.read_meta().get_partition_info().is_some_and(|pi| {
                        pi.read()
                            .definitions
                            .get(ordinal)
                            .name
                            .original()
                            .go_lower_eq(name)
                    })
                }))
        .then_some(ordinal)
    }) {
        Some(ordinal) => (false, isize::try_from(ordinal).ok()),
        None => (true, Some(-1)),
    })
}

/// The routing half of Go `BatchPointGetPlan.PrunePartitionsAndValues`: the
/// partition each range's key reads (`None`: it has none), or `None` for a
/// batch that is not routed: an ordinary table, one partition of a statically
/// pruned read, or a global index, whose entries name their rows' partitions.
fn batch_partition_routes(
    batch: &BatchPointGetPlan,
    table: &crate::TableCommon,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Option<i64>>>, DriverError> {
    if table.partition().is_none() || table.read_meta().id != batch.table_id {
        return Ok(None);
    }
    let offsets = match batch.index_id {
        Some(index_id) => {
            let index = table
                .plan_indexes()
                .find(|index| index.read().id == index_id)
                .ok_or_else(|| DriverError::unsupported("batch point partition index is absent"))?;
            if index.read().global {
                return Ok(None);
            }
            index.column_offsets.as_slice()
        }
        None if table.common_handle_offsets().is_empty() => {
            // An integer handle routes as the handle column's value.
            let handles = point_handles(table, &batch.ranges, ctx)?;
            let routes = table
                .handle_partition_routes(&handles, &ctx.session_zone(), ctx)
                .map_err(tidb_driver_error::ExecError::from)?;
            return Ok(Some(routes.into_iter().map(|route| route.map(|(_, id)| id)).collect()));
        }
        None => table.common_handle_offsets(),
    };
    // Go `getPartitionIdxs`.
    batch
        .ranges
        .iter()
        .map(|range| {
            let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
            for (&offset, value) in offsets.iter().zip(point_range_values(range)?) {
                row[offset] = value.clone();
            }
            // "Skip on any error, like: No matching partition, overflow etc."
            Ok(table.row_partition_route(&row, ctx).ok().flatten().map(|(_, id)| id))
        })
        .collect::<Result<Vec<_>, DriverError>>()
        .map(Some)
}

/// Go `BatchPointGetPlan.PrunePartitionsAndValues`: keeps the keys that have
/// a partition beside the partitions they read. When none has one the keys
/// stay and the partitions are empty (Go's TableDual answer).
fn prune_batch_partitions(
    batch: &mut BatchPointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    let table = catalog
        .physical_kv_table_ref_by_id(batch.table_id)
        .ok_or_else(|| DriverError::unsupported("physical batch-point table ID is absent"))?;
    if table.partition().is_none() {
        return Ok(());
    }
    let table = table_with_plan_index(table, batch.index_id, ctx)?;
    let Some(routes) = batch_partition_routes(batch, &table, ctx)? else {
        batch.partition_ids = None;
        return Ok(());
    };
    let ids: Vec<i64> = routes.iter().flatten().copied().collect();
    if !ids.is_empty() && ids.len() != routes.len() {
        let mut routes = routes.iter();
        batch.ranges.retain(|_| routes.next().is_some_and(Option::is_some));
    }
    batch.partition_ids = Some(ids);
    Ok(())
}

/// Go `matchPartitionNames`' id set: the physical ids the PARTITION clause
/// names, or `None` when it names none.
fn partition_ids_named(table: &tidb_table::tables::TableCommon, names: &[String]) -> Option<Vec<i64>> {
    if names.is_empty() {
        return None;
    }
    let pi = table.read_meta().get_partition_info()?;
    let definitions = pi.read().definitions.snapshot();
    Some(
        definitions
            .iter()
            .filter(|definition| {
                names.iter().any(|name| definition.name.original().go_lower_eq(name))
            })
            .map(|definition| definition.id)
            .collect(),
    )
}

/// Go `PhysicalLock`'s executor (`SelectLockExec`) around an already built
/// `child`: a locking read inside a transaction locks every row it returns.
/// The lock is a no-op outside one, and a shared lock stays one unless the
/// session promotes it.
fn select_lock_executor(
    lock: &tidb_planner_core_operator_physicalop::PhysicalLock,
    child: Box<dyn Executor>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let Some(selected) = ctx.selected_lock_keys() else {
        return Ok(child);
    };
    use tidb_planner_core_operator_logicalop::SelectLockType;
    use tidb_kv::transaction::LockWaitTime;
    // Go `SelectLockExec.Next`: `if !logicalop.IsSupportedSelectLockType(e.Lock.LockType)`
    // it returns the child's rows and locks nothing (SKIP LOCKED).
    if !tidb_planner_core_operator_logicalop::lock::is_supported_select_lock_type(lock.lock.lock_type) {
        return Ok(child);
    }
    if matches!(
        lock.lock.lock_type,
        SelectLockType::ForShare | SelectLockType::ForShareNoWait
    ) && !selected.shared_lock_promotion()
    {
        return Ok(child);
    }
    let wait = match lock.lock.lock_type {
        SelectLockType::ForUpdateNoWait | SelectLockType::ForShareNoWait => {
            LockWaitTime::NoWait
        }
        SelectLockType::ForUpdateWaitN => {
            LockWaitTime::Timeout(std::time::Duration::from_secs(lock.lock.wait_sec))
        }
        _ => selected.default_wait(),
    };
    let mut expressions: Vec<SelectedRecordKey> = Vec::new();
    // Go `buildSelectLock` removes the temporary tables from `tblID2Handle`;
    // `SelectLockExec.Next` locks through the statement's transaction.
    let mut locked_table_ids = Vec::new();
    // The statement's snapshot, reached through any non-temporary table.
    let mut lock_store = None;
    for (table_id, handle_cols) in &lock.tbl_id2_handle {
        let (table, single_partition) = locked_table(catalog, *table_id).ok_or_else(|| {
            DriverError::unsupported("SelectLock table ID is absent from the catalog")
        })?;
        if table.is_temporary() {
            continue;
        }
        locked_table_ids.push(*table_id);
        lock_store.get_or_insert_with(|| crate::statement_store(ctx));
        let partition_offset = lock
            .tbl_id2_phys_tbl_id_col
            .get(table_id)
            .and_then(|column| usize::try_from(child.schema().column_index(column)).ok());
        let needs_partition_id = table.partition().is_some() && !single_partition;
        let table_id = *table_id;
        // Go `SelectLockExec.Next`: each handle of the table is built from
        // the row (`col.BuildHandle`) and locked under the row's partition,
        // skipping a partition id of 0 (a left join's NULL side). When
        // `buildSelection` folded an always-false predicate into `TableDual`
        // before `buildSelectLock`, no `DataSource` existed to attach
        // `_tidb_tid`, and zero rows reach this closure.
        for col in handle_cols {
            let col = col.clone();
            let context = ctx.clone();
            expressions.push(Box::new(move |row| {
                let handle = col
                    .build_handle(&context.session_zone(), row)
                    .map_err(|error| crate::ExecError::internal(format!("{error:?}")))?;
                let mut phys_tbl_id = table_id;
                if let Some(phys_tbl_col_idx) = partition_offset {
                    phys_tbl_id = row.get_int64(phys_tbl_col_idx);
                    if phys_tbl_id == 0 {
                        // select * from t1 left join t2 on t1.c = t2.c for update
                        // The join right side might be added NULL in left join
                        // In that case, physTblID is 0, so skip adding the lock.
                        return Ok(None);
                    }
                } else if needs_partition_id {
                    return Err(crate::ExecError::internal(
                        "SelectLock requires its physical partition ID",
                    ));
                }
                Ok(Some(tidb_tablecodec::table_key::encode_row_key(phys_tbl_id, &handle.encoded())))
            }));
        }
    }
    let locker = selected
        .lock_in_execution()
        .then(|| {
            lock_store.map(|store| {
                crate::select_lock::StatementLocker::new(
                    store,
                    locked_table_ids,
                    ctx.clone(),
                    selected.lock_state(),
                )
            })
        })
        .flatten();
    let mut executor = SelectLockExec::new(child, expressions, selected).with_wait(wait);
    if let Some(locker) = locker {
        executor = executor.with_locker(locker);
    }
    Ok(Box::new(executor) as Box<dyn Executor>)
}

/// The table a lock's `TblID2Handle` key names (Go `is.TableByID`), and
/// whether the key is one partition's physical ID: a static-pruned read
/// names its partition, whose row keys are that partition's and whose rows
/// carry no partition-ID column.
fn locked_table(catalog: &SessionExtendedInfoSchema, table_id: i64) -> Option<(&tidb_table::tables::TableCommon, bool)> {
    if let Some(table) = catalog.kv_table_by_id(table_id) {
        return Some((table, false));
    }
    let (database, name) = catalog.find_table_by_partition_id(table_id)?;
    match catalog.get_in(&database, &name) {
        Some(super::TableEntry::Kv(table)) => Some((&**table, true)),
        _ => None,
    }
}

/// Go's `PointGetExecutor` / `BatchPointGetExec` with `lock` set: a locking
/// SELECT inside a transaction locks the row each point read returns. The
/// read is built over a schema that also carries the record handle (and the
/// partition id of a partitioned table), `SelectLockExec` takes the locks
/// from those columns, and a projection restores the plan's own columns.
fn with_select_lock(
    plan: &PhysicalPlan,
    select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    table_id: i64,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    build: impl FnOnce(&PhysicalPlan) -> Result<Box<dyn Executor>, DriverError>,
) -> Result<Box<dyn Executor>, DriverError> {
    use tidb_datatype::{FieldType, FieldTypeCode};
    let Some((lock_type, wait_sec)) = select_lock else {
        return build(plan);
    };
    if ctx.selected_lock_keys().is_none() {
        return build(plan);
    }
    let (table, single_partition) = locked_table(catalog, table_id).ok_or_else(|| {
        DriverError::unsupported("a locking point read's table ID is absent from the catalog")
    })?;
    let schema = plan_schema(plan)?;
    let mut widened = Schema::clone(&schema);
    let mut next_unique_id = i64::MAX;
    let mut synthetic = |id: i64, field_type: FieldType| {
        let mut column = Column::new(next_unique_id, field_type);
        next_unique_id -= 1;
        column.id = id;
        column
    };
    let mut handle_columns = Vec::new();
    if table.common_handle_offsets().is_empty() {
        handle_columns.push(synthetic(
            tidb_model::column::EXTRA_HANDLE_ID,
            FieldType::new(FieldTypeCode::LongLong),
        ));
    } else {
        for offset in table.common_handle_offsets() {
            let stored = table.columns().get(*offset).ok_or_else(|| {
                DriverError::unsupported("a common handle column is outside its table")
            })?;
            handle_columns.push(synthetic(stored.read().id, stored.read().field_type.clone()));
        }
    }
    let phys_column = (table.partition().is_some() && !single_partition).then(|| {
        synthetic(
            tidb_model::column::EXTRA_PHYS_TBL_ID,
            FieldType::new(FieldTypeCode::LongLong),
        )
    });
    widened.columns.extend(handle_columns.iter().cloned());
    widened.columns.extend(phys_column.iter().cloned());
    let mut widened_plan = plan.clone();
    widened_plan
        .base_mut()
        .base
        .set_schema(Some(widened.clone()));
    let child = build(&widened_plan)?;
    // Go's lock reads the handle by its resolved index (`ResolveIndices`).
    let handle_cols = if table.common_handle_offsets().is_empty() {
        tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
            col: handle_columns[0].clone(),
        })
    } else {
        let tbl_info = table.meta().clone();
        let idx_info = tidb_table::tables::scan_from_infos::find_primary_index(&tbl_info.read())
            .ok_or_else(|| DriverError::unsupported("a common handle table has no primary index"))?;
        tidb_planner_util::handle_cols::HandleCols::Common(tidb_planner_util::handle_cols::CommonHandleCols {
            tbl_info,
            idx_info,
            columns: handle_columns,
        })
    }
    .resolve_indices(&widened)
    .map_err(DriverError::unsupported)?;
    let lock = tidb_planner_core_operator_physicalop::PhysicalLock {
        base: tidb_planner_core_operator_physicalop::BasePhysicalPlan::default(),
        lock: tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type, wait_sec, tables: Vec::new() },
        tbl_id2_handle: std::collections::BTreeMap::from([(table_id, vec![handle_cols])]),
        tbl_id2_phys_tbl_id_col: phys_column
            .into_iter()
            .map(|column| (table_id, column))
            .collect(),
    };
    let locked = select_lock_executor(&lock, child, catalog, ctx)?;
    let expressions = resolve_expressions(
        &schema
            .columns
            .iter()
            .cloned()
            .map(Expression::Column)
            .collect::<Vec<_>>(),
        locked.schema(),
    )?;
    // Id 0 keeps the wrapper out of the runtime statistics: they belong to
    // the point read the plan names.
    let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
    let restored = ExecutorMeta::new_shared(schema, 0, init_cap, max_chunk_size);
    Ok(Box::new(ProjectionExec::new(restored, expressions, locked, ctx.clone())))
}

/// Go `PointGetExecutor.lock` / `BatchPointGetExec.lock`: the wait a locking
/// point plan locks its record keys with inside `Next`, before reading them.
/// `None` outside a pessimistic transaction's statement (which has no
/// selected-lock owner) and for a plan that does not lock. A locking
/// SELECT's own `NOWAIT` / `WAIT n` choose the wait. A temporary table's
/// keys are never locked: its rows are this session's alone, and a local
/// one's are not in the store at all.
fn point_lock(
    table: &tidb_table::tables::TableCommon,
    lock: bool,
    select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    ctx: &crate::StmtContext,
) -> Option<crate::access_path::PointLock> {
    use tidb_planner_core_operator_logicalop::SelectLockType;
    use tidb_kv::transaction::LockWaitTime;
    if !lock || table.is_temporary() {
        return None;
    }
    let selected = ctx.selected_lock_keys()?;
    let select_wait = match select_lock {
        None => None,
        Some((SelectLockType::ForUpdate, _)) => None,
        Some((SelectLockType::ForUpdateNoWait, _)) => Some(LockWaitTime::NoWait),
        Some((SelectLockType::ForUpdateWaitN, wait_sec)) => Some(LockWaitTime::Timeout(
            std::time::Duration::from_secs(wait_sec),
        )),
        // Shared locks are taken by the statement's lock step, when at all.
        Some(_) => return None,
    };
    Some(crate::access_path::PointLock {
        wait: select_wait.unwrap_or(selected.default_wait()),
        read_committed: selected.read_committed(),
        lock_state: selected.lock_state(),
        temporary_tables: std::sync::Arc::clone(ctx.txn_temporary_tables()),
        kv_context: ctx.statement_kv_context(),
    })
}

/// Go `buildPointGet` / `buildBatchPointGet`: a cached table read inside
/// its lease reads through `cacheTableSnapshot`.
fn point_store(
    table: &tidb_table::tables::TableCommon,
    ctx: &crate::StmtContext,
) -> std::sync::Arc<dyn tidb_kv::storage::TableStorage> {
    let store = crate::statement_store(ctx);
    match cached_table_data(table, ctx, false) {
        Some(cache) => store.with_cache_table_snapshot(cache).map_or(store, std::sync::Arc::from),
        None => store,
    }
}

/// Go `prefetchPointPlanKeys`' `handlePlan`: the unique-index keys and row
/// keys a point plan reads, after its partition pruning (nothing for a plan
/// whose key matches no partition).
pub(super) fn point_plan_prefetch_keys(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Vec<Vec<u8>>, Vec<Vec<u8>>), DriverError> {
    let key_error = |error| DriverError::unsupported(format!("unique index key encoding failed: {error:?}"));
    let row_key = |physical_id: i64, handle: &TableHandle| {
        let handle = match handle {
            TableHandle::Int(value) => tidb_tablecodec::table_key::RecordHandle::Int(*value),
            TableHandle::Common(bytes) => tidb_tablecodec::table_key::RecordHandle::Common(bytes.clone()),
        };
        tidb_tablecodec::table_key::encode_row_key_with_handle(physical_id, &handle)
    };
    let mut idx_keys = Vec::new();
    let mut row_keys = Vec::new();
    match plan {
        PhysicalPlan::PointGet(point) => {
            let Some(physical_id) = point_partition_id(point, catalog, ctx)? else {
                return Ok((idx_keys, row_keys));
            };
            let table = catalog
                .physical_kv_table_ref_by_id(physical_id)
                .ok_or_else(|| DriverError::unsupported("physical point-get table ID is absent"))?;
            let table = table_with_plan_index(table, point.index_id, ctx)?;
            if let Some(index_id) = point.index_id {
                for values in unique_index_point_values(&table, index_id, &point.ranges, ctx, false, false, false)? {
                    let keys = table
                        .encode_unique_index_key(index_id, &values, &ctx.session_zone())
                        .map_err(key_error)?;
                    idx_keys.extend(keys.iter().map(|key| key.as_bytes().to_vec()));
                }
            } else {
                for handle in point_handles(&table, &point.ranges, ctx)? {
                    row_keys.push(row_key(physical_id, &handle));
                }
            }
        }
        PhysicalPlan::BatchPointGet(batch) => {
            let table = catalog
                .physical_kv_table_ref_by_id(batch.table_id)
                .ok_or_else(|| DriverError::unsupported("physical batch-point table ID is absent"))?;
            let table = table_with_plan_index(table, batch.index_id, ctx)?;
            if let Some(index_id) = batch.index_id {
                let values = unique_index_point_values(&table, index_id, &batch.ranges, ctx, true, false, false)?;
                let keys = table
                    .unique_batch_index_keys(index_id, &values, &ctx.session_zone(), Some(ctx))
                    .map_err(key_error)?;
                idx_keys.extend(keys.into_iter().flatten().map(|(key, _)| key.as_bytes().to_vec()));
            } else {
                let handles = point_handles(&table, &batch.ranges, ctx)?;
                let routes = batch_partition_routes(batch, &table, ctx)?;
                for (i, handle) in handles.iter().enumerate() {
                    if let Some(physical_id) = routes.as_ref().map_or(Some(batch.table_id), |routes| routes[i]) {
                        row_keys.push(row_key(physical_id, handle));
                    }
                }
            }
        }
        _ => {}
    }
    Ok((idx_keys, row_keys))
}

/// The context a point read decodes its rows under. An error of a virtual
/// generated column names the columns `schema.table.column`, as Go's
/// `ColumnInfos2ColumnsAndNames` names them; a table without one reads no name.
fn point_row_decode_context(
    table: &crate::TableCommon,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> RowDecodeContext {
    let decode = RowDecodeContext::for_query(ctx);
    if table.columns().iter().any(|column| column.generated.as_ref().is_some_and(|generated| !generated.stored)) {
        if let Some((database, name)) = catalog.table_names_by_id(table.meta().read().id) {
            return decode.with_qualifier(&database, &name);
        }
    }
    decode
}

fn build_point_get(
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Result<Box<dyn Executor>, DriverError> {
    let Some(physical_id) = point_partition_id(point, catalog, ctx)? else {
        return Ok(Box::new(TableDualExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            0,
        )));
    };
    let table = catalog
        .physical_kv_table_ref_by_id(physical_id)
        .ok_or_else(|| DriverError::unsupported("physical point-get table ID is absent"))?;
    let table = table_with_plan_index(table, point.index_id, ctx)?.into_owned();
    let snapshot_stats =
        configure_point_snapshot_read(ctx, plan.point_avg_row_size(true), snapshot_stats);
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("point get replica option fail");
        }
    }
    let schema = plan_schema(plan)?;
    // Go `buildPointGet` / `buildBatchPointGet`: a cached table cannot
    // return the commit timestamp.
    if table.cache_status() == tidb_model::TableCacheStatusType::ENABLE {
        validate_cached_table_schema(&schema)?;
    }
    let output = point_output(&point.exec_memo, &schema, &table)?;
    let executor_meta = ExecutorMeta::new_shared(schema, i64::from(plan.base().base.id()), 1, 1)
        .with_alloc_pool(ctx.chunk_allocator());
    if let Some(index_id) = point.index_id {
        let index_values =
            unique_index_point_values(&table, index_id, &point.ranges, ctx, false, false, false)?;
        if index_values.len() != 1 {
            return Err(DriverError::unsupported(
                "a physical unique-index PointGet does not retain exactly one key",
            ));
        }
        let allowed = point
            .partition
            .as_ref()
            .and_then(|partition| partition_ids_named(&table, &partition.names));
        let child = Box::new(
            PointGetExecutor::new_by_unique_index(
                executor_meta,
                std::sync::Arc::clone(&table),
                point_store(&table, ctx),
                index_id,
                index_values.into_iter().next().expect("checked one key"),
                output.clone(),
                point_row_decode_context(&table, catalog, ctx),
            )
            .with_partition_names(allowed)
            .with_lock(point_lock(&table, point.lock, point.select_lock, ctx))
            .with_masking(point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())))
            .with_consistency_report((!ctx.weak_consistency()).then(|| crate::admin_check::ReportContext::of(ctx))),
        );
        return Ok(wrap_point_index_usage(
            child,
            table,
            catalog,
            ctx,
            Some(index_id),
            PointCommand::Get,
            snapshot_stats,
        ));
    }
    let handles = point_handles(&table, &point.ranges, ctx)?;
    if handles.len() != 1 {
        return Err(DriverError::unsupported(
            "a physical PointGet does not retain exactly one key",
        ));
    }
    let child = Box::new(
        PointGetExecutor::new_by_handle(
            executor_meta,
            std::sync::Arc::clone(&table),
            point_store(&table, ctx),
            handles.into_iter().next().expect("checked one handle"),
            output.clone(),
            point_row_decode_context(&table, catalog, ctx),
        )
        .with_lock(point_lock(&table, point.lock, point.select_lock, ctx))
            .with_masking(point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone()))),
    );
    Ok(wrap_point_index_usage(
        child,
        table,
        catalog,
        ctx,
        None,
        PointCommand::Get,
        snapshot_stats,
    ))
}

fn build_batch_point_get(
    plan: &PhysicalPlan,
    batch: &BatchPointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Result<Box<dyn Executor>, DriverError> {
    if batch.partition_ids.as_ref().is_some_and(Vec::is_empty) {
        return Ok(Box::new(TableDualExec::new(
            meta(ctx, plan, plan_schema(plan)?),
            0,
        )));
    }
    let table = catalog
        .physical_kv_table_ref_by_id(batch.table_id)
        .ok_or_else(|| DriverError::unsupported("physical batch-point table ID is absent"))?;
    let table = table_with_plan_index(table, batch.index_id, ctx)?.into_owned();
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertBatchPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("batch point get replica option fail");
        }
    }
    let snapshot_stats =
        configure_point_snapshot_read(ctx, plan.point_avg_row_size(true), snapshot_stats);
    let schema = plan_schema(plan)?;
    // Go `buildPointGet` / `buildBatchPointGet`: a cached table cannot
    // return the commit timestamp.
    if table.cache_status() == tidb_model::TableCacheStatusType::ENABLE {
        validate_cached_table_schema(&schema)?;
    }
    let output = point_output(&batch.exec_memo, &schema, &table)?;
    // Go buildBatchPointGet sizes both capacities to the retained access keys.
    let capacity = batch.ranges.len();
    let executor_meta =
        ExecutorMeta::new_shared(schema, i64::from(plan.base().base.id()), capacity, capacity)
            .with_alloc_pool(ctx.chunk_allocator());
    if let Some(index_id) = batch.index_id {
        let index_values = unique_index_point_values(
            &table,
            index_id,
            &batch.ranges,
            ctx,
            true,
            batch.keep_order,
            batch.desc,
        )?;
        let allowed = partition_ids_named(&table, &batch.partition_names);
        let child = Box::new(
            BatchPointGetExec::new_by_unique_index(
                executor_meta,
                std::sync::Arc::clone(&table),
                point_store(&table, ctx),
                index_id,
                index_values,
                output,
                point_row_decode_context(&table, catalog, ctx),
            )
            .with_partition_names(allowed)
            .with_lock(point_lock(&table, batch.lock, batch.select_lock, ctx))
            .with_masking(batch.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())))
            .with_consistency_report((!ctx.weak_consistency()).then(|| crate::admin_check::ReportContext::of(ctx))),
        );
        return Ok(wrap_point_index_usage(
            child,
            table,
            catalog,
            ctx,
            Some(index_id),
            PointCommand::BatchGet,
            snapshot_stats,
        ));
    }
    let mut handles = point_handles(&table, &batch.ranges, ctx)?;
    let routes = if let Some(ids) = &batch.partition_ids {
        if ids.len() != handles.len() {
            return Err(DriverError::unsupported(
                "batch point partition routes lost alignment",
            ));
        }
        Some(
            handles
                .iter()
                .cloned()
                .zip(ids.iter().copied())
                .collect::<std::collections::HashMap<_, _>>(),
        )
    } else {
        None
    };
    let mut seen = std::collections::HashSet::with_capacity(handles.len());
    handles.retain(|handle| seen.insert(handle.clone()));
    if batch.keep_order {
        let unsigned_pk_is_handle = table
            .pk_handle_offset()
            .and_then(|offset| table.columns().get(offset))
            .is_some_and(|column| column.read().field_type.is_unsigned());
        sort_handles_for_keep_order(&mut handles, batch.desc, unsigned_pk_is_handle);
    }
    let partition_ids = routes.map(|routes| handles.iter().map(|handle| routes[handle]).collect());
    let child = Box::new(
        BatchPointGetExec::new_by_handles(
            executor_meta,
            std::sync::Arc::clone(&table),
            point_store(&table, ctx),
            handles,
            output,
            point_row_decode_context(&table, catalog, ctx),
        )
        .with_partition_ids(partition_ids)
        .with_lock(point_lock(&table, batch.lock, batch.select_lock, ctx))
            .with_masking(batch.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone()))),
    );
    Ok(wrap_point_index_usage(
        child,
        table,
        catalog,
        ctx,
        None,
        PointCommand::BatchGet,
        snapshot_stats,
    ))
}

/// Go `snapshot.SetOption(kv.CollectRuntimeStats, snapshotStats)` beside the
/// point reader's other snapshot options; the reader clears it when it
/// closes.
fn configure_point_snapshot_read(
    ctx: &crate::StmtContext,
    avg_row_bytes: f64,
    snapshot_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Option<tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats> {
    let mut options = ctx.snapshot_read_options(avg_row_bytes);
    options.runtime_stats = snapshot_stats.clone().map(tidb_kv::SnapshotRuntimeStatsHandle);
    ctx.txn_store_ref().expect("a statement runs over its session's transaction store").set_snapshot_read_options(options);
    snapshot_stats.map(|stats| tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats {
        stats,
        sql_cpu_usages: ctx.sql_cpu_usages().cloned(),
    })
}

fn wrap_point_index_usage(
    child: Box<dyn Executor>,
    table: std::sync::Arc<tidb_table::tables::TableCommon>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    index_id: Option<i64>,
    command: PointCommand,
    snapshot_stats: Option<tidb_executor_internal_exec::index_usage_reporter::PointSnapshotStats>,
) -> Box<dyn Executor> {
    // Go `buildIndexUsageReporter(p, false)` for a PointGet loads nothing,
    // so its read counts against `math.MaxInt32` rows; a BatchPointGet's
    // `LoadTableStats` loads the logical table's, whatever partitions it reads.
    let stats = match command {
        PointCommand::Get => None,
        PointCommand::BatchGet => crate::access_cost::load_table_stats(ctx, catalog, table.table_id()),
    };
    let store = crate::statement_store(ctx);
    Box::new(PointIndexUsageExec::new(
        child,
        table,
        store,
        stats,
        ctx.index_usage_collector().cloned(),
        index_id,
        command,
        snapshot_stats,
    ))
}

/// Go `startPartialIndexWorker`'s worker over `partial`, whose index scan
/// is `scan`: `buildIndexReq`, `buildPartialWorkerKVRanges` and
/// `getRetTpsForIndexScan`.
#[allow(clippy::too_many_arguments)]
fn build_partial_index_worker(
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
fn build_partial_table_worker(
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
        .collect::<Result<Vec<_>, _>>()?;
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

#[inline(never)] // seldom run: kept out of its hot caller
fn build_index_merge_reader(
    plan: &PhysicalPlan,
    reader: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let first = reader.partial_plans_raw.first().ok_or_else(|| {
        DriverError::unsupported("a physical index-merge reader has no partial plan")
    })?;
    let table_id = retained_table_id(first)?;
    for partial in &reader.partial_plans_raw[1..] {
        if retained_table_id(partial)? != table_id {
            return Err(DriverError::unsupported(
                "physical index-merge partial plans read different tables",
            ));
        }
    }
    let table_plan = reader.table_plan.as_deref().ok_or_else(|| {
        DriverError::unsupported("a physical index-merge reader has no final table plan")
    })?;
    if retained_table_id(table_plan)? != table_id {
        return Err(DriverError::unsupported(
            "a physical index-merge final table plan reads a different table",
        ));
    }
    let table = catalog.physical_kv_table_by_id(table_id).ok_or_else(|| {
        DriverError::unsupported("physical index-merge table ID is absent from the catalog")
    })?;
    let physical_ids = table.record_physical_ids();
    // Go starts one worker goroutine per partial in plan order, all racing to
    // push handle tasks into one fetch channel. The lighter index requests
    // consistently complete first, so go's ARRIVAL order -- the union's
    // emission order -- is the index partials first, then the table partials,
    // whatever the DNF order the plans carry (go itself flips under load;
    // that residual race is nondeterministic there). This port is
    // deterministic, so it drains in go's modal order: build every source,
    // then let the index-partial sources overtake the table ones while
    // keeping their relative order inside each wave.
    let mut built: Vec<(bool, Box<dyn PartialHandleSource>)> = Vec::new();
    // The partial plan root of each built source whose basic stats the
    // reader records, in `built` order: an executor-built partial records
    // its own through the operator wrapper.
    let mut built_ids: Vec<Option<i64>> = Vec::new();
    let client = crate::statement_store(ctx)
        .client()
        .ok_or_else(|| DriverError::unsupported("the store has no coprocessor client"))?;
    let table_info = table.read_meta();
    // Go `v.HandleCols`.
    let handle_cols = reader
        .handle_cols
        .clone()
        .ok_or_else(|| DriverError::unsupported("an index merge's table scan has no handle columns"))?;
    for partial in &reader.partial_plans_raw {
        let selected = index_merge_partition_indexes(partial, &table)?;
        if let Some(scan) = embedded_index_scan(partial) {
            let worker = build_partial_index_worker(
                plan,
                partial,
                scan,
                &table,
                &table_info,
                &selected,
                &physical_ids,
                handle_cols.clone(),
                Arc::clone(&client),
                catalog,
                ctx,
            )?;
            built_ids.push(Some(i64::from(partial.id())));
            built.push((matches!(partial, PhysicalPlan::IndexScan(_)) && reader.by_items.is_empty(), Box::new(worker)));
            continue;
        }
        let scan = embedded_table_scan(partial)
            .ok_or_else(|| DriverError::unsupported("an index-merge partial has no scan"))?;
        let worker = build_partial_table_worker(
            plan,
            partial,
            scan,
            reader,
            &table,
            &table_info,
            &selected,
            &physical_ids,
            handle_cols.clone(),
            catalog,
            ctx,
        )?;
        built_ids.push(Some(i64::from(partial.id())));
        built.push((false, Box::new(worker)));
    }
    // The drain order: index partials first, as below.
    let partial_plan_ids: Vec<Option<i64>> = built
        .iter()
        .zip(&built_ids)
        .filter(|((index_first, _), _)| *index_first)
        .chain(
            built
                .iter()
                .zip(&built_ids)
                .filter(|((index_first, _), _)| !*index_first),
        )
        .map(|(_, id)| *id)
        .collect();
    let (index_first, rest): (Vec<_>, Vec<_>) =
        built.into_iter().partition(|(index_first, _)| *index_first);
    let mut partials: Vec<Box<dyn PartialHandleSource>> =
        index_first.into_iter().map(|(_, source)| source).collect();
    partials.extend(rest.into_iter().map(|(_, source)| source));

    let schema = plan_schema(plan)?;
    let mut table_scan = table_plan;
    while !matches!(table_scan, PhysicalPlan::TableScan(_)) {
        table_scan = only_child(table_scan)?;
    }
    let by_items = reader
        .by_items
        .iter()
        .map(|item| MergeByItem {
            collation: tidb_expr::collation_derive::collation_of_node(&item.expr),
            desc: item.desc,
        })
        .collect();
    let mut executor = IndexMergeReaderExecutor::new(
        meta(ctx, plan, schema.clone()),
        (*table).clone(),
        RowDecodeContext::for_query(ctx),
        partials,
        reader.is_intersection_type,
    )
    .with_batch_size(ctx.index_lookup_size())
    .with_by_items(by_items)
    .with_table_workers(ctx.index_lookup_concurrency());
    // Go `IndexMergeReaderExecutor`'s `stats` (`Concurrency:
    // IndexLookupConcurrency`) and its partial and table readers' basic stats.
    if let Some(runtime_source) = ctx.executor_runtime_stats_source().filter(|_| !state.untraced) {
        executor = executor.with_runtime_stats(Some(
            crate::index_lookup_stats::IndexMergeStatsHandle {
                stats: Arc::new(crate::index_lookup_stats::IndexMergeRuntimeStat::new(
                    ctx.index_lookup_concurrency(),
                )),
                partial_basic: partial_plan_ids
                    .iter()
                    .map(|id| id.and_then(|id| runtime_source.basic_runtime_stats(id)))
                    .collect(),
                source: Arc::clone(runtime_source),
                table_root_plan_id: i64::from(table_plan.id()),
                plan_id: i64::from(plan.id()),
            },
        ));
    }
    if let Some(limit) = reader.pushed_limit {
        executor = executor.with_pushed_limit(ExecutorPushedDownLimit {
            offset: limit.offset,
            count: limit.count,
        });
    }
    // Go `buildFinalTableReader`.
    if let PhysicalPlan::TableScan(ts) = table_scan {
        let table_info = table.read_meta();
        let keep_order = if reader.keep_order {
            // Go `v.HandleCols`, resolved over the reader's schema.
            let handle_cols = reader
                .handle_cols
                .clone()
                .ok_or_else(|| DriverError::unsupported("an index merge's table scan has no handle columns"))?;
            let phys_tbl_id_idx =
                schema.columns.iter().position(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID);
            Some((handle_cols, phys_tbl_id_idx))
        } else {
            None
        };
        let reader_meta = meta(ctx, plan, schema.clone());
        executor = executor.with_final_table_reader(crate::index_merge_reader::FinalTableReader {
            meta: ExecutorMeta::new_shared(
                schema.clone(),
                i64::from(table_plan.id()),
                reader_meta.init_cap(),
                reader_meta.max_chunk_size(),
            ),
            ctx: ctx.clone(),
            client,
            table_plans: tidb_planner_core_operator_physicalop::flatten_list_push_down_plan(table_plan).into_iter().cloned().collect(),
            columns: ts.columns.as_slice().into(),
            start_ts: crate::statement_store_ref(ctx).start_ts(),
            avg_row_size: table_plan.cop_avg_row_size(
                false,
                crate::builder_utils::enable_chunk_rpc(ctx),
            ),
            physical_table_id: ts.physical_table_id,
            is_common_handle: table_info.is_common_handle,
            partition_ids: table.partition().is_some().then(|| table.record_physical_ids()),
            keep_order,
            table_request: None,
        });
    }
    Ok(Box::new(executor))
}

fn index_merge_partition_indexes(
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

/// Refresh statement-dependent routing before execution and plan publication.
///
/// Also states what the plan's memory-table scans need retrieved (Go builds a
/// `MemTableReaderExec` per `PhysicalMemTable`); a plan with scans whose rows
/// the statement does not hold yet is refused with
/// [`DriverError::MemTableRetrievalNeeded`] so the session retrieves them.
pub(crate) fn prepare_execution_plan(
    plan: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    // Go keeps ONE warning buffer in order of occurrence, and planning ends
    // here: what the constant fold raised joins the statement's list before
    // any executor -- on this thread or a worker's -- appends to it.
    ctx.drain_fold_warnings();
    record_tiflash_contained(plan, ctx);
    prepare_execution_plan_node(plan, catalog, ctx, true)?;
    if crate::mem_table_retrieval::has_pending_retrieval(ctx) {
        return Err(DriverError::MemTableRetrievalNeeded);
    }
    Ok(())
}

/// [`prepare_execution_plan`] for a plan that is only reported, never run
/// (plain `EXPLAIN`): no memory-table retrieval is requested, as Go's
/// `MemTableReaderExec` retrieves only when it is read.
pub(crate) fn prepare_plan_for_explain(
    plan: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    record_tiflash_contained(plan, ctx);
    prepare_execution_plan_node(plan, catalog, ctx, false)
}

/// Go `buildExplain`'s `b.build(v.TargetPlan)` for a plain EXPLAIN: the
/// executor tree is built (its checks and side effects happen) and dropped
/// unopened. A DML root's own executor is the write the session drives; its
/// source plan is what is built here.
pub(crate) fn build_for_explain(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    let target = match plan {
        PhysicalPlan::Dml(root) => {
            crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
            match root.select_plan.as_deref() {
                Some(select) => select,
                None => return Ok(()),
            }
        }
        _ => plan,
    };
    let mut state = BuildState {
        projection_workers_allowed: true,
        ..BuildState::default()
    };
    build_with_state(target, catalog, ctx, &mut state).map(drop)
}

/// Go `ExecuteStmt`'s `plannercore.IsTiFlashContained(stmt.Plan)`, recorded
/// for the session's telemetry count.
fn record_tiflash_contained(plan: &PhysicalPlan, ctx: &crate::StmtContext) {
    let (push_down, exchange_push_down) = tidb_planner::telemetry::is_tiflash_contained(plan);
    let mut ti = ctx.telemetry_info();
    ti.tiflash_push_down = push_down;
    ti.tiflash_exchange_push_down = exchange_push_down;
}

/// What the memory-table scan `plan` hands its retriever (Go's
/// `PhysicalMemTable` fields; for a cluster table's TiDB-store scan, its
/// columns), or `None` for any other node.
fn mem_table_read_of(
    plan: &PhysicalPlan,
) -> Option<crate::mem_table_retrieval::MemTableRead> {
    if let PhysicalPlan::TableReader(reader) = plan {
        return cluster_table_reader_read(plan, reader).ok().flatten();
    }
    let (db_name, table_name, columns, column_ids, extractor, query_time_range, is_cluster_scan) =
        match plan {
            PhysicalPlan::MemTable(scan) => (
                scan.db_name.to_string(),
                scan.table.read().name.original().to_owned(),
                scan.columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                Vec::new(),
                tidb_planner::memtable_predicate_extractor::extractor_of(scan).cloned(),
                scan.query_time_range.clone(),
                false,
            ),
            // A CLUSTER_* table's scan is read by its reader's coprocessor
            // request (`cluster_table_reader_read`).
            PhysicalPlan::TableScan(scan)
                if scan.store_type == tidb_kv::store_type::StoreType::TiDb
                    && tidb_infoschema::infoschema_meta::cluster_table_source(&scan.table_name)
                        .is_none() =>
            {
                (
                    scan.db_name.to_string(),
                    scan.table_name.to_string(),
                    Vec::new(),
                    plan.schema()
                        .map(|schema| schema.columns.iter().map(|column| column.id).collect())
                        .unwrap_or_default(),
                    None,
                    tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange::default(),
                    true,
                )
            }
            _ => return None,
        };
    Some(crate::mem_table_retrieval::MemTableRead {
        plan_id: plan.id(),
        db_name,
        table_name,
        columns,
        column_ids,
        extractor,
        query_time_range,
        is_cluster_scan,
        cop_destination: None,
    })
}

/// The read of a CLUSTER_* table's reader on the `kv.TiDB` store: Go's
/// `buildTableReader` builds its DAG (`ConstructDAGReq` over the plans the
/// planner pushed) and key ranges, and every TiDB answers them. `None` for
/// any other reader.
fn cluster_table_reader_read(
    plan: &PhysicalPlan,
    reader: &tidb_planner_core_operator_physicalop::PhysicalTableReader,
) -> Result<Option<crate::mem_table_retrieval::MemTableRead>, DriverError> {
    if reader.store_type != tidb_kv::store_type::StoreType::TiDb {
        return Ok(None);
    }
    let Some(scan) = reader.table_scans().into_iter().next() else {
        return Ok(None);
    };
    if !tidb_infoschema::infoschema_meta::is_cluster_table_by_name(&scan.table_name) {
        return Ok(None);
    }
    Ok(Some(crate::mem_table_retrieval::MemTableRead {
        plan_id: plan.id(),
        db_name: scan.db_name.to_string(),
        table_name: scan.table_name.to_string(),
        columns: Vec::new(),
        column_ids: Vec::new(),
        extractor: None,
        query_time_range: tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange::default(),
        is_cluster_scan: true,
        cop_destination: Some(tidb_infoschema::infoschema_meta::get_cluster_table_cop_destination(
            &scan.table_name,
        )),
    }))
}

/// Go `TableReaderExecutor` for a CLUSTER_* table on the `kv.TiDB` store:
/// its rows are what the TiDBs answer its coprocessor request with, already
/// shaped by the plans pushed into it.
#[inline(never)] // seldom run: kept out of its hot caller
fn build_cluster_table_reader(
    plan: &PhysicalPlan,
    read: crate::mem_table_retrieval::MemTableRead,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let meta = meta(ctx, plan, plan_schema(plan)?);
    if let Some(retriever) = ctx.mem_table_retrieval().retriever_for(&read) {
        if let (Some(reader), Some(destination)) =
            (retriever.tidb_store_reader(&read, catalog, ctx), read.cop_destination)
        {
            // Go `buildTableReader` over `kv.TiDB`: the one
            // `TableReaderExecutor`, sending through that store's client.
            let PhysicalPlan::TableReader(table_reader) = plan else {
                return Err(DriverError::unsupported("a TiDB-store read is not a table reader"));
            };
            let table_plan = table_reader
                .table_plan
                .as_deref()
                .ok_or_else(|| DriverError::unsupported("a TiDB-store reader has no pushed plan"))?;
            let executor = crate::table_reader::TableReaderExecutor::over_plan_with_client(
                meta,
                ctx,
                catalog,
                table_plan,
                tidb_kv::store_type::StoreType::TiDb,
                false,
                Some(std::sync::Arc::clone(&reader.client)),
            )
            .map_err(DriverError::from)?
            .with_tidb_store(reader, destination);
            return Ok(Box::new(executor));
        }
        let (snapshot, ctx) = (catalog.clone(), ctx.clone());
        return Ok(Box::new(MemTableSourceExec::lazy(
            meta,
            Box::new(move || retriever.retrieve(&read, &snapshot, &ctx).map_err(retrieval_error)),
        )));
    }
    let rows = match ctx.mem_table_retrieval().rows(&read) {
        Some(rows) => rows.as_ref().clone(),
        // A plain EXPLAIN builds the reader and never reads it.
        None if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() => Vec::new(),
        None => return Err(DriverError::MemTableRetrievalNeeded),
    };
    Ok(Box::new(MemTableSourceExec::new(meta, rows)))
}

/// Records the retrieval a virtual-table scan at `plan` needs: the rows of an
/// `information_schema` / `performance_schema` table are not stored, so the
/// session produces them per scan. A table the catalog stores as materialized
/// rows (a fixture, `SHOW ... WHERE`'s selection) already holds its own.
fn request_memory_table_rows(plan: &PhysicalPlan, catalog: &SessionExtendedInfoSchema, ctx: &crate::StmtContext) {
    let Some(read) = mem_table_read_of(plan) else {
        return;
    };
    // Go's metric tables query metric storage, which the node does not have;
    // `build_mem_table` answers them.
    if read.db_name.go_lower_eq(super::metricsschema::METRICS_SCHEMA) {
        return;
    }
    if !matches!(
        catalog.table_in(&read.db_name, &read.table_name),
        Some(super::TableEntry::Kv(_))
    ) || ctx.mem_table_retrieval().rows(&read).is_some()
        || ctx.mem_table_retrieval().retriever_for(&read).is_some()
    {
        return;
    }
    ctx.mem_table_retrieval().request(read);
}

/// Go `executorBuilder.validCanReadTemporaryOrCacheTable`, for every node that
/// reads a table: a stale read refuses a temporary and a cached table.
fn valid_can_read_temporary_or_cache_table(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    if !ctx.is_staleness() {
        return Ok(());
    }
    let table_id = match plan {
        PhysicalPlan::TableScan(scan) => scan.physical_table_id,
        PhysicalPlan::IndexScan(scan) => scan.physical_table_id,
        PhysicalPlan::PointGet(point) => point.table_id,
        PhysicalPlan::BatchPointGet(batch) => batch.table_id,
        _ => return Ok(()),
    };
    let Some(table) = catalog.physical_kv_table_ref_by_id(table_id) else {
        return Ok(());
    };
    // Go `validCanReadTemporaryTable`.
    if table.temp_table_type() != tidb_model::TempTableType::NONE {
        return Err(DriverError::unsupported("can not stale read temporary table"));
    }
    // Go `validCanReadCacheTable`.
    if table.cache_status() != tidb_model::TableCacheStatusType::DISABLE {
        return Err(DriverError::unsupported("can not stale read cache table"));
    }
    Ok(())
}

fn prepare_execution_plan_node(
    plan: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    retrieve: bool,
) -> Result<(), DriverError> {
    valid_can_read_temporary_or_cache_table(plan, catalog, ctx)?;
    if retrieve {
        request_memory_table_rows(plan, catalog, ctx);
    }
    if let PhysicalPlan::PointGet(point) = plan {
        let (_, partition_idx) = point_prune_partitions(point, catalog, ctx)?;
        if let Some(partition) = &mut point.partition {
            partition.partition_idx = partition_idx;
        }
    }
    if let PhysicalPlan::BatchPointGet(batch) = plan {
        prune_batch_partitions(batch, catalog, ctx)?;
    }
    if let PhysicalPlan::Apply(apply) = plan {
        let inner_index = apply.hash_join.inner_child_idx;
        if inner_index > 1 {
            return Err(DriverError::unsupported(
                "a physical Apply has an invalid inner child",
            ));
        }
        let children = apply.hash_join.base.children_mut();
        if children.len() != 2 {
            return Err(DriverError::unsupported(
                "a physical Apply has the wrong child count",
            ));
        }
        let (left, right) = children.split_at_mut(1);
        let (inner, outer) = if inner_index == 0 {
            (&mut left[0], &right[0])
        } else {
            (&mut right[0], &left[0])
        };
        let outer_schema = plan_schema(outer)?;
        apply.outer_schema =
            tidb_planner_core_operator_physicalop::extract_cor_columns_by_schema_4_physical_plan(
                inner,
                &outer_schema,
            );
    }

    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => {
            prepare_execution_plan_node(&mut receiver.data_source, catalog, ctx, retrieve)?;
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(plan) = reader.table_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(plan) = reader.index_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            if let Some(plan) = reader.index_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
            if let Some(plan) = reader.table_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for partial in &mut reader.partial_plans_raw {
                prepare_execution_plan_node(partial, catalog, ctx, retrieve)?;
            }
            if let Some(plan) = reader.table_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::Dml(root) => {
            if let Some(plan) = root.select_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        PhysicalPlan::CTE(cte) => {
            prepare_execution_plan_node(&mut cte.seed_plan, catalog, ctx, retrieve)?;
            if let Some(plan) = cte.recur_plan.as_deref_mut() {
                prepare_execution_plan_node(plan, catalog, ctx, retrieve)?;
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        prepare_execution_plan_node(child, catalog, ctx, retrieve)?;
    }
    Ok(())
}

fn cte_reader(
    plan: &PhysicalPlan,
    cte: &tidb_planner_core_operator_physicalop::PhysicalCTE,
    producer: SharedCteProducer,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let class = cte.cte.read().unwrap();
    Ok(Box::new(CteExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        producer,
        class.has_limit,
        class.limit_beg,
        class.limit_end,
    )))
}

fn build_cte(
    plan: &PhysicalPlan,
    cte: &tidb_planner_core_operator_physicalop::PhysicalCTE,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let (id_for_storage, is_distinct, has_limit, limit_end) = {
        let class = cte.cte.read().unwrap();
        (
            class.id_for_storage,
            class.is_distinct,
            class.has_limit,
            class.limit_end,
        )
    };
    // Go `buildCTE`'s telemetry, under `withStmtCtxLock`.
    {
        let mut ti = ctx.telemetry_info();
        ti.use_non_recursive = true;
        if cte.recur_plan.is_some() {
            ti.use_recursive = true;
        }
    }
    let storages = state.cte_storages.load_or_store(id_for_storage);
    let mut producer_slot = storages.producer.lock().unwrap();
    if let Some(producer) = producer_slot.as_ref() {
        return cte_reader(plan, cte, Arc::clone(producer), ctx);
    }

    let mut cor_cols = tidb_planner_core_operator_physicalop::extract_outer_apply_correlated_cols(&cte.seed_plan);
    let seed = build_with_state(&cte.seed_plan, catalog, ctx, state)?;
    let output_types = seed.ret_field_types().to_vec();
    // Go `cteProducer.openProducer`: `memory.NewTracker(cteExec.ID(), -1)`
    // and its disk twin, which every storage of the CTE attaches to.
    let storage_parents = (
        ctx.statement_memory().operator_tracker(i64::from(plan.id())),
        ctx.statement_memory().operator_disk_tracker(i64::from(plan.id())),
    );
    let mut result_storage = tidb_cteutil::CteStorage::new(
        output_types.clone(),
        ctx.executor_chunk_sizes().1,
        ctx.statement_memory(),
    )
    .with_parents(storage_parents.clone());
    result_storage.open_and_ref()?;
    let result = Arc::new(Mutex::new(result_storage));
    let mut iter_in_storage = tidb_cteutil::CteStorage::new(
        output_types.clone(),
        ctx.executor_chunk_sizes().1,
        ctx.statement_memory(),
    )
    .with_parents(storage_parents.clone());
    if let Err(error) = iter_in_storage.open_and_ref() {
        result.lock().unwrap().deref_and_close()?;
        return Err(error.into());
    }
    let iter_in = Arc::new(Mutex::new(iter_in_storage));
    *storages.iter_in.lock().unwrap() = Some(Arc::clone(&iter_in));

    let recursive = cte
        .recur_plan
        .as_deref()
        .map(|recursive| build_with_state(recursive, catalog, ctx, state))
        .transpose()?;
    if let Some(recursive) = cte.recur_plan.as_deref() {
        cor_cols.extend(tidb_planner_core_operator_physicalop::extract_outer_apply_correlated_cols(recursive));
    }
    let producer = Arc::new(Mutex::new(CteProducer::new(
        seed,
        recursive,
        result,
        iter_in,
        is_distinct,
        has_limit,
        limit_end,
        ctx.clone(),
        output_types,
        ctx.executor_chunk_sizes().1,
        cor_cols,
    )
    .with_storage_parents(storage_parents)));
    *producer_slot = Some(Arc::clone(&producer));
    cte_reader(plan, cte, producer, ctx)
}

fn build_cte_table(
    plan: &PhysicalPlan,
    table: &tidb_planner_core_operator_physicalop::PhysicalCTETable,
    state: &BuildState,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let iter_in = state
        .cte_storages
        .load(table.id_for_storage)
        .and_then(|storages| storages.iter_in.lock().unwrap().clone())
        .ok_or_else(|| {
            DriverError::unsupported(format!(
                "iterInTbl should already be set up by CTEExec(id: {})",
                table.id_for_storage
            ))
        })?;
    Ok(Box::new(CteTableReaderExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        iter_in,
    )))
}

/// Go `executorBuilder.buildShuffle`.
#[inline(never)] // seldom run: kept out of its hot caller
fn build_shuffle(
    plan: &PhysicalPlan,
    shuffle: &tidb_planner_core_operator_physicalop::PhysicalShuffle,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    use crate::shuffle::{
        FinishFlag, InboxHandle, PartitionHashSplitter, PartitionRangeSplitter, PartitionSplitter,
        ShuffleExec, ShuffleReceiver, ShuffleWorker,
    };
    use tidb_planner_core_operator_physicalop::shuffle::PartitionSplitterType;
    let mut sources = Vec::with_capacity(shuffle.data_sources.len());
    let mut splitters: Vec<Box<dyn PartitionSplitter<crate::StmtContext>>> = Vec::new();
    let mut source_plans = Vec::new();
    let mut receiver_plans = Vec::new();
    for (i, id) in shuffle.data_sources.iter().enumerate() {
        let source = shuffle
            .referenced_plan(*id)
            .map_err(|error| DriverError::unsupported(format!("{error:?}")))?;
        let schema = plan_schema(source)?;
        let items = shuffle
            .by_item_arrays
            .get(i)
            .ok_or_else(|| DriverError::unsupported("shuffle partition expressions are absent"))?
            .iter()
            .cloned()
            .map(|item| resolve_expression(item, &schema))
            .collect::<Result<Vec<_>, _>>()?;
        splitters.push(match shuffle.splitter_type {
            PartitionSplitterType::Hash => {
                Box::new(PartitionHashSplitter::new(shuffle.concurrency, items))
            }
            PartitionSplitterType::Range => {
                Box::new(PartitionRangeSplitter::new(shuffle.concurrency, items))
            }
        });
        sources.push(build_with_state(source, catalog, ctx, state)?);
        source_plans.push(source);
        let tail = shuffle
            .referenced_plan(shuffle.tails[i])
            .map_err(|error| DriverError::unsupported(format!("{error:?}")))?;
        let receiver = only_child(tail)?;
        if !matches!(receiver, PhysicalPlan::ShuffleReceiver(_)) {
            return Err(DriverError::unsupported(
                "shuffle receiver boundary was not prepared",
            ));
        }
        receiver_plans.push(receiver);
    }
    let finish = FinishFlag::new();
    let mut workers = Vec::with_capacity(shuffle.concurrency);
    for _ in 0..shuffle.concurrency {
        let inboxes: Vec<_> = source_plans.iter().map(|_| InboxHandle::new()).collect();
        let result = (|| {
            for (receiver_plan, inbox) in receiver_plans.iter().zip(&inboxes) {
                let receiver = ShuffleReceiver::new(
                    meta(ctx, receiver_plan, plan_schema(receiver_plan)?),
                    inbox.clone(),
                    finish.clone(),
                );
                let PhysicalPlan::ShuffleReceiver(stub) = receiver_plan else {
                    unreachable!("validated receiver boundary")
                };
                *stub.receiver.lock().unwrap() = Some(Arc::new(Mutex::new(receiver)));
            }
            build_with_state(only_child(plan)?, catalog, ctx, state)
        })();
        workers.push(ShuffleWorker::new(result?, inboxes, finish.clone()));
    }
    Ok(Box::new(ShuffleExec::new(
        meta(ctx, plan, plan_schema(plan)?),
        ctx.clone(),
        workers,
        splitters,
        sources,
        finish,
    )))
}

/// Go `executorBuilder.buildShuffleReceiverStub`: recover the exact receiver
/// installed by buildShuffle, independent of the physical plan's ID.
#[inline(never)] // seldom run: kept out of its hot caller
pub(crate) fn build_shuffle_receiver_stub(
    stub: &tidb_planner_core_operator_physicalop::PhysicalShuffleReceiverStub,
) -> Result<Box<dyn Executor>, DriverError> {
    let receiver = stub
        .receiver
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| DriverError::unsupported("shuffle receiver has no owning worker"))?;
    let receiver = receiver
        .downcast::<Mutex<crate::shuffle::ShuffleReceiver>>()
        .map_err(|_| DriverError::unsupported("shuffle receiver has the wrong executor type"))?;
    Ok(Box::new(crate::shuffle::SharedShuffleReceiver::new(
        receiver,
    )))
}

/// Builds one reader (or index scan lookup) as the plan describes it, without
/// the per-node metering [`build_with_state`] adds.
fn build_reader_node(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    match plan {
        PhysicalPlan::TableReader(reader) => {
            if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/checkUseMPP").map(|val| val.bool()) {
                if !ctx.request_source().internal && val != crate::mpp_gather::use_mpp_execution(ctx, reader) {
                    return Err(DriverError::unsupported(if val {
                        "expect mpp but not used"
                    } else {
                        "don't expect mpp but we used it"
                    }));
                }
            }
            // Go `buildTableReader`: a TiFlash read under a replica-read
            // policy other than all replicas warns when this TiDB has no zone
            // label to choose replicas by.
            let use_mpp = crate::mpp_gather::use_mpp_execution(ctx, reader);
            let use_tiflash_batch_cop = reader.read_req_type
                == tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType::BatchCop;
            if use_mpp || use_tiflash_batch_cop {
                let config = tidb_config::config_tree::config::get_global_config();
                let replica_read = ctx.tiflash_replica_read();
                if !replica_read.is_all_replicas()
                    && !config.labels.contains_key(crate::local_mpp_coordinator::DC_LABEL_KEY)
                {
                    ctx.append_warning_parts(
                        1105,
                        &format!(
                            "the variable tiflash_replica_read is ignored, because the entry TiDB[{}] does not set the zone attribute and tiflash_replica_read is '{}'",
                            config.advertise_address,
                            tidb_tiflash::get_tiflash_replica_read(replica_read),
                        ),
                    );
                }
            }
            // Go `buildTableReader`: `if useMPPExecution(b.ctx, v) { return
            // b.buildMPPGather(v) }`.
            if use_mpp {
                let gather = crate::mpp_gather::MppGather::build(meta(ctx, plan, plan_schema(plan)?), ctx, catalog, reader)
                    .map_err(DriverError::from)?;
                ctx.mark_physical_table_reader();
                return Ok(Box::new(gather));
            }
            // Go `buildNoRangeTableReader` over the `kv.TiFlash` store: a
            // tree-based request, sent as `batchCop` or `cop`. A union scan
            // reads the buffer through its own mem table reader.
            let executor: Box<dyn Executor> = if state.dummy_reader {
                let mut e = crate::table_reader::TableReaderExecutor::build_no_range(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
                .ok_or_else(|| DriverError::unsupported("a dummy reader's table has no partition to read"))?;
                e.set_dummy();
                Box::new(e)
            } else {
                crate::table_reader::TableReaderExecutor::build(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
            };
            ctx.mark_physical_table_reader();
            if reader.store_type == tidb_kv::store_type::StoreType::TiFlash {
                return Ok(executor);
            }
            // Go `TableReaderExecutor.Close`'s
            // `indexUsageReporter.ReportCopIndexUsageForHandle`.
            let scan = reader
                .table_plan
                .as_deref()
                .and_then(embedded_table_scan)
                .ok_or_else(|| DriverError::unsupported("a TiKV table reader has no table scan"))?;
            let table = catalog
                .physical_kv_table_by_id(scan.physical_table_id)
                .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
            return Ok(Box::new(CopIndexUsageExec::new(
                executor,
                table.table_id(),
                crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
                ctx.index_usage_collector().cloned(),
                ctx.executor_runtime_stats_source().cloned(),
                tidb_executor_internal_exec::index_usage_reporter::get_cluster_index_id(&table),
            )));
        }
        PhysicalPlan::IndexReader(reader) => {
            // Go `buildIndexReader`.
            let scan = reader.index_plan.as_deref().and_then(embedded_index_scan);
            let scan = scan.ok_or_else(|| DriverError::unsupported("an index reader has no index scan"))?;
            let executor: Box<dyn Executor> = if state.dummy_reader {
                let mut e = crate::index_reader::IndexReaderExecutor::build_no_range(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
                .ok_or_else(|| DriverError::unsupported("a dummy reader's table has no partition to read"))?;
                e.set_dummy();
                Box::new(e)
            } else {
                crate::index_reader::IndexReaderExecutor::build(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
            };
            // Go `IndexReaderExecutor.Close`'s
            // `indexUsageReporter.ReportCopIndexUsageForTable`.
            let table = catalog
                .physical_kv_table_by_id(scan.physical_table_id)
                .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
            return Ok(Box::new(CopIndexUsageExec::new(
                executor,
                table.table_id(),
                crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
                ctx.index_usage_collector().cloned(),
                ctx.executor_runtime_stats_source().cloned(),
                Some(scan.index_id),
            )));
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            // Go `buildIndexLookUpReader`.
            let scan = reader.index_plans().0.into_iter().next().and_then(|plan| match plan {
                PhysicalPlan::IndexScan(scan) => Some(scan),
                _ => None,
            });
            let scan = scan.ok_or_else(|| DriverError::unsupported("an index lookup has no index scan"))?;
            let executor: Box<dyn Executor> = if state.dummy_reader {
                let mut e = crate::index_lookup::IndexLookUpExecutor::build_no_range(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
                .ok_or_else(|| DriverError::unsupported("a dummy reader's table has no partition to read"))?;
                e.set_dummy();
                Box::new(e)
            } else {
                crate::index_lookup::IndexLookUpExecutor::build(
                    meta(ctx, plan, plan_schema(plan)?),
                    ctx,
                    catalog,
                    reader,
                )
                .map_err(DriverError::from)?
            };
            ctx.mark_physical_table_reader();
            let table = catalog
                .physical_kv_table_by_id(scan.physical_table_id)
                .ok_or_else(|| DriverError::unsupported("physical table ID is absent from the catalog"))?;
            return Ok(Box::new(CopIndexUsageExec::new(
                executor,
                table.table_id(),
                crate::access_cost::load_table_stats(ctx, catalog, table.stats_physical_id()),
                ctx.index_usage_collector().cloned(),
                ctx.executor_runtime_stats_source().cloned(),
                Some(scan.index_id),
            )));
        }
        _ => Err(DriverError::unsupported(
            "a reader node was expected",
        )),
    }
}

/// Go `util.HandleCols` over resolved `columns` (`ResolveIndices`): a
/// clustered table's `CommonHandleCols` under its primary index, else
/// `IntHandleCols`.
fn exec_handle_cols(
    table_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    columns: Vec<Column>,
) -> Result<tidb_planner_util::handle_cols::HandleCols, DriverError> {
    if table_info.read().is_common_handle {
        let primary = tidb_table::tables::scan_from_infos::find_primary_index(&table_info.read())
            .ok_or_else(|| DriverError::unsupported("a clustered table has no primary index"))?;
        return Ok(tidb_planner_util::handle_cols::HandleCols::Common(
            tidb_planner_util::handle_cols::CommonHandleCols {
                tbl_info: table_info.clone(),
                idx_info: primary,
                columns,
            },
        ));
    }
    Ok(tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
        col: columns
            .into_iter()
            .next()
            .ok_or_else(|| DriverError::unsupported("a table has no handle column"))?,
    }))
}

/// A cluster table's scan (`PhysicalTableScan` on the TiDB store): Go sends a
/// coprocessor request to every TiDB, each of which answers from its own
/// memory table. This node materializes the same rows the session generated
/// for the statement and the operators the planner pushed into the reader
/// run above it as ordinary executors, which is what the cop handler does.
#[inline(never)] // seldom run: kept out of its hot caller
fn build_cluster_table_scan(
    plan: &PhysicalPlan,
    scan: &PhysicalTableScan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let table = memory_table_rows(plan, &scan.db_name, &scan.table_name, catalog, ctx)?;
    let schema = plan_schema(plan)?;
    // Memory-table column ids are offset + 1 (`planner_schema_view`).
    let offsets = schema
        .columns
        .iter()
        .map(|column| {
            usize::try_from(column.id - 1)
                .ok()
                .filter(|offset| *offset < table.column_names.len())
                .ok_or_else(|| {
                    DriverError::unsupported(
                        "a cluster table scan column is absent from its table",
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    // `pushLimitDownToTiDBCop` keeps the scan in handle order for its pushed
    // Limit: Go's slow-query retriever then reads its files forwards, or
    // backwards for a descending scan (`SlowQueryExtractor.Desc`).
    let handle_position = scan
        .keep_order
        .then(|| {
            scan.handle_cols.as_ref().map(|handle_cols| handle_cols.get_col(0).unique_id).and_then(|unique_id| {
                schema
                    .columns
                    .iter()
                    .position(|column| column.unique_id == unique_id)
            })
        })
        .flatten();
    let desc = scan.desc;
    let shape = move |rows: &[Vec<tidb_datatype::Datum>]| {
        let mut rows = rows
            .iter()
            .map(|row| {
                offsets
                    .iter()
                    .map(|offset| {
                        row.get(*offset).cloned().ok_or_else(|| {
                            DriverError::unsupported(
                                "a memory-table row is shorter than its declared schema",
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, DriverError>>()?;
        if let Some(position) = handle_position {
            rows.sort_by(|left, right| {
                let order = left[position]
                    .compare(&right[position], tidb_charset::Collation::Binary)
                    .unwrap_or(std::cmp::Ordering::Equal);
                if desc {
                    order.reverse()
                } else {
                    order
                }
            });
        }
        Ok::<_, DriverError>(rows)
    };
    let meta = meta(ctx, plan, schema);
    Ok(match table.rows() {
        MemoryTableRowsOrRetriever::Rows(rows) => {
            Box::new(MemTableSourceExec::new(meta, shape(rows)?))
        }
        MemoryTableRowsOrRetriever::Owned(read, retriever) => {
            let (snapshot, ctx) = (catalog.clone(), ctx.clone());
            Box::new(MemTableSourceExec::lazy(
                meta,
                Box::new(move || {
                    let rows = retriever
                        .retrieve(&read, &snapshot, &ctx)
                        .map_err(retrieval_error)?;
                    shape(&rows).map_err(retrieval_error)
                }),
            ))
        }
    })
}

/// Go `PointGetExecutor.Close` / `BatchPointGetExec.Close`'s
/// `RuntimeStatsColl.RegisterStats(e.ID(), e.stats)` of the reader's
/// snapshot stats.
fn register_snapshot_stats_on_close(
    executor: Box<dyn Executor>,
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    snapshot_stats: Option<&Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Box<dyn Executor> {
    match point_snapshot_registration(ctx, snapshot_stats) {
        Some(registration) => crate::runtime_stats_groups::RegisterStatsOnClose::wrap_point_snapshot(
            executor,
            i64::from(plan.id()),
            registration,
        ),
        None => executor,
    }
}

/// What a point reader registers at `Close` (Go `e.stats`), when the
/// statement collects runtime stats.
fn point_snapshot_registration(
    ctx: &crate::StmtContext,
    snapshot_stats: Option<&Arc<tikv_client::SnapshotRuntimeStats>>,
) -> Option<crate::runtime_stats_groups::PointSnapshotRegistration> {
    let stats = Arc::clone(snapshot_stats?);
    let source = ctx.executor_runtime_stats_source()?.clone();
    Some(crate::runtime_stats_groups::PointSnapshotRegistration { source, dist_sql_stats: ctx.dist_sql_stats(), stats })
}

/// Go `executorBuilder.getSnapshotTS` / `getSnapshot`: building a reader
/// takes the statement's read timestamp, which activates its transaction
/// (`GetStmtReadTS` -> `ActivateTxn`) -- under a plain EXPLAIN too, whose
/// executors are built and never read. A timestamp that fails to arrive is
/// the build's error, as Go's `getSnapshotTS` returns it.
fn get_snapshot_ts(ctx: &crate::StmtContext) -> Result<(), DriverError> {
    if let Some(store) = ctx.txn_store_ref() {
        store.stmt_read_ts()?;
    }
    Ok(())
}

fn build_with_state(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    if state.top_profiling.is_none() {
        state.top_profiling = ctx.statement_hooks();
    }
    if state.executor_runtime_stats_source.is_none() && !state.untraced {
        state.executor_runtime_stats_source = ctx.executor_runtime_stats_source().cloned();
    }
    let executor: Box<dyn Executor> = match plan {
        PhysicalPlan::Shuffle(shuffle) => {
            // Go `ShuffleExec.Open` registers its concurrency.
            if !state.untraced {
                register_concurrency_info(
                    ctx,
                    plan,
                    "ShuffleConcurrency",
                    usize::try_from(shuffle.concurrency).unwrap_or(0),
                );
            }
            build_shuffle(plan, shuffle, catalog, ctx, state)
        }
        PhysicalPlan::ShuffleReceiver(stub) => build_shuffle_receiver_stub(stub),
        PhysicalPlan::MemTable(scan) => build_mem_table(plan, scan, catalog, ctx),
        PhysicalPlan::TableScan(scan)
            if scan.store_type == tidb_kv::store_type::StoreType::TiDb =>
        {
            build_cluster_table_scan(plan, scan, catalog, ctx)
        }
        // A CLUSTER_* table's reader sends its pushed plan to every TiDB.
        // A cluster table's reader (Go `IsClusterTable`: the CLUSTER_*
        // tables and `TIFLASH_REPLICA`) sends its pushed plan to the TiDBs.
        PhysicalPlan::TableReader(reader)
            if reader.store_type == tidb_kv::store_type::StoreType::TiDb =>
        {
            let read = cluster_table_reader_read(plan, reader)?
                .ok_or_else(|| DriverError::unsupported("a cluster table reader has no read"))?;
            build_cluster_table_reader(plan, read, catalog, ctx)
        }
        PhysicalPlan::TableSample(sample) => {
            get_snapshot_ts(ctx)?;
            build_table_sample(plan, sample, catalog, ctx)
        }
        PhysicalPlan::TableReader(_) | PhysicalPlan::IndexReader(_) => {
            get_snapshot_ts(ctx)?;
            build_reader_node(plan, catalog, ctx, state)
        }
        PhysicalPlan::IndexLookUpReader(_) => {
            // Go `buildIndexLookUpReader`: `b.Ti.UseTableLookUp.Store(true)`.
            ctx.telemetry_info().use_table_lookup = true;
            get_snapshot_ts(ctx)?;
            let executor = build_reader_node(plan, catalog, ctx, state)?;
            tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_LOOKUP_EXECUTOR.inc();
            Ok(executor)
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            // Go `buildIndexMergeReader`.
            {
                let mut ti = ctx.telemetry_info();
                ti.use_index_merge = true;
                ti.use_table_lookup = true;
            }
            if reader.table_plan.is_none() {
                // Go 44174cf4745: an index-only merge has no table plan. A
                // plain EXPLAIN never runs its target, so Go builds nothing
                // (a nil executor) and displays the plan; anything else fails.
                if ctx.in_explain_stmt() && !ctx.in_explain_analyze_stmt() {
                    return Ok(Box::new(TableDualExec::new(meta(ctx, plan, plan_schema(plan)?), 0)));
                }
                return Err(DriverError::unsupported(
                    "IndexMerge executor requires a table scan under IndexMerge",
                ));
            }
            get_snapshot_ts(ctx)?;
            let executor = build_index_merge_reader(plan, reader, catalog, ctx, state)?;
            ctx.mark_physical_table_reader();
            tidb_metrics::executor::EXECUTOR_COUNTER_INDEX_MERGE_READER_EXECUTOR.inc();
            Ok(executor)
        }
        PhysicalPlan::PointGet(point) => {
            // Go `buildPointGet`: a locking point get reads in
            // `inSelectLockStmt`, at the for-update timestamp.
            let lock_ctx = point.select_lock.and_then(|_| ctx.for_update_view());
            let ctx = lock_ctx.as_ref().unwrap_or(ctx);
            // Go `buildPointGet`'s `b.getSnapshot()`.
            get_snapshot_ts(ctx)?;
            let snapshot_stats = state.point_snapshot_runtime_stats();
            with_select_lock(
                plan,
                point.select_lock,
                point.table_id,
                catalog,
                ctx,
                |plan| {
                    let executor = build_point_get(plan, point, catalog, ctx, snapshot_stats.clone())?;
                    Ok(register_snapshot_stats_on_close(executor, ctx, plan, snapshot_stats.as_ref()))
                },
            )
        }
        PhysicalPlan::BatchPointGet(batch) => {
            // Go `buildBatchPointGet`: a locking batch point get reads in
            // `inSelectLockStmt`, at the for-update timestamp.
            let lock_ctx = batch.select_lock.and_then(|_| ctx.for_update_view());
            let ctx = lock_ctx.as_ref().unwrap_or(ctx);
            // Go `buildBatchPointGet`'s `b.getSnapshot()`.
            get_snapshot_ts(ctx)?;
            let snapshot_stats = state.point_snapshot_runtime_stats();
            with_select_lock(
                plan,
                batch.select_lock,
                batch.table_id,
                catalog,
                ctx,
                |plan| {
                    let executor = build_batch_point_get(plan, batch, catalog, ctx, snapshot_stats.clone())?;
                    Ok(register_snapshot_stats_on_close(executor, ctx, plan, snapshot_stats.as_ref()))
                },
            )
        }
        PhysicalPlan::Lock(lock) => {
            state.has_lock = true;
            // Go `buildSelectLock`: `b.inSelectLockStmt = true` while its
            // child builds, so the readers below it take the for-update
            // snapshot (`getSnapshotTS`).
            let lock_ctx = ctx.for_update_view();
            let ctx = lock_ctx.as_ref().unwrap_or(ctx);
            crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            select_lock_executor(lock, child, catalog, ctx)
        }
        PhysicalPlan::Projection(projection) => {
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            let expressions = resolve_expressions(&projection.exprs, child.schema())?;
            let meta = meta(ctx, plan, plan_schema(plan)?);
            // Go `newProjectionExec`: `tidb_projection_concurrency` workers,
            // none when the estimated row count is under one chunk ("to
            // reduce the goroutine overhead"), inside a writing statement or
            // above a lock.
            let workers = if state.projection_workers_allowed
                && !state.has_lock
                && plan
                    .stats_count()
                    .is_some_and(|rows| rows >= meta.max_chunk_size() as f64)
            {
                ctx.projection_concurrency()
            } else {
                0
            };
            // Go `newProjectionExec`: `NewEvaluatorSuite(v.Exprs,
            // v.AvoidColumnEvaluator)`.
            let mut projection = ProjectionExec::new_projection_exec(
                meta,
                expressions,
                child,
                ctx.clone(),
                projection.avoid_column_evaluator,
            )
            .with_workers(workers);
            if !state.untraced {
                projection = projection.with_mem_tracker(
                    ctx.statement_memory().operator_tracker(i64::from(plan.id())),
                );
            }
            let executor: Box<dyn Executor> = Box::new(projection);
            if state.untraced {
                return Ok(executor);
            }
            // Go `ProjectionExec.Close` registers its concurrency
            // (`Concurrency:OFF` for the serial path).
            Ok(crate::runtime_stats_groups::RegisterStatsOnClose::wrap(
                executor,
                ctx,
                i64::from(plan.id()),
                move || {
                    let stats = tidb_execdetails::RuntimeStatsWithConcurrencyInfo::default();
                    stats.set_concurrency_info(vec![tidb_execdetails::ConcurrencyInfo::new(
                        "Concurrency",
                        i64::try_from(workers).unwrap_or(i64::MAX),
                    )]);
                    Box::new(stats)
                },
            ))
        }
        PhysicalPlan::Selection(selection) => {
            let mut child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            let filters = resolve_expressions(&selection.conditions, child.schema())?;
            // Go decides push-down in the planner: a `PhysicalSelection` still
            // standing above a reader is exactly what `PredicatePushDown` LEFT
            // there. The driver must not re-decide, because fusing a refused
            // condition skips Go's `SelectionExec` -- including its statement
            // memory accounting -- and hands the cop task a predicate the
            // planner never admitted (`oct(a) > '0'`, `RAND()` without a
            // seed). Only a condition the shared admission would have pushed
            // may be offered to the source.
            let pushed = tidb_executor_internal_exec::predicate_pushdown::PushedScanFilter::from_physical_conditions(
                filters.clone(),
                ctx,
            );
            if tidb_expr::infer_pushdown::can_exprs_push_down_tikv(&filters)
                && child
                    .table_access()
                    .is_some_and(|access| access.accept_scan_filter(&pushed, ctx))
            {
                let output = unary_schema(plan, child.as_ref());
                if output.len() != child.schema().len() {
                    let expressions = output
                        .columns
                        .iter()
                        .map(|column| {
                            position_in_child(column, child.schema())
                                .map(|at| Expression::Column(child.schema().columns[at].clone()))
                        })
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| {
                            DriverError::unsupported("selection output column is absent from child")
                        })?;
                    return Ok(Box::new(ProjectionExec::new(
                        meta(ctx, plan, output),
                        expressions,
                        child,
                        ctx.clone(),
                    )));
                }
                Ok(child)
            } else {
                let schema = unary_schema(plan, child.as_ref());
                Ok::<Box<dyn Executor>, DriverError>(Box::new(SelectionExec::new(
                    meta(ctx, plan, schema),
                    filters,
                    child,
                    ctx.clone(),
                    ctx.statement_memory(),
                )))
            }
        }
        PhysicalPlan::Limit(limit) => {
            let child_plan = only_child(plan)?;
            let mut child = build_with_state(child_plan, catalog, ctx, state)?;
            let adaptive_limit_controller =
                attach_adaptive_limit_controller(limit.offset.saturating_add(limit.count), child.as_mut(), ctx);
            let schema = unary_schema(plan, child.as_ref());
            let max_chunk_size = ctx.executor_chunk_sizes().1;
            let init_cap = limit.count.min(max_chunk_size as u64) as usize;
            let executor = LimitExec::new(
                ExecutorMeta::new_shared(
                    schema,
                    i64::from(plan.base().base.id()),
                    init_cap,
                    max_chunk_size,
                )
                .with_alloc_pool(ctx.chunk_allocator()),
                limit.offset,
                limit.count,
                child,
            );
            let mut executor = executor;
            if let Some(controller) = adaptive_limit_controller {
                executor.set_adaptive_limit_controller(controller);
            }
            Ok(Box::new(executor) as Box<dyn Executor>)
        }
        PhysicalPlan::Sort(sort) => {
            // Go buildSort consumes the positions bound before postOptimize.
            // An eliminated identity projection can leave different column IDs.
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            let by_items = sort
                .by_items
                .iter()
                .map(|item| {
                    Ok::<ByItems, DriverError>(ByItems {
                        expr: {
                            let mut expr = item.expr.clone();
                            super::planner_bridge::materialize_physical_expression(&mut expr);
                            expr
                        },
                        desc: item.desc,
                        nulls_high: item.nulls_high,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let schema = unary_schema(plan, child.as_ref());
            tidb_metrics::executor::EXECUTOR_COUNTER_SORT_EXEC.inc();
            Ok(Box::new(
                SortExec::new(
                    meta(ctx, plan, schema),
                    by_items,
                    child,
                    ctx.clone(),
                    ctx.statement_memory(),
                )
                .with_concurrency(ctx.executor_concurrency()),
            ) as Box<dyn Executor>)
        }
        PhysicalPlan::TopN(topn) => {
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            let by_items = topn
                .by_items
                .iter()
                .map(|item| {
                    let mut expr = item.expr.clone();
                    super::planner_bridge::materialize_physical_expression(&mut expr);
                    Ok::<_, DriverError>(ByItems {
                        expr,
                        desc: item.desc,
                        nulls_high: item.nulls_high,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let schema = unary_schema(plan, child.as_ref());
            let output_offsets = inline_projection_offsets(&schema, child.schema());
            let child_schema = child.schema().clone();
            let child_field_types = child.ret_field_types().to_vec();
            let mut executor = TopNExec::new(
                meta(ctx, plan, schema),
                by_items,
                child,
                ctx.clone(),
                topn.offset,
                topn.count,
                ctx.statement_memory(),
            )
            .with_output_offsets(output_offsets)
            .with_parallelism(ctx.executor_concurrency());
            if let Some(prefix_col) = topn.prefix_col {
                let index = child_schema
                    .columns
                    .iter()
                    .position(|column| column.unique_id == prefix_col)
                    .ok_or_else(|| {
                        DriverError::unsupported(
                            "a physical TopN prefix column is absent from its child schema",
                        )
                    })?;
                let field_type = child_field_types.get(index).cloned().ok_or_else(|| {
                    DriverError::unsupported(
                        "a physical TopN prefix column has no child field type",
                    )
                })?;
                executor = executor.with_rank_prefix(index, topn.prefix_len as i64, field_type);
            }
            tidb_metrics::executor::EXECUTOR_COUNTER_TOPN_EXEC.inc();
            Ok(Box::new(executor) as Box<dyn Executor>)
        }
        PhysicalPlan::HashAgg(aggregation) => build_aggregation(
            plan,
            &aggregation.agg_funcs,
            &aggregation.group_by_items,
            false,
            catalog,
            ctx,
            state,
        ),
        PhysicalPlan::StreamAgg(aggregation) => build_aggregation(
            plan,
            &aggregation.agg_funcs,
            &aggregation.group_by_items,
            true,
            catalog,
            ctx,
            state,
        ),
        PhysicalPlan::Expand(expand) => {
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            // Go buildExpand consumes positions resolved before postOptimize.
            let mut levels = expand.level_exprs.clone();
            for expression in levels.iter_mut().flatten() {
                super::planner_bridge::materialize_physical_expression(expression);
            }
            Ok(Box::new(crate::expand::ExpandExec::new(
                meta(ctx, plan, plan_schema(plan)?),
                levels,
                child,
                ctx.clone(),
                ctx.statement_memory(),
            )) as Box<dyn Executor>)
        }
        PhysicalPlan::Window(window) => build_window(plan, window, catalog, ctx, state),
        PhysicalPlan::HashJoin(join) => {
            if ctx.optimizer_cost_env().session.use_hash_join_v2
                && tidb_executor_join_joinversion::is_hash_join_v2_supported()
                && can_use_hash_join_v2(join)
            {
                return build_hash_join_v2(plan, join, catalog, ctx, state).map(|executor| {
                    state.meter_as(
                        plan,
                        executor,
                        ctx.statement_memory(),
                        Some("*join.HashJoinV2Exec.Next"),
                    )
                });
            }
            let [left_plan, right_plan] = plan.children() else {
                return Err(DriverError::unsupported("a physical join has the wrong child count"));
            };
            let left = build_with_state(left_plan, catalog, ctx, state)?;
            let right = build_with_state(right_plan, catalog, ctx, state)?;
            Ok(Box::new(build_hash_join_from_child_execs(plan, join, left, right, ctx)?) as Box<dyn Executor>)
        }
        PhysicalPlan::MergeJoin(join) => {
            let [left, right] = plan.children() else {
                return Err(DriverError::unsupported(
                    "a physical merge join has the wrong child count",
                ));
            };
            let mut keys = join_key_offsets(
                &join.left_join_keys,
                &join.right_join_keys,
                &*plan_schema(left)?,
                &*plan_schema(right)?,
            )?;
            // Go `MergeJoinExec.CompareFuncs = v.CompareFuncs`.
            for (key, compare) in keys.iter_mut().zip(&join.compare_funcs) {
                key.collation = match compare {
                    tidb_expr::builtin_compare::CompareFunc::String(collation) => *collation,
                    _ => tidb_charset::Collation::Binary,
                };
            }
            let mut executor = build_join(
                plan,
                join.join_type,
                &join.left_join_keys,
                &join.right_join_keys,
                &join.is_null_eq,
                &join.left_conditions,
                &join.right_conditions,
                &join.other_conditions,
                catalog,
                ctx,
                state,
            )?;
            executor.set_merge_plan(tidb_executor_join::merge_join_plan::MergeJoinPlan {
                keys,
                desc: join.desc,
            });
            executor
                .set_default_values(join.default_values.clone())
                .map_err(DriverError::Exec)?;
            tidb_metrics::executor::EXECUTOR_COUNTER_MERGE_JOIN_EXEC.inc();
            Ok(Box::new(executor) as Box<dyn Executor>)
        }
        PhysicalPlan::IndexJoin(join) => {
            // Go `buildIndexLookUpJoin` -> `newDataReaderBuilder`'s
            // `getSnapshotTS`, for the inner reader it builds per task.
            get_snapshot_ts(ctx)?;
            build_index_join(plan, join, None, catalog, ctx, state)
        }
        PhysicalPlan::IndexHashJoin(join) => {
            get_snapshot_ts(ctx)?;
            build_index_join(plan, &join.physical_index_join, Some(join.keep_outer_order), catalog, ctx, state)
        }
        PhysicalPlan::Apply(apply) => build_apply(plan, apply, catalog, ctx, state),
        PhysicalPlan::TableDual(dual) => Ok(Box::new(TableDualExec::new(
            ExecutorMeta::new(
                plan.base()
                    .base
                    .schema()
                    .cloned()
                    .unwrap_or_else(|| Schema::new(Vec::new())),
                i64::from(plan.base().base.id()),
                dual.row_count,
                ctx.executor_chunk_sizes().1,
            )
            .with_alloc_pool(ctx.chunk_allocator()),
            dual.row_count,
        )) as Box<dyn Executor>),
        PhysicalPlan::UnionAll(_) => {
            let children = plan
                .children()
                .iter()
                .map(|child| build_with_state(child, catalog, ctx, state))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Box::new(crate::union_all::UnionExec::new(
                meta(ctx, plan, plan_schema(plan)?),
                children,
                // Go `UnionConcurrency()` is the executor concurrency.
                ctx.executor_concurrency(),
            )) as Box<dyn Executor>)
        }
        PhysicalPlan::MaxOneRow(_) => {
            let child = build_with_state(only_child(plan)?, catalog, ctx, state)?;
            // Go `buildMaxOneRow`: `SetInitCap(2)`, `SetMaxChunkSize(2)` over
            // `newBaseExecutor`, whose `AllocPool` is the session's.
            let executor_meta = ExecutorMeta::new(plan_schema_owned(plan)?, i64::from(plan.base().base.id()), 2, 2)
                .with_alloc_pool(ctx.chunk_allocator());
            Ok(Box::new(MaxOneRowExec::new(executor_meta, child)) as Box<dyn Executor>)
        }
        PhysicalPlan::NominalSort(_) => build_with_state(only_child(plan)?, catalog, ctx, state),
        PhysicalPlan::UnionScan(union_scan) => {
            build_union_scan(plan, union_scan, catalog, ctx, state)
        }
        PhysicalPlan::CTE(cte) => build_cte(plan, cte, catalog, ctx, state),
        PhysicalPlan::CTETable(table) => build_cte_table(plan, table, state, ctx),
        // Go `executorBuilder.buildShow` / `buildShowDDLJobs`: a `ShowExec` /
        // `ShowDDLJobsExec` whose rows the session supplied for this node.
        PhysicalPlan::Show(_) | PhysicalPlan::ShowDDLJobs(_) => {
            let rows = ctx
                .show_retrieval()
                .rows(plan.base().base.id())
                .ok_or_else(|| DriverError::unsupported("SHOW rows were not fetched"))?;
            Ok(Box::new(crate::mem_table::MemTableSourceExec::new(
                meta(ctx, plan, plan_schema(plan)?),
                rows.as_ref().clone(),
            )) as Box<dyn Executor>)
        }
        // Go `executorBuilder.buildCalcFoundRows`: the data child, then the
        // count child, both of the statement's one build.
        PhysicalPlan::CalcFoundRows(_) => {
            let [data_plan, count_plan] = plan.children() else {
                return Err(DriverError::unsupported("CalcFoundRows needs a data and a count child"));
            };
            let data = build_with_state(data_plan, catalog, ctx, state)?;
            let count = build_with_state(count_plan, catalog, ctx, state)?;
            // Go `StmtCtx.CTEStorageMap`: the producers both builds set up.
            let cte_producers = state.cte_storages.producers();
            let schema = data.schema().clone();
            Ok(Box::new(crate::calc_found_rows::CalcFoundRowsExec::new(
                meta(ctx, plan, schema),
                data,
                count,
                cte_producers,
            )) as Box<dyn Executor>)
        }
        _ => Err(DriverError::unsupported(format!(
            "physical executor construction for {} is not implemented",
            plan.base().base.tp()
        ))),
    }?;
    Ok(state.meter(plan, executor, ctx.statement_memory()))
}

/// Go `buildMemTableReader(ctx, us, x.kvRanges).getMemRowsIter(ctx)`: the
/// buffered rows of the open `TableReaderExecutor` below a union scan, over
/// its `kvRanges` and `columns`, filtered by the union scan's conditions
/// without virtual columns and sorted by its `compareExec` when the order
/// needs it.
fn build_mem_table_reader(
    mem_buf_snap: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    table: tidb_model::GoShared<tidb_model::TableInfo>,
    conditions: Vec<tidb_expr::expression::Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<crate::union_scan::BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &crate::union_scan::CompareExec| {
        // Go `UnionScanExec.open`'s `*TableReaderExecutor` and `*MPPGather`
        // arms: the reader's `columns` over its `kvRanges`.
        let reader = child
            .union_scan_reader()
            .ok_or_else(|| crate::ExecError::internal("unexpected union scan children"))?;
        let (columns, kv_ranges) = if let Some(reader) = reader.downcast_ref::<crate::table_reader::TableReaderExecutor>() {
            (reader.columns(), reader.kv_ranges())
        } else if let Some(gather) = reader.downcast_ref::<crate::mpp_gather::MppGather>() {
            (gather.columns(), gather.kv_ranges())
        } else {
            return Err(crate::ExecError::internal("unexpected union scan children"));
        };
        let decoder = crate::mem_reader::MemTableDecoder::new(&table.read(), columns, ctx.location());
        let kv_ranges = kv_ranges
            .iter()
            .map(|range| (range.start_key.clone(), range.end_key.clone()))
            .collect();
        let mut mem_reader = crate::mem_reader::MemTableReader::new(
            decoder,
            kv_ranges,
            conditions.clone(),
            ctx.clone(),
            compare.desc,
            keep_order,
            compare.need_extra_sorting,
        );
        let rows = mem_reader
            .get_mem_rows(&*mem_buf_snap, Some(compare))
            .map_err(crate::union_scan::from_mem_reader_error)?;
        Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(rows)) as Box<dyn crate::mem_reader::MemRowsIter>)
    }))
}

/// Go `IndexMergeReaderExecutor.buildPartialWorkerKVRanges` over the
/// reader's plan: each partial's range groups over the tables it reads --
/// a global index its table, a dynamically pruned partitioned table its
/// pruned partitions (`prunedPartitions`), else the scan's table.
fn build_partial_worker_kv_ranges(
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
                            if table_info.is_common_handle {
                                tidb_distsql::common_handle_ranges_to_kv_ranges(Some(&zone), pid, ranges)
                            } else {
                                tidb_distsql::table_ranges_to_kv_ranges(pid, ranges)
                            }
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

/// Go `buildMemIndexMergeReader(ctx, us, x).getMemRowsIter(ctx)`: the
/// handles each partial's mem reader finds in the buffer over its
/// `partialWorkerKVRanges` (a union keeps them all, an intersection those
/// every partial found), then the buffered rows of those handles decoded to
/// the reader's `columns` under the union scan's conditions, ordered when the
/// read keeps order.
#[allow(clippy::too_many_arguments)]
fn build_mem_index_merge_reader(
    mem_buf_snap: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    table: &crate::TableCommon,
    merge: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    conditions: Vec<tidb_expr::expression::Expression>,
    schema: &Schema,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<crate::union_scan::BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let table_meta = table.meta();
    let table_info = table.read_meta();
    // Under static pruning the reader's table is one partition.
    let (columns, physical_table_id) = merge
        .table_plan
        .as_deref()
        .and_then(embedded_table_scan)
        .map(|scan| (scan.columns.clone(), scan.physical_table_id))
        .ok_or_else(|| DriverError::unsupported("an index merge's table plan has no table scan"))?;
    // Go `partitionTableMode`, `prunedPartitions` and a global index's
    // `partitionIDMap`.
    let pruned_partitions = if table_info.get_partition_info().is_some() && !ctx.static_partition_prune() {
        Some(
            crate::index_reader::get_partition_ids_after_pruning(catalog, &table_info, merge.plan_part_info.as_deref(), ctx)
                .map_err(DriverError::Exec)?,
        )
    } else {
        None
    };
    let partition_mode = pruned_partitions.is_some();
    let mut partition_id_map = std::collections::BTreeSet::new();
    let mut partial_readers = Vec::with_capacity(merge.partial_plans_raw.len());
    for partial in &merge.partial_plans_raw {
        if let Some(scan) = embedded_index_scan(partial) {
            let index = table_info
                .indices
                .iter_deref()
                .find(|index| index.read().id == scan.index_id)
                .map(|index| index.read().clone())
                .ok_or_else(|| DriverError::unsupported("an index-merge partial's index is absent from its table"))?;
            if index.global {
                if let Some(partitions) = &pruned_partitions {
                    partition_id_map.extend(partitions.iter().copied());
                }
            }
            let meta = crate::mem_reader::IndexDecodeMeta::new(&table_info, &index, tidb_datatype::new_collation_enabled());
            let output_offset = vec![meta.index_columns];
            partial_readers.push((Some((meta, output_offset)), scan.desc));
        } else {
            let scan = embedded_table_scan(partial)
                .ok_or_else(|| DriverError::unsupported("an index-merge partial has no scan"))?;
            partial_readers.push((None, scan.desc));
        }
    }
    let partial_kv_ranges: Vec<Vec<(i64, Vec<crate::mem_reader::MemKeyRange>)>> =
        build_partial_worker_kv_ranges(merge, &table_info, pruned_partitions.as_deref(), ctx)?
            .into_iter()
            .map(|groups| {
                groups
                    .into_iter()
                    .map(|(pid, ranges)| (pid, ranges.into_iter().map(|range| (range.start_key, range.end_key)).collect()))
                    .collect()
            })
            .collect();
    let is_intersection = merge.is_intersection_type;
    let ctx = ctx.clone();
    Ok(Box::new(move |_child: &mut dyn Executor, compare: &crate::union_scan::CompareExec| {
        let readers = partial_readers
            .iter()
            .map(|(index, desc)| match index {
                Some((meta, output_offset)) => crate::mem_reader::MemReader::Index(Box::new(crate::mem_reader::MemIndexReader::new(
                    meta.clone(),
                    Vec::new(),
                    output_offset.clone(),
                    None,
                    partition_id_map.clone(),
                    Vec::new(),
                    ctx.clone(),
                    ctx.location(),
                    *desc,
                    false,
                    false,
                ))),
                None => crate::mem_reader::MemReader::Table(Box::new(crate::mem_reader::MemTableReader::new(
                    crate::mem_reader::MemTableDecoder::new(&table_meta.read(), &columns, ctx.location()),
                    Vec::new(),
                    conditions.clone(),
                    ctx.clone(),
                    false,
                    false,
                    false,
                ))),
            })
            .collect();
        let mut merge_reader = crate::mem_reader::MemIndexMergeReader::new(
            readers,
            partial_kv_ranges.clone(),
            is_intersection,
            partition_mode,
            keep_order,
        );
        let handles = merge_reader.get_handles(&*mem_buf_snap).map_err(crate::union_scan::from_mem_reader_error)?;
        if handles.is_empty() {
            return Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(Vec::new())) as Box<dyn crate::mem_reader::MemRowsIter>);
        }
        let handles = handles
            .into_iter()
            .map(|handle| {
                let inner = match handle.handle {
                    tidb_table::tables::TableHandle::Int(value) => tidb_kv::Handle::Int(tidb_kv::IntHandle::new(value)),
                    tidb_table::tables::TableHandle::Common(encoded) => tidb_kv::CommonHandle::new(encoded)
                        .map(tidb_kv::Handle::Common)
                        .map_err(|error| crate::ExecError::internal(format!("{error:?}")))?,
                };
                Ok(match handle.partition_id {
                    Some(partition_id) => tidb_kv::Handle::Partition(tidb_kv::PartitionHandle::new(partition_id, Some(inner))),
                    None => inner,
                })
            })
            .collect::<Result<Vec<_>, crate::ExecError>>()?;
        // Go: a partition handle's `tid` is useless, so 0.
        let (tbl_kv_ranges, _) =
            tidb_distsql::table_handles_to_kv_ranges(if partition_mode { 0 } else { physical_table_id }, &handles);
        // Go's memTableReader here keeps no order; the merge sorts.
        let mut mem_tbl_reader = crate::mem_reader::MemTableReader::new(
            crate::mem_reader::MemTableDecoder::new(&table_meta.read(), &columns, ctx.location()),
            tbl_kv_ranges.into_iter().map(|range| (range.start_key, range.end_key)).collect(),
            conditions.clone(),
            ctx.clone(),
            false,
            false,
            false,
        );
        let mut rows = mem_tbl_reader.get_mem_rows(&*mem_buf_snap, None).map_err(crate::union_scan::from_mem_reader_error)?;
        merge_reader.sort_rows_if_needed(&mut rows, Some(compare)).map_err(crate::union_scan::from_mem_reader_error)?;
        Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(rows)) as Box<dyn crate::mem_reader::MemRowsIter>)
    }))
}

/// Go `buildMemIndexReader(ctx, us, x).getMemRowsIter(ctx)`: the buffered
/// entries of the index the open `IndexReaderExecutor` below a union scan
/// reads, over its `kvRanges`, each decoded to its `outputColumns`.
fn build_mem_index_reader(
    mem_buf_snap: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    table: &tidb_model::TableInfo,
    index_id: i64,
    conditions: Vec<tidb_expr::expression::Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<crate::union_scan::BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let index = table
        .indices
        .iter_deref()
        .find(|index| index.read().id == index_id)
        .map(|index| index.read().clone())
        .ok_or_else(|| DriverError::unsupported("a union scan's index is absent from its table"))?;
    let meta = crate::mem_reader::IndexDecodeMeta::new(table, &index, tidb_datatype::new_collation_enabled());
    // Go `us.physTblIDIdx`: the last `_tidb_tid` column.
    let phys_tbl_id_idx =
        schema.columns.iter().rposition(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID);
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &crate::union_scan::CompareExec| {
        let reader = child
            .union_scan_reader()
            .and_then(|reader| reader.downcast_mut::<crate::index_reader::IndexReaderExecutor>())
            .ok_or_else(|| crate::ExecError::internal("unexpected union scan children"))?;
        let (kv_ranges, output_offsets) = reader.kv_ranges_and_output_offsets();
        let mut mem_reader = crate::mem_reader::MemIndexReader::new(
            meta.clone(),
            kv_ranges.iter().map(|range| (range.start_key.clone(), range.end_key.clone())).collect(),
            output_offsets.iter().map(|offset| *offset as usize).collect(),
            phys_tbl_id_idx,
            // Go `us.partitionIDMap = x.partitionIDMap`.
            reader.partition_id_map().clone(),
            conditions.clone(),
            ctx.clone(),
            ctx.location(),
            compare.desc,
            keep_order,
            compare.need_extra_sorting,
        );
        let rows = mem_reader
            .get_mem_rows(&*mem_buf_snap, Some(compare))
            .map_err(crate::union_scan::from_mem_reader_error)?;
        Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(rows)) as Box<dyn crate::mem_reader::MemRowsIter>)
    }))
}

/// Go `buildMemIndexLookUpReader(ctx, us, x).getMemRowsIter(ctx)`: the
/// handles of the buffered entries of the index the open
/// `IndexLookUpExecutor` below a union scan reads (over each of its
/// `groupedKVRanges`), then the buffered rows of those handles, decoded over
/// its `columns`.
fn build_mem_index_lookup_reader(
    mem_buf_snap: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    table: tidb_model::GoShared<tidb_model::TableInfo>,
    index_id: i64,
    conditions: Vec<tidb_expr::expression::Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<crate::union_scan::BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let index = table
        .read()
        .indices
        .iter_deref()
        .find(|index| index.read().id == index_id)
        .map(|index| index.read().clone())
        .ok_or_else(|| DriverError::unsupported("a union scan's index is absent from its table"))?;
    let meta = crate::mem_reader::IndexDecodeMeta::new(&table.read(), &index, tidb_datatype::new_collation_enabled());
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &crate::union_scan::CompareExec| {
        let reader = child
            .union_scan_reader()
            .and_then(|reader| reader.downcast_mut::<crate::index_lookup::IndexLookUpExecutor>())
            .ok_or_else(|| crate::ExecError::internal("unexpected union scan children"))?;
        let partition_id_map = reader.partition_id_map().clone();
        let (groups, columns) = reader.grouped_kv_ranges_and_columns();
        // Go's `memIdxReader`: the index entries' handles (`outputOffset`
        // is the handle's), no conditions, ascending, a global index's of
        // the union scan's `partitionIDMap`.
        let mut idx_reader = crate::mem_reader::MemIndexReader::new(
            meta.clone(),
            Vec::new(),
            vec![meta.index_columns],
            None,
            partition_id_map,
            Vec::new(),
            ctx.clone(),
            ctx.location(),
            false,
            false,
            false,
        );
        let mut tbl_kv_ranges = Vec::new();
        let mut num_handles = 0;
        for (physical_table_id, ranges) in groups {
            idx_reader.set_kv_ranges(ranges.iter().map(|range| (range.start_key.clone(), range.end_key.clone())).collect());
            let handles = idx_reader.get_mem_rows_handle(&*mem_buf_snap).map_err(crate::union_scan::from_mem_reader_error)?;
            if handles.is_empty() {
                continue;
            }
            num_handles += handles.len();
            // A global index's handle is Go's `PartitionHandle`, whose rows
            // `TableHandlesToKVRanges` reads in its partition.
            let handles = handles
                .into_iter()
                .map(|handle| {
                    let inner = match handle.handle {
                        tidb_table::tables::TableHandle::Int(value) => tidb_kv::Handle::Int(tidb_kv::IntHandle::new(value)),
                        tidb_table::tables::TableHandle::Common(encoded) => tidb_kv::CommonHandle::new(encoded)
                            .map(tidb_kv::Handle::Common)
                            .map_err(|error| crate::ExecError::internal(format!("{error:?}")))?,
                    };
                    Ok(match handle.partition_id {
                        Some(partition_id) => tidb_kv::Handle::Partition(tidb_kv::PartitionHandle::new(partition_id, Some(inner))),
                        None => inner,
                    })
                })
                .collect::<Result<Vec<_>, crate::ExecError>>()?;
            let (ranges, _) = tidb_distsql::table_handles_to_kv_ranges(physical_table_id, &handles);
            tbl_kv_ranges.extend(ranges.into_iter().map(|range| (range.start_key, range.end_key)));
        }
        if num_handles == 0 {
            return Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(Vec::new())) as Box<dyn crate::mem_reader::MemRowsIter>);
        }
        // Go reverses the ranges for a descending read; `MemTableReader::new`
        // does that.
        let decoder = crate::mem_reader::MemTableDecoder::new(&table.read(), columns, ctx.location());
        let mut mem_reader = crate::mem_reader::MemTableReader::new(
            decoder,
            tbl_kv_ranges,
            conditions.clone(),
            ctx.clone(),
            compare.desc,
            keep_order,
            compare.need_extra_sorting,
        );
        let rows = mem_reader.get_mem_rows(&*mem_buf_snap, Some(compare)).map_err(crate::union_scan::from_mem_reader_error)?;
        Ok(Box::new(crate::mem_reader::DefaultRowsIter::new(rows)) as Box<dyn crate::mem_reader::MemRowsIter>)
    }))
}

/// The reader a `UnionScanExec` merges with the transaction's buffered rows:
/// Go `buildUnionScanFromReader`'s `reader.(type)` arms.
struct UnionScanReader {
    /// The table the reader scans (a dynamic partition read names the
    /// partitioned table; its rows carry `_tidb_tid`).
    table_id: i64,
    /// The index an index reader or lookup scans.
    index_id: Option<i64>,
    /// Go `keepOrder`.
    keep_order: bool,
    /// Go `desc`.
    desc: bool,
    /// Go `collectColIdxFromByItems`' input: the plan column ids of the
    /// reader's `byItems`, whose rows the union scan then sorts by
    /// (`needExtraSorting`). Empty when the reader has none.
    by_item_columns: Vec<i64>,
}

/// Go `collectColIdxFromByItems`'s input: the plan column identity
/// (`unique_id`) of each item. A
/// non-column item is Go's "Not support non-column in orderBy pushed down".
fn by_item_column_ids(
    items: &[tidb_expression_aggregation::ByItems],
) -> Result<Vec<i64>, DriverError> {
    items
        .iter()
        .map(|item| match &item.expr {
            tidb_expr::expression::Expression::Column(column) => Ok(column.unique_id),
            _ => Err(DriverError::unsupported(
                "Not support non-column in orderBy pushed down",
            )),
        })
        .collect()
}

fn union_scan_reader(plan: &PhysicalPlan) -> Result<Option<UnionScanReader>, DriverError> {
    Ok(match plan {
        PhysicalPlan::TableReader(reader)
            if reader.store_type != tidb_kv::store_type::StoreType::TiDb =>
        {
            let Some(scan) = reader.table_plan.as_deref().and_then(embedded_table_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: None,
                keep_order: scan.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexReader(reader) => {
            let Some(scan) = reader.index_plan.as_deref().and_then(embedded_index_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: Some(scan.index_id),
                keep_order: scan.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            let Some(scan) = reader.index_plan.as_deref().and_then(embedded_index_scan) else {
                return Ok(None);
            };
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: Some(scan.index_id),
                keep_order: reader.keep_order,
                desc: scan.desc,
                by_item_columns: by_item_column_ids(&scan.by_items)?,
            })
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            let Some(scan) = reader.table_plan.as_deref().and_then(embedded_table_scan) else {
                return Ok(None);
            };
            // Go `buildUnionScanFromReader`: an index merge with `byItems`
            // keeps `keepOrder`, takes `desc` from the first item and sorts
            // by the items' columns.
            let mut keep_order = false;
            let mut desc = false;
            let mut by_item_columns = Vec::new();
            if let Some(first) = reader.by_items.first() {
                keep_order = reader.keep_order;
                desc = first.desc;
                by_item_columns = by_item_column_ids(&reader.by_items)?;
            }
            Some(UnionScanReader {
                table_id: scan.physical_table_id,
                index_id: None,
                keep_order,
                desc,
                by_item_columns,
            })
        }
        _ => None,
    })
}

/// Go `buildUnionScanExec` / `buildUnionScanFromReader`: the reader below
/// reads the statement's snapshot, and `UnionScanExec` merges it with the
/// transaction's buffered rows of the same key ranges. Go's mem readers
/// (`buildMemTableReader` and its index siblings) decode the membuffer
/// entries as the reader decodes coprocessor rows; this tier builds that mem
/// reader as the same reader over the buffered entries, copied when the
/// statement starts ([`tidb_kv::mem_buffer::MemBufferSnapshot`]).
///
/// A point read, a dual or a sample is returned as is (Go: they handle the
/// buffer themselves or read disk only). A backend without a separate
/// snapshot keeps its merged reader, as does a reader shape Go's builder has
/// no arm for.
/// Go `executorBuilder.getCacheTable` / `UnionScanExec.handleCachedTable`:
/// the rows of a cached table whose lease covers the statement's read ts. A
/// read outside it takes the read lock (and loads the copy) in the
/// background, unless the statement writes the table -- `lock_in_insert`
/// false is `getCacheTable`'s INSERT exception -- or only explains.
fn cached_table_data(
    table: &tidb_table::tables::TableCommon,
    ctx: &crate::StmtContext,
    lock_in_insert: bool,
) -> Option<Arc<tidb_kv::mem_buffer::MemBufferSnapshot>> {
    if table.cache_status() != tidb_model::TableCacheStatusType::ENABLE {
        return None;
    }
    let cached = table.cached_table()?;
    let store = crate::statement_store(ctx);
    let start_ts = store.start_ts();
    let lease_duration = std::time::Duration::from_secs(
        tidb_vardef::TABLE_CACHE_LEASE
            .load(std::sync::atomic::Ordering::SeqCst)
            .max(0) as u64,
    );
    let (data, loading) = cached.try_read_from_cache(start_ts, lease_duration);
    if let Some(data) = data {
        ctx.set_read_from_table_cache();
        return Some(data);
    }
    let writes_table = match ctx.statement_class() {
        crate::StatementClass::Update
        | crate::StatementClass::Delete => true,
        crate::StatementClass::Insert => lock_in_insert,
        _ => false,
    };
    if !loading && !writes_table && !ctx.in_explain_stmt() {
        if let Some(kv_storage) = store.kv_storage() {
            cached.update_lock_for_read(kv_storage, start_ts, lease_duration);
        }
    }
    None
}

/// Go `UnionIter(memBuffer, cacheTable)`: the buffer's entries over the
/// cached rows, its tombstones hiding theirs.
fn union_cache_under_buffer(
    cache: &tidb_kv::mem_buffer::MemBufferSnapshot,
    buffer: &tidb_kv::mem_buffer::MemBufferSnapshot,
) -> Arc<tidb_kv::mem_buffer::MemBufferSnapshot> {
    let mut entries = cache.entries.clone();
    entries.extend(buffer.entries.iter().map(|(key, value)| (key.clone(), value.clone())));
    Arc::new(tidb_kv::mem_buffer::MemBufferSnapshot { entries })
}

/// Go `getSnapIter`'s `TemporaryTableData`: the session's temporary-table
/// entries over `ranges`, when the session has any.
fn temporary_table_snapshot(
    ctx: &crate::StmtContext,
    ranges: &[(tidb_kv::Key, tidb_kv::Key)],
) -> Result<Option<Arc<tidb_kv::mem_buffer::MemBufferSnapshot>>, DriverError> {
    let Some(data) = ctx.temporary_table_data() else {
        return Ok(None);
    };
    let storage_err = |error: tidb_kv::storage::StorageError| DriverError::unsupported(format!("{error:?}"));
    let mut data = data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut entries = std::collections::BTreeMap::new();
    for (start, end) in ranges {
        let mut iter = data.iter(Some(start), Some(end)).map_err(storage_err)?;
        while iter.valid() {
            entries.insert(iter.key().as_bytes().to_vec(), iter.value().to_vec());
            iter.next().map_err(storage_err)?;
        }
        iter.close();
    }
    Ok(Some(Arc::new(tidb_kv::mem_buffer::MemBufferSnapshot { entries })))
}

/// Go `validateCachedTableSchema`.
fn validate_cached_table_schema(schema: &tidb_expr::schema::Schema) -> Result<(), DriverError> {
    if schema.columns.iter().any(|column| column.id == tidb_model::column::EXTRA_COMMIT_TS_ID) {
        return Err(DriverError::from(tidb_terror::MysqlError::from_terror(
            &tidb_table::table_errors::ERR_OPT_ON_CACHE_TABLE
                .gen_with_stack_by_args(&[tidb_model::column::EXTRA_COMMIT_TS_NAME.into()]),
        )));
    }
    Ok(())
}

/// What Go's `buildUnionScanFromReader` and `UnionScanExec.open` read
/// besides the reader: its descriptor and table, the handle columns'
/// offsets, the statement's buffer, and the buffer over the snapshot Go's
/// `getSnapIter` unions under it (temporary table data or the table's
/// cache).
struct UnionScanSource {
    reader: UnionScanReader,
    table: Arc<tidb_table::tables::TableCommon>,
    handle_offsets: Vec<usize>,
    snapshot: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    cache_table: Option<Arc<tidb_kv::mem_buffer::MemBufferSnapshot>>,
    mem_snapshot: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
}

/// The [`UnionScanSource`] of a union scan over `reader_plan`, or `None`
/// when the union scan reads the merged storage's reader.
fn union_scan_source(
    plan: &PhysicalPlan,
    union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    reader_plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Option<UnionScanSource>, DriverError> {
    let Some(reader) = union_scan_reader(reader_plan)? else {
        return Ok(None);
    };
    let table = catalog
        .physical_kv_table_by_id(reader.table_id)
        .ok_or_else(|| {
            DriverError::unsupported("a union scan's table ID is absent from the catalog")
        })?;
    let schema = plan_schema(plan)?;
    let handle_offsets = union_scan
        .handle_cols
        .iter()
        .map(|column| usize::try_from(schema.column_index(column)).ok())
        .collect::<Option<Vec<_>>>();
    let Some(handle_offsets) = handle_offsets else {
        return Ok(None);
    };
    if handle_offsets.is_empty() || crate::statement_store_ref(ctx).snapshot_reader().is_none() {
        return Ok(None);
    }
    // The buffered entries of every physical table the reader can reach,
    // and of the logical table a global index is keyed under.
    let mut physical_ids = table.record_physical_ids();
    physical_ids.push(table.table_id());
    physical_ids.push(reader.table_id);
    physical_ids.sort_unstable();
    physical_ids.dedup();
    let ranges = physical_ids
        .iter()
        .map(|id| {
            (
                tidb_kv::Key::from_bytes(tidb_tablecodec::table_key::encode_table_prefix(*id)),
                tidb_kv::Key::from_bytes(tidb_tablecodec::table_key::encode_table_prefix(
                    id.saturating_add(1),
                )),
            )
        })
        .collect::<Vec<_>>();
    let snapshot = crate::statement_store(ctx).mem_buffer_snapshot(&ranges).ok_or_else(|| {
        DriverError::unsupported("a union scan's storage has no membuffer to read")
    })?;
    // Go `handleCachedTable`: a cached table read inside its lease reads the
    // in-memory copy, which `getSnapIter` unions under the buffer, and its
    // reader is a dummy (`setDummy`); its schema may not hold the commit
    // timestamp.
    if table.cache_status() == tidb_model::TableCacheStatusType::ENABLE {
        validate_cached_table_schema(&*plan_schema(plan)?)?;
    }
    let cache_table = cached_table_data(&table, ctx, true);
    // Go `getSnapIter`: the session's temporary table data, when it has any,
    // or else the table's cache, read under the buffer.
    let temporary_table_data = temporary_table_snapshot(ctx, &ranges)?;
    let mem_snapshot = match temporary_table_data.as_ref().or(cache_table.as_ref()) {
        Some(snap_cache) => union_cache_under_buffer(snap_cache, &snapshot),
        None => Arc::clone(&snapshot),
    };
    Ok(Some(UnionScanSource { reader, table, handle_offsets, snapshot, cache_table, mem_snapshot }))
}

/// Go `buildUnionScanFromReader`: the union scan over `child`, the reader
/// built for `reader_plan` (or, off Go's readers, `mem_reader` reading the
/// buffer).
fn build_union_scan_from_reader(
    plan: &PhysicalPlan,
    union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    reader_plan: &PhysicalPlan,
    source: UnionScanSource,
    child: Box<dyn Executor>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::union_scan::UnionScanExec<crate::StmtContext>, DriverError> {
    let UnionScanSource { reader, table, handle_offsets, snapshot, cache_table, mem_snapshot } = source;
    let schema = child.schema().clone();
    if schema.len() != plan_schema(plan)?.len() {
        return Err(DriverError::unsupported(
            "a union scan's reader does not produce the union scan's columns",
        ));
    }
    let types = child.ret_field_types().to_vec();
    let collators = types
        .iter()
        .map(|field_type| field_type.collation())
        .collect::<Vec<_>>();
    // Go `usedIndex`: an index reader's or lookup's rows are ordered by its
    // index columns, located in the reader's columns by name; a table read
    // by its handle alone (Go's `byItems` arms have no counterpart here).
    let by_item_used_index = reader
        .by_item_columns
        .iter()
        .filter_map(|id| {
            schema
                .columns
                .iter()
                .position(|column| column.unique_id == *id)
        })
        .collect::<Vec<_>>();
    let need_extra_sorting = !reader.by_item_columns.is_empty();
    let used_index = reader
        .index_id
        .and_then(|index_id| table.indexes().iter().find(|index| index.read().id == index_id))
        .map(|index| {
            index
                .column_offsets
                .iter()
                .filter_map(|offset| {
                    let id = table.columns().get(*offset)?.read().id;
                    schema.columns.iter().position(|column| column.id == id)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    // Go `usedIndex = colIdxes` for an index merge with `byItems`.
    let used_index = if need_extra_sorting {
        by_item_used_index
    } else {
        used_index
    };
    // Go `us.handleCols = v.HandleCols`, its columns at their offsets in
    // the reader's row.
    let handle_columns = union_scan
        .handle_cols
        .iter()
        .zip(&handle_offsets)
        .map(|(column, offset)| {
            let mut column = column.clone();
            column.index = *offset as i64;
            column.ret_type = Some(tidb_datatype::SharedFieldType::new(types[*offset].clone()));
            column
        })
        .collect::<Vec<_>>();
    let handle_cols = exec_handle_cols(&table.meta(), handle_columns)?;
    let conditions_with_vir_col = union_scan
        .conditions
        .iter()
        .filter(|condition| {
            tidb_expr::expr_util::predicates::contain_virtual_column(std::slice::from_ref(
                condition,
            ))
        })
        .cloned()
        .collect::<Vec<_>>();
    let conditions_with_vir_col = resolve_expressions(&conditions_with_vir_col, &schema)?;
    let columns = schema
        .columns
        .iter()
        .zip(&types)
        .map(|(column, field_type)| crate::union_scan::UnionScanColumn {
            id: column.id,
            name: column
                .orig_name
                .rsplit('.')
                .next()
                .unwrap_or_default()
                .to_owned(),
            field_type: field_type.clone(),
        })
        .collect();
    // Go `us.virtualColumnIndex = x.virtualColumnIndex` (or
    // `buildVirtualColumnIndex(us.Schema(), us.columns)`): the mem reader
    // decodes the stored columns, and the union scan evaluates the virtual
    // ones over every row it returns.
    let table_plan = match reader_plan {
        PhysicalPlan::TableReader(table_reader) => table_reader.table_plan.as_deref(),
        PhysicalPlan::IndexLookUpReader(lookup) => lookup.table_plan.as_deref(),
        PhysicalPlan::IndexMergeReader(merge) => merge.table_plan.as_deref(),
        _ => None,
    };
    let virtual_column_index = table_plan
        .and_then(embedded_table_scan)
        .map(|ts| crate::mpp_gather::build_virtual_column_info(&schema, &ts.columns).0)
        .unwrap_or_default();
    let union_scan_conditions: Vec<tidb_expr::expression::Expression> = union_scan
        .conditions
        .iter()
        .filter(|condition| {
            !tidb_expr::expr_util::predicates::contain_virtual_column(std::slice::from_ref(condition))
        })
        .cloned()
        .collect();
    // Go `UnionScanExec.open`'s mem reader of the reader below it.
    let build_added_rows = match reader_plan {
        PhysicalPlan::IndexMergeReader(merge) => build_mem_index_merge_reader(
            Arc::clone(&mem_snapshot),
            &table,
            merge,
            union_scan_conditions,
            &schema,
            catalog,
            ctx,
            reader.keep_order,
        )?,
        PhysicalPlan::IndexLookUpReader(_) => build_mem_index_lookup_reader(
            Arc::clone(&mem_snapshot),
            table.meta(),
            reader.index_id.ok_or_else(|| DriverError::unsupported("an index lookup's union scan has no index"))?,
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
        PhysicalPlan::IndexReader(_) => build_mem_index_reader(
            Arc::clone(&mem_snapshot),
            &table.read_meta(),
            reader.index_id.ok_or_else(|| DriverError::unsupported("an index reader's union scan has no index"))?,
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
        _ => build_mem_table_reader(
            Arc::clone(&mem_snapshot),
            table.meta(),
            union_scan_conditions,
            &schema,
            ctx,
            reader.keep_order,
        )?,
    };
    Ok(crate::union_scan::UnionScanExec::new(
        crate::union_scan::UnionScanSpec {
            meta: meta(ctx, plan, schema),
            child,
            mem_buf_snap: Box::new(snapshot),
            added_rows_iter: Box::new(crate::mem_reader::DefaultRowsIter::new(Vec::new())),
            build_added_rows: Some(build_added_rows),
            conditions_with_vir_col,
            columns,
            table_record_id: reader.table_id,
            virtual_column_index,
            cache_table: cache_table.is_some(),
            partition_id_map: std::collections::BTreeSet::new(),
            keep_order: reader.keep_order,
            compare_exec: crate::union_scan::CompareExec {
                collators,
                used_index,
                desc: reader.desc,
                need_extra_sorting,
                handle_cols,
            },
            ctx: ctx.clone(),
            stmt: ctx.clone(),
        },
    ))
}

fn build_union_scan(
    plan: &PhysicalPlan,
    union_scan: &tidb_planner_core_operator_physicalop::PhysicalUnionScan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    state: &mut BuildState,
) -> Result<Box<dyn Executor>, DriverError> {
    let child_plan = only_child(plan)?;
    // Go: "If the push-downed condition contains virtual column, we may
    // build a selection upon reader."
    let reader_plan = match child_plan {
        PhysicalPlan::Selection(_) => only_child(child_plan)?,
        other => other,
    };
    if matches!(
        reader_plan,
        PhysicalPlan::PointGet(_)
            | PhysicalPlan::BatchPointGet(_)
            | PhysicalPlan::TableDual(_)
            | PhysicalPlan::TableSample(_)
    ) {
        return build_with_state(child_plan, catalog, ctx, state);
    }
    let Some(source) = union_scan_source(plan, union_scan, reader_plan, catalog, ctx)? else {
        return Err(DriverError::unsupported(format!("unexpected operator {} under UnionScan", reader_plan.tp())));
    };
    // Go `handleCachedTable`: the reader is a dummy that only provides its KV
    // ranges, and the mem reader reads the cache under the buffer.
    let previous = std::mem::replace(&mut state.dummy_reader, source.cache_table.is_some());
    let child = build_with_state(child_plan, catalog, ctx, state);
    state.dummy_reader = previous;
    let mut child = child?;
    // Go `buildUnionScanFromReader`: a reader that pruned all partitions into a
    // `TableDualExec` produces no rows, so skip UnionScan and return it directly.
    if child
        .union_scan_reader()
        .is_some_and(|reader| reader.is::<crate::table_dual::TableDualExec>())
    {
        return Ok(child);
    }
    Ok(Box::new(build_union_scan_from_reader(plan, union_scan, reader_plan, source, child, catalog, ctx)?))
}

pub(super) fn build(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    // Go `executorBuilder.getSnapshotTS`: a reader outside a locking subtree
    // (and outside insert / update / delete) reads at the statement's read
    // timestamp; [`PhysicalPlan::Lock`] returns its subtree to the for-update
    // one.
    let read_ctx = ctx.statement_read_view();
    let ctx = read_ctx.as_ref().unwrap_or(ctx);
    let mut state = BuildState {
        projection_workers_allowed: true,
        ..BuildState::default()
    };
    let child = build_with_state(plan, catalog, ctx, &mut state)?;
    let output = plan_schema(plan)?;
    if output.len() != child.schema().len() {
        let expressions = output
            .columns
            .iter()
            .map(|column| {
                position_in_child(column, child.schema())
                    .map(|at| Expression::Column(child.schema().columns[at].clone()))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                DriverError::unsupported("root output column is absent from executor")
            })?;
        return Ok(checked_executor(
            Box::new(ProjectionExec::new(
                meta(ctx, plan, output),
                expressions,
                child,
                ctx.clone(),
            )),
            ctx.statement_memory(),
        ));
    }
    Ok(child)
}

fn schema_column_name(column: &Column, ordinal: usize) -> String {
    column
        .orig_name
        .rsplit('.')
        .find(|part| !part.is_empty())
        .map_or_else(|| format!("Column#{}", ordinal + 1), str::to_owned)
}

fn result_columns(
    select: &tidb_ast::SelectStmt,
    schema: &Schema,
    output_names: &[tidb_datatype::FieldName],
) -> super::record_set::ResultColumns {
    let fields = select.fields.fields();
    // Without a wildcard each expression names its own column. A wildcard's
    // name is not in the AST: it belongs to the relation the `*` expands to.
    // Go reads it from the logical plan's `OutputNames` captured before
    // optimization (`planner/optimize.go:525`), because projection
    // elimination can leave the physical root without the naming projection.
    let expressions = fields.iter().filter(|field| matches!(field, tidb_ast::SelectField::Expr { .. })).count();
    let mut expression_names = (expressions == schema.len()).then(|| {
        fields.iter().enumerate().filter_map(|(index, field)| match field {
            tidb_ast::SelectField::Expr { expr, alias } => Some(match alias {
                Some(alias) => alias.to_string(),
                None => super::default_field_display_name(&select.fields, index, expr),
            }),
            tidb_ast::SelectField::Wildcard(_) => None,
        })
    });
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = expression_names.as_mut().and_then(Iterator::next).unwrap_or_else(|| {
                output_names
                    .get(index)
                    .map(|field| field.names.column.original.to_string())
                    .filter(|name| !name.is_empty())
                    .unwrap_or_else(|| schema_column_name(column, index))
            });
            let field_type = column
                .ret_type
                .as_deref()
                .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone);
            (name, field_type)
        })
        .collect()
}

/// Go's `Plan.OutputNames`: a node that produces no names of its own (a
/// `Sort`, `TopN`, `Limit` or `Selection` above a set operation) answers its
/// first child's, so the result columns keep what the query wrote.
fn forwarded_output_names(plan: &PhysicalPlan) -> &[tidb_datatype::FieldName] {
    let mut node = plan;
    loop {
        let names = node.base().base.output_names();
        match node.children().first() {
            Some(child) if names.is_empty() => node = child,
            _ => return names,
        }
    }
}

/// [`forwarded_output_names`], shared with the plan rather than copied.
fn forwarded_output_names_shared(plan: &PhysicalPlan) -> tidb_datatype::OutputNames {
    let mut node = plan;
    loop {
        let base = &node.base().base;
        match node.children().first() {
            Some(child) if base.output_names().is_empty() => node = child,
            _ => {
                return base
                    .output_names_shared()
                    .map(|names| tidb_datatype::OutputNames::shared(names.clone()))
                    .unwrap_or_default()
            }
        }
    }
}

fn physical_result_columns(names: &[tidb_datatype::FieldName], schema: &Schema) -> super::record_set::ResultColumns {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = names.get(index).map_or_else(
                || schema_column_name(column, index),
                |field| {
                    if field.names.column.original.is_empty() {
                        if field.names.column.lower.is_empty() {
                            schema_column_name(column, index)
                        } else {
                            field.names.column.lower.to_string()
                        }
                    } else {
                        field.names.column.original.to_string()
                    }
                },
            );
            let field_type = column
                .ret_type
                .as_deref()
                .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone);
            (name, field_type)
        })
        .collect()
}

/// The client result metadata of a query from its built plan's schema and
/// output names. PREPARE uses the same names and types as execution, without
/// asking the catalog layer to materialize virtual rows.
pub(super) fn planned_result_columns(
    query: &tidb_ast::QueryStmt,
    schema: &Schema,
    output_names: &[tidb_datatype::FieldName],
) -> super::PlannedResultColumns {
    let columns = match query {
        tidb_ast::QueryStmt::Select(select) => result_columns(select, schema, output_names),
        tidb_ast::QueryStmt::SetOpr(_) => physical_result_columns(output_names, schema),
    };
    // The names `open_query` hands its record set (`recordSet.Fields()`).
    let names = output_names.iter().map(|name| name.names.clone()).collect();
    (columns.to_vec(), names)
}

/// Go's common query execution seam: both SELECT and set-operation logical
/// roots are already physical plans before executor construction begins.
pub(super) fn open_query(
    query: &tidb_ast::QueryStmt,
    shared: &mut std::sync::Arc<PhysicalPlan>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<super::RecordSet, DriverError> {
    // Mutated (copied first only if still shared) until published; the
    // process list then keeps a reference, as Go keeps the plan pointer.
    // Go `runStmt` -> `ExecStmt.Exec`: build the executor and open it --
    // or, for a prepared point get in autocommit (`stmt.PsStmt`, set when
    // `IsSafeToReusePointGetExecutor` holds and the plan is a
    // `PointGetPlan`), `ExecStmt.PointGet`.
    let short_point_get = matches!(&**shared, PhysicalPlan::PointGet(_))
        && ctx.is_prepared_execution()
        && !ctx.pessimistic_transaction()
        && !ctx.optimistic_transaction()
        && !ctx.is_staleness();
    if short_point_get {
        ctx.set_short_point_get();
        super::begin_point_get_region();
    } else {
        super::begin_run_stmt_region();
    }
    prepare_execution_plan(PhysicalPlan::make_unique(shared), catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, shared, false);
    crate::explain::publish_shared_physical_process_info(ctx, shared, catalog)?;
    let physical: &PhysicalPlan = shared;
    let (root, keep) = if short_point_get {
        build_short_point_get(physical, catalog, ctx)?
    } else if matches!(physical, PhysicalPlan::PointGet(_)) && ctx.is_prepared_execution() && !ctx.is_staleness() {
        build_txn_point_get(physical, catalog, ctx)?
    } else {
        (build(physical, catalog, ctx)?, None)
    };
    let build_columns = || match query {
        tidb_ast::QueryStmt::Select(select) => {
            result_columns(select, root.schema(), physical.base().base.output_names())
        }
        tidb_ast::QueryStmt::SetOpr(_) => physical_result_columns(forwarded_output_names(physical), root.schema()),
    };
    // A kept point get's plan answers with the same columns every time.
    let columns = match &keep {
        Some(memo) => std::sync::Arc::clone(memo.columns.get_or_init(build_columns)),
        None => build_columns(),
    };
    // Go `recordSet.Fields()` reads the names captured before optimization.
    let output_names = forwarded_output_names_shared(physical);
    let current_db = ctx.current_database_shared().cloned();
    crate::notify_before_executor_first_run(ctx)?;
    crate::adapter::check_select_for_update(physical, ctx)?;
    super::RecordSet::open(root, columns, ctx.statement_memory())
        .map(|record_set| record_set.with_output_names(output_names, current_db).with_point_get_memo(keep))
}

/// Go `ExecStmt.PointGet`'s executor: with `useMaxTS` (an autocommit point
/// read at `math.MaxUint64`), the tree a previous execution of the cached
/// plan kept (`PsStmt.PointGet.Executor`), `Recreated` for this one;
/// otherwise a new tree, and the memo to keep it in when Go keeps it (a
/// `PointGetExecutor`, not a table dual, over an unpartitioned table, read
/// at `math.MaxUint64`).
fn build_short_point_get(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let PhysicalPlan::PointGet(point) = plan else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    // Go `GetStmtReadTS`, as `build` reads it; a locking read builds the
    // lock around the reader, which is never kept.
    let use_max_ts = point.select_lock.is_none()
        && ctx.txn_store_ref().map(|store| store.stmt_read_ts()).transpose()? == Some(u64::MAX);
    if !use_max_ts {
        return Ok((build(plan, catalog, ctx)?, None));
    }
    let read_ctx = ctx.statement_read_view();
    let read = read_ctx.as_ref().unwrap_or(ctx);
    build_kept_point_get(plan, point, catalog, ctx, read)
}

/// A prepared point get inside a transaction, which Go builds anew every
/// execution (its `ExecStmt.PointGet` is autocommit's): the tree the
/// previous execution of the cached plan kept, recreated for this one over
/// the transaction's snapshot -- the same parts `build` derives from the
/// plan and `ctx` -- or a new tree, kept when it closes. A locking read
/// builds the lock around the reader, which is never kept.
fn build_txn_point_get(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let PhysicalPlan::PointGet(point) = plan else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    if point.select_lock.is_some() {
        return Ok((build(plan, catalog, ctx)?, None));
    }
    // Go `buildPointGet`'s `b.getSnapshot()`.
    get_snapshot_ts(ctx)?;
    build_kept_point_get(plan, point, catalog, ctx, ctx)
}

/// The kept tree of `point`'s cached plan recreated over `read`, or a new
/// tree and the memo to keep it in (an unpartitioned table's reader).
fn build_kept_point_get(
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    read: &crate::StmtContext,
) -> Result<(Box<dyn Executor>, Option<Arc<PointGetMemo>>), DriverError> {
    let memo = match catalog.physical_kv_table_ref_by_id(point.table_id) {
        Some(table) if table.read_meta().get_partition_info().is_none() => {
            let table = table_with_plan_index(table, point.index_id, read)?;
            Some((point_get_memo(&point.exec_memo, &*plan_schema(plan)?, &table)?, table))
        }
        _ => None,
    };
    let Some((memo, table)) = memo else {
        return Ok((build(plan, catalog, ctx)?, None));
    };
    if let Some(mut kept) = memo.take_executor() {
        if recreate_point_get(kept.as_mut(), plan, point, &table, catalog, read)? {
            #[cfg(any(test, feature = "test-util"))]
            POINT_GET_EXECUTORS_RECREATED.with(|count| count.set(count.get() + 1));
            return Ok((kept, Some(memo)));
        }
    }
    Ok((build(plan, catalog, ctx)?, Some(memo)))
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    /// How many prepared point gets this thread ran on a kept executor.
    pub static POINT_GET_EXECUTORS_RECREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Go `PointGetExecutor.Recreated(p, ctx)`: `NewBaseExecutor`,
/// `buildIndexUsageReporter`, `Init(p)` and `InitSnapshotWithSessCtx`,
/// handed to the kept tree's layers; `false` when the tree is not the one
/// `build` makes for `plan` now.
fn recreate_point_get(
    kept: &mut dyn Executor,
    plan: &PhysicalPlan,
    point: &PointGetPlan,
    table: &Arc<crate::TableCommon>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    let source = ctx.executor_runtime_stats_source().cloned();
    let snapshot_stats = source.is_some().then(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()));
    let point_snapshot = configure_point_snapshot_read(ctx, plan.point_avg_row_size(true), snapshot_stats.clone());
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/assertPointReplicaOption") {
        let assert_scope = val.string();
        if ctx.replica_read().is_closest_read() && assert_scope != ctx.read_replica_scope() {
            panic!("point get replica option fail");
        }
    }
    let (handle, idx) = match point.index_id {
        Some(index_id) => {
            let mut values = unique_index_point_values(table, index_id, &point.ranges, ctx, false, false, false)?;
            if values.len() != 1 {
                return Err(DriverError::unsupported(
                    "a physical unique-index PointGet does not retain exactly one key",
                ));
            }
            (None, values.pop().map(|values| (index_id, values)))
        }
        None => {
            let mut handles = point_handles(table, &point.ranges, ctx)?;
            if handles.len() != 1 {
                return Err(DriverError::unsupported(
                    "a physical PointGet does not retain exactly one key",
                ));
            }
            (handles.pop(), None)
        }
    };
    let plan_id = i64::from(plan.base().base.id());
    let mut parts = crate::point_get::PointGetRecreate {
        killer: Some(crate::point_get::KillerCheckRecreate {
            memory: ctx.statement_memory(),
            runtime_stats: (plan_id > 0)
                .then(|| source.as_ref().and_then(|source| source.for_executor(plan_id)))
                .flatten(),
            top_profiling: ctx.statement_hooks(),
        }),
        registration: point_snapshot_registration(ctx, snapshot_stats.as_ref()),
        point: Some(crate::point_get::PointGetInit {
            alloc_pool: ctx.chunk_allocator(),
            store: point_store(table, ctx),
            consistency_report: (point.index_id.is_some() && !ctx.weak_consistency())
                .then(|| crate::admin_check::ReportContext::of(ctx)),
            table: Arc::as_ptr(table),
            handle,
            idx,
            lock: point_lock(table, point.lock, point.select_lock, ctx),
            decode_context: point_row_decode_context(table, catalog, ctx),
            masking: point.masking_exprs.clone().map(|exprs| crate::point_get::PointMasking::new(exprs, ctx.clone())),
        }),
    };
    let mut recreate = tidb_executor_internal_exec::Recreate {
        index_usage: Some(tidb_executor_internal_exec::index_usage_reporter::PointIndexUsageRecreate {
            store: crate::statement_store(ctx),
            collector: ctx.index_usage_collector().cloned(),
            snapshot_stats: point_snapshot,
        }),
        builder: &mut parts,
    };
    let recreated = kept.recreated(&mut recreate);
    Ok(recreated && recreate.index_usage.is_none() && parts.all_taken())
}

/// Go `runStmt` -> `ExecStmt.Exec` for a planned SHOW: the executor built
/// over the rows the session supplied, and opened.
pub(super) fn open_show(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<super::RecordSet, DriverError> {
    super::begin_run_stmt_region();
    prepare_execution_plan(physical, catalog, ctx)?;
    let root = build(physical, catalog, ctx)?;
    let columns = physical_result_columns(forwarded_output_names(physical), root.schema());
    let output_names = forwarded_output_names_shared(physical);
    let current_db = ctx.current_database_shared().cloned();
    crate::notify_before_executor_first_run(ctx)?;
    super::RecordSet::open(root, columns, ctx.statement_memory())
        .map(|record_set| record_set.with_output_names(output_names, current_db))
}

/// Builds and drains the target of `EXPLAIN ANALYZE` through the same
/// physical executor switch used by ordinary and cached execution; its
/// executors record into the statement's `RuntimeStatsColl`.
pub(crate) fn execute_for_explain(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    explain_fields: &[tidb_datatype::FieldType],
) -> Result<(), DriverError> {
    prepare_execution_plan(physical, catalog, ctx)?;
    let mut state = BuildState {
        projection_workers_allowed: true,
        ..BuildState::default()
    };
    let mut root = build_with_state(physical, catalog, ctx, &mut state)?;
    crate::notify_before_executor_first_run(ctx)?;
    let mut memory_debug_mode = None;
    let result = (|| {
        // Go `ExplainExec.Open` opens the analyzed tree; the connection then
        // takes its write chunk (`rs.NewChunk`) before `Next` runs the tree.
        root.open()?;
        ctx.new_result_write_chunk(explain_fields);
        ctx.set_reading_rows();
        memory_debug_mode = crate::explain::MemoryDebugMode::start(ctx);
        let mut req = root.new_chunk();
        loop {
            super::next_executor(root.as_mut(), &mut req, &ctx.statement_memory())?;
            if req.num_rows() == 0 {
                break;
            }
        }
        // Go `ExplainExec.FoundRows`: the analyzed executor's completed
        // total, which the EXPLAIN's result set publishes at its EOF.
        if let Some(total) = root.found_rows() {
            ctx.set_found_rows(total);
        }
        Ok::<(), DriverError>(())
    })();
    // Go `executeAnalyzeExec` registers the RU before its deferred `Close`.
    crate::explain::register_ru_runtime_stats(ctx, i64::from(physical.id()));
    drop(memory_debug_mode);
    with_close_error(result, root.close().map_err(DriverError::from))
}

/// Go `executeAnalyzeExec`'s deferred close: its error joins the drain's, as
/// `errors.New(err.Error() + ", " + err1.Error())`.
fn with_close_error(result: Result<(), DriverError>, close_result: Result<(), DriverError>) -> Result<(), DriverError> {
    match (result, close_result) {
        (Err(error), Err(close_error)) => Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
            "{}, {}",
            error.error_string(),
            close_error.error_string()
        )))),
        (result, close_result) => result.and(close_result),
    }
}

/// Go `executor.EvalSubqueryFirstRow` (`pkg/executor/select.go:598`): build
/// the separately evaluated child, pull ONE chunk, and hand back its first
/// row together with whether any row came back.
///
/// The child is a scalar subquery's `MaxOneRow` (one NULL row when the inner
/// query matched nothing, 1242 when it matched more than one) or an `EXISTS`
/// child whose row count is the whole answer. Nothing is retained: the caller
/// keeps the physical tree for the EXPLAIN root, so this borrows it.
pub(crate) fn eval_subquery_first_row(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(Vec<tidb_datatype::Datum>, bool), DriverError> {
    prepare_execution_plan(physical, catalog, ctx)?;
    let mut root = build(physical, catalog, ctx)?;
    let types = root.ret_field_types().to_vec();
    let result: Result<(Vec<tidb_datatype::Datum>, bool), DriverError> = (|| {
        root.open()?;
        let mut req = root.new_chunk();
        super::next_executor(root.as_mut(), &mut req, &ctx.statement_memory())?;
        if req.num_rows() == 0 {
            return Ok((Vec::new(), false));
        }
        Ok((req.get_row(0).get_datum_row(&types), true))
    })();
    let close_result = root.close().map_err(DriverError::from);
    // Go `EvalSubqueryFirstRow`: an Open or Next error is
    // `StmtCtx.RedactExecError(err)`.
    let row = result.map_err(|error| crate::adapter::redact_exec_error(ctx, error))?;
    close_result?;
    Ok(row)
}

/// Builds and visits the retained child of an UPDATE or DELETE. Go's DML
/// executors consume this same physical child to obtain both the row values
/// and the handle columns used by the write. Runtime counters are collected
/// only for EXPLAIN ANALYZE; ordinary and cached execution use the identical
/// builder without the metering wrappers. The caller prepared the plan with
/// its DML root.
pub(crate) fn execute_dml_source(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: Option<&DmlExec>,
    charge_chunks: bool,
    visit: impl FnMut(Vec<tidb_datatype::Datum>) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let root = build_prepared_dml_source(physical, catalog, ctx)?;
    let field_types = root.ret_field_types().to_vec();
    super::visit_executor_row_chunks(
        root,
        &field_types,
        &ctx.statement_memory(),
        dml,
        charge_chunks,
        visit,
    )
}

/// [`execute_dml_source`] for a statement that writes each row as the source
/// delivers it (Go `UpdateExec.updateRows`, `DeleteExec.deleteSingleTableByChunk`):
/// `visit` receives the catalog the write mutates. The source executor owns
/// what it read from the catalog while it was built, so the catalog is free
/// again for the rows' writes.
/// The caller prepared the write statement's DML root, which prepares this
/// source with it (Go's one `buildExecutor` per statement); the source is
/// only read here.
pub(crate) fn execute_dml_source_writing(
    physical: &PhysicalPlan,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: &DmlExec,
    visit: impl FnMut(
        &mut SessionExtendedInfoSchema,
        Vec<tidb_datatype::Datum>,
        tidb_chunk::row::Row<'_>,
    ) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let root = build_prepared_dml_source(physical, catalog, ctx)?;
    super::visit_executor_rows_writing(
        root,
        ctx,
        &ctx.statement_memory(),
        dml,
        catalog,
        visit,
    )
}

/// Builds a write statement's source executor for its driver to read
/// chunk by chunk (Go `insertRowsFromSelect`'s `selectExec`).
pub(crate) fn build_dml_source(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    prepare_execution_plan(physical, catalog, ctx)?;
    build_prepared_dml_source(physical, catalog, ctx)
}

/// [`build_dml_source`] of a plan [`prepare_execution_plan`] already
/// prepared (with the DML root above it).
pub(crate) fn build_prepared_dml_source(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let mut state = BuildState::default();
    let root = build_with_state(physical, catalog, ctx, &mut state)?;
    crate::notify_before_executor_first_run(ctx)?;
    Ok(root)
}

#[cfg(test)]
mod tests {
use super::*;
    
    use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalCTE, PhysicalCTETable, PhysicalMaxOneRow, PhysicalSelection, PhysicalTableDual, PhysicalTableReader, PhysicalUnionAll};

    /// Go `TestExplainAnalyzeInvokeNextAndClose`: "next error, close error".
    #[test]
    fn an_analyzed_statement_reports_its_drain_and_close_errors() {
        let error = |text: &str| Err(DriverError::from(tidb_terror::MysqlError::unknown(text)));
        let text = |result: Result<(), DriverError>| result.expect_err("an error").error_string();
        assert_eq!(text(with_close_error(error("next error"), error("close error"))), "next error, close error");
        assert_eq!(text(with_close_error(Ok(()), error("close error"))), "close error");
        assert_eq!(text(with_close_error(error("next error"), Ok(()))), "next error");
    }

    /// Go `LimitExec.Close`: a close that takes over a millisecond records
    /// `limitExec.Close` from when the close began, under the span the
    /// executor was opened in; a quick close records none.
    #[test]
    fn a_slow_limit_close_records_its_span() {
        struct SlowClose {
            meta: tidb_executor_internal_exec::ExecutorMeta,
            close_for: Duration,
        }
        impl Executor for SlowClose {
            fn open(&mut self) -> Result<(), crate::ExecError> {
                Ok(())
            }
            fn next(&mut self, req: &mut Chunk) -> Result<(), crate::ExecError> {
                req.reset();
                Ok(())
            }
            fn close(&mut self) -> Result<(), crate::ExecError> {
                tidb_goruntime::proc::sleep(self.close_for);
                Ok(())
            }
            fn schema(&self) -> &Schema {
                self.meta.schema()
            }
            fn ret_field_types(&self) -> &[FieldType] {
                self.meta.ret_field_types()
            }
            fn init_cap(&self) -> usize {
                1
            }
            fn max_chunk_size(&self) -> usize {
                1
            }
            fn new_chunk(&self) -> Chunk {
                self.meta.new_chunk()
            }
        }
        let spans = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&spans);
        let tracer = Arc::new(tidb_tracing::Tracer::new(Arc::new(move |raw| {
            sink.lock().unwrap().push(raw);
        })));
        let root = tracer.start_span("trace");
        let entered = tidb_tracing::with_thread_span(Some(root.clone()));
        for close_for in [Duration::from_millis(3), Duration::ZERO] {
            let mut limit = SqlKillerCheckExec {
                child: Box::new(SlowClose {
                    meta: tidb_executor_internal_exec::ExecutorMeta::new(Schema::new(Vec::new()), 1, 1, 1),
                    close_for,
                }),
                memory: Some(crate::StatementMemory::default()),
                runtime_stats: None,
                next_region: Some("*executor.LimitExec.Next"),
                top_profiling: None,
                trace: Some(Box::new(GoExecutorTrace {
                    limit_close: true,
                    ..GoExecutorTrace::default()
                })),
            };
            limit.open().unwrap();
            limit.close().unwrap();
        }
        drop(entered);
        root.finish();
        let spans = spans.lock().unwrap();
        let names = spans
            .iter()
            .map(|span| span.operation.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, ["limitExec.Close", "trace"]);
        assert_eq!(spans[0].parent_span_id, root.context().span_id);
        assert!(spans[0].start >= spans[1].start);
    }

    /// Go's write executor (`UpdateExec` / `DeleteExec` / `InsertExec`):
    /// `Open`, its one `Next` and `Close` are timed apart, so a driver that
    /// opens and closes the child inside its `Next` region still counts that
    /// time once, as open and close; `loops` is the one `Next` however many
    /// regions it was timed in; and the `memTracker` is labelled by the plan
    /// and released by `Close`, keeping its peak.
    #[test]
    fn a_write_executor_times_open_next_and_close_apart() {
        let plan = dual(7, 0);
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
        let pause = Duration::from_millis(30);
        let tracker = {
            let dml = DmlExec::new(&plan, &ctx);
            dml.next(|| {
                dml.open(|| tidb_goruntime::proc::sleep(pause));
                dml.close(|| tidb_goruntime::proc::sleep(pause));
                Ok(())
            })
            .unwrap();
            dml.next(|| Ok(())).unwrap();
            dml.mem_tracker.consume_checked(100).unwrap();
            let tracker = ctx
                .statement_memory()
                .stmt_tracker()
                .search_tracker_without_lock(7)
                .expect("labelled by the plan ID");
            assert_eq!(tracker.bytes_consumed(), 100);
            tracker
        };
        assert_eq!((tracker.bytes_consumed(), tracker.max_consumed()), (0, 100));
        // The collector got one `Next` (Go `exec.Next`'s one record).
        let basic = basic_stats_of(&coll, 7);
        assert!(basic.open >= pause && basic.close >= pause, "{basic:?}");
        // The printed durations are rounded apart, so their difference may
        // fall a rounding step below zero.
        assert!(basic.time.saturating_sub(basic.open + basic.close) < pause, "{basic:?}");
        assert_eq!(basic.loops, 1);
    }

    /// Go `recordWriteCPUWork`: each processed row costs one unit for the
    /// row and one per index, except a clustered primary key (part of the
    /// row key) and a columnar index; the work is registered as the
    /// executor's `WriteRuntimeStats` on Close, and only for
    /// Insert/Update/Delete roots (Go's MView delta executors keep none).
    #[test]
    fn a_write_executor_registers_its_write_cpu_work() {
        use tidb_model::{GoShared, GoSharedPointerSlice, IndexInfo, TableInfo};
        let root = |id: i32, operator: &str| {
            PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalDmlRoot {
                base: tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(id, operator, 0),
                go_operator: operator.to_owned(),
                plan_id: id,
                ..Default::default()
            }))
        };
        let table = |is_common_handle: bool| TableInfo {
            is_common_handle,
            indices: GoSharedPointerSlice::from_nullable(vec![
                Some(IndexInfo { primary: true, ..IndexInfo::default() }),
                Some(IndexInfo::default()),
                Some(IndexInfo { vector_info: Some(GoShared::new(Default::default())), ..IndexInfo::default() }),
            ]),
            ..TableInfo::default()
        };
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
        {
            let dml = DmlExec::new(&root(9, "Delete"), &ctx);
            // Clustered: the row and the plain index.
            dml.record_write_cpu_work(&table(true), 3);
            // Not clustered: the primary index too.
            dml.record_write_cpu_work(&table(false), 2);
            dml.record_write_cpu_work(&table(false), 0);
        }
        assert_eq!(coll.get_root_write_cpu_work(9), Some(12.0));
        {
            let dml = DmlExec::new(&root(10, "MViewDeltaMerge"), &ctx);
            dml.record_write_cpu_work(&table(true), 3);
        }
        assert_eq!(coll.get_root_write_cpu_work(10), None);
        // No runtime stats collected: Go's nil writeStats.
        {
            let dml = DmlExec::new(&root(11, "Insert"), &crate::StmtContext::default());
            dml.record_write_cpu_work(&table(true), 3);
        }
        assert_eq!(coll.get_root_write_cpu_work(11), None);
    }

    /// `BasicRuntimeStats.String`'s fields, which Go exposes no getters for.
    #[derive(Debug)]
    struct BasicStatsText {
        time: Duration,
        open: Duration,
        close: Duration,
        loops: u64,
    }

    fn basic_stats_of(coll: &tidb_execdetails::runtime_stats::RuntimeStatsColl, plan_id: i64) -> BasicStatsText {
        let info = coll.root_runtime_info(plan_id).expect("the plan recorded stats");
        let field = |name: &str| {
            info.split(", ")
                .find_map(|part| part.strip_prefix(&format!("{name}:")))
                .unwrap_or_else(|| panic!("no {name} in {info}"))
                .to_owned()
        };
        let duration = |text: String| {
            let (number, unit) = text
                .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                .map(|at| text.split_at(at))
                .unwrap_or((&text, "s"));
            let value: f64 = number.parse().unwrap();
            let nanos = match unit {
                "ns" => value,
                "µs" => value * 1e3,
                "ms" => value * 1e6,
                "s" => value * 1e9,
                "m" => value * 6e10,
                other => panic!("unit {other} in {info}"),
            };
            Duration::from_nanos(nanos as u64)
        };
        BasicStatsText {
            time: duration(field("time")),
            open: duration(field("open")),
            close: duration(field("close")),
            loops: field("loops").parse().unwrap(),
        }
    }

    /// Go `ExplainExec.executeAnalyzeExec` registers `RURuntimeStats` on the
    /// target plan after the run and before its executors' `Close` register
    /// theirs, so `RootRuntimeStats.String` prints it right after the basic
    /// stats and before the close-registered groups.
    #[test]
    fn ru_runtime_stats_follow_basic_stats_in_execution_info() {
        use tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource as _;
        let coll = tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None);
        let basic = coll.for_executor(1).unwrap();
        basic.record_next(Duration::ZERO, 0);
        basic.record_next(Duration::ZERO, 0);
        coll.register_stats(
            1,
            Box::new(tidb_execdetails::runtime_stats::RuRuntimeStats {
                ru_details: Some(tikv_client::RuDetails::new_with(
                    1.5,
                    1.33,
                    std::time::Duration::ZERO,
                )),
            }),
        );
        // An apply's group, registered from its `Close`.
        coll.register_stats(
            1,
            Box::new(crate::runtime_stats_groups::ApplyJoinRuntimeStats {
                snapshot: crate::apply::native::ApplyRuntimeSnapshot::default(),
            }),
        );
        assert_eq!(
            coll.root_runtime_info(1).unwrap(),
            "time:0s, open:0s, close:0s, loops:2, RU:2.83, concurrency:OFF, cache:OFF"
        );
        // No RU details registers nothing visible.
        coll.register_stats(2, Box::new(tidb_execdetails::runtime_stats::RuRuntimeStats::default()));
        assert_eq!(coll.root_runtime_info(2).unwrap_or_default(), "");
    }

    #[derive(Default)]
    struct RecordedExecutorRuntimeStats {
        opens: std::sync::atomic::AtomicUsize,
        nexts: std::sync::atomic::AtomicUsize,
        rows: std::sync::atomic::AtomicI64,
        closes: std::sync::atomic::AtomicUsize,
    }

    impl tidb_execdetails::runtime_stats::ExecutorRuntimeStats for RecordedExecutorRuntimeStats {
        fn record_open(&self, _elapsed: Duration) {
            self.opens.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        fn record_next(&self, _elapsed: Duration, rows: i64) {
            self.nexts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.rows
                .fetch_add(rows, std::sync::atomic::Ordering::SeqCst);
        }

        fn record_close(&self, _elapsed: Duration) {
            self.closes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Default)]
    struct RecordingExecutorRuntimeStatsSource {
        plan_ids: Mutex<Vec<i64>>,
        stats: Arc<RecordedExecutorRuntimeStats>,
    }

    impl tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource for RecordingExecutorRuntimeStatsSource {
        fn for_executor(
            &self,
            plan_id: i64,
        ) -> Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>> {
            self.plan_ids.lock().unwrap().push(plan_id);
            let stats: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats> = self.stats.clone();
            Some(stats)
        }
    }

    #[test]
    fn ordinary_executor_records_runtime_stats_when_collection_is_enabled() {
        let source = Arc::new(RecordingExecutorRuntimeStatsSource::default());
        let source_handle: Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource> = source.clone();
        let ctx =
            crate::StmtContext::for_query().with_executor_runtime_stats_source(Some(source_handle));
        let plan = dual(17, 1);
        let mut executor = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &ctx).unwrap();

        executor.open().unwrap();
        let mut req = executor.new_chunk();
        executor.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 1);
        req.reset();
        executor.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
        executor.close().unwrap();

        assert_eq!(*source.plan_ids.lock().unwrap(), [17]);
        assert_eq!(
            source.stats.opens.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(
            source.stats.nexts.load(std::sync::atomic::Ordering::SeqCst),
            2
        );
        assert_eq!(
            source.stats.rows.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert_eq!(
            source
                .stats
                .closes
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    #[test]
    fn built_executor_checks_sql_killer_before_next() {
        let memory = crate::StatementMemory::default();
        let ctx = crate::StmtContext::for_query_with_memory(memory.clone());
        let mut executor = build(&dual(1, 1), &tidb_infoschema_perfschema::mock_catalog(), &ctx).unwrap();
        executor.open().unwrap();
        memory
            .sql_killer()
            .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);

        let mut req = executor.new_chunk();
        assert!(matches!(
            executor.next(&mut req),
            Err(crate::ExecError::Killed(_))
        ));
        assert_eq!(req.num_rows(), 0);
        executor.close().unwrap();
    }

    #[test]
    fn metered_executor_records_sql_killer_precheck_failures() {
        let memory = crate::StatementMemory::default();
        let plan = dual(1, 1);
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let mut state = BuildState {
            executor_runtime_stats_source: Some(coll.clone()),
            ..BuildState::default()
        };
        let child = PanickingExec {
            meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
            panic_at: PanicAt::Close,
        };
        let mut executor = state.meter(&plan, Box::new(child), memory.clone());
        executor.open().unwrap();
        memory
            .sql_killer()
            .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
        let mut req = executor.new_chunk();
        assert!(matches!(
            executor.next(&mut req),
            Err(crate::ExecError::Killed(_))
        ));

        // Go `exec.Next` records the call before its killer check fails.
        executor.close().ok();
        assert_eq!(basic_stats_of(&coll, 1).loops, 1);
    }

    struct KillOnNextExec {
        meta: ExecutorMeta,
        memory: crate::StatementMemory,
    }

    impl Executor for KillOnNextExec {
        fn open(&mut self) -> Result<(), crate::ExecError> {
            Ok(())
        }

        fn next(&mut self, _req: &mut Chunk) -> Result<(), crate::ExecError> {
            self.memory
                .sql_killer()
                .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
            Ok(())
        }

        fn close(&mut self) -> Result<(), crate::ExecError> {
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

    #[test]
    fn executor_rechecks_sql_killer_after_next() {
        let memory = crate::StatementMemory::default();
        let child = KillOnNextExec {
            meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
            memory: memory.clone(),
        };
        let mut executor = checked_executor(Box::new(child), memory);
        executor.open().unwrap();

        let mut req = executor.new_chunk();
        assert!(matches!(
            executor.next(&mut req),
            Err(crate::ExecError::Killed(_))
        ));
        executor.close().unwrap();
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PanicAt {
        Open,
        Next,
        Close,
    }

    struct PanickingExec {
        meta: ExecutorMeta,
        panic_at: PanicAt,
    }

    impl PanickingExec {
        fn panic_if(&self, point: PanicAt) {
            if self.panic_at == point {
                tidb_goruntime::proc::sleep(Duration::from_millis(1));
                panic!("executor panic at {point:?}");
            }
        }
    }

    impl Executor for PanickingExec {
        fn open(&mut self) -> Result<(), crate::ExecError> {
            self.panic_if(PanicAt::Open);
            Ok(())
        }

        fn next(&mut self, _req: &mut Chunk) -> Result<(), crate::ExecError> {
            self.panic_if(PanicAt::Next);
            Ok(())
        }

        fn close(&mut self) -> Result<(), crate::ExecError> {
            self.panic_if(PanicAt::Close);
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

    #[test]
    fn built_executor_recovers_open_next_and_close_panics() {
        let memory = crate::StatementMemory::default();
        let build = |panic_at| {
            checked_executor(
                Box::new(PanickingExec {
                    meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
                    panic_at,
                }),
                memory.clone(),
            )
        };

        let mut open = build(PanicAt::Open);
        assert!(matches!(
            open.open(),
            Err(crate::ExecError::Internal(message)) if message == "executor panic at Open"
        ));

        let mut next = build(PanicAt::Next);
        next.open().unwrap();
        let mut req = next.new_chunk();
        assert!(matches!(
            next.next(&mut req),
            Err(crate::ExecError::Internal(message)) if message == "executor panic at Next"
        ));
        next.close().unwrap();

        let mut close = build(PanicAt::Close);
        close.open().unwrap();
        assert!(matches!(
            close.close(),
            Err(crate::ExecError::Internal(message)) if message == "executor panic at Close"
        ));
    }

    #[test]
    fn metered_executor_records_lifecycle_time_when_child_panics() {
        let build = |panic_at| {
            let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
            let mut state = BuildState {
                executor_runtime_stats_source: Some(coll.clone()),
                ..BuildState::default()
            };
            let child = PanickingExec {
                meta: ExecutorMeta::new(empty_schema(), 1, 1, 1),
                panic_at,
            };
            let executor = state.meter(&dual(1, 1), Box::new(child), crate::StatementMemory::default());
            (executor, coll)
        };

        let (mut open, open_coll) = build(PanicAt::Open);
        assert!(open.open().is_err());
        assert!(basic_stats_of(&open_coll, 1).open >= Duration::from_millis(1));

        let (mut next, next_coll) = build(PanicAt::Next);
        next.open().unwrap();
        let mut req = next.new_chunk();
        assert!(next.next(&mut req).is_err());
        let basic = basic_stats_of(&next_coll, 1);
        assert_eq!(basic.loops, 1);
        assert!(basic.time - basic.open >= Duration::from_millis(1), "{basic:?}");

        let (mut close, close_coll) = build(PanicAt::Close);
        close.open().unwrap();
        assert!(close.close().is_err());
        assert!(basic_stats_of(&close_coll, 1).close >= Duration::from_millis(1));
    }

    fn int_handles(values: &[i64]) -> Vec<TableHandle> {
        values.iter().copied().map(TableHandle::Int).collect()
    }

    fn int_values(handles: &[TableHandle]) -> Vec<i64> {
        handles
            .iter()
            .map(|handle| handle.int_value().expect("int handle"))
            .collect()
    }

    #[test]
    fn physical_shuffle_builds_worker_receivers_and_reads_each_source_once() {
        use tidb_planner_core_operator_physicalop::PhysicalShuffle;
        let mut projection_base = BasePhysicalPlan::with_id(7, "Projection", 0);
        projection_base.base.set_schema(Some(empty_schema()));
        projection_base.set_children(vec![dual(1, 1)]);
        let projected = PhysicalPlan::Projection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalProjection {
            base: projection_base,
            ..Default::default()
        }));
        let mut tails = Vec::new();
        for (id, source) in [(5, projected), (6, dual(2, 1))] {
            let mut base = BasePhysicalPlan::with_id(id, "Selection", 0);
            base.set_children(vec![source]);
            tails.push(PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalSelection {
                base,
                ..Default::default()
            })));
        }
        let child = union(3, tails);
        let mut base = BasePhysicalPlan::with_id(4, "Shuffle", 0);
        base.set_children(vec![child]);
        let plan = PhysicalPlan::Shuffle(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalShuffle {
            base,
            concurrency: 3,
            tails: vec![5, 6],
            data_sources: vec![7, 2],
            by_item_arrays: vec![vec![], vec![]],
            ..Default::default()
        }));
        let mut plan = tidb_planner::post_optimize::eliminate_physical_projection(plan);
        let ids = tidb_planner_core_base::PlanIdAllocator::new();
        for _ in 0..7 {
            ids.alloc();
        }
        tidb_planner_core_operator_physicalop::shuffle::install_receivers(&mut plan, &ids).unwrap();
        let mut exec = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &crate::StmtContext::default()).unwrap();
        for _ in 0..2 {
            exec.open().unwrap();
            let mut rows = 0;
            loop {
                let mut chunk = exec.new_chunk();
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
                rows += chunk.num_rows();
            }
            exec.close().unwrap();
            assert_eq!(rows, 2);
        }
    }

    #[test]
    fn retained_batch_point_handle_order_matches_go() {
        let mut signed = int_handles(&[5, -3, 1]);
        sort_handles_for_keep_order(&mut signed, false, false);
        assert_eq!(int_values(&signed), vec![-3, 1, 5]);
        sort_handles_for_keep_order(&mut signed, true, false);
        assert_eq!(int_values(&signed), vec![5, 1, -3]);

        let mut unsigned = int_handles(&[-1, 1, i64::MIN]);
        sort_handles_for_keep_order(&mut unsigned, false, true);
        assert_eq!(int_values(&unsigned), vec![1, i64::MIN, -1]);

        let mut common = vec![
            TableHandle::Common(vec![2, 0]),
            TableHandle::Common(vec![1, 9]),
        ];
        sort_handles_for_keep_order(&mut common, false, false);
        assert_eq!(common[0], TableHandle::Common(vec![1, 9]));
    }

    fn empty_schema() -> Schema {
        Schema::new(Vec::new())
    }

    /// Go `SetProcessInfo` encodes the brief binary plan before any executor
    /// runs, so the process list never shows runtime statistics in it; the
    /// deferred encoding renders that start-time text even when read after
    /// executors recorded statistics.
    #[test]
    fn the_start_brief_plan_has_no_runtime_stats_whenever_it_is_read() {
        let plan = dual(7, 1);
        let catalog = tidb_infoschema_perfschema::mock_catalog();
        let coll = Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
        let ctx = crate::StmtContext::default().with_executor_runtime_stats_source(Some(coll.clone()));
        let start = tidb_planner::flat_plan::brief_binary_plan(&ctx, &plan, &catalog, &[], true);
        let info = crate::explain::process_plan_info_with_brief(&ctx, &plan, &catalog, true);
        // An executor runs before the process list reads the plan.
        coll.get_basic_runtime_stats(7, true)
            .unwrap()
            .record(Duration::from_millis(3), 1);
        let with_stats = tidb_planner::flat_plan::brief_binary_plan(&ctx, &plan, &catalog, &[], false);
        assert_ne!(start, with_stats, "the recorded statistics change an encoding made now");
        assert_eq!(&*info.brief_binary_plan.get(), start.as_str());
    }

    fn dual(id: i32, rows: usize) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "TableDual", 0);
        base.base.set_schema(Some(empty_schema()));
        PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
            base,
            row_count: rows,
        }))
    }

    fn union(id: i32, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "UnionAll", 0);
        base.base.set_schema(Some(empty_schema()));
        base.set_children(children);
        PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalUnionAll { base, mpp: false }))
    }

    fn cte_table(id: i32, storage_id: i32) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "CTETable", 0);
        base.base.set_schema(Some(empty_schema()));
        PhysicalPlan::CTETable(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalCTETable {
            base,
            id_for_storage: storage_id,
        }))
    }

    fn cte(
        id: i32,
        storage_id: i32,
        seed: PhysicalPlan,
        recursive: Option<PhysicalPlan>,
        distinct: bool,
        limit: Option<(u64, u64)>,
    ) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "CTE", 0);
        base.base.set_schema(Some(empty_schema()));
        PhysicalPlan::CTE(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalCTE {
            base,
            seed_plan: Box::new(seed),
            recur_plan: recursive.map(Box::new),

            cte_as_name: "r".to_owned(),
            cte_name: "r".to_owned(),

            cte: std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(
                tidb_planner_core_operator_logicalop::cte::CteClass {
                    id_for_storage: storage_id,
                    is_distinct: distinct,
                    has_limit: limit.is_some(),
                    limit_beg: limit.map_or(0, |limit| limit.0),
                    limit_end: limit.map_or(0, |limit| limit.1),
                    ..Default::default()
                },
            )),
        }))
    }

    fn drain_row_count(mut executor: Box<dyn Executor>) -> Result<usize, crate::ExecError> {
        executor.open()?;
        let mut rows = 0;
        loop {
            let mut output = executor.new_chunk();
            executor.next(&mut output)?;
            if output.num_rows() == 0 {
                break;
            }
            rows += output.num_rows();
        }
        executor.close()?;
        Ok(rows)
    }

    #[test]
    fn physical_cte_uses_the_recursive_delta_and_go_limit_window() {
        let plan = cte(
            3,
            41,
            dual(1, 1),
            Some(cte_table(2, 41)),
            false,
            Some((1, 4)),
        );
        let executor = build(&plan, &tidb_infoschema_perfschema::mock_catalog(), &crate::StmtContext::for_query())
            .expect("build recursive physical CTE");
        assert_eq!(drain_row_count(executor).expect("run recursive CTE"), 3);
    }

    #[test]
    fn cached_physical_union_and_max_one_row_build_directly() {
        let catalog = tidb_infoschema_perfschema::mock_catalog();
        let ctx = crate::StmtContext::default();

        let mut union_executor = build(&union(3, vec![dual(1, 1), dual(2, 1)]), &catalog, &ctx)
            .expect("build cached union");
        union_executor.open().expect("open cached union");
        let mut output = union_executor.new_chunk();
        union_executor.next(&mut output).expect("first union row");
        assert_eq!(output.num_rows(), 1);
        union_executor.next(&mut output).expect("second union row");
        assert_eq!(output.num_rows(), 1);
        union_executor.next(&mut output).expect("union eof");
        assert_eq!(output.num_rows(), 0);

        let union = union(6, vec![dual(4, 1), dual(5, 1)]);
        let mut base = BasePhysicalPlan::with_id(7, "MaxOneRow", 0);
        base.base.set_schema(Some(empty_schema()));
        base.set_children(vec![union]);
        let max_one = PhysicalPlan::MaxOneRow(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalMaxOneRow { base }));
        let mut max_executor = build(&max_one, &catalog, &ctx).expect("build cached max-one-row");
        max_executor.open().expect("open cached max-one-row");
        let error = max_executor
            .next(&mut max_executor.new_chunk())
            .expect_err("two union rows violate MaxOneRow");
        assert!(matches!(
            error,
            crate::ExecError::Mysql(ref error)
                if error.equal(&tidb_exeerrors::ERR_SUBQUERY_MORE_THAN1_ROW)
        ));
    }

    fn long_column(name: &str, id: i64) -> tidb_table::column::Column {
        tidb_table::column::Column {
            info: tidb_model::GoShared::new(tidb_model::ColumnInfo {
                id: id,
                name: tidb_ast::CiString::new(name.to_owned()),
                field_type: FieldType::new(FieldTypeCode::LongLong),
                version: tidb_model::column::CURR_LATEST_COLUMN_INFO_VERSION,
                state: tidb_model::SchemaState::PUBLIC,
                ..tidb_model::ColumnInfo::default()
            }),
            generated: None,
            default_value: None,
            origin_default: None,
        }
    }

    fn two_long_schema() -> Schema {
        Schema::new(
            [1, 2]
                .into_iter()
                .enumerate()
                .map(|(index, id)| {
                    let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
                    column.id = id;
                    column.index = index as i64;
                    column
                })
                .collect(),
        )
    }

    fn table_scan(id: i32, table_id: i64, low: i64, high: i64) -> PhysicalPlan {
        let schema = two_long_schema();
        let mut base = BasePhysicalPlan::with_id(id, "TableScan", 0);
        base.base.set_schema(Some(schema.clone()));
        PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
            base,
            physical_table_id: table_id,
            tbl_cols: std::sync::Arc::new(schema.columns),
            ranges: vec![tidb_ranger::types::Range {
                low_val: tidb_ranger::types::RangeBound::one(tidb_datatype::Datum::Int(low)),
                high_val: tidb_ranger::types::RangeBound::one(tidb_datatype::Datum::Int(high)),
                collators: tidb_ranger::types::Collators::from_iter([tidb_charset::Collation::Binary]),
                low_exclude: false,
                high_exclude: false,
            }].into(),
            ..PhysicalTableScan::default()
        }))
    }


    #[test]
    fn table_reader_build_records_go_stmtctx_table_access() {
        let table_id = 40;
        let mut catalog = tidb_infoschema_perfschema::mock_catalog();
        catalog.register_kv(
            "reader",
            crate::TableCommon::new(
                table_id,
                vec![long_column("id", 1), long_column("value", 2)],
            ),
        );
        let mut scan = table_scan(1, table_id, 1, 1);
        // Go `ts.Table`, which the reader reads its table through.
        let PhysicalPlan::TableScan(ts) = &mut scan else {
            unreachable!();
        };
        ts.table = Some(catalog.kv_table_by_id(table_id).expect("registered").meta().clone());
        let mut base = BasePhysicalPlan::with_id(2, "TableReader", 0);
        base.base.set_schema(scan.schema().cloned());
        let plan = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
            base,
            table_plan: Some(Box::new(scan)),
            store_type: tidb_kv::store_type::StoreType::TiKv,
            is_common_handle: false,
            read_req_type: tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType::Cop,
            plan_part_info: None,
            table_scan_and_partition_infos: Vec::new(),
            exec_memo: Default::default(),
        }));

        let session = crate::SessionMemory::new(-1, crate::OomAction::Cancel, 7);
        let cancellation = session.begin_query_cancellation();
        cancellation.cancel();
        let ctx = crate::StmtContext::for_query_with_memory(session.statement())
            .with_txn_store(Box::new(tidb_store_driver_txn::cluster_storage_test_util::empty_mock_store()));
        let _executor = build(&plan, &catalog, &ctx).expect("build physical table reader");

        // Building the physical table reader is Go's non-empty
        // `StmtCtx.TableIDs`: `doSleep` keeps the kill for the rest of the
        // statement.
        let vars = tidb_expropt::SessionVarsPropReader
            .get_session_vars(&ctx as &dyn tidb_exprctx::Columns)
            .unwrap();
        assert!(vars.stmt_has_table_ids());
        assert!(vars.sql_killer().unwrap().handle_signal().is_some());
    }


}

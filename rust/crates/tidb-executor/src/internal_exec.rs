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

//! Go `pkg/executor/internal/exec/executor.go`'s `Next` and `Close` around
//! every executor of a statement: the kill check, runtime statistics, the
//! trace region. It needs the statement context, so it lives beside the
//! executors and not in `tidb-executor-internal-exec`.

use std::sync::Arc;
use std::time::Duration;
use tidb_goruntime::time::Instant;
use tidb_executor_internal_exec::Executor;
use tidb_chunk::chunk::Chunk;
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use crate::builder::uses_hash_join_v2;

/// Go BasicRuntimeStats' lifecycle counters, which a write's root adds up
/// for its one `exec.Next` record.
#[derive(Clone, Copy, Default)]
pub(crate) struct PhysicalCallStats {
    pub(crate) open: Duration,
    pub(crate) next: Duration,
    pub(crate) close: Duration,
    pub(crate) loops: u64,
}

/// Applies Go `exec.Next`'s before/after SQL-killer checks to every operator
/// constructed from the retained physical tree. Child executors call their
/// trait methods directly, so each built node needs its own boundary.
pub(crate) struct SqlKillerCheckExec {
    pub(crate) child: Box<dyn Executor>,
    /// The statement's memory and killer; `None` while the executor is kept
    /// between executions ([`Executor::kept_for_reuse`]).
    pub(crate) memory: Option<crate::StatementMemory>,
    pub(crate) runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
    /// Go `exec.Next`'s `tracing.StartRegionEx(ctx, <type>.Next)` for the
    /// executor Go builds for the node.
    pub(crate) next_region: Option<&'static str>,
    /// The regions and events the node's Go executor adds itself.
    pub(crate) trace: Option<Box<GoExecutorTrace>>,
    /// Go `exec.Next`'s `RegisterSQLAndPlanInExecForTopProfiling`.
    pub(crate) top_profiling: Option<Arc<dyn tidb_sessionctx::StatementHooks>>,
}

/// The trace a node's Go executor adds to its own `Open`, `Next` and
/// `Close`.
#[derive(Default)]
pub(crate) struct GoExecutorTrace {
    /// The region its `Open` opens and whether the children's opens run
    /// under it (`StartRegionEx`): `TableReaderExecutor.Open`,
    /// `UnionScanExec.Open`, `TableSampleExecutor.Open`.
    pub(crate) open_region: Option<(&'static str, bool)>,
    /// The region its `Open` opens after its child's: `UnionScanExec.open`'s
    /// `buildMem*Reader` over the child reader. (Here the transaction's
    /// buffered rows are merged by the storage the reader reads.)
    pub(crate) after_open_region: Option<&'static str>,
    /// The `logutil.Eventf` its `Next` logs on every call: a table reader's
    /// `table scan table: <name>, range: <ranges>` (`%v` of its
    /// `[]*ranger.Range`), built only for a traced statement.
    pub(crate) next_event: Option<String>,
    /// `LimitExec.Close`'s `limitExec.Close` span, opened under the span
    /// its `Open` ran in when the close took over a millisecond.
    pub(crate) limit_close: bool,
    pub(crate) open_span: Option<tidb_tracing::Span>,
}

impl GoExecutorTrace {
    pub(crate) fn for_plan(plan: &PhysicalPlan) -> Option<Box<Self>> {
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
pub(crate) fn go_executor_next_region(plan: &PhysicalPlan, ctx: &crate::StmtContext) -> Option<&'static str> {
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
        PhysicalPlan::HashJoin(join) if uses_hash_join_v2(ctx, join) => "*join.HashJoinV2Exec.Next",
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

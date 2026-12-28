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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go-shaped `EXPLAIN` and `EXPLAIN ANALYZE` over retained physical plans.
//!
//! Fresh queries, prepared cache hits, and DML all render the same physical
//! tree that `ExecutorBuilder` lowers through the ordinary executor switch.
//! `EXPLAIN ANALYZE` attaches row counters while draining that executor tree;
//! plain `EXPLAIN` only renders it and never executes the target statement.

mod memory_debug;
use tidb_planner::stmt_ctx::PlannerStmtCtx as _;
use crate::builder::ExecutorBuilder;
use crate::adapter::exec_stmt::record_tiflash_contained;
use crate::mem_table_retrieval::{prepare_execution_plan, prepare_execution_plan_node};
pub(crate) use memory_debug::MemoryDebugMode;
use tidb_datatype::{Datum, FieldType};
use tidb_planner::explain::{
    Explain as PlannerExplain, ExplainContext as PlannerExplainContext, ExplainOperator,
};
use tidb_planner_core_operator_physicalop::PhysicalPlan;

use tidb_planner::find_best_task::coster::Ver2Coster;

use crate::driver::{run_delete_stmt_with_physical, run_insert_stmt_with_physical_and_visits, run_update_stmt_with_physical, DriverError};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_sessionctx::explain_format::ExplainFormat;
#[allow(unused_imports)]
use tidb_planner::flat_plan::*;
pub use tidb_planner::flat_plan::{brief_binary_plan, normalize_flat_plan};















































































/// The plan-derived fields Go publishes while the ordinary executor is
/// constructed.
#[must_use]
pub fn process_plan_info(
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
) -> crate::ProcessPlanInfo {
    process_plan_info_with_brief(statement_context, physical, catalog, true)
}

/// Go `getEncodedPlan`'s `EncodeFlatPlan` and `getBinaryPlan`'s
/// `BinaryPlanStrFromFlatPlan(flat, false)` of `physical`, each operator with
/// the runtime information the statement's `RuntimeStatsColl` and trackers
/// hold for it (`getRuntimeInfoStr`, `binaryOpFromFlatOp`).
fn plan_encodings(
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    scalar_subqueries: &[std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>],
) -> (String, String) {
    // Go flattens the plan once, before its executors are built.
    let mut full = physical_explain_roots(
        None,
        statement_context,
        statement_context,
        false,
        physical,
        catalog,
        statement_context.executor_runtime_stats_source().is_some(),
        false,
        scalar_subqueries,
    );
    tidb_planner::flat_plan::drop_shuffle_receivers(&mut full);
    tidb_planner::flat_plan::ctes_into_plan_order(physical, &mut full);
    mock_plan_row_count(physical, &mut full);
    let mut encoded = String::new();
    for root in &full {
        encode_observed_operator(root, 0, &mut encoded);
    }
    let encoded_plan = if encoded.is_empty() {
        String::new()
    } else {
        tidb_plancodec::compress(encoded.as_bytes())
    };
    let coster = Ver2Coster::from_env(statement_context.optimizer_cost_env())
        .with_scan_penalty_vars(
            statement_context.allow_prefer_range_scan(),
            statement_context.get_index_force(),
        )
        .with_explain_cache();
    let mut costed = physical_explain_roots(
        Some(&coster),
        statement_context,
        statement_context,
        false,
        physical,
        catalog,
        false,
        false,
        scalar_subqueries,
    );
    tidb_planner::flat_plan::drop_shuffle_receivers(&mut costed);
    mock_plan_row_count(physical, &mut costed);
    (encoded_plan, explain_binary_plan(statement_context, physical, costed))
}

/// Go `EncodeFlatPlan`'s `mockPlanRowCount`: every operator of the main
/// plan's select part (`FlatPlanTree.GetSelectPlan`: below a DML root, up to
/// its foreign-key checks and cascades) gets the failpoint's row count. Go
/// sets it on the plans themselves, so the binary plan carries it too.
fn mock_plan_row_count(physical: &PhysicalPlan, roots: &mut [ExplainOperator]) {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/mockPlanRowCount", |value| {
        fn set(operator: &mut ExplainOperator, rows: f64) {
            operator.estimated_rows = Some(rows);
            for child in &mut operator.children {
                set(child, rows);
            }
        }
        let rows = value.int() as f64;
        let Some(main) = roots.first_mut() else {
            return;
        };
        match physical {
            PhysicalPlan::Dml(_) => {
                for child in main
                    .children
                    .iter_mut()
                    .take_while(|child| !child.operator.starts_with("Foreign_Key_"))
                {
                    set(child, rows);
                }
            }
            _ => set(main, rows),
        }
    });
}

/// Derives and publishes the process-info fields for `physical`, rendering
/// the brief binary plan only when this statement publishes one. Go
/// `ExecStmt.Exec`'s runaway check runs on the plan digest before the
/// executor is built.
///
/// # Errors
/// The quarantine error of a KILL runaway watch.
pub fn publish_physical_process_info(
    ctx: &crate::StmtContext,
    physical: &tidb_planner_core_operator_physicalop::PhysicalPlan,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), tidb_driver_error::DriverError> {
    publish_process_info_over(ctx, || std::sync::Arc::new(physical.deep_clone()), catalog)
}

/// [`publish_physical_process_info`] for a plan the caller shares: the
/// process list keeps a reference to it (Go's plan pointer), not a copy.
///
/// # Errors
/// The quarantine error of a KILL runaway watch.
pub fn publish_shared_physical_process_info(
    ctx: &crate::StmtContext,
    physical: &std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), tidb_driver_error::DriverError> {
    publish_process_info_over(ctx, || std::sync::Arc::clone(physical), catalog)
}

fn publish_process_info_over(
    ctx: &crate::StmtContext,
    stored: impl FnOnce() -> std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), tidb_driver_error::DriverError> {
    let Some(execution_started) = ctx.begin_physical_process_info() else {
        return Ok(());
    };
    let plan = process_plan_info_over(
        ctx,
        stored(),
        catalog,
        ctx.publishes_brief_binary_plan(),
    );
    ctx.check_runaway_before_executor(&plan.facts().plan_digest)?;
    ctx.finish_physical_process_info(plan, Some(execution_started));
    Ok(())
}

/// [`process_plan_info`] with the brief binary plan published only when
/// `with_brief` is set. Summary plans and table/index/statistics metadata remain
/// independent of binary prepared process-list visibility.
#[must_use]
pub fn process_plan_info_with_brief(
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    with_brief: bool,
) -> crate::ProcessPlanInfo {
    process_plan_info_over(
        statement_context,
        std::sync::Arc::new(physical.deep_clone()),
        catalog,
        with_brief,
    )
}

/// A statement's plan renderings, rendered when a reader asks: the encodings
/// (Go `LazyInfo`) for the summary and the slow log, the brief binary plan
/// the process list shows while the statement runs (what Go encodes before
/// any executor ran), and its re-encoding with runtime statistics when the
/// statement ends (Go `SetProcessInfo(..., ComSleep, ...)`).
struct StatementPlanRenderer {
    /// The statement's context, without its process-plan cell and its
    /// handles into the session's observation: the process row keeps a
    /// renderer past the statement, and the session's next statement resets
    /// that observation in place.
    ctx: crate::StmtContext,
    plan: std::sync::Arc<PhysicalPlan>,
    catalog: SessionExtendedInfoSchema,
    /// The subqueries evaluated while the plan was built.
    scalar_subqueries: Vec<std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>>,
    /// The brief plan without runtime statistics, and with them.
    brief: [std::sync::OnceLock<std::sync::Arc<str>>; 2],
}

impl tidb_stmtctx::PlanRenderer for StatementPlanRenderer {
    fn encodings(&self) -> Option<(String, String)> {
        Some(plan_encodings(&self.ctx, &self.plan, &self.catalog, &self.scalar_subqueries))
    }

    fn brief(&self, with_runtime_stats: bool) -> std::sync::Arc<str> {
        let render = || {
            if with_runtime_stats {
                return brief_binary_plan(&self.ctx, &self.plan, &self.catalog, &self.scalar_subqueries, false).into();
            }
            let ctx = self.ctx.clone().with_executor_runtime_stats_source(None);
            brief_binary_plan(&ctx, &self.plan, &self.catalog, &self.scalar_subqueries, true).into()
        };
        std::sync::Arc::clone(self.brief[usize::from(with_runtime_stats)].get_or_init(render))
    }

    fn brief_rendered(&self, with_runtime_stats: bool) -> Option<std::sync::Arc<str>> {
        self.brief[usize::from(with_runtime_stats)].get().cloned()
    }

    /// The summary reads the hints while the statement publishes, and the
    /// session drops the process row's source right after (see
    /// `publish_statement_observation`), so the context this renderer holds
    /// is released before the next statement takes its pooled one.
    fn hints(&self) -> Vec<tidb_ast::Hint> {
        tidb_planner::plan_hint::gen_hints_from_physical_plan(
            &self.plan,
            &CatalogHints(&self.catalog),
            &self.ctx.block_as_names(),
        )
    }
}

/// [`process_plan_info_with_brief`] over the tree the process info keeps.
fn process_plan_info_over(
    statement_context: &crate::StmtContext,
    stored: std::sync::Arc<PhysicalPlan>,
    catalog: &SessionExtendedInfoSchema,
    with_brief: bool,
) -> crate::ProcessPlanInfo {
    let physical: &PhysicalPlan = &stored;
    // An EXPLAIN's plan is its `Explain`, which `EXPLAIN FOR CONNECTION`
    // shows nothing of; Go `SetProcessInfo` publishes an EXPLAIN ANALYZE's
    // target.
    let explains = statement_context.in_explain_stmt() && !statement_context.in_explain_analyze_stmt();
    // The summary and the slow log render the encodings when they sample or
    // write the plan (Go `LazyInfo`), after the statement ran; the process
    // list renders the brief plan when read. One renderer serves them all.
    let renderer: std::sync::Arc<dyn tidb_stmtctx::PlanRenderer> = std::sync::Arc::new(StatementPlanRenderer {
        ctx: statement_context.for_deferred_rendering(),
        plan: std::sync::Arc::clone(&stored),
        catalog: catalog.clone(),
        scalar_subqueries: statement_context
            .take_scalar_subqueries()
            .iter()
            .filter_map(crate::StoredPlan::get)
            .collect(),
        brief: Default::default(),
    });
    let facts = match statement_context.cached_plan_digest() {
        Some(cached) => cached
            .get_or_init(|| std::sync::Arc::new(plan_facts(statement_context, physical, catalog)))
            .clone(),
        None => std::sync::Arc::new(plan_facts(statement_context, physical, catalog)),
    };
    let fast_candidate = match physical {
        PhysicalPlan::Projection(projection) => {
            projection.base.children().first().unwrap_or(physical)
        }
        _ => physical,
    };
    let runtime_stats_coll = statement_context
        .executor_runtime_stats_source()
        .map(|source| crate::StoredPlan::of_any(std::sync::Arc::clone(source) as _));
    let mut info = crate::ProcessPlanInfo {
        // The process list reads the brief binary plan while the statement
        // runs (Go `SetProcessInfo` encodes it before `ExecStmt.Exec`). It
        // is rendered when first read, from a context without runtime
        // statistics: what Go encodes before any executor ran. A physical
        // plan always has a root, so the encoding is never empty.
        // Go `GetBriefBinaryPlan`: none for a statement that reads a masked
        // column, whose plan holds original values.
        brief_binary_plan: if with_brief && !statement_context.reads_masked_column() {
            tidb_stmtctx::process_plan::BriefPlan::pending(tidb_stmtctx::BriefPlanSource::new(
                std::sync::Arc::clone(&renderer),
                false,
            ))
        } else {
            Default::default()
        },
        brief_plan_source: with_brief
            .then(|| tidb_stmtctx::BriefPlanSource::new(std::sync::Arc::clone(&renderer), true)),
        plan_facts: Some(facts),
        is_fast_plan: matches!(
            fast_candidate,
            PhysicalPlan::PointGet(_) | PhysicalPlan::TableDual(_)
        ),
        // Go `runStmt`: a binary-protocol EXECUTE's `currentPlan` is nil, so
        // its process info publishes no plan.
        stmt_plan: Some(crate::StoredPlan::new(std::sync::Arc::clone(&stored))),
        plan: (with_brief && !explains).then(|| crate::StoredPlan::new(std::sync::Arc::clone(&stored))),
        explain_marker: explains,
        in_explain: statement_context.in_explain_stmt(),
        // Go `SetProcessInfo`'s `RuntimeStatsColl: sc.RuntimeStatsColl`: the
        // one collection, stored once and shared by both readers.
        runtime_stats_coll: if with_brief { runtime_stats_coll.clone() } else { None },
        stmt_runtime_stats_coll: runtime_stats_coll,
        statement_memory: Some(crate::StoredPlan::new(statement_context.statement_memory().into_parts())),
        plan_source: Some(crate::PlanSource(renderer)),
        in_execute: statement_context.in_execute(),
        ..crate::ProcessPlanInfo::default()
    };
    // Go `SetProcessInfo`: `RedactPlanValues`, and `PlanExplainRows =
    // GetExplainRowsForPlan(p)` -- the row format rendered by this session,
    // whose plan rendering redacts the values (`PlanRedactLog`).
    if with_brief && statement_context.reads_masked_column() {
        info.redact_plan_values = true;
        let ctx = statement_context
            .clone()
            .without_process_plan_info()
            .with_executor_runtime_stats_source(None);
        info.plan_explain_rows = explain_connection_plan(physical, catalog, &ctx, ExplainFormat::Row)
            .ok()
            .map(|rows| {
                std::sync::Arc::new(
                    rows.iter()
                        .map(|row| {
                            row.iter()
                                .map(|value| match value {
                                    Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                                    Datum::Null => String::new(),
                                    other => format!("{other:?}"),
                                })
                                .collect()
                        })
                        .collect(),
                )
            });
    }
    // Go evaluates `StatsInfo(info.Plan)` on the process row's plan, which
    // a binary EXECUTE does not publish (`currentPlan` nil): only a row with
    // its own plan reads its tables' statistics.
    if with_brief && !explains {
        collect_stats_info(physical, catalog, &mut info.stats_info);
    }
    info
}



/// The facts of `physical` its every execution publishes the same
/// ([`tidb_stmtctx::process_plan::CachedPlanFacts`]).
fn plan_facts(
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
) -> tidb_stmtctx::process_plan::CachedPlanFacts {
    let (normalized_plan, plan_digest) = normalize_flat_plan(statement_context, physical, catalog);
    let (mut table_ids, mut index_names) = (smallvec::SmallVec::new(), smallvec::SmallVec::new());
    collect_executor_process_fields(physical, catalog, &mut table_ids, &mut index_names);
    let (is_tikv, is_tiflash) = crate::exec_stmt_observation::plan_storage_flags(physical);
    tidb_stmtctx::process_plan::CachedPlanFacts {
        normalized_plan,
        plan_digest,
        is_tikv,
        is_tiflash,
        table_ids: tidb_stmtctx::process_plan::CachedPlanFacts::table_ids_of(&table_ids),
        index_names: tidb_stmtctx::process_plan::CachedPlanFacts::index_names_of(index_names),
    }
}

/// Go `ExplainExec.executeAnalyzeExec`'s `RegisterStats(targetPlan.ID(),
/// ruRuntimeStats)`: the statement's RU, registered on the analyzed plan
/// once it ran -- before a read's executors close, after a write's.
pub(crate) fn register_ru_runtime_stats(statement_context: &crate::StmtContext, plan_id: i64) {
    let Some(source) = statement_context.executor_runtime_stats_source() else {
        return;
    };
    let ru_details = statement_context.ru_details();
    // Go `execdetails.SyncRUV2MetricsFromContext(ctx)`.
    if let Some(metrics) = statement_context.ruv2_metrics() {
        tidb_execdetails::ruv2_metrics::sync_ruv_2_metrics_from_ru_details(
            Some(metrics.as_ref()),
            ru_details.as_deref(),
        );
    }
    // Go `do.GetRUVersion()`: RU v2 statements show no RU v1 details.
    if let Some(ru_details) = ru_details {
        if tidb_topsql_stmtstats::bound_ru_version() != tidb_pd_client::rm_client::RuVersion::V2 {
            source.register_stats(
                plan_id,
                Box::new(tidb_execdetails::runtime_stats::RuRuntimeStats { ru_details: Some(ru_details.cloned()) }),
            );
        }
    }
}

/// Go `ExplainExec.registerExplainRUOperatorStats` and `RenderResult`'s
/// `ExplainFormatRU` arm over the executed target plan: the statement's RU
/// projected onto each flat-plan occurrence, or blank RU fields when the
/// calculation fails closed. `writes` is the committed payload an
/// autocommit write left before rendering.
fn explain_ru_rows(
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    scalar_subqueries: &[std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>],
    writes: crate::statement_ru_plan_walk::StatementRuWriteSnapshot,
) -> ExplainRows {
    let flat = tidb_planner::flat_plan::flatten_physical_plan(physical, true, scalar_subqueries);
    let source = statement_context.executor_runtime_stats_source();
    // Go: without a collector nothing is registered, and RenderResult falls
    // back to the legacy rendering.
    let ru_result = source.and_then(|source| source.runtime_stats_coll()).map(|coll| {
        let setup = crate::statement_ru_result::StatementRuCalculationSetup {
            // Go `statementRUFrontendCompileBytes` of the EXPLAIN statement:
            // its normalized SQL without the `explain analyze format = ?`
            // prefix. RU EXPLAIN never runs a cached plan.
            frontend_compile_bytes: crate::statement_ru_result::statement_ru_frontend_compile_bytes(
                false,
                statement_context.normalized_sql(),
                "",
            ),
            full_report: false,
        };
        let metrics = statement_context.ruv2_metrics();
        // Go `SyncRUV2MetricsFromContext(ctx)`.
        if let Some(metrics) = metrics {
            tidb_execdetails::ruv2_metrics::sync_ruv_2_metrics_from_ru_details(
                Some(metrics.as_ref()),
                statement_context.ru_details().as_deref(),
            );
        }
        let (_, result, _) = crate::statement_ru_plan_walk::calculate_statement_ru_with_operators(
            &flat,
            crate::statement_ru_plan_walk::classify_statement_ru_plan(physical, ""),
            Some(coll),
            metrics.map(std::convert::AsRef::as_ref),
            writes,
            setup,
            // Go `err == nil`: the analyzed statement ran to completion.
            true,
        );
        result
    });
    let rows = tidb_planner::common_plans::explain_ru_format_rows(
        statement_context,
        &flat,
        ru_result.as_ref().map(Option::as_ref),
    );
    rows.iter().map(|row| row.iter().map(|value| text(value)).collect()).collect()
}

fn render_physical_plan(
    eval_ctx: &dyn tidb_exprctx::Columns,
    statement_context: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    format: ExplainFormat,
    analyze: bool,
    runtime: bool,
    scalar_subqueries: &[std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>],
) -> Result<ExplainRows, DriverError> {
    if matches!(format, ExplainFormat::Vars) {
        return Ok(Vec::new());
    }
    if matches!(format, ExplainFormat::Dot) {
        return Ok(explain_dot_rows(physical));
    }
    if matches!(format, ExplainFormat::Ru) {
        return Ok(explain_ru_rows(
            statement_context,
            physical,
            scalar_subqueries,
            crate::statement_ru_plan_walk::StatementRuWriteSnapshot::default(),
        ));
    }
    if matches!(format, ExplainFormat::TidbJson | ExplainFormat::Binary) {
        // Go's binary operator carries `getPlanCost` (cost model ver2).
        let coster = matches!(format, ExplainFormat::Binary).then(|| {
            Ver2Coster::from_env(statement_context.optimizer_cost_env())
                .with_scan_penalty_vars(
                    statement_context.allow_prefer_range_scan(),
                    statement_context.get_index_force(),
                )
                .with_explain_cache()
        });
        let roots = physical_explain_roots(
            coster.as_ref(),
            eval_ctx,
            statement_context,
            false,
            physical,
            catalog,
            runtime,
            false,
            scalar_subqueries,
        );
        return Ok(if matches!(format, ExplainFormat::TidbJson) {
            vec![vec![text(&explain_tidb_json(&roots, analyze, total_memory_consumed(statement_context, analyze)))]]
        } else {
            vec![vec![text(&explain_binary_plan(statement_context, physical, roots))]]
        });
    }
    if matches!(format, ExplainFormat::Hint) {
        // Go `ExplainFormatHint`: the hints that reproduce the plan, then the
        // hints the statement itself wrote.
        let mut hints = tidb_planner::plan_hint::gen_hints_from_physical_plan(
            physical,
            &CatalogHints(catalog),
            &statement_context.block_as_names(),
        );
        hints.extend(statement_context.explain_table_hints().iter().cloned());
        return Ok(vec![vec![text(&tidb_hint::restore_optimizer_hints(&hints))]]);
    }
    let ignore_explain_id_suffix = matches!(format, ExplainFormat::Brief | ExplainFormat::PlanTree);
    if analyze && matches!(format, ExplainFormat::TrueCardCost) {
        tidb_planner::flat_plan::price_by_true_cardinality(statement_context, physical);
    }
    let coster = (matches!(
        format,
        ExplainFormat::Verbose | ExplainFormat::CostTrace | ExplainFormat::TrueCardCost
    ))
    .then(|| {
        Ver2Coster::from_env(statement_context.optimizer_cost_env())
            .with_scan_penalty_vars(
                statement_context.allow_prefer_range_scan(),
                statement_context.get_index_force(),
            )
            // Go encodes the plan (`binaryOpFromFlatOp`'s `getPlanCost`)
            // before it renders, which traces what planning did not price.
            .with_cost_trace(matches!(format, ExplainFormat::CostTrace))
            .with_explain_cache()
    });
    let roots = physical_explain_roots(
        coster.as_ref(),
        eval_ctx,
        statement_context,
        false,
        physical,
        catalog,
        runtime,
        ignore_explain_id_suffix,
        scalar_subqueries,
    );

    let mut rows = Vec::new();
    for root in roots {
        let mut explain = PlannerExplain::new(format, analyze, root);
        let mut explain_context = PlannerExplainContext::default();
        let rendered = explain
            .render_result(&mut explain_context)
            .map_err(|error| DriverError::unsupported(error.to_string()))?
            .to_vec();
        rows.extend(
            rendered
                .iter()
                .map(|row| row.iter().map(|value| text(value)).collect::<Vec<_>>()),
        );
    }
    if let (Some(total), Some(row)) = (total_memory_consumed(statement_context, analyze), rows.first_mut()) {
        // Go `row[7] = row[7] + "(Total: " + ... + ")"`, whatever column that is.
        row[7] = text(&format!("{}(Total: {total})", row[7].sql_string().unwrap_or_default()));
    }
    Ok(rows)
}

/// Go `Explain.RenderResult` under the memory debug mode: the most the
/// session's tracker held.
fn total_memory_consumed(ctx: &crate::StmtContext, analyze: bool) -> Option<String> {
    let (min_heap_in_use, alarm_ratio) = ctx.memory_debug_mode();
    (analyze && min_heap_in_use != 0 && alarm_ratio > 0)
        .then(|| tidb_memory::format_bytes(ctx.statement_memory().session_tracker().max_consumed()))
}







/// go `Explain.prepareDotInfo` (`pkg/planner/core/common_plans.go:1341`): the
/// plan rendered as one GraphViz `digraph` document in a single TEXT cell.
///
/// Go's `Update`, `Delete` and `Insert` are no `base.PhysicalPlan`, so their
/// graph has no row.
fn explain_dot_rows(physical: &PhysicalPlan) -> ExplainRows {
    if matches!(physical, PhysicalPlan::Dml(_)) {
        return Vec::new();
    }
    let mut buffer = String::new();
    buffer.push_str(&format!("\ndigraph {} {{\n", physical.explain_id(false)));
    prepare_task_dot(physical, false, "root", &mut buffer);
    buffer.push_str("}\n");
    vec![vec![text(&buffer)]]
}

/// Go `Explain.prepareTaskDot`: a `cluster<N>` subgraph for the task, with one
/// edge for each child of its operators, breadth first; then the tasks its
/// readers push down, and the edges to them. `is_child_of_inl` marks the table
/// side of an index lookup.
fn prepare_task_dot(plan: &PhysicalPlan, is_child_of_inl: bool, task_tp: &str, buffer: &mut String) {
    use std::fmt::Write as _;
    let _ = write!(
        buffer,
        "subgraph cluster{}{{\nnode [style=filled, color=lightgrey]\ncolor=black\nlabel = \"{task_tp}\"\n",
        plan.id()
    );
    if plan.children().is_empty() {
        let _ = writeln!(buffer, "\"{}\"", plan.explain_id(is_child_of_inl));
    }
    let mut cop_tasks: Vec<(&PhysicalPlan, bool)> = Vec::new();
    let mut pipelines = String::new();
    let mut queue = std::collections::VecDeque::from([plan]);
    while let Some(current) = queue.pop_front() {
        let first = cop_tasks.len();
        match current {
            PhysicalPlan::TableReader(reader) => {
                cop_tasks.extend(reader.table_plan.as_ref().map(|plan| (plan, false)));
            }
            PhysicalPlan::IndexReader(reader) => {
                cop_tasks.extend(reader.index_plan.as_ref().map(|plan| (plan, false)));
            }
            PhysicalPlan::IndexLookUpReader(reader) => {
                cop_tasks.extend(reader.table_plan.as_ref().map(|plan| (plan, true)));
                cop_tasks.extend(reader.index_plan.as_ref().map(|plan| (plan, false)));
            }
            PhysicalPlan::IndexMergeReader(reader) => {
                cop_tasks.extend(reader.partial_plans_raw.iter().map(|plan| (plan, false)));
                cop_tasks.extend(reader.table_plan.as_ref().map(|plan| (plan, true)));
            }
            _ => {}
        }
        for (task, _) in &cop_tasks[first..] {
            let _ = writeln!(pipelines, "\"{}\" -> \"{}\"", current.explain_id(false), task.explain_id(false));
        }
        for child in current.children() {
            let _ = writeln!(
                buffer,
                "\"{}\" -> \"{}\"",
                current.explain_id(is_child_of_inl),
                child.explain_id(is_child_of_inl)
            );
            queue.push_back(child);
        }
    }
    buffer.push_str("}\n");
    for (task, is_child_of_inl) in cop_tasks {
        prepare_task_dot(task, is_child_of_inl, "cop", buffer);
    }
    buffer.push_str(&pipelines);
}

/// Go `buildExplain` for a plain EXPLAIN: the target plan is built, not run
/// (`analyzeExec = b.build(v.TargetPlan)`), and then reported.
fn render_built_plan(
    ctx: &crate::StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    format: ExplainFormat,
    scalar_subqueries: &[std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>],
) -> Result<ExplainRows, DriverError> {
    // Go `ExecStmt.Exec` over the `Explain` plan: its target's plan digest
    // is published (and runaway-checked) before the executor is built.
    publish_physical_process_info(ctx, physical, catalog)?;
    crate::explain::build_for_explain(physical, catalog, ctx)?;
    render_physical_plan(ctx, ctx, physical, catalog, format, false, false, scalar_subqueries)
}

fn render_physical_query(
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
    analyze: bool,
) -> Result<ExplainRows, DriverError> {
    tidb_planner::preprocess::validate_query_usage(query, ctx)?;
    let (mut physical, scalar_subqueries) =
        crate::driver::optimize_query_stmt_with_scalar_subqueries(query, catalog, current_db, ctx)?;
    if analyze {
        crate::mem_table_retrieval::prepare_execution_plan(&mut physical, catalog, ctx)?;
    } else {
        crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
        publish_physical_process_info(ctx, &physical, catalog)?;
        crate::explain::build_for_explain(&physical, catalog, ctx)?;
    }
    crate::adapter::check_select_for_update(&physical, ctx)?;
    if analyze {
        crate::explain::execute_for_explain(
            &mut physical,
            catalog,
            ctx,
            &explain_field_types(format, true)?,
        )?;
    }
    render_physical_plan(
        ctx,
        ctx,
        &physical,
        catalog,
        format,
        analyze,
        analyze,
        &scalar_subqueries,
    )
}

/// Go master `Explain.RenderResult` over `MViewCompleteDeltaApply`, the
/// plan of the internal `RefreshMaterializedViewImplementStmt`: the root
/// with Go's `ExplainInfo` over the optimized diff source.
pub fn explain_mview_complete_delta_apply(
    plan: &tidb_planner::common_plans::MViewCompleteDeltaApply,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let mut physical = plan
        .root
        .clone()
        .ok_or_else(|| DriverError::from(tidb_terror::MysqlError::unknown("MViewCompleteDeltaApply: the plan is not optimized")))?;
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    render_physical_plan(ctx, ctx, &physical, catalog, format, false, false, &[])
}

/// Go master `Explain.RenderResult` over `MViewDeltaMerge`, FAST refresh's
/// internal `RefreshMaterializedViewImplementStmt` plan: the operator with
/// Go's `ExplainInfo` over the optimized merge source.
pub fn explain_mview_delta_merge(
    plan: &tidb_planner::common_plans::MViewDeltaMerge,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let mut physical = crate::driver::mview_delta_merge::planned(plan)?.root.clone();
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    render_physical_plan(ctx, ctx, &physical, catalog, format, false, false, &[])
}

/// The plan of a statement whose Go plan has an operator but no reader,
/// over the SELECT it reads, if any.
fn plan_of_operator(
    go_operator: &str,
    base: tidb_planner_core_operator_physicalop::BasePhysicalPlan,
    select_plan: Option<PhysicalPlan>,
) -> PhysicalPlan {
    PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(
        tidb_planner_core_operator_physicalop::PhysicalDmlRoot {
            base,
            go_operator: go_operator.to_owned(),
            select_plan,
            ..Default::default()
        },
    ))
}

/// [`publish_physical_process_info`] for an ANALYZE, whose plan is the
/// `Analyze` operator alone.
///
/// # Errors
/// The quarantine error of a KILL runaway watch.
pub(crate) fn publish_analyze_process_info(
    ctx: &crate::StmtContext,
    plan: &tidb_planner::plan_builder::analyze::Analyze,
    catalog: &SessionExtendedInfoSchema,
) -> Result<(), DriverError> {
    let base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(plan.id, "Analyze", 0);
    publish_process_info_over(ctx, || std::sync::Arc::new(plan_of_operator("Analyze", base, None)), catalog)
}

/// Go `Explain.RenderResult` over `ImportInto`: the operator over its
/// optimized SELECT, or alone for an import from files.
pub fn explain_import_into(
    import: &tidb_planner::common_plans::ImportInto,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let select_plan = import.select_plan.as_deref().map(|select| match select {
        tidb_planner::common_plans::Plan::Physical(select) => select.deep_clone(),
        _ => unreachable!("the SELECT of an import is optimized"),
    });
    let mut physical = plan_of_operator("ImportInto", import.base.clone(), select_plan);
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    render_built_plan(ctx, &physical, catalog, format, &[])
}

/// Reports a plan the statement already has -- EXPLAIN FORMAT =
/// 'plan_cache' over the plan the non-prepared cache gave it -- as EXPLAIN
/// rows, executing nothing.
pub fn explain_physical_plan(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let mut physical = physical.deep_clone();
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    render_built_plan(ctx, &physical, catalog, format, &[])
}

/// `EXPLAIN [FORMAT = f] FOR CONNECTION`: Go renders the target's retained
/// plan with the runtime statistics the target collected (`ctx` carries the
/// target's `RuntimeStatsColl`), so the result has the analyze columns.
pub fn explain_connection_plan(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let mut physical = physical.deep_clone();
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    // Go `Explain.RenderResult`: the analyze rows, from the target's
    // `RuntimeStatsColl`, when it has one (`ctx` carries it).
    let runtime = ctx.executor_runtime_stats_source().is_some();
    render_physical_plan(ctx, ctx, &physical, catalog, format, runtime, runtime, &[])
}

/// Go `Explain.RenderResult` over a DDL target (`EXPLAIN [ANALYZE] ALTER
/// TABLE`): its plan flattens to no operator (`flattenSingle` skips the
/// `_0` it has), so the row formats answer no row, while `hint`, `binary`
/// and `tidb_json` append their one cell -- the statement's table hints, an
/// empty binary plan, and `JSONToString(nil)`.
#[must_use]
pub fn explain_ddl_plan(statement_context: &crate::StmtContext, format: ExplainFormat) -> ExplainRows {
    match format {
        ExplainFormat::Hint => vec![vec![text(&tidb_hint::restore_optimizer_hints(statement_context.explain_table_hints()))]],
        ExplainFormat::Binary => vec![vec![text("")]],
        ExplainFormat::TidbJson => vec![vec![text("null\n")]],
        _ => Vec::new(),
    }
}

/// [`tidb_planner::explain::prepare_schema`] with the driver's error;
/// `runtime` when the target is analyzed or has runtime statistics.
///
/// # Errors
/// A format Go refuses.
pub fn explain_schema(format: ExplainFormat, runtime: bool) -> Result<tidb_planner::show_schema::PlanSchema, DriverError> {
    tidb_planner::explain::prepare_schema(format, runtime, false)
        .map_err(|error| DriverError::unsupported(error.to_string()))
}

fn explain_field_types(format: ExplainFormat, analyze: bool) -> Result<Vec<FieldType>, DriverError> {
    let (schema, _) = explain_schema(format, analyze)?;
    Ok(schema.columns.iter().map(|column| column.ret_type.as_deref().expect("a schema column has a type").clone()).collect())
}

/// Go `Explain.RenderResult` for a target whose brief binary plan it decodes
/// (`shouldDecodeBriefBinaryPlan`): `DecodeBinaryPlan4Connection`'s rows.
///
/// # Errors
/// A brief plan that does not decode.
pub fn explain_connection_brief_plan(
    brief_binary_plan: &str,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    Ok(tidb_plancodec::decode_binary_plan_for_connection(
        brief_binary_plan,
        format.as_str(),
        false,
    )
    .map_err(|error| DriverError::unsupported(error.to_string()))?
    .iter()
    .map(|row| row.iter().map(|value| text(value)).collect())
    .collect())
}

/// Go `buildExplain`: an analyzed statement renders from the statement's
/// `RuntimeStatsColl`, a fresh one whatever `tidb_enable_collect_execution_info`
/// says when the statement collects none, fed by its coprocessor responses.
pub(crate) fn explain_analyze_context(ctx: &crate::StmtContext) -> crate::StmtContext {
    if ctx.executor_runtime_stats_source().is_some() {
        return ctx.clone();
    }
    let coll = std::sync::Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None));
    let dist_sql_stats = tidb_distsql::select_result_stats::DistSqlStats {
        cpu_usage: ctx.sql_cpu_usages().cloned(),
        ru_details: ctx.ru_details(),
        ruv2_metrics: ctx.ruv2_metrics().cloned(),
        resource_group_name: ctx.resource_group_name().into(),
        report_ru_consumption: crate::table_reader::report_ru_consumption,
        ..tidb_distsql::select_result_stats::DistSqlStats::new(std::sync::Arc::clone(&coll))
    };
    ctx.clone()
        .with_executor_runtime_stats_source(Some(coll))
        .with_dist_sql_stats(Some(std::sync::Arc::new(dist_sql_stats)))
}

/// `EXPLAIN ANALYZE FORMAT = 'plan_cache'` over the plan the non-prepared
/// cache gave the statement: that plan RUNS, and each operator reports what
/// it produced, as [`explain_analyze_select_stmt`] does for a fresh plan.
pub fn explain_analyze_physical_plan(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    let mut physical = physical.deep_clone();
    crate::mem_table_retrieval::prepare_execution_plan(&mut physical, catalog, ctx)?;
    crate::explain::execute_for_explain(
        &mut physical,
        catalog,
        ctx,
        &explain_field_types(format, true)?,
    )?;
    render_physical_plan(ctx, ctx, &physical, catalog, format, true, true, &[])
}

/// Plans `select` and reports the plan as EXPLAIN rows, executing nothing:
/// the driver builds the pipeline, the trace records it, and it is dropped
/// undrained.
pub fn explain_select_stmt(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    render_physical_query(
        &tidb_ast::QueryStmt::Select(Box::new(select.clone())),
        catalog,
        current_db,
        ctx,
        format,
        false,
    )
}

/// The Index Advisor's `queryPlanCost`
/// ([`tidb_planner::statement_plan::query_plan_cost`]).
pub fn query_plan_cost(
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<f64, DriverError> {
    tidb_planner::statement_plan::query_plan_cost(
        &crate::driver::planner_bridge::driver_hooks(catalog),
        query,
        catalog,
        current_db,
        ctx,
    )
}




/// Plain `EXPLAIN` over a supported set operation.
pub fn explain_set_opr_stmt(
    set_opr: &tidb_ast::SetOprStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    render_physical_query(
        &tidb_ast::QueryStmt::SetOpr(Box::new(set_opr.clone())),
        catalog,
        current_db,
        ctx,
        format,
        false,
    )
}

/// `EXPLAIN ANALYZE <select>`: the same plan [`explain_select_stmt`] records,
/// but the query actually RUNS (real `EXPLAIN ANALYZE` executes the wrapped
/// statement to gather its runtime counters, confirmed by capture), and each
/// operator's `actRows` is the REAL row count that stage produced -- metered
/// by the trace on the executor it recorded, during that one execution.
/// Nothing is estimated, and nothing is run a second time to be counted.
pub fn explain_analyze_select_stmt(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    render_physical_query(
        &tidb_ast::QueryStmt::Select(Box::new(select.clone())),
        catalog,
        current_db,
        ctx,
        format,
        true,
    )
}

/// `EXPLAIN ANALYZE` over a supported set operation.
pub fn explain_analyze_set_opr_stmt(
    set_opr: &tidb_ast::SetOprStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    render_physical_query(
        &tidb_ast::QueryStmt::SetOpr(Box::new(set_opr.clone())),
        catalog,
        current_db,
        ctx,
        format,
        true,
    )
}

/// Plans an `INSERT` and reports the plan as EXPLAIN rows, executing nothing:
/// the driver returns before it writes. Go's `Insert_N` row carries none of
/// the estimate/access/info a read operator would (captured:
/// `[Insert_1 N/A root  N/A]`, both for a plain `VALUES` insert and for the
/// `Insert ... SELECT` form, where the select's own plan appears as
/// `Insert`'s one child).
pub fn explain_insert_stmt(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    // Go `buildInsert` resolves the target columns and checks a VALUES list's
    // width before it builds an INSERT ... SELECT's source.
    crate::driver::validate_insert_for_explain(insert, catalog, current_db, ctx, None)?;
    let (physical, planned) =
        crate::driver::build_insert_plan(&crate::driver::planner_bridge::driver_hooks(catalog), insert, catalog, current_db, ctx, false)?;
    crate::table_privilege::check_plan_privilege(ctx, catalog, &planned.visits)?;
    tidb_planner::privilege_check::check_table_mode_check_tables(&planned.table_mode_check_tables)?;
    // The source's own width: Go appends ON DUPLICATE fields past it.
    let select_width = match &physical {
        PhysicalPlan::Dml(root) => root.select_plan.as_ref().and_then(|select| {
            root.insert_select
                .as_ref()
                .and_then(|output| output.actual_col_len)
                .or_else(|| select.schema().map(|schema| schema.columns.len()))
        }),
        _ => None,
    };
    crate::driver::validate_insert_for_explain(insert, catalog, current_db, ctx, select_width)?;
    render_built_plan(ctx, &physical, catalog, format, &planned.scalar_subqueries)
}

/// An `EXPLAIN ANALYZE` write whose analyze child ran (Go `handleNoDelay`
/// drained the `ExplainExec`'s write): its RU stats register and its rows
/// render when its record set is read (`ExplainExec.executeAnalyzeExec`,
/// `RenderResult`), which for an autocommit statement is after `runStmt`
/// committed it (`IsExplainAnalyzeDML`).
pub struct AnalyzedWrite {
    ctx: crate::StmtContext,
    physical: std::sync::Arc<PhysicalPlan>,
    catalog: SessionExtendedInfoSchema,
    format: ExplainFormat,
    /// Go `SessionVars.MapScalarSubQ`: what the write's read evaluated.
    scalar_subqueries: Vec<std::sync::Arc<crate::driver::planner_bridge::ScalarSubqueryPlan>>,
}

impl AnalyzedWrite {
    /// Go `Explain.Schema` of the analyzed write.
    ///
    /// # Errors
    /// A format Go refuses.
    pub fn schema(&self) -> Result<tidb_planner::show_schema::PlanSchema, DriverError> {
        explain_schema(self.format, true)
    }

    /// The write's statement context, which rendering reports its warnings to.
    #[must_use]
    pub fn statement_context(&self) -> &crate::StmtContext {
        &self.ctx
    }

    /// The write's plan and the stats its execution collects.
    #[must_use]
    pub fn plan_and_runtime_stats(&self) -> Option<(&PhysicalPlan, &tidb_execdetails::runtime_stats::RuntimeStatsColl)> {
        let source: &dyn std::any::Any = self.ctx.executor_runtime_stats_source()?.as_ref();
        Some((&self.physical, source.downcast_ref()?))
    }

    /// Go `executeAnalyzeExec`'s `RURuntimeStats` registration, then
    /// `RenderResult`.
    ///
    /// # Errors
    /// A plan that does not render.
    pub fn render(&self, commit_details: Option<&tidb_execdetails::exec_details::CommitDetails>) -> Result<ExplainRows, DriverError> {
        register_ru_runtime_stats(&self.ctx, i64::from(self.physical.id()));
        if matches!(self.format, ExplainFormat::Ru) {
            // Go `snapshotStatementRUWrites(StmtCtx...CommitDetail)`: the
            // autocommit write committed before its EXPLAIN rendered.
            return Ok(explain_ru_rows(
                &self.ctx,
                &self.physical,
                &self.scalar_subqueries,
                crate::statement_ru_plan_walk::snapshot_statement_ru_writes(commit_details),
            ));
        }
        render_physical_plan(
            &self.ctx,
            &self.ctx,
            &self.physical,
            &self.catalog,
            self.format,
            true,
            true,
            &self.scalar_subqueries,
        )
    }
}

/// `EXPLAIN ANALYZE <insert>`: unlike [`explain_insert_stmt`], this really
/// inserts the row(s) -- real `EXPLAIN ANALYZE INSERT` executes the
/// statement (captured: the table has the new row afterward). The `Insert_N`
/// node's `actRows` is always `0`: Go's own `Insert_1` row shows `actRows`
/// `0` too (captured), because the insert executor's `Next()` produces no
/// rows of its own -- the write is a side effect, not this operator's
/// row-producing interface.
///
/// An `INSERT ... SELECT` source's `actRows` is metered on the SAME run that
/// feeds the insert, so a row this statement is about to write can never be
/// counted as one it read, and the source is read exactly once.
pub fn explain_analyze_insert_stmt(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
    planned: Option<std::sync::Arc<PhysicalPlan>>,
    batch: Option<&mut crate::driver::batch_dml::BatchDml<'_>>,
) -> Result<AnalyzedWrite, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    let (mut physical, planned) = match planned {
        // A plan the plan cache has: its expressions are the statement's.
        Some(physical) => (physical, None),
        None => {
            let (physical, planned) =
                crate::driver::build_insert_plan(&crate::driver::planner_bridge::driver_hooks(catalog), insert, catalog, current_db, ctx, false)?;
            (std::sync::Arc::new(physical), Some(planned))
        }
    };
    let scalar_subqueries =
        planned.as_ref().map(|planned| planned.scalar_subqueries.clone()).unwrap_or_default();
    // The executor consumes the expressions this builder already planned.
    run_insert_stmt_with_physical_and_visits(
        insert,
        catalog,
        current_db,
        ctx,
        Some(&mut physical),
        planned,
        batch,
    )?;
    // The write ran and closed (Go `handleNoDelayExecutor`).
    Ok(AnalyzedWrite {
        ctx: analyzed.clone(),
        physical,
        catalog: catalog.clone(),
        format,
        scalar_subqueries,
    })
}

/// Plans an `UPDATE` and reports the plan as EXPLAIN rows, executing nothing.
/// `Update_N`'s one child is the read the driver performs to find the rows to
/// update, with a `Selection` above it for the rest of the `WHERE`.
pub fn explain_update_stmt(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    if let Some((physical, scalar_subqueries)) = crate::driver::multi_dml_explain_plan(&crate::driver::planner_bridge::driver_hooks(catalog), crate::driver::MultiDmlRef::Update(update),
        catalog,
        current_db,
        ctx,
    )? {
        return render_built_plan(ctx, &physical, catalog, format, &scalar_subqueries);
    }
    let source = crate::driver::update_source_query(update).ok_or_else(|| {
        DriverError::unsupported("UPDATE has no single-table source")
    })?;
    let fk_spec = crate::driver::build_tbl_2_update_columns(update, current_db)?;
    let (physical, scalar_subqueries) = crate::driver::physical_dml_plan_and_scalar_subqueries(&crate::driver::planner_bridge::driver_hooks(catalog), "Update",
        Some(&source),
        crate::driver::MultiDmlRef::Update(update),
        catalog,
        current_db,
        ctx,
        &fk_spec,
    )?;
    render_built_plan(ctx, &physical, catalog, format, &scalar_subqueries)
}

/// Plans a `DELETE` and reports the plan as EXPLAIN rows, executing nothing.
/// See [`explain_update_stmt`]: `Delete_N`'s child is the same read plan.
pub fn explain_delete_stmt(
    delete: &tidb_ast::DeleteStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
) -> Result<ExplainRows, DriverError> {
    if let Some((physical, scalar_subqueries)) = crate::driver::multi_dml_explain_plan(&crate::driver::planner_bridge::driver_hooks(catalog), crate::driver::MultiDmlRef::Delete(delete),
        catalog,
        current_db,
        ctx,
    )? {
        return render_built_plan(ctx, &physical, catalog, format, &scalar_subqueries);
    }
    let source = crate::driver::delete_source_query(delete).ok_or_else(|| {
        DriverError::unsupported("DELETE has no single-table source")
    })?;
    let fk_spec = crate::driver::fk_spec_for_delete(delete, current_db)?;
    let (physical, scalar_subqueries) = crate::driver::physical_dml_plan_and_scalar_subqueries(&crate::driver::planner_bridge::driver_hooks(catalog), "Delete",
        Some(&source),
        crate::driver::MultiDmlRef::Delete(delete),
        catalog,
        current_db,
        ctx,
        &fk_spec,
    )?;
    render_built_plan(ctx, &physical, catalog, format, &scalar_subqueries)
}

/// `EXPLAIN ANALYZE <update>`: unlike [`explain_update_stmt`], this really
/// runs the `UPDATE` (captured: the table's rows change afterward, both for a
/// primary-key `WHERE` and an ordinary-column one). The read child's
/// `actRows` come off that same run: the read node's is the number of records
/// the update's own read examined, and `Selection`'s the number its own
/// `WHERE` passed -- both confirmed by capture. Like `Insert_1`, `Update_N`'s
/// own `actRows` is always `0` (captured): the write is a side effect, not a
/// row this operator's `Next()` produces.
pub fn explain_analyze_update_stmt(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
    planned: Option<std::sync::Arc<PhysicalPlan>>,
) -> Result<AnalyzedWrite, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    let (mut physical, scalar_subqueries) = match planned {
        // A plan the plan cache has: its expressions are the statement's.
        Some(physical) => (physical, Vec::new()),
        None => {
            let (physical, scalar_subqueries) = match crate::driver::multi_dml_explain_plan(&crate::driver::planner_bridge::driver_hooks(catalog), crate::driver::MultiDmlRef::Update(update),
                catalog,
                current_db,
                ctx,
            )? {
                Some(planned) => planned,
                None => {
                    let source = crate::driver::update_source_query(update).ok_or_else(|| {
                        DriverError::unsupported("UPDATE has no single-table source")
                    })?;
                    crate::driver::physical_dml_plan_and_scalar_subqueries(&crate::driver::planner_bridge::driver_hooks(catalog), "Update",
                        Some(&source),
                        crate::driver::MultiDmlRef::Update(update),
                        catalog,
                        current_db,
                        ctx,
                        &crate::driver::build_tbl_2_update_columns(update, current_db)?,
                    )?
                }
            };
            (std::sync::Arc::new(physical), scalar_subqueries)
        }
    };
    // The writes add their affected rows to the statement (Go `AddAffectedRows`).
    run_update_stmt_with_physical(
        update,
        catalog,
        current_db,
        ctx,
        Some(&mut physical),
    )?;
    // The write ran and closed (Go `handleNoDelayExecutor`).
    Ok(AnalyzedWrite {
        ctx: analyzed.clone(),
        physical,
        catalog: catalog.clone(),
        format,
        scalar_subqueries,
    })
}

/// `EXPLAIN ANALYZE <delete>`: see [`explain_analyze_update_stmt`] -- the
/// same real read-then-write shape, over the delete driver.
pub fn explain_analyze_delete_stmt(
    delete: &tidb_ast::DeleteStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    format: ExplainFormat,
    planned: Option<std::sync::Arc<PhysicalPlan>>,
    batch: Option<&mut crate::driver::batch_dml::BatchDml<'_>>,
) -> Result<AnalyzedWrite, DriverError> {
    let analyzed = explain_analyze_context(ctx);
    let ctx = &analyzed;
    let (mut physical, scalar_subqueries) = match planned {
        // A plan the plan cache has: its expressions are the statement's.
        Some(physical) => (physical, Vec::new()),
        None => {
            let (physical, scalar_subqueries) = match crate::driver::multi_dml_explain_plan(&crate::driver::planner_bridge::driver_hooks(catalog), crate::driver::MultiDmlRef::Delete(delete),
                catalog,
                current_db,
                ctx,
            )? {
                Some(planned) => planned,
                None => {
                    let source = crate::driver::delete_source_query(delete).ok_or_else(|| {
                        DriverError::unsupported("DELETE has no single-table source")
                    })?;
                    crate::driver::physical_dml_plan_and_scalar_subqueries(&crate::driver::planner_bridge::driver_hooks(catalog), "Delete",
                        Some(&source),
                        crate::driver::MultiDmlRef::Delete(delete),
                        catalog,
                        current_db,
                        ctx,
                        &crate::driver::fk_spec_for_delete(delete, current_db)?,
                    )?
                }
            };
            (std::sync::Arc::new(physical), scalar_subqueries)
        }
    };
    // The writes add their affected rows to the statement (Go `AddAffectedRows`).
    run_delete_stmt_with_physical(
        delete,
        catalog,
        current_db,
        ctx,
        Some(&mut physical),
        batch,
    )?;
    // The write ran and closed (Go `handleNoDelayExecutor`).
    Ok(AnalyzedWrite {
        ctx: analyzed.clone(),
        physical,
        catalog: catalog.clone(),
        format,
        scalar_subqueries,
    })
}

/// Go `Explain.Rows`, as the chunk rows `ExplainExec.Next` answers.
pub type ExplainRows = Vec<Vec<Datum>>;

fn text(value: &str) -> Datum {
    Datum::Bytes(value.as_bytes().to_vec())
}

/// Go `genBriefPlanWithSCtx` (`pkg/planner/optimize.go`): the optimized
/// plan's digest (`NormalizeFlatPlan`), the hints that reproduce it
/// (`GenHintsFromFlatPlan`, restored) and its `EXPLAIN FORMAT='brief'` rows.
pub fn gen_brief_plan(
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(String, String, Vec<Vec<String>>), DriverError> {
    tidb_planner::optimize::gen_brief_plan(&crate::driver::planner_bridge::driver_hooks(catalog), query, catalog, current_db, ctx)
}

/// Go `calculatePlanDigestFunc` (`pkg/planner/optimize.go`): the digest of
/// the plan the optimizer picks for `query`.
pub fn calculate_plan_digest(
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<String, DriverError> {
    tidb_planner::optimize::calculate_plan_digest(&crate::driver::planner_bridge::driver_hooks(catalog), query, catalog, current_db, ctx)
}

/// Go `recordRelevantOptVarsAndFixes` (`pkg/planner/optimize.go`): the
/// optimizer variables and fixes `query`'s optimization consults, sorted.
pub fn record_relevant_opt_vars_and_fixes(
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(Vec<String>, Vec<u64>), DriverError> {
    tidb_planner::optimize::record_relevant_opt_vars_and_fixes(&crate::driver::planner_bridge::driver_hooks(catalog), query, catalog, current_db, ctx)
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
            match root.select_plan.as_ref() {
                Some(select) => select,
                None => return Ok(()),
            }
        }
        _ => plan,
    };
    ExecutorBuilder::new(catalog, ctx).build(target).map(drop)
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
    crate::explain::publish_physical_process_info(ctx, physical, catalog)?;
    let mut root = ExecutorBuilder::new(catalog, ctx).build(physical)?;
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
            crate::driver::next_executor(root.as_mut(), &mut req, &ctx.statement_memory())?;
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
pub(crate) fn with_close_error(result: Result<(), DriverError>, close_result: Result<(), DriverError>) -> Result<(), DriverError> {
    match (result, close_result) {
        (Err(error), Err(close_error)) => Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
            "{}, {}",
            error.error_string(),
            close_error.error_string()
        )))),
        (result, close_result) => result.and(close_result),
    }
}

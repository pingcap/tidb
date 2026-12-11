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

//! Go `pkg/executor/statement_ru_plan_walk.go`: the statement-RU calculation
//! over the executed flat plan and the statement's runtime evidence.

use tidb_execdetails::runtime_stats::RuntimeStatsColl;
use tidb_execdetails::ruv2_metrics::RUV2Metrics;
use tidb_kv::store_type::StoreType;
use tidb_planner::common_plans::{ExplainRuOperatorResult, ExplainRuResult};
use tidb_planner::flat_plan::{
    FlatOperator, FlatOperatorLabel, FlatOrigin, FlatPhysicalPlan, FlatPlanTree,
};
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
use tidb_planner_core_operator_physicalop::shuffle::PartitionSplitterType;
use tidb_planner_core_operator_physicalop::{PhysicalPlan, PhysicalShuffle, PhysicalWindow};
use tidb_resourcegroup_ruv2::StmtUnits;

use crate::statement_ru_mpp::{
    collect_statement_ru_mpp_network, collect_statement_ru_mpp_scan_bytes,
    collect_statement_ru_operator_hash_state_rows, statement_ru_operator_runs_at_mpp,
};
use crate::statement_ru_reporting::{
    statement_ru_failed, statement_ru_operator_for_plan, statement_ru_terminal_failure,
    StatementRuEngine, StatementRuOperator, StatementRuOperatorState,
    STATEMENT_RU_TIFLASH_MULTIPLIER,
};
use crate::statement_ru_result::{
    classify_statement_ru_scan_evidence, current_statement_ru_weights, new_statement_ru_calculator,
    StatementRuCalculationSetup, StatementRuCalculator, StatementRuFinalizedSnapshot,
    StatementRuScanEvidenceState,
};

/// Go `statementRUWriteSnapshot`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatementRuWriteSnapshot {
    pub(crate) keys: i64,
    pub(crate) bytes: i64,
}

/// Go `snapshotStatementRUWrites`: the committed transaction's write keys
/// and bytes.
#[must_use]
pub fn snapshot_statement_ru_writes(
    details: Option<&tidb_execdetails::exec_details::CommitDetails>,
) -> StatementRuWriteSnapshot {
    details.map_or_else(StatementRuWriteSnapshot::default, |details| {
        StatementRuWriteSnapshot {
            keys: i64::try_from(details.write_keys).unwrap_or(i64::MAX),
            bytes: i64::try_from(details.write_size).unwrap_or(i64::MAX),
        }
    })
}

/// Go `statementRUPlanKind`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum StatementRuPlanKind {
    #[default]
    Other,
    Write,
    Commit,
    Analyze,
    PointLookup,
}

/// Go `statementRUPlanInfo`'s kind and SQL type: Go's
/// `classifyStatementRUPlan` reads both off the executed plan, which here
/// does not record REPLACE, so the statement classifies it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StatementRuPlanInfo {
    pub(crate) kind: StatementRuPlanKind,
    pub(crate) sql_type: &'static str,
}

impl Default for StatementRuPlanInfo {
    fn default() -> Self {
        Self {
            kind: StatementRuPlanKind::Other,
            sql_type: "select",
        }
    }
}

/// Go `statementRUOperatorResult`: a value-only occurrence result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StatementRuOperatorResult {
    pub(crate) state: StatementRuOperatorState,
    pub(crate) output_rows: i64,
}

fn operator_state(state: StatementRuOperatorState) -> StatementRuOperatorResult {
    StatementRuOperatorResult {
        state,
        output_rows: 0,
    }
}

/// Go `calculateStatementRUPointLookup`.
pub(crate) fn calculate_statement_ru_point_lookup(
    plan_id: i32,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    metrics: Option<&RUV2Metrics>,
    setup: StatementRuCalculationSetup,
    root_eof: bool,
) -> (StatementRuFinalizedSnapshot, bool) {
    if plan_id <= 0 {
        return (
            statement_ru_failed(StatementRuOperatorState::Invalid),
            false,
        );
    }
    let Some(mut calculator) = new_statement_ru_terminal_calculator(metrics, setup, root_eof)
    else {
        return (statement_ru_terminal_failure(root_eof), false);
    };
    let before_point = calculator.units;
    let state =
        collect_statement_ru_point_lookup_evidence(plan_id, runtime_stats_coll, &mut calculator);
    if state != StatementRuOperatorState::Complete {
        return (statement_ru_failed(state), false);
    }
    calculator.units.operator_num += 1.0;
    calculator.compute[StatementRuEngine::TiDb as usize].operator_num += 1.0;
    if calculator.report.is_some() {
        let point_units = calculator.units.sub(before_point);
        if let Some(report) = &mut calculator.report {
            report.add_operator(
                StatementRuEngine::TiDb,
                StatementRuOperator::PointLookup,
                point_units,
            );
        }
    }
    calculator.finalize()
}

/// Go `calculateStatementRU`: walks the borrowed flat-plan occurrences and
/// builds one value-only result. Scan evidence belongs to the reader request
/// that produced it, so it is accumulated at the reader occurrence.
pub(crate) fn calculate_statement_ru(
    flat: &FlatPhysicalPlan<'_>,
    plan_info: StatementRuPlanInfo,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    metrics: Option<&RUV2Metrics>,
    writes: StatementRuWriteSnapshot,
    setup: StatementRuCalculationSetup,
    root_eof: bool,
) -> (StatementRuFinalizedSnapshot, bool) {
    calculate_statement_ru_internal(
        flat,
        plan_info,
        runtime_stats_coll,
        metrics,
        writes,
        setup,
        root_eof,
        None,
    )
}

/// Go `calculateStatementRUWithOperators`: the formal result plus the
/// per-operator RU of synchronous RU EXPLAIN.
#[allow(clippy::too_many_arguments)]
pub(crate) fn calculate_statement_ru_with_operators(
    flat: &FlatPhysicalPlan<'_>,
    plan_info: StatementRuPlanInfo,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    metrics: Option<&RUV2Metrics>,
    writes: StatementRuWriteSnapshot,
    setup: StatementRuCalculationSetup,
    root_eof: bool,
) -> (StatementRuFinalizedSnapshot, Option<ExplainRuResult>, bool) {
    let mut operator_rus = ExplainRuResult::new(flat);
    let (finalized, ok) = calculate_statement_ru_internal(
        flat,
        plan_info,
        runtime_stats_coll,
        metrics,
        writes,
        setup,
        root_eof,
        Some(&mut operator_rus),
    );
    if !ok {
        return (finalized, None, false);
    }
    operator_rus.total_ru = finalized.result.total_ru;
    (finalized, Some(operator_rus), true)
}

/// Go `calculateStatementRUInternal`: one forest traversal shared by the
/// formal statement RU and synchronous RU EXPLAIN (`operator_rus`).
#[allow(clippy::too_many_arguments)]
fn calculate_statement_ru_internal(
    flat: &FlatPhysicalPlan<'_>,
    plan_info: StatementRuPlanInfo,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    metrics: Option<&RUV2Metrics>,
    writes: StatementRuWriteSnapshot,
    setup: StatementRuCalculationSetup,
    root_eof: bool,
    mut operator_rus: Option<&mut ExplainRuResult>,
) -> (StatementRuFinalizedSnapshot, bool) {
    if flat.main.is_empty() {
        return (
            statement_ru_failed(StatementRuOperatorState::Invalid),
            false,
        );
    }
    let Some(mut calculator) = new_statement_ru_terminal_calculator(metrics, setup, root_eof)
    else {
        return (statement_ru_terminal_failure(root_eof), false);
    };
    #[allow(clippy::cast_precision_loss, reason = "Go float64(int64)")]
    if matches!(
        plan_info.kind,
        StatementRuPlanKind::Write | StatementRuPlanKind::Commit
    ) {
        calculator.units.write_keys = writes.keys as f64;
        calculator.units.write_bytes = writes.bytes as f64;
    }
    // The forest consumes only currently visible typed evidence, so the
    // calibration stays Incomplete; invalid values and malformed trees fail
    // closed.
    if plan_info.kind == StatementRuPlanKind::Write {
        calculator.units.write_statement = 1.0;
    }
    let main_root_units = calculator.units;
    let main_result = calculate_statement_ru_plan(
        &flat.main,
        0,
        runtime_stats_coll,
        &mut calculator,
        main_root_units,
        operator_rus
            .as_deref_mut()
            .map(|rus| rus.main.as_mut_slice()),
    );
    if main_result.state != StatementRuOperatorState::Complete {
        return (statement_ru_failed(main_result.state), false);
    }
    // FlattenPhysicalPlan deduplicates definitions by CTE IDForStorage:
    // walking each tree once charges one shared producer once.
    for (ordinal, tree) in flat.ctes.iter().enumerate() {
        let result = calculate_statement_ru_plan(
            tree,
            0,
            runtime_stats_coll,
            &mut calculator,
            StmtUnits::default(),
            operator_rus
                .as_deref_mut()
                .and_then(|rus| rus.ctes.get_mut(ordinal))
                .map(Vec::as_mut_slice),
        );
        if result.state != StatementRuOperatorState::Complete {
            return (statement_ru_failed(result.state), false);
        }
    }
    for (ordinal, tree) in flat.scalar_sub_queries.iter().enumerate() {
        let result = calculate_statement_ru_plan(
            tree,
            0,
            runtime_stats_coll,
            &mut calculator,
            StmtUnits::default(),
            operator_rus
                .as_deref_mut()
                .and_then(|rus| rus.scalar_sub_queries.get_mut(ordinal))
                .map(Vec::as_mut_slice),
        );
        if result.state != StatementRuOperatorState::Complete {
            return (statement_ru_failed(result.state), false);
        }
    }
    let (mut finalized, ok) = calculator.finalize();
    if ok {
        finalized.sql_type = plan_info.sql_type;
    }
    (finalized, ok)
}

/// Go `newStatementRUTerminalCalculator`: adds the statement-wide RU v2
/// TiKV coprocessor response bytes once; per-reader accounting would count
/// the aggregate more than once. `None` is Go's `false`.
#[allow(clippy::cast_precision_loss, reason = "Go float64(int64)")]
fn new_statement_ru_terminal_calculator(
    metrics: Option<&RUV2Metrics>,
    setup: StatementRuCalculationSetup,
    root_eof: bool,
) -> Option<StatementRuCalculator> {
    if !root_eof {
        return None;
    }
    let mut calculator = new_statement_ru_calculator(setup);
    if let Some(metrics) = metrics.filter(|metrics| !metrics.bypass()) {
        let net_bytes = metrics.tikv_coprocessor_response_bytes();
        if net_bytes < 0 {
            return None;
        }
        calculator.units.net_bytes = net_bytes as f64;
        if net_bytes != 0 {
            if let Some(report) = &mut calculator.report {
                report.add(
                    StatementRuEngine::TiKv,
                    StatementRuOperator::CopTransport,
                    StmtUnits {
                        net_bytes: net_bytes as f64,
                        ..StmtUnits::default()
                    },
                );
            }
        }
    }
    Some(calculator)
}

/// Go `calculateStatementRUPlan`: evaluates one subtree of a canonical
/// preorder tree, children before their parent.
fn calculate_statement_ru_plan(
    tree: &FlatPlanTree<'_>,
    operator_index: usize,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
    root_owned_units: StmtUnits,
    operator_rus: Option<&mut [ExplainRuOperatorResult]>,
) -> StatementRuOperatorResult {
    if !validate_statement_ru_flat_tree(tree) {
        return operator_state(StatementRuOperatorState::Invalid);
    }
    let mut operator_rus = operator_rus;
    calculate_statement_ru_plan_child_first(
        tree,
        operator_index,
        runtime_stats_coll,
        calculator,
        tree.len(),
        true,
        root_owned_units,
        &mut operator_rus,
    )
}

/// Go `statementRUUnusedProbe` (Go master 7c8e52827d): only the parent can
/// tell that a probe subtree was never started. Missing execution stats and
/// a probe that actually ran but returned no rows both keep its charge.
fn statement_ru_unused_probe(
    tree: &FlatPlanTree<'_>,
    parent: &FlatOperator<'_>,
    stats: Option<&RuntimeStatsColl>,
) -> bool {
    let Some(stats) = stats else {
        return false;
    };
    match parent.origin {
        FlatOrigin::Plan(PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_)) => {
            // These joins create inner tasks from batches of outer rows.
            // Labels identify the outer child in both physical and
            // build-first display order.
            for &index in &parent.children_idx {
                let outer = &tree[index];
                if outer.label == FlatOperatorLabel::BuildSide && outer.is_root {
                    let rows = stats.get_root_rows_snapshot(i64::from(outer.origin.id()));
                    return rows.observed() && rows.rows == 0;
                }
            }
            false
        }
        FlatOrigin::Plan(PhysicalPlan::IndexMergeReader(_)) => {
            statement_ru_table_task_count(stats, i64::from(parent.origin.id())) == Some(0)
        }
        FlatOrigin::Plan(PhysicalPlan::IndexLookUpReader(reader)) => {
            if let Some(tasks) = statement_ru_table_task_count(stats, i64::from(parent.origin.id()))
            {
                return tasks == 0;
            }
            let (Some(index_plan), Some(table_plan)) =
                (reader.index_plan.as_deref(), reader.table_plan.as_deref())
            else {
                return false;
            };
            let build = stats.get_cop_rows_snapshot(i64::from(index_plan.id()));
            if !build.complete() || build.rows != 0 {
                return false;
            }
            // A recorded probe response is direct evidence of execution,
            // including an empty scan.
            let probe_id = i64::from(table_plan.id());
            stats.get_cop_scan_detail(probe_id).is_none()
                && stats.get_cop_rows_snapshot(probe_id).expected_summaries == 0
        }
        _ => false,
    }
}

/// Go `statementRUTableTaskCount`: the table tasks an IndexLookUp or
/// IndexMerge reader's runtime stats recorded.
fn statement_ru_table_task_count(stats: &RuntimeStatsColl, reader_id: i64) -> Option<i64> {
    let root = stats.get_root_stats_if_exists(reader_id)?;
    let root = root
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, groups) = root.merge_stats();
    groups.iter().find_map(|group| {
        let group = group.as_any();
        group
            .downcast_ref::<crate::index_lookup_stats::IndexLookUpRunTimeStatsSnapshot>()
            .map(crate::index_lookup_stats::IndexLookUpRunTimeStatsSnapshot::table_task_num)
            .or_else(|| {
                group
                    .downcast_ref::<crate::index_lookup_stats::IndexMergeRuntimeStatSnapshot>()
                    .map(crate::index_lookup_stats::IndexMergeRuntimeStatSnapshot::table_task_num)
            })
    })
}

/// Go `validateStatementRUFlatTree`: every child subtree must begin
/// exactly where the preceding one ends, so duplicate references,
/// backward edges and unreachable entries fail closed.
pub(crate) fn validate_statement_ru_flat_tree(tree: &FlatPlanTree<'_>) -> bool {
    if tree.is_empty() {
        return false;
    }
    matches!(validate_statement_ru_flat_subtree(tree, 0, tree.len()), Some(next) if next == tree.len())
}

/// Go `validateStatementRUFlatSubtree`.
fn validate_statement_ru_flat_subtree(
    tree: &FlatPlanTree<'_>,
    operator_index: usize,
    remaining_depth: usize,
) -> Option<usize> {
    if operator_index >= tree.len() || remaining_depth == 0 {
        return None;
    }
    let mut next = operator_index + 1;
    for &child_index in &tree[operator_index].children_idx {
        if child_index != next || child_index <= operator_index {
            return None;
        }
        next = validate_statement_ru_flat_subtree(tree, child_index, remaining_depth - 1)?;
    }
    Some(next)
}

/// Go `calculateStatementRUPlanChildFirst`.
#[allow(clippy::too_many_lines, clippy::cast_precision_loss)]
fn calculate_statement_ru_plan_child_first(
    tree: &FlatPlanTree<'_>,
    operator_index: usize,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
    remaining_depth: usize,
    mut count_operators: bool,
    root_owned_units: StmtUnits,
    operator_rus: &mut Option<&mut [ExplainRuOperatorResult]>,
) -> StatementRuOperatorResult {
    use StatementRuOperatorState::{Complete, Invalid, Unsupported};
    if operator_index >= tree.len() || remaining_depth == 0 {
        return operator_state(Invalid);
    }
    let operator = &tree[operator_index];
    let weights = current_statement_ru_weights();
    let (before_subtree, before_subtree_tiflash_ru) = if operator_rus.is_some() {
        (calculator.units, calculator.tiflash_ru(&weights))
    } else {
        (StmtUnits::default(), 0.0)
    };
    let mut children = Vec::with_capacity(operator.children_idx.len());
    let mut child_state = Complete;
    for &child_index in &operator.children_idx {
        // Go master 7c8e52827d: a probe subtree its parent never started is
        // not charged as operators.
        let mut count_child = count_operators;
        if count_child && tree[child_index].label == FlatOperatorLabel::ProbeSide {
            count_child = !statement_ru_unused_probe(tree, operator, runtime_stats_coll);
        }
        let child = calculate_statement_ru_plan_child_first(
            tree,
            child_index,
            runtime_stats_coll,
            calculator,
            remaining_depth - 1,
            count_child,
            root_owned_units,
            operator_rus,
        );
        child_state = merge_statement_ru_operator_state(child_state, child.state);
        children.push(child);
    }
    if child_state != Complete {
        return operator_state(child_state);
    }

    // After a successful statement teardown, absent local counters
    // contribute zero; missing cop summaries contribute no rows, while
    // independently observed descendant work stays chargeable.
    let mut output_rows = 0_i64;
    let plan_id = i64::from(operator.origin.id());
    if let Some(coll) = runtime_stats_coll {
        if operator.is_root {
            let snapshot = coll.get_root_rows_snapshot(plan_id);
            if snapshot.invalid() {
                return operator_state(Invalid);
            }
            output_rows = snapshot.rows;
        } else if statement_ru_operator_runs_at_mpp(operator) {
            let snapshot = coll
                .get_tiflash_execution_units(plan_id)
                .unwrap_or_default();
            if snapshot.invalid || snapshot.rows > i64::MAX.unsigned_abs() {
                return operator_state(Invalid);
            }
            output_rows = snapshot.rows as i64;
        } else {
            let snapshot = coll.get_cop_rows_snapshot(plan_id);
            if snapshot.invalid {
                return operator_state(Invalid);
            }
            output_rows = snapshot.rows;
        }
    }
    if output_rows < 0 {
        return operator_state(Invalid);
    }

    let before_cpu = calculator.units.cpu_work;
    let before_hash_state = calculator.units.hash_state_rows;
    let before_join_output = calculator.units.join_output_rows;
    let before_net = calculator.units.net_bytes;
    let before_cross_az = calculator.units.cross_az_net_bytes;
    let before_operator = calculator.units;
    let before_operator_tiflash_ru = if operator_rus.is_some() {
        calculator.tiflash_ru(&weights)
    } else {
        0.0
    };
    let child_rows = |ordinal: usize| {
        children
            .get(ordinal)
            .map_or(0.0, |child: &StatementRuOperatorResult| {
                child.output_rows as f64
            })
    };

    match operator.origin {
        FlatOrigin::Analyze(_) => {
            // ANALYZE can issue independent requests for indexes, partitions
            // and split ranges. Its scan-byte estimate is accumulated once per
            // logical request before their nonlinear scan-detail fields are
            // flattened.
            if !operator.is_root || !operator.children_idx.is_empty() {
                return operator_state(Unsupported);
            }
            if let Some(scan_bytes) =
                runtime_stats_coll.and_then(|coll| coll.get_analyze_scan_bytes(plan_id))
            {
                if !add_statement_ru_scan_bytes(calculator, scan_bytes) {
                    return operator_state(Invalid);
                }
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Dml(root))
            if matches!(root.go_operator.as_str(), "Insert" | "Update" | "Delete") =>
        {
            let Some(coll) = runtime_stats_coll.filter(|_| operator.is_root) else {
                return operator_state(Unsupported);
            };
            let Some(work) = coll.get_root_write_cpu_work(plan_id) else {
                return operator_state(Unsupported);
            };
            if !add_statement_ru_cpu_work(calculator, work) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::TableReader(reader)) => {
            // Count the pushed operators. The reader owns their request-level
            // scan bytes.
            count_operators = false;
            if operator.is_root
                && reader.store_type == StoreType::TiFlash
                && reader.read_req_type == ReadReqType::Mpp
                && children.len() == 1
            {
                let state = collect_statement_ru_mpp_scan_bytes(
                    tree,
                    operator.children_idx[0],
                    runtime_stats_coll,
                    calculator,
                );
                if state != Complete {
                    return operator_state(state);
                }
            } else {
                // A TableReader contributes its single TiKV table
                // request's scan evidence once.
                let Some(table_plan) = reader.table_plan.as_deref() else {
                    return operator_state(Unsupported);
                };
                if !operator.is_root
                    || reader.store_type != StoreType::TiKv
                    || reader.read_req_type != ReadReqType::Cop
                    || operator.children_idx.len() != 1
                {
                    return operator_state(Unsupported);
                }
                let state = collect_statement_ru_reader_scan_bytes(
                    tree,
                    operator,
                    runtime_stats_coll,
                    calculator,
                    &[table_plan],
                );
                if state != Complete {
                    return operator_state(state);
                }
            }
        }
        FlatOrigin::Plan(PhysicalPlan::IndexReader(reader)) => {
            let Some(index_plan) = reader.index_plan.as_deref() else {
                return operator_state(Unsupported);
            };
            if !operator.is_root || operator.children_idx.len() != 1 {
                return operator_state(Unsupported);
            }
            let state = collect_statement_ru_reader_scan_bytes(
                tree,
                operator,
                runtime_stats_coll,
                calculator,
                &[index_plan],
            );
            if state != Complete {
                return operator_state(state);
            }
            count_operators = false;
        }
        FlatOrigin::Plan(PhysicalPlan::IndexLookUpReader(reader)) => {
            // Distinct index/build and table/probe requests, each collected
            // once at this boundary.
            let (Some(index_plan), Some(table_plan)) =
                (reader.index_plan.as_deref(), reader.table_plan.as_deref())
            else {
                return operator_state(Unsupported);
            };
            if !operator.is_root
                || reader.index_look_up_push_down
                || std::ptr::eq(index_plan, table_plan)
                || operator.children_idx.len() != 2
            {
                return operator_state(Unsupported);
            }
            let index_child = &tree[operator.children_idx[0]];
            let table_child = &tree[operator.children_idx[1]];
            if index_child.label != FlatOperatorLabel::BuildSide
                || index_child.is_inl_probe_child
                || table_child.label != FlatOperatorLabel::ProbeSide
                || !table_child.is_inl_probe_child
            {
                return operator_state(Unsupported);
            }
            let state = collect_statement_ru_reader_scan_bytes(
                tree,
                operator,
                runtime_stats_coll,
                calculator,
                &[index_plan, table_plan],
            );
            if state != Complete {
                return operator_state(state);
            }
            // The build and probe plans own their respective operator charges.
            count_operators = false;
        }
        FlatOrigin::Plan(PhysicalPlan::IndexMergeReader(reader)) => {
            // Child subtree RU plus the weighted partial and table scan
            // bytes; TiDB handle union/intersection has no separate charge.
            let Some(table_plan) = reader.table_plan.as_deref() else {
                return operator_state(Unsupported);
            };
            if !operator.is_root {
                return operator_state(Unsupported);
            }
            let mut request_roots: Vec<&PhysicalPlan> = reader.partial_plans_raw.iter().collect();
            request_roots.push(table_plan);
            let state = collect_statement_ru_reader_scan_bytes(
                tree,
                operator,
                runtime_stats_coll,
                calculator,
                &request_roots,
            );
            if state != Complete {
                return operator_state(state);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::PointGet(_) | PhysicalPlan::BatchPointGet(_)) => {
            // Root-only: their client snapshot stats own both the storage
            // scan evidence and the logical response payload.
            if !operator.is_root || !operator.children_idx.is_empty() {
                return operator_state(Unsupported);
            }
            // DML lookup leaves do not yet own reliable point-response
            // evidence: keep their occurrence count only.
            if calculator.units.write_statement == 0.0 {
                let state = collect_statement_ru_point_lookup_evidence(
                    operator.origin.id(),
                    runtime_stats_coll,
                    calculator,
                );
                if state != Complete {
                    return operator_state(state);
                }
            }
        }
        FlatOrigin::CteDefinition(_) => {
            // The zero-self-RU ownership wrapper of one shared
            // materialization, flattened once per IDForStorage.
            if !operator.is_root
                || children.is_empty()
                || children.len() > 2
                || tree[operator.children_idx[0]].label != FlatOperatorLabel::SeedPart
                || (children.len() == 2
                    && tree[operator.children_idx[1]].label != FlatOperatorLabel::RecursivePart)
            {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(
            PhysicalPlan::CTE(_)
            | PhysicalPlan::CTETable(_)
            | PhysicalPlan::MemTable(_)
            | PhysicalPlan::TableDual(_),
        ) => {
            // A consumer owns no producer work; a recursive CTE-table read,
            // a memory table and a table dual have zero modeled self RU.
            // Their observed rows still feed the parent.
            if !operator.is_root || !children.is_empty() {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::ScalarSubquery(_) => {
            // Only the independent-tree boundary: the physical child owns
            // the modeled work.
            if !operator.is_root || children.len() != 1 {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Projection(projection)) => {
            // One expression slot per actual input row.
            if !statement_ru_operator_runs_at_supported_site(operator) || children.len() != 1 {
                return operator_state(Unsupported);
            }
            if !add_statement_ru_cpu_work(calculator, child_rows(0) * projection.exprs.len() as f64)
            {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::UnionScan(_)) => {
            // One unit of CPU work per typed child output row.
            if !operator.is_root {
                return operator_state(Unsupported);
            }
            if children.len() != 1 {
                return operator_state(Invalid);
            }
            if !add_statement_ru_cpu_work(calculator, child_rows(0)) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::MaxOneRow(_)) => {
            // The direct child's actual output, never the NULL row an empty
            // scalar subquery synthesizes.
            if !operator.is_root || children.len() != 1 {
                return operator_state(Unsupported);
            }
            if !add_statement_ru_cpu_work(calculator, child_rows(0)) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Lock(_)) => {
            // No modeled self units; the child keeps its read work.
            if !operator.is_root || children.len() != 1 {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::UnionAll(_) | PhysicalPlan::Sequence(_)) => {
            // Zero-self-RU orchestration wrappers.
            if !operator.is_root || children.is_empty() {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Apply(_)) => {
            // A zero-self-RU orchestration wrapper: child rows accumulate
            // repeated inner work, a best-effort, Incomplete value.
            if !operator.is_root || children.len() != 2 {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Shuffle(shuffle)) => {
            if !operator.is_root
                || !matches!(
                    shuffle.splitter_type,
                    PartitionSplitterType::Hash | PartitionSplitterType::Range
                )
            {
                return operator_state(Unsupported);
            }
            let state = collect_statement_ru_shuffle_units(shuffle, runtime_stats_coll, calculator);
            if state != Complete {
                return operator_state(state);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::ShuffleReceiver(_)) => {
            // A zero-self exchange wrapper over the original data source.
            if !operator.is_root {
                return operator_state(Unsupported);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Selection(selection)) => {
            // Child rows times the condition count, not the survivors.
            if !statement_ru_operator_runs_at_supported_site(operator) || children.len() != 1 {
                return operator_state(Unsupported);
            }
            if !add_statement_ru_cpu_work(
                calculator,
                child_rows(0) * selection.conditions.len() as f64,
            ) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Window(window)) => {
            if !operator.is_root && !statement_ru_operator_runs_at_mpp(operator) {
                return operator_state(Unsupported);
            }
            if children.len() != 1 {
                return operator_state(Invalid);
            }
            let expressions = statement_ru_window_expression_count(window) as f64;
            if !add_statement_ru_cpu_work(calculator, child_rows(0) * expressions) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Sort(_)) => {
            // n * log2(max(n, 2)) for n child rows.
            if (!operator.is_root && !statement_ru_operator_runs_at_mpp(operator))
                || children.len() != 1
            {
                return operator_state(Unsupported);
            }
            let rows = children[0].output_rows;
            if !add_statement_ru_cpu_work(
                calculator,
                statement_ru_sort_work(rows, rows.max(0).unsigned_abs()),
            ) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::TopN(topn)) => {
            // n * log2(max(min(n, k), 2)); root k is Offset + Count, pushed
            // TopN has the offset folded into Count already.
            if !statement_ru_operator_runs_at_supported_site(operator) || children.len() != 1 {
                return operator_state(Unsupported);
            }
            let retained_rows = if operator.is_root {
                if topn.count == 0 {
                    0
                } else {
                    let Some(retained) = topn.offset.checked_add(topn.count) else {
                        return operator_state(Invalid);
                    };
                    retained
                }
            } else {
                if topn.offset != 0 {
                    return operator_state(Unsupported);
                }
                topn.count
            };
            if !add_statement_ru_cpu_work(
                calculator,
                statement_ru_sort_work(children[0].output_rows, retained_rows),
            ) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::Limit(_)) => {
            // The child output-row count (MPP's reported child work, not
            // min(child rows, Count)).
            if !statement_ru_operator_runs_at_supported_site(operator) || children.len() != 1 {
                return operator_state(Unsupported);
            }
            if !add_statement_ru_cpu_work(calculator, child_rows(0)) {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(
            PhysicalPlan::HashJoin(_)
            | PhysicalPlan::MergeJoin(_)
            | PhysicalPlan::IndexJoin(_)
            | PhysicalPlan::IndexHashJoin(_),
        ) => {
            let state = collect_statement_ru_join_units(
                operator,
                &children,
                runtime_stats_coll,
                calculator,
            );
            if state != Complete {
                return operator_state(state);
            }
        }
        FlatOrigin::Plan(PhysicalPlan::HashAgg(_) | PhysicalPlan::StreamAgg(_)) => {
            let state = collect_statement_ru_aggregation_units(
                operator,
                &children,
                output_rows,
                runtime_stats_coll,
                calculator,
            );
            if state != Complete {
                return operator_state(state);
            }
        }
        FlatOrigin::Plan(
            plan @ (PhysicalPlan::ExchangeSender(_) | PhysicalPlan::ExchangeReceiver(_)),
        ) => {
            // Neither exchange adds CPU work; the sender adds its reported
            // send bytes, the receiver none (the sending occurrence owns
            // them).
            if !statement_ru_operator_runs_at_mpp(operator) || children.len() != 1 {
                return operator_state(Unsupported);
            }
            if matches!(plan, PhysicalPlan::ExchangeSender(_))
                && !collect_statement_ru_mpp_network(
                    operator.origin.id(),
                    runtime_stats_coll,
                    calculator,
                )
            {
                return operator_state(Invalid);
            }
        }
        FlatOrigin::Plan(plan @ (PhysicalPlan::TableScan(_) | PhysicalPlan::IndexScan(_))) => {
            if statement_ru_operator_runs_at_mpp(operator) {
                // An ordinary MPP TableScan adds no CPU work: its remote-read
                // send bytes belong here, its UserReadBytes to the reader.
                let PhysicalPlan::TableScan(scan) = plan else {
                    return operator_state(Unsupported);
                };
                if !children.is_empty() || !scan.used_columnar_indexes.is_empty() {
                    return operator_state(Unsupported);
                }
                if !collect_statement_ru_mpp_network(
                    operator.origin.id(),
                    runtime_stats_coll,
                    calculator,
                ) {
                    return operator_state(Invalid);
                }
            } else {
                // The owning reader accounts for the scan evidence.
                if operator.is_root || !operator.children_idx.is_empty() {
                    return operator_state(Unsupported);
                }
                if operator.store_type != StoreType::TiKv || operator.req_type != ReadReqType::Cop {
                    return operator_state(Unsupported);
                }
            }
        }
        // Operators outside the supported statement-RU model fail closed.
        _ => return operator_state(Unsupported),
    }

    let engine = if statement_ru_operator_runs_at_mpp(operator) {
        StatementRuEngine::TiFlash
    } else if !operator.is_root {
        StatementRuEngine::TiKv
    } else {
        StatementRuEngine::TiDb
    };
    let units = calculator.units;
    let compute = &mut calculator.compute[engine as usize];
    compute.cpu_work += units.cpu_work - before_cpu;
    compute.hash_state_rows += units.hash_state_rows - before_hash_state;
    if count_operators {
        calculator.units.operator_num += 1.0;
        compute.operator_num += 1.0;
    }
    compute.join_output_rows += units.join_output_rows - before_join_output;
    compute.net_bytes += units.net_bytes - before_net;
    compute.cross_az_net_bytes += units.cross_az_net_bytes - before_cross_az;
    let self_units = calculator.units.sub(before_operator);
    if let Some(report) = &mut calculator.report {
        let mut report_units = self_units;
        if let FlatOrigin::Plan(PhysicalPlan::TableReader(reader)) = operator.origin {
            if reader.store_type == StoreType::TiFlash {
                report.add(
                    StatementRuEngine::TiFlash,
                    StatementRuOperator::Reader,
                    StmtUnits {
                        scan_bytes: report_units.scan_bytes,
                        ..StmtUnits::default()
                    },
                );
                report_units.scan_bytes = 0.0;
            }
        }
        report.add_operator(
            engine,
            statement_ru_operator_for_plan(&operator.origin),
            report_units,
        );
    }
    if let Some(rus) = operator_rus.as_deref_mut() {
        if rus.len() != tree.len() {
            return operator_state(Invalid);
        }
        let mut self_units = self_units;
        let mut cum_units = calculator.units.sub(before_subtree);
        if operator_index == 0 {
            self_units = self_units.add(root_owned_units);
            cum_units = cum_units.add(root_owned_units);
        }
        let mut self_result =
            tidb_resourcegroup_ruv2::calculate(self_units, weights).unwrap_or_default();
        let mut cum_result =
            tidb_resourcegroup_ruv2::calculate(cum_units, weights).unwrap_or_default();
        let tiflash_ru = calculator.tiflash_ru(&weights);
        self_result.total_ru +=
            (tiflash_ru - before_operator_tiflash_ru) * (STATEMENT_RU_TIFLASH_MULTIPLIER - 1.0);
        cum_result.total_ru +=
            (tiflash_ru - before_subtree_tiflash_ru) * (STATEMENT_RU_TIFLASH_MULTIPLIER - 1.0);
        rus[operator_index].self_ru = self_result.total_ru;
        rus[operator_index].cum_ru = cum_result.total_ru;
    }
    StatementRuOperatorResult {
        state: Complete,
        output_rows,
    }
}

/// Go `statementRUJoinContract`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StatementRuJoinContract {
    pub(crate) input_expression_count: usize,
    pub(crate) other_condition_count: usize,
    pub(crate) hash_state: bool,
}

/// Go `statementRUJoinContractForPlan`: the single support matrix for root
/// joins and MPP HashJoin. Input expression counts exclude the other
/// conditions:
///
/// - HashJoin  = EqualConditions + NAEqualConditions + Left/RightConditions
/// - MergeJoin = CompareFuncs + Left/RightConditions
/// - IndexJoin = OuterJoinKeys + Left/RightConditions + CompareFilters.OpType
/// - IndexHashJoin = OuterHashKeys + Left/RightConditions + CompareFilters.OpType
pub(crate) fn statement_ru_join_contract_for_plan(
    plan: &PhysicalPlan,
) -> Option<StatementRuJoinContract> {
    let compare_filter_count = |filters: &Option<
        tidb_planner_core_operator_physicalop::ColWithCmpFuncManager,
    >| filters.as_ref().map_or(0, |f| f.ops.len());
    let (contract, join_type) = match plan {
        PhysicalPlan::HashJoin(join) => (
            StatementRuJoinContract {
                other_condition_count: join.other_conditions.len(),
                hash_state: true,
                input_expression_count: join.equal_conditions.len()
                    + join.na_equal_conditions.len()
                    + join.left_conditions.len()
                    + join.right_conditions.len(),
            },
            join.join_type,
        ),
        PhysicalPlan::MergeJoin(join) => (
            StatementRuJoinContract {
                other_condition_count: join.other_conditions.len(),
                hash_state: false,
                input_expression_count: join.compare_funcs.len()
                    + join.left_conditions.len()
                    + join.right_conditions.len(),
            },
            join.join_type,
        ),
        PhysicalPlan::IndexJoin(join) => (
            StatementRuJoinContract {
                other_condition_count: join.other_conditions.len(),
                hash_state: false,
                input_expression_count: join.outer_join_keys.len()
                    + join.left_conditions.len()
                    + join.right_conditions.len()
                    + compare_filter_count(&join.compare_filters),
            },
            join.join_type,
        ),
        PhysicalPlan::IndexHashJoin(hash_join) => {
            let join = &hash_join.physical_index_join;
            (
                StatementRuJoinContract {
                    other_condition_count: join.other_conditions.len(),
                    hash_state: false,
                    input_expression_count: join.outer_hash_keys.len()
                        + join.left_conditions.len()
                        + join.right_conditions.len()
                        + compare_filter_count(&join.compare_filters),
                },
                join.join_type,
            )
        }
        _ => return None,
    };
    (join_type != LogicalJoinType::FullOuter).then_some(contract)
}

/// Go `collectStatementRUJoinUnits`: one supported root join or MPP
/// HashJoin.
///
/// - CPUWork = (left + right child rows) * input expression count +
///   joined rows * other condition count
/// - JoinOutputRows = candidate pairs processed before other conditions
/// - HashStateRows = constructed HashJoin lookup-state rows
///
/// Missing evidence contributes zero without discarding other reported work.
#[allow(clippy::cast_precision_loss, reason = "Go float64 conversions")]
fn collect_statement_ru_join_units(
    operator: &FlatOperator<'_>,
    children: &[StatementRuOperatorResult],
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let mut delta = StatementRuCalculator::default();
    let runs_at_mpp = statement_ru_operator_runs_at_mpp(operator);
    if !operator.is_root && !runs_at_mpp {
        return StatementRuOperatorState::Unsupported;
    }
    let Some(plan) = operator.origin.plan() else {
        return StatementRuOperatorState::Unsupported;
    };
    if runs_at_mpp && !matches!(plan, PhysicalPlan::HashJoin(_)) {
        return StatementRuOperatorState::Unsupported;
    }
    let Some(contract) = statement_ru_join_contract_for_plan(plan) else {
        return StatementRuOperatorState::Unsupported;
    };
    if children.len() != 2 {
        return StatementRuOperatorState::Invalid;
    }
    let mut joined_rows = 0.0;
    if let Some(coll) = runtime_stats_coll {
        let plan_id = i64::from(operator.origin.id());
        if operator.is_root {
            joined_rows = coll.get_root_joined_rows(plan_id).unwrap_or_default() as f64;
        } else {
            let units = coll
                .get_tiflash_execution_units(plan_id)
                .unwrap_or_default();
            if units.invalid {
                return StatementRuOperatorState::Invalid;
            }
            joined_rows = units.joined_rows as f64;
        }
    }
    let input_rows = children[0].output_rows as f64 + children[1].output_rows as f64;
    let cpu_work = input_rows * contract.input_expression_count as f64
        + joined_rows * contract.other_condition_count as f64;
    if !add_statement_ru_cpu_work(&mut delta, cpu_work)
        || !add_statement_ru_join_output_rows(&mut delta, joined_rows)
    {
        return StatementRuOperatorState::Invalid;
    }
    if contract.hash_state {
        let state =
            collect_statement_ru_operator_hash_state_rows(operator, runtime_stats_coll, &mut delta);
        if state != StatementRuOperatorState::Complete {
            return state;
        }
    }
    if !merge_statement_ru_unit_delta(calculator, delta.units) {
        return StatementRuOperatorState::Invalid;
    }
    StatementRuOperatorState::Complete
}

/// Go `collectStatementRUAggregationUnits`: one supported root, TiKV cop or
/// MPP aggregation.
///
/// - CPUWork = child rows * (GroupByItems + AggFuncs)
/// - HashStateRows = root HashAgg group-map rows, observed TiKV HashAgg
///   output rows, or reported TiFlash hash-table sizes for MPP HashAgg
#[allow(clippy::cast_precision_loss, reason = "Go float64 conversions")]
fn collect_statement_ru_aggregation_units(
    operator: &FlatOperator<'_>,
    children: &[StatementRuOperatorResult],
    output_rows: i64,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let mut delta = StatementRuCalculator::default();
    if !statement_ru_operator_runs_at_supported_site(operator) {
        return StatementRuOperatorState::Unsupported;
    }
    let (expression_count, hash_agg) = match operator.origin.plan() {
        Some(PhysicalPlan::HashAgg(agg)) => (agg.group_by_items.len() + agg.agg_funcs.len(), true),
        Some(PhysicalPlan::StreamAgg(agg)) => {
            (agg.group_by_items.len() + agg.agg_funcs.len(), false)
        }
        _ => return StatementRuOperatorState::Unsupported,
    };
    let child_rows = children
        .first()
        .map_or(0.0, |child| child.output_rows as f64);
    if !add_statement_ru_cpu_work(&mut delta, child_rows * expression_count as f64) {
        return StatementRuOperatorState::Invalid;
    }
    if hash_agg {
        if operator.is_root || statement_ru_operator_runs_at_mpp(operator) {
            let state = collect_statement_ru_operator_hash_state_rows(
                operator,
                runtime_stats_coll,
                &mut delta,
            );
            if state != StatementRuOperatorState::Complete {
                return state;
            }
        } else if !add_statement_ru_hash_state_rows(&mut delta, output_rows as f64) {
            // Each valid TiKV HashAgg execution summary reports the group
            // states that response produced.
            return StatementRuOperatorState::Invalid;
        }
    }
    if !merge_statement_ru_unit_delta(calculator, delta.units) {
        return StatementRuOperatorState::Invalid;
    }
    StatementRuOperatorState::Complete
}

/// Go `collectStatementRUHashStateRows`: all published construction work,
/// partial state from children a successful parent stopped included.
#[allow(clippy::cast_precision_loss, reason = "Go float64(int64)")]
pub(crate) fn collect_statement_ru_hash_state_rows(
    plan_id: i32,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let Some(coll) = runtime_stats_coll else {
        return StatementRuOperatorState::Complete;
    };
    let snapshot = coll
        .get_root_hash_state_rows_snapshot(i64::from(plan_id))
        .unwrap_or_default();
    if snapshot.invalid() || !add_statement_ru_hash_state_rows(calculator, snapshot.rows as f64) {
        return StatementRuOperatorState::Invalid;
    }
    StatementRuOperatorState::Complete
}

/// Go `statementRUWindowExpressionCount`.
fn statement_ru_window_expression_count(window: &PhysicalWindow) -> usize {
    let mut count =
        window.window_func_descs.len() + window.partition_by.len() + window.order_by.len();
    if let Some(frame) = &window.frame {
        if let Some(start) = &frame.start {
            count += start.calc_funcs.len();
        }
        if let Some(end) = &frame.end {
            count += end.calc_funcs.len();
        }
    }
    count
}

/// Go `collectStatementRUShuffleUnits`: CPUWork = sum_i(n_i * (k_i + 1)),
/// n_i the output rows of DataSources[i], k_i its ByItems count (+1 for
/// partitioning each row); worker clones share the row statistic.
#[allow(clippy::cast_precision_loss, reason = "Go float64 conversions")]
fn collect_statement_ru_shuffle_units(
    shuffle: &PhysicalShuffle,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let Some(coll) = runtime_stats_coll else {
        return StatementRuOperatorState::Complete;
    };
    for (ordinal, &data_source) in shuffle.data_sources.iter().enumerate() {
        let rows = coll.get_root_rows_snapshot(i64::from(data_source));
        if rows.invalid() {
            return StatementRuOperatorState::Invalid;
        }
        let multiplier = shuffle.by_item_arrays.get(ordinal).map_or(0, Vec::len) + 1;
        if !add_statement_ru_cpu_work(calculator, rows.rows as f64 * multiplier as f64) {
            return StatementRuOperatorState::Invalid;
        }
    }
    StatementRuOperatorState::Complete
}

/// Go `mergeStatementRUOperatorState`.
pub(crate) fn merge_statement_ru_operator_state(
    left: StatementRuOperatorState,
    right: StatementRuOperatorState,
) -> StatementRuOperatorState {
    if left == StatementRuOperatorState::Invalid || right == StatementRuOperatorState::Invalid {
        return StatementRuOperatorState::Invalid;
    }
    if left != StatementRuOperatorState::Complete || right != StatementRuOperatorState::Complete {
        return StatementRuOperatorState::Unsupported;
    }
    StatementRuOperatorState::Complete
}

/// Go `statementRUOperatorRunsAtSupportedSite`.
pub(crate) fn statement_ru_operator_runs_at_supported_site(operator: &FlatOperator<'_>) -> bool {
    operator.is_root
        || statement_ru_operator_runs_at_mpp(operator)
        || (operator.store_type == StoreType::TiKv && operator.req_type == ReadReqType::Cop)
}

/// Go `collectStatementRUReaderScanBytes`: backend total bytes are additive
/// across responses; otherwise the legacy ratio applies to merged counters.
fn collect_statement_ru_reader_scan_bytes(
    tree: &FlatPlanTree<'_>,
    operator: &FlatOperator<'_>,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
    request_roots: &[&PhysicalPlan],
) -> StatementRuOperatorState {
    if operator.children_idx.len() != request_roots.len() {
        return StatementRuOperatorState::Unsupported;
    }
    for (ordinal, request_root) in request_roots.iter().enumerate() {
        let Some(child) = tree.get(operator.children_idx[ordinal]) else {
            return StatementRuOperatorState::Invalid;
        };
        if !child.origin.is_plan(request_root)
            || child.is_root
            || child.store_type != StoreType::TiKv
            || child.req_type != ReadReqType::Cop
        {
            return StatementRuOperatorState::Unsupported;
        }
        let Some(coll) = runtime_stats_coll else {
            continue;
        };
        let Some(detail) = coll.get_cop_scan_detail(i64::from(request_root.id())) else {
            continue;
        };
        let evidence = classify_statement_ru_scan_evidence(
            detail.total_keys,
            detail.processed_keys,
            detail.processed_keys_size,
            detail.total_keys_size,
        );
        match evidence.state {
            StatementRuScanEvidenceState::Unavailable => {}
            StatementRuScanEvidenceState::Valid => {
                if !add_statement_ru_scan_bytes(calculator, evidence.scan_bytes) {
                    return StatementRuOperatorState::Invalid;
                }
            }
            StatementRuScanEvidenceState::Invalid => return StatementRuOperatorState::Invalid,
        }
    }
    StatementRuOperatorState::Complete
}

/// Go `collectStatementRUPointLookupEvidence`: the point reader's
/// snapshot response stats (its `runtimeStatsWithSnapshot` groups).
#[allow(clippy::cast_precision_loss, reason = "Go float64(uint64)")]
fn collect_statement_ru_point_lookup_evidence(
    plan_id: i32,
    runtime_stats_coll: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let Some(coll) = runtime_stats_coll else {
        return StatementRuOperatorState::Complete;
    };
    let Some(root_stats) = coll.get_root_stats_if_exists(i64::from(plan_id)) else {
        return StatementRuOperatorState::Complete;
    };
    let mut aggregate = tikv_client::PointResponseStats::default();
    {
        let root_stats = root_stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (_, groups) = root_stats.merge_stats();
        for group in groups {
            // Go `statementRUPointResponseStatsSnapshot`.
            let Some(stats) = group.point_response_stats() else {
                continue;
            };
            if !merge_statement_ru_point_response_stats(&mut aggregate, stats) {
                return StatementRuOperatorState::Invalid;
            }
        }
    }
    // No provider (an unexecuted point lookup) or a valid zero snapshot (a
    // transaction-buffer hit, say) contributes zero remote work.
    if !aggregate.payload_complete() {
        let scan = &aggregate.scan_detail;
        if aggregate.payload_bytes != 0
            || scan.total_keys != 0
            || scan.processed_keys != 0
            || scan.processed_keys_size != 0
            || scan.total_keys_size != 0
        {
            return StatementRuOperatorState::Invalid;
        }
        return StatementRuOperatorState::Complete;
    }
    if !aggregate.scan_detail_complete() {
        return StatementRuOperatorState::Unsupported;
    }
    let scan = &aggregate.scan_detail;
    let evidence = classify_statement_ru_scan_evidence(
        scan.total_keys,
        scan.processed_keys,
        scan.processed_keys_size,
        scan.total_keys_size,
    );
    match evidence.state {
        StatementRuScanEvidenceState::Valid => {
            if !add_statement_ru_scan_bytes(calculator, evidence.scan_bytes) {
                return StatementRuOperatorState::Invalid;
            }
        }
        // Complete response coverage gives protobuf scalars no presence
        // bits: keep the best-effort value without scan bytes.
        StatementRuScanEvidenceState::Unavailable => {}
        StatementRuScanEvidenceState::Invalid => return StatementRuOperatorState::Invalid,
    }
    calculator.units.net_bytes += aggregate.payload_bytes as f64;
    StatementRuOperatorState::Complete
}

/// Go `mergeStatementRUPointResponseStats`.
fn merge_statement_ru_point_response_stats(
    aggregate: &mut tikv_client::PointResponseStats,
    stats: tikv_client::PointResponseStats,
) -> bool {
    let scan = &stats.scan_detail;
    if !stats.is_valid()
        || scan.total_keys < 0
        || scan.processed_keys < 0
        || scan.processed_keys_size < 0
        || scan.total_keys_size < 0
    {
        return false;
    }
    aggregate.merge(stats);
    true
}

/// Go `statementRUSortWork`.
#[allow(clippy::cast_precision_loss, reason = "Go float64 conversions")]
pub(crate) fn statement_ru_sort_work(input_rows: i64, retained_rows: u64) -> f64 {
    if input_rows <= 0 || retained_rows == 0 {
        return 0.0;
    }
    let rows_to_retain = (input_rows as f64).min(retained_rows as f64);
    input_rows as f64 * rows_to_retain.max(2.0).log2()
}

/// Go `addStatementRUCPUWork`.
pub(crate) fn add_statement_ru_cpu_work(calculator: &mut StatementRuCalculator, work: f64) -> bool {
    if work < 0.0 || !work.is_finite() {
        return false;
    }
    calculator.units.cpu_work += work;
    calculator.units.cpu_work.is_finite()
}

/// Go `addStatementRUScanBytes`.
pub(crate) fn add_statement_ru_scan_bytes(
    calculator: &mut StatementRuCalculator,
    scan_bytes: f64,
) -> bool {
    if scan_bytes < 0.0 || !scan_bytes.is_finite() {
        return false;
    }
    calculator.units.scan_bytes += scan_bytes;
    calculator.units.scan_bytes.is_finite()
}

/// Go `addStatementRUHashStateRows`.
pub(crate) fn add_statement_ru_hash_state_rows(
    calculator: &mut StatementRuCalculator,
    rows: f64,
) -> bool {
    if rows < 0.0 || !rows.is_finite() {
        return false;
    }
    calculator.units.hash_state_rows += rows;
    calculator.units.hash_state_rows.is_finite()
}

/// Go `addStatementRUJoinOutputRows`.
pub(crate) fn add_statement_ru_join_output_rows(
    calculator: &mut StatementRuCalculator,
    rows: f64,
) -> bool {
    if rows < 0.0 || !rows.is_finite() {
        return false;
    }
    calculator.units.join_output_rows += rows;
    calculator.units.join_output_rows.is_finite()
}

/// Go `mergeStatementRUUnitDelta`: commits one fully validated occurrence;
/// a copy keeps a later field overflow from retaining a partial occurrence.
pub(crate) fn merge_statement_ru_unit_delta(
    calculator: &mut StatementRuCalculator,
    delta: StmtUnits,
) -> bool {
    let mut merged = calculator.clone();
    if !add_statement_ru_cpu_work(&mut merged, delta.cpu_work)
        || !add_statement_ru_scan_bytes(&mut merged, delta.scan_bytes)
        || !add_statement_ru_hash_state_rows(&mut merged, delta.hash_state_rows)
        || !add_statement_ru_join_output_rows(&mut merged, delta.join_output_rows)
    {
        return false;
    }
    *calculator = merged;
    true
}

#[cfg(test)]
#[path = "statement_ru_plan_walk_test.rs"]
mod tests;

/// What the statement's terminal knows when Go `ExecStmt.finishStatementRU`
/// runs: its executed plan and classification, its evidence, and the
/// owner's install-time facts.
pub struct StatementRuFinish<'a> {
    /// Go `a.Plan` unwrapped to the executed physical plan.
    pub plan: Option<&'a PhysicalPlan>,
    /// Go `a.Plan` when it is an `Analyze`.
    pub analyze_plan: Option<&'a tidb_planner::plan_builder::analyze::Analyze>,
    /// The statement's label (Go `GetStmtLabel`): it classifies REPLACE,
    /// COMMIT and ANALYZE, which the physical plan does not record.
    pub label: &'a str,
    /// Go `StmtCtx.RuntimeStatsColl`.
    pub runtime_stats_coll: Option<&'a RuntimeStatsColl>,
    /// Go `SessionVars.RUV2Metrics`.
    pub metrics: Option<&'a RUV2Metrics>,
    /// Go `snapshotStatementRUWrites(StmtCtx.GetExecDetails().CommitDetail)`.
    pub writes: StatementRuWriteSnapshot,
    /// Go `SessionVars.FoundInPlanCache`.
    pub found_in_plan_cache: bool,
    /// The statement's normalized text (Go `StmtCtx.SQLDigest()`), and its
    /// text when that is empty.
    pub normalized_sql: &'a str,
    pub sql: &'a str,
    /// Go `owner.rootEOF`.
    pub root_eof: bool,
    /// Go's recorded final outcome is success and no terminal error.
    pub succeeded: bool,
    /// Go `SessionVars.InRestrictedSQL` (not a TTL job) or the cursor status
    /// flag, at install or now: the statement is ineligible.
    pub ineligible: bool,
    /// Go `StmtCtx.IsReadOnly || StmtCtx.InSelectStmt`: a read is eligible
    /// whatever its plan.
    pub read_only_or_select: bool,
    /// Go `SessionVars.ConnectionID`.
    pub connection_id: u64,
}

/// Go `classifyStatementRUPlan` over the executed plan and the statement's
/// label.
pub(crate) fn classify_statement_ru_plan(plan: &PhysicalPlan, label: &str) -> StatementRuPlanInfo {
    let info = |kind, sql_type| StatementRuPlanInfo { kind, sql_type };
    match (plan, label) {
        (_, "Commit") => info(StatementRuPlanKind::Commit, "commit"),
        (PhysicalPlan::Dml(_), "Replace") => info(StatementRuPlanKind::Write, "replace"),
        (PhysicalPlan::Dml(root), _) => match root.go_operator.as_str() {
            "Insert" => info(StatementRuPlanKind::Write, "insert"),
            "Update" => info(StatementRuPlanKind::Write, "update"),
            "Delete" => info(StatementRuPlanKind::Write, "delete"),
            _ => StatementRuPlanInfo::default(),
        },
        (PhysicalPlan::PointGet(_) | PhysicalPlan::BatchPointGet(_), _) => {
            info(StatementRuPlanKind::PointLookup, "select")
        }
        _ => StatementRuPlanInfo::default(),
    }
}

/// Go `ExecStmt.finishStatementRU`: the statement's RU, published and
/// answered as the total the slow log, statement summary, Top SQL and last
/// query info carry; zero when it is not calculated. Go's owner makes it
/// first-call-wins; one statement observation reaches it once.
pub fn finish_statement_ru(finish: &StatementRuFinish<'_>) -> f64 {
    let full_report = tidb_config::config_tree::config::get_global_config()
        .ru_v2
        .report_mode
        == tidb_config::config_tree::sections::RU_REPORT_MODE_FULL;
    // Go `newStatementRUCalculationSetup`: a plan-cache hit skips compiling.
    let frontend_compile_bytes = crate::statement_ru_result::statement_ru_frontend_compile_bytes(
        finish.found_in_plan_cache,
        finish.normalized_sql,
        finish.sql,
    );
    let setup = StatementRuCalculationSetup {
        frontend_compile_bytes,
        full_report,
    };
    let mut publish = false;
    let mut finalized = StatementRuFinalizedSnapshot {
        failure: crate::statement_ru_reporting::StatementRuFailureReason::NotFinished,
        ..StatementRuFinalizedSnapshot::default()
    };
    // The whole hook is fail-closed: a panic in classification, flattening
    // or calculation neither retries nor interrupts the terminal.
    let calculated = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // COMMIT and the other `Simple` statements run no physical plan here.
        let plan_info = match (finish.plan, finish.analyze_plan) {
            (Some(plan), _) => classify_statement_ru_plan(plan, finish.label),
            (None, Some(_)) => StatementRuPlanInfo {
                kind: StatementRuPlanKind::Analyze,
                sql_type: "analyze",
            },
            (None, None) if finish.label == "Commit" => StatementRuPlanInfo {
                kind: StatementRuPlanKind::Commit,
                sql_type: "commit",
            },
            (None, None) => StatementRuPlanInfo::default(),
        };
        // Go `newStatementRUCalculationSetup`: an ineligible statement gets
        // no owner, so nothing else about it is reported.
        let eligible = finish.read_only_or_select
            || matches!(
                plan_info.kind,
                StatementRuPlanKind::Analyze
                    | StatementRuPlanKind::Write
                    | StatementRuPlanKind::Commit
            );
        if !eligible || finish.ineligible {
            finalized.failure = crate::statement_ru_reporting::StatementRuFailureReason::Ineligible;
            return;
        }
        if !finish.succeeded {
            finalized.failure =
                crate::statement_ru_reporting::StatementRuFailureReason::StatementError;
            return;
        }
        let writes = finish.writes;
        if plan_info.kind == StatementRuPlanKind::Commit {
            if !finish.root_eof {
                return;
            }
            // COMMIT has no flattened physical operator: its transaction
            // payload belongs here, after the session committed.
            let mut calculator = new_statement_ru_calculator(setup);
            #[allow(clippy::cast_precision_loss, reason = "Go float64(int64)")]
            {
                calculator.units.write_keys = writes.keys as f64;
                calculator.units.write_bytes = writes.bytes as f64;
            }
            let (mut result, ok) = calculator.finalize();
            // An empty COMMIT still has its own statement type.
            result.sql_type = "commit";
            (finalized, publish) = (result, ok);
            return;
        }
        if let Some(analyze) = finish.analyze_plan {
            let flat = tidb_planner::flat_plan::flatten_analyze_plan(analyze);
            (finalized, publish) = calculate_statement_ru(
                &flat,
                plan_info,
                finish.runtime_stats_coll,
                finish.metrics,
                writes,
                setup,
                finish.root_eof,
            );
            return;
        }
        // A read-only `Simple` or `Show` plan has no operator the walk
        // supports (Go `statementRUOperatorUnsupported`).
        let Some(plan) = finish.plan else {
            finalized.failure =
                crate::statement_ru_reporting::StatementRuFailureReason::Unsupported;
            return;
        };
        if plan_info.kind == StatementRuPlanKind::PointLookup {
            (finalized, publish) = calculate_statement_ru_point_lookup(
                plan.id(),
                finish.runtime_stats_coll,
                finish.metrics,
                setup,
                finish.root_eof,
            );
            return;
        }
        let flat = tidb_planner::flat_plan::flatten_physical_plan(plan, false, &[]);
        (finalized, publish) = calculate_statement_ru(
            &flat,
            plan_info,
            finish.runtime_stats_coll,
            finish.metrics,
            writes,
            setup,
            finish.root_eof,
        );
    }));
    if calculated.is_err() {
        publish = false;
        finalized.failure = crate::statement_ru_reporting::StatementRuFailureReason::Panic;
    }
    if !publish {
        if full_report {
            crate::statement_ru_reporting::publish_statement_ru_failure_safely(finalized.failure);
        }
        return 0.0;
    }
    crate::statement_ru_result::publish_statement_ru_finalized_snapshot(
        None,
        finish.connection_id,
        &finalized,
    );
    finalized.result.total_ru
}

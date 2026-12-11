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

//! Go `pkg/executor/statement_ru_mpp.go`: statement RU over MPP occurrences.
//!
//! MPP accounting uses the per-operator formulas of the plan walk. Each plan
//! id's received task/stream summaries are summed before a formula applies;
//! input rows come from direct children, output rows from the operator's own
//! summary (no per-task sums or concurrency multipliers, Sort/TopN
//! included). Missing evidence contributes zero without proving that no work
//! occurred; invalid evidence fails the calculation. Every supported MPP
//! occurrence adds one OperatorNum. MPP operator units belong to TiFlash;
//! the TiDB TableReader collects its subtree's scan bytes once and
//! attributes them to TiFlash (Go master 7c8e52827d).

use tidb_execdetails::runtime_stats::RuntimeStatsColl;
use tidb_kv::store_type::StoreType;
use tidb_planner::flat_plan::{FlatOperator, FlatPlanTree};
use tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType;
use tidb_planner_core_operator_physicalop::PhysicalPlan;

use crate::statement_ru_plan_walk::{
    add_statement_ru_hash_state_rows, add_statement_ru_scan_bytes,
    collect_statement_ru_hash_state_rows,
};
use crate::statement_ru_reporting::{StatementRuEngine, StatementRuOperatorState};
use crate::statement_ru_result::StatementRuCalculator;

/// Go `statementRUOperatorRunsAtMPP`.
pub(crate) fn statement_ru_operator_runs_at_mpp(operator: &FlatOperator<'_>) -> bool {
    !operator.is_root
        && operator.store_type == StoreType::TiFlash
        && operator.req_type == ReadReqType::Mpp
}

/// Go `collectStatementRUOperatorHashStateRows`.
#[allow(clippy::cast_precision_loss, reason = "Go float64(uint64)")]
pub(crate) fn collect_statement_ru_operator_hash_state_rows(
    operator: &FlatOperator<'_>,
    stats: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    if !statement_ru_operator_runs_at_mpp(operator) {
        return collect_statement_ru_hash_state_rows(operator.origin.id(), stats, calculator);
    }
    let Some(stats) = stats else {
        return StatementRuOperatorState::Complete;
    };
    let units = stats
        .get_tiflash_execution_units(i64::from(operator.origin.id()))
        .unwrap_or_default();
    // HashJoin and HashAgg use reported hash-table sizes, not output rows:
    // Join V1 reports distinct build keys, V2 build rows, and Agg group-map
    // entries; the model sums producer sizes across implementations.
    if units.invalid
        || !add_statement_ru_hash_state_rows(
            calculator,
            units.hash_distinct_entries as f64 + units.hash_build_rows as f64,
        )
    {
        return StatementRuOperatorState::Invalid;
    }
    StatementRuOperatorState::Complete
}

/// Go `collectStatementRUMPPScanBytes`: the reader adds the
/// `UserReadBytes` of its MPP TableScan occurrences, both sides of a join
/// included. Each scan snapshot already combines its task/stream reports.
#[allow(clippy::cast_precision_loss, reason = "Go float64(uint64)")]
pub(crate) fn collect_statement_ru_mpp_scan_bytes(
    tree: &FlatPlanTree<'_>,
    index: usize,
    stats: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> StatementRuOperatorState {
    let operator = &tree[index];
    if !statement_ru_operator_runs_at_mpp(operator) {
        return StatementRuOperatorState::Unsupported;
    }
    if let (Some(PhysicalPlan::TableScan(_)), Some(stats)) = (operator.origin.plan(), stats) {
        let units = stats
            .get_tiflash_execution_units(i64::from(operator.origin.id()))
            .unwrap_or_default();
        if units.invalid || !add_statement_ru_scan_bytes(calculator, units.user_read_bytes as f64) {
            return StatementRuOperatorState::Invalid;
        }
        calculator.compute[StatementRuEngine::TiFlash as usize].scan_bytes +=
            units.user_read_bytes as f64;
    }
    for &child in &operator.children_idx {
        let state = collect_statement_ru_mpp_scan_bytes(tree, child, stats, calculator);
        if state != StatementRuOperatorState::Complete {
            return state;
        }
    }
    StatementRuOperatorState::Complete
}

/// Go `collectStatementRUMPPNetwork`: exchange and remote-read profiles
/// charge only their send side, the root sender to TiDB included.
/// `NetBytes = InnerZoneSendBytes + InterZoneSendBytes`; `CrossAZNetBytes`
/// keeps the inter-zone subset for observation.
#[allow(clippy::cast_precision_loss, reason = "Go float64(uint64)")]
pub(crate) fn collect_statement_ru_mpp_network(
    plan_id: i32,
    stats: Option<&RuntimeStatsColl>,
    calculator: &mut StatementRuCalculator,
) -> bool {
    let Some(stats) = stats else {
        return true;
    };
    let units = stats
        .get_tiflash_execution_units(i64::from(plan_id))
        .unwrap_or_default();
    if units.invalid {
        return false;
    }
    calculator.units.net_bytes +=
        units.inner_zone_send_bytes as f64 + units.inter_zone_send_bytes as f64;
    calculator.units.cross_az_net_bytes += units.inter_zone_send_bytes as f64;
    calculator.units.net_bytes.is_finite() && calculator.units.cross_az_net_bytes.is_finite()
}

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

//! Go `pkg/executor/statement_ru_reporting.go`: statement RU's engines,
//! operator classes, full-mode report and metric publication.

use std::sync::LazyLock;

use tidb_planner::flat_plan::FlatOrigin;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_resourcegroup_ruv2::{StmtUnits, StmtWeights};

use crate::statement_ru_result::{StatementRuCalculator, StatementRuFinalizedSnapshot};

/// Go `statementRUEngine`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatementRuEngine {
    TiDb = 0,
    TiKv = 1,
    TiFlash = 2,
}

/// Go `statementRUEngineCount`.
pub(crate) const STATEMENT_RU_ENGINE_COUNT: usize = 3;

/// Go `statementRUEngineNames`.
const STATEMENT_RU_ENGINE_NAMES: [&str; STATEMENT_RU_ENGINE_COUNT] = ["tidb", "tikv", "tiflash"];

/// Go `statementRUTiFlashMultiplier`: temporary multiplier for TiFlash RU
/// experiments.
pub(crate) const STATEMENT_RU_TIFLASH_MULTIPLIER: f64 = 10.0;

/// Go `statementRUComputeUnits`: operator work, by the engine it runs on.
/// A TiDB reader additionally owns remote scan evidence, attributed to the
/// storage engine.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct StatementRuComputeUnits {
    pub(crate) cpu_work: f64,
    pub(crate) hash_state_rows: f64,
    pub(crate) operator_num: f64,
    pub(crate) join_output_rows: f64,
    pub(crate) scan_bytes: f64,
    pub(crate) net_bytes: f64,
    pub(crate) cross_az_net_bytes: f64,
}

/// Go `statementRUEngineResult`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct StatementRuEngineResult {
    pub(crate) tidb: f64,
    pub(crate) tikv: f64,
    pub(crate) tiflash: f64,
}

/// Go `statementRUOperator`: physical operator classes for RU reporting,
/// plus statement-level entries such as `sql_frontend` and `kv_write`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatementRuOperator {
    Wrapper = 0,
    Projection,
    Selection,
    Limit,
    Sort,
    TopN,
    Window,
    HashAgg,
    StreamAgg,
    HashJoin,
    MergeJoin,
    LookupJoin,
    Reader,
    LookupReader,
    UnionScan,
    Shuffle,
    RangeScan,
    PointLookup,
    Write,
    Analyze,
    Frontend,
    CopTransport,
    KvWrite,
}

/// Go `statementRUOperatorCount`.
pub(crate) const STATEMENT_RU_OPERATOR_COUNT: usize = 23;

/// Go `statementRUOperatorNames`.
const STATEMENT_RU_OPERATOR_NAMES: [&str; STATEMENT_RU_OPERATOR_COUNT] = [
    "wrapper",
    "projection",
    "selection",
    "limit",
    "sort",
    "topn",
    "window",
    "hash_agg",
    "stream_agg",
    "hash_join",
    "merge_join",
    "lookup_join",
    "reader",
    "lookup_reader",
    "union_scan",
    "shuffle",
    "range_scan",
    "point_lookup",
    "write",
    "analyze",
    "sql_frontend",
    "coprocessor",
    "kv_write",
];

/// Go `statementRUReportEntry`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct StatementRuReportEntry {
    pub(crate) engine: StatementRuEngine,
    pub(crate) operator: StatementRuOperator,
    pub(crate) units: StmtUnits,
}

/// Go `statementRUFullReport`: only the observed engine/operator pairs,
/// in first-seen order (Go's inline array plus overflow slice).
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct StatementRuFullReport {
    entries: Vec<StatementRuReportEntry>,
}

impl StatementRuFullReport {
    /// The report's entries, first seen first.
    pub(crate) fn entries(&self) -> &[StatementRuReportEntry] {
        &self.entries
    }

    /// Go `statementRUFullReport.add`.
    pub(crate) fn add(
        &mut self,
        engine: StatementRuEngine,
        operator: StatementRuOperator,
        units: StmtUnits,
    ) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.engine == engine && entry.operator == operator)
        {
            entry.units = entry.units.add(units);
            return;
        }
        self.entries.push(StatementRuReportEntry {
            engine,
            operator,
            units,
        });
    }

    /// Go `statementRUFullReport.addOperator`: a root reader / point get
    /// owns the evidence, but the scan and payload are TiKV work.
    pub(crate) fn add_operator(
        &mut self,
        engine: StatementRuEngine,
        operator: StatementRuOperator,
        mut units: StmtUnits,
    ) {
        if engine == StatementRuEngine::TiFlash {
            self.add(engine, operator, units);
            return;
        }
        let remote = StmtUnits {
            scan_bytes: units.scan_bytes,
            net_bytes: units.net_bytes,
            ..StmtUnits::default()
        };
        units.scan_bytes = 0.0;
        units.net_bytes = 0.0;
        self.add(engine, operator, units);
        if remote.scan_bytes != 0.0 || remote.net_bytes != 0.0 {
            self.add(StatementRuEngine::TiKv, operator, remote);
        }
    }

    /// Go `statementRUFullReport.freeze`: statement-level evidence added to
    /// an independent copy of the operator report.
    #[must_use]
    pub(crate) fn freeze(&self, units: &StmtUnits) -> StatementRuFullReport {
        let mut report = self.clone();
        report.add(
            StatementRuEngine::TiDb,
            StatementRuOperator::Frontend,
            StmtUnits {
                frontend_compile_bytes: units.frontend_compile_bytes,
                ..StmtUnits::default()
            },
        );
        if units.write_statement != 0.0 {
            report.add(
                StatementRuEngine::TiDb,
                StatementRuOperator::Write,
                StmtUnits {
                    write_statement: units.write_statement,
                    ..StmtUnits::default()
                },
            );
        }
        if units.write_keys != 0.0 || units.write_bytes != 0.0 {
            report.add(
                StatementRuEngine::TiKv,
                StatementRuOperator::KvWrite,
                StmtUnits {
                    write_keys: units.write_keys,
                    write_bytes: units.write_bytes,
                    ..StmtUnits::default()
                },
            );
        }
        report
    }
}

/// Go `statementRUOperatorForPlan`: operator labels are bounded,
/// independent of SQL text, plan ids, table and index names.
pub(crate) fn statement_ru_operator_for_plan(origin: &FlatOrigin<'_>) -> StatementRuOperator {
    let Some(plan) = origin.plan() else {
        return StatementRuOperator::Wrapper;
    };
    match plan {
        PhysicalPlan::Projection(_) => StatementRuOperator::Projection,
        PhysicalPlan::Selection(_) => StatementRuOperator::Selection,
        PhysicalPlan::Limit(_) | PhysicalPlan::MaxOneRow(_) => StatementRuOperator::Limit,
        PhysicalPlan::Sort(_) => StatementRuOperator::Sort,
        PhysicalPlan::TopN(_) => StatementRuOperator::TopN,
        PhysicalPlan::Window(_) => StatementRuOperator::Window,
        PhysicalPlan::HashAgg(_) => StatementRuOperator::HashAgg,
        PhysicalPlan::StreamAgg(_) => StatementRuOperator::StreamAgg,
        PhysicalPlan::HashJoin(_) => StatementRuOperator::HashJoin,
        PhysicalPlan::MergeJoin(_) => StatementRuOperator::MergeJoin,
        PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_) => {
            StatementRuOperator::LookupJoin
        }
        PhysicalPlan::TableReader(_) | PhysicalPlan::IndexReader(_) => StatementRuOperator::Reader,
        PhysicalPlan::IndexLookUpReader(_) | PhysicalPlan::IndexMergeReader(_) => {
            StatementRuOperator::LookupReader
        }
        PhysicalPlan::UnionScan(_) => StatementRuOperator::UnionScan,
        PhysicalPlan::Shuffle(_) => StatementRuOperator::Shuffle,
        PhysicalPlan::TableScan(_) | PhysicalPlan::IndexScan(_) => StatementRuOperator::RangeScan,
        PhysicalPlan::PointGet(_) | PhysicalPlan::BatchPointGet(_) => {
            StatementRuOperator::PointLookup
        }
        PhysicalPlan::Dml(root)
            if matches!(root.go_operator.as_str(), "Insert" | "Update" | "Delete") =>
        {
            StatementRuOperator::Write
        }
        _ => StatementRuOperator::Wrapper,
    }
}

impl StatementRuCalculator {
    /// Go `statementRUCalculator.engineResult`.
    pub(crate) fn engine_result(&self, weights: &StmtWeights) -> StatementRuEngineResult {
        let tidb = &self.compute[StatementRuEngine::TiDb as usize];
        let tikv = &self.compute[StatementRuEngine::TiKv as usize];
        let tiflash = &self.compute[StatementRuEngine::TiFlash as usize];
        let units = &self.units;
        StatementRuEngineResult {
            tidb: weights.cpu_work * tidb.cpu_work
                + weights.hash_state_row * tidb.hash_state_rows
                + weights.operator_num * tidb.operator_num
                + weights.join_output_row * (units.join_output_rows - tiflash.join_output_rows)
                + weights.frontend_compile_byte * units.frontend_compile_bytes
                + weights.write_statement * units.write_statement,
            tikv: weights.cpu_work * tikv.cpu_work
                + weights.hash_state_row * tikv.hash_state_rows
                + weights.operator_num * tikv.operator_num
                + weights.scan_byte * (units.scan_bytes - tiflash.scan_bytes)
                + weights.net_byte * (units.net_bytes - tiflash.net_bytes)
                + weights.write_key * units.write_keys
                + weights.write_byte * units.write_bytes,
            tiflash: self.tiflash_ru(weights),
        }
    }

    /// Go `statementRUCalculator.tiFlashRU`.
    pub(crate) fn tiflash_ru(&self, weights: &StmtWeights) -> f64 {
        let tiflash = &self.compute[StatementRuEngine::TiFlash as usize];
        weights.cpu_work * tiflash.cpu_work
            + weights.hash_state_row * tiflash.hash_state_rows
            + weights.operator_num * tiflash.operator_num
            + weights.join_output_row * tiflash.join_output_rows
            + weights.scan_byte * tiflash.scan_bytes
            + weights.net_byte * tiflash.net_bytes
            + weights.cross_az_net_byte * tiflash.cross_az_net_bytes
    }
}

/// Go `statementRUUnitCount`.
const STATEMENT_RU_UNIT_COUNT: usize = 11;

/// Go `statementRUUnitValues`.
fn statement_ru_unit_values(units: &StmtUnits) -> [(&'static str, f64); STATEMENT_RU_UNIT_COUNT] {
    use tidb_metrics::ru_v2::*;
    [
        (LBL_RUV2_UNIT_CPU_WORK, units.cpu_work),
        (LBL_RUV2_UNIT_SCAN_BYTES, units.scan_bytes),
        (LBL_RUV2_UNIT_NET_BYTES, units.net_bytes),
        (LBL_RUV2_UNIT_CROSS_AZ_NET_BYTES, units.cross_az_net_bytes),
        (
            LBL_RUV2_UNIT_FRONTEND_COMPILE_BYTES,
            units.frontend_compile_bytes,
        ),
        (LBL_RUV2_UNIT_HASH_STATE_ROWS, units.hash_state_rows),
        (LBL_RUV2_UNIT_JOIN_OUTPUT_ROWS, units.join_output_rows),
        (LBL_RUV2_UNIT_WRITE_STATEMENT, units.write_statement),
        (LBL_RUV2_UNIT_OPERATOR_NUM, units.operator_num),
        (LBL_RUV2_UNIT_WRITE_KEYS, units.write_keys),
        (LBL_RUV2_UNIT_WRITE_BYTES, units.write_bytes),
    ]
}

/// Go `currentStatementRUUnitCounters`: the counter handles, resolved once
/// per (engine, operator, unit).
static STATEMENT_RU_UNIT_COUNTERS: LazyLock<Vec<tidb_metrics::Counter>> = LazyLock::new(|| {
    let mut counters = Vec::with_capacity(
        STATEMENT_RU_ENGINE_COUNT * STATEMENT_RU_OPERATOR_COUNT * STATEMENT_RU_UNIT_COUNT,
    );
    for engine in STATEMENT_RU_ENGINE_NAMES {
        for operator in STATEMENT_RU_OPERATOR_NAMES {
            for (unit, _) in statement_ru_unit_values(&StmtUnits::default()) {
                counters.push(
                    tidb_metrics::ru_v2::RUV2_UNIT.with_label_values(&[engine, operator, unit]),
                );
            }
        }
    }
    counters
});

/// Go `publishStatementRUFullMetrics`.
pub(crate) fn publish_statement_ru_full_metrics(finalized: &StatementRuFinalizedSnapshot) {
    let Some(report) = &finalized.report else {
        return;
    };
    for entry in report.entries() {
        for (unit_id, (_, value)) in statement_ru_unit_values(&entry.units)
            .into_iter()
            .enumerate()
        {
            if value == 0.0 {
                continue;
            }
            let index = ((entry.engine as usize) * STATEMENT_RU_OPERATOR_COUNT
                + entry.operator as usize)
                * STATEMENT_RU_UNIT_COUNT
                + unit_id;
            STATEMENT_RU_UNIT_COUNTERS[index].inc_by(value);
        }
    }
    tidb_metrics::ru_v2::RUV2_STATEMENTS
        .with_label_values(&["success", finalized.calibration_state.as_str()])
        .inc();
}

/// Go `statementRUFailureReason`: terminal calculation outcomes, not claims
/// of complete remote evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum StatementRuFailureReason {
    /// Go's zero value (no failure).
    #[default]
    None,
    NotFinished,
    Unsupported,
    Invalid,
    StatementError,
    Ineligible,
    Panic,
}

impl StatementRuFailureReason {
    /// Go's reason string.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::None => "",
            Self::NotFinished => "not_finished",
            Self::Unsupported => "unsupported_plan",
            Self::Invalid => "invalid_plan_or_evidence",
            Self::StatementError => "statement_error",
            Self::Ineligible => "ineligible",
            Self::Panic => "panic",
        }
    }
}

/// Go `statementRUOperatorState`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum StatementRuOperatorState {
    #[default]
    Unknown,
    Complete,
    Unsupported,
    Invalid,
}

/// Go `statementRUFailed`.
pub(crate) fn statement_ru_failed(state: StatementRuOperatorState) -> StatementRuFinalizedSnapshot {
    let failure = if state == StatementRuOperatorState::Unsupported {
        StatementRuFailureReason::Unsupported
    } else {
        StatementRuFailureReason::Invalid
    };
    StatementRuFinalizedSnapshot {
        failure,
        ..StatementRuFinalizedSnapshot::default()
    }
}

/// Go `statementRUTerminalFailure`.
pub(crate) fn statement_ru_terminal_failure(root_eof: bool) -> StatementRuFinalizedSnapshot {
    if !root_eof {
        return StatementRuFinalizedSnapshot {
            failure: StatementRuFailureReason::NotFinished,
            ..StatementRuFinalizedSnapshot::default()
        };
    }
    statement_ru_failed(StatementRuOperatorState::Invalid)
}

/// Go `publishStatementRUFailureSafely`.
pub(crate) fn publish_statement_ru_failure_safely(reason: StatementRuFailureReason) {
    let status = if matches!(
        reason,
        StatementRuFailureReason::Ineligible | StatementRuFailureReason::Unsupported
    ) {
        "skipped"
    } else {
        "failed"
    };
    tidb_metrics::ru_v2::RUV2_STATEMENTS
        .with_label_values(&[status, reason.as_str()])
        .inc();
}

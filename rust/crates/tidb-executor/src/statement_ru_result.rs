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

//! Go `pkg/executor/statement_ru_result.go`: the statement-RU calculator,
//! its scan evidence and finalized snapshot, and their publication.

use tidb_resourcegroup_ruv2::{StmtResult, StmtUnits, StmtWeights};

use crate::statement_ru_reporting::{
    publish_statement_ru_failure_safely, publish_statement_ru_full_metrics, statement_ru_failed,
    StatementRuComputeUnits, StatementRuEngineResult, StatementRuFailureReason,
    StatementRuFullReport, StatementRuOperatorState, STATEMENT_RU_ENGINE_COUNT,
    STATEMENT_RU_TIFLASH_MULTIPLIER,
};

/// Go `currentStatementRUWeights`: the loaded config's statement weights
/// (RU v3 shares the `ru-v2` section; not dynamically reloadable).
pub(crate) fn current_statement_ru_weights() -> StmtWeights {
    tidb_config::config_tree::config::get_global_config()
        .ru_v2
        .stmt_weights
}

/// Go `statementRUCalibrationState`. The current producers cannot prove
/// that all successful or canceled remote work contributed execution
/// details, so every supported snapshot is marked incomplete.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum StatementRuCalibrationState {
    /// An internal zero value that must never be published.
    #[default]
    Unknown,
    Complete,
    Incomplete,
}

impl StatementRuCalibrationState {
    /// Go `statementRUCalibrationState.String`.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Complete => "complete",
            Self::Incomplete => "incomplete",
        }
    }
}

/// Go `statementRUCalibrationSnapshot`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct StatementRuCalibrationSnapshot {
    pub(crate) state: StatementRuCalibrationState,
    pub(crate) units: StmtUnits,
}

/// Go `statementRUCalculationSetup`: installed once for an eligible
/// statement and cleared by the first terminal attempt.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct StatementRuCalculationSetup {
    pub(crate) frontend_compile_bytes: f64,
    pub(crate) full_report: bool,
}

/// Go `statementRUFinalizedSnapshot`: scalar results and an optional
/// full-mode report; no plan, executor or runtime statistics.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct StatementRuFinalizedSnapshot {
    pub(crate) units: StmtUnits,
    pub(crate) result: StmtResult,
    pub(crate) calibration_state: StatementRuCalibrationState,
    pub(crate) sql_type: &'static str,
    pub(crate) engine_ru: StatementRuEngineResult,
    pub(crate) report: Option<StatementRuFullReport>,
    pub(crate) failure: StatementRuFailureReason,
    pub(crate) ttl_job: bool,
}

/// Go `statementRUFrontendCompileBytes`: the trimmed normalized SQL's
/// length (the text's when the statement has none), zero for a plan-cache
/// hit, which compiles nothing.
#[allow(clippy::cast_precision_loss, reason = "Go float64(len)")]
pub(crate) fn statement_ru_frontend_compile_bytes(
    found_in_plan_cache: bool,
    normalized_sql: &str,
    sql: &str,
) -> f64 {
    if found_in_plan_cache {
        return 0.0;
    }
    let normalized = trim_statement_ru_explain_prefix(normalized_sql);
    if normalized.is_empty() {
        sql.len() as f64
    } else {
        normalized.len() as f64
    }
}

/// Go `trimStatementRUExplainPrefix`.
pub(crate) fn trim_statement_ru_explain_prefix(normalized_sql: &str) -> &str {
    for prefix in [
        "explain analyze format = ? ",
        "explain analyze format = ru ",
    ] {
        if normalized_sql.len() > prefix.len() && normalized_sql.starts_with(prefix) {
            return &normalized_sql[prefix.len()..];
        }
    }
    normalized_sql
}

/// Go `statementRUCalculator`: terminal-local; accumulates only typed scalar
/// units, no plan or execution-detail pointer survives the calculation.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct StatementRuCalculator {
    pub(crate) units: StmtUnits,
    pub(crate) compute: [StatementRuComputeUnits; STATEMENT_RU_ENGINE_COUNT],
    pub(crate) report: Option<StatementRuFullReport>,
}

/// Go `newStatementRUCalculator`.
pub(crate) fn new_statement_ru_calculator(
    setup: StatementRuCalculationSetup,
) -> StatementRuCalculator {
    StatementRuCalculator {
        units: StmtUnits {
            frontend_compile_bytes: setup.frontend_compile_bytes,
            ..StmtUnits::default()
        },
        compute: [StatementRuComputeUnits::default(); STATEMENT_RU_ENGINE_COUNT],
        report: setup.full_report.then(StatementRuFullReport::default),
    }
}

/// Go `statementRUScanEvidenceState`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatementRuScanEvidenceState {
    Invalid,
    Unavailable,
    Valid,
}

/// Go `statementRUScanEvidence`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct StatementRuScanEvidence {
    pub(crate) state: StatementRuScanEvidenceState,
    pub(crate) scan_bytes: f64,
}

/// Go `classifyStatementRUScanEvidence`: one reader's scan evidence as one
/// raw-unit contribution. Backend-reported total bytes are preferred; zero
/// has no presence bit, so the legacy processed-byte ratio is the fallback.
#[allow(clippy::cast_precision_loss, reason = "Go float64(int64) conversions")]
pub(crate) fn classify_statement_ru_scan_evidence(
    total_keys: i64,
    processed_keys: i64,
    processed_bytes: i64,
    total_bytes: i64,
) -> StatementRuScanEvidence {
    let evidence = |state, scan_bytes| StatementRuScanEvidence { state, scan_bytes };
    if total_keys < 0 || processed_keys < 0 || processed_bytes < 0 || total_bytes < 0 {
        return evidence(StatementRuScanEvidenceState::Invalid, 0.0);
    }
    if total_bytes > 0 {
        return evidence(StatementRuScanEvidenceState::Valid, total_bytes as f64);
    }
    if processed_keys == 0 {
        // A branch with no processed-key evidence contributes zero even with
        // total keys present; processed bytes without processed keys is
        // contradictory and fails closed.
        if processed_bytes == 0 {
            return evidence(StatementRuScanEvidenceState::Valid, 0.0);
        }
        return evidence(StatementRuScanEvidenceState::Invalid, 0.0);
    }
    if total_keys == 0 || processed_bytes == 0 {
        return evidence(StatementRuScanEvidenceState::Unavailable, 0.0);
    }
    let scan_bytes = processed_bytes as f64 / processed_keys as f64 * total_keys as f64;
    if scan_bytes < 0.0 || !scan_bytes.is_finite() {
        return evidence(StatementRuScanEvidenceState::Invalid, 0.0);
    }
    evidence(StatementRuScanEvidenceState::Valid, scan_bytes)
}

impl StatementRuCalculator {
    /// Go `statementRUCalculator.finalize`.
    pub(crate) fn finalize(mut self) -> (StatementRuFinalizedSnapshot, bool) {
        let weights = current_statement_ru_weights();
        let Some(mut result) = tidb_resourcegroup_ruv2::calculate(self.units, weights) else {
            return (
                statement_ru_failed(StatementRuOperatorState::Invalid),
                false,
            );
        };
        let mut engine_ru = self.engine_result(&weights);
        // TotalRU already includes the original TiFlash RU: add only the
        // extra (multiplier - 1) copies.
        result.total_ru += engine_ru.tiflash * (STATEMENT_RU_TIFLASH_MULTIPLIER - 1.0);
        // Keep the per-engine value consistent with the adjusted total.
        engine_ru.tiflash *= STATEMENT_RU_TIFLASH_MULTIPLIER;
        for ru in [
            result.total_ru,
            engine_ru.tidb,
            engine_ru.tikv,
            engine_ru.tiflash,
        ] {
            if ru < 0.0 || !ru.is_finite() {
                return (
                    statement_ru_failed(StatementRuOperatorState::Invalid),
                    false,
                );
            }
        }
        let report = self.report.take().map(|report| report.freeze(&self.units));
        (
            StatementRuFinalizedSnapshot {
                units: self.units,
                result,
                engine_ru,
                report,
                calibration_state: StatementRuCalibrationState::Incomplete,
                sql_type: "select",
                failure: StatementRuFailureReason::None,
                ttl_job: false,
            },
            true,
        )
    }
}

/// Go `RUConsumptionReporter.ReportRUV2Consumption`, the statement's
/// resource-group reporter (`DistSQLCtx.RUConsumptionReporter` with its
/// `ResourceGroupName`).
pub(crate) trait StatementRuConsumptionReporter {
    fn report_ruv2_consumption(&self, tikv_ru: f64, tidb_ru: f64, tiflash_ru: f64);
}

/// Go `publishStatementRUFinalizedSnapshot`.
pub(crate) fn publish_statement_ru_finalized_snapshot(
    reporter: Option<&dyn StatementRuConsumptionReporter>,
    connection_id: u64,
    finalized: &StatementRuFinalizedSnapshot,
) {
    report_statement_ruv2_consumption_safely(reporter, finalized.engine_ru);
    publish_statement_ru_metrics_safely(finalized);
    if finalized.report.is_none() {
        return;
    }
    publish_statement_ru_calibration_safely(
        connection_id,
        StatementRuCalibrationSnapshot {
            state: finalized.calibration_state,
            units: finalized.units,
        },
    );
}

/// Go `reportStatementRUV2ConsumptionSafely`.
fn report_statement_ruv2_consumption_safely(
    reporter: Option<&dyn StatementRuConsumptionReporter>,
    result: StatementRuEngineResult,
) {
    if result.tidb <= 0.0 && result.tikv <= 0.0 && result.tiflash <= 0.0 {
        return;
    }
    if let Some(reporter) = reporter {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reporter.report_ruv2_consumption(result.tikv, result.tidb, result.tiflash);
        }));
    }
}

/// Go `publishStatementRUMetricsSafely`: result metrics on cached
/// counters; every label lookup and calibration projection sits behind the
/// full-mode guard.
fn publish_statement_ru_metrics_safely(finalized: &StatementRuFinalizedSnapshot) {
    let published = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if finalized.ttl_job {
            tidb_metrics::ru_v2::RUV2_TTL_TOTAL.inc_by(finalized.result.total_ru);
        }
        tidb_metrics::ru_v2::add_ruv2_results(
            finalized.engine_ru.tikv,
            finalized.engine_ru.tidb,
            finalized.engine_ru.tiflash,
            finalized.result.total_ru,
            finalized.sql_type,
        );
        if finalized.report.is_some() {
            publish_statement_ru_full_metrics(finalized);
        }
    }));
    if published.is_err() && finalized.report.is_some() {
        publish_statement_ru_failure_safely(StatementRuFailureReason::Panic);
    }
}

/// Go `publishStatementRUCalibrationSafely`: full-mode tests observe the
/// terminal units the metrics consumer sees (`InjectCall`
/// `observeStatementRUCalibrationUnitsForTest`).
fn publish_statement_ru_calibration_safely(
    connection_id: u64,
    snapshot: StatementRuCalibrationSnapshot,
) {
    let mut observed = (connection_id, snapshot.state.as_str(), snapshot.units);
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/executor/observeStatementRUCalibrationUnitsForTest",
        &mut observed,
    );
}

#[cfg(test)]
#[path = "statement_ru_result_test.rs"]
mod tests;

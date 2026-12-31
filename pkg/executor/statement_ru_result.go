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

package executor

import (
	"math"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

// The current producers cannot prove that all successful or canceled remote
// work contributed execution details. ResultOnly therefore publishes a
// best-effort value from visible evidence, while every supported snapshot is
// marked incomplete for the dormant calibration consumer. Missing execution
// opportunities can underestimate work, while merged scan ratios and nonlinear
// lifecycle formulas can estimate in either direction or overestimate. The
// result is therefore neither exact nor a mathematical upper or lower bound.
type statementRUCalibrationState uint8

const (
	// Unknown is an internal zero value and must never be published.
	statementRUCalibrationUnknown statementRUCalibrationState = iota
	statementRUCalibrationComplete
	statementRUCalibrationIncomplete
)

func (state statementRUCalibrationState) String() string {
	switch state {
	case statementRUCalibrationUnknown:
		return "unknown"
	case statementRUCalibrationComplete:
		return "complete"
	case statementRUCalibrationIncomplete:
		return "incomplete"
	default:
		return "invalid"
	}
}

type statementRUCalibrationSnapshot struct {
	State statementRUCalibrationState
	Units ruv2.StmtUnits
}

// statementRUCalculationSetup is installed once for an eligible statement
// and cleared by the first terminal attempt. It snapshots the reporting mode
// and contains no plan pointer, topology state, or consumer.
type statementRUCalculationSetup struct {
	frontendCompileBytes float64
	fullReport           bool
}

// statementRUFinalizedSnapshot owns its scalar results. Only finishStatementRU
// may borrow the report through synchronous publication. All other snapshots
// own their report. No plan, executor, or runtime statistics are retained.
type statementRUFinalizedSnapshot struct {
	units            ruv2.StmtUnits
	result           ruv2.StmtResult
	calibrationState statementRUCalibrationState
	sqlType          string
	engineRU         statementRUEngineResult
	report           *statementRUFullReport
	failure          statementRUFailureReason
	ttlJob           bool
}

func installStatementRUOwner(stmt *ExecStmt) {
	setup, ok := newStatementRUCalculationSetup(stmt)
	fullReport := config.GetGlobalConfig().RUV2.ReportMode == config.RUReportModeFull
	if !ok {
		// Restricted work is outside the user-statement calibration population.
		if fullReport && stmt != nil && stmt.Ctx != nil && stmt.Ctx.GetSessionVars() != nil &&
			!stmt.Ctx.GetSessionVars().InRestrictedSQL {
			publishStatementRUFailureSafely(statementRUIneligible)
		}
		return
	}
	setup.fullReport = fullReport
	owner := newStatementRUOwner(stmt)
	owner.calculationSetup = setup
	stmt.statementRUOwner = owner
}

func newStatementRUCalculationSetup(stmt *ExecStmt) (statementRUCalculationSetup, bool) {
	if stmt == nil || stmt.Ctx == nil || stmt.Plan == nil {
		return statementRUCalculationSetup{}, false
	}
	sessVars := stmt.Ctx.GetSessionVars()
	planInfo := classifyStatementRUPlan(stmt.Plan)
	if sessVars == nil || sessVars.StmtCtx == nil {
		return statementRUCalculationSetup{}, false
	}
	// Locking SELECTs still perform reads even though they are not read-only.
	eligible := sessVars.StmtCtx.IsReadOnly || sessVars.StmtCtx.InSelectStmt ||
		planInfo.kind == statementRUPlanAnalyze || planInfo.kind == statementRUPlanWrite || planInfo.kind == statementRUPlanCommit
	if !eligible ||
		(sessVars.InRestrictedSQL && !isStatementRUTTLJob(sessVars)) || sessVars.HasStatusFlag(mysql.ServerStatusCursorExists) ||
		sessVars.StmtCtx.GetFlatPlan() != nil {
		return statementRUCalculationSetup{}, false
	}

	return statementRUCalculationSetup{
		frontendCompileBytes: statementRUFrontendCompileBytes(stmt),
	}, true
}

func isStatementRUTTLJob(vars *variable.SessionVars) bool {
	return vars.InRestrictedSQL && vars.RequestSourceType == kv.InternalTxnTTL && vars.TTLJobID != ""
}

type statementRUPlanKind uint8

const (
	statementRUPlanOther statementRUPlanKind = iota
	statementRUPlanWrite
	statementRUPlanCommit
	statementRUPlanAnalyze
	statementRUPlanPointLookup
)

// statementRUPlanInfo is local to an execution phase: retries can rebuild the plan.
// Other plans still use the statement context for read eligibility.
type statementRUPlanInfo struct {
	plan    base.Plan
	kind    statementRUPlanKind
	sqlType string
}

// classifyStatementRUPlan resolves executing wrappers and classifies the target
// in one traversal, independently of affected rows or committed keys. A plain
// EXPLAIN only renders a plan and must never charge its unexecuted target.
func classifyStatementRUPlan(plan base.Plan) statementRUPlanInfo {
	info := statementRUPlanInfo{plan: plan, sqlType: "select"}
	for {
		switch plan := info.plan.(type) {
		case *plannercore.Execute:
			// Owner installation happens before Exec unwraps prepared statements.
			info.plan = plan.Plan
			continue
		case *plannercore.Explain:
			if plan.Analyze {
				info.plan = plan.TargetPlan
				continue
			}
		case *physicalop.Insert:
			info.kind, info.sqlType = statementRUPlanWrite, "insert"
			if plan.IsReplace {
				info.sqlType = "replace"
			}
		case *physicalop.Update:
			info.kind, info.sqlType = statementRUPlanWrite, "update"
		case *physicalop.Delete:
			info.kind, info.sqlType = statementRUPlanWrite, "delete"
		case *plannercore.Analyze:
			info.kind, info.sqlType = statementRUPlanAnalyze, "analyze"
		case *plannercore.Simple:
			if _, ok := plan.Statement.(*ast.CommitStmt); ok {
				info.kind, info.sqlType = statementRUPlanCommit, "commit"
			}
		case *physicalop.PointGetPlan, *physicalop.BatchPointGetPlan:
			info.kind = statementRUPlanPointLookup
		}
		return info
	}
}

func statementRUFrontendCompileBytes(stmt *ExecStmt) float64 {
	if stmt == nil || stmt.StmtNode == nil {
		return 0
	}

	sql := stmt.StmtNode.OriginalText()
	if stmt.Ctx != nil {
		sessVars := stmt.Ctx.GetSessionVars()
		// Both prepared and non-prepared cache hits skip plan compilation.
		if sessVars != nil && sessVars.FoundInPlanCache {
			return 0
		}
		if sessVars != nil && sessVars.StmtCtx != nil && sessVars.StmtCtx.OriginalSQL != "" {
			stmtCtx := sessVars.StmtCtx
			normalizedSQL, _ := stmtCtx.SQLDigest()
			normalizedSQL = trimStatementRUExplainPrefix(normalizedSQL)
			if normalizedSQL != "" {
				return float64(len(normalizedSQL))
			}
			if sql == "" {
				sql = stmtCtx.OriginalSQL
			}
		}
	}
	if sql == "" {
		sql = stmt.StmtNode.Text()
	}
	return float64(len(sql))
}

func trimStatementRUExplainPrefix(normalizedSQL string) string {
	for _, normalizedPrefix := range [...]string{
		"explain analyze format = ? ",
		"explain analyze format = ru ",
	} {
		if len(normalizedSQL) > len(normalizedPrefix) && normalizedSQL[:len(normalizedPrefix)] == normalizedPrefix {
			return normalizedSQL[len(normalizedPrefix):]
		}
	}
	return normalizedSQL
}

// statementRUCalculator is terminal-local. It accumulates only typed scalar
// units; no plan or execution-detail pointer survives calculateStatementRU.
type statementRUCalculator struct {
	units   ruv2.StmtUnits
	compute [statementRUEngineCount]statementRUComputeUnits
	report  *statementRUFullReport
}

func newStatementRUCalculator(setup statementRUCalculationSetup) statementRUCalculator {
	return newStatementRUCalculatorWithReport(setup, nil)
}

func newStatementRUCalculatorWithReport(setup statementRUCalculationSetup, report *statementRUFullReport) statementRUCalculator {
	calculator := statementRUCalculator{
		units: ruv2.StmtUnits{
			FrontendCompileBytes: setup.frontendCompileBytes,
		},
	}
	if setup.fullReport {
		if report == nil {
			report = new(statementRUFullReport)
		}
		calculator.report = report
	}
	return calculator
}

type statementRUScanEvidenceState uint8

const (
	statementRUScanEvidenceInvalid statementRUScanEvidenceState = iota
	statementRUScanEvidenceUnavailable
	statementRUScanEvidenceValid
)

type statementRUScanEvidence struct {
	state     statementRUScanEvidenceState
	scanBytes float64
}

// classifyStatementRUScanEvidence converts a value copy of one Reader's scan
// evidence into one raw-unit contribution. Prefer backend-reported total bytes;
// zero has no presence bit, so fall back to the legacy processed-byte ratio.
// No RuntimeStatsColl or ScanDetail pointer survives.
func classifyStatementRUScanEvidence(totalKeys, processedKeys, processedBytes, totalBytes int64) statementRUScanEvidence {
	if totalKeys < 0 || processedKeys < 0 || processedBytes < 0 || totalBytes < 0 {
		return statementRUScanEvidence{state: statementRUScanEvidenceInvalid}
	}
	if totalBytes > 0 {
		return statementRUScanEvidence{state: statementRUScanEvidenceValid, scanBytes: float64(totalBytes)}
	}
	if processedKeys == 0 {
		// A branch with no processed-key evidence contributes zero even when
		// TotalKeys is present. Processed bytes without processed keys is
		// contradictory evidence and remains fail closed.
		if processedBytes == 0 {
			return statementRUScanEvidence{state: statementRUScanEvidenceValid}
		}
		return statementRUScanEvidence{state: statementRUScanEvidenceInvalid}
	}
	if totalKeys == 0 || processedBytes == 0 {
		return statementRUScanEvidence{state: statementRUScanEvidenceUnavailable}
	}

	scanBytes := float64(processedBytes) / float64(processedKeys) * float64(totalKeys)
	if scanBytes < 0 || math.IsNaN(scanBytes) || math.IsInf(scanBytes, 0) {
		return statementRUScanEvidence{state: statementRUScanEvidenceInvalid}
	}
	return statementRUScanEvidence{state: statementRUScanEvidenceValid, scanBytes: scanBytes}
}

// finalize always returns an independent snapshot, even on repeated calls.
func (calculator statementRUCalculator) finalize() (statementRUFinalizedSnapshot, bool) {
	return calculator.finalizeWithTerminalReport(nil)
}

// Passing the calculator's own report consumes it in place. Only the statement
// terminal can do this, once, before returning the report to the pool.
func (calculator *statementRUCalculator) finalizeWithTerminalReport(terminalReport *statementRUFullReport) (statementRUFinalizedSnapshot, bool) {
	formula := StatementRUFormulaCalculator
	if formula == nil || !calculator.units.Valid() {
		return statementRUFailed(statementRUOperatorInvalid), false
	}
	tidbRU, tikvRU, tiflashRU, totalRU, err := formula.Calculate(calculator.engineUnits())
	if err != nil {
		return statementRUFailed(statementRUOperatorInvalid), false
	}
	for _, ru := range [...]float64{totalRU, tidbRU, tikvRU, tiflashRU} {
		if ru < 0 || math.IsNaN(ru) || math.IsInf(ru, 0) {
			return statementRUFailed(statementRUOperatorInvalid), false
		}
	}
	result := ruv2.StmtResult{TotalRU: totalRU}
	engineRU := statementRUEngineResult{TiDB: tidbRU, TiKV: tikvRU, TiFlash: tiflashRU}
	report := calculator.report
	if report != nil {
		if report == terminalReport {
			report.addStatementUnits(calculator.units)
		} else {
			report = report.freeze(calculator.units)
		}
	}
	return statementRUFinalizedSnapshot{
		units:            calculator.units,
		result:           result,
		engineRU:         engineRU,
		report:           report,
		calibrationState: statementRUCalibrationIncomplete,
		sqlType:          "select",
	}, true
}

func publishStatementRUFinalizedSnapshot(
	stmt *ExecStmt,
	finalized statementRUFinalizedSnapshot,
) {
	reportStatementRUV2ConsumptionSafely(stmt, finalized.engineRU)
	publishStatementRUMetricsSafely(finalized)
	if finalized.report == nil {
		return
	}
	publishStatementRUCalibrationSafely(stmt, statementRUCalibrationSnapshot{
		State: finalized.calibrationState,
		Units: finalized.units,
	})
}

// Sessions can provide the reporting destination without constructing a
// DistSQL context for statements such as PointGet and COMMIT.
type statementRUConsumptionContext interface {
	GetRUV2ConsumptionReporter() (resourcegroup.ConsumptionReporter, string)
}

func reportStatementRUV2ConsumptionSafely(stmt *ExecStmt, result statementRUEngineResult) {
	defer func() {
		_ = recover()
	}()
	if stmt == nil || stmt.Ctx == nil || (result.TiDB <= 0 && result.TiKV <= 0 && result.TiFlash <= 0) {
		return
	}
	var reporter resourcegroup.ConsumptionReporter
	var group string
	if ctx, ok := stmt.Ctx.(statementRUConsumptionContext); ok {
		reporter, group = ctx.GetRUV2ConsumptionReporter()
	} else if dctx := stmt.Ctx.GetDistSQLCtx(); dctx != nil {
		reporter, group = dctx.RUConsumptionReporter, dctx.ResourceGroupName
	}
	if reporter != nil && group != "" {
		reporter.ReportRUV2Consumption(group, result.TiKV, result.TiDB, result.TiFlash)
	}
}

// publishStatementRUMetricsSafely publishes result metrics using cached counters.
// All label lookup and calibration projections live behind the full-mode guard.
func publishStatementRUMetricsSafely(finalized statementRUFinalizedSnapshot) {
	defer func() {
		if recover() != nil && finalized.report != nil {
			publishStatementRUFailureSafely(statementRUPanic)
		}
	}()
	if finalized.ttlJob {
		metrics.RUV2TTLTotal.Add(finalized.result.TotalRU)
	}
	metrics.AddRUV2Results(finalized.engineRU.TiKV, finalized.engineRU.TiDB, finalized.engineRU.TiFlash, finalized.result.TotalRU, finalized.sqlType)
	if finalized.report != nil {
		publishStatementRUFullMetrics(finalized)
	}
}

func publishStatementRUCalibrationSafely(
	stmt *ExecStmt,
	snapshot statementRUCalibrationSnapshot,
) {
	defer func() {
		_ = recover()
	}()
	// Full-mode tests observe the same terminal units as the metrics consumer.
	// Result mode never calls this calibration-only projection.
	connectionID := uint64(0)
	if stmt != nil && stmt.Ctx != nil && stmt.Ctx.GetSessionVars() != nil {
		connectionID = stmt.Ctx.GetSessionVars().ConnectionID
	}
	failpoint.InjectCall(
		"observeStatementRUCalibrationUnitsForTest",
		connectionID,
		snapshot.State.String(),
		snapshot.Units,
	)
}

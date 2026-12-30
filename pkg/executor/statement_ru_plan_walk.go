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
	"sync"
	"sync/atomic"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	plannercoreutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/intest"
	clientutil "github.com/tikv/client-go/v2/util"
)

// statementRUWriteSnapshot owns the committed payload used by one RU calculation.
// It is independent of RUv2 accumulation and does not retain live commit details.
type statementRUWriteSnapshot struct {
	keys  int64
	bytes int64
}

func snapshotStatementRUWrites(details *clientutil.CommitDetails) statementRUWriteSnapshot {
	if details == nil {
		return statementRUWriteSnapshot{}
	}
	return statementRUWriteSnapshot{keys: int64(details.WriteKeys), bytes: int64(details.WriteSize)}
}

type statementRUFinalOutcome uint32

type statementRUOperatorState uint8

const (
	statementRUFinalOutcomeUnknown statementRUFinalOutcome = iota
	statementRUFinalOutcomeSuccess
	statementRUFinalOutcomeFailure
)

const (
	statementRUOperatorUnknown statementRUOperatorState = iota
	statementRUOperatorComplete
	statementRUOperatorUnsupported
	statementRUOperatorInvalid
)

// statementRUOperatorResult is a value-only occurrence result. Complete means
// that this supported occurrence was calculated from the evidence currently
// visible at finalization; it does not claim producer-side evidence coverage.
type statementRUOperatorResult struct {
	state      statementRUOperatorState
	outputRows int64
}

type statementRUPointResponseStatsProvider interface {
	GetPointResponseStats() clientutil.PointResponseStats
}

// statementRUOwner owns the first-record-wins outcome and the first terminal
// finalization for one ExecStmt. Its calculation setup is released when the
// shared finishOnce is consumed.
type statementRUOwner struct {
	finishOnce   sync.Once
	finalOutcome atomic.Uint32
	rootEOF      atomic.Bool
	// Install-time snapshots reject transient restricted/cursor classifications
	// that may be restored before a delayed result-set terminal.
	restrictedSQLAtInstall bool
	ttlJobAtInstall        bool
	cursorAtInstall        bool
	calculationSetup       statementRUCalculationSetup
}

func newStatementRUOwner(stmt *ExecStmt) *statementRUOwner {
	owner := &statementRUOwner{}
	if stmt == nil || stmt.Ctx == nil {
		return owner
	}
	sessVars := stmt.Ctx.GetSessionVars()
	if sessVars == nil {
		return owner
	}
	owner.restrictedSQLAtInstall = sessVars.InRestrictedSQL
	owner.ttlJobAtInstall = isStatementRUTTLJob(sessVars)
	owner.cursorAtInstall = sessVars.HasStatusFlag(mysql.ServerStatusCursorExists)
	return owner
}

// RecordStatementRUFinalOutcome publishes the final session outcome for the
// statement-local RU finalization. It remains a nil-owner no-op outside the
// current calculation policy and tests. The first record wins and a recorded
// failure consumes the owner immediately; success must be recorded before the
// existing executor terminal can finalize RU.
func (a *ExecStmt) RecordStatementRUFinalOutcome(success bool) {
	owner := a.statementRUOwner
	if owner == nil {
		return
	}

	outcome := statementRUFinalOutcomeFailure
	if success {
		outcome = statementRUFinalOutcomeSuccess
	}
	recorded := owner.finalOutcome.CompareAndSwap(
		uint32(statementRUFinalOutcomeUnknown),
		uint32(outcome),
	)
	if recorded && !success {
		a.abortStatementRU()
	}
}

// abortStatementRU consumes the owner without running RU calculation.
// RU-only failure paths use it instead of mutating legacy lastErrs or running
// a full executor terminal solely for this RU layer.
func (a *ExecStmt) abortStatementRU() {
	owner := a.statementRUOwner
	if owner == nil {
		return
	}
	owner.finishOnce.Do(func() {
		fullReport := owner.calculationSetup.fullReport
		owner.calculationSetup = statementRUCalculationSetup{}
		if fullReport {
			publishStatementRUFailureSafely(statementRUStatementError)
		}
	})
}

// recordStatementRURootEOF records completion of a no-delay executor or the
// empty chunk ending a result set. A successful statement does not imply this: a caller can
// close a RecordSet cleanly before consuming all rows, for example when writing
// rows to the client fails. Publishing that partial work as the statement's RU
// would undercount, so RU v3 metric publication requires this independent bit.
func (a *ExecStmt) recordStatementRURootEOF() {
	owner := a.statementRUOwner
	if owner == nil {
		return
	}
	owner.rootEOF.Store(true)
}

func (a *ExecStmt) finishStatementRU(terminalErr error) float64 {
	owner := a.statementRUOwner
	if owner == nil {
		return 0
	}

	finalized := statementRUFinalizedSnapshot{failure: statementRUNotFinished}
	publishFinalized := false
	var terminalReport *statementRUFullReport
	owner.finishOnce.Do(func() {
		calculationSetup := owner.calculationSetup
		owner.calculationSetup = statementRUCalculationSetup{}

		// The entire hook is fail-closed. A panic in eligibility, flat-plan
		// lookup/generation, or calculation must neither make the owner retryable
		// nor interrupt existing terminal bookkeeping.
		defer func() {
			if recover() != nil {
				publishFinalized = false
				finalized.failure = statementRUPanic
			}
			if calculationSetup.fullReport && !publishFinalized {
				publishStatementRUFailureSafely(finalized.failure)
			}
		}()

		if statementRUFinalOutcome(owner.finalOutcome.Load()) != statementRUFinalOutcomeSuccess || terminalErr != nil {
			if terminalErr != nil {
				finalized.failure = statementRUStatementError
			}
			return
		}
		// Match the executed target, including EXPLAIN ANALYZE, against the
		// flat-plan view borrowed from StatementContext.
		planInfo := classifyStatementRUPlan(a.Plan)
		if a.Ctx == nil || planInfo.plan == nil {
			finalized.failure = statementRUInvalid
			return
		}

		sessVars := a.Ctx.GetSessionVars()
		// The snapshots catch eligibility that disappeared before terminal; the
		// live checks catch a classification entered after owner installation.
		if sessVars == nil || sessVars.StmtCtx == nil || owner.cursorAtInstall ||
			((owner.restrictedSQLAtInstall || sessVars.InRestrictedSQL) && !owner.ttlJobAtInstall) ||
			sessVars.HasStatusFlag(mysql.ServerStatusCursorExists) {
			finalized.failure = statementRUIneligible
			return
		}
		if calculationSetup.fullReport {
			terminalReport = statementRUReportPool.Get().(*statementRUFullReport)
		}
		if planInfo.kind == statementRUPlanCommit {
			if !owner.rootEOF.Load() {
				return
			}
			// COMMIT has no flattened physical operator. Its transaction
			// payload belongs here, after the session has committed successfully.
			calculator := newStatementRUCalculatorWithReport(calculationSetup, terminalReport)
			writes := snapshotStatementRUWrites(sessVars.StmtCtx.GetExecDetails().CommitDetail)
			calculator.units.WriteKeys = float64(writes.keys)
			calculator.units.WriteBytes = float64(writes.bytes)
			finalized, publishFinalized = calculator.finalizeWithTerminalReport(terminalReport)
			finalized.sqlType = "commit" // An empty COMMIT still has its own statement type.
			return
		}

		if planInfo.kind == statementRUPlanPointLookup {
			finalized, publishFinalized = calculateStatementRUPointLookupWithReport(
				planInfo.plan.ID(),
				sessVars.StmtCtx.RuntimeStatsColl,
				sessVars.RUV2Metrics,
				calculationSetup,
				owner.rootEOF.Load(),
				terminalReport,
			)
			return
		}
		flat := getFlatPlan(sessVars.StmtCtx)
		if flat == nil {
			finalized.failure = statementRUInvalid
			return
		}

		// The flat plan must be rooted at this statement's executed target.
		// General flat-plan generation identity is not statement-RU evidence.
		if len(flat.Main) == 0 || flat.Main[0] == nil || flat.Main[0].Origin != planInfo.plan {
			finalized.failure = statementRUInvalid
			return
		}
		finalized, publishFinalized = calculateStatementRUInternal(
			flat,
			sessVars.StmtCtx.RuntimeStatsColl,
			sessVars.RUV2Metrics,
			snapshotStatementRUWrites(sessVars.StmtCtx.GetExecDetails().CommitDetail),
			calculationSetup,
			owner.rootEOF.Load(),
			nil,
			terminalReport,
		)
	})
	// Only the finishOnce winner can have borrowed a report. Keep it through
	// synchronous publication and return it even if calculation failed or panicked.
	if terminalReport != nil {
		defer terminalReport.release()
	}
	if publishFinalized {
		finalized.ttlJob = owner.ttlJobAtInstall
		publishStatementRUFinalizedSnapshot(a, finalized)
		return finalized.result.TotalRU
	}
	return 0
}

func calculateStatementRUPointLookup(
	planID int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	metrics *execdetails.RUV2Metrics,
	setup statementRUCalculationSetup,
	rootEOF bool,
) (statementRUFinalizedSnapshot, bool) {
	return calculateStatementRUPointLookupWithReport(planID, runtimeStatsColl, metrics, setup, rootEOF, nil)
}

func calculateStatementRUPointLookupWithReport(
	planID int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	metrics *execdetails.RUV2Metrics,
	setup statementRUCalculationSetup,
	rootEOF bool,
	terminalReport *statementRUFullReport,
) (statementRUFinalizedSnapshot, bool) {
	if planID <= 0 {
		return statementRUFailed(statementRUOperatorInvalid), false
	}
	var calculator statementRUCalculator
	if !calculator.initForPlan(metrics, setup, rootEOF, terminalReport) {
		return statementRUTerminalFailure(rootEOF), false
	}
	var beforePoint ruv2.StmtUnits
	if calculator.report != nil {
		beforePoint = calculator.units
	}
	if state := collectStatementRUPointLookupEvidence(planID, runtimeStatsColl, &calculator); state != statementRUOperatorComplete {
		return statementRUFailed(state), false
	}
	calculator.units.OperatorNum++
	calculator.compute[statementRUTiDB].operatorNum++
	if calculator.report != nil {
		pointUnits := calculator.units.Sub(beforePoint)
		calculator.report.addOperator(statementRUTiDB, statementRUPointLookup, pointUnits)
	}
	return calculator.finalizeWithTerminalReport(terminalReport)
}

// calculateStatementRU directly walks borrowed flat-plan occurrences without
// retaining or mutating them and builds one value-only result. Scan evidence
// belongs to the Reader request component that produced it, so it is
// accumulated at the Reader occurrence; pushed operators and scans do not
// shuttle or consume a second copy.
func calculateStatementRU(
	flat *plannercore.FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	metrics *execdetails.RUV2Metrics,
	writes statementRUWriteSnapshot,
	setup statementRUCalculationSetup,
	rootEOF bool,
) (statementRUFinalizedSnapshot, bool) {
	return calculateStatementRUInternal(flat, runtimeStatsColl, metrics, writes, setup, rootEOF, nil, nil)
}

func calculateStatementRUWithOperators(
	flat *plannercore.FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	metrics *execdetails.RUV2Metrics,
	writes statementRUWriteSnapshot,
	setup statementRUCalculationSetup,
	rootEOF bool,
) (statementRUFinalizedSnapshot, *plannercore.ExplainRUResult, bool) {
	operatorRUs := plannercore.NewExplainRUResult(flat)
	finalized, ok := calculateStatementRUInternal(flat, runtimeStatsColl, metrics, writes, setup, rootEOF, operatorRUs, nil)
	if !ok {
		return finalized, nil, false
	}
	operatorRUs.TotalRU = finalized.result.TotalRU
	return finalized, operatorRUs, true
}

// calculateStatementRUInternal shares one forest traversal between formal
// statement-RU reporting and synchronous RU EXPLAIN.
//
// operatorRUs is nil on the formal path: that path constructs no
// ExplainRUResult and skips the per-operator RU projection and writes.
// A non-nil terminalReport is borrowed by the result until synchronous
// publication completes. Callers retaining the result must pass nil.
//
// The recursion still threads the optional output slice and snapshots
// calculator units before each subtree and operator, so ResultOnly's
// zero-allocation contract covers only the EXPLAIN result shapes; it does
// not mean that RU EXPLAIN instrumentation adds zero CPU work to formal
// reporting.
func calculateStatementRUInternal(
	flat *plannercore.FlatPhysicalPlan,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	metrics *execdetails.RUV2Metrics,
	writes statementRUWriteSnapshot,
	setup statementRUCalculationSetup,
	rootEOF bool,
	operatorRUs *plannercore.ExplainRUResult,
	terminalReport *statementRUFullReport,
) (statementRUFinalizedSnapshot, bool) {
	if flat == nil || len(flat.Main) == 0 || flat.Main[0] == nil || flat.Main[0].Origin == nil {
		return statementRUFailed(statementRUOperatorInvalid), false
	}
	var calculator statementRUCalculator
	if !calculator.initForPlan(metrics, setup, rootEOF, terminalReport) {
		return statementRUTerminalFailure(rootEOF), false
	}
	planInfo := classifyStatementRUPlan(flat.Main[0].Origin)
	if planInfo.kind == statementRUPlanWrite || planInfo.kind == statementRUPlanCommit {
		calculator.units.WriteKeys = float64(writes.keys)
		calculator.units.WriteBytes = float64(writes.bytes)
	}

	// The forest consumes only currently visible typed evidence. Response-level
	// total-key-size, complete cop summaries, and per-execution Sort/TopN work
	// are not all available yet, so the finalized calibration
	// remains Incomplete and the result is neither exact nor a mathematical upper
	// or lower bound. Invalid values and malformed tree structure still fail closed.
	if planInfo.kind == statementRUPlanWrite {
		calculator.units.WriteStatement = 1
	}
	mainRootUnits := calculator.units
	mainResult := calculateStatementRUPlan(
		flat.Main,
		0,
		runtimeStatsColl,
		&calculator,
		mainRootUnits,
		statementRUExplainTree(operatorRUs, statementRUForestMain, 0),
	)
	if mainResult.state != statementRUOperatorComplete {
		return statementRUFailed(mainResult.state), false
	}
	// FlattenPhysicalPlan deduplicates definitions by CTE.IDForStorage. Walking
	// each tree once therefore charges one shared producer once; consumers stay
	// in their owning trees and keep their own output-row evidence for parents.
	for treeOrdinal, tree := range flat.CTEs {
		result := calculateStatementRUPlan(
			tree,
			0,
			runtimeStatsColl,
			&calculator,
			ruv2.StmtUnits{},
			statementRUExplainTree(operatorRUs, statementRUForestCTE, treeOrdinal),
		)
		if result.state != statementRUOperatorComplete {
			return statementRUFailed(result.state), false
		}
	}
	for treeOrdinal, tree := range flat.ScalarSubQueries {
		result := calculateStatementRUPlan(
			tree,
			0,
			runtimeStatsColl,
			&calculator,
			ruv2.StmtUnits{},
			statementRUExplainTree(operatorRUs, statementRUForestScalarSubQuery, treeOrdinal),
		)
		if result.state != statementRUOperatorComplete {
			return statementRUFailed(result.state), false
		}
	}
	finalized, ok := calculator.finalizeWithTerminalReport(terminalReport)
	if ok {
		finalized.sqlType = planInfo.sqlType
	}
	return finalized, ok
}

// Initialize in place to avoid copying the per-engine accumulators on the
// result-only path as well as when attaching the terminal report.
func (calculator *statementRUCalculator) initForPlan(
	metrics *execdetails.RUV2Metrics,
	setup statementRUCalculationSetup,
	rootEOF bool,
	terminalReport *statementRUFullReport,
) bool {
	if !rootEOF {
		return false
	}
	*calculator = newStatementRUCalculatorWithReport(setup, terminalReport)
	// Add the statement-wide RUv2 TiKV coprocessor response bytes once.
	// Per-reader accounting would count the same aggregate more than once.
	if metrics != nil && !metrics.Bypass() {
		netBytes := metrics.TiKVCoprocessorResponseBytes()
		if netBytes < 0 {
			return false
		}
		calculator.units.NetBytes = float64(netBytes)
		if calculator.report != nil && netBytes != 0 {
			calculator.report.add(statementRUTiKV, statementRUCopTransport, ruv2.StmtUnits{NetBytes: float64(netBytes)})
		}
	}
	return true
}

type statementRUForestKind uint8

const (
	statementRUForestMain statementRUForestKind = iota
	statementRUForestCTE
	statementRUForestScalarSubQuery
)

func statementRUExplainTree(
	result *plannercore.ExplainRUResult,
	kind statementRUForestKind,
	treeOrdinal int,
) []plannercore.ExplainRUOperatorResult {
	if result == nil {
		return nil
	}
	switch kind {
	case statementRUForestMain:
		return result.Main
	case statementRUForestCTE:
		if treeOrdinal >= 0 && treeOrdinal < len(result.CTEs) {
			return result.CTEs[treeOrdinal]
		}
	case statementRUForestScalarSubQuery:
		if treeOrdinal >= 0 && treeOrdinal < len(result.ScalarSubQueries) {
			return result.ScalarSubQueries[treeOrdinal]
		}
	}
	return nil
}

// calculateStatementRUPlan evaluates one subtree from a canonical
// preorder-serialized tree, visiting children before their parent. ChildrenIdx
// is the only production edge routing. Each parent receives its direct-child
// value result, so later operators can consume child rows without changing the
// traversal framework. FlatPhysicalPlan owns the serialized layout; this
// calculation follows only its explicit child edges.
func calculateStatementRUPlan(
	tree plannercore.FlatPlanTree,
	operatorIndex int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
	rootOwnedUnits ruv2.StmtUnits,
	operatorRUs []plannercore.ExplainRUOperatorResult,
) statementRUOperatorResult {
	if !validateStatementRUFlatTree(tree) {
		return statementRUOperatorResult{state: statementRUOperatorInvalid}
	}
	return calculateStatementRUPlanChildFirst(
		tree,
		operatorIndex,
		runtimeStatsColl,
		calculator,
		len(tree),
		true,
		rootOwnedUnits,
		operatorRUs,
	)
}

// validateStatementRUFlatTree verifies the canonical depth-first shape without
// allocating occurrence state on the ResultOnly path. Every child subtree must
// begin exactly where the preceding subtree ends, so duplicate references,
// backward/cyclic edges, and unreachable entries all fail closed.
func validateStatementRUFlatTree(tree plannercore.FlatPlanTree) bool {
	if len(tree) == 0 {
		return false
	}
	next, ok := validateStatementRUFlatSubtree(tree, 0, len(tree))
	return ok && next == len(tree)
}

func validateStatementRUFlatSubtree(
	tree plannercore.FlatPlanTree,
	operatorIndex int,
	remainingDepth int,
) (int, bool) {
	if operatorIndex < 0 || operatorIndex >= len(tree) || remainingDepth <= 0 {
		return 0, false
	}
	operator := tree[operatorIndex]
	if operator == nil || operator.Origin == nil {
		return 0, false
	}
	next := operatorIndex + 1
	for _, childIndex := range operator.ChildrenIdx {
		if childIndex != next || childIndex <= operatorIndex {
			return 0, false
		}
		var ok bool
		next, ok = validateStatementRUFlatSubtree(tree, childIndex, remainingDepth-1)
		if !ok {
			return 0, false
		}
	}
	return next, true
}

func calculateStatementRUPlanChildFirst(
	tree plannercore.FlatPlanTree,
	operatorIndex int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
	remainingDepth int,
	countOperators bool,
	rootOwnedUnits ruv2.StmtUnits,
	operatorRUs []plannercore.ExplainRUOperatorResult,
) statementRUOperatorResult {
	if operatorIndex < 0 || operatorIndex >= len(tree) || calculator == nil || remainingDepth <= 0 {
		return statementRUOperatorResult{state: statementRUOperatorInvalid}
	}
	operator := tree[operatorIndex]
	if operator == nil || operator.Origin == nil {
		return statementRUOperatorResult{state: statementRUOperatorInvalid}
	}
	var beforeSubtree StatementUnits
	if operatorRUs != nil {
		beforeSubtree = calculator.engineUnits()
	}
	children := make([]statementRUOperatorResult, len(operator.ChildrenIdx))
	childState := statementRUOperatorComplete
	for childOrdinal, childIndex := range operator.ChildrenIdx {
		countChild := countOperators
		if countChild && tree[childIndex].Label == plannercore.ProbeSide {
			countChild = !statementRUUnusedProbe(tree, operator, runtimeStatsColl)
		}
		children[childOrdinal] = calculateStatementRUPlanChildFirst(
			tree,
			childIndex,
			runtimeStatsColl,
			calculator,
			remainingDepth-1,
			countChild,
			rootOwnedUnits,
			operatorRUs,
		)
		childState = mergeStatementRUOperatorState(childState, children[childOrdinal].state)
	}
	if childState != statementRUOperatorComplete {
		return statementRUOperatorResult{state: childState}
	}

	outputRows := int64(0)
	// After successful statement teardown, absent local counters contribute zero.
	// Missing cop summaries likewise contribute no rows to the best-effort value;
	// independently observed descendant work and request scans remain chargeable.
	if runtimeStatsColl != nil {
		if operator.IsRoot {
			snapshot := runtimeStatsColl.GetRootRowsSnapshot(operator.Origin.ID())
			if snapshot.Invalid() {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
			outputRows = snapshot.Rows
		} else if statementRUOperatorRunsAtMPP(operator) {
			snapshot, _ := runtimeStatsColl.GetTiFlashExecutionUnits(operator.Origin.ID())
			if snapshot.Invalid || snapshot.Rows > math.MaxInt64 {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
			outputRows = int64(snapshot.Rows)
		} else {
			snapshot := runtimeStatsColl.GetCopRowsSnapshot(operator.Origin.ID())
			if snapshot.Invalid {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
			outputRows = snapshot.Rows
		}
	}
	if outputRows < 0 {
		return statementRUOperatorResult{state: statementRUOperatorInvalid}
	}

	beforeExpr := calculator.units.ExprUnits
	beforeCPU, beforeHashState := calculator.units.CPUWork, calculator.units.HashStateRows
	beforeJoinOutput, beforeNet, beforeCrossAZ := calculator.units.JoinOutputRows, calculator.units.NetBytes, calculator.units.CrossAZNetBytes
	var beforeOperator ruv2.StmtUnits
	var beforeOperatorEngineUnits StatementUnits
	if calculator.report != nil || operatorRUs != nil {
		beforeOperator = calculator.units
	}
	if operatorRUs != nil {
		beforeOperatorEngineUnits = calculator.engineUnits()
	}

	switch origin := operator.Origin.(type) {
	case *physicalop.Insert, *physicalop.Update, *physicalop.Delete:
		if !operator.IsRoot || runtimeStatsColl == nil {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		work, found := runtimeStatsColl.GetRootWriteCPUWork(operator.Origin.ID())
		if !found {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if !addStatementRUCPUWork(calculator, work) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *plannercore.Simple:
		_, isCommit := origin.Statement.(*ast.CommitStmt)
		if !operator.IsRoot || len(children) != 0 || !isCommit {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *plannercore.Analyze:
		// ANALYZE can issue independent requests for indexes, partitions, and
		// split ranges. Its scan-byte estimate is accumulated once per logical
		// request before their nonlinear scan-detail fields are flattened.
		if !operator.IsRoot || len(operator.ChildrenIdx) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if runtimeStatsColl != nil {
			scanBytes, found := runtimeStatsColl.GetAnalyzeScanBytes(origin.ID())
			if found && !addStatementRUScanBytes(calculator, scanBytes) {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
		}
	case *physicalop.PhysicalTableReader:
		// Count the pushed operators. The Reader owns their request-level scan bytes.
		countOperators = false
		if operator.IsRoot && origin.StoreType == kv.TiFlash && origin.ReadReqType == physicalop.MPP && len(children) == 1 {
			if state := collectStatementRUMPPScanBytes(tree, operator.ChildrenIdx[0], runtimeStatsColl, calculator); state != statementRUOperatorComplete {
				return statementRUOperatorResult{state: state}
			}
			break
		}
		// Scan-byte accounting is performed at Reader boundaries. A TableReader
		// contributes scan evidence from its single TiKV table request exactly once.
		if !operator.IsRoot || origin.StoreType != kv.TiKV || origin.ReadReqType != physicalop.Cop ||
			origin.TablePlan == nil || len(operator.ChildrenIdx) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if state := collectStatementRUReaderScanBytes(
			tree, operator, runtimeStatsColl, calculator, []base.Plan{origin.TablePlan},
		); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.PhysicalIndexReader:
		// Scan-byte accounting is performed at Reader boundaries. An IndexReader
		// contributes scan evidence from its single TiKV index request exactly once.
		if !operator.IsRoot || origin.IndexPlan == nil || len(operator.ChildrenIdx) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if state := collectStatementRUReaderScanBytes(
			tree, operator, runtimeStatsColl, calculator, []base.Plan{origin.IndexPlan},
		); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
		countOperators = false
	case *physicalop.PhysicalIndexLookUpReader:
		// An IndexLookUpReader owns distinct index/build and table/probe requests.
		// Each request-root contribution is collected exactly once at this boundary.
		if !operator.IsRoot || origin.IndexLookUpPushDown ||
			origin.IndexPlan == nil || origin.TablePlan == nil || origin.IndexPlan == origin.TablePlan ||
			len(operator.ChildrenIdx) != 2 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		indexChild := tree[operator.ChildrenIdx[0]]
		tableChild := tree[operator.ChildrenIdx[1]]
		if indexChild == nil || tableChild == nil ||
			indexChild.Label != plannercore.BuildSide || indexChild.IsINLProbeChild ||
			tableChild.Label != plannercore.ProbeSide || !tableChild.IsINLProbeChild {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if state := collectStatementRUReaderScanBytes(
			tree,
			operator,
			runtimeStatsColl,
			calculator,
			[]base.Plan{origin.IndexPlan, origin.TablePlan},
		); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
		// The build and probe plans own their respective operator charges.
		countOperators = false
	case *physicalop.PhysicalIndexMergeReader:
		// Before statement-level charges, IndexMerge subtree RU is:
		// sum(child subtree RU) plus the weighted sum of partial and table
		// scan bytes.
		// Each request uses TotalKeysSize, falling back to ProcessedKeysSize /
		// ProcessedKeys * TotalKeys when total bytes are unavailable. Missing
		// evidence contributes zero. Child RU covers pushed operators such as Selection.
		// TiDB handle union/intersection has no separate charge in this model.
		// Network and frontend RU are added once at the statement root.
		if !operator.IsRoot || origin.TablePlan == nil {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		requestRoots := make([]base.Plan, 0, len(origin.PartialPlansRaw)+1)
		for _, partial := range origin.PartialPlansRaw {
			requestRoots = append(requestRoots, partial)
		}
		requestRoots = append(requestRoots, origin.TablePlan)
		if state := collectStatementRUReaderScanBytes(
			tree, operator, runtimeStatsColl, calculator, requestRoots,
		); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.PointGetPlan, *physicalop.BatchPointGetPlan:
		// Point Get and Batch Point Get are root-only operators. Their client-go
		// snapshot stats own both storage scan evidence and logical response
		// payload, so collect both once at the plan occurrence.
		if !operator.IsRoot || len(operator.ChildrenIdx) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		// DML lookup leaves do not yet own reliable point-response evidence.
		// Keep their occurrence count without attributing remote read work here.
		if calculator.units.WriteStatement != 0 {
			break
		}
		if state := collectStatementRUPointLookupEvidence(
			operator.Origin.ID(), runtimeStatsColl, calculator,
		); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.CTEDefinition:
		// A CTEDefinition is the zero-self-RU ownership wrapper for one shared
		// materialization. FlattenPhysicalPlan emits it once per IDForStorage;
		// seed and recursive descendants already carry runtime evidence merged
		// across actual rounds and must not be multiplied by consumer count or a
		// separately inferred recursion count. Until direct phase/opportunity
		// evidence exists, an intentionally skipped phase and missing evidence
		// can both appear as zero; only a zero caused by missing evidence may
		// undercount actual work. Forest calibration is therefore Incomplete and
		// the result is not a mathematical bound.
		if !operator.IsRoot || len(children) < 1 || len(children) > 2 ||
			tree[operator.ChildrenIdx[0]].Label != plannercore.SeedPart ||
			(len(children) == 2 && tree[operator.ChildrenIdx[1]].Label != plannercore.RecursivePart) {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalCTE:
		// The consumer owns no producer work. Its observed rows remain the
		// occurrence output consumed by a parent Selection/Join/Aggregation.
		if !operator.IsRoot || len(children) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalCTETable:
		// A recursive CTE-table read is an orchestration leaf with zero modeled
		// self RU; its actual output rows still feed the recursive parent tree.
		if !operator.IsRoot || len(children) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *plannercore.ScalarSubqueryEvalCtx:
		// ScalarSubqueryEvalCtx only owns the independent-tree boundary. The
		// physical child was executed during optimization and owns all modeled
		// work; it does not need another main-record-set EOF.
		if !operator.IsRoot || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalProjection:
		// Expression counts scale linearly with input rows across repeated executions.
		if !statementRUOperatorRunsAtSupportedSite(operator) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		work := statementRUExprWork{evaluateDeferred: operator.IsRoot}
		if !work.addExprs(origin.Exprs, true) || !addStatementRUExprWork(calculator, work, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalUnionScan:
		// UnionScan overlays transaction-local rows on one child stream. The
		// current model charges one unit of CPU work per typed child output row.
		// The formula is linear across repeated shared-ID executions.
		if !operator.IsRoot {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		if !addStatementRUCPUWork(calculator, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalMaxOneRow:
		// MaxOneRow examines the direct child's actual output. It must not use
		// the NULL row synthesized for an empty scalar subquery as input work.
		if !operator.IsRoot || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if !addStatementRUCPUWork(calculator, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalMemTable:
		// Memory-table access has no modeled self units. Its observed output
		// still supplies input rows to parent operators.
		if !operator.IsRoot || len(children) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalLock:
		// Lock has no modeled self units; the child retains its read work.
		if !operator.IsRoot || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalTableDual:
		// TableDual has zero modeled self RU. Runtime evidence, rather than the
		// optimizer estimate, distinguishes its actual zero/one output for a
		// parent operator.
		if !operator.IsRoot || len(children) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalUnionAll:
		// UnionAll is a zero-self-RU orchestration wrapper; each executed child
		// subtree contributes independently.
		if !operator.IsRoot || len(children) == 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalApply:
		// Apply is a zero-self-RU orchestration wrapper in this model. Child
		// runtime rows accumulate repeated inner work, but the current evidence
		// cannot distinguish cache/filter skips from missing attempts and cannot
		// reconstruct repeated nonlinear Sort/TopN work. The best-effort result
		// therefore may undercount, remains Incomplete, and must not be treated as
		// exact or as a mathematical bound.
		if !operator.IsRoot || len(children) != 2 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalShuffle:
		if !operator.IsRoot || (origin.SplitterType != physicalop.PartitionHashSplitterType &&
			origin.SplitterType != physicalop.PartitionRangeSplitterType) {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if state := collectStatementRUShuffleUnits(origin, runtimeStatsColl, calculator); state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.PhysicalShuffleReceiverStub:
		// A receiver is a zero-self exchange wrapper. Its explicit flat child is
		// the original data source; worker clones share the root row statistic.
		if !operator.IsRoot {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalSequence:
		// Sequence orders CTE orchestration and the main query but owns no modeled
		// self RU. Its explicit children remain responsible for their own work.
		if !operator.IsRoot || len(children) == 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	case *physicalop.PhysicalSelection:
		// CPU work for Selection is defined as the child output-row count
		// multiplied by per-row expression work.
		// Count all condition trees even when evaluation can short-circuit.
		if !statementRUOperatorRunsAtSupportedSite(operator) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		work := statementRUExprWork{evaluateDeferred: operator.IsRoot}
		if !work.addExprs(origin.Conditions, true) || !addStatementRUExprWork(calculator, work, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalWindow:
		// Charge window functions and their arguments, partition/order keys and
		// frame-bound calculations per input row. The child Sort owns sorting work.
		if !operator.IsRoot && !statementRUOperatorRunsAtMPP(operator) {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		work := statementRUExprWork{evaluateDeferred: operator.IsRoot}
		if !work.addWindow(origin) || !addStatementRUExprWork(calculator, work, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalSort:
		// For n > 0, CPU work for Sort is defined as n * log2(max(n, 2)), where n
		// is the child output-row count. Root and MPP Sort are supported. When one
		// occurrence is reopened by recursive CTE or Apply, current row evidence
		// merges the executions before this nonlinear formula; superadditivity can
		// overestimate their separately accumulated work until lifecycle-ready
		// ordering evidence is available.
		if (!operator.IsRoot && !statementRUOperatorRunsAtMPP(operator)) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		statementRUAssertOrderingMaterialized(origin.ByItems)
		if !addStatementRUCPUWork(calculator, statementRUSortWork(children[0].outputRows, uint64(children[0].outputRows))) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalTopN:
		// For n > 0 and k > 0, CPU work for TopN is defined as
		// n * log2(max(min(n, k), 2)). Root k is Offset + Count; for pushed TopN,
		// the planner has already folded Offset into Count. Repeated executions
		// are currently merged before this nonlinear formula and can overestimate
		// the sum of per-lifecycle work.
		if !statementRUOperatorRunsAtSupportedSite(operator) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		var retainedRows uint64
		if operator.IsRoot {
			if origin.Count == 0 {
				retainedRows = 0
			} else {
				if origin.Offset > math.MaxUint64-origin.Count {
					return statementRUOperatorResult{state: statementRUOperatorInvalid}
				}
				retainedRows = origin.Offset + origin.Count
			}
		} else {
			if origin.Offset != 0 {
				return statementRUOperatorResult{state: statementRUOperatorUnsupported}
			}
			retainedRows = origin.Count
		}
		if !operator.IsRoot && operator.StoreType == kv.TiKV {
			// Cop TopN can evaluate ordering expressions directly on each input row.
			var work statementRUExprWork
			if !work.addOrderBy(origin.ByItems) || !addStatementRUExprWork(calculator, work, float64(children[0].outputRows)) {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
		} else {
			statementRUAssertOrderingMaterialized(origin.ByItems)
		}
		if !addStatementRUCPUWork(calculator, statementRUSortWork(children[0].outputRows, retainedRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalLimit:
		// CPU work for Limit is defined as its child output-row count.
		// MPP uses the reported child work, not min(child rows, Count): tasks may
		// have produced additional rows before the limit stops consumption.
		if !statementRUOperatorRunsAtSupportedSite(operator) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if !addStatementRUCPUWork(calculator, float64(children[0].outputRows)) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
	case *physicalop.PhysicalHashJoin, *physicalop.PhysicalMergeJoin,
		*physicalop.PhysicalIndexJoin, *physicalop.PhysicalIndexHashJoin,
		*physicalop.PhysicalIndexMergeJoin:
		state := collectStatementRUJoinUnits(
			operator, children, runtimeStatsColl, calculator,
		)
		if state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.PhysicalHashAgg, *physicalop.PhysicalStreamAgg:
		state := collectStatementRUAggregationUnits(
			operator, children, outputRows, runtimeStatsColl, calculator,
		)
		if state != statementRUOperatorComplete {
			return statementRUOperatorResult{state: state}
		}
	case *physicalop.PhysicalExchangeSender, *physicalop.PhysicalExchangeReceiver:
		// Neither exchange adds CPUWork. Sender adds its reported send bytes;
		// Receiver adds no network bytes, since the sending occurrence owns them.
		// Receiver's own reported rows still feed its parent's CPU formula (e.g.
		// after broadcast); the sender's source row count is not substituted.
		if !statementRUOperatorRunsAtMPP(operator) || len(children) != 1 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if _, sender := origin.(*physicalop.PhysicalExchangeSender); sender {
			if !collectStatementRUMPPNetwork(operator.Origin.ID(), runtimeStatsColl, calculator) {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
		}
	case *physicalop.PhysicalTableScan, *physicalop.PhysicalIndexScan:
		if statementRUOperatorRunsAtMPP(operator) {
			// An ordinary MPP TableScan adds no CPUWork. Remote-read send bytes
			// belong here, but UserReadBytes are collected at the owning Reader.
			// Its output rows remain the input evidence for a parent operator.
			scan, ok := origin.(*physicalop.PhysicalTableScan)
			if !ok || len(children) != 0 || len(scan.UsedColumnarIndexes) != 0 {
				return statementRUOperatorResult{state: statementRUOperatorUnsupported}
			}
			if !collectStatementRUMPPNetwork(scan.ID(), runtimeStatsColl, calculator) {
				return statementRUOperatorResult{state: statementRUOperatorInvalid}
			}
			break
		}
		// TableScan and IndexScan do not contribute units directly. Their scan
		// evidence is accounted for by the owning Reader boundary.
		if operator.IsRoot || len(operator.ChildrenIdx) != 0 {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
		if operator.StoreType != kv.TiKV || operator.ReqType != physicalop.Cop {
			return statementRUOperatorResult{state: statementRUOperatorUnsupported}
		}
	default:
		// Operators not listed above are outside the
		// supported statement-RU model and therefore fail closed.
		return statementRUOperatorResult{state: statementRUOperatorUnsupported}
	}

	engine := statementRUTiDB
	if statementRUOperatorRunsAtMPP(operator) {
		engine = statementRUTiFlash
	} else if !operator.IsRoot {
		engine = statementRUTiKV
	}
	compute := &calculator.compute[engine]
	compute.ExprLike += calculator.units.ExprLike - beforeExpr.ExprLike
	compute.ExprJSON += calculator.units.ExprJSON - beforeExpr.ExprJSON
	compute.ExprRegexp += calculator.units.ExprRegexp - beforeExpr.ExprRegexp
	compute.ExprHash += calculator.units.ExprHash - beforeExpr.ExprHash
	compute.cpuWork += calculator.units.CPUWork - beforeCPU
	compute.hashStateRows += calculator.units.HashStateRows - beforeHashState
	if countOperators {
		calculator.units.OperatorNum++
		compute.operatorNum++
	}
	compute.joinOutputRows += calculator.units.JoinOutputRows - beforeJoinOutput
	compute.netBytes += calculator.units.NetBytes - beforeNet
	compute.crossAZNetBytes += calculator.units.CrossAZNetBytes - beforeCrossAZ
	var selfUnits ruv2.StmtUnits
	if calculator.report != nil || operatorRUs != nil {
		selfUnits = calculator.units.Sub(beforeOperator)
	}
	if calculator.report != nil {
		reportUnits := selfUnits
		if reader, ok := operator.Origin.(*physicalop.PhysicalTableReader); ok && reader.StoreType == kv.TiFlash {
			calculator.report.add(statementRUTiFlash, statementRUReader, ruv2.StmtUnits{ScanBytes: reportUnits.ScanBytes})
			reportUnits.ScanBytes = 0
		}
		calculator.report.addOperator(engine, statementRUOperatorForPlan(operator.Origin), reportUnits)
	}
	if operatorRUs != nil {
		if len(operatorRUs) != len(tree) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		formula := StatementRUFormulaCalculator
		if formula == nil {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		engineUnits := calculator.engineUnits()
		selfEngineUnits := engineUnits.Sub(beforeOperatorEngineUnits)
		cumEngineUnits := engineUnits.Sub(beforeSubtree)
		if operatorIndex == 0 {
			rootEngineUnits := (statementRUCalculator{units: rootOwnedUnits}).engineUnits()
			selfEngineUnits = selfEngineUnits.Add(rootEngineUnits)
			cumEngineUnits = cumEngineUnits.Add(rootEngineUnits)
		}
		_, _, _, selfRU, err := formula.Calculate(selfEngineUnits)
		if err != nil || selfRU < 0 || math.IsNaN(selfRU) || math.IsInf(selfRU, 0) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		_, _, _, cumRU, err := formula.Calculate(cumEngineUnits)
		if err != nil || cumRU < 0 || math.IsNaN(cumRU) || math.IsInf(cumRU, 0) {
			return statementRUOperatorResult{state: statementRUOperatorInvalid}
		}
		operatorRUs[operatorIndex].SelfRU = selfRU
		operatorRUs[operatorIndex].CumRU = cumRU
	}

	return statementRUOperatorResult{
		state:      statementRUOperatorComplete,
		outputRows: outputRows,
	}
}

// collectStatementRUJoinUnits charges one supported root Join or MPP HashJoin using
// these formulas:
//
//	CPUWork = (left child rows + right child rows) * input expression count + max(outer rows, range builds) * range argument work + joined rows * other condition count
//	JoinOutputRows = candidate pairs processed before other conditions
//	HashStateRows = constructed HashJoin lookup-state rows
//
// statementRUJoinContractForPlan defines the expression count for each Join
// subtype. Root joins use worker counters; MPP joins use TiFlash's joined_rows,
// summed across received summaries. Both exclude null-extension rows and pairs
// skipped by semi-join short circuit. Missing evidence contributes zero without
// discarding other reported work. MPP input rows include ExchangeReceiver rows;
// hash state comes from TiFlash hash-table stats, independently of joined_rows.
// TiKV Cop and FullOuter joins remain unsupported.
func collectStatementRUJoinUnits(
	operator *plannercore.FlatOperator,
	children []statementRUOperatorResult,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
) statementRUOperatorState {
	delta := statementRUCalculator{}
	if !operator.IsRoot && !statementRUOperatorRunsAtMPP(operator) {
		return statementRUOperatorUnsupported
	}
	if statementRUOperatorRunsAtMPP(operator) {
		if _, ok := operator.Origin.(*physicalop.PhysicalHashJoin); !ok {
			return statementRUOperatorUnsupported
		}
	}
	contract, ok := statementRUJoinContractForPlan(operator.Origin)
	if !ok {
		return statementRUOperatorUnsupported
	}
	var joinedRows float64
	if runtimeStatsColl != nil {
		if operator.IsRoot {
			rows, _ := runtimeStatsColl.GetRootJoinedRows(operator.Origin.ID())
			joinedRows = float64(rows)
		} else {
			units, _ := runtimeStatsColl.GetTiFlashExecutionUnits(operator.Origin.ID())
			if units.Invalid {
				return statementRUOperatorInvalid
			}
			joinedRows = float64(units.JoinedRows)
		}
	}
	inputRows := float64(children[0].outputRows) + float64(children[1].outputRows)
	input := statementRUExprWork{base: float64(contract.keySlots), evaluateDeferred: operator.IsRoot}
	if filters := contract.compareFilters; filters != nil {
		input.base += float64(len(filters.OpType))
		// Keep the outer-row estimate even when lookup keys were deduplicated,
		// but account for repeated range builds across partitions.
		rangeRows := runtimeStatsColl.GetIndexJoinRangeRows(operator.Origin.ID())
		if rangeRows < 0 {
			return statementRUOperatorInvalid
		}
		// The outer (build) side comes first unless the flat plan says otherwise.
		outer := 0
		if operator.NeedReverseDriverSide {
			outer = 1
		}
		rangeWork := statementRUExprWork{evaluateDeferred: true}
		if !rangeWork.addExprs(filters.RangeArgs(), false) ||
			!addStatementRUExprWork(&delta, rangeWork, float64(max(rangeRows, children[outer].outputRows))) {
			return statementRUOperatorInvalid
		}
	}
	other := statementRUExprWork{evaluateDeferred: operator.IsRoot}
	if !input.addExprs(contract.left, true) || !input.addExprs(contract.right, true) || !other.addExprs(contract.other, true) ||
		!addStatementRUExprWork(&delta, input, inputRows) || !addStatementRUExprWork(&delta, other, joinedRows) ||
		!addStatementRUJoinOutputRows(&delta, joinedRows) {
		return statementRUOperatorInvalid
	}
	if contract.hashState {
		if state := collectStatementRUOperatorHashStateRows(operator, runtimeStatsColl, &delta); state != statementRUOperatorComplete {
			return state
		}
	}
	if !mergeStatementRUUnitDelta(calculator, delta.units) {
		return statementRUOperatorInvalid
	}
	return statementRUOperatorComplete
}

type statementRUJoinContract struct {
	keySlots           int
	compareFilters     *physicalop.ColWithCmpFuncManager
	left, right, other expression.CNFExprs
	hashState          bool
}

// statementRUJoinContractForPlan is the single support matrix for root Join and MPP HashJoin
// accounting. Its input expression count formulas exclude OtherConditions:
//
//	HashJoin       = EqualConditions + NAEqualConditions + LeftConditions + RightConditions
//	MergeJoin      = CompareFuncs + LeftConditions + RightConditions
//	IndexJoin      = OuterJoinKeys + LeftConditions + RightConditions + CompareFilters.OpType
//	IndexHashJoin  = OuterHashKeys + LeftConditions + RightConditions + CompareFilters.OpType
//	IndexMergeJoin = CompareFuncs + OuterCompareFuncs + LeftConditions + RightConditions + CompareFilters.OpType
func statementRUJoinContractForPlan(plan base.Plan) (statementRUJoinContract, bool) {
	contract := statementRUJoinContract{}
	var joinType base.JoinType
	switch join := plan.(type) {
	case *physicalop.PhysicalHashJoin:
		contract.left, contract.right, contract.other = join.LeftConditions, join.RightConditions, join.OtherConditions
		joinType = join.JoinType
		contract.hashState = true
		contract.keySlots = len(join.EqualConditions) + len(join.NAEqualConditions)
	case *physicalop.PhysicalMergeJoin:
		contract.left, contract.right, contract.other = join.LeftConditions, join.RightConditions, join.OtherConditions
		joinType = join.JoinType
		contract.keySlots = len(join.CompareFuncs)
	case *physicalop.PhysicalIndexJoin:
		contract.left, contract.right, contract.other = join.LeftConditions, join.RightConditions, join.OtherConditions
		joinType = join.JoinType
		contract.keySlots = len(join.OuterJoinKeys)
		contract.compareFilters = join.CompareFilters
	case *physicalop.PhysicalIndexHashJoin:
		contract.left, contract.right, contract.other = join.LeftConditions, join.RightConditions, join.OtherConditions
		joinType = join.JoinType
		contract.keySlots = len(join.OuterHashKeys)
		contract.compareFilters = join.CompareFilters
	case *physicalop.PhysicalIndexMergeJoin:
		contract.left, contract.right, contract.other = join.LeftConditions, join.RightConditions, join.OtherConditions
		joinType = join.JoinType
		contract.keySlots = len(join.CompareFuncs) + len(join.OuterCompareFuncs)
		contract.compareFilters = join.CompareFilters
	default:
		return statementRUJoinContract{}, false
	}
	return contract, joinType != base.FullOuterJoin
}

// collectStatementRUAggregationUnits charges one supported root, TiKV cop, or MPP
// Aggregation occurrence using these formulas:
//
//	CPUWork = child rows * group and aggregate expression work
//	HashStateRows = constructed root HashAgg group-map rows, or observed TiKV HashAgg output rows
//	HashStateRows = reported TiFlash hash-table sizes for MPP HashAgg
//
// A response with a missing summary contributes no rows while other valid
// responses remain chargeable. StreamAgg has no hash state. Missing summaries
// do not prevent calculation. MPP hash state comes from TiFlash hash-table stats.
// Each MPP partial/final aggregation occurrence is charged separately using its
// own child rows and expression slots; group-map sizes are not replaced by the
// number of final result groups or multiplied by the number of tasks.
func collectStatementRUAggregationUnits(
	operator *plannercore.FlatOperator,
	children []statementRUOperatorResult,
	outputRows int64,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
) statementRUOperatorState {
	delta := statementRUCalculator{}
	if !statementRUOperatorRunsAtSupportedSite(operator) {
		return statementRUOperatorUnsupported
	}
	var baseAgg *physicalop.BasePhysicalAgg
	hashAgg := false
	switch agg := operator.Origin.(type) {
	case *physicalop.PhysicalHashAgg:
		hashAgg = true
		baseAgg = &agg.BasePhysicalAgg
	case *physicalop.PhysicalStreamAgg:
		baseAgg = &agg.BasePhysicalAgg
	default:
		return statementRUOperatorUnsupported
	}
	work := statementRUExprWork{evaluateDeferred: operator.IsRoot}
	if !work.addAgg(baseAgg) || !addStatementRUExprWork(&delta, work, float64(children[0].outputRows)) {
		return statementRUOperatorInvalid
	}
	if !hashAgg {
		if !mergeStatementRUUnitDelta(calculator, delta.units) {
			return statementRUOperatorInvalid
		}
		return statementRUOperatorComplete
	}
	if operator.IsRoot || statementRUOperatorRunsAtMPP(operator) {
		if state := collectStatementRUOperatorHashStateRows(operator, runtimeStatsColl, &delta); state != statementRUOperatorComplete {
			return state
		}
		if !mergeStatementRUUnitDelta(calculator, delta.units) {
			return statementRUOperatorInvalid
		}
		return statementRUOperatorComplete
	}
	// Each valid TiKV HashAgg execution summary reports the group states produced
	// by that response. Missing response summaries are marked by execdetails and
	// skipped; outputRows contains only the observed summaries.
	if !addStatementRUHashStateRows(&delta, float64(outputRows)) {
		return statementRUOperatorInvalid
	}
	if !mergeStatementRUUnitDelta(calculator, delta.units) {
		return statementRUOperatorInvalid
	}
	return statementRUOperatorComplete
}

// collectStatementRUHashStateRows retains all published construction work,
// including partial state from children stopped by a successful parent.
func collectStatementRUHashStateRows(
	planID int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
) statementRUOperatorState {
	if runtimeStatsColl == nil {
		return statementRUOperatorComplete
	}
	snapshot, _ := runtimeStatsColl.GetRootHashStateRowsSnapshot(planID)
	if snapshot.Invalid() || !addStatementRUHashStateRows(calculator, float64(snapshot.Rows)) {
		return statementRUOperatorInvalid
	}
	return statementRUOperatorComplete
}

// collectStatementRUShuffleUnits computes CPUWork = sum_i(n_i * (k_i + 1)),
// where n_i is DataSources[i]'s output-row count and k_i is
// the expression work of ByItemArrays[i]. The +1 accounts for partitioning each row.
// Worker clones share row statistics, so concurrency is not another multiplier.
func collectStatementRUShuffleUnits(
	shuffle *physicalop.PhysicalShuffle,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
) statementRUOperatorState {
	if runtimeStatsColl == nil {
		return statementRUOperatorComplete
	}
	for sourceOrdinal, dataSource := range shuffle.DataSources {
		rows := runtimeStatsColl.GetRootRowsSnapshot(dataSource.ID())
		if rows.Invalid() {
			return statementRUOperatorInvalid
		}
		work := statementRUExprWork{base: 1, evaluateDeferred: true}
		if !work.addExprs(shuffle.ByItemArrays[sourceOrdinal], true) || !addStatementRUExprWork(calculator, work, float64(rows.Rows)) {
			return statementRUOperatorInvalid
		}
	}
	return statementRUOperatorComplete
}

func mergeStatementRUOperatorState(left, right statementRUOperatorState) statementRUOperatorState {
	if left == statementRUOperatorInvalid || right == statementRUOperatorInvalid {
		return statementRUOperatorInvalid
	}
	if left != statementRUOperatorComplete || right != statementRUOperatorComplete {
		return statementRUOperatorUnsupported
	}
	return statementRUOperatorComplete
}

func statementRUOperatorRunsAtSupportedSite(operator *plannercore.FlatOperator) bool {
	return operator.IsRoot || statementRUOperatorRunsAtMPP(operator) || (operator.StoreType == kv.TiKV && operator.ReqType == physicalop.Cop)
}

// Only the parent can tell that a probe subtree was never started. Missing
// execution stats and a probe that actually ran but returned no rows both keep its charge.
func statementRUUnusedProbe(tree plannercore.FlatPlanTree, parent *plannercore.FlatOperator, stats *execdetails.RuntimeStatsColl) bool {
	if stats == nil {
		return false
	}
	switch plan := parent.Origin.(type) {
	case *physicalop.PhysicalIndexJoin, *physicalop.PhysicalIndexHashJoin, *physicalop.PhysicalIndexMergeJoin:
		// These joins create inner tasks from batches of outer rows. Labels
		// identify the outer child in both physical and build-first display order.
		for _, i := range parent.ChildrenIdx {
			if outer := tree[i]; outer.Label == plannercore.BuildSide && outer.IsRoot {
				rows := stats.GetRootRowsSnapshot(outer.Origin.ID())
				return rows.Observed() && rows.Rows == 0
			}
		}
	case *physicalop.PhysicalIndexMergeReader:
		tasks, found := statementRUTableTaskCount(stats, plan.ID())
		return found && tasks == 0
	case *physicalop.PhysicalIndexLookUpReader:
		if tasks, found := statementRUTableTaskCount(stats, plan.ID()); found {
			return tasks == 0
		}
		if plan.IndexPlan == nil || plan.TablePlan == nil {
			return false
		}
		build := stats.GetCopRowsSnapshot(plan.IndexPlan.ID())
		if !build.Complete() || build.Rows != 0 {
			return false
		}
		// A recorded probe response is direct evidence of execution, including an empty scan.
		_, probeObserved := stats.GetCopScanDetail(plan.TablePlan.ID())
		return !probeObserved && stats.GetCopRowsSnapshot(plan.TablePlan.ID()).ExpectedSummaries == 0
	}
	return false
}

func statementRUTableTaskCount(stats *execdetails.RuntimeStatsColl, readerID int) (int64, bool) {
	if root, ok := stats.GetRootStatsIfExists(readerID); ok {
		_, groups := root.MergeStats()
		for _, group := range groups {
			switch tasks := group.(type) {
			case *IndexLookUpRunTimeStats:
				return tasks.TableTaskNum, true
			case *IndexMergeRuntimeStat:
				return tasks.TableTaskNum, true
			}
		}
	}
	return 0, false
}

func collectStatementRUReaderScanBytes(
	tree plannercore.FlatPlanTree,
	operator *plannercore.FlatOperator,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
	requestRoots []base.Plan,
) statementRUOperatorState {
	// Backend total bytes are additive across responses. When unavailable, the
	// legacy ratio is still applied to merged counters and remains an estimate.
	// Response coverage is not proven, so calibration remains Incomplete.
	if len(operator.ChildrenIdx) != len(requestRoots) {
		return statementRUOperatorUnsupported
	}
	for branchOrdinal, requestRoot := range requestRoots {
		childIndex := operator.ChildrenIdx[branchOrdinal]
		if childIndex < 0 || childIndex >= len(tree) || tree[childIndex] == nil {
			return statementRUOperatorInvalid
		}
		child := tree[childIndex]
		if child.Origin != requestRoot || child.IsRoot ||
			child.StoreType != kv.TiKV || child.ReqType != physicalop.Cop {
			return statementRUOperatorUnsupported
		}
		if runtimeStatsColl == nil {
			continue
		}
		detail, found := runtimeStatsColl.GetCopScanDetail(requestRoot.ID())
		if !found {
			continue
		}
		scanEvidence := classifyStatementRUScanEvidence(
			detail.TotalKeys,
			detail.ProcessedKeys,
			detail.ProcessedKeysSize,
			detail.TotalKeysSize,
		)
		switch scanEvidence.state {
		case statementRUScanEvidenceUnavailable:
			continue
		case statementRUScanEvidenceValid:
			if !addStatementRUScanBytes(calculator, scanEvidence.scanBytes) {
				return statementRUOperatorInvalid
			}
		default:
			return statementRUOperatorInvalid
		}
	}
	return statementRUOperatorComplete
}

func collectStatementRUPointLookupEvidence(
	planID int,
	runtimeStatsColl *execdetails.RuntimeStatsColl,
	calculator *statementRUCalculator,
) statementRUOperatorState {
	if runtimeStatsColl == nil {
		return statementRUOperatorComplete
	}
	rootStats, exists := runtimeStatsColl.GetRootStatsIfExists(planID)
	if !exists || rootStats == nil {
		return statementRUOperatorComplete
	}

	_, groups := rootStats.MergeStats()
	var aggregate clientutil.PointResponseStats
	for _, group := range groups {
		stats, ok := statementRUPointResponseStatsSnapshot(group)
		if !ok {
			continue
		}
		if !mergeStatementRUPointResponseStats(&aggregate, stats) {
			return statementRUOperatorInvalid
		}
	}
	// No provider (an unexecuted point lookup) or a valid zero-value snapshot
	// (for example a transaction-buffer hit) contributes zero remote work.
	if !aggregate.PayloadComplete() {
		if aggregate.PayloadBytes != 0 ||
			aggregate.ScanDetail.TotalKeys != 0 || aggregate.ScanDetail.ProcessedKeys != 0 ||
			aggregate.ScanDetail.ProcessedKeysSize != 0 || aggregate.ScanDetail.TotalKeysSize != 0 {
			return statementRUOperatorInvalid
		}
		return statementRUOperatorComplete
	}
	if !aggregate.ScanDetailComplete() {
		return statementRUOperatorUnsupported
	}

	scanEvidence := classifyStatementRUScanEvidence(
		aggregate.ScanDetail.TotalKeys,
		aggregate.ScanDetail.ProcessedKeys,
		aggregate.ScanDetail.ProcessedKeysSize,
		aggregate.ScanDetail.TotalKeysSize,
	)
	switch scanEvidence.state {
	case statementRUScanEvidenceValid:
		if !addStatementRUScanBytes(calculator, scanEvidence.scanBytes) {
			return statementRUOperatorInvalid
		}
	case statementRUScanEvidenceUnavailable:
		// Complete response coverage does not give protobuf scalar fields
		// presence bits. Keep the best-effort value and add no scan bytes.
	default:
		return statementRUOperatorInvalid
	}
	calculator.units.NetBytes += float64(aggregate.PayloadBytes)
	return statementRUOperatorComplete
}

func statementRUPointResponseStatsSnapshot(
	group execdetails.RuntimeStats,
) (clientutil.PointResponseStats, bool) {
	provider, ok := group.(statementRUPointResponseStatsProvider)
	if !ok {
		return clientutil.PointResponseStats{}, false
	}
	// The promoted getter handles a nil embedded snapshot, but accessing it
	// through a nil outer wrapper would panic before reaching client-go.
	if runtimeStats, concrete := group.(*runtimeStatsWithSnapshot); concrete && runtimeStats == nil {
		invalid := clientutil.PointResponseStats{}
		invalid.Invalidate()
		return invalid, true
	}
	return provider.GetPointResponseStats(), true
}

func mergeStatementRUPointResponseStats(
	aggregate *clientutil.PointResponseStats,
	stats clientutil.PointResponseStats,
) bool {
	if !stats.IsValid() || stats.ScanDetail.TotalKeys < 0 ||
		stats.ScanDetail.ProcessedKeys < 0 || stats.ScanDetail.ProcessedKeysSize < 0 || stats.ScanDetail.TotalKeysSize < 0 {
		return false
	}
	aggregate.Merge(stats)
	return true
}

func statementRUSortWork(inputRows int64, retainedRows uint64) float64 {
	if inputRows <= 0 || retainedRows == 0 {
		return 0
	}
	rowsToRetain := math.Min(float64(inputRows), float64(retainedRows))
	return float64(inputRows) * math.Log2(math.Max(rowsToRetain, 2))
}

// statementRUAssertOrderingMaterialized checks a planner invariant in intest
// builds without making it another production RU eligibility condition.
func statementRUAssertOrderingMaterialized(byItems []*plannercoreutil.ByItems) {
	intest.AssertFunc(func() bool {
		for _, item := range byItems {
			if item == nil || item.Expr == nil {
				return false
			}
			if _, scalar := item.Expr.(*expression.ScalarFunction); scalar {
				return false
			}
		}
		return true
	}, "statement RU expects Sort/TopN ordering expressions to be materialized")
}

func addStatementRUExprWork(calculator *statementRUCalculator, work statementRUExprWork, rows float64) bool {
	calculator.units.ExprLike += rows * work.ExprLike
	calculator.units.ExprJSON += rows * work.ExprJSON
	calculator.units.ExprRegexp += rows * work.ExprRegexp
	calculator.units.ExprHash += rows * work.ExprHash
	return addStatementRUCPUWork(calculator, rows*work.base)
}

func addStatementRUCPUWork(calculator *statementRUCalculator, work float64) bool {
	if calculator == nil || work < 0 || math.IsNaN(work) || math.IsInf(work, 0) {
		return false
	}
	calculator.units.CPUWork += work
	return !math.IsInf(calculator.units.CPUWork, 0)
}

func addStatementRUScanBytes(calculator *statementRUCalculator, scanBytes float64) bool {
	if calculator == nil || scanBytes < 0 || math.IsNaN(scanBytes) || math.IsInf(scanBytes, 0) {
		return false
	}
	calculator.units.ScanBytes += scanBytes
	return !math.IsInf(calculator.units.ScanBytes, 0)
}

func addStatementRUHashStateRows(calculator *statementRUCalculator, rows float64) bool {
	if calculator == nil || rows < 0 || math.IsNaN(rows) || math.IsInf(rows, 0) {
		return false
	}
	calculator.units.HashStateRows += rows
	return !math.IsInf(calculator.units.HashStateRows, 0)
}

func addStatementRUJoinOutputRows(calculator *statementRUCalculator, rows float64) bool {
	if calculator == nil || rows < 0 || math.IsNaN(rows) || math.IsInf(rows, 0) {
		return false
	}
	calculator.units.JoinOutputRows += rows
	return !math.IsInf(calculator.units.JoinOutputRows, 0)
}

// mergeStatementRUUnitDelta commits one fully validated operator occurrence.
// Mutating a copy prevents a later field overflow from retaining a partial
// occurrence in the statement-local calculator.
func mergeStatementRUUnitDelta(calculator *statementRUCalculator, delta ruv2.StmtUnits) bool {
	if calculator == nil {
		return false
	}
	merged := calculator.units.Add(delta)
	if !delta.Valid() || !merged.Valid() {
		return false
	}
	calculator.units = merged
	return true
}

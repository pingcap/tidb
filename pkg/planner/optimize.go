// Copyright 2018 PingCAP, Inc.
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

package planner

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/indexadvisor"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table/temptable"
	"github.com/pingcap/tidb/pkg/types"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/topsql"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"go.uber.org/zap"
)

const nonPreparedPlanCacheHintOnlyNoHintReason = "plan cache strategy is hint_only and use_plan_cache hint is absent"

func containUsePlanCacheHintInSQLOrBinding(sctx sessionctx.Context, stmt ast.StmtNode) bool {
	if hint.ContainTableHintInStmtNode(stmt, hint.HintUsePlanCache) {
		return true
	}
	binding, matched, _ := bindinfo.MatchSQLBinding(sctx, stmt)
	return matched && binding != nil && binding.Hint != nil && binding.Hint.ContainTableHint(hint.HintUsePlanCache)
}

// getPlanFromNonPreparedPlanCache tries to get an available cached plan from the NonPrepared Plan Cache for this stmt.
func getPlanFromNonPreparedPlanCache(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, is infoschema.InfoSchema) (p base.Plan, ns types.NameSlice, ok bool, err error) {
	stmtCtx := sctx.GetSessionVars().StmtCtx
	stmt, isStmtNode := node.Node.(ast.StmtNode)
	_, isExplain := stmt.(*ast.ExplainStmt)
	if !sctx.GetSessionVars().EnableNonPreparedPlanCache || // disabled
		!isStmtNode ||
		stmtCtx.InRestrictedSQL || // is internal SQL
		isExplain || // explain external
		!sctx.GetSessionVars().DisableTxnAutoRetry { // txn-auto-retry
		return nil, nil, false, nil
	}
	if sctx.GetSessionVars().InMultiStmts {
		// Prebuilt plans contain literal values and must not be cached under a
		// parameterized SQL key. A nil plan leaves normal planning available.
		if fp, ok := sctx.Value(core.PointPlanKey).(core.PointPlanVal); ok && fp.Plan != nil {
			return nil, nil, false, nil
		}
	}
	if sctx.GetSessionVars().PlanCacheStrategy == vardef.TiDBPlanCacheStrategyHintOnly &&
		!containUsePlanCacheHintInSQLOrBinding(sctx, stmt) {
		if !isExplain && stmtCtx.InExplainStmt && stmtCtx.ExplainFormat == types.ExplainFormatPlanCache {
			stmtCtx.AppendWarning(errors.NewNoStackErrorf("skip non-prepared plan-cache: %s", nonPreparedPlanCacheHintOnlyNoHintReason))
		}
		return nil, nil, false, nil
	}

	ok, reason := core.NonPreparedPlanCacheableWithCtx(sctx.GetPlanCtx(), stmt, is)
	if !ok {
		if !isExplain && stmtCtx.InExplainStmt && stmtCtx.ExplainFormat == types.ExplainFormatPlanCache {
			stmtCtx.AppendWarning(errors.NewNoStackErrorf("skip non-prepared plan-cache: %s", reason))
		}
		return nil, nil, false, nil
	}

	paramSQL, paramsVals, err := core.GetParamSQLFromAST(stmt)
	if err != nil {
		return nil, nil, false, err
	}
	if intest.InTest && ctx.Value(core.PlanCacheKeyTestIssue43667{}) != nil { // update the AST in the middle of the process
		ctx.Value(core.PlanCacheKeyTestIssue43667{}).(func(stmt ast.StmtNode))(stmt)
	}
	val := sctx.GetSessionVars().GetNonPreparedPlanCacheStmt(paramSQL)
	paramExprs := core.Params2Expressions(paramsVals)

	if val == nil {
		// Create a new AST upon this parameterized SQL instead of using the original AST.
		// Keep the original AST unchanged to avoid any side effect.
		paramStmt, err := core.ParseParameterizedSQL(sctx, paramSQL)
		if err != nil {
			// This can happen rarely, cannot parse the parameterized(restored) SQL successfully, skip the plan cache in this case.
			sctx.GetSessionVars().StmtCtx.AppendWarning(err)
			return nil, nil, false, nil
		}
		// GeneratePlanCacheStmtWithAST may evaluate these parameters so set their values into SCtx in advance.
		if err := core.SetParameterValuesIntoSCtx(sctx.GetPlanCtx(), true, nil, paramExprs); err != nil {
			return nil, nil, false, err
		}
		cachedStmt, _, _, err := core.GeneratePlanCacheStmtWithAST(ctx, sctx, false, paramSQL, paramStmt, is)
		if err != nil {
			return nil, nil, false, err
		}
		sctx.GetSessionVars().AddNonPreparedPlanCacheStmt(paramSQL, cachedStmt)
		val = cachedStmt
	}
	cachedStmt := val.(*core.PlanCacheStmt)

	cachedPlan, names, err := core.GetPlanFromPlanCache(ctx, sctx, true, is, cachedStmt, paramExprs)
	if err != nil {
		return nil, nil, false, err
	}

	if intest.InTest && ctx.Value(core.PlanCacheKeyTestIssue47133{}) != nil {
		ctx.Value(core.PlanCacheKeyTestIssue47133{}).(func(names []*types.FieldName))(names)
	}

	return cachedPlan, names, true, nil
}

// Optimize does optimization and creates a Plan.
func Optimize(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, is infoschema.InfoSchema) (plan base.Plan, slice types.NameSlice, retErr error) {
	defer tracing.StartRegion(ctx, "planner.Optimize").End()
	sessVars := sctx.GetSessionVars()
	pctx := sctx.GetPlanCtx()

	if !sessVars.InRestrictedSQL && (vardef.RestrictedReadOnly.Load() || vardef.VarTiDBSuperReadOnly.Load()) {
		allowed, err := allowInReadOnlyMode(pctx, node.Node)
		if err != nil {
			return nil, nil, err
		}
		if !allowed {
			return nil, nil, errors.Trace(plannererrors.ErrSQLInReadOnlyMode)
		}
	}

	defer func() {
		if retErr == nil {
			// Override the resource group if the hint is set.
			// resource group name is case-insensitive. so we need to convert it to lower case.
			lowerRgName := strings.ToLower(sessVars.StmtCtx.StmtHints.ResourceGroup)
			if sessVars.StmtCtx.StmtHints.HasResourceGroup {
				if vardef.EnableResourceControl.Load() {
					hasPriv := true
					// only check dynamic privilege when strict-mode is enabled.
					if vardef.EnableResourceControlStrictMode.Load() {
						checker := privilege.GetPrivilegeManager(sctx)
						if checker != nil {
							hasRgAdminPriv := checker.RequestDynamicVerification(sctx.GetSessionVars().ActiveRoles, "RESOURCE_GROUP_ADMIN", false)
							hasRgUserPriv := checker.RequestDynamicVerification(sctx.GetSessionVars().ActiveRoles, "RESOURCE_GROUP_USER", false)
							hasPriv = hasRgAdminPriv || hasRgUserPriv
						}
					}
					if hasPriv {
						sessVars.StmtCtx.ResourceGroupName = lowerRgName
						// if we are in a txn, should update the txn resource name to let the txn
						// commit with the hint resource group.
						if txn, err := sctx.Txn(false); err == nil && txn != nil && txn.Valid() {
							kv.SetTxnResourceGroup(txn, sessVars.StmtCtx.ResourceGroupName)
						}
					} else {
						err := plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER")
						sessVars.StmtCtx.AppendWarning(err)
					}
				} else {
					err := infoschema.ErrResourceGroupSupportDisabled
					sessVars.StmtCtx.AppendWarning(err)
				}
			}

			// Handle SetVars hints for cached plans.
			for name, val := range sessVars.StmtCtx.StmtHints.SetVars {
				oldV, err := sessVars.SetSystemVarWithOldStateAsRet(name, val)
				if err != nil {
					sessVars.StmtCtx.AppendWarning(err)
				}
				sessVars.StmtCtx.AddSetVarHintRestore(name, oldV)
			}
		}
	}()

	// Handle the execute statement.  This calls into the prepared plan cache.
	if _, ok := node.Node.(*ast.ExecuteStmt); ok {
		p, names, err := OptimizeExecStmt(ctx, sctx, node, is)
		return p, names, err
	}

	return optimizeCache(ctx, sctx, node, is)
}

func optimizeCache(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, is infoschema.InfoSchema) (plan base.Plan, slice types.NameSlice, retErr error) {
	// Call into the non-prepared plan cache.
	cachedPlan, names, ok, err := getPlanFromNonPreparedPlanCache(ctx, sctx, node, is)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		return cachedPlan, names, nil
	}

	return optimizeNoCache(ctx, sctx, node, is)
}

func optimizeNoCache(ctx context.Context, sctx sessionctx.Context, node *resolve.NodeW, is infoschema.InfoSchema) (plan base.Plan, slice types.NameSlice, retErr error) {
	defer func() {
		if r := recover(); r != nil {
			retErr = tidbutil.GetRecoverError(r)
		}
	}()
	pctx := sctx.GetPlanCtx()
	sessVars := sctx.GetSessionVars()

	tableHints := hint.ExtractTableHintsFromStmtNode(node.Node, sessVars.StmtCtx)
	// ExtractTableHintsFromStmtNode does not recurse into ExplainStmt, but
	// MatchSQLBinding unwraps it (see NormalizeStmtForBinding) so the binding
	// is applied to the inner stmt and rewrites its /*+ ... */ hints. Capture
	// the inner stmt's hints up-front so the "binding overrides hints" warning
	// below still fires for `EXPLAIN SELECT /*+ ... */ ...`.
	var wrappedInnerHints []*ast.TableOptimizerHint
	if explain, ok := node.Node.(*ast.ExplainStmt); ok && explain.Stmt != nil {
		wrappedInnerHints = hint.ExtractTableHintsFromStmtNode(explain.Stmt, sessVars.StmtCtx)
	}
	originStmtHints, _, warns := hint.ParseStmtHints(tableHints,
		setVarHintChecker, hypoIndexChecker(ctx, is),
		sessVars.CurrentDB, byte(kv.ReplicaReadFollower))
	sessVars.StmtCtx.StmtHints = originStmtHints
	for _, warn := range warns {
		sessVars.StmtCtx.AppendWarning(warn)
	}

	if sessVars.StmtCtx.StmtHints.IgnorePlanCache {
		sessVars.StmtCtx.SetSkipPlanCache("ignore_plan_cache hint used in SQL query")
	}

	for name, val := range sessVars.StmtCtx.StmtHints.SetVars {
		oldV, err := sessVars.SetSystemVarWithOldStateAsRet(name, val)
		if err != nil {
			sessVars.StmtCtx.AppendWarning(err)
		}
		sessVars.StmtCtx.AddSetVarHintRestore(name, oldV)
	}

	// XXX: this should be handled after any bindings are setup.
	if sessVars.SQLMode.HasStrictMode() && !core.IsReadOnly(node.Node, sessVars) && !sessVars.InMViewMaintenance {
		sessVars.StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode = true
		_, hasTiFlashAccess := sessVars.IsolationReadEngines[kv.TiFlash]
		if hasTiFlashAccess {
			delete(sessVars.IsolationReadEngines, kv.TiFlash)
		}
		defer func() {
			sessVars.StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode = false
			if hasTiFlashAccess {
				sessVars.IsolationReadEngines[kv.TiFlash] = struct{}{}
			}
		}()
	}

	if _, isolationReadContainTiKV := sessVars.IsolationReadEngines[kv.TiKV]; isolationReadContainTiKV {
		var fp base.Plan
		if fpv, ok := sctx.Value(core.PointPlanKey).(core.PointPlanVal); ok {
			// point plan is already tried in a multi-statement query.
			fp = fpv.Plan
		} else {
			fp = core.TryFastPlan(pctx, node)
		}
		if fp != nil && core.RecordFastPlanMaskingPolicyReads(ctx, pctx, fp) {
			return fp, fp.OutputNames(), nil
		}
	}

	enableUseBinding := sessVars.UsePlanBaselines
	stmtNode, isStmtNode := node.Node.(ast.StmtNode)
	binding, match, _ := bindinfo.MatchSQLBinding(sctx, stmtNode)

	useBinding := enableUseBinding && isStmtNode && match
	if isStmtNode {
		// add the extra Limit after matching the bind record
		stmtNode = core.TryAddExtraLimit(sctx, stmtNode)
		node = node.CloneWithNewNode(stmtNode)
	}

	var (
		names                      types.NameSlice
		bestPlan, bestPlanFromBind base.Plan
		chosenBinding              *bindinfo.Binding
		err                        error
	)
	if useBinding {
		var bindStmtHints hint.StmtHints
		originHints := hint.CollectHint(stmtNode)
		var warns []error
		if binding != nil && binding.IsBindingEnabled() {
			hint.BindHint(stmtNode, binding.Hint)
			curStmtHints, _, curWarns := hint.ParseStmtHints(binding.Hint.GetStmtHints(),
				setVarHintChecker, hypoIndexChecker(ctx, is),
				sessVars.CurrentDB, byte(kv.ReplicaReadFollower))
			sessVars.StmtCtx.StmtHints = curStmtHints

			if sessVars.StmtCtx.StmtHints.IgnorePlanCache {
				sessVars.StmtCtx.SetSkipPlanCache("ignore_plan_cache hint used in SQL binding")
			}

			for name, val := range sessVars.StmtCtx.StmtHints.SetVars {
				oldV, err := sessVars.SetSystemVarWithOldStateAsRet(name, val)
				if err != nil {
					sessVars.StmtCtx.AppendWarning(err)
				}
				sessVars.StmtCtx.AddSetVarHintRestore(name, oldV)
			}

			plan, curNames, _, err := optimizeRelaxingOrderIndexHint(ctx, pctx, node, is)
			if err != nil {
				sessVars.StmtCtx.AppendWarning(errors.Errorf("binding %s failed: %v", binding.BindSQL, err))
			}
			bindStmtHints, warns, names, bestPlanFromBind, chosenBinding = curStmtHints, curWarns, curNames, plan, binding
		}
		if bestPlanFromBind == nil {
			sessVars.StmtCtx.AppendWarning(errors.NewNoStackError("no plan generated from bindings"))
		} else {
			bestPlan = bestPlanFromBind
			sessVars.StmtCtx.StmtHints = bindStmtHints
			for _, warn := range warns {
				sessVars.StmtCtx.AppendWarning(warn)
			}
			sessVars.StmtCtx.BindSQL = chosenBinding.BindSQL
			sessVars.FoundInBinding = true
			if sessVars.StmtCtx.InVerboseExplain {
				sessVars.StmtCtx.AppendNote(errors.NewNoStackErrorf("Using the bindSQL: %v", chosenBinding.BindSQL))
			} else {
				sessVars.StmtCtx.AppendExtraNote(errors.NewNoStackErrorf("Using the bindSQL: %v", chosenBinding.BindSQL))
			}
			if originStmtHints.QueryHasHints || len(wrappedInnerHints) > 0 {
				sessVars.StmtCtx.AppendWarning(errors.NewNoStackErrorf("The system ignores the hints in the current query and uses the hints specified in the bindSQL: %v", chosenBinding.BindSQL))
			}
		}
		// Restore the hint to avoid changing the stmt node.
		hint.BindHint(stmtNode, originHints)
	}

	// postpone Warmup because binding may change the behaviour, like pipelined DML
	if err = pctx.AdviseTxnWarmup(); err != nil {
		return nil, nil, err
	}

	// No plan found from the bindings, or the bindings are ignored.
	if bestPlan == nil {
		sessVars.StmtCtx.StmtHints = originStmtHints
		bestPlan, names, _, err = optimizeRelaxingOrderIndexHint(ctx, pctx, node, is)
		if err != nil {
			return nil, nil, err
		}
	}

	// Add a baseline evolution task if:
	// 1. the returned plan is from bindings;
	// 2. the query is a select statement;
	// 3. the original binding contains no read_from_storage hint;
	// 4. the plan when ignoring bindings contains no tiflash hint;
	// 5. the pending verified binding has not been added already;
	savedStmtHints := sessVars.StmtCtx.StmtHints
	defer func() {
		sessVars.StmtCtx.StmtHints = savedStmtHints
	}()
	if sessVars.EvolvePlanBaselines && bestPlanFromBind != nil &&
		sessVars.SelectLimit == math.MaxUint64 { // do not evolve this query if sql_select_limit is enabled
		// Check bestPlanFromBind firstly to avoid nil stmtNode.
		if _, ok := stmtNode.(*ast.SelectStmt); ok && !binding.Hint.ContainTableHint(hint.HintReadFromStorage) {
			sessVars.StmtCtx.StmtHints = originStmtHints
			defPlan, _, _, err := optimize(ctx, pctx, node, is)
			if err != nil {
				// Ignore this evolution task.
				return bestPlan, names, nil
			}
			defPlanHints := core.GenHintsFromPhysicalPlan(defPlan)
			for _, h := range defPlanHints {
				if h.HintName.String() == hint.HintReadFromStorage {
					return bestPlan, names, nil
				}
			}
		}
	}

	return bestPlan, names, nil
}

// OptimizeForForeignKeyCascade does optimization and creates a Plan for foreign key cascade.
// Compare to Optimize, OptimizeForForeignKeyCascade only build plan by StmtNode,
// doesn't consider plan cache and plan binding, also doesn't do privilege check.
func OptimizeForForeignKeyCascade(ctx context.Context, sctx planctx.PlanContext, node *resolve.NodeW, is infoschema.InfoSchema) (base.Plan, error) {
	builder := planBuilderPool.Get().(*core.PlanBuilder)
	defer planBuilderPool.Put(builder.ResetForReuse())
	hintProcessor := hint.NewQBHintHandler(sctx.GetSessionVars().StmtCtx)
	builder.Init(sctx, is, hintProcessor)
	p, err := builder.Build(ctx, node)
	if err != nil {
		return nil, err
	}
	if err := core.CheckTableLock(sctx, temptable.DetachLocalTemporaryTableInfoSchema(is), builder.GetVisitInfo()); err != nil {
		return nil, err
	}
	return p, nil
}

func allowInReadOnlyMode(sctx planctx.PlanContext, node ast.Node) (bool, error) {
	pm := privilege.GetPrivilegeManager(sctx)
	if pm == nil {
		return true, nil
	}
	roles := sctx.GetSessionVars().ActiveRoles
	// allow replication thread
	// NOTE: it is required, whether SEM is enabled or not, only user with explicit RESTRICTED_REPLICA_WRITER_ADMIN granted can ignore the restriction, so we need to surpass the case that if SEM is not enabled, SUPER will has all privileges
	if pm.HasExplicitlyGrantedDynamicPrivilege(roles, privilege.ReplicaWriterAdminPriv, false) {
		return true, nil
	}

	switch node.(type) {
	// allow change variables (otherwise can't unset read-only mode)
	case *ast.SetStmt,
		// allow analyze table
		*ast.AnalyzeTableStmt,
		*ast.UseStmt,
		*ast.ShowStmt,
		*ast.CreateBindingStmt,
		*ast.DropBindingStmt,
		*ast.PrepareStmt,
		*ast.BeginStmt,
		*ast.RollbackStmt:
		return true, nil
	case *ast.CommitStmt:
		txn, err := sctx.Txn(true)
		if err != nil {
			return false, err
		}
		if !txn.IsReadOnly() {
			return false, txn.Rollback()
		}
		return true, nil
	}

	vars := sctx.GetSessionVars()
	// Passing false allows global variables updates in read-only mode.
	return core.IsReadOnlyInternal(node, vars, false), nil
}

var planBuilderPool = sync.Pool{
	New: func() any {
		return core.NewPlanBuilder()
	},
}

type logicalPlanBuildCtx struct {
	stmtCtxState             stmtctx.LogicalPlanBuildState
	plannerSelectBlockAsName *[]ast.HintTable
	mapScalarSubQ            []any
	mapHashCode2UniqueID     map[string]int
	rewritePhaseInfo         variable.RewritePhaseInfo
}

func saveLogicalPlanBuildCtx(sessVars *variable.SessionVars) logicalPlanBuildCtx {
	return logicalPlanBuildCtx{
		stmtCtxState:             sessVars.StmtCtx.SaveLogicalPlanBuildState(),
		plannerSelectBlockAsName: sessVars.PlannerSelectBlockAsName.Load(),
		mapScalarSubQ:            sessVars.MapScalarSubQ,
		mapHashCode2UniqueID:     sessVars.MapHashCode2UniqueID4ExtendedCol,
		rewritePhaseInfo:         sessVars.RewritePhaseInfo,
	}
}

func restoreLogicalPlanBuildCtx(sessVars *variable.SessionVars, logicalPlanCtx logicalPlanBuildCtx) {
	sessVars.StmtCtx.RestoreLogicalPlanBuildState(logicalPlanCtx.stmtCtxState)
	sessVars.PlannerSelectBlockAsName.Store(logicalPlanCtx.plannerSelectBlockAsName)
	sessVars.MapScalarSubQ = logicalPlanCtx.mapScalarSubQ
	sessVars.MapHashCode2UniqueID4ExtendedCol = logicalPlanCtx.mapHashCode2UniqueID
	sessVars.RewritePhaseInfo = logicalPlanCtx.rewritePhaseInfo
}

func buildAndOptimizeLogicalPlanRound(
	ctx context.Context,
	sctx planctx.PlanContext,
	node *resolve.NodeW,
	is infoschema.InfoSchema,
	hintProcessor *hint.QBHintHandler,
	checked *bool,
	optimizeStarted *bool,
	beginOpt *time.Time,
	needRestoreLogicalPlanCtx bool,
	bestPlan *base.PhysicalPlan,
	bestNames *types.NameSlice,
	bestCost *float64,
	bestLogicalPlanCtx *logicalPlanBuildCtx,
	optFlagAdjust func(uint64) uint64,
) (base.Plan, types.NameSlice, bool, error) {
	builder := planBuilderPool.Get().(*core.PlanBuilder)
	defer planBuilderPool.Put(builder.ResetForReuse())
	// TODO: when buildRound > 1, only emit unused view-hint warnings for the winner build.
	defer builder.HandleUnusedViewHints()

	builder.Init(sctx, is, hintProcessor)

	// todo: you can customize each round's special builder (like semi join rewrite or not by signal)
	p, err := buildLogicalPlan(ctx, sctx, node, builder)
	if err != nil {
		return nil, nil, false, err
	}
	names := p.OutputNames()

	if !*checked {
		// Keep privilege and lock checks fail-fast. These depend on visitInfo
		// produced by the logical build, but not on the later cost winner.
		if pm := privilege.GetPrivilegeManager(sctx); pm != nil {
			visitInfo := core.VisitInfo4PrivCheck(ctx, is, node.Node, builder.GetVisitInfo())
			if err := core.CheckPrivilege(sctx.GetSessionVars().ActiveRoles, pm, visitInfo); err != nil {
				return nil, nil, false, err
			}
		}

		if err := core.CheckTableLock(sctx, is, builder.GetVisitInfo()); err != nil {
			return nil, nil, false, err
		}

		if err := core.CheckTableMode(node, builder.GetTableModeCheckTables()...); err != nil {
			return nil, nil, false, err
		}
		*checked = true
	}

	// Handle the non-logical plan statement.
	logic, isLogicalPlan := p.(base.LogicalPlan)
	if !isLogicalPlan {
		return p, names, true, nil
	}

	core.RecheckCTE(logic)

	// todo: also you can customize each round's special logical opt flag here (like decorrelate rule or not)
	if !*optimizeStarted {
		*optimizeStarted = true
		*beginOpt = time.Now()
	}
	optFlag := builder.GetOptFlag()
	if sctx.GetSessionVars().EnableAlternativeLogicalPlans &&
		optFlag&rule.FlagPushDownTopN > 0 &&
		optFlag&rule.FlagJoinReOrder > 0 {
		sctx.GetSessionVars().StmtCtx.MarkAlternativeLogicalPlanOrderAwareJoinReorder()
	}
	if optFlagAdjust != nil {
		optFlag = optFlagAdjust(optFlag)
	}
	finalPlan, cost, err := core.DoOptimize(ctx, sctx, optFlag, logic)
	if err != nil {
		return nil, nil, false, err
	}
	if countLogic := builder.GetFoundRowsPlan(); countLogic != nil {
		countPlan, countCost, err := core.DoOptimize(ctx, sctx, optFlag, countLogic)
		if err != nil {
			return nil, nil, false, err
		}
		finalPlan = physicalop.NewPhysicalCalcFoundRows(sctx, finalPlan, countPlan)
		cost += countCost
	}

	// Record predicate-context MATCH for cost competition. The fts-like-fallback
	// alternative round reads this signal to decide whether to build a competing
	// ILIKE-based plan alongside round 1's native plan, so the cheaper of the
	// two wins via the normal alt-rounds cost comparison.
	if builder.HasPredicateMatch() {
		sctx.GetSessionVars().StmtCtx.AlternativeLogicalPlanHasPredicateContextMatch = true
	}

	// If this round saw a predicate-context MATCH that cannot be served by the
	// native FTSMysqlMatchAgainst builtin, the produced plan would fail at
	// execution. Discard it and arm AlternativeLogicalPlanFTSLikeFallback so
	// any intervening rounds (correlate, etc.) re-rewrite with ILIKE too. The
	// fts-like-fallback round below also forces this flag during setup; this
	// outer assignment covers the non-viable case where the flag must stay
	// true across all subsequent rounds, not just inside the LIKE round.
	if builder.HasNonViableFTSMatch() {
		sctx.GetSessionVars().StmtCtx.AlternativeLogicalPlanFTSLikeFallback = true
		return p, names, false, nil
	}

	if *bestPlan == nil || cost < *bestCost {
		*bestCost = cost
		*bestPlan = finalPlan
		*bestNames = names
		if needRestoreLogicalPlanCtx {
			*bestLogicalPlanCtx = saveLogicalPlanBuildCtx(sctx.GetSessionVars())
		}
	}
	return p, names, false, nil
}

// optimizeCnt is a global variable only used for test.
var optimizeCnt int

func shouldTryNonDecorrelationRound(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanDecorrelatedApply &&
		!sessVars.StmtCtx.AlternativeLogicalPlanSameOrderIndexJoin
}

func shouldTryOrderAwareReorderRound(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanOrderAwareJoinReorder
}

func shouldTryCorrelateRound(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanPreferCorrelate
}

func shouldTrySemiJoinRewriteRound(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanSemiJoinRewrite &&
		!sessVars.EnableSemiJoinRewrite
}

func shouldTryGreedyOutputRowsRound(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanGreedyOutputRows == stmtctx.AlternativeRoundEligible
}

// shouldTryEngineRestrictedRounds holds the gates shared by the tikv-only and
// tiflash-only rounds. They fire only when round 1's plan actually mixes TiKV
// and TiFlash reads (a homogeneous plan was never costed as a whole), never
// when a READ_FROM_STORAGE hint pins an engine (the cost comparison must not
// override an explicit user choice), and never under enforced MPP (its cost
// discount would make the cross-round comparison meaningless).
func shouldTryEngineRestrictedRounds(sessVars *variable.SessionVars) bool {
	return sessVars.EnableAlternativeLogicalPlans &&
		sessVars.StmtCtx.AlternativeLogicalPlanMixedStorageEngines &&
		!sessVars.StmtCtx.AlternativeLogicalPlanHasStoreTypeHint &&
		!sessVars.IsMPPEnforced()
}

func shouldTryTiKVOnlyRound(sessVars *variable.SessionVars) bool {
	return shouldTryEngineRestrictedRounds(sessVars)
}

func shouldTryTiFlashOnlyRound(sessVars *variable.SessionVars) bool {
	return shouldTryEngineRestrictedRounds(sessVars) &&
		!sessVars.StmtCtx.AlternativeLogicalPlanMissingTiFlashPath &&
		sessVars.IsMPPAllowed()
}

// alternativeRound describes one alternative logical-plan round.
// adjustFlag adjusts the optimization flags for the round.
// enabled returns true when the round should be attempted.
// setup optionally modifies session state before plan building and returns a
// cleanup that restores exactly what it changed. The saved values live in the
// returned closure, never in package state: optimize can run concurrently in
// different sessions, so each invocation must own its own saved state.
type alternativeRound struct {
	name       string
	adjustFlag func(uint64) uint64
	enabled    func(*variable.SessionVars) bool
	setup      func(*variable.SessionVars) (cleanup func())
}

var alternativeRounds = [...]alternativeRound{
	{
		name:       "non-decorrelate",
		adjustFlag: func(flag uint64) uint64 { return flag &^ rule.FlagDecorrelate },
		enabled:    shouldTryNonDecorrelationRound,
	},
	{
		name:       "order-aware-reorder",
		adjustFlag: func(flag uint64) uint64 { return flag | rule.FlagOrderAwareJoinReorder },
		enabled:    shouldTryOrderAwareReorderRound,
	},
	{
		// greedy-output-rows: rebuild with greedy join reorder costing each join
		// group input by its estimated output rows. By default an input also
		// counts the rows below it, so a small aggregation over a large join is
		// joined last even when it could drive index lookups into the other
		// inputs. Round 1 arms this round when a greedy group of at least three
		// inputs has an input costed above its output rows.
		name:    "greedy-output-rows",
		enabled: shouldTryGreedyOutputRowsRound,
		setup: func(sv *variable.SessionVars) func() {
			sv.StmtCtx.AlternativeLogicalPlanGreedyOutputRows = stmtctx.AlternativeRoundActive
			// This round is enabled only when round 1 made it eligible.
			return func() { sv.StmtCtx.AlternativeLogicalPlanGreedyOutputRows = stmtctx.AlternativeRoundEligible }
		},
	},
	{
		name:       "correlate",
		adjustFlag: func(flag uint64) uint64 { return flag | rule.FlagCorrelate },
		enabled:    shouldTryCorrelateRound,
		setup: func(sv *variable.SessionVars) func() {
			saved := sv.EnableCorrelateSubquery
			sv.EnableCorrelateSubquery = true
			return func() { sv.EnableCorrelateSubquery = saved }
		},
	},
	{
		name:    "semi-join-rewrite",
		enabled: shouldTrySemiJoinRewriteRound,
		setup: func(sv *variable.SessionVars) func() {
			sv.EnableSemiJoinRewrite = true
			// This round is enabled only when the original value is false.
			return func() { sv.EnableSemiJoinRewrite = false }
		},
	},
	{
		// fts-like-fallback: rebuild the plan rewriting predicate-context
		// MATCH...AGAINST to ILIKE so it can compete with round 1's native plan
		// on cost (and serve as the only valid plan when native is non-viable).
		// Round 1 always uses the native builtin (same as Alt-disabled). This
		// round fires whenever round 1 saw a direct-boolean-context MATCH
		// (HasPredicateContextMatch) — both plans then compete via the strict-`<`
		// cost comparison in buildAndOptimizeLogicalPlanRound — or whenever
		// round 1 saw a MATCH whose native form cannot execute
		// (FTSLikeFallback, set by the round driver after discarding round 1).
		// In the discard case, round 1's plan is unavailable and this round's
		// plan wins by default.
		name: "fts-like-fallback",
		enabled: func(sv *variable.SessionVars) bool {
			if !sv.EnableAlternativeLogicalPlans {
				return false
			}
			return sv.StmtCtx.AlternativeLogicalPlanFTSLikeFallback ||
				sv.StmtCtx.AlternativeLogicalPlanHasPredicateContextMatch
		},
		setup: func(sv *variable.SessionVars) func() {
			saved := sv.StmtCtx.AlternativeLogicalPlanFTSLikeFallback
			sv.StmtCtx.AlternativeLogicalPlanFTSLikeFallback = true
			return func() { sv.StmtCtx.AlternativeLogicalPlanFTSLikeFallback = saved }
		},
	},
	{
		// tikv-only: rebuild the plan with TiFlash removed from the isolation
		// read engines so every table is read from TiKV. Round 1's bottom-up
		// search picks a storage engine per DataSource through local cost
		// comparisons, so when it produces a plan mixing TiKV and TiFlash
		// reads, neither fully homogeneous plan was ever costed as a whole.
		// This round (and tiflash-only below) builds that missing global
		// alternative and lets the strict-`<` cost comparison decide.
		name:    "tikv-only",
		enabled: shouldTryTiKVOnlyRound,
		setup: func(sv *variable.SessionVars) func() {
			saved := sv.IsolationReadEngines
			sv.IsolationReadEngines = map[kv.StoreType]struct{}{kv.TiKV: {}, kv.TiDB: {}}
			return func() { sv.IsolationReadEngines = saved }
		},
	},
	{
		// tiflash-only: mirror of tikv-only with only TiFlash readable. Skipped
		// when any DataSource lacks a TiFlash access path (the round could not
		// produce a complete plan) or when MPP execution is not allowed.
		name:    "tiflash-only",
		enabled: shouldTryTiFlashOnlyRound,
		setup: func(sv *variable.SessionVars) func() {
			saved := sv.IsolationReadEngines
			sv.IsolationReadEngines = map[kv.StoreType]struct{}{kv.TiFlash: {}, kv.TiDB: {}}
			return func() { sv.IsolationReadEngines = saved }
		},
	},
}

// noPhysicalPlanMsg is the message of the error that physical optimization returns when no
// candidate plan satisfies the statement.
const noPhysicalPlanMsg = "Can't find a proper physical plan for this query"

// optimizeRelaxingOrderIndexHint optimizes the statement. An ORDER_INDEX hint only allows the
// hinted index scan where an operator above asks for its order, so a statement in which no
// operator can use that order has no plan at all. Such a statement is planned again with
// ORDER_INDEX acting as USE_INDEX, and a warning tells the user that the order was not kept.
//
// Only the hints that have to be relaxed are: each hint is tried alone first, so that the
// other ORDER_INDEX hints of the statement keep forcing their order, and all of them are
// relaxed together only when no single one is enough.
//
// Planning again builds the statement again from the AST, as a failed binding does. An
// expression that is evaluated while the plan is built is therefore evaluated once more: a
// column default that reads a sequence leaves a gap in the sequence.
func optimizeRelaxingOrderIndexHint(ctx context.Context, sctx planctx.PlanContext, node *resolve.NodeW, is infoschema.InfoSchema) (base.Plan, types.NameSlice, float64, error) {
	stmtCtx := sctx.GetSessionVars().StmtCtx
	stmtCtx.ForcedKeepOrderHints, stmtCtx.RelaxedKeepOrderHints = nil, nil
	warnings := stmtCtx.GetWarnings()
	plan, names, cost, err := optimize(ctx, sctx, node, is)
	hints := append([]string(nil), stmtCtx.ForcedKeepOrderHints...)
	if err == nil || len(hints) == 0 || !plannererrors.ErrInternal.Equal(err) || !strings.Contains(err.Error(), noPhysicalPlanMsg) {
		return plan, names, cost, err
	}
	defer func() { stmtCtx.RelaxedKeepOrderHints = nil }()
	attempts := make([][]string, 0, len(hints)+1)
	if len(hints) > 1 {
		for _, h := range hints {
			attempts = append(attempts, []string{h})
		}
	}
	attempts = append(attempts, hints)
	for _, relaxed := range attempts {
		stmtCtx.RelaxedKeepOrderHints = make(map[string]struct{}, len(relaxed))
		for _, h := range relaxed {
			stmtCtx.RelaxedKeepOrderHints[h] = struct{}{}
		}
		stmtCtx.SetWarnings(warnings)
		relaxedPlan, relaxedNames, relaxedCost, relaxedErr := optimize(ctx, sctx, node, is)
		if relaxedErr != nil {
			continue
		}
		// A relaxed hint may still get its order, for example from a plan of an alternative
		// logical plan round, which is only reached once the first round has a plan.
		lost := relaxedHintsWithoutOrder(relaxedPlan, relaxed)
		for _, h := range lost {
			stmtCtx.AppendWarning(errors.NewNoStackErrorf("ORDER_INDEX(%s) is applied as USE_INDEX because no plan can use the order of the index", h))
		}
		if len(lost) > 0 {
			// A cached plan would be reused without this warning.
			stmtCtx.SetSkipPlanCache("an ORDER_INDEX hint is applied as USE_INDEX")
		}
		return relaxedPlan, relaxedNames, relaxedCost, nil
	}
	// The hints are not the reason, report the first error.
	stmtCtx.SetWarnings(warnings)
	return plan, names, cost, err
}

// relaxedHintsWithoutOrder returns the relaxed ORDER_INDEX hints whose scan in the plan does not
// keep the order of the index. A hint whose scan is not found counts as not keeping it.
func relaxedHintsWithoutOrder(plan base.Plan, relaxed []string) []string {
	flat := core.FlattenPhysicalPlan(plan, false)
	if flat == nil {
		return relaxed
	}
	// keepOrder[hint] is true when every scan of the hinted index keeps order.
	keepOrder := make(map[string]bool, len(relaxed))
	record := func(tblName ast.CIStr, asName *ast.CIStr, idxName string, keep bool) {
		if asName != nil && asName.L != "" {
			tblName = *asName
		}
		key := tblName.L + ", " + idxName
		if seen, ok := keepOrder[key]; ok {
			keep = keep && seen
		}
		keepOrder[key] = keep
	}
	trees := append([]core.FlatPlanTree{flat.Main}, flat.CTEs...)
	trees = append(trees, flat.ScalarSubQueries...)
	for _, tree := range trees {
		for _, op := range tree {
			switch scan := op.Origin.(type) {
			case *physicalop.PhysicalIndexScan:
				record(scan.Table.Name, scan.TableAsName, scan.Index.Name.L, scan.KeepOrder)
			case *physicalop.PhysicalTableScan:
				record(scan.Table.Name, scan.TableAsName, "primary", scan.KeepOrder)
			}
		}
	}
	lost := make([]string, 0, len(relaxed))
	for _, h := range relaxed {
		if !keepOrder[h] {
			lost = append(lost, h)
		}
	}
	return lost
}

func optimize(ctx context.Context, sctx planctx.PlanContext, node *resolve.NodeW, is infoschema.InfoSchema) (base.Plan, types.NameSlice, float64, error) {
	failpoint.Inject("checkOptimizeCountOne", func(val failpoint.Value) {
		// only count the optimization for SQL with specified text
		if testSQL, ok := val.(string); ok && testSQL == node.Node.OriginalText() {
			optimizeCnt++
			if optimizeCnt > 1 {
				failpoint.Return(nil, nil, 0, errors.New("gofail wrong optimizerCnt error"))
			}
		}
	})
	failpoint.Inject("mockHighLoadForOptimize", func() {
		sqlPrefixes := []string{"select"}
		topsql.MockHighCPULoad(sctx.GetSessionVars().StmtCtx.OriginalSQL, sqlPrefixes, 10)
	})
	sessVars := sctx.GetSessionVars()
	var (
		beginOpt        time.Time
		optimizeStarted bool
	)
	defer func() {
		if optimizeStarted {
			sessVars.DurationOptimizer.Total = time.Since(beginOpt)
		}
	}()

	// Build the logical plan from the raw AST. The hint processor only keeps
	// AST-derived metadata; per-build state is allocated inside PlanBuilder.
	hintProcessor := hint.NewQBHintHandler(sctx.GetSessionVars().StmtCtx)
	ast.Walk(node.Node, hintProcessor)

	// build multi logical plan from raw AST.
	var (
		needRestoreLogicalPlanCtx = sessVars.EnableAlternativeLogicalPlans
		bestCost                  = math.MaxFloat64
		bestPlan                  base.PhysicalPlan
		bestNames                 types.NameSlice
		bestLogicalPlanCtx        logicalPlanBuildCtx
		checked                   bool
	)
	var initialLogicalPlanCtx logicalPlanBuildCtx
	if needRestoreLogicalPlanCtx {
		initialLogicalPlanCtx = saveLogicalPlanBuildCtx(sessVars)
		sessVars.StmtCtx.ResetAlternativeLogicalPlanSignals()
		// Round 1 always uses the native FTSMysqlMatchAgainst builtin — same as
		// the Alt-disabled default. The build records two signals on the
		// planBuilder when MATCH...AGAINST is seen:
		//   * HasPredicateMatch: any direct-boolean-context MATCH. The round
		//     driver propagates this into stmtctx to trigger the
		//     fts-like-fallback alternative round, which builds a competing
		//     ILIKE-based plan; the cheaper of the two wins.
		//   * HasNonViableFTSMatch: a predicate-context MATCH whose native form
		//     cannot execute (no FTS index / no TiFlash replica / unsupported
		//     modifier). The round driver discards round 1's plan and forces
		//     AlternativeLogicalPlanFTSLikeFallback true so all subsequent
		//     rounds (correlate, etc.) re-rewrite with ILIKE.
	}

	p, names, nonLogical, err := buildAndOptimizeLogicalPlanRound(
		ctx,
		sctx,
		node,
		is,
		hintProcessor,
		&checked,
		&optimizeStarted,
		&beginOpt,
		needRestoreLogicalPlanCtx,
		&bestPlan,
		&bestNames,
		&bestCost,
		&bestLogicalPlanCtx,
		nil,
	)
	if err != nil {
		return nil, nil, 0, err
	}
	if nonLogical {
		// keep compatible with the old.
		return p, names, 0, nil
	}

	// The engine-restricted rounds (tikv-only / tiflash-only) arm on the shape
	// of round 1's chosen plan rather than on a build-time signal: only a plan
	// that actually mixes TiKV and TiFlash reads leaves a homogeneous
	// alternative uncosted.
	//
	// A single-scan index join is the exception. Its inner side probes the
	// handle or a covering index, so it reads only the rows the outer side asks
	// for, and no engine-restricted rebuild is guaranteed to keep that: TiFlash
	// has no index join at all, and pinning the outer side to TiKV can re-cost
	// the join into a full-scan hash join. Trading a bounded probe for a full
	// scan is the way this feature can turn a good mixed plan into a slow one,
	// so leave those plans exactly as round 1 built them instead of putting
	// them up for a cost comparison.
	if needRestoreLogicalPlanCtx && bestPlan != nil {
		hasTiKV, hasTiFlash := physicalop.StorageEngineUsage(bestPlan)
		if hasTiKV && hasTiFlash && !physicalop.HasSingleScanIndexJoin(bestPlan) {
			sessVars.StmtCtx.MarkAlternativeLogicalPlanMixedStorageEngines()
		}
	}

	// Pre-compute which rounds are enabled based on the signals from the first
	// (default) build. This prevents signal leakage: alternative rounds rebuild
	// the plan and may set AlternativeLogicalPlan* signals as a side effect,
	// which are not reset by restoreLogicalPlanBuildCtx. Evaluating enabled()
	// upfront ensures each round's eligibility is determined solely by the
	// original build's signals.
	var enabledRounds []alternativeRound
	if !sessVars.StmtCtx.SkipAlternativeLogicalPlans {
		enabledRounds = make([]alternativeRound, 0, len(alternativeRounds))
		for _, round := range alternativeRounds {
			if round.enabled(sessVars) {
				enabledRounds = append(enabledRounds, round)
			}
		}
	}
	var lastAltRoundErr error
	for _, round := range enabledRounds {
		restoreLogicalPlanBuildCtx(sessVars, initialLogicalPlanCtx)
		failpoint.Inject("failIfAlternativeLogicalPlanRoundTriggered", func(val failpoint.Value) {
			if testRoundAndSQL, ok := val.(string); ok &&
				testRoundAndSQL == round.name+":"+node.Node.OriginalText() {
				failpoint.Return(nil, nil, 0, errors.New("unexpected alternative logical plan round"))
			}
		})

		// Use a closure so that defer-based cleanup runs at the end of each
		// iteration, not at function exit. This ensures session state (e.g.
		// EnableCorrelateSubquery) is restored even if the round panics.
		func() {
			if round.setup != nil {
				cleanup := round.setup(sessVars)
				defer cleanup()
			}
			p, names, nonLogical, err = buildAndOptimizeLogicalPlanRound(
				ctx,
				sctx,
				node,
				is,
				hintProcessor,
				&checked,
				&optimizeStarted,
				&beginOpt,
				needRestoreLogicalPlanCtx,
				&bestPlan,
				&bestNames,
				&bestCost,
				&bestLogicalPlanCtx,
				round.adjustFlag,
			)
		}()
		if err != nil {
			// Alternative rounds are optional optimizations. If one fails,
			// log and continue — the first round's plan is still valid in
			// the general case. fts-like-fallback is the exception: the
			// first round's plan may have been discarded as non-executable,
			// so we remember the last alt-round error in case bestPlan
			// remains nil after the loop.
			logutil.BgLogger().Warn("alternative logical plan round failed",
				zap.String("round", round.name),
				zap.Error(err))
			lastAltRoundErr = err
			continue
		}
		if nonLogical {
			return p, names, 0, nil
		}
	}
	if bestPlan == nil {
		if lastAltRoundErr != nil {
			// No valid plan from any round. Surface the most recent alt-round
			// error rather than the generic sentinel — typically this is the
			// fts-like-fallback round reporting why MATCH...AGAINST cannot be
			// rewritten (unsupported search string, etc.).
			return nil, nil, 0, lastAltRoundErr
		}
		return nil, nil, 0, errors.New("failed to build logical plan")
	}
	if needRestoreLogicalPlanCtx {
		restoreLogicalPlanBuildCtx(sessVars, bestLogicalPlanCtx)
	}
	return bestPlan, bestNames, bestCost, nil
}

// OptimizeExecStmt to handle the "execute" statement
func OptimizeExecStmt(ctx context.Context, sctx sessionctx.Context,
	execAst *resolve.NodeW, is infoschema.InfoSchema) (base.Plan, types.NameSlice, error) {
	builder := planBuilderPool.Get().(*core.PlanBuilder)
	defer planBuilderPool.Put(builder.ResetForReuse())
	pctx := sctx.GetPlanCtx()
	builder.Init(pctx, is, nil)

	p, err := buildLogicalPlan(ctx, pctx, execAst, builder)
	if err != nil {
		return nil, nil, err
	}
	exec, ok := p.(*core.Execute)
	if !ok {
		return nil, nil, errors.Errorf("invalid result plan type, should be Execute")
	}
	plan, names, err := core.GetPlanFromPlanCache(ctx, sctx, false, is, exec.PrepStmt, exec.Params)
	if err != nil {
		return nil, nil, err
	}
	exec.Plan = plan
	exec.SetOutputNames(names)
	exec.Stmt = exec.PrepStmt.PreparedAst.Stmt
	return exec, names, nil
}

func buildLogicalPlan(ctx context.Context, sctx planctx.PlanContext, node *resolve.NodeW, builder *core.PlanBuilder) (base.Plan, error) {
	sctx.GetSessionVars().PlanID.Store(0)
	sctx.GetSessionVars().PlanColumnID.Store(0)
	sctx.GetSessionVars().MapScalarSubQ = nil
	sctx.GetSessionVars().MapHashCode2UniqueID4ExtendedCol = nil

	failpoint.Inject("mockRandomPlanID", func() {
		sctx.GetSessionVars().PlanID.Store(rand.Int31n(1000)) // nolint:gosec
	})

	// reset fields about rewrite
	sctx.GetSessionVars().RewritePhaseInfo.Reset()
	beginRewrite := time.Now()
	p, err := builder.Build(ctx, node)
	if err != nil {
		return nil, err
	}
	sctx.GetSessionVars().RewritePhaseInfo.DurationRewrite = time.Since(beginRewrite)
	if exec, ok := p.(*core.Execute); ok && exec.PrepStmt != nil {
		sctx.GetSessionVars().StmtCtx.Tables = core.GetDBTableInfo(exec.PrepStmt.VisitInfos)
	} else {
		sctx.GetSessionVars().StmtCtx.Tables = core.GetDBTableInfo(builder.GetVisitInfo())
	}
	return p, nil
}

// setVarHintChecker checks whether the variable name in set_var hint is valid.
func setVarHintChecker(varName, hint string) (ok bool, warning error) {
	sysVar := variable.GetSysVar(varName)
	if sysVar == nil { // no such a variable
		return false, plannererrors.ErrUnresolvedHintName.FastGenByArgs(varName, hint)
	}
	// SET_VAR applies after Preprocess, so toggling FOR SHARE mode variables here
	// would desynchronize statement lock mode from Preprocess validation and privileges.
	if sysVar.Name == vardef.TiDBEnableSelectForShare || sysVar.Name == vardef.TiDBEnableSharedLockPromotion {
		return false, plannererrors.ErrNotHintUpdatable.FastGenByArgs(varName)
	}
	if !sysVar.IsHintUpdatableVerified {
		warning = plannererrors.ErrNotHintUpdatable.FastGenByArgs(varName)
	}
	return true, warning
}

func hypoIndexChecker(ctx context.Context, is infoschema.InfoSchema) func(db, tbl, col ast.CIStr) (colOffset int, err error) {
	return func(db, tbl, col ast.CIStr) (colOffset int, err error) {
		t, err := is.TableByName(ctx, db, tbl)
		if err != nil {
			return 0, errors.NewNoStackErrorf("table '%v.%v' doesn't exist", db, tbl)
		}
		for i, tblCol := range t.Cols() {
			if tblCol.Name.L == col.L {
				return i, nil
			}
		}
		return 0, errors.NewNoStackErrorf("can't find column %v in table %v.%v", col, db, tbl)
	}
}

// queryPlanCost returns the plan cost of this node, which is mainly for the Index Advisor.
func queryPlanCost(sctx sessionctx.Context, stmt ast.StmtNode) (float64, error) {
	nodeW := resolve.NewNodeW(stmt)
	plan, _, err := Optimize(context.Background(), sctx, nodeW, sctx.GetLatestInfoSchema().(infoschema.InfoSchema))
	if err != nil {
		return 0, err
	}
	pp, ok := plan.(base.PhysicalPlan)
	if !ok {
		return 0, errors.Errorf("plan is not a physical plan: %T", plan)
	}
	return core.GetPlanCost(pp, property.RootTaskType, costusage.NewDefaultPlanCostOption())
}

func calculatePlanDigestFunc(sctx sessionctx.Context, stmt ast.StmtNode) (planDigest string, err error) {
	ret := &core.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmt)
	err = core.Preprocess(
		context.Background(),
		sctx,
		nodeW,
		core.WithPreprocessorReturn(ret),
		core.InitTxnContextProvider,
	)
	if err != nil {
		return "", err
	}

	p, _, err := Optimize(context.Background(), sctx, nodeW, sctx.GetLatestInfoSchema().(infoschema.InfoSchema))
	if err != nil {
		return "", err
	}
	flat := core.FlattenPhysicalPlan(p, false)
	_, digest := core.NormalizeFlatPlan(flat)
	return digest.String(), nil
}

func recordRelevantOptVarsAndFixes(sctx sessionctx.Context, stmt ast.StmtNode) (varNames []string, fixIDs []uint64, err error) {
	sctx.GetSessionVars().ResetRelevantOptVarsAndFixes(true)
	defer sctx.GetSessionVars().ResetRelevantOptVarsAndFixes(false)
	ret := &core.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmt)
	err = core.Preprocess(
		context.Background(),
		sctx,
		nodeW,
		core.WithPreprocessorReturn(ret),
		core.InitTxnContextProvider,
	)
	if err != nil {
		return nil, nil, err
	}

	_, _, err = Optimize(context.Background(), sctx, nodeW, sctx.GetLatestInfoSchema().(infoschema.InfoSchema))
	if err != nil {
		return nil, nil, err
	}

	for varName := range sctx.GetSessionVars().RelevantOptVars {
		varNames = append(varNames, varName)
	}
	sort.Strings(varNames)

	for fixID := range sctx.GetSessionVars().RelevantOptFixes {
		fixIDs = append(fixIDs, fixID)
	}
	sort.Slice(fixIDs, func(i, j int) bool {
		return fixIDs[i] < fixIDs[j]
	})
	return
}

func genBriefPlanWithSCtx(sctx sessionctx.Context, stmt ast.StmtNode) (planDigest, planHintStr string, planText [][]string, err error) {
	ret := &core.PreprocessorReturn{}
	nodeW := resolve.NewNodeW(stmt)
	if err = core.Preprocess(context.Background(), sctx, nodeW,
		core.WithPreprocessorReturn(ret), core.InitTxnContextProvider,
	); err != nil {
		return "", "", nil, err
	}

	p, _, err := Optimize(context.Background(), sctx, nodeW, sctx.GetLatestInfoSchema().(infoschema.InfoSchema))
	if err != nil {
		return "", "", nil, err
	}
	flat := core.FlattenPhysicalPlan(p, false)
	_, digest := core.NormalizeFlatPlan(flat)
	sctx.GetSessionVars().StmtCtx.IgnoreExplainIDSuffix = true // ignore operatorID to make the output simpler
	plan := core.ExplainFlatPlanInRowFormat(flat, types.ExplainFormatBrief, false, nil)
	hints := core.GenHintsFromFlatPlan(flat)

	return digest.String(), hint.RestoreOptimizerHints(hints), plan, nil
}

func planIDFunc(plan any) (planID int, ok bool) {
	if p, ok := plan.(base.Plan); ok {
		return p.ID(), true
	}
	return 0, false
}

func init() {
	core.OptimizeAstNode = optimizeCache
	core.OptimizeAstNodeNoCache = optimizeNoCache
	indexadvisor.QueryPlanCostHook = queryPlanCost
	bindinfo.GetBindingHandle = func(sctx sessionctx.Context) bindinfo.BindingHandle {
		dom := domain.GetDomain(sctx)
		if dom == nil {
			return nil
		}
		return dom.BindingHandle()
	}
	bindinfo.CalculatePlanDigest = calculatePlanDigestFunc
	bindinfo.RecordRelevantOptVarsAndFixes = recordRelevantOptVarsAndFixes
	bindinfo.GenBriefPlanWithSCtx = genBriefPlanWithSCtx
	stmtctx.PlanIDFunc = planIDFunc
}

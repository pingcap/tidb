// Copyright 2022 PingCAP, Inc.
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

package core

import (
	"context"
	"math"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	core_metrics "github.com/pingcap/tidb/pkg/planner/core/metrics"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn/staleread"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/chunk"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// PlanCacheKeyTestIssue43667 is only for test.
type PlanCacheKeyTestIssue43667 struct{}

// PlanCacheKeyTestIssue46760 is only for test.
type PlanCacheKeyTestIssue46760 struct{}

// PlanCacheKeyTestIssue47133 is only for test.
type PlanCacheKeyTestIssue47133 struct{}

// PlanCacheKeyTestClone is only for test.
type PlanCacheKeyTestClone struct{}

// PlanCacheKeyEnableInstancePlanCache is only for test.
type PlanCacheKeyEnableInstancePlanCache struct{}

const planCacheHintOnlyNoHintReason = "plan cache strategy is hint_only and use_plan_cache hint is absent"

func containUsePlanCacheHintInPreparedSQLOrBinding(stmt *PlanCacheStmt, matchedBinding *bindinfo.Binding, bindingMatched bool) bool {
	if stmt.HasUsePlanCacheHint {
		return true
	}
	return bindingMatched &&
		matchedBinding != nil &&
		matchedBinding.Hint != nil &&
		matchedBinding.Hint.ContainTableHint(hint.HintUsePlanCache)
}

// SetParameterValuesIntoSCtx sets these parameters into session context.
func SetParameterValuesIntoSCtx(sctx base.PlanContext, isNonPrep bool, markers []ast.ParamMarkerExpr, params []expression.Expression) error {
	vars := sctx.GetSessionVars()
	vars.PlanCacheParams.Reset()
	for i, usingParam := range params {
		var (
			val types.Datum
			err error
		)
		val, err = usingParam.Eval(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
		if err != nil {
			return err
		}
		if isGetVarBinaryLiteral(sctx, usingParam) {
			binVal, convErr := val.ToBytes()
			if convErr != nil {
				return convErr
			}
			val.SetBinaryLiteral(binVal)
		}
		if markers != nil {
			param := markers[i].(*driver.ParamMarkerExpr)
			param.Datum = val
			param.InExecute = true
		}
		vars.PlanCacheParams.Append(val)
	}
	vars.PlanCacheParams.SetForNonPrepCache(isNonPrep)
	return nil
}

func planCachePreprocess(ctx context.Context, sctx sessionctx.Context, isNonPrepared bool, is infoschema.InfoSchema, stmt *PlanCacheStmt, params []expression.Expression) error {
	vars := sctx.GetSessionVars()
	stmtAst := stmt.PreparedAst
	vars.StmtCtx.StmtType = stmtAst.StmtType

	// step 1: check parameter number
	if len(stmt.Params) != len(params) {
		return errors.Trace(plannererrors.ErrWrongParamCount)
	}

	// step 2: set parameter values
	if err := SetParameterValuesIntoSCtx(sctx.GetPlanCtx(), isNonPrepared, stmt.Params, params); err != nil {
		return errors.Trace(err)
	}

	// step 3: add metadata lock and check each table's schema version
	schemaNotMatch := false
	metadataLockFailed := false
	baseIS, mdlTables, noTempIS := infoschema.UnwrapBaseInfoSchemaWithoutTempTables(is)
	canReuseBaseTables := noTempIS &&
		vars.SnapshotInfoschema == nil &&
		!vars.TxnCtx.IsStaleness &&
		len(stmt.dbName) > 0 &&
		len(stmt.cachedRawTables) == len(stmt.dbName) &&
		stmt.cachedBaseISVer == baseIS.SchemaMetaVersion() &&
		infoschema.SameSnapshotForPlanCache(baseIS, stmt.cachedBaseIS)
	// Clear the statement-owned map before rebuilding it to handle table ID swaps
	// and avoid allocating a new map for every execution.
	relateVersion := stmt.RelateVersion
	clear(relateVersion)
	for i := range stmt.dbName {
		var tbl table.Table
		var err error
		if canReuseBaseTables {
			if mdlTables != nil {
				if mdlTbl, ok := mdlTables.TableByName(ctx, stmt.dbName[i], stmt.tblName[i]); ok {
					tbl = mdlTbl
				} else {
					tbl = stmt.cachedRawTables[i]
				}
			} else {
				tbl = stmt.cachedRawTables[i]
			}
		} else {
			tbl, err = is.TableByName(ctx, stmt.dbName[i], stmt.tblName[i])
			if err != nil {
				return plannererrors.ErrSchemaChanged.GenWithStack("Schema change caused error: %s", err.Error())
			}
		}
		// newTbl is the 'should be used' table info for this execution.
		newTbl, err := tryLockMDLAndUpdateSchemaIfNecessary(ctx, sctx.GetPlanCtx(), stmt.dbName[i], tbl, is)
		if err != nil {
			logutil.BgLogger().Warn("meet error during tryLockMDLAndUpdateSchemaIfNecessary", zap.String("table name", tbl.Meta().Name.String()), zap.Error(err))
			// Invalid the cache key related fields to avoid using plan cache.
			relateVersion[tbl.Meta().ID] = math.MaxUint64
			schemaNotMatch = true
			metadataLockFailed = true
			continue
		}
		// A table name may resolve to a different ID after RENAME TABLE even if the revision is the same.
		if stmt.tbls[i].Meta().ID != newTbl.Meta().ID || stmt.tbls[i].Meta().Revision != newTbl.Meta().Revision {
			schemaNotMatch = true
		}
		// Update the cache key related fields.
		stmt.tbls[i] = newTbl
		relateVersion[newTbl.Meta().ID] = newTbl.Meta().Revision
	}
	if !canReuseBaseTables && noTempIS && !schemaNotMatch && !metadataLockFailed &&
		vars.SnapshotInfoschema == nil && !vars.TxnCtx.IsStaleness &&
		len(stmt.dbName) > 0 && len(stmt.tbls) == len(stmt.dbName) {
		allCacheable := true
		for i, tbl := range stmt.tbls {
			if tbl == nil || tbl.Meta().IsView() || !tbl.Type().IsNormalTable() ||
				tbl.Meta().State != model.StatePublic || tbl.Meta().Name.L != stmt.tblName[i].L {
				allCacheable = false
				break
			}
		}
		if allCacheable {
			if cap(stmt.cachedRawTables) < len(stmt.tbls) {
				stmt.cachedRawTables = make([]table.Table, len(stmt.tbls))
			} else {
				stmt.cachedRawTables = stmt.cachedRawTables[:len(stmt.tbls)]
			}
			if mdlTables == nil {
				copy(stmt.cachedRawTables, stmt.tbls)
			} else {
				for i := range stmt.tbls {
					baseTbl, err := baseIS.TableByName(ctx, stmt.dbName[i], stmt.tblName[i])
					if err != nil || baseTbl == nil || baseTbl.Meta().IsView() || !baseTbl.Type().IsNormalTable() ||
						baseTbl.Meta().State != model.StatePublic || baseTbl.Meta().Name.L != stmt.tblName[i].L {
						allCacheable = false
						break
					}
					stmt.cachedRawTables[i] = baseTbl
				}
			}
		}
		if allCacheable {
			stmt.cachedBaseIS = baseIS
			stmt.cachedBaseISVer = baseIS.SchemaMetaVersion()
			stmt.cachedNoMaskingPolicies = false
		} else {
			stmt.cachedBaseIS = nil
			stmt.cachedBaseISVer = 0
			stmt.cachedRawTables = stmt.cachedRawTables[:0]
			stmt.cachedNoMaskingPolicies = false
		}
	} else if !noTempIS || schemaNotMatch || metadataLockFailed {
		stmt.cachedBaseIS = nil
		stmt.cachedBaseISVer = 0
		stmt.cachedRawTables = stmt.cachedRawTables[:0]
		stmt.cachedNoMaskingPolicies = false
		stmt.schemaReadOnlyDBsCached = false
		stmt.schemaReadOnlyDBs = stmt.schemaReadOnlyDBs[:0]
	}

	// An unnamed ALTER DATABASE is rebound to CurrentDB when its plan is built.
	// Reprocess it on every execution because USE does not change the schema version.
	alterDefaultDatabase := false
	if alterDatabaseStmt, ok := stmtAst.Stmt.(*ast.AlterDatabaseStmt); ok {
		alterDefaultDatabase = alterDatabaseStmt.AlterDefaultDatabase
	}
	schemaChanged := schemaNotMatch || stmt.SchemaVersion != is.SchemaMetaVersion()

	// step 4: check schema version and session-dependent targets
	if schemaChanged || alterDefaultDatabase {
		// Clear reusable point-get state before preprocessing again. Schema
		// changes may invalidate it; an unnamed ALTER DATABASE has no point-get
		// plan but shares this reprocessing path because its target is CurrentDB.
		stmt.PointGet.Executor = nil
		stmt.PointGet.ColumnInfos = nil
		stmt.cachedBaseIS = nil
		stmt.cachedBaseISVer = 0
		stmt.cachedRawTables = stmt.cachedRawTables[:0]
		stmt.cachedNoMaskingPolicies = false
		stmt.schemaReadOnlyDBsCached = false
		stmt.schemaReadOnlyDBs = stmt.schemaReadOnlyDBs[:0]
		// Reprocessing after a schema change refreshes resolved table references.
		// For example, a prepared UPDATE must not retain column information for a
		// column that is no longer public. Reprocessing an unnamed ALTER DATABASE
		// instead refreshes its session-dependent target even without a schema change.
		ret := &PreprocessorReturn{InfoSchema: is}
		nodeW := resolve.NewNodeW(stmtAst.Stmt)
		err := Preprocess(ctx, sctx, nodeW, InPrepare, WithPreprocessorReturn(ret), func(p *preprocessor) {
			// Multi-delete targets keep PREPARE's binding after USE, including
			// the read-only check performed during schema-change preprocessing.
			p.readOnlyDefaultDB = stmt.StmtDB
		})
		if err != nil {
			if !schemaChanged || infoschema.ErrSchemaInReadOnlyMode.Equal(err) || plannererrors.ErrNotSupportedYet.Equal(err) {
				return err
			}
			return plannererrors.ErrSchemaChanged.GenWithStack("Schema change caused error: %s", err.Error())
		}
		stmt.ResolveCtx = nodeW.GetResolveContext()
		stmt.SchemaVersion = is.SchemaMetaVersion()
	} else {
		// Re-apply tidb_enable_noop_functions for prepared/cached statements when
		// schema didn't change. For ordinary statements without SQL_CALC_FOUND_ROWS,
		// this only does a few type switches on the root AST node and returns nil
		// with zero allocations and no AST walk.
		if err := revalidateSQLCalcFoundRows(sctx, stmtAst.Stmt); err != nil {
			return err
		}
	}
	// A privilege revocation or SET ROLE does not change the schema version.
	// Recheck the resolved targets on every execution, including cache misses.
	// A statement that neither writes nor locks has no target to recheck, and
	// that does not change between executions: do not walk it every time.
	if stmt.schemaReadOnlyTarget == schemaReadOnlyTargetUnknown {
		stmt.schemaReadOnlyTarget = schemaReadOnlyTargetAbsent
		if stmtMayHaveSchemaReadOnlyTarget(stmtAst.Stmt) {
			stmt.schemaReadOnlyTarget = schemaReadOnlyTargetPresent
		}
	}
	if stmt.schemaReadOnlyTarget == schemaReadOnlyTargetPresent {
		if noTempIS && stmt.schemaReadOnlyDBsCached {
			for _, dbName := range stmt.schemaReadOnlyDBs {
				if err := checkSchemaReadOnlyWithIS(sctx, is, dbName); err != nil {
					return err
				}
			}
		} else {
			readOnlyResolveCtx := resolve.NewContext()
			for _, tableName := range stmt.ResolveCtx.GetTableNames() {
				readOnlyResolveCtx.AddTableName(tableName)
			}
			readOnlyChecker := &schemaReadOnlyChecker{
				preprocessor: &preprocessor{
					sctx:               sctx,
					resolveCtx:         readOnlyResolveCtx,
					readOnlyDefaultDB:  stmt.StmtDB,
					PreprocessorReturn: &PreprocessorReturn{InfoSchema: is},
				},
				collectDBs: noTempIS,
			}
			ast.Walk(stmtAst.Stmt, readOnlyChecker)
			if readOnlyChecker.err != nil {
				return readOnlyChecker.err
			}
			if noTempIS && !readOnlyChecker.uncacheable && !readOnlyChecker.sawLocalTempReadOnlyTarget {
				stmt.schemaReadOnlyDBs = readOnlyChecker.collectedDBs
				stmt.schemaReadOnlyDBsCached = true
			}
		}
	}

	stmt.snapshotVersion = nil
	cacheEnabled := vars.EnablePreparedPlanCache
	if isNonPrepared {
		cacheEnabled = vars.EnableNonPreparedPlanCache
	}
	if stmt.StmtCacheable && cacheEnabled && !metadataLockFailed && vars.IsIsolation(ast.RepeatableRead) && !stmt.ForUpdateRead && IsReadOnly(stmtAst.Stmt, vars) {
		stmt.snapshotVersion = planCacheSnapshotVersions(ctx, is, stmt)
	}

	// step 5: handle expiration
	// If the lastUpdateTime less than expiredTimeStamp4PC,
	// it means other sessions have executed 'admin flush instance plan_cache'.
	// So we need to clear the current session's plan cache.
	// And update lastUpdateTime to the newest one.
	expiredTimeStamp4PC := domain.GetDomain(sctx).ExpiredTimeStamp4PC()
	if stmt.StmtCacheable && expiredTimeStamp4PC.Compare(vars.LastUpdateTime4PC) > 0 {
		sctx.GetSessionPlanCache().DeleteAll()
		vars.LastUpdateTime4PC = expiredTimeStamp4PC
	}

	// step 6: initialize the tableInfo2UnionScan, which indicates which tables are dirty.
	for _, tbl := range stmt.tbls {
		tblInfo := tbl.Meta()
		if plannerutil.TableHasDirtyContent(sctx.GetPlanCtx(), tblInfo) {
			if vars.StmtCtx.TblInfo2UnionScan == nil {
				vars.StmtCtx.TblInfo2UnionScan = make(map[*model.TableInfo]bool)
			}
			vars.StmtCtx.TblInfo2UnionScan[tblInfo] = true
		}
	}

	return nil
}

// planCacheSnapshotVersions records the table revisions in the transaction's
// original schema, before the session's MDL table overrides are applied.
func planCacheSnapshotVersions(ctx context.Context, is infoschema.InfoSchema, stmt *PlanCacheStmt) map[int64]uint64 {
	baseIS, _, noTempIS := infoschema.UnwrapBaseInfoSchemaWithoutTempTables(is)
	if !noTempIS {
		for {
			extended, ok := is.(*infoschema.SessionExtendedInfoSchema)
			if !ok {
				break
			}
			is = extended.InfoSchema
		}
	} else {
		is = baseIS
	}
	if is == nil || len(stmt.tbls) == 0 || len(stmt.tbls) != len(stmt.RelateVersion) {
		return nil
	}
	if noTempIS && stmt.cachedBaseISVer == is.SchemaMetaVersion() &&
		len(stmt.cachedRawTables) == len(stmt.tbls) &&
		infoschema.SameSnapshotForPlanCache(is, stmt.cachedBaseIS) {
		if !stmt.cachedNoMaskingPolicies {
			if !infoschema.MaskingPoliciesLoaded(is) {
				return nil
			}
			if hasPolicies, err := is.HasMaskingPolicies(ctx); err != nil || hasPolicies {
				return nil
			}
			stmt.cachedNoMaskingPolicies = true
		}
		allSameRev := true
		for i, tbl := range stmt.tbls {
			snapTbl := stmt.cachedRawTables[i]
			if tbl.Meta().IsView() || !tbl.Type().IsNormalTable() || snapTbl.Meta().ID != tbl.Meta().ID {
				allSameRev = false
				break
			}
			rev, ok := stmt.RelateVersion[tbl.Meta().ID]
			if !ok || snapTbl.Meta().Revision != rev {
				allSameRev = false
				break
			}
		}
		if allSameRev {
			return stmt.RelateVersion
		}
	}
	// Policy DDL changes the global schema version without changing the table
	// revision. Keep that version in the key when policies exist. Deriving a
	// cache key must not load policy metadata, so cold policy state also falls
	// back to the global version.
	if !infoschema.MaskingPoliciesLoaded(is) {
		return nil
	}
	if hasPolicies, err := is.HasMaskingPolicies(ctx); err != nil || hasPolicies {
		return nil
	}

	versions := make(map[int64]uint64, len(stmt.tbls))
	for i, tbl := range stmt.tbls {
		if tbl.Meta().IsView() || !tbl.Type().IsNormalTable() {
			return nil
		}
		snapshotTable, err := is.TableByName(ctx, stmt.dbName[i], tbl.Meta().Name)
		if err != nil || snapshotTable.Meta().ID != tbl.Meta().ID {
			return nil
		}
		if _, ok := stmt.RelateVersion[tbl.Meta().ID]; !ok {
			return nil
		}
		versions[snapshotTable.Meta().ID] = snapshotTable.Meta().Revision
	}
	return versions
}

// GetPlanFromPlanCache is the entry point of Plan Cache.
// It tries to get a valid cached plan from plan cache.
// If there is no such a plan, it'll call the optimizer to generate a new one.
// isNonPrepared indicates whether to use the non-prepared plan cache or the prepared plan cache.
func GetPlanFromPlanCache(ctx context.Context, sctx sessionctx.Context,
	isNonPrepared bool, is infoschema.InfoSchema, stmt *PlanCacheStmt,
	params []expression.Expression) (plan base.Plan, names []*types.FieldName, err error) {
	if err := planCachePreprocess(ctx, sctx, isNonPrepared, is, stmt, params); err != nil {
		return nil, nil, err
	}

	sessVars := sctx.GetSessionVars()
	stmtCtx := sessVars.StmtCtx
	cacheEnabled := false
	var (
		matchedBinding *bindinfo.Binding
		bindingMatched bool
	)
	if isNonPrepared {
		stmtCtx.SetCacheType(contextutil.SessionNonPrepared)
		cacheEnabled = sessVars.EnableNonPreparedPlanCache // plan-cache might be disabled after prepare.
	} else {
		stmtCtx.SetCacheType(contextutil.SessionPrepared)
		cacheEnabled = sessVars.EnablePreparedPlanCache
	}
	if cacheEnabled && stmt.UncacheableReason == "" &&
		sessVars.PlanCacheStrategy == vardef.TiDBPlanCacheStrategyHintOnly &&
		!stmt.HasUsePlanCacheHint {
		if stmt.PreparedAst != nil {
			matchedBinding, bindingMatched, _ = bindinfo.MatchSQLBindingWithCache(sctx, stmt.PreparedAst.Stmt, &stmt.BindingInfo)
		}
		if !containUsePlanCacheHintInPreparedSQLOrBinding(stmt, matchedBinding, bindingMatched) {
			cacheEnabled = false
			stmtCtx.WarnSkipPlanCache(planCacheHintOnlyNoHintReason)
		}
	}
	if stmt.StmtCacheable && cacheEnabled && !stmtCtx.IgnoreCalcFoundRows {
		stmtCtx.EnablePlanCache()
	}
	if stmt.UncacheableReason != "" {
		stmtCtx.WarnSkipPlanCache(stmt.UncacheableReason)
	}

	var cacheKey, binding, reason string
	var cacheable bool
	if stmtCtx.UseCache() {
		cacheKey, binding, cacheable, reason, err = newPlanCacheKeyWithMatchedBinding(sctx, stmt, matchedBinding, bindingMatched)
		if err != nil {
			return nil, nil, err
		}
		if !cacheable {
			stmtCtx.SetSkipPlanCache(reason)
		}
	}

	paramTypes := parseParamTypes(sctx, params)
	if stmtCtx.UseCache() {
		plan, outputCols, stmtHints, lockTableIDs, hit := lookupPlanCache(ctx, sctx, cacheKey, paramTypes)
		if hit && instancePlanCacheEnabled(ctx) {
			plan, hit = clonePlanForInstancePlanCache(ctx, sctx, stmt, plan)
		}
		if hit {
			if plan, ok, err := adjustCachedPlan(ctx, sctx, plan, stmtHints, lockTableIDs, isNonPrepared, binding, is, stmt); err != nil || ok {
				return plan, outputCols, err
			}
		}
	}

	return generateNewPlan(ctx, sctx, isNonPrepared, is, stmt, cacheKey, binding, paramTypes)
}

func clonePlanForInstancePlanCache(ctx context.Context, sctx sessionctx.Context,
	stmt *PlanCacheStmt, plan base.Plan) (clonedPlan base.Plan, ok bool) {
	defer func(begin time.Time) {
		if ok {
			core_metrics.GetPlanCacheCloneDuration().Observe(time.Since(begin).Seconds())
		}
	}(time.Now())
	fastPoint := stmt.PointGet.Executor != nil // this case is specially handled
	pointPlan, isPoint := plan.(*physicalop.PointGetPlan)
	if fastPoint && isPoint { // special optimization for fast point plans
		if stmt.PointGet.FastPlan == nil {
			stmt.PointGet.FastPlan = new(physicalop.PointGetPlan)
		}
		FastClonePointGetForPlanCache(sctx.GetPlanCtx(), pointPlan, stmt.PointGet.FastPlan)
		clonedPlan = stmt.PointGet.FastPlan
	} else {
		clonedPlan, ok = plan.CloneForPlanCache(sctx.GetPlanCtx())
		if !ok { // clone the value to solve concurrency problem
			return nil, false
		}
	}
	if intest.InTest && ctx.Value(PlanCacheKeyTestClone{}) != nil {
		ctx.Value(PlanCacheKeyTestClone{}).(func(plan, cloned base.Plan))(plan, clonedPlan)
	}
	return clonedPlan, true
}

func instancePlanCacheEnabled(ctx context.Context) bool {
	if intest.InTest && ctx.Value(PlanCacheKeyEnableInstancePlanCache{}) != nil {
		return true
	}
	enableInstancePlanCache := vardef.EnableInstancePlanCache.Load()
	return enableInstancePlanCache
}

func lookupPlanCache(ctx context.Context, sctx sessionctx.Context, cacheKey string,
	paramTypes []*types.FieldType) (plan base.Plan, outputCols types.NameSlice, stmtHints *hint.StmtHints, lockTableIDs map[int64]struct{}, hit bool) {
	useInstanceCache := instancePlanCacheEnabled(ctx)
	defer func(begin time.Time) {
		if hit {
			core_metrics.GetPlanCacheLookupDuration(useInstanceCache).Observe(time.Since(begin).Seconds())
		}
	}(time.Now())
	var v any
	if useInstanceCache {
		v, hit = domain.GetDomain(sctx).GetInstancePlanCache().Get(cacheKey, paramTypes)
	} else {
		v, hit = sctx.GetSessionPlanCache().Get(cacheKey, paramTypes)
	}
	if !hit {
		return nil, nil, nil, nil, false
	}
	pcv := v.(*PlanCacheValue)
	sctx.GetSessionVars().PlanCacheValue = pcv
	return pcv.Plan, pcv.OutputColumns, pcv.StmtHints, pcv.lockTableIDs, true
}

func adjustCachedPlan(ctx context.Context, sctx sessionctx.Context,
	plan base.Plan, stmtHints *hint.StmtHints, lockTableIDs map[int64]struct{}, isNonPrepared bool,
	bindSQL string, is infoschema.InfoSchema, stmt *PlanCacheStmt) (
	base.Plan, bool, error) {
	sessVars := sctx.GetSessionVars()
	stmtCtx := sessVars.StmtCtx
	if err := checkPreparedPriv(ctx, sctx, stmt, is); err != nil {
		return nil, false, err
	}
	if cached, ok := sessVars.PlanCacheValue.(*PlanCacheValue); ok {
		if err := checkCachedMaskingPolicyAccess(ctx, sctx, is, cached.maskingPolicyChecks); err != nil {
			return nil, false, err
		}
	}
	reusable, err := physicalop.PinAndCheckCachedPlanFKTables(ctx, sctx.GetPlanCtx(), is, plan)
	if err != nil {
		return nil, false, err
	}
	if !reusable {
		return nil, false, nil
	}
	if !RebuildPlan4CachedPlan(plan) {
		return nil, false, nil
	}
	// Keep cached metadata immutable when the statement context is cleared for the next execution.
	clear(stmtCtx.LockTableIDs)
	if len(lockTableIDs) > 0 && stmtCtx.LockTableIDs == nil {
		stmtCtx.LockTableIDs = make(map[int64]struct{}, len(lockTableIDs))
	}
	for tableID := range lockTableIDs {
		stmtCtx.LockTableIDs[tableID] = struct{}{}
	}
	sessVars.FoundInPlanCache = true
	if len(bindSQL) > 0 { // We're using binding, set this to true.
		sessVars.FoundInBinding = true
	}
	if metrics.ResettablePlanCacheCounterFortTest {
		metrics.PlanCacheCounter.WithLabelValues("prepare").Inc()
	} else {
		core_metrics.GetPlanCacheHitCounter(isNonPrepared).Inc()
	}
	stmtCtx.SetPlanDigest(stmt.NormalizedPlan, stmt.PlanDigest)
	stmtCtx.StmtHints = *stmtHints
	return plan, true, nil
}

// preparedMultiDeleteDBKey carries the statement's default database through planning.
type preparedMultiDeleteDBKey struct{}

// generateNewPlan call the optimizer to generate a new plan for current statement
// and try to add it to cache
func generateNewPlan(ctx context.Context, sctx sessionctx.Context, isNonPrepared bool, is infoschema.InfoSchema,
	stmt *PlanCacheStmt, cacheKey, binding string, paramTypes []*types.FieldType) (base.Plan, []*types.FieldName, error) {
	stmtAst := stmt.PreparedAst
	sessVars := sctx.GetSessionVars()
	stmtCtx := sessVars.StmtCtx

	core_metrics.GetPlanCacheMissCounter(isNonPrepared).Inc()
	nodeW := resolve.NewNodeWWithCtx(stmtAst.Stmt, stmt.ResolveCtx)
	stmtNode := stmtAst.Stmt
	// TODO: Preserve the prepared database through TRACE's delayed child execution.
	// Follow up in https://github.com/pingcap/tidb/issues/74366 (master first, then release-8.5).
	if explainStmt, ok := stmtNode.(*ast.ExplainStmt); ok {
		stmtNode = explainStmt.Stmt
	}
	if deleteStmt, ok := stmtNode.(*ast.DeleteStmt); ok && deleteStmt.Tables != nil {
		ctx = context.WithValue(ctx, preparedMultiDeleteDBKey{}, stmt.StmtDB)
	}
	p, names, err := OptimizeAstNodeNoCache(ctx, sctx, nodeW, is)
	if err != nil {
		return nil, nil, err
	}

	// check whether this plan is cacheable.
	if stmtCtx.UseCache() {
		if cacheable, reason := isPlanCacheable(sctx.GetPlanCtx(), p, len(paramTypes), len(stmt.limits), stmt.hasSubquery); !cacheable {
			stmtCtx.SetSkipPlanCache(reason)
		}
	}

	// put this plan into the plan cache.
	// Skip caching SQL_CALC_FOUND_ROWS noop fallbacks so mode changes
	// (OFF/ON/WARN) and view-triggered fallbacks are always rechecked.
	if stmtCtx.UseCache() && !stmtCtx.IgnoreCalcFoundRows {
		stmt.NormalizedPlan, stmt.PlanDigest = NormalizePlan(p)
		cached := NewPlanCacheValue(sctx, stmt, cacheKey, binding, p, names, paramTypes, &stmtCtx.StmtHints)
		stmtCtx.SetPlan(p)
		stmtCtx.SetPlanDigest(stmt.NormalizedPlan, stmt.PlanDigest)
		if instancePlanCacheEnabled(ctx) {
			if cloned, ok := p.CloneForPlanCache(sctx.GetPlanCtx()); ok {
				// Clone this plan before putting it into the cache to avoid read-write DATA RACE. For example,
				// before this session finishes the execution, the next session has started cloning this plan.
				// Time:  | ------------------------------------------------------------------------------- |
				// Sess1: | put plan into cache | ----------- execution (might modify the plan) ----------- |
				// Sess2:                  | start | ------- hit this plan and clone it (DATA RACE) ------- |
				cached.Plan = cloned
				domain.GetDomain(sctx).GetInstancePlanCache().Put(cacheKey, cached, paramTypes)
			}
		} else {
			sctx.GetSessionPlanCache().Put(cacheKey, cached, paramTypes)
		}
		sctx.GetSessionVars().PlanCacheValue = cached
	}
	sessVars.FoundInPlanCache = false
	return p, names, err
}

// checkPreparedPriv checks the privilege of the prepared statement
func checkPreparedPriv(ctx context.Context, sctx sessionctx.Context, stmt *PlanCacheStmt, is infoschema.InfoSchema) error {
	if pm := privilege.GetPrivilegeManager(sctx); pm != nil {
		visitInfo := VisitInfo4PrivCheck(ctx, is, stmt.PreparedAst.Stmt, stmt.VisitInfos)
		if err := CheckPrivilege(sctx.GetSessionVars().ActiveRoles, pm, visitInfo); err != nil {
			return err
		}
	}
	err := CheckTableLock(sctx, is, stmt.VisitInfos)
	return err
}

// IsSafeToReusePointGetExecutor checks whether this is a PointGet Plan and safe to reuse its executor.
func IsSafeToReusePointGetExecutor(sctx sessionctx.Context, is infoschema.InfoSchema, stmt *PlanCacheStmt) bool {
	if staleread.IsStmtStaleness(sctx) {
		return false
	}
	// check auto commit
	if !IsAutoCommitTxn(sctx.GetSessionVars()) {
		return false
	}
	if stmt.SchemaVersion != is.SchemaMetaVersion() {
		return false
	}
	return true
}

// Copyright 2025 PingCAP, Inc.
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

package bindinfo

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	utilparser "github.com/pingcap/tidb/pkg/util/parser"
	"go.uber.org/zap"
)

// CalculatePlanDigest is used to get the plan digest of this SQL.
// This function will call the optimizer.
var CalculatePlanDigest func(sctx sessionctx.Context, stmt ast.StmtNode) (planDigest string, err error)

// RecordRelevantOptVarsAndFixes is used to get the relevant optimizer variables for this SQL.
// This function will call the optimizer.
var RecordRelevantOptVarsAndFixes func(sctx sessionctx.Context, stmt ast.StmtNode) (varNames []string, fixIDs []uint64, err error)

// GenBriefPlanWithSCtx generates the plan for the given SQL statement under the given session context.
// This function will call the optimizer, the output is same as "EXPLAIN FORMAT='brief' {SQL}".
// PlanHintStr is a set of hints to reproduce this plan, which is used to create binding.
// PlanText is the results of EXPLAIN of the current plan.
var GenBriefPlanWithSCtx func(sctx sessionctx.Context, stmt ast.StmtNode) (planDigest, planHintStr string, planText [][]string, err error)

// CheckBindingPrivileges checks SQL privileges and SEM restrictions without executing the statement.
var CheckBindingPrivileges func(sctx sessionctx.Context, stmt ast.StmtNode) error

// BindingPlanInfo contains the binding info and its corresponding plan execution info, which is used by
// "EXPLAIN EXPLORE <SQL>" to help users understand the historical plans for a specific SQL.
type BindingPlanInfo struct {
	*Binding

	// Info from StmtStats
	Plan                 string
	AvgLatency           float64
	ExecTimes            int64
	AvgScanRows          float64
	AvgReturnedRows      float64
	LatencyPerReturnRow  float64
	ScanRowsPerReturnRow float64

	// Recommendation
	Recommend string
	Reason    string
}

// BindingPlanEvolution represents a series of APIs that help manage bindings automatically.
type BindingPlanEvolution interface {
	// TODO: RecordHistPlansAsBindings records the history plans as bindings for qualified queries.

	// ExplorePlansForSQL explores plans for this SQL.
	ExplorePlansForSQL(stmtSCtx base.PlanContext, sqlOrDigest string, analyze bool) ([]*BindingPlanInfo, error)
}

type bindingAuto struct {
	sPool              util.DestroyableSessionPool
	planGenerator      PlanGenerator
	ruleBasedPredictor PlanPerfPredictor
	llmPredictor       PlanPerfPredictor
}

func newBindingAuto(sPool util.DestroyableSessionPool) BindingPlanEvolution {
	return &bindingAuto{
		sPool:              sPool,
		planGenerator:      &planGenerator{sPool: sPool},
		ruleBasedPredictor: new(ruleBasedPlanPerfPredictor),
		llmPredictor:       new(llmBasedPlanPerfPredictor),
	}
}

// ExplorePlansForSQL explores plans for the specified SQL.
// 1. get historical plan candidates.
// 2. generate new plan candidates.
// 3. score all historical and newly-generated plan candidates and recommend the best one.
func (ba *bindingAuto) ExplorePlansForSQL(stmtSCtx base.PlanContext, sqlOrDigest string, analyze bool) ([]*BindingPlanInfo, error) {
	currentDB := stmtSCtx.GetSessionVars().CurrentDB
	charset, collation := stmtSCtx.GetSessionVars().GetCharsetInfo()
	historicalPlans, err := ba.getBindingPlanInfo(stmtSCtx, currentDB, sqlOrDigest, charset, collation)
	if err != nil {
		return nil, err
	}

	generatedPlans, err := ba.planGenerator.Generate(stmtSCtx, currentDB, sqlOrDigest, charset, collation, stmtSCtx.GetSessionVars().EnableRedactLog, analyze)
	if err != nil {
		return nil, err
	}

	if analyze {
		if err := ba.runToGetExecInfo(stmtSCtx, generatedPlans); err != nil {
			return nil, err
		}
	}

	planCandidates := append(historicalPlans, generatedPlans...)
	ok, err := ba.fillRecommendation(planCandidates, ba.ruleBasedPredictor, "rule-based")
	if err != nil || ok { // error or hit any rule
		return planCandidates, err
	}
	_, err = ba.fillRecommendation(planCandidates, ba.llmPredictor, "LLM")
	return planCandidates, err
}

// callWithExploreSCtx keeps user SQL under the caller's authority while metadata
// queries retain the internal session's privileges.
func callWithExploreSCtx(pool util.DestroyableSessionPool, stmtSCtx base.PlanContext, f func(sessionctx.Context) error) error {
	return callWithSCtx(pool, false, func(sctx sessionctx.Context) (err error) {
		vars, callerVars := sctx.GetSessionVars(), stmtSCtx.GetSessionVars()
		// Privilege checks run without an executor's statement reset. Restore pending
		// SET_VAR hints before planning and our own hints before returning to the pool.
		restoreSetVars := func() error {
			for name, value := range vars.StmtCtx.SetVarHintRestore {
				if err := vars.SetSystemVar(name, value); err != nil {
					return err
				}
			}
			vars.StmtCtx.SetVarHintRestore = nil
			return nil
		}
		if err := restoreSetVars(); err != nil {
			return err
		}
		originalManager := privilege.GetPrivilegeManager(sctx)
		originalUser, originalRoles := vars.User, vars.ActiveRoles
		originalDB, originalInExplain := vars.CurrentDB, vars.StmtCtx.InExplainStmt
		defer func() {
			privilege.BindPrivilegeManager(sctx, originalManager)
			vars.User, vars.ActiveRoles = originalUser, originalRoles
			vars.CurrentDB, vars.StmtCtx.InExplainStmt = originalDB, originalInExplain
			if restoreErr := restoreSetVars(); err == nil {
				err = restoreErr
			}
		}()
		privilege.BindPrivilegeManager(sctx, privilege.GetPrivilegeManager(stmtSCtx))
		vars.User, vars.ActiveRoles = callerVars.User, callerVars.ActiveRoles
		// EXPLAIN also requires SHOW VIEW and checks access to nested views.
		vars.StmtCtx.InExplainStmt = true
		return f(sctx)
	})
}

func (ba *bindingAuto) checkSQLPrivileges(stmtSCtx base.PlanContext, db string, stmt ast.StmtNode) error {
	return callWithExploreSCtx(ba.sPool, stmtSCtx, func(sctx sessionctx.Context) error {
		vars := sctx.GetSessionVars()
		vars.CurrentDB = db
		err := CheckBindingPrivileges(sctx, stmt)
		if !plannererrors.ErrKeyDoesNotExist.Equal(err) || !stmtSCtx.GetSessionVars().UsePlanBaselines {
			return err
		}

		// A matching binding can make an invisible index usable. Retry the caller's
		// SQL with that setting, keeping its own index names and privilege checks.
		// The first build may have rewritten the AST.
		charset, collation := stmtSCtx.GetSessionVars().GetCharsetInfo()
		retry, parseErr := parser.New().ParseOneStmt(stmt.OriginalText(), charset, collation)
		if parseErr != nil {
			return parseErr
		}
		binding, matched, _ := MatchSQLBinding(sctx, retry)
		if !matched || binding.Hint == nil {
			return err
		}
		for _, h := range binding.Hint.GetStmtHints() {
			setVar, ok := h.HintData.(ast.HintSetVar)
			if !ok || !strings.EqualFold(setVar.VarName, vardef.TiDBOptUseInvisibleIndexes) {
				continue
			}
			// As in normal optimization, the binding overrides a conflicting SET_VAR.
			for _, callerHint := range hint.ExtractTableHintsFromStmtNode(retry, nil) {
				if v, ok := callerHint.HintData.(ast.HintSetVar); ok && strings.EqualFold(v.VarName, setVar.VarName) {
					callerHint.HintData = setVar
					return CheckBindingPrivileges(sctx, retry)
				}
			}
			old, setErr := vars.SetSystemVarWithOldStateAsRet(setVar.VarName, setVar.Value)
			if setErr != nil {
				return err
			}
			vars.StmtCtx.AddSetVarHintRestore(setVar.VarName, old)
			return CheckBindingPrivileges(sctx, retry)
		}
		return err
	})
}

// Templates and stale bindings may have no plan to collect privileges from.
// Check access even for missing tables, and SHOW VIEW for concrete views.
func checkBindingTablePrivileges(sctx base.PlanContext, defaultDB string, stmt ast.StmtNode) error {
	pm := privilege.GetPrivilegeManager(sctx)
	if pm == nil {
		return nil
	}
	vars := sctx.GetSessionVars()
	collector := templateTableCollector{defaultDB: ast.NewCIStr(defaultDB)}
	ast.Walk(stmt, &collector)
	// A session-local temporary table must not hide a view in a stored binding.
	is := sctx.GetLatestISWithoutSessExt()
	for _, table := range collector.tables {
		db := collector.tableDB(table)
		for _, priv := range collector.privileges(stmt, table) {
			if pm.RequestVerification(vars.ActiveRoles, db.L, table.Name.L, "", priv) {
				continue
			}
			if user := vars.User; user != nil {
				// Match the planner's denial even for mixed-case table names.
				return plannererrors.ErrTableaccessDenied.GenWithStackByArgs(strings.ToUpper(priv.String()), user.AuthUsername, user.AuthHostname, table.Name.L)
			}
			return plannererrors.ErrPrivilegeCheckFail.GenWithStackByArgs(priv.String())
		}
		info, err := is.TableInfoByName(db, table.Name)
		if err != nil {
			if plannererrors.IsMissingSchemaObject(err) {
				continue
			}
			return err
		}
		if info.IsView() && !pm.RequestVerification(vars.ActiveRoles, db.L, table.Name.L, "", mysql.ShowViewPriv) {
			return plannererrors.ErrViewNoExplain
		}
	}
	return nil
}

// templateTableCollector excludes wildcard schemas and unqualified references
// to visible CTEs without changing table collection for binding matching.
type templateTableCollector struct {
	defaultDB    ast.CIStr
	tables       []*ast.TableName
	outerTables  map[*ast.TableName]string
	lockTargets  []*ast.TableName
	seqWrites    []*ast.TableName
	ctes         []string
	scopeOffsets []int
}

func (c *templateTableCollector) tableDB(table *ast.TableName) ast.CIStr {
	if table.Schema.L == "" {
		return c.defaultDB
	}
	return table.Schema
}

// An INSERT destination can also appear as a read in a nested SELECT. Only
// the outer table occurrence is a write target, even when names are identical.
func (c *templateTableCollector) privileges(stmt ast.StmtNode, table *ast.TableName) []mysql.PrivilegeType {
	if slices.Contains(c.seqWrites, table) {
		return []mysql.PrivilegeType{mysql.InsertPriv}
	}
	read := []mysql.PrivilegeType{mysql.SelectPriv}
	alias, outer := c.outerTables[table]
	if !outer {
		return read
	}
	switch node := stmt.(type) {
	case *ast.InsertStmt:
		if node.IsReplace {
			return []mysql.PrivilegeType{mysql.InsertPriv, mysql.DeletePriv}
		}
		if node.OnDuplicate != nil {
			return []mysql.PrivilegeType{mysql.InsertPriv, mysql.UpdatePriv}
		}
		return []mysql.PrivilegeType{mysql.InsertPriv}
	case *ast.DeleteStmt:
		if node.Tables != nil && !slices.ContainsFunc(node.Tables.Tables, func(target *ast.TableName) bool {
			if alias != "" {
				return target.Schema.L == "" && target.Name.L == alias
			}
			return target.Name.L == table.Name.L && c.tableDB(target).L == c.tableDB(table).L
		}) {
			return read
		}
		if node.Where == nil && node.Order == nil && node.TableRefs.TableRefs.Right == nil {
			return []mysql.PrivilegeType{mysql.DeletePriv}
		}
		return []mysql.PrivilegeType{mysql.SelectPriv, mysql.DeletePriv}
	}
	return read
}

func (c *templateTableCollector) Enter(n ast.Node) bool {
	switch node := n.(type) {
	case *ast.FuncCallExpr:
		// NEXTVAL and SETVAL require INSERT on the sequence. LASTVAL is a read.
		if (node.FnName.L == ast.NextVal || node.FnName.L == ast.SetVal) && len(node.Args) > 0 {
			if seq, ok := node.Args[0].(*ast.TableNameExpr); ok {
				c.seqWrites = append(c.seqWrites, seq.Name)
			}
		}
	case *ast.DeleteTableList:
		// These names reference FROM entries and may be aliases.
		return true
	case *ast.TableSource:
		if table, ok := node.Source.(*ast.TableName); ok && len(c.scopeOffsets) == 0 {
			if c.outerTables == nil {
				c.outerTables = make(map[*ast.TableName]string)
			}
			c.outerTables[table] = node.AsName.L
		}
	case *ast.SelectStmt, *ast.SetOprStmt, *ast.SetOprSelectList:
		c.scopeOffsets = append(c.scopeOffsets, len(c.ctes))
		if sel, ok := node.(*ast.SelectStmt); ok && sel.LockInfo != nil {
			// OF targets refer to FROM entries, possibly by alias. Match the
			// nodes by identity so a real table with the same name is still checked.
			c.lockTargets = append(c.lockTargets, sel.LockInfo.Tables...)
		}
	case *ast.CommonTableExpression:
		// Only recursive CTEs are visible inside their own definition.
		if node.IsRecursive {
			c.ctes = append(c.ctes, node.Name.L)
		}
	case *ast.TableName:
		if node.Schema.L == "*" || slices.Contains(c.lockTargets, node) ||
			(node.Schema.L == "" && slices.Contains(c.ctes, node.Name.L)) {
			return true
		}
		c.tables = append(c.tables, node)
		return true
	}
	return false
}

func (c *templateTableCollector) Leave(n ast.Node) bool {
	switch node := n.(type) {
	case *ast.CommonTableExpression:
		if !node.IsRecursive {
			c.ctes = append(c.ctes, node.Name.L)
		}
	case *ast.SelectStmt, *ast.SetOprStmt, *ast.SetOprSelectList:
		last := len(c.scopeOffsets) - 1
		c.ctes = c.ctes[:c.scopeOffsets[last]]
		c.scopeOffsets = c.scopeOffsets[:last]
	}
	return true
}

// runToGetExecInfo runs these plans to get their execution info.
func (ba *bindingAuto) runToGetExecInfo(stmtSCtx base.PlanContext, plans []*BindingPlanInfo) error {
	// TODO: support setting timeout
	// TODO: support killing since this process might be very time-consuming.
	for _, plan := range plans {
		if plan.ExecTimes > 0 {
			// already has execution info, no need to run again.
			continue
		}

		if err := callWithExploreSCtx(ba.sPool, stmtSCtx, func(sctx sessionctx.Context) error {
			vars := sctx.GetSessionVars()
			defer func(db string, usePlanBaselines bool) {
				vars.CurrentDB = db
				vars.UsePlanBaselines = usePlanBaselines
			}(vars.CurrentDB, vars.UsePlanBaselines)
			vars.CurrentDB = plan.Binding.Db
			vars.UsePlanBaselines = false
			_, _, err := execRows(sctx, plan.BindSQL)
			if err != nil {
				return err
			}

			// get the execution info from the sctx.
			plan.ExecTimes = 1
			plan.AvgLatency = float64(vars.GetTotalCostDuration())
			if vars.StmtCtx.GetExecDetails().ScanDetail != nil {
				plan.AvgScanRows = float64(vars.StmtCtx.GetExecDetails().ScanDetail.ProcessedKeys)
			}
			plan.AvgReturnedRows = float64(vars.StmtCtx.GetResultRowsCount())
			if plan.AvgReturnedRows > 0 {
				plan.LatencyPerReturnRow = plan.AvgLatency / plan.AvgReturnedRows
				plan.ScanRowsPerReturnRow = plan.AvgScanRows / plan.AvgReturnedRows
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// getBindingPlanInfo retrieves the binding plan info for the given SQL or digest.
func (ba *bindingAuto) getBindingPlanInfo(stmtSCtx base.PlanContext, currentDB, sqlOrDigest, charset, collation string) ([]*BindingPlanInfo, error) {
	// parse and normalize sqlOrDigest
	// if the length is 64 and it has no " ", treat it as a digest.
	var whereCond string
	sqlOrDigest = strings.TrimSpace(sqlOrDigest)
	if len(sqlOrDigest) == 64 && !strings.Contains(sqlOrDigest, " ") {
		whereCond = "where sql_digest = %?"
	} else {
		p := parser.New()
		stmtNode, err := p.ParseOneStmt(sqlOrDigest, charset, collation)
		if err != nil {
			return nil, errors.NewNoStackErrorf("failed to normalize the SQL: %v", err)
		}
		db := utilparser.GetDefaultDB(stmtNode, currentDB)
		sqlOrDigest, _ = NormalizeStmtForBinding(stmtNode, db, false)
		if err := ba.checkSQLPrivileges(stmtSCtx, currentDB, stmtNode); err != nil {
			return nil, err
		}
		whereCond = "where original_sql = %?"
	}
	// Hint preparation plans the binding SQL, so defer it until caller authorization.
	bindings, err := readBindingsFromStorage(ba.sPool, false, whereCond, sqlOrDigest)
	if err != nil {
		return nil, err
	}

	// read plan info from information_schema.tidb_statements_stats
	bindingPlans := make([]*BindingPlanInfo, 0, len(bindings))
	for _, binding := range bindings {
		if binding.Status == StatusDeleted {
			continue
		}
		// A digest can identify SQL outside the caller's privileges. Check each binding
		// before retrieving its plan or execution statistics, even if its digest is stored.
		stmt, err := parser.New().ParseOneStmt(binding.BindSQL, binding.Charset, binding.Collation)
		if err != nil {
			// Preserve skipping malformed bindings without exposing their SQL before authorization.
			bindingLogger().Warn("failed to parse stored binding while exploring plans")
			continue
		}
		isTemplate := isCrossDBBinding(stmt)
		var hintErr error
		if err := callWithExploreSCtx(ba.sPool, stmtSCtx, func(sctx sessionctx.Context) error {
			sctx.GetSessionVars().CurrentDB = binding.Db
			if isTemplate {
				if err := checkBindingTablePrivileges(stmtSCtx, binding.Db, stmt); err != nil {
					return err
				}
			} else if err := CheckBindingPrivileges(sctx, stmt); err != nil {
				return err
			}
			hintErr = prepareHints(sctx, binding)
			if hintErr != nil {
				return nil
			}
			if !isTemplate && binding.PlanDigest == "" {
				binding.PlanDigest = getBindingPlanDigest(sctx, binding.Db, binding.BindSQL)
			}
			return nil
		}); err != nil {
			if isTemplate || !plannererrors.IsStaleBindingError(err) {
				return nil, err
			}
			// A failed build may never reach the planner's privilege checks.
			if err := checkBindingTablePrivileges(stmtSCtx, binding.Db, stmt); err != nil {
				return nil, err
			}
			bindingLogger().Warn("skipping historical binding that no longer matches the schema")
			continue
		}
		if hintErr != nil {
			bindingLogger().Warn("failed to prepare historical binding while exploring plans")
			continue
		}
		if isTemplate {
			// A stored digest does not identify an authorized instantiation of the template.
			// Return binding metadata without looking up a concrete plan or execution statistics.
			bindingPlans = append(bindingPlans, &BindingPlanInfo{Binding: binding})
			continue
		}

		pInfo, err := ba.getPlanExecInfo(binding.PlanDigest)
		if err != nil {
			bindingLogger().Error("get plan execution info failed", zap.String("plan_digest", binding.PlanDigest), zap.Error(err))
			continue
		}
		autoBinding := &BindingPlanInfo{Binding: binding}
		if pInfo != nil && pInfo.ExecCount > 0 { // pInfo could be nil when stmt_stats' data is incomplete.
			autoBinding.Plan = pInfo.Plan
			autoBinding.ExecTimes = pInfo.ExecCount
			autoBinding.AvgLatency = float64(pInfo.TotalTime) / float64(pInfo.ExecCount)
			autoBinding.AvgScanRows = float64(pInfo.ProcessedKeys) / float64(pInfo.ExecCount)
			autoBinding.AvgReturnedRows = float64(pInfo.ResultRows) / float64(pInfo.ExecCount)
			if autoBinding.AvgReturnedRows > 0 {
				autoBinding.LatencyPerReturnRow = autoBinding.AvgLatency / autoBinding.AvgReturnedRows
				autoBinding.ScanRowsPerReturnRow = autoBinding.AvgScanRows / autoBinding.AvgReturnedRows
			}
		}
		bindingPlans = append(bindingPlans, autoBinding)
	}
	return bindingPlans, nil
}

func (*bindingAuto) fillRecommendation(plans []*BindingPlanInfo, predictor PlanPerfPredictor, name string) (bool, error) {
	if len(plans) == 0 {
		return false, nil
	}
	scores, explanations, err := predictor.PerfPredicate(plans)
	if err != nil {
		return false, err
	}
	maxScore := slices.Max(scores)
	if maxScore == 0 {
		return false, nil
	}
	recommended := false
	for i := range plans {
		if scores[i] == maxScore && !recommended {
			plans[i].Recommend = fmt.Sprintf("YES (from %s)", name)
			plans[i].Reason = explanations[i]
			recommended = true
		} else {
			plans[i].Recommend = "NO"
		}
	}
	return recommended, nil
}

// getPlanExecInfo gets the plan execution info from information_schema.tidb_statements_stats table.
func (ba *bindingAuto) getPlanExecInfo(planDigest string) (plan *planExecInfo, err error) {
	if planDigest == "" {
		return nil, nil
	}
	stmtStatsTable := "information_schema.cluster_tidb_statements_stats"
	if intest.InTest { // don't need to access the cluster table in tests.
		stmtStatsTable = "information_schema.tidb_statements_stats"
	}
	stmtQuery := fmt.Sprintf(`select cast(sum(result_rows) as signed), cast(sum(exec_count) as signed),
       cast(sum(processed_keys) as signed), cast(sum(total_time) as signed), any_value(plan)
       from %v where plan_digest = '%v'`, stmtStatsTable, planDigest)

	var rows []chunk.Row
	err = callWithSCtx(ba.sPool, false, func(sctx sessionctx.Context) error {
		rows, _, err = execRows(sctx, stmtQuery)
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		// TODO: read data from workload_schema.hist_stmt_stats in this case if it's enabled.
		return nil, nil
	}
	return &planExecInfo{
		ResultRows:    rows[0].GetInt64(0),
		ExecCount:     rows[0].GetInt64(1),
		ProcessedKeys: rows[0].GetInt64(2),
		TotalTime:     rows[0].GetInt64(3),
		Plan:          rows[0].GetString(4),
	}, nil
}

// planExecInfo represents the plan info from information_schema.tidb_statements_stats table.
type planExecInfo struct {
	Plan          string
	ResultRows    int64
	ExecCount     int64
	ProcessedKeys int64
	TotalTime     int64
}

// IsSimplePointPlan checks whether the plan is a simple point plan.
// Expose this function for testing.
func IsSimplePointPlan(plan string) bool {
	empty := true
	// if the plan only contains Point_Get, Batch_Point_Get, Selection and Projection, it's a simple point plan.
	lines := strings.Split(plan, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		empty = false
		operatorName := strings.Split(line, " ")[0]
		// TODO: these hard-coding lines are a temporary implementation, refactor this part later.
		if operatorName == "id" || // the first line with column names
			strings.Contains(operatorName, "Point_Get") ||
			strings.Contains(operatorName, "Batch_Point_Get") ||
			strings.Contains(operatorName, "Selection") ||
			strings.Contains(operatorName, "Projection") {
			continue
		}
		return false
	}
	return !empty
}

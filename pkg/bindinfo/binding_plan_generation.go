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
	"container/list"
	"fmt"
	"maps"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/hint"
)

// PlanGenerator is used to generate new Plan Candidates for this specified query.
type PlanGenerator interface {
	Generate(defaultSchema, sql, charset, collation, redactLog string) (plans []*BindingPlanInfo, err error)
}

// planGenerator implements PlanGenerator.
// It generates new plans via adjusting the optimizer variables and fixes.
type planGenerator struct {
	sPool util.DestroyableSessionPool
}

// Generate generates new plans for the given SQL statement.
// redactLog is the caller's tidb_redact_log value. Plan text must follow it:
// pooled sessions otherwise keep the process default, which does not match the
// session that issued EXPLAIN EXPLORE.
func (g *planGenerator) Generate(defaultSchema, sql, charset, collation, redactLog string) (plans []*BindingPlanInfo, err error) {
	// TODO: only support SQL starting with SELECT for now, support other types of SQLs later.
	// TODO: make this check more strict.
	sql = strings.TrimSpace(sql)
	prefix := "SELECT"
	if len(sql) < len(prefix) || strings.ToUpper(sql[:len(prefix)]) != prefix {
		return nil, nil // not a SELECT statement
	}

	err = callWithSCtx(g.sPool, false, func(sctx sessionctx.Context) error {
		vars := sctx.GetSessionVars()
		origRedactLog := vars.EnableRedactLog
		vars.EnableRedactLog = redactLog
		defer func() { vars.EnableRedactLog = origRedactLog }()

		genedPlans, err := generatePlanWithSCtx(sctx, defaultSchema, sql, charset, collation)
		if err != nil {
			return err
		}
		plans = make([]*BindingPlanInfo, 0, len(genedPlans))

		for _, genedPlan := range genedPlans {
			// TODO: construct bindingSQL in a more strict way.
			hints, body, err := mergeInlineHints(genedPlan.planHints, sql[len(prefix):])
			if err != nil {
				return err
			}
			bindingSQL := sql[:len(prefix)] + " /*+ " + hints + " */ " + body
			binding := &Binding{
				OriginalSQL: sql,
				BindSQL:     bindingSQL,
				Db:          defaultSchema,
				Source:      "generated",
				PlanDigest:  genedPlan.planDigest,
			}
			if err := prepareHints(sctx, binding); err != nil {
				return err
			}
			plan := &BindingPlanInfo{
				Binding: binding,
				Plan:    genedPlan.PlanText(),
			}
			plans = append(plans, plan)
		}
		return nil
	})
	return
}

// inlineHintBlock matches the optimizer hint block that directly follows the leading SELECT.
var inlineHintBlock = regexp.MustCompile(`(?s)^\s*/\*\+.*?\*/`)

// mergeInlineHints merges the hint block at the beginning of body, which is the SQL text after the
// leading SELECT, into planHints, and returns the merged hints and the body without that block.
// The parser only accepts one hint block after SELECT and ignores the others.
//
// planHints describe the whole plan, so they replace the inline hints of the same kind: repeating
// some of them is harmful, for example two LEADING hints invalidate each other. Inline hints of
// other kinds, such as SET_VAR and MAX_EXECUTION_TIME, cannot be derived from the plan and are kept.
func mergeInlineHints(planHints, body string) (mergedHints, remainingBody string, err error) {
	block := inlineHintBlock.FindString(body)
	if block == "" {
		return planHints, body, nil
	}
	body = body[len(block):]

	parseHints := func(block string) []*ast.TableOptimizerHint {
		// Invalid hints have no effect on the original statement either, so they can be skipped.
		hints, _ := parser.ParseHint(block, mysql.ModeNone, parser.Pos{Line: 1})
		return hints
	}
	generated := make(map[string]struct{})
	for _, h := range parseHints("/*+ " + planHints + " */") {
		generated[h.HintName.L] = struct{}{}
	}
	merged := make([]string, 0, 4)
	if planHints != "" {
		merged = append(merged, planHints)
	}
	for _, h := range parseHints(strings.TrimSpace(block)) {
		if _, ok := generated[h.HintName.L]; ok {
			continue
		}
		// hint.RestoreTableOptimizerHint is not used here because it lowercases the values of SET_VAR.
		var sb strings.Builder
		if err := h.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreStringEscapeBackslash, &sb)); err != nil {
			return "", "", err
		}
		// A few hints, such as WRITE_SLOW_LOG, are restored to an invalid text. Skip them since a
		// syntax error invalidates the whole hint block.
		if len(parseHints("/*+ "+sb.String()+" */")) == 1 {
			merged = append(merged, sb.String())
		}
	}
	return strings.Join(merged, ", "), body, nil
}

type tableName struct {
	schema string
	name   string
	alias  string
}

func (t *tableName) HintName() string {
	if t.alias != "" {
		return t.alias
	}
	return t.name
}

func (t *tableName) String() string {
	return fmt.Sprintf("%s.%s", t.schema, t.HintName())
}

type indexHint struct {
	table *tableName
	index string
}

func (h *indexHint) String() string {
	return fmt.Sprintf("%s:%s", h.table.String(), h.index)
}

// genedPlan represents a plan generated by planGenerator.
type genedPlan struct {
	planDigest string     // digest of this plan
	planHints  string     // a set of hints to reproduce this plan
	planText   [][]string // human-readable plan text
}

func (gp *genedPlan) PlanText() string {
	sb := new(strings.Builder)
	for i, row := range gp.planText {
		if i > 0 {
			sb.WriteString("\n")
		}
		for j, col := range row {
			if j > 0 {
				sb.WriteString("\t")
			}
			sb.WriteString(col)
		}
	}
	return sb.String()
}

// state represents a state of the optimizer variables and fixes.
type state struct {
	leading2   [2]*tableName // leading-2 table names
	indexHints []*indexHint  // optional index hints per table
	// noDecorrelateQB stores the query block name for NO_DECORRELATE() hint.
	noDecorrelateQB ast.CIStr
	varNames        []string // relevant variables and their values to generate a certain plan
	varValues       []any
	fixIDs          []uint64 // relevant fixes and their values to generate a certain plan
	fixValues       []string
}

// Encode encodes the state into a string.
func (s *state) Encode() string {
	sb := new(strings.Builder)
	for _, t := range s.leading2 {
		if t == nil {
			continue
		}
		if sb.Len() > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(t.String())
	}
	for _, indexHint := range s.indexHints {
		if indexHint == nil {
			continue
		}
		if sb.Len() > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(indexHint.String())
	}
	if s.noDecorrelateQB.L != "" {
		if sb.Len() > 0 {
			sb.WriteString(",")
		}
		sb.WriteString("no_decorrelate@")
		sb.WriteString(s.noDecorrelateQB.L)
	}
	for _, v := range s.varValues {
		if sb.Len() > 0 {
			sb.WriteString(",")
		}
		if _, isFloat := v.(float64); isFloat {
			// only consider 4 decimal digits, which should be enough for optimizer tuning.
			fmt.Fprintf(sb, "%.4f", v)
			continue
		}
		fmt.Fprintf(sb, "%v", v)
	}
	for _, v := range s.fixValues {
		if sb.Len() > 0 {
			sb.WriteString(",")
		}
		sb.WriteString(v)
	}
	return sb.String()
}

func newStateWithLeading2(old *state, leading2 [2]*tableName) *state {
	newState := &state{
		leading2:        leading2,
		noDecorrelateQB: old.noDecorrelateQB,
		indexHints:      append([]*indexHint(nil), old.indexHints...),
		varNames:        old.varNames,
		varValues:       old.varValues,
		fixIDs:          old.fixIDs,
		fixValues:       old.fixValues,
	}
	return newState
}

func newStateWithIndexHint(old *state, tableIdx int, hint *indexHint) *state {
	newHints := append([]*indexHint(nil), old.indexHints...)
	if tableIdx >= 0 && tableIdx < len(newHints) {
		newHints[tableIdx] = hint
	}
	return &state{
		leading2:        old.leading2,
		indexHints:      newHints,
		noDecorrelateQB: old.noDecorrelateQB,
		varNames:        old.varNames,
		varValues:       old.varValues,
		fixIDs:          old.fixIDs,
		fixValues:       old.fixValues,
	}
}

func newStateWithNoDecorrelateQB(old *state, qbName ast.CIStr) *state {
	return &state{
		leading2:        old.leading2,
		noDecorrelateQB: qbName,
		indexHints:      append([]*indexHint(nil), old.indexHints...),
		varNames:        old.varNames,
		varValues:       old.varValues,
		fixIDs:          old.fixIDs,
		fixValues:       old.fixValues,
	}
}

func newStateWithNewVar(old *state, varName string, varVal any) *state {
	newState := &state{
		leading2:        old.leading2,
		noDecorrelateQB: old.noDecorrelateQB,
		indexHints:      append([]*indexHint(nil), old.indexHints...),
		varNames:        old.varNames,
		varValues:       make([]any, len(old.varValues)),
		fixIDs:          old.fixIDs,
		fixValues:       old.fixValues,
	}
	copy(newState.varValues, old.varValues)
	for i := range newState.varNames {
		if newState.varNames[i] == varName {
			newState.varValues[i] = varVal
			break
		}
	}
	return newState
}

func newStateWithNewFix(old *state, fixID uint64, fixVal string) *state {
	newState := &state{
		leading2:        old.leading2,
		noDecorrelateQB: old.noDecorrelateQB,
		indexHints:      append([]*indexHint(nil), old.indexHints...),
		varNames:        old.varNames,
		varValues:       old.varValues,
		fixIDs:          old.fixIDs,
		fixValues:       make([]string, len(old.fixValues)),
	}
	copy(newState.fixValues, old.fixValues)
	for i := range newState.fixIDs {
		if newState.fixIDs[i] == fixID {
			newState.fixValues[i] = fixVal
			break
		}
	}
	return newState
}

func generatePlanWithSCtx(sctx sessionctx.Context, defaultSchema, sql, charset, collation string) (plans []*genedPlan, err error) {
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, charset, collation)
	if err != nil {
		return nil, err
	}
	sctx.GetSessionVars().CurrentDB = defaultSchema
	// The session comes from a pool: put back everything plan generation changes on it, so the
	// next user of the session does not inherit the explored values.
	defer restoreExploredSettings(sctx.GetSessionVars())()
	sctx.GetSessionVars().CostModelVersion = 2 // cost factor only works on cost-model v2
	vars, fixes, err := RecordRelevantOptVarsAndFixes(sctx, stmt)
	if err != nil {
		return nil, err
	}
	// The optimizer records every variable relevant to this statement; only tune the known ones.
	vars, fixes = explorableVarsAndFixes(vars, fixes)
	tableNames := extractSelectTableNames(defaultSchema, stmt)
	possibleLeading2 := make([][2]*tableName, 0, 8) // enumerate all possible leading-2 table pairs
	for i := range tableNames {
		for j := range tableNames {
			if i == j {
				continue
			}
			possibleLeading2 = append(possibleLeading2, [2]*tableName{tableNames[i], tableNames[j]})
		}
	}
	indexHintOptions := extractSelectIndexHints(sctx, defaultSchema, stmt)
	possibleNoDecorrelateQBs := extractNoDecorrelateQBs(stmt)
	return breadthFirstPlanSearch(sctx, stmt, vars, fixes, possibleLeading2, indexHintOptions, possibleNoDecorrelateQBs)
}

func breadthFirstPlanSearch(sctx sessionctx.Context, stmt ast.StmtNode,
	vars []string, fixes []uint64, possibleLeading2 [][2]*tableName, indexHintOptions [][]*indexHint, possibleNoDecorrelateQBs []ast.CIStr) (plans []*genedPlan, err error) {
	// init BFS structures
	visitedStates := make(map[string]struct{})  // map[encodedState]struct{}, all visited states
	visitedPlans := make(map[string]*genedPlan) // map[planDigest]plan, all visited plans
	stateList := list.New()                     // states in queue to explore

	// init the start state and push it into the BFS list
	// start state: no specified leading hint + default values of all variables and fix-controls
	startState, err := getStartState(vars, fixes, len(indexHintOptions))
	if err != nil {
		return nil, err
	}
	visitedStates[startState.Encode()] = struct{}{}
	stateList.PushBack(startState)

	// Fix controls that plan generation does not tune keep the values the session came with.
	baseFixControl := sctx.GetSessionVars().OptimizerFixControl
	maxPlans, maxExploreState := 30, 10000
	for len(visitedPlans) < maxPlans && len(visitedStates) < maxExploreState && stateList.Len() > 0 {
		currState := stateList.Remove(stateList.Front()).(*state)
		plan, err := genPlanUnderState(sctx, stmt, currState, baseFixControl)
		if err != nil {
			return nil, err
		}
		visitedPlans[plan.planDigest] = plan

		// in each step, adjust one variable or fix or join-order
		for _, qbName := range possibleNoDecorrelateQBs {
			newState := newStateWithNoDecorrelateQB(currState, qbName)
			if _, ok := visitedStates[newState.Encode()]; !ok {
				visitedStates[newState.Encode()] = struct{}{}
				stateList.PushBack(newState)
			}
		}
		for _, leading2 := range possibleLeading2 {
			newState := newStateWithLeading2(currState, leading2)
			if _, ok := visitedStates[newState.Encode()]; !ok {
				visitedStates[newState.Encode()] = struct{}{}
				stateList.PushBack(newState)
			}
		}
		for tableIdx := range indexHintOptions {
			for _, indexHint := range indexHintOptions[tableIdx] {
				newState := newStateWithIndexHint(currState, tableIdx, indexHint)
				if _, ok := visitedStates[newState.Encode()]; !ok {
					visitedStates[newState.Encode()] = struct{}{}
					stateList.PushBack(newState)
				}
			}
		}
		for i := range vars {
			varName, varVal := vars[i], currState.varValues[i]
			newVarVal, err := adjustVar(varName, varVal)
			if err != nil {
				return nil, err
			}
			newState := newStateWithNewVar(currState, varName, newVarVal)
			if _, ok := visitedStates[newState.Encode()]; !ok {
				visitedStates[newState.Encode()] = struct{}{}
				stateList.PushBack(newState)
			}
		}
		for i := range fixes {
			fixID, fixVal := fixes[i], currState.fixValues[i]
			newFixVal, err := adjustFix(fixID, fixVal)
			if err != nil {
				return nil, err
			}
			newState := newStateWithNewFix(currState, fixID, newFixVal)
			if _, ok := visitedStates[newState.Encode()]; !ok {
				visitedStates[newState.Encode()] = struct{}{}
				stateList.PushBack(newState)
			}
		}
	}

	plans = make([]*genedPlan, 0, len(visitedPlans))
	for _, plan := range visitedPlans {
		plans = append(plans, plan)
	}
	sort.Slice(plans, func(i, j int) bool { // to make the result stable
		return plans[i].planDigest < plans[j].planDigest
	})
	return plans, nil
}

// genPlanUnderState returns a plan generated under the given state (vars and fix-controls).
func genPlanUnderState(sctx sessionctx.Context, stmt ast.StmtNode, state *state, baseFixControl map[uint64]string) (plan *genedPlan, err error) {
	for i, varName := range state.varNames {
		ev, ok := exploreVars[varName]
		if !ok {
			return nil, fmt.Errorf("unsupported variable %s in plan generation", varName)
		}
		ev.set(sctx.GetSessionVars(), state.varValues[i])
	}

	fixControlStrBuilder := strings.Builder{}
	for i, fixID := range state.fixIDs {
		if i > 0 {
			fixControlStrBuilder.WriteString(",")
		}
		fmt.Fprintf(&fixControlStrBuilder, "%v:%v", fixID, state.fixValues[i])
	}
	exploredFixControl, _, err := fixcontrol.ParseToMap(fixControlStrBuilder.String())
	if err != nil {
		return nil, err
	}
	// Overlay the explored values on a copy of the session's own map, so the fix controls that
	// are not explored keep their configured values instead of falling back to their defaults.
	fixControlMap := make(map[uint64]string, len(baseFixControl)+len(exploredFixControl))
	maps.Copy(fixControlMap, baseFixControl)
	maps.Copy(fixControlMap, exploredFixControl)
	sctx.GetSessionVars().OptimizerFixControl = fixControlMap

	if sel, isSel := stmt.(*ast.SelectStmt); isSel {
		hasIndexHint := false
		for _, indexHint := range state.indexHints {
			if indexHint != nil {
				hasIndexHint = true
				break
			}
		}
		if (state.leading2[0] != nil && state.leading2[1] != nil) || hasIndexHint {
			originalHintsLen := len(sel.TableHints)
			defer func() {
				sel.TableHints = sel.TableHints[:originalHintsLen]
			}()
			if state.leading2[0] != nil && state.leading2[1] != nil {
				leadingHint := &ast.TableOptimizerHint{
					HintName: ast.NewCIStr(hint.HintLeading),
					Tables: []ast.HintTable{
						{
							DBName:    ast.NewCIStr(state.leading2[0].schema),
							TableName: ast.NewCIStr(state.leading2[0].HintName()),
						},
						{
							DBName:    ast.NewCIStr(state.leading2[1].schema),
							TableName: ast.NewCIStr(state.leading2[1].HintName()),
						},
					},
				}
				sel.TableHints = append(sel.TableHints, leadingHint)
			}
			for _, indexHint := range state.indexHints {
				if indexHint == nil {
					continue
				}
				hintNode := &ast.TableOptimizerHint{
					HintName: ast.NewCIStr(hint.HintUseIndex),
					Tables: []ast.HintTable{
						{
							DBName:    ast.NewCIStr(indexHint.table.schema),
							TableName: ast.NewCIStr(indexHint.table.HintName()),
						},
					},
					Indexes: []ast.CIStr{ast.NewCIStr(indexHint.index)},
				}
				sel.TableHints = append(sel.TableHints, hintNode)
			}
		}
		if state.noDecorrelateQB.L != "" {
			noDecorrelateHint := &ast.TableOptimizerHint{
				HintName: ast.NewCIStr(hint.HintNoDecorrelate),
				QBName:   state.noDecorrelateQB,
			}
			sel.TableHints = append(sel.TableHints, noDecorrelateHint)
		}
	}

	planDigest, planHints, planText, err := GenBriefPlanWithSCtx(sctx, stmt)
	if err != nil {
		return nil, err
	}
	return &genedPlan{
		planDigest: planDigest,
		planText:   planText,
		planHints:  planHints,
	}, nil
}

// exploreVar describes how plan generation explores one optimizer variable.
type exploreVar struct {
	def    any                                     // value in the start state
	get    func(vars *variable.SessionVars) any    // reads the session's current value
	set    func(vars *variable.SessionVars, v any) // applies a value to the session
	adjust func(v any) any                         // next value to try from v
}

// exploreVars lists the optimizer variables that plan generation knows how to tune.
// The optimizer may record more variables as relevant to a statement than are listed here
// (see SessionVars.RecordRelevantOptVar); those are reported to the user but left untouched.
var exploreVars = map[string]exploreVar{
	vardef.TiDBOptIndexScanCostFactor:        costFactorVar(vardef.DefOptIndexScanCostFactor, func(v *variable.SessionVars) *float64 { return &v.IndexScanCostFactor }),
	vardef.TiDBOptIndexReaderCostFactor:      costFactorVar(vardef.DefOptIndexReaderCostFactor, func(v *variable.SessionVars) *float64 { return &v.IndexReaderCostFactor }),
	vardef.TiDBOptTableReaderCostFactor:      costFactorVar(vardef.DefOptTableReaderCostFactor, func(v *variable.SessionVars) *float64 { return &v.TableReaderCostFactor }),
	vardef.TiDBOptTableFullScanCostFactor:    costFactorVar(vardef.DefOptTableFullScanCostFactor, func(v *variable.SessionVars) *float64 { return &v.TableFullScanCostFactor }),
	vardef.TiDBOptTableRangeScanCostFactor:   costFactorVar(vardef.DefOptTableRangeScanCostFactor, func(v *variable.SessionVars) *float64 { return &v.TableRangeScanCostFactor }),
	vardef.TiDBOptTableRowIDScanCostFactor:   costFactorVar(vardef.DefOptTableRowIDScanCostFactor, func(v *variable.SessionVars) *float64 { return &v.TableRowIDScanCostFactor }),
	vardef.TiDBOptTableTiFlashScanCostFactor: costFactorVar(vardef.DefOptTableTiFlashScanCostFactor, func(v *variable.SessionVars) *float64 { return &v.TableTiFlashScanCostFactor }),
	vardef.TiDBOptIndexLookupCostFactor:      costFactorVar(vardef.DefOptIndexLookupCostFactor, func(v *variable.SessionVars) *float64 { return &v.IndexLookupCostFactor }),
	vardef.TiDBOptIndexMergeCostFactor:       costFactorVar(vardef.DefOptIndexMergeCostFactor, func(v *variable.SessionVars) *float64 { return &v.IndexMergeCostFactor }),
	vardef.TiDBOptSortCostFactor:             costFactorVar(vardef.DefOptSortCostFactor, func(v *variable.SessionVars) *float64 { return &v.SortCostFactor }),
	vardef.TiDBOptTopNCostFactor:             costFactorVar(vardef.DefOptTopNCostFactor, func(v *variable.SessionVars) *float64 { return &v.TopNCostFactor }),
	vardef.TiDBOptLimitCostFactor:            costFactorVar(vardef.DefOptLimitCostFactor, func(v *variable.SessionVars) *float64 { return &v.LimitCostFactor }),
	vardef.TiDBOptStreamAggCostFactor:        costFactorVar(vardef.DefOptStreamAggCostFactor, func(v *variable.SessionVars) *float64 { return &v.StreamAggCostFactor }),
	vardef.TiDBOptHashAggCostFactor:          costFactorVar(vardef.DefOptHashAggCostFactor, func(v *variable.SessionVars) *float64 { return &v.HashAggCostFactor }),
	vardef.TiDBOptMergeJoinCostFactor:        costFactorVar(vardef.DefOptMergeJoinCostFactor, func(v *variable.SessionVars) *float64 { return &v.MergeJoinCostFactor }),
	vardef.TiDBOptHashJoinCostFactor:         costFactorVar(vardef.DefOptHashJoinCostFactor, func(v *variable.SessionVars) *float64 { return &v.HashJoinCostFactor }),
	vardef.TiDBOptIndexJoinCostFactor:        costFactorVar(vardef.DefOptIndexJoinCostFactor, func(v *variable.SessionVars) *float64 { return &v.IndexJoinCostFactor }),

	vardef.TiDBOptOrderingIdxSelRatio:   ratioVar(vardef.DefTiDBOptOrderingIdxSelRatio, func(v *variable.SessionVars) *float64 { return &v.OptOrderingIdxSelRatio }),
	vardef.TiDBOptRiskEqSkewRatio:       ratioVar(vardef.DefOptRiskEqSkewRatio, func(v *variable.SessionVars) *float64 { return &v.RiskEqSkewRatio }),
	vardef.TiDBOptRiskRangeSkewRatio:    ratioVar(vardef.DefOptRiskRangeSkewRatio, func(v *variable.SessionVars) *float64 { return &v.RiskRangeSkewRatio }),
	vardef.TiDBOptRiskGroupNDVSkewRatio: ratioVar(vardef.DefOptRiskGroupNDVSkewRatio, func(v *variable.SessionVars) *float64 { return &v.RiskGroupNDVSkewRatio }),
	vardef.TiDBOptSelectivityFactor:     ratioVar(vardef.DefOptSelectivityFactor, func(v *variable.SessionVars) *float64 { return &v.SelectivityFactor }),

	vardef.TiDBOptPreferRangeScan: {
		def:    vardef.DefOptPreferRangeScan,
		get:    func(vars *variable.SessionVars) any { return vars.GetAllowPreferRangeScan() },
		set:    func(vars *variable.SessionVars, v any) { vars.SetAllowPreferRangeScan(v.(bool)) },
		adjust: flipSwitch,
	},
	vardef.TiDBOptEnableNoDecorrelateInSelect:   switchVar(vardef.DefOptEnableNoDecorrelateInSelect, func(v *variable.SessionVars) *bool { return &v.EnableNoDecorrelateInSelect }),
	vardef.TiDBOptEnableSemiJoinRewrite:         switchVar(vardef.DefOptEnableSemiJoinRewrite, func(v *variable.SessionVars) *bool { return &v.EnableSemiJoinRewrite }),
	vardef.TiDBOptEnableAlternativeLogicalPlans: switchVar(vardef.DefOptEnableAlternativeLogicalPlans, func(v *variable.SessionVars) *bool { return &v.EnableAlternativeLogicalPlans }),

	// tidb_opt_always_keep_join_key is recorded as relevant but deliberately not explored: it
	// changes which join conditions the plan keeps, and the hints of a generated binding cannot
	// reproduce that.

	// tidb_opt_cartesian_join_order_threshold is not listed: plan generation has no adjustment
	// step for it, so it is left at the session's value like any other untunable variable.
}

// costFactorVar is a cost factor: each step adds a penalty of 5 times its current value.
func costFactorVar(def float64, field func(*variable.SessionVars) *float64) exploreVar {
	return exploreVar{
		def: def,
		get: func(vars *variable.SessionVars) any { return *field(vars) },
		set: func(vars *variable.SessionVars, v any) { *field(vars) = v.(float64) },
		adjust: func(val any) any {
			v := val.(float64)
			if v >= 1e6 { // avoid too large penalty.
				return v
			}
			return v * 5
		},
	}
}

// ratioVar is a ratio in [0, 1] where "<=0" means disabled: each step increases it by 0.1.
func ratioVar(def float64, field func(*variable.SessionVars) *float64) exploreVar {
	return exploreVar{
		def: def,
		get: func(vars *variable.SessionVars) any { return *field(vars) },
		set: func(vars *variable.SessionVars, v any) { *field(vars) = v.(float64) },
		adjust: func(val any) any {
			v := val.(float64)
			if v <= 0 {
				return 0.1
			} else if v+0.1 > 1 {
				return v
			}
			return v + 0.1
		},
	}
}

// switchVar is an ON/OFF switch: each step flips it.
func switchVar(def bool, field func(*variable.SessionVars) *bool) exploreVar {
	return exploreVar{
		def:    def,
		get:    func(vars *variable.SessionVars) any { return *field(vars) },
		set:    func(vars *variable.SessionVars, v any) { *field(vars) = v.(bool) },
		adjust: flipSwitch,
	}
}

func flipSwitch(v any) any { return !v.(bool) }

// explorableFixes lists the fix-controls that plan generation knows how to tune, with their
// values in the start state.
var explorableFixes = map[uint64]string{
	fixcontrol.Fix44855: "OFF",
	fixcontrol.Fix45132: "1000",
	fixcontrol.Fix52869: "OFF",
}

// restoreExploredSettings saves everything plan generation may change on the session and returns
// a function that puts it back.
func restoreExploredSettings(vars *variable.SessionVars) (restore func()) {
	costModelVersion := vars.CostModelVersion
	fixControl := vars.OptimizerFixControl
	values := make(map[string]any, len(exploreVars))
	for name, ev := range exploreVars {
		values[name] = ev.get(vars)
	}
	return func() {
		vars.CostModelVersion = costModelVersion
		vars.OptimizerFixControl = fixControl
		for name, ev := range exploreVars {
			ev.set(vars, values[name])
		}
	}
}

// explorableVarsAndFixes drops the variables and fix-controls that plan generation cannot tune.
func explorableVarsAndFixes(vars []string, fixes []uint64) (explorableVars []string, explorableFixIDs []uint64) {
	for _, varName := range vars {
		if _, ok := exploreVars[varName]; ok {
			explorableVars = append(explorableVars, varName)
		}
	}
	for _, fixID := range fixes {
		if _, ok := explorableFixes[fixID]; ok {
			explorableFixIDs = append(explorableFixIDs, fixID)
		}
	}
	return
}

// adjustVar returns the new value of the variable for plan generation.
func adjustVar(varName string, varVal any) (newVarVal any, err error) {
	ev, ok := exploreVars[varName]
	if !ok {
		return nil, fmt.Errorf("unsupported variable %s in plan generation", varName)
	}
	return ev.adjust(varVal), nil
}

// adjustFix returns the new value of the fix-control for plan generation.
func adjustFix(fixID uint64, fixVal string) (newFixVal string, err error) {
	switch fixID {
	case fixcontrol.Fix44855, fixcontrol.Fix52869: // flip the switch
		fixVal = strings.ToUpper(strings.TrimSpace(fixVal))
		if fixVal == vardef.Off {
			return vardef.On, nil
		}
		return vardef.Off, nil
	case fixcontrol.Fix45132:
		num, err := strconv.ParseInt(fixVal, 10, 64)
		if err != nil {
			return "", err
		}
		if num <= 10 {
			return fixVal, nil
		}
		// each time become 50% more aggressive.
		return fmt.Sprintf("%v", num/2), nil
	default:
		return "", fmt.Errorf("unsupported fix-control %d in plan generation", fixID)
	}
}

func getStartState(vars []string, fixes []uint64, indexHintCount int) (*state, error) {
	// use the default values of these vars and fix-controls as the initial state.
	s := &state{
		varNames:   vars,
		fixIDs:     fixes,
		indexHints: make([]*indexHint, indexHintCount),
	}
	for _, varName := range vars {
		ev, ok := exploreVars[varName]
		if !ok {
			return nil, fmt.Errorf("unsupported variable %s in plan generation", varName)
		}
		s.varValues = append(s.varValues, ev.def)
	}

	for _, fixID := range fixes {
		fixVal, ok := explorableFixes[fixID]
		if !ok {
			return nil, fmt.Errorf("unsupported fix-control %d in plan generation", fixID)
		}
		s.fixValues = append(s.fixValues, fixVal)
	}
	return s, nil
}

type tableNameExtractor struct {
	defaultSchema string
	tableNames    map[string]*tableName
}

type selectOffsetAssigner struct {
	offset int
}

func (a *selectOffsetAssigner) Enter(in ast.Node) (skipChildren bool) {
	if sel, ok := in.(*ast.SelectStmt); ok {
		a.offset++
		sel.QueryBlockOffset = a.offset
	}
	return false
}

func (*selectOffsetAssigner) Leave(ast.Node) (ok bool) {
	return true
}

type subqueryOffsetExtractor struct {
	offsets map[int]struct{}
}

func (e *subqueryOffsetExtractor) Enter(in ast.Node) (skipChildren bool) {
	if subq, ok := in.(*ast.SubqueryExpr); ok {
		collectSubqueryOffsets(subq.Query, e.offsets)
	}
	return false
}

func (*subqueryOffsetExtractor) Leave(ast.Node) bool {
	return true
}

func collectSubqueryOffsets(node ast.ResultSetNode, offsets map[int]struct{}) {
	if node == nil {
		return
	}
	switch n := node.(type) {
	case *ast.SelectStmt:
		if n.QueryBlockOffset > 0 {
			offsets[n.QueryBlockOffset] = struct{}{}
		}
	case *ast.SetOprStmt:
		collectSubqueryOffsetsFromSelectList(n.SelectList, offsets)
	}
}

func collectSubqueryOffsetsFromSelectList(list *ast.SetOprSelectList, offsets map[int]struct{}) {
	if list == nil {
		return
	}
	for _, sel := range list.Selects {
		switch n := sel.(type) {
		case *ast.SelectStmt:
			if n.QueryBlockOffset > 0 {
				offsets[n.QueryBlockOffset] = struct{}{}
			}
		case *ast.SetOprStmt:
			collectSubqueryOffsetsFromSelectList(n.SelectList, offsets)
		}
	}
}

// Enter implements ast.InPlaceVisitor interface.
func (e *tableNameExtractor) Enter(in ast.Node) (skipChildren bool) {
	if name, ok := in.(*ast.TableName); ok {
		t := &tableName{
			schema: name.Schema.L,
			name:   name.Name.L,
		}
		if t.schema == "" {
			t.schema = e.defaultSchema
		}
		if _, ok := e.tableNames[t.String()]; !ok {
			e.tableNames[t.String()] = t
		}
	}
	return false
}

// Leave implements ast.InPlaceVisitor interface.
func (*tableNameExtractor) Leave(ast.Node) bool {
	return true
}

// extractSelectTableNames returns the table names in the SELECT statement.
func extractSelectTableNames(defaultSchema string, node ast.StmtNode) []*tableName {
	selStmt, isSel := node.(*ast.SelectStmt)
	if !isSel {
		return nil // only support SELECT statement for now
	}
	extractor := &tableNameExtractor{
		defaultSchema: defaultSchema,
		tableNames:    make(map[string]*tableName),
	}
	ast.Walk(selStmt, extractor)

	names := make([]*tableName, 0, len(extractor.tableNames))
	for _, name := range extractor.tableNames {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		return names[i].String() < names[j].String()
	})
	return names
}

func extractNoDecorrelateQBs(node ast.StmtNode) []ast.CIStr {
	selStmt, isSel := node.(*ast.SelectStmt)
	if !isSel {
		return nil // only support SELECT statement for now
	}

	assigner := &selectOffsetAssigner{}
	ast.Walk(selStmt, assigner)

	extractor := &subqueryOffsetExtractor{offsets: make(map[int]struct{})}
	ast.Walk(selStmt, extractor)

	if len(extractor.offsets) == 0 {
		return nil
	}

	qbNames := make([]ast.CIStr, 0, len(extractor.offsets))
	topOffset := selStmt.QueryBlockOffset
	for offset := range extractor.offsets {
		if offset == topOffset {
			continue
		}
		qbName, err := hint.GenerateQBName(hint.TypeSelect, offset)
		if err != nil {
			continue
		}
		qbNames = append(qbNames, qbName)
	}
	sort.Slice(qbNames, func(i, j int) bool {
		return qbNames[i].L < qbNames[j].L
	})
	return qbNames
}

type predicateColumnExtractor struct {
	table         *tableName
	columns       map[string]struct{}
	allowAnyTable bool
}

func (e *predicateColumnExtractor) Enter(in ast.Node) (skipChildren bool) {
	switch n := in.(type) {
	case *ast.SubqueryExpr:
		// Only consider predicates in the current SELECT, skip inner queries to avoid mixing scopes.
		return true
	case *ast.ColumnNameExpr:
		if n.Name == nil {
			return false
		}
		if !e.allowAnyTable {
			if n.Name.Table.L == "" {
				return false
			}
			if !matchesColumnTable(e.table, n.Name) {
				return false
			}
		} else if n.Name.Schema.L != "" && n.Name.Schema.L != e.table.schema {
			return false
		}
		e.columns[n.Name.Name.L] = struct{}{}
	}
	return false
}

func (*predicateColumnExtractor) Leave(ast.Node) bool {
	return true
}

func matchesColumnTable(target *tableName, name *ast.ColumnName) bool {
	if target == nil || name == nil {
		return false
	}
	if name.Schema.L != "" && name.Schema.L != target.schema {
		return false
	}
	if name.Table.L == "" {
		return false
	}
	if name.Table.L == target.name {
		return true
	}
	return target.alias != "" && name.Table.L == target.alias
}

func extractSelectTableNamesWithAlias(defaultSchema string, selStmt *ast.SelectStmt) []*tableName {
	if selStmt.From == nil || selStmt.From.TableRefs == nil {
		return nil
	}
	tables := make(map[string]*tableName)
	var collectTable func(node ast.ResultSetNode)
	collectTable = func(node ast.ResultSetNode) {
		switch n := node.(type) {
		case *ast.Join:
			collectTable(n.Left)
			collectTable(n.Right)
		case *ast.TableSource:
			alias := n.AsName.L
			switch src := n.Source.(type) {
			case *ast.TableName:
				t := &tableName{
					schema: src.Schema.L,
					name:   src.Name.L,
					alias:  alias,
				}
				if t.schema == "" {
					t.schema = defaultSchema
				}
				key := fmt.Sprintf("%s.%s:%s", t.schema, t.name, t.alias)
				tables[key] = t
			case *ast.Join:
				collectTable(src)
			}
		}
	}
	collectTable(selStmt.From.TableRefs)
	if len(tables) == 0 {
		return nil
	}
	names := make([]*tableName, 0, len(tables))
	for _, name := range tables {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		return names[i].String() < names[j].String()
	})
	return names
}

func collectJoinPredicates(node ast.ResultSetNode, extractor *predicateColumnExtractor) {
	switch n := node.(type) {
	case *ast.Join:
		if n.On != nil && n.On.Expr != nil {
			ast.Walk(n.On.Expr, extractor)
		}
		collectJoinPredicates(n.Left, extractor)
		collectJoinPredicates(n.Right, extractor)
	case *ast.TableSource:
		if join, ok := n.Source.(*ast.Join); ok {
			collectJoinPredicates(join, extractor)
		}
	}
}

func extractSelectIndexHints(sctx sessionctx.Context, defaultSchema string, node ast.StmtNode) [][]*indexHint {
	selStmt, isSel := node.(*ast.SelectStmt)
	if !isSel {
		return nil
	}
	tableNames := extractSelectTableNamesWithAlias(defaultSchema, selStmt)
	if len(tableNames) == 0 {
		return nil
	}
	allowAnyTable := len(tableNames) == 1
	hintOptions := make([][]*indexHint, 0, len(tableNames))
	for _, target := range tableNames {
		options := make([]*indexHint, 0, 4)
		options = append(options, nil) // empty option to avoid forcing index paths
		extractor := &predicateColumnExtractor{
			table:         target,
			columns:       make(map[string]struct{}),
			allowAnyTable: allowAnyTable,
		}
		if selStmt.Where != nil {
			ast.Walk(selStmt.Where, extractor)
		}
		if selStmt.From != nil && selStmt.From.TableRefs != nil {
			collectJoinPredicates(selStmt.From.TableRefs, extractor)
		}
		if len(extractor.columns) == 0 {
			hintOptions = append(hintOptions, options)
			continue
		}
		tblInfo, err := sctx.GetLatestInfoSchema().TableInfoByName(ast.NewCIStr(target.schema), ast.NewCIStr(target.name))
		if err != nil {
			hintOptions = append(hintOptions, options)
			continue
		}
		useInvisible := sctx.GetSessionVars().OptimizerUseInvisibleIndexes
		seen := make(map[string]struct{})
		for _, index := range tblInfo.Indices {
			if index.State != model.StatePublic {
				continue
			}
			if !useInvisible && index.Invisible {
				continue
			}
			if index.IsColumnarIndex() || index.InvertedInfo != nil {
				continue
			}
			if tblInfo.IsCommonHandle && index.Primary {
				continue
			}
			if len(index.Columns) == 0 {
				continue
			}
			if _, ok := extractor.columns[index.Columns[0].Name.L]; !ok {
				continue
			}
			hint := &indexHint{
				table: target,
				index: index.Name.O,
			}
			if _, ok := seen[hint.index]; ok {
				continue
			}
			seen[hint.index] = struct{}{}
			options = append(options, hint)
		}
		hintOptions = append(hintOptions, options)
	}
	return hintOptions
}

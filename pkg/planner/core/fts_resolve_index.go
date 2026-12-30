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

package core

import (
	"context"
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tipb/go-tipb"
)

const maxFTSTopK = ^uint32(0)

func ftsScoreCall(expr ast.ExprNode) *ast.FuncCallExpr {
	if fn, ok := getInnerFromParenthesesAndUnaryPlus(expr).(*ast.FuncCallExpr); ok && fn.FnName.L == ast.FTSScore {
		return fn
	}
	return nil
}

func usesFTSScore(sel *ast.SelectStmt) bool {
	return slices.ContainsFunc(sel.Fields.Fields, func(f *ast.SelectField) bool { return ftsScoreCall(f.Expr) != nil }) ||
		sel.OrderBy != nil && slices.ContainsFunc(sel.OrderBy.Items, func(item *ast.ByItem) bool { return ftsScoreCall(item.Expr) != nil })
}

// Only standalone SELECT and ORDER BY items can reference the scan score.
// Bind before folding and column pruning so the zero-argument call is a per-row value.
func (b *PlanBuilder) rewriteSelectOrOrderBy(ctx context.Context, expr ast.ExprNode, p base.LogicalPlan,
	aggMapper map[*ast.AggregateFuncExpr]int, windowMapper map[*ast.WindowFuncExpr]int,
) (expression.Expression, base.LogicalPlan, error) {
	fn := ftsScoreCall(expr)
	if fn == nil {
		return b.rewriteWithPreprocess(ctx, expr, p, aggMapper, windowMapper, true, nil)
	}
	if err := expression.VerifyArgsWrapper(fn.FnName.L, len(fn.Args)); err != nil {
		return nil, nil, err
	}
	input := p
	var proj *logicalop.LogicalProjection
	if b.curClause == orderByClause {
		proj, _ = p.(*logicalop.LogicalProjection)
		if proj != nil {
			input = proj.Children()[0]
		}
	}
	sel, ok := input.(*logicalop.LogicalSelection)
	if !ok || sel.QueryBlockOffset() != b.getSelectOffset() || !containsFullTextSearchFn(sel.Conditions) {
		return nil, nil, plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() requires a full-text match in WHERE of the same query block")
	}
	ds, ok := sel.Children()[0].(*logicalop.DataSource)
	if !ok {
		return nil, nil, plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() requires a single-table full-text query")
	}
	score := ds.EnsureFTSScoreColumn()
	if proj != nil && !proj.Schema().Contains(score) {
		// buildSelect trims this sort-only column from the result. A position
		// in ORDER BY must not be able to address it.
		aux := score.Clone().(*expression.Column)
		aux.IsHidden = true
		proj.Exprs = append(proj.Exprs, score)
		proj.Schema().Append(aux)
		proj.SetOutputNames(append(proj.OutputNames(), types.EmptyName))
	}
	return score, p, nil
}

func mixedFTSScoreError() error {
	return plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() cannot be combined with individual FTS_MATCH_WORD() scores")
}

// Check after alias and position resolution, before LIMIT or pruning can
// remove an invalid sort key. Only this block's scan can supply a total score.
func checkFTSScoreUsage(input, plan base.LogicalPlan, hasLimit bool) error {
	sel, ok := input.(*logicalop.LogicalSelection)
	if !ok {
		return nil
	}
	ds, ok := sel.Children()[0].(*logicalop.DataSource)
	if !ok {
		return nil
	}
	score := ds.FTSScoreColumn()
	if score == nil {
		return nil
	}
	if sort, ok := plan.(*logicalop.LogicalSort); ok {
		for i, item := range sort.ByItems {
			if score.EqualColumn(item.Expr) {
				if i != 0 || !hasLimit {
					return plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() must be the first item in ORDER BY and requires LIMIT")
				}
			}
			if expression.ContainsFullTextSearchFn(item.Expr) {
				return mixedFTSScoreError()
			}
		}
		plan = sort.Children()[0]
	}
	proj, ok := plan.(*logicalop.LogicalProjection)
	if !ok || proj.Children()[0] != input {
		return plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() requires a single-table full-text query")
	}
	if containsFullTextSearchFn(proj.Exprs) {
		return mixedFTSScoreError()
	}
	return nil
}

// FullTextIndexPlanVisitor tracks the parent chain above each DataSource for
// the FTS Projection and TopN resolvers.
type FullTextIndexPlanVisitor struct {
	parents           []base.LogicalPlan
	onEnterDataSource func(v *FullTextIndexPlanVisitor, ds *logicalop.DataSource) (bool, error)
}

func (v *FullTextIndexPlanVisitor) getParent(n int) base.LogicalPlan {
	idx := len(v.parents) - 1 - n
	if idx >= 0 {
		return v.parents[idx]
	}
	return nil
}

func (v *FullTextIndexPlanVisitor) visit(plan base.LogicalPlan) (bool, error) {
	if ds, ok := plan.(*logicalop.DataSource); ok {
		return v.onEnterDataSource(v, ds)
	}

	v.parents = append(v.parents, plan)
	children := plan.Children()
	changed := false
	for _, child := range children {
		childChanged, err := v.visit(child)
		if err != nil {
			return false, err
		}
		changed = changed || childChanged
	}
	v.parents = v.parents[:len(v.parents)-1]
	return changed, nil
}

func joinContainsFullTextSearch(join *logicalop.LogicalJoin) bool {
	for _, cond := range join.EqualConditions {
		if expression.ContainsFullTextSearchFn(cond) {
			return true
		}
	}
	for _, cond := range join.NAEQConditions {
		if expression.ContainsFullTextSearchFn(cond) {
			return true
		}
	}
	return containsFullTextSearchFn(join.LeftConditions) ||
		containsFullTextSearchFn(join.RightConditions) ||
		containsFullTextSearchFn(join.OtherConditions)
}

func invalidFTSWhereShapeError() error {
	return plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD() must be a direct top-level conjunct owned by one data source")
}

func unresolvedFTSWhereError() error {
	return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSWhereSingleIndexErrMsg)
}

// Projection elimination can bring a single-match score from another block
// onto this scan. Never mark branches as filters on a pre-bound total score.
func bindFTSMatchScore(ds *logicalop.DataSource, expr expression.Expression, clause string) error {
	query := ds.FTSQueryInfo()
	if query.QueryType == tipb.FTSQueryType_FTSQueryTypeWithScore {
		return mixedFTSScoreError()
	}
	candidate, ok := ds.BindFTSScoringExpression(expr, ds.PossibleAccessPaths[0].Index)
	if !ok || len(query.MatchExpr) != 1 || !expression.FTSQueryPBMatchesScoringExpr(&query.MatchExpr[0], candidate) {
		return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in %s must match the one in WHERE", clause)
	}
	return nil
}

// FullTextIndexResolverTopN resolves matching ORDER BY FTS_MATCH_WORD() LIMIT
// expressions after TopN rewrite.
type FullTextIndexResolverTopN struct{}

// Name returns the name of this optimization rule.
func (*FullTextIndexResolverTopN) Name() string {
	return "fts_resolve_index_topn"
}

// Optimize applies TopN optimization for full-text search queries.
func (o *FullTextIndexResolverTopN) Optimize(
	_ context.Context,
	plan base.LogicalPlan,
) (base.LogicalPlan, bool, error) {
	if !plan.SCtx().GetSessionVars().StmtCtx.FTSFunctionIsUsed {
		return plan, false, nil
	}
	visitor := &FullTextIndexPlanVisitor{onEnterDataSource: o.onEnterDataSource}
	isChanged, err := visitor.visit(plan)
	return plan, isChanged, err
}

func (*FullTextIndexResolverTopN) onEnterDataSource(v *FullTextIndexPlanVisitor, ds *logicalop.DataSource) (bool, error) {
	if ds.FTSQueryInfo() == nil {
		return false, nil
	}

	parent0 := v.getParent(0)
	if parent0 == nil {
		return false, nil
	}
	var planSelection *logicalop.LogicalSelection
	var planTopN *logicalop.LogicalTopN
	if selection, ok := parent0.(*logicalop.LogicalSelection); ok {
		planSelection = selection
		parent1 := v.getParent(1)
		if parent1 == nil {
			return false, nil
		}
		var ok bool
		planTopN, ok = parent1.(*logicalop.LogicalTopN)
		if !ok {
			return false, nil
		}
	} else {
		var ok bool
		planTopN, ok = parent0.(*logicalop.LogicalTopN)
		if !ok {
			return false, nil
		}
	}
	if len(planTopN.ByItems) == 0 {
		return false, nil
	}

	item := planTopN.ByItems[0]
	score := ds.FTSScoreColumn()
	if expression.InterpretFullTextSearchExpr(item.Expr) != nil {
		if err := bindFTSMatchScore(ds, item.Expr, "ORDER BY"); err != nil {
			return false, err
		}
		item.Expr = score
	} else if score == nil || !score.EqualColumn(item.Expr) {
		return false, nil
	}

	if planSelection == nil && item.Desc && len(planTopN.ByItems) == 1 {
		// Record the candidate bound. Physical scan construction checks the final
		// table filters and handle restrictions before applying it to the index.
		topK := planTopN.Offset + planTopN.Count
		if topK > uint64(maxFTSTopK) {
			topK = uint64(maxFTSTopK)
		}
		topKValue := uint32(topK)
		ds.FTSQueryInfo().TopK = &topKValue
	}
	return true, nil
}

// FullTextIndexResolverProjection resolves matching FTS_MATCH_WORD()
// expressions in SELECT fields to the FTS score column produced by the scan.
type FullTextIndexResolverProjection struct{}

// Name returns the name of this optimization rule.
func (*FullTextIndexResolverProjection) Name() string {
	return "fts_resolve_index_projection"
}

// Optimize applies projection optimization for full-text search queries.
func (o *FullTextIndexResolverProjection) Optimize(
	_ context.Context,
	plan base.LogicalPlan,
) (base.LogicalPlan, bool, error) {
	if !plan.SCtx().GetSessionVars().StmtCtx.FTSFunctionIsUsed {
		return plan, false, nil
	}
	visitor := &FullTextIndexPlanVisitor{onEnterDataSource: o.onEnterDataSource}
	isChanged, err := visitor.visit(plan)
	return plan, isChanged, err
}

func (*FullTextIndexResolverProjection) onEnterDataSource(v *FullTextIndexPlanVisitor, ds *logicalop.DataSource) (bool, error) {
	if ds.FTSQueryInfo() == nil {
		return false, nil
	}

	var planSelection *logicalop.LogicalSelection
	var planTopN *logicalop.LogicalTopN
	var planProjection *logicalop.LogicalProjection
	for i := len(v.parents) - 1; i >= 0; i-- {
		stopHere := false
		switch p := v.parents[i].(type) {
		case *logicalop.LogicalSelection:
			if planTopN != nil || planProjection != nil || planSelection != nil {
				return false, nil
			}
			planSelection = p
		case *logicalop.LogicalTopN:
			if planTopN != nil || planProjection != nil {
				return false, nil
			}
			planTopN = p
		case *logicalop.LogicalProjection:
			planProjection = p
			stopHere = true
		default:
			return false, nil
		}
		if stopHere {
			break
		}
	}
	if planProjection == nil {
		return false, nil
	}

	matchedProjections := make([]int, 0, len(planProjection.Exprs))
	for i, expr := range planProjection.Exprs {
		ftsInfo := expression.InterpretFullTextSearchExpr(expr)
		if ftsInfo == nil {
			continue
		}
		if err := bindFTSMatchScore(ds, expr, "SELECT"); err != nil {
			return false, err
		}
		matchedProjections = append(matchedProjections, i)
	}
	if len(matchedProjections) == 0 {
		return false, nil
	}

	scoreColumn := ds.FTSScoreColumn()
	for _, idx := range matchedProjections {
		planProjection.Exprs[idx] = scoreColumn
		planProjection.Schema().Columns[idx].RetType = logicalop.NewFTSScoreFieldType()
	}
	return true, nil
}

// FullTextIndexResolverRejectRemaining rejects unsupported FTS_MATCH_WORD()
// patterns left after the pushdown rewrite rules.
type FullTextIndexResolverRejectRemaining struct{}

// Name returns the name of this optimization rule.
func (*FullTextIndexResolverRejectRemaining) Name() string {
	return "fts_resolve_reject_remaining"
}

// Optimize validates remaining full-text search usage.
func (o *FullTextIndexResolverRejectRemaining) Optimize(
	_ context.Context,
	plan base.LogicalPlan,
) (base.LogicalPlan, bool, error) {
	if !plan.SCtx().GetSessionVars().StmtCtx.FTSFunctionIsUsed {
		return plan, false, nil
	}
	if err := o.visit(plan); err != nil {
		return plan, false, err
	}
	return plan, false, nil
}

func (o *FullTextIndexResolverRejectRemaining) visit(plan base.LogicalPlan) error {
	// A failed WHERE binding also leaves score expressions unresolved in
	// Projection and TopN. Report the underlying error before checking them.
	for _, child := range plan.Children() {
		if err := o.visit(child); err != nil {
			return err
		}
	}
	switch p := plan.(type) {
	case *logicalop.LogicalProjection:
		for _, expr := range p.Exprs {
			if expression.InterpretFullTextSearchExpr(expr) != nil {
				return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in SELECT requires a matching 'FTS_MATCH_WORD()' in WHERE. A valid example: SELECT FTS_MATCH_WORD(...) FROM <TABLE> WHERE FTS_MATCH_WORD(...)")
			}
			if expression.ContainsFullTextSearchFn(expr) {
				return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in SELECT must not be wrapped in expressions. A valid example: SELECT FTS_MATCH_WORD(...) FROM <TABLE> WHERE FTS_MATCH_WORD(...)")
			}
		}
	case *logicalop.LogicalUnionScan:
		if containsFullTextSearchFn(p.Conditions) {
			return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSMatchWordDirtyTxnErrMsg)
		}
	case *logicalop.DataSource:
		if err := p.FTSResolveError(); err != nil {
			return err
		}
		conditions := p.AllConds
		if query := p.FTSQueryInfo(); query != nil {
			conditions = p.PossibleAccessPaths[0].TableFilters
			// Both scoring modes must agree with the final pruned scan schema.
			query.QueryType = tipb.FTSQueryType_FTSQueryTypeNoScore
			if p.FTSScoreColumn() != nil {
				query.QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
			}
		} else if p.FTSScoreColumn() != nil || containsFullTextSearchFn(p.PushedDownConds) {
			return unresolvedFTSWhereError()
		}
		if containsFullTextSearchFn(conditions) {
			return unresolvedFTSWhereError()
		}
	case *logicalop.LogicalApply:
		if joinContainsFullTextSearch(&p.LogicalJoin) {
			return invalidFTSWhereShapeError()
		}
	case *logicalop.LogicalJoin:
		if joinContainsFullTextSearch(p) {
			return invalidFTSWhereShapeError()
		}
	case *logicalop.LogicalSelection:
		if len(p.Children()) == 1 {
			if _, ok := p.Children()[0].(*logicalop.LogicalUnionScan); ok && containsFullTextSearchFn(p.Conditions) {
				return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSMatchWordDirtyTxnErrMsg)
			}
		}
		if containsFullTextSearchFn(p.Conditions) {
			return unresolvedFTSWhereError()
		}
	case *logicalop.LogicalAggregation:
		if containsFullTextSearchFn(p.GroupByItems) {
			return unsupportedFTSContextError("GROUP BY")
		}
		for _, aggFunc := range p.AggFuncs {
			if containsFullTextSearchFn(aggFunc.Args) {
				return unsupportedFTSContextError("aggregate function arguments")
			}
			for _, item := range aggFunc.OrderByItems {
				if expression.ContainsFullTextSearchFn(item.Expr) {
					return unsupportedFTSContextError("aggregate function ORDER BY")
				}
			}
		}
	case *logicalop.LogicalWindow:
		for _, windowFunc := range p.WindowFuncDescs {
			if containsFullTextSearchFn(windowFunc.Args) {
				return unsupportedFTSContextError("window function arguments")
			}
		}
	case *logicalop.LogicalTopN:
		for i, item := range p.ByItems {
			if expression.ContainsFullTextSearchFn(item.Expr) {
				if i > 0 {
					return plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD() must be used as the first item in ORDER BY. A valid example: SELECT * FROM <TABLE> WHERE FTS_MATCH_WORD(...) ORDER BY FTS_MATCH_WORD(...) LIMIT ..")
				}
				if expression.InterpretFullTextSearchExpr(item.Expr) == nil {
					return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in ORDER BY must not be wrapped in expressions")
				}
				return plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in ORDER BY requires a matching 'FTS_MATCH_WORD()' in WHERE. A valid example: SELECT * FROM <TABLE> WHERE FTS_MATCH_WORD(...) ORDER BY FTS_MATCH_WORD(...) LIMIT ..")
			}
		}
	case *logicalop.LogicalSort:
		for _, item := range p.ByItems {
			if expression.ContainsFullTextSearchFn(item.Expr) {
				return plannererrors.ErrWrongUsage.FastGen("Currently 'FTS_MATCH_WORD()' in ORDER BY without a LIMIT clause is not supported, try specify a very large LIMIT as a workaround")
			}
		}
	}
	return nil
}

func containsFullTextSearchFn(exprs []expression.Expression) bool {
	for _, expr := range exprs {
		if expression.ContainsFullTextSearchFn(expr) {
			return true
		}
	}
	return false
}

func unsupportedFTSContextError(contextName string) error {
	return plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD() is not supported in " + contextName)
}

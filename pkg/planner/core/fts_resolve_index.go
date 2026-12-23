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
	"strings"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tipb/go-tipb"
)

const maxFTSTopK = ^uint32(0)

// resolveFTSScore binds the zero-argument call before folding and column
// pruning, so ORDER BY treats it as a per-row value. Do not look through a
// derived table or bind to a different query block's full-text predicate.
func (ctx *exprRewriterPlanCtx) resolveFTSScore() (*expression.Column, error) {
	if ctx == nil || ctx.builder == nil || (ctx.curClause != fieldList && ctx.curClause != orderByClause) {
		return nil, plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() is only supported in SELECT and ORDER BY")
	}
	plan := ctx.plan
	var projection *logicalop.LogicalProjection
	if ctx.curClause == orderByClause {
		projection, _ = plan.(*logicalop.LogicalProjection)
		if projection != nil {
			plan = projection.Children()[0]
		}
	}
	selection, ok := plan.(*logicalop.LogicalSelection)
	if !ok || selection.QueryBlockOffset() != ctx.builder.getSelectOffset() || !containsFullTextSearchFn(selection.Conditions) {
		return nil, plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() requires a full-text match in WHERE of the same query block")
	}
	ds, ok := selection.Children()[0].(*logicalop.DataSource)
	if !ok {
		return nil, plannererrors.ErrWrongUsage.FastGen("FTS_SCORE() requires a single full-text data source")
	}
	score := ds.EnsureFTSScoreColumn()
	if projection != nil && !projection.Schema().Contains(score) {
		// buildSelect trims auxiliary sort columns from the final result.
		projection.Exprs = append(projection.Exprs, score)
		projection.Schema().Append(score)
		projection.SetOutputNames(append(projection.OutputNames(), types.EmptyName))
	}
	return score, nil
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
	return plannererrors.ErrWrongUsage.FastGen("each full-text predicate must be a supported boolean expression covered by a single full-text index")
}

func ftsScoreExprMatchesDataSource(ds *logicalop.DataSource, expr expression.Expression) bool {
	if ds == nil || ds.FTSQueryInfo() == nil || len(ds.FTSQueryInfo().MatchExpr) != 1 ||
		len(ds.PossibleAccessPaths) != 1 || ds.PossibleAccessPaths[0].FTSQueryInfo == nil {
		return false
	}
	candidate, ok := ds.BindFTSScoringExpression(expr, ds.PossibleAccessPaths[0].Index)
	return ok && expression.FTSQueryPBMatchesScoringExpr(&ds.FTSQueryInfo().MatchExpr[0], candidate)
}

// FullTextIndexResolverTopN binds legacy match expressions and identifies
// descending TopN on the full-text score after TopN rewrite.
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

	queryInfo := ds.FTSQueryInfo()
	item := planTopN.ByItems[0]
	score := ds.FTSScoreColumn()
	if ftsInfo := expression.InterpretFullTextSearchExpr(item.Expr); ftsInfo != nil {
		if !ftsScoreExprMatchesDataSource(ds, item.Expr) {
			return false, plannererrors.ErrWrongUsage.FastGen("'%s()' in ORDER BY must match the one in WHERE. Use FTS_SCORE() for a boolean query", strings.ToUpper(ftsInfo.FuncName))
		}
		item.Expr = score
	} else if score == nil || !score.EqualColumn(item.Expr) {
		return false, nil
	}

	queryInfo.QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
	if planSelection == nil && item.Desc && len(planTopN.ByItems) == 1 {
		// Record the candidate bound. Physical scan construction checks the final
		// table filters and handle restrictions before applying it to the index.
		topK := planTopN.Offset + planTopN.Count
		if topK > uint64(maxFTSTopK) {
			topK = uint64(maxFTSTopK)
		}
		topKValue := uint32(topK)
		queryInfo.TopK = &topKValue
	}
	return true, nil
}

// FullTextIndexResolverProjection resolves matching full-text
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

	var hasSelection, hasLimit bool
	var planProjection *logicalop.LogicalProjection
	// A residual filter and an optional row bound may sit between the
	// projection and its scan. A plain LIMIT needs no score sort key.
	for i := len(v.parents) - 1; i >= 0 && planProjection == nil; i-- {
		switch p := v.parents[i].(type) {
		case *logicalop.LogicalSelection:
			if hasLimit || hasSelection {
				return false, nil
			}
			hasSelection = true
		case *logicalop.LogicalTopN, *logicalop.LogicalLimit:
			if hasLimit {
				return false, nil
			}
			hasLimit = true
		case *logicalop.LogicalProjection:
			planProjection = p
		default:
			return false, nil
		}
	}
	if planProjection == nil {
		return false, nil
	}

	queryInfo := ds.FTSQueryInfo()
	matchedProjections := make([]int, 0, len(planProjection.Exprs))
	for i, expr := range planProjection.Exprs {
		ftsInfo := expression.InterpretFullTextSearchExpr(expr)
		if ftsInfo == nil {
			continue
		}
		if !ftsScoreExprMatchesDataSource(ds, expr) {
			return false, plannererrors.ErrWrongUsage.FastGen("'%s()' in SELECT must match the one in WHERE. Use FTS_SCORE() for a boolean query", strings.ToUpper(ftsInfo.FuncName))
		}
		matchedProjections = append(matchedProjections, i)
	}
	if len(matchedProjections) == 0 {
		return false, nil
	}

	scoreColumn := ds.FTSScoreColumn()
	for _, idx := range matchedProjections {
		planProjection.Exprs[idx] = scoreColumn
	}
	queryInfo.QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
	return true, nil
}

// FullTextIndexResolverRejectRemaining rejects unsupported full-text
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
	switch p := plan.(type) {
	case *logicalop.LogicalProjection:
		for _, expr := range p.Exprs {
			if info := expression.InterpretFullTextSearchExpr(expr); info != nil {
				name := strings.ToUpper(info.FuncName)
				return plannererrors.ErrWrongUsage.FastGen("'%[1]s()' in SELECT requires a matching '%[1]s()' in WHERE. A valid example: SELECT %[1]s(...) FROM <TABLE> WHERE %[1]s(...)", name)
			}
			if name := expression.FullTextSearchFuncName(expr); name != "" {
				return plannererrors.ErrWrongUsage.FastGen("'%[1]s()' in SELECT must not be wrapped in expressions. A valid example: SELECT %[1]s(...) FROM <TABLE> WHERE %[1]s(...)", strings.ToUpper(name))
			}
		}
	case *logicalop.LogicalUnionScan:
		if containsFullTextSearchFn(p.Conditions) {
			return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSDirtyTxnErrMsg, strings.ToUpper(expression.FullTextSearchFuncName(p.Conditions...)))
		}
	case *logicalop.DataSource:
		if err := p.FTSResolveError(); err != nil {
			return err
		}
		conditions := p.AllConds
		if p.FTSQueryInfo() != nil {
			conditions = p.PossibleAccessPaths[0].TableFilters
		}
		if containsFullTextSearchFn(conditions) || p.FTSQueryInfo() == nil && (p.FTSScoreColumn() != nil || containsFullTextSearchFn(p.PushedDownConds)) {
			return invalidFTSWhereShapeError()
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
				return plannererrors.ErrWrongUsage.FastGen(logicalop.FTSDirtyTxnErrMsg, strings.ToUpper(expression.FullTextSearchFuncName(p.Conditions...)))
			}
		}
		if containsFullTextSearchFn(p.Conditions) {
			return invalidFTSWhereShapeError()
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
			if name := expression.FullTextSearchFuncName(item.Expr); name != "" {
				if i > 0 {
					return plannererrors.ErrWrongUsage.FastGen("%[1]s() must be used as the first item in ORDER BY. A valid example: SELECT * FROM <TABLE> WHERE %[1]s(...) ORDER BY %[1]s(...) LIMIT ..", strings.ToUpper(name))
				}
				return plannererrors.ErrWrongUsage.FastGen("Unsupported '%[1]s()' usage. It must be used with a WHERE clause and must be used alone. A valid example: SELECT * FROM <TABLE> WHERE %[1]s(...) ORDER BY %[1]s(...) LIMIT ..", strings.ToUpper(name))
			}
		}
	case *logicalop.LogicalSort:
		for _, item := range p.ByItems {
			if name := expression.FullTextSearchFuncName(item.Expr); name != "" {
				return plannererrors.ErrWrongUsage.FastGen("Currently '%[1]s()' in ORDER BY without a LIMIT clause is not supported, try specify a very large LIMIT as a workaround", strings.ToUpper(name))
			}
		}
	}
	for _, child := range plan.Children() {
		if err := o.visit(child); err != nil {
			return err
		}
	}
	return nil
}

func containsFullTextSearchFn(exprs []expression.Expression) bool {
	return expression.FullTextSearchFuncName(exprs...) != ""
}

func unsupportedFTSContextError(contextName string) error {
	return plannererrors.ErrWrongUsage.FastGen("Full-text match is not supported in " + contextName)
}

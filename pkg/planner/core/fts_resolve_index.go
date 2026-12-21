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

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tipb/go-tipb"
)

const maxFTSTopK = ^uint32(0)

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

// scoreConsumers recognizes Projection -> [TopN or Limit] -> [Selection] -> scan.
// A plain Limit can pass a score to its own projection, but it must not expose
// the score of a limited derived table to the outer query block.
func (v *FullTextIndexPlanVisitor) scoreConsumers() (selection *logicalop.LogicalSelection, topN *logicalop.LogicalTopN, projection *logicalop.LogicalProjection) {
	i := 0
	selection, _ = v.getParent(i).(*logicalop.LogicalSelection)
	if selection != nil {
		i++
	}
	switch p := v.getParent(i).(type) {
	case *logicalop.LogicalTopN:
		topN = p
		i++
	case *logicalop.LogicalLimit:
		projection, _ = v.getParent(i + 1).(*logicalop.LogicalProjection)
		if p.IsPartial || len(p.PartitionBy) != 0 || projection == nil || projection.QueryBlockOffset() != p.QueryBlockOffset() {
			return selection, nil, nil
		}
		return selection, nil, projection
	}
	projection, _ = v.getParent(i).(*logicalop.LogicalProjection)
	return selection, topN, projection
}

// resolveFTSScore returns nil for expressions outside this rule's scope. The
// final validation rule rejects any unsupported FTS expressions left behind.
func resolveFTSScore(ds *logicalop.DataSource, expr expression.Expression, clause string) (*expression.Column, error) {
	if expression.InterpretFullTextSearchExpr(expr) == nil {
		return nil, nil
	}
	// Report a failed WHERE binding before diagnosing a missing score, but
	// only for references to this source.
	if err := ds.FTSResolveError(); err != nil && expression.ExprFromSchema(expr, ds.Schema()) {
		return nil, err
	}
	query := ds.FTSQueryInfo()
	if query == nil {
		return nil, nil
	}
	candidate, ok := ds.BindFTSScoringExpression(expr, ds.PossibleAccessPaths[0].Index)
	if !ok || len(query.MatchExpr) != 1 || !expression.FTSQueryPBMatchesScoringExpr(&query.MatchExpr[0], candidate) {
		return nil, plannererrors.ErrWrongUsage.FastGen("'FTS_MATCH_WORD()' in %s must match the one in WHERE", clause)
	}
	for _, col := range ds.Schema().Columns {
		if col.ID == model.VirtualColFTSScoreID {
			return col, nil
		}
	}
	return nil, plannererrors.ErrWrongUsage.FastGen("full-text score column is missing from the data source")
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
	if ds.FTSQueryInfo() == nil && ds.FTSResolveError() == nil {
		return false, nil
	}
	selection, topN, _ := v.scoreConsumers()
	if topN == nil || len(topN.ByItems) == 0 {
		return false, nil
	}
	first := topN.ByItems[0]
	score, err := resolveFTSScore(ds, first.Expr, "ORDER BY")
	if err != nil || score == nil {
		return false, err
	}

	first.Expr = score
	query := ds.FTSQueryInfo()
	query.QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
	// This is only a candidate. The scan also checks final table filters and
	// handle ranges. The maximum uint32 is the protocol's unbounded sentinel.
	if selection == nil && len(topN.PartitionBy) == 0 && len(topN.ByItems) == 1 && first.Desc &&
		topN.Count > 0 && topN.Count < uint64(maxFTSTopK) && topN.Offset < uint64(maxFTSTopK)-topN.Count {
		k := uint32(topN.Offset + topN.Count)
		query.TopK = &k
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
	if ds.FTSQueryInfo() == nil && ds.FTSResolveError() == nil {
		return false, nil
	}
	_, _, projection := v.scoreConsumers()
	if projection == nil {
		return false, nil
	}
	var scoreColumn *expression.Column
	var matched []int
	for i, expr := range projection.Exprs {
		score, err := resolveFTSScore(ds, expr, "SELECT")
		if err != nil {
			return false, err
		}
		if score != nil {
			scoreColumn = score
			matched = append(matched, i)
		}
	}
	if scoreColumn == nil {
		return false, nil
	}
	for _, idx := range matched {
		projection.Exprs[idx] = scoreColumn
		projection.Schema().Columns[idx].RetType = logicalop.NewFTSScoreFieldType()
	}
	ds.FTSQueryInfo().QueryType = tipb.FTSQueryType_FTSQueryTypeWithScore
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
		if p.FTSQueryInfo() != nil {
			conditions = p.PossibleAccessPaths[0].TableFilters
		}
		if containsFullTextSearchFn(conditions) || p.FTSQueryInfo() == nil && containsFullTextSearchFn(p.PushedDownConds) {
			return plannererrors.ErrWrongUsage.FastGen("Currently 'FTS_MATCH_WORD()' must be used alone. It cannot be placed inside any other function or expression as a parameter, or used multiple times. A valid example: SELECT * FROM <TABLE> WHERE FTS_MATCH_WORD(...)")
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
			return plannererrors.ErrWrongUsage.FastGen("Currently 'FTS_MATCH_WORD()' must be used alone. It cannot be placed inside any other function or expression as a parameter, or used multiple times. A valid example: SELECT * FROM <TABLE> WHERE FTS_MATCH_WORD(...)")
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
				return plannererrors.ErrWrongUsage.FastGen("Unsupported 'FTS_MATCH_WORD()' usage. It must be used with a WHERE clause and must be used alone. A valid example: SELECT * FROM <TABLE> WHERE FTS_MATCH_WORD(...) ORDER BY FTS_MATCH_WORD(...) LIMIT ..")
			}
		}
	case *logicalop.LogicalSort:
		for _, item := range p.ByItems {
			if expression.ContainsFullTextSearchFn(item.Expr) {
				return plannererrors.ErrWrongUsage.FastGen("Currently 'FTS_MATCH_WORD()' in ORDER BY without a LIMIT clause is not supported, try specify a very large LIMIT as a workaround")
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

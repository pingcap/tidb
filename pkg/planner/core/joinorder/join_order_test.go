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

package joinorder

import (
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/require"
)

func TestExtractJoinGroupThroughProjection(t *testing.T) {
	ctx := coretestsdk.MockContext()
	t.Cleanup(func() { domain.GetDomain(ctx).StatsHandle().Close() })
	ctx.GetSessionVars().TiDBOptJoinReorderThroughProj = true
	ctx.GetSessionVars().TiDBOptJoinReorderThroughSel = true
	ctx.GetSessionVars().EnableOuterJoinReorder = true
	newLeaf := func() *logicalop.LogicalTableDual {
		leaf := logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
		leaf.SetSchema(expression.NewSchema(&expression.Column{
			UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: types.NewFieldType(mysql.TypeLonglong),
		}))
		return leaf
	}
	fn := func(name string, args ...expression.Expression) *expression.ScalarFunction {
		return expression.NewFunctionInternal(ctx, name, types.NewFieldType(mysql.TypeLonglong), args...).(*expression.ScalarFunction)
	}
	newJoin := func(tp base.JoinType, left, right base.LogicalPlan) *logicalop.LogicalJoin {
		join := logicalop.LogicalJoin{JoinType: tp}.Init(ctx, 0)
		join.SetChildren(left, right)
		join.MergeSchema()
		join.EqualConditions = []*expression.ScalarFunction{fn(ast.EQ, left.Schema().Columns[0], right.Schema().Columns[0])}
		return join
	}
	newProjection := func(child base.LogicalPlan, expr expression.Expression) *logicalop.LogicalProjection {
		proj := logicalop.LogicalProjection{Exprs: []expression.Expression{expr}}.Init(ctx, 0)
		proj.SetChildren(child)
		proj.SetSchema(expression.NewSchema(&expression.Column{
			UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: expr.GetType(ctx.GetExprCtx().GetEvalCtx()).Clone(),
		}))
		return proj
	}
	left, right := newLeaf(), newLeaf()
	derived := fn(ast.Plus, left.Schema().Columns[0], expression.NewOne())
	t.Run("keep bound keys on their inputs", func(t *testing.T) {
		child := newJoin(base.InnerJoin, left, right)
		cast := expression.WrapWithCastAsDecimal(ctx, left.Schema().Columns[0])
		proj := newProjection(child, cast)
		root := newJoin(base.InnerJoin, newLeaf(), proj)
		group := extractJoinGroup(root)
		group.expandKeyProjections()
		require.Len(t, group.vertexes, 3)
		require.Len(t, group.keyProjections, 1)
		key := group.keyProjections[1]
		require.NotNil(t, key)
		require.Same(t, cast, key.Exprs[1])
		require.Same(t, proj.Schema().Columns[0], key.Schema().Columns[1])
		require.Same(t, proj, root.Children()[1])
		require.Len(t, left.Schema().Columns, 1)
	})
	t.Run("only move self-contained expressions", func(t *testing.T) {
		inputs := []base.LogicalPlan{left, right}
		col := left.Schema().Columns[0]
		require.Equal(t, 0, projectionInput(derived, inputs))
		require.Equal(t, 1, projectionInput(right.Schema().Columns[0], inputs))
		lastID := fn(ast.LastInsertId, col)
		withSessionState := fn(ast.Plus, col, lastID)
		require.True(t, expression.IsImmutableFunc(withSessionState))
		require.NotZero(t, lastID.Function.RequiredOptionalEvalProps())
		require.Equal(t, -1, projectionInput(withSessionState, inputs))

		deferred := expression.NewOne()
		deferred.DeferredExpr = expression.NewOne()
		for _, expr := range []expression.Expression{
			expression.NewOne(),
			fn(ast.Plus, col, right.Schema().Columns[0]),
			fn(ast.Plus, col, fn(ast.Rand)),
			fn(ast.Plus, col, &expression.CorrelatedColumn{Column: *col}),
			fn(ast.Plus, col, deferred),
			newLeaf().Schema().Columns[0],
		} {
			require.Equal(t, -1, projectionInput(expr, inputs))
		}

		// A rejected output also prevents moving an earlier valid one.
		proj := newProjection(newJoin(base.InnerJoin, left, right), derived)
		proj.Exprs = append(proj.Exprs, fn(ast.Plus, col, right.Schema().Columns[0]))
		proj.Schema().Append(newLeaf().Schema().Columns[0])
		group := extractJoinGroup(newJoin(base.InnerJoin, newLeaf(), proj))
		group.expandKeyProjections()
		require.Len(t, group.vertexes, 2)
		require.Empty(t, group.keyProjections)
	})
	// Keep both joins in the same query block to isolate LEADING conflicts.
	expandWithLeading := func(outer, inner *hint.PlanHints) (*joinGroup, *logicalop.LogicalProjection) {
		child := newJoin(base.InnerJoin, left, right)
		child.PreferJoinOrder, child.HintInfo = true, inner
		proj := newProjection(child, derived)
		root := newJoin(base.InnerJoin, proj, newLeaf())
		root.PreferJoinOrder, root.HintInfo = true, outer
		group := extractJoinGroup(root)
		group.expandKeyProjections()
		return group, proj
	}
	t.Run("shared leading hint allows splitting", func(t *testing.T) {
		shared := &hint.PlanHints{}
		group, _ := expandWithLeading(shared, shared)
		require.Len(t, group.vertexes, 3)
		require.Same(t, left, group.vertexes[0])
		require.NotNil(t, group.keyProjections[0])
		leading, conflict := CheckAndGenerateLeadingHint(group.leadingHints)
		require.False(t, conflict)
		require.Same(t, shared, leading)
	})
	t.Run("distinct leading hints preserve the projection", func(t *testing.T) {
		outer := &hint.PlanHints{}
		group, proj := expandWithLeading(outer, &hint.PlanHints{})
		require.Len(t, group.vertexes, 2)
		require.Same(t, proj, group.vertexes[0])
		require.Empty(t, group.keyProjections)
		require.Len(t, group.leadingHints, 1)
		require.Same(t, outer, group.leadingHints[0])
	})
	t.Run("method hint follows optimized projection", func(t *testing.T) {
		ctx.GetSessionVars().EnableAdvancedJoinHint = true
		for _, threshold := range []int{0, 10} {
			ctx.GetSessionVars().TiDBOptJoinReorderThreshold = threshold
			projected := newProjection(newJoin(base.InnerJoin, left, right), derived)
			root := newJoin(base.InnerJoin, projected, newLeaf())
			root.HintInfo = &hint.PlanHints{}
			root.LeftPreferJoinType = hint.PreferHashJoin
			root.SetPreferredJoinType()

			result, err := Optimize(root)
			require.NoError(t, err)
			if restore, ok := result.(*logicalop.LogicalProjection); ok {
				result = restore.Children()[0]
			}
			reordered := result.(*logicalop.LogicalJoin)
			if reordered.Children()[0].Schema().Contains(projected.Schema().Columns[0]) {
				require.Equal(t, hint.PreferHashJoin, reordered.LeftPreferJoinType)
				require.Zero(t, reordered.RightPreferJoinType)
			} else {
				require.True(t, reordered.Children()[1].Schema().Contains(projected.Schema().Columns[0]))
				require.Equal(t, hint.PreferHashJoin, reordered.RightPreferJoinType)
				require.Zero(t, reordered.LeftPreferJoinType)
			}
			require.Same(t, root.HintInfo, reordered.HintInfo)
		}
	})
}

func TestAlignEQCondsWithProjectionExpressions(t *testing.T) {
	ctx := coretestsdk.MockContext()
	t.Cleanup(func() { domain.GetDomain(ctx).StatsHandle().Close() })
	for _, swapped := range []bool{false, true} {
		leftInput := logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
		rightInput := logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
		leftInput.SetSchema(expression.NewSchema(&expression.Column{UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: types.NewFieldType(mysql.TypeLonglong)}))
		rightInput.SetSchema(expression.NewSchema(&expression.Column{UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: types.NewFieldType(mysql.TypeLonglong)}))
		left := logicalop.LogicalProjection{Exprs: expression.Column2Exprs(leftInput.Schema().Columns)}.Init(ctx, 0)
		left.SetSchema(leftInput.Schema().Clone())
		left.SetChildren(leftInput)
		right := logicalop.LogicalProjection{Exprs: expression.Column2Exprs(rightInput.Schema().Columns)}.Init(ctx, 0)
		right.SetSchema(rightInput.Schema().Clone())
		right.SetChildren(rightInput)
		leftExpr := expression.NewFunctionInternal(ctx, ast.Plus, types.NewFieldType(mysql.TypeLonglong), left.Schema().Columns[0], expression.NewOne())
		rightExpr := expression.NewFunctionInternal(ctx, ast.Plus, types.NewFieldType(mysql.TypeLonglong), right.Schema().Columns[0], expression.NewOne())
		arg0, arg1 := leftExpr, rightExpr
		if swapped {
			arg0, arg1 = arg1, arg0
		}
		cond := expression.NewFunctionInternal(ctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), arg0, arg1).(*expression.ScalarFunction)
		newLeft, newRight, aligned, err := alignEQConds(ctx, left, right, []*expression.ScalarFunction{cond})
		require.NoError(t, err)
		require.Len(t, aligned, 1)
		require.IsType(t, &expression.Column{}, aligned[0].GetArgs()[0])
		require.IsType(t, &expression.Column{}, aligned[0].GetArgs()[1])
		require.True(t, expression.ExprFromSchema(aligned[0].GetArgs()[0], newLeft.Schema()))
		require.True(t, expression.ExprFromSchema(aligned[0].GetArgs()[1], newRight.Schema()))
		require.Same(t, arg0, cond.GetArgs()[0])
		require.Same(t, arg1, cond.GetArgs()[1])
		require.Len(t, left.Exprs, 1)
		require.Len(t, left.Schema().Columns, 1)
		require.Len(t, right.Exprs, 1)
		require.Len(t, right.Schema().Columns, 1)
		require.Same(t, left, newLeft.Children()[0])
		require.Same(t, right, newRight.Children()[0])

		check := &CheckConnectionResult{
			// Cached costs include costs accumulated in earlier enumeration steps.
			node1: &Node{p: left, cumCost: 30}, node2: &Node{p: right, cumCost: 20},
			appliedInnerEdges: []*edge{{joinType: base.InnerJoin, eqConds: []*expression.ScalarFunction{cond}}},
		}
		vertexHints := map[int]*JoinMethodHint{
			left.ID():  {PreferJoinMethod: hint.PreferHashJoin},
			right.ID(): {PreferJoinMethod: hint.PreferHashJoin},
		}
		inner, err := makeInnerJoin(ctx, check, nil, vertexHints)
		require.NoError(t, err)
		require.Same(t, left, check.node1.p)
		require.Same(t, right, check.node2.p)
		require.Equal(t, hint.PreferHashJoin, inner.(*logicalop.LogicalJoin).LeftPreferJoinType)
		require.Equal(t, hint.PreferHashJoin, inner.(*logicalop.LogicalJoin).RightPreferJoinType)
		t.Run("expression key materialization cost", func(t *testing.T) {
			result, err := newConflictDetector(ctx).MakeJoin(check, vertexHints)
			require.NoError(t, err)
			inputCost := check.node1.cumCost + check.node2.cumCost
			// One new projection per input, each preserving its input row count.
			want := inputCost + left.StatsInfo().RowCount + right.StatsInfo().RowCount + result.p.StatsInfo().RowCount
			require.Equal(t, want, result.cumCost)
		})
		check.appliedNonInnerEdge = &edge{joinType: base.LeftOuterJoin, eqConds: []*expression.ScalarFunction{cond}}
		outer, err := makeNonInnerJoin(ctx, check, vertexHints)
		require.NoError(t, err)
		require.Same(t, left, check.node1.p)
		require.Same(t, right, check.node2.p)
		require.Equal(t, hint.PreferHashJoin, outer.LeftPreferJoinType)
		require.Equal(t, hint.PreferHashJoin, outer.RightPreferJoinType)
		t.Run("selection over outer join cost", func(t *testing.T) {
			columnEQ := expression.NewFunctionInternal(ctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), left.Schema().Columns[0], right.Schema().Columns[0]).(*expression.ScalarFunction)
			check.appliedNonInnerEdge.eqConds = []*expression.ScalarFunction{columnEQ}
			result, err := newConflictDetector(ctx).MakeJoin(check, vertexHints)
			require.NoError(t, err)
			require.IsType(t, &logicalop.LogicalSelection{}, result.p)
			child := result.p.Children()[0].(*logicalop.LogicalJoin)
			require.Equal(t, base.LeftOuterJoin, child.JoinType)
			want := check.node1.cumCost + check.node2.cumCost + child.StatsInfo().RowCount + result.p.StatsInfo().RowCount
			require.Equal(t, want, result.cumCost)
		})
		require.Len(t, left.Exprs, 1)
		require.Len(t, right.Exprs, 1)
	}
}

func TestChooseBestGreedyStart(t *testing.T) {
	t.Run("pick lowest cost", func(t *testing.T) {
		best, startIdx, err := chooseBestGreedyStart(2, func(startIdx int) (*Node, error) {
			costs := []float64{100, 10}
			return &Node{cumCost: costs[startIdx]}, nil
		})
		require.NoError(t, err)
		require.NotNil(t, best)
		require.Equal(t, 1, startIdx)
		require.Equal(t, float64(10), best.cumCost)
	})

	t.Run("skip nil candidate", func(t *testing.T) {
		best, startIdx, err := chooseBestGreedyStart(2, func(startIdx int) (*Node, error) {
			if startIdx == 0 {
				return nil, nil
			}
			return &Node{cumCost: 10}, nil
		})
		require.NoError(t, err)
		require.NotNil(t, best)
		require.Equal(t, 1, startIdx)
		require.Equal(t, float64(10), best.cumCost)
	})

	t.Run("keep earlier start for floating point noise", func(t *testing.T) {
		best, startIdx, err := chooseBestGreedyStart(2, func(startIdx int) (*Node, error) {
			costs := []float64{14166.666666666668, 14166.666666666666}
			return &Node{cumCost: costs[startIdx]}, nil
		})
		require.NoError(t, err)
		require.NotNil(t, best)
		require.Equal(t, 0, startIdx)
		require.Equal(t, 14166.666666666668, best.cumCost)
	})
}

func TestCloneNodesForGreedyStartIsolation(t *testing.T) {
	ctx := coretestsdk.MockContext()
	t.Cleanup(func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	})

	original := []*Node{{
		cumCost:   7,
		usedEdges: map[uint64]struct{}{1: {}},
	}}
	cloned := cloneNodesForGreedyStart(original)
	require.Len(t, cloned, 1)
	require.NotSame(t, original[0], cloned[0])

	delete(cloned[0].usedEdges, 1)
	cloned[0].usedEdges[2] = struct{}{}
	require.Contains(t, original[0].usedEdges, uint64(1))
	require.NotContains(t, original[0].usedEdges, uint64(2))

	cloned[0].p = logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
	require.Nil(t, original[0].p)
	require.NotNil(t, cloned[0].p)
}

func TestArmGreedyOutputRowsRound(t *testing.T) {
	ctx := coretestsdk.MockContext()
	t.Cleanup(func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	})

	leaf := func(rows float64) *Node {
		p := logicalop.LogicalTableDual{}.Init(ctx, 0)
		p.SetStats(&property.StatsInfo{RowCount: rows})
		return &Node{p: p, cumCost: LegacyLeafCost(p)}
	}
	input := logicalop.LogicalTableDual{}.Init(ctx, 0)
	input.SetStats(&property.StatsInfo{RowCount: 8_000_000})
	agg := logicalop.LogicalAggregation{}.Init(ctx, 0)
	agg.SetChildren(input)
	agg.SetStats(&property.StatsInfo{RowCount: 10})
	require.Equal(t, 8_000_010.0, LegacyLeafCost(agg))
	require.Equal(t, 10.0, outputRowsLeafCost(agg))
	inflated := &Node{p: agg, cumCost: LegacyLeafCost(agg)}

	vars := ctx.GetSessionVars()
	sc := vars.StmtCtx
	check := func(nodes []*Node, enabled, wantRelevant bool, want stmtctx.AlternativeRoundState) {
		t.Helper()
		vars.ResetRelevantOptVarsAndFixes(true)
		vars.EnableAlternativeLogicalPlans = enabled
		sc.ResetAlternativeLogicalPlanSignals()
		armGreedyOutputRowsRound(ctx, nodes)
		_, relevant := vars.RelevantOptVars[vardef.TiDBOptEnableAlternativeLogicalPlans]
		require.Equal(t, wantRelevant, relevant)
		require.Equal(t, want, sc.AlternativeLogicalPlanGreedyOutputRows)
	}
	// Base relations cost the same either way.
	check([]*Node{leaf(1), leaf(2), leaf(3)}, true, false, stmtctx.AlternativeRoundNone)
	// Two inputs only commute, which the physical optimizer covers.
	check([]*Node{inflated, leaf(2)}, true, false, stmtctx.AlternativeRoundNone)
	check([]*Node{leaf(1), inflated, leaf(3)}, false, true, stmtctx.AlternativeRoundNone)
	check([]*Node{leaf(1), inflated, leaf(3)}, true, true, stmtctx.AlternativeRoundEligible)

	// The round's own build leaves it active.
	sc.AlternativeLogicalPlanGreedyOutputRows = stmtctx.AlternativeRoundActive
	sc.MarkAlternativeLogicalPlanGreedyOutputRows()
	require.Equal(t, stmtctx.AlternativeRoundActive, sc.AlternativeLogicalPlanGreedyOutputRows)
}

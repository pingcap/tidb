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
	"strings"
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
	"github.com/stretchr/testify/require"
)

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

func TestDPJoinReorderOuterJoinFallback(t *testing.T) {
	ctx := coretestsdk.MockContext()
	t.Cleanup(func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	})

	ctx.GetSessionVars().TiDBOptEnableAdvancedJoinReorder = true
	ctx.GetSessionVars().TiDBOptJoinReorderThreshold = 100

	colID := int64(1)
	makeLeaf := func(rows float64) (*logicalop.LogicalTableDual, []*expression.Column) {
		cols := make([]*expression.Column, 4)
		for i := range 4 {
			cols[i] = &expression.Column{
				UniqueID: colID,
				RetType:  types.NewFieldType(mysql.TypeLong),
			}
			colID++
		}
		leaf := logicalop.LogicalTableDual{RowCount: int(rows)}.Init(ctx, 0)
		leaf.SetSchema(expression.NewSchema(cols...))
		leaf.SetStats(&property.StatsInfo{RowCount: rows})
		return leaf, cols
	}

	makeFn := func(name string, args ...expression.Expression) *expression.ScalarFunction {
		fn, err := expression.NewFunction(ctx.GetExprCtx(), name, types.NewFieldType(mysql.TypeTiny), args...)
		require.NoError(t, err)
		return fn.(*expression.ScalarFunction)
	}

	t1, c1 := makeLeaf(5)
	t2, c2 := makeLeaf(5)
	t4, c4 := makeLeaf(5)
	t5, c5 := makeLeaf(5)
	t6, c6 := makeLeaf(5)

	// j1: t5 LEFT JOIN t6 ON t5.a <=> t6.a
	j1 := logicalop.LogicalJoin{
		JoinType:        base.LeftOuterJoin,
		EqualConditions: []*expression.ScalarFunction{makeFn(ast.NullEQ, c5[0], c6[0])},
	}.Init(ctx, 0)
	j1.SetChildren(t5, t6)
	j1.SetSchema(expression.MergeSchema(t5.Schema(), t6.Schema()))

	// j2: (t5 LJ t6) JOIN t4 ON t5.c <=> t4.b + 0
	plusZero, err := expression.NewFunction(ctx.GetExprCtx(), ast.Plus, types.NewFieldType(mysql.TypeLong), c4[1], expression.NewZero())
	require.NoError(t, err)
	j2 := logicalop.LogicalJoin{
		JoinType:        base.InnerJoin,
		OtherConditions: []expression.Expression{makeFn(ast.NullEQ, c5[2], plusZero)},
	}.Init(ctx, 0)
	j2.SetChildren(j1, t4)
	j2.SetSchema(expression.MergeSchema(j1.Schema(), t4.Schema()))

	// j3: ((t5 LJ t6) J t4) RIGHT JOIN t1 ON t6.d > t1.b
	j3 := logicalop.LogicalJoin{
		JoinType:        base.RightOuterJoin,
		OtherConditions: []expression.Expression{makeFn(ast.GT, c6[3], c1[1])},
	}.Init(ctx, 0)
	j3.SetChildren(j2, t1)
	j3.SetSchema(expression.MergeSchema(j2.Schema(), t1.Schema()))

	// j4: (((t5 LJ t6) J t4) RJ t1) RIGHT JOIN t2 ON t5.c = t2.a AND t5.d = t2.b
	j4 := logicalop.LogicalJoin{
		JoinType: base.RightOuterJoin,
		EqualConditions: []*expression.ScalarFunction{
			makeFn(ast.EQ, c5[2], c2[0]),
			makeFn(ast.EQ, c5[3], c2[1]),
		},
	}.Init(ctx, 0)
	j4.SetChildren(j3, t2)
	j4.SetSchema(expression.MergeSchema(j3.Schema(), t2.Schema()))

	plan, err := Optimize(j4)
	require.NoError(t, err)
	require.NotNil(t, plan)

	// Case 2: (t1 LEFT JOIN t2 ON t1.a = t2.a) INNER JOIN (t3 LEFT JOIN t4 ON t3.a = t4.a) ON t1.b = t3.b AND t2.b = t4.b
	// In DP, subsets {t1, t3} and {t2, t4} can both be formed via inner-join edges, and
	// CheckConnection({t1, t3}, {t2, t4}) hits "multiple non-inner edges applied between two nodes".
	// DP should fall back to the original join tree instead of returning (nil, err).
	s1, cs1 := makeLeaf(5)
	s2, cs2 := makeLeaf(5)
	s3, cs3 := makeLeaf(5)
	s4, cs4 := makeLeaf(5)

	lj1 := logicalop.LogicalJoin{
		JoinType:        base.LeftOuterJoin,
		EqualConditions: []*expression.ScalarFunction{makeFn(ast.EQ, cs1[0], cs2[0])},
	}.Init(ctx, 0)
	lj1.SetChildren(s1, s2)
	lj1.SetSchema(expression.MergeSchema(s1.Schema(), s2.Schema()))

	lj2 := logicalop.LogicalJoin{
		JoinType:        base.LeftOuterJoin,
		EqualConditions: []*expression.ScalarFunction{makeFn(ast.EQ, cs3[0], cs4[0])},
	}.Init(ctx, 0)
	lj2.SetChildren(s3, s4)
	lj2.SetSchema(expression.MergeSchema(s3.Schema(), s4.Schema()))

	ij := logicalop.LogicalJoin{
		JoinType: base.InnerJoin,
		EqualConditions: []*expression.ScalarFunction{
			makeFn(ast.EQ, cs1[1], cs3[1]),
			makeFn(ast.EQ, cs2[1], cs4[1]),
		},
	}.Init(ctx, 0)
	ij.SetChildren(lj1, lj2)
	ij.SetSchema(expression.MergeSchema(lj1.Schema(), lj2.Schema()))

	plan2, err := Optimize(ij)
	require.NoError(t, err)
	require.NotNil(t, plan2)

	// Case 3: (s1 LEFT JOIN s2 ON s1.a = s2.a) CROSS JOIN s3 CROSS JOIN s4 with CartesianJoinOrderThreshold=0.
	// DP's full-mask plan has +Inf cost, so buildBushyTreeFromDP runs and makeJoinWithDetector
	// cannot create a cartesian join when !allInnerJoin, returning an error unless DP falls back.
	ctx.GetSessionVars().CartesianJoinOrderThreshold = 0
	cj1 := logicalop.LogicalJoin{
		JoinType: base.InnerJoin,
	}.Init(ctx, 0)
	cj1.SetChildren(lj1, s3)
	cj1.SetSchema(expression.MergeSchema(lj1.Schema(), s3.Schema()))

	cj2 := logicalop.LogicalJoin{
		JoinType: base.InnerJoin,
	}.Init(ctx, 0)
	cj2.SetChildren(cj1, s4)
	cj2.SetSchema(expression.MergeSchema(cj1.Schema(), s4.Schema()))

	plan3, err := Optimize(cj2)
	require.NoError(t, err)
	require.NotNil(t, plan3)

	// Case 4: ((s1 LEFT JOIN s2) CROSS JOIN s5) CROSS JOIN (s3 INNER JOIN s4) with CartesianJoinOrderThreshold=0.
	// forest is [{s1,s2}, {s3,s4}, {s5}], so makeBushyTree pairs {s1,s2} with {s3,s4} which has no edge
	// and !allInnerJoin forbids cartesian fallback. DP must fall back to the original join tree.
	s5, _ := makeLeaf(5)
	ij34 := logicalop.LogicalJoin{
		JoinType:        base.InnerJoin,
		EqualConditions: []*expression.ScalarFunction{makeFn(ast.EQ, cs3[0], cs4[0])},
	}.Init(ctx, 0)
	ij34.SetChildren(s3, s4)
	ij34.SetSchema(expression.MergeSchema(s3.Schema(), s4.Schema()))

	cj15 := logicalop.LogicalJoin{
		JoinType: base.InnerJoin,
	}.Init(ctx, 0)
	cj15.SetChildren(lj1, s5)
	cj15.SetSchema(expression.MergeSchema(lj1.Schema(), s5.Schema()))

	cjAll := logicalop.LogicalJoin{
		JoinType: base.InnerJoin,
	}.Init(ctx, 0)
	cjAll.SetChildren(cj15, ij34)
	cjAll.SetSchema(expression.MergeSchema(cj15.Schema(), ij34.Schema()))

	warnCnt := ctx.GetSessionVars().StmtCtx.WarningCount()
	plan4, err := Optimize(cjAll)
	require.NoError(t, err)
	require.Same(t, cjAll, plan4)

	warnings := ctx.GetSessionVars().StmtCtx.GetWarnings()[warnCnt:]
	require.NotEmpty(t, warnings)
	foundFallbackWarning := false
	for _, w := range warnings {
		if w.Err != nil && strings.Contains(w.Err.Error(), "no valid join order found, the original join order will be used") {
			foundFallbackWarning = true
			break
		}
	}
	require.Truef(t, foundFallbackWarning, "expected DP fallback warning, got: %v", warnings)
}

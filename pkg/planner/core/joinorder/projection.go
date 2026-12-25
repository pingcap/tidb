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
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/util/hint"
)

// expandKeyProjections moves join keys added by LogicalJoin.updateEQCond to
// the inputs that supply them. Keep both the bound expression and its output
// column ID: edges and the final output can still refer to the original column.
// The original tree remains available if the search falls back.
func (g *joinGroup) expandKeyProjections() {
	// Test both groups as a whole. Moving a key across an outer join can
	// expose a NULL-extended input or require a different legal join order.
	if !g.allInnerJoin {
		return
	}
	vertices := g.vertexes
	block := g.root.QueryBlockOffset()
	outsideBlock := func(p base.LogicalPlan) bool { return p.QueryBlockOffset() != block }
	// Track the whole group, including earlier expansions and unvisited vertices.
	crossBlock := slices.ContainsFunc(vertices, outsideBlock)
	start := 0
	for i, v := range vertices {
		proj, ok := v.(*logicalop.LogicalProjection)
		if !ok || proj.Proj4Expand || g.vertexHints[v.ID()] != nil {
			continue
		}
		// Keep derived-table aliases and their hints in their own query blocks.
		if outsideBlock(proj) {
			continue
		}
		child, ok := proj.Children()[0].(*logicalop.LogicalJoin)
		if !ok || child.QueryBlockOffset() != proj.QueryBlockOffset() {
			continue
		}
		sub := extractJoinGroup(child)
		if !sub.allInnerJoin || len(sub.vertexes) < 2 {
			continue
		}
		mergedCrossBlock := crossBlock || slices.ContainsFunc(sub.vertexes, outsideBlock)
		if len(g.leadingHints) > 0 || len(sub.leadingHints) > 0 {
			// LEADING resolves names against the merged vertices. Don't expose
			// aliases from another block or invalidate independent join orders.
			if mergedCrossBlock {
				continue
			}
			if _, conflict := CheckAndGenerateLeadingHint(slices.Concat(g.leadingHints, sub.leadingHints)); conflict {
				continue
			}
		}
		outputs, ok := splitProjection(proj, sub.vertexes)
		if !ok || !sub.canProjectIndexJoinInputs(outputs) {
			continue
		}
		if g.keyProjections == nil {
			g.keyProjections = make(map[int]*logicalop.LogicalProjection)
			g.vertexes = make([]base.LogicalPlan, 0, len(vertices))
			g.root.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptJoinReorderThroughProj)
		}
		g.vertexes = append(g.vertexes, vertices[start:i]...)
		start = i + 1
		for idx, output := range outputs {
			g.keyProjections[len(g.vertexes)+idx] = output
		}
		crossBlock = mergedCrossBlock
		g.merge(sub)
	}
	if start > 0 {
		g.vertexes = append(g.vertexes, vertices[start:]...)
	}
}

// canProjectIndexJoinInputs checks only vertices that would gain a projection.
// With multi-pattern disabled, an index join cannot use that projection as its inner child.
func (g *joinGroup) canProjectIndexJoinInputs(outputs map[int]*logicalop.LogicalProjection) bool {
	const indexJoin = hint.PreferINLJ | hint.PreferINLHJ | hint.PreferINLMJ
	for i := range outputs {
		h := g.vertexHints[g.vertexes[i].ID()]
		if h != nil && h.PreferJoinMethod&indexJoin != 0 {
			vars := g.root.SCtx().GetSessionVars()
			vars.RecordRelevantOptVar(vardef.TiDBEnableINLJoinInnerMultiPattern)
			return vars.EnableINLJoinInnerMultiPattern
		}
	}
	return true
}

// splitProjection keeps the original projection as a boundary if even one
// output cannot be computed independently on a single input. A column alias
// with a new ID needs a projection too, so references to it stay valid.
func splitProjection(proj *logicalop.LogicalProjection, inputs []base.LogicalPlan) (map[int]*logicalop.LogicalProjection, bool) {
	outputs := make(map[int]*logicalop.LogicalProjection)
	for i, expr := range proj.Exprs {
		out := proj.Schema().Columns[i]
		if col, ok := expr.(*expression.Column); ok && col.UniqueID == out.UniqueID {
			continue
		}
		idx := projectionInput(expr, inputs)
		if idx < 0 {
			return nil, false
		}
		target := outputs[idx]
		if target == nil {
			target = newInputProjection(inputs[idx])
			outputs[idx] = target
		}
		// AppendExpr would substitute columns and rebind casts. Both the
		// expression and its result column are already bound here.
		target.Exprs = append(target.Exprs, expr)
		target.Schema().Append(out)
	}
	return outputs, true
}

// projectionInput returns -1 for constant-only expressions, expressions
// spanning multiple inputs, or expressions that cannot move across a join.
func projectionInput(expr expression.Expression, inputs []base.LogicalPlan) int {
	if !expression.IsImmutableFunc(expr) {
		return -1
	}
	idx := -1
	var visit func(expression.Expression) bool
	visit = func(e expression.Expression) bool {
		switch x := e.(type) {
		case *expression.Column:
			if idx < 0 {
				idx = slices.IndexFunc(inputs, func(input base.LogicalPlan) bool {
					return input.Schema().Contains(x)
				})
				return idx >= 0
			}
			return inputs[idx].Schema().Contains(x)
		case *expression.Constant:
			return x.DeferredExpr == nil
		case *expression.ScalarFunction:
			// Optional evaluation properties can expose session state.
			if x.Function.RequiredOptionalEvalProps() != 0 {
				return false
			}
			for _, arg := range x.GetArgs() {
				if !visit(arg) {
					return false
				}
			}
			return true
		default:
			// Includes correlated columns and scalar subqueries.
			return false
		}
	}
	if !visit(expr) {
		return -1
	}
	return idx
}

// newInputProjection gives additional expressions their own projection,
// leaving the shared input and its schema unchanged.
func newInputProjection(input base.LogicalPlan) *logicalop.LogicalProjection {
	proj := logicalop.LogicalProjection{Exprs: expression.Column2Exprs(input.Schema().Columns)}.Init(input.SCtx(), input.QueryBlockOffset())
	proj.SetSchema(input.Schema().Clone())
	proj.SetChildren(input)
	return proj
}

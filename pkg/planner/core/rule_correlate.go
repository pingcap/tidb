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
	"fmt"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// CorrelateSolver tries to convert semi-join LogicalJoin back to correlated LogicalApply.
// This is the reverse of DecorrelateSolver and is useful when a correlated nested-loop
// (index lookup per outer row) might be more efficient than a hash semi-join.
type CorrelateSolver struct{}

// Optimize implements base.LogicalOptRule.<0th> interface.
func (s *CorrelateSolver) Optimize(ctx context.Context, p base.LogicalPlan, _ *optimizetrace.LogicalOptimizeOp) (retPlan base.LogicalPlan, retChanged bool, retErr error) {
	defer func() {
		if r := recover(); r != nil {
			logutil.BgLogger().Warn("CorrelateSolver panic",
				zap.Any("recover", r),
				zap.Stack("stack"))
			retPlan = nil
			retChanged = false
			retErr = fmt.Errorf("CorrelateSolver panic: %v", r)
		}
	}()
	result, err := s.correlate(ctx, p)
	return result.plan, result.changed, err
}

type correlateResult struct {
	plan           base.LogicalPlan
	changed        bool
	hasTableSample bool
}

func (s *CorrelateSolver) correlate(ctx context.Context, p base.LogicalPlan) (correlateResult, error) {
	result := correlateResult{plan: p}
	switch op := p.(type) {
	case *logicalop.LogicalCTE:
		// CTEs are optimized independently.
		return result, nil
	case *logicalop.DataSource:
		result.hasTableSample = op.SampleInfo != nil
	}

	// Report samples anywhere in this subtree to the parent. Only the
	// inner child would be reopened for each outer key at this join.
	var innerHasTableSample bool
	newChildren := make([]base.LogicalPlan, 0, len(p.Children()))
	for i, child := range p.Children() {
		childResult, err := s.correlate(ctx, child)
		if err != nil {
			return correlateResult{}, err
		}
		result.changed = result.changed || childResult.changed
		result.hasTableSample = result.hasTableSample || childResult.hasTableSample
		if i == 1 {
			innerHasTableSample = childResult.hasTableSample
		}
		newChildren = append(newChildren, childResult.plan)
	}
	p.SetChildren(newChildren...)

	// Check if this node is a LogicalApply — if so, skip (already correlated).
	if _, isApply := p.(*logicalop.LogicalApply); isApply {
		return result, nil
	}

	join, isJoin := p.(*logicalop.LogicalJoin)
	if !isJoin || !join.JoinType.IsSemiJoin() || !join.PreferCorrelate {
		return result, nil
	}

	// TableSample does not reset its sampler on Open.
	if innerHasTableSample {
		return result, nil
	}

	// Must have EqualConditions to correlate (skip if only NAEQConditions).
	if len(join.EqualConditions) == 0 {
		return result, nil
	}

	// For v1: skip null-aware conditions, LeftConditions, and OtherConditions.
	if len(join.NAEQConditions) > 0 || len(join.LeftConditions) > 0 || len(join.OtherConditions) > 0 {
		return result, nil
	}

	leftSchema := join.Children()[0].Schema()
	rightSchema := join.Children()[1].Schema()

	selConds := make([]expression.Expression, 0, len(join.EqualConditions)+len(join.RightConditions))
	corCols := make([]*expression.CorrelatedColumn, 0, len(join.EqualConditions))

	// Convert EqualConditions to correlated conditions.
	for _, eqCond := range join.EqualConditions {
		cond, corCol := s.buildCorrelatedCond(eqCond, leftSchema, rightSchema, join)
		if cond == nil {
			// Can't correlate this condition; abort.
			return result, nil
		}
		selConds = append(selConds, cond)
		corCols = append(corCols, corCol)
	}

	// Move RightConditions to the selection (they reference only the inner side).
	selConds = append(selConds, join.RightConditions...)

	// Clone the inner subtree so PPD can modify the clone without affecting
	// the Join's inner child (which must retain its original conditions).
	// If the subtree contains an unhandled operator type, abort to avoid corruption.
	clonedInner, ok := cloneLogicalSubtree(join.Children()[1])
	if !ok {
		return result, nil
	}

	// Lift DataSource conditions back into Selection nodes. The original PPD
	// pushed conditions all the way into DataSource.AllConds and cleared them
	// from ancestor operators (e.g., Join.RightConditions). When we re-run PPD
	// below, the Join re-collects conditions from its own fields (not from
	// DataSource.AllConds), so conditions that were pushed past the Join would
	// be lost. Wrapping each DataSource in a Selection restores the pre-PPD
	// state so the re-run can properly redistribute all conditions.
	clonedInner = liftDataSourceConds(clonedInner)

	sel := logicalop.LogicalSelection{Conditions: selConds}.Init(join.SCtx(), join.QueryBlockOffset())
	sel.SetChildren(clonedInner)

	// Run predicate push-down on the inner subtree so the new correlated
	// predicates reach the DataSource (for index access path selection).
	// PPD has already finished by the time this rule runs, so without this
	// local pass the predicates would stay in the Selection and the inner
	// side could only do full scans.
	_, innerPlan := sel.PredicatePushDown(nil, nil)

	// Reset stats on DataSources that received correlated conditions so DeriveStats
	// re-runs during physical optimization. This is necessary because the original
	// DeriveStats ran before the correlate rule added correlated conditions, so the
	// index access paths were built without them.
	resetStatsForCorrelatedDS(innerPlan)

	// For semi-join semantics (EXISTS/IN and NOT EXISTS/NOT IN), add Limit 1 on
	// the inner side. The Apply executor materializes all inner rows per outer
	// key via fetchAllInners; a Limit 1 enables early exit since semi/anti-semi
	// joins only need to know whether any matching row exists.
	// This mirrors what expression_rewriter does for NO_DECORRELATE EXISTS.
	if !hasLimit(innerPlan) {
		limit := logicalop.LogicalLimit{Count: 1}.Init(join.SCtx(), join.QueryBlockOffset())
		limit.SetChildren(innerPlan)
		innerPlan = limit
	}

	// Build the LogicalApply.
	ap := logicalop.LogicalApply{}.Init(join.SCtx(), join.QueryBlockOffset())
	ap.JoinType = join.JoinType
	ap.CorCols = corCols
	// Copy hint fields so hint behavior is preserved in the alternative.
	ap.HintInfo = join.HintInfo
	ap.PreferJoinType = join.PreferJoinType
	ap.PreferJoinOrder = join.PreferJoinOrder
	ap.LeftPreferJoinType = join.LeftPreferJoinType
	ap.RightPreferJoinType = join.RightPreferJoinType
	ap.SetChildren(join.Children()[0], innerPlan)
	ap.SetSchema(join.Schema().Clone())
	ap.SetOutputNames(join.OutputNames())

	// Replace the Join with the Apply. In the alternative logical plans framework,
	// this round produces a complete plan; the top-level cost comparison across
	// rounds selects the winner.
	result.plan = ap
	result.changed = true
	return result, nil
}

// buildCorrelatedCond converts an equal condition from the join into a correlated condition
// for the inner selection. It identifies which column comes from the left (outer) side and
// creates a CorrelatedColumn for it, then builds a new condition: rightCol <op> CorCol(leftCol).
func (*CorrelateSolver) buildCorrelatedCond(
	eqCond *expression.ScalarFunction,
	leftSchema *expression.Schema,
	rightSchema *expression.Schema,
	join *logicalop.LogicalJoin,
) (expression.Expression, *expression.CorrelatedColumn) {
	col0, col1, ok := isColEqCol(eqCond)
	if !ok {
		return nil, nil
	}

	// Determine which column is from the left (outer) side and which from the right (inner).
	leftCol := leftSchema.RetrieveColumn(col0)
	rightCol := rightSchema.RetrieveColumn(col1)
	if leftCol == nil || rightCol == nil {
		// Try swapped order.
		leftCol = leftSchema.RetrieveColumn(col1)
		rightCol = rightSchema.RetrieveColumn(col0)
	}
	if leftCol == nil || rightCol == nil {
		return nil, nil
	}

	// A positive IN under OR can also use an existence probe when its marker
	// only feeds the filter. NOT IN and other scalar uses must preserve UNKNOWN.
	// Check the current schemas, including outer-join null extension.
	canTreatUnknownAsFalse := join.JoinType == logicalop.SemiJoin ||
		(join.JoinType == logicalop.LeftOuterSemiJoin && join.CanTreatUnknownAsFalse)
	if !canTreatUnknownAsFalse &&
		(!mysql.HasNotNullFlag(leftCol.RetType.GetFlag()) || !mysql.HasNotNullFlag(rightCol.RetType.GetFlag())) {
		return nil, nil
	}

	// Create a CorrelatedColumn for the outer (left) column.
	// Data must be initialized (non-nil) to avoid panics during physical planning.
	corCol := &expression.CorrelatedColumn{Column: *leftCol, Data: new(types.Datum)}

	// Create the correlated condition: rightCol <op> CorCol(leftCol).
	cond := expression.NewFunctionInternal(
		join.SCtx().GetExprCtx(),
		eqCond.FuncName.L,
		types.NewFieldType(mysql.TypeTiny),
		rightCol, corCol,
	)

	return cond, corCol
}

func isColEqCol(expr expression.Expression) (*expression.Column, *expression.Column, bool) {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok || sf.FuncName.L != ast.EQ {
		return nil, nil, false
	}
	args := sf.GetArgs()
	if len(args) != 2 {
		return nil, nil, false
	}
	lCol, lOk := args[0].(*expression.Column)
	rCol, rOk := args[1].(*expression.Column)
	return lCol, rCol, lOk && rOk
}

// liftDataSourceConds walks the plan tree and for each DataSource with
// non-empty AllConds, wraps it in a Selection node containing those conditions.
// This "un-pushes" conditions that the original PPD pushed into DataSources,
// so that a subsequent PPD re-run (in correlate()) can properly redistribute
// all conditions — including those that would otherwise be silently dropped
// when DataSource.PredicatePushDown overwrites AllConds.
func liftDataSourceConds(p base.LogicalPlan) base.LogicalPlan {
	// Recurse into children first, potentially replacing them.
	for i, child := range p.Children() {
		newChild := liftDataSourceConds(child)
		if newChild != child {
			p.Children()[i] = newChild
		}
	}

	// If this is a DataSource with AllConds, wrap it in a Selection.
	if ds, ok := p.(*logicalop.DataSource); ok && len(ds.AllConds) > 0 {
		sel := logicalop.LogicalSelection{
			Conditions: ds.AllConds,
		}.Init(ds.SCtx(), ds.QueryBlockOffset())
		sel.SetChildren(ds)

		// Clear DataSource conditions; the PPD re-run will push them back.
		ds.AllConds = nil
		ds.PushedDownConds = nil

		return sel
	}

	return p
}

// resetStatsForCorrelatedDS walks the inner subtree and clears StatsInfo on
// DataSources that have correlated conditions in AllConds, plus all ancestor
// plan nodes up to the root. This forces DeriveStats to re-run during physical
// optimization so that index access paths are rebuilt with the correlated
// conditions.
//
// For correlated DataSources, fresh AccessPaths are created so fillIndexPath
// starts from a clean state with the new correlated conditions. Non-correlated
// DataSources retain their deep-cloned AccessPaths and stats (set during
// cloning) so DeriveStats returns early — this avoids failures when conditions
// reference columns that column pruning removed from the DataSource's schema.
func resetStatsForCorrelatedDS(p base.LogicalPlan) bool {
	hasCorrelated := false

	// Check if this is a DataSource with correlated conditions.
	if ds, ok := p.(*logicalop.DataSource); ok {
		for _, cond := range ds.AllConds {
			if len(expression.ExtractCorColumns(cond)) > 0 {
				hasCorrelated = true
				break
			}
		}
		if hasCorrelated {
			// Create fresh AccessPaths so fillIndexPath rebuilds them with the
			// correlated conditions from a clean state.
			origPaths := ds.AllPossibleAccessPaths
			ds.AllPossibleAccessPaths = make([]*util.AccessPath, len(origPaths))
			for i, ap := range origPaths {
				ds.AllPossibleAccessPaths[i] = freshAccessPath(ap)
			}
			ds.PossibleAccessPaths = append([]*util.AccessPath(nil), ds.AllPossibleAccessPaths...)
		}
	}

	// Recurse into children.
	for _, child := range p.Children() {
		if resetStatsForCorrelatedDS(child) {
			hasCorrelated = true
		}
	}

	// Reset stats on this node if it or any descendant has correlated conditions.
	// This ensures DeriveStats re-runs for the affected subtree path.
	if hasCorrelated {
		if blp, ok := p.GetBaseLogicalPlan().(*logicalop.BaseLogicalPlan); ok {
			blp.SetStats(nil)
		}
	}

	return hasCorrelated
}

// Name implements base.LogicalOptRule.<1st> interface.
func (*CorrelateSolver) Name() string {
	return "correlate"
}

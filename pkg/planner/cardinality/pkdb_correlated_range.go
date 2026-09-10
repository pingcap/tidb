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

package cardinality

import (
	"math"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// PairedCorrelatedRange describes a supported correlated range shape after it
// has passed all syntax, type, and child ownership checks.
type PairedCorrelatedRange struct {
	InnerColumn *expression.Column
	OuterColumn *expression.Column
	InnerChild  int
	Width       int64
}

// MatchPairedCorrelatedRange recognizes the deliberately narrow correlated
// range shape supported by EstimatePairedCorrelatedRangeJoinRowCount. Keeping
// this check independent of statistics lets stats collection request exactly
// the payloads that the estimator can consume after synchronous loading.
func MatchPairedCorrelatedRange(
	sctx planctx.PlanContext,
	otherConditions expression.CNFExprs,
	childSchema []*expression.Schema,
) (*PairedCorrelatedRange, bool) {
	if len(otherConditions) != 2 || len(childSchema) != 2 ||
		childSchema[0] == nil || childSchema[1] == nil {
		return nil, false
	}

	lower, upper, ok := pairedCorrelatedRangeConditions(otherConditions)
	if !ok {
		return nil, false
	}
	lowerArgs, upperArgs := lower.GetArgs(), upper.GetArgs()
	if len(lowerArgs) != 2 || len(upperArgs) != 2 {
		return nil, false
	}
	innerColumn, lowerHasInnerColumn := lowerArgs[0].(*expression.Column)
	upperInnerColumn, upperHasInnerColumn := upperArgs[0].(*expression.Column)
	if !lowerHasInnerColumn || !upperHasInnerColumn || !innerColumn.EqualColumn(upperInnerColumn) ||
		!isSignedIntegerColumn(innerColumn) {
		return nil, false
	}

	innerChild := childContainingColumn(childSchema, innerColumn)
	if innerChild < 0 {
		return nil, false
	}
	outerChild := 1 - innerChild
	outerColumn, upperHasOuterColumn := upperArgs[1].(*expression.Column)
	if !upperHasOuterColumn || !childSchema[outerChild].Contains(outerColumn) ||
		childSchema[innerChild].Contains(outerColumn) || !isSignedIntegerColumn(outerColumn) {
		return nil, false
	}

	lowerBound, lowerIsMinus := lowerArgs[1].(*expression.ScalarFunction)
	if !lowerIsMinus || lowerBound.FuncName.L != ast.Minus {
		return nil, false
	}
	lowerBoundArgs := lowerBound.GetArgs()
	if len(lowerBoundArgs) != 2 {
		return nil, false
	}
	lowerOuterColumn, lowerHasOuterColumn := lowerBoundArgs[0].(*expression.Column)
	widthConstant, widthIsConstant := lowerBoundArgs[1].(*expression.Constant)
	if !lowerHasOuterColumn || !lowerOuterColumn.EqualColumn(outerColumn) ||
		!widthIsConstant || widthConstant.ConstLevel() != expression.ConstStrict ||
		!types.IsTypeInteger(widthConstant.RetType.GetType()) {
		return nil, false
	}
	width, isNull, err := widthConstant.EvalInt(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
	if err != nil || isNull || width <= 0 {
		return nil, false
	}

	return &PairedCorrelatedRange{
		InnerColumn: innerColumn,
		OuterColumn: outerColumn,
		InnerChild:  innerChild,
		Width:       width,
	}, true
}

// EstimatePairedCorrelatedRangeJoinRowCount estimates the final output of the
// following deliberately narrow inner-join predicate:
//
//	inner_col >= outer_col - positive_integer_literal
//	inner_col <  outer_col
//
// The estimate treats the equality-join output as uniformly distributed over
// the analyzed NDV of the inner range column. This matches Stock-Level, where
// each district repeats the same order-ID domain. It fails closed unless usable,
// fully loaded stats v2 make that assumption suitable for the supported shape.
func EstimatePairedCorrelatedRangeJoinRowCount(
	sctx planctx.PlanContext,
	equalCondOutCnt float64,
	otherConditions expression.CNFExprs,
	childStats []*property.StatsInfo,
	childSchema []*expression.Schema,
	childMaxOneRow []bool,
) (float64, bool) {
	if len(childStats) != 2 || len(childMaxOneRow) != 2 ||
		equalCondOutCnt <= 0 || math.IsNaN(equalCondOutCnt) || math.IsInf(equalCondOutCnt, 0) {
		return 0, false
	}

	pairedRange, ok := MatchPairedCorrelatedRange(sctx, otherConditions, childSchema)
	if !ok {
		return 0, false
	}
	outerChild := 1 - pairedRange.InnerChild
	if childStats[outerChild] == nil ||
		(!childMaxOneRow[outerChild] && childStats[outerChild].RowCount > 1) {
		return 0, false
	}
	outerNonNullRatio, ok := correlatedRangeOuterNonNullRatio(childStats[outerChild], pairedRange.OuterColumn)
	if !ok {
		return 0, false
	}

	innerStats := childStats[pairedRange.InnerChild]
	if !usableFullStatsV2(innerStats, pairedRange.InnerColumn) {
		return 0, false
	}
	innerColumnStats := innerStats.HistColl.GetCol(pairedRange.InnerColumn.UniqueID)
	innerNDV := float64(innerColumnStats.NDV)
	if innerNDV <= 0 || math.IsNaN(innerNDV) || math.IsInf(innerNDV, 0) {
		return 0, false
	}

	selectivity := math.Min(float64(pairedRange.Width)/innerNDV, 1)
	return equalCondOutCnt * outerNonNullRatio * selectivity, true
}

func pairedCorrelatedRangeConditions(
	conditions expression.CNFExprs,
) (lower, upper *expression.ScalarFunction, ok bool) {
	for _, condition := range conditions {
		scalar, isScalar := condition.(*expression.ScalarFunction)
		if !isScalar {
			return nil, nil, false
		}
		switch scalar.FuncName.L {
		case ast.GE:
			if lower != nil {
				return nil, nil, false
			}
			lower = scalar
		case ast.LT:
			if upper != nil {
				return nil, nil, false
			}
			upper = scalar
		default:
			return nil, nil, false
		}
	}
	return lower, upper, lower != nil && upper != nil
}

func childContainingColumn(schemas []*expression.Schema, column *expression.Column) int {
	child := -1
	for index, schema := range schemas {
		if schema.Contains(column) {
			if child >= 0 {
				return -1
			}
			child = index
		}
	}
	return child
}

func isSignedIntegerColumn(column *expression.Column) bool {
	return types.IsTypeInteger(column.RetType.GetType()) &&
		!mysql.HasUnsignedFlag(column.RetType.GetFlag())
}

func usableFullStatsV2(stats *property.StatsInfo, column *expression.Column) bool {
	if !usableStatsV2(stats, column) {
		return false
	}
	columnStats := stats.HistColl.GetCol(column.UniqueID)
	return columnStats.NullCount == 0
}

func usableStatsV2(stats *property.StatsInfo, column *expression.Column) bool {
	if stats == nil || stats.StatsVersion == statistics.PseudoVersion || stats.HistColl == nil {
		return false
	}
	columnStats := stats.HistColl.GetCol(column.UniqueID)
	if columnStats == nil || columnStats.StatsVer < statistics.Version2 || !columnStats.StatsLoadedStatus.IsFullLoad() {
		return false
	}
	analyzeRowCount := columnStats.TotalRowCount()
	if analyzeRowCount <= 0 ||
		float64(stats.HistColl.ModifyCount)/analyzeRowCount > statistics.RatioOfPseudoEstimate.Load() {
		return false
	}
	return true
}

func correlatedRangeOuterNonNullRatio(stats *property.StatsInfo, column *expression.Column) (float64, bool) {
	// A NOT NULL schema contract is exact. For nullable columns, use the
	// current stats snapshot to discount outer rows whose correlated bound is
	// NULL; NULL comparisons produce UNKNOWN and cannot match an inner row.
	if mysql.HasNotNullFlag(column.RetType.GetFlag()) {
		return 1, true
	}
	if !usableStatsV2(stats, column) {
		return 0, false
	}
	columnStats := stats.HistColl.GetCol(column.UniqueID)
	totalCount := columnStats.TotalRowCount()
	if totalCount <= 0 || math.IsNaN(totalCount) || math.IsInf(totalCount, 0) {
		return 0, false
	}
	ratio := 1 - float64(columnStats.NullCount)/totalCount
	if ratio < 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		return 0, false
	}
	return math.Min(ratio, 1), true
}

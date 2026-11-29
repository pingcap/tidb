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
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
)

// VirtualColumnBaseColumn returns the only stored column that the generation
// expression of the virtual generated column col reads, when conditions on col
// can be estimated from that column's statistics. It returns nil otherwise:
// hidden columns of expression indexes are estimated with the index statistics,
// a base column whose statistics values can't be restored for evaluation (see
// hasRestorableStatsValues) is of no use, and so is a column whose value a CAST
// can't reproduce (see castMatchesColumnValue).
func VirtualColumnBaseColumn(col *expression.Column) *expression.Column {
	if col == nil || col.VirtualExpr == nil || col.IsHidden || !castMatchesColumnValue(col) {
		return nil
	}
	cols := expression.ExtractColumnsMapFromExpressions(nil, col.VirtualExpr)
	if len(cols) != 1 {
		return nil
	}
	for _, base := range cols {
		if base.VirtualExpr != nil || !hasRestorableStatsValues(base.RetType) {
			return nil
		}
		return base
	}
	return nil
}

// castMatchesColumnValue reports whether CAST(generation expression AS col's
// type) is the value a read of col returns. A read converts the expression's
// value with table.CastColumnValue (see table.FillVirtualColumnValue), which
// differs from a plain CAST in several ways: it clamps integers to the
// column's range, parses strings as integers with float syntax and rounding,
// rounds to declared decimals, replaces characters the column's charset can't
// hold, trims the trailing spaces of CHAR, clips negative values of unsigned
// columns to zero and turns NULL into the zero value of a NOT NULL column. So
// only the cases where both agree are accepted.
func castMatchesColumnValue(col *expression.Column) bool {
	tp, exprTp := col.RetType, col.VirtualExpr.GetType(nil)
	if mysql.HasUnsignedFlag(tp.GetFlag()) {
		return false
	}
	if (mysql.HasNotNullFlag(tp.GetFlag()) || mysql.HasPreventNullInsertFlag(tp.GetFlag())) &&
		!mysql.HasNotNullFlag(exprTp.GetFlag()) {
		return false
	}
	switch tp.GetType() {
	case mysql.TypeVarchar, mysql.TypeVarString,
		mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		// A string expression in the column's charset, or any string as bytes.
		return exprTp.EvalType() == types.ETString &&
			(tp.GetCharset() == charset.CharsetBin || tp.GetCharset() == exprTp.GetCharset())
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		// A signed integer expression no wider than the column: nothing to
		// clamp or parse.
		return exprTp.EvalType() == types.ETInt && !mysql.HasUnsignedFlag(exprTp.GetFlag()) &&
			intTypeRank(exprTp.GetType()) > 0 && intTypeRank(exprTp.GetType()) <= intTypeRank(tp.GetType())
	case mysql.TypeDouble:
		// Not over DECIMAL: a CAST of a decimal expression to DOUBLE changes the
		// type of the expression in place (see expression.PropagateType), and
		// a clone of the generation expression shares it with the column's.
		et := exprTp.EvalType()
		return tp.GetDecimal() == types.UnspecifiedLength && (et == types.ETInt || et == types.ETReal)
	}
	return false
}

// intTypeRank orders the integer types by range, and is 0 for other types.
func intTypeRank(tp byte) int {
	switch tp {
	case mysql.TypeTiny:
		return 1
	case mysql.TypeShort:
		return 2
	case mysql.TypeInt24:
		return 3
	case mysql.TypeLong:
		return 4
	case mysql.TypeLonglong:
		return 5
	}
	return 0
}

// virtualColumnStatsNodes builds StatsNodes, from the statistics of a stored
// column c, for the conditions in exprs on col and the other virtual generated
// columns over c that have no statistics of their own. It returns no nodes when
// col isn't such a column or its conditions can't be estimated that way, and
// handled is true when the returned nodes, or those of an earlier call for c
// (recorded in coveredBases), cover the conditions on col.
//
// ANALYZE never collects statistics for virtual generated columns, so without
// this a condition like `lower_c = 'x'` (lower_c AS (lower(c))) gets the pseudo
// estimate, however skewed the data is. Instead, each virtual column is
// replaced by its generation expression cast to its type - the value the
// column holds - and the conditions are evaluated together over c's TopN,
// histogram bounds and NULL count, the way GetSelectivityByFilter handles LIKE
// and REGEXP.
//
// Two nodes are built when there are also point conditions on c (see
// isPointCondition): one for the conditions on the virtual columns, and one
// that adds the point conditions, so that correlated conditions such as
// `c = 'Alpha' AND lower_c = 'alpha'` are not multiplied as independent. Other
// conditions on c, such as ranges, keep their own estimate: the histogram
// estimates a range better than its bucket bounds do, including the part of
// it beyond the values analyzed. GetUsableSetsByGreedy prefers the larger
// node, unless an index or the handle covers some of the conditions on c: it
// always prefers those over column nodes, and then the node for the virtual
// columns alone still covers their conditions. With conditions on several
// virtual columns, there is also a node for each column alone, used when an
// index covers the conditions on some of them.
func virtualColumnStatsNodes(
	ctx planctx.PlanContext,
	coll *statistics.HistColl,
	col *expression.Column,
	exprs []expression.Expression,
	coveredBases map[int64]bool,
) (nodes []*StatsNode, handled bool) {
	if !canEstimateFromBaseColumn(ctx, coll, col) {
		return nil, false
	}
	base := VirtualColumnBaseColumn(col)
	if covered, seen := coveredBases[base.UniqueID]; seen {
		return nil, covered
	}
	// eligible caches, for each column referenced by the conditions, whether it
	// is a virtual column over base estimated from base.
	eligible := map[int64]bool{base.UniqueID: false}
	var vcols []*expression.Column
	var virtualMask, baseMask int64
	var virtualConds, baseConds []expression.Expression
	// The conditions on exactly one of vcols, by the column's position in vcols.
	type condGroup struct {
		mask  int64
		conds []expression.Expression
	}
	groups := make(map[int]*condGroup)
	strMatchTopN := ctx.GetSessionVars().EnableEvalTopNEstimationForStrMatch()
	for i, expr := range exprs {
		cols := expression.ExtractColumnsMapFromExpressions(nil, expr)
		// With TopN estimation of string matches disabled, they keep the
		// configured default selectivity.
		usable := len(cols) > 0 && (strMatchTopN || !containsStringMatch(expr))
		onVirtual, vcolIdx := false, -1
		for id, c := range cols {
			if id == base.UniqueID {
				continue
			}
			isVirtual, seen := eligible[id]
			if !seen {
				b := VirtualColumnBaseColumn(c)
				isVirtual = b != nil && b.UniqueID == base.UniqueID && canEstimateFromBaseColumn(ctx, coll, c)
				eligible[id] = isVirtual
				if isVirtual {
					vcols = append(vcols, c)
				}
			}
			if !isVirtual {
				usable = false
				break
			}
			idx := slices.IndexFunc(vcols, func(v *expression.Column) bool { return v.UniqueID == id })
			if onVirtual && idx != vcolIdx {
				idx = -1
			}
			onVirtual, vcolIdx = true, idx
		}
		switch {
		case !usable:
		case onVirtual:
			virtualMask |= 1 << uint64(i)
			virtualConds = append(virtualConds, expr)
			if vcolIdx >= 0 {
				g := groups[vcolIdx]
				if g == nil {
					g = &condGroup{}
					groups[vcolIdx] = g
				}
				g.mask |= 1 << uint64(i)
				g.conds = append(g.conds, expr)
			}
		case isPointCondition(expr, base):
			baseMask |= 1 << uint64(i)
			baseConds = append(baseConds, expr)
		}
	}
	if len(virtualConds) == 0 {
		return nil, false
	}
	sel := selectivityOverBaseColumn(ctx, coll, vcols, virtualConds)
	if sel < 0 {
		coveredBases[base.UniqueID] = false
		return nil, false
	}
	nodes = append(nodes, &StatsNode{Tp: ColType, ID: col.UniqueID, mask: virtualMask, numCols: 1, Selectivity: sel})
	if len(baseConds) > 0 {
		// Point conditions that can't be evaluated this way just leave out
		// this node.
		if sel := selectivityOverBaseColumn(ctx, coll, vcols, append(virtualConds, baseConds...)); sel >= 0 {
			nodes = append(nodes, &StatsNode{Tp: ColType, ID: col.UniqueID, mask: virtualMask | baseMask, numCols: 1, Selectivity: sel})
		}
	}
	// A node for the conditions on each virtual column alone, for when an
	// index covers the conditions on some of them: GetUsableSetsByGreedy then
	// drops the nodes above, which overlap it only partially.
	for idx, vcol := range vcols {
		g := groups[idx]
		if g == nil || g.mask == virtualMask {
			continue
		}
		if sel := selectivityOverBaseColumn(ctx, coll, []*expression.Column{vcol}, g.conds); sel >= 0 {
			nodes = append(nodes, &StatsNode{Tp: ColType, ID: vcol.UniqueID, mask: g.mask, numCols: 1, Selectivity: sel})
		}
	}
	coveredBases[base.UniqueID] = true
	return nodes, true
}

// isPointCondition reports whether expr is `col = constant`, `col IN
// (constants)` or `col IS NULL`.
func isPointCondition(expr expression.Expression, col *expression.Column) bool {
	f, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	isCol := func(e expression.Expression) bool {
		c, ok := e.(*expression.Column)
		return ok && c.EqualColumn(col)
	}
	isConst := func(e expression.Expression) bool {
		_, ok := e.(*expression.Constant)
		return ok
	}
	args := f.GetArgs()
	switch f.FuncName.L {
	case ast.EQ:
		return len(args) == 2 && (isCol(args[0]) && isConst(args[1]) || isConst(args[0]) && isCol(args[1]))
	case ast.In:
		if len(args) < 2 || !isCol(args[0]) {
			return false
		}
		for _, arg := range args[1:] {
			if !isConst(arg) {
				return false
			}
		}
		return true
	case ast.IsNull:
		return len(args) == 1 && isCol(args[0])
	}
	return false
}

// containsStringMatch reports whether expr has a LIKE, ILIKE or REGEXP.
func containsStringMatch(expr expression.Expression) bool {
	f, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	switch f.FuncName.L {
	case ast.Like, ast.Ilike, ast.Regexp, ast.RegexpLike:
		return true
	}
	return slices.ContainsFunc(f.GetArgs(), containsStringMatch)
}

// selectivityOverBaseColumn evaluates conds, with each of vcols substituted,
// over the statistics of the base column. It returns -1 when conds can't be
// estimated that way, including when the evaluation fails, for example on a
// truncation that strict mode turns into an error; the estimate then falls
// back to the default. Warnings raised by the evaluation, such as truncation
// while casting the statistics values, are dropped: they are not about the
// statement.
func selectivityOverBaseColumn(
	ctx planctx.PlanContext,
	coll *statistics.HistColl,
	vcols []*expression.Column,
	conds []expression.Expression,
) float64 {
	filter := substituteVirtualColumns(ctx, vcols, expression.ComposeCNFCondition(ctx.GetExprCtx(), conds...))
	if filter == nil {
		return -1
	}
	warnHandler := ctx.GetSessionVars().StmtCtx.WarnHandler
	warnCount := warnHandler.WarningCount()
	ok, sel, err := GetSelectivityByFilter(ctx, coll, filter)
	warnHandler.TruncateWarnings(warnCount)
	if err != nil || !ok {
		return -1
	}
	return sel
}

// canEstimateFromBaseColumn reports whether conditions on col should be
// estimated from the statistics of the column its generation expression reads:
// col is a virtual generated column over a single stored column, it has no
// usable statistics of its own (neither column statistics nor an index that it
// leads), and the base column has full column statistics whose values can be
// restored for evaluation.
func canEstimateFromBaseColumn(ctx planctx.PlanContext, coll *statistics.HistColl, col *expression.Column) bool {
	base := VirtualColumnBaseColumn(col)
	if base == nil {
		return false
	}
	if colStats := coll.GetCol(col.UniqueID); colStats != nil && colStats.IsFullLoad() &&
		!statistics.ColumnStatsIsInvalid(colStats, ctx, coll, col.ID) {
		return false
	}
	if virtualColumnLeadsIndexWithStats(ctx, coll, col.UniqueID) {
		return false
	}
	// Only the base column's own statistics: the histogram bounds of an index
	// are encoded keys, not values of the column's type.
	isIndex, id := findAvailableStatsForCol(ctx, coll, base.UniqueID)
	return id >= 0 && !isIndex
}

// hasRestorableStatsValues reports whether the TopN and histogram values of a
// column of type tp decode to values of that type, so expressions over the
// column can be evaluated on them. Temporal values decode as packed integers,
// and ENUM, SET and BIT as their internal representation. FLOAT values decode
// as float64, which a FLOAT chunk column can't hold.
func hasRestorableStatsValues(tp *types.FieldType) bool {
	switch tp.GetType() {
	case mysql.TypeEnum, mysql.TypeSet, mysql.TypeBit, mysql.TypeFloat:
		return false
	}
	switch tp.EvalType() {
	case types.ETString, types.ETInt, types.ETReal, types.ETDecimal:
		return true
	}
	return false
}

// virtualColumnLeadsIndexWithStats reports whether an index with usable
// statistics has the column as its first column. Such an index estimates the
// column directly (see https://github.com/pingcap/tidb/issues/69134).
func virtualColumnLeadsIndexWithStats(ctx planctx.PlanContext, coll *statistics.HistColl, uniqueID int64) bool {
	for idxID, cols := range coll.Idx2ColUniqueIDs {
		if len(cols) == 0 || cols[0] != uniqueID {
			continue
		}
		if idxStats := coll.GetIdx(idxID); idxStats != nil && !statistics.IndexStatsIsInvalid(ctx, idxStats, coll, idxID) {
			return true
		}
	}
	return false
}

// substituteVirtualColumns replaces each of cols in expr with its generation
// expression cast to the column's type, which is the value the column holds.
// It returns nil when a column can't be replaced everywhere.
func substituteVirtualColumns(ctx planctx.PlanContext, cols []*expression.Column, expr expression.Expression) expression.Expression {
	exprCtx := ctx.GetExprCtx()
	values := make([]expression.Expression, 0, len(cols))
	for _, col := range cols {
		// BuildCastFunction can change the flags of its target type, which
		// col.RetType shares with every other copy of the column.
		value := expression.BuildCastFunction(exprCtx, col.VirtualExpr.Clone(), col.RetType.Clone())
		if value == nil {
			return nil
		}
		values = append(values, value)
	}
	hasFail, res := expression.ColumnSubstituteAll(exprCtx, expr.Clone(), expression.NewSchema(cols...), values)
	if hasFail {
		return nil
	}
	return res
}

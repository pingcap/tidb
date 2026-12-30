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
	"strings"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/ranger"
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
	cols := columnsByUniqueID(col.VirtualExpr)
	if len(cols) != 1 {
		return nil
	}
	for _, base := range cols {
		if base.VirtualExpr != nil || !hasRestorableStatsValues(base.RetType) {
			return nil
		}
		if padsTrailingSpaces(base.RetType) && !keepsTrailingSpaceEquivalence(col, base) {
			return nil
		}
		return base
	}
	return nil
}

// columnsByUniqueID returns the columns that expr reads, by their UniqueID.
func columnsByUniqueID(expr expression.Expression) map[int64]*expression.Column {
	cols := expression.ExtractColumns(expr)
	m := make(map[int64]*expression.Column, len(cols))
	for _, col := range cols {
		m[col.UniqueID] = col
	}
	return m
}

// padsTrailingSpaces reports whether tp is a string type with a PAD SPACE
// collation. The statistics values of such a column are its collation keys,
// which have no trailing spaces: 'a ' is analyzed as 'a'.
func padsTrailingSpaces(tp *types.FieldType) bool {
	return tp.EvalType() == types.ETString && collate.IsPadSpaceCollation(tp.GetCollate())
}

// keepsTrailingSpaceEquivalence reports whether trailing spaces of the base
// column can't change how conditions on the virtual column col compare (see
// ignoresTrailingSpaces): col is the base column, or LOWER or UPPER of it, in
// a PAD SPACE collation. Others, such as LENGTH(c) or CONCAT(c, 'x'), depend
// on the trailing spaces that the statistics values of c have lost.
func keepsTrailingSpaceEquivalence(col, base *expression.Column) bool {
	if !padsTrailingSpaces(col.RetType) {
		return false
	}
	expr := col.VirtualExpr
	for {
		switch x := expr.(type) {
		case *expression.Column:
			return x.EqualColumn(base)
		case *expression.ScalarFunction:
			switch x.FuncName.L {
			case ast.Lower, ast.Lcase, ast.Upper, ast.Ucase:
				expr = x.GetArgs()[0]
				continue
			}
		}
		return false
	}
}

// ignoresTrailingSpaces reports whether expr only compares columns with
// constants (=, <=>, <>, <, <=, >, >=, IN, IS NULL, combined with AND, OR and
// NOT) in a PAD SPACE collation, which compares the same regardless of
// trailing spaces, or matches them with a LIKE or ILIKE pattern that can't
// tell trailing spaces apart either (see likeIgnoresTrailingSpaces). A NO PAD
// collation, such as `g = 'a ' COLLATE utf8mb4_0900_bin`, and REGEXP can tell
// 'a ' from 'a', which the statistics values have lost.
func ignoresTrailingSpaces(expr expression.Expression) bool {
	f, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	args := f.GetArgs()
	switch f.FuncName.L {
	case ast.LogicAnd, ast.LogicOr, ast.UnaryNot:
		return !slices.ContainsFunc(args, func(arg expression.Expression) bool { return !ignoresTrailingSpaces(arg) })
	case ast.Like, ast.Ilike:
		_, collation := f.CharsetAndCollation()
		return likeIgnoresTrailingSpaces(args, collation)
	case ast.EQ, ast.NullEQ, ast.NE, ast.LT, ast.LE, ast.GT, ast.GE, ast.In, ast.IsNull:
		for _, arg := range args {
			switch arg.(type) {
			case *expression.Column, *expression.Constant:
			default:
				return false
			}
		}
		if f.FuncName.L == ast.IsNull || args[0].GetType(nil).EvalType() != types.ETString {
			return true
		}
		_, collation := f.CharsetAndCollation()
		return collate.IsPadSpaceCollation(collation)
	}
	return false
}

// likeIgnoresTrailingSpaces reports whether args, those of `column LIKE
// pattern`, match a value with or without trailing spaces alike: the pattern
// is a constant that ends with an unescaped % and has no _, escape character
// or character that matches a space in collation, the one the LIKE compares
// in: U+00A0 does under utf8mb4_unicode_ci. So the trailing % matches any
// trailing spaces and nothing else in the pattern can match a space.
func likeIgnoresTrailingSpaces(args []expression.Expression, collation string) bool {
	if len(args) < 2 {
		return false
	}
	if _, ok := args[0].(*expression.Column); !ok {
		return false
	}
	pattern, ok := args[1].(*expression.Constant)
	if !ok || pattern.DeferredExpr != nil || pattern.ParamMarker != nil || pattern.Value.Kind() != types.KindString {
		return false
	}
	escape := byte('\\')
	if len(args) > 2 {
		e, ok := args[2].(*expression.Constant)
		if !ok || e.DeferredExpr != nil || e.ParamMarker != nil || e.Value.Kind() != types.KindInt64 {
			return false
		}
		escape = byte(e.Value.GetInt64())
	}
	p := pattern.Value.GetString()
	if !strings.HasSuffix(p, "%") || strings.ContainsAny(p, " _") || strings.IndexByte(p, escape) >= 0 {
		return false
	}
	// Followed by another character, so that a PAD SPACE collation doesn't
	// drop the space compared with.
	collator := collate.GetCollator(collation)
	for _, r := range p {
		if collator.Compare(string(r)+"a", " a") == 0 {
			return false
		}
	}
	return true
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
// When there are also point conditions on c (see isPointCondition), the
// virtual columns are functions of c, so their conditions are instead
// evaluated at each of those points: the node's selectivity is the fraction of
// the points that satisfy them, given the point conditions, which c's own node
// (or an index) estimates. So correlated conditions such as `c = 'Alpha' AND
// lower_c = 'alpha'` are not multiplied as independent, and a point keeps its
// own frequency instead of the bucket that a matching bound stands for. Other
// conditions on c, such as ranges, keep their own estimate: the histogram
// estimates a range better than its bucket bounds do, including the part of
// it beyond the values analyzed. With conditions on several virtual columns,
// there is also a node for each column alone, used when an index covers the
// conditions on some of them.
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
	var virtualMask int64
	var virtualConds, baseConds []expression.Expression
	// The conditions on exactly one of vcols, by the column's position in vcols.
	type condGroup struct {
		mask  int64
		conds []expression.Expression
	}
	groups := make(map[int]*condGroup)
	strMatchTopN := ctx.GetSessionVars().EnableEvalTopNEstimationForStrMatch()
	// The statistics values of c lose their trailing spaces with a PAD SPACE
	// collation (see padsTrailingSpaces).
	padsBase := padsTrailingSpaces(base.RetType)
	for i, expr := range exprs {
		cols := columnsByUniqueID(expr)
		// With TopN estimation of string matches disabled, they keep the
		// configured default selectivity.
		usable := len(cols) > 0 && (strMatchTopN || !containsStringMatch(expr)) && isSafeToEvaluate(expr) &&
			(!padsBase || ignoresTrailingSpaces(expr))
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
			baseConds = append(baseConds, expr)
		}
	}
	if len(virtualConds) == 0 {
		return nil, false
	}
	// With point conditions on c, the conditions on the virtual columns are
	// estimated given them: c's own node estimates the point conditions.
	estimate := func(vcols []*expression.Column, conds []expression.Expression) float64 {
		if len(baseConds) > 0 {
			return fractionOfBasePoints(ctx, coll, base, vcols, conds, baseConds)
		}
		return selectivityOverBaseColumn(ctx, coll, vcols, conds)
	}
	sel := estimate(vcols, virtualConds)
	if sel < 0 {
		coveredBases[base.UniqueID] = false
		return nil, false
	}
	nodes = append(nodes, &StatsNode{Tp: ColType, ID: col.UniqueID, mask: virtualMask, numCols: 1, Selectivity: sel})
	// A node for the conditions on each virtual column alone, for when an
	// index covers the conditions on some of them: GetUsableSetsByGreedy then
	// drops the node above, which overlaps it only partially.
	for idx, vcol := range vcols {
		g := groups[idx]
		if g == nil || g.mask == virtualMask {
			continue
		}
		if sel := estimate([]*expression.Column{vcol}, g.conds); sel >= 0 {
			nodes = append(nodes, &StatsNode{Tp: ColType, ID: vcol.UniqueID, mask: g.mask, numCols: 1, Selectivity: sel})
		}
	}
	coveredBases[base.UniqueID] = true
	return nodes, true
}

// fractionOfBasePoints returns the fraction of the rows whose base value
// satisfies the point conditions baseConds (see isPointCondition) that also
// satisfy conds, with each of vcols substituted: the row count that base's
// statistics estimate for the points satisfying both, over that for the
// points satisfying baseConds. So a frequent point counts more than a rare
// one, as it does in the estimate of baseConds. It returns -1 when no point
// satisfies baseConds or the conditions can't be evaluated.
func fractionOfBasePoints(
	ctx planctx.PlanContext,
	coll *statistics.HistColl,
	base *expression.Column,
	vcols []*expression.Column,
	conds, baseConds []expression.Expression,
) float64 {
	exprCtx := ctx.GetExprCtx()
	evalCtx := exprCtx.GetEvalCtx()
	// Warnings raised here are dropped, as in selectivityOverBaseColumn,
	// including those of converting a point to base's type.
	warnHandler := ctx.GetSessionVars().StmtCtx.WarnHandler
	warnCount := warnHandler.WarningCount()
	defer warnHandler.TruncateWarnings(warnCount)
	points := chunk.NewChunkWithCapacity([]*types.FieldType{base.RetType}, len(baseConds))
	for _, cond := range baseConds {
		f := cond.(*expression.ScalarFunction)
		if f.FuncName.L == ast.IsNull {
			points.AppendNull(0)
			continue
		}
		for _, arg := range f.GetArgs() {
			c, ok := arg.(*expression.Constant)
			if !ok {
				continue
			}
			d, err := c.Eval(evalCtx, chunk.Row{})
			if err != nil {
				return -1
			}
			value, err := d.ConvertTo(evalCtx.TypeCtx(), base.RetType)
			if err != nil {
				return -1
			}
			points.AppendDatum(0, &value)
		}
	}
	all := append(slices.Clip(conds), baseConds...)
	filter := substituteVirtualColumns(ctx, vcols, expression.ComposeCNFCondition(exprCtx, all...))
	if filter == nil {
		return -1
	}
	// The filters read base from the only column of points, evaluated in one
	// pass rather than substituted for each point: an IN list can have many.
	schema := expression.NewSchema(base)
	filter, err := filter.ResolveIndices(schema)
	if err != nil {
		return -1
	}
	pointFilter, err := expression.ComposeCNFCondition(exprCtx, baseConds...).ResolveIndices(schema)
	if err != nil {
		return -1
	}
	vecEnabled := ctx.GetSessionVars().EnableVectorizedExpression
	isPoint, err := expression.VectorizedFilter(evalCtx, vecEnabled, []expression.Expression{pointFilter}, chunk.NewIterator4Chunk(points), nil)
	if err != nil {
		return -1
	}
	matches, err := expression.VectorizedFilter(evalCtx, vecEnabled, []expression.Expression{filter}, chunk.NewIterator4Chunk(points), nil)
	if err != nil {
		return -1
	}
	// Each set of points is estimated in one call, as c's own node estimates
	// the point conditions: a call estimates at least one row, so estimating
	// each point on its own would count a row for every point that doesn't
	// occur.
	// A value in several point conditions is a single point, and so are the
	// strings that base's collation doesn't tell apart, such as 'A' and 'A '
	// with a PAD SPACE collation.
	collator := collate.GetCollator(base.RetType.GetCollate())
	pointRanges := make([]*ranger.Range, 0, points.NumRows())
	matchedRanges := make([]*ranger.Range, 0, points.NumRows())
	seen := make(map[string]struct{}, points.NumRows())
	for i := range points.NumRows() {
		if !isPoint[i] {
			continue
		}
		value := points.GetRow(i).GetDatum(0, base.RetType)
		key, err := value.ToString()
		if err != nil {
			return -1
		}
		if base.RetType.EvalType() == types.ETString && !value.IsNull() {
			key = string(collator.Key(key))
		}
		key = string(rune(value.Kind())) + key
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		rg := &ranger.Range{
			LowVal: []types.Datum{value}, HighVal: []types.Datum{value}, Collators: []collate.Collator{collator},
		}
		pointRanges = append(pointRanges, rg)
		if matches[i] {
			matchedRanges = append(matchedRanges, rg)
		}
	}
	if len(pointRanges) == 0 {
		return -1
	}
	total, err := estOf(GetRowCountByColumnRanges(ctx, coll, base.UniqueID, pointRanges))
	if err != nil || total <= 0 {
		return -1
	}
	if len(matchedRanges) == 0 {
		return 0
	}
	matched, err := estOf(GetRowCountByColumnRanges(ctx, coll, base.UniqueID, matchedRanges))
	if err != nil {
		return -1
	}
	return min(matched/total, 1)
}

// isSafeToEvaluate reports whether evaluating expr while planning can't change
// session state or depend on it: expr has no function that is mutable, has
// side effects, or is not allowed in a generated column, such as
// LAST_INSERT_ID(expr), including in the deferred expression of a constant.
func isSafeToEvaluate(expr expression.Expression) bool {
	if !expression.IsImmutableFunc(expr) || expression.IsMutableEffectsExpr(expr) {
		return false
	}
	switch x := expr.(type) {
	case *expression.ScalarFunction:
		if _, ok := expression.IllegalFunctions4GeneratedColumns[x.FuncName.L]; ok {
			return false
		}
		return !slices.ContainsFunc(x.GetArgs(), func(arg expression.Expression) bool { return !isSafeToEvaluate(arg) })
	case *expression.Constant:
		return x.DeferredExpr == nil || isSafeToEvaluate(x.DeferredExpr)
	}
	return true
}

// isPointCondition reports whether expr is `col = constant`, `col IN
// (constants)` or `col IS NULL`, comparing strings in a collation compatible
// with col's, as the ranger requires for a point range: in another, such as
// `c = 'A' COLLATE utf8mb4_general_ci`, the constant stands for several values.
func isPointCondition(expr expression.Expression, col *expression.Column) bool {
	f, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	if _, collation := f.CharsetAndCollation(); f.FuncName.L != ast.IsNull &&
		col.RetType.EvalType() == types.ETString && !collate.CompatibleCollate(col.RetType.GetCollate(), collation) {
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
	ok, sel, err := selectivityByFilter(ctx, coll, []expression.Expression{filter}, true)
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
	isIndex, id := findAvailableStatsForCol(ctx, coll, base.UniqueID, base.ID)
	return id >= 0 && !isIndex
}

// hasRestorableStatsValues reports whether the TopN and histogram values of a
// column of type tp decode to values of that type, so expressions over the
// column can be evaluated on them. Temporal values decode as packed integers,
// and ENUM, SET and BIT as their internal representation. FLOAT values decode
// as float64, which a FLOAT chunk column can't hold. The values of a string
// column with a new collation other than a binary one are its collation keys,
// as in GetSelectivityByFilter: they can't stand for the strings, and a
// condition in another collation, such as a virtual column `AS (c)` in
// utf8mb4_bin over c in utf8mb4_general_ci, tells apart the strings that one
// key stands for.
func hasRestorableStatsValues(tp *types.FieldType) bool {
	switch tp.GetType() {
	case mysql.TypeEnum, mysql.TypeSet, mysql.TypeBit, mysql.TypeFloat:
		return false
	}
	if types.IsString(tp.GetType()) && collate.NewCollationEnabled() && !collate.IsBinCollation(tp.GetCollate()) {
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

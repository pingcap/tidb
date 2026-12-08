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

package ranger

import (
	"encoding/binary"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// maxPerPointRanges is the max number of prefix point ranges for which buildPerPointRanges is tried.
const maxPerPointRanges = 1024

// perPointValueOK reports whether the datum of a point range is exactly the stored value of the column, so that a
// condition on the column can be evaluated on it.
func perPointValueOK(tp *types.FieldType, val *types.Datum) bool {
	switch tp.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		return val == nil || val.Kind() == types.KindInt64 || val.Kind() == types.KindUint64
	case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeString,
		mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		// For other collations the range datum may be a sort key instead of the value.
		return tp.GetCollate() == charset.CollationBin &&
			(val == nil || val.Kind() == types.KindString || val.Kind() == types.KindBytes)
	}
	return false
}

// perPointNode is a condition prepared for buildPerPointRanges. It is one of:
//   - an AND/OR over children;
//   - a leaf on a prefix column: eval is the leaf with its column resolved to the position in the prefix, so that it
//     can be evaluated on a row made of the values of a point;
//   - a leaf on another column: expr is the leaf as it is, to be passed to the tail range builder.
//
// No expression is rebuilt from the conditions: a leaf is either evaluated as it is or passed on as it is.
type perPointNode struct {
	// id identifies the node among the nodes of a buildPerPointRanges call. It is greater than 0.
	id       int
	isAnd    bool
	children []*perPointNode
	eval     expression.Expression
	expr     expression.Expression
}

// newPerPointNode prepares a condition. It returns nil if the condition is not simple enough: only AND/OR over
// `col cmp const`, `col IN (const, ...)` and `col IS NULL` is accepted, where col is a bare column and const is a
// constant or a parameter. Everything else (functions, casts, NOT, correlated columns, column to column
// comparisons, ...) is rejected, so the only thing that is ever evaluated at plan time is a comparison between a
// value of a point and a constant.
func newPerPointNode(e expression.Expression, prefixSchema *expression.Schema, nextID *int) *perPointNode {
	node := buildPerPointNode(e, prefixSchema, nextID)
	if node != nil {
		*nextID++
		node.id = *nextID
	}
	return node
}

func buildPerPointNode(e expression.Expression, prefixSchema *expression.Schema, nextID *int) *perPointNode {
	isConst := func(e expression.Expression) bool {
		c, ok := e.(*expression.Constant)
		return ok && c.DeferredExpr == nil
	}
	sf, ok := e.(*expression.ScalarFunction)
	if !ok {
		if isConst(e) {
			return &perPointNode{eval: e}
		}
		return nil
	}
	args := sf.GetArgs()
	var col *expression.Column
	switch sf.FuncName.L {
	case ast.LogicAnd, ast.LogicOr:
		node := &perPointNode{isAnd: sf.FuncName.L == ast.LogicAnd, children: make([]*perPointNode, 0, len(args))}
		for _, arg := range args {
			child := newPerPointNode(arg, prefixSchema, nextID)
			if child == nil {
				return nil
			}
			node.children = append(node.children, child)
		}
		return node
	case ast.EQ, ast.LT, ast.LE, ast.GT, ast.GE:
		if len(args) != 2 {
			return nil
		}
		if c, ok := args[0].(*expression.Column); ok && isConst(args[1]) {
			col = c
		} else if c, ok := args[1].(*expression.Column); ok && isConst(args[0]) {
			col = c
		}
	case ast.In:
		if c, ok := args[0].(*expression.Column); ok && len(args) > 1 {
			col = c
			for _, arg := range args[1:] {
				if !isConst(arg) {
					return nil
				}
			}
		}
	case ast.IsNull:
		if c, ok := args[0].(*expression.Column); ok && len(args) == 1 {
			col = c
		}
	}
	if col == nil {
		return nil
	}
	if !prefixSchema.Contains(col) {
		return &perPointNode{expr: e}
	}
	// ResolveIndices works on a copy of the leaf.
	eval, err := e.ResolveIndices(prefixSchema)
	if err != nil {
		return nil
	}
	return &perPointNode{eval: eval}
}

// hasEval reports whether the node has a leaf on a prefix column.
func (n *perPointNode) hasEval() bool {
	if n.children == nil {
		// A bare constant is evaluated too, but it doesn't make the condition depend on the point.
		_, isConst := n.eval.(*expression.Constant)
		return n.eval != nil && !isConst
	}
	for _, child := range n.children {
		if child.hasEval() {
			return true
		}
	}
	return false
}

const (
	perPointFalse = iota - 1
	perPointResidual
	perPointTrue
)

// simplify evaluates the leaves on the prefix columns for the point whose values are in row, and returns what is left
// of the condition. NULL is treated as false, which is equivalent under AND/OR in a WHERE clause.
// It appends to key the identity of what is left: the nodes of the leaves that are kept and the AND/OR nodes around
// them. Two points with the same key have the same residual. The hash code of the residual can't be used for that,
// because it doesn't include the collation of a comparison.
func (n *perPointNode) simplify(sctx expression.BuildContext, row chunk.Row, key *[]byte) (expression.Expression, int, error) {
	start := len(*key)
	*key = binary.AppendUvarint(*key, uint64(n.id))
	if n.children == nil {
		if n.eval == nil {
			return n.expr, perPointResidual, nil
		}
		*key = (*key)[:start]
		val, isNull, err := expression.EvalBool(sctx.GetEvalCtx(), expression.CNFExprs{n.eval}, row)
		if err != nil {
			return nil, perPointResidual, err
		}
		if val && !isNull {
			return nil, perPointTrue, nil
		}
		return nil, perPointFalse, nil
	}
	kept := make([]expression.Expression, 0, len(n.children))
	for _, child := range n.children {
		sub, state, err := child.simplify(sctx, row, key)
		if err != nil {
			return nil, perPointResidual, err
		}
		switch {
		case state == perPointResidual:
			kept = append(kept, sub)
		case n.isAnd && state == perPointFalse:
			*key = (*key)[:start]
			return nil, perPointFalse, nil
		case !n.isAnd && state == perPointTrue:
			*key = (*key)[:start]
			return nil, perPointTrue, nil
		}
	}
	// 0 is not the id of a node. It ends the list of the children.
	*key = append(*key, 0)
	if len(kept) == 0 {
		*key = (*key)[:start]
		if n.isAnd {
			return nil, perPointTrue, nil
		}
		return nil, perPointFalse, nil
	}
	if n.isAnd {
		return expression.ComposeCNFCondition(sctx, kept...), perPointResidual, nil
	}
	return expression.ComposeDNFCondition(sctx, kept...), perPointResidual, nil
}

// perPointTail is the result of building the ranges on the tail columns for the points that leave the same residual.
type perPointTail struct {
	res *DetachRangeResult
	// otherAccess and otherRemained say for each of the conditions that are not handled per point whether the tail
	// range builder used it for the ranges and whether it kept it as a filter.
	otherAccess   []bool
	otherRemained []bool
}

// buildPerPointTail builds the ranges on the tail columns from the residuals of a point and the conditions that are
// not handled per point. It returns nil if the ranges don't enforce the residuals exactly.
func (d *rangeDetacher) buildPerPointTail(residuals, otherConds []expression.Expression, tailCols []*expression.Column,
	tailLengths []int) *perPointTail {
	tail := &perPointTail{otherAccess: make([]bool, len(otherConds)), otherRemained: make([]bool, len(otherConds))}
	if len(tailCols) == 0 {
		if len(residuals) > 0 {
			return nil
		}
		for i := range otherConds {
			tail.otherRemained[i] = true
		}
		return tail
	}
	conds := make([]expression.Expression, 0, len(residuals)+len(otherConds))
	conds = append(append(conds, residuals...), otherConds...)
	res, err := detachCondAndBuildRange(d.sctx, conds, tailCols, tailLengths, d.rangeMaxSize, d.convertToSortKey, d.mergeConsecutive)
	if err != nil {
		return nil
	}
	tail.res = res
	if len(res.Ranges) == 0 {
		// The conditions are always false for the point.
		return tail
	}
	// The range builder returns every condition that the ranges don't enforce in RemainedConds, as it is. So the
	// residuals are enforced when RemainedConds only has conditions that are not handled per point. The conditions
	// are compared by identity: for a condition that the range builder has rewritten nothing is assumed.
	otherIdx := make(map[expression.Expression]int, len(otherConds))
	for i, cond := range otherConds {
		otherIdx[cond] = i
	}
	for _, cond := range res.RemainedConds {
		i, ok := otherIdx[cond]
		if !ok {
			return nil
		}
		tail.otherRemained[i] = true
	}
	for _, cond := range res.AccessConds {
		if i, ok := otherIdx[cond]; ok {
			tail.otherAccess[i] = true
		}
	}
	return tail
}

// buildPerPointRanges builds ranges for conditions that reference the columns of the eq/in point prefix, e.g. the
// keyset pagination predicate in
//
//	a IN (1,3,5) AND b = 0 AND (a > 3 OR (a = 3 AND b = 0 AND c > 10))        -- index (a, b, c)
//
// The tail ranges built from such a condition are different for each point, so it can't be handled by building one
// set of tail ranges and appending it to all the points. Instead, for each point we evaluate the comparisons on the
// prefix columns with the values of the point, build ranges on the remaining index columns from what is left of the
// conditions, and append them to that point only.
//
// The method is only used when the ranges enforce these conditions exactly for every point. The conditions are then
// access conditions like the ones of the points: they are not kept as filters, and the ranges can be built again
// from the access conditions, which a cached plan does for new values of the parameters.
// The second return value is false if the method doesn't apply, and the caller should continue as if it was not
// called.
func (d *rangeDetacher) buildPerPointRanges(res *DetachRangeResult, pointRanges Ranges, prefixLen int,
	conds []expression.Expression) (*DetachRangeResult, bool, error) {
	if !fixcontrol.GetBoolWithDefault(d.sctx.OptimizerFixControl, fixcontrol.Fix73041, false) {
		return nil, false, nil
	}
	if prefixLen <= 0 || prefixLen > len(d.cols) || len(conds) == 0 || len(pointRanges) == 0 || len(pointRanges) > maxPerPointRanges {
		return nil, false, nil
	}
	// The method is only used for index ranges, not for partition pruning (convertToSortKey is false).
	if !d.convertToSortKey {
		return nil, false, nil
	}
	// A cached plan builds the ranges again and is not used when they come out empty or can't be built this way. A
	// forced plan cache ignores that.
	if d.sctx.ExprCtx.IsUseCache() && fixcontrol.GetBoolWithDefault(d.sctx.OptimizerFixControl, fixcontrol.Fix49736, false) {
		return nil, false, nil
	}
	prefixCols := d.cols[:prefixLen]
	for i, col := range prefixCols {
		if d.lengths[i] != types.UnspecifiedLength || !perPointValueOK(col.RetType, nil) {
			return nil, false, nil
		}
	}
	// The ranges of a YEAR column are wider than a comparison with a number that is not a year, and the comparison
	// is not kept as a filter, so they can't be relied on to enforce the conditions.
	for _, col := range d.cols[prefixLen:] {
		if col.RetType.GetType() == mysql.TypeYear {
			return nil, false, nil
		}
	}
	// With a correlated column the real ranges are built from the access conditions at execution time: the points
	// built from `a = <correlated column>` are placeholders, and the planner may also turn a filter like
	// `b = <correlated column>` into an access condition after the ranges are built here.
	for _, list := range [][]expression.Expression{d.allConds, res.AccessConds, conds} {
		for _, cond := range list {
			if len(expression.ExtractCorColumns(cond)) > 0 {
				return nil, false, nil
			}
		}
	}
	prefixSchema := expression.NewSchema(prefixCols...)
	// Only the conditions that newPerPointNode accepts and that have a comparison on a prefix column are handled per
	// point. The other conditions are passed to the tail range builder as they are, which is what the caller does
	// without this method.
	usedNodes := make([]*perPointNode, 0, len(conds))
	usedConds := make([]expression.Expression, 0, len(conds))
	otherConds := make([]expression.Expression, 0, len(conds))
	nextID := 0
	for _, cond := range conds {
		if node := newPerPointNode(cond, prefixSchema, &nextID); node != nil && node.hasEval() {
			usedNodes = append(usedNodes, node)
			usedConds = append(usedConds, cond)
			continue
		}
		otherConds = append(otherConds, cond)
	}
	if len(usedNodes) == 0 {
		return nil, false, nil
	}
	for _, ran := range pointRanges {
		if len(ran.LowVal) != prefixLen || !ran.IsPoint(d.sctx) {
			return nil, false, nil
		}
		for i := range ran.LowVal {
			if ran.LowVal[i].IsNull() || !perPointValueOK(prefixCols[i].RetType, &ran.LowVal[i]) {
				return nil, false, nil
			}
		}
	}

	tailCols := d.cols[prefixLen:]
	tailLengths := d.lengths[prefixLen:]
	// Points for which the conditions simplify to the same residual share the same tail ranges.
	tailCache := make(map[string]*perPointTail)
	ranges := make(Ranges, 0, len(pointRanges))
	// A condition that is not handled per point is an access condition if it is used for the ranges of every point.
	otherAccess := make([]bool, len(otherConds))
	otherRemained := make([]bool, len(otherConds))
	for i := range otherAccess {
		otherAccess[i] = true
	}
	var memUsage int64
	var key []byte
	for _, point := range pointRanges {
		row := chunk.MutRowFromDatums(point.LowVal).ToRow()
		residuals := make([]expression.Expression, 0, len(conds))
		alwaysFalse := false
		key = key[:0]
		for _, node := range usedNodes {
			simplified, state, err := node.simplify(d.sctx.ExprCtx, row, &key)
			if err != nil {
				// The comparison of a value of the point with a constant failed. Leave the conditions to the normal
				// path.
				return nil, false, nil
			}
			if state == perPointFalse {
				alwaysFalse = true
				break
			}
			if state == perPointResidual {
				// The residual of `a < 3 OR (a = 3 AND b = 1 AND c < 5)` for a = 3 is a conjunction. Split it so
				// that the tail range builder sees CNF items.
				residuals = append(residuals, expression.SplitCNFItems(simplified)...)
			}
		}
		if alwaysFalse {
			continue
		}
		tail, ok := tailCache[string(key)]
		if !ok {
			tail = d.buildPerPointTail(residuals, otherConds, tailCols, tailLengths)
			tailCache[string(key)] = tail
		}
		if tail == nil {
			return nil, false, nil
		}
		var newRanges Ranges
		switch {
		case tail.res != nil && len(tail.res.Ranges) == 0:
			continue
		case tail.res == nil || len(tail.res.AccessConds) == 0:
			newRanges = Ranges{point.Clone()}
		default:
			var fallback bool
			newRanges, fallback = AppendRanges2PointRanges(Ranges{point}, tail.res.Ranges, d.rangeMaxSize)
			if fallback {
				d.sctx.RecordRangeFallback(d.rangeMaxSize)
				return nil, false, nil
			}
		}
		for i := range otherConds {
			otherAccess[i] = otherAccess[i] && tail.otherAccess[i]
			otherRemained[i] = otherRemained[i] || tail.otherRemained[i]
		}
		for _, ran := range newRanges {
			memUsage += ran.MemUsage()
		}
		if d.rangeMaxSize > 0 && memUsage > d.rangeMaxSize {
			d.sctx.RecordRangeFallback(d.rangeMaxSize)
			return nil, false, nil
		}
		ranges = append(ranges, newRanges...)
	}

	// When all the ranges are points on all the columns, the planner may use a point get, which can build its points
	// again from the access conditions. Keyset pagination leaves a range on the last column, so nothing is lost.
	allFullPoints := len(ranges) > 0
	for _, ran := range ranges {
		if len(ran.LowVal) != len(d.cols) || !ran.IsPoint(d.sctx) {
			allFullPoints = false
			break
		}
	}
	if allFullPoints {
		return nil, false, nil
	}
	if len(ranges) == 0 {
		return &DetachRangeResult{}, true, nil
	}
	newRes := &DetachRangeResult{
		Ranges:        ranges,
		AccessConds:   append(append(make([]expression.Expression, 0, len(res.AccessConds)+len(conds)), res.AccessConds...), usedConds...),
		RemainedConds: append(make([]expression.Expression, 0, len(res.RemainedConds)+len(otherConds)), res.RemainedConds...),
		ColumnValues:  res.ColumnValues,
		EqCondCount:   res.EqCondCount,
		EqOrInCount:   res.EqOrInCount,
		IsDNFCond:     res.IsDNFCond,
	}
	for i, cond := range otherConds {
		if otherAccess[i] {
			newRes.AccessConds = append(newRes.AccessConds, cond)
		}
		if otherRemained[i] || !otherAccess[i] {
			newRes.RemainedConds = append(newRes.RemainedConds, cond)
		}
	}
	return newRes, true, nil
}

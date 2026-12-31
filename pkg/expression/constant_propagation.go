// Copyright 2016 PingCAP, Inc.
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

package expression

import (
	"slices"

	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/disjointset"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// MaxPropagateColsCnt means the max number of columns that can participate propagation.
var MaxPropagateColsCnt = 100

// nolint:structcheck
type basePropConstSolver struct {
	colMapper map[int64]int             // colMapper maps column to its index
	eqList    []*Constant               // if eqList[i] != nil, it means col_i = eqList[i]
	unionSet  *disjointset.SimpleIntSet // unionSet stores the relations like col_i = col_j
	columns   []*Column                 // columns stores all columns appearing in the conditions
	ctx       exprctx.ExprContext
}

func (s *basePropConstSolver) getColID(col *Column) int {
	return s.colMapper[col.UniqueID]
}

func (s *basePropConstSolver) insertCol(col *Column) {
	_, ok := s.colMapper[col.UniqueID]
	if !ok {
		s.colMapper[col.UniqueID] = len(s.colMapper)
		s.columns = append(s.columns, col)
	}
}

// tryToUpdateEQList tries to update the eqList. When the eqList has store this column with a different constant, like
// a = 1 and a = 2, we set the second return value to false.
func (s *basePropConstSolver) tryToUpdateEQList(col *Column, con *Constant) (bool, bool) {
	if con.Value.IsNull() && ConstExprConsiderPlanCache(con, s.ctx.IsUseCache()) {
		return false, true
	}
	id := s.getColID(col)
	oldCon := s.eqList[id]
	if oldCon != nil {
		evalCtx := s.ctx.GetEvalCtx()
		res, err := oldCon.Value.Compare(evalCtx.TypeCtx(), &con.Value, collate.GetCollator(col.GetType(s.ctx.GetEvalCtx()).GetCollate()))
		return false, res != 0 || err != nil
	}
	s.eqList[id] = con
	return true, false
}

// ValidCompareConstantPredicate checks if the predicate is an expression like [column '>'|'>='|'<'|'<='|'=' constant].
// return param1: return true, if the predicate is a compare constant predicate.
// return param2: return the column side of predicate.
func ValidCompareConstantPredicate(ctx EvalContext, candidatePredicate Expression) bool {
	scalarFunction, ok := candidatePredicate.(*ScalarFunction)
	if !ok {
		return false
	}
	if scalarFunction.FuncName.L != ast.GT && scalarFunction.FuncName.L != ast.GE &&
		scalarFunction.FuncName.L != ast.LT && scalarFunction.FuncName.L != ast.LE &&
		scalarFunction.FuncName.L != ast.EQ {
		return false
	}
	column, _ := ValidCompareConstantPredicateHelper(ctx, scalarFunction, true)
	if column == nil {
		column, _ = ValidCompareConstantPredicateHelper(ctx, scalarFunction, false)
	}
	if column == nil {
		return false
	}
	return true
}

// ValidCompareConstantPredicateHelper checks if the predicate is a compare constant predicate, like "Column xxx Constant"
func ValidCompareConstantPredicateHelper(ctx EvalContext, eq *ScalarFunction, colIsLeft bool) (*Column, *Constant) {
	var col *Column
	var con *Constant
	colOk := false
	conOk := false
	if colIsLeft {
		col, colOk = eq.GetArgs()[0].(*Column)
	} else {
		col, colOk = eq.GetArgs()[1].(*Column)
	}
	if !colOk {
		return nil, nil
	}
	if colIsLeft {
		con, conOk = eq.GetArgs()[1].(*Constant)
	} else {
		con, conOk = eq.GetArgs()[0].(*Constant)
	}
	if !conOk {
		return nil, nil
	}
	if col.GetStaticType().GetCollate() != con.GetType(ctx).GetCollate() {
		return nil, nil
	}
	return col, con
}

// validEqualCond checks if the cond is an expression like [column eq constant].
func validEqualCond(ctx EvalContext, cond Expression) (*Column, *Constant) {
	if eq, ok := cond.(*ScalarFunction); ok {
		if eq.FuncName.L != ast.EQ {
			return nil, nil
		}
		col, con := ValidCompareConstantPredicateHelper(ctx, eq, true)
		if col == nil {
			col, con = ValidCompareConstantPredicateHelper(ctx, eq, false)
		}
		// A volatile deferred expression is not a fixed value for this column.
		// Substituting it into a join key could draw a different value.
		if con != nil && !IsImmutableFunc(con) {
			return nil, nil
		}
		return col, con
	}
	return nil, nil
}

// canSubstituteJoinKey checks the immediate consumer of a column. Equal join
// keys can have different representations: 1.0 and 1.00 have different lengths,
// and PAD SPACE equality ignores trailing spaces that CONCAT preserves.
func canSubstituteJoinKey(src, tgt *Column, sf *ScalarFunction, idx int) bool {
	switch src.RetType.EvalType() {
	case types.ETJson:
		// JSON compares integers to doubles with a tolerance, but compares
		// two doubles exactly. Even comparisons to constants can distinguish
		// equal join keys such as [1] and [1.0].
		return false
	case types.ETString:
		// ENUM and SET compare by label, but numeric contexts expose the
		// element position or bit mask, which depends on declaration order.
		// An empty label can also compare equal to the zero value even
		// with identical definitions, while its numeric value is nonzero.
		if src.RetType.Hybrid() && (!src.RetType.Equal(tgt.RetType) || slices.Contains(src.RetType.GetElems(), "")) {
			return false
		}
		collation := src.RetType.GetCollate()
		if collation == tgt.RetType.GetCollate() && (collation == charset.CollationBin || collation == charset.CollationUTF8MB40900Bin) {
			return true
		}
	case types.ETDecimal:
		// ROUND(n, d) can produce 1 and 1.0 with the same declared type.
		// Only allow the value comparisons below, since a cast exposes the scale.
	case types.ETInt, types.ETDatetime, types.ETTimestamp, types.ETDuration:
		// Casts can expose fractional seconds or the byte width
		// of a BIT value even when the join compares the keys as equal.
		if src.RetType.Equal(tgt.RetType) {
			return true
		}
	}

	// Direct comparisons and IN lists use value equality. A nested cast or
	// function is checked at its own argument before it can be substituted.
	args := sf.GetArgs()
	switch sf.FuncName.L {
	case ast.EQ, ast.NE, ast.LT, ast.LE, ast.GT, ast.GE, ast.NullEQ:
		_, ok := args[1-idx].(*Constant)
		return ok
	case ast.In:
		if idx != 0 {
			return false
		}
		for _, arg := range args[1:] {
			if _, ok := arg.(*Constant); !ok {
				return false
			}
		}
		return true
	}
	return false
}

// tryToReplaceCond aims to replace all occurrences of column 'src' and try to replace it with 'tgt' in 'cond'
// It returns
//
//	bool: if a replacement happened
//	bool: if 'cond' contains non-deterministic expression
//	Expression: the replaced expression, or original 'cond' if the replacement didn't happen
//
// For example:
//
//	for 'a, b, a < 3', it returns 'true, false, b < 3'
//	for 'a, b, sin(a) + cos(a) = 5', it returns 'true, false, returns sin(b) + cos(b) = 5'
//	for 'a, b, cast(a) < rand()', it returns 'false, true, cast(a) < rand()'
func tryToReplaceCond(ctx BuildContext, src *Column, tgt *Column, cond Expression, nullAware bool) (bool, bool, Expression) {
	if src.RetType.GetType() != tgt.RetType.GetType() {
		return false, false, cond
	}
	sf, ok := cond.(*ScalarFunction)
	if !ok {
		// Cached plans can hide volatile calls such as RANDOM_BYTES(1) in
		// deferred constants. A copied predicate would evaluate them again.
		return false, !IsImmutableFunc(cond), cond
	}
	replaced := false
	var args []Expression
	if !sf.hasImmutableSignature() {
		return false, true, cond
	}
	if _, ok := inequalFunctions[sf.FuncName.L]; ok {
		return false, true, cond
	}
	if sf.FuncName.L == ast.Like || sf.FuncName.L == ast.Ilike {
		// LIKE and ILIKE preserve trailing spaces, unlike equality under PAD SPACE
		// collations: 'a ' = 'a', but 'a ' LIKE 'a_' is true and 'a' LIKE 'a_' is false.
		// String equality under binary and utf8mb4_0900_bin is byte-exact, so equal
		// values have the same pattern-matching result. Numeric types can also have
		// binary collation, but equal numbers need not have identical string forms.
		collation := src.RetType.GetCollate()
		if src.RetType.EvalType() != types.ETString || tgt.RetType.EvalType() != types.ETString ||
			collation != tgt.RetType.GetCollate() ||
			(collation != charset.CollationBin && collation != charset.CollationUTF8MB40900Bin) {
			return false, true, cond
		}
	}
	// See
	//	https://github.com/pingcap/tidb/issues/15782
	//  https://github.com/pingcap/tidb/issues/17817
	// The null sensitive function's result may rely on the original nullable information of the outer side column.
	// Its args cannot be replaced easily.
	// A more strict check is that after we replace the arg. We check the nullability of the new expression.
	// But we haven't maintained it yet, so don't replace the arg of the control function currently.
	if nullAware &&
		(sf.FuncName.L == ast.Ifnull ||
			sf.FuncName.L == ast.If ||
			sf.FuncName.L == ast.Case ||
			sf.FuncName.L == ast.NullEQ) {
		return false, true, cond
	}
	for idx, expr := range sf.GetArgs() {
		if src.EqualColumn(expr) {
			_, coll := cond.CharsetAndCollation()
			if tgt.GetType(ctx.GetEvalCtx()).GetCollate() != coll || !canSubstituteJoinKey(src, tgt, sf, idx) {
				continue
			}
			replaced = true
			if args == nil {
				args = make([]Expression, len(sf.GetArgs()))
				copy(args, sf.GetArgs())
			}
			args[idx] = tgt
		} else {
			subReplaced, isNonDeterministic, subExpr := tryToReplaceCond(ctx, src, tgt, expr, nullAware)
			if isNonDeterministic {
				return false, true, cond
			} else if subReplaced {
				replaced = true
				if args == nil {
					args = make([]Expression, len(sf.GetArgs()))
					copy(args, sf.GetArgs())
				}
				args[idx] = subExpr
			}
		}
	}
	if replaced {
		return true, false, NewFunctionInternal(ctx, sf.FuncName.L, sf.GetType(ctx.GetEvalCtx()), args...)
	}
	return false, false, cond
}

type propConstSolver struct {
	basePropConstSolver
	conditions []Expression
}

// propagateConstantEQ propagates expressions like 'column = constant' by substituting the constant for column, the
// procedure repeats multiple times. An example runs as following:
// a = d & b * 2 = c & c = d + 2 & b = 1 & a = 4, we pick eq cond b = 1 and a = 4
// d = 4 & 2 = c & c = d + 2 & b = 1 & a = 4, we propagate b = 1 and a = 4 and pick eq cond c = 2 and d = 4
// d = 4 & 2 = c & false & b = 1 & a = 4, we propagate c = 2 and d = 4, and do constant folding: c = d + 2 will be folded as false.
func (s *propConstSolver) propagateConstantEQ() {
	s.eqList = make([]*Constant, len(s.columns))
	visited := make([]bool, len(s.conditions))
	for i := 0; i < MaxPropagateColsCnt; i++ {
		mapper := s.pickNewEQConds(visited)
		if len(mapper) == 0 {
			return
		}
		cols := make([]*Column, 0, len(mapper))
		cons := make([]Expression, 0, len(mapper))
		for id, con := range mapper {
			cols = append(cols, s.columns[id])
			cons = append(cons, con)
		}
		for i, cond := range s.conditions {
			if !visited[i] {
				s.conditions[i] = ColumnSubstitute(s.ctx, cond, NewSchema(cols...), cons)
			}
		}
	}
}

// propagateColumnEQ propagates expressions like 'column A = column B' by adding extra filters
// 'expression(..., column B, ...)' propagated from 'expression(..., column A, ...)' as long as:
//
//  1. The expression is deterministic
//  2. The expression doesn't have any side effect
//
// e.g. For expression a = b and b = c and c = d and c < 1 , we can get extra a < 1 and b < 1 and d < 1.
// However, for a = b and a < rand(), we cannot propagate a < rand() to b < rand() because rand() is non-deterministic
//
// This propagation may bring redundancies that we need to resolve later, for example:
// for a = b and a < 3 and b < 3, we get new a < 3 and b < 3, which are redundant
// for a = b and a < 3 and 3 > b, we get new b < 3 and 3 > a, which are redundant
// for a = b and a < 3 and b < 4, we get new a < 4 and b < 3 but should expect a < 3 and b < 3
// for a = b and a in (3) and b in (4), we get b in (3) and a in (4) but should expect 'false'
//
// TODO: remove redundancies later
//
// We maintain a unionSet representing the equivalent for every two columns.
func (s *propConstSolver) propagateColumnEQ() {
	visited := make([]bool, len(s.conditions))
	s.unionSet = disjointset.NewIntSet(len(s.columns))
	for i := range s.conditions {
		if fun, ok := s.conditions[i].(*ScalarFunction); ok && fun.FuncName.L == ast.EQ {
			lCol, lOk := fun.GetArgs()[0].(*Column)
			rCol, rOk := fun.GetArgs()[1].(*Column)
			// TODO: Enable hybrid types in ConstantPropagate.
			if lOk && rOk && lCol.GetType(s.ctx.GetEvalCtx()).GetCollate() == rCol.GetType(s.ctx.GetEvalCtx()).GetCollate() && !lCol.GetType(s.ctx.GetEvalCtx()).Hybrid() && !rCol.GetType(s.ctx.GetEvalCtx()).Hybrid() {
				lID := s.getColID(lCol)
				rID := s.getColID(rCol)
				s.unionSet.Union(lID, rID)
				visited[i] = true
			}
		}
	}

	condsLen := len(s.conditions)
	for i, coli := range s.columns {
		for j := i + 1; j < len(s.columns); j++ {
			// unionSet doesn't have iterate(), we use a two layer loop to iterate col_i = col_j relation
			if s.unionSet.FindRoot(i) != s.unionSet.FindRoot(j) {
				continue
			}
			colj := s.columns[j]
			for k := 0; k < condsLen; k++ {
				if visited[k] {
					// cond_k has been used to retrieve equality relation
					continue
				}
				cond := s.conditions[k]
				replaced, _, newExpr := tryToReplaceCond(s.ctx, coli, colj, cond, false)
				if replaced {
					s.conditions = append(s.conditions, newExpr)
				}
				replaced, _, newExpr = tryToReplaceCond(s.ctx, colj, coli, cond, false)
				if replaced {
					s.conditions = append(s.conditions, newExpr)
				}
			}
		}
	}
}

func (s *propConstSolver) setConds2ConstFalse() {
	if MaybeOverOptimized4PlanCache(s.ctx, s.conditions) {
		s.ctx.SetSkipPlanCache("some parameters may be overwritten when constant propagation")
	}
	s.conditions = []Expression{&Constant{
		Value:   types.NewDatum(false),
		RetType: types.NewFieldType(mysql.TypeTiny),
	}}
}

// pickNewEQConds tries to pick new equal conds and puts them to retMapper.
func (s *propConstSolver) pickNewEQConds(visited []bool) (retMapper map[int]*Constant) {
	retMapper = make(map[int]*Constant)
	for i, cond := range s.conditions {
		if visited[i] {
			continue
		}
		col, con := validEqualCond(s.ctx.GetEvalCtx(), cond)
		// Then we check if this CNF item is a false constant. If so, we will set the whole condition to false.
		var ok bool
		if col == nil {
			con, ok = cond.(*Constant)
			if !ok {
				continue
			}
			visited[i] = true
			value, _, err := EvalBool(s.ctx.GetEvalCtx(), []Expression{con}, chunk.Row{})
			if err != nil {
				terror.Log(err)
				return nil
			}
			if !value {
				s.setConds2ConstFalse()
				return nil
			}
			continue
		}
		// TODO: Enable hybrid types in ConstantPropagate.
		if col.GetType(s.ctx.GetEvalCtx()).Hybrid() {
			continue
		}
		visited[i] = true
		updated, foreverFalse := s.tryToUpdateEQList(col, con)
		if foreverFalse {
			s.setConds2ConstFalse()
			return nil
		}
		if updated {
			retMapper[s.getColID(col)] = con
		}
	}
	return
}

func (s *propConstSolver) solve(conditions []Expression) []Expression {
	cols := make([]*Column, 0, len(conditions))
	for _, cond := range conditions {
		s.conditions = append(s.conditions, SplitCNFItems(cond)...)
		cols = append(cols, ExtractColumns(cond)...)
	}
	for _, col := range cols {
		s.insertCol(col)
	}
	if len(s.columns) > MaxPropagateColsCnt {
		logutil.BgLogger().Warn("too many columns in a single CNF",
			zap.Int("numCols", len(s.columns)),
			zap.Int("maxNumCols", MaxPropagateColsCnt),
		)
		return conditions
	}
	s.propagateConstantEQ()
	s.propagateColumnEQ()
	s.conditions = propagateConstantDNF(s.ctx, s.conditions)
	s.conditions = RemoveDupExprs(s.conditions)
	return s.conditions
}

// PropagateConstant propagate constant values of deterministic predicates in a condition.
// This is a constant propagation logic for expression list such as ['a=1', 'a=b']
func PropagateConstant(ctx exprctx.ExprContext, conditions []Expression) []Expression {
	return newPropConstSolver().PropagateConstant(exprctx.WithConstantPropagateCheck(ctx), conditions)
}

// PropagateConstantForJoin propagates constants for inner joins. When keepJoinKey is true, the join keys
// like `t1.col = t2.col` between schema1 and schema2 are kept in the result even if constant propagation
// could replace them, since they are crucial for join optimization like join reorder and index join
// selection. (#63314, #60076)
func PropagateConstantForJoin(ctx exprctx.ExprContext, keepJoinKey bool, schema1, schema2 *Schema,
	conditions []Expression) []Expression {
	if len(conditions) == 0 {
		return conditions
	}
	var joinKeys []Expression
	if keepJoinKey {
		joinKeys = cloneJoinKeys(conditions, schema1, schema2)
	}
	conditions = PropagateConstant(ctx, conditions)
	if len(joinKeys) == 0 {
		return conditions
	}
	if len(conditions) == 1 {
		if _, isConst := conditions[0].(*Constant); isConst {
			// The predicates collapsed to a single constant (for example an always-false condition),
			// so keep it alone to let the caller fold the join into a TableDual.
			return conditions
		}
	}
	return RemoveDupExprs(append(conditions, joinKeys...))
}

type propSpecialJoinConstSolver struct {
	basePropConstSolver
	joinConds   []Expression
	filterConds []Expression
	outerSchema *Schema
	innerSchema *Schema
	// nullSensitive indicates if this join's output distinguishes an empty inner side from a NULL
	// comparison (LeftOuterSemiJoin, AntiLeftOuterSemiJoin, AntiSemiJoin). When true, we cannot
	// derive `innerCol is not null` or propagate column equalities over nullable / InOperand keys.
	nullSensitive bool
}

func (s *propSpecialJoinConstSolver) setConds2ConstFalse(filterConds bool) {
	s.joinConds = []Expression{&Constant{
		Value:   types.NewDatum(false),
		RetType: types.NewFieldType(mysql.TypeTiny),
	}}
	if filterConds {
		s.filterConds = []Expression{&Constant{
			Value:   types.NewDatum(false),
			RetType: types.NewFieldType(mysql.TypeTiny),
		}}
	}
}

func (s *basePropConstSolver) dealWithPossibleHybridType(col *Column, con *Constant) (*Constant, bool) {
	if !col.GetType(s.ctx.GetEvalCtx()).Hybrid() {
		return con, true
	}
	if col.GetType(s.ctx.GetEvalCtx()).GetType() == mysql.TypeEnum {
		d, err := con.Eval(s.ctx.GetEvalCtx(), chunk.Row{})
		if err != nil {
			return nil, false
		}
		if MaybeOverOptimized4PlanCache(s.ctx, []Expression{con}) {
			s.ctx.SetSkipPlanCache("Skip plan cache since mutable constant is restored and propagated")
		}
		switch d.Kind() {
		case types.KindInt64:
			enum, err := types.ParseEnumValue(col.GetType(s.ctx.GetEvalCtx()).GetElems(), uint64(d.GetInt64()))
			if err != nil {
				logutil.BgLogger().Debug("Invalid Enum parsed during constant propagation")
				return nil, false
			}
			con = &Constant{
				Value:         types.NewMysqlEnumDatum(enum),
				RetType:       col.RetType.Clone(),
				collationInfo: col.collationInfo,
			}
		case types.KindString:
			enum, err := types.ParseEnumName(col.GetType(s.ctx.GetEvalCtx()).GetElems(), d.GetString(), d.Collation())
			if err != nil {
				logutil.BgLogger().Debug("Invalid Enum parsed during constant propagation")
				return nil, false
			}
			con = &Constant{
				Value:         types.NewMysqlEnumDatum(enum),
				RetType:       col.RetType.Clone(),
				collationInfo: col.collationInfo,
			}
		case types.KindMysqlEnum, types.KindMysqlSet:
			// It's already a hybrid type. Just use it.
		default:
			// We skip other cases first.
			return nil, false
		}
		return con, true
	}
	return nil, false
}

// pickEQCondsOnOuterCol picks constant equal expression from specified conditions.
func (s *propSpecialJoinConstSolver) pickEQCondsOnOuterCol(retMapper map[int]*Constant, visited []bool, filterConds bool) map[int]*Constant {
	var conds []Expression
	var condsOffset int
	if filterConds {
		conds = s.filterConds
	} else {
		conds = s.joinConds
		condsOffset = len(s.filterConds)
	}
	for i, cond := range conds {
		if visited[i+condsOffset] {
			continue
		}
		col, con := validEqualCond(s.ctx.GetEvalCtx(), cond)
		// Then we check if this CNF item is a false constant. If so, we will set the whole condition to false.
		var ok bool
		if col == nil {
			con, ok = cond.(*Constant)
			if !ok {
				continue
			}
			visited[i+condsOffset] = true
			value, _, err := EvalBool(s.ctx.GetEvalCtx(), []Expression{con}, chunk.Row{})
			if err != nil {
				terror.Log(err)
				return nil
			}
			if !value {
				s.setConds2ConstFalse(filterConds)
				return nil
			}
			continue
		}
		var valid bool
		con, valid = s.dealWithPossibleHybridType(col, con)
		if !valid {
			continue
		}
		// Only extract `outerCol = const` expressions.
		if !s.outerSchema.Contains(col) {
			continue
		}
		visited[i+condsOffset] = true
		updated, foreverFalse := s.tryToUpdateEQList(col, con)
		if foreverFalse {
			s.setConds2ConstFalse(filterConds)
			return nil
		}
		if updated {
			retMapper[s.getColID(col)] = con
		}
	}
	return retMapper
}

// pickNewEQConds picks constant equal expressions from join and filter conditions.
func (s *propSpecialJoinConstSolver) pickNewEQConds(visited []bool) map[int]*Constant {
	retMapper := make(map[int]*Constant)
	retMapper = s.pickEQCondsOnOuterCol(retMapper, visited, true)
	if retMapper == nil {
		// Filter is constant false or error occurred, enforce early termination.
		return nil
	}
	retMapper = s.pickEQCondsOnOuterCol(retMapper, visited, false)
	return retMapper
}

// propagateConstantEQ propagates expressions like `outerCol = const` by substituting `outerCol` in *JOIN* condition
// with `const`, the procedure repeats multiple times.
func (s *propSpecialJoinConstSolver) propagateConstantEQ() {
	s.eqList = make([]*Constant, len(s.columns))
	lenFilters := len(s.filterConds)
	visited := make([]bool, lenFilters+len(s.joinConds))
	for i := 0; i < MaxPropagateColsCnt; i++ {
		mapper := s.pickNewEQConds(visited)
		if len(mapper) == 0 {
			return
		}
		cols := make([]*Column, 0, len(mapper))
		cons := make([]Expression, 0, len(mapper))
		for id, con := range mapper {
			cols = append(cols, s.columns[id])
			cons = append(cons, con)
		}
		for i, cond := range s.joinConds {
			if !visited[i+lenFilters] {
				s.joinConds[i] = ColumnSubstitute(s.ctx, cond, NewSchema(cols...), cons)
			}
		}
	}
}

func (s *propSpecialJoinConstSolver) colsFromOuterAndInner(col1, col2 *Column) (*Column, *Column) {
	if s.outerSchema.Contains(col1) && s.innerSchema.Contains(col2) {
		return col1, col2
	}
	if s.outerSchema.Contains(col2) && s.innerSchema.Contains(col1) {
		return col2, col1
	}
	return nil, nil
}

// validColEqualCond checks if expression is column equal condition that we can use for constant
// propagation over outer join. We only use expression like `outerCol = innerCol`, for expressions like
// `outerCol1 = outerCol2` or `innerCol1 = innerCol2`, they do not help deriving new inner table conditions
// which can be pushed down to children plan nodes, so we do not pick them.
func (s *propSpecialJoinConstSolver) validColEqualCond(cond Expression) (*Column, *Column) {
	if fun, ok := cond.(*ScalarFunction); ok && fun.FuncName.L == ast.EQ {
		lCol, lOk := fun.GetArgs()[0].(*Column)
		rCol, rOk := fun.GetArgs()[1].(*Column)
		if lOk && rOk && lCol.GetType(s.ctx.GetEvalCtx()).GetCollate() == rCol.GetType(s.ctx.GetEvalCtx()).GetCollate() {
			return s.colsFromOuterAndInner(lCol, rCol)
		}
	}
	return nil, nil
}

// deriveConds given `outerCol = innerCol`, derive new expression for specified conditions.
func (s *propSpecialJoinConstSolver) deriveConds(outerCol, innerCol *Column, schema *Schema, fCondsOffset int, visited []bool, filterConds bool) []bool {
	var offset, condsLen int
	var conds []Expression
	if filterConds {
		conds = s.filterConds
		offset = fCondsOffset
		condsLen = len(s.filterConds)
	} else {
		conds = s.joinConds
		condsLen = fCondsOffset
	}
	for k := 0; k < condsLen; k++ {
		if visited[k+offset] {
			// condition has been used to retrieve equality relation or contains column beyond children schema.
			continue
		}
		cond := conds[k]
		if !ExprFromSchema(cond, schema) {
			visited[k+offset] = true
			continue
		}
		replaced, _, newExpr := tryToReplaceCond(s.ctx, outerCol, innerCol, cond, true)
		if replaced {
			s.joinConds = append(s.joinConds, newExpr)
		}
	}
	return visited
}

// propagateColumnEQ propagates expressions like 'outerCol = innerCol' by adding extra filters
// 'expression(..., innerCol, ...)' derived from 'expression(..., outerCol, ...)' as long as
// 'expression(..., outerCol, ...)' does not reference columns outside children schemas of join node.
// Derived new expressions must be appended into join condition, not filter condition.
func (s *propSpecialJoinConstSolver) propagateColumnEQ() {
	visited := make([]bool, 2*len(s.joinConds)+len(s.filterConds))
	s.unionSet = disjointset.NewIntSet(len(s.columns))
	var outerCol, innerCol *Column
	// Only consider column equal condition in joinConds.
	// If we have column equal in filter condition, the outer join should have been simplified already.
	for i := range s.joinConds {
		outerCol, innerCol = s.validColEqualCond(s.joinConds[i])
		if outerCol != nil {
			childCol := s.innerSchema.RetrieveColumn(innerCol)
			if s.nullSensitive {
				// For null-sensitive joins (LeftOuterSemiJoin, AntiLeftOuterSemiJoin, AntiSemiJoin),
				// deriving inner filters from outer predicates is unsafe when NULL can produce UNKNOWN:
				//   - nullable inner key: for `7 IN (3, NULL)`, pushing `inner = 7` drops NULL and turns NULL into 0;
				//   - nullable outer key: for `NULL IN (99)`, pushing `inner IS NULL` empties the inner side and turns NULL into 0.
				// Propagation is only safe when `outerCol = innerCol` is a plain equality (not a null-aware
				// InOperand) and both keys are NOT NULL, so `=` is strictly two-valued (TRUE or FALSE).
				// Check `outerSchema`/`innerSchema` instead of `outerCol`/`innerCol` directly, because a lower
				// outer join can null-extend a column while its Column ref in `joinConds` keeps NotNullFlag.
				outerInputCol := s.outerSchema.RetrieveColumn(outerCol)
				if IsEQCondFromIn(s.joinConds[i]) ||
					!mysql.HasNotNullFlag(outerInputCol.RetType.GetFlag()) ||
					!mysql.HasNotNullFlag(childCol.RetType.GetFlag()) {
					continue
				}
			}
			outerID := s.getColID(outerCol)
			innerID := s.getColID(innerCol)
			s.unionSet.Union(outerID, innerID)
			visited[i] = true
			// Generate `innerCol is not null` from `outerCol = innerCol`. Note that `outerCol is not null`
			// does not hold since we are in outer join.
			// Note: null-sensitive joins with a nullable inner column are already skipped above, because:
			// - For AntiLeftOuterSemiJoin, `select *, t1.a not in (select t2.b from t t2) from t t1`
			//   does not imply `t2.b is not null`.
			// - For LeftOuterSemiJoin, in `select *, t1.a in (select t2.b from t t2) from t t1`,
			//   rows with `t2.b is null` determine whether the join outputs 0 or null when no row satisfies `t2.b = t1.a`.
			if !mysql.HasNotNullFlag(childCol.RetType.GetFlag()) {
				notNullExpr := BuildNotNullExpr(s.ctx, childCol)
				s.joinConds = append(s.joinConds, notNullExpr)
			}
		}
	}
	lenJoinConds := len(s.joinConds)
	mergedSchema := MergeSchema(s.outerSchema, s.innerSchema)
	for i, coli := range s.columns {
		for j := i + 1; j < len(s.columns); j++ {
			// unionSet doesn't have iterate(), we use a two layer loop to iterate col_i = col_j relation.
			if s.unionSet.FindRoot(i) != s.unionSet.FindRoot(j) {
				continue
			}
			colj := s.columns[j]
			outerCol, innerCol = s.colsFromOuterAndInner(coli, colj)
			if outerCol == nil {
				continue
			}
			visited = s.deriveConds(outerCol, innerCol, mergedSchema, lenJoinConds, visited, false)
			visited = s.deriveConds(outerCol, innerCol, mergedSchema, lenJoinConds, visited, true)
		}
	}
}

func (s *propSpecialJoinConstSolver) solve(keepJoinKey bool, joinConds, filterConds []Expression) ([]Expression, []Expression) {
	var joinKeys []Expression
	if keepJoinKey {
		// keep join keys in the results since they are crucial for join optimization like join reorder
		// and index join selection. (#63314, #60076)
		joinKeys = cloneJoinKeys(joinConds, s.outerSchema, s.innerSchema)
	}
	cols := make([]*Column, 0, len(joinConds)+len(filterConds))
	for _, cond := range joinConds {
		s.joinConds = append(s.joinConds, SplitCNFItems(cond)...)
		cols = append(cols, ExtractColumns(cond)...)
	}
	for _, cond := range filterConds {
		s.filterConds = append(s.filterConds, SplitCNFItems(cond)...)
		cols = append(cols, ExtractColumns(cond)...)
	}
	for _, col := range cols {
		s.insertCol(col)
	}
	if len(s.columns) > MaxPropagateColsCnt {
		logutil.BgLogger().Warn("too many columns",
			zap.Int("numCols", len(s.columns)),
			zap.Int("maxNumCols", MaxPropagateColsCnt),
		)
		return joinConds, filterConds
	}
	s.propagateConstantEQ()
	s.propagateColumnEQ()
	s.joinConds = propagateConstantDNF(s.ctx, s.joinConds)
	if len(joinKeys) > 0 {
		s.joinConds = RemoveDupExprs(append(s.joinConds, joinKeys...))
	}
	s.filterConds = propagateConstantDNF(s.ctx, s.filterConds)
	return s.joinConds, s.filterConds
}

// propagateConstantDNF find DNF item from CNF, and propagate constant inside DNF.
func propagateConstantDNF(ctx exprctx.ExprContext, conds []Expression) []Expression {
	for i, cond := range conds {
		if dnf, ok := cond.(*ScalarFunction); ok && dnf.FuncName.L == ast.LogicOr {
			dnfItems := SplitDNFItems(cond)
			for j, item := range dnfItems {
				dnfItems[j] = ComposeCNFCondition(ctx, PropagateConstant(ctx, []Expression{item})...)
			}
			conds[i] = ComposeDNFCondition(ctx, dnfItems...)
		}
	}
	return conds
}

// PropConstOverSpecialJoin propagate constant equal and column equal conditions over outer join or anti semi join.
// First step is to extract `outerCol = const` from join conditions and filter conditions,
// and substitute `outerCol` in join conditions with `const`;
// Second step is to extract `outerCol = innerCol` from join conditions, and derive new join
// conditions based on this column equal condition and `outerCol` related
// expressions in join conditions and filter conditions;
func PropConstOverSpecialJoin(ctx exprctx.ExprContext, joinConds, filterConds []Expression,
	outerSchema, innerSchema *Schema, keepJoinKey, nullSensitive bool) ([]Expression, []Expression) {
	solver := &propSpecialJoinConstSolver{
		outerSchema:   outerSchema,
		innerSchema:   innerSchema,
		nullSensitive: nullSensitive,
	}
	solver.colMapper = make(map[int64]int)
	solver.ctx = exprctx.WithConstantPropagateCheck(ctx)
	return solver.solve(keepJoinKey, joinConds, filterConds)
}

// cloneJoinKeys clones all join keys like `t1.col = t2.col` in these expressions.
// schema1 and schema2 are used to identify join keys.
func cloneJoinKeys(exprs []Expression, schema1, schema2 *Schema) (joinKeys []Expression) {
	if schema1 == nil || schema2 == nil {
		return nil
	}
	for _, expr := range exprs {
		if isJoinKey(expr, schema1, schema2) {
			joinKeys = append(joinKeys, expr.Clone())
		}
	}
	return
}

// isJoinKey returns true if this expression could be a join key like `t1.col = t2.col`.
func isJoinKey(expr Expression, schema1, schema2 *Schema) bool {
	binop, ok := expr.(*ScalarFunction)
	if !ok || binop.FuncName.L != ast.EQ {
		return false
	}
	col1, lOK := binop.GetArgs()[0].(*Column)
	col2, rOK := binop.GetArgs()[1].(*Column)
	if !lOK || !rOK {
		return false
	}
	// from different tables
	return (schema1.Contains(col1) && schema2.Contains(col2)) ||
		(schema1.Contains(col2) && schema2.Contains(col1))
}

// PropagateConstantSolver is a constant propagate solver.
type PropagateConstantSolver interface {
	PropagateConstant(ctx exprctx.ExprContext, conditions []Expression) []Expression
}

// newPropConstSolver returns a PropagateConstantSolver.
func newPropConstSolver() PropagateConstantSolver {
	solver := &propConstSolver{}
	solver.colMapper = make(map[int64]int)
	return solver
}

// PropagateConstant propagate constant values of deterministic predicates in a condition.
func (s *propConstSolver) PropagateConstant(ctx exprctx.ExprContext, conditions []Expression) []Expression {
	s.ctx = ctx
	return s.solve(conditions)
}

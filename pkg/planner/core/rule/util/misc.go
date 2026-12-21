// Copyright 2024 PingCAP, Inc.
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

package util

import (
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/intset"
	"github.com/pingcap/tidb/pkg/util/zeropool"
)

// ResolveExprAndReplace replaces column fields in an expression by child logical-plan columns.
// Callers must use the returned expression because shared scalar-function trees are rewritten
// with copy-on-write instead of being mutated in place.
func ResolveExprAndReplace(origin expression.Expression, replace map[string]*expression.Column) expression.Expression {
	switch expr := origin.(type) {
	case *expression.Column:
		return ResolveColumnAndReplace(expr, replace)
	case *expression.CorrelatedColumn:
		newCol, changed := resolveColumnAndReplace(&expr.Column, replace)
		if !changed {
			return expr
		}
		newExpr := expr.Clone().(*expression.CorrelatedColumn)
		newExpr.Data = expr.Data
		newExpr.Column = *newCol
		return newExpr
	case *expression.ScalarFunction:
		var cloned *expression.ScalarFunction
		// Planner expressions may already be hashed or shared across operators.
		// Rewrite scalar-function args with copy-on-write so column replacement
		// does not mutate an existing expression tree in place.
		for i, arg := range expr.GetArgs() {
			newArg := ResolveExprAndReplace(arg, replace)
			if newArg == arg {
				continue
			}
			if cloned == nil {
				cloned = expr.Clone().(*expression.ScalarFunction)
			}
			cloned.GetArgs()[i] = newArg
		}
		if cloned != nil {
			return cloned
		}
		return expr
	}
	return origin
}

// ResolveColumnAndReplace replaces columns fields of expressions by children logical plans.
func ResolveColumnAndReplace(origin *expression.Column, replace map[string]*expression.Column) *expression.Column {
	newCol, _ := resolveColumnAndReplace(origin, replace)
	return newCol
}

func resolveColumnAndReplace(origin *expression.Column, replace map[string]*expression.Column) (*expression.Column, bool) {
	dst := replace[string(origin.HashCode())]
	if dst != nil {
		// To avoid origin column is shared by multiple operators,
		// need to clone it before modification.
		newCol := dst.Clone().(*expression.Column)
		newCol.RetType, newCol.InOperand = origin.RetType, origin.InOperand
		return newCol, true
	}
	return origin, false
}

// ReplaceColumnOfExpr replaces columns in an expression by another LogicalProjection.
// Callers must use the returned expression because shared scalar-function trees are rewritten
// with copy-on-write instead of being mutated in place.
func ReplaceColumnOfExpr(expr expression.Expression, exprs []expression.Expression, schema *expression.Schema) expression.Expression {
	switch v := expr.(type) {
	case *expression.Column:
		idx := schema.ColumnIndex(v)
		if idx != -1 && idx < len(exprs) {
			return exprs[idx]
		}
	case *expression.ScalarFunction:
		var cloned *expression.ScalarFunction
		// Projection elimination may rewrite expressions that are still shared or
		// already hashed, so keep the same copy-on-write rule as ResolveExprAndReplace.
		for i, arg := range v.GetArgs() {
			newArg := ReplaceColumnOfExpr(arg, exprs, schema)
			if newArg == arg {
				continue
			}
			if cloned == nil {
				cloned = v.Clone().(*expression.ScalarFunction)
			}
			cloned.GetArgs()[i] = newArg
		}
		if cloned != nil {
			return cloned
		}
	}
	return expr
}

// IsColsAllFromOuterTable check whether the cols all from outer plan
func IsColsAllFromOuterTable(cols []*expression.Column, outerUniqueIDs *intset.FastIntSet) bool {
	// There are two cases "return false" here:
	// 1. If cols represents aggCols, then "len(cols) == 0" means not all aggregate functions are duplicate agnostic before.
	// 2. If cols represents parentCols, then "len(cols) == 0" means no parent logical plan of this join plan.
	if len(cols) == 0 {
		return false
	}
	for _, col := range cols {
		if !outerUniqueIDs.Has(int(col.UniqueID)) {
			return false
		}
	}
	return true
}

// IsColFromInnerTable check whether a column exists in the inner plan
func IsColFromInnerTable(cols []*expression.Column, innerUniqueIDs *intset.FastIntSet) bool {
	return slices.ContainsFunc(cols, func(col *expression.Column) bool {
		return innerUniqueIDs.Has(int(col.UniqueID))
	})
}

// CheckMaxOneRowCond check if a condition is the form of (uniqueKey = constant) or (uniqueKey =
// Correlated column), it returns at most one row.
func CheckMaxOneRowCond(eqColIDs map[int64]struct{}, childSchema *expression.Schema) bool {
	if len(eqColIDs) == 0 {
		return false
	}
	// We check `UniqueKeys` as well since the condition is `col = con | corr`, not `col <=> con | corr`.
	keys := make([]expression.KeyInfo, 0, len(childSchema.PKOrUK)+len(childSchema.NullableUK))
	keys = append(keys, childSchema.PKOrUK...)
	keys = append(keys, childSchema.NullableUK...)
	var maxOneRow bool
	for _, cols := range keys {
		maxOneRow = true
		for _, c := range cols {
			if _, ok := eqColIDs[c.UniqueID]; !ok {
				maxOneRow = false
				break
			}
		}
		if maxOneRow {
			return true
		}
	}
	return false
}

// AppendKeysWithoutConstCols returns keys extended with each key of reducible
// without the columns that conds fix to a constant. Among the rows that pass
// conds such a column has a single value, so the remaining columns of the key
// are unique on their own. For example, with the primary key (a, b, c) and the
// conditions a = 1 and b = 2, c alone is a key.
// A key whose columns are all fixed is left alone: it means at most one row,
// which CheckMaxOneRowCond reports.
//
// reducible must only hold keys of indexes without prefix columns. An index
// such as (a, s(1)) allows two rows whose s values are equal under the
// collation but differ in the indexed prefix, so neither `a = 1` makes s
// unique nor `s = 'x'` makes a unique.
func AppendKeysWithoutConstCols(keys, reducible []expression.KeyInfo, conds []expression.Expression) []expression.KeyInfo {
	if len(reducible) == 0 {
		return keys
	}
	var constCols map[int64]struct{}
	for _, cond := range conds {
		if col := columnFixedToConst(cond); col != nil {
			if constCols == nil {
				constCols = make(map[int64]struct{}, len(conds))
			}
			constCols[col.UniqueID] = struct{}{}
		}
	}
	if len(constCols) == 0 {
		return keys
	}
	for _, key := range reducible {
		var reduced expression.KeyInfo
		for i, col := range key {
			if _, ok := constCols[col.UniqueID]; !ok {
				if reduced != nil {
					reduced = append(reduced, col)
				}
				continue
			}
			if reduced == nil {
				reduced = make(expression.KeyInfo, i, len(key)-1)
				copy(reduced, key[:i])
			}
		}
		if len(reduced) == 0 || slices.ContainsFunc(keys, func(k expression.KeyInfo) bool { return sameKeyColumns(k, reduced) }) {
			continue
		}
		keys = append(keys, reduced)
	}
	return keys
}

func sameKeyColumns(a, b expression.KeyInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].UniqueID != b[i].UniqueID {
			return false
		}
	}
	return true
}

// columnFixedToConst returns the column of a condition `column = constant` when
// every row that passes the condition has the same value of the column, as an
// index on the column sees it. That requires the comparison to use the column's
// own type and collation: a string column compared as a number, or under
// another collation, can match several distinct stored values.
func columnFixedToConst(cond expression.Expression) *expression.Column {
	sf, ok := cond.(*expression.ScalarFunction)
	if !ok || sf.FuncName.L != ast.EQ {
		return nil
	}
	args := sf.GetArgs()
	col, isCol := args[0].(*expression.Column)
	con, isCon := args[1].(*expression.Constant)
	if !isCol || !isCon {
		col, isCol = args[1].(*expression.Column)
		con, isCon = args[0].(*expression.Constant)
		if !isCol || !isCon {
			return nil
		}
	}
	// A deferred constant, such as a non-deterministic function kept for the
	// plan cache, is evaluated again for each row and fixes nothing.
	if con.DeferredExpr != nil {
		return nil
	}
	colType, conType := col.RetType, con.RetType
	if colType == nil || conType == nil {
		return nil
	}
	switch colType.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		if conType.EvalType() != types.ETInt {
			return nil
		}
	case mysql.TypeNewDecimal:
		if et := conType.EvalType(); et != types.ETInt && et != types.ETDecimal {
			return nil
		}
	// A TIMESTAMP column is left out: it is compared in the session time zone,
	// where two stored instants can show the same local time (the repeated hour
	// at the end of daylight saving time) and so both equal one constant.
	case mysql.TypeDate, mysql.TypeDatetime:
		if conType.EvalType() != types.ETDatetime {
			return nil
		}
	case mysql.TypeDuration:
		if conType.EvalType() != types.ETDuration {
			return nil
		}
	case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeString,
		mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		if conType.EvalType() != types.ETString {
			return nil
		}
		if _, collation := sf.CharsetAndCollation(); !collate.CompatibleCollate(colType.GetCollate(), collation) {
			return nil
		}
	default:
		return nil
	}
	return col
}

// CheckIndexCanBeKey checks whether an Index can be a Key in schema.
func CheckIndexCanBeKey(idx *model.IndexInfo, columns []*model.ColumnInfo, schema *expression.Schema) (uniqueKey, newKey expression.KeyInfo) {
	// A partial unique index only guarantees uniqueness among the rows that satisfy its condition,
	// so it cannot be used as an unconditional key of the relation.
	if !idx.Unique || idx.HasCondition() {
		return nil, nil
	}
	newKeyOK := true
	uniqueKeyOK := true
	for _, idxCol := range idx.Columns {
		// The columns of this index should all occur in column schema.
		// Since null value could be duplicate in unique key. So we check NotNull flag of every column.
		findUniqueKey := false
		for i, col := range columns {
			if idxCol.Name.L == col.Name.L {
				uniqueKey = append(uniqueKey, schema.Columns[i])
				findUniqueKey = true
				if newKeyOK {
					if !mysql.HasNotNullFlag(col.GetFlag()) {
						newKeyOK = false
						break
					}
					newKey = append(newKey, schema.Columns[i])
					break
				}
			}
		}
		if !findUniqueKey {
			newKeyOK = false
			uniqueKeyOK = false
			break
		}
	}
	if newKeyOK {
		return nil, newKey
	} else if uniqueKeyOK {
		return uniqueKey, nil
	}

	return nil, nil
}

// SetPredicatePushDownFlag is a hook for other packages to set rule flag.
var SetPredicatePushDownFlag func(uint64) uint64

// ApplyPredicateSimplificationForJoin is a hook for other packages to simplify the expression.
var ApplyPredicateSimplificationForJoin func(sctx base.PlanContext, predicates []expression.Expression,
	schema1, schema2 *expression.Schema,
	propagateConstant bool, filter expression.VaildConstantPropagationExpressionFuncType) []expression.Expression

// ApplyPredicateSimplification is a hook for other packages to simplify the expression.
var ApplyPredicateSimplification func(sctx base.PlanContext, predicates []expression.Expression,
	propagateConstant bool, filter expression.VaildConstantPropagationExpressionFuncType) []expression.Expression

var childSchemaSlicePool = zeropool.New[[]*expression.Schema](func() []*expression.Schema {
	return make([]*expression.Schema, 0, 4)
})

// BuildKeyInfoPortal recursively calls base.LogicalPlan's BuildKeyInfo method.
func BuildKeyInfoPortal(lp base.LogicalPlan) {
	for _, child := range lp.Children() {
		BuildKeyInfoPortal(child)
	}
	childSchema := childSchemaSlicePool.Get()
	childSchema = slices.Grow(childSchema, len(lp.Children()))
	defer func() {
		childSchemaSlicePool.Put(childSchema[:0])
	}()
	for _, child := range lp.Children() {
		childSchema = append(childSchema, child.Schema())
	}
	lp.BuildKeyInfo(lp.Schema(), childSchema)
}

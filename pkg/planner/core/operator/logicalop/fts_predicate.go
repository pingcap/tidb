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

package logicalop

import (
	"math"
	"time"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// rebuildCoveredPredicate rebuilds a predicate that the index can fully evaluate
// and records the binding for each FTS leaf. It never mutates expr.
func (bindings ftsIndexBindings) rebuildCoveredPredicate(
	ctx expression.BuildContext,
	expr expression.Expression,
	table *model.TableInfo,
	index *model.IndexInfo,
) (expression.Expression, bool) {
	if ctx == nil || table == nil || index == nil || !index.IsPublic() || index.FullTextInfo == nil {
		return nil, false
	}
	rebuilt, exact, _ := bindings.rebuildFTSPredicate(ctx, expr, table, index, false)
	return rebuilt, exact
}

// rebuildFTSFilter classifies an optional SQL predicate in one pass. A
// predicate containing a search must go through the required binding instead.
func (bindings ftsIndexBindings) rebuildFTSFilter(
	ctx expression.BuildContext,
	expr expression.Expression,
	table *model.TableInfo,
	index *model.IndexInfo,
) (expression.Expression, ftsConditionKind) {
	if expression.ContainsFullTextSearchFn(expr) {
		return nil, ftsResidual
	}
	rebuilt, exact, _ := bindings.rebuildFTSPredicate(ctx, expr, table, index, true)
	if rebuilt == nil {
		return nil, ftsResidual
	}
	if exact {
		return rebuilt, ftsExactFilter
	}
	return rebuilt, ftsPrefilter
}

// rebuildFTSPredicate returns the index expression and whether it is exact.
// A nil expression means no safe lookup. Partial rewrites are allowed only
// for filters that can still be evaluated in SQL.
func (bindings ftsIndexBindings) rebuildFTSPredicate(
	ctx expression.BuildContext,
	expr expression.Expression,
	table *model.TableInfo,
	index *model.IndexInfo,
	allowPrefilter bool,
) (rebuilt expression.Expression, exact bool, err error) {
	e, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return nil, false, nil
	}
	switch e.FuncName.L {
	case ast.LogicAnd, ast.LogicOr:
		// An AND can use any necessary conjunct. An OR needs a necessary
		// condition for every disjunct or it could discard matching rows.
		children := make([]expression.Expression, 0, len(e.GetArgs()))
		exact = true
		for _, child := range e.GetArgs() {
			lookup, childExact, err := bindings.rebuildFTSPredicate(ctx, child, table, index, allowPrefilter)
			if err != nil {
				return nil, false, err
			}
			exact = exact && childExact
			if lookup == nil {
				if !allowPrefilter || e.FuncName.L == ast.LogicOr {
					return nil, false, nil
				}
				continue
			}
			children = append(children, lookup)
		}
		if len(children) == 0 {
			return nil, false, nil
		}
		if len(children) == 1 {
			return children[0], exact, nil
		}
		rebuilt, ok := rebuildFTSScalarFunction(ctx, e, children...)
		return rebuilt, ok && exact, nil
	case ast.IsTruthWithNull:
		return bindings.rebuildFTSPredicate(ctx, e.GetArgs()[0], table, index, allowPrefilter)
	case ast.UnaryNot:
		// Negating a necessary condition can turn a superset into a subset.
		child, ok, err := bindings.rebuildFTSPredicate(ctx, e.GetArgs()[0], table, index, false)
		if !ok {
			return nil, false, err
		}
		rebuilt, ok := rebuildFTSScalarFunction(ctx, e, child)
		return rebuilt, ok, nil
	case ast.EQ:
		column, constant, ok := extractFTSColumnConstant(e.GetArgs()[0], e.GetArgs()[1])
		if !ok {
			return nil, false, nil
		}
		_, comparisonCollation := e.CharsetAndCollation()
		rebuilt, ok := bindings.rebuildFTSExactComparison(ctx, e.RetType, column, constant, comparisonCollation, table, index)
		return rebuilt, ok, nil
	case ast.Like, ast.Ilike:
		rebuilt, exact := bindings.rebuildFTSLike(ctx, e, table, index, allowPrefilter)
		return rebuilt, exact, nil
	case ast.In:
		args := e.GetArgs()
		column, ok := args[0].(*expression.Column)
		if !ok {
			return nil, false, nil
		}
		equalities := make([]expression.Expression, 0, len(args)-1)
		_, comparisonCollation := e.CharsetAndCollation()
		for _, arg := range args[1:] {
			constant, ok := arg.(*expression.Constant)
			if !ok {
				return nil, false, nil
			}
			equality, ok := bindings.rebuildFTSExactComparison(ctx, e.RetType, column, constant, comparisonCollation, table, index)
			if !ok {
				return nil, false, nil
			}
			equalities = append(equalities, equality)
		}
		return expression.ComposeDNFCondition(ctx, equalities...), true, nil
	case ast.FTSMatchWord:
		rebuilt, err := bindings.bindFTSMatchWord(e, table, index)
		return rebuilt, err == nil, err
	default:
		return nil, false, nil
	}
}

func rebuildFTSScalarFunction(
	ctx expression.BuildContext,
	original *expression.ScalarFunction,
	args ...expression.Expression,
) (expression.Expression, bool) {
	if original.RetType == nil {
		return nil, false
	}
	rebuilt := expression.NewFunctionInternal(ctx, original.FuncName.L, original.RetType.Clone(), args...)
	if rebuilt == nil {
		return nil, false
	}
	return rebuilt, true
}

func extractFTSColumnConstant(lhs, rhs expression.Expression) (*expression.Column, *expression.Constant, bool) {
	if column, ok := lhs.(*expression.Column); ok {
		constant, ok := rhs.(*expression.Constant)
		return column, constant, ok
	}
	column, ok := rhs.(*expression.Column)
	if !ok {
		return nil, nil, false
	}
	constant, ok := lhs.(*expression.Constant)
	return column, constant, ok
}

func (bindings ftsIndexBindings) rebuildFTSExactComparison(
	ctx expression.BuildContext,
	retType *types.FieldType,
	column *expression.Column,
	constant *expression.Constant,
	comparisonCollation string,
	table *model.TableInfo,
	index *model.IndexInfo,
) (expression.Expression, bool) {
	field, ok := findFTSIndexField(table, index, column.ID, ast.FullTextParserTypeExactV1)
	if !ok || retType == nil {
		return nil, false
	}
	constant, ok = materializeFTSConstant(constant)
	if !ok || !isStaticNonNullFTSConstant(constant) {
		return nil, false
	}
	queryValue, ok := ftsExactQueryValue(ctx, column, constant, comparisonCollation)
	if !ok {
		return nil, false
	}
	queryText, err := constant.Value.ToString()
	if err != nil {
		return nil, false
	}
	return bindings.rebuildFTSIndexMatch(ctx, column, queryText, queryValue, field)
}

// materializeFTSConstant freezes a parameter marker at the value already
// assigned for the current execution. FTS plans are not cached, so the planner
// rebuilds this expression after prepared parameters have been populated. Keep
// Value instead of evaluating the marker again because expression construction
// may already have refined it to the comparison or function argument type.
func materializeFTSConstant(constant *expression.Constant) (*expression.Constant, bool) {
	if constant == nil || constant.RetType == nil || constant.DeferredExpr != nil || constant.Value.IsNull() {
		return nil, false
	}
	if constant.ParamMarker == nil {
		return constant, true
	}
	materialized := *constant
	materialized.ParamMarker = nil
	return &materialized, true
}

func ftsExactQueryValue(
	ctx expression.BuildContext,
	column *expression.Column,
	constant *expression.Constant,
	comparisonCollation string,
) (any, bool) {
	if ctx == nil || column == nil || column.RetType == nil ||
		!isStaticNonNullFTSConstant(constant) || constant.RetType == nil {
		return nil, false
	}

	targetType := column.RetType
	targetTp := targetType.GetType()
	if targetTp == mysql.TypeEnum {
		return ftsEnumExactQueryValue(targetType, constant, comparisonCollation)
	}

	if types.IsString(targetTp) {
		if !types.IsNonBinaryStr(targetType) || !types.IsStringKind(constant.Value.Kind()) {
			return nil, false
		}
		// EXACT indexes raw text. Even a prefilter could lose rows if SQL
		// equality ignores case, accents, or trailing spaces.
		if collate.NewCollationEnabled() && (!collate.IsBinCollation(comparisonCollation) || collate.IsPadSpaceCollation(comparisonCollation)) {
			return nil, false
		}
	}
	if targetTp == mysql.TypeBit {
		// SQL comparison coerces BIT/string operands numerically, whereas direct
		// conversion to BIT treats string bytes as a binary literal.
		switch constant.Value.Kind() {
		case types.KindInt64, types.KindUint64, types.KindBinaryLiteral, types.KindMysqlBit:
		default:
			return nil, false
		}
	}

	conversionType := targetType
	if targetTp == mysql.TypeNewDate {
		conversionType = targetType.Clone()
		conversionType.SetType(mysql.TypeDate)
	}
	location := ctx.GetEvalCtx().Location()
	typeCtx := types.StrictContext.WithLocation(location)
	converted, err := constant.Value.ConvertTo(typeCtx, conversionType)
	if err != nil {
		return nil, false
	}
	// An EXACT lookup must preserve the comparison value, including when a
	// conversion succeeds with rounding.
	cmp, err := converted.Compare(typeCtx, &constant.Value, collate.GetBinaryCollator())
	if err != nil || cmp != 0 {
		return nil, false
	}
	return ftsExactQueryStorageValue(location, targetType, converted)
}

func ftsExactQueryStorageValue(
	location *time.Location,
	targetType *types.FieldType,
	value types.Datum,
) (any, bool) {
	targetTp := targetType.GetType()
	switch targetTp {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		if mysql.HasUnsignedFlag(targetType.GetFlag()) {
			return value.GetUint64(), true
		}
		return value.GetInt64(), true
	case mysql.TypeBit:
		queryValue, err := value.GetBinaryLiteral().ToInt(types.StrictContext.WithLocation(location))
		return queryValue, err == nil
	case mysql.TypeYear:
		queryValue := value.GetInt64()
		if queryValue < 0 {
			return nil, false
		}
		return uint64(queryValue), true
	case mysql.TypeFloat, mysql.TypeDouble:
		queryValue := value.GetFloat64()
		if math.IsNaN(queryValue) || math.IsInf(queryValue, 0) {
			return nil, false
		}
		return queryValue, true
	case mysql.TypeDate, mysql.TypeNewDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		queryValue := value.GetMysqlTime()
		if targetTp == mysql.TypeTimestamp && location != time.UTC {
			if err := queryValue.ConvertTimeZone(location, time.UTC); err != nil {
				return nil, false
			}
		}
		packed, err := queryValue.ToPackedUint()
		return packed, err == nil
	case mysql.TypeDuration:
		return int64(value.GetMysqlDuration().Duration), true
	case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeString,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeBlob, mysql.TypeLongBlob:
		return value.GetString(), true
	default:
		return nil, false
	}
}

// ftsEnumExactQueryValue encodes an ENUM predicate as its storage ordinal.
// TiDB compares ENUM with strings by label, but switches ENUM to its numeric
// ordinal when the comparison expression marks it with EnumSetAsIntFlag.
func ftsEnumExactQueryValue(
	targetType *types.FieldType,
	constant *expression.Constant,
	comparisonCollation string,
) (any, bool) {
	if targetType == nil || constant == nil {
		return nil, false
	}

	if targetType.EvalType() == types.ETInt {
		var ordinal uint64
		switch constant.Value.Kind() {
		case types.KindInt64:
			value := constant.Value.GetInt64()
			if value < 0 {
				return nil, false
			}
			ordinal = uint64(value)
		case types.KindUint64:
			ordinal = constant.Value.GetUint64()
		case types.KindMysqlEnum:
			ordinal = constant.Value.GetMysqlEnum().Value
		default:
			return nil, false
		}
		if ordinal > uint64(len(targetType.GetElems())) {
			return nil, false
		}
		return ordinal, true
	}
	if targetType.EvalType() != types.ETString {
		return nil, false
	}

	var label string
	switch constant.Value.Kind() {
	case types.KindString, types.KindBytes:
		label = constant.Value.GetString()
	case types.KindMysqlEnum:
		label = constant.Value.GetMysqlEnum().Name
	default:
		return nil, false
	}

	if comparisonCollation == "" {
		comparisonCollation = targetType.GetCollate()
	}
	collator := collate.GetCollator(comparisonCollation)
	matchedOrdinal := uint64(0)
	matchCount := 0
	// ENUM's invalid/zero value has an empty string label and is physically
	// stored as ordinal 0, so it participates in string comparison as well.
	if collator.Compare("", label) == 0 {
		matchCount++
	}
	for i, elem := range targetType.GetElems() {
		if collator.Compare(elem, label) == 0 {
			matchedOrdinal = uint64(i) + 1
			matchCount++
		}
	}
	if matchCount != 1 {
		return nil, false
	}
	return matchedOrdinal, true
}

func (bindings ftsIndexBindings) rebuildFTSIndexMatch(
	ctx expression.BuildContext,
	column *expression.Column,
	queryText string,
	queryValue any,
	field ast.FullTextIndexFieldInfo,
) (expression.Expression, bool) {
	if column == nil {
		return nil, false
	}
	matchColumn := column.Clone().(*expression.Column)
	if matchColumn.RetType.EvalType() != types.ETString {
		matchColumn.RetType = types.NewFieldType(mysql.TypeVarchar)
	}
	parserArg, err := expression.NewFTSParserArg(nil)
	if err != nil {
		return nil, false
	}
	rebuilt := expression.NewFunctionInternal(
		ctx,
		ast.FTSMatchWord,
		types.NewFieldType(mysql.TypeDouble),
		expression.NewStrConst(queryText),
		matchColumn, parserArg,
	)
	scalar, ok := rebuilt.(*expression.ScalarFunction)
	if !ok {
		return nil, false
	}
	// A generated predicate can have the same field and text as an explicit
	// FTS_MATCH_WORD. Only the explicit match can supply a score.
	bindings[scalar] = &expression.QueryClause{
		Version:   expression.FTSQueryClauseVersion,
		ScoreMode: expression.FtsScoreModeFilter,
		Fields:    []expression.QueryField{{ColID: column.ID, IndexField: string(field.IndexFieldOption.AnalyzerType)}},
		Query:     queryValue,
	}
	return scalar, true
}

func isStaticNonNullFTSConstant(constant *expression.Constant) bool {
	return constant != nil && constant.DeferredExpr == nil && constant.ParamMarker == nil && !constant.Value.IsNull()
}

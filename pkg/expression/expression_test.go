// Copyright 2017 PingCAP, Inc.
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
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestSharedExpressionRewrite(t *testing.T) {
	ctx := createContext(t)
	shared := make(SharedExpressions)
	protected := shared.WithContext(ctx)
	require.False(t, ctx.MayHaveSharedExpressions())
	require.False(t, exprstatic.NewEvalContext().MayHaveSharedExpressions())
	require.True(t, protected.GetEvalCtx().MayHaveSharedExpressions())
	checkCopy := func(t *testing.T, original, rewritten *ScalarFunction) {
		t.Helper()
		require.NotSame(t, original, rewritten)
		require.NotSame(t, original.RetType, rewritten.RetType)
		require.Same(t, original.RetType, original.Function.getRetTp())
		require.Same(t, rewritten.RetType, rewritten.Function.getRetTp())
		require.Equal(t, original.IsExplicitCharset(), rewritten.IsExplicitCharset())
	}

	t.Run("unchanged folding keeps shared nodes", func(t *testing.T) {
		col := newColumn(1)
		plus, err := NewFunctionBase(ctx, ast.Plus, col.RetType, col, NewOne())
		require.NoError(t, err)
		caseWhen, err := NewFunctionBase(ctx, ast.Case, col.RetType, col, NewOne(), NewZero())
		require.NoError(t, err)
		ifNull, err := NewFunctionBase(ctx, ast.Ifnull, col.RetType, col, NewOne())
		require.NoError(t, err)
		for _, expr := range []Expression{col, NewOne(), plus, caseWhen, ifNull} {
			shared.Mark(expr)
			require.Same(t, expr, FoldConstant(protected, expr), "%T", expr)
		}
		// FIELD is excluded from null-rejection folding on master.
		field, err := NewFunctionBase(ctx, ast.Field, col.RetType, col, NewNull())
		require.NoError(t, err)
		shared.Mark(field)
		nullRejectCtx := shared.WithContext(exprctx.WithNullRejectCheck(ctx.GetExprCtx()))
		require.Same(t, field, FoldConstant(nullRejectCtx, field))
	})
	t.Run("folded IFNULL preserves shared input collation", func(t *testing.T) {
		unused, second := NewStrConst("unused"), NewStrConst("value")
		unused.RetType.SetCollate("utf8mb4_bin")
		second.RetType.SetCollate("utf8mb4_general_ci")
		// Keep IF unfolded so IFNULL initially infers its collation from both arguments.
		first, err := NewFunctionBase(ctx, ast.If, unused.RetType, NewOne(), NewNull(), unused)
		require.NoError(t, err)
		parent, err := NewFunctionBase(ctx, ast.Ifnull, second.RetType, first, second)
		require.NoError(t, err)
		originalType := parent.GetType(ctx).Clone()
		require.NotEqual(t, originalType.GetCollate(), second.RetType.GetCollate())
		shared.Mark(parent)
		folded := FoldConstant(protected, parent)
		require.True(t, originalType.Equals(parent.GetType(ctx)))
		require.NotSame(t, second, folded)
		require.Equal(t, second.RetType.GetCharset(), folded.GetType(ctx).GetCharset())
		require.Equal(t, second.RetType.GetCollate(), folded.GetType(ctx).GetCollate())

		outer, err := NewFunctionBase(ctx, ast.Ifnull, parent.GetType(ctx), first, parent)
		require.NoError(t, err)
		outerType := outer.GetType(ctx).Clone()
		shared.Mark(outer)
		folded = FoldConstant(protected, outer)
		require.True(t, originalType.Equals(parent.GetType(ctx)))
		require.True(t, outerType.Equals(outer.GetType(ctx)))
		require.Equal(t, second.RetType.GetCollate(), folded.GetType(ctx).GetCollate())
	})
	t.Run("folded constants only copy shared types", func(t *testing.T) {
		ctx := createContext(t)
		plain := exprctx.WithNullRejectCheck(ctx.GetExprCtx())
		protected := shared.WithContext(plain)
		check := func(name string, expr Expression, retType *types.FieldType) {
			t.Run(name, func(t *testing.T) {
				for _, foldCtx := range []BuildContext{plain, protected} {
					folded := FoldConstant(foldCtx, expr)
					require.IsType(t, &Constant{}, folded)
					require.Same(t, retType, folded.(*Constant).RetType)
				}
				shared.Mark(expr)
				originalType := retType.Clone()
				folded := FoldConstant(protected, expr)
				require.IsType(t, &Constant{}, folded)
				foldedType := folded.(*Constant).RetType
				require.NotSame(t, retType, foldedType)
				require.Equal(t, originalType, foldedType)
				foldedType.SetDecimal(originalType.GetDecimal() + 1)
				require.Equal(t, originalType, retType)
			})
		}
		for _, deferred := range []bool{false, true} {
			name := "ISNULL"
			arg := NewOne()
			if deferred {
				name += " deferred"
				arg.DeferredExpr = NewOne()
			}
			parent, err := NewFunctionBase(ctx, ast.IsNull, types.NewFieldType(mysql.TypeLonglong), arg)
			require.NoError(t, err)
			check(name, parent, parent.GetType(ctx))
		}
		parent, err := NewFunctionBase(ctx, ast.Plus, types.NewFieldType(mysql.TypeLonglong), newColumn(1), NewNull())
		require.NoError(t, err)
		check(ast.Plus, parent, parent.GetType(ctx))
		param := NewOne()
		param.ParamMarker = &ParamMarker{order: 0}
		ctx.GetSessionVars().PlanCacheParams.Append(types.NewIntDatum(1))
		check("parameter", param, param.RetType)
		deferred := NewOne()
		deferred.DeferredExpr = NewOne()
		check("deferred", deferred, deferred.RetType)
	})

	t.Run("hybrid control function", func(t *testing.T) {
		enumTp := types.NewFieldType(mysql.TypeEnum)
		enumTp.SetElems([]string{"one", "two"})
		enumCol := &Column{RetType: enumTp, UniqueID: 2}
		cond := newColumn(1)
		expr, err := newFunctionForTest(ctx, ast.If, cond, enumCol, NewStrConst("one"))
		require.NoError(t, err)
		original := expr.(*ScalarFunction)
		originalType := original.RetType.Clone()
		originalArg := original.GetArgs()[1]
		shared.Mark(original)
		rewritten := TryPushCastIntoControlFunctionForHybridType(protected, original, types.NewFieldType(mysql.TypeLonglong)).(*ScalarFunction)
		checkCopy(t, original, rewritten)
		require.True(t, originalType.Equals(original.RetType))
		require.Same(t, originalArg, original.GetArgs()[1])
		require.Same(t, original.GetArgs()[0], rewritten.GetArgs()[0])
		require.NotSame(t, original.GetArgs()[1], rewritten.GetArgs()[1])
	})
	t.Run("decimal propagation", func(t *testing.T) {
		tp := types.NewFieldType(mysql.TypeNewDecimal)
		tp.SetFlen(9)
		tp.SetDecimal(8)
		expr, err := newFunctionForTest(ctx, ast.Div, &Column{RetType: tp, UniqueID: 1}, NewInt64Const(36000))
		require.NoError(t, err)
		original := expr.(*ScalarFunction)
		originalType := original.RetType.Clone()
		shared.Mark(original)
		args := []Expression{original}
		PropagateType(protected.GetEvalCtx(), types.ETReal, args...)
		rewritten := args[0].(*ScalarFunction)
		checkCopy(t, original, rewritten)
		require.True(t, originalType.Equals(original.RetType))
		require.NotEqual(t, original.RetType.GetDecimal(), rewritten.RetType.GetDecimal())
		require.Same(t, original.GetArgs()[0], rewritten.GetArgs()[0])
		require.Same(t, original.GetArgs()[1], rewritten.GetArgs()[1])
	})
	t.Run("folded child", func(t *testing.T) {
		expr, err := newFunctionForTest(ctx, ast.Plus, newColumn(1), NewOne())
		require.NoError(t, err)
		original := expr.(*ScalarFunction)
		shared.Mark(original)
		parent, err := NewFunctionBase(protected, ast.If, original.RetType, NewOne(), original, NewZero())
		require.NoError(t, err)
		rewritten := FoldConstant(protected, parent).(*ScalarFunction)
		checkCopy(t, original, rewritten)
		require.Same(t, original.GetArgs()[0], rewritten.GetArgs()[0])
		require.Same(t, original, FoldConstant(ctx, parent))
	})
	t.Run("JSON parsing flag", func(t *testing.T) {
		col := &Column{RetType: types.NewFieldType(mysql.TypeVarString), UniqueID: 1}
		original := BuildCastFunction(ctx, col, types.NewFieldType(mysql.TypeJSON)).(*ScalarFunction)
		original.SetExplicitCharset(true)
		shared.Mark(original)
		rewritten := DisableParseJSONFlag4Expr(protected.GetEvalCtx(), original).(*ScalarFunction)
		checkCopy(t, original, rewritten)
		require.True(t, mysql.HasParseToJSONFlag(original.RetType.GetFlag()))
		require.False(t, mysql.HasParseToJSONFlag(rewritten.RetType.GetFlag()))
		require.Same(t, original.GetArgs()[0], rewritten.GetArgs()[0])
	})
	t.Run("unpublished node and ordinary context", func(t *testing.T) {
		expr := newColumn(1)
		require.Same(t, expr, cloneIfShared(nil, expr))
		require.Same(t, expr, cloneIfShared(protected.GetEvalCtx(), expr))
		shared.Mark(expr)
		require.Same(t, expr, cloneIfShared(ctx, expr))
		require.NotSame(t, expr, cloneIfShared(protected.GetEvalCtx(), expr))
	})
	t.Run("extract input scale", func(t *testing.T) {
		col := &Column{RetType: types.NewFieldType(mysql.TypeVarString), UniqueID: 1}
		expr, err := newFunctionForTest(ctx, ast.Concat, col, NewStrConst("00:00:00"))
		require.NoError(t, err)
		original := expr.(*ScalarFunction)
		originalType := original.RetType.Clone()
		shared.Mark(original)
		extract, err := newFunctionForTest(protected, ast.Extract, NewStrConst("day_second"), original)
		require.NoError(t, err)
		rewritten := extract.(*ScalarFunction).GetArgs()[1].(*ScalarFunction)
		checkCopy(t, original, rewritten)
		require.True(t, originalType.Equals(original.RetType))
		require.Equal(t, types.MaxFsp, rewritten.RetType.GetDecimal())
	})
	t.Run("context override", func(t *testing.T) {
		expr := newColumn(1)
		shared.Mark(expr)
		override := protected
		for _, level := range []errctx.Level{errctx.LevelWarn, errctx.LevelIgnore} {
			override = exprctx.CtxWithHandleTruncateErrLevel(override, level)
			require.True(t, override.GetEvalCtx().MayHaveSharedExpressions())
			require.NotSame(t, expr, cloneIfShared(override.GetEvalCtx(), expr))
			ordinary := exprctx.CtxWithHandleTruncateErrLevel(ctx, level)
			require.False(t, ordinary.GetEvalCtx().MayHaveSharedExpressions())
			require.Same(t, expr, cloneIfShared(ordinary.GetEvalCtx(), expr))
		}
	})
	for _, constantIndex := range []int{0, 1} {
		t.Run("year comparison", func(t *testing.T) {
			original := NewInt64Const(99)
			col := &Column{RetType: types.NewFieldType(mysql.TypeYear), UniqueID: 1}
			args := []Expression{col, col}
			args[constantIndex] = original
			shared.Mark(original)
			cmp, err := newFunctionForTest(protected, ast.EQ, args...)
			require.NoError(t, err)
			rewritten := cmp.(*ScalarFunction).GetArgs()[constantIndex].(*Constant)
			require.NotSame(t, original, rewritten)
			require.Equal(t, int64(99), original.Value.GetInt64())
			require.Equal(t, int64(1999), rewritten.Value.GetInt64())
			require.Same(t, col, cmp.(*ScalarFunction).GetArgs()[1-constantIndex])
		})
	}
}

func TestNewValuesFunc(t *testing.T) {
	ctx := createContext(t)
	res := NewValuesFunc(ctx, 0, types.NewFieldType(mysql.TypeLonglong))
	require.Equal(t, "values", res.FuncName.O)
	require.Equal(t, mysql.TypeLonglong, res.RetType.GetType())
	_, ok := res.Function.(*builtinValuesIntSig)
	require.True(t, ok)
}

func TestEvaluateExprWithNull(t *testing.T) {
	ctx := createContext(t)
	tblInfo := newTestTableBuilder("").add("col0", mysql.TypeLonglong, 0).add("col1", mysql.TypeLonglong, 0).build()
	schema := tableInfoToSchemaForTest(tblInfo)
	col0 := schema.Columns[0]
	col1 := schema.Columns[1]
	schema.Columns = schema.Columns[:1]
	innerIfNull, err := newFunctionForTest(ctx, ast.Ifnull, col1, NewOne())
	require.NoError(t, err)
	outerIfNull, err := newFunctionForTest(ctx, ast.Ifnull, col0, innerIfNull)
	require.NoError(t, err)

	res, err := EvaluateExprWithNull(ctx, schema, outerIfNull, true)
	require.Nil(t, err)
	require.Equal(t, "ifnull(Column#1, 1)", res.StringWithCtx(ctx, errors.RedactLogDisable))
	require.Equal(t, "ifnull(Column#1, ?)", res.StringWithCtx(ctx, errors.RedactLogEnable))
	require.Equal(t, "ifnull(Column#1, ‹1›)", res.StringWithCtx(ctx, errors.RedactLogMarker))
	schema.Columns = append(schema.Columns, col1)
	// ifnull(null, ifnull(null, 1))
	res, err = EvaluateExprWithNull(ctx, schema, outerIfNull, true)
	require.Nil(t, err)
	require.True(t, res.Equal(ctx, NewOne()))
}

func TestEvaluateExprWithNullMeetError(t *testing.T) {
	ctx := createContext(t)
	tblInfo := newTestTableBuilder("").add("col0", mysql.TypeLonglong, 0).add("col1", mysql.TypeLonglong, 0).build()
	schema := tableInfoToSchemaForTest(tblInfo)
	col0 := schema.Columns[0]
	col1 := schema.Columns[1]
	schema.Columns = schema.Columns[:1]
	innerFunc, err := newFunctionForTest(ctx, ast.Ifnull, col1, NewOne())
	require.NoError(t, err)
	// rename the function name to make it invalid, so that the inner function will meet an error
	innerFunc.(*ScalarFunction).FuncName.L = "invalid"
	outerIfNull, err := newFunctionForTest(ctx, ast.Ifnull, col0, innerFunc)
	require.NoError(t, err)

	// the inner function has an error
	_, err = EvaluateExprWithNull(ctx, schema, outerIfNull, true)
	require.NotNil(t, err)
	// check in NullRejectCheck ctx
	_, err = EvaluateExprWithNull(ctx.GetNullRejectCheckExprCtx(), schema, outerIfNull, true)
	require.NotNil(t, err)
}

func TestEvaluateExprWithNullAndParameters(t *testing.T) {
	ctx := createContext(t)
	tblInfo := newTestTableBuilder("").add("col0", mysql.TypeLonglong, 0).build()
	schema := tableInfoToSchemaForTest(tblInfo)
	col0 := schema.Columns[0]

	ctx.GetSessionVars().StmtCtx.EnablePlanCache()

	// cases for parameters
	ltWithoutParam, err := newFunctionForTest(ctx, ast.LT, col0, NewOne())
	require.NoError(t, err)
	res, err := EvaluateExprWithNull(ctx, schema, ltWithoutParam, true)
	require.Nil(t, err)
	require.True(t, res.Equal(ctx, NewNull())) // the expression is evaluated to null
	param := NewOne()
	param.ParamMarker = &ParamMarker{order: 0}
	ctx.GetSessionVars().PlanCacheParams.Append(types.NewIntDatum(10))
	ltWithParam, err := newFunctionForTest(ctx, ast.LT, col0, param)
	require.NoError(t, err)
	res, err = EvaluateExprWithNull(ctx, schema, ltWithParam, true)
	require.Nil(t, err)
	_, isConst := res.(*Constant)
	require.True(t, isConst) // this expression is evaluated and skip-plan cache flag is set.
	require.True(t, !ctx.GetSessionVars().StmtCtx.UseCache())
}

func TestEvaluateExprWithNullNoChangeRetType(t *testing.T) {
	ctx := createContext(t)
	tblInfo := newTestTableBuilder("").add("col_str", mysql.TypeString, 0).build()
	schema := tableInfoToSchemaForTest(tblInfo)

	castStrAsJSON := BuildCastFunction(ctx, schema.Columns[0], types.NewFieldType(mysql.TypeJSON))
	jsonConstant := &Constant{Value: types.NewDatum("123"), RetType: types.NewFieldType(mysql.TypeJSON)}

	// initially has ParseToJSONFlag
	flagInCast := castStrAsJSON.(*ScalarFunction).RetType.GetFlag()
	require.True(t, mysql.HasParseToJSONFlag(flagInCast))

	// cast's ParseToJSONFlag removed by `DisableParseJSONFlag4Expr`
	eq, err := newFunctionForTest(ctx, ast.EQ, jsonConstant, castStrAsJSON)
	require.NoError(t, err)
	flagInCast = eq.(*ScalarFunction).GetArgs()[1].(*ScalarFunction).RetType.GetFlag()
	require.False(t, mysql.HasParseToJSONFlag(flagInCast))

	// after EvaluateExprWithNull, this flag should be still false
	EvaluateExprWithNull(ctx, schema, eq, true)
	flagInCast = eq.(*ScalarFunction).GetArgs()[1].(*ScalarFunction).RetType.GetFlag()
	require.False(t, mysql.HasParseToJSONFlag(flagInCast))
}

func TestConstant(t *testing.T) {
	ctx := createContext(t)
	t.Run("preserve explicit decimal cast", func(t *testing.T) {
		col := &Column{Index: 0, RetType: types.NewFieldType(mysql.TypeVarString)}
		tp := types.NewFieldTypeBuilder().SetType(mysql.TypeNewDecimal).SetFlen(10).SetDecimal(0).BuildP()
		inner := BuildCastFunction(ctx, col, tp)
		outer := BuildCastFunction(ctx, inner, types.NewFieldType(mysql.TypeDouble))
		require.Equal(t, 10, inner.GetType(ctx).GetFlen())
		require.Equal(t, 0, inner.GetType(ctx).GetDecimal())
		for _, tc := range []struct {
			input string
			want  float64
		}{{"1.9", 2}, {"0.12", 0}} {
			value, isNull, err := outer.EvalReal(ctx, chunk.MutRowFromDatums(types.MakeDatums(tc.input)).ToRow())
			require.NoError(t, err)
			require.False(t, isNull)
			require.Equal(t, tc.want, value)
		}
	})
	require.False(t, NewZero().IsCorrelated())
	require.Equal(t, ConstStrict, NewZero().ConstLevel())
	require.True(t, NewZero().Decorrelate(nil).Equal(ctx, NewZero()))
	require.Equal(t, []byte{0x0, 0x8, 0x0}, NewZero().HashCode())
	require.False(t, NewZero().Equal(ctx, NewOne()))

	decTp := types.NewFieldTypeBuilder().SetType(mysql.TypeNewDecimal).SetFlen(5).SetDecimal(2).BuildP()
	con := &Constant{
		Value:   types.NewDecimalDatum(types.NewDecFromStringForTest("0.99")),
		RetType: decTp,
	}
	args := []Expression{con}
	PropagateType(ctx.GetEvalCtx(), types.ETReal, args...)
	require.NotSame(t, con, args[0])
	require.Equal(t, 5, con.RetType.GetFlen())
	require.Equal(t, 2, con.RetType.GetDecimal())
	require.Equal(t, 48, args[0].GetType(ctx.GetEvalCtx()).GetFlen())
	require.Equal(t, 30, args[0].GetType(ctx.GetEvalCtx()).GetDecimal())
}

func TestIsBinaryLiteral(t *testing.T) {
	col := &Column{RetType: types.NewFieldType(mysql.TypeEnum)}
	require.False(t, IsBinaryLiteral(col))
	col.RetType.SetType(mysql.TypeSet)
	require.False(t, IsBinaryLiteral(col))
	col.RetType.SetType(mysql.TypeBit)
	require.False(t, IsBinaryLiteral(col))
	col.RetType.SetType(mysql.TypeDuration)
	require.False(t, IsBinaryLiteral(col))

	con := &Constant{RetType: types.NewFieldType(mysql.TypeVarString), Value: types.NewBinaryLiteralDatum([]byte{byte(0), byte(1)})}
	require.True(t, IsBinaryLiteral(con))
	con.Value = types.NewIntDatum(1)
	require.False(t, IsBinaryLiteral(col))
}

func TestConstLevel(t *testing.T) {
	ctxConst := NewZero()
	ctxConst.DeferredExpr = newFunctionWithMockCtx(ast.UnixTimestamp)
	ctx := exprstatic.NewEvalContext()
	for _, c := range []struct {
		exp   Expression
		level ConstLevel
	}{
		{newFunctionWithMockCtx(ast.Rand), ConstNone},
		{newFunctionWithMockCtx(ast.UUID), ConstNone},
		{newFunctionWithMockCtx(ast.GetParam, NewOne()), ConstNone},
		{newFunctionWithMockCtx(ast.Abs, NewOne()), ConstStrict},
		{newFunctionWithMockCtx(ast.Abs, newColumn(1)), ConstNone},
		{newFunctionWithMockCtx(ast.Plus, NewOne(), NewOne()), ConstStrict},
		{newFunctionWithMockCtx(ast.Plus, newColumn(1), NewOne()), ConstNone},
		{newFunctionWithMockCtx(ast.Plus, NewOne(), newColumn(1)), ConstNone},
		{newFunctionWithMockCtx(ast.Plus, NewOne(), newColumn(1)), ConstNone},
		{newFunctionWithMockCtx(ast.Plus, NewOne(), ctxConst), ConstOnlyInContext},
	} {
		require.Equal(t, c.level, c.exp.ConstLevel(), c.exp.StringWithCtx(ctx, errors.RedactLogDisable))
	}
}

func TestVectorizable(t *testing.T) {
	exprs := make([]Expression, 0, 4)
	sf := newFunctionWithMockCtx(ast.Rand)
	column := &Column{
		UniqueID: 0,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	exprs = append(exprs, sf)
	exprs = append(exprs, NewOne())
	exprs = append(exprs, NewNull())
	exprs = append(exprs, column)
	require.True(t, Vectorizable(exprs))

	column0 := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeString),
	}
	column1 := &Column{
		UniqueID: 2,
		RetType:  types.NewFieldType(mysql.TypeString),
	}
	column2 := &Column{
		UniqueID: 3,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	exprs = exprs[:0]
	sf = newFunctionWithMockCtx(ast.SetVar, column0, column1)
	exprs = append(exprs, sf)
	require.False(t, Vectorizable(exprs))

	exprs = exprs[:0]
	sf = newFunctionWithMockCtx(ast.GetVar, column0)
	exprs = append(exprs, sf)
	require.False(t, Vectorizable(exprs))

	exprs = exprs[:0]
	sf = newFunctionWithMockCtx(ast.NextVal, column0)
	exprs = append(exprs, sf)
	sf = newFunctionWithMockCtx(ast.LastVal, column0)
	exprs = append(exprs, sf)
	sf = newFunctionWithMockCtx(ast.SetVal, column1, column2)
	exprs = append(exprs, sf)
	require.False(t, Vectorizable(exprs))
}

type testTableBuilder struct {
	tableName   string
	columnNames []string
	tps         []byte
	flags       []uint
}

func newTestTableBuilder(tableName string) *testTableBuilder {
	return &testTableBuilder{tableName: tableName}
}

func (builder *testTableBuilder) add(name string, tp byte, flag uint) *testTableBuilder {
	builder.columnNames = append(builder.columnNames, name)
	builder.tps = append(builder.tps, tp)
	builder.flags = append(builder.flags, flag)
	return builder
}

func (builder *testTableBuilder) build() *model.TableInfo {
	ti := &model.TableInfo{
		ID:    1,
		Name:  ast.NewCIStr(builder.tableName),
		State: model.StatePublic,
	}
	for i, colName := range builder.columnNames {
		tp := builder.tps[i]
		fieldType := types.NewFieldType(tp)
		flen, decimal := mysql.GetDefaultFieldLengthAndDecimal(tp)
		fieldType.SetFlen(flen)
		fieldType.SetDecimal(decimal)
		charset, collate := types.DefaultCharsetForType(tp)
		fieldType.SetCharset(charset)
		fieldType.SetCollate(collate)
		fieldType.SetFlag(builder.flags[i])
		ti.Columns = append(ti.Columns, &model.ColumnInfo{
			ID:        int64(i + 1),
			Name:      ast.NewCIStr(colName),
			Offset:    i,
			FieldType: *fieldType,
			State:     model.StatePublic,
		})
	}
	return ti
}

func tableInfoToSchemaForTest(tableInfo *model.TableInfo) *Schema {
	columns := tableInfo.Columns
	schema := NewSchema(make([]*Column, 0, len(columns))...)
	for i, col := range columns {
		schema.Append(&Column{
			UniqueID: int64(i),
			ID:       col.ID,
			RetType:  &col.FieldType,
		})
	}
	return schema
}

func TestTableInfo2SchemaAndNamesKeys(t *testing.T) {
	ctx := createContext(t)
	tblInfo := newTestTableBuilder("t").
		add("partial_col", mysql.TypeLonglong, mysql.NotNullFlag).
		add("regular_col", mysql.TypeLonglong, mysql.NotNullFlag).
		build()
	tblInfo.Indices = []*model.IndexInfo{
		{
			Name:                ast.NewCIStr("partial_unique"),
			Columns:             []*model.IndexColumn{{Name: ast.NewCIStr("partial_col"), Offset: 0}},
			State:               model.StatePublic,
			Unique:              true,
			ConditionExprString: "`partial_col` > 0",
		},
		{
			Name:    ast.NewCIStr("regular_unique"),
			Columns: []*model.IndexColumn{{Name: ast.NewCIStr("regular_col"), Offset: 1}},
			State:   model.StatePublic,
			Unique:  true,
		},
	}

	schema, _, err := TableInfo2SchemaAndNames(ctx, ast.NewCIStr("test"), tblInfo)
	require.NoError(t, err)
	require.Len(t, schema.PKOrUK, 1)
	require.Equal(t, tblInfo.Columns[1].ID, schema.PKOrUK[0][0].ID)
}

func TestEvalExpr(t *testing.T) {
	ctx := createContext(t)
	eTypes := []types.EvalType{types.ETInt, types.ETReal, types.ETDecimal, types.ETString, types.ETTimestamp, types.ETDatetime, types.ETDuration}
	tNames := []string{"int", "real", "decimal", "string", "timestamp", "datetime", "duration"}
	for i := range tNames {
		ft := eType2FieldType(eTypes[i])
		colExpr := &Column{Index: 0, RetType: ft}
		input := chunk.New([]*types.FieldType{ft}, 1024, 1024)
		fillColumnWithGener(eTypes[i], input, 0, nil)
		colBuf := chunk.NewColumn(ft, 1024)
		colBuf2 := chunk.NewColumn(ft, 1024)
		var err error
		require.True(t, colExpr.Vectorized())
		err = EvalExpr(ctx, false, colExpr, colExpr.GetType(ctx).EvalType(), input, colBuf)
		require.NoError(t, err)
		err = EvalExpr(ctx, true, colExpr, colExpr.GetType(ctx).EvalType(), input, colBuf2)
		require.NoError(t, err)
		for j := range 1024 {
			isNull := colBuf.IsNull(j)
			isNull2 := colBuf2.IsNull(j)
			require.Equal(t, isNull2, isNull)
			if isNull {
				continue
			}
			require.Equal(t, string(colBuf2.GetRaw(j)), string(colBuf.GetRaw(j)))
		}
	}
}

func TestExpressionMemeoryUsage(t *testing.T) {
	c1 := &Column{OrigName: "Origin"}
	c2 := Column{OrigName: "OriginName"}
	require.Greater(t, c2.MemoryUsage(), c1.MemoryUsage())
	c1 = nil
	require.Equal(t, c1.MemoryUsage(), int64(0))

	c3 := Constant{Value: types.NewIntDatum(1)}
	c4 := Constant{Value: types.NewStringDatum("11")}
	require.Greater(t, c4.MemoryUsage(), c3.MemoryUsage())
}

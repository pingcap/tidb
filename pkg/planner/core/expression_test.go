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

package core

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/stretchr/testify/require"
)

func parseExpr(t *testing.T, expr string) ast.ExprNode {
	p := parser.New()
	st, err := p.ParseOneStmt("select "+expr, "", "")
	require.NoError(t, err)
	stmt := st.(*ast.SelectStmt)
	return stmt.Fields.Fields[0].Expr
}

func buildExpr(t *testing.T, ctx expression.BuildContext, exprNode any, opts ...expression.BuildOption) (expr expression.Expression, err error) {
	switch x := exprNode.(type) {
	case string:
		node := parseExpr(t, x)
		expr, err = expression.BuildSimpleExpr(ctx, node, opts...)
	case ast.ExprNode:
		expr, err = expression.BuildSimpleExpr(ctx, x, opts...)
	default:
		require.FailNow(t, "invalid input type: %T", x)
	}

	if err != nil {
		require.Nil(t, expr)
	} else {
		require.NotNil(t, expr)
	}
	return
}

func buildExprAndEval(t *testing.T, ctx expression.BuildContext, exprNode any) types.Datum {
	expr, err := buildExpr(t, ctx, exprNode)
	require.NoError(t, err)
	val, err := expr.Eval(ctx.GetEvalCtx(), chunk.Row{})
	require.NoError(t, err)
	return val
}

type testCase struct {
	exprStr   string
	resultStr string
}

func runTests(t *testing.T, tests []testCase) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	for _, tt := range tests {
		expr := parseExpr(t, tt.exprStr)
		val, err := evalAstExpr(ctx, expr)
		require.NoError(t, err)
		valStr := fmt.Sprintf("%v", val.GetValue())
		require.Equalf(t, tt.resultStr, valStr, "for %s", tt.exprStr)

		val = buildExprAndEval(t, ctx, expr)
		valStr = fmt.Sprintf("%v", val.GetValue())
		require.Equalf(t, tt.resultStr, valStr, "for %s", tt.exprStr)
	}
}

func TestBetween(t *testing.T) {
	tests := []testCase{
		{exprStr: "1 between 2 and 3", resultStr: "0"},
		{exprStr: "1 not between 2 and 3", resultStr: "1"},
		{exprStr: "'2001-04-10 12:34:56' between cast('2001-01-01 01:01:01' as datetime) and '01-05-01'", resultStr: "1"},
		{exprStr: "20010410123456 between cast('2001-01-01 01:01:01' as datetime) and 010501", resultStr: "0"},
		{exprStr: "20010410123456 between cast('2001-01-01 01:01:01' as datetime) and 20010501123456", resultStr: "1"},
	}
	runTests(t, tests)
}

func TestCaseWhen(t *testing.T) {
	tests := []testCase{
		{
			exprStr:   "case 1 when 1 then 'str1' when 2 then 'str2' end",
			resultStr: "str1",
		},
		{
			exprStr:   "case 2 when 1 then 'str1' when 2 then 'str2' end",
			resultStr: "str2",
		},
		{
			exprStr:   "case 3 when 1 then 'str1' when 2 then 'str2' end",
			resultStr: "<nil>",
		},
		{
			exprStr:   "case 4 when 1 then 'str1' when 2 then 'str2' else 'str3' end",
			resultStr: "str3",
		},
	}
	runTests(t, tests)

	// When expression value changed, result set back to null.
	valExpr := ast.NewValueExpr(1, "", "")
	whenClause := &ast.WhenClause{Expr: ast.NewValueExpr(1, "", ""), Result: ast.NewValueExpr(1, "", "")}
	caseExpr := &ast.CaseExpr{
		Value:       valExpr,
		WhenClauses: []*ast.WhenClause{whenClause},
	}
	ctx := coretestsdk.MockContext()
	defer func() {
		do := domain.GetDomain(ctx)
		do.StatsHandle().Close()
	}()
	v, err := evalAstExpr(ctx, caseExpr)
	require.NoError(t, err)
	require.Equal(t, types.NewDatum(int64(1)), v)
	require.Equal(t, types.NewDatum(int64(1)), buildExprAndEval(t, ctx, caseExpr))

	valExpr.SetValue(4)
	v, err = evalAstExpr(ctx, caseExpr)
	require.NoError(t, err)
	require.Equal(t, types.KindNull, v.Kind())
	v = buildExprAndEval(t, ctx, caseExpr)
	require.Equal(t, types.KindNull, v.Kind())
}

func TestCast(t *testing.T) {
	f := types.NewFieldType(mysql.TypeLonglong)

	expr := &ast.FuncCastExpr{
		Expr: ast.NewValueExpr(1, "", ""),
		Tp:   f,
	}

	ctx := coretestsdk.MockContext()
	defer func() {
		do := domain.GetDomain(ctx)
		do.StatsHandle().Close()
	}()
	ast.SetFlag(expr)
	v, err := evalAstExpr(ctx, expr)
	require.NoError(t, err)
	require.Equal(t, types.NewDatum(int64(1)), v)
	require.Equal(t, types.NewDatum(int64(1)), buildExprAndEval(t, ctx, expr))

	f.AddFlag(mysql.UnsignedFlag)
	v, err = evalAstExpr(ctx, expr)
	require.NoError(t, err)
	require.Equal(t, types.NewDatum(uint64(1)), v)
	require.Equal(t, types.NewDatum(uint64(1)), buildExprAndEval(t, ctx, expr))

	f.SetType(mysql.TypeString)
	f.SetCharset(charset.CharsetBin)
	f.SetFlen(-1)
	f.SetDecimal(-1)
	v, err = evalAstExpr(ctx, expr)
	require.NoError(t, err)
	testutil.DatumEqual(t, types.NewDatum([]byte("1")), v)
	testutil.DatumEqual(t, types.NewDatum([]byte("1")), buildExprAndEval(t, ctx, expr))

	f.SetType(mysql.TypeString)
	f.SetCharset(charset.CharsetUTF8)
	f.SetFlen(-1)
	f.SetDecimal(-1)
	v, err = evalAstExpr(ctx, expr)
	require.NoError(t, err)
	testutil.DatumEqual(t, types.NewDatum([]byte("1")), v)
	testutil.DatumEqual(t, types.NewDatum([]byte("1")), buildExprAndEval(t, ctx, expr))

	expr.Expr = ast.NewValueExpr(nil, "", "")
	v, err = evalAstExpr(ctx, expr)
	require.NoError(t, err)
	require.Equal(t, types.KindNull, v.Kind())
	v = buildExprAndEval(t, ctx, expr)
	require.Equal(t, types.KindNull, v.Kind())
}

func TestCastRetTypeDoesNotShareASTFieldType(t *testing.T) {
	targetTp := types.NewFieldType(mysql.TypeLonglong)
	targetTp.AddFlag(mysql.NotNullFlag)

	ctx := coretestsdk.MockContext()
	defer func() {
		do := domain.GetDomain(ctx)
		do.StatsHandle().Close()
	}()

	tbl := &model.TableInfo{
		Name: ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{
			{
				Name:      ast.NewCIStr("a"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
			},
		},
	}
	expr := parseExpr(t, "cast(a as signed)").(*ast.FuncCastExpr)
	expr.Tp = targetTp

	built1, err := buildExpr(t, ctx, expr, expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	sf1, ok := built1.(*expression.ScalarFunction)
	require.True(t, ok)
	require.NotSame(t, targetTp, sf1.RetType)
	require.True(t, mysql.HasNotNullFlag(targetTp.GetFlag()))

	sf1.RetType.SetType(mysql.TypeString)
	sf1.RetType.AddFlag(mysql.UnsignedFlag)

	built2, err := buildExpr(t, ctx, expr, expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	sf2, ok := built2.(*expression.ScalarFunction)
	require.True(t, ok)
	require.NotSame(t, sf1.RetType, sf2.RetType)
	require.Equal(t, mysql.TypeLonglong, targetTp.GetType())
	require.True(t, mysql.HasNotNullFlag(targetTp.GetFlag()))
	require.Equal(t, mysql.TypeLonglong, sf2.RetType.GetType())
	require.False(t, mysql.HasNotNullFlag(sf2.RetType.GetFlag()))
	require.False(t, mysql.HasUnsignedFlag(sf2.RetType.GetFlag()))
}

func TestPatternIn(t *testing.T) {
	tests := []testCase{
		{
			exprStr:   "1 not in (1, 2, 3)",
			resultStr: "0",
		},
		{
			exprStr:   "1 in (1, 2, 3)",
			resultStr: "1",
		},
		{
			exprStr:   "1 in (2, 3)",
			resultStr: "0",
		},
		{
			exprStr:   "NULL in (2, 3)",
			resultStr: "<nil>",
		},
		{
			exprStr:   "NULL not in (2, 3)",
			resultStr: "<nil>",
		},
		{
			exprStr:   "NULL in (NULL, 3)",
			resultStr: "<nil>",
		},
		{
			exprStr:   "1 in (1, NULL)",
			resultStr: "1",
		},
		{
			exprStr:   "1 in (NULL, 1)",
			resultStr: "1",
		},
		{
			exprStr:   "2 in (1, NULL)",
			resultStr: "<nil>",
		},
		{
			exprStr:   "(-(23)++46/51*+51) in (+23)",
			resultStr: "0",
		},
	}
	runTests(t, tests)
}

func TestIsNull(t *testing.T) {
	tests := []testCase{
		{
			exprStr:   "1 IS NULL",
			resultStr: "0",
		},
		{
			exprStr:   "1 IS NOT NULL",
			resultStr: "1",
		},
		{
			exprStr:   "NULL IS NULL",
			resultStr: "1",
		},
		{
			exprStr:   "NULL IS NOT NULL",
			resultStr: "0",
		},
	}
	runTests(t, tests)
}

func TestCompareRow(t *testing.T) {
	tests := []testCase{
		{
			exprStr:   "row(1,2,3)=row(1,2,3)",
			resultStr: "1",
		},
		{
			exprStr:   "row(1,2,3)=row(1+3,2,3)",
			resultStr: "0",
		},
		{
			exprStr:   "row(1,2,3)<>row(1,2,3)",
			resultStr: "0",
		},
		{
			exprStr:   "row(1,2,3)<>row(1+3,2,3)",
			resultStr: "1",
		},
		{
			exprStr:   "row(1+3,2,3)<>row(1+3,2,3)",
			resultStr: "0",
		},
		{
			exprStr:   "row(1,2,3)<row(1,NULL,3)",
			resultStr: "<nil>",
		},
		{
			exprStr:   "row(1,2,3)<row(2,NULL,3)",
			resultStr: "1",
		},
		{
			exprStr:   "row(1,2,3)>=row(0,NULL,3)",
			resultStr: "1",
		},
		{
			exprStr:   "row(1,2,3)<=row(2,NULL,3)",
			resultStr: "1",
		},
	}
	runTests(t, tests)
}

func TestIsTruth(t *testing.T) {
	tests := []testCase{
		{
			exprStr:   "1 IS TRUE",
			resultStr: "1",
		},
		{
			exprStr:   "2 IS TRUE",
			resultStr: "1",
		},
		{
			exprStr:   "0 IS TRUE",
			resultStr: "0",
		},
		{
			exprStr:   "NULL IS TRUE",
			resultStr: "0",
		},
		{
			exprStr:   "1 IS FALSE",
			resultStr: "0",
		},
		{
			exprStr:   "2 IS FALSE",
			resultStr: "0",
		},
		{
			exprStr:   "0 IS FALSE",
			resultStr: "1",
		},
		{
			exprStr:   "NULL IS NOT FALSE",
			resultStr: "1",
		},
		{
			exprStr:   "1 IS NOT TRUE",
			resultStr: "0",
		},
		{
			exprStr:   "2 IS NOT TRUE",
			resultStr: "0",
		},
		{
			exprStr:   "0 IS NOT TRUE",
			resultStr: "1",
		},
		{
			exprStr:   "NULL IS NOT TRUE",
			resultStr: "1",
		},
		{
			exprStr:   "1 IS NOT FALSE",
			resultStr: "1",
		},
		{
			exprStr:   "2 IS NOT FALSE",
			resultStr: "1",
		},
		{
			exprStr:   "0 IS NOT FALSE",
			resultStr: "0",
		},
		{
			exprStr:   "NULL IS NOT FALSE",
			resultStr: "1",
		},
	}
	runTests(t, tests)
}

func TestBuildExpression(t *testing.T) {
	t.Run("default_validation_disables_folding", func(t *testing.T) {
		ctx := exprstatic.NewExprContext()
		for _, sql := range []string{"1 + 2", "concat('a', 'b')"} {
			folded, err := buildExpr(t, ctx, sql)
			require.NoError(t, err)
			validation, err := buildExpr(t, ctx, sql, expression.WithDefaultExprValidation())
			require.NoError(t, err)
			require.IsType(t, &expression.Constant{}, folded)
			require.IsType(t, &expression.ScalarFunction{}, validation)
		}
	})

	tbl := &model.TableInfo{
		Columns: []*model.ColumnInfo{
			{
				Name:          ast.NewCIStr("id"),
				Offset:        0,
				State:         model.StatePublic,
				FieldType:     *types.NewFieldType(mysql.TypeString),
				DefaultIsExpr: true,
				DefaultValue:  "uuid()",
			},
			{
				Name:      ast.NewCIStr("a"),
				Offset:    1,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
			},
			{
				Name:         ast.NewCIStr("b"),
				Offset:       2,
				State:        model.StatePublic,
				FieldType:    *types.NewFieldType(mysql.TypeLonglong),
				DefaultValue: "123",
			},
		},
	}

	ctx := exprstatic.NewExprContext()
	evalCtx := ctx.GetStaticEvalCtx()
	cols, names, err := expression.ColumnInfos2ColumnsAndNames(ctx, ast.NewCIStr(""), tbl.Name, tbl.Cols(), tbl)
	require.NoError(t, err)
	schema := expression.NewSchema(cols...)

	// normal build
	ctx = ctx.Apply(exprstatic.WithColumnIDAllocator(exprctx.NewSimplePlanColumnIDAllocator(0)))
	expr, err := buildExpr(t, ctx, "(1+a)*(3+b)", expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	ctx = ctx.Apply(exprstatic.WithColumnIDAllocator(exprctx.NewSimplePlanColumnIDAllocator(0)))
	expr2, err := expression.ParseSimpleExpr(ctx, "(1+a)*(3+b)", expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	require.True(t, expr.Equal(evalCtx, expr2))
	val, _, err := expr.EvalInt(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, int64(10), val)
	val, _, err = expr.EvalInt(evalCtx, chunk.MutRowFromValues("", 3, 4).ToRow())
	require.NoError(t, err)
	require.Equal(t, int64(28), val)
	val, _, err = expr2.EvalInt(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, int64(10), val)
	val, _, err = expr2.EvalInt(evalCtx, chunk.MutRowFromValues("", 3, 4).ToRow())
	require.NoError(t, err)
	require.Equal(t, int64(28), val)

	expr, err = buildExpr(t, ctx, "(1+a)*(3+b)", expression.WithInputSchemaAndNames(schema, names, nil))
	require.NoError(t, err)
	val, _, err = expr.EvalInt(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, int64(10), val)

	origin := collate.NewCollationEnabled()
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(origin)
	collationSensitiveTbl := &model.TableInfo{
		Name: ast.NewCIStr("tc"),
		Columns: []*model.ColumnInfo{
			{
				Name:      ast.NewCIStr("c0"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *types.NewFieldTypeWithCollation(mysql.TypeVarchar, "utf8mb4_general_ci", 16),
			},
			{
				Name:      ast.NewCIStr("c1"),
				Offset:    1,
				State:     model.StatePublic,
				FieldType: *types.NewFieldTypeWithCollation(mysql.TypeVarchar, "utf8mb4_general_ci", 16),
			},
		},
	}
	collationSensitiveRow := chunk.MutRowFromValues("a", "A").ToRow()
	oldCollationCtx := ctx.Apply(exprstatic.WithNewCollationEnabled(false))
	newCollationCtx := ctx.Apply(exprstatic.WithNewCollationEnabled(true))
	for _, test := range []struct {
		expr        string
		oldExpected any
		newExpected any
	}{
		{"c0 = 'A'", int64(0), int64(1)},
		{"c0 <=> c1", int64(0), int64(1)},
		{"c0 != c1", int64(1), int64(0)},
		{"c1 < c0", int64(1), int64(0)},
		{"c0 <= c1", int64(0), int64(1)},
		{"c0 > c1", int64(1), int64(0)},
		{"c1 >= c0", int64(0), int64(1)},
		{"c0 between c1 and c1", int64(0), int64(1)},
		{"c0 in (c1)", int64(0), int64(1)},
		{"c0 like c1", int64(0), int64(1)},
		{"c0 ilike c1", int64(1), int64(1)},
		{"c0 regexp c1", int64(1), int64(1)},
		{"if(c0 = c1, 'same', 'different')", "different", "same"},
		{"nullif(c0, c1)", "a", nil},
		{"case when c0 = c1 then 'same' else 'different' end", "different", "same"},
		{"case c0 when c1 then 'same' else 'different' end", "different", "same"},
		{"strcmp(c0, c1)", int64(1), int64(0)},
		{"field(c0, c1)", int64(0), int64(1)},
		{"find_in_set(c0, c1)", int64(0), int64(1)},
		{"greatest(c1, c0)", "a", "A"},
		{"least(c0, c1)", "A", "a"},
		{"locate(c1, c0)", int64(0), int64(1)},
		{"position(c1 in c0)", int64(0), int64(1)},
		{"locate(c1, c0, 1)", int64(1), int64(1)},
		{"instr(c0, c1)", int64(1), int64(1)},
		{"weight_string(c0)", "a", "\x00A"},
	} {
		expr, err = buildExpr(t, oldCollationCtx, test.expr, expression.WithTableInfo("", collationSensitiveTbl))
		require.NoError(t, err)
		result, err := expr.Eval(evalCtx, collationSensitiveRow)
		require.NoError(t, err)
		require.Equal(t, test.oldExpected, result.GetValue(), test.expr)

		expr, err = buildExpr(t, newCollationCtx, test.expr, expression.WithTableInfo("", collationSensitiveTbl))
		require.NoError(t, err)
		result, err = expr.Eval(evalCtx, collationSensitiveRow)
		require.NoError(t, err)
		require.Equal(t, test.newExpected, result.GetValue(), test.expr)
	}

	// build expression without enough columns
	_, err = buildExpr(t, ctx, "1+a")
	require.EqualError(t, err, "[planner:1054]Unknown column 'a' in 'expression'")
	_, err = buildExpr(t, ctx, "(1+a)*(3+b+c)", expression.WithTableInfo("", tbl))
	require.EqualError(t, err, "[planner:1054]Unknown column 'c' in 'expression'")

	// cast to array not supported by default
	_, err = buildExpr(t, ctx, "cast(1 as signed array)")
	require.EqualError(t, err, "[expression:1235]This version of TiDB doesn't yet support 'Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions'")
	// use WithAllowCastArray to allow casting to array
	expr, err = buildExpr(t, ctx, `cast(json_extract('{"a": [1, 2, 3]}', '$.a') as signed array)`, expression.WithAllowCastArray(true))
	require.NoError(t, err)
	j, _, err := expr.EvalJSON(evalCtx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, types.JSONTypeCodeArray, j.TypeCode)
	require.Equal(t, "[1, 2, 3]", j.String())

	// default expr
	expr, err = buildExpr(t, ctx, "default(id)", expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	s, _, err := expr.EvalString(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, 36, len(s), s)

	expr, err = buildExpr(t, ctx, "default(id)", expression.WithInputSchemaAndNames(schema, names, tbl))
	require.NoError(t, err)
	s, _, err = expr.EvalString(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, 36, len(s), s)

	expr, err = buildExpr(t, ctx, "default(b)", expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	d, err := expr.Eval(evalCtx, chunk.MutRowFromValues("", 1, 2).ToRow())
	require.NoError(t, err)
	require.Equal(t, types.NewDatum(int64(123)), d)

	// Validation must resolve DEFAULT() without evaluating expression defaults.
	validationTbl := tbl.Clone()
	validationTbl.Columns[0].FieldType = *types.NewFieldType(mysql.TypeLonglong)
	validationTbl.Columns[0].DefaultValue = "nextval(`test`.`missing_sequence`)"
	expr, err = buildExpr(t, ctx, "default(id)", expression.WithTableInfo("", validationTbl), expression.WithDefaultExprValidation())
	require.NoError(t, err)
	require.Equal(t, &validationTbl.Columns[0].FieldType, expr.GetType(evalCtx))
	require.Equal(t, expression.ConstNone, expr.ConstLevel())
	validationTbl.Columns[1].AddFlag(mysql.UnsignedFlag | mysql.NotNullFlag)
	expr, err = buildExpr(t, ctx, "a >= default(id)", expression.WithTableInfo("", validationTbl), expression.WithDefaultExprValidation())
	require.NoError(t, err)
	require.Len(t, expression.ExtractColumns(expr), 2)
	validationTbl.Columns[0].FieldType = *types.NewFieldType(mysql.TypeVarchar)
	validationTbl.Columns[0].FieldType.SetCharset(charset.CharsetUTF8MB4)
	validationTbl.Columns[0].FieldType.SetCollate(charset.CollationUTF8MB4)
	_, err = buildExpr(t, ctx, "json_schema_valid('{}', default(id))", expression.WithTableInfo("", validationTbl), expression.WithDefaultExprValidation())
	require.NoError(t, err)
	_, err = buildExpr(t, ctx, "default(id)", expression.WithTableInfo("", validationTbl))
	require.Error(t, err)
	_, err = buildExpr(t, ctx, "default(missing)", expression.WithTableInfo("", validationTbl), expression.WithDefaultExprValidation())
	require.EqualError(t, err, "[planner:1054]Unknown column 'missing' in 'field list'")
	expr, err = buildExpr(t, ctx, "default(b)", expression.WithTableInfo("", validationTbl), expression.WithDefaultExprValidation())
	require.NoError(t, err)
	defaultConst, ok := expr.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, types.NewDatum(int64(123)), defaultConst.Value)

	t.Run("default_validation_collation", func(t *testing.T) {
		asciiTbl := tbl.Clone()
		asciiTbl.Columns[0].FieldType = *types.NewFieldTypeWithCollation(mysql.TypeVarchar, "ascii_bin", 36)
		for _, tc := range []struct {
			sql, charset string
		}{
			{"concat(default(id), _utf8mb4'中')", charset.CharsetUTF8MB4},
			{"concat(_utf8mb4'中', default(id))", charset.CharsetUTF8MB4},
			{"concat(default(id), _latin1'é')", charset.CharsetLatin1},
			{"concat(_latin1'é', default(id))", charset.CharsetLatin1},
			{"concat(default(id), _latin1'b')", charset.CharsetLatin1},
			{"concat(_latin1'b', default(id))", charset.CharsetLatin1},
		} {
			runtimeExpr, err := buildExpr(t, newCollationCtx, tc.sql, expression.WithTableInfo("", asciiTbl))
			require.NoError(t, err)
			validationExpr, err := buildExpr(t, newCollationCtx, tc.sql, expression.WithTableInfo("", asciiTbl), expression.WithDefaultExprValidation())
			require.NoError(t, err)
			require.Equal(t, tc.charset, validationExpr.GetType(evalCtx).GetCharset())
			require.Equal(t, runtimeExpr.GetType(evalCtx).GetCollate(), validationExpr.GetType(evalCtx).GetCollate())
		}
	})

	t.Run("utf8mb4_default_repertoire", func(t *testing.T) {
		for _, tc := range []struct {
			name, defaultValue string
			repertoire         expression.Repertoire
		}{
			{"uuid", "uuid()", expression.ASCII},
			{"parenthesized_uuid", "((UuId()))", expression.ASCII},
			{"rand", "rand(1)", expression.ASCII},
			{"ascii_replace", "replace(upper(uuid()), '-', '')", expression.ASCII},
			{"date_month", "date_format(now(), '%Y-%m')", expression.ASCII},
			{"date_day", "date_format(now(), '%Y-%m-%d')", expression.ASCII},
			{"str_to_date", "str_to_date('1980-01-01', '%Y-%m-%d')", expression.ASCII},
			{"str_to_datetime", "str_to_date('1980-01-01 12:34:56', '%Y-%m-%d %H:%i:%s')", expression.ASCII},
			{"str_to_time", "str_to_date('12:34:56', '%H:%i:%s')", expression.ASCII},
			{"str_to_date_unicode_input", "str_to_date('1980年01月01日', '%Y年%m月%d日')", expression.ASCII},
			{"datetime_dots", "date_format(now(), '%Y-%m-%d %H.%i.%s')", expression.ASCII},
			{"datetime_colons", "date_format(now(), '%Y-%m-%d %H:%i:%s')", expression.ASCII},
			{"ascii_convert", "replace(convert(upper(uuid()) using UTF8MB4), '-', '')", expression.ASCII},
			{"ascii_json", "json_quote('a')", expression.ASCII},
			{"ascii_converted_json", "json_quote(convert('a' using latin1))", expression.ASCII},
			{"empty_json_array", "json_array()", expression.ASCII},
			{"empty_json_object", "json_object()", expression.ASCII},
			{"numeric_json_array", "json_array(1, 2.5)", expression.ASCII},
			{"ascii_json_array", "json_array('a', 1, true, null)", expression.ASCII},
			{"ascii_json_object", "json_object('key', 1, 'value', 'a')", expression.ASCII},
			{"nested_ascii_json", "json_array(json_object('key', json_array(1, 'a')))", expression.ASCII},
			{"escaped_ascii_json", "json_object('a\"b', 'c\\nd')", expression.ASCII},
			{"unicode_replace", "replace(upper(uuid()), '-', '中')", expression.UNICODE},
			{"unicode_convert", "replace(convert(upper(uuid()) using utf8mb4), '-', '中')", expression.UNICODE},
			{"unicode_date_format", "date_format(now(), '中%Y')", expression.UNICODE},
			{"unknown_json_argument", "json_quote(user())", expression.UNICODE},
			{"unicode_json", "json_quote('中')", expression.UNICODE},
			{"unicode_converted_json", "json_quote(convert('中' using utf8mb4))", expression.UNICODE},
			{"unicode_json_array", "json_array('中')", expression.UNICODE},
			{"unicode_json_object_key", "json_object('中', 1)", expression.UNICODE},
			{"unicode_json_object_value", "json_object('key', '中')", expression.UNICODE},
			{"nested_unicode_json", "json_array(json_object('key', '中'))", expression.UNICODE},
			{"unknown_json_array", "json_array(user())", expression.UNICODE},
			{"unknown_json_object", "json_object('key', user())", expression.UNICODE},
			{"invalid_json_object_arity", "json_object('key')", expression.UNICODE},
			{"unsupported_conversion", "json_quote(convert('a' using utf16))", expression.UNICODE},
			{"binary_uuid", "uuid_to_bin(uuid())", expression.UNICODE},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defaultTbl := tbl.Clone()
				col := defaultTbl.Columns[0]
				col.FieldType = *types.NewFieldTypeWithCollation(mysql.TypeVarchar, "utf8mb4_bin", 64)
				col.DefaultValue = tc.defaultValue
				placeholder, err := buildExpr(t, newCollationCtx, "default(id)", expression.WithTableInfo("", defaultTbl), expression.WithDefaultExprValidation())
				require.NoError(t, err)
				require.Equal(t, &col.FieldType, placeholder.GetType(evalCtx))
				require.Equal(t, expression.ConstNone, placeholder.ConstLevel())
				require.Equal(t, expression.CoercibilityCoercible, placeholder.Coercibility())
				require.Equal(t, tc.repertoire, placeholder.Repertoire())

				for _, sql := range []string{
					"concat(default(id), _latin1'b' collate latin1_bin)",
					"concat(_latin1'b' collate latin1_bin, default(id))",
				} {
					validationExpr, validationErr := buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl), expression.WithDefaultExprValidation())
					if tc.repertoire == expression.UNICODE {
						require.ErrorContains(t, validationErr, "Illegal mix of collations")
						continue
					}
					runtimeExpr, runtimeErr := buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl), expression.WithDisableConstantFolding())
					require.NoError(t, runtimeErr)
					require.NoError(t, validationErr)
					require.Equal(t, charset.CharsetLatin1, validationExpr.GetType(evalCtx).GetCharset())
					require.Equal(t, runtimeExpr.GetType(evalCtx).GetCollate(), validationExpr.GetType(evalCtx).GetCollate())
				}
			})
		}
	})

	t.Run("gbk_default_repertoire", func(t *testing.T) {
		for _, expressionDefault := range []bool{false, true} {
			defaultTbl := tbl.Clone()
			col := defaultTbl.Columns[0]
			col.FieldType = *types.NewFieldTypeWithCollation(mysql.TypeVarchar, "gbk_bin", 36)
			col.DefaultIsExpr = expressionDefault
			col.DefaultValue = "a"
			if expressionDefault {
				col.DefaultValue = "uuid()"
			}
			for _, sql := range []string{
				"concat(default(id), _latin1'b')",
				"concat(_latin1'b', default(id))",
			} {
				runtimeExpr, err := buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl), expression.WithDisableConstantFolding())
				require.NoError(t, err)
				validationExpr, err := buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl), expression.WithDefaultExprValidation())
				require.NoError(t, err)
				require.Equal(t, charset.CharsetGBK, runtimeExpr.GetType(evalCtx).GetCharset())
				require.Equal(t, charset.CollationGBKBin, runtimeExpr.GetType(evalCtx).GetCollate())
				require.Equal(t, runtimeExpr.GetType(evalCtx).GetCharset(), validationExpr.GetType(evalCtx).GetCharset())
				require.Equal(t, runtimeExpr.GetType(evalCtx).GetCollate(), validationExpr.GetType(evalCtx).GetCollate())
			}
			for _, sql := range []string{
				"concat(default(id) collate gbk_bin, _latin1'b' collate latin1_bin)",
				"concat(_latin1'b' collate latin1_bin, default(id) collate gbk_bin)",
			} {
				_, err := buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl))
				require.ErrorContains(t, err, "Illegal mix of collations")
				_, err = buildExpr(t, newCollationCtx, sql, expression.WithTableInfo("", defaultTbl), expression.WithDefaultExprValidation())
				require.ErrorContains(t, err, "Illegal mix of collations")
			}
		}
	})

	// WithCastExprTo
	expr, err = buildExpr(t, ctx, "1+2+3")
	require.NoError(t, err)
	require.Equal(t, mysql.TypeLonglong, expr.GetType(evalCtx).GetType())
	castTo := types.NewFieldType(mysql.TypeVarchar)
	expr, err = buildExpr(t, ctx, "1+2+3", expression.WithCastExprTo(castTo))
	require.NoError(t, err)
	require.Equal(t, mysql.TypeVarchar, expr.GetType(evalCtx).GetType())
	v, err := expr.Eval(evalCtx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, types.KindString, v.Kind())
	require.Equal(t, "6", v.GetString())

	// param marker
	params := variable.NewPlanCacheParamList()
	params.Append(types.NewIntDatum(5))
	evalCtx = evalCtx.Apply(exprstatic.WithParamList(params))
	ctx = ctx.Apply(exprstatic.WithEvalCtx(evalCtx))
	expr, err = buildExpr(t, ctx, "a + ?", expression.WithTableInfo("", tbl))
	require.NoError(t, err)
	require.Equal(t, mysql.TypeLonglong, expr.GetType(evalCtx).GetType())
	v, err = expr.Eval(evalCtx, chunk.MutRowFromValues(1, 2, 3).ToRow())
	require.NoError(t, err)
	require.Equal(t, types.KindInt64, v.Kind())
	require.Equal(t, int64(7), v.GetInt64())

	// user variable write needs required option
	_, err = buildExpr(t, ctx, "@a := 1")
	require.EqualError(t, err, "rewriting user variable requires 'OptPropSessionVars' in evalCtx")

	// reading user var
	vars := variable.NewSessionVars(nil)
	vars.TimeZone = evalCtx.Location()
	vars.StmtCtx.SetTimeZone(vars.Location())
	evalCtx = evalCtx.Apply(exprstatic.WithUserVarsReader(vars.GetSessionVars().UserVars))
	ctx = ctx.Apply(exprstatic.WithEvalCtx(evalCtx))
	vars.SetUserVarVal("a", types.NewStringDatum("abc"))
	getVarExpr, err := buildExpr(t, ctx, "@a")
	require.NoError(t, err)
	v, err = getVarExpr.Eval(evalCtx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, types.KindString, v.Kind())
	require.Equal(t, "abc", v.GetString())

	// writing user var
	evalCtx = evalCtx.Apply(exprstatic.WithOptionalProperty(expropt.NewSessionVarsProvider(vars)))
	ctx = ctx.Apply(exprstatic.WithEvalCtx(evalCtx))
	expr, err = buildExpr(t, ctx, "@a := 'def'")
	require.NoError(t, err)
	v, err = expr.Eval(evalCtx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, types.KindString, v.Kind())
	require.Equal(t, "def", v.GetString())
	v, err = getVarExpr.Eval(evalCtx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, types.KindString, v.Kind())
	require.Equal(t, "def", v.GetString())

	// should report error for default expr when source table not provided
	_, err = buildExpr(t, ctx, "default(b)", expression.WithInputSchemaAndNames(schema, names, nil))
	require.EqualError(t, err, "Unsupported expr *ast.DefaultExpr when source table not provided")

	// subquery not supported
	_, err = buildExpr(t, ctx, "a + (select b from t)", expression.WithTableInfo("", tbl))
	require.EqualError(t, err, "planCtx is required when rewriting node: '*ast.SubqueryExpr'")

	// system variables are not supported
	_, err = buildExpr(t, ctx, "@@tidb_enable_async_commit")
	require.EqualError(t, err, "planCtx is required when rewriting node: '*ast.VariableExpr', accessing system variable requires plan context")
	_, err = buildExpr(t, ctx, "@@global.tidb_enable_async_commit")
	require.EqualError(t, err, "planCtx is required when rewriting node: '*ast.VariableExpr', accessing system variable requires plan context")
}

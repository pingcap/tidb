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

package executor

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestStatementRUExprWork(t *testing.T) {
	ctx := mock.NewContext().GetExprCtx()
	intType := types.NewFieldType(mysql.TypeLonglong)
	intCol := &expression.Column{RetType: intType}
	textCol := &expression.Column{RetType: types.NewFieldType(mysql.TypeVarString)}
	fn := func(name string, tp *types.FieldType, args ...expression.Expression) expression.Expression {
		result, err := expression.NewFunctionBase(ctx, name, tp, args...)
		require.NoError(t, err)
		return result
	}
	assertBase := func(expr expression.Expression, want float64) {
		t.Helper()
		var work statementRUExprWork
		require.True(t, work.addExpr(expr, true))
		require.Equal(t, want, work.base)
	}
	assertBase(intCol, 1)
	assertBase(fn(ast.GT, intType, intCol, intCol), 1)
	assertBase(fn(ast.GT, intType, fn(ast.Plus, intType, intCol, intCol), intCol), 2)
	assertBase(fn(ast.UnaryNot, intType, fn(ast.LogicAnd, intType, intCol, intCol)), 2)
	inArgs := []expression.Expression{intCol}
	for i := range 1000 {
		inArgs = append(inArgs, &expression.Constant{Value: types.NewIntDatum(int64(i)), RetType: intType})
	}
	in := fn(ast.In, intType, inArgs...).(*expression.ScalarFunction)
	require.True(t, in.HasLeafOnlyInList())
	require.True(t, in.Clone().(*expression.ScalarFunction).HasLeafOnlyInList())
	assertBase(in, 1)

	md5 := fn(ast.MD5, textCol.RetType, textCol)
	literal := &expression.Constant{Value: types.NewStringDatum("abc"), RetType: textCol.RetType}
	constHash := fn(ast.MD5, textCol.RetType, literal)
	for _, tc := range []struct {
		rhs          expression.Expression
		leafOnlyList bool
		hashes       float64
	}{
		{literal, true, 1},
		{textCol, true, 1},
		{&expression.CorrelatedColumn{Column: *textCol, Data: &literal.Value}, true, 1},
		{md5, false, 2},
		{constHash, false, 2},
		{&expression.Constant{RetType: textCol.RetType, DeferredExpr: constHash}, false, 2},
	} {
		in := fn(ast.In, intType, md5, literal, tc.rhs).(*expression.ScalarFunction)
		require.Equal(t, tc.leafOnlyList, in.HasLeafOnlyInList())
		resolved, err := in.ResolveIndices(expression.NewSchema(textCol))
		require.NoError(t, err)
		require.Equal(t, tc.leafOnlyList, resolved.(*expression.ScalarFunction).HasLeafOnlyInList())
		work := statementRUExprWork{evaluateDeferred: true}
		require.True(t, work.addExpr(resolved, true))
		require.Equal(t, tc.hashes, work.ExprHash)
		require.Equal(t, 1+tc.hashes, work.base)
	}
	// Projection elimination may substitute an expression for a cloned column.
	// Duplicate literals are removed before the column index is recorded.
	rewritten := fn(ast.In, intType, textCol, literal, literal, textCol).Clone().(*expression.ScalarFunction)
	require.Len(t, rewritten.GetArgs(), 3)
	require.True(t, rewritten.HasLeafOnlyInList())
	rewritten.GetArgs()[2] = md5
	require.False(t, rewritten.HasLeafOnlyInList())
	var rewrittenWork statementRUExprWork
	require.True(t, rewrittenWork.addExpr(rewritten, true))
	require.Equal(t, float64(1), rewrittenWork.ExprHash)
	require.Equal(t, float64(2), rewrittenWork.base)

	for _, tc := range []struct {
		name string
		want ruv2.ExprUnits
	}{
		{ast.Ilike, ruv2.ExprUnits{ExprLike: 1}},
		{ast.JSONSumCrc32, ruv2.ExprUnits{ExprJSON: 1}},
		{ast.RegexpLike, ruv2.ExprUnits{ExprRegexp: 1}},
		{ast.SM3, ruv2.ExprUnits{ExprHash: 1}},
	} {
		var work statementRUExprWork
		work.addFunction(tc.name)
		require.Equal(t, statementRUExprWork{base: 1, ExprUnits: tc.want}, work)
	}

	desc := &aggregation.AggFuncDesc{}
	desc.Name, desc.Args = ast.AggFuncGroupConcat, []expression.Expression{textCol}
	agg := &physicalop.BasePhysicalAgg{AggFuncs: []*aggregation.AggFuncDesc{desc}}
	for _, by := range []expression.Expression{textCol, md5} {
		desc.OrderByItems = []*plannerutil.ByItems{{Expr: by}}
		var work statementRUExprWork
		require.True(t, work.addAgg(agg))
		if by == textCol {
			require.Equal(t, statementRUExprWork{base: 1}, work)
		} else {
			require.Equal(t, float64(2), work.base)
			require.Equal(t, float64(1), work.ExprHash)
		}
	}
	window := &physicalop.PhysicalWindow{WindowFuncDescs: []*aggregation.WindowFuncDesc{{}}}
	window.WindowFuncDescs[0].Name = ast.WindowFuncRowNumber
	var work statementRUExprWork
	require.True(t, work.addWindow(window))
	require.Equal(t, float64(1), work.base)

	for _, invalid := range []expression.Expression{nil, (*expression.Column)(nil), (*expression.ScalarFunction)(nil), &expression.ScalarFunction{}} {
		require.False(t, work.addExpr(invalid, true))
	}
}

func TestStatementRUJSONCast(t *testing.T) {
	ctx := mock.NewContext().GetExprCtx()
	for _, tc := range []struct {
		name                        string
		tp                          byte
		binary, param, disableParse bool
		want                        float64
	}{
		{name: "text", tp: mysql.TypeVarString, want: 1},
		{name: "binary", tp: mysql.TypeVarString, binary: true, want: 1},
		{name: "integer", tp: mysql.TypeLonglong},
		{name: "bound parameter", tp: mysql.TypeVarString, param: true, want: 1},
		{name: "wrap text", tp: mysql.TypeVarString, disableParse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tp := types.NewFieldType(tc.tp)
			if tc.binary {
				tp.SetCollate(charset.CollationBin)
			}
			arg := &expression.Constant{RetType: tp, Value: types.NewStringDatum("1")}
			target := types.NewFieldType(mysql.TypeJSON)
			target.AddFlag(mysql.ParseToJSONFlag)
			cast := expression.BuildCastFunction(ctx, arg, target)
			if tc.param {
				// Runtime binding is unavailable to the plan walker.
				arg.ParamMarker = &expression.ParamMarker{}
			}
			if tc.disableParse {
				expression.DisableParseJSONFlag4Expr(ctx.GetEvalCtx(), cast)
			}
			var work statementRUExprWork
			require.True(t, work.addExpr(cast, true))
			require.Equal(t, float64(1), work.base)
			require.Equal(t, tc.want, work.ExprJSON)
		})
	}
}

func BenchmarkStatementRUInList(b *testing.B) {
	ctx := mock.NewContext().GetExprCtx()
	tp := types.NewFieldType(mysql.TypeLonglong)
	col := &expression.Column{RetType: tp}
	for _, tc := range []struct {
		name    string
		columns int
	}{
		{"constants", 0},
		{"mixed", 1},
		{"columns", 10000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			args := []expression.Expression{col}
			for i := range 10000 - tc.columns {
				args = append(args, &expression.Constant{Value: types.NewIntDatum(int64(i)), RetType: tp})
			}
			for range tc.columns {
				args = append(args, col)
			}
			in, err := expression.NewFunctionBase(ctx, ast.In, tp, args...)
			require.NoError(b, err)
			resolved, err := in.ResolveIndices(expression.NewSchema(col))
			require.NoError(b, err)
			b.ReportAllocs()
			for b.Loop() {
				var work statementRUExprWork
				if !work.addExpr(resolved, true) || work.base != 1 {
					b.Fatal(work)
				}
			}
		})
	}
}

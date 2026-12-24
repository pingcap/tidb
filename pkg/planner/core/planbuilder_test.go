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

package core

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"unsafe"

	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
)

type visit struct {
	a1  unsafe.Pointer
	a2  unsafe.Pointer
	typ reflect.Type
}

func TestShow(t *testing.T) {
	node := &ast.ShowStmt{}
	tps := []ast.ShowStmtType{
		ast.ShowBinlogStatus,
		ast.ShowEngines,
		ast.ShowDatabases,
		ast.ShowTables,
		ast.ShowTableStatus,
		ast.ShowColumns,
		ast.ShowWarnings,
		ast.ShowCharset,
		ast.ShowVariables,
		ast.ShowStatus,
		ast.ShowCollation,
		ast.ShowCreateTable,
		ast.ShowCreateUser,
		ast.ShowGrants,
		ast.ShowTriggers,
		ast.ShowProcedureStatus,
		ast.ShowIndex,
		ast.ShowProcessList,
		ast.ShowCreateDatabase,
		ast.ShowEvents,
		ast.ShowMasterStatus,
		ast.ShowBackups,
		ast.ShowRestores,
		ast.ShowStorageClassTransitions,
	}
	for _, tp := range tps {
		node.Tp = tp
		schema, _ := buildShowSchema(node, false, false)
		for _, col := range schema.Columns {
			require.Greater(t, col.RetType.GetFlen(), 0)
		}
	}

	node.Tp = ast.ShowStorageClassTransitions
	schema, names := buildShowSchema(node, false, false)
	datetimeColumns := 0
	for i, name := range names {
		if name.ColName.O != "START_TIME" && name.ColName.O != "LAST_UPDATE_TIME" {
			continue
		}
		datetimeColumns++
		require.Equal(t, mysql.TypeDatetime, schema.Columns[i].RetType.GetType())
		require.Equal(t, 26, schema.Columns[i].RetType.GetFlen())
		require.Equal(t, types.MaxFsp, schema.Columns[i].RetType.GetDecimal())
	}
	require.Equal(t, 2, datetimeColumns)
}

func TestGetPathByIndexName(t *testing.T) {
	tblInfo := &model.TableInfo{
		Indices:    make([]*model.IndexInfo, 0),
		PKIsHandle: true,
	}

	accessPath := []*util.AccessPath{
		{IsIntHandlePath: true},
		{Index: &model.IndexInfo{Name: ast.NewCIStr("idx")}},
		genTiFlashPath(tblInfo),
	}

	path := getPathByIndexName(accessPath, ast.NewCIStr("idx"), tblInfo)
	require.NotNil(t, path)
	require.Equal(t, accessPath[1], path)

	// "id" is a prefix of "idx"
	path = getPathByIndexName(accessPath, ast.NewCIStr("id"), tblInfo)
	require.NotNil(t, path)
	require.Equal(t, accessPath[1], path)

	path = getPathByIndexName(accessPath, ast.NewCIStr("primary"), tblInfo)
	require.NotNil(t, path)
	require.Equal(t, accessPath[0], path)

	path = getPathByIndexName(accessPath, ast.NewCIStr("not exists"), tblInfo)
	require.Nil(t, path)

	tblInfo = &model.TableInfo{
		Indices:    make([]*model.IndexInfo, 0),
		PKIsHandle: false,
	}

	path = getPathByIndexName(accessPath, ast.NewCIStr("primary"), tblInfo)
	require.Nil(t, path)

	t.Run("ignore exact and prefix-resolved long index without removing shorter sibling", func(t *testing.T) {
		shortPath := &util.AccessPath{Index: &model.IndexInfo{Name: ast.NewCIStr("idx_contract_sys_no")}}
		longPath := &util.AccessPath{Index: &model.IndexInfo{Name: ast.NewCIStr("idx_contract_sys_no_delete_flag")}}
		paths := []*util.AccessPath{shortPath, longPath}

		tblInfo := &model.TableInfo{
			Indices: []*model.IndexInfo{shortPath.Index, longPath.Index},
		}

		ignored := []*util.AccessPath{getPathByIndexName(paths, ast.NewCIStr("idx_contract_sys_no_delete_flag"), tblInfo)}
		require.Same(t, longPath, ignored[0])
		remained := removeIgnoredPaths(paths, ignored)
		require.Len(t, remained, 1)
		require.Same(t, shortPath, remained[0])

		ignored = []*util.AccessPath{getPathByIndexName(paths, ast.NewCIStr("idx_contract_sys_no_delete"), tblInfo)}
		require.Same(t, longPath, ignored[0])
		remained = removeIgnoredPaths(paths, ignored)
		require.Len(t, remained, 1)
		require.Same(t, shortPath, remained[0])

		ignored = []*util.AccessPath{getPathByIndexName(paths, ast.NewCIStr("Idx_Contract_Sys_No_Delete_Flag"), tblInfo)}
		require.Same(t, longPath, ignored[0])
		remained = removeIgnoredPaths(paths, ignored)
		require.Len(t, remained, 1)
		require.Same(t, shortPath, remained[0])
	})
}

func TestRewriterPool(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))

	// Make sure PlanBuilder.getExpressionRewriter() provides clean rewriter from pool.
	// First, pick one rewriter from the pool and make it dirty.
	builder.rewriterCounter++
	dirtyRewriter := builder.getExpressionRewriter(context.TODO(), nil)
	dirtyRewriter.asScalar = true
	dirtyRewriter.planCtx.aggrMap = make(map[*ast.AggregateFuncExpr]int)
	dirtyRewriter.preprocess = func(ast.Node) ast.Node { return nil }
	dirtyRewriter.planCtx.insertPlan = &physicalop.Insert{}
	dirtyRewriter.disableFoldCounter = 1
	dirtyRewriter.ctxStack = make([]expression.Expression, 2)
	dirtyRewriter.ctxNameStk = make([]*types.FieldName, 2)
	builder.rewriterCounter--
	// Then, pick again and check if it's cleaned up.
	builder.rewriterCounter++
	cleanRewriter := builder.getExpressionRewriter(context.TODO(), nil)
	require.Equal(t, dirtyRewriter, cleanRewriter)
	require.Equal(t, false, cleanRewriter.asScalar)
	require.Nil(t, cleanRewriter.planCtx.aggrMap)
	require.Nil(t, cleanRewriter.preprocess)
	require.Nil(t, cleanRewriter.planCtx.insertPlan)
	require.Zero(t, cleanRewriter.disableFoldCounter)
	require.Len(t, cleanRewriter.ctxStack, 0)
	builder.rewriterCounter--
}

func TestGetInsertColExprDeepCopiesValueExprFieldType(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))

	valueExpr, ok := ast.NewValueExpr(1, "", "").(*driver.ValueExpr)
	require.True(t, ok)
	valueExpr.Type.AddFlag(mysql.NotNullFlag)

	col := &table.Column{
		ColumnInfo: &model.ColumnInfo{
			Name:      ast.NewCIStr("a"),
			FieldType: *types.NewFieldType(mysql.TypeLonglong),
		},
	}
	expr, err := builder.getInsertColExpr(context.TODO(), &physicalop.Insert{}, nil, col, valueExpr, nil)
	require.NoError(t, err)

	constExpr, ok := expr.(*expression.Constant)
	require.True(t, ok)
	require.NotSame(t, valueExpr.GetType(), constExpr.RetType)
	require.Equal(t, mysql.TypeLonglong, valueExpr.Type.GetType())
	require.True(t, mysql.HasNotNullFlag(valueExpr.Type.GetFlag()))

	constExpr.RetType.SetType(mysql.TypeString)
	constExpr.RetType.DelFlag(mysql.NotNullFlag)

	require.Equal(t, mysql.TypeLonglong, valueExpr.Type.GetType())
	require.True(t, mysql.HasNotNullFlag(valueExpr.Type.GetFlag()))
}

func TestDisableFold(t *testing.T) {
	// Functions like BENCHMARK() shall not be folded into result 0,
	// but normal outer function with constant args should be folded.
	// Types of expression and first layer of args will be validated.
	cases := []struct {
		SQL      string
		Expected expression.Expression
		Args     []expression.Expression
	}{
		{`select sin(length("abc"))`, &expression.Constant{}, nil},
		{`select benchmark(3, sin(123))`, &expression.ScalarFunction{}, []expression.Expression{
			&expression.Constant{},
			&expression.ScalarFunction{},
		}},
		{`select pow(length("abc"), benchmark(3, sin(123)))`, &expression.ScalarFunction{}, []expression.Expression{
			&expression.Constant{},
			&expression.ScalarFunction{},
		}},
	}

	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	for _, c := range cases {
		st, err := parser.New().ParseOneStmt(c.SQL, "", "")
		require.NoError(t, err)
		stmt := st.(*ast.SelectStmt)
		expr := stmt.Fields.Fields[0].Expr

		builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))
		builder.rewriterCounter++
		rewriter := builder.getExpressionRewriter(context.TODO(), nil)
		require.NotNil(t, rewriter)
		require.Equal(t, 0, rewriter.disableFoldCounter)
		rewrittenExpression, _, err := rewriteExprNode(rewriter, expr, true)
		require.NoError(t, err)
		require.Equal(t, 0, rewriter.disableFoldCounter)
		builder.rewriterCounter--

		require.IsType(t, c.Expected, rewrittenExpression)
		for i, expectedArg := range c.Args {
			rewrittenArg := expression.GetFuncArg(rewrittenExpression, i)
			require.IsType(t, expectedArg, rewrittenArg)
		}
	}
}

func TestRewriteFTSMatchWordParserOptions(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}
	originalMode := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Starter))
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})

	column := &expression.Column{
		ID:       11,
		UniqueID: 21,
		RetType:  types.NewFieldType(mysql.TypeVarchar),
	}
	tests := []struct {
		name           string
		sql            string
		expectedFields []expression.QueryField
		errMsg         string
	}{
		{
			name: "dedicated syntax with parser selectors",
			sql:  "select fts_match_word('hello', col1 WITH PARSER STANDARD, col1 WITH PARSER NGRAM)",
			expectedFields: []expression.QueryField{
				{ColID: column.ID, IndexField: string(ast.FullTextParserTypeStandardV1)},
				{ColID: column.ID, IndexField: string(ast.FullTextParserTypeNgramV1)},
			},
		},
		{
			name: "quoted legacy function name",
			sql:  "select `fts_match_word`('hello', col1)",
			expectedFields: []expression.QueryField{
				{ColID: column.ID},
			},
		},
		{
			name:   "quoted function cannot supply the internal parser argument",
			sql:    "select `fts_match_word`('hello', col1, 'STANDARD_V1')",
			errMsg: "FTS_MATCH_WORD fields must be columns",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := mock.NewContext()
			stmt, err := parser.New().ParseOneStmt(test.sql, "", "")
			require.NoError(t, err)
			call := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr

			builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))
			builder.rewriterCounter++
			rewriter := builder.getExpressionRewriter(context.TODO(), nil)
			rewriter.preserveMaskingDependencies = true
			rewriter.schema = expression.NewSchema(column)
			rewriter.names = types.NameSlice{&types.FieldName{ColName: ast.NewCIStr("col1")}}
			rewritten, _, err := rewriteExprNode(rewriter, call, true)
			builder.rewriterCounter--
			if test.errMsg != "" {
				require.ErrorContains(t, err, test.errMsg)
				return
			}
			require.NoError(t, err)

			info := expression.InterpretFullTextSearchExpr(rewritten)
			require.NotNil(t, info)
			require.Equal(t, test.expectedFields, info.Clause.Fields)
			require.Len(t, info.Columns, len(test.expectedFields))
			for _, rewrittenColumn := range info.Columns {
				require.Same(t, column, rewrittenColumn)
			}

			// Masking rebuilds from the arguments recorded before type inference.
			require.NotNil(t, builder.maskingSources)
			replacement := column.Clone().(*expression.Column)
			replacement.UniqueID++
			failed, rebuilt, err := expression.ColumnSubstituteAllFromSource(ctx.GetExprCtx(), rewritten, rewriter.schema, []expression.Expression{replacement})
			require.NoError(t, err)
			require.False(t, failed)
			rebuiltInfo := expression.InterpretFullTextSearchExpr(rebuilt)
			require.NotNil(t, rebuiltInfo)
			require.Equal(t, test.expectedFields, rebuiltInfo.Clause.Fields)
			for _, field := range rebuiltInfo.Columns {
				require.Same(t, replacement, field)
			}
		})
	}
}

func TestInsertOnDuplicateUpdateReusesCommonSubExpressions(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()

	rewritePair := func(enableOnDuplicateExpressionReuse bool, firstExprSQL, secondExprSQL string) (*physicalop.Insert, expression.Expression, expression.Expression) {
		ctx.GetSessionVars().EnableOnDuplicateExprReuse = enableOnDuplicateExpressionReuse

		colNames := []string{"c1", "c2", "c3"}
		cols := make([]*expression.Column, 0, len(colNames))
		names := make(types.NameSlice, 0, len(colNames))
		for i, name := range colNames {
			cols = append(cols, &expression.Column{
				RetType:  types.NewFieldType(mysql.TypeLonglong),
				ID:       int64(i + 1),
				UniqueID: int64(i + 1),
				Index:    i,
				OrigName: name,
			})
			names = append(names, &types.FieldName{ColName: ast.NewCIStr(name)})
		}
		schema := expression.NewSchema(cols...)

		insertPlan := physicalop.Insert{
			TableSchema:                       schema,
			TableColNames:                     names,
			Schema4OnDuplicate:                schema,
			Names4OnDuplicate:                 names,
			OnDuplicateExpressionReuseEnabled: enableOnDuplicateExpressionReuse,
		}.Init(ctx)
		mockTablePlan := logicalop.LogicalTableDual{}.Init(ctx, 0)
		mockTablePlan.SetSchema(schema)
		mockTablePlan.SetOutputNames(names)

		parseExpr := func(exprSQL string) ast.ExprNode {
			stmt, err := parser.New().ParseOneStmt("select "+exprSQL, "", "")
			require.NoError(t, err)
			return stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
		}

		builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))
		var onDupMemo *onDuplicateExprMemo
		if ctx.GetSessionVars().EnableOnDuplicateExprReuse {
			onDupMemo = newOnDuplicateExprMemo()
		}
		expr1, err := builder.rewriteInsertOnDuplicateUpdate(
			context.Background(),
			parseExpr(firstExprSQL),
			mockTablePlan,
			insertPlan,
			onDupMemo,
		)
		require.NoError(t, err)
		expr2, err := builder.rewriteInsertOnDuplicateUpdate(
			context.Background(),
			parseExpr(secondExprSQL),
			mockTablePlan,
			insertPlan,
			onDupMemo,
		)
		require.NoError(t, err)

		require.Same(t, ctx.GetExprCtx(), builder.rewriterPool[0].sctx)
		insertPlan.OnDuplicate = []*expression.Assignment{
			{Col: cols[0], ColName: names[0].ColName, Expr: expr1},
			{Col: cols[1], ColName: names[1].ColName, Expr: expr2},
		}
		return insertPlan, expr1, expr2
	}

	const firstExprSQL = "if(values(c1) is not null and c2 = 1, values(c1), c1)"
	const secondExprSQL = "if(values(c1) is not null and c2 = 1, values(c2), c2)"
	t.Run("enabled", func(t *testing.T) {
		insertPlan, expr1, expr2 := rewritePair(true, firstExprSQL, secondExprSQL)
		cond1 := expr1.(*expression.ScalarFunction).GetArgs()[0]
		cond2 := expr2.(*expression.ScalarFunction).GetArgs()[0]
		require.Same(t, cond1, cond2)

		require.NoError(t, insertPlan.ResolveIndices())
		require.Same(t, expr1, insertPlan.OnDuplicate[0].Expr)
		require.Same(t, expr2, insertPlan.OnDuplicate[1].Expr)

		resolvedCond1 := insertPlan.OnDuplicate[0].Expr.(*expression.ScalarFunction).GetArgs()[0]
		resolvedCond2 := insertPlan.OnDuplicate[1].Expr.(*expression.ScalarFunction).GetArgs()[0]
		require.Same(t, resolvedCond1, resolvedCond2)
	})

	t.Run("disabled", func(t *testing.T) {
		insertPlan, expr1, expr2 := rewritePair(false, firstExprSQL, secondExprSQL)
		cond1 := expr1.(*expression.ScalarFunction).GetArgs()[0]
		cond2 := expr2.(*expression.ScalarFunction).GetArgs()[0]
		require.NotSame(t, cond1, cond2)

		require.NoError(t, insertPlan.ResolveIndices())
		require.Same(t, expr1, insertPlan.OnDuplicate[0].Expr)
		require.Same(t, expr2, insertPlan.OnDuplicate[1].Expr)

		resolvedCond1 := insertPlan.OnDuplicate[0].Expr.(*expression.ScalarFunction).GetArgs()[0]
		resolvedCond2 := insertPlan.OnDuplicate[1].Expr.(*expression.ScalarFunction).GetArgs()[0]
		require.NotSame(t, resolvedCond1, resolvedCond2)
	})

	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reordered columns/reuse=%t", reuse), func(t *testing.T) {
			p, expr1, expr2 := rewritePair(reuse, "abs(c2) + abs(c1)", "abs(c2) - abs(c1)")
			cols := p.TableSchema.Columns
			p.Schema4OnDuplicate = expression.NewSchema(cols[0], cols[2], cols[1])
			// Generated columns can use the same expression against the table schema.
			p.GenCols.Exprs = []expression.Expression{expr1}

			require.NoError(t, p.ResolveIndices())
			require.Same(t, expr1, p.GenCols.Exprs[0])
			for i, original := range []expression.Expression{expr1, expr2} {
				resolved := p.OnDuplicate[i].Expr
				require.NotSame(t, original, resolved)
				require.Same(t, expression.GetFuncArg(original, 1), expression.GetFuncArg(resolved, 1))
				before := expression.GetFuncArg(original, 0)
				after := expression.GetFuncArg(resolved, 0)
				require.NotSame(t, before, after)
				require.Equal(t, 1, expression.GetFuncArg(before, 0).(*expression.Column).Index)
				require.Equal(t, 2, expression.GetFuncArg(after, 0).(*expression.Column).Index)
			}
			left := expression.GetFuncArg(p.OnDuplicate[0].Expr, 0)
			right := expression.GetFuncArg(p.OnDuplicate[1].Expr, 0)
			require.Equal(t, reuse, left == right)
		})
	}

	t.Run("missing column", func(t *testing.T) {
		p, expr, _ := rewritePair(false, "c3", "c1")
		expr.(*expression.Column).Index = -1
		p.Schema4OnDuplicate = expression.NewSchema(p.TableSchema.Columns[:2]...)
		require.ErrorContains(t, p.ResolveIndices(), "Can't find column")
	})

	for _, exprSQL := range []string{"random_bytes(32)", "hex(random_bytes(32))"} {
		t.Run(exprSQL, func(t *testing.T) {
			_, expr1, expr2 := rewritePair(true, exprSQL, exprSQL)
			require.IsType(t, &expression.Constant{}, expr1)
			require.IsType(t, &expression.Constant{}, expr2)
			require.NotSame(t, expr1, expr2)
		})
	}
	for _, benchmarkFirst := range []bool{false, true} {
		name := "normal first"
		first, second := "abs(1)", "benchmark(2, abs(1))"
		if benchmarkFirst {
			name = "benchmark first"
			first, second = second, first
		}
		t.Run("fold scope/"+name, func(t *testing.T) {
			_, normal, benchmark := rewritePair(true, first, second)
			if benchmarkFirst {
				normal, benchmark = benchmark, normal
			}
			// Neither scope may consume expressions rewritten in the other scope.
			require.IsType(t, &expression.Constant{}, normal)
			require.IsType(t, &expression.ScalarFunction{}, expression.GetFuncArg(benchmark, 1))
		})
	}
}

func TestInsertOnDuplicateUpdateExpressionReuseComplexityGate(t *testing.T) {
	parseAssignment := func(exprSQL string) *ast.Assignment {
		stmt, err := parser.New().ParseOneStmt("insert into t values (1) on duplicate key update c1 = "+exprSQL, "", "")
		require.NoError(t, err)
		return stmt.(*ast.InsertStmt).OnDuplicate[0]
	}

	require.False(t, hasEnoughOnDuplicateFunctionsForExpressionReuse([]*ast.Assignment{
		parseAssignment("values(c1)"),
		parseAssignment("values(c2)"),
		parseAssignment("values(c3)"),
		parseAssignment("values(c4)"),
		parseAssignment("values(c5)"),
		parseAssignment("values(c6)"),
		parseAssignment("values(c7)"),
	}))
	require.True(t, hasEnoughOnDuplicateFunctionsForExpressionReuse([]*ast.Assignment{
		parseAssignment("if(values(c1) is not null and (c1 <= values(c1) or c1 = '2100-01-01 00:00:00') and values(c2) != 1, values(c3), c3)"),
		parseAssignment("if(values(c1) is not null and (c1 <= values(c1) or c1 = '2100-01-01 00:00:00') and values(c2) != 1, values(c4), c4)"),
	}))
}

func TestOnDuplicateExprMemoBuildKeySkipsSimpleNodes(t *testing.T) {
	parseAssignment := func(exprSQL string) *ast.Assignment {
		stmt, err := parser.New().ParseOneStmt("insert into t values (1) on duplicate key update c1 = "+exprSQL, "", "")
		require.NoError(t, err)
		return stmt.(*ast.InsertStmt).OnDuplicate[0]
	}

	memo := newOnDuplicateExprMemo()
	buildKey := func(exprSQL string) (string, bool) {
		assign := parseAssignment(exprSQL)
		memo.resetPerAssignmentState()
		memo.prepareAssignment(assign.Expr)
		return memo.buildKey(assign.Expr)
	}

	_, ok := buildKey("values(c1)")
	require.False(t, ok)
	_, ok = buildKey("c1")
	require.False(t, ok)
	_, ok = buildKey("1")
	require.False(t, ok)

	key, ok := buildKey("if(c1 > 1, values(c1), c1)")
	require.True(t, ok)
	require.NotEmpty(t, key)
	_, ok = buildKey("if(c1 > ?, values(c1), c1)")
	require.False(t, ok)
}

func TestOnDuplicateExprMemoBuildKeyKeepsSchemaName(t *testing.T) {
	parseAssignment := func(exprSQL string) *ast.Assignment {
		stmt, err := parser.New().ParseOneStmt("insert into t values (1) on duplicate key update c1 = "+exprSQL, "", "")
		require.NoError(t, err)
		return stmt.(*ast.InsertStmt).OnDuplicate[0]
	}

	memo := newOnDuplicateExprMemo()
	buildKey := func(exprSQL string) (string, bool) {
		assign := parseAssignment(exprSQL)
		memo.resetPerAssignmentState()
		memo.prepareAssignment(assign.Expr)
		return memo.buildKey(assign.Expr)
	}

	key1, ok := buildKey("if(d1.t.c > 0, values(c1), c1)")
	require.True(t, ok)
	key2, ok := buildKey("if(d2.t.c > 0, values(c1), c1)")
	require.True(t, ok)
	require.Contains(t, key1, "`d1`.`t`.`c`")
	require.Contains(t, key2, "`d2`.`t`.`c`")
	require.NotEqual(t, key1, key2)
}

func TestOnDuplicateExprMemoBuildKeyUsesNormalizedText(t *testing.T) {
	memo := newOnDuplicateExprMemo()
	for _, tc := range []struct {
		expr, expected string
	}{
		{"collation('x')", "COLLATION('x')"},
		{"collation(_utf8mb4'x')", "COLLATION(_UTF8MB4'x')"},
		{"abs(1)", "ABS(1)"},
		{"abs(1.)", "ABS(1.)"},
		{"abs(1.0)", "ABS(1.0)"},
		{"abs(1e0)", "ABS(1e+00)"},
		{"convert(c1 using utf8mb4)", "CONVERT(`c1` USING 'utf8mb4')"},
		{"date_add(c1, interval 1 day)", "DATE_ADD(`c1`, INTERVAL 1 DAY)"},
		{"extract(day from c1)", "EXTRACT(DAY FROM `c1`)"},
		{"position('a' in c1)", "POSITION('a' IN `c1`)"},
		{"trim(c1)", "TRIM(`c1`)"},
		{"weight_string(c1 as char(5))", "WEIGHT_STRING(`c1` AS CHAR(5))"},
		{"length(b'1')", "LENGTH(b'00000001')"},
		{"hex(_utf8mb4 x'78')", "HEX(_UTF8MB4 x'78')"},
		{"hex(_utf8mb4 b'1')", "HEX(_UTF8MB4 b'00000001')"},
		{"cast(c1 as char charset utf8mb4)", "CAST(`c1` AS CHAR CHARSET UTF8MB4)"},
		{"cast(c1 as binary(5))", "CAST(`c1` AS BINARY(5))"},
		{"cast(c1 as char(5) binary)", "CAST(`c1` AS CHAR(5) BINARY)"},
		{"cast(c1 as char(5) charset binary)", "CAST(`c1` AS CHAR(5) CHARSET BINARY)"},
		{"cast(c1 as binary)", "CAST(`c1` AS CHAR BINARY)"},
		{"cast(c1 as vector(3))", "CAST(`c1` AS VECTOR(3))"},
		{"cast(c1 as vector(4))", "CAST(`c1` AS VECTOR(4))"},
		{" if (c1>1,'x',_utf8mb4'x') ", "IF(`c1` > 1, 'x', _UTF8MB4'x')"},
		{"IF(`c1` > 1, 'x', _UTF8MB4'x')", "IF(`c1` > 1, 'x', _UTF8MB4'x')"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			// The generated text is stable after parsing it again in the same session context.
			for _, exprSQL := range []string{tc.expr, tc.expected} {
				stmt, err := parser.New().ParseOneStmt("select "+exprSQL, "utf8mb4", "utf8mb4_general_ci")
				require.NoError(t, err)
				expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
				memo.resetPerAssignmentState()
				memo.prepareAssignment(expr)
				key, ok := memo.buildKey(expr)
				require.True(t, ok)
				require.Equal(t, tc.expected, key)
			}
		})
	}
}

func TestOnDuplicateExprMemoBuildKeyKeepsSemantics(t *testing.T) {
	memo := newOnDuplicateExprMemo()
	buildKey := func(t *testing.T, exprSQL, collation string) string {
		t.Helper()
		stmt, err := parser.New().ParseOneStmt("select "+exprSQL, "utf8mb4", collation)
		require.NoError(t, err)
		expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
		memo.resetPerAssignmentState()
		memo.prepareAssignment(expr)
		key, ok := memo.buildKey(expr)
		require.True(t, ok)
		return key
	}
	for _, tc := range []struct {
		name, left, right, leftCollation, rightCollation string
	}{
		{"introducer", "collation('x')", "collation(_utf8mb4'x')", "utf8mb4_general_ci", "utf8mb4_general_ci"},
		{"introducer flag", "collation('x')", "collation(_utf8mb4'x')", "utf8mb4_bin", "utf8mb4_bin"},
		{"literal order", "concat('x', _utf8mb4'x')", "concat(_utf8mb4'x', 'x')", "utf8mb4_general_ci", "utf8mb4_general_ci"},
		{"nested literal", "abs(if('a' = 'A', 1, 0))", "abs(if(_utf8mb4'a' = 'A', 1, 0))", "utf8mb4_general_ci", "utf8mb4_general_ci"},
		{"numeric type", "abs(1)", "abs(1.)", "utf8mb4_general_ci", "utf8mb4_general_ci"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := buildKey(t, tc.left, tc.leftCollation)
			right := buildKey(t, tc.right, tc.rightCollation)
			require.NotEqual(t, left, right)
			require.Equal(t, left, buildKey(t, tc.left, tc.leftCollation))
			require.Equal(t, right, buildKey(t, tc.right, tc.rightCollation))
		})
	}
	for _, tc := range []struct {
		name, left, right string
	}{
		{"raw string bytes", "hex('a')", "hex('A')"},
		{"binary literal bytes", "hex(x'010000000000000001')", "hex(x'020000000000000001')"},
		{"bit literal width", "length(b'0000000000000001')", "length(b'1')"},
		{"hex introducer", "collation(_utf8mb4 x'78')", "collation(x'78')"},
		{"bit introducer", "collation(_utf8mb4 b'1')", "collation(b'1')"},
		{"argument boundaries", "concat('ab', 'c')", "concat('a', 'bc')"},
		{"argument count", "concat('a', 'b')", "concat('a', 'b', '')"},
		{"function name", "abs(c1)", "floor(c1)"},
		{"column boundaries", "abs(`d1.t`.`c`)", "abs(`d1`.`t.c`)"},
		{"values column", "abs(values(c1))", "abs(values(c2))"},
		{"binary operator", "c1 + c2", "c1 - c2"},
		{"unary operator", "-c1", "~c1"},
		{"tree shape", "(c1 + c2) * c3", "c1 + (c2 * c3)"},
		{"cast scale", "cast(c1 as decimal(10, 2))", "cast(c1 as decimal(10, 3))"},
		{"cast unsigned", "cast(c1 as signed)", "cast(c1 as unsigned)"},
		{"cast charset", "cast(c1 as char character set utf8mb4)", "cast(c1 as char character set latin1)"},
		{"cast explicit default charset", "cast(c1 as char)", "cast(c1 as char charset utf8mb4)"},
		{"cast binary padding", "cast(c1 as binary(5))", "cast(c1 as char(5) binary)"},
		{"cast explicit binary charset", "cast(c1 as char(5) binary)", "cast(c1 as char(5) charset binary)"},
		{"cast vector dimensions", "cast(c1 as vector(3))", "cast(c1 as vector(4))"},
		{"cast unspecified vector dimensions", "cast(c1 as vector)", "cast(c1 as vector(3))"},
		{"case value", "case when c1 then c2 else c3 end", "case c1 when c2 then c3 end"},
		{"case else", "case when c1 then c2 end", "case when c1 then c2 else null end"},
		{"between negation", "c1 between 1 and 2", "c1 not between 1 and 2"},
		{"null negation", "c1 is null", "c1 is not null"},
		{"truth value", "c1 is true", "c1 is false"},
		{"truth negation", "c1 is true", "c1 is not true"},
		{"in negation", "c1 in (1, 2)", "c1 not in (1, 2)"},
		{"like negation", "c1 like 'a%'", "c1 not like 'a%'"},
		{"explicit backslash", `c1 like 'a%' escape '\\'`, `c1 like 'a%'`},
		{"nested explicit backslash", `if(c1 ilike 'a%' escape '\\', 1, 0)`, `if(c1 ilike 'a%', 1, 0)`},
		{"like kind", "c1 like 'a%'", "c1 ilike 'a%'"},
		{"like escape", "c1 like 'a%' escape '!'", "c1 like 'a%' escape '~'"},
		{"regexp negation", "c1 regexp 'a'", "c1 not regexp 'a'"},
		{"row order", "row(c1, c2)", "row(c2, c1)"},
		{"trim direction", "trim(leading 'x' from c1)", "trim(trailing 'x' from c1)"},
		{"time unit", "extract(day from c1)", "extract(month from c1)"},
		{"format selector", "get_format(date, 'USA')", "get_format(time, 'USA')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := buildKey(t, tc.left, "utf8mb4_general_ci")
			right := buildKey(t, tc.right, "utf8mb4_general_ci")
			require.NotEqual(t, left, right)
			require.Equal(t, left, buildKey(t, tc.left, "utf8mb4_general_ci"))
			require.Equal(t, right, buildKey(t, tc.right, "utf8mb4_general_ci"))
		})
	}
}

func TestOnDuplicateExprMemoBuildKeyRejectsUnsupportedNodes(t *testing.T) {
	memo := newOnDuplicateExprMemo()
	for _, exprSQL := range []string{
		"abs(?)", "abs(@a)", "abs((select 1))", "abs(sum(c1))", "abs(row_number() over ())",
		"default(c1)", "default(c1) + 0 + 0", "ifnull(default(c1), 0)",
		"`convert`()", "`convert`(1)", "`convert`(1, 'utf8mb4', 0)", "abs(`convert`(1))",
		"`date_add`(c1, 1)", "`date_sub`(c1)", "`adddate`(c1, 1)", "`subdate`(c1)",
		"`extract`(1)", "`position`(1)", "`trim`()", "`trim`(c1, 1, 2, 3)",
		"`weight_string`()", "`weight_string`(c1, 1)", "`weight_string`(c1, 1, 1)", "`weight_string`(c1, c1, 1)",
		"`weight_string`(c1, 'char', 1)",
		"abs(`weight_string`(c1, c1, 1))",
		fmt.Sprintf("`%s`()", strings.ReplaceAll(ast.DateLiteral, "`", "``")),
		fmt.Sprintf("`%s`()", strings.ReplaceAll(ast.TimeLiteral, "`", "``")),
		fmt.Sprintf("`%s`()", strings.ReplaceAll(ast.TimestampLiteral, "`", "``")),
	} {
		t.Run(exprSQL, func(t *testing.T) {
			stmt, err := parser.New().ParseOneStmt("select "+exprSQL, "", "")
			require.NoError(t, err)
			expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
			memo.resetPerAssignmentState()
			memo.prepareAssignment(expr)
			require.NotPanics(t, func() {
				_, ok := memo.buildKey(expr)
				require.False(t, ok)
			})
		})
	}

	t.Run("oversized keys", func(t *testing.T) {
		build := func(sql string) (string, bool) {
			stmt, err := parser.New().ParseOneStmt("select "+sql, "", "")
			require.NoError(t, err)
			expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
			memo.resetPerAssignmentState()
			memo.prepareAssignment(expr)
			return memo.buildKey(expr)
		}
		// Reject large literals and their ancestors before restoring any text.
		_, ok := build("abs(length('" + strings.Repeat("x", maxOnDuplicateExprKeyBytes+1) + "'))")
		require.False(t, ok)
		require.Empty(t, memo.keyableNodes)

		// A wide expression can exceed the limit even when all literals are small.
		key, ok := build("concat(" + strings.Repeat("'abc',", maxOnDuplicateExprKeyBytes/4) + "'xyz')")
		require.False(t, ok)
		require.Empty(t, key)
		require.LessOrEqual(t, memo.keyBuilder.buf.Len(), maxOnDuplicateExprKeyBytes)
		key, ok = build("abs(c1)")
		require.True(t, ok)
		require.Equal(t, "ABS(`c1`)", key)
	})

	// A literal that cannot be restored must also prevent caching its parent.
	stmt, err := parser.New().ParseOneStmt("select c1 + 1", "", "")
	require.NoError(t, err)
	expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr.(*ast.BinaryOperationExpr)
	originalRight := expr.R
	expr.R = ast.NewValueExpr(types.CreateBinaryJSON(int64(1)), "", "")
	memo.resetPerAssignmentState()
	memo.prepareAssignment(expr)
	_, ok := memo.buildKey(expr)
	require.False(t, ok)

	expr.R = originalRight
	memo.resetPerAssignmentState()
	memo.prepareAssignment(expr)
	_, ok = memo.buildKey(expr)
	require.True(t, ok)
}

func TestOnDuplicateExprMemoBuildKeySkipsUnreusableFunctions(t *testing.T) {
	memo := newOnDuplicateExprMemo()
	for _, exprSQL := range []string{
		"last_insert_id()", "last_insert_id(1)", "abs(last_insert_id(1) + 0) + 0",
		"random_bytes(32)", "hex(random_bytes(32))", "rand()", "uuid()", "sleep(0)",
		"benchmark(1, 1)", "nextval(s)", "lastval(s)", "setval(s, 1)",
		"get_lock('l', 0)", "release_lock('l')", "release_all_locks()", "is_free_lock('l')", "is_used_lock('l')",
		"custom_func(c1)", "d1.f(c1)", "d2.f(c1)", "d1.abs(c1)",
	} {
		t.Run(exprSQL, func(t *testing.T) {
			stmt, err := parser.New().ParseOneStmt("select "+exprSQL, "", "")
			require.NoError(t, err)
			expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr
			memo.resetPerAssignmentState()
			memo.prepareAssignment(expr)
			_, ok := memo.buildKey(expr)
			require.False(t, ok)
		})
	}

	// Safe arguments and siblings remain eligible even when their ancestors are not.
	stmt, err := parser.New().ParseOneStmt("select last_insert_id(abs(c1 + 1)) + abs(c1 + 2)", "", "")
	require.NoError(t, err)
	expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr.(*ast.BinaryOperationExpr)
	call := expr.L.(*ast.FuncCallExpr)
	memo.resetPerAssignmentState()
	memo.prepareAssignment(expr)
	for _, node := range []ast.Node{expr, call} {
		_, ok := memo.buildKey(node)
		require.False(t, ok)
	}
	for _, node := range []ast.Node{call.Args[0], expr.R} {
		_, ok := memo.buildKey(node)
		require.True(t, ok)
	}
}

func TestOnDuplicateExprMemoBuildKeySkipsDeepNodes(t *testing.T) {
	exprSQL := "c1"
	for range maxOnDuplicateExprReuseKeyDepth {
		exprSQL = "if(c1 > 1, " + exprSQL + ", c1)"
	}
	stmt, err := parser.New().ParseOneStmt("insert into t values (1) on duplicate key update c1 = "+exprSQL, "", "")
	require.NoError(t, err)
	rootExpr := stmt.(*ast.InsertStmt).OnDuplicate[0].Expr

	memo := newOnDuplicateExprMemo()
	memo.prepareAssignment(rootExpr)
	_, ok := memo.buildKey(rootExpr)
	require.False(t, ok)

	shallowExpr := rootExpr
	for range 2 {
		shallowExpr = shallowExpr.(*ast.FuncCallExpr).Args[1]
	}
	key, ok := memo.buildKey(shallowExpr)
	require.True(t, ok)
	require.NotEmpty(t, key)
}

func TestInsertOnDuplicateUpdateExpressionReuseSetVarHint(t *testing.T) {
	testCases := []struct {
		name                string
		sessionReuseEnabled bool
		hintValue           string
		expectedEnabled     bool
	}{
		{
			name:                "disable_by_hint",
			sessionReuseEnabled: true,
			hintValue:           "off",
			expectedEnabled:     false,
		},
		{
			name:                "enable_by_hint",
			sessionReuseEnabled: false,
			hintValue:           "on",
			expectedEnabled:     true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := coretestsdk.MockContext()
			defer func() {
				domain.GetDomain(ctx).StatsHandle().Close()
			}()
			ctx.GetSessionVars().CurrentDB = "test"
			err := ctx.GetSessionVars().SetSystemVar(vardef.TiDBEnableOnDuplicateExpressionReuse, variable.BoolToOnOff(tc.sessionReuseEnabled))
			require.NoError(t, err)

			insertSQL := strings.Replace(
				benchmarkOnDuplicateUpdateInsertSQL(),
				"insert into",
				fmt.Sprintf("insert /*+ SET_VAR(%s=%s) */ into", vardef.TiDBEnableOnDuplicateExpressionReuse, tc.hintValue),
				1,
			)
			insertPlan := buildInsertPlanWithSetVarHint(t, ctx, benchmarkOnDuplicateUpdateTableInfo(), insertSQL)
			require.Equal(t, tc.expectedEnabled, insertPlan.OnDuplicateExpressionReuseEnabled)
			require.Equal(t, tc.sessionReuseEnabled, ctx.GetSessionVars().EnableOnDuplicateExprReuse)
		})
	}
}

func buildInsertPlanWithSetVarHint(t *testing.T, ctx *mock.Context, tableInfo *model.TableInfo, insertSQL string) *physicalop.Insert {
	is := infoschema.MockInfoSchema([]*model.TableInfo{tableInfo})
	stmt, err := parser.New().ParseOneStmt(insertSQL, "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(context.Background(), ctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: is}))
	require.NoError(t, err)

	restoreSetVarHint := applySetVarHintForTest(t, ctx, stmt)
	defer restoreSetVarHint()

	plan, err := BuildLogicalPlanForTest(context.Background(), ctx, nodeW, is)
	require.NoError(t, err)
	insertPlan, ok := plan.(*physicalop.Insert)
	require.True(t, ok)
	return insertPlan
}

func applySetVarHintForTest(t *testing.T, ctx *mock.Context, stmt ast.StmtNode) func() {
	tableHints := hint.ExtractTableHintsFromStmtNode(stmt, ctx.GetSessionVars().StmtCtx)
	stmtHints, _, warns := hint.ParseStmtHints(tableHints, func(varName, hintName string) (bool, error) {
		sysVar := variable.GetSysVar(varName)
		if sysVar == nil {
			return false, errors.Errorf("unknown SET_VAR hint %s in %s", varName, hintName)
		}
		if !sysVar.IsHintUpdatableVerified {
			return true, errors.Errorf("SET_VAR hint %s is not verified as hint-updatable", varName)
		}
		return true, nil
	}, nil, ctx.GetSessionVars().CurrentDB, byte(kv.ReplicaReadFollower))
	require.Empty(t, warns)
	require.Len(t, stmtHints.SetVars, 1)
	require.Contains(t, stmtHints.SetVars, vardef.TiDBEnableOnDuplicateExpressionReuse)
	ctx.GetSessionVars().StmtCtx.StmtHints = stmtHints

	oldValues := make(map[string]string, len(stmtHints.SetVars))
	for name, val := range stmtHints.SetVars {
		oldVal, err := ctx.GetSessionVars().SetSystemVarWithOldStateAsRet(name, val)
		require.NoError(t, err)
		oldValues[name] = oldVal
	}

	return func() {
		for name, oldVal := range oldValues {
			require.NoError(t, ctx.GetSessionVars().SetSystemVar(name, oldVal))
		}
	}
}

func mockBenchmarkOnDuplicateUpdateTableInfo(name string, colTypes []byte) *model.TableInfo {
	columns := make([]*model.ColumnInfo, 0, len(colTypes))
	for i, tp := range colTypes {
		colName := fmt.Sprintf("c%d", i+1)
		colInfo := &model.ColumnInfo{
			ID:        int64(i + 1),
			Name:      ast.NewCIStr(colName),
			Offset:    i,
			FieldType: benchmarkOnDuplicateUpdateFieldType(tp),
			State:     model.StatePublic,
		}
		if i == 0 {
			colInfo.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
		}
		columns = append(columns, colInfo)
	}
	return &model.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr(name),
		Columns:    columns,
		PKIsHandle: true,
		State:      model.StatePublic,
	}
}

func benchmarkOnDuplicateUpdateFieldType(tp byte) types.FieldType {
	fieldType := types.NewFieldType(tp)
	switch tp {
	case mysql.TypeVarchar:
		ch, coll := types.DefaultCharsetForType(tp)
		fieldType.SetCharset(ch)
		fieldType.SetCollate(coll)
	case mysql.TypeNewDecimal:
		fieldType.SetFlen(19)
		fieldType.SetDecimal(6)
	}
	return *fieldType
}

func benchmarkOnDuplicateUpdateTableInfo() *model.TableInfo {
	return mockBenchmarkOnDuplicateUpdateTableInfo("t_on_duplicate_update_complex", []byte{
		mysql.TypeLonglong,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeLong,
		mysql.TypeLong,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeDatetime,
		mysql.TypeVarchar,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeDatetime,
		mysql.TypeLonglong,
		mysql.TypeDatetime,
		mysql.TypeLonglong,
		mysql.TypeLong,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeNewDecimal,
		mysql.TypeTiny,
		mysql.TypeVarchar,
		mysql.TypeNewDecimal,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeDatetime,
		mysql.TypeLong,
		mysql.TypeVarchar,
		mysql.TypeDatetime,
		mysql.TypeLong,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeLong,
		mysql.TypeDate,
	})
}

func benchmarkOnDuplicateUpdateInsertSQL() string {
	values := []string{
		"1",
		"'v2'",
		"'v3'",
		"'v4'",
		"1",
		"2",
		"'v7'",
		"'v8'",
		"'v9'",
		"'v10'",
		"'v11'",
		"'2026-06-01 00:00:00'",
		"'v13'",
		"1.23",
		"2.34",
		"3.45",
		"4.56",
		"5.67",
		"'2026-06-02 00:00:00'",
		"1",
		"'2026-06-02 00:00:01'",
		"2",
		"2",
		"'v24'",
		"'v25'",
		"'v26'",
		"100.00",
		"0",
		"'v29'",
		"1.50",
		"'v31'",
		"'v32'",
		"'2026-06-02 00:00:02'",
		"123",
		"'v35'",
		"'2026-06-02 00:00:03'",
		"1",
		"0.05",
		"0.06",
		"0.07",
		"0.08",
		"0.09",
		"0.10",
		"0",
		"'2026-06-02'",
	}

	tail := strings.TrimSpace(`
ON DUPLICATE KEY UPDATE
c3 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c3), c3),
c9 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c9), c9),
c4 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c4), c4),
c5 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c5), c5),
c6 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c6), c6),
c7 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c7), c7),
c8 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c8), c8),
c10 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c10), c10),
c14 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c14), c14),
c15 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c15), c15),
c16 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c16), c16),
c39 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c39), c39),
c38 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c38) != 1, values(c38), c38),
c17 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c17), c17),
c40 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c40), c40),
c41 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c41), c41),
c42 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c42), c42),
c43 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c43), c43),
c18 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c18), c18),
c19 = IF((values(c19) is not null and c20 = 0) or values(c23) = 3, values(c19), c19),
c23 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c23), c23),
c24 = IF(c24 is null or c24 = '', values(c24), c24),
c25 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c25), c25),
c26 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c26), c26),
c27 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c27), c27),
c28 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c28), c28),
c29= IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c29), c29),
c30 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c30), c30),
c31 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c31), c31),
c32 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c32), c32),
c33 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c33), c33),
c34 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c34), c34),
c35 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c35), c35),
c36= IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c36), c36),
c20= IF((values(c20) is not null and c20 = 0) or values(c23) = 3, values(c20), c20),
c22 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c22),c22),
c21 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, values(c21), c21),
c45 = IF(values(c21) is not null and (c21 <= values(c21) or c21 = '2100-01-01 00:00:00') and values(c23) != 1, DATE(values(c36)), c45)
`)

	return "insert into t_on_duplicate_update_complex values (" + strings.Join(values, ", ") + ") " + tail
}

func benchmarkOnDuplicateUpdateValuesOnlyTableInfo() *model.TableInfo {
	return mockBenchmarkOnDuplicateUpdateTableInfo("t_on_duplicate_update_values_only", []byte{
		mysql.TypeLonglong,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeVarchar,
		mysql.TypeNewDecimal,
		mysql.TypeNewDecimal,
		mysql.TypeLong,
		mysql.TypeDatetime,
	})
}

func benchmarkOnDuplicateUpdateValuesOnlyInsertSQL() string {
	return strings.TrimSpace(`
insert into t_on_duplicate_update_values_only values (
	1,
	'2026-06-01',
	'v3',
	'v4',
	1.23,
	2.34,
	1,
	'2026-06-01 00:00:00'
) on duplicate key update
  c2 = values(c2),
  c3 = values(c3),
  c4 = values(c4),
  c5 = values(c5),
  c6 = values(c6),
  c7 = values(c7),
  c8 = values(c8)
`)
}

func runInsertOnDuplicateUpdateCompileBenchmark(b *testing.B, tableInfo *model.TableInfo, insertSQL string) {
	run := func(b *testing.B, enableOnDuplicateExpressionReuse bool) {
		ctx := coretestsdk.MockContext()
		ctx.GetSessionVars().CurrentDB = "test"
		ctx.GetSessionVars().EnableOnDuplicateExprReuse = enableOnDuplicateExpressionReuse

		is := infoschema.MockInfoSchema([]*model.TableInfo{tableInfo})

		stmt, err := parser.New().ParseOneStmt(insertSQL, "", "")
		require.NoError(b, err)
		nodeW := resolve.NewNodeW(stmt)
		ret := &PreprocessorReturn{InfoSchema: is}
		err = Preprocess(context.Background(), ctx, nodeW, WithPreprocessorReturn(ret))
		require.NoError(b, err)

		builder := NewPlanBuilder()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			builder, _ = builder.ResetForReuse().Init(ctx.GetPlanCtx(), ret.InfoSchema, hint.NewQBHintHandler(nil))
			_, err := builder.Build(context.Background(), nodeW)
			require.NoError(b, err)
		}
		b.ReportAllocs()
	}

	b.Run("reuse_off", func(b *testing.B) {
		run(b, false)
	})
	b.Run("reuse_on", func(b *testing.B) {
		run(b, true)
	})
}

func BenchmarkInsertOnDuplicateUpdateCompile(b *testing.B) {
	runInsertOnDuplicateUpdateCompileBenchmark(b, benchmarkOnDuplicateUpdateTableInfo(), benchmarkOnDuplicateUpdateInsertSQL())
}

func BenchmarkInsertOnDuplicateUpdateCompileValuesOnly(b *testing.B) {
	runInsertOnDuplicateUpdateCompileBenchmark(b, benchmarkOnDuplicateUpdateValuesOnlyTableInfo(), benchmarkOnDuplicateUpdateValuesOnlyInsertSQL())
}

func TestDeepClone(t *testing.T) {
	tp := types.NewFieldType(mysql.TypeLonglong)
	expr := &expression.Column{RetType: tp}
	byItems := []*util.ByItems{{Expr: expr}}
	sort1 := &physicalop.PhysicalSort{ByItems: byItems}
	sort2 := &physicalop.PhysicalSort{ByItems: byItems}
	checkDeepClone := func(p1, p2 base.PhysicalPlan) error {
		whiteList := []string{"*property.StatsInfo", "*sessionctx.Context", "*mock.Context"}
		return checkDeepClonedCore(reflect.ValueOf(p1), reflect.ValueOf(p2), typeName(reflect.TypeOf(p1)), nil, whiteList, nil)
	}
	err := checkDeepClone(sort1, sort2)
	require.Error(t, err)
	require.Equal(t, "same slice pointers, path *PhysicalSort.ByItems", err.Error())

	byItems2 := []*util.ByItems{{Expr: expr}}
	sort2.ByItems = byItems2
	err = checkDeepClone(sort1, sort2)
	require.Error(t, err)
	require.Equal(t, "same pointer, path *PhysicalSort.ByItems[0].Expr", err.Error())

	expr2 := &expression.Column{RetType: tp}
	byItems2[0].Expr = expr2
	err = checkDeepClone(sort1, sort2)
	require.Error(t, err)
	require.Equal(t, "same pointer, path *PhysicalSort.ByItems[0].Expr.RetType", err.Error())

	expr2.RetType = types.NewFieldType(mysql.TypeString)
	err = checkDeepClone(sort1, sort2)
	require.Error(t, err)
	require.Equal(t, "different values, path *PhysicalSort.ByItems[0].Expr.RetType.tp", err.Error())

	expr2.RetType = types.NewFieldType(mysql.TypeLonglong)
	require.NoError(t, checkDeepClone(sort1, sort2))
}

func TestTablePlansAndTablePlanInPhysicalTableReaderClone(t *testing.T) {
	ctx := mock.NewContext()
	col, cst := &expression.Column{RetType: types.NewFieldType(mysql.TypeString)}, &expression.Constant{RetType: types.NewFieldType(mysql.TypeLonglong)}
	schema := expression.NewSchema(col)
	tblInfo := &model.TableInfo{}

	// table scan
	tableScan := &physicalop.PhysicalTableScan{
		AccessCondition: []expression.Expression{col, cst},
		Table:           tblInfo,
	}
	tableScan = tableScan.Init(ctx, 0)
	tableScan.SetSchema(schema)

	// table reader
	tableReader := &physicalop.PhysicalTableReader{
		TablePlan:  tableScan,
		TablePlans: []base.PhysicalPlan{tableScan},
		StoreType:  kv.TiFlash,
	}
	tableReader = tableReader.Init(ctx, 0)
	clonedPlan, err := tableReader.Clone(ctx)
	require.NoError(t, err)
	newTableReader, ok := clonedPlan.(*physicalop.PhysicalTableReader)
	require.True(t, ok)
	require.True(t, newTableReader.TablePlan == newTableReader.TablePlans[0])
}

func checkShuffleConcurrency(
	t *testing.T, shuffle *physicalop.PhysicalShuffle, want int,
) {
	t.Helper()
	if want == 0 {
		require.Nil(t, shuffle)
		return
	}
	require.NotNil(t, shuffle)
	require.Equal(t, want, shuffle.Concurrency)
}

func TestShuffleConcurrencyLargeNDV(t *testing.T) {
	const workers = 4
	const fractionalNDV = 3.9
	const fractionalWorkers = 3
	intBoundary := float64(math.MaxInt64)
	ctx := mock.NewContext()
	ctx.GetSessionVars().SetWindowConcurrency(workers)
	ctx.GetSessionVars().SetStreamAggConcurrency(workers)
	col := &expression.Column{
		UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	schema := expression.NewSchema(col)
	for _, tc := range []struct {
		ndv  float64
		want int
	}{
		{1, 0}, {2, 2}, {fractionalNDV, fractionalWorkers},
		{workers, workers},
		{math.Nextafter(intBoundary, 0), workers}, {intBoundary, workers},
		{math.MaxFloat64, workers}, {math.Inf(1), workers},
	} {
		t.Run(fmt.Sprint(tc.ndv), func(t *testing.T) {
			stats := &property.StatsInfo{
				RowCount: tc.ndv, ColNDVs: map[int64]float64{1: tc.ndv},
			}
			source := physicalop.PhysicalTableDual{}.Init(ctx, stats, 0)
			source.SetSchema(schema)
			sortPlan := physicalop.PhysicalSort{}.Init(ctx, stats, 0)
			sortPlan.SetChildren(source)
			window := physicalop.PhysicalWindow{
				PartitionBy: []property.SortItem{{Col: col}},
			}.Init(ctx, stats, 0)
			window.SetChildren(sortPlan)
			aggPlan := (&physicalop.PhysicalStreamAgg{
				BasePhysicalAgg: physicalop.BasePhysicalAgg{
					GroupByItems: []expression.Expression{col},
				},
			}).InitForStream(ctx, stats, 0, schema)
			agg, ok := aggPlan.(*physicalop.PhysicalStreamAgg)
			require.True(t, ok)
			agg.SetChildren(sortPlan)
			t.Run("window", func(t *testing.T) {
				checkShuffleConcurrency(
					t, optimizeByShuffle4Window(window, ctx), tc.want,
				)
			})
			t.Run("stream agg", func(t *testing.T) {
				checkShuffleConcurrency(
					t, optimizeByShuffle4StreamAgg(agg, ctx), tc.want,
				)
			})
		})
	}
}

func TestPhysicalPlanClone(t *testing.T) {
	ctx := mock.NewContext()
	col, cst := &expression.Column{RetType: types.NewFieldType(mysql.TypeString)}, &expression.Constant{RetType: types.NewFieldType(mysql.TypeLonglong)}
	stats := &property.StatsInfo{RowCount: 1000}
	schema := expression.NewSchema(col)
	tblInfo := &model.TableInfo{}
	idxInfo := &model.IndexInfo{}
	aggDesc1, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncAvg, []expression.Expression{col}, false)
	require.NoError(t, err)
	aggDesc2, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncCount, []expression.Expression{cst}, true)
	require.NoError(t, err)
	aggDescs := []*aggregation.AggFuncDesc{aggDesc1, aggDesc2}

	// table scan
	tableScan := &physicalop.PhysicalTableScan{
		AccessCondition: []expression.Expression{col, cst},
		Table:           tblInfo,
	}
	tableScan = tableScan.Init(ctx, 0)
	tableScan.SetSchema(schema)
	require.NoError(t, checkPhysicalPlanClone(tableScan))

	// table reader
	tableReader := &physicalop.PhysicalTableReader{
		TablePlan:  tableScan,
		TablePlans: []base.PhysicalPlan{tableScan},
		StoreType:  kv.TiFlash,
	}
	tableReader = tableReader.Init(ctx, 0)
	require.NoError(t, checkPhysicalPlanClone(tableReader))

	// index scan
	indexScan := &physicalop.PhysicalIndexScan{
		AccessCondition:  []expression.Expression{col, cst},
		Table:            tblInfo,
		Index:            idxInfo,
		DataSourceSchema: schema,
	}
	indexScan = indexScan.Init(ctx, 0)
	indexScan.SetSchema(schema)
	require.NoError(t, checkPhysicalPlanClone(indexScan))

	// index reader
	indexReader := &physicalop.PhysicalIndexReader{
		IndexPlan:     indexScan,
		IndexPlans:    []base.PhysicalPlan{indexScan},
		OutputColumns: []*expression.Column{col, col},
	}
	indexReader = indexReader.Init(ctx, 0)
	require.NoError(t, checkPhysicalPlanClone(indexReader))

	// index lookup
	indexLookup := &physicalop.PhysicalIndexLookUpReader{
		IndexPlans:     []base.PhysicalPlan{indexReader},
		IndexPlan:      indexScan,
		TablePlans:     []base.PhysicalPlan{tableReader},
		TablePlan:      tableScan,
		ExtraHandleCol: col,
		PushedLimit:    &physicalop.PushedDownLimit{Offset: 1, Count: 2},
	}
	indexLookup = indexLookup.Init(ctx, 0, util.IndexLookUpPushDownNone)
	require.NoError(t, checkPhysicalPlanClone(indexLookup))

	// selection
	sel := &physicalop.PhysicalSelection{Conditions: []expression.Expression{col, cst}}
	sel = sel.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(sel))

	// maxOneRow
	maxOneRow := &physicalop.PhysicalMaxOneRow{}
	maxOneRow = maxOneRow.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(maxOneRow))

	// projection
	proj := &physicalop.PhysicalProjection{Exprs: []expression.Expression{col, cst}}
	proj = proj.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(proj))

	// limit
	lim := &physicalop.PhysicalLimit{Count: 1, Offset: 2}
	lim = lim.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(lim))

	// sort
	byItems := []*util.ByItems{{Expr: col}, {Expr: cst}}
	sort := &physicalop.PhysicalSort{ByItems: byItems}
	sort = sort.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(sort))

	// topN
	topN := &physicalop.PhysicalTopN{ByItems: byItems, Offset: 2333, Count: 2333}
	topN = topN.Init(ctx, stats, 0)
	require.NoError(t, checkPhysicalPlanClone(topN))

	// stream agg
	streamAgg := &physicalop.PhysicalStreamAgg{BasePhysicalAgg: physicalop.BasePhysicalAgg{
		AggFuncs:     aggDescs,
		GroupByItems: []expression.Expression{col, cst},
	}}
	streamAgg = streamAgg.InitForStream(ctx, stats, 0, schema).(*physicalop.PhysicalStreamAgg)
	require.NoError(t, checkPhysicalPlanClone(streamAgg))

	// hash agg
	hashAgg := &physicalop.PhysicalHashAgg{
		BasePhysicalAgg: physicalop.BasePhysicalAgg{
			AggFuncs:     aggDescs,
			GroupByItems: []expression.Expression{col, cst},
		},
	}
	hashAgg = hashAgg.InitForHash(ctx, stats, 0, schema).(*physicalop.PhysicalHashAgg)
	require.NoError(t, checkPhysicalPlanClone(hashAgg))

	// hash join
	hashJoin := &physicalop.PhysicalHashJoin{
		Concurrency:     4,
		UseOuterToBuild: true,
	}
	hashJoin = hashJoin.Init(ctx, stats, 0)
	hashJoin.SetSchema(schema)
	require.NoError(t, checkPhysicalPlanClone(hashJoin))

	// merge join
	mergeJoin := &physicalop.PhysicalMergeJoin{
		CompareFuncs: []expression.CompareFunc{expression.CompareInt},
		Desc:         true,
	}
	mergeJoin = mergeJoin.Init(ctx, stats, 0)
	mergeJoin.SetSchema(schema)
	require.NoError(t, checkPhysicalPlanClone(mergeJoin))

	// index join
	baseJoin := physicalop.BasePhysicalJoin{
		LeftJoinKeys:    []*expression.Column{col},
		RightJoinKeys:   nil,
		OtherConditions: []expression.Expression{col},
	}

	indexJoin := &physicalop.PhysicalIndexJoin{
		BasePhysicalJoin: baseJoin,
		InnerPlan:        indexScan,
		Ranges:           ranger.Ranges{},
	}
	indexJoin = indexJoin.Init(ctx, stats, 0)
	indexJoin.SetSchema(schema)
	require.NoError(t, checkPhysicalPlanClone(indexJoin))
}

//go:linkname valueInterface reflect.valueInterface
func valueInterface(v reflect.Value, safe bool) any

func typeName(t reflect.Type) string {
	path := t.String()
	tmp := strings.Split(path, ".")
	baseName := tmp[len(tmp)-1]
	if strings.HasPrefix(path, "*") { // is a pointer
		baseName = "*" + baseName
	}
	return baseName
}

func checkPhysicalPlanClone(p base.PhysicalPlan) error {
	cloned, err := p.Clone(p.SCtx())
	if err != nil {
		return err
	}
	whiteList := []string{"*property.StatsInfo", "*sessionctx.Context", "*mock.Context", "*types.FieldType"}
	return checkDeepClonedCore(reflect.ValueOf(p), reflect.ValueOf(cloned), typeName(reflect.TypeOf(p)), nil, whiteList, nil)
}

// checkDeepClonedCore is used to check if v2 is deep cloned from v1.
// It's modified from reflect.deepValueEqual. We cannot use reflect.DeepEqual here since they have different
// logic, for example, if two pointers point the same address, they will pass the DeepEqual check while failing in the DeepClone check.
func checkDeepClonedCore(v1, v2 reflect.Value, path string, whitePathList, whiteTypeList []string, visited map[visit]bool) error {
	skipPath := false
	for _, p := range whitePathList {
		if strings.HasSuffix(path, p) {
			skipPath = true
		}
	}
	if skipPath {
		return nil
	}

	if !v1.IsValid() || !v2.IsValid() {
		if v1.IsValid() != v2.IsValid() {
			return errors.Errorf("invalid")
		}
		return nil
	}
	if v1.Type() != v2.Type() {
		return errors.Errorf("different type %v, %v, path %v", v1.Type(), v2.Type(), path)
	}

	if visited == nil {
		visited = make(map[visit]bool)
	}
	hard := func(k reflect.Kind) bool {
		switch k {
		case reflect.Map, reflect.Slice, reflect.Ptr, reflect.Interface:
			return true
		}
		return false
	}
	if v1.CanAddr() && v2.CanAddr() && hard(v1.Kind()) {
		addr1 := unsafe.Pointer(v1.UnsafeAddr())
		addr2 := unsafe.Pointer(v2.UnsafeAddr())
		if uintptr(addr1) > uintptr(addr2) {
			addr1, addr2 = addr2, addr1
		}
		typ := v1.Type()
		v := visit{addr1, addr2, typ}
		if visited[v] {
			return nil
		}
		visited[v] = true
	}

	switch v1.Kind() {
	case reflect.Array:
		for i := range v1.Len() {
			if err := checkDeepClonedCore(v1.Index(i), v2.Index(i), fmt.Sprintf("%v[%v]", path, i), whitePathList, whiteTypeList, visited); err != nil {
				return err
			}
		}
	case reflect.Slice:
		if (v1.IsNil() && v2.IsNil()) || (v1.Len() == 0 && v2.Len() == 0) {
			return nil
		}
		if v1.Len() != v2.Len() {
			return errors.Errorf("different slice lengths, len %v, %v, path %v", v1.Len(), v2.Len(), path)
		}
		if v1.IsNil() != v2.IsNil() {
			if v1.Len() == 0 && v2.Len() == 0 {
				return nil // nil and an empty slice are accepted
			}
			return errors.Errorf("different slices nil %v, %v, path %v", v1.IsNil(), v2.IsNil(), path)
		}
		if v1.Pointer() == v2.Pointer() {
			return errors.Errorf("same slice pointers, path %v", path)
		}
		for i := range v1.Len() {
			if err := checkDeepClonedCore(v1.Index(i), v2.Index(i), fmt.Sprintf("%v[%v]", path, i), whitePathList, whiteTypeList, visited); err != nil {
				return err
			}
		}
	case reflect.Interface:
		if v1.IsNil() && v2.IsNil() {
			return nil
		}
		if v1.IsNil() != v2.IsNil() {
			return errors.Errorf("invalid interfaces, path %v", path)
		}
		return checkDeepClonedCore(v1.Elem(), v2.Elem(), path, whitePathList, whiteTypeList, visited)
	case reflect.Ptr:
		if v1.IsNil() && v2.IsNil() {
			return nil
		}
		if v1.Pointer() == v2.Pointer() {
			typeName := v1.Type().String()
			inWhiteList := slices.Contains(whiteTypeList, typeName)
			if inWhiteList {
				return nil
			}
			return errors.Errorf("same pointer, path %v", path)
		}
		return checkDeepClonedCore(v1.Elem(), v2.Elem(), path, whitePathList, whiteTypeList, visited)
	case reflect.Struct:
		for i, n := 0, v1.NumField(); i < n; i++ {
			fieldName := v1.Type().Field(i).Name
			if err := checkDeepClonedCore(v1.Field(i), v2.Field(i), fmt.Sprintf("%v.%v", path, fieldName), whitePathList, whiteTypeList, visited); err != nil {
				return err
			}
		}
	case reflect.Map:
		if v1.IsNil() && v2.IsNil() {
			return nil
		}
		if v1.IsNil() != v2.IsNil() || v1.Len() != v2.Len() {
			return errors.Errorf("different maps nil: %v, %v, len: %v, %v, path: %v", v1.IsNil(), v2.IsNil(), v1.Len(), v2.Len(), path)
		}
		if v1.Pointer() == v2.Pointer() {
			return errors.Errorf("same map pointers, path %v", path)
		}
		if len(v1.MapKeys()) != len(v2.MapKeys()) {
			return errors.Errorf("invalid map")
		}
		for _, k := range v1.MapKeys() {
			val1 := v1.MapIndex(k)
			val2 := v2.MapIndex(k)
			if !val1.IsValid() || !val2.IsValid() {
				return errors.Errorf("invalid map value at %v", fmt.Sprintf("%v[%v]", path, typeName(k.Type())))
			}
			if err := checkDeepClonedCore(val1, val2, fmt.Sprintf("%v[%v]", path, typeName(k.Type())), whitePathList, whiteTypeList, visited); err != nil {
				return err
			}
		}
	case reflect.Func:
		if v1.IsNil() != v2.IsNil() {
			return errors.Errorf("invalid functions, path %v", path)
		}
		return nil // assume that these functions are stateless
	default:
		if valueInterface(v1, false) != valueInterface(v2, false) {
			return errors.Errorf("different values, path %v", path)
		}
	}
	return nil
}

func TestHandleAnalyzeOptions(t *testing.T) {
	tests := []struct {
		name        string
		opts        []ast.AnalyzeOpt
		ExpectedErr string
	}{
		{
			name: "Too big TopN option",
			opts: []ast.AnalyzeOpt{
				{
					Type:  ast.AnalyzeOptNumTopN,
					Value: ast.NewValueExpr(100000+1, "", ""),
				},
			},
			ExpectedErr: "Value of analyze option TOPN should not be larger than 100000",
		},
		{
			name: "Too big SampleRate option",
			opts: []ast.AnalyzeOpt{
				{
					Type:  ast.AnalyzeOptSampleRate,
					Value: ast.NewValueExpr(2, "", ""),
				},
			},
			ExpectedErr: "Value of analyze option SAMPLERATE should not larger than 1.000000, and should be greater than 0",
		},
		{
			name: "Too big NumBuckets option",
			opts: []ast.AnalyzeOpt{
				{
					Type:  ast.AnalyzeOptNumBuckets,
					Value: ast.NewValueExpr(100000+1, "", ""),
				},
			},
			ExpectedErr: "Value of analyze option BUCKETS should be positive and not larger than 100000",
		},
		{
			name: "Set both sample num and sample rate",
			opts: []ast.AnalyzeOpt{
				{
					Type:  ast.AnalyzeOptNumSamples,
					Value: ast.NewValueExpr(100, "", ""),
				},
				{
					Type:  ast.AnalyzeOptSampleRate,
					Value: ast.NewValueExpr(0.1, "", ""),
				},
			},
			ExpectedErr: "ou can only either set the value of the sample num or set the value of the sample rate. Don't set both of them",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := handleAnalyzeOptions(tt.opts)
			if tt.ExpectedErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.ExpectedErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestHandleAnalyzeOptionsWithDefault(t *testing.T) {
	// An option specified as DEFAULT is reported in the reset set rather than
	// being dropped.
	optMap, resetOpts, err := handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumBuckets},
		{Type: ast.AnalyzeOptNumSamples},
		{Type: ast.AnalyzeOptSampleRate, Value: ast.NewValueExpr(0.1, "", "")},
	})
	require.NoError(t, err)
	require.Equal(t, map[ast.AnalyzeOptionType]uint64{
		ast.AnalyzeOptSampleRate: math.Float64bits(0.1),
	}, optMap)
	require.Equal(t, map[ast.AnalyzeOptionType]struct{}{
		ast.AnalyzeOptNumBuckets: {},
		ast.AnalyzeOptNumSamples: {},
	}, resetOpts)

	// DEFAULT SAMPLES does not conflict with an explicit sample rate and vice versa.
	_, _, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptSampleRate},
		{Type: ast.AnalyzeOptNumSamples, Value: ast.NewValueExpr(100, "", "")},
	})
	require.NoError(t, err)

	// A DEFAULT clears an earlier value of the same option for the sample
	// num/rate conflict check too, so resetting SAMPLES makes room for a
	// SAMPLERATE that would otherwise be rejected as setting both.
	_, _, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumSamples, Value: ast.NewValueExpr(100, "", "")},
		{Type: ast.AnalyzeOptNumSamples},
		{Type: ast.AnalyzeOptSampleRate, Value: ast.NewValueExpr(0.1, "", "")},
	})
	require.NoError(t, err)

	// Without the reset the same combination is still rejected.
	_, _, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumSamples, Value: ast.NewValueExpr(100, "", "")},
		{Type: ast.AnalyzeOptSampleRate, Value: ast.NewValueExpr(0.1, "", "")},
	})
	require.ErrorContains(t, err, "You can only either set the value of the sample num or set the value of the sample rate")

	// The last mention of an option wins, as for duplicated literals.
	optMap, resetOpts, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumTopN, Value: ast.NewValueExpr(10, "", "")},
		{Type: ast.AnalyzeOptNumTopN},
	})
	require.NoError(t, err)
	require.Empty(t, optMap)
	require.Equal(t, map[ast.AnalyzeOptionType]struct{}{ast.AnalyzeOptNumTopN: {}}, resetOpts)
	optMap, resetOpts, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumTopN},
		{Type: ast.AnalyzeOptNumTopN, Value: ast.NewValueExpr(10, "", "")},
	})
	require.NoError(t, err)
	require.Equal(t, map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumTopN: 10}, optMap)
	require.Empty(t, resetOpts)

	// TOPN 0 is a pinned value that disables TopN collection, not a reset, so it
	// must not be confused with DEFAULT TOPN.
	optMap, resetOpts, err = handleAnalyzeOptions([]ast.AnalyzeOpt{
		{Type: ast.AnalyzeOptNumTopN, Value: ast.NewValueExpr(0, "", "")},
	})
	require.NoError(t, err)
	require.Equal(t, map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumTopN: 0}, optMap)
	require.Empty(t, resetOpts)
}

func TestMergeAnalyzeOptionsWithResets(t *testing.T) {
	saved := map[ast.AnalyzeOptionType]uint64{
		ast.AnalyzeOptNumBuckets: 100,
		ast.AnalyzeOptNumTopN:    20,
	}
	// A reset drops the saved value, an explicit option overrides it, and
	// untouched saved options are inherited.
	merged := mergeAnalyzeOptions(
		map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumSamples: 1000},
		map[ast.AnalyzeOptionType]struct{}{ast.AnalyzeOptNumBuckets: {}},
		saved,
	)
	require.Equal(t, map[ast.AnalyzeOptionType]uint64{
		ast.AnalyzeOptNumTopN:    20,
		ast.AnalyzeOptNumSamples: 1000,
	}, merged)

	// A pinned TOPN 0 overrides the saved value instead of unsetting it.
	merged = mergeAnalyzeOptions(
		map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumTopN: 0},
		nil,
		saved,
	)
	require.Equal(t, map[ast.AnalyzeOptionType]uint64{
		ast.AnalyzeOptNumBuckets: 100,
		ast.AnalyzeOptNumTopN:    0,
	}, merged)
}

func TestAnalyzeBucketAndTopNDefaultsFromGlobalVars(t *testing.T) {
	vars := variable.NewMockGlobalAccessor4Tests()
	require.NoError(t, vars.SetGlobalSysVarOnly(t.Context(), vardef.TiDBAnalyzeDefaultNumBuckets, "512", false))
	require.NoError(t, vars.SetGlobalSysVarOnly(t.Context(), vardef.TiDBAnalyzeDefaultNumTopN, "150", false))
	settings, err := loadAnalyzeSettings(vars)
	require.NoError(t, err)

	// A later change must not affect a statement that already read its defaults.
	require.NoError(t, vars.SetGlobalSysVarOnly(t.Context(), vardef.TiDBAnalyzeDefaultNumTopN, "100", false))
	hist := settings.resolve(nil).Histogram
	require.Equal(t, uint64(512), hist.NumBuckets)
	require.Equal(t, uint64(150), hist.NumTopN)
	require.True(t, hist.AllowBucketReduction)
	require.True(t, hist.AllowTopNPruning)

	hist = settings.resolve(map[ast.AnalyzeOptionType]uint64{
		ast.AnalyzeOptNumBuckets: 1024,
		ast.AnalyzeOptNumTopN:    150,
	}).Histogram
	require.Equal(t, uint64(1024), hist.NumBuckets)
	require.False(t, hist.AllowBucketReduction)
	require.True(t, hist.AllowTopNPruning)

	hist = settings.resolve(map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumTopN: 0}).Histogram
	require.Zero(t, hist.NumTopN)
	require.False(t, hist.AllowTopNPruning)
}

func TestGetFullAnalyzeColumnsInfo(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	pb, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))

	// Create a new TableName instance.
	tableName := &ast.TableName{
		Schema: ast.NewCIStr("test"),
		Name:   ast.NewCIStr("my_table"),
	}
	columns := []*model.ColumnInfo{
		{
			ID:        1,
			Name:      ast.NewCIStr("id"),
			FieldType: *types.NewFieldType(mysql.TypeLonglong),
		},
		{
			ID:        2,
			Name:      ast.NewCIStr("name"),
			FieldType: *types.NewFieldType(mysql.TypeString),
		},
		{
			ID:        3,
			Name:      ast.NewCIStr("age"),
			FieldType: *types.NewFieldType(mysql.TypeLonglong),
		},
	}
	tblNameW := &resolve.TableNameW{
		TableName: tableName,
		TableInfo: &model.TableInfo{
			Columns: columns,
		},
	}

	// Test case 1: AllColumns.
	cols, _, err := pb.getFullAnalyzeColumnsInfo(tblNameW, ast.AllColumns, ast.AllColumns, nil, nil, nil, false, false)
	require.NoError(t, err)
	require.Equal(t, columns, cols)

	mustAnalyzedCols := &calcOnceMap{data: make(map[int64]struct{})}

	// TODO(0xPoe): Find a better way to mock SQL execution.
	// Test case 2: PredicateColumns(default)

	// Test case 3: ColumnList.
	specifiedCols := []*model.ColumnInfo{columns[0], columns[2]}
	mustAnalyzedCols.data[3] = struct{}{}
	cols, _, err = pb.getFullAnalyzeColumnsInfo(tblNameW, ast.ColumnList, ast.AllColumns, specifiedCols, nil, mustAnalyzedCols, false, false)
	require.NoError(t, err)
	require.Equal(t, specifiedCols, cols)
}

func TestRequireInsertAndSelectPriv(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	pb, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))

	tables := []*ast.TableName{
		{
			Schema: ast.NewCIStr("test"),
			Name:   ast.NewCIStr("t1"),
		},
		{
			Schema: ast.NewCIStr("Test"),
			Name:   ast.NewCIStr("T2"),
		},
	}

	pb.requireInsertAndSelectPriv(tables)
	require.Len(t, pb.visitInfo, 4)
	require.Equal(t, "test", pb.visitInfo[0].db)
	require.Equal(t, "t1", pb.visitInfo[0].table)
	require.Equal(t, mysql.InsertPriv, pb.visitInfo[0].privilege)
	require.Equal(t, mysql.SelectPriv, pb.visitInfo[1].privilege)
	require.Equal(t, "test", pb.visitInfo[2].db)
	require.Equal(t, "t2", pb.visitInfo[2].table)
}

func TestBuildRefreshStatsPrivileges(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	ctx.GetSessionVars().CurrentDB = "test"

	p := parser.New()
	testCases := []struct {
		name            string
		sql             string
		expectedDB      string
		expectedTable   string
		expectedEntries int
	}{
		{
			name:            "table scope",
			sql:             "REFRESH STATS t1",
			expectedDB:      "test",
			expectedTable:   "t1",
			expectedEntries: 1,
		},
		{
			name:            "database scope",
			sql:             "REFRESH STATS test.*",
			expectedDB:      "test",
			expectedTable:   "",
			expectedEntries: 1,
		},
		{
			name:            "global scope",
			sql:             "REFRESH STATS *.*",
			expectedDB:      "",
			expectedTable:   "",
			expectedEntries: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			builder, _ := NewPlanBuilder().Init(ctx, nil, hint.NewQBHintHandler(nil))
			stmtNode, err := p.ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)
			rs := stmtNode.(*ast.RefreshStatsStmt)
			builder.visitInfo = nil
			_, err = builder.buildRefreshStats(rs)
			require.NoError(t, err)
			require.Len(t, builder.visitInfo, tc.expectedEntries)
			vi := builder.visitInfo[0]
			require.Equal(t, tc.expectedDB, vi.db)
			require.Equal(t, tc.expectedTable, vi.table)
			require.Equal(t, mysql.SelectPriv, vi.privilege)
		})
	}
}

func TestImportIntoCollAssignmentChecker(t *testing.T) {
	cases := []struct {
		expr       string
		error      string
		neededVars []string
	}{
		{
			expr:       "@a+1",
			neededVars: []string{"a"},
		},
		{
			expr:       "@b+@c+@1",
			neededVars: []string{"b", "c", "1"},
		},
		{
			expr: "instr(substr(concat_ws('','b','~~'), 6)) + sysdate()",
		},
		{
			expr: "now() + interval 1 day",
		},
		{
			expr: "sysdate() + interval 1 month",
		},
		{
			expr: "cast('123' as unsigned)",
		},
		{
			expr:       "getvar('c')",
			neededVars: []string{"c"},
		},
		{
			expr:  "a",
			error: "COLUMN reference is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "a+2",
			error: "COLUMN reference is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "(select 1)",
			error: "subquery is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "exists(select 1)",
			error: "subquery is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "1 in (select 1)",
			error: "subquery is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "1 + (select 1)",
			error: "subquery is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "@@sql_mode",
			error: "system variable is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "@@global.sql_mode",
			error: "system variable is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "@a:=1",
			error: "setting a variable in IMPORT INTO column assignment is not supported",
		},
		{
			expr:  "default(t.a)",
			error: "FUNCTION default is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "ROW_NUMBER() OVER(PARTITION BY 1)",
			error: "window FUNCTION ROW_NUMBER is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "COUNT(1)",
			error: "aggregate FUNCTION COUNT is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "grouping(1)",
			error: "FUNCTION grouping is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "getvar(concat('a', 'b'))",
			error: "the argument of getvar should be a constant string in IMPORT INTO column assignment",
		},
		{
			expr:  "getvar(now())",
			error: "the argument of getvar should be a constant string in IMPORT INTO column assignment",
		},
		{
			expr:  "noexist()",
			error: "FUNCTION noexist is not supported in IMPORT INTO column assignment",
		},
		{
			expr:  "values(a)",
			error: "COLUMN reference is not supported in IMPORT INTO column assignment",
		},
	}

	for i, c := range cases {
		t.Run(fmt.Sprintf("case-%d-%s", i, c.expr), func(t *testing.T) {
			stmt, err := parser.New().ParseOneStmt("select "+c.expr, "", "")
			require.NoError(t, err, c.expr)
			expr := stmt.(*ast.SelectStmt).Fields.Fields[0].Expr

			checker := newImportIntoCollAssignmentChecker()
			checker.idx = i
			ast.Walk(expr, checker)
			if c.error != "" {
				require.EqualError(t, checker.err, fmt.Sprintf("%s, index %d", c.error, i), c.expr)
			} else {
				require.NoError(t, checker.err, c.expr)
			}

			expectedNeededVars := make(map[string]int)
			for _, v := range c.neededVars {
				expectedNeededVars[v] = i
			}
			require.Equal(t, expectedNeededVars, checker.neededVars, c.expr)
		})
	}
}

func TestTraffic(t *testing.T) {
	tests := []struct {
		sql   string
		cols  int
		privs []string
	}{
		{
			sql:   "traffic capture to '/tmp' duration='1s' encryption_method='aes' compress=true",
			privs: []string{"TRAFFIC_CAPTURE_ADMIN"},
		},
		{
			sql:   "traffic replay from '/tmp' user='root' password='123456' speed=1.0 read_only=true",
			privs: []string{"TRAFFIC_REPLAY_ADMIN"},
		},
		{
			sql:   "show traffic jobs",
			privs: []string{"TRAFFIC_CAPTURE_ADMIN", "TRAFFIC_REPLAY_ADMIN"},
			cols:  8,
		},
		{
			sql:   "cancel traffic jobs",
			privs: []string{"TRAFFIC_CAPTURE_ADMIN", "TRAFFIC_REPLAY_ADMIN"},
		},
	}

	parser := parser.New()
	sctx := coretestsdk.MockContext()
	ctx := context.TODO()
	for _, test := range tests {
		builder, _ := NewPlanBuilder().Init(sctx, nil, hint.NewQBHintHandler(nil))
		stmt, err := parser.ParseOneStmt(test.sql, "", "")
		require.NoError(t, err, test.sql)
		p, err := builder.Build(ctx, resolve.NewNodeW(stmt))
		require.NoError(t, err, test.sql)
		traffic, ok := p.(*Traffic)
		require.True(t, ok, test.sql)
		require.Equal(t, test.cols, len(traffic.OutputNames()), test.sql)
		require.Equal(t, test.privs, builder.visitInfo[0].dynamicPrivs, test.sql)
	}
}

func TestBuildAdminAlterDDLJobPlan(t *testing.T) {
	parser := parser.New()
	sctx := coretestsdk.MockContext()
	ctx := context.TODO()
	builder, _ := NewPlanBuilder().Init(sctx, nil, hint.NewQBHintHandler(nil))

	stmt, err := parser.ParseOneStmt("admin alter ddl jobs 1 thread = 16 ", "", "")
	require.NoError(t, err)
	p, err := builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok := p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(1))
	require.Len(t, plan.Options, 1)
	require.Equal(t, plan.Options[0].Name, AlterDDLJobThread)
	cons, ok := plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetInt64(), int64(16))

	stmt, err = parser.ParseOneStmt("admin alter ddl jobs 2 batch_size = 512 ", "", "")
	require.NoError(t, err)
	p, err = builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok = p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(2))
	require.Len(t, plan.Options, 1)
	require.Equal(t, plan.Options[0].Name, AlterDDLJobBatchSize)
	cons, ok = plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetInt64(), int64(512))

	stmt, err = parser.ParseOneStmt("admin alter ddl jobs 3 max_write_speed = '10MiB' ", "", "")
	require.NoError(t, err)
	p, err = builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok = p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(3))
	require.Len(t, plan.Options, 1)
	require.Equal(t, plan.Options[0].Name, AlterDDLJobMaxWriteSpeed)
	cons, ok = plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetString(), "10MiB")

	stmt, err = parser.ParseOneStmt("admin alter ddl jobs 4 max_write_speed = 1024", "", "")
	require.NoError(t, err)
	p, err = builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok = p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(4))
	require.Len(t, plan.Options, 1)
	require.Equal(t, AlterDDLJobMaxWriteSpeed, plan.Options[0].Name)
	cons, ok = plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	require.EqualValues(t, 1024, cons.Value.GetInt64())

	stmt, err = parser.ParseOneStmt("admin alter ddl jobs 5 thread = 16, batch_size = 512, max_write_speed = '10MiB' ", "", "")
	require.NoError(t, err)
	p, err = builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok = p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(5))
	require.Len(t, plan.Options, 3)
	sort.Slice(plan.Options, func(i, j int) bool {
		return plan.Options[i].Name < plan.Options[j].Name
	})
	require.Equal(t, plan.Options[0].Name, AlterDDLJobBatchSize)
	cons, ok = plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetInt64(), int64(512))
	require.Equal(t, plan.Options[1].Name, AlterDDLJobMaxWriteSpeed)
	cons, ok = plan.Options[1].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetString(), "10MiB")
	require.Equal(t, plan.Options[2].Name, AlterDDLJobThread)
	cons, ok = plan.Options[2].Value.(*expression.Constant)
	require.True(t, ok)
	require.Equal(t, cons.Value.GetInt64(), int64(16))

	stmt, err = parser.ParseOneStmt("admin alter ddl jobs 4 aaa = 16", "", "")
	require.NoError(t, err)
	_, err = builder.Build(ctx, resolve.NewNodeW(stmt))
	require.Equal(t, err.Error(), "unsupported admin alter ddl jobs config: aaa")
}

func TestGetMaxWriteSpeedFromExpression(t *testing.T) {
	parser := parser.New()
	sctx := coretestsdk.MockContext()
	ctx := context.TODO()
	builder, _ := NewPlanBuilder().Init(sctx, nil, hint.NewQBHintHandler(nil))
	// random speed value
	n := rand.Intn(units.PiB + 1)
	stmt, err := parser.ParseOneStmt(fmt.Sprintf("admin alter ddl jobs 1 max_write_speed = %d ", n), "", "")
	require.NoError(t, err)
	p, err := builder.Build(ctx, resolve.NewNodeW(stmt))
	require.NoError(t, err)
	plan, ok := p.(*AlterDDLJob)
	require.True(t, ok)
	require.Equal(t, plan.JobID, int64(1))
	require.Len(t, plan.Options, 1)
	require.Equal(t, plan.Options[0].Name, AlterDDLJobMaxWriteSpeed)
	_, ok = plan.Options[0].Value.(*expression.Constant)
	require.True(t, ok)
	maxWriteSpeed, err := GetMaxWriteSpeedFromExpression(plan.Options[0])
	require.NoError(t, err)
	require.Equal(t, int64(n), maxWriteSpeed)
	// parse speed string error
	opt := &AlterDDLJobOpt{
		Name:  "test",
		Value: expression.NewStrConst("MiB"),
	}
	_, err = GetMaxWriteSpeedFromExpression(opt)
	require.Equal(t, "parse max_write_speed value error: invalid size: 'MiB'", err.Error())
}

func TestProcessNextGenS3Path(t *testing.T) {
	bak := config.GetGlobalKeyspaceName()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "aaa"
	})
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = bak
		})
	})
	if kerneltype.IsNextGen() {
		originalMode := deploymode.Get()
		require.NoError(t, deploymode.Set(deploymode.Premium))
		t.Cleanup(func() {
			require.NoError(t, deploymode.Set(originalMode))
		})
	}

	for _, str := range []string{
		"S3://bucket?External-id=abc&access-key=ak&secret-access-key=sk",
		"s3://bucket?external_id=abc&access-key=ak&secret-access-key=sk",
		"s3://bucket?external-id=aaa&external_id=abc&access-key=ak&secret-access-key=sk",
		"oss://bucket?External-id=abc&role-arn=arn",
		"tos://bucket?External-id=abc&role-arn=arn",
		"oSS://bucket?External-id=abc&access-key=ak&secret-access-key=sk",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		err = checkNextGenS3PathWithSem(u)
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO with explicit external ID")
	}

	for _, str := range []string{
		"s3://bucket?external-id=aaa&access-key=ak&secret-access-key=sk",
		"s3://bucket?external_id=aaa&access-key=ak&secret-access-key=sk",
		"s3://bucket?external-id=aaa&external_id=aaa&access-key=ak&secret-access-key=sk",
		"s3://bucket?access-key=ak&secret-access-key=sk",
		"s3://bucket?access_key=ak&secret_access_key=sk",
		"s3://bucket?provider=tos-sdk&role-arn=arn",
		"oss://bucket?role-arn=arn",
		"oss://bucket?role_arn=arn",
		"tos://bucket?access-key=ak&secret-access-key=sk",
		"tos://bucket?external-id=aaa&access-key=ak&secret-access-key=sk",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		err = checkNextGenS3PathWithSem(u)
		require.NoError(t, err)
	}

	for _, str := range []string{
		"tos://bucket?role-arn=arn",
		"tos://bucket?role_arn=arn",
		"TOS://bucket?role-arn=arn&access-key=ak&secret-access-key=sk",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		err = checkNextGenS3PathWithSem(u)
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO from TOS with role ARN")
	}

	for _, str := range []string{
		"s3://bucket",
		"s3://bucket?access-key=&secret-access-key=",
		"s3://bucket?access-key=ak",
		"s3://bucket?secret-access-key=sk",
		"s3://bucket?profile=dev",
		"oss://bucket",
		"tos://bucket",
		"oss://bucket?role-arn=",
		"tos://bucket?role-arn=",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		err = checkNextGenS3PathWithSem(u)
		require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
		require.ErrorContains(t, err, "IMPORT INTO from S3-like storage without access key/secret access key or role ARN")
	}

	if kerneltype.IsClassic() {
		return
	}
	require.NoError(t, deploymode.Set(deploymode.Starter))
	for _, str := range []string{
		"S3://bucket?External-id=abc&access-key=ak&secret-access-key=sk",
		"s3://bucket?external_id=abc&access-key=ak&secret-access-key=sk",
		"s3://bucket?external-id=aaa&external_id=abc&access-key=ak&secret-access-key=sk",
		"oss://bucket?External-id=abc&role-arn=arn",
		"tos://bucket?External-id=abc&access-key=ak&secret-access-key=sk",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		require.NoError(t, checkStarterS3Path(u))
		require.NoError(t, checkNextGenS3PathWithSem(u))
	}

	u, err := url.Parse("tos://bucket?External-id=abc&role-arn=arn")
	require.NoError(t, err)
	require.NoError(t, checkStarterS3Path(u))
	err = checkNextGenS3PathWithSem(u)
	require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
	require.ErrorContains(t, err, "IMPORT INTO from TOS with role ARN")

	for _, str := range []string{
		"s3://bucket?access-key=ak&secret-access-key=sk",
		"s3://bucket?external-id=&access-key=ak&secret-access-key=sk",
		"s3://bucket?external-id=abc&external_id=&access-key=ak&secret-access-key=sk",
		"oss://bucket?role-arn=arn",
		"tos://bucket?role-arn=arn",
	} {
		u, err := url.Parse(str)
		require.NoError(t, err)
		err = checkStarterS3Path(u)
		require.ErrorContains(t, err, "external ID is required for Starter deployments")
	}

	u, err = url.Parse("s3://bucket?external-id=allowed")
	require.NoError(t, err)
	require.NoError(t, checkStarterS3Path(u))
	err = checkNextGenS3PathWithSem(u)
	require.ErrorIs(t, err, plannererrors.ErrNotSupportedWithSem)
	require.ErrorContains(t, err, "IMPORT INTO from S3-like storage without access key/secret access key or role ARN")
}

func TestIndexLookUpReaderTryLookUpPushDown(t *testing.T) {
	checkPushDownIndexLookUpReaderCommon := func(r *physicalop.PhysicalIndexLookUpReader) {
		require.True(t, r.IndexLookUpPushDown)
		tablePlans := physicalop.FlattenListPushDownPlan(r.TablePlan)
		require.Len(t, r.TablePlans, len(tablePlans))
		planIDMap := make(map[int]struct{})
		for i, p := range tablePlans {
			require.Equal(t, p, r.TablePlans[i], i)
			// table plan should reset the stats info to zero
			require.Zero(t, p.StatsInfo().RowCount)
			_, ok := planIDMap[p.ID()]
			require.False(t, ok, "duplicated plan id %d", p.ID())
			planIDMap[p.ID()] = struct{}{}
		}
		indexPlans, m := physicalop.FlattenTreePushDownPlan(r.IndexPlan)
		require.Len(t, r.IndexPlans, len(indexPlans))
		for i, p := range indexPlans {
			require.Equal(t, p, r.IndexPlans[i], i)
			_, ok := planIDMap[p.ID()]
			require.False(t, ok, "duplicated plan id %d", p.ID())
			planIDMap[p.ID()] = struct{}{}
		}
		require.Equal(t, m, r.IndexPlansUnNatureOrders)
	}

	ctx := mock.NewContext()
	tablePlan := physicalop.PhysicalTableScan{}.Init(ctx, 10)
	tableInfo := &model.TableInfo{
		IsCommonHandle: false,
		Partition:      nil,
	}
	tablePlan.Table = tableInfo.Clone()
	tablePlan.SetStats(&property.StatsInfo{
		RowCount: 1000,
	})
	tableSchema := expression.NewSchema(
		&expression.Column{ID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)},
		&expression.Column{ID: 2, RetType: types.NewFieldType(mysql.TypeString)},
		&expression.Column{ID: 3, RetType: types.NewFieldType(mysql.TypeFloat)},
	)
	tablePlan.SetSchema(tableSchema.Clone())
	indexPlan := physicalop.PhysicalIndexScan{}.Init(ctx, 11)
	indexPlan.SetStats(&property.StatsInfo{
		RowCount: 1000,
	})
	indexSchema := expression.NewSchema(
		&expression.Column{ID: 2, RetType: types.NewFieldType(mysql.TypeString)},
		&expression.Column{ID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)},
	)
	indexPlan.SetSchema(indexSchema.Clone())

	// test for simple case: tablePlan and indexPlan are single plans without parent
	check := func(p base.Plan) {
		r, ok := p.(*physicalop.PhysicalIndexLookUpReader)
		require.True(t, ok)
		checkPushDownIndexLookUpReaderCommon(r)
		require.Equal(t, map[int]int{
			0: 2,
		}, r.IndexPlansUnNatureOrders)
		require.Len(t, r.TablePlans, 1)
		require.IsType(t, &physicalop.PhysicalTableScan{}, r.TablePlans[0])
		require.Len(t, r.IndexPlans, 3)
		require.IsType(t, &physicalop.PhysicalIndexScan{}, r.IndexPlans[0])
		require.IsType(t, &physicalop.PhysicalTableScan{}, r.IndexPlans[1])
		lookup, ok := r.IndexPlans[2].(*physicalop.PhysicalLocalIndexLookUp)
		require.True(t, ok)
		require.Equal(t, []uint32{1}, lookup.IndexHandleOffsets)
		require.Equal(t, tableSchema.String(), lookup.Schema().String())
		require.Equal(t, 10, lookup.QueryBlockOffset())
		require.Equal(t, tableSchema.String(), r.Schema().String())
		require.Equal(t, 10, lookup.QueryBlockOffset())
	}
	reader := physicalop.PhysicalIndexLookUpReader{
		TablePlan: tablePlan,
		IndexPlan: indexPlan,
		KeepOrder: false,
	}.Init(ctx, tablePlan.QueryBlockOffset(), util.IndexLookUpPushDownByHint)
	check(reader)
	cloned, err := reader.Clone(ctx)
	require.NoError(t, err)
	check(cloned)
	clonedForCache, ok := reader.CloneForPlanCache(ctx)
	require.True(t, ok)
	check(clonedForCache)

	// test for a more complex case: tablePlan and indexPlan are trees
	tablePlan = physicalop.PhysicalTableScan{}.Init(ctx, 10)
	tablePlan.Table = tableInfo.Clone()
	tablePlan.SetStats(&property.StatsInfo{
		RowCount: 500,
	})
	tablePlan.SetSchema(tableSchema.Clone())
	selectionPlan := physicalop.PhysicalSelection{}.Init(ctx, &property.StatsInfo{
		RowCount: 200,
	}, tablePlan.QueryBlockOffset())
	selectionPlan.SetChildren(tablePlan)
	projectionPlan := physicalop.PhysicalProjection{}.Init(ctx, &property.StatsInfo{
		RowCount: 200,
	}, tablePlan.QueryBlockOffset())
	projectionSchema := expression.NewSchema(
		&expression.Column{ID: 2, RetType: types.NewFieldType(mysql.TypeString)},
	)
	projectionPlan.SetSchema(projectionSchema)
	projectionPlan.SetChildren(selectionPlan)
	indexPlan = physicalop.PhysicalIndexScan{}.Init(ctx, 11)
	indexPlan.SetStats(&property.StatsInfo{
		RowCount: 1000,
	})
	indexPlan.SetSchema(indexSchema.Clone())
	limitPlan := physicalop.PhysicalLimit{}.Init(ctx, &property.StatsInfo{
		RowCount: 1000,
	}, indexPlan.QueryBlockOffset())
	limitPlan.SetChildren(indexPlan)

	check = func(p base.Plan) {
		r, ok := p.(*physicalop.PhysicalIndexLookUpReader)
		require.True(t, ok)
		checkPushDownIndexLookUpReaderCommon(reader)
		require.Equal(t, map[int]int{
			1: 3,
		}, r.IndexPlansUnNatureOrders)
		require.Len(t, r.TablePlans, 3)
		require.IsType(t, &physicalop.PhysicalTableScan{}, r.TablePlans[0])
		require.IsType(t, &physicalop.PhysicalSelection{}, r.TablePlans[1])
		require.IsType(t, &physicalop.PhysicalProjection{}, r.TablePlans[2])
		require.Len(t, reader.IndexPlans, 6)
		require.IsType(t, &physicalop.PhysicalIndexScan{}, r.IndexPlans[0])
		require.IsType(t, &physicalop.PhysicalLimit{}, r.IndexPlans[1])
		require.IsType(t, &physicalop.PhysicalTableScan{}, r.IndexPlans[2])
		lookup, ok := r.IndexPlans[3].(*physicalop.PhysicalLocalIndexLookUp)
		require.True(t, ok)
		require.IsType(t, &physicalop.PhysicalSelection{}, r.IndexPlans[4])
		require.IsType(t, &physicalop.PhysicalProjection{}, r.IndexPlans[5])
		require.Equal(t, []uint32{1}, lookup.IndexHandleOffsets)
		require.Equal(t, tableSchema.String(), lookup.Schema().String())
		require.Equal(t, 10, lookup.QueryBlockOffset())
		require.Equal(t, projectionSchema.String(), reader.Schema().String())
		require.Equal(t, 10, lookup.QueryBlockOffset())
	}

	reader = physicalop.PhysicalIndexLookUpReader{
		TablePlan: projectionPlan,
		IndexPlan: limitPlan,
		KeepOrder: false,
	}.Init(ctx, tablePlan.QueryBlockOffset(), util.IndexLookUpPushDownByHint)
	check(reader)
	cloned, err = reader.Clone(ctx)
	require.NoError(t, err)
	check(cloned)
	clonedForCache, ok = reader.CloneForPlanCache(ctx)
	require.True(t, ok)
	check(clonedForCache)
}

func TestStmtMayHaveSchemaReadOnlyTarget(t *testing.T) {
	// A prepared statement skips the per-execution database read-only check
	// only when this returns false, so it must hold for every statement that
	// writes or locks, wherever the write or the lock is nested.
	cases := []struct {
		sql  string
		want bool
	}{
		{"select a from t where a = ?", false},
		{"select a from t where a in (select b from s) union select 1", false},
		{"with c as (select a from t) select * from c join s on c.a = s.b", false},
		{"select a from t for update", true},
		{"select a from t lock in share mode", true},
		{"select a from t where a in (select b from s for update)", true},
		{"with c as (select a from t for update) select * from c", true},
		{"insert into t values (?)", true},
		{"insert into t select b from s", true},
		{"replace into t values (?)", true},
		{"update t set a = ? where a = ?", true},
		{"delete from t where a = ?", true},
		{"delete t from t join s on t.a = s.b", true},
		{"explain analyze insert into t values (1)", true},
		{"create table t1 (a int)", true},
		{"alter table t add column b int", true},
		{"truncate table t", true},
		{"drop table t", true},
		{"alter database d read only = 0", true},
		{"load data infile 'x' into table t", true},
	}
	p := parser.New()
	for _, tc := range cases {
		stmt, err := p.ParseOneStmt(tc.sql, "", "")
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.want, stmtMayHaveSchemaReadOnlyTarget(stmt), tc.sql)
	}
}

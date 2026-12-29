// Copyright 2015 PingCAP, Inc.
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
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/format"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

type plannerSuite struct {
	p    *parser.Parser
	is   infoschema.InfoSchema
	sctx sessionctx.Context
	ctx  base.PlanContext
}

func TestMaskingPolicyScalarSemiJoinInputs(t *testing.T) {
	for _, tp := range []logicalop.JoinType{logicalop.LeftOuterSemiJoin, logicalop.AntiLeftOuterSemiJoin} {
		for _, apply := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/apply=%t", tp, apply), func(t *testing.T) {
				ctx := mock.NewContext().GetPlanCtx()
				column := func(id int64) *expression.Column {
					return &expression.Column{UniqueID: id, RetType: expression.NewOne().RetType.Clone()}
				}
				left := logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
				left.SetSchema(expression.NewSchema(column(1), column(2)))
				left.SetOutputNames(types.NameSlice{types.EmptyName, types.EmptyName})
				right := logicalop.LogicalTableDual{RowCount: 1}.Init(ctx, 0)
				right.SetSchema(expression.NewSchema())
				var p base.LogicalPlan
				if apply {
					p = logicalop.LogicalApply{LogicalJoin: logicalop.LogicalJoin{JoinType: tp}}.Init(ctx, 0)
				} else {
					p = logicalop.LogicalJoin{JoinType: tp}.Init(ctx, 0)
				}
				p.SetChildren(left, right)
				join := maskingScalarJoin(p)
				require.NotNil(t, join)
				generated := column(3)
				join.SetSchema(left.Schema().Clone())
				p.Schema().Append(generated)
				p.SetOutputNames(append(left.OutputNames().Shallow(), types.EmptyName))
				for _, id := range []int64{4, 5} {
					input := column(id)
					left.Schema().Append(input)
					left.SetOutputNames(append(left.OutputNames(), types.EmptyName))
					idx := appendMaskingInput(p, input)
					require.Equal(t, left.Schema().Len()-1, idx)
					require.Equal(t, id, p.Schema().Columns[idx].UniqueID)
					require.Equal(t, generated.UniqueID, p.Schema().Columns[p.Schema().Len()-1].UniqueID)
					_, ok := maskingScalarJoinInputs(p, p.Schema().Len()-1)
					require.True(t, ok)
					_, ok = maskingScalarJoinInputs(p, idx)
					require.False(t, ok)
					join.MergeSchema()
					require.Equal(t, generated.UniqueID, p.Schema().Columns[p.Schema().Len()-1].UniqueID)
					require.Len(t, p.OutputNames(), p.Schema().Len())
					seen := make(map[int64]struct{})
					for _, col := range p.Schema().Columns {
						seen[col.UniqueID] = struct{}{}
					}
					require.Len(t, seen, p.Schema().Len())
				}
			})
		}
	}
}

func (p *plannerSuite) GetParser() *parser.Parser {
	return p.p
}

func (p *plannerSuite) GetIS() infoschema.InfoSchema {
	return p.is
}

func (p *plannerSuite) GetSCtx() sessionctx.Context {
	return p.sctx
}

func CreatePlannerSuite(sctx sessionctx.Context, is infoschema.InfoSchema) (s *plannerSuite) {
	s = new(plannerSuite)
	s.is = is
	s.p = parser.New()
	s.sctx = sctx
	s.ctx = sctx.GetPlanCtx()
	return s
}

func mockViewInvoker() *model.TableInfo {
	selectStmt := "select b,c,d from t"
	col0 := &model.ColumnInfo{
		State:  model.StatePublic,
		Offset: 0,
		Name:   pmodel.NewCIStr("b"),
		ID:     1,
	}
	col1 := &model.ColumnInfo{
		State:  model.StatePublic,
		Offset: 1,
		Name:   pmodel.NewCIStr("c"),
		ID:     2,
	}
	col2 := &model.ColumnInfo{
		State:  model.StatePublic,
		Offset: 2,
		Name:   pmodel.NewCIStr("d"),
		ID:     3,
	}
	view := &model.ViewInfo{SelectStmt: selectStmt, Security: pmodel.SecurityInvoker, Definer: &auth.UserIdentity{Username: "root", Hostname: ""}, Cols: []pmodel.CIStr{col0.Name, col1.Name, col2.Name}}
	table := &model.TableInfo{
		ID:      4,
		Name:    pmodel.NewCIStr("v2"),
		Columns: []*model.ColumnInfo{col0, col1, col2},
		View:    view,
		State:   model.StatePublic,
	}
	return table
}

func createPlannerSuite() (s *plannerSuite) {
	s = new(plannerSuite)
	tblInfos := []*model.TableInfo{
		MockSignedTable(),
		MockUnsignedTable(),
		MockView(),
		MockNoPKTable(),
		MockRangePartitionTable(),
		MockHashPartitionTable(),
		MockListPartitionTable(),
		MockStateNoneColumnTable(),
		MockGlobalIndexHashPartitionTable(),
		mockViewInvoker(),
	}
	id := int64(1)
	for _, tblInfo := range tblInfos {
		tblInfo.ID = id
		id += 1
		pi := tblInfo.GetPartitionInfo()
		if pi == nil {
			continue
		}
		for i := range pi.Definitions {
			pi.Definitions[i].ID = id
			id += 1
		}
	}
	s.is = infoschema.MockInfoSchema(tblInfos)
	ctx := mock.NewContext()
	ctx.Store = &mock.Store{
		Client: &mock.Client{},
	}
	initStatsCtx := mock.NewContext()
	initStatsCtx.Store = &mock.Store{
		Client: &mock.Client{},
	}
	ctx.GetSessionVars().CurrentDB = "test"
	do := domain.NewMockDomain()
	if err := do.CreateStatsHandle(context.Background(), initStatsCtx); err != nil {
		panic(fmt.Sprintf("create mock context panic: %+v", err))
	}
	ctx.BindDomain(do)
	ctx.SetInfoSchema(s.is)
	s.ctx = ctx
	s.sctx = ctx
	domain.GetDomain(s.ctx).MockInfoCacheAndLoadInfoSchema(s.is)
	s.ctx.GetSessionVars().EnableWindowFunction = true
	s.p = parser.New()
	s.p.SetParserConfig(parser.ParserConfig{EnableWindowFunction: true, EnableStrictDoubleTypeCheck: true})
	return
}

func (p *plannerSuite) Close() {
	domain.GetDomain(p.ctx).StatsHandle().Close()
}

func TestPredicatePushDown(t *testing.T) {
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for ith, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		p, err = logicalOptimize(context.TODO(), rule.FlagConvertOuterToInnerJoin|rule.FlagPredicatePushDown|rule.FlagDecorrelate|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[ith] = ToString(p)
		})
		require.Equal(t, output[ith], ToString(p), fmt.Sprintf("for %s %d", ca, ith))
	}
}

// Issue: 31399
func TestImplicitCastNotNullFlag(t *testing.T) {
	ctx := context.Background()
	ca := "select count(*) from t3 group by a having bit_and(b) > 1;"
	comment := fmt.Sprintf("for %s", ca)
	s := createPlannerSuite()
	defer s.Close()
	stmt, err := s.p.ParseOneStmt(ca, "", "")
	require.NoError(t, err, comment)
	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
	require.NoError(t, err)
	p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagJoinReOrder|rule.FlagPruneColumns|rule.FlagEliminateProjection, p.(base.LogicalPlan))
	require.NoError(t, err)
	// AggFuncs[0] is count; AggFuncs[1] is bit_and, args[0] is return type of the implicit cast
	castNotNullFlag := (p.(*logicalop.LogicalProjection).Children()[0].(*logicalop.LogicalSelection).Children()[0].(*logicalop.LogicalAggregation).AggFuncs[1].Args[0].GetType(s.ctx.GetExprCtx().GetEvalCtx()).GetFlag()) & mysql.NotNullFlag
	var nullableFlag uint = 0
	require.Equal(t, nullableFlag, castNotNullFlag)
}

func TestEliminateProjectionUnderUnion(t *testing.T) {
	ctx := context.Background()
	ca := "Select a from t3 join ( (select 127 as IDD from t3) union all (select 1 as IDD from t3) ) u on t3.b = u.IDD;"
	comment := fmt.Sprintf("for %s", ca)
	s := createPlannerSuite()
	defer s.Close()
	stmt, err := s.p.ParseOneStmt(ca, "", "")
	require.NoError(t, err, comment)
	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
	require.NoError(t, err)
	p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagJoinReOrder|rule.FlagPruneColumns|rule.FlagEliminateProjection, p.(base.LogicalPlan))
	require.NoError(t, err)
	// after folding constants, the null flag should keep the same with the old one's (i.e., the schema's).
	schemaNullFlag := p.(*logicalop.LogicalProjection).Children()[0].(*logicalop.LogicalJoin).Children()[1].Children()[1].(*logicalop.LogicalProjection).Schema().Columns[0].RetType.GetFlag() & mysql.NotNullFlag
	exprNullFlag := p.(*logicalop.LogicalProjection).Children()[0].(*logicalop.LogicalJoin).Children()[1].Children()[1].(*logicalop.LogicalProjection).Exprs[0].GetType(s.ctx.GetExprCtx().GetEvalCtx()).GetFlag() & mysql.NotNullFlag
	require.Equal(t, exprNullFlag, schemaNullFlag)
}

func TestJoinPredicatePushDown(t *testing.T) {
	var (
		input  []string
		output []struct {
			Left  string
			Right string
		}
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	ectx := s.ctx.GetExprCtx().GetEvalCtx()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagDecorrelate|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		proj, ok := p.(*logicalop.LogicalProjection)
		require.True(t, ok, comment)
		join, ok := proj.Children()[0].(*logicalop.LogicalJoin)
		require.True(t, ok, comment)
		leftPlan, ok := join.Children()[0].(*logicalop.DataSource)
		require.True(t, ok, comment)
		rightPlan, ok := join.Children()[1].(*logicalop.DataSource)
		require.True(t, ok, comment)
		leftCond := expression.StringifyExpressionsWithCtx(ectx, leftPlan.PushedDownConds)
		rightCond := expression.StringifyExpressionsWithCtx(ectx, rightPlan.PushedDownConds)
		testdata.OnRecord(func() {
			output[i].Left, output[i].Right = leftCond, rightCond
		})
		require.Equal(t, output[i].Left, leftCond, comment)
		require.Equal(t, output[i].Right, rightCond, comment)
	}
}

func TestOuterWherePredicatePushDown(t *testing.T) {
	var (
		input  []string
		output []struct {
			Sel   string
			Left  string
			Right string
		}
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	ectx := s.ctx.GetExprCtx().GetEvalCtx()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagDecorrelate|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		proj, ok := p.(*logicalop.LogicalProjection)
		require.True(t, ok, comment)
		selection, ok := proj.Children()[0].(*logicalop.LogicalSelection)
		require.True(t, ok, comment)
		selCond := expression.StringifyExpressionsWithCtx(ectx, selection.Conditions)
		testdata.OnRecord(func() {
			output[i].Sel = selCond
		})
		require.Equal(t, output[i].Sel, selCond, comment)
		join, ok := selection.Children()[0].(*logicalop.LogicalJoin)
		require.True(t, ok, comment)
		leftPlan, ok := join.Children()[0].(*logicalop.DataSource)
		require.True(t, ok, comment)
		rightPlan, ok := join.Children()[1].(*logicalop.DataSource)
		require.True(t, ok, comment)
		leftCond := expression.StringifyExpressionsWithCtx(ectx, leftPlan.PushedDownConds)
		rightCond := expression.StringifyExpressionsWithCtx(ectx, rightPlan.PushedDownConds)
		testdata.OnRecord(func() {
			output[i].Left, output[i].Right = leftCond, rightCond
		})
		require.Equal(t, output[i].Left, leftCond, comment)
		require.Equal(t, output[i].Right, rightCond, comment)
	}
}

func TestSimplifyOuterJoin(t *testing.T) {
	var (
		input  []string
		output []struct {
			Best     string
			JoinType string
		}
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagConvertOuterToInnerJoin, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		planString := ToString(p)
		testdata.OnRecord(func() {
			output[i].Best = planString
		})
		require.Equal(t, output[i].Best, planString, comment)
		join, ok := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalJoin)
		if !ok {
			join, ok = p.(base.LogicalPlan).Children()[0].Children()[0].(*logicalop.LogicalJoin)
			require.True(t, ok, comment)
		}
		testdata.OnRecord(func() {
			output[i].JoinType = join.JoinType.String()
		})
		require.Equal(t, output[i].JoinType, join.JoinType.String(), comment)
	}
}

func TestAntiSemiJoinConstFalse(t *testing.T) {
	tests := []struct {
		sql      string
		best     string
		joinType string
	}{
		{
			sql:      "select a from t t1 where not exists (select a from t t2 where t1.a = t2.a and t2.b = 1 and t2.b = 2)",
			best:     "Join{DataScan(t1)->DataScan(t2)}(test.t.a,test.t.a)->Projection",
			joinType: "anti semi join",
		},
	}

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for _, ca := range tests {
		comment := fmt.Sprintf("for %s", ca.sql)
		stmt, err := s.p.ParseOneStmt(ca.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagDecorrelate|rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		require.Equal(t, ca.best, ToString(p), comment)
		join, _ := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalJoin)
		require.Equal(t, ca.joinType, join.JoinType.String(), comment)
	}

	for _, keepJoinKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("keepJoinKey=%t", keepJoinKey), func(t *testing.T) {
			s.sctx.GetSessionVars().AlwaysKeepJoinKey = keepJoinKey
			stmt, err := s.p.ParseOneStmt("select a from t t1 where not exists (select a from t t2 where t1.a = t2.a and t1.a = 1)", "", "")
			require.NoError(t, err)
			nodeW := resolve.NewNodeW(stmt)
			p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
			require.NoError(t, err)
			p, err = logicalOptimize(ctx, rule.FlagDecorrelate|rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
			require.NoError(t, err)
			join := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalJoin)
			right := join.Children()[1].(*logicalop.DataSource)
			require.Equal(t, "[eq(1, test.t.a)]", expression.StringifyExpressionsWithCtx(s.ctx.GetExprCtx().GetEvalCtx(), right.PushedDownConds))
			if keepJoinKey {
				require.Len(t, join.EqualConditions, 1)
			} else {
				require.Empty(t, join.EqualConditions)
			}
		})
	}
}

func TestDeriveNotNullConds(t *testing.T) {
	var (
		input  []string
		output []struct {
			Plan  string
			Left  string
			Right string
		}
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	ectx := s.ctx.GetExprCtx().GetEvalCtx()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagDecorrelate, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		testdata.OnRecord(func() {
			output[i].Plan = ToString(p)
		})
		require.Equal(t, output[i].Plan, ToString(p), comment)
		join := p.(base.LogicalPlan).Children()[0].(*logicalop.LogicalJoin)
		left := join.Children()[0].(*logicalop.DataSource)
		right := join.Children()[1].(*logicalop.DataSource)
		leftConds := expression.StringifyExpressionsWithCtx(ectx, left.PushedDownConds)
		rightConds := expression.StringifyExpressionsWithCtx(ectx, right.PushedDownConds)
		testdata.OnRecord(func() {
			output[i].Left, output[i].Right = leftConds, rightConds
		})
		require.Equal(t, output[i].Left, leftConds, comment)
		require.Equal(t, output[i].Right, rightConds, comment)
	}
}

func TestExtraPKNotNullFlag(t *testing.T) {
	sql := "select count(*) from t3"
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	comment := fmt.Sprintf("for %s", sql)
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, comment)
	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
	require.NoError(t, err, comment)
	ds := p.(*logicalop.LogicalProjection).Children()[0].(*logicalop.LogicalAggregation).Children()[0].(*logicalop.DataSource)
	require.Equal(t, "_tidb_rowid", ds.Columns[2].Name.L)
	require.Equal(t, mysql.PriKeyFlag|mysql.NotNullFlag, ds.Columns[2].GetFlag())
	require.Equal(t, mysql.PriKeyFlag|mysql.NotNullFlag, ds.Schema().Columns[2].RetType.GetFlag())
}

func buildLogicPlan4GroupBy(s *plannerSuite, t *testing.T, sql string) (base.Plan, error) {
	sqlMode := s.ctx.GetSessionVars().SQLMode
	mockedTableInfo := MockSignedTable()
	// mock the table info here for later use
	// enable only full group by
	s.ctx.GetSessionVars().SQLMode = sqlMode | mysql.ModeOnlyFullGroupBy
	defer func() { s.ctx.GetSessionVars().SQLMode = sqlMode }() // restore it
	comment := fmt.Sprintf("for %s", sql)
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, comment)

	nodeW := resolve.NewNodeW(stmt)
	tn := stmt.(*ast.SelectStmt).From.TableRefs.Left.(*ast.TableSource).Source.(*ast.TableName)
	nodeW.GetResolveContext().AddTableName(&resolve.TableNameW{
		TableName: tn,
		TableInfo: mockedTableInfo,
	})
	p, err := BuildLogicalPlanForTest(context.Background(), s.sctx, nodeW, s.is)
	return p, err
}

func TestGroupByWhenNotExistCols(t *testing.T) {
	sqlTests := []struct {
		sql              string
		expectedErrMatch string
	}{
		{
			sql:              "select a from t group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
		{
			// has an as column alias
			sql:              "select a as tempField from t group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
		{
			// has as table alias
			sql:              "select tempTable.a from t as tempTable group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.tempTable\\.a'.*",
		},
		{
			// has a func call
			sql:              "select length(a) from t  group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
		{
			// has a func call with two cols
			sql:              "select length(b + a) from t  group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
		{
			// has a func call with two cols
			sql:              "select length(a + b) from t  group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
		{
			// has a func call with two cols
			sql:              "select length(a + b) as tempField from t  group by b",
			expectedErrMatch: ".*contains nonaggregated column 'test\\.t\\.a'.*",
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	for _, test := range sqlTests {
		sql := test.sql
		p, err := buildLogicPlan4GroupBy(s, t, sql)
		require.Nil(t, p)
		require.Error(t, err)
		require.Regexp(t, test.expectedErrMatch, err.Error())
	}
}

func TestDupRandJoinCondsPushDown(t *testing.T) {
	sql := "select * from t as t1 join t t2 on t1.a > rand() and t1.a > rand()"
	comment := fmt.Sprintf("for %s", sql)
	s := createPlannerSuite()
	defer s.Close()
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, comment)
	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(context.Background(), s.sctx, nodeW, s.is)
	require.NoError(t, err, comment)
	p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown, p.(base.LogicalPlan))
	require.NoError(t, err, comment)
	proj, ok := p.(*logicalop.LogicalProjection)
	require.True(t, ok, comment)
	join, ok := proj.Children()[0].(*logicalop.LogicalJoin)
	require.True(t, ok, comment)
	leftPlan, ok := join.Children()[0].(*logicalop.LogicalSelection)
	require.True(t, ok, comment)
	leftCond := expression.StringifyExpressionsWithCtx(s.ctx.GetExprCtx().GetEvalCtx(), leftPlan.Conditions)
	// Condition with mutable function cannot be de-duplicated when push down join conds.
	require.Equal(t, "[gt(cast(test.t.a, double BINARY), rand()) gt(cast(test.t.a, double BINARY), rand())]", leftCond, comment)
}

func TestTablePartition(t *testing.T) {
	variable.EnableMDL.Store(false)
	definitions := []model.PartitionDefinition{
		{
			ID:       41,
			Name:     pmodel.NewCIStr("p1"),
			LessThan: []string{"16"},
		},
		{
			ID:       42,
			Name:     pmodel.NewCIStr("p2"),
			LessThan: []string{"32"},
		},
		{
			ID:       43,
			Name:     pmodel.NewCIStr("p3"),
			LessThan: []string{"64"},
		},
		{
			ID:       44,
			Name:     pmodel.NewCIStr("p4"),
			LessThan: []string{"128"},
		},
		{
			ID:       45,
			Name:     pmodel.NewCIStr("p5"),
			LessThan: []string{"maxvalue"},
		},
	}
	is := MockPartitionInfoSchema(definitions)
	// is1 equals to is without maxvalue partition.
	definitions1 := make([]model.PartitionDefinition, len(definitions)-1)
	copy(definitions1, definitions)
	is1 := MockPartitionInfoSchema(definitions1)
	isChoices := []infoschema.InfoSchema{is, is1}

	var (
		input []struct {
			SQL   string
			IsIdx int
		}
		output []string
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca.SQL)
		stmt, err := s.p.ParseOneStmt(ca.SQL, "", "")
		require.NoError(t, err, comment)
		testdata.OnRecord(func() {

		})
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, isChoices[ca.IsIdx])
		require.NoError(t, err)
		p, err = logicalOptimize(context.TODO(), rule.FlagDecorrelate|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagPredicatePushDown|rule.FlagPartitionProcessor, p.(base.LogicalPlan))
		require.NoError(t, err)
		planString := ToString(p)
		testdata.OnRecord(func() {
			output[i] = planString
		})
		require.Equal(t, output[i], ToString(p), fmt.Sprintf("for %v", ca))
	}
}

func TestSubquery(t *testing.T) {
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for ith, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		if lp, ok := p.(base.LogicalPlan); ok {
			p, err = logicalOptimize(context.TODO(), rule.FlagBuildKeyInfo|rule.FlagDecorrelate|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagSemiJoinRewrite, lp)
			require.NoError(t, err)
		}
		testdata.OnRecord(func() {
			output[ith] = ToString(p)
		})
		require.Equal(t, output[ith], ToString(p), fmt.Sprintf("for %s %d", ca, ith))
	}
}

func TestPlanBuilder(t *testing.T) {
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	s.ctx.GetSessionVars().CostModelVersion = modelVer1
	ctx := context.Background()
	for i, ca := range input {
		comment := fmt.Sprintf("for %s", ca)
		stmt, err := s.p.ParseOneStmt(ca, "", "")
		require.NoError(t, err, comment)

		s.ctx.GetSessionVars().SetHashJoinConcurrency(1)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		if lp, ok := p.(base.LogicalPlan); ok {
			p, err = logicalOptimize(context.TODO(), rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, lp)
			require.NoError(t, err)
		}
		testdata.OnRecord(func() {
			output[i] = ToString(p)
		})
		require.Equal(t, output[i], ToString(p), fmt.Sprintf("for %s", ca))
	}
}

func TestJoinReOrder(t *testing.T) {
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, tt := range input {
		comment := fmt.Sprintf("for %s", tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagJoinReOrder, p.(base.LogicalPlan))
		require.NoError(t, err)
		planString := ToString(p)
		testdata.OnRecord(func() {
			output[i] = planString
		})
		require.Equal(t, output[i], planString, fmt.Sprintf("for %s", tt))
	}
}

func TestEagerAggregation(t *testing.T) {
	var input []string
	var output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	s.ctx.GetSessionVars().AllowAggPushDown = true
	defer func() {
		s.ctx.GetSessionVars().AllowAggPushDown = false
	}()
	for ith, tt := range input {
		comment := fmt.Sprintf("for %s", tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		p, err = logicalOptimize(context.TODO(), rule.FlagBuildKeyInfo|rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagPushDownAgg, p.(base.LogicalPlan))
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[ith] = ToString(p)
		})
		require.Equal(t, output[ith], ToString(p), fmt.Sprintf("for %s %d", tt, ith))
	}
}

func TestColumnPruning(t *testing.T) {
	var (
		input  []string
		output []map[int][]string
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, tt := range input {
		comment := fmt.Sprintf("case:%v sql:\"%s\"", i, tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		lp, err := logicalOptimize(ctx, rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i] = make(map[int][]string)
		})
		checkDataSourceCols(lp, t, output[i], comment)
	}
}

func TestSortByItemsPruning(t *testing.T) {
	var (
		input  []string
		output [][]string
	)
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	testdata.OnRecord(func() {
		output = make([][]string, len(input))
	})

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, tt := range input {
		comment := fmt.Sprintf("for %s", tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		lp, err := logicalOptimize(ctx, rule.FlagEliminateProjection|rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err)
		checkOrderByItems(lp, t, &output[i], comment)
	}
}

func TestProjectionEliminator(t *testing.T) {
	tests := []struct {
		sql  string
		best string
	}{
		{
			sql:  "select 1+num from (select 1+a as num from t) t1;",
			best: "DataScan(t)->Projection",
		}, {
			sql:  "select count(*) from t where a in (select b from t2 where  a is null);",
			best: "Join{DataScan(t)->Dual->Aggr(firstrow(test.t2.b))}(test.t.a,test.t2.b)->Aggr(count(1))->Projection",
		},
	}

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for ith, tt := range tests {
		comment := fmt.Sprintf("for %s", tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		p, err = logicalOptimize(context.TODO(), rule.FlagBuildKeyInfo|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagEliminateProjection, p.(base.LogicalPlan))
		require.NoError(t, err)
		require.Equal(t, tt.best, ToString(p), fmt.Sprintf("for %s %d", tt.sql, ith))
	}
}

func TestCS3389(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	stmt, err := s.p.ParseOneStmt("select count(*) from t where a in (select b from t2 where  a is null);", "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
	require.NoError(t, err)
	p, err = logicalOptimize(context.TODO(), rule.FlagBuildKeyInfo|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagEliminateProjection|rule.FlagJoinReOrder, p.(base.LogicalPlan))
	require.NoError(t, err)

	// Assert that all Projection is not empty and there is no Projection between Aggregation and Join.
	proj, isProj := p.(*logicalop.LogicalProjection)
	require.True(t, isProj)
	require.True(t, len(proj.Exprs) > 0)
	child := proj.Children()[0]
	agg, isAgg := child.(*logicalop.LogicalAggregation)
	require.True(t, isAgg)
	child = agg.Children()[0]
	_, isJoin := child.(*logicalop.LogicalJoin)
	require.True(t, isJoin)
}

func TestAllocID(t *testing.T) {
	ctx := MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	pA := logicalop.DataSource{}.Init(ctx, 0)
	pB := logicalop.DataSource{}.Init(ctx, 0)
	require.Equal(t, pB.ID(), pA.ID()+1)
}

func checkDataSourceCols(p base.LogicalPlan, t *testing.T, ans map[int][]string, comment string) {
	ectx := p.SCtx().GetExprCtx().GetEvalCtx()
	switch v := p.(type) {
	case *logicalop.DataSource, *logicalop.LogicalUnionAll, *logicalop.LogicalLimit:
		testdata.OnRecord(func() {
			ans[p.ID()] = make([]string, p.Schema().Len())
		})
		colList, ok := ans[p.ID()]
		require.True(t, ok, fmt.Sprintf("For %s %T ID %d Not found", comment, v, p.ID()))
		require.Equal(t, len(colList), len(p.Schema().Columns), comment)
		for i, col := range p.Schema().Columns {
			testdata.OnRecord(func() {
				colList[i] = col.StringWithCtx(ectx, errors.RedactLogDisable)
			})
			require.Equal(t, colList[i], col.StringWithCtx(ectx, errors.RedactLogDisable), comment)
		}
	}
	for _, child := range p.Children() {
		checkDataSourceCols(child, t, ans, comment)
	}
}

func checkOrderByItems(p base.LogicalPlan, t *testing.T, colList *[]string, comment string) {
	ectx := p.SCtx().GetExprCtx().GetEvalCtx()
	switch p := p.(type) {
	case *logicalop.LogicalSort:
		testdata.OnRecord(func() {
			*colList = make([]string, len(p.ByItems))
		})
		for i, col := range p.ByItems {
			testdata.OnRecord(func() {
				(*colList)[i] = col.StringWithCtx(ectx, errors.RedactLogDisable)
			})
			s := col.StringWithCtx(ectx, errors.RedactLogDisable)
			require.Equal(t, (*colList)[i], s, comment)
		}
	}
	children := p.Children()
	require.LessOrEqual(t, len(children), 1, fmt.Sprintf("For %v Expected <= 1 Child", comment))
	for _, child := range children {
		checkOrderByItems(child, t, colList, comment)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		sql string
		err *terror.Error
	}{
		{
			sql: "select date_format((1,2), '%H');",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select cast((1,2) as date)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) between (3,4) and (5,6)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) rlike '1'",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) like '1'",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select case(1,2) when(1,2) then true end",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) in ((3,4),(5,6))",
			err: nil,
		},
		{
			sql: "select row(1,(2,3)) in (select a,b from t)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select row(1,2) in (select a,b from t)",
			err: nil,
		},
		{
			sql: "select (1,2) in ((3,4),5)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) is true",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) is null",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (+(1,2))=(1,2)",
			err: nil,
		},
		{
			sql: "select (-(1,2))=(1,2)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2)||(1,2)",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select (1,2) < (3,4)",
			err: nil,
		},
		{
			sql: "select (1,2) < 3",
			err: expression.ErrOperandColumns,
		},
		{
			sql: "select 1, * from t",
			err: plannererrors.ErrInvalidWildCard,
		},
		{
			sql: "select *, 1 from t",
			err: nil,
		},
		{
			sql: "select 1, t.* from t",
			err: nil,
		},
		{
			sql: "select 1 from t t1, t t2 where t1.a > all((select a) union (select a))",
			err: plannererrors.ErrAmbiguous,
		},
		{
			sql: "insert into t set a = 1, b = a + 1",
			err: nil,
		},
		{
			sql: "insert into t set a = 1, b = values(a) + 1",
			err: nil,
		},
		{
			sql: "select a, b, c from t order by 0",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select a, b, c from t order by 4",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select a as c1, b as c1 from t order by c1",
			err: plannererrors.ErrAmbiguous,
		},
		{
			sql: "(select a as b, b from t) union (select a, b from t) order by b",
			err: plannererrors.ErrAmbiguous,
		},
		{
			sql: "(select a as b, b from t) union (select a, b from t) order by a",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select * from t t1 use index(x)",
			err: plannererrors.ErrKeyDoesNotExist,
		},
		{
			sql: "select a from t having c2",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select a from t group by c2 + 1 having c2",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select a as b, b from t having b",
			err: plannererrors.ErrAmbiguous,
		},
		{
			sql: "select a + 1 from t having a",
			err: plannererrors.ErrUnknownColumn,
		},
		{ // issue (#20509)
			sql: "select * from t left join t2 on t.a=t2.a having not (t.a <=> t2.a)",
			err: nil,
		},
		{
			sql: "select a from t having sum(avg(a))",
			err: plannererrors.ErrInvalidGroupFuncUse,
		},
		{
			sql: "select concat(c_str, d_str) from t group by `concat(c_str, d_str)`",
			err: nil,
		},
		{
			sql: "select concat(c_str, d_str) from t group by `concat(c_str,d_str)`",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "select a from t b having b.a",
			err: nil,
		},
		{
			sql: "select b.a from t b having b.a",
			err: nil,
		},
		{
			sql: "select b.a from t b having a",
			err: nil,
		},
		{
			sql: "select a+1 from t having t.a",
			err: plannererrors.ErrUnknownColumn,
		},
		{
			sql: "update T_StateNoneColumn set c = 1 where a = 1",
			err: plannererrors.ErrUnknownColumn,
		},
	}

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for _, tt := range tests {
		sql := tt.sql
		comment := fmt.Sprintf("for %s", sql)
		stmt, err := s.p.ParseOneStmt(sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		_, err = BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		if tt.err == nil {
			require.NoError(t, err, comment)
		} else {
			require.True(t, tt.err.Equal(err), comment)
		}
	}
}

func checkUniqueKeys(p base.LogicalPlan, t *testing.T, ans map[int][][]string, sql string) {
	ectx := p.SCtx().GetExprCtx().GetEvalCtx()
	testdata.OnRecord(func() {
		ans[p.ID()] = make([][]string, len(p.Schema().Keys))
	})
	keyList, ok := ans[p.ID()]
	require.True(t, ok, fmt.Sprintf("for %s, %v not found", sql, p.ID()))
	require.Equal(t, len(keyList), len(p.Schema().Keys), fmt.Sprintf("for %s, %v, the number of key doesn't match, the schema is %s", sql, p.ID(), p.Schema()))
	for i := range keyList {
		testdata.OnRecord(func() {
			keyList[i] = make([]string, len(p.Schema().Keys[i]))
		})
		require.Equal(t, len(keyList[i]), len(p.Schema().Keys[i]), fmt.Sprintf("for %s, %v %v, the number of column doesn't match", sql, p.ID(), keyList[i]))
		for j := range keyList[i] {
			testdata.OnRecord(func() {
				keyList[i][j] = p.Schema().Keys[i][j].StringWithCtx(ectx, errors.RedactLogDisable)
			})
			require.Equal(t, keyList[i][j], p.Schema().Keys[i][j].StringWithCtx(ectx, errors.RedactLogDisable), fmt.Sprintf("for %s, %v %v, column dosen't match", sql, p.ID(), keyList[i]))
		}
	}
	testdata.OnRecord(func() {
		ans[p.ID()] = keyList
	})
	for _, child := range p.Children() {
		checkUniqueKeys(child, t, ans, sql)
	}
}

func TestUniqueKeyInfo(t *testing.T) {
	var input []string
	var output []map[int][][]string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	testdata.OnRecord(func() {
		output = make([]map[int][][]string, len(input))
	})

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for ith, tt := range input {
		comment := fmt.Sprintf("for %s %d", tt, ith)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		lp, err := logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagBuildKeyInfo, p.(base.LogicalPlan))
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[ith] = make(map[int][][]string)
		})
		checkUniqueKeys(lp, t, output[ith], tt)
	}
}

func TestAggPrune(t *testing.T) {
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for i, tt := range input {
		comment := fmt.Sprintf("for %s", tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)
		domain.GetDomain(s.ctx).MockInfoCacheAndLoadInfoSchema(s.is)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)

		p, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain|rule.FlagBuildKeyInfo|rule.FlagEliminateAgg|rule.FlagEliminateProjection, p.(base.LogicalPlan))
		require.NoError(t, err)
		planString := ToString(p)
		testdata.OnRecord(func() {
			output[i] = planString
		})
		require.Equal(t, output[i], planString, comment)
	}
}

func TestVisitInfo(t *testing.T) {
	t.Run("test non-column privilege visit info", testNormalVisitInfo)
	t.Run("test column privilege visit info", testColumnPrivilegeVisitInfo)
	t.Run("test raw select visit info retains fallback", testRawSelectVisitInfoRetainsFallback)
	t.Run("SELECT INTO without execution", testSelectIntoNoExecution)
	t.Run("test column privilege visit info with PointGet", testColumnPrivilegePointGetVisitInfo)
}

func testSelectIntoNoExecution(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	const sql = "SELECT (SELECT a FROM t) INTO OUTFILE 'result'"
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	require.NoError(t, Preprocess(ctx, s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is})))
	processor := hint.NewQBHintHandler(nil)
	stmt.Accept(processor)
	builder, _ := NewPlanBuilder(PlanBuilderOptNoExecution{}).Init(s.ctx, s.is, processor)
	plan, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)

	// The scalar subquery must remain in the plan until execution.
	require.IsType(t, &SelectInto{}, plan)
	require.Contains(t, ToString(plan.(*SelectInto).TargetPlan), "Apply{")
	checkVisitInfo(t, builder.visitInfo, []visitInfo{
		{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
		{mysql.FilePriv, "", "", "", plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("FILE"), false, nil, false},
	}, sql)
}

func testRawSelectVisitInfoRetainsFallback(t *testing.T) {
	const sql = "SELECT a FROM t"
	s := createPlannerSuite()
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	require.NoError(t, Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is})))
	sctx := MockContext()
	builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
	domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
	_, err = builder.Build(context.Background(), nodeW)
	require.NoError(t, err)

	checkRawVisitInfo(t, builder.visitInfo, []visitInfo{
		{mysql.SelectPriv, "test", "t", "*", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
		{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
	}, sql)
}

func testNormalVisitInfo(t *testing.T) {
	tests := []struct {
		sql string
		ans []visitInfo
	}{
		{
<<<<<<< HEAD
			sql: "delete from t",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
=======
			sql: "insert into t (a) values (1)",
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "delete from t where a = 1",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "delete from t order by a",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "delete from t",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		/* Not currently supported. See https://github.com/pingcap/tidb/issues/23644
		{
			sql: "delete from t where 1=1",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, nil, false},
			},
		},
		*/
		{
<<<<<<< HEAD
=======
			sql: "delete from a1 using t as a1 inner join t as a2 where a1.a = a2.a",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "update t set a = 7 where a = 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "update t, (select * from t) a1 set t.a = a1.a;",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "update t a1 set a1.a = a1.a + 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "select a, sum(e) from t group by a",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			sql: "truncate table t",
			ans: []visitInfo{
				{mysql.DropPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "drop table t",
			ans: []visitInfo{
				{mysql.DropPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "create table t (a int)",
			ans: []visitInfo{
				{mysql.CreatePriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "create table t1 like t",
			ans: []visitInfo{
				{mysql.CreatePriv, "test", "t1", "", nil, false, false, nil, false},
				{mysql.SelectPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "create database test",
			ans: []visitInfo{
				{mysql.CreatePriv, "test", "", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "drop database test",
			ans: []visitInfo{
				{mysql.DropPriv, "test", "", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "create index t_1 on t (a)",
			ans: []visitInfo{
				{mysql.IndexPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "drop index e on t",
			ans: []visitInfo{
				{mysql.IndexPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: `grant all privileges on test.* to 'test'@'%'`,
			ans: []visitInfo{
<<<<<<< HEAD
				{mysql.SelectPriv, "test", "", "", nil, false, nil, false},
				{mysql.InsertPriv, "test", "", "", nil, false, nil, false},
				{mysql.UpdatePriv, "test", "", "", nil, false, nil, false},
				{mysql.DeletePriv, "test", "", "", nil, false, nil, false},
				{mysql.CreatePriv, "test", "", "", nil, false, nil, false},
				{mysql.DropPriv, "test", "", "", nil, false, nil, false},
				{mysql.GrantPriv, "test", "", "", nil, false, nil, false},
				{mysql.ReferencesPriv, "test", "", "", nil, false, nil, false},
				{mysql.LockTablesPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateTMPTablePriv, "test", "", "", nil, false, nil, false},
				{mysql.EventPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateRoutinePriv, "test", "", "", nil, false, nil, false},
				{mysql.AlterRoutinePriv, "test", "", "", nil, false, nil, false},
				{mysql.AlterPriv, "test", "", "", nil, false, nil, false},
				{mysql.ExecutePriv, "test", "", "", nil, false, nil, false},
				{mysql.IndexPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateViewPriv, "test", "", "", nil, false, nil, false},
				{mysql.ShowViewPriv, "test", "", "", nil, false, nil, false},
				{mysql.TriggerPriv, "test", "", "", nil, false, nil, false},
=======
				{mysql.SelectPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.UpdatePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.DeletePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.DropPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ReferencesPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.LockTablesPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateTMPTablePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.EventPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateRoutinePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.AlterRoutinePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.AlterPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ExecutePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.IndexPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ShowViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.OperateViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.TriggerPriv, "test", "", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		{
			sql: `grant all privileges on *.* to 'test'@'%'`,
			ans: []visitInfo{
<<<<<<< HEAD
				{mysql.SelectPriv, "", "", "", nil, false, nil, false},
				{mysql.InsertPriv, "", "", "", nil, false, nil, false},
				{mysql.UpdatePriv, "", "", "", nil, false, nil, false},
				{mysql.DeletePriv, "", "", "", nil, false, nil, false},
				{mysql.CreatePriv, "", "", "", nil, false, nil, false},
				{mysql.DropPriv, "", "", "", nil, false, nil, false},
				{mysql.ProcessPriv, "", "", "", nil, false, nil, false},
				{mysql.ReferencesPriv, "", "", "", nil, false, nil, false},
				{mysql.AlterPriv, "", "", "", nil, false, nil, false},
				{mysql.ShowDBPriv, "", "", "", nil, false, nil, false},
				{mysql.SuperPriv, "", "", "", nil, false, nil, false},
				{mysql.ExecutePriv, "", "", "", nil, false, nil, false},
				{mysql.IndexPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateUserPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateTablespacePriv, "", "", "", nil, false, nil, false},
				{mysql.TriggerPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateViewPriv, "", "", "", nil, false, nil, false},
				{mysql.ShowViewPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateRolePriv, "", "", "", nil, false, nil, false},
				{mysql.DropRolePriv, "", "", "", nil, false, nil, false},
				{mysql.CreateTMPTablePriv, "", "", "", nil, false, nil, false},
				{mysql.LockTablesPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateRoutinePriv, "", "", "", nil, false, nil, false},
				{mysql.AlterRoutinePriv, "", "", "", nil, false, nil, false},
				{mysql.EventPriv, "", "", "", nil, false, nil, false},
				{mysql.ShutdownPriv, "", "", "", nil, false, nil, false},
				{mysql.ReloadPriv, "", "", "", nil, false, nil, false},
				{mysql.FilePriv, "", "", "", nil, false, nil, false},
				{mysql.ConfigPriv, "", "", "", nil, false, nil, false},
				{mysql.ReplicationClientPriv, "", "", "", nil, false, nil, false},
				{mysql.ReplicationSlavePriv, "", "", "", nil, false, nil, false},
				{mysql.GrantPriv, "", "", "", nil, false, nil, false},
=======
				{mysql.SelectPriv, "", "", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "", "", "", nil, false, false, nil, false},
				{mysql.UpdatePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DeletePriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DropPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ProcessPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReferencesPriv, "", "", "", nil, false, false, nil, false},
				{mysql.AlterPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShowDBPriv, "", "", "", nil, false, false, nil, false},
				{mysql.SuperPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ExecutePriv, "", "", "", nil, false, false, nil, false},
				{mysql.IndexPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateUserPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateTablespacePriv, "", "", "", nil, false, false, nil, false},
				{mysql.TriggerPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShowViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.OperateViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateRolePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DropRolePriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateTMPTablePriv, "", "", "", nil, false, false, nil, false},
				{mysql.LockTablesPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateRoutinePriv, "", "", "", nil, false, false, nil, false},
				{mysql.AlterRoutinePriv, "", "", "", nil, false, false, nil, false},
				{mysql.EventPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShutdownPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReloadPriv, "", "", "", nil, false, false, nil, false},
				{mysql.FilePriv, "", "", "", nil, false, false, nil, false},
				{mysql.ConfigPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReplicationClientPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReplicationSlavePriv, "", "", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "", "", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		{
			sql: `grant select on test.ttt to 'test'@'%'`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "ttt", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "test", "ttt", "", nil, false, false, nil, false},
			},
		},
		{
			sql: `grant select on ttt to 'test'@'%'`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "ttt", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "test", "ttt", "", nil, false, false, nil, false},
			},
		},
		{
			sql: `revoke all privileges on test.* from 'test'@'%'`,
			ans: []visitInfo{
<<<<<<< HEAD
				{mysql.SelectPriv, "test", "", "", nil, false, nil, false},
				{mysql.InsertPriv, "test", "", "", nil, false, nil, false},
				{mysql.UpdatePriv, "test", "", "", nil, false, nil, false},
				{mysql.DeletePriv, "test", "", "", nil, false, nil, false},
				{mysql.CreatePriv, "test", "", "", nil, false, nil, false},
				{mysql.DropPriv, "test", "", "", nil, false, nil, false},
				{mysql.GrantPriv, "test", "", "", nil, false, nil, false},
				{mysql.ReferencesPriv, "test", "", "", nil, false, nil, false},
				{mysql.LockTablesPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateTMPTablePriv, "test", "", "", nil, false, nil, false},
				{mysql.EventPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateRoutinePriv, "test", "", "", nil, false, nil, false},
				{mysql.AlterRoutinePriv, "test", "", "", nil, false, nil, false},
				{mysql.AlterPriv, "test", "", "", nil, false, nil, false},
				{mysql.ExecutePriv, "test", "", "", nil, false, nil, false},
				{mysql.IndexPriv, "test", "", "", nil, false, nil, false},
				{mysql.CreateViewPriv, "test", "", "", nil, false, nil, false},
				{mysql.ShowViewPriv, "test", "", "", nil, false, nil, false},
				{mysql.TriggerPriv, "test", "", "", nil, false, nil, false},
=======
				{mysql.SelectPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.UpdatePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.DeletePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.DropPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ReferencesPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.LockTablesPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateTMPTablePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.EventPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateRoutinePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.AlterRoutinePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.AlterPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ExecutePriv, "test", "", "", nil, false, false, nil, false},
				{mysql.IndexPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.CreateViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.ShowViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.OperateViewPriv, "test", "", "", nil, false, false, nil, false},
				{mysql.TriggerPriv, "test", "", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		{
			sql: `revoke connection_admin on *.* from u1`,
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", nil, false, false, []string{"CONNECTION_ADMIN"}, true},
			},
		},
		{
			sql: `revoke connection_admin, select on *.* from u1`,
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", nil, false, false, []string{"CONNECTION_ADMIN"}, true},
				{mysql.SelectPriv, "", "", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "", "", "", nil, false, false, nil, false},
			},
		},
		{
			sql: `revoke all privileges on *.* FROM u1`,
			ans: []visitInfo{
<<<<<<< HEAD
				{mysql.SelectPriv, "", "", "", nil, false, nil, false},
				{mysql.InsertPriv, "", "", "", nil, false, nil, false},
				{mysql.UpdatePriv, "", "", "", nil, false, nil, false},
				{mysql.DeletePriv, "", "", "", nil, false, nil, false},
				{mysql.CreatePriv, "", "", "", nil, false, nil, false},
				{mysql.DropPriv, "", "", "", nil, false, nil, false},
				{mysql.ProcessPriv, "", "", "", nil, false, nil, false},
				{mysql.ReferencesPriv, "", "", "", nil, false, nil, false},
				{mysql.AlterPriv, "", "", "", nil, false, nil, false},
				{mysql.ShowDBPriv, "", "", "", nil, false, nil, false},
				{mysql.SuperPriv, "", "", "", nil, false, nil, false},
				{mysql.ExecutePriv, "", "", "", nil, false, nil, false},
				{mysql.IndexPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateUserPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateTablespacePriv, "", "", "", nil, false, nil, false},
				{mysql.TriggerPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateViewPriv, "", "", "", nil, false, nil, false},
				{mysql.ShowViewPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateRolePriv, "", "", "", nil, false, nil, false},
				{mysql.DropRolePriv, "", "", "", nil, false, nil, false},
				{mysql.CreateTMPTablePriv, "", "", "", nil, false, nil, false},
				{mysql.LockTablesPriv, "", "", "", nil, false, nil, false},
				{mysql.CreateRoutinePriv, "", "", "", nil, false, nil, false},
				{mysql.AlterRoutinePriv, "", "", "", nil, false, nil, false},
				{mysql.EventPriv, "", "", "", nil, false, nil, false},
				{mysql.ShutdownPriv, "", "", "", nil, false, nil, false},
				{mysql.ReloadPriv, "", "", "", nil, false, nil, false},
				{mysql.FilePriv, "", "", "", nil, false, nil, false},
				{mysql.ConfigPriv, "", "", "", nil, false, nil, false},
				{mysql.ReplicationClientPriv, "", "", "", nil, false, nil, false},
				{mysql.ReplicationSlavePriv, "", "", "", nil, false, nil, false},
				{mysql.GrantPriv, "", "", "", nil, false, nil, false},
=======
				{mysql.SelectPriv, "", "", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "", "", "", nil, false, false, nil, false},
				{mysql.UpdatePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DeletePriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DropPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ProcessPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReferencesPriv, "", "", "", nil, false, false, nil, false},
				{mysql.AlterPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShowDBPriv, "", "", "", nil, false, false, nil, false},
				{mysql.SuperPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ExecutePriv, "", "", "", nil, false, false, nil, false},
				{mysql.IndexPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateUserPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateTablespacePriv, "", "", "", nil, false, false, nil, false},
				{mysql.TriggerPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShowViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.OperateViewPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateRolePriv, "", "", "", nil, false, false, nil, false},
				{mysql.DropRolePriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateTMPTablePriv, "", "", "", nil, false, false, nil, false},
				{mysql.LockTablesPriv, "", "", "", nil, false, false, nil, false},
				{mysql.CreateRoutinePriv, "", "", "", nil, false, false, nil, false},
				{mysql.AlterRoutinePriv, "", "", "", nil, false, false, nil, false},
				{mysql.EventPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ShutdownPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReloadPriv, "", "", "", nil, false, false, nil, false},
				{mysql.FilePriv, "", "", "", nil, false, false, nil, false},
				{mysql.ConfigPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReplicationClientPriv, "", "", "", nil, false, false, nil, false},
				{mysql.ReplicationSlavePriv, "", "", "", nil, false, false, nil, false},
				{mysql.GrantPriv, "", "", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		{
			sql: `set password for 'root'@'%' = 'xxxxx'`,
			ans: []visitInfo{},
		},
		{
			sql: `show create table test.ttt`,
			ans: []visitInfo{
<<<<<<< HEAD
				{mysql.AllPrivMask, "test", "ttt", "", nil, false, nil, false},
=======
				{mysql.AllPrivMask & (^mysql.CreateTMPTablePriv), "test", "ttt", "", nil, false, false, nil, false},
>>>>>>> 02f6d830ae2 (planner, executor, domain: check privileges for optimizer and statistics statements (#75479))
			},
		},
		{
			sql: "alter table t add column a int(4)",
			ans: []visitInfo{
				{mysql.AlterPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "rename table t_old to t_new",
			ans: []visitInfo{
				{mysql.AlterPriv, "test", "t_old", "", nil, false, false, nil, false},
				{mysql.DropPriv, "test", "t_old", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "test", "t_new", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "test", "t_new", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "alter table t_old rename to t_new",
			ans: []visitInfo{
				{mysql.AlterPriv, "test", "t_old", "", nil, false, false, nil, false},
				{mysql.DropPriv, "test", "t_old", "", nil, false, false, nil, false},
				{mysql.CreatePriv, "test", "t_new", "", nil, false, false, nil, false},
				{mysql.InsertPriv, "test", "t_new", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "alter table t drop partition p0;",
			ans: []visitInfo{
				{mysql.AlterPriv, "test", "t", "", nil, false, false, nil, false},
				{mysql.DropPriv, "test", "t", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "flush privileges",
			ans: []visitInfo{
				{mysql.ReloadPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, nil, false},
			},
		},
		{
			sql: "flush stats_delta ttt",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "ttt", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "flush stats_delta test.ttt, test.*",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "flush stats_delta test.*",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "", "", nil, false, false, nil, false},
			},
		},
		{
			sql: "flush stats_delta *.*",
			ans: []visitInfo{
				{mysql.SelectPriv, "", "", "", plannererrors.ErrPrivilegeCheckFail, false, false, nil, false},
			},
		},
		{
			sql: "SET GLOBAL wait_timeout=12345",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"SYSTEM_VARIABLES_ADMIN"}, false},
			},
		},
		{
			sql: "create placement policy x LEARNERS=1",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"PLACEMENT_ADMIN"}, false},
			},
		},
		{
			sql: "drop placement policy if exists x",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"PLACEMENT_ADMIN"}, false},
			},
		},
		{
			sql: "BACKUP DATABASE test TO 'local:///tmp/a'",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"BACKUP_ADMIN"}, false},
			},
		},
		{
			sql: "RESTORE DATABASE test FROM 'local:///tmp/a'",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"RESTORE_ADMIN"}, false},
			},
		},
		{
			sql: "SHOW BACKUPS",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"BACKUP_ADMIN"}, false},
			},
		},
		{
			sql: "SHOW RESTORES",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"RESTORE_ADMIN"}, false},
			},
		},
		{
			sql: "GRANT rolename TO user1",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"ROLE_ADMIN"}, false},
			},
		},
		{
			sql: "REVOKE rolename FROM user1",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"ROLE_ADMIN"}, false},
			},
		},
		{
			sql: "GRANT BACKUP_ADMIN ON *.* TO user1",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"BACKUP_ADMIN"}, true},
			},
		},
		{
			sql: "GRANT BACKUP_ADMIN ON *.* TO user1 WITH GRANT OPTION",
			ans: []visitInfo{
				{mysql.ExtendedPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, []string{"BACKUP_ADMIN"}, true},
			},
		},
		{
			sql: "RENAME USER user1 to user1_tmp",
			ans: []visitInfo{
				{mysql.CreateUserPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, nil, false},
			},
		},
		{
			sql: "SHOW CONFIG",
			ans: []visitInfo{
				{mysql.ConfigPriv, "", "", "", plannererrors.ErrSpecificAccessDenied, false, false, nil, false},
			},
		},
	}
	for _, tt := range tests {
		s := createPlannerSuite()
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, tt.sql)

		// TODO: to fix, Table 'test.ttt' doesn't exist
		nodeW := resolve.NewNodeW(stmt)
		_ = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		builder.ctx.GetSessionVars().SetHashJoinConcurrency(1)
		_, err = builder.Build(context.TODO(), nodeW)
		require.NoError(t, err, tt.sql)

		checkVisitInfo(t, builder.visitInfo, tt.ans, tt.sql)
		require.Nil(t, TryFastPlan(s.ctx, nodeW))

		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func testColumnPrivilegeVisitInfo(t *testing.T) {
	tests := []struct {
		sql string
		ans []visitInfo
	}{
		// INSERT
		{
			sql: "INSERT INTO t(a) VALUES (1)",
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t2 VALUES (1,2,3),(4,5,6)`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "c", nil, false, nil, false},
			},
		},
		{
			sql: "INSERT INTO t(a) SELECT a FROM t2",
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t2 (SELECT a,b,c FROM t)`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t2 SET a = 1, b = 2`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t(c) SELECT a from t2 ON DUPLICATE KEY UPDATE t.b = t2.b`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "c", nil, false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		// REPLACE
		{
			sql: "REPLACE t(a) VALUES (1)",
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.DeletePriv, "test", "t", "", nil, false, nil, false},
			},
		},
		{
			sql: `REPLACE t2 VALUES (1,2,3),(4,5,6)`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "c", nil, false, nil, false},
				{mysql.DeletePriv, "test", "t2", "", nil, false, nil, false},
			},
		},
		{
			sql: "REPLACE t(a) SELECT a FROM t2",
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", nil, false, nil, false},
			},
		},
		{
			sql: `REPLACE t2 (SELECT a,b,c FROM t)`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t2", "", nil, false, nil, false},
			},
		},
		{
			sql: `REPLACE t2 SET a = 1, b = 2`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t2", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t2", "b", nil, false, nil, false},
				{mysql.DeletePriv, "test", "t2", "", nil, false, nil, false},
			},
		},

		// DELETE
		{
			sql: "delete from t where a > 0 order by b limit 10",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{ // alias
			sql: "delete from a1 using t as a1 inner join t as a2 where a1.a = a2.a",
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{ // multi-tables
			sql: `DELETE t FROM t JOIN t2 WHERE t.a = t2.a`,
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t", "", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{ // multi-tables
			sql: `DELETE FROM t2 USING t JOIN t2 WHERE t.a = t2.a`,
			ans: []visitInfo{
				{mysql.DeletePriv, "test", "t2", "", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},

		// UPDATE
		{
			sql: "update t set a = a + 1 where b = 1 order by c limit 10",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "update t, (select * from t) a1 set t.a = a1.a;",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "f", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "g", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "h", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "i_date", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: "update t a1 set a1.a = a1.a + 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t, t2 SET t.a = t2.b, t2.b = t.a+1 WHERE t.c = t2.c`,
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},
		{
			sql: `WITH cte AS (SELECT a,b,c FROM t2) UPDATE t,cte SET t.a = cte.a WHERE t.b = cte.b AND t.c = cte.c`,
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},

		{
			sql: "select a, sum(e) from t group by a",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
			},
		},

		// View
		{
			sql: `select * from v where b = 1`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
			},
		},
		{
			sql: `select c,d from v where b = 1`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "v"), false, nil, false},
			},
		},
		{
			sql: `select * from v2 where b = 1`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v2"), false, nil, false},
			},
		},
		{
			sql: `select c from v2 where b = 1`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v2"), false, nil, false},
			},
		},

		// Aggregation
		{
			sql: "SELECT min(a), b AS b_alias, max(c) AS c_max FROM t",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "SELECT min(b), c AS c_alias, max(d) AS d_max FROM v",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "v"), false, nil, false},
			},
		},

		// Aggregation with ORDER BY (GROUP_CONCAT)
		{
			sql: "SELECT GROUP_CONCAT(a order by b, c) FROM t",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "SELECT GROUP_CONCAT(d order by b, c) AS a FROM v",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "v"), false, nil, false},
			},
		},

		// Aggregation with window function
		{
			sql: "SELECT SUM(a) OVER(PARTITION BY b ORDER BY c) AS s FROM t",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "SELECT SUM(a) OVER w AS s FROM t WINDOW w AS (PARTITION BY b ORDER BY c)",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "SELECT SUM(d) OVER(PARTITION BY b ORDER BY c) AS s FROM v",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "v"), false, nil, false},
			},
		},

		// CTE
		{
			sql: "with cte as (select 1) select * from cte;",
			ans: []visitInfo{},
		},
		{
			sql: "with recursive cte as (select 1 as a union select a + 1 from cte where a < 3) select * from cte;",
			ans: []visitInfo{},
		},
		{
			sql: "with cte1 as (with cte2 as (select 1) select * from cte2) select * from cte1;",
			ans: []visitInfo{},
		},
		{
			sql: "with cte1 as (with cte2 as (SELECT c from t) select b, cte2.c from t, cte2) select a, cte1.b, cte1.c from t, cte1;",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: "with cte1 as (with cte2 as (SELECT c from t) select b, c2.c from t, cte2 as c2) select a, c1.b, c1.c from t, cte1 as c1;",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: `WITH
							cte1 AS (SELECT a, b FROM t),
							cte2 AS (SELECT c, d FROM t)
						SELECT b, d FROM cte1 JOIN cte2
						WHERE cte1.a = cte2.c;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: `WITH cte (col1, col2) AS
						(
							SELECT 1, 2
							UNION ALL
							SELECT 3, 4
						)
						SELECT col1, col2 FROM cte;`,
			ans: []visitInfo{},
		},
		{
			sql: `WITH RECURSIVE cte (n) AS
						(
							SELECT 1
							UNION ALL
							SELECT n + 1 FROM cte WHERE n < 5
						)
						SELECT * FROM cte;`,
			ans: []visitInfo{},
		},
		{
			sql: `WITH RECURSIVE cte AS
						(
							SELECT 1 AS n, CAST('abc' AS CHAR(20)) AS str
							UNION ALL
							SELECT n + 1, CONCAT(str, str) FROM cte WHERE n < 3
						)
						SELECT * FROM cte;`,
			ans: []visitInfo{},
		},

		// Derived Table
		{
			sql: `SELECT
								b as bid, CAST(UNIX_TIMESTAMP(MIN(c)) AS SIGNED) as cid
						FROM (
										SELECT a, b, MAX(c) AS c
										FROM t WHERE d = 0 GROUP BY a, b
								) tt
						GROUP BY b;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT
							aa, COUNT(DISTINCT bb) AS bbb
						FROM (
								SELECT a as aa, b as bb FROM t
							) AS D;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT
							aa, bb
						FROM (
								SELECT
									aa, COUNT(DISTINCT b) AS bb
								FROM (
										SELECT a AS aa, b FROM t
									) AS D1
								GROUP BY aa
							) AS D2
						WHERE
							bb > 70;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT
								aa, bb, cc
						FROM (
								SELECT a AS aa, b AS bb, c * 2 AS cc FROM t
							) AS tt
						WHERE
							aa > 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT
							AVG(aa)
						FROM (
								SELECT SUM(a) AS aa FROM t
							) AS t1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM (SELECT 1, 2, 3, 4) AS dt;`,
			ans: []visitInfo{},
		},
		{
			sql: `SELECT c FROM t
						WHERE
							t.d > (
								SELECT
									AVG(dt.a)
								FROM (
										SELECT SUM(t2.a) AS a
										FROM t2 WHERE t2.b = t.b GROUP BY t2.c
									) dt
								WHERE
									dt.a > 10
							);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},

		// Join without ON, USING and NATURAL JOIN
		{
			sql: `SELECT t.a, t2.* FROM t CROSS JOIN t2;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a, t2.b, v.c FROM (t JOIN t2) JOIN v`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a, t2.b FROM t JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a, t2.b FROM t CROSS JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a, t2.b FROM t INNER JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a, t2.b FROM t STRAIGHT_JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},

		// Join with ON
		{
			sql: `SELECT t.b FROM t JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.b FROM t CROSS JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.b FROM t LEFT JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.b FROM t RIGHT OUTER JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.b FROM t STRAIGHT_JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t JOIN t2 ON t.b = t2.b`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.c, t.d, t.e, t2.b, t2.c
						FROM t 
								LEFT OUTER JOIN t2 ON t2.a = t.a 
						WHERE t.b = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t JOIN t2 ON t.a = t2.a WHERE t.b > 0`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},

		// Join with USING
		{
			sql: `SELECT t.a FROM t JOIN t2 USING (b)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a FROM t CROSS JOIN t2 USING (b)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a FROM t LEFT JOIN t2 USING (b)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a FROM t RIGHT OUTER JOIN t2 USING (b)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a FROM t STRAIGHT_JOIN t2 USING (b)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t JOIN t2 USING (a)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t2 JOIN v USING (b);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT tt.* FROM (SELECT * FROM t2) tt JOIN t USING (a)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `WITH cte AS (SELECT * FROM t2)
						SELECT cte.* FROM cte JOIN t USING (a)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},

		// Join with NATURAL JOIN
		{
			sql: `SELECT t2.* FROM t2 NATURAL JOIN t;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t2 NATURAL LEFT JOIN t;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t2 NATURAL RIGHT OUTER JOIN t;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT v.* FROM v NATURAL JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM v NATURAL LEFT JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM v NATURAL RIGHT OUTER JOIN t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM (SELECT t2.* FROM t NATURAL JOIN t2) tt;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t2 NATURAL JOIN v;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "v", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT t2.* FROM t2 NATURAL JOIN v2;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "v2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "v2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrViewInvalid.FastGenByArgs("", "v2"), false, nil, false},
			},
		},
		{
			sql: `SELECT tt.* FROM t NATURAL JOIN (SELECT * FROM t2) tt;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `WITH cte AS (SELECT * FROM t2)
						SELECT cte.* FROM t NATURAL JOIN cte;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},

		// Subquery
		{
			sql: `SELECT * FROM (select 1) t2;`,
			ans: []visitInfo{},
		},
		{
			sql: `SELECT tt.a FROM (select 1 as a) tt;`,
			ans: []visitInfo{},
		},
		{
			sql: `SELECT * FROM (select x.a from t2 x) tt;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT b FROM t2 AS t
						WHERE 2 = (SELECT COUNT(*) FROM t2 WHERE t2.a = t.a);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT b FROM t WHERE c > ANY (SELECT a FROM t2);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM t2 WHERE 1 > ALL (SELECT MAX(a) FROM t);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT a,b,c
						FROM t
						WHERE (a,b,c) IN
									(SELECT a,b,c FROM t2);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT DISTINCT a FROM t
						WHERE NOT EXISTS (
							SELECT * FROM t2 as t1 WHERE NOT EXISTS (
								SELECT * FROM t2
								WHERE t2.a = t1.a
								AND t2.b = t.b));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM t2
						WHERE a = ANY (SELECT a FROM t WHERE t2.b = t.b);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT a FROM t2 AS x
						WHERE x.a = (SELECT a FROM t AS x
							WHERE x.a = (SELECT a FROM t2 WHERE x.b = t2.a));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT * FROM t2
						WHERE ( SELECT a FROM t WHERE t.a=t2.a ) > 0;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},

		{
			sql: `SELECT t.b FROM t
						LEFT OUTER JOIN
								(SELECT a, COUNT(*) AS ct FROM t2 GROUP BY a) AS derived
						ON  t.a = derived.a AND ct > 0
						WHERE derived.a > 0;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT min(a) AS a, q.b, q.c, q.d
						FROM (
								SELECT b, max(c) AS c, d FROM pt1 PARTITION(p1) p
								WHERE e > 100 GROUP BY b, d
							) AS n
							JOIN pt1 PARTITION(p1) q
							ON n.b = q.b AND n.c = q.c AND n.d = q.d
						GROUP BY b, c, d;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "pt1", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "pt1"), false, nil, false},
				{mysql.SelectPriv, "test", "pt1", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "pt1"), false, nil, false},
				{mysql.SelectPriv, "test", "pt1", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "pt1"), false, nil, false},
				{mysql.SelectPriv, "test", "pt1", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "pt1"), false, nil, false},
				{mysql.SelectPriv, "test", "pt1", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "pt1"), false, nil, false},
			},
		},
		{
			sql: `SELECT 1 AS one 
						FROM t 
						WHERE t.a IN ( 
								SELECT t3.a 
								FROM t3 
								WHERE t3.b IN ( 
										SELECT t2.a 
										FROM t2 
										WHERE t2.c = 1 AND t2.b IN ( 1 ) 
								) 
						) AND t.b = 1 LIMIT 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t3", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t3"), false, nil, false},
				{mysql.SelectPriv, "test", "t3", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t3"), false, nil, false},
			},
		},
		{
			sql: `SELECT t.a 
						FROM t 
						WHERE t.b = 1 AND t.c IN ( 
								SELECT t2.a 
								FROM t2 
								WHERE t2.b IS NOT NULL 
						);`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
			},
		},
		{
			sql: `SELECT COUNT(*) 
						FROM ( 
								SELECT 1 AS ONE 
								FROM t 
								WHERE t.a = 1 AND t.b = 1 AND t.c = 1 
								LIMIT 1 
						) sub;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},

		// Function Call
		{
			sql: `SELECT count(a) FROM t`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT 1 FROM (SELECT count(a) FROM t) tt`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT 1 FROM (SELECT count(*) FROM t) tt`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "*", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT sum(a) FROM t`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT count(*) FROM t`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "*", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT count(1) FROM t`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "*", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT count(*) FROM t JOIN t2 ON t.a = t2.a`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
			},
		},

		// Non-PointGet
		{
			sql: "delete from t where a > 1",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: "update t set a = 7 where a > 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `WITH CTE AS (SELECT a,b FROM t) SELECT b FROM cte where a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `WITH CTE AS (SELECT b FROM t WHERE a = 1) SELECT * FROM cte;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT b FROM t where a > 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT c, d, e FROM t WHERE (c, d, e) not in ((1, 1, 1), (2, 2, 2))`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
			},
		},
		{
			sql: "select * from t where a != 1",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "f", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "g", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "h", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "i_date", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = 1 WHERE a != 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = b+1 WHERE a != 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = a + 1 WHERE (c, d, e) not in ((1,1,1),(2,2,2));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `DELETE FROM t WHERE a != 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `DELETE FROM t WHERE (c, d, e) not in ((1,1,1),(2,2,2));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},

		// CREATE VIEW
		{
			sql: `create view v1 as select a,b,c from t`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.CreateViewPriv, "test", "v1", "", nil, false, nil, false},
			},
		},
		{
			sql: `create view v1 as select a,b,c from t union select a,b,c from t2`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t2"), false, nil, false},
				{mysql.CreateViewPriv, "test", "v1", "", nil, false, nil, false},
			},
		},
		{
			sql: `create view v1 as with cte as (select a,b,c from t) select * from cte`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.CreateViewPriv, "test", "v1", "", nil, false, nil, false},
			},
		},
		{
			sql: `create view v1 as (select a,b,c from t)`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.CreateViewPriv, "test", "v1", "", nil, false, nil, false},
			},
		},

		// INSERT INTO ... SELECT
		{
			sql: `INSERT INTO t (a,b,c) SELECT * FROM t2`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t (a,b,c) (SELECT * FROM t2)`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t (a,b,c) WITH cte AS (SELECT * FROM t2) SELECT * FROM cte`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
			},
		},
		{
			sql: `INSERT INTO t (a,b,c) SELECT * FROM t2 UNION SELECT a,b,c FROM t`,
			ans: []visitInfo{
				{mysql.InsertPriv, "test", "t", "a", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "b", nil, false, nil, false},
				{mysql.InsertPriv, "test", "t", "c", nil, false, nil, false},
				{mysql.SelectPriv, "test", "t2", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t2", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t2"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
			},
		},
	}

	for _, tt := range tests {
		s := createPlannerSuite()
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, tt.sql)

		nodeW := resolve.NewNodeW(stmt)
		require.NoError(t, Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is})))
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		builder.ctx.GetSessionVars().SetHashJoinConcurrency(1)
		_, err = builder.Build(context.TODO(), nodeW)
		require.NoError(t, err, tt.sql)
		checkVisitInfo(t, builder.visitInfo, tt.ans, tt.sql)

		require.Nil(t, TryFastPlan(s.ctx, nodeW), tt.sql)
	}
}

func testColumnPrivilegePointGetVisitInfo(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/point-get-visit-info", `return(true)`)
	tests := []struct {
		sql string
		ans []visitInfo
	}{
		// DELETE
		{
			sql: `DELETE FROM t WHERE a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: "DELETE FROM t AS tt WHERE a = 1",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},
		{
			sql: `DELETE FROM t WHERE (c, d, e) in ((1,1,1),(2,2,2));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
				{mysql.DeletePriv, "test", "t", "", plannererrors.ErrTableaccessDenied.FastGenByArgs("DELETE", "", "", "t"), false, nil, false},
			},
		},

		// UPDATE
		{
			sql: "update t set a = 7 where a = 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: "update t as tt set a = 7 where a = 1",
			ans: []visitInfo{
				{mysql.UpdatePriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = 1 WHERE a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = b+1 WHERE a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `UPDATE t SET b = a + 1 WHERE (c, d, e) in ((1,1,1),(2,2,2));`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
				{mysql.UpdatePriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("UPDATE", "", "", "b", "t"), false, nil, false},
			},
		},

		// SELECT
		{
			sql: `SELECT b FROM t where a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT b AS bb FROM t AS tt where a = 1;`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "b", "t"), false, nil, false},
			},
		},
		{
			sql: `SELECT c, d, e FROM t WHERE (c, d, e) in ((1, 1, 1), (2, 2, 2))`,
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "c", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "d", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "e", "t"), false, nil, false},
			},
		},
		{
			sql: "select * from t where a = 1",
			ans: []visitInfo{
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", "", "", "a", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "a", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "b", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "c_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "d_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "e_str", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "f", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "g", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "h", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
				{mysql.SelectPriv, "test", "t", "i_date", plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", "", "", "t"), false, nil, false},
			},
		},
	}

	for _, tt := range tests {
		s := createPlannerSuite()
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, tt.sql)

		nodeW := resolve.NewNodeW(stmt)
		require.NoError(t, Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is})))
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		builder.ctx.GetSessionVars().SetHashJoinConcurrency(1)
		_, err = builder.Build(context.TODO(), nodeW)
		require.NoError(t, err, tt.sql)
		checkVisitInfo(t, builder.visitInfo, tt.ans, tt.sql)
		fp := TryFastPlan(s.ctx, nodeW)
		require.NotNil(t, fp, "expect '%s' to get point get plan", tt.sql)
		checkVisitInfo(t, pointGetVisitInfo4Test, tt.ans, tt.sql)
	}
}

type visitInfoArray []visitInfo

func (v visitInfoArray) Len() int {
	return len(v)
}

func (v visitInfoArray) Less(i, j int) bool {
	if v[i].privilege != v[j].privilege {
		return v[i].privilege < v[j].privilege
	}
	if v[i].db != v[j].db {
		return v[i].db < v[j].db
	}
	if v[i].table != v[j].table {
		return v[i].table < v[j].table
	}
	if v[i].column != v[j].column {
		return v[i].column < v[j].column
	}
	if v[i].err == nil {
		return true
	} else if v[j].err == nil {
		return false
	} else if v[i].err != nil && v[j].err != nil {
		return v[i].err.Error() < v[j].err.Error()
	}

	return false
}

func (v visitInfoArray) Swap(i, j int) {
	v[i], v[j] = v[j], v[i]
}

func unique(v []visitInfo) []visitInfo {
	same := func(a, b *visitInfo) bool {
		if a.privilege == b.privilege &&
			a.db == b.db &&
			a.table == b.table &&
			a.column == b.column &&
			a.alterWritable == b.alterWritable &&
			reflect.DeepEqual(a.dynamicPrivs, b.dynamicPrivs) &&
			a.dynamicWithGrant == b.dynamicWithGrant {
			if a.err == nil && b.err == nil {
				return true
			}
			if a.err == nil || b.err == nil {
				return false
			}
			return a.err.Error() == b.err.Error()
		}
		return false
	}
	repeat := 0
	for i := 1; i < len(v); i++ {
		if same(&v[i], &v[i-1]) {
			repeat++
		} else {
			v[i-repeat] = v[i]
		}
	}
	return v[:len(v)-repeat]
}

// effectiveVisitInfoForTest ignores intentionally retained fallback SELECT
// requirements when a concrete column requirement exists for the same table.
func effectiveVisitInfoForTest(vs []visitInfo) []visitInfo {
	withConcreteColumn := make(map[[2]string]struct{}, len(vs))
	for _, v := range vs {
		if v.privilege == mysql.SelectPriv && v.column != "" && v.column != "*" {
			withConcreteColumn[[2]string{v.db, v.table}] = struct{}{}
		}
	}
	return slices.DeleteFunc(vs, func(v visitInfo) bool {
		_, concrete := withConcreteColumn[[2]string{v.db, v.table}]
		return concrete && v.privilege == mysql.SelectPriv && v.column == "*"
	})
}

func checkVisitInfo(t *testing.T, actual, expected []visitInfo, comment string) {
	actual = effectiveVisitInfoForTest(actual)
	checkRawVisitInfo(t, actual, expected, comment)
}

func checkRawVisitInfo(t *testing.T, actual, expected []visitInfo, comment string) {
	sort.Sort(visitInfoArray(actual))
	sort.Sort(visitInfoArray(expected))
	actual = unique(actual)
	expected = unique(expected)

	info := func(vs []visitInfo) string {
		var sb strings.Builder
		for _, v := range vs {
			sb.WriteString(mysql.Priv2Str[v.privilege])
			sb.WriteString(fmt.Sprintf(" %s.%s.%s", v.db, v.table, v.column))
			if v.err != nil {
				sb.WriteString(fmt.Sprintf(" err:%s", v.err.Error()))
			}
			sb.WriteByte('\n')
		}
		return sb.String()
	}
	require.Equal(t, len(expected), len(actual), "sql: %s\nactual visitinfo: %s", comment, info(actual))
	for i := range actual {
		// loose compare errors for code match
		require.True(t, terror.ErrorEqual(expected[i].err, actual[i].err),
			"expected %v, actual %v for %s\n%s\n%s\n", expected[i].err, actual[i].err, comment,
			info(expected), info(actual))
		// compare remainder
		actual[i].err = expected[i].err
		require.Equal(t, expected[i], actual[i], comment)
	}
}

func TestUnion(t *testing.T) {
	var input []string
	var output []struct {
		Best string
		Err  bool
	}
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range input {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		plan, err := builder.Build(ctx, nodeW)
		testdata.OnRecord(func() {
			output[i].Err = err != nil
		})
		if output[i].Err {
			require.Error(t, err)
			domain.GetDomain(sctx).StatsHandle().Close()
			continue
		}
		require.NoError(t, err, comment)
		p := plan.(base.LogicalPlan)
		p, err = logicalOptimize(ctx, builder.optFlag, p)
		testdata.OnRecord(func() {
			output[i].Best = ToString(p)
		})
		require.NoError(t, err)
		require.Equal(t, output[i].Best, ToString(p), comment)
		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestTopNPushDown(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		// if true, test will too slow to run.
		conf.Performance.EnableStatsCacheMemQuota = false
	})
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range input {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		p, err := builder.Build(ctx, nodeW)
		require.NoError(t, err)
		p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i] = ToString(p)
		})
		require.Equal(t, output[i], ToString(p), comment)

		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestNameResolver(t *testing.T) {
	tests := []struct {
		sql string
		err string
	}{
		{"select a from t", ""},
		{"select c3 from t", "[planner:1054]Unknown column 'c3' in 'field list'"},
		{"select c1 from t4", "[schema:1146]Table 'test.t4' doesn't exist"},
		{"select * from t", ""},
		{"select t.* from t", ""},
		{"select t2.* from t", "[planner:1051]Unknown table 't2'"},
		{"select b as a, c as a from t group by a", "[planner:1052]Column 'a' in group statement is ambiguous"},
		{"select 1 as a, b as a, c as a from t group by a", ""},
		{"select a, b as a from t group by a+1", ""},
		{"select c, a as c from t order by c+1", ""},
		{"select * from t as t1, t as t2 join t as t3 on t2.a = t3.a", ""},
		{"select * from t as t1, t as t2 join t as t3 on t1.c1 = t2.a", "[planner:1054]Unknown column 't1.c1' in 'on clause'"},
		{"select a from t group by a having a = 3", ""},
		{"select a from t group by a having c2 = 3", "[planner:1054]Unknown column 'c2' in 'having clause'"},
		{"select a from t where exists (select b)", ""},
		{"select cnt from (select count(a) as cnt from t group by b) as t2 group by cnt", ""},
		{"select a from t where t11.a < t.a", "[planner:1054]Unknown column 't11.a' in 'where clause'"},
		{"select a from t having t11.c1 < t.a", "[planner:1054]Unknown column 't11.c1' in 'having clause'"},
		{"select a from t where t.a < t.a order by t11.c1", "[planner:1054]Unknown column 't11.c1' in 'order clause'"},
		{"select a from t group by t11.c1", "[planner:1054]Unknown column 't11.c1' in 'group statement'"},
		{"delete a from (select * from t ) as a, t", "[planner:1288]The target table a of the DELETE is not updatable"},
		{"delete b from (select * from t ) as a, t", "[planner:1109]Unknown table 'b' in MULTI DELETE"},
		{"select '' as fakeCol from t group by values(fakeCol)", "[planner:1054]Unknown column '' in 'VALUES() function'"},
		{"update t, (select * from t) as b set b.a = t.a", "[planner:1288]The target table b of the UPDATE is not updatable"},
		{"select row_number() over () from t group by 1", "[planner:1056]Can't group on 'row_number() over ()'"},
		{"select row_number() over () as x from t group by 1", "[planner:1056]Can't group on 'x'"},
		{"select sum(a) as x from t group by 1", "[planner:1056]Can't group on 'x'"},
	}

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.Background()
	for _, test := range tests {
		comment := fmt.Sprintf("for %s", test.sql)
		stmt, err := s.p.ParseOneStmt(test.sql, "", "")
		require.NoError(t, err, comment)
		s.ctx.GetSessionVars().SetHashJoinConcurrency(1)

		nodeW := resolve.NewNodeW(stmt)
		_, err = BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		if test.err == "" {
			require.NoError(t, err)
		} else {
			require.EqualError(t, err, test.err)
		}
	}

	// Wide select lists (at least projNameIndexThreshold fields and input names;
	// t has 12 columns) resolve their fields through the projection name index.
	// Check when the index is used, that lookups fall back to scanning once a
	// subquery in the select list grows the input plan (and so its names), that
	// a nested wide projection inside such a subquery uses its own index, that
	// the index is restored afterwards, and that every field still resolves to
	// the right input column.
	type lookup struct {
		tbl     string
		indexed bool
	}
	var lookups []lookup
	fieldNameLookupHookForTest = func(v *ast.ColumnName, indexed bool) {
		lookups = append(lookups, lookup{v.Table.L, indexed})
	}
	defer func() { fieldNameLookupHookForTest = nil }()
	for _, tc := range []struct {
		sql string
		// indexed gives, per table alias, how many lookups the index served
		// (exactly; no other lookup may use it). scanned gives, for the listed
		// aliases, how many lookups fell back to scanning.
		indexed, scanned map[string]int
		err              string
	}{
		{
			sql:     "select t1.*, t2.*, t3.* from t t1, t t2, t t3",
			indexed: map[string]int{"t1": 12, "t2": 12, "t3": 12},
		},
		{
			// The correlated scalar subquery adds an Apply, so the fields after it
			// resolve against a different names slice and must scan.
			sql:     "select t1.*, t2.*, (select max(s.a) from t s where s.b = t1.c), t3.* from t t1, t t2, t t3",
			indexed: map[string]int{"t1": 12, "t2": 12},
			scanned: map[string]int{"t3": 12},
		},
		{
			// The EXISTS subquery builds its own wide projection, which indexes its
			// own input names; the outer index is restored after it.
			sql:     "select t1.*, t2.*, exists (select s1.*, s2.*, s3.* from t s1, t s2, t s3 where s1.a = t1.a), t3.* from t t1, t t2, t t3",
			indexed: map[string]int{"t1": 12, "t2": 12, "s1": 12, "s2": 12, "s3": 12},
			scanned: map[string]int{"t3": 12},
		},
		{
			sql:     "select t1.*, t2.*, t3.*, a from t t1, t t2, t t3",
			indexed: map[string]int{"t1": 12, "t2": 12, "t3": 12, "": 1},
			err:     "[planner:1052]Column 'a' in field list is ambiguous",
		},
	} {
		comment := fmt.Sprintf("for %s", tc.sql)
		lookups = lookups[:0]
		stmt, err := s.GetParser().ParseOneStmt(tc.sql, "", "")
		require.NoError(t, err, comment)
		builder, _ := NewPlanBuilder().Init(s.GetSCtx().GetPlanCtx(), s.GetIS(), hint.NewQBHintHandler(nil))
		p, err := builder.Build(ctx, resolve.NewNodeW(stmt))
		require.Nil(t, builder.projNameIndex, comment)
		gotIndexed, gotScanned := map[string]int{}, map[string]int{}
		for _, l := range lookups {
			if l.indexed {
				gotIndexed[l.tbl]++
			} else {
				gotScanned[l.tbl]++
			}
		}
		require.Equal(t, tc.indexed, gotIndexed, comment)
		for tbl, n := range tc.scanned {
			require.Equal(t, n, gotScanned[tbl], "%s table %s", comment, tbl)
		}
		if tc.err != "" {
			require.EqualError(t, err, tc.err, comment)
			continue
		}
		require.NoError(t, err, comment)
		// Every output column of the top projection is the input column with the
		// same table and column name.
		proj, ok := p.(*logicalop.LogicalProjection)
		require.True(t, ok, comment)
		child := proj.Children()[0]
		for i, expr := range proj.Exprs {
			col, ok := expr.(*expression.Column)
			if !ok || proj.OutputNames()[i].TblName.L == "" {
				continue
			}
			j := child.Schema().ColumnIndex(col)
			require.GreaterOrEqual(t, j, 0, "%s field %d", comment, i)
			require.Equal(t, proj.OutputNames()[i].TblName.L, child.OutputNames()[j].TblName.L, "%s field %d", comment, i)
			require.Equal(t, proj.OutputNames()[i].ColName.L, child.OutputNames()[j].ColName.L, "%s field %d", comment, i)
		}
	}
}

func TestOuterJoinEliminator(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		// if true, test will too slow to run.
		conf.Performance.EnableStatsCacheMemQuota = false
	})
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range input {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt)
		stmt, err := s.p.ParseOneStmt(tt, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		p, err := builder.Build(ctx, nodeW)
		require.NoError(t, err)
		p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
		require.NoError(t, err)
		planString := ToString(p)
		testdata.OnRecord(func() {
			output[i] = planString
		})
		require.Equal(t, output[i], planString, comment)

		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestSelectView(t *testing.T) {
	tests := []struct {
		sql  string
		best string
	}{
		{
			sql:  "select * from v",
			best: "DataScan(t)->Projection",
		},
		{
			sql:  "select v.b, v.c, v.d from v",
			best: "DataScan(t)->Projection",
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range tests {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		p, err := builder.Build(ctx, nodeW)
		require.NoError(t, err)
		p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
		require.NoError(t, err)
		require.Equal(t, tt.best, ToString(p), comment)
		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

type plannerSuiteWithOptimizeVars struct {
	*plannerSuite
	optimizeVars map[string]string
}

func TestWindowFunction(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		// if true, test will too slow to run.
		conf.Performance.EnableStatsCacheMemQuota = false
	})
	s := new(plannerSuiteWithOptimizeVars)
	s.plannerSuite = createPlannerSuite()
	defer s.plannerSuite.Close()

	s.optimizeVars = map[string]string{
		variable.TiDBWindowConcurrency: "1",
		variable.TiDBCostModelVersion:  "1",
	}
	defer func() {
		s.optimizeVars = nil
	}()
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	s.doTestWindowFunction(t, input, output)
}

func TestWindowParallelFunction(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		// if true, test will too slow to run.
		conf.Performance.EnableStatsCacheMemQuota = false
	})
	s := new(plannerSuiteWithOptimizeVars)
	s.plannerSuite = createPlannerSuite()
	defer s.plannerSuite.Close()
	s.optimizeVars = map[string]string{
		variable.TiDBWindowConcurrency: "4",
		variable.TiDBCostModelVersion:  "1",
	}
	defer func() {
		s.optimizeVars = nil
	}()
	var input, output []string
	planSuiteUnexportedData.LoadTestCases(t, &input, &output)
	s.doTestWindowFunction(t, input, output)
}

func (s *plannerSuiteWithOptimizeVars) doTestWindowFunction(t *testing.T, input, output []string) {
	ctx := context.TODO()
	for i, tt := range input {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt)
		p, stmt, err := s.optimize(ctx, tt)
		if err != nil {
			testdata.OnRecord(func() {
				output[i] = err.Error()
			})
			require.EqualError(t, err, output[i], comment)
			continue
		}
		testdata.OnRecord(func() {
			output[i] = ToString(p)
		})
		require.Equal(t, output[i], ToString(p), comment)

		var sb strings.Builder
		// After restore, the result should be the same.
		err = stmt.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb))
		require.NoError(t, err)
		p, _, err = s.optimize(ctx, sb.String())
		if err != nil {
			require.EqualError(t, err, output[i], comment)
			continue
		}
		require.Equal(t, output[i], ToString(p), comment)
	}
}

func (s *plannerSuiteWithOptimizeVars) optimize(ctx context.Context, sql string) (base.PhysicalPlan, ast.Node, error) {
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	if err != nil {
		return nil, nil, err
	}
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
	if err != nil {
		return nil, nil, err
	}

	sctx := MockContext()
	// Plan assertions inspect literal frame bounds.
	sctx.GetSessionVars().EnableRedactLog = variable.Off
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	for k, v := range s.optimizeVars {
		if err = sctx.GetSessionVars().SetSystemVar(k, v); err != nil {
			return nil, nil, err
		}
	}
	builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
	domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
	p, err := builder.Build(ctx, nodeW)
	if err != nil {
		return nil, nil, err
	}
	p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
	if err != nil {
		return nil, nil, err
	}
	p, _, err = physicalOptimize(p.(base.LogicalPlan), &PlanCounterDisabled)
	return p.(base.PhysicalPlan), stmt, err
}

func byItemsToProperty(byItems []*util.ByItems) *property.PhysicalProperty {
	pp := &property.PhysicalProperty{}
	for _, item := range byItems {
		pp.SortItems = append(pp.SortItems, property.SortItem{Col: item.Expr.(*expression.Column), Desc: item.Desc})
	}
	return pp
}

func getIndexPathName(path *util.AccessPath) string {
	if path.IsTablePath() {
		return "PRIMARY_KEY"
	}
	return path.Index.Name.O
}

func pathsName(paths []*candidatePath) string {
	var names []string
	for _, path := range paths {
		if len(path.path.PartialIndexPaths) != 0 {
			var partialIndexPahtNames []string
			for _, partialIndexPath := range path.path.PartialIndexPaths {
				partialIndexPahtNames = append(partialIndexPahtNames, getIndexPathName(partialIndexPath))
			}
			names = append(names, "["+strings.Join(partialIndexPahtNames, ",")+"]")
		} else {
			names = append(names, getIndexPathName(path.path))
		}
	}
	return strings.Join(names, ",")
}

func TestSkylinePruning(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune"))
	}()

	tests := []struct {
		sql    string
		result string
	}{
		{
			sql:    "select * from t",
			result: "PRIMARY_KEY",
		},
		{
			sql:    "select * from t order by f",
			result: "PRIMARY_KEY,f,f_g",
		},
		{
			sql:    "select * from t where a > 1",
			result: "PRIMARY_KEY",
		},
		{
			sql:    "select * from t where a > 1 order by f",
			result: "PRIMARY_KEY,f,f_g",
		},
		{
			sql:    "select * from t where f > 1",
			result: "PRIMARY_KEY,f,f_g",
		},
		{
			sql:    "select f from t where f > 1",
			result: "f,f_g",
		},
		{
			sql:    "select f from t where f > 1 order by a",
			result: "PRIMARY_KEY,f,f_g",
		},
		{
			sql:    "select * from t where f > 1 and g > 1",
			result: "f_g",
		},
		{
			sql:    "select count(1) from t",
			result: "PRIMARY_KEY,c_d_e,f,g,f_g,c_d_e_str,e_d_c_str_prefix",
		},
		{
			sql:    "select * from t where f > 3 and g = 5",
			result: "g,f_g",
		},
		{
			sql:    "select * from t where g = 5 order by f",
			result: "PRIMARY_KEY,g,f_g",
		},
		{
			sql:    "select * from t where d = 3 order by c, e",
			result: "PRIMARY_KEY,c_d_e",
		},
		{
			sql:    "select * from t where d = 1 and f > 1 and g > 1 order by c, e",
			result: "PRIMARY_KEY,c_d_e,g,f_g",
		},
		{
			sql:    "select * from pt2_global_index where b > 1 order by b",
			result: "PRIMARY_KEY,b_global,b_c_global",
		},
		{
			sql:    "select b from pt2_global_index where b > 1 order by b",
			result: "b_global,b_c_global",
		},
		{
			sql:    "select * from pt2_global_index where b > 1 or g = 5",
			result: "PRIMARY_KEY,[b_global,g]",
		},
		{
			sql:    "select * from pt2_global_index where b > 1 and c > 1",
			result: "PRIMARY_KEY,c_d_e,b_c_global", // will prune `b_c`
		},
		{
			sql:    "select * from pt2_global_index where b > 1 and c > 1 and d > 1",
			result: "PRIMARY_KEY,c_d_e,b_c_global", // will prune `b_c` and keep `c_d_e`
		},
		{
			sql:    "select * from pt2_global_index where c > 1 and d > 1 and e > 1",
			result: "c_d_e", // will prune `b_c` and `b_c_global`
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range tests {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		builder.ctx.GetSessionVars().StmtCtx.UseDynamicPruneMode = true
		builder.ctx.GetSessionVars().PartitionPruneMode.Store("dynamic")
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		p, err := builder.Build(ctx, nodeW)
		if err != nil {
			require.EqualError(t, err, tt.result, comment)
			domain.GetDomain(sctx).StatsHandle().Close()
			continue
		}
		require.NoError(t, err, comment)
		p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		lp := p.(base.LogicalPlan)
		_, err = lp.RecursiveDeriveStats(nil)
		require.NoError(t, err, comment)
		var ds *logicalop.DataSource
		var byItems []*util.ByItems
		for ds == nil {
			switch v := lp.(type) {
			case *logicalop.DataSource:
				ds = v
			case *logicalop.LogicalSort:
				byItems = v.ByItems
				lp = lp.Children()[0]
			case *logicalop.LogicalProjection:
				newItems := make([]*util.ByItems, 0, len(byItems))
				for _, col := range byItems {
					idx := v.Schema().ColumnIndex(col.Expr.(*expression.Column))
					switch expr := v.Exprs[idx].(type) {
					case *expression.Column:
						newItems = append(newItems, &util.ByItems{Expr: expr, Desc: col.Desc})
					}
				}
				byItems = newItems
				lp = lp.Children()[0]
			default:
				lp = lp.Children()[0]
			}
		}
		paths := skylinePruning(ds, byItemsToProperty(byItems))
		require.Equal(t, tt.result, pathsName(paths), comment)
		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestFastPlanContextTables(t *testing.T) {
	tests := []struct {
		sql      string
		fastPlan bool
	}{
		{
			"select * from t where a=1",
			true,
		},
		{
			"update t set f=0 where a=43215",
			true,
		},
		{
			"delete from t where a =43215",
			true,
		},
		{
			"select * from t where a>1",
			false,
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	s.ctx.GetSessionVars().SnapshotInfoschema = s.is
	for _, tt := range tests {
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		s.ctx.GetSessionVars().StmtCtx.Tables = nil
		p := TryFastPlan(s.ctx, nodeW)
		if tt.fastPlan {
			require.NotNil(t, p)
			require.Equal(t, 1, len(s.ctx.GetSessionVars().StmtCtx.Tables))
			require.Equal(t, "t", s.ctx.GetSessionVars().StmtCtx.Tables[0].Table)
			require.Equal(t, "test", s.ctx.GetSessionVars().StmtCtx.Tables[0].DB)
		} else {
			require.Nil(t, p)
			require.Equal(t, 0, len(s.ctx.GetSessionVars().StmtCtx.Tables))
		}
	}
}

func TestUpdateEQCond(t *testing.T) {
	tests := []struct {
		sql  string
		best string
	}{
		{
			sql:  "select t1.a from t t1, t t2 where t1.a = t2.a+1",
			best: "Join{DataScan(t1)->DataScan(t2)->Projection}(test.t.a,Column#25)->Projection->Projection",
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range tests {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		sctx := MockContext()
		builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
		domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
		p, err := builder.Build(ctx, nodeW)
		require.NoError(t, err)
		p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
		require.NoError(t, err)
		require.Equal(t, tt.best, ToString(p), comment)
		domain.GetDomain(sctx).StatsHandle().Close()
	}
}

func TestConflictedJoinTypeHints(t *testing.T) {
	sql := "select /*+ INL_JOIN(t1) HASH_JOIN(t1) */ * from t t1, t t2 where t1.e = t2.e"
	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
	require.NoError(t, err)
	sctx := MockContext()
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
	domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
	p, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)
	p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
	require.NoError(t, err)
	proj, ok := p.(*logicalop.LogicalProjection)
	require.True(t, ok)
	join, ok := proj.Children()[0].(*logicalop.LogicalJoin)
	require.True(t, ok)
	require.Nil(t, join.HintInfo)
	require.Equal(t, uint(0), join.PreferJoinType)

	t.Run("mixed view query blocks without a warning handler", func(t *testing.T) {
		stmt, err := s.p.ParseOneStmt("select /*+ qb_name(vqb, v), leading(t@vqb, t2@other) */ * from v", "", "")
		require.NoError(t, err)
		sel := stmt.(*ast.SelectStmt)
		require.Len(t, sel.TableHints, 2)
		processor := hint.NewQBHintHandler(nil)
		sel.Accept(processor)
		require.Empty(t, sel.TableHints)
		require.Empty(t, processor.ViewQBNameToHints)
	})
}

func TestSimplyOuterJoinWithOnlyOuterExpr(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	sql := "select * from t t1 right join t t0 ON TRUE where CONCAT_WS(t0.e=t0.e, 0, NULL) IS NULL"
	ctx := context.TODO()
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
	require.NoError(t, err)
	sctx := MockContext()
	defer func() {
		domain.GetDomain(sctx).StatsHandle().Close()
	}()
	builder, _ := NewPlanBuilder().Init(sctx, s.is, hint.NewQBHintHandler(nil))
	domain.GetDomain(sctx).MockInfoCacheAndLoadInfoSchema(s.is)
	p, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)
	p, err = logicalOptimize(ctx, builder.optFlag, p.(base.LogicalPlan))
	require.NoError(t, err)
	proj, ok := p.(*logicalop.LogicalProjection)
	require.True(t, ok)
	join, ok := proj.Children()[0].(*logicalop.LogicalJoin)
	require.True(t, ok)
	// previous wrong JoinType is InnerJoin
	require.Equal(t, logicalop.RightOuterJoin, join.JoinType)
}

func TestResolvingCorrelatedAggregate(t *testing.T) {
	tests := []struct {
		sql  string
		best string
	}{
		{
			sql:  "select (select count(a)) from t",
			best: "Apply{DataScan(t)->Aggr(count(test.t.a))->Dual->Projection->MaxOneRow}->Projection",
		},
		{
			sql:  "select (select count(n.a) from t) from t n",
			best: "Apply{DataScan(n)->Aggr(count(test.t.a))->DataScan(t)->Projection->MaxOneRow}->Projection",
		},
		{
			sql:  "select (select sum(count(a))) from t",
			best: "Apply{DataScan(t)->Aggr(count(test.t.a))->Dual->Aggr(sum(Column#13))->MaxOneRow}->Projection",
		},
		{
			sql:  "select (select sum(count(n.a)) from t) from t n",
			best: "Apply{DataScan(n)->Aggr(count(test.t.a))->DataScan(t)->Aggr(sum(Column#25))->MaxOneRow}->Projection",
		},
		{
			sql:  "select (select cnt from (select count(a) as cnt) n) from t",
			best: "Apply{DataScan(t)->Aggr(count(test.t.a))->Dual->Projection->MaxOneRow}->Projection",
		},
		{
			sql:  "select sum(a), sum(a), count(a), (select count(a)) from t",
			best: "Apply{DataScan(t)->Aggr(sum(test.t.a),count(test.t.a))->Dual->Projection->MaxOneRow}->Projection",
		},
	}

	s := createPlannerSuite()
	defer s.Close()
	ctx := context.TODO()
	for i, tt := range tests {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err, comment)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		p, err = logicalOptimize(context.TODO(), rule.FlagBuildKeyInfo|rule.FlagEliminateProjection|rule.FlagPruneColumns|rule.FlagPruneColumnsAgain, p.(base.LogicalPlan))
		require.NoError(t, err, comment)
		require.Equal(t, tt.best, ToString(p), comment)
	}
}

func TestFastPathInvalidBatchPointGet(t *testing.T) {
	// #22040
	tt := []struct {
		sql      string
		fastPlan bool
	}{
		{
			// column count doesn't match, not use idx
			sql:      "select * from t where (a,b) in ((1,2),1)",
			fastPlan: false,
		},
		{
			// column count doesn't match, not use idx
			sql:      "select * from t where (a,b) in (1,2)",
			fastPlan: false,
		},
		{
			// column count doesn't match, use idx
			sql:      "select * from t where (f,g) in ((1,2),1)",
			fastPlan: false,
		},
		{
			// column count doesn't match, use idx
			sql:      "select * from t where (f,g) in (1,2)",
			fastPlan: false,
		},
	}
	s := createPlannerSuite()
	defer s.Close()
	for i, tc := range tt {
		comment := fmt.Sprintf("case:%v sql:%s", i, tc.sql)
		stmt, err := s.p.ParseOneStmt(tc.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err, comment)
		plan := TryFastPlan(s.ctx, nodeW)
		if tc.fastPlan {
			require.NotNil(t, plan)
		} else {
			require.Nil(t, plan)
		}
	}
}

func TestTraceFastPlan(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	s.ctx.GetSessionVars().StmtCtx.EnableOptimizeTrace = true
	defer func() {
		s.ctx.GetSessionVars().StmtCtx.EnableOptimizeTrace = false
	}()
	s.ctx.GetSessionVars().SnapshotInfoschema = s.is
	sql := "select * from t where a=1"
	comment := fmt.Sprintf("sql:%s", sql)
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, comment)
	nodeW := resolve.NewNodeW(stmt)
	err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
	require.NoError(t, err, comment)
	plan := TryFastPlan(s.ctx, nodeW)
	require.NotNil(t, plan)
	require.NotNil(t, s.ctx.GetSessionVars().StmtCtx.OptimizeTracer)
	require.NotNil(t, s.ctx.GetSessionVars().StmtCtx.OptimizeTracer.FinalPlan)
	require.True(t, s.ctx.GetSessionVars().StmtCtx.OptimizeTracer.IsFastPlan)
}

func TestWindowLogicalPlanAmbiguous(t *testing.T) {
	sql := "select a, max(a) over(), sum(a) over() from t"
	var planString string
	// The ambiguous logical plan which contains window function can usually be found in 100 iterations.
	iterations := 100
	s := createPlannerSuite()
	defer s.Close()
	for i := 0; i < iterations; i++ {
		stmt, err := s.p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(context.Background(), s.sctx, nodeW, s.is)
		require.NoError(t, err)
		if planString == "" {
			planString = ToString(p)
		} else {
			require.Equal(t, ToString(p), planString)
		}
	}
}

func TestRemoveOrderbyInSubquery(t *testing.T) {
	tests := []struct {
		sql  string
		best string
	}{
		{
			sql:  "select * from t order by a",
			best: "DataScan(t)->Projection->Sort",
		},
		{
			sql:  "select (select 1) from t order by a",
			best: "DataScan(t)->Projection->Sort->Projection",
		},
		{
			sql:  "select count(*) from (select b from t order by a) n",
			best: "DataScan(t)->Projection->Projection->Aggr(count(1),firstrow(test.t.b))->Projection",
		},
		{
			sql:  "select count(1) from (select b from t order by a limit 1) n",
			best: "DataScan(t)->Projection->Sort->Limit->Projection->Aggr(count(1),firstrow(test.t.b))->Projection",
		},
	}

	s := createPlannerSuite()
	defer s.Close()
	s.ctx.GetSessionVars().RemoveOrderbyInSubquery = true
	ctx := context.TODO()
	for i, tt := range tests {
		comment := fmt.Sprintf("case:%v sql:%s", i, tt.sql)
		stmt, err := s.p.ParseOneStmt(tt.sql, "", "")
		require.NoError(t, err, comment)
		nodeW := resolve.NewNodeW(stmt)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err, comment)
		require.Equal(t, tt.best, ToString(p), comment)
	}
}

func TestRollupExpand(t *testing.T) {
	ctx := context.Background()
	sql := "select count(a) from t group by a, b with rollup"
	comment := fmt.Sprintf("for %s", sql)
	s := createPlannerSuite()
	defer s.Close()
	stmt, err := s.p.ParseOneStmt(sql, "", "")
	require.NoError(t, err, comment)

	// manual builder
	s.ctx.GetSessionVars().PlanID.Store(0)
	s.ctx.GetSessionVars().PlanColumnID.Store(0)
	builder, _ := NewPlanBuilder().Init(s.ctx, s.is, hint.NewQBHintHandler(nil))
	nodeW := resolve.NewNodeW(stmt)
	p, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)

	// fetch the current
	require.Equal(t, builder.currentBlockExpand != nil, true)
	require.Equal(t, builder.currentBlockExpand.GID != nil, true)
	require.Equal(t, builder.currentBlockExpand.GPos == nil, true)
	require.Equal(t, builder.currentBlockExpand.LevelExprs == nil, true)
	require.Equal(t, builder.currentBlockExpand.RollupGroupingSets != nil, true)
	require.Equal(t, builder.currentBlockExpand.RollupID2GIDS == nil, true)
	require.Equal(t, builder.currentBlockExpand.RollupGroupingIDs == nil, true)
	require.Equal(t, builder.currentBlockExpand.GroupingMode == tipb.GroupingMode_ModeBitAnd, true)
	require.Equal(t, builder.currentBlockExpand.ExtraGroupingColNames[0], "gid")
	require.Equal(t, builder.currentBlockExpand.DistinctSize, 3)
	require.Equal(t, len(builder.currentBlockExpand.DistinctGroupByCol), 2)

	_, err = logicalOptimize(context.TODO(), rule.FlagPredicatePushDown|rule.FlagJoinReOrder|rule.FlagPruneColumns|rule.FlagEliminateProjection|rule.FlagResolveExpand, p.(base.LogicalPlan))
	require.NoError(t, err)

	expand := builder.currentBlockExpand
	// after logical optimization, the current select block's expand will generate its level-projections.
	require.Equal(t, builder.currentBlockExpand.LevelExprs != nil, true)
	require.Equal(t, len(builder.currentBlockExpand.LevelExprs), 3)
	// for grouping set {}: gid = '00' = 0
	require.Equal(t, expression.ExplainExpressionList(s.ctx.GetExprCtx().GetEvalCtx(), expand.LevelExprs[0], expand.Schema(), errors.RedactLogDisable),
		"test.t.a, <nil>->Column#13, <nil>->Column#14, 0->gid")
	// for grouping set {a}: gid = '01' = 1
	require.Equal(t, expression.ExplainExpressionList(s.ctx.GetExprCtx().GetEvalCtx(), expand.LevelExprs[1], expand.Schema(), errors.RedactLogDisable),
		"test.t.a, Column#13, <nil>->Column#14, 1->gid")
	// for grouping set {a,b}: gid = '11' = 3
	require.Equal(t, expression.ExplainExpressionList(s.ctx.GetExprCtx().GetEvalCtx(), expand.LevelExprs[2], expand.Schema(), errors.RedactLogDisable),
		"test.t.a, Column#13, Column#14, 3->gid")

	require.Equal(t, expand.Schema().Len(), 4)
	// source column a should be kept as real.
	require.Equal(t, expand.Schema().Columns[0].RetType.GetFlag()&mysql.NotNullFlag, uint(1))
	require.Equal(t, expand.OutputNames()[0].String(), "test.t.a")
	// the grouping column a,b should be changed as nullable.
	require.Equal(t, expand.Schema().Columns[1].RetType.GetFlag()&mysql.NotNullFlag, uint(0))
	require.Equal(t, expand.OutputNames()[1].String(), "test.ex_t.ex_a") // column#13
	require.Equal(t, expand.Schema().Columns[2].RetType.GetFlag()&mysql.NotNullFlag, uint(0))
	require.Equal(t, expand.OutputNames()[2].String(), "test.ex_t.ex_b") // column#14
	// the gid col
	require.Equal(t, expand.Schema().Columns[3].RetType.GetFlag()&mysql.NotNullFlag, uint(1))
	require.Equal(t, expand.OutputNames()[3].String(), "gid")

	// Test grouping marks generation.
	// Expand.schema.columns[0] is normal source column.
	// Expand.schema.columns[1] is normal grouping set column a.
	// Expand.schema.columns[2] is normal grouping set column b.
	// Expand.schema.columns[2] is normal grouping gen column gid.
	// mock grouping(a)
	gm := expand.GenerateGroupingMarks([]*expression.Column{expand.Schema().Columns[1]})
	require.NotNil(t, gm)
	require.Equal(t, len(gm), 1)

	// mock grouping(b)
	gm = expand.GenerateGroupingMarks([]*expression.Column{expand.Schema().Columns[2]})
	require.NotNil(t, gm)
	require.Equal(t, len(gm), 1)

	// mock grouping(a,b)
	gm = expand.GenerateGroupingMarks([]*expression.Column{expand.Schema().Columns[1], expand.Schema().Columns[2]})
	require.NotNil(t, gm)
	require.Equal(t, len(gm), 2)

	// mock grouping(b,a)
	gm = expand.GenerateGroupingMarks([]*expression.Column{expand.Schema().Columns[2], expand.Schema().Columns[1]})
	require.NotNil(t, gm)
	require.Equal(t, len(gm), 2)
}

func TestPruneColumnsForDelete(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	var (
		inputs  []string
		outputs []struct {
			SQL            string
			PrunedOutput   string
			FullLayoutInfo [][]string
			InsidePlan     string
		}
	)
	testData := planSuiteUnexportedData
	testData.LoadTestCases(t, &inputs, &outputs)
	ctx := context.Background()
	for i, input := range inputs {
		comment := fmt.Sprintf("for %s %d", input, i)
		stmt, err := s.p.ParseOneStmt(input, "", "")
		require.NoError(t, err, comment)

		nodeW := resolve.NewNodeW(stmt)
		err = Preprocess(context.Background(), s.sctx, nodeW, WithPreprocessorReturn(&PreprocessorReturn{InfoSchema: s.is}))
		require.NoError(t, err)
		p, err := BuildLogicalPlanForTest(ctx, s.sctx, nodeW, s.is)
		require.NoError(t, err)
		deletePlan, ok := p.(*Delete)
		require.True(t, ok, comment)
		var sb strings.Builder

		outputNames := func() string {
			for i, names := range deletePlan.OutputNames() {
				if i > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "%s: %d", names, i)
			}
			return sb.String()
		}()

		fullLayout := func() [][]string {
			ret := make([][]string, 0, len(deletePlan.TblColPosInfos))
			for _, colsLayout := range deletePlan.TblColPosInfos {
				innerRet := make([]string, 0, len(colsLayout.IndexesRowLayout)*2+2)
				if colsLayout.IndexesRowLayout == nil {
					sb.Reset()
					fmt.Fprintf(&sb, "no column-pruning happened")
					innerRet = append(innerRet, sb.String())
					ret = append(ret, innerRet)
					continue
				}
				sb.Reset()
				fmt.Fprintf(&sb, "tid: %d, [start, end]: [%d, %d] ", colsLayout.TblID, colsLayout.Start, colsLayout.End)
				innerRet = append(innerRet, sb.String())
				sb.Reset()
				fmt.Fprintf(&sb, "handle cols: %s:", colsLayout.HandleCols.StringWithCtx(s.sctx.GetExprCtx().GetEvalCtx(), errors.RedactLogDisable))
				for i := 0; i < colsLayout.HandleCols.NumCols(); i++ {
					if i > 0 {
						sb.WriteString(", ")
					}
					fmt.Fprintf(&sb, "%d", colsLayout.HandleCols.GetCol(i).Index)
				}
				innerRet = append(innerRet, sb.String())
				tbl, _ := s.is.TableByID(context.Background(), colsLayout.TblID)
				idxes := tbl.DeletableIndices()
				require.Equal(t, len(colsLayout.IndexesRowLayout), len(idxes), comment)
				for _, idx := range idxes {
					sb.Reset()
					idxInfo := idx.Meta()
					fmt.Fprintf(&sb, "index %v: ", idxInfo.Name.O)
					for _, col := range idxInfo.Columns {
						fmt.Fprintf(&sb, "%s ", col.Name.O)
					}
					innerRet = append(innerRet, sb.String())
					sb.Reset()
					indexLayout := colsLayout.IndexesRowLayout[idxInfo.ID]
					fmt.Fprintf(&sb, "col offset: %v", indexLayout)
					innerRet = append(innerRet, sb.String())
				}
				ret = append(ret, innerRet)
			}
			return ret
		}()

		testdata.OnRecord(func() {
			outputs[i].PrunedOutput = outputNames
			outputs[i].FullLayoutInfo = fullLayout
			outputs[i].InsidePlan = ToString(deletePlan.SelectPlan)
		})
		require.Equal(t, outputs[i].PrunedOutput, outputNames, comment)
		require.Equal(t, outputs[i].FullLayoutInfo, fullLayout, comment)
		require.Equal(t, outputs[i].InsidePlan, ToString(deletePlan.SelectPlan), comment)
	}
}
func TestOuterSemiApplyExtractFD(t *testing.T) {
	s := createPlannerSuite()
	defer s.Close()
	var findApply func(base.LogicalPlan) *logicalop.LogicalApply
	findApply = func(p base.LogicalPlan) *logicalop.LogicalApply {
		if ap, ok := p.(*logicalop.LogicalApply); ok {
			return ap
		}
		for _, ch := range p.Children() {
			if ap := findApply(ch); ap != nil {
				return ap
			}
		}
		return nil
	}
	buildApply := func(sql string) *logicalop.LogicalApply {
		stmt, err := s.GetParser().ParseOneStmt(sql, "", "")
		require.NoError(t, err, sql)
		p, err := BuildLogicalPlanForTest(context.Background(), s.GetSCtx(), resolve.NewNodeW(stmt), s.GetIS())
		require.NoError(t, err, sql)
		ap := findApply(p.(base.LogicalPlan))
		require.NotNil(t, ap, sql)
		return ap
	}

	// Scalarized IN/NOT IN produce conditional outer semi applies: the appended
	// boolean column depends on the outer row and must not be marked constant.
	for _, sql := range []string{
		"select a in (select c from t) from t",
		"select a not in (select c from t) from t",
	} {
		ap := buildApply(sql)
		require.Contains(t, []logicalop.JoinType{logicalop.LeftOuterSemiJoin, logicalop.AntiLeftOuterSemiJoin}, ap.JoinType, sql)
		require.NotEmpty(t, ap.EqualConditions, sql)
		cols := ap.Schema().Columns
		fds := ap.ExtractFD()
		require.False(t, fds.ConstantCols().Has(int(cols[len(cols)-1].UniqueID)), sql)
	}
}

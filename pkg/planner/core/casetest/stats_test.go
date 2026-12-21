// Copyright 2020 PingCAP, Inc.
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

package casetest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/require"
)

func TestGroupNDVs(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t1, t2")
		testKit.MustExec("create table t1(a int not null, b int not null, key(a,b))")
		testKit.MustExec("insert into t1 values(1,1),(1,2),(2,1),(2,2),(1,1)")
		testKit.MustExec("create table t2(a int not null, b int not null, key(a,b))")
		testKit.MustExec("insert into t2 values(1,1),(1,2),(1,3),(2,1),(2,2),(2,3),(3,1),(3,2),(3,3),(1,1)")
		testKit.MustExec("analyze table t1")
		testKit.MustExec("analyze table t2")

		ctx := context.Background()
		p := parser.New()
		var input []string
		var output []struct {
			SQL       string
			AggInput  string
			JoinInput string
		}
		statsSuiteData := GetStatsSuiteData()
		statsSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			comment := fmt.Sprintf("case:%v sql: %s", i, tt)
			stmt, err := p.ParseOneStmt(tt, "", "")
			require.NoError(t, err, comment)
			ret := &core.PreprocessorReturn{}
			nodeW := resolve.NewNodeW(stmt)
			err = core.Preprocess(context.Background(), testKit.Session(), nodeW, core.WithPreprocessorReturn(ret))
			require.NoError(t, err)
			testKit.Session().GetSessionVars().PlanColumnID.Store(0)
			builder, _ := core.NewPlanBuilder().Init(testKit.Session().GetPlanCtx(), ret.InfoSchema, hint.NewQBHintHandler(nil))
			p, err := builder.Build(ctx, nodeW)
			require.NoError(t, err, comment)
			p, err = core.LogicalOptimizeTest(ctx, builder.GetOptFlag()|rule.FlagCollectPredicateColumnsPoint, p.(base.LogicalPlan))
			require.NoError(t, err, comment)
			lp := p.(base.LogicalPlan)
			_, _, err = core.RecursiveDeriveStats4Test(lp)
			require.NoError(t, err, comment)
			var agg *logicalop.LogicalAggregation
			var join *logicalop.LogicalJoin
			stack := make([]base.LogicalPlan, 0, 2)
			traversed := false
			for !traversed {
				switch v := lp.(type) {
				case *logicalop.LogicalAggregation:
					agg = v
					lp = lp.Children()[0]
				case *logicalop.LogicalJoin:
					join = v
					lp = v.Children()[0]
					stack = append(stack, v.Children()[1])
				case *logicalop.LogicalApply:
					lp = lp.Children()[0]
					stack = append(stack, v.Children()[1])
				case *logicalop.LogicalUnionAll:
					lp = lp.Children()[0]
					for i := 1; i < len(v.Children()); i++ {
						stack = append(stack, v.Children()[i])
					}
				case *logicalop.DataSource:
					if len(stack) == 0 {
						traversed = true
					} else {
						lp = stack[0]
						stack = stack[1:]
					}
				default:
					lp = lp.Children()[0]
				}
			}
			aggInput := ""
			joinInput := ""
			if agg != nil {
				s := core.GetStats4Test(agg.Children()[0])
				aggInput = property.ToString(s.GroupNDVs)
			}
			if join != nil {
				l := core.GetStats4Test(join.Children()[0])
				r := core.GetStats4Test(join.Children()[1])
				joinInput = property.ToString(l.GroupNDVs) + ";" + property.ToString(r.GroupNDVs)
			}
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].AggInput = aggInput
				output[i].JoinInput = joinInput
			})
			require.Equal(t, output[i].AggInput, aggInput, comment)
			require.Equal(t, output[i].JoinInput, joinInput, comment)
		}
	})
}

func TestNDVGroupCols(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t1, t2")
		testKit.MustExec("create table t1(a int not null, b int not null, key(a,b))")
		testKit.MustExec("insert into t1 values(1,1),(1,2),(2,1),(2,2)")
		testKit.MustExec("create table t2(a int not null, b int not null, key(a,b))")
		testKit.MustExec("insert into t2 values(1,1),(1,2),(1,3),(2,1),(2,2),(2,3),(3,1),(3,2),(3,3)")
		testKit.MustExec("analyze table t1")
		testKit.MustExec("analyze table t2")

		// Default RPC encoding may cause statistics explain result differ and then the test unstable.
		testKit.MustExec("set @@tidb_enable_chunk_rpc = on")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		statsSuiteData := GetStatsSuiteData()
		statsSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery("explain format = 'brief' " + tt).Rows())
			})
			// The test point is the row count estimation for aggregations and joins.
			testKit.MustQuery("explain format = 'brief' " + tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestFilteredCompositeKeyGroupNDV(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table cells(row_id int not null, col_id int not null, primary key(row_id,col_id) clustered, key by_col(col_id,row_id))")
	tk.MustExec(`insert into cells with recursive
		r(n) as (select 1 union all select n+1 from r where n < 1000),
		c(n) as (select 1 union all select n+1 from c where n < 32)
		select r.n, c.n from r cross join c`)
	tk.MustExec("analyze table cells all columns")
	tk.MustExec("create table headers(id int primary key)")
	tk.MustExec("insert into headers select row_id from cells where col_id=1")
	tk.MustExec("analyze table headers all columns")
	tk.MustExec("set tidb_opt_insubq_to_join_and_agg=on")

	tk.MustExec("create table triples(a int not null, b int not null, c int not null, n int, primary key(a,b,c), unique key(n,b), key(b,c))")
	tk.MustExec("insert into triples values (1,1,1,null),(1,1,2,null),(2,1,1,1),(2,1,2,2),(1,2,1,null),(1,2,2,null),(2,2,1,1),(2,2,2,2)")
	tk.MustExec("analyze table triples all columns")
	tk.MustExec("create table codes(id int, code varchar(8) collate utf8mb4_bin, primary key(id,code))")
	tk.MustExec("insert into codes values (1,'1'),(1,'01'),(2,'1'),(1,'a'),(1,'A'),(2,'a')")
	tk.MustExec("analyze table codes all columns")
	for _, query := range []string{
		"id from codes where code=1",
		"id from codes where code='a' collate utf8mb4_general_ci",
		"a from triples where b=1", // c is still free.
		"n from triples where b=1", // NULL can occur twice.
		"a from triples where b=1 and c in (1,2)",
		"a from triples where (b=1 and c=1) or b=2",
	} {
		input := tk.MustQuery("explain format='brief' select " + query).Rows()
		grouped := tk.MustQuery("explain format='brief' select distinct " + query).Rows()
		require.NotEqual(t, input[0][1], grouped[0][1], query)
	}
	// row_id is a key of the filtered rows, an expression on it is not: the
	// aggregation has to stay.
	hasAgg := func(rows [][]any) bool {
		for _, row := range rows {
			if strings.Contains(row[0].(string), "Agg") {
				return true
			}
		}
		return false
	}
	require.True(t, hasAgg(tk.MustQuery("explain format='brief' select distinct row_id % 2 from cells where col_id=1").Rows()))

	// 'ß' and 'ss' compare equal under this collation, but their one-character
	// prefixes differ. The prefix index permits both values for the same id.
	tk.MustExec("create table prefixes(id int not null, s varchar(10) collate utf8mb4_unicode_ci not null, unique key u(id,s(1)))")
	tk.MustExec("insert into prefixes select col_id,s from cells cross join (select 'ß' s union all select 'ss') v where row_id=1")
	tk.MustExec("analyze table prefixes all columns")
	groupPrefix := tk.MustQuery("explain analyze format='brief' select distinct s from prefixes ignore index(u) where id=1").Rows()
	require.Equal(t, []any{"1.00", "1"}, groupPrefix[0][1:3])

	tk.MustExec("truncate table prefixes")
	tk.MustExec("insert into prefixes values (1,'ß'),(1,'ss'),(2,'X'),(2,'Y'),(3,'U'),(3,'V')")
	tk.MustExec("analyze table prefixes all columns")
	fixedPrefix := tk.MustQuery("explain analyze format='brief' select distinct id from prefixes ignore index(u) where s='ss'").Rows()
	require.Equal(t, []any{"1.00", "1"}, fixedPrefix[0][1:3])

	// Numeric equality can match distinct byte strings for the same ID.
	tk.MustExec("create table binary_codes(id int, code binary(2), primary key(id,code))")
	tk.MustExec("insert into binary_codes values (1,'01'),(1,'1 '),(2,'02'),(2,'2 '),(3,'03'),(3,'3 ')")
	tk.MustExec("analyze table binary_codes all columns")
	numericInput := tk.MustQuery("explain analyze format='brief' select id from binary_codes where code=1").Rows()
	numericGroup := tk.MustQuery("explain analyze format='brief' select distinct id from binary_codes where code=1").Rows()
	require.Equal(t, "2", numericInput[0][2])
	require.Equal(t, "1", numericGroup[0][2])
	require.NotEqual(t, numericInput[0][1], numericGroup[0][1])

	tk.MustExec(`create table measurements (
		account_no bigint not null, batch_key binary(16) not null, item_key binary(16) not null,
		attr_key binary(16) not null, payload json,
		primary key(account_no,batch_key,item_key,attr_key) clustered,
		index by_present_attr(account_no,batch_key,attr_key,item_key) where payload is not null)`)
	tk.MustExec(`insert into measurements select 1, X'00000000000000000000000000000001',
		unhex(lpad(hex(row_id),32,'0')), unhex(lpad(hex(col_id),32,'0')), json_object('v',1) from cells`)
	tk.MustExec("analyze table measurements all columns")
	const filtered = ` from measurements where account_no=1 and batch_key=X'00000000000000000000000000000001'
		and attr_key=X'00000000000000000000000000000001' and payload is not null`

	tk.MustExec("create table items(id binary(16) primary key)")
	tk.MustExec("insert into items select item_key" + filtered)
	tk.MustExec("analyze table items all columns")

	// Partial-index scan and filter estimates can differ from the actual count.
	// Deduplicating item_key must preserve the filtered input estimate.
	input := tk.MustQuery("explain format='brief' select item_key" + filtered).Rows()
	binaryEstimate := input[0][1].(string)
	for _, tc := range []struct {
		sql       string
		estimate  string
		operators []string
	}{
		{"select distinct item_key" + filtered, binaryEstimate, []string{"IndexReader"}},
		{"select id from items where id in (select item_key" + filtered + ")", binaryEstimate, []string{"Join"}},
		{"select distinct row_id from cells where col_id=1", "1000.00", []string{"IndexReader", "IndexRangeScan"}},
		{"select id from headers where id in (select row_id from cells where col_id=1)", "1000.00", []string{"Join"}},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			rows := tk.MustQuery("explain analyze format='brief' " + tc.sql).Rows()
			// The other key columns are fixed, so the rows are already distinct
			// and the aggregation is removed. Its input estimate must survive.
			require.False(t, hasAgg(rows), "%v", rows)
			for _, op := range tc.operators {
				found := false
				for _, row := range rows {
					if strings.Contains(row[0].(string), op) {
						found = true
						require.Equal(t, []any{tc.estimate, "1000"}, row[1:3], row[0])
					}
				}
				require.True(t, found, "missing %s in %v", op, rows)
			}
		})
	}
	// With fewer distinct IDs on the probe side, the join estimate depends on
	// the NDV of FIRST_ROW(row_id) from the subquery aggregation.
	tk.MustExec("delete from headers where id > 10")
	tk.MustExec("analyze table headers all columns")
	probe := tk.MustQuery(`explain analyze format='brief' select id from headers
		where id in (select row_id from cells where col_id=1)`).Rows()
	require.Equal(t, []any{"10.00", "10"}, probe[0][1:3])

	// A two-column DISTINCT feeding a two-column join needs a joint NDV.
	// Applying the single-column correction here would inflate the join estimate.
	tk.MustExec("create table grid(a int, b int, c int, primary key(a,b,c))")
	tk.MustExec("insert into grid select row_id,col_id,1 from cells where row_id<=32")
	tk.MustExec("create table pairs(x int, y int, primary key(x,y))")
	tk.MustExec("insert into pairs values (1,1),(2,2),(3,3),(4,4)")
	tk.MustExec("analyze table grid all columns")
	tk.MustExec("analyze table pairs all columns")
	pairs := tk.MustQuery(`explain analyze format='brief' select g.a,g.b
		from (select distinct a,b from grid where c=1) g join pairs p on g.a=p.x and g.b=p.y`).Rows()
	require.Equal(t, []any{"4.00", "4"}, pairs[0][1:3])
}

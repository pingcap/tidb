// Copyright 2025 PingCAP, Inc.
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

package bindinfo_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/sem"
	"github.com/stretchr/testify/require"
)

func TestGenPlanWithSCtx(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t1 (a int, b int, c int, key(a), key(b))`)
	tk.MustExec(`create table t2 (a int, b int, c int, key(a), key(b))`)

	p := parser.New()
	sctx := tk.Session()
	sctx.GetSessionVars().CostModelVersion = 2
	check := func(sql, expectedHint, expectedPlan string) {
		p.Reset()
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoErrorf(t, err, "sql: %s", sql)
		planDigest, planHint, planText, err := bindinfo.GenBriefPlanWithSCtx(sctx, stmt)
		require.NoErrorf(t, err, "sql: %s", sql)
		require.Greaterf(t, len(planDigest), 0, "sql: %s", sql)
		require.Truef(t, strings.Contains(planHint, expectedHint), "sql: %s", sql)
		planOperators := make([]string, 0, len(planText))
		for _, row := range planText {
			planOperators = append(planOperators, row[0])
		}
		require.Truef(t, strings.Contains(strings.Join(planOperators, ","), expectedPlan), "sql: %s", sql)
	}
	check("select count(1) from t1 where a=1",
		"stream_agg", "StreamAgg")

	sctx.GetSessionVars().StreamAggCostFactor = 10000
	check("select count(1) from t1 where a=1",
		"hash_agg", "HashAgg")
	sctx.GetSessionVars().StreamAggCostFactor = 1

	check("select * from t1, t2 where t1.a=t2.a and t2.b=1",
		"inl_hash_join", "IndexHashJoin")

	sctx.GetSessionVars().IndexJoinCostFactor = 100000
	sctx.GetSessionVars().HashJoinCostFactor = 100000
	check("select * from t1, t2 where t1.a=t2.a and t2.b=1",
		"merge_join", `MergeJoin`)
}

func TestExplainExploreBasic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	check := func(sql string, expectedRowCount int) {
		rows := tk.MustQuery(sql).Rows()
		require.Equalf(t, expectedRowCount, len(rows), "sql: %s", sql)
		for _, row := range rows {
			planDigest := row[3]
			require.NotEmptyf(t, planDigest, "sql: %s", sql)
		}
	}

	tk.MustExec(`create table t (a int, b int, c varchar(10), key(a))`)
	check(`explain explore select a from t where b=1`, 1)
	tk.MustExec(`create global binding using select a from t where b=1`)
	check(`explain explore select a from t where b=1`, 2)
	check(`explain explore SELECT a FROM t WHERE b=1`, 2)
	check(`explain explore SELECT a FROM t WHERE b= 1`, 2)
	check(`explain explore      SELECT  a FROM test.t WHERE b= 1`, 2)
	require.GreaterOrEqual(t, len(tk.MustQuery(`explain explore "23109784b802bcef5398dd81d3b1c5b79200c257c101a5b9f90758206f3d09ed"`).Rows()), 1)

	check(`explain explore select a from t where b in (1, 2, 3)`, 1)
	tk.MustExec(`create global binding using select a from t where b in (1, 2, 3)`)
	check(`explain explore select a from t where b in (1, 2, 3)`, 2)
	check(`explain explore select a from t where b in (1, 2)`, 2)
	check(`explain explore select a from t where b in (1)`, 2)
	check(`explain explore SELECT a from t WHere b in (1)`, 2)

	check(`explain explore select a from t where c = ''`, 1)
	tk.MustExec(`create global binding using select a from t where c = ''`)
	check(`explain explore select a from t where c = ''`, 2)
	check(`explain explore select a from t where c = '123'`, 2)
	check(`explain explore select a from t where c = '\"'`, 2)
	check(`explain explore select a from t where c = '              '`, 2)
	check(`explain explore select a from t where c = ""`, 2)
	check(`explain explore select a from t where c = "\'"`, 2)

	tk.MustExecToErr("explain explore 'xxx'", "")
	tk.MustExecToErr("explain explore SELECT A FROM", "")
}

func TestExplainExplorePrivileges(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("use test")
	root.MustExec("create table t (a int, b int, key(a))")
	root.MustExec("create table t2 (a int)")
	root.MustExec("insert into t2 values (1), (2)")
	root.MustExec("create global binding using select a from t where b=1")
	root.MustExec("create user explorer")
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "explorer", Hostname: "%"}, nil, nil, nil))

	const query = "select a from test.t where b=1"
	digest := root.MustQuery("show global bindings").Rows()[0][9].(string)
	denied := func(target string) {
		t.Helper()
		for _, prefix := range []string{"explain explore ", "explain explore analyze "} {
			err := tk.QueryToErr(prefix + target)
			require.Truef(t, plannererrors.ErrTableaccessDenied.Equal(err), "%s%s: %v", prefix, target, err)
		}
	}
	tk.MustGetDBError(query, plannererrors.ErrTableaccessDenied)
	denied(query)
	denied("'" + query + "'")
	denied("'" + digest + "'")
	// An invalid view hint must be ignored even when the privilege check collects no warnings.
	denied("'select /*+ QB_NAME(vqb, v), LEADING(t@vqb, t2@other) */ * from test.t, test.t2'")

	t.Run("replayer", func(t *testing.T) {
		root.MustExec("create user replayer")
		user := testkit.NewTestKit(t, store)
		require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "replayer", Hostname: "%"}, nil, nil, nil))
		const stmt = "explain explore replayer 'replayer.zip'"
		// Both checks must run during planning, before the first row is requested.
		user.MustGetErrMsg(stmt, plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("FILE").Error())
		root.MustExec("grant file on *.* to replayer")
		user.MustGetErrMsg(stmt, plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("SUPER or SYSTEM_VARIABLES_ADMIN").Error())
		root.MustExec("grant system_variables_admin on *.* to replayer")
		user.MustExec(stmt) // Close the result without opening an archive.
		root.MustExec("revoke file on *.* from replayer")
		user.MustGetErrMsg(stmt, plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("FILE").Error())
	})

	root.MustExec("create role reader")
	root.MustExec("grant select on test.t to reader")
	root.MustExec("grant reader to explorer")
	tk.MustExec("set role reader")
	denied("select t.a from test.t join test.t2 using (a)")
	// A scalar subquery with two rows would error if run during the check.
	denied("select (select a from test.t2) from test.t")
	outfile := t.TempDir() + "/result"
	into := fmt.Sprintf(" into outfile %q", outfile)
	denied("select (select a from test.t2)" + into)
	for _, prefix := range []string{"explain explore ", "explain explore analyze "} {
		// The role grants SELECT on t, but not FILE. Checking the latter
		// must not evaluate the subquery or change the caller's session.
		tk.MustExec("set @evaluated = 0")
		err := tk.QueryToErr(prefix + "select (select @evaluated := 1) from test.t" + into)
		require.Truef(t, plannererrors.ErrSpecificAccessDenied.Equal(err), "%s: %v", prefix, err)
		tk.MustQuery("select @evaluated").Check(testkit.Rows("0"))
		require.NoFileExists(t, outfile)

		require.NotEmpty(t, tk.MustQuery(prefix+query).Rows())
		require.NotEmpty(t, tk.MustQuery(prefix+"'"+digest+"'").Rows())
	}
	tk.MustExec("set role none")
	denied(query)
	root.MustExec("grant select (a) on test.t to explorer")
	denied(query)

	root.MustExec("grant create temporary tables on test.* to explorer")
	tk.MustExec("create temporary table test.t (a int, b int)")
	tk.MustQuery(query).Check(testkit.Rows())
	denied(query)

	root.MustExec("grant select on mysql.tidb to explorer")
	tk.MustQuery("select * from mysql.tidb limit 0")
	sem.Enable()
	defer sem.Disable()
	denied("select * from mysql.tidb")
}

func TestExplainExploreIndexHints(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, c int, key(a), key(b))`)

	rows := tk.MustQuery(`explain explore select * from t where a=1 and b=1`).Rows()
	hasIndexA, hasIndexB := false, false
	for _, row := range rows {
		plan := row[2].(string)
		if strings.Contains(plan, "index:a") {
			hasIndexA = true
		}
		if strings.Contains(plan, "index:b") {
			hasIndexB = true
		}
	}
	require.True(t, hasIndexA, "expected index a plan in explain explore output")
	require.True(t, hasIndexB, "expected index b plan in explain explore output")
}

func TestExplainExploreIndexHintWithAlias(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, x varchar(10), key(a), key(b))`)

	rows := tk.MustQuery(`explain explore select 1 from t t_alias where a=1 and b=1 and x like "%xx%"`).Rows()
	hasIndexA, hasIndexB := false, false
	for _, row := range rows {
		plan := row[2].(string)
		if strings.Contains(plan, "index:a") {
			hasIndexA = true
		}
		if strings.Contains(plan, "index:b") {
			hasIndexB = true
		}
	}
	require.True(t, hasIndexA, "expected index a plan in explain explore output")
	require.True(t, hasIndexB, "expected index b plan in explain explore output")
}

func TestExplainExploreNoDecorrelateHint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table o (a int, b int, c int, d int, key(b))`)
	tk.MustExec(`create table r (a int, b int, key(a), key(b))`)
	tk.MustExec(`create table o1 (a int, key(a))`)

	rows := tk.MustQuery(`explain explore select o.* from o where exists (select 1 from r inner join o1 on o1.a=r.a where r.b=o.b)`).Rows()
	hasNoDecorrelate := false
	for _, row := range rows {
		if strings.Contains(row[1].(string), "no_decorrelate") {
			hasNoDecorrelate = true
			break
		}
	}
	require.True(t, hasNoDecorrelate, "expected no_decorrelate plan in explain explore output")
}

func TestIsSimplePointPlan(t *testing.T) {
	require.True(t, bindinfo.IsSimplePointPlan(`       id  task    estRows operator info  actRows execution info  memory          disk
        Projection_4    root    1       plus(test.t.a, 1)->Column#3     0       time:173µs, open:24.9µs, close:8.92µs, loops:1, Concurrency:OFF                         380 Bytes       N/A
        └─Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A`))
	require.True(t, bindinfo.IsSimplePointPlan(`       id  task    estRows operator info  actRows execution info  memory          disk
        Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A`))
	require.True(t, bindinfo.IsSimplePointPlan(`Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A`))
	require.True(t, bindinfo.IsSimplePointPlan(`id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Projection_4            root    3.00    plus(test.t.a, 1)->Column#3                             0       time:218.3µs, open:14.5µs, close:9.79µs, loops:1, Concurrency:OFF                                                                 145 Bytes       N/A
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   `))
	require.True(t, bindinfo.IsSimplePointPlan(`id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   `))
	require.True(t, bindinfo.IsSimplePointPlan(`id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Selection ....
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   `))

	require.False(t, bindinfo.IsSimplePointPlan(`       id                      task            estRows operator info                           actRows execution info memory          disk
        TableReader_5           root            10000   data:TableFullScan_4                    0       time:456.3µs, open:141µs, close:6.79µs, loops:1, cop_task: {num: 1, max: 241.3µs, proc_keys: 0, copr_cache_hit_ratio: 0.00, build_task_duration: 91.5µs, max_distsql_concurrency: 1}, rpc_info:{Cop:{num_rpc:1, total_time:203.9µs}}      182 Bytes       N/A
        └─TableFullScan_4       cop[tikv]       10000   table:t, keep order:false, stats:pseudo 0       tikv_task:{time:155.2µs, loops:0}                                                                                                                                                                                                         N/A             N/A `))
	require.False(t, bindinfo.IsSimplePointPlan(`id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        HashAgg            root    3.00    plus(test.t.a, 1)->Column#3                             0       time:218.3µs, open:14.5µs, close:9.79µs, loops:1, Concurrency:OFF                                                                 145 Bytes       N/A
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   `))
	require.False(t, bindinfo.IsSimplePointPlan(`       id  task    estRows operator info  actRows execution info  memory          disk
        HashJoin    root    1       plus(test.t.a, 1)->Column#3     0       time:173µs, open:24.9µs, close:8.92µs, loops:1, Concurrency:OFF                         380 Bytes       N/A
        └─Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A`))
	require.False(t, bindinfo.IsSimplePointPlan(``))
	require.False(t, bindinfo.IsSimplePointPlan(`  \n   `))
}

func TestRelevantOptVarsAndFixes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t1 (a int, b int, c varchar(10), key(a), key(b))`)
	tk.MustExec(`create table t2 (a int, b int, c varchar(10), key(a), key(b))`)

	var input []string
	var output []struct {
		Vars  string
		Fixes string
	}
	bindingAutoSuiteData.LoadTestCases(t, &input, &output)
	p := parser.New()
	for i, sql := range input {
		p.Reset()
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoErrorf(t, err, "sql: %s", sql)
		vars, fixes, err := bindinfo.RecordRelevantOptVarsAndFixes(tk.Session(), stmt)
		require.NoErrorf(t, err, "sql: %s", sql)
		testdata.OnRecord(func() {
			output[i].Vars = fmt.Sprintf("%v", vars)
			output[i].Fixes = fmt.Sprintf("%v", fixes)
		})
		require.Equalf(t, fmt.Sprintf("%v", vars), output[i].Vars, "sql: %s", sql)
		require.Equalf(t, fmt.Sprintf("%v", fixes), output[i].Fixes, "sql: %s", sql)
	}
}

func TestRelevantOptVarsCorrelateSubquery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t1 (a int, b int, key(a))`)
	tk.MustExec(`create table t2 (a int, b int, key(a))`)

	p := parser.New()
	sql := "select * from t1 where a in (select a from t2)"

	// The alternative logical plans variable is recorded as relevant because the
	// code path where it affects plan choice (correlate-to-Apply) was reached.
	for _, enabled := range []string{"OFF", "ON"} {
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + enabled)
		p.Reset()
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		vars, _, err := bindinfo.RecordRelevantOptVarsAndFixes(tk.Session(), stmt)
		require.NoError(t, err)
		require.True(t, slices.Contains(vars, vardef.TiDBOptEnableAlternativeLogicalPlans),
			"enabled=%s: expected %s in recorded vars %v", enabled, vardef.TiDBOptEnableAlternativeLogicalPlans, vars)
	}
}

func TestExplainExploreAnalyze(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, key(a))`)
	tk.MustExec(`insert into t values (1, 2), (2, 3), (3, 4), (4, 5)`)

	checkExecInfo := func(sql string, hasExecInfo bool) {
		rs := tk.MustQuery(sql).Rows()
		for _, row := range rs {
			latency := row[4].(string)
			execTimes := row[5].(string)
			retRows := row[7].(string)
			if !hasExecInfo {
				require.Equalf(t, "0", latency, "sql: %s", sql)
				require.Equalf(t, "0", execTimes, "sql: %s", sql)
				require.Equalf(t, "0", retRows, "sql: %s", sql)
			} else {
				require.NotEqualf(t, "0", latency, "sql: %s", sql)
				require.NotEqualf(t, "0", execTimes, "sql: %s", sql)
				require.NotEqualf(t, "0", retRows, "sql: %s", sql)
			}
		}
	}

	checkExecInfo(`explain explore select * from t where a=1`, false)
	checkExecInfo(`explain explore analyze select * from t where a=1`, true)
	checkExecInfo(`explain explore select * from t where b<10`, false)
	checkExecInfo(`explain explore analyze select * from t where b<10`, true)
	checkExecInfo(`explain explore select count(1) from t where b<10`, false)
	checkExecInfo(`explain explore analyze select count(1) from t where b<10`, true)

	// The plans are generated under the session's sql_select_limit and have a Limit for it, so
	// they are executed under the same limit.
	tk.MustExec(`set sql_select_limit = 2`)
	rows := tk.MustQuery(`explain explore analyze select * from t where b<10`).Rows()
	require.NotEmpty(t, rows)
	for _, row := range rows {
		require.Contains(t, row[2], "Limit")
		require.Equal(t, "2", row[7])
	}
}

func TestExplainExploreVerifyAndBind(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, key(a))`)
	tk.MustExec(`insert into t values (1, 2), (2, 3), (3, 4), (4, 5)`)

	tk.MustQuery(`select * from t`)
	tk.MustQuery(`select @@last_plan_from_binding`).Check(testkit.Rows("0"))
	require.Equal(t, 0, len(tk.MustQuery(`show global bindings`).Rows())) // no binding

	rs := tk.MustQuery(`explain explore select * from t`).Rows()
	runStmt := rs[0][12].(string)    // "EXPLAIN ANALYZE <bind_sql>"
	bindingSQL := rs[0][13].(string) // "CREATE GLOBAL BINDING USING <bind_sql>"

	require.True(t, strings.HasPrefix(runStmt, "EXPLAIN ANALYZE"))
	require.True(t, strings.HasPrefix(bindingSQL, "CREATE GLOBAL BINDING USING"))

	rs = tk.MustQuery(runStmt).Rows()
	require.True(t, strings.Contains(rs[0][0].(string), "TableReader")) // table scan and no error

	tk.MustExec(bindingSQL)
	tk.MustQuery(`select * from t`)
	tk.MustQuery(`select @@last_plan_from_binding`).Check(testkit.Rows("1"))
	require.Equal(t, 1, len(tk.MustQuery(`show global bindings`).Rows()))
}

func TestPlanGeneration(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, c int, key(a))`)
	tk.MustExec(`create table t1 (a int, b int, c int, key(a), key(b))`)
	tk.MustExec(`create table t2 (a int, b int, c int, key(a), key(b))`)
	tk.MustExec(`create table t3 (a int, b int, c int, key(a), key(b))`)

	var input []string
	var output []struct {
		SQL  string
		Plan [][]string
	}
	bindingAutoSuiteData.LoadTestCases(t, &input, &output)
	for i, sql := range input {
		rows := tk.MustQuery(sql).Rows()
		for rowID, row := range rows {
			plan := strings.Split(strings.Replace(row[2].(string), "\t", "  ", -1), "\n")
			testdata.OnRecord(func() {
				output[i].SQL = sql
				if len(output[i].Plan) < rowID {
					output[i].Plan[rowID] = plan
				} else {
					output[i].Plan = append(output[i].Plan, plan)
				}
			})
			require.Equalf(t, plan, output[i].Plan[rowID], "sql: %s", sql)
		}
	}
}

// runExplainVars runs an EXPLAIN FORMAT='vars' statement and returns "type:name" -> [value, default].
func runExplainVars(tk *testkit.TestKit, explainSQL string) map[string][]any {
	rows := tk.MustQuery(explainSQL).Rows()
	got := make(map[string][]any, len(rows))
	for _, row := range rows {
		got[row[0].(string)+":"+row[1].(string)] = row[2:]
	}
	return got
}

func TestExplainExploreIgnoresUntunableVars(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t1 (a int, b int, c int, key(a), key(b))`)

	// The optimizer records tidb_opt_enable_skip_scan as relevant to this statement, but plan
	// generation has no way to tune it. It must skip such variables instead of failing.
	sql := "select /*+ skip_scan(t1) */ * from t1 where b = 1"
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	vars, _, err := bindinfo.RecordRelevantOptVarsAndFixes(tk.Session(), stmt)
	require.NoError(t, err)
	require.Contains(t, vars, vardef.TiDBOptEnableSkipScan)
	require.NotEmpty(t, tk.MustQuery("explain explore "+sql).Rows())
}

func TestExplainFormatVars(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t1 (a int, b int, c int, key(a), key(b))`)
	tk.MustExec(`create table t2 (a int, b int, c int, key(a), key(b))`)
	tk.MustExec("set tidb_opt_hash_join_cost_factor = 2.5")
	tk.MustExec("set tidb_opt_fix_control = '44855:ON'")

	explainVars := func(sql string) map[string][]any {
		return runExplainVars(tk, "explain format='vars' "+sql)
	}

	got := explainVars("select * from t1 join t2 on t1.a = t2.a where t1.b = 1")
	require.Equal(t, []any{"2.5", "1"}, got["variable:"+vardef.TiDBOptHashJoinCostFactor])
	require.Equal(t, []any{"ON", "ON"}, got["variable:"+vardef.TiDBOptPreferRangeScan])
	// A fix control has no registered default, so the default is the one the optimizer read it with.
	require.Equal(t, []any{"ON", "OFF"}, got["fix_control:44855"])
	// A fix control that is not set runs at its default.
	require.Equal(t, []any{"ON", "ON"}, got["fix_control:52869"])
	require.NotContains(t, got, "variable:"+vardef.TiDBOptSortCostFactor)

	// Variables are relevant per statement, and recording stops once the statement is explained.
	got = explainVars("select * from t1 order by c")
	require.Contains(t, got, "variable:"+vardef.TiDBOptSortCostFactor)
	require.NotContains(t, got, "variable:"+vardef.TiDBOptHashJoinCostFactor)
	require.False(t, tk.Session().GetSessionVars().RecordRelevantOptVarsAndFixes)

	// The format name is case-insensitive and can be written without quotes.
	for _, format := range []string{"'VARS'", "VARS", "vars"} {
		require.Equal(t, got, runExplainVars(tk, "explain format="+format+" select * from t1 order by c"))
	}

	// 44855 is read with a different default when an index join probes only part of the join
	// keys. Both defaults are listed, and so is the value while the fix control is not set.
	tk.MustExec("set tidb_opt_fix_control = ''")
	tk.MustExec("insert into t1 values (1,1,1), (2,2,2), (3,3,3), (4,4,4)")
	tk.MustExec("insert into t2 values (1,1,1), (2,2,2), (3,3,3), (4,4,4)")
	tk.MustExec("analyze table t1, t2 all columns")
	got = explainVars("select * from t1 join t2 on t1.a = t2.a and t1.c = t2.c where t1.b = 1")
	require.Equal(t, []any{"OFF,ON", "OFF,ON"}, got["fix_control:44855"])

	// Recording covers switches and rule-level variables, not only cost factors.
	tk.MustExec("set tidb_opt_fix_control = '44855:ON'")
	got = explainVars("select * from t1 join t2 on t1.a = t2.a where t1.b = 1")
	require.Equal(t, []any{"ON", "ON"}, got["variable:"+vardef.TiDBOptEnableHashJoin])
	// The join reorder threshold picks the reorder algorithm even for a two-table join.
	require.Contains(t, got, "variable:"+vardef.TiDBOptJoinReorderThreshold)
	require.NotContains(t, got, "variable:"+vardef.TiDBOptAggPushDown)
	got = explainVars("select sum(t1.a) from t1 join t2 on t1.a = t2.a")
	require.Contains(t, got, "variable:"+vardef.TiDBOptAggPushDown)

	// A variable that a hint overrides, or whose code path builds nothing, is not relevant.
	got = explainVars("select * from t1 where a in (select a from t2)")
	require.Contains(t, got, "variable:"+vardef.TiDBOptInSubqToJoinAndAgg)
	got = explainVars("select /*+ use_toja(false) */ * from t1 where a in (select a from t2)")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptInSubqToJoinAndAgg)
	got = explainVars("select a, row_number() over w from t1 window w as (partition by a)")
	require.Contains(t, got, "variable:"+vardef.TiDBOptDeriveTopN)
	got = explainVars("select a from t1 window w as (partition by a)")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptDeriveTopN)
	got = explainVars("select * from t1 join t2 on t1.a = t2.a")
	require.Contains(t, got, "variable:"+vardef.TiDBOptEnableHashJoin)
	got = explainVars("select /*+ no_hash_join(t1, t2) */ * from t1 join t2 on t1.a = t2.a")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptEnableHashJoin)

	// The skew distinct rewrite applies on TiKV as well, and is relevant even while it is OFF.
	got = explainVars("select b, count(distinct a) from t1 group by b")
	require.Equal(t, []any{"OFF", "OFF"}, got["variable:"+vardef.TiDBOptSkewDistinctAgg])
	got = explainVars("select b, count(a) from t1 group by b")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptSkewDistinctAgg)
	// The rewrite rejects these aggregates, so the switch cannot change their plans.
	got = explainVars("select b, group_concat(distinct a) from t1 group by b")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptSkewDistinctAgg)
	got = explainVars("select b, count(distinct a), sum(distinct c) from t1 group by b")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptSkewDistinctAgg)
	// The same DISTINCT aggregate written twice is built once, and the rewrite accepts it.
	got = explainVars("select b, count(distinct a), count(distinct a) from t1 group by b")
	require.Contains(t, got, "variable:"+vardef.TiDBOptSkewDistinctAgg)

	// tidb_opt_prefix_index_single_scan matters when the index has a prefix column, or when the
	// clustered primary key has one, because every index carries the primary key columns.
	tk.MustExec(`create table tprefix (p varchar(10), c int, d varchar(10), primary key(p(2)) clustered, unique key ic(c), key id(d(2)))`)
	got = explainVars("select count(*) from tprefix force index(id) where d is null")
	require.Contains(t, got, "variable:"+vardef.TiDBOptPrefixIndexSingleScan)
	got = explainVars("select count(*) from tprefix force index(ic)")
	require.Contains(t, got, "variable:"+vardef.TiDBOptPrefixIndexSingleScan)
	got = explainVars("select count(*) from t1 force index(a)")
	require.NotContains(t, got, "variable:"+vardef.TiDBOptPrefixIndexSingleScan)

	// While fix control 44262 is unset, tidb_skip_missing_partition_stats supplies its value.
	tk.MustExec(`create table tp (a int, b int) partition by hash(a) partitions 4`)
	got = explainVars("select * from tp where a = 1")
	require.Equal(t, []any{"ON", "ON"}, got["fix_control:44262"])
	require.Contains(t, got, "variable:"+vardef.TiDBSkipMissingPartitionStats)
	tk.MustExec("set tidb_opt_fix_control = '44262:OFF'")
	got = explainVars("select * from tp where a = 1")
	require.Equal(t, []any{"OFF", "ON"}, got["fix_control:44262"])
	require.NotContains(t, got, "variable:"+vardef.TiDBSkipMissingPartitionStats)
	tk.MustExec("set tidb_opt_fix_control = '44855:ON'")

	// The join reorder threshold also adjusts the estimate of a join with several join keys,
	// including outer joins, which are not reordered by it.
	got = explainVars("select * from t1 left join t2 on t1.a = t2.a and t1.b = t2.b")
	require.Contains(t, got, "variable:"+vardef.TiDBOptJoinReorderThreshold)

	tk.MustGetErrMsg("explain analyze format='vars' select * from t1",
		"'explain format=vars' only works on a statement, without 'analyze' or 'explore'")
}

func TestExplainExploreOnCallerSession(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int, b int, c int, key(a))`)
	values := make([]string, 0, 200)
	for i := range 200 {
		values = append(values, fmt.Sprintf("(%d, %d, 1)", i, i))
	}
	tk.MustExec(`insert into t values ` + strings.Join(values, ","))
	tk.MustExec(`analyze table t all columns`)

	// Plans are generated on the session that runs EXPLAIN EXPLORE, so they are costed with the
	// column statistics a user session sees: all 200 rows match c = 1. An internal session takes
	// column statistics as invalid and would estimate this filter with the pseudo selectivity.
	sql := `select * from t where c = 1`
	want := tk.MustQuery(`explain format='brief' ` + sql).Rows()[0][1]
	require.Equal(t, "200.00", want)
	rows := tk.MustQuery(`explain explore ` + sql).Rows()
	require.NotEmpty(t, rows)
	found := false
	for _, row := range rows {
		if strings.Contains(row[2].(string), "TableReader\t200.00") {
			found = true
		}
	}
	require.True(t, found, rows)
	// The hints of each generated plan are checked with an EXPLAIN statement on another session,
	// so the statement context is still the one of the EXPLAIN EXPLORE statement.
	require.Equal(t, `explain explore `+sql, tk.Session().GetSessionVars().StmtCtx.OriginalSQL)

	// The search starts from the values the session has set, so the plan the session gets is
	// among the generated plans. With these two factors the session reads the table through
	// index a.
	tk.MustExec(`set tidb_opt_table_full_scan_cost_factor = 1000000`)
	tk.MustExec(`set tidb_opt_index_lookup_cost_factor = 0.000001`)
	rangeSQL := `select * from t where a >= 0 and c = 1`
	sessionPlan := tk.MustQuery(`explain format='brief' ` + rangeSQL).Rows()
	require.Contains(t, sessionPlan[0][0], "IndexLookUp")
	explored := tk.MustQuery(`explain explore ` + rangeSQL).Rows()
	found = false
	for _, row := range explored {
		if strings.HasPrefix(row[2].(string), "IndexLookUp\t"+sessionPlan[0][1].(string)) {
			found = true
		}
	}
	require.True(t, found, explored)
	tk.MustExec(`set tidb_opt_table_full_scan_cost_factor = default`)
	tk.MustExec(`set tidb_opt_index_lookup_cost_factor = default`)

	// Plan generation changes settings on the session and puts all of them back.
	tk.MustExec(`set tidb_opt_index_scan_cost_factor = 3`)
	tk.MustExec(`set tidb_opt_fix_control = '44855:ON'`)
	tk.MustExec(`set tidb_cost_model_version = 1`)
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache = 1`)
	require.NotEmpty(t, tk.MustQuery(`explain explore select * from t where a = 1 and c = 1`).Rows())
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustQuery(`select @@tidb_opt_index_scan_cost_factor, @@tidb_opt_fix_control, @@tidb_cost_model_version, @@tidb_enable_non_prepared_plan_cache, database()`).
		Check(testkit.Rows("3 44855:ON 1 1 test"))
	require.Equal(t, 3.0, tk.Session().GetSessionVars().IndexScanCostFactor)
	require.Equal(t, 1, tk.Session().GetSessionVars().CostModelVersion)
	require.True(t, tk.Session().GetSessionVars().EnableNonPreparedPlanCache)
	require.Equal(t, map[uint64]string{fixcontrol.Fix44855: "ON"}, tk.Session().GetSessionVars().OptimizerFixControl)
}

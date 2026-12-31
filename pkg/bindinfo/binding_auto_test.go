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

	// A cross-db binding can match any database, so it requires the global privilege.
	root.MustExec("create global binding using select /*+ use_index(t, a) */ a from *.t where b=1")
	root.MustExec("create global binding using update /*+ use_index(t, a) */ *.t set b=2 where a=1")
	var selectDigest, updateDigest string
	for _, row := range root.MustQuery("show global bindings").Rows() {
		if sql := row[0].(string); strings.HasPrefix(sql, "select") && strings.Contains(sql, "`*`") {
			selectDigest = row[9].(string)
		} else if strings.HasPrefix(sql, "update") {
			updateDigest = row[9].(string)
		}
	}
	root.MustExec("grant all on test.* to explorer")
	denied("'" + selectDigest + "'")
	root.MustExec("revoke all on test.* from explorer")
	root.MustExec("grant select on *.* to reader")
	tk.MustExec("set role reader")
	denied("'" + updateDigest + "'")
	for _, prefix := range []string{"explain explore ", "explain explore analyze "} {
		for _, digest := range []string{selectDigest, updateDigest} {
			rows := root.MustQuery(prefix + "'" + digest + "'").Rows()
			require.Len(t, rows, 1)
			require.Contains(t, rows[0][1], "`*`.`t` `a`")
		}
		require.Len(t, tk.MustQuery(prefix+"'"+selectDigest+"'").Rows(), 1)
	}

	// INTO OUTFILE and locking reads require more than SELECT, like for the other bindings.
	digests := make(map[string]struct{})
	for _, row := range root.MustQuery("show global bindings").Rows() {
		digests[row[9].(string)] = struct{}{}
	}
	createBinding := func(stmt string) string {
		root.MustExec("create global binding using " + stmt)
		for _, row := range root.MustQuery("show global bindings").Rows() {
			digest := row[9].(string)
			if _, ok := digests[digest]; !ok {
				digests[digest] = struct{}{}
				return "'" + digest + "'"
			}
		}
		require.FailNow(t, "no new binding", stmt)
		return ""
	}
	allowed := func(target string) {
		t.Helper()
		for _, prefix := range []string{"explain explore ", "explain explore analyze "} {
			require.Len(t, tk.MustQuery(prefix+target).Rows(), 1)
		}
	}
	intoDigest := createBinding("select /*+ use_index(t, a) */ a from *.t where b=1" + into)
	for _, prefix := range []string{"explain explore ", "explain explore analyze "} {
		err := tk.QueryToErr(prefix + intoDigest)
		require.Truef(t, plannererrors.ErrSpecificAccessDenied.Equal(err), "%s: %v", prefix, err)
	}
	root.MustExec("grant file on *.* to reader")
	allowed(intoDigest)
	require.NoFileExists(t, outfile)
	root.MustExec("revoke file on *.* from reader")

	root.MustExec("use test")
	lockDigests := []string{
		createBinding("select /*+ use_index(t, a) */ a from *.t where b=1 for update"),
		createBinding("select /*+ use_index(x, a) */ x.a from *.t x, test.t2 where x.b=1 for update of x"),
		createBinding("select /*+ use_index(t, a) */ a from *.t where b in (select a from *.t2 for update)"),
	}
	lockT2Digest := createBinding("select /*+ use_index(t, a) */ t.a from *.t, test.t2 where t.b=1 for update of t2")
	shareDigest := createBinding("select /*+ use_index(t, a) */ a from *.t where b=1 for share")
	// The privilege on one database is not enough for the wildcard.
	root.MustExec("grant update on test.* to reader")
	for _, digest := range lockDigests {
		denied(digest)
	}
	allowed(lockT2Digest)
	root.MustExec("revoke update on test.* from reader")
	denied(lockT2Digest)
	// FOR SHARE only requires the privilege if it is promoted to FOR UPDATE.
	allowed(shareDigest)
	tk.MustExec("set tidb_enable_shared_lock_promotion = on")
	denied(shareDigest)
	for _, priv := range []string{"update", "delete", "lock tables"} {
		root.MustExec("grant " + priv + " on *.* to reader")
		for _, digest := range append(lockDigests, lockT2Digest, shareDigest) {
			allowed(digest)
		}
		root.MustExec("revoke " + priv + " on *.* from reader")
	}
	tk.MustExec("set tidb_enable_shared_lock_promotion = off")

	// A CTE can't be locked, but the tables in its query and the tables with the same name outside its scope can.
	allowed(createBinding("with c as (select a from *.t) select a from c for update"))
	allowed(createBinding("with c as (select a from *.t) select x.a from c x, test.t2 for update of x"))
	denied(createBinding("with c as (select a from *.t for update) select a from c"))
	denied(createBinding("with c as (select a from *.t) select c.a from c, test.t2 for update"))
	denied(createBinding("select x.a from (with t2 as (select a from *.t) select a from t2) x, t2 for update"))

	// The write privileges are only required on the written tables.
	insertDigest := createBinding("insert into test.t2 select a from *.t")
	replaceDigest := createBinding("replace into test.t2 select a from *.t")
	onDupDigest := createBinding("insert into test.t2 select a from *.t on duplicate key update a = 1")
	updateT2Digests := []string{
		createBinding("update test.t2, *.t set t2.a = 1 where t2.a = t.a"),
		createBinding("update test.t2 x, *.t set x.a = 1 where x.a = t.a"),
		createBinding("with c as (select a from *.t) update test.t2, c set t2.a = 1 where t2.a = c.a"),
	}
	deleteDigests := []string{
		createBinding("delete test.t2 from test.t2, *.t where t2.a = t.a"),
		createBinding("delete x from test.t2 x, *.t where x.a = t.a"),
		createBinding("delete test.t2 from test.t2, *.t2 where test.t2.a = 1"),
		createBinding("delete test.t2 from test.t2, *.t as `*.t2` where t2.a = `*.t2`.a"),
	}
	checkWrite := func(privs string, allowedDigests ...string) {
		if privs != "" {
			root.MustExec("grant " + privs + " on test.t2 to reader")
		}
		for _, digest := range slices.Concat([]string{insertDigest, replaceDigest, onDupDigest}, updateT2Digests, deleteDigests) {
			if slices.Contains(allowedDigests, digest) {
				allowed(digest)
			} else {
				denied(digest)
			}
		}
		if privs != "" {
			root.MustExec("revoke " + privs + " on test.t2 from reader")
		}
	}
	checkWrite("")
	checkWrite("insert", insertDigest)
	checkWrite("insert, delete", append(deleteDigests, insertDigest, replaceDigest)...)
	checkWrite("insert, update", append(updateT2Digests, insertDigest, onDupDigest)...)
	// The written table can be the wildcard, or it is unknown which table has the column.
	root.MustExec("grant insert, update, delete on test.* to reader")
	for _, stmt := range []string{
		"insert into *.t (a) select a from test.t2",
		"update test.t2, *.t set t.b = 1 where t2.a = t.a",
		"update test.t2, *.t set b = 1 where t2.a = t.a",
		"delete `*`.t from test.t2, *.t where t2.a = t.a",
		"delete t from test.t2, *.t where t2.a = t.a",
		"delete x from test.t2, *.t x where t2.a = x.a",
		"delete from *.t where a = 1",
		// An alias must not hide the written or locked table.
		"update *.t, test.t2 as `*.t` set t.b = 1 where t.a = `*.t`.a",
		"update test.t, *.t set test.t.b = 1 where test.t.a = 1",
		"update (select a from *.t) t, test.t set t.b = 1",
		"delete `*`.t from *.t, test.t2 as `*.t` where t.a = `*.t`.a",
		"delete test.t from test.t, *.t2 as `test.t`",
		"select t.a from *.t, test.t2 as `*.t` for update of `*`.t",
		"select x.a from *.t2 as y, test.t as x, test.t2 as t2 for update of y, x",
		"select x.a from *.t2 as y, test.t as t2, test.t as x for update of `*`.t2",
	} {
		denied(createBinding(stmt))
	}
	root.MustExec("revoke insert, update, delete on test.* from reader")
	root.MustExec("revoke select on *.* from reader")
	tk.MustExec("set role none")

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

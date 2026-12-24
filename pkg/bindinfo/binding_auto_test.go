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
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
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
	// A truncation warning must neither hide a binding nor prevent plan generation.
	const sql = "select * from t where 'x'"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	t.Run("DigestWithWarning", func(t *testing.T) {
		require.Len(t, tk.MustQuery("explain explore '"+digest+"'").Rows(), 1)
	})
	check("explain explore "+sql, 2)
	check(`explain explore "select * from t where 'x' union all select * from t"`, 1)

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

type exploreCountingSessionPool struct {
	mockSessionPool
	gets, failAt int
}

func (p *exploreCountingSessionPool) Get() (pools.Resource, error) {
	p.gets++
	if p.gets == p.failAt {
		return nil, context.Canceled
	}
	return p.mockSessionPool.Get()
}

func TestExplainExplorePrivileges(t *testing.T) {
	t.Run("Caller", testCheckBindingPrivileges)
	t.Run("FilteredHistory", testExplainExploreBindings)
	t.Run("SEM", testExplainExploreSEM)
	t.Run("AnalyzeHypoIndex", testExplainExploreAnalyzeHypoIndex)
	t.Run("ScalarSubquery", testExplainExploreScalarSubquery)
	t.Run("DynamicPartitionPruning", testExplainExploreDynamicPartitionPruning)
	t.Run("SetVar", testExplainExploreSetVar)
	t.Run("BoundUpdate", testExplainExploreBoundUpdate)
	t.Run("UpdateIgnore", testExplainExploreUpdateIgnore)
	t.Run("InvalidSetVar", testExplainExploreInvalidSetVar)
	t.Run("MetadataError", testExplainExploreMetadataError)
	t.Run("SessionIsolation", testExplainExploreSessionIsolation)
}

func testCheckBindingPrivileges(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create view v as select a from t")
	tk.MustExec("create global binding using select * from t where a=?")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("create user reader")
	tk.MustExec("create role read_t")
	tk.MustExec("grant select on test.t to read_t")
	tk.MustExec("grant read_t to reader")
	tk.MustExec("grant select on test.v to reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	ctx := reader.Session().GetPlanCtx()

	pooled := testkit.NewTestKit(t, store)
	pooled.MustExec("use mysql")
	vars := pooled.Session().GetSessionVars()
	originalUser, originalRoles := vars.User, vars.ActiveRoles
	originalManager := privilege.GetPrivilegeManager(pooled.Session())
	pool := &exploreCountingSessionPool{mockSessionPool: mockSessionPool{pooled.Session()}}
	handle := bindinfo.NewBindingHandle(pool)
	checkRestored := func() {
		t.Helper()
		require.Same(t, originalManager, privilege.GetPrivilegeManager(pooled.Session()))
		require.Equal(t, originalUser, vars.User)
		require.Equal(t, originalRoles, vars.ActiveRoles)
		require.Equal(t, "mysql", vars.CurrentDB)
		require.False(t, vars.StmtCtx.InExplainStmt)
	}

	for _, planDigest := range []string{"", strings.Repeat("a", 64)} {
		tk.MustExec("update mysql.bind_info set plan_digest = ? where sql_digest = ?", planDigest, digest)
		reader.MustExec("set role none")
		for _, analyze := range []bool{false, true} {
			_, err := handle.ExplorePlansForSQL(ctx, "select * from t where a=1", analyze)
			require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
			checkRestored()
			pool.gets = 0
			plans, err := handle.ExplorePlansForSQL(ctx, digest, analyze)
			require.NoError(t, err)
			require.Empty(t, plans)
			require.Equal(t, 1, pool.gets) // Only the binding metadata read should use the pool.
			checkRestored()
		}
		reader.MustExec("set role all")
		plans, err := handle.ExplorePlansForSQL(ctx, digest, true)
		require.NoError(t, err)
		require.Len(t, plans, 1)
		require.Equal(t, planDigest, plans[0].PlanDigest)
		require.Zero(t, plans[0].ExecTimes)
		checkRestored()
	}
	// Planning and executing user SQL must leave the metadata session alone.
	pooled.MustExec("set sql_mode = ''")
	pool.gets = 0
	plans, err := handle.ExplorePlansForSQL(ctx, "select /*+ set_var(sql_mode='ONLY_FULL_GROUP_BY') */ * from t", true)
	require.NoError(t, err)
	require.NotEmpty(t, plans)
	require.Equal(t, 1, pool.gets)
	require.False(t, vars.SQLMode.HasOnlyFullGroupBy())
	require.Empty(t, vars.StmtCtx.SetVarHintRestore)
	checkRestored()

	// Pool failures during metadata and stats retrieval must reach the caller.
	for _, failAt := range []int{1, 2} {
		pool.gets, pool.failAt = 0, failAt
		_, err := handle.ExplorePlansForSQL(ctx, digest, false)
		require.ErrorIs(t, err, context.Canceled)
		checkRestored()
	}

	tk.MustExec("create global binding using select * from v")
	err = reader.QueryToErr("explain explore 'select * from v'")
	require.True(t, plannererrors.ErrViewNoExplain.Equal(err), "got %v", err)
	tk.MustExec("grant show view on test.v to reader")
	require.NotEmpty(t, reader.MustQuery("explain explore 'select * from v'").Rows())
}

func testExplainExploreBindings(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create table other (a int)")
	tk.MustExec("create global binding using select * from t where a=1")
	row := tk.MustQuery("show global bindings").Rows()[0]
	digest := row[9].(string)
	tk.MustExec("create global binding using select * from other where a=1")
	tk.MustExec("create user reader")
	tk.MustExec("grant select on test.t to reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	// Put a second entry under both lookup keys to verify filtering per binding.
	otherPlan := strings.Repeat("b", 64)
	tk.MustExec("update mysql.bind_info set original_sql=?, sql_digest=?, plan_digest=? where bind_sql like '%other%'",
		row[0], digest, otherPlan)
	for _, sql := range []string{
		"select * from test.other where a=?",
		"select * from test.t use index (dropped) where a=1",
		"select * from test.t group by 1, 2",
		"select /*+ non_exist_hint() */ * from test.t",
		"select * from *.t",
		"select * from",
	} {
		tk.MustExec("update mysql.bind_info set bind_sql=? where plan_digest=?", sql, otherPlan)
		rows := reader.MustQuery("explain explore '" + digest + "'").Rows()
		require.Len(t, rows, 1)
		require.Equal(t, "EXPLAIN ANALYZE "+row[1].(string), rows[0][12])
		rows = reader.MustQuery("explain explore analyze select * from t where a=1").Rows()
		require.Len(t, rows, 2)
		require.Equal(t, "1", rows[1][5])
		reader.MustQuery("show warnings").Check(testkit.Rows())
	}

	err := reader.QueryToErr("explain explore 'select * from t use index (dropped) where a=1'")
	require.True(t, plannererrors.ErrKeyDoesNotExist.Equal(err), "got %v", err)
	tk.MustExec("drop table t")
	tk.MustQuery("explain explore '" + digest + "'").Check(testkit.Rows())
}

func testExplainExploreSEM(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	const sql = "select * from mysql.tidb"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("create user reader, sem_admin")
	tk.MustExec("grant select on mysql.tidb to reader, sem_admin")
	tk.MustExec("grant restricted_tables_admin, restricted_sql_admin on *.* to sem_admin")
	history := "explain explore '" + digest + "'"
	login := func(t *testing.T, username string) *testkit.TestKit {
		t.Helper()
		user := testkit.NewTestKit(t, store)
		require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: username, Hostname: "%"}, nil, nil, nil))
		return user
	}
	require.Len(t, login(t, "reader").MustQuery(history).Rows(), 1)
	for _, version := range []string{sem.V1, sem.V2} {
		t.Run(version, func(t *testing.T) {
			reader, admin := login(t, "reader"), login(t, "sem_admin")
			defer func(old string) { mysql.TiDBReleaseVersion = old }(mysql.TiDBReleaseVersion)
			defer sem.SwitchToSEMForTest(t, version)()
			for _, query := range []string{"explain explore " + sql, "explain explore analyze '" + sql + "'"} {
				err := reader.QueryToErr(query)
				require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
				require.NotEmpty(t, admin.MustQuery(query).Rows())
			}
			reader.MustQuery(history).Check(testkit.Rows())
			reader.MustQuery("show warnings").Check(testkit.Rows())
			require.Len(t, admin.MustQuery(history).Rows(), 1)
		})
	}

	t.Run("RestrictedSQL", func(t *testing.T) {
		reader, admin := login(t, "reader"), login(t, "sem_admin")
		require.NoError(t, semv2.EnableBy(&semv2.Config{
			TiDBVersion:   "v0.0.0",
			RestrictedSQL: semv2.SQLRestriction{SQL: []string{"SELECT"}},
		}))
		defer semv2.Disable()
		err := reader.QueryToErr("explain explore '" + sql + "'")
		require.True(t, plannererrors.ErrNotSupportedWithSem.Equal(err), "got %v", err)
		reader.MustQuery(history).Check(testkit.Rows())
		require.Len(t, admin.MustQuery(history).Rows(), 1)
	})
}

func testExplainExploreAnalyzeHypoIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int, b int, c int)")
	tk.MustExec("insert into t1 values (1, 2, 3)")
	const sql = "select /*+ hypo_index(t1, idx_a, a), use_index(t1, idx_a) */ a from t1 where a=1"
	rows := tk.MustQuery("explain explore analyze " + sql).Rows()
	require.NotEmpty(t, rows)
	for _, row := range rows {
		require.Equal(t, "1", row[5])
		require.Contains(t, row[2], "TableFullScan")
	}
	// Without execution, hypothetical indexes remain valid for exploration.
	rows = tk.MustQuery("explain explore " + sql).Rows()
	require.NotEmpty(t, rows)
	require.Contains(t, rows[0][2], "IndexRangeScan")
	require.Equal(t, "0", rows[0][5])
}

func testExplainExploreScalarSubquery(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1), (2)")
	const sql = "select * from t where a=(select a from t limit 1)"
	rows := tk.MustQuery("explain explore " + sql).Rows()
	require.NotEmpty(t, rows)
	require.Equal(t, "0", rows[0][5])
	rows = tk.MustQuery("explain explore analyze " + sql).Rows()
	require.NotEmpty(t, rows)
	require.Equal(t, "1", rows[0][5])
	require.Equal(t, "1", rows[0][7])
}

func testExplainExploreDynamicPartitionPruning(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t (a int) partition by hash(a) partitions 2")
	tk.MustExec("insert into t values (1), (2)")
	tk.MustExec("analyze table t")
	tk.MustQuery("explain format='brief' select * from t").CheckContain("partition:all")
	for _, query := range []string{"explain explore select * from t", "explain explore analyze select * from t"} {
		rows := tk.MustQuery(query).Rows()
		require.NotEmpty(t, rows)
		require.Contains(t, rows[0][2], "partition:all")
		require.NotContains(t, rows[0][2], "PartitionUnion")
	}
}

func testExplainExploreSetVar(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, key i(a) invisible)")
	const sql = "select /*+ set_var(tidb_opt_use_invisible_indexes=ON), set_var(time_zone='Asia/Shanghai') */ * from t use index(i) where a=1"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	require.Len(t, tk.MustQuery("explain explore '"+digest+"'").Rows(), 1)
	rows := tk.MustQuery("explain explore " + sql).Rows()
	require.Len(t, rows, 2)
	require.Contains(t, rows[1][1], "tidb_opt_use_invisible_indexes")
	// Only the first hint comment in the generated SQL is effective.
	require.Contains(t, strings.SplitN(rows[1][12].(string), "*/", 2)[0], "Asia/Shanghai")

	err := tk.QueryToErr("explain explore " + sql + " and missing_col=1")
	require.True(t, plannererrors.ErrUnknownColumn.Equal(err), "got %v", err)
	require.False(t, tk.Session().GetSessionVars().OptimizerUseInvisibleIndexes)
}

func testExplainExploreBoundUpdate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, key i(a) invisible)")
	tk.MustExec("set tidb_opt_use_invisible_indexes=off")
	const target = " t use index(i) set b=1 where a=1"
	const explore = "explain explore 'update" + target + "'"
	require.True(t, plannererrors.ErrKeyDoesNotExist.Equal(tk.QueryToErr(explore)))
	tk.MustExec("create global binding using update /*+ set_var(tidb_opt_use_invisible_indexes=ON) */" + target)
	for _, sql := range []string{"update" + target, "update /*+ set_var(tidb_opt_use_invisible_indexes=OFF) */" + target} {
		tk.MustExec(sql)
		tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))
		rows := tk.MustQuery("explain explore '" + sql + "'").Rows()
		require.Len(t, rows, 1)
		require.Contains(t, rows[0][1], "tidb_opt_use_invisible_indexes")
		tk.MustQuery("select @@tidb_opt_use_invisible_indexes").Check(testkit.Rows("0"))
	}
	err := tk.QueryToErr("explain explore 'update t use index(missing) set b=1 where a=1'")
	require.True(t, plannererrors.ErrKeyDoesNotExist.Equal(err), "got %v", err)

	tk.MustExec("set tidb_use_plan_baselines=off")
	const withBaseline = "update /*+ set_var(tidb_use_plan_baselines=ON) */" + target
	tk.MustExec(withBaseline)
	tk.MustQuery("select @@last_plan_from_binding").Check(testkit.Rows("1"))
	require.Len(t, tk.MustQuery("explain explore '"+withBaseline+"'").Rows(), 1)
	tk.MustQuery("select @@tidb_use_plan_baselines").Check(testkit.Rows("0"))
	require.True(t, plannererrors.ErrKeyDoesNotExist.Equal(tk.QueryToErr(explore)))

	// The session binding takes precedence and does not enable invisible indexes.
	tk.MustExec("create session binding using update t use index(i) set b=1 where a=?")
	err = tk.QueryToErr("explain explore '" + withBaseline + "'")
	require.True(t, plannererrors.ErrKeyDoesNotExist.Equal(err), "got %v", err)
	require.Len(t, tk.MustQuery("show session bindings").Rows(), 1)

	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select on test.t to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	err = reader.QueryToErr(explore)
	require.True(t, plannererrors.ErrPrivilegeCheckFail.Equal(err), "got %v", err)
	require.ErrorContains(t, err, mysql.UpdatePriv.String())
}

func testExplainExploreUpdateIgnore(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (2)")
	const sql = "update ignore t set a=1 where 'x'"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	for _, query := range []string{`explain explore "` + sql + `"`, "explain explore '" + digest + "'",
		`explain explore analyze "update ignore t set a=1 where '1'"`} {
		rows := tk.MustQuery(query).Rows()
		require.Len(t, rows, 1)
		require.Equal(t, "0", rows[0][5])
	}
	tk.MustQuery("select a from t").Check(testkit.Rows("2"))
}

func testExplainExploreInvalidSetVar(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create global binding using select /*+ set_var(max_execution_time='oops') */ * from t")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	pooled := testkit.NewTestKit(t, store)
	pooled.MustExec("set max_execution_time = 12345")
	handle := bindinfo.NewBindingHandle(&mockSessionPool{pooled.Session()})
	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.EqualValues(t, 12345, pooled.Session().GetSessionVars().MaxExecutionTime)
	require.Empty(t, pooled.Session().GetSessionVars().StmtCtx.SetVarHintRestore)
}

func testExplainExploreMetadataError(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create global binding using select * from t where a=?")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	query := "explain explore '" + digest + "'"
	require.Len(t, tk.MustQuery(query).Rows(), 1)
	ok, is := infoschema.IsV2(dom.InfoSchema())
	require.True(t, ok)
	is.EvictTable(ast.NewCIStr("test"), ast.NewCIStr("t"))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError", "return(true)")
	// History is best effort, but direct SQL must return the same metadata error.
	tk.MustQuery(query).Check(testkit.Rows())
	require.ErrorContains(t, tk.QueryToErr("explain explore 'select * from t where a=1'"), "mockLoadTableInfoError")
}

func testExplainExploreSessionIsolation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	manager := dom.InfoSyncer().GetSessionManager()
	var previous sessionctx.Context = tk.Session()
	for _, want := range []error{context.Canceled, nil} {
		err := bindinfo.WithExploreSession(tk.Session().GetPlanCtx(), false, func(work sessionctx.Context) error {
			require.True(t, manager.ContainsInternalSession(work))
			require.NotSame(t, previous, work)
			previous = work
			vars := work.GetSessionVars()
			require.Zero(t, vars.SnapshotTS)
			stmt, err := parser.New().ParseOneStmt("select * from mysql.tidb as of timestamp now(3) where variable_name=?", "", "")
			require.NoError(t, err)
			require.NoError(t, bindinfo.CheckBindingPrivileges(work, stmt))
			require.False(t, vars.StmtCtx.IsStaleness)
			require.False(t, vars.TxnCtx.IsStaleness)
			require.Zero(t, vars.TxnCtx.StaleReadTs)
			// Deliberately leave state behind on both success and failure.
			require.NoError(t, vars.SetSystemVar(vardef.TiDBSnapshot, "12345"))
			return want
		})
		require.ErrorIs(t, err, want)
		require.NotNil(t, previous)
		require.False(t, manager.ContainsInternalSession(previous))
	}
	require.Zero(t, tk.Session().GetSessionVars().SnapshotTS)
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
		start := time.Now()
		rs := tk.MustQuery(sql).Rows()
		elapsed := time.Since(start)
		require.NotEmpty(t, rs)
		for _, row := range rs {
			latency := row[4].(string)
			execTimes := row[5].(string)
			retRows := row[7].(string)
			if !hasExecInfo {
				require.Equalf(t, "0", latency, "sql: %s", sql)
				require.Equalf(t, "0", execTimes, "sql: %s", sql)
				require.Equalf(t, "0", retRows, "sql: %s", sql)
			} else {
				latencyNS, err := strconv.ParseFloat(latency, 64)
				require.NoError(t, err)
				require.Positive(t, latencyNS)
				require.LessOrEqualf(t, latencyNS, float64(elapsed), "sql: %s", sql)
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

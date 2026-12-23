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

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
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

type explorePrivilegeManager struct {
	privilege.Manager
	verify func([]*auth.RoleIdentity, string, string, string, mysql.PrivilegeType) bool
}

func (m *explorePrivilegeManager) RequestVerification(roles []*auth.RoleIdentity, db, table, column string, priv mysql.PrivilegeType) bool {
	return m.verify(roles, db, table, column, priv)
}

func TestCheckBindingPrivileges(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	sctx := tk.Session()
	vars := sctx.GetSessionVars()
	vars.User = &auth.UserIdentity{AuthUsername: "guard_caller", AuthHostname: "%"}
	vars.ActiveRoles = []*auth.RoleIdentity{{Username: "guard_role", Hostname: "%"}}
	originalManager := privilege.GetPrivilegeManager(sctx)
	t.Cleanup(func() { privilege.BindPrivilegeManager(sctx, originalManager) })

	for _, allowed := range []bool{false, true} {
		calls := 0
		privilege.BindPrivilegeManager(sctx, &explorePrivilegeManager{
			Manager: originalManager,
			verify: func(roles []*auth.RoleIdentity, db, table, _ string, priv mysql.PrivilegeType) bool {
				calls++
				require.Equal(t, vars.ActiveRoles, roles)
				require.Equal(t, "test", db)
				require.Equal(t, "t", table)
				require.Equal(t, mysql.SelectPriv, priv)
				return allowed
			},
		})
		stmt, err := parser.New().ParseOneStmt("select a from t where a=?", "", "")
		require.NoError(t, err)
		err = bindinfo.CheckBindingPrivileges(sctx, stmt)
		if allowed {
			require.NoError(t, err)
		} else {
			require.True(t, errors.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
		}
		require.Positive(t, calls)
	}
}

func TestExplainExploreBindings(t *testing.T) {
	t.Run("AnalyzeHypoIndex", testExplainExploreAnalyzeHypoIndex)
	t.Run("SetVar", testExplainExploreSetVar)
	t.Run("Snapshot", testExplainExploreSnapshot)
	t.Run("BoundUpdate", testExplainExploreBoundUpdate)
	t.Run("PooledSetVar", testExplainExplorePooledSetVar)
	t.Run("StaleSchema", testExplainExploreStaleSchema)
	t.Run("StaleSetOperation", testExplainExploreStaleSetOperation)
	t.Run("LockAlias", testExplainExploreLockAlias)
	t.Run("PrivilegeGuard", testExplainExplorePrivilegeGuard)
	t.Run("InvalidHint", testExplainExploreInvalidHint)
	t.Run("StaleBinding", testExplainExploreStaleBinding)
	t.Run("StaleGroupBy", testExplainExploreStaleGroupBy)
	t.Run("StaleView", testExplainExploreStaleView)
	t.Run("StaleRecursiveView", testExplainExploreStaleRecursiveView)
	for _, tc := range []struct{ name, sql string }{
		{"StaleViewJoin", "select * from v1 join v2 on v1.b = v2.a"},
		{"StaleViewUnion", "select * from v1 union all select * from v2"},
		{"StaleViewExcept", "select * from v1 except select * from v2"},
		{"StaleViewIntersect", "select * from v1 intersect select * from v2"},
		{"StaleViewMiddleIntersect", "select 1 intersect select * from v1 intersect select * from v2"},
	} {
		t.Run(tc.name, func(t *testing.T) { testExplainExploreStaleViewSibling(t, tc.sql) })
	}
	t.Run("WildcardMetadata", testExplainExploreWildcardMetadata)
	t.Run("WildcardPrivileges", testExplainExploreWildcardPrivileges)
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

func testExplainExploreSetVar(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, key i(a) invisible)")
	const sql = "select /*+ set_var(tidb_opt_use_invisible_indexes=ON) */ * from t use index(i) where a=1"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	require.Len(t, tk.MustQuery("explain explore '"+digest+"'").Rows(), 1)
	rows := tk.MustQuery("explain explore " + sql).Rows()
	require.Len(t, rows, 2)
	require.Contains(t, rows[1][1], "tidb_opt_use_invisible_indexes")

	// Check restoration before another statement can reset the session.
	pooled := testkit.NewTestKit(t, store)
	pooled.MustExec("use test")
	pooled.MustExec("set tidb_opt_use_invisible_indexes=off")
	check := func(query string) error {
		t.Helper()
		stmt, err := parser.New().ParseOneStmt(query, "", "")
		require.NoError(t, err)
		err = bindinfo.CheckBindingPrivileges(pooled.Session(), stmt)
		require.False(t, pooled.Session().GetSessionVars().OptimizerUseInvisibleIndexes)
		return err
	}
	require.NoError(t, check(sql))
	err := check(sql + " and missing_col=1")
	require.True(t, plannererrors.ErrUnknownColumn.Equal(err), "got %v", err)
}

func testExplainExploreSnapshot(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("replace into mysql.tidb values ('tikv_gc_safe_point', '20060102-15:04:05 +0000 UTC', '')")
	tk.MustExec("begin")
	ts := tk.Session().GetSessionVars().TxnCtx.StartTS
	tk.MustExec("rollback")
	tk.MustExec("insert into t values (2)")
	tk.MustExec(fmt.Sprintf("set tidb_snapshot='%d'", ts))

	const sql = "select /*+ set_var(tidb_snapshot='oops') */ a from t"
	tk.MustQuery(sql).Check(testkit.Rows("1"))
	tk.MustQuery("select a from t").Check(testkit.Rows("1"))

	// Privilege checks must also preserve the snapshot without a statement reset.
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	require.NoError(t, bindinfo.CheckBindingPrivileges(tk.Session(), stmt))
	require.Equal(t, ts, tk.Session().GetSessionVars().SnapshotTS)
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

	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select on test.t to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("use test")
	err = reader.QueryToErr(explore)
	require.True(t, plannererrors.ErrPrivilegeCheckFail.Equal(err), "got %v", err)
	require.ErrorContains(t, err, mysql.UpdatePriv.String())
}

func testExplainExplorePooledSetVar(t *testing.T) {
	store := testkit.CreateMockStore(t)
	caller := testkit.NewTestKit(t, store)
	pooled := testkit.NewTestKit(t, store)
	for _, tk := range []*testkit.TestKit{caller, pooled} {
		tk.MustExec("use test")
		tk.MustExec("set sql_mode = ''")
	}
	caller.MustExec("create table t (a int, b int)")
	handle := bindinfo.NewBindingHandle(&mockSessionPool{pooled.Session()})
	ctx := caller.Session().GetPlanCtx()
	plans, err := handle.ExplorePlansForSQL(ctx, "select /*+ set_var(sql_mode='ONLY_FULL_GROUP_BY') */ * from t", false)
	require.NoError(t, err)
	require.NotEmpty(t, plans)
	require.False(t, pooled.Session().GetSessionVars().SQLMode.HasOnlyFullGroupBy())
	require.Empty(t, pooled.Session().GetSessionVars().StmtCtx.SetVarHintRestore)
	// The next privilege check runs before a statement reset on the same session.
	plans, err = handle.ExplorePlansForSQL(ctx, "select a, b from t group by a", false)
	require.NoError(t, err)
	require.NotEmpty(t, plans)

	pooled.MustExec("set max_execution_time = 12345")
	plans, err = handle.ExplorePlansForSQL(ctx, "select /*+ set_var(max_execution_time='oops') */ * from t", false)
	require.NoError(t, err)
	require.NotEmpty(t, plans)
	require.EqualValues(t, 12345, pooled.Session().GetSessionVars().MaxExecutionTime)
	require.Empty(t, pooled.Session().GetSessionVars().StmtCtx.SetVarHintRestore)
}

func testExplainExploreStaleSchema(t *testing.T) {
	store := testkit.CreateMockStore(t)
	const partitions = " (a int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (maxvalue))"
	for _, tc := range []struct {
		name       string
		create     []string
		sql, alter string
		code       int
		grants     []string
	}{
		{"DroppedPartition", []string{"create table pt" + partitions},
			"select * from pt partition(p0)", "alter table pt drop partition p0",
			mysql.ErrUnknownPartition, []string{"select on test.pt"}},
		{"DeletePartition", []string{"create table dp" + partitions},
			"delete from dp partition(p0)", "alter table dp drop partition p0",
			mysql.ErrUnknownPartition, []string{"delete on test.dp"}},
		{"RemovedPartitioning", []string{"create table pu" + partitions},
			"select * from pu partition(p0)", "alter table pu remove partitioning",
			mysql.ErrPartitionClauseOnNonpartitioned, []string{"select on test.pu"}},
		{"AmbiguousColumn", []string{"create table a1(id int, b int)", "create table a2(id int)"},
			"select b from a1 join a2 on a1.id=a2.id", "alter table a2 add column b int",
			mysql.ErrNonUniq, []string{"select on test.a2", "select on test.a1"}},
		{"InsertArity", []string{"create table sa(a int)", "create table da(a int)"},
			"insert into da select * from sa", "alter table sa add column b int",
			mysql.ErrWrongValueCountOnRow, []string{"select on test.sa", "insert on test.da"}},
		{"SubqueryArity", []string{"create table t(a int)", "create table sub(x int)"},
			"select a from t where a in (select * from sub)", "alter table sub add column y int",
			mysql.ErrOperandColumns, []string{"select on test.t", "select on test.sub"}},
		{"DerivedAliases", []string{"create table derived_t(a int)"},
			"select * from lateral (select * from derived_t) as d(x)", "alter table derived_t add column b int",
			mysql.ErrViewWrongList, []string{"select on test.derived_t"}},
		{"CTEAliases", []string{"create table cte_t(a int)"},
			"with c(x) as (select * from cte_t) select * from c", "alter table cte_t add column b int",
			mysql.ErrViewWrongList, []string{"select on test.cte_t"}},
		{"DuplicateField", []string{"create table dup_t(a int)"},
			"select * from (select *, 1 as b from dup_t) as d", "alter table dup_t add column b int",
			mysql.ErrDupFieldName, []string{"select on test.dup_t"}},
		{"NextVal", []string{"create table nt(a int, b int)", "create sequence ns"},
			"select b, nextval(test.ns) from nt", "alter table nt drop column b",
			mysql.ErrBadField, []string{"select on test.nt", "insert on test.ns"}},
		{"SetVal", []string{"create table st(a int, b int)", "create sequence ss"},
			"select b, setval(test.ss,100) from st", "alter table st drop column b",
			mysql.ErrBadField, []string{"select on test.st", "insert on test.ss"}},
		{"LastVal", []string{"create table lt(a int, b int)", "create sequence ls"},
			"select b, lastval(test.ls) from lt", "alter table lt drop column b",
			mysql.ErrBadField, []string{"select on test.lt", "select on test.ls"}},
		{"InsertTarget", []string{"create table src(a int, b int)", "create table dst(a int)"},
			"insert into dst select a from src", "alter table src drop column a",
			mysql.ErrBadField, []string{"insert on test.dst", "select on test.src"}},
		{"InsertSelf", []string{"create table selfref" + partitions},
			"insert into selfref partition(p0) select a from selfref", "alter table selfref drop partition p0",
			mysql.ErrUnknownPartition, []string{"select on test.selfref", "insert on test.selfref"}},
		{"DeleteAlias", []string{"create table dt(a int, b int)"},
			"delete x from dt as x where x.b=1", "alter table dt drop column b",
			mysql.ErrBadField, []string{"delete on test.dt", "select on test.dt"}},
		{"DeleteJoin", []string{"create table d1(a int, b int)", "create table d2(a int)"},
			"delete x from d1 as x join d2 as y on x.a=y.a where x.b=1", "alter table d1 drop column b",
			mysql.ErrBadField, []string{"delete on test.d1", "select on test.d1", "select on test.d2"}},
		{"Replace", []string{"create table rt" + partitions, "create table rs(a int)"},
			"replace into rt partition(p0) select a from rs", "alter table rt drop partition p0",
			mysql.ErrUnknownPartition, []string{"insert on test.rt", "delete on test.rt", "select on test.rs"}},
		{"OnDuplicate", []string{"create table ut" + partitions, "create table us(a int)"},
			"insert into ut partition(p0) select a from us on duplicate key update a=1", "alter table ut drop partition p0",
			mysql.ErrUnknownPartition, []string{"insert on test.ut", "update on test.ut", "select on test.us"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			for _, sql := range tc.create {
				tk.MustExec(sql)
			}
			tk.MustExec("create global binding using " + tc.sql)
			defer tk.MustExec("drop global binding for " + tc.sql)
			digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
			tk.MustExec("create user '" + tc.name + "'@'%'")
			for _, grant := range tc.grants {
				tk.MustExec("grant " + grant + " to '" + tc.name + "'@'%'")
			}
			caller := testkit.NewTestKit(t, store)
			require.NoError(t, caller.Session().Auth(&auth.UserIdentity{Username: tc.name, Hostname: "%"}, nil, nil, nil))
			explore := "explain explore '" + digest + "'"
			require.Len(t, caller.MustQuery(explore).Rows(), 1)
			tk.MustExec(tc.alter)
			var sqlErr *errors.Error
			require.ErrorAs(t, tk.QueryToErr("explain explore '"+tc.sql+"'"), &sqlErr)
			require.EqualValues(t, tc.code, sqlErr.Code())
			caller.MustQuery(explore).Check(testkit.Rows())
			// Each grant is still required even when the plan can no longer be built.
			for _, grant := range tc.grants {
				tk.MustExec("revoke " + grant + " from '" + tc.name + "'@'%'")
				err := caller.QueryToErr(explore)
				require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
				priv, _, _ := strings.Cut(grant, " ")
				require.ErrorContains(t, err, strings.ToUpper(priv)+" command denied")
				tk.MustExec("grant " + grant + " to '" + tc.name + "'@'%'")
			}
		})
	}
}

func testExplainExploreStaleSetOperation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int, b int)")
	tk.MustExec("create user 'view_owner'@'%'")
	tk.MustExec("grant select on test.t1 to 'view_owner'@'%'")
	tk.MustExec("create definer='view_owner'@'%' view v as select a,b from t1")
	for _, sql := range []string{
		"select * from t1 union all select * from t2",
		"select * from t1 except select * from t2",
		"select * from t1 intersect select * from t2 intersect select * from v",
	} {
		tk.MustExec("create table t2 like t1")
		tk.MustExec("create global binding using " + sql)
		digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
		tk.MustExec("alter table t2 drop column b")
		err := tk.QueryToErr("explain explore '" + sql + "'")
		require.True(t, plannererrors.ErrWrongNumberOfColumnsInSelect.Equal(err), "got %v", err)
		tk.MustQuery("explain explore '" + digest + "'").Check(testkit.Rows())
		if strings.Contains(sql, "intersect") {
			// A column count mismatch must not hide a later view definer error.
			tk.MustExec("revoke select on test.t1 from 'view_owner'@'%'")
			err = tk.QueryToErr("explain explore '" + digest + "'")
			require.True(t, plannererrors.ErrViewInvalid.Equal(err), "got %v", err)
		}
		tk.MustExec("drop global binding for " + sql)
		tk.MustExec("drop table t2")
	}
}

func testExplainExploreLockAlias(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("create global binding using select x.b from t as x for update of x")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select, update on test.t to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	explore := "explain explore '" + digest + "'"
	require.Len(t, reader.MustQuery(explore).Rows(), 1)
	tk.MustExec("alter table t drop column b")
	reader.MustQuery(explore).Check(testkit.Rows())
}

func testExplainExploreInvalidHint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create global binding using select * from t where a=1")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("update mysql.bind_info set bind_sql = ? where sql_digest = ?",
		"select /*+ non_exist_hint() */ * from t where a=1", digest)
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})

	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)

	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), "select * from t where a=1", false)
	require.NoError(t, err)
	require.NotEmpty(t, plans)
	for _, plan := range plans {
		require.Equal(t, "generated", plan.Source)
	}

	tk.MustExec("create user 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	_, err = handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
	require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
}

func testExplainExplorePrivilegeGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, key(a))")
	tk.MustExec("create global binding using select * from t where a=1")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)

	pooled := testkit.NewTestKit(t, store)
	pooled.MustExec("use mysql")
	poolVars := pooled.Session().GetSessionVars()
	originalUser, originalRoles := poolVars.User, poolVars.ActiveRoles
	originalManager := privilege.GetPrivilegeManager(pooled.Session())
	callerVars := tk.Session().GetSessionVars()
	callerVars.User = &auth.UserIdentity{Username: "guard_caller", Hostname: "%"}
	callerVars.ActiveRoles = []*auth.RoleIdentity{{Username: "guard_role", Hostname: "%"}}
	callerManager := privilege.GetPrivilegeManager(tk.Session())
	handle := bindinfo.NewBindingHandle(&mockSessionPool{pooled.Session()})

	originalCheck := bindinfo.CheckBindingPrivileges
	t.Cleanup(func() { bindinfo.CheckBindingPrivileges = originalCheck })
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"table denial", plannererrors.ErrTableaccessDenied.GenWithStackByArgs("SELECT", "guard_caller", "%", "t")},
		{"view denial", plannererrors.ErrTableaccessDenied.GenWithStackByArgs("SHOW VIEW", "guard_caller", "%", "v")},
		{"SEM denial", plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("RESTRICTED_TABLES_ADMIN")},
		{"unexpected error", errors.New("privilege guard failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, storedPlanDigest := range []string{"", strings.Repeat("a", 64)} {
				// Update metadata with the pooled session before installing the guard.
				pooled.MustExec("update mysql.bind_info set plan_digest = ? where sql_digest = ?", storedPlanDigest, digest)
				for _, sqlOrDigest := range []string{"select * from t where a=1", digest} {
					calls := 0
					bindinfo.CheckBindingPrivileges = func(sctx sessionctx.Context, _ ast.StmtNode) error {
						calls++
						require.Same(t, callerManager, privilege.GetPrivilegeManager(sctx))
						require.Same(t, callerVars.User, sctx.GetSessionVars().User)
						require.Equal(t, callerVars.ActiveRoles, sctx.GetSessionVars().ActiveRoles)
						require.True(t, sctx.GetSessionVars().StmtCtx.InExplainStmt)
						return tc.err
					}
					for _, analyze := range []bool{false, true} {
						calls = 0
						plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), sqlOrDigest, analyze)
						require.ErrorIs(t, err, tc.err)
						require.Nil(t, plans)
						require.Equal(t, 1, calls)
						require.Same(t, originalManager, privilege.GetPrivilegeManager(pooled.Session()))
						require.Equal(t, originalUser, poolVars.User)
						require.Equal(t, originalRoles, poolVars.ActiveRoles)
						require.Equal(t, "mysql", poolVars.CurrentDB)
						require.False(t, poolVars.StmtCtx.InExplainStmt)
					}
				}
			}
		})
	}
}

func testExplainExploreStaleBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, key(a), key(b))")
	tk.MustExec("create global binding using select * from t use index (a) where a=1")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("alter table t drop index a")
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})

	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), "select * from t where a=1", false)
	require.NoError(t, err)
	require.NotEmpty(t, plans)
	for _, plan := range plans {
		require.Equal(t, "generated", plan.Source, "only newly generated plans should remain")
	}

	tk.MustExec("drop table t")
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)
	// A missing table in the caller's SQL must still fail.
	_, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), "select * from t where a=1", false)
	var sqlErr *errors.Error
	require.ErrorAs(t, err, &sqlErr)
	require.EqualValues(t, mysql.ErrNoSuchTable, sqlErr.Code())

	tk.MustExec("create table tcol (a int, b int, key k(a))")
	tk.MustExec("create global binding using select b from Tcol use index(k)")
	digest = tk.MustQuery("select sql_digest from mysql.bind_info where lower(bind_sql) like '%tcol%'").Rows()[0][0].(string)
	tk.MustExec("create user 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	denialMessage := func() string {
		t.Helper()
		plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
		require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
		require.Empty(t, plans)
		return err.Error()
	}
	denied := denialMessage()
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Len(t, plans, 1)

	// A column grant alone does not satisfy the planner's table-level SELECT check.
	tk.MustExec("grant select(b) on test.tcol to 'reader'@'%'")
	pm := privilege.GetPrivilegeManager(reader.Session())
	require.True(t, pm.RequestVerification(nil, "test", "tcol", "b", mysql.SelectPriv))
	reader.MustGetErrCode("select b from test.tcol use index(k)", mysql.ErrTableaccessDenied)
	require.Equal(t, denied, denialMessage())
	tk.MustExec("alter table tcol drop index k")
	require.Equal(t, denied, denialMessage())

	tk.MustExec("alter table tcol add index k(a)")
	tk.MustExec("alter table tcol drop column b")
	require.Equal(t, denied, denialMessage())
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)
	// Only a stored binding can be skipped for a missing column.
	_, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), "select b from tcol", false)
	require.ErrorAs(t, err, &sqlErr)
	require.EqualValues(t, mysql.ErrBadField, sqlErr.Code())
}

func testExplainExploreStaleGroupBy(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set sql_mode = 'ONLY_FULL_GROUP_BY'")
	tk.MustExec("create table t (a int not null, b int, unique key u(a))")
	const sql = "select a, b from t group by a"
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	tk.MustExec("alter table t drop index u")
	_, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), sql, false)
	require.True(t, plannererrors.ErrFieldNotInGroupBy.Equal(err), "got %v", err)
	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)

	tk.MustExec("create user 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	_, err = handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
	require.True(t, plannererrors.ErrTableaccessDenied.Equal(err), "got %v", err)
}

func testExplainExploreStaleView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("create user 'view_owner'@'%'")
	tk.MustExec("grant select on test.t to 'view_owner'@'%'")
	tk.MustExec("create definer='view_owner'@'%' view v as select b from t")
	tk.MustExec("create view outer_v as select * from v")
	tk.MustExec("create global binding using select * from outer_v")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("create global binding using select * from v")
	viewDigest := tk.MustQuery("select sql_digest from mysql.bind_info where bind_sql like '%`v`%'").Rows()[0][0].(string)
	tk.MustExec("create global binding using select a from t")
	// Give the valid binding the same lookup digest as the view binding.
	tk.MustExec("update mysql.bind_info set sql_digest = ? where bind_sql like '%`t`%'", digest)
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Len(t, plans, 2)

	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select on test.v to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("grant select, show view on test.outer_v to 'view_owner'@'%'")
	owner := testkit.NewTestKit(t, store)
	require.NoError(t, owner.Session().Auth(&auth.UserIdentity{Username: "view_owner", Hostname: "%"}, nil, nil, nil))
	checkViewDenied := func() {
		t.Helper()
		// The reader lacks SHOW VIEW on v, and the owner lacks SELECT on the nested v.
		plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), viewDigest, false)
		require.True(t, plannererrors.ErrViewNoExplain.Equal(err), "got %v", err)
		require.Empty(t, plans)
		plans, err = handle.ExplorePlansForSQL(owner.Session().GetPlanCtx(), digest, false)
		require.True(t, plannererrors.ErrViewNoExplain.Equal(err), "got %v", err)
		require.Empty(t, plans)
	}
	checkViewDenied()

	tk.MustExec("revoke select on test.t from 'view_owner'@'%'")
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.True(t, plannererrors.ErrViewInvalid.Equal(err), "got %v", err)
	require.Empty(t, plans)

	tk.MustExec("grant select on test.t to 'view_owner'@'%'")
	tk.MustExec("alter table t drop column b")
	tk.MustGetErrCode("select * from outer_v", mysql.ErrViewInvalid)
	checkViewDenied()
	tk.MustExec("grant show view on test.v to 'reader'@'%'")
	plans, err = handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), viewDigest, false)
	require.NoError(t, err)
	require.Empty(t, plans)
	plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.Contains(t, plans[0].BindSQL, "`t`")
}

func testExplainExploreStaleRecursiveView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("create view v1 as with recursive c(x) as (select 1 union all select t.b from c join t on c.x = t.a) select x from c")
	tk.MustExec("create view v2 as select distinct a from t")
	tk.MustExec("create global binding using select * from v1 join v2 on v1.x = v2.a")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	tk.MustExec("alter table t drop column b")
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)
}

func testExplainExploreStaleViewSibling(t *testing.T, sql string) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("create view v1 as select b from t")
	tk.MustExec("create user 'view_owner'@'%'")
	tk.MustExec("grant select on test.t to 'view_owner'@'%'")
	tk.MustExec("create definer='view_owner'@'%' view v2 as select a from t")
	tk.MustExec("create global binding using " + sql)
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})

	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select, show view on test.v1 to 'reader'@'%'")
	tk.MustExec("grant select on test.v2 to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))
	checkDenied := func() {
		t.Helper()
		plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
		require.True(t, plannererrors.ErrViewNoExplain.Equal(err), "got %v", err)
		require.Empty(t, plans)
	}
	checkDenied()
	tk.MustExec("alter table t drop column b")
	checkDenied()

	tk.MustExec("grant show view on test.v2 to 'reader'@'%'")
	plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
	require.NoError(t, err)
	require.Empty(t, plans)

	// A definer error on the right must also take precedence over the stale left view.
	tk.MustExec("revoke select on test.t from 'view_owner'@'%'")
	plans, err = handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
	require.True(t, plannererrors.ErrViewInvalid.Equal(err), "got %v", err)
	require.Empty(t, plans)
}

type exploreCountingSessionPool struct {
	mockSessionPool
	gets int
}

func (p *exploreCountingSessionPool) Get() (pools.Resource, error) {
	p.gets++
	return p.mockSessionPool.Get()
}

func testExplainExploreWildcardMetadata(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create global binding using select * from *.t where a=1")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	pool := &exploreCountingSessionPool{mockSessionPool: mockSessionPool{tk.Session()}}
	handle := bindinfo.NewBindingHandle(pool)

	for _, storedPlanDigest := range []string{"", strings.Repeat("a", 64)} {
		tk.MustExec("update mysql.bind_info set plan_digest = ? where sql_digest = ?", storedPlanDigest, digest)
		for _, analyze := range []bool{false, true} {
			pool.gets = 0
			plans, err := handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, analyze)
			require.NoError(t, err)
			require.Len(t, plans, 1)
			require.Equal(t, digest, plans[0].SQLDigest)
			require.Equal(t, storedPlanDigest, plans[0].PlanDigest)
			require.Contains(t, plans[0].BindSQL, "`*`.`t`")
			require.Empty(t, plans[0].Plan)
			require.Zero(t, plans[0].ExecTimes)
			require.Zero(t, plans[0].AvgLatency)
			require.Zero(t, plans[0].AvgScanRows)
			require.Zero(t, plans[0].AvgReturnedRows)
			require.Zero(t, plans[0].LatencyPerReturnRow)
			require.Zero(t, plans[0].ScanRowsPerReturnRow)
			// One metadata read and one template check; a stats lookup would acquire another session.
			require.Equal(t, 2, pool.gets)
		}
	}
}

func testExplainExploreWildcardPrivileges(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table c (a int)")
	tk.MustExec("create view v as select a from c")
	tk.MustExec("create global binding using select * from *.t")
	digest := tk.MustQuery("show global bindings").Rows()[0][9].(string)
	handle := bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})
	tk.MustExec("create user 'reader'@'%'")
	tk.MustExec("grant select on test.v to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))

	t.Run("concrete view", func(t *testing.T) {
		tk.MustExec("update mysql.bind_info set bind_sql = 'select * from *.t, test.v' where sql_digest = ?", digest)
		plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
		require.True(t, plannererrors.ErrViewNoExplain.Equal(err), "got %v", err)
		require.Empty(t, plans)
		tk.MustExec("grant show view on test.v to 'reader'@'%'")
		plans, err = handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
		require.NoError(t, err)
		require.Len(t, plans, 1)
	})

	for _, tc := range []struct {
		name   string
		sql    string
		denied bool
	}{
		{"existing table", "select * from *.t, test.c", true},
		{"locking alias", "select * from *.t as x for update of x", false},
		{"locking alias with concrete table", "select * from *.t as c, test.c as x for update of c", true},
		{"missing table", "select * from *.t, test.missing", true},
		{"CTE shadows table", "with c as (select * from *.t) select * from C", false},
		{"earlier CTE", "with c as (select * from *.t), d as (select * from c) select * from d", false},
		{"qualified table", "with c as (select * from *.t) select * from test.c", true},
		{"nonrecursive definition", "with c as (select * from *.t, c) select * from c", true},
		{"recursive definition", "with recursive c as (select * from *.t union all select * from c) select * from c", false},
		{"inner scope", "select * from (with c as (select * from *.t) select * from c) d, c", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk.MustExec("update mysql.bind_info set bind_sql = ?, default_db = 'test' where sql_digest = ?", tc.sql, digest)
			plans, err := handle.ExplorePlansForSQL(reader.Session().GetPlanCtx(), digest, false)
			if tc.denied {
				require.True(t, errors.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "got %v", err)
				require.Empty(t, plans)
				// Authorized callers can still inspect metadata for stale templates.
				plans, err = handle.ExplorePlansForSQL(tk.Session().GetPlanCtx(), digest, false)
			}
			require.NoError(t, err)
			require.Len(t, plans, 1)
			require.Equal(t, tc.sql, plans[0].BindSQL)
		})
	}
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

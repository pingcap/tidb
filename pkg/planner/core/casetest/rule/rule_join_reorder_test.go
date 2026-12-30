// Copyright 2023 PingCAP, Inc.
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

package rule

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

func runJoinReorderTestData(t *testing.T, tk *testkit.TestKit, name string) {
	var input []string
	var output []struct {
		SQL     string
		Plan    []string
		Warning []string
	}
	joinReorderSuiteData := GetJoinReorderSuiteData()
	joinReorderSuiteData.LoadTestCasesByName(name, t, &input, &output)
	require.Equal(t, len(input), len(output))
	for i := range input {
		testdata.OnRecord(func() {
			output[i].SQL = input[i]
			output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' " + input[i]).Rows())
			output[i].Warning = testdata.ConvertRowsToStrings(tk.MustQuery("show warnings").Rows())
		})
		tk.MustQuery("explain format = 'brief' " + input[i]).Check(testkit.Rows(output[i].Plan...))
		tk.MustQuery("show warnings").Check(testkit.Rows(output[i].Warning...))
	}
}

// test the global/session variable tidb_opt_enable_hash_join being set to no
func TestOptEnableHashJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_opt_enable_hash_join=off")
	tk.MustExec("create table t1(a int, b int, key(a));")
	tk.MustExec("create table t2(a int, b int, key(a));")
	tk.MustExec("create table t3(a int, b int, key(a));")
	tk.MustExec("create table t4(a int, b int, key(a));")
	runJoinReorderTestData(t, tk, "TestOptEnableHashJoin")
}

func TestJoinOrderHint4TiFlash(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1, t2, t3;")
	tk.MustExec("create table t(a int, b int, key(a));")
	tk.MustExec("create table t1(a int, b int, key(a));")
	tk.MustExec("create table t2(a int, b int, key(a));")
	tk.MustExec("create table t3(a int, b int, key(a));")
	tk.MustExec("create table t4(a int, b int, key(a));")
	tk.MustExec("create table t5(a int, b int, key(a));")
	tk.MustExec("create table t6(a int, b int, key(a));")
	tk.MustExec("set @@tidb_enable_outer_join_reorder=true")

	// Create virtual tiflash replica info.
	dom := domain.GetDomain(tk.Session())
	testkit.SetTiFlashReplica(t, dom, "test", "t")
	testkit.SetTiFlashReplica(t, dom, "test", "t1")
	testkit.SetTiFlashReplica(t, dom, "test", "t2")
	testkit.SetTiFlashReplica(t, dom, "test", "t3")
	testkit.SetTiFlashReplica(t, dom, "test", "t4")
	testkit.SetTiFlashReplica(t, dom, "test", "t5")
	testkit.SetTiFlashReplica(t, dom, "test", "t6")

	tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
	runJoinReorderTestData(t, tk, "TestJoinOrderHint4TiFlash")
}

func TestJoinOrderHint4DynamicPartitionTable(t *testing.T) {
	failpoint.Enable("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", `return(true)`)
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune")
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1, t2, t3;")
	tk.MustExec(`create table t(a int, b int) partition by hash(a) partitions 3`)
	tk.MustExec(`create table t1(a int, b int) partition by hash(a) partitions 4`)
	tk.MustExec(`create table t2(a int, b int) partition by hash(a) partitions 5`)
	tk.MustExec(`create table t3(a int, b int) partition by hash(b) partitions 3`)
	tk.MustExec(`create table t4(a int, b int) partition by hash(a) partitions 4`)
	tk.MustExec(`create table t5(a int, b int) partition by hash(a) partitions 5`)
	tk.MustExec(`create table t6(a int, b int) partition by hash(b) partitions 3`)

	tk.MustExec(`set @@tidb_partition_prune_mode="dynamic"`)
	tk.MustExec("set @@tidb_enable_outer_join_reorder=true")
	runJoinReorderTestData(t, tk, "TestJoinOrderHint4DynamicPartitionTable")
}
func TestGreedyOutputRowsAlternativeRound(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_opt_enable_advanced_join_reorder = on")
	tk.MustExec("set tidb_opt_join_reorder_threshold = 0")
	tk.MustExec("set tidb_enable_cascades_planner = off")

	columnID := regexp.MustCompile(`Column#\d+`)
	explain := func(query string) string {
		raw := tk.MustQuery("explain format='brief' " + query).Rows()
		for i, row := range raw {
			raw[i] = []any{row[0], row[2], row[3], row[4]}
		}
		rows := testdata.ConvertRowsToStrings(raw)
		return columnID.ReplaceAllString(strings.Join(rows, "\n"), "Column#")
	}
	plan := func(alternative, query string) string {
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + alternative)
		return explain(query)
	}
	// roundRuns reports whether optimizing query attempts the greedy-output-rows round.
	roundRuns := func(t *testing.T, query string) (runs bool) {
		t.Run("round", func(t *testing.T) {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered",
				fmt.Sprintf("return(%q)", "greedy-output-rows:"+query))
			err := tk.ExecToErr(query)
			if err != nil {
				require.ErrorContains(t, err, "unexpected alternative logical plan round")
			}
			runs = err != nil
		})
		return runs
	}

	t.Run("aggregation over a large join drives index lookups", func(t *testing.T) {
		tk.MustExec("create database jr_inflate")
		tk.MustExec("use jr_inflate")
		tk.MustExec("create table members (id bigint primary key, v int not null)")
		tk.MustExec("create table memberships (id bigint primary key, group_id bigint not null, member_id bigint not null, " +
			"member_type varchar(32) not null, key idx_group(group_id, member_id, member_type))")
		tk.MustExec("create table principals (id bigint primary key, owner_type varchar(32) not null, owner_id bigint not null, " +
			"key idx_owner(owner_type, owner_id))")
		tk.MustExec("create table roles (id bigint primary key, principal_type varchar(32) not null, principal_id bigint not null, " +
			"key idx_principal(principal_id, principal_type))")
		for _, name := range []string{"members", "memberships", "principals", "roles"} {
			require.NoError(t, testkit.LoadTableStats("inflate_"+name+".json", dom))
		}
		query := func(group int) string {
			return fmt.Sprintf("select r.id from roles r join principals p on r.principal_id = p.id "+
				"join (select distinct m.id from members m join memberships g on m.id = g.member_id "+
				"where g.group_id = %d and g.member_type = 'M') x on p.owner_id = x.id "+
				"where r.principal_type = 'P' and p.owner_type = 'M'", group)
		}

		// The 8.5 optimizer already finds the index lookup for this group.
		// Verify that enabling the extra round preserves it and actually runs.
		small := query(12345)
		original := plan("off", small)
		require.Contains(t, original, "table:r, index:idx_principal(principal_id, principal_type)")
		alternative := plan("on", small)
		require.NotContains(t, alternative, "TableFullScan")
		require.Contains(t, alternative, "table:r, index:idx_principal(principal_id, principal_type)")
		// A volatile expression blocks the rebuild only for the current statement.
		require.False(t, roundRuns(t, strings.Replace(small, "select r.id", "select r.id, (select rand())", 1)))
		require.True(t, roundRuns(t, small))
		// A LEADING hint that leaves one other input fixes the order, so the round is skipped.
		require.False(t, roundRuns(t, strings.Replace(small, "select ", "select /*+ leading(r, p) */ ", 1)))
		// A SET_VAR hint, which a binding can carry, enables the round for one statement.
		hinted := strings.Replace(small, "select ", "select /*+ SET_VAR(tidb_opt_enable_alternative_logical_plans=ON) */ ", 1)
		require.Equal(t, alternative, plan("off", hinted))

		// Group 0 has 50,000 members, so members is read in full in either order.
		big := query(0)
		for _, alternative := range []string{"off", "on"} {
			require.Contains(t, plan(alternative, big), "TableFullScan cop[tikv] table:m keep order:true")
		}

		// Only greedy join reorder of the advanced implementation arms the round.
		tk.MustExec("set tidb_opt_join_reorder_threshold = 10")
		require.False(t, roundRuns(t, small))
		tk.MustExec("set tidb_opt_join_reorder_threshold = 0")
		tk.MustExec("set tidb_opt_enable_advanced_join_reorder = off")
		require.False(t, roundRuns(t, small))
		tk.MustExec("set tidb_opt_enable_advanced_join_reorder = on")
	})

	t.Run("aggregation over a large table drives index probes", func(t *testing.T) {
		tk.MustExec("create database jr_repro")
		tk.MustExec("use jr_repro")
		tk.MustExec("create table anchors (k int primary key, v int not null)")
		tk.MustExec("create table fanout (id int primary key, k int not null, v int not null, index ix_k(k))")
		tk.MustExec("create table agg_input (id int primary key, k int not null, v int not null)")
		for _, name := range []string{"anchors", "fanout", "agg_input"} {
			require.NoError(t, testkit.LoadTableStats("greedy_"+name+".json", dom))
		}
		query := "select sum(a.v + b.v + x.mx) from anchors a join fanout b on a.k = b.k " +
			"join (select k, max(v) as mx from agg_input group by k) x on x.k = a.k"
		original := plan("off", query)
		alternative := plan("on", query)
		require.NotEqual(t, original, alternative)
		require.Contains(t, alternative, "table:b, index:ix_k(k)")
		// Base tables cost the same either way, so the round is skipped.
		require.False(t, roundRuns(t, "select sum(a.v + b.v + c.v) from anchors a join fanout b on a.k = b.k "+
			"join agg_input c on c.k = a.k"))
		// These aggregations are costed above their output rows, so the round runs.
		// They rank the same way under both costings, so the round builds the same
		// plan, and the plan of round 1 is kept.
		aggs := "select count(*) from (select k, max(v) as mx from agg_input group by k) x " +
			"join (select k, max(v) as mx from agg_input group by k) y on x.k = y.k " +
			"join (select k, max(v) as mx from agg_input group by k) z on y.k = z.k"
		require.True(t, roundRuns(t, aggs))
		require.Equal(t, plan("off", aggs), plan("on", aggs))
		// The round raises the same join hint conflicts, and only the warnings of
		// the chosen plan are kept.
		hinted := "select /*+ hash_join(x) merge_join(y) */ count(*) from (select k, max(v) as mx from agg_input group by k) x " +
			"join (select k, max(v) as mx from agg_input group by k) y on x.k = y.k " +
			"join (select k, max(v) as mx from agg_input group by k) z on y.k = z.k"
		offPlan := plan("off", hinted)
		offWarnings := tk.MustQuery("show warnings").Rows()
		require.NotEmpty(t, offWarnings)
		require.Equal(t, offPlan, plan("on", hinted))
		require.Equal(t, offWarnings, tk.MustQuery("show warnings").Rows())

		// A cached plan is only reused under the setting it was built with.
		tk.MustExec("prepare st from '" + query + "'")
		for _, alternative := range []string{"off", "on", "off"} {
			tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + alternative)
			tk.MustExec("execute st")
			tk.MustExec("execute st")
			require.True(t, tk.Session().GetSessionVars().FoundInPlanCache, alternative)
			process := tk.Session().ShowProcess()
			tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: []*util.ProcessInfo{process}})
			cached := testdata.ConvertRowsToStrings(tk.MustQuery(fmt.Sprintf("explain for connection %d", process.ID)).Rows())
			require.Equal(t, alternative == "on", strings.Contains(strings.Join(cached, "\n"), "table:b, index:ix_k(k)"), alternative)
		}
	})
}

func TestIssue69986(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t0(c0 INT)")
	tk.MustExec("CREATE TABLE t1(c0 INT)")
	tk.MustExec("SET tidb_opt_enable_advanced_join_reorder = 1")
	tk.MustExec("CREATE VIEW v0(c0) AS SELECT 1 FROM t0, t1")
	for _, threshold := range []string{"0", "10"} {
		tk.MustExec("SET tidb_opt_join_reorder_threshold = " + threshold)
		tk.MustQuery("SELECT t0.c0 FROM (SELECT 1 AS c0 FROM t0, t1) v0, t1 LEFT JOIN t0 ON t1.c0 = t0.c0").Check(testkit.Rows())
		tk.MustQuery("SELECT t0.c0 FROM v0, t1 LEFT JOIN t0 ON t1.c0 = t0.c0").Check(testkit.Rows())
	}
	tk.MustExec("drop view v0")
	tk.MustExec("drop table t0,t1")
	tk.MustExec("CREATE TABLE t1 (a int, b int, c int)")
	tk.MustExec("CREATE TABLE t2 (a int, b int, c int)")
	tk.MustExec("CREATE TABLE t3 (a int, b int, c int)")
	tk.MustExec("CREATE TABLE t4 (a int, b int, c int)")
	tk.MustExec("INSERT INTO t1 VALUES (1,3,0), (2,2,0), (3,2,0)")
	tk.MustExec("INSERT INTO t2 VALUES (3,3,0), (4,2,0), (5,3,0)")
	tk.MustExec("INSERT INTO t3 VALUES (1,2,0), (2,2,0)")
	tk.MustExec("INSERT INTO t4 VALUES (3,2,0), (4,2,0)")
	tk.MustExec("SET tidb_opt_join_reorder_threshold = 0")
	tk.MustQuery("SELECT count(*) FROM (t3,t4) LEFT JOIN (t1,t2) ON t3.b=t2.b").Check(testkit.Rows("12"))
	tk.MustExec("SET tidb_opt_join_reorder_threshold = 4")
	tk.MustQuery("SELECT count(*) FROM (t3,t4) LEFT JOIN (t1,t2) ON t3.b=t2.b").Check(testkit.Rows("12"))
}

func TestIssue74734(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id bigint primary key, a bigint, b bigint, key(a), key(b))")
	tk.MustExec("insert into t1 values (1,1,1),(2,2,0),(3,0,1),(4,1,0),(5,2,1),(6,0,0)")
	for _, table := range []string{"t2", "t3", "t4"} {
		tk.MustExec("create table " + table + " like t1")
		tk.MustExec("insert into " + table + " select * from t1")
	}
	tk.MustExec("analyze table t1, t2, t3, t4")
	tk.MustExec("set tidb_opt_enable_advanced_join_reorder = 1")
	for _, threshold := range []string{"0", "10"} {
		tk.MustExec("set tidb_opt_join_reorder_threshold = " + threshold)
		tk.MustQuery("select count(*) from t1 left join t2 on t2.a = t1.b join t3 on t3.b = t1.a " +
			"left join t4 on t4.id = t1.a where t4.id = 1").Check(testkit.Rows("12"))
		tk.MustQuery("select count(*) from t1 join t2 left join t3 on t3.id = t1.a join t4 where t4.id = 1").Check(testkit.Rows("36"))
	}
}

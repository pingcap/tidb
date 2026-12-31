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

package join

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func prepareJoinLateMaterializationTables(tk *testkit.TestKit) {
	tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = on")
	tk.MustExec("use test")
	tk.MustExec("set @@cte_max_recursion_depth = 100000")
	gen := "with recursive s(i) as (select 1 union all select i+1 from s where i < 3000) "
	tk.MustExec("create table o (id int primary key, c int, d int, pad varchar(64), key idx_c(c), key idx_d_c(d, c))")
	tk.MustExec("create table u (id int primary key, k int, v int, pad varchar(64), unique key uk(k))")
	tk.MustExec("create table h (id int primary key, v int, pad varchar(64))")
	tk.MustExec("create table m (id int primary key auto_increment, k int, v int, pad varchar(64), key ik(k))")
	// No int primary key: the handle is _tidb_rowid.
	tk.MustExec("create table r (k int, v int, pad varchar(64), key ik(k))")
	// c has duplicates and NULLs; u misses every 5th key, so inner joins drop rows.
	tk.MustExec("insert into o " + gen + "select i, if(i % 97 = 0, null, i div 2), i % 10, concat('o', i) from s")
	tk.MustExec("insert into u " + gen + "select i, i, i * 3, concat('u', i) from s where i % 5 <> 0")
	tk.MustExec("insert into h " + gen + "select i, i * 7, concat('h', i) from s where i % 3 <> 0")
	tk.MustExec("insert into m (k, v, pad) " + gen + "select i % 1000, i, concat('m', i) from s")
	tk.MustExec("insert into r " + gen + "select i, i * 11, concat('r', i) from s")
	// A clustered composite primary key (common handle) and a partitioned table.
	tk.MustExec("create table cp (a int, b int, pad varchar(64), primary key (a, b) clustered, key ib(b))")
	tk.MustExec("create table pt (id int primary key, c int, pad varchar(64), key ic(c)) partition by hash(id) partitions 4")
	tk.MustExec("insert into cp " + gen + "select i, i, concat('cp', i) from s")
	tk.MustExec("insert into pt " + gen + "select i, i div 2, concat('pt', i) from s")
	tk.MustExec("analyze table o, u, h, m, r, cp, pt")
}

func setJoinLateMaterialization(tk *testkit.TestKit, enabled bool) {
	if enabled {
		tk.MustExec("delete from mysql.opt_rule_blacklist where name = 'join_late_materialization'")
	} else {
		tk.MustExec("insert into mysql.opt_rule_blacklist values ('join_late_materialization')")
	}
	tk.MustExec("admin reload opt_rule_blacklist")
}

func joinLateMaterializationPlan(tk *testkit.TestKit, sql string) []string {
	rows := tk.MustQuery("explain format = 'plan_tree' " + sql).Rows()
	plan := make([]string, 0, len(rows))
	for _, r := range rows {
		plan = append(plan, strings.TrimRight(fmt.Sprintf("%v %v %v", r[0], r[1], r[2]), " "))
	}
	return plan
}

// TestJoinLateMaterializationResults checks that queries whose table fetches are
// deferred past joins, filters and Limits return the same rows as without the
// rewrite.
func TestJoinLateMaterializationResults(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareJoinLateMaterializationTables(tk)

	paged := []string{
		// Inner join, unique inner key.
		"select o.id, o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit 10 offset %d",
		"select o.pad, u.pad, u.v from o join u on o.id = u.k order by o.c desc, o.id desc limit 7 offset %d",
		// Left and right outer joins.
		"select o.pad, u.pad from o left join u on o.id = u.k and u.v > 10 order by o.c, o.id limit 10 offset %d",
		"select o.pad, u.pad from u right join o on o.id = u.k order by o.c, o.id limit 10 offset %d",
		// Outer joins to a non-unique key: the offset is not pushed below the join,
		// and the null-supplying side is joined back with an outer join.
		"select o.pad, m.pad, m.v from o left join m on o.id = m.k order by o.c, o.id, m.id limit 10 offset %d",
		"select o.pad, m.pad from m right join o on o.id = m.k order by o.c, o.id, m.id limit 10 offset %d",
		// A filter on a non-indexed inner column keeps u's row; o can still be deferred.
		"select o.pad, u.pad from o join u on o.id = u.k where mod(u.v, 2) = 0 order by o.c, o.id limit 10 offset %d",
		// A filter on an indexed column of o.
		"select o.pad, u.pad from o join u on o.id = u.k where o.d = 3 order by o.c, o.id limit 10 offset %d",
		// Join on the inner table's int primary key.
		"select o.pad, h.pad from o join h on o.id = h.id order by o.c, o.id limit 10 offset %d",
		// Non-unique inner key.
		"select o.pad, m.pad from o join m on o.id = m.k order by o.c, o.id, m.id limit 10 offset %d",
		// _tidb_rowid handle.
		"select o.pad, r.pad, r.v from o join r on o.id = r.k order by o.c, o.id limit 10 offset %d",
		// Three tables, with an outer join to the third.
		"select o.pad, u.pad, h.pad from o join u on o.id = u.k join h on u.id = h.id order by o.c, o.id limit 10 offset %d",
		"select o.pad, u.pad, h.pad from o join u on o.id = u.k left join h on u.id = h.id order by o.c, o.id limit 10 offset %d",
		// An independent scalar subquery is optimized while building the AST,
		// before the outer join records its join-late-materialization proposal.
		"select o.pad, u.pad, (select max(v) from h) from o join u on o.id = u.k order by o.c, o.id limit 10 offset %d",
		// Expressions over deferred columns.
		"select concat(o.pad, '-', u.pad), u.v + 1 from o join u on o.id = u.k order by o.c, o.id limit 10 offset %d",
		// The paged join as a derived table under an aggregation.
		"select count(*), max(x.p) from (select o.pad p from o join u on o.id = u.k order by o.c, o.id limit 25 offset %d) x",
		// A WHERE condition on the null-supplying side that is not null-rejecting
		// stays in a Selection above the join; its columns are not deferred.
		"select o.pad, u.pad from o left join u on o.id = u.k where u.pad is null or u.v > 5 order by o.c, o.id limit 10 offset %d",
		// Table aliases.
		"select x.pad, y.pad from o as x join u as y on x.id = y.k order by x.c, x.id limit 10 offset %d",
		// An index hint limits the access paths of the fetched table too.
		"select /*+ USE_INDEX(o, idx_c) */ o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit 10 offset %d",
		// A semi join or a computed projection inside the region keeps the plan as is.
		"select o.pad, u.pad from o join u on o.id = u.k where exists (select 1 from h where h.id = o.id) order by o.c, o.id limit 10 offset %d",
		"select t.x, u.pad from (select o.id, o.c * 2 x from o) t join u on t.id = u.k order by t.x, t.id limit 10 offset %d",
		// Common handle and partitioned tables are not deferred; the other table can be.
		"select cp.pad, u.pad from cp join u on cp.b = u.k order by cp.b, cp.a limit 10 offset %d",
		"select pt.pad, u.pad from pt join u on pt.id = u.k order by pt.c, pt.id limit 10 offset %d",
		// Without OFFSET: o is read through idx_d_c and u's filter discards most of its rows.
		"select o.pad, u.pad from o join u on o.c = u.k where o.d = 3 and u.v < 300 order by o.c, o.id limit %d",
		// An OR predicate adds an IndexMerge path and mod() is an index filter;
		// both come from the stats derived before the split and must be rebuilt.
		"select o.pad, u.pad from o join u on o.id = u.k where (o.c < 1400 or o.d = 3) order by o.c, o.id limit 10 offset %d",
		"select o.pad, u.pad from o join u on o.id = u.k where mod(o.c, 2) = 0 order by o.c, o.id limit 10 offset %d",
	}
	unpaged := []string{
		"select o.pad, u.pad from o join u on o.c = u.k where o.d = 3 and u.v < 300 order by o.c, o.id",
		"select o.pad, u.pad from o join u on o.c = u.k where o.d = 3",
		"select o.pad, u.pad from o join u on o.id = u.k where u.v < 300 order by o.id",
		"select o.pad, u.pad, h.pad from o join u on o.id = u.k join h on u.id = h.id where h.v < 700 order by o.id",
		"select count(*), max(o.pad), max(u.pad) from o join u on o.id = u.k where u.v < 300",
		// An expression over output-only columns above the region.
		"select concat(o.pad, u.pad) from o join u on o.c = u.k where o.d = 3 and u.v < 300",
		// o is read by a batch point get, which already reads only the matching rows.
		"select o.pad, u.pad from o join u on o.id = u.k where o.id in (1, 2, 3, 500)",
	}
	queries := make([]string, 0, len(paged)*6+len(unpaged))
	for _, q := range paged {
		for _, n := range []int{1, 9, 500, 2990, 5000} {
			queries = append(queries, fmt.Sprintf(q, n))
		}
	}
	queries = append(queries, unpaged...)

	changed := 0
	for _, sql := range queries {
		setJoinLateMaterialization(tk, true)
		got := tk.MustQuery(sql).Sort().Rows()
		plan := joinLateMaterializationPlan(tk, sql)
		setJoinLateMaterialization(tk, false)
		want := tk.MustQuery(sql).Sort().Rows()
		basePlan := joinLateMaterializationPlan(tk, sql)
		require.Equal(t, want, got, "sql: %s\nplan:\n%s", sql, strings.Join(plan, "\n"))
		if !slices.Equal(plan, basePlan) {
			changed++
		}
	}
	setJoinLateMaterialization(tk, true)
	// Most of the paged queries are rewritten; a broken eligibility check would
	// turn this test into a comparison of identical plans.
	require.Greater(t, changed, len(queries)/2)

	// LIMIT without ORDER BY: any page is a valid answer, so compare row counts.
	for _, n := range []int{0, 9, 1990, 5000} {
		sql := fmt.Sprintf("select o.pad, h.pad from o join h on o.id = h.id limit 10 offset %d", n)
		require.Len(t, tk.MustQuery(sql).Rows(), max(0, min(10, 2000-n)), sql)
	}

	// Prepared statements share a cached plan across offsets.
	tk.MustExec("prepare st from 'select o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit ?, ?'")
	for _, n := range []int{0, 500, 3, 2990, 0, 7} {
		tk.MustExec(fmt.Sprintf("set @off = %d, @cnt = 10", n))
		got := tk.MustQuery("execute st using @off, @cnt").Rows()
		want := tk.MustQuery(fmt.Sprintf("select /*+ ignore_plan_cache() */ o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit %d, 10", n)).Rows()
		require.Equal(t, want, got, "offset %d", n)
	}
}

// TestJoinLateMaterializationPlans checks which tables are deferred.
func TestJoinLateMaterializationPlans(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareJoinLateMaterializationTables(tk)

	// Both tables are read from their indexes below the Limit and fetched for
	// the 10 surviving rows.
	require.Equal(t, []string{
		"Projection root",
		"└─IndexJoin root",
		"  ├─IndexHashJoin(Build) root",
		"  │ ├─Limit(Build) root",
		"  │ │ └─Projection root",
		"  │ │   └─IndexJoin root",
		"  │ │     ├─IndexReader(Build) root",
		"  │ │     │ └─IndexFullScan cop[tikv] table:o, index:idx_c(c)",
		"  │ │     └─IndexReader(Probe) root",
		"  │ │       └─Selection cop[tikv]",
		"  │ │         └─IndexRangeScan cop[tikv] table:u, index:uk(k)",
		"  │ └─TableReader(Probe) root",
		"  │   └─TableRangeScan cop[tikv] table:u",
		"  └─TableReader(Probe) root",
		"    └─TableRangeScan cop[tikv] table:o",
	}, joinLateMaterializationPlan(tk, "select o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit 10 offset 2000"))

	// Without OFFSET: u's filter on a non-indexed column discards most o rows,
	// so o is fetched after the join. u keeps its row for the filter.
	require.Equal(t, []string{
		"Projection root",
		"└─IndexJoin root",
		"  ├─Limit(Build) root",
		"  │ └─Projection root",
		"  │   └─IndexJoin root",
		"  │     ├─IndexReader(Build) root",
		"  │     │ └─IndexRangeScan cop[tikv] table:o, index:idx_d_c(d, c)",
		"  │     └─IndexLookUp(Probe) root",
		"  │       ├─Selection(Build) cop[tikv]",
		"  │       │ └─IndexRangeScan cop[tikv] table:u, index:uk(k)",
		"  │       └─Selection(Probe) cop[tikv]",
		"  │         └─TableRowIDScan cop[tikv] table:u",
		"  └─TableReader(Probe) root",
		"    └─TableRangeScan cop[tikv] table:o",
	}, joinLateMaterializationPlan(tk, "select o.pad, u.pad from o join u on o.c = u.k where o.d = 3 and u.v < 300 order by o.c, o.id limit 5"))

	tk.MustExec("create table zo like o")
	tk.MustExec("create table zu like u")
	tk.MustExec("insert into zo select * from o")
	tk.MustExec("insert into zu select * from u")
	for _, sql := range []string{
		// o is on the inner side of the join and nothing above discards its rows.
		"select o.pad, u.pad from o join u on o.c = u.k where o.d = 3 and u.v < 300 order by o.c, o.id",
		// A join method hint keeps the plan as written.
		"select /*+ INL_JOIN(u) */ o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit 10 offset 2000",
		// Tables that were never analyzed give no reliable row reduction.
		"select zo.pad, zu.pad from zo join zu on zo.id = zu.k order by zo.c, zo.id limit 10 offset 2000",
	} {
		plan := joinLateMaterializationPlan(tk, sql)
		setJoinLateMaterialization(tk, false)
		require.Equal(t, joinLateMaterializationPlan(tk, sql), plan, sql)
		setJoinLateMaterialization(tk, true)
	}
}

// TestJoinLateMaterializationAlternativeRound checks that the rewrite participates
// in the common alternative framework and leaves the first round intact when
// its candidate fails, adds a warning, or costs more.
func TestJoinLateMaterializationAlternativeRound(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareJoinLateMaterializationTables(tk)
	const sql = "select o.pad, u.pad from o join u on o.id = u.k order by o.c, o.id limit 10 offset 2000"
	const roundFailpoint = "github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered"
	const coreFailpointPrefix = "github.com/pingcap/tidb/pkg/planner/core/"

	t.Run("gates", func(t *testing.T) {
		require.NoError(t, failpoint.Enable(roundFailpoint, fmt.Sprintf("return(%q)", "join-late-materialization:"+sql)))
		t.Cleanup(func() { _ = failpoint.Disable(roundFailpoint) })
		require.EqualError(t, tk.ExecToErr(sql), "unexpected alternative logical plan round")

		tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = off")
		tk.MustQuery(sql)
		tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = on")
		setJoinLateMaterialization(tk, false)
		tk.MustQuery(sql)
		setJoinLateMaterialization(tk, true)

		// A user variable assignment must not be evaluated by a second AST build.
		const sideEffectSQL = "select o.pad, u.pad from o join u on o.id = u.k where o.d = (select @x := @x + 1) order by o.c, o.id limit 10 offset 200"
		tk.MustExec("set @x = 2")
		require.NoError(t, failpoint.Enable(roundFailpoint, fmt.Sprintf("return(%q)", "join-late-materialization:"+sideEffectSQL)))
		tk.MustQuery(sideEffectSQL)
		tk.MustQuery("select @x").Check(testkit.Rows("3"))

		const scalarSQL = "select o.pad, u.pad, (select max(v) from h) from o join u on o.id = u.k order by o.c, o.id limit 10 offset 2000"
		require.NoError(t, failpoint.Enable(roundFailpoint, fmt.Sprintf("return(%q)", "join-late-materialization:"+scalarSQL)))
		require.EqualError(t, tk.ExecToErr(scalarSQL), "unexpected alternative logical plan round")
	})

	t.Run("replay stability", func(t *testing.T) {
		const hook = coreFailpointPrefix + "joinLateMaterializationReplayShape"
		for _, query := range []string{
			sql,
			"select o.pad, m.pad from o left join m on o.id = m.k order by o.c, o.id, m.id limit 10 offset 2000",
			"select x.pad, y.pad from o x join o y on x.id = y.c order by x.c, x.id, y.id limit 10 offset 2000",
			"select o.pad, u.pad, (select max(v) from h) from o join u on o.id = u.k order by o.c, o.id limit 10 offset 2000",
		} {
			expectedByRegion := make(map[int]any)
			attempts := 0
			require.NoError(t, failpoint.EnableCall(hook, func(region int, baseline, rebuilt any) {
				attempts++
				require.Equal(t, baseline, rebuilt, "replay changed region %d for %s", region, query)
				if previous, ok := expectedByRegion[region]; ok {
					require.Equal(t, previous, baseline, query)
				}
				expectedByRegion[region] = baseline
			}))
			t.Cleanup(func() { _ = failpoint.Disable(hook) })
			var previous []string
			for range 3 {
				before := attempts
				plan := joinLateMaterializationPlan(tk, query)
				require.Greater(t, attempts, before, "query must actually replay a proposal: %s", query)
				if previous != nil {
					require.Equal(t, previous, plan, query)
				}
				previous = plan
			}
			require.NoError(t, failpoint.Disable(hook))
		}
	})

	setJoinLateMaterialization(tk, false)
	basePlan := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	baseWarnings := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	basePlanID := tk.Session().GetSessionVars().PlanID.Load()
	baseColumnID := tk.Session().GetSessionVars().PlanColumnID.Load()
	want := tk.MustQuery(sql).Rows()
	setJoinLateMaterialization(tk, true)

	for _, tt := range []struct {
		name, expression string
	}{
		{"joinLateMaterializationAlternativeError", "return(true)"},
		{"joinLateMaterializationAlternativeWarning", "return(true)"},
		{"joinLateMaterializationAlternativeCost", "return(1000000000000000)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			name := coreFailpointPrefix + tt.name
			require.NoError(t, failpoint.Enable(name, tt.expression))
			t.Cleanup(func() { _ = failpoint.Disable(name) })
			require.Equal(t, basePlan, tk.MustQuery("explain format = 'brief' "+sql).Rows())
			sv := tk.Session().GetSessionVars()
			require.Equal(t, baseWarnings, sv.StmtCtx.GetWarnings())
			require.Equal(t, basePlanID, sv.PlanID.Load())
			require.Equal(t, baseColumnID, sv.PlanColumnID.Load())
			require.Nil(t, sv.StmtCtx.JoinLateMaterializationMergeJoins)
			require.Equal(t, want, tk.MustQuery(sql).Rows())
			require.Nil(t, sv.StmtCtx.JoinLateMaterializationMergeJoins)
		})
	}

	// Repeated planning must not retain a failed round's rewrite state.
	require.NotEqual(t, basePlan, tk.MustQuery("explain format = 'brief' "+sql).Rows())
	require.Nil(t, tk.Session().GetSessionVars().StmtCtx.JoinLateMaterializationMergeJoins)
}

// TestJoinLateMaterializationKeepsMergeJoin checks that a merge join the original
// plan chose survives the rewrite: the same merge join runs over index-only
// readers and the table rows are joined back after the Limit. A merge join the
// original plan did not choose is never introduced.
func TestJoinLateMaterializationKeepsMergeJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = on")
	tk.MustExec("use test")
	tk.MustExec("set @@cte_max_recursion_depth = 100000")
	gen := "with recursive s(i) as (select 1 union all select i+1 from s where i < 20000) "
	tk.MustExec("create table a (id int primary key, k int, f int, pad varchar(64), key ik(k, f))")
	tk.MustExec("create table b (id int primary key, k int, g int, pad varchar(64), key ik(k, g))")
	tk.MustExec("insert into a " + gen + "select i, i div 2, i % 100, repeat('a', 60) from s")
	tk.MustExec("insert into b " + gen + "select i, i div 2, i % 50, repeat('b', 60) from s")
	tk.MustExec("analyze table a, b")

	// k is not unique, so tied rows may come in either order; the k values of
	// the page are the same for every valid answer.
	sql := "select a.k, a.pad, b.pad from a join b on a.k = b.k where a.f < 50 and b.g < 5 order by a.k limit 10"
	plan := strings.Join(joinLateMaterializationPlan(tk, sql), "\n")
	got := tk.MustQuery(sql).Rows()
	setJoinLateMaterialization(tk, false)
	basePlan := strings.Join(joinLateMaterializationPlan(tk, sql), "\n")
	want := tk.MustQuery(sql).Rows()
	setJoinLateMaterialization(tk, true)

	require.Len(t, got, 10)
	require.Len(t, want, 10)
	for i := range got {
		require.Equal(t, want[i][0], got[i][0])
	}
	require.Contains(t, basePlan, "MergeJoin")
	require.Contains(t, basePlan, "IndexLookUp")
	require.Contains(t, plan, "MergeJoin", plan)
	require.NotContains(t, plan, "IndexLookUp", plan)
	require.Equal(t, 2, strings.Count(plan, "TableRangeScan"), plan)

	// A CTE that is not inlined is optimized on its own while the main plan is
	// physically optimized. The restriction on the main plan's merge joins must
	// not take the merge join away from the CTE body.
	cteSQL := "with c as (select a.k, b.g from a join b on a.k = b.k where a.f < 50 and b.g < 5 order by a.k limit 10) " +
		"(select a.pad p, b.pad q from a join b on a.id = b.id order by a.k, a.id limit 10 offset 15000) " +
		"union all select k, g from c union all select k, g from c"
	ctePlan := strings.Join(joinLateMaterializationPlan(tk, cteSQL), "\n")
	setJoinLateMaterialization(tk, false)
	cteBasePlan := strings.Join(joinLateMaterializationPlan(tk, cteSQL), "\n")
	setJoinLateMaterialization(tk, true)
	_, cteBaseBody, ok := strings.Cut(cteBasePlan, "CTE_0")
	require.True(t, ok, cteBasePlan)
	require.Contains(t, cteBaseBody, "MergeJoin", cteBasePlan)
	require.NotEqual(t, cteBasePlan, ctePlan, "the main query must be rewritten:\n%s", ctePlan)
	_, cteBody, ok := strings.Cut(ctePlan, "CTE_0")
	require.True(t, ok, ctePlan)
	require.Equal(t, cteBaseBody, cteBody, ctePlan)
}

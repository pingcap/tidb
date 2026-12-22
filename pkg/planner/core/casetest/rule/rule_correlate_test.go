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

package rule

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

// TestCorrelateNullSemantics verifies that CorrelateSolver does not break
// 3-valued NULL semantics for scalar IN (LeftOuterSemiJoin).
func TestCorrelateNullSemantics(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")

	// Case 1: non-null outer, null inner → must return NULL (not 0).
	tk.MustExec("drop table if exists tn, sn")
	tk.MustExec("create table tn(a int)")
	tk.MustExec("create table sn(a int, key(a))")
	tk.MustExec("insert into tn values (1)")
	tk.MustExec("insert into sn values (null)")
	tk.MustQuery("select tn.a in (select sn.a from sn) as r from tn").Check(testkit.Rows("<nil>"))

	// Case 2: null outer, non-null inner → must return NULL (not 0).
	tk.MustExec("truncate table tn")
	tk.MustExec("truncate table sn")
	tk.MustExec("insert into tn values (null)")
	tk.MustExec("insert into sn values (1)")
	tk.MustQuery("select tn.a in (select sn.a from sn) as r from tn").Check(testkit.Rows("<nil>"))

	// Case 3: both columns NOT NULL → correlate is safe; verify correct results.
	tk.MustExec("drop table if exists tnn, snn")
	tk.MustExec("create table tnn(a int not null)")
	tk.MustExec("create table snn(a int not null, key(a))")
	tk.MustExec("insert into tnn values (1), (2), (3)")
	tk.MustExec("insert into snn values (1), (2)")
	tk.MustQuery("select tnn.a in (select snn.a from snn) as r from tnn order by tnn.a").Check(testkit.Rows("1", "1", "0"))
}

// TestCorrelateAlternativeChoosesApply verifies that the correlate alternative
// round produces an Apply plan that wins the cost comparison for a non-correlated
// IN subquery when an outer WHERE predicate reduces the estimated row count.
// Without alternative plans, the InnerJoin+Agg rewrite produces IndexJoin+StreamAgg.
// With alternative plans, the correlate round produces Apply+Limit which is cheaper
// (avoids the StreamAgg overhead and uses Limit 1 for early exit on the inner side).
func TestCorrelateAlternativeChoosesApply(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int not null, b int, key(a))")
	tk.MustExec("create table t2 (a int not null, b int, key(a))")
	tk.MustExec("insert into t1 values (1,1),(2,2),(3,3)")
	tk.MustExec("insert into t2 values (1,10),(2,20)")

	sql := "select * from t1 where b = 1 and a in (select a from t2)"

	// Without alternative plans: standard InnerJoin+Agg path produces IndexJoin.
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = OFF")
	rows := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	require.True(t, explainContains(rows, "IndexJoin"),
		"without alternative plans, expected IndexJoin in plan:\n%s", joinExplainRows(rows))

	// With alternative plans: correlate round produces Apply (cheaper than IndexJoin+StreamAgg).
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	rows = tk.MustQuery("explain format = 'brief' " + sql).Rows()
	require.True(t, explainContains(rows, "Apply"),
		"with alternative plans, expected Apply in plan:\n%s", joinExplainRows(rows))

	// Verify correct results in both modes.
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = OFF")
	tk.MustQuery(sql).Check(testkit.Rows("1 1"))
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	tk.MustQuery(sql).Check(testkit.Rows("1 1"))
}

func TestCorrelateNotIn(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table files (id int primary key, state int not null, key(state))")
	tk.MustExec("create table batches (id int primary key, file_id int not null, key(file_id))")
	tk.MustExec("create table entries (batch_id int not null, txn_type int not null, key(batch_id, txn_type))")
	tk.MustExec("insert into files values (1,1),(2,1),(3,1),(4,2)")
	tk.MustExec("insert into batches values (10,1),(20,2),(40,4)")
	tk.MustExec("insert into entries values (10,1),(10,1),(20,2),(40,1)")

	// File 1 matches twice, file 2 has only a different transaction type,
	// and file 3 has no batches.
	const query = `select f.id from files f
		where f.state = 1 and f.id not in (
			select f2.id from files f2
			join batches b on b.file_id = f2.id
			join entries e on e.batch_id = b.id
			where e.txn_type = 1
		) limit 1000`
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = OFF")
	tk.MustQuery("explain format='brief' " + query).CheckNotContain("Apply")
	tk.MustQuery(query).Sort().Check(testkit.Rows("2", "3"))

	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	plan := tk.MustQuery("explain format='brief' " + query).String()
	require.Regexp(t, `Apply .*anti semi join`, plan)
	require.Regexp(t, `Limit\(Probe\) .*offset:0, count:1\b`, plan)
	require.Contains(t, plan, "range: decided by [eq(test.batches.file_id, test.files.id)]")
	tk.MustQuery(query).Sort().Check(testkit.Rows("2", "3"))
	require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)

	tk.MustExec("delete from entries")
	tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2", "3"))
}

func TestCorrelateNotInOuterAggregation(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table u (a bigint(21) not null, key(a))")
	tk.MustExec("insert into u values (0)")
	tk.MustExec("set tidb_enable_parallel_apply = off")

	// A global COUNT produces a real probe key even when its input is empty.
	const query = `select c from (select count(*) as c from u where a = 42) d
		where c not in (select a from u)`

	// An IndexJoin exposes only its outer executor to aggExecutorTreeInputEmpty.
	// The COUNT below the join can therefore still cause Apply to skip the probe.
	tk.MustExec("create table v (k bigint(21) primary key)")
	const joined = `select c from (select count(*) as c from u where a = 42) d
		left join v on d.c = v.k where c not in (select a from u)`
	for _, mode := range []string{"off", "on"} {
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + mode)
		tk.MustQuery(query).Check(testkit.Rows())
		tk.MustQuery(joined).Check(testkit.Rows())
		tk.MustQuery(`select c from (select count(*) as c from u where a = 42) d
			where c not in (select a from u where a > 0)`).Check(testkit.Rows("0"))
		tk.MustQuery(`select c from (select count(*) as c from u) d
			where c not in (select a from u)`).Check(testkit.Rows("1"))
	}
	tk.MustNotHavePlan(query, "Apply")
	tk.MustNotHavePlan(joined, "Apply")

	// GROUP BY does not produce a row on empty input.
	tk.MustQuery(`select c from (select count(*) as c from u group by a) d
		where c not in (select a from u)`).Check(testkit.Rows("1"))
	require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)
}

func TestCorrelateInOuterAggregation(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table u (a bigint not null, key(a))")
	tk.MustExec("insert into u values (0)")
	tk.MustExec("set tidb_enable_parallel_apply = off")

	// The INs under OR request the correlate round for the whole statement.
	// The outer IN must still probe the zero produced by COUNT on empty input.
	const derived = ` from (select count(*) as c from u where a = 42
		and (a in (select a from u) or a in (select a from u where a < 1))) d`
	for _, mode := range []string{"off", "on"} {
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + mode)
		tk.MustQuery("select c, c in (select a from u)" + derived).Check(testkit.Rows("0 1"))
		require.Equal(t, mode == "on", tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)
		tk.MustQuery("select c" + derived + " where c in (select a from u)").Check(testkit.Rows("0"))
	}
}

func TestAlternativeLogicalPlanNextVal(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, g int, key(g))")
	tk.MustExec("create table s (a int, key(a))")
	tk.MustExec("insert into t values (1,7)")
	tk.MustExec("insert into s values (1)")
	tk.MustExec("create table w (dt date)")
	tk.MustExec("insert into w values ('2026-01-01'), ('2026-01-03')")

	// A second build changes the scalar result from 1 to 2 and loses the row.
	for _, tc := range []struct{ name, query string }{
		{"nested IN", "select id from t where g = 7 and id in (select a from s where a = (select nextval(seq)))"},
		// A separate PlanBuilder evaluates the window frame bound.
		{"window bound", `select id from t where g = 7 and (id in (select a from s) or id in (select a from s where a > 1))
			and id = (select count(*) over (order by dt range between interval nextval(seq) day preceding and current row)
				from w order by dt desc limit 1)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			for _, mode := range []string{"off", "on"} {
				tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + mode)
				tk.MustExec("drop sequence if exists seq")
				tk.MustExec("create sequence seq start with 1")
				rows := tk.MustQuery(tc.query)
				tk.MustQuery("select lastval(seq)").Check(testkit.Rows("1"))
				rows.Check(testkit.Rows("1"))
			}
		})
	}

	t.Run("removed order by", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = on")
		tk.MustExec("create sequence seq_empty start with 1")
		// The sibling NOT IN requests correlate even though the ORDER BY is discarded.
		const query = "select (select a from s where false order by next value for seq_empty) " +
			"from t where g = 7 and id not in (select id from t where id > 1) limit 1"
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered",
			fmt.Sprintf("return(%q)", "correlate:"+query))
		tk.MustQuery(query).Check(testkit.Rows("<nil>"))
		require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)
		tk.MustQuery("select lastval(seq_empty)").Check(testkit.Rows("<nil>"))

		// The next statement has NEXTVAL only in the outer projection.
		tk.MustHavePlan("select nextval(seq_empty) from t where g = 7 and (id in (select a from s) or id = 9)", "Apply")
	})

	t.Run("no first plan", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = on")
		tk.MustExec("create table docs (body text)")
		tk.MustExec("insert into docs values ('tidb')")
		tk.MustExec("create sequence seq_fts start with 1")
		// A missing full-text index would normally trigger the ILIKE fallback.
		const match = " from docs where match(body) against ('tidb')"
		tk.MustGetErrMsg("select (select nextval(seq_fts))"+match, "failed to build logical plan")
		tk.MustQuery("select lastval(seq_fts)").Check(testkit.Rows("1"))
		tk.MustQuery("select body" + match).Check(testkit.Rows("tidb"))
	})
}

func TestCorrelateInVolatileSubquery(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t (a int primary key)")
	tk.MustExec("create table s (a int primary key)")
	tk.MustExec("insert into t values (1),(2),(3)")
	tk.MustExec("insert into s values (2)")
	tk.MustExec("analyze table t, s")
	tk.MustExec("set tidb_opt_insubq_to_join_and_agg = off")
	tk.MustExec("set tidb_enable_parallel_apply = off")

	// Only the sibling NOT IN requests the correlate round. The one-row IN
	// must still advance the sequence just once, even below LIMIT.
	for _, tc := range []struct {
		inner string
		want  string
	}{
		{"select ifnull(nextval(seq), 0) from s limit 1", "1"},
		{"select x from (select ifnull(nextval(seq), 0) as x from s limit 1) d", "1"},
		{"select a from s where nextval(seq) > 0 limit 1", "2"},
	} {
		sql := "select a from t where a in (" + tc.inner + ") and a not in (select a from t where a > 2) and a <= 3"
		for _, mode := range []string{"off", "on"} {
			tk.MustExec("set tidb_opt_enable_alternative_logical_plans = " + mode)
			tk.MustExec("create sequence seq start with 1")
			tk.MustQuery(sql).Check(testkit.Rows(tc.want))
			if mode == "on" {
				require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate, sql)
			}
			tk.MustQuery("select lastval(seq)").Check(testkit.Rows("1"))
			tk.MustExec("drop sequence seq")
		}
	}
}

func TestCorrelateNotInEligibility(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	tk.MustExec("create table t (a int primary key, b int)")
	tk.MustExec("create table s (a int primary key, b int)")
	tk.MustExec("insert into t values (1,1), (2,null), (3,3)")
	tk.MustExec("insert into s values (1,1), (2,null)")

	// A nullable key on either side can make NOT IN return UNKNOWN.
	// A left join can also introduce NULLs into a primary key.
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{"select a from t where a not in (select b from s)", nil},
		{"select a from t where b not in (select a from s)", []string{"3"}},
		{"select a from t where a not in (select s.a from t left join s on t.a=s.a)", nil},
		{"select t.a from t left join s on t.a=s.a where s.a not in (select a from s)", nil},
		{"select a not in (select a from s) from t", []string{"0", "0", "1"}},
		{"select a from t where (a,a) not in (select a,a from s)", []string{"3"}},
		{"select a from t where a not in (select a from s where s.a=t.a)", []string{"3"}},
		{"select a from t where a not in (select a from s order by a limit 1 offset 1)", []string{"1", "3"}},
		{"select a from t where a not in (select a from s where rand() < 0)", []string{"1", "2", "3"}},
		{"select a from t where a not in (select max(a) from s)", []string{"1", "3"}},
		{"select a from t where a not in (select cast(a as char) from s)", []string{"3"}},
	} {
		tk.MustQuery(tc.sql).Sort().Check(testkit.Rows(tc.want...))
		require.False(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate, tc.sql)
	}

	// The first predicate triggers the round. The second still needs NULL-aware semantics.
	tk.MustQuery("select a from t where a not in (select a from s) and a not in (select b from s)").Check(testkit.Rows())
	require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)

	// A sampled table anywhere in the inner plan rules out per-key probes.
	tk.MustExec("delete from s where a = 1")
	for _, sql := range []string{
		"select a from t where a not in (select a from s tablesample regions())",
		"select a from t where a not in (select x.a from s tablesample regions() join t x on x.a = s.a)",
	} {
		tk.MustQuery(sql).Sort().Check(testkit.Rows("1", "3"))
		require.False(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate, sql)
	}

	// Only NOT IN requests the correlate round. Probing the sampled IN for
	// key 1 would exhaust the sampler before it can match key 2.
	tk.MustExec("set tidb_enable_parallel_apply = off")
	tk.MustExec("set tidb_opt_insubq_to_join_and_agg = off")
	const sampledIn = `select a from t
		where a in (select a from s tablesample regions())
		and a not in (select a from t where a > 2)
		and a <= 3`
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = off")
	tk.MustQuery(sampledIn).Check(testkit.Rows("2"))
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = on")
	tk.MustHavePlan(sampledIn, "TableSample")
	tk.MustQuery(sampledIn).Check(testkit.Rows("2"))
	require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)
	tk.MustExec("set tidb_opt_insubq_to_join_and_agg = default")

	// Favor Apply for the second NOT IN. Probing the sample for key 1 would
	// exhaust it before key 2 is checked, incorrectly returning both keys.
	tk.MustExec("set tidb_opt_hash_join_cost_factor = 1000")
	tk.MustExec("set tidb_opt_merge_join_cost_factor = 1000")
	tk.MustExec("set tidb_opt_index_join_cost_factor = 1000")
	const query = `select a from t
		where a not in (select a from s tablesample regions())
		and a not in (select a from t where a = 3)`
	// A sample in the outer child must not block the other NOT IN.
	plan := tk.MustQuery("explain format='brief' " + query).String()
	require.Contains(t, plan, "TableSample")
	require.Regexp(t, `Apply .*anti semi join`, plan)
	tk.MustQuery(query).Check(testkit.Rows("1"))
	require.True(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate)
}

// TestCorrelateInOrIn covers the two nullable membership checks in issue #73614.
func TestCorrelateInOrIn(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table tasks(id int primary key, g int, key(g))")
	tk.MustExec("create table parts(id int primary key, task_id int, key(task_id))")
	tk.MustExec("create table a(part_id int, key(part_id))")
	tk.MustExec("create table b like a")
	tk.MustExec("insert into tasks values (1,7),(2,7),(3,7),(4,8)")
	tk.MustExec("insert into parts values (1,1),(2,2),(3,null),(4,1)")
	tk.MustExec("insert into a values (1),(3),(4)")
	tk.MustExec("insert into b values (2)")
	const pred = `(t.id in (select p.task_id from a join parts p on p.id=a.part_id)
		or t.id in (select p.task_id from b join parts p on p.id=b.part_id))`
	const sql = "select t.id from tasks t where t.g=7 and " + pred + " order by t.id desc"
	for _, mode := range []string{"OFF", "ON"} {
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=" + mode)
		tk.MustQuery(sql).Check(testkit.Rows("2", "1"))
		tk.MustQuery(sql + " limit 1").Check(testkit.Rows("2"))
		// A filtering IN may trigger the round, but a sibling NOT IN must
		// still reject the row if it finds only NULL.
		const mixed = "select t.id from tasks t where t.g=7 and " + pred + " and t.id not in "
		tk.MustQuery(mixed + "(select id from parts where id=1)").Check(testkit.Rows("2"))
		tk.MustQuery(mixed + "(select task_id from parts where id=3)").Check(testkit.Rows())
		rows := tk.MustQuery("explain format='brief' " + sql + " limit 1").Rows()
		plan := fmt.Sprint(rows)
		if mode == "OFF" {
			require.NotContains(t, plan, "Apply")
		} else {
			require.Equal(t, 2, strings.Count(joinExplainRows(rows), "Apply"), plan)
			require.Equal(t, 2, strings.Count(plan, "range: decided by [eq(test.parts.task_id, test.tasks.id)]"), plan)
		}
	}

	// A separate filtering IN can trigger the round for the entire statement.
	// The projected marker and predicates that observe UNKNOWN must still see NULL.
	const outer = " from tasks t where t.id in (select id from parts) and t.g=7"
	tk.MustQuery("select t.id, " + pred + outer + " order by t.id").Check(testkit.Rows("1 1", "2 1", "3 <nil>"))
	tk.MustQuery("select t.id" + outer + " and " + pred + " is null").Check(testkit.Rows("3"))
	tk.MustQuery("select t.id" + outer + " and not " + pred).Check(testkit.Rows())
	tk.MustQuery("select t.id from tasks t where t.g=9 and " + pred).Check(testkit.Rows())

	// With a nullable outer key, the other OR branch can still retain the row.
	tk.MustQuery("select id from parts where task_id in (select part_id from b) or id=3 order by id").Check(testkit.Rows("2", "3"))

	// Neither a volatile predicate nor a subquery LIMIT can be probed per key.
	for _, inner := range []string{
		"select task_id from parts where rand() < 0.5",
		"select task_id from parts order by id limit 1",
		"select task_id from parts tablesample regions()",
	} {
		tk.MustQuery("explain format='brief' select id from tasks where id in (" + inner + ") or g=8")
		require.False(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate, inner)
	}
}

func TestCorrelatedInApplyEliminatesDistinct(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists international_contractors, members, member_employments")
	tk.MustExec("create table international_contractors (member_id int not null, company_id bigint not null, key(company_id), key(member_id))")
	tk.MustExec("create table members (id int not null, primary key(id))")
	tk.MustExec("create table member_employments (member_id int not null, worker_type varchar(20), country_code varchar(8), start_date date, end_date date, key(member_id, worker_type, start_date, end_date))")
	tk.MustExec("insert into international_contractors values (1, 1), (2, 1), (3, 1)")
	tk.MustExec("insert into members values (1), (2), (3)")
	tk.MustExec("insert into member_employments values " +
		"(1, 'Contractor', 'CA', '2025-01-01', null)," +
		"(1, 'Contractor', 'CA', '2025-01-02', null)," +
		"(2, 'Contractor', 'GB', '2025-01-01', '2026-02-01')," +
		"(3, 'Employee', 'US', '2025-01-01', null)")

	sql := `select count(1)
from international_contractors ic
join members m on m.id = ic.member_id
where m.id in (
	select distinct inner_members.id
	from members inner_members
	join member_employments me on me.member_id = inner_members.id
	where me.start_date <= '2026-01-05'
	  and (me.end_date is null or me.end_date >= '2026-01-05')
	  and me.worker_type = 'Contractor'
	  and me.country_code != 'US'
	  and me.member_id = m.id
)
and ic.company_id = 1`

	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	tk.MustExec(`delete from mysql.opt_rule_blacklist where name = "aggregation_eliminate"`)
	tk.MustExec("admin reload opt_rule_blacklist")
	defer func() {
		tk.MustExec(`delete from mysql.opt_rule_blacklist where name = "aggregation_eliminate"`)
		tk.MustExec("admin reload opt_rule_blacklist")
	}()
	tk.MustExec(`insert into mysql.opt_rule_blacklist values ("aggregation_eliminate")`)
	tk.MustExec("admin reload opt_rule_blacklist")
	rows := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	require.True(t, explainContains(rows, "Apply"),
		"with aggregation_eliminate disabled, expected Apply in plan:\n%s", joinExplainRows(rows))
	require.True(t, explainHasDistinctLikeAgg(rows),
		"with aggregation_eliminate disabled, expected inner distinct agg in Apply plan:\n%s", joinExplainRows(rows))

	tk.MustExec(`delete from mysql.opt_rule_blacklist where name = "aggregation_eliminate"`)
	tk.MustExec("admin reload opt_rule_blacklist")
	rows = tk.MustQuery("explain format = 'brief' " + sql).Rows()
	require.True(t, explainContains(rows, "Apply"),
		"with aggregation_eliminate enabled, expected Apply in plan:\n%s", joinExplainRows(rows))
	require.False(t, explainHasDistinctLikeAgg(rows),
		"with aggregation_eliminate enabled, expected correlated IN apply to eliminate inner distinct agg:\n%s", joinExplainRows(rows))
	tk.MustQuery(sql).Check(testkit.Rows("2"))
}

func TestCorrelate(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3")
		tk.MustExec("create table t1 (a int, b int, key(a))")
		tk.MustExec("create table t2 (a int, b int, key(a))")
		tk.MustExec("create table t3 (a int, b int, key(a))")
		tk.MustExec("insert into t1 values (1,1),(2,2),(3,3)")
		tk.MustExec("insert into t2 values (1,10),(2,20)")
		tk.MustExec("insert into t3 values (10,1),(20,2)")

		// Enable the correlate rule.
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")

		var input []string
		var output []struct {
			SQL    string
			Plan   []string
			Result []string
		}
		suite := GetCorrelateSuiteData()
		suite.LoadTestCases(t, &input, &output, cascades, caller)
		for i, sql := range input {
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' " + sql).Rows())
				output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			tk.MustQuery("explain format = 'brief' " + sql).Check(testkit.Rows(output[i].Plan...))
			tk.MustQuery(sql).Check(testkit.Rows(output[i].Result...))
		}
	})
}

// explainContains scans all explain rows for a substring in the operator column.
func explainContains(rows [][]any, substr string) bool {
	for _, row := range rows {
		if strings.Contains(row[0].(string), substr) {
			return true
		}
	}
	return false
}

// joinExplainRows formats explain rows into a single string for debug output.
func joinExplainRows(rows [][]any) string {
	var sb strings.Builder
	for _, row := range rows {
		sb.WriteString(row[0].(string))
		sb.WriteByte('\n')
	}
	return sb.String()
}

func explainHasDistinctLikeAgg(rows [][]any) bool {
	for _, row := range rows {
		if len(row) < 5 {
			continue
		}
		info := fmt.Sprintf("%v", row[4])
		if strings.Contains(info, "group by:") && strings.Contains(info, "firstrow(") {
			return true
		}
	}
	return false
}

// TestCorrelateParallelApply verifies that when the correlate alternative round
// produces an Apply plan and tidb_enable_parallel_apply is ON, the Apply is
// executed with parallel concurrency. This tests the interaction between the
// correlate optimization (converting decorrelated semi-join back to Apply) and
// the parallel apply executor.
func TestCorrelateParallelApply(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int not null, b int, key(a))")
	tk.MustExec("create table t2 (a int not null, b int, key(a))")
	tk.MustExec("insert into t1 values (1,1),(2,2),(3,3),(4,4),(5,5)")
	tk.MustExec("insert into t2 values (1,10),(2,20),(3,30)")

	sql := "select * from t1 where b = 1 and a in (select a from t2)"

	// Enable correlate alternative + parallel apply.
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	tk.MustExec("set tidb_enable_parallel_apply = ON")
	tk.MustExec("set tidb_executor_concurrency = 5")

	// Verify the plan contains Apply (correlate alternative won).
	rows := tk.MustQuery("explain format = 'brief' " + sql).Rows()
	require.True(t, explainContains(rows, "Apply"),
		"with correlate alternative + parallel apply, expected Apply in plan:\n%s", joinExplainRows(rows))

	// Verify EXPLAIN ANALYZE reports Concurrency > 1 for the Apply.
	analyzeRows := tk.MustQuery("explain analyze " + sql).Rows()
	foundConcurrency := false
	for _, row := range analyzeRows {
		line := fmt.Sprintf("%v", row)
		if strings.Contains(line, "Apply") && strings.Contains(line, "Concurrency:") {
			idx := strings.Index(line, "Concurrency:")
			if idx >= 0 {
				rest := line[idx+len("Concurrency:"):]
				var n int
				if _, err := fmt.Sscanf(rest, "%d", &n); err == nil && n > 1 {
					foundConcurrency = true
				}
			}
			break
		}
	}
	require.True(t, foundConcurrency,
		"EXPLAIN ANALYZE must report Concurrency > 1 for Apply when parallel_apply is on")

	// Verify correctness: parallel + correlate must match serial + no correlate.
	tk.MustExec("set tidb_enable_parallel_apply = OFF")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = OFF")
	serialRows := tk.MustQuery(sql).Rows()

	tk.MustExec("set tidb_enable_parallel_apply = ON")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	parallelRows := tk.MustQuery(sql).Rows()

	require.Equal(t, serialRows, parallelRows,
		"correlate alternative + parallel apply must produce the same result as standard path")
}

// TestCorrelateWithCostFactors verifies that when hash/merge join cost factors
// are increased, the correlate alternative round wins and produces Apply-based
// plans with correlated index access for cases that normally choose HashJoin.
func TestCorrelateWithCostFactors(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3")
		tk.MustExec("create table t1 (a int, b int, key(a))")
		tk.MustExec("create table t2 (a int, b int, key(a))")
		tk.MustExec("create table t3 (a int, b int, key(a))")
		tk.MustExec("insert into t1 values (1,1),(2,2),(3,3)")
		tk.MustExec("insert into t2 values (1,10),(2,20)")
		tk.MustExec("insert into t3 values (10,1),(20,2)")

		// Enable the correlate rule and penalize hash/merge joins so the
		// correlate alternative (Apply with index lookup) wins the cost comparison.
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
		tk.MustExec("set tidb_opt_hash_join_cost_factor = 1000")
		tk.MustExec("set tidb_opt_merge_join_cost_factor = 1000")

		var input []string
		var output []struct {
			SQL    string
			Plan   []string
			Result []string
		}
		suite := GetCorrelateSuiteData()
		suite.LoadTestCases(t, &input, &output, cascades, caller)
		for i, sql := range input {
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' " + sql).Rows())
				output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			tk.MustQuery("explain format = 'brief' " + sql).Check(testkit.Rows(output[i].Plan...))
			tk.MustQuery(sql).Check(testkit.Rows(output[i].Result...))
		}
	})
}

func TestCorrelateLimitedSubqueryKeepsRows(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int not null, b int, key(a))")
	tk.MustExec("create table t2 (a int not null, b int, key(a))")
	tk.MustExec("insert into t1 values (1,1),(2,2),(3,3)")
	tk.MustExec("insert into t2 values (1,10),(2,20)")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans = ON")
	tk.MustExec("set tidb_opt_hash_join_cost_factor = 1000")
	tk.MustExec("set tidb_opt_merge_join_cost_factor = 1000")
	tk.MustExec("set tidb_opt_index_join_cost_factor = 1000")
	// The correlate round clones the subquery's DataSource before its stats are
	// derived; the clone's access paths must still get their ranges, or the
	// probe side becomes a TableDual and the semi join returns no rows.
	plan := tk.MustQuery("explain format = 'brief' select * from t1 where a in (select a from t2 limit 5)").Rows()
	require.True(t, explainContains(plan, "Apply"), joinExplainRows(plan))
	for _, row := range plan {
		require.NotContains(t, fmt.Sprint(row), "TableDual")
	}
	tk.MustQuery("select * from t1 where a in (select a from t2 limit 5)").Sort().Check(testkit.Rows("1 1", "2 2"))
}

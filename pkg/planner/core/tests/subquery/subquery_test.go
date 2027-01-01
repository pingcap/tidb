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

package subquery

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestCollateSubQuery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int, col varchar(100), key ix(col)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;")
	tk.MustExec("create table t1(id varchar(100)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;")
	samePlan := testkit.Rows(
		"IndexHashJoin root  inner join, inner:IndexLookUp, outer key:Column, inner key:test.t.col, equal cond:eq(Column, test.t.col)",
		"├─HashAgg(Build) root  group by:Column, funcs:firstrow(Column)->Column",
		"│ └─TableReader root  data:HashAgg",
		"│   └─HashAgg cop[tikv]  group by:cast(test.t1.id, var_string(100)), ",
		"│     └─Selection cop[tikv]  not(isnull(cast(test.t1.id, var_string(100))))",
		"│       └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo",
		"└─IndexLookUp(Probe) root  ",
		"  ├─Selection(Build) cop[tikv]  not(isnull(test.t.col))",
		"  │ └─IndexRangeScan cop[tikv] table:t, index:ix(col) range: decided by [eq(test.t.col, Column)], keep order:false, stats:pseudo",
		"  └─TableRowIDScan(Probe) cop[tikv] table:t keep order:false, stats:pseudo")
	tk.MustQuery(`explain format="plan_tree" select * from t use index(ix) where col in (select cast(id as char) from t1);`).
		Check(samePlan)
	tk.MustExec(`set collation_connection='utf8_bin';`)
	tk.MustQuery(`explain format="plan_tree" select * from t use index(ix) where col in (select cast(id as char) from t1);`).
		Check(samePlan)
	tk.MustExec(`set collation_connection='latin1_bin';`)
	tk.MustQuery(`explain format="plan_tree" select * from t use index(ix) where col in (select cast(id as char) from t1);`).
		Check(samePlan)
}

func TestInSubqueryRewrite(t *testing.T) {
	store := testkit.CreateMockStore(t)
	newTestKit := func(t *testing.T) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		return tk
	}
	setup := newTestKit(t)
	setup.MustExec("create table t_outer (id int)")
	setup.MustExec("insert into t_outer values (1), (2), (3), (4)")

	t.Run("deduplicate outer handles", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table matches (k varchar(10)) charset utf8 collate utf8_unicode_ci")
		tk.MustExec("insert into matches values ('A'), ('A'), (null)")
		tk.MustExec("create table indexed_outer (id bigint primary key clustered, k varchar(10), key(k)) charset utf8mb4 collate utf8mb4_0900_ai_ci")
		tk.MustExec("insert into indexed_outer values (1, 'A'), (2, 'A'), (3, null), (4, 'B')")
		query := "select /*+ inl_join(indexed_outer) */ id from indexed_outer where k in (select k from matches)"
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=off, tidb_opt_enable_semi_join_rewrite=off")
		tk.MustExec("set tidb_opt_insubq_to_join_and_agg=off")
		tk.MustQuery("explain format='brief' " + query).CheckContain("semi join")
		tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2"))

		tk.MustExec("set tidb_opt_insubq_to_join_and_agg=on")
		plan := tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("group by:test.indexed_outer.id")
		plan.CheckContain("IndexJoin")
		plan.CheckContain("table:indexed_outer, index:k(k)")
		tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2"))

		// Both binary strings match each outer row under the IN collation.
		tk.MustExec("create table distinct_bytes (k varchar(10) collate utf8mb4_bin not null)")
		tk.MustExec("insert into distinct_bytes values ('A'), ('a')")
		tk.MustQuery("select id from indexed_outer where k collate utf8mb4_general_ci in (select k from distinct_bytes)").
			Sort().Check(testkit.Rows("1", "2"))

		// The derived table projects away both components of its clustered handle.
		tk.MustExec("create table composite_outer (a int, b int, k varchar(10), primary key(a,b) clustered) charset utf8mb4 collate utf8mb4_0900_ai_ci")
		tk.MustExec("insert into composite_outer values (1,1,'A'), (1,2,'A'), (2,1,'A')")
		query = "select d.* from (select k from composite_outer where a>0) d where k in (select k from matches)"
		tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.composite_outer.a, test.composite_outer.b")
		tk.MustQuery(query).Check(testkit.Rows("A", "A", "A"))

		// Read committed rows and a dirty row through UnionScan, using the hidden rowid.
		tk.MustExec("create table heap_outer (k varchar(10)) charset utf8mb4 collate utf8mb4_0900_ai_ci")
		tk.MustExec("insert into heap_outer values ('A'), ('A')")
		tk.MustExec("begin")
		tk.MustExec("insert into heap_outer values ('A')")
		query = "select d.* from (select k from heap_outer) d where k in (select k from matches)"
		plan = tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("UnionScan")
		plan.CheckContain("group by:test.heap_outer._tidb_rowid")
		tk.MustQuery(query).Check(testkit.Rows("A", "A", "A"))
		tk.MustExec("rollback")

		// UNION ALL can produce more than one outer row with the same source handle.
		query = "select d.id from (select * from indexed_outer union all select * from indexed_outer) d where k in (select k from matches)"
		tk.MustQuery(query).Sort().Check(testkit.Rows("1", "1", "2", "2"))
	})

	t.Run("volatile RHS predicates", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("set tidb_executor_concurrency=1")
		tk.MustExec("create table rand_outer (id int primary key clustered, k varchar(8) collate utf8mb4_general_ci)")
		tk.MustExec("create table rand_rhs (id int, k varchar(8) collate utf8mb4_general_ci)")
		tk.MustExec("create table rand_filter (p int)")
		tk.MustExec("insert into rand_outer values (1,'a'), (2,'a')")
		tk.MustExec("insert into rand_rhs values (1,'a')")
		tk.MustExec("insert into rand_filter values (1), (2), (3)")
		tk.MustExec("analyze table rand_outer, rand_rhs, rand_filter")

		// RAND(9) rejects the only RHS match on its first call. Joining the
		// two outer rows first gives the predicate a second call that passes.
		for _, rhs := range []string{
			"select r.k from rand_rhs r join rand_filter f on f.p = r.id where rand(9) > 0.5",
			"select r.k from rand_filter f left join rand_rhs r on f.p = r.id and rand(9) > 0.5",
			"select r.k from rand_filter f left join rand_rhs r on f.p = r.id and rand(9) > 0.5 where f.p >= 1",
			"select k from (select r.k, rand(9) as v from rand_rhs r join rand_filter f on f.p = r.id) d where v > 0.5",
		} {
			query := "select id from rand_outer where k in (" + rhs + ")"
			tk.MustQuery(query).Check(testkit.Rows())
			tk.MustQuery("explain format='brief' " + query).CheckContain("semi join")
		}

		// Grouping the integer key on the RHS already keeps the predicate below DISTINCT.
		query := "select id from rand_outer where id in (select r.id from rand_rhs r join rand_filter f on f.p = r.id where rand(9) > 0.5)"
		tk.MustQuery(query).Check(testkit.Rows())
		tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.rand_rhs.id")

		// An unused expression in a derived table does not participate in the IN comparison.
		query = "select id from rand_outer where k in (select k from (select id, k, rand(9) as unused from rand_rhs) d where id = 1)"
		tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.rand_outer.id")
		tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2"))

		// The first IN can request a correlate round for the entire UNION.
		// The second IN must still evaluate RAND only once for its single RHS match.
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=on, tidb_mem_quota_apply_cache=0")
		tk.MustQuery(`select 0, id from rand_outer where k in
			(select r.k from rand_rhs r join rand_filter f on f.p=r.id where f.p>=1)
			union all select 1, id from rand_outer where k in
			(select r.k from rand_rhs r join rand_filter f on f.p=r.id where rand(9)>0.5)`).
			Sort().Check(testkit.Rows("0 1", "0 2"))
	})

	t.Run("reverse index lookup", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table items (id bigint primary key clustered, uuid varchar(36) not null unique) charset utf8mb4 collate utf8mb4_0900_ai_ci")
		tk.MustExec("insert into items with recursive nums(n) as (select 1 union all select n+1 from nums where n<900) select n, concat('v',n) from nums")
		tk.MustExec("create table projects (id bigint primary key, uuid char(36) not null unique) charset utf8 collate utf8_unicode_ci")
		tk.MustExec("insert into projects values (1,'v10'), (2,'v20')")
		tk.MustExec("create table members (pid bigint, uid bigint, key(uid))")
		tk.MustExec("insert into members values (1,4242), (1,4242), (2,4242), (2,1)")
		tk.MustExec("analyze table items, projects, members")
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=off, tidb_opt_enable_semi_join_rewrite=off")
		query := "select id from items where uuid in (select p.uuid from projects p join members m on m.pid=p.id where m.uid=4242)"
		plan := tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("group by:test.items.id")
		plan.CheckContain("outer key:test.projects.uuid, inner key:test.items.uuid")
		plan.CheckContain("range: decided by [eq(test.items.uuid, test.projects.uuid)]")
		tk.MustQuery(query).Sort().Check(testkit.Rows("10", "20"))
	})

	t.Run("converted keys", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table t_inner (a blob, b int)")
		tk.MustExec("insert into t_inner values ('x', 1), ('y', 1), ('z', 1)")

		tk.MustQuery("select count(*) from t_outer where 0 in (select a from t_inner)").Check(testkit.Rows("4"))
		tk.MustQuery("select count(*) from t_outer where (0, 1) in (select a, b from t_inner)").Check(testkit.Rows("4"))
		tk.MustQuery("select id from t_outer where (id, 0) in (select b, a from t_inner)").Check(testkit.Rows("1"))

		tk.MustExec("delete from t_inner")
		tk.MustExec("insert into t_inner values ('2', 2), ('02', 2)")
		query := "select id from t_outer where (id, id) in (select a, b from t_inner)"
		tk.MustQuery(query).Check(testkit.Rows("2"))
		// The join sees the projected RHS key. Its cast is below DISTINCT.
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("set tidb_opt_insubq_to_join_and_agg = 0")
		tk.MustQuery(query).Check(testkit.Rows("2"))
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1105 Implicit type or collation conversion on join keys (test.t_outer.id = test.t_inner.a) may make indexes unusable"))
		tk.MustExec("set tidb_opt_insubq_to_join_and_agg = default")

		tk.MustExec("delete from t_inner")
		tk.MustExec("insert into t_inner values ('x', 1)")
		for _, predicate := range []string{"id in (select a from t_inner)", "(id, 1) in (select a, b from t_inner)"} {
			tk.MustQuery("select id from t_outer where " + predicate).Check(testkit.Rows())
			tk.MustQuery("show warnings").CheckAt([]int{0, 1}, testkit.Rows("Warning 1292"))
		}
	})

	t.Run("USING column binding", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table a (x int)")
		tk.MustExec("create table b (x int)")
		tk.MustExec("create table c (k int)")
		tk.MustExec("insert into a values (1)")
		tk.MustExec("insert into b values (1)")
		tk.MustExec("insert into c values (0)")
		// The qualified b.x belongs to the USING join in the inner query block.
		tk.MustQuery(`select (select b.x from a join b using (x)
			where floor(rand()) in (select k from c) limit 1) from (select 99 as x) b`).Check(testkit.Rows("1"))
	})

	t.Run("volatile tuple operand", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table lhs (x int)")
		tk.MustExec("create table rhs (j int)")
		tk.MustExec("insert into lhs values (42)")
		tk.MustExec("insert into rhs values (2)")
		// Both tuple elements refer to the same k and FLOOR(RAND()) is always zero.
		tk.MustQuery(`select x from (select x, ceil(rand(1)*2) as k from lhs) d
			where (k+floor(rand(10)), k+floor(rand(1))) in (select j-1, j from rhs)`).Check(testkit.Rows())
		tk.MustQuery(`explain format='brief' select x from (select x, ceil(rand(1)*2) as k from lhs) d
			where (k,k) in (select j-1, j from rhs)`).CheckContain("semi join")
	})

	t.Run("query block hints", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table l (id int primary key, k int, x int)")
		tk.MustExec("create table r (k int, s blob, s2 blob, key(k))")
		// Comparing x with s adds a projection inside the subquery.
		query := "explain format='brief' select /*+ INL_JOIN(r@%s) */ id from l where (k,x) in (select k,s from r)"
		tk.MustQuery(fmt.Sprintf(query, "sel_2")).CheckContain("IndexRangeScan")
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery(fmt.Sprintf(query, "sel_1"))
		tk.MustQuery("show warnings").CheckAt([]int{1}, testkit.Rows("1815"))

		// Even if both keys are cast, the RHS still belongs to r.
		tk.MustQuery(`explain format='brief' select /*+ MERGE_JOIN(r@sel_2) */ id from l
			where (k,x) in (select s,s2 from r)`).CheckContain("MergeJoin")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		// Casting hint_src.s must not make a multi-table RHS match a hint on r alone.
		tk.MustExec("create table hint_src (k int, s blob)")
		tk.MustQuery(`explain format='brief' select /*+ MERGE_JOIN(r@sel_2) */ id from l
			where (l.k,l.x) in (select r.k,hint_src.s from r join hint_src on r.k=hint_src.k)`)
		tk.MustQuery("show warnings").CheckAt([]int{1}, testkit.Rows("1815"))
	})

	t.Run("UTC timestamp lookup", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("set time_zone='+00:00'")
		tk.MustExec("create table ts_lookup (id int, ts timestamp not null, key(ts))")
		tk.MustExec("create table ts_probe (ts timestamp primary key)")
		query := "select /*+ INL_JOIN(ts_lookup) */ id from ts_lookup where ts in (select ts from ts_probe)"
		tk.MustQuery("explain format='brief' " + query).CheckContain("IndexRangeScan")
	})

	t.Run("volatile projections", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table seq_input (a blob, b int)")
		tk.MustExec("insert into seq_input values ('1', 1), ('1', 1)")
		query := "select id from t_outer where id in (select b from (select b, rand() as unused from seq_input) d)"
		tk.MustQuery("explain format='brief' " + query).CheckContain("inner join")
		tk.MustQuery(query).Check(testkit.Rows("1"))
		for _, predicate := range []string{
			"id in (select if(mod(nextval(seq), 3) = 0, cast('2' as binary), a) from seq_input)",
			"(id, 1) in (select if(mod(nextval(seq), 3) = 0, cast('2' as binary), a), b from seq_input)",
		} {
			tk.MustExec("create sequence seq")
			tk.MustQuery("select id from t_outer where " + predicate).Check(testkit.Rows("1"))
			tk.MustQuery("select lastval(seq)").Check(testkit.Rows("2"))
			tk.MustExec("drop sequence seq")
		}

		// A constant IN operand can push the comparison below DISTINCT.
		tk.MustExec("create table seq_rhs (a varchar(5) collate utf8mb4_bin)")
		tk.MustExec("insert into seq_rhs values ('1'), ('1'), ('1'), ('1')")
		for _, predicate := range []string{
			"1 in (select if(mod(nextval(seq), 3) = 0, '2', a) from seq_rhs)",
			"(1, id) in (select k, 1 from (select if(mod(nextval(seq), 3) = 0, '2', a) as k from seq_rhs) d)",
		} {
			tk.MustExec("create sequence seq")
			tk.MustQuery("select id from t_outer where id = 1 and " + predicate).Check(testkit.Rows("1"))
			tk.MustQuery("select lastval(seq)").Check(testkit.Rows("4"))
			tk.MustExec("drop sequence seq")
		}
	})

	t.Run("JSON and vector keys", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table vectors (s varchar(20))")
		tk.MustExec("insert into vectors values ('[0]'), ('[-1e-60]')")
		tk.MustQuery("select count(*) from (select 1) o where vec_from_text('[0]') in (select s from vectors)").Check(testkit.Rows("1"))

		// DISTINCT cannot reproduce approximate JSON equality or vector signed-zero equality.
		tk.MustExec("create table special_keys (j json, v vector(1))")
		for _, col := range []string{"j", "v"} {
			query := "select " + col + " from special_keys where " + col + " in (select " + col + " from special_keys)"
			tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.special_keys._tidb_rowid")
		}
	})

	t.Run("DECIMAL scale", func(t *testing.T) {
		tk := newTestKit(t)
		// ROUND with a per-row scale produces equal decimal values represented as 1 and 1.0.
		tk.MustExec("create table dec_inner (n decimal(10,3), k int)")
		tk.MustExec("insert into dec_inner values (1.000, 0), (1.000, 1)")
		// Binary literals pass the collation check so these cases exercise DECIMAL grouping.
		for _, predicate := range []string{
			"_binary'1' in (select round(n,k) from dec_inner)",
			"(1, _binary'1') in (select 1, v from (select round(n,k) as v from dec_inner) d)",
		} {
			tk.MustQuery("select id from t_outer where id = 1 and " + predicate).Check(testkit.Rows("1"))
		}
		tk.MustQuery("explain format='brief' select id from t_outer where id in (select n from dec_inner)").CheckContain("inner join")
		// The CTE inherits n's column ID, but its recursive rows have different scales.
		tk.MustQuery(`with recursive c(v,k) as (
			select n,k from dec_inner where k=0
			union all select round(v,k), k+1 from c where k<2
		) select id from t_outer where id in (select v from c)`).Check(testkit.Rows("1"))
	})

	t.Run("ENUM SET BIT and YEAR", func(t *testing.T) {
		tk := newTestKit(t)
		// Stored ordinals and narrow integer types need their original comparison.
		tk.MustExec("create table labels (e enum('a','b'), s set('a','b'), b bit(8), y year)")
		for _, col := range []string{"e", "s", "b", "y"} {
			query := "select id from t_outer where id in (select " + col + " from labels)"
			tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.t_outer._tidb_rowid")
		}
	})

	t.Run("explicit collation", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table coll_outer (s varchar(10) collate utf8mb4_bin)")
		tk.MustExec("insert into coll_outer values ('a')")
		tk.MustExec("create table coll_inner (a blob, b varchar(10) collate utf8mb4_bin)")
		tk.MustExec("insert into coll_inner values ('x', 'A')")

		tk.MustQuery("select s from coll_outer where (0, s) in (select a, b collate utf8mb4_general_ci from coll_inner)").Check(testkit.Rows("a"))
		tk.MustQuery("select s from coll_outer where (0, s) in (select a, b from coll_inner)").Check(testkit.Rows())
	})

	t.Run("incompatible collations", func(t *testing.T) {
		tk := newTestKit(t)
		tk.MustExec("create table o (s varchar(10) collate utf8mb4_bin)")
		tk.MustExec("create table t (b varchar(10) collate utf8mb4_bin)")
		tk.MustExec("create table t2 (b varchar(10) collate utf8mb4_general_ci)")
		tk.MustExec("insert into o values ('a')")
		tk.MustExec("insert into t values ('A'), ('a')")
		tk.MustExec("insert into t2 values ('A'), ('a'), ('b')")

		tk.MustQuery("select count(*) from o where (1, s collate utf8mb4_general_ci) in (select 1, b from t)").Check(testkit.Rows("1"))
		tk.MustQuery("select count(*) from o where (1, s) in (select 1, b from t2)").Check(testkit.Rows("1"))
		tk.MustQuery("explain format='brief' select * from o where (1, s) in (select 1, b from t2)").CheckContain("group by:test.o._tidb_rowid")

		tk.MustExec("create table pad_o (s varchar(10)) charset utf8mb4 collate utf8mb4_0900_ai_ci")
		tk.MustExec("create table pad_i (s varchar(10)) charset utf8 collate utf8_unicode_ci")
		tk.MustExec("insert into pad_o values ('a'), ('a ')")
		tk.MustExec("insert into pad_i values ('a'), ('a ')")
		tk.MustQuery("select concat('[', s, ']') from pad_o where s in (select s from pad_i) order by 1").Check(testkit.Rows("[a ]", "[a]"))
		tk.MustQuery("explain format='brief' select * from pad_o where s in (select s from pad_i)").CheckContain("group by:test.pad_o._tidb_rowid")

		// A malformed probe can match different sort keys. The single outer row
		// must appear exactly once if any comparison matches.
		const probe = "(_utf8mb4 0xff collate utf8mb4_general_ci)"
		expected := tk.MustQuery("select exists(select 1 from t2 where " + probe + " = b)").Rows()
		tk.MustQuery("select count(*) from o where " + probe + " in (select b from t2)").Check(expected)

		// Keep the original EQ and group matches by the outer handle.
		plan := tk.MustQuery("explain format='brief' select b from t2 where b in (select b from t2)")
		plan.CheckContain("group by:test.t2._tidb_rowid")
		plan.CheckContain("equal:[eq(")

		// Correlated index lookups can stop at the first match even when DISTINCT is unsafe.
		tk.MustExec("create table probe (s varchar(10) collate utf8mb4_general_ci not null, f int, key(s))")
		tk.MustExec("insert into probe values ('a', 1), ('A', 2), ('b', 2)")
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans = on")
		query := "select s from probe where f = 1 and s in (select s from probe)"
		plan = tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("Apply")
		plan.CheckContain("Limit")
		tk.MustQuery(query).Check(testkit.Rows("a"))

		// Re-evaluating volatile operands per outer row could change their results.
		for _, predicate := range []string{
			"(s, rand()) in (select b, 1 from t2)",
			"s in (select if(rand() < 0.5, b, 'x') from t2)",
		} {
			tk.MustQuery("explain format='brief' select s from probe where " + predicate)
			require.False(t, tk.Session().GetSessionVars().StmtCtx.AlternativeLogicalPlanPreferCorrelate, predicate)
		}
	})
}

func TestSemiJoinRewriteDistinctKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table l (k varchar(10) collate utf8mb4_bin)")
	tk.MustExec("create table r (k varchar(10) collate utf8mb4_general_ci)")
	tk.MustExec("insert into l values ('A'), ('a'), ('a'), ('b')")
	tk.MustExec("insert into r values ('A'), ('a'), ('a')")
	// GROUP BY r.k merges 'A' and 'a', but the binary comparison needs both.
	for _, tc := range []struct {
		name    string
		enabled string
		query   string
	}{
		{"exists with hint", "off", "select k from l where exists (select /*+ semi_join_rewrite() */ 1 from r where r.k=l.k)"},
		{"in with session variable", "on", "select k from l where k in (select k from r)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_opt_enable_alternative_logical_plans=off, tidb_opt_insubq_to_join_and_agg=off")
			tk.MustExec("set tidb_opt_enable_semi_join_rewrite=" + tc.enabled)
			tk.MustQuery(tc.query).Sort().Check(testkit.Rows("A", "a", "a"))
			plan := tk.MustQuery("explain format='brief' " + tc.query)
			plan.CheckContain("inner join")
			plan.CheckContain("group by:test.l._tidb_rowid")
			tk.MustQuery("show warnings").Check(testkit.Rows())
		})
	}
	tk.MustExec("set tidb_opt_enable_semi_join_rewrite=off, tidb_opt_enable_alternative_logical_plans=off")
	tk.MustExec("create table r_bin like l")
	tk.MustExec("insert into r_bin select k from l")
	query := "select k from l where exists (select /*+ semi_join_rewrite() */ 1 from r_bin where r_bin.k=l.k)"
	plan := tk.MustQuery("explain format='brief' " + query)
	plan.CheckContain("inner join")
	plan.CheckContain("group by:test.r_bin.k")
	tk.MustQuery(query).Sort().Check(testkit.Rows("A", "a", "a", "b"))

	// Both components of the clustered handle were pruned from the derived table.
	tk.MustExec("create table c (a int, b int, k varchar(10) collate utf8mb4_bin, primary key(a,b) clustered)")
	tk.MustExec("insert into c values (1,1,'a'), (1,2,'a'), (2,1,'a')")
	query = "select d.* from (select k from c) d where exists (select /*+ semi_join_rewrite() */ 1 from r where r.k=d.k)"
	tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.c.a, test.c.b")
	tk.MustQuery(query).Check(testkit.Rows("a", "a", "a"))

	// A secondary filter on the inner table still applies before deduplication.
	tk.MustExec("create table ci (id bigint primary key clustered, k varchar(10) collate utf8mb4_general_ci)")
	tk.MustExec("insert into r values ('b')")
	tk.MustExec("insert into ci values (1,'A'), (2,'a'), (3,'b')")
	query = "select k from ci where exists (select /*+ semi_join_rewrite() */ 1 from r where r.k=ci.k and r.k <> 'b')"
	tk.MustQuery("explain format='brief' " + query).CheckContain("group by:test.ci.id")
	tk.MustQuery(query).Sort().Check(testkit.Rows("A", "a"))

	// A string handle cannot establish row identity under the grouping rules.
	tk.MustExec("create table s (k varchar(10) collate utf8mb4_bin primary key clustered)")
	tk.MustExec("insert into s values ('A'), ('a')")
	query = "select k from s where exists (select /*+ semi_join_rewrite() */ 1 from r where r.k=s.k)"
	tk.MustQuery("explain format='brief' " + query).CheckContain("semi join")
	tk.MustQuery("show warnings").CheckAt([]int{1}, testkit.Rows("1815"))
	tk.MustQuery(query).Sort().Check(testkit.Rows("A", "a"))

	// Byte-identical inner keys are merged before the join. Keys that are only
	// equal under the collation stay separate, so the outer handle is still grouped.
	tk.MustExec("create table bl (id int primary key, k varchar(10) collate utf8mb4_general_ci, k2 varchar(10) collate utf8mb4_unicode_ci, n int, key(k))")
	tk.MustExec("create table br (k varchar(10) collate utf8mb4_general_ci, k2 varchar(10) collate utf8mb4_unicode_ci, n int, key(k))")
	tk.MustExec("insert into bl values (1,'hot','x',1), (2,'HOT ','X',2), (3,'cold','x',3), (4,null,'x',4), (5,'hot',null,5)")
	tk.MustExec("insert into br values ('hot','x',1), ('hot','x',1), ('Hot','x',2), ('hot ','X ',3), ('hot',null,4), (null,'x',5), (null,'x',5)")
	for _, tc := range []struct {
		where    string
		groupBy  string
		joinRows string
		rows     []string
	}{
		// 'hot', 'Hot' and 'hot ' remain, for each of the three matching outer rows.
		{"r.k=bl.k", "hex(test.br.k)", "9", []string{"1", "2", "5"}},
		{"r.k<=>bl.k", "hex(test.br.k)", "10", []string{"1", "2", "4", "5"}},
		{"r.k=bl.k and r.k2=bl.k2", "hex(test.br.k2)", "6", []string{"1", "2"}},
		{"r.k=bl.k and r.n=bl.n", "hex(test.br.k)", "", []string{"1", "2"}},
		{"r.k=bl.k and r.n>1", "hex(test.br.k)", "9", []string{"1", "2", "5"}},
	} {
		query = "select id from bl where exists (select /*+ semi_join_rewrite() */ 1 from br r where " + tc.where + ")"
		plan = tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("inner join")
		plan.CheckContain("group by:test.bl.id")
		plan.CheckContain(tc.groupBy)
		tk.MustQuery(query).Sort().Check(testkit.Rows(tc.rows...))
		tk.MustQuery(strings.Replace(query, "/*+ semi_join_rewrite() */ ", "", 1)).Sort().Check(testkit.Rows(tc.rows...))
		if tc.joinRows != "" {
			found := false
			for _, row := range tk.MustQuery("explain analyze " + query).Rows() {
				if strings.Contains(row[0].(string), "Join") {
					require.Equal(t, tc.joinRows, row[2], tc.where)
					found = true
				}
			}
			require.True(t, found, tc.where)
		}
	}

	// The byte keys of values longer in bytes than the column length are not truncated.
	tk.MustExec("insert into bl values (6,'ééééé1','x',6)")
	tk.MustExec("insert into br values ('ééééé1','x',6)")
	query = "select id from bl where exists (select /*+ semi_join_rewrite() */ 1 from br r where r.k=bl.k)"
	tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2", "5", "6"))
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec("delete from bl where id=6")

	// Rules that push the grouping below a projection rebuild its expressions. The
	// byte keys must stay complete, or values that the join tells apart are merged.
	tk.MustExec("create table pl (id int primary key, k varchar(10) collate utf8mb4_bin)")
	tk.MustExec("create table pr (k varchar(10) collate utf8mb4_general_ci)")
	tk.MustExec("insert into pl values (1,'éééééa'), (2,'éééééA')")
	tk.MustExec("insert into pr values ('éééééa'), ('éééééA')")
	for _, pushDown := range []string{"off", "on"} {
		tk.MustExec("set tidb_opt_agg_push_down=" + pushDown)
		query = "select count(*) from pl where exists (select /*+ semi_join_rewrite() */ 1 from (select concat(k) k from pr) d where d.k=pl.k)"
		tk.MustQuery(query).Check(testkit.Rows("2"))
		tk.MustQuery(strings.Replace(query, "/*+ semi_join_rewrite() */ ", "", 1)).Check(testkit.Rows("2"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
	}
	tk.MustExec("set tidb_opt_agg_push_down=off")

	// A correlated non-equality condition still blocks the rewrite.
	query = "select id from bl where exists (select /*+ semi_join_rewrite() */ 1 from br r where r.k=bl.k and r.n>bl.n)"
	tk.MustQuery("explain format='brief' " + query).CheckContain("semi join")
	tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2"))

	// The collation matches this malformed probe with every inner key, so the
	// outer handle must still be grouped to return each row once.
	// Without an index on k, the probe is evaluated by comparison.
	tk.MustExec("create table bn (k varchar(10) collate utf8mb4_general_ci)")
	tk.MustExec("insert into bn select k from br")
	probe := "(_utf8mb4 0xff collate utf8mb4_general_ci)"
	query = "select id from bl where " + probe + " in (select /*+ semi_join_rewrite() */ k from bn)"
	tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2", "3", "4", "5"))
}

func TestScalarInSubqueryPreservesNull(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1(a int)")
	tk.MustExec("create table t2(a int)")
	tk.MustExec("insert into t1 values (null), (1), (2)")
	tk.MustExec("insert into t2 values (1), (null)")

	// Aggregate arguments are rewritten separately from their parent aggregate.
	// A preceding WHERE must not make their observable NULL results become FALSE.
	for _, query := range []string{
		"select count(a in (select a from t2)) from t1",
		"select count(a in (select a from t2)) from t1 where 1=1",
		"select count(((a in (select a from t2)))) from t1 where 1=1",
		"select count(a in (select a from t2) and true) from t1 where 1=1",
		"select count(a in (select a from t2) or false) from t1 where 1=1",
		"select count(a not in (select a from t2)) from t1 where 1=1",
		"select count((a, a) in (select a, a from t2)) from t1 where 1=1",
		"select count(a in (select a from t2)) from t1 where a is null or a > 0 having count(a in (select a from t2)) = 1",
		"select (select count(a in (select a from t2)) from t1 where 1=1)",
	} {
		tk.MustQuery(query).Check(testkit.Rows("1"))
	}
	tk.MustQuery("select count(a in (select a from t2) or a = 2) from t1 where 1=1").Check(testkit.Rows("2"))
	tk.MustQuery("select a, a in (select a from t2) from t1 where 1=1").Sort().Check(testkit.Rows("1 1", "2 <nil>", "<nil> <nil>"))

	// Real filter roots must still be eligible for the OR+IN hash join rewrite.
	for _, query := range []string{
		"select a from t1 where a = 2 or a in (select a from t2)",
		"select a from t1 group by a having a = 2 or a in (select a from t2)",
	} {
		tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2"))
		plan := tk.MustQuery("explain format='plan_tree' " + query)
		plan.CheckContain("HashJoin")
		plan.CheckContain("equal:[eq(test.t1.a, test.t2.a)]")
	}

	// FALSE is a non-NULL aggregate argument, including when the RHS is empty.
	tk.MustExec("delete from t2 where a is null")
	tk.MustQuery("select count(a in (select a from t2)) from t1 where 1=1").Check(testkit.Rows("2"))
	tk.MustExec("delete from t2")
	tk.MustQuery("select count(a in (select a from t2)) from t1 where 1=1").Check(testkit.Rows("3"))
}

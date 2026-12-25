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
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// issue: 72585
func TestOrderByTrimmedAfterUniqueKey(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t_int, t_uk, t_uk_null, t_partial, t_str, t_comp, t_nc, t_part, t_part_uk, t_lazy, t_vg")
		tk.MustExec("create table t_int (c0 int primary key, c1 int not null)")
		tk.MustExec("create table t_uk (id int primary key, u int not null, c1 int not null, unique key uu(u))")
		tk.MustExec("create table t_uk_null (id int primary key, u int, c1 int not null, unique key uu(u))")
		tk.MustExec("create table t_partial (id int primary key, u int not null, c1 int not null, unique key pu(u) where c1 > 0)")
		tk.MustExec("create table t_str (k varchar(20) primary key clustered, c1 int not null)")
		tk.MustExec("create table t_comp (a int, b int, c1 int not null, primary key (a, b) clustered)")
		tk.MustExec("create table t_nc (c0 int primary key nonclustered, c1 int not null)")
		tk.MustExec("create table t_part (id int primary key, c1 int not null) partition by hash(id) partitions 4")
		tk.MustExec("create table t_part_uk (id int, u int not null, c1 int not null, primary key (id, u) nonclustered, unique key uu(u)) partition by hash(u) partitions 4")
		tk.MustExec("create table t_lazy (id int primary key, u int not null, c1 int not null, unique key uu(u))")
		tk.MustExec("create table t_vg (id int primary key, u int not null, g int as (u + 1) virtual not null, c1 int not null, unique key ug(g))")
		// The key ascends while c1 descends, so a sort that wrongly used c1 would show up in the rows.
		tk.MustExec("insert into t_int values (1, 30), (2, 20), (3, 10)")
		tk.MustExec("insert into t_nc values (1, 30), (2, 20), (3, 10)")
		for _, tbl := range []string{"t_uk", "t_uk_null", "t_partial"} {
			tk.MustExec("insert into " + tbl + " values (1, 1, 30), (2, 2, 20), (3, 3, 10)")
		}
		tk.MustExec("insert into t_str values ('a', 30), ('b', 20), ('c', 10)")
		tk.MustExec("insert into t_comp values (1, 1, 30), (1, 2, 20), (2, 1, 10)")
		tk.MustExec("insert into t_part values (1, 99), (2, 98), (3, 97), (4, 96), (5, 95), (6, 94), (7, 93), (8, 92)")

		// The sort items after a NOT NULL unique key are redundant, so the scan keeps order instead of a TopN.
		for _, c := range []struct {
			sql  string
			rows [][]any
		}{
			{"select c0 from t_int order by c0, c1 limit 1", testkit.Rows("1")},
			{"select c0 from t_int order by c0 desc, c1 limit 1", testkit.Rows("3")},
			{"select u from t_uk order by u, c1 limit 1", testkit.Rows("1")},
			{"select k from t_str order by k, c1 limit 1", testkit.Rows("a")},
			{"select a, b from t_comp order by a, b, c1 limit 1", testkit.Rows("1 1")},
			{"select c0 from t_nc order by c0, c1 limit 1", testkit.Rows("1")},
		} {
			plan := tk.MustQuery("explain format = 'plan_tree' " + c.sql).Rows()
			require.True(t, explainHas(plan, "keep order:true"), "%s: expected keep order:true", c.sql)
			require.False(t, explainHas(plan, "TopN"), "%s: unexpected TopN", c.sql)
			tk.MustQuery(c.sql).Check(c.rows)
		}

		noLimit := "select * from t_int order by c0, c1"
		plan := tk.MustQuery("explain format = 'plan_tree' " + noLimit).Rows()
		require.True(t, explainHas(plan, "keep order:true"), "expected keep order:true without LIMIT")
		require.False(t, explainHas(plan, "Sort"), "unexpected Sort without LIMIT")
		tk.MustQuery(noLimit).Check(testkit.Rows("1 30", "2 20", "3 10"))

		// A window's own ORDER BY is trimmed too, with no outer ORDER BY in the query.
		window := "select c0, row_number() over (order by c0, c1) from t_int"
		plan = tk.MustQuery("explain format = 'plan_tree' " + window).Rows()
		require.True(t, explainHas(plan, "keep order:true"), "expected keep order:true for a window")
		require.False(t, explainHas(plan, "Sort"), "unexpected Sort for a window")
		tk.MustQuery(window).Check(testkit.Rows("1 1", "2 2", "3 3"))

		// Under READ COMMITTED a secondary unique index may have been dropped after the schema was
		// loaded, so only the primary key that holds the rows is trusted.
		tk.MustExec("set @@tx_isolation = 'READ-COMMITTED'")
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select u from t_uk order by u, c1 limit 1").Rows(), "TopN"),
			"expected TopN for a secondary unique key under READ COMMITTED")
		require.False(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select c0 from t_int order by c0, c1 limit 1").Rows(), "TopN"),
			"unexpected TopN for the handle under READ COMMITTED")
		tk.MustExec("set @@tx_isolation = 'REPEATABLE-READ'")

		// A nullable or partial unique index allows ties on its columns, and a non-key first item
		// doesn't fix the order, so these still need the sort.
		for _, sql := range []string{
			"select u from t_uk_null order by u, c1 limit 1",
			"select u from t_partial order by u, c1 limit 1",
			"select c0 from t_int order by c1, c0 limit 1",
		} {
			require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' "+sql).Rows(), "TopN"),
				"%s: expected TopN", sql)
		}

		tk.MustExec("prepare st from 'select c0 from t_int order by c0, c1 limit ?'")
		tk.MustExec("set @n = 2")
		tk.MustQuery("execute st using @n").Check(testkit.Rows("1", "2"))
		tk.MustQuery("execute st using @n").Check(testkit.Rows("1", "2"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

		// Partitioned tables: a global-handle scan and a per-partition unique index both keep order and merge.
		tk.MustExec("insert into t_part_uk values (1, 1, 30), (2, 2, 20), (3, 3, 10), (4, 4, 5), (5, 5, 1)")
		for _, c := range []struct {
			sql  string
			rows [][]any
		}{
			{"select id from t_part order by id, c1 limit 2", testkit.Rows("1", "2")},
			{"select u from t_part_uk use index (uu) order by u, c1 limit 3", testkit.Rows("1", "2", "3")},
		} {
			plan := tk.MustQuery("explain format = 'plan_tree' " + c.sql).Rows()
			require.False(t, explainHas(plan, "TopN"), "%s: unexpected TopN: %v", c.sql, plan)
			tk.MustQuery(c.sql).Check(c.rows)
		}

		// FOR UPDATE reads at the for-update ts, so a secondary unique key isn't trusted, but the handle is.
		tk.MustExec("begin")
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select u from t_uk order by u, c1 limit 1 for update").Rows(), "TopN"),
			"expected TopN for a secondary unique key under FOR UPDATE")
		require.False(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select c0 from t_int order by c0, c1 limit 1 for update").Rows(), "TopN"),
			"unexpected TopN for the handle under FOR UPDATE")
		tk.MustQuery("select u from t_uk order by u, c1 limit 1 for update").Check(testkit.Rows("1"))
		tk.MustExec("rollback")

		// FOR SHARE with lock promotion reads at the for-update ts too.
		tk.MustExec("set @@tidb_enable_shared_lock_promotion = on")
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select u from t_uk order by u, c1 limit 1 for share").Rows(), "TopN"),
			"expected TopN for a secondary unique key under FOR SHARE with lock promotion")
		tk.MustExec("set @@tidb_enable_shared_lock_promotion = default")

		// With noop functions on and no promotion, FOR SHARE in a pessimistic transaction still reads at the for-update ts.
		tk.MustExec("set @@tidb_enable_noop_functions = on")
		tk.MustExec("begin pessimistic")
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select u from t_uk order by u, c1 limit 1 for share").Rows(), "TopN"),
			"expected TopN for a secondary unique key under FOR SHARE with noop functions")
		tk.MustExec("rollback")
		tk.MustExec("set @@tidb_enable_noop_functions = default")

		// SKIP LOCKED reads at the for-update ts as well, so a secondary unique key isn't trusted for them either.
		tk.MustExec("begin pessimistic")
		for _, lock := range []string{"for update skip locked", "for share skip locked"} {
			sql := "select id from t_uk order by u, c1 limit 1 " + lock
			require.True(t, explainHas(tk.MustQuery("explain format = 'brief' "+sql).Rows(), "TopN"),
				"%s: expected TopN for a secondary unique key", sql)
		}
		require.False(t, explainHas(tk.MustQuery("explain format = 'brief' select id from t_uk order by u, c1 limit 1").Rows(), "TopN"),
			"unexpected TopN without a lock clause")
		tk.MustExec("rollback")

		// A nonclustered primary key is a secondary unique index, so READ COMMITTED doesn't trust it.
		tk.MustExec("set @@tx_isolation = 'READ-COMMITTED'")
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select c0 from t_nc order by c0, c1 limit 1").Rows(), "TopN"),
			"expected TopN for a nonclustered primary key under READ COMMITTED")
		tk.MustExec("set @@tx_isolation = 'REPEATABLE-READ'")

		// UPDATE and DELETE with ORDER BY pk, c LIMIT pick the row with the smallest pk, not the smallest c.
		tk.MustExec("drop table if exists t_dml")
		tk.MustExec("create table t_dml (id int primary key, c int not null)")
		tk.MustExec("insert into t_dml values (1, 30), (2, 20), (3, 10)")
		tk.MustExec("update t_dml set c = 99 order by id, c limit 1")
		tk.MustQuery("select id, c from t_dml order by id").Check(testkit.Rows("1 99", "2 20", "3 10"))
		tk.MustExec("delete from t_dml order by id, c limit 1")
		tk.MustQuery("select id, c from t_dml order by id").Check(testkit.Rows("2 20", "3 10"))

		// With lazy unique checks a transaction can hold an uncommitted row that duplicates a secondary
		// unique key, so a table with pending writes trusts no unique key (see the UnionScan cases below).
		tk.MustExec("insert into t_lazy values (1, 1, 30)")
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into t_lazy values (2, 1, 10)")
		lazy := "select * from t_lazy order by u, c1 limit 2"
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' "+lazy).Rows(), "TopN"),
			"expected TopN for a secondary unique key on a table with pending writes")
		tk.MustQuery(lazy).Check(testkit.Rows("2 1 10", "1 1 30"))
		tk.MustExec("rollback")

		// A UnionScan merges pending rows in an order that can differ from the collation order of a
		// clustered primary key, so a table read through one keeps the full sort.
		tk.MustExec("drop table if exists t_ci")
		tk.MustExec("create table t_ci (rid int not null, id varchar(16) collate utf8mb4_general_ci not null, a int, primary key (id) clustered)")
		tk.MustExec("insert into t_ci values (5003, 'k420 ', 1), (5005, 'K60', null)")
		tk.MustExec("begin pessimistic")
		tk.MustExec("update t_ci set a = ifnull(a, 0) + 1 where rid = 5003")
		tk.MustQuery("select rid from t_ci order by id, rid").Check(testkit.Rows("5003", "5005"))
		tk.MustQuery("select rid from t_ci order by id desc, rid limit 1").Check(testkit.Rows("5005"))
		require.True(t, explainHas(tk.MustQuery("explain format = 'brief' select rid from t_ci order by id, rid limit 1").Rows(), "TopN"),
			"expected TopN for a clustered primary key on a table with pending writes")
		tk.MustExec("delete from t_ci order by id desc, rid limit 1")
		tk.MustQuery("select rid from t_ci").Check(testkit.Rows("5003"))
		tk.MustExec("rollback")

		// Local temporary and cached tables are read through a UnionScan too.
		tk.MustExec("drop table if exists t_tmp, t_cache")
		tk.MustExec("create temporary table t_tmp (id int primary key, c int)")
		tk.MustExec("insert into t_tmp values (1, 3), (2, 2), (3, 1)")
		tk.MustExec("create table t_cache (id int primary key, c int)")
		tk.MustExec("insert into t_cache values (1, 3), (2, 2), (3, 1)")
		tk.MustExec("alter table t_cache cache")
		for _, tbl := range []string{"t_tmp", "t_cache"} {
			sql := "select * from " + tbl + " order by id, c limit 1"
			require.True(t, explainHas(tk.MustQuery("explain format = 'brief' "+sql).Rows(), "TopN"), "%s: expected TopN", sql)
			tk.MustQuery(sql).Check(testkit.Rows("1 3"))
		}
		tk.MustExec("alter table t_cache nocache")
		tk.MustExec("drop table t_cache")
		tk.MustExec("drop temporary table t_tmp")

		// A virtual generated column is recomputed at read time, so a key on it isn't trusted.
		require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' select g from t_vg order by g, c1 limit 1").Rows(), "TopN"),
			"expected TopN for a unique key on a virtual generated column")

		// CLUSTER_SLOW_QUERY has a primary key on time only so limits can be pushed down; its rows can
		// share a time, so a sort on time can't drop the items after it. This is also covered by the
		// TIMESTAMP rule below (time is a TIMESTAMP), so it checks the result, not the IsNormalTable guard.
		sorts := 0
		for _, row := range tk.MustQuery("explain format = 'brief' select time, query_time, row_number() over (order by time, query_time) " +
			"from information_schema.cluster_slow_query").Rows() {
			if strings.Contains(row[0].(string), "Sort") {
				sorts++
				require.Contains(t, row[4], "cluster_slow_query.query_time", "Sort must keep query_time")
			}
		}
		require.Equal(t, 1, sorts)

		// TIMESTAMP values are compared in the session time zone, where two instants in the repeated
		// hour of a DST fall-back are equal, so a unique timestamp doesn't break ties.
		tk.MustExec("drop table if exists t_ts")
		tk.MustExec("create table t_ts (ts timestamp not null, c1 int not null, unique key (ts))")
		tk.MustExec("set @@time_zone = '+00:00'")
		tk.MustExec("insert into t_ts values ('2026-11-01 05:30:00', 20), ('2026-11-01 06:30:00', 10)")
		tk.MustExec("set @@time_zone = 'America/New_York'")
		tk.MustQuery("select ts, c1 from t_ts order by ts, c1 limit 1").Check(testkit.Rows("2026-11-01 01:30:00 10"))
		tk.MustExec("set @@time_zone = default")

		// ORDER BY k + 1 is planned as a sort on k, but FLOAT/DOUBLE addition rounds: 1e-20 + 1 = 2e-20 + 1,
		// so a unique float key doesn't break ties and c1 still orders those rows.
		tk.MustExec("drop table if exists t_dbl, t_flt")
		tk.MustExec("create table t_dbl (k double not null, c1 int not null, primary key (k) clustered)")
		tk.MustExec("create table t_flt (k float not null, c1 int not null, unique key (k))")
		for _, tbl := range []string{"t_dbl", "t_flt"} {
			tk.MustExec("insert into " + tbl + " values (1e-20, 30), (2e-20, 20), (3, 10)")
			tk.MustQuery("select c1 from " + tbl + " where k < 5 order by k + 1, c1").Check(testkit.Rows("20", "30", "10"))
		}

		// Fix-control 72585 turns the trim off (plans built after it is set), and EXPLAIN FORMAT = 'vars' lists it
		// only for a statement where the trim applies.
		trimSQL := "select * from t_int order by c0, c1 limit 1"
		tk.MustExec("set @@tidb_opt_fix_control = '72585:OFF'")
		for _, sql := range []string{trimSQL, "select * from t_str order by k, c1 limit 1"} {
			require.True(t, explainHas(tk.MustQuery("explain format = 'plan_tree' "+sql).Rows(), "TopN"),
				"%s: expected TopN with fix-control 72585 off", sql)
		}
		tk.MustQuery(trimSQL).Check(testkit.Rows("1 30"))
		tk.MustExec("set @@tidb_opt_fix_control = ''")
		require.False(t, explainHas(tk.MustQuery("explain format = 'plan_tree' "+trimSQL).Rows(), "TopN"),
			"unexpected TopN with fix-control 72585 at its default")
		explainVars := func(sql string) map[string][]any {
			got := map[string][]any{}
			for _, row := range tk.MustQuery("explain format = 'vars' " + sql).Rows() {
				got[row[0].(string)+":"+row[1].(string)] = row[2:]
			}
			return got
		}
		require.Equal(t, []any{"ON", "ON"}, explainVars(trimSQL)["fix_control:72585"])
		require.NotContains(t, explainVars("select * from t_int order by c1, c0 limit 1"), "fix_control:72585")

		// A TIMESTAMP before the key is ordered by the stored UTC value in an index but by the session
		// time zone in a Sort, so the sort items after the key can't be dropped.
		tk.MustExec("drop table if exists t_tsk")
		tk.MustExec("create table t_tsk (id int primary key, ts timestamp not null, c int, key k (ts, id))")
		tk.MustExec("set @@time_zone = '+00:00'")
		tk.MustExec("insert into t_tsk values (1, '2026-11-01 05:59:30', 1), (2, '2026-11-01 06:59:00', 2)")
		tk.MustExec("set @@time_zone = 'America/New_York'")
		tk.MustQuery("select id from t_tsk order by ts desc, id desc, c limit 1").Check(testkit.Rows("1"))
		tk.MustQuery("select id from t_tsk order by ts, id, c limit 1").Check(testkit.Rows("2"))
		require.True(t, explainHas(tk.MustQuery("explain format = 'brief' select id from t_tsk order by ts desc, id desc, c limit 1").Rows(), "TopN"),
			"expected TopN for a TIMESTAMP sort item before the key")
		tk.MustExec("set @@time_zone = default")

		// A virtual generated column before the key: an index holds the value computed at write time, a Sort recomputes it.
		tk.MustExec("drop table if exists t_vgk")
		tk.MustExec("create table t_vgk (id int primary key, a int not null, g int as (a + 1) virtual not null, c int, key k (g, id))")
		tk.MustExec("insert into t_vgk (id, a, c) values (1, 3, 1), (2, 2, 2), (3, 1, 3)")
		require.True(t, explainHas(tk.MustQuery("explain format = 'brief' select * from t_vgk order by g, id, c limit 1").Rows(), "TopN"),
			"expected TopN for a virtual generated sort item before the key")

		// A unique prefix index doesn't make the full column unique under an expanding collation,
		// so it never ends the order:
		// 'ß' = 'ss' in utf8mb4_unicode_ci, so 'ßa' and 'ssa' tie on k although their 1-char prefixes differ.
		tk.MustExec("drop table if exists t_prefix")
		tk.MustExec("create table t_prefix (id int primary key, k varchar(10) collate utf8mb4_unicode_ci not null, c1 int not null, unique key uk(k(1)))")
		tk.MustExec("insert into t_prefix values (1, 'ßa', 2), (2, 'ssa', 1)")
		tk.MustQuery("select id, row_number() over (order by k, c1) rn from t_prefix order by id").Check(testkit.Rows("1 2", "2 1"))
	})
}

// A TiFlash window needs its child sorted on exactly its partition and order items, so they are not trimmed.
func TestMPPWindowKeepsSortItemsAfterUniqueKey(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int primary key, a int, c1 int)")
		testkit.SetTiFlashReplica(t, dom, "test", "t")
		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_enforce_mpp = 1")
		for _, sql := range []string{
			"select id, row_number() over (order by id, c1) from t",
			"select id, row_number() over (partition by a order by id, c1) from t",
			"select id, row_number() over (order by id, c1) from t order by id",
		} {
			plan := tk.MustQuery("explain format = 'brief' " + sql).Rows()
			require.True(t, explainHas(plan, "ExchangeSender"), "%s: expected an MPP plan, got %v", sql, plan)
			require.Empty(t, tk.Session().GetSessionVars().StmtCtx.GetWarnings(), "%s", sql)
		}
	})
}

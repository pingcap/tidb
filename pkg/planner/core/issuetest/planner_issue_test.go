// Copyright 2022 PingCAP, Inc.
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

package issuetest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/planner"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestPlannerIssueRegressions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	resetTestDB := func(t *testing.T, tk *testkit.TestKit) {
		t.Helper()
		tk.MustExec("drop database if exists test")
		tk.MustExec("create database test")
		tk.MustExec("use test")
	}
	sharedTK := testkit.NewTestKit(t, store)
	prepareSharedTestKit := func(t *testing.T) *testkit.TestKit {
		t.Helper()
		resetTestDB(t, sharedTK)
		sharedTK.MustExec("set @@sql_mode = default")
		sharedTK.MustExec("set @@tidb_enable_inl_join_inner_multi_pattern='OFF'")
		sharedTK.MustExec("set @@tidb_enable_unsafe_substitute=0")
		return sharedTK
	}

	// index-lookup-columns-mismatch
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t(a int, b int, c int, index b(b), index b_c(b, c)) partition by hash(a) partitions 4;")
		tk.MustExec("analyze table t")

		stmt, err := parser.New().ParseOneStmt("select * from t use index(b) where b > 1 order by b limit 1", "", "")
		require.NoError(t, err)

		nodeW := resolve.NewNodeW(stmt)
		p, _, err := planner.Optimize(context.TODO(), tk.Session(), nodeW, dom.InfoSchema())
		require.NoError(t, err)
		require.NotNil(t, p)

		var idxLookUpPlan *physicalop.PhysicalIndexLookUpReader
		var ok bool

		for {
			idxLookUpPlan, ok = p.(*physicalop.PhysicalIndexLookUpReader)
			if ok {
				break
			}
			p = p.(base.PhysicalPlan).Children()[0]
		}
		require.True(t, ok)

		is := idxLookUpPlan.IndexPlans[0].(*physicalop.PhysicalIndexScan)
		ts := idxLookUpPlan.TablePlans[0].(*physicalop.PhysicalTableScan)

		require.NotEqual(t, is.Columns, ts.Columns)
	}

	// remove-unnecessary-first-row
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t7(c int); ")
		tk.MustExec("insert into t7 values (575932053), (-258025139);")
		tk.MustQuery("select distinct cast(c as decimal), cast(c as signed) from t7").
			Sort().Check(testkit.Rows("-258025139 -258025139", "575932053 575932053"))
		tk.MustQuery("explain format='plan_tree' select distinct cast(c as decimal), cast(c as signed) from t7").
			Check(testkit.Rows(
				"HashAgg root  group by:Column, Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
				"└─TableReader root  data:HashAgg",
				"  └─HashAgg cop[tikv]  group by:cast(test.t7.c, bigint(22) BINARY), cast(test.t7.c, decimal(10,0) BINARY), ",
				"    └─TableFullScan cop[tikv] table:t7 keep order:false, stats:pseudo"))

		tk.MustExec("analyze table t7 all columns")
		tk.MustQuery("select distinct cast(c as decimal), cast(c as signed) from t7").
			Sort().
			Check(testkit.Rows("-258025139 -258025139", "575932053 575932053"))
		tk.MustQuery("explain format='plan_tree' select distinct cast(c as decimal), cast(c as signed) from t7").
			Check(testkit.Rows(
				"HashAgg root  group by:Column, Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
				"└─Projection root  cast(test.t7.c, decimal(10,0) BINARY)->Column, cast(test.t7.c, bigint(22) BINARY)->Column",
				"  └─TableReader root  data:TableFullScan",
				"    └─TableFullScan cop[tikv] table:t7 keep order:false"))
	}

	// inl-join-inner-multi-pattern
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("set session tidb_enable_inl_join_inner_multi_pattern='ON'")
		tk.MustExec("create table ta(a1 int, a2 int, a3 int, index idx_a(a1))")
		tk.MustExec("create table tb(b1 int, b2 int, b3 int, index idx_b(b1))")
		tk.MustExec("analyze table ta")
		tk.MustExec("analyze table tb")

		tk.MustQuery("explain format='plan_tree' SELECT /*+ inl_join(tmp) */ * FROM ta, (SELECT b1, COUNT(b3) AS cnt FROM tb GROUP BY b1, b2) as tmp where ta.a1 = tmp.b1").
			Check(testkit.Rows(
				"Projection root  test.ta.a1, test.ta.a2, test.ta.a3, test.tb.b1, Column",
				"└─IndexJoin root  inner join, inner:HashAgg, outer key:test.ta.a1, inner key:test.tb.b1, equal cond:eq(test.ta.a1, test.tb.b1)",
				"  ├─TableReader(Build) root  data:Selection",
				"  │ └─Selection cop[tikv]  not(isnull(test.ta.a1))",
				"  │   └─TableFullScan cop[tikv] table:ta keep order:false, stats:pseudo",
				"  └─HashAgg(Probe) root  group by:test.tb.b1, test.tb.b2, funcs:count(test.tb.b3)->Column, funcs:firstrow(test.tb.b1)->test.tb.b1",
				"    └─IndexLookUp root  ",
				"      ├─Selection(Build) cop[tikv]  not(isnull(test.tb.b1))",
				"      │ └─IndexRangeScan cop[tikv] table:tb, index:idx_b(b1) range: decided by [eq(test.tb.b1, test.ta.a1)], keep order:false, stats:pseudo",
				"      └─TableRowIDScan(Probe) cop[tikv] table:tb keep order:false, stats:pseudo"))
		tk.MustExec("create table t1(col_1 int, index idx_1(col_1));")
		tk.MustExec("create table t2(col_1 int, col_2 int, index idx_2(col_1));")
		tk.MustQuery("select /*+ inl_join(tmp) */ * from t1 inner join (select col_1, group_concat(col_2) from t2 group by col_1) tmp on t1.col_1 = tmp.col_1;").Check(testkit.Rows())
		tk.MustQuery("select /*+ inl_join(tmp) */ * from t1 inner join (select col_1, group_concat(distinct col_2 order by col_2) from t2 group by col_1) tmp on t1.col_1 = tmp.col_1;").Check(testkit.Rows())
	}

	// only-full-group-by-view
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t(a int)")
		tk.MustExec("set @@sql_mode = default")
		tk.MustQuery("select @@sql_mode REGEXP 'ONLY_FULL_GROUP_BY'").Check(testkit.Rows("1"))
		tk.MustContainErrMsg("select * from t group by null", "[planner:1055]Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by")
		tk.MustExec("create view v as select * from t group by null")
		tk.MustContainErrMsg("select * from v", "[planner:1055]Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by")
		tk.MustExec("set @@sql_mode = ''")
		tk.MustQuery("select * from t group by null")
		tk.MustQuery("select * from v")
	}

	// issue-68164-dotted-schema-table-keys
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("drop database if exists `a`")
		tk.MustExec("drop database if exists `a.b`")
		tk.MustExec("drop database if exists `v`")
		tk.MustExec("drop database if exists `v.b`")
		tk.MustExec("create database `a`")
		tk.MustExec("create database `a.b`")
		tk.MustExec("create table `a`.`b.c` (id int primary key)")
		tk.MustExec("create table `a.b`.`c` (id int primary key)")
		tk.MustExec("insert into `a`.`b.c` values (1)")
		tk.MustExec("insert into `a.b`.`c` values (2)")
		tk.MustQuery("select * from `a`.`b.c`, `a.b`.`c` for update of `a.b`.`c`").
			Check(testkit.Rows("1 2"))
		tk.MustQuery("select t2.id from `a`.`b.c` as t1, `a.b`.`c` as t2 for update of `a.b`.`c`").
			Check(testkit.Rows("2"))
		tk.MustQuery("show warnings").CheckContain("Use the alias 't2'")
		tk.MustContainErrMsg("select * from `a`.`b.c`, `A`.`B.C`",
			"[planner:1066]Not unique table/alias: 'B.C'")

		tk.MustExec("create database `v`")
		tk.MustExec("create database `v.b`")
		tk.MustExec("create view `v`.`b.c` as select 1 as id")
		tk.MustExec("create view `v.b`.`c` as select * from `v`.`b.c`")
		tk.MustQuery("select * from `v.b`.`c`").Check(testkit.Rows("1"))

		tk.MustExec("drop database `a`")
		tk.MustExec("drop database `a.b`")
		tk.MustExec("drop database `v`")
		tk.MustExec("drop database `v.b`")
	}

	// index-merge-with-generated-column
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("CREATE TABLE t3 (id int PRIMARY KEY,c1 varchar(256),c2 varchar(256) GENERATED ALWAYS AS (concat(c1, c1)) VIRTUAL,KEY (id));")
		tk.MustExec("insert into t3(id, c1) values (50, 'c');")
		tk.MustQuery("SELECT /*+ USE_INDEX_MERGE(`t3`)*/ id FROM `t3` WHERE c2 BETWEEN 'a' AND 'b' GROUP BY id HAVING id < 100 or id > 0;").Check(testkit.Rows())
		tk.MustQuery("explain format='plan_tree' SELECT /*+ USE_INDEX_MERGE(`t3`)*/ id FROM `t3` WHERE c2 BETWEEN 'a' AND 'b' GROUP BY id HAVING id < 100 or id > 0;").
			Check(testkit.Rows(
				"Projection root  test.t3.id",
				"└─Selection root  ge(test.t3.c2, \"a\"), le(test.t3.c2, \"b\")",
				"  └─Projection root  test.t3.id, test.t3.c2",
				"    └─IndexMerge root  type: union",
				"      ├─IndexRangeScan(Build) cop[tikv] table:t3, index:id(id) range:[-inf,100), keep order:false, stats:pseudo",
				"      ├─TableRangeScan(Build) cop[tikv] table:t3 range:(0,+inf], keep order:false, stats:pseudo",
				"      └─TableRowIDScan(Probe) cop[tikv] table:t3 keep order:false, stats:pseudo"))
	}

	// null-safe-join-with-union
	{
		tk := prepareSharedTestKit(t)
		tk.MustQuery(`explain format='plan_tree' SELECT
    base.c1,
    base.c2,
    base2.c1 AS base2_c1,
    base2.c3
FROM
    (SELECT distinct 1 AS c1, 'Alice' AS c2 UNION SELECT NULL AS c1, 'Bob' AS c2) AS base
INNER JOIN
    (SELECT 1 AS c1, 100 AS c3 UNION SELECT NULL AS c1, NULL AS c3) AS base2
ON base.c1 <=> base2.c1;
`).Check(testkit.Rows(
			"HashJoin root  inner join, equal:[nulleq(Column, Column)]",
			"├─HashAgg(Build) root  group by:Column, Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
			"│ └─Union root  ",
			"│   ├─HashAgg root  group by:1, funcs:firstrow(1)->Column, funcs:firstrow(\"Alice\")->Column",
			"│   │ └─TableDual root  rows:1",
			"│   └─Projection root  <nil>->Column, Bob->Column",
			"│     └─TableDual root  rows:1",
			"└─HashAgg(Probe) root  group by:Column, Column, funcs:firstrow(Column)->Column, funcs:firstrow(Column)->Column",
			"  └─Union root  ",
			"    ├─Projection root  1->Column, 100->Column",
			"    │ └─TableDual root  rows:1",
			"    └─Projection root  <nil>->Column, <nil>->Column",
			"      └─TableDual root  rows:1"))
		tk.MustQuery(`SELECT
    base.c1,
    base.c2,
    base2.c1 AS base2_c1,
    base2.c3
FROM
    (SELECT distinct 1 AS c1, 'Alice' AS c2 UNION SELECT NULL AS c1, 'Bob' AS c2) AS base
INNER JOIN
    (SELECT 1 AS c1, 100 AS c3 UNION SELECT NULL AS c1, NULL AS c3) AS base2
ON base.c1 <=> base2.c1;`).Sort().Check(testkit.Rows(
			"1 Alice 1 100",
			"<nil> Bob <nil> <nil>"))
	}

	// issue-66322-nullif-type-leak
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t_nullif (c6 mediumtext null, c10 enum('value1','value2','value3') null, c14 float(8,2) null, c15 double(12,4) null)")
		tk.MustExec("insert into t_nullif values ('sample_jNu', 'value3', 43.51, 49.92)")
		tk.MustQuery("select nullif(nullif(c10, c15), c15) from t_nullif").Check(testkit.Rows("value3"))
		tk.MustQuery("select c6 as v from t_nullif union all select nullif(nullif(c10, c15), c15) from t_nullif").Sort().Check(testkit.Rows("sample_jNu", "value3"))
		tk.MustQuery("with cte_995 as (select (select s164.c10 as subq_col from t_nullif as s164 order by s164.c10 asc limit 1) as col_1, nullif(nullif(pft41.c10, pft41.c15), pft41.c15) as col_3 from t_nullif as pft41) (select distinct variance(car26.c14) as col_1, car26.c6 as c6 from t_nullif as car26 group by car26.c6) union all select ueb82.col_1 as col_1, ueb82.col_3 as col_5 from cte_995 as ueb82").Sort().Check(testkit.Rows("0 sample_jNu", "value3 value3"))
		tk.MustExec("create table t_nullif_plan (u bigint unsigned not null)")
		// The returned value branch should keep the original NULLIF argument type, not the comparison type.
		plan := tk.MustQuery("explain format = 'plan_tree' select nullif(u, 1) from t_nullif_plan").String()
		require.NotContains(t, plan, "cast(test.t_nullif_plan.u")
	}

	// update-join-covering-index
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec(`CREATE TABLE a (
  id int(11) NOT NULL,
  bal decimal(10,4) DEFAULT NULL,
  bal2 float DEFAULT NULL,
  PRIMARY KEY (id) NONCLUSTERED
)`)
		tk.MustExec(`CREATE TABLE b (
  id int(11) NOT NULL,
  bal decimal(18,4),
  bal2 decimal(18,1) DEFAULT NULL,
  PRIMARY KEY (id) NONCLUSTERED,
  KEY idx2(id, bal)
)`)

		tk.MustQuery(`explain format='plan_tree'
update /*+ inl_join(b) use_index(b,idx2) */ a
join b on a.id = b.id
set a.bal = b.bal`).Check(testkit.Rows(
			"Update root  N/A",
			"└─IndexJoin root  inner join, inner:IndexReader, outer key:test.a.id, inner key:test.b.id, equal cond:eq(test.a.id, test.b.id)",
			"  ├─TableReader(Build) root  data:TableFullScan",
			"  │ └─TableFullScan cop[tikv] table:a keep order:false, stats:pseudo",
			"  └─IndexReader(Probe) root  index:IndexRangeScan",
			"    └─IndexRangeScan cop[tikv] table:b, index:idx2(id, bal) range: decided by [eq(test.b.id, test.a.id)], keep order:false, stats:pseudo"))

		tk.MustQuery(`explain format='plan_tree'
update /*+ inl_join(b) use_index(b,idx2) */ a
join b on a.id = b.id
set a.bal2 = cast(b.bal2 as double)`).Check(testkit.Rows(
			"Update root  N/A",
			"└─IndexJoin root  inner join, inner:IndexLookUp, outer key:test.a.id, inner key:test.b.id, equal cond:eq(test.a.id, test.b.id)",
			"  ├─TableReader(Build) root  data:TableFullScan",
			"  │ └─TableFullScan cop[tikv] table:a keep order:false, stats:pseudo",
			"  └─IndexLookUp(Probe) root  ",
			"    ├─IndexRangeScan(Build) cop[tikv] table:b, index:idx2(id, bal) range: decided by [eq(test.b.id, test.a.id)], keep order:false, stats:pseudo",
			"    └─TableRowIDScan(Probe) cop[tikv] table:b keep order:false, stats:pseudo"))
		tk.MustExec(`insert into a values (1, 0.0000, 0), (2, 5.5000, 5), (3, 9.9000, 9)`)
		tk.MustExec(`insert into b values (1, 101.1250, 11.0), (2, 202.5000, 22.0), (4, 404.0000, 44.0)`)
		tk.MustExec(`update /*+ inl_join(b) use_index(b,idx2) */ a
join b on a.id = b.id
set a.bal = b.bal`)
		tk.MustExec(`update /*+ inl_join(b) use_index(b,idx2) */ a
join b on a.id = b.id
set a.bal2 = cast(b.bal2 as double)`)
		tk.MustQuery(`select id, bal, cast(bal2 as decimal(10,1)) from a order by id`).Check(testkit.Rows(
			"1 101.1250 11.0",
			"2 202.5000 22.0",
			"3 9.9000 9.0"))

		tk.MustExec(`CREATE TABLE c (
  id int(11) NOT NULL,
  bal decimal(18,4),
  bal2 decimal(18,1) DEFAULT NULL,
  PRIMARY KEY (id) NONCLUSTERED,
  KEY idx2(id, bal)
)`)
		tk.MustExec(`CREATE TABLE d (
  id int(11) NOT NULL,
  bal decimal(10,4) DEFAULT NULL,
  bal2 float DEFAULT NULL,
  PRIMARY KEY (id) NONCLUSTERED
)`)
		plan := fmt.Sprint(tk.MustQuery(`explain format='plan_tree'
update /*+ inl_join(c) use_index(c,idx2) */ c
join d on c.id = d.id
set d.bal = c.bal`).Rows())
		require.Contains(t, plan, "IndexJoin")
		require.Contains(t, plan, "inner:IndexReader")
		require.Contains(t, plan, "index:idx2")
		require.NotContains(t, plan, "TableRowIDScan")
		tk.MustExec(`insert into c values (1, 10.1000, 1.0), (2, 20.2000, 2.0), (4, 40.4000, 4.0)`)
		tk.MustExec(`insert into d values (1, 1.0000, 1), (3, 3.0000, 3)`)
		tk.MustExec(`update /*+ inl_join(c) use_index(c,idx2) */ c
join d on c.id = d.id
set d.bal = c.bal`)
		tk.MustQuery(`select id, bal from d order by id`).Check(testkit.Rows(
			"1 10.1000",
			"3 3.0000"))

		tk.MustExec(`CREATE TABLE e (
  id int(11) NOT NULL,
  bal decimal(18,4),
  bal2 decimal(18,1) DEFAULT NULL,
  PRIMARY KEY (id) NONCLUSTERED,
  KEY idx2(id, bal)
)`)
		plan = fmt.Sprint(tk.MustQuery(`explain format='plan_tree'
update /*+ inl_join(b) use_index(b,idx2) */ e as a
join e as b on a.id = b.id
set a.bal = b.bal`).Rows())
		require.Contains(t, plan, "IndexJoin")
		require.Contains(t, plan, "inner:IndexReader")
		require.Contains(t, plan, "index:idx2")
		require.NotContains(t, plan, "TableRowIDScan")
		tk.MustExec(`insert into e values (1, 11.1000, 1.0), (2, 22.2000, 2.0)`)
		tk.MustExec(`update /*+ inl_join(b) use_index(b,idx2) */ e as a
join e as b on a.id = b.id
set a.bal = b.bal`)
		tk.MustQuery(`select id, bal from e order by id`).Check(testkit.Rows(
			"1 11.1000",
			"2 22.2000"))

		func() {
			tk.MustExec(`set @@tidb_opt_write_row_id = 1`)
			defer tk.MustExec(`set @@tidb_opt_write_row_id = 0`)
			tk.MustExec(`CREATE TABLE rowid_a (
  a int(11) NOT NULL,
  bal decimal(10,4) DEFAULT NULL,
  KEY idx_a(a)
)`)
			tk.MustExec(`CREATE TABLE rowid_b (
  a int(11) NOT NULL,
  bal decimal(18,4),
  KEY idx2(a, bal)
)`)
			tk.MustExec(`insert into rowid_a values (1, 1.0)`)
			tk.MustExec(`insert into rowid_b values (1, 2.0)`)
			plan = fmt.Sprint(tk.MustQuery(`explain format='plan_tree'
update /*+ inl_join(rowid_b) use_index(rowid_b,idx2) */ rowid_a
join rowid_b on rowid_a.a = rowid_b.a
set rowid_a._tidb_rowid = rowid_a._tidb_rowid`).Rows())
			require.Contains(t, plan, "IndexJoin")
			require.Contains(t, plan, "inner:IndexReader")
			require.Contains(t, plan, "index:idx2")
			require.NotContains(t, plan, "TableRowIDScan")
			tk.MustExec(`update /*+ inl_join(rowid_b) use_index(rowid_b,idx2) */ rowid_a
join rowid_b on rowid_a.a = rowid_b.a
set rowid_a._tidb_rowid = rowid_a._tidb_rowid`)
		}()
	}

	// index-join-derived-projection-needs-table-column
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("set @@tidb_opt_index_join_build_v2 = on")
		tk.MustExec("create table a (u varchar(20), q varchar(20), index iu(u))")
		tk.MustExec("create table b (u varchar(20), index iu2(u))")
		tk.MustExec("create table c (g varchar(20), index ig(g))")
		tk.MustExec(`insert into a values ('u1', '{"g":"g1"}')`)
		tk.MustExec(`insert into b values ('u1')`)
		tk.MustExec(`insert into c values ('g1')`)

		plan := fmt.Sprint(tk.MustQuery(`explain format='brief'
select /* issue:65938 */ 1
from
  (select u, json_unquote(json_extract(cast(q as json), '$.g')) as g
  from a) x
join
  (select u from b where u = 'u1') b1
on x.u = b1.u
left join c on c.g = x.g`).Rows())
		require.Contains(t, plan, "IndexLookUp")
		require.Contains(t, plan, "table:a")
		require.Contains(t, plan, "test.a.q")
		require.Contains(t, plan, "TableRowIDScan")

		tk.MustQuery(`select /* issue:65938 */ 1
from
  (select u, json_unquote(json_extract(cast(q as json), '$.g')) as g
  from a) x
join
  (select u from b where u = 'u1') b1
on x.u = b1.u
left join c on c.g = x.g`).Check(testkit.Rows("1"))
	}

	// right-outer-join-view-rollup-runtime-panic
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("drop database if exists shiro_fuzz_r2")
		tk.MustExec("create database shiro_fuzz_r2")
		tk.MustExec("use shiro_fuzz_r2")
		tk.MustExec("set foreign_key_checks = 0")
		tk.MustExec("drop view if exists v1")
		tk.MustExec("drop view if exists v0")
		tk.MustExec("drop table if exists t4")
		tk.MustExec("drop table if exists t3")
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("drop table if exists t0")
		tk.MustExec(`CREATE TABLE t0 (
  id bigint NOT NULL,
  k0 varchar(64) NOT NULL,
  k1 varchar(64) NOT NULL,
  k2 int NOT NULL,
  k3 int NOT NULL,
  p0 float NOT NULL,
  p1 tinyint(1) NOT NULL,
  PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
		tk.MustExec(`CREATE TABLE t1 (
  id bigint NOT NULL,
  k0 varchar(64) NOT NULL,
  d0 bigint NOT NULL,
  d1 double NOT NULL,
  PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
		tk.MustExec(`CREATE TABLE t2 (
  id bigint NOT NULL,
  k1 varchar(64) NOT NULL,
  k0 varchar(64) NOT NULL,
  d0 decimal(12,2) NOT NULL,
  d1 double NOT NULL,
  PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
		tk.MustExec(`CREATE TABLE t3 (
  id bigint NOT NULL,
  k2 int NOT NULL,
  k0 varchar(64) NOT NULL,
  d0 float NOT NULL,
  d1 date NOT NULL,
  PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
		tk.MustExec(`CREATE TABLE t4 (
  id bigint NOT NULL,
  k3 int NOT NULL,
  k0 varchar(64) NOT NULL,
  d0 date NOT NULL,
  d1 bigint NOT NULL,
  PRIMARY KEY (id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`)
		tk.MustExec(`CREATE ALGORITHM=UNDEFINED SQL SECURITY INVOKER VIEW v0 (cnt, sum1) AS SELECT COUNT(1) AS cnt,SUM(t2.d0) AS sum1 FROM ((shiro_fuzz_r2.t0 LEFT JOIN shiro_fuzz_r2.t1 ON ((t0.k0=t1.k0) AND ((t0.k0>t1.k0) AND (t0.k0<=>t1.k0)))) JOIN shiro_fuzz_r2.t2 ON ((t0.k0=t2.k0) AND (t1.k0<t2.k0))) JOIN shiro_fuzz_r2.t3 ON ((t0.k0=t3.k0) AND ((t1.k0<=>t2.k0) OR (t2.k0!=t3.k0))) WHERE NOT EXISTS (SELECT t2.k0 AS c0 FROM shiro_fuzz_r2.t2 WHERE (t2.k0=t0.k0))`)
		tk.MustExec(`CREATE ALGORITHM=UNDEFINED SQL SECURITY INVOKER VIEW v1 (g0, g1, cnt, sum1, grp_flag) AS SELECT t4.d0 AS g0,t0.k3 AS g1,COUNT(1) AS cnt,SUM(t0.p0) AS sum1,GROUPING(t4.d0) AS grp_flag FROM ((shiro_fuzz_r2.t0 LEFT JOIN (SELECT t4.id AS id,t4.k3 AS k3,t4.k0 AS k0,t4.d0 AS d0,t4.d1 AS d1 FROM shiro_fuzz_r2.t4) AS t4 ON ((t0.k0=t4.k0) AND ((t0.k0=t4.k0) OR (t0.k0>t4.k0)))) RIGHT JOIN (SELECT t2.id AS id,t2.k1 AS k1,t2.k0 AS k0,t2.d0 AS d0,t2.d1 AS d1 FROM shiro_fuzz_r2.t2) AS t2 ON ((t0.k0=t2.k0) AND NOT (t0.k0 IN (_UTF8MB4's83')))) LEFT JOIN shiro_fuzz_r2.t3 ON ((t0.k0=t3.k0) AND (t4.k0=t3.k0)) WHERE (t2.k0=t3.k0) GROUP BY t4.d0,t0.k3 WITH ROLLUP`)
		tk.MustExec("set foreign_key_checks = 1")

		for _, stmt := range []string{
			"INSERT INTO t0 (id, k0, k1, k2, k3, p0, p1) VALUES (1, 's35', 's156', 54, -36, 99.55, 0), (2, 's733', 's156', -26, 80, 40.33, 0), (3, 's506', 's156', -67, -9, 86.13, 1), (4, 's157', 's156', -16, 80, 70.4, 1), (5, 's827', 's248', -26, -96, 61.86, 1), (6, 's649', 's156', 67, -61, 71.38, 0), (7, 's664', 's991', 67, -96, 26.42, 0), (8, 's157', 's92', -76, 1, 19.68, 1), (9, 's35', 's156', 67, -36, 25.25, 0), (10, 's664', 's733', 67, -8, 89.77, 1), (11, 's35', 's156', -16, -9, 71.91, 0), (12, 's649', 's769', -76, -31, 33.04, 0), (13, 's733', 's169', -76, 1, 73.46, 0), (14, 's733', 's156', -26, 37, 53.77, 1), (15, 's578', 's156', 74, -8, 47.52, 0), (16, 's664', 's92', 99, -36, 75.27, 1), (17, 's578', 's267', -26, 37, 62.07, 1), (18, 's966', 's277', -67, -8, 0.04, 1), (19, 's664', 's991', 54, -96, 2.26, 0), (20, 's649', 's769', -16, -8, 53.82, 1), (21, 's676', 's248', -76, -36, 56.23, 1), (22, 's649', 's92', 67, -96, 36, 0), (23, 's733', 's92', -16, -31, 20.98, 0), (24, 's676', 's277', -26, -31, 52.63, 1), (25, 's676', 's844', -81, -61, 28.79, 0), (26, 's157', 's248', 54, 37, 52.61, 0), (27, 's578', 's248', -36, -8, 57.88, 1), (28, 's827', 's277', -76, -96, 30.05, 0), (29, 's35', 's156', 74, 37, 88.52, 1), (30, 's157', 's991', -16, -8, 1.56, 1), (31, 's676', 's267', -81, -31, 71.77, 0), (32, 's649', 's844', 67, -36, 72.12, 1), (33, 's506', 's277', -81, -61, 83.16, 1), (34, 's506', 's991', -67, -8, 98.62, 0), (35, 's733', 's991', -26, 80, 96.65, 1), (36, 's157', 's844', -26, 19, 97, 0), (37, 's664', 's156', 54, -9, 22.41, 1), (38, 's157', 's92', -76, -96, 40.3, 0), (39, 's676', 's844', 74, -61, 38.42, 1), (40, 's827', 's92', -26, -96, 11.05, 0), (41, 's157', 's769', -16, -8, 8.13, 0), (42, 's733', 's248', -81, -31, 72.3, 0), (43, 's733', 's991', -67, 37, 62.38, 1), (44, 's733', 's169', -76, -8, 2.6, 0), (45, 's676', 's156', -76, 19, 25.15, 0), (46, 's664', 's156', 54, 1, 61.16, 1), (47, 's966', 's267', 99, 19, 83.03, 0), (48, 's35', 's248', 54, 37, 9.97, 0), (49, 's506', 's169', -81, 19, 80.52, 1), (50, 's506', 's92', -26, 1, 62.34, 0)",
			"INSERT INTO t1 (id, k0, d0, d1) VALUES (10, 's676', 454, 29.59), (2, 's733', 837, 16.28), (3, 's506', 560, 93.54), (5, 's827', 23, 2.75), (6, 's649', 84, 9.43), (8, 's578', 1, 2.16), (9, 's966', 829, 28.93), (1, 's35', 804, 8.34), (4, 's157', 11, 39.04), (7, 's664', 115, 72.9)",
			"INSERT INTO t2 (id, k1, k0, d0, d1) VALUES (1, 's156', 's649', 17.74, 44.47), (2, 's248', 's966', 58.06, 88.69), (4, 's92', 's649', 2.01, 32.74), (6, 's769', 's157', 49.17, 28.47), (7, 's169', 's827', 3.87, 42.93), (8, 's267', 's966', 16.78, 38.34), (3, 's991', 's35', 63.85, 18.17), (5, 's733', 's157', 13.61, 63.55), (9, 's277', 's966', 50.85, 24.95), (10, 's844', 's157', 62.86, 66.16)",
			"INSERT INTO t3 (id, k2, k0, d0, d1) VALUES (6, -76, 's157', 98.47, '2026-09-17'), (9, -81, 's35', 23.19, '2025-01-25'), (1, 54, 's649', 24.81, '2023-09-05'), (2, -26, 's649', 55.2, '2024-07-26'), (7, 74, 's157', 44.92, '2025-06-01'), (8, 99, 's676', 90.33, '2023-07-16'), (10, -36, 's664', 49.36, '2024-07-20'), (3, -67, 's578', 69.12, '2023-02-06'), (4, -16, 's578', 78.39, '2023-07-10'), (5, 67, 's35', 88.45, '2026-09-07')",
			"INSERT INTO t4 (id, k3, k0, d0, d1) VALUES (7, -8, 's664', '2025-01-01', 377), (10, 19, 's664', '2024-02-11', 220), (1, -36, 's506', '2025-05-22', 62), (2, 80, 's664', '2024-10-21', 360), (5, -61, 's506', '2024-08-21', 963), (6, 1, 's966', '2026-12-30', 596), (8, -31, 's157', '2025-08-12', 608), (9, 37, 's506', '2024-11-05', 28), (3, -9, 's35', '2023-12-27', 53), (4, -96, 's664', '2026-06-12', 492)",
		} {
			tk.MustExec(stmt)
		}

		// issue:66170
		query := "SELECT /* issue:66170 */ 70.26 AS c0, ROUND(v0.sum1) AS c1 FROM (SELECT t4.id AS id, t4.k3 AS k3, t4.k0 AS k0, t4.d0 AS d0, t4.d1 AS d1 FROM t4) AS t4 RIGHT JOIN (SELECT v1.g0 AS g0, v1.g1 AS g1, v1.cnt AS cnt, v1.sum1 AS sum1, v1.grp_flag AS grp_flag FROM v1) AS v1 ON (1 = 0) RIGHT JOIN t2 ON ((t4.k0 = t2.k0) AND (v1.sum1 <=> t2.d1)) LEFT JOIN v0 ON (1 = 0) LEFT JOIN t0 ON ((t4.k0 = t0.k0) AND ((t0.k0 = t2.k0) AND (t2.id <= t0.k2))) JOIN t3 ON ((t0.k0 = t3.k0) AND NOT (t4.k0 IN ('s82'))) ORDER BY v0.sum1"
		tk.MustQuery(query)
		tk.MustExec("drop database if exists shiro_fuzz_r2")
	}

	// row-in-subquery-with-exists
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t1 (a1 int, b1 int);")
		tk.MustExec("create table t2 (a2 int, b2 int);")
		tk.MustExec("insert into t1 values(1,1);")
		tk.MustQuery(`explain format='plan_tree'
SELECT (4,5) IN (SELECT 8,0 UNION SELECT 8, 8) AS field1
FROM t1 AS table1
WHERE (EXISTS (SELECT SUBQUERY2_t1.a1 AS SUBQUERY2_field1 FROM t1 AS SUBQUERY2_t1)) OR table1.b1 >= 55
GROUP BY field1;`).Check(testkit.Rows("HashJoin root  CARTESIAN left outer semi join, left side:HashAgg",
			"├─HashAgg(Build) root  group by:Column, Column, funcs:firstrow(1)->Column",
			"│ └─TableDual root  rows:0",
			"└─HashAgg(Probe) root  group by:Column, funcs:firstrow(1)->Column",
			"  └─HashJoin root  CARTESIAN left outer semi join, left side:TableReader",
			"    ├─HashAgg(Build) root  group by:Column, Column, funcs:firstrow(1)->Column",
			"    │ └─TableDual root  rows:0",
			"    └─TableReader(Probe) root  data:TableFullScan",
			"      └─TableFullScan cop[tikv] table:table1 keep order:false, stats:pseudo",
			"ScalarSubQuery root  Output: ScalarQueryCol#16, ScalarQueryCol#17, ScalarQueryCol#18, ScalarQueryCol#19",
			"└─TableReader root  data:TableFullScan",
			"  └─TableFullScan cop[tikv] table:SUBQUERY2_t1 keep order:false, stats:pseudo"))
		tk.MustQuery(`SELECT (4,5) IN (SELECT 8,0 UNION SELECT 8, 8) AS field1
FROM t1 AS table1
WHERE (EXISTS (SELECT SUBQUERY2_t1.a1 AS SUBQUERY2_field1 FROM t1 AS SUBQUERY2_t1)) OR table1.b1 >= 55
GROUP BY field1;`).Check(testkit.Rows("0"))
	}

	// rollup-having-exists-nil-expression
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t_panic(a int primary key, b int)")
		tk.MustExec("insert into t_panic values (1, 2)")
		// issue:66165
		tk.MustQuery(`SELECT a*0+1 AS x
FROM t_panic
GROUP BY x WITH ROLLUP
HAVING EXISTS (SELECT 1 FROM t_panic WHERE x IS NULL);`).Check(testkit.Rows("<nil>"))
	}

	// merge-join-with-correlated-count
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t1(a int primary key, b int);")
		tk.MustExec("create table t2(a int, b int, key idx(a));")
		tk.MustExec("INSERT INTO t1 (a, b) VALUES (1, 100), (2, 200), (3, 300);")
		tk.MustExec("INSERT INTO t2 (a, b) VALUES (1, 10), (1, 20), (2, 30), (4, 40);")
		tk.MustExec("set tidb_enable_inl_join_inner_multi_pattern=on;")
		tk.MustQuery("explain format='plan_tree' select t1.b,(select count(*) from t2 where t2.a=t1.a) as a from t1 where t1.a=1;").
			Check(testkit.Rows(
				"Projection root  test.t1.b, ifnull(Column, 0)->Column",
				"└─MergeJoin root  left outer join, left side:Point_Get, left key:test.t1.a, right key:test.t2.a",
				"  ├─StreamAgg(Build) root  group by:test.t2.a, funcs:count(Column)->Column, funcs:firstrow(test.t2.a)->test.t2.a",
				"  │ └─IndexReader root  index:StreamAgg",
				"  │   └─StreamAgg cop[tikv]  group by:test.t2.a, funcs:count(1)->Column",
				"  │     └─IndexRangeScan cop[tikv] table:t2, index:idx(a) range:[1,1], keep order:true, stats:pseudo",
				"  └─Point_Get(Probe) root table:t1 handle:1"))
		tk.MustQuery("select t1.b,(select count(*) from t2 where t2.a=t1.a) as a from t1 where t1.a=1;").Check(testkit.Rows("100 2"))
	}

	// merge-join-order-with-constant-leading-key
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t1(a int not null, b int not null, c int, primary key(a, b));")
		tk.MustExec("create table t2(a int not null, b int not null, c int, primary key(a, b));")

		tk.MustQuery("explain format='plan_tree' select /*+ merge_join(t1, t2) */ t1.a, t1.b from t1 join t2 on t1.a = t2.a and t1.b = t2.b where t1.a = 1 and t2.c > 10 group by t1.a, t1.b order by t1.b limit 2").Check(
			testkit.Rows("Limit root  offset:0, count:2",
				"└─MergeJoin root  inner join, left key:test.t2.a, test.t2.b, right key:test.t1.a, test.t1.b",
				"  ├─TableReader(Build) root  data:TableRangeScan",
				"  │ └─TableRangeScan cop[tikv] table:t1 range:[1,1], keep order:true, stats:pseudo",
				"  └─TableReader(Probe) root  data:Selection",
				"    └─Selection cop[tikv]  gt(test.t2.c, 10)",
				"      └─TableRangeScan cop[tikv] table:t2 range:[1,1], keep order:true, stats:pseudo"))
	}

	// instance-plan-cache-with-prepare
	{
		tk1 := prepareSharedTestKit(t)
		tk1.MustExec("set global tidb_enable_instance_plan_cache = 1;")
		tk1.MustExec("create table t(a timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), b int, c int, primary key(a), unique key(b,c));")
		tk1.MustExec("insert into t(b,c) value (1,1);")
		tk1.MustExec("prepare stmt from 'update t set a = NOW(6) where b = ? and c = ?';")
		tk1.MustExec("set @a = 1;")
		tk1.MustExec("execute stmt using @a, @a;")
		tk1.MustExec("set time_zone='+1:00';")
		tk1.MustExec("execute stmt using @a, @a;")
		tk1.MustExec("execute stmt using @a, @a;")
		tk1.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test;")
		tk2.MustExec("prepare stmt from 'update t set a = NOW(6) where b = ? and c = ?';")
		tk2.MustExec("set @a = 1;")
		tk2.MustExec("execute stmt using @a, @a;")
		tk2.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk2.MustExec("admin check table t;")
		tk2.MustExec("set global tidb_enable_instance_plan_cache = 0;")
	}

	// constant-group-having-firstrow-pushdown
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t0 (c0 int)")
		tk.MustExec("create table t84 (c0 int)")
		tk.MustExec("insert into t0 values (1), (0), (NULL)")
		tk.MustExec("insert into t84 values (1), (0), (NULL)")

		baseQuery := "SELECT /* issue:65945 */ t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL ORDER BY t84.c0"
		trueQuery := "SELECT /* issue:65945 */ t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING t84.c0 ORDER BY t84.c0"
		notQuery := "SELECT /* issue:65945 */ t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING NOT (t84.c0) ORDER BY t84.c0"
		isNullQuery := "SELECT /* issue:65945 */ t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING (t84.c0 IS NULL) ORDER BY t84.c0"

		tk.MustQuery(baseQuery).Check(testkit.Rows("1"))
		tk.MustQuery(trueQuery).Check(testkit.Rows("1"))
		tk.MustQuery(notQuery).Check(testkit.Rows())
		tk.MustQuery(isNullQuery).Check(testkit.Rows())
		tk.MustQuery(`SELECT /* issue:65945 */ t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING t84.c0
UNION ALL
SELECT t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING NOT (t84.c0)
UNION ALL
SELECT t84.c0 FROM t84 NATURAL RIGHT JOIN t0 WHERE true GROUP BY NULL HAVING (t84.c0 IS NULL)`).Check(testkit.Rows("1"))
	}

	// virtual-generated-column-substitute
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("CREATE TABLE t0(id int default 1, c0 NUMERIC UNSIGNED ZEROFILL , c1 DECIMAL UNSIGNED  AS (c0) VIRTUAL NOT NULL UNIQUE);")
		tk.MustExec("insert ignore into t0(c0) values (null);")
		tk.MustQuery("select * from t0;").Check(testkit.Rows("1 <nil> 0"))

		tk.MustExec("set @@tidb_enable_unsafe_substitute=1")
		tk.MustExec("CREATE TABLE t1(id int default 1, c0 char(10) , c1 char(10) AS (c0) VIRTUAL NOT NULL UNIQUE);")
		tk.MustExec("insert ignore into t1(c0) values (null);")
		tk.MustQuery("select * from t1;").Check(testkit.Rows("1 <nil> "))
	}

	// abs-max-binary-literal-group-by-unique-key
	{
		tk := prepareSharedTestKit(t)
		expectedRows := testkit.Rows("0")
		expectedWarnings := testkit.RowsWithSep("|", "Warning|1292|Truncated incorrect DOUBLE value: '*'")
		runQuery := func(createTableSQL, query string) (rows, warnings [][]any) {
			t.Helper()
			tk.MustExec("drop table if exists t0")
			tk.MustExec(createTableSQL)
			tk.MustExec("insert ignore into t0 values (1)")
			rows = tk.MustQuery(query).Rows()
			warnings = tk.MustQuery("show warnings").Rows()
			return
		}

		for _, aggFunc := range []string{"max", "min"} {
			query := fmt.Sprintf("select abs(%s(b'101010')) as c3 from t0 as tom8 group by tom8.c0", aggFunc)
			uniqueRows, uniqueWarnings := runQuery("create table t0(c0 numeric zerofill not null unique)", query)
			plainRows, plainWarnings := runQuery("create table t0(c0 numeric)", query)

			require.Equalf(t, expectedRows, uniqueRows,
				"aggFunc=%s uniqueWarnings=%v", aggFunc, uniqueWarnings)
			require.Equalf(t, expectedRows, plainRows,
				"aggFunc=%s plainWarnings=%v", aggFunc, plainWarnings)
			require.Equalf(t, expectedWarnings, uniqueWarnings,
				"aggFunc=%s uniqueRows=%v", aggFunc, uniqueRows)
			require.Equalf(t, expectedWarnings, plainWarnings,
				"aggFunc=%s plainRows=%v", aggFunc, plainRows)
		}
	}

	// join-reorder-adds-selection
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t0(vkey integer, c3 varchar(0));")
		tk.MustExec("create table t1(vkey integer, c10 integer);")
		tk.MustExec("create table t2(c12 integer, c13 integer, c14 varchar(0), c15 double);")
		tk.MustExec("create table t3(vkey varchar(0), c20 integer);")
		tk.MustQuery("explain format='plan_tree' select 0 from t2 join(t3 join t0 a on 0) left join(t1 b left join t1 c on 0) on(c20 = b.vkey) on(c13 = a.vkey) join(select c14 d from(t2 join t3 on c12 = vkey)) e on(c3 = d) where nullif(c15, case when(c.c10) then 0 end);").Check(testkit.Rows(
			"Projection root  0->Column",
			"└─HashJoin root  inner join, equal:[eq(Column, Column)]",
			"  ├─HashJoin(Build) root  inner join, equal:[eq(test.t0.c3, test.t2.c14)]",
			"  │ ├─Selection(Build) root  if(eq(test.t2.c15, cast(case(test.t1.c10, 0), double BINARY)), NULL, test.t2.c15)",
			"  │ │ └─HashJoin root  left outer join, left side:HashJoin, equal:[eq(test.t3.c20, test.t1.vkey)]",
			"  │ │   ├─HashJoin(Build) root  inner join, equal:[eq(test.t0.vkey, test.t2.c13)]",
			"  │ │   │ ├─TableDual(Build) root  rows:0",
			"  │ │   │ └─TableReader(Probe) root  data:Selection",
			"  │ │   │   └─Selection cop[tikv]  not(isnull(test.t2.c13))",
			"  │ │   │     └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"  │ │   └─Projection(Probe) root  test.t1.vkey, <nil>->test.t1.c10",
			"  │ │     └─TableReader root  data:Selection",
			"  │ │       └─Selection cop[tikv]  not(isnull(test.t1.vkey))",
			"  │ │         └─TableFullScan cop[tikv] table:b keep order:false, stats:pseudo",
			"  │ └─Projection(Probe) root  test.t2.c12, test.t2.c14, test.t2.c12->Column",
			"  │   └─TableReader root  data:Selection",
			"  │     └─Selection cop[tikv]  not(isnull(test.t2.c14))",
			"  │       └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"  └─Projection(Probe) root  cast(test.t3.vkey, bigint(0) BINARY)->Column",
			"    └─Selection root  eq(cast(cast(test.t3.vkey, bigint(0) BINARY), double BINARY), cast(test.t3.vkey, double BINARY))",
			"      └─TableReader root  data:TableFullScan",
			"        └─TableFullScan cop[tikv] table:t3 keep order:false, stats:pseudo"))
	}

	// issue-58999-view-equality-expression-join-key-panic
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("CREATE TABLE t0(c2 TINYINT)")
		tk.MustExec("CREATE VIEW v0(c0) AS SELECT false FROM t0")
		tk.MustQuery("SELECT /* issue:58999 */ 1 FROM t0, v0 WHERE t0.c2=(-(-1|v0.c0))").Check(testkit.Rows())
	}

	// Regression test for https://github.com/pingcap/tidb/issues/66339
	// Read-only user variables with uppercase names should be converted to constant
	// and use IndexRangeScan, same as lowercase names.
	// issue-66339-readonly-var-uppercase-uses-index-range
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t(a int, key(a))")
		tk.MustExec("set @a=1")
		tk.MustHavePlan("select a from t where a=@a", "IndexRangeScan")
		tk.MustExec("set @A=1")
		tk.MustHavePlan("select a from t where a=@A", "IndexRangeScan")
	}

	// plan-cache-explain-for-connection
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t(a int, b int, c int)")
		tk.MustExec("create table tt(a int, index idx(a))")
		tk.MustExec("prepare stmt from 'select * from t where b > (select a from tt where tt.a = t.a and t.b  >= ? and t.b <= ?)'")
		tk.MustExec("set @a=1, @b=100")
		tk.MustExec("execute stmt using @a, @b")
		tkProcess := tk.Session().ShowProcess()
		ps := []*sessmgr.ProcessInfo{tkProcess}
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
		tk.MustQuery("select @@last_plan_from_cache;").Check(testkit.Rows("0"))
		tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).MultiCheckContain([]string{"IndexRangeScan"})
	}

	// issue-66610-normal-vs-prepared-hashagg
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t0(c0 float unsigned)")
		tk.MustExec(`insert into t0 (c0)
with recursive seq as (
    select 1 as n
    union all
    select n + 1 from seq where n < 1000
)
select rand() * 10000 from seq`)
		tk.MustExec("create index i54 on t0(c0)")
		tk.MustExec("set @a = 107237831")
		tk.MustExec("set @b = '\t'")
		tk.MustExec("set @c = 240227228")
		tk.MustExec("set @d = 160227190")
		tk.MustExec("set @e = 'B'")

		explainRows := testkit.Rows(
			"Projection 0.00 root  107237831->Column#7, reverse(cast(and(0, istrue_with_null(test.t0.c0)), var_string(20)))->Column#8, test.t0.c0",
			"└─TableDual 0.00 root  rows:0")

		tk.MustQuery("select /* issue:66610 */ 107237831, reverse(((radians('\t')) and (t0.c0))), t0.c0 from t0 where 240227228 group by t0.c0 having max(concat_ws(160227190, 'B'));").Check(testkit.Rows())
		tk.MustQuery("explain format='brief' select /* issue:66610 */ 107237831, reverse(((radians('\t')) and (t0.c0))), t0.c0 from t0 where 240227228 group by t0.c0 having max(concat_ws(160227190, 'B'));").Check(explainRows)

		tk.MustExec("prepare stmt66610 from 'select ?, reverse(((radians(?)) and (t0.c0))), t0.c0 from t0 where ? group by t0.c0 having max(concat_ws(?, ?));'")
		tk.MustQuery("execute stmt66610 using @a, @b, @c, @d, @e").Check(testkit.Rows())
		tk.MustExec("deallocate prepare stmt66610")

		tk.MustExec("prepare stmt66610 from 'explain format=''brief'' select ?, reverse(((radians(?)) and (t0.c0))), t0.c0 from t0 where ? group by t0.c0 having max(concat_ws(?, ?));'")
		tk.MustQuery("execute stmt66610 using @a, @b, @c, @d, @e").Check(explainRows)
		tk.MustExec("deallocate prepare stmt66610")

		tk.MustQuery("explain format='brief' select 107237831, reverse(((radians('\t')) and (t0.c0))), t0.c0 from t0 where 240227228 group by t0.c0 having min(concat_ws(160227190, 'B'));").Check(explainRows)
		tk.MustExec("prepare stmt66610 from 'explain format=''brief'' select ?, reverse(((radians(?)) and (t0.c0))), t0.c0 from t0 where ? group by t0.c0 having min(concat_ws(?, ?));'")
		tk.MustQuery("execute stmt66610 using @a, @b, @c, @d, @e").Check(explainRows)
		tk.MustExec("deallocate prepare stmt66610")
	}

	// issue-66607-normal-vs-prepared-streamagg
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t5(c0 numeric unsigned zerofill)")
		tk.MustExec(`insert into t5 (c0)
with recursive seq as (
    select 1 as n
    union all
    select n + 1 from seq where n < 1000
)
select rand() * 1000000 from seq`)
		tk.MustExec("create index i0 on t5(c0 asc)")
		tk.MustExec("set @a = 1794240494")
		tk.MustExec("set @b = true")
		tk.MustExec("set @c = 'g3h'")

		explainRows := testkit.Rows(
			"Projection 0.00 root  1->Column#6",
			"└─TableDual 0.00 root  rows:0")

		tk.MustQuery("select /* issue:66607 */ (binary (((1794240494) regexp (true)))) from t5 group by t5.c0 having max('g3h');").Check(testkit.Rows())
		tk.MustQuery("explain format='brief' select /* issue:66607 */ (binary (((1794240494) regexp (true)))) from t5 group by t5.c0 having max('g3h');").Check(explainRows)

		tk.MustExec("prepare stmt66607 from 'select /* issue:66607 */ (binary (((?) regexp (?)))) from t5 group by t5.c0 having max(?);'")
		tk.MustQuery("execute stmt66607 using @a, @b, @c").Check(testkit.Rows())
		tk.MustExec("deallocate prepare stmt66607")

		tk.MustExec("prepare stmt66607 from 'explain format=''brief'' select /* issue:66607 */ (binary (((?) regexp (?)))) from t5 group by t5.c0 having max(?);'")
		tk.MustQuery("execute stmt66607 using @a, @b, @c").Check(explainRows)
		tk.MustExec("deallocate prepare stmt66607")
	}

	// issue-66399-outer-join-eliminate-must-keep-parent-join-condition-columns
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("set tidb_enable_outer_join_reorder=0")
		tk.MustExec("create table d(col_varchar_1024_not_null varchar(1024) not null, col_decimal_not_null decimal(10,0) not null, col_datetime_not_null datetime not null, col_int_not_null int not null)")
		tk.MustExec("create table f(col_datetime datetime default null, pk int not null)")
		tk.MustExec("create table m(col_varchar_1024_not_null varchar(1024) not null, col_decimal_not_null decimal(10,0) not null, col_datetime_not_null datetime not null, col_int_not_null int not null)")
		tk.MustExec("create table n(col_decimal_not_null decimal(10,0) not null)")

		tk.MustQuery(`SELECT table2.col_int_not_null AS field1
FROM d AS table1
RIGHT JOIN m AS table2 ON table1.col_varchar_1024_not_null = table2.col_varchar_1024_not_null
LEFT JOIN n AS table3 ON table1.col_decimal_not_null = table3.col_decimal_not_null
RIGHT JOIN f AS table4 ON table2.col_datetime_not_null = table4.col_datetime
WHERE table4.pk != 5
GROUP BY field1
HAVING (((field1 <> 6 AND field1 <= 8) OR field1 <> 7) OR field1 <= 9)
ORDER BY field1`).Check(testkit.Rows())
	}

	// issue-63455-point-update-negative-to-unsigned
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table foo (id int primary key, bing bigint unsigned default null)")
		tk.MustExec("insert into foo values (1, 1), (2, null)")

		// With a subquery in assignment, the planner won't use the fast point-update path.
		// It should follow the normal cast behavior and fail in strict SQL mode.
		tk.MustGetErrCode("update foo set bing = (select -1) where id = 2", errno.ErrWarnDataOutOfRange)

		// Fast point-update path should behave the same; before the fix for #63455 it wrapped -1 to MAX_UINT64 without error.
		tk.MustGetErrCode("update foo set bing = -1 where id = 2", errno.ErrWarnDataOutOfRange)
	}

	// issue-67534-point-update-unsigned-decimal-negative
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table foo (id int primary key, bing decimal(10, 0) unsigned default null)")
		tk.MustExec("insert into foo values (1, 1), (2, null)")

		// With a subquery in assignment, the planner won't use the fast point-update path.
		// It should follow the normal cast behavior and fail in strict SQL mode.
		tk.MustGetErrCode("update foo set bing = (select -1) where id = 2", errno.ErrWarnDataOutOfRange)

		// Fast point-update path should behave the same; before the fix for #67534 it might wrap -1 using CAST semantics.
		tk.MustGetErrCode("update foo set bing = -1 where id = 2", errno.ErrWarnDataOutOfRange)
	}

	// issue-67534-point-update-unsigned-real-negative
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table foo (id int primary key, bing double unsigned default null)")
		tk.MustExec("insert into foo values (1, 1), (2, null)")

		// With a subquery in assignment, the planner won't use the fast point-update path.
		// It should follow the normal cast behavior and fail in strict SQL mode.
		tk.MustGetErrCode("update foo set bing = (select -1) where id = 2", errno.ErrWarnDataOutOfRange)

		// Fast point-update path should behave the same; before the fix for #67534 it might wrap -1 using CAST semantics.
		tk.MustGetErrCode("update foo set bing = -1 where id = 2", errno.ErrWarnDataOutOfRange)
	}

	// issue-67534-point-update-set-int-assignment
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table foo (id int primary key, bing set('1','2','3') default null)")
		tk.MustExec("insert into foo values (1, null), (2, null)")

		// With a subquery in assignment, the planner won't use the fast point-update path.
		tk.MustExec("update foo set bing = (select 3) where id = 1")

		// Fast point-update path should have the same enum/set-as-int behavior as the normal UPDATE path.
		tk.MustExec("update foo set bing = 3 where id = 2")

		tk.MustQuery("select id, bing + 0, bing from foo order by id").Check(testkit.Rows(
			"1 3 1,2",
			"2 3 1,2",
		))
	}

	// issue-67967-unionscan-should-eliminate-tabledual-for-null-comparison
	{
		tk := prepareSharedTestKit(t)
		tk.MustExec("create table t_issue_67967 (id bigint not null primary key auto_increment, delete_flag tinyint default null)")

		for _, sql := range []string{
			"begin",
			"insert into t_issue_67967(delete_flag) values (null)",
		} {
			tk.MustExec(sql)
		}
		tk.MustQuery("explain format='brief' select 1 from t_issue_67967 use index() where delete_flag = null").Check(testkit.Rows(
			"Projection 0.00 root  1->Column#4",
			"└─TableDual 0.00 root  rows:0",
		))
		tk.MustQuery("explain format='brief' select 1 from t_issue_67967 where delete_flag = null").Check(testkit.Rows(
			"Projection 0.00 root  1->Column#4",
			"└─TableDual 0.00 root  rows:0",
		))
		tk.MustExec("rollback")
	}

	// issue-64854-in-subquery-inside-not-in-list
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		resetTestDB(t, tk)
		tk.MustExec("create table t0(c1 float8, c2 double, unique(c2, c1))")

		tk.MustQuery(`select /* issue:64854 */ t0.c1 as ca1, t0.c1 as ca2, t0.c2 as ca3
			from t0
			where ((t0.c2) in (select t0.c1 as ca4 from t0)) not in
				(((t0.c1 is false)),
				((((binary (null ^ true)) not regexp ((binary bit_length((default(t0.c2))) >> 17))) is not true)))`).Check(testkit.Rows())
	})

	// issue-67802-mutable-user-var-join-cond-should-not-become-inner-side-filter
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		resetTestDB(t, tk)
		tk.MustExec("set @@sql_mode = default")
		tk.MustExec("set @@tidb_enable_inl_join_inner_multi_pattern='OFF'")
		tk.MustExec("set @@tidb_enable_unsafe_substitute=0")

		tk.MustExec("create table t1(a int)")
		tk.MustExec("insert into t1 values (1), (2), (3), (4), (5), (6), (7), (8), (9), (10)")
		tk.MustExec("create table t2(a int)")
		tk.MustExec("insert into t2 values (1), (3), (5), (7), (9)")
		tk.MustExec("create table t3(a int)")
		tk.MustExec("insert into t3 values (1), (4), (7), (10)")
		tk.MustExec("set @var1 = 6")
		tk.MustExec("analyze table t1, t2, t3 all columns")

		query := `SELECT t1.a, t2.a, t3.a, (@var1:= @var1+0) AS var
FROM t1
LEFT JOIN t2 ON t1.a=t2.a AND t2.a < @var1
LEFT JOIN t3 ON t1.a=t3.a AND t3.a < @var1
ORDER BY t1.a, t2.a, t3.a, var`
		tk.MustQuery(query).Check(testkit.Rows(
			"1 1 1 6",
			"2 <nil> <nil> 6",
			"3 3 <nil> 6",
			"4 <nil> 4 6",
			"5 5 <nil> 6",
			"6 <nil> <nil> 6",
			"7 <nil> <nil> 6",
			"8 <nil> <nil> 6",
			"9 <nil> <nil> 6",
			"10 <nil> <nil> 6",
		))
	})

	// constant-left-nulleq-partition-pruning
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		resetTestDB(t, tk)
		tk.MustExec("create table t_range(a int) partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
		tk.MustExec("insert into t_range values (1), (11), (null)")
		tk.MustQuery("select /* issue:65991 */ a from t_range where 1 <=> a").Check(testkit.Rows("1"))
		tk.MustQuery("select /* issue:65991 */ a from t_range where null <=> a").Check(testkit.Rows("<nil>"))

		tk.MustExec("create table t_range_cols(a int) partition by range columns(a) (partition p0 values less than (10), partition p1 values less than (maxvalue))")
		tk.MustExec("insert into t_range_cols values (1), (11), (null)")
		tk.MustQuery("select /* issue:65991 */ a from t_range_cols where 1 <=> a").Check(testkit.Rows("1"))
		tk.MustQuery("select /* issue:65991 */ a from t_range_cols where null <=> a").Check(testkit.Rows("<nil>"))
	})

	// issue-66706-decimal-scale-leak-through-sign-view-predicate
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		resetTestDB(t, tk)
		tk.MustExec("CREATE TABLE t0(c0 NUMERIC)")
		tk.MustExec("CREATE TABLE t1 LIKE t0")
		tk.MustExec("REPLACE INTO t0 VALUES (-1780864408)")
		tk.MustExec("INSERT INTO t1 VALUES (1448472626)")
		tk.MustExec("CREATE OR REPLACE VIEW v0(c0) AS SELECT 0.99 FROM t1, t0")

		tk.MustQuery("SELECT /* issue:66706 */ v0.c0 FROM v0 WHERE SIGN(v0.c0)").Check(testkit.Rows("0.99"))
		tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows())
		tk.MustQuery("SELECT /* issue:66706 */ ref0 FROM (SELECT v0.c0 AS ref0, SIGN(v0.c0) AS ref1 FROM v0) AS s WHERE ref1").Check(testkit.Rows("0.99"))
		tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows())
	})

	// issue-72560-order-by-null-constant-arithmetic-uses-index-order
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		resetTestDB(t, tk)
		tk.MustExec("create table t (id int primary key, c int not null, key i(c))")
		tk.MustExec("insert into t values (1, 30), (2, 10), (3, 20)")
		tk.MustExec("analyze table t")
		for _, orderBy := range []string{"null-c desc, id", "null-c, id", "c-null, id", "null+c desc, id", "c+null, id"} {
			tk.MustQuery("select /* issue:72560 */ id from t use index(i) order by " + orderBy).Check(testkit.Rows("1", "2", "3"))
			tk.MustQuery("select /* issue:72560 */ id from t ignore index(i) order by " + orderBy).Check(testkit.Rows("1", "2", "3"))
		}
		// non-NULL constants can still use the index order without a Sort
		query := "select /* issue:72560 */ id from t use index(i) order by 1-c desc, id"
		tk.MustQuery(query).Check(testkit.Rows("2", "3", "1"))
		plan := tk.MustQuery("explain format = 'brief' " + query)
		plan.MultiCheckContain([]string{"index:i(c)", "keep order:true"})
		plan.CheckNotContain("Sort")

		// parameters may become NULL on a later execution, so a cached plan must keep the Sort
		tk.MustExec("set @@tidb_enable_prepared_plan_cache = 1")
		tk.MustExec("prepare s from 'select /* issue:72560 */ id from t use index(i) order by nullif(?, 0) - c desc, id'")
		tk.MustExec("set @p = 1")
		tk.MustQuery("execute s using @p").Check(testkit.Rows("2", "3", "1"))
		tk.MustQuery("execute s using @p").Check(testkit.Rows("2", "3", "1"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("set @p = 0")
		tk.MustQuery("execute s using @p").Check(testkit.Rows("1", "2", "3"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
}

func TestOnlyFullGroupCantFeelUnaryConstant(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int);")
		testKit.MustQuery("select a,min(a) from t where a=-1;").Check(testkit.Rows("<nil> <nil>"))
		testKit.MustQuery("select a,min(a) from t where -1=a;").Check(testkit.Rows("<nil> <nil>"))
	})
}

// TestIssue72289 checks that DISTINCT / UNION / GROUP BY over different grouping() results of the same
// expand operator are not merged, since all of them take the same gid column as the argument.
func TestIssue72289(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table t(a int, b int)")
		tk.MustExec("insert into t values (1, 2)")
		three := testkit.Rows("0 0", "0 1", "1 1")
		tk.MustQuery("select grouping(a) ga, grouping(b) gb from t group by a, b with rollup order by ga, gb").Check(three)
		tk.MustQuery("select distinct grouping(a) ga, grouping(b) gb from t group by a, b with rollup order by ga, gb").Check(three)
		tk.MustQuery("select distinct grouping(b) gb, grouping(a) ga from t group by a, b with rollup order by ga, gb").Check(testkit.Rows("0 0", "1 0", "1 1"))
		tk.MustQuery("select distinct grouping(a, b), grouping(b, a) from t group by a, b with rollup order by 1, 2").Check(testkit.Rows("0 0", "1 2", "3 3"))
		tk.MustQuery("select distinct grouping(a), grouping(b), grouping(a, b) from t group by a, b with rollup order by 1, 2").Check(testkit.Rows("0 0 0", "0 1 1", "1 1 3"))
		tk.MustQuery("select ga, gb from (select grouping(a) ga, grouping(b) gb from t group by a, b with rollup) tmp group by ga, gb order by ga, gb").Check(three)
		tk.MustQuery("select grouping(a) ga, grouping(b) gb from t group by a, b with rollup union select grouping(a), grouping(b) from t group by a, b with rollup order by ga, gb").Check(three)
		tk.MustQuery("select grouping(a) ga, grouping(b) gb from t group by a, b with rollup union all select grouping(a), grouping(b) from t group by a, b with rollup order by ga, gb").
			Check(testkit.Rows("0 0", "0 0", "0 1", "0 1", "1 1", "1 1"))
		tk.MustQuery("select grouping(a), grouping(b) from t group by a, b with rollup intersect select grouping(a), grouping(b) from t group by a, b with rollup order by 1, 2").Check(three)
		// the same grouping() results are still merged.
		tk.MustQuery("select distinct grouping(a) ga, grouping(a) ga2 from t group by a, b with rollup order by ga").Check(testkit.Rows("0 0", "1 1"))
		// prepared statement and plan cache.
		tk.MustExec("prepare stmt from 'select distinct grouping(a) ga, grouping(b) gb from t where a >= ? group by a, b with rollup order by ga, gb'")
		tk.MustExec("set @v = 0")
		tk.MustQuery("execute stmt using @v").Check(three)
		tk.MustQuery("execute stmt using @v").Check(three)
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
}

// TestDuplicateExpressionIndexOrdering covers the case where several expression indexes on one
// table repeat the same expression. DDL creates one hidden generated column per index, and the
// ORDER BY expression is substituted with only one of them, so the chosen plan used to depend on
// Go map iteration order and flipped between plan builds of the same statement.
func TestDuplicateExpressionIndexOrdering(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_dup_expr_idx")
	tk.MustExec(`create table t_dup_expr_idx (
		ns varchar(64) not null,
		s  varchar(64),
		st int not null,
		k  int not null,
		primary key (ns, st))`)
	tk.MustExec("create index idx_default on t_dup_expr_idx (ns, (lower(s)), st)")
	tk.MustExec("create index idx_k on t_dup_expr_idx (ns, k, (lower(s)), st)")
	tk.MustExec("create index idx_s on t_dup_expr_idx (ns, s, (lower(s)), st)")
	tk.MustExec("create index idx_st on t_dup_expr_idx (ns, st, (lower(s)))")
	for i := range 200 {
		tk.MustExec(fmt.Sprintf("insert into t_dup_expr_idx values ('ns%d', 'S%d', %d, %d)", i%4, i, i, i%5))
	}
	tk.MustExec("analyze table t_dup_expr_idx")

	// Reports the index that supplies the ordering, or "sorted" when the plan had to sort
	// instead. Naming the index alone is not enough: a plan that scans the right index with
	// keep order:false and sorts on top still reads the whole range.
	orderingIndex := func(sql string) string {
		name := "no-index"
		for _, row := range tk.MustQuery("explain format='brief' " + sql).Rows() {
			op := fmt.Sprintf("%v", row[0])
			if strings.Contains(op, "TopN") || strings.Contains(op, "Sort") {
				return "sorted"
			}
			if !strings.Contains(op, "IndexRangeScan") {
				continue
			}
			if !strings.Contains(fmt.Sprintf("%v", row[4]), "keep order:true") {
				continue
			}
			obj := fmt.Sprintf("%v", row[3])
			name = obj[strings.Index(obj, "index:")+len("index:"):]
			name = name[:strings.Index(name, "(")]
		}
		return name
	}

	for _, c := range []struct{ sql, index string }{
		// Only ns is bound, so the index that orders by the expression right after ns wins.
		{"select ns, st from t_dup_expr_idx where ns = 'ns0' order by lower(s), st limit 5", "idx_default"},
		// k is bound too, so the expression is the next ordering column of idx_k.
		{"select ns, st from t_dup_expr_idx where ns = 'ns0' and k = 1 order by lower(s), st limit 5", "idx_k"},
	} {
		// Repeat: the bug reproduced only intermittently, in proportion to the number of
		// duplicate-expression indexes.
		for range 20 {
			require.Equal(t, c.index, orderingIndex(c.sql), "sql: %s", c.sql)
		}
		require.Equal(t, c.index, orderingIndex("/* issue:70708 */ "+c.sql))
	}
}

func TestExpressionIndexMergeSort(t *testing.T) {
	t.Run("nullability", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec(`create table t_order_null (
			id int primary key, s varchar(20),
			g varchar(20) as (lower(s)) virtual,
			gn varchar(20) as (lower(s)) virtual not null,
			key ig(g,id), key ign(gn,id))`)
		// INSERT IGNORE coerces NULL to '' for gn, so the generated expressions
		// alone do not establish that g and gn have the same index ordering.
		tk.MustExec("insert ignore into t_order_null(id,s) values (1,''),(2,null),(3,'A')")
		for _, sortCol := range []string{"g", "gn"} {
			t.Run(sortCol, func(t *testing.T) {
				for _, index := range []string{"ig", "ign"} {
					for _, direction := range []string{"asc", "desc"} {
						for _, limit := range []int{1, 3} {
							suffix := fmt.Sprintf(" order by %s %s,id limit %d", sortCol, direction, limit)
							want := tk.MustQuery("select id,s,g,gn from t_order_null ignore index(ig,ign)" + suffix).Rows()
							sql := "select id,s,g,gn from t_order_null force index(" + index + ")" + suffix
							require.Equal(t, want, tk.MustQuery(sql).Rows(), sql)
						}
					}
				}
			})
		}
	})
	t.Run("unionIndexMerge", func(t *testing.T) {
		for _, partitioned := range []bool{false, true} {
			t.Run(fmt.Sprintf("partitioned=%v", partitioned), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set tidb_partition_prune_mode='dynamic'")
				ddl := `create table t_order_merge (
					id int primary key, a int, b int, s varchar(20),
					key ia(a,(lower(s))), key ib(b,(lower(s))))`
				if partitioned {
					ddl += ` partition by range(id) (partition p0 values less than (3), partition p1 values less than (maxvalue))`
				}
				tk.MustExec(ddl)
				// id=3 is returned by both partial paths and must still be deduplicated.
				tk.MustExec("insert into t_order_merge values (1,1,0,'B'),(2,0,1,'a'),(3,1,1,'C'),(4,2,0,'D'),(5,0,2,'e')")
				for _, predicate := range []string{"a=1 or b=1", "a in (1,2) or b in (1,2)"} {
					for _, direction := range []string{"asc", "desc"} {
						for _, limit := range []int{1, 5} {
							suffix := fmt.Sprintf(" where %s order by lower(s) %s limit %d", predicate, direction, limit)
							sql := "select /*+ use_index_merge(t_order_merge,ia,ib) */ id,s from t_order_merge" + suffix
							want := tk.MustQuery("select id,s from t_order_merge ignore index(ia,ib)" + suffix).Rows()
							tk.MustQuery(sql).Check(want)
							plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + sql).Rows())
							require.Contains(t, plan, "IndexMerge", sql)
							require.Contains(t, plan, "keep order:true", sql)
							require.NotContains(t, plan, "TopN", sql)
							require.NotContains(t, plan, "Sort", sql)
						}
					}
				}
			})
		}
	})

	t.Run("prefixColumns", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_partition_prune_mode='dynamic'")
		tk.MustExec(`create table t_merge_prefix (
			id int primary key, s varchar(20),
			g1 varchar(20) as (lower(s)) virtual,
			g2 varchar(20) as (lower(s)) virtual,
			g3 varchar(20) as (lower(s)) virtual,
			key ix(g1(1), g2))
			partition by range(id) (
				partition p0 values less than (10),
				partition p1 values less than (maxvalue))`)
		tk.MustExec("insert into t_merge_prefix(id,s) values (1,'ab'),(11,'aa')")
		// g1 exists in the index schema but only stores a prefix; g3 is absent.
		// Both must use the complete g2 values for the cross-partition merge.
		for _, sortCol := range []string{"g1", "g2", "g3"} {
			t.Run(sortCol, func(t *testing.T) {
				for _, order := range []string{"asc", "desc"} {
					want := testkit.Rows("11 aa aa", "1 ab ab")
					if order == "desc" {
						want = testkit.Rows("1 ab ab", "11 aa aa")
					}
					for _, limit := range []int{1, 2} {
						// Keep the residual predicate on the table side to isolate sorting
						// from prefix-index filtering and still build a point prefix range.
						sql := "select id,s,g3 from t_merge_prefix force index(ix) " +
							"where (g1='aa' and s='aa') or (g1='ab' and s='ab') " +
							fmt.Sprintf("order by %s %s limit %d", sortCol, order, limit)
						plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + sql).Rows())
						require.Contains(t, plan, "IndexLookUp", sql)
						require.Contains(t, plan, "keep order:true", sql)
						require.NotContains(t, plan, "TopN", sql)
						require.NotContains(t, plan, "Sort", sql)
						require.Equal(t, want[:limit], tk.MustQuery(sql).Rows(), sql)
					}
				}
			})
		}
	})
	for _, partitioned := range []bool{false, true} {
		t.Run(fmt.Sprintf("partitioned=%v", partitioned), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_partition_prune_mode='dynamic'")
			ddl := `create table t_merge_expr (
				id bigint primary key, ns int, s varchar(20),
				g varchar(20) generated always as (lower(s)) virtual,
				key ix(ns, (lower(s))))`
			if partitioned {
				ddl += ` partition by range(id) (
					partition p0 values less than (10),
					partition p1 values less than (maxvalue))`
			}
			tk.MustExec(ddl)
			tk.MustExec("insert into t_merge_expr(id,ns,s) values (1,1,'B'),(11,1,'a'),(2,2,'D'),(12,2,'c')")
			for _, predicate := range []string{"ns = 1", "ns in (1,2)"} {
				for _, fields := range []string{"id, g", "id, s, g"} {
					for _, order := range []string{"asc", "desc"} {
						// g and the index's hidden column have different IDs. Covering scans
						// merge output rows, while lookups merge rows from the index side.
						suffix := " where " + predicate + " order by g " + order + " limit 3"
						sql := "select " + fields + " from t_merge_expr force index(ix)" + suffix
						plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + sql).Rows())
						require.NotContains(t, plan, "TopN", sql)
						require.NotContains(t, plan, "Sort", sql)
						require.Contains(t, plan, "keep order:true", sql)
						if fields == "id, g" {
							require.Contains(t, plan, "IndexReader", sql)
						} else {
							require.Contains(t, plan, "IndexLookUp", sql)
						}
						want := tk.MustQuery("select " + fields + " from t_merge_expr ignore index(ix)" + suffix).Rows()
						tk.MustQuery(sql).Check(want)
					}
				}
			}
		})
	}
}

func TestIssue70706(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table articles (
		id int primary key,
		title varchar(200),
		fulltext index idx_title(title)
	)`)
	tk.MustExec(`insert into articles values
		(1, 'MySQL Tutorial'),
		(2, 'MySQL vs. PostgreSQL')`)
	tk.MustExec("set @@tidb_enable_local_match_against = on")

	tk.MustQuery("select id, title from articles where match(title) against('+PostgreSQL' in boolean mode)").
		Check(testkit.Rows("2 MySQL vs. PostgreSQL"))
	tk.MustQuery("explain format = 'brief' select id, title from articles group by id, title having match(title) against('+PostgreSQL' in boolean mode)")
	tk.MustQuery("select id, title from articles group by id, title having match(title) against('+PostgreSQL' in boolean mode)").
		Check(testkit.Rows("2 MySQL vs. PostgreSQL"))
	tk.MustQuery("select id, title from articles having match(title) against('+PostgreSQL' in boolean mode)").
		Check(testkit.Rows("2 MySQL vs. PostgreSQL"))
}

func TestLocalMatchAgainstPlanIdentity(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table articles (id int primary key, title varchar(200))")
	tk.MustExec("insert into articles values (1, 'apple banana'), (2, 'apple'), (3, 'start party article')")

	// A BOOLEAN MODE search evaluated in TiDB and a natural-language search
	// over the same column and string are two predicates; neither is dropped
	// as a duplicate of the other, whichever comes first.
	tk.MustExec("set @@tidb_enable_local_match_against = on")
	for _, sql := range []string{
		"select id from articles where match(title) against('+apple -banana' in boolean mode) and match(title) against('+apple -banana')",
		"select id from articles where match(title) against('+apple -banana') and match(title) against('+apple -banana' in boolean mode)",
	} {
		matches := 0
		for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
			matches += strings.Count(row[4].(string), "match_against(")
		}
		require.Equal(t, 2, matches, sql)
	}

	// The switch is part of the plan cache key: a plan cached with it off
	// matches substrings through the ILIKE fallback, which the plan built with
	// it on does not.
	tk.MustExec("set @@tidb_enable_local_match_against = off")
	tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = on")
	tk.MustExec("prepare st from 'select id from articles where match(title) against(''+art'' in boolean mode)'")
	tk.MustQuery("execute st").Check(testkit.Rows("3"))
	tk.MustQuery("execute st").Check(testkit.Rows("3"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @@tidb_enable_local_match_against = on")
	tk.MustQuery("execute st").Check(testkit.Rows())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set @@tidb_enable_local_match_against = off")
	tk.MustQuery("execute st").Check(testkit.Rows("3"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

// TestMatchAgainstKeepsItsColumns checks that predicate propagation leaves the
// columns of a MATCH alone. An equality does not make its two sides
// interchangeable to MATCH, which tokenizes the column's text instead of
// comparing it under the collation, and a MATCH rebuilt over other arguments
// loses the search modifier and where it is evaluated.
func TestMatchAgainstKeepsItsColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	matchArgs := func(sql string) []string {
		var out []string
		for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
			info := row[4].(string)
			for {
				i := strings.Index(info, "match_against(")
				if i < 0 {
					break
				}
				info = info[i+len("match_against("):]
				out = append(out, info[:strings.Index(info, ")")])
			}
		}
		return out
	}

	// 'THE' = 'the' under the column's collation, but stopwords are compared
	// under collation_server, utf8mb4_bin here: 'the' is a stopword and is not
	// indexed, 'THE' is a word. A MATCH reading the constant 'the' instead of
	// the column would find neither row.
	tk.MustExec("create table c (id int primary key, a varchar(200) collate utf8mb4_general_ci)")
	tk.MustExec("insert into c values (1, 'THE'), (2, 'the')")
	tk.MustExec("set names utf8mb4 collate utf8mb4_general_ci")
	tk.MustExec("set @@collation_server = utf8mb4_bin")
	tk.MustExec("set @@tidb_enable_local_match_against = on")
	tk.MustQuery("select id from c where a = 'the' order by id").Check(testkit.Rows("1", "2"))
	tk.MustQuery("select id from c where a = 'the' and match(a) against('+THE' in boolean mode) order by id").
		Check(testkit.Rows("1"))
	// Words are compared under the column's collation, as in InnoDB.
	tk.MustExec("insert into c values (3, 'café'), (4, 'cafe')")
	tk.MustQuery("select id from c where match(a) against('CAFE' in boolean mode) order by id").
		Check(testkit.Rows("3", "4"))
	// One MATCH compares under one collation, so its columns must share it.
	tk.MustExec("create table c2 (a text collate utf8mb4_general_ci, b text collate utf8mb4_bin)")
	tk.MustContainErrMsg("select * from c2 where match(a, b) against('x' in boolean mode)",
		"MATCH ... AGAINST over columns of different collations")

	// Columns an equality ties, which propagation substitutes for one another
	// when their collation is binary.
	tk.MustExec("create table vb (id int primary key, a varbinary(200), b varbinary(200))")
	tk.MustExec("insert into vb values (1, 'foo bar', 'foo bar'), (2, 'foo', 'baz'), (3, 'baz', 'baz')")
	tk.MustQuery("select id from vb where a = b and match(a) against('+foo' in boolean mode)").
		Check(testkit.Rows("1"))
	tk.MustQuery("select t1.id from vb t1 join vb t2 on t1.a = t2.a where match(t1.a) against('+foo' in boolean mode) order by t1.id").
		Check(testkit.Rows("1", "2"))

	// With the switch off, the MATCH a columnar index answers keeps its column
	// too.
	tk.MustExec("set @@tidb_enable_local_match_against = off")
	require.Equal(t, []string{`"foo", test.c.a`},
		matchArgs("select id from c where a = 'foo' and match(a) against('foo')"))
	require.Equal(t, []string{`"foo", test.vb.a`},
		matchArgs("select id from vb where a = b and match(a) against('foo')"))
}

func TestIssue73346(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p (id bigint primary key, state varchar(20) not null)")
	tk.MustExec("create table i (id bigint primary key, p_id bigint not null, e_id bigint not null, excluded tinyint not null, unique key uk(p_id,e_id), key pe(p_id,excluded,e_id), key ep(excluded,p_id,e_id))")
	tk.MustExec(`insert into p with recursive c(n) as (select 1 union all select n+1 from c where n<1000)
		select n, if(n%9=0,'pending','paid') from c`)
	tk.MustExec(`insert into i select p.id*10+k, p.id, p.id*10+k, (p.id*10+k)%6=0
		from p join (select 0 k union all select 1 union all select 2 union all select 3 union all select 4 union all select 5) d`)
	h := dom.StatsHandle()
	analyze := func(table string) {
		require.NoError(t, h.Usage().DumpStatsDeltaToKV(true))
		tk.MustExec("analyze table " + table)
		require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	}
	analyze("p")
	analyze("i")
	parents := make([]string, 100)
	allChildren := make([]string, len(parents))
	for i := range parents {
		id := 100 + i*7
		parents[i] = fmt.Sprint(id)
		allChildren[i] = fmt.Sprint(id*10 + 1)
	}
	children := allChildren[:50]
	query := func(p, e []string) string {
		return "select i.id from p join i on p.id=i.p_id where p.state in ('paid','pending') and i.excluded=0 and p.id in (" +
			strings.Join(p, ",") + ") and i.e_id in (" + strings.Join(e, ",") + ")"
	}
	plan := func(sql string) string {
		return fmt.Sprint(tk.MustQuery("explain format='plan_tree' " + sql).Rows())
	}
	large := query(parents, children)
	// At the threshold, the 5,000 unique keys still use BatchPointGet.
	// Lowering it by one lets the same query choose the sparse p_id prefix.
	tk.MustExec("set @@tidb_opt_range_max_count = 5000")
	require.Contains(t, plan(large), "Batch_Point_Get root table:i")
	tk.MustExec("set @@tidb_opt_range_max_count = 4999")
	sparsePlan := plan(large)
	require.Contains(t, sparsePlan, "index:uk(p_id, e_id) range:[100,100]")
	require.Contains(t, sparsePlan, "in(test.i.e_id")
	tk.MustQuery(large).Sort().Check(testkit.Rows(children...))
	require.Contains(t, plan(query(parents[:2], children[:2])), "Batch_Point_Get root table:i")

	// Swap the list widths so the single-table scans have 50 prefixes for the same 5,000 keys.
	where := " where p_id in (" + strings.Join(parents[:50], ",") + ") and e_id in (" + strings.Join(allChildren, ",") + ")"
	for _, tc := range []struct{ columns, reader string }{
		{"e_id", "IndexReader"},
		{"e_id, excluded", "IndexLookUp"},
	} {
		query := "select " + tc.columns + " from i"
		singlePlan := plan(query + where)
		require.Contains(t, singlePlan, tc.reader)
		require.Contains(t, singlePlan, "index:uk(p_id, e_id) range:[100,100]")
		tk.MustQuery(query + where).Sort().Check(tk.MustQuery(query + " use index(primary)" + where).Sort().Rows())
	}

	// Disabling the threshold keeps full-key BatchPointGet on i. With threshold 32,
	// a single IN on p.id (100 values) cannot shorten further and still uses BatchPointGet on p.
	tk.MustExec("set @@tidb_opt_range_max_count = 0")
	require.Contains(t, plan(large), "Batch_Point_Get root table:i")
	tk.MustExec("set @@tidb_opt_range_max_count = 32")
	require.Contains(t, plan(large), "Batch_Point_Get root table:p")
	tk.MustExec("set @@tidb_opt_range_max_count = default")

	// Keep the same lookup keys, but populate dense prefixes so prefix scans cost more than BatchPointGet.
	for _, parent := range parents {
		tk.MustExec(`insert into i with recursive d(k) as (select 1 union all select k+1 from d where k<500)
			select 100000+?*500+k, ?, 100000+?*500+k, 0 from d`, parent, parent, parent)
	}
	analyze("i")
	require.Contains(t, plan(large), "Batch_Point_Get root table:i")
}

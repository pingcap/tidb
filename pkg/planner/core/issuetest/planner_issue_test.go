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
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

// It's a case for Columns in tableScan and indexScan with double reader
func TestIssue43461(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, index b(b), index b_c(b, c)) partition by hash(a) partitions 4;")
	tk.MustExec("analyze table t")

	stmt, err := parser.New().ParseOneStmt("select * from t use index(b) where b > 1 order by b limit 1", "", "")
	require.NoError(t, err)

	nodeW := resolve.NewNodeW(stmt)
	p, _, err := planner.Optimize(context.TODO(), tk.Session(), nodeW, domain.InfoSchema())
	require.NoError(t, err)
	require.NotNil(t, p)

	var idxLookUpPlan *core.PhysicalIndexLookUpReader
	var ok bool

	for {
		idxLookUpPlan, ok = p.(*core.PhysicalIndexLookUpReader)
		if ok {
			break
		}
		p = p.(base.PhysicalPlan).Children()[0]
	}
	require.True(t, ok)

	is := idxLookUpPlan.IndexPlans[0].(*core.PhysicalIndexScan)
	ts := idxLookUpPlan.TablePlans[0].(*core.PhysicalTableScan)

	require.NotEqual(t, is.Columns, ts.Columns)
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

func Test53726(t *testing.T) {
	// test for RemoveUnnecessaryFirstRow
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t7(c int); ")
	tk.MustExec("insert into t7 values (575932053), (-258025139);")
	tk.MustQuery("select distinct cast(c as decimal), cast(c as signed) from t7").
		Sort().Check(testkit.Rows("-258025139 -258025139", "575932053 575932053"))
	tk.MustQuery("explain select distinct cast(c as decimal), cast(c as signed) from t7").
		Check(testkit.Rows(
			"HashAgg_8 8000.00 root  group by:Column#7, Column#8, funcs:firstrow(Column#7)->Column#3, funcs:firstrow(Column#8)->Column#4",
			"└─TableReader_9 8000.00 root  data:HashAgg_4",
			"  └─HashAgg_4 8000.00 cop[tikv]  group by:cast(test.t7.c, bigint(22) BINARY), cast(test.t7.c, decimal(10,0) BINARY), ",
			"    └─TableFullScan_7 10000.00 cop[tikv] table:t7 keep order:false, stats:pseudo"))

	tk.MustExec("analyze table t7 all columns")
	tk.MustQuery("select distinct cast(c as decimal), cast(c as signed) from t7").
		Sort().
		Check(testkit.Rows("-258025139 -258025139", "575932053 575932053"))
	tk.MustQuery("explain select distinct cast(c as decimal), cast(c as signed) from t7").
		Check(testkit.Rows(
			"HashAgg_6 2.00 root  group by:Column#11, Column#12, funcs:firstrow(Column#11)->Column#3, funcs:firstrow(Column#12)->Column#4",
			"└─Projection_12 2.00 root  cast(test.t7.c, decimal(10,0) BINARY)->Column#11, cast(test.t7.c, bigint(22) BINARY)->Column#12",
			"  └─TableReader_11 2.00 root  data:TableFullScan_10",
			"    └─TableFullScan_10 2.00 cop[tikv] table:t7 keep order:false"))
}

func TestIssue54535(t *testing.T) {
	// test for tidb_enable_inl_join_inner_multi_pattern system variable
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set session tidb_enable_inl_join_inner_multi_pattern='ON'")
	tk.MustExec("create table ta(a1 int, a2 int, a3 int, index idx_a(a1))")
	tk.MustExec("create table tb(b1 int, b2 int, b3 int, index idx_b(b1))")
	tk.MustExec("analyze table ta")
	tk.MustExec("analyze table tb")

	tk.MustQuery("explain SELECT /*+ inl_join(tmp) */ * FROM ta, (SELECT b1, COUNT(b3) AS cnt FROM tb GROUP BY b1, b2) as tmp where ta.a1 = tmp.b1").
		Check(testkit.Rows(
			"Projection_9 9990.00 root  test.ta.a1, test.ta.a2, test.ta.a3, test.tb.b1, Column#9",
			"└─IndexJoin_18 9990.00 root  inner join, inner:HashAgg_16, outer key:test.ta.a1, inner key:test.tb.b1, equal cond:eq(test.ta.a1, test.tb.b1)",
			"  ├─TableReader_45(Build) 9990.00 root  data:Selection_44",
			"  │ └─Selection_44 9990.00 cop[tikv]  not(isnull(test.ta.a1))",
			"  │   └─TableFullScan_43 10000.00 cop[tikv] table:ta keep order:false, stats:pseudo",
			"  └─HashAgg_16(Probe) 9990.00 root  group by:test.tb.b1, test.tb.b2, funcs:count(Column#11)->Column#9, funcs:firstrow(test.tb.b1)->test.tb.b1",
			"    └─IndexLookUp_17 9990.00 root  ",
			"      ├─Selection_14(Build) 9990.00 cop[tikv]  not(isnull(test.tb.b1))",
			"      │ └─IndexRangeScan_12 10000.00 cop[tikv] table:tb, index:idx_b(b1) range: decided by [eq(test.tb.b1, test.ta.a1)], keep order:false, stats:pseudo",
			"      └─HashAgg_15(Probe) 9990.00 cop[tikv]  group by:test.tb.b1, test.tb.b2, funcs:count(test.tb.b3)->Column#11",
			"        └─TableRowIDScan_13 9990.00 cop[tikv] table:tb keep order:false, stats:pseudo"))
	// test for issues/55169
	tk.MustExec("create table t1(col_1 int, index idx_1(col_1));")
	tk.MustExec("create table t2(col_1 int, col_2 int, index idx_2(col_1));")
	tk.MustQuery("select /*+ inl_join(tmp) */ * from t1 inner join (select col_1, group_concat(col_2) from t2 group by col_1) tmp on t1.col_1 = tmp.col_1;").Check(testkit.Rows())
	tk.MustQuery("select /*+ inl_join(tmp) */ * from t1 inner join (select col_1, group_concat(distinct col_2 order by col_2) from t2 group by col_1) tmp on t1.col_1 = tmp.col_1;").Check(testkit.Rows())
}

func TestIssue53175(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t(a int)`)
	tk.MustExec(`set @@sql_mode = default`)
	tk.MustQuery(`select @@sql_mode REGEXP 'ONLY_FULL_GROUP_BY'`).Check(testkit.Rows("1"))
	tk.MustContainErrMsg(`select * from t group by null`, "[planner:1055]Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by")
	tk.MustExec(`create view v as select * from t group by null`)
	tk.MustContainErrMsg(`select * from v`, "[planner:1055]Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by")
	tk.MustExec(`set @@sql_mode = ''`)
	tk.MustQuery(`select * from t group by null`)
	tk.MustQuery(`select * from v`)
}

func TestIssue58476(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("CREATE TABLE t3 (id int PRIMARY KEY,c1 varchar(256),c2 varchar(256) GENERATED ALWAYS AS (concat(c1, c1)) VIRTUAL,KEY (id));")
	tk.MustExec("insert into t3(id, c1) values (50, 'c');")
	tk.MustQuery("SELECT /*+ USE_INDEX_MERGE(`t3`)*/ id FROM `t3` WHERE c2 BETWEEN 'a' AND 'b' GROUP BY id HAVING id < 100 or id > 0;").Check(testkit.Rows())
	tk.MustQuery("explain format='brief' SELECT /*+ USE_INDEX_MERGE(`t3`)*/ id FROM `t3` WHERE c2 BETWEEN 'a' AND 'b' GROUP BY id HAVING id < 100 or id > 0;").
		Check(testkit.Rows(
			`Projection 249.75 root  test.t3.id`,
			`└─Selection 249.75 root  ge(test.t3.c2, "a"), le(test.t3.c2, "b")`,
			`  └─Projection 9990.00 root  test.t3.id, test.t3.c2`,
			`    └─IndexMerge 9990.00 root  type: union`,
			`      ├─IndexRangeScan(Build) 3323.33 cop[tikv] table:t3, index:id(id) range:[-inf,100), keep order:false, stats:pseudo`,
			`      ├─TableRangeScan(Build) 3333.33 cop[tikv] table:t3 range:(0,+inf], keep order:false, stats:pseudo`,
			`      └─TableRowIDScan(Probe) 9990.00 cop[tikv] table:t3 keep order:false, stats:pseudo`))
}

func TestIssues57583(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t1(id int, v1 int, v2 int, v3 int);")
	tk.MustExec(" create table t2(id int, v1 int, v2 int, v3 int);")
	tk.MustQuery("explain select t1.id from t1 join t2 on t1.v1 = t2.v2 intersect select t1.id from t1 join t2 on t1.v1 = t2.v2;").Check(testkit.Rows(
		"HashJoin_15 6393.60 root  semi join, equal:[nulleq(test.t1.id, test.t1.id)]",
		"├─HashJoin_26(Build) 12487.50 root  inner join, equal:[eq(test.t1.v1, test.t2.v2)]",
		"│ ├─TableReader_33(Build) 9990.00 root  data:Selection_32",
		"│ │ └─Selection_32 9990.00 cop[tikv]  not(isnull(test.t2.v2))",
		"│ │   └─TableFullScan_31 10000.00 cop[tikv] table:t2 keep order:false, stats:pseudo",
		"│ └─TableReader_30(Probe) 9990.00 root  data:Selection_29",
		"│   └─Selection_29 9990.00 cop[tikv]  not(isnull(test.t1.v1))",
		"│     └─TableFullScan_28 10000.00 cop[tikv] table:t1 keep order:false, stats:pseudo",
		"└─HashAgg_16(Probe) 7992.00 root  group by:test.t1.id, funcs:firstrow(test.t1.id)->test.t1.id",
		"  └─HashJoin_17 12487.50 root  inner join, equal:[eq(test.t1.v1, test.t2.v2)]",
		"    ├─TableReader_24(Build) 9990.00 root  data:Selection_23",
		"    │ └─Selection_23 9990.00 cop[tikv]  not(isnull(test.t2.v2))",
		"    │   └─TableFullScan_22 10000.00 cop[tikv] table:t2 keep order:false, stats:pseudo",
		"    └─TableReader_21(Probe) 9990.00 root  data:Selection_20",
		"      └─Selection_20 9990.00 cop[tikv]  not(isnull(test.t1.v1))",
		"        └─TableFullScan_19 10000.00 cop[tikv] table:t1 keep order:false, stats:pseudo"))
}

func TestIssue59643(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustQuery(`explain format='brief' SELECT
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
		"HashJoin 2.00 root  inner join, equal:[nulleq(Column#5, Column#11)]",
		"├─HashAgg(Build) 2.00 root  group by:Column#5, Column#6, funcs:firstrow(Column#5)->Column#5, funcs:firstrow(Column#6)->Column#6",
		"│ └─Union 2.00 root  ",
		"│   ├─HashAgg 1.00 root  group by:1, funcs:firstrow(1)->Column#1, funcs:firstrow(\"Alice\")->Column#2",
		"│   │ └─TableDual 1.00 root  rows:1",
		"│   └─Projection 1.00 root  <nil>->Column#5, Bob->Column#6",
		"│     └─TableDual 1.00 root  rows:1",
		"└─HashAgg(Probe) 2.00 root  group by:Column#11, Column#12, funcs:firstrow(Column#11)->Column#11, funcs:firstrow(Column#12)->Column#12",
		"  └─Union 2.00 root  ",
		"    ├─Projection 1.00 root  1->Column#11, 100->Column#12",
		"    │ └─TableDual 1.00 root  rows:1",
		"    └─Projection 1.00 root  <nil>->Column#11, <nil>->Column#12",
		"      └─TableDual 1.00 root  rows:1"))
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
	tk.MustQuery(`SELECT
    base.c1,
    base.c2,
    base2.c1 AS base2_c1,
    base2.c3
FROM
    (SELECT 1 AS c1, 'Alice' AS c2 UNION SELECT NULL AS c1, 'Bob' AS c2) AS base
INNER JOIN
    (SELECT 1 AS c1, 100 AS c3 UNION SELECT NULL AS c1, NULL AS c3) AS base2
ON base.c1 <=> base2.c1;`).Sort().Check(testkit.Rows(
		"1 Alice 1 100",
		"<nil> Bob <nil> <nil>"))
}

func TestIssue59902(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t1(a int primary key, b int);")
	tk.MustExec("create table t2(a int, b int, key idx(a));")
	tk.MustExec(`INSERT INTO t1 (a, b) VALUES (1, 100), (2, 200), (3, 300);`)
	tk.MustExec(`INSERT INTO t2 (a, b) VALUES (1, 10), (1, 20), (2, 30), (4, 40);`)
	tk.MustExec("set tidb_enable_inl_join_inner_multi_pattern=on;")
	tk.MustQuery("explain format='brief' select t1.b,(select count(*) from t2 where t2.a=t1.a) as a from t1 where t1.a=1;").
		Check(testkit.Rows(
			"Projection 8.00 root  test.t1.b, ifnull(Column#9, 0)->Column#9",
			"└─HashJoin 8.00 root  CARTESIAN left outer join",
			"  ├─Point_Get(Build) 1.00 root table:t1 handle:1",
			"  └─StreamAgg(Probe) 8.00 root  group by:test.t2.a, funcs:count(Column#11)->Column#9",
			"    └─IndexReader 8.00 root  index:StreamAgg",
			"      └─StreamAgg 8.00 cop[tikv]  group by:test.t2.a, funcs:count(1)->Column#11",
			"        └─IndexRangeScan 10.00 cop[tikv] table:t2, index:idx(a) range:[1,1], keep order:true, stats:pseudo"))
	tk.MustQuery("select t1.b,(select count(*) from t2 where t2.a=t1.a) as a from t1 where t1.a=1;").Check(testkit.Rows("100 2"))
}

func TestIssue61118(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test;")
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
}

func TestJoinReorderWithAddSelection(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec(`create table t0(vkey integer, c3 varchar(0));`)
	tk.MustExec(`create table t1(vkey integer, c10 integer);`)
	tk.MustExec(`create table t2(c12 integer, c13 integer, c14 varchar(0), c15 double);`)
	tk.MustExec(`create table t3(vkey varchar(0), c20 integer);`)
	tk.MustQuery(`explain format=brief select 0 from t2 join(t3 join t0 a on 0) left join(t1 b left join t1 c on 0) on(c20 = b.vkey) on(c13 = a.vkey) join(select c14 d from(t2 join t3 on c12 = vkey)) e on(c3 = d) where nullif(c15, case when(c.c10) then 0 end);`).Check(testkit.Rows(
		`Projection 0.00 root  0->Column#26`,
		`└─HashJoin 0.00 root  inner join, equal:[eq(Column#27, Column#28)]`,
		`  ├─HashJoin(Build) 0.00 root  inner join, equal:[eq(test.t0.c3, test.t2.c14)]`,
		`  │ ├─Selection(Build) 0.00 root  if(eq(test.t2.c15, cast(case(test.t1.c10, 0), double BINARY)), NULL, test.t2.c15)`,
		`  │ │ └─HashJoin 0.00 root  left outer join, equal:[eq(test.t3.c20, test.t1.vkey)]`,
		`  │ │   ├─HashJoin(Build) 0.00 root  inner join, equal:[eq(test.t0.vkey, test.t2.c13)]`,
		`  │ │   │ ├─TableDual(Build) 0.00 root  rows:0`,
		`  │ │   │ └─TableReader(Probe) 9990.00 root  data:Selection`,
		`  │ │   │   └─Selection 9990.00 cop[tikv]  not(isnull(test.t2.c13))`,
		`  │ │   │     └─TableFullScan 10000.00 cop[tikv] table:t2 keep order:false, stats:pseudo`,
		`  │ │   └─HashJoin(Probe) 9990.00 root  CARTESIAN left outer join`,
		`  │ │     ├─TableDual(Build) 0.00 root  rows:0`,
		`  │ │     └─TableReader(Probe) 9990.00 root  data:Selection`,
		`  │ │       └─Selection 9990.00 cop[tikv]  not(isnull(test.t1.vkey))`,
		`  │ │         └─TableFullScan 10000.00 cop[tikv] table:b keep order:false, stats:pseudo`,
		`  │ └─Projection(Probe) 9990.00 root  test.t2.c14, cast(test.t2.c12, double BINARY)->Column#27`,
		`  │   └─TableReader 9990.00 root  data:Selection`,
		`  │     └─Selection 9990.00 cop[tikv]  not(isnull(test.t2.c14))`,
		`  │       └─TableFullScan 10000.00 cop[tikv] table:t2 keep order:false, stats:pseudo`,
		`  └─Projection(Probe) 10000.00 root  cast(test.t3.vkey, double BINARY)->Column#28`,
		`    └─TableReader 10000.00 root  data:TableFullScan`,
		`      └─TableFullScan 10000.00 cop[tikv] table:t3 keep order:false, stats:pseudo`))
}

func TestIssue66339(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t(a int, key(a))")
	tk.MustExec("set @a=1")
	tk.MustHavePlan("select a from t where a=@a", "IndexRangeScan")
	tk.MustExec("set @A=1")
	tk.MustHavePlan("select a from t where a=@A", "IndexRangeScan")
}

func TestOnlyFullGroupCantFeelUnaryConstant(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int);")
	tk.MustQuery("select a,min(a) from t where a=-1;").Check(testkit.Rows("<nil> <nil>"))
	tk.MustQuery("select a,min(a) from t where -1=a;").Check(testkit.Rows("<nil> <nil>"))
}

func TestIssue64645(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t(a int, b int, c int)")
	tk.MustExec("create table tt(a int, index idx(a))")
	tk.MustExec("prepare stmt from 'select * from t where b > (select a from tt where tt.a = t.a and t.b  >= ? and t.b <= ?)'")
	tk.MustExec("set @a=1, @b=100")
	tk.MustExec("execute stmt using @a, @b")
	tkProcess := tk.Session().ShowProcess()
	ps := []*util.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	tk.MustQuery("select @@last_plan_from_cache;").Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).MultiCheckContain([]string{"IndexRangeScan"})
}

func TestIssue67534PointUpdateAssignmentCasting(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("set @@sql_mode = default")

	// issue-63455-point-update-negative-to-unsigned
	{
		tk.MustExec("drop table if exists foo")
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
		tk.MustExec("drop table if exists foo")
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
		tk.MustExec("drop table if exists foo")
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
		tk.MustExec("drop table if exists foo")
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

	// issue-64854-in-subquery-inside-not-in-list
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t0")
		tk.MustExec("create table t0(c1 float8, c2 double, unique(c2, c1))")

		tk.MustQuery(`select /* issue:64854 */ t0.c1 as ca1, t0.c1 as ca2, t0.c2 as ca3
			from t0
			where ((t0.c2) in (select t0.c1 as ca4 from t0)) not in
				(((t0.c1 is false)),
				((((binary (null ^ true)) not regexp ((binary bit_length((default(t0.c2))) >> 17))) is not true)))`).Check(testkit.Rows())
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
	t.Run("nullableExpression", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec(`create table t_nullable (id int primary key, s varchar(10),
			gn varchar(10) as (lower(s)) not null, g varchar(10) as (lower(s)),
			key ign(gn,id), key ig(g))`)
		tk.MustExec("insert ignore into t_nullable(id,s) values (1,''),(2,null),(3,'A')")
		tk.MustQuery("select id from t_nullable order by lower(s),id limit 1").Check(testkit.Rows("2"))
		tk.MustQuery("select id from t_nullable force index(ign) order by lower(s),id limit 1").Check(testkit.Rows("2"))
	})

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
				if partitioned {
					// The second plan uses advisory ordering. Only ia can satisfy it,
					// producing two range groups for each of the two partitions.
					advisory := "select /*+ nth_plan(2) use_index_merge(t_order_merge,ia,ib) */ id from t_order_merge " +
						"where a in (1,2) or b>0 order by lower(s) limit 3"
					plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + advisory).Rows())
					require.Contains(t, plan, "IndexMerge")
					require.Contains(t, plan, "TopN")
					tk.MustQuery(advisory).Check(testkit.Rows("2", "1", "3"))
				}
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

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

package hashjoin

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/join"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

func TestIndexNestedLoopHashJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("set @@tidb_init_chunk_size=2")
	tk.MustExec("set @@tidb_index_join_batch_size=10")
	tk.MustExec("DROP TABLE IF EXISTS t, s")
	tk.MustExec("set @@tidb_enable_clustered_index='INT_ONLY'")
	tk.MustExec("create table t(pk int primary key, a int)")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values(%d, %d)", i, i))
	}
	tk.MustExec("create table s(a int primary key)")
	for i := range 100 {
		if rand.Float32() < 0.3 {
			tk.MustExec(fmt.Sprintf("insert into s values(%d)", i))
		} else {
			tk.MustExec(fmt.Sprintf("insert into s values(%d)", i*100))
		}
	}
	tk.MustExec("analyze table t all columns")
	tk.MustExec("analyze table s all columns")
	// Test IndexNestedLoopHashJoin keepOrder.
	rs := tk.MustQuery("select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk")
	for i, row := range rs.Rows() {
		require.Equal(t, fmt.Sprintf("%d", i), row[0].(string))
	}
	tk.MustQuery("explain format = 'brief' select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk").Check(testkit.Rows(
		"IndexHashJoin 100.00 root  left outer join, inner:TableReader, left side:TableReader, outer key:test.t.a, inner key:test.s.a, equal cond:eq(test.t.a, test.s.a)",
		"├─TableReader(Build) 100.00 root  data:TableFullScan",
		"│ └─TableFullScan 100.00 cop[tikv] table:t keep order:true",
		"└─TableReader(Probe) 100.00 root  data:TableRangeScan",
		"  └─TableRangeScan 100.00 cop[tikv] table:s range: decided by [test.t.a], keep order:false",
	))

	// index hash join with semi join
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2"))
	}()
	tk.MustExec("drop table t")
	tk.MustExec("CREATE TABLE `t` (	`l_orderkey` int(11) NOT NULL,`l_linenumber` int(11) NOT NULL,`l_partkey` int(11) DEFAULT NULL,`l_suppkey` int(11) DEFAULT NULL,PRIMARY KEY (`l_orderkey`,`l_linenumber`))")
	tk.MustExec(`insert into t values(0,0,0,0);`)
	tk.MustExec(`insert into t values(0,1,0,1);`)
	tk.MustExec(`insert into t values(0,2,0,0);`)
	tk.MustExec(`insert into t values(1,0,1,0);`)
	tk.MustExec(`insert into t values(1,1,1,1);`)
	tk.MustExec(`insert into t values(1,2,1,0);`)
	tk.MustExec(`insert into t values(2,0,0,0);`)
	tk.MustExec(`insert into t values(2,1,0,1);`)
	tk.MustExec(`insert into t values(2,2,0,0);`)

	tk.MustExec("analyze table t all columns")

	// test semi join
	tk.MustExec("set @@tidb_init_chunk_size=2")
	tk.MustExec("set @@tidb_max_chunk_size=2")
	tk.MustExec("set @@tidb_index_join_batch_size=2")
	tk.MustQuery("select count(*) from t l1 where exists ( select * from t l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey );").Check(testkit.Rows("9"))
	// Only check if IndexHashJoin is used, not the specific plan tree.
	tk.MustQuery("desc format='plan_tree' select * from t l1 where exists ( select * from t l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey ) order by `l_orderkey`,`l_linenumber`;").CheckContain("IndexHashJoin")
	tk.MustQuery("select * from t l1 where exists ( select * from t l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey )order by `l_orderkey`,`l_linenumber`;").Check(testkit.Rows("0 0 0 0", "0 1 0 1", "0 2 0 0", "1 0 1 0", "1 1 1 1", "1 2 1 0", "2 0 0 0", "2 1 0 1", "2 2 0 0"))
	// Only check if IndexHashJoin is used, not the specific plan tree.
	tk.MustQuery("desc format='plan_tree' select count(*) from t l1 where exists ( select * from t l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey );").CheckContain("IndexHashJoin")
	tk.MustExec("DROP TABLE IF EXISTS t, s")

	// issue16586
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists lineitem;")
	tk.MustExec("drop table if exists orders;")
	tk.MustExec("drop table if exists supplier;")
	tk.MustExec("drop table if exists nation;")
	tk.MustExec("CREATE TABLE `lineitem` (`l_orderkey` int(11) NOT NULL,`l_linenumber` int(11) NOT NULL,`l_partkey` int(11) DEFAULT NULL,`l_suppkey` int(11) DEFAULT NULL,PRIMARY KEY (`l_orderkey`,`l_linenumber`)	);")
	tk.MustExec("CREATE TABLE `supplier` (	`S_SUPPKEY` bigint(20) NOT NULL,`S_NATIONKEY` bigint(20) NOT NULL,PRIMARY KEY (`S_SUPPKEY`));")
	tk.MustExec("CREATE TABLE `orders` (`O_ORDERKEY` bigint(20) NOT NULL,`O_ORDERSTATUS` char(1) NOT NULL,PRIMARY KEY (`O_ORDERKEY`));")
	tk.MustExec("CREATE TABLE `nation` (`N_NATIONKEY` bigint(20) NOT NULL,`N_NAME` char(25) NOT NULL,PRIMARY KEY (`N_NATIONKEY`))")
	tk.MustExec("insert into lineitem values(0,0,0,1)")
	tk.MustExec("insert into lineitem values(0,1,1,1)")
	tk.MustExec("insert into lineitem values(0,2,2,0)")
	tk.MustExec("insert into lineitem values(0,3,3,3)")
	tk.MustExec("insert into lineitem values(0,4,1,4)")
	tk.MustExec("insert into supplier values(0, 4)")
	tk.MustExec("insert into orders values(0, 'F')")
	tk.MustExec("insert into nation values(0, 'EGYPT')")
	tk.MustExec("insert into lineitem values(1,0,2,4)")
	tk.MustExec("insert into lineitem values(1,1,1,0)")
	tk.MustExec("insert into lineitem values(1,2,3,3)")
	tk.MustExec("insert into lineitem values(1,3,1,0)")
	tk.MustExec("insert into lineitem values(1,4,1,3)")
	tk.MustExec("insert into supplier values(1, 1)")
	tk.MustExec("insert into orders values(1, 'F')")
	tk.MustExec("insert into nation values(1, 'EGYPT')")
	tk.MustExec("insert into lineitem values(2,0,1,2)")
	tk.MustExec("insert into lineitem values(2,1,3,4)")
	tk.MustExec("insert into lineitem values(2,2,2,0)")
	tk.MustExec("insert into lineitem values(2,3,3,1)")
	tk.MustExec("insert into lineitem values(2,4,4,3)")
	tk.MustExec("insert into supplier values(2, 3)")
	tk.MustExec("insert into orders values(2, 'F')")
	tk.MustExec("insert into nation values(2, 'EGYPT')")
	tk.MustExec("insert into lineitem values(3,0,4,3)")
	tk.MustExec("insert into lineitem values(3,1,4,3)")
	tk.MustExec("insert into lineitem values(3,2,2,2)")
	tk.MustExec("insert into lineitem values(3,3,0,0)")
	tk.MustExec("insert into lineitem values(3,4,1,0)")
	tk.MustExec("insert into supplier values(3, 1)")
	tk.MustExec("insert into orders values(3, 'F')")
	tk.MustExec("insert into nation values(3, 'EGYPT')")
	tk.MustExec("insert into lineitem values(4,0,2,2)")
	tk.MustExec("insert into lineitem values(4,1,4,2)")
	tk.MustExec("insert into lineitem values(4,2,0,2)")
	tk.MustExec("insert into lineitem values(4,3,0,1)")
	tk.MustExec("insert into lineitem values(4,4,2,2)")
	tk.MustExec("insert into supplier values(4, 4)")
	tk.MustExec("insert into orders values(4, 'F')")
	tk.MustExec("insert into nation values(4, 'EGYPT')")
	tk.MustQuery("select count(*) from supplier, lineitem l1, orders, nation where s_suppkey = l1.l_suppkey and o_orderkey = l1.l_orderkey and o_orderstatus = 'F' and  exists ( select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey < l1.l_suppkey ) and s_nationkey = n_nationkey and n_name = 'EGYPT' order by l1.l_orderkey, l1.l_linenumber;").Check(testkit.Rows("18"))
	tk.MustExec("drop table lineitem")
	tk.MustExec("drop table nation")
	tk.MustExec("drop table supplier")
	tk.MustExec("drop table orders")
}

func TestIssue52902(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// index hash join with semi join
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2"))
	}()
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t0")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (x int, y int)")
	tk.MustExec("create table t0 (a int, b int, key (`b`))")
	tk.MustExec("insert into t1 values(103, 600)")
	tk.MustExec("insert into t1 values(100, 200)")
	tk.MustExec("insert into t0 values( 105, 400)")
	tk.MustExec("insert into t0 values( 104, 300)")
	tk.MustExec("insert into t0 values( 103, 300)")
	tk.MustExec("insert into t0 values( 102, 200)")
	tk.MustExec("insert into t0 values( 101, 200)")
	tk.MustExec("insert into t0 values( 100, 200)")
	tk.MustQuery("select * from t1 where 1 = 1 and case when t1.x < 1000 then 1 = 1 " +
		"when t1.x < 2000 then not exists (select 1 from t0 where t0.b = t1.y) else 1 = 1 end").Check(testkit.Rows("100 200", "103 600"))
}

func TestHashJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int);")
	tk.MustExec("create table t2(a int, b int);")
	tk.MustExec("insert into t1 values(1,1),(2,2),(3,3),(4,4),(5,5);")
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("5"))
	tk.MustQuery("select count(*) from t2").Check(testkit.Rows("0"))
	tk.MustExec("set @@tidb_init_chunk_size=1;")
	result := tk.MustQuery("explain analyze select /*+ TIDB_HJ(t1, t2) */ * from t1 where exists (select a from t2 where t1.a = t2.a);")
	//   0                       1        2 3         4        5                                                                    6                                           7         8
	// 0 HashJoin_9              7992.00  0 root               time:959.436µs, loops:1, Concurrency:5, probe collision:0, build:0s  semi join, equal:[eq(test.t1.a, test.t2.a)] 0 Bytes   0 Bytes
	// 1 ├─TableReader_15(Build) 9990.00  0 root               time:583.499µs, loops:1, rpc num: 1, rpc time:563.325µs, proc keys:0 data:Selection_14                           141 Bytes N/A
	// 2 │ └─Selection_14        9990.00  0 cop[tikv]          time:53.674µs, loops:1                                               not(isnull(test.t2.a))                      N/A       N/A
	// 3 │   └─TableFullScan_13  10000.00 0 cop[tikv] table:t2 time:52.14µs, loops:1                                                keep order:false, stats:pseudo              N/A       N/A
	// 4 └─TableReader_12(Probe) 9990.00  5 root               time:779.503µs, loops:1, rpc num: 1, rpc time:794.929µs, proc keys:0 data:Selection_11                           241 Bytes N/A
	// 5   └─Selection_11        9990.00  5 cop[tikv]          time:243.395µs, loops:6                                              not(isnull(test.t1.a))                      N/A       N/A
	// 6     └─TableFullScan_10  10000.00 5 cop[tikv] table:t1 time:206.273µs, loops:6                                              keep order:false, stats:pseudo              N/A       N/A
	row := result.Rows()
	require.Equal(t, 7, len(row))
	innerActRows := row[1][2].(string)
	require.Equal(t, "0", innerActRows)
	outerActRows := row[4][2].(string)
	// FIXME: revert this result to 1 after TableReaderExecutor can handle initChunkSize.
	require.Equal(t, "5", outerActRows)
}

func TestFullOuterJoinHashJoinV1(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_full_outer_join = 1")
	tk.MustExec(join.DisableHashJoinV2)

	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int, c int)")
	tk.MustExec("create table t2(a int, b int, c int)")
	tk.MustExec("insert into t1 values (1,10,1), (2,20,0), (3,30,1), (null,40,1)")
	tk.MustExec("insert into t2 values (1,100,1), (3,300,0), (4,400,1), (null,500,1)")

	planSQL := "select * from t1 full outer join t2 on t1.a = t2.a"
	tk.MustHavePlan(planSQL, "HashJoin")
	tk.MustNotHavePlan(planSQL, "MergeJoin")
	tk.MustNotHavePlan(planSQL, "IndexJoin")
	tk.MustNotHavePlan(planSQL, "IndexHashJoin")

	expectedBasicRows := testkit.Rows(
		"1 10 1 100",
		"2 20 <nil> <nil>",
		"3 30 3 300",
		"<nil> <nil> 4 400",
		"<nil> <nil> <nil> 500",
		"<nil> 40 <nil> <nil>",
	)
	basicSQL := "select t1.a, t1.b, t2.a, t2.b from t1 full outer join t2 on t1.a = t2.a order by isnull(t1.a), t1.a, isnull(t2.a), t2.a, t1.b, t2.b"
	tk.MustQuery(basicSQL).Check(expectedBasicRows)

	// No equi keys: full join should still work via cartesian hash-join path.
	tk.MustExec("drop table if exists t13, t14")
	tk.MustExec("create table t13(a int)")
	tk.MustExec("create table t14(a int)")
	tk.MustExec("insert into t13 values (1), (2)")
	tk.MustExec("insert into t14 values (10)")

	onTrueSQL := "select t13.a, t14.a from t13 full outer join t14 on true order by t13.a, t14.a"
	tk.MustHavePlan(onTrueSQL, "HashJoin")
	onTrueExplain := tk.MustQuery("explain format = 'brief' " + onTrueSQL).Rows()
	onTruePlan := make([]string, 0, len(onTrueExplain))
	for _, row := range onTrueExplain {
		onTruePlan = append(onTruePlan, fmt.Sprint(row))
	}
	require.Contains(t, strings.Join(onTruePlan, "\n"), "CARTESIAN", "sql=%s, explain=%v", onTrueSQL, onTrueExplain)
	tk.MustQuery(onTrueSQL).Check(testkit.Rows(
		"1 10",
		"2 10",
	))

	onFalseSQL := "select t13.a, t14.a from t13 full outer join t14 on false order by isnull(t13.a), t13.a, isnull(t14.a), t14.a"
	tk.MustHavePlan(onFalseSQL, "HashJoin")
	tk.MustQuery(onFalseSQL).Check(testkit.Rows(
		"1 <nil>",
		"2 <nil>",
		"<nil> 10",
	))

	onNullSQL := "select t13.a, t14.a from t13 full outer join t14 on null order by isnull(t13.a), t13.a, isnull(t14.a), t14.a"
	tk.MustHavePlan(onNullSQL, "HashJoin")
	tk.MustQuery(onNullSQL).Check(testkit.Rows(
		"1 <nil>",
		"2 <nil>",
		"<nil> 10",
	))

	nonEquiOnlySQL := "select t13.a, t14.a from t13 full outer join t14 on t13.a > t14.a order by isnull(t13.a), t13.a, isnull(t14.a), t14.a"
	tk.MustHavePlan(nonEquiOnlySQL, "HashJoin")
	nonEquiOnlyExplain := tk.MustQuery("explain format = 'brief' " + nonEquiOnlySQL).Rows()
	nonEquiOnlyPlan := make([]string, 0, len(nonEquiOnlyExplain))
	for _, row := range nonEquiOnlyExplain {
		nonEquiOnlyPlan = append(nonEquiOnlyPlan, fmt.Sprint(row))
	}
	require.Contains(t, strings.Join(nonEquiOnlyPlan, "\n"), "CARTESIAN", "sql=%s, explain=%v", nonEquiOnlySQL, nonEquiOnlyExplain)
	tk.MustQuery(nonEquiOnlySQL).Check(testkit.Rows(
		"1 <nil>",
		"2 <nil>",
		"<nil> 10",
	))

	assertBuildSideForTables := func(sql, leftTable, rightTable, buildTable string) {
		rows := tk.MustQuery("explain format = 'brief' " + sql).Rows()
		explain := make([]string, 0, len(rows))
		for _, row := range rows {
			explain = append(explain, fmt.Sprint(row))
		}
		all := strings.Join(explain, "\n")
		require.Contains(t, all, "TableReader(Build)", "sql=%s, explain=%v", sql, rows)
		leftIdx, rightIdx := strings.Index(all, "table:"+leftTable), strings.Index(all, "table:"+rightTable)
		require.NotEqual(t, -1, leftIdx, "sql=%s, explain=%v", sql, rows)
		require.NotEqual(t, -1, rightIdx, "sql=%s, explain=%v", sql, rows)
		if buildTable == leftTable {
			require.Less(t, leftIdx, rightIdx, "build side is not %s, sql=%s, explain=%v", buildTable, sql, rows)
		} else {
			require.Less(t, rightIdx, leftIdx, "build side is not %s, sql=%s, explain=%v", buildTable, sql, rows)
		}
	}
	assertBuildSide := func(sql, buildTable string) {
		assertBuildSideForTables(sql, "t1", "t2", buildTable)
	}

	// Both build directions should be executable for full outer join.
	sqlBuildT1 := "select /*+ HASH_JOIN_BUILD(t1) */ t1.a, t1.b, t2.a, t2.b from t1 full outer join t2 on t1.a = t2.a order by isnull(t1.a), t1.a, isnull(t2.a), t2.a, t1.b, t2.b"
	sqlBuildT2 := "select /*+ HASH_JOIN_BUILD(t2) */ t1.a, t1.b, t2.a, t2.b from t1 full outer join t2 on t1.a = t2.a order by isnull(t1.a), t1.a, isnull(t2.a), t2.a, t1.b, t2.b"
	assertBuildSide(sqlBuildT1, "t1")
	assertBuildSide(sqlBuildT2, "t2")
	tk.MustQuery(sqlBuildT1).Check(expectedBasicRows)
	tk.MustQuery(sqlBuildT2).Check(expectedBasicRows)

	// Build-side ON filters should only decide hash-table membership. A build row
	// filtered out before probing is still a preserved full-join row and must be
	// emitted by the tail unmatched scan.
	tk.MustExec("drop table if exists t15, t16, t17, t18")
	tk.MustExec("create table t15(a int, b int, c int)")
	tk.MustExec("create table t16(a int, b int)")
	tk.MustExec("insert into t15 values (1,10,0), (1,11,1)")
	tk.MustExec("insert into t16 values (1,100)")
	buildFilterT15SQL := "select /*+ HASH_JOIN_BUILD(t15) */ t15.a, t15.b, t15.c, t16.a, t16.b from t15 full outer join t16 on t15.a = t16.a and t15.c = 1 order by isnull(t15.b), t15.b, isnull(t16.b), t16.b"
	assertBuildSideForTables(buildFilterT15SQL, "t15", "t16", "t15")
	tk.MustQuery(buildFilterT15SQL).Check(testkit.Rows(
		"1 10 0 <nil> <nil>",
		"1 11 1 1 100",
	))

	tk.MustExec("create table t17(a int, b int)")
	tk.MustExec("create table t18(a int, b int, c int)")
	tk.MustExec("insert into t17 values (1,10)")
	tk.MustExec("insert into t18 values (1,100,0), (1,101,1)")
	buildFilterT18SQL := "select /*+ HASH_JOIN_BUILD(t18) */ t17.a, t17.b, t18.a, t18.b, t18.c from t17 full outer join t18 on t17.a = t18.a and t18.c = 1 order by isnull(t17.b), t17.b, isnull(t18.b), t18.b"
	assertBuildSideForTables(buildFilterT18SQL, "t17", "t18", "t18")
	tk.MustQuery(buildFilterT18SQL).Check(testkit.Rows(
		"1 10 1 101 1",
		"<nil> <nil> 1 100 0",
	))

	// t1/t2 side filters in ON should not be pushed down as child selections in full join.
	tk.MustQuery("select t1.a, t1.b, t2.a, t2.b from t1 full outer join t2 on t1.a = t2.a and t1.c = 1 and t2.c = 1 order by isnull(t1.a), t1.a, isnull(t2.a), t2.a, t1.b, t2.b").Check(testkit.Rows(
		"1 10 1 100",
		"2 20 <nil> <nil>",
		"3 30 <nil> <nil>",
		"<nil> <nil> 3 300",
		"<nil> <nil> 4 400",
		"<nil> <nil> <nil> 500",
		"<nil> 40 <nil> <nil>",
	))

	// Key bucket exists but other condition filters all rows: both sides must be preserved as unmatched.
	tk.MustExec("drop table if exists t3, t4")
	tk.MustExec("create table t3(a int, b int)")
	tk.MustExec("create table t4(a int, b int)")
	tk.MustExec("insert into t3 values (1,1)")
	tk.MustExec("insert into t4 values (1,2)")
	tk.MustQuery("select t3.a, t3.b, t4.a, t4.b from t3 full outer join t4 on t3.a = t4.a and t3.b > t4.b order by isnull(t3.a), t3.a, isnull(t4.a), t4.a, t3.b, t4.b").Check(testkit.Rows(
		"1 1 <nil> <nil>",
		"<nil> <nil> 1 2",
	))

	// Null-safe equality can match NULL keys, while normal equality cannot.
	tk.MustQuery("select t1.b, t2.b from t1 full outer join t2 on t1.a = t2.a where t1.a is null and t2.a is null order by t1.b, t2.b").Check(testkit.Rows(
		"<nil> 500",
		"40 <nil>",
	))
	tk.MustQuery("select t1.b, t2.b from t1 full outer join t2 on t1.a <=> t2.a where t1.a is null and t2.a is null order by t1.b, t2.b").Check(testkit.Rows(
		"40 500",
	))

	// NULL-safe equality with duplicated NULL keys should produce N x M matches.
	tk.MustExec("drop table if exists t5, t6")
	tk.MustExec("create table t5(a int, b int)")
	tk.MustExec("create table t6(a int, b int)")
	tk.MustExec("insert into t5 values (null,1), (null,2), (1,10)")
	tk.MustExec("insert into t6 values (null,100), (null,200), (2,20)")
	tk.MustQuery("select t5.b, t6.b from t5 full outer join t6 on t5.a <=> t6.a where t5.a is null and t6.a is null order by t5.b, t6.b").Check(testkit.Rows(
		"1 100",
		"1 200",
		"2 100",
		"2 200",
	))
	tk.MustQuery("select t5.b, t6.b from t5 full outer join t6 on t5.a = t6.a where t5.a is null or t6.a is null order by isnull(t5.b), t5.b, isnull(t6.b), t6.b").Check(testkit.Rows(
		"1 <nil>",
		"2 <nil>",
		"10 <nil>",
		"<nil> 20",
		"<nil> 100",
		"<nil> 200",
	))

	// Multi-row key bucket + other-condition all filtered: every row on both sides should remain unmatched.
	tk.MustExec("drop table if exists t7, t8")
	tk.MustExec("create table t7(a int, b int)")
	tk.MustExec("create table t8(a int, b int)")
	tk.MustExec("insert into t7 values (1,1), (1,2)")
	tk.MustExec("insert into t8 values (1,3), (1,4)")
	tk.MustQuery("select t7.a, t7.b, t8.a, t8.b from t7 full outer join t8 on t7.a = t8.a and t7.b > t8.b order by isnull(t7.b), t7.b, isnull(t8.b), t8.b").Check(testkit.Rows(
		"1 1 <nil> <nil>",
		"1 2 <nil> <nil>",
		"<nil> <nil> 1 3",
		"<nil> <nil> 1 4",
	))

	// In one key bucket, only matched build rows should be marked as matched.
	tk.MustExec("drop table if exists t9, t10")
	tk.MustExec("create table t9(a int, b int)")
	tk.MustExec("create table t10(a int, b int)")
	tk.MustExec("insert into t9 values (1,1), (1,10)")
	tk.MustExec("insert into t10 values (1,5)")
	tk.MustQuery("select t9.a, t9.b, t10.a, t10.b from t9 full outer join t10 on t9.a = t10.a and t9.b > t10.b order by isnull(t9.b), t9.b, isnull(t10.b), t10.b").Check(testkit.Rows(
		"1 1 <nil> <nil>",
		"1 10 1 5",
	))

	// Complex other conditions should still keep unmatched rows from both sides.
	tk.MustExec("drop table if exists t11, t12")
	tk.MustExec("create table t11(a int, b int, c int)")
	tk.MustExec("create table t12(a int, b int, c int)")
	tk.MustExec("insert into t11 values (1,10,1), (1,2,0), (2,5,1), (3,8,0)")
	tk.MustExec("insert into t12 values (1,3,1), (1,20,0), (2,4,0), (4,7,1)")
	tk.MustQuery("select t11.a, t11.b, t12.a, t12.b from t11 full outer join t12 on t11.a = t12.a and ((t11.b > t12.b and t12.c = 1) or (t11.c = 1 and t12.b < 5)) order by isnull(t11.a), t11.a, isnull(t12.a), t12.a, isnull(t11.b), t11.b, isnull(t12.b), t12.b").Check(testkit.Rows(
		"1 10 1 3",
		"1 2 <nil> <nil>",
		"2 5 2 4",
		"3 8 <nil> <nil>",
		"<nil> <nil> 1 20",
		"<nil> <nil> 4 7",
	))

	// A full join can fill a result chunk while processing one probe row.
	// Check the SQL killer after the flush rather than after the probe row finishes.
	tk.MustExec("set @@tidb_init_chunk_size=1")
	tk.MustExec("set @@tidb_max_chunk_size=32")
	tk.MustExec("drop table if exists t19, t20")
	tk.MustExec("create table t19(a int)")
	tk.MustExec("create table t20(a int)")
	tk.MustExec("insert into t19 values (1)")
	tk.MustExec("insert into t20 values (1)")
	for range 5 {
		tk.MustExec("insert into t20 select * from t20")
	}
	fullJoinFlushSQL := "select /*+ HASH_JOIN_BUILD(t20) */ * from t19 full outer join t20 on t19.a = t20.a"
	assertBuildSideForTables(fullJoinFlushSQL, "t19", "t20", "t20")
	fpName := "github.com/pingcap/tidb/pkg/executor/join/killedBeforeSendingResultSignalCheck"
	require.NoError(t, failpoint.Enable(fpName, "return(true)"))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable(fpName))
		tk.Session().GetSessionVars().SQLKiller.Reset()
	})
	err := tk.QueryToErr(fullJoinFlushSQL)
	require.ErrorIs(t, err, exeerrors.ErrQueryInterrupted)
}

func TestFullOuterJoinHashJoinV1Spill(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_full_outer_join = 1")
	tk.MustExec(join.DisableHashJoinV2)

	fpName := "github.com/pingcap/tidb/pkg/executor/join/testRowContainerSpill"
	require.NoError(t, failpoint.Enable(fpName, "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()

	originEnableTmpStorageOnOOM := fmt.Sprint(tk.MustQuery("select @@global.tidb_enable_tmp_storage_on_oom").Rows()[0][0])
	tk.MustExec("set global tidb_enable_tmp_storage_on_oom=on")
	defer tk.MustExec(fmt.Sprintf("set global tidb_enable_tmp_storage_on_oom=%s", originEnableTmpStorageOnOOM))

	originMemOOMAction := fmt.Sprint(tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0])
	tk.MustExec("set global tidb_mem_oom_action='LOG'")
	defer tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action='%s'", originMemOOMAction))

	tk.MustExec("set @@tidb_mem_quota_query=1")

	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int)")
	tk.MustExec("create table t2(a int, b int)")
	tk.MustExec("insert into t1 values (1,10), (2,20), (2,21), (null,30)")
	tk.MustExec("insert into t2 values (2,200), (3,300), (null,400)")

	sql := "select /*+ HASH_JOIN_BUILD(t2) */ t1.a, t1.b, t2.a, t2.b from t1 full outer join t2 on t1.a = t2.a"
	explainRows := tk.MustQuery("explain analyze " + sql).Rows()
	foundHashJoin := false
	for _, row := range explainRows {
		line := fmt.Sprint(row)
		if strings.Contains(line, "HashJoin") {
			disk := fmt.Sprint(row[len(row)-1])
			require.NotContains(t, disk, "0 Bytes", "hash join should spill, row=%v", row)
			foundHashJoin = true
		}
	}
	require.True(t, foundHashJoin, "explain rows=%v", explainRows)

	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 10 <nil> <nil>",
		"2 20 2 200",
		"2 21 2 200",
		"<nil> 30 <nil> <nil>",
		"<nil> <nil> 3 300",
		"<nil> <nil> <nil> 400",
	))
}

func TestFullOuterJoinHashJoinV1AgainstRewriteOracle(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_full_outer_join = 1")
	tk.MustExec(join.DisableHashJoinV2)

	tk.MustExec("drop table if exists l, r")
	tk.MustExec("create table l(id int primary key, k int, v int, f int)")
	tk.MustExec("create table r(id int primary key, k int, v int, f int)")
	tk.MustExec("insert into l values (1,1,10,1), (2,1,2,0), (3,2,5,1), (4,null,7,1), (5,3,8,0)")
	tk.MustExec("insert into r values (11,1,3,1), (12,1,20,0), (13,2,4,0), (14,null,30,1), (15,4,9,1)")

	assertEquivalent := func(fojSQL, rewriteSQL string) {
		for _, hinted := range []string{
			fojSQL,
			strings.Replace(fojSQL, "select ", "select /*+ HASH_JOIN_BUILD(l) */ ", 1),
			strings.Replace(fojSQL, "select ", "select /*+ HASH_JOIN_BUILD(r) */ ", 1),
		} {
			got := tk.MustQuery(hinted).Sort()
			expected := tk.MustQuery(rewriteSQL).Sort()
			got.Check(expected.Rows())
		}
	}

	assertEquivalent(
		"select l.id, l.k, l.v, r.id, r.k, r.v from l full outer join r on l.k = r.k",
		"select l.id, l.k, l.v, r.id, r.k, r.v from l left join r on l.k = r.k "+
			"union all "+
			"select l2.id, l2.k, l2.v, r2.id, r2.k, r2.v from r r2 left join l l2 on l2.k = r2.k where l2.id is null",
	)

	assertEquivalent(
		"select l.id, l.k, l.v, r.id, r.k, r.v from l full outer join r on l.k <=> r.k",
		"select l.id, l.k, l.v, r.id, r.k, r.v from l left join r on l.k <=> r.k "+
			"union all "+
			"select l2.id, l2.k, l2.v, r2.id, r2.k, r2.v from r r2 left join l l2 on l2.k <=> r2.k where l2.id is null",
	)

	assertEquivalent(
		"select l.id, l.k, l.v, r.id, r.k, r.v from l full outer join r on l.k = r.k and l.f = 1 and r.f = 1",
		"select l.id, l.k, l.v, r.id, r.k, r.v from l left join r on l.k = r.k and l.f = 1 and r.f = 1 "+
			"union all "+
			"select l2.id, l2.k, l2.v, r2.id, r2.k, r2.v from r r2 left join l l2 on l2.k = r2.k and l2.f = 1 and r2.f = 1 where l2.id is null",
	)

	assertEquivalent(
		"select l.id, l.k, l.v, r.id, r.k, r.v from l full outer join r on l.k = r.k and ((l.v > r.v and r.f = 1) or (l.f = 1 and r.v < 5))",
		"select l.id, l.k, l.v, r.id, r.k, r.v from l left join r on l.k = r.k and ((l.v > r.v and r.f = 1) or (l.f = 1 and r.v < 5)) "+
			"union all "+
			"select l2.id, l2.k, l2.v, r2.id, r2.k, r2.v from r r2 left join l l2 on l2.k = r2.k and ((l2.v > r2.v and r2.f = 1) or (l2.f = 1 and r2.v < 5)) where l2.id is null",
	)
}

func TestOuterTableBuildHashTableIsuse13933(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, s")
	tk.MustExec("create table t (a int,b int)")
	tk.MustExec("create table s (a int,b int)")
	tk.MustExec("insert into t values (11,11),(1,2)")
	tk.MustExec("insert into s values (1,2),(2,1),(11,11)")
	tk.MustQuery("select /*+ HASH_JOIN_BUILD(t) */ * from t left join s on s.a > t.a").Sort().Check(testkit.Rows("1 2 11 11", "1 2 2 1", "11 11 <nil> <nil>"))
	tk.MustQuery("explain format = 'brief' select /*+ HASH_JOIN_BUILD(t) */ * from t left join s on s.a > t.a").Check(testkit.Rows(
		"HashJoin 99900000.00 root  CARTESIAN left outer join, left side:TableReader, other cond:gt(test.s.a, test.t.a)",
		"├─TableReader(Build) 10000.00 root  data:TableFullScan",
		"│ └─TableFullScan 10000.00 cop[tikv] table:t keep order:false, stats:pseudo",
		"└─TableReader(Probe) 9990.00 root  data:Selection",
		"  └─Selection 9990.00 cop[tikv]  not(isnull(test.s.a))",
		"    └─TableFullScan 10000.00 cop[tikv] table:s keep order:false, stats:pseudo"))
	tk.MustExec("drop table if exists t, s")
	tk.MustExec("Create table s (a int, b int, key(b))")
	tk.MustExec("Create table t (a int, b int, key(b))")
	tk.MustExec("Insert into s values (1,2),(2,1),(11,11)")
	tk.MustExec("Insert into t values (11,2),(1,2),(5,2)")
	tk.MustQuery("select /*+ INL_HASH_JOIN(s) */ * from t left join s on s.b=t.b and s.a < t.a;").Sort().Check(testkit.Rows("1 2 <nil> <nil>", "11 2 1 2", "5 2 1 2"))
	tk.MustQuery("explain format = 'brief' select /*+ INL_HASH_JOIN(s) */ * from t left join s on s.b=t.b and s.a < t.a;").Check(testkit.Rows(
		"IndexHashJoin 12475.01 root  left outer join, inner:IndexLookUp, left side:TableReader, outer key:test.t.b, inner key:test.s.b, equal cond:eq(test.t.b, test.s.b), other cond:lt(test.s.a, test.t.a)",
		"├─TableReader(Build) 10000.00 root  data:TableFullScan",
		"│ └─TableFullScan 10000.00 cop[tikv] table:t keep order:false, stats:pseudo",
		"└─IndexLookUp(Probe) 12475.01 root  ",
		"  ├─Selection(Build) 12487.50 cop[tikv]  not(isnull(test.s.b))",
		"  │ └─IndexRangeScan 12500.00 cop[tikv] table:s, index:b(b) range: decided by [eq(test.s.b, test.t.b)], keep order:false, stats:pseudo",
		"  └─Selection(Probe) 12475.01 cop[tikv]  not(isnull(test.s.a))",
		"    └─TableRowIDScan 12487.50 cop[tikv] table:s keep order:false, stats:pseudo"))
}

func TestInlineProjection4HashJoinIssue15316(t *testing.T) {
	// Two necessary factors to reproduce this issue:
	// (1) taking HashLeftJoin, i.e., letting the probing tuple lay at the left side of joined tuples
	// (2) the projection only contains a part of columns from the build side, i.e., pruning the same probe side
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists S, T")
	tk.MustExec("create table S (a int not null, b int, c int);")
	tk.MustExec("create table T (a int not null, b int, c int);")
	tk.MustExec("insert into S values (0,1,2),(0,1,null),(0,1,2);")
	tk.MustExec("insert into T values (0,10,2),(0,10,null),(1,10,2);")
	tk.MustQuery("select /*+ HASH_JOIN_BUILD(T) */ T.a,T.a,T.c from S join T on T.a = S.a where S.b<T.b order by T.a,T.c;").Check(testkit.Rows(
		"0 0 <nil>",
		"0 0 <nil>",
		"0 0 <nil>",
		"0 0 2",
		"0 0 2",
		"0 0 2",
	))
	// NOTE: the HashLeftJoin should be kept
	tk.MustQuery("explain format = 'brief' select /*+ HASH_JOIN_BUILD(T) */ T.a,T.a,T.c from S join T on T.a = S.a where S.b<T.b order by T.a,T.c;").Check(testkit.Rows(
		"Projection 12487.50 root  test.t.a, test.t.a, test.t.c",
		"└─Sort 12487.50 root  test.t.a, test.t.c",
		"  └─HashJoin 12487.50 root  inner join, equal:[eq(test.s.a, test.t.a)], other cond:lt(test.s.b, test.t.b)",
		"    ├─TableReader(Build) 9990.00 root  data:Selection",
		"    │ └─Selection 9990.00 cop[tikv]  not(isnull(test.t.b))",
		"    │   └─TableFullScan 10000.00 cop[tikv] table:T keep order:false, stats:pseudo",
		"    └─TableReader(Probe) 9990.00 root  data:Selection",
		"      └─Selection 9990.00 cop[tikv]  not(isnull(test.s.b))",
		"        └─TableFullScan 10000.00 cop[tikv] table:S keep order:false, stats:pseudo"))
}

func TestIssue18572_1(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(a int, b int, index idx(b));")
	tk.MustExec("insert into t1 values(1, 1);")
	tk.MustExec("insert into t1 select * from t1;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinInnerWorkerErr", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinInnerWorkerErr"))
	}()

	rs, err := tk.Exec("select /*+ inl_hash_join(t1) */ * from t1 right join t1 t2 on t1.b=t2.b;")
	require.NoError(t, err)
	_, err = session.GetRows4Test(context.Background(), nil, rs)
	require.True(t, strings.Contains(err.Error(), "mockIndexHashJoinInnerWorkerErr"))
	require.NoError(t, rs.Close())
}

func TestIssue18572_2(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(a int, b int, index idx(b));")
	tk.MustExec("insert into t1 values(1, 1);")
	tk.MustExec("insert into t1 select * from t1;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinOuterWorkerErr", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinOuterWorkerErr"))
	}()

	rs, err := tk.Exec("select /*+ inl_hash_join(t1) */ * from t1 right join t1 t2 on t1.b=t2.b;")
	require.NoError(t, err)
	_, err = session.GetRows4Test(context.Background(), nil, rs)
	require.True(t, strings.Contains(err.Error(), "mockIndexHashJoinOuterWorkerErr"))
	require.NoError(t, rs.Close())
}

func TestIssue18572_3(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1(a int, b int, index idx(b));")
	tk.MustExec("insert into t1 values(1, 1);")
	tk.MustExec("insert into t1 select * from t1;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinBuildErr", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/testIndexHashJoinBuildErr"))
	}()

	rs, err := tk.Exec("select /*+ inl_hash_join(t1) */ * from t1 right join t1 t2 on t1.b=t2.b;")
	require.NoError(t, err)
	_, err = session.GetRows4Test(context.Background(), nil, rs)
	require.True(t, strings.Contains(err.Error(), "mockIndexHashJoinBuildErr"))
	require.NoError(t, rs.Close())
}

func TestExplainAnalyzeJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2;")
	tk.MustExec("create table t1 (a int, b int, unique index (a));")
	tk.MustExec("create table t2 (a int, b int, unique index (a))")
	tk.MustExec("insert into t1 values (1,1),(2,2),(3,3),(4,4),(5,5)")
	tk.MustExec("insert into t2 values (1,1),(2,2),(3,3),(4,4),(5,5)")
	// Test for index lookup join.
	rows := tk.MustQuery("explain analyze select /*+ INL_JOIN(t1, t2) */ * from t1,t2 where t1.a=t2.a;").Rows()
	require.Equal(t, 8, len(rows))
	require.Regexp(t, "IndexJoin_.*", rows[0][0])
	require.Regexp(t, "time:.*, loops:.*, inner:{total:.*, concurrency:.*, task:.*, construct:.*, fetch:.*, build:.*}, probe:.*", rows[0][5])
	// Test for index lookup hash join.
	rows = tk.MustQuery("explain analyze select /*+ INL_HASH_JOIN(t1, t2) */ * from t1,t2 where t1.a=t2.a;").Rows()
	require.Equal(t, 8, len(rows))
	require.Regexp(t, "IndexHashJoin.*", rows[0][0])
	require.Regexp(t, "time:.*, open:.*, close:.*, loops:.*, inner:{total:.*, concurrency:.*, task:.*, construct:.*, fetch:.*, build:.*, join:.*}", rows[0][5])
	// Test for hash join.
	rows = tk.MustQuery("explain analyze select /*+ HASH_JOIN(t1, t2) */ * from t1,t2 where t1.a=t2.a;").Rows()
	require.Equal(t, 7, len(rows))
	require.Regexp(t, "HashJoin.*", rows[0][0])
	require.Regexp(t, "time:.*, open:.*, close:.*, loops:.*, build_hash_table:{concurrency:.*, time:.*, fetch:.*, max_partition:.*, total_partition:.*, max_build:.*, total_build:.*}, probe:{concurrency:.*, time:.*, fetch_and_wait:.*, max_worker_time:.*, total_worker_time:.*, max_probe:.*, total_probe:.*}", rows[0][5])

	// TestExplainAnalyzeIndexHashJoin
	// Issue 43597
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t (a int, index idx(a));")
	sql := "insert into t values"
	for i := 0; i <= 1024; i++ {
		if i != 0 {
			sql += ","
		}
		sql += fmt.Sprintf("(%d)", i)
	}
	tk.MustExec(sql)
	for i := 0; i <= 10; i++ {
		// Test for index lookup hash join.
		rows := tk.MustQuery("explain analyze select /*+ INL_HASH_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a=t2.a limit 1;").Rows()
		require.Equal(t, 7, len(rows))
		require.Regexp(t, "IndexHashJoin.*", rows[1][0])
		// When innerWorkerRuntimeStats.join is negative, `join:` will not print.
		require.Regexp(t, "time:.*, open:.*, close:.*, loops:.*, inner:{total:.*, concurrency:.*, task:.*, construct:.*, fetch:.*, build:.*, join:.*}", rows[1][5])
	}
}

func TestIssue20270(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t(c1 int, c2 int)")
	tk.MustExec("create table t1(c1 int, c2 int)")
	tk.MustExec("insert into t values(1,1),(2,2)")
	tk.MustExec("insert into t1 values(2,3),(4,4)")
	tk.MustExec(join.DisableHashJoinV2)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/killedInJoin2Chunk", "return(true)"))
	err := tk.QueryToErr("select /*+ HASH_JOIN(t, t1) */ * from t left join t1 on t.c1 = t1.c1 where t.c1 = 1 or t1.c2 > 20")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/killedInJoin2Chunk"))
	err = failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/killedInJoin2ChunkForOuterHashJoin", "return(true)")
	require.NoError(t, err)
	tk.MustExec("insert into t1 values(1,30),(2,40)")
	err = tk.QueryToErr("select /*+ HASH_JOIN_BUILD(t) */ * from t left outer join t1 on t.c1 = t1.c1 where t.c1 = 1 or t1.c2 > 20")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	err = failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/killedInJoin2ChunkForOuterHashJoin")
	require.NoError(t, err)
}

func TestIssue31129(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_init_chunk_size=2")
	tk.MustExec("set @@tidb_index_join_batch_size=10")
	tk.MustExec("DROP TABLE IF EXISTS t, s")
	tk.MustExec("set @@tidb_enable_clustered_index='INT_ONLY'")
	tk.MustExec("create table t(pk int primary key, a int)")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values(%d, %d)", i, i))
	}
	tk.MustExec("create table s(a int primary key)")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into s values(%d)", i))
	}
	tk.MustExec("analyze table t")
	tk.MustExec("analyze table s")

	// Test IndexNestedLoopHashJoin keepOrder.
	fpName := "github.com/pingcap/tidb/pkg/executor/join/TestIssue31129"
	require.NoError(t, failpoint.Enable(fpName, "return"))
	err := tk.QueryToErr("select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk")
	require.True(t, strings.Contains(err.Error(), "TestIssue31129"))
	require.NoError(t, failpoint.Disable(fpName))

	// Test IndexNestedLoopHashJoin build hash table panic.
	fpName = "github.com/pingcap/tidb/pkg/executor/join/IndexHashJoinBuildHashTablePanic"
	require.NoError(t, failpoint.Enable(fpName, `panic("IndexHashJoinBuildHashTablePanic")`))
	err = tk.QueryToErr("select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk")
	require.True(t, strings.Contains(err.Error(), "IndexHashJoinBuildHashTablePanic"))
	require.NoError(t, failpoint.Disable(fpName))

	// Test IndexNestedLoopHashJoin fetch inner fail.
	fpName = "github.com/pingcap/tidb/pkg/executor/join/IndexHashJoinFetchInnerResultsErr"
	require.NoError(t, failpoint.Enable(fpName, "return"))
	err = tk.QueryToErr("select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk")
	require.True(t, strings.Contains(err.Error(), "IndexHashJoinFetchInnerResultsErr"))
	require.NoError(t, failpoint.Disable(fpName))

	// Test IndexNestedLoopHashJoin build hash table panic and IndexNestedLoopHashJoin fetch inner fail at the same time.
	fpName1, fpName2 := "github.com/pingcap/tidb/pkg/executor/join/IndexHashJoinBuildHashTablePanic", "github.com/pingcap/tidb/pkg/executor/join/IndexHashJoinFetchInnerResultsErr"
	require.NoError(t, failpoint.Enable(fpName1, `panic("IndexHashJoinBuildHashTablePanic")`))
	require.NoError(t, failpoint.Enable(fpName2, "return"))
	err = tk.QueryToErr("select /*+ INL_HASH_JOIN(s) */ * from t left join s on t.a=s.a order by t.pk")
	require.True(t, strings.Contains(err.Error(), "IndexHashJoinBuildHashTablePanic"))
	require.NoError(t, failpoint.Disable(fpName1))
	require.NoError(t, failpoint.Disable(fpName2))
}

func TestSplitPartitionPanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int, b int, c int)")
	tk.MustExec("create table t2 (a int, b int, c int)")
	tk.MustExec("insert into t1 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec("insert into t2 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec(join.EnableHashJoinV2)
	fpName := "github.com/pingcap/tidb/pkg/executor/join/splitPartitionPanic"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"splitPartitionPanic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	err := tk.QueryToErr("select /*+ hash_join(t1)*/ * from t1 join t2 on t1.a = t2.a and t1.b = t2.b")
	require.EqualError(t, err, "failpoint panic: splitPartitionPanic")
}

func TestProcessOneProbeChunkPanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int, b int, c int)")
	tk.MustExec("create table t2 (a int, b int, c int)")
	tk.MustExec("insert into t1 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec("insert into t2 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec(join.EnableHashJoinV2)
	fpName := "github.com/pingcap/tidb/pkg/executor/join/processOneProbeChunkPanic"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"processOneProbeChunkPanic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	err := tk.QueryToErr("select /*+ hash_join(t1)*/ * from t1 join t2 on t1.a = t2.a and t1.b = t2.b")
	require.EqualError(t, err, "failpoint panic: processOneProbeChunkPanic")
}

func TestCreateTasksPanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int, b int, c int)")
	tk.MustExec("create table t2 (a int, b int, c int)")
	tk.MustExec("insert into t1 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec("insert into t2 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec(join.EnableHashJoinV2)
	fpName := "github.com/pingcap/tidb/pkg/executor/join/createTasksPanic"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"createTasksPanic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	err := tk.QueryToErr("select /*+ hash_join(t1)*/ * from t1 join t2 on t1.a = t2.a and t1.b = t2.b")
	require.EqualError(t, err, "failpoint panic: createTasksPanic")
}

func TestBuildHashTablePanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (a int, b int, c int)")
	tk.MustExec("create table t2 (a int, b int, c int)")
	tk.MustExec("insert into t1 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec("insert into t2 values (1, 1, 1), (1, 2, 2), (2, 1, 3), (2, 2, 4)")
	tk.MustExec(join.EnableHashJoinV2)
	fpName := "github.com/pingcap/tidb/pkg/executor/join/buildHashTablePanic"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"buildHashTablePanic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	err := tk.QueryToErr("select /*+ hash_join(t1)*/ * from t1 join t2 on t1.a = t2.a and t1.b = t2.b")
	require.EqualError(t, err, "failpoint panic: buildHashTablePanic")
}

func TestKillDuringProbe(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t(c1 int, c2 int)")
	tk.MustExec("create table t1(c1 int, c2 int)")
	tk.MustExec("insert into t values(1,1),(2,2)")
	tk.MustExec("insert into t1 values(2,3),(4,4)")
	tk.MustExec(join.EnableHashJoinV2)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/killedDuringProbe", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/killedDuringProbe"))
	}()
	// inner join
	err := tk.QueryToErr("select /*+ HASH_JOIN(t, t1) */ * from t join t1 on t.c1 = t1.c1")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	// left outer join with outer to build
	err = tk.QueryToErr("select /*+ HASH_JOIN(t, t1) */ * from t left join t1 on t.c1 = t1.c1 where t.c1 = 1 or t1.c2 > 20")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	// left outer join with inner to build
	err = tk.QueryToErr("select /*+ HASH_JOIN_BUILD(t) */ * from t left outer join t1 on t.c1 = t1.c1 where t.c1 = 1 or t1.c2 > 20")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	tk.MustExec("insert into t1 values(1,30),(2,40)")
	// left outer join with inner to build
	err = tk.QueryToErr("select /*+ HASH_JOIN_BUILD(t) */ * from t left outer join t1 on t.c1 = t1.c1 where t.c1 = 1 or t1.c2 > 20")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
}

func TestKillDuringBuild(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t(c1 int, c2 int)")
	tk.MustExec("create table t1(c1 int, c2 int)")
	tk.MustExec("insert into t values(1,1),(2,2)")
	tk.MustExec("insert into t1 values(2,3),(4,4)")
	tk.MustExec(join.EnableHashJoinV2)
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/killedDuringBuild", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/killedDuringBuild"))
	}()
	// inner join
	err := tk.QueryToErr("select /*+ HASH_JOIN(t, t1) */ * from t join t1 on t.c1 = t1.c1")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	// left outer join with outer to build
	err = tk.QueryToErr("select /*+ HASH_JOIN(t, t1) */ * from t left join t1 on t.c1 = t1.c1")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
	// left outer join with inner to build
	err = tk.QueryToErr("select /*+ HASH_JOIN_BUILD(t) */ * from t left outer join t1 on t.c1 = t1.c1")
	require.Equal(t, exeerrors.ErrQueryInterrupted, err)
}

func TestIssue54755(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("create table t1(pk INTEGER AUTO_INCREMENT, col_int_nokey INTEGER, col_int_key INTEGER, col_varchar_key VARCHAR(1), col_varchar_nokey VARCHAR(1), PRIMARY KEY (pk), KEY (col_int_key), KEY (col_varchar_key, col_int_key))")
	tk.MustExec("create table t2(pk INTEGER AUTO_INCREMENT, col_int_nokey INTEGER, col_int_key INTEGER, col_varchar_key VARCHAR(1), col_varchar_nokey VARCHAR(1), PRIMARY KEY (pk), KEY (col_int_key), KEY (col_varchar_key, col_int_key))")
	tk.MustExec("insert into t1(col_int_key, col_int_nokey,col_varchar_key, col_varchar_nokey) values(4,2,'v','v'),(62,150,'v','v')")
	tk.MustExec("insert into t2(col_int_key, col_int_nokey,col_varchar_key, col_varchar_nokey) values(8,null,'x','x'),(7,8,'d','d')")
	tk.MustExec(join.EnableHashJoinV2)
	// right join
	tk.MustQuery("select max(SQ1_alias2.col_int_nokey) as SQ1_field1 from ( t2 as SQ1_alias1 right join t1 as SQ1_alias2 on ( SQ1_alias2.col_varchar_key = SQ1_alias1.col_varchar_nokey ))").Check(testkit.Rows("150"))
	// left join
	tk.MustQuery("select max(SQ1_alias2.col_int_nokey) as SQ1_field1 from ( t1 as SQ1_alias2 left join t2 as SQ1_alias1 on ( SQ1_alias2.col_varchar_key = SQ1_alias1.col_varchar_nokey ))").Check(testkit.Rows("150"))
}

func TestIssue55016(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t(a varchar(10), b char(10))")
	tk.MustExec("insert into t values('aa','a')")
	for _, hashJoinV2 := range join.HashJoinV2Strings {
		tk.MustExec(hashJoinV2)
		tk.MustQuery("select count(*) from t t1 join t t2 on t1.a = t2.b and t2.a = t1.b").Check(testkit.Rows("0"))
	}
}

func TestIssue56214(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t3;")
	tk.MustExec("create table t1(id int, value int)")
	tk.MustExec("create table t2(id int, value int)")
	tk.MustExec("create table t3(id int, value int)")
	tk.MustExec("insert into t1 values(1,2),(2,3),(3,4)")
	tk.MustExec("insert into t2 values(1,10),(1,1),(2,10),(2,10)")
	tk.MustExec("insert into t3 values(1,10),(1,20)")
	for _, hashJoinV2 := range join.HashJoinV2Strings {
		tk.MustExec(hashJoinV2)
		tk.MustQuery("select value, (select t1.id from t1 join t2 on t1.id = t2.id and t1.value < t2.value - t3.value + 3) d from t3 order by value").Check(testkit.Rows("10 1", "20 <nil>"))
	}
}

func TestIssue56825(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("create table t1(id int, col1 int)")
	tk.MustExec("create table t2(id int, col1 int, col2 int, col3 int, col4 int, col5 int)")
	tk.MustExec("insert into t1 values(1,2),(2,3)")
	tk.MustExec("insert into t2 values(1,2,3,4,5,6),(3,4,5,6,7,8),(4,5,6,7,8,9)")
	tk.MustExec("analyze table t1")
	tk.MustExec("analyze table t2")
	// t1 as build side
	for _, hashJoinV2 := range join.HashJoinV2Strings {
		tk.MustExec(hashJoinV2)
		tk.MustQuery("select * from t1 left join t2 on t1.id = t2.id and t1.col1 <= t2.col1 order by t1.id").Check(testkit.Rows("1 2 1 2 3 4 5 6", "2 3 <nil> <nil> <nil> <nil> <nil> <nil>"))
		tk.MustQuery("select * from t1 right join t2 on t1.id = t2.id and t1.col1 <= t2.col1 order by t2.id").Check(testkit.Rows("1 2 1 2 3 4 5 6", "<nil> <nil> 3 4 5 6 7 8", "<nil> <nil> 4 5 6 7 8 9"))
	}
	tk.MustExec("insert into t1 values(10,20),(11,21),(12,22),(13,23),(14,24),(15,25)")
	tk.MustExec("analyze table t1")
	// t2 as build side
	for _, hashJoinV2 := range join.HashJoinV2Strings {
		tk.MustExec(hashJoinV2)
		tk.MustQuery("select * from t1 left join t2 on t1.id = t2.id and t1.col1 <= t2.col1 order by t1.id").Check(testkit.Rows(
			"1 2 1 2 3 4 5 6",
			"2 3 <nil> <nil> <nil> <nil> <nil> <nil>",
			"10 20 <nil> <nil> <nil> <nil> <nil> <nil>",
			"11 21 <nil> <nil> <nil> <nil> <nil> <nil>",
			"12 22 <nil> <nil> <nil> <nil> <nil> <nil>",
			"13 23 <nil> <nil> <nil> <nil> <nil> <nil>",
			"14 24 <nil> <nil> <nil> <nil> <nil> <nil>",
			"15 25 <nil> <nil> <nil> <nil> <nil> <nil>",
		))
		tk.MustQuery("select * from t1 right join t2 on t1.id = t2.id and t1.col1 <= t2.col1 order by t2.id").Check(testkit.Rows("1 2 1 2 3 4 5 6", "<nil> <nil> 3 4 5 6 7 8", "<nil> <nil> 4 5 6 7 8 9"))
	}
}

func TestNullAwareLeftOuterSemiJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_init_chunk_size=1, tidb_hash_join_concurrency=3")
	tk.MustExec("create table l(id int primary key, a int, b varchar(10) collate utf8mb4_general_ci, c int)")
	tk.MustExec("create table r(a int, b varchar(10) collate utf8mb4_general_ci, c int)")
	tk.MustExec("insert into l values (1,1,'a',1),(2,1,'x',1),(3,2,'x',1),(4,null,'a',1),(5,2,null,1),(6,1,'a',null)")
	single := "select a in (select a from r) from l order by id"
	tuple := "select b, id, (a,b) in (select a,b from r where l.c < r.c) from l order by id"
	plan := func(sql string) string {
		return fmt.Sprint(tk.MustQuery("explain format='brief' " + sql).Rows())
	}
	// Toggle switch, plan selection, and empty build side.
	tk.MustExec("set tidb_enable_null_aware_anti_join=off")
	require.Contains(t, plan(single), "CARTESIAN left outer semi join")
	tk.MustExec("set tidb_enable_null_aware_anti_join=on")
	require.Contains(t, plan(single), "Null-aware left outer semi join")
	require.Contains(t, plan(tuple), "Null-aware left outer semi join")
	tk.MustQuery(single).Check(testkit.Rows("0", "0", "0", "0", "0", "0"))

	// Non-null build row: single-key and multi-key three-valued matching with collation.
	tk.MustExec("insert into r values (1,'A',2)")
	tk.MustQuery(single).Check(testkit.Rows("1", "1", "0", "<nil>", "0", "1"))
	tk.MustQuery(tuple).Check(testkit.Rows("a 1 1", "x 2 0", "x 3 0", "a 4 <nil>", "<nil> 5 0", "a 6 0"))

	// After decorrelation the second comparison depends on both inputs.
	mixedKeys := "(l.a,l.c) not in (select r.a,r.c+l.a from r)"
	tk.MustQuery("select " + mixedKeys + " from l order by id").
		Check(testkit.Rows("1", "1", "1", "<nil>", "1", "<nil>"))
	tk.MustQuery("select id from l where " + mixedKeys + " order by id").
		Check(testkit.Rows("1", "2", "3", "5"))

	// Build side with NULL rows: IN / NOT IN symmetry and outer-side left cond.
	tk.MustExec("insert into r values (null,'z',3)")
	wantSingle := testkit.Rows("1", "1", "<nil>", "<nil>", "<nil>", "1")
	tk.MustQuery(single).Check(wantSingle)
	tk.MustExec("set tidb_opt_enable_hash_join=off")
	tk.MustQuery(single).Check(wantSingle)
	tk.MustExec("set tidb_opt_enable_hash_join=on")
	tk.MustQuery("select /*+ no_hash_join(l, r) */ a in (select a from r) from l order by id").Check(wantSingle)
	require.Contains(t, plan("select /*+ merge_join(r@sel_2) */ a in (select a from r) from l"), "Null-aware left outer semi join")
	require.Contains(t, fmt.Sprint(tk.MustQuery("show warnings").Rows()), "is inapplicable")
	tk.MustQuery("select a not in (select a from r) from l order by id").
		Check(testkit.Rows("0", "0", "<nil>", "<nil>", "<nil>", "0"))
	outerFilter := "select a in (select r.a from r where l.a > 1) from l order by id"
	filterPlan := plan(outerFilter)
	require.Contains(t, filterPlan, "Null-aware left outer semi join")
	require.Contains(t, filterPlan, "left cond:")
	tk.MustQuery(outerFilter).Check(testkit.Rows("0", "0", "<nil>", "0", "<nil>", "0"))

	// Full build side with duplicates and partial NULLs.
	tk.MustExec("insert into r values (1,'A',2),(1,null,2),(2,'x',null)")
	tk.MustQuery(single).Check(testkit.Rows("1", "1", "1", "<nil>", "1", "1"))
	want := testkit.Rows("a 1 1", "x 2 <nil>", "x 3 0", "a 4 <nil>", "<nil> 5 <nil>", "a 6 0")
	tk.MustQuery(tuple).Check(want)

	// Fallback paths that must stay off null-aware hash join.
	ordinaryKey := "select l.b in (select r.b from r where r.a=l.a) from l order by id"
	require.NotContains(t, plan(ordinaryKey), "Null-aware")
	tk.MustQuery(ordinaryKey).Check(testkit.Rows("1", "<nil>", "1", "0", "<nil>", "1"))
	apply := "select a in (select /*+ no_decorrelate() */ r.a from r where l.c < r.c) from l order by id"
	require.Contains(t, plan(apply), "Apply")
	tk.MustQuery(apply).Check(testkit.Rows("1", "1", "<nil>", "<nil>", "<nil>", "0"))
	mutableKey := "select (a + rand(), b) in (select a,b from r) from l"
	require.NotContains(t, plan(mutableKey), "Null-aware")

	t.Run("tuple membership across output chunks", func(t *testing.T) {
		tk.MustExec("create table probe_keys(id int, a int, b int)")
		tk.MustExec("create table build_keys(a int, b int)")
		tk.MustExec("insert into probe_keys values (1,1,1),(2,7,2),(3,3,7),(4,7,7),(5,null,7),(6,7,null)")
		tk.MustExec("insert into build_keys values (1,1),(null,2),(3,null)")
		q := "select (a,b) in (select a,b from build_keys) from probe_keys"
		require.Contains(t, plan(q), "Null-aware left outer semi join")
		tk.MustQuery(q + " order by id").Check(testkit.Rows("1", "<nil>", "<nil>", "0", "<nil>", "<nil>"))

		// Return only the IN flag. With 48 rows and a 32-row limit the result spans chunks.
		for range 3 {
			tk.MustExec("insert into probe_keys select * from probe_keys")
		}
		tk.MustExec("set tidb_max_chunk_size=32")
		defer tk.MustExec("set tidb_max_chunk_size=default")
		rs, err := tk.Exec(q)
		require.NoError(t, err)
		defer func() { require.NoError(t, rs.Close()) }()
		chk := rs.NewChunk(nil)
		var batches, matches, misses, unknowns int
		for {
			require.NoError(t, rs.Next(context.Background(), chk))
			if chk.NumRows() == 0 {
				break
			}
			batches++
			for i := range chk.NumRows() {
				row := chk.GetRow(i)
				switch {
				case row.IsNull(0):
					unknowns++
				case row.GetInt64(0) == 1:
					matches++
				default:
					require.Zero(t, row.GetInt64(0))
					misses++
				}
			}
		}
		require.Greater(t, batches, 1)
		require.Equal(t, 8, matches)
		require.Equal(t, 8, misses)
		require.Equal(t, 32, unknowns)
	})

	// Re-run the multi-key probe after spilling its build rows.
	fp := "github.com/pingcap/tidb/pkg/executor/join/testRowContainerSpill"
	require.NoError(t, failpoint.Enable(fp, "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(fp)) })
	oomAction := tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0]
	tk.MustExec("set global tidb_mem_oom_action='LOG'")
	defer tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action='%s'", oomAction))
	tk.MustExec("set tidb_mem_quota_query=1")
	spilled := false
	for _, row := range tk.MustQuery("explain analyze " + tuple).Rows() {
		if strings.Contains(fmt.Sprint(row[0]), "HashJoin") {
			disk := fmt.Sprint(row[len(row)-1])
			spilled = disk != "0 Bytes" && disk != "N/A"
		}
	}
	require.True(t, spilled)
	tk.MustQuery(tuple).Check(want)
}

// orderPreservingHashJoinData builds a probe table with an index on the ordering column
// and a small build table that only covers part of the probe side's join keys.
func orderPreservingHashJoinData(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tk.MustExec("drop table if exists probe, build")
	tk.MustExec("create table probe(a int, b int, key(b))")
	tk.MustExec("create table build(a int, c int)")
	probeRows := make([]string, 0, 20000)
	for i := range 20000 {
		probeRows = append(probeRows, fmt.Sprintf("(%d,%d)", i%50, i))
	}
	tk.MustExec("insert into probe values " + strings.Join(probeRows, ","))
	buildRows := make([]string, 0, 40)
	for i := range 40 {
		buildRows = append(buildRows, fmt.Sprintf("(%d,%d)", i, i*10))
	}
	tk.MustExec("insert into build values " + strings.Join(buildRows, ","))
	// The plans asserted below depend on the collected statistics. The statistics
	// handle processes the table creation in the background and can do so after an
	// ANALYZE, leaving the table with pseudo statistics, so analyze until they stick.
	require.Eventually(t, func() bool {
		tk.MustExec("analyze table probe, build")
		for table, rowCount := range map[string]string{"probe": "20000.00", "build": "40.00"} {
			rows := tk.MustQuery("explain select * from " + table).Rows()
			last := rows[len(rows)-1]
			if fmt.Sprint(last[1]) != rowCount || strings.Contains(fmt.Sprint(last[4]), "stats:pseudo") {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond)
}

// requireOrderedBy checks that col of every returned row is non-decreasing, which is what
// an order-preserving hash join promises the Limit above it.
func requireOrderedBy(t *testing.T, rows [][]any, col int) {
	sawValue := false
	prev := 0
	for i, row := range rows {
		s := fmt.Sprintf("%v", row[col])
		if s == "<nil>" {
			// NULL sorts first in ascending order, so it must not follow a value.
			require.Falsef(t, sawValue, "row %d breaks the ordering: NULL after %d", i, prev)
			continue
		}
		var v int
		_, err := fmt.Sscanf(s, "%d", &v)
		require.NoError(t, err)
		if sawValue {
			require.LessOrEqualf(t, prev, v, "row %d breaks the ordering: %d after %d", i, v, prev)
		}
		prev = v
		sawValue = true
	}
}

// TestOrderPreservingHashJoin covers the hash join that serves ORDER BY from its probe
// side instead of leaving a Sort above the join.
// TestOrderPreservingHashJoinExplainExplore checks that EXPLAIN EXPLORE can enumerate plans
// for a query whose planning records tidb_opt_hash_join_keep_order.
func TestOrderPreservingHashJoinExplainExplore(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)

	q := "select probe.b from probe join build on probe.a = build.a order by probe.b limit 10"
	rows := tk.MustQuery("explain explore " + q).Rows()
	require.NotEmpty(t, rows)
	// The exploration flips the variable, so both the order-preserving hash join and a
	// plan without it are among the candidates.
	var ordered, other bool
	for _, row := range rows {
		plan := fmt.Sprint(row...)
		if strings.Contains(plan, "keep probe order:true") {
			ordered = true
		} else {
			other = true
		}
	}
	require.True(t, ordered, "no candidate keeps the probe order: %v", rows)
	require.True(t, other, "every candidate keeps the probe order: %v", rows)
	// The exploration must leave the session's own setting alone.
	tk.MustQuery("select @@tidb_opt_hash_join_keep_order").Check(testkit.Rows("1"))
}

func TestOrderPreservingHashJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)

	var plan string
	// The shapes the optimization is meant for: the ordering comes from the probe side and
	// the parent only wants a few rows, so the Sort/TopN disappears.
	for _, q := range []string{
		"select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10",
		"select /*+ hash_join(probe, build) */ probe.b from probe where probe.a in (select a from build) order by probe.b limit 10",
		"select /*+ hash_join(probe, build) */ probe.b from probe where not exists (select 1 from build where build.a = probe.a) order by probe.b limit 10",
	} {
		plan = tk.MustQuery("explain " + q).String()
		require.Containsf(t, plan, "keep probe order:true", "expected an order-preserving hash join for %s, got:\n%s", q, plan)
		require.NotContainsf(t, plan, "TopN", "the TopN should be gone for %s, got:\n%s", q, plan)
		requireOrderedBy(t, tk.MustQuery(q).Rows(), 0)
	}

	// A filter between the Limit and the join makes the join produce more rows than the
	// Limit asks for; every one of them still has to come out.
	q := "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a where build.c > 100 order by probe.b limit 2000"
	require.Contains(t, tk.MustQuery("explain "+q).String(), "keep probe order:true")
	rows := tk.MustQuery(q).Rows()
	require.Len(t, rows, 2000)
	requireOrderedBy(t, rows, 0)

	// All probe workers run, and the rows must still be exactly the ones a TopN over an
	// ordinary hash join returns, whether the Limit stops inside the first small probe
	// fetch or only after most of the probe side has been read.
	plan = tk.MustQuery("explain analyze select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10").String()
	require.Contains(t, plan, "keep probe order:true")
	require.Contains(t, plan, "probe:{concurrency:5")
	for _, limit := range []int{1, 31, 33, 1025, 9000, 15999, 20000} {
		q := fmt.Sprintf("select /*+ hash_join(probe, build) */ probe.b, build.c from probe join build on probe.a = build.a order by probe.b limit %d", limit)
		tk.MustExec("set @@tidb_hash_join_version = 'legacy'")
		want := tk.MustQuery(q).Rows()
		tk.MustExec("set @@tidb_hash_join_version = 'optimized'")
		if limit <= 1025 {
			require.Contains(t, tk.MustQuery("explain "+q).String(), "keep probe order:true")
		}
		for range 5 {
			require.Equal(t, want, tk.MustQuery(q).Rows(), "limit %d", limit)
		}
	}

	// Pseudo statistics give both sides the same number of distinct keys, which says
	// nothing about how the keys overlap, so it must not make an anti join look empty.
	tk.MustExec("create table pseudo_probe(a int not null, key(a))")
	tk.MustExec("create table pseudo_build(a int not null)")
	plan = tk.MustQuery("explain select max(a) from pseudo_probe where a not in (select a from pseudo_build)").String()
	require.Contains(t, plan, "stats:pseudo")
	require.Containsf(t, plan, "keep probe order:true", "expected an order-preserving anti join, got:\n%s", plan)
}

// TestOrderPreservingHashJoinFanOut covers duplicate build keys: every matching probe row
// joins 60 build rows, so one probe chunk fills several result chunks and the worker sends
// full chunks while it is still inside that probe chunk. The Limit stops at every position
// of that fan-out: inside a probe row's matches, at their end, and across result chunks.
func TestOrderPreservingHashJoinFanOut(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)
	const fanOut = 60
	tk.MustExec("create table dup(a int, c int)")
	dupRows := make([]string, 0, 40*fanOut)
	for a := range 40 {
		for j := range fanOut {
			dupRows = append(dupRows, fmt.Sprintf("(%d,%d)", a, a*1000+j))
		}
	}
	tk.MustExec("insert into dup values " + strings.Join(dupRows, ","))
	tk.MustExec("analyze table dup")

	// The matching probe rows in order: probe.b = i has probe.a = i % 50, and dup holds
	// the keys below 40.
	matching := make([]int, 0, 16000)
	for b := range 20000 {
		if b%50 < 40 {
			matching = append(matching, b)
		}
	}
	check := func(limit int) {
		q := fmt.Sprintf("select /*+ hash_join(probe, dup) */ probe.b, probe.a, dup.c from probe join dup on probe.a = dup.a order by probe.b limit %d", limit)
		plan := tk.MustQuery("explain " + q).String()
		require.Containsf(t, plan, "keep probe order:true", "limit %d:\n%s", limit, plan)
		require.NotContainsf(t, plan, "TopN", "limit %d:\n%s", limit, plan)
		for range 3 {
			rows := tk.MustQuery(q).Rows()
			require.Len(t, rows, limit)
			requireOrderedBy(t, rows, 0)
			// Group by probe row: the groups are the matching probe rows in order, every
			// group but the last is complete, and no build row repeats inside a group.
			group, seen := -1, map[string]struct{}{}
			for i, row := range rows {
				b, err := strconv.Atoi(row[0].(string))
				require.NoError(t, err)
				if i%fanOut == 0 {
					group++
					seen = map[string]struct{}{}
				}
				require.Equalf(t, matching[group], b, "limit %d, row %d", limit, i)
				a, c := row[1].(string), row[2].(string)
				require.Equal(t, strconv.Itoa(b%50), a)
				cv, err := strconv.Atoi(c)
				require.NoError(t, err)
				require.Equalf(t, b%50, cv/1000, "limit %d, row %d", limit, i)
				require.Less(t, cv%1000, fanOut)
				require.NotContainsf(t, seen, c, "limit %d, row %d: build row returned twice", limit, i)
				seen[c] = struct{}{}
			}
		}
	}
	limits := []int{1, fanOut - 1, fanOut, fanOut + 1, 1023, 1024, 1025, 1500, 5000, 32 * fanOut, 32*fanOut + 7, 100000}
	for _, limit := range limits {
		check(limit)
	}
	// Small chunks: many more result chunks per probe chunk.
	tk.MustExec("set @@tidb_max_chunk_size = 32")
	for _, limit := range limits {
		check(limit)
	}
}

// TestOrderPreservingHashJoinCachedPlan checks that a cached plan which keeps the probe order
// still returns ordered rows after the session switches to the legacy hash join, which
// does not preserve that order.
func TestOrderPreservingHashJoinCachedPlan(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)

	q := "select /*+ hash_join(probe, build) */ probe.b, build.c from probe join build on probe.a = build.a order by probe.b limit ?"
	tk.MustExec("set @@tidb_hash_join_version = 'optimized'")
	tk.MustExec("prepare st from '" + q + "'")
	tk.MustExec("set @n = 1025")
	want := tk.MustQuery("execute st using @n").Rows()
	require.Len(t, want, 1025)
	requireOrderedBy(t, want, 0)
	tk.MustQuery("execute st using @n").Check(want)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	require.Contains(t, tk.MustQuery("explain "+strings.Replace(q, "?", "1025", 1)).String(), "keep probe order:true")

	tk.MustExec("set @@tidb_hash_join_version = 'legacy'")
	for range 10 {
		tk.MustQuery("execute st using @n").Check(want)
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	}

	// The cached join cannot spill, so it is not reused once the memory quota is lowered
	// below its build side: the statement is planned again, as a fresh optimization would.
	tk.MustExec("set @@tidb_hash_join_version = 'optimized'")
	oomAction := tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0]
	defer tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action='%s'", oomAction))
	tk.MustExec("set global tidb_mem_oom_action='LOG'")
	// Only the plan choice is of interest, so let the replanned join run without
	// spilling: no join can spill its way into a quota this small.
	tmpStorage := tk.MustQuery("select @@global.tidb_enable_tmp_storage_on_oom").Rows()[0][0]
	defer tk.MustExec(fmt.Sprintf("set global tidb_enable_tmp_storage_on_oom=%s", tmpStorage))
	tk.MustExec("set global tidb_enable_tmp_storage_on_oom=off")
	connID := tk.Session().ShowProcess().ID
	// EXPLAIN FOR CONNECTION shows the plan of the statement that ran just before it.
	lastPlan := func() string {
		tk.MustQuery("execute st using @n").Check(want)
		return tk.MustQuery(fmt.Sprintf("explain for connection %d", connID)).String()
	}
	tk.MustQuery("execute st using @n").Check(want)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	require.Contains(t, lastPlan(), "keep probe order:true")
	tk.MustExec("set @@tidb_mem_quota_query = 1500")
	tk.MustQuery("execute st using @n").Check(want)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	require.NotContains(t, lastPlan(), "keep probe order:true")
	tk.MustQuery("execute st using @n").Check(want)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

// TestOrderPreservingHashJoinRejected pins the cases the planner must not claim it can
// order, because the executor that would run them does not preserve the probe order.
func TestOrderPreservingHashJoinRejected(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)

	for _, tc := range []struct {
		name string
		prep string
		sql  string
	}{
		{
			// Hash join v1 has no order-preserving probe at all.
			name: "hash join v1",
			prep: "set @@tidb_hash_join_version = 'legacy'",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 3000",
		},
		{
			// NullEQ keys are not supported by v2, so this falls back to v1.
			name: "null-safe equal",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a <=> build.a order by probe.b limit 3000",
		},
		{
			// A cartesian join has no equal conditions, which v2 does not support either.
			name: "cartesian join",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a > build.a order by probe.b limit 3000",
		},
		{
			// outerJoinProbe appends a batch's null-extended rows after that batch's
			// matched rows, so probe order does not survive an outer join.
			name: "left outer join",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe left join build on probe.a = build.a order by probe.b limit 3000",
		},
		{
			// The join cannot spill, so it is not offered when the build side (40 rows)
			// is estimated not to fit in the memory quota.
			name: "build side over the memory quota",
			prep: "set @@tidb_mem_quota_query = 100",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10",
		},
		{
			// The 40 build rows themselves fit in this quota; their hash table, which
			// keeps about 48 more bytes for each row, does not.
			name: "hash table of the build side over the memory quota",
			prep: "set @@tidb_mem_quota_query = 1500",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10",
		},
		{
			// A MEMORY_QUOTA hint replaces tidb_mem_quota_query for the statement. The
			// 20000 build rows fit in the default quota and not in the hinted 1 MB.
			name: "build side over the MEMORY_QUOTA hint",
			sql:  "select /*+ memory_quota(1 MB) hash_join(p1, p2) */ p1.b, p2.a from probe p1 join probe p2 on p1.b = p2.b order by p1.b limit 10",
		},
		{
			// The probe side is a derived table that needs a TopN of its own, so it
			// cannot deliver the order as it reads and the join could not stop it early.
			name: "probe side needs a TopN",
			sql:  "select /*+ hash_join(p, build) */ p.a from (select a, b from probe order by a limit 5000) p join build on p.a = build.a order by p.a limit 10",
		},
		{
			// The join is estimated to return 16000 rows. A limit above half of that
			// leaves too little of the probe side unread to be worth an ordered scan.
			name: "limit above half of the join's rows",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 9000",
		},
		{
			// The build side holds every join key of the probe side, so the anti join
			// is estimated to return nothing and the limit would never stop it early.
			name: "anti join whose build side holds every probe key",
			sql:  "select /*+ hash_join(probe) */ probe.b from probe where not exists (select 1 from probe p2 where p2.a = probe.a) order by probe.b limit 10",
		},
		{
			name: "tidb_opt_hash_join_keep_order is off",
			prep: "set @@tidb_opt_hash_join_keep_order = off",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10",
		},
		{
			// Without a limit the probe side is read to the end anyway, so there is
			// nothing to gain from keeping its order.
			name: "no limit",
			sql:  "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			if tc.prep != "" {
				tk.MustExec(tc.prep)
			}
			plan := tk.MustQuery("explain " + tc.sql).String()
			require.NotContainsf(t, plan, "keep probe order:true",
				"%s must not be planned as an order-preserving hash join, got:\n%s", tc.name, plan)
			if strings.Contains(tc.prep, "tidb_mem_quota_query") || strings.Contains(tc.sql, "memory_quota") {
				// Only the plan is of interest: no plan runs within such a quota.
				return
			}
			requireOrderedBy(t, tk.MustQuery(tc.sql).Rows(), 0)
		})
	}
}

// TestOrderPreservingHashJoinEmptyBuild runs an order-preserving join whose build side is
// empty. The join then finishes without ever opening its probe side, and must still close
// cleanly and work when the statement is run again.
func TestOrderPreservingHashJoinEmptyBuild(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)
	q := "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a and build.c < 0 order by probe.b limit 10"
	require.Contains(t, tk.MustQuery("explain "+q).String(), "keep probe order:true")
	for range 3 {
		tk.MustQuery(q).Check(testkit.Rows())
	}
	q = "select /*+ hash_join(probe, build) */ probe.b from probe join build on probe.a = build.a order by probe.b limit 10"
	require.Contains(t, tk.MustQuery("explain "+q).String(), "keep probe order:true")
	require.Len(t, tk.MustQuery(q).Rows(), 10)
}

// TestOrderPreservingHashJoinOuterBuild makes sure a build side that is also the outer
// side is never planned as an order-preserving join and keeps emitting all of its
// unmatched rows: those rows come from a scan of the row table after probing is over,
// which does not follow the probe order.
func TestOrderPreservingHashJoinOuterBuild(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists big, small")
	tk.MustExec("create table big(a int, b int)")
	tk.MustExec("create table small(a int, c int, key(c))")
	bigRows := make([]string, 0, 20000)
	for i := range 20000 {
		bigRows = append(bigRows, fmt.Sprintf("(%d,%d)", i, i))
	}
	tk.MustExec("insert into big values " + strings.Join(bigRows, ","))
	smallRows := make([]string, 0, 3000)
	for i := range 3000 {
		smallRows = append(smallRows, fmt.Sprintf("(%d,%d)", i, i))
	}
	tk.MustExec("insert into small values " + strings.Join(smallRows, ","))
	tk.MustExec("analyze table big, small")

	q := "select /*+ hash_join(big, small), hash_join_build(big) */ small.c, big.b from big left join small on big.a = small.a order by small.c limit 20000"
	require.NotContains(t, tk.MustQuery("explain "+q).String(), "keep probe order:true")
	rows := tk.MustQuery(q).Rows()
	require.Len(t, rows, 20000)
	requireOrderedBy(t, rows, 0)
}

// TestOrderPreservingHashJoinErrorPaths runs the probe panic and kill failpoints against an
// order-preserving join. A probe worker that fails leaves its ordered result channel open,
// so the error has to reach Next through the error channel and Close must still finish.
func TestOrderPreservingHashJoinErrorPaths(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)
	tk.MustExec(join.EnableHashJoinV2)

	queries := []string{
		"select /*+ hash_join(probe, build) */ probe.b, build.c from probe join build on probe.a = build.a order by probe.b limit 2000",
		"select /*+ hash_join(probe, build) */ probe.b from probe where probe.a in (select a from build) order by probe.b limit 2000",
		"select /*+ hash_join(probe, build) */ probe.b from probe where not exists (select 1 from build where build.a = probe.a) order by probe.b limit 1500",
	}
	for _, q := range queries {
		plan := tk.MustQuery("explain " + q).String()
		require.Containsf(t, plan, "keep probe order:true", "%s:\n%s", q, plan)
	}
	// run fails the test instead of hanging it if the statement never returns.
	run := func(q string) error {
		done := make(chan error, 1)
		go func() { done <- tk.QueryToErr(q) }()
		select {
		case err := <-done:
			return err
		case <-time.After(time.Minute):
			require.FailNowf(t, "the statement did not return", "%s", q)
			return nil
		}
	}

	// withFailpoint disables the failpoint even when an assertion stops the test, so that it
	// cannot leak into the checks below or into other tests.
	withFailpoint := func(name, term string, f func()) {
		require.NoError(t, failpoint.Enable(name, term))
		defer func() { require.NoError(t, failpoint.Disable(name)) }()
		f()
	}
	withFailpoint("github.com/pingcap/tidb/pkg/executor/join/processOneProbeChunkPanic", "panic(\"processOneProbeChunkPanic\")", func() {
		for _, q := range queries {
			require.EqualErrorf(t, run(q), "failpoint panic: processOneProbeChunkPanic", "%s", q)
		}
	})
	withFailpoint("github.com/pingcap/tidb/pkg/executor/join/killedDuringProbe", "return(true)", func() {
		for _, q := range queries {
			require.Equalf(t, exeerrors.ErrQueryInterrupted, run(q), "%s", q)
		}
	})

	// The session is still usable and the joins still return ordered rows.
	for _, q := range queries {
		rows := tk.MustQuery(q).Rows()
		require.NotEmpty(t, rows)
		requireOrderedBy(t, rows, 0)
	}
}

// TestOrderPreservingHashJoinMemQuota checks the memory quota behavior of an
// order-preserving join, which never installs the spill action: with temporary storage
// enabled and a quota the statement exceeds, CANCEL returns the quota error, and LOG
// returns the complete ordered result without spilling the join.
func TestOrderPreservingHashJoinMemQuota(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	orderPreservingHashJoinData(t, tk)
	tk.MustExec(join.EnableHashJoinV2)

	q := "select /*+ hash_join(probe, build) */ probe.b, build.c from probe join build on probe.a = build.a order by probe.b limit 2000"
	plan := tk.MustQuery("explain " + q).String()
	require.Containsf(t, plan, "keep probe order:true", "%s", plan)
	want := tk.MustQuery(q).Rows()
	require.Len(t, want, 2000)

	tmpStorage := tk.MustQuery("select @@global.tidb_enable_tmp_storage_on_oom").Rows()[0][0]
	tk.MustExec("set global tidb_enable_tmp_storage_on_oom=on")
	defer tk.MustExec(fmt.Sprintf("set global tidb_enable_tmp_storage_on_oom=%s", tmpStorage))
	oomAction := tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0]
	defer tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action='%s'", oomAction))
	// The planner only offers the plan while the build side is estimated to fit in the
	// quota, so use a quota the 40 build rows fit in and the statement as a whole exceeds.
	// The quota of a MEMORY_QUOTA hint is the one that counts, in both directions.
	selfJoin := "hash_join(p1, p2) */ p1.b, p2.a from probe p1 join probe p2 on p1.b = p2.b order by p1.b limit 10"
	plan = tk.MustQuery("explain select /*+ " + selfJoin).String()
	require.Containsf(t, plan, "keep probe order:true", "%s", plan)
	tk.MustExec("set tidb_mem_quota_query=100")
	plan = tk.MustQuery("explain select /*+ memory_quota(1 GB) " + selfJoin).String()
	require.Containsf(t, plan, "keep probe order:true", "%s", plan)

	tk.MustExec("set tidb_mem_quota_query=8192")
	plan = tk.MustQuery("explain " + q).String()
	require.Containsf(t, plan, "keep probe order:true", "%s", plan)

	tk.MustExec("set global tidb_mem_oom_action='CANCEL'")
	err := tk.QueryToErr(q)
	require.Error(t, err)
	require.Truef(t, exeerrors.ErrMemoryExceedForQuery.Equal(err), "%v", err)

	tk.MustExec("set global tidb_mem_oom_action='LOG'")
	found := false
	for _, row := range tk.MustQuery("explain analyze " + q).Rows() {
		if strings.Contains(fmt.Sprint(row[0]), "HashJoin") {
			found = true
			require.Contains(t, fmt.Sprint(row), "keep probe order:true")
			disk := fmt.Sprint(row[len(row)-1])
			require.Truef(t, disk == "0 Bytes" || disk == "N/A", "the join must not spill, disk: %s", disk)
		}
	}
	require.True(t, found)
	require.Equal(t, want, tk.MustQuery(q).Rows())
}

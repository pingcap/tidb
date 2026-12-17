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

package globalstats_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	"github.com/pingcap/tidb/pkg/statistics/handle/globalstats"
	"github.com/pingcap/tidb/pkg/statistics/handle/storage"
	"github.com/pingcap/tidb/pkg/statistics/handle/types"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestGlobalStatsSameUpperGroupAtBucketBoundary(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("set tidb_analyze_version = 2")
	tk.MustExec("create table same_upper_group (id int, v bigint) partition by hash(id) partitions 12")
	// One partition has eight zeros, ten partitions have one 10 each, and
	// the last partition has one 20. The first bucket's size gate fires
	// after consuming the 20 and eight of the references for 10.
	tk.MustExec(`insert into same_upper_group
		with recursive s(n) as (select 1 union all select n + 1 from s where n < 8)
		select 0, 0 from s`)
	tk.MustExec(`insert into same_upper_group
		with recursive s(n) as (select 1 union all select n + 1 from s where n < 10)
		select n, 10 from s`)
	tk.MustExec("insert into same_upper_group values (11, 20)")
	tk.MustExec("analyze table same_upper_group all columns with 0 topn, 2 buckets, 1 samplerate")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustQuery("select count(*) from same_upper_group where v=10").Check(testkit.Rows("10"))
	plan := tk.MustQuery("explain select * from same_upper_group where v=10").Rows()
	require.Equal(t, "10.00", plan[0][1])
}

func TestShowGlobalStats(t *testing.T) {
	check := func(pruneMode string, metaCnt, globalMetaCnt, bucketsCnt, globalBucketsCnt, histCnt, globalHistCnt, healthyCnt, globalHealthyCnt int) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_analyze_version = 2")
		tk.MustExec("set @@tidb_partition_prune_mode = '" + pruneMode + "'")
		tk.MustExec("create table t (a int, key(a)) partition by hash(a) partitions 2")
		tk.MustExec("insert into t values (1), (2), (3), (4)")
		tk.MustExec("analyze table t with 0 topn, 1 buckets")
		require.Len(t, tk.MustQuery("show stats_meta").Rows(), metaCnt)
		require.Len(t, tk.MustQuery("show stats_meta where partition_name='global'").Rows(), globalMetaCnt)
		require.Len(t, tk.MustQuery("show stats_buckets").Rows(), bucketsCnt)
		require.Len(t, tk.MustQuery("show stats_buckets where partition_name='global'").Rows(), globalBucketsCnt)
		require.Len(t, tk.MustQuery("show stats_histograms").Rows(), histCnt)
		require.Len(t, tk.MustQuery("show stats_histograms where partition_name='global'").Rows(), globalHistCnt)
		require.Len(t, tk.MustQuery("show stats_healthy").Rows(), healthyCnt)
		require.Len(t, tk.MustQuery("show stats_healthy where partition_name='global'").Rows(), globalHealthyCnt)
	}
	check("static", 2, 0, 4, 0, 4, 0, 2, 0)
	check("dynamic", 3, 1, 6, 2, 6, 2, 3, 1)
}

func simpleTest(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, key(a)) partition by hash(a) partitions 10")
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), (6), (8), (10), (20), (30)")
	tk.MustExec("analyze table t with 0 topn, 1 buckets")
}

func TestGlobalStatsPanicInIOWorker(t *testing.T) {
	fpName := "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/PanicInIOWorker"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"inject panic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	simpleTest(t)
}

func TestGlobalStatsWithHistogramAndTopNErr(t *testing.T) {
	fpName := "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/dealHistogramAndTopNErr"
	require.NoError(t, failpoint.Enable(fpName, `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	simpleTest(t)
}

func TestGlobalStatsPanicInCPUWorker(t *testing.T) {
	fpName := "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/PanicInCPUWorker"
	require.NoError(t, failpoint.Enable(fpName, "panic(\"inject panic\")"))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	simpleTest(t)
}

func TestGlobalStatsPanicSametime(t *testing.T) {
	fpName := "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/PanicSameTime"
	require.NoError(t, failpoint.Enable(fpName, `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	simpleTest(t)
}

func TestGlobalStatsErrorSametime(t *testing.T) {
	fpName := "github.com/pingcap/tidb/pkg/statistics/handle/globalstats/ErrorSameTime"
	require.NoError(t, failpoint.Enable(fpName, `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable(fpName))
	}()
	simpleTest(t)
}

func TestBuildGlobalLevelStats(t *testing.T) {
	store := testkit.CreateMockStore(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t, t1;")
	testKit.MustExec("set @@tidb_analyze_version = 2")
	testKit.MustExec("set @@tidb_partition_prune_mode = 'static';")
	testKit.MustExec("create table t(a int, b int, c int) PARTITION BY HASH(a) PARTITIONS 3;")
	testKit.MustExec("create table t1(a int);")
	testKit.MustExec("insert into t values(1,1,1),(3,12,3),(4,20,4),(2,7,2),(5,21,5);")
	testKit.MustExec("insert into t1 values(1),(3),(4),(2),(5);")
	testKit.MustExec("create index idx_t_ab on t(a, b);")
	testKit.MustExec("create index idx_t_b on t(b);")
	testKit.MustExec("select * from t where c = 0")
	testKit.MustExec("select * from t1 where a = 0")
	do, err := session.GetDomain(store)
	require.NoError(t, err)
	statsHandle := do.StatsHandle()
	require.NoError(t, statsHandle.Usage().DumpColStatsUsageToKV())
	testKit.MustExec("analyze table t, t1;")
	result := testKit.MustQuery("show stats_meta where table_name = 't';").Sort()
	require.Len(t, result.Rows(), 3)
	require.Equal(t, "1", result.Rows()[0][5])
	require.Equal(t, "2", result.Rows()[1][5])
	require.Equal(t, "2", result.Rows()[2][5])
	result = testKit.MustQuery("show stats_histograms where table_name = 't';").Sort()
	require.Len(t, result.Rows(), 15)

	result = testKit.MustQuery("show stats_meta where table_name = 't1';").Sort()
	require.Len(t, result.Rows(), 1)
	require.Equal(t, "5", result.Rows()[0][5])
	result = testKit.MustQuery("show stats_histograms where table_name = 't1';").Sort()
	require.Len(t, result.Rows(), 1)

	// Test the 'dynamic' mode
	testKit.MustExec("set @@tidb_partition_prune_mode = 'dynamic';")
	testKit.MustExec("analyze table t, t1;")
	result = testKit.MustQuery("show stats_meta where table_name = 't'").Sort()
	require.Len(t, result.Rows(), 4)
	require.Equal(t, "5", result.Rows()[0][5])
	require.Equal(t, "1", result.Rows()[1][5])
	require.Equal(t, "2", result.Rows()[2][5])
	require.Equal(t, "2", result.Rows()[3][5])
	result = testKit.MustQuery("show stats_histograms where table_name = 't';").Sort()
	require.Len(t, result.Rows(), 20)

	result = testKit.MustQuery("show stats_meta where table_name = 't1';").Sort()
	require.Len(t, result.Rows(), 1)
	require.Equal(t, "5", result.Rows()[0][5])
	result = testKit.MustQuery("show stats_histograms where table_name = 't1';").Sort()
	require.Len(t, result.Rows(), 1)

	testKit.MustExec("analyze table t index idx_t_ab, idx_t_b;")
	result = testKit.MustQuery("show stats_meta where table_name = 't'").Sort()
	require.Len(t, result.Rows(), 4)
	require.Equal(t, "5", result.Rows()[0][5])
	require.Equal(t, "1", result.Rows()[1][5])
	require.Equal(t, "2", result.Rows()[2][5])
	require.Equal(t, "2", result.Rows()[3][5])
	result = testKit.MustQuery("show stats_histograms where table_name = 't';").Sort()
	require.Len(t, result.Rows(), 20)
}

func TestGlobalStatsHealthy(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`
create table t (
	a int,
	key(a)
)
partition by range (a) (
	partition p0 values less than (10),
	partition p1 values less than (20)
)`)

	checkModifyAndCount := func(gModify, gCount, p0Modify, p0Count, p1Modify, p1Count int) {
		rs := tk.MustQuery("show stats_meta").Rows()
		require.Equal(t, fmt.Sprintf("%v", gModify), rs[0][4].(string))  // global.modify_count
		require.Equal(t, fmt.Sprintf("%v", gCount), rs[0][5].(string))   // global.row_count
		require.Equal(t, fmt.Sprintf("%v", p0Modify), rs[1][4].(string)) // p0.modify_count
		require.Equal(t, fmt.Sprintf("%v", p0Count), rs[1][5].(string))  // p0.row_count
		require.Equal(t, fmt.Sprintf("%v", p1Modify), rs[2][4].(string)) // p1.modify_count
		require.Equal(t, fmt.Sprintf("%v", p1Count), rs[2][5].(string))  // p1.row_count
	}
	checkHealthy := func(gH, p0H, p1H int) {
		tk.MustQuery("show stats_healthy").Check(testkit.Rows(
			fmt.Sprintf("test t global %v", gH),
			fmt.Sprintf("test t p0 %v", p0H),
			fmt.Sprintf("test t p1 %v", p1H)))
	}

	tk.MustExec("set @@tidb_analyze_version=2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("analyze table t")
	checkModifyAndCount(0, 0, 0, 0, 0, 0)
	checkHealthy(100, 100, 100)

	tk.MustExec("insert into t values (1), (2)") // update p0
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	checkModifyAndCount(2, 2, 2, 2, 0, 0)
	checkHealthy(0, 0, 100)

	tk.MustExec("insert into t values (11), (12), (13), (14)") // update p1
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	checkModifyAndCount(6, 6, 2, 2, 4, 4)
	checkHealthy(0, 0, 0)

	tk.MustExec("analyze table t")
	checkModifyAndCount(0, 6, 0, 2, 0, 4)
	checkHealthy(100, 100, 100)

	tk.MustExec("insert into t values (4), (5), (15), (16)") // update p0 and p1 together
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	checkModifyAndCount(4, 10, 2, 4, 2, 6)
	checkHealthy(33, 0, 50)
}

func TestGlobalStatsData(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`
create table t (
	a int,
	key(a)
)
partition by range (a) (
	partition p0 values less than (10),
	partition p1 values less than (20)
)`)
	tk.MustExec("set @@tidb_analyze_version=2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), (6), (6), (null), (11), (12), (13), (14), (15), (16), (17), (18), (19), (19)")
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t with 0 topn, 2 buckets")

	tk.MustQuery("select modify_count, count from mysql.stats_meta order by table_id asc").Check(
		testkit.Rows("0 18", "0 8", "0 10")) // global row-count = sum(partition row-count)

	// distinct, null_count, tot_col_size should be the sum of their values in partition-stats, and correlation should be 0
	tk.MustQuery("select distinct_count, null_count, tot_col_size, correlation=0 from mysql.stats_histograms where is_index=0 order by table_id asc").Check(
		testkit.Rows("15 1 17 1", "6 1 7 0", "9 0 10 0"))
	tk.MustQuery("select distinct_count, null_count, tot_col_size, correlation=0 from mysql.stats_histograms where is_index=1 order by table_id asc").Check(
		testkit.Rows("15 1 0 1", "6 1 7 1", "9 0 10 1"))

	tk.MustQuery("show stats_buckets where is_index=0").Check(
		// db table partition col is_idx bucket_id count repeats lower upper ndv
		testkit.Rows("test t global a 0 0 7 2 1 6 0",
			"test t global a 0 1 17 2 11 19 0",
			"test t p0 a 0 0 4 1 1 4 0",
			"test t p0 a 0 1 7 2 5 6 0",
			"test t p1 a 0 0 6 1 11 16 0",
			"test t p1 a 0 1 10 2 17 19 0"))
	tk.MustQuery("show stats_buckets where is_index=1").Check(
		testkit.Rows("test t global a 1 0 7 2 1 6 0",
			"test t global a 1 1 17 2 11 19 0",
			"test t p0 a 1 0 4 1 1 4 0",
			"test t p0 a 1 1 7 2 5 6 0",
			"test t p1 a 1 0 6 1 11 16 0",
			"test t p1 a 1 1 10 2 17 19 0"))
}

func TestGlobalStatsData2(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	testGlobalStats2(t, tk, dom)
}

func TestGlobalStatsData3(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("set @@tidb_analyze_version=2")

	// index(int, int)
	tk.MustExec("drop table if exists tintint")
	tk.MustExec("create table tintint (a int, b int, key(a, b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec(`insert into tintint values ` +
		`(1, 1), (1, 2), (2, 1), (2, 2), (2, 3), (2, 3), (3, 1), (3, 1), (3, 1),` + // values in p0
		`(11, 1), (12, 1), (12, 2), (13, 1), (13, 1), (13, 2), (13, 2), (13, 2)`) // values in p1
	tk.MustExec("analyze table tintint with 2 topn, 2 buckets")

	rs := tk.MustQuery("show stats_meta where table_name='tintint'").Rows()
	require.Equal(t, "17", rs[0][5].(string)) // g.total = p0.total + p1.total
	require.Equal(t, "9", rs[1][5].(string))
	require.Equal(t, "8", rs[2][5].(string))

	tk.MustQuery("show stats_topn where table_name='tintint' and is_index=1").Check(testkit.Rows(
		"test tintint global a 1 (3, 1) 3",
		"test tintint global a 1 (13, 2) 3",
		"test tintint p0 a 1 (2, 3) 2",
		"test tintint p0 a 1 (3, 1) 3",
		"test tintint p1 a 1 (13, 1) 2",
		"test tintint p1 a 1 (13, 2) 3"))

	tk.MustQuery("show stats_buckets where table_name='tintint' and is_index=1").Check(testkit.Rows(
		"test tintint global a 1 0 6 2 (1, 1) (2, 3) 0",    // (2, 3) is popped into it
		"test tintint global a 1 1 11 2 (11, 1) (13, 1) 0", // (13, 1) is popped into it
		"test tintint p0 a 1 0 3 1 (1, 1) (2, 1) 0",
		"test tintint p0 a 1 1 4 1 (2, 2) (2, 2) 0",
		"test tintint p1 a 1 0 2 1 (11, 1) (12, 1) 0",
		"test tintint p1 a 1 1 3 1 (12, 2) (12, 2) 0"))

	rs = tk.MustQuery("show stats_histograms where table_name='tintint' and is_index=1").Rows()
	require.Equal(t, "11", rs[0][6].(string)) // g.ndv = p0.ndv + p1.ndv
	require.Equal(t, "6", rs[1][6].(string))
	require.Equal(t, "5", rs[2][6].(string))

	// index(int, string)
	tk.MustExec("drop table if exists tintstr")
	tk.MustExec("create table tintstr (a int, b varchar(32), key(a, b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec(`insert into tintstr values ` +
		`(1, '1'), (1, '2'), (2, '1'), (2, '2'), (2, '3'), (2, '3'), (3, '1'), (3, '1'), (3, '1'),` + // values in p0
		`(11, '1'), (12, '1'), (12, '2'), (13, '1'), (13, '1'), (13, '2'), (13, '2'), (13, '2')`) // values in p1
	tk.MustExec("analyze table tintstr with 2 topn, 2 buckets")

	rs = tk.MustQuery("show stats_meta where table_name='tintstr'").Rows()
	require.Equal(t, "17", rs[0][5].(string)) // g.total = p0.total + p1.total
	require.Equal(t, "9", rs[1][5].(string))
	require.Equal(t, "8", rs[2][5].(string))

	tk.MustQuery("show stats_topn where table_name='tintstr' and is_index=1").Check(testkit.Rows(
		"test tintstr global a 1 (3, 1) 3",
		"test tintstr global a 1 (13, 2) 3",
		"test tintstr p0 a 1 (2, 3) 2",
		"test tintstr p0 a 1 (3, 1) 3",
		"test tintstr p1 a 1 (13, 1) 2",
		"test tintstr p1 a 1 (13, 2) 3"))

	tk.MustQuery("show stats_buckets where table_name='tintstr' and is_index=1").Check(testkit.Rows(
		"test tintstr global a 1 0 6 2 (1, 1) (2, 3) 0",    // (2, 3) is popped into it
		"test tintstr global a 1 1 11 2 (11, 1) (13, 1) 0", // (13, 1) is popped into it
		"test tintstr p0 a 1 0 3 1 (1, 1) (2, 1) 0",
		"test tintstr p0 a 1 1 4 1 (2, 2) (2, 2) 0",
		"test tintstr p1 a 1 0 2 1 (11, 1) (12, 1) 0",
		"test tintstr p1 a 1 1 3 1 (12, 2) (12, 2) 0"))

	rs = tk.MustQuery("show stats_histograms where table_name='tintstr' and is_index=1").Rows()
	require.Equal(t, "11", rs[0][6].(string)) // g.ndv = p0.ndv + p1.ndv
	require.Equal(t, "6", rs[1][6].(string))
	require.Equal(t, "5", rs[2][6].(string))

	// index(int, double)
	tk.MustExec("drop table if exists tintdouble")
	tk.MustExec("create table tintdouble (a int, b double, key(a, b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec(`insert into tintdouble values ` +
		`(1, 1), (1, 2), (2, 1), (2, 2), (2, 3), (2, 3), (3, 1), (3, 1), (3, 1),` + // values in p0
		`(11, 1), (12, 1), (12, 2), (13, 1), (13, 1), (13, 2), (13, 2), (13, 2)`) // values in p1
	tk.MustExec("analyze table tintdouble with 2 topn, 2 buckets")

	rs = tk.MustQuery("show stats_meta where table_name='tintdouble'").Rows()
	require.Equal(t, "17", rs[0][5].(string)) // g.total = p0.total + p1.total
	require.Equal(t, "9", rs[1][5].(string))
	require.Equal(t, "8", rs[2][5].(string))

	tk.MustQuery("show stats_topn where table_name='tintdouble' and is_index=1").Check(testkit.Rows(
		"test tintdouble global a 1 (3, 1) 3",
		"test tintdouble global a 1 (13, 2) 3",
		"test tintdouble p0 a 1 (2, 3) 2",
		"test tintdouble p0 a 1 (3, 1) 3",
		"test tintdouble p1 a 1 (13, 1) 2",
		"test tintdouble p1 a 1 (13, 2) 3"))

	tk.MustQuery("show stats_buckets where table_name='tintdouble' and is_index=1").Check(testkit.Rows(
		"test tintdouble global a 1 0 6 2 (1, 1) (2, 3) 0",    // (2, 3) is popped into it
		"test tintdouble global a 1 1 11 2 (11, 1) (13, 1) 0", // (13, 1) is popped into it
		"test tintdouble p0 a 1 0 3 1 (1, 1) (2, 1) 0",
		"test tintdouble p0 a 1 1 4 1 (2, 2) (2, 2) 0",
		"test tintdouble p1 a 1 0 2 1 (11, 1) (12, 1) 0",
		"test tintdouble p1 a 1 1 3 1 (12, 2) (12, 2) 0"))

	rs = tk.MustQuery("show stats_histograms where table_name='tintdouble' and is_index=1").Rows()
	require.Equal(t, "11", rs[0][6].(string)) // g.ndv = p0.ndv + p1.ndv
	require.Equal(t, "6", rs[1][6].(string))
	require.Equal(t, "5", rs[2][6].(string))

	// index(double, decimal)
	tk.MustExec("drop table if exists tdoubledecimal")
	tk.MustExec("create table tdoubledecimal (a int, b decimal(30, 2), key(a, b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec(`insert into tdoubledecimal values ` +
		`(1, 1), (1, 2), (2, 1), (2, 2), (2, 3), (2, 3), (3, 1), (3, 1), (3, 1),` + // values in p0
		`(11, 1), (12, 1), (12, 2), (13, 1), (13, 1), (13, 2), (13, 2), (13, 2)`) // values in p1
	tk.MustExec("analyze table tdoubledecimal with 2 topn, 2 buckets")

	rs = tk.MustQuery("show stats_meta where table_name='tdoubledecimal'").Rows()
	require.Equal(t, "17", rs[0][5].(string)) // g.total = p0.total + p1.total
	require.Equal(t, "9", rs[1][5].(string))
	require.Equal(t, "8", rs[2][5].(string))

	tk.MustQuery("show stats_topn where table_name='tdoubledecimal' and is_index=1").Check(testkit.Rows(
		"test tdoubledecimal global a 1 (3, 1.00) 3",
		"test tdoubledecimal global a 1 (13, 2.00) 3",
		"test tdoubledecimal p0 a 1 (2, 3.00) 2",
		"test tdoubledecimal p0 a 1 (3, 1.00) 3",
		"test tdoubledecimal p1 a 1 (13, 1.00) 2",
		"test tdoubledecimal p1 a 1 (13, 2.00) 3"))

	tk.MustQuery("show stats_buckets where table_name='tdoubledecimal' and is_index=1").Check(testkit.Rows(
		"test tdoubledecimal global a 1 0 6 2 (1, 1.00) (2, 3.00) 0",    // (2, 3) is popped into it
		"test tdoubledecimal global a 1 1 11 2 (11, 1.00) (13, 1.00) 0", // (13, 1) is popped into it
		"test tdoubledecimal p0 a 1 0 3 1 (1, 1.00) (2, 1.00) 0",
		"test tdoubledecimal p0 a 1 1 4 1 (2, 2.00) (2, 2.00) 0",
		"test tdoubledecimal p1 a 1 0 2 1 (11, 1.00) (12, 1.00) 0",
		"test tdoubledecimal p1 a 1 1 3 1 (12, 2.00) (12, 2.00) 0"))

	rs = tk.MustQuery("show stats_histograms where table_name='tdoubledecimal' and is_index=1").Rows()
	require.Equal(t, "11", rs[0][6].(string)) // g.ndv = p0.ndv + p1.ndv
	require.Equal(t, "6", rs[1][6].(string))
	require.Equal(t, "5", rs[2][6].(string))

	// index(string, datetime)
	tk.MustExec("drop table if exists tstrdt")
	tk.MustExec("create table tstrdt (a int, b datetime, key(a, b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	tk.MustExec(`insert into tstrdt values ` +
		`(1, '2000-01-01'), (1, '2000-01-02'), (2, '2000-01-01'), (2, '2000-01-02'), (2, '2000-01-03'), (2, '2000-01-03'), (3, '2000-01-01'), (3, '2000-01-01'), (3, '2000-01-01'),` + // values in p0
		`(11, '2000-01-01'), (12, '2000-01-01'), (12, '2000-01-02'), (13, '2000-01-01'), (13, '2000-01-01'), (13, '2000-01-02'), (13, '2000-01-02'), (13, '2000-01-02')`) // values in p1
	tk.MustExec("analyze table tstrdt with 2 topn, 2 buckets")

	rs = tk.MustQuery("show stats_meta where table_name='tstrdt'").Rows()
	require.Equal(t, "17", rs[0][5].(string)) // g.total = p0.total + p1.total
	require.Equal(t, "9", rs[1][5].(string))
	require.Equal(t, "8", rs[2][5].(string))

	tk.MustQuery("show stats_topn where table_name='tstrdt' and is_index=1").Check(testkit.Rows(
		"test tstrdt global a 1 (3, 2000-01-01 00:00:00) 3",
		"test tstrdt global a 1 (13, 2000-01-02 00:00:00) 3",
		"test tstrdt p0 a 1 (2, 2000-01-03 00:00:00) 2",
		"test tstrdt p0 a 1 (3, 2000-01-01 00:00:00) 3",
		"test tstrdt p1 a 1 (13, 2000-01-01 00:00:00) 2",
		"test tstrdt p1 a 1 (13, 2000-01-02 00:00:00) 3"))

	tk.MustQuery("show stats_buckets where table_name='tstrdt' and is_index=1").Check(testkit.Rows(
		"test tstrdt global a 1 0 6 2 (1, 2000-01-01 00:00:00) (2, 2000-01-03 00:00:00) 0",    // (2, 3) is popped into it
		"test tstrdt global a 1 1 11 2 (11, 2000-01-01 00:00:00) (13, 2000-01-01 00:00:00) 0", // (13, 1) is popped into it
		"test tstrdt p0 a 1 0 3 1 (1, 2000-01-01 00:00:00) (2, 2000-01-01 00:00:00) 0",
		"test tstrdt p0 a 1 1 4 1 (2, 2000-01-02 00:00:00) (2, 2000-01-02 00:00:00) 0",
		"test tstrdt p1 a 1 0 2 1 (11, 2000-01-01 00:00:00) (12, 2000-01-01 00:00:00) 0",
		"test tstrdt p1 a 1 1 3 1 (12, 2000-01-02 00:00:00) (12, 2000-01-02 00:00:00) 0"))

	rs = tk.MustQuery("show stats_histograms where table_name='tstrdt' and is_index=1").Rows()
	require.Equal(t, "11", rs[0][6].(string)) // g.ndv = p0.ndv + p1.ndv
	require.Equal(t, "6", rs[1][6].(string))
	require.Equal(t, "5", rs[2][6].(string))
}

func TestGlobalStatsVersion(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`
create table t (
	a int
)
partition by range (a) (
	partition p0 values less than (10),
	partition p1 values less than (20)
)`)
	err := statstestutil.HandleNextDDLEventWithTxn(dom.StatsHandle())
	require.NoError(t, err)
	tk.MustExec("insert into t values (1), (5), (null), (11), (15)")
	tk.MustExec("flush stats_delta *.*")

	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("analyze table t")
	require.Len(t, tk.MustQuery("show stats_meta").Rows(), 3)

	// If we already have global-stats, we can get the latest global-stats by analyzing the newly added partition.
	tk.MustExec("alter table t add partition (partition p2 values less than (30))")
	tk.MustExec("insert t values (13), (14), (22), (23)")
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t partition p2") // it will success since p0 and p1 are both in ver2
	tk.MustExec("flush stats_delta *.*")
	do := dom
	is := do.InfoSchema()
	h := do.StatsHandle()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	globalStats := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	// global.count = p0.count(3) + p1.count(4) + p2.count(2)
	// modify count is 2 because we didn't analyze p1 after the second insert
	require.Equal(t, int64(9), globalStats.RealtimeCount)
	require.Equal(t, int64(2), globalStats.ModifyCount)

	tk.MustExec("analyze table t partition p1;")
	globalStats = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	// global.count = p0.count(3) + p1.count(4) + p2.count(4)
	// The value of modify count is 0 now.
	require.Equal(t, int64(9), globalStats.RealtimeCount)
	require.Equal(t, int64(0), globalStats.ModifyCount)

	tk.MustExec("alter table t drop partition p2;")
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t;")
	globalStats = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	// global.count = p0.count(3) + p1.count(4)
	require.Equal(t, int64(7), globalStats.RealtimeCount)
}

func TestDDLPartition4GlobalStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("set @@session.tidb_analyze_version=2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec(`create table t (a int) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (20),
		partition p2 values less than (30),
		partition p3 values less than (40),
		partition p4 values less than (50),
		partition p5 values less than (60)
	)`)
	do := dom
	is := do.InfoSchema()
	h := do.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), " +
		"(11), (21), (31), (41), (51)," +
		"(12), (22), (32), (42), (52);")
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustExec("analyze table t")
	result := tk.MustQuery("show stats_meta where table_name = 't';").Rows()
	require.Len(t, result, 7)
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	globalStats := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Equal(t, int64(15), globalStats.RealtimeCount)

	tk.MustExec("alter table t truncate partition p2, p4;")
	tk.MustExec("flush stats_delta *.*")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	// We will update the global-stats after the truncate operation.
	globalStats = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Equal(t, int64(11), globalStats.RealtimeCount)

	tk.MustExec("analyze table t;")
	result = tk.MustQuery("show stats_meta where table_name = 't';").Rows()
	// The truncate operation only delete the data from the partition p2 and p4. It will not delete the partition-stats.
	require.Len(t, result, 7)
	// The result for the globalStats.count will be right now
	globalStats = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Equal(t, int64(11), globalStats.RealtimeCount)
}

func TestGlobalStatsNDV(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec(`CREATE TABLE t ( a int, key(a) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20),
    PARTITION p2 VALUES LESS THAN (30),
    PARTITION p3 VALUES LESS THAN (40))`)

	checkNDV := func(ndvs ...int) { // g, p0, ..., p3
		tk.MustExec("analyze table t")
		rs := tk.MustQuery(`show stats_histograms where is_index=1`).Rows()
		require.Len(t, rs, 5)
		for i, ndv := range ndvs {
			require.Equal(t, fmt.Sprintf("%v", ndv), rs[i][6].(string))
		}
	}

	// all partitions are empty
	checkNDV(0, 0, 0, 0, 0)

	// p0 has data while others are empty
	tk.MustExec("insert into t values (1), (2), (3)")
	checkNDV(3, 3, 0, 0, 0)

	// p0, p1, p2 have data while p3 is empty
	tk.MustExec("insert into t values (11), (12), (13), (21), (22), (23)")
	checkNDV(9, 3, 3, 3, 0)

	// all partitions are not empty
	tk.MustExec("insert into t values (31), (32), (33), (34)")
	checkNDV(13, 3, 3, 3, 4)

	// insert some duplicated records
	tk.MustExec("insert into t values (31), (33), (34)")
	tk.MustExec("insert into t values (1), (2), (3)")
	checkNDV(13, 3, 3, 3, 4)

	// The FMSketch keeps up to 10000 hashes, so it estimates the NDV of the
	// 32768 rows of tu and th. The primary keys on a and the composite key ab
	// of NOT NULL columns keep their values distinct, so they take the exact
	// row count.
	tk.MustExec(`create table tu (a int, b int not null, c int, primary key (a) nonclustered,
	unique key ab(a, b), key ic(c)) partition by hash(a) partitions 2`)
	tk.MustExec("create table th (a int primary key clustered, b int) partition by hash(a) partitions 2")
	tk.MustExec("insert into tu values (1, 1, 1)")
	for n := 1; n < 1<<15; n *= 2 {
		tk.MustExec(fmt.Sprintf("insert into tu select a + %d, b + %d, c + %d from tu", n, n, n))
	}
	tk.MustExec("insert into th select a, b from tu")
	// The key bc of tn repeats with a NULL column, and the stats of the
	// partial index ub of tp include the rows outside its condition. Their
	// NDVs are thus below the row count. A partitioned table cannot have a
	// partial index.
	tk.MustExec("create table tn (b int not null, c int, unique key bc(b, c)) partition by hash(b) partitions 2")
	tk.MustExec("insert into tn values (1, null), (1, null), (2, 1), (3, 1)")
	tk.MustExec("create table tp (b int, c int, unique key ub(b) where c > 0)")
	tk.MustExec("insert into tp values (1, 0), (1, 0), (2, 1)")
	// Two rows of tg move from p0 to p1, and only p1 is analyzed again. The
	// stale stats of p0 and the new stats of p1 then both hold the values 1
	// and 2 of c, which the global unique index uc keeps distinct. The
	// partition NDVs would count them twice, so the global NDV of c and uc
	// comes from the merged FMSketch, which counts them once.
	tk.MustExec("create table tg (a int, c int, unique key uc(c) global) partition by hash(a) partitions 2")
	tk.MustExec("insert into tg values (0, 1), (2, 2), (4, 3), (6, 4), (8, null), (10, null), (1, 5), (3, 6)")
	tk.MustExec("analyze table tg")
	tk.MustExec("update tg set a = a + 11 where a in (0, 2)")
	ndvs := func(tbl string) (ndvs []string) {
		for _, r := range tk.MustQuery("show stats_histograms where table_name = ?", tbl).Sort().Rows() {
			ndvs = append(ndvs, fmt.Sprintf("%v %v %v", r[2], r[3], r[6]))
		}
		return ndvs
	}
	tk.MustExec("analyze table tu")
	require.Equal(t, []string{
		"global PRIMARY 32768", "global a 32768", "global ab 32768", "global b 32236", "global c 32236", "global ic 32236",
		"p0 PRIMARY 16384", "p0 a 16384", "p0 ab 16384", "p0 b 16384", "p0 c 16384", "p0 ic 16384",
		"p1 PRIMARY 16384", "p1 a 16384", "p1 ab 16384", "p1 b 16128", "p1 c 16128", "p1 ic 16128",
	}, ndvs("tu"))
	tk.MustExec("analyze table th")
	require.Equal(t, []string{
		"global a 32768", "global b 32236",
		"p0 a 16384", "p0 b 16384",
		"p1 a 16384", "p1 b 16128",
	}, ndvs("th"))
	tk.MustExec("analyze table tn")
	require.Equal(t, []string{
		"global b 3", "global bc 3", "global c 1",
		"p0 b 1", "p0 bc 1", "p0 c 1",
		"p1 b 2", "p1 bc 2", "p1 c 1",
	}, ndvs("tn"))
	tk.MustExec("analyze table tp")
	require.Equal(t, []string{" b 2", " c 2", " ub 2"}, ndvs("tp"))
	tk.MustExec("analyze table tg partition p1")
	require.Equal(t, []string{
		"global a 8", "global c 6", "global uc 6",
		"p0 a 6", "p0 c 4", "p0 uc 4",
		"p1 a 4", "p1 c 4", "p1 uc 4",
	}, ndvs("tg"))
}

func TestGlobalStatsIndexNDV(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")

	checkNDV := func(tbl string, g int, ps ...int) { // g, p0, ..., p3
		tk.MustExec("analyze table " + tbl)
		rs := tk.MustQuery(fmt.Sprintf(`show stats_histograms where is_index=1 and table_name='%v'`, tbl)).Rows()
		require.Len(t, rs, 1+len(ps))                             // 1(global) + number of partitions
		require.Equal(t, fmt.Sprintf("%v", g), rs[0][6].(string)) // global
		for i, ndv := range ps {
			require.Equal(t, fmt.Sprintf("%v", ndv), rs[i+1][6].(string))
		}
	}

	// int
	tk.MustExec("drop table if exists tint")
	tk.MustExec(`CREATE TABLE tint ( a int, b int, key(b) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20))`)
	tk.MustExec("insert into tint values (1, 1), (1, 2), (1, 3)") // p0.b: [1, 2, 3], p1.b: []
	checkNDV("tint", 3, 3, 0)
	tk.MustExec("insert into tint values (11, 1), (11, 2), (11, 3)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3]
	checkNDV("tint", 3, 3, 3)
	tk.MustExec("insert into tint values (11, 4), (11, 5), (11, 6)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tint", 6, 3, 6)
	tk.MustExec("insert into tint values (1, 4), (1, 5), (1, 6), (1, 7), (1, 8)") // p0.b: [1, 2, 3, 4, 5, 6, 7, 8], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tint", 8, 8, 6)

	// double
	tk.MustExec("drop table if exists tdouble")
	tk.MustExec(`CREATE TABLE tdouble ( a int, b double, key(b) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20))`)
	tk.MustExec("insert into tdouble values (1, 1.1), (1, 2.2), (1, 3.3)") // p0.b: [1, 2, 3], p1.b: []
	checkNDV("tdouble", 3, 3, 0)
	tk.MustExec("insert into tdouble values (11, 1.1), (11, 2.2), (11, 3.3)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3]
	checkNDV("tdouble", 3, 3, 3)
	tk.MustExec("insert into tdouble values (11, 4.4), (11, 5.5), (11, 6.6)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdouble", 6, 3, 6)
	tk.MustExec("insert into tdouble values (1, 4.4), (1, 5.5), (1, 6.6), (1, 7.7), (1, 8.8)") // p0.b: [1, 2, 3, 4, 5, 6, 7, 8], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdouble", 8, 8, 6)

	// decimal
	tk.MustExec("drop table if exists tdecimal")
	tk.MustExec(`CREATE TABLE tdecimal ( a int, b decimal(30, 15), key(b) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20))`)
	tk.MustExec("insert into tdecimal values (1, 1.1), (1, 2.2), (1, 3.3)") // p0.b: [1, 2, 3], p1.b: []
	checkNDV("tdecimal", 3, 3, 0)
	tk.MustExec("insert into tdecimal values (11, 1.1), (11, 2.2), (11, 3.3)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3]
	checkNDV("tdecimal", 3, 3, 3)
	tk.MustExec("insert into tdecimal values (11, 4.4), (11, 5.5), (11, 6.6)") // p0.b: [1, 2, 3], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdecimal", 6, 3, 6)
	tk.MustExec("insert into tdecimal values (1, 4.4), (1, 5.5), (1, 6.6), (1, 7.7), (1, 8.8)") // p0.b: [1, 2, 3, 4, 5, 6, 7, 8], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdecimal", 8, 8, 6)

	// string
	tk.MustExec("drop table if exists tstring")
	tk.MustExec(`CREATE TABLE tstring ( a int, b varchar(30), key(b) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20))`)
	tk.MustExec("insert into tstring values (1, '111'), (1, '222'), (1, '333')") // p0.b: [1, 2, 3], p1.b: []
	checkNDV("tstring", 3, 3, 0)
	tk.MustExec("insert into tstring values (11, '111'), (11, '222'), (11, '333')") // p0.b: [1, 2, 3], p1.b: [1, 2, 3]
	checkNDV("tstring", 3, 3, 3)
	tk.MustExec("insert into tstring values (11, '444'), (11, '555'), (11, '666')") // p0.b: [1, 2, 3], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tstring", 6, 3, 6)
	tk.MustExec("insert into tstring values (1, '444'), (1, '555'), (1, '666'), (1, '777'), (1, '888')") // p0.b: [1, 2, 3, 4, 5, 6, 7, 8], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tstring", 8, 8, 6)

	// datetime
	tk.MustExec("drop table if exists tdatetime")
	tk.MustExec(`CREATE TABLE tdatetime ( a int, b datetime, key(b) )
	PARTITION BY RANGE (a) (
    PARTITION p0 VALUES LESS THAN (10),
    PARTITION p1 VALUES LESS THAN (20))`)
	tk.MustExec("insert into tdatetime values (1, '2001-01-01'), (1, '2002-01-01'), (1, '2003-01-01')") // p0.b: [1, 2, 3], p1.b: []
	checkNDV("tdatetime", 3, 3, 0)
	tk.MustExec("insert into tdatetime values (11, '2001-01-01'), (11, '2002-01-01'), (11, '2003-01-01')") // p0.b: [1, 2, 3], p1.b: [1, 2, 3]
	checkNDV("tdatetime", 3, 3, 3)
	tk.MustExec("insert into tdatetime values (11, '2004-01-01'), (11, '2005-01-01'), (11, '2006-01-01')") // p0.b: [1, 2, 3], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdatetime", 6, 3, 6)
	tk.MustExec("insert into tdatetime values (1, '2004-01-01'), (1, '2005-01-01'), (1, '2006-01-01'), (1, '2007-01-01'), (1, '2008-01-01')") // p0.b: [1, 2, 3, 4, 5, 6, 7, 8], p1.b: [1, 2, 3, 4, 5, 6]
	checkNDV("tdatetime", 8, 8, 6)
}

func TestGlobalStats(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", `return(true)`)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("set @@session.tidb_analyze_version = 2;")
	tk.MustExec(`create table t (a int, key(a)) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (20),
		partition p2 values less than (30)
	);`)
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic';")
	tk.MustExec("insert into t values (1), (5), (null), (11), (15), (21), (25);")
	tk.MustExec("analyze table t;")
	// On the table with global-stats, we use explain to query a multi-partition query.
	// And we should get the result that global-stats is used instead of pseudo-stats.
	tk.MustQuery("explain format = 'brief' select a from t where a > 5").Check(testkit.Rows(
		"IndexReader 4.00 root partition:all index:IndexRangeScan",
		"└─IndexRangeScan 4.00 cop[tikv] table:t, index:a(a) range:(5,+inf], keep order:false"))
	// On the table with global-stats, we use explain to query a single-partition query.
	// And we should get the result that global-stats is used instead of pseudo-stats.
	tk.MustQuery("explain format = 'brief' select * from t partition(p1) where a > 15;").Check(testkit.Rows(
		"IndexReader 2.00 root partition:p1 index:IndexRangeScan",
		"└─IndexRangeScan 2.00 cop[tikv] table:t, index:a(a) range:(15,+inf], keep order:false"))

	// Even if we have global-stats, we will not use it when the switch is set to `static`.
	tk.MustExec("set @@tidb_partition_prune_mode = 'static';")
	tk.MustQuery("explain format = 'brief' select a from t where a > 5").Check(testkit.Rows(
		"PartitionUnion 5.00 root  ",
		"├─IndexReader 1.00 root  index:IndexRangeScan",
		"│ └─IndexRangeScan 1.00 cop[tikv] table:t, partition:p0, index:a(a) range:(5,+inf], keep order:false",
		"├─IndexReader 2.00 root  index:IndexRangeScan",
		"│ └─IndexRangeScan 2.00 cop[tikv] table:t, partition:p1, index:a(a) range:(5,+inf], keep order:false",
		"└─IndexReader 2.00 root  index:IndexRangeScan",
		"  └─IndexRangeScan 2.00 cop[tikv] table:t, partition:p2, index:a(a) range:(5,+inf], keep order:false"))

	tk.MustExec("set @@tidb_partition_prune_mode = 'static';")
	tk.MustExec("drop table t;")
	tk.MustExec("create table t(a int, b int, key(a)) PARTITION BY HASH(a) PARTITIONS 2;")
	tk.MustExec("insert into t values(1,1),(3,3),(4,4),(2,2),(5,5);")
	// When we set the mode to `static`, using analyze will not report an error and will not generate global-stats.
	// In addition, when using explain to view the plan of the related query, it was found that `Union` was used.
	tk.MustExec("analyze table t;")
	result := tk.MustQuery("show stats_meta where table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "2", result.Rows()[0][5])
	require.Equal(t, "3", result.Rows()[1][5])
	tk.MustQuery("explain format = 'brief' select a from t where a > 3;").Check(testkit.Rows(
		"PartitionUnion 2.00 root  ",
		"├─IndexReader 1.00 root  index:IndexRangeScan",
		"│ └─IndexRangeScan 1.00 cop[tikv] table:t, partition:p0, index:a(a) range:(3,+inf], keep order:false",
		"└─IndexReader 1.00 root  index:IndexRangeScan",
		"  └─IndexRangeScan 1.00 cop[tikv] table:t, partition:p1, index:a(a) range:(3,+inf], keep order:false"))

	// When we turned on the switch, we found that pseudo-stats will be used in the plan instead of `Union`.
	// The pseudo estimate is based on the stats_meta counts flushed before analyze.
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic';")
	tk.MustQuery("explain format = 'brief' select a from t where a > 3;").Check(testkit.Rows(
		"IndexReader 1.67 root partition:all index:IndexRangeScan",
		"└─IndexRangeScan 1.67 cop[tikv] table:t, index:a(a) range:(3,+inf], keep order:false, stats:pseudo"))

	// Execute analyze again without error and can generate global-stats.
	// And when executing related queries, neither Union nor pseudo-stats are used.
	tk.MustExec("analyze table t;")
	result = tk.MustQuery("show stats_meta where table_name = 't'").Sort()
	require.Len(t, result.Rows(), 3)
	require.Equal(t, "5", result.Rows()[0][5])
	require.Equal(t, "2", result.Rows()[1][5])
	require.Equal(t, "3", result.Rows()[2][5])
	tk.MustQuery("explain format = 'brief' select a from t where a > 3;").Check(testkit.Rows(
		"IndexReader 2.00 root partition:all index:IndexRangeScan",
		"└─IndexRangeScan 2.00 cop[tikv] table:t, index:a(a) range:(3,+inf], keep order:false"))

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (a int, b int, c int)  PARTITION BY HASH(a) PARTITIONS 2;")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic';")
	tk.MustExec("create index idx_ab on t(a, b);")
	tk.MustExec("insert into t values (1, 1, 1), (5, 5, 5), (11, 11, 11), (15, 15, 15), (21, 21, 21), (25, 25, 25);")
	tk.MustExec("analyze table t;")
	// test the indexScan
	tk.MustQuery("explain format = 'brief' select b from t where a > 5 and b > 10;").Check(testkit.Rows(
		"IndexReader 2.67 root partition:all index:Projection",
		"└─Projection 2.67 cop[tikv]  test.t.b",
		"  └─Selection 2.67 cop[tikv]  gt(test.t.b, 10)",
		"    └─IndexRangeScan 4.00 cop[tikv] table:t, index:idx_ab(a, b) range:(5,+inf], keep order:false"))
	// test the indexLookUp
	tk.MustQuery("explain format = 'brief' select * from t use index(idx_ab) where a > 1;").Check(testkit.Rows(
		"IndexLookUp 5.00 root partition:all ",
		"├─IndexRangeScan(Build) 5.00 cop[tikv] table:t, index:idx_ab(a, b) range:(1,+inf], keep order:false",
		"└─TableRowIDScan(Probe) 5.00 cop[tikv] table:t keep order:false"))
	// test the tableScan
	tk.MustQuery("explain format = 'brief' select * from t;").Check(testkit.Rows(
		"TableReader 6.00 root partition:all data:TableFullScan",
		"└─TableFullScan 6.00 cop[tikv] table:t keep order:false"))
}

func TestMixedGlobalAndLocalIndexPartitionStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int, d varchar(20), index b(b), unique index b_s((b+1)) global, unique index d_s(d(3)) global) partition by hash(a) partitions 5")
	h := dom.StatsHandle()
	require.NoError(t, statstestutil.HandleNextDDLEventWithTxn(h))
	tk.MustExec("insert into t values (1,1,1,'abc'), (2,2,2,'abd'), (3,3,3,'axe'), (4,4,4,'axf'), (5,5,5,'azd')")
	tk.MustExec("analyze table t index b, b_s, d_s")

	// Inspect the cache published by ANALYZE before any subsequent refresh.
	h.Cache().WaitForAsyncUpdates()
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	info := tbl.Meta()
	for _, def := range info.GetPartitionInfo().Definitions {
		t.Run(def.Name.O, func(t *testing.T) {
			stats, ok := h.Cache().Get(def.ID)
			require.True(t, ok)
			require.False(t, stats.Pseudo)
			for _, col := range info.Columns {
				if col.Hidden {
					continue
				}
				hist := stats.GetCol(col.ID)
				require.NotNil(t, hist, col.Name.O)
				require.True(t, hist.IsFullLoad(), col.Name.O)
				require.Equal(t, int64(1), hist.NDV, col.Name.O)
				require.Zero(t, hist.NullCount, col.Name.O)
			}
			for _, idx := range info.Indices {
				hist := stats.GetIdx(idx.ID)
				if idx.Global {
					require.False(t, hist != nil && hist.IsStatsInitialized(), idx.Name.O)
					continue
				}
				require.NotNil(t, hist, idx.Name.O)
				require.True(t, hist.IsFullLoad(), idx.Name.O)
				require.Equal(t, int64(1), hist.NDV, idx.Name.O)
				require.Zero(t, hist.NullCount, idx.Name.O)
			}
		})
	}
}

func TestGlobalIndexStatistics(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	h := dom.StatsHandle()
	originLease := h.Lease()
	defer h.SetLeaseForTest(originLease)
	h.SetLeaseForTest(time.Millisecond)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")

	// analyze table t
	tk.MustExec("drop table if exists t")
	tk.MustExec("CREATE TABLE t ( a int, b int, c int default 0, key(a) )" +
		"PARTITION BY RANGE (a) (" +
		"PARTITION p0 VALUES LESS THAN (10)," +
		"PARTITION p1 VALUES LESS THAN (20)," +
		"PARTITION p2 VALUES LESS THAN (30)," +
		"PARTITION p3 VALUES LESS THAN (40))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t(a,b) values (1,1), (2,2), (3,3), (15,15), (25,25), (35,35)")
	tk.MustExec("ALTER TABLE t ADD UNIQUE INDEX idx(b) GLOBAL")
	<-h.DDL().DDLEventCh()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustQuery("SELECT b FROM t use index(idx) WHERE b < 16 ORDER BY b").
		Check(testkit.Rows("1", "2", "3", "15"))
	// 4 rows actually match (b in {1,2,3,15}). All 6 distinct b values
	// land in the global TopN, so the estimate comes from exact TopN
	// membership rather than histogram-bucket interpolation.
	tk.MustQuery("EXPLAIN format='brief' SELECT b FROM t use index(idx) WHERE b < 16 ORDER BY b").
		Check(testkit.Rows("IndexReader 4.00 root partition:all index:IndexRangeScan",
			"└─IndexRangeScan 4.00 cop[tikv] table:t, index:idx(b) range:[-inf,16), keep order:true"))
	// analyze table t index idx
	tk.MustExec("drop table if exists t")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("CREATE TABLE t ( a int, b int, c int default 0, primary key(b, a) clustered)" +
		"PARTITION BY RANGE (a) (" +
		"PARTITION p0 VALUES LESS THAN (10)," +
		"PARTITION p1 VALUES LESS THAN (20)," +
		"PARTITION p2 VALUES LESS THAN (30)," +
		"PARTITION p3 VALUES LESS THAN (40));")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t(a,b) values (1,1), (2,2), (3,3), (15,15), (25,25), (35,35)")
	tk.MustExec("ALTER TABLE t ADD UNIQUE INDEX idx(b) GLOBAL")
	<-h.DDL().DDLEventCh()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t index idx")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	rows := tk.MustQuery("EXPLAIN FORMAT='brief' SELECT b FROM t use index(idx) WHERE b < 16 ORDER BY b;").Rows()
	require.Equal(t, "4.00", rows[0][1]) // see comment above; exact via TopN.

	// analyze table t index
	tk.MustExec("drop table if exists t")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("CREATE TABLE t ( a int, b int, c int default 0, primary key(b, a) clustered )" +
		"PARTITION BY RANGE (a) (" +
		"PARTITION p0 VALUES LESS THAN (10)," +
		"PARTITION p1 VALUES LESS THAN (20)," +
		"PARTITION p2 VALUES LESS THAN (30)," +
		"PARTITION p3 VALUES LESS THAN (40));")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t(a,b) values (1,1), (2,2), (3,3), (15,15), (25,25), (35,35)")
	tk.MustExec("ALTER TABLE t ADD UNIQUE INDEX idx(b) GLOBAL")
	<-h.DDL().DDLEventCh()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t index")
	require.Nil(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustQuery("EXPLAIN format='brief' SELECT b FROM t use index(idx) WHERE b < 16 ORDER BY b;").
		Check(testkit.Rows("IndexReader 4.00 root partition:all index:IndexRangeScan",
			"└─IndexRangeScan 4.00 cop[tikv] table:t, index:idx(b) range:[-inf,16), keep order:true"))
}

func TestIssues24349(t *testing.T) {
	store := testkit.CreateMockStore(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	testKit.MustExec("set @@tidb_analyze_version=2")
	testIssues24349(t, testKit, store)
}

func TestGlobalStatsAndSQLBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	testGlobalStatsAndSQLBinding(tk)
}

func TestMergeGlobalStatsForCMSketch(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`
		create table t (a int) partition by range (a) (
			partition p0 values less than (10),
			partition p1 values less than (20)
		)`)
	tk.MustExec("set @@tidb_analyze_version=2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), (6), (6), (null), (11), (12), (13), (14), (15), (16), (17), (18), (19), (19)")
	tk.MustExec("analyze table t")
	tk.MustQuery("explain format = 'brief' select * from t where a = 1").Check(
		testkit.Rows("TableReader 1.00 root partition:p0 data:Selection",
			"└─Selection 1.00 cop[tikv]  eq(test.t.a, 1)",
			"  └─TableFullScan 18.00 cop[tikv] table:t keep order:false"))
}

func TestEmptyHists(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t (
	id int,
	fname varchar(30),
	lname varchar(30),
	signed date
)
partition by hash( month(signed) )
partitions 12;`)
	tk.MustExec(`delete from mysql.stats_histograms`)
	se := tk.Session().(sessionctx.Context)
	infoSchema := dom.InfoSchema()
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	dom.StatsHandle().AnalyzeHandle().MergePartitionStats2GlobalStatsByTableID(se, core.AnalyzeOptionDefault(), infoSchema, &types.GlobalStatsInfo{StatsVersion: 2}, tbl.Meta().ID)
}

func TestGlobalStatsMergeCombined(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Pin the session settings this test depends on: global stats /
	// partition_name='global' and the bucket layout below assume V2
	// analyze under dynamic prune mode. Defaults shift over time.
	tk.MustExec("set @@tidb_analyze_version = 2")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`create table t (
	a int primary key auto_increment,
	b int not null default 1,
	c int,
	d varchar(255) not null default '',
	e varchar(255),
	key idx_ab(a,b),
	key idx_be(b,e),
	unique key uidx_cd(c,d) global,
	key idx_d(d),
	unique key uidx_e(e) global,
	key idx_ec(e,c)
) partition by hash (a) partitions 7`)
	tk.MustExec(`insert into t (a) values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)`)
	// increase by 10 ^ 5 rows
	tk.MustExec(`insert into t (a) select null from t, t t2, t t3, t t4, t t5`)

	tk.MustExec(`analyze table t with 1 topn, 3 buckets`)
	// Force a full stats cache refresh from storage so all columns/indexes are loaded.
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))

	// idx_ab has NDV ~= row_count and the per-partition
	// TopN slot picks an arbitrary singleton each, leaving the global
	// merge with 7 unrelated count=1 candidates competing for the
	// 1-slot global TopN. analyze ran with an explicit `1 topn`, so the
	// merge does not prune those singletons (the singleton filter is
	// gated on numTopN == DefaultTopNValue, mirroring per-table
	// analyze's allowPruning); one arbitrary count=1 value survives for
	// idx_ab, matching an identical non-partitioned table.
	// The primary key a has no partition TopN, so its global TopN takes
	// a count=1 upper bound of the partition histograms.
	// Columns b and d (and indexes covering them) saturate at one
	// repeated value across all partitions, so their TopN entries
	// survive with counts == total row count.
	tk.MustQuery(`show stats_topn where table_name = 't' and partition_name = 'global'`).Sort().Check(testkit.Rows(""+
		"test t global a 0 33335 1",
		"test t global b 0 1 100010",
		"test t global d 0  100010",
		"test t global idx_ab 1 (1, 1) 1",
		"test t global idx_be 1 (1, NULL) 100010",
		"test t global idx_d 1  100010",
		"test t global idx_ec 1 (NULL, NULL) 100010",
		"test t global uidx_cd 1 (NULL, ) 100010",
		// uidx_e is not collected, due to #66236
	))
	tk.MustQuery(`show stats_topn where table_name = 't' and partition_name = 'p0'`).Sort().Check(testkit.Rows(""+
		"test t p0 b 0 1 14287",
		"test t p0 d 0  14287",
		"test t p0 idx_ab 1 (7, 1) 1",
		"test t p0 idx_be 1 (1, NULL) 14287",
		"test t p0 idx_d 1  14287",
		"test t p0 idx_ec 1 (NULL, NULL) 14287",
		"test t p0 uidx_cd 1 (NULL, ) 14287"))
	// The RTL merge's overlap scan greedily consumes partition refs
	// whose ranges straddle the cut point, so once the first global
	// bucket fires it pulls in nearly all of bucket-1 mass from all 7
	// partitions. The leftmost global bucket is then just the tail of
	// values below the smallest partition lower bound.
	// Value (1, 1) of idx_ab is now in the global TopN (see the TopN
	// check above), so it is excluded from the histogram: bucket-0
	// starts at lower bound (2, 1) and each bucket's cumulative count is
	// one lower than it would be if (1, 1) had stayed in the histogram.
	tk.MustQuery(`show stats_buckets where table_name = 't' and partition_name = 'global'`).Sort().Check(testkit.Rows(""+
		"test t global a 0 0 1 0 1 2 0",
		"test t global a 0 1 33346 0 2 33348 0",
		"test t global a 0 2 100009 1 33348 100010 0",
		"test t global idx_ab 1 0 7 0 (2, 1) (9, 1) 0",
		"test t global idx_ab 1 1 33353 0 (9, 1) (33355, 1) 0",
		"test t global idx_ab 1 2 100009 1 (33355, 1) (100010, 1) 0"))
	tk.MustQuery(`show stats_buckets where table_name = 't' and partition_name = 'p0'`).Sort().Check(testkit.Rows(""+
		"test t p0 a 0 0 4763 1 7 33341 0",
		"test t p0 a 0 1 9526 1 33348 66682 0",
		"test t p0 a 0 2 14287 1 66689 100009 0",
		"test t p0 idx_ab 1 0 4763 1 (14, 1) (33348, 1) 0",
		"test t p0 idx_ab 1 1 9526 1 (33355, 1) (66689, 1) 0",
		"test t p0 idx_ab 1 2 14286 1 (66696, 1) (100009, 1) 0"))
	// For p1..p6 the exact bucket bounds depend on auto_increment +
	// hash partitioning details that are not what this test is about.
	// Pin only the structure: each partition has the expected number
	// of column-a buckets. Bucket-shape correctness for the merge is
	// covered by the unit-level cases in pkg/statistics.
	for i := 1; i < 7; i++ {
		part := fmt.Sprintf("p%d", i)
		buckets := tk.MustQuery(fmt.Sprintf(
			`show stats_buckets where table_name = 't' and partition_name = '%s' and column_name = 'a'`, part)).
			Sort().Rows()
		require.Lenf(t, buckets, 3, "partition %s column a should have 3 buckets", part)
	}
}

func TestGlobalStatsSampledNDV(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ndv (a int, b int, primary key (a) nonclustered, key idx(b)) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))")
	tk.MustExec("insert into ndv values (1,1),(2,2),(11,1),(12,2)")
	tk.MustExec("analyze table ndv")
	table, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("ndv"))
	require.NoError(t, err)
	tbl := table.Meta()
	part0, part1 := tbl.Partition.Definitions[0].ID, tbl.Partition.Definitions[1].ID
	colA, colB, idx, pk := tbl.Columns[0].ID, tbl.Columns[1].ID, tbl.FindIndexByName("idx").ID, tbl.FindIndexByName("primary").ID
	tk.MustExec("update mysql.stats_meta set count=10 where table_id in (?,?)", part0, part1)
	// sampledSketch returns a saved sketch of 10 rows, of which selected were
	// sampled for NDV and 3 are NULL, with the given singleton hashes.
	sampledSketch := func(selected int64, hashes ...uint64) []byte {
		wire, err := (&tipb.RowSampleCollector{Count: 10, NdvSampleCount: &selected,
			NullCounts: []int64{3}, FmSketch: []*tipb.FMSketch{{Hashset: hashes}}}).Marshal()
		require.NoError(t, err)
		return append([]byte{0, 1}, wire...)
	}
	// fullSketch returns a saved full-input sketch with the given hashes.
	fullSketch := func(mask uint64, hashes ...uint64) []byte {
		wire, err := (&tipb.FMSketch{Mask: mask, Hashset: hashes}).Marshal()
		require.NoError(t, err)
		return wire
	}
	data := sampledSketch(3, 1, 2)
	// setSketches saves the sketches of the two partitions. Each subtest calls it, so
	// that no subtest depends on the sketches of the subtest before it.
	setSketches := func(p0, p1 []byte) {
		tk.MustExec("update mysql.stats_fm_sketch set value=? where table_id=?", p0, part0)
		tk.MustExec("update mysql.stats_fm_sketch set value=? where table_id=?", p1, part1)
	}
	// emptyTopNAndHist leaves column b with no buckets and no TopN, as for a mostly
	// NULL column whose samples had only NULLs.
	emptyTopNAndHist := func() {
		tk.MustExec("delete from mysql.stats_buckets where table_id in (?,?) and is_index=0 and hist_id=?", part0, part1, colB)
		tk.MustExec("delete from mysql.stats_top_n where table_id in (?,?) and is_index=0 and hist_id=?", part0, part1, colB)
		tk.MustExec("update mysql.stats_histograms set null_count=10 where table_id in (?,?) and is_index=0 and hist_id=?", part0, part1, colB)
	}
	h := dom.StatsHandle()
	opts := map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumBuckets: 10, ast.AnalyzeOptNumTopN: 0}
	mergedNDV := func(t *testing.T, isIndex bool, id int64) int64 {
		merged, err := globalstats.MergePartitionStats2GlobalStats(tk.Session(), h.Pool(), h.Tables(), opts, dom.InfoSchema(), tbl, isIndex, []int64{id})
		require.NoError(t, err)
		return merged.Hg[0].NDV
	}
	// checkNDV checks the global NDV of column b.
	checkNDV := func(t *testing.T, want int64) {
		require.Equal(t, want, mergedNDV(t, false, colB))
	}

	t.Run("a value in two partitions counts once", func(t *testing.T) {
		// The two partitions sampled the same values 1 and 2, for the column and the index.
		setSketches(data, data)
		checkNDV(t, 2)
		require.Equal(t, int64(2), mergedNDV(t, true, idx))
	})
	t.Run("each partition uses its own scale", func(t *testing.T) {
		// p1 sampled 2 of its 10 rows, so its singleton 2 counts sqrt(10/2). Value 1 is
		// in the two partitions and counts once.
		setSketches(sampledSketch(3, 1), sampledSketch(2, 1, 2))
		checkNDV(t, int64(math.Round(1+math.Sqrt(5))))
	})
	t.Run("full-input values are not scaled", func(t *testing.T) {
		// The value 1 of full-input p0 counts once, and the singleton 2 of p1 keeps its
		// scale, so the NDV is the same as with two sampled partitions.
		setSketches(fullSketch(0, 1), sampledSketch(2, 1, 2))
		checkNDV(t, int64(math.Round(1+math.Sqrt(5))))
	})
	t.Run("a partition without a sketch is ignored", func(t *testing.T) {
		// A full-input merge does the same. Values 1 and 2 are then singletons of p0
		// only, and each counts sqrt(10/3).
		setSketches(data, data)
		tk.MustExec("delete from mysql.stats_fm_sketch where table_id=? and is_index=0 and hist_id=?", part1, colB)
		t.Cleanup(func() {
			tk.MustExec("insert into mysql.stats_fm_sketch values (?, 0, ?, ?)", part1, colB, data)
		})
		checkNDV(t, int64(math.Round(2*math.Sqrt(10./3))))
	})
	t.Run("unique columns and indexes keep the exact NDV", func(t *testing.T) {
		// The primary key keeps column a unique. Its column and index NDV must
		// count all four rows seen by ANALYZE, not the two sampled hashes.
		setSketches(data, data)
		require.Equal(t, int64(4), mergedNDV(t, false, colA))
		require.Equal(t, int64(4), mergedNDV(t, true, pk))
	})
	t.Run("deletes after ANALYZE keep the limit", func(t *testing.T) {
		// Deletes can bring the row count down to the NULL count of the last ANALYZE, here
		// 8 and 8, so a limit of count minus NULL count would be 0. The limit uses the 2
		// non-NULL rows that each TopN and histogram holds, and the NDV stays 3.
		setSketches(sampledSketch(3, 1), sampledSketch(2, 1, 2))
		tk.MustExec("update mysql.stats_histograms set null_count=8 where table_id in (?,?) and is_index=0 and hist_id=?", part0, part1, colB)
		tk.MustExec("update mysql.stats_meta set count=8 where table_id in (?,?)", part0, part1)
		t.Cleanup(func() {
			tk.MustExec("update mysql.stats_histograms set null_count=0 where table_id in (?,?) and is_index=0 and hist_id=?", part0, part1, colB)
			tk.MustExec("update mysql.stats_meta set count=10 where table_id in (?,?)", part0, part1)
		})
		checkNDV(t, int64(math.Round(1+math.Sqrt(5))))
	})
	t.Run("ANALYZE of one partition merges with a locked one", func(t *testing.T) {
		// ANALYZE of p0 saves a full-input sketch, and the locked p1 keeps its sampled one.
		// The global merge accepts this mix, so the statement finishes with no warning.
		setSketches(data, data)
		tk.MustExec("lock stats ndv partition p1")
		t.Cleanup(func() {
			tk.MustExec("unlock stats ndv partition p1")
			// ANALYZE saved the real row count of p0.
			tk.MustExec("update mysql.stats_meta set count=10 where table_id=?", part0)
		})
		tk.MustExec("analyze table ndv partition p0")
		tk.MustQuery("show warnings").CheckNotContain("merge global stats failed")
		tk.MustQuery("select state from mysql.analyze_jobs where table_name='ndv' and job_info like '%merge global stats%' order by id desc limit 1").Check(testkit.Rows("finished"))
	})

	// The subtests below call emptyTopNAndHist, which the subtests above cannot undo,
	// so they must stay last.
	t.Run("sketches limit the NDV of a mostly NULL column", func(t *testing.T) {
		// The TopN and histogram give a limit of 0. Each sketch adds its 7 non-NULL rows.
		emptyTopNAndHist()
		setSketches(data, data)
		checkNDV(t, 2)
	})
	t.Run("a full-input sketch adds its NDV to the limit", func(t *testing.T) {
		// A full-input sketch has no row counts, so p0 adds its NDV of 10. With the 7
		// rows of p1, the limit is 17, and the values 1 to 10 all count.
		emptyTopNAndHist()
		setSketches(fullSketch(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10), data)
		checkNDV(t, 10)
	})
	t.Run("a full-input sketch that dropped hashes", func(t *testing.T) {
		// p0 dropped half of its hashes (mask 1), so it adds its estimated NDV, 2 * 5 = 10.
		// The merge must also drop hash 1 of p1, because that mask rejects it.
		emptyTopNAndHist()
		setSketches(fullSketch(1, 2, 4, 6, 8, 10), data)
		checkNDV(t, 10)
	})
	t.Run("each partition has its own source for the limit", func(t *testing.T) {
		// p0 adds the 2 rows of its new TopN and histogram, and p1, which still has none,
		// adds the 7 rows of its sketch. The limit of 9 cuts the estimate of 10.
		emptyTopNAndHist()
		tk.MustExec("analyze table ndv partition p0")
		tk.MustExec("update mysql.stats_meta set count=10 where table_id=?", part0)
		setSketches(fullSketch(0, 1, 2), sampledSketch(7, 3, 4, 5, 6, 7, 8, 9))
		checkNDV(t, 9)
	})
}

func TestGlobalStatsBatchChunkingAndMissingPartitionStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("create table t_batch (a int, b int, c varchar(32), key idx_b(b)) partition by hash(a) partitions 10")
	for i := range 80 {
		tk.MustExec("insert into t_batch values (?, ?, ?)", i, i%7, fmt.Sprintf("v%02d", i%11))
	}

	// Compare multi-chunk (limit=3 across 10 partitions) vs single-chunk (limit=256).
	tk.MustExec("set @@tidb_analyze_version = 2")
	restore := storage.SetStatsBatchPartitionLimitForTest(256)
	tk.MustExec("analyze table t_batch all columns with 2 topn, 4 buckets")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	metaSingle := tk.MustQuery("show stats_meta where table_name='t_batch' and partition_name='global'").Rows()
	histSingle := tk.MustQuery("show stats_histograms where table_name='t_batch' and partition_name='global'").Sort().Rows()
	topNSingle := tk.MustQuery("show stats_topn where table_name='t_batch' and partition_name='global'").Sort().Rows()
	bucketsSingle := tk.MustQuery("show stats_buckets where table_name='t_batch' and partition_name='global'").Sort().Rows()
	restore()

	restoreChunked := storage.SetStatsBatchPartitionLimitForTest(3)
	defer restoreChunked()
	tk.MustExec("analyze table t_batch all columns with 2 topn, 4 buckets")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))
	metaChunked := tk.MustQuery("show stats_meta where table_name='t_batch' and partition_name='global'").Rows()
	histChunked := tk.MustQuery("show stats_histograms where table_name='t_batch' and partition_name='global'").Sort().Rows()
	topNChunked := tk.MustQuery("show stats_topn where table_name='t_batch' and partition_name='global'").Sort().Rows()
	bucketsChunked := tk.MustQuery("show stats_buckets where table_name='t_batch' and partition_name='global'").Sort().Rows()

	require.Len(t, metaChunked, len(metaSingle))
	require.Equal(t, metaSingle[0][5], metaChunked[0][5]) // row_count
	require.Len(t, histChunked, len(histSingle))
	for i := range histSingle {
		// Compare column/index name, is_index, distinct_count, null_count, avg_col_size.
		require.Equal(t, histSingle[i][3], histChunked[i][3])
		require.Equal(t, histSingle[i][4], histChunked[i][4])
		require.Equal(t, histSingle[i][6], histChunked[i][6])
		require.Equal(t, histSingle[i][7], histChunked[i][7])
		require.Equal(t, histSingle[i][8], histChunked[i][8])
	}
	require.Equal(t, topNSingle, topNChunked)
	require.Equal(t, bucketsSingle, bucketsChunked)

	// Verify tidb_skip_missing_partition_stats ON vs OFF across multi-chunk batches
	// for both a missing column histogram (p4) and a missing entire partition (p7).
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_batch"))
	require.NoError(t, err)
	part4 := tbl.Meta().Partition.Definitions[4].ID
	part7 := tbl.Meta().Partition.Definitions[7].ID
	colB := tbl.Meta().Columns[1].ID
	tk.MustExec("delete from mysql.stats_histograms where table_id = ? and is_index = 0 and hist_id = ?", part4, colB)
	tk.MustExec("delete from mysql.stats_histograms where table_id = ? and is_index = 0", part7)

	opts := map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumBuckets: 4, ast.AnalyzeOptNumTopN: 2}
	tk.MustExec("set @@tidb_skip_missing_partition_stats = 0")
	_, err = globalstats.MergePartitionStats2GlobalStats(tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(), opts, dom.InfoSchema(), tbl.Meta(), false, []int64{colB})
	require.ErrorContains(t, err, "partition `p4` column `b`")
	tk.MustExec("analyze table t_batch partition p0")
	tk.MustQuery("show warnings").CheckContain("missing")

	tk.MustExec("set @@tidb_skip_missing_partition_stats = 1")
	merged, err := globalstats.MergePartitionStats2GlobalStats(tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(), opts, dom.InfoSchema(), tbl.Meta(), false, []int64{colB})
	require.NoError(t, err)
	require.Equal(t, []string{"partition `p4` column `b`", "partition `p7`"}, merged.MissingPartitionStats)
	require.NotNil(t, merged.Hg[0])
	tk.MustExec("analyze table t_batch partition p0")
	tk.MustQuery("show warnings").CheckNotContain("merge global stats failed")

	// Also verify index-level missing partition stats (isIndex=true) and SQLKiller cancellation.
	idxB := tbl.Meta().Indices[0].ID
	tk.MustExec("create index idx_a on t_batch(a)")
	tk.MustExec("analyze table t_batch index idx_a")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_batch"))
	require.NoError(t, err)
	tk.MustExec("delete from mysql.stats_histograms where table_id = ? and is_index = 1 and hist_id = ?", part4, idxB)
	tk.MustExec("delete from mysql.stats_histograms where table_id = ? and is_index = 1", part7)

	tk.MustExec("set @@tidb_skip_missing_partition_stats = 0")
	_, err = globalstats.MergePartitionStats2GlobalStats(tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(), opts, dom.InfoSchema(), tbl.Meta(), true, []int64{idxB})
	require.ErrorContains(t, err, "partition `p4` index `idx_b`")

	tk.MustExec("set @@tidb_skip_missing_partition_stats = 1")
	mergedIdx, err := globalstats.MergePartitionStats2GlobalStats(tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(), opts, dom.InfoSchema(), tbl.Meta(), true, []int64{idxB})
	require.NoError(t, err)
	require.Equal(t, []string{"partition `p4` index `idx_b`", "partition `p7`"}, mergedIdx.MissingPartitionStats)
	require.NotNil(t, mergedIdx.Hg[0])

	tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
	t.Cleanup(func() {
		tk.Session().GetSessionVars().SQLKiller.Reset()
	})
	_, err = globalstats.MergePartitionStats2GlobalStats(tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(), opts, dom.InfoSchema(), tbl.Meta(), true, []int64{idxB})
	require.ErrorContains(t, err, "Query execution was interrupted")
	tk.Session().GetSessionVars().SQLKiller.Reset()
}

func TestGlobalStatsMergeSnapshotIsolation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	writerTK := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	writerTK.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("set @@tidb_analyze_version = 2")
	tk.MustExec("create table t_snap_merge (a int, b int) partition by range (a) (" +
		"partition p0 values less than (100), " +
		"partition p1 values less than (200), " +
		"partition p2 values less than (300))")
	for range 10 {
		tk.MustExec("insert into t_snap_merge values (1, 1)")
	}
	tk.MustExec("insert into t_snap_merge values (2, 2), (3, 3), (4, 99)")
	tk.MustExec("insert into t_snap_merge values (101, 50), (102, 51), (201, 60)")
	tk.MustExec("analyze table t_snap_merge all columns with 1 topn, 2 buckets")

	restoreLimit := storage.SetStatsBatchPartitionLimitForTest(1)
	defer restoreLimit()

	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_snap_merge"))
	require.NoError(t, err)
	colB := tbl.Meta().Columns[1].ID
	opts := map[ast.AnalyzeOptionType]uint64{ast.AnalyzeOptNumBuckets: 2, ast.AnalyzeOptNumTopN: 1}

	baseline, err := globalstats.MergePartitionStats2GlobalStats(
		tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(),
		opts, dom.InfoSchema(), tbl.Meta(), false, []int64{colB})
	require.NoError(t, err)

	entered := make(chan struct{})
	resume := make(chan struct{}, 1)
	blocked := make(chan struct{}, 1)
	t.Cleanup(func() {
		select {
		case resume <- struct{}{}:
		default:
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/statistics/handle/storage/beforeTopNBatchFromStorage",
		func(histID int64, isIndex bool, snapshot uint64) {
			if histID != colB || isIndex {
				return
			}
			require.NotZero(t, snapshot)
			select {
			case blocked <- struct{}{}:
				close(entered)
				<-resume
			default:
			}
		})

	type mergeRes struct {
		stats *globalstats.GlobalStats
		err   error
	}
	resCh := make(chan mergeRes, 1)
	go func() {
		gs, mergeErr := globalstats.MergePartitionStats2GlobalStats(
			tk.Session(), dom.StatsHandle().Pool(), dom.StatsHandle().Tables(),
			opts, dom.InfoSchema(), tbl.Meta(), false, []int64{colB})
		resCh <- mergeRes{stats: gs, err: mergeErr}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("globalStatsMerger did not reach TopNBatchFromStorage")
	}

	// Modify p0 and re-analyze while globalStatsMerger is paused between LoadHistogramsBatch and TopNBatchFromStorage.
	writerTK.MustExec("delete from t_snap_merge where a = 1")
	for range 20 {
		writerTK.MustExec("insert into t_snap_merge values (5, 99)")
	}
	writerTK.MustExec("analyze table t_snap_merge partition p0 all columns with 1 topn, 2 buckets")

	resume <- struct{}{}
	got := <-resCh
	require.NoError(t, got.err)
	// Because LoadHistogramsBatch and TopNBatchFromStorage share one MVCC snapshot,
	// value 99 is NOT double-counted (20+1=21) and value 1 is preserved identically to baseline.
	require.True(t, baseline.TopN[0].Equal(got.stats.TopN[0]))
	require.Equal(t, baseline.Hg[0].TotalRowCount(), got.stats.Hg[0].TotalRowCount())
}

// Copyright 2017 PingCAP, Inc.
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

package handletest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/handle"
	"github.com/pingcap/tidb/pkg/statistics/handle/cache"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	"github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/analyzehelper"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestEmptyTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t (c1 int, c2 int, key cc1(c1), key cc2(c2))")
	testKit.MustExec("analyze table t")
	do := dom
	is := do.InfoSchema()
	_, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
}

func TestColumnIDs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t (c1 int, c2 int)")
	testKit.MustExec("insert into t values(1, 2)")
	testKit.MustExec("analyze table t all columns")
	do := dom
	is := do.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	statsTbl := do.StatsHandle().GetPhysicalTableStats(tableInfo.ID, tableInfo)
	sctx := mock.NewContext()
	ran := &ranger.Range{
		LowVal:      []types.Datum{types.MinNotNullDatum()},
		HighVal:     []types.Datum{types.NewIntDatum(2)},
		LowExclude:  false,
		HighExclude: true,
		Collators:   collate.GetBinaryCollatorSlice(1),
	}
	var countEst statistics.RowEstimate
	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, tableInfo.Columns[0].ID, []*ranger.Range{ran}, false)
	count := countEst.Est
	require.NoError(t, err)
	require.Equal(t, float64(1), count)

	// Drop a column and the offset changed,
	testKit.MustExec("alter table t drop column c1")
	is = do.InfoSchema()
	do.StatsHandle().ClearForTest()
	err = do.StatsHandle().Cache().Update(context.Background(), is)
	require.NoError(t, err)
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo = tbl.Meta()
	statsTbl = do.StatsHandle().GetPhysicalTableStats(tableInfo.ID, tableInfo)
	// At that time, we should get c2's stats instead of c1's.
	countEst, err = cardinality.GetRowCountByColumnRanges(sctx, &statsTbl.HistColl, tableInfo.Columns[0].ID, []*ranger.Range{ran}, false)
	count = countEst.Est
	require.NoError(t, err)
	require.Equal(t, 1.0, count)
}

func TestDurationToTS(t *testing.T) {
	tests := []time.Duration{time.Millisecond, time.Second, time.Minute, time.Hour}
	for _, test := range tests {
		ts := util.DurationToTS(test)
		require.Equal(t, int64(test), oracle.ExtractPhysical(ts)*int64(time.Millisecond))
	}
}

func TestVersion(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t1 (c1 int, c2 int)")
	testKit.MustExec("analyze table t1 all columns")
	do := dom
	is := do.InfoSchema()
	tbl1, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tableInfo1 := tbl1.Meta()
	h, err := handle.NewHandle(
		context.Background(),
		time.Millisecond,
		do.AdvancedSysSessionPool(),
		do.SysProcTracker(),
		do.DDLNotifier(),
		do.NextConnID,
		do.ReleaseConnID,
		nil,
	)
	defer func() {
		h.Close()
	}()
	require.NoError(t, err)
	unit := oracle.ComposeTS(1, 0)
	testKit.MustExec("update mysql.stats_meta set version = ? where table_id = ?", 2*unit, tableInfo1.ID)

	require.NoError(t, h.Cache().Update(context.Background(), is))
	require.Equal(t, 2*unit, h.Cache().MaxTableStatsVersion())
	statsTbl1 := h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.False(t, statsTbl1.Pseudo)

	testKit.MustExec("create table t2 (c1 int, c2 int)")
	testKit.MustExec("analyze table t2 all columns")
	is = do.InfoSchema()
	tbl2, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tableInfo2 := tbl2.Meta()
	// A smaller version write, and we can still read it.
	testKit.MustExec("update mysql.stats_meta set version = ? where table_id = ?", unit, tableInfo2.ID)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	require.Equal(t, 2*unit, h.Cache().MaxTableStatsVersion())
	statsTbl2 := h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)

	testKit.MustExec("insert t1 values(1,2)")
	testKit.MustExec("analyze table t1")
	offset := 3 * unit
	testKit.MustExec("update mysql.stats_meta set version = ? where table_id = ?", offset+4, tableInfo1.ID)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	require.Equal(t, offset+uint64(4), h.Cache().MaxTableStatsVersion())
	statsTbl1 = h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.Equal(t, int64(1), statsTbl1.RealtimeCount)

	testKit.MustExec("insert t2 values(1,2)")
	testKit.MustExec("analyze table t2")
	// A smaller version write, and we can still read it.
	testKit.MustExec("update mysql.stats_meta set version = ? where table_id = ?", offset+3, tableInfo2.ID)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	require.Equal(t, offset+uint64(4), h.Cache().MaxTableStatsVersion())
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.Equal(t, int64(1), statsTbl2.RealtimeCount)

	testKit.MustExec("insert t2 values(1,2)")
	testKit.MustExec("analyze table t2")
	// A smaller version write, and we cannot read it. Because at this time, lastThree Version is 4.
	testKit.MustExec("update mysql.stats_meta set version = 1 where table_id = ?", tableInfo2.ID)
	require.NoError(t, h.Cache().Update(context.Background(), is))
	require.Equal(t, offset+uint64(4), h.Cache().MaxTableStatsVersion())
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.Equal(t, int64(1), statsTbl2.RealtimeCount)

	// We add an index and analyze it, but DDL doesn't load.
	testKit.MustExec("alter table t2 add column c3 int")
	testKit.MustExec("analyze table t2 all columns")
	// load it with old schema.
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Nil(t, statsTbl2.GetCol(int64(3)))
	// Next time DDL updated.
	is = do.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Nil(t, statsTbl2.GetCol(int64(3)))
	tbl2, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tableInfo2 = tbl2.Meta()
	statsTbl2, err = h.Cache().TableStatsFromStorage(tableInfo2, tableInfo2.ID, true, 0)
	require.NoError(t, err)
	require.NotNil(t, statsTbl2.GetCol(int64(3)))
}

func TestLoadHist(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t (c1 varchar(12), c2 char(12))")
	do := dom
	h := do.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	rowCount := 10
	for range rowCount {
		testKit.MustExec("insert into t values('a','ddd')")
	}
	testKit.MustExec("analyze table t")
	is := do.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	oldStatsTbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	for range rowCount {
		testKit.MustExec("insert into t values('bb','sdfga')")
	}
	testKit.MustExec("flush stats_delta *.*")
	err = h.Cache().Update(context.Background(), do.InfoSchema())
	require.NoError(t, err)
	newStatsTbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	// The stats table is updated.
	require.False(t, oldStatsTbl == newStatsTbl)
	// TotColSize of histograms is not changed.
	oldStatsTbl.ForEachColumnImmutable(func(id int64, hist *statistics.Column) bool {
		require.Equal(t, hist.TotColSize, newStatsTbl.GetCol(id).TotColSize)
		return false
	})
	// Add column c3, we only update c3.
	testKit.MustExec("alter table t add column c3 int")
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	is = do.InfoSchema()
	tbl, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo = tbl.Meta()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	newStatsTbl2 := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, newStatsTbl2 == newStatsTbl)
	// The histograms is not updated.
	newStatsTbl.ForEachColumnImmutable(func(id int64, hist *statistics.Column) bool {
		require.Equal(t, hist.LastUpdateVersion, newStatsTbl2.GetCol(id).LastUpdateVersion)
		return false
	})
	require.Greater(t, newStatsTbl2.GetCol(3).LastUpdateVersion, newStatsTbl2.GetCol(1).LastUpdateVersion)
}

func TestCorrelation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t(c1 int primary key, c2 int)")
	testKit.MustExec("set @@session.tidb_analyze_version=2")
	testKit.MustExec("select * from t where c1 > 10 and c2 > 10")
	testKit.MustExec("insert into t values(1,1),(3,12),(4,20),(2,7),(5,21)")
	testKit.MustExec("analyze table t")
	result := testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "1", result.Rows()[1][9])
	testKit.MustExec("insert into t values(8,18)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "0.8285714285714286", result.Rows()[1][9])

	testKit.MustExec("truncate table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 0)
	testKit.MustExec("insert into t values(1,21),(3,12),(4,7),(2,20),(5,1)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "-1", result.Rows()[1][9])
	testKit.MustExec("insert into t values(8,4)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "-0.9428571428571428", result.Rows()[1][9])

	testKit.MustExec("truncate table t")
	testKit.MustExec("insert into t values (1,1),(2,1),(3,1),(4,1),(5,1),(6,1),(7,1),(8,1),(9,1),(10,1),(11,1),(12,1),(13,1),(14,1),(15,1),(16,1),(17,1),(18,1),(19,1),(20,2),(21,2),(22,2),(23,2),(24,2),(25,2)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "1", result.Rows()[1][9])

	testKit.MustExec("drop table t")
	testKit.MustExec("create table t(c1 int, c2 int)")
	testKit.MustExec("insert into t values(1,1),(2,7),(3,12),(4,20),(5,21),(8,18)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "0.8285714285714286", result.Rows()[1][9])

	testKit.MustExec("truncate table t")
	testKit.MustExec("insert into t values(1,1),(2,7),(3,12),(8,18),(4,20),(5,21)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't'").Sort()
	require.Len(t, result.Rows(), 2)
	require.Equal(t, "0.8285714285714286", result.Rows()[0][9])
	require.Equal(t, "1", result.Rows()[1][9])

	testKit.MustExec("drop table t")
	testKit.MustExec("create table t(c1 int primary key, c2 int, c3 int, key idx_c2(c2))")
	testKit.MustExec("insert into t values(1,1,1),(2,2,2),(3,3,3)")
	testKit.MustExec("analyze table t")
	result = testKit.MustQuery("show stats_histograms where Table_name = 't' and Is_index = 0").Sort()
	require.Len(t, result.Rows(), 3)
	require.Equal(t, "1", result.Rows()[0][9])
	require.Equal(t, "1", result.Rows()[1][9])
	require.Equal(t, "1", result.Rows()[2][9])
	result = testKit.MustQuery("show stats_histograms where Table_name = 't' and Is_index = 1").Sort()
	require.Len(t, result.Rows(), 1)
	require.Equal(t, "0", result.Rows()[0][9])
}

func TestMergeGlobalTopN(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("set @@session.tidb_analyze_version=2;")
	tk.MustExec("set @@session.tidb_partition_prune_mode='dynamic';")
	tk.MustExec(`create table t (a int, b int, key(b)) partition by range (a) (
		partition p0 values less than (10),
		partition p1 values less than (20)
	);`)
	tk.MustExec("insert into t values(1, 1), (1, 1), (1, 1), (1, 1), (2, 2), (2, 2), (3, 3), (3, 3), (3, 3), " +
		"(11, 11), (11, 11), (11, 11), (12, 12), (12, 12), (12, 12), (13, 3), (13, 3);")
	tk.MustExec("analyze table t with 2 topn;")
	// The top2 values in partition p0 are 1(count = 4) and 3(count = 3).
	tk.MustQuery("show stats_topn where table_name = 't' and column_name = 'b' and partition_name = 'p0';").Check(testkit.Rows(
		("test t p0 b 0 1 4"),
		("test t p0 b 0 3 3"),
		("test t p0 b 1 1 4"),
		("test t p0 b 1 3 3")))
	// The top2 values in partition p1 are 11(count = 3) and 12(count = 3).
	tk.MustQuery("show stats_topn where table_name = 't' and column_name = 'b' and partition_name = 'p1';").Check(testkit.Rows(
		("test t p1 b 0 11 3"),
		("test t p1 b 0 12 3"),
		("test t p1 b 1 11 3"),
		("test t p1 b 1 12 3")))
	// The top2 values in global are 1(count = 4) and 3(count = 5).
	// Notice: The value 3 does not appear in the topN structure of partition one.
	// But we can still use the histogram to calculate its accurate value.
	tk.MustQuery("show stats_topn where table_name = 't' and column_name = 'b' and partition_name = 'global';").Check(testkit.Rows(
		("test t global b 0 1 4"),
		("test t global b 0 3 5"),
		("test t global b 1 1 4"),
		("test t global b 1 3 5")))
}

func TestStaticPartitionPruneMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Static) + "'")
	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, key(a)) partition by range(a)
					(partition p0 values less than (10),
					partition p1 values less than (22))`)
	tk.MustExec(`insert into t values (1), (2), (3), (10), (11)`)
	tk.MustExec(`analyze table t`)
	tk.MustNoGlobalStats("t")
	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Dynamic) + "'")
	tk.MustNoGlobalStats("t")

	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Static) + "'")
	tk.MustExec(`insert into t values (4), (5), (6)`)
	tk.MustExec(`analyze table t partition p0`)
	tk.MustNoGlobalStats("t")
	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Dynamic) + "'")
	tk.MustNoGlobalStats("t")
	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Static) + "'")
}

func TestMergeIdxHist(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Dynamic) + "'")
	defer tk.MustExec("set @@tidb_partition_prune_mode='" + string(variable.Static) + "'")
	tk.MustExec("use test")
	tk.MustExec(`
		create table t (a int, key(a))
		partition by range (a) (
			partition p0 values less than (10),
			partition p1 values less than (20))`)
	tk.MustExec("set @@tidb_analyze_version=2")
	defer tk.MustExec("set @@tidb_analyze_version=default")
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), (6), (6), (null), (11), (12), (13), (14), (15), (16), (17), (18), (19), (19)")

	tk.MustExec("analyze table t with 2 topn, 2 buckets")
	rows := tk.MustQuery("show stats_buckets where partition_name like 'global'")
	require.Len(t, rows.Rows(), 4)
}

func TestPartitionPruneModeSessionVariable(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", `return(true)`)

	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("set @@tidb_partition_prune_mode = '" + string(variable.Dynamic) + "'")
	tk1.MustExec(`set @@tidb_analyze_version=2`)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("set @@tidb_partition_prune_mode = '" + string(variable.Static) + "'")
	tk2.MustExec(`set @@tidb_analyze_version=2`)

	tk1.MustExec(`create table t (a int, key(a)) partition by range(a)
					(partition p0 values less than (10),
					partition p1 values less than (22))`)

	tk1.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"IndexReader 10000.00 root partition:all index:IndexFullScan",
		"└─IndexFullScan 10000.00 cop[tikv] table:t, index:a(a) keep order:false, stats:pseudo",
	))
	tk2.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"PartitionUnion 20000.00 root  ",
		"├─IndexReader 10000.00 root  index:IndexFullScan",
		"│ └─IndexFullScan 10000.00 cop[tikv] table:t, partition:p0, index:a(a) keep order:false, stats:pseudo",
		"└─IndexReader 10000.00 root  index:IndexFullScan",
		"  └─IndexFullScan 10000.00 cop[tikv] table:t, partition:p1, index:a(a) keep order:false, stats:pseudo",
	))

	tk1.MustExec(`insert into t values (1), (2), (3), (10), (11)`)
	tk1.MustExec(`analyze table t with 1 topn, 2 buckets`)
	tk1.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"IndexReader 5.00 root partition:all index:IndexFullScan",
		"└─IndexFullScan 5.00 cop[tikv] table:t, index:a(a) keep order:false",
	))
	tk2.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"PartitionUnion 5.00 root  ",
		"├─IndexReader 3.00 root  index:IndexFullScan",
		"│ └─IndexFullScan 3.00 cop[tikv] table:t, partition:p0, index:a(a) keep order:false",
		"└─IndexReader 2.00 root  index:IndexFullScan",
		"  └─IndexFullScan 2.00 cop[tikv] table:t, partition:p1, index:a(a) keep order:false",
	))

	tk1.MustExec("set @@tidb_partition_prune_mode = '" + string(variable.Static) + "'")
	tk1.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"PartitionUnion 5.00 root  ",
		"├─IndexReader 3.00 root  index:IndexFullScan",
		"│ └─IndexFullScan 3.00 cop[tikv] table:t, partition:p0, index:a(a) keep order:false",
		"└─IndexReader 2.00 root  index:IndexFullScan",
		"  └─IndexFullScan 2.00 cop[tikv] table:t, partition:p1, index:a(a) keep order:false",
	))
	tk2.MustExec("set @@tidb_partition_prune_mode = '" + string(variable.Dynamic) + "'")
	tk2.MustQuery("explain format = 'brief' select * from t").Check(testkit.Rows(
		"IndexReader 5.00 root partition:all index:IndexFullScan",
		"└─IndexFullScan 5.00 cop[tikv] table:t, index:a(a) keep order:false",
	))
}

func TestDuplicateFMSketch(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	defer tk.MustExec("set @@tidb_partition_prune_mode='static'")
	tk.MustExec("create table t(a int, b int, c int) partition by hash(a) partitions 3")
	tk.MustExec("insert into t values (1, 1, 1)")
	analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t", "a", "b", "c")
	tk.MustExec("analyze table t")
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("9"))
	tk.MustExec("analyze table t")
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("9"))

	tk.MustExec("alter table t drop column b")
	require.NoError(t, dom.StatsHandle().GC().GCStats(dom.InfoSchema(), time.Duration(0)))
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("6"))
}

func TestIndexFMSketch(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, c int, index ia(a), index ibc(b, c)) partition by hash(a) partitions 3")
	tk.MustExec("insert into t values (1, 1, 1)")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	defer tk.MustExec("set @@tidb_partition_prune_mode='static'")
	tk.MustExec("analyze table t index ia")
	// Version 2 analyze collects full stats even when only indexes are specified.
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("15"))
	tk.MustExec("analyze table t index ibc")
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("15"))
	tk.MustExec("analyze table t")
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("15"))
	tk.MustExec("drop table if exists t")
	require.NoError(t, dom.StatsHandle().GC().GCStats(dom.InfoSchema(), 0))

	// clustered index
	tk.MustExec("drop table if exists t")
	tk.MustExec("set @@tidb_enable_clustered_index=ON")
	tk.MustExec("create table t (a datetime, b datetime, primary key (a)) partition by hash(year(a)) partitions 3")
	tk.MustExec("insert into t values ('2000-01-01', '2000-01-01')")
	tk.MustExec("analyze table t")
	// Clustered primary key also records fm_sketch for the primary index in v2.
	tk.MustQuery("select count(*) from mysql.stats_fm_sketch").Check(testkit.Rows("9"))
	tk.MustExec("drop table if exists t")
	require.NoError(t, dom.StatsHandle().GC().GCStats(dom.InfoSchema(), 0))

	// test NDV
	checkNDV := func(rows, ndv int) {
		tk.MustExec("analyze table t")
		// Exclude extra handle stats (hist_id < 0) from the NDV checks.
		rs := tk.MustQuery("select value from mysql.stats_fm_sketch where hist_id > 0").Rows()
		require.Len(t, rs, rows)
		for i := range rs {
			fm, err := statistics.DecodeFMSketch([]byte(rs[i][0].(string)))
			require.NoError(t, err)
			require.Equal(t, int64(ndv), fm.NDV())
		}
	}

	tk.MustExec("set @@tidb_enable_clustered_index=OFF")
	tk.MustExec("create table t(a int, key(a)) partition by hash(a) partitions 3")
	tk.MustExec("insert into t values (1), (2), (2), (3)")
	checkNDV(6, 1)
	tk.MustExec("insert into t values (4), (5), (6)")
	checkNDV(6, 2)
	tk.MustExec("insert into t values (2), (5)")
	checkNDV(6, 2)
	tk.MustExec("drop table if exists t")
	require.NoError(t, dom.StatsHandle().GC().GCStats(dom.InfoSchema(), 0))

	// clustered index
	tk.MustExec("set @@tidb_enable_clustered_index=ON")
	tk.MustExec("create table t (a datetime, b datetime, primary key (a)) partition by hash(year(a)) partitions 3")
	tk.MustExec("insert into t values ('2000-01-01', '2001-01-01'), ('2001-01-01', '2001-01-01'), ('2002-01-01', '2001-01-01')")
	checkNDV(9, 1)
	tk.MustExec("insert into t values ('1999-01-01', '1998-01-01'), ('1997-01-02', '1999-01-02'), ('1998-01-03', '1999-01-03')")
	checkNDV(9, 2)
}

func TestLoadHistogramWithCollate(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("drop table if exists t")
	testKit.MustExec("create table t(a varchar(10) collate utf8mb4_unicode_ci);")
	testKit.MustExec("insert into t values('abcdefghij');")
	testKit.MustExec("insert into t values('abcdufghij');")
	testKit.MustExec("analyze table t with 0 topn;")
	do := dom
	h := do.StatsHandle()
	is := do.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	_, err = h.Cache().TableStatsFromStorage(tblInfo, tblInfo.ID, true, 0)
	require.NoError(t, err)
}

func TestStatsCacheUpdateSkip(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	do := dom
	h := do.StatsHandle()
	testKit.MustExec("use test")
	testKit.MustExec("create table t (c1 int, c2 int)")
	statstestutil.HandleNextDDLEventWithTxn(h)
	testKit.MustExec("insert into t values(1, 2)")
	testKit.MustExec("flush stats_delta *.*")
	testKit.MustExec("analyze table t")
	is := do.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	statsTbl1 := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl1.Pseudo)
	h.Cache().Update(context.Background(), is)
	statsTbl2 := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Equal(t, statsTbl2, statsTbl1)
}

func testIncrementalModifyCountUpdateHelper(analyzeSnapshot bool) func(*testing.T) {
	return func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		if analyzeSnapshot {
			tk.MustExec("set @@session.tidb_enable_analyze_snapshot = on")
		} else {
			tk.MustExec("set @@session.tidb_enable_analyze_snapshot = off")
		}
		tk.MustExec("create table t(a int)")
		analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t", "a")
		tk.MustExec("set @@session.tidb_analyze_version = 2")
		h := dom.StatsHandle()
		err := statstestutil.HandleNextDDLEventWithTxn(h)
		require.NoError(t, err)
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		tid := tblInfo.ID

		tk.MustExec("insert into t values(1),(2),(3)")
		tk.MustExec("flush stats_delta *.*")
		err = h.Cache().Update(context.Background(), dom.InfoSchema())
		require.NoError(t, err)
		tk.MustExec("analyze table t")
		tk.MustQuery(fmt.Sprintf("select count, modify_count from mysql.stats_meta where table_id = %d", tid)).Check(testkit.Rows(
			"3 0",
		))

		tk.MustExec("begin")
		txn, err := tk.Session().Txn(false)
		require.NoError(t, err)
		startTS := txn.StartTS()
		tk.MustExec("commit")

		tk.MustExec("insert into t values(4),(5),(6)")
		tk.MustExec("flush stats_delta *.*")
		err = h.Cache().Update(context.Background(), dom.InfoSchema())
		require.NoError(t, err)

		// Simulate that the analyze would start before and finish after the second insert.
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/injectAnalyzeSnapshot", fmt.Sprintf("return(%d)", startTS)))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/injectBaseCount", "return(3)"))
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/injectBaseModifyCount", "return(0)"))
		tk.MustExec("analyze table t")
		if analyzeSnapshot {
			// Check the count / modify_count changes during the analyze are not lost.
			tk.MustQuery(fmt.Sprintf("select count, modify_count from mysql.stats_meta where table_id = %d", tid)).Check(testkit.Rows(
				"6 3",
			))
			// Check the histogram is correct for the snapshot analyze.
			tk.MustQuery(fmt.Sprintf("select distinct_count from mysql.stats_histograms where table_id = %d", tid)).Check(testkit.Rows(
				"3",
			))
		} else {
			// Since analyze use max ts to read data, it finds the row count is 6 and directly set count to 6 rather than incrementally update it.
			// But it still incrementally updates modify_count.
			tk.MustQuery(fmt.Sprintf("select count, modify_count from mysql.stats_meta where table_id = %d", tid)).Check(testkit.Rows(
				"6 3",
			))
			// Check the histogram is collected from the latest data rather than the snapshot at startTS.
			tk.MustQuery(fmt.Sprintf("select distinct_count from mysql.stats_histograms where table_id = %d", tid)).Check(testkit.Rows(
				"6",
			))
		}
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/injectAnalyzeSnapshot"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/injectBaseCount"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/injectBaseModifyCount"))
	}
}

func TestIncrementalModifyCountUpdate(t *testing.T) {
	for _, analyzeSnapshot := range []bool{true, false} {
		t.Run(fmt.Sprintf("%s-%t", t.Name(), analyzeSnapshot), testIncrementalModifyCountUpdateHelper(analyzeSnapshot))
	}
}

func TestFlushPendingStatsDeltaBeforeAnalyze(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID

	tk.MustExec("insert into t values(1),(2),(3),(4),(5)")

	tk.MustExec("analyze table t")
	tk.MustQuery(fmt.Sprintf("select count, modify_count from mysql.stats_meta where table_id = %d", tableID)).Check(testkit.Rows(
		"5 0",
	))

	tk.MustExec("flush stats_delta test.t")
	tk.MustQuery(fmt.Sprintf("select count, modify_count from mysql.stats_meta where table_id = %d", tableID)).Check(testkit.Rows(
		"5 0",
	))
}

func TestUninitializedStatsStatus(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	dom.StatsHandle().SetLeaseForTest(0)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, c int, index idx_a(a))")
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("insert into t values (1,2,2), (3,4,4), (5,6,6), (7,8,8), (9,10,10)")
	tk.MustExec("flush stats_delta *.*")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	tblStats := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	tblStats.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.False(t, col.IsStatsInitialized())
		return false
	})
	tblStats.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
		require.False(t, idx.IsStatsInitialized())
		return false
	})
	tk.MustQuery("show stats_histograms where db_name = 'test' and table_name = 't'").Check(testkit.Rows())
	checkStatsPseudo := func() {
		rows := tk.MustQuery("explain select * from t").Rows()
		operatorInfo := rows[len(rows)-1][4].(string)
		require.True(t, strings.Contains(operatorInfo, "stats:pseudo"))
	}
	tk.MustExec("set @@tidb_enable_pseudo_for_outdated_stats = true")
	checkStatsPseudo()
	tk.MustExec("set @@tidb_enable_pseudo_for_outdated_stats = false")
	checkStatsPseudo()
}

func TestIssue39336(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`
create table t1 (
    a datetime(3) default null,
    b int
) partition by range (b) (
    partition p0 values less than (1000),
    partition p1 values less than (maxvalue)
)`)
	tk.MustExec("set @@sql_mode=''")
	tk.MustExec("set @@tidb_analyze_version=2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec(`
insert into t1 values
('1000-00-09 00:00:00.000',    1),
('1000-00-06 00:00:00.000',    1),
('1000-00-06 00:00:00.000',    1),
('2022-11-23 14:24:30.000',    1),
('2022-11-23 14:24:32.000',    1),
('2022-11-23 14:24:33.000',    1),
('2022-11-23 14:24:35.000',    1),
('2022-11-23 14:25:08.000', 1001),
('2022-11-23 14:25:09.000', 1001)`)
	analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t1", "a", "b")
	tk.MustExec("analyze table t1 with 0 topn")
	rows := tk.MustQuery("show analyze status where job_info like 'merge global stats%'").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, "finished", rows[0][7])
}

func checkAllEvicted(t *testing.T, statsTbl *statistics.Table) {
	statsTbl.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.True(t, col.IsAllEvicted())
		return false
	})
	statsTbl.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
		require.True(t, idx.IsAllEvicted())
		return false
	})
}

func TestInitStatsLite(t *testing.T) {
	oriVal := config.GetGlobalConfig().Performance.LiteInitStats
	config.GetGlobalConfig().Performance.LiteInitStats = true
	defer func() {
		config.GetGlobalConfig().Performance.LiteInitStats = oriVal
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, primary key(a), key idxb(b), key idxc(c))")
	tk.MustExec("insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8),(9,9,9)")

	h := dom.StatsHandle()
	// set lease > 0 to trigger on-demand stats load.
	h.SetLeaseForTest(time.Millisecond)
	defer func() {
		h.SetLeaseForTest(0)
	}()

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	colBID := tblInfo.Columns[1].ID
	colCID := tblInfo.Columns[2].ID
	idxBID := tblInfo.Indices[0].ID
	idxCID := tblInfo.Indices[1].ID

	tk.MustExec("analyze table t with 2 topn, 2 buckets")
	statsTbl0 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, statsTbl0)

	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), is))
	statsTbl1 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, statsTbl1)
	require.Equal(t, int(statistics.Version2), statsTbl1.StatsVer)
	{
		// internal.AssertTableEqual(t, statsTbl0, statsTbl1)
		// statsTbl0 is loaded when the cache has pseudo table.
		// TODO: We haven't optimize the pseudo table's memory usage yet. So here the two will be different.
		require.True(t, statsTbl0.ColNum() > 0)
		require.True(t, statsTbl0.IdxNum() > 0)
		require.True(t, statsTbl1.ColNum() == 0)
		require.True(t, statsTbl1.IdxNum() == 0)
	}

	// async stats load
	tk.MustExec("set @@tidb_stats_load_sync_wait = 0")
	tk.MustExec("explain select * from t where b > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(is))
	statsTbl2 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	colBStats1 := statsTbl2.GetCol(colBID)
	colCStats := statsTbl2.GetCol(colCID)
	require.True(t, colBStats1.IsFullLoad())
	idxBStats1 := statsTbl2.GetIdx(idxBID)
	require.True(t, idxBStats1.IsFullLoad())
	// Column c stats and idxc(c) index stats should be nil because idxc(c) is pruned (column c is not in the WHERE clause,
	// so it's not an interesting column). With index pruning enabled, pruned indexes don't trigger
	// column or index stats loading.
	require.Nil(t, colCStats)
	idxCStats := statsTbl2.GetIdx(idxCID)
	require.Nil(t, idxCStats)

	// sync stats load
	tk.MustExec("set @@tidb_stats_load_sync_wait = 60000")
	tk.MustExec("explain select * from t where c > 1")
	statsTbl3 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	colCStats1 := statsTbl3.GetCol(colCID)
	require.True(t, colCStats1.IsFullLoad())
	idxCStats1 := statsTbl3.GetIdx(idxCID)
	require.True(t, idxCStats1.IsFullLoad())

	// update stats
	tk.MustExec("analyze table t with 1 topn, 3 buckets")
	statsTbl4 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	colBStats2 := statsTbl4.GetCol(colBID)
	require.True(t, colBStats2.IsFullLoad())
	require.Greater(t, colBStats2.LastUpdateVersion, colBStats1.LastUpdateVersion)
	idxBStats2 := statsTbl4.GetIdx(idxBID)
	require.True(t, idxBStats2.IsFullLoad())
	require.Greater(t, idxBStats2.LastUpdateVersion, idxBStats1.LastUpdateVersion)
	colCStats2 := statsTbl4.GetCol(colCID)
	require.True(t, colCStats2.IsFullLoad())
	require.Greater(t, colCStats2.LastUpdateVersion, colCStats1.LastUpdateVersion)
	idxCStats2 := statsTbl4.GetIdx(idxCID)
	require.True(t, idxCStats2.IsFullLoad())
	require.Greater(t, idxCStats2.LastUpdateVersion, idxCStats1.LastUpdateVersion)
}

func TestInitStatsLiteRecordsSynthesizedColumnStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")

	h := dom.StatsHandle()
	tk.MustExec("insert into t values (1),(2),(3)")
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t all columns with 2 topn, 2 buckets")
	ctx := context.Background()
	tk.MustExec("alter table t add column b int default 10")
	addColEvent := statstestutil.FindEvent(h.DDL().DDLEventCh(), model.ActionAddColumn)
	require.NoError(t, statstestutil.HandleDDLEventWithTxn(h, addColEvent))
	require.NoError(t, h.Cache().Update(ctx, dom.InfoSchema()))

	tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	colB := tblInfo.Columns[1]
	colBID := colB.ID
	statsTbl, found := h.GetNonPseudoPhysicalTableStats(tblInfo.ID)
	require.True(t, found)
	require.True(t, statsTbl.ColAndIdxExistenceMap.Has(colBID, false))
	require.True(t, statsTbl.ColAndIdxExistenceMap.HasAnalyzed(colBID, false))
	// NOTE: The column stats will be created by the DDL handler after adding the column.
	// But it should contain no topN and only one bucket in histogram since the column stats is synthesized.
	require.NotNil(t, statsTbl.GetCol(colBID))
	require.True(t, statsTbl.IsInitialized())
	require.True(t, statsTbl.GetCol(colBID).IsFullLoad())
	require.Nil(t, statsTbl.GetCol(colBID).TopN)
	require.Equal(t, statsTbl.GetCol(colBID).Histogram.Len(), 1)

	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(ctx, dom.InfoSchema(), tblInfo.ID))

	statsTblLite := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.True(t, statsTblLite.ColAndIdxExistenceMap.Has(colBID, false))
	require.True(t, statsTblLite.ColAndIdxExistenceMap.HasAnalyzed(colBID, false))
	// NOTE: lite init stats does not load column stats and only records their existence.
	require.Nil(t, statsTblLite.GetCol(colBID))
	require.False(t, statsTblLite.IsInitialized())

	// Analyze again to load the real stats.
	tk.MustExec("insert into t values (4, 4),(5, 5)")
	tk.MustExec("analyze table t all columns with 2 topn, 2 buckets")
	statsTblAfterAnalyze := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.True(t, statsTblAfterAnalyze.ColAndIdxExistenceMap.Has(colBID, false))
	require.True(t, statsTblAfterAnalyze.ColAndIdxExistenceMap.HasAnalyzed(colBID, false))
	require.NotNil(t, statsTblAfterAnalyze.GetCol(colBID))
	require.True(t, statsTblAfterAnalyze.GetCol(colBID).IsFullLoad())
	require.NotNil(t, statsTblAfterAnalyze.GetCol(colBID).TopN)
}

func TestSkipMissingPartitionStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("set @@tidb_skip_missing_partition_stats = 1")
	tk.MustExec("create table t (a int, b int, c int, index idx_b(b)) partition by range (a) (partition p0 values less than (100), partition p1 values less than (200), partition p2 values less than (300))")
	tk.MustExec("insert into t values (1,1,1), (2,2,2), (101,101,101), (102,102,102), (201,201,201), (202,202,202)")
	analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t", "a", "b", "c")
	h := dom.StatsHandle()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t partition p0, p1")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	globalStats := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.Equal(t, 6, int(globalStats.RealtimeCount))
	require.Equal(t, 2, int(globalStats.ModifyCount))
	globalStats.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.True(t, col.IsStatsInitialized())
		return false
	})
	globalStats.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
		require.True(t, idx.IsStatsInitialized())
		return false
	})
}

func TestStatsCacheUpdateTimeout(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("set @@tidb_skip_missing_partition_stats = 1")
	tk.MustExec("create table t (a int, b int, c int, index idx_b(b)) partition by range (a) (partition p0 values less than (100), partition p1 values less than (200), partition p2 values less than (300))")
	tk.MustExec("insert into t values (1,1,1), (2,2,2), (101,101,101), (102,102,102), (201,201,201), (202,202,202)")
	analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t", "a", "b", "c")
	h := dom.StatsHandle()
	tk.MustExec("flush stats_delta *.*")
	tk.MustExec("analyze table t partition p0, p1")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	globalStats := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.Equal(t, 6, int(globalStats.RealtimeCount))
	require.Equal(t, 2, int(globalStats.ModifyCount))

	// A panic in the per-table loop is returned as an error.
	panicCache, err := cache.New(h.Pool(), h, panicOnTableInfoByID{})
	require.NoError(t, err)
	defer panicCache.Close()
	require.ErrorContains(t, panicCache.Update(context.Background(), dom.InfoSchema()), "panic in StatsCacheImpl.Update")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout", "return()"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/statistics/handle/util/ExecRowsTimeout"))
	}()
	require.Error(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	globalStats2 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.Equal(t, 6, int(globalStats2.RealtimeCount))
	require.Equal(t, 2, int(globalStats2.ModifyCount))
}

// panicOnTableInfoByID panics in the per-table loop of Cache.Update.
type panicOnTableInfoByID struct{}

func (panicOnTableInfoByID) TableInfoByID(infoschema.InfoSchema, int64) (table.Table, bool) {
	panic("mock panic in TableInfoByID")
}

func TestLoadStatsForBitColumn(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")

	testCases := []struct {
		len                   int
		lowerBound            string
		expectedLowerBoundHex string
		upperBound            string
		expectedUpperBoundHex string
	}{
		// 0 -> 0 -> "0" -> 30
		{1, "0", "30", "1", "31"},
		{2, "2", "32", "3", "33"},
		// "0" -> 48 -> "48" -> 3438
		{6, `"0"`, "3438", `"1"`, "3439"},
		// "a" -> 97 -> "97" -> 3937
		{7, `"a"`, "3937", `"b"`, "3938"},
	}
	for i, testCase := range testCases {
		tableName := fmt.Sprintf("t%d", i)

		tk.MustExec(fmt.Sprintf("create table %s(a bit(%d));", tableName, testCase.len))
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(tableName))
		require.NoError(t, err)

		tk.MustExec(fmt.Sprintf("insert into %s values (%s), (%s);", tableName, testCase.lowerBound, testCase.upperBound))
		tk.MustExec(fmt.Sprintf("analyze table %s all columns with 0 topn;", tableName))

		h := dom.StatsHandle()
		_, err = h.Cache().TableStatsFromStorage(tbl.Meta(), tbl.Meta().ID, true, 0)
		require.NoError(t, err)

		tk.MustQuery(
			fmt.Sprintf("SELECT hex(lower_bound), hex(upper_bound) FROM mysql.stats_buckets WHERE table_id = %d ORDER BY lower_bound", tbl.Meta().ID),
		).Check(testkit.Rows(
			fmt.Sprintf("%s %s", testCase.expectedLowerBoundHex, testCase.expectedLowerBoundHex),
			fmt.Sprintf("%s %s", testCase.expectedUpperBoundHex, testCase.expectedUpperBoundHex),
		))

		tk.MustExec("drop table " + tableName)
	}
}

func TestLoadStatsForEnumColumnWithInvalidValue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	// In a non-strict SQL mode, a value that is not in the list is stored as the invalid value of ENUM. Its index is 0
	// and its name is the empty string.
	tk.MustExec("set @@sql_mode = ''")

	testCases := []struct {
		colType string
		// values are the strings inserted into the column, in the order of the ENUM index they are stored as.
		values []string
		// expectedIndexes are the ENUM indexes of the values.
		expectedIndexes []uint64
		// expectedBoundsHex are the bounds of the values stored in mysql.stats_buckets.
		expectedBoundsHex []string
	}{
		// The invalid value.
		{"enum('a', 'b')", []string{"x", "a", "b"}, []uint64{0, 1, 2}, []string{"", "61", "62"}},
		// The empty string is a valid element of the ENUM.
		{"enum('', 'a', 'b')", []string{"", "a", "b"}, []uint64{1, 2, 3}, []string{"", "61", "62"}},
		// U+200B is equal to the empty string in utf8mb4_unicode_ci, but it's not stored as an empty bound. So the
		// empty bound is still the invalid value.
		{
			"enum('a', '\u200b') collate utf8mb4_unicode_ci",
			[]string{"x", "a", "\u200b"}, []uint64{0, 1, 2}, []string{"", "61", "E2808B"},
		},
	}
	for i, testCase := range testCases {
		tableName := fmt.Sprintf("t%d", i)

		tk.MustExec(fmt.Sprintf("create table %s(a %s);", tableName, testCase.colType))
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(tableName))
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		colID := tblInfo.Columns[0].ID

		expectedRows := make([]string, 0, len(testCase.values))
		expectedBuckets := make([]string, 0, len(testCase.values))
		for j, value := range testCase.values {
			tk.MustExec(fmt.Sprintf("insert into %s values ('%s');", tableName, value))
			boundHex := testCase.expectedBoundsHex[j]
			expectedRows = append(expectedRows, fmt.Sprintf("%d %s", testCase.expectedIndexes[j], boundHex))
			expectedBuckets = append(expectedBuckets, fmt.Sprintf("%s %s", boundHex, boundHex))
		}
		tk.MustQuery(fmt.Sprintf("select a + 0, hex(a) from %s order by a + 0", tableName)).Check(testkit.Rows(expectedRows...))
		tk.MustExec(fmt.Sprintf("analyze table %s all columns with 0 topn;", tableName))

		// Each value has its own bucket. The lowest value is stored as an empty bound in all cases.
		checkBucketsInStorage := func() {
			tk.MustQuery(
				fmt.Sprintf("SELECT hex(lower_bound), hex(upper_bound) FROM mysql.stats_buckets WHERE table_id = %d ORDER BY bucket_id", tblInfo.ID),
			).Check(testkit.Rows(expectedBuckets...))
		}
		checkBucketsInStorage()

		h := dom.StatsHandle()
		checkHistogram := func() {
			statsTbl, err := h.Cache().TableStatsFromStorage(tblInfo, tblInfo.ID, true, 0)
			require.NoError(t, err)
			hist := &statsTbl.GetCol(colID).Histogram
			require.Equal(t, len(testCase.expectedIndexes), hist.Len())
			for bktIdx := range hist.Len() {
				for _, bound := range []*types.Datum{hist.GetLower(bktIdx), hist.GetUpper(bktIdx)} {
					require.Equal(t, types.KindMysqlEnum, bound.Kind())
					require.Equal(t, testCase.expectedIndexes[bktIdx], bound.GetMysqlEnum().Value)
				}
			}
			require.Equal(t, "", hist.GetLower(0).GetMysqlEnum().Name)
		}
		checkHistogram()

		// The statistics can be dumped to JSON and loaded back.
		jsonTbl, err := h.Storage().DumpStatsToJSON("test", tblInfo, nil, true)
		require.NoError(t, err)
		require.NoError(t, h.Storage().LoadStatsFromJSON(context.Background(), dom.InfoSchema(), jsonTbl, 0))
		checkBucketsInStorage()
		checkHistogram()

		tk.MustExec("drop table " + tableName)
	}
}

func TestStatsCacheShouldNotCacheSystemTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")
	tk.MustExec("insert into t values(1),(2),(3)")
	tk.MustExec("analyze table t")

	h := dom.StatsHandle()
	require.Equal(t, 1, h.Cache().Len())

	// These commands should list all tables and must not pollute the stats cache.
	tk.MustExec("show stats_meta")
	tk.MustExec("show stats_healthy")
	require.Equal(t, 1, h.Cache().Len())
	require.NotZero(t, h.GetSystemDBIDCacheLenForTest())
	h.ClearForTest()
	require.Zero(t, h.GetSystemDBIDCacheLenForTest())
}

func TestStatsCacheShouldNotCacheTemporaryTable(t *testing.T) {
	// Local temporary tables.
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create temporary table t(a int)")
	tk.MustExec("insert into t values(1),(2),(3)")
	tk.MustExec("select * from t")

	h := dom.StatsHandle()
	require.Equal(t, 0, h.Cache().Len())

	// Global temporary tables.
	tk.MustExec("create global temporary table gt(a int) on commit delete rows")
	tk.MustExec("insert into gt values(1),(2),(3)")
	tk.MustExec("select * from gt")

	require.Equal(t, 0, h.Cache().Len())

	// Analyze tables.
	tk.MustExec("analyze table t")
	require.Equal(t, 1, h.Cache().Len())
	tk.MustExec("analyze table gt")
	require.Equal(t, 2, h.Cache().Len())
}

func TestPrunedIndexesNoAsyncStatsLoad(t *testing.T) {
	oriVal := config.GetGlobalConfig().Performance.LiteInitStats
	config.GetGlobalConfig().Performance.LiteInitStats = true
	defer func() {
		config.GetGlobalConfig().Performance.LiteInitStats = oriVal
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Create a table with many indexes (more than 10 indexes starting with 'a'
	// to trigger pruning since defaultMaxIndexes = 10)
	tk.MustExec(`CREATE TABLE t(
		a int, b int, c int, d int, e int, f int, g int, h int, i int, j int, k int, l int, m int,
		KEY ia (a), KEY iab (a, b), KEY iac (a, c), KEY iad (a, d),
		KEY iae (a, e), KEY iaf (a, f), KEY iag (a, g), KEY iah (a, h),
		KEY iai (a, i), KEY iaj (a, j), KEY iak (a, k), KEY ial (a, l), KEY iam (a, m),
		KEY ib (b), KEY ibc (b, c), KEY ibd (b, d), KEY ibe (b, e),
		KEY ic (c), KEY icd (c, d), KEY ice (c, e), KEY icf (c, f),
		KEY id (d), KEY ide (d, e), KEY idf (d, f),
		KEY ie (e), KEY ief (e, f),
		KEY if_idx (f)
	)`)
	tk.MustExec("insert into t values (1,1,1,1,1,1,1,1,1,1,1,1,1),(2,2,2,2,2,2,2,2,2,2,2,2,2),(3,3,3,3,3,3,3,3,3,3,3,3,3),(4,4,4,4,4,4,4,4,4,4,4,4,4)")

	h := dom.StatsHandle()
	h.SetLeaseForTest(time.Millisecond)
	defer func() {
		h.SetLeaseForTest(0)
	}()

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()

	// Build maps for index name to ID
	indexNameToID := make(map[string]int64)
	for _, idx := range tblInfo.Indices {
		indexNameToID[idx.Name.L] = idx.ID
	}

	tk.MustExec("analyze table t with 2 topn, 2 buckets")

	// Check all stats are evicted initially
	tblStats0 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, tblStats0)

	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))

	// After InitStatsLite, check stats are evicted
	tblStats1 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, tblStats1)
	require.Equal(t, int(statistics.Version2), tblStats1.StatsVer)

	// Enable async stats load and aggressive index pruning
	tk.MustExec("set @@tidb_stats_load_sync_wait = 0")
	tk.MustExec("set @@tidb_opt_index_prune_threshold = 1")

	// Run a query that only uses column 'a'
	tk.MustExec("explain select * from t where a > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(is))

	// Check which indexes have stats loaded
	tblStats2 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)

	// Count how many indexes starting with 'a' are loaded vs pruned
	// We have 13 indexes starting with 'a': ia, iab, iac, iad, iae, iaf, iag, iah, iai, iaj, iak, ial, iam
	// With threshold=1 and defaultMaxIndexes=10, at most 10 can be kept
	allAIndexes := []string{"ia", "iab", "iac", "iad", "iae", "iaf", "iag", "iah", "iai", "iaj", "iak", "ial", "iam"}
	loadedCount := 0
	prunedCount := 0
	for _, idxName := range allAIndexes {
		idxID := indexNameToID[idxName]
		idxStats := tblStats2.GetIdx(idxID)
		if idxStats != nil && idxStats.IsFullLoad() {
			loadedCount++
			t.Logf("index %s (id=%d) is loaded", idxName, idxID)
		} else {
			prunedCount++
			t.Logf("index %s (id=%d) is pruned (not loaded)", idxName, idxID)
		}
	}

	// With 13 indexes and maxToKeep=10, some must be pruned
	require.Greater(t, loadedCount, 0, "at least some indexes starting with 'a' should be loaded")
	require.Greater(t, prunedCount, 0, "at least some indexes starting with 'a' should be pruned (we have 13 but maxToKeep=10)")
	require.LessOrEqual(t, loadedCount, 10, "at most 10 indexes can be kept due to defaultMaxIndexes")

	// Indexes NOT starting with 'a' should NOT be loaded (they were pruned due to no coverage)
	for _, idxName := range []string{"ib", "ibc", "ibd", "ibe", "ic", "icd", "ice", "icf", "id", "ide", "idf", "ie", "ief", "if_idx"} {
		idxID := indexNameToID[idxName]
		idxStats := tblStats2.GetIdx(idxID)
		require.Nil(t, idxStats, "index %s (id=%d) should NOT be loaded (was pruned)", idxName, idxID)
	}
}

func TestPrunedIndexesNoAsyncStatsLoadPartitioned(t *testing.T) {
	oriVal := config.GetGlobalConfig().Performance.LiteInitStats
	config.GetGlobalConfig().Performance.LiteInitStats = true
	defer func() {
		config.GetGlobalConfig().Performance.LiteInitStats = oriVal
	}()

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")

	// Create a partitioned table with many indexes (more than 10 indexes starting with 'a'
	// to trigger pruning since defaultMaxIndexes = 10)
	tk.MustExec(`CREATE TABLE tp(
		a int, b int, c int, d int, e int, f int, g int, h int, i int, j int, k int, l int, m int,
		KEY ia (a), KEY iab (a, b), KEY iac (a, c), KEY iad (a, d),
		KEY iae (a, e), KEY iaf (a, f), KEY iag (a, g), KEY iah (a, h),
		KEY iai (a, i), KEY iaj (a, j), KEY iak (a, k), KEY ial (a, l), KEY iam (a, m),
		KEY ib (b), KEY ibc (b, c), KEY ibd (b, d), KEY ibe (b, e),
		KEY ic (c), KEY icd (c, d), KEY ice (c, e), KEY icf (c, f),
		KEY id (d), KEY ide (d, e), KEY idf (d, f),
		KEY ie (e), KEY ief (e, f),
		KEY if_idx (f)
	) PARTITION BY HASH(a) PARTITIONS 4`)
	tk.MustExec("insert into tp values (1,1,1,1,1,1,1,1,1,1,1,1,1),(2,2,2,2,2,2,2,2,2,2,2,2,2),(3,3,3,3,3,3,3,3,3,3,3,3,3),(4,4,4,4,4,4,4,4,4,4,4,4,4)")

	h := dom.StatsHandle()
	h.SetLeaseForTest(time.Millisecond)
	defer func() {
		h.SetLeaseForTest(0)
	}()

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()

	// Build maps for index name to ID
	indexNameToID := make(map[string]int64)
	for _, idx := range tblInfo.Indices {
		indexNameToID[idx.Name.L] = idx.ID
	}

	tk.MustExec("analyze table tp with 2 topn, 2 buckets")

	// Check all stats are evicted initially
	globalStats0 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, globalStats0)

	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))

	// After InitStatsLite, check global stats are evicted
	globalStats1 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	checkAllEvicted(t, globalStats1)
	require.Equal(t, int(statistics.Version2), globalStats1.StatsVer)

	// Enable async stats load and aggressive index pruning
	tk.MustExec("set @@tidb_stats_load_sync_wait = 0")
	tk.MustExec("set @@tidb_opt_index_prune_threshold = 1")

	// Run a query that only uses column 'a'
	tk.MustExec("explain select * from tp where a > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(is))

	// Check which indexes have stats loaded (using global stats in dynamic mode)
	globalStats2 := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)

	// Count how many indexes starting with 'a' are loaded vs pruned
	// We have 13 indexes starting with 'a': ia, iab, iac, iad, iae, iaf, iag, iah, iai, iaj, iak, ial, iam
	// With threshold=1 and defaultMaxIndexes=10, at most 10 can be kept
	allAIndexes := []string{"ia", "iab", "iac", "iad", "iae", "iaf", "iag", "iah", "iai", "iaj", "iak", "ial", "iam"}
	loadedCount := 0
	prunedCount := 0
	for _, idxName := range allAIndexes {
		idxID := indexNameToID[idxName]
		idxStats := globalStats2.GetIdx(idxID)
		if idxStats != nil && idxStats.IsFullLoad() {
			loadedCount++
			t.Logf("index %s (id=%d) is loaded", idxName, idxID)
		} else {
			prunedCount++
			t.Logf("index %s (id=%d) is pruned (not loaded)", idxName, idxID)
		}
	}

	// With 13 indexes and maxToKeep=10, some must be pruned
	require.Greater(t, loadedCount, 0, "at least some indexes starting with 'a' should be loaded")
	require.Greater(t, prunedCount, 0, "at least some indexes starting with 'a' should be pruned (we have 13 but maxToKeep=10)")
	require.LessOrEqual(t, loadedCount, 10, "at most 10 indexes can be kept due to defaultMaxIndexes")

	// Indexes NOT starting with 'a' should NOT be loaded (they were pruned due to no coverage)
	for _, idxName := range []string{"ib", "ibc", "ibd", "ibe", "ic", "icd", "ice", "icf", "id", "ide", "idf", "ie", "ief", "if_idx"} {
		idxID := indexNameToID[idxName]
		idxStats := globalStats2.GetIdx(idxID)
		require.Nil(t, idxStats, "index %s (id=%d) should NOT be loaded (was pruned)", idxName, idxID)
	}
}

func TestPrunedIndexesNoAsyncStatsLoadPartitionedStatic(t *testing.T) {
	oriVal := config.GetGlobalConfig().Performance.LiteInitStats
	config.GetGlobalConfig().Performance.LiteInitStats = true
	defer func() {
		config.GetGlobalConfig().Performance.LiteInitStats = oriVal
	}()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode = 'static'")
	// Create a partitioned table with many indexes (more than 10 indexes starting with 'a'
	// to trigger pruning since defaultMaxIndexes = 10)
	tk.MustExec(`CREATE TABLE tp(
			a int, b int, c int, d int, e int, f int, g int, h int, i int, j int, k int, l int, m int,
			KEY ia (a), KEY iab (a, b), KEY iac (a, c), KEY iad (a, d),
			KEY iae (a, e), KEY iaf (a, f), KEY iag (a, g), KEY iah (a, h),
			KEY iai (a, i), KEY iaj (a, j), KEY iak (a, k), KEY ial (a, l), KEY iam (a, m),
			KEY ib (b), KEY ibc (b, c), KEY ibd (b, d), KEY ibe (b, e),
			KEY ic (c), KEY icd (c, d), KEY ice (c, e), KEY icf (c, f),
			KEY id (d), KEY ide (d, e), KEY idf (d, f),
			KEY ie (e), KEY ief (e, f),
			KEY if_idx (f)
	) PARTITION BY HASH(a) PARTITIONS 4`)
	tk.MustExec("insert into tp values (1,1,1,1,1,1,1,1,1,1,1,1,1),(2,2,2,2,2,2,2,2,2,2,2,2,2),(3,3,3,3,3,3,3,3,3,3,3,3,3),(4,4,4,4,4,4,4,4,4,4,4,4,4)")
	h := dom.StatsHandle()
	h.SetLeaseForTest(time.Millisecond)
	defer func() {
		h.SetLeaseForTest(0)
	}()
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("tp"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	// Build maps for index name to ID
	indexNameToID := make(map[string]int64)
	for _, idx := range tblInfo.Indices {
		indexNameToID[idx.Name.L] = idx.ID
	}
	// Get partition IDs
	pi := tblInfo.GetPartitionInfo()
	require.NotNil(t, pi)
	partitionIDs := make([]int64, 0, len(pi.Definitions))
	for _, def := range pi.Definitions {
		partitionIDs = append(partitionIDs, def.ID)
	}
	tk.MustExec("analyze table tp with 2 topn, 2 buckets")
	// Check all partition stats are evicted initially
	for _, pid := range partitionIDs {
		partStats := h.GetPhysicalTableStats(pid, tblInfo)
		checkAllEvicted(t, partStats)
	}
	h.ClearForTest()
	require.NoError(t, h.InitStatsLite(context.Background(), dom.InfoSchema()))
	// After InitStatsLite, check partition stats are evicted
	for _, pid := range partitionIDs {
		partStats := h.GetPhysicalTableStats(pid, tblInfo)
		checkAllEvicted(t, partStats)
		require.Equal(t, int(statistics.Version2), partStats.StatsVer)
	}
	// Enable async stats load and aggressive index pruning
	tk.MustExec("set @@tidb_stats_load_sync_wait = 0")
	tk.MustExec("set @@tidb_opt_index_prune_threshold = 1")
	// Run a query that only uses column 'a'
	tk.MustExec("explain select * from tp where a > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(is))
	// In static mode, check partition stats
	// Note: In static mode, each partition is processed separately, so the pruning behavior
	// may differ from dynamic mode. The key verification is that indexes not containing 'a'
	// should not be loaded regardless of mode.
	allAIndexes := []string{"ia", "iab", "iac", "iad", "iae", "iaf", "iag", "iah", "iai", "iaj", "iak", "ial", "iam"}
	for _, pid := range partitionIDs {
		partStats := h.GetPhysicalTableStats(pid, tblInfo)
		loadedCount := 0
		for _, idxName := range allAIndexes {
			idxID := indexNameToID[idxName]
			idxStats := partStats.GetIdx(idxID)
			if idxStats != nil && idxStats.IsFullLoad() {
				loadedCount++
				t.Logf("partition %d: index %s (id=%d) is loaded", pid, idxName, idxID)
			} else {
				t.Logf("partition %d: index %s (id=%d) is pruned (not loaded)", pid, idxName, idxID)
			}
		}
		// At least some indexes starting with 'a' should be loaded
		require.Greater(t, loadedCount, 0, "partition %d: at least some indexes starting with 'a' should be loaded", pid)
		// Indexes NOT starting with 'a' should NOT be loaded (they were pruned due to no coverage)
		for _, idxName := range []string{"ib", "ibc", "ibd", "ibe", "ic", "icd", "ice", "icf", "id", "ide", "idf", "ie", "ief", "if_idx"} {
			idxID := indexNameToID[idxName]
			idxStats := partStats.GetIdx(idxID)
			require.Nil(t, idxStats, "partition %d: index %s (id=%d) should NOT be loaded (was pruned)", pid, idxName, idxID)
		}
	}
}

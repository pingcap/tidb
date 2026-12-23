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

package options

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/analyzehelper"
	"github.com/stretchr/testify/require"
)

func TestSavedAnalyzeOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal1 := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal1))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")
	originalVal2 := tk.MustQuery("select @@tidb_auto_analyze_ratio").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_ratio = %v", originalVal2))
	}()
	tk.MustExec("set global tidb_auto_analyze_ratio = 0.01")
	originalVal3 := statistics.AutoAnalyzeMinCnt
	defer func() {
		statistics.AutoAnalyzeMinCnt = originalVal3
	}()
	statistics.AutoAnalyzeMinCnt = 0

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("set @@session.tidb_stats_load_sync_wait = 20000") // to stabilise test
	tk.MustExec("create table t(a int, b int, c int, primary key(a), key idx(b))")
	tk.MustExec("insert into t values (1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,1,5),(6,1,6),(7,7,7),(8,8,8),(9,9,9)")
	analyzehelper.TriggerPredicateColumnsCollection(t, tk, store, "t", "c")

	h := dom.StatsHandle()
	oriLease := h.Lease()
	h.SetLeaseForTest(1)
	defer func() {
		h.SetLeaseForTest(oriLease)
	}()
	tk.MustExec("analyze table t with 1 topn, 2 buckets")
	is := dom.InfoSchema()
	tk.MustQuery("select * from t where a > 1 and b > 1 and c > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	table, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	tbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	lastVersion := tbl.Version
	col0 := tbl.GetCol(tableInfo.Columns[0].ID)
	require.Equal(t, 2, len(col0.Buckets))
	col1 := tbl.GetCol(tableInfo.Columns[1].ID)
	require.Equal(t, 1, len(col1.TopN.TopN))
	require.Equal(t, 2, len(col1.Buckets))
	col2 := tbl.GetCol(tableInfo.Columns[2].ID)
	require.Equal(t, 2, len(col2.Buckets))
	rs := tk.MustQuery("select buckets,topn from mysql.analyze_options where table_id=" + strconv.FormatInt(tbl.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])
	require.Equal(t, "1", rs.Rows()[0][1])

	// auto-analyze uses the table-level options
	tk.MustExec("insert into t values (10,10,10)")
	tk.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	h.AutoAnalyze().HandleAutoAnalyze()
	tbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Greater(t, tbl.Version, lastVersion)
	lastVersion = tbl.Version
	col0 = tbl.GetCol(tableInfo.Columns[0].ID)
	require.Equal(t, 2, len(col0.Buckets))

	// manual analyze uses the table-level persisted options by merging the new options
	tk.MustExec("analyze table t columns a,b with 1 samplerate, 3 buckets")
	tbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Greater(t, tbl.Version, lastVersion)
	lastVersion = tbl.Version
	col0 = tbl.GetCol(tableInfo.Columns[0].ID)
	require.Equal(t, 3, len(col0.Buckets))
	tk.MustQuery("select * from t where a > 1 and b > 1 and c > 1")
	require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	col1 = tbl.GetCol(tableInfo.Columns[1].ID)
	require.Equal(t, 1, len(col1.TopN.TopN))
	col2 = tbl.GetCol(tableInfo.Columns[2].ID)
	require.Less(t, col2.LastUpdateVersion, col0.LastUpdateVersion) // not updated since removed from list
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(tbl.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "1", rs.Rows()[0][0])
	require.Equal(t, "3", rs.Rows()[0][1])
	require.Equal(t, "1", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	colIDStrs := strings.Join([]string{strconv.FormatInt(tableInfo.Columns[0].ID, 10), strconv.FormatInt(tableInfo.Columns[1].ID, 10)}, ",")
	require.Equal(t, colIDStrs, rs.Rows()[0][4])

	// the separate task of a multi-valued index also uses the saved options
	tk.MustExec("create table t_mv(a int primary key, j json, index ij((cast(j as signed array))))")
	tk.MustExec("insert into t_mv values (1,'[1,2,3,4,5,6]'),(2,'[1,2,3]'),(3,'[1,2]')")
	tk.MustExec("analyze table t_mv with 1 topn")
	mvTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_mv"))
	require.NoError(t, err)
	mvTopNSQL := fmt.Sprintf("select count(*) from mysql.stats_top_n where table_id=%d and is_index=1", mvTable.Meta().ID)
	tk.MustQuery(mvTopNSQL).Check(testkit.Rows("1"))
	tk.MustExec("analyze table t_mv")
	tk.MustQuery(mvTopNSQL).Check(testkit.Rows("1"))

	// disable option persistence
	tk.MustExec("set global tidb_persist_analyze_options = false")
	// manual analyze will neither use the pre-persisted options nor persist new options
	tk.MustExec("analyze table t with 2 topn")
	tbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.Greater(t, tbl.Version, lastVersion)
	col0 = tbl.GetCol(tableInfo.Columns[0].ID)
	require.NotEqual(t, 3, len(col0.Buckets))
	rs = tk.MustQuery("select topn from mysql.analyze_options where table_id=" + strconv.FormatInt(tbl.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.NotEqual(t, "2", rs.Rows()[0][0])
}

func TestSavedPartitionAnalyzeOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("set @@session.tidb_stats_load_sync_wait = 20000") // to stabilise test
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'static'")
	createTable := `CREATE TABLE t (a int, b int, c varchar(10), primary key(a), index idx(b))
PARTITION BY RANGE ( a ) (
		PARTITION p0 VALUES LESS THAN (10),
		PARTITION p1 VALUES LESS THAN (20)
)`
	tk.MustExec(createTable)
	tk.MustExec("insert into t values (1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,1,5),(6,1,6),(7,7,7),(8,8,8),(9,9,9),(10,10,10),(11,11,11),(12,12,12),(13,13,13),(14,14,14)")

	h := dom.StatsHandle()

	// analyze partition only sets options of partition
	tk.MustExec("analyze table t partition p0 with 1 topn, 3 buckets")
	is := dom.InfoSchema()
	table, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	pi := tableInfo.GetPartitionInfo()
	require.NotNil(t, pi)
	p0 := h.GetPhysicalTableStats(pi.Definitions[0].ID, tableInfo)
	lastVersion := p0.Version
	require.Equal(t, 3, len(p0.GetCol(tableInfo.Columns[0].ID).Buckets))
	rs := tk.MustQuery("select buckets,topn from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "3", rs.Rows()[0][0])
	require.Equal(t, "1", rs.Rows()[0][1])
	rs = tk.MustQuery("select buckets,topn from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "0", rs.Rows()[0][0])
	require.Equal(t, "-1", rs.Rows()[0][1])

	// merge partition & table level options
	tk.MustExec("analyze table t columns a,b with 0 topn, 2 buckets")
	p0 = h.GetPhysicalTableStats(pi.Definitions[0].ID, tableInfo)
	p1 := h.GetPhysicalTableStats(pi.Definitions[1].ID, tableInfo)
	require.Greater(t, p0.Version, lastVersion)
	lastVersion = p0.Version
	require.Equal(t, 2, len(p0.GetCol(tableInfo.Columns[0].ID).Buckets))
	require.Equal(t, 2, len(p1.GetCol(tableInfo.Columns[0].ID).Buckets))
	// check column c is not analyzed
	require.Less(t, p0.GetCol(tableInfo.Columns[2].ID).LastUpdateVersion, p0.GetCol(tableInfo.Columns[0].ID).LastUpdateVersion)
	require.Less(t, p1.GetCol(tableInfo.Columns[2].ID).LastUpdateVersion, p1.GetCol(tableInfo.Columns[0].ID).LastUpdateVersion)
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	colIDStrsAB := strings.Join([]string{strconv.FormatInt(tableInfo.Columns[0].ID, 10), strconv.FormatInt(tableInfo.Columns[1].ID, 10)}, ",")
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p1.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])

	// analyze partition only updates this partition, and set different collist
	tk.MustExec("analyze table t partition p1 columns a,c with 1 buckets")
	p0 = h.GetPhysicalTableStats(pi.Definitions[0].ID, tableInfo)
	p1 = h.GetPhysicalTableStats(pi.Definitions[1].ID, tableInfo)
	require.Equal(t, p0.Version, lastVersion)
	require.Greater(t, p1.Version, lastVersion)
	lastVersion = p1.Version
	require.Equal(t, 1, len(p1.GetCol(tableInfo.Columns[0].ID).Buckets))
	require.Equal(t, 2, len(p0.GetCol(tableInfo.Columns[0].ID).Buckets))
	// only column c of p1 is re-analyzed
	require.Equal(t, 1, len(p1.GetCol(tableInfo.Columns[2].ID).Buckets))
	require.NotEqual(t, 1, len(p0.GetCol(tableInfo.Columns[2].ID).Buckets))
	colIDStrsABC := strings.Join([]string{strconv.FormatInt(tableInfo.Columns[0].ID, 10), strconv.FormatInt(tableInfo.Columns[1].ID, 10), strconv.FormatInt(tableInfo.Columns[2].ID, 10)}, ",")
	rs = tk.MustQuery("select buckets,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][1])
	rs = tk.MustQuery("select buckets,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p1.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "1", rs.Rows()[0][0])
	require.Equal(t, colIDStrsABC, rs.Rows()[0][1])
	rs = tk.MustQuery("select buckets,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][1])

	// analyze partition without options uses saved partition options
	tk.MustExec("analyze table t partition p0")
	p0 = h.GetPhysicalTableStats(pi.Definitions[0].ID, tableInfo)
	require.Greater(t, p0.Version, lastVersion)
	lastVersion = p0.Version
	require.Equal(t, 2, len(p0.GetCol(tableInfo.Columns[0].ID).Buckets))
	rs = tk.MustQuery("select buckets from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])
	rs = tk.MustQuery("select buckets from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])

	// merge options of statement's, partition's and table's
	tk.MustExec("analyze table t partition p0 with 3 buckets")
	p0 = h.GetPhysicalTableStats(pi.Definitions[0].ID, tableInfo)
	require.Greater(t, p0.Version, lastVersion)
	require.Equal(t, 3, len(p0.GetCol(tableInfo.Columns[0].ID).Buckets))
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "3", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])

	// add new partitions, use table options as default
	tk.MustExec("ALTER TABLE t ADD PARTITION (PARTITION p2 VALUES LESS THAN (30))")
	tk.MustExec("insert into t values (21,21,21),(22,22,22),(23,23,23),(24,24,24)")
	tk.MustExec("analyze table t partition p2")
	is = dom.InfoSchema()
	table, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo = table.Meta()
	pi = tableInfo.GetPartitionInfo()
	p2 := h.GetPhysicalTableStats(pi.Definitions[2].ID, tableInfo)
	require.Equal(t, 2, len(p2.GetCol(tableInfo.Columns[0].ID).Buckets))
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p2.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])
	rs = tk.MustQuery("select sample_rate,buckets,topn,column_choice,column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "-1", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	require.Equal(t, "0", rs.Rows()[0][2])
	require.Equal(t, "LIST", rs.Rows()[0][3])
	require.Equal(t, colIDStrsAB, rs.Rows()[0][4])
	// drop column
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("alter table t drop column b")
	tk.MustExec("analyze table t")
	colIDStrsA := strings.Join([]string{strconv.FormatInt(tableInfo.Columns[0].ID, 10)}, ",")
	colIDStrsAC := strings.Join([]string{strconv.FormatInt(tableInfo.Columns[0].ID, 10), strconv.FormatInt(tableInfo.Columns[2].ID, 10)}, ",")
	rs = tk.MustQuery("select column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, colIDStrsA, rs.Rows()[0][0])
	rs = tk.MustQuery("select column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, colIDStrsA, rs.Rows()[0][0])
	rs = tk.MustQuery("select column_ids from mysql.analyze_options where table_id=" + strconv.FormatInt(p1.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, colIDStrsAC, rs.Rows()[0][0])

	// drop partition
	tk.MustExec("alter table t drop partition p1")
	is = dom.InfoSchema() // refresh infoschema
	require.Nil(t, h.GC().GCStats(is, time.Duration(0)))
	rs = tk.MustQuery("select * from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	rs = tk.MustQuery("select * from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	rs = tk.MustQuery("select * from mysql.analyze_options where table_id=" + strconv.FormatInt(p1.PhysicalID, 10))
	require.Equal(t, 0, len(rs.Rows()))

	// drop table
	tk.MustExec("drop table t")
	is = dom.InfoSchema() // refresh infoschema
	require.Nil(t, h.GC().GCStats(is, time.Duration(0)))
	rs = tk.MustQuery("select * from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo.ID, 10))
	//require.Equal(t, len(rs.Rows()), 0) TODO
	rs = tk.MustQuery("select * from mysql.analyze_options where table_id=" + strconv.FormatInt(p0.PhysicalID, 10))
	require.Equal(t, 0, len(rs.Rows()))
}

func TestSavedAnalyzeOptionsForMultipleTables(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'static'")
	tk.MustExec("create table t1(a int, b int, c int, primary key(a), key idx(b))")
	tk.MustExec("insert into t1 values (1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,1,5),(6,1,6),(7,7,7),(8,8,8),(9,9,9)")
	tk.MustExec("create table t2(a int, b int, c int, primary key(a), key idx(b))")
	tk.MustExec("insert into t2 values (1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,1,5),(6,1,6),(7,7,7),(8,8,8),(9,9,9)")

	h := dom.StatsHandle()

	tk.MustExec("analyze table t1 with 1 topn, 3 buckets")
	tk.MustExec("analyze table t2 with 0 topn, 2 buckets")
	tk.MustExec("analyze table t1,t2 with 2 topn")
	is := dom.InfoSchema()
	table1, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	table2, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tableInfo1 := table1.Meta()
	tableInfo2 := table2.Meta()
	tblStats1 := h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	tblStats2 := h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	tbl1Col0 := tblStats1.GetCol(tableInfo1.Columns[0].ID)
	tbl2Col0 := tblStats2.GetCol(tableInfo2.Columns[0].ID)
	require.Equal(t, 3, len(tbl1Col0.Buckets))
	require.Equal(t, 2, len(tbl2Col0.Buckets))
	rs := tk.MustQuery("select buckets,topn from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo1.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "3", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
	rs = tk.MustQuery("select buckets,topn from mysql.analyze_options where table_id=" + strconv.FormatInt(tableInfo2.ID, 10))
	require.Equal(t, 1, len(rs.Rows()))
	require.Equal(t, "2", rs.Rows()[0][0])
	require.Equal(t, "2", rs.Rows()[0][1])
}
func TestSavedAnalyzeColumnOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal1 := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal1))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")
	originalVal2 := tk.MustQuery("select @@tidb_auto_analyze_ratio").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_ratio = %v", originalVal2))
	}()
	tk.MustExec("set global tidb_auto_analyze_ratio = 0.01")
	originalVal3 := statistics.AutoAnalyzeMinCnt
	defer func() {
		statistics.AutoAnalyzeMinCnt = originalVal3
	}()
	statistics.AutoAnalyzeMinCnt = 0
	originalVal4 := tk.MustQuery("select @@tidb_enable_column_tracking").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_enable_column_tracking = %v", originalVal4))
	}()

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("create table t(a int, b int, c int)")
	tk.MustExec("insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4)")

	h := dom.StatsHandle()
	oriLease := h.Lease()
	h.SetLeaseForTest(3 * time.Second)
	defer func() {
		h.SetLeaseForTest(oriLease)
	}()
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	tk.MustExec("select * from t where b > 1")
	require.NoError(t, h.Usage().DumpColStatsUsageToKV())
	tk.MustExec("analyze table t predicate columns")
	require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	tblStats := h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	lastVersion := tblStats.Version
	// column b is analyzed
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[0].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[1].ID).LastUpdateVersion)
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[2].ID).LastUpdateVersion)
	tk.MustQuery(fmt.Sprintf("select column_choice, column_ids from mysql.analyze_options where table_id = %v", tblInfo.ID)).Check(testkit.Rows("PREDICATE "))

	tk.MustExec("select * from t where c > 1")
	require.NoError(t, h.Usage().DumpColStatsUsageToKV())
	// manually analyze uses the saved option(predicate columns).
	tk.MustExec("analyze table t")
	require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
	tblStats = h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.Less(t, lastVersion, tblStats.Version)
	lastVersion = tblStats.Version
	// column b, c are analyzed
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[0].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[1].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[2].ID).LastUpdateVersion)

	tk.MustExec("insert into t values (5,5,5),(6,6,6)")
	tk.MustExec("flush stats_delta *.*")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	// auto analyze uses the saved option(predicate columns).
	h.AutoAnalyze().HandleAutoAnalyze()
	tblStats = h.GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.Less(t, lastVersion, tblStats.Version)
	lastVersion = tblStats.Version
	// column b, c are analyzed
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[0].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[1].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[2].ID).LastUpdateVersion)

	tk.MustExec("analyze table t columns a")
	// TODO: the a's meta should be keep. Or the previous a's meta should be clear.
	tblStats, err = h.Cache().TableStatsFromStorage(tblInfo, tblInfo.ID, true, 0)
	require.NoError(t, err)
	require.Less(t, lastVersion, tblStats.Version)
	lastVersion = tblStats.Version
	// column a is analyzed
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[0].ID).LastUpdateVersion)
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[1].ID).LastUpdateVersion)
	require.Greater(t, lastVersion, tblStats.GetCol(tblInfo.Columns[2].ID).LastUpdateVersion)
	tk.MustQuery(fmt.Sprintf("select column_choice, column_ids from mysql.analyze_options where table_id = %v", tblInfo.ID)).Check(testkit.Rows(fmt.Sprintf("LIST %v", tblInfo.Columns[0].ID)))

	tk.MustExec("analyze table t all columns")
	// TODO: the a's meta should be keep. Or the previous a's meta should be clear.
	tblStats, err = h.Cache().TableStatsFromStorage(tblInfo, tblInfo.ID, true, 0)
	require.NoError(t, err)
	require.Less(t, lastVersion, tblStats.Version)
	lastVersion = tblStats.Version
	// column a, b, c are analyzed
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[0].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[1].ID).LastUpdateVersion)
	require.Equal(t, lastVersion, tblStats.GetCol(tblInfo.Columns[2].ID).LastUpdateVersion)
	tk.MustQuery(fmt.Sprintf("select column_choice, column_ids from mysql.analyze_options where table_id = %v", tblInfo.ID)).Check(testkit.Rows("ALL "))
}

// TestAnalyzeWithDefaultResetsSavedOptions tests ANALYZE ... WITH DEFAULT <option>,
// which resets a persisted analyze option so that it follows the system default
// again, both for the current run and for later analyzes.
// See https://github.com/pingcap/tidb/issues/69853
func TestAnalyzeWithDefaultResetsSavedOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal1 := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal1))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")
	originalVal2 := tk.MustQuery("select @@tidb_analyze_default_num_buckets").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_analyze_default_num_buckets = %v", originalVal2))
	}()

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("set @@session.tidb_stats_load_sync_wait = 20000") // to stabilise test
	tk.MustExec("create table t(a int, b int, c int, primary key(a), key idx(b))")
	tk.MustExec("insert into t values (1,1,1),(2,1,2),(3,1,3),(4,2,4),(5,2,5),(6,2,6),(7,3,7),(8,3,8),(9,3,9),(10,10,10),(11,11,11),(12,12,12)")

	h := dom.StatsHandle()
	is := dom.InfoSchema()
	table, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	optsQuery := fmt.Sprintf("select sample_num,sample_rate,buckets,topn,column_choice from mysql.analyze_options where table_id = %d", tableInfo.ID)
	loadStats := func() *statistics.Table {
		tk.MustQuery("select * from t where a > 1 and b > 1 and c > 1")
		require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
		return h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	}
	hasAdaptiveSampleRateNote := func() bool {
		for _, row := range tk.MustQuery("show warnings").Rows() {
			if strings.Contains(fmt.Sprintf("%v", row[2]), "auto adjusted sample rate") {
				return true
			}
		}
		return false
	}

	// Pin all four persisted numeric options. 100000 samples covers all rows, so
	// the sample set is deterministic.
	tk.MustExec("analyze table t all columns with 2 buckets, 1 topn, 100000 samples")
	require.False(t, hasAdaptiveSampleRateNote())
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 2 1 ALL"))
	tbl := loadStats()
	require.Equal(t, 2, len(tbl.GetCol(tableInfo.Columns[0].ID).Buckets))
	require.Equal(t, 1, len(tbl.GetCol(tableInfo.Columns[1].ID).TopN.TopN))

	// WITH DEFAULT BUCKETS resets only the bucket option: the current run uses
	// the system default and the persisted field is cleared, other options are kept.
	tk.MustExec("analyze table t with default buckets")
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 0 1 ALL"))
	tbl = loadStats()
	require.Greater(t, len(tbl.GetCol(tableInfo.Columns[0].ID).Buckets), 2)

	// After the reset, later analyzes follow tidb_analyze_default_num_buckets again.
	tk.MustExec("set global tidb_analyze_default_num_buckets = 3")
	tk.MustExec("analyze table t")
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 0 1 ALL"))
	tbl = loadStats()
	require.Equal(t, 3, len(tbl.GetCol(tableInfo.Columns[0].ID).Buckets))

	// TOPN 0 is a pinned value that disables TopN collection, not a reset: it
	// persists as 0, which is distinct from the -1 that means unset. This is why
	// no literal can express a reset for TOPN and DEFAULT is needed.
	tk.MustExec("analyze table t with 0 topn")
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 0 0 ALL"))
	tbl = loadStats()
	require.Nil(t, tbl.GetCol(tableInfo.Columns[1].ID).TopN)

	// A later plain analyze keeps following the pinned 0 rather than the default.
	tk.MustExec("analyze table t")
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 0 0 ALL"))
	tbl = loadStats()
	require.Nil(t, tbl.GetCol(tableInfo.Columns[1].ID).TopN)

	// WITH DEFAULT TOPN clears the persisted topn (-1 means unset).
	tk.MustExec("analyze table t with default topn")
	tk.MustQuery(optsQuery).Check(testkit.Rows("100000 -1 0 -1 ALL"))
	tbl = loadStats()
	require.Greater(t, len(tbl.GetCol(tableInfo.Columns[1].ID).TopN.TopN), 1)

	// Switch from a fixed sample num back to a sample rate, the motivating
	// example from the issue.
	tk.MustExec("analyze table t with default samples, 1 samplerate")
	require.False(t, hasAdaptiveSampleRateNote())
	tk.MustQuery(optsQuery).Check(testkit.Rows("0 1 0 -1 ALL"))

	// WITH DEFAULT SAMPLERATE returns to adaptive sampling: the run logs the
	// auto adjusted sample rate note and the persisted field is cleared.
	tk.MustExec("analyze table t with default samplerate")
	require.True(t, hasAdaptiveSampleRateNote())
	tk.MustQuery(optsQuery).Check(testkit.Rows("0 -1 0 -1 ALL"))

	// A plain analyze keeps everything unset and still follows the defaults.
	tk.MustExec("analyze table t")
	require.True(t, hasAdaptiveSampleRateNote())
	tk.MustQuery(optsQuery).Check(testkit.Rows("0 -1 0 -1 ALL"))

	// NDVRATE persists like SAMPLERATE. A zero threshold makes a run read every
	// row but keeps the saved rate; 1 pins full input and DEFAULT clears it. The
	// saved SAMPLERATE keeps TopN and histograms of this tiny table from taking
	// every row, which would raise the NDV rate to 1.
	tk.MustExec("set global tidb_analyze_sampled_ndv_threshold = 1")
	ndvQuery := fmt.Sprintf("select ndv_rate from mysql.analyze_options where table_id = %d", tableInfo.ID)
	lastRunSampled := "select job_info like '%0.5 ndvrate%' from mysql.analyze_jobs where table_name = 't' order by id desc limit 1"
	tk.MustExec("analyze table t with 0.5 NDVRATE, 0.5 SAMPLERATE")
	tk.MustQuery(ndvQuery).Check(testkit.Rows("0.5"))
	tk.MustExec("analyze table t")
	tk.MustQuery(lastRunSampled).Check(testkit.Rows("1"))
	tk.MustExec("set global tidb_analyze_sampled_ndv_threshold = 0")
	tk.MustExec("analyze table t")
	tk.MustQuery(lastRunSampled).Check(testkit.Rows("0"))
	tk.MustQuery(ndvQuery).Check(testkit.Rows("0.5"))
	tk.MustExec("set global tidb_analyze_sampled_ndv_threshold = 1")
	tk.MustExec("analyze table t with 1 NDVRATE")
	tk.MustQuery(ndvQuery).Check(testkit.Rows("1"))
	tk.MustExec("analyze table t with default NDVRATE, default SAMPLERATE")
	tk.MustQuery(ndvQuery).Check(testkit.Rows("-1"))

	// With persistence off there is no saved value to reset, so DEFAULT only
	// means "use the system default for this run": it is accepted, the run
	// follows tidb_analyze_default_num_buckets, and the persisted row that an
	// earlier analyze wrote is left untouched rather than cleared.
	tk.MustExec("analyze table t all columns with 2 buckets")
	tk.MustQuery(optsQuery).Check(testkit.Rows("0 -1 2 -1 ALL"))
	tk.MustExec("set global tidb_persist_analyze_options = false")
	tk.MustExec("analyze table t all columns with default buckets")
	tk.MustQuery(optsQuery).Check(testkit.Rows("0 -1 2 -1 ALL"))
	tbl = loadStats()
	require.Equal(t, 3, len(tbl.GetCol(tableInfo.Columns[0].ID).Buckets))
}

// TestAnalyzeWithDefaultResetsPartitionOptions tests the partition semantics of
// ANALYZE ... WITH DEFAULT <option>: a partition-level reset drops only that
// partition's own persisted value, so the partition immediately follows the
// table-level saved value again if one exists, otherwise the system default.
// A whole-table reset clears the table row and all partition rows. In dynamic
// prune mode a partition-level DEFAULT is ignored like other options.
// See https://github.com/pingcap/tidb/issues/69853
func TestAnalyzeWithDefaultResetsPartitionOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	originalVal := tk.MustQuery("select @@tidb_persist_analyze_options").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_persist_analyze_options = %v", originalVal))
	}()
	tk.MustExec("set global tidb_persist_analyze_options = true")

	tk.MustExec("use test")
	tk.MustExec("set @@session.tidb_analyze_version = 2")
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'static'")
	tk.MustExec(`create table t (a int, b int, primary key(a), key idx(b))
partition by range (a) (
	partition p0 values less than (10),
	partition p1 values less than (20)
)`)
	tk.MustExec("insert into t values (1,1),(2,1),(3,1),(4,2),(5,2),(6,2),(7,7),(8,8),(9,9),(10,10),(11,11),(12,12),(13,13),(14,14)")

	h := dom.StatsHandle()
	is := dom.InfoSchema()
	table, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := table.Meta()
	pi := tableInfo.GetPartitionInfo()
	require.NotNil(t, pi)
	p0ID := pi.Definitions[0].ID
	p1ID := pi.Definitions[1].ID
	optsFor := func(id int64) *testkit.Result {
		return tk.MustQuery(fmt.Sprintf("select buckets,topn from mysql.analyze_options where table_id = %d", id))
	}
	p0Buckets := func() int {
		p0 := h.GetPhysicalTableStats(p0ID, tableInfo)
		return len(p0.GetCol(tableInfo.Columns[0].ID).Buckets)
	}

	// Pin table-level options: the table row and both partition rows are saved.
	tk.MustExec("analyze table t with 2 buckets, 1 topn")
	optsFor(tableInfo.ID).Check(testkit.Rows("2 1"))
	optsFor(p0ID).Check(testkit.Rows("2 1"))
	optsFor(p1ID).Check(testkit.Rows("2 1"))
	require.Equal(t, 2, p0Buckets())

	// Pin a partition-level override on p0.
	tk.MustExec("analyze table t partition p0 with 3 buckets")
	optsFor(tableInfo.ID).Check(testkit.Rows("2 1"))
	optsFor(p0ID).Check(testkit.Rows("3 1"))
	require.Equal(t, 3, p0Buckets())

	// A partition-level reset drops only p0's override: the run immediately
	// follows the table-level saved value again, which is re-materialized into
	// p0's row; the table row and other partitions are untouched.
	tk.MustExec("analyze table t partition p0 with default buckets")
	optsFor(tableInfo.ID).Check(testkit.Rows("2 1"))
	optsFor(p0ID).Check(testkit.Rows("2 1"))
	optsFor(p1ID).Check(testkit.Rows("2 1"))
	require.Equal(t, 2, p0Buckets())

	// A whole-table reset clears the field on the table row and all partition rows.
	tk.MustExec("analyze table t with default buckets")
	optsFor(tableInfo.ID).Check(testkit.Rows("0 1"))
	optsFor(p0ID).Check(testkit.Rows("0 1"))
	optsFor(p1ID).Check(testkit.Rows("0 1"))
	require.Greater(t, p0Buckets(), 3)

	// With no table-level saved value, a partition-level reset falls back to
	// the system default.
	tk.MustExec("analyze table t partition p0 with 3 buckets")
	optsFor(p0ID).Check(testkit.Rows("3 1"))
	require.Equal(t, 3, p0Buckets())
	tk.MustExec("analyze table t partition p0 with default buckets")
	optsFor(tableInfo.ID).Check(testkit.Rows("0 1"))
	optsFor(p0ID).Check(testkit.Rows("0 1"))
	require.Greater(t, p0Buckets(), 3)

	// In dynamic prune mode a partition-level DEFAULT is ignored with the same
	// warning as other options, and nothing is cleared.
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("analyze table t partition p0 with default topn")
	ignoreWarningFound := false
	for _, row := range tk.MustQuery("show warnings").Rows() {
		if strings.Contains(fmt.Sprintf("%v", row[2]), "Ignore columns and options when analyze partition in dynamic mode") {
			ignoreWarningFound = true
		}
	}
	require.True(t, ignoreWarningFound)
	optsFor(tableInfo.ID).Check(testkit.Rows("0 1"))

	// A whole-table DEFAULT in dynamic mode must clear old partition overrides
	// too. Otherwise they become effective again after switching back to static
	// pruning.
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'static'")
	tk.MustExec("analyze table t partition p0 with 3 buckets")
	optsFor(p0ID).Check(testkit.Rows("3 1"))
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'dynamic'")
	tk.MustExec("analyze table t with default buckets")
	optsFor(tableInfo.ID).Check(testkit.Rows("0 1"))
	optsFor(p0ID).Check(testkit.Rows("0 1"))
	tk.MustExec("set @@session.tidb_partition_prune_mode = 'static'")
	tk.MustExec("analyze table t partition p0")
	require.Greater(t, p0Buckets(), 3)
}

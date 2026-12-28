// Copyright 2020 PingCAP, Inc.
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

package infoschema

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestInspectionTables(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	instances := []string{
		"pd,127.0.0.1:11080,127.0.0.1:10080,mock-version,mock-githash,0",
		"tidb,127.0.0.1:11080,127.0.0.1:10080,mock-version,mock-githash,1001",
		"tikv,127.0.0.1:11080,127.0.0.1:10080,mock-version,mock-githash,0",
		"tiproxy,127.0.0.1:6000,127.0.0.1:3380,mock-version,mock-githash,0",
		"ticdc,127.0.0.1:8300,127.0.0.1:8301,mock-version,mock-githash,0",
		"tso,127.0.0.1:3379,127.0.0.1:3379,mock-version,mock-githash,0",
		"scheduling,127.0.0.1:4379,127.0.0.1:4379,mock-version,mock-githash,0",
	}
	fpName := "github.com/pingcap/tidb/pkg/infoschema/mockClusterInfo"
	fpExpr := `return("` + strings.Join(instances, ";") + `")`
	require.NoError(t, failpoint.Enable(fpName, fpExpr))
	defer func() { require.NoError(t, failpoint.Disable(fpName)) }()

	tk.MustQuery("select type, instance, status_address, version, git_hash, server_id from information_schema.cluster_info").Check(testkit.Rows(
		"pd 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tidb 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 1001",
		"tikv 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tiproxy 127.0.0.1:6000 127.0.0.1:3380 mock-version mock-githash 0",
		"ticdc 127.0.0.1:8300 127.0.0.1:8301 mock-version mock-githash 0",
		"tso 127.0.0.1:3379 127.0.0.1:3379 mock-version mock-githash 0",
		"scheduling 127.0.0.1:4379 127.0.0.1:4379 mock-version mock-githash 0",
	))

	// enable inspection mode
	inspectionTableCache := map[string]variable.TableSnapshot{}
	tk.Session().GetSessionVars().InspectionTableCache = inspectionTableCache
	tk.MustQuery("select type, instance, status_address, version, git_hash, server_id from information_schema.cluster_info").Check(testkit.Rows(
		"pd 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tidb 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 1001",
		"tikv 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tiproxy 127.0.0.1:6000 127.0.0.1:3380 mock-version mock-githash 0",
		"ticdc 127.0.0.1:8300 127.0.0.1:8301 mock-version mock-githash 0",
		"tso 127.0.0.1:3379 127.0.0.1:3379 mock-version mock-githash 0",
		"scheduling 127.0.0.1:4379 127.0.0.1:4379 mock-version mock-githash 0",
	))
	require.NoError(t, inspectionTableCache["cluster_info"].Err)
	require.Len(t, inspectionTableCache["cluster_info"].Rows, 7)

	// check whether is obtain data from cache at the next time
	inspectionTableCache["cluster_info"].Rows[0][0].SetString("modified-pd", mysql.DefaultCollationName)
	tk.MustQuery("select type, instance, status_address, version, git_hash, server_id from information_schema.cluster_info").Check(testkit.Rows(
		"modified-pd 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tidb 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 1001",
		"tikv 127.0.0.1:11080 127.0.0.1:10080 mock-version mock-githash 0",
		"tiproxy 127.0.0.1:6000 127.0.0.1:3380 mock-version mock-githash 0",
		"ticdc 127.0.0.1:8300 127.0.0.1:8301 mock-version mock-githash 0",
		"tso 127.0.0.1:3379 127.0.0.1:3379 mock-version mock-githash 0",
		"scheduling 127.0.0.1:4379 127.0.0.1:4379 mock-version mock-githash 0",
	))
	tk.Session().GetSessionVars().InspectionTableCache = nil
}

func TestUserPrivileges(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// test the privilege of new user for information_schema.table_constraints
	tk.MustExec("create user constraints_tester")
	constraintsTester := testkit.NewTestKit(t, store)
	constraintsTester.MustExec("use information_schema")
	require.NoError(t, constraintsTester.Session().Auth(&auth.UserIdentity{
		Username: "constraints_tester",
		Hostname: "127.0.0.1",
	}, nil, nil, nil))
	constraintsTester.MustQuery("select * from information_schema.TABLE_CONSTRAINTS WHERE TABLE_NAME != 'CLUSTER_SLOW_QUERY';").Check([][]any{})

	// test the privilege of user with privilege of mysql.gc_delete_range for information_schema.table_constraints
	tk.MustExec("CREATE ROLE r_gc_delete_range ;")
	tk.MustExec("GRANT ALL PRIVILEGES ON mysql.gc_delete_range TO r_gc_delete_range;")
	tk.MustExec("GRANT r_gc_delete_range TO constraints_tester;")
	constraintsTester.MustExec("set role r_gc_delete_range")
	rows := constraintsTester.MustQuery("select * from information_schema.TABLE_CONSTRAINTS where TABLE_NAME='gc_delete_range';").Rows()
	require.Greater(t, len(rows), 0)
	constraintsTester.MustQuery("select * from information_schema.TABLE_CONSTRAINTS where TABLE_NAME='tables_priv';").Check([][]any{})

	// test the privilege of new user for information_schema
	tk.MustExec("create user tester1")
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use information_schema")
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{
		Username: "tester1",
		Hostname: "127.0.0.1",
	}, nil, nil, nil))
	tk1.MustQuery("select * from information_schema.STATISTICS WHERE TABLE_NAME != 'CLUSTER_SLOW_QUERY';").Check([][]any{})

	// test the privilege of user with some privilege for information_schema
	tk.MustExec("create user tester2")
	tk.MustExec("CREATE ROLE r_columns_priv;")
	tk.MustExec("GRANT ALL PRIVILEGES ON mysql.columns_priv TO r_columns_priv;")
	tk.MustExec("GRANT r_columns_priv TO tester2;")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use information_schema")
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{
		Username: "tester2",
		Hostname: "127.0.0.1",
	}, nil, nil, nil))
	tk2.MustExec("set role r_columns_priv")
	rows = tk2.MustQuery("select * from information_schema.STATISTICS where TABLE_NAME='columns_priv' and COLUMN_NAME='Host';").Rows()
	require.Greater(t, len(rows), 0)
	tk2.MustQuery("select * from information_schema.STATISTICS where TABLE_NAME='tables_priv' and COLUMN_NAME='Host';").Check(
		[][]any{})

	// test the privilege of user with all privilege for information_schema
	tk.MustExec("create user tester3")
	tk.MustExec("CREATE ROLE r_all_priv;")
	tk.MustExec("GRANT ALL PRIVILEGES ON mysql.* TO r_all_priv;")
	tk.MustExec("GRANT r_all_priv TO tester3;")
	tk3 := testkit.NewTestKit(t, store)
	tk3.MustExec("use information_schema")
	require.NoError(t, tk3.Session().Auth(&auth.UserIdentity{
		Username: "tester3",
		Hostname: "127.0.0.1",
	}, nil, nil, nil))
	tk3.MustExec("set role r_all_priv")
	rows = tk3.MustQuery("select * from information_schema.STATISTICS where TABLE_NAME='columns_priv' and COLUMN_NAME='Host';").Rows()
	require.Greater(t, len(rows), 0)
	rows = tk3.MustQuery("select * from information_schema.STATISTICS where TABLE_NAME='tables_priv' and COLUMN_NAME='Host';").Rows()
	require.Greater(t, len(rows), 0)
}

func TestDataForTableStatsField(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	h := dom.StatsHandle()
	h.ClearForTest()
	is := dom.InfoSchema()
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (c int, d int, e char(5), index idx(e))")
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("0 0 0 0"))
	tk.MustExec(`insert into t(c, d, e) values(1, 2, "c"), (2, 3, "d"), (3, 4, "e")`)
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("3 16 48 0"))
	tk.MustExec(`insert into t(c, d, e) values(4, 5, "f")`)
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("4 16 64 0"))
	tk.MustExec("delete from t where c >= 3")
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("2 16 32 0"))
	tk.MustExec("delete from t where c=3")
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("2 16 32 0"))
	tk.MustExec("analyze table t all columns")
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("2 18 36 4"))

	// Test partition table.
	tk.MustExec("drop table if exists t")
	tk.MustExec(`CREATE TABLE t (a int, b int, c varchar(5), primary key(a), index idx(c)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (6), PARTITION p1 VALUES LESS THAN (11), PARTITION p2 VALUES LESS THAN (16))`)
	err = statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec(`insert into t(a, b, c) values(1, 2, "c"), (7, 3, "d"), (12, 4, "e")`)
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("3 16 48 0"))
	tk.MustExec("analyze table t all columns")
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t'").Check(
		testkit.Rows("3 18 54 6"))
}

func TestPartitionsTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	h := dom.StatsHandle()
	h.ClearForTest()
	is := dom.InfoSchema()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test;")
	testkit.WithPruneMode(tk, variable.Static, func() {
		tk.MustExec("DROP TABLE IF EXISTS `test_partitions`;")
		tk.MustExec(`CREATE TABLE test_partitions (a int, b int, c varchar(5), primary key(a), index idx(c)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (6), PARTITION p1 VALUES LESS THAN (11), PARTITION p2 VALUES LESS THAN (16));`)
		err := statstestutil.HandleNextDDLEventWithTxn(h)
		require.NoError(t, err)
		tk.MustExec(`insert into test_partitions(a, b, c) values(1, 2, "c"), (7, 3, "d"), (12, 4, "e");`)

		tk.MustQuery("select PARTITION_NAME, PARTITION_DESCRIPTION from information_schema.PARTITIONS where table_name='test_partitions';").Check(
			testkit.Rows("p0 6", "p1 11", "p2 16"))
		pid := tk.MustQuery("select TIDB_PARTITION_ID from information_schema.PARTITIONS where table_name='test_partitions' and partition_name='p1';").Rows()[0][0]
		tk.MustQuery(fmt.Sprintf("select TABLE_NAME, PARTITION_NAME, TIDB_PARTITION_ID from information_schema.PARTITIONS where TIDB_PARTITION_ID=%v;", pid)).Check(
			testkit.Rows(fmt.Sprintf("test_partitions p1 %v", pid)),
		)

		tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.PARTITIONS where table_name='test_partitions';").Check(
			testkit.Rows(
				"0 0 0 0",
				"0 0 0 0",
				"0 0 0 0",
			),
		)
		tk.MustExec("flush stats_delta *.*")
		require.NoError(t, h.Cache().Update(context.Background(), is))
		tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.PARTITIONS where table_name='test_partitions';").Check(
			testkit.Rows(
				"1 16 16 0",
				"1 16 16 0",
				"1 16 16 0",
			),
		)
	})

	// Test for table has no partitions.
	tk.MustExec("DROP TABLE IF EXISTS `test_partitions_1`;")
	tk.MustExec(`CREATE TABLE test_partitions_1 (a int, b int, c varchar(5), primary key(a), index idx(c));`)
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec(`insert into test_partitions_1(a, b, c) values(1, 2, "c"), (7, 3, "d"), (12, 4, "e");`)
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	tk.MustQuery("select PARTITION_NAME, TABLE_ROWS, AVG_ROW_LENGTH, DATA_LENGTH, INDEX_LENGTH from information_schema.PARTITIONS where table_name='test_partitions_1';").Check(
		testkit.Rows("<nil> 3 16 48 0"))

	tk.MustExec("DROP TABLE IF EXISTS `test_partitions`;")
	tk.MustExec(`CREATE TABLE test_partitions1 (id int, b int, c varchar(5), primary key(id), index idx(c)) PARTITION BY RANGE COLUMNS(id) (PARTITION p0 VALUES LESS THAN (6), PARTITION p1 VALUES LESS THAN (11), PARTITION p2 VALUES LESS THAN (16));`)
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions1';").Check(testkit.Rows("p0 RANGE COLUMNS `id`", "p1 RANGE COLUMNS `id`", "p2 RANGE COLUMNS `id`"))
	tk.MustExec("DROP TABLE test_partitions1")

	tk.MustExec(`CREATE TABLE test_partitions (id int, b int, c varchar(5), primary key(id,b), index idx(c)) PARTITION BY RANGE COLUMNS(id,b) (PARTITION p0 VALUES LESS THAN (6,1), PARTITION p1 VALUES LESS THAN (11,9), PARTITION p2 VALUES LESS THAN (16,MAXVALUE))`)
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions';").Check(testkit.Rows("p0 RANGE COLUMNS `id`,`b`", "p1 RANGE COLUMNS `id`,`b`", "p2 RANGE COLUMNS `id`,`b`"))
	tk.MustExec("DROP TABLE test_partitions")

	tk.MustExec(`create table test_partitions (a varchar(255), b int, c datetime) partition by list columns (b,a) (partition p0 values in ((1,"1"), (3,"3")), partition p1 values in ((2, "2")))`)
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions'").Check(testkit.Rows("p0 LIST COLUMNS `b`,`a`", "p1 LIST COLUMNS `b`,`a`"))
	tk.MustExec("drop table test_partitions")

	tk.MustExec("create table test_partitions (a varchar(3)) partition by list columns (a) (partition p0 values in ('1'), partition p1 values in ('2'))")
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions'").Check(testkit.Rows("p0 LIST COLUMNS `a`", "p1 LIST COLUMNS `a`"))
	tk.MustExec("drop table test_partitions")

	tk.MustExec("create table test_partitions (a int) partition by list (a) (partition p0 values in (1), partition p1 values in (2));")
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions';").Check(testkit.Rows("p0 LIST `a`", "p1 LIST `a`"))
	tk.MustExec("drop table test_partitions")

	tk.MustExec("create table test_partitions (a date) partition by list (year(a)) (partition p0 values in (1), partition p1 values in (2));")
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions';").Check(testkit.Rows("p0 LIST YEAR(`a`)", "p1 LIST YEAR(`a`)"))
	tk.MustExec("drop table test_partitions")

	tk.MustExec("create table test_partitions (a bigint, b date) partition by list columns (a,b) (partition p0 values in ((1,'2020-09-28'),(1,'2020-09-29')));")
	tk.MustQuery("select PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION from information_schema.partitions where table_name = 'test_partitions';").Check(testkit.Rows("p0 LIST COLUMNS `a`,`b`"))
	pid, err := strconv.Atoi(tk.MustQuery("select TIDB_PARTITION_ID from information_schema.partitions where table_name = 'test_partitions';").Rows()[0][0].(string))
	require.NoError(t, err)
	require.Greater(t, pid, 0)
	tk.MustExec("drop table test_partitions")
}

// TestTableRowsOnlySkipsColumnLengthRead checks which stats system tables are
// read when querying row count and size related columns from
// information_schema.tables and information_schema.partitions. Querying only
// TABLE_ROWS must not scan mysql.stats_histograms, which can be very expensive
// on clusters with many tables. See issue #69818.
func TestTableRowsOnlySkipsColumnLengthRead(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	h := dom.StatsHandle()
	tk := testkit.NewTestKit(t, store)

	// Count reads of mysql.stats_histograms. The row counts and column sizes
	// below are populated by analyze, which writes directly to the mysql stats
	// tables read here, so no stats-handle refresh is needed for the assertions.
	var colLengthReads atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/statistics/handle/storage/getColLengthTables",
		func() { colLengthReads.Add(1) })

	tk.MustExec("use test")
	tk.MustExec("create table t_rows (a int, b int, c varchar(5), primary key(a), index idx(c))")
	require.NoError(t, statstestutil.HandleNextDDLEventWithTxn(h))
	tk.MustExec("create table t_rows_part (a int, b varchar(5), unique key ub(b) global, key ia(a))" +
		" partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
	require.NoError(t, statstestutil.HandleNextDDLEventWithTxn(h))
	tk.MustExec(`insert into t_rows values (1, 2, "c"), (2, 3, "d"), (3, 4, "e")`)
	tk.MustExec(`insert into t_rows_part values (1, "a"), (12, "bb")`)
	// Analyze so that the varchar columns get a non-zero tot_col_size in
	// mysql.stats_histograms and the size columns below really depend on it.
	tk.MustExec("analyze table t_rows all columns")
	tk.MustExec("analyze table t_rows_part all columns")

	// Only TABLE_ROWS is requested: mysql.stats_histograms must not be read.
	base := colLengthReads.Load()
	tk.MustQuery("select table_rows from information_schema.tables where table_name='t_rows'").Check(
		testkit.Rows("3"))
	tk.MustQuery("select table_rows from information_schema.tables where table_name='t_rows_part'").Check(
		testkit.Rows("2"))
	tk.MustQuery("select partition_name, table_rows from information_schema.partitions where table_name='t_rows_part'").Check(
		testkit.Rows("p0 1", "p1 1"))
	require.Equal(t, base, colLengthReads.Load())

	// Size related columns are requested: mysql.stats_histograms is read and
	// the results are correct even though the previous queries only refreshed
	// the row counts.
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t_rows'").Check(
		testkit.Rows("3 18 54 6"))
	// INDEX_LENGTH of the partitioned table includes the global index length,
	// which is calculated on the table level. See issue #54173.
	tk.MustQuery("select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name='t_rows_part'").Check(
		testkit.Rows("2 10 21 21"))
	afterTables := colLengthReads.Load()
	require.Greater(t, afterTables, base)
	tk.MustQuery("select partition_name, table_rows, data_length, index_length from information_schema.partitions where table_name='t_rows_part'").Check(
		testkit.Rows("p0 1 10 8", "p1 1 11 8"))
	require.Greater(t, colLengthReads.Load(), afterTables)
}

func TestForAnalyzeStatus(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	analyzeStatusTable := "CREATE TABLE `ANALYZE_STATUS` (\n" +
		"  `TABLE_SCHEMA` varchar(64) DEFAULT NULL,\n" +
		"  `TABLE_NAME` varchar(64) DEFAULT NULL,\n" +
		"  `PARTITION_NAME` varchar(64) DEFAULT NULL,\n" +
		"  `JOB_INFO` longtext DEFAULT NULL,\n" +
		"  `PROCESSED_ROWS` bigint(21) unsigned DEFAULT NULL,\n" +
		"  `START_TIME` datetime DEFAULT NULL,\n" +
		"  `END_TIME` datetime DEFAULT NULL,\n" +
		"  `STATE` varchar(64) DEFAULT NULL,\n" +
		"  `FAIL_REASON` longtext DEFAULT NULL,\n" +
		"  `INSTANCE` varchar(512) DEFAULT NULL,\n" +
		"  `PROCESS_ID` bigint(21) unsigned DEFAULT NULL,\n" +
		"  `REMAINING_SECONDS` varchar(512) DEFAULT NULL,\n" +
		"  `PROGRESS` double(22,6) DEFAULT NULL,\n" +
		"  `ESTIMATED_TOTAL_ROWS` bigint(21) unsigned DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	tk.MustQuery("show create table information_schema.analyze_status").Check(testkit.Rows("ANALYZE_STATUS " + analyzeStatusTable))
	tk.MustExec("delete from mysql.analyze_jobs")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists analyze_test")
	tk.MustExec("create table analyze_test (a int, b int, index idx(a))")
	tk.MustExec("insert into analyze_test values (1,2),(3,4)")

	tk.MustQuery("select distinct TABLE_NAME from information_schema.analyze_status where TABLE_NAME='analyze_test'").Check([][]any{})
	tk.MustExec("analyze table analyze_test all columns")
	tk.MustQuery("select distinct TABLE_NAME from information_schema.analyze_status where TABLE_NAME='analyze_test'").Check(testkit.Rows("analyze_test"))

	// test the privilege of new user for information_schema.analyze_status
	tk.MustExec("create user analyze_tester")
	analyzeTester := testkit.NewTestKit(t, store)
	analyzeTester.MustExec("use information_schema")
	require.NoError(t, analyzeTester.Session().Auth(&auth.UserIdentity{
		Username: "analyze_tester",
		Hostname: "127.0.0.1",
	}, nil, nil, nil))
	analyzeTester.MustQuery("show analyze status").Check([][]any{})
	analyzeTester.MustQuery("select * from information_schema.ANALYZE_STATUS;").Check([][]any{})

	// test the privilege of user with privilege of test.t1 for information_schema.analyze_status
	tk.MustExec("create table t1 (a int, b int, index idx(a))")
	tk.MustExec("insert into t1 values (1,2),(3,4)")
	tk.MustExec("analyze table t1 all columns")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1105 Analyze use auto adjusted sample rate 1.000000 for table test.t1, reason to use this rate is \"use min(1, 110000/10000) as the sample-rate=1\"")) // 1 note.
	require.NoError(t, dom.StatsHandle().Storage().LoadNeededHistograms(dom.InfoSchema()))
	tk.MustExec("CREATE ROLE r_t1 ;")
	tk.MustExec("GRANT ALL PRIVILEGES ON test.t1 TO r_t1;")
	tk.MustExec("GRANT r_t1 TO analyze_tester;")
	analyzeTester.MustExec("set role r_t1")
	rows := tk.MustQuery("select * from information_schema.analyze_status where TABLE_NAME='t1'").Sort().Rows()
	require.Greater(t, len(rows), 0)
	for _, row := range rows {
		require.Len(t, row, 14) // test length of row
		// test `End_time` field
		str, ok := row[6].(string)
		require.True(t, ok)
		_, err := time.Parse(time.DateTime, str)
		require.NoError(t, err)
	}
	rows2 := tk.MustQuery("show analyze status where TABLE_NAME='t1'").Sort().Rows()
	require.Equal(t, len(rows), len(rows2))
	for i, row := range rows {
		for j, r := range row {
			require.Equal(t, r, rows2[i][j])
		}
	}
}

func TestForServersInfo(t *testing.T) {
	globalCfg := config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(globalCfg)
	})
	newCfg := *globalCfg
	newCfg.Labels = map[string]string{"dc": "dc1"}
	config.StoreGlobalConfig(&newCfg)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	ctx := context.Background()
	sql := "select * from information_schema.TIDB_SERVERS_INFO"
	comment := fmt.Sprintf("sql:%s", sql)
	rs, err := tk.ExecWithContext(ctx, sql)
	require.NoError(t, err)
	require.NotNil(t, rs)
	fields := rs.Fields()
	require.Len(t, fields, 8)
	require.Equal(t, fields[0].ColumnAsName.L, "ddl_id")
	require.Equal(t, fields[1].ColumnAsName.L, "ip")
	require.Equal(t, fields[2].ColumnAsName.L, "port")
	require.Equal(t, fields[3].ColumnAsName.L, "status_port")
	require.Equal(t, fields[4].ColumnAsName.L, "lease")
	require.Equal(t, fields[5].ColumnAsName.L, "version")
	require.Equal(t, fields[6].ColumnAsName.L, "git_hash")
	require.Equal(t, fields[7].ColumnAsName.L, "labels")

	res := tk.ResultSetToResultWithCtx(ctx, rs, comment)
	rows := res.Rows()
	require.Len(t, rows, 1)
	require.Len(t, rows[0], 8)

	info, err := infosync.GetServerInfo()
	require.NoError(t, err)
	require.NotNil(t, info)
	require.Equal(t, info.ID, rows[0][0])
	require.Equal(t, info.IP, rows[0][1])
	require.Equal(t, strconv.FormatInt(int64(info.Port), 10), rows[0][2])
	require.Equal(t, strconv.FormatInt(int64(info.StatusPort), 10), rows[0][3])
	require.Equal(t, info.Lease, rows[0][4])
	require.Equal(t, info.Version, rows[0][5])
	require.Equal(t, info.GitHash, rows[0][6])
	require.Equal(t, "dc=dc1", rows[0][7])
}

func TestTablesTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	type tableMeta struct {
		schema string
		table  string
		id     string
	}
	toString := func(tm *tableMeta) string {
		return fmt.Sprintf("%s %s %s", tm.schema, tm.table, tm.id)
	}

	// prepare data
	tableMetas := []*tableMeta{}
	schemaNames := []string{"db1", "db2"}
	tableNames := []string{"t1", "t2"}
	tk.MustExec("create database db1")
	tk.MustExec("create database db2")
	for _, schemaName := range schemaNames {
		for _, tableName := range tableNames {
			tk.MustExec(fmt.Sprintf("create table %s.%s (a int)", schemaName, tableName))
			res := tk.MustQuery(fmt.Sprintf("select tidb_table_id from information_schema.tables where table_schema = '%s' and table_name = '%s'", schemaName, tableName))
			// [db1 t1 id0, db1 t2 id1, db2 t1 id2, db2 t2 id3]
			tableMetas = append(tableMetas, &tableMeta{schema: schemaName, table: tableName, id: res.String()})
		}
	}

	// test table mode
	tk.MustQuery(`select tidb_table_mode from information_schema.tables where table_schema = 'db1' and
		table_name = 't1'`).Check(testkit.Rows("Normal"))

	// Predicates are extracted in CNF, so we separate the test cases by the number of disjunctions in the predicate.

	// predicate covers one disjunction
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where table_schema = 'db1'`).Sort().Check(testkit.Rows(toString(tableMetas[0]), toString(tableMetas[1])))
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where table_name = 't2'`).Sort().Check(testkit.Rows(toString(tableMetas[1]), toString(tableMetas[3])))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where tidb_table_id = %s", tableMetas[2].id)).Check(
		testkit.Rows(toString(tableMetas[2])))

	// cover two disjunctions
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where table_schema = 'db1' and table_name = 't2'`).Check(testkit.Rows(toString(tableMetas[1])))
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where table_schema in ('db1', 'db2') and table_name = 't2'`).Sort().Check(testkit.Rows(toString(tableMetas[1]), toString(tableMetas[3])))
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where (table_schema = 'db1' or table_schema = 'db2' ) and table_name = 't2'`).Sort().Check(testkit.Rows(toString(tableMetas[1]), toString(tableMetas[3])))
	tk.MustQuery(`select table_schema, table_name, tidb_table_id from information_schema.tables
		where (table_schema = 'db1' or table_schema = 'db2' ) and table_name = 't3'`).Check(testkit.Rows())
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'db1' and tidb_table_id = %s", tableMetas[0].id)).Check(
		testkit.Rows(toString(tableMetas[0])))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_name = 't2' and tidb_table_id = %s", tableMetas[1].id)).Check(
		testkit.Rows(toString(tableMetas[1])))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'db2' and tidb_table_id = %s", tableMetas[1].id)).Check(
		testkit.Rows())

	// cover three disjunctions
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'db1' and table_name = 't1' and tidb_table_id = %s", tableMetas[0].id)).Check(
		testkit.Rows(toString(tableMetas[0])))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'db1' and table_name = 't1' and tidb_table_id = %s", tableMetas[1].id)).Check(
		testkit.Rows())
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'db1' and table_name = 't1' and tidb_table_id in (%s,%s)", tableMetas[0].id, tableMetas[1].id)).Check(
		testkit.Rows(toString(tableMetas[0])))

	selectTables, err := strconv.Atoi(tk.MustQuery("select count(*) from information_schema.tables where upper(table_name) = 'T1'").Rows()[0][0].(string))
	require.NoError(t, err)
	totalTables, err := strconv.Atoi(tk.MustQuery("select count(*) from information_schema.tables").Rows()[0][0].(string))
	require.NoError(t, err)
	remainTables, err := strconv.Atoi(tk.MustQuery("select count(*) from information_schema.tables where upper(table_name) != 'T1'").Rows()[0][0].(string))
	require.NoError(t, err)
	require.Equal(t, 2, selectTables)
	require.Equal(t, totalTables, remainTables+selectTables)

	tk.MustExec("create table test.`$a$a` (a int)")
	tk.MustQuery("select count(*) from information_schema.tables where table_name like '$a$%'").Check(testkit.Rows("1"))
}

func TestColumnTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tbl1(col_1 int primary key, col_2 int, col_4 int);")
	tk.MustExec("create table tbl2(col_1 int primary key, col_2 int, col_3 int);")
	tk.MustExec("create view view1 as select min(col_1), col_2, max(col_4) as max4 from tbl1 group by col_2;")

	tk.MustQuery("select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns where TABLE_SCHEMA = 'test';").Sort().Check(
		testkit.RowsWithSep("|",
			"test|tbl1|col_1",
			"test|tbl1|col_2",
			"test|tbl1|col_4",
			"test|tbl2|col_1",
			"test|tbl2|col_2",
			"test|tbl2|col_3",
			"test|view1|col_2",
			"test|view1|max4",
			"test|view1|min(col_1)"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns
				where TABLE_NAME = 'view1' or TABLE_NAME = 'tbl1'`).Check(
		testkit.RowsWithSep("|",
			"test|tbl1|col_1",
			"test|tbl1|col_2",
			"test|tbl1|col_4",
			"test|view1|min(col_1)",
			"test|view1|col_2",
			"test|view1|max4"))
	tk.MustQuery("select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns where COLUMN_NAME = \"col_2\";").Sort().Check(
		testkit.RowsWithSep("|",
			"test|tbl1|col_2",
			"test|tbl2|col_2",
			"test|view1|col_2"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'tbl2';`).Check(
		testkit.RowsWithSep("|",
			"test|tbl2|col_1",
			"test|tbl2|col_2",
			"test|tbl2|col_3"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns
				where TABLE_SCHEMA = 'test' and COLUMN_NAME = 'col_4'`).Check(
		testkit.RowsWithSep("|",
			"test|tbl1|col_4"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns
				where TABLE_NAME = 'view1' and COLUMN_NAME like 'm%%';`).Check(
		testkit.RowsWithSep("|",
			"test|view1|min(col_1)",
			"test|view1|max4"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.columns
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'tbl1' and COLUMN_NAME = 'col_2';`).Check(
		testkit.RowsWithSep("|",
			"test|tbl1|col_2"))
	tk.MustQuery(`select count(*) from information_schema.columns
				where TABLE_SCHEMA = 'test' and TABLE_NAME in ('tbl1', 'tbl2', 'view1');`).Check(
		testkit.RowsWithSep("|", "9"))
}

func TestIndexUsageTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table idt1(col_1 int primary key, col_2 int, index idx_1(col_1), index idx_2(col_2), index idx_3(col_1, col_2));")
	tk.MustExec("create table idt2(col_1 int primary key, col_2 int, index idx_1(col_1), index idx_2(col_2), index idx_4(col_2, col_1));")
	tk.MustExec("create table idt3(col_1 varchar(255) primary key);")
	tk.MustExec("create table idt4(col_1 varchar(255) primary key NONCLUSTERED);")
	tk.MustExec("create table idt5(col_1 int);")

	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test';`).Sort().Check(
		testkit.RowsWithSep("|",
			"test|idt1|PRIMARY",
			"test|idt1|idx_1",
			"test|idt1|idx_2",
			"test|idt1|idx_3",
			"test|idt2|PRIMARY",
			"test|idt2|idx_1",
			"test|idt2|idx_2",
			"test|idt2|idx_4",
			"test|idt3|PRIMARY",
			"test|idt4|PRIMARY"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage where TABLE_NAME = 'idt1'`).Sort().Check(
		testkit.RowsWithSep("|",
			"test|idt1|PRIMARY",
			"test|idt1|idx_1",
			"test|idt1|idx_2",
			"test|idt1|idx_3"))
	tk.MustQuery("select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage where INDEX_NAME = 'IDX_3'").Check(
		testkit.Rows())
	tk.MustQuery("select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage where INDEX_NAME = 'IDX_3' collate utf8mb4_general_ci").Check(
		testkit.RowsWithSep("|",
			"test|idt1|idx_3"))
	tk.MustQuery("select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage where INDEX_NAME = 'idx_3'").Check(
		testkit.RowsWithSep("|",
			"test|idt1|idx_3"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'idt1';`).Sort().Check(
		testkit.RowsWithSep("|",
			"test|idt1|PRIMARY",
			"test|idt1|idx_1",
			"test|idt1|idx_2",
			"test|idt1|idx_3"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test' and INDEX_NAME = 'idx_2';`).Sort().Check(
		testkit.RowsWithSep("|",
			"test|idt1|idx_2",
			"test|idt2|idx_2"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_NAME = 'idt1' and INDEX_NAME = 'idx_1';`).Check(
		testkit.RowsWithSep("|",
			"test|idt1|idx_1"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'idt2' and INDEX_NAME = 'idx_4';`).Check(
		testkit.RowsWithSep("|",
			"test|idt2|idx_4"))
	tk.MustQuery(`select count(*) from information_schema.tidb_index_usage
	where TABLE_SCHEMA = 'test' and TABLE_NAME in ('idt1', 'idt2');`).Check(
		testkit.RowsWithSep("|", "8"))

	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test1';`).Check(testkit.Rows())
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_NAME = 'idt3';`).Check(testkit.Rows("test idt3 PRIMARY"))
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where INDEX_NAME = 'IDX_5';`).Check(testkit.Rows())
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'idt0';`).Check(testkit.Rows())
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test1' and INDEX_NAME = 'idx_2';`).Check(testkit.Rows())
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_NAME = 'idt2' and INDEX_NAME = 'idx_3';`).Check(testkit.Rows())
	tk.MustQuery(`select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage
				where TABLE_SCHEMA = 'test' and TABLE_NAME = 'idt1' and INDEX_NAME = 'idx_4';`).Check(testkit.Rows())
}

// https://github.com/pingcap/tidb/issues/32459.
func TestJoinSystemTableContainsView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a timestamp, b int);")
	tk.MustExec("insert into t values (null, 100);")
	tk.MustExec("create view v as select * from t;")
	// This is used by grafana when TiDB is specified as the data source.
	// See https://github.com/grafana/grafana/blob/e86b6662a187c77656f72bef3b0022bf5ced8b98/public/app/plugins/datasource/mysql/meta_query.ts#L31
	for range 10 {
		tk.MustQueryWithContext(context.Background(), `
SELECT
    table_name as table_name,
    ( SELECT
        column_name as column_name
      FROM information_schema.columns c
      WHERE
        c.table_schema = t.table_schema AND
        c.table_name = t.table_name AND
        c.data_type IN ('timestamp', 'datetime')
      ORDER BY ordinal_position LIMIT 1
    ) AS time_column,
    ( SELECT
        column_name AS column_name
      FROM information_schema.columns c
      WHERE
        c.table_schema = t.table_schema AND
        c.table_name = t.table_name AND
        c.data_type IN('float', 'int', 'bigint')
      ORDER BY ordinal_position LIMIT 1
    ) AS value_column
  FROM information_schema.tables t
  WHERE
    t.table_schema = database() AND
    EXISTS
    ( SELECT 1
      FROM information_schema.columns c
      WHERE
        c.table_schema = t.table_schema AND
        c.table_name = t.table_name AND
        c.data_type IN ('timestamp', 'datetime')
    ) AND
    EXISTS
    ( SELECT 1
      FROM information_schema.columns c
      WHERE
        c.table_schema = t.table_schema AND
        c.table_name = t.table_name AND
        c.data_type IN('float', 'int', 'bigint')
    )
  LIMIT 1
;
`)
	}
}

// https://github.com/pingcap/tidb/issues/36426.
func TestShowColumnsWithSubQueryView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("set @@global.tidb_schema_cache_size = 0;")
	t.Cleanup(func() {
		tk.MustExec("set @@global.tidb_schema_cache_size = default;")
	})

	tk.MustExec("CREATE TABLE added (`id` int(11), `name` text, `some_date` timestamp);")
	tk.MustExec("CREATE TABLE incremental (`id` int(11), `name`text, `some_date` timestamp);")
	tk.MustExec("create view temp_view as (select * from `added` where id > (select max(id) from `incremental`));")
	// Show columns should not send coprocessor request to the storage.
	testfailpoint.Enable(t, "tikvclient/tikvStoreSendReqResult", `return("timeout")`)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/BuildDataSourceFailed", "panic")

	tk.MustQuery("show columns from temp_view;").Check(testkit.Rows(
		"id int(11) YES  <nil> ",
		"name text YES  <nil> ",
		"some_date timestamp YES  <nil> "))
	tk.MustQuery("select COLUMN_NAME from information_schema.columns where table_name = 'temp_view';").Check(testkit.Rows("id", "name", "some_date"))
}

// https://github.com/pingcap/tidb/issues/52350
func TestReferencedTableSchemaWithForeignKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test;")
	tk.MustExec("create database if not exists test2;")
	tk.MustExec("drop table if exists test.t1;")
	tk.MustExec("drop table if exists test2.t2;")
	tk.MustExec("create table test.t1(id int primary key);")
	tk.MustExec("create table test2.t2(i int, id int, foreign key (id) references test.t1(id));")

	tk.MustQuery(`SELECT column_name, referenced_column_name, referenced_table_name, table_schema, referenced_table_schema
	FROM information_schema.key_column_usage
	WHERE table_name = 't2' AND table_schema = 'test2';`).Check(testkit.Rows(
		"id id t1 test2 test"))
}

func TestSameTableNameInTwoSchemas(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database test1;")
	tk.MustExec("create database test2;")
	tk.MustExec("create table test1.t (a int);")
	tk.MustExec("create table test2.t (a int);")

	rs := tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 't' and table_schema = 'test1';").Rows()
	t1ID, err := strconv.Atoi(rs[0][0].(string))
	require.NoError(t, err)
	rs = tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 't' and table_schema = 'test2';").Rows()
	t2ID, err := strconv.Atoi(rs[0][0].(string))
	require.NoError(t, err)

	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where tidb_table_id = %d;", t1ID)).
		Check(testkit.Rows(fmt.Sprintf("test1 t %d", t1ID)))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where tidb_table_id = %d;", t2ID)).
		Check(testkit.Rows(fmt.Sprintf("test2 t %d", t2ID)))

	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_name = 't' and tidb_table_id = %d;", t1ID)).
		Check(testkit.Rows(fmt.Sprintf("test1 t %d", t1ID)))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'test1' and tidb_table_id = %d;", t1ID)).
		Check(testkit.Rows(fmt.Sprintf("test1 t %d", t1ID)))
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_name = 'unknown' and tidb_table_id = %d;", t1ID)).
		Check(testkit.Rows())
	tk.MustQuery(fmt.Sprintf("select table_schema, table_name, tidb_table_id from information_schema.tables where table_schema = 'unknown' and tidb_table_id = %d;", t1ID)).
		Check(testkit.Rows())
}

func TestInfoSchemaDDLJobs(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	for i := range 2 {
		tk.MustExec(fmt.Sprintf("create database d%d", i))
		tk.MustExec(fmt.Sprintf("use d%d", i))
		for j := range 4 {
			tk.MustExec(fmt.Sprintf("create table t%d(id int, col1 int, col2 int)", j))
			tk.MustExec(fmt.Sprintf("alter table t%d add index (col1)", j))
		}
	}

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE table_name = "t1" ORDER BY JOB_ID DESC;`).Check(testkit.RowsWithSep("|",
		"add index|public|t1|synced",
		"create table|public|t1|synced",
		"add index|public|t1|synced",
		"create table|public|t1|synced",
	))
	tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE db_name = "d1" and JOB_TYPE LIKE "add index%%" ORDER BY JOB_ID DESC;`).Check(testkit.RowsWithSep("|",
		"add index|public|t3|synced",
		"add index|public|t2|synced",
		"add index|public|t1|synced",
		"add index|public|t0|synced",
	))
	tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE db_name = "d0" and table_name = "t3" ORDER BY JOB_ID DESC;`).Check(testkit.RowsWithSep("|",
		"add index|public|t3|synced",
		"create table|public|t3|synced",
	))

	tk2.MustQuery(`SELECT JOB_ID, JOB_TYPE, SCHEMA_STATE, SCHEMA_ID, TABLE_ID, table_name, STATE
					FROM information_schema.ddl_jobs WHERE state = "running";`).Check(testkit.Rows())

	// Test running job
	loaded := atomic.Bool{}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly && loaded.CompareAndSwap(false, true) {
			tk2.MustQuery(fmt.Sprintf("select job_id from information_schema.ddl_jobs where state = 'running' and job_id >= %d", job.ID)).Check(testkit.Rows(strconv.FormatInt(job.ID, 10)))
			tk2.MustQuery(fmt.Sprintf("select job_id from information_schema.ddl_jobs where state = 'running' and job_id >= %d", job.ID+1)).Check(testkit.Rows())
			tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE table_name = "t0" and state = "running";`).Check(testkit.RowsWithSep("|",
				"add index|write only|t0|running",
			))
			tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE db_name = "d0" and state = "running";`).Check(testkit.RowsWithSep("|",
				"add index|write only|t0|running",
			))
			tk2.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE state = "running";`).Check(testkit.RowsWithSep("|",
				"add index|write only|t0|running",
			))
		}
	})

	tk.MustExec("use d0")
	tk.MustExec("alter table t0 add index (col2)")

	// Test search history jobs
	tk.MustExec("create database test2")
	tk.MustExec("create table test2.t1(id int)")
	tk.MustExec("drop database test2")
	tk.MustExec("create database test2")
	tk.MustExec("create table test2.t1(id int)")

	tk.MustQuery(`SELECT JOB_TYPE, SCHEMA_STATE, table_name, STATE
			   FROM information_schema.ddl_jobs WHERE db_name = "test2" and table_name = "t1" ORDER BY JOB_ID DESC`).Check(testkit.RowsWithSep("|",
		"create table|public|t1|synced",
		"create table|public|t1|synced",
	))

	// Test explain output, since the output may change in future.
	tk.MustQuery(`EXPLAIN FORMAT='brief' SELECT * FROM information_schema.ddl_jobs where db_name = "test2" limit 10;`).Check(testkit.Rows(
		`Limit 10.00 root  offset:0, count:10`,
		`└─Selection 10.00 root  eq(Column#2, "test2")`,
		`  └─MemTableScan 10000.00 root table:DDL_JOBS db_name:["test2"]`,
	))
}

func TestInfoSchemaDDLJobsJobIDLowerBound(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database ddl_job_bound")
	tk.MustExec("create table ddl_job_bound.target (a int)")
	tk.MustExec("create table ddl_job_bound.other (a int)")
	tk.MustExec("create user ddl_job_reader")
	tk.MustExec("grant all on ddl_job_bound.target to ddl_job_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "ddl_job_reader", Hostname: "localhost"}, nil, nil, nil))

	const firstID int64 = 1000000
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	for offset := range int64(4) {
		job := &model.Job{
			ID: firstID + offset, Type: model.ActionCreateTable, State: model.JobStateSynced,
			SchemaName: "ddl_job_bound", TableName: "target", Query: "create table target (a int)",
		}
		if offset == 2 {
			job.TableName = "other"
		}
		if offset == 3 {
			job.Type = model.ActionMultiSchemaChange
			job.MultiSchemaInfo = &model.MultiSchemaInfo{SubJobs: []*model.SubJob{
				{Type: model.ActionAddColumn, State: model.JobStateSynced},
			}}
		}
		require.NoError(t, m.AddHistoryDDLJob(job, true))
	}
	require.NoError(t, txn.Commit(context.Background()))

	// Compare complete rows with the existing SQL-only filtering path, including
	// privilege checks and the extra row emitted for a multi-schema subjob.
	check := func(tk *testkit.TestKit, condition string) {
		t.Helper()
		query := "select * from information_schema.ddl_jobs where " + condition + " order by job_id desc, job_type limit 50"
		expected := func() [][]any {
			const skipExtractor = "github.com/pingcap/tidb/pkg/planner/core/operator/logicalop/skipExtractor"
			require.NoError(t, failpoint.Enable(skipExtractor, "return(true)"))
			defer func() { require.NoError(t, failpoint.Disable(skipExtractor)) }()
			return tk.MustQuery(query).Rows()
		}()
		tk.MustQuery(query).Check(expected)
	}
	for _, condition := range []string{
		"db_name = 'ddl_job_bound'",
		"db_name = 'ddl_job_bound' and table_name = 'target' and job_id >= 1000001",
		"db_name = 'ddl_job_bound' and table_name = 'other' and job_id >= 1000001",
		"db_name = 'ddl_job_bound' and job_id >= 1000003",
		"db_name = 'ddl_job_bound' and job_id >= 1000004",
		"db_name = 'ddl_job_bound' and job_id >= 1000000 and job_id >= 1000001",
		"db_name = 'ddl_job_bound' and (job_id >= 1000003 or table_name = 'other')",
		"db_name = 'ddl_job_bound' and job_id >= 1000001.5",
		"db_name = 'ddl_job_bound' and job_id >= '1000001'",
	} {
		check(tk, condition)
		check(reader, condition)
	}
	tk.MustExec("prepare bound_query from 'select job_id from information_schema.ddl_jobs where job_id >= ? order by job_id desc'")
	tk.MustExec("set @bound = 1000004")
	tk.MustQuery("execute bound_query using @bound").Check(testkit.Rows())
	tk.MustExec("set @bound = 1000003")
	tk.MustQuery("execute bound_query using @bound").Check(testkit.Rows("1000003", "1000003"))
	tk.MustExec("deallocate prepare bound_query")

	// Invalid metadata immediately below the bound is outside the KV scan range,
	// even without enough matches to satisfy LIMIT. A bound above the newest job
	// produces an empty storage range.
	txn, err = store.Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	require.NoError(t, txn.Set(meta.DDLJobHistoryKey(m, firstID), []byte("invalid job JSON")))
	require.NoError(t, txn.Commit(context.Background()))
	tk.MustQuery("select job_id from information_schema.ddl_jobs where db_name = 'ddl_job_bound' and table_name = 'target' and job_id >= 1000001 order by job_id desc limit 50").Check(testkit.Rows("1000003", "1000003", "1000001"))
	tk.MustQuery("select job_id from information_schema.ddl_jobs where db_name = 'missing' and job_id >= 1000001 order by job_id desc limit 50").Check(testkit.Rows())
	tk.MustQuery("select job_id from information_schema.ddl_jobs where job_id >= 1000004 order by job_id desc limit 50").Check(testkit.Rows())
	tk.MustQuery("select job_id from information_schema.ddl_jobs where job_id >= 1000001 order by job_id desc").Check(testkit.Rows("1000003", "1000003", "1000002", "1000001"))
	require.Error(t, tk.QueryToErr("select job_id from information_schema.ddl_jobs"))
}

func TestInfoSchemaConditionWorks(t *testing.T) {
	// this test creates table in different schema with different index name, and check
	// the condition in the following columns whether work as expected.
	//
	// - "table_schema"
	// - "constraint_schema"
	// - "table_name"
	// - "constraint_name"
	// - "partition_name"
	// - "schema_name"
	// - "index_name"
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	for db := range 2 {
		for table := range 2 {
			tk.MustExec(fmt.Sprintf("create database if not exists Db%d;", db))
			tk.MustExec(fmt.Sprintf(`create table Db%d.Table%d (id int primary key, data0 varchar(255), data1 varchar(255))
				partition by range (id) (
					partition p0 values less than (10),
					partition p1 values less than (20)
				);`, db, table))
			for index := range 2 {
				tk.MustExec(fmt.Sprintf("create unique index Idx%d on Db%d.Table%d (id, data%d);", index, db, table, index))
			}
		}
	}

	testColumns := map[string]string{
		"table_schema":      "db",
		"constraint_schema": "db",
		"table_name":        "table",
		"constraint_name":   "idx",
		"partition_name":    "p",
		"schema_name":       "db",
		"index_name":        "idx",
	}
	testTables := []string{}
	for _, row := range tk.MustQuery("show tables in information_schema").Rows() {
		tableName := row[0].(string)
		// exclude some tables which cannot run without TiKV.
		if strings.HasPrefix(tableName, "CLUSTER_") ||
			strings.HasPrefix(tableName, "INSPECTION_") ||
			strings.HasPrefix(tableName, "METRICS_") ||
			strings.HasPrefix(tableName, "TIFLASH_") ||
			strings.HasPrefix(tableName, "TIKV_") ||
			strings.HasPrefix(tableName, "USER_") ||
			tableName == "TABLE_STORAGE_STATS" ||
			strings.Contains(tableName, "REGION") {
			continue
		}
		testTables = append(testTables, row[0].(string))
	}
	for _, table := range testTables {
		rs, err := tk.Exec(fmt.Sprintf("select * from information_schema.%s", table))
		require.NoError(t, err)
		cols := rs.Fields()

		chk := rs.NewChunk(nil)
		rowCount := 0
		for {
			err := rs.Next(context.Background(), chk)
			require.NoError(t, err)
			if chk.NumRows() == 0 {
				break
			}
			rowCount += chk.NumRows()
		}
		if rowCount == 0 {
			// TODO: find a way to test the table without any rows by adding some rows to them.
			continue
		}
		for i := range cols {
			colName := cols[i].Column.Name.L
			if valPrefix, ok := testColumns[colName]; ok {
				for j := range 2 {
					sql := fmt.Sprintf("select * from information_schema.%s where %s = '%s%d';",
						table, colName, valPrefix, j)
					rows := tk.MustQuery(sql).Rows()
					rowCountWithCondition := len(rows)
					require.Less(t, rowCountWithCondition, rowCount, "%s has no effect on %s. SQL: %s", colName, table, sql)

					// check the condition works as expected
					for _, row := range rows {
						require.Equal(t, fmt.Sprintf("%s%d", valPrefix, j), strings.ToLower(row[i].(string)),
							"%s has no effect on %s. SQL: %s", colName, table, sql)
					}
				}
			}
		}
	}

	// Test the PRIMARY constraint filter (TABLE_SCHEMA uses binary collation).
	rows := tk.MustQuery("select constraint_name, table_schema from information_schema.table_constraints where constraint_name = 'PRIMARY' and table_schema = 'db0';").Rows()
	require.Empty(t, rows)
	for _, pred := range []string{"table_schema = 'Db0'", "table_schema = 'db0' collate utf8mb4_general_ci"} {
		rows = tk.MustQuery("select constraint_name, table_schema from information_schema.table_constraints where constraint_name = 'PRIMARY' and " + pred + ";").Rows()
		require.Equal(t, 2, len(rows))
		for _, row := range rows {
			require.Equal(t, "PRIMARY", row[0].(string))
			require.Equal(t, "Db0", row[1].(string))
		}
	}
	rows = tk.MustQuery("select constraint_name, table_schema from information_schema.key_column_usage where constraint_name = 'PRIMARY' and table_schema = 'db1';").Rows()
	require.Empty(t, rows)
	for _, pred := range []string{"table_schema = 'Db1'", "table_schema = 'db1' collate utf8mb4_general_ci"} {
		rows = tk.MustQuery("select constraint_name, table_schema from information_schema.key_column_usage where constraint_name = 'PRIMARY' and " + pred + ";").Rows()
		require.Equal(t, 2, len(rows))
		for _, row := range rows {
			require.Equal(t, "PRIMARY", row[0].(string))
			require.Equal(t, "Db1", row[1].(string))
		}
	}

	// Test the `partition_name` filter
	tk.MustExec("create database if not exists db_no_partition;")
	tk.MustExec("create table db_no_partition.t_no_partition (id int primary key, data0 varchar(255), data1 varchar(255));")
	tk.MustExec(`create table db_no_partition.t_partition (id int primary key, data0 varchar(255), data1 varchar(255))
		partition by range (id) (
			partition p0 values less than (10),
			partition p1 values less than (20)
		);`)
	rows = tk.MustQuery("select * from information_schema.partitions where table_schema = 'db_no_partition' and partition_name is NULL;").Rows()
	require.Equal(t, 1, len(rows))
	rows = tk.MustQuery("select * from information_schema.partitions where table_schema = 'db_no_partition' and (partition_name is NULL or partition_name = 'p0');").Rows()
	require.Equal(t, 2, len(rows))
}

func TestInfoschemaTablesSpecialOptimizationCovered(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_schema_cache_size = default")

	for _, testCase := range []struct {
		sql    string
		expect bool
	}{
		{"select table_name, table_schema from information_schema.tables", true},
		{"select table_name from information_schema.tables", true},
		{"select table_name from information_schema.tables where table_schema = 'test'", true},
		{"select table_name, table_schema from information_schema.tables where table_name = 't'", true},
		{"select table_schema from information_schema.tables", true},
		{"select table_schema from information_schema.tables where tidb_table_id = 4611686018427387967", false},
		{"select count(table_schema) from information_schema.tables", true},
		{"select count(table_name) from information_schema.tables", true},
		{"select count(table_rows) from information_schema.tables", false},
		{"select count(1) from information_schema.tables", true},
		{"select count(*) from information_schema.tables", true},
		{"select count(*) from information_schema.tables where tidb_table_id = 4611686018427387967", false},
		{"select count(1) from (select table_name from information_schema.tables) t", true},
		{"select * from information_schema.tables", false},
		{"select table_name, table_catalog from information_schema.tables", true},
		{"select table_name, table_catalog from information_schema.tables where table_catalog = 'normal'", true},
		{"select table_name, table_rows from information_schema.tables", false},
		{"select table_name, table_schema, tidb_table_id from information_schema.tables where tidb_table_id = 4611686018427387967", false},
	} {
		var covered bool
		ctx := context.WithValue(context.Background(), "cover-check", &covered)
		tk.MustQueryWithContext(ctx, testCase.sql)
		require.Equal(t, testCase.expect, covered, testCase.sql)
	}
}

func TestInfoSchemaExcludeNonPublicColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_state_test")
	tk.MustExec("create table t_state_test (a bigint, b bigint, c bigint);")

	tk2 := testkit.NewTestKit(t, store)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", func() {
		// Query information_schema.columns
		rows := tk2.MustQuery("select COLUMN_NAME from information_schema.columns where table_schema='test' and table_name='t_state_test'").Sort().Rows()
		// Collect column names
		names := make([]string, 0, len(rows))
		for _, r := range rows {
			names = append(names, strings.ToLower(r[0].(string)))
		}
		// Assert temporary changing columns are not visible
		require.ElementsMatch(t, []string{"a", "b", "c"}, names)
	})

	// Trigger the ALTER that will reorganize the table
	tk.MustExec("alter table t_state_test modify column a int;")
}

func TestIndexUsageWithData(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Some bad tests will set the global variable to 0, and they don't set it back. So even if the default value for this variable is 1,
	// we'll need to set it to 1 here.
	tk.MustExec("set global tidb_enable_collect_execution_info=1;")
	// Enable sync stats loading to ensure statistics are loaded when queries execute (required for index usage reporting)
	tk.MustExec("set session tidb_stats_load_sync_wait = 60000")
	tk.RefreshSession()

	insertDataAndScanToT := func(indexName string) {
		// insert 500 rows
		tk.MustExec("INSERT into t WITH RECURSIVE cte AS (select 1 as n UNION ALL select n+1 FROM cte WHERE n < 500) select n from cte;")
		tk.MustExec("ANALYZE TABLE t all columns")

		// full scan
		sql := fmt.Sprintf("SELECT * FROM t use index(%s) ORDER BY a", indexName)
		rows := tk.MustQuery(sql).Rows()
		require.Len(t, rows, 500)
		for i, r := range rows {
			require.Equal(t, r[0], strconv.Itoa(i+1))
		}

		logutil.BgLogger().Info("execute with plan",
			zap.String("sql", sql),
			zap.String("plan", tk.MustQuery("explain "+sql).String()))

		// scan 1/4 of the rows
		sql = fmt.Sprintf("SELECT * FROM t use index(%s) WHERE a <= 250 ORDER BY a", indexName)
		rows = tk.MustQuery(sql).Rows()
		require.Len(t, rows, 250)
		for i, r := range rows {
			require.Equal(t, r[0], strconv.Itoa(i+1))
		}

		logutil.BgLogger().Info("execute with plan",
			zap.String("sql", sql),
			zap.String("plan", tk.MustQuery("explain "+sql).String()))
		tk.Session().ReportUsageStats()
	}

	checkIndexUsage := func(startQuery time.Time, endQuery time.Time, percentageAccess2050 bool) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			tk.Session().ReportUsageStats()
			rows := tk.MustQuery("select QUERY_TOTAL,PERCENTAGE_ACCESS_20_50,PERCENTAGE_ACCESS_100,LAST_ACCESS_TIME from information_schema.tidb_index_usage where table_schema = 'test'").Rows()
			if !assert.Len(c, rows, 1) {
				return
			}
			if percentageAccess2050 {
				assert.Equal(c, "1", rows[0][1])
			} else {
				assert.Equal(c, "0", rows[0][1])
			}
			assert.Equal(c, "2", rows[0][0])
			assert.Equal(c, "1", rows[0][2])
			lastAccessTime, err := time.ParseInLocation(time.DateTime, rows[0][3].(string), time.Local)
			if !assert.NoError(c, err) {
				return
			}
			assert.GreaterOrEqual(c, lastAccessTime.Unix(), startQuery.Unix())
			assert.LessOrEqual(c, lastAccessTime.Unix(), endQuery.Unix())
		}, 30*time.Second, 100*time.Millisecond)
	}
	t.Run("test index usage with normal index", func(t *testing.T) {
		tk.MustExec("use test")
		tk.MustExec("create table t (a int, index idx(a));")
		defer tk.MustExec("drop table t")

		tk.MustQuery("select * from information_schema.tidb_index_usage where table_schema = 'test'").Check(testkit.Rows(
			"test t idx 0 0 0 0 0 0 0 0 0 0 <nil>",
		))

		startQuery := time.Now()
		insertDataAndScanToT("idx")
		endQuery := time.Now()

		checkIndexUsage(startQuery, endQuery, false)
	})

	t.Run("test index usage with integer primary key", func(t *testing.T) {
		tk.MustExec("use test")
		tk.MustExec("create table t (a int primary key);")
		defer tk.MustExec("drop table t")

		tk.MustQuery("select * from information_schema.tidb_index_usage where table_schema = 'test'").Check(testkit.Rows(
			"test t PRIMARY 0 0 0 0 0 0 0 0 0 0 <nil>",
		))

		startQuery := time.Now()
		insertDataAndScanToT("primary")
		endQuery := time.Now()

		checkIndexUsage(startQuery, endQuery, false)
	})

	t.Run("test index usage with integer clustered primary key", func(t *testing.T) {
		tk.MustExec("use test")
		tk.MustExec("create table t (a bigint primary key clustered);")
		defer tk.MustExec("drop table t")

		tk.MustQuery("select * from information_schema.tidb_index_usage where table_schema = 'test'").Check(testkit.Rows(
			"test t PRIMARY 0 0 0 0 0 0 0 0 0 0 <nil>",
		))

		startQuery := time.Now()
		insertDataAndScanToT("primary")
		endQuery := time.Now()

		checkIndexUsage(startQuery, endQuery, false)
	})

	t.Run("test index usage with string primary key", func(t *testing.T) {
		tk.MustExec("use test")
		tk.MustExec("create table t (a varchar(16) primary key clustered);")
		defer tk.MustExec("drop table t")

		tk.MustQuery("select * from information_schema.tidb_index_usage where table_schema = 'test'").Check(testkit.Rows(
			"test t PRIMARY 0 0 0 0 0 0 0 0 0 0 <nil>",
		))

		tk.MustExec("INSERT into t WITH RECURSIVE cte AS (select 1 as n UNION ALL select n+1 FROM cte WHERE n < 500) select n from cte;")
		tk.MustExec("ANALYZE TABLE t all columns")

		// full scan
		rows := tk.MustQuery("SELECT * FROM t ORDER BY a").Rows()
		require.Len(t, rows, 500)

		// scan 1/4 of the rows
		startQuery := time.Now()
		rows = tk.MustQuery("select * from t where a < '3'").Rows()
		require.Len(t, rows, 222)
		endQuery := time.Now()

		checkIndexUsage(startQuery, endQuery, true)
	})

	t.Run("test index usage with nonclustered primary key", func(t *testing.T) {
		tk.MustExec("use test")
		tk.MustExec("create table t (a int primary key nonclustered);")
		defer tk.MustExec("drop table t")

		tk.MustQuery("select * from information_schema.tidb_index_usage where table_schema = 'test'").Check(testkit.Rows(
			"test t PRIMARY 0 0 0 0 0 0 0 0 0 0 <nil>",
		))

		startQuery := time.Now()
		insertDataAndScanToT("primary")
		endQuery := time.Now()

		checkIndexUsage(startQuery, endQuery, false)
	})
}

func TestKeyspaceMeta(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("Keyspace is not supported in classic mode")
	}
	keyspaceID := rand.Uint32() >> 8
	cfg := map[string]string{
		"key_a": "a",
		"key_b": "b",
	}

	keyspaceMeta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID},
		Name:     keyspace.System,
		Config:   cfg,
	}

	store := testkit.CreateMockStore(t, mockstore.WithCurrentKeyspaceMeta(keyspaceMeta))
	tk := testkit.NewTestKit(t, store)

	rows := tk.MustQuery("select * from information_schema.keyspace_meta").Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, keyspaceMeta.Name, rows[0][0])
	require.Equal(t, fmt.Sprintf("%d", keyspaceMeta.GetId()), rows[0][1])
	actualCfg := make(map[string]string)
	err := json.Unmarshal([]byte(rows[0][2].(string)), &actualCfg)
	require.Nil(t, err)
	require.Equal(t, cfg, actualCfg)
}

func TestStatisticShowPublicIndexes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("insert into t values (1, 1);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionAddIndex || job.SchemaState == model.StatePublic {
			return
		}
		rs := tk1.MustQuery(`SELECT count(1) FROM INFORMATION_SCHEMA.STATISTICS where
			TABLE_SCHEMA = 'test' and table_name = 't' and index_name = 'idx';`).Rows()
		require.Equal(t, "0", rs[0][0].(string))
	})
	tk.MustExec("alter table t add index idx(b);")
}

func TestSTSpatialReferenceSystems(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// MySQL 9.7.2's columns, types and nullability. TiDB prints an integer's display width.
	tk.MustQuery("desc information_schema.st_spatial_reference_systems").Check(testkit.Rows(
		"SRS_NAME varchar(80) NO  <nil> ",
		"SRS_ID int(10) unsigned NO  <nil> ",
		"ORGANIZATION varchar(256) YES  <nil> ",
		"ORGANIZATION_COORDSYS_ID int(10) unsigned YES  <nil> ",
		"DEFINITION varchar(4096) NO  <nil> ",
		"DESCRIPTION varchar(2048) YES  <nil> "))
	tk.MustQuery("select column_name, is_nullable, data_type, character_maximum_length, numeric_precision, numeric_scale " +
		"from information_schema.columns where table_schema = 'INFORMATION_SCHEMA' and table_name = 'ST_SPATIAL_REFERENCE_SYSTEMS' " +
		"order by ordinal_position").Check(testkit.Rows(
		"SRS_NAME NO varchar 80 <nil> <nil>",
		"SRS_ID NO int <nil> 10 0",
		"ORGANIZATION YES varchar 256 <nil> <nil>",
		"ORGANIZATION_COORDSYS_ID YES int <nil> 10 0",
		"DEFINITION NO varchar 4096 <nil> <nil>",
		"DESCRIPTION YES varchar 2048 <nil> <nil>"))

	// The rows MySQL 9.7.2 returns for SRID 0 and 4326. SRID 0's name and definition are
	// empty, not NULL.
	definition4326 := `GEOGCS["WGS 84",DATUM["World Geodetic System 1984",SPHEROID["WGS 84",6378137,298.257223563,` +
		`AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],` +
		`UNIT["degree",0.017453292519943278,AUTHORITY["EPSG","9122"]],AXIS["Lat",NORTH],AXIS["Lon",EAST],` +
		`AUTHORITY["EPSG","4326"]]`
	tk.MustQuery("select * from information_schema.st_spatial_reference_systems").Check(testkit.Rows(
		" 0 <nil> <nil>  <nil>",
		"WGS 84 4326 EPSG 4326 "+definition4326+" <nil>"))
	tk.MustQuery("select srs_id, srs_name is null, length(srs_name), definition is null, length(definition), sha2(definition, 256) " +
		"from information_schema.st_spatial_reference_systems order by srs_id").Check(testkit.Rows(
		"0 0 0 0 0 e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"4326 0 6 0 311 ec5c1bc4b7bba0ab81041cafca5ed87b6b048f07c48b72938fc6e7c2d594315e"))

	// WHERE on SRS_ID.
	tk.MustQuery("select srs_name from information_schema.st_spatial_reference_systems where srs_id = 4326").Check(testkit.Rows("WGS 84"))
	tk.MustQuery("select srs_id, organization, organization_coordsys_id from information_schema.st_spatial_reference_systems where srs_id = 0").Check(
		testkit.Rows("0 <nil> <nil>"))
	tk.MustQuery("select srs_id from information_schema.st_spatial_reference_systems where srs_id = 3857").Check(testkit.Rows())
	tk.MustQuery("select srs_id from information_schema.st_spatial_reference_systems where srs_id in (0, 3857, 4326) order by srs_id desc").Check(
		testkit.Rows("4326", "0"))
	tk.MustQuery("select srs_id, srs_name from information_schema.st_spatial_reference_systems where srs_id between 1 and 4326").Check(
		testkit.Rows("4326 WGS 84"))
	tk.MustQuery("select count(*) from information_schema.st_spatial_reference_systems where srs_id > 4326 or srs_id < 0").Check(testkit.Rows("0"))

	// DDL accepts SRID n exactly when the catalog has a row for n.
	tk.MustExec("use test")
	for _, row := range tk.MustQuery("select srs_id from information_schema.st_spatial_reference_systems").Rows() {
		tk.MustExec(fmt.Sprintf("create table t (g geometry srid %s)", row[0]))
		tk.MustExec("drop table t")
	}
	tk.MustGetErrCode("create table t (g geometry srid 3857)", mysql.ErrSRSNotFound)
}

func TestSTSpatialReferenceSystemsGate(t *testing.T) {
	// Without types.GeometryEnabled, as in a production build, the table does not exist.
	enabled := types.GeometryEnabled
	t.Cleanup(func() { types.GeometryEnabled = enabled })
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", on), func(t *testing.T) {
			types.GeometryEnabled = on
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			showTables := tk.MustQuery(`show tables from information_schema like 'st\_%'`)
			tables := tk.MustQuery("select table_name, table_type from information_schema.tables " +
				"where table_schema = 'INFORMATION_SCHEMA' and table_name = 'ST_SPATIAL_REFERENCE_SYSTEMS'")
			columns := tk.MustQuery("select count(*) from information_schema.columns " +
				"where table_schema = 'INFORMATION_SCHEMA' and table_name = 'ST_SPATIAL_REFERENCE_SYSTEMS'")
			if on {
				showTables.Check(testkit.Rows("ST_SPATIAL_REFERENCE_SYSTEMS"))
				tables.Check(testkit.Rows("ST_SPATIAL_REFERENCE_SYSTEMS SYSTEM VIEW"))
				columns.Check(testkit.Rows("6"))
				tk.MustQuery("select count(*) from information_schema.st_spatial_reference_systems").Check(testkit.Rows("2"))
			} else {
				showTables.Check(testkit.Rows())
				tables.Check(testkit.Rows())
				columns.Check(testkit.Rows("0"))
				tk.MustGetErrCode("select * from information_schema.st_spatial_reference_systems", mysql.ErrNoSuchTable)
				tk.MustGetErrCode("desc information_schema.st_spatial_reference_systems", mysql.ErrNoSuchTable)
			}
		})
	}
}

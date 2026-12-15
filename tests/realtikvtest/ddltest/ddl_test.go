// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ddltest_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
)

func TestExchangeHashPartitionValidationOnTiKV(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_exchange_partition = 1")

	seedLegacyBit := func(t *testing.T, value string) {
		t.Helper()
		tk.MustExec("create table staging (a bit(55)) partition by hash (a) partitions 1")
		tk.MustExec("create table wide (a bit(64))")
		tk.MustExec("insert into wide values (" + value + ")")
		tk.MustExec("alter table staging exchange partition p0 with table wide without validation")
		tk.MustExec("alter table staging exchange partition p0 with table nt without validation")
	}
	t.Run("different_bit_widths_in_hash_expression", func(t *testing.T) {
		tk.MustExec("drop table if exists pt, nt, staging, wide")
		tk.MustExec("create table pt (a bit(8)) partition by hash (-a) partitions 3")
		tk.MustExec("create table nt (a bit(9))")
		tk.MustExec("insert into nt values (256)")
		tk.MustGetErrCode("alter table pt exchange partition p1 with table nt", errno.ErrRowDoesNotMatchPartition)
		tk.MustExec("alter table pt exchange partition p0 with table nt")
		tk.MustQuery("select hex(a) from pt partition (p0)").Check(testkit.Rows("0"))
	})

	t.Run("pushed_down_hash_filter", func(t *testing.T) {
		tk.MustExec("drop table if exists pt, nt, staging, wide")
		tk.MustExec("create table pt (a bit(55)) partition by hash (a) partitions 3")
		tk.MustExec("create table nt (a bit(55))")
		seedLegacyBit(t, "0x8080000000000001")

		type validationQuery struct {
			sql    string
			params []any
		}
		var captured atomic.Pointer[validationQuery]
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeExchangePartitionValidationQuery", func(sql string, params []any) {
			captured.Store(&validationQuery{sql, append([]any(nil), params...)})
		})
		tk.MustGetErrCode("alter table pt exchange partition p1 with table nt", errno.ErrRowDoesNotMatchPartition)
		query := captured.Load()
		require.NotNil(t, query)
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		rows, _, err := tk.Session().GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx, nil, "explain "+query.sql, query.params...)
		require.NoError(t, err)
		pushedDown := false
		for _, row := range rows {
			if strings.Contains(row.GetString(0), "Selection") && row.GetString(2) == "cop[tikv]" {
				pushedDown = true
			}
		}
		require.True(t, pushedDown, "exchange validation filter should run in TiKV")
		tk.MustGetErrCode("alter table pt exchange partition p2 with table nt", errno.ErrRowDoesNotMatchPartition)
		tk.MustExec("alter table pt exchange partition p0 with table nt")
		tk.MustQuery("select hex(a) from pt partition (p0)").Check(testkit.Rows("80000000000001"))
	})
}

func init() {
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Path = "127.0.0.1:2379"
	})
}

func TestCreateMaterializedViewReadOnlyImport(t *testing.T) {
	// Use the local transaction view for the embedded TiDB domain's read-only transition.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
	store := realtikvtest.CreateMockStoreAndSetup(t)
	// CREATE MATERIALIZED VIEW selects IMPORT INTO only for the TiKV store.
	require.Equal(t, "TiKV", store.Name())
	admin := testkit.NewTestKit(t, store)
	writer := testkit.NewTestKit(t, store)
	admin.MustExec("set tidb_mview_enable = on")
	admin.MustExec("create database mview_read_only")
	admin.MustExec("create table mview_read_only.t(a int not null)")
	admin.MustExec("insert into mview_read_only.t values (1), (1), (2)")
	admin.MustExec("create materialized view log on mview_read_only.t(a)")
	admin.MustExec("create user 'mview_writer'@'%'")
	t.Cleanup(func() {
		admin.MustExec("alter database mview_read_only read only = 0")
		admin.MustExec("drop database mview_read_only")
		admin.MustExec("drop user 'mview_writer'@'%'")
	})
	admin.MustExec("grant select, create view on mview_read_only.* to 'mview_writer'@'%'")
	require.NoError(t, writer.Session().Auth(&auth.UserIdentity{Username: "mview_writer", Hostname: "%"}, nil, nil, nil))
	writer.MustExec("set tidb_mview_enable = on")
	admin.MustExec("alter database mview_read_only read only = 1")
	sql := "create materialized view mview_read_only.mv(a, cnt) as select a, count(1) from mview_read_only.t group by a"
	writer.MustGetErrCode(sql, 3989)
	admin.MustExec("grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'mview_writer'@'%'")
	writer.MustExec(sql)
	writer.MustQuery("select * from mview_read_only.mv order by a").Check(testkit.Rows("1 2", "2 1"))
	admin.MustQuery("show create database mview_read_only").Check(testkit.Rows("mview_read_only CREATE DATABASE `mview_read_only` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
	admin.MustExec("revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from 'mview_writer'@'%'")
	writer.MustGetErrCode("create materialized view mview_read_only.mv_denied(a, cnt) as select a, count(1) from mview_read_only.t group by a", 3989)
}

// TestTiDBScatterRegion tests all combinations of tidb_scatter_region=table/global
// and create table\truncate table\truncate partition\add partition to verify
// the distribution of the table on each store after adding pd scatter region.
// The distribution of leaders is related to PD scheduling. In some cases,
// it is unbalanced. Testcase compares the number of regions by range.
// Since realtikv test deployment has 3 TiKV nodes, we will validate scatter in
// table/global level in integration test.
func TestTiDBScatterRegion(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
	testcases := []struct {
		tableName        string
		sqls             []string
		totalRegionCount int
	}{
		{"t", []string{"CREATE TABLE t (a INT) SHARD_ROW_ID_BITS = 10 PRE_SPLIT_REGIONS=3;"}, 8},
		{"t", []string{"CREATE TABLE t (a INT) SHARD_ROW_ID_BITS = 10 PRE_SPLIT_REGIONS=3;", "truncate table t"}, 8},
		{"t", []string{`create table t(bal_dt date) SHARD_ROW_ID_BITS = 10 PRE_SPLIT_REGIONS=3 partition by range columns(bal_dt)
		(partition p202201 values less than('2022-02-01'), partition p202202 values less than('2022-02-02'));`,
			"ALTER TABLE t TRUNCATE PARTITION p202201;"}, 16},
		{"t", []string{`create table t(bal_dt date) SHARD_ROW_ID_BITS = 10 PRE_SPLIT_REGIONS=3 partition by range columns(bal_dt)
		(partition p202201 values less than('2022-02-01'));`,
			"ALTER TABLE t ADD PARTITION (PARTITION p202202 values less than('2022-02-02'));"}, 16},
	}
	for _, scatterScope := range []string{"table", "global"} {
		for _, tt := range testcases {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec(fmt.Sprintf("set @@session.tidb_scatter_region='%s';", scatterScope))
			tk.MustQuery("select @@session.tidb_scatter_region;").Check(testkit.Rows(scatterScope))
			tk.MustExec(fmt.Sprintf("drop table if exists %s;", tt.tableName))
			checkScatterScope := false
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/preSplitAndScatter", func(v string) {
				require.Equal(t, scatterScope, v)
				checkScatterScope = true
			})
			for _, sql := range tt.sqls {
				tk.MustExec(sql)
			}
			require.Equal(t, true, checkScatterScope)
			counts := getTableLeaderDistribute(t, tk, tt.tableName)
			// Validate scatter region by:
			// 1. Get the number of leaders for this table on each store.
			// 2. Check the number of leaders on each store must be less than the
			// total number of regions for this table. This indicates that the
			// table's regions are distributed across multiple stores. If the table
			// is not scattered, all leaders would be concentrated on a single store.
			for _, count := range counts {
				require.Less(t, count, tt.totalRegionCount)
			}

			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec(fmt.Sprintf("set @@global.tidb_scatter_region='%s';", scatterScope))
			tk = testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustQuery("select @@session.tidb_scatter_region;").Check(testkit.Rows(scatterScope))
			tk.MustExec(fmt.Sprintf("drop table if exists %s;", tt.tableName))
			checkScatterScope = false
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/preSplitAndScatter", func(v string) {
				require.Equal(t, scatterScope, v)
				checkScatterScope = true
			})
			for _, sql := range tt.sqls {
				tk.MustExec(sql)
			}
			require.Equal(t, true, checkScatterScope)
			counts = getTableLeaderDistribute(t, tk, tt.tableName)
			for _, count := range counts {
				require.Less(t, count, tt.totalRegionCount)
			}
		}
	}
}

// getTableLeaderDistribute query `show table TABLE regions;` to get all leader's
// distribution by LEADER_STORE_ID. Return the number of leaders on each store.
func getTableLeaderDistribute(t *testing.T, tk *testkit.TestKit, table string) []int {
	regionCount := make(map[int]int)
	re := tk.MustQuery(fmt.Sprintf("show table %s regions", table))
	for _, row := range re.Rows() {
		leaderStoreID, err := strconv.Atoi(row[4].(string))
		require.NoError(t, err)
		regionCount[leaderStoreID]++
	}
	counts := []int{}
	for _, count := range regionCount {
		counts = append(counts, count)
	}
	return counts
}

func TestUpdateSelfVersionFail(t *testing.T) {
	store := realtikvtest.CreateMockStoreAndSetup(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("set global tidb_enable_metadata_lock=0")
	defer func() {
		tk.MustExec("set global tidb_enable_metadata_lock=1")
	}()

	tk.MustExec("use test")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/util/PutKVToEtcdError", `3*return(true)`)

	tk.MustExec("create table t (a int)")
	tk.MustExec("drop table t")
}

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

package autoanalyze_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	"github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/statistics/handle/util/test"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	mockexec "github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlexec/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// WrapAsSCtx wraps the MockRestrictedSQLExecutor into sessionctx.Context.
func WrapAsSCtx(exec *mock.MockRestrictedSQLExecutor) sessionctx.Context {
	sctx := mockexec.NewContext()
	sctx.SetValue(mock.RestrictedSQLExecutorKey{}, exec)
	return sctx
}

func TestEnableAutoAnalyzePriorityQueue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1)")
	// An older version could save OFF. It must have no effect after an upgrade.
	tk.MustExec("replace into mysql.global_variables (variable_name, variable_value) values ('tidb_enable_auto_analyze_priority_queue', 'OFF')")
	dom.NotifyUpdateSysVarCache(true)
	tk.MustQuery("select @@global.tidb_enable_auto_analyze_priority_queue").Check(testkit.Rows("1"))
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("flush stats_delta *.*")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
	// Try to set tidb_enable_auto_analyze_priority_queue to OFF, it should return error.
	_, err = tk.Exec("SET GLOBAL tidb_enable_auto_analyze_priority_queue=OFF")
	require.Error(t, err)
	require.Equal(t, "tidb_enable_auto_analyze_priority_queue has been deprecated and TiDB will always use priority queue to schedule auto analyze", err.Error())
}

func TestAutoAnalyzeLockedTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1)")
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("flush stats_delta *.*")
	// Lock the table.
	tk.MustExec("lock stats t")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()
	// Try to analyze the locked table, it should not analyze the table.
	require.False(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())

	// Unlock the table.
	tk.MustExec("unlock stats t")
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	// Try again, it should analyze the table.
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
}

func TestAutoAnalyzeWithPredicateColumns(t *testing.T) {
	// Create a table and add it to stats cache.
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("insert into t values (1, 1)")
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows("1 1"))
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	require.NoError(t, h.Usage().DumpColStatsUsageToKV())
	tk.MustExec("flush stats_delta *.*")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()

	// Check column_stats_usage.
	rows := tk.MustQuery(
		"show column_stats_usage where db_name = 'test' and table_name = 't' and last_used_at is not null",
	).Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, "a", rows[0][3])

	// Set tidb_analyze_column_options to PREDICATE.
	tk.MustExec("set global tidb_analyze_column_options='PREDICATE'")

	// Trigger auto analyze.
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())

	// Check analyze jobs.
	tk.MustQuery("select table_name, job_info from mysql.analyze_jobs order by id desc limit 1").Check(
		testkit.Rows("t auto analyze table column a with 256 buckets, 100 topn, 1 samplerate"),
	)
}

func TestDisableAutoAnalyze(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	disableAutoAnalyzeCase(t, tk, dom)
}

func TestDisableAutoAnalyzeWithAnalyzeAllColumnsOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	// Set tidb_analyze_column_options to ALL.
	tk.MustExec("set global tidb_analyze_column_options='ALL'")
	disableAutoAnalyzeCase(t, tk, dom)
}

func disableAutoAnalyzeCase(t *testing.T, tk *testkit.TestKit, dom *domain.Domain) {
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1)")
	h := dom.StatsHandle()
	err := statstestutil.HandleNextDDLEventWithTxn(h)
	require.NoError(t, err)
	tk.MustExec("flush stats_delta *.*")
	is := dom.InfoSchema()
	require.NoError(t, h.Cache().Update(context.Background(), is))

	tk.MustExec("set @@global.tidb_enable_auto_analyze = 0")
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()
	// Even auto analyze ratio is set to 0, we still need to analyze the unanalyzed tables.
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
	require.NoError(t, h.Cache().Update(context.Background(), is))

	// Try again, it should not analyze the table because it's already analyzed and auto analyze ratio is 0.
	require.False(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())

	// Index analyze doesn't depend on auto analyze ratio. Only control by tidb_enable_auto_analyze.
	// Even auto analyze ratio is set to 0, we still need to analyze the newly created index.
	tk.MustExec("alter table t add index ia(a)")
	require.Eventually(t, func() bool {
		return dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze()
	}, 10*time.Second, 100*time.Millisecond)
}

func TestTableAnalyzed(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t (a int, index idx(a))")
	testKit.MustExec("insert into t values (1)")

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	h := dom.StatsHandle()

	require.NoError(t, h.Cache().Update(context.Background(), is))
	statsTbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl.LastAnalyzeVersion > 0)

	testKit.MustExec("analyze table t")
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statsTbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.True(t, statsTbl.LastAnalyzeVersion > 0)

	h.ClearForTest()
	oriLease := h.Lease()
	// set it to non-zero so we will use load by need strategy
	h.SetLeaseForTest(1)
	defer func() {
		h.SetLeaseForTest(oriLease)
	}()
	require.NoError(t, h.Cache().Update(context.Background(), is))
	statsTbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.True(t, statsTbl.LastAnalyzeVersion > 0)
}

func TestAutoAnalyzeSkipColumnTypes(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c json, d text, e mediumtext, f blob, g mediumblob, index idx(d(10)))")
	statstestutil.HandleNextDDLEventWithTxn(dom.StatsHandle())
	tk.MustExec("insert into t values (1, 2, null, 'xxx', 'yyy', null, null)")
	tk.MustExec("select * from t where a = 1 and b = 1 and c = '1'")
	h := dom.StatsHandle()
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	require.NoError(t, h.Usage().DumpColStatsUsageToKV())
	tk.MustExec("set @@global.tidb_analyze_skip_column_types = 'json,blob,mediumblob,text,mediumtext'")

	originalVal := statistics.AutoAnalyzeMinCnt
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = originalVal
	}()
	require.True(t, h.AutoAnalyze().HandleAutoAnalyze())
	tk.MustQuery("select job_info from mysql.analyze_jobs where job_info like '%auto analyze table%'").Check(testkit.Rows("auto analyze table all indexes, columns a, b, d with 256 buckets, 100 topn, 1 samplerate"))
}

func TestAutoAnalyzeOnEmptyTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	oriStart := tk.MustQuery("select @@tidb_auto_analyze_start_time").Rows()[0][0].(string)
	oriEnd := tk.MustQuery("select @@tidb_auto_analyze_end_time").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_start_time='%v'", oriStart))
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_end_time='%v'", oriEnd))
	}()

	tt := time.Now().Add(-1 * time.Minute)
	h, m := tt.Hour(), tt.Minute()
	start, end := fmt.Sprintf("%02d:%02d +0000", h, m), fmt.Sprintf("%02d:%02d +0000", h, m)
	tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_start_time='%v'", start))
	tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_end_time='%v'", end))
	dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze()

	tk.MustExec("use test")
	tk.MustExec("create table t (a int, index idx(a))")
	// to pass the stats.Pseudo check in autoAnalyzeTable
	tk.MustExec("analyze table t")
	// to pass the AutoAnalyzeMinCnt check in autoAnalyzeTable
	tk.MustExec("insert into t values (1)" + strings.Repeat(", (1)", int(statistics.AutoAnalyzeMinCnt)))
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))

	// test if it will be limited by the time range
	require.False(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())

	tk.MustExec("set global tidb_auto_analyze_start_time='00:00 +0000'")
	tk.MustExec("set global tidb_auto_analyze_end_time='23:59 +0000'")
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
}

func TestAutoAnalyzeOutOfSpecifiedTime(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	oriStart := tk.MustQuery("select @@tidb_auto_analyze_start_time").Rows()[0][0].(string)
	oriEnd := tk.MustQuery("select @@tidb_auto_analyze_end_time").Rows()[0][0].(string)
	defer func() {
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_start_time='%v'", oriStart))
		tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_end_time='%v'", oriEnd))
	}()

	tt := time.Now().Add(-1 * time.Minute)
	h, m := tt.Hour(), tt.Minute()
	start, end := fmt.Sprintf("%02d:%02d +0000", h, m), fmt.Sprintf("%02d:%02d +0000", h, m)
	tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_start_time='%v'", start))
	tk.MustExec(fmt.Sprintf("set global tidb_auto_analyze_end_time='%v'", end))
	dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze()

	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	statstestutil.HandleNextDDLEventWithTxn(dom.StatsHandle())
	// to pass the stats.Pseudo check in autoAnalyzeTable
	tk.MustExec("analyze table t")
	// to pass the AutoAnalyzeMinCnt check in autoAnalyzeTable
	tk.MustExec("insert into t values (1)" + strings.Repeat(", (1)", int(statistics.AutoAnalyzeMinCnt)))
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), dom.InfoSchema()))

	require.False(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
	tk.MustExec("analyze table t")

	tk.MustExec("alter table t add index ia(a)")
	require.False(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())

	tk.MustExec("set global tidb_auto_analyze_start_time='00:00 +0000'")
	tk.MustExec("set global tidb_auto_analyze_end_time='23:59 +0000'")
	require.True(t, dom.StatsHandle().AutoAnalyze().HandleAutoAnalyze())
}

func makeFailpointRes(t *testing.T, v any) string {
	bytes, err := json.Marshal(v)
	require.NoError(t, err)
	return fmt.Sprintf("return(`%s`)", string(bytes))
}

func getMockedServerInfo() map[string]*serverinfo.ServerInfo {
	mockedAllServerInfos := map[string]*serverinfo.ServerInfo{
		"s1": {
			StaticInfo: serverinfo.StaticInfo{
				ID:   "s1",
				IP:   "127.0.0.1",
				Port: 4000,
			},
		},
		"s2": {
			StaticInfo: serverinfo.StaticInfo{
				ID:   "s2",
				IP:   "127.0.0.2",
				Port: 4000,
			},
		},
	}
	return mockedAllServerInfos
}

func TestCleanupCorruptedAnalyzeJobsOnCurrentInstance(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	exec := mock.NewMockRestrictedSQLExecutor(ctrl)

	require.NoError(t,
		failpoint.Enable(
			"github.com/pingcap/tidb/pkg/domain/infosync/mockGetServerInfo",
			makeFailpointRes(t, getMockedServerInfo()["s1"]),
		),
	)
	defer func() {
		failpoint.Disable("github.com/pingcap/tidb/pkg/domain/infosync/mockGetServerInfo")
	}()

	// Create a new chunk with capacity for three fields
	c := chunk.NewChunkWithCapacity([]*types.FieldType{
		types.NewFieldType(mysql.TypeLonglong), // id
		types.NewFieldType(mysql.TypeLonglong), // process_id
		types.NewFieldType(mysql.TypeVarchar),  // instance
	}, 3)

	// Append values for each field
	c.AppendInt64(0, int64(1)) // id
	c.AppendInt64(1, int64(1)) // process_id

	c.AppendInt64(0, int64(2)) // id
	c.AppendNull(1)            // process_id

	c.AppendInt64(0, int64(3)) // id
	c.AppendInt64(1, int64(3)) // process_id
	// Create a row from the chunk
	rows := []chunk.Row{c.GetRow(0), c.GetRow(1), c.GetRow(2)}

	// Set up the mock function to return the row
	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.SelectAnalyzeJobsOnCurrentInstanceSQL,
		"127.0.0.1:4000",
		gomock.Any(),
	).Return(rows, nil, nil)

	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.BatchUpdateAnalyzeJobSQL,
		[]any{[]string{"1"}},
	).Return(nil, nil, nil)

	err := autoanalyze.CleanupCorruptedAnalyzeJobsOnCurrentInstance(
		WrapAsSCtx(exec),
		map[uint64]struct{}{
			3: {},
			4: {},
		},
	)
	require.NoError(t, err)

	// Set up the mock function to return the row
	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.SelectAnalyzeJobsOnCurrentInstanceSQL,
		"127.0.0.1:4000",
	).Return(rows, nil, nil)

	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.BatchUpdateAnalyzeJobSQL,
		[]any{[]string{"1", "3"}},
	).Return(nil, nil, nil)

	// No running analyze jobs on current instance.
	err = autoanalyze.CleanupCorruptedAnalyzeJobsOnCurrentInstance(
		WrapAsSCtx(exec),
		map[uint64]struct{}{},
	)
	require.NoError(t, err)
}

func TestCleanupCorruptedAnalyzeJobsOnDeadInstances(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	exec := mock.NewMockRestrictedSQLExecutor(ctrl)

	require.NoError(
		t,
		failpoint.Enable(
			"github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo",
			makeFailpointRes(t, getMockedServerInfo()),
		),
	)
	defer func() {
		require.NoError(
			t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo"),
		)
	}()
	// Create a new chunk with capacity for three fields
	c := chunk.NewChunkWithCapacity([]*types.FieldType{
		types.NewFieldType(mysql.TypeLonglong), // id
		types.NewFieldType(mysql.TypeVarchar),  // instance
	}, 3)

	// Append values for each field
	c.AppendInt64(0, int64(1))          // id
	c.AppendString(1, "127.0.0.1:4000") // instance

	c.AppendInt64(0, int64(2))         // id
	c.AppendString(1, "10.0.0.1:4000") // unknown instance

	c.AppendInt64(0, int64(3))          // id
	c.AppendString(1, "127.0.0.1:4000") // valid instance
	// Create a row from the chunk
	rows := []chunk.Row{c.GetRow(0), c.GetRow(1), c.GetRow(2)}
	// Set up the mock function to return the row
	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.SelectAnalyzeJobsSQL,
		gomock.Any(),
	).Return(rows, nil, nil)

	exec.EXPECT().ExecRestrictedSQL(
		gomock.All(&test.CtxMatcher{}),
		util.UseCurrentSessionOpt,
		autoanalyze.BatchUpdateAnalyzeJobSQL,
		[]any{[]string{"2"}},
	).Return(nil, nil, nil)

	_, err := infosync.GlobalInfoSyncerInit(context.Background(), "t", func() uint64 { return 1 }, nil, nil, nil, nil, keyspace.CodecV1, true, nil)
	require.NoError(t, err)
	err = autoanalyze.CleanupCorruptedAnalyzeJobsOnDeadInstances(
		WrapAsSCtx(exec),
	)
	require.NoError(t, err)
}

const tiflashReplicaLease = 600 * time.Millisecond

func TestAutoAnalyzeWithVectorIndex(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, tiflashReplicaLease, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tiflash := infosync.NewMockTiFlash()
	infosync.SetMockTiFlash(tiflash)
	defer func() {
		tiflash.Lock()
		tiflash.StatusServer.Close()
		tiflash.Unlock()
	}()
	dom := domain.GetDomain(tk.Session())
	h := dom.StatsHandle()

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", `return(1)`)
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()

	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b vector, c vector(3), d vector(4));")
	tk.MustExec("insert into t values(1, '[1, 2]', '[1, 3, 4]', '[1, 4, 5, 6]')")
	tk.MustExec("analyze table t all columns")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	statsTbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.True(t, statsTbl.LastAnalyzeVersion > 0)
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	tk.MustExec("alter table t add index idx(a)")
	// Normal Index can trigger auto analyze.
	require.True(t, h.AutoAnalyze().HandleAutoAnalyze())
	tk.MustExec("alter table t set tiflash replica 1")
	testkit.SetTiFlashReplica(t, dom, "test", "t")
	tk.MustExec("alter table t add vector index vecIdx1((vec_cosine_distance(d))) USING HNSW;")
	// Vector Index can not trigger auto analyze.
	require.False(t, h.AutoAnalyze().HandleAutoAnalyze())
}

func TestMaxAutoAnalyzeFailuresPerTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	h := dom.StatsHandle()
	now := time.Now().UTC()
	since := now.Add(-24 * time.Hour)

	maxFailures, err := h.AutoAnalyze().MaxAutoAnalyzeFailuresPerTable(context.Background(), since)
	require.NoError(t, err)
	require.Equal(t, int64(0), maxFailures)

	insertJob := func(table, partition, jobInfo, state string, updateTime time.Time) {
		tk.MustExec(
			"INSERT INTO mysql.analyze_jobs (table_schema, table_name, partition_name, job_info, state, instance, update_time) "+
				"VALUES ('test', ?, ?, ?, ?, '127.0.0.1:4000', CONVERT_TZ(?, '+00:00', @@TIME_ZONE))",
			table, partition, jobInfo, state, updateTime.Format(types.TimeFormat),
		)
	}
	recent := now.Add(-time.Hour)
	// Three recent auto analyze failures of t1 make it the worst table.
	for range 3 {
		insertJob("t1", "", "auto analyze table all columns with 256 buckets", "failed", recent)
	}
	// Successful, running and manual jobs are not counted.
	insertJob("t1", "", "auto analyze table all columns with 256 buckets", "finished", recent)
	insertJob("t1", "", "auto analyze table all columns with 256 buckets", "running", recent)
	insertJob("t1", "", "analyze table all columns with 256 buckets", "failed", recent)
	// Failures older than the window are not counted.
	for range 5 {
		insertJob("t2", "", "auto analyze table all columns with 256 buckets", "failed", now.Add(-48*time.Hour))
	}
	// A failed run that also wrote a failed ndv sub-job row counts once.
	insertJob("t1", "", "auto analyze ndv for index idx", "failed", recent)
	// Failed runs that only analyze an index are counted, failures in the global stats merge are not.
	for range 3 {
		insertJob("t4", "", "auto analyze index idx", "failed", recent)
	}
	insertJob("t4", "", "merge global stats for test.t4 columns", "failed", recent)
	// Partitions are counted separately: t3 has 4 failures in total but at most 2 per partition.
	insertJob("t3", "p0", "auto analyze table all columns with 256 buckets", "failed", recent)
	insertJob("t3", "p0", "auto analyze table all columns with 256 buckets", "failed", recent)
	insertJob("t3", "p1", "auto analyze table all columns with 256 buckets", "failed", recent)
	insertJob("t3", "p1", "auto analyze table all columns with 256 buckets", "failed", recent)

	maxFailures, err = h.AutoAnalyze().MaxAutoAnalyzeFailuresPerTable(context.Background(), since)
	require.NoError(t, err)
	require.Equal(t, int64(3), maxFailures)

	// A wider window also counts the old failures of t2.
	maxFailures, err = h.AutoAnalyze().MaxAutoAnalyzeFailuresPerTable(context.Background(), now.Add(-72*time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(5), maxFailures)
}

// Copyright 2015 PingCAP, Inc.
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

package ddl_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const testLease = 5 * time.Second

func TestDDLJobRU(t *testing.T) {
	requireExpectedJobRU := func(t *testing.T, ru float64) {
		t.Helper()
		if kerneltype.IsNextGen() {
			require.Positive(t, ru)
			return
		}
		require.Zero(t, ru)
	}
	expectedMetricRU := func(ru float64) float64 {
		if kerneltype.IsNextGen() {
			return ru
		}
		return 0
	}

	t.Run("general job persists active RU unchanged", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		totalRUBefore := testutil.ToFloat64(metrics.RUV2Total)
		ddlRUBefore := testutil.ToFloat64(metrics.RUV2BySQLTypeDDL)
		tikvRUBefore := testutil.ToFloat64(metrics.RUV2ByEngineTiKV)

		var mu sync.Mutex
		var jobID int64
		var activeRU float64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, updateErr *error) {
			if job.Type != model.ActionCreateTable || job.TableName != "t_ddl_ru_general" || *updateErr != nil {
				return
			}
			mu.Lock()
			jobID = job.ID
			activeRU = job.RU
			mu.Unlock()
		})

		tk.MustExec("create table t_ddl_ru_general (a int)")

		mu.Lock()
		capturedJobID, capturedActiveRU := jobID, activeRU
		mu.Unlock()
		require.NotZero(t, capturedJobID)
		requireExpectedJobRU(t, capturedActiveRU)
		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), capturedJobID)
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		require.Equal(t, capturedActiveRU, historyJob.RU)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2Total)-totalRUBefore, 1e-9)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2BySQLTypeDDL)-ddlRUBefore, 1e-9)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2ByEngineTiKV)-tikvRUBefore, 1e-9)
	})

	t.Run("reorg job accounts transaction RU v2", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_ddl_ru_reorg (a int)")

		var mu sync.Mutex
		var jobID int64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, updateErr *error) {
			if job.Type != model.ActionAddIndex || job.TableName != "t_ddl_ru_reorg" || *updateErr != nil {
				return
			}
			mu.Lock()
			jobID = job.ID
			mu.Unlock()
		})

		tk.MustExec("alter table t_ddl_ru_reorg add index idx(a)")

		mu.Lock()
		capturedJobID := jobID
		mu.Unlock()
		require.NotZero(t, capturedJobID)
		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), capturedJobID)
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		requireExpectedJobRU(t, historyJob.RU)
	})

	t.Run("transactional backfill jobs account RU", func(t *testing.T) {
		cases := []struct {
			name    string
			jobType model.ActionType
			table   string
			setup   []string
			alter   string
		}{
			{
				name:    "reorganize partition",
				jobType: model.ActionReorganizePartition,
				table:   "t_ddl_ru_reorg_part",
				setup: []string{
					"create table t_ddl_ru_reorg_part (a int, b int, key idx_b(b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
					"insert into t_ddl_ru_reorg_part values (1,1),(5,5),(11,11),(15,15)",
				},
				alter: "alter table t_ddl_ru_reorg_part reorganize partition p0,p1 into (partition p0 values less than (10), partition p1 values less than (15), partition p2 values less than (20))",
			},
			{
				name:    "remove partitioning",
				jobType: model.ActionRemovePartitioning,
				table:   "t_ddl_ru_rm_part",
				setup: []string{
					"create table t_ddl_ru_rm_part (a int, b int, key idx_b(b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
					"insert into t_ddl_ru_rm_part values (1,1),(5,5),(11,11),(15,15)",
				},
				alter: "alter table t_ddl_ru_rm_part remove partitioning",
			},
			{
				name:    "convert to partitioned",
				jobType: model.ActionAlterTablePartitioning,
				table:   "t_ddl_ru_add_part",
				setup: []string{
					"create table t_ddl_ru_add_part (a int, b int, key idx_b(b))",
					"insert into t_ddl_ru_add_part values (1,1),(5,5),(11,11),(15,15)",
				},
				alter: "alter table t_ddl_ru_add_part partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
			},
			{
				name:    "drop partition global index cleanup",
				jobType: model.ActionDropTablePartition,
				table:   "t_ddl_ru_drop_part",
				setup: []string{
					"create table t_ddl_ru_drop_part (a int, b int, unique key idx_b(b) global) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
					"insert into t_ddl_ru_drop_part values (1,1),(5,5),(11,11),(15,15)",
				},
				alter: "alter table t_ddl_ru_drop_part drop partition p0",
			},
			{
				name:    "truncate partition global index cleanup",
				jobType: model.ActionTruncateTablePartition,
				table:   "t_ddl_ru_truncate_part",
				setup: []string{
					"create table t_ddl_ru_truncate_part (a int, b int, unique key idx_b(b) global) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))",
					"insert into t_ddl_ru_truncate_part values (1,1),(5,5),(11,11),(15,15)",
				},
				alter: "alter table t_ddl_ru_truncate_part truncate partition p0",
			},
			{
				name:    "modify column reorg",
				jobType: model.ActionModifyColumn,
				table:   "t_ddl_ru_mod_col",
				setup: []string{
					"create table t_ddl_ru_mod_col (a timestamp default '2020-07-10 01:05:08', b int, key idx_a(a))",
					"insert into t_ddl_ru_mod_col (b) values (1),(2),(3)",
				},
				alter: "alter table t_ddl_ru_mod_col modify column a bigint",
			},
			{
				// Without a related index only the row backfill worker runs, which
				// isolates that worker's transaction accounting.
				name:    "modify column reorg without index",
				jobType: model.ActionModifyColumn,
				table:   "t_ddl_ru_mod_col_no_idx",
				setup: []string{
					"create table t_ddl_ru_mod_col_no_idx (a timestamp default '2020-07-10 01:05:08', b int)",
					"insert into t_ddl_ru_mod_col_no_idx (b) values (1),(2),(3)",
				},
				alter: "alter table t_ddl_ru_mod_col_no_idx modify column a bigint",
			},
		}

		checkReorgRU := func(t *testing.T, jobType model.ActionType, table string, setup []string, alter string, beforeAlter func()) {
			t.Helper()
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			for _, stmt := range setup {
				tk.MustExec(stmt)
			}
			if beforeAlter != nil {
				beforeAlter()
			}

			var mu sync.Mutex
			var jobID int64
			var backfillTxnCalls int
			var backfillTxnBytes int
			var stagedRU float64
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, updateErr *error) {
				if job.Type != jobType || job.TableName != table || *updateErr != nil {
					return
				}
				mu.Lock()
				jobID = job.ID
				mu.Unlock()
			})
			// The accounting hook fires for every committed reorg backfill
			// transaction, before the NextGen gate, so this also proves the
			// reorg workers actually route their txn bytes through it.
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/accountBackfillTxnRU", func(_ int64, writtenBytes int) {
				mu.Lock()
				backfillTxnCalls++
				if writtenBytes > 0 {
					backfillTxnBytes += writtenBytes
				}
				mu.Unlock()
			})
			// Records the RU actually persisted from the staged reorganization
			// result, so the test can prove every accounted byte reached Job.RU.
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/accountPendingReorgRU", func(_ int64, ru float64, persisted bool) {
				if !persisted {
					return
				}
				mu.Lock()
				stagedRU += ru
				mu.Unlock()
			})

			tk.MustExec(alter)

			mu.Lock()
			capturedJobID, capturedCalls, capturedBytes, capturedStagedRU := jobID, backfillTxnCalls, backfillTxnBytes, stagedRU
			mu.Unlock()
			require.NotZero(t, capturedJobID)
			require.Positive(t, capturedCalls)
			require.Positive(t, capturedBytes)
			historyJob, err := ddl.GetHistoryJobByID(tk.Session(), capturedJobID)
			require.NoError(t, err)
			require.NotNil(t, historyJob)
			requireExpectedJobRU(t, historyJob.RU)
			if kerneltype.IsNextGen() {
				weight := config.GetGlobalConfig().RUV2.DDLWeights.TxnKVBytes
				require.InDelta(t, float64(capturedBytes)*weight, capturedStagedRU, 1e-6,
					"every accounted reorg byte must be persisted to Job.RU")
			}
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				checkReorgRU(t, tc.jobType, tc.table, tc.setup, tc.alter, nil)
			})
		}

		t.Run("add index in txn mode", func(t *testing.T) {
			originalEnableDistTask := vardef.EnableDistTask.Load()
			originalEnableFastReorg := vardef.EnableFastReorg.Load()
			t.Cleanup(func() {
				vardef.EnableDistTask.Store(originalEnableDistTask)
				vardef.EnableFastReorg.Store(originalEnableFastReorg)
			})
			rows := make([]string, 0, 200)
			for i := range 200 {
				rows = append(rows, "("+strconv.Itoa(i)+")")
			}
			checkReorgRU(t, model.ActionAddIndex, "t_ddl_ru_add_idx_txn", []string{
				"create table t_ddl_ru_add_idx_txn (a int)",
				"insert into t_ddl_ru_add_idx_txn values " + strings.Join(rows, ","),
			}, "alter table t_ddl_ru_add_idx_txn add index idx_a(a)", func() {
				vardef.EnableDistTask.Store(false)
				vardef.EnableFastReorg.Store(false)
			})
		})

		t.Run("modify column reorg in txn mode", func(t *testing.T) {
			// With both optimizations off, the index reorg falls back to the
			// transaction backfill path that has no separate merge stage.
			originalEnableDistTask := vardef.EnableDistTask.Load()
			originalEnableFastReorg := vardef.EnableFastReorg.Load()
			t.Cleanup(func() {
				vardef.EnableDistTask.Store(originalEnableDistTask)
				vardef.EnableFastReorg.Store(originalEnableFastReorg)
			})
			// Use enough rows so both the row and index backfill stages report a
			// non-zero byte count.
			rows := make([]string, 0, 200)
			for i := range 200 {
				rows = append(rows, "("+strconv.Itoa(i)+")")
			}
			checkReorgRU(t, model.ActionModifyColumn, "t_ddl_ru_mod_col_txn", []string{
				"create table t_ddl_ru_mod_col_txn (a timestamp default '2020-07-10 01:05:08', b int, key idx_a(a))",
				"insert into t_ddl_ru_mod_col_txn (b) values " + strings.Join(rows, ","),
			}, "alter table t_ddl_ru_mod_col_txn modify column a bigint", func() {
				vardef.EnableDistTask.Store(false)
				vardef.EnableFastReorg.Store(false)
			})
		})
	})

	t.Run("commit retry reloads durable RU", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")

		const commitFailpoint = "github.com/pingcap/tidb/pkg/session/mockCommitError8942"
		var armOnce sync.Once
		var armMu sync.Mutex
		var armErr error
		var armed bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionCreateTable || job.TableName != "t_ddl_ru_retry" {
				return
			}
			armOnce.Do(func() {
				err := failpoint.Enable(commitFailpoint, `1*return(true)`)
				armMu.Lock()
				armErr = err
				armed = err == nil
				armMu.Unlock()
				if err == nil {
					t.Cleanup(func() {
						require.NoError(t, failpoint.Disable(commitFailpoint))
					})
				}
			})
		})

		var observationsMu sync.Mutex
		var jobIDs []int64
		var ruValues []float64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, updateErr *error) {
			if job.Type != model.ActionCreateTable || job.TableName != "t_ddl_ru_retry" || *updateErr != nil {
				return
			}
			observationsMu.Lock()
			jobIDs = append(jobIDs, job.ID)
			ruValues = append(ruValues, job.RU)
			observationsMu.Unlock()
		})

		tk.MustExec("create table t_ddl_ru_retry (a int)")

		armMu.Lock()
		capturedArmErr := armErr
		capturedArmed := armed
		armMu.Unlock()
		require.NoError(t, capturedArmErr)
		require.True(t, capturedArmed)
		observationsMu.Lock()
		capturedJobIDs := append([]int64(nil), jobIDs...)
		capturedRUValues := append([]float64(nil), ruValues...)
		observationsMu.Unlock()
		require.GreaterOrEqual(t, len(capturedJobIDs), 2)
		require.Equal(t, capturedJobIDs[0], capturedJobIDs[1])
		require.Equal(t, capturedRUValues[0], capturedRUValues[1])
		requireExpectedJobRU(t, capturedRUValues[0])
		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), capturedJobIDs[0])
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		require.Equal(t, capturedRUValues[len(capturedRUValues)-1], historyJob.RU)
	})

	t.Run("history commit retry publishes RU once", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		totalRUBefore := testutil.ToFloat64(metrics.RUV2Total)
		ddlRUBefore := testutil.ToFloat64(metrics.RUV2BySQLTypeDDL)
		tikvRUBefore := testutil.ToFloat64(metrics.RUV2ByEngineTiKV)

		const commitFailpoint = "github.com/pingcap/tidb/pkg/session/mockCommitError8942"
		var armOnce sync.Once
		var mu sync.Mutex
		var armErr error
		var armed bool
		var jobID int64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterFinishDDLJob", func(job *model.Job) {
			if job.Type != model.ActionCreateTable || job.TableName != "t_ddl_ru_history_retry" || !job.IsSynced() {
				return
			}
			mu.Lock()
			jobID = job.ID
			mu.Unlock()
			armOnce.Do(func() {
				err := failpoint.Enable(commitFailpoint, `1*return(true)`)
				mu.Lock()
				armErr = err
				armed = err == nil
				mu.Unlock()
				if err == nil {
					t.Cleanup(func() {
						require.NoError(t, failpoint.Disable(commitFailpoint))
					})
				}
			})
		})

		tk.MustExec("create table t_ddl_ru_history_retry (a int)")

		mu.Lock()
		capturedArmErr, capturedArmed, capturedJobID := armErr, armed, jobID
		mu.Unlock()
		require.NoError(t, capturedArmErr)
		require.True(t, capturedArmed)
		require.NotZero(t, capturedJobID)
		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), capturedJobID)
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		requireExpectedJobRU(t, historyJob.RU)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2Total)-totalRUBefore, 1e-9)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2BySQLTypeDDL)-ddlRUBefore, 1e-9)
		require.InDelta(t, expectedMetricRU(historyJob.RU),
			testutil.ToFloat64(metrics.RUV2ByEngineTiKV)-tikvRUBefore, 1e-9)
	})
}

func TestCheckOwner(t *testing.T) {
	_, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	time.Sleep(testLease)
	require.Equal(t, dom.DDL().OwnerManager().IsOwner(), true)
	require.Equal(t, dom.GetSchemaLease(), testLease)
}

func TestInvalidDDLJob(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	job := &model.Job{
		Version:             model.GetJobVerInUse(),
		SchemaID:            0,
		TableID:             0,
		Type:                model.ActionNone,
		BinlogInfo:          &model.HistoryInfo{},
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{Database: "db", Table: "table"}},
	}
	ctx := testkit.NewSession(t, store)
	ctx.SetValue(sessionctx.QueryString, "skip")
	de := dom.DDLExecutor().(ddl.ExecutorForTest)
	err := de.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, &model.EmptyArgs{}, true))
	require.ErrorContains(t, err, "[ddl:8204]invalid ddl job type: none")
}

func TestAddBatchJobError(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)
	ctx := testkit.NewSession(t, store)

	require.Nil(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockAddBatchDDLJobsErr", `return(true)`))
	// Test the job runner should not hang forever.
	job := &model.Job{
		Version:             model.GetJobVerInUse(),
		SchemaID:            1,
		TableID:             1,
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{Database: "db", Table: "table"}},
	}
	ctx.SetValue(sessionctx.QueryString, "skip")
	de := dom.DDLExecutor().(ddl.ExecutorForTest)
	err := de.DoDDLJobWrapper(ctx, ddl.NewJobWrapper(job, true))
	require.Error(t, err)
	require.Equal(t, err.Error(), "mockAddBatchDDLJobsErr")
	require.Nil(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/jobsubmit/mockAddBatchDDLJobsErr"))
}

func TestParallelDDL(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	ctx := context.Background()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	/*
		build structure:
			DBs -> {
			 db1: test_parallel_ddl_1
			 db2: test_parallel_ddl_2
			}
			Tables -> {
			 db1.t1 (c1 int, c2 int)
			 db1.t2 (c1 int primary key, c2 int, c3 int)
			 db2.t3 (c1 int, c2 int, c3 int, c4 int)
			}
	*/
	tk.MustExec("create database test_parallel_ddl_1")
	tk.MustExec("create database test_parallel_ddl_2")
	tk.MustExec("create table test_parallel_ddl_1.t1(c1 int, c2 int, key db1_idx2(c2))")
	tk.MustExec("create table test_parallel_ddl_1.t2(c1 int primary key, c2 int, c3 int)")
	tk.MustExec("create table test_parallel_ddl_2.t3(c1 int, c2 int, c3 int, c4 int)")

	// set hook to execute jobs after all jobs are in queue.
	jobCnt := 11

	once1 := sync.Once{}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() {
		once1.Do(func() {
			for {
				tk1 := testkit.NewTestKit(t, store)
				tk1.MustExec("begin")
				jobs, err := ddl.GetAllDDLJobs(ctx, tk1.Session())
				require.NoError(t, err)
				tk1.MustExec("rollback")
				var qLen1, qLen2 int
				for _, job := range jobs {
					if !job.MayNeedReorg() {
						qLen1++
					} else {
						qLen2++
					}
				}
				if qLen1+qLen2 == jobCnt {
					if qLen2 != 5 {
						require.FailNow(t, "add index jobs cnt %v != 6", qLen2)
					}
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	})

	/*
		prepare jobs:
		/	job no.	/	database no.	/	table no.	/	action type	 /
		/     1		/	 	1			/		1		/	add index	 /
		/     2		/	 	1			/		1		/	add column	 /
		/     3		/	 	1			/		1		/	add index	 /
		/     4		/	 	1			/		2		/	drop column	 /
		/     5		/	 	1			/		1		/	drop index 	 /
		/     6		/	 	1			/		2		/	add index	 /
		/     7		/	 	2			/		3		/	drop column	 /
		/     8		/	 	2			/		3		/	rebase autoID/
		/     9		/	 	1			/		1		/	add index	 /
		/     10	/	 	2			/		null   	/	drop schema  /
		/     11	/	 	2			/		2		/	add index	 /
	*/
	var wg util.WaitGroupWrapper

	seqIDs := make([]int, 11)

	var enable atomic.Bool
	ch := make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted",
		func() {
			if enable.Load() {
				<-ch
			}
		},
	)
	enable.Store(true)
	for i, sql := range []string{
		"alter table test_parallel_ddl_1.t1 add index db1_idx1(c1)",
		"alter table test_parallel_ddl_1.t1 add column c3 int",
		"alter table test_parallel_ddl_1.t1 add index db1_idxx(c1)",
		"alter table test_parallel_ddl_1.t2 drop column c3",
		"alter table test_parallel_ddl_1.t1 drop index db1_idx2",
		"alter table test_parallel_ddl_1.t2 add index db1_idx2(c2)",
		"alter table test_parallel_ddl_2.t3 drop column c4",
		"alter table test_parallel_ddl_2.t3 auto_id_cache 1024",
		"alter table test_parallel_ddl_1.t1 add index db1_idx3(c2)",
		"drop database test_parallel_ddl_2",
	} {
		idx := i
		wg.Run(func() {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec(sql)
			rs := tk2.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
			seqIDs[idx], _ = strconv.Atoi(rs.Rows()[0][0].(string))
		})
		ch <- struct{}{}
	}
	enable.Store(false)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		_ = tk.ExecToErr("alter table test_parallel_ddl_2.t3 add index db3_idx1(c2)")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[10], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})

	wg.Wait()

	// Table 1 order.
	require.Less(t, seqIDs[0], seqIDs[1])
	require.Less(t, seqIDs[1], seqIDs[2])
	require.Less(t, seqIDs[2], seqIDs[4])
	require.Less(t, seqIDs[4], seqIDs[8])

	// Table 2 order.
	require.Less(t, seqIDs[3], seqIDs[5])

	// Table 3 order.
	require.Less(t, seqIDs[6], seqIDs[7])
	require.Less(t, seqIDs[7], seqIDs[9])
}

func TestJobNeedGC(t *testing.T) {
	job := &model.Job{Type: model.ActionAddIndex, State: model.JobStateCancelled}
	require.False(t, ddl.JobNeedGC(job))

	job = &model.Job{Type: model.ActionAddColumn, State: model.JobStateDone}
	require.False(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionAddIndex, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionAddIndex, State: model.JobStateRollbackDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateRollbackDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionDropMaterializedView, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionDropMaterializedViewLog, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionCreateMaterializedView, State: model.JobStateDone, TableID: 123}
	require.False(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionCreateMaterializedView, State: model.JobStateRollbackDone}
	require.False(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionCreateMaterializedView, State: model.JobStateRollbackDone, TableID: 123}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Version: model.GetJobVerInUse(), Type: model.ActionMViewRefreshOutOfPlaceCutover, State: model.JobStateCancelled}
	job.FillArgs(&model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{OldMViewID: 123, ShadowTableID: 124})
	_, err := job.Encode(true)
	require.NoError(t, err)
	require.False(t, ddl.JobNeedGC(job))
	job.FillArgs(&model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{OldMViewID: 123, ShadowTableID: 124, OldMLogID: 125, NewMLogID: 126})
	_, err = job.Encode(true)
	require.NoError(t, err)
	require.True(t, ddl.JobNeedGC(job))

	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.False(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateDone},
			{Type: model.ActionAddColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateDone},
			{Type: model.ActionDropColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.True(t, ddl.JobNeedGC(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateRollbackDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateRollbackDone},
			{Type: model.ActionAddColumn, State: model.JobStateRollbackDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateCancelled},
		}}}
	require.True(t, ddl.JobNeedGC(job))
}

func withDDLErrorCountLimit(t *testing.T, tk *testkit.TestKit, limit int64) {
	t.Helper()
	orig := vardef.GetDDLErrorCountLimit()
	tk.MustExec(fmt.Sprintf("SET GLOBAL tidb_ddl_error_count_limit = %d", limit))
	t.Cleanup(func() {
		tk.MustExec(fmt.Sprintf("SET GLOBAL tidb_ddl_error_count_limit = %d", orig))
		vardef.SetDDLErrorCountLimit(orig)
	})
}

func armDDLStepPanic(t *testing.T, msg string) (*atomic.Bool, *atomic.Int64) {
	t.Helper()
	var (
		armed atomic.Bool
		hits  atomic.Int64
	)
	expr := fmt.Sprintf(`1*panic(%q)`, msg)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", func() {
		if armed.Swap(false) {
			hits.Add(1)
			require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", expr))
		}
	})
	t.Cleanup(func() {
		_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob")
	})
	return &armed, &hits
}

func TestStepSavepointPanicAndErrEntryTooLarge(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")

	t.Run("panic resets LastSchemaVersion and preserves error count on retry", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t (a INT)")
		withDDLErrorCountLimit(t, tk, 2)

		var (
			mu              sync.Mutex
			retryOnce       bool
			retryState      model.JobState
			retryLastVer    int64
			retryErrorCount int64
			jobID           int64
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionAddColumn {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			jobID = job.ID
			if job.ErrorCount == 1 && !retryOnce {
				retryOnce = true
				retryState = job.State
				retryLastVer = job.LastSchemaVersion
				retryErrorCount = job.ErrorCount
			}
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected step panic")`)

		err := tk.ExecToErr("ALTER TABLE t ADD COLUMN b INT")
		require.Error(t, err)
		require.ErrorContains(t, err, "Cancelled DDL job")

		mu.Lock()
		gotRetryOnce := retryOnce
		gotRetryState := retryState
		gotRetryLastVer := retryLastVer
		gotRetryErrorCount := retryErrorCount
		gotJobID := jobID
		mu.Unlock()
		require.True(t, gotRetryOnce)
		require.Equal(t, model.JobStateCancelling, gotRetryState)
		require.Zero(t, gotRetryLastVer)
		require.Equal(t, int64(1), gotRetryErrorCount)

		historyJob, getErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, getErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.NotNil(t, historyJob.Error)

		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, tblErr)
		require.Len(t, tbl.Meta().Columns, 1)
		tk.MustExec("CREATE TABLE t_after (id INT)")
	})

	t.Run("panic exceeding error count limit finalizes directly", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t2 (a INT)")
		withDDLErrorCountLimit(t, tk, 0)

		var jobID atomic.Int64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionAddColumn {
				jobID.Store(job.ID)
			}
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected fatal panic")`)

		err := tk.ExecToErr("ALTER TABLE t2 ADD COLUMN b INT")
		require.Error(t, err)
		require.ErrorContains(t, err, "panic in handling DDL logic and error count beyond the limitation 0, cancelled")

		historyJob, getErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, getErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, int64(1), historyJob.ErrorCount)
		require.NotNil(t, historyJob.Error)
		require.Zero(t, historyJob.LastSchemaVersion)
		require.Positive(t, historyJob.BinlogInfo.FinishedTS)

		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
		require.NoError(t, tblErr)
		require.Len(t, tbl.Meta().Columns, 1)
	})

	t.Run("ErrEntryTooLarge after restored entry baseline preserves RawArgs", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t4 (a INT)")
		withDDLErrorCountLimit(t, tk, 2)

		var (
			jobID        atomic.Int64
			entryRawArgs atomic.Value
			injectedOnce atomic.Bool
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionAddColumn {
				return
			}
			jobID.Store(job.ID)
			if len(job.RawArgs) > 0 && entryRawArgs.Load() == nil {
				entryRawArgs.Store(append([]byte(nil), job.RawArgs...))
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
			if job.ID == jobID.Load() && !injectedOnce.Swap(true) {
				require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockErrEntrySizeTooLarge", "1*return(true)"))
			}
		})
		t.Cleanup(func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockErrEntrySizeTooLarge")
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected step panic")`)

		err := tk.ExecToErr("ALTER TABLE t4 ADD COLUMN b INT")
		require.Error(t, err)
		require.True(t, injectedOnce.Load())

		historyJob, getErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, getErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.True(t, kv.ErrEntryTooLarge.Equal(historyJob.Error), "%v", historyJob.Error)
		require.Zero(t, historyJob.LastSchemaVersion)
		rawArgs, ok := entryRawArgs.Load().([]byte)
		require.True(t, ok)
		require.NotEmpty(t, rawArgs)
		require.NotEqual(t, "null", string(historyJob.RawArgs))
		require.Equal(t, string(rawArgs), string(historyJob.RawArgs))
		require.Positive(t, historyJob.BinlogInfo.FinishedTS)
	})

	runNearLimitCancelledHistoryCase := func(
		t *testing.T,
		tblName string,
		errLimit int64,
		fpName string,
		fpExpr string,
		checkErr func(t *testing.T, err error, histErr error),
	) {
		defer config.RestoreFunc()()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.EnableStorageClass = true
		})
		tk.MustExec("CREATE TABLE " + tblName + " (a INT)")
		withDDLErrorCountLimit(t, tk, errLimit)

		origLimit := kv.TxnEntrySizeLimit.Load()
		t.Cleanup(func() {
			kv.TxnEntrySizeLimit.Store(origLimit)
		})

		var (
			jobID        atomic.Int64
			stepAttempts atomic.Int64
			limitArmed   atomic.Bool
			snapErr      error
			mu           sync.Mutex
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
			if jobW.Job.Type != model.ActionModifyEngineAttribute || jobW.Job.TableName != tblName {
				return
			}
			jobID.Store(jobW.Job.ID)
			stepAttempts.Add(1)
			if !limitArmed.Swap(true) {
				jobKey := tablecodec.EncodeRowKeyWithHandle(metadef.TiDBDDLJobTableID, kv.IntHandle(jobW.Job.ID))
				val, err := store.GetSnapshot(kv.MaxVersion).Get(context.Background(), jobKey)
				mu.Lock()
				snapErr = err
				mu.Unlock()
				if err == nil {
					// Leave tight headroom above the submitted job entry so error
					// accounting pushes both the active-job update and preserved-args
					// history writes past the real unionstore entry size limit.
					kv.TxnEntrySizeLimit.Store(uint64(len(jobKey) + len(val.Value) + 12))
				}
			}
		})
		testfailpoint.Enable(t, fpName, fpExpr)

		payload := fmt.Sprintf(`{"storage_class":"IA","pad":"%s"}`, strings.Repeat("a", 32*1024))
		err := tk.ExecToErr(fmt.Sprintf("ALTER TABLE %s ENGINE_ATTRIBUTE = '%s'", tblName, payload))

		mu.Lock()
		gotSnapErr := snapErr
		mu.Unlock()
		require.NoError(t, gotSnapErr)
		require.True(t, limitArmed.Load())
		require.Equal(t, int64(1), stepAttempts.Load(), "near-limit cancellation must complete in one bounded step")

		historyJob, getErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, getErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, "null", string(historyJob.RawArgs))
		require.Positive(t, historyJob.BinlogInfo.FinishedTS)
		checkErr(t, err, historyJob.Error)

		rows := tk.MustQuery(fmt.Sprintf("SELECT job_meta FROM mysql.tidb_ddl_history WHERE job_id = %d", jobID.Load())).Rows()
		require.Len(t, rows, 1)
		tableHistoryJob := &model.Job{}
		require.NoError(t, tableHistoryJob.Decode([]byte(rows[0][0].(string))))
		require.Equal(t, model.JobStateCancelled, tableHistoryJob.State)
		require.Equal(t, "null", string(tableHistoryJob.RawArgs))

		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr(tblName))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().EngineAttribute)
	}

	t.Run("near-limit RawArgs falls back to cleared args on updateDDLJob ErrEntryTooLarge", func(t *testing.T) {
		runNearLimitCancelledHistoryCase(
			t,
			"t_near_limit_update",
			2,
			"github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr",
			"1*return(1)",
			func(t *testing.T, err error, histErr error) {
				require.True(t, kv.ErrEntryTooLarge.Equal(err), "%v", err)
				require.True(t, kv.ErrEntryTooLarge.Equal(histErr), "%v", histErr)
			},
		)
	})

	t.Run("near-limit RawArgs falls back to cleared args on direct finalize", func(t *testing.T) {
		runNearLimitCancelledHistoryCase(
			t,
			"t_near_limit_direct",
			0,
			"github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob",
			`1*panic("injected near-limit step panic")`,
			func(t *testing.T, err error, histErr error) {
				require.ErrorContains(t, err, "panic in handling DDL logic and error count beyond the limitation 0, cancelled")
				require.ErrorContains(t, histErr, "panic in handling DDL logic and error count beyond the limitation 0, cancelled")
			},
		)
	})

	t.Run("near-limit cancelled rename table remains listable", func(t *testing.T) {
		dbName := "db_near_limit_rename_" + strings.Repeat("d", 36)
		srcTbl := "t_rename_src"
		dstTbl := "t_rename_dst_" + strings.Repeat("n", 44)
		tk.MustExec("CREATE DATABASE " + dbName)
		t.Cleanup(func() {
			tk.MustExec("DROP DATABASE IF EXISTS " + dbName)
		})
		tk.MustExec("USE " + dbName)
		t.Cleanup(func() {
			tk.MustExec("USE test")
		})
		tk.MustExec("CREATE TABLE " + srcTbl + " (a INT)")
		withDDLErrorCountLimit(t, tk, 0)

		origLimit := kv.TxnEntrySizeLimit.Load()
		t.Cleanup(func() {
			kv.TxnEntrySizeLimit.Store(origLimit)
		})

		var (
			jobID      atomic.Int64
			limitArmed atomic.Bool
			snapErr    error
			mu         sync.Mutex
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
			if jobW.Job.Type != model.ActionRenameTable || jobW.Job.TableName != srcTbl {
				return
			}
			jobID.Store(jobW.Job.ID)
			if !limitArmed.Swap(true) {
				jobKey := tablecodec.EncodeRowKeyWithHandle(metadef.TiDBDDLJobTableID, kv.IntHandle(jobW.Job.ID))
				val, err := store.GetSnapshot(kv.MaxVersion).Get(context.Background(), jobKey)
				mu.Lock()
				snapErr = err
				mu.Unlock()
				if err == nil {
					// Leave headroom below the error+history metadata growth so
					// AddHistoryDDLJob hits ErrEntryTooLarge with full RenameTableArgs
					// and succeeds once RawArgs is compacted to null.
					kv.TxnEntrySizeLimit.Store(uint64(len(jobKey) + len(val.Value) + 64))
				}
			}
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected rename step panic")`)

		renameSQL := fmt.Sprintf("/* %s */ RENAME TABLE %s TO %s", strings.Repeat("q", 32*1024), srcTbl, dstTbl)
		err := tk.ExecToErr(renameSQL)
		kv.TxnEntrySizeLimit.Store(origLimit)

		mu.Lock()
		gotSnapErr := snapErr
		mu.Unlock()
		require.NoError(t, gotSnapErr)
		require.True(t, limitArmed.Load())
		require.ErrorContains(t, err, "panic in handling DDL logic and error count beyond the limitation 0, cancelled")

		historyJob, getErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, getErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, "null", string(historyJob.RawArgs))
		require.NotNil(t, historyJob.BinlogInfo)
		require.Nil(t, historyJob.BinlogInfo.TableInfo)
		gotArgs, argErr := model.GetRenameTableArgs(historyJob)
		if historyJob.Version == model.JobVersion2 {
			require.Error(t, argErr)
			require.Nil(t, gotArgs)
		} else {
			require.NoError(t, argErr)
			require.NotNil(t, gotArgs)
			require.Empty(t, gotArgs.NewTableName.L)
		}

		histRows := tk.MustQuery(fmt.Sprintf("SELECT job_meta FROM mysql.tidb_ddl_history WHERE job_id = %d", jobID.Load())).Rows()
		require.Len(t, histRows, 1)
		tableHistoryJob := &model.Job{}
		require.NoError(t, tableHistoryJob.Decode([]byte(histRows[0][0].(string))))
		require.Equal(t, model.JobStateCancelled, tableHistoryJob.State)
		require.Equal(t, "null", string(tableHistoryJob.RawArgs))

		jobIDStr := strconv.FormatInt(jobID.Load(), 10)
		showRows := tk.MustQuery("ADMIN SHOW DDL JOBS 10").Rows()
		foundInShow := false
		for _, row := range showRows {
			if row[0] == jobIDStr {
				foundInShow = true
				require.Equal(t, dbName, row[1])
				require.Equal(t, srcTbl, row[2])
				require.Equal(t, "rename table", row[3])
				require.Equal(t, "cancelled", row[11])
			}
		}
		require.True(t, foundInShow, "cancelled rename job %d not found in ADMIN SHOW DDL JOBS", jobID.Load())

		tk.MustQuery(fmt.Sprintf(
			"SELECT JOB_ID, DB_NAME, TABLE_NAME, JOB_TYPE, STATE FROM INFORMATION_SCHEMA.DDL_JOBS WHERE JOB_ID = %d",
			jobID.Load(),
		)).Check(testkit.RowsWithSep("|", fmt.Sprintf("%s|%s|%s|rename table|cancelled", jobIDStr, dbName, srcTbl)))
		tk.MustQuery(fmt.Sprintf(
			"SELECT JOB_ID, DB_NAME, TABLE_NAME, JOB_TYPE, STATE FROM INFORMATION_SCHEMA.DDL_JOBS WHERE DB_NAME = '%s' AND TABLE_NAME = '%s' AND JOB_TYPE = 'rename table'",
			dbName, srcTbl,
		)).Check(testkit.RowsWithSep("|", fmt.Sprintf("%s|%s|%s|rename table|cancelled", jobIDStr, dbName, srcTbl)))
	})
}

func TestMultiSchemaRollbackSubJobPanicAdvancesAndFinishes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec("CREATE TABLE t (id INT, c1 INT)")
	tk.MustExec("INSERT INTO t VALUES (1, 1), (2, 1)")

	// A transient panic must leave both an active rollback and a pending
	// rollback conversion eligible to finish cleanup.
	armOnRunStep, _ := armDDLStepPanic(t, "injected rollback panic")
	var (
		mu               sync.Mutex
		jobID            int64
		panicStage       int
		sawSub0Panic     atomic.Bool
		sawSub0Cancelled atomic.Bool
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		jobID = job.ID
		if !job.IsRollingback() || job.MultiSchemaInfo == nil || len(job.MultiSchemaInfo.SubJobs) != 2 {
			return
		}
		sub0 := job.MultiSchemaInfo.SubJobs[0]
		sub1 := job.MultiSchemaInfo.SubJobs[1]
		if sub0.State == model.JobStateCancelled {
			sawSub0Cancelled.Store(true)
		}
		switch panicStage {
		case 0:
			if sub1.State == model.JobStateRollingback {
				panicStage = 1
				armOnRunStep.Store(true)
			}
		case 1:
			if sub1.IsFinished() && sub0.State == model.JobStateCancelling {
				panicStage = 2
				sawSub0Panic.Store(true)
				armOnRunStep.Store(true)
			}
		}
	})

	err := tk.ExecToErr("ALTER TABLE t ADD COLUMN c2 INT, ADD UNIQUE INDEX idx(c1)")
	require.Error(t, err)
	mu.Lock()
	gotPanicStage := panicStage
	gotJobID := jobID
	mu.Unlock()
	require.Equal(t, 2, gotPanicStage)
	require.True(t, sawSub0Panic.Load())
	require.False(t, sawSub0Cancelled.Load(), "transient panic in Cancelling must not skip rollback")

	// Verify durable TableInfo contains no residual c2 column, including non-public columns.
	is := domain.GetDomain(tk.Session()).InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl, tblErr := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, tblErr)
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		durableTbl, getErr := meta.NewMutator(txn).GetTable(dbInfo.ID, tbl.Meta().ID)
		require.NoError(t, getErr)
		require.NotNil(t, durableTbl)
		for _, col := range durableTbl.Columns {
			require.NotEqual(t, "c2", col.Name.L, "unexpected column %s in state %s", col.Name.O, col.State)
		}
		require.Len(t, durableTbl.Columns, 2)
		require.Empty(t, durableTbl.Indices, "rollback must remove the non-public unique index")
		return nil
	}))

	historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
	require.NoError(t, histErr)
	require.NotNil(t, historyJob)
	require.Equal(t, model.JobStateRollbackDone, historyJob.State)
	require.NotNil(t, historyJob.Error)
	require.Len(t, historyJob.MultiSchemaInfo.SubJobs, 2)
	require.Equal(t, model.JobStateRollbackDone, historyJob.MultiSchemaInfo.SubJobs[0].State)
	require.Equal(t, model.JobStateRollbackDone, historyJob.MultiSchemaInfo.SubJobs[1].State)
	tk.MustExec("ADMIN CHECK TABLE t")
	// A subsequent ADD INDEX must build its own definition with the reused name.
	tk.MustExec("ALTER TABLE t ADD INDEX idx(id)")
	tk.MustQuery("SELECT column_name, non_unique FROM information_schema.statistics " +
		"WHERE table_schema = 'test' AND table_name = 't' AND index_name = 'idx'").
		Check(testkit.Rows("id 1"))
}

func TestMultiSchemaPanicRecoveryAndCancellation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")

	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })

	t.Run("cancelling rollback sub-job panics past error count limit still completes cleanup", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t2 (id INT, c1 INT)")
		tk.MustExec("INSERT INTO t2 VALUES (1, 1), (2, 1)")
		withDDLErrorCountLimit(t, tk, 2)

		armOnRunStep, cancellingPanics := armDDLStepPanic(t, "injected cancelling panic past limit")
		var (
			jobID        atomic.Int64
			armedPanics  atomic.Int64
			sawOverLimit atomic.Bool
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			jobID.Store(job.ID)
			if job.IsRollingback() && job.MultiSchemaInfo != nil && len(job.MultiSchemaInfo.SubJobs) == 2 {
				if job.MultiSchemaInfo.SubJobs[1].IsFinished() && job.MultiSchemaInfo.SubJobs[0].State == model.JobStateCancelling {
					if job.ErrorCount > 2 {
						sawOverLimit.Store(true)
					}
					if armedPanics.Add(1) <= 3 {
						armOnRunStep.Store(true)
					}
				}
			}
		})

		err := tk.ExecToErr("ALTER TABLE t2 ADD COLUMN c2 INT, ADD UNIQUE INDEX idx(c1)")
		require.Error(t, err)
		require.Equal(t, int64(3), cancellingPanics.Load())
		require.True(t, sawOverLimit.Load(), "pending Cancelling sub-job must stay retryable past error count limit")

		is := domain.GetDomain(tk.Session()).InfoSchema()
		dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
		require.True(t, ok)
		tbl, tblErr := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
		require.NoError(t, tblErr)
		require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
			durableTbl, getErr := meta.NewMutator(txn).GetTable(dbInfo.ID, tbl.Meta().ID)
			require.NoError(t, getErr)
			require.NotNil(t, durableTbl)
			for _, col := range durableTbl.Columns {
				require.NotEqual(t, "c2", col.Name.L, "unexpected column %s in state %s", col.Name.O, col.State)
			}
			require.Len(t, durableTbl.Columns, 2)
			require.Empty(t, durableTbl.Indices)
			return nil
		}))

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)
		require.NotNil(t, historyJob.Error)
		require.Greater(t, historyJob.ErrorCount, int64(2))
		require.Equal(t, model.JobStateRollbackDone, historyJob.MultiSchemaInfo.SubJobs[0].State)
		require.Equal(t, model.JobStateRollbackDone, historyJob.MultiSchemaInfo.SubJobs[1].State)
		tk.MustExec("ADMIN CHECK TABLE t2")
	})

	t.Run("non-revertible sub-job panics past error count limit still rolls forward", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t4 (id INT PRIMARY KEY, c1 INT, INDEX idx_c1(c1))")
		tk.MustExec("INSERT INTO t4 VALUES (1, 10), (2, 20)")
		withDDLErrorCountLimit(t, tk, 2)

		armOnRunStep, panicHits := armDDLStepPanic(t, "injected non-revertible panic past limit")
		var (
			jobID        atomic.Int64
			armedPanics  atomic.Int64
			sawOverLimit atomic.Bool
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			jobID.Store(job.ID)
			if job.MultiSchemaInfo != nil && !job.MultiSchemaInfo.Revertible {
				if job.ErrorCount > 2 {
					sawOverLimit.Store(true)
				}
				if armedPanics.Add(1) <= 3 {
					armOnRunStep.Store(true)
				}
			}
		})

		tk.MustExec("ALTER TABLE t4 DROP COLUMN c1, COMMENT = 'done'")
		require.Equal(t, int64(3), panicHits.Load())
		require.True(t, sawOverLimit.Load(), "non-revertible job must stay retryable past error count limit")

		is := domain.GetDomain(tk.Session()).InfoSchema()
		dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
		require.True(t, ok)
		tbl, tblErr := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t4"))
		require.NoError(t, tblErr)
		require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
			durableTbl, getErr := meta.NewMutator(txn).GetTable(dbInfo.ID, tbl.Meta().ID)
			require.NoError(t, getErr)
			require.NotNil(t, durableTbl)
			require.Len(t, durableTbl.Columns, 1)
			require.Equal(t, "id", durableTbl.Columns[0].Name.L)
			require.Empty(t, durableTbl.Indices)
			require.Equal(t, "done", durableTbl.Comment)
			return nil
		}))

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateSynced, historyJob.State)
		require.Equal(t, int64(3), historyJob.ErrorCount)
		tk.MustExec("ADMIN CHECK TABLE t4")
	})

	t.Run("cancelled engine attribute job retains RawArgs in history", func(t *testing.T) {
		defer config.RestoreFunc()()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.EnableStorageClass = true
		})
		tk.MustExec("CREATE TABLE t5 (id INT PRIMARY KEY)")
		withDDLErrorCountLimit(t, tk, 0)

		var jobID atomic.Int64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionModifyEngineAttribute {
				jobID.Store(job.ID)
			}
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected engine attribute cancel panic")`)

		err := tk.ExecToErr(`ALTER TABLE t5 ENGINE_ATTRIBUTE='{"storage_class":"IA"}'`)
		require.Error(t, err)
		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		args, argErr := model.GetModifyTableEngineAttributeArgs(historyJob)
		require.NoError(t, argErr)
		require.Equal(t, `{"storage_class":"IA"}`, args.EngineAttribute)
	})

	t.Run("batch error restores BinlogInfo without leaking uncommitted snapshot", func(t *testing.T) {
		tk.MustExec("CREATE TABLE t6 (id INT, c1 INT, INDEX idx_c1(c1))")

		var (
			jobID    atomic.Int64
			injected atomic.Bool
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionMultiSchemaChange {
				jobID.Store(job.ID)
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterBatchedMultiSchemaParentJobUpdate",
			func(_ *model.Job, proxyJob *model.Job) {
				if proxyJob.Type == model.ActionModifyTableComment && !injected.Swap(true) {
					require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("injected second sub-job batch panic")`))
				}
			},
		)
		t.Cleanup(func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob")
		})

		err := tk.ExecToErr("ALTER TABLE t6 COMMENT = 'discarded', RENAME INDEX idx_c1 TO idx_c1_new")
		require.Error(t, err)
		require.True(t, injected.Load())

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)
		require.Zero(t, historyJob.BinlogInfo.SchemaVersion)
		require.Nil(t, historyJob.BinlogInfo.TableInfo)
	})
}

func TestRollbackPanicRecovery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")

	type rollbackPanicHarness struct {
		mu            sync.Mutex
		currentJob    *model.Job
		jobID         int64
		cancelled     bool
		panicTimes    []time.Time
		retriedAfterP bool
	}

	setupRollbackPanic := func(
		t *testing.T,
		action model.ActionType,
		retryWait time.Duration,
		errLimit int64,
		maxPanics int, // <= 0 means panic on every rollback step
		panicMsg string,
	) *rollbackPanicHarness {
		t.Helper()
		origWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(retryWait)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(origWait) })
		withDDLErrorCountLimit(t, tk, errLimit)

		h := &rollbackPanicHarness{}
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != action {
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			h.currentJob = job
			h.jobID = job.ID
			if len(h.panicTimes) > 0 && job.IsRollingback() {
				h.retriedAfterP = true
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
			if job.Type != action {
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if !h.cancelled && job.State == model.JobStateRunning && job.SchemaState == model.StateWriteOnly {
				h.cancelled = true
				job.State = model.JobStateCancelling
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", func() {
			h.mu.Lock()
			j := h.currentJob
			shouldPanic := j != nil && j.Type == action && j.IsRollingback() &&
				(maxPanics <= 0 || len(h.panicTimes) < maxPanics)
			if shouldPanic {
				h.panicTimes = append(h.panicTimes, time.Now())
			}
			h.mu.Unlock()
			if shouldPanic {
				panic(panicMsg)
			}
		})
		return h
	}

	t.Run("transient panic during ADD INDEX rollback completes cleanup and allows same-name ADD INDEX", func(t *testing.T) {
		h := setupRollbackPanic(t, model.ActionAddIndex, 10*time.Millisecond, 5, 1, "one transient panic during ADD INDEX rollback")

		tk.MustExec("DROP TABLE IF EXISTS rollback_probe")
		tk.MustExec("CREATE TABLE rollback_probe(a INT, b INT)")
		tk.MustExec("INSERT INTO rollback_probe VALUES (1, 10), (2, 20)")

		err := tk.ExecToErr("ALTER TABLE rollback_probe ADD INDEX idx(a)")
		require.Error(t, err)

		h.mu.Lock()
		gotJobID := h.jobID
		gotPanicked := len(h.panicTimes) == 1
		gotRetried := h.retriedAfterP
		h.mu.Unlock()
		require.True(t, gotPanicked)
		require.True(t, gotRetried)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)
		require.Equal(t, model.StateNone, historyJob.SchemaState)

		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("rollback_probe"))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().Indices)

		// Ordinary DML and same-name ADD INDEX must succeed without manual DROP INDEX.
		tk.MustExec("INSERT INTO rollback_probe VALUES (3, 30)")
		tk.MustExec("UPDATE rollback_probe SET b = 11 WHERE a = 1")
		tk.MustExec("DELETE FROM rollback_probe WHERE a = 2")
		tk.MustQuery("SELECT a, b FROM rollback_probe ORDER BY a").Check(testkit.Rows("1 11", "3 30"))

		tk.MustExec("ALTER TABLE rollback_probe ADD INDEX idx(b)")
		tbl, tblErr = domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("rollback_probe"))
		require.NoError(t, tblErr)
		require.Len(t, tbl.Meta().Indices, 1)
		require.Equal(t, model.StatePublic, tbl.Meta().Indices[0].State)
		require.Equal(t, "b", tbl.Meta().Indices[0].Columns[0].Name.O)
		tk.MustExec("ADMIN CHECK TABLE rollback_probe")
	})

	t.Run("transient panic during ADD PRIMARY KEY rollback clears residual PRIMARY and PreventNullInsertFlag", func(t *testing.T) {
		h := setupRollbackPanic(t, model.ActionAddPrimaryKey, 10*time.Millisecond, 5, 1, "one transient panic during ADD PRIMARY KEY rollback")

		tk.MustExec("DROP TABLE IF EXISTS pk_rollback_probe")
		tk.MustExec("CREATE TABLE pk_rollback_probe(id INT, k VARCHAR(36) DEFAULT NULL)")
		tk.MustExec("INSERT INTO pk_rollback_probe VALUES (1, 'k1'), (2, 'k2')")

		err := tk.ExecToErr("ALTER TABLE pk_rollback_probe ADD PRIMARY KEY (k) NONCLUSTERED")
		require.Error(t, err)

		h.mu.Lock()
		gotJobID := h.jobID
		gotPanicked := len(h.panicTimes) == 1
		h.mu.Unlock()
		require.True(t, gotPanicked)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)
		require.Equal(t, model.StateNone, historyJob.SchemaState)

		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("pk_rollback_probe"))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().Indices)
		require.Zero(t, tbl.Meta().Columns[1].GetFlag())

		// Re-adding PRIMARY KEY (k) NONCLUSTERED must succeed without 1068.
		tk.MustExec("ALTER TABLE pk_rollback_probe ADD PRIMARY KEY (k) NONCLUSTERED")
		tk.MustExec("ADMIN CHECK TABLE pk_rollback_probe")
	})

	t.Run("repeated rollback panics sleep between retries and terminate at error limit", func(t *testing.T) {
		const retryWait = 60 * time.Millisecond
		h := setupRollbackPanic(t, model.ActionAddIndex, retryWait, 3, 0, "persistent panic during ADD INDEX rollback")

		tk.MustExec("DROP TABLE IF EXISTS rollback_limit_probe")
		tk.MustExec("CREATE TABLE rollback_limit_probe(a INT)")
		tk.MustExec("INSERT INTO rollback_limit_probe VALUES (1), (2)")

		err := tk.ExecToErr("ALTER TABLE rollback_limit_probe ADD INDEX idx(a)")
		require.Error(t, err)
		require.ErrorContains(t, err, "panic in handling DDL logic and error count beyond the limitation 3, cancelled")

		h.mu.Lock()
		gotJobID := h.jobID
		gotPanicTimes := append([]time.Time(nil), h.panicTimes...)
		h.mu.Unlock()
		// Initial cancel-to-rollback sets ErrorCount=1; 2 retries (ErrorCount=2,3)
		// each sleep retryWait before the next attempt, and the 3rd panic
		// (ErrorCount=4 > 3) terminates.
		require.Len(t, gotPanicTimes, 3)
		require.GreaterOrEqual(t, gotPanicTimes[1].Sub(gotPanicTimes[0]), retryWait)
		require.GreaterOrEqual(t, gotPanicTimes[2].Sub(gotPanicTimes[1]), retryWait)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, int64(4), historyJob.ErrorCount)
	})

	t.Run("rollback panic followed by updateDDLJob error still paces retries", func(t *testing.T) {
		const retryWait = 60 * time.Millisecond
		h := setupRollbackPanic(t, model.ActionAddIndex, retryWait, 5, 3, "rollback panic with failed job update")

		var updateFails int
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, errP *error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			if job.ID == h.jobID && job.IsRollingback() && len(h.panicTimes) > 0 && updateFails < 2 && *errP == nil {
				updateFails++
				*errP = fmt.Errorf("injected updateDDLJob failure #%d", updateFails)
			}
		})

		tk.MustExec("DROP TABLE IF EXISTS rollback_update_err_probe")
		tk.MustExec("CREATE TABLE rollback_update_err_probe(a INT)")
		tk.MustExec("INSERT INTO rollback_update_err_probe VALUES (1), (2)")

		err := tk.ExecToErr("ALTER TABLE rollback_update_err_probe ADD INDEX idx(a)")
		require.Error(t, err)

		h.mu.Lock()
		gotJobID := h.jobID
		gotPanicTimes := append([]time.Time(nil), h.panicTimes...)
		gotUpdateFails := updateFails
		h.mu.Unlock()
		require.Equal(t, 2, gotUpdateFails)
		require.Len(t, gotPanicTimes, 3)
		// Each of the two failed updateDDLJob attempts after a rollback panic must still sleep retryWait.
		require.GreaterOrEqual(t, gotPanicTimes[1].Sub(gotPanicTimes[0]), retryWait)
		require.GreaterOrEqual(t, gotPanicTimes[2].Sub(gotPanicTimes[1]), retryWait)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)
		tbl, tblErr := domain.GetDomain(tk.Session()).InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("rollback_update_err_probe"))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().Indices)
	})
}

func TestTiFlashNgramBloomOwner(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.t (a text, b text, c varchar(2))")
	tk.MustExec("alter table test.t set tiflash replica 1")
	old := getClonedTableInfoFromDomain(t, "test", "t", dom)
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)

	// Both requests target the same table. Each owner step must merge into the latest metadata.
	const set = "alter table test.t set tiflash ngram_bloom on column "
	other := testkit.NewTestKit(t, store)
	done := make(chan error, 1)
	go func() { done <- other.ExecToErr(set + "b gram_size 2") }()
	err := tk.ExecToErr(set + "a gram_size 3")
	require.NoError(t, <-done)
	require.NoError(t, err)
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 3", "t b 2"))

	// Deliver a request captured before a DROP and same-name ADD. The old ID must not touch the replacement.
	tk.MustExec("alter table test.t drop column a")
	tk.MustExec("alter table test.t add column a text")
	tk.MustExec(set + "a gram_size 2")
	ver := dom.InfoSchema().SchemaMetaVersion()
	ctx := testkit.NewSession(t, store)
	ctx.SetValue(sessionctx.QueryString, set+"a gram_size 3")
	job := &model.Job{
		Version: model.GetJobVerInUse(), Type: model.ActionModifyTiFlashNgramBloom,
		SchemaID: db.ID, SchemaName: db.Name.L, TableID: old.ID, TableName: old.Name.L,
		BinlogInfo: &model.HistoryInfo{},
	}
	args := &model.ModifyTiFlashNgramBloomArgs{ColumnID: old.Columns[0].ID, GramSize: 3}
	err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.ErrorContains(t, err, "public, non-generated string column")
	require.Equal(t, ver, dom.InfoSchema().SchemaMetaVersion())
	// Bypass the SQL executor to verify the owner also rejects impossible gram sizes.
	ctx.SetValue(sessionctx.QueryString, set+"c gram_size 3")
	job = &model.Job{
		Version: model.GetJobVerInUse(), Type: model.ActionModifyTiFlashNgramBloom,
		SchemaID: db.ID, SchemaName: db.Name.L, TableID: old.ID, TableName: old.Name.L,
		BinlogInfo: &model.HistoryInfo{},
	}
	args = &model.ModifyTiFlashNgramBloomArgs{ColumnID: old.Columns[2].ID, GramSize: 3}
	err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.ErrorContains(t, err, "length must be at least GRAM_SIZE")
	require.Equal(t, ver, dom.InfoSchema().SchemaMetaVersion())
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 2", "t b 2"))
}

func TestOwnerNgramBloomFailpoints(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(1))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create table test.t (a text)")
	tk.MustExec("alter table test.t set tiflash replica 1")
	const set = "alter table test.t set tiflash ngram_bloom on column a gram_size 3"
	v := dom.InfoSchema().SchemaMetaVersion()
	cancel := testkit.NewTestKit(t, store)
	var once sync.Once
	const hook = "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep"
	testfailpoint.EnableCall(t, hook, func(job *model.JobW) {
		if job.Type == model.ActionModifyTiFlashNgramBloom {
			once.Do(func() { cancel.MustQuery("admin cancel ddl jobs " + strconv.FormatInt(job.ID, 10)) })
		}
	})
	tk.MustGetErrCode(set, errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, hook)
	require.Equal(t, v, dom.InfoSchema().SchemaMetaVersion())
	tk.MustQuery(bloomConfig).Check(testkit.Rows())

	var attempts atomic.Int32
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionModifyTiFlashNgramBloom {
			attempts.Add(1)
		}
	})
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", "1*return(1)")
	// Also roll back a transaction after the diff has been written. The version
	// is allocated separately, so this attempt leaves a gap in the diff history.
	var jobID, failedVersion atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
		if job.Type == model.ActionModifyTiFlashNgramBloom && job.IsDone() && *err == nil &&
			failedVersion.CompareAndSwap(0, job.BinlogInfo.SchemaVersion) {
			jobID.Store(job.ID)
			*err = fmt.Errorf("injected NGRAM_BLOOM job update failure")
		}
	})
	tk.MustExec(set)
	require.GreaterOrEqual(t, attempts.Load(), int32(3))
	require.Greater(t, failedVersion.Load(), v)
	// Only the successful retry may publish a diff. BR and TiFlash must
	// observe the same final version and the correct logical table.
	reader := meta.NewReader(store.GetSnapshot(kv.MaxVersion))
	diff, err := reader.GetSchemaDiff(failedVersion.Load())
	require.NoError(t, err)
	require.Nil(t, diff)
	history, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
	require.NoError(t, err)
	require.NotNil(t, history)
	require.True(t, history.IsSynced())
	require.False(t, ddl.JobNeedGC(history))
	end := history.BinlogInfo.SchemaVersion
	require.Greater(t, end, failedVersion.Load())
	require.Equal(t, end, dom.InfoSchema().SchemaMetaVersion())
	diff, err = reader.GetSchemaDiff(end)
	require.NoError(t, err)
	require.NotNil(t, diff)
	require.Equal(t, end, diff.Version)
	require.Equal(t, model.ActionModifyTiFlashNgramBloom, diff.Type)
	require.Equal(t, history.SchemaID, diff.SchemaID)
	require.Equal(t, history.TableID, diff.TableID)
	tk.MustQuery(bloomConfig).Check(testkit.Rows("t a 3"))
}

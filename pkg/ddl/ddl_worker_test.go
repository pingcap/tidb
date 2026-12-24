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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/util/callback"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

const testLease = 5 * time.Second

func TestCheckOwner(t *testing.T) {
	_, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	time.Sleep(testLease)
	require.Equal(t, dom.DDL().OwnerManager().IsOwner(), true)
	require.Equal(t, dom.DDL().GetLease(), testLease)
}

func TestInvalidDDLJob(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	job := &model.Job{
		SchemaID:   0,
		TableID:    0,
		Type:       model.ActionNone,
		BinlogInfo: &model.HistoryInfo{},
		Args:       []interface{}{},
	}
	ctx := testNewContext(store)
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := dom.DDL().DoDDLJob(ctx, job)
	require.Equal(t, err.Error(), "[ddl:8204]invalid ddl job type: none")
}

func TestAddBatchJobError(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)
	ctx := testNewContext(store)

	require.Nil(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockAddBatchDDLJobsErr", `return(true)`))
	// Test the job runner should not hang forever.
	job := &model.Job{SchemaID: 1, TableID: 1}
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := dom.DDL().DoDDLJob(ctx, job)
	require.Error(t, err)
	require.Equal(t, err.Error(), "mockAddBatchDDLJobsErr")
	require.Nil(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockAddBatchDDLJobsErr"))
}

func TestParallelDDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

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
	tc := &callback.TestDDLCallback{Do: dom}
	once := sync.Once{}
	var checkErr error
	tc.OnJobRunBeforeExported = func(job *model.Job) {
		// TODO: extract a unified function for other tests.
		once.Do(func() {
			for {
				tk1 := testkit.NewTestKit(t, store)
				tk1.MustExec("begin")
				jobs, err := ddl.GetAllDDLJobs(tk1.Session())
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
				if checkErr != nil {
					break
				}
				if qLen1+qLen2 == jobCnt {
					if qLen2 != 5 {
						checkErr = errors.Errorf("add index jobs cnt %v != 6", qLen2)
					}
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}

	once1 := sync.Once{}
	tc.OnGetJobBeforeExported = func(string) {
		once1.Do(func() {
			for {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("begin")
				jobs, err := ddl.GetAllDDLJobs(tk.Session())
				require.NoError(t, err)
				tk.MustExec("rollback")
				if len(jobs) == jobCnt {
					break
				}
				time.Sleep(time.Millisecond * 20)
			}
		})
	}
	dom.DDL().SetHook(tc)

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

	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t1 add index db1_idx1(c1)")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[0], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t1 add column c3 int")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[1], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t1 add index db1_idxx(c1)")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[2], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t2 drop column c3")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[3], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t1 drop index db1_idx2")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[4], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t2 add index db1_idx2(c2)")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[5], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_2.t3 drop column c4")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[6], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_2.t3 auto_id_cache 1024")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[7], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("alter table test_parallel_ddl_1.t1 add index db1_idx3(c2)")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[8], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
	wg.Run(func() {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("drop database test_parallel_ddl_2")
		rs := tk.MustQuery("select json_extract(@@tidb_last_ddl_info, '$.seq_num')")
		seqIDs[9], _ = strconv.Atoi(rs.Rows()[0][0].(string))
	})
	time.Sleep(5 * time.Millisecond)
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
	require.False(t, ddl.JobNeedGCForTest(job))

	job = &model.Job{Type: model.ActionAddColumn, State: model.JobStateDone}
	require.False(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionAddIndex, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateDone}
	require.True(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionAddIndex, State: model.JobStateRollbackDone}
	require.True(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateRollbackDone}
	require.True(t, ddl.JobNeedGCForTest(job))

	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.False(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateDone},
			{Type: model.ActionAddColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.True(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateDone},
			{Type: model.ActionDropColumn, State: model.JobStateDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateDone},
		}}}
	require.True(t, ddl.JobNeedGCForTest(job))
	job = &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateRollbackDone, MultiSchemaInfo: &model.MultiSchemaInfo{
		SubJobs: []*model.SubJob{
			{Type: model.ActionAddIndex, State: model.JobStateRollbackDone},
			{Type: model.ActionAddColumn, State: model.JobStateRollbackDone},
			{Type: model.ActionRebaseAutoID, State: model.JobStateCancelled},
		}}}
	require.True(t, ddl.JobNeedGCForTest(job))
}

func TestUsingReorgCtx(t *testing.T) {
	_, domain := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)
	d := domain.DDL()

	wg := util.WaitGroupWrapper{}
	wg.Run(func() {
		jobID := int64(1)
		for i := 0; i < 500; i++ {
			d.(ddl.DDLForTest).NewReorgCtx(jobID, 0)
			d.(ddl.DDLForTest).GetReorgCtx(jobID).IsReorgCanceled()
			d.(ddl.DDLForTest).RemoveReorgCtx(jobID)
		}
	})
	wg.Run(func() {
		jobID := int64(1)
		for i := 0; i < 500; i++ {
			d.(ddl.DDLForTest).NewReorgCtx(jobID, 0)
			d.(ddl.DDLForTest).GetReorgCtx(jobID).IsReorgCanceled()
			d.(ddl.DDLForTest).RemoveReorgCtx(jobID)
		}
	})
	wg.Wait()
}

func TestCountForPanicEntryStatePolicy(t *testing.T) {
	origLimit := variable.GetDDLErrorCountLimit()
	variable.SetDDLErrorCountLimit(3)
	t.Cleanup(func() { variable.SetDDLErrorCountLimit(origLimit) })

	t.Run("panic after in-memory transition to Rollingback moves entry Running/Cancelling job to Cancelling", func(t *testing.T) {
		for _, entryState := range []model.JobState{model.JobStateRunning, model.JobStateCancelling} {
			job := &model.Job{
				ID:          301,
				Type:        model.ActionAddPrimaryKey,
				State:       model.JobStateRollingback,
				SchemaState: model.StateDeleteOnly,
			}
			ddl.CountForPanicForTest(job, entryState)
			require.Equal(t, model.JobStateCancelling, job.State)
			require.Equal(t, int64(1), job.ErrorCount)
		}
	})

	t.Run("already-persisted Rollingback job stays Rollingback until error limit", func(t *testing.T) {
		job := &model.Job{
			ID:          302,
			Type:        model.ActionAddIndex,
			State:       model.JobStateRollingback,
			SchemaState: model.StateDeleteOnly,
			ErrorCount:  1,
		}
		ddl.CountForPanicForTest(job, model.JobStateRollingback)
		require.Equal(t, model.JobStateRollingback, job.State)
		require.Equal(t, int64(2), job.ErrorCount)

		ddl.CountForPanicForTest(job, model.JobStateRollingback)
		require.Equal(t, model.JobStateRollingback, job.State)
		require.Equal(t, int64(3), job.ErrorCount)

		ddl.CountForPanicForTest(job, model.JobStateRollingback)
		require.Equal(t, model.JobStateCancelled, job.State)
		require.Equal(t, int64(4), job.ErrorCount)
		require.NotNil(t, job.Error)
		require.ErrorContains(t, job.Error, "panic in handling DDL logic and error count beyond the limitation 3, cancelled")
	})
}

func TestRollbackPanicRecovery(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, 50*time.Millisecond)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")

	type rollbackPanicHarness struct {
		mu            sync.Mutex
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

		origLimit := variable.GetDDLErrorCountLimit()
		tk.MustExec("SET GLOBAL tidb_ddl_error_count_limit = " + strconv.FormatInt(errLimit, 10))
		t.Cleanup(func() {
			tk.MustExec("SET GLOBAL tidb_ddl_error_count_limit = " + strconv.FormatInt(origLimit, 10))
		})

		h := &rollbackPanicHarness{}
		hook := &callback.TestDDLCallback{Do: dom}
		hook.OnJobRunBeforeExported = func(job *model.Job) {
			if job.Type != action {
				return
			}
			h.mu.Lock()
			h.jobID = job.ID
			shouldPanic := job.IsRollingback() && (maxPanics <= 0 || len(h.panicTimes) < maxPanics)
			if len(h.panicTimes) > 0 && job.IsRollingback() {
				h.retriedAfterP = true
			}
			if shouldPanic {
				h.panicTimes = append(h.panicTimes, time.Now())
			}
			h.mu.Unlock()
			if shouldPanic {
				require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*panic("`+panicMsg+`")`))
			}
		}
		hook.OnJobRunAfterExported = func(job *model.Job) {
			if job.Type != action {
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if !h.cancelled && job.State == model.JobStateRunning && job.SchemaState == model.StateWriteOnly {
				h.cancelled = true
				job.State = model.JobStateCancelling
			}
		}
		origHook := dom.DDL().GetHook()
		dom.DDL().SetHook(hook)
		t.Cleanup(func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob")
			dom.DDL().SetHook(origHook)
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

		tbl, tblErr := dom.InfoSchema().TableByName(model.NewCIStr("test"), model.NewCIStr("rollback_probe"))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().Indices)

		tk.MustExec("ALTER TABLE rollback_probe ADD INDEX idx(b)")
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

		tbl, tblErr := dom.InfoSchema().TableByName(model.NewCIStr("test"), model.NewCIStr("pk_rollback_probe"))
		require.NoError(t, tblErr)
		require.Empty(t, tbl.Meta().Indices)
		require.Zero(t, tbl.Meta().Columns[1].GetFlag())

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
		require.Len(t, gotPanicTimes, 3)
		require.GreaterOrEqual(t, gotPanicTimes[1].Sub(gotPanicTimes[0]), retryWait)
		require.GreaterOrEqual(t, gotPanicTimes[2].Sub(gotPanicTimes[1]), retryWait)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, int64(4), historyJob.ErrorCount)
	})

	t.Run("multi-schema rollback subjob panics count toward parent error limit and pace retries", func(t *testing.T) {
		const retryWait = 60 * time.Millisecond
		origWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(retryWait)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(origWait) })

		origLimit := variable.GetDDLErrorCountLimit()
		tk.MustExec("SET GLOBAL tidb_ddl_error_count_limit = 2")
		t.Cleanup(func() {
			tk.MustExec("SET GLOBAL tidb_ddl_error_count_limit = " + strconv.FormatInt(origLimit, 10))
		})

		var (
			mu         sync.Mutex
			jobID      int64
			cancelled  bool
			panicTimes []time.Time
		)
		hook := &callback.TestDDLCallback{Do: dom}
		hook.OnJobRunBeforeExported = func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			mu.Lock()
			jobID = job.ID
			shouldPanic := job.IsRollingback()
			if shouldPanic {
				panicTimes = append(panicTimes, time.Now())
			}
			mu.Unlock()
			if shouldPanic {
				// Let outer multi-schema step enter onMultiSchemaChange and trigger panic inside the nested sub-job's runDDLJob.
				require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob", `1*off->1*panic("multi-schema rollback subjob panic")`))
			}
		}
		hook.OnJobRunAfterExported = func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if !cancelled && job.State == model.JobStateRunning && job.MultiSchemaInfo != nil {
				for _, sub := range job.MultiSchemaInfo.SubJobs {
					if sub.Type == model.ActionAddIndex && sub.SchemaState == model.StateWriteOnly {
						cancelled = true
						job.State = model.JobStateCancelling
						break
					}
				}
			}
		}
		origHook := dom.DDL().GetHook()
		dom.DDL().SetHook(hook)
		t.Cleanup(func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob")
			dom.DDL().SetHook(origHook)
		})

		tk.MustExec("DROP TABLE IF EXISTS multi_rollback_limit_probe")
		tk.MustExec("CREATE TABLE multi_rollback_limit_probe(a INT)")
		tk.MustExec("INSERT INTO multi_rollback_limit_probe VALUES (1), (2)")

		err := tk.ExecToErr("ALTER TABLE multi_rollback_limit_probe ADD COLUMN c INT, ADD INDEX idx(a)")
		require.Error(t, err)
		require.ErrorContains(t, err, "panic in handling DDL logic and error count beyond the limitation 2, cancelled")

		mu.Lock()
		gotJobID := jobID
		gotPanicTimes := append([]time.Time(nil), panicTimes...)
		mu.Unlock()
		// Cancel-to-rollback sets parent ErrorCount=1; 1st rollback panic increments to 2 (sleeps retryWait),
		// 2nd rollback panic increments to 3 (> 2) and terminates cleanly.
		require.Len(t, gotPanicTimes, 2)
		require.GreaterOrEqual(t, gotPanicTimes[1].Sub(gotPanicTimes[0]), retryWait)

		historyJob, histErr := ddl.GetHistoryJobByID(tk.Session(), gotJobID)
		require.NoError(t, histErr)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateCancelled, historyJob.State)
		require.Equal(t, int64(3), historyJob.ErrorCount)
	})
}

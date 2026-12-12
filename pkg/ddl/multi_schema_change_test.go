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

package ddl_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMultiSchemaChangeRetryMissingReorgHandle(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	observer := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, v int)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	originalFastReorg := vardef.EnableFastReorg.Swap(false)
	t.Cleanup(func() { vardef.EnableFastReorg.Store(originalFastReorg) })
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })
	tk.MustExec("set global tidb_ddl_error_count_limit = 3")
	t.Cleanup(func() { tk.MustExec("set global tidb_ddl_error_count_limit = default") })

	const sql = "alter table t add index idx(v), add column c int default 42"
	var removed, retried atomic.Bool
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Query != sql || job.Type != model.ActionMultiSchemaChange {
			return
		}
		sub := job.MultiSchemaInfo.SubJobs[0]
		if removed.Load() && meta.ErrDDLReorgElementNotExist.Equal(job.Error) && retried.CompareAndSwap(false, true) {
			assert.Zero(t, sub.SnapshotVer, "the next step must reinitialize the missing handle")
			assert.Equal(t, model.StateWriteReorganization, sub.SchemaState)
		}
		if sub.SchemaState == model.StateWriteReorganization && sub.SnapshotVer != 0 && removed.CompareAndSwap(false, true) {
			_, err := sqlexec.ExecSQL(ctx, observer.Session().GetSQLExecutor(),
				"delete from mysql.tidb_ddl_reorg where job_id = %?", job.ID)
			if assert.NoError(t, err) {
				assert.EqualValues(t, 1, observer.Session().GetSessionVars().StmtCtx.AffectedRows())
			}
		}
	})

	tk.MustExec(sql)
	require.True(t, removed.Load())
	require.True(t, retried.Load())
	tk.MustQuery("select v, c from t force index(idx) order by v").Check(testkit.Rows("10 42", "20 42"))
	tk.MustExec("admin check table t")
}

func TestMultiSchemaChangeRollbackDoesNotLeakBinlogInfo(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableStorageClass = true
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table rollback_history (id int primary key) partition by hash(id) partitions 2")

	// The comment sub-job finishes before the storage class sub-job rejects
	// assigning a tier to a named HASH partition. Both writes must be rolled back.
	const sql = `alter table rollback_history comment = 'should_rollback', engine_attribute = '{"storage_class":[{"tier":"IA","names_in":["p0"]}]}'`
	tk.MustGetErrCode(sql, errno.ErrStorageClassInvalidSpec)
	tk.MustQuery("select table_comment from information_schema.tables where table_schema = 'test' and table_name = 'rollback_history'").
		Check(testkit.Rows(""))

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	rows, err := sqlexec.ExecSQL(ctx, tk.Session().GetSQLExecutor(),
		"select job_meta from mysql.tidb_ddl_history where db_name = 'test' and table_name = 'rollback_history' order by job_id desc limit 1")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	var job model.Job
	require.NoError(t, job.Decode(rows[0].GetBytes(0)))
	require.Equal(t, sql, job.Query)
	require.Equal(t, model.JobStateRollbackDone, job.State)
	require.NotNil(t, job.BinlogInfo)
	require.Zero(t, job.LastSchemaVersion)
	require.Zero(t, job.BinlogInfo.SchemaVersion, "history must not contain a rolled-back schema version")
	require.Nil(t, job.BinlogInfo.TableInfo, "history must not contain a rolled-back TableInfo")
}

func TestMultiSchemaChangeSetSchemaDiffRetry(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, d1 int)")
	tk.MustExec("insert into t values (1, 10)")
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })
	originalLimit := kv.TxnTotalSizeLimit.Load()
	t.Cleanup(func() { kv.TxnTotalSizeLimit.Store(originalLimit) })

	const sql = "alter table t add column c2 int default 42, drop column d1"
	var limit atomic.Uint64
	limit.Store(750)
	var batchFinished, injected, rolledBack atomic.Bool
	var notifications atomic.Int32
	var mu sync.Mutex
	var before, after []*model.SubJob
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
		job := jobW.Job
		if job.Query != sql || injected.Load() {
			return
		}
		subs := job.MultiSchemaInfo.SubJobs
		if subs[0].Revertible || subs[1].Revertible || job.ReorgMeta == nil ||
			job.ReorgMeta.AnalyzeState == model.AnalyzeStateNone || job.ReorgMeta.AnalyzeState == model.AnalyzeStateRunning {
			return
		}
		mu.Lock()
		before = []*model.SubJob{subs[0].Clone(), subs[1].Clone()}
		mu.Unlock()
		batchFinished.Store(false)
		kv.TxnTotalSizeLimit.Store(limit.Load())
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAsyncNotifyEvent", func(job *model.Job, err *error) {
		if job.Query == sql && job.Type == model.ActionAddColumn && *err == nil {
			notifications.Add(1)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterBatchedMultiSchemaParentJobUpdate", func(job, proxyJob *model.Job) {
		if job.Query == sql && proxyJob.MultiSchemaInfo.Seq == 1 && proxyJob.Error == nil {
			batchFinished.Store(true)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		// Restore the default before job persistence or the rollback transaction.
		kv.TxnTotalSizeLimit.Store(originalLimit)
		if job.Query != sql || injected.Load() || job.Error == nil {
			return
		}
		if batchFinished.Load() {
			// Both sub-jobs succeeded, so the next write is the batch schema diff.
			injected.Store(true)
		} else if _, size, ok := strings.Cut(job.Error.Error(), "size: "); ok {
			// Allow each earlier write, stopping at the first post-loop write.
			if n, err := strconv.ParseUint(strings.TrimSpace(size), 10, 64); err == nil {
				limit.Store(n + 1)
			}
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
		if job.Query == sql && injected.Load() {
			mu.Lock()
			after = []*model.SubJob{job.MultiSchemaInfo.SubJobs[0].Clone(), job.MultiSchemaInfo.SubJobs[1].Clone()}
			mu.Unlock()
			rolledBack.Store(true)
		}
	})

	tk.MustExec(sql)
	require.True(t, injected.Load(), "must fail at the post-loop SetSchemaDiff")
	require.True(t, rolledBack.Load(), "async notification must force transaction rollback")
	// The broken implementation returns success but leaves c2 non-public.
	tk.MustQuery("select id, c2 from t").Check(testkit.Rows("1 42"))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, before, after, "rollback must restore every sub-job before persistence")
	require.GreaterOrEqual(t, notifications.Load(), int32(2), "retry must republish the add-column notification")
}

func readPersistedDDLJobBytes(tk *testkit.TestKit, jobID int64) ([]byte, error) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	rows, err := sqlexec.ExecSQL(
		ctx, tk.Session().GetSQLExecutor(),
		"select job_meta from mysql.tidb_ddl_job where job_id = %?", jobID,
	)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return slices.Clone(rows[0].GetBytes(0)), nil
}

func TestMultiSchemaChangeWithoutAsyncNotifySetSchemaDiffAndResetRetry(t *testing.T) {
	t.Run("batched_set_schema_diff_without_async_notify", func(t *testing.T) {
		// Neither MODIFY TABLE COMMENT nor DROP COLUMN calls asyncNotifyEvent.
		// Seq 0 (COMMENT) is retryable on UpdateTable error and calls FinishTableJob
		// with non-zero SchemaVersion and TableInfo; Seq 1 (DROP COLUMN, SkipVersion=true)
		// keeps TableInfo byte length unchanged. Inject an error at the post-loop
		// SetSchemaDiff so the failed step must restore both sub-jobs.
		const sql = "alter table t comment = 'v2', drop column d1"

		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		checkTK := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, c1 int default 42, d1 int)")
		tk.MustExec("insert into t values (1, 7, 10)")
		originalWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })
		var batchFinished, injected, rolledBack, capturedPersisted atomic.Bool
		var dirtyBinlogVer atomic.Int64
		var dirtyHasTbl atomic.Bool
		var mu sync.Mutex
		var beforeErrorCount int64
		var beforeSchemaState model.SchemaState
		var beforeSubJobs []*model.SubJob
		var persistedBytes, jobWBytes []byte
		var queryErr error

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
			job := jobW.Job
			if job.Query != sql {
				return
			}
			if injected.Load() {
				if !capturedPersisted.Swap(true) {
					raw, err := readPersistedDDLJobBytes(checkTK, job.ID)
					mu.Lock()
					persistedBytes = raw
					jobWBytes = slices.Clone(jobW.Bytes)
					queryErr = err
					mu.Unlock()
				}
				return
			}
			subs := job.MultiSchemaInfo.SubJobs
			if !job.IsRunning() || subs[0].Revertible || subs[1].Revertible || job.ReorgMeta == nil ||
				job.ReorgMeta.AnalyzeState == model.AnalyzeStateNone ||
				job.ReorgMeta.AnalyzeState == model.AnalyzeStateRunning {
				return
			}
			mu.Lock()
			beforeErrorCount = job.ErrorCount
			beforeSchemaState = job.SchemaState
			beforeSubJobs = []*model.SubJob{subs[0].Clone(), subs[1].Clone()}
			mu.Unlock()
			batchFinished.Store(false)
		})
		testfailpoint.EnableCall(
			t, "github.com/pingcap/tidb/pkg/ddl/afterBatchedMultiSchemaParentJobUpdate",
			func(job, proxyJob *model.Job) {
				if job.Query == sql && proxyJob.MultiSchemaInfo.Seq == 1 && proxyJob.Error == nil {
					if job.BinlogInfo != nil {
						dirtyBinlogVer.Store(job.BinlogInfo.SchemaVersion)
						dirtyHasTbl.Store(job.BinlogInfo.TableInfo != nil)
					}
					batchFinished.Store(true)
				}
			},
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSetMultiSchemaDiff", func(job *model.Job, err *error) {
			if job.Query == sql && batchFinished.Load() && injected.CompareAndSwap(false, true) {
				*err = errors.New("injected post-loop SetSchemaDiff error")
			}
		})
		testfailpoint.EnableCall(
			t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint",
			func(job *model.Job) {
				if job.Query == sql && injected.Load() {
					rolledBack.Store(true)
				}
			},
		)

		tk.MustExec(sql)
		require.True(t, injected.Load(), "must fail at post-loop SetSchemaDiff")
		require.Positive(t, dirtyBinlogVer.Load(), "Seq 0 must dirty BinlogInfo.SchemaVersion in memory before failure")
		require.True(t, dirtyHasTbl.Load(), "Seq 0 must dirty BinlogInfo.TableInfo in memory before failure")
		require.True(t, capturedPersisted.Load(), "must inspect persisted mysql.tidb_ddl_job before retry")

		mu.Lock()
		defer mu.Unlock()
		require.NoError(t, queryErr)
		require.NotEmpty(t, persistedBytes)
		require.Equal(t, jobWBytes, persistedBytes)

		persisted := &model.Job{}
		require.NoError(t, persisted.Decode(persistedBytes))
		require.Equal(t, beforeErrorCount+1, persisted.ErrorCount)
		require.NotNil(t, persisted.BinlogInfo)
		require.Zero(t, persisted.BinlogInfo.SchemaVersion)
		require.Nil(t, persisted.BinlogInfo.TableInfo)
		require.Equal(t, beforeSchemaState, persisted.SchemaState)
		require.Zero(t, persisted.LastSchemaVersion)
		require.Equal(t, beforeSubJobs, persisted.MultiSchemaInfo.SubJobs)
		require.True(t, rolledBack.Load(), "post-loop SetSchemaDiff error must roll back full transaction")

		tk.MustExec("insert into t (id) values (2)")
		tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 7", "2 42"))
		tk.MustQuery("select table_comment from information_schema.tables where table_schema = 'test' and table_name = 't'").
			Check(testkit.Rows("v2"))
	})

	t.Run("step_reset_without_must_rollback_txn", func(t *testing.T) {
		// Neither SET DEFAULT nor DROP COLUMN calls asyncNotifyEvent.
		const sql = "alter table t alter column c1 set default 42, drop column d1"

		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		checkTK := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, c1 int default 10, d1 int)")
		tk.MustExec("insert into t values (1, 7, 10)")
		originalWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })
		t.Cleanup(func() { _ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr") })

		var injected, rolledBack, capturedDirty, capturedPersisted atomic.Bool
		var mu sync.Mutex
		var beforeSchemaState, dirtySubSchemaState model.SchemaState
		var dirtySubRevertible bool
		var beforeSubJobs []*model.SubJob
		var persistedBytes, jobWBytes []byte
		var fpErr, queryErr error

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
			job := jobW.Job
			if job.Query != sql {
				return
			}
			if injected.Load() {
				if !capturedPersisted.Swap(true) {
					raw, err := readPersistedDDLJobBytes(checkTK, job.ID)
					mu.Lock()
					persistedBytes = raw
					jobWBytes = slices.Clone(jobW.Bytes)
					queryErr = err
					mu.Unlock()
				}
				return
			}
			subs := job.MultiSchemaInfo.SubJobs
			if !subs[0].Revertible && subs[1].Revertible && !injected.Swap(true) {
				err := failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", "1*return(1)")
				mu.Lock()
				beforeSchemaState = job.SchemaState
				beforeSubJobs = []*model.SubJob{subs[0].Clone(), subs[1].Clone()}
				fpErr = err
				mu.Unlock()
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
			if job.Query == sql && injected.Load() && !capturedDirty.Swap(true) {
				_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr")
				mu.Lock()
				dirtySubRevertible = job.MultiSchemaInfo.SubJobs[1].Revertible
				dirtySubSchemaState = job.MultiSchemaInfo.SubJobs[1].SchemaState
				mu.Unlock()
			}
		})
		testfailpoint.EnableCall(
			t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint",
			func(job *model.Job) {
				if job.Query == sql && injected.Load() {
					rolledBack.Store(true)
				}
			},
		)

		tk.MustExec(sql)
		require.True(t, injected.Load(), "must fail on DROP COLUMN revertible step")
		require.True(t, rolledBack.Load(), "step failure must roll back via stepSavepoint")
		require.True(t, capturedDirty.Load())
		require.True(t, capturedPersisted.Load(), "must inspect persisted mysql.tidb_ddl_job before retry")

		mu.Lock()
		defer mu.Unlock()
		require.NoError(t, fpErr)
		require.False(t, dirtySubRevertible, "step must dirty SubJob.Revertible before sess.Reset()")
		require.Equal(t, model.StatePublic, dirtySubSchemaState, "step must dirty SubJob.SchemaState before sess.Reset()")
		require.NoError(t, queryErr)
		require.NotEmpty(t, persistedBytes)
		require.Equal(t, jobWBytes, persistedBytes)

		persisted := &model.Job{}
		require.NoError(t, persisted.Decode(persistedBytes))
		require.Equal(t, int64(1), persisted.ErrorCount)
		require.NotNil(t, persisted.BinlogInfo)
		require.Zero(t, persisted.BinlogInfo.SchemaVersion)
		require.Nil(t, persisted.BinlogInfo.TableInfo)
		require.Equal(t, beforeSchemaState, persisted.SchemaState)
		require.Zero(t, persisted.LastSchemaVersion)
		require.Equal(t, beforeSubJobs, persisted.MultiSchemaInfo.SubJobs)

		tk.MustExec("insert into t (id) values (2)")
		tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 7", "2 42"))
	})

	t.Run("analyze_timeout_preserved_across_metadata_update_error", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_analyze_timeout (a int, b int)")
		tk.MustExec("insert into t_analyze_timeout values (1, 1)")
		tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
		t.Cleanup(func() {
			tk.MustExec("set @@tidb_stats_update_during_ddl = 0")
		})
		originalWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })

		oldCheckInterval := ddl.DefaultAnalyzeCheckInterval
		oldCumulativeTimeout := ddl.DefaultCumulativeTimeout
		ddl.DefaultAnalyzeCheckInterval = 25 * time.Millisecond
		ddl.DefaultCumulativeTimeout = 10 * time.Millisecond
		releaseAnalyze := make(chan struct{})
		analyzeExited := make(chan struct{})
		var (
			releaseOnce    sync.Once
			exitedOnce     sync.Once
			analyzeStarted atomic.Bool
		)

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable", func() {
			analyzeStarted.Store(true)
			<-releaseAnalyze
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAnalyzeTable", func(_ *error) {
			exitedOnce.Do(func() { close(analyzeExited) })
		})
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockAnalyzeTimeout", "1*return(1)")
		// Register after EnableCall so LIFO cleanup releases and drains the
		// background ANALYZE goroutine while afterAnalyzeTable is still active.
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseAnalyze) })
			if analyzeStarted.Load() {
				select {
				case <-analyzeExited:
				case <-time.After(5 * time.Second):
				}
			}
			ddl.DefaultAnalyzeCheckInterval = oldCheckInterval
			ddl.DefaultCumulativeTimeout = oldCumulativeTimeout
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr")
		})

		var (
			jobID                atomic.Int64
			analyzeDoneCalls     atomic.Int64
			injectedMetaErr      atomic.Bool
			rolledBack           atomic.Bool
			restoredAnalyzeState atomic.Int32
			fpErr                error
			mu                   sync.Mutex
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/analyzeTableDone", func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			jobID.Store(job.ID)
			analyzeDoneCalls.Add(1)
			if !injectedMetaErr.Swap(true) {
				// Raise timeout before injecting the transient metadata write error so
				// a retry that wrongly resets AnalyzeState back to Running would stall
				// and re-enter startAnalyzeAndWait instead of advancing immediately.
				ddl.DefaultCumulativeTimeout = 10 * time.Second
				err := failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", "1*return(1)")
				mu.Lock()
				fpErr = err
				mu.Unlock()
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
			if job.Type == model.ActionMultiSchemaChange && injectedMetaErr.Load() && job.ID == jobID.Load() {
				rolledBack.Store(true)
				if job.ReorgMeta != nil {
					restoredAnalyzeState.Store(int32(job.ReorgMeta.AnalyzeState))
				}
			}
		})

		tk.MustExec("alter table t_analyze_timeout add index idx_a(a), add column c int")

		mu.Lock()
		gotFPErr := fpErr
		mu.Unlock()
		require.NoError(t, gotFPErr)
		require.True(t, injectedMetaErr.Load())
		require.True(t, rolledBack.Load(), "transient updateVersionAndTableInfo error must discard step via stepSavepoint")
		require.Equal(t, int32(model.AnalyzeStateTimeout), restoredAnalyzeState.Load())
		require.Equal(t, int64(1), analyzeDoneCalls.Load(), "retry must not re-enter startAnalyzeAndWait after timeout")

		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		require.NotNil(t, historyJob.ReorgMeta)
		require.Equal(t, int8(model.AnalyzeStateTimeout), historyJob.ReorgMeta.AnalyzeState)

		tk.MustExec("admin check table t_analyze_timeout")
		tk.MustExec("insert into t_analyze_timeout (a, b, c) values (2, 2, 3)")
		tk.MustQuery("select a, b, c from t_analyze_timeout use index(idx_a) order by a").Check(testkit.Rows("1 1 <nil>", "2 2 3"))
	})
}

func TestMultiSchemaChangeAddColumnsCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t (a int);")
	tk.MustExec("insert into t values (1);")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'c' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	sql := "alter table t add column b int default 2, add column c int default 3, add column d int default 4;"
	tk.MustGetErrCode(sql, errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelDone(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1"))
}

func TestMultiSchemaChangeAddColumnsParallel(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int default 1);")
	tk.MustExec("insert into t values ();")
	putTheSameDDLJobTwice(t, func() {
		tk.MustExec("alter table t add column if not exists b int default 2, " +
			"add column if not exists c int default 3;")
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Note 1060 Duplicate column name 'b'",
			"Note 1060 Duplicate column name 'c'",
		))
	})
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2 3"))
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int);")
	putTheSameDDLJobTwice(t, func() {
		tk.MustGetErrCode("alter table t add column b int, add column c int;", errno.ErrDupFieldName)
	})
}

func TestMultiSchemaChangeDropColumnsCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test for cancelling the job in a middle state.
	tk.MustExec("create table t (a int default 1, b int default 2, c int default 3, d int default 4);")
	tk.MustExec("insert into t values ();")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'a' is in delete-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateDeleteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustExec("alter table t drop column b, drop column a, drop column d;")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelFailed(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("3"))

	// Test for cancelling the job in public.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int default 1, b int default 2, c int default 3, d int default 4);")
	tk.MustExec("insert into t values ();")
	hook = newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'a' is in public.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StatePublic
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t drop column b, drop column a, drop column d;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelDone(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2 3 4"))
}

func TestMultiSchemaChangeDropIndexedColumnsCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test for cancelling the job in a middle state.
	tk.MustExec("create table t (a int default 1, b int default 2, c int default 3, d int default 4, " +
		"index(a), index(b), index(c), index(d));")
	tk.MustExec("insert into t values ();")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'a' is in delete-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateDeleteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustExec("alter table t drop column b, drop column a, drop column d;")
	hook.MustCancelFailed(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("3"))
}

func TestMultiSchemaChangeDropColumnsParallel(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int);")
	putTheSameDDLJobTwice(t, func() {
		tk.MustExec("alter table t drop column if exists b, drop column if exists c;")
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Note 1091 column b doesn't exist",
			"Note 1091 column c doesn't exist"))
	})
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, c int);")
	putTheSameDDLJobTwice(t, func() {
		tk.MustGetErrCode("alter table t drop column b, drop column a;", errno.ErrCantDropFieldOrKey)
	})
}

func TestMultiSchemaChangeRenameColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	// unsupported ddl operations
	{
		// Test add and rename to same column name
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t rename column b to c, add column c int", errno.ErrUnsupportedDDLOperation)

		// Test add column related with rename column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t rename column b to c, add column e int after b", errno.ErrUnsupportedDDLOperation)

		// Test drop and rename with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t drop column b, rename column b to c", errno.ErrUnsupportedDDLOperation)

		// Test add index and rename with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t rename column b to c, add index t1(a, b)", errno.ErrUnsupportedDDLOperation)
	}

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
	tk.MustExec("insert into t values ();")
	tk.MustExec("alter table t rename column b to c, add column e int default 3")
	tk.MustQuery("select c from t").Check(testkit.Rows("2"))
	tk.MustQuery("select * from t").Check(testkit.Rows("1 2 3"))

	// Test cancel job with rename columns
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2)")
	tk.MustExec("insert into t values ()")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'c' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 2)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t add column c int default 3, rename column b to d;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	tk.MustQuery("select b from t").Check(testkit.Rows("2"))
	tk.MustGetErrCode("select d from t", errno.ErrBadField)

	// Test dml stmts when do rename
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2)")
	tk.MustExec("insert into t values ()")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionMultiSchemaChange, job.Type)
		if job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization {
			rs, _ := tk2.Exec("select b from t")
			assert.Equal(t, tk2.ResultSetToResult(rs, "").Rows()[0][0], "2")
		}
	})
	tk.MustExec("alter table t add column c int default 3, rename column b to d;")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	tk.MustQuery("select d from t").Check(testkit.Rows("2"))
	tk.MustGetErrCode("select b from t", errno.ErrBadField)
}

func TestMultiSchemaChangeAlterColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// unsupported ddl operations
	{
		// Test alter and drop with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t alter column b set default 3, drop column b", errno.ErrUnsupportedDDLOperation)

		// Test alter and rename with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t alter column b set default 3, rename column b to c", errno.ErrUnsupportedDDLOperation)

		// Test alter and drop modify same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t alter column b set default 3, modify column b double", errno.ErrUnsupportedDDLOperation)
	}

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select * from t").Check(testkit.Rows("1 2"))
	tk.MustExec("alter table t rename column a to c, alter column b set default 3;")
	tk.MustExec("truncate table t;")
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select * from t").Check(testkit.Rows("1 3"))

	// Test cancel job with alter columns
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2)")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'a' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 2)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t add column c int default 3, alter column b set default 3;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	tk.MustExec("insert into t values ()")
	tk.MustQuery("select * from t").Check(testkit.Rows("1 2"))

	// Test dml stmts when do alter
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2)")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionMultiSchemaChange, job.Type)
		if job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteOnly {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("insert into test.t values ()")
		}
	})
	tk.MustExec("alter table t add column c int default 3, alter column b set default 3;")
	tk.MustQuery("select * from t").Check(testkit.Rows("1 2 3"))
}

func TestMultiSchemaChangeChangeColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// unsupported ddl operations
	{
		// Test change and drop with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t change column b c double, drop column b", errno.ErrUnsupportedDDLOperation)

		// Test change and add with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2);")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t change column b c double, add column c int", errno.ErrUnsupportedDDLOperation)

		// Test add index and rename with same column
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
		tk.MustExec("insert into t values ();")
		tk.MustGetErrCode("alter table t change column b c double, add index t1(a, b)", errno.ErrUnsupportedDDLOperation)
	}

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
	tk.MustExec("insert into t values ();")
	tk.MustExec("alter table t rename column b to c, change column a e bigint default 3;")
	tk.MustQuery("select e,c from t").Check(testkit.Rows("1 2"))
	tk.MustExec("truncate table t;")
	tk.MustExec("insert into t values ();")
	tk.MustQuery("select e,c from t").Check(testkit.Rows("3 2"))

	// Test cancel job with change columns
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2)")
	tk.MustExec("insert into t values ()")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'c' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 2)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t add column c int default 3, change column b d bigint default 4;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	tk.MustQuery("select b from t").Check(testkit.Rows("2"))
	tk.MustGetErrCode("select d from t", errno.ErrBadField)
}

func TestMultiSchemaChangeRenameTable(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int default 1, b int default 2, index t(a, b));")
	tk.MustExec("insert into t values (1, 2);")
	var wg sync.WaitGroup
	var once sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionRenameTable || job.SchemaState != model.StateNone {
			return
		}
		once.Do(func() {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := tk.Exec("alter table t rename column b to c, change column a e bigint default 3;")
				assert.Error(t, err)
			}()
		})
	})
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("alter table t rename to t1")
	wg.Wait()

	tk2.MustQuery("select * from t1").Check(testkit.Rows("1 2"))
	tk2.MustExec("admin check table t1;")
	tk2.MustExec("alter table t1 rename column b to c, change column a e bigint default 3;")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
}
func TestMultiSchemaChangeAddIndexesCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test cancel successfully.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, c int);")
	tk.MustExec("insert into t values (1, 2, 3);")
	cancelHook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel the job when index 't2' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 1)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustGetErrCode("alter table t "+
		"add index t(a, b), add index t1(a), "+
		"add index t2(a), add index t3(a, b);", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelDone(t)
	tk.MustQuery("show index from t;").Check(testkit.Rows( /* no index */ ))
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2 3"))
	tk.MustExec("admin check table t;")

	// Test cancel failed when some sub-jobs have been finished.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, c int);")
	tk.MustExec("insert into t values (1, 2, 3);")
	cancelHook = newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel the job when index 't1' is in public.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 1)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StatePublic
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustExec("alter table t add index t(a, b), add index t1(a), " +
		"add index t2(a), add index t3(a, b);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelFailed(t)
	tk.MustQuery("select * from t use index(t, t1, t2, t3);").Check(testkit.Rows("1 2 3"))
	tk.MustExec("admin check table t;")
}

func TestMultiSchemaChangeDropIndexesCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	// Test for cancelling the job in a middle state.
	tk.MustExec("create table t (a int, b int, index(a), unique index(b), index idx(a, b));")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateDeleteOnly
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustExec("alter table t drop index a, drop index b, drop index idx;")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelFailed(t)
	tk.MustGetErrCode("select * from t use index (a);", errno.ErrKeyDoesNotExist)
	tk.MustGetErrCode("select * from t use index (b);", errno.ErrKeyDoesNotExist)
	tk.MustGetErrCode("select * from t use index (idx);", errno.ErrKeyDoesNotExist)

	// Test for cancelling the job in none state.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, index(a), unique index(b), index idx(a, b));")
	hook = newCancelJobHook(t, store, func(job *model.Job) bool {
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StatePublic
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t drop index a, drop index b, drop index idx;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelDone(t)
	tk.MustQuery("select * from t use index (a);").Check(testkit.Rows())
	tk.MustQuery("select * from t use index (b);").Check(testkit.Rows())
	tk.MustQuery("select * from t use index (idx);").Check(testkit.Rows())
}

func TestMultiSchemaChangeDropIndexesParallel(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int, index(a), index(b), index(c));")
	putTheSameDDLJobTwice(t, func() {
		tk.MustExec("alter table t drop index if exists b, drop index if exists c;")
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Note 1091 index b doesn't exist",
			"Note 1091 index c doesn't exist"))
	})
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int, c int, index (a), index(b), index(c));")
	putTheSameDDLJobTwice(t, func() {
		tk.MustGetErrCode("alter table t drop index b, drop index a;", errno.ErrCantDropFieldOrKey)
	})
}

func TestMultiSchemaChangeRenameIndexes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test rename index.
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int, c int, index t(a), index t1(b))")
	tk.MustExec("alter table t rename index t to x, rename index t1 to x1")
	tk.MustExec("select * from t use index (x);")
	tk.MustExec("select * from t use index (x1);")
	tk.MustGetErrCode("select * from t use index (t);", errno.ErrKeyDoesNotExist)
	tk.MustGetErrCode("select * from t use index (t1);", errno.ErrKeyDoesNotExist)

	// Test drop and rename same index.
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int, c int, index t(a))")
	tk.MustGetErrCode("alter table t drop index t, rename index t to t1", errno.ErrUnsupportedDDLOperation)

	// Test add and rename to same index name.
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int, c int, index t(a))")
	tk.MustGetErrCode("alter table t add index t1(b), rename index t to t1", errno.ErrUnsupportedDDLOperation)

	// Test drop column with rename index.
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2, c int default 3, index t(a))")
	tk.MustExec("insert into t values ();")
	tk.MustExec("alter table t drop column a, rename index t to x")
	tk.MustGetErrCode("select * from t use index (x);", errno.ErrKeyDoesNotExist)
	tk.MustQuery("select * from t;").Check(testkit.Rows("2 3"))

	// Test cancel job with renameIndex
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int default 1, b int default 2, index t(a))")
	tk.MustExec("insert into t values ()")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		// Cancel job when the column 'c' is in write-reorg.
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 2)
		return job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustGetErrCode("alter table t add column c int default 3, rename index t to t1;", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	tk.MustQuery("select * from t use index (t);").Check(testkit.Rows("1 2"))
	tk.MustGetErrCode("select * from t use index (t1);", errno.ErrKeyDoesNotExist)
}

func TestMultiSchemaChangeModifyColumnsCancelled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	// Test for cancelling the job in a middle state.
	tk.MustExec("create table t (a int, b int, c int, index i1(a), unique index i2(b), index i3(a, b));")
	tk.MustExec("insert into t values (1, 2, 3);")
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		assertMultiSchema(t, job, 3)
		return job.MultiSchemaInfo.SubJobs[2].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	sql := "alter table t modify column a tinyint, modify column b bigint, modify column c char(20);"
	tk.MustGetErrCode(sql, errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	hook.MustCancelDone(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2 3"))
	tk.MustQuery("select * from t use index (i1, i2, i3);").Check(testkit.Rows("1 2 3"))
	tk.MustExec("admin check table t;")
	tk.MustQuery("select data_type from information_schema.columns where table_name = 't' and column_name = 'c';").
		Check(testkit.Rows("int"))
}

func TestMultiSchemaChangeAlterIndex(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/disableLossyDDLOptimization", "return(true)")

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test;")

	// unsupported ddl operations
	{
		// Test alter the same index
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int, b int, index idx(a, b));")
		tk.MustGetErrCode("alter table t alter index idx visible, alter index idx invisible;", errno.ErrUnsupportedDDLOperation)

		// Test drop and alter the same index
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int, b int, index idx(a, b));")
		tk.MustGetErrCode("alter table t drop index idx, alter index idx visible;", errno.ErrUnsupportedDDLOperation)

		// Test add and alter the same index
		tk.MustExec("drop table if exists t;")
		tk.MustExec("create table t (a int, b int);")
		tk.MustGetErrCode("alter table t add index idx(a, b), alter index idx invisible", errno.ErrKeyDoesNotExist)
	}

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (a int, b int, index i1(a, b), index i2(b));")
	tk.MustExec("insert into t values (1, 2);")
	tk.MustExec("alter table t modify column a tinyint, alter index i2 invisible, alter index i1 invisible;")
	tk.MustGetErrCode("select * from t use index (i1);", errno.ErrKeyDoesNotExist)
	tk.MustGetErrCode("select * from t use index (i2);", errno.ErrKeyDoesNotExist)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2"))
	tk.MustExec("admin check table t;")

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (a int, b int, index i1(a, b), index i2(b));")
	tk.MustExec("insert into t values (1, 2);")
	var checked bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.MultiSchemaInfo == nil {
			return
		}
		// "modify column a tinyint" in write-reorg.
		if job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateWriteReorganization {
			checked = true
			rs, err := tk2.Exec("select * from t use index(i1);")
			assert.NoError(t, err)
			assert.NoError(t, rs.Close())
		}
	})
	tk.MustExec("alter table t alter index i1 invisible, modify column a tinyint, alter index i2 invisible;")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	require.True(t, checked)
	tk.MustGetErrCode("select * from t use index (i1);", errno.ErrKeyDoesNotExist)
	tk.MustGetErrCode("select * from t use index (i2);", errno.ErrKeyDoesNotExist)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2"))
	tk.MustExec("admin check table t;")
}

func TestMultiSchemaChangeMixCancelled(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("add-index always runs on DXF with ingest mode in nextgen")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("set global tidb_enable_dist_task = 0;")
	tk.MustExec("set global tidb_ddl_enable_fast_reorg = 0;")

	tk.MustExec("create table t (a int, b int, c int, index i1(c), index i2(c));")
	tk.MustExec("insert into t values (1, 2, 3);")
	cancelHook := newCancelJobHook(t, store, func(job *model.Job) bool {
		return job.MultiSchemaInfo != nil &&
			len(job.MultiSchemaInfo.SubJobs) > 8 &&
			job.MultiSchemaInfo.SubJobs[8].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustGetErrCode("alter table t add column d int default 4, add index i3(c), "+
		"drop column a, drop column if exists z, add column if not exists e int default 5, "+
		"drop index i2, add column f int default 6, drop column b, drop index i1, add column if not exists g int;",
		errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelDone(t)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2 3"))
	tk.MustQuery("select * from t use index(i1, i2);").Check(testkit.Rows("1 2 3"))
	tk.MustExec("admin check table t;")
}

func TestMultiSchemaChangeAdminShowDDLJobs(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int)")
	tk.MustExec("insert into t values (1, 2, 3)")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionMultiSchemaChange, job.Type)
		if job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StateDeleteOnly {
			newTk := testkit.NewTestKit(t, store)
			rows := newTk.MustQuery("admin show ddl jobs 1").Rows()
			// 1 history job and 1 running job with 1 subjobs
			assert.Equal(t, 3, len(rows))
			assert.Equal(t, "test", rows[1][1])
			assert.Equal(t, "t", rows[1][2])
			assert.Equal(t, "add index /* subjob */", rows[1][3])
			assert.Equal(t, "delete only", rows[1][4])
			assert.Equal(t, "running", rows[1][len(rows[1])-2])
			assert.True(t, len(rows[1][8].(string)) > 0)
			assert.True(t, len(rows[1][9].(string)) > 0)
			assert.True(t, len(rows[1][10].(string)) > 0)
			assert.Equal(t, "create table", rows[2][3])
		}
	})

	tk.MustExec("alter table t add index t(a), add index t1(b)")
}

func TestMultiSchemaChangeWithExpressionIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("insert into t values (1, 2), (2, 1);")
	tk.MustGetErrCode("alter table t drop column a, add unique index idx((a + b));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column c int, change column a d bigint, add index idx((a + a));", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column c int default 10, add index idx1((a + b)), add unique index idx2((a + b));",
		errno.ErrDupEntry)
	tk.MustQuery("select * from t;").Check(testkit.Rows("1 2", "2 1"))

	var checkErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if checkErr != nil {
			return
		}
		assert.Equal(t, model.ActionMultiSchemaChange, job.Type)
		if job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateWriteOnly {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test;")
			_, checkErr = tk2.Exec("update t set a = 3 where a = 1;")
			if checkErr != nil {
				return
			}
			_, checkErr = tk2.Exec("insert into t values (10, 10);")
		}
	})
	tk.MustExec("alter table t add column c int default 10, add index idx1((a + b)), add unique index idx2((a + b));")
	require.NoError(t, checkErr)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("insert into t values (1, 2), (2, 1);")
	tk.MustExec("alter table t add column c int default 10, add index idx1((a + b)), add unique index idx2((a*10 + b));")
	tk.MustQuery("select * from t use index(idx1, idx2);").Check(testkit.Rows("1 2 10", "2 1 10"))
}

func TestMultiSchemaChangeNoSubJobs(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("alter table t add column if not exists a int, add column if not exists b int;")
	tk.MustQuery("show warnings;").Check(testkit.Rows(
		"Note 1060 Duplicate column name 'a'", "Note 1060 Duplicate column name 'b'"))
	rs := tk.MustQuery("admin show ddl jobs 1;").Rows()
	require.Equal(t, "create table", rs[0][3])
}

func TestMultiSchemaChangeSchemaVersion(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t(a int, b int, c int, d int)")
	tk.MustExec("insert into t values (1,2,3,4)")

	schemaVerMap := map[int64]struct{}{}

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(_ *model.Job, schemaVer int64) {
		if schemaVer != 0 {
			// No same return schemaVer during multi-schema change
			_, ok := schemaVerMap[schemaVer]
			assert.False(t, ok)
			schemaVerMap[schemaVer] = struct{}{}
		}
	})
	tk.MustExec("alter table t drop column b, drop column c")
	tk.MustExec("alter table t add column b int, add column c int")
	tk.MustExec("alter table t add index k(b), add column e int")
	tk.MustExec("alter table t alter index k invisible, drop column e")
}

func TestMultiSchemaChangeMixedWithUpdate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t (c_1 int, c_2 char(20), c_pos_1 int, c_idx_visible int, c_3 decimal(5, 3), " +
		"c_drop_1 time, c_4 datetime, c_drop_idx char(10), c_5 time, c_6 double, c_drop_2 int, c_pos_2 char(10), " +
		"c_add_idx_1 int, c_add_idx_2 char(20), index idx_1(c_1), index idx_2(c_2), index idx_drop(c_drop_idx), " +
		"index idx_3(c_drop_1), index idx_4(c_4), index idx_5(c_pos_1, c_pos_2), index idx_visible(c_idx_visible));")
	tk.MustExec("insert into t values (100, 'c_2_insert', 101, 12, 2.1, '10:00:00', " +
		"'2020-01-01 10:00:00', 'wer', '10:00:00', 2.1, 12, 'qwer', 12, 'asdf');")

	var checkErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if checkErr != nil {
			return
		}
		assert.Equal(t, model.ActionMultiSchemaChange, job.Type)
		// Wait for "drop column c_drop_2" entering delete-only state.
		if job.MultiSchemaInfo.SubJobs[8].SchemaState == model.StateDeleteOnly {
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test;")
			_, checkErr = tk2.Exec("update t set c_4 = '2020-01-01 10:00:00', c_5 = 'c_5_update', c_1 = 102, " +
				"c_2 = '1', c_pos_1 = 102, c_idx_visible = 102, c_3 = 3.1, c_drop_idx = 'er', c_6 = 2, c_pos_2 = 'dddd', " +
				"c_add_idx_1 = 102, c_add_idx_2 = 'zxc', c_add_2 = 10001, c_add_1 = 10001 where c_drop_idx = 'wer';")
			if checkErr != nil {
				return
			}
		}
	})
	tk.MustExec("alter table t " +
		"add index i_add_1(c_add_idx_1), " +
		"drop index idx_drop, " +
		"add index i_add_2(c_add_idx_2),  " +
		"modify column c_2 char(100), " +
		"add column c_add_2 bigint, " +
		"modify column c_1 bigint, " +
		"add column c_add_1 bigint, " +
		"modify column c_5 varchar(255) first, " +
		"modify column c_4 datetime first, " +
		"drop column c_drop_1, " +
		"drop column c_drop_2, " +
		"modify column c_6 int, " +
		"alter index idx_visible invisible, " +
		"modify column c_3 decimal(10, 2);")
	require.NoError(t, checkErr)
}

func TestMultiSchemaChangeWithDependency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for _, fastReorg := range []string{"on", "off"} {
		tk.MustExec("set global tidb_enable_dist_task = " + fastReorg)
		tk.MustExec("set global tidb_ddl_enable_fast_reorg = " + fastReorg)
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int, b int, key ia(a))")
		tk.MustExec("insert into t values (1, 2), (2, 2)")

		tk.MustExec("alter table t add index ic(c), add column c int default 3")
		tk.MustQuery("select a, b, c from t use index(ic) order by a").Check(testkit.Rows("1 2 3", "2 2 3"))
		tk.MustExec("admin check table t")

		tk.MustExec("alter table t add column d int default 4 first, add column e int after d, add index ide(d, e)")
		tk.MustQuery("select d, e, a, b, c from t use index(ide) order by a").Check(testkit.Rows("4 <nil> 1 2 3", "4 <nil> 2 2 3"))
		tk.MustExec("admin check table t")

		var subJobTypes []model.ActionType
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionMultiSchemaChange && subJobTypes == nil {
				for _, sub := range job.MultiSchemaInfo.SubJobs {
					subJobTypes = append(subJobTypes, sub.Type)
				}
			}
		})
		tk.MustExec("alter table t add column f int after x, rename column b to x, add index ix(x)")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
		require.Equal(t, []model.ActionType{model.ActionAddColumn, model.ActionAddIndex, model.ActionModifyColumn}, subJobTypes)
		tk.MustQuery("select column_name from information_schema.columns where table_name = 't' order by ordinal_position").
			Check(testkit.Rows("d", "e", "a", "x", "f", "c"))
		tk.MustQuery("select x from t use index(ix) order by x").Check(testkit.Rows("2", "2"))
		tk.MustQuery("select column_name from information_schema.statistics where table_name = 't' and index_name = 'ix'").
			Check(testkit.Rows("x"))
		tk.MustExec("admin check table t")

		// A failed sub-job rolls back the whole statement.
		tk.MustGetErrCode("alter table t add column g int default 5, add unique index ug(g)", errno.ErrDupEntry)
		tk.MustGetErrCode("alter table t rename column x to y, add unique index uy(y)", errno.ErrDupEntry)
		tk.MustQuery("select column_name from information_schema.columns where table_name = 't' order by ordinal_position").
			Check(testkit.Rows("d", "e", "a", "x", "f", "c"))
		tk.MustQuery("select count(*) from information_schema.statistics where table_name = 't' and index_name in ('ug', 'uy')").
			Check(testkit.Rows("0"))
		tk.MustExec("admin check table t")
	}
	tk.MustExec("set global tidb_ddl_enable_fast_reorg = default")
	tk.MustExec("set global tidb_enable_dist_task = default")

	// The same errors as MySQL.
	tk.MustGetErrCode("alter table t add column g int after h, add column h int", errno.ErrBadField)
	tk.MustGetErrCode("alter table t rename column x to y, add index ix2(x), add index iy(y)", errno.ErrKeyColumnDoesNotExits)
	// Not supported yet.
	tk.MustGetErrCode("alter table t add column g int, add index ig(g), add index iexpr((a + 1))", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column g int, add index ig(g), modify column a bigint", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column g int, add column h int as (g + 1), add index ig(g)", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column g int, add index ig(g) where g > 0", errno.ErrUnsupportedDDLOperation)
	tk.MustQuery("select column_name from information_schema.columns where table_name = 't' order by ordinal_position").
		Check(testkit.Rows("d", "e", "a", "x", "f", "c"))
	tk.MustExec("alter table t add column g int default 6, add index ig(g), drop column f")
	tk.MustQuery("select g from t use index(ig)").Check(testkit.Rows("6", "6"))
	tk.MustExec("admin check table t")
	tk.MustExec("alter table t drop column g")
	tk.MustExec("alter table t add column f int after x")
	// An existing column is not a dependency, so this is built as before.
	tk.MustExec("alter table t add column if not exists a int, add index ia2(a), modify column f bigint")
	tk.MustExec("admin check table t")
}

func TestMultiSchemaChangeWithDependencyDML(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int primary key nonclustered, b int)")
	for i := range 10 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i))
	}

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var (
		dmlErr error
		next   = 100
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if dmlErr != nil || job.Type != model.ActionMultiSchemaChange {
			return
		}
		for _, sql := range []string{
			fmt.Sprintf("insert into t (a) values (%d)", next),
			fmt.Sprintf("update t set a = %d where a = %d", next+1, next-100),
			fmt.Sprintf("delete from t where a = %d", next-99),
		} {
			if _, dmlErr = tk2.Exec(sql); dmlErr != nil {
				return
			}
		}
		next += 2
	})
	tk.MustExec("alter table t add column c int default 7, add index ic(c), rename column b to d, add index idc(d, c)")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.NoError(t, dmlErr)
	require.Greater(t, next, 110)
	tk.MustExec("admin check table t")
	tk.MustQuery("select count(*) from t where c = 7").Check(tk.MustQuery("select count(*) from t").Rows())

	// The parent job analyzes the table before the new column becomes public.
	tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
	var analyzeState int8
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionMultiSchemaChange && job.ReorgMeta.AnalyzeState != model.AnalyzeStateNone {
			analyzeState = job.ReorgMeta.AnalyzeState
		}
	})
	tk.MustExec("alter table t add column e int default 8, add index ie(e), rename column d to f, add index ife(f, e)")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.Equal(t, int8(model.AnalyzeStateDone), analyzeState)
	tk.MustExec("admin check table t")
	tk.MustQuery("select count(*) from t use index(ife) where e = 8").Check(tk.MustQuery("select count(*) from t").Rows())
}

func TestMultiSchemaChangeRecreateIdenticalIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, key ia(a), unique key ub(b) comment 'x')")
	tk.MustExec("insert into t values (1, 1), (2, 2)")
	indexIDs := func() [][]any {
		return tk.MustQuery("select key_name, index_id from information_schema.tidb_indexes where table_name = 't' order by key_name").Rows()
	}
	before := indexIDs()

	tk.MustExec("alter table t drop index ia, add index ia(a)")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1105 index 'ia' is dropped and added with the same definition, skip both"))
	tk.MustExec("alter table t add index IA(a), drop index ia, add unique index ub(b) comment 'x', drop index ub, add column c int")
	require.Equal(t, before, indexIDs())
	tk.MustQuery("select * from t").Check(testkit.Rows("1 1 <nil>", "2 2 <nil>"))

	// Different definitions are not a no-op. Disable index replacement to see
	// they are built as before.
	model.SetIndexReplaceSupported(false)
	defer model.SetIndexReplaceSupported(true)
	tk.MustGetErrCode("alter table t drop index ia, add index ia(b)", errno.ErrDupKeyName)
	tk.MustGetErrCode("alter table t drop index ia, add unique index ia(a)", errno.ErrDupKeyName)
	tk.MustGetErrCode("alter table t drop index ia, add index ia(a) invisible", errno.ErrDupKeyName)
	tk.MustGetErrCode("alter table t drop index ub, add unique index ub(b)", errno.ErrDupKeyName)
	tk.MustGetErrCode("alter table t drop index ia, drop index ia, add index ia(a)", errno.ErrDupKeyName)
	require.Equal(t, before, indexIDs())
	// Accepted before and only drops the index, keep it.
	tk.MustExec("alter table t drop index ia, add index if not exists ia(a)")
	tk.MustQuery("select count(*) from information_schema.tidb_indexes where table_name = 't' and key_name = 'ia'").Check(testkit.Rows("0"))
	tk.MustExec("admin check table t")
}

func TestMultiSchemaChangeReplaceIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c int, key ia(a), unique key ub(b))")
	tk.MustExec("insert into t values (1, 1, 1), (2, 2, 1), (3, 3, 2)")
	indexes := func() []string {
		tbl := external.GetTableByName(t, tk, "test", "t")
		res := make([]string, 0, len(tbl.Meta().Indices))
		for _, idx := range tbl.Meta().Indices {
			cols := make([]string, 0, len(idx.Columns))
			for _, col := range idx.Columns {
				cols = append(cols, col.Name.O)
			}
			res = append(res, fmt.Sprintf("%s(%s) %s", idx.Name.O, strings.Join(cols, ","), idx.State))
		}
		return res
	}
	indexID := func(name string) int64 {
		return external.GetTableByName(t, tk, "test", "t").Meta().FindIndexByName(name).ID
	}

	oldID := indexID("ia")
	tk.MustExec("alter table t drop index ia, add index ia(b, c)")
	require.Equal(t, []string{"ub(b) public", "ia(b,c) public"}, indexes())
	require.NotEqual(t, oldID, indexID("ia"))
	tk.MustQuery("select b, c from t use index(ia) where b > 1 order by b").Check(testkit.Rows("2 1", "3 2"))
	tk.MustExec("admin check table t")

	oldID = indexID("ia")
	tk.MustExec("alter table t rename index ia to ja, add unique index ia(a)")
	require.Equal(t, []string{"ub(b) public", "ja(b,c) public", "ia(a) public"}, indexes())
	require.Equal(t, oldID, indexID("ja"))
	tk.MustExec("admin check table t")

	// A failed replacement leaves the table as it was.
	oldID = indexID("ub")
	tk.MustGetErrCode("alter table t drop index ub, add unique index ub(c)", errno.ErrDupEntry)
	require.Equal(t, []string{"ub(b) public", "ja(b,c) public", "ia(a) public"}, indexes())
	require.Equal(t, oldID, indexID("ub"))
	tk.MustExec("admin check table t")

	// Cancelled while the new index is being built.
	cancelHook := newCancelJobHook(t, store, func(job *model.Job) bool {
		if job.Type != model.ActionMultiSchemaChange {
			return false
		}
		last := job.MultiSchemaInfo.SubJobs[len(job.MultiSchemaInfo.SubJobs)-1]
		return last.Type == model.ActionAddIndex && last.SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustGetErrCode("alter table t drop index ub, add unique index ub(a)", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelDone(t)
	require.Equal(t, []string{"ub(b) public", "ja(b,c) public", "ia(a) public"}, indexes())
	require.Equal(t, oldID, indexID("ub"))
	tk.MustExec("admin check table t")

	// Combined with a dependency on an added column.
	tk.MustExec("alter table t add column d int default 4, drop index ja, add index ja(d, a)")
	require.Equal(t, []string{"ub(b) public", "ia(a) public", "ja(d,a) public"}, indexes())
	tk.MustExec("admin check table t")

	// Not all TiDB instances support it: keep the old behavior.
	model.SetIndexReplaceSupported(false)
	tk.MustGetErrCode("alter table t drop index ia, add index ia(b)", errno.ErrDupKeyName)
	model.SetIndexReplaceSupported(true)
	// Not supported together with modify column or foreign keys.
	tk.MustGetErrCode("alter table t drop index ia, add index ia(b), modify column c bigint", errno.ErrDupKeyName)
	require.Equal(t, []string{"ub(b) public", "ia(a) public", "ja(d,a) public"}, indexes())
}

func TestMultiSchemaChangeReplaceIndexDML(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int primary key nonclustered, b int, c int, key ib(b), key ic(c))")
	for i := range 10 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d, %d)", i, i, i))
	}

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var (
		dmlErr error
		next   = 100
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if dmlErr != nil || job.Type != model.ActionMultiSchemaChange {
			return
		}
		for _, sql := range []string{
			fmt.Sprintf("insert into t values (%d, %d, %d)", next, next, next),
			fmt.Sprintf("update t set b = b + 1000, c = c + 1000 where a = %d", next-100),
			fmt.Sprintf("delete from t where a = %d", next-99),
			"select count(*) from t use index(ib) where b > 0",
			"select count(*) from t use index(ic) where c > 0",
		} {
			if _, dmlErr = tk2.Exec(sql); dmlErr != nil {
				return
			}
		}
		next += 2
	})
	tk.MustExec("alter table t drop index ib, add index ib(c, b), rename index ic to jc, add unique index ic(b)")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.NoError(t, dmlErr)
	require.Greater(t, next, 110)
	tk.MustExec("admin check table t")
	tk.MustQuery("select index_name, column_name from information_schema.statistics where table_name = 't' order by index_name, seq_in_index").
		Check(testkit.Rows("PRIMARY a", "ib c", "ib b", "ic b", "jc c"))
}

func TestMultiSchemaChangeModifyColumnOrderByStates(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")

	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("insert into t values (1, 1);")
	tk.MustExec("alter table t modify column b smallint, add column d int;")

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (a int, b int);")
	tk.MustExec("insert into t values (1, 1);")
	tk.MustExec("alter table t modify column a smallint, add column c int, modify column b smallint;")

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (a int, b int, c char(10));")
	tk.MustExec("insert into t values (1, 1, '1');")
	tk.MustExec("alter table t modify column c int after a, add column d int, add column e int, modify column b smallint;")

	tk.MustExec("drop table t;")
	tk.MustExec("create table t (id bigint, c1 bigint, c2 bigint);")
	tk.MustExec("alter table t modify column c2 int after id, modify column id int after c2;")

	tk.MustExec("drop table t;")
	tk.MustExec("create table t1(id bigint, c1 bigint, c2 bigint);")
	tk.MustExec("alter table t1 modify column c2 int, drop column id;")
}

func TestMultiSchemaChangeDMLUpdate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, c int, d int)")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("insert into t(a, c) values (1, 2), (2, 3), (3, 4), (4, 5)")
		tk.MustExec("update t set c = 5 where a = 1")
		tk.MustExec("delete from t")
	})
	tk.MustExec("alter table t change column b e int unsigned, change column d f int unsigned")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")

	tk.MustExec("drop table t")
}

func TestMultiSchemaChangeBlockedByRowLevelChecksum(t *testing.T) {
	store := testkit.CreateMockStore(t)

	orig := vardef.EnableRowLevelChecksum.Load()
	defer vardef.EnableRowLevelChecksum.Store(orig)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (c int)")

	vardef.EnableRowLevelChecksum.Store(true)
	tk.Session().GetSessionVars().EnableRowLevelChecksum = false
	tk.MustGetErrCode("alter table t add column c1 int, add column c2 int", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add (c1 int, c2 int)", errno.ErrUnsupportedDDLOperation)

	vardef.EnableRowLevelChecksum.Store(false)
	tk.Session().GetSessionVars().EnableRowLevelChecksum = true
	tk.MustGetErrCode("alter table t add column c1 int, add column c2 int", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add (c1 int, c2 int)", errno.ErrUnsupportedDDLOperation)
}

func TestMultiSchemaChangePreservesCloudStorageMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	originalCloudStorageURI := vardef.CloudStorageURI.Load()
	originalEnableDistTask := vardef.EnableDistTask.Load()
	originalEnableFastReorg := vardef.EnableFastReorg.Load()
	t.Cleanup(func() {
		vardef.CloudStorageURI.Store(originalCloudStorageURI)
		vardef.EnableDistTask.Store(originalEnableDistTask)
		vardef.EnableFastReorg.Store(originalEnableFastReorg)
	})
	vardef.CloudStorageURI.Store("s3://bucket")
	vardef.EnableDistTask.Store(true)
	vardef.EnableFastReorg.Store(true)

	tk.MustExec("create table t (a int)")

	type cloudModeObservation struct {
		seen      bool
		parent    bool
		nextProxy bool
	}
	var (
		mu              sync.Mutex
		revertible      cloudModeObservation
		batched         cloudModeObservation
		batchedInjected bool
	)

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange || job.MultiSchemaInfo == nil || job.ReorgMeta == nil {
			return
		}
		for i, subJob := range job.MultiSchemaInfo.SubJobs {
			if subJob.Type != model.ActionAddIndex || subJob.SchemaState != model.StateDeleteOnly {
				continue
			}
			nextProxy := subJob.ToProxyJob(job, i)
			mu.Lock()
			revertible = cloudModeObservation{
				seen:      true,
				parent:    job.ReorgMeta.UseCloudStorage,
				nextProxy: nextProxy.ReorgMeta != nil && nextProxy.ReorgMeta.UseCloudStorage,
			}
			mu.Unlock()
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate", func(parentJob, proxyJob *model.Job) {
		if proxyJob.Type != model.ActionAddIndex || parentJob.ReorgMeta == nil || proxyJob.ReorgMeta == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		batchedInjected = true
		parentJob.ReorgMeta.UseCloudStorage = false
		proxyJob.ReorgMeta.UseCloudStorage = true
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterBatchedMultiSchemaParentJobUpdate", func(parentJob, proxyJob *model.Job) {
		if proxyJob.Type != model.ActionAddIndex || parentJob.ReorgMeta == nil || proxyJob.MultiSchemaInfo == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if !batchedInjected {
			return
		}
		seq := int(proxyJob.MultiSchemaInfo.Seq)
		nextProxy := parentJob.MultiSchemaInfo.SubJobs[seq].ToProxyJob(parentJob, seq)
		batched = cloudModeObservation{
			seen:      true,
			parent:    parentJob.ReorgMeta.UseCloudStorage,
			nextProxy: nextProxy.ReorgMeta != nil && nextProxy.ReorgMeta.UseCloudStorage,
		}
	})

	tk.MustExec("alter table t add column b int, add index idx_a(a)")

	want := cloudModeObservation{
		seen:      true,
		parent:    true,
		nextProxy: true,
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, want, revertible)
	require.True(t, batchedInjected)
	require.Equal(t, want, batched)
}

func TestMultiSchemaChangePollJobCount(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("add-index always runs on DXF with ingest mode in nextgen")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1);")
	tk.MustExec("set global tidb_ddl_enable_fast_reorg = 0;")
	tk.MustExec("set global tidb_enable_dist_task = 0;")
	runOneJobCounter := 0
	pollJobCounter := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep", func() {
		runOneJobCounter++
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforePollDDLJob", func() {
		pollJobCounter++
	})
	// Should not test reorg DDL because the result can be unstable.
	tk.MustExec("alter table t add column b int,  modify column a bigint, add column c char(10);")
	require.Equal(t, 30, runOneJobCounter)
	require.Equal(t, 10, pollJobCounter)
}

func TestMultiSchemaChangeMDLView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	unistoreMDLView := metadef.CreateTiDBMDLView
	unistoreMDLView = strings.ReplaceAll(unistoreMDLView, "cluster_processlist", "processlist")
	unistoreMDLView = strings.ReplaceAll(unistoreMDLView, "cluster_tidb_trx", "tidb_trx")
	tk.MustExec(unistoreMDLView)

	tk.MustExec("create table t (a int);")
	tk.MustExec("alter table t add column b int, add column c int;")

	tk.MustExec("begin;")
	tk.MustExec("insert into t values (1, 1, 1);")

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustQuery("select count(*) from mysql.tidb_mdl_view;").Check(testkit.Rows("0"))

	tk.MustExec("commit;")
}

func TestMultiSchemaChangeWithoutMDL(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled and read only in nextgen")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	defer func() {
		tk.MustExec("set global tidb_enable_metadata_lock = default;")
	}()

	testcases := []struct {
		name string
		sql  string
	}{
		{"drop column", "alter table t drop column col2, drop column col3"},
		{"drop index", "alter table t drop index idx2, drop index idx3"},
		{"modify column", "alter table t modify column col2 bigint, modify column col3 bigint"},
		{"modify column with reorg", "alter table t modify column col2 varchar(4), modify column col3 varchar(4)"},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			tk.MustExec("set global tidb_enable_metadata_lock = on;")
			tk.MustExec("drop table if exists t;")
			tk.MustExec("create table t(col1 int, col2 int, col3 int, index idx2(col2), index idx3(col2));")
			tk.MustExec("set global tidb_enable_metadata_lock = off;")
			tk.MustExec(tc.sql)
		})
	}
}

type cancelOnceHook struct {
	store     kv.Storage
	triggered bool
	cancelErr error
	pred      func(job *model.Job) bool
	s         sessionctx.Context
}

func (c *cancelOnceHook) OnJobUpdated(job *model.Job) {
	if c.triggered || !c.pred(job) {
		return
	}
	c.triggered = true
	errs, err := ddl.CancelJobs(context.Background(), c.s, []int64{job.ID})
	if len(errs) > 0 && errs[0] != nil {
		c.cancelErr = errs[0]
		return
	}
	c.cancelErr = err
}

func (c *cancelOnceHook) MustCancelDone(t *testing.T) {
	require.True(t, c.triggered)
	require.NoError(t, c.cancelErr)
}

func (c *cancelOnceHook) MustCancelFailed(t *testing.T) {
	require.True(t, c.triggered)
	require.Contains(t, c.cancelErr.Error(), strconv.Itoa(errno.ErrCannotCancelDDLJob))
}

func newCancelJobHook(t *testing.T, store kv.Storage,
	pred func(job *model.Job) bool) *cancelOnceHook {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	return &cancelOnceHook{
		store: store,
		pred:  pred,
		s:     tk.Session(),
	}
}

func putTheSameDDLJobTwice(t *testing.T, fn func()) {
	err := failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice", `return(true)`)
	require.NoError(t, err)
	fn()
	err = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockParallelSameDDLJobTwice")
	require.NoError(t, err)
}

func assertMultiSchema(t *testing.T, job *model.Job, subJobLen int) {
	assert.NotNil(t, job.MultiSchemaInfo, job)
	assert.Len(t, job.MultiSchemaInfo.SubJobs, subJobLen, job)
}

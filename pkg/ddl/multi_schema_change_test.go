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

		var injected, rolledBack, capturedDirty, capturedPersisted atomic.Bool
		var mu sync.Mutex
		var beforeSchemaState, dirtySubSchemaState model.SchemaState
		var dirtySubRevertible bool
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
			if !subs[0].Revertible && subs[1].Revertible {
				mu.Lock()
				beforeSchemaState = job.SchemaState
				beforeSubJobs = []*model.SubJob{subs[0].Clone(), subs[1].Clone()}
				mu.Unlock()
			}
		})
		// The precheck changes only proxy state. Fail after the mark to exercise
		// savepoint restoration without requiring a table metadata write.
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterMultiSchemaPrecheck", func(job *model.Job, err *error) {
			if job.Query == sql && job.Type == model.ActionDropColumn && !injected.Swap(true) {
				*err = errors.New("injected DROP COLUMN precheck failure")
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
			if job.Query == sql && injected.Load() && !capturedDirty.Swap(true) {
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

	t.Run("analyze_done_preserved_across_metadata_update_error", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_analyze_done (a int, b int)")
		tk.MustExec("insert into t_analyze_done values (1, 1)")
		tk.MustExec("set @@tidb_stats_update_during_ddl = 1")
		t.Cleanup(func() {
			tk.MustExec("set @@tidb_stats_update_during_ddl = 0")
		})
		originalWait := ddl.GetWaitTimeWhenErrorOccurred()
		ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
		t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })
		t.Cleanup(func() {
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
			// Skip the checks that end while the ANALYZE still runs.
			if job.ReorgMeta.AnalyzeState != model.AnalyzeStateDone {
				return
			}
			analyzeDoneCalls.Add(1)
			if !injectedMetaErr.Swap(true) {
				// A retry that wrongly resets AnalyzeState back to Running would call
				// startAnalyzeAndWait again.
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

		tk.MustExec("alter table t_analyze_done add index idx_a(a), add column c int")

		mu.Lock()
		gotFPErr := fpErr
		mu.Unlock()
		require.NoError(t, gotFPErr)
		require.True(t, injectedMetaErr.Load())
		require.True(t, rolledBack.Load(), "transient updateVersionAndTableInfo error must discard step via stepSavepoint")
		require.Equal(t, int32(model.AnalyzeStateDone), restoredAnalyzeState.Load())
		require.Equal(t, int64(1), analyzeDoneCalls.Load(), "retry must not re-enter startAnalyzeAndWait after the analyze is done")

		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		require.NotNil(t, historyJob.ReorgMeta)
		require.Equal(t, int8(model.AnalyzeStateDone), historyJob.ReorgMeta.AnalyzeState)

		tk.MustExec("admin check table t_analyze_done")
		tk.MustExec("insert into t_analyze_done (a, b, c) values (2, 2, 3)")
		tk.MustQuery("select a, b, c from t_analyze_done use index(idx_a) order by a").Check(testkit.Rows("1 1 <nil>", "2 2 3"))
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

func TestMultiSchemaChangeReplacePrimaryKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	createTable := func() {
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int, b int, c int, primary key (a, b) nonclustered, key k_c(c))")
		tk.MustExec("insert into t values (1, 1, 10), (1, 2, 11)")
	}
	checkOldPK := func() {
		tk.MustQuery("select index_name, column_name from information_schema.statistics " +
			"where table_schema = 'test' and table_name = 't' order by index_name, seq_in_index").Check(testkit.Rows(
			"PRIMARY a", "PRIMARY b", "k_c c"))
		tk.MustQuery("select column_name, column_key from information_schema.columns " +
			"where table_schema = 'test' and table_name = 't' order by ordinal_position").Check(testkit.Rows(
			"a PRI", "b PRI", "c MUL"))
		tk.MustQuery("select * from t use index(primary) order by a, b").Check(testkit.Rows("1 1 10", "1 2 11"))
		tk.MustExec("admin check table t")
	}

	// DML in every schema state of the job keeps the data and both keys consistent.
	createTable()
	var dmlErr error
	step := 100
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if dmlErr != nil || job.Type != model.ActionMultiSchemaChange {
			return
		}
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		step++
		for _, sql := range []string{
			"insert into t values (" + strconv.Itoa(step) + ", 1, 1)",
			"update t set c = c + 1 where a = " + strconv.Itoa(step-1),
			"delete from t where a = " + strconv.Itoa(step-2),
		} {
			if _, dmlErr = tk2.Exec(sql); dmlErr != nil {
				return
			}
		}
	})
	tk.MustExec("alter table t drop primary key, add primary key (c, a, b)")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	require.NoError(t, dmlErr)
	require.Greater(t, step, 105)
	tk.MustQuery("select index_name, column_name from information_schema.statistics " +
		"where table_schema = 'test' and table_name = 't' order by index_name, seq_in_index").Check(testkit.Rows(
		"PRIMARY c", "PRIMARY a", "PRIMARY b", "k_c c"))
	tk.MustQuery("select column_name, column_key from information_schema.columns " +
		"where table_schema = 'test' and table_name = 't' order by ordinal_position").Check(testkit.Rows(
		"a PRI", "b PRI", "c PRI"))
	tk.MustQuery("select count(*) from t use index(primary)").Check(testkit.Rows("4"))
	tk.MustExec("admin check table t")
	tk.MustGetErrCode("insert into t select a, b, c from t limit 1", errno.ErrDupEntry)

	// The same column set is accepted, and only one new primary key is allowed.
	createTable()
	tk.MustExec("alter table t drop primary key, add primary key (a, b)")
	checkOldPK()
	// The new key can use a column added by the same statement.
	createTable()
	tk.MustExec("alter table t add column d int not null default 3, drop primary key, add primary key (d, a, b)")
	tk.MustQuery("select d, a, b, c from t use index(primary) order by b").Check(testkit.Rows("3 1 1 10", "3 1 2 11"))
	tk.MustQuery("select column_name, column_key from information_schema.columns " +
		"where table_schema = 'test' and table_name = 't' order by ordinal_position").Check(testkit.Rows(
		"a PRI", "b PRI", "c MUL", "d PRI"))
	tk.MustExec("admin check table t")
	createTable()
	tk.MustGetErrCode("alter table t drop primary key, add primary key (a, c), add primary key (b, c)", errno.ErrMultiplePriKey)
	checkOldPK()

	// PRIMARY is always the public primary key while it is replaced.
	for _, sql := range []string{
		"alter table t drop primary key, add primary key (c, a, b)",
		"alter table t add primary key (c, a, b), drop primary key",
	} {
		createTable()
		var (
			checkErr error
			pkCols   []string
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
			if checkErr != nil || job.Type != model.ActionMultiSchemaChange {
				return
			}
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			var rs sqlexec.RecordSet
			if rs, checkErr = tk2.Exec("select * from t use index(primary)"); checkErr != nil {
				return
			}
			if checkErr = rs.Close(); checkErr != nil {
				return
			}
			if _, checkErr = tk2.Exec("admin check index t `primary`"); checkErr != nil {
				return
			}
			rows := tk2.MustQuery("select group_concat(column_name order by seq_in_index) from information_schema.statistics " +
				"where table_schema = 'test' and table_name = 't' and index_name = 'PRIMARY'").Rows()
			if cols := rows[0][0].(string); len(pkCols) == 0 || pkCols[len(pkCols)-1] != cols {
				pkCols = append(pkCols, cols)
			}
		})
		tk.MustExec(sql)
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
		require.NoError(t, checkErr, sql)
		require.Equal(t, []string{"a,b", "c,a,b"}, pkCols, sql)
		tk.MustQuery("select * from t use index(primary) order by c").Check(testkit.Rows("1 1 10", "1 2 11"))
		tk.MustExec("admin check table t")
	}

	// A duplicate entry is reported for the PRIMARY key of the right table.
	tk.MustExec("create table `_ReplacingPK$_PRIMARY` (a int, b int, primary key (a, b) nonclustered)")
	tk.MustExec("insert into `_ReplacingPK$_PRIMARY` values (1, 1), (1, 2)")
	tk.MustContainErrMsg("alter table `_ReplacingPK$_PRIMARY` drop primary key, add primary key (a)", "for key '_ReplacingPK$_PRIMARY.PRIMARY'")
	// Other indexes can use the temporary name.
	tk.MustContainErrMsg("alter table `_ReplacingPK$_PRIMARY` add unique key `_ReplacingPK$_PRIMARY` (a)",
		"for key '_ReplacingPK$_PRIMARY._ReplacingPK$_PRIMARY'")

	// The statement is atomic: if the new key fails, the old key is kept.
	createTable()
	tk.MustContainErrMsg("alter table t add primary key (a), drop primary key", "for key 't.PRIMARY'")
	checkOldPK()

	// Cancelling before the old key is dropped rolls the whole statement back.
	createTable()
	cancelHook := newCancelJobHook(t, store, func(job *model.Job) bool {
		return job.Type == model.ActionMultiSchemaChange &&
			job.MultiSchemaInfo.SubJobs[1].SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustGetErrCode("alter table t drop primary key, add primary key (a, b, c)", errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelDone(t)
	checkOldPK()

	// Once the new key is public, the job can no longer be cancelled and finishes.
	createTable()
	cancelHook = newCancelJobHook(t, store, func(job *model.Job) bool {
		return job.Type == model.ActionMultiSchemaChange &&
			job.MultiSchemaInfo.SubJobs[0].SchemaState == model.StatePublic
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
	tk.MustExec("alter table t add primary key (a, b, c), drop index `primary`")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	cancelHook.MustCancelFailed(t)
	tk.MustQuery("select index_name, column_name from information_schema.statistics " +
		"where table_schema = 'test' and table_name = 't' order by index_name, seq_in_index").Check(testkit.Rows(
		"PRIMARY a", "PRIMARY b", "PRIMARY c", "k_c c"))
	tk.MustExec("admin check table t")

	// Without the old key, an invisible unique index would be the implicit primary key.
	for _, sql := range []string{
		"alter table t drop primary key, add primary key (c)",
		"alter table t add primary key (c), drop primary key",
	} {
		tk.MustExec("drop table t")
		tk.MustExec("create table t (a int not null, b int not null, c int not null, primary key (a) nonclustered, unique key u (b) invisible)")
		tk.MustExec("insert into t values (1, 2, 3), (4, 5, 6)")
		tk.MustGetErrCode("alter table t drop primary key", errno.ErrPKIndexCantBeInvisible)
		tk.MustGetErrCode("alter table t drop primary key, add index k_c (c)", errno.ErrPKIndexCantBeInvisible)
		tk.MustExec(sql)
		tk.MustQuery("select index_name, column_name from information_schema.statistics " +
			"where table_schema = 'test' and table_name = 't' order by index_name").Check(testkit.Rows("PRIMARY c", "u b"))
		tk.MustExec("admin check table t")
	}

	// A clustered primary key is the row handle and cannot be replaced online.
	tk.MustExec("drop table t")
	tk.MustExec("create table t (a int, b int, c int, primary key (a, b) clustered)")
	tk.MustGetErrCode("alter table t drop primary key, add primary key (a, b, c)", errno.ErrUnsupportedDDLOperation)
	tk.MustContainErrMsg("alter table t add primary key (a, b, c), drop primary key", "requires rebuilding the table")
}

// TestMultiSchemaChangeReplacePrimaryKeyAfterOtherDDL covers a statement that replaces
// the primary key and is admitted before another session's DDL changes the table.
func TestMultiSchemaChangeReplacePrimaryKeyAfterOtherDDL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const (
		dropAdd         = "alter table t drop primary key, add primary key (b)"
		addDrop         = "alter table t add primary key (b), drop primary key"
		dropIfExistsAdd = "alter table t drop index if exists `primary`, add primary key (b)"
		addDropIfExists = "alter table t add primary key (b), drop index if exists `primary`"
	)
	noPKErr := "[ddl:1091]Can't DROP 'PRIMARY'; check that column/key exists"
	for _, tc := range []struct {
		first, second string
		// cancelState cancels the second job when its add sub-job is in this state.
		cancelState model.SchemaState
		expectedErr string
		indexes     []string
		priCols     string
	}{
		// The first statement removes the only primary key.
		{first: "alter table t drop primary key", second: dropAdd, expectedErr: noPKErr, indexes: []string{"k_c c"}},
		{first: "alter table t drop primary key", second: addDrop, expectedErr: noPKErr, indexes: []string{"k_c c"}},
		{first: "alter table t drop primary key", second: dropIfExistsAdd, expectedErr: noPKErr, indexes: []string{"k_c c"}},
		{first: "alter table t drop primary key", second: addDropIfExists, expectedErr: noPKErr, indexes: []string{"k_c c"}},
		{first: "alter table t rename index `primary` to k_a", second: addDrop, expectedErr: noPKErr, indexes: []string{"k_a a", "k_c c"}, priCols: "a"},
		{first: "alter table t rename index `primary` to k_a", second: dropAdd, expectedErr: noPKErr, indexes: []string{"k_a a", "k_c c"}, priCols: "a"},
		// The first statement also adds a primary key, which the second one replaces.
		{first: "alter table t drop primary key, add primary key (c)", second: dropAdd, indexes: []string{"PRIMARY b", "k_c c"}, priCols: "b"},
		{first: "alter table t drop primary key, add primary key (c)", second: addDrop, indexes: []string{"PRIMARY b", "k_c c"}, priCols: "b"},
		// A failure or a cancellation keeps the primary key of the first statement.
		{first: "alter table t drop primary key, add primary key (c)", second: "alter table t add primary key (d), drop primary key",
			expectedErr: "[kv:1062]Duplicate entry '1' for key 't.PRIMARY'", indexes: []string{"PRIMARY c", "k_c c"}, priCols: "c"},
		{first: "alter table t drop primary key, add primary key (c)", second: "alter table t drop primary key, add primary key (b), add unique key u_d (d)",
			expectedErr: "[kv:1062]Duplicate entry '1' for key 't.u_d'", indexes: []string{"PRIMARY c", "k_c c"}, priCols: "c"},
		{first: "alter table t drop primary key, add primary key (c)", second: dropAdd, cancelState: model.StateWriteOnly,
			expectedErr: "[ddl:8214]Cancelled DDL job", indexes: []string{"PRIMARY c", "k_c c"}, priCols: "c"},
		{first: "alter table t drop primary key, add primary key (c)", second: addDrop, cancelState: model.StateWriteReorganization,
			expectedErr: "[ddl:8214]Cancelled DDL job", indexes: []string{"PRIMARY c", "k_c c"}, priCols: "c"},
		// The first statement drops a column of the new key, or takes the temporary name.
		{first: "alter table t drop column b", second: addDrop, expectedErr: "[ddl:1072]column does not exist: b", indexes: []string{"PRIMARY a", "k_c c"}, priCols: "a"},
		{first: "alter table t add index `_ReplacingPK$_PRIMARY` (d)", second: addDrop, expectedErr: "[schema:1068]Multiple primary key defined",
			indexes: []string{"PRIMARY a", "_ReplacingPK$_PRIMARY d", "k_c c"}, priCols: "a"},
	} {
		name := tc.first + "; " + tc.second
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int, b int, c int, d int, primary key (a) nonclustered, key k_c(c))")
		tk.MustExec("insert into t values (1, 2, 3, 1), (2, 1, 4, 1)")

		// Hold the first job until the second one is in the job queue.
		started, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Query == tc.first {
				once.Do(func() {
					close(started)
					<-release
				})
			}
		})
		var cancelHook *cancelOnceHook
		if tc.cancelState != model.StateNone {
			cancelHook = newCancelJobHook(t, store, func(job *model.Job) bool {
				return job.Query == tc.second && slices.ContainsFunc(job.MultiSchemaInfo.SubJobs, func(sub *model.SubJob) bool {
					return sub.Type == model.ActionAddPrimaryKey && sub.SchemaState == tc.cancelState
				})
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", cancelHook.OnJobUpdated)
		}
		errCh1, errCh2 := make(chan error, 1), make(chan error, 1)
		run := func(sql string, errCh chan<- error) {
			session := testkit.NewTestKit(t, store)
			session.MustExec("use test")
			_, err := session.Exec(sql)
			errCh <- err
		}
		go run(tc.first, errCh1)
		<-started
		go run(tc.second, errCh2)
		admitted := assert.Eventually(t, func() bool {
			return tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Rows()[0][0] == "2"
		}, 30*time.Second, 10*time.Millisecond, name)
		close(release)
		require.NoError(t, <-errCh1, name)
		err := <-errCh2
		require.True(t, admitted, name)
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
		if cancelHook != nil {
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
			cancelHook.MustCancelDone(t)
		}
		if tc.expectedErr != "" {
			assert.EqualError(t, err, tc.expectedErr, name)
		} else {
			assert.NoError(t, err, name)
		}
		assert.Equal(t, testkit.Rows(tc.indexes...), tk.MustQuery("select key_name, column_name from information_schema.tidb_indexes "+
			"where table_schema = 'test' and table_name = 't' order by key_name, seq_in_index").Sort().Rows(), name)
		assert.Equal(t, tc.priCols, tk.MustQuery("select ifnull(group_concat(column_name), '') from information_schema.columns " +
			"where table_schema = 'test' and table_name = 't' and column_key = 'PRI'").Rows()[0][0], name)
		tk.MustExec("admin check table t")
	}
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

	tk.MustExec("drop table t")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1), (2)")
	require.ErrorContains(t, tk.ExecToErr("alter table t add index ((a + 1)), add index ((a + 2))"), "operate same index 'expression_index'")
	tk.MustExec("alter table t add index e1((a + 1)), add index e2((a + 2))")
	tk.MustExec("alter table t add column c int, add index iexpr((a + 1))")
	tk.MustQuery("select a, c from t force index(iexpr) where a + 1 = 2").Check(testkit.Rows("1 <nil>"))
	tk.MustExec("admin check table t")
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

func forEachMultiSchemaReorgMode(tk *testkit.TestKit, run func()) {
	if kerneltype.IsNextGen() {
		// Both variables are read-only in NextGen.
		run()
		return
	}
	defer vardef.EnableFastReorg.Store(vardef.EnableFastReorg.Load())
	defer vardef.EnableDistTask.Store(vardef.EnableDistTask.Load())
	for _, mode := range []string{"off", "on"} {
		tk.MustExec("set global tidb_ddl_enable_fast_reorg=" + mode)
		tk.MustExec("set global tidb_enable_dist_task=" + mode)
		run()
	}
}

func TestMultiSchemaChangeColumnDependencies(t *testing.T) {
	for _, tc := range []struct{ suffix, column string }{
		{"", "a"},
		{", rename column a to b", "b"},
	} {
		t.Run("charset option order "+tc.column, func(t *testing.T) {
			tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
			tk.MustExec("use test")
			tk.MustExec("create table t(a varchar(10)) charset utf8mb4 collate utf8mb4_bin")
			tk.MustExec("alter table t convert to character set utf8mb4 collate utf8mb4_general_ci, " +
				"default character set utf8mb4 collate utf8mb4_unicode_ci" + tc.suffix)
			tk.MustQuery("select column_name, collation_name from information_schema.columns where table_schema='test' and table_name='t'").
				Check(testkit.Rows(tc.column + " utf8mb4_general_ci"))
			tk.MustQuery("select table_collation from information_schema.tables where table_schema='test' and table_name='t'").
				Check(testkit.Rows("utf8mb4_unicode_ci"))
		})
	}

	t.Run("rename after convert", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table t(a varchar(10) character set latin1)")
		tk.MustExec("alter table t convert to character set utf8mb4, rename column a to b")
		tk.MustQuery("select character_set_name from information_schema.columns where table_schema='test' and table_name='t' and column_name='b'").Check(testkit.Rows("utf8mb4"))
	})

	t.Run("convert after rename", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		const create = "create table t(a varchar(10)) charset utf8mb4 collate utf8mb4_bin"
		const convert = ", convert to character set utf8mb4 collate utf8mb4_general_ci"
		// An index built with the old collation prevents incompatible conversion.
		tk.MustExec(create)
		err := tk.ExecToErr("alter table t rename column a to x, add index ix(x)" + convert)
		require.ErrorContains(t, err, "Unsupported converting collation of column")
		tk.MustQuery("show index from t").Check(testkit.Rows())
		require.Equal(t, "utf8mb4_bin", tk.MustQuery("show full columns from t like 'a'").Rows()[0][2])
		tk.MustExec("drop table t")

		for _, colType := range []string{"int", "varchar(10)"} {
			tk.MustExec(create)
			tk.MustExec("alter table t rename column a to x, add c " + colType + " after x" + convert)
			tk.MustQuery("select table_collation from information_schema.tables where table_schema='test' and table_name='t'").
				Check(testkit.Rows("utf8mb4_general_ci"))
			rows := tk.MustQuery("show full columns from t").Rows()
			require.Len(t, rows, 2)
			require.Equal(t, "x", rows[0][0])
			require.Equal(t, "utf8mb4_general_ci", rows[0][2], colType)
			if colType == "varchar(10)" {
				require.Equal(t, "utf8mb4_general_ci", rows[1][2])
			}
			tk.MustExec("drop table t")
		}
	})

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, suffix := range []string{"", ", add index id(d)"} {
		tk.MustExec("create table t(a int, b int, c int)")
		tk.MustExec("alter table t modify column c int first, add column d int first" + suffix)
		tk.MustQuery("select column_name from information_schema.columns where table_schema='test' and table_name='t' order by ordinal_position").
			Check(testkit.Rows("d", "c", "a", "b"))
		tk.MustExec("drop table t")
	}

	tk.MustExec("create table t(a int)")
	tk.MustExec("alter table t rename column a to a, add index ia(a)")
	tk.MustExec("alter table t rename column a to A, add index ia2(a)")
	tk.MustExec("drop table t")

	for _, tc := range []struct{ clause, key, nullable string }{
		{"unique index ix(x)", "UNI", "YES"},
		{"index ix(x)", "MUL", "YES"},
		{"primary key(x)", "PRI", "NO"},
	} {
		tk.MustExec("create table t(a int, b int)")
		tk.MustExec("alter table t rename column b to x, add " + tc.clause)
		row := tk.MustQuery("show columns from t like 'x'").Rows()[0]
		require.Equal(t, tc.key, row[3])
		require.Equal(t, tc.nullable, row[2])
		tk.MustExec("drop table t")
	}

	for _, extra := range []string{"modify column unrelated bigint", "add index iexpr((a + 1))"} {
		tk.MustExec("create table t(a int, unrelated int)")
		tk.MustExec("insert into t values(1,2)")
		tk.MustExec("alter table t add column c int default 1, add index ic(c), " + extra)
		tk.MustExec("admin check table t")
		tk.MustExec("drop table t")
	}
	forEachMultiSchemaReorgMode(tk, func() {
		tk.MustExec("create table t(a int,b int)")
		tk.MustExec("insert into t values(1,2)")
		tk.MustExec("alter table t add column c int not null default 3, add index ic(c)")
		tk.MustQuery("select c from t force index(ic) where c=3").Check(testkit.Rows("3"))
		tk.MustExec("alter table t add column d int default 4 first, add column e int default 5 after d, add index ide(d,e)")
		tk.MustExec("alter table t add index ih(h), add column h int default 8")
		tk.MustQuery("select * from t").Check(testkit.Rows("4 5 1 2 3 8"))
		history := runMultiSchemaWithDML(t, store, tk, "alter table t rename column b to x, add index ix(x), add column f int default 6 after x")
		subs := history.MultiSchemaInfo.SubJobs
		require.Len(t, subs, 3)
		require.Equal(t, model.ActionAddIndex, subs[0].Type)
		require.Equal(t, model.ActionAddColumn, subs[1].Type)
		require.Equal(t, model.ActionModifyColumn, subs[2].Type)
		tk.MustQuery("select * from t use index(ix) where x=2").Check(testkit.Rows("4 5 1 2 6 3 8"))
		tk.MustExec("alter table t add index ig(g), drop column a, add column g int default 7")
		tk.MustExec("admin check table t")
		tk.MustExec("drop table t")
	})
}

func TestMultiSchemaChangePrimaryKeyDependency(t *testing.T) {
	t.Run("rename after concurrent add primary key", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("create database test_db_state")
		tk.MustExec("set sql_mode='STRICT_ALL_TABLES'")
		testControlParallelExecSQL(t, tk, store, dom, "",
			"alter table t add primary key(b) nonclustered",
			"alter table t rename column b to x, add index ix(x)",
			func(err1, err2 error) {
				require.NoError(t, err1)
				require.NoError(t, err2)
				tk.MustGetErrCode("insert into t(x) values(null)", errno.ErrBadNull)
			})
	})

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, sql := range []string{
		"alter table t add column c int not null default 1, add primary key(a,c)",
		"alter table t add primary key(a,c) nonclustered, add column c int not null default 1",
	} {
		tk.MustExec("create table t(a int,b int)")
		tk.MustExec("insert into t values(1,2)")
		runMultiSchemaWithDML(t, store, tk, sql)
		tk.MustQuery("select a,c from t force index(`primary`) where a=1").Check(testkit.Rows("1 1"))
		tk.MustGetErrCode("insert into t(a,b) values(1,3)", errno.ErrDupEntry)
		tk.MustExec("drop table t")
	}
	forEachMultiSchemaReorgMode(tk, func() {
		tk.MustExec("create table t(a int,b int)")
		tk.MustExec("insert into t values(1,2)")
		tk.MustExec("alter table t add column c int not null default 1, add index ic(c), add primary key(a,c) nonclustered")
		tk.MustQuery("select a from t force index(ic) where c=1").Check(testkit.Rows("1"))
		tk.MustGetErrCode("insert into t(a,b) values(1,3)", errno.ErrDupEntry)
		tk.MustExec("admin check table t")
		tk.MustExec("drop table t")
	})
	tk.MustExec("create table t(a int,b int)")
	tk.MustExec("insert into t values(1,2),(1,3)")
	tk.MustGetErrCode("alter table t add column c int default 1, add primary key(a,c)", errno.ErrPrimaryCantHaveNull)
	tk.MustGetErrCode("alter table t add column c int not null default 1, add primary key(a,c)", errno.ErrDupEntry)
	tk.MustQuery("select * from t order by b").Check(testkit.Rows("1 2", "1 3"))
	tk.MustQuery("show index from t").Check(testkit.Rows())
	tk.MustExec("admin check table t")
}

func TestMultiSchemaChangeIndexDependencies(t *testing.T) {
	t.Run("nullable unique index can become invisible", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table t(a int not null, unique index ua(a))")
		tk.MustExec("alter table t modify column a int null, alter index ua invisible")
		tk.MustQuery("select is_nullable from information_schema.columns where table_schema='test' and table_name='t' and column_name='a'").
			Check(testkit.Rows("YES"))
		tk.MustQuery("select is_visible from information_schema.statistics where table_schema='test' and table_name='t' and index_name='ua'").
			Check(testkit.Rows("NO"))
		tk.MustExec("admin check table t")
	})

	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, index ia(a))")
	require.ErrorContains(t, tk.ExecToErr("alter table t rename index ia to IA, drop index ia"), "operate same index 'ia'")
	tk.MustExec("alter table t rename index ia to ia, drop index ia")
	tk.MustQuery("show index from t").Check(testkit.Rows())
	tk.MustExec("drop table t")

	for _, tc := range []struct{ clause, row string }{
		{"add column c int default 1 first, add unique index u(c) global", "1 3 4"},
		{"add column c int default 1 after a, add unique index u(c) global", "3 1 4"},
		{"add column c int not null default 1, add primary key(c) nonclustered global", "3 4 1"},
	} {
		tk.MustExec("create table t(a int,b int) partition by hash(a) partitions 2")
		tk.MustExec("insert into t values(3,4)")
		tk.MustExec("alter table t " + tc.clause)
		tk.MustQuery("select * from t").Check(testkit.Rows(tc.row))
		tk.MustGetErrCode("insert into t(a) values(2)", errno.ErrDupEntry)
		tk.MustExec("admin check table t")
		tk.MustExec("drop table t")
	}

	tk.MustExec("create table t(a int,b int)")
	tk.MustExec("insert into t values(1,2),(3,4)")
	tk.MustExec("alter table t add column c int default 1, add index ie1((a + 1), c), add index ie2((b + 1), c)")
	tk.MustQuery("select b from t force index(ie1) where a+1=2 and c=1").Check(testkit.Rows("2"))
	tk.MustQuery("select a from t force index(ie2) where b+1=5 and c=1").Check(testkit.Rows("3"))
	tk.MustExec("admin check table t")
	tk.MustExec("drop table t")

	tk.MustExec("create table t(a int)")
	tk.MustExec("insert into t values(1),(2)")
	tk.MustGetErrCode("alter table t add g int as (a+1) stored, add index ig(g)", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add c int, add g int as (c+1), add index ig(g)", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("alter table t add column g int as (a+1) virtual, add index ig(g)", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("alter table t add column c int default 1, add index imix((a+1),c)")
	tk.MustQuery("select a from t force index(imix) where a+1=2 and c=1").Check(testkit.Rows("1"))
	tk.MustExec("admin check table t")
}

func TestMultiSchemaChangeCheckConstraint(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t(b int)")
	tk.MustExec("insert into t values (1)")
	defer vardef.EnableCheckConstraint.Store(vardef.EnableCheckConstraint.Load())
	for _, tc := range []struct{ sql, action string }{
		{"alter table t add c int default 2, add constraint chk check (b > 0)", "add check constraint"},
		{"alter table t add d int default 3, alter check chk enforced", "alter check constraint"},
	} {
		vardef.EnableCheckConstraint.Store(true)
		require.EqualError(t, tk.ExecToErr(tc.sql), "[ddl:8200]Unsupported multi schema change for "+tc.action)
		vardef.EnableCheckConstraint.Store(false)
		tk.MustExec(tc.sql)
		tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 tidb_enable_check_constraint is off"))
	}
	tk.MustQuery("select c, d from t").Check(testkit.Rows("2 3"))
}

func TestMultiSchemaChangeDependencyErrors(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t1(i int, j int)")
	tk.MustGetErrCode("alter table t1 drop column j, add column j int", errno.ErrDupFieldName)
	tk.MustGetErrCode("alter table t1 drop column j, rename column i to j", errno.ErrDupFieldName)
	tk.MustGetErrMsg("alter table t1 change column i j int, change column j i int", "[schema:1060]Duplicate column name 'j'")
	tk.MustExec("create table t(a int,b int)")
	tk.MustExec("insert into t values (1,2),(2,3)")
	for _, sql := range []string{
		"alter table t add column c int default 1, add index ih(a) using hypo, add unique index uc(c)",
		"alter table t add column c int default 1, add index ih(a) using hypo",
	} {
		tk.MustGetErrCode(sql, errno.ErrUnsupportedDDLOperation)
		require.NotContains(t, tk.Session().GetSessionVars().HypoIndexes["test"]["t"], "ih")
	}
	for _, extra := range []string{"add d int as (c+1)", "add index ie((c+1))", "add index ip(c) where a>0", "add index ih(c) using hypo"} {
		tk.MustGetErrCode("alter table t add c int,"+extra, errno.ErrUnsupportedDDLOperation)
	}
	for _, action := range []string{"modify column b int", "change column b b2 int"} {
		tk.MustGetErrCode("alter table t rename column a to a2, add index idx(a2), "+action+" after a", errno.ErrBadField)
	}
	tk.MustGetErrCode("alter table t add d int after c,add c int", errno.ErrBadField)
	tk.MustGetErrCode("alter table t drop b,add c int after b,add index ic(c)", errno.ErrBadField)
	tk.MustGetErrCode("alter table t rename column b to x,add index ix(x),add index ib(b)", errno.ErrKeyColumnDoesNotExits)
	require.ErrorContains(t, tk.ExecToErr("alter table t drop column b,add column c int after b"), "operate same column")
	for _, suffix := range []string{"", ", add column c int, add index ic(c)"} {
		require.ErrorContains(t, tk.ExecToErr("alter table t drop column b, add index ib(b)"+suffix), "operate same column 'b'")
	}
	tk.MustExec("alter table t add column if not exists a int,add index ia2(a),modify column b bigint")
}

func cancelMultiSchemaBackfill(t *testing.T, store kv.Storage, tk *testkit.TestKit, sql string) {
	t.Helper()
	other := testkit.NewTestKit(t, store)
	var cancelOnce sync.Once
	result := make(chan error, 1)
	const fp = "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced"
	testfailpoint.EnableCall(t, fp, func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange {
			return
		}
		for _, sub := range job.MultiSchemaInfo.SubJobs {
			if sub.Type == model.ActionAddIndex && sub.SchemaState == model.StateWriteReorganization {
				cancelOnce.Do(func() {
					ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
					rows, err := sqlexec.ExecSQL(ctx, other.Session().GetSQLExecutor(), "admin cancel ddl jobs %?", job.ID)
					if err == nil && (len(rows) != 1 || !strings.Contains(rows[0].GetString(1), "success")) {
						err = errors.New("admin cancel ddl jobs did not report success")
					}
					result <- err
				})
			}
		}
	})
	defer func() {
		testfailpoint.Disable(t, fp)
		select {
		case err := <-result:
			assert.NoError(t, err)
		default:
			t.Error("backfill cancellation was not attempted")
		}
	}()
	tk.MustGetErrCode(sql, errno.ErrCancelledDDLJob)
}

func TestMultiSchemaChangeDependencyRollback(t *testing.T) {
	t.Run("global index", testMultiSchemaGlobalIndexRollback)
	t.Run("rename with primary key", testRenameWithPrimaryKeyRollback)

	for _, cancelDuringCommit := range []bool{false, true} {
		name := "invisible implicit primary key"
		if cancelDuringCommit {
			name = "cancel staged column"
		}
		t.Run(name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t(a int)")
			rows := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t'").Rows()
			id, err := strconv.ParseInt(rows[0][0].(string), 10, 64)
			require.NoError(t, err)
			if cancelDuringCommit {
				const fp = "github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate"
				testfailpoint.EnableCall(t, fp, func(parent, proxy *model.Job) {
					if proxy.Type == model.ActionAddColumn && parent.MultiSchemaInfo.SubJobs[proxy.MultiSchemaInfo.Seq].SchemaState == model.StateWriteReorganization {
						proxy.State = model.JobStateCancelled
						proxy.Error = meta.ErrTableNotExists
					}
				})
				tk.MustGetErrCode("alter table t add c int, add index ic(c)", errno.ErrNoSuchTable)
				testfailpoint.Disable(t, fp)
			} else {
				const fp = "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted"
				testfailpoint.EnableCall(t, fp, func() { t.Error("unexpected DDL job submission") })
				tk.MustGetErrCode("alter table t add c int not null default 1, add unique index uc(c) invisible", errno.ErrPKIndexCantBeInvisible)
				testfailpoint.Disable(t, fp)
			}
			require.Nil(t, model.FindColumnInfo(testGetTable(t, dom, id).Meta().Columns, "c"))
			tk.MustExec("alter table t add c varchar(10)")
			tk.MustQuery("show columns from t like 'c'").CheckAt([]int{1}, testkit.Rows("varchar(10)"))
		})
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int,b int)")
	tk.MustExec("insert into t values(1,2),(2,2)")
	tk.MustGetErrCode("alter table t add c int default 1,add unique index ic(c)", errno.ErrDupEntry)
	tk.MustGetErrCode("alter table t rename column b to x,add unique index ix(x)", errno.ErrDupEntry)
	cancelMultiSchemaBackfill(t, store, tk, "alter table t add c int,add index ic(c)")
	tk.MustQuery("select * from t order by a").Check(testkit.Rows("1 2", "2 2"))
	tk.MustQuery("show index from t").Check(testkit.Rows())
	tk.MustExec("admin check table t")
}

func runMultiSchemaWithDML(t *testing.T, store kv.Storage, tk *testkit.TestKit, sql string) *model.Job {
	t.Helper()
	other := testkit.NewTestKit(t, store)
	other.MustExec("use test")
	runDML := func() error {
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		exec := other.Session().GetSQLExecutor()
		rows, err := sqlexec.ExecSQL(ctx, exec, "show columns from t like 'x'")
		if err != nil {
			return err
		}
		col := "b"
		if len(rows) != 0 {
			col = "x"
		}
		if _, err = other.Exec("insert into t(a," + col + ") values(2,3)"); err != nil {
			return err
		}
		if _, err = other.Exec("update t set " + col + "=4 where a=2"); err != nil {
			return err
		}
		rows, err = sqlexec.ExecSQL(ctx, exec, "select a,"+col+" from t where "+col+"=4")
		if err != nil {
			return err
		}
		if len(rows) != 1 || rows[0].GetInt64(0) != 2 || rows[0].GetInt64(1) != 4 {
			return errors.New("expected only the updated row (2, 4) during multi-schema change")
		}
		_, err = other.Exec("delete from t where a=2")
		return err
	}
	var mu sync.Mutex
	var id int64
	var dmlErr error
	const fp = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	testfailpoint.EnableCall(t, fp, func(job *model.Job) {
		if job.Type != model.ActionMultiSchemaChange {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if dmlErr == nil {
			id = job.ID
			dmlErr = runDML()
		}
	})
	_, ddlErr := tk.Exec(sql)
	testfailpoint.Disable(t, fp)
	mu.Lock()
	defer mu.Unlock()
	require.NoError(t, dmlErr)
	require.NoError(t, ddlErr)
	tk.MustExec("admin check table t")
	history, err := ddl.GetHistoryJobByID(tk.Session(), id)
	require.NoError(t, err)
	require.NotNil(t, history)
	return history
}

func TestMultiSchemaChangeDependencyDML(t *testing.T) {
	t.Run("sparse writable columns", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int primary key, a int, b int, c int)")
		rows := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t'").Rows()
		id, err := strconv.ParseInt(rows[0][0].(string), 10, 64)
		require.NoError(t, err)
		tbl := testGetTable(t, dom, id)
		cols := tbl.Meta().Columns
		// Leave a gap before the write-only column in the duplicate probe row.
		cols[2].State, cols[3].State = model.StateDeleteOnly, model.StateWriteOnly
		resetColumns := tbl.(interface{ ResetColumnsCache() }).ResetColumnsCache
		resetColumns()
		defer func() {
			cols[2].State, cols[3].State = model.StatePublic, model.StatePublic
			resetColumns()
		}()
		tk.MustExec("insert ignore into t(id,a) values(1,10),(1,20)")
		tk.MustExec("replace into t(id,a) values(2,30)")
		tk.MustExec("insert into t(id,a) values(3,40) on duplicate key update a=50")
		tk.MustQuery("select id,a from t order by id").Check(testkit.Rows("1 10", "2 30", "3 40"))
	})

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int,b int)")
	tk.MustExec("insert into t values(1,2)")
	tk.MustExec("set tidb_stats_update_during_ddl=1")
	history := runMultiSchemaWithDML(t, store, tk, "alter table t add c int default 3,add index ic(c,b)")
	require.EqualValues(t, model.AnalyzeStateDone, history.ReorgMeta.AnalyzeState)
	tk.MustExec("drop table t")

	other := testkit.NewTestKit(t, store)
	other.MustExec("use test")
	afterBackfill := func(t *testing.T, alter string, dml []string) {
		t.Helper()
		// Commit after backfill, before the atomic commit batch publishes the column and index together.
		var once sync.Once
		done := make(chan error, 1)
		const fp = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
		testfailpoint.EnableCall(t, fp, func(job *model.Job) {
			if job.Type != model.ActionMultiSchemaChange {
				return
			}
			for _, sub := range job.MultiSchemaInfo.SubJobs {
				if (sub.Type == model.ActionAddIndex || sub.Type == model.ActionAddPrimaryKey) &&
					sub.SchemaState == model.StateWriteReorganization && !sub.Revertible {
					once.Do(func() {
						for _, sql := range dml {
							if _, err := other.Exec(sql); err != nil {
								done <- errors.New(sql + ": " + err.Error())
								return
							}
						}
						done <- nil
					})
				}
			}
		})
		_, err := tk.Exec("alter table t " + alter)
		testfailpoint.Disable(t, fp)
		require.NoError(t, err, alter)
		select {
		case err := <-done:
			require.NoError(t, err, alter)
		default:
			t.Fatalf("missed post-backfill DML window for %s", alter)
		}
	}
	if !kerneltype.IsNextGen() {
		t.Run("explicit row ID", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			defer vardef.EnableFastReorg.Store(vardef.EnableFastReorg.Swap(false))
			defer vardef.EnableDistTask.Store(vardef.EnableDistTask.Swap(false))
			tk.MustExec("create table t(a int)")
			defer tk.MustExec("drop table t")
			tk.MustExec("insert into t values(10)")
			other.MustExec("set tidb_opt_write_row_id=1")
			defer other.MustExec("set tidb_opt_write_row_id=0")
			afterBackfill(t, "add c int not null default 1, add unique key uc(c)", []string{
				"insert ignore into t(_tidb_rowid,a) values(99,20)",
			})
			tk.MustQuery("select * from t").Check(testkit.Rows("10 1"))
			tk.MustExec("admin check table t")
		})
	}
	check := func(alter, idx, predicate string) {
		t.Helper()
		create := "create table t(a int, b int default 0, u int, unique key(a,b))"
		if idx == "u" {
			create += " partition by range(b) (partition p0 values less than (10), partition p1 values less than (maxvalue))"
		}
		tk.MustExec(create)
		tk.MustExec("insert into t(a) values (1),(2),(3),(4)")
		insert, col := "insert into t(a) values (41)", "b"
		if idx == "ix" {
			insert, col = "insert into t(a,b) values (41,0)", "x"
		}
		dml := []string{
			insert,
			"update t set a = 50 where a = 1",
			"insert into t(a) values (2) on duplicate key update a = 52",
			// Use the old name during rename and cross the partition boundary on partitioned tables.
			"update t set b = 20 where a = 50",
			"delete from t where a = 3 and b = 0",
		}

		afterBackfill(t, alter, dml)
		tk.MustQuery("select a," + col + " from t order by a").Check(testkit.Rows("4 0", "41 0", "50 20", "52 0"))
		suffix := " index(" + idx + ") where " + predicate + " order by a"
		tk.MustQuery("select * from t force" + suffix).Check(tk.MustQuery("select * from t ignore" + suffix).Rows())
		tk.MustExec("admin check table t")
		tk.MustExec("drop table t")
	}
	forEachMultiSchemaReorgMode(tk, func() {
		for _, add := range []string{
			"add column c int default 1",
			"add column c int not null",
			"add column c timestamp default current_timestamp",
			"add column c varchar(32) default (date_format(now(), '%Y-%m-%d'))",
			"add column c enum('x','y') not null",
			"add column c int default 1 first",
			"drop column u, add column c int default 1 first",
		} {
			check(add+", add index ic(c)", "ic", "c is not null")
		}
	})
	for _, pos := range []string{"", " first"} {
		check("add column c int default 1"+pos+", add index imix((a + 1), c)", "imix", "a + 1 > 0 and c = 1")
	}
	check("add column c int not null default 1, add primary key (a,c) nonclustered", "`primary`", "a > 0 and c = 1")
	check("add column c int default 1, add unique index u(a,c) global", "u", "a > 0 and c = 1")
	check("rename column b to x, add column c int default 1, add index ix(x,c)", "ix", "x >= 0 and c = 1")
}

func TestMultiSchemaChangeDependencyMView(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("set tidb_mview_enable=on")
	tk.MustExec("create table t(a int not null,b int not null,index ia(a))")
	tk.MustExec("create materialized view log on t(a,b)")
	tk.MustExec("create materialized view mv(a,minb,cnt) refresh fast next now() as select a,min(b),count(1) from t group by a")
	require.ErrorContains(t, tk.ExecToErr("alter table t add c int,add index ic(c),drop index ia"), "required by materialized view")
	tk.MustExec("alter table t add c int,add index iac(a,c),drop index ia")
	require.ErrorContains(t, tk.ExecToErr("alter table t add d int, alter index iac invisible"), "required by materialized view")
	tk.MustExec("alter table t add d int,add index ib(b)")
}

func TestMultiSchemaChangeForeignKeyProjection(t *testing.T) {
	for _, index := range []string{", index ip(pid)", ""} {
		name := "rollback add FK with existing index"
		if index == "" {
			name = "rollback add FK with automatic index"
		}
		t.Run(name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
			tk.MustExec("use test")
			tk.MustExec("create table p(id int primary key)")
			tk.MustExec("insert into p values(1)")
			tk.MustExec("create table ch(pid int" + index + ")")
			tk.MustExec("insert into ch values(1),(1)")
			tk.MustGetErrCode("alter table ch add unique index uc(c), add constraint fk foreign key(pid) references p(id), add c int default 1", errno.ErrDupEntry)
			tk.MustQuery("select constraint_name from information_schema.referential_constraints where constraint_schema='test' and table_name='ch'").Check(testkit.Rows())
			if index == "" {
				tk.MustQuery("show index from ch").Check(testkit.Rows())
			} else {
				tk.MustQuery("show index from ch").CheckAt([]int{2}, testkit.Rows("ip"))
			}
			tk.MustExec("admin check table ch")
		})
	}
	t.Run("rollback drop FK", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("insert into p values(1)")
		tk.MustExec("create table child(pid int,v int,index ip(pid),constraint fk foreign key(pid) references p(id))")
		tk.MustExec("insert into child values(1,10),(1,10)")
		tk.MustGetErrCode("alter table child drop foreign key fk, drop index ip, add unique index ux(v)", errno.ErrDupEntry)
		tk.MustQuery("select constraint_name from information_schema.referential_constraints where constraint_schema='test' and table_name='child'").Check(testkit.Rows("fk"))
		tk.MustQuery("show index from child").CheckAt([]int{2}, testkit.Rows("ip"))
		tk.MustGetErrCode("insert into child values(999,20)", errno.ErrNoReferencedRow2)
		tk.MustExec("admin check table child")
		tk.MustExec("alter table child drop foreign key fk, drop index ip")
		tk.MustQuery("show index from child").Check(testkit.Rows())
		tk.MustExec("insert into child values(999,20)")
	})

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table parent(id int primary key)")
	const createChild = "create table child(pid int,v int,index ip(pid),constraint fk foreign key(pid) references parent(id))"
	for _, tc := range []struct {
		clauses string
		indexes []string
	}{
		{"drop index ip, drop foreign key fk", nil},
		{"drop index ip, drop foreign key fk, add index ix(v)", []string{"ix"}},
		{"drop index ip, add index j(pid)", []string{"j"}},
		{"add index j(pid), drop index ip", []string{"j"}},
		{"drop index ip, add index j(pid), add index k(v)", []string{"j", "k"}},
		{"add index j(pid), drop index ip, add index k(v)", []string{"j", "k"}},
	} {
		t.Run(tc.clauses, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec(createChild)
			defer tk.MustExec("drop table child")
			tk.MustExec("alter table child " + tc.clauses)
			tk.MustQuery("show index from child").CheckAt([]int{2}, testkit.Rows(tc.indexes...))
			if strings.Contains(tc.clauses, "drop foreign key") {
				tk.MustExec("insert into child values(1,10)")
			} else {
				tk.MustGetErrCode("insert into child values(1,10)", errno.ErrNoReferencedRow2)
			}
		})
	}

	tk.MustExec("create table child(pid int)")
	tk.MustExec("alter table child add constraint fk foreign key (pid) references parent(id)")
	tk.MustGetErrCode("insert into child values(1)", errno.ErrNoReferencedRow2)
	tk.MustExec("alter table child add index other(pid), add column c int")
	tk.MustGetErrCode("alter table child drop index fk, drop index other", errno.ErrDropIndexNeededInForeignKey)
	tk.MustExec("alter table child drop index other, add column d int")
	tk.MustExec("admin check table child")

	tk.MustExec("drop table child")
	tk.MustExec("create table child(b int, index ib(b), constraint fk foreign key (b) references parent(id))")
	tk.MustGetErrCode("alter table child rename column b to x, drop index ib", errno.ErrDropIndexNeededInForeignKey)
	tk.MustExec("alter table child add index ib2(b)")
	tk.MustExec("alter table child rename column b to x, drop index ib")
	tk.MustGetErrCode("insert into child(x) values(1)", errno.ErrNoReferencedRow2)

	tk.MustExec("create table p(a int, index ia(a))")
	tk.MustExec("create table c(a int, foreign key (a) references p(a))")
	tk.MustExec("drop table child")
	tk.MustExec(createChild)
	const fp = "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted"
	testfailpoint.EnableCall(t, fp, func() { t.Error("unexpected DDL job submission") })
	tk.MustGetErrCode("alter table p rename column a to x, drop index ia", errno.ErrDropIndexNeededInForeignKey)
	tk.MustGetErrCode("alter table child drop column pid, drop foreign key fk", errno.ErrFkColumnCannotDrop)
	tk.MustGetErrCode("alter table child drop foreign key fk, drop column pid", errno.ErrFkColumnCannotDrop)
	testfailpoint.Disable(t, fp)
	tk.MustExec("alter table p add index ia2(a)")
	tk.MustExec("alter table p rename column a to x, drop index ia")
	tk.MustGetErrCode("insert into c values(1)", errno.ErrNoReferencedRow2)
}

func TestMultiSchemaChangeMergeBeforeRename(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("insert into t values (1, 2)")
	history := runMultiSchemaWithDML(t, store, tk, "alter table t rename column b to x, add index ix(x), add index ia(a)")
	subs := history.MultiSchemaInfo.SubJobs
	require.Len(t, subs, 2)
	require.Equal(t, model.ActionAddIndex, subs[0].Type)
	require.Equal(t, model.ActionModifyColumn, subs[1].Type)
	tk.MustQuery("select x from t force index(ia) where a=1").Check(testkit.Rows("2"))
	tk.MustQuery("select a from t force index(ix) where x=2").Check(testkit.Rows("1"))

	tk.MustExec("create table tt(a int, b int)")
	tk.MustExec("alter table tt add index ta(a), add column c int, add unique index tb(b), add column d int")
	tk.MustQuery("select job_type from information_schema.ddl_jobs limit 4").Check(testkit.Rows(
		"alter table multi-schema change", "add column /* subjob */", "add column /* subjob */", "add index /* subjob */"))
}

func TestMultiSchemaAllActionsRollbackMatrix(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(conf *config.Config) { conf.EnableStorageClass = true })
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table parent(id int primary key)")
	tk.MustExec("insert into parent values (1),(2)")
	for _, clause := range []string{
		"add column c int", "drop column b", "alter column b set default 7",
		"modify column b varchar(20)", "modify column b int comment 'changed'",
		"add index ib(b)", "drop index ib", "rename index ib to ib2", "alter index ib invisible",
		"add primary key(id) nonclustered", "drop primary key",
		"add constraint fk foreign key(pid) references parent(id)", "drop foreign key fk",
		"auto_increment = 100000", "comment = 'changed'", "default character set utf8mb4",
		`engine_attribute = '{"storage_class":[{"tier":"IA"}]}'`,
	} {
		t.Run(clause, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			idDef := "id int not null"
			if clause == "auto_increment = 100000" {
				idDef = "id int not null auto_increment unique"
			}
			tk.MustExec("create table t(" + idDef + ", pid int, b int, v int, key ip(pid)) default charset utf8")
			tk.MustExec("insert into t values(1,1,10,42),(2,2,20,42)")
			switch clause {
			case "drop index ib", "rename index ib to ib2", "alter index ib invisible":
				tk.MustExec("alter table t add index ib(b)")
			case "drop primary key":
				tk.MustExec("alter table t add primary key(id) nonclustered")
			case "drop foreign key fk":
				tk.MustExec("alter table t add constraint fk foreign key(pid) references parent(id)")
			}
			rows := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t'").Rows()
			id, err := strconv.ParseInt(rows[0][0].(string), 10, 64)
			require.NoError(t, err)
			before := testGetTable(t, dom, id).Meta().Clone()
			tk.MustGetErrCode("alter table t "+clause+", add unique index dup(v)", errno.ErrDupEntry)
			after := testGetTable(t, dom, id).Meta()
			require.Equal(t, before.Columns, after.Columns)
			require.Equal(t, before.Indices, after.Indices)
			if len(before.ForeignKeys) == 0 {
				require.Empty(t, after.ForeignKeys)
			} else {
				require.Equal(t, before.ForeignKeys, after.ForeignKeys)
			}
			require.Equal(t, before.Comment, after.Comment)
			require.Equal(t, before.Charset, after.Charset)
			require.Equal(t, before.Collate, after.Collate)
			require.Equal(t, before.AutoIncID, after.AutoIncID)
			require.Equal(t, before.EngineAttribute, after.EngineAttribute)
			tk.MustExec("admin check table t")
		})
	}
}

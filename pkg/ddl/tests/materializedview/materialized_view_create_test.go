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

package materializedview_test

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
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlsess "github.com/pingcap/tidb/pkg/ddl/session"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func newMViewTestKit(t testing.TB, store kv.Storage) *testkit.TestKit {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_mview_enable = on")
	return tk
}

func TestCreateMaterializedViewBuildFailureRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_fail (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	tk.MustQuery("select count(*) from information_schema.tables where table_schema = 'test' and table_name = 'mv_fail'").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewBuildContextCanceledRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", `return("context-canceled")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_ctx_cancel (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	tk.MustQuery("show tables like 'mv_ctx_cancel'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRollbackIgnoreMissingRefreshInfoTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoTableNotExists", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoTableNotExists"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_missing_refresh_meta (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	tk.MustQuery("show tables like 'mv_missing_refresh_meta'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRollbackRefreshInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_rollback_atomic (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_rollback_atomic (a, b) purge next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_create_mv_rollback_atomic"))
	require.NoError(t, err)

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock refresh info delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable(cleanupErrFP))
		require.NoError(t, failpoint.Disable(buildErrFP))
	}()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	releaseRetry := func() {
		select {
		case <-allowRetry:
		default:
			close(allowRetry)
		}
	}
	defer releaseRetry()
	rollbackAttempts := 0
	var mviewID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mviewID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	tkInspect := newMViewTestKit(t, store)
	tkInspect.MustExec("use test")
	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_rollback_atomic (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_rollback_atomic group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW rollback retry")
	}
	require.NotZero(t, mviewID)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mviewID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMView, err := metaMut.GetTable(dbInfo.ID, mviewID)
		require.NoError(t, err)
		require.NotNil(t, persistedMView)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedBase.MaterializedViewBase)
		require.Contains(t, persistedBase.MaterializedViewBase.MViewIDs, mviewID)
		return nil
	}))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	releaseRetry()
	require.Error(t, <-ddlErrCh)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
}

func TestCreateMaterializedViewRollbackUpdateSchemaVersionFailureRetries(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_rollback_retry (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_rollback_retry (a, b) purge next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_create_mv_rollback_retry"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t_create_mv_rollback_retry"))
	require.NoError(t, err)

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	defer func() {
		require.NoError(t, failpoint.Disable(buildErrFP))
	}()

	var updateVersionErrOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionCreateMaterializedView && job.IsRollbackDone() {
			updateVersionErrOnce.Do(func() {
				*err = fmt.Errorf("mock materialized view rollback schema version error")
			})
		}
	})

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	releaseRetry := func() {
		select {
		case <-allowRetry:
		default:
			close(allowRetry)
		}
	}
	defer releaseRetry()
	rollbackAttempts := 0
	var mviewID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mviewID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	tkInspect := newMViewTestKit(t, store)
	tkInspect.MustExec("use test")
	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_rollback_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_rollback_retry group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW rollback retry")
	}
	require.NotZero(t, mviewID)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mviewID)).Check(testkit.Rows("1"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMView, err := metaMut.GetTable(dbInfo.ID, mviewID)
		require.NoError(t, err)
		require.NotNil(t, persistedMView)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedBase.MaterializedViewBase)
		require.Contains(t, persistedBase.MaterializedViewBase.MViewIDs, mviewID)
		persistedMLog, err := metaMut.GetTable(dbInfo.ID, mlogTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedMLog.MaterializedViewLog)
		require.Contains(t, persistedMLog.MaterializedViewLog.DependentMViewIDs, mviewID)
		return nil
	}))

	releaseRetry()
	require.Error(t, <-ddlErrCh)
	tk.MustQuery("show tables like 'mv_create_rollback_retry'").Check(testkit.Rows())
	tk.MustExec("drop materialized view log on t_create_mv_rollback_retry")
}

func TestCreateMaterializedViewRollbackRechecksJobMetaAfterReopenTxn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_recheck_job_meta (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_recheck_job_meta (a, b) purge next date_add(now(), interval 1 hour)")

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	defer func() {
		require.NoError(t, failpoint.Disable(buildErrFP))
	}()

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/forceStepSavepointFallback", "return(true)")

	var updateVersionErrOnce sync.Once
	var updateVersionErrInjected atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionCreateMaterializedView && job.IsRollbackDone() {
			updateVersionErrOnce.Do(func() {
				updateVersionErrInjected.Store(true)
				*err = fmt.Errorf("mock materialized view rollback schema version error")
			})
		}
	})

	tkConcurrent := newMViewTestKit(t, store)
	var expectedErrorCount atomic.Int64
	concurrentUpdateDone := make(chan struct{})
	var concurrentUpdateOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterStepSavepointFallbackRollback", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !updateVersionErrInjected.Load() {
			return
		}
		concurrentUpdateOnce.Do(func() {
			jobBytes, err := job.Encode(false)
			require.NoError(t, err)
			concurrentJob := &model.Job{}
			require.NoError(t, concurrentJob.Decode(jobBytes))
			concurrentJob.ErrorCount++
			expectedErrorCount.Store(concurrentJob.ErrorCount)
			updatedJobBytes, err := concurrentJob.Encode(false)
			require.NoError(t, err)
			tkConcurrent.MustExec(fmt.Sprintf(
				"update mysql.tidb_ddl_job set job_meta = %s where job_id = %d",
				ddlutil.WrapKey2String(updatedJobBytes), job.ID,
			))
			close(concurrentUpdateDone)
		})
	})

	var bypassedRecheck atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !updateVersionErrInjected.Load() {
			return
		}
		select {
		case <-concurrentUpdateDone:
			if job.ErrorCount < expectedErrorCount.Load() {
				bypassedRecheck.Store(true)
			}
		default:
		}
	})

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	releaseRetry := func() {
		select {
		case <-allowRetry:
		default:
			close(allowRetry)
		}
	}
	defer releaseRetry()
	var retryOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		select {
		case <-concurrentUpdateDone:
		default:
			return
		}
		if job.ErrorCount != expectedErrorCount.Load() {
			return
		}
		retryOnce.Do(func() {
			close(retryStarted)
			<-allowRetry
		})
	})

	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_recheck_job_meta (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_recheck_job_meta group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW retry with concurrent job metadata")
	}

	releaseRetry()
	require.Error(t, <-ddlErrCh)
	require.True(t, updateVersionErrInjected.Load())
	require.False(t, bypassedRecheck.Load())
}

func TestCreateMaterializedViewRefreshInfoUpsertFailureRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists", "1*return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists"))
	}()

	err := tk.ExecToErr("create materialized view mv_upsert_fail (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	require.ErrorContains(t, err, "tidb_mview_refresh_info")
	require.NotContains(t, err.Error(), "Information schema is changed")
	require.NotContains(t, err.Error(), "Duplicate entry")
	tk.MustQuery("show tables like 'mv_upsert_fail'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
	rows := tk.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
	require.NotEmpty(t, rows)
	jobID := fmt.Sprint(rows[0][0])
	tk.MustQuery("select ((select count(*) from mysql.gc_delete_range where job_id=" + jobID + ") + (select count(*) from mysql.gc_delete_range_done where job_id=" + jobID + ")) > 0").Check(testkit.Rows("1"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRetryUsesBuildResult(t *testing.T) {
	for _, tc := range []struct {
		name             string
		failpoint        string
		failResultCommit bool
		ambiguousCommit  bool
		exhaustRetries   bool
		failResultRead   bool
		cancelRetry      bool
		abortRetry       bool
		uncertainAbsent  bool
		errorLimit       int
		observeRollback  bool
		invalidResult    string
		wantErr          string
		failFinalTxn     bool
		failRefreshInfo  bool
		empty            bool
	}{
		{name: "successful result commit", observeRollback: true},
		{name: "after build", failpoint: "mockCreateMaterializedViewPostBuildRetryableErr"},
		{name: "after refresh info", failpoint: "mockCreateMaterializedViewPostBuildAfterRefreshInfoUpsertRetryableErr"},
		{name: "final metadata transaction", failFinalTxn: true},
		{name: "refresh info write", failRefreshInfo: true},
		{name: "result commit", failResultCommit: true},
		{name: "ambiguous result commit", ambiguousCommit: true, observeRollback: true},
		{name: "ambiguous result commit retry exhaustion", ambiguousCommit: true, exhaustRetries: true},
		{name: "ambiguous result commit read retry", ambiguousCommit: true, exhaustRetries: true, failResultRead: true},
		{name: "result commit retry exhaustion", failResultCommit: true, exhaustRetries: true},
		{name: "result commit read retry", failResultCommit: true, exhaustRetries: true, failResultRead: true},
		{name: "known aborted retry budget", failResultCommit: true, exhaustRetries: true, abortRetry: true, errorLimit: 2, wantErr: kv.ErrTxnRetryable.Error()},
		{name: "uncertain commit missing result", ambiguousCommit: true, exhaustRetries: true, failResultRead: true, uncertainAbsent: true, errorLimit: 1},
		{name: "cancel result retry", exhaustRetries: true, cancelRetry: true},
		{name: "conflicting result", ambiguousCommit: true, exhaustRetries: true, invalidResult: "conflict", wantErr: "conflicting persisted build read tso"},
		{name: "invalid result json", ambiguousCommit: true, exhaustRetries: true, invalidResult: "invalid", wantErr: "decode persisted build result"},
		{name: "missing result tso", ambiguousCommit: true, exhaustRetries: true, invalidResult: "missing", wantErr: "invalid persisted build read tso"},
		{name: "empty build", failpoint: "mockCreateMaterializedViewPostBuildRetryableErr", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int, b int not null)")
			if !tc.empty {
				tk.MustExec("insert into t values (1, 10), (1, 5), (null, 7), (null, 3)")
			}
			tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
			if tc.failpoint != "" {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/"+tc.failpoint, "1*return(true)")
			}
			if tc.exhaustRetries {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/fastCreateMaterializedViewBuildResultRetry", "return(true)")
			}
			if tc.errorLimit != 0 {
				originalLimit := tk.MustQuery("select @@global.tidb_ddl_error_count_limit").Rows()[0][0]
				tk.MustExec(fmt.Sprintf("set global tidb_ddl_error_count_limit = %d", tc.errorLimit))
				t.Cleanup(func() { tk.MustExec(fmt.Sprintf("set global tidb_ddl_error_count_limit = %v", originalLimit)) })
			}
			var builds, resultAttempts, resultLoads atomic.Int32
			var readTS atomic.Uint64
			var jobID atomic.Int64
			var changedTS, uncommittedVisible, committedMissing atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/createMaterializedViewBuildMaintainMemQuotaApplied", func(int64) {
				builds.Add(1)
			})
			checkTK := newMViewTestKit(t, store)
			checkSession := ddlsess.NewSession(checkTK.Session())
			callbackErrors := make(chan error, 1)
			recordCallbackError := func(err error) {
				if err != nil {
					select {
					case callbackErrors <- err:
					default:
					}
				}
			}
			assertNoCallbackError := func() {
				t.Helper()
				select {
				case err := <-callbackErrors:
					require.NoError(t, err)
				default:
				}
			}
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeCreateMaterializedViewBuildResultCommit", func(id int64, ts uint64, err *error) {
				jobID.Store(id)
				if !readTS.CompareAndSwap(0, ts) && readTS.Load() != ts {
					changedTS.Store(true)
				}
				attempt := resultAttempts.Add(1)
				failedAttempts := int32(2)
				if tc.failResultRead {
					failedAttempts = 4
				}
				failCommit := tc.cancelRetry || tc.abortRetry || tc.exhaustRetries && attempt <= failedAttempts && (!tc.ambiguousCommit || attempt > 1)
				if failCommit || attempt == 1 && tc.failResultCommit {
					if attempt == 1 && tc.failResultCommit {
						rows, queryErr := checkSession.Execute(context.Background(), "select count(*) from mysql.tidb_ddl_reorg where job_id = %?", "test-mview-result-visibility", id)
						if queryErr != nil {
							recordCallbackError(queryErr)
							*err = queryErr
							return
						}
						uncommittedVisible.Store(rows[0].GetInt64(0) != 0)
					}
					*err = kv.ErrTxnRetryable
				}
			})
			if tc.ambiguousCommit {
				var injected atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewBuildResultCommit", func(id int64, _ uint64, err *error) {
					if injected.CompareAndSwap(false, true) {
						rows, queryErr := checkSession.Execute(context.Background(), "select count(*) from mysql.tidb_ddl_reorg where job_id = %?", "test-mview-result-visibility", id)
						if queryErr != nil {
							recordCallbackError(queryErr)
							*err = queryErr
							return
						}
						committedMissing.Store(rows[0].GetInt64(0) != 1)
						if tc.uncertainAbsent {
							// Model an uncertain commit that did not persist its result.
							_, deleteErr := checkSession.Execute(context.Background(), "delete from mysql.tidb_ddl_reorg where job_id = %?", "test-uncertain-mview-result", id)
							recordCallbackError(deleteErr)
						}
						*err = terror.ErrResultUndetermined
					}
				})
			}
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadCreateMaterializedViewBuildResult", func(id int64, err *error) {
				if !tc.exhaustRetries || resultAttempts.Load() == 0 {
					return
				}
				load := resultLoads.Add(1)
				// Stop the old unbounded loop so this regression fails promptly.
				if tc.abortRetry && load > int32(tc.errorLimit) {
					*err = kv.ErrEntryTooLarge
					return
				}
				if tc.invalidResult != "" && load == 1 {
					result := fmt.Sprintf(`{"mview_build_read_tso":%d}`, readTS.Load()+1)
					if tc.invalidResult == "invalid" {
						result = "not json"
					} else if tc.invalidResult == "missing" {
						result = "{}"
					}
					_, updateErr := checkSession.Execute(context.Background(), "update mysql.tidb_ddl_reorg set reorg_meta = %? where job_id = %?", "test-invalid-mview-result", result, id)
					recordCallbackError(updateErr)
				}
				if tc.cancelRetry {
					if load == 1 {
						rows, cancelErr := checkSession.Execute(context.Background(), "admin cancel ddl jobs %?", "test-cancel-mview-result", id)
						if cancelErr == nil && (len(rows) != 1 || rows[0].GetString(1) != "successful") {
							cancelErr = fmt.Errorf("cancel materialized view job %d was unsuccessful", id)
						}
						recordCallbackError(cancelErr)
					}
					*err = kv.ErrTxnRetryable
				} else if tc.failResultRead && load == 1 {
					*err = kv.ErrTxnRetryable
				}
			})
			var refreshFailed atomic.Bool
			if tc.failRefreshInfo {
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewRefreshInfoWrite", func(err *error) {
					if *err == nil && refreshFailed.CompareAndSwap(false, true) {
						*err = kv.ErrTxnRetryable
					}
				})
			}
			var finalFailed atomic.Bool
			if tc.failFinalTxn {
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
					if job.Type == model.ActionCreateMaterializedView && job.IsDone() && finalFailed.CompareAndSwap(false, true) {
						*err = kv.ErrTxnRetryable
					}
				})
			}

			var observedLogs *observer.ObservedLogs
			if tc.observeRollback {
				core, logs := observer.New(zap.ErrorLevel)
				observedLogs = logs
				restoreLog := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.ErrorLevel)})
				defer restoreLog()
			}
			createErr := tk.ExecToErr("create materialized view mv_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
			if observedLogs != nil {
				require.Empty(t, observedLogs.FilterMessage("txnManager failed to handle OnStmtRollback").All())
			}
			assertNoCallbackError()
			require.Eventually(t, func() bool {
				rows, err := checkSession.Execute(context.Background(), "select job_id from mysql.tidb_ddl_reorg where job_id = %?", "test-mview-result-cleanup", jobID.Load())
				recordCallbackError(err)
				return err != nil || len(rows) == 0
			}, 5*time.Second, 10*time.Millisecond)
			assertNoCallbackError()
			if tc.cancelRetry || tc.wantErr != "" {
				wantErr := tc.wantErr
				if tc.cancelRetry {
					wantErr = "Cancelled DDL job"
				}
				require.ErrorContains(t, createErr, wantErr)
				if tc.abortRetry {
					require.EqualValues(t, tc.errorLimit, resultLoads.Load())
					require.EqualValues(t, tc.errorLimit*2, resultAttempts.Load())
				}
				require.EqualValues(t, 1, builds.Load())
				require.Positive(t, resultLoads.Load())
				require.False(t, changedTS.Load())
				tk.MustQuery("show tables like 'mv_retry'").Check(testkit.Rows())
				tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
				return
			}
			require.NoError(t, createErr)
			if tc.empty {
				tk.MustQuery("select * from mv_retry").Check(testkit.Rows())
			} else {
				tk.MustQuery("select a, s, cnt from mv_retry order by a").Check(testkit.Rows("<nil> 10 2", "1 15 2"))
			}
			require.EqualValues(t, 1, builds.Load())
			require.NotZero(t, readTS.Load())
			require.False(t, changedTS.Load(), "read TSO changed between result-write attempts")
			require.False(t, uncommittedVisible.Load(), "uncommitted build result became visible")
			require.False(t, committedMissing.Load(), "committed build result was lost")
			if tc.exhaustRetries {
				wantAttempts, wantLoads := int32(2), int32(1)
				if tc.failResultRead {
					wantAttempts, wantLoads = 4, 2
				}
				if !tc.ambiguousCommit || tc.uncertainAbsent {
					wantAttempts++
				}
				require.Equal(t, wantAttempts, resultAttempts.Load())
				require.Equal(t, wantLoads, resultLoads.Load())
			} else if tc.failResultCommit || tc.ambiguousCommit {
				require.EqualValues(t, 2, resultAttempts.Load())
			}
			if tc.failFinalTxn {
				require.True(t, finalFailed.Load())
			}
			if tc.failRefreshInfo {
				require.True(t, refreshFailed.Load())
			}
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_retry"))
			require.NoError(t, err)
			require.True(t, mv.Meta().MaterializedView.GetInitBuildState().IsReady())
			tk.MustQuery(fmt.Sprintf("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mv.Meta().ID)).Check(testkit.Rows(fmt.Sprint(readTS.Load())))
		})
	}
}

func TestCreateMaterializedViewRetryWithResidualBuildRowsRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (null, 7), (null, 3)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildRetryableErr", "1*return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildRetryableErr"))
	}()

	checkTK := newMViewTestKit(t, store)
	checkSession := ddlsess.NewSession(checkTK.Session())
	callbackErrors := make(chan error, 1)
	var buildResultCommitted, removed atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewBuildResultCommit", func(_ int64, _ uint64, err *error) {
		if *err == nil {
			buildResultCommitted.Store(true)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, _ *error) {
		if job.Type == model.ActionCreateMaterializedView && job.SchemaState == model.StateWriteReorganization && buildResultCommitted.Load() && removed.CompareAndSwap(false, true) {
			// An imported table without a durable success result is still unsafe to reuse.
			if _, err := checkSession.Execute(context.Background(), "delete from mysql.tidb_ddl_reorg where job_id = %?", "test-remove-mview-result", job.ID); err != nil {
				callbackErrors <- err
			}
		}
	})

	err := tk.ExecToErr("create materialized view mv_retry_residual (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	select {
	case callbackErr := <-callbackErrors:
		require.NoError(t, callbackErr)
	default:
	}
	require.True(t, removed.Load())
	require.Error(t, err)
	require.ErrorContains(t, err, "detected residual build rows on retry")
	require.NotContains(t, err.Error(), "Duplicate entry")
	tk.MustQuery("show tables like 'mv_retry_residual'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRetryAfterUpsertFailure(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists", "1*return(true)"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr", `return("mock rollback alert delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	require.ErrorContains(t, err, "tidb_mview_refresh_info")
	require.NotContains(t, err.Error(), "Information schema is changed")
	require.NotContains(t, err.Error(), "mock rollback alert delete error")
	tk.MustQuery("show tables like 'mv_retry'").Check(testkit.Rows())

	tk.MustExec("create materialized view mv_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery("select a, s, cnt from mv_retry order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
}

func TestCreateMaterializedViewHistoryJobSchemaVersion(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_hist_schema_ver (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	rows := tk.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
	require.NotEmpty(t, rows)
	jobID, err := strconv.ParseInt(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
	require.NoError(t, err)
	require.Greater(t, historyJob.BinlogInfo.SchemaVersion, int64(0))
	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_hist_schema_ver"))
	require.NoError(t, err)
	require.NotNil(t, historyJob.BinlogInfo.TableInfo)
	require.Equal(t, mvTable.Meta().ID, historyJob.BinlogInfo.TableInfo.ID)
	require.Equal(t, mvTable.Meta().Name, historyJob.BinlogInfo.TableInfo.Name)
}

func TestCreateMaterializedViewCancelRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tkCancel := newMViewTestKit(t, store)
	tkCancel.MustExec("use test")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := newMViewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_cancel (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	jobID := ""
	require.Eventually(t, func() bool {
		rows := tkCancel.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
		if len(rows) == 0 || len(rows[0]) < 5 || strings.ToLower(fmt.Sprint(rows[0][4])) != "write reorganization" {
			return false
		}
		jobID = fmt.Sprint(rows[0][0])
		return jobID != ""
	}, 30*time.Second, 100*time.Millisecond)

	tkCancel.MustExec("admin cancel ddl jobs " + jobID)
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false

	err := <-ddlDone
	require.ErrorContains(t, err, "Cancelled DDL job")
	rows := tkCancel.MustQuery("admin show ddl jobs where JOB_ID=" + jobID).Rows()
	require.Equal(t, "rollback done", rows[0][len(rows[0])-2])
	tk.MustQuery("show tables like 'mv_cancel'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRefreshInfoRunningAndSuccess(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := newMViewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_state (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	var initTS uint64
	var mviewID int64
	require.Eventually(t, func() bool {
		rows := tk.MustQuery("select MVIEW_ID, LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
		if len(rows) != 1 {
			return false
		}
		id, err := strconv.ParseInt(fmt.Sprint(rows[0][0]), 10, 64)
		if err != nil || id == 0 {
			return false
		}
		ts, err := strconv.ParseUint(fmt.Sprint(rows[0][1]), 10, 64)
		if err != nil || ts == 0 {
			return false
		}
		mviewID, initTS = id, ts
		return true
	}, 30*time.Second, 100*time.Millisecond)

	err := tk.ExecToErr("analyze table mv_state")
	require.ErrorContains(t, err, "initial build is in progress")
	for _, sql := range []string{
		"refresh materialized view mv_state fast",
		"refresh materialized view mv_state complete in place",
	} {
		err := tk.ExecToErr(sql)
		require.ErrorContains(t, err, "initial build is in progress", sql)
	}

	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false
	require.NoError(t, <-ddlDone)
	tk.MustQuery("select a, s, cnt from mv_state order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("1"))

	mvTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_state"))
	require.NoError(t, err)
	require.NotNil(t, mvTable.Meta().MaterializedView)
	require.Equal(t, model.MViewInitBuildReady, mvTable.Meta().MaterializedView.GetInitBuildState())
	tk.MustExec("analyze table mv_state")

	rows := tk.MustQuery(fmt.Sprintf("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mviewID)).Rows()
	finalTS, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	require.Greater(t, finalTS, initTS)
}

func TestCreateMaterializedViewBuildReadTSQueryTypeAlignment(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1)")

	ddlSe := ddlsess.NewSession(tk.Session())
	tk.MustExec("select * from t")
	expected := tk.Session().GetSessionVars().LastQueryInfo.StartTS
	require.NotZero(t, expected)

	rows, err := ddlSe.Execute(context.Background(),
		"SELECT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(@@tidb_last_query_info, '$.start_ts')) AS UNSIGNED), CAST(0 AS UNSIGNED))",
		"create-materialized-view-build-read-ts-ut",
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, expected, rows[0].GetUint64(0))
}

func TestCreateMaterializedViewSuccessRefreshInfoVisibilityBeforeCommit(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const afterUpsertFailpoint = "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewSuccessRefreshInfoUpsert"
	const postUpsertRetryableErr = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildAfterRefreshInfoUpsertRetryableErr"

	paused := make(chan struct{})
	resume := make(chan struct{})
	var pausedOnce sync.Once
	var resumeOnce sync.Once
	release := func() { resumeOnce.Do(func() { close(resume) }) }
	testfailpoint.EnableCall(t, afterUpsertFailpoint, func() {
		pausedOnce.Do(func() { close(paused) })
		<-resume
	})

	require.NoError(t, failpoint.Enable(postUpsertRetryableErr, "1*return(true)"))
	defer func() {
		release()
		require.NoError(t, failpoint.Disable(postUpsertRetryableErr))
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := newMViewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_upsert_visibility (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	var prewriteTS uint64
	require.Eventually(t, func() bool {
		rows := tk.MustQuery("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
		if len(rows) != 1 {
			return false
		}
		ts, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
		if err != nil || ts == 0 {
			return false
		}
		prewriteTS = ts
		return true
	}, 30*time.Second, 100*time.Millisecond)

	select {
	case <-paused:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for post-upsert failpoint")
	}

	rows := tk.MustQuery("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
	require.Len(t, rows, 1)
	visibleTS, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	require.Equal(t, prewriteTS, visibleTS)
	// The input log baseline becomes visible with the successful build watermark.
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))

	release()
	err = <-ddlDone
	require.NoError(t, err)
	tk.MustQuery("select a, s, cnt from mv_upsert_visibility order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("1"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("1"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Len(t, baseTable.Meta().MaterializedViewBase.MViewIDs, 1)
}

func TestCreateMaterializedViewPauseAndResume(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := newMViewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_pause (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	tkCtl := newMViewTestKit(t, store)
	tkCtl.MustExec("use test")
	jobID := ""
	require.Eventually(t, func() bool {
		rows := tkCtl.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
		if len(rows) == 0 || len(rows[0]) < 5 || strings.ToLower(fmt.Sprint(rows[0][4])) != "write reorganization" {
			return false
		}
		jobID = fmt.Sprint(rows[0][0])
		return jobID != ""
	}, 30*time.Second, 100*time.Millisecond)

	tkCtl.MustExec("admin pause ddl jobs " + jobID)
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false

	require.Eventually(t, func() bool {
		rows := tkCtl.MustQuery("admin show ddl jobs where JOB_ID=" + jobID).Rows()
		if len(rows) == 0 {
			return false
		}
		state := strings.ToLower(fmt.Sprint(rows[0][len(rows[0])-2]))
		return state == "paused"
	}, 30*time.Second, 100*time.Millisecond)

	tk.MustQuery("show tables like 'mv_pause'").Check(testkit.Rows("mv_pause"))
	err := tk.ExecToErr("select * from mv_pause")
	require.ErrorContains(t, err, "initial build is in progress")
	err = tk.ExecToErr("select * from mv_pause where a = 1")
	require.ErrorContains(t, err, "initial build is in progress")
	err = tk.ExecToErr("select * from mv_pause where a in (1, 2)")
	require.ErrorContains(t, err, "initial build is in progress")
	for _, sql := range []string{
		"insert into mv_pause values (9, 1, 1)",
		"replace into mv_pause values (9, 1, 1)",
		"load data local infile '/tmp/nonexistent.csv' into table mv_pause",
		"import into mv_pause from '/tmp/nonexistent.csv'",
	} {
		err = tk.ExecToErr(sql)
		require.ErrorContains(t, err, "not updatable", sql)
	}
	tkCtl.MustQuery("admin resume ddl jobs " + jobID).Check(testkit.Rows(jobID + " successful"))
	select {
	case err := <-ddlDone:
		if err != nil {
			require.ErrorContains(t, err, "detected residual build rows on retry")
			tk.MustQuery("show tables like 'mv_pause'").Check(testkit.Rows())
			return
		}
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting CREATE MATERIALIZED VIEW to finish after resume")
	}
	tk.MustQuery("select a, s, cnt from mv_pause order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
}

func TestCreateMaterializedViewIfNotExists(t *testing.T) {
	t.Run("existing", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (a int not null, b int not null)")
		tk.MustExec("insert into t values (1, 10)")
		tk.MustExec("create materialized view log if not exists on t (a, b)")
		tk.MustExec("create materialized view if not exists mv (a, s, cnt) as select a, sum(b), count(*) from t group by a")
		tk.MustQuery("select * from mv").Check(testkit.Rows("1 10 1"))

		mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
		require.NoError(t, err)
		log, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t"))
		require.NoError(t, err)
		mvInfo, logInfo := mv.Meta().Clone(), log.Meta().Clone()
		refreshInfo := tk.MustQuery("select * from mysql.tidb_mview_refresh_info").Rows()
		sourceInfo := tk.MustQuery("select * from mysql.tidb_mview_fast_refresh_source_info").Rows()
		purgeInfo := tk.MustQuery("select * from mysql.tidb_mlog_purge_info").Rows()
		tk.MustExec("insert into t values (2, 20)")
		logRows := tk.MustQuery("select * from `$mlog$t`").Rows()

		tk.MustExec("create materialized view log if not exists on t (a)")
		tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.$mlog$t' already exists"))
		tk.MustExec("create materialized view if not exists mv (a, cnt) as select a, count(*) from t group by a")
		tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.mv' already exists"))
		tk.MustQuery("select * from mv").Check(testkit.Rows("1 10 1"))
		require.Equal(t, logRows, tk.MustQuery("select * from `$mlog$t`").Rows())
		require.Equal(t, refreshInfo, tk.MustQuery("select * from mysql.tidb_mview_refresh_info").Rows())
		require.Equal(t, sourceInfo, tk.MustQuery("select * from mysql.tidb_mview_fast_refresh_source_info").Rows())
		require.Equal(t, purgeInfo, tk.MustQuery("select * from mysql.tidb_mlog_purge_info").Rows())
		mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
		require.NoError(t, err)
		log, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t"))
		require.NoError(t, err)
		require.Equal(t, mvInfo, mv.Meta().Clone())
		require.Equal(t, logInfo, log.Meta().Clone())

		tk.MustGetErrCode("create materialized view log on t (a)", 1050)
		tk.MustGetErrCode("create materialized view mv (a, cnt) as select a, count(*) from t group by a", 1050)
		tk.MustGetErrCode("create materialized view log if not exists on missing (a)", 1146)
		tk.MustGetErrCode("create materialized view if not exists missing_mv (a, cnt) as select a, count(*) from missing group by a", 1146)
		tk.MustExec("create table occupied (a int)")
		tk.MustExec("create materialized view if not exists occupied (a, cnt) as select a, count(*) from t group by a")
		tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.occupied' already exists"))
	})

	for _, isLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("concurrent/mlog=%t", isLog), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("insert into t values (1)")
			sql := "create materialized view if not exists mv (a, cnt) as select a, count(*) from t group by a"
			action, target := model.ActionCreateMaterializedView, "mv"
			if isLog {
				sql = "create materialized view log if not exists on t (a)"
				action, target = model.ActionCreateMaterializedViewLog, "$mlog$t"
			} else {
				tk.MustExec("create materialized view log on t (a)")
			}

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var paused atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == action && job.TableName == target && paused.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			})
			type result struct {
				err   error
				notes int
			}
			done := make(chan result, 2)
			var wg sync.WaitGroup
			create := func() {
				defer wg.Done()
				creator := newMViewTestKit(t, store)
				creator.MustExec("use test")
				err := creator.ExecToErr(sql)
				done <- result{err: err, notes: len(creator.Session().GetSessionVars().StmtCtx.GetWarnings())}
			}
			defer func() { unblock(); wg.Wait() }()
			wg.Add(1)
			go create()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for first create job")
			}
			wg.Add(1)
			go create()
			require.Eventually(t, func() bool {
				return fmt.Sprint(tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Rows()[0][0]) == "2"
			}, 10*time.Second, 10*time.Millisecond, "both creators must pass the existence precheck before either job creates the object")
			unblock()
			notes := 0
			for range 2 {
				select {
				case res := <-done:
					require.NoError(t, res.err)
					notes += res.notes
				case <-time.After(20 * time.Second):
					t.Fatal("timeout waiting for concurrent create")
				}
			}
			require.Equal(t, 1, notes)
			tk.MustQuery("select count(*) from information_schema.tables where table_schema='test' and table_name='" + target + "'").Check(testkit.Rows("1"))
			tk.MustQuery("select count(*) from mysql.tidb_mlog_purge_info").Check(testkit.Rows("1"))
			if !isLog {
				tk.MustQuery("select * from mv").Check(testkit.Rows("1 1"))
				tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("1"))
				tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("1"))
			}
		})
	}
}

func TestMaterializedViewMaskingPolicyCreateGuard(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table masking_src (g int not null, v int not null, f int not null, spare int, derived int as (v+1))")
	tk.MustExec("create materialized view log on masking_src (g, v, f, derived)")
	const simple = "create materialized view masking_mv (g, c) refresh fast as select g, count(*) from masking_src group by g"
	tk.MustExec(simple)
	tk.MustExec("drop materialized view masking_mv")
	tk.MustExec("create masking policy p_spare on masking_src(spare) as spare")
	tk.MustExec("create masking policy p_g on masking_src(g) as g disable")
	tk.MustExec("create masking policy p_v on masking_src(v) as v disable")
	tk.MustExec("create masking policy p_f on masking_src(f) as f disable")
	tk.MustExec(simple)
	tk.MustExec("create materialized view log on masking_mv (g, c)")

	for _, tc := range []struct {
		name, policy, columns, definition string
	}{
		{"group key", "p_g", "g, c", "select s.g, count(*) as c from test.masking_src as s group by s.g"},
		{"aggregate argument", "p_v", "g, cv, c", "select g, count(v) as cv, count(*) as c from masking_src group by g"},
		{"filter", "p_f", "g, c", "select g, count(*) as c from masking_src where f > 0 group by g"},
		{"generated column", "p_v", "g, c", "select derived, count(*) as c from masking_src group by derived"},
		{"nested source", "p_g", "g, c", "select g, count(*) as c from masking_mv group by g"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Legacy policy state is introduced only in this mock store.
			tk.MustExec("update mysql.tidb_masking_policy set status='ENABLED' where policy_name=?", tc.policy)
			t.Cleanup(func() {
				tk.MustExec("update mysql.tidb_masking_policy set status='DISABLED' where policy_name=?", tc.policy)
			})
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return")
			err := tk.ExecToErr("create materialized view masking_denied (" + tc.columns + ") refresh fast as " + tc.definition)
			require.ErrorContains(t, err, "enabled masking policy")
			tk.MustQuery("show tables like 'masking_denied'").Check(testkit.Rows())
		})
	}

	tk.MustExec("insert into masking_src (g, v, f) values (1, 2, 3)")
	for _, tc := range []struct {
		name       string
		state      model.SchemaState
		afterBuild bool
	}{
		{"retry at start", model.StateNone, false},
		{"retry before publish", model.StateWriteReorganization, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var checks, builds atomic.Int32
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckCreateMaterializedViewMaskingPolicies", func(state model.SchemaState, err *error) {
				if state == tc.state && (!tc.afterBuild || builds.Load() > 0) && checks.Add(1) == 1 && *err == nil {
					*err = kv.ErrTxnRetryable
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewBuildResultCommit", func(_ int64, _ uint64, err *error) {
				if *err == nil {
					builds.Add(1)
				}
			})
			require.NoError(t, tk.ExecToErr("create materialized view masking_retry (g, c) refresh fast as select g, count(*) from masking_src group by g"))
			require.GreaterOrEqual(t, checks.Load(), int32(2))
			require.EqualValues(t, 1, builds.Load())
			tk.MustQuery("select * from masking_retry").Check(testkit.Rows("1 1"))
			tk.MustExec("drop materialized view masking_retry")
		})
	}

	t.Run("before publish", func(t *testing.T) {
		injector := newMViewTestKit(t, store)
		injector.MustExec("use test")
		var injected atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewBuildResultCommit", func(_ int64, _ uint64, err *error) {
			if *err == nil && injected.CompareAndSwap(false, true) {
				_, *err = injector.Exec("update mysql.tidb_masking_policy set status='ENABLED' where policy_name='p_g'")
			}
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
			if job.Type == model.ActionCreateMaterializedView && job.SchemaState == model.StateWriteReorganization && !job.IsRollingback() {
				*err = dbterror.ErrInvalidDDLJob.GenWithStackByArgs("unexpected materialized view publication")
			}
		})
		err := tk.ExecToErr("create materialized view masking_publish (g, c) refresh fast as select g, count(*) from masking_src group by g")
		require.True(t, injected.Load())
		require.ErrorContains(t, err, "enabled masking policy")
		tk.MustQuery("show tables like 'masking_publish'").Check(testkit.Rows())
	})
}

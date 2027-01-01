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

package ddl

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	ddlmock "github.com/pingcap/tidb/pkg/ddl/mock"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

type jobMetaRowContext struct {
	*mock.Context
	rows        map[int64][]byte
	updateCount int
}

func (c *jobMetaRowContext) GetSQLExecutor() sqlexec.SQLExecutor {
	return c
}

func (c *jobMetaRowContext) ExecuteInternal(_ context.Context, query string, _ ...any) (sqlexec.RecordSet, error) {
	const (
		prefix = "update mysql.tidb_ddl_job set job_meta = 0x"
		mid    = " where job_id = "
	)
	if !strings.HasPrefix(query, prefix) {
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
	rest := strings.TrimPrefix(query, prefix)
	hexMeta, idStr, ok := strings.Cut(rest, mid)
	if !ok {
		return nil, fmt.Errorf("malformed update query: %s", query)
	}
	jobID, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		return nil, err
	}
	rawMeta, err := hex.DecodeString(hexMeta)
	if err != nil {
		return nil, err
	}
	if _, exists := c.rows[jobID]; !exists {
		return nil, fmt.Errorf("job row %d not found", jobID)
	}
	c.rows[jobID] = rawMeta
	c.updateCount++
	return nil, nil
}

func newTestDDLCtx(ctx context.Context, store kv.Storage, ownerMgr owner.Manager) *ddlCtx {
	d := &ddlCtx{
		ctx:          ctx,
		store:        store,
		ownerManager: ownerMgr,
	}
	d.jobCtx.jobCtxMap = make(map[int64]*ReorgContext)
	return d
}

func newSavepointTestWorker(
	ctx context.Context,
	t *testing.T,
	store kv.Storage,
	ownerMgr owner.Manager,
	sctx sessionctx.Context,
) (*worker, *mock.Context) {
	t.Helper()
	var baseCtx *mock.Context
	if sctx == nil {
		baseCtx = mock.NewContext()
		baseCtx.Store = store
		sctx = baseCtx
	}
	w := newWorker(ctx, generalWorker, nil, nil, newTestDDLCtx(ctx, store, ownerMgr))
	w.sess = sess.NewSession(sctx)
	t.Cleanup(w.sess.Rollback)
	return w, baseCtx
}

func TestStepSavepointSameTxnAndFallback(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	t.Run("same txn rollback on empty memdb savepoint handles same-length overwrite", func(t *testing.T) {
		w, sessCtx := newSavepointTestWorker(ctx, t, store, nil, nil)
		sessCtx.GetSessionVars().TxnCtx = &variable.TransactionContext{}

		job := &model.Job{ID: 101, Version: model.GetJobVerInUse(), Type: model.ActionModifyEngineAttribute}
		entryBytes, err := job.Encode(true)
		require.NoError(t, err)
		jobW := model.NewJobW(job, entryBytes)

		txn, err := w.prepareTxn(job)
		require.NoError(t, err)
		origStartTS := txn.StartTS()

		txnCtx := sessCtx.GetSessionVars().TxnCtx
		txnCtx.TableDeltaMap = map[int64]variable.TableDelta{
			1: {Delta: 2, Count: 5},
		}
		txnCtx.InsertTTLRowsCount = 3

		sp, err := captureStepSavepoint(w.sess, txn, jobW)
		require.NoError(t, err)
		jobCtx := &jobContext{ctx: ctx, logger: zap.NewNop(), metaMut: meta.NewMutator(txn)}

		// Stage and release a statement mutation (including a same-length overwrite) into
		// the outer MemDB, then confirm rolling back a subsequent statement cannot undo it
		// while stepSavepoint discards it in place on the same TSO.
		memBuf := txn.GetMemBuffer()
		h := memBuf.Staging()
		require.NoError(t, txn.Set(kv.Key("step-key"), []byte("val1")))
		require.NoError(t, txn.Set(kv.Key("step-key"), []byte("val2")))
		memBuf.Release(h)
		h2 := memBuf.Staging()
		require.NoError(t, txn.Set(kv.Key("stmt-only-key"), []byte("tmp")))
		memBuf.Cleanup(h2)
		_, err = txn.Get(ctx, kv.Key("stmt-only-key"))
		require.True(t, kv.ErrNotExist.Equal(err), "%v", err)
		val, err := txn.Get(ctx, kv.Key("step-key"))
		require.NoError(t, err)
		require.Equal(t, []byte("val2"), val.Value)
		txnCtx.TableDeltaMap[2] = variable.TableDelta{Delta: 9, Count: 11}
		txnCtx.InsertTTLRowsCount = 99

		curTxn, ok := sp.canRollbackInSameTxn()
		require.True(t, ok)
		require.Equal(t, origStartTS, curTxn.StartTS())

		require.NoError(t, sp.discardWrites(w, jobCtx, jobW))

		afterTxn, err := w.sess.Txn()
		require.NoError(t, err)
		require.Equal(t, origStartTS, afterTxn.StartTS())
		_, err = afterTxn.Get(ctx, kv.Key("step-key"))
		require.True(t, kv.ErrNotExist.Equal(err), "%v", err)

		require.Equal(t, map[int64]variable.TableDelta{1: {Delta: 2, Count: 5}}, sessCtx.GetSessionVars().TxnCtx.TableDeltaMap)
		require.Equal(t, 3, sessCtx.GetSessionVars().TxnCtx.InsertTTLRowsCount)
		require.NotNil(t, jobCtx.metaMut)
	})

	t.Run("dirty pre-step memdb falls back to reopen instead of in-place rollback", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		sysTblMgr := ddlmock.NewMockManager(ctrl)
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)

		job := &model.Job{ID: 1011, Version: model.GetJobVerInUse(), Type: model.ActionModifyEngineAttribute}
		entryBytes, err := job.Encode(true)
		require.NoError(t, err)
		jobW := model.NewJobW(job, entryBytes)

		// Commit baseline value first, then seed pre-step MemDB write before capture.
		require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, preTxn kv.Transaction) error {
			return preTxn.Set(kv.Key("base-key"), []byte("base-val"))
		}))

		txn, err := w.prepareTxn(job)
		require.NoError(t, err)
		origStartTS := txn.StartTS()
		require.NoError(t, txn.Set(kv.Key("base-key"), []byte("pre-valu")))

		sp, err := captureStepSavepoint(w.sess, txn, jobW)
		require.NoError(t, err)
		_, canSameTxn := sp.canRollbackInSameTxn()
		require.False(t, canSameTxn)

		// Same-length overwrite inside step would corrupt MemDB rollback if allowed.
		require.NoError(t, txn.Set(kv.Key("base-key"), []byte("new-valu")))
		w.sess.StmtCommit(ctx)

		sysTblMgr.EXPECT().
			GetJobBytesByIDWithSe(gomock.Any(), gomock.Any(), job.ID).
			Return(entryBytes, nil)

		jobCtx := &jobContext{ctx: ctx, logger: zap.NewNop(), sysTblMgr: sysTblMgr, metaMut: meta.NewMutator(txn)}
		require.NoError(t, sp.discardWrites(w, jobCtx, jobW))

		afterTxn, err := w.sess.Txn()
		require.NoError(t, err)
		require.NotEqual(t, origStartTS, afterTxn.StartTS())
		baseVal, err := afterTxn.Get(ctx, kv.Key("base-key"))
		require.NoError(t, err)
		require.Equal(t, []byte("base-val"), baseVal.Value)
	})

	t.Run("fallback reopens txn and guards durable job bytes", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		sysTblMgr := ddlmock.NewMockManager(ctrl)
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)

		job := &model.Job{ID: 102, Version: model.GetJobVerInUse(), Type: model.ActionModifyEngineAttribute}
		rawBytes, err := job.Encode(true)
		require.NoError(t, err)
		jobW := model.NewJobW(job, rawBytes)

		txn, err := w.prepareTxn(job)
		require.NoError(t, err)
		sp, err := captureStepSavepoint(w.sess, txn, jobW)
		require.NoError(t, err)
		jobCtx := &jobContext{
			ctx:       ctx,
			logger:    zap.NewNop(),
			sysTblMgr: sysTblMgr,
			metaMut:   meta.NewMutator(txn),
		}

		// Force fallback by replacing the session transaction with a new StartTS.
		w.sess.Rollback()
		stepTxn, err := w.prepareTxn(job)
		require.NoError(t, err)
		stepStartTS := stepTxn.StartTS()
		_, ok := sp.canRollbackInSameTxn()
		require.False(t, ok)

		sysTblMgr.EXPECT().GetJobBytesByIDWithSe(ctx, w.sess, job.ID).Return(rawBytes, nil)
		require.NoError(t, sp.discardWrites(w, jobCtx, jobW))
		reopenedTxn, err := w.sess.Txn()
		require.NoError(t, err)
		require.NotEqual(t, stepStartTS, reopenedTxn.StartTS())
		require.NotNil(t, jobCtx.metaMut)

		// Concurrent job metadata modification must fail closed before overwrite.
		sysTblMgr.EXPECT().GetJobBytesByIDWithSe(ctx, w.sess, job.ID).Return([]byte("concurrent-update"), nil)
		err = sp.discardWrites(w, jobCtx, jobW)
		require.ErrorContains(t, err, "job meta changed by others")
	})
}

func TestStepSavepointRestoreJobPreservesDiagnostics(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	sessCtx := mock.NewContext()
	sessCtx.Store = store
	se := sess.NewSession(sessCtx)
	require.NoError(t, se.Begin(context.Background()))
	t.Cleanup(se.Rollback)
	txn, err := se.Txn()
	require.NoError(t, err)

	entryJob := &model.Job{
		ID:                201,
		Version:           model.JobVersion2,
		Type:              model.ActionModifyEngineAttribute,
		State:             model.JobStateRunning,
		SchemaState:       model.StatePublic,
		LastSchemaVersion: 42,
		ReorgMeta:         &model.DDLReorgMeta{UseCloudStorage: false},
	}
	entryJob.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"IA"}`})
	_, err = entryJob.Encode(true)
	require.NoError(t, err)

	// Capture without pre-existing jobW.Bytes so captureStepSavepoint exercises
	// Encode(false) while keeping RawArgs intact.
	jobW := model.NewJobW(entryJob, nil)
	sp, err := captureStepSavepoint(se, txn, jobW)
	require.NoError(t, err)
	require.False(t, sp.hasDurableBytes)

	job := jobW.Job
	job.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"STANDARD"}`})
	jobCtx := &jobContext{jobArgs: &model.ModifyTableEngineAttributeArgs{EngineAttribute: "stale"}}
	job.State = model.JobStateCancelled
	job.AdminOperator = model.AdminCommandByEndUser
	job.SchemaState = model.StateDeleteOnly
	job.Error = nil
	job.ErrorCount = 3
	job.RealStartTS = 777
	job.LastSchemaVersion = 99
	job.ReorgMeta.UseCloudStorage = true

	restoredJob, err := sp.restoreJob(jobCtx, job, nil, false, func(restored, _ *model.Job) {
		restored.Warning = toTError(dbterror.ErrCancelledDDLJob)
	})
	require.NoError(t, err)
	require.NotSame(t, job, restoredJob)
	// Verify restoreJob leaves the post-step Job struct untouched for concurrent readers.
	require.Equal(t, model.StateDeleteOnly, job.SchemaState)
	require.Equal(t, int64(99), job.LastSchemaVersion)

	require.Equal(t, model.JobStateCancelled, restoredJob.State)
	require.Equal(t, model.AdminCommandByEndUser, restoredJob.AdminOperator)
	require.True(t, dbterror.ErrCancelledDDLJob.Equal(restoredJob.Error), "%v", restoredJob.Error)
	require.Equal(t, int64(3), restoredJob.ErrorCount)
	require.Equal(t, uint64(777), restoredJob.RealStartTS)
	require.Zero(t, restoredJob.LastSchemaVersion)
	require.True(t, restoredJob.ReorgMeta.UseCloudStorage)
	require.Equal(t, model.StatePublic, restoredJob.SchemaState)
	require.NotNil(t, restoredJob.Warning)
	require.Nil(t, jobCtx.jobArgs)

	restoredArgs, err := model.GetModifyTableEngineAttributeArgs(restoredJob)
	require.NoError(t, err)
	require.Equal(t, `{"storage_class":"IA"}`, restoredArgs.EngineAttribute)

	t.Run("failed partition publication can still be cancelled", func(t *testing.T) {
		entry := &model.Job{Type: model.ActionReorganizePartition, State: model.JobStateRunning, SchemaState: model.StateDeleteReorganization}
		post := entry.Clone()
		post.SchemaState = model.StatePublic
		post.Error, post.ErrorCount = toTError(errors.New("publish failed")), 1
		applyAbortedStepDiagnostics(entry, post, post.Error, false)
		require.Nil(t, entry.Error)
		require.EqualValues(t, 1, entry.ErrorCount)
	})

	t.Run("captures pre-step in-memory job mutations while preserving jobW.Bytes", func(t *testing.T) {
		orig := &model.Job{
			ID:      209,
			Version: model.JobVersion2,
			Type:    model.ActionModifyEngineAttribute,
			State:   model.JobStateRunning,
		}
		orig.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"STANDARD"}`})
		durableBytes, encErr := orig.Encode(true)
		require.NoError(t, encErr)

		// Simulate a beforeRunOneJobStep hook rewriting RawArgs without touching jobW.Bytes.
		jobW := model.NewJobW(orig, append([]byte(nil), durableBytes...))
		jobW.Job.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"IA"}`})
		_, encErr = jobW.Job.Encode(true)
		require.NoError(t, encErr)

		msp, capErr := captureStepSavepoint(se, txn, jobW)
		require.NoError(t, capErr)
		require.True(t, msp.hasDurableBytes)
		require.Equal(t, durableBytes, jobW.Bytes)

		post := jobW.Job.Clone()
		post.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"GLACIER"}`})
		got, resErr := msp.restoreJob(&jobContext{}, post, errors.New("retry"), false, nil)
		require.NoError(t, resErr)
		gotArgs, argsErr := model.GetModifyTableEngineAttributeArgs(got)
		require.NoError(t, argsErr)
		require.Equal(t, `{"storage_class":"IA"}`, gotArgs.EngineAttribute)
	})

	// Preserves runOneJobStep's entry Queueing -> Running transition on retry
	// (including single-step Done rollbacks), while leaving Queueing -> Queueing untouched.
	for _, tc := range []struct {
		name      string
		postState model.JobState
		wantState model.JobState
	}{
		{"queueing to running", model.JobStateRunning, model.JobStateRunning},
		{"queueing to done", model.JobStateDone, model.JobStateRunning},
		{"queueing stays queueing", model.JobStateQueueing, model.JobStateQueueing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queued := &model.Job{ID: 202, Version: model.JobVersion2, Type: model.ActionMultiSchemaChange, State: model.JobStateQueueing}
			queuedBytes, encErr := queued.Encode(true)
			require.NoError(t, encErr)
			qsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(queued, queuedBytes))
			require.NoError(t, capErr)

			post := queued.Clone()
			post.State = tc.postState
			got, resErr := qsp.restoreJob(&jobContext{}, post, nil, false, nil)
			require.NoError(t, resErr)
			require.Equal(t, tc.wantState, got.State)
		})
	}

	// Preserves terminal ReorgMeta.AnalyzeState transitions (such as Timeout
	// after startAnalyzeAndWait clears its timer), while leaving non-terminal
	// transitions reverted and already-terminal states intact.
	for _, tc := range []struct {
		name             string
		entryAnalyze     int8
		postAnalyze      int8
		wantAnalyzeState int8
	}{
		{"running to timeout", model.AnalyzeStateRunning, model.AnalyzeStateTimeout, model.AnalyzeStateTimeout},
		{"running to done", model.AnalyzeStateRunning, model.AnalyzeStateDone, model.AnalyzeStateDone},
		{"running to failed", model.AnalyzeStateRunning, model.AnalyzeStateFailed, model.AnalyzeStateFailed},
		{"none to skipped", model.AnalyzeStateNone, model.AnalyzeStateSkipped, model.AnalyzeStateSkipped},
		{"none to running reverts", model.AnalyzeStateNone, model.AnalyzeStateRunning, model.AnalyzeStateNone},
		{"terminal state not overwritten", model.AnalyzeStateTimeout, model.AnalyzeStateDone, model.AnalyzeStateTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			analyzeJob := &model.Job{
				ID:        203,
				Version:   model.JobVersion2,
				Type:      model.ActionMultiSchemaChange,
				State:     model.JobStateRunning,
				ReorgMeta: &model.DDLReorgMeta{AnalyzeState: tc.entryAnalyze},
			}
			analyzeBytes, encErr := analyzeJob.Encode(true)
			require.NoError(t, encErr)
			asp, capErr := captureStepSavepoint(se, txn, model.NewJobW(analyzeJob, analyzeBytes))
			require.NoError(t, capErr)

			post := analyzeJob.Clone()
			post.ReorgMeta.AnalyzeState = tc.postAnalyze
			got, resErr := asp.restoreJob(&jobContext{}, post, nil, false, nil)
			require.NoError(t, resErr)
			require.Equal(t, tc.wantAnalyzeState, got.ReorgMeta.AnalyzeState)
		})
	}

	t.Run("modify schema read only retains StatePendingReadOnly on error and panic", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			jobType   model.ActionType
			postState model.JobState
			panicked  bool
			want      model.SchemaState
		}{
			{"read only retryable error", model.ActionModifySchemaReadOnly, model.JobStateRunning, false, model.StatePendingReadOnly},
			{"read only panic cancelling", model.ActionModifySchemaReadOnly, model.JobStateCancelling, true, model.StatePendingReadOnly},
			{"read only cancelled reverts", model.ActionModifySchemaReadOnly, model.JobStateCancelled, false, model.StateNone},
			{"other action reverts", model.ActionCreateTable, model.JobStateRunning, false, model.StateNone},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := &model.Job{
					ID:          204,
					Version:     model.JobVersion2,
					Type:        tc.jobType,
					State:       model.JobStateRunning,
					SchemaState: model.StateNone,
				}
				raw, encErr := base.Encode(true)
				require.NoError(t, encErr)
				bsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(base, raw))
				require.NoError(t, capErr)

				post := base.Clone()
				post.State = tc.postState
				post.SchemaState = model.StatePendingReadOnly
				got, resErr := bsp.restoreJob(&jobContext{}, post, errors.New("boom"), tc.panicked, nil)
				require.NoError(t, resErr)
				require.Equal(t, tc.want, got.SchemaState)
			})
		}
	})

	t.Run("snapshotVer zeroing survives only non-panicked ErrDDLReorgElementNotExist", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			runErr   error
			panicked bool
			wantVer  uint64
		}{
			{"reorg element not exist keeps zero", meta.ErrDDLReorgElementNotExist, false, 0},
			{"other error reverts snapshotVer", errors.New("update version failed"), false, 12345},
			{"panic reverts snapshotVer", meta.ErrDDLReorgElementNotExist, true, 12345},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := &model.Job{
					ID:          205,
					Version:     model.JobVersion2,
					Type:        model.ActionAddIndex,
					State:       model.JobStateRunning,
					SnapshotVer: 12345,
				}
				raw, encErr := base.Encode(true)
				require.NoError(t, encErr)
				bsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(base, raw))
				require.NoError(t, capErr)

				post := base.Clone()
				post.SnapshotVer = 0
				got, resErr := bsp.restoreJob(&jobContext{}, post, tc.runErr, tc.panicked, nil)
				require.NoError(t, resErr)
				require.Equal(t, tc.wantVer, got.SnapshotVer)
			})
		}
	})

	t.Run("non-panicked rollback transition survives while mid-rollback done reverts", func(t *testing.T) {
		running := &model.Job{ID: 206, Version: model.JobVersion2, Type: model.ActionModifyColumn, State: model.JobStateRunning}
		raw, encErr := running.Encode(true)
		require.NoError(t, encErr)
		rsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(running, raw))
		require.NoError(t, capErr)

		postRB := running.Clone()
		postRB.State = model.JobStateRollingback
		got, resErr := rsp.restoreJob(&jobContext{}, postRB, errors.New("fail"), false, nil)
		require.NoError(t, resErr)
		require.Equal(t, model.JobStateRollingback, got.State)

		gotPanicked, resErr := rsp.restoreJob(&jobContext{}, postRB, nil, true, nil)
		require.NoError(t, resErr)
		require.Equal(t, model.JobStateRunning, gotPanicked.State)

		rollingback := &model.Job{ID: 207, Version: model.JobVersion2, Type: model.ActionAddCheckConstraint, State: model.JobStateRollingback}
		rbRaw, encErr := rollingback.Encode(true)
		require.NoError(t, encErr)
		rbsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(rollingback, rbRaw))
		require.NoError(t, capErr)

		postDone := rollingback.Clone()
		postDone.State = model.JobStateRollbackDone
		gotMidRB, resErr := rbsp.restoreJob(&jobContext{}, postDone, errors.New("update version failed"), false, nil)
		require.NoError(t, resErr)
		require.Equal(t, model.JobStateRollingback, gotMidRB.State)
	})

	t.Run("reorg warnings and standalone rowCount survive retryable error only", func(t *testing.T) {
		warn := toTError(dbterror.ErrCancelledDDLJob)
		for _, tc := range []struct {
			name      string
			postState model.JobState
			panicked  bool
			wantKept  bool
		}{
			{"retryable running error", model.JobStateRunning, false, true},
			{"panicked step", model.JobStateRunning, true, false},
			{"rollingback step", model.JobStateRollingback, false, false},
			{"cancelling step", model.JobStateCancelling, false, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := &model.Job{
					ID:        208,
					Version:   model.JobVersion2,
					Type:      model.ActionAddIndex,
					State:     model.JobStateRunning,
					RowCount:  3,
					ReorgMeta: &model.DDLReorgMeta{},
				}
				raw, encErr := base.Encode(true)
				require.NoError(t, encErr)
				bsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(base, raw))
				require.NoError(t, capErr)

				post := base.Clone()
				post.State = tc.postState
				post.SetRowCount(10)
				post.ReorgMeta.Warnings = map[errors.ErrorID]*terror.Error{"w1": warn}
				post.ReorgMeta.WarningsCount = map[errors.ErrorID]int64{"w1": 2}
				got, resErr := bsp.restoreJob(&jobContext{}, post, errors.New("retry"), tc.panicked, nil)
				require.NoError(t, resErr)
				if tc.wantKept {
					require.Equal(t, int64(10), got.GetRowCount())
					require.Equal(t, map[errors.ErrorID]*terror.Error{"w1": warn}, got.ReorgMeta.Warnings)
					require.Equal(t, map[errors.ErrorID]int64{"w1": 2}, got.ReorgMeta.WarningsCount)
				} else {
					require.Equal(t, int64(3), got.GetRowCount())
					require.Empty(t, got.ReorgMeta.Warnings)
					require.Empty(t, got.ReorgMeta.WarningsCount)
				}
			})
		}

		t.Run("nil entry ReorgMeta preserves non-empty warnings without mutating empty attempts", func(t *testing.T) {
			base := &model.Job{
				ID:      210,
				Version: model.JobVersion2,
				Type:    model.ActionAddIndex,
				State:   model.JobStateRunning,
			}
			raw, encErr := base.Encode(true)
			require.NoError(t, encErr)
			bsp, capErr := captureStepSavepoint(se, txn, model.NewJobW(base, raw))
			require.NoError(t, capErr)

			emptyPost := base.Clone()
			emptyPost.ReorgMeta = &model.DDLReorgMeta{}
			gotEmpty, resErr := bsp.restoreJob(&jobContext{}, emptyPost, errors.New("retry"), false, nil)
			require.NoError(t, resErr)
			require.Nil(t, gotEmpty.ReorgMeta)

			warnPost := base.Clone()
			warnPost.ReorgMeta = &model.DDLReorgMeta{
				Warnings:      map[errors.ErrorID]*terror.Error{"w1": warn},
				WarningsCount: map[errors.ErrorID]int64{"w1": 2},
			}
			gotWarn, resErr := bsp.restoreJob(&jobContext{}, warnPost, errors.New("retry"), false, nil)
			require.NoError(t, resErr)
			require.NotNil(t, gotWarn.ReorgMeta)
			require.Equal(t, map[errors.ErrorID]*terror.Error{"w1": warn}, gotWarn.ReorgMeta.Warnings)
			require.Equal(t, map[errors.ErrorID]int64{"w1": 2}, gotWarn.ReorgMeta.WarningsCount)

			cloudWarnPost := base.Clone()
			cloudWarnPost.ReorgMeta = &model.DDLReorgMeta{
				UseCloudStorage: true,
				Warnings:        map[errors.ErrorID]*terror.Error{"w2": warn},
				WarningsCount:   map[errors.ErrorID]int64{"w2": 1},
			}
			gotCloudWarn, resErr := bsp.restoreJob(&jobContext{}, cloudWarnPost, errors.New("retry"), false, nil)
			require.NoError(t, resErr)
			require.NotNil(t, gotCloudWarn.ReorgMeta)
			require.True(t, gotCloudWarn.ReorgMeta.UseCloudStorage)
			require.Equal(t, map[errors.ErrorID]*terror.Error{"w2": warn}, gotCloudWarn.ReorgMeta.Warnings)
			require.Equal(t, map[errors.ErrorID]int64{"w2": 1}, gotCloudWarn.ReorgMeta.WarningsCount)
		})
	})
}

func TestResolveStepOutcomeContracts(t *testing.T) {
	t.Run("panic overrides explicit stepOutcome and finalizes when cancelled", func(t *testing.T) {
		job := &model.Job{Type: model.ActionCreateTable, State: model.JobStateCancelling}
		jobCtx := &jobContext{}
		keepRollbackTransition(jobCtx, 15)
		res := runStepResult{ver: 15, updateRawArgs: true, panicked: true, outcome: jobCtx.stepOutcome}
		outcome := resolveStepOutcome(job, res)
		require.True(t, outcome.discardWrites)
		require.True(t, outcome.restoreEntryJob)
		require.True(t, outcome.panicked)
		require.Equal(t, stepFinishUpdateJob, outcome.finish)
		require.Zero(t, outcome.schemaVer)
		require.False(t, outcome.updateRawArgs)

		job.State = model.JobStateCancelled
		outcome = resolveStepOutcome(job, res)
		require.Equal(t, stepFinishFinalizeJob, outcome.finish)
	})

	t.Run("keepRollbackTransition keeps schemaVer and args on errored rollback conversion", func(t *testing.T) {
		job := &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateRollingback}
		jobCtx := &jobContext{}
		keepRollbackTransition(jobCtx, 27)
		outcome := resolveStepOutcome(job, runStepResult{
			ver:           27,
			updateRawArgs: true,
			err:           errors.New("invalid use of null"),
			outcome:       jobCtx.stepOutcome,
		})
		require.False(t, outcome.discardWrites)
		require.False(t, outcome.restoreEntryJob)
		require.Equal(t, stepFinishUpdateJob, outcome.finish)
		require.Equal(t, int64(27), outcome.schemaVer)
		require.True(t, outcome.updateRawArgs)
		require.NoError(t, outcome.err)
	})

	t.Run("second add-index rollback conversion preserves the first transition", func(t *testing.T) {
		job := &model.Job{
			Type:        model.ActionAddIndex,
			State:       model.JobStateRollingback,
			SchemaState: model.StateDeleteOnly,
		}
		before := job.Clone()
		jobCtx := &jobContext{}
		keepRollbackTransition(jobCtx, 27)
		firstOutcome := jobCtx.stepOutcome
		triggerErr := errors.New("ingest failure")

		ver, err := convertAddIdxJob2RollbackJob(jobCtx, job, nil, nil, triggerErr)
		require.ErrorIs(t, err, triggerErr)
		require.Equal(t, int64(27), ver)
		require.Same(t, firstOutcome, jobCtx.stepOutcome)
		require.Equal(t, before, job)
	})

	t.Run("explicit stepOutcome upgrades cancelled discard to finalize", func(t *testing.T) {
		job := &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateCancelled}
		outcome := resolveStepOutcome(job, runStepResult{
			outcome: discardStepOutcome(errors.New("boom"), nil),
		})
		require.Equal(t, stepFinishFinalizeJob, outcome.finish)
	})

	t.Run("explicit stepOutcome preserves pausing-to-paused transition with ErrPausedDDLJob", func(t *testing.T) {
		job := &model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStatePaused}
		outcome := resolveStepOutcome(job, runStepResult{
			err: dbterror.ErrPausedDDLJob,
			outcome: &stepOutcome{
				discardWrites: true,
				finish:        stepFinishUpdateJob,
				err:           dbterror.ErrPausedDDLJob,
			},
		})
		require.True(t, outcome.discardWrites)
		require.False(t, outcome.restoreEntryJob)
		require.Equal(t, stepFinishUpdateJob, outcome.finish)
		require.True(t, dbterror.ErrPausedDDLJob.Equal(outcome.err))
	})

	t.Run("all actions default by result", func(t *testing.T) {
		jobs := []*model.Job{
			{Type: model.ActionCreateTable},
			{Type: model.ActionAddIndex},
			{Type: model.ActionModifyColumn},
			{Type: model.ActionModifySchemaReadOnly},
			{Type: model.ActionModifyEngineAttribute},
			{Type: model.ActionMultiSchemaChange},
		}
		for _, job := range jobs {
			job.State = model.JobStateRunning
			out := resolveStepOutcome(job, runStepResult{ver: 8, updateRawArgs: true})
			require.False(t, out.discardWrites)
			require.False(t, out.restoreEntryJob)
			require.Equal(t, stepFinishUpdateJob, out.finish)
			require.Equal(t, int64(8), out.schemaVer)
			require.True(t, out.updateRawArgs)

			out = resolveStepOutcome(job, runStepResult{ver: 8, err: errors.New("fail")})
			require.True(t, out.discardWrites)
			require.True(t, out.restoreEntryJob)
			require.Equal(t, stepFinishUpdateJob, out.finish)
			require.Zero(t, out.schemaVer)

			job.State = model.JobStateCancelled
			out = resolveStepOutcome(job, runStepResult{})
			require.True(t, out.discardWrites)
			require.True(t, out.restoreEntryJob)
			require.Equal(t, stepFinishFinalizeJob, out.finish)
		}
	})
}

func TestApplyStepOutcomeGuards(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	t.Run("lost owner aborts before apply", func(t *testing.T) {
		ctx := context.Background()
		ownerMgr := owner.NewMockManager(ctx, "not-owner", store, ddlutil.DDLOwnerKey)
		w, sessCtx := newSavepointTestWorker(ctx, t, store, ownerMgr, nil)
		require.NoError(t, w.sess.Begin(ctx))
		txn, err := w.sess.Txn()
		require.NoError(t, err)
		require.NoError(t, txn.Set(kv.Key("k"), []byte("v")))

		_, err = w.applyStepOutcome(&jobContext{ctx: ctx}, model.NewJobW(&model.Job{ID: 1}, nil), nil, stepOutcome{
			finish: stepFinishUpdateJob,
		})
		require.True(t, dbterror.ErrNotOwner.Equal(err), "%v", err)
		curTxn, err := sessCtx.Txn(false)
		require.NoError(t, err)
		require.False(t, curTxn != nil && curTxn.Valid())
	})

	t.Run("canceled workCtx aborts before apply", func(t *testing.T) {
		baseCtx := context.Background()
		ownerID := "active-owner"
		ownerMgr := owner.NewMockManager(baseCtx, ownerID, store, ddlutil.DDLOwnerKey)
		owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).SetOwner(ownerID)
		t.Cleanup(func() {
			owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).UnsetOwner(ownerID)
		})

		workCtx, cancel := context.WithCancel(baseCtx)
		cancel()
		w, _ := newSavepointTestWorker(workCtx, t, store, ownerMgr, nil)
		require.NoError(t, w.sess.Begin(baseCtx))

		_, err = w.applyStepOutcome(&jobContext{ctx: baseCtx}, model.NewJobW(&model.Job{ID: 2}, nil), nil, stepOutcome{
			finish: stepFinishUpdateJob,
		})
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("drop precheck preserves warnings and discards validation failures", func(t *testing.T) {
		ctx := context.Background()
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)
		require.NoError(t, w.sess.Begin(ctx))
		txn, err := w.sess.Txn()
		require.NoError(t, err)
		m := meta.NewMutator(txn)
		require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 1, Name: ast.NewCIStr("test")}))
		require.NoError(t, m.CreateTableOrView(1, &model.TableInfo{ID: 2, Name: ast.NewCIStr("t"), State: model.StatePublic}))
		for _, ifExists := range []bool{true, false} {
			sub := &model.SubJob{Type: model.ActionDropColumn, Revertible: true, JobArgs: &model.TableColumnArgs{Col: &model.ColumnInfo{Name: ast.NewCIStr("missing")}, IgnoreExistenceErr: ifExists}}
			job := &model.Job{ID: 3, SchemaID: 1, TableID: 2, Version: model.GetJobVerInUse(), Type: model.ActionMultiSchemaChange, State: model.JobStateRunning,
				MultiSchemaInfo: &model.MultiSchemaInfo{Revertible: true, SubJobs: []*model.SubJob{sub}}}
			sub.FillArgs(job.Version)
			encoded, err := job.Encode(true)
			require.NoError(t, err)
			restored := new(model.Job)
			require.NoError(t, restored.Decode(encoded))
			jobCtx := &jobContext{ctx: ctx, logger: zap.NewNop(), metaMut: m}
			ver, err := onMultiSchemaChange(w, jobCtx, restored)
			require.Zero(t, ver)
			require.NotNil(t, jobCtx.stepOutcome)
			got := restored.MultiSchemaInfo.SubJobs[0]
			require.Equal(t, sub.RawArgs, got.RawArgs)
			if ifExists {
				require.NoError(t, err)
				require.True(t, restored.IsRunning())
				require.Nil(t, restored.Error)
				require.Equal(t, model.JobStateDone, got.State)
				require.True(t, dbterror.ErrCantDropFieldOrKey.Equal(got.Warning))
				require.False(t, jobCtx.stepOutcome.discardWrites)
			} else {
				require.True(t, dbterror.ErrCantDropFieldOrKey.Equal(err))
				require.True(t, restored.IsRollingback())
				require.True(t, dbterror.ErrCantDropFieldOrKey.Equal(restored.Error))
				require.True(t, jobCtx.stepOutcome.discardWrites)
			}
		}
	})

	t.Run("revertible cancelled sub-job with error discards writes", func(t *testing.T) {
		ctx := context.Background()
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)
		require.NoError(t, w.sess.Begin(ctx))
		txn, err := w.sess.Txn()
		require.NoError(t, err)

		job := &model.Job{
			ID:      3,
			Version: model.JobVersion2,
			Type:    model.ActionMultiSchemaChange,
			State:   model.JobStateRunning,
			MultiSchemaInfo: &model.MultiSchemaInfo{
				Revertible: true,
				SubJobs: []*model.SubJob{
					{Type: model.ActionNone, State: model.JobStateNone, Revertible: true},
				},
			},
		}
		jobCtx := &jobContext{ctx: ctx, logger: zap.NewNop(), metaMut: meta.NewMutator(txn)}

		ver, err := onMultiSchemaChange(w, jobCtx, job)
		require.Zero(t, ver)
		require.True(t, dbterror.ErrInvalidDDLJob.Equal(err), "%v", err)
		require.NotNil(t, jobCtx.stepOutcome)
		require.True(t, jobCtx.stepOutcome.discardWrites)
		require.True(t, jobCtx.stepOutcome.restoreEntryJob)
		require.Equal(t, model.JobStateRollingback, job.State)
	})

	t.Run("runOneJobStep captures stepOutcome into runStepResult and restores outer state", func(t *testing.T) {
		ctx := context.Background()
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)
		require.NoError(t, w.sess.Begin(ctx))
		txn, err := w.sess.Txn()
		require.NoError(t, err)

		outerOutcome := keepStepOutcome(99, false, nil)
		jobCtx := &jobContext{
			ctx:         ctx,
			logger:      zap.NewNop(),
			metaMut:     meta.NewMutator(txn),
			stepOutcome: outerOutcome,
		}

		pausedJob := &model.Job{ID: 4, Type: model.ActionCreateTable, State: model.JobStatePausing}
		res := w.runOneJobStep(jobCtx, pausedJob)
		require.True(t, dbterror.ErrPausedDDLJob.Equal(res.err), "%v", res.err)
		require.NotNil(t, res.outcome)
		require.True(t, res.outcome.discardWrites)
		require.Equal(t, stepFinishUpdateJob, res.outcome.finish)
		require.True(t, dbterror.ErrPausedDDLJob.Equal(res.outcome.err))
		require.Same(t, outerOutcome, jobCtx.stepOutcome)

		invalidJob := &model.Job{ID: 5, Type: model.ActionNone, State: model.JobStateRunning}
		res = w.runOneJobStep(jobCtx, invalidJob)
		require.NoError(t, res.err)
		require.Equal(t, model.JobStateCancelled, invalidJob.State)
		require.True(t, dbterror.ErrInvalidDDLJob.Equal(invalidJob.Error), "%v", invalidJob.Error)
		require.Nil(t, res.outcome)
		require.Same(t, outerOutcome, jobCtx.stepOutcome)
	})

	t.Run("discardRevertibleSubJobFailure uses committed sub-job state on restore", func(t *testing.T) {
		ctx := context.Background()
		w, _ := newSavepointTestWorker(ctx, t, store, nil, nil)
		require.NoError(t, w.sess.Begin(ctx))
		txn, err := w.sess.Txn()
		require.NoError(t, err)

		for _, tc := range []struct {
			name   string
			sub    model.SubJob
			failed model.JobState
			want   model.JobState
		}{
			{
				name:   "foreign key in write only",
				sub:    model.SubJob{Type: model.ActionAddForeignKey, State: model.JobStateRunning, SchemaState: model.StateWriteOnly, Revertible: true},
				failed: model.JobStateRollingback,
				want:   model.JobStateCancelling,
			},
			{
				name:   "rolling back modify column",
				sub:    model.SubJob{Type: model.ActionModifyColumn, State: model.JobStateRunning, SchemaState: model.StateNone},
				failed: model.JobStateRollingback,
				want:   model.JobStateCancelling,
			},
			{
				// Even at StateNone, rollingbackModifyColumn may need to clear
				// PreventNullInsertFlag or ChangingFieldType from a prior step.
				name:   "cancelled modify column",
				sub:    model.SubJob{Type: model.ActionModifyColumn, State: model.JobStateRunning, SchemaState: model.StateNone},
				failed: model.JobStateCancelled,
				want:   model.JobStateCancelling,
			},
			{
				name:   "never started modify column",
				sub:    model.SubJob{Type: model.ActionModifyColumn, State: model.JobStateNone, SchemaState: model.StateNone},
				failed: model.JobStateCancelled,
				want:   model.JobStateCancelled,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				entryJob := &model.Job{
					ID:      31,
					Version: model.JobVersion2,
					Type:    model.ActionMultiSchemaChange,
					State:   model.JobStateRunning,
					MultiSchemaInfo: &model.MultiSchemaInfo{
						Revertible: true,
						SubJobs: []*model.SubJob{
							{Type: model.ActionAddIndex, State: model.JobStateRunning, SchemaState: model.StateWriteReorganization, Revertible: false},
							&tc.sub,
							{Type: model.ActionAddColumn, State: model.JobStateQueueing, SchemaState: model.StateNone, Revertible: true},
						},
					},
				}
				entryBytes, err := entryJob.Encode(true)
				require.NoError(t, err)
				sp, err := captureStepSavepoint(w.sess, txn, model.NewJobW(entryJob, entryBytes))
				require.NoError(t, err)

				sub1 := entryJob.MultiSchemaInfo.SubJobs[1]
				sub1.State = tc.failed
				stepErr := errors.New("mock sub-job failure")
				proxyJob := sub1.ToProxyJob(entryJob, 1)
				proxyJob.Error = toTError(stepErr)
				jobCtx := &jobContext{ctx: ctx, logger: zap.NewNop(), metaMut: meta.NewMutator(txn)}

				ver, err := discardRevertibleSubJobFailure(jobCtx, entryJob, 1, 0, sub1, &proxyJob, runStepResult{err: stepErr})
				require.Zero(t, ver)
				require.Error(t, err)
				require.NotNil(t, jobCtx.stepOutcome)
				require.True(t, jobCtx.stepOutcome.discardWrites)
				require.True(t, jobCtx.stepOutcome.restoreEntryJob)

				restored, err := sp.restoreJob(jobCtx, entryJob, jobCtx.stepOutcome.err, jobCtx.stepOutcome.panicked, jobCtx.stepOutcome.applyJobDelta)
				require.NoError(t, err)
				require.Equal(t, model.JobStateRollingback, restored.State)
				require.Equal(t, model.JobStateCancelling, restored.MultiSchemaInfo.SubJobs[0].State)
				require.Equal(t, tc.want, restored.MultiSchemaInfo.SubJobs[1].State)
				require.Equal(t, model.JobStateCancelled, restored.MultiSchemaInfo.SubJobs[2].State)
			})
		}
	})

	t.Run("restored baseline preserves RawArgs in persisted row even if outcome updateRawArgs is true", func(t *testing.T) {
		ctx := context.Background()
		ownerID := "rawargs-owner"
		ownerMgr := owner.NewMockManager(ctx, ownerID, store, ddlutil.DDLOwnerKey)
		owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).SetOwner(ownerID)
		t.Cleanup(func() {
			owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).UnsetOwner(ownerID)
		})

		entryJob := &model.Job{
			ID:      4,
			Version: model.JobVersion2,
			Type:    model.ActionModifyEngineAttribute,
			State:   model.JobStateRunning,
		}
		entryJob.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"IA"}`})
		entryBytes, err := entryJob.Encode(true)
		require.NoError(t, err)
		origRawArgs := append([]byte(nil), entryJob.RawArgs...)

		baseCtx := mock.NewContext()
		baseCtx.Store = store
		rowCtx := &jobMetaRowContext{
			Context: baseCtx,
			rows:    map[int64][]byte{entryJob.ID: append([]byte(nil), entryBytes...)},
		}
		w, _ := newSavepointTestWorker(ctx, t, store, ownerMgr, rowCtx)

		txn, err := w.prepareTxn(entryJob)
		require.NoError(t, err)
		jobW := model.NewJobW(entryJob, entryBytes)
		sp, err := captureStepSavepoint(w.sess, txn, jobW)
		require.NoError(t, err)

		// Mutate post-step job args as if the step overwrote them before failing.
		jobW.Job.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"STANDARD"}`})
		jobCtx := &jobContext{
			ctx:                  ctx,
			logger:               zap.NewNop(),
			metaMut:              meta.NewMutator(txn),
			schemaVersionManager: &schemaVersionManager{},
			unSyncedJobTracker:   &unSyncedJobTracker{unSyncedJobs: map[int64]struct{}{}},
		}

		ver, err := w.applyStepOutcome(jobCtx, jobW, sp, stepOutcome{
			discardWrites:   true,
			restoreEntryJob: true,
			finish:          stepFinishUpdateJob,
			updateRawArgs:   true,
		})
		require.NoError(t, err)
		require.Zero(t, ver)
		require.Equal(t, 1, rowCtx.updateCount)

		var persisted model.Job
		require.NoError(t, persisted.Decode(rowCtx.rows[entryJob.ID]))
		require.Equal(t, string(origRawArgs), string(persisted.RawArgs))
		restoredArgs, err := model.GetModifyTableEngineAttributeArgs(&persisted)
		require.NoError(t, err)
		require.Equal(t, `{"storage_class":"IA"}`, restoredArgs.EngineAttribute)
	})
}

func TestCountForPanicEntryStatePolicy(t *testing.T) {
	origLimit := vardef.GetDDLErrorCountLimit()
	vardef.SetDDLErrorCountLimit(3)
	t.Cleanup(func() { vardef.SetDDLErrorCountLimit(origLimit) })

	ctx := context.Background()
	resPool := pools.NewResourcePool(func() (pools.Resource, error) {
		return nil, errors.New("test session pool unavailable")
	}, 1, 1, 0)
	pool := sess.NewSessionPool(resPool)
	pool.Close()
	unitWorker := &worker{sessPool: pool}
	unitJobCtx := &jobContext{ctx: ctx, logger: zap.NewNop()}

	t.Run("panic after in-memory transition to Rollingback restores entry RawArgs and persists Cancelling", func(t *testing.T) {
		origWait := GetWaitTimeWhenErrorOccurred()
		SetWaitTimeWhenErrorOccurred(time.Millisecond)
		t.Cleanup(func() { SetWaitTimeWhenErrorOccurred(origWait) })

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		ownerID := "panic-savepoint-owner"
		ownerMgr := owner.NewMockManager(ctx, ownerID, store, ddlutil.DDLOwnerKey)
		owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).SetOwner(ownerID)
		t.Cleanup(func() {
			owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).UnsetOwner(ownerID)
		})

		for idx, entryState := range []model.JobState{model.JobStateRunning, model.JobStateCancelling} {
			entryJob := &model.Job{
				ID:          int64(301 + idx),
				Version:     model.JobVersion2,
				Type:        model.ActionModifyEngineAttribute,
				State:       entryState,
				SchemaState: model.StateWriteOnly,
			}
			entryJob.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"IA"}`})
			entryBytes, err := entryJob.Encode(true)
			require.NoError(t, err)
			origRawArgs := append([]byte(nil), entryJob.RawArgs...)

			baseCtx := mock.NewContext()
			baseCtx.Store = store
			rowCtx := &jobMetaRowContext{
				Context: baseCtx,
				rows:    map[int64][]byte{entryJob.ID: append([]byte(nil), entryBytes...)},
			}
			w, _ := newSavepointTestWorker(ctx, t, store, ownerMgr, rowCtx)
			w.sessPool = pool

			txn, err := w.prepareTxn(entryJob)
			require.NoError(t, err)
			jobW := model.NewJobW(entryJob, entryBytes)
			sp, err := captureStepSavepoint(w.sess, txn, jobW)
			require.NoError(t, err)

			// Simulate convertJob2RollbackJob mutating State, SchemaState, and RawArgs in memory before panicking.
			jobW.Job.State = model.JobStateRollingback
			jobW.Job.SchemaState = model.StateDeleteOnly
			jobW.Job.FillArgs(&model.ModifyTableEngineAttributeArgs{EngineAttribute: `{"storage_class":"STANDARD"}`})

			jobCtx := &jobContext{
				ctx:                  ctx,
				logger:               zap.NewNop(),
				metaMut:              meta.NewMutator(txn),
				schemaVersionManager: &schemaVersionManager{},
				unSyncedJobTracker:   &unSyncedJobTracker{unSyncedJobs: map[int64]struct{}{}},
			}
			w.countForPanic(jobCtx, jobW.Job, entryState)
			require.Equal(t, model.JobStateCancelling, jobW.Job.State)
			require.Equal(t, int64(1), jobW.Job.ErrorCount)

			outcome := resolveStepOutcome(jobW.Job, runStepResult{panicked: true})
			ver, err := w.applyStepOutcome(jobCtx, jobW, sp, outcome)
			require.NoError(t, err)
			require.Zero(t, ver)
			require.Equal(t, 1, rowCtx.updateCount)

			var persisted model.Job
			require.NoError(t, persisted.Decode(rowCtx.rows[entryJob.ID]))
			require.Equal(t, model.JobStateCancelling, persisted.State)
			require.Equal(t, model.StateWriteOnly, persisted.SchemaState)
			require.Equal(t, int64(1), persisted.ErrorCount)
			require.Equal(t, string(origRawArgs), string(persisted.RawArgs))
			restoredArgs, err := model.GetModifyTableEngineAttributeArgs(&persisted)
			require.NoError(t, err)
			require.Equal(t, `{"storage_class":"IA"}`, restoredArgs.EngineAttribute)
		}
	})

	t.Run("applyStepOutcome paces retry when restoreJob fails after panic", func(t *testing.T) {
		origWait := GetWaitTimeWhenErrorOccurred()
		const retryWait = 40 * time.Millisecond
		SetWaitTimeWhenErrorOccurred(retryWait)
		t.Cleanup(func() { SetWaitTimeWhenErrorOccurred(origWait) })

		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		ownerID := "panic-restore-err-owner"
		ownerMgr := owner.NewMockManager(ctx, ownerID, store, ddlutil.DDLOwnerKey)
		owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).SetOwner(ownerID)
		t.Cleanup(func() {
			owner.MockGlobalStateEntry.OwnerKey(store.UUID(), ddlutil.DDLOwnerKey).UnsetOwner(ownerID)
		})

		w, _ := newSavepointTestWorker(ctx, t, store, ownerMgr, nil)
		job := &model.Job{ID: 305, Version: model.JobVersion2, Type: model.ActionAddIndex, State: model.JobStateRollingback}
		txn, err := w.prepareTxn(job)
		require.NoError(t, err)
		sp := &stepSavepoint{entryJobBytes: []byte("{invalid-json")}
		jobCtx := &jobContext{
			ctx:                  ctx,
			logger:               zap.NewNop(),
			metaMut:              meta.NewMutator(txn),
			schemaVersionManager: &schemaVersionManager{},
		}

		start := time.Now()
		_, err = w.applyStepOutcome(jobCtx, model.NewJobW(job, nil), sp, stepOutcome{
			restoreEntryJob: true,
			panicked:        true,
			finish:          stepFinishUpdateJob,
		})
		require.Error(t, err)
		require.GreaterOrEqual(t, time.Since(start), retryWait)
	})

	t.Run("already-persisted Rollingback job stays Rollingback until error limit", func(t *testing.T) {
		job := &model.Job{
			ID:          302,
			Version:     model.JobVersion2,
			Type:        model.ActionAddIndex,
			State:       model.JobStateRollingback,
			SchemaState: model.StateDeleteOnly,
			ErrorCount:  1,
		}
		unitWorker.countForPanic(unitJobCtx, job, model.JobStateRollingback)
		require.Equal(t, model.JobStateRollingback, job.State)
		require.Equal(t, int64(2), job.ErrorCount)

		unitWorker.countForPanic(unitJobCtx, job, model.JobStateRollingback)
		require.Equal(t, model.JobStateRollingback, job.State)
		require.Equal(t, int64(3), job.ErrorCount)

		unitWorker.countForPanic(unitJobCtx, job, model.JobStateRollingback)
		require.Equal(t, model.JobStateCancelled, job.State)
		require.Equal(t, int64(4), job.ErrorCount)
		require.NotNil(t, job.Error)
		require.ErrorContains(t, job.Error, "panic in handling DDL logic and error count beyond the limitation 3, cancelled")
	})

	t.Run("pending schema read-only rollback stays recoverable beyond error limit", func(t *testing.T) {
		job := &model.Job{
			ID:          303,
			Version:     model.JobVersion2,
			Type:        model.ActionModifySchemaReadOnly,
			State:       model.JobStateCancelling,
			SchemaState: model.StatePendingReadOnly,
			ErrorCount:  10,
		}
		unitWorker.countForPanic(unitJobCtx, job, model.JobStateCancelling)
		require.Equal(t, model.JobStateCancelling, job.State)
		require.Equal(t, int64(11), job.ErrorCount)
	})
}

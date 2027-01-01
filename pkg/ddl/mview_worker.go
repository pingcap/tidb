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
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/util/backoff"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/mviewutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"go.uber.org/zap"
)

const (
	materializedViewInfoDeleteBatchSize = 1000
	mviewBuildElementType               = "_mvb_"
)

func (w *worker) onCreateMaterializedViewLog(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetCreateMaterializedViewLogArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	mlogTableInfo := args.TableInfo
	if mlogTableInfo == nil || mlogTableInfo.MaterializedViewLog == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view log: invalid job args")
	}
	if job.IsRollingback() {
		return w.rollbackCreateMaterializedViewLog(jobCtx, job, mlogTableInfo)
	}
	baseTableID := mlogTableInfo.MaterializedViewLog.BaseTableID
	if baseTableID == 0 {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view log: invalid base table id")
	}
	baseTblInfo, err := getTableInfo(jobCtx.metaMut, baseTableID, job.SchemaID)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableNotExists.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}
	if !isValidMaterializedViewLogBaseTable(strings.ToLower(job.SchemaName), baseTblInfo) {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(job.SchemaName, baseTblInfo.Name, "BASE TABLE")
	}
	if baseTblInfo.GetPartitionInfo() != nil {
		job.State = model.JobStateCancelled
		return ver, errUnsupportedMaterializedViewOnPartitionTable("CREATE MATERIALIZED VIEW LOG")
	}
	if baseTblInfo.State != model.StatePublic {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLState.GenWithStack("table %s is not in public, but %s", baseTblInfo.Name, baseTblInfo.State)
	}
	if baseTblInfo.MaterializedViewBase != nil && baseTblInfo.MaterializedViewBase.MLogID != 0 {
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrTableExists.GenWithStackByArgs(ast.Ident{Schema: ast.NewCIStr(job.SchemaName), Name: mlogTableInfo.Name})
	}

	if baseTblInfo.MaterializedView != nil {
		// TODO: Remove this DDL-side advisory lock once internal refresh sessions
		// participate in MDL for MV writes through transaction completion. MDL will
		// then prevent CREATE MLog from completing while a refresh can still write
		// using metadata without the new MLog.
		lockName := mviewutil.RefreshAdvisoryLockName(job.SchemaID, baseTableID)
		if err := w.sess.GetAdvisoryLock(lockName, 1); err != nil {
			if storeerr.ErrLockWaitTimeout.Equal(err) {
				// Do not retry this job while retaining its DDL scheduling claim:
				// an OOP refresh holds the lock while waiting for its cutover DDL.
				job.State = model.JobStateCancelled
				return ver, exeerrors.ErrMVAdvisoryLockConflict.FastGenByArgs(fmt.Sprintf(
					"cannot create materialized view log on %s.%s: materialized view refresh is running, please retry later", job.SchemaName, baseTblInfo.Name.O))
			}
			return ver, errors.Trace(err)
		}
		// The scheduler releases this job's advisory locks after commit, schema
		// synchronization, and any rollback/retry, before returning the worker.
	}

	mlogTableInfo.State = model.StateNone
	mlogTableInfo, err = createTable(w, jobCtx, job, jobCtx.getAutoIDRequirement(), &model.CreateTableArgs{TableInfo: mlogTableInfo, FKCheck: false})
	if err != nil {
		return ver, errors.Trace(err)
	}
	if baseTblInfo.MaterializedViewBase == nil {
		baseTblInfo.MaterializedViewBase = &model.MaterializedViewBaseInfo{}
	}
	baseTblInfo.MaterializedViewBase.MLogID = mlogTableInfo.ID
	if err = updateTable(jobCtx.metaMut, job.SchemaID, baseTblInfo, true); err != nil {
		return ver, errors.Trace(err)
	}
	if err = w.upsertCreateMaterializedViewLogPurgeInfo(jobCtx, job.SchemaName, mlogTableInfo); err != nil {
		if dbterror.ErrInvalidDDLJob.Equal(err) {
			job.State = model.JobStateRollingback
		}
		return ver, errors.Trace(err)
	}
	ver, err = updateSchemaVersion(jobCtx, job, schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: baseTblInfo})
	if err != nil {
		return ver, errors.Trace(err)
	}
	if err = asyncNotifyEvent(jobCtx, notifier.NewCreateTableEvent(mlogTableInfo), job, noSubJob, w.sess); err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, ver, []*model.TableInfo{baseTblInfo, mlogTableInfo})
	return ver, nil
}

func (w *worker) rollbackCreateMaterializedViewLog(jobCtx *jobContext, job *model.Job, mlogTableInfo *model.TableInfo) (ver int64, _ error) {
	actualTblInfo, err := getTableInfo(jobCtx.metaMut, job.TableID, job.SchemaID)
	if err != nil && !infoschema.ErrDatabaseNotExists.Equal(err) && !infoschema.ErrTableNotExists.Equal(err) {
		return ver, errors.Trace(err)
	}

	droppingTblInfo := mlogTableInfo
	if actualTblInfo != nil {
		droppingTblInfo = actualTblInfo
	}
	extraInfos, err := updateMaterializedViewBaseInfoOnDrop(jobCtx, job, droppingTblInfo)
	if err != nil {
		return ver, errors.Trace(err)
	}
	for _, extra := range extraInfos {
		if err := updateTable(jobCtx.metaMut, extra.schemaID, extra.tblInfo, true); err != nil {
			return ver, errors.Trace(err)
		}
	}
	if actualTblInfo != nil {
		if err := jobCtx.metaMut.DropTableOrView(job.SchemaID, job.TableID); err != nil {
			return ver, errors.Trace(err)
		}
		if err := jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, job.TableID).Del(); err != nil {
			return ver, errors.Trace(err)
		}
	}
	if err := w.deleteMaterializedViewLogPurgeInfo(jobCtx, job.TableID); err != nil {
		return ver, errors.Trace(err)
	}

	// The rollback schema diff needs RollbackDone, but an update failure must
	// leave the job retryable.
	prevState, prevSchemaState := job.State, job.SchemaState
	job.State = model.JobStateRollbackDone
	job.SchemaState = model.StateNone
	ver, err = updateSchemaVersion(jobCtx, job, extraInfos...)
	if err != nil {
		job.State = prevState
		job.SchemaState = prevSchemaState
		return ver, errors.Trace(err)
	}
	return ver, nil
}

func onCreateMaterializedViewBaseCheck(metaMut *meta.Mutator, schemaID, baseTableID int64, schemaName string) (*model.TableInfo, error) {
	baseTblInfo, err := getTableInfo(metaMut, baseTableID, schemaID)
	if err != nil {
		return nil, err
	}
	if err := validateMaterializedViewSourceState(schemaName, baseTblInfo); err != nil {
		return nil, err
	}
	if err := validateMaterializedViewNestingDepth(baseTblInfo, func(tableID int64) (*model.TableInfo, error) {
		return getTableInfo(metaMut, tableID, schemaID)
	}); err != nil {
		return nil, err
	}
	if baseTblInfo.MaterializedViewBase == nil || baseTblInfo.MaterializedViewBase.MLogID == 0 {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: base table has no materialized view log")
	}
	mlogTableInfo, err := getTableInfo(metaMut, baseTblInfo.MaterializedViewBase.MLogID, schemaID)
	if err != nil {
		return nil, err
	}
	if err := validateMaterializedViewSourceMLog(schemaName, baseTblInfo, mlogTableInfo); err != nil {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStack("create materialized view: invalid materialized view log metadata: %s", err.Error())
	}
	return baseTblInfo, nil
}

func isCreateMaterializedViewBaseCheckCancelledErr(err error) bool {
	return infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableNotExists.Equal(err) ||
		dbterror.ErrInvalidDDLJob.Equal(err) || dbterror.ErrWrongObject.Equal(err) ||
		dbterror.ErrInvalidDDLState.Equal(err) || dbterror.ErrGeneralUnsupportedDDL.Equal(err)
}

func (w *worker) checkMaterializedViewMaskingPolicies(jobCtx *jobContext, job *model.Job, info *model.MaterializedViewInfo) error {
	deps, err := mviewutil.ViewColumnDependencies(ast.NewCIStr(job.SchemaName), info, func(id int64) (*model.TableInfo, error) {
		return getTableInfo(jobCtx.metaMut, id, job.SchemaID)
	})
	if err != nil {
		return err
	}
	// A reorg step may have opened its transaction before the build began.
	// Read policies in a fresh tenant session to validate publication.
	sctx, err := w.sessPool.Get()
	if err != nil {
		return err
	}
	defer w.sessPool.Put(sctx)
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	err = deps.CheckMaskingPolicies(ctx, sctx.GetSQLExecutor())
	failpoint.InjectCall("afterCheckCreateMaterializedViewMaskingPolicies", job.SchemaState, &err)
	return err
}

func (w *worker) onCreateMaterializedView(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetCreateMaterializedViewArgs(job)
	if err != nil || args == nil {
		job.State = model.JobStateCancelled
		if err == nil {
			err = dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid job args")
		}
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	mviewTableInfo := args.TableInfo
	if mviewTableInfo == nil || mviewTableInfo.MaterializedView == nil || len(mviewTableInfo.MaterializedView.BaseTableIDs) == 0 {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid job args")
	}
	baseTableIDs := mviewTableInfo.MaterializedView.BaseTableIDs
	seenBaseTableIDs := make(map[int64]struct{}, len(baseTableIDs))
	for _, id := range baseTableIDs {
		if id == 0 {
			job.State = model.JobStateCancelled
			return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid base table id")
		}
		if _, ok := seenBaseTableIDs[id]; ok {
			job.State = model.JobStateCancelled
			return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: duplicate base table id")
		}
		seenBaseTableIDs[id] = struct{}{}
	}
	if job.IsRollingback() {
		return w.rollbackCreateMaterializedView(jobCtx, job, mviewTableInfo)
	}

	switch job.SchemaState {
	case model.StateNone:
		for _, id := range baseTableIDs {
			if _, err := onCreateMaterializedViewBaseCheck(jobCtx.metaMut, job.SchemaID, id, job.SchemaName); err != nil {
				if isCreateMaterializedViewBaseCheckCancelledErr(err) {
					job.State = model.JobStateCancelled
				}
				return ver, errors.Trace(err)
			}
		}
		if err := w.checkMaterializedViewMaskingPolicies(jobCtx, job, mviewTableInfo.MaterializedView); err != nil {
			if !isRetryableCreateMaterializedViewMaskingCheckError(job, err) {
				job.State = model.JobStateCancelled
			}
			return ver, err
		}
		mviewTableInfo.State = model.StateNone
		mviewTableInfo, err = createTable(w, jobCtx, job, jobCtx.getAutoIDRequirement(), &model.CreateTableArgs{TableInfo: mviewTableInfo, FKCheck: false})
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.TableID = mviewTableInfo.ID
		extraInfos, err := updateMaterializedViewBaseInfoOnCreate(jobCtx, job, mviewTableInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		ver, err = updateSchemaVersion(jobCtx, job, extraInfos...)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if err = asyncNotifyEvent(jobCtx, notifier.NewCreateTableEvent(mviewTableInfo), job, noSubJob, w.sess); err != nil {
			return ver, errors.Trace(err)
		}
		if err = w.prewriteCreateMaterializedViewRefreshInfo(jobCtx, mviewTableInfo.ID); err != nil {
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteReorganization
		job.State = model.JobStateRunning
		return ver, nil

	case model.StateWriteReorganization:
		var buildReadTS uint64
		if w.getReorgCtx(job.ID) == nil {
			if err := w.checkMaterializedViewMaskingPolicies(jobCtx, job, mviewTableInfo.MaterializedView); err != nil {
				return ver, handleCreateMaterializedViewMaskingCheckError(jobCtx, job, err)
			}
			buildReadTS, err = w.loadCreateMaterializedViewBuildResult(jobCtx.stepCtx, job.ID, job.TableID)
			if err != nil {
				return ver, errors.Trace(err)
			}
			if buildReadTS == 0 {
				hasRows, checkErr := w.hasCreateMaterializedViewBuildRows(jobCtx.stepCtx, job.SchemaName, mviewTableInfo.Name.O)
				if checkErr != nil {
					job.State = model.JobStateRollingback
					return ver, errors.Trace(checkErr)
				}
				if hasRows {
					job.State = model.JobStateRollingback
					return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: detected residual build rows on retry")
				}
			}
		}
		if buildReadTS != 0 {
			job.SnapshotVer = buildReadTS
		} else {
			reorg := &reorgInfo{Job: job, jobCtx: jobCtx}
			storeName := ""
			if jobCtx.store != nil {
				storeName = jobCtx.store.Name()
			}
			err = w.runReorgJob(jobCtx, reorg, mviewTableInfo, func() error {
				return w.buildCreateMaterializedViewData(jobCtx.stepCtx, storeName, job, mviewTableInfo)
			})
			if err != nil {
				if dbterror.ErrPausedDDLJob.Equal(err) || isCreateMaterializedViewPausedErr(jobCtx, err) || dbterror.ErrWaitReorgTimeout.Equal(err) {
					return ver, nil
				}
				if isCreateMaterializedViewCancelledErr(jobCtx, err) {
					job.State = model.JobStateRollingback
					return ver, nil
				}
				job.State = model.JobStateRollingback
				return ver, errors.Trace(err)
			}
		}
		failpoint.Inject("mockCreateMaterializedViewPostBuildRetryableErr", func(val failpoint.Value) {
			if val.(bool) {
				failpoint.Return(ver, dbterror.ErrWaitReorgTimeout)
			}
		})
		if job.SnapshotVer == 0 {
			job.State = model.JobStateRollingback
			return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid build read tso")
		}
		if err := w.checkMaterializedViewMaskingPolicies(jobCtx, job, mviewTableInfo.MaterializedView); err != nil {
			return ver, handleCreateMaterializedViewMaskingCheckError(jobCtx, job, err)
		}
		// The source/MLog DDL dependencies keep these bindings stable throughout build.
		finished := make([]*model.TableInfo, 0, len(baseTableIDs)+1)
		mlogIDs := make([]int64, 0, len(baseTableIDs))
		for _, id := range baseTableIDs {
			base, getErr := onCreateMaterializedViewBaseCheck(jobCtx.metaMut, job.SchemaID, id, job.SchemaName)
			if getErr != nil {
				job.State = model.JobStateRollingback
				return ver, errors.Trace(getErr)
			}
			finished = append(finished, base)
			mlogIDs = append(mlogIDs, base.MaterializedViewBase.MLogID)
		}
		if err = w.upsertCreateMaterializedViewRefreshInfo(jobCtx, job.SchemaName, mviewTableInfo, job.SnapshotVer); err != nil {
			if !isRetryableJobError(err, job.ErrorCount) {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}
		if err := w.insertMViewRefreshSourceInfo(jobCtx, mviewTableInfo.ID, mlogIDs); err != nil {
			if !isRetryableJobError(err, job.ErrorCount) {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}
		failpoint.InjectCall("afterCreateMaterializedViewSuccessRefreshInfoUpsert")
		failpoint.Inject("mockCreateMaterializedViewPostBuildAfterRefreshInfoUpsertRetryableErr", func(val failpoint.Value) {
			if val.(bool) {
				failpoint.Return(ver, dbterror.ErrWaitReorgTimeout)
			}
		})
		mviewTableInfo.MaterializedView.InitBuildState = model.MViewInitBuildReady
		if err = updateTable(jobCtx.metaMut, job.SchemaID, mviewTableInfo, true); err != nil {
			if !isRetryableJobError(err, job.ErrorCount) {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}
		ver, err = updateSchemaVersion(jobCtx, job)
		if err != nil {
			if !isRetryableJobError(err, job.ErrorCount) {
				job.State = model.JobStateRollingback
			}
			return ver, errors.Trace(err)
		}
		finished = append(finished, mviewTableInfo)
		job.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, ver, finished)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStack("invalid create materialized view schema state %s", job.SchemaState)
	}
}

func handleCreateMaterializedViewMaskingCheckError(jobCtx *jobContext, job *model.Job, err error) error {
	if dbterror.ErrPausedDDLJob.Equal(err) || isCreateMaterializedViewPausedErr(jobCtx, err) {
		return nil
	}
	if isCreateMaterializedViewCancelledErr(jobCtx, err) {
		job.State = model.JobStateRollingback
		return nil
	}
	if !isRetryableCreateMaterializedViewMaskingCheckError(job, err) {
		job.State = model.JobStateRollingback
	}
	return err
}

func isRetryableCreateMaterializedViewMaskingCheckError(job *model.Job, err error) bool {
	return !dbterror.ErrGeneralUnsupportedDDL.Equal(err) && job.ErrorCount+1 < vardef.GetDDLErrorCountLimit() && isRetryableError(err, false)
}

func isCreateMaterializedViewCancelledErr(jobCtx *jobContext, err error) bool {
	if dbterror.ErrCancelledDDLJob.Equal(err) {
		return true
	}
	return errors.Cause(err) == context.Canceled && jobCtx.stepCtx != nil && dbterror.ErrCancelledDDLJob.Equal(context.Cause(jobCtx.stepCtx))
}

func isCreateMaterializedViewPausedErr(jobCtx *jobContext, err error) bool {
	if dbterror.ErrPausedDDLJob.Equal(err) {
		return true
	}
	return errors.Cause(err) == context.Canceled && jobCtx.stepCtx != nil && dbterror.ErrPausedDDLJob.Equal(context.Cause(jobCtx.stepCtx))
}

func (w *worker) rollbackCreateMaterializedView(jobCtx *jobContext, job *model.Job, mviewTableInfo *model.TableInfo) (ver int64, _ error) {
	droppingTblInfo := mviewTableInfo
	actualTblInfo, err := getTableInfo(jobCtx.metaMut, job.TableID, job.SchemaID)
	if err == nil {
		droppingTblInfo = actualTblInfo
	} else if !infoschema.ErrDatabaseNotExists.Equal(err) && !infoschema.ErrTableNotExists.Equal(err) {
		return ver, errors.Trace(err)
	}

	extraInfos, err := updateMaterializedViewBaseInfoOnDrop(jobCtx, job, droppingTblInfo)
	if err != nil {
		return ver, errors.Trace(err)
	}
	for _, extra := range extraInfos {
		if err := updateTable(jobCtx.metaMut, extra.schemaID, extra.tblInfo, true); err != nil {
			return ver, errors.Trace(err)
		}
	}
	if actualTblInfo != nil {
		if err := jobCtx.metaMut.DropTableOrView(job.SchemaID, job.TableID); err != nil {
			return ver, errors.Trace(err)
		}
		if err := jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, job.TableID).Del(); err != nil {
			return ver, errors.Trace(err)
		}
	}
	if err := w.deleteCreateMaterializedViewRefreshInfo(jobCtx, job.TableID); err != nil {
		return ver, errors.Trace(err)
	}
	if err := w.deleteCreateMaterializedViewRefreshAlert(jobCtx, job.TableID); err != nil {
		logutil.DDLLogger().Warn("create materialized view rollback: failed to delete refresh alert", zap.String("schemaName", job.SchemaName), zap.String("tableName", mviewTableInfo.Name.O), zap.Int64("mviewID", job.TableID), zap.Error(err))
	}
	// The rollback schema diff needs RollbackDone, but an update failure must
	// leave the job retryable.
	prevState, prevSchemaState := job.State, job.SchemaState
	job.State = model.JobStateRollbackDone
	job.SchemaState = model.StateNone
	ver, err = updateSchemaVersion(jobCtx, job, extraInfos...)
	if err != nil {
		job.State = prevState
		job.SchemaState = prevSchemaState
		return ver, errors.Trace(err)
	}
	var mlogTableIDs []int64
	if args, ok := jobCtx.jobArgs.(*model.CreateMaterializedViewArgs); ok && args != nil {
		mlogTableIDs = args.MLogTableIDs
	}
	job.FillArgs(&model.CreateMaterializedViewArgs{TableInfo: mviewTableInfo, MLogTableIDs: mlogTableIDs})
	return ver, nil
}

func updateMaterializedViewBaseInfoOnCreate(jobCtx *jobContext, job *model.Job, createdTable *model.TableInfo) ([]schemaIDAndTableInfo, error) {
	var baseTableIDs []int64
	var mlogTableIDs []int64
	var apply func(*model.TableInfo) error
	switch {
	case createdTable.MaterializedView != nil:
		if len(createdTable.MaterializedView.BaseTableIDs) == 0 {
			job.State = model.JobStateCancelled
			return nil, errors.New("materialized view must reference at least one base table")
		}
		baseTableIDs = createdTable.MaterializedView.BaseTableIDs
		if args, ok := jobCtx.jobArgs.(*model.CreateMaterializedViewArgs); ok && args != nil {
			mlogTableIDs = args.MLogTableIDs
		}
		apply = func(base *model.TableInfo) error {
			if base.MaterializedViewBase == nil {
				base.MaterializedViewBase = &model.MaterializedViewBaseInfo{}
			}
			for _, id := range base.MaterializedViewBase.MViewIDs {
				if id == createdTable.ID {
					return nil
				}
			}
			base.MaterializedViewBase.MViewIDs = append(base.MaterializedViewBase.MViewIDs, createdTable.ID)
			return nil
		}
	case createdTable.MaterializedViewLog != nil:
		baseTableIDs = []int64{createdTable.MaterializedViewLog.BaseTableID}
		apply = func(base *model.TableInfo) error {
			if base.MaterializedViewBase == nil {
				base.MaterializedViewBase = &model.MaterializedViewBaseInfo{}
			}
			if base.MaterializedViewBase.MLogID != 0 && base.MaterializedViewBase.MLogID != createdTable.ID {
				return errors.Errorf("base table %s already has a materialized view log", base.Name.O)
			}
			base.MaterializedViewBase.MLogID = createdTable.ID
			return nil
		}
	default:
		return nil, nil
	}
	extraInfos := make([]schemaIDAndTableInfo, 0, len(baseTableIDs)+len(mlogTableIDs))
	processed := make(map[int64]struct{}, len(baseTableIDs))
	for _, baseID := range baseTableIDs {
		if baseID == 0 {
			job.State = model.JobStateCancelled
			return nil, errors.New("materialized view base table id is invalid")
		}
		if _, ok := processed[baseID]; ok {
			continue
		}
		processed[baseID] = struct{}{}
		base, err := getTableInfo(jobCtx.metaMut, baseID, job.SchemaID)
		if err != nil {
			job.State = model.JobStateCancelled
			return nil, errors.Trace(err)
		}
		if err := apply(base); err != nil {
			job.State = model.JobStateCancelled
			return nil, errors.Trace(err)
		}
		if err := updateTable(jobCtx.metaMut, job.SchemaID, base, true); err != nil {
			job.State = model.JobStateCancelled
			return nil, errors.Trace(err)
		}
		extraInfos = append(extraInfos, schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: base})
	}
	processedMLogs := make(map[int64]struct{}, len(mlogTableIDs))
	for _, mlogID := range mlogTableIDs {
		if mlogID == 0 {
			job.State = model.JobStateCancelled
			return nil, errors.New("materialized view log id is invalid")
		}
		if _, ok := processedMLogs[mlogID]; ok {
			continue
		}
		processedMLogs[mlogID] = struct{}{}
		mlog, err := getTableInfo(jobCtx.metaMut, mlogID, job.SchemaID)
		if err != nil {
			job.State = model.JobStateCancelled
			return nil, errors.Trace(err)
		}
		if mlog.MaterializedViewLog == nil {
			job.State = model.JobStateCancelled
			return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid materialized view log")
		}
		isBaseTable := false
		for _, baseID := range baseTableIDs {
			if mlog.MaterializedViewLog.BaseTableID == baseID {
				isBaseTable = true
				break
			}
		}
		if !isBaseTable {
			job.State = model.JobStateCancelled
			return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: materialized view log does not belong to a base table")
		}
		dependent := false
		for _, mviewID := range mlog.MaterializedViewLog.DependentMViewIDs {
			if mviewID == createdTable.ID {
				dependent = true
				break
			}
		}
		if dependent {
			continue
		}
		mlog.MaterializedViewLog.DependentMViewIDs = append(mlog.MaterializedViewLog.DependentMViewIDs, createdTable.ID)
		if err := updateTable(jobCtx.metaMut, job.SchemaID, mlog, true); err != nil {
			job.State = model.JobStateCancelled
			return nil, errors.Trace(err)
		}
		extraInfos = append(extraInfos, schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: mlog})
	}
	return extraInfos, nil
}

func buildCreateMaterializedViewImportSQL(schemaName string, mviewTableInfo *model.TableInfo, threadCnt int, diskQuota string) (string, error) {
	if mviewTableInfo.MaterializedView == nil || mviewTableInfo.MaterializedView.SQLContent == "" {
		return "", dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid select sql")
	}
	prefix := sqlescape.MustEscapeSQL("IMPORT INTO %n.%n FROM ", schemaName, mviewTableInfo.Name.O)
	return prefix + "(" + mviewTableInfo.MaterializedView.SQLContent + ") WITH " + strings.Join(BuildMViewImportIntoOptions(threadCnt, diskQuota), ", "), nil
}

func getCreateMaterializedViewBuildReadTS(ctx context.Context, ddlSess *sess.Session) (uint64, error) {
	rows, err := ddlSess.Execute(ctx, "SELECT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(@@tidb_last_query_info, '$.start_ts')) AS UNSIGNED), CAST(0 AS UNSIGNED))", "create-materialized-view-build-read-ts")
	if err != nil {
		return 0, errors.Trace(err)
	}
	if len(rows) == 0 {
		return 0, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: cannot fetch build read tso")
	}
	readTS := rows[0].GetUint64(0)
	if readTS == 0 {
		return 0, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid build read tso")
	}
	return readTS, nil
}

func getCreateMaterializedViewTxnStartTS(ddlSess *sess.Session) (uint64, error) {
	if startTS := ddlSess.GetSessionVars().TxnCtx.StartTS; startTS != 0 {
		return startTS, nil
	}
	txn, err := ddlSess.Txn()
	if err != nil {
		return 0, errors.Trace(err)
	}
	if txn.StartTS() == 0 {
		return 0, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid init refresh tso")
	}
	return txn.StartTS(), nil
}

func buildCreateMaterializedViewInsertSQL(schemaName string, mviewTableInfo *model.TableInfo) (string, error) {
	if mviewTableInfo.MaterializedView == nil || mviewTableInfo.MaterializedView.SQLContent == "" {
		return "", dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid select sql")
	}
	return sqlescape.MustEscapeSQL("REPLACE INTO %n.%n ", schemaName, mviewTableInfo.Name.O) + mviewTableInfo.MaterializedView.SQLContent, nil
}

func (w *worker) hasCreateMaterializedViewBuildRows(ctx context.Context, schemaName, mvTableName string) (bool, error) {
	if ctx == nil {
		ctx = w.workCtx
	}
	vars := w.sess.GetSessionVars()
	original := vars.InMViewMaintenance
	vars.InMViewMaintenance = true
	defer func() { vars.InMViewMaintenance = original }()
	rows, err := w.sess.Execute(ctx, sqlescape.MustEscapeSQL("SELECT 1 FROM %n.%n LIMIT 1", schemaName, mvTableName), "create-materialized-view-check-build-rows")
	if err != nil {
		return false, errors.Trace(err)
	}
	return len(rows) > 0, nil
}

func initCreateMaterializedViewBuildSession(sessCtx sessionctx.Context, job *model.Job, mviewTableInfo *model.TableInfo, currentDB string) (func(), error) {
	if job == nil || job.ReorgMeta == nil {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: missing reorg metadata")
	}
	authorizedSchema, _ := job.GetSystemVars(mviewBuildReadOnlySchemaKey)
	if authorizedSchema != "" && authorizedSchema != job.SchemaName {
		return nil, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: read-only authorization does not match job schema")
	}
	sessVars := sessCtx.GetSessionVars() //nolint:forbidigo
	target, err := MViewExecutionSessionVarsFromJob(job, sessVars)
	if err != nil {
		return nil, errors.Trace(err)
	}
	restoreExecution, err := ApplyMViewExecutionSessionVars(sessVars, target)
	if err != nil {
		return nil, errors.Trace(err)
	}
	restore, err := InitMViewSession(sessVars, mviewTableInfo.MaterializedView,
		currentDB, job.ReorgMeta.ResourceGroupName)
	if err != nil {
		restoreExecution()
		return nil, errors.Trace(err)
	}
	restoreAuthorization := func() {}
	if authorizedSchema != "" {
		restoreAuthorization = privilege.WithInternalSchemaReadOnlyBypass(sessCtx, authorizedSchema)
	}
	failpoint.InjectCall("createMaterializedViewBuildMaintainMemQuotaApplied", sessVars.MemQuotaQuery)
	failpoint.InjectCall(
		"createMaterializedViewBuildTiFlashSessionVarsApplied",
		sessVars.TiFlashMaxThreads,
		sessVars.TiFlashFineGrainedShuffleStreamCount,
		sessVars.TiFlashFineGrainedShuffleBatchSize,
	)
	failpoint.InjectCall(
		"createMaterializedViewBuildTiFlashSpillSessionVarsApplied",
		sessVars.TiFlashMaxBytesBeforeExternalJoin,
		sessVars.TiFlashMaxBytesBeforeExternalGroupBy,
		sessVars.TiFlashMaxBytesBeforeExternalSort,
		sessVars.TiFlashMaxQueryMemoryPerNode,
		sessVars.TiFlashQuerySpillRatio,
	)
	failpoint.InjectCall(
		"createMaterializedViewBuildImportSessionVarsApplied",
		sessVars.MViewMaintainImportThreads,
		sessVars.MViewMaintainImportDiskQuota,
	)
	return func() {
		restoreAuthorization()
		restore()
		restoreExecution()
	}, nil
}

type mviewBuildResult struct {
	ReadTS uint64 `json:"mview_build_read_tso"`
}

func readCreateMaterializedViewBuildResult(ctx context.Context, se *sess.Session, jobID, tableID int64) (uint64, error) {
	rows, err := se.Execute(ctx,
		"SELECT reorg_meta FROM mysql.tidb_ddl_reorg WHERE job_id = %? AND ele_id = %? AND ele_type = %? AND physical_id = %?",
		"get-mview-build-result", jobID, tableID, mviewBuildElementType, tableID)
	if err != nil || len(rows) == 0 {
		return 0, errors.Trace(err)
	}
	var result mviewBuildResult
	if err = json.Unmarshal(rows[0].GetBytes(0), &result); err != nil {
		return 0, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: decode persisted build result: " + err.Error())
	}
	if result.ReadTS == 0 {
		return 0, dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid persisted build read tso")
	}
	return result.ReadTS, nil
}

func (w *worker) loadCreateMaterializedViewBuildResult(ctx context.Context, jobID, tableID int64) (uint64, error) {
	var loadErr error
	failpoint.InjectCall("beforeLoadCreateMaterializedViewBuildResult", jobID, &loadErr)
	if loadErr != nil {
		return 0, errors.Trace(loadErr)
	}
	// The outer DDL transaction can predate the completed build's checkpoint.
	// Read through another session so retries observe the committed result.
	sctx, err := w.sessPool.Get()
	if err != nil {
		return 0, errors.Trace(err)
	}
	defer w.sessPool.Put(sctx)
	return readCreateMaterializedViewBuildResult(ctx, sess.NewSession(sctx), jobID, tableID)
}

// finishCreateMaterializedViewBuild makes a successful build recoverable before
// runReorgJob consumes its result and removes the in-memory reorg context.
func (w *worker) finishCreateMaterializedViewBuild(ctx context.Context, job *model.Job, readTS uint64) error {
	rc := w.getReorgCtx(job.ID)
	if rc == nil {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: reorg context missing")
	}
	if readTS == 0 {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid build read tso")
	}
	result, err := json.Marshal(mviewBuildResult{ReadTS: readTS})
	if err != nil {
		return errors.Trace(err)
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(sctx)
	se := sess.NewSession(sctx)
	retryTimes := scheduler.RetrySQLTimes
	retryInterval, retryMaxInterval := scheduler.RetrySQLInterval, scheduler.RetrySQLMaxInterval
	failpoint.Inject("fastCreateMaterializedViewBuildResultRetry", func() {
		retryTimes = 2
		retryInterval, retryMaxInterval = 10*time.Millisecond, 10*time.Millisecond
	})
	backoffer := backoff.NewExponential(retryInterval, 2, retryMaxInterval)
	retryErrorCount := job.ErrorCount
	commitUndetermined := false
	for {
		err = handle.RunWithRetry(ctx, retryTimes, backoffer, logutil.DDLLogger().With(zap.Int64("jobID", job.ID)),
			func(ctx context.Context) (bool, error) {
				if err := w.isReorgRunnable(ctx, false); err != nil {
					return false, err
				}
				err := func() error {
					if err := se.BeginPessimistic(ctx); err != nil {
						return err
					}
					txnFinished := false
					defer func() {
						if !txnFinished {
							se.Rollback()
						}
					}()
					// Serialize with terminal job removal, so an old worker cannot
					// recreate a checkpoint after the job's cleanup has completed.
					rows, err := se.Execute(ctx, "SELECT job_id FROM mysql.tidb_ddl_job WHERE job_id = %? FOR UPDATE",
						"lock-mview-build-job", job.ID)
					if err != nil {
						return err
					}
					if len(rows) == 0 {
						return dbterror.ErrCancelledDDLJob
					}
					// Keep a previously committed result immutable. Retrying an
					// uncertain commit must not replace the successful build's TSO.
					_, err = se.Execute(ctx,
						"INSERT INTO mysql.tidb_ddl_reorg (job_id, ele_id, ele_type, physical_id, reorg_meta) VALUES (%?, %?, %?, %?, %?) ON DUPLICATE KEY UPDATE reorg_meta = reorg_meta",
						"save-mview-build-result", job.ID, job.TableID, mviewBuildElementType, job.TableID, result)
					if err != nil {
						return err
					}
					persistedTS, err := readCreateMaterializedViewBuildResult(ctx, se, job.ID, job.TableID)
					if err != nil {
						return err
					}
					if persistedTS != readTS {
						return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: conflicting persisted build read tso")
					}
					failpoint.InjectCall("beforeCreateMaterializedViewBuildResultCommit", job.ID, readTS, &err)
					if err != nil {
						return err
					}
					err = se.Commit(ctx)
					// CommitTxn ends the session transaction even on an uncertain result.
					txnFinished = true
					failpoint.InjectCall("afterCreateMaterializedViewBuildResultCommit", job.ID, readTS, &err)
					// Later aborted attempts must not erase an unresolved commit.
					commitUndetermined = commitUndetermined || terror.ErrResultUndetermined.Equal(err)
					return err
				}()
				return err != nil && isRetryableError(err, true), err
			})
		if err == nil {
			break
		}
		if runnableErr := w.isReorgRunnable(ctx, false); runnableErr != nil {
			return errors.Trace(runnableErr)
		}
		if !isRetryableError(err, true) {
			return errors.Trace(err)
		}
		// A failed commit response can hide a durable result. Keep the
		// completed import and its original TSO until saving or a fresh read
		// confirms success; the outer reorg driver can still yield normally.
		persistedTS, loadErr := w.loadCreateMaterializedViewBuildResult(ctx, job.ID, job.TableID)
		if loadErr != nil {
			if !isRetryableError(loadErr, true) {
				return errors.Trace(loadErr)
			}
			continue
		}
		if persistedTS == 0 {
			if !commitUndetermined {
				if loadErr := w.loadGlobalVars(vardef.TiDBDDLErrorCountLimit); loadErr != nil {
					logutil.DDLLogger().Warn("load DDL error count limit failed", zap.Int64("jobID", job.ID), zap.Error(loadErr))
				}
				if !isRetryableJobError(err, retryErrorCount) {
					return errors.Annotate(err, "create materialized view: build result persistence retries exhausted")
				}
				retryErrorCount++
			}
			continue
		}
		if persistedTS != readTS {
			return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: conflicting persisted build read tso")
		}
		break
	}
	if err := w.isReorgRunnable(ctx, false); err != nil {
		return errors.Trace(err)
	}
	rc.setSnapshotVer(readTS)
	return nil
}

func (w *worker) buildCreateMaterializedViewDataByImport(ctx context.Context, job *model.Job, mviewTableInfo *model.TableInfo) error {
	sessCtx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	restore, err := initCreateMaterializedViewBuildSession(sessCtx, job, mviewTableInfo, job.SchemaName)
	if err != nil {
		w.sessPool.Put(sessCtx)
		return errors.Trace(err)
	}
	defer func() { restore(); w.sessPool.Put(sessCtx) }()
	ddlSess := sess.NewSession(sessCtx)
	sessVars := sessCtx.GetSessionVars() //nolint:forbidigo
	buildSQL, err := buildCreateMaterializedViewImportSQL(job.SchemaName, mviewTableInfo, sessVars.MViewMaintainImportThreads, sessVars.MViewMaintainImportDiskQuota)
	if err != nil {
		return errors.Trace(err)
	}
	if _, err = ddlSess.Execute(ctx, buildSQL, "create-materialized-view-build-import"); err != nil {
		return errors.Trace(err)
	}
	readTS, err := getCreateMaterializedViewBuildReadTS(ctx, ddlSess)
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(w.finishCreateMaterializedViewBuild(ctx, job, readTS))
}

func (w *worker) buildCreateMaterializedViewDataByInsert(ctx context.Context, job *model.Job, mviewTableInfo *model.TableInfo) error {
	sessCtx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	restore, err := initCreateMaterializedViewBuildSession(sessCtx, job, mviewTableInfo, job.SchemaName)
	if err != nil {
		w.sessPool.Put(sessCtx)
		return errors.Trace(err)
	}
	defer func() { restore(); w.sessPool.Put(sessCtx) }()
	buildSQL, err := buildCreateMaterializedViewInsertSQL(job.SchemaName, mviewTableInfo)
	if err != nil {
		return errors.Trace(err)
	}
	ddlSess := sess.NewSession(sessCtx)
	if _, err = ddlSess.Execute(ctx, buildSQL, "create-materialized-view-build-insert"); err != nil {
		return errors.Trace(err)
	}
	readTS, err := getCreateMaterializedViewBuildReadTS(ctx, ddlSess)
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(w.finishCreateMaterializedViewBuild(ctx, job, readTS))
}

func (w *worker) buildCreateMaterializedViewData(ctx context.Context, storeName string, job *model.Job, mviewTableInfo *model.TableInfo) error {
	if ctx == nil {
		ctx = w.workCtx
	}
	failpoint.Inject("pauseCreateMaterializedViewBuild", func() {})
	failpoint.Inject("mockCreateMaterializedViewBuildErr", func(val failpoint.Value) {
		if msg, ok := val.(string); ok && msg == "context-canceled" {
			failpoint.Return(context.Canceled)
		}
		failpoint.Return(errors.New("mock create materialized view build error"))
	})
	method := "insert-into"
	if storeName == "TiKV" {
		method = "import-into"
	}
	logutil.DDLLogger().Info("create materialized view: choose init build method", zap.Int64("jobID", job.ID), zap.String("schema", job.SchemaName), zap.String("mview", mviewTableInfo.Name.O), zap.String("storeName", storeName), zap.String("method", method))
	if storeName == "TiKV" {
		return w.buildCreateMaterializedViewDataByImport(ctx, job, mviewTableInfo)
	}
	return w.buildCreateMaterializedViewDataByInsert(ctx, job, mviewTableInfo)
}

func (w *worker) prewriteCreateMaterializedViewRefreshInfo(jobCtx *jobContext, mviewID int64) error {
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	sessCtx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(sessCtx)
	ddlSess := sess.NewSession(sessCtx)
	if err = ddlSess.Begin(ctx); err != nil {
		return errors.Trace(err)
	}
	committed := false
	defer func() {
		if !committed {
			ddlSess.Rollback()
		}
	}()
	if err = warmupCreateMaterializedViewRefreshInfoTxn(ctx, ddlSess, mviewID); err != nil {
		return errors.Trace(err)
	}
	startTS, err := getCreateMaterializedViewTxnStartTS(ddlSess)
	if err != nil {
		return errors.Trace(err)
	}
	if err = execCreateMaterializedViewRefreshInfoUpsert(ctx, ddlSess, mviewID, startTS, nil, nil, false); err != nil {
		return errors.Trace(err)
	}
	if err = ddlSess.Commit(ctx); err != nil {
		return errors.Trace(err)
	}
	committed = true
	return nil
}

func warmupCreateMaterializedViewRefreshInfoTxn(ctx context.Context, ddlSess *sess.Session, mviewID int64) error {
	warmupSQL := sqlescape.MustEscapeSQL(
		"SELECT 1 FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %? LIMIT 1",
		mviewID,
	)
	_, err := ddlSess.Execute(ctx, warmupSQL, "mview-refresh-info-prewrite-warmup")
	return errors.Trace(convertCreateMaterializedViewRefreshInfoTableNotExistsErr(err))
}

func (w *worker) upsertCreateMaterializedViewRefreshInfo(jobCtx *jobContext, mviewSchemaName string, mviewTableInfo *model.TableInfo, readTS uint64) error {
	if mviewTableInfo == nil || mviewTableInfo.MaterializedView == nil {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: invalid materialized view metadata")
	}
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	evalSessCtx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(evalSessCtx)
	evalSess := sess.NewSession(evalSessCtx)
	next, shouldUpdate, err := deriveCreateMaterializedViewNextUnixSeconds(ctx, evalSess, mviewSchemaName, mviewTableInfo.Name.O, mviewTableInfo.MaterializedView)
	if err != nil {
		return errors.Trace(err)
	}
	lastSuccess := time.Now().Unix()
	err = execCreateMaterializedViewRefreshInfoUpsert(ctx, w.sess, mviewTableInfo.ID, readTS, &lastSuccess, next, shouldUpdate)
	failpoint.InjectCall("afterCreateMaterializedViewRefreshInfoWrite", &err)
	return errors.Trace(err)
}

func (w *worker) upsertCreateMaterializedViewLogPurgeInfo(jobCtx *jobContext, mlogSchemaName string, mlogTableInfo *model.TableInfo) error {
	if mlogTableInfo == nil || mlogTableInfo.MaterializedViewLog == nil {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view log: invalid materialized view log metadata")
	}
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	evalSessCtx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(evalSessCtx)
	evalSess := sess.NewSession(evalSessCtx)
	info := mlogTableInfo.MaterializedViewLog
	next, shouldUpdate, err := deriveCreateMaterializedViewLogNextUnixSeconds(ctx, evalSess, mlogSchemaName, mlogTableInfo.Name.O, info)
	if err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(execCreateMaterializedViewLogPurgeInfoUpsert(ctx, w.sess, mlogTableInfo.ID, next, shouldUpdate))
}

func buildCreateMaterializedViewLogPurgeInfoUpsertSQL(mlogID int64, nextPurgeUnixSeconds *int64, shouldUpdate bool) string {
	if shouldUpdate {
		var next any
		if nextPurgeUnixSeconds != nil {
			next = *nextPurgeUnixSeconds
		}
		return sqlescape.MustEscapeSQL(`INSERT INTO mysql.tidb_mlog_purge_info (MLOG_ID, NEXT_PURGE_UNIX_SECONDS)
VALUES (%?, %?) ON DUPLICATE KEY UPDATE NEXT_PURGE_UNIX_SECONDS = VALUES(NEXT_PURGE_UNIX_SECONDS)`, mlogID, next)
	}
	return sqlescape.MustEscapeSQL("INSERT IGNORE INTO mysql.tidb_mlog_purge_info (MLOG_ID) VALUES (%?)", mlogID)
}

func execCreateMaterializedViewLogPurgeInfoUpsert(ctx context.Context, ddlSess *sess.Session, mlogID int64, next *int64, shouldUpdate bool) error {
	_, err := ddlSess.Execute(ctx, buildCreateMaterializedViewLogPurgeInfoUpsertSQL(mlogID, next, shouldUpdate), "mlog-purge-info-upsert")
	failpoint.Inject("mockInsertMLogPurgeTableNotExists", func(val failpoint.Value) {
		if val.(bool) {
			err = infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_mlog_purge_info")
		}
	})
	return errors.Trace(convertCreateMaterializedViewLogPurgeInfoTableNotExistsErr(err))
}

func (w *worker) deleteMaterializedViewLogPurgeInfo(jobCtx *jobContext, mlogID int64) error {
	return w.deleteMaterializedViewLogPurgeInfos(jobCtx, []int64{mlogID})
}

func (w *worker) deleteMaterializedViewLogPurgeInfos(jobCtx *jobContext, mlogIDs []int64) error {
	if len(mlogIDs) == 0 {
		return nil
	}
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	for start := 0; start < len(mlogIDs); start += materializedViewInfoDeleteBatchSize {
		end := min(start+materializedViewInfoDeleteBatchSize, len(mlogIDs))
		batch := mlogIDs[start:end]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		/* #nosec G202: only the placeholder count is dynamic; IDs are escaped by sqlescape. */
		_, err := w.sess.Execute(ctx,
			sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mlog_purge_info WHERE MLOG_ID IN ("+strings.Repeat("%?,", len(batch)-1)+"%?)", args...),
			"mlog-purge-info-delete")
		failpoint.Inject("mockDeleteMaterializedViewLogPurgeInfoTableNotExists", func(val failpoint.Value) {
			if val.(bool) {
				err = infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_mlog_purge_info")
			}
		})
		failpoint.Inject("mockDeleteMaterializedViewLogPurgeInfoErr", func(val failpoint.Value) {
			err = errors.New(val.(string))
		})
		if infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		if err != nil {
			return errors.Trace(err)
		}
		if err := deletePendingMVSchedules(ctx, w.sess, pendingMLog, args); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func execCreateMaterializedViewRefreshInfoUpsert(ctx context.Context, ddlSess *sess.Session, mviewID int64, readTS uint64, lastSuccess, next *int64, shouldUpdate bool) error {
	_, err := ddlSess.Execute(ctx, buildCreateMaterializedViewRefreshInfoUpsertSQL(mviewID, readTS, lastSuccess, next, shouldUpdate), "mview-refresh-info-upsert")
	failpoint.Inject("mockUpsertCreateMaterializedViewRefreshInfoTableNotExists", func(val failpoint.Value) {
		if val.(bool) {
			err = infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_mview_refresh_info")
		}
	})
	return errors.Trace(convertCreateMaterializedViewRefreshInfoTableNotExistsErr(err))
}

func convertCreateMaterializedViewRefreshInfoTableNotExistsErr(err error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view: required system table mysql.tidb_mview_refresh_info does not exist")
	}
	return err
}

func convertCreateMaterializedViewLogPurgeInfoTableNotExistsErr(err error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("create materialized view log: required system table mysql.tidb_mlog_purge_info does not exist")
	}
	return errors.Trace(err)
}

func buildCreateMaterializedViewRefreshInfoUpsertSQL(mviewID int64, readTS uint64, lastSuccess, next *int64, shouldUpdate bool) string {
	var last any
	if lastSuccess != nil {
		last = *lastSuccess
	}
	if shouldUpdate {
		var nextArg any
		if next != nil {
			nextArg = *next
		}
		return sqlescape.MustEscapeSQL(`INSERT INTO mysql.tidb_mview_refresh_info (MVIEW_ID, LAST_SUCCESS_READ_TSO, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS, NEXT_REFRESH_UNIX_SECONDS)
VALUES (%?, %?, %?, %?) ON DUPLICATE KEY UPDATE LAST_SUCCESS_READ_TSO = VALUES(LAST_SUCCESS_READ_TSO), LAST_SUCCESS_REFRESH_END_UNIX_SECONDS = VALUES(LAST_SUCCESS_REFRESH_END_UNIX_SECONDS), NEXT_REFRESH_UNIX_SECONDS = VALUES(NEXT_REFRESH_UNIX_SECONDS)`, mviewID, readTS, last, nextArg)
	}
	return sqlescape.MustEscapeSQL(`INSERT INTO mysql.tidb_mview_refresh_info (MVIEW_ID, LAST_SUCCESS_READ_TSO, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS)
VALUES (%?, %?, %?) ON DUPLICATE KEY UPDATE LAST_SUCCESS_READ_TSO = VALUES(LAST_SUCCESS_READ_TSO), LAST_SUCCESS_REFRESH_END_UNIX_SECONDS = VALUES(LAST_SUCCESS_REFRESH_END_UNIX_SECONDS)`, mviewID, readTS, last)
}

func (w *worker) deleteCreateMaterializedViewRefreshInfo(jobCtx *jobContext, mviewID int64) error {
	return w.deleteCreateMaterializedViewRefreshInfos(jobCtx, []int64{mviewID})
}

func (w *worker) deleteCreateMaterializedViewRefreshInfos(jobCtx *jobContext, mviewIDs []int64) error {
	if len(mviewIDs) == 0 {
		return nil
	}
	if err := w.deleteMViewRefreshSourceInfos(jobCtx, mviewIDs); err != nil {
		return errors.Trace(err)
	}
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	for start := 0; start < len(mviewIDs); start += materializedViewInfoDeleteBatchSize {
		end := min(start+materializedViewInfoDeleteBatchSize, len(mviewIDs))
		batch := mviewIDs[start:end]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		/* #nosec G202: only the placeholder count is dynamic; IDs are escaped by sqlescape. */
		_, err := w.sess.Execute(ctx,
			sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID IN ("+strings.Repeat("%?,", len(batch)-1)+"%?)", args...),
			"mview-refresh-info-delete")
		failpoint.Inject("mockDeleteCreateMaterializedViewRefreshInfoTableNotExists", func(val failpoint.Value) {
			if val.(bool) {
				err = infoschema.ErrTableNotExists.GenWithStackByArgs("mysql", "tidb_mview_refresh_info")
			}
		})
		failpoint.Inject("mockDeleteCreateMaterializedViewRefreshInfoErr", func(val failpoint.Value) {
			err = errors.New(val.(string))
		})
		if infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		if err != nil {
			return errors.Trace(err)
		}
		if err := deletePendingMVSchedules(ctx, w.sess, pendingMV, args); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func (w *worker) deleteCreateMaterializedViewRefreshAlert(jobCtx *jobContext, mviewID int64) error {
	return w.deleteCreateMaterializedViewRefreshAlerts(jobCtx, []int64{mviewID})
}

func (w *worker) deleteCreateMaterializedViewRefreshAlerts(jobCtx *jobContext, mviewIDs []int64) error {
	if len(mviewIDs) == 0 {
		return nil
	}
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	for start := 0; start < len(mviewIDs); start += materializedViewInfoDeleteBatchSize {
		end := min(start+materializedViewInfoDeleteBatchSize, len(mviewIDs))
		batch := mviewIDs[start:end]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id
		}
		var err error
		failpoint.Inject("mockDeleteCreateMaterializedViewRefreshAlertErr", func(val failpoint.Value) {
			err = errors.New(val.(string))
		})
		if err == nil {
			/* #nosec G202: only the placeholder count is dynamic; IDs are escaped by sqlescape. */
			_, err = w.sess.Execute(ctx,
				sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mview_refresh_alert WHERE MVIEW_ID IN ("+strings.Repeat("%?,", len(batch)-1)+"%?)", args...),
				"mview-refresh-alert-delete")
		}
		if infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func hasMaterializedViewDependsOnBaseTable(baseTableInfo *model.TableInfo) bool {
	return baseTableInfo.MaterializedViewBase != nil && len(baseTableInfo.MaterializedViewBase.MViewIDs) > 0
}

func hasMaterializedViewDependsOnMaterializedViewLog(mlogTableInfo *model.TableInfo) bool {
	return mlogTableInfo.MaterializedViewLog != nil && len(mlogTableInfo.MaterializedViewLog.DependentMViewIDs) > 0
}

func hasMaterializedViewID(ids []int64, mviewID int64) bool {
	for _, id := range ids {
		if id == mviewID {
			return true
		}
	}
	return false
}

func removeMaterializedViewID(ids []int64, mviewID int64) ([]int64, bool) {
	removed := false
	filtered := ids[:0]
	for _, id := range ids {
		if id == mviewID {
			removed = true
			continue
		}
		filtered = append(filtered, id)
	}
	return filtered, removed
}

func errDropMaterializedViewLogDependent(schemaName, baseTableName string) error {
	return errors.Errorf("cannot drop materialized view log on %s.%s: dependent materialized views exist", schemaName, baseTableName)
}

func checkDropMaterializedViewLogHasNoDependentMVs(jobCtx *jobContext, job *model.Job, droppingTable *model.TableInfo) error {
	if droppingTable.MaterializedViewLog == nil {
		return nil
	}
	if !hasMaterializedViewDependsOnMaterializedViewLog(droppingTable) {
		return nil
	}
	baseTableID := droppingTable.MaterializedViewLog.BaseTableID
	baseTblInfo, err := getTableInfo(jobCtx.metaMut, baseTableID, job.SchemaID)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableNotExists.Equal(err) {
			return nil
		}
		return errors.Trace(err)
	}
	job.State = model.JobStateCancelled
	return errDropMaterializedViewLogDependent(job.SchemaName, baseTblInfo.Name.O)
}

func updateMaterializedViewBaseInfoOnDrop(jobCtx *jobContext, job *model.Job, droppingTable *model.TableInfo) ([]schemaIDAndTableInfo, error) {
	var baseTableIDs []int64
	var apply func(*model.TableInfo)
	switch {
	case droppingTable.MaterializedView != nil:
		if len(droppingTable.MaterializedView.BaseTableIDs) == 0 {
			logutil.DDLLogger().Warn(
				"materialized view has no base tables in metadata, skip dependency cleanup when dropping",
				zap.Int64("mviewID", droppingTable.ID),
			)
			return nil, nil
		}
		baseTableIDs = droppingTable.MaterializedView.BaseTableIDs
		apply = func(base *model.TableInfo) {
			if base.MaterializedViewBase == nil {
				return
			}
			newIDs := base.MaterializedViewBase.MViewIDs[:0]
			for _, id := range base.MaterializedViewBase.MViewIDs {
				if id != job.TableID {
					newIDs = append(newIDs, id)
				}
			}
			base.MaterializedViewBase.MViewIDs = newIDs
			if base.MaterializedViewBase.MLogID == 0 && len(newIDs) == 0 {
				base.MaterializedViewBase = nil
			}
		}
	case droppingTable.MaterializedViewLog != nil:
		baseTableIDs = []int64{droppingTable.MaterializedViewLog.BaseTableID}
		apply = func(base *model.TableInfo) {
			if base.MaterializedViewBase == nil {
				return
			}
			if base.MaterializedViewBase.MLogID == job.TableID {
				base.MaterializedViewBase.MLogID = 0
			}
			if base.MaterializedViewBase.MLogID == 0 && len(base.MaterializedViewBase.MViewIDs) == 0 {
				base.MaterializedViewBase = nil
			}
		}
	default:
		return nil, nil
	}
	extraInfos := make([]schemaIDAndTableInfo, 0, len(baseTableIDs))
	processed := make(map[int64]struct{}, len(baseTableIDs))
	for _, baseID := range baseTableIDs {
		if _, ok := processed[baseID]; ok {
			continue
		}
		processed[baseID] = struct{}{}
		base, err := jobCtx.metaMut.GetTable(job.SchemaID, baseID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if base == nil {
			continue
		}
		var mlogID int64
		if droppingTable.MaterializedView != nil && base.MaterializedViewBase != nil {
			mlogID = base.MaterializedViewBase.MLogID
		}
		apply(base)
		extraInfos = append(extraInfos, schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: base})
		if mlogID == 0 {
			continue
		}
		mlog, err := jobCtx.metaMut.GetTable(job.SchemaID, mlogID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if mlog == nil || mlog.MaterializedViewLog == nil {
			// The executor rejects this corrupted metadata before submitting the job.
			// Do not leave an already-started DROP job retrying in delete-only state.
			logutil.DDLLogger().Error(
				"drop materialized view: materialized view log is missing or invalid during dependency cleanup",
				zap.Int64("mviewID", job.TableID),
				zap.Int64("baseTableID", baseID),
				zap.Int64("mlogID", mlogID),
			)
			continue
		}
		if mlog.MaterializedViewLog.BaseTableID != baseID {
			// See the missing-MLog branch above. This is a permanent metadata error,
			// not a retryable DDL failure after the DROP job has started.
			logutil.DDLLogger().Error(
				"drop materialized view: materialized view log belongs to a different base table during dependency cleanup",
				zap.Int64("mviewID", job.TableID),
				zap.Int64("baseTableID", baseID),
				zap.Int64("mlogID", mlogID),
				zap.Int64("mlogBaseTableID", mlog.MaterializedViewLog.BaseTableID),
			)
			continue
		}
		if !hasMaterializedViewID(mlog.MaterializedViewLog.DependentMViewIDs, job.TableID) {
			continue
		}
		var removed bool
		mlog.MaterializedViewLog.DependentMViewIDs, removed = removeMaterializedViewID(mlog.MaterializedViewLog.DependentMViewIDs, job.TableID)
		if removed {
			extraInfos = append(extraInfos, schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: mlog})
		}
	}
	return extraInfos, nil
}

func onAlterMaterializedViewRefresh(jobCtx *jobContext, job *model.Job, se *sess.Session) (ver int64, _ error) {
	args, err := model.GetAlterMaterializedViewRefreshArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if tblInfo.MaterializedView == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(job.SchemaName, job.TableName, "MATERIALIZED VIEW")
	}
	oldTblInfo := tblInfo.Clone()
	tblInfo.MaterializedView.RefreshMethod = args.RefreshMethod
	tblInfo.MaterializedView.RefreshStartWith = args.RefreshStartWith
	tblInfo.MaterializedView.RefreshNext = args.RefreshNext
	if args.UpdateRefreshSchedule {
		tblInfo.MaterializedView.RefreshScheduleSQLMode = args.RefreshScheduleSQLMode
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	event := notifier.NewAlterMaterializedViewRefreshEvent(tblInfo, oldTblInfo)
	event.SetMViewScheduleVersion(job.ID, ver)
	if err = asyncNotifyEvent(jobCtx, event, job, noSubJob, se); err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func onAlterMaterializedViewAttributes(jobCtx *jobContext, job *model.Job, se *sess.Session) (ver int64, _ error) {
	args, err := model.GetAlterMaterializedViewAttributesArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if tblInfo.MaterializedView == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(job.SchemaName, job.TableName, "MATERIALIZED VIEW")
	}
	oldTblInfo := tblInfo.Clone()
	tblInfo.MaterializedView.AlertWarningSec = args.AlertWarningSec
	tblInfo.MaterializedView.AlertOverdueSec = args.AlertOverdueSec
	tblInfo.MaterializedView.AlertRefreshFailed = args.AlertRefreshFailed
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if err = asyncNotifyEvent(jobCtx, notifier.NewAlterMaterializedViewAttributesEvent(tblInfo, oldTblInfo), job, noSubJob, se); err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func onAlterMaterializedViewLogPurge(jobCtx *jobContext, job *model.Job, se *sess.Session) (ver int64, _ error) {
	args, err := model.GetAlterMaterializedViewLogPurgeArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if tblInfo.MaterializedViewLog == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(job.SchemaName, job.TableName, "MATERIALIZED VIEW LOG")
	}
	oldTblInfo := tblInfo.Clone()
	tblInfo.MaterializedViewLog.PurgeMethod = args.PurgeMethod
	tblInfo.MaterializedViewLog.PurgeStartWith = args.PurgeStartWith
	tblInfo.MaterializedViewLog.PurgeNext = args.PurgeNext
	if args.UpdatePurgeSchedule {
		tblInfo.MaterializedViewLog.PurgeScheduleSQLMode = args.PurgeScheduleSQLMode
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	event := notifier.NewAlterMaterializedViewLogPurgeEvent(tblInfo, oldTblInfo)
	event.SetMViewScheduleVersion(job.ID, ver)
	if err = asyncNotifyEvent(jobCtx, event, job, noSubJob, se); err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

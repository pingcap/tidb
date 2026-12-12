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

package ddl

import (
	"context"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/intest"
	"go.uber.org/zap"
)

// updateParentJobFromProxy copies state discovered while executing a temporary
// proxy job that belongs to the durable parent rather than the SubJob. ToProxyJob
// gives each proxy a copy of the parent's ReorgMeta, and FromProxyJob does not
// copy UseCloudStorage back. Without this step, later proxies can revert to local
// sort, including after a DDL owner failover.
// This cannot reconstruct a selection made by an older binary before the field
// was copied to the parent, because neither the parent nor SubJob persists it.
func updateParentJobFromProxy(parentJob, proxyJob *model.Job) {
	parentJob.RU = proxyJob.RU
	if parentJob.ReorgMeta != nil && proxyJob.ReorgMeta != nil && proxyJob.ReorgMeta.UseCloudStorage {
		parentJob.ReorgMeta.UseCloudStorage = true
	}
}

func resolvePanickedSubJobErr(runErr, defaultErr error, fallbackErrs ...*terror.Error) error {
	if runErr != nil {
		return runErr
	}
	for _, fallbackErr := range fallbackErrs {
		if fallbackErr != nil {
			return fallbackErr
		}
	}
	return defaultErr
}

func preserveRetryableSubJobProgress(
	restored *model.Job,
	subIdx int,
	prevSnapshotVer uint64,
	postSubSnapshot model.SubJob,
	runJobErr error,
) {
	if restored.MultiSchemaInfo == nil || subIdx >= len(restored.MultiSchemaInfo.SubJobs) {
		return
	}
	dstSub := restored.MultiSchemaInfo.SubJobs[subIdx]
	if meta.ErrDDLReorgElementNotExist.Equal(runJobErr) && prevSnapshotVer != 0 && postSubSnapshot.SnapshotVer == 0 {
		// getReorgInfo clears SnapshotVer when the reorg handle must be rebuilt.
		dstSub.SnapshotVer = 0
	}
}

func discardRevertibleSubJobFailure(
	jobCtx *jobContext,
	job *model.Job,
	subIdx int,
	prevSnapshotVer uint64,
	sub *model.SubJob,
	proxyJob *model.Job,
	res runStepResult,
) (int64, error) {
	err := res.err
	if res.panicked {
		err = resolvePanickedSubJobErr(err, dbterror.ErrCancelledDDLJob, proxyJob.Error)
		// A panic in a revertible sub-job transitions the parent to rollback.
		sub.State = model.JobStateCancelling
	} else if err == nil {
		err = proxyJob.Error
	}
	failedSubErr := proxyJob.Error
	if failedSubErr == nil {
		failedSubErr = toTError(err)
	}
	postSubSnapshot := *sub
	handleRevertibleException(job, sub, failedSubErr)
	outcome := discardStepOutcome(err, func(restored, _ *model.Job) {
		if !res.panicked {
			preserveRetryableSubJobProgress(restored, subIdx, prevSnapshotVer, postSubSnapshot, res.err)
		}
		if !postSubSnapshot.IsNormal() && restored.MultiSchemaInfo != nil {
			if subIdx < len(restored.MultiSchemaInfo.SubJobs) {
				dstSub := restored.MultiSchemaInfo.SubJobs[subIdx]
				if postSubSnapshot.State == model.JobStateCancelled ||
					(postSubSnapshot.State == model.JobStateRollingback && dstSub.SchemaState != model.StateNone) {
					// Keep Rollingback when the failed sub-job already published
					// non-public metadata in an earlier step (e.g. ActionAddForeignKey
					// in StateWriteOnly, whose cancel handler rolls forward instead of
					// dropping the FK). Sub-jobs still at StateNone fall through to
					// Cancelling so convertJob2RollbackJob can cancel them directly
					// without publishing a no-op rollback schema version.
					dstSub.State = postSubSnapshot.State
				}
			}
			handleRevertibleException(restored, &model.SubJob{State: postSubSnapshot.State}, failedSubErr)
		}
	})
	outcome.panicked = res.panicked
	jobCtx.stepOutcome = outcome
	return 0, err
}

func onMultiSchemaChange(w *worker, jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	jobCtx.inInnerRunOneJobStep = true
	jobCtx.deferStorageClassTransitionStaging = false
	jobCtx.pendingStorageClassTransitions = nil
	jobCtx.sharedMultiSchemaVersion = 0
	defer func() {
		jobCtx.inInnerRunOneJobStep = false
		jobCtx.deferStorageClassTransitionStaging = false
		jobCtx.pendingStorageClassTransitions = nil
		jobCtx.sharedMultiSchemaVersion = 0
	}()
	metaMut := jobCtx.metaMut
	if job.MultiSchemaInfo.Revertible {
		// Handle the rolling back job.
		if job.IsRollingback() {
			// Rollback/cancel the sub-jobs in reverse order.
			for i := len(job.MultiSchemaInfo.SubJobs) - 1; i >= 0; i-- {
				sub := job.MultiSchemaInfo.SubJobs[i]
				if sub.IsFinished() {
					continue
				}
				proxyJob := sub.ToProxyJob(job, i)
				res := w.runOneJobStep(jobCtx, &proxyJob)
				ver = res.ver
				err = res.err
				updateParentJobFromProxy(job, &proxyJob)
				if res.panicked {
					// Keep pending rollback/cancelling work intact even past the error limit
					// so durable non-public schema changes are never abandoned.
					err = resolvePanickedSubJobErr(err, dbterror.ErrCancelledDDLJob, proxyJob.Error, job.Error)
					outcome := discardStepOutcome(err, nil)
					outcome.panicked = true
					jobCtx.stepOutcome = outcome
					return 0, err
				}
				err = handleRollbackException(err, proxyJob.Error)
				if err != nil {
					return ver, err
				}
				sub.FromProxyJob(&proxyJob, ver)
				job.ResumeReason = proxyJob.ResumeReason
				return ver, nil
			}
			// The last rollback/cancelling sub-job is done.
			job.State = model.JobStateRollbackDone
			return ver, nil
		}

		// The sub-jobs are normally running.
		// Run the first executable sub-job.
		for i, sub := range job.MultiSchemaInfo.SubJobs {
			if !sub.Revertible || sub.IsFinished() {
				// Skip the sub-jobs which related schema states
				// are in the last revertible point.
				// If a sub job is finished here, it should be a noop job.
				continue
			}
			prevSubState := sub.State
			prevSnapshotVer := sub.SnapshotVer
			proxyJob := sub.ToProxyJob(job, i)
			res := w.runOneJobStep(jobCtx, &proxyJob)
			subKeptRollback := res.outcome != nil && !res.outcome.discardWrites
			ver, err = res.ver, res.err
			updateParentJobFromProxy(job, &proxyJob)
			sub.FromProxyJob(&proxyJob, ver)
			job.ResumeReason = proxyJob.ResumeReason
			if res.panicked {
				return discardRevertibleSubJobFailure(jobCtx, job, i, prevSnapshotVer, sub, &proxyJob, res)
			}
			if promoteProxyKVDiskFullPause(job, sub, prevSubState, &proxyJob) {
				jobCtx.stepOutcome = keepStepOutcome(ver, true, nil)
				return ver, nil
			}
			handleRevertibleException(job, sub, proxyJob.Error)
			switch {
			case err == nil && !job.IsCancelled() &&
				!(proxyJob.Error != nil && sub.State == model.JobStateCancelled):
				jobCtx.stepOutcome = keepStepOutcome(ver, res.updateRawArgs || !sub.IsNormal(), nil)
			case err != nil && sub.State == model.JobStateRollingback && subKeptRollback:
				jobCtx.stepOutcome = keepStepOutcome(ver, true, nil)
			default:
				return discardRevertibleSubJobFailure(jobCtx, job, i, prevSnapshotVer, sub, &proxyJob, res)
			}
			return ver, err
		}

		// Save table info and sub-jobs for rolling back.
		var tblInfo *model.TableInfo
		tblInfo, err = GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
		if err != nil {
			return ver, err
		}

		finished := w.doAnalyzeWithoutReorg(job, tblInfo)
		if !finished {
			return updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		}

		var schemaVersionGenerated = false
		discardBatch := func(err error) (int64, error) {
			jobCtx.stepOutcome = discardStepOutcome(err, nil)
			return 0, err
		}
		diff := &model.SchemaDiff{Type: job.Type, TableID: job.TableID, SchemaID: job.SchemaID}
		SetSchemaDiffForMultiInfos(diff, collectAffectedTableInfosFromInvolving(jobCtx, job)...)
		// Execution can discover related tables absent from the submitted involving set.
		// Collect updates even from sub-jobs that skip schema version generation.
		jobCtx.multiSchemaDiff = diff
		defer func() { jobCtx.multiSchemaDiff = nil }()
		// Step the sub-jobs to the non-revertible states all at once.
		// We only generate 1 schema version for these sub-job.
		actionTypes := make([]model.ActionType, 0, len(job.MultiSchemaInfo.SubJobs))
		jobCtx.deferStorageClassTransitionStaging = true
		for i, sub := range job.MultiSchemaInfo.SubJobs {
			if sub.IsFinished() {
				continue
			}
			prevSubState := sub.State
			prevSnapshotVer := sub.SnapshotVer
			proxyJob := sub.ToProxyJob(job, i)
			if schemaVersionGenerated {
				proxyJob.MultiSchemaInfo.SkipVersion = true
			}
			res := w.runOneJobStep(jobCtx, &proxyJob)
			proxyJobVer := res.ver
			err = res.err
			failpoint.InjectCall("beforeBatchedMultiSchemaParentJobUpdate", job, &proxyJob)
			updateParentJobFromProxy(job, &proxyJob)
			failpoint.InjectCall("afterBatchedMultiSchemaParentJobUpdate", job, &proxyJob)
			if !schemaVersionGenerated && proxyJobVer != 0 {
				schemaVersionGenerated = true
				ver = proxyJobVer
				jobCtx.sharedMultiSchemaVersion = proxyJobVer
			}
			sub.FromProxyJob(&proxyJob, proxyJobVer)
			job.ResumeReason = proxyJob.ResumeReason
			if proxyJob.IsPausingOrPausedBySystemForKVDiskFull() {
				// Promoting the pause commits changes made by preceding sub-jobs,
				// so their deferred history and shared multi-table diff must be
				// committed with them.
				jobCtx.deferStorageClassTransitionStaging = false
				if err = w.flushPendingStorageClassTransitions(jobCtx); err != nil {
					return discardBatch(err)
				}
				if len(actionTypes) > 1 && ver != 0 {
					diff.Version = ver
					diff.SubActionTypes = actionTypes
					if err = metaMut.SetSchemaDiff(diff); err != nil {
						return discardBatch(err)
					}
				}
			}
			if promoteProxyKVDiskFullPause(job, sub, prevSubState, &proxyJob) {
				if ver != 0 || len(actionTypes) > 0 {
					// Earlier batch sub-jobs already committed irreversible metadata changes;
					// do not leave the parent marked revertible across the pause.
					job.MarkNonRevertible()
				}
				jobCtx.stepOutcome = keepStepOutcome(ver, true, nil)
				return ver, nil
			}
			if err != nil || proxyJob.Error != nil || res.panicked {
				return discardRevertibleSubJobFailure(jobCtx, job, i, prevSnapshotVer, sub, &proxyJob, res)
			}
			actionTypes = append(actionTypes, sub.Type)
		}
		jobCtx.deferStorageClassTransitionStaging = false
		if len(actionTypes) > 1 {
			// Publish every related table updated under the shared schema version.
			diff.Version = ver
			diff.SubActionTypes = actionTypes
			failpoint.InjectCall("beforeSetMultiSchemaDiff", job, &err)
			if err == nil {
				err = metaMut.SetSchemaDiff(diff)
			}
			if err != nil {
				return discardBatch(err)
			}
		}
		if err = w.flushPendingStorageClassTransitions(jobCtx); err != nil {
			// Staging is part of the same transaction as the TableInfo changes.
			// Outer stepSavepoint rolls the transaction and job state back so the
			// whole batch retries cleanly.
			return discardBatch(err)
		}
		// All the sub-jobs are non-revertible.
		job.MarkNonRevertible()
		return ver, err
	}
	// Run the rest non-revertible sub-jobs one by one.
	for i, sub := range job.MultiSchemaInfo.SubJobs {
		if sub.IsFinished() {
			continue
		}
		prevSubState := sub.State
		proxyJob := sub.ToProxyJob(job, i)
		res := w.runOneJobStep(jobCtx, &proxyJob)
		ver, err = res.ver, res.err
		updateParentJobFromProxy(job, &proxyJob)
		sub.FromProxyJob(&proxyJob, ver)
		job.ResumeReason = proxyJob.ResumeReason
		if res.panicked {
			// Keep irreversible roll-forward work intact even past the error limit
			// so already-committed non-public metadata is never left behind.
			err = resolvePanickedSubJobErr(err, errors.New("panic in handling DDL logic"), proxyJob.Error)
			outcome := discardStepOutcome(err, nil)
			outcome.panicked = true
			jobCtx.stepOutcome = outcome
			return 0, err
		}
		if promoteProxyKVDiskFullPause(job, sub, prevSubState, &proxyJob) {
			jobCtx.stepOutcome = keepStepOutcome(ver, true, nil)
			return ver, nil
		}
		return ver, err
	}
	return finishMultiSchemaJob(job, metaMut)
}

func collectAffectedTableInfosFromInvolving(jobCtx *jobContext, job *model.Job) []schemaIDAndTableInfo {
	is := jobCtx.infoCache.GetLatest()
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = jobCtx.ctx
	}
	seen := map[int64]struct{}{job.TableID: {}}
	infos := make([]schemaIDAndTableInfo, 0)
	for _, involving := range job.GetInvolvingSchemaInfo() {
		if involving.Database == "" || involving.Table == "" || involving.Table == model.InvolvingAll {
			continue
		}
		schema, ok := is.SchemaByName(ast.NewCIStr(involving.Database))
		if !ok {
			continue
		}
		tbl, err := is.TableByName(ctx, ast.NewCIStr(involving.Database), ast.NewCIStr(involving.Table))
		if err != nil {
			continue
		}
		if _, ok := seen[tbl.Meta().ID]; ok {
			continue
		}
		seen[tbl.Meta().ID] = struct{}{}
		infos = append(infos, schemaIDAndTableInfo{schemaID: schema.ID, tblInfo: tbl.Meta()})
	}
	return infos
}

func promoteProxyKVDiskFullPause(parentJob *model.Job, subJob *model.SubJob, prevSubState model.JobState, proxyJob *model.Job) bool {
	if !proxyJob.IsPausingOrPausedBySystemForKVDiskFull() {
		return false
	}

	// Persist the durable pause on the parent multi-schema job so the resume
	// path can use the same state machine as a single add-index job. Keep the
	// sub-job on its pre-pause state, otherwise the resumed proxy job would be
	// recreated as paused/pausing and get stuck in processJobPausingRequest.
	subJob.State = prevSubState
	parentJob.State = proxyJob.State
	parentJob.AdminOperator = proxyJob.AdminOperator
	parentJob.ClearResumeReason()
	if proxyJob.PauseReason != nil {
		parentJob.SetPauseReason(proxyJob.PauseReason.Type, proxyJob.PauseReason.Message)
	} else {
		parentJob.ClearPauseReason()
	}
	parentJob.Error = proxyJob.Error
	if parentJob.Error == nil {
		message := ""
		if parentJob.PauseReason != nil {
			message = parentJob.PauseReason.Message
		}
		parentJob.Error = toTError(dbterror.ErrDDLAutoPausedByKVDiskFull.FastGenByArgs(parentJob.ID, message))
	}
	return true
}

func handleRevertibleException(job *model.Job, subJob *model.SubJob, err *terror.Error) {
	if subJob.IsNormal() {
		return
	}
	job.State = model.JobStateRollingback
	job.Error = err
	// Flush the cancelling state and cancelled state to sub-jobs.
	for _, sub := range job.MultiSchemaInfo.SubJobs {
		switch sub.State {
		case model.JobStateRunning:
			sub.State = model.JobStateCancelling
		case model.JobStateNone, model.JobStateQueueing:
			sub.State = model.JobStateCancelled
		}
	}
}

func handleRollbackException(runJobErr error, proxyJobErr *terror.Error) error {
	if runJobErr != nil {
		// The physical errors are not recoverable during rolling back.
		// We keep retrying it.
		return runJobErr
	}
	if proxyJobErr != nil {
		if proxyJobErr.Equal(dbterror.ErrCancelledDDLJob) {
			// A cancelled DDL error is normal during rolling back.
			return nil
		}
		return proxyJobErr
	}
	return nil
}

func appendToSubJobs(m *model.MultiSchemaInfo, jobW *JobWrapper) error {
	err := fillMultiSchemaInfo(m, jobW)
	if err != nil {
		return err
	}
	m.InvolvingSchemaInfo = appendInvolvingSchemaInfo(m.InvolvingSchemaInfo, jobW.Job.InvolvingSchemaInfo...)
	var reorgTp model.ReorgType
	if jobW.ReorgMeta != nil {
		reorgTp = jobW.ReorgMeta.ReorgTp
	}
	m.SubJobs = append(m.SubJobs, &model.SubJob{
		Type:                jobW.Type,
		JobArgs:             jobW.JobArgs,
		RawArgs:             jobW.RawArgs,
		SchemaState:         jobW.SchemaState,
		SnapshotVer:         jobW.SnapshotVer,
		Revertible:          true,
		NeedReorg:           jobW.NeedReorg,
		ReorgTp:             reorgTp,
		InvolvingSchemaInfo: jobW.Job.InvolvingSchemaInfo,
	})
	return nil
}

func appendInvolvingSchemaInfo(dst []model.InvolvingSchemaInfo, src ...model.InvolvingSchemaInfo) []model.InvolvingSchemaInfo {
	for _, info := range src {
		found := false
		for i := range dst {
			if dst[i].Database != info.Database ||
				dst[i].Table != info.Table ||
				dst[i].Policy != info.Policy ||
				dst[i].ResourceGroup != info.ResourceGroup {
				continue
			}
			if dst[i].Mode == model.SharedInvolving && info.Mode == model.ExclusiveInvolving {
				dst[i].Mode = model.ExclusiveInvolving
			}
			found = true
			break
		}
		if !found {
			dst = append(dst, info)
		}
	}
	return dst
}

func fillMultiSchemaInfo(info *model.MultiSchemaInfo, job *JobWrapper) error {
	switch job.Type {
	case model.ActionAddColumn:
		args := job.JobArgs.(*model.TableColumnArgs)
		col, pos := args.Col, args.Pos
		info.AddColumns = append(info.AddColumns, col.Name)
		for colName := range col.Dependences {
			info.RelativeColumns = append(info.RelativeColumns, ast.CIStr{L: colName, O: colName})
		}
		if pos != nil && pos.Tp == ast.ColumnPositionAfter && !isDependentColumn(info, pos.RelativeColumn.Name) {
			info.PositionColumns = append(info.PositionColumns, pos.RelativeColumn.Name)
		}
	case model.ActionDropColumn:
		colName := job.JobArgs.(*model.TableColumnArgs).Col.Name
		info.DropColumns = append(info.DropColumns, colName)
	case model.ActionDropIndex, model.ActionDropPrimaryKey:
		args := job.JobArgs.(*model.ModifyIndexArgs)
		info.DropIndexes = append(info.DropIndexes, args.IndexArgs[0].IndexName)
	case model.ActionAddIndex, model.ActionAddPrimaryKey:
		args := job.JobArgs.(*model.ModifyIndexArgs)
		// This job has not been merged, len(args) should be one.
		intest.Assert(len(args.IndexArgs) == 1, "len(args.IndexArgs) != 1")
		indexArg := args.IndexArgs[0]
		info.AddIndexes = append(info.AddIndexes, indexArg.IndexName)
		for _, indexPartSpecification := range indexArg.IndexPartSpecifications {
			if job.Type == model.ActionAddIndex && isDependentColumn(info, indexPartSpecification.Column.Name) {
				continue
			}
			info.RelativeColumns = append(info.RelativeColumns, indexPartSpecification.Column.Name)
		}
		for _, c := range indexArg.HiddenCols {
			for depColName := range c.Dependences {
				info.RelativeColumns = append(info.RelativeColumns, ast.NewCIStr(depColName))
			}
		}
	case model.ActionRenameIndex:
		args := job.JobArgs.(*model.ModifyIndexArgs)
		from, to := args.GetRenameIndexes()
		info.AddIndexes = append(info.AddIndexes, from)
		info.DropIndexes = append(info.DropIndexes, to)
	case model.ActionModifyColumn:
		args := job.JobArgs.(*model.ModifyColumnArgs)
		newCol, oldColName, pos := args.Column, args.OldColumnName, args.Position
		if newCol.Name.L != oldColName.L {
			info.AddColumns = append(info.AddColumns, newCol.Name)
			info.DropColumns = append(info.DropColumns, oldColName)
		} else {
			info.ModifyColumns = append(info.ModifyColumns, newCol.Name)
		}
		if pos != nil && pos.Tp == ast.ColumnPositionAfter {
			info.PositionColumns = append(info.PositionColumns, pos.RelativeColumn.Name)
		}
	case model.ActionSetDefaultValue:
		args := job.JobArgs.(*model.SetDefaultValueArgs)
		col := args.Col
		info.ModifyColumns = append(info.ModifyColumns, col.Name)
	case model.ActionAlterIndexVisibility:
		idxName := job.JobArgs.(*model.AlterIndexVisibilityArgs).IndexName
		info.AlterIndexes = append(info.AlterIndexes, idxName)
	case model.ActionRebaseAutoID, model.ActionModifyTableComment, model.ActionModifyTableCharsetAndCollate, model.ActionModifyEngineAttribute:
	case model.ActionAddForeignKey:
		fkInfo := job.JobArgs.(*model.AddForeignKeyArgs).FkInfo
		info.AddForeignKeys = append(info.AddForeignKeys, model.AddForeignKeyInfo{
			Name: fkInfo.Name,
			Cols: fkInfo.Cols,
		})
	case model.ActionDropForeignKey:
		// there is nothing to verify for `DROP FOREIGN KEY`
	default:
		return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs(job.Type.String())
	}
	return nil
}

// isDependentColumn reports whether a column reference of an added column or
// index is a dependency on another clause of the statement. Such references are
// validated against MultiSchemaDependency.TableInfo while building the clause.
func isDependentColumn(info *model.MultiSchemaInfo, name ast.CIStr) bool {
	return info.Dependency != nil && info.Dependency.IsDependentColumn(name)
}

func checkOperateSameColAndIdx(info *model.MultiSchemaInfo) error {
	modifyCols := make(map[string]struct{})
	modifyIdx := make(map[string]struct{})

	checkColumns := func(colNames []ast.CIStr, addToModifyCols bool) error {
		for _, colName := range colNames {
			name := colName.L
			if _, ok := modifyCols[name]; ok {
				return dbterror.ErrOperateSameColumn.GenWithStackByArgs(name)
			}
			if addToModifyCols {
				modifyCols[name] = struct{}{}
			}
		}
		return nil
	}

	checkIndexes := func(idxNames []ast.CIStr, addToModifyIdx bool) error {
		for _, idxName := range idxNames {
			name := idxName.L
			if _, ok := modifyIdx[name]; ok {
				return dbterror.ErrOperateSameIndex.GenWithStackByArgs(name)
			}
			if addToModifyIdx {
				modifyIdx[name] = struct{}{}
			}
		}
		return nil
	}

	if err := checkColumns(info.AddColumns, true); err != nil {
		return err
	}
	if err := checkColumns(info.DropColumns, true); err != nil {
		return err
	}
	if err := checkColumns(info.PositionColumns, false); err != nil {
		return err
	}
	if err := checkColumns(info.ModifyColumns, true); err != nil {
		return err
	}
	if err := checkColumns(info.RelativeColumns, false); err != nil {
		return err
	}

	if err := checkIndexes(info.AddIndexes, true); err != nil {
		return err
	}
	if err := checkIndexes(info.DropIndexes, true); err != nil {
		return err
	}
	return checkIndexes(info.AlterIndexes, true)
}

func getMultiSchemaDependency(ctx sessionctx.Context) *model.MultiSchemaDependency {
	if info := ctx.GetSessionVars().StmtCtx.MultiSchemaInfo; info != nil {
		return info.Dependency
	}
	return nil
}

func isAddSecondaryIndexSpec(spec *ast.AlterTableSpec) bool {
	if spec.Tp != ast.AlterTableAddConstraint {
		return false
	}
	switch spec.Constraint.Tp {
	case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqIndex, ast.ConstraintUniqKey:
		return true
	}
	return false
}

// buildMultiSchemaDependency returns nil if no index definition or AFTER
// position refers to a column added or renamed by the same statement, so such
// statements are built exactly as before. A name already in the table is not a
// new name, which keeps every statement accepted before on the old path.
//
// Otherwise the returned state follows MySQL: renames and drops of existing
// columns take effect first, AFTER sees the columns added by earlier clauses,
// and index definitions see the final columns.
func buildMultiSchemaDependency(tblInfo *model.TableInfo, specs []*ast.AlterTableSpec) (*model.MultiSchemaDependency, error) {
	newNames := make(map[string]struct{})
	addNewName := func(name ast.CIStr) {
		if model.FindColumnInfo(tblInfo.Columns, name.L) == nil {
			newNames[name.L] = struct{}{}
		}
	}
	for _, spec := range specs {
		switch spec.Tp {
		case ast.AlterTableAddColumns:
			for _, col := range spec.NewColumns {
				addNewName(col.Name.Name)
			}
		case ast.AlterTableRenameColumn:
			addNewName(spec.NewColumnName.Name)
		}
	}
	refersNewName := func(name *ast.ColumnName) bool {
		if name == nil {
			return false
		}
		_, ok := newNames[name.Name.L]
		return ok
	}
	dependent := false
	for _, spec := range specs {
		if spec.Tp == ast.AlterTableAddColumns && spec.Position != nil &&
			spec.Position.Tp == ast.ColumnPositionAfter && refersNewName(spec.Position.RelativeColumn) {
			dependent = true
		}
		if isAddSecondaryIndexSpec(spec) {
			for _, key := range spec.Constraint.Keys {
				if refersNewName(key.Column) {
					dependent = true
				}
			}
		}
	}
	if !dependent {
		return nil, nil
	}
	for _, spec := range specs {
		if err := checkSpecSupportedWithDependency(spec); err != nil {
			return nil, err
		}
	}

	dep := &model.MultiSchemaDependency{
		TableInfo:      tblInfo.Clone(),
		AddedColumns:   make(map[string]struct{}),
		RenamedColumns: make(map[string]ast.CIStr),
	}
	for _, spec := range specs {
		switch spec.Tp {
		case ast.AlterTableRenameColumn:
			newName := spec.NewColumnName.Name
			col := model.FindColumnInfo(dep.TableInfo.Columns, spec.OldColumnName.Name.L)
			// Invalid renames are reported by RenameColumn.
			if col == nil || col.Name.L == newName.L {
				continue
			}
			dep.RenamedColumns[newName.L] = col.Name
			renameColumnTo(col, dep.TableInfo.Indices, newName)
		case ast.AlterTableDropColumn:
			col := model.FindColumnInfo(dep.TableInfo.Columns, spec.OldColumnName.Name.L)
			if col == nil {
				continue
			}
			dep.TableInfo.MoveColumnInfo(col.Offset, len(dep.TableInfo.Columns)-1)
			dep.TableInfo.Columns = dep.TableInfo.Columns[:len(dep.TableInfo.Columns)-1]
		case ast.AlterTableAddColumns:
			for _, col := range spec.NewColumns {
				if _, ok := newNames[col.Name.Name.L]; ok {
					dep.AddedColumns[col.Name.Name.L] = struct{}{}
				}
			}
		}
	}
	return dep, nil
}

// checkSpecSupportedWithDependency limits dependent statements to the clauses
// whose execution by the DDL owner has been verified.
func checkSpecSupportedWithDependency(spec *ast.AlterTableSpec) error {
	const suffix = " mixed with references to added or renamed columns"
	switch spec.Tp {
	case ast.AlterTableRenameColumn, ast.AlterTableDropColumn, ast.AlterTableDropIndex:
		return nil
	case ast.AlterTableAddColumns:
		for _, col := range spec.NewColumns {
			for _, opt := range col.Options {
				if opt.Tp == ast.ColumnOptionGenerated || opt.Tp == ast.ColumnOptionCheck {
					return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("generated or check column" + suffix)
				}
			}
		}
		return nil
	case ast.AlterTableAddConstraint:
		if !isAddSecondaryIndexSpec(spec) {
			break
		}
		for _, key := range spec.Constraint.Keys {
			if key.Expr != nil {
				return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("expression index" + suffix)
			}
		}
		if opt := spec.Constraint.Option; opt != nil && (opt.Condition != nil || opt.Global || opt.Tp == ast.IndexTypeHypo) {
			return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("partial, global or hypothetical index" + suffix)
		}
		return nil
	}
	return dbterror.ErrRunMultiSchemaChanges.FastGenByArgs("clauses other than ADD/DROP/RENAME COLUMN and ADD/DROP INDEX" + suffix)
}

// moveAddIndexSpecsToEnd builds index clauses after the column clauses, since
// index definitions refer to the final columns.
func moveAddIndexSpecsToEnd(specs []*ast.AlterTableSpec) []*ast.AlterTableSpec {
	res := make([]*ast.AlterTableSpec, 0, len(specs))
	var indexSpecs []*ast.AlterTableSpec
	for _, spec := range specs {
		if isAddSecondaryIndexSpec(spec) {
			indexSpecs = append(indexSpecs, spec)
		} else {
			res = append(res, spec)
		}
	}
	return append(res, indexSpecs...)
}

// addColumnToDependency adds a column built by ADD COLUMN to the statement-local table.
func addColumnToDependency(dep *model.MultiSchemaDependency, col *model.ColumnInfo, pos *ast.ColumnPosition) error {
	tblInfo := dep.TableInfo
	colInfo := col.Clone()
	colInfo.ID = AllocateColumnID(tblInfo)
	colInfo.State = model.StatePublic
	colInfo.Offset = len(tblInfo.Columns)
	tblInfo.Columns = append(tblInfo.Columns, colInfo)
	offset, err := LocateOffsetToMove(colInfo.Offset, pos, tblInfo)
	if err != nil {
		return errors.Trace(err)
	}
	tblInfo.MoveColumnInfo(colInfo.Offset, offset)
	return nil
}

// resolvePositionOldName returns the position with the column name the DDL
// owner sees when the added column is made public.
func resolvePositionOldName(dep *model.MultiSchemaDependency, pos *ast.ColumnPosition) *ast.ColumnPosition {
	if pos == nil || pos.Tp != ast.ColumnPositionAfter {
		return pos
	}
	oldName := dep.ResolveOldName(pos.RelativeColumn.Name)
	if oldName.L == pos.RelativeColumn.Name.L {
		return pos
	}
	return &ast.ColumnPosition{Tp: pos.Tp, RelativeColumn: &ast.ColumnName{Name: oldName}}
}

// resolveIndexPartOldNames returns the index parts with the column names the
// DDL owner sees while building the index.
func resolveIndexPartOldNames(dep *model.MultiSchemaDependency, parts []*ast.IndexPartSpecification) []*ast.IndexPartSpecification {
	res := make([]*ast.IndexPartSpecification, 0, len(parts))
	for _, part := range parts {
		oldName := dep.ResolveOldName(part.Column.Name)
		if oldName.L == part.Column.Name.L {
			res = append(res, part)
			continue
		}
		newPart := *part
		newPart.Column = &ast.ColumnName{Name: oldName}
		res = append(res, &newPart)
	}
	return res
}

// moveRenameColumnSubJobsToEnd makes renames the last sub-jobs, so every other
// sub-job sees only old column names during its whole life. The rename then
// updates the column names in all indexes, including the ones being added.
// With dependencies, RENAME COLUMN is the only source of ActionModifyColumn.
func moveRenameColumnSubJobsToEnd(info *model.MultiSchemaInfo) {
	res := make([]*model.SubJob, 0, len(info.SubJobs))
	var renames []*model.SubJob
	for _, sub := range info.SubJobs {
		if sub.Type == model.ActionModifyColumn {
			renames = append(renames, sub)
		} else {
			res = append(res, sub)
		}
	}
	info.SubJobs = append(res, renames...)
}

// buildIndexReplacements finds the added indexes that take the name of an index
// dropped or renamed away by the same statement. Such an index is built under a
// temporary name and takes the name when it becomes public, which needs DDL
// owners that know IndexArg.PublicName, so it is enabled only when all TiDB
// instances support it.
func buildIndexReplacements(tblInfo *model.TableInfo, specs []*ast.AlterTableSpec) map[string]ast.CIStr {
	if !model.GetIndexReplaceSupported() || model.GetJobVerInUse() != model.JobVersion2 {
		return nil
	}
	freed := make(map[string]int)
	adds := make(map[string][]*ast.AlterTableSpec)
	for _, spec := range specs {
		switch spec.Tp {
		case ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			// Modify column also renames indexes to temporary and removing names.
			return nil
		case ast.AlterTableDropIndex:
			freed[strings.ToLower(spec.Name)]++
		case ast.AlterTableRenameIndex:
			if spec.FromKey.L != spec.ToKey.L {
				freed[spec.FromKey.L]++
			}
		case ast.AlterTableAddConstraint:
			if spec.Constraint.Tp == ast.ConstraintForeignKey {
				// Foreign keys rely on the order of added indexes, see mergeAddIndex.
				return nil
			}
			if isAddSecondaryIndexSpec(spec) && spec.Constraint.Name != "" && !spec.Constraint.IfNotExists {
				name := strings.ToLower(spec.Constraint.Name)
				adds[name] = append(adds[name], spec)
			}
		}
	}
	var res map[string]ast.CIStr
	for name, addSpecs := range adds {
		if freed[name] != 1 || len(addSpecs) != 1 || !isPlainIndexConstraint(addSpecs[0].Constraint) {
			continue
		}
		oldIdx := tblInfo.FindIndexByName(name)
		if oldIdx == nil || !isPlainIndex(tblInfo, oldIdx) {
			continue
		}
		if res == nil {
			res = make(map[string]ast.CIStr)
		}
		res[name] = ast.NewCIStr(model.GenUniqueChangingIndexName(tblInfo, oldIdx))
	}
	return res
}

func isPlainIndexConstraint(constr *ast.Constraint) bool {
	for _, key := range constr.Keys {
		if key.Expr != nil {
			return false
		}
	}
	opt := constr.Option
	return opt == nil || (opt.Condition == nil && !opt.Global && opt.Tp != ast.IndexTypeHypo)
}

func isPlainIndex(tblInfo *model.TableInfo, idx *model.IndexInfo) bool {
	if idx.State != model.StatePublic || idx.Primary || idx.Global || idx.MVIndex ||
		idx.VectorInfo != nil || idx.InvertedInfo != nil || idx.FullTextInfo != nil ||
		idx.ConditionExprString != "" || idx.IsChanging() || idx.IsRemoving() {
		return false
	}
	for _, col := range idx.Columns {
		if col.UseChangingType || tblInfo.Columns[col.Offset].Hidden {
			return false
		}
	}
	return true
}

func getIndexReplacement(ctx sessionctx.Context, name ast.CIStr) (ast.CIStr, bool) {
	if info := ctx.GetSessionVars().StmtCtx.MultiSchemaInfo; info != nil {
		tempName, ok := info.IndexReplacements[name.L]
		return tempName, ok
	}
	return ast.CIStr{}, false
}

// moveIndexReplacingSubJobsToEnd makes the added indexes taking a replaced
// name the last sub-jobs, so the replaced index gives up the name before in
// the step making all sub-jobs public.
func moveIndexReplacingSubJobsToEnd(info *model.MultiSchemaInfo) {
	res := make([]*model.SubJob, 0, len(info.SubJobs))
	var replacing []*model.SubJob
	for _, sub := range info.SubJobs {
		if sub.Type == model.ActionAddIndex && slices.ContainsFunc(sub.JobArgs.(*model.ModifyIndexArgs).IndexArgs,
			func(arg *model.IndexArg) bool { return arg.PublicName.L != "" }) {
			replacing = append(replacing, sub)
		} else {
			res = append(res, sub)
		}
	}
	info.SubJobs = append(res, replacing...)
}

// skipRecreatingIdenticalIndexes removes "DROP INDEX x, ADD INDEX x(...)" pairs
// that would re-create x with exactly the same definition, since the result
// is the same index. ADD INDEX IF NOT EXISTS is excluded because such a
// statement is accepted before and only drops the index.
func skipRecreatingIdenticalIndexes(sctx sessionctx.Context, tblInfo *model.TableInfo, specs []*ast.AlterTableSpec) []*ast.AlterTableSpec {
	drops := make(map[string][]*ast.AlterTableSpec)
	adds := make(map[string][]*ast.AlterTableSpec)
	for _, spec := range specs {
		if spec.Tp == ast.AlterTableDropIndex {
			name := strings.ToLower(spec.Name)
			drops[name] = append(drops[name], spec)
		} else if isAddSecondaryIndexSpec(spec) && spec.Constraint.Name != "" && !spec.Constraint.IfNotExists {
			name := strings.ToLower(spec.Constraint.Name)
			adds[name] = append(adds[name], spec)
		}
	}
	skipped := make(map[*ast.AlterTableSpec]struct{})
	for name, dropSpecs := range drops {
		if len(dropSpecs) != 1 || len(adds[name]) != 1 {
			continue
		}
		idx := tblInfo.FindIndexByName(name)
		if idx == nil || !isIdenticalIndex(sctx, tblInfo, idx, adds[name][0].Constraint) {
			continue
		}
		skipped[dropSpecs[0]] = struct{}{}
		skipped[adds[name][0]] = struct{}{}
		sctx.GetSessionVars().StmtCtx.AppendNote(errors.NewNoStackErrorf(
			"index '%s' is dropped and added with the same definition, skip both", idx.Name.O))
	}
	if len(skipped) == 0 {
		return specs
	}
	res := make([]*ast.AlterTableSpec, 0, len(specs)-len(skipped))
	for _, spec := range specs {
		if _, ok := skipped[spec]; !ok {
			res = append(res, spec)
		}
	}
	return res
}

// isIdenticalIndex only considers plain secondary indexes, anything else is
// treated as different.
func isIdenticalIndex(sctx sessionctx.Context, tblInfo *model.TableInfo, idx *model.IndexInfo, constr *ast.Constraint) bool {
	if idx.State != model.StatePublic || idx.Primary || idx.Global || idx.MVIndex ||
		idx.VectorInfo != nil || idx.InvertedInfo != nil || idx.FullTextInfo != nil ||
		idx.ConditionExprString != "" || len(idx.AffectColumn) > 0 || idx.RegionSplitPolicy != nil {
		return false
	}
	for _, col := range idx.Columns {
		if col.UseChangingType || tblInfo.Columns[col.Offset].Hidden {
			return false
		}
	}
	for _, key := range constr.Keys {
		if key.Expr != nil {
			return false
		}
	}
	if opt := constr.Option; opt != nil && (opt.Condition != nil || opt.Global || opt.SplitOpt != nil ||
		opt.AutoPreSplit || opt.Tp == ast.IndexTypeHypo || opt.SecondaryEngineAttr != "" || opt.AddColumnarReplicaOnDemand != 0) {
		return false
	}
	unique := constr.Tp != ast.ConstraintKey && constr.Tp != ast.ConstraintIndex
	newIdx, err := BuildIndexInfo(NewMetaBuildContextWithSctx(sctx), tblInfo, idx.Name, false, unique,
		model.ColumnarIndexTypeNA, constr.Keys, nil, constr.Option, model.StatePublic)
	if err != nil {
		return false
	}
	if newIdx.Unique != idx.Unique || newIdx.Invisible != idx.Invisible || newIdx.Comment != idx.Comment ||
		newIdx.Tp != idx.Tp || newIdx.MVIndex || len(newIdx.Columns) != len(idx.Columns) {
		return false
	}
	for i, col := range idx.Columns {
		if newIdx.Columns[i].Name.L != col.Name.L || newIdx.Columns[i].Length != col.Length {
			return false
		}
	}
	return true
}

func mergeAddIndex(info *model.MultiSchemaInfo) {
	var mergedSubJob *model.SubJob
	var mergeCnt int
	for _, subJob := range info.SubJobs {
		if subJob.Type == model.ActionAddForeignKey {
			// Foreign key requires the order of adding indexes is unchanged.
			return
		}
		if subJob.Type == model.ActionAddIndex {
			mergeCnt++
			if mergedSubJob == nil {
				mergedSubJob = subJob.Clone()
				mergedSubJob.RawArgs = nil
			}
		}
	}

	if mergeCnt <= 1 {
		// No multiple add index jobs in this multi-schema change.
		return
	}

	newSubJobs := make([]*model.SubJob, 0, len(info.SubJobs))
	newAddIndexesArgs := &model.ModifyIndexArgs{OpType: model.OpAddIndex}

	for _, subJob := range info.SubJobs {
		if subJob.Type == model.ActionAddIndex {
			args := subJob.JobArgs.(*model.ModifyIndexArgs)
			newAddIndexesArgs.IndexArgs = append(newAddIndexesArgs.IndexArgs, args.IndexArgs...)
		} else {
			newSubJobs = append(newSubJobs, subJob)
		}
	}

	// place the merged add index job at the end of the sub-jobs.
	mergedSubJob.JobArgs = newAddIndexesArgs
	newSubJobs = append(newSubJobs, mergedSubJob)
	info.SubJobs = newSubJobs
}

// checkNeedAnalyze check if the job need analyze.
func checkNeedAnalyze(job *model.Job, tblInfo *model.TableInfo) bool {
	analyzeVer := vardef.DefTiDBAnalyzeVersion
	if val, ok := job.GetSystemVars(vardef.TiDBAnalyzeVersion); ok {
		analyzeVer = variable.TidbOptInt(val, analyzeVer)
	}
	enableDDLAnalyze := vardef.DefTiDBEnableDDLAnalyze
	if val, ok := job.GetSystemVars(vardef.TiDBEnableDDLAnalyze); ok {
		enableDDLAnalyze = variable.TiDBOptOn(val)
	}
	hasPartition := tblInfo.GetPartitionInfo() != nil
	if !enableDDLAnalyze || hasPartition || analyzeVer != 2 {
		logutil.DDLLogger().Info("skip analyze",
			zap.Bool("tidb_stats_update_during_ddl", enableDDLAnalyze),
			zap.Bool("is partitioned table", hasPartition),
			zap.Int("tidb_analyze_version", analyzeVer))
		return false
	}

	// If we reach here, it means all the reorg work has been done, either after
	// MODIFY COLUMN or ADD INDEX. So we can just check the index state to decide
	// whether there are new indexes added.
	for _, idx := range tblInfo.Indices {
		if idx.State == model.StateWriteReorganization {
			return true
		}
	}
	return false
}

func checkOperateDropIndexUseByForeignKey(info *model.MultiSchemaInfo, t table.Table) error {
	var remainIndexes, droppingIndexes []*model.IndexInfo
	tbInfo := t.Meta()
	for _, idx := range tbInfo.Indices {
		dropping := false
		for _, name := range info.DropIndexes {
			if name.L == idx.Name.L {
				dropping = true
				break
			}
		}
		if dropping {
			droppingIndexes = append(droppingIndexes, idx)
		} else {
			remainIndexes = append(remainIndexes, idx)
		}
	}

	for _, fk := range info.AddForeignKeys {
		if droppingIdx := model.FindIndexByColumnsForForeignKey(tbInfo, droppingIndexes, fk.Cols...); droppingIdx != nil && model.FindIndexByColumnsForForeignKey(tbInfo, remainIndexes, fk.Cols...) == nil {
			return dbterror.ErrDropIndexNeededInForeignKey.GenWithStackByArgs(droppingIdx.Name)
		}
	}
	return nil
}

func buildEffectiveBaseTableInfoForMViewMinMaxIndexConstraints(baseTableInfo *model.TableInfo, info *model.MultiSchemaInfo) *model.TableInfo {
	effectiveBaseTableInfo := baseTableInfo.Clone()
	for _, subJob := range info.SubJobs {
		switch subJob.Type {
		case model.ActionAddIndex, model.ActionAddPrimaryKey:
			args := subJob.JobArgs.(*model.ModifyIndexArgs)
			for _, idxArg := range args.IndexArgs {
				idxInfo := &model.IndexInfo{Name: idxArg.IndexName, State: model.StatePublic}
				if idxArg.IndexOption != nil && idxArg.IndexOption.Visibility == ast.IndexVisibilityInvisible {
					idxInfo.Invisible = true
				}
				for _, spec := range idxArg.IndexPartSpecifications {
					if spec == nil || spec.Column == nil || spec.Expr != nil {
						idxInfo = nil
						break
					}
					colInfo := model.FindColumnInfo(effectiveBaseTableInfo.Columns, spec.Column.Name.L)
					if colInfo == nil {
						idxInfo = nil
						break
					}
					idxInfo.Columns = append(idxInfo.Columns, &model.IndexColumn{Name: spec.Column.Name, Offset: colInfo.Offset, Length: spec.Length})
				}
				if idxInfo != nil {
					effectiveBaseTableInfo.Indices = append(effectiveBaseTableInfo.Indices, idxInfo)
				}
			}
		case model.ActionDropIndex, model.ActionDropPrimaryKey:
			args := subJob.JobArgs.(*model.ModifyIndexArgs)
			for _, idxArg := range args.IndexArgs {
				filtered := effectiveBaseTableInfo.Indices[:0]
				for _, idx := range effectiveBaseTableInfo.Indices {
					if idx.Name.L != idxArg.IndexName.L {
						filtered = append(filtered, idx)
					}
				}
				effectiveBaseTableInfo.Indices = filtered
			}
			if subJob.Type == model.ActionDropPrimaryKey {
				effectiveBaseTableInfo.PKIsHandle = false
			}
		case model.ActionRenameIndex:
			args := subJob.JobArgs.(*model.ModifyIndexArgs)
			from, to := args.GetRenameIndexes()
			if idxInfo := effectiveBaseTableInfo.FindIndexByName(from.L); idxInfo != nil {
				idxInfo.Name = to
			}
		case model.ActionAlterIndexVisibility:
			args := subJob.JobArgs.(*model.AlterIndexVisibilityArgs)
			if idxInfo := effectiveBaseTableInfo.FindIndexByName(args.IndexName.L); idxInfo != nil {
				idxInfo.Invisible = args.Invisible
			}
		}
	}
	return effectiveBaseTableInfo
}

func checkOperateBaseTableDependentMViewMinMaxIndexConstraints(
	is infoschema.InfoSchema,
	sctx sessionctx.Context,
	schemaName ast.CIStr,
	t table.Table,
	info *model.MultiSchemaInfo,
) error {
	baseTableInfo := t.Meta()
	if baseTableInfo.MaterializedViewBase == nil || len(baseTableInfo.MaterializedViewBase.MViewIDs) == 0 {
		return nil
	}

	hasDestructiveIndexChange := false
	for _, subJob := range info.SubJobs {
		switch subJob.Type {
		case model.ActionDropIndex, model.ActionDropPrimaryKey:
			hasDestructiveIndexChange = true
		case model.ActionAlterIndexVisibility:
			if subJob.JobArgs.(*model.AlterIndexVisibilityArgs).Invisible {
				hasDestructiveIndexChange = true
			}
		}
		if hasDestructiveIndexChange {
			break
		}
	}
	if !hasDestructiveIndexChange {
		return nil
	}

	effectiveBaseTableInfo := buildEffectiveBaseTableInfoForMViewMinMaxIndexConstraints(baseTableInfo, info)
	for _, subJob := range info.SubJobs {
		switch subJob.Type {
		case model.ActionDropIndex, model.ActionDropPrimaryKey:
			args := subJob.JobArgs.(*model.ModifyIndexArgs)
			for _, idxArg := range args.IndexArgs {
				if err := checkBaseTableDependentMViewMinMaxIndexConstraintsWithEffectiveTable(
					context.Background(), is, sctx, schemaName, baseTableInfo, effectiveBaseTableInfo,
					ast.CIStr{}, idxArg.IndexName, "DROP INDEX",
				); err != nil {
					return err
				}
			}
		case model.ActionAlterIndexVisibility:
			args := subJob.JobArgs.(*model.AlterIndexVisibilityArgs)
			if !args.Invisible {
				continue
			}
			if err := checkBaseTableDependentMViewMinMaxIndexConstraintsWithEffectiveTable(
				context.Background(), is, sctx, schemaName, baseTableInfo, effectiveBaseTableInfo,
				ast.CIStr{}, args.IndexName, "ALTER INDEX INVISIBLE",
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkMultiSchemaInfo(
	info *model.MultiSchemaInfo,
	t table.Table,
	is infoschema.InfoSchema,
	sctx sessionctx.Context,
	schemaName ast.CIStr,
) error {
	err := checkOperateSameColAndIdx(info)
	if err != nil {
		return err
	}

	err = checkVisibleColumnCnt(t, len(info.AddColumns), len(info.DropColumns))
	if err != nil {
		return err
	}

	err = checkOperateDropIndexUseByForeignKey(info, t)
	if err != nil {
		return err
	}

	if err := checkOperateBaseTableDependentMViewMinMaxIndexConstraints(is, sctx, schemaName, t, info); err != nil {
		return err
	}

	return checkAddColumnTooManyColumns(len(t.Cols()) + len(info.AddColumns) - len(info.DropColumns))
}

func appendMultiChangeWarningsToOwnerCtx(ctx sessionctx.Context, job *model.Job) {
	if job.MultiSchemaInfo == nil || job.Type != model.ActionMultiSchemaChange {
		return
	}
	for _, sub := range job.MultiSchemaInfo.SubJobs {
		if sub.Warning != nil {
			ctx.GetSessionVars().StmtCtx.AppendNote(sub.Warning)
		}
	}
}

// rollingBackMultiSchemaChange updates a multi-schema change job
// from cancelling state to rollingback state.
func rollingBackMultiSchemaChange(job *model.Job) error {
	if !job.MultiSchemaInfo.Revertible {
		// Cannot rolling back because the jobs are non-revertible.
		// Resume the job state to running.
		job.State = model.JobStateRunning
		return nil
	}
	// Mark all the jobs to cancelling.
	for _, sub := range job.MultiSchemaInfo.SubJobs {
		switch sub.State {
		case model.JobStateRunning:
			sub.State = model.JobStateCancelling
		case model.JobStateNone, model.JobStateQueueing:
			sub.State = model.JobStateCancelled
		}
	}
	job.State = model.JobStateRollingback
	return dbterror.ErrCancelledDDLJob
}

func finishMultiSchemaJob(job *model.Job, t *meta.Mutator) (ver int64, err error) {
	for _, sub := range job.MultiSchemaInfo.SubJobs {
		if ver < sub.SchemaVer {
			ver = sub.SchemaVer
		}
	}
	tblInfo, err := t.GetTable(job.SchemaID, job.TableID)
	if err != nil {
		return 0, err
	}
	job.FinishTableJob(model.JobStateDone, model.StateNone, ver, tblInfo)
	return 0, err
}

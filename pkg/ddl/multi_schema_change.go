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

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	parser_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/dbterror"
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
			handleRevertibleException(restored, &model.SubJob{State: postSubSnapshot.State}, failedSubErr)
		}
	})
	outcome.panicked = res.panicked
	jobCtx.stepOutcome = outcome
	return 0, err
}

// recheckConvertCharsetWithForeignKeys repeats the foreign key check of CONVERT TO when the job
// starts. Another session can add a foreign key that references the table after the statement is
// planned, which does not change the revision of this table. It cannot do so while the job runs,
// because both jobs involve this table.
func recheckConvertCharsetWithForeignKeys(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo) error {
	for i, sub := range job.MultiSchemaInfo.SubJobs {
		if sub.Type != model.ActionModifyTableCharsetAndCollate {
			continue
		}
		proxyJob := sub.ToProxyJob(job, i)
		args, err := model.GetModifyTableCharsetAndCollateArgs(&proxyJob)
		if err != nil {
			return err
		}
		return checkConvertCharsetWithForeignKeys(jobCtx.infoCache.GetLatest(), job.SchemaName, tblInfo,
			args.ToCharset, args.ToCollate, job.MultiSchemaInfo.CollationFKCheck, false)
	}
	return nil
}

func stageMultiSchemaSubJob(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
	spec, ok := lookupActionSpec(job.Type)
	if !ok || spec.mscStep == nil {
		job.State = model.JobStateCancelled
		return 0, dbterror.ErrInvalidDDLJob.GenWithStack("unsupported multi-schema action %v", job.Type)
	}
	return spec.mscStep(w, jobCtx, job)
}

// Defer metadata changes to the next runStep.
func deferToCommit(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	job.MarkNonRevertible()
	return 0, nil
}

func deferAfterCheck(fn mscPrecheckFunc) actionStepFunc {
	return func(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
		done, err := fn(w, jobCtx, job)
		if err != nil {
			return 0, err
		}
		if done {
			// Finish no-op prechecks and clear JobStateCancelled set before IF EXISTS handling.
			job.State = model.JobStateDone
		} else {
			job.MarkNonRevertible()
			failpoint.InjectCall("afterMultiSchemaPrecheck", job, &err)
		}
		return 0, err
	}
}

func stageToWriteReorg(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
	// An older owner may have persisted this state before marking the boundary.
	if job.SchemaState == model.StateWriteReorganization {
		job.MarkNonRevertible()
		return 0, nil
	}
	ver, err := getActionSpecs()[job.Type].runStep(w, jobCtx, job)
	if err == nil && job.SchemaState == model.StateWriteReorganization {
		job.MarkNonRevertible()
	}
	return ver, err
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
	if info := job.MultiSchemaInfo; info.CollationSourceID != 0 && !job.IsRollingback() {
		tbl, err := GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
		if err != nil {
			return 0, err
		}
		if tbl.ID != info.CollationSourceID || tbl.Revision != info.CollationSourceRevision {
			job.State = model.JobStateCancelled
			return 0, dbterror.ErrRunMultiSchemaChanges.GenWithStack("Table definition changed before collation conversion; retry the ALTER TABLE")
		}
		if err = recheckConvertCharsetWithForeignKeys(jobCtx, job, tbl); err != nil {
			job.State = model.JobStateCancelled
			return 0, errors.Trace(err)
		}
		info.CollationSourceID = 0
		info.CollationSourceRevision = 0
	}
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

func collectSubJob(m *model.MultiSchemaInfo, jobW *JobWrapper) {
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

	newSubJobs := make([]*model.SubJob, 0, len(info.SubJobs)-mergeCnt+1)
	args := &model.ModifyIndexArgs{OpType: model.OpAddIndex}
	mergedSubJob.JobArgs = args
	for _, subJob := range info.SubJobs {
		if subJob.Type == model.ActionAddIndex {
			args.IndexArgs = append(args.IndexArgs, subJob.JobArgs.(*model.ModifyIndexArgs).IndexArgs...)
			mergeCnt--
			continue
		}
		// Keep the merged index last unless a dependent rename must follow it.
		if mergeCnt == 0 && subJob.Type == model.ActionModifyColumn && mergedSubJob != nil {
			newSubJobs = append(newSubJobs, mergedSubJob)
			mergedSubJob = nil
		}
		newSubJobs = append(newSubJobs, subJob)
	}
	if mergedSubJob != nil {
		newSubJobs = append(newSubJobs, mergedSubJob)
	}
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

func checkMViewMinMaxIndexes(
	is infoschema.InfoSchema,
	sctx sessionctx.Context,
	schemaName ast.CIStr,
	baseTableInfo, effectiveBaseTableInfo *model.TableInfo,
	info *model.MultiSchemaInfo,
) error {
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

// checkFKCollationsAfterSubJobs applies the column changes and foreign key drops of all sub-jobs
// and checks that the remaining and the added foreign keys of the table still have matching
// charsets and collations.
func checkFKCollationsAfterSubJobs(info *model.MultiSchemaInfo, is infoschema.InfoSchema, tblInfo *model.TableInfo, dbName string, fkCheck bool) error {
	newCols := make(map[string]*model.ColumnInfo)
	droppedFKs := make(map[string]struct{})
	var addedFKs []*model.FKInfo
	for _, sub := range info.SubJobs {
		switch sub.Type {
		case model.ActionDropForeignKey:
			if args, ok := sub.JobArgs.(*model.DropForeignKeyArgs); ok {
				droppedFKs[args.FkName.L] = struct{}{}
			}
		case model.ActionAddForeignKey:
			if args, ok := sub.JobArgs.(*model.AddForeignKeyArgs); ok && args.FkInfo != nil {
				addedFKs = append(addedFKs, args.FkInfo)
			}
		case model.ActionModifyColumn:
			args, ok := sub.JobArgs.(*model.ModifyColumnArgs)
			if !ok || args.Column == nil {
				continue
			}
			newCols[args.OldColumnName.L] = args.Column
		case model.ActionModifyTableCharsetAndCollate:
			args, ok := sub.JobArgs.(*model.ModifyTableCharsetAndCollateArgs)
			if !ok || !args.NeedsOverwriteCols {
				continue
			}
			for _, col := range tblInfo.Columns {
				name := col.Name.L
				if newCol, ok := newCols[name]; ok {
					col = newCol
				}
				if !parser_types.HasCharset(&col.FieldType) {
					continue
				}
				newCol := col.Clone()
				newCol.SetCharset(args.ToCharset)
				newCol.SetCollate(args.ToCollate)
				newCols[name] = newCol
			}
		}
	}
	return checkFKCollationsAfterAlter(is, dbName, tblInfo, newCols, droppedFKs, addedFKs, fkCheck)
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
	finishTableJobWithMViewChanges(job, model.StateNone, ver, tblInfo, nil)
	return 0, err
}

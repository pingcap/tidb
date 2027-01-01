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
	"maps"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/tikv/client-go/v2/tikv"
)

// stepFinishAction decides how transitOneJobStep concludes after applying
// write discard and job baseline restoration.
type stepFinishAction uint8

const (
	stepFinishUpdateJob stepFinishAction = iota
	stepFinishFinalizeJob
)

// stepOutcome describes how transitOneJobStep concludes a step:
// whether to discard KV/MemDB/TxnCtx writes, whether to restore the entry job
// baseline (plus an optional delta), and how to persist or finalize the job.
type stepOutcome struct {
	discardWrites   bool
	restoreEntryJob bool
	panicked        bool
	finish          stepFinishAction
	schemaVer       int64
	updateRawArgs   bool
	err             error
	applyJobDelta   func(restored, postStep *model.Job)
}

func keepStepOutcome(schemaVer int64, updateRawArgs bool, err error) *stepOutcome {
	return &stepOutcome{
		finish:        stepFinishUpdateJob,
		schemaVer:     schemaVer,
		updateRawArgs: updateRawArgs,
		err:           err,
	}
}

// keepRollbackTransition records that a step has intentionally published
// rollback metadata and a schema version before returning its trigger error,
// so transitOneJobStep keeps those writes and syncs schemaVer.
func keepRollbackTransition(jobCtx *jobContext, schemaVer int64) {
	jobCtx.stepOutcome = keepStepOutcome(schemaVer, true, nil)
}

func discardStepOutcome(err error, applyDelta func(restored, postStep *model.Job)) *stepOutcome {
	return &stepOutcome{
		discardWrites:   true,
		restoreEntryJob: true,
		finish:          stepFinishUpdateJob,
		err:             err,
		applyJobDelta:   applyDelta,
	}
}

type runStepResult struct {
	ver           int64
	updateRawArgs bool
	panicked      bool
	err           error
	outcome       *stepOutcome
}

// stepSavepoint captures the outer worker transaction identity, MemDB
// rollback handle, TransactionContext savepoint, and immutable entry job bytes
// at the start of a DDL job step.
type stepSavepoint struct {
	se              *sess.Session
	origTxnCtx      *variable.TransactionContext
	origTxnStartTS  uint64
	memDBCheckpoint *tikv.MemDBCheckpoint
	txnCtxSavepoint variable.TxnCtxNeedToRestore
	entryJobBytes   []byte
	hasDurableBytes bool
}

func captureStepSavepoint(se *sess.Session, txn kv.Transaction, jobW *model.JobW) (*stepSavepoint, error) {
	entryBytes := jobW.Bytes
	hasDurableBytes := len(entryBytes) > 0
	// In tests, failpoint hooks such as beforeRunOneJobStep may mutate jobW.Job
	// in place (for example rewriting RawArgs to simulate an older DDL owner)
	// without rewriting jobW.Bytes. Re-encoding captures that effective entry
	// baseline while leaving jobW.Bytes intact for checkJobMetaUnchanged.
	if (!hasDurableBytes || intest.InTest) && jobW.Job != nil {
		var err error
		entryBytes, err = jobW.Job.Encode(false)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	origTxnCtx := se.GetSessionVars().TxnCtx
	var txnCtxSavepoint variable.TxnCtxNeedToRestore
	if origTxnCtx != nil {
		txnCtxSavepoint = origTxnCtx.GetCurrentSavepoint()
	}
	var memCP *tikv.MemDBCheckpoint
	var startTS uint64
	if txn != nil && txn.Valid() {
		startTS = txn.StartTS()
		// MemDB.Update can overwrite pre-savepoint same-length keys in place;
		// only use in-place MemDB rollback when the transaction buffer starts empty.
		if txn.Len() == 0 {
			memCP = txn.GetMemDBCheckpoint()
		}
	}
	return &stepSavepoint{
		se:              se,
		origTxnCtx:      origTxnCtx,
		origTxnStartTS:  startTS,
		memDBCheckpoint: memCP,
		txnCtxSavepoint: txnCtxSavepoint,
		entryJobBytes:   entryBytes,
		hasDurableBytes: hasDurableBytes,
	}, nil
}

func (sp *stepSavepoint) canRollbackInSameTxn() (kv.Transaction, bool) {
	if sp == nil || sp.memDBCheckpoint == nil || sp.origTxnCtx == nil || sp.origTxnStartTS == 0 {
		return nil, false
	}
	curTxn, err := sp.se.Session().Txn(false)
	if err != nil || curTxn == nil || !curTxn.Valid() {
		return nil, false
	}
	if sp.se.GetSessionVars().TxnCtx != sp.origTxnCtx || curTxn.StartTS() != sp.origTxnStartTS {
		return nil, false
	}
	return curTxn, true
}

// discardWrites reverts uncommitted and statement-committed step mutations.
// When the original optimistic transaction is still active and matches its
// captured identity, MemDB and TxnCtx are rolled back in place on the same TSO.
// Otherwise, the framework rolls back, reopens a transaction, and re-verifies
// jobW.Bytes against persistent storage so an already-committed or concurrently
// modified step is never overwritten.
func (sp *stepSavepoint) discardWrites(w *worker, jobCtx *jobContext, jobW *model.JobW) error {
	forceFallback := false
	failpoint.Inject("forceStepSavepointFallback", func(val failpoint.Value) {
		if enabled, ok := val.(bool); ok && enabled {
			forceFallback = true
		}
	})
	if !forceFallback {
		if curTxn, ok := sp.canRollbackInSameTxn(); ok {
			curTxn.RollbackMemDBToCheckpoint(sp.memDBCheckpoint)
			sp.origTxnCtx.RestoreBySavepoint(sp.txnCtxSavepoint)
			jobCtx.metaMut = meta.NewMutator(curTxn)
			return nil
		}
	}

	sp.se.Rollback()
	failpoint.InjectCall("afterStepSavepointFallbackRollback", jobW.Job)
	newTxn, err := w.prepareTxn(jobW.Job)
	if err != nil {
		return errors.Trace(err)
	}
	if sp.hasDurableBytes {
		if err = w.checkJobMetaUnchanged(jobCtx, jobW); err != nil {
			sp.se.Rollback()
			return errors.Trace(err)
		}
	}
	jobCtx.metaMut = meta.NewMutator(newTxn)
	return nil
}

func (sp *stepSavepoint) restoreJob(
	jobCtx *jobContext,
	postStep *model.Job,
	runJobErr error,
	panicked bool,
	applyDelta func(restored, postStep *model.Job),
) (*model.Job, error) {
	if sp == nil || len(sp.entryJobBytes) == 0 {
		return postStep, nil
	}
	var restored model.Job
	if err := restored.Decode(sp.entryJobBytes); err != nil {
		return nil, errors.Trace(err)
	}
	applyAbortedStepDiagnostics(&restored, postStep, runJobErr, panicked)
	if applyDelta != nil {
		applyDelta(&restored, postStep)
	}
	jobCtx.jobArgs = nil
	return &restored, nil
}

func isTerminalAnalyzeState(state int8) bool {
	switch state {
	case model.AnalyzeStateSkipped, model.AnalyzeStateDone, model.AnalyzeStateTimeout, model.AnalyzeStateFailed:
		return true
	default:
		return false
	}
}

// applyAbortedStepDiagnostics transfers post-runOneJobStep error accounting and
// durable runtime choices from postStep onto the decoded entry baseline.
func applyAbortedStepDiagnostics(restored, postStep *model.Job, runJobErr error, panicked bool) {
	partition := isPartitionRollbackAction(restored.Type)
	switch {
	case partition && restored.IsRollingback() && restored.Error != nil:
		// Keep the original cause while counting failed cleanup attempts.
	case partition && postStep.IsRunning() && restored.IsRollbackable():
		// Older ADMIN CANCEL writers leave Error untouched. A retryable step
		// may have advanced SchemaState in memory, so check the entry state.
		restored.Error = nil
	default:
		restored.Error = postStep.Error
	}
	restored.ErrorCount = postStep.ErrorCount
	restored.RealStartTS = postStep.RealStartTS
	restored.LastSchemaVersion = 0
	ensureReorgMeta := func() *model.DDLReorgMeta {
		if restored.ReorgMeta == nil {
			restored.ReorgMeta = &model.DDLReorgMeta{}
		}
		return restored.ReorgMeta
	}
	if postStep.ReorgMeta != nil {
		if postStep.ReorgMeta.UseCloudStorage {
			ensureReorgMeta().UseCloudStorage = true
		}
		if (restored.ReorgMeta == nil || !isTerminalAnalyzeState(restored.ReorgMeta.AnalyzeState)) &&
			isTerminalAnalyzeState(postStep.ReorgMeta.AnalyzeState) {
			ensureReorgMeta().AnalyzeState = postStep.ReorgMeta.AnalyzeState
		}
	}
	if !panicked && !postStep.IsRollingback() && !postStep.IsCancelling() && !postStep.IsCancelled() {
		if postStep.GetRowCount() > restored.GetRowCount() {
			// Preserve standalone reorg row counts already recorded by runReorgJob
			// after out-of-transaction checkpoints (such as completed partitions).
			restored.SetRowCount(postStep.GetRowCount())
		}
		if postStep.ReorgMeta != nil &&
			(restored.ReorgMeta != nil || len(postStep.ReorgMeta.Warnings) > 0 || len(postStep.ReorgMeta.WarningsCount) > 0) {
			reorgMeta := ensureReorgMeta()
			if postStep.ReorgMeta.Warnings != nil {
				reorgMeta.Warnings = maps.Clone(postStep.ReorgMeta.Warnings)
			}
			if postStep.ReorgMeta.WarningsCount != nil {
				reorgMeta.WarningsCount = maps.Clone(postStep.ReorgMeta.WarningsCount)
			}
		}
	}
	if !panicked && meta.ErrDDLReorgElementNotExist.Equal(runJobErr) &&
		restored.SnapshotVer != 0 && postStep.SnapshotVer == 0 {
		// Keep the recovery reset from getReorgInfo so the next step recreates
		// the missing reorg handle instead of looping on ErrDDLReorgElementNotExist.
		restored.SnapshotVer = 0
	}
	if restored.Type == model.ActionModifySchemaReadOnly &&
		postStep.SchemaState == model.StatePendingReadOnly &&
		!postStep.IsCancelled() {
		// ALTER SCHEMA READ ONLY records the attempted change in SchemaState so
		// cancellation runs rollbackModifySchemaReadOnly even after a failed or
		// panicked step.
		restored.SchemaState = model.StatePendingReadOnly
	}
	if postStep.IsCancelling() || postStep.IsCancelled() {
		restored.State = postStep.State
		restored.AdminOperator = postStep.AdminOperator
	} else if !panicked && postStep.IsRollingback() {
		restored.State = model.JobStateRollingback
	} else if (restored.IsQueueing() || restored.State == model.JobStateNone) &&
		!postStep.IsQueueing() && postStep.State != model.JobStateNone && !postStep.IsPaused() && !postStep.IsPausing() {
		// Preserve runOneJobStep's entry Queueing/None -> Running transition
		// (for example, right after ADMIN RESUME DDL JOBS) when a step retries.
		restored.State = model.JobStateRunning
	}
	if restored.IsCancelled() && restored.Error == nil {
		restored.Error = toTError(dbterror.ErrCancelledDDLJob)
	}
}

func resolveStepOutcome(job *model.Job, res runStepResult) stepOutcome {
	if res.panicked {
		outcome := *discardStepOutcome(res.err, nil)
		outcome.panicked = true
		if job.IsCancelled() {
			outcome.finish = stepFinishFinalizeJob
		}
		return outcome
	}

	if res.outcome != nil {
		outcome := *res.outcome
		if job.IsCancelled() && outcome.finish == stepFinishUpdateJob && outcome.discardWrites {
			outcome.finish = stepFinishFinalizeJob
		}
		return outcome
	}

	if job.IsCancelled() {
		outcome := *discardStepOutcome(nil, nil)
		outcome.finish = stepFinishFinalizeJob
		return outcome
	}
	if res.err != nil {
		return *discardStepOutcome(res.err, nil)
	}
	return *keepStepOutcome(res.ver, res.updateRawArgs, nil)
}

func (w *worker) applyStepOutcome(
	jobCtx *jobContext,
	jobW *model.JobW,
	sp *stepSavepoint,
	outcome stepOutcome,
) (retVer int64, retErr error) {
	job := jobW.Job
	if err := w.checkBeforeCommit(); err != nil {
		return 0, err
	}
	defer func() {
		if retErr != nil && outcome.panicked && !dbterror.ErrNotOwner.Equal(retErr) {
			w.waitBeforeRetry(jobCtx, job.ID, retErr, true)
		}
	}()

	if outcome.discardWrites {
		if err := sp.discardWrites(w, jobCtx, jobW); err != nil {
			return 0, err
		}
	}

	updateRawArgs := outcome.updateRawArgs
	if outcome.restoreEntryJob {
		restoredJob, err := sp.restoreJob(jobCtx, job, outcome.err, outcome.panicked, outcome.applyJobDelta)
		if err != nil {
			w.sess.Rollback()
			return 0, err
		}
		jobW.Job = restoredJob
		job = restoredJob
		// Restored baseline jobs only carry RawArgs (`job.args == nil`), so
		// updating or recovering must not serialize nil args over RawArgs.
		updateRawArgs = false
	}
	if outcome.discardWrites {
		failpoint.InjectCall("afterRollbackStepForStepSavepoint", job)
	}

	switch outcome.finish {
	case stepFinishFinalizeJob:
		if job.IsCancelled() {
			deleteAffinityGroupsOfCancelledJob(jobCtx, job)
		}
		return 0, w.handleJobDone(jobCtx, job, !outcome.restoreEntryJob)
	case stepFinishUpdateJob:
		return w.commitActiveJobStep(jobCtx, jobW, outcome.schemaVer, updateRawArgs, outcome.err, outcome.panicked)
	default:
		w.sess.Rollback()
		return 0, dbterror.ErrInvalidDDLJob.GenWithStack("invalid step finish action: %d", outcome.finish)
	}
}

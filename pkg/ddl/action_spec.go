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
	"sync"

	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

type actionStepFunc func(w *worker, jobCtx *jobContext, job *model.Job) (int64, error)

type cancelPolicy uint8

const (
	cancelPolicyUnset cancelPolicy = iota
	cancelPolicyDirect
	cancelPolicyOnlyAtStateNone
	cancelPolicyOnlyAtStatePublic
	cancelPolicyCustom
)

type gcPolicy uint8

const (
	gcPolicyUnset gcPolicy = iota
	gcPolicyNone
	gcPolicyNonCancelled
	gcPolicySubJobs
	gcPolicyCustom
)

// actionSpec declares the worker-side execution, cancellation, and delete-range GC
// contract for an active model.ActionType.
type actionSpec struct {
	runStep       actionStepFunc
	cancelPolicy  cancelPolicy
	cancelHandler actionStepFunc
	gcPolicy      gcPolicy
	needGC        func(*model.Job) bool
}

func statelessStep(fn func(jobCtx *jobContext, job *model.Job) (int64, error)) actionStepFunc {
	return func(_ *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
		return fn(jobCtx, job)
	}
}

func sessStep(fn func(jobCtx *jobContext, job *model.Job, s *sess.Session) (int64, error)) actionStepFunc {
	return func(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
		return fn(jobCtx, job, w.sess)
	}
}

func sessionCtxStep(fn func(sctx sessionctx.Context, jobCtx *jobContext, job *model.Job) (int64, error)) actionStepFunc {
	return func(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
		return fn(w.sess.Session(), jobCtx, job)
	}
}

func errOnlyStep(fn func(jobCtx *jobContext, job *model.Job) error) actionStepFunc {
	return func(_ *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
		return 0, fn(jobCtx, job)
	}
}

func runAddIndexStep(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
	return w.onCreateIndex(jobCtx, job, false)
}

func runAddPrimaryKeyStep(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
	return w.onCreateIndex(jobCtx, job, true)
}

func cancelMultiSchemaChangeStep(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	return 0, rollingBackMultiSchemaChange(job)
}

func createMaterializedViewNeedGC(job *model.Job) bool {
	// CREATE MATERIALIZED VIEW may create a physical table before the initial
	// build fails; only rollback cleanup needs delete-range GC.
	return !job.IsCancelled() && job.IsRollbackDone() && job.TableID != 0
}

func dropIndexNeedGC(job *model.Job) bool {
	if job.IsCancelled() {
		return false
	}
	args, err := model.GetFinishedModifyIndexArgs(job)
	if err != nil || args == nil || len(args.IndexArgs) == 0 || args.IndexArgs[0] == nil {
		return false
	}
	// If it's a columnar index, it needn't store key ranges in gc_delete_range.
	// We don't support dropping columnar index in multi-schema, so checking the first entry suffices.
	return !args.IndexArgs[0].IsColumnar
}

func mviewCutoverNeedGC(job *model.Job) bool {
	if !job.IsCancelled() {
		return true
	}
	// Placement and TiFlash PD rules can survive rollback of the replacement log's metadata.
	// Return true to queue a delete-range record for NewMLogID: processing that
	// record also removes those rules, even if the log contains no data.
	args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
	return err == nil && args != nil && args.NewMLogID != 0
}

func buildActionSpecs() *[256]actionSpec {
	return &[256]actionSpec{
		model.ActionCreateSchema: {
			runStep:      statelessStep(onCreateSchema),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropSchema: {
			runStep:       (*worker).onDropSchema,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropSchema),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionCreateTable: {
			runStep:      (*worker).onCreateTable,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropTable: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAddColumn: {
			runStep:       (*worker).onAddColumn,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackAddColumn),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionDropColumn: {
			runStep:       (*worker).onDropColumn,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackDropColumn),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAddIndex: {
			runStep:       runAddIndexStep,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackAddIndex),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionDropIndex: {
			runStep:       sessionCtxStep(onDropIndex),
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: sessionCtxStep(rollingbackDropIndex),
			gcPolicy:      gcPolicyCustom,
			needGC:        dropIndexNeedGC,
		},
		model.ActionAddForeignKey: {
			runStep:      (*worker).onCreateForeignKey,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropForeignKey: {
			runStep:      statelessStep(onDropForeignKey),
			cancelPolicy: cancelPolicyOnlyAtStatePublic,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionTruncateTable: {
			runStep:       (*worker).onTruncateTable,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackTruncateTable),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionModifyColumn: {
			runStep:       (*worker).onModifyColumn,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackModifyColumn),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionRebaseAutoID: {
			runStep:      statelessStep(onRebaseAutoIncrementIDType),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRenameTable: {
			runStep:      (*worker).onRenameTable,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionSetDefaultValue: {
			runStep:      statelessStep(onSetDefaultValue),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionShardRowID: {
			runStep:      (*worker).onShardRowID,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionModifyTableComment: {
			runStep:      statelessStep(onModifyTableComment),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRenameIndex: {
			runStep:       statelessStep(onRenameIndex),
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackRenameIndex),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionAddTablePartition: {
			runStep:       (*worker).onAddTablePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackAddTablePartition),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionDropTablePartition: {
			runStep:       (*worker).onDropTablePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackDropTablePartition),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionCreateView: {
			runStep:      statelessStep(onCreateView),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionModifyTableCharsetAndCollate: {
			runStep:      statelessStep(onModifyTableCharsetAndCollate),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionTruncateTablePartition: {
			runStep:       (*worker).onTruncateTablePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackTruncateTablePartition),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionDropView: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionRecoverTable: {
			runStep:      (*worker).onRecoverTable,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionModifySchemaCharsetAndCollate: {
			runStep:      statelessStep(onModifySchemaCharsetAndCollate),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionLockTable: {
			runStep:      statelessStep(onLockTables),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionUnlockTable: {
			runStep:      statelessStep(onUnlockTables),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRepairTable: {
			runStep:      statelessStep(onRepairTable),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionSetTiFlashReplica: {
			runStep:      (*worker).onSetTableFlashReplica,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionUpdateTiFlashReplicaStatus: {
			runStep:      statelessStep(onUpdateTiFlashReplicaStatus),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAddPrimaryKey: {
			runStep:       runAddPrimaryKeyStep,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackAddIndex),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionDropPrimaryKey: {
			runStep:       sessionCtxStep(onDropIndex),
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: sessionCtxStep(rollingbackDropIndex),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionCreateSequence: {
			runStep:      statelessStep(onCreateSequence),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterSequence: {
			runStep:      statelessStep(onAlterSequence),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropSequence: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionModifyTableAutoIDCache: {
			runStep:      statelessStep(onModifyTableAutoIDCache),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRebaseAutoRandomBase: {
			runStep:      statelessStep(onRebaseAutoRandomType),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterIndexVisibility: {
			runStep:      sessionCtxStep(onAlterIndexVisibility),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionExchangeTablePartition: {
			runStep:       (*worker).onExchangeTablePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackExchangeTablePartition),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionAddCheckConstraint: {
			runStep:       (*worker).onAddCheckConstraint,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingBackAddConstraint),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionDropCheckConstraint: {
			runStep:       statelessStep(onDropCheckConstraint),
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingBackDropConstraint),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionAlterCheckConstraint: {
			runStep:       (*worker).onAlterCheckConstraint,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingBackAlterConstraint),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionRenameTables: {
			runStep:      (*worker).onRenameTables,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTableAttributes: {
			runStep:      statelessStep(onAlterTableAttributes),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTablePartitionAttributes: {
			runStep:      statelessStep(onAlterTablePartitionAttributes),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreatePlacementPolicy: {
			runStep:      statelessStep(onCreatePlacementPolicy),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterPlacementPolicy: {
			runStep:      statelessStep(onAlterPlacementPolicy),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropPlacementPolicy: {
			runStep:      statelessStep(onDropPlacementPolicy),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTablePartitionPlacement: {
			runStep:      statelessStep(onAlterTablePartitionPlacement),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionModifySchemaDefaultPlacement: {
			runStep:      statelessStep(onModifySchemaDefaultPlacement),
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTablePlacement: {
			runStep:      statelessStep(onAlterTablePlacement),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterCacheTable: {
			runStep:      statelessStep(onAlterCacheTable),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterNoCacheTable: {
			runStep:      statelessStep(onAlterNoCacheTable),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreateTables: {
			runStep:      (*worker).onCreateTables,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionMultiSchemaChange: {
			runStep:       onMultiSchemaChange,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: cancelMultiSchemaChangeStep,
			gcPolicy:      gcPolicySubJobs,
		},
		model.ActionFlashbackCluster: {
			runStep:      (*worker).onFlashbackCluster,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRecoverSchema: {
			runStep:      (*worker).onRecoverSchema,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionReorganizePartition: {
			runStep:       (*worker).onReorganizePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(onRollbackReorganizePartition),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAlterTTLInfo: {
			runStep:      statelessStep(onTTLInfoChange),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTTLRemove: {
			runStep:      statelessStep(onTTLInfoRemove),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreateResourceGroup: {
			runStep:      statelessStep(onCreateResourceGroup),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterResourceGroup: {
			runStep:      statelessStep(onAlterResourceGroup),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropResourceGroup: {
			runStep:      statelessStep(onDropResourceGroup),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTablePartitioning: {
			runStep:       (*worker).onReorganizePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(onRollbackReorganizePartition),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionRemovePartitioning: {
			runStep:       (*worker).onReorganizePartition,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(onRollbackReorganizePartition),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAddColumnarIndex: {
			runStep:       (*worker).onCreateColumnarIndex,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: rollingbackAddColumanrIndex,
			gcPolicy:      gcPolicyNone,
		},
		model.ActionModifyEngineAttribute: {
			runStep:      (*worker).onModifyTableEngineAttribute,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTableMode: {
			runStep:      statelessStep(onAlterTableMode),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRefreshMeta: {
			runStep:      statelessStep(onRefreshMeta),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionModifySchemaReadOnly: {
			runStep:       (*worker).onModifySchemaReadOnly,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollbackModifySchemaReadOnly),
			gcPolicy:      gcPolicyNone,
		},
		model.ActionAlterTableAffinity: {
			runStep:      statelessStep(onAlterTableAffinity),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreateMaskingPolicy: {
			runStep:      (*worker).onCreateMaskingPolicy,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterMaskingPolicy: {
			runStep:      (*worker).onAlterMaskingPolicy,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropMaskingPolicy: {
			runStep:      (*worker).onDropMaskingPolicy,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterTableSetRegionSplitPolicy: {
			runStep:      (*worker).onAlterTableSetRegionSplitPolicy,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreateMaterializedViewLog: {
			runStep:      (*worker).onCreateMaterializedViewLog,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionCreateMaterializedView: {
			runStep:       (*worker).onCreateMaterializedView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: statelessStep(rollingbackCreateMaterializedView),
			gcPolicy:      gcPolicyCustom,
			needGC:        createMaterializedViewNeedGC,
		},
		model.ActionDropMaterializedViewLog: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionDropMaterializedView: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAlterMaterializedViewRefresh: {
			runStep:      sessStep(onAlterMaterializedViewRefresh),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterMaterializedViewLogPurge: {
			runStep:      sessStep(onAlterMaterializedViewLogPurge),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionAlterMaterializedViewAttributes: {
			runStep:      sessStep(onAlterMaterializedViewAttributes),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionMViewRefreshOutOfPlaceCutover: {
			runStep:      (*worker).onRefreshMaterializedViewCompleteOutOfPlaceCutover,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyCustom,
			needGC:       mviewCutoverNeedGC,
		},
		model.ActionCreateMaterializedViewShadow: {
			runStep:      (*worker).onCreateMaterializedViewShadow,
			cancelPolicy: cancelPolicyOnlyAtStateNone,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionDropMaterializedViewShadow: {
			runStep:       (*worker).onDropTableOrView,
			cancelPolicy:  cancelPolicyCustom,
			cancelHandler: errOnlyStep(rollingbackDropTableOrView),
			gcPolicy:      gcPolicyNonCancelled,
		},
		model.ActionAlterTableAffinityPolicy: {
			runStep:      statelessStep(onAlterTableAffinityPolicy),
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
		model.ActionRecalculateStorageClassInterval: {
			runStep:      (*worker).onModifyTableEngineAttribute,
			cancelPolicy: cancelPolicyDirect,
			gcPolicy:     gcPolicyNone,
		},
	}
}

var (
	actionSpecsOnce sync.Once
	actionSpecs     *[256]actionSpec
)

func getActionSpecs() *[256]actionSpec {
	actionSpecsOnce.Do(func() {
		actionSpecs = buildActionSpecs()
	})
	return actionSpecs
}

func lookupActionSpec(tp model.ActionType) (actionSpec, bool) {
	spec := getActionSpecs()[tp]
	if spec.runStep == nil {
		return actionSpec{}, false
	}
	return spec, true
}

func runCancelStep(w *worker, jobCtx *jobContext, job *model.Job) (int64, error) {
	spec, ok := lookupActionSpec(job.Type)
	if !ok {
		job.State = model.JobStateCancelled
		return 0, dbterror.ErrCancelledDDLJob
	}
	switch spec.cancelPolicy {
	case cancelPolicyOnlyAtStateNone:
		return cancelOnlyNotHandledJob(job, model.StateNone)
	case cancelPolicyOnlyAtStatePublic:
		return cancelOnlyNotHandledJob(job, model.StatePublic)
	case cancelPolicyCustom:
		return spec.cancelHandler(w, jobCtx, job)
	default:
		job.State = model.JobStateCancelled
		return 0, dbterror.ErrCancelledDDLJob
	}
}

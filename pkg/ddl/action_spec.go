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

// A precheck may finish a no-op and set a warning on the proxy job.
type mscPrecheckFunc func(w *worker, jobCtx *jobContext, job *model.Job) (done bool, err error)

// Every active action requires execution, cancellation, and delete-range GC policies.
type actionSpec struct {
	runStep    actionStepFunc
	cancelStep actionStepFunc
	needGC     func(*model.Job) bool
	mscStep    actionStepFunc // nil means unsupported in multi-schema change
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

func cancelDirectly(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	job.State = model.JobStateCancelled
	return 0, dbterror.ErrCancelledDDLJob
}

func cancelAtStateNone(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	return cancelOnlyNotHandledJob(job, model.StateNone)
}

func cancelAddForeignKey(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	// MSC rolls back in reverse order. Remove the staged FK before its supporting index.
	if job.MultiSchemaInfo != nil && (job.SchemaState == model.StateWriteOnly || job.SchemaState == model.StateWriteReorganization) {
		job.State = model.JobStateRollingback
		return 0, dbterror.ErrCancelledDDLJob
	}
	return cancelOnlyNotHandledJob(job, model.StateNone)
}

func cancelAtStatePublic(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	return cancelOnlyNotHandledJob(job, model.StatePublic)
}

func cancelMultiSchemaChangeStep(_ *worker, _ *jobContext, job *model.Job) (int64, error) {
	return 0, rollingBackMultiSchemaChange(job)
}

func noGC(*model.Job) bool {
	return false
}

func gcUnlessCancelled(job *model.Job) bool {
	return !job.IsCancelled()
}

func gcSubJobs(job *model.Job) bool {
	if job.IsCancelled() || job.MultiSchemaInfo == nil {
		return false
	}
	for i, sub := range job.MultiSchemaInfo.SubJobs {
		if sub == nil {
			continue
		}
		proxyJob := sub.ToProxyJob(job, i)
		if JobNeedGC(&proxyJob) {
			return true
		}
	}
	return false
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
			runStep:    statelessStep(onCreateSchema),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropSchema: {
			runStep:    (*worker).onDropSchema,
			cancelStep: errOnlyStep(rollingbackDropSchema),
			needGC:     gcUnlessCancelled,
		},
		model.ActionCreateTable: {
			runStep:    (*worker).onCreateTable,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropTable: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAddColumn: {
			mscStep:    stageToWriteReorg,
			runStep:    (*worker).onAddColumn,
			cancelStep: statelessStep(rollingbackAddColumn),
			needGC:     noGC,
		},
		model.ActionDropColumn: {
			mscStep:    deferAfterCheck(precheckDropColumn),
			runStep:    (*worker).onDropColumn,
			cancelStep: statelessStep(rollingbackDropColumn),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAddIndex: {
			mscStep:    runAddIndexStep,
			runStep:    runAddIndexStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			needGC:     gcUnlessCancelled,
		},
		model.ActionDropIndex: {
			mscStep:    deferAfterCheck(precheckDropIndex),
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			needGC:     dropIndexNeedGC,
		},
		model.ActionAddForeignKey: {
			mscStep:    stageToWriteReorg,
			runStep:    (*worker).onCreateForeignKey,
			cancelStep: cancelAddForeignKey,
			needGC:     noGC,
		},
		model.ActionDropForeignKey: {
			mscStep:    deferAfterCheck(precheckDropForeignKey),
			runStep:    statelessStep(onDropForeignKey),
			cancelStep: cancelAtStatePublic,
			needGC:     noGC,
		},
		model.ActionTruncateTable: {
			runStep:    (*worker).onTruncateTable,
			cancelStep: statelessStep(rollingbackTruncateTable),
			needGC:     gcUnlessCancelled,
		},
		model.ActionModifyColumn: {
			mscStep:    (*worker).onModifyColumn,
			runStep:    (*worker).onModifyColumn,
			cancelStep: statelessStep(rollingbackModifyColumn),
			needGC:     gcUnlessCancelled,
		},
		model.ActionRebaseAutoID: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onRebaseAutoIncrementIDType),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionRenameTable: {
			runStep:    (*worker).onRenameTable,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionSetDefaultValue: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onSetDefaultValue),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionShardRowID: {
			runStep:    (*worker).onShardRowID,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionModifyTableComment: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onModifyTableComment),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionRenameIndex: {
			mscStep:    deferAfterCheck(precheckRenameIndex),
			runStep:    statelessStep(onRenameIndex),
			cancelStep: statelessStep(rollingbackRenameIndex),
			needGC:     noGC,
		},
		model.ActionAddTablePartition: {
			runStep:    (*worker).onAddTablePartition,
			cancelStep: statelessStep(rollingbackAddTablePartition),
			needGC:     noGC,
		},
		model.ActionDropTablePartition: {
			runStep:    (*worker).onDropTablePartition,
			cancelStep: statelessStep(rollingbackDropTablePartition),
			needGC:     gcUnlessCancelled,
		},
		model.ActionCreateView: {
			runStep:    statelessStep(onCreateView),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionModifyTableCharsetAndCollate: {
			mscStep:    deferAfterCheck(precheckModifyTableCharsetAndCollate),
			runStep:    (*worker).onModifyTableCharsetAndCollate,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionTruncateTablePartition: {
			runStep:    (*worker).onTruncateTablePartition,
			cancelStep: statelessStep(rollingbackTruncateTablePartition),
			needGC:     gcUnlessCancelled,
		},
		model.ActionDropView: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     noGC,
		},
		model.ActionRecoverTable: {
			runStep:    (*worker).onRecoverTable,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionModifySchemaCharsetAndCollate: {
			runStep:    statelessStep(onModifySchemaCharsetAndCollate),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionLockTable: {
			runStep:    statelessStep(onLockTables),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionUnlockTable: {
			runStep:    statelessStep(onUnlockTables),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionRepairTable: {
			runStep:    statelessStep(onRepairTable),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionSetTiFlashReplica: {
			runStep:    (*worker).onSetTableFlashReplica,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionUpdateTiFlashReplicaStatus: {
			runStep:    statelessStep(onUpdateTiFlashReplicaStatus),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAddPrimaryKey: {
			mscStep:    runAddPrimaryKeyStep,
			runStep:    runAddPrimaryKeyStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			needGC:     gcUnlessCancelled,
		},
		model.ActionDropPrimaryKey: {
			mscStep:    deferAfterCheck(precheckDropIndex),
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			needGC:     gcUnlessCancelled,
		},
		model.ActionCreateSequence: {
			runStep:    statelessStep(onCreateSequence),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterSequence: {
			runStep:    statelessStep(onAlterSequence),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropSequence: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     noGC,
		},
		model.ActionModifyTableAutoIDCache: {
			runStep:    statelessStep(onModifyTableAutoIDCache),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionRebaseAutoRandomBase: {
			runStep:    statelessStep(onRebaseAutoRandomType),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterIndexVisibility: {
			mscStep:    deferAfterCheck(precheckAlterIndexVisibility),
			runStep:    sessionCtxStep(onAlterIndexVisibility),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionExchangeTablePartition: {
			runStep:    (*worker).onExchangeTablePartition,
			cancelStep: statelessStep(rollingbackExchangeTablePartition),
			needGC:     noGC,
		},
		model.ActionAddCheckConstraint: {
			runStep:    (*worker).onAddCheckConstraint,
			cancelStep: statelessStep(rollingBackAddConstraint),
			needGC:     noGC,
		},
		model.ActionDropCheckConstraint: {
			runStep:    statelessStep(onDropCheckConstraint),
			cancelStep: statelessStep(rollingBackDropConstraint),
			needGC:     noGC,
		},
		model.ActionAlterCheckConstraint: {
			runStep:    (*worker).onAlterCheckConstraint,
			cancelStep: statelessStep(rollingBackAlterConstraint),
			needGC:     noGC,
		},
		model.ActionRenameTables: {
			runStep:    (*worker).onRenameTables,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionAlterTableAttributes: {
			runStep:    statelessStep(onAlterTableAttributes),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTablePartitionAttributes: {
			runStep:    statelessStep(onAlterTablePartitionAttributes),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreatePlacementPolicy: {
			runStep:    statelessStep(onCreatePlacementPolicy),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterPlacementPolicy: {
			runStep:    statelessStep(onAlterPlacementPolicy),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropPlacementPolicy: {
			runStep:    statelessStep(onDropPlacementPolicy),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTablePartitionPlacement: {
			runStep:    statelessStep(onAlterTablePartitionPlacement),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionModifySchemaDefaultPlacement: {
			runStep:    statelessStep(onModifySchemaDefaultPlacement),
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionAlterTablePlacement: {
			runStep:    statelessStep(onAlterTablePlacement),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterCacheTable: {
			runStep:    statelessStep(onAlterCacheTable),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterNoCacheTable: {
			runStep:    statelessStep(onAlterNoCacheTable),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreateTables: {
			runStep:    (*worker).onCreateTables,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionMultiSchemaChange: {
			runStep:    onMultiSchemaChange,
			cancelStep: cancelMultiSchemaChangeStep,
			needGC:     gcSubJobs,
		},
		model.ActionFlashbackCluster: {
			runStep:    (*worker).onFlashbackCluster,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionRecoverSchema: {
			runStep:    (*worker).onRecoverSchema,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionReorganizePartition: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAlterTTLInfo: {
			runStep:    statelessStep(onTTLInfoChange),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTTLRemove: {
			runStep:    statelessStep(onTTLInfoRemove),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreateAffinityTableGroup: {
			runStep:    statelessStep(onCreateAffinityTableGroup),
			cancelStep: statelessStep(rollingbackCreateAffinityTableGroup),
			needGC:     noGC,
		},
		model.ActionDropAffinityTableGroup: {
			runStep:    statelessStep(onDropAffinityTableGroup),
			cancelStep: cancelAtStatePublic,
			needGC:     noGC,
		},
		model.ActionCreateResourceGroup: {
			runStep:    statelessStep(onCreateResourceGroup),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterResourceGroup: {
			runStep:    statelessStep(onAlterResourceGroup),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropResourceGroup: {
			runStep:    statelessStep(onDropResourceGroup),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTablePartitioning: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			needGC:     gcUnlessCancelled,
		},
		model.ActionRemovePartitioning: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAddColumnarIndex: {
			runStep:    (*worker).onCreateColumnarIndex,
			cancelStep: rollingbackAddColumanrIndex,
			needGC:     noGC,
		},
		model.ActionModifyEngineAttribute: {
			mscStep:    deferAfterCheck(precheckModifyEngineAttribute),
			runStep:    (*worker).onModifyTableEngineAttribute,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTableMode: {
			runStep:    statelessStep(onAlterTableMode),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionRefreshMeta: {
			runStep:    statelessStep(onRefreshMeta),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionModifySchemaReadOnly: {
			runStep:    (*worker).onModifySchemaReadOnly,
			cancelStep: statelessStep(rollbackModifySchemaReadOnly),
			needGC:     noGC,
		},
		model.ActionAlterTableAffinity: {
			runStep:    statelessStep(onAlterTableAffinity),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreateMaskingPolicy: {
			runStep:    (*worker).onCreateMaskingPolicy,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterMaskingPolicy: {
			runStep:    (*worker).onAlterMaskingPolicy,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionDropMaskingPolicy: {
			runStep:    (*worker).onDropMaskingPolicy,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterTableSetRegionSplitPolicy: {
			runStep:    (*worker).onAlterTableSetRegionSplitPolicy,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreateMaterializedViewLog: {
			runStep:    (*worker).onCreateMaterializedViewLog,
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionCreateMaterializedView: {
			runStep:    (*worker).onCreateMaterializedView,
			cancelStep: statelessStep(rollingbackCreateMaterializedView),
			needGC:     createMaterializedViewNeedGC,
		},
		model.ActionDropMaterializedViewLog: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     gcUnlessCancelled,
		},
		model.ActionDropMaterializedView: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAlterMaterializedViewRefresh: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewRefresh),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterMaterializedViewLogPurge: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewLogPurge),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionAlterMaterializedViewAttributes: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewAttributes),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionMViewRefreshOutOfPlaceCutover: {
			runStep:    (*worker).onRefreshMaterializedViewCompleteOutOfPlaceCutover,
			cancelStep: cancelAtStateNone,
			needGC:     mviewCutoverNeedGC,
		},
		model.ActionCreateMaterializedViewShadow: {
			runStep:    (*worker).onCreateMaterializedViewShadow,
			cancelStep: cancelAtStateNone,
			needGC:     noGC,
		},
		model.ActionDropMaterializedViewShadow: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			needGC:     gcUnlessCancelled,
		},
		model.ActionAlterTableAffinityPolicy: {
			runStep:    statelessStep(onAlterTableAffinityPolicy),
			cancelStep: cancelDirectly,
			needGC:     noGC,
		},
		model.ActionRecalculateStorageClassInterval: {
			runStep:    (*worker).onModifyTableEngineAttribute,
			cancelStep: cancelDirectly,
			needGC:     noGC,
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
		return cancelDirectly(w, jobCtx, job)
	}
	return spec.cancelStep(w, jobCtx, job)
}

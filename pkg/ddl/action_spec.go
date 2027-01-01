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
	"sync"

	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/dbterror"
)

type actionStepFunc func(w *worker, jobCtx *jobContext, job *model.Job) (int64, error)

// A precheck may finish a no-op and set a warning on the proxy job.
type mscPrecheckFunc func(w *worker, jobCtx *jobContext, job *model.Job) (done bool, err error)

// actionGC bundles delete-range eligibility, range generation, and test sanity-check
// counting so an action cannot opt into GC without implementing cleanup.
type actionGC struct {
	needGC              func(*model.Job) bool
	insertDelRange      func(context.Context, DelRangeExecWrapper, *model.Job, *elementIDAlloc) error
	expectedDelRangeCnt func(delRangeCntCtx, *model.Job) (int, error)
}

var (
	// noActionGC explicitly opts an active action out of delete-range GC.
	noActionGC = &actionGC{}

	dropTableGC = &actionGC{
		needGC:              gcUnlessCancelled,
		insertDelRange:      insertDropTableDelRange,
		expectedDelRangeCnt: expectedDropTableDelRangeCnt,
	}
	addIndexGC = &actionGC{
		needGC:              gcUnlessCancelled,
		insertDelRange:      insertAddIndexDelRange,
		expectedDelRangeCnt: expectedAddIndexDelRangeCnt,
	}
	reorganizePartitionGC = &actionGC{
		needGC:              gcUnlessCancelled,
		insertDelRange:      insertReorganizePartitionDelRange,
		expectedDelRangeCnt: expectedTablePartitionDelRangeCnt,
	}
)

// actionSpec declares the worker-side execution, cancellation, and delete-range GC
// contract for an active model.ActionType. Every active action must declare runStep, cancelStep, and gc
// (using noActionGC to opt out of delete-range GC).
type actionSpec struct {
	runStep    actionStepFunc
	cancelStep actionStepFunc
	gc         *actionGC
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

func gcUnlessCancelled(job *model.Job) bool {
	return !job.IsCancelled()
}

func gcSubJobs(job *model.Job) bool {
	if job.IsCancelled() || job.MultiSchemaInfo == nil {
		return false
	}
	for i, sub := range job.MultiSchemaInfo.SubJobs {
		if sub == nil || sub.Type == model.ActionMultiSchemaChange {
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
			gc:         noActionGC,
		},
		model.ActionDropSchema: {
			runStep:    (*worker).onDropSchema,
			cancelStep: errOnlyStep(rollingbackDropSchema),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertDropSchemaDelRange,
				expectedDelRangeCnt: expectedDropSchemaDelRangeCnt,
			},
		},
		model.ActionCreateTable: {
			runStep:    (*worker).onCreateTable,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionDropTable: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         dropTableGC,
		},
		model.ActionAddColumn: {
			mscStep:    stageToWriteReorg,
			runStep:    (*worker).onAddColumn,
			cancelStep: statelessStep(rollingbackAddColumn),
			gc:         noActionGC,
		},
		model.ActionDropColumn: {
			mscStep:    deferAfterCheck(precheckDropColumn),
			runStep:    (*worker).onDropColumn,
			cancelStep: statelessStep(rollingbackDropColumn),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertDropColumnDelRange,
				expectedDelRangeCnt: expectedDropColumnDelRangeCnt,
			},
		},
		model.ActionAddIndex: {
			mscStep:    runAddIndexStep,
			runStep:    runAddIndexStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			gc:         addIndexGC,
		},
		model.ActionDropIndex: {
			mscStep:    deferAfterCheck(precheckDropIndex),
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			gc: &actionGC{
				needGC:              dropIndexNeedGC,
				insertDelRange:      insertDropIndexDelRange,
				expectedDelRangeCnt: expectedDropIndexDelRangeCnt,
			},
		},
		model.ActionAddForeignKey: {
			mscStep:    stageToWriteReorg,
			runStep:    (*worker).onCreateForeignKey,
			cancelStep: cancelAddForeignKey,
			gc:         noActionGC,
		},
		model.ActionDropForeignKey: {
			mscStep:    deferAfterCheck(precheckDropForeignKey),
			runStep:    statelessStep(onDropForeignKey),
			cancelStep: cancelAtStatePublic,
			gc:         noActionGC,
		},
		model.ActionTruncateTable: {
			runStep:    (*worker).onTruncateTable,
			cancelStep: statelessStep(rollingbackTruncateTable),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertTruncateTableDelRange,
				expectedDelRangeCnt: expectedTruncateTableDelRangeCnt,
			},
		},
		model.ActionModifyColumn: {
			mscStep:    (*worker).onModifyColumn,
			runStep:    (*worker).onModifyColumn,
			cancelStep: statelessStep(rollingbackModifyColumn),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertModifyColumnDelRange,
				expectedDelRangeCnt: expectedModifyColumnDelRangeCnt,
			},
		},
		model.ActionRebaseAutoID: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onRebaseAutoIncrementIDType),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionRenameTable: {
			runStep:    (*worker).onRenameTable,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionSetDefaultValue: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onSetDefaultValue),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionShardRowID: {
			runStep:    (*worker).onShardRowID,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionModifyTableComment: {
			mscStep:    deferToCommit,
			runStep:    statelessStep(onModifyTableComment),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRenameIndex: {
			mscStep:    deferAfterCheck(precheckRenameIndex),
			runStep:    statelessStep(onRenameIndex),
			cancelStep: statelessStep(rollingbackRenameIndex),
			gc:         noActionGC,
		},
		model.ActionAddTablePartition: {
			runStep:    (*worker).onAddTablePartition,
			cancelStep: statelessStep(rollingbackAddTablePartition),
			gc:         noActionGC,
		},
		model.ActionDropTablePartition: {
			runStep:    (*worker).onDropTablePartition,
			cancelStep: statelessStep(rollingbackDropTablePartition),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertDropTablePartitionDelRange,
				expectedDelRangeCnt: expectedTablePartitionDelRangeCnt,
			},
		},
		model.ActionCreateView: {
			runStep:    statelessStep(onCreateView),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionModifyTableCharsetAndCollate: {
			mscStep:    deferAfterCheck(precheckModifyTableCharsetAndCollate),
			runStep:    (*worker).onModifyTableCharsetAndCollate,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionTruncateTablePartition: {
			runStep:    (*worker).onTruncateTablePartition,
			cancelStep: statelessStep(rollingbackTruncateTablePartition),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertTruncateTablePartitionDelRange,
				expectedDelRangeCnt: expectedTruncateTablePartitionDelRangeCnt,
			},
		},
		model.ActionDropView: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         noActionGC,
		},
		model.ActionRecoverTable: {
			runStep:    (*worker).onRecoverTable,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionModifySchemaCharsetAndCollate: {
			runStep:    statelessStep(onModifySchemaCharsetAndCollate),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionLockTable: {
			runStep:    statelessStep(onLockTables),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionUnlockTable: {
			runStep:    statelessStep(onUnlockTables),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRepairTable: {
			runStep:    statelessStep(onRepairTable),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionSetTiFlashReplica: {
			runStep:    (*worker).onSetTableFlashReplica,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionUpdateTiFlashReplicaStatus: {
			runStep:    statelessStep(onUpdateTiFlashReplicaStatus),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAddPrimaryKey: {
			mscStep:    runAddPrimaryKeyStep,
			runStep:    runAddPrimaryKeyStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			gc:         addIndexGC,
		},
		model.ActionDropPrimaryKey: {
			mscStep:    deferAfterCheck(precheckDropIndex),
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			gc: &actionGC{
				needGC:              gcUnlessCancelled,
				insertDelRange:      insertDropIndexDelRange,
				expectedDelRangeCnt: expectedDropIndexDelRangeCnt,
			},
		},
		model.ActionCreateSequence: {
			runStep:    statelessStep(onCreateSequence),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterSequence: {
			runStep:    statelessStep(onAlterSequence),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionDropSequence: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         noActionGC,
		},
		model.ActionModifyTableAutoIDCache: {
			runStep:    statelessStep(onModifyTableAutoIDCache),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionRebaseAutoRandomBase: {
			runStep:    statelessStep(onRebaseAutoRandomType),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterIndexVisibility: {
			mscStep:    deferAfterCheck(precheckAlterIndexVisibility),
			runStep:    sessionCtxStep(onAlterIndexVisibility),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionExchangeTablePartition: {
			runStep:    (*worker).onExchangeTablePartition,
			cancelStep: statelessStep(rollingbackExchangeTablePartition),
			gc:         noActionGC,
		},
		model.ActionAddCheckConstraint: {
			runStep:    (*worker).onAddCheckConstraint,
			cancelStep: statelessStep(rollingBackAddConstraint),
			gc:         noActionGC,
		},
		model.ActionDropCheckConstraint: {
			runStep:    statelessStep(onDropCheckConstraint),
			cancelStep: statelessStep(rollingBackDropConstraint),
			gc:         noActionGC,
		},
		model.ActionAlterCheckConstraint: {
			runStep:    (*worker).onAlterCheckConstraint,
			cancelStep: statelessStep(rollingBackAlterConstraint),
			gc:         noActionGC,
		},
		model.ActionRenameTables: {
			runStep:    (*worker).onRenameTables,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionAlterTableAttributes: {
			runStep:    statelessStep(onAlterTableAttributes),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTablePartitionAttributes: {
			runStep:    statelessStep(onAlterTablePartitionAttributes),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreatePlacementPolicy: {
			runStep:    statelessStep(onCreatePlacementPolicy),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterPlacementPolicy: {
			runStep:    statelessStep(onAlterPlacementPolicy),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionDropPlacementPolicy: {
			runStep:    statelessStep(onDropPlacementPolicy),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTablePartitionPlacement: {
			runStep:    statelessStep(onAlterTablePartitionPlacement),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionModifySchemaDefaultPlacement: {
			runStep:    statelessStep(onModifySchemaDefaultPlacement),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionAlterTablePlacement: {
			runStep:    statelessStep(onAlterTablePlacement),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterCacheTable: {
			runStep:    statelessStep(onAlterCacheTable),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterNoCacheTable: {
			runStep:    statelessStep(onAlterNoCacheTable),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreateTables: {
			runStep:    (*worker).onCreateTables,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionMultiSchemaChange: {
			runStep:    onMultiSchemaChange,
			cancelStep: cancelMultiSchemaChangeStep,
			gc: &actionGC{
				needGC:              gcSubJobs,
				insertDelRange:      insertJobIntoDeleteRangeTableMultiSchema,
				expectedDelRangeCnt: expectedMultiSchemaDelRangeCnt,
			},
		},
		model.ActionFlashbackCluster: {
			runStep:    (*worker).onFlashbackCluster,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRecoverSchema: {
			runStep:    (*worker).onRecoverSchema,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionReorganizePartition: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			gc:         reorganizePartitionGC,
		},
		model.ActionAlterTTLInfo: {
			runStep:    statelessStep(onTTLInfoChange),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTTLRemove: {
			runStep:    statelessStep(onTTLInfoRemove),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreateAffinityTableGroup: {
			runStep:    statelessStep(onCreateAffinityTableGroup),
			cancelStep: statelessStep(rollingbackCreateAffinityTableGroup),
			gc:         noActionGC,
		},
		model.ActionDropAffinityTableGroup: {
			runStep:    statelessStep(onDropAffinityTableGroup),
			cancelStep: cancelAtStatePublic,
			gc:         noActionGC,
		},
		model.ActionCreateResourceGroup: {
			runStep:    statelessStep(onCreateResourceGroup),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterResourceGroup: {
			runStep:    statelessStep(onAlterResourceGroup),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionDropResourceGroup: {
			runStep:    statelessStep(onDropResourceGroup),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTablePartitioning: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			gc:         reorganizePartitionGC,
		},
		model.ActionRemovePartitioning: {
			runStep:    (*worker).onReorganizePartition,
			cancelStep: statelessStep(onRollbackReorganizePartition),
			gc:         reorganizePartitionGC,
		},
		model.ActionAddColumnarIndex: {
			runStep:    (*worker).onCreateColumnarIndex,
			cancelStep: rollingbackAddColumanrIndex,
			gc:         noActionGC,
		},
		model.ActionModifyEngineAttribute: {
			mscStep:    deferAfterCheck(precheckModifyEngineAttribute),
			runStep:    (*worker).onModifyTableEngineAttribute,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTableMode: {
			runStep:    statelessStep(onAlterTableMode),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRefreshMeta: {
			runStep:    statelessStep(onRefreshMeta),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionModifySchemaReadOnly: {
			runStep:    (*worker).onModifySchemaReadOnly,
			cancelStep: statelessStep(rollbackModifySchemaReadOnly),
			gc:         noActionGC,
		},
		model.ActionAlterTableAffinity: {
			runStep:    statelessStep(onAlterTableAffinity),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreateMaskingPolicy: {
			runStep:    (*worker).onCreateMaskingPolicy,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterMaskingPolicy: {
			runStep:    (*worker).onAlterMaskingPolicy,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionDropMaskingPolicy: {
			runStep:    (*worker).onDropMaskingPolicy,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterTableSetRegionSplitPolicy: {
			runStep:    (*worker).onAlterTableSetRegionSplitPolicy,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreateMaterializedViewLog: {
			runStep:    (*worker).onCreateMaterializedViewLog,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionCreateMaterializedView: {
			runStep:    (*worker).onCreateMaterializedView,
			cancelStep: statelessStep(rollingbackCreateMaterializedView),
			gc: &actionGC{
				needGC:              createMaterializedViewNeedGC,
				insertDelRange:      insertCreateMaterializedViewDelRange,
				expectedDelRangeCnt: expectedCreateMaterializedViewDelRangeCnt,
			},
		},
		model.ActionDropMaterializedViewLog: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         dropTableGC,
		},
		model.ActionDropMaterializedView: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         dropTableGC,
		},
		model.ActionAlterMaterializedViewRefresh: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewRefresh),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterMaterializedViewLogPurge: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewLogPurge),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterMaterializedViewAttributes: {
			mscStep:    deferToCommit,
			runStep:    sessStep(onAlterMaterializedViewAttributes),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionMViewRefreshOutOfPlaceCutover: {
			runStep:    (*worker).onRefreshMaterializedViewCompleteOutOfPlaceCutover,
			cancelStep: cancelAtStateNone,
			gc: &actionGC{
				needGC:              mviewCutoverNeedGC,
				insertDelRange:      insertMViewCutoverDelRange,
				expectedDelRangeCnt: expectedMViewCutoverDelRangeCnt,
			},
		},
		model.ActionCreateMaterializedViewShadow: {
			runStep:    (*worker).onCreateMaterializedViewShadow,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionDropMaterializedViewShadow: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         dropTableGC,
		},
		model.ActionAlterTableAffinityPolicy: {
			runStep:    statelessStep(onAlterTableAffinityPolicy),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRecalculateStorageClassInterval: {
			runStep:    (*worker).onModifyTableEngineAttribute,
			cancelStep: cancelDirectly,
			gc:         noActionGC,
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

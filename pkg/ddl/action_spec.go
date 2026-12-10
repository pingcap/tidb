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
type insertDelRangeFunc func(ctx context.Context, wrapper DelRangeExecWrapper, job *model.Job, ea *elementIDAlloc) error
type expectedDelRangeCntFunc func(ctx delRangeCntCtx, job *model.Job) (int, error)
type fillSchemaDiffFunc func(diff *model.SchemaDiff, job *model.Job, jobCtx *jobContext, multiInfos ...schemaIDAndTableInfo) error
type finishJobFunc func(w *worker, job *model.Job, updateRawArgs bool) (bool, error)
type afterCommitHook func(w *worker, jobCtx *jobContext, job *model.Job)
type cancelCleanupFunc func(jobCtx *jobContext, job *model.Job) error

type actionGCMode uint8

const (
	gcModeUnset actionGCMode = iota
	gcModeNone
	gcModeEnabled
)

// actionGC bundles delete-range eligibility, range generation, and test sanity-check
// counting so an action cannot opt into GC without implementing cleanup.
type actionGC struct {
	mode                actionGCMode
	needGC              func(*model.Job) bool
	insertDelRange      insertDelRangeFunc
	expectedDelRangeCnt expectedDelRangeCntFunc
}

var noActionGC = actionGC{mode: gcModeNone}

func gcSpec(
	needGC func(*model.Job) bool,
	insert insertDelRangeFunc,
	expectedCnt expectedDelRangeCntFunc,
) actionGC {
	var wrappedCnt expectedDelRangeCntFunc
	if expectedCnt != nil {
		wrappedCnt = func(ctx delRangeCntCtx, job *model.Job) (int, error) {
			if job.IsCancelled() {
				return 0, nil
			}
			return expectedCnt(ctx, job)
		}
	}
	return actionGC{
		mode:                gcModeEnabled,
		needGC:              needGC,
		insertDelRange:      insert,
		expectedDelRangeCnt: wrappedCnt,
	}
}

func gcSpecWithCancelled(
	needGC func(*model.Job) bool,
	insert insertDelRangeFunc,
	expectedCnt expectedDelRangeCntFunc,
) actionGC {
	return actionGC{
		mode:                gcModeEnabled,
		needGC:              needGC,
		insertDelRange:      insert,
		expectedDelRangeCnt: expectedCnt,
	}
}

// actionSpec declares the worker-side execution, cancellation, delete-range GC,
// SchemaDiff, and finish/cleanup hooks for an active model.ActionType.
// Every active action must populate runStep, cancelStep, and gc (via noActionGC, gcSpec,
// or gcSpecWithCancelled). Optional lifecycle hooks (fillSchemaDiff, onFinish,
// onDoneAfterCommit, cleanupCancelledAffinity) default to standard single-table behavior when nil.
type actionSpec struct {
	runStep                  actionStepFunc
	cancelStep               actionStepFunc
	gc                       actionGC
	fillSchemaDiff           fillSchemaDiffFunc
	onFinish                 finishJobFunc
	onDoneAfterCommit        afterCommitHook
	cleanupCancelledAffinity cancelCleanupFunc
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

func schemaDiffJobOnly(fn func(*model.SchemaDiff, *model.Job)) fillSchemaDiffFunc {
	return func(diff *model.SchemaDiff, job *model.Job, _ *jobContext, _ ...schemaIDAndTableInfo) error {
		fn(diff, job)
		return nil
	}
}

func schemaDiffJobErr(fn func(*model.SchemaDiff, *model.Job) error) fillSchemaDiffFunc {
	return func(diff *model.SchemaDiff, job *model.Job, _ *jobContext, _ ...schemaIDAndTableInfo) error {
		return fn(diff, job)
	}
}

func schemaDiffJobCtx(fn func(*model.SchemaDiff, *model.Job, *jobContext)) fillSchemaDiffFunc {
	return func(diff *model.SchemaDiff, job *model.Job, jobCtx *jobContext, _ ...schemaIDAndTableInfo) error {
		fn(diff, job, jobCtx)
		return nil
	}
}

func schemaDiffJobCtxErr(fn func(*model.SchemaDiff, *model.Job, *jobContext) error) fillSchemaDiffFunc {
	return func(diff *model.SchemaDiff, job *model.Job, jobCtx *jobContext, _ ...schemaIDAndTableInfo) error {
		return fn(diff, job, jobCtx)
	}
}

func fillExchangeTablePartitionSchemaDiff(diff *model.SchemaDiff, job *model.Job, _ *jobContext, multiInfos ...schemaIDAndTableInfo) error {
	return SetSchemaDiffForExchangeTablePartition(diff, job, multiInfos...)
}

func fillMViewCutoverSchemaDiff(diff *model.SchemaDiff, _ *model.Job, jobCtx *jobContext, _ ...schemaIDAndTableInfo) error {
	SetSchemaDiffForMViewRefreshOutOfPlaceCutover(diff, jobCtx)
	return nil
}

func finishStep(fn func(w *worker, job *model.Job) error) finishJobFunc {
	return func(w *worker, job *model.Job, updateRawArgs bool) (bool, error) {
		return updateRawArgs, fn(w, job)
	}
}

func statelessAfterCommit(fn func(jobCtx *jobContext, job *model.Job)) afterCommitHook {
	return func(_ *worker, jobCtx *jobContext, job *model.Job) {
		fn(jobCtx, job)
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
			gc:         gcSpec(gcUnlessCancelled, insertDropSchemaDelRange, expectedDropSchemaDelRangeCnt),
		},
		model.ActionCreateTable: {
			runStep:                  (*worker).onCreateTable,
			cancelStep:               cancelDirectly,
			gc:                       noActionGC,
			fillSchemaDiff:           schemaDiffJobCtxErr(SetSchemaDiffForCreateTable),
			cleanupCancelledAffinity: deleteCreateTableAffinityGroups,
		},
		model.ActionDropTable: {
			runStep:        (*worker).onDropTableOrView,
			cancelStep:     errOnlyStep(rollingbackDropTableOrView),
			gc:             gcSpec(gcUnlessCancelled, insertDropTableDelRange, expectedDropTableDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForDropTable),
		},
		model.ActionAddColumn: {
			runStep:    (*worker).onAddColumn,
			cancelStep: statelessStep(rollingbackAddColumn),
			gc:         noActionGC,
		},
		model.ActionDropColumn: {
			runStep:    (*worker).onDropColumn,
			cancelStep: statelessStep(rollingbackDropColumn),
			gc:         gcSpec(gcUnlessCancelled, insertDropColumnDelRange, expectedDropColumnDelRangeCnt),
		},
		model.ActionAddIndex: {
			runStep:    runAddIndexStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			gc:         gcSpec(gcUnlessCancelled, insertAddIndexDelRange, expectedAddIndexDelRangeCnt),
		},
		model.ActionDropIndex: {
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			gc:         gcSpec(dropIndexNeedGC, insertDropIndexDelRange, expectedDropIndexDelRangeCnt),
		},
		model.ActionAddForeignKey: {
			runStep:    (*worker).onCreateForeignKey,
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionDropForeignKey: {
			runStep:    statelessStep(onDropForeignKey),
			cancelStep: cancelAtStatePublic,
			gc:         noActionGC,
		},
		model.ActionTruncateTable: {
			runStep:                  (*worker).onTruncateTable,
			cancelStep:               statelessStep(rollingbackTruncateTable),
			gc:                       gcSpec(gcUnlessCancelled, insertTruncateTableDelRange, expectedTruncateTableDelRangeCnt),
			fillSchemaDiff:           schemaDiffJobCtxErr(SetSchemaDiffForTruncateTable),
			cleanupCancelledAffinity: deleteTruncateTableReplacementAffinityGroups,
		},
		model.ActionModifyColumn: {
			runStep:    (*worker).onModifyColumn,
			cancelStep: statelessStep(rollingbackModifyColumn),
			gc:         gcSpec(gcUnlessCancelled, insertModifyColumnDelRange, expectedModifyColumnDelRangeCnt),
		},
		model.ActionRebaseAutoID: {
			runStep:    statelessStep(onRebaseAutoIncrementIDType),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionRenameTable: {
			runStep:        (*worker).onRenameTable,
			cancelStep:     cancelAtStateNone,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobCtxErr(SetSchemaDiffForRenameTable),
		},
		model.ActionSetDefaultValue: {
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
			runStep:    statelessStep(onModifyTableComment),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionRenameIndex: {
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
			runStep:        (*worker).onDropTablePartition,
			cancelStep:     statelessStep(rollingbackDropTablePartition),
			gc:             gcSpec(gcUnlessCancelled, insertDropTablePartitionDelRange, expectedTablePartitionDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForDropTablePartition),
		},
		model.ActionCreateView: {
			runStep:        statelessStep(onCreateView),
			cancelStep:     cancelDirectly,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobErr(SetSchemaDiffForCreateView),
		},
		model.ActionModifyTableCharsetAndCollate: {
			runStep:    statelessStep(onModifyTableCharsetAndCollate),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionTruncateTablePartition: {
			runStep:                  (*worker).onTruncateTablePartition,
			cancelStep:               statelessStep(rollingbackTruncateTablePartition),
			gc:                       gcSpec(gcUnlessCancelled, insertTruncateTablePartitionDelRange, expectedTruncateTablePartitionDelRangeCnt),
			fillSchemaDiff:           schemaDiffJobCtx(SetSchemaDiffForTruncateTablePartition),
			cleanupCancelledAffinity: deleteTruncatePartitionReplacementAffinityGroups,
		},
		model.ActionDropView: {
			runStep:    (*worker).onDropTableOrView,
			cancelStep: errOnlyStep(rollingbackDropTableOrView),
			gc:         noActionGC,
		},
		model.ActionRecoverTable: {
			runStep:        (*worker).onRecoverTable,
			cancelStep:     cancelDirectly,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForRecoverTable),
			onFinish:       finishStep(finishRecoverTable),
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
			runStep:    runAddPrimaryKeyStep,
			cancelStep: statelessStep(rollingbackAddIndex),
			gc:         gcSpec(gcUnlessCancelled, insertAddIndexDelRange, expectedAddIndexDelRangeCnt),
			onFinish:   finishAddPrimaryKey,
		},
		model.ActionDropPrimaryKey: {
			runStep:    sessionCtxStep(onDropIndex),
			cancelStep: sessionCtxStep(rollingbackDropIndex),
			gc:         gcSpec(gcUnlessCancelled, insertDropIndexDelRange, expectedDropIndexDelRangeCnt),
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
			runStep:    sessionCtxStep(onAlterIndexVisibility),
			cancelStep: cancelAtStateNone,
			gc:         noActionGC,
		},
		model.ActionExchangeTablePartition: {
			runStep:        (*worker).onExchangeTablePartition,
			cancelStep:     statelessStep(rollingbackExchangeTablePartition),
			gc:             noActionGC,
			fillSchemaDiff: fillExchangeTablePartitionSchemaDiff,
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
			runStep:        (*worker).onRenameTables,
			cancelStep:     cancelAtStateNone,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobCtxErr(SetSchemaDiffForRenameTables),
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
			onFinish:   finishAlterNoCacheTable,
		},
		model.ActionCreateTables: {
			runStep:                  (*worker).onCreateTables,
			cancelStep:               cancelDirectly,
			gc:                       noActionGC,
			fillSchemaDiff:           schemaDiffJobErr(SetSchemaDiffForCreateTables),
			onFinish:                 finishCreateTables,
			cleanupCancelledAffinity: deleteCreateTablesAffinityGroups,
		},
		model.ActionMultiSchemaChange: {
			runStep:    onMultiSchemaChange,
			cancelStep: cancelMultiSchemaChangeStep,
			gc:         gcSpec(gcSubJobs, insertJobIntoDeleteRangeTableMultiSchema, expectedMultiSchemaDelRangeCnt),
		},
		model.ActionFlashbackCluster: {
			runStep:        (*worker).onFlashbackCluster,
			cancelStep:     cancelDirectly,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobOnly(SetSchemaDiffForFlashbackCluster),
			onFinish:       finishStep(finishFlashbackCluster),
		},
		model.ActionRecoverSchema: {
			runStep:        (*worker).onRecoverSchema,
			cancelStep:     cancelAtStateNone,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobErr(SetSchemaDiffForRecoverSchema),
			onFinish:       finishStep(finishRecoverSchema),
		},
		model.ActionReorganizePartition: {
			runStep:        (*worker).onReorganizePartition,
			cancelStep:     statelessStep(onRollbackReorganizePartition),
			gc:             gcSpec(gcUnlessCancelled, insertReorganizePartitionDelRange, expectedTablePartitionDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForReorganizePartition),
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
			runStep:        (*worker).onReorganizePartition,
			cancelStep:     statelessStep(onRollbackReorganizePartition),
			gc:             gcSpec(gcUnlessCancelled, insertReorganizePartitionDelRange, expectedTablePartitionDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForPartitionModify),
		},
		model.ActionRemovePartitioning: {
			runStep:        (*worker).onReorganizePartition,
			cancelStep:     statelessStep(onRollbackReorganizePartition),
			gc:             gcSpec(gcUnlessCancelled, insertReorganizePartitionDelRange, expectedTablePartitionDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForPartitionModify),
		},
		model.ActionAddColumnarIndex: {
			runStep:    (*worker).onCreateColumnarIndex,
			cancelStep: rollingbackAddColumanrIndex,
			gc:         noActionGC,
		},
		model.ActionModifyEngineAttribute: {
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
			runStep:                  statelessStep(onAlterTableAffinity),
			cancelStep:               cancelDirectly,
			gc:                       noActionGC,
			onDoneAfterCommit:        statelessAfterCommit(cleanupAlterTableAffinityGroupsAfterCommit),
			cleanupCancelledAffinity: deleteAlterTableAffinityNewGroups,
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
			runStep:        (*worker).onCreateMaterializedViewLog,
			cancelStep:     cancelDirectly,
			gc:             noActionGC,
			fillSchemaDiff: schemaDiffJobCtxErr(SetSchemaDiffForCreateTable),
		},
		model.ActionCreateMaterializedView: {
			runStep:        (*worker).onCreateMaterializedView,
			cancelStep:     statelessStep(rollingbackCreateMaterializedView),
			gc:             gcSpec(createMaterializedViewNeedGC, insertCreateMaterializedViewDelRange, expectedCreateMaterializedViewDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtxErr(SetSchemaDiffForCreateTable),
		},
		model.ActionDropMaterializedViewLog: {
			runStep:        (*worker).onDropTableOrView,
			cancelStep:     errOnlyStep(rollingbackDropTableOrView),
			gc:             gcSpec(gcUnlessCancelled, insertDropTableDelRange, expectedDropTableDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForDropTable),
		},
		model.ActionDropMaterializedView: {
			runStep:        (*worker).onDropTableOrView,
			cancelStep:     errOnlyStep(rollingbackDropTableOrView),
			gc:             gcSpec(gcUnlessCancelled, insertDropTableDelRange, expectedDropTableDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForDropTable),
		},
		model.ActionAlterMaterializedViewRefresh: {
			runStep:    sessStep(onAlterMaterializedViewRefresh),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterMaterializedViewLogPurge: {
			runStep:    sessStep(onAlterMaterializedViewLogPurge),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionAlterMaterializedViewAttributes: {
			runStep:    sessStep(onAlterMaterializedViewAttributes),
			cancelStep: cancelDirectly,
			gc:         noActionGC,
		},
		model.ActionMViewRefreshOutOfPlaceCutover: {
			runStep:           (*worker).onRefreshMaterializedViewCompleteOutOfPlaceCutover,
			cancelStep:        cancelAtStateNone,
			gc:                gcSpecWithCancelled(mviewCutoverNeedGC, insertMViewCutoverDelRange, expectedMViewCutoverDelRangeCnt),
			fillSchemaDiff:    fillMViewCutoverSchemaDiff,
			onDoneAfterCommit: (*worker).cleanupMViewOutOfPlaceCutoverAfterCommit,
		},
		model.ActionCreateMaterializedViewShadow: {
			runStep:                  (*worker).onCreateMaterializedViewShadow,
			cancelStep:               cancelAtStateNone,
			gc:                       noActionGC,
			fillSchemaDiff:           schemaDiffJobCtxErr(SetSchemaDiffForCreateTable),
			cleanupCancelledAffinity: deleteCreateTableAffinityGroups,
		},
		model.ActionDropMaterializedViewShadow: {
			runStep:        (*worker).onDropTableOrView,
			cancelStep:     errOnlyStep(rollingbackDropTableOrView),
			gc:             gcSpec(gcUnlessCancelled, insertDropTableDelRange, expectedDropTableDelRangeCnt),
			fillSchemaDiff: schemaDiffJobCtx(SetSchemaDiffForDropTable),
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

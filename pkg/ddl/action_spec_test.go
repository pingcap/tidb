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
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func TestActionSpecsComplete(t *testing.T) {
	mscSupported := map[model.ActionType]bool{
		model.ActionAddColumn:                       true,
		model.ActionAddForeignKey:                   true,
		model.ActionAddIndex:                        true,
		model.ActionAddPrimaryKey:                   true,
		model.ActionModifyColumn:                    true,
		model.ActionDropColumn:                      true,
		model.ActionDropForeignKey:                  true,
		model.ActionDropIndex:                       true,
		model.ActionDropPrimaryKey:                  true,
		model.ActionRenameIndex:                     true,
		model.ActionAlterIndexVisibility:            true,
		model.ActionSetDefaultValue:                 true,
		model.ActionRebaseAutoID:                    true,
		model.ActionModifyTableComment:              true,
		model.ActionModifyTableCharsetAndCollate:    true,
		model.ActionModifyEngineAttribute:           true,
		model.ActionAlterMaterializedViewRefresh:    true,
		model.ActionAlterMaterializedViewLogPurge:   true,
		model.ActionAlterMaterializedViewAttributes: true,
	}
	specs := getActionSpecs()
	activeCount := 0
	for i := range specs {
		tp := model.ActionType(i)
		spec := specs[i]
		if tp.IsActive() {
			activeCount++
			require.NotNilf(t, spec.runStep, "active ActionType %s (%d) must declare runStep", tp, tp)
			require.NotNilf(t, spec.cancelStep, "active ActionType %s (%d) must declare cancelStep", tp, tp)
			require.NotNilf(t, spec.gc, "active ActionType %s (%d) must declare gc (use noActionGC to opt out)", tp, tp)
			if spec.gc == noActionGC {
				require.Nilf(t, spec.gc.needGC, "noActionGC must not set needGC")
				require.Nilf(t, spec.gc.insertDelRange, "noActionGC must not set insertDelRange")
				require.Nilf(t, spec.gc.expectedDelRangeCnt, "noActionGC must not set expectedDelRangeCnt")
			} else {
				require.NotNilf(t, spec.gc.needGC, "GC-enabled ActionType %s (%d) must declare needGC", tp, tp)
				require.NotNilf(t, spec.gc.insertDelRange, "GC-enabled ActionType %s (%d) must declare insertDelRange", tp, tp)
				require.NotNilf(t, spec.gc.expectedDelRangeCnt, "GC-enabled ActionType %s (%d) must declare expectedDelRangeCnt", tp, tp)
			}
		} else {
			require.Nilf(t, spec.runStep, "non-active ActionType %s (%d) must not declare runStep", tp, tp)
			require.Nilf(t, spec.cancelStep, "non-active ActionType %s (%d) must not declare cancelStep", tp, tp)
			require.Nilf(t, spec.gc, "non-active ActionType %s (%d) must not declare gc", tp, tp)
		}
		if mscSupported[tp] {
			require.NotNil(t, spec.mscStep, tp.String())
		} else {
			require.Nil(t, spec.mscStep, tp.String())
		}
	}
	require.Positive(t, activeCount)

	t.Run("reject a standalone action", func(t *testing.T) {
		job := &model.Job{Type: model.ActionDropTable, State: model.JobStateRunning, MultiSchemaInfo: &model.MultiSchemaInfo{Revertible: true}}
		_, err := stageMultiSchemaSubJob(nil, nil, job)
		require.True(t, dbterror.ErrInvalidDDLJob.Equal(err))
		require.True(t, job.IsCancelled())
	})
	t.Run("resume before publication", func(t *testing.T) {
		for _, tp := range []model.ActionType{model.ActionAddForeignKey, model.ActionAddColumn} {
			job := &model.Job{Type: tp, State: model.JobStateRunning, SchemaState: model.StateWriteReorganization, MultiSchemaInfo: &model.MultiSchemaInfo{Revertible: true}}
			ver, err := stageMultiSchemaSubJob(nil, nil, job)
			require.NoError(t, err)
			require.Zero(t, ver)
			require.False(t, job.MultiSchemaInfo.Revertible)
			require.Equal(t, model.StateWriteReorganization, job.SchemaState)
		}
	})
}

func TestActionSpecsDispatchAndEdgeCases(t *testing.T) {
	for _, state := range []model.SchemaState{model.StateWriteOnly, model.StateWriteReorganization} {
		job := &model.Job{
			Type: model.ActionAddForeignKey, State: model.JobStateCancelling,
			SchemaState: state, MultiSchemaInfo: &model.MultiSchemaInfo{},
		}
		_, err := cancelAddForeignKey(nil, nil, job)
		require.ErrorIs(t, err, dbterror.ErrCancelledDDLJob)
		require.True(t, job.IsRollingback())
	}

	// Unknown / deprecated / reserved action types are rejected cleanly.
	for _, tp := range []model.ActionType{
		model.ActionNone,
		model.ActionAddColumns,
		model.ActionDropColumns,
		model.ActionAlterTableStatsOptions,
		model.ActionAlterTableSoftDeleteInfo,
		model.ActionModifySchemaSoftDeleteAndActiveActive,
		model.ActionType(255),
	} {
		_, ok := lookupActionSpec(tp)
		require.Falsef(t, ok, "non-active ActionType %d must not be registered", tp)

		job := &model.Job{Type: tp, State: model.JobStateCancelling}
		ver, err := runCancelStep(nil, nil, job)
		require.Zero(t, ver)
		require.True(t, dbterror.ErrCancelledDDLJob.Equal(err))
		require.Equal(t, model.JobStateCancelled, job.State)

		require.False(t, JobNeedGC(&model.Job{Type: tp, State: model.JobStateDone}))

		cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, &model.Job{Type: tp, State: model.JobStateDone})
		require.NoError(t, err)
		require.Zero(t, cnt)
	}

	// Cancel-only-at-initial-state policies preserve StateNone vs StatePublic transitions.
	noneJob := &model.Job{Type: model.ActionAddForeignKey, State: model.JobStateCancelling, SchemaState: model.StateNone}
	ver, err := runCancelStep(nil, nil, noneJob)
	require.Zero(t, ver)
	require.True(t, dbterror.ErrCancelledDDLJob.Equal(err))
	require.Equal(t, model.JobStateCancelled, noneJob.State)

	handledJob := &model.Job{Type: model.ActionAddForeignKey, State: model.JobStateCancelling, SchemaState: model.StateWriteOnly}
	ver, err = runCancelStep(nil, nil, handledJob)
	require.Zero(t, ver)
	require.NoError(t, err)
	require.Equal(t, model.JobStateRunning, handledJob.State)

	dropFKPublic := &model.Job{Type: model.ActionDropForeignKey, State: model.JobStateCancelling, SchemaState: model.StatePublic}
	ver, err = runCancelStep(nil, nil, dropFKPublic)
	require.Zero(t, ver)
	require.True(t, dbterror.ErrCancelledDDLJob.Equal(err))
	require.Equal(t, model.JobStateCancelled, dropFKPublic.State)

	dropFKStarted := &model.Job{Type: model.ActionDropForeignKey, State: model.JobStateCancelling, SchemaState: model.StateWriteOnly}
	ver, err = runCancelStep(nil, nil, dropFKStarted)
	require.Zero(t, ver)
	require.NoError(t, err)
	require.Equal(t, model.JobStateRunning, dropFKStarted.State)

	// JobNeedGC warning suppression, columnar index exclusion, and real V1/V2 wire decode.
	warnJob := &model.Job{
		Type:    model.ActionDropColumn,
		State:   model.JobStateDone,
		Warning: dbterror.ErrCantDropFieldOrKey,
	}
	require.False(t, JobNeedGC(warnJob))

	decodeFreshJob := func(job *model.Job) *model.Job {
		raw, err := job.Encode(true)
		require.NoError(t, err)
		decoded := &model.Job{}
		require.NoError(t, decoded.Decode(raw))
		return decoded
	}

	for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		dropColIdxJob := &model.Job{Version: ver, Type: model.ActionDropIndex, State: model.JobStateDone}
		dropColIdxJob.FillFinishedArgs(&model.ModifyIndexArgs{
			OpType:    model.OpDropIndex,
			IndexArgs: []*model.IndexArg{{IsColumnar: true}},
		})
		decodedCol := decodeFreshJob(dropColIdxJob)
		require.False(t, JobNeedGC(decodedCol))
		cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decodedCol)
		require.NoError(t, err)
		require.Zero(t, cnt)

		dropNormIdxJob := &model.Job{Version: ver, Type: model.ActionDropIndex, State: model.JobStateDone}
		dropNormIdxJob.FillFinishedArgs(&model.ModifyIndexArgs{
			OpType:    model.OpDropIndex,
			IndexArgs: []*model.IndexArg{{IndexID: 7, IsColumnar: false}},
		})
		decodedNorm := decodeFreshJob(dropNormIdxJob)
		require.True(t, JobNeedGC(decodedNorm))
		cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decodedNorm)
		require.NoError(t, err)
		require.Equal(t, 1, cnt)

		cancelledDropIdxJob := &model.Job{Version: ver, Type: model.ActionDropIndex, State: model.JobStateCancelled}
		cancelledDropIdxJob.FillFinishedArgs(&model.ModifyIndexArgs{
			OpType:    model.OpDropIndex,
			IndexArgs: []*model.IndexArg{{IndexID: 7, IsColumnar: false}},
		})
		decodedCancelled := decodeFreshJob(cancelledDropIdxJob)
		require.False(t, JobNeedGC(decodedCancelled))
		cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decodedCancelled)
		require.NoError(t, err)
		require.Zero(t, cnt)
	}

	// Malformed V2 finished args (null args, empty slice, or nil first element) must not panic in JobNeedGC.
	for _, raw := range []string{`null`, `{"index_args":[]}`, `{"index_args":[null]}`} {
		malformedDropIdx := &model.Job{
			Version: model.JobVersion2,
			Type:    model.ActionDropIndex,
			State:   model.JobStateDone,
			RawArgs: []byte(raw),
		}
		require.Falsef(t, JobNeedGC(malformedDropIdx), "malformed drop index raw_args=%s should not need GC", raw)
	}
	require.False(t, JobNeedGC(&model.Job{
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateCancelled,
		RawArgs: []byte(`null`),
	}))

	// Multi-schema GC: nil info, cancelled parent with GC-eligible child, and nil sub-job safety.
	require.False(t, JobNeedGC(&model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone}))
	require.False(t, JobNeedGC(&model.Job{
		Type:  model.ActionMultiSchemaChange,
		State: model.JobStateCancelled,
		MultiSchemaInfo: &model.MultiSchemaInfo{
			SubJobs: []*model.SubJob{
				{Type: model.ActionDropColumn, State: model.JobStateDone},
			},
		},
	}))
	require.True(t, JobNeedGC(&model.Job{
		Type:  model.ActionMultiSchemaChange,
		State: model.JobStateDone,
		MultiSchemaInfo: &model.MultiSchemaInfo{
			SubJobs: []*model.SubJob{
				nil,
				{Type: model.ActionDropColumn, State: model.JobStateDone},
			},
		},
	}))

	// Freeze this parity oracle at the ActionTypes migrated into actionSpecs so
	// future DDL actions can add focused tests without duplicating rules here.
	const maxMigratedActionType = model.ActionRecalculateStorageClassInterval
	expectedNonCancelledGC := map[model.ActionType]bool{
		model.ActionDropSchema:                    true,
		model.ActionDropTable:                     true,
		model.ActionDropMaterializedView:          true,
		model.ActionDropMaterializedViewLog:       true,
		model.ActionDropMaterializedViewShadow:    true,
		model.ActionTruncateTable:                 true,
		model.ActionDropPrimaryKey:                true,
		model.ActionDropTablePartition:            true,
		model.ActionTruncateTablePartition:        true,
		model.ActionDropColumn:                    true,
		model.ActionModifyColumn:                  true,
		model.ActionAddIndex:                      true,
		model.ActionAddPrimaryKey:                 true,
		model.ActionReorganizePartition:           true,
		model.ActionRemovePartitioning:            true,
		model.ActionAlterTablePartitioning:        true,
		model.ActionMViewRefreshOutOfPlaceCutover: true,
	}
	for i := range int(maxMigratedActionType) + 1 {
		tp := model.ActionType(i)
		if !tp.IsActive() {
			continue
		}
		if tp == model.ActionCreateMaterializedView || tp == model.ActionDropIndex || tp == model.ActionMultiSchemaChange {
			continue
		}
		doneJob := &model.Job{Type: tp, State: model.JobStateDone}
		require.Equalf(t, expectedNonCancelledGC[tp], JobNeedGC(doneJob), "Done JobNeedGC mismatch for %s", tp)

		warnedJob := &model.Job{Type: tp, State: model.JobStateDone, Warning: dbterror.ErrCantDropFieldOrKey}
		require.Falsef(t, JobNeedGC(warnedJob), "ErrCantDropFieldOrKey must suppress JobNeedGC for %s", tp)

		if tp != model.ActionMViewRefreshOutOfPlaceCutover {
			cancelledJob := &model.Job{Type: tp, State: model.JobStateCancelled}
			require.Falsef(t, JobNeedGC(cancelledJob), "Cancelled JobNeedGC mismatch for %s", tp)
		}
	}
}

type fkAudit uint8

const (
	fkAuditNone fkAudit = iota
	fkAuditSingleTableTransition
	fkAuditRenameSync
	fkAuditNonSingleTableLifecycle
	fkAuditSubJobs
)

// Every active action declares its primary FK check. MODIFY COLUMN also synchronizes child references.
var auditedActionFKPolicies = map[model.ActionType]fkAudit{
	model.ActionCreateSchema:                    fkAuditNone,
	model.ActionDropSchema:                      fkAuditNonSingleTableLifecycle,
	model.ActionCreateTable:                     fkAuditNonSingleTableLifecycle,
	model.ActionDropTable:                       fkAuditNonSingleTableLifecycle,
	model.ActionAddColumn:                       fkAuditNone,
	model.ActionDropColumn:                      fkAuditSingleTableTransition,
	model.ActionAddIndex:                        fkAuditNone,
	model.ActionDropIndex:                       fkAuditSingleTableTransition,
	model.ActionAddForeignKey:                   fkAuditNonSingleTableLifecycle,
	model.ActionDropForeignKey:                  fkAuditNonSingleTableLifecycle,
	model.ActionTruncateTable:                   fkAuditNonSingleTableLifecycle,
	model.ActionModifyColumn:                    fkAuditSingleTableTransition,
	model.ActionRebaseAutoID:                    fkAuditNone,
	model.ActionRenameTable:                     fkAuditRenameSync,
	model.ActionSetDefaultValue:                 fkAuditNone,
	model.ActionShardRowID:                      fkAuditNone,
	model.ActionModifyTableComment:              fkAuditNone,
	model.ActionRenameIndex:                     fkAuditNone,
	model.ActionAddTablePartition:               fkAuditNone,
	model.ActionDropTablePartition:              fkAuditNone,
	model.ActionCreateView:                      fkAuditNonSingleTableLifecycle,
	model.ActionModifyTableCharsetAndCollate:    fkAuditSingleTableTransition,
	model.ActionTruncateTablePartition:          fkAuditNone,
	model.ActionDropView:                        fkAuditNone,
	model.ActionRecoverTable:                    fkAuditNonSingleTableLifecycle,
	model.ActionModifySchemaCharsetAndCollate:   fkAuditNone,
	model.ActionLockTable:                       fkAuditNone,
	model.ActionUnlockTable:                     fkAuditNone,
	model.ActionRepairTable:                     fkAuditNone,
	model.ActionSetTiFlashReplica:               fkAuditNone,
	model.ActionUpdateTiFlashReplicaStatus:      fkAuditNone,
	model.ActionAddPrimaryKey:                   fkAuditSingleTableTransition,
	model.ActionDropPrimaryKey:                  fkAuditSingleTableTransition,
	model.ActionCreateSequence:                  fkAuditNonSingleTableLifecycle,
	model.ActionAlterSequence:                   fkAuditNone,
	model.ActionDropSequence:                    fkAuditNone,
	model.ActionModifyTableAutoIDCache:          fkAuditNone,
	model.ActionRebaseAutoRandomBase:            fkAuditNone,
	model.ActionAlterIndexVisibility:            fkAuditNone,
	model.ActionExchangeTablePartition:          fkAuditNonSingleTableLifecycle,
	model.ActionAddCheckConstraint:              fkAuditNone,
	model.ActionDropCheckConstraint:             fkAuditNone,
	model.ActionAlterCheckConstraint:            fkAuditNone,
	model.ActionRenameTables:                    fkAuditRenameSync,
	model.ActionAlterTableAttributes:            fkAuditNone,
	model.ActionAlterTablePartitionAttributes:   fkAuditNone,
	model.ActionCreatePlacementPolicy:           fkAuditNone,
	model.ActionAlterPlacementPolicy:            fkAuditNone,
	model.ActionDropPlacementPolicy:             fkAuditNone,
	model.ActionAlterTablePartitionPlacement:    fkAuditNone,
	model.ActionModifySchemaDefaultPlacement:    fkAuditNone,
	model.ActionAlterTablePlacement:             fkAuditNone,
	model.ActionAlterCacheTable:                 fkAuditNone,
	model.ActionAlterNoCacheTable:               fkAuditNone,
	model.ActionCreateTables:                    fkAuditNonSingleTableLifecycle,
	model.ActionMultiSchemaChange:               fkAuditSubJobs,
	model.ActionFlashbackCluster:                fkAuditNone,
	model.ActionRecoverSchema:                   fkAuditNonSingleTableLifecycle,
	model.ActionReorganizePartition:             fkAuditNone,
	model.ActionAlterTTLInfo:                    fkAuditSingleTableTransition,
	model.ActionAlterTTLRemove:                  fkAuditNone,
	model.ActionCreateResourceGroup:             fkAuditNone,
	model.ActionAlterResourceGroup:              fkAuditNone,
	model.ActionDropResourceGroup:               fkAuditNone,
	model.ActionCreateAffinityTableGroup:        fkAuditNone,
	model.ActionDropAffinityTableGroup:          fkAuditNone,
	model.ActionAlterTablePartitioning:          fkAuditSingleTableTransition,
	model.ActionRemovePartitioning:              fkAuditNone,
	model.ActionAddColumnarIndex:                fkAuditNone,
	model.ActionModifyEngineAttribute:           fkAuditNone,
	model.ActionAlterTableMode:                  fkAuditNone,
	model.ActionRefreshMeta:                     fkAuditNone,
	model.ActionModifySchemaReadOnly:            fkAuditNone,
	model.ActionAlterTableAffinity:              fkAuditNone,
	model.ActionCreateMaskingPolicy:             fkAuditNone,
	model.ActionAlterMaskingPolicy:              fkAuditNone,
	model.ActionDropMaskingPolicy:               fkAuditNone,
	model.ActionAlterTableSetRegionSplitPolicy:  fkAuditNone,
	model.ActionCreateMaterializedViewLog:       fkAuditNonSingleTableLifecycle,
	model.ActionCreateMaterializedView:          fkAuditNonSingleTableLifecycle,
	model.ActionDropMaterializedViewLog:         fkAuditNone,
	model.ActionDropMaterializedView:            fkAuditNone,
	model.ActionAlterMaterializedViewRefresh:    fkAuditNone,
	model.ActionAlterMaterializedViewLogPurge:   fkAuditNone,
	model.ActionAlterMaterializedViewAttributes: fkAuditNone,
	model.ActionMViewRefreshOutOfPlaceCutover:   fkAuditNone,
	model.ActionCreateMaterializedViewShadow:    fkAuditNonSingleTableLifecycle,
	model.ActionDropMaterializedViewShadow:      fkAuditNone,
	model.ActionAlterTableAffinityPolicy:        fkAuditNone,
	model.ActionRecalculateStorageClassInterval: fkAuditNone,
}

func TestActionFKPolicies(t *testing.T) {
	for i, spec := range getActionSpecs() {
		action := model.ActionType(i)
		policy, declared := auditedActionFKPolicies[action]
		require.Equalf(t, spec.runStep != nil, declared, "FK policy for %s (%d)", action, i)
		if declared && action != model.ActionMultiSchemaChange {
			rewrite := mayUpdateForeignKeyChildren(&model.Job{Type: action})
			want := policy == fkAuditRenameSync || action == model.ActionModifyColumn
			require.Equalf(t, want, rewrite,
				"FK child rewrite for %s (%d)", action, i)
		}
	}
	job := &model.Job{
		Type: model.ActionMultiSchemaChange,
		MultiSchemaInfo: &model.MultiSchemaInfo{
			SubJobs: []*model.SubJob{{Type: model.ActionAddIndex}},
		},
	}
	require.False(t, mayUpdateForeignKeyChildren(job))
	job.MultiSchemaInfo.SubJobs = append(job.MultiSchemaInfo.SubJobs, &model.SubJob{Type: model.ActionModifyColumn})
	require.True(t, mayUpdateForeignKeyChildren(job))
}

type fkLookupFailure struct {
	infoschema.InfoSchema
	err error
}

func (is fkLookupFailure) TableInfoByName(_, _ ast.CIStr) (*model.TableInfo, error) {
	return nil, is.err
}

func (is fkLookupFailure) SchemaSimpleTableInfos(context.Context, ast.CIStr) ([]*model.TableNameInfo, error) {
	return nil, is.err
}

func TestValidateTableTransitionGuard(t *testing.T) {
	defer vardef.EnableForeignKey.Store(vardef.EnableForeignKey.Load())
	vardef.EnableForeignKey.Store(true)
	name := ast.NewCIStr
	col := &model.ColumnInfo{ID: 1, Name: name("a"), State: model.StatePublic}
	col.SetType(mysql.TypeVarchar)
	col.SetFlen(10)
	parent := &model.TableInfo{
		ID: 1, Name: name("p"), State: model.StatePublic, Columns: []*model.ColumnInfo{col},
		Indices: []*model.IndexInfo{{
			ID: 1, Name: name("idx"), State: model.StatePublic,
			Columns: []*model.IndexColumn{{Name: col.Name, Length: -1}},
		}},
	}
	child := parent.Clone()
	child.ID, child.Name = 2, name("c")
	child.ForeignKeys = []*model.FKInfo{{
		Name: name("fk"), Version: model.FKVersion1, State: model.StatePublic,
		Cols: []ast.CIStr{col.Name}, RefCols: []ast.CIStr{col.Name},
		RefSchema: name("test"), RefTable: parent.Name, OnDelete: int(ast.ReferOptionSetNull),
	}}
	is := &recoverTableForeignKeyInfoSchema{
		InfoSchema: infoschema.MockInfoSchema([]*model.TableInfo{parent, child}),
	}
	ref := &model.ReferredFKInfo{
		ChildSchema: name("test"), ChildTable: child.Name, ChildFKName: name("fk"), Cols: []ast.CIStr{col.Name},
	}

	cache := infoschema.NewCache(nil, 1)
	cache.Insert(is, 0)
	ctx := &jobContext{infoCache: cache}
	db, ok := is.SchemaByName(name("test"))
	require.True(t, ok)
	t.Run("Constraint identity", func(t *testing.T) {
		target := &model.FKInfo{Name: name("target"), State: model.StateWriteOnly}
		other := &model.FKInfo{Name: name("other"), State: model.StatePublic}
		tbl := &model.TableInfo{ForeignKeys: []*model.FKInfo{target, other}}
		for _, state := range []model.SchemaState{model.StateWriteReorganization, model.StatePublic} {
			require.NoError(t, setForeignKeyState(tbl, name("TARGET"), state))
			require.Equal(t, state, target.State)
			require.Equal(t, model.StatePublic, other.State)
		}
		require.Error(t, setForeignKeyState(tbl, name("missing"), model.StateNone))
		require.Equal(t, model.StatePublic, target.State)
		require.Equal(t, model.StatePublic, other.State)
	})
	t.Run("MissingRenameSchema", func(t *testing.T) {
		job := &model.Job{Type: model.ActionRenameTable, State: model.JobStateRunning}
		mut, err := newFKMutator(ctx, job)
		require.NoError(t, err)
		mut.addRenamed(db.Name, parent.Name, 999, parent)
		err = mut.rewriteAfterRename()
		require.True(t, isFKError(err))
		require.ErrorIs(t, err, infoschema.ErrDatabaseNotExists)
		require.Equal(t, model.JobStateRunning, job.State)
		require.ErrorIs(t, handleFKError(job, model.StateNone, err), infoschema.ErrDatabaseNotExists)
		require.Equal(t, model.JobStateCancelled, job.State)
	})
	t.Run("Same index loses coverage", func(t *testing.T) {
		for _, tp := range []byte{mysql.TypeVarchar, mysql.TypeBlob} {
			p, c := parent.Clone(), child.Clone()
			p.Columns[0].SetType(tp)
			c.Columns[0].SetType(tp)
			snapshot := &recoverTableForeignKeyInfoSchema{InfoSchema: infoschema.MockInfoSchema([]*model.TableInfo{p, c})}
			for _, old := range []*model.TableInfo{p, c} {
				snapshot.referred = nil
				if old == p {
					snapshot.referred = []*model.ReferredFKInfo{ref}
				}
				old.Indices[0].Columns[0].Length = 10
				next := old.Clone()
				next.Columns[0].SetFlen(20)
				err := validateFK(snapshot, nil, fkOpTransition{schema: "test", oldTbl: old, newTbl: next})
				require.ErrorIsf(t, err, dbterror.ErrDropIndexNeededInForeignKey, "%s type %d", old.Name, tp)
			}
		}
	})

	t.Run("Eligibility and lifecycle", func(t *testing.T) {
		defer vardef.EnableForeignKey.Store(true)
		defer func() { is.referred = nil }()
		partition, ttl := infoschema.ErrForeignKeyOnPartitioned, dbterror.ErrUnsupportedTTLReferencedByFK
		exchange, invalid := dbterror.ErrPartitionExchangeForeignKey, infoschema.ErrCannotAddForeign
		checkLifecycle := func(tbl *model.TableInfo, wantTTL, wantPartition, wantExchange error) {
			t.Helper()
			validate := func(action model.ActionType) error {
				return validateFK(is, nil, fkOpIsolate{schema: "test", tbl: tbl, action: action})
			}
			require.ErrorIs(t, validate(model.ActionAlterTTLInfo), wantTTL)
			require.ErrorIs(t, validate(model.ActionAlterTablePartitioning), wantPartition)
			require.ErrorIs(t, validate(model.ActionExchangeTablePartition), wantExchange)
		}
		legacy := child.Clone()
		legacy.ForeignKeys[0].Version = model.FKVersion0
		stale := *ref
		stale.ChildTable = name("missing")
		for _, enabled := range []bool{true, false} {
			vardef.EnableForeignKey.Store(enabled)
			is.referred = nil
			checkLifecycle(legacy, nil, nil, exchange)
			checkLifecycle(child, nil, partition, exchange)
			is.referred = []*model.ReferredFKInfo{&stale}
			checkLifecycle(parent, nil, nil, nil)
			is.referred = []*model.ReferredFKInfo{ref}
			for _, tc := range []struct {
				tbl               model.TableInfo
				asParent, asChild error
			}{
				{model.TableInfo{}, nil, nil},
				{model.TableInfo{Partition: &model.PartitionInfo{Enable: true}}, partition, partition},
				{model.TableInfo{TTLInfo: &model.TTLInfo{}}, ttl, nil},
				{model.TableInfo{TempTableType: model.TempTableGlobal}, invalid, invalid},
				{model.TableInfo{View: &model.ViewInfo{}}, invalid, invalid},
				{model.TableInfo{Sequence: &model.SequenceInfo{}}, invalid, invalid},
				{model.TableInfo{MaterializedView: &model.MaterializedViewInfo{}}, invalid, invalid},
				{model.TableInfo{MaterializedViewLog: &model.MaterializedViewLogInfo{}}, invalid, invalid},
				{model.TableInfo{MaterializedViewShadow: &model.MaterializedViewShadowInfo{}}, invalid, invalid},
			} {
				tbl := &tc.tbl
				tbl.Name, tbl.Columns, tbl.Indices = parent.Name, parent.Columns, parent.Indices
				require.ErrorIs(t, checkFKTableEligibility(tbl, true), tc.asParent)
				require.ErrorIs(t, checkFKTableEligibility(tbl, false), tc.asChild)
				checkLifecycle(tbl, ttl, partition, exchange)
				require.ErrorIs(t, validateFK(is, nil, fkOpAdd{schema: "test", tbl: tbl}), tc.asParent)
			}
		}
		// The owner must still reject these transitions with FK enforcement disabled.
		vardef.EnableForeignKey.Store(false)
		job := &model.Job{Type: model.ActionAlterTTLInfo, SchemaName: "test"}
		next := parent.Clone()
		next.TTLInfo = &model.TTLInfo{}
		require.ErrorIs(t, validateTableFKTransition(ctx, job, next), ttl)
		is.referred = nil
		next = child.Clone()
		next.Partition = &model.PartitionInfo{Enable: true}
		job.Type = model.ActionAlterTablePartitioning
		require.ErrorIs(t, validateTableFKTransition(ctx, job, next), partition)
	})
	t.Run("Incoming lookups", func(t *testing.T) {
		is.referred = []*model.ReferredFKInfo{ref}
		defer func() { is.referred = nil }()
		info := &model.RecoverTableInfo{TableInfo: parent}
		transient := errors.New("snapshot unavailable")
		reader := &recoverTableForeignKeySnapshotReader{err: errors.Trace(transient)}
		require.Same(t, reader.err, validateFK(is, nil, fkOpRecover{
			schema: "test", snap: reader,
			info: &model.RecoverTableInfo{TableInfo: child, OldSchemaName: "test", OldTableName: "old", SnapshotTS: 1},
		}))

		runningJob := func(action model.ActionType) *model.Job {
			return &model.Job{
				Type: action, State: model.JobStateRunning,
				SchemaState: model.StateWriteOnly,
			}
		}
		checkLookup := func(op fkOp, action model.ActionType) {
			t.Helper()
			for _, cause := range []error{transient, errors.Trace(transient)} {
				failure := fkLookupFailure{InfoSchema: is, err: cause}
				job := runningJob(action)
				require.Samef(t, cause, validateFK(failure, nil, op), "%T", op)
				err := validateFK(failure, job, op)
				require.Samef(t, cause, err, "%T", op)
				require.False(t, isFKError(err))
				require.Same(t, cause, handleFKError(job, job.SchemaState, err))
				require.Equal(t, model.JobStateRunning, job.State)
			}
		}
		for _, op := range []fkOp{
			fkOpRename{{"test", "old"}: {schemaID: db.ID, tblInfo: parent}},
			fkOpAdd{schema: "test", tbl: parent},
			fkOpDrop{targets: []ast.Ident{{Schema: name("test"), Name: parent.Name}}, action: model.ActionDropTable, fkCheck: true},
			fkOpIsolate{schema: "test", tbl: parent, action: model.ActionAlterTTLInfo},
			fkOpDropCol{schema: "test", tbl: parent, col: "a"},
			fkOpDropIdx{schema: "test", tbl: parent, idx: parent.Indices[0]},
			fkOpModifyCol{schema: "test", tbl: parent, oldCol: col, newCol: col.Clone()},
			fkOpRecover{schema: "test", info: info},
			fkOpRecoverSchema{schema: "test", oldSchema: "test", tables: []*model.RecoverTableInfo{info}},
			fkOpTransition{schema: "test", oldTbl: parent, newTbl: parent.Clone()},
		} {
			checkLookup(op, model.ActionNone)
			require.NoError(t, validateFK(fkLookupFailure{is, infoschema.ErrTableNotExists}, nil, op), "%T", op)
		}
		checkLookup(fkOpAdd{schema: "test", tbl: parent, fkCheck: true}, model.ActionCreateTable)
		checkLookup(fkOpDrop{action: model.ActionDropSchema, ctx: t.Context(), schema: db.Name, fkCheck: true}, model.ActionDropSchema)
		stale := &recoverTableForeignKeyInfoSchema{
			InfoSchema: infoschema.MockInfoSchema([]*model.TableInfo{parent}),
			referred:   is.referred,
		}
		require.NoError(t, (fkValidator{fkGraph: fkGraph{stale}}).validateIncoming("test", parent))
		require.NoError(t, validateFK(stale, nil, fkOpRecover{schema: "test", info: info}))
		other, err := (fkGraph{is: stale.InfoSchema}).oppositeColumn(fkEdge{child: ref}, 0)
		require.NoError(t, err)
		require.Nil(t, other)
		for _, old := range []*model.TableInfo{parent, child} {
			if old == child {
				is.referred = nil
			}
			next := old.Clone()
			next.Columns[0].SetFlen(20)
			op := fkOpTransition{schema: "test", oldTbl: old, newTbl: next}
			checkLookup(op, model.ActionModifyColumn)
			require.NoError(t, validateFK(is, runningJob(model.ActionModifyColumn), op))
		}
		add := fkOpAdd{schema: "test", tbl: child, edge: child.ForeignKeys[0]}
		for _, enabled := range []bool{false, true} {
			add.fkCheck = enabled
			checkLookup(add, model.ActionAddForeignKey)
			for _, missing := range []error{infoschema.ErrTableNotExists, infoschema.ErrDatabaseNotExists} {
				err := validateFK(fkLookupFailure{is, missing}, &model.Job{Type: model.ActionAddForeignKey}, add)
				if enabled {
					require.True(t, isFKError(err))
					require.ErrorIs(t, err, infoschema.ErrForeignKeyCannotOpenParent)
				} else {
					require.NoError(t, err)
				}
			}
		}
	})
	t.Run("OwnerFKSnapshot", func(t *testing.T) {
		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		defer store.Close()
		txn, err := store.Begin()
		require.NoError(t, err)
		defer txn.Rollback()
		m := meta.NewMutator(txn)
		require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: db.ID, Name: db.Name}))
		cache := infoschema.NewCache(nil, 1)
		cache.Insert(&recoverTableForeignKeyInfoSchema{
			InfoSchema: is.InfoSchema,
			referred:   []*model.ReferredFKInfo{ref},
		}, 0)
		ctx := &jobContext{infoCache: cache, metaMut: m}
		job := &model.Job{Type: model.ActionRenameTable, State: model.JobStateRunning}
		v, err := m.GenSchemaVersion()
		require.NoError(t, err)
		_, err = m.GenSchemaVersion()
		require.NoError(t, err)
		checkRetry := func(err error) {
			t.Helper()
			require.Error(t, err)
			require.False(t, isFKError(err))
			require.True(t, isRetryableJobError(err, job.ErrorCount))
			require.Same(t, err, handleFKError(job, job.SchemaState, err))
			require.Equal(t, model.JobStateRunning, job.State)
			require.True(t, resolveStepOutcome(job, runStepResult{err: err}).discardWrites)
		}
		// Both allocated versions are empty. Only the missing transaction child should fail.
		mut, err := newFKMutator(ctx, job)
		require.NoError(t, err)
		checkRetry(mut.rewrite(fkTable{"test", "p"}, func(*model.FKInfo) bool { return true }))

		// The newest empty version must not hide an earlier unapplied diff.
		require.NoError(t, m.SetSchemaDiff(&model.SchemaDiff{Version: v, Type: model.ActionRenameTable}))
		_, err = ownerFKInfoSchema(ctx)
		checkRetry(err)
		_, err = newFKMutator(ctx, job)
		checkRetry(err)
		job.Type = model.ActionDropTable
		op := fkOpDrop{action: job.Type, fkCheck: true, targets: []ast.Ident{{Schema: db.Name, Name: parent.Name}}}
		checkRetry(validateOwnerFK(ctx, job, op))
		checkRetry(validateTableFKTransition(ctx, job, parent))

		cache.Insert(infoschema.MockInfoSchemaWithSchemaVer([]*model.TableInfo{parent}, v), 0)
		require.NoError(t, validateOwnerFK(ctx, job, op))
	})
	t.Run("AffectedChildren", func(t *testing.T) {
		other := *ref
		other.ChildSchema = name("other")
		graph := fkGraph{is: &recoverTableForeignKeyInfoSchema{
			referred: []*model.ReferredFKInfo{ref, &other, ref},
		}}
		targets := []ast.Ident{{Schema: name("test"), Name: parent.Name}}
		children := graph.affectedChildren(targets, "a")
		first := model.InvolvingSchemaInfo{
			Database: "test",
			Table:    "c",
		}
		second := first
		second.Database = "other"
		require.Equal(t, []model.InvolvingSchemaInfo{first, second}, children)
		shared := second
		shared.Mode = model.SharedInvolving
		policy := model.InvolvingSchemaInfo{Policy: "p"}
		group := model.InvolvingSchemaInfo{ResourceGroup: "g"}
		affinity1 := model.InvolvingSchemaInfo{AffinityTableGroup: "g1"}
		affinity2 := model.InvolvingSchemaInfo{AffinityTableGroup: "g2"}
		dst := []model.InvolvingSchemaInfo{shared, policy, shared}
		got := appendInvolvingSchemaInfo(dst, append(children, group, shared, first, affinity1, affinity2, affinity1)...)
		require.Equal(t, []model.InvolvingSchemaInfo{second, policy, first, group, affinity1, affinity2}, got)
	})
	check := func(t *testing.T, old, next *model.TableInfo, want error) {
		t.Helper()
		is.referred = nil
		if old.ID == parent.ID {
			is.referred = []*model.ReferredFKInfo{ref}
		}
		job := &model.Job{State: model.JobStateRunning}
		op := fkOpTransition{schema: "test", oldTbl: old, newTbl: next}
		err := validateFK(is, job, op)
		require.ErrorIs(t, err, want)
		require.Equal(t, want != nil, isFKError(err))
		require.Equal(t, model.JobStateRunning, job.State)
	}
	t.Run("OriginalName", func(t *testing.T) {
		next := parent.Clone()
		next.Name = name("renamed")
		next.Indices = nil
		check(t, parent, next, dbterror.ErrDropIndexNeededInForeignKey)
		require.Equal(t, parent.Name.L, is.table)
	})
	t.Run("FailureState", func(t *testing.T) {
		is.referred = nil
		next := child.Clone()
		next.Columns[0].AddFlag(mysql.NotNullFlag)
		for _, tc := range []struct {
			action model.ActionType
			state  model.SchemaState
			want   model.JobState
		}{
			{model.ActionAddPrimaryKey, model.StateWriteReorganization, model.JobStateCancelling},
			{model.ActionModifyColumn, model.StateNone, model.JobStateCancelled},
			{model.ActionModifyColumn, model.StateWriteOnly, model.JobStateCancelling},
			{model.ActionRecoverTable, model.StateWriteOnly, model.JobStateCancelled},
			{model.ActionRecoverSchema, model.StateWriteOnly, model.JobStateCancelled},
			{model.ActionDropTable, model.StatePublic, model.JobStateCancelled},
			{model.ActionDropSchema, model.StatePublic, model.JobStateCancelled},
			{model.ActionDropColumn, model.StatePublic, model.JobStateCancelled},
			{model.ActionDropIndex, model.StatePublic, model.JobStateCancelled},
		} {
			job := &model.Job{
				Type: tc.action, SchemaState: tc.state, State: model.JobStateRunning, SchemaName: "test",
			}
			err := validateTableFKTransition(ctx, job, next)
			require.ErrorIs(t, err, infoschema.ErrForeignKeyColumnNotNull)
			require.True(t, isFKError(err))
			require.Equal(t, model.JobStateRunning, job.State)
			cause := handleFKError(job, tc.state, err)
			require.Same(t, errors.Cause(err), errors.Cause(cause))
			require.ErrorIs(t, cause, infoschema.ErrForeignKeyColumnNotNull)
			require.False(t, isFKError(cause))
			require.Equal(t, tc.want, job.State, tc.action.String())
		}
	})
	t.Run("ModifyColumnEntryState", func(t *testing.T) {
		job := &model.Job{
			Type: model.ActionModifyColumn, State: model.JobStateRunning,
			SchemaState: model.StatePublic,
		}
		entry := model.StateWriteReorganization
		cause := infoschema.ErrForeignKeyColumnNotNull
		require.Same(t, cause, handleFKError(job, entry, cause))
		require.Equal(t, model.JobStateRunning, job.State)
		require.Equal(t, model.StatePublic, job.SchemaState)

		err := fkError{err: cause}
		require.Same(t, cause, handleFKError(job, entry, err))
		require.Equal(t, model.JobStateCancelling, job.State)
		require.Equal(t, entry, job.SchemaState)

		job.State = model.JobStateRollingback
		require.Same(t, cause, handleFKError(job, entry, err))
		require.Equal(t, model.JobStateRollingback, job.State)
	})
	t.Run("SharedVersion", func(t *testing.T) {
		is.referred = nil
		// Both drops must fail before the worker needs a metadata transaction.
		for _, tp := range []model.ActionType{model.ActionDropIndex, model.ActionDropColumn} {
			job := &model.Job{
				Type: tp, SchemaName: "test", TableID: child.ID, State: model.JobStateRunning,
				MultiSchemaInfo: &model.MultiSchemaInfo{SkipVersion: true},
			}
			next := child.Clone()
			next.Indices[0].State = model.StateWriteOnly
			want := dbterror.ErrDropIndexNeededInForeignKey
			if tp == model.ActionDropColumn {
				next.Columns[0].State = model.StateWriteOnly
				want = dbterror.ErrFkColumnCannotDrop
			}
			_, err := updateVersionAndTableInfo(ctx, job, next, true)
			require.ErrorIs(t, err, want)
			require.True(t, isFKError(err))
			require.Equal(t, model.JobStateRunning, job.State)
		}
	})
	for _, old := range []*model.TableInfo{parent, child} {
		t.Run(old.Name.L, func(t *testing.T) {
			next := old.Clone()
			next.Comment = "unchanged FK"
			check(t, old, next, nil)

			if old == parent {
				ttl := old.Clone()
				ttl.TTLInfo = &model.TTLInfo{}
				check(t, old, ttl, dbterror.ErrUnsupportedTTLReferencedByFK)
			}
			next.Partition = &model.PartitionInfo{Enable: true}
			check(t, old, next, infoschema.ErrForeignKeyOnPartitioned)
			job := &model.Job{State: model.JobStateRollingback}
			require.NoError(t, validateTableFKTransition(nil, job, next))

			next = old.Clone()
			next.Columns[0].SetFlen(20)
			check(t, old, next, nil)
			next.Columns[0].Name, next.Indices[0].Columns[0].Name = name("b"), name("b")
			dropErr := dbterror.ErrFkColumnCannotDropChild
			if old == child {
				next.ForeignKeys[0].Cols = []ast.CIStr{name("b")}
				dropErr = dbterror.ErrFkColumnCannotDrop
			}
			check(t, old, next, nil)
			next.Indices[0].ID = 2
			check(t, old, next, nil)

			incompatible, indexErr := dbterror.ErrFKIncompatibleColumns, dbterror.ErrDropIndexNeededInForeignKey
			for _, tc := range []struct {
				base   *model.TableInfo
				change func(*model.TableInfo)
				want   error
			}{
				{old, func(n *model.TableInfo) { n.Columns[0].State = model.StateWriteOnly }, dropErr},
				{old, func(n *model.TableInfo) { n.Indices = nil }, indexErr},
				{next, func(n *model.TableInfo) { n.Indices[0].State = model.StateWriteOnly }, indexErr},
				{next, func(n *model.TableInfo) { n.Columns[0].SetType(mysql.TypeLong) }, incompatible},
				{next, func(n *model.TableInfo) { n.Columns[0].SetCharset("latin1") }, incompatible},
				{next, func(n *model.TableInfo) { n.Columns[0].SetCollate("latin1_bin") }, incompatible},
			} {
				bad := tc.base.Clone()
				tc.change(bad)
				check(t, old, bad, tc.want)
			}

			// Row reorg swaps public and changing columns, reversing the dependency.
			before := old.Clone()
			changing := col.Clone()
			changing.ID, changing.Offset = 2, 1
			changing.Name, changing.State = name("changing"), model.StateWriteReorganization
			changing.ChangeStateInfo = &model.ChangeStateInfo{DependencyColumnOffset: 0}
			before.Columns = append(before.Columns, changing)
			next.Columns[0].ID = 2
			removing := col.Clone()
			removing.Name, removing.State, removing.Offset = name("removing"), model.StateWriteOnly, 1
			removing.ChangeStateInfo = &model.ChangeStateInfo{DependencyColumnOffset: 0}
			next.Columns = append(next.Columns, removing)
			check(t, before, next, nil)
			next.Columns[0].SetType(mysql.TypeLong)
			check(t, before, next, dbterror.ErrFKIncompatibleColumns)
		})
	}
}

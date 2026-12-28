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
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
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

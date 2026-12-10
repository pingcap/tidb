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
	"encoding/hex"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func TestActionSpecsComplete(t *testing.T) {
	specs := getActionSpecs()
	activeCount := 0
	for i := range specs {
		tp := model.ActionType(i)
		spec := specs[i]
		if tp.IsActive() {
			activeCount++
			require.NotNilf(t, spec.runStep, "active ActionType %s (%d) must declare runStep", tp, tp)
			require.NotNilf(t, spec.cancelStep, "active ActionType %s (%d) must declare cancelStep", tp, tp)
			switch spec.gc.mode {
			case gcModeEnabled:
				require.NotNilf(t, spec.gc.needGC, "GC-enabled ActionType %s (%d) must declare needGC", tp, tp)
				require.NotNilf(t, spec.gc.insertDelRange, "GC-enabled ActionType %s (%d) must declare insertDelRange", tp, tp)
				require.NotNilf(t, spec.gc.expectedDelRangeCnt, "GC-enabled ActionType %s (%d) must declare expectedDelRangeCnt", tp, tp)
			case gcModeNone:
				require.Nilf(t, spec.gc.needGC, "non-GC ActionType %s (%d) must not set needGC", tp, tp)
				require.Nilf(t, spec.gc.insertDelRange, "non-GC ActionType %s (%d) must not set insertDelRange", tp, tp)
				require.Nilf(t, spec.gc.expectedDelRangeCnt, "non-GC ActionType %s (%d) must not set expectedDelRangeCnt", tp, tp)
			default:
				require.Failf(t, "invalid gc mode", "active ActionType %s (%d) must declare gc via noActionGC or gcSpec", tp, tp)
			}
		} else {
			require.Nilf(t, spec.runStep, "non-active ActionType %s (%d) must not declare runStep", tp, tp)
			require.Nilf(t, spec.cancelStep, "non-active ActionType %s (%d) must not declare cancelStep", tp, tp)
			require.Equalf(t, gcModeUnset, spec.gc.mode, "non-active ActionType %s (%d) must leave gc unset", tp, tp)
			require.Nilf(t, spec.gc.needGC, "non-active ActionType %s (%d) must not set needGC", tp, tp)
			require.Nilf(t, spec.gc.insertDelRange, "non-active ActionType %s (%d) must not set insertDelRange", tp, tp)
			require.Nilf(t, spec.gc.expectedDelRangeCnt, "non-active ActionType %s (%d) must not set expectedDelRangeCnt", tp, tp)
			require.Nilf(t, spec.fillSchemaDiff, "non-active ActionType %s (%d) must not set fillSchemaDiff", tp, tp)
			require.Nilf(t, spec.onFinish, "non-active ActionType %s (%d) must not set onFinish", tp, tp)
			require.Nilf(t, spec.onDoneAfterCommit, "non-active ActionType %s (%d) must not set onDoneAfterCommit", tp, tp)
			require.Nilf(t, spec.cleanupCancelledAffinity, "non-active ActionType %s (%d) must not set cleanupCancelledAffinity", tp, tp)
		}
	}
	require.Positive(t, activeCount)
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

	// Malformed V2 finished args (null args, empty slice, or nil first element):
	// - JobNeedGC returns false without panicking for ActionDropIndex and cancelled cutover.
	// - Direct range insertion / counting returns an error instead of silently losing cleanup.
	for _, raw := range []string{`null`, `{"index_args":[]}`, `{"index_args":[null]}`} {
		malformedDropIdx := &model.Job{
			ID:      80,
			Version: model.JobVersion2,
			Type:    model.ActionDropIndex,
			State:   model.JobStateDone,
			RawArgs: []byte(raw),
		}
		require.Falsef(t, JobNeedGC(malformedDropIdx), "malformed drop index raw_args=%s should not need GC", raw)
		_, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, malformedDropIdx)
		require.Error(t, err)
		w := &delRangeExecWrapperForTest{rewrite: map[int64]int64{10: 10}}
		require.Error(t, AddDelRangeJobInternal(context.Background(), w, malformedDropIdx))
		require.Zero(t, w.consumed)

		malformedDropPK := &model.Job{
			ID:      81,
			Version: model.JobVersion2,
			Type:    model.ActionDropPrimaryKey,
			State:   model.JobStateSynced,
			RawArgs: []byte(raw),
		}
		require.True(t, JobNeedGC(malformedDropPK))
		_, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, malformedDropPK)
		require.Error(t, err)
		require.Error(t, AddDelRangeJobInternal(context.Background(), w, malformedDropPK))
		require.Zero(t, w.consumed)
	}

	malformedSyncedCutover := &model.Job{
		ID:      82,
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateSynced,
		RawArgs: []byte(`null`),
	}
	require.True(t, JobNeedGC(malformedSyncedCutover))
	_, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, malformedSyncedCutover)
	require.Error(t, err)
	require.Error(t, AddDelRangeJobInternal(context.Background(), &delRangeExecWrapperForTest{}, malformedSyncedCutover))

	malformedCancelledCutover := &model.Job{
		ID:      83,
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateCancelled,
		RawArgs: []byte(`null`),
	}
	require.False(t, JobNeedGC(malformedCancelledCutover))
	_, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, malformedCancelledCutover)
	require.Error(t, err)

	badJSONCancelledCutover := &model.Job{
		ID:      84,
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateCancelled,
		RawArgs: []byte(`{"new_mlog_id":"bad"}`),
	}
	require.False(t, JobNeedGC(badJSONCancelledCutover))
	_, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, badJSONCancelledCutover)
	require.Error(t, err)

	// Multi-schema GC: nil info, cancelled parent with GC-eligible child,
	// nil sub-job safety, and warned child exclusion.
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
	multiJobWithNilAndWarnedSub := &model.Job{
		ID:      99,
		TableID: 10,
		Version: model.JobVersion2,
		Type:    model.ActionMultiSchemaChange,
		State:   model.JobStateDone,
		MultiSchemaInfo: &model.MultiSchemaInfo{
			SubJobs: []*model.SubJob{
				nil,
				{
					Type:    model.ActionDropIndex,
					State:   model.JobStateDone,
					Warning: dbterror.ErrCantDropFieldOrKey,
					RawArgs: []byte(`{"index_args":[{"index_id":13}]}`),
				},
				{
					Type:    model.ActionDropColumn,
					State:   model.JobStateDone,
					RawArgs: []byte(`{"index_ids":[11,12]}`),
				},
			},
		},
	}
	require.True(t, JobNeedGC(multiJobWithNilAndWarnedSub))
	cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, multiJobWithNilAndWarnedSub)
	require.NoError(t, err)
	require.Equal(t, 2, cnt)
	delWrapper := &delRangeExecWrapperForTest{rewrite: map[int64]int64{10: 10}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), delWrapper, multiJobWithNilAndWarnedSub))
	require.Equal(t, 1, delWrapper.consumed)
	require.Len(t, delWrapper.params, 8) // 2 index ranges * 4 params each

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

func TestActionSpecsLifecycleHooksParity(t *testing.T) {
	// Freeze baseline hook registrations at the migrated ActionType ceiling so
	// future actions do not have to maintain duplicate test allowlists.
	const maxMigratedActionType = model.ActionRecalculateStorageClassInterval

	expectedGCEnabled := map[model.ActionType]bool{
		model.ActionDropSchema:                    true,
		model.ActionDropTable:                     true,
		model.ActionDropMaterializedView:          true,
		model.ActionDropMaterializedViewLog:       true,
		model.ActionDropMaterializedViewShadow:    true,
		model.ActionCreateMaterializedView:        true,
		model.ActionMViewRefreshOutOfPlaceCutover: true,
		model.ActionTruncateTable:                 true,
		model.ActionDropTablePartition:            true,
		model.ActionReorganizePartition:           true,
		model.ActionRemovePartitioning:            true,
		model.ActionAlterTablePartitioning:        true,
		model.ActionTruncateTablePartition:        true,
		model.ActionAddIndex:                      true,
		model.ActionAddPrimaryKey:                 true,
		model.ActionDropIndex:                     true,
		model.ActionDropPrimaryKey:                true,
		model.ActionDropColumn:                    true,
		model.ActionModifyColumn:                  true,
		model.ActionMultiSchemaChange:             true,
	}
	expectedCustomSchemaDiff := map[model.ActionType]bool{
		model.ActionCreateTables:                  true,
		model.ActionTruncateTable:                 true,
		model.ActionCreateView:                    true,
		model.ActionRenameTable:                   true,
		model.ActionRenameTables:                  true,
		model.ActionExchangeTablePartition:        true,
		model.ActionTruncateTablePartition:        true,
		model.ActionDropTablePartition:            true,
		model.ActionRecoverTable:                  true,
		model.ActionDropTable:                     true,
		model.ActionDropMaterializedView:          true,
		model.ActionDropMaterializedViewLog:       true,
		model.ActionDropMaterializedViewShadow:    true,
		model.ActionReorganizePartition:           true,
		model.ActionRemovePartitioning:            true,
		model.ActionAlterTablePartitioning:        true,
		model.ActionCreateTable:                   true,
		model.ActionCreateMaterializedView:        true,
		model.ActionCreateMaterializedViewLog:     true,
		model.ActionCreateMaterializedViewShadow:  true,
		model.ActionMViewRefreshOutOfPlaceCutover: true,
		model.ActionRecoverSchema:                 true,
		model.ActionFlashbackCluster:              true,
	}
	expectedOnFinish := map[model.ActionType]bool{
		model.ActionRecoverTable:      true,
		model.ActionRecoverSchema:     true,
		model.ActionFlashbackCluster:  true,
		model.ActionCreateTables:      true,
		model.ActionAlterNoCacheTable: true,
		model.ActionAddPrimaryKey:     true,
	}
	expectedOnDoneAfterCommit := map[model.ActionType]bool{
		model.ActionMViewRefreshOutOfPlaceCutover: true,
		model.ActionAlterTableAffinity:            true,
	}
	expectedCleanupCancelledAffinity := map[model.ActionType]bool{
		model.ActionCreateTable:                  true,
		model.ActionCreateMaterializedViewShadow: true,
		model.ActionCreateTables:                 true,
		model.ActionAlterTableAffinity:           true,
		model.ActionTruncateTable:                true,
		model.ActionTruncateTablePartition:       true,
	}

	for i := range int(maxMigratedActionType) + 1 {
		tp := model.ActionType(i)
		if !tp.IsActive() {
			continue
		}
		spec, ok := lookupActionSpec(tp)
		require.True(t, ok)
		require.Equalf(t, expectedGCEnabled[tp], spec.gc.mode == gcModeEnabled, "gc mode mismatch for %s", tp)
		require.Equalf(t, expectedCustomSchemaDiff[tp], spec.fillSchemaDiff != nil, "fillSchemaDiff mismatch for %s", tp)
		require.Equalf(t, expectedOnFinish[tp], spec.onFinish != nil, "onFinish mismatch for %s", tp)
		require.Equalf(t, expectedOnDoneAfterCommit[tp], spec.onDoneAfterCommit != nil, "onDoneAfterCommit mismatch for %s", tp)
		require.Equalf(t, expectedCleanupCancelledAffinity[tp], spec.cleanupCancelledAffinity != nil, "cleanupCancelledAffinity mismatch for %s", tp)
	}

	// Verify onFinish updateRawArgs semantics for ActionCreateTables and ActionAddPrimaryKey.
	createTablesCancelled := &model.Job{Type: model.ActionCreateTables, State: model.JobStateCancelled}
	spec, ok := lookupActionSpec(model.ActionCreateTables)
	require.True(t, ok)
	updateRawArgs, err := spec.onFinish(nil, createTablesCancelled, false)
	require.NoError(t, err)
	require.True(t, updateRawArgs)

	createTablesDone := &model.Job{Type: model.ActionCreateTables, State: model.JobStateDone}
	updateRawArgs, err = spec.onFinish(nil, createTablesDone, false)
	require.NoError(t, err)
	require.False(t, updateRawArgs)

	addPKDone := &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateDone}
	spec, ok = lookupActionSpec(model.ActionAddPrimaryKey)
	require.True(t, ok)
	updateRawArgs, err = spec.onFinish(nil, addPKDone, true)
	require.NoError(t, err)
	require.False(t, updateRawArgs)

	addPKCancelled := &model.Job{Type: model.ActionAddPrimaryKey, State: model.JobStateCancelled}
	updateRawArgs, err = spec.onFinish(nil, addPKCancelled, true)
	require.NoError(t, err)
	require.True(t, updateRawArgs)

	// Verify custom fillSchemaDiff hook dispatch (e.g., ActionFlashbackCluster).
	fbSpec, ok := lookupActionSpec(model.ActionFlashbackCluster)
	require.True(t, ok)
	fbDiff := &model.SchemaDiff{}
	require.NoError(t, fbSpec.fillSchemaDiff(fbDiff, &model.Job{Type: model.ActionFlashbackCluster, SchemaState: model.StateWriteReorganization}, nil))
	require.Equal(t, int64(-1), fbDiff.TableID)
	require.True(t, fbDiff.RegenerateSchemaMap)

	tableRangeHex := func(tid int64) (string, string) {
		return hex.EncodeToString(tablecodec.EncodeTablePrefix(tid)), hex.EncodeToString(tablecodec.EncodeTablePrefix(tid + 1))
	}
	decodeFreshJob := func(job *model.Job) *model.Job {
		raw, err := job.Encode(true)
		require.NoError(t, err)
		decoded := &model.Job{}
		require.NoError(t, decoded.Decode(raw))
		return decoded
	}

	// Verify delete-range dispatch and exact keys for TruncateTable vs TruncateTablePartition (V1 & V2).
	truncTableJob := &model.Job{
		ID:      101,
		TableID: 20,
		Version: model.JobVersion2,
		Type:    model.ActionTruncateTable,
		State:   model.JobStateDone,
		RawArgs: []byte(`{"old_partition_ids":[21,22]}`),
	}
	cnt, err := expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, truncTableJob)
	require.NoError(t, err)
	require.Equal(t, 3, cnt)
	w := &delRangeExecWrapperForTest{rewrite: map[int64]int64{20: 20, 21: 21, 22: 22}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), w, truncTableJob))
	require.Equal(t, 2, w.consumed)
	start20, end20 := tableRangeHex(20)
	require.Equal(t, []any{int64(101), int64(3), start20, end20}, w.params)

	start21, end21 := tableRangeHex(21)
	start22, end22 := tableRangeHex(22)
	for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		truncPartJob := &model.Job{
			ID:      102,
			TableID: 20,
			Version: ver,
			Type:    model.ActionTruncateTablePartition,
			State:   model.JobStateDone,
		}
		truncPartJob.FillFinishedArgs(&model.TruncateTableArgs{OldPartitionIDs: []int64{21, 22}})
		decoded := decodeFreshJob(truncPartJob)
		cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, decoded)
		require.NoError(t, err)
		require.Equal(t, 2, cnt)
		wPart := &delRangeExecWrapperForTest{rewrite: map[int64]int64{20: 20, 21: 21, 22: 22}}
		require.NoError(t, AddDelRangeJobInternal(context.Background(), wPart, decoded))
		require.Equal(t, 1, wPart.consumed)
		require.Equal(t, []any{
			int64(102), int64(1), start21, end21,
			int64(102), int64(2), start22, end22,
		}, wPart.params)
	}

	// Verify cancelled MV cutover targets replacement log 31 (not live MV 30).
	cutoverCancelled := &model.Job{
		ID:      103,
		Version: model.JobVersion2,
		Type:    model.ActionMViewRefreshOutOfPlaceCutover,
		State:   model.JobStateCancelled,
		RawArgs: []byte(`{"old_mview_id":30,"new_mlog_id":31}`),
	}
	cnt, err = expectedDeleteRangeCnt(delRangeCntCtx{idxIDs: map[int64]struct{}{}}, cutoverCancelled)
	require.NoError(t, err)
	require.Equal(t, 1, cnt)
	w2 := &delRangeExecWrapperForTest{rewrite: map[int64]int64{30: 30, 31: 31}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), w2, cutoverCancelled))
	require.Equal(t, 1, w2.consumed)
	start31, end31 := tableRangeHex(31)
	require.Equal(t, []any{int64(103), int64(1), start31, end31}, w2.params)

	// Non-GC active action produces zero delete ranges.
	w3 := &delRangeExecWrapperForTest{rewrite: map[int64]int64{40: 40}}
	require.NoError(t, AddDelRangeJobInternal(context.Background(), w3, &model.Job{ID: 104, TableID: 40, Type: model.ActionCreateTable, State: model.JobStateDone}))
	require.Zero(t, w3.consumed)
}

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
	specs := getActionSpecs()
	activeSet := make(map[model.ActionType]struct{})

	for _, tp := range model.ActiveActionTypes() {
		activeSet[tp] = struct{}{}
		spec, ok := lookupActionSpec(tp)
		require.Truef(t, ok, "active ActionType %s (%d) is missing an actionSpec entry in action_spec.go", tp, tp)
		require.NotNilf(t, spec.runStep, "ActionType %s (%d) must declare runStep", tp, tp)

		require.NotEqualf(t, cancelPolicyUnset, spec.cancelPolicy, "ActionType %s (%d) must declare cancelPolicy", tp, tp)
		if spec.cancelPolicy == cancelPolicyCustom {
			require.NotNilf(t, spec.cancelHandler, "ActionType %s (%d) uses cancelPolicyCustom without cancelHandler", tp, tp)
		} else {
			require.Nilf(t, spec.cancelHandler, "ActionType %s (%d) sets cancelHandler without cancelPolicyCustom", tp, tp)
		}

		require.NotEqualf(t, gcPolicyUnset, spec.gcPolicy, "ActionType %s (%d) must declare gcPolicy", tp, tp)
		if spec.gcPolicy == gcPolicyCustom {
			require.NotNilf(t, spec.needGC, "ActionType %s (%d) uses gcPolicyCustom without needGC", tp, tp)
		} else {
			require.Nilf(t, spec.needGC, "ActionType %s (%d) sets needGC without gcPolicyCustom", tp, tp)
		}
	}

	for i := range specs {
		tp := model.ActionType(i)
		spec := specs[i]
		hasAnyField := spec.runStep != nil || spec.cancelPolicy != cancelPolicyUnset ||
			spec.cancelHandler != nil || spec.gcPolicy != gcPolicyUnset || spec.needGC != nil
		if !hasAnyField {
			continue
		}
		_, isActive := activeSet[tp]
		require.Truef(t, isActive, "actionSpecs[%d] (%s) must only register active ActionTypes", tp, tp)
	}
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

	// JobNeedGC warning suppression and columnar index exclusion remain intact.
	warnJob := &model.Job{
		Type:    model.ActionDropColumn,
		State:   model.JobStateDone,
		Warning: dbterror.ErrCantDropFieldOrKey,
	}
	require.False(t, JobNeedGC(warnJob))

	for _, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		dropColIdxJob := &model.Job{Version: ver, Type: model.ActionDropIndex, State: model.JobStateDone}
		dropColIdxJob.FillFinishedArgs(&model.ModifyIndexArgs{
			OpType:    model.OpDropIndex,
			IndexArgs: []*model.IndexArg{{IsColumnar: true}},
		})
		_, err = dropColIdxJob.Encode(true)
		require.NoError(t, err)
		require.False(t, JobNeedGC(dropColIdxJob))

		dropNormIdxJob := &model.Job{Version: ver, Type: model.ActionDropIndex, State: model.JobStateDone}
		dropNormIdxJob.FillFinishedArgs(&model.ModifyIndexArgs{
			OpType:    model.OpDropIndex,
			IndexArgs: []*model.IndexArg{{IsColumnar: false}},
		})
		_, err = dropNormIdxJob.Encode(true)
		require.NoError(t, err)
		require.True(t, JobNeedGC(dropNormIdxJob))
	}

	// Malformed V2 finished args (null args, empty slice, or nil first element) must not panic.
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

	require.False(t, JobNeedGC(&model.Job{Type: model.ActionMultiSchemaChange, State: model.JobStateDone}))

	// Exhaustively assert JobNeedGC parity for all active actions across Done, Cancelled, and warning cases.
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
	for _, tp := range model.ActiveActionTypes() {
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

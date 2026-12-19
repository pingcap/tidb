// Copyright 2023 PingCAP, Inc.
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

package storage_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
)

func TestIsCancelledErr(t *testing.T) {
	require.False(t, storage.IsCancelledErr(nil))
	require.False(t, storage.IsCancelledErr(errors.New("some err")))
	require.False(t, storage.IsCancelledErr(context.Canceled))
	require.True(t, storage.IsCancelledErr(errors.New("cancelled by user")))
}

func TestTaskState(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)

	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	// 1. cancel task
	id, err := gm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(1), id) TODO: unstable for infoschema v2
	require.NoError(t, gm.CancelTask(ctx, id))
	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateCancelling, proto.StepInit)

	// 2. cancel task by key session
	id, err = gm.CreateTask(ctx, "key2", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(2), id) TODO: unstable for infoschema v2
	require.NoError(t, gm.WithNewTxn(ctx, func(se sessionctx.Context) error {
		ctx = util.WithInternalSourceType(ctx, kv.InternalDistTask)
		return gm.CancelTaskByKeySession(ctx, se, "key2")
	}))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateCancelling, proto.StepInit)

	// 3. fail task
	id, err = gm.CreateTask(ctx, "key3", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(3), id) TODO: unstable for infoschema v2
	failedErr := errors.New("test err")
	require.NoError(t, gm.FailTask(ctx, id, proto.TaskStatePending, failedErr))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateFailed, proto.StepInit)
	require.ErrorContains(t, task.Error, "test err")

	// 4. Reverted task
	id, err = gm.CreateTask(ctx, "key4", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(4), id) TODO: unstable for infoschema v2
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	err = gm.RevertTask(ctx, task.ID, proto.TaskStatePending, nil)
	require.NoError(t, err)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateReverting, proto.StepInit)

	require.NoError(t, gm.RevertedTask(ctx, id))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateReverted, proto.StepInit)

	// 5. pause task
	id, err = gm.CreateTask(ctx, "key5", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(5), id) TODO: unstable for infoschema v2
	found, err := gm.PauseTask(ctx, "key5")
	require.NoError(t, err)
	require.True(t, found)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePausing, task.State)

	// 6. paused task
	require.NoError(t, gm.PausedTask(ctx, id))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePaused, task.State)

	// 7. resume task
	found, err = gm.ResumeTask(ctx, "key5")
	require.NoError(t, err)
	require.True(t, found)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateResuming, task.State)
	require.NoError(t, gm.ResumedTask(ctx, id))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateRunning, task.State)

	// 8. succeed task
	id, err = gm.CreateTask(ctx, "key6", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	// require.Equal(t, int64(6), id) TODO: unstable for infoschema v2
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateRunning, proto.StepOne)
	// SucceedTask persists the task meta so schedulers can record a summary
	// collected when the task finishes.
	newMeta := []byte(`{"summary":{"merge_temp_index_txn_kv_size":42}}`)
	task.Meta = newMeta
	require.NoError(t, gm.SucceedTask(ctx, task))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateSucceed, proto.StepDone)
	require.JSONEq(t, string(newMeta), string(task.Meta))
}

func TestWithNewTxnRollbackOnCanceledCtx(t *testing.T) {
	_, _ = testkit.CreateMockStoreAndDomain(t)
	gm, err := storage.GetTaskManager()
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(util.WithInternalSourceType(context.Background(), kv.InternalDistTask))
	require.NotPanics(t, func() {
		err := gm.WithNewTxn(ctx, func(se sessionctx.Context) error {
			timer := time.AfterFunc(100*time.Millisecond, cancel)
			defer timer.Stop()

			_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), "select sleep(10)")
			if err != nil {
				return err
			}
			return ctx.Err()
		})
		require.ErrorIs(t, err, context.Canceled)
	})

	verifyCtx := util.WithInternalSourceType(context.Background(), kv.InternalDistTask)
	require.NoError(t, gm.WithNewTxn(verifyCtx, func(se sessionctx.Context) error {
		_, err := sqlexec.ExecSQL(verifyCtx, se.GetSQLExecutor(), "select 1")
		return err
	}))
}

func TestPauseTaskOnError(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	id, err := gm.CreateTask(ctx, "key-pause-on-error", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	subtasks := []*proto.Subtask{
		proto.NewSubtask(proto.StepOne, task.ID, task.Type, ":4000", task.RequiredSlots, proto.EmptyMeta, 1),
	}
	require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasks))
	failedSubtasks, err := gm.GetAllSubtasksByStepAndState(ctx, task.ID, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Len(t, failedSubtasks, 1)
	taskErr := errdef.ErrKVDiskFull.GenWithStack("store 1 disk full")
	require.NoError(t, gm.UpdateSubtaskStateAndError(ctx, ":4000", failedSubtasks[0].ID, proto.SubtaskStateFailed, taskErr))

	require.ErrorIs(t, gm.PauseTaskOnError(ctx, task.ID, proto.TaskStatePending, proto.StepOne, taskErr), storage.ErrTaskChanged)
	pausedSubtasks, err := gm.GetAllSubtasksByStepAndState(ctx, task.ID, proto.StepOne, proto.SubtaskStatePaused)
	require.NoError(t, err)
	require.Empty(t, pausedSubtasks)

	require.NoError(t, gm.PauseTaskOnError(ctx, task.ID, proto.TaskStateRunning, proto.StepOne, taskErr))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePausing, task.State)
	require.ErrorIs(t, task.Error, errdef.ErrKVDiskFull)
	pausedSubtasks, err = gm.GetAllSubtasksByStepAndState(ctx, task.ID, proto.StepOne, proto.SubtaskStatePaused)
	require.NoError(t, err)
	require.Len(t, pausedSubtasks, 1)

	require.NoError(t, gm.PausedTask(ctx, id))
	found, err := gm.ResumeTask(ctx, "key-pause-on-error")
	require.NoError(t, err)
	require.True(t, found)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateResuming, task.State)
	require.NoError(t, task.Error)
	require.NoError(t, gm.ResumeSubtasks(ctx, id))
	pendingSubtasks, err := gm.GetAllSubtasksByStepAndState(ctx, task.ID, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Len(t, pendingSubtasks, 1)
	subtaskErrs, err := gm.GetSubtaskErrors(ctx, id)
	require.NoError(t, err)
	require.Empty(t, subtaskErrs)
}

func TestUpdateTaskExtraParams(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))
	id, err := gm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{
		ManualRecovery: true,
		PrepareMode:    proto.PrepareModeRequired,
	}, []byte("test"))
	require.NoError(t, err)
	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.ExtraParams{
		ManualRecovery: true,
		PrepareMode:    proto.PrepareModeRequired,
	}, task.ExtraParams)
	require.NoError(t, gm.UpdateTaskExtraParams(ctx, id, proto.ExtraParams{MaxRuntimeSlots: 123}))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.ExtraParams{
		MaxRuntimeSlots: 123,
	}, task.ExtraParams)

	require.NoError(t, gm.UpdateTaskExtraParams(ctx, id, proto.ExtraParams{TargetSteps: []proto.Step{proto.StepOne}}))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.ExtraParams{
		TargetSteps: []proto.Step{proto.StepOne},
	}, task.ExtraParams)
}

func TestModifyTask(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	id, err := gm.CreateTask(ctx, "key1", "test", "", 4, "", 1, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)

	require.ErrorIs(t, gm.ModifyTaskByID(ctx, id, &proto.ModifyParam{
		PrevState: proto.TaskStateReverting,
	}), storage.ErrTaskStateNotAllow)
	require.ErrorIs(t, gm.ModifyTaskByID(ctx, 123123123, &proto.ModifyParam{
		PrevState: proto.TaskStatePaused,
	}), storage.ErrTaskNotFound)
	require.ErrorIs(t, gm.ModifyTaskByID(ctx, id, &proto.ModifyParam{
		PrevState: proto.TaskStatePaused,
	}), storage.ErrTaskChanged)

	// task changed in middle of modifying
	ch := make(chan struct{})
	var wg tidbutil.WaitGroupWrapper
	var counter atomic.Int32
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeMoveToModifying", func() {
		if counter.Add(1) == 1 {
			<-ch
			<-ch
		}
	})
	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePending, task.State)
	require.EqualValues(t, 1, task.MaxNodeCount)
	subtasks := make([]*proto.Subtask, 0, 4)
	for i := range 4 {
		subtasks = append(subtasks, proto.NewSubtask(proto.StepOne, task.ID, task.Type,
			":4000", task.RequiredSlots, proto.EmptyMeta, i+1))
	}
	wg.Run(func() {
		ch <- struct{}{}
		require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasks))
		ch <- struct{}{}
	})
	require.ErrorIs(t, gm.ModifyTaskByID(ctx, id, &proto.ModifyParam{
		PrevState: proto.TaskStatePending,
	}), storage.ErrTaskChanged)
	wg.Wait()

	// move to 'modifying' success
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateRunning, task.State)
	param := proto.ModifyParam{
		PrevState: proto.TaskStateRunning,
		Modifications: []proto.Modification{
			{Type: proto.ModifyRequiredSlots, To: 2},
			{Type: proto.ModifyMaxNodeCount, To: 3},
		},
	}
	require.NoError(t, gm.ModifyTaskByID(ctx, id, &param))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateModifying, task.State)
	require.Equal(t, param, task.ModifyParam)

	// modified
	gotSubtasks, err := gm.GetSubtasksWithHistory(ctx, task.ID, proto.StepOne)
	require.NoError(t, err)
	slices.SortFunc(gotSubtasks, func(i, j *proto.Subtask) int {
		return cmp.Compare(i.Ordinal, j.Ordinal)
	})
	require.Len(t, gotSubtasks, len(subtasks))
	require.NoError(t, gm.FinishSubtask(ctx, gotSubtasks[0].ExecID, gotSubtasks[0].ID, nil))
	require.NoError(t, gm.StartSubtask(ctx, gotSubtasks[1].ID, gotSubtasks[1].ExecID))
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `update mysql.tidb_background_subtask set state='paused' where id=%?`,
			gotSubtasks[2].ID)
		return err
	}))
	task.RequiredSlots = 2
	task.MaxNodeCount = 3
	task.Meta = []byte("modified")
	require.NoError(t, gm.ModifiedTask(ctx, task))
	checkTaskAfterModify(ctx, t, gm, task.ID,
		2, 3, []byte("modified"), []int{4, 2, 2, 2},
	)

	// task state changed before move to 'modified'
	param = proto.ModifyParam{
		PrevState: proto.TaskStateRunning,
		Modifications: []proto.Modification{
			{Type: proto.ModifyRequiredSlots, To: 3},
		},
	}
	require.NoError(t, gm.ModifyTaskByID(ctx, id, &param))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateModifying, task.State)
	require.Equal(t, param, task.ModifyParam)
	ch = make(chan struct{})
	wg = tidbutil.WaitGroupWrapper{}
	var called bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeModifiedTask", func() {
		if called {
			return
		}
		called = true
		<-ch
		<-ch
	})
	taskClone := *task
	wg.Run(func() {
		ch <- struct{}{}
		// NOTE: this will NOT happen in real case, because the task can NOT move
		// to 'modifying' again to change modify params.
		// here just to show that if another client finishes modifying, our modify
		// will skip silently.
		taskClone.RequiredSlots = 5
		taskClone.MaxNodeCount = 50
		taskClone.Meta = []byte("modified-other")
		require.NoError(t, gm.ModifiedTask(ctx, &taskClone))
		ch <- struct{}{}
	})
	task.RequiredSlots = 3
	task.MaxNodeCount = 30
	task.Meta = []byte("modified2")
	require.NoError(t, gm.ModifiedTask(ctx, task))
	wg.Wait()
	checkTaskAfterModify(ctx, t, gm, task.ID,
		5, 50, []byte("modified-other"), []int{4, 5, 5, 5},
	)
}

func checkTaskAfterModify(
	ctx context.Context, t *testing.T, gm *storage.TaskManager, taskID int64,
	expectConcurrency, expectMaxNode int, expectedMeta []byte, expectedSTConcurrencies []int) {
	task, err := gm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateRunning, task.State)
	require.Equal(t, expectConcurrency, task.RequiredSlots)
	require.EqualValues(t, expectMaxNode, task.MaxNodeCount)
	require.Equal(t, expectedMeta, task.Meta)
	require.Equal(t, proto.ModifyParam{}, task.ModifyParam)
	gotSubtasks, err := gm.GetSubtasksWithHistory(ctx, task.ID, proto.StepOne)
	require.NoError(t, err)
	require.Len(t, gotSubtasks, len(expectedSTConcurrencies))
	slices.SortFunc(gotSubtasks, func(i, j *proto.Subtask) int {
		return cmp.Compare(i.Ordinal, j.Ordinal)
	})
	for i, expected := range expectedSTConcurrencies {
		require.Equal(t, expected, gotSubtasks[i].Concurrency)
	}
}

func TestCancelTaskNonTerminalStatesAndSubtasks(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	cancellableStates := []struct {
		key   string
		state proto.TaskState
	}{
		{"cancel-pending", proto.TaskStatePending},
		{"cancel-running", proto.TaskStateRunning},
		{"cancel-awaiting", proto.TaskStateAwaitingResolution},
		{"cancel-paused", proto.TaskStatePaused},
	}

	for _, tc := range cancellableStates {
		id, err := gm.CreateTask(ctx, tc.key, "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
		require.NoError(t, err)
		require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
			_, execErr := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(),
				`update mysql.tidb_global_task set state = %? where id = %?`, tc.state, id)
			return execErr
		}))
		require.NoError(t, gm.CancelTask(ctx, id))
		task, err := gm.GetTaskByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, proto.TaskStateCancelling, task.State)
	}

	// Terminal or already-cancelling states remain idempotent no-ops.
	noopStates := []struct {
		key   string
		state proto.TaskState
	}{
		{"cancel-cancelling", proto.TaskStateCancelling},
		{"cancel-reverting", proto.TaskStateReverting},
		{"cancel-succeed", proto.TaskStateSucceed},
		{"cancel-reverted", proto.TaskStateReverted},
		{"cancel-failed", proto.TaskStateFailed},
	}
	for _, tc := range noopStates {
		id, err := gm.CreateTask(ctx, tc.key, "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
		require.NoError(t, err)
		require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
			_, execErr := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(),
				`update mysql.tidb_global_task set state = %? where id = %?`, tc.state, id)
			return execErr
		}))
		require.NoError(t, gm.CancelTask(ctx, id))
		task, err := gm.GetTaskByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, tc.state, task.State)
	}

	// Verify CancelTaskByKeySession also cancels paused tasks cleanly.
	id, err := gm.CreateTask(ctx, "cancel-key-paused", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, execErr := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(),
			`update mysql.tidb_global_task set state = %? where id = %?`, proto.TaskStatePaused, id)
		return execErr
	}))
	require.NoError(t, gm.WithNewTxn(ctx, func(se sessionctx.Context) error {
		ctx = util.WithInternalSourceType(ctx, kv.InternalDistTask)
		return gm.CancelTaskByKeySession(ctx, se, "cancel-key-paused")
	}))
	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateCancelling, task.State)

	// Verify StartSubtask is idempotent if already running for the same execID,
	// and rejects subtasks that are no longer pending (e.g., canceled).
	runningSubtaskID := testutil.InsertSubtask(t, gm, id, proto.StepOne, ":4000", []byte(""), proto.SubtaskStatePending, "test", 1)
	require.NoError(t, gm.StartSubtask(ctx, runningSubtaskID, ":4000"))
	require.NoError(t, gm.StartSubtask(ctx, runningSubtaskID, ":4000"))
	pendingSubtaskID := testutil.InsertSubtask(t, gm, id, proto.StepOne, ":4000", []byte(""), proto.SubtaskStatePending, "test", 1)
	require.NoError(t, gm.CancelSubtask(ctx, ":4000", id))
	require.ErrorIs(t, gm.StartSubtask(ctx, pendingSubtaskID, ":4000"), storage.ErrSubtaskNotFound)
}

func TestCancelTaskRejectsIntermediateStates(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	intermediateStates := []struct {
		key   string
		state proto.TaskState
	}{
		{"cancel-pausing", proto.TaskStatePausing},
		{"cancel-resuming", proto.TaskStateResuming},
		{"cancel-modifying", proto.TaskStateModifying},
	}

	for _, tc := range intermediateStates {
		id, err := gm.CreateTask(ctx, tc.key, "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
		require.NoError(t, err)
		require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
			_, execErr := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(),
				`update mysql.tidb_global_task set state = %? where id = %?`, tc.state, id)
			return execErr
		}))

		err = gm.CancelTask(ctx, id)
		require.ErrorIs(t, err, storage.ErrTaskStateNotAllow)
		err = gm.WithNewTxn(ctx, func(se sessionctx.Context) error {
			ctx = util.WithInternalSourceType(ctx, kv.InternalDistTask)
			return gm.CancelTaskByKeySession(ctx, se, tc.key)
		})
		require.ErrorIs(t, err, storage.ErrTaskStateNotAllow)

		task, err := gm.GetTaskByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, tc.state, task.State)
	}
}

func TestCancelPausedSubtasks(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	id, err := gm.CreateTask(ctx, "cancel-paused-subtasks", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	pendingID := testutil.InsertSubtask(t, gm, id, proto.StepOne, ":4000", []byte(""), proto.SubtaskStatePending, "test", 1)
	runningID := testutil.InsertSubtask(t, gm, id, proto.StepOne, ":4000", []byte(""), proto.SubtaskStateRunning, "test", 1)
	pausedStep1ID := testutil.InsertSubtask(t, gm, id, proto.StepOne, ":4000", []byte(""), proto.SubtaskStatePaused, "test", 1)
	pausedStep2ID := testutil.InsertSubtask(t, gm, id, proto.StepTwo, ":4000", []byte(""), proto.SubtaskStatePaused, "test", 1)

	require.NoError(t, gm.CancelPausedSubtasks(ctx, id))

	subtasksStep1, err := gm.GetSubtasksWithHistory(ctx, id, proto.StepOne)
	require.NoError(t, err)
	statesStep1 := make(map[int64]proto.SubtaskState, len(subtasksStep1))
	for _, st := range subtasksStep1 {
		statesStep1[st.ID] = st.State
	}
	require.Equal(t, proto.SubtaskStatePending, statesStep1[pendingID])
	require.Equal(t, proto.SubtaskStateRunning, statesStep1[runningID])
	require.Equal(t, proto.SubtaskStateCanceled, statesStep1[pausedStep1ID])

	subtasksStep2, err := gm.GetSubtasksWithHistory(ctx, id, proto.StepTwo)
	require.NoError(t, err)
	require.Len(t, subtasksStep2, 1)
	require.Equal(t, pausedStep2ID, subtasksStep2[0].ID)
	require.Equal(t, proto.SubtaskStateCanceled, subtasksStep2[0].State)

	rs, err := gm.ExecuteSQLWithNewSession(ctx,
		`select id, state_update_time, end_time from mysql.tidb_background_subtask where id in (%?, %?)`,
		pausedStep1ID, pausedStep2ID)
	require.NoError(t, err)
	require.Len(t, rs, 2)
	for _, row := range rs {
		require.False(t, row.IsNull(1))
		require.False(t, row.IsNull(2))
	}
}

func TestImportWriterAttempt(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("NextGen writer attempts")
	}
	for _, step := range []proto.Step{proto.ImportStepWriteAndIngest, proto.ImportStepCollectConflicts,
		proto.ImportStepConflictResolution, proto.ImportStepPostProcess} {
		t.Run(proto.Step2Str(proto.ImportInto, step), func(t *testing.T) { testImportAttempt(t, step) })
	}
}

func testImportAttempt(t *testing.T, step proto.Step) {
	_, mgr, ctx := testutil.InitTableTest(t)
	require.NoError(t, mgr.InitMeta(ctx, "writer", ""))
	id, err := mgr.CreateTask(ctx, "attempt", proto.ImportInto, "", 1, "", 1, proto.ExtraParams{}, proto.EmptyMeta)
	require.NoError(t, err)
	task, err := mgr.GetTaskByID(ctx, id)
	require.NoError(t, err)
	var subs []*proto.Subtask
	for i := range 2 {
		subs = append(subs, proto.NewSubtask(step, id, task.Type, "writer", 1, proto.EmptyMeta, i+1))
	}
	require.NoError(t, mgr.SwitchTaskStep(ctx, task, proto.TaskStateRunning, step, subs))
	rows, err := mgr.GetActiveSubtasks(ctx, id)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	first, err := storage.ClaimImportWriter(ctx, mgr, rows[0])
	require.NoError(t, err)
	require.NoError(t, storage.ReleaseImportWriter(ctx, mgr, rows[0].ID, first, false))
	second, err := storage.ClaimImportWriter(ctx, mgr, rows[0])
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	require.NoError(t, mgr.PauseSubtasks(ctx, "writer", id))
	require.NoError(t, mgr.ResumeSubtasks(ctx, id))
	// A delayed retry of the first release must leave the new attempt intact.
	require.NoError(t, storage.ReleaseImportWriter(ctx, mgr, rows[0].ID, first, false))
	require.NoError(t, mgr.RevertTask(ctx, id, proto.TaskStateRunning, errors.New(storage.TaskCancelMessage)))
	task, err = mgr.GetTaskByID(ctx, id)
	require.NoError(t, err)
	// A stale start that lost the race against reversion cannot run. The
	// pending row drains independently while its sibling is still writing.
	_, err = storage.ClaimImportWriter(ctx, mgr, rows[1])
	require.ErrorIs(t, err, storage.ErrSubtaskNotFound)
	busy, unresolved, err := storage.CheckImportWriters(ctx, mgr, task)
	require.NoError(t, err)
	require.NoError(t, unresolved)
	require.True(t, busy)
	active, err := mgr.GetActiveSubtasks(ctx, id)
	require.NoError(t, err)
	require.Len(t, active, 1)
	require.Equal(t, rows[0].ID, active[0].ID)
	// No peer, including a replacement with the same address, may retire
	// a running attempt by changing its assignment or state.
	require.NoError(t, mgr.FailSubtask(ctx, "writer", id, errors.New("replacement failed")))
	require.NoError(t, mgr.CancelSubtask(ctx, "writer", id))
	require.NoError(t, mgr.RunningSubtasksBack2Pending(ctx, active))
	active[0].ExecID = "replacement"
	require.NoError(t, mgr.UpdateSubtasksExecIDs(ctx, active))
	active, err = mgr.GetActiveSubtasks(ctx, id)
	require.NoError(t, err)
	require.Len(t, active, 1)
	require.Equal(t, "writer", active[0].ExecID)
	require.Equal(t, proto.SubtaskStateRunning, active[0].State)
	checkpoint, err := mgr.GetSubtaskCheckpoint(ctx, rows[0].ID)
	require.NoError(t, err)
	require.Equal(t, second, checkpoint)
	if step != proto.ImportStepWriteAndIngest {
		require.NoError(t, storage.ReleaseImportWriter(ctx, mgr, rows[0].ID, second, false))
		busy, unresolved, err = storage.CheckImportWriters(ctx, mgr, task)
		require.NoError(t, err)
		require.NoError(t, unresolved)
		require.False(t, busy)
		return
	}
	require.NoError(t, storage.ReleaseImportWriter(ctx, mgr, rows[0].ID, second, true))
	// A later metadata update cannot acknowledge a lost storage response.
	_, err = mgr.ExecuteSQLWithNewSession(ctx,
		"update mysql.tidb_background_subtask set state_update_time=unix_timestamp() where id=%?", rows[0].ID)
	require.NoError(t, err)
	busy, unresolved, err = storage.CheckImportWriters(ctx, mgr, task)
	require.NoError(t, err)
	require.True(t, busy)
	require.ErrorContains(t, unresolved, second)
}

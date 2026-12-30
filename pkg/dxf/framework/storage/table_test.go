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
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/schstatus"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
	"go.uber.org/atomic"
)

func checkTaskStateStep(t *testing.T, task *proto.Task, state proto.TaskState, step proto.Step) {
	require.Equal(t, state, task.State)
	require.Equal(t, step, task.Step)
}

func TestTaskTable(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)

	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	_, err := gm.CreateTask(ctx, "key1", "test", "", 999, "", 0, proto.ExtraParams{}, []byte("test"))
	require.ErrorContains(t, err, "task required slots(999) larger than cpu count")

	timeBeforeCreate := time.Unix(time.Now().Unix(), 0)
	id, err := gm.CreateTask(ctx, "key1", "test", "test_keyspace", 4, "aaa", 12, proto.ExtraParams{ManualRecovery: true}, []byte("testmeta"))
	require.NoError(t, err)
	require.Equal(t, int64(1), id)

	task, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, int64(1), task.ID)
	require.Equal(t, "key1", task.Key)
	require.Equal(t, proto.TaskType("test"), task.Type)
	require.Equal(t, proto.TaskStatePending, task.State)
	require.Equal(t, proto.NormalPriority, task.Priority)
	require.Equal(t, 4, task.RequiredSlots)
	require.Equal(t, proto.StepInit, task.Step)
	require.Equal(t, "aaa", task.TargetScope)
	require.Equal(t, 12, task.MaxNodeCount)
	require.Equal(t, proto.ExtraParams{ManualRecovery: true}, task.ExtraParams)
	require.Equal(t, "test_keyspace", task.Keyspace)
	require.Equal(t, []byte("testmeta"), task.Meta)
	require.GreaterOrEqual(t, task.CreateTime, timeBeforeCreate)
	require.Zero(t, task.StartTime)
	require.Zero(t, task.StateUpdateTime)
	require.Nil(t, task.Error)

	task2, err := gm.GetTaskByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, task, task2)

	tasksBase3, err := gm.GetTaskBasesInStates(ctx, proto.TaskStatePending)
	require.NoError(t, err)
	require.Len(t, tasksBase3, 1)
	require.EqualValues(t, &task.TaskBase, tasksBase3[0])

	tasksBase4, err := gm.GetTaskBasesInStates(ctx, proto.TaskStatePending, proto.TaskStateRunning)
	require.NoError(t, err)
	require.Len(t, tasksBase4, 1)
	require.EqualValues(t, &task.TaskBase, tasksBase4[0])

	err = gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil)
	require.NoError(t, err)

	task5, err := gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateRunning, task5.State)

	task6, err := gm.GetTaskByKey(ctx, "key1")
	require.NoError(t, err)
	require.Equal(t, task5.State, task6.State)

	// test cannot insert task with dup key
	_, err = gm.CreateTask(ctx, "key1", "test2", "", 4, "", 0, proto.ExtraParams{}, []byte("test2"))
	require.EqualError(t, err, "[kv:1062]Duplicate entry 'key1' for key 'tidb_global_task.task_key'")

	// test cancel task
	id, err = gm.CreateTask(ctx, "key2", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)

	cancelling, err := testutil.IsTaskCancelling(ctx, gm, id)
	require.NoError(t, err)
	require.False(t, cancelling)

	require.NoError(t, gm.CancelTask(ctx, id))
	cancelling, err = testutil.IsTaskCancelling(ctx, gm, id)
	require.NoError(t, err)
	require.True(t, cancelling)

	id, err = gm.CreateTask(ctx, "key-fail", "test2", "", 4, "", 0, proto.ExtraParams{}, []byte("test2"))
	require.NoError(t, err)
	// state not right, update nothing
	require.NoError(t, gm.FailTask(ctx, id, proto.TaskStateRunning, errors.New("test error")))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePending, task.State)
	require.Nil(t, task.Error)
	curTime := time.Unix(time.Now().Unix(), 0)
	require.NoError(t, gm.FailTask(ctx, id, proto.TaskStatePending, errors.New("test error")))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateFailed, task.State)
	require.ErrorContains(t, task.Error, "test error")
	endTime, err := testutil.GetTaskEndTime(ctx, gm, id)
	require.NoError(t, err)
	require.LessOrEqual(t, endTime.Sub(curTime), time.Since(curTime))
	require.GreaterOrEqual(t, endTime, curTime)

	// succeed a pending task, no effect
	id, err = gm.CreateTask(ctx, "key-success", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.NoError(t, gm.SucceedTask(ctx, task))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	// succeed a running task
	require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateRunning, proto.StepOne)
	startTime := time.Unix(time.Now().Unix(), 0)
	require.NoError(t, gm.SucceedTask(ctx, task))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateSucceed, proto.StepDone)
	require.GreaterOrEqual(t, task.StateUpdateTime, startTime)

	// reverted a pending task, no effect
	id, err = gm.CreateTask(ctx, "key-reverted", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.NoError(t, gm.RevertedTask(ctx, id))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	// reverted a reverting task
	require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStateRunning, proto.StepOne)
	task.State = proto.TaskStateReverting
	err = gm.RevertTask(ctx, task.ID, proto.TaskStateRunning, errors.New("test error"))
	require.NoError(t, err)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateReverting, task.State)
	require.ErrorContains(t, task.Error, "test error")
	require.NoError(t, gm.RevertedTask(ctx, task.ID))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateReverted, task.State)

	// paused
	id, err = gm.CreateTask(ctx, "key-paused", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.NoError(t, gm.PausedTask(ctx, id))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	// reverted a reverting task
	task.State = proto.TaskStatePausing
	found, err := gm.PauseTask(ctx, task.Key)
	require.NoError(t, err)
	require.True(t, found)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePausing, task.State)
	require.NoError(t, gm.PausedTask(ctx, task.ID))
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePaused, task.State)

	// get active tasks by key prefix, in which \, _ and % match themselves
	for _, key := range []string{"ks_a/1/a", "ksXa/1/a", "ks%a/1/a", `ks\a/1/a`} {
		_, err = gm.CreateTask(ctx, key, "test", "", 4, "", 0, proto.ExtraParams{}, []byte(key))
		require.NoError(t, err)
	}
	id, err = gm.CreateTask(ctx, "ks_a/1/b", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("ks_a/1/b"))
	require.NoError(t, err)
	task, err = gm.GetTaskByID(ctx, id)
	require.NoError(t, err)
	require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
	id, err = gm.CreateTask(ctx, "ks_a/1/c", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("ks_a/1/c"))
	require.NoError(t, err)
	require.NoError(t, gm.FailTask(ctx, id, proto.TaskStatePending, errors.New("test error")))
	// a task with a larger ID can be created earlier, for example on another node
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, err := se.GetSQLExecutor().ExecuteInternal(ctx, `
			update mysql.tidb_global_task
			set create_time = timestampadd(minute, -10, create_time)
			where task_key = 'ks_a/1/b'`)
		return err
	}))
	// the meta of each task is its key
	getTaskMetas := func(tasks []*proto.Task) []string {
		taskMetas := make([]string, 0, len(tasks))
		for _, task := range tasks {
			taskMetas = append(taskMetas, string(task.Meta))
		}
		return taskMetas
	}
	tasks, err := gm.GetActiveTasksByKeyPrefix(ctx, "ks_a/1/")
	require.NoError(t, err)
	require.Equal(t, []string{"ks_a/1/b", "ks_a/1/a"}, getTaskMetas(tasks))
	tasks, err = gm.GetActiveTasksByKeyPrefix(ctx, "ks%a/")
	require.NoError(t, err)
	require.Equal(t, []string{"ks%a/1/a"}, getTaskMetas(tasks))
	tasks, err = gm.GetActiveTasksByKeyPrefix(ctx, `ks\a/`)
	require.NoError(t, err)
	require.Equal(t, []string{`ks\a/1/a`}, getTaskMetas(tasks))
}

func checkAfterSwitchStep(t *testing.T, startTime time.Time, task *proto.Task, subtasks []*proto.Subtask, step proto.Step) {
	tm, err := storage.GetTaskManager()
	require.NoError(t, err)
	ctx := context.Background()
	ctx = util.WithInternalSourceType(ctx, "table_test")

	checkTaskStateStep(t, task, proto.TaskStateRunning, step)
	require.GreaterOrEqual(t, task.StartTime, startTime)
	require.GreaterOrEqual(t, task.StateUpdateTime, startTime)
	gotSubtasks, err := tm.GetAllSubtasksByStepAndState(ctx, task.ID, task.Step, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Len(t, gotSubtasks, len(subtasks))
	sort.Slice(gotSubtasks, func(i, j int) bool {
		return gotSubtasks[i].Ordinal < gotSubtasks[j].Ordinal
	})
	for i, subtask := range gotSubtasks {
		require.Equal(t, fmt.Appendf(nil, "%d", i), subtask.Meta)
		require.Equal(t, i+1, subtask.Ordinal)
		require.Equal(t, 11, subtask.Concurrency)
		require.Equal(t, ":4000", subtask.ExecID)
		require.Equal(t, proto.TaskTypeExample, subtask.Type)
		require.GreaterOrEqual(t, subtask.CreateTime, startTime)
	}
}

func TestGetActiveTaskCountsByKeyspace(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	summary, err := gm.GetActiveTaskCountsByKeyspace(ctx)
	require.NoError(t, err)
	require.NotNil(t, summary)
	require.Zero(t, summary.Total)
	require.Empty(t, summary.PerKeyspace)

	_, err = gm.CreateTask(ctx, "key-ks1-1", "test", "ks1", 1, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	_, err = gm.CreateTask(ctx, "key-ks1-2", "test", "ks1", 1, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	_, err = gm.CreateTask(ctx, "key-ks2-1", "test", "ks2", 1, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)

	summary, err = gm.GetActiveTaskCountsByKeyspace(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, summary.Total)
	require.EqualValues(t, 2, summary.PerKeyspace["ks1"])
	require.EqualValues(t, 1, summary.PerKeyspace["ks2"])
}

func TestSwitchTaskStep(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))
	taskID, err := tm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	task, err := tm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
	subtasksStepOne := make([]*proto.Subtask, 3)
	for i := range subtasksStepOne {
		subtasksStepOne[i] = proto.NewSubtask(proto.StepOne, taskID, proto.TaskTypeExample,
			":4000", 11, fmt.Appendf(nil, "%d", i), i+1)
	}
	startTime := time.Unix(time.Now().Unix(), 0)
	task.Meta = []byte("changed meta")
	require.NoError(t, tm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasksStepOne))
	task, err = tm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	require.Equal(t, []byte("changed meta"), task.Meta)
	checkAfterSwitchStep(t, startTime, task, subtasksStepOne, proto.StepOne)
	// switch step again, no effect
	// some fields are changed in prev call, change back.
	task.State = proto.TaskStatePending
	task.Step = proto.StepInit
	require.NoError(t, tm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasksStepOne))
	task, err = tm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	checkAfterSwitchStep(t, startTime, task, subtasksStepOne, proto.StepOne)
	// switch step to step two
	time.Sleep(time.Second)
	taskStartTime := task.StartTime
	subtasksStepTwo := make([]*proto.Subtask, 3)
	for i := range subtasksStepTwo {
		subtasksStepTwo[i] = proto.NewSubtask(proto.StepTwo, taskID, proto.TaskTypeExample,
			":4000", 11, fmt.Appendf(nil, "%d", i), i+1)
	}
	require.NoError(t, tk.Session().GetSessionVars().SetSystemVar(vardef.TiDBMemQuotaQuery, "1024"))
	require.NoError(t, tm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepTwo, subtasksStepTwo))
	value, ok := tk.Session().GetSessionVars().GetSystemVar(vardef.TiDBMemQuotaQuery)
	require.True(t, ok)
	require.Equal(t, "1024", value)
	task, err = tm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	// start time should not change
	require.Equal(t, taskStartTime, task.StartTime)
	checkAfterSwitchStep(t, startTime, task, subtasksStepTwo, proto.StepTwo)

	t.Run("prepare transition persists fields and exposes zero-row CAS", func(t *testing.T) {
		prepareTaskID, err := tm.CreateTask(ctx, "prepare-key", "test", "", 1, "", 1, proto.ExtraParams{}, []byte("init-meta"))
		require.NoError(t, err)
		prepareTask, err := tm.GetTaskByID(ctx, prepareTaskID)
		require.NoError(t, err)
		checkTaskStateStep(t, prepareTask, proto.TaskStatePending, proto.StepInit)

		prepareTask.Meta = []byte(`{"prepare":"done"}`)
		prepareTask.RequiredSlots = 8
		prepareTask.MaxNodeCount = 6
		prepareTask.ExtraParams = proto.ExtraParams{
			ManualRecovery: true,
			PrepareMode:    proto.PrepareModeRequired,
		}
		switchTime := time.Unix(time.Now().Unix(), 0)
		switched, err := tm.SwitchTaskStepAfterPrepare(ctx, prepareTask)
		require.NoError(t, err)
		require.True(t, switched)

		persistedTask, err := tm.GetTaskByID(ctx, prepareTaskID)
		require.NoError(t, err)
		checkTaskStateStep(t, persistedTask, proto.TaskStatePending, proto.StepPrepared)
		require.Equal(t, []byte(`{"prepare":"done"}`), persistedTask.Meta)
		require.Equal(t, 8, persistedTask.RequiredSlots)
		require.Equal(t, 6, persistedTask.MaxNodeCount)
		require.Equal(t, proto.ExtraParams{}, persistedTask.ExtraParams)
		require.Zero(t, persistedTask.StartTime)
		require.GreaterOrEqual(t, persistedTask.StateUpdateTime, switchTime)
		tk.MustQuery(fmt.Sprintf("select count(1) from mysql.tidb_background_subtask where task_key = '%d'", prepareTaskID)).
			Check(testkit.Rows("0"))

		prepareTask.Meta = []byte(`{"prepare":"stale-owner"}`)
		prepareTask.RequiredSlots = 99
		prepareTask.MaxNodeCount = 99
		prepareTask.ExtraParams = proto.ExtraParams{
			PrepareMode: proto.PrepareModeDisabled,
		}
		switched, err = tm.SwitchTaskStepAfterPrepare(ctx, prepareTask)
		require.NoError(t, err)
		require.False(t, switched)

		persistedTask, err = tm.GetTaskByID(ctx, prepareTaskID)
		require.NoError(t, err)
		require.Equal(t, []byte(`{"prepare":"done"}`), persistedTask.Meta)
		require.Equal(t, 8, persistedTask.RequiredSlots)
		require.Equal(t, 6, persistedTask.MaxNodeCount)
		require.Equal(t, proto.ExtraParams{}, persistedTask.ExtraParams)
	})
}

func TestGetSubtaskSummaries(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))
	taskID, err := tm.CreateTask(ctx, "test", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)

	subtasks := make([]*proto.Subtask, 3)
	for i := range subtasks {
		subtasks[i] = proto.NewSubtask(proto.StepOne, taskID, proto.TaskTypeExample,
			":4000", 11, fmt.Appendf(nil, "%d", i), i+1)
	}

	task, err := tm.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasks))

	summary := &execute.SubtaskSummary{
		RowCnt:    *atomic.NewInt64(100),
		Processed: *atomic.NewInt64(200),
	}
	bytes, err := json.Marshal(summary)
	require.NoError(t, err)

	tk.MustExec(fmt.Sprintf("update mysql.tidb_background_subtask set summary = '%s' where task_key = '%d'", string(bytes), task.ID))
	summaries, err := tm.GetAllSubtaskSummaryByStep(ctx, subtasks[0].TaskID, proto.StepOne)
	require.NoError(t, err)
	require.Len(t, summaries, len(subtasks))
	for _, summary := range summaries {
		require.EqualValues(t, 100, summary.RowCnt.Load())
		require.EqualValues(t, 200, summary.Processed.Load())
	}
	tasksByKey, err := tm.GetTasksByKeysWithHistory(ctx, []string{"test", "missing"})
	require.NoError(t, err)
	require.Len(t, tasksByKey, 1)
	require.Equal(t, taskID, tasksByKey["test"].ID)
	bulkSummaries, err := tm.GetSubtaskSummaries(ctx, map[int64]proto.Step{
		taskID: proto.StepOne,
		999999: proto.StepOne,
	})
	require.NoError(t, err)
	require.Len(t, bulkSummaries[taskID], len(subtasks))
	require.Empty(t, bulkSummaries[999999])

	// If the JSON value is wrong, we still get an empty summary.
	// This can only happen if the summary field is manually updated.
	// It's acceptable, as the correct summary will be set by the executor later.
	tk.MustExec(fmt.Sprintf(`update mysql.tidb_background_subtask set summary = '{"wrong_key": 123}' where task_key = '%d'`, task.ID))
	summaries, err = tm.GetAllSubtaskSummaryByStep(ctx, subtasks[0].TaskID, proto.StepOne)
	require.NoError(t, err)
	for _, summary := range summaries {
		require.EqualValues(t, 0, summary.RowCnt.Load())
		require.EqualValues(t, 0, summary.Processed.Load())
	}
}

func TestSwitchTaskStepInBatch(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))
	// normal flow
	prepare := func(taskKey string) (*proto.Task, []*proto.Subtask) {
		taskID, err := tm.CreateTask(ctx, taskKey, "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
		require.NoError(t, err)
		task, err := tm.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		checkTaskStateStep(t, task, proto.TaskStatePending, proto.StepInit)
		subtasks := make([]*proto.Subtask, 3)
		for i := range subtasks {
			subtasks[i] = proto.NewSubtask(proto.StepOne, taskID, proto.TaskTypeExample,
				":4000", 11, fmt.Appendf(nil, "%d", i), i+1)
		}
		return task, subtasks
	}
	startTime := time.Unix(time.Now().Unix(), 0)
	task1, subtasks1 := prepare("key1")
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task1, proto.TaskStateRunning, proto.StepOne, subtasks1))
	task1, err := tm.GetTaskByID(ctx, task1.ID)
	require.NoError(t, err)
	checkAfterSwitchStep(t, startTime, task1, subtasks1, proto.StepOne)

	// mock another scheduler inserted some subtasks
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/waitBeforeInsertSubtasks", `1*return(true)`)
	task2, subtasks2 := prepare("key2")
	go func() {
		storage.TestChannel <- struct{}{}
		tk2 := testkit.NewTestKit(t, store)
		subtask := subtasks2[0]
		_, err = sqlexec.ExecSQL(ctx, tk2.Session(), `
			insert into mysql.tidb_background_subtask(
				step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
			values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
			subtask.Step, subtask.TaskID, subtask.ExecID, subtask.Meta,
			proto.TaskStatePending, proto.Type2Int(subtask.Type), subtask.Concurrency, subtask.Ordinal)
		require.NoError(t, err)
		storage.TestChannel <- struct{}{}
	}()
	err = tm.SwitchTaskStepInBatch(ctx, task2, proto.TaskStateRunning, proto.StepOne, subtasks2)
	require.ErrorIs(t, err, kv.ErrKeyExists)
	task2, err = tm.GetTaskByID(ctx, task2.ID)
	require.NoError(t, err)
	checkTaskStateStep(t, task2, proto.TaskStatePending, proto.StepInit)
	gotSubtasks, err := tm.GetAllSubtasksByStepAndState(ctx, task2.ID, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Len(t, gotSubtasks, 1)
	// run again, should success
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task2, proto.TaskStateRunning, proto.StepOne, subtasks2))
	task2, err = tm.GetTaskByID(ctx, task2.ID)
	require.NoError(t, err)
	checkAfterSwitchStep(t, startTime, task2, subtasks2, proto.StepOne)

	// mock subtasks unstable
	task3, subtasks3 := prepare("key3")
	for i := range 2 {
		subtask := subtasks3[i]
		_, err = sqlexec.ExecSQL(ctx, tk.Session(), `
			insert into mysql.tidb_background_subtask(
				step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
			values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
			subtask.Step, subtask.TaskID, subtask.ExecID, subtask.Meta,
			proto.TaskStatePending, proto.Type2Int(subtask.Type), subtask.Concurrency, subtask.Ordinal)
		require.NoError(t, err)
	}
	err = tm.SwitchTaskStepInBatch(ctx, task3, proto.TaskStateRunning, proto.StepOne, subtasks3[:1])
	require.ErrorIs(t, err, storage.ErrUnstableSubtasks)
	require.ErrorContains(t, err, "expected 1, got 2")

	// Reconcile conflicting pending exec_id from a concurrent/previous scheduler
	// before making the step runnable, and ignore stale schedulers after switch.
	task4, subtasks4 := prepare("key4")
	_, err = sqlexec.ExecSQL(ctx, tk.Session(), `
		insert into mysql.tidb_background_subtask(
			step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
		values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
		subtasks4[0].Step, subtasks4[0].TaskID, ":4001", subtasks4[0].Meta,
		proto.SubtaskStatePending, proto.Type2Int(subtasks4[0].Type), subtasks4[0].Concurrency, subtasks4[0].Ordinal)
	require.NoError(t, err)
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task4, proto.TaskStateRunning, proto.StepOne, subtasks4))
	task4After, err := tm.GetTaskByID(ctx, task4.ID)
	require.NoError(t, err)
	checkAfterSwitchStep(t, startTime, task4After, subtasks4, proto.StepOne)

	// A stale scheduler retrying SwitchTaskStepInBatch with old task state/step
	// must not overwrite the winning scheduler's subtask assignments.
	staleSubtasks := make([]*proto.Subtask, len(subtasks4))
	for i, st := range subtasks4 {
		cp := *st
		cp.ExecID = ":4001"
		staleSubtasks[i] = &cp
	}
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task4, proto.TaskStateRunning, proto.StepOne, staleSubtasks))
	checkAfterSwitchStep(t, startTime, task4After, subtasks4, proto.StepOne)

	// Reconciling large-metadata pending subtasks across transactions must stay
	// within TxnTotalSizeLimit when all individually valid rows move to a new node.
	task6, _ := prepare("key6")
	largeSubtasks := make([]*proto.Subtask, 3)
	for i := range largeSubtasks {
		meta := make([]byte, 70*1024)
		meta[0] = byte(i + 1)
		largeSubtasks[i] = proto.NewSubtask(proto.StepOne, task6.ID, proto.TaskTypeExample,
			":4000", 11, meta, i+1)
		_, err = sqlexec.ExecSQL(ctx, tk.Session(), `
			insert into mysql.tidb_background_subtask(
				step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
			values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
			largeSubtasks[i].Step, largeSubtasks[i].TaskID, ":4001", largeSubtasks[i].Meta,
			proto.SubtaskStatePending, proto.Type2Int(largeSubtasks[i].Type), largeSubtasks[i].Concurrency, largeSubtasks[i].Ordinal)
		require.NoError(t, err)
	}
	oldTxnLimit := kv.TxnTotalSizeLimit.Swap(128 * 1024)
	t.Cleanup(func() { kv.TxnTotalSizeLimit.Store(oldTxnLimit) })
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task6, proto.TaskStateRunning, proto.StepOne, largeSubtasks))
	kv.TxnTotalSizeLimit.Store(oldTxnLimit)
	task6After, err := tm.GetTaskByID(ctx, task6.ID)
	require.NoError(t, err)
	checkTaskStateStep(t, task6After, proto.TaskStateRunning, proto.StepOne)
	gotLargeSubtasks, err := tm.GetAllSubtasksByStepAndState(ctx, task6.ID, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Len(t, gotLargeSubtasks, len(largeSubtasks))
	for _, st := range gotLargeSubtasks {
		require.Equal(t, ":4000", st.ExecID)
		require.Len(t, st.Meta, 70*1024)
	}

	// Under REPEATABLE READ, a replacement scheduler that begins its txn before
	// another scheduler commits an intermediate reconciliation batch must still
	// see that committed reassignment after acquiring the task-row lock.
	t.Run("snapshot_overlap_between_batches", func(t *testing.T) {
		task7, subtasks7 := prepare("key7")
		for _, st := range subtasks7 {
			_, err = sqlexec.ExecSQL(ctx, tk.Session(), `
				insert into mysql.tidb_background_subtask(
					step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
				values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
				st.Step, st.TaskID, ":4000", st.Meta,
				proto.SubtaskStatePending, proto.Type2Int(st.Type), st.Concurrency, st.Ordinal)
			require.NoError(t, err)
		}
		injected := false
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeLockTaskForSwitchStep", func() {
			if injected {
				return
			}
			injected = true
			// Commit an intermediate reassignment after SwitchTaskStepInBatch has
			// already started its txn (BEGIN), leaving tidb_global_task unchanged.
			tkOther := testkit.NewTestKit(t, store)
			_, err := sqlexec.ExecSQL(ctx, tkOther.Session(), `
				update mysql.tidb_background_subtask
				set exec_id = %?
				where task_key = %? and step = %? and ordinal = %? and state = %?`,
				":4001", storage.TaskIDToKey(task7.ID), proto.StepOne, 1, proto.SubtaskStatePending)
			require.NoError(t, err)
		})
		require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task7, proto.TaskStateRunning, proto.StepOne, subtasks7))
		task7After, err := tm.GetTaskByID(ctx, task7.ID)
		require.NoError(t, err)
		checkAfterSwitchStep(t, startTime, task7After, subtasks7, proto.StepOne)
	})

	// Two overlapping SwitchTaskStepInBatch calls before the step switch must
	// serialize on the task row so the losing scheduler cannot sneak a partial
	// exec_id reassignment in before the winner commits.
	task5, subtasks5 := prepare("key5")
	for i, st := range subtasks5 {
		execID := ":4000"
		if i == 0 {
			execID = ":4001"
		}
		_, err = sqlexec.ExecSQL(ctx, tk.Session(), `
			insert into mysql.tidb_background_subtask(
				step, task_key, exec_id, meta, state, type, concurrency, ordinal, create_time, checkpoint, summary)
			values (%?, %?, %?, %?, %?, %?, %?, %?, CURRENT_TIMESTAMP(), '{}', '{}')`,
			st.Step, st.TaskID, execID, st.Meta,
			proto.SubtaskStatePending, proto.Type2Int(st.Type), st.Concurrency, st.Ordinal)
		require.NoError(t, err)
	}
	altSubtasks5 := make([]*proto.Subtask, len(subtasks5))
	for i, st := range subtasks5 {
		cp := *st
		cp.ExecID = ":4001"
		altSubtasks5[i] = &cp
	}
	started := make(chan struct{})
	loserErrCh := make(chan error, 1)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/beforeReconcilePendingSubtasks", func() {
		close(started)
		// Give the concurrent scheduler time to reach the task row lock and
		// verify it cannot complete or mutate pending rows before we commit.
		select {
		case err := <-loserErrCh:
			t.Errorf("concurrent SwitchTaskStepInBatch finished before winner committed: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	})
	go func() {
		<-started
		loserErrCh <- tm.SwitchTaskStepInBatch(ctx, task5, proto.TaskStateRunning, proto.StepOne, altSubtasks5)
	}()
	require.NoError(t, tm.SwitchTaskStepInBatch(ctx, task5, proto.TaskStateRunning, proto.StepOne, subtasks5))
	require.NoError(t, <-loserErrCh)
	task5After, err := tm.GetTaskByID(ctx, task5.ID)
	require.NoError(t, err)
	checkAfterSwitchStep(t, startTime, task5After, subtasks5, proto.StepOne)
}

func TestGetTopUnfinishedTasks(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)

	t.Cleanup(proto.SetMaxConcurrentTaskForTest(4))
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))
	taskStates := []proto.TaskState{
		proto.TaskStateSucceed,
		proto.TaskStatePending,
		proto.TaskStateRunning,
		proto.TaskStateReverting,
		proto.TaskStateCancelling,
		proto.TaskStatePausing,  // key/5
		proto.TaskStateResuming, // key/6
		proto.TaskStateFailed,
		proto.TaskStatePending,
		proto.TaskStatePending,
		proto.TaskStatePending,
		proto.TaskStatePending,
		proto.TaskStateModifying,
	}
	for i, state := range taskStates {
		taskKey := fmt.Sprintf("key/%d", i)
		_, err := gm.CreateTask(ctx, taskKey, "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
		require.NoError(t, err)
		require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
			_, err := se.GetSQLExecutor().ExecuteInternal(ctx, `
				update mysql.tidb_global_task set state = %? where task_key = %?`,
				state, taskKey)
			return err
		}))
	}
	// adjust task order
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, err := se.GetSQLExecutor().ExecuteInternal(ctx, `
				update mysql.tidb_global_task set create_time = current_timestamp`)
		return err
	}))
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, err := se.GetSQLExecutor().ExecuteInternal(ctx, `
				update mysql.tidb_global_task
				set create_time = timestampadd(minute, -10, current_timestamp)
				where task_key = 'key/5'`)
		return err
	}))
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		_, err := se.GetSQLExecutor().ExecuteInternal(ctx, `
				update mysql.tidb_global_task set priority = 100 where task_key = 'key/6'`)
		return err
	}))
	require.NoError(t, gm.WithNewSession(func(se sessionctx.Context) error {
		rs, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `
				select count(1) from mysql.tidb_global_task`)
		require.Len(t, rs, 1)
		require.Equal(t, int64(13), rs[0].GetInt64(0))
		return err
	}))
	getTaskKeys := func(tasks []*proto.TaskBase) []string {
		taskKeys := make([]string, 0, len(tasks))
		for _, task := range tasks {
			taskKeys = append(taskKeys, task.Key)
		}
		return taskKeys
	}
	tasks, err := gm.GetTopUnfinishedTasks(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 8)
	require.Equal(t, []string{"key/6", "key/5", "key/1", "key/2", "key/3", "key/4", "key/8", "key/9"}, getTaskKeys(tasks))

	defer vardef.DXFTaskConcurrencyLimit.Store(vardef.DXFTaskConcurrencyLimit.Swap(64))
	tasks, err = gm.GetTopUnfinishedTasks(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 11)
	vardef.DXFTaskConcurrencyLimit.Store(0)

	restoreMaxConcurrentTask := proto.SetMaxConcurrentTaskForTest(6)
	tasks, err = gm.GetTopUnfinishedTasks(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 11)
	require.Equal(t, []string{"key/6", "key/5", "key/1", "key/2", "key/3", "key/4", "key/8", "key/9", "key/10", "key/11", "key/12"}, getTaskKeys(tasks))
	restoreMaxConcurrentTask()

	restoreMaxConcurrentTask = proto.SetMaxConcurrentTaskForTest(3)
	tasks, err = gm.GetTopNoNeedResourceTasks(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"key/5", "key/3", "key/4", "key/12"}, getTaskKeys(tasks))
	restoreMaxConcurrentTask()

	restoreMaxConcurrentTask = proto.SetMaxConcurrentTaskForTest(1)
	tasks, err = gm.GetTopNoNeedResourceTasks(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"key/5", "key/3"}, getTaskKeys(tasks))
	restoreMaxConcurrentTask()
}

func TestGetUsedSlotsOnNodesAndBusyNodes(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)

	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb-1", []byte(""), proto.SubtaskStateRunning, "test", 12)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb-2", []byte(""), proto.SubtaskStatePending, "test", 12)
	testutil.InsertSubtask(t, sm, 2, proto.StepOne, "tidb-2", []byte(""), proto.SubtaskStatePending, "test", 8)
	testutil.InsertSubtask(t, sm, 3, proto.StepOne, "tidb-3", []byte(""), proto.SubtaskStatePending, "test", 8)
	testutil.InsertSubtask(t, sm, 4, proto.StepOne, "tidb-3", []byte(""), proto.SubtaskStateFailed, "test", 8)
	testutil.InsertSubtask(t, sm, 5, proto.StepOne, "tidb-4", []byte(""), proto.SubtaskStateFailed, "test", 8)

	slotsOnNodes, err := sm.GetUsedSlotsOnNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]int{
		"tidb-1": 12,
		"tidb-2": 20,
		"tidb-3": 8,
	}, slotsOnNodes)

	busyNodes, err := sm.GetBusyNodes(ctx)
	require.NoError(t, err)
	slices.SortFunc(busyNodes, func(a, b schstatus.Node) int {
		return cmp.Compare(a.ID, b.ID)
	})
	require.EqualValues(t, []schstatus.Node{{ID: "tidb-1"}, {ID: "tidb-2"}, {ID: "tidb-3"}}, busyNodes)
}

func TestGetActiveSubtasks(t *testing.T) {
	_, tm, ctx := testutil.InitTableTest(t)
	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))
	id, err := tm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.Equal(t, int64(1), id)
	task, err := tm.GetTaskByID(ctx, id)
	require.NoError(t, err)

	subtasks := make([]*proto.Subtask, 0, 3)
	for i := range 3 {
		subtasks = append(subtasks,
			proto.NewSubtask(proto.StepOne, id, "test", fmt.Sprintf("tidb%d", i), 8, []byte("{}}"), i+1),
		)
	}
	require.NoError(t, tm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subtasks))
	require.NoError(t, tm.FinishSubtask(ctx, "tidb0", 1, []byte("{}}")))
	require.NoError(t, tm.StartSubtask(ctx, 2, "tidb1"))

	activeSubtasks, err := tm.GetActiveSubtasks(ctx, task.ID)
	require.NoError(t, err)
	require.Len(t, activeSubtasks, 2)
	slices.SortFunc(activeSubtasks, func(i, j *proto.SubtaskBase) int {
		return int(i.ID - j.ID)
	})
	require.Equal(t, int64(2), activeSubtasks[0].ID)
	require.Equal(t, proto.SubtaskStateRunning, activeSubtasks[0].State)
	require.Equal(t, int64(3), activeSubtasks[1].ID)
	require.Equal(t, proto.SubtaskStatePending, activeSubtasks[1].State)

	const (
		adjacentTaskID = int64(9007199254740992)
		targetTaskID   = int64(9007199254740993)
		largeIDExec    = "large-id-exec"
	)
	testutil.InsertSubtask(t, tm, adjacentTaskID, proto.StepOne, largeIDExec, nil, proto.SubtaskStatePending, proto.TaskTypeExample, 8)
	testutil.InsertSubtask(t, tm, targetTaskID, proto.StepOne, largeIDExec, nil, proto.SubtaskStatePending, proto.TaskTypeExample, 8)

	activeSubtasks, err = tm.GetActiveSubtasks(ctx, targetTaskID)
	require.NoError(t, err)
	require.Len(t, activeSubtasks, 1)
	require.Equal(t, targetTaskID, activeSubtasks[0].TaskID)

	filteredSubtasks, err := tm.GetSubtasksByExecIDAndStepAndStates(
		ctx, largeIDExec, targetTaskID, proto.StepOne, proto.SubtaskStatePending,
	)
	require.NoError(t, err)
	require.Len(t, filteredSubtasks, 1)
	require.Equal(t, targetTaskID, filteredSubtasks[0].TaskID)
}

func TestSubTaskTable(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	timeBeforeCreate := time.Unix(time.Now().Unix(), 0)
	require.NoError(t, sm.InitMeta(ctx, ":4000", ""))
	id, err := sm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.Equal(t, int64(1), id)
	err = sm.SwitchTaskStep(
		ctx,
		&proto.Task{TaskBase: proto.TaskBase{ID: 1, State: proto.TaskStatePending, Step: proto.StepInit}},
		proto.TaskStateRunning,
		proto.StepOne,
		[]*proto.Subtask{proto.NewSubtask(proto.StepOne, 1, proto.TaskTypeExample, "tidb1", 11, []byte("test"), 1)},
	)
	require.NoError(t, err)

	nilTask, err := sm.GetFirstSubtaskInStates(ctx, "tidb2", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Nil(t, nilTask)

	subtask, err := sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, proto.StepOne, subtask.Step)
	require.Equal(t, proto.TaskTypeExample, subtask.Type)
	require.Equal(t, int64(1), subtask.TaskID)
	require.Equal(t, proto.SubtaskStatePending, subtask.State)
	require.Equal(t, "tidb1", subtask.ExecID)
	require.Equal(t, []byte("test"), subtask.Meta)
	require.Equal(t, 11, subtask.Concurrency)
	require.GreaterOrEqual(t, subtask.CreateTime, timeBeforeCreate)
	require.Equal(t, 1, subtask.Ordinal)
	require.Zero(t, subtask.StartTime)
	require.Zero(t, subtask.UpdateTime)
	require.Equal(t, "{}", subtask.Summary)

	subtask2, err := sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, subtask, subtask2)

	cntByStates, err := sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepOne)
	require.NoError(t, err)
	require.Len(t, cntByStates, 1)
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStatePending])

	ts := time.Now()
	time.Sleep(time.Second)
	require.NoError(t, sm.StartSubtask(ctx, 1, "tidb1"))

	err = sm.StartSubtask(ctx, 1, "tidb2")
	require.ErrorIs(t, err, storage.ErrSubtaskNotFound)

	subtask, err = sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Nil(t, subtask)

	subtask, err = sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepOne, proto.SubtaskStateRunning)
	require.NoError(t, err)
	require.Equal(t, proto.TaskTypeExample, subtask.Type)
	require.Equal(t, int64(1), subtask.TaskID)
	require.Equal(t, proto.SubtaskStateRunning, subtask.State)
	require.Equal(t, "tidb1", subtask.ExecID)
	require.Equal(t, []byte("test"), subtask.Meta)
	require.GreaterOrEqual(t, subtask.StartTime, ts)
	require.GreaterOrEqual(t, subtask.UpdateTime, ts)

	// check update time after state change to cancel
	time.Sleep(time.Second)
	require.NoError(t, sm.FailSubtask(ctx, "tidb1", 1, errors.New("mock err")))
	subtask2, err = sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepOne, proto.SubtaskStateFailed)
	require.NoError(t, err)
	require.Equal(t, proto.SubtaskStateFailed, subtask2.State)
	require.Greater(t, subtask2.UpdateTime, subtask.UpdateTime)

	cntByStates, err = sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepOne)
	require.NoError(t, err)
	require.Equal(t, int64(0), cntByStates[proto.SubtaskStatePending])

	require.NoError(t, testutil.DeleteSubtasksByTaskID(ctx, sm, 1))

	testutil.CreateSubTask(t, sm, 2, proto.StepOne, "tidb1", []byte("test"), proto.TaskTypeExample, 11)

	subtasks, err := sm.GetAllSubtasksByStepAndState(ctx, 2, proto.StepOne, proto.SubtaskStateSucceed)
	require.NoError(t, err)
	require.Len(t, subtasks, 0)

	subtasks, err = testutil.GetSubtasksByTaskID(ctx, sm, 2)
	require.NoError(t, err)
	require.Len(t, subtasks, 1)
	subtaskID := subtasks[0].ID
	require.NoError(t, sm.FinishSubtask(ctx, "tidb1", subtaskID, []byte{}))

	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 2, proto.StepOne, proto.SubtaskStateSucceed)
	require.NoError(t, err)
	require.Len(t, subtasks, 1)

	rowCount, err := sm.GetSubtaskRowCount(ctx, 2, proto.StepOne)
	require.NoError(t, err)
	require.Equal(t, int64(0), rowCount)
	require.NoError(t, sm.UpdateSubtaskSummary(ctx, subtaskID, &execute.SubtaskSummary{RowCnt: *atomic.NewInt64(100)}))
	rowCount, err = sm.GetSubtaskRowCount(ctx, 2, proto.StepOne)
	require.NoError(t, err)
	require.EqualValues(t, 100, rowCount)

	getSubtaskBaseSlice := func(sts []*proto.Subtask) []*proto.SubtaskBase {
		res := make([]*proto.SubtaskBase, 0, len(sts))
		for _, st := range sts {
			res = append(res, &st.SubtaskBase)
		}
		return res
	}
	// test UpdateSubtasksExecIDs
	// 1. update one subtask
	testutil.CreateSubTask(t, sm, 5, proto.StepOne, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	subtasks[0].ExecID = "tidb2"
	subtaskBases := getSubtaskBaseSlice(subtasks)
	require.NoError(t, sm.UpdateSubtasksExecIDs(ctx, subtaskBases))
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, "tidb2", subtasks[0].ExecID)
	// 2. update 2 subtasks
	testutil.CreateSubTask(t, sm, 5, proto.StepOne, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	subtasks[0].ExecID = "tidb3"
	subtaskBases = getSubtaskBaseSlice(subtasks)
	require.NoError(t, sm.UpdateSubtasksExecIDs(ctx, subtaskBases))
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, "tidb3", subtasks[0].ExecID)
	require.Equal(t, "tidb1", subtasks[1].ExecID)
	// update fail
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb1", subtasks[0].ID, proto.SubtaskStateRunning, nil))
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, "tidb3", subtasks[0].ExecID)
	subtasks[0].ExecID = "tidb2"
	// update success
	subtaskBases = getSubtaskBaseSlice(subtasks)
	require.NoError(t, sm.UpdateSubtasksExecIDs(ctx, subtaskBases))
	subtasks, err = sm.GetAllSubtasksByStepAndState(ctx, 5, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, "tidb2", subtasks[0].ExecID)

	// test GetSubtaskErrors: skips nil errors and prioritizes non-cancel errors deterministically
	canceledSubtaskID := testutil.CreateSubTask(t, sm, 7, proto.StepOne, "tidb0", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb0", canceledSubtaskID, proto.SubtaskStateCanceled, nil))
	cancelErrSubtaskID := testutil.CreateSubTask(t, sm, 7, proto.StepOne, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb1", cancelErrSubtaskID, proto.SubtaskStateFailed, context.Canceled))
	realErrSubtaskID := testutil.CreateSubTask(t, sm, 7, proto.StepOne, "tidb2", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb2", realErrSubtaskID, proto.SubtaskStateFailed, kv.ErrKeyExists.FastGenByArgs("1", "idx")))
	secondRealErrSubtaskID := testutil.CreateSubTask(t, sm, 7, proto.StepOne, "tidb3", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb3", secondRealErrSubtaskID, proto.SubtaskStateFailed, errors.New("test err")))
	subtaskErrs, err := sm.GetSubtaskErrors(ctx, 7)
	require.NoError(t, err)
	require.Len(t, subtaskErrs, 3)
	require.ErrorContains(t, subtaskErrs[0], "Duplicate entry")
	require.ErrorContains(t, subtaskErrs[1], "test err")
	require.ErrorContains(t, subtaskErrs[2], "context canceled")
}

func TestBothTaskAndSubTaskTable(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	require.NoError(t, sm.InitMeta(ctx, ":4000", ""))
	id, err := sm.CreateTask(ctx, "key1", "test", "", 4, "", 0, proto.ExtraParams{}, []byte("test"))
	require.NoError(t, err)
	require.Equal(t, int64(1), id)

	task, err := testutil.GetOneTask(ctx, sm)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePending, task.State)

	// isSubTaskRevert: false
	subTasks := []*proto.Subtask{
		proto.NewSubtask(proto.StepOne, task.ID, proto.TaskTypeExample, "instance1", 1, []byte("m1"), 1),
		proto.NewSubtask(proto.StepOne, task.ID, proto.TaskTypeExample, "instance2", 1, []byte("m2"), 2),
	}
	err = sm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, subTasks)
	require.NoError(t, err)

	task, err = sm.GetTaskByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStateRunning, task.State)

	subtask1, err := sm.GetFirstSubtaskInStates(ctx, "instance1", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, int64(1), subtask1.ID)
	require.Equal(t, proto.TaskTypeExample, subtask1.Type)
	require.Equal(t, []byte("m1"), subtask1.Meta)

	subtask2, err := sm.GetFirstSubtaskInStates(ctx, "instance2", 1, proto.StepOne, proto.SubtaskStatePending)
	require.NoError(t, err)
	require.Equal(t, int64(2), subtask2.ID)
	require.Equal(t, proto.TaskTypeExample, subtask2.Type)
	require.Equal(t, []byte("m2"), subtask2.Meta)

	cntByStates, err := sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepOne)
	require.NoError(t, err)
	require.Len(t, cntByStates, 1)
	require.Equal(t, int64(2), cntByStates[proto.SubtaskStatePending])
}

func TestGetSubtaskCntByStates(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb1", nil, proto.SubtaskStatePending, "test", 1)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb1", nil, proto.SubtaskStatePending, "test", 1)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb1", nil, proto.SubtaskStateRunning, "test", 1)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb1", nil, proto.SubtaskStateSucceed, "test", 1)
	testutil.InsertSubtask(t, sm, 1, proto.StepOne, "tidb1", nil, proto.SubtaskStateFailed, "test", 1)
	testutil.InsertSubtask(t, sm, 1, proto.StepTwo, "tidb1", nil, proto.SubtaskStateFailed, "test", 1)
	cntByStates, err := sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepOne)
	require.NoError(t, err)
	require.Len(t, cntByStates, 4)
	require.Equal(t, int64(2), cntByStates[proto.SubtaskStatePending])
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStateRunning])
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStateSucceed])
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStateFailed])
	cntByStates, err = sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepTwo)
	require.NoError(t, err)
	require.Len(t, cntByStates, 1)
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStateFailed])

	taskID := int64(2)
	canceledErrSubtask := testutil.CreateSubTask(t, sm, taskID, proto.StepOne, "tidb0", nil, proto.TaskTypeExample, 1)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb0", canceledErrSubtask, proto.SubtaskStateFailed, context.Canceled))
	failedWithErr := testutil.CreateSubTask(t, sm, taskID, proto.StepOne, "tidb1", nil, proto.TaskTypeExample, 1)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb1", failedWithErr, proto.SubtaskStateFailed, errors.New("subtask failed")))
	failedWithoutErr := testutil.CreateSubTask(t, sm, taskID, proto.StepOne, "tidb2", nil, proto.TaskTypeExample, 1)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb2", failedWithoutErr, proto.SubtaskStateFailed, nil))
	canceledWithoutErr := testutil.CreateSubTask(t, sm, taskID, proto.StepOne, "tidb3", nil, proto.TaskTypeExample, 1)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb3", canceledWithoutErr, proto.SubtaskStateCanceled, nil))

	cntByStates, subTaskErrs, err := sm.GetSubtaskStateCntAndErrorsByStep(ctx, taskID, proto.StepOne)
	require.NoError(t, err)
	require.Equal(t, int64(3), cntByStates[proto.SubtaskStateFailed])
	require.Equal(t, int64(1), cntByStates[proto.SubtaskStateCanceled])
	require.Len(t, subTaskErrs, 2)
	require.ErrorContains(t, subTaskErrs[0], "subtask failed")
	require.ErrorContains(t, subTaskErrs[1], "context canceled")
}

func TestDistFrameworkMeta(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	originNodeResource := storage.GetNodeResource()
	t.Cleanup(func() {
		storage.SetNodeResource(originNodeResource)
	})

	// when no node
	_, err := sm.GetCPUCountOfNode(ctx)
	require.ErrorContains(t, err, "no managed nodes")
	storage.SetNodeResource(proto.NewNodeResource(0, 0, 0))
	require.NoError(t, sm.InitMeta(ctx, ":4000", "background"))
	_, err = sm.GetCPUCountOfNode(ctx)
	require.ErrorContains(t, err, "no managed node have enough resource")

	storage.SetNodeResource(proto.NewNodeResource(100, 100, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4000", "background"))
	storage.SetNodeResource(proto.NewNodeResource(8, 8, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4001", ""))
	require.NoError(t, sm.InitMeta(ctx, ":4002", "background"))
	nodes, err := sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4000", Role: "background", CPUCount: 100},
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "background", CPUCount: 8},
	}, nodes)

	storage.SetNodeResource(proto.NewNodeResource(100, 100, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4002", ""))
	require.NoError(t, sm.InitMeta(ctx, ":4003", "background"))

	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4000", Role: "background", CPUCount: 100},
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "", CPUCount: 100},
		{ID: ":4003", Role: "background", CPUCount: 100},
	}, nodes)
	cpuCount, err := sm.GetCPUCountOfNode(ctx)
	require.NoError(t, err)
	require.Equal(t, 100, cpuCount)

	require.NoError(t, sm.InitMeta(ctx, ":4002", "background"))

	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{":4000"}))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "background", CPUCount: 100},
		{ID: ":4003", Role: "background", CPUCount: 100},
	}, nodes)

	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{":4003"}))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "background", CPUCount: 100},
	}, nodes)

	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{":4002"}))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4001", Role: "", CPUCount: 8},
	}, nodes)
	cpuCount, err = sm.GetCPUCountOfNode(ctx)
	require.NoError(t, err)
	require.Equal(t, 8, cpuCount)

	require.NoError(t, sm.RecoverMeta(ctx, ":4002", "background"))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "background", CPUCount: 100},
	}, nodes)
	// should not reset role
	require.NoError(t, sm.RecoverMeta(ctx, ":4002", ""))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	require.Equal(t, []proto.ManagedNode{
		{ID: ":4001", Role: "", CPUCount: 8},
		{ID: ":4002", Role: "background", CPUCount: 100},
	}, nodes)

	storage.SetNodeResource(proto.NewNodeResource(100, 100, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4000", "background"))
	require.NoError(t, sm.InitMeta(ctx, ":4001", "background"))
	storage.SetNodeResource(proto.NewNodeResource(8, 8, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4002", ""))
	require.NoError(t, sm.InitMeta(ctx, ":4003", ""))
	cpuCount, err = sm.GetCPUCountOfNode(ctx)
	require.NoError(t, err)
	require.Equal(t, 100, cpuCount)
	cpuCount, err = sm.GetCPUCountOfNodeByRole(ctx, "")
	require.NoError(t, err)
	require.Equal(t, 8, cpuCount)
	cpuCount, err = sm.GetCPUCountOfNodeByRole(ctx, "background")
	require.NoError(t, err)
	require.Equal(t, 100, cpuCount)

	storage.SetNodeResource(proto.NewNodeResource(5, 5, 100))
	require.NoError(t, sm.InitMeta(ctx, ":4004", "background"))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	var limitedNode proto.ManagedNode
	for _, n := range nodes {
		if n.ID == ":4004" {
			limitedNode = n
			break
		}
	}
	require.Equal(t, proto.ManagedNode{ID: ":4004", Role: "background", CPUCount: 5}, limitedNode)

	storage.SetNodeResource(proto.NewNodeResource(1, 1, 100))
	require.NoError(t, sm.RecoverMeta(ctx, ":4004", ""))
	nodes, err = sm.GetAllNodes(ctx)
	require.NoError(t, err)
	for _, n := range nodes {
		if n.ID == ":4004" {
			limitedNode = n
			break
		}
	}
	require.Equal(t, proto.ManagedNode{ID: ":4004", Role: "background", CPUCount: 1}, limitedNode)
}

func TestSubtaskHistoryTable(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)

	const (
		taskID       = 1
		taskID2      = 2
		tidb1        = "tidb1"
		tidb2        = "tidb2"
		tidb3        = "tidb3"
		meta         = "test"
		finishedMeta = "finished"
	)

	subTask1 := testutil.CreateSubTask(t, sm, taskID, proto.StepInit, tidb1, []byte(meta), proto.TaskTypeExample, 11)
	require.NoError(t, sm.FinishSubtask(ctx, tidb1, subTask1, []byte(finishedMeta)))
	subTask2 := testutil.CreateSubTask(t, sm, taskID, proto.StepInit, tidb2, []byte(meta), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, tidb2, subTask2, proto.SubtaskStateCanceled, nil))
	subTask3 := testutil.CreateSubTask(t, sm, taskID, proto.StepInit, tidb3, []byte(meta), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, tidb3, subTask3, proto.SubtaskStateFailed, nil))

	subTasks, err := testutil.GetSubtasksByTaskID(ctx, sm, taskID)
	require.NoError(t, err)
	require.Len(t, subTasks, 3)
	historySubTasksCnt, err := testutil.GetSubtasksFromHistory(ctx, sm)
	require.NoError(t, err)
	require.Equal(t, 0, historySubTasksCnt)
	subTasks, err = sm.GetSubtasksWithHistory(ctx, taskID, proto.StepInit)
	require.NoError(t, err)
	require.Len(t, subTasks, 3)

	// test TransferSubTasks2History
	require.NoError(t, testutil.TransferSubTasks2History(ctx, sm, taskID))

	subTasks, err = testutil.GetSubtasksByTaskID(ctx, sm, taskID)
	require.NoError(t, err)
	require.Len(t, subTasks, 0)
	historySubTasksCnt, err = testutil.GetSubtasksFromHistory(ctx, sm)
	require.NoError(t, err)
	require.Equal(t, 3, historySubTasksCnt)
	subTasks, err = sm.GetSubtasksWithHistory(ctx, taskID, proto.StepInit)
	require.NoError(t, err)
	require.Len(t, subTasks, 3)

	// test GC history table.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/storage/subtaskHistoryKeepSeconds", func(interval *int) {
		*interval = 1
	})
	time.Sleep(2 * time.Second)

	subTask4 := testutil.CreateSubTask(t, sm, taskID2, proto.StepInit, tidb1, []byte(meta), proto.TaskTypeExample, 11)
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, tidb1, subTask4, proto.SubtaskStateFailed, nil))
	require.NoError(t, testutil.TransferSubTasks2History(ctx, sm, taskID2))

	require.NoError(t, sm.GCSubtasks(ctx))

	historySubTasksCnt, err = testutil.GetSubtasksFromHistory(ctx, sm)
	require.NoError(t, err)
	require.Equal(t, 1, historySubTasksCnt)
}

func TestTransferTasks2HistoryWithAdjacentLargeTaskIDs(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))

	// task_key is VARCHAR, so formatting task IDs as unquoted SQL integers makes TiDB
	// use a numeric comparison and cast task_key to DOUBLE. DOUBLE has 53 bits of
	// integer precision: 2^53 is exact, but 2^53+1 rounds to the same value. As a
	// result, task_key IN (9007199254740992) can also match the string
	// "9007199254740993", causing the adjacent task's subtask to be moved and deleted.
	// Quoting the IDs keeps the comparison in the string domain and avoids this collision.
	const firstExpectedTaskID int64 = 1 << 53
	tk.MustExec(fmt.Sprintf("alter table mysql.tidb_global_task auto_increment = %d", firstExpectedTaskID))
	firstTaskID, err := tm.CreateTask(ctx, "first-large-id", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, []byte("first-original"))
	require.NoError(t, err)
	require.Equal(t, firstExpectedTaskID, firstTaskID)
	secondTaskID, err := tm.CreateTask(ctx, "second-large-id", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, []byte("second-original"))
	require.NoError(t, err)
	require.Equal(t, firstTaskID+1, secondTaskID)

	firstSubtaskID := testutil.InsertSubtask(t, tm, firstTaskID, proto.StepOne, "tidb1", proto.EmptyMeta, proto.SubtaskStateRunning, proto.TaskTypeExample, 1)
	secondSubtaskID := testutil.InsertSubtask(t, tm, secondTaskID, proto.StepOne, "tidb1", proto.EmptyMeta, proto.SubtaskStateRunning, proto.TaskTypeExample, 1)
	firstTask, err := tm.GetTaskByID(ctx, firstTaskID)
	require.NoError(t, err)
	firstTask.Meta = []byte("first-redacted")
	require.NoError(t, tm.TransferTasks2History(ctx, []*proto.Task{firstTask}))

	tk.MustQuery("select id, meta from mysql.tidb_global_task_history order by id").
		Check(testkit.Rows(fmt.Sprintf("%d first-redacted", firstTaskID)))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_global_task where id = %d", firstTaskID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select meta from mysql.tidb_global_task where id = %d", secondTaskID)).
		Check(testkit.Rows("second-original"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_global_task_history where id = %d", secondTaskID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_background_subtask_history where id = %d", firstSubtaskID)).
		Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select task_key from mysql.tidb_background_subtask where id = %d", secondSubtaskID)).
		Check(testkit.Rows(fmt.Sprint(secondTaskID)))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_background_subtask_history where id = %d", secondSubtaskID)).
		Check(testkit.Rows("0"))
}

func TestGetTaskCleanupInfoByIDs(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))

	createTask := func(key string) int64 {
		taskID, err := tm.CreateTask(ctx, key, proto.ImportInto, "", 1, "", 0, proto.ExtraParams{}, nil)
		require.NoError(t, err)
		return taskID
	}

	activeTaskID := createTask("cleanup-info-active")
	succeedTaskID := createTask("cleanup-info-succeed")
	succeedTask, err := tm.GetTaskByID(ctx, succeedTaskID)
	require.NoError(t, err)
	require.NoError(t, tm.SwitchTaskStep(ctx, succeedTask, proto.TaskStateRunning, proto.StepOne, nil))
	require.NoError(t, tm.SucceedTask(ctx, succeedTask))

	failedTaskID := createTask("cleanup-info-failed")
	require.NoError(t, tm.FailTask(ctx, failedTaskID, proto.TaskStatePending, errors.New("cleanup info test")))

	historyTaskID := createTask("cleanup-info-history")
	require.NoError(t, tm.FailTask(ctx, historyTaskID, proto.TaskStatePending, errors.New("cleanup info history test")))
	historyTask, err := tm.GetTaskByID(ctx, historyTaskID)
	require.NoError(t, err)
	require.NoError(t, tm.TransferTasks2History(ctx, []*proto.Task{historyTask}))

	infos, err := tm.GetTaskCleanupInfoByIDs(ctx, []int64{
		activeTaskID, succeedTaskID, failedTaskID, historyTaskID,
	})
	require.NoError(t, err)
	require.Len(t, infos, 4)
	require.Equal(t, &storage.TaskCleanupInfo{
		ID: activeTaskID, Type: proto.ImportInto, State: proto.TaskStatePending,
	}, infos[activeTaskID])
	for taskID, state := range map[int64]proto.TaskState{
		succeedTaskID: proto.TaskStateSucceed,
		failedTaskID:  proto.TaskStateFailed,
		historyTaskID: proto.TaskStateFailed,
	} {
		info, ok := infos[taskID]
		require.True(t, ok)
		require.Equal(t, taskID, info.ID)
		require.Equal(t, proto.ImportInto, info.Type)
		require.Equal(t, state, info.State)
		require.NotNil(t, info.EndTime)
	}

	tk.MustExec("set time_zone = '+00:00'")
	timeZoneTaskID := createTask("cleanup-info-time-zone")
	tk.MustExec(fmt.Sprintf("update mysql.tidb_global_task set state = '%s', end_time = '2026-08-12 12:34:56' where id = %d",
		proto.TaskStateSucceed, timeZoneTaskID))
	zeroEndTimeTaskID := createTask("cleanup-info-zero-end-time")
	tk.MustExec("set sql_mode = ''")
	tk.MustExec(fmt.Sprintf("update mysql.tidb_global_task set state = '%s', end_time = '0000-00-00 00:00:00' where id = %d",
		proto.TaskStateSucceed, zeroEndTimeTaskID))

	zonedPool := pools.NewResourcePool(func() (pools.Resource, error) {
		zonedTK := testkit.NewTestKit(t, store)
		zonedTK.MustExec("set time_zone = '-08:00'")
		return zonedTK.Session(), nil
	}, 1, 1, time.Second)
	t.Cleanup(zonedPool.Close)
	zonedTaskManager := storage.NewTaskManager(zonedPool)
	zonedInfos, err := zonedTaskManager.GetTaskCleanupInfoByIDs(ctx, []int64{timeZoneTaskID, zeroEndTimeTaskID})
	require.NoError(t, err)
	require.NotNil(t, zonedInfos[timeZoneTaskID].EndTime)
	require.Equal(t, time.Date(2026, time.August, 12, 12, 34, 56, 0, time.UTC),
		zonedInfos[timeZoneTaskID].EndTime.UTC())
	require.Nil(t, zonedInfos[zeroEndTimeTaskID].EndTime)

	var nilTaskManager *storage.TaskManager
	emptyInfos, err := nilTaskManager.GetTaskCleanupInfoByIDs(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, emptyInfos)
}

func TestCleanupTasksAreBatchLimited(t *testing.T) {
	t.Cleanup(proto.SetTaskCleanupBatchSizeForTest(2))
	_, gm, ctx := testutil.InitTableTest(t)
	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))

	taskIDs := make([]int64, 0, 5)
	for i := range 5 {
		taskID, err := gm.CreateTask(ctx, fmt.Sprintf("cleanup-batch-%d", i), proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, nil)
		require.NoError(t, err)
		taskIDs = append(taskIDs, taskID)
	}

	tasks := make([]*proto.Task, 0, len(taskIDs))
	for _, taskID := range taskIDs {
		task, err := gm.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		tasks = append(tasks, task)
	}
	for i, task := range tasks {
		switch i % 3 {
		case 0:
			require.NoError(t, gm.FailTask(ctx, task.ID, proto.TaskStatePending, errors.New("cleanup test")))
		case 1:
			require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
			require.NoError(t, gm.SucceedTask(ctx, task))
		case 2:
			require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
			require.NoError(t, gm.RevertTask(ctx, task.ID, proto.TaskStateRunning, nil))
			require.NoError(t, gm.RevertedTask(ctx, task.ID))
		}
	}
	pendingTaskID, err := gm.CreateTask(ctx, "not-ready-for-cleanup", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, nil)
	require.NoError(t, err)

	cleanupTasks, err := gm.GetCleanupTasks(ctx)
	require.NoError(t, err)
	require.Len(t, cleanupTasks, 2)
	cleanedStates := make([]proto.TaskState, 0, len(tasks))
	for len(cleanupTasks) > 0 {
		for _, task := range cleanupTasks {
			cleanedStates = append(cleanedStates, task.State)
		}
		require.NoError(t, gm.TransferTasks2History(ctx, cleanupTasks))
		cleanupTasks, err = gm.GetCleanupTasks(ctx)
		require.NoError(t, err)
	}
	require.ElementsMatch(t, []proto.TaskState{
		proto.TaskStateFailed, proto.TaskStateSucceed, proto.TaskStateReverted,
		proto.TaskStateFailed, proto.TaskStateSucceed,
	}, cleanedStates)
	pendingTask, err := gm.GetTaskByID(ctx, pendingTaskID)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePending, pendingTask.State)
}

func TestTaskHistoryTable(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)

	require.NoError(t, gm.InitMeta(ctx, ":4000", ""))
	firstTaskID, err := gm.CreateTask(ctx, "1", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, []byte("original"))
	require.NoError(t, err)
	taskID, err := gm.CreateTask(ctx, "2", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, []byte("original"))
	require.NoError(t, err)

	tasks := make([]*proto.Task, 0, 2)
	for _, id := range []int64{firstTaskID, taskID} {
		task, err := gm.GetTaskByID(ctx, id)
		require.NoError(t, err)
		tasks = append(tasks, task)
	}
	taskBases, err := gm.GetTaskBasesInStates(ctx, proto.TaskStatePending)
	require.NoError(t, err)
	require.EqualValues(t, []*proto.TaskBase{&tasks[0].TaskBase, &tasks[1].TaskBase}, taskBases)
	testutil.InsertSubtask(t, gm, tasks[0].ID, proto.StepOne, "tidb1", proto.EmptyMeta, proto.SubtaskStateRunning, proto.TaskTypeExample, 1)
	testutil.InsertSubtask(t, gm, tasks[1].ID, proto.StepOne, "tidb1", proto.EmptyMeta, proto.SubtaskStateRunning, proto.TaskTypeExample, 1)
	for i, task := range tasks {
		task.Meta = []byte(fmt.Sprintf("redacted-%d", i))
	}
	oldTasks := tasks
	untouchedTaskID, err := gm.CreateTask(ctx, "3", proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, []byte("untouched"))
	require.NoError(t, err)
	testutil.InsertSubtask(t, gm, untouchedTaskID, proto.StepOne, "tidb1", proto.EmptyMeta, proto.SubtaskStateRunning, proto.TaskTypeExample, 1)
	require.NoError(t, gm.TransferTasks2History(ctx, tasks))

	untouchedTask, err := gm.GetTaskByID(ctx, untouchedTaskID)
	require.NoError(t, err)
	require.Equal(t, proto.TaskStatePending, untouchedTask.State)
	num, err := testutil.GetTasksFromHistory(ctx, gm)
	require.NoError(t, err)
	require.Equal(t, 2, num)
	for i, oldTask := range oldTasks {
		num, err = testutil.GetSubtasksFromHistoryByTaskID(ctx, gm, oldTask.ID)
		require.NoError(t, err)
		require.Equal(t, 1, num)

		historyTask, err := gm.GetTaskByIDWithHistory(ctx, oldTask.ID)
		require.NoError(t, err)
		require.Equal(t, []byte(fmt.Sprintf("redacted-%d", i)), historyTask.Meta)

		activeSubtasks, err := testutil.GetSubtasksByTaskID(ctx, gm, oldTask.ID)
		require.NoError(t, err)
		require.Empty(t, activeSubtasks)
	}

	require.Equal(t, []byte("untouched"), untouchedTask.Meta)
	untouchedSubtasks, err := testutil.GetSubtasksByTaskID(ctx, gm, untouchedTaskID)
	require.NoError(t, err)
	require.Len(t, untouchedSubtasks, 1)
	untouchedHistorySubtaskCnt, err := testutil.GetSubtasksFromHistoryByTaskID(ctx, gm, untouchedTaskID)
	require.NoError(t, err)
	require.Zero(t, untouchedHistorySubtaskCnt)

	task, err := gm.GetTaskByIDWithHistory(ctx, taskID)
	require.NoError(t, err)
	require.NotNil(t, task)

	task, err = gm.GetTaskByKeyWithHistory(ctx, "1")
	require.NoError(t, err)
	require.NotNil(t, task)

	// task with fail transfer
	untouchedTask.Error = errors.New("mock err")
	require.NoError(t, gm.TransferTasks2History(ctx, []*proto.Task{untouchedTask}))
	num, err = testutil.GetTasksFromHistory(ctx, gm)
	require.NoError(t, err)
	require.Equal(t, 3, num)

	t.Run("list history tasks with pagination and keyspace", func(t *testing.T) {
		for _, sql := range []string{
			"delete from mysql.tidb_background_subtask",
			"delete from mysql.tidb_background_subtask_history",
			"delete from mysql.tidb_global_task",
			"delete from mysql.tidb_global_task_history",
		} {
			_, err = gm.ExecuteSQLWithNewSession(ctx, sql)
			require.NoError(t, err)
		}

		taskSpecs := []struct {
			key      string
			keyspace string
			taskErr  error
		}{
			{key: "history-task-1", keyspace: "ks1"},
			{key: "history-task-2", keyspace: "ks2"},
			{key: "history-task-3", keyspace: "ks1"},
			{key: "history-task-4", keyspace: "ks3"},
			{key: "history-task-5", keyspace: "ks1", taskErr: errors.New("history task failed")},
		}
		allIDs := make([]int64, 0, len(taskSpecs))
		tasksToTransfer := make([]*proto.Task, 0, len(taskSpecs))
		for _, spec := range taskSpecs {
			id, err2 := gm.CreateTask(ctx, spec.key, proto.ImportInto, spec.keyspace, 8, "", 0, proto.ExtraParams{}, []byte("meta"))
			require.NoError(t, err2)
			task, err2 := gm.GetTaskByID(ctx, id)
			require.NoError(t, err2)
			require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
			if spec.taskErr != nil {
				require.NoError(t, gm.FailTask(ctx, id, proto.TaskStateRunning, spec.taskErr))
			} else {
				require.NoError(t, gm.SucceedTask(ctx, task))
			}
			task, err2 = gm.GetTaskByID(ctx, id)
			require.NoError(t, err2)
			allIDs = append(allIDs, id)
			tasksToTransfer = append(tasksToTransfer, task)
		}
		require.NoError(t, gm.TransferTasks2History(ctx, tasksToTransfer))

		slices.Reverse(allIDs)
		firstPage, err2 := gm.ListHistoryTasks(ctx, 2, 0, "")
		require.NoError(t, err2)
		require.Len(t, firstPage.Items, 2)
		require.EqualValues(t, 5, firstPage.ApproxTotalCount)
		require.True(t, firstPage.HasMore)
		require.Equal(t, allIDs[0], firstPage.Items[0].ID)
		require.Equal(t, allIDs[1], firstPage.Items[1].ID)
		require.Equal(t, allIDs[1], firstPage.NextPageToken)
		require.Equal(t, "history-task-5", firstPage.Items[0].Key)
		require.Equal(t, "ks1", firstPage.Items[0].Keyspace)
		require.Equal(t, proto.TaskStateFailed, firstPage.Items[0].State)
		require.Empty(t, firstPage.Items[0].ErrorCode)
		require.Equal(t, "failed", firstPage.Items[0].ErrorCategory)
		require.Empty(t, firstPage.Items[1].ErrorCode)
		require.Empty(t, firstPage.Items[1].ErrorCategory)
		require.NotZero(t, firstPage.Items[0].CreateTime)
		require.NotZero(t, firstPage.Items[0].StartTime)
		require.NotZero(t, firstPage.Items[0].StateUpdateTime)
		require.NotZero(t, firstPage.Items[0].EndTime)

		secondPage, err2 := gm.ListHistoryTasks(ctx, 2, firstPage.Items[1].ID, "")
		require.NoError(t, err2)
		require.Len(t, secondPage.Items, 2)
		require.EqualValues(t, 5, secondPage.ApproxTotalCount)
		require.True(t, secondPage.HasMore)
		require.Equal(t, allIDs[2], secondPage.Items[0].ID)
		require.Equal(t, allIDs[3], secondPage.Items[1].ID)
		require.Equal(t, allIDs[3], secondPage.NextPageToken)

		lastPage, err2 := gm.ListHistoryTasks(ctx, 2, secondPage.Items[1].ID, "")
		require.NoError(t, err2)
		require.Len(t, lastPage.Items, 1)
		require.EqualValues(t, 5, lastPage.ApproxTotalCount)
		require.False(t, lastPage.HasMore)
		require.Equal(t, allIDs[4], lastPage.Items[0].ID)
		require.Zero(t, lastPage.NextPageToken)

		filteredPage, err2 := gm.ListHistoryTasks(ctx, 1, 0, "ks1")
		require.NoError(t, err2)
		require.Len(t, filteredPage.Items, 1)
		require.EqualValues(t, 3, filteredPage.ApproxTotalCount)
		require.True(t, filteredPage.HasMore)
		require.Equal(t, "ks1", filteredPage.Items[0].Keyspace)
		require.Greater(t, filteredPage.NextPageToken, int64(0))

		filteredPageWithToken, err2 := gm.ListHistoryTasks(ctx, 1, filteredPage.Items[0].ID, "ks1")
		require.NoError(t, err2)
		require.Len(t, filteredPageWithToken.Items, 1)
		require.EqualValues(t, 3, filteredPageWithToken.ApproxTotalCount)
		require.True(t, filteredPageWithToken.HasMore)
		require.Equal(t, "ks1", filteredPageWithToken.Items[0].Keyspace)

		_, err2 = gm.ListHistoryTasks(ctx, 0, 0, "")
		require.ErrorContains(t, err2, "page size should be within")
		_, err2 = gm.ListHistoryTasks(ctx, 201, 0, "")
		require.ErrorContains(t, err2, "page size should be within")
	})

	t.Run("classify history task errors without messages", func(t *testing.T) {
		for _, sql := range []string{
			"delete from mysql.tidb_global_task",
			"delete from mysql.tidb_global_task_history",
		} {
			_, err = gm.ExecuteSQLWithNewSession(ctx, sql)
			require.NoError(t, err)
		}

		taskSpecs := []struct {
			key      string
			taskErr  error
			reverted bool
		}{
			{
				key: "named-failure",
				taskErr: errors.Annotate(
					errors.Normalize("sensitive named failure", errors.RFCCodeText("DXF:History:Named")).
						Wrap(errors.New("sensitive inner failure")),
					"sensitive annotated context",
				),
			},
			{
				key:     "two-part-code",
				taskErr: errors.Normalize("sensitive two-part failure", errors.RFCCodeText("kv:1062")),
			},
			{key: "code-less-normalized", taskErr: errors.Normalize("sensitive code-less failure")},
			{key: "plain-failure", taskErr: fmt.Errorf("sensitive plain failure")},
			{
				key:     "legacy-kv-code",
				taskErr: errors.Normalize("sensitive legacy kv failure", errors.MySQLErrorCode(1062)),
			},
			{
				key:     "numeric-code-only",
				taskErr: errors.Normalize("sensitive numeric-only failure", errors.MySQLErrorCode(1062)),
			},
			{key: "cancelled", taskErr: fmt.Errorf("cancelled by user"), reverted: true},
			{
				key:      "data-error",
				taskErr:  fmt.Errorf("[Lightning:Restore:ErrEncodeKV]Value conversion failed for column 'a'"),
				reverted: true,
			},
			{key: "ordinary-revert", taskErr: fmt.Errorf("sensitive ordinary failure"), reverted: true},
		}
		tasksToTransfer := make([]*proto.Task, 0, len(taskSpecs))
		for _, spec := range taskSpecs {
			id, err2 := gm.CreateTask(ctx, spec.key, proto.ImportInto, "ks1", 8, "", 0, proto.ExtraParams{}, nil)
			require.NoError(t, err2)
			task, err2 := gm.GetTaskByID(ctx, id)
			require.NoError(t, err2)
			require.NoError(t, gm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil))
			if spec.reverted {
				require.NoError(t, gm.RevertTask(ctx, id, proto.TaskStateRunning, spec.taskErr))
				require.NoError(t, gm.RevertedTask(ctx, id))
			} else {
				require.NoError(t, gm.FailTask(ctx, id, proto.TaskStateRunning, spec.taskErr))
			}
			task, err2 = gm.GetTaskByID(ctx, id)
			require.NoError(t, err2)
			tasksToTransfer = append(tasksToTransfer, task)
		}
		require.NoError(t, gm.TransferTasks2History(ctx, tasksToTransfer))
		legacyErrors := map[string][]byte{
			"legacy-kv-code":    []byte(`{"class":8,"code":1062,"message":"sensitive legacy kv failure","rfccode":""}`),
			"numeric-code-only": []byte(`{"class":0,"code":1062,"message":"sensitive legacy numeric failure","rfccode":""}`),
		}
		for key, errorData := range legacyErrors {
			_, err2 := gm.ExecuteSQLWithNewSession(ctx, `
				update mysql.tidb_global_task_history
				set error = %?
				where task_key = %?`,
				errorData,
				key,
			)
			require.NoError(t, err2)
		}

		page, err2 := gm.ListHistoryTasks(ctx, len(taskSpecs), 0, "")
		require.NoError(t, err2)
		require.Len(t, page.Items, len(taskSpecs))
		itemsByKey := make(map[string]*storage.HistoryTaskSummary, len(page.Items))
		for _, item := range page.Items {
			itemsByKey[item.Key] = item
		}
		require.Equal(t, "DXF:History:Named", itemsByKey["named-failure"].ErrorCode)
		require.Equal(t, "failed", itemsByKey["named-failure"].ErrorCategory)
		require.Equal(t, "kv:1062", itemsByKey["two-part-code"].ErrorCode)
		require.Equal(t, "failed", itemsByKey["two-part-code"].ErrorCategory)
		require.Empty(t, itemsByKey["code-less-normalized"].ErrorCode)
		require.Empty(t, itemsByKey["plain-failure"].ErrorCode)
		require.Equal(t, "failed", itemsByKey["plain-failure"].ErrorCategory)
		require.Equal(t, "kv:1062", itemsByKey["legacy-kv-code"].ErrorCode)
		require.Equal(t, "failed", itemsByKey["legacy-kv-code"].ErrorCategory)
		require.Equal(t, "1062", itemsByKey["numeric-code-only"].ErrorCode)
		require.Equal(t, "failed", itemsByKey["numeric-code-only"].ErrorCategory)
		require.Equal(t, "cancelled", itemsByKey["cancelled"].ErrorCategory)
		require.Equal(t, "data-error", itemsByKey["data-error"].ErrorCategory)
		require.Equal(t, "failed", itemsByKey["ordinary-revert"].ErrorCategory)
	})
}

func TestPauseAndResume(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)

	testutil.CreateSubTask(t, sm, 1, proto.StepInit, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	testutil.CreateSubTask(t, sm, 1, proto.StepInit, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	testutil.CreateSubTask(t, sm, 1, proto.StepInit, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	// 1.1 pause all subtasks.
	require.NoError(t, sm.PauseSubtasks(ctx, "tidb1", 1))
	cntByStates, err := sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepInit)
	require.NoError(t, err)
	require.Equal(t, int64(3), cntByStates[proto.SubtaskStatePaused])
	// 1.2 resume all subtasks.
	require.NoError(t, sm.ResumeSubtasks(ctx, 1))
	cntByStates, err = sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepInit)
	require.NoError(t, err)
	require.Equal(t, int64(3), cntByStates[proto.SubtaskStatePending])

	// 2.1 pause 2 subtasks.
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, "tidb1", 1, proto.SubtaskStateSucceed, nil))
	require.NoError(t, sm.PauseSubtasks(ctx, "tidb1", 1))
	cntByStates, err = sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepInit)
	require.NoError(t, err)
	require.Equal(t, int64(2), cntByStates[proto.SubtaskStatePaused])
	// 2.2 resume 2 subtasks.
	require.NoError(t, sm.ResumeSubtasks(ctx, 1))
	cntByStates, err = sm.GetSubtaskCntGroupByStates(ctx, 1, proto.StepInit)
	require.NoError(t, err)
	require.Equal(t, int64(2), cntByStates[proto.SubtaskStatePending])
}

func TestCancelAndExecIdChanged(t *testing.T) {
	sm, ctx, cancel := testutil.InitTableTestWithCancel(t)

	testutil.CreateSubTask(t, sm, 1, proto.StepInit, "tidb1", []byte("test"), proto.TaskTypeExample, 11)
	subtask, err := sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepInit, proto.SubtaskStatePending)
	require.NoError(t, err)
	// 1. cancel the ctx, then update subtask state.
	cancel()
	require.ErrorIs(t, sm.UpdateSubtaskStateAndError(ctx, "tidb1", subtask.ID, proto.SubtaskStateFailed, nil), context.Canceled)
	ctx = context.Background()
	ctx = util.WithInternalSourceType(ctx, "table_test")
	subtask, err = sm.GetFirstSubtaskInStates(ctx, "tidb1", 1, proto.StepInit, proto.SubtaskStatePending)
	// task state not changed
	require.NoError(t, err)
	require.Equal(t, proto.SubtaskStatePending, subtask.State)

	// 2. change the exec_id
	// exec_id changed
	require.NoError(t, testutil.UpdateSubtaskExecID(ctx, sm, "tidb2", subtask.ID))
	// exec_id in memory unchanged, call UpdateSubtaskStateAndError.
	require.NoError(t, sm.UpdateSubtaskStateAndError(ctx, subtask.ExecID, subtask.ID, proto.SubtaskStateFailed, nil))
	subtask, err = sm.GetFirstSubtaskInStates(ctx, "tidb2", 1, proto.StepInit, proto.SubtaskStatePending)
	require.NoError(t, err)
	// state unchanged
	require.NotNil(t, subtask)
}

func TestTaskNotFound(t *testing.T) {
	_, gm, ctx := testutil.InitTableTest(t)
	task, err := gm.GetTaskByID(ctx, 1)
	require.ErrorIs(t, err, storage.ErrTaskNotFound)
	require.Nil(t, task)
	task, err = gm.GetTaskByIDWithHistory(ctx, 1)
	require.ErrorIs(t, err, storage.ErrTaskNotFound)
	require.Nil(t, task)
	task, err = gm.GetTaskByKey(ctx, "key")
	require.ErrorIs(t, err, storage.ErrTaskNotFound)
	require.Nil(t, task)
	task, err = gm.GetTaskByKeyWithHistory(ctx, "key")
	require.ErrorIs(t, err, storage.ErrTaskNotFound)
	require.Nil(t, task)
}

func TestInitMeta(t *testing.T) {
	store, sm, ctx := testutil.InitTableTest(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, sm.InitMeta(ctx, "tidb1", ""))
	tk.MustQuery(`select role from mysql.dist_framework_meta where host="tidb1"`).Check(testkit.Rows(""))
	require.NoError(t, sm.InitMeta(ctx, "tidb1", "background"))
	tk.MustQuery(`select role from mysql.dist_framework_meta where host="tidb1"`).Check(testkit.Rows("background"))
	t.Cleanup(func() {
		tk.MustExec(`set global tidb_service_scope=""`)
	})
	tk.MustExec(`set global tidb_service_scope=""`)
	tk.MustQuery("select @@global.tidb_service_scope").Check(testkit.Rows(""))

	// 1. delete then start.
	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{"tidb1"}))
	require.NoError(t, sm.InitMeta(ctx, "tidb1", ""))
	tk.MustQuery(`select role from mysql.dist_framework_meta where host="tidb1"`).Check(testkit.Rows(""))

	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{"tidb1"}))
	require.NoError(t, sm.InitMeta(ctx, "tidb1", "background"))
	tk.MustQuery(`select role from mysql.dist_framework_meta where host="tidb1"`).Check(testkit.Rows("background"))

	// 2. delete then set.
	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{"tidb1"}))
	tk.MustExec(`set global tidb_service_scope=""`)
	tk.MustQuery("select @@global.tidb_service_scope").Check(testkit.Rows(""))

	require.NoError(t, sm.DeleteDeadNodes(ctx, []string{"tidb1"}))
	tk.MustExec(`set global tidb_service_scope="background"`)
	tk.MustQuery("select @@global.tidb_service_scope").Check(testkit.Rows("background"))
}

func TestSubtaskType(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	cases := []proto.TaskType{
		proto.TaskTypeExample,
		proto.ImportInto,
		proto.Backfill,
		"",
	}
	for i, c := range cases {
		testutil.InsertSubtask(t, sm, int64(i+1), proto.StepOne, "tidb-1", []byte(""), proto.SubtaskStateRunning, c, 12)
		subtask, err := sm.GetFirstSubtaskInStates(ctx, "tidb-1", int64(i+1), proto.StepOne, proto.SubtaskStateRunning)
		require.NoError(t, err)
		require.Equal(t, c, subtask.Type)
	}
}

func TestRunningSubtasksBack2Pending(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	subtasks := []*proto.Subtask{
		{SubtaskBase: proto.SubtaskBase{TaskID: 1, ExecID: "tidb-1", State: proto.SubtaskStatePending}},
		{SubtaskBase: proto.SubtaskBase{TaskID: 1, ExecID: "tidb-1", State: proto.SubtaskStateRunning}},
		{SubtaskBase: proto.SubtaskBase{TaskID: 1, ExecID: "tidb-2", State: proto.SubtaskStatePending}},
		{SubtaskBase: proto.SubtaskBase{TaskID: 2, ExecID: "tidb-1", State: proto.SubtaskStatePending}},
	}
	for _, st := range subtasks {
		testutil.InsertSubtask(t, sm, st.TaskID, proto.StepOne, st.ExecID, []byte(""), st.State, proto.TaskTypeExample, 12)
	}

	getAllSubtasks := func() []*proto.Subtask {
		res := make([]*proto.Subtask, 0, 3)
		require.NoError(t, sm.WithNewSession(func(se sessionctx.Context) error {
			rs, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `
				select cast(task_key as signed), exec_id, state, state_update_time
				from mysql.tidb_background_subtask
				order by task_key, exec_id, state`)
			require.NoError(t, err)
			for _, r := range rs {
				var updateTime time.Time
				if !r.IsNull(3) {
					updateTime = time.Unix(r.GetInt64(3), 0)
				}
				res = append(res, &proto.Subtask{
					SubtaskBase: proto.SubtaskBase{
						TaskID: r.GetInt64(0),
						ExecID: r.GetString(1),
						State:  proto.SubtaskState(r.GetString(2)),
					},
					UpdateTime: updateTime,
				})
			}
			return nil
		}))
		return res
	}

	require.Equal(t, subtasks, getAllSubtasks())
	require.NoError(t, sm.RunningSubtasksBack2Pending(ctx, nil))
	require.Equal(t, subtasks, getAllSubtasks())

	activeSubtasks, err := sm.GetActiveSubtasks(ctx, 1)
	require.NoError(t, err)
	require.Len(t, activeSubtasks, 3)
	startTime := time.Unix(time.Now().Unix(), 0)
	// this list contains running and pending subtasks, just for test.
	require.NoError(t, sm.RunningSubtasksBack2Pending(ctx, activeSubtasks))
	allSubtasks := getAllSubtasks()
	require.GreaterOrEqual(t, allSubtasks[1].UpdateTime, startTime)
	allSubtasks[1].UpdateTime = time.Time{}
	subtasks[1].State = proto.SubtaskStatePending
	require.Equal(t, subtasks, allSubtasks)
}

func TestSubtasksState(t *testing.T) {
	_, sm, ctx := testutil.InitTableTest(t)
	ts := time.Now()
	time.Sleep(1 * time.Second)
	// 1. test FailSubtask do update start/update time
	testutil.CreateSubTask(t, sm, 3, proto.StepInit, "for_test", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.FailSubtask(ctx, "for_test", 3, errors.New("fail")))
	subtask, err := sm.GetFirstSubtaskInStates(ctx, "for_test", 3, proto.StepInit, proto.SubtaskStateFailed)
	require.NoError(t, err)
	require.Equal(t, proto.SubtaskStateFailed, subtask.State)
	require.Greater(t, subtask.StartTime, ts)
	require.Greater(t, subtask.UpdateTime, ts)

	endTime, err := testutil.GetSubtaskEndTime(ctx, sm, subtask.ID)
	require.NoError(t, err)
	require.Greater(t, endTime, ts)

	// 2. test FinishSubtask do update update time
	testutil.CreateSubTask(t, sm, 4, proto.StepInit, "for_test1", []byte("test"), proto.TaskTypeExample, 11)
	subtask, err = sm.GetFirstSubtaskInStates(ctx, "for_test1", 4, proto.StepInit, proto.SubtaskStatePending)
	require.NoError(t, err)
	err = sm.StartSubtask(ctx, subtask.ID, "for_test1")
	require.NoError(t, err)

	subtask, err = sm.GetFirstSubtaskInStates(ctx, "for_test1", 4, proto.StepInit, proto.SubtaskStateRunning)
	require.NoError(t, err)
	require.Greater(t, subtask.StartTime, ts)
	require.Greater(t, subtask.UpdateTime, ts)
	ts = time.Now()
	time.Sleep(time.Second)
	require.NoError(t, sm.FinishSubtask(ctx, "for_test1", subtask.ID, []byte{}))
	subtask2, err := sm.GetFirstSubtaskInStates(ctx, "for_test1", 4, proto.StepInit, proto.SubtaskStateSucceed)
	require.NoError(t, err)
	require.Equal(t, subtask2.StartTime, subtask.StartTime)
	require.Greater(t, subtask2.UpdateTime, subtask.UpdateTime)
	endTime, err = testutil.GetSubtaskEndTime(ctx, sm, subtask.ID)
	require.NoError(t, err)
	require.Greater(t, endTime, ts)

	// 3. test CancelSubtask
	testutil.CreateSubTask(t, sm, 3, proto.StepInit, "for_test", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.CancelSubtask(ctx, "for_test", 3))
	subtask, err = sm.GetFirstSubtaskInStates(ctx, "for_test", 3, proto.StepInit, proto.SubtaskStateCanceled)
	require.NoError(t, err)
	require.Equal(t, proto.SubtaskStateCanceled, subtask.State)
	require.Greater(t, subtask.StartTime, ts)
	require.Greater(t, subtask.UpdateTime, ts)

	endTime, err = testutil.GetSubtaskEndTime(ctx, sm, subtask.ID)
	require.NoError(t, err)
	require.Greater(t, endTime, ts)

	// 4. CancelSubtask should cancel all pending/running subtasks for one exec/task.
	subtaskID1 := testutil.CreateSubTask(t, sm, 5, proto.StepInit, "for_test_multi", []byte("test"), proto.TaskTypeExample, 11)
	testutil.CreateSubTask(t, sm, 5, proto.StepInit, "for_test_multi", []byte("test"), proto.TaskTypeExample, 11)
	require.NoError(t, sm.StartSubtask(ctx, subtaskID1, "for_test_multi"))
	require.NoError(t, sm.CancelSubtask(ctx, "for_test_multi", 5))
	cntByStates, err := sm.GetSubtaskCntGroupByStates(ctx, 5, proto.StepInit)
	require.NoError(t, err)
	require.Equal(t, int64(2), cntByStates[proto.SubtaskStateCanceled])
	require.Equal(t, int64(0), cntByStates[proto.SubtaskStatePending])
	require.Equal(t, int64(0), cntByStates[proto.SubtaskStateRunning])
}

func checkBasicTaskEq(t *testing.T, expectedTask, task *proto.TaskBase) {
	require.Equal(t, expectedTask.ID, task.ID)
	require.Equal(t, expectedTask.Key, task.Key)
	require.Equal(t, expectedTask.Type, task.Type)
	require.Equal(t, expectedTask.State, task.State)
	require.Equal(t, expectedTask.Step, task.Step)
	require.Equal(t, expectedTask.Priority, task.Priority)
	require.Equal(t, expectedTask.RequiredSlots, task.RequiredSlots)
	require.Equal(t, expectedTask.CreateTime, task.CreateTime)
}

func TestGetActiveTaskExecInfo(t *testing.T) {
	_, tm, ctx := testutil.InitTableTest(t)

	require.NoError(t, tm.InitMeta(ctx, ":4000", ""))
	taskStates := []proto.TaskState{proto.TaskStateRunning, proto.TaskStateReverting, proto.TaskStateReverting, proto.TaskStatePausing}
	tasks := make([]*proto.Task, 0, len(taskStates))
	for i, expectedState := range taskStates {
		taskID, err := tm.CreateTask(ctx, fmt.Sprintf("key-%d", i), proto.TaskTypeExample, "", 8, "", 0, proto.ExtraParams{}, []byte(""))
		require.NoError(t, err)
		task, err := tm.GetTaskByID(ctx, taskID)
		require.NoError(t, err)
		tasks = append(tasks, task)
		require.NoError(t, tm.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepTwo, nil))
		task.State = expectedState
		task.Step = proto.StepTwo
		switch expectedState {
		case proto.TaskStateReverting:
			require.NoError(t, tm.RevertTask(ctx, task.ID, proto.TaskStateRunning, nil))
		case proto.TaskStatePausing:
			_, err = tm.PauseTask(ctx, task.Key)
			require.NoError(t, err)
		}
	}
	// mock a pending subtask of step 1, this should not happen, just for test
	testutil.InsertSubtask(t, tm, tasks[0].ID, proto.StepOne, ":4000", []byte("test"), proto.SubtaskStatePending, proto.TaskTypeExample, 4)
	testutil.InsertSubtask(t, tm, tasks[0].ID, proto.StepTwo, ":4000", []byte("test"), proto.SubtaskStatePending, proto.TaskTypeExample, 4)
	testutil.InsertSubtask(t, tm, tasks[0].ID, proto.StepTwo, ":4000", []byte("test"), proto.SubtaskStateRunning, proto.TaskTypeExample, 4)
	testutil.InsertSubtask(t, tm, tasks[0].ID, proto.StepTwo, ":4001", []byte("test"), proto.SubtaskStateSucceed, proto.TaskTypeExample, 4)
	testutil.InsertSubtask(t, tm, tasks[0].ID, proto.StepTwo, ":4001", []byte("test"), proto.SubtaskStatePending, proto.TaskTypeExample, 4)
	// task 1 has no subtask
	testutil.InsertSubtask(t, tm, tasks[2].ID, proto.StepTwo, ":4001", []byte("test"), proto.SubtaskStatePending, proto.TaskTypeExample, 6)
	testutil.InsertSubtask(t, tm, tasks[3].ID, proto.StepTwo, ":4001", []byte("test"), proto.SubtaskStateRunning, proto.TaskTypeExample, 8)

	subtasks, err2 := tm.GetActiveSubtasks(ctx, 1)
	require.NoError(t, err2)
	_ = subtasks
	// :4000
	taskExecInfos, err := tm.GetTaskExecInfoByExecID(ctx, ":4000")
	require.NoError(t, err)
	require.Len(t, taskExecInfos, 1)
	checkBasicTaskEq(t, &tasks[0].TaskBase, taskExecInfos[0].TaskBase)
	require.Equal(t, 4, taskExecInfos[0].SubtaskConcurrency)
	// :4001
	taskExecInfos, err = tm.GetTaskExecInfoByExecID(ctx, ":4001")
	require.NoError(t, err)
	require.Len(t, taskExecInfos, 3)
	checkBasicTaskEq(t, &tasks[0].TaskBase, taskExecInfos[0].TaskBase)
	require.Equal(t, 4, taskExecInfos[0].SubtaskConcurrency)
	checkBasicTaskEq(t, &tasks[2].TaskBase, taskExecInfos[1].TaskBase)
	require.Equal(t, 6, taskExecInfos[1].SubtaskConcurrency)
	checkBasicTaskEq(t, &tasks[3].TaskBase, taskExecInfos[2].TaskBase)
	require.Equal(t, 8, taskExecInfos[2].SubtaskConcurrency)
	// :4002, no such subtasks
	taskExecInfos, err = tm.GetTaskExecInfoByExecID(ctx, ":4002")
	require.NoError(t, err)
	require.Empty(t, taskExecInfos)
}

func TestTaskManagerEntrySize(t *testing.T) {
	store, tm, ctx := testutil.InitTableTest(t)
	getMeta := func(l int) []byte {
		meta := make([]byte, l)
		for i := range l {
			meta[i] = 'a'
		}
		return meta
	}
	insertSubtask := func(meta []byte) error {
		return tm.WithNewSession(func(se sessionctx.Context) error {
			_, err := sqlexec.ExecSQL(ctx, se.GetSQLExecutor(), `
			insert into mysql.tidb_background_subtask(`+storage.InsertSubtaskColumns+`) values`+
				`(%?, %?, %?, %?, %?, %?, %?, NULL, CURRENT_TIMESTAMP(), '{}', '{}')`,
				1, "1", "execID", meta, proto.SubtaskStatePending, proto.Type2Int(proto.TaskTypeExample), 1)
			return err
		})
	}
	meta6m := getMeta(6 << 20)
	require.ErrorContains(t, insertSubtask(meta6m), "entry too large")
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(fmt.Sprintf("set global tidb_txn_entry_size_limit = %d", 7<<20))
	require.NoError(t, insertSubtask(meta6m))
	// TiKV also have a limit raftstore.raft-entry-max-size which is 8M by default,
	// we won't test that param here
}

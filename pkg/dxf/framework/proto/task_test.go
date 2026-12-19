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

package proto

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTaskStep(t *testing.T) {
	// make sure we don't change the value of StepInit accidentally
	require.Equal(t, int64(-1), int64(StepInit))
	require.Equal(t, int64(-2), int64(StepDone))
	// make sure we don't change prepare mode constants accidentally.
	require.Equal(t, 0, int(PrepareModeDisabled))
	require.Equal(t, 1, int(PrepareModeRequired))
	require.Equal(t, "disabled", PrepareModeDisabled.String())
	require.Equal(t, "required", PrepareModeRequired.String())
	require.Equal(t, "unknown(123)", PrepareMode(123).String())

	// default prepare mode should be omitted for backward-compatible json payload.
	data, err := json.Marshal(ExtraParams{})
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(data))

	// existing fields should keep old payload shape when prepare mode is default.
	data, err = json.Marshal(ExtraParams{ManualRecovery: true})
	require.NoError(t, err)
	require.JSONEq(t, `{"manual_recovery":true}`, string(data))

	data, err = json.Marshal(ExtraParams{PrepareMode: PrepareModeRequired})
	require.NoError(t, err)
	require.JSONEq(t, `{"prepare_mode":1}`, string(data))

	data, err = json.Marshal(ExtraParams{NonPreemptible: true})
	require.NoError(t, err)
	require.JSONEq(t, `{"non_preemptible":true}`, string(data))

	var extraParams ExtraParams
	require.NoError(t, json.Unmarshal([]byte(`{}`), &extraParams))
	require.Equal(t, PrepareModeDisabled, extraParams.PrepareMode)
	require.False(t, extraParams.NonPreemptible)
	require.NoError(t, json.Unmarshal([]byte(`{"prepare_mode":1,"non_preemptible":true}`), &extraParams))
	require.Equal(t, PrepareModeRequired, extraParams.PrepareMode)
	require.True(t, extraParams.NonPreemptible)
}

func TestTaskIsDone(t *testing.T) {
	cases := []struct {
		state TaskState
		done  bool
	}{
		{TaskStatePending, false},
		{TaskStateRunning, false},
		{TaskStateSucceed, true},
		{TaskStateReverting, false},
		{TaskStateFailed, true},
		{TaskStateCancelling, false},
		{TaskStatePausing, false},
		{TaskStatePaused, false},
		{TaskStateReverted, true},
	}
	for _, c := range cases {
		require.Equal(t, c.done, (&Task{TaskBase: TaskBase{State: c.state}}).IsDone())
	}
}

func TestMaxConcurrentTask(t *testing.T) {
	restore := SetMaxConcurrentTaskForTest(DefaultMaxConcurrentTask)
	defer restore()

	require.Equal(t, DefaultMaxConcurrentTask, GetMaxConcurrentTask())
	require.Equal(t, 1000, MaxConcurrentTaskUpperBound)
	for _, value := range []int{maxConcurrentTaskLowerBound - 1, MaxConcurrentTaskUpperBound + 1} {
		require.Error(t, SetMaxConcurrentTask(value))
		require.Equal(t, DefaultMaxConcurrentTask, GetMaxConcurrentTask())
	}

	require.NoError(t, SetMaxConcurrentTask(128))
	require.Equal(t, 128, GetMaxConcurrentTask())
	require.NoError(t, SetMaxConcurrentTask(MaxConcurrentTaskUpperBound))
	require.Equal(t, MaxConcurrentTaskUpperBound, GetMaxConcurrentTask())
}

func TestTaskCleanupBatchSize(t *testing.T) {
	require.Equal(t, 20, DefaultTaskCleanupBatchSize)
	require.Equal(t, DefaultTaskCleanupBatchSize, GetTaskCleanupBatchSize())
	require.Equal(t, 1000, TaskCleanupBatchSizeUpperBound)

	restore := SetTaskCleanupBatchSizeForTest(DefaultTaskCleanupBatchSize)
	defer restore()
	for _, value := range []int{0, TaskCleanupBatchSizeUpperBound + 1} {
		require.ErrorContains(t, SetTaskCleanupBatchSize(value), "task_cleanup_batch_size")
		require.Equal(t, DefaultTaskCleanupBatchSize, GetTaskCleanupBatchSize())
	}

	require.NoError(t, SetTaskCleanupBatchSize(taskCleanupBatchSizeLowerBound))
	require.Equal(t, taskCleanupBatchSizeLowerBound, GetTaskCleanupBatchSize())
	require.NoError(t, SetTaskCleanupBatchSize(TaskCleanupBatchSizeUpperBound))
	require.Equal(t, TaskCleanupBatchSizeUpperBound, GetTaskCleanupBatchSize())

	restoreUpperBound := SetTaskCleanupBatchSizeForTest(32)
	require.Equal(t, 32, GetTaskCleanupBatchSize())
	restoreUpperBound()
	require.Equal(t, TaskCleanupBatchSizeUpperBound, GetTaskCleanupBatchSize())
}

func TestTaskCompare(t *testing.T) {
	taskA := Task{TaskBase: TaskBase{
		ID:         100,
		Priority:   NormalPriority,
		CreateTime: time.Date(2023, time.December, 5, 15, 53, 30, 0, time.UTC),
	}}
	taskB := taskA
	require.Equal(t, 0, taskA.CompareTask(&taskB))
	taskB.Priority = 100
	require.Greater(t, taskA.CompareTask(&taskB), 0)
	taskB.Priority = taskA.Priority + 100
	require.Less(t, taskA.CompareTask(&taskB), 0)

	taskB.Priority = taskA.Priority
	taskB.CreateTime = time.Date(2023, time.December, 5, 15, 53, 10, 0, time.UTC)
	require.Greater(t, taskA.CompareTask(&taskB), 0)
	taskB.CreateTime = time.Date(2023, time.December, 5, 15, 53, 40, 0, time.UTC)
	require.Less(t, taskA.CompareTask(&taskB), 0)

	taskB.CreateTime = taskA.CreateTime
	taskB.ID = taskA.ID - 10
	require.Greater(t, taskA.CompareTask(&taskB), 0)
	taskB.ID = taskA.ID + 10
	require.Less(t, taskA.CompareTask(&taskB), 0)
}

func TestTaskBaseGetRuntimeSlots(t *testing.T) {
	task := TaskBase{RequiredSlots: 4, Step: StepOne}
	require.Equal(t, 4, task.GetRuntimeSlots())

	task.ExtraParams.MaxRuntimeSlots = 2
	for _, step := range []Step{StepOne, StepTwo} {
		task.Step = step
		require.Equal(t, 2, task.GetRuntimeSlots())
	}
	task.ExtraParams.TargetSteps = []Step{StepOne}
	task.Step = StepOne
	require.Equal(t, 2, task.GetRuntimeSlots())
	task.Step = StepTwo
	require.Equal(t, 4, task.GetRuntimeSlots())

	resource := NewNodeResource(16, 1600, 100)
	limited := resource.LimitDXFResource(30)
	require.Equal(t, 5, limited.TotalCPU)
	require.Equal(t, int64(500), limited.TotalMem)
	require.Equal(t, resource.TotalDisk, limited.TotalDisk)

	full := resource.LimitDXFResource(100)
	require.Equal(t, 16, full.TotalCPU)
	require.Equal(t, int64(1600), full.TotalMem)
	require.Equal(t, resource.TotalDisk, full.TotalDisk)

	small := NewNodeResource(2, 200, 100).LimitDXFResource(10)
	require.Equal(t, 1, small.TotalCPU)
	require.Equal(t, int64(100), small.TotalMem)
}

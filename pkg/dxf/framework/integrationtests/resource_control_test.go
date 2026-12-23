// Copyright 2024 PingCAP, Inc.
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

package integrationtests

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	mockDispatch "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type resourceCtrlCaseContext struct {
	*testutil.TestDXFContext

	taskWG util.WaitGroupWrapper

	mu sync.RWMutex
	// task-id -> subtask-id -> channel
	channelMap        map[int64]map[int64]chan error
	runCounts         map[int64]int
	totalSubtaskCount atomic.Int32
}

func newResourceCtrlCaseContext(t *testing.T, nodeCnt int, subtaskCntMap map[string]map[proto.Step]int) *resourceCtrlCaseContext {
	c := &resourceCtrlCaseContext{
		TestDXFContext: testutil.NewTestDXFContext(t, nodeCnt, 16, true),
		channelMap:     make(map[int64]map[int64]chan error),
		runCounts:      make(map[int64]int),
	}
	c.init(subtaskCntMap)
	return c
}

func (c *resourceCtrlCaseContext) init(subtaskCntMap map[string]map[proto.Step]int) {
	stepTransition := map[proto.Step]proto.Step{
		proto.StepInit: proto.StepOne,
		proto.StepOne:  proto.StepTwo,
		proto.StepTwo:  proto.StepDone,
	}
	schedulerExt := mockDispatch.NewMockExtension(c.MockCtrl)
	schedulerExt.EXPECT().OnTick(gomock.Any(), gomock.Any()).Return().AnyTimes()
	schedulerExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	schedulerExt.EXPECT().IsRetryableErr(gomock.Any()).Return(false).AnyTimes()
	schedulerExt.EXPECT().GetNextStep(gomock.Any()).DoAndReturn(
		func(task *proto.TaskBase) proto.Step {
			return stepTransition[task.Step]
		},
	).AnyTimes()
	schedulerExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ storage.TaskHandle, task *proto.Task, _ int, nextStep proto.Step) (metas [][]byte, err error) {
			// Task IDs are allocated by AUTO_INCREMENT and can have gaps.
			cnt := subtaskCntMap[task.Key][nextStep]
			res := make([][]byte, cnt)
			for i := range cnt {
				res[i] = fmt.Appendf(nil, "subtask-%d", i)
			}
			return res, nil
		},
	).AnyTimes()
	schedulerExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	registerExampleTaskWithDXFCtx(c.TestDXFContext, schedulerExt, func(ctx context.Context, subtask *proto.Subtask) error {
		ch := c.enterSubtask(subtask)
		defer c.leaveSubtask(subtask)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ch:
			return err
		}
	})
}

func (c *resourceCtrlCaseContext) submitTask(taskKey string, slots, maxNodeCnt int, extraParams proto.ExtraParams) int64 {
	scope := handle.GetTargetScope()
	submitted, err := handle.SubmitTaskWithExtraParams(c.Ctx, taskKey, proto.TaskTypeExample, c.Store.GetKeyspace(), slots, scope, maxNodeCnt, extraParams, nil)
	require.NoError(c.T, err)
	c.taskWG.RunWithLog(func() {
		task := testutil.WaitTaskDoneOrPaused(c.Ctx, c.T, taskKey)
		require.Equal(c.T, proto.TaskStateSucceed, task.State)
	})
	return submitted.ID
}

func (c *resourceCtrlCaseContext) runTaskAsync(prefix string, slotsArr []int) []int64 {
	taskIDs := make([]int64, len(slotsArr))
	for i, slots := range slotsArr {
		taskIDs[i] = c.submitTask(fmt.Sprintf("%s-%d", prefix, i), slots, 0, proto.ExtraParams{})
	}
	return taskIDs
}

func (c *resourceCtrlCaseContext) enterSubtask(subtask *proto.Subtask) chan error {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.channelMap[subtask.TaskID]
	if !ok {
		m = make(map[int64]chan error)
		c.channelMap[subtask.TaskID] = m
	}
	m[subtask.ID] = make(chan error)
	c.runCounts[subtask.TaskID]++
	c.totalSubtaskCount.Add(1)
	return m[subtask.ID]
}

func (c *resourceCtrlCaseContext) leaveSubtask(subtask *proto.Subtask) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.channelMap[subtask.TaskID], subtask.ID)
	c.totalSubtaskCount.Add(-1)
}

func (c *resourceCtrlCaseContext) waitTotalSubtaskCount(target int) {
	require.Eventually(c.T, func() bool {
		return int(c.totalSubtaskCount.Load()) == target
	}, 10*time.Second, 200*time.Millisecond)
}

func (c *resourceCtrlCaseContext) waitSubtaskCntByTask(taskID int64, subtaskCnt int) {
	require.Eventually(c.T, func() bool {
		c.mu.RLock()
		defer c.mu.RUnlock()
		return len(c.channelMap[taskID]) == subtaskCnt
	}, 10*time.Second, 200*time.Millisecond)
}

func (c *resourceCtrlCaseContext) continueAllSubtasks() {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, m := range c.channelMap {
		for _, ch := range m {
			ch <- nil
		}
	}
}

func (c *resourceCtrlCaseContext) continueSubtasksByTask(taskID int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	m := c.channelMap[taskID]
	for _, ch := range m {
		ch <- nil
	}
}

func (c *resourceCtrlCaseContext) getAllSubtasks() map[int64]map[int64]chan error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	res := make(map[int64]map[int64]chan error, len(c.channelMap))
	for taskID, m := range c.channelMap {
		res[taskID] = maps.Clone(m)
	}
	return res
}

func (c *resourceCtrlCaseContext) getSubtasksByTask(taskID int64) map[int64]chan error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return maps.Clone(c.channelMap[taskID])
}

func (c *resourceCtrlCaseContext) waitNewSubtasksNotIn(taskID int64, old map[int64]chan error, count int) {
	require.Eventually(c.T, func() bool {
		newSubtasks := c.getSubtasksByTask(taskID)
		actualCount := 0
		for subtaskID := range newSubtasks {
			if _, ok := old[subtaskID]; !ok {
				actualCount++
			}
		}
		return actualCount == count
	}, 10*time.Second, 200*time.Millisecond)
}

func (c *resourceCtrlCaseContext) waitTasks() {
	c.taskWG.Wait()
}

func TestResourceControl(t *testing.T) {
	t.Run("fully-utilized", func(t *testing.T) {
		// we have 4 16c nodes, and we have 4 tasks of required slots 4, each task have 4 subtasks,
		// so the resource can run all subtasks concurrently.
		c := newResourceCtrlCaseContext(t, 4, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 4},
			"a-1": {proto.StepOne: 4},
			"a-2": {proto.StepOne: 4},
			"a-3": {proto.StepOne: 4},
		})
		c.runTaskAsync("a", []int{4, 4, 4, 4})
		c.waitTotalSubtaskCount(16)
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("fully-utilized-after-scale-out", func(t *testing.T) {
		// we have 2 16c nodes, and we have 4 tasks of required slots 4, each task have 4 subtasks,
		// so only 8 subtask can be run at first, and all task can be run at the same time
		// after scale out 2 nodes, all subtasks can be run
		c := newResourceCtrlCaseContext(t, 2, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 4},
			"a-1": {proto.StepOne: 4},
			"a-2": {proto.StepOne: 4},
			"a-3": {proto.StepOne: 4},
		})
		taskIDs := c.runTaskAsync("a", []int{4, 4, 4, 4})
		c.waitTotalSubtaskCount(8)
		for _, taskID := range taskIDs {
			c.waitSubtaskCntByTask(taskID, 2)
		}
		c.ScaleOut(2)
		c.waitTotalSubtaskCount(16)
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("scale-in", func(t *testing.T) {
		// we have 4 16c nodes, and we have 4 tasks of required slots 4, each task have 4 subtasks,
		// so the resource can run all subtasks concurrently.
		c := newResourceCtrlCaseContext(t, 4, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 4},
			"a-1": {proto.StepOne: 4},
			"a-2": {proto.StepOne: 4},
			"a-3": {proto.StepOne: 4},
		})
		taskIDs := c.runTaskAsync("a", []int{4, 4, 4, 4})
		c.waitTotalSubtaskCount(16)
		// after scale in 1 node, each task can only run 3 subtasks concurrently
		c.ScaleIn(1)
		c.waitTotalSubtaskCount(12)
		for _, taskID := range taskIDs {
			c.waitSubtaskCntByTask(taskID, 3)
		}
		allSubtasks := c.getAllSubtasks()
		c.continueAllSubtasks()
		// wait all subtasks done, else we don't know whether they are done or cancelled,
		// so hard to do wait
		for _, taskID := range taskIDs {
			c.waitNewSubtasksNotIn(taskID, allSubtasks[taskID], 1)
		}
		// now there are 4 subtasks left, 1 node should be enough to run them
		c.ScaleIn(2)
		c.waitTotalSubtaskCount(4)
		for _, taskID := range taskIDs {
			c.waitNewSubtasksNotIn(taskID, allSubtasks[taskID], 1)
		}
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("high-rank-task-executor-release-resource", func(t *testing.T) {
		// on the first step of task 1, it will occupy all resource, and task 2 will be blocked,
		// but on step 2 of task 1, it only has 1 subtask, so task 2 can run.
		c := newResourceCtrlCaseContext(t, 4, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 4, proto.StepTwo: 1},
			"a-1": {proto.StepOne: 3},
		})
		taskIDs := c.runTaskAsync("a", []int{8, 16})
		c.waitTotalSubtaskCount(4)
		c.waitSubtaskCntByTask(taskIDs[0], 4)
		allSubtasks := c.getAllSubtasks()
		c.continueAllSubtasks()
		c.waitNewSubtasksNotIn(taskIDs[0], allSubtasks[taskIDs[0]], 1)
		c.waitNewSubtasksNotIn(taskIDs[1], allSubtasks[taskIDs[1]], 3)
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("high-rank-task-preempt-resource", func(t *testing.T) {
		// on the first step of task 1, it has only 1 subtask, so task 2 can run,
		// on the second step of task 1, it will occupy all resource, and task 2 will be preempt.
		c := newResourceCtrlCaseContext(t, 4, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 1, proto.StepTwo: 4},
			"a-1": {proto.StepOne: 3},
		})
		taskIDs := c.runTaskAsync("a", []int{8, 16})
		c.waitTotalSubtaskCount(4)
		c.waitSubtaskCntByTask(taskIDs[0], 1)
		c.waitSubtaskCntByTask(taskIDs[1], 3)
		allSubtasks := c.getAllSubtasks()
		// task 1 enter step 2
		c.continueSubtasksByTask(taskIDs[0])
		c.waitNewSubtasksNotIn(taskIDs[0], allSubtasks[taskIDs[0]], 4)
		c.waitSubtaskCntByTask(taskIDs[1], 0)
		allSubtasks = c.getAllSubtasks()
		// task 1 finish, task 2 can run again
		c.continueAllSubtasks()
		c.waitSubtaskCntByTask(taskIDs[0], 0)
		c.waitNewSubtasksNotIn(taskIDs[1], allSubtasks[taskIDs[1]], 3)
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("low-rank-task-can-run-when-middle-rank-task-waiting-resource", func(t *testing.T) {
		// task 2 will be blocked by task 1, but task 3 can run with remaining resource,
		// if task 1 is finished, task 2 can run, and might preempt resource of task 3.
		c := newResourceCtrlCaseContext(t, 4, map[string]map[proto.Step]int{
			"a-0": {proto.StepOne: 4},
			"a-1": {proto.StepOne: 2},
			"a-2": {proto.StepOne: 4},
		})
		taskIDs := c.runTaskAsync("a", []int{8, 16, 8})
		c.waitTotalSubtaskCount(8)
		c.waitSubtaskCntByTask(taskIDs[0], 4)
		c.waitSubtaskCntByTask(taskIDs[2], 4)
		// finish task 1, task 2 can run
		c.continueSubtasksByTask(taskIDs[0])
		c.waitSubtaskCntByTask(taskIDs[1], 2)
		c.waitSubtaskCntByTask(taskIDs[2], 2)
		// finish task 2, task 3 can run all subtasks
		c.continueSubtasksByTask(taskIDs[1])
		c.waitSubtaskCntByTask(taskIDs[2], 4)
		c.continueAllSubtasks()
		c.waitTasks()
	})

	t.Run("non-preemptible-task-drains-at-subtask-boundary", func(t *testing.T) {
		// 2 nodes (16 slots each):
		// - Task 1 (rank 1, 16 slots): StepOne has 1 subtask, StepTwo has 2 subtasks.
		// - Task 2 (rank 2, 16 slots, NonPreemptible): StepOne has 2 subtasks on the other node.
		// When Task 1 enters StepTwo and needs both nodes, Task 2's running subtask is
		// neither canceled nor moved; once that single subtask finishes, Task 2 drains
		// and yields the node to Task 1 before running its second pending subtask.
		c := newResourceCtrlCaseContext(t, 2, map[string]map[proto.Step]int{
			"np-1": {proto.StepOne: 1, proto.StepTwo: 2},
			"np-2": {proto.StepOne: 2},
		})
		drained := make(chan int64, 1)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/afterDrainTaskExecutor", func(taskID int64) {
			select {
			case drained <- taskID:
			default:
			}
		})
		// Start Task 1 first so it occupies one node in StepOne before Task 2 (maxNodeCnt=1)
		// places both of its subtasks onto the other node and stays pinned there across
		// Task 1's StepOne -> StepTwo transition.
		task1ID := c.submitTask("np-1", 16, 0, proto.ExtraParams{})
		c.waitSubtaskCntByTask(task1ID, 1)
		// Force a gap like the one left by an unused AUTO_INCREMENT allocation.
		_, err := c.TaskMgr.ExecuteSQLWithNewSession(c.Ctx, "alter table mysql.tidb_global_task auto_increment = %?", task1ID+30_000)
		require.NoError(t, err)
		task2ID := c.submitTask("np-2", 16, 1, proto.ExtraParams{NonPreemptible: true})
		require.Greater(t, task2ID, task1ID+1)
		c.waitSubtaskCntByTask(task2ID, 1)
		require.Eventually(t, func() bool {
			sts, err := c.TaskMgr.GetActiveSubtasks(c.Ctx, task2ID)
			return err == nil && len(sts) == 2 && sts[0].ExecID == sts[1].ExecID
		}, 10*time.Second, 50*time.Millisecond)
		step1Subtasks := c.getAllSubtasks()

		// Advance Task 1 to StepTwo: 1 subtask starts on its free node, while the 2nd
		// waits for Task 2's running subtask to finish on the other node.
		c.continueSubtasksByTask(task1ID)
		c.waitNewSubtasksNotIn(task1ID, step1Subtasks[task1ID], 1)
		// Wait until the balancer places Task 1's 2nd StepTwo subtask onto Task 2's node
		// and Task 2's executor receives Drain without canceling its running subtask.
		require.Eventually(t, func() bool {
			sts, err := c.TaskMgr.GetActiveSubtasks(c.Ctx, task1ID)
			return err == nil && len(sts) == 2 && sts[0].ExecID != sts[1].ExecID
		}, 10*time.Second, 100*time.Millisecond)
		select {
		case taskID := <-drained:
			require.Equal(t, task2ID, taskID)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Task 2 executor to drain")
		}
		curTask2Subtasks := c.getSubtasksByTask(task2ID)
		require.Len(t, curTask2Subtasks, 1)
		for subtaskID := range step1Subtasks[task2ID] {
			require.Contains(t, curTask2Subtasks, subtaskID)
		}

		// Let Task 2's first subtask finish: Task 2 drains instead of starting its 2nd
		// pending subtask, allowing Task 1's 2nd StepTwo subtask to start immediately.
		c.continueSubtasksByTask(task2ID)
		c.waitNewSubtasksNotIn(task1ID, step1Subtasks[task1ID], 2)
		c.waitSubtaskCntByTask(task2ID, 0)

		// Finish Task 1; Task 2 then runs its remaining subtask without re-running the first.
		c.continueSubtasksByTask(task1ID)
		c.waitSubtaskCntByTask(task1ID, 0)
		c.waitNewSubtasksNotIn(task2ID, step1Subtasks[task2ID], 1)
		c.continueAllSubtasks()
		c.waitTasks()

		c.mu.RLock()
		task2Runs := c.runCounts[task2ID]
		c.mu.RUnlock()
		require.Equal(t, 2, task2Runs)
	})
}

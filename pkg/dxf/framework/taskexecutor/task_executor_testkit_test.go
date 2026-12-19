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

package taskexecutor_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/framework/testutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
	"go.uber.org/mock/gomock"
)

type writerFaultTable struct {
	*storage.TaskManager
	loseClaim, failRelease, finishing, heartbeat atomic.Bool
}

func (m *writerFaultTable) WithNewSession(fn func(sessionctx.Context) error) error {
	if m.failRelease.Swap(false) {
		return context.DeadlineExceeded
	}
	err := m.TaskManager.WithNewSession(fn)
	if err == nil && m.loseClaim.Swap(false) {
		return context.DeadlineExceeded
	}
	if err == nil && m.finishing.Load() {
		m.heartbeat.Store(true)
	}
	return err
}

func (m *writerFaultTable) FinishSubtask(ctx context.Context, execID string, id int64, meta []byte) error {
	if !m.finishing.Swap(true) {
		// Keep the terminal write in backoff for longer than one heartbeat.
		return context.DeadlineExceeded
	}
	err := m.TaskManager.FinishSubtask(ctx, execID, id, meta)
	m.finishing.Store(false)
	m.failRelease.Store(true)
	return err
}

func TestImportWriterPersistence(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("NextGen import writer")
	}
	for _, scenario := range []string{"lost claim", "release timeout"} {
		t.Run(scenario, func(t *testing.T) { testWriterPersistence(t, scenario) })
	}
}

func testWriterPersistence(t *testing.T, scenario string) {
	_, mgr, ctx := testutil.InitTableTest(t)
	taskexecutor.ReduceCheckInterval(t)
	require.NoError(t, mgr.InitMeta(ctx, "writer", ""))
	id, err := mgr.CreateTask(ctx, "writer", proto.ImportInto, "", 1, "", 1, proto.ExtraParams{}, proto.EmptyMeta)
	require.NoError(t, err)
	task, err := mgr.GetTaskByID(ctx, id)
	require.NoError(t, err)
	step := proto.ImportStepWriteAndIngest
	sub := proto.NewSubtask(step, id, task.Type, "writer", 1, proto.EmptyMeta, 1)
	require.NoError(t, mgr.SwitchTaskStep(ctx, task, proto.TaskStateRunning, step, []*proto.Subtask{sub}))
	task, err = mgr.GetTaskByID(ctx, id)
	require.NoError(t, err)
	table := &writerFaultTable{TaskManager: mgr}
	table.loseClaim.Store(scenario == "lost claim")
	ctrl := gomock.NewController(t)
	var runs int
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	exec := taskexecutor.NewBaseTaskExecutor(ctx, task, taskexecutor.NewParamForTest(table, nil, proto.NodeResourceForTest, "writer"))
	exec.Extension = testutil.GetCommonTaskExecutorExt(ctrl, func(*proto.Task) (execute.StepExecutor, error) {
		return testutil.GetCommonStepExecutor(ctrl, step, func(context.Context, *proto.Subtask) error {
			runs++
			return nil
		}), nil
	})
	exec.Run()
	require.Equal(t, 1, runs)
	require.False(t, table.failRelease.Load())
	done, err := mgr.GetAllSubtasksByStepAndState(ctx, id, step, proto.SubtaskStateSucceed)
	require.NoError(t, err)
	require.Len(t, done, 1)
	checkpoint, err := mgr.GetSubtaskCheckpoint(ctx, done[0].ID)
	require.NoError(t, err)
	require.Equal(t, "{}", checkpoint)
	require.True(t, table.heartbeat.Load())
}

func runOneTask(ctx context.Context, t *testing.T, mgr *storage.TaskManager, taskKey string, subtaskCnt int) {
	taskID, err := mgr.CreateTask(ctx, taskKey, proto.TaskTypeExample, "", 1, "", 0, proto.ExtraParams{}, nil)
	require.NoError(t, err)
	task, err := mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)

	checkSubtasks := func(step proto.Step, state proto.SubtaskState) {
		subtasks, err := mgr.GetAllSubtasksByStepAndState(ctx, taskID, step, state)
		require.NoError(t, err)
		require.Len(t, subtasks, subtaskCnt)
	}
	// 1. stepOne
	err = mgr.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepOne, nil)
	require.NoError(t, err)
	for range subtaskCnt {
		testutil.CreateSubTask(t, mgr, taskID, proto.StepOne, ":4000", nil, proto.TaskTypeExample, 1)
	}
	checkSubtasks(proto.StepOne, proto.SubtaskStatePending)
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	factory := taskexecutor.GetTaskExecutorFactory(task.Type)
	require.NotNil(t, factory)
	executor := factory(ctx, task, taskexecutor.NewParamForTest(mgr, nil, proto.NodeResourceForTest, ":4000"))
	executor.Run()
	checkSubtasks(proto.StepOne, proto.SubtaskStateSucceed)
	// 2. stepTwo
	err = mgr.SwitchTaskStep(ctx, task, proto.TaskStateRunning, proto.StepTwo, nil)
	require.NoError(t, err)
	for range subtaskCnt {
		testutil.CreateSubTask(t, mgr, taskID, proto.StepTwo, ":4000", nil, proto.TaskTypeExample, 11)
	}
	checkSubtasks(proto.StepTwo, proto.SubtaskStatePending)
	task, err = mgr.GetTaskByID(ctx, taskID)
	require.NoError(t, err)
	executor.Run()
	checkSubtasks(proto.StepTwo, proto.SubtaskStateSucceed)
}

func TestTaskExecutorBasic(t *testing.T) {
	// must disable disttask framework to ensure the test pure.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	pool := pools.NewResourcePool(func() (pools.Resource, error) {
		return tk.Session(), nil
	}, 1, 1, time.Second)
	defer pool.Close()
	ctx := context.Background()
	ctx = util.WithInternalSourceType(ctx, kv.InternalDistTask)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mgr := storage.NewTaskManager(pool)

	taskexecutor.ReduceCheckInterval(t)

	testutil.InitTaskExecutor(ctrl, func(ctx context.Context, subtask *proto.Subtask) error {
		switch subtask.Step {
		case proto.StepOne:
			logutil.BgLogger().Info("run step one")
		case proto.StepTwo:
			logutil.BgLogger().Info("run step two")
		default:
			panic("invalid step")
		}
		return nil
	})
	require.NoError(t, mgr.InitMeta(ctx, ":4000", ""))
	for i := range 10 {
		runOneTask(ctx, t, mgr, "key"+strconv.Itoa(i), i)
	}
}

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

package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	sqlsvrapimock "github.com/pingcap/tidb/pkg/domain/sqlsvrapi/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	schmock "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	utilmock "github.com/pingcap/tidb/pkg/util/mock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
	"go.uber.org/mock/gomock"
)

func newSessionPoolForStore(t *testing.T, sessionStore kv.Storage) tidbutil.DestroyableSessionPool {
	t.Helper()

	sePool := tidbutil.NewSessionPool(1, func() (pools.Resource, error) {
		se := utilmock.NewContext()
		se.Store = sessionStore
		return se, nil
	}, nil, nil, nil)
	t.Cleanup(sePool.Close)
	return sePool
}

func newMockRuntime(
	ctrl *gomock.Controller,
	store kv.Storage,
	sePool tidbutil.DestroyableSessionPool,
) *sqlsvrapimock.MockRuntime {
	runtime := sqlsvrapimock.NewMockRuntime(ctrl)
	runtime.EXPECT().Store().Return(store).AnyTimes()
	if sePool != nil {
		runtime.EXPECT().SysSessionPool().Return(sePool).AnyTimes()
	}
	return runtime
}

func createScheduler(task *proto.Task, allocatedSlots bool, taskMgr TaskManager, ctrl *gomock.Controller) *BaseScheduler {
	ctx := context.Background()
	ctx = util.WithInternalSourceType(ctx, "scheduler")
	nodeMgr := NewNodeManager()
	sch := NewBaseScheduler(ctx, task, Param{
		taskMgr:        taskMgr,
		nodeMgr:        nodeMgr,
		slotMgr:        newSlotManager(),
		allocatedSlots: allocatedSlots,
	})
	return sch
}

func TestBaseSchedulerInitChecksTaskRuntime(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	task := &proto.Task{TaskBase: proto.TaskBase{
		ID:       1,
		Key:      "task",
		Type:     proto.TaskTypeExample,
		Keyspace: "task_ks",
	}}

	taskStore := &storeWithKS{ks: task.Keyspace}
	sch := NewBaseScheduler(context.Background(), task, Param{
		TaskRuntime: newMockRuntime(ctrl, taskStore, newSessionPoolForStore(t, taskStore)),
	})
	require.NoError(t, sch.Init())

	sch = NewBaseScheduler(context.Background(), task, Param{
		TaskRuntime: newMockRuntime(ctrl, &storeWithKS{ks: "other_ks"}, nil),
	})
	require.ErrorContains(t, sch.Init(), "store keyspace mismatch with task")

	sch = NewBaseScheduler(context.Background(), task, Param{
		TaskRuntime: newMockRuntime(
			ctrl,
			taskStore,
			newSessionPoolForStore(t, &storeWithKS{ks: "session_ks"}),
		),
	})
	require.ErrorContains(t, sch.Init(), "invalid task runtime with mismatched keyspace")
}

func TestSchedulerOnNextStage(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)
	schExt := schmock.NewMockExtension(ctrl)
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    1,
			State: proto.TaskStatePending,
			Step:  proto.StepInit,
		},
	}
	cloneTask := task
	sch := createScheduler(&cloneTask, true, taskMgr, ctrl)
	sch.Extension = schExt

	// test next step is done
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepDone)
	schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("done err"))
	require.ErrorContains(t, sch.Switch2NextStep(), "done err")
	require.True(t, ctrl.Satisfied())
	require.Equal(t, proto.StepInit, sch.GetTask().Step)
	taskClone2 := task
	sch.task.Store(&taskClone2)
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepDone)
	schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	taskMgr.EXPECT().SucceedTask(gomock.Any(), gomock.Any()).Return(nil)
	require.NoError(t, sch.Switch2NextStep())
	require.True(t, ctrl.Satisfied())

	// GetEligibleInstances err
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, errors.New("GetEligibleInstances err"))
	require.ErrorContains(t, sch.Switch2NextStep(), "GetEligibleInstances err")
	require.True(t, ctrl.Satisfied())
	// GetEligibleInstances no instance
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, nil)
	require.ErrorContains(t, sch.Switch2NextStep(), "no available TiDB node to dispatch subtasks")
	require.True(t, ctrl.Satisfied())

	serverNodes := []string{":4000"}
	// OnNextSubtasksBatch err
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(serverNodes, nil)
	schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, errors.New("OnNextSubtasksBatch err"))
	schExt.EXPECT().IsRetryableErr(gomock.Any()).Return(true)
	require.ErrorContains(t, sch.Switch2NextStep(), "OnNextSubtasksBatch err")
	require.True(t, ctrl.Satisfied())

	bak := kv.TxnTotalSizeLimit.Load()
	t.Cleanup(func() {
		kv.TxnTotalSizeLimit.Store(bak)
	})

	// dispatch in batch
	subtaskMetas := [][]byte{
		[]byte(`{"xx": "1"}`),
		[]byte(`{"xx": "2"}`),
	}
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(serverNodes, nil)
	schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(subtaskMetas, nil)
	taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil)
	taskMgr.EXPECT().GetActiveSubtasks(gomock.Any(), task.ID).Return(nil, nil)
	taskMgr.EXPECT().SwitchTaskStepInBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	kv.TxnTotalSizeLimit.Store(1)
	require.NoError(t, sch.Switch2NextStep())
	require.True(t, ctrl.Satisfied())
	// met unstable subtasks
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(serverNodes, nil)
	schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(subtaskMetas, nil)
	taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil)
	taskMgr.EXPECT().GetActiveSubtasks(gomock.Any(), task.ID).Return(nil, nil)
	taskMgr.EXPECT().SwitchTaskStepInBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(errors.Annotatef(storage.ErrUnstableSubtasks, "expected %d, got %d",
			2, 100))
	kv.TxnTotalSizeLimit.Store(1)
	startTime := time.Now()
	err := sch.Switch2NextStep()
	require.ErrorIs(t, err, storage.ErrUnstableSubtasks)
	require.ErrorContains(t, err, "expected 2, got 100")
	require.WithinDuration(t, startTime, time.Now(), 10*time.Second)
	require.True(t, ctrl.Satisfied())

	// dispatch in one txn
	schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(serverNodes, nil)
	schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(subtaskMetas, nil)
	taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil)
	taskMgr.EXPECT().SwitchTaskStep(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	kv.TxnTotalSizeLimit.Store(config.DefTxnTotalSizeLimit)
	require.NoError(t, sch.Switch2NextStep())
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerScheduleSubtasksToNodesWithEnoughSlots(t *testing.T) {
	for _, tc := range []struct {
		name         string
		nodes        []string
		maxNodeCount int
		usedSlots    map[string]int
		execIDs      []string
	}{
		{
			name:         "only one node has enough slots",
			nodes:        []string{"n1", "n2", "n3"},
			maxNodeCount: 1,
			usedSlots:    map[string]int{"n1": 3, "n2": 1},
			execIDs:      []string{"n3", "n3"},
		},
		{
			name:         "cap nodes after filtering",
			nodes:        []string{"n1", "n2", "n3"},
			maxNodeCount: 1,
			usedSlots:    map[string]int{"n1": 3},
			execIDs:      []string{"n2", "n2"},
		},
		{
			name:         "cap nodes after filtering with max node count 2",
			nodes:        []string{"n1", "n2", "n3", "n4"},
			maxNodeCount: 2,
			usedSlots:    map[string]int{"n1": 3, "n3": 3},
			execIDs:      []string{"n2", "n4"},
		},
		{
			name:         "cap fallback when all nodes are full",
			nodes:        []string{"n1", "n2", "n3"},
			maxNodeCount: 1,
			usedSlots:    map[string]int{"n1": 3, "n2": 3, "n3": 3},
			execIDs:      []string{"n1", "n1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			taskMgr := mock.NewMockTaskManager(ctrl)
			schExt := schmock.NewMockExtension(ctrl)
			task := proto.Task{
				TaskBase: proto.TaskBase{
					ID:            1,
					State:         proto.TaskStatePending,
					Step:          proto.StepInit,
					RequiredSlots: 3,
					MaxNodeCount:  tc.maxNodeCount,
				},
			}
			sch := createScheduler(&task, true, taskMgr, ctrl)
			sch.Extension = schExt
			sch.slotMgr.updateCapacity(3)
			managedNodes := make([]proto.ManagedNode, 0, len(tc.nodes))
			for _, id := range tc.nodes {
				managedNodes = append(managedNodes, proto.ManagedNode{ID: id})
			}
			sch.nodeMgr.nodes.Store(&managedNodes)

			schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
			schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, nil)
			schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, _ storage.TaskHandle, _ *proto.Task, nodeCnt int, _ proto.Step) ([][]byte, error) {
					require.Equal(t, tc.maxNodeCount, nodeCnt)
					return [][]byte{[]byte(`{}`), []byte(`{}`)}, nil
				})
			taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(tc.usedSlots, nil)
			var execIDs []string
			taskMgr.EXPECT().SwitchTaskStep(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, _ *proto.Task, _ proto.TaskState, _ proto.Step, subtasks []*proto.Subtask) error {
					for _, st := range subtasks {
						execIDs = append(execIDs, st.ExecID)
					}
					return nil
				})
			require.NoError(t, sch.Switch2NextStep())
			require.Equal(t, tc.execIDs, execIDs)
			require.True(t, ctrl.Satisfied())
		})
	}
}

func TestSchedulerBatchRecoveryKeepsMaxNodeCount(t *testing.T) {
	bak := kv.TxnTotalSizeLimit.Load()
	t.Cleanup(func() {
		kv.TxnTotalSizeLimit.Store(bak)
	})
	kv.TxnTotalSizeLimit.Store(1)

	for _, tc := range []struct {
		name               string
		nodes              []string
		maxNodeCount       int
		usedSlots          map[string]int
		existing           []*proto.SubtaskBase
		subtaskCnt         int
		wantNewExecIDs     []string
		wantDistinctExecID []string
	}{
		{
			name:         "keep existing host for max node count 1",
			nodes:        []string{"n1", "n2"},
			maxNodeCount: 1,
			usedSlots:    map[string]int{"n1": 3},
			existing: []*proto.SubtaskBase{
				{ID: 1, Step: proto.StepOne, ExecID: "n1", State: proto.SubtaskStatePending, Ordinal: 1},
				{ID: 2, Step: proto.StepOne, ExecID: "n1", State: proto.SubtaskStatePending, Ordinal: 2},
			},
			subtaskCnt:         4,
			wantNewExecIDs:     []string{"n1", "n1"},
			wantDistinctExecID: []string{"n1"},
		},
		{
			name:         "keep existing host and fill remaining cap from free nodes",
			nodes:        []string{"n1", "n2", "n3"},
			maxNodeCount: 2,
			usedSlots:    map[string]int{"n1": 3, "n2": 3},
			existing: []*proto.SubtaskBase{
				{ID: 1, Step: proto.StepOne, ExecID: "n1", State: proto.SubtaskStatePending, Ordinal: 1},
			},
			subtaskCnt:         4,
			wantNewExecIDs:     []string{"n3", "n1", "n3"},
			wantDistinctExecID: []string{"n1", "n3"},
		},
		{
			name:         "keep existing hosts at max node count without adding idle node",
			nodes:        []string{"n1", "n2", "n3"},
			maxNodeCount: 2,
			usedSlots:    map[string]int{"n1": 3, "n2": 3},
			existing: []*proto.SubtaskBase{
				{ID: 1, Step: proto.StepOne, ExecID: "n1", State: proto.SubtaskStatePending, Ordinal: 1},
				{ID: 2, Step: proto.StepOne, ExecID: "n2", State: proto.SubtaskStatePending, Ordinal: 2},
			},
			subtaskCnt:         4,
			wantNewExecIDs:     []string{"n1", "n2"},
			wantDistinctExecID: []string{"n1", "n2"},
		},
		{
			name:         "ignore dead existing host on recovery",
			nodes:        []string{"n2", "n3"},
			maxNodeCount: 1,
			usedSlots:    map[string]int{"n1": 3},
			existing: []*proto.SubtaskBase{
				{ID: 1, Step: proto.StepOne, ExecID: "n1", State: proto.SubtaskStatePending, Ordinal: 1},
			},
			subtaskCnt:         3,
			wantNewExecIDs:     []string{"n2", "n2"},
			wantDistinctExecID: []string{"n1", "n2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			taskMgr := mock.NewMockTaskManager(ctrl)
			schExt := schmock.NewMockExtension(ctrl)
			task := proto.Task{
				TaskBase: proto.TaskBase{
					ID:            1,
					State:         proto.TaskStatePending,
					Step:          proto.StepInit,
					RequiredSlots: 3,
					MaxNodeCount:  tc.maxNodeCount,
				},
			}
			sch := createScheduler(&task, true, taskMgr, ctrl)
			sch.Extension = schExt
			sch.slotMgr.updateCapacity(3)
			managedNodes := make([]proto.ManagedNode, 0, len(tc.nodes))
			for _, id := range tc.nodes {
				managedNodes = append(managedNodes, proto.ManagedNode{ID: id})
			}
			sch.nodeMgr.nodes.Store(&managedNodes)

			metas := make([][]byte, tc.subtaskCnt)
			for i := range metas {
				metas[i] = fmt.Appendf(nil, `{"i":%d}`, i+1)
			}
			schExt.EXPECT().GetNextStep(gomock.Any()).Return(proto.StepOne)
			schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, nil)
			schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(metas, nil)
			taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(tc.usedSlots, nil)
			taskMgr.EXPECT().GetActiveSubtasks(gomock.Any(), task.ID).Return(tc.existing, nil)

			var inserted []*proto.Subtask
			taskMgr.EXPECT().SwitchTaskStepInBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, _ *proto.Task, _ proto.TaskState, _ proto.Step, subtasks []*proto.Subtask) error {
					inserted = append(inserted, subtasks[len(tc.existing):]...)
					return nil
				})
			require.NoError(t, sch.Switch2NextStep())

			var ordinals []int
			distinctSet := make(map[string]struct{})
			var distinct []string
			for _, st := range tc.existing {
				ordinals = append(ordinals, st.Ordinal)
				if _, ok := distinctSet[st.ExecID]; !ok {
					distinctSet[st.ExecID] = struct{}{}
					distinct = append(distinct, st.ExecID)
				}
			}
			newExecIDs := make([]string, 0, len(inserted))
			for _, st := range inserted {
				ordinals = append(ordinals, st.Ordinal)
				newExecIDs = append(newExecIDs, st.ExecID)
				if _, ok := distinctSet[st.ExecID]; !ok {
					distinctSet[st.ExecID] = struct{}{}
					distinct = append(distinct, st.ExecID)
				}
			}
			wantOrdinals := make([]int, tc.subtaskCnt)
			for i := range wantOrdinals {
				wantOrdinals[i] = i + 1
			}
			require.Equal(t, wantOrdinals, ordinals)
			require.Equal(t, tc.wantNewExecIDs, newExecIDs)
			require.Equal(t, tc.wantDistinctExecID, distinct)
			require.True(t, ctrl.Satisfied())
		})
	}
}

func TestGetEligibleNodes(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()
	mockSch := mock.NewMockScheduler(ctrl)
	mockSch.EXPECT().GetTask().Return(&proto.Task{TaskBase: proto.TaskBase{ID: 1}}).AnyTimes()

	mockSch.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock err"))
	_, err := getEligibleNodes(ctx, mockSch, []string{":4000"})
	require.ErrorContains(t, err, "mock err")
	require.True(t, ctrl.Satisfied())

	mockSch.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return([]string{":4000"}, nil)
	nodes, err := getEligibleNodes(ctx, mockSch, []string{":4000", ":4001"})
	require.NoError(t, err)
	require.Equal(t, []string{":4000"}, nodes)
	require.True(t, ctrl.Satisfied())

	mockSch.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return(nil, nil)
	nodes, err = getEligibleNodes(ctx, mockSch, []string{":4000", ":4001"})
	require.NoError(t, err)
	require.Equal(t, []string{":4000", ":4001"}, nodes)
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerIsStepSucceed(t *testing.T) {
	s := &BaseScheduler{}
	require.True(t, s.isStepSucceed(nil))
	require.True(t, s.isStepSucceed(map[proto.SubtaskState]int64{}))
	require.True(t, s.isStepSucceed(map[proto.SubtaskState]int64{
		proto.SubtaskStateSucceed: 1,
	}))
	for _, state := range []proto.SubtaskState{
		proto.SubtaskStateCanceled,
		proto.SubtaskStateFailed,
	} {
		require.False(t, s.isStepSucceed(map[proto.SubtaskState]int64{
			state: 1,
		}))
	}
}

func TestSchedulerAutoPauseOnKVDiskFull(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)
	taskErr := errdef.ErrKVDiskFull.GenWithStack("store 1 disk full")
	taskErr2 := errdef.ErrKVDiskFull.GenWithStack("store 2 disk full")
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    1,
			State: proto.TaskStateRunning,
			Step:  proto.StepOne,
			ExtraParams: proto.ExtraParams{
				PauseOnKVDiskFull: true,
			},
		},
	}
	sch := createScheduler(&task, true, taskMgr, ctrl)

	schExt := schmock.NewMockExtension(ctrl)
	sch.Extension = schExt
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStatePending: 1,
		proto.SubtaskStateRunning: 1,
	}, nil)
	schExt.EXPECT().OnTick(gomock.Any(), gomock.Any()).Return()

	require.NoError(t, sch.onRunning())
	require.Equal(t, proto.TaskStateRunning, sch.GetTask().State)
	require.True(t, ctrl.Satisfied())

	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStateFailed: 2,
	}, nil)
	taskMgr.EXPECT().GetSubtaskErrors(gomock.Any(), task.ID).Return([]error{taskErr, taskErr2}, nil)
	taskMgr.EXPECT().PauseTaskOnError(gomock.Any(), task.ID, task.State, task.Step, taskErr).Return(nil)

	require.NoError(t, sch.onRunning())
	require.Equal(t, proto.TaskStatePausing, sch.GetTask().State)
	require.ErrorIs(t, sch.GetTask().Error, errdef.ErrKVDiskFull)
	require.True(t, ctrl.Satisfied())

	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStateFailed: 1,
	}, nil)
	taskMgr.EXPECT().GetSubtaskErrors(gomock.Any(), task.ID).Return([]error{taskErr}, nil)
	taskMgr.EXPECT().PauseTaskOnError(gomock.Any(), task.ID, proto.TaskStatePausing, task.Step, taskErr).Return(nil)

	require.NoError(t, sch.onPausing())
	require.Equal(t, proto.TaskStatePausing, sch.GetTask().State)
	require.ErrorIs(t, sch.GetTask().Error, errdef.ErrKVDiskFull)
	require.True(t, ctrl.Satisfied())

	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStatePaused: 1,
	}, nil)
	taskMgr.EXPECT().PausedTask(gomock.Any(), task.ID).Return(nil)

	require.NoError(t, sch.onPausing())
	require.Equal(t, proto.TaskStatePaused, sch.GetTask().State)
	require.ErrorIs(t, sch.GetTask().Error, errdef.ErrKVDiskFull)
	require.True(t, ctrl.Satisfied())

	tests := []struct {
		name        string
		cntByState  map[proto.SubtaskState]int64
		subTaskErrs []error
	}{
		{
			name: "canceled subtasks present",
			cntByState: map[proto.SubtaskState]int64{
				proto.SubtaskStateFailed:   1,
				proto.SubtaskStateCanceled: 1,
			},
			subTaskErrs: []error{taskErr},
		},
		{
			name: "mixed error types",
			cntByState: map[proto.SubtaskState]int64{
				proto.SubtaskStateFailed: 2,
			},
			subTaskErrs: []error{taskErr, errors.New("network error")},
		},
		{
			name: "failed count and error count mismatch",
			cntByState: map[proto.SubtaskState]int64{
				proto.SubtaskStateFailed: 2,
			},
			subTaskErrs: []error{taskErr},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.False(t, shouldPauseOnKVDiskFull(&task, test.cntByState, test.subTaskErrs))
		})
	}

	missingErrTask := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    2,
			State: proto.TaskStateRunning,
			Step:  proto.StepOne,
			ExtraParams: proto.ExtraParams{
				PauseOnKVDiskFull: true,
			},
		},
	}
	missingErrSch := createScheduler(&missingErrTask, true, taskMgr, ctrl)
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), missingErrTask.ID, missingErrTask.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStateFailed: 1,
	}, nil)
	taskMgr.EXPECT().GetSubtaskErrors(gomock.Any(), missingErrTask.ID).Return(nil, nil)
	taskMgr.EXPECT().RevertTask(gomock.Any(), missingErrTask.ID, proto.TaskStateRunning, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ int64, _ proto.TaskState, err error) error {
			require.ErrorContains(t, err, "without error")
			return nil
		})
	require.NoError(t, missingErrSch.onRunning())
	require.Equal(t, proto.TaskStateReverting, missingErrSch.GetTask().State)
	require.ErrorContains(t, missingErrSch.GetTask().Error, "without error")
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerOnRunningPrioritizesRealSubtaskError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)

	dupKeyErr := kv.ErrKeyExists.FastGenByArgs("1", "idx")
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    10,
			State: proto.TaskStateRunning,
			Step:  proto.StepOne,
		},
	}
	sch := createScheduler(&task, true, taskMgr, ctrl)
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStateCanceled: 1,
		proto.SubtaskStateFailed:   2,
	}, nil)
	taskMgr.EXPECT().GetSubtaskErrors(gomock.Any(), task.ID).Return([]error{nil, context.Canceled, dupKeyErr}, nil)
	taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, proto.TaskStateRunning, dupKeyErr).Return(nil)

	require.NoError(t, sch.onRunning())
	require.Equal(t, proto.TaskStateReverting, sch.GetTask().State)
	require.ErrorIs(t, sch.GetTask().Error, kv.ErrKeyExists)
	require.True(t, ctrl.Satisfied())

	nilOnlyTask := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    11,
			State: proto.TaskStateRunning,
			Step:  proto.StepOne,
		},
	}
	nilOnlySch := createScheduler(&nilOnlyTask, true, taskMgr, ctrl)
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), nilOnlyTask.ID, nilOnlyTask.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStateCanceled: 1,
	}, nil)
	taskMgr.EXPECT().GetSubtaskErrors(gomock.Any(), nilOnlyTask.ID).Return([]error{nil}, nil)
	taskMgr.EXPECT().RevertTask(gomock.Any(), nilOnlyTask.ID, proto.TaskStateRunning, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ int64, _ proto.TaskState, err error) error {
			require.ErrorContains(t, err, "without error")
			return nil
		})

	require.NoError(t, nilOnlySch.onRunning())
	require.Equal(t, proto.TaskStateReverting, nilOnlySch.GetTask().State)
	require.ErrorContains(t, nilOnlySch.GetTask().Error, "without error")
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerNotAllocateSlots(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)

	// scheduler not allocated slots, task from paused to resuming. Should exit the scheduler.
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:            int64(1),
			RequiredSlots: 1,
			Type:          proto.TaskTypeExample,
			State:         proto.TaskStatePaused,
		},
	}
	cloneTask := task
	sch := createScheduler(&cloneTask, false, taskMgr, ctrl)
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		cloneTask.State = proto.TaskStateResuming
		return &cloneTask.TaskBase, nil
	})
	sch.scheduleTask()
	require.True(t, ctrl.Satisfied())

	// scheduler not allocated slots, task from paused to running. Should exit the scheduler.
	task.State = proto.TaskStatePaused
	cloneTask = task
	sch = createScheduler(&cloneTask, false, taskMgr, ctrl)
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		cloneTask.State = proto.TaskStateRunning
		return &cloneTask.TaskBase, nil
	})
	sch.scheduleTask()
	require.True(t, ctrl.Satisfied())

	// scheduler not allocated slots, but won't exit the scheduler.
	task.State = proto.TaskStateReverting
	cloneTask = task

	sch = createScheduler(&cloneTask, false, taskMgr, ctrl)
	schExt := schmock.NewMockExtension(ctrl)
	sch.Extension = schExt
	schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		return &cloneTask.TaskBase, nil
	})

	taskMgr.EXPECT().CancelPausedSubtasks(gomock.Any(), cloneTask.ID).Return(nil)
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), cloneTask.ID, cloneTask.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStatePending: 0,
		proto.SubtaskStateRunning: 0}, nil)
	taskMgr.EXPECT().RevertedTask(gomock.Any(), cloneTask.ID).Return(nil)
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		cloneTask.State = proto.TaskStateReverted
		return &cloneTask.TaskBase, nil
	})
	sch.scheduleTask()
	require.True(t, ctrl.Satisfied())

	task.State = proto.TaskStatePausing
	cloneTask = task
	sch = createScheduler(&cloneTask, false, taskMgr, ctrl)
	schExt = schmock.NewMockExtension(ctrl)
	sch.Extension = schExt
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		return &cloneTask.TaskBase, nil
	})
	taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), cloneTask.ID, cloneTask.Step).Return(map[proto.SubtaskState]int64{
		proto.SubtaskStatePending: 0,
		proto.SubtaskStateRunning: 0}, nil)
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), cloneTask.ID).DoAndReturn(func(_ context.Context, _ int64) (*proto.TaskBase, error) {
		cloneTask.State = proto.TaskStatePaused
		return &cloneTask.TaskBase, nil
	})
	taskMgr.EXPECT().PausedTask(gomock.Any(), cloneTask.ID).Return(nil)
	sch.scheduleTask()
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerRefreshTask(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)

	ctx := context.Background()
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    1,
			State: proto.TaskStateRunning,
			Step:  proto.StepOne,
		},
		Meta: []byte("aaa"),
	}
	schTask := task
	scheduler := NewBaseScheduler(ctx, &schTask, Param{taskMgr: taskMgr})

	// get task base error
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), task.ID).Return(nil, errors.New("get task err"))
	require.ErrorContains(t, scheduler.refreshTaskIfNeeded(), "get task err")
	require.True(t, ctrl.Satisfied())
	// state/step not changed, no need to refresh
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), task.ID).Return(&task.TaskBase, nil)
	require.NoError(t, scheduler.refreshTaskIfNeeded())
	require.Equal(t, *scheduler.getTaskClone(), task)
	require.True(t, ctrl.Satisfied())
	// get task by id failed
	tmpTask := task
	tmpTask.State = proto.TaskStateCancelling
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), task.ID).Return(&tmpTask.TaskBase, nil)
	taskMgr.EXPECT().GetTaskByID(gomock.Any(), task.ID).Return(nil, errors.New("get task by id err"))
	require.ErrorContains(t, scheduler.refreshTaskIfNeeded(), "get task by id err")
	require.Equal(t, *scheduler.getTaskClone(), task)
	require.True(t, ctrl.Satisfied())
	// state changed
	tmpTask = task
	tmpTask.State = proto.TaskStateCancelling
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), task.ID).Return(&tmpTask.TaskBase, nil)
	taskMgr.EXPECT().GetTaskByID(gomock.Any(), task.ID).Return(&tmpTask, nil)
	require.NoError(t, scheduler.refreshTaskIfNeeded())
	require.Equal(t, *scheduler.getTaskClone(), tmpTask)
	require.True(t, ctrl.Satisfied())
	// step changed
	scheduler.task.Store(&schTask) // revert
	tmpTask = task
	tmpTask.Step = proto.StepTwo
	taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), task.ID).Return(&tmpTask.TaskBase, nil)
	taskMgr.EXPECT().GetTaskByID(gomock.Any(), task.ID).Return(&tmpTask, nil)
	require.NoError(t, scheduler.refreshTaskIfNeeded())
	require.Equal(t, *scheduler.getTaskClone(), tmpTask)
	require.True(t, ctrl.Satisfied())
}

func TestSchedulerMaintainTaskFields(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	taskMgr := mock.NewMockTaskManager(ctrl)
	schExt := schmock.NewMockExtension(ctrl)
	schExt.EXPECT().GetNextStep(gomock.Any()).DoAndReturn(func(base *proto.TaskBase) proto.Step {
		switch base.Step {
		case proto.StepInit, proto.StepPrepared:
			return proto.StepOne
		default:
			return proto.StepDone
		}
	}).AnyTimes()
	schExt.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).Return([]string{":4000"}, nil).AnyTimes()

	ctx := context.Background()
	task := proto.Task{
		TaskBase: proto.TaskBase{
			ID:    1,
			State: proto.TaskStatePending,
			Step:  proto.StepInit,
		},
		Meta: []byte("aaa"),
	}
	schTask := task
	scheduler := NewBaseScheduler(ctx, &schTask, Param{
		taskMgr: taskMgr,
		nodeMgr: newNodeManager(":4000"),
		slotMgr: newSlotManager(),
	})
	scheduler.Extension = schExt

	runningTask := task
	runningTask.State = proto.TaskStateRunning

	t.Run("test onPausing", func(t *testing.T) {
		scheduler.task.Store(&schTask)

		taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().PausedTask(gomock.Any(), task.ID).Return(fmt.Errorf("pause err"))
		require.ErrorContains(t, scheduler.onPausing(), "pause err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		// pause task successfully
		taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().PausedTask(gomock.Any(), task.ID).Return(nil)
		require.NoError(t, scheduler.onPausing())
		tmpTask := task
		tmpTask.State = proto.TaskStatePaused
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test onResuming", func(t *testing.T) {
		scheduler.task.Store(&schTask)

		// finish resuming once paused subtasks are 0 even if running subtasks remain
		taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, gomock.Any()).Return(map[proto.SubtaskState]int64{
			proto.SubtaskStateRunning: 1,
		}, nil)
		taskMgr.EXPECT().ResumedTask(gomock.Any(), task.ID).Return(nil)
		require.NoError(t, scheduler.onResuming())
		tmpTask := task
		tmpTask.State = proto.TaskStateRunning
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())

		scheduler.task.Store(&schTask)
		taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().ResumedTask(gomock.Any(), task.ID).Return(fmt.Errorf("resume err"))
		require.ErrorContains(t, scheduler.onResuming(), "resume err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		// resume task successfully
		taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().ResumedTask(gomock.Any(), task.ID).Return(nil)
		require.NoError(t, scheduler.onResuming())
		tmpTask = task
		tmpTask.State = proto.TaskStateRunning
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test onReverting", func(t *testing.T) {
		scheduler.task.Store(&schTask)

		// paused subtasks must be drained before checking current step or calling OnDone/RevertedTask
		taskMgr.EXPECT().CancelPausedSubtasks(gomock.Any(), task.ID).Return(fmt.Errorf("cancel paused err"))
		require.ErrorContains(t, scheduler.onReverting(), "cancel paused err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		gomock.InOrder(
			taskMgr.EXPECT().CancelPausedSubtasks(gomock.Any(), task.ID).Return(nil),
			taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(nil, nil),
			schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(fmt.Errorf("on done err")),
		)
		require.ErrorContains(t, scheduler.onReverting(), "on done err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		gomock.InOrder(
			taskMgr.EXPECT().CancelPausedSubtasks(gomock.Any(), task.ID).Return(nil),
			taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(nil, nil),
			schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil),
			taskMgr.EXPECT().RevertedTask(gomock.Any(), task.ID).Return(fmt.Errorf("reverted err")),
		)
		require.ErrorContains(t, scheduler.onReverting(), "reverted err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		// revert task successfully
		gomock.InOrder(
			taskMgr.EXPECT().CancelPausedSubtasks(gomock.Any(), task.ID).Return(nil),
			taskMgr.EXPECT().GetSubtaskCntGroupByStates(gomock.Any(), task.ID, task.Step).Return(nil, nil),
			schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil),
			taskMgr.EXPECT().RevertedTask(gomock.Any(), task.ID).Return(nil),
		)
		require.NoError(t, scheduler.onReverting())
		tmpTask := task
		tmpTask.State = proto.TaskStateReverted
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test switch2NextStep", func(t *testing.T) {
		scheduler.task.Store(&schTask)

		// retryable plan error, nothing changes
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, errors.New("plan err"))
		schExt.EXPECT().IsRetryableErr(gomock.Any()).Return(true)
		require.ErrorContains(t, scheduler.switch2NextStep(), "plan err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())
		// non-retryable plan error, but failed to revert, task state unchanged
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, errors.New("plan err"))
		schExt.EXPECT().IsRetryableErr(gomock.Any()).Return(false)
		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, gomock.Any(), gomock.Any()).Return(fmt.Errorf("revert err"))
		require.ErrorContains(t, scheduler.switch2NextStep(), "revert err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())
		// non-retryable plan error, task state changed to reverting
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, fmt.Errorf("revert err"))
		schExt.EXPECT().IsRetryableErr(gomock.Any()).Return(false)
		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, gomock.Any(), gomock.Any()).Return(nil)
		require.NoError(t, scheduler.switch2NextStep())
		tmpTask := task
		tmpTask.State = proto.TaskStateReverting
		tmpTask.Error = fmt.Errorf("revert err")
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())

		// revert task back
		scheduler.task.Store(&schTask)

		// switch to next step, but update failed
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, nil)
		taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, fmt.Errorf("update err"))
		require.ErrorContains(t, scheduler.switch2NextStep(), "update err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())
		// switch to next step successfully
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, nil)
		taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().SwitchTaskStep(gomock.Any(), gomock.Any(), proto.TaskStateRunning, proto.StepOne, gomock.Any()).Return(nil)
		require.NoError(t, scheduler.switch2NextStep())
		tmpTask = task
		tmpTask.State = proto.TaskStateRunning
		tmpTask.Step = proto.StepOne
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())

		// task done, but update failed, task state unchanged. OnDone mutates the
		// task meta it is called with, and SucceedTask must receive that same
		// mutated meta so the framework persists it with the state transition.
		doneMeta := []byte(`{"summary":{"merge_temp_index_txn_kv_size":42}}`)
		schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ storage.TaskHandle, task *proto.Task) error {
				task.Meta = doneMeta
				return nil
			})
		taskMgr.EXPECT().SucceedTask(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, task *proto.Task) error {
				require.Equal(t, doneMeta, task.Meta)
				return fmt.Errorf("update err")
			})
		require.ErrorContains(t, scheduler.switch2NextStep(), "update err")
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		// task done successfully, task state changed
		schExt.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ storage.TaskHandle, task *proto.Task) error {
				task.Meta = doneMeta
				return nil
			})
		taskMgr.EXPECT().SucceedTask(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, task *proto.Task) error {
				require.Equal(t, doneMeta, task.Meta)
				return nil
			})
		require.NoError(t, scheduler.switch2NextStep())
		tmpTask.State = proto.TaskStateSucceed
		tmpTask.Step = proto.StepDone
		tmpTask.Meta = doneMeta
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
	})

	t.Run("test onPending prepare mode required", func(t *testing.T) {
		taskWithPrepare := task
		taskWithPrepare.ExtraParams.PrepareMode = proto.PrepareModeRequired
		scheduler.task.Store(&taskWithPrepare)
		scheduler.Extension = schExt

		schExt.EXPECT().OnPrepare(gomock.Any(), gomock.Any(), gomock.Any()).Return(errors.New("prepare err"))
		schExt.EXPECT().IsRetryableErr(gomock.Any()).Return(true)
		require.ErrorContains(t, scheduler.onPending(), "prepare err")
		require.Equal(t, taskWithPrepare, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())

		nonRetryableErr := errors.New("prepare fatal err")
		schExt.EXPECT().OnPrepare(gomock.Any(), gomock.Any(), gomock.Any()).Return(nonRetryableErr)
		schExt.EXPECT().IsRetryableErr(nonRetryableErr).Return(false)
		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, proto.TaskStatePending, nonRetryableErr).Return(fmt.Errorf("revert task err"))
		require.ErrorContains(t, scheduler.onPending(), "revert task err")
		require.Equal(t, taskWithPrepare, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())

		schExt.EXPECT().OnPrepare(gomock.Any(), gomock.Any(), gomock.Any()).Return(nonRetryableErr)
		schExt.EXPECT().IsRetryableErr(nonRetryableErr).Return(false)
		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, proto.TaskStatePending, nonRetryableErr).Return(nil)
		require.NoError(t, scheduler.onPending())
		taskWithPrepare.State = proto.TaskStateReverting
		taskWithPrepare.Error = nonRetryableErr
		require.Equal(t, taskWithPrepare, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())

		taskWithPrepare.State = proto.TaskStatePending
		taskWithPrepare.Error = nil
		scheduler.task.Store(&taskWithPrepare)

		schExt.EXPECT().OnPrepare(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ storage.TaskHandle, inTask *proto.Task) error {
				inTask.Meta = []byte(`{"prepare":"done"}`)
				inTask.RequiredSlots = 8
				inTask.MaxNodeCount = 6
				return nil
			})
		taskMgr.EXPECT().SwitchTaskStepAfterPrepare(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, inTask *proto.Task) (bool, error) {
				require.Equal(t, []byte(`{"prepare":"done"}`), inTask.Meta)
				require.Equal(t, 8, inTask.RequiredSlots)
				require.Equal(t, 6, inTask.MaxNodeCount)
				return true, nil
			})
		schExt.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, nil)
		taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil)
		taskMgr.EXPECT().SwitchTaskStep(gomock.Any(), gomock.Any(), proto.TaskStateRunning, proto.StepOne, gomock.Any()).Return(nil)
		require.NoError(t, scheduler.onPending())
		taskWithPrepare.State = proto.TaskStateRunning
		taskWithPrepare.Step = proto.StepOne
		taskWithPrepare.Meta = []byte(`{"prepare":"done"}`)
		taskWithPrepare.RequiredSlots = 8
		taskWithPrepare.MaxNodeCount = 6
		require.Equal(t, taskWithPrepare, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())

		taskWithPrepare.Step = proto.StepInit
		taskWithPrepare.Meta = []byte(`{"prepare":"init"}`)
		taskWithPrepare.RequiredSlots = task.RequiredSlots
		taskWithPrepare.MaxNodeCount = task.MaxNodeCount
		scheduler.task.Store(&taskWithPrepare)
		schExt.EXPECT().OnPrepare(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ storage.TaskHandle, inTask *proto.Task) error {
				inTask.Meta = []byte(`{"prepare":"done"}`)
				inTask.RequiredSlots = 8
				inTask.MaxNodeCount = 6
				return nil
			})
		taskMgr.EXPECT().SwitchTaskStepAfterPrepare(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, inTask *proto.Task) (bool, error) {
				require.Equal(t, []byte(`{"prepare":"done"}`), inTask.Meta)
				require.Equal(t, 8, inTask.RequiredSlots)
				require.Equal(t, 6, inTask.MaxNodeCount)
				return false, nil
			})
		require.NoError(t, scheduler.onPending())
		require.Equal(t, taskWithPrepare, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test revertTask", func(t *testing.T) {
		scheduler.task.Store(&schTask)

		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, gomock.Any(), gomock.Any()).Return(fmt.Errorf("revert err"))
		require.ErrorContains(t, scheduler.revertTask(fmt.Errorf("task err")), "revert err")
		require.Equal(t, *scheduler.getTaskClone(), task)
		require.True(t, ctrl.Satisfied())

		taskMgr.EXPECT().RevertTask(gomock.Any(), task.ID, gomock.Any(), gomock.Any()).Return(nil)
		require.NoError(t, scheduler.revertTask(fmt.Errorf("task err")))
		tmpTask := task
		tmpTask.State = proto.TaskStateReverting
		tmpTask.Error = fmt.Errorf("task err")
		require.Equal(t, *scheduler.getTaskClone(), tmpTask)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test on modifying, failed to update system table", func(t *testing.T) {
		taskBefore := runningTask
		taskBefore.State = proto.TaskStateModifying
		taskBefore.ModifyParam = proto.ModifyParam{
			PrevState: proto.TaskStateRunning,
			Modifications: []proto.Modification{
				{Type: proto.ModifyRequiredSlots, To: 123},
			},
		}
		scheduler.task.Store(&taskBefore)
		taskMgr.EXPECT().ModifiedTask(gomock.Any(), gomock.Any()).Return(fmt.Errorf("modify err"))
		recreateScheduler, err := scheduler.onModifying()
		require.ErrorContains(t, err, "modify err")
		require.False(t, recreateScheduler)
		require.Equal(t, taskBefore, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test on modifying required slots, success", func(t *testing.T) {
		taskBefore := runningTask
		taskBefore.State = proto.TaskStateModifying
		taskBefore.ModifyParam = proto.ModifyParam{
			PrevState: proto.TaskStateRunning,
			Modifications: []proto.Modification{
				{Type: proto.ModifyRequiredSlots, To: 123},
			},
		}
		scheduler.task.Store(&taskBefore)
		taskMgr.EXPECT().ModifiedTask(gomock.Any(), gomock.Any()).Return(nil)
		recreateScheduler, err := scheduler.onModifying()
		require.NoError(t, err)
		require.True(t, recreateScheduler)
		expectedTask := runningTask
		expectedTask.RequiredSlots = 123
		require.Equal(t, expectedTask, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test on modifying task meta, failed to get new meta", func(t *testing.T) {
		taskBefore := runningTask
		taskBefore.State = proto.TaskStateModifying
		taskBefore.ModifyParam = proto.ModifyParam{
			PrevState: proto.TaskStateRunning,
			Modifications: []proto.Modification{
				{Type: proto.ModifyMaxWriteSpeed, To: 11111},
			},
		}
		scheduler.task.Store(&taskBefore)
		schExt.EXPECT().ModifyMeta(gomock.Any(), gomock.Any()).Return(nil, fmt.Errorf("modify meta err"))
		recreateScheduler, err := scheduler.onModifying()
		require.ErrorContains(t, err, "modify meta err")
		require.False(t, recreateScheduler)
		require.Equal(t, taskBefore, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())
	})

	t.Run("test on modifying required slots and task meta, success", func(t *testing.T) {
		taskBefore := runningTask
		taskBefore.State = proto.TaskStateModifying
		taskBefore.ModifyParam = proto.ModifyParam{
			PrevState: proto.TaskStateRunning,
			Modifications: []proto.Modification{
				{Type: proto.ModifyRequiredSlots, To: 123},
				{Type: proto.ModifyMaxWriteSpeed, To: 11111},
			},
		}
		scheduler.task.Store(&taskBefore)
		schExt.EXPECT().ModifyMeta(gomock.Any(), gomock.Any()).Return([]byte("max-11111"), nil)
		taskMgr.EXPECT().ModifiedTask(gomock.Any(), gomock.Any()).Return(nil)
		recreateScheduler, err := scheduler.onModifying()
		require.NoError(t, err)
		require.True(t, recreateScheduler)
		expectedTask := runningTask
		expectedTask.RequiredSlots = 123
		expectedTask.Meta = []byte("max-11111")
		require.Equal(t, expectedTask, *scheduler.GetTask())
		require.True(t, ctrl.Satisfied())
	})
}

func TestOnTaskFinished(t *testing.T) {
	bak := dxfmetric.FinishedTaskCounter
	t.Cleanup(func() {
		dxfmetric.FinishedTaskCounter = bak
	})
	dxfmetric.FinishedTaskCounter = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test"}, []string{"state"})
	collectMetricsFn := func() map[string]int {
		var ch = make(chan prometheus.Metric)
		items := make([]*dto.Metric, 0)
		var wg tidbutil.WaitGroupWrapper
		wg.Run(func() {
			for m := range ch {
				dm := &dto.Metric{}
				require.NoError(t, m.Write(dm))
				items = append(items, dm)
			}
		})
		dxfmetric.FinishedTaskCounter.Collect(ch)
		close(ch)
		wg.Wait()
		values := make(map[string]int)
		for _, it := range items {
			values[*it.GetLabel()[0].Value] = int(it.GetCounter().GetValue())
		}
		return values
	}
	onTaskFinished(proto.TaskStateSucceed, nil)
	require.EqualValues(t, map[string]int{metricStateAll: 1, "succeed": 1}, collectMetricsFn())
	onTaskFinished(proto.TaskStateReverted, nil)
	require.EqualValues(t, map[string]int{metricStateAll: 2, "succeed": 1, "failed": 1}, collectMetricsFn())
	onTaskFinished(proto.TaskStateReverted, errors.New("some err"))
	require.EqualValues(t, map[string]int{metricStateAll: 3, "succeed": 1, "failed": 2}, collectMetricsFn())
	onTaskFinished(proto.TaskStateReverted, errors.New(storage.TaskCancelMessage))
	require.EqualValues(t, map[string]int{metricStateAll: 4, "succeed": 1, "failed": 2, "cancelled": 1}, collectMetricsFn())
	onTaskFinished(proto.TaskStateFailed, errors.New("some err"))
	require.EqualValues(t, map[string]int{metricStateAll: 5, "succeed": 1, "failed": 3, "cancelled": 1}, collectMetricsFn())
	valueConversionErr := "[Lightning:Restore:ErrEncodeKV]when encoding 1-th data row in this chunk: " +
		"encode kv error in file orderlab/orderlab.shipment_events.000000000.csv.gz:0 at offset 0: " +
		"Value conversion failed for column 'event_id'. Expected type: bigint, received value: ?. " +
		"Reason: [types:1292]Truncated incorrect DOUBLE value: '?'."
	onTaskFinished(proto.TaskStateReverted, errors.New(valueConversionErr))
	require.EqualValues(t, map[string]int{
		metricStateAll: 6, "succeed": 1, "failed": 3, "cancelled": 1, "data-error": 1,
	}, collectMetricsFn())
	datetimeConversionErr := "[Lightning:Restore:ErrEncodeKV]when encoding 1-th data row in this chunk: " +
		"encode kv error in file orderlab/orderlab.shipment_events.000000000.csv.gz:0 at offset 0: " +
		"Value conversion failed for column 'created_at'. Expected type: datetime, received value: invalid. " +
		"Reason: [types:1292]Incorrect datetime value: 'invalid' for column 'created_at' at row 1."
	onTaskFinished(proto.TaskStateReverted, errors.New(datetimeConversionErr))
	require.EqualValues(t, map[string]int{
		metricStateAll: 7, "succeed": 1, "failed": 3, "cancelled": 1, "data-error": 2,
	}, collectMetricsFn())
	roundTripImportCastErr := func(column, columnType, value, reason string) error {
		castErr := common.ErrCastValue.FastGenByArgs(column, columnType, value, reason)
		encodeErr := common.ErrEncodeKV.Wrap(castErr).FastGenByArgs("data.csv", 0)
		serializedErr := errors.Normalize(errors.GetErrStackMsg(encodeErr),
			errors.RFCCodeText(string(common.ErrEncodeKV.RFCCode())),
			errors.MySQLErrorCode(int(common.ErrEncodeKV.Code())))
		errBytes, err := serializedErr.MarshalJSON()
		require.NoError(t, err)
		restoredErr := errors.Normalize("")
		require.NoError(t, restoredErr.UnmarshalJSON(errBytes))
		return restoredErr
	}
	dataTooLongErr := roundTripImportCastErr("name", "varchar(3)", "abcd",
		"[types:1406]Data Too Long, field len 3, data len 4")
	require.NotContains(t, dataTooLongErr.Error(), "ErrCastValue")
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted, dataTooLongErr))
	notNullErr := roundTripImportCastErr("name", "varchar(10)", "NULL",
		"[table:1048]Column 'name' cannot be null")
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted, notNullErr))
	checkConstraintErr := "[Lightning:Restore:ErrEncodeKV]when encoding 1-th data row in this chunk: " +
		"encode kv error in file data.csv:0 at offset 0: " +
		"Check constraint 'positive_id' is violated."
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted, errors.New(checkConstraintErr)))
	noPartitionErr := "[Lightning:Restore:ErrEncodeKV]when encoding 1-th data row in this chunk: " +
		"encode kv error in file data.csv:0 at offset 0: " +
		"Table has no partition for value 42"
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted, errors.New(noPartitionErr)))
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted,
		errors.New("[executor:8167]Duplicate key conflict found. Please resolve conflicts in the input dataset")))
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted,
		errors.New("[Lightning:Restore:ErrFoundDataConflictRecords]found data conflict records in table t")))
	require.Equal(t, "data-error", getMetricState(proto.TaskStateReverted,
		errors.New("[Lightning:Restore:ErrFoundIndexConflictRecords]found index conflict records in table t")))
	parseErr := "[Lightning:Restore:ErrEncodeKV]encode kv error in file data.csv:0 at offset 0: " +
		"column count mismatch, expected 3, got 2"
	require.Equal(t, proto.TaskStateFailed.String(), getMetricState(proto.TaskStateReverted, errors.New(parseErr)))
	require.Equal(t, proto.TaskStateFailed.String(), getMetricState(proto.TaskStateReverted,
		errors.New("Value conversion failed for column 'name'")))
	onTaskFinished(proto.TaskStateReverted, errors.New("[kv:1062]Duplicate entry '1' for key 't.idx'"))
	require.EqualValues(t, map[string]int{
		metricStateAll: 8, "succeed": 1, "failed": 3, "cancelled": 1, "data-error": 3,
	}, collectMetricsFn())
	// noop for non-finished state.
	onTaskFinished(proto.TaskStateRunning, nil)
	require.EqualValues(t, map[string]int{
		metricStateAll: 8, "succeed": 1, "failed": 3, "cancelled": 1, "data-error": 3,
	}, collectMetricsFn())
}

func TestDXFTaskConcurrencyLimit(t *testing.T) {
	ctrl := gomock.NewController(t)
	taskMgr := mock.NewMockTaskManager(ctrl)
	mgr := NewManager(context.Background(), &storeWithKS{}, taskMgr, "owner", proto.NodeResourceForTest)
	expectRuntimeFromNewSession(ctrl, taskMgr, newRuntimeWithStore(t, ctrl, mgr.store))
	defer mgr.Stop()
	defer RegisterSchedulerFactory(proto.ImportInto, getSchedulerFactory(proto.ImportInto))

	nodes := make([]proto.ManagedNode, 16)
	for i := range nodes {
		nodes[i] = proto.ManagedNode{ID: fmt.Sprintf("node-%d", i), CPUCount: 64}
	}
	mgr.nodeMgr.nodes.Store(&nodes)
	mgr.slotMgr.updateCapacity(64)
	taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil).AnyTimes()
	RegisterSchedulerFactory(proto.ImportInto, func(ctx context.Context, task *proto.Task, _ Param) Scheduler {
		sch := mock.NewMockScheduler(ctrl)
		sch.EXPECT().GetTask().Return(task).AnyTimes()
		sch.EXPECT().Init().Return(nil)
		sch.EXPECT().ScheduleTask().Do(func() { <-ctx.Done() })
		sch.EXPECT().Close()
		return sch
	})
	tasks := make([]*proto.TaskBase, 0, 65)
	for i := 1; i <= 65; i++ {
		task := &proto.TaskBase{ID: int64(i), Type: proto.ImportInto, State: proto.TaskStatePending, RequiredSlots: 16}
		tasks = append(tasks, task)
		if i <= 64 {
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), task.ID).Return(&proto.Task{TaskBase: *task}, nil)
		}
	}
	require.NoError(t, mgr.startSchedulers(tasks))
	require.Equal(t, 16, mgr.getSchedulerCount())
	defer vardef.DXFTaskConcurrencyLimit.Store(vardef.DXFTaskConcurrencyLimit.Swap(64))
	taskMgr.EXPECT().GetTopUnfinishedTasks(gomock.Any()).Return(tasks, nil)
	pending, err := mgr.getSchedulableTasks(mgr.ctx)
	require.NoError(t, err)
	require.Len(t, pending, 49)
	require.NoError(t, mgr.startSchedulers(pending))
	require.Equal(t, 64, mgr.getSchedulerCount())
	vardef.DXFTaskConcurrencyLimit.Store(0)
	taskMgr.EXPECT().GetTopNoNeedResourceTasks(gomock.Any()).Return(nil, nil)
	_, err = mgr.getSchedulableTasks(mgr.ctx)
	require.NoError(t, err)
	require.Equal(t, 64, mgr.getSchedulerCount())
}

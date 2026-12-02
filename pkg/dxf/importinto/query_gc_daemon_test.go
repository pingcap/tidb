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

package importinto

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/mock/gomock"
)

type nonPDStorage struct {
	kv.Storage
}

func TestQueryGCDaemonFilter(t *testing.T) {
	daemon := newQueryGCBarrierDaemon(scheduler.OwnerDaemonParam{})
	if kerneltype.IsNextGen() {
		require.NotNil(t, daemon)
	} else {
		require.Nil(t, daemon)
	}

	for _, tc := range []struct {
		name           string
		taskType       proto.TaskType
		state          proto.TaskState
		step           proto.Step
		freshState     proto.TaskState
		freshStep      proto.Step
		fetch, missing bool
	}{
		{"queued", proto.ImportInto, proto.TaskStatePending, proto.StepInit, proto.TaskStatePending, proto.StepInit, true, false},
		{"prepared", proto.ImportInto, proto.TaskStatePending, proto.StepPrepared, proto.TaskStatePending, proto.StepPrepared, true, false},
		{"paused", proto.ImportInto, proto.TaskStatePaused, proto.ImportStepQuery, proto.TaskStatePaused, proto.ImportStepQuery, true, false},
		{"finished", proto.ImportInto, proto.TaskStateSucceed, proto.ImportStepQuery, proto.TaskStateSucceed, proto.ImportStepQuery, false, false},
		{"later step", proto.ImportInto, proto.TaskStateRunning, proto.ImportStepMergeSort, proto.TaskStateRunning, proto.ImportStepMergeSort, false, false},
		{"other type", proto.TaskTypeExample, proto.TaskStatePending, proto.StepInit, proto.TaskStatePending, proto.StepInit, false, false},
		{"disappeared", proto.ImportInto, proto.TaskStatePending, proto.StepInit, proto.TaskStatePending, proto.StepInit, true, true},
		{"finished before refetch", proto.ImportInto, proto.TaskStateRunning, proto.ImportStepQuery, proto.TaskStateSucceed, proto.ImportStepQuery, true, false},
		{"advanced before refetch", proto.ImportInto, proto.TaskStateRunning, proto.ImportStepQuery, proto.TaskStateRunning, proto.ImportStepMergeSort, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taskMgr := mock.NewMockTaskManager(gomock.NewController(t))
			basic := proto.TaskBase{ID: 1, Type: tc.taskType, State: tc.state, Step: tc.step}
			taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{&basic}, nil)
			if tc.fetch {
				if tc.missing {
					taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(nil, storage.ErrTaskNotFound)
				} else {
					fresh := basic
					fresh.State = tc.freshState
					fresh.Step = tc.freshStep
					taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(&proto.Task{TaskBase: fresh, Meta: []byte("{}")}, nil)
				}
			}
			d := &queryGCBarrierDaemon{param: scheduler.OwnerDaemonParam{TaskManager: taskMgr}}
			require.NoError(t, d.runOnce(context.Background()))
		})
	}
}

func TestQueryGCBarrierDaemonSetsBarrier(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()

	ctx := context.Background()
	ksID := uint32(store.GetCodec().GetKeyspaceID())
	pdCli := store.(kv.StorageWithPD).GetPDClient()
	gcStates := pdCli.GetGCStatesClient(ksID)
	ctl := pdCli.GetGCInternalController(ksID)
	barriers := func() []string {
		state, err := gcStates.GetGCState(ctx, pdgc.ExcludeGCBarriers(false))
		require.NoError(t, err)
		bs, err := state.GetGCBarriers()
		require.NoError(t, err)
		ids := make([]string, 0, len(bs))
		for _, b := range bs {
			ids = append(ids, b.BarrierID)
		}
		return ids
	}

	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)

	runForQuery := func(query *importer.QuerySource, step proto.Step) {
		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		bs, err := (&LogicalPlan{Plan: importer.Plan{QuerySource: query}}).ToTaskMeta()
		require.NoError(t, err)
		basic := proto.TaskBase{
			ID:       1,
			Type:     proto.ImportInto,
			State:    proto.TaskStateRunning,
			Step:     step,
			Keyspace: store.GetKeyspace(),
		}
		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{&basic}, nil)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(&proto.Task{TaskBase: basic, Meta: bs}, nil)
		d := &queryGCBarrierDaemon{
			param: scheduler.OwnerDaemonParam{
				Store:       store,
				TaskManager: taskMgr,
			},
			ksIDs: make(map[string]uint32),
		}
		require.NoError(t, d.runOnce(ctx))
	}

	runForQuery(nil, proto.StepInit)
	runForQuery(&importer.QuerySource{}, proto.ImportStepQuery)
	require.Empty(t, barriers())

	runForQuery(&importer.QuerySource{ReadTS: ver.Ver}, proto.ImportStepQuery)
	require.Equal(t, []string{queryGCBarrierID(ver.Ver)}, barriers())
	res, err := ctl.AdvanceTxnSafePoint(ctx, ver.Ver+100)
	require.NoError(t, err)
	require.Equal(t, ver.Ver, res.NewTxnSafePoint)

	d := &queryGCBarrierDaemon{param: scheduler.OwnerDaemonParam{Store: nonPDStorage{}}}
	require.ErrorContains(t, d.setGCBarrier(ctx, "", ver.Ver), "GC barrier requires a storage with PD")
}

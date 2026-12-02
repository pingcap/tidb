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

	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestQueryGCWorker(t *testing.T) {
	for _, tc := range []struct {
		name           string
		taskType       proto.TaskType
		state          proto.TaskState
		step           proto.Step
		fetch, missing bool
	}{
		{"queued", proto.ImportInto, proto.TaskStatePending, proto.StepInit, true, false},
		{"paused", proto.ImportInto, proto.TaskStatePaused, proto.ImportStepQuery, true, false},
		{"finished", proto.ImportInto, proto.TaskStateSucceed, proto.ImportStepQuery, false, false},
		{"later step", proto.ImportInto, proto.TaskStateRunning, proto.ImportStepMergeSort, false, false},
		{"other type", proto.TaskTypeExample, proto.TaskStatePending, proto.StepInit, false, false},
		{"disappeared", proto.ImportInto, proto.TaskStatePending, proto.StepInit, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taskMgr := mock.NewMockTaskManager(gomock.NewController(t))
			basic := proto.TaskBase{ID: 1, Type: tc.taskType, State: tc.state, Step: tc.step}
			taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{&basic}, nil)
			if tc.fetch {
				if tc.missing {
					taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(nil, storage.ErrTaskNotFound)
				} else {
					taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(&proto.Task{TaskBase: basic, Meta: []byte("{}")}, nil)
				}
			}
			worker := &QueryGCBarrierKeeper{taskMgr: taskMgr}
			require.NoError(t, worker.runOnce(context.Background()))
		})
	}
}

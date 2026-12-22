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

package importinto

import (
	"context"
	"testing"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type StoreWithKS struct {
	kv.Storage
	ks string
}

func (s *StoreWithKS) GetKeyspace() string {
	return s.ks
}

func TestImportTaskExecutor(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()
	param := taskexecutor.NewParamForTest(nil, nil, nil, ":4000")
	param.TaskRuntime = newMockRuntime(ctrl, &StoreWithKS{}, nil)
	executor := NewImportExecutor(
		ctx,
		&proto.Task{
			TaskBase: proto.TaskBase{ID: 1},
		},
		param,
	).(*importExecutor)

	require.NotNil(t, executor.BaseTaskExecutor.Extension)
	require.True(t, executor.IsIdempotent(&proto.Subtask{}))

	taskMeta := []byte(`{"Plan":{"TableInfo":{}}}`)
	for _, step := range []proto.Step{
		proto.ImportStepImport,
		proto.ImportStepEncodeAndSort,
		proto.ImportStepQuery,
		proto.ImportStepMergeSort,
		proto.ImportStepWriteAndIngest,
		proto.ImportStepPostProcess,
		proto.ImportStepCollectConflicts,
		proto.ImportStepConflictResolution,
	} {
		exe, err := executor.GetStepExecutor(&proto.Task{TaskBase: proto.TaskBase{Step: step}, Meta: taskMeta})
		require.NoError(t, err)
		require.NotNil(t, exe)
		switch step {
		case proto.ImportStepImport, proto.ImportStepEncodeAndSort, proto.ImportStepQuery:
			stepExecutor, ok := exe.(*importStepExecutor)
			require.True(t, ok)
			require.Same(t, param.TaskRuntime, stepExecutor.queryRuntime)
		}
	}
	_, err := executor.GetStepExecutor(&proto.Task{TaskBase: proto.TaskBase{Step: proto.StepInit}, Meta: taskMeta})
	require.Error(t, err)
	_, err = executor.GetStepExecutor(&proto.Task{TaskBase: proto.TaskBase{Step: proto.ImportStepImport}, Meta: []byte("")})
	require.Error(t, err)
}

func TestImportTaskExecutorUsesTaskRuntimeStoreWithoutExtraLookup(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := context.Background()
	taskStore := &StoreWithKS{ks: "task_ks"}
	param := taskexecutor.NewParamForTest(nil, nil, nil, ":4000")
	param.TaskRuntime = newMockRuntime(ctrl, taskStore, nil)
	executor := NewImportExecutor(
		ctx,
		&proto.Task{
			TaskBase: proto.TaskBase{ID: 2},
		},
		param,
	).(*importExecutor)

	taskMeta := []byte(`{"Plan":{"TableInfo":{}}}`)
	stepExecutor, err := executor.GetStepExecutor(&proto.Task{
		TaskBase: proto.TaskBase{
			ID:       2,
			Step:     proto.ImportStepImport,
			Keyspace: "another_ks",
		},
		Meta: taskMeta,
	})
	require.NoError(t, err)
	require.Same(t, taskStore, stepExecutor.(*importStepExecutor).store)
}

func TestGetOnDupForKVGroup(t *testing.T) {
	t.Run("data-kv-group", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(nil, globalsort.DataKVGroup, importer.OnDupKeyModeCapture)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyRecord, onDup)
	})
	t.Run("data-kv-group-error", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(nil, globalsort.DataKVGroup, importer.OnDupKeyModeError)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyError, onDup)
	})

	indicesGenKV := map[int64]importer.GenKVIndex{
		1: {Unique: true},
		2: {Unique: false},
	}

	t.Run("unique-index", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(indicesGenKV, globalsort.IndexID2KVGroup(1), importer.OnDupKeyModeCapture)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyRecord, onDup)
	})
	t.Run("unique-index-error", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(indicesGenKV, globalsort.IndexID2KVGroup(1), importer.OnDupKeyModeError)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyError, onDup)
	})

	t.Run("non-unique-index", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(indicesGenKV, globalsort.IndexID2KVGroup(2), importer.OnDupKeyModeCapture)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyRemove, onDup)

		onDup, err = getOnDupForKVGroup(indicesGenKV, globalsort.IndexID2KVGroup(2), importer.OnDupKeyModeError)
		require.NoError(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyError, onDup)
	})

	t.Run("unknown-index", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(indicesGenKV, globalsort.IndexID2KVGroup(3), importer.OnDupKeyModeCapture)
		require.Error(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyIgnore, onDup)
		require.ErrorContains(t, err, "unknown index 3")
	})

	t.Run("invalid-kv-group", func(t *testing.T) {
		onDup, err := getOnDupForKVGroup(indicesGenKV, "not-a-number", importer.OnDupKeyModeCapture)
		require.Error(t, err)
		require.Equal(t, engineapi.OnDuplicateKeyIgnore, onDup)
	})
}

func TestNormalizeSubtaskErr(t *testing.T) {
	dupErr := errors.Normalize(
		"found duplicate key '%s', value '%s'",
		errors.RFCCodeText("Lightning:Restore:ErrFoundDuplicateKey"),
	).FastGenByArgs([]byte{0x80, 0x81}, []byte{0x01})

	t.Run("duplicate-key-always-converted", func(t *testing.T) {
		err := normalizeSubtaskErr(dupErr)
		require.ErrorContains(t, err, "[executor:8167]")
		require.NotContains(t, err.Error(), "found duplicate key")
		require.NotContains(t, err.Error(), "\\x80")
	})

	t.Run("wrapped-duplicate-key", func(t *testing.T) {
		err := normalizeSubtaskErr(errors.Trace(dupErr))
		require.ErrorContains(t, err, "[executor:8167]")
	})

	t.Run("other-error-not-converted", func(t *testing.T) {
		otherErr := errors.New("some other error")
		err := normalizeSubtaskErr(otherErr)
		require.Equal(t, otherErr, err)
	})
}

func TestImportExecutorInitRetry(t *testing.T) {
	pool := util.NewSessionPool(1, func() (pools.Resource, error) {
		return nil, context.DeadlineExceeded
	}, nil, nil, nil)
	defer pool.Close()
	param := taskexecutor.NewParamForTest(nil, nil, nil, ":4000")
	param.TaskRuntime = newMockRuntime(gomock.NewController(t), &StoreWithKS{ks: "target"}, pool)
	for _, ks := range []string{"target", "other"} {
		task := &proto.Task{TaskBase: proto.TaskBase{ID: 1, Keyspace: ks}}
		exec := NewImportExecutor(t.Context(), task, param)
		err := exec.Init(t.Context())
		exec.Close()
		if ks == "target" {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorIs(t, err, dxfutil.ErrTaskSessionUnavailable)
			require.True(t, exec.IsRetryableError(err))
		} else {
			require.ErrorContains(t, err, "keyspace mismatch")
			require.NotErrorIs(t, err, dxfutil.ErrTaskSessionUnavailable)
			require.False(t, exec.IsRetryableError(err))
		}
	}
}

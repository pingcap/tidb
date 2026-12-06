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

package ddl

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/mock"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/mock/gomock"
)

func reduceIntervals(t testing.TB) {
	loopRetryIntBak := schedulerLoopRetryInterval
	schedulerLoopRetryInterval = 10 * time.Millisecond
	t.Cleanup(func() {
		schedulerLoopRetryInterval = loopRetryIntBak
	})
}

func TestMustReloadSchemas(t *testing.T) {
	reduceIntervals(t)
	assertReady := func(t *testing.T, ch <-chan struct{}, expected bool) {
		t.Helper()
		select {
		case <-ch:
			require.True(t, expected)
		default:
			require.False(t, expected)
		}
	}
	newScheduler := func(t *testing.T) (*jobScheduler, *mock.MockSchemaLoader, context.CancelFunc) {
		ctrl := gomock.NewController(t)
		loader := mock.NewMockSchemaLoader(ctrl)
		ctx, cancel := context.WithCancel(context.Background())
		return &jobScheduler{
			schCtx:                        ctx,
			schemaLoader:                  loader,
			storageClassTransitionReadyCh: make(chan struct{}),
		}, loader, cancel
	}

	t.Run("direct success", func(t *testing.T) {
		sch, loader, cancel := newScheduler(t)
		defer cancel()
		loader.EXPECT().Reload().Return(nil)
		sch.mustReloadSchemas()
		assertReady(t, sch.storageClassTransitionReadyCh, true)
	})

	t.Run("success after retry", func(t *testing.T) {
		sch, loader, cancel := newScheduler(t)
		defer cancel()
		loader.EXPECT().Reload().Return(errors.New("mock err"))
		loader.EXPECT().Reload().Return(nil)
		sch.mustReloadSchemas()
		assertReady(t, sch.storageClassTransitionReadyCh, true)
	})

	t.Run("cancelled reload does not make poller ready", func(t *testing.T) {
		sch, loader, cancel := newScheduler(t)
		loader.EXPECT().Reload().DoAndReturn(func() error {
			cancel()
			return errors.New("mock err")
		})
		sch.mustReloadSchemas()
		assertReady(t, sch.storageClassTransitionReadyCh, false)
	})
}

type flakyStateSyncer struct {
	serverstate.Syncer
	ch        chan clientv3.WatchResponse
	upgrading bool
	failGet   bool
}

func (s *flakyStateSyncer) WatchChan() clientv3.WatchChan {
	return s.ch
}

func (s *flakyStateSyncer) IsUpgradingState() bool {
	return s.upgrading
}

func (s *flakyStateSyncer) GetGlobalState(context.Context) (*serverstate.StateInfo, error) {
	if s.failGet {
		return nil, errors.New("mock get global state err")
	}
	s.upgrading = false
	return serverstate.NewStateInfo(serverstate.StateNormalRunning), nil
}

func TestCheckAndUpdateClusterStateRetryAfterFailedRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerMgr := owner.NewMockManager(ctx, "1", nil, "/owner/key")
	defer ownerMgr.Close()
	syncer := &flakyStateSyncer{ch: make(chan clientv3.WatchResponse, 1), upgrading: true, failGet: true}
	sch := &jobScheduler{
		schCtx: ctx,
		ddlCtx: &ddlCtx{ctx: ctx, ownerManager: ownerMgr, serverStateSyncer: syncer},
	}

	// the state changes to normal running, but the read after the watch event fails.
	syncer.ch <- clientv3.WatchResponse{}
	require.Error(t, sch.checkAndUpdateClusterState(false))
	require.True(t, syncer.IsUpgradingState())

	// no new watch event, the next check must still refresh the state.
	syncer.failGet = false
	require.NoError(t, sch.checkAndUpdateClusterState(false))
	require.False(t, syncer.IsUpgradingState())
}

func TestUnSyncedJobTracker(t *testing.T) {
	jt := newUnSyncedJobTracker()
	jt.addUnSynced(1)
	require.True(t, jt.isUnSynced(1))
	jt.removeUnSynced(1)
	require.False(t, jt.isUnSynced(1))
}

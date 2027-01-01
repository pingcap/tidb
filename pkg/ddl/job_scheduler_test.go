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
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/mock"
	"github.com/pingcap/tidb/pkg/ddl/schemaver"
	"github.com/pingcap/tidb/pkg/ddl/serverstate"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/ddl/systable"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/owner"
	"github.com/pingcap/tidb/pkg/util"
	utilmock "github.com/pingcap/tidb/pkg/util/mock"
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

func TestJobSchedulerCleanJobEtcdKeys(t *testing.T) {
	// JobState values are contiguous. String returns "none" for unknown states.
	for state := model.JobStateNone; state == model.JobStateNone || state.String() != "none"; state++ {
		switch state {
		case model.JobStateSynced, model.JobStateRollbackDone, model.JobStateCancelled:
			require.True(t, shouldCleanJobEtcdKeys(state), state.String())
		case model.JobStateNone, model.JobStateRunning, model.JobStateRollingback, model.JobStateDone,
			model.JobStateCancelling, model.JobStateQueueing, model.JobStatePaused, model.JobStatePausing:
			require.False(t, shouldCleanJobEtcdKeys(state), state.String())
		default:
			t.Fatalf("classify job state %d (%s) for etcd cleanup", state, state)
		}
	}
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
	ch         chan clientv3.WatchResponse
	upgrading  atomic.Bool
	getState   func() (*serverstate.StateInfo, error)
	rewatchCnt int
}

func (s *flakyStateSyncer) WatchChan() clientv3.WatchChan {
	return s.ch
}

func (s *flakyStateSyncer) Rewatch(context.Context) {
	s.rewatchCnt++
	// same as the etcd syncer, it's nil until the new watch is active.
	s.ch = nil
}

func (s *flakyStateSyncer) IsUpgradingState() bool {
	return s.upgrading.Load()
}

func (s *flakyStateSyncer) GetGlobalState(context.Context) (*serverstate.StateInfo, error) {
	state, err := s.getState()
	if err != nil {
		return nil, err
	}
	s.upgrading.Store(state.State == serverstate.StateUpgrading)
	return state, nil
}

// newStateTestScheduler creates a scheduler which only refreshes the cluster state.
func newStateTestScheduler(ctx context.Context, t *testing.T, ownerMgr owner.Manager, syncer serverstate.Syncer) *jobScheduler {
	loader := mock.NewMockSchemaLoader(gomock.NewController(t))
	loader.EXPECT().Reload().Return(nil)
	sessPool := pools.NewResourcePool(func() (pools.Resource, error) {
		return utilmock.NewContext(), nil
	}, 1, 1, 0)
	t.Cleanup(sessPool.Close)
	// no worker is available, so the scheduler doesn't load jobs.
	newExhaustedPool := func(tp jobType) *workerPool {
		resPool := pools.NewResourcePool(func() (pools.Resource, error) {
			return &worker{}, nil
		}, 1, 1, 0)
		_, err := resPool.TryGet()
		require.NoError(t, err)
		return newDDLWorkerPool(resPool, tp)
	}
	return &jobScheduler{
		schCtx:               ctx,
		schemaLoader:         loader,
		sessPool:             sess.NewSessionPool(sessPool),
		generalDDLWorkerPool: newExhaustedPool(jobTypeGeneral),
		reorgWorkerPool:      newExhaustedPool(jobTypeReorg),
		ddlCtx:               &ddlCtx{ctx: ctx, ownerManager: ownerMgr, serverStateSyncer: syncer},
	}
}

func TestCheckAndUpdateClusterStateRetryAfterFailedRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerMgr := owner.NewMockManager(ctx, "1", nil, "/owner/key")
	defer ownerMgr.Close()
	syncer := &flakyStateSyncer{ch: make(chan clientv3.WatchResponse, 1)}
	syncer.upgrading.Store(true)
	getCnt := 0
	syncer.getState = func() (*serverstate.StateInfo, error) {
		getCnt++
		switch getCnt {
		case 1:
			// the state changes to normal running after the initial read.
			syncer.ch <- clientv3.WatchResponse{}
			return serverstate.NewStateInfo(serverstate.StateUpgrading), nil
		case 2:
			return nil, errors.New("mock get global state err")
		default:
			return serverstate.NewStateInfo(serverstate.StateNormalRunning), nil
		}
	}

	sch := newStateTestScheduler(ctx, t, ownerMgr, syncer)
	var wg util.WaitGroupWrapper
	wg.Run(func() {
		_ = sch.schedule()
	})
	defer wg.Wait()
	defer cancel()
	// the read after the watch event fails and no new watch event arrives, the
	// scheduler must still refresh the state.
	require.Eventually(t, func() bool {
		return !syncer.IsUpgradingState()
	}, 5*time.Second, 10*time.Millisecond)
}

func TestCheckAndUpdateClusterStateRewatchOnError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerMgr := owner.NewMockManager(ctx, "1", nil, "/owner/key")
	defer ownerMgr.Close()
	syncer := &flakyStateSyncer{
		ch: make(chan clientv3.WatchResponse, 1),
		getState: func() (*serverstate.StateInfo, error) {
			return serverstate.NewStateInfo(serverstate.StateNormalRunning), nil
		},
	}
	sch := &jobScheduler{
		schCtx: ctx,
		ddlCtx: &ddlCtx{ctx: ctx, ownerManager: ownerMgr, serverStateSyncer: syncer},
	}

	syncer.ch <- clientv3.WatchResponse{}
	needUpdate, err := sch.checkAndUpdateClusterState(false)
	require.NoError(t, err)
	require.False(t, needUpdate)
	require.Equal(t, 0, syncer.rewatchCnt)

	syncer.ch <- clientv3.WatchResponse{Canceled: true, CompactRevision: 1}
	needUpdate, err = sch.checkAndUpdateClusterState(false)
	require.NoError(t, err)
	require.True(t, needUpdate)
	require.Equal(t, 1, syncer.rewatchCnt)

	// the new watch is still not active.
	needUpdate, err = sch.checkAndUpdateClusterState(needUpdate)
	require.NoError(t, err)
	require.True(t, needUpdate)

	syncer.ch = make(chan clientv3.WatchResponse, 1)
	needUpdate, err = sch.checkAndUpdateClusterState(needUpdate)
	require.NoError(t, err)
	require.False(t, needUpdate)
	require.Equal(t, 1, syncer.rewatchCnt)
}

func TestCheckAndUpdateClusterStateChangeDuringRewatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerMgr := owner.NewMockManager(ctx, "1", nil, "/owner/key")
	defer ownerMgr.Close()
	syncer := &flakyStateSyncer{ch: make(chan clientv3.WatchResponse, 1)}
	syncer.upgrading.Store(true)
	// getState is only called by the scheduler routine, so it's safe to change the
	// watch channel in it.
	getCnt := 0
	syncer.getState = func() (*serverstate.StateInfo, error) {
		getCnt++
		switch getCnt {
		case 1:
			// the watch fails after the initial read.
			syncer.ch <- clientv3.WatchResponse{Canceled: true, CompactRevision: 1}
			return serverstate.NewStateInfo(serverstate.StateUpgrading), nil
		case 2:
			// the state changes to normal running after this read and before the new
			// watch is active, so the new watch has no event for it.
			syncer.ch = make(chan clientv3.WatchResponse, 1)
			return serverstate.NewStateInfo(serverstate.StateUpgrading), nil
		default:
			return serverstate.NewStateInfo(serverstate.StateNormalRunning), nil
		}
	}
	sch := newStateTestScheduler(ctx, t, ownerMgr, syncer)

	var wg util.WaitGroupWrapper
	wg.Run(func() {
		_ = sch.schedule()
	})
	defer wg.Wait()
	defer cancel()
	require.Eventually(t, func() bool {
		return !syncer.IsUpgradingState()
	}, 5*time.Second, 10*time.Millisecond)
}

func TestUnSyncedJobTracker(t *testing.T) {
	jt := newUnSyncedJobTracker()
	jt.addUnSynced(1)
	require.True(t, jt.isUnSynced(1))
	jt.removeUnSynced(1)
	require.False(t, jt.isUnSynced(1))
}

// CleanMDLForTest runs owner cleanup against the supplied stores.
func CleanMDLForTest(pool util.SessionPool, cli *clientv3.Client, job *model.Job, ver int64) error {
	s := jobScheduler{schCtx: context.Background(), sessPool: sess.NewSessionPool(pool), ddlCtx: &ddlCtx{etcdCli: cli}}
	return s.cleanMDLInfo(job, ver)
}

// RecoverMDLForTest isolates the successor from the domain's acknowledgement loop.
func RecoverMDLForTest(ctx context.Context, pool util.SessionPool, job *model.Job) error {
	sp := sess.NewSessionPool(pool)
	s := jobScheduler{schCtx: ctx, sessPool: sp, sysTblMgr: systable.NewManager(sp)}
	version, err := s.sysTblMgr.GetMDLVer(ctx, job.ID)
	if err != nil {
		return err
	}
	syncer := schemaver.NewMemSyncer()
	if err := syncer.Init(ctx); err != nil {
		return err
	}
	defer syncer.Close()
	return s.recoverMDLVersion(&jobContext{schemaVerSyncer: syncer}, job, version)
}

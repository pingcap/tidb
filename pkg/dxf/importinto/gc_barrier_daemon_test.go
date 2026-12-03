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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
)

type nonPDStorage struct {
	kv.Storage
}

func TestGCBarrierDaemonFilter(t *testing.T) {
	daemon := newGCBarrierDaemon(scheduler.DaemonParam{})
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
			d := &gcBarrierDaemon{param: scheduler.DaemonParam{TaskManager: taskMgr, Logger: zap.NewNop()}}
			d.runOnce(context.Background())
		})
	}
}

func TestGCBarrierDaemonSetsBarrier(t *testing.T) {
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
		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{
				Store:       store,
				TaskManager: taskMgr,
				Logger:      zap.NewNop(),
			},
		}
		d.runOnce(ctx)
	}

	runForQuery(nil, proto.StepInit)
	runForQuery(&importer.QuerySource{}, proto.ImportStepQuery)
	require.Empty(t, barriers())

	runForQuery(&importer.QuerySource{ReadTS: ver.Ver}, proto.ImportStepQuery)
	require.Equal(t, []string{gcBarrierID(ver.Ver)}, barriers())
	res, err := ctl.AdvanceTxnSafePoint(ctx, ver.Ver+100)
	require.NoError(t, err)
	require.Equal(t, ver.Ver, res.NewTxnSafePoint)

	d := &gcBarrierDaemon{param: scheduler.DaemonParam{Store: nonPDStorage{}, Logger: zap.NewNop()}}
	require.ErrorContains(t, d.setGCBarrier(ctx, "", ver.Ver), "GC barrier requires a storage with PD")
}

type expiringBarrierEntry struct {
	ts        uint64
	expiresAt time.Time
}

type expiringGCStatesClient struct {
	pdgc.GCStatesClient
	delay time.Duration

	mu           sync.Mutex
	txnSafePoint uint64
	barriers     map[string]expiringBarrierEntry
	renewed      atomic.Int32
	rejected     atomic.Int32
}

func (c *expiringGCStatesClient) SetGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GCBarrierInfo, error) {
	if c.delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(c.delay):
		}
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if barrierTS < c.txnSafePoint {
		c.rejected.Add(1)
		return nil, errors.Errorf("barrier ts %d is behind txn safe point %d", barrierTS, c.txnSafePoint)
	}
	c.barriers[barrierID] = expiringBarrierEntry{ts: barrierTS, expiresAt: now.Add(ttl)}
	c.renewed.Add(1)
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, now), nil
}

func (c *expiringGCStatesClient) advanceGC(target uint64) uint64 {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	newSafePoint := target
	for id, b := range c.barriers {
		if !b.expiresAt.After(now) {
			delete(c.barriers, id)
			continue
		}
		if b.ts < newSafePoint {
			newSafePoint = b.ts
		}
	}
	if newSafePoint > c.txnSafePoint {
		c.txnSafePoint = newSafePoint
	}
	return c.txnSafePoint
}

type expiringBarrierPDClient struct {
	pd.Client
	gcClient  *expiringGCStatesClient
	ksIDs     map[string]uint32
	loadCalls atomic.Int32
}

func (c *expiringBarrierPDClient) GetGCStatesClient(uint32) pdgc.GCStatesClient {
	return c.gcClient
}

func (c *expiringBarrierPDClient) LoadKeyspace(_ context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	c.loadCalls.Add(1)
	id, ok := c.ksIDs[name]
	if !ok {
		return nil, errors.Errorf("unknown keyspace %s", name)
	}
	return &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}, Name: name}, nil
}

type expiringBarrierStorage struct {
	kv.Storage
	kv.StorageWithPD
	pdCli pd.Client
}

func (s *expiringBarrierStorage) GetPDClient() pd.Client {
	return s.pdCli
}

func TestGCBarrierDaemonPerKeyspaceMinAndConcurrentRenewal(t *testing.T) {
	baseStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, baseStore.Close()) }()
	pdStore := baseStore.(kv.StorageWithPD)

	makeQueryTask := func(t *testing.T, id int64, ks string, state proto.TaskState, readTS uint64) (*proto.TaskBase, *proto.Task) {
		t.Helper()
		meta, err := (&LogicalPlan{Plan: importer.Plan{QuerySource: &importer.QuerySource{ReadTS: readTS}}}).ToTaskMeta()
		require.NoError(t, err)
		b := &proto.TaskBase{
			ID:       id,
			Type:     proto.ImportInto,
			State:    state,
			Step:     proto.ImportStepQuery,
			Keyspace: ks,
		}
		return b, &proto.Task{TaskBase: *b, Meta: meta}
	}

	t.Run("deduplicates tasks in same keyspace to min ReadTS", func(t *testing.T) {
		gcCli := &expiringGCStatesClient{barriers: make(map[string]expiringBarrierEntry)}
		store := &expiringBarrierStorage{
			Storage:       baseStore,
			StorageWithPD: pdStore,
			pdCli:         &expiringBarrierPDClient{gcClient: gcCli},
		}
		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)

		readTSs := []uint64{300, 100, 200}
		basics := make([]*proto.TaskBase, 0, len(readTSs))
		tasksByID := make(map[int64]*proto.Task, len(readTSs))
		for i, ts := range readTSs {
			b, full := makeQueryTask(t, int64(i+1), baseStore.GetKeyspace(), proto.TaskStatePending, ts)
			basics = append(basics, b)
			tasksByID[b.ID] = full
		}
		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return(basics, nil)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (*proto.Task, error) {
			return tasksByID[id], nil
		}).Times(len(readTSs))

		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{Store: store, TaskManager: taskMgr, Logger: zap.NewNop()},
		}
		d.runOnce(context.Background())

		require.EqualValues(t, 1, gcCli.renewed.Load())
		require.Contains(t, gcCli.barriers, gcBarrierID(100))
	})

	t.Run("expired minimum does not starve newer valid snapshot", func(t *testing.T) {
		// Paused task A (TS=100) is already below txnSafePoint=150; pending task B
		// (TS=200) in the same keyspace must still get a GC barrier.
		gcCli := &expiringGCStatesClient{
			txnSafePoint: 150,
			barriers:     make(map[string]expiringBarrierEntry),
		}
		store := &expiringBarrierStorage{
			Storage:       baseStore,
			StorageWithPD: pdStore,
			pdCli:         &expiringBarrierPDClient{gcClient: gcCli},
		}
		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)

		b1, full1 := makeQueryTask(t, 1, baseStore.GetKeyspace(), proto.TaskStatePaused, 100)
		b2, full2 := makeQueryTask(t, 2, baseStore.GetKeyspace(), proto.TaskStatePending, 200)
		b3, full3 := makeQueryTask(t, 3, baseStore.GetKeyspace(), proto.TaskStatePending, 300)
		tasksByID := map[int64]*proto.Task{1: full1, 2: full2, 3: full3}
		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{b1, b2, b3}, nil)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (*proto.Task, error) {
			return tasksByID[id], nil
		}).Times(3)

		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{Store: store, TaskManager: taskMgr, Logger: zap.NewNop()},
		}
		d.runOnce(context.Background())

		require.EqualValues(t, 1, gcCli.rejected.Load())
		require.EqualValues(t, 1, gcCli.renewed.Load())
		require.Contains(t, gcCli.barriers, gcBarrierID(200))
		require.NotContains(t, gcCli.barriers, gcBarrierID(300))
		require.EqualValues(t, 200, gcCli.advanceGC(500))
	})

	t.Run("stalled metadata fetch does not block healthy keyspace renewal", func(t *testing.T) {
		const (
			healthyReadTS = uint64(200)
			ttl           = 200 * time.Millisecond
			taskTimeout   = 30 * time.Millisecond
		)
		gcCli := &expiringGCStatesClient{
			barriers: map[string]expiringBarrierEntry{
				gcBarrierID(healthyReadTS): {ts: healthyReadTS, expiresAt: time.Now().Add(ttl)},
			},
		}
		pdCli := &expiringBarrierPDClient{
			gcClient: gcCli,
			ksIDs:    map[string]uint32{"ks-healthy": 1001},
		}
		store := &expiringBarrierStorage{Storage: baseStore, StorageWithPD: pdStore, pdCli: pdCli}

		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		stalledBase, _ := makeQueryTask(t, 1, "ks-stalled", proto.TaskStatePending, 100)
		healthyBase, healthyFull := makeQueryTask(t, 2, "ks-healthy", proto.TaskStatePaused, healthyReadTS)
		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{stalledBase, healthyBase}, nil)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, id int64) (*proto.Task, error) {
			if id == 1 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return healthyFull, nil
		}).Times(2)

		origTTL, origTimeout := gcBarrierTTL, gcBarrierTaskTimeout
		gcBarrierTTL, gcBarrierTaskTimeout = ttl, taskTimeout
		t.Cleanup(func() {
			gcBarrierTTL, gcBarrierTaskTimeout = origTTL, origTimeout
		})
		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{Store: store, TaskManager: taskMgr, Logger: zap.NewNop()},
		}
		start := time.Now()
		d.runOnce(context.Background())

		require.Less(t, time.Since(start), ttl)
		require.EqualValues(t, 1, gcCli.renewed.Load())
		require.LessOrEqual(t, gcCli.advanceGC(healthyReadTS+1000), healthyReadTS)
	})

	t.Run("renews across many keyspaces before barrier expires under active GC", func(t *testing.T) {
		// 24 distinct keyspaces * 20ms each would take 480ms serially (> 200ms TTL),
		// letting GC advance past the paused task's ReadTS. Bounded concurrency (8)
		// completes all 24 renewals in ~60ms (< 200ms TTL).
		const (
			ksCount      = 24
			pausedReadTS = uint64(100)
			rpcDelay     = 20 * time.Millisecond
			ttl          = 200 * time.Millisecond
		)

		ksIDMap := make(map[string]uint32, ksCount)
		gcCli := &expiringGCStatesClient{
			delay: rpcDelay,
			barriers: map[string]expiringBarrierEntry{
				gcBarrierID(pausedReadTS): {ts: pausedReadTS, expiresAt: time.Now().Add(ttl)},
			},
		}
		pdCli := &expiringBarrierPDClient{gcClient: gcCli, ksIDs: ksIDMap}
		store := &expiringBarrierStorage{Storage: baseStore, StorageWithPD: pdStore, pdCli: pdCli}

		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		basics := make([]*proto.TaskBase, 0, ksCount)
		tasksByID := make(map[int64]*proto.Task, ksCount)
		for i := int64(1); i <= ksCount; i++ {
			ksName := fmt.Sprintf("ks-%d", i)
			ksIDMap[ksName] = uint32(1000 + i)
			readTS := pausedReadTS + uint64(i)
			state := proto.TaskStatePending
			if i == ksCount {
				readTS = pausedReadTS
				state = proto.TaskStatePaused
			}
			b, full := makeQueryTask(t, i, ksName, state, readTS)
			basics = append(basics, b)
			tasksByID[i] = full
		}
		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return(basics, nil).Times(2)
		// Second round reuses cached taskSnapshots, so GetTaskByID is only called once per task.
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, id int64) (*proto.Task, error) {
			return tasksByID[id], nil
		}).Times(ksCount)

		stopGC := make(chan struct{})
		var gcWG tidbutil.WaitGroupWrapper
		gcWG.Run(func() {
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopGC:
					return
				case <-ticker.C:
					gcCli.advanceGC(pausedReadTS + 1000)
				}
			}
		})

		origTTL := gcBarrierTTL
		gcBarrierTTL = ttl
		t.Cleanup(func() { gcBarrierTTL = origTTL })
		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{Store: store, TaskManager: taskMgr, Logger: zap.NewNop()},
		}
		d.runOnce(context.Background())
		// Second round verifies keyspace ID cache hits (no extra LoadKeyspace calls).
		d.runOnce(context.Background())

		close(stopGC)
		gcWG.Wait()

		require.EqualValues(t, ksCount*2, gcCli.renewed.Load())
		require.Zero(t, gcCli.rejected.Load())
		require.EqualValues(t, ksCount, pdCli.loadCalls.Load())
		require.LessOrEqual(t, gcCli.advanceGC(pausedReadTS+1000), pausedReadTS)
	})

	t.Run("known barrier renews immediately even when new metadata backlog exceeds TTL", func(t *testing.T) {
		const (
			pausedReadTS = uint64(100)
			stalledCount = 24
			ttl          = 150 * time.Millisecond
			taskTimeout  = 40 * time.Millisecond
		)
		// 24 stalled lookups / 8 workers * 40ms = 120ms. After sleeping 100ms, only
		// 50ms remain on round 1's 150ms barrier, so waiting on the backlog would
		// let GC expire it. Renewing known snapshots first extends it to 250ms,
		// surviving the entire 120ms backlog under active GC.
		gcCli := &expiringGCStatesClient{
			barriers: make(map[string]expiringBarrierEntry),
		}
		pdCli := &expiringBarrierPDClient{
			gcClient: gcCli,
			ksIDs:    map[string]uint32{"ks-healthy": 1001},
		}
		store := &expiringBarrierStorage{Storage: baseStore, StorageWithPD: pdStore, pdCli: pdCli}

		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		pausedBase, pausedFull := makeQueryTask(t, 1, "ks-healthy", proto.TaskStatePaused, pausedReadTS)
		round2Basics := make([]*proto.TaskBase, 0, stalledCount+1)
		for i := int64(2); i <= stalledCount+1; i++ {
			b, _ := makeQueryTask(t, i, fmt.Sprintf("ks-stalled-%d", i), proto.TaskStatePending, 500)
			round2Basics = append(round2Basics, b)
		}
		round2Basics = append(round2Basics, pausedBase)

		gomock.InOrder(
			taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{pausedBase}, nil),
			taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return(round2Basics, nil),
		)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(pausedFull, nil).Times(1)
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), gomock.Not(int64(1))).DoAndReturn(func(ctx context.Context, _ int64) (*proto.Task, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}).Times(stalledCount)

		origTTL, origTimeout := gcBarrierTTL, gcBarrierTaskTimeout
		gcBarrierTTL, gcBarrierTaskTimeout = ttl, taskTimeout
		t.Cleanup(func() {
			gcBarrierTTL, gcBarrierTaskTimeout = origTTL, origTimeout
		})
		d := &gcBarrierDaemon{
			param: scheduler.DaemonParam{Store: store, TaskManager: taskMgr, Logger: zap.NewNop()},
		}
		// Round 1 discovers and caches the paused task.
		d.runOnce(context.Background())
		require.EqualValues(t, 1, gcCli.renewed.Load())

		// Wait until only 50ms remain on the 150ms barrier (< 120ms backlog), then
		// run round 2 while GC continuously tries to advance.
		time.Sleep(100 * time.Millisecond)
		stopGC := make(chan struct{})
		var gcWG tidbutil.WaitGroupWrapper
		gcWG.Run(func() {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopGC:
					return
				case <-ticker.C:
					gcCli.advanceGC(pausedReadTS + 1000)
				}
			}
		})

		d.runOnce(context.Background())

		close(stopGC)
		gcWG.Wait()

		require.EqualValues(t, 2, gcCli.renewed.Load())
		require.Zero(t, gcCli.rejected.Load())
		require.LessOrEqual(t, gcCli.advanceGC(pausedReadTS+1000), pausedReadTS)
	})
}

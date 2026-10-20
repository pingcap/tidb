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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	sqlsvrapimock "github.com/pingcap/tidb/pkg/domain/sqlsvrapi/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	mockScheduler "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort/orphandata"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	utilmock "github.com/pingcap/tidb/pkg/util/mock"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type storeWithKS struct {
	kv.Storage
	ks string
}

type batchCleanerCallRecorder struct {
	calls      []int64
	batchCalls [][]int64
	batchErr   error
}

func (r *batchCleanerCallRecorder) Clean(_ context.Context, task *proto.Task) error {
	r.calls = append(r.calls, task.ID)
	return nil
}

func (r *batchCleanerCallRecorder) BatchClean(_ context.Context, tasks []*proto.Task) error {
	taskIDs := make([]int64, 0, len(tasks))
	for _, task := range tasks {
		taskIDs = append(taskIDs, task.ID)
	}
	r.batchCalls = append(r.batchCalls, taskIDs)
	return r.batchErr
}

type singleCleanerCallRecorder struct {
	calls      []int64
	failTaskID int64
	cleanupErr error
}

func setCloudStorageURIForTest(t *testing.T, uri string) {
	t.Helper()
	originalURI := vardef.CloudStorageURI.Load()
	vardef.CloudStorageURI.Store(uri)
	t.Cleanup(func() { vardef.CloudStorageURI.Store(originalURI) })
}

// waitManagerLoops bounds shutdown so a loop that fails to observe cancellation
// fails the test instead of leaking a goroutine or hanging indefinitely.
func waitManagerLoops(t *testing.T, mgr *Manager) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		mgr.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler manager loops did not stop")
	}
}

func (r *singleCleanerCallRecorder) Clean(_ context.Context, task *proto.Task) error {
	r.calls = append(r.calls, task.ID)
	if task.ID == r.failTaskID {
		return r.cleanupErr
	}
	return nil
}

func TestRunExpiredFileClean(t *testing.T) {
	t.Run("runs capable cleaners", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "s3://bucket")

		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		cleaner := mock.NewMockExpiredFileCleaner(ctrl)
		cleaner.EXPECT().CleanExpiredFiles(mgr.ctx, taskMgr, "s3://bucket/dxf/").Return(nil)
		plainCleaner := &singleCleanerCallRecorder{}
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner { return cleaner })
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner { return plainCleaner })

		mgr.runExpiredFileClean()

		require.Empty(t, plainCleaner.calls)
	})

	t.Run("errors are isolated and retried", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "s3://bucket")

		ctrl := gomock.NewController(t)
		mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)
		failed := mock.NewMockExpiredFileCleaner(ctrl)
		succeeded := mock.NewMockExpiredFileCleaner(ctrl)
		failed.EXPECT().CleanExpiredFiles(mgr.ctx, nil, "s3://bucket/dxf/").Return(errors.New("cleanup failed")).Times(2)
		succeeded.EXPECT().CleanExpiredFiles(mgr.ctx, nil, "s3://bucket/dxf/").Return(nil).Times(2)
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner { return failed })
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner { return succeeded })
		counter := dxfmetric.ScheduleEventCounter.WithLabelValues("-", dxfmetric.EventExpiredFileCleanupFailed)
		before := &dto.Metric{}
		require.NoError(t, counter.Write(before))

		mgr.runExpiredFileClean()
		mgr.runExpiredFileClean()

		after := &dto.Metric{}
		require.NoError(t, counter.Write(after))
		require.Equal(t, before.GetCounter().GetValue()+2, after.GetCounter().GetValue())
	})

	t.Run("empty URI skips factories", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "")

		constructorCalled := false
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner {
			constructorCalled = true
			return nil
		})
		mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)

		mgr.runExpiredFileClean()

		require.False(t, constructorCalled)
	})

	t.Run("manager cancellation stops the current sweep regardless of cleaner error", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "s3://bucket")

		ctrl := gomock.NewController(t)
		mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)
		cleaner := mock.NewMockExpiredFileCleaner(ctrl)
		cleaner.EXPECT().CleanExpiredFiles(mgr.ctx, nil, "s3://bucket/dxf/").DoAndReturn(func(
			context.Context,
			storage.TaskCleanupInfoGetter,
			string,
		) error {
			mgr.Cancel()
			return errors.New("storage cancellation error")
		})
		constructorCalls := 0
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner {
			constructorCalls++
			return cleaner
		})
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner {
			constructorCalls++
			return cleaner
		})

		mgr.runExpiredFileClean()

		require.Equal(t, 1, constructorCalls)
	})
}

func TestExpiredFileCleanLoop(t *testing.T) {
	t.Run("retries after an error and stops", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "s3://bucket")
		oldInterval := DefaultExpiredFileCleanInterval
		DefaultExpiredFileCleanInterval = 10 * time.Millisecond
		t.Cleanup(func() { DefaultExpiredFileCleanInterval = oldInterval })

		ctrl := gomock.NewController(t)
		mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)
		t.Cleanup(func() {
			mgr.Cancel()
			waitManagerLoops(t, mgr)
		})
		callCh := make(chan struct{}, 1)
		cleaner := mock.NewMockExpiredFileCleaner(ctrl)
		cleaner.EXPECT().CleanExpiredFiles(mgr.ctx, nil, "s3://bucket/dxf/").DoAndReturn(func(
			context.Context,
			storage.TaskCleanupInfoGetter,
			string,
		) error {
			select {
			case callCh <- struct{}{}:
			default:
			}
			return errors.New("cleanup failed")
		}).AnyTimes()
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner { return cleaner })

		mgr.wg.Run(mgr.expiredFileCleanLoop)
		for range 2 {
			select {
			case <-callCh:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for expired file cleanup")
			}
		}
		mgr.Cancel()
		waitManagerLoops(t, mgr)
	})

	t.Run("runs immediately", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		setCloudStorageURIForTest(t, "s3://bucket")

		mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)
		cleanupCalled := make(chan struct{}, 1)
		ctrl := gomock.NewController(t)
		t.Cleanup(func() {
			mgr.Cancel()
			waitManagerLoops(t, mgr)
		})
		cleaner := mock.NewMockExpiredFileCleaner(ctrl)
		cleaner.EXPECT().CleanExpiredFiles(mgr.ctx, nil, "s3://bucket/dxf/").DoAndReturn(func(
			context.Context,
			storage.TaskCleanupInfoGetter,
			string,
		) error {
			cleanupCalled <- struct{}{}
			return nil
		})
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner { return cleaner })

		mgr.wg.Run(mgr.expiredFileCleanLoop)
		select {
		case <-cleanupCalled:
		case <-time.After(5 * time.Second):
			t.Fatal("startup expired file cleanup did not run")
		}
		mgr.Cancel()
		waitManagerLoops(t, mgr)
	})
}

func TestExpiredFileCleanLoopEnabled(t *testing.T) {
	ClearCleanerFactory()
	t.Cleanup(ClearCleanerFactory)
	setCloudStorageURIForTest(t, "s3://bucket")

	ctrl := gomock.NewController(t)
	taskMgr := mock.NewMockTaskManager(ctrl)
	mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
	taskMgr.EXPECT().GetAllNodes(gomock.Any()).Return(nil, nil).AnyTimes()
	taskMgr.EXPECT().GetCleanupTasks(gomock.Any()).Return(nil, nil).AnyTimes()
	taskMgr.EXPECT().GetTopUnfinishedTasks(gomock.Any()).Return(nil, nil).AnyTimes()
	// The NextGen cleanup loop triggers the orphan data cleaner on startup.
	// Reporting an active task keeps the cleaner from reaching the real object
	// store.
	taskMgr.EXPECT().GetActiveTaskCountsByKeyspace(gomock.Any()).Return(
		&storage.ActiveTaskSummary{Total: 1}, nil).AnyTimes()

	cleanupCalled := make(chan struct{}, 1)
	cleaner := mock.NewMockExpiredFileCleaner(ctrl)
	cleaner.EXPECT().CleanExpiredFiles(
		gomock.Any(),
		taskMgr,
		"s3://bucket/dxf/",
	).DoAndReturn(func(
		context.Context,
		storage.TaskCleanupInfoGetter,
		string,
	) error {
		cleanupCalled <- struct{}{}
		return nil
	}).AnyTimes()
	RegisterCleanerFactory(proto.ImportInto, func() Cleaner { return cleaner })

	mgr.Start()
	t.Cleanup(mgr.Stop)
	if kerneltype.IsNextGen() {
		select {
		case <-cleanupCalled:
		case <-time.After(5 * time.Second):
			t.Fatal("expired file cleanup loop was not started")
		}
		return
	}

	select {
	case <-cleanupCalled:
		t.Fatal("expired file cleanup loop was started in a classic build")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestStopResetsOrphanDataGauge(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mgr := NewManager(context.Background(), nil, mock.NewMockTaskManager(ctrl), "1", proto.NodeResourceForTest)
	// Install a real cleaner regardless of the kernel type so the reset path is
	// exercised deterministically.
	mgr.orphanCleaner = orphandata.NewCleaner(orphandata.Config{})
	t.Cleanup(func() { metrics.GlobalSortOrphanDataSize.Reset() })

	metrics.GlobalSortOrphanDataSize.WithLabelValues().Set(42)
	mgr.Stop()

	require.Zero(t, testutil.CollectAndCount(metrics.GlobalSortOrphanDataSize, "tidb_global_sort_orphan_data_size_bytes"))
}

func (s *storeWithKS) GetKeyspace() string {
	return s.ks
}

type sessionWithSQLServer struct {
	*utilmock.Context
	server sqlsvrapi.Server
}

func (s *sessionWithSQLServer) GetSQLServer() sqlsvrapi.Server {
	return s.server
}

func newRuntimeWithStore(t *testing.T, ctrl *gomock.Controller, store kv.Storage) *sqlsvrapimock.MockRuntime {
	t.Helper()

	return newMockRuntime(ctrl, store, newSessionPoolForStore(t, store))
}

func newRuntimeHandle(ctrl *gomock.Controller, store kv.Storage) *sqlsvrapimock.MockKSRuntimeHandle {
	runtimeHandle := sqlsvrapimock.NewMockKSRuntimeHandle(ctrl)
	runtimeHandle.EXPECT().Store().Return(store).AnyTimes()
	runtimeHandle.EXPECT().SysSessionPool().Return(nil).AnyTimes()
	return runtimeHandle
}

func expectRuntimeFromNewSession(ctrl *gomock.Controller, taskMgr *mock.MockTaskManager, runtime sqlsvrapi.Runtime) {
	server := sqlsvrapimock.NewMockServer(ctrl)
	server.EXPECT().GetRuntime().Return(runtime).AnyTimes()
	taskMgr.EXPECT().WithNewSession(gomock.Any()).DoAndReturn(func(fn func(sessionctx.Context) error) error {
		se := utilmock.NewContext()
		// Match the mock session store to the runtime so AcquireTaskRuntime takes the local-runtime path.
		se.Store = runtime.Store()
		return fn(&sessionWithSQLServer{
			Context: se,
			server:  server,
		})
	}).AnyTimes()
}

// GetTestSchedulerExt return scheduler.Extension for testing.
func GetTestSchedulerExt(ctrl *gomock.Controller) Extension {
	mockScheduler := mockScheduler.NewMockExtension(ctrl)
	mockScheduler.EXPECT().OnTick(gomock.Any(), gomock.Any()).Return().AnyTimes()
	mockScheduler.EXPECT().GetEligibleInstances(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *proto.Task) ([]string, error) {
			return nil, nil
		},
	).AnyTimes()
	mockScheduler.EXPECT().IsRetryableErr(gomock.Any()).Return(true).AnyTimes()
	mockScheduler.EXPECT().GetNextStep(gomock.Any()).DoAndReturn(
		func(_ *proto.Task) proto.Step {
			return proto.StepDone
		},
	).AnyTimes()
	mockScheduler.EXPECT().OnNextSubtasksBatch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ storage.TaskHandle, _ *proto.Task, _ int, _ proto.Step) (metas [][]byte, err error) {
			return nil, nil
		},
	).AnyTimes()

	mockScheduler.EXPECT().OnDone(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	return mockScheduler
}

func TestManagerSchedulersOrdered(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mgr := NewManager(context.Background(), nil, nil, "1", proto.NodeResourceForTest)
	for i := 1; i <= 5; i++ {
		task := &proto.Task{TaskBase: proto.TaskBase{
			ID: int64(i * 10),
		}}
		mockScheduler := mock.NewMockScheduler(ctrl)
		mockScheduler.EXPECT().GetTask().Return(task).AnyTimes()
		mgr.addScheduler(task.ID, mockScheduler)
	}
	ordered := func(schedulers []Scheduler) bool {
		for i := 1; i < len(schedulers); i++ {
			if schedulers[i-1].GetTask().CompareTask(schedulers[i].GetTask()) >= 0 {
				return false
			}
		}
		return true
	}
	require.Len(t, mgr.getSchedulers(), 5)
	require.True(t, ordered(mgr.getSchedulers()))

	task35 := &proto.Task{TaskBase: proto.TaskBase{
		ID: int64(35),
	}}
	mockScheduler35 := mock.NewMockScheduler(ctrl)
	mockScheduler35.EXPECT().GetTask().Return(task35).AnyTimes()

	mgr.delScheduler(30)
	require.False(t, mgr.hasScheduler(30))
	mgr.addScheduler(task35.ID, mockScheduler35)
	require.True(t, mgr.hasScheduler(35))
	require.Len(t, mgr.getSchedulers(), 5)
	require.True(t, ordered(mgr.getSchedulers()))
}

func TestSchedulerCleanTask(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/domain/MockDisableDistTask", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/domain/MockDisableDistTask"))
	}()

	t.Run("processes one bounded batch", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		tasks := []*proto.Task{{TaskBase: proto.TaskBase{ID: 1}}}
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(tasks, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, tasks).Return(nil)

		batchFinished := mgr.processCleanTaskBatch()

		require.True(t, batchFinished)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("drains consecutive bounded batches", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		firstBatch := []*proto.Task{{TaskBase: proto.TaskBase{ID: 1}}}
		secondBatch := []*proto.Task{{TaskBase: proto.TaskBase{ID: 2}}}
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(firstBatch, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, firstBatch).Return(nil)
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(secondBatch, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, secondBatch).Return(nil)
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(nil, nil)

		mgr.drainCleanTaskBatches()

		require.True(t, ctrl.Satisfied())
	})

	t.Run("stops draining after partial batch cleanup", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		cleanTaskType := proto.TaskType("CleanWithError")
		cleanup := &singleCleanerCallRecorder{failTaskID: 2, cleanupErr: errors.New("cleanup failed")}
		RegisterCleanerFactory(cleanTaskType, func() Cleaner {
			return cleanup
		})
		tasks := []*proto.Task{
			{TaskBase: proto.TaskBase{ID: 1}},
			{TaskBase: proto.TaskBase{ID: 2, Type: cleanTaskType}},
		}
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(tasks, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, tasks[:1]).Return(nil)

		mgr.drainCleanTaskBatches()

		require.Equal(t, []int64{2}, cleanup.calls)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("stops draining without history transfer progress", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		cleanTaskType := proto.TaskType("CleanWithError")
		cleanup := &singleCleanerCallRecorder{failTaskID: 1, cleanupErr: errors.New("cleanup failed")}
		RegisterCleanerFactory(cleanTaskType, func() Cleaner {
			return cleanup
		})
		tasks := []*proto.Task{{TaskBase: proto.TaskBase{ID: 1, Type: cleanTaskType}}}
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(tasks, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, gomock.Len(0)).Return(nil)

		mgr.drainCleanTaskBatches()

		require.Equal(t, []int64{1}, cleanup.calls)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("stops draining after history transfer failure", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		tasks := []*proto.Task{{TaskBase: proto.TaskBase{ID: 1}}}
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).Return(tasks, nil)
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, tasks).Return(errors.New("transfer failed"))

		mgr.drainCleanTaskBatches()

		require.True(t, ctrl.Satisfied())
	})

	t.Run("runs cleanup immediately on startup", func(t *testing.T) {
		setCloudStorageURIForTest(t, "s3://bucket")
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		loopCtx, cancel := context.WithCancel(context.Background())
		mgr := NewManager(loopCtx, nil, taskMgr, "1", proto.NodeResourceForTest)
		cleanupStarted := make(chan struct{})
		orphanCleanerStarted := make(chan struct{})
		loopDone := make(chan struct{})
		taskMgr.EXPECT().GetCleanupTasks(mgr.ctx).DoAndReturn(func(context.Context) ([]*proto.Task, error) {
			close(cleanupStarted)
			return nil, nil
		})
		if kerneltype.IsNextGen() {
			taskMgr.EXPECT().GetActiveTaskCountsByKeyspace(mgr.ctx).DoAndReturn(func(context.Context) (*storage.ActiveTaskSummary, error) {
				close(orphanCleanerStarted)
				return &storage.ActiveTaskSummary{Total: 1}, nil
			})
		}
		go func() {
			defer close(loopDone)
			mgr.cleanTaskLoop()
		}()

		select {
		case <-cleanupStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("cleanup task loop did not run immediately")
		}
		if kerneltype.IsNextGen() {
			select {
			case <-orphanCleanerStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("cleanup task loop did not request the orphan data cleaner")
			}
		}
		cancel()
		select {
		case <-loopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("cleanup task loop did not stop")
		}
		require.True(t, ctrl.Satisfied())
	})
}

func TestSchedulerCleanFinishedTasks(t *testing.T) {
	otherBatchTaskType := proto.TaskType("OtherBatch")
	noCleanerTaskType := proto.TaskType("NoCleaner")

	t.Run("batch cleanup by capability", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		importCleaner := &batchCleanerCallRecorder{}
		otherBatchCleaner := &batchCleanerCallRecorder{}
		exampleCleaner := &singleCleanerCallRecorder{}
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner {
			return importCleaner
		})
		RegisterCleanerFactory(otherBatchTaskType, func() Cleaner {
			return otherBatchCleaner
		})
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner {
			return exampleCleaner
		})

		tasks := []*proto.Task{
			{TaskBase: proto.TaskBase{ID: 1, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 2, Type: otherBatchTaskType}},
			{TaskBase: proto.TaskBase{ID: 3, Type: proto.TaskTypeExample}},
			{TaskBase: proto.TaskBase{ID: 4, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 5, Type: otherBatchTaskType}},
			{TaskBase: proto.TaskBase{ID: 6, Type: noCleanerTaskType}},
		}
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, gomock.InAnyOrder(tasks)).Return(nil)

		transferredTaskCount, err := mgr.cleanFinishedTasks(tasks)
		require.NoError(t, err)
		require.Equal(t, len(tasks), transferredTaskCount)
		require.Equal(t, [][]int64{{1, 4}}, importCleaner.batchCalls)
		require.Empty(t, importCleaner.calls)
		require.Equal(t, [][]int64{{2, 5}}, otherBatchCleaner.batchCalls)
		require.Empty(t, otherBatchCleaner.calls)
		require.Equal(t, []int64{3}, exampleCleaner.calls)
	})

	t.Run("single cleanup failure", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		cleanupErr := errors.New("single cleanup failed")
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		batchCleaner := &batchCleanerCallRecorder{}
		singleCleaner := &singleCleanerCallRecorder{failTaskID: 4, cleanupErr: cleanupErr}
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner {
			return batchCleaner
		})
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner {
			return singleCleaner
		})

		tasks := []*proto.Task{
			{TaskBase: proto.TaskBase{ID: 1, Type: noCleanerTaskType}},
			{TaskBase: proto.TaskBase{ID: 2, Type: proto.TaskTypeExample}},
			{TaskBase: proto.TaskBase{ID: 3, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 4, Type: proto.TaskTypeExample}},
			{TaskBase: proto.TaskBase{ID: 5, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 6, Type: noCleanerTaskType}},
		}
		cleanedTasks := []*proto.Task{tasks[0], tasks[1], tasks[5]}
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, gomock.InAnyOrder(cleanedTasks)).Return(nil)

		transferredTaskCount, err := mgr.cleanFinishedTasks(tasks)
		require.NoError(t, err)
		require.Equal(t, len(cleanedTasks), transferredTaskCount)
		require.Equal(t, []int64{2, 4}, singleCleaner.calls)
		require.Empty(t, batchCleaner.batchCalls)
	})

	t.Run("batch cleanup failure", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		cleanupErr := errors.New("batch cleanup failed")
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		importCleaner := &batchCleanerCallRecorder{batchErr: cleanupErr}
		otherBatchCleaner := &batchCleanerCallRecorder{batchErr: cleanupErr}
		singleCleaner := &singleCleanerCallRecorder{}
		RegisterCleanerFactory(proto.ImportInto, func() Cleaner {
			return importCleaner
		})
		RegisterCleanerFactory(otherBatchTaskType, func() Cleaner {
			return otherBatchCleaner
		})
		RegisterCleanerFactory(proto.TaskTypeExample, func() Cleaner {
			return singleCleaner
		})

		tasks := []*proto.Task{
			{TaskBase: proto.TaskBase{ID: 1, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 2, Type: otherBatchTaskType}},
			{TaskBase: proto.TaskBase{ID: 3, Type: proto.TaskTypeExample}},
			{TaskBase: proto.TaskBase{ID: 4, Type: proto.ImportInto}},
			{TaskBase: proto.TaskBase{ID: 5, Type: otherBatchTaskType}},
			{TaskBase: proto.TaskBase{ID: 6, Type: noCleanerTaskType}},
		}
		cleanedTasks := []*proto.Task{tasks[2], tasks[5]}
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, gomock.InAnyOrder(cleanedTasks)).Return(nil)

		transferredTaskCount, err := mgr.cleanFinishedTasks(tasks)
		require.NoError(t, err)
		require.Equal(t, len(cleanedTasks), transferredTaskCount)
		require.Equal(t, []int64{3}, singleCleaner.calls)
		require.Equal(t, 1, len(importCleaner.batchCalls)+len(otherBatchCleaner.batchCalls))
	})

	t.Run("history transfer failure", func(t *testing.T) {
		ClearCleanerFactory()
		t.Cleanup(ClearCleanerFactory)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		transferErr := errors.New("transfer failed")
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		tasks := []*proto.Task{{TaskBase: proto.TaskBase{ID: 1, Type: noCleanerTaskType}}}
		taskMgr.EXPECT().TransferTasks2History(mgr.ctx, tasks).Return(transferErr)

		transferredTaskCount, err := mgr.cleanFinishedTasks(tasks)
		require.ErrorIs(t, err, transferErr)
		require.Zero(t, transferredTaskCount)
	})
}

func TestManagerSchedulerNotAllocateSlots(t *testing.T) {
	// the tests make sure allocatedSlots correct.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/dxf/framework/scheduler/exitScheduler", "return()"))
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	taskMgr := mock.NewMockTaskManager(ctrl)
	mgr := NewManager(context.Background(), &storeWithKS{}, taskMgr, "1", proto.NodeResourceForTest)
	expectRuntimeFromNewSession(ctrl, taskMgr, newRuntimeWithStore(t, ctrl, mgr.store))
	RegisterSchedulerFactory(proto.TaskTypeExample,
		func(ctx context.Context, task *proto.Task, param Param) Scheduler {
			mockScheduler := NewBaseScheduler(ctx, task, param)
			mockScheduler.Extension = GetTestSchedulerExt(ctrl)
			return mockScheduler
		})
	taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil).AnyTimes()
	tasks := []*proto.TaskBase{
		{
			ID:            int64(1),
			RequiredSlots: 1,
			Type:          proto.TaskTypeExample,
			State:         proto.TaskStateCancelling,
		},
		{
			ID:            int64(2),
			RequiredSlots: 1,
			Type:          proto.TaskTypeExample,
			State:         proto.TaskStateReverting,
		},
		{
			ID:            int64(3),
			RequiredSlots: 1,
			Type:          proto.TaskTypeExample,
			State:         proto.TaskStatePausing,
		},
	}
	for i := 1; i <= 3; i++ {
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(i)).Return(&proto.Task{TaskBase: *tasks[i-1]}, nil)
		taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), int64(i)).Return(tasks[i-1], nil)
	}

	require.NoError(t, mgr.startSchedulers(tasks))
	schs := mgr.getSchedulers()
	require.Equal(t, 3, len(schs))
	for _, sch := range schs {
		require.Equal(t, false, sch.(*BaseScheduler).allocatedSlots)
		<-mgr.finishCh
	}
	mgr.schedulerWG.Wait()
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/dxf/framework/scheduler/exitScheduler"))
}

type crossKeyspaceStartCase struct {
	ctrl      *gomock.Controller
	taskMgr   *mock.MockTaskManager
	manager   *Manager
	task      *proto.Task
	taskStore *storeWithKS
	server    *sqlsvrapimock.MockServer
}

func newCrossKeyspaceStartCase(t *testing.T, taskID int64, taskKey string) *crossKeyspaceStartCase {
	t.Helper()
	ClearSchedulerFactory()
	t.Cleanup(ClearSchedulerFactory)

	ctrl := gomock.NewController(t)
	taskMgr := mock.NewMockTaskManager(ctrl)
	manager := NewManager(context.Background(), &storeWithKS{ks: "SYSTEM"}, taskMgr, "1", proto.NodeResourceForTest)
	task := &proto.Task{TaskBase: proto.TaskBase{
		ID:       taskID,
		Key:      taskKey,
		Type:     proto.TaskTypeExample,
		Keyspace: "user_ks",
	}}
	server := sqlsvrapimock.NewMockServer(ctrl)
	taskMgr.EXPECT().GetTaskByID(gomock.Any(), task.ID).Return(task, nil)
	taskMgr.EXPECT().WithNewSession(gomock.Any()).DoAndReturn(func(fn func(sessionctx.Context) error) error {
		se := utilmock.NewContext()
		se.Store = manager.store
		return fn(&sessionWithSQLServer{Context: se, server: server})
	})

	return &crossKeyspaceStartCase{
		ctrl:      ctrl,
		taskMgr:   taskMgr,
		manager:   manager,
		task:      task,
		taskStore: &storeWithKS{ks: task.Keyspace},
		server:    server,
	}
}

func (tc *crossKeyspaceStartCase) expectRuntimeAcquiredAndReleased() *sqlsvrapimock.MockKSRuntimeHandle {
	runtimeHandle := newRuntimeHandle(tc.ctrl, tc.taskStore)
	runtimeHandle.EXPECT().Release(false)
	tc.server.EXPECT().AcquireKSRuntime(tc.task.Keyspace, tc.holderID()).Return(runtimeHandle, nil)
	return runtimeHandle
}

func (tc *crossKeyspaceStartCase) holderID() string {
	return dxfutil.GenHolderID("scheduler", tc.task.ID)
}

func TestStartSchedulerCrossKeyspaceRuntime(t *testing.T) {
	t.Run("acquires cross-keyspace runtime and releases it on exit", func(t *testing.T) {
		tc := newCrossKeyspaceStartCase(t, 101, "cross-ks-scheduler")
		runtimeHandle := tc.expectRuntimeAcquiredAndReleased()
		runCh := make(chan struct{})
		RegisterSchedulerFactory(proto.TaskTypeExample,
			func(ctx context.Context, gotTask *proto.Task, param Param) Scheduler {
				require.Same(t, tc.task, gotTask)
				require.Same(t, runtimeHandle, param.TaskRuntime)
				require.Same(t, tc.taskStore, param.TaskRuntime.Store())
				scheduler := mock.NewMockScheduler(tc.ctrl)
				scheduler.EXPECT().Init().Return(nil)
				scheduler.EXPECT().ScheduleTask().Do(func() {
					close(runCh)
				})
				scheduler.EXPECT().Close()
				scheduler.EXPECT().GetTask().Return(gotTask).AnyTimes()
				return scheduler
			})

		tc.manager.startScheduler(&tc.task.TaskBase, false, "")
		require.Eventually(t, func() bool {
			select {
			case <-runCh:
				return true
			default:
				return false
			}
		}, 5*time.Second, 100*time.Millisecond)
		tc.manager.schedulerWG.Wait()
	})

	t.Run("releases cross-keyspace runtime when scheduler init fails", func(t *testing.T) {
		tc := newCrossKeyspaceStartCase(t, 102, "cross-ks-scheduler-init-fail")
		tc.task.State = proto.TaskStatePending
		runtimeHandle := tc.expectRuntimeAcquiredAndReleased()
		tc.taskMgr.EXPECT().FailTask(gomock.Any(), tc.task.ID, tc.task.State, gomock.Any()).Return(nil)
		RegisterSchedulerFactory(proto.TaskTypeExample,
			func(ctx context.Context, gotTask *proto.Task, param Param) Scheduler {
				require.Same(t, runtimeHandle, param.TaskRuntime)
				require.Same(t, tc.taskStore, param.TaskRuntime.Store())
				scheduler := mock.NewMockScheduler(tc.ctrl)
				scheduler.EXPECT().Init().Return(errors.New("init failed"))
				return scheduler
			})

		tc.manager.startScheduler(&tc.task.TaskBase, false, "")
	})

	t.Run("does not start scheduler when cross-keyspace runtime acquisition fails", func(t *testing.T) {
		tc := newCrossKeyspaceStartCase(t, 104, "cross-ks-scheduler-acquire-fail")
		tc.task.State = proto.TaskStatePending
		acquireErr := errors.New("acquire failed")
		tc.server.EXPECT().AcquireKSRuntime(tc.task.Keyspace, tc.holderID()).Return(nil, acquireErr)
		var factoryCalled atomic.Bool
		RegisterSchedulerFactory(proto.TaskTypeExample,
			func(ctx context.Context, gotTask *proto.Task, param Param) Scheduler {
				factoryCalled.Store(true)
				return mock.NewMockScheduler(tc.ctrl)
			})

		tc.manager.startScheduler(&tc.task.TaskBase, false, "")

		require.False(t, factoryCalled.Load())
		require.False(t, tc.manager.hasScheduler(tc.task.ID))
	})
}

func TestFastRespondNoNeedResourceTaskWhenSchedulersReachLimit(t *testing.T) {
	t.Cleanup(proto.SetMaxConcurrentTaskForTest(1))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	taskMgr := mock.NewMockTaskManager(ctrl)
	mgr := NewManager(context.Background(), &storeWithKS{}, taskMgr, "1", proto.NodeResourceForTest)
	expectRuntimeFromNewSession(ctrl, taskMgr, newRuntimeWithStore(t, ctrl, mgr.store))
	taskMgr.EXPECT().GetAllNodes(gomock.Any()).Return([]proto.ManagedNode{{CPUCount: 8}}, nil)
	mgr.nodeMgr.refreshNodes(mgr.ctx, mgr.taskMgr, mgr.slotMgr)
	RegisterSchedulerFactory(proto.TaskTypeExample,
		func(ctx context.Context, task *proto.Task, param Param) Scheduler {
			mockScheduler := NewBaseScheduler(ctx, task, param)
			mockScheduler.Extension = GetTestSchedulerExt(ctrl)
			return mockScheduler
		})
	for _, state := range []proto.TaskState{
		proto.TaskStateCancelling,
		proto.TaskStateReverting,
		proto.TaskStateModifying,
		proto.TaskStatePausing,
	} {
		t.Run(state.String(), func(t *testing.T) {
			ch := make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/beforeRefreshTask", func(task *proto.Task) {
				if task.ID == 1 {
					<-ch
				}
			})
			taskMgr.EXPECT().GetUsedSlotsOnNodes(gomock.Any()).Return(nil, nil).AnyTimes()
			task1 := &proto.TaskBase{
				ID:            int64(1),
				RequiredSlots: 1,
				Type:          proto.TaskTypeExample,
				State:         proto.TaskStatePending,
			}
			task1Success := *task1
			task1Success.State = proto.TaskStateSucceed
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(&proto.Task{TaskBase: *task1}, nil)
			taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), int64(1)).Return(&task1Success, nil)
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(1)).Return(&proto.Task{TaskBase: task1Success}, nil)

			task2 := &proto.TaskBase{
				ID:            int64(2),
				RequiredSlots: 1,
				Type:          proto.TaskTypeExample,
				State:         state,
			}
			// we use 'reverted' to finish the task, no matter what state it is.
			task2Reverted := *task2
			task2Reverted.State = proto.TaskStateReverted
			var cancelCalled atomic.Bool
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(2)).Return(&proto.Task{TaskBase: *task2}, nil)
			taskMgr.EXPECT().GetTaskBaseByID(gomock.Any(), int64(2)).DoAndReturn(func(context.Context, int64) (*proto.TaskBase, error) {
				cancelCalled.Store(true)
				return &task2Reverted, nil
			})
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(2)).Return(&proto.Task{TaskBase: task2Reverted}, nil)

			require.NoError(t, mgr.startSchedulers([]*proto.TaskBase{task1, task2}))
			require.Eventually(t, func() bool {
				return cancelCalled.Load()
			}, 15*time.Second, 100*time.Millisecond)
			close(ch)
			mgr.schedulerWG.Wait()
			require.True(t, ctrl.Satisfied())
		})
	}
}

type taskKeeperRecorder struct {
	runtimes     []sqlsvrapi.Runtime
	taskIDs      []int64
	failTaskID   int64
	skipTaskID   int64
	noKeepTaskID int64
}

func (r *taskKeeperRecorder) NeedKeep(task *proto.TaskBase) bool {
	return task.ID != r.noKeepTaskID
}

func (r *taskKeeperRecorder) KeepTask(
	_ context.Context, task *proto.Task, acquireRuntime func() (sqlsvrapi.Runtime, func(), error),
) error {
	r.taskIDs = append(r.taskIDs, task.ID)
	if task.ID == r.skipTaskID {
		return nil
	}
	taskRuntime, release, err := acquireRuntime()
	if err != nil {
		return err
	}
	defer release()
	r.runtimes = append(r.runtimes, taskRuntime)
	if task.ID == r.failTaskID {
		return errors.New("keep task failed")
	}
	return nil
}

func TestRunTaskKeepers(t *testing.T) {
	t.Run("no keeper skips listing tasks", func(t *testing.T) {
		ClearTaskKeepers()
		t.Cleanup(ClearTaskKeepers)
		ctrl := gomock.NewController(t)
		mgr := NewManager(context.Background(), nil, mock.NewMockTaskManager(ctrl), "1", proto.NodeResourceForTest)
		mgr.runTaskKeepers()
	})

	t.Run("keeps unfinished tasks of registered types", func(t *testing.T) {
		ClearTaskKeepers()
		t.Cleanup(ClearTaskKeepers)
		ctrl := gomock.NewController(t)
		taskMgr := mock.NewMockTaskManager(ctrl)
		mgr := NewManager(context.Background(), nil, taskMgr, "1", proto.NodeResourceForTest)
		store := &storeWithKS{ks: "user_ks"}
		runtime := newMockRuntime(ctrl, store, nil)
		expectRuntimeFromNewSession(ctrl, taskMgr, runtime)
		keeper := &taskKeeperRecorder{failTaskID: 1, skipTaskID: 2, noKeepTaskID: 6}
		RegisterTaskKeeper(proto.TaskTypeExample, keeper)

		taskMgr.EXPECT().GetAllTasks(gomock.Any()).Return([]*proto.TaskBase{
			{ID: 1, Type: proto.TaskTypeExample, State: proto.TaskStatePending},
			{ID: 2, Type: proto.TaskTypeExample, State: proto.TaskStatePaused},
			{ID: 3, Type: proto.TaskTypeExample, State: proto.TaskStateRunning},
			{ID: 4, Type: proto.TaskTypeExample, State: proto.TaskStateSucceed},
			{ID: 5, Type: proto.ImportInto, State: proto.TaskStateRunning},
			{ID: 6, Type: proto.TaskTypeExample, State: proto.TaskStateRunning},
		}, nil)
		for _, id := range []int64{1, 2} {
			taskMgr.EXPECT().GetTaskByID(gomock.Any(), id).Return(
				&proto.Task{TaskBase: proto.TaskBase{ID: id, Type: proto.TaskTypeExample, Keyspace: "user_ks"}}, nil)
		}
		taskMgr.EXPECT().GetTaskByID(gomock.Any(), int64(3)).Return(nil, storage.ErrTaskNotFound)

		mgr.runTaskKeepers()

		require.Equal(t, []int64{1, 2}, keeper.taskIDs)
		require.Len(t, keeper.runtimes, 1)
		require.Same(t, runtime, keeper.runtimes[0])
	})
}

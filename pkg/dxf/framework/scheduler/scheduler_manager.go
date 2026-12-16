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

package scheduler

import (
	"context"
	goerrors "errors"
	"slices"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/syncutil"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"go.uber.org/zap"
)

var (
	// CheckTaskRunningInterval is the interval for loading tasks.
	// It is exported for testing.
	CheckTaskRunningInterval = 3 * time.Second
	// defaultHistorySubtaskTableGcInterval is the interval of gc history subtask table.
	defaultHistorySubtaskTableGcInterval = 24 * time.Hour
	// DefaultCleanUpInterval is the interval of task cleanup.
	DefaultCleanUpInterval = 10 * time.Minute
	// metric scraping mostly happens at 15s intervals, it's meaningless to update
	// internal collected date more frequently, so we align with that.
	defaultCollectMetricsInterval = 15 * time.Second
)

func (sm *Manager) getSchedulerCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.mu.schedulerMap)
}

func (sm *Manager) addScheduler(taskID int64, scheduler Scheduler) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.mu.schedulerMap[taskID] = scheduler
	sm.mu.schedulers = append(sm.mu.schedulers, scheduler)
	slices.SortFunc(sm.mu.schedulers, func(i, j Scheduler) int {
		return i.GetTask().CompareTask(j.GetTask())
	})
}

func (sm *Manager) hasScheduler(taskID int64) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	_, ok := sm.mu.schedulerMap[taskID]
	return ok
}

func (sm *Manager) delScheduler(taskID int64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	delete(sm.mu.schedulerMap, taskID)
	for i, scheduler := range sm.mu.schedulers {
		if scheduler.GetTask().ID == taskID {
			sm.mu.schedulers = slices.Delete(sm.mu.schedulers, i, i+1)
			break
		}
	}
}

func (sm *Manager) clearSchedulers() {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.mu.schedulerMap = make(map[int64]Scheduler)
	sm.mu.schedulers = sm.mu.schedulers[:0]
}

// getSchedulers returns a copy of schedulers.
func (sm *Manager) getSchedulers() []Scheduler {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return slices.Clone(sm.mu.schedulers)
}

// Manager manage a bunch of schedulers.
// Scheduler schedule and monitor tasks.
// The scheduling task number is limited by size of gPool.
type Manager struct {
	ctx         context.Context
	cancel      context.CancelFunc
	store       kv.Storage
	taskMgr     TaskManager
	wg          tidbutil.WaitGroupWrapper
	schedulerWG tidbutil.WaitGroupWrapper
	recovering  sync.Map // import task IDs running recovery without a scheduler
	slotMgr     *SlotManager
	nodeMgr     *NodeManager
	balancer    *balancer
	initialized bool
	// serverID, it's value is ip:port now.
	serverID string
	logger   *zap.Logger

	finishCh chan struct{}

	mu struct {
		syncutil.RWMutex
		schedulerMap map[int64]Scheduler
		// in task order
		schedulers []Scheduler
	}
	nodeRes *proto.NodeResource
	// initialized on demand
	metricCollector *dxfmetric.Collector
}

// NewManager creates a scheduler struct.
func NewManager(ctx context.Context, store kv.Storage, taskMgr TaskManager, serverID string, nodeRes *proto.NodeResource) *Manager {
	logger := logutil.ErrVerboseLogger()
	if intest.InTest {
		logger = logger.With(zap.String("server-id", serverID))
	}
	subCtx, cancel := context.WithCancel(ctx)
	slotMgr := newSlotManager()
	nodeMgr := newNodeManager(serverID)
	schedulerManager := &Manager{
		ctx:      subCtx,
		cancel:   cancel,
		store:    store,
		taskMgr:  taskMgr,
		serverID: serverID,
		slotMgr:  slotMgr,
		nodeMgr:  nodeMgr,
		balancer: newBalancer(Param{
			taskMgr:  taskMgr,
			nodeMgr:  nodeMgr,
			slotMgr:  slotMgr,
			serverID: serverID,
		}),
		logger: logger,
		// finishCh must be able to buffer finish signals for the largest runtime
		// value of maxConcurrentTask. Otherwise, raising the limit after startup
		// can make non-blocking sends drop signals until the cleanup ticker runs.
		finishCh: make(chan struct{}, proto.MaxConcurrentTaskUpperBound),
		nodeRes:  nodeRes,
	}
	schedulerManager.mu.schedulerMap = make(map[int64]Scheduler)

	return schedulerManager
}

// Start the schedulerManager, start the scheduleTaskLoop to start multiple schedulers.
func (sm *Manager) Start() {
	// init cached managed nodes
	sm.nodeMgr.refreshNodes(sm.ctx, sm.taskMgr, sm.slotMgr)

	sm.wg.Run(sm.scheduleTaskLoop)
	sm.wg.Run(sm.gcSubtaskHistoryTableLoop)
	sm.wg.Run(sm.cleanTaskLoop)
	sm.startDaemons()
	sm.wg.Run(sm.collectLoop)
	sm.wg.Run(func() {
		sm.nodeMgr.maintainLiveNodesLoop(sm.ctx, sm.taskMgr)
	})
	sm.wg.Run(func() {
		sm.nodeMgr.refreshNodesLoop(sm.ctx, sm.taskMgr, sm.slotMgr)
	})
	sm.wg.Run(func() {
		sm.balancer.balanceLoop(sm.ctx, sm)
	})
	sm.initialized = true
}

func (sm *Manager) startDaemons() {
	for name, factory := range getDaemonFactories() {
		logger := sm.logger.With(zap.String("daemon", name))
		daemon := factory(DaemonParam{
			Store:       sm.store,
			TaskManager: sm.taskMgr,
			Logger:      logger,
		})
		if daemon == nil {
			continue
		}
		sm.wg.Run(func() {
			logger.Info("daemon started")
			defer logger.Info("daemon stopped")
			daemon.Run(sm.ctx)
		})
	}
}

// Cancel cancels the scheduler manager.
// used in test to simulate tidb node shutdown.
func (sm *Manager) Cancel() {
	sm.cancel()
}

// Stop the schedulerManager.
func (sm *Manager) Stop() {
	sm.cancel()
	sm.schedulerWG.Wait()
	sm.wg.Wait()
	sm.clearSchedulers()
	sm.initialized = false
	close(sm.finishCh)

	// clear existing counters on owner change
	dxfmetric.WorkerCount.Reset()
	dxfmetric.FinishedTaskCounter.Reset()
}

// Initialized check the manager initialized.
func (sm *Manager) Initialized() bool {
	return sm.initialized
}

// scheduleTaskLoop schedules the tasks.
func (sm *Manager) scheduleTaskLoop() {
	sm.logger.Info("schedule task loop start")
	ticker := time.NewTicker(CheckTaskRunningInterval)
	defer ticker.Stop()
	trace := traceevent.NewTrace()
	ctx := tracing.WithFlightRecorder(sm.ctx, trace)
	for {
		select {
		case <-sm.ctx.Done():
			sm.logger.Info("schedule task loop exits")
			return
		case <-ticker.C:
		case <-handle.TaskChangedCh:
		}

		failpoint.InjectCall("beforeGetSchedulableTasks")
		schedulableTasks, err := sm.getSchedulableTasks(ctx)
		trace.DiscardOrFlush(ctx)
		if err != nil {
			continue
		}

		err = sm.startSchedulers(schedulableTasks)
		if err != nil {
			continue
		}
	}
}

func (sm *Manager) getSchedulableTasks(ctx context.Context) ([]*proto.TaskBase, error) {
	r := tracing.StartRegion(ctx, "Manager.getSchedulableTasks")
	defer r.End()
	getTasksFn := sm.taskMgr.GetTopUnfinishedTasks
	taskCnt := sm.getSchedulerCount()
	maxConcurrentTask := proto.GetMaxConcurrentTask()
	if taskCnt >= maxConcurrentTask {
		// when we have reached the limit of concurrent tasks, we only handle
		// tasks in states that don't need resources, e.g. reverting/cancelling/
		// pausing/modifying.
		getTasksFn = sm.taskMgr.GetTopNoNeedResourceTasks
	}
	tasks, err := getTasksFn(ctx)
	if err != nil {
		sm.logger.Warn("get unfinished tasks failed", zap.Error(err))
		return nil, err
	}

	schedulableTasks := make([]*proto.TaskBase, 0, len(tasks))
	for _, task := range tasks {
		if _, recovering := sm.recovering.Load(task.ID); recovering || sm.hasScheduler(task.ID) {
			continue
		}
		// we check it before start scheduler, so no need to check it again.
		// see startScheduler.
		// this should not happen normally, unless user modify system table
		// directly.
		if getSchedulerFactory(task.Type) == nil {
			sm.logger.Warn("unknown task type", zap.Int64("task-id", task.ID),
				zap.String("task-key", task.Key), zap.Stringer("task-type", task.Type))
			sm.failTask(task.ID, task.State, errors.New("unknown task type"))
			continue
		}
		schedulableTasks = append(schedulableTasks, task)
	}
	return schedulableTasks, nil
}

func (sm *Manager) startSchedulers(schedulableTasks []*proto.TaskBase) error {
	if len(schedulableTasks) == 0 {
		return nil
	}
	if err := sm.slotMgr.update(sm.ctx, sm.nodeMgr, sm.taskMgr); err != nil {
		sm.logger.Warn("update used slot failed", zap.Error(err))
		return err
	}
	for _, task := range schedulableTasks {
		var reservedExecID string
		allocateSlots := true
		var ok bool
		switch task.State {
		case proto.TaskStatePending, proto.TaskStateRunning, proto.TaskStateResuming:
			taskCnt := sm.getSchedulerCount()
			if taskCnt >= proto.GetMaxConcurrentTask() {
				continue
			}
			reservedExecID, ok = sm.slotMgr.canReserve(task)
			if !ok {
				// task of low ranking might be able to be scheduled.
				continue
			}
		// reverting/cancelling/pausing/modifying, we don't allocate slots for them.
		default:
			allocateSlots = false
			sm.logger.Info("start scheduler without allocating slots",
				zap.Int64("task-id", task.ID), zap.String("task-key", task.Key),
				zap.Stringer("state", task.State))
		}
		sm.startScheduler(task, allocateSlots, reservedExecID)
	}
	return nil
}

func (sm *Manager) failTask(id int64, currState proto.TaskState, err error) {
	if err2 := sm.taskMgr.FailTask(sm.ctx, id, currState, err); err2 != nil {
		sm.logger.Warn("failed to update task state to failed",
			zap.Int64("task-id", id), zap.Error(err2))
	} else {
		onTaskFinished(proto.TaskStateFailed, err)
	}
}

func (sm *Manager) gcSubtaskHistoryTableLoop() {
	historySubtaskTableGcInterval := defaultHistorySubtaskTableGcInterval
	failpoint.InjectCall("historySubtaskTableGcInterval", &historySubtaskTableGcInterval)

	sm.logger.Info("subtask table gc loop start")
	ticker := time.NewTicker(historySubtaskTableGcInterval)
	defer ticker.Stop()
	for {
		select {
		case <-sm.ctx.Done():
			sm.logger.Info("subtask history table gc loop exits")
			return
		case <-ticker.C:
			err := sm.taskMgr.GCSubtasks(sm.ctx)
			if err != nil {
				sm.logger.Warn("subtask history table gc failed", zap.Error(err))
			} else {
				sm.logger.Info("subtask history table gc success")
			}
		}
	}
}

func (sm *Manager) startScheduler(basicTask *proto.TaskBase, allocateSlots bool, reservedExecID string) {
	task, err := sm.taskMgr.GetTaskByID(sm.ctx, basicTask.ID)
	if err != nil {
		sm.logger.Error("get task failed", zap.Int64("task-id", basicTask.ID),
			zap.String("task-key", basicTask.Key), zap.Error(err))
		return
	}

	holderID := dxfutil.GenHolderID("scheduler", task.ID)
	taskRuntime, releaseFn, err := dxfutil.AcquireTaskRuntime(sm.taskMgr, task.Keyspace, holderID)
	if err != nil {
		sm.logger.Warn("acquire task runtime failed", zap.Int64("task-id", basicTask.ID),
			zap.String("task-key", basicTask.Key), zap.Error(err))
		if task.Type == proto.ImportInto && (task.State == proto.TaskStateCancelling || task.State == proto.TaskStateReverting) {
			sm.handleImportInitFailure(task, err)
		}
		return
	}

	schedulerFactory := getSchedulerFactory(task.Type)
	scheduler := schedulerFactory(sm.ctx, task, Param{
		taskMgr:        sm.taskMgr,
		nodeMgr:        sm.nodeMgr,
		slotMgr:        sm.slotMgr,
		serverID:       sm.serverID,
		allocatedSlots: allocateSlots,
		nodeRes:        sm.nodeRes,
		TaskRuntime:    taskRuntime,
	})
	if err = scheduler.Init(); err != nil {
		sm.logger.Error("init scheduler failed", zap.Error(err))
		releaseFn()
		if task.Type == proto.ImportInto {
			sm.handleImportInitFailure(task, err)
			return
		}
		sm.failTask(task.ID, task.State, err)
		return
	}
	sm.addScheduler(task.ID, scheduler)
	if allocateSlots {
		sm.slotMgr.reserve(basicTask, reservedExecID)
	}
	sm.logger.Info("task scheduler started", zap.Int64("task-id", task.ID), zap.String("task-key", task.Key))
	sm.schedulerWG.RunWithLog(func() {
		defer func() {
			scheduler.Close()
			releaseFn()
			sm.delScheduler(task.ID)
			if allocateSlots {
				sm.slotMgr.unReserve(basicTask, reservedExecID)
			}
			handle.NotifyTaskChange()
			sm.logger.Info("task scheduler exit", zap.Int64("task-id", task.ID), zap.String("task-key", task.Key))
		}()
		scheduler.ScheduleTask()
		sm.notifyCleanup()
	})
}

// handleImportInitFailure starts reversion using SYSTEM metadata. Recovery
// must complete before publishing a terminal state to CANCEL IMPORT JOB.
func (sm *Manager) handleImportInitFailure(task *proto.Task, initErr error) {
	switch {
	case task.State == proto.TaskStateCancelling:
		initErr = errors.New(storage.TaskCancelMessage)
	case task.State == proto.TaskStateReverting:
		if kerneltype.IsNextGen() {
			if busy, err := checkImportWriters(sm.ctx, sm.taskMgr, task); busy || err != nil {
				if err != nil {
					sm.logger.Warn("check import writer attempts", zap.Error(err))
				}
				return
			}
		}
		active, err := sm.taskMgr.GetActiveSubtasks(sm.ctx, task.ID)
		if err != nil {
			sm.logger.Warn("check remaining import subtasks failed", zap.Int64("task-id", task.ID), zap.Error(err))
			return
		}
		if len(active) != 0 {
			if kerneltype.IsNextGen() {
				if err := sm.checkImportExecutors(task, active); err != nil {
					sm.logger.Warn("check import executors", zap.Int64("task-id", task.ID), zap.Error(err))
				}
			}
			return
		}
		if kerneltype.IsNextGen() {
			sm.recoverImport(task)
			return
		}
		if task.Error != nil {
			initErr = task.Error
		}
		sm.failTask(task.ID, task.State, initErr)
		return
	case goerrors.Is(initErr, dxfutil.ErrTaskSessionUnavailable):
		return
	case task.State == proto.TaskStatePending && kerneltype.IsClassic():
		sm.failTask(task.ID, task.State, initErr)
		return
	}
	// Executors only drain published work while the task is reverting.
	if err := sm.taskMgr.RevertTask(sm.ctx, task.ID, task.State, initErr); err != nil {
		sm.logger.Warn("failed to revert import after scheduler init failure", zap.Int64("task-id", task.ID), zap.Error(err))
	}
}

// A scheduler that failed Init never joins the balancer. A departed executor
// cannot acknowledge cancellation of its running post-ingest work. Preserve
// the row and files until its exit can be verified, including on address reuse.
func (sm *Manager) checkImportExecutors(task *proto.Task, active []*proto.SubtaskBase) error {
	nodes, err := sm.taskMgr.GetAllNodes(sm.ctx)
	if err != nil {
		return err
	}
	expired := !task.StateUpdateTime.IsZero() && time.Since(task.StateUpdateTime) > 2*time.Minute
	for _, st := range active {
		if st.State != proto.SubtaskStateRunning || storage.IsImportWriter(st) {
			continue
		}
		if !expired && slices.ContainsFunc(nodes, func(n proto.ManagedNode) bool { return n.ID == st.ExecID }) {
			continue
		}
		cause := errors.Errorf("verify exit of import subtask %d, step %s, executor %s before retrying cancellation",
			st.ID, proto.Step2Str(st.Type, st.Step), st.ExecID)
		return sm.taskMgr.AwaitingResolveTask(sm.ctx, task.ID, task.State, cause)
	}
	return nil
}

// Target acquisition and DDL can block. Keep this task out of the terminal
// cleanup batch and let the next scheduler tick retry transient failures.
func (sm *Manager) recoverImport(task *proto.Task) {
	factory := getCleanerFactory(task.Type)
	if factory == nil {
		sm.logger.Error("import cleaner missing", zap.Int64("task-id", task.ID))
		return
	}
	recovery, ok := factory().(interface {
		RecoverImport(context.Context, *proto.Task) error
	})
	if !ok {
		sm.logger.Error("import recovery unavailable", zap.Int64("task-id", task.ID))
		return
	}
	if _, loaded := sm.recovering.LoadOrStore(task.ID, struct{}{}); loaded {
		return
	}
	sm.schedulerWG.RunWithLog(func() {
		defer sm.recovering.Delete(task.ID)
		if err := recovery.RecoverImport(sm.ctx, task); err != nil {
			sm.logger.Warn("recover import after scheduler initialization failure", zap.Int64("task-id", task.ID), zap.Error(err))
			return
		}
		if err := sm.taskMgr.RevertedTask(sm.ctx, task.ID); err != nil {
			sm.logger.Warn("complete import reversion", zap.Int64("task-id", task.ID), zap.Error(err))
			return
		}
		onTaskFinished(proto.TaskStateReverted, task.Error)
		sm.notifyCleanup()
	})
}

func (sm *Manager) notifyCleanup() {
	select {
	case sm.finishCh <- struct{}{}:
	default:
	}
}

func (sm *Manager) cleanTaskLoop() {
	sm.logger.Info("cleanup loop start")
	sm.drainCleanTaskBatches()
	ticker := time.NewTicker(DefaultCleanUpInterval)
	defer ticker.Stop()
	for {
		select {
		case <-sm.ctx.Done():
			sm.logger.Info("cleanup loop exits")
			return
		case <-sm.finishCh:
			sm.drainCleanTaskBatches()
		case <-ticker.C:
			sm.drainCleanTaskBatches()
		}
	}
}

// drainCleanTaskBatches processes bounded batches until one is not fully handled.
func (sm *Manager) drainCleanTaskBatches() {
	// Since the cleanup loop runs serially, it is safe to keep draining
	// without an overall bound while every batch is fully handled.
	for {
		batchFullyHandled := sm.processCleanTaskBatch()
		if !batchFullyHandled {
			break
		}
	}
}

// processCleanTaskBatch processes one bounded batch of cleanup tasks.
// It returns whether every task in the batch was transferred to history.
// For example:
//
//	tasks with global sort should clean up tmp files stored on S3.
func (sm *Manager) processCleanTaskBatch() bool {
	tasks, err := sm.taskMgr.GetCleanupTasks(sm.ctx)
	if err != nil {
		sm.logger.Warn("get cleanup tasks failed", zap.Error(err))
		return false
	}
	if len(tasks) == 0 {
		return false
	}
	// Keep the failpoint name stable for existing integration tests.
	failpoint.InjectCall("processCleanupTaskBatch")
	sm.logger.Info("task cleanup starts")
	transferredTaskCount, err := sm.cleanFinishedTasks(tasks)
	if err != nil {
		sm.logger.Warn("task cleanup failed", zap.Error(err))
		return false
	}
	failpoint.InjectCall("WaitCleanUpFinished")
	batchFullyHandled := transferredTaskCount == len(tasks)
	sm.logger.Info("task cleanup finished",
		zap.Int("transferred-task-count", transferredTaskCount),
		zap.Int("total-task-count", len(tasks)),
		zap.Bool("batch-fully-handled", batchFullyHandled))
	return batchFullyHandled
}

// cleanFinishedTasks runs cleanup and transfers the successfully cleaned tasks to history.
// The returned count reports history-transfer progress and is zero if that transfer fails.
func (sm *Manager) cleanFinishedTasks(tasks []*proto.Task) (int, error) {
	type singleCleanerTask struct {
		task    *proto.Task
		cleaner Cleaner
	}
	type batchCleanerTaskGroup struct {
		cleaner BatchCleaner
		tasks   []*proto.Task
	}

	singleCleanerTasks := make([]singleCleanerTask, 0)
	batchCleanerTaskGroups := make(map[proto.TaskType]*batchCleanerTaskGroup)
	cleanedTasks := make([]*proto.Task, 0, len(tasks))
	var firstErr error
	for _, task := range tasks {
		sm.logger.Info("cleanup task", zap.Int64("task-id", task.ID), zap.String("task-key", task.Key))
		if group, ok := batchCleanerTaskGroups[task.Type]; ok {
			group.tasks = append(group.tasks, task)
			continue
		}

		cleanerFactory := getCleanerFactory(task.Type)
		if cleanerFactory == nil {
			cleanedTasks = append(cleanedTasks, task)
			continue
		}
		cleaner := cleanerFactory()
		if batchCleaner, ok := cleaner.(BatchCleaner); ok {
			batchCleanerTaskGroups[task.Type] = &batchCleanerTaskGroup{
				cleaner: batchCleaner,
				tasks:   []*proto.Task{task},
			}
			continue
		}
		singleCleanerTasks = append(singleCleanerTasks, singleCleanerTask{
			task:    task,
			cleaner: cleaner,
		})
	}

	for _, cleanerTask := range singleCleanerTasks {
		if err := cleanerTask.cleaner.Clean(sm.ctx, cleanerTask.task); err != nil {
			// maybe consider continue cleaning other tasks on error later.
			firstErr = err
			break
		}
		cleanedTasks = append(cleanedTasks, cleanerTask.task)
	}
	if firstErr == nil {
		for _, group := range batchCleanerTaskGroups {
			if err := group.cleaner.BatchClean(sm.ctx, group.tasks); err != nil {
				firstErr = err
				break
			}
			cleanedTasks = append(cleanedTasks, group.tasks...)
		}
	}
	if firstErr != nil {
		// normally ScheduleEventCounter requires a task ID, but since scheduler
		// will delete counters after task finished, we use "-" to indicate
		// it's not related to any specific task.
		dxfmetric.ScheduleEventCounter.WithLabelValues("-", dxfmetric.EventCleanupFailed).Add(1)
		sm.logger.Warn("task cleanup failed", zap.Error(errors.Trace(firstErr)))
	}

	failpoint.Inject("mockTransferErr", func() {
		failpoint.Return(0, errors.New("transfer err"))
	})

	if err := sm.taskMgr.TransferTasks2History(sm.ctx, cleanedTasks); err != nil {
		return 0, err
	}
	return len(cleanedTasks), nil
}

func (sm *Manager) collectLoop() {
	sm.logger.Info("collect loop start")
	ticker := time.NewTicker(defaultCollectMetricsInterval)
	defer ticker.Stop()
	sm.metricCollector = dxfmetric.NewCollector()
	metrics.Register(sm.metricCollector)
	defer func() {
		metrics.Unregister(sm.metricCollector)
	}()
	trace := traceevent.NewTrace()
	ctx := tracing.WithFlightRecorder(sm.ctx, trace)
	for {
		select {
		case <-sm.ctx.Done():
			sm.logger.Info("collect loop exits")
			return
		case <-ticker.C:
			sm.collect(ctx)
			trace.DiscardOrFlush(ctx)
		}
	}
}

func (sm *Manager) collect(ctx context.Context) {
	r := tracing.StartRegion(ctx, "Manager.collect")
	defer r.End()

	tasks, err := sm.taskMgr.GetAllTasks(ctx)
	if err != nil {
		sm.logger.Warn("get all tasks failed", zap.Error(err))
	}
	subtasks, err := sm.taskMgr.GetAllSubtasks(ctx)
	if err != nil {
		sm.logger.Warn("get all subtasks failed", zap.Error(err))
		return
	}
	sm.metricCollector.UpdateInfo(tasks, subtasks)

	if kerneltype.IsNextGen() {
		sm.collectWorkerMetrics(tasks)
	}
}

func (sm *Manager) collectWorkerMetrics(tasks []*proto.TaskBase) {
	manager, err := storage.GetTaskManager()
	if err != nil {
		sm.logger.Warn("failed to get task manager", zap.Error(err))
		return
	}
	nodeCount, nodeCPU, err := handle.GetNodesInfo(sm.ctx, manager)
	if err != nil {
		sm.logger.Warn("failed to get nodes info", zap.Error(err))
		return
	}
	scheduledTasks := make([]*proto.TaskBase, 0, len(tasks))
	for _, t := range tasks {
		if t.State == proto.TaskStateRunning || t.State == proto.TaskStateModifying {
			scheduledTasks = append(scheduledTasks, t)
		}
	}
	slices.SortFunc(scheduledTasks, func(i, j *proto.TaskBase) int {
		return i.Compare(j)
	})
	requiredNodes := handle.CalculateRequiredNodes(scheduledTasks, nodeCPU)
	dxfmetric.WorkerCount.WithLabelValues("required").Set(float64(requiredNodes))
	dxfmetric.WorkerCount.WithLabelValues("current").Set(float64(nodeCount))
}

// MockScheduler mock one scheduler for one task, only used for tests.
func (sm *Manager) MockScheduler(task *proto.Task) *BaseScheduler {
	return NewBaseScheduler(sm.ctx, task, Param{
		taskMgr:  sm.taskMgr,
		nodeMgr:  sm.nodeMgr,
		slotMgr:  sm.slotMgr,
		serverID: sm.serverID,
	})
}

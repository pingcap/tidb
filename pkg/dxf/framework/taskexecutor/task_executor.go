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

package taskexecutor

import (
	"bytes"
	"context"
	goerrors "errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/metering"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	llog "github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/backoff"
	"github.com/pingcap/tidb/pkg/util/gctuner"
	"github.com/pingcap/tidb/pkg/util/injectfailpoint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

var (
	// checkBalanceSubtaskInterval is the default check interval for checking
	// subtasks balance to/away from this node.
	checkBalanceSubtaskInterval = 2 * time.Second

	// DetectParamModifyInterval is the interval to detect whether task params
	// are modified.
	// exported for testing.
	DetectParamModifyInterval = 5 * time.Second
)

var (
	// ErrCancelSubtask is the cancel cause when cancelling subtasks.
	// Step executors may also return this error directly from RunSubtask, for
	// example when propagating context.Cause(ctx). The framework treats it as an
	// expected cancellation instead of a subtask failure.
	ErrCancelSubtask = errors.New("cancel subtasks")
	// ErrNonIdempotentSubtask means the subtask is left in running state and is not idempotent,
	// so cannot be run again.
	ErrNonIdempotentSubtask = errors.New("subtask in running state and is not idempotent")
)

// Param is the parameters to create a task executor.
type Param struct {
	taskTable TaskTable
	slotMgr   *slotManager
	nodeRc    *proto.NodeResource
	// id, it's the same as server id now, i.e. host:port.
	execID string
	// TaskRuntime is the non-owning task keyspace runtime view. Managers own its release.
	TaskRuntime sqlsvrapi.Runtime
}

// NewParamForTest creates a new Param for test.
func NewParamForTest(taskTable TaskTable, slotMgr *slotManager, nodeRc *proto.NodeResource, execID string) Param {
	return Param{
		taskTable: taskTable,
		slotMgr:   slotMgr,
		nodeRc:    nodeRc,
		execID:    execID,
	}
}

// BaseTaskExecutor is the base implementation of TaskExecutor.
type BaseTaskExecutor struct {
	Param
	// task is a local state that periodically aligned with what's saved in system
	// table, but if the task has modified params, it might be updated in memory
	// to reflect that some param modification have been applied successfully,
	// see detectAndHandleParamModifyLoop for more detail.
	task         atomic.Pointer[proto.Task]
	logger       *zap.Logger
	sampleLogger *zap.Logger
	ctx          context.Context
	cancel       context.CancelFunc
	Extension

	currSubtaskID atomic.Int64
	draining      atomic.Bool
	drainCh       chan struct{}

	mu struct {
		sync.RWMutex
		// runtimeCancel is used to cancel the Run/Rollback when error occurs.
		runtimeCancel context.CancelCauseFunc
	}

	stepExec   execute.StepExecutor
	stepCtx    context.Context
	stepLogger *llog.Task
}

// NewBaseTaskExecutor creates a new BaseTaskExecutor.
// see TaskExecutor.Init for why we want to use task-base to create TaskExecutor.
// TODO: we can refactor this part to pass task base only, but currently ADD-INDEX
// depends on it to init, so we keep it for now.
func NewBaseTaskExecutor(ctx context.Context, task *proto.Task, param Param) *BaseTaskExecutor {
	logger := logutil.ErrVerboseLogger().With(
		zap.Int64("task-id", task.ID),
		zap.String("task-key", task.Key),
	)
	sampleLogger := handle.NewSampleErrVerboseLogger(
		zap.Int64("task-id", task.ID),
		zap.String("task-key", task.Key),
	)
	if intest.InTest {
		logger = logger.With(zap.String("server-id", param.execID))
		sampleLogger = sampleLogger.With(zap.String("server-id", param.execID))
	}
	subCtx, cancelFunc := context.WithCancel(ctx)
	subCtx = logutil.WithLogger(subCtx, logger)
	taskExecutorImpl := &BaseTaskExecutor{
		Param:        param,
		ctx:          subCtx,
		cancel:       cancelFunc,
		logger:       logger,
		sampleLogger: sampleLogger,
		drainCh:      make(chan struct{}),
	}
	taskExecutorImpl.task.Store(task)
	return taskExecutorImpl
}

// checkBalanceSubtask check whether the subtasks are balanced to or away from this node.
//   - If other subtask of `running` state is scheduled to this node, try changed to
//     `pending` state, to make sure subtasks can be balanced later when node scale out.
//   - If current running subtask are scheduled away from this node, i.e. this node
//     is taken as down, cancel running.
func (e *BaseTaskExecutor) checkBalanceSubtask(ctx context.Context, subtaskCtxCancel context.CancelFunc) {
	start := time.Now()
	ticker := time.NewTicker(checkBalanceSubtaskInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		task := e.task.Load()
		if time.Since(start) > time.Hour {
			start = time.Now()
			e.logger.Info("subtask running for too long", zap.Int64("subtaskID", e.currSubtaskID.Load()))
			dxfmetric.ExecuteEventCounter.WithLabelValues(fmt.Sprint(task.ID), dxfmetric.EventSubtaskSlow).Inc()
		}

		subtasks, err := e.taskTable.GetSubtasksByExecIDAndStepAndStates(ctx, e.execID, task.ID, task.Step,
			proto.SubtaskStateRunning)
		if err != nil {
			e.logger.Warn("get subtasks failed", zap.Error(err))
			continue
		}
		if len(subtasks) == 0 {
			e.logger.Info("subtask is scheduled away, cancel running",
				zap.Int64("subtaskID", e.currSubtaskID.Load()))
			// cancels runStep, but leave the subtask state unchanged.
			dxfmetric.ExecuteEventCounter.WithLabelValues(fmt.Sprint(task.ID), dxfmetric.EventSubtaskScheduledAway).Inc()
			if subtaskCtxCancel != nil {
				subtaskCtxCancel()
			}
			failpoint.InjectCall("afterCancelSubtaskExec")
			return
		}

		extraRunningSubtasks := make([]*proto.SubtaskBase, 0, len(subtasks))
		for _, st := range subtasks {
			if st.ID == e.currSubtaskID.Load() {
				continue
			}
			if !e.IsIdempotent(st) {
				if err := e.updateSubtaskStateAndErrorImpl(ctx, st.ExecID, st.ID,
					proto.SubtaskStateFailed, ErrNonIdempotentSubtask); err != nil {
					e.logger.Error("failed to update subtask to 'failed' state", zap.Error(err))
					continue
				}
				// if a subtask fail, scheduler will notice and start revert the
				// task, so we can directly return.
				return
			}
			extraRunningSubtasks = append(extraRunningSubtasks, &st.SubtaskBase)
		}
		if len(extraRunningSubtasks) > 0 {
			if err = e.taskTable.RunningSubtasksBack2Pending(ctx, extraRunningSubtasks); err != nil {
				e.logger.Error("update running subtasks back to pending failed", zap.Error(err))
			} else {
				e.logger.Info("update extra running subtasks back to pending",
					zap.Stringers("subtasks", extraRunningSubtasks))
			}
		}
	}
}

func (e *BaseTaskExecutor) updateSubtaskSummaryLoop(
	checkCtx, runStepCtx context.Context, stepExec execute.StepExecutor) {
	taskMgr := e.taskTable.(*storage.TaskManager)
	ticker := time.NewTicker(execute.UpdateSubtaskSummaryInterval)
	defer ticker.Stop()
	curSubtaskID := e.currSubtaskID.Load()
	update := func() {
		summary := stepExec.RealtimeSummary()
		err := taskMgr.UpdateSubtaskSummary(runStepCtx, curSubtaskID, summary)
		if err != nil {
			e.logger.Info("update subtask row count failed", zap.Error(err))
		}
	}

	lastUpdate := func() {
		// Try the best effort to update the summary before exiting.
		// Total retry time is 0.2s + 0.4s + 0.8s + 1.6s + 3.2s + 5s * 5 = 31.2s
		backoffer := backoff.NewExponential(time.Millisecond*200, 2, time.Second*5)
		if err := handle.RunWithRetry(runStepCtx, 10, backoffer, e.logger,
			func(context.Context) (bool, error) {
				summary := stepExec.RealtimeSummary()
				err := taskMgr.UpdateSubtaskSummary(runStepCtx, curSubtaskID, summary)
				return true, err
			},
		); err != nil {
			e.logger.Info("update subtask row count failed", zap.Error(err))
		}
	}

	for {
		select {
		case <-checkCtx.Done():
			lastUpdate()
			return
		case <-ticker.C:
		}
		update()
	}
}

// Init implements the TaskExecutor interface.
func (e *BaseTaskExecutor) Init(_ context.Context) error {
	return dxfutil.CheckTaskRuntime(e.TaskRuntime, e.GetTaskBase().Keyspace)
}

// Ctx returns the context of the task executor.
// TODO: remove it when add-index.taskexecutor.Init don't depend on it.
func (e *BaseTaskExecutor) Ctx() context.Context {
	return e.ctx
}

// Run implements the TaskExecutor interface.
func (e *BaseTaskExecutor) Run() {
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("run task panicked, fail the task", zap.Any("recover", r), zap.Stack("stack"))
			err4Panic := errors.Errorf("%v", r)
			taskBase := e.task.Load()
			e.failOneSubtask(e.ctx, taskBase.ID, err4Panic)
		}
		if e.draining.Load() && e.ctx.Err() == nil {
			e.resetRunningSubtasks()
		}
		if e.stepExec != nil {
			e.cleanStepExecutor()
		}
		metering.UnregisterRecorder(e.GetTaskBase().ID)
	}()

	trace := traceevent.NewTrace()
	ctx := tracing.WithFlightRecorder(e.ctx, trace)
	// task executor occupies resources, if there's no subtask to run for 10s,
	// we release the resources so that other tasks can use them.
	// 300ms + 600ms + 1.2s + 2s * 4 = 10.1s
	backoffer := backoff.NewExponential(SubtaskCheckInterval, 2, MaxSubtaskCheckInterval)
	checkInterval, noSubtaskCheckCnt := SubtaskCheckInterval, 0
	skipBackoff := false
	for {
		trace.DiscardOrFlush(ctx)
		if e.ctx.Err() != nil || e.draining.Load() {
			return
		}
		if !skipBackoff {
			failpoint.InjectCall("beforeRunBackoff")
			select {
			case <-e.ctx.Done():
				return
			case <-e.drainCh:
				return
			case <-time.After(checkInterval):
			}
		}
		skipBackoff = false
		oldTask := e.task.Load()
		failpoint.InjectCall("beforeGetTaskByIDInRun", oldTask.ID)
		newTask, err := e.taskTable.GetTaskByID(ctx, oldTask.ID)
		if err != nil {
			if goerrors.Is(err, storage.ErrTaskNotFound) {
				return
			}
			e.sampleLogger.Warn("refresh task failed", zap.Error(err))
			continue
		}

		if !bytes.Equal(oldTask.Meta, newTask.Meta) {
			e.logger.Info("task meta modification applied",
				zap.String("oldStep", proto.Step2Str(oldTask.Type, oldTask.Step)),
				zap.String("newStep", proto.Step2Str(newTask.Type, newTask.Step)))
			// when task switch to next step, task meta might change too, but in
			// this case step executor will be recreated with new required slots and
			// meta, so we only notify it when it's still running the same step.
			if e.stepExec != nil && e.stepExec.GetStep() == newTask.Step {
				e.logger.Info("notify step executor to update task meta")
				if err2 := e.stepExec.TaskMetaModified(e.stepCtx, newTask.Meta); err2 != nil {
					e.logger.Info("notify step executor failed, will try recreate it later", zap.Error(err2))
					e.cleanStepExecutor()
					continue
				}
			}
		}
		if newTask.RequiredSlots != oldTask.RequiredSlots {
			if !e.slotMgr.exchange(&newTask.TaskBase) {
				e.logger.Info("task required slots modified, but not enough slots, executor exit",
					zap.Int("old", oldTask.RequiredSlots), zap.Int("new", newTask.RequiredSlots))
				return
			}
			e.logger.Info("task required slots modification applied",
				zap.Int("old", oldTask.RequiredSlots), zap.Int("new", newTask.RequiredSlots),
				zap.Int("availableSlots", e.slotMgr.availableSlots()))
			newResource := e.nodeRc.GetStepResource(&newTask.TaskBase)

			if e.stepExec != nil {
				e.stepExec.SetResource(newResource)
			}
		}

		e.task.Store(newTask)
		task := newTask
		if task.State != proto.TaskStateRunning && task.State != proto.TaskStateModifying {
			return
		}

		subtask, err := e.taskTable.GetFirstSubtaskInStates(ctx, e.execID, task.ID, task.Step,
			proto.SubtaskStatePending, proto.SubtaskStateRunning)
		if err != nil {
			e.sampleLogger.Warn("get first subtask meets error", zap.Error(err))
			continue
		} else if subtask == nil {
			failpoint.Inject("avoidTaskExecutorExitWhenNoSubtask", func() {
				noSubtaskCheckCnt = 0
			})
			if noSubtaskCheckCnt >= maxChecksWhenNoSubtask {
				e.logger.Info("no subtask to run for a while, exit")
				break
			}
			checkInterval = backoffer.Backoff(noSubtaskCheckCnt)
			noSubtaskCheckCnt++
			continue
		}
		// reset it when we get a subtask
		checkInterval, noSubtaskCheckCnt = SubtaskCheckInterval, 0

		if e.stepExec != nil && e.stepExec.GetStep() != subtask.Step {
			e.cleanStepExecutor()
		}
		if e.stepExec == nil {
			if err2 := e.createStepExecutor(); err2 != nil {
				e.sampleLogger.Error("create step executor failed",
					zap.String("step", proto.Step2Str(task.Type, task.Step)), zap.Error(err2))
				continue
			}
		}
		if err := e.stepCtx.Err(); err != nil {
			e.logger.Error("step executor context is done, the task should have been reverted",
				zap.String("step", proto.Step2Str(task.Type, task.Step)),
				zap.Error(err))
			continue
		}
		if e.draining.Load() {
			return
		}
		err = e.runSubtask(subtask)
		if err != nil {
			// task executor keeps running its subtasks even though some subtask
			// might have failed, we rely on scheduler to detect the error, and
			// notify task executor or manager to cancel.
			if goerrors.Is(err, ErrCancelSubtask) || llog.IsContextCanceledError(err) {
				// Cancellation is expected when scheduler/manager cancels executor or
				// the task enters reverting, so log as info instead of a subtask failure.
				e.sampleLogger.Info("subtask run canceled", llog.ShortError(err))
			} else {
				e.sampleLogger.Error("run subtask failed", zap.Error(err))
			}
		} else {
			// if we run a subtask successfully, we will try to run next subtask
			// immediately for once.
			skipBackoff = true
		}
	}
}

func (e *BaseTaskExecutor) createStepExecutor() error {
	task := e.task.Load()

	stepExecutor, err := e.GetStepExecutor(task)
	if err != nil {
		e.logger.Info("failed to get step executor", zap.Error(err))
		e.failOneSubtask(e.ctx, task.ID, err)
		return errors.Trace(err)
	}
	resource := e.nodeRc.GetStepResource(e.GetTaskBase())
	failpoint.InjectCall("beforeSetFrameworkInfo", resource)
	execute.SetFrameworkInfo(stepExecutor, task, resource, e.taskTable.UpdateSubtaskCheckpoint, e.taskTable.GetSubtaskCheckpoint)

	if err := stepExecutor.Init(e.ctx); err != nil {
		if e.IsRetryableError(err) {
			dxfmetric.ExecuteEventCounter.WithLabelValues(fmt.Sprint(task.ID), dxfmetric.EventRetry).Inc()
			e.logger.Info("meet retryable err when init step executor", zap.Error(err))
		} else {
			e.logger.Info("failed to init step executor", zap.Error(err))
			e.failOneSubtask(e.ctx, task.ID, err)
		}
		return errors.Trace(err)
	}

	stepLogger := llog.BeginTask(e.logger.With(
		zap.String("step", proto.Step2Str(task.Type, task.Step)),
		zap.Float64("mem-limit-percent", gctuner.GlobalMemoryLimitTuner.GetPercentage()),
		zap.String("server-mem-limit", memory.ServerMemoryLimitOriginText.Load()),
		zap.Stringer("resource", resource),
	), "execute task step")

	runStepCtx, runStepCancel := context.WithCancelCause(e.ctx)
	e.stepExec = stepExecutor
	e.stepCtx = runStepCtx
	e.stepLogger = stepLogger

	e.mu.Lock()
	defer e.mu.Unlock()
	e.mu.runtimeCancel = runStepCancel

	return nil
}

func (e *BaseTaskExecutor) cleanStepExecutor() {
	if err2 := e.stepExec.Cleanup(e.ctx); err2 != nil {
		e.logger.Error("cleanup subtask exec env failed", zap.Error(err2))
		// Cleanup is not a critical path of running subtask, so no need to
		// affect state of subtasks. there might be no subtask to change even
		// we want to if all subtasks are finished.
	}
	e.stepExec = nil
	e.stepLogger.End(zap.InfoLevel, nil)

	e.mu.Lock()
	defer e.mu.Unlock()
	e.mu.runtimeCancel(nil)
	e.mu.runtimeCancel = nil
}

// Keep the attempt live through cancellation drain and the SQL retry loop
// after RunSubtask returns. The balance monitor stops before either can finish.
func (e *BaseTaskExecutor) heartbeatImportWriter(ctx context.Context, id int64, token string) {
	ticker := time.NewTicker(checkBalanceSubtaskInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := storage.TouchImportWriter(ctx, e.taskTable, id, token); err != nil {
				e.sampleLogger.Warn("refresh import writer attempt", zap.Error(err))
			}
		}
	}
}

func (e *BaseTaskExecutor) runSubtask(subtask *proto.Subtask) (resErr error) {
	if storage.TracksImportAttempt(subtask.Type, subtask.Step) {
		if subtask.State != proto.SubtaskStatePending {
			return storage.ErrSubtaskNotFound
		}
		token, err := storage.ClaimImportWriter(e.stepCtx, e.taskTable, &subtask.SubtaskBase)
		if err != nil {
			return err
		}
		heartbeatCtx, stop := context.WithCancel(context.WithoutCancel(e.ctx))
		var heartbeat util.WaitGroupWrapper
		heartbeat.RunWithLog(func() { e.heartbeatImportWriter(heartbeatCtx, subtask.ID, token) })
		defer func() {
			stop()
			heartbeat.Wait()
			if err := storage.ReleaseImportWriter(e.ctx, e.taskTable, subtask.ID, token, goerrors.Is(resErr, storage.ErrIngestUnconfirmed)); err != nil {
				e.logger.Error("acknowledge import writer exit", zap.Error(err))
				resErr = err
			}
		}()
	} else if subtask.State == proto.SubtaskStateRunning {
		if !e.IsIdempotent(subtask) {
			e.logger.Info("subtask in running state and is not idempotent, fail it",
				zap.Int64("subtask-id", subtask.ID))
			if err := e.updateSubtaskStateAndErrorImpl(e.stepCtx, subtask.ExecID, subtask.ID,
				proto.SubtaskStateFailed, ErrNonIdempotentSubtask); err != nil {
				return err
			}
			return ErrNonIdempotentSubtask
		}
		dxfmetric.ExecuteEventCounter.WithLabelValues(fmt.Sprint(subtask.TaskID), dxfmetric.EventSubtaskRerun).Inc()
		e.logger.Info("subtask in running state and is idempotent",
			zap.Int64("subtask-id", subtask.ID))
	} else {
		// subtask.State == proto.SubtaskStatePending
		err := e.startSubtask(e.stepCtx, subtask.ID)
		if err != nil {
			// should ignore ErrSubtaskNotFound
			// since it only means that the subtask not owned by current task executor.
			if !goerrors.Is(err, storage.ErrSubtaskNotFound) {
				e.logger.Warn("start subtask meets error", zap.Error(err))
			}
			return errors.Trace(err)
		}
	}

	logger := e.logger.With(zap.Int64("subtaskID", subtask.ID), zap.String("step", proto.Step2Str(subtask.Type, subtask.Step)))
	logTask := llog.BeginTask(logger, "run subtask")
	subtaskCtx, subtaskCancel := context.WithCancel(e.stepCtx)
	subtaskCtx = logutil.WithLogger(subtaskCtx, logger)
	if subtask.Type == proto.ImportInto && subtask.Step == proto.ImportStepWriteAndIngest {
		// The manager can miss a cancellation between polls. Check SYSTEM
		// before admitting a new SST. Already admitted requests drain under
		// the original attempt even if cancellation races this read.
		subtaskCtx = ingestcli.WithIngestPrecheck(subtaskCtx, func(ctx context.Context) error {
			task, err := e.taskTable.GetTaskBaseByID(ctx, subtask.TaskID)
			if err != nil {
				return err
			}
			if task.Step != subtask.Step || (task.State != proto.TaskStateRunning && task.State != proto.TaskStateModifying) {
				subtaskCancel()
				return context.Canceled
			}
			return nil
		})
	}
	subtaskErr := func() error {
		e.currSubtaskID.Store(subtask.ID)

		var wg util.WaitGroupWrapper
		checkCtx, checkCancel := context.WithCancel(subtaskCtx)
		wg.RunWithLog(func() {
			e.checkBalanceSubtask(checkCtx, subtaskCancel)
		})

		if e.hasRealtimeSummary(e.stepExec) {
			e.stepExec.ResetSummary()
			wg.RunWithLog(func() {
				e.updateSubtaskSummaryLoop(checkCtx, subtaskCtx, e.stepExec)
			})
		}
		wg.RunWithLog(func() {
			e.detectAndHandleParamModifyLoop(checkCtx)
		})
		defer func() {
			checkCancel()
			wg.Wait()
		}()
		return e.stepExec.RunSubtask(subtaskCtx, subtask)
	}()
	defer subtaskCancel()
	failpoint.InjectCall("afterRunSubtask", e, &subtaskErr, subtaskCtx)
	logTask.End2(zap.InfoLevel, subtaskErr)
	failpoint.InjectCall("mockTiDBShutdown", e, e.execID, e.GetTaskBase())

	if goerrors.Is(subtaskErr, storage.ErrIngestUnconfirmed) {
		return subtaskErr
	}
	if subtaskErr != nil {
		if err := e.markSubTaskCanceledOrFailed(subtaskCtx, subtask, subtaskErr); err != nil {
			logger.Error("failed to handle subtask error", zap.Error(err))
		}
		return subtaskErr
	}

	err := e.finishSubtask(e.stepCtx, subtask)
	failpoint.InjectCall("syncAfterSubtaskFinish")
	return err
}

func (e *BaseTaskExecutor) hasRealtimeSummary(stepExecutor execute.StepExecutor) bool {
	_, ok := e.taskTable.(*storage.TaskManager)
	return ok && stepExecutor.RealtimeSummary() != nil
}

// there are 2 places that will detect task param modification:
//   - Run loop to make 'modifies' apply to all later subtasks
//   - this loop to try to make 'modifies' apply to current running subtask
//
// for a single step executor, successfully applied 'modifies' will not be applied
// again, failed ones will be retried in this loop. To achieve this, we will update
// the task inside BaseTaskExecutor to reflect the 'modifies' that have applied
// successfully. the 'modifies' that failed to apply in this loop will be retried
// in the Run loop.
func (e *BaseTaskExecutor) detectAndHandleParamModifyLoop(ctx context.Context) {
	ticker := time.NewTicker(DetectParamModifyInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		err := e.detectAndHandleParamModify(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			e.logger.Warn("failed to detect and handle param modification",
				zap.Int64("currSubtaskID", e.currSubtaskID.Load()), zap.Error(err))
		}
	}
}

func (e *BaseTaskExecutor) detectAndHandleParamModify(ctx context.Context) error {
	oldTask := e.task.Load()
	latestTask, err := e.taskTable.GetTaskByID(ctx, oldTask.ID)
	if err != nil {
		return err
	}

	metaModified := !bytes.Equal(latestTask.Meta, oldTask.Meta)
	if latestTask.RequiredSlots == oldTask.RequiredSlots && !metaModified {
		return nil
	}

	e.logger.Info("task param modification detected",
		zap.Int64("currSubtaskID", e.currSubtaskID.Load()),
		zap.Bool("metaModified", metaModified),
		zap.Int("oldRequiredSlots", oldTask.RequiredSlots),
		zap.Int("newRequiredSlots", latestTask.RequiredSlots))

	// we don't report error here, as we might fail to modify task required slots
	// due to not enough slots, we still need try to apply meta modification.
	e.tryModifyTaskRequiredSlots(ctx, oldTask, latestTask)
	if metaModified {
		if err := e.stepExec.TaskMetaModified(ctx, latestTask.Meta); err != nil {
			return errors.Annotate(err, "failed to apply task param modification")
		}
		e.metaModifyApplied(latestTask.Meta)
	}
	failpoint.InjectCall("afterDetectAndHandleParamModify", e.task.Load().Step)
	return nil
}

func (e *BaseTaskExecutor) tryModifyTaskRequiredSlots(ctx context.Context, oldTask, latestTask *proto.Task) {
	logger := e.logger.With(zap.Int64("currSubtaskID", e.currSubtaskID.Load()),
		zap.Int("old", oldTask.RequiredSlots), zap.Int("new", latestTask.RequiredSlots))
	if latestTask.RequiredSlots < oldTask.RequiredSlots {
		// we need try to release the resource first, then free slots, to avoid
		// OOM when manager starts other task executor and start to allocate memory
		// immediately.
		newResource := e.nodeRc.GetStepResource(&latestTask.TaskBase)
		if err := e.stepExec.ResourceModified(ctx, newResource); err != nil {
			logger.Warn("failed to reduce resource usage", zap.Error(err))
			return
		}
		if !e.slotMgr.exchange(&latestTask.TaskBase) {
			// we are returning resource back, should not happen
			logger.Warn("failed to free slots")
			intest.Assert(false, "failed to return slots")
			return
		}

		// After reducing memory usage, garbage may not be recycled
		// in time, so we trigger GC here.
		//nolint: revive
		runtime.GC()
		e.requiredSlotsModifyApplied(latestTask.RequiredSlots, newResource)
	} else if latestTask.RequiredSlots > oldTask.RequiredSlots {
		exchanged := e.slotMgr.exchange(&latestTask.TaskBase)
		if !exchanged {
			logger.Info("failed to exchange slots", zap.Int("availableSlots", e.slotMgr.availableSlots()))
			return
		}
		newResource := e.nodeRc.GetStepResource(&latestTask.TaskBase)
		if err := e.stepExec.ResourceModified(ctx, newResource); err != nil {
			exchanged := e.slotMgr.exchange(&oldTask.TaskBase)
			intest.Assert(exchanged, "failed to return slots")
			logger.Warn("failed to increase resource usage, return slots back", zap.Error(err),
				zap.Int("availableSlots", e.slotMgr.availableSlots()), zap.Bool("exchanged", exchanged))
			return
		}

		e.requiredSlotsModifyApplied(latestTask.RequiredSlots, newResource)
	}
}

func (e *BaseTaskExecutor) requiredSlotsModifyApplied(newSlots int, newResource *proto.StepResource) {
	e.stepExec.SetResource(newResource)
	clone := *e.task.Load()
	e.logger.Info("task required slots modification applied",
		zap.Int64("currSubtaskID", e.currSubtaskID.Load()), zap.Int("old", clone.RequiredSlots),
		zap.Int("new", newSlots), zap.Int("availableSlots", e.slotMgr.availableSlots()))
	clone.RequiredSlots = newSlots
	e.task.Store(&clone)
}

func (e *BaseTaskExecutor) metaModifyApplied(newMeta []byte) {
	e.logger.Info("task meta modification applied", zap.Int64("currSubtaskID", e.currSubtaskID.Load()))
	clone := *e.task.Load()
	clone.Meta = newMeta
	e.task.Store(&clone)
}

// GetTaskBase implements TaskExecutor.GetTaskBase.
func (e *BaseTaskExecutor) GetTaskBase() *proto.TaskBase {
	task := e.task.Load()
	return &task.TaskBase
}

// GetExecID returns the executor ID, which identifies the TiDB node as IP:port.
func (e *BaseTaskExecutor) GetExecID() string {
	return e.execID
}

// CancelRunningSubtask implements TaskExecutor.CancelRunningSubtask.
func (e *BaseTaskExecutor) CancelRunningSubtask() {
	e.cancelRunStepWith(ErrCancelSubtask)
}

// Cancel implements TaskExecutor.Cancel.
func (e *BaseTaskExecutor) Cancel() {
	e.cancel()
}

// Drain implements TaskExecutor.Drain.
func (e *BaseTaskExecutor) Drain() {
	if e.draining.CompareAndSwap(false, true) {
		e.logger.Info("drain task executor after current subtask")
		if e.drainCh != nil {
			close(e.drainCh)
		}
		failpoint.InjectCall("afterDrainTaskExecutor", e.GetTaskBase().ID)
	}
}

// resetRunningSubtasks converts any remaining idempotent running subtasks on this
// node back to pending when exiting due to Drain (for example after a retryable
// error or dead-node failover), so the balancer does not treat them as actively
// running on a live node after slots have been released.
func (e *BaseTaskExecutor) resetRunningSubtasks() {
	task := e.task.Load()
	backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
	err := handle.RunWithRetry(e.ctx, scheduler.RetrySQLTimes, backoffer, e.logger,
		func(ctx context.Context) (bool, error) {
			subtasks, err := e.taskTable.GetSubtasksByExecIDAndStepAndStates(
				ctx, e.execID, task.ID, task.Step, proto.SubtaskStateRunning)
			if err != nil {
				return true, err
			}
			toPending := make([]*proto.SubtaskBase, 0, len(subtasks))
			for _, st := range subtasks {
				if e.IsIdempotent(st) {
					toPending = append(toPending, &st.SubtaskBase)
				}
			}
			if len(toPending) == 0 {
				return false, nil
			}
			return true, e.taskTable.RunningSubtasksBack2Pending(ctx, toPending)
		},
	)
	if err != nil {
		e.logger.Warn("reset running subtasks to pending on drain failed", zap.Error(err))
	}
}

// Close closes the TaskExecutor when all the subtasks are complete.
func (e *BaseTaskExecutor) Close() {
	e.Cancel()

	dxfmetric.ExecuteEventCounter.DeletePartialMatch(prometheus.Labels{dxfmetric.LblTaskID: fmt.Sprint(e.GetTaskBase().ID)})
}

func (e *BaseTaskExecutor) cancelRunStepWith(cause error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mu.runtimeCancel != nil {
		e.mu.runtimeCancel(cause)
	}
}

func (e *BaseTaskExecutor) updateSubtaskStateAndErrorImpl(ctx context.Context, execID string, subtaskID int64, state proto.SubtaskState, subTaskErr error) error {
	if err := injectfailpoint.DXFRandomErrorWithOnePercent(); err != nil {
		return err
	}
	start := time.Now()
	// retry for 3+6+12+24+(30-4)*30 ~= 825s ~= 14 minutes
	backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
	err := handle.RunWithRetry(ctx, scheduler.RetrySQLTimes, backoffer, e.logger,
		func(ctx context.Context) (bool, error) {
			return true, e.taskTable.UpdateSubtaskStateAndError(ctx, execID, subtaskID, state, subTaskErr)
		},
	)
	if err != nil {
		e.logger.Error("failed to update subtask state", zap.Int64("subtaskID", subtaskID),
			zap.Stringer("targetState", state), zap.NamedError("subtaskErr", subTaskErr),
			zap.Duration("takes", time.Since(start)), zap.Error(err))
	}
	return err
}

// startSubtask try to change the state of the subtask to running.
// If the subtask is not owned by the task executor,
// the update will fail and task executor should not run the subtask.
func (e *BaseTaskExecutor) startSubtask(ctx context.Context, subtaskID int64) error {
	start := time.Now()
	// retry for 3+6+12+24+(30-4)*30 ~= 825s ~= 14 minutes
	backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
	err := handle.RunWithRetry(ctx, scheduler.RetrySQLTimes, backoffer, e.logger,
		func(ctx context.Context) (bool, error) {
			err := e.taskTable.StartSubtask(ctx, subtaskID, e.execID)
			if goerrors.Is(err, storage.ErrSubtaskNotFound) {
				// No need to retry.
				return false, err
			}
			return true, err
		},
	)
	if err != nil && !goerrors.Is(err, storage.ErrSubtaskNotFound) {
		e.logger.Error("failed to start subtask", zap.Int64("subtaskID", subtaskID),
			zap.Duration("takes", time.Since(start)), zap.Error(err))
	}
	return err
}

func (e *BaseTaskExecutor) finishSubtask(ctx context.Context, subtask *proto.Subtask) error {
	start := time.Now()
	// retry for 3+6+12+24+(30-4)*30 ~= 825s ~= 14 minutes
	backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
	err := handle.RunWithRetry(ctx, scheduler.RetrySQLTimes, backoffer, e.logger,
		func(ctx context.Context) (bool, error) {
			return true, e.taskTable.FinishSubtask(ctx, subtask.ExecID, subtask.ID, subtask.Meta)
		},
	)
	if err != nil {
		e.logger.Error("failed to finish subtask", zap.Int64("subtaskID", subtask.ID),
			zap.Duration("takes", time.Since(start)), zap.Error(err))
	}
	return err
}

// markSubTaskCanceledOrFailed check the error type and decide the subtasks' state.
// 1. Only cancel subtasks when meet ErrCancelSubtask.
// 2. Only fail subtasks when meet non retryable error.
// 3. When meet other errors, don't change subtasks' state.
func (e *BaseTaskExecutor) markSubTaskCanceledOrFailed(ctx context.Context, subtask *proto.Subtask, stErr error) error {
	if ctx.Err() != nil {
		if context.Cause(ctx) == ErrCancelSubtask {
			e.logger.Warn("subtask canceled")
			return e.updateSubtaskStateAndErrorImpl(e.ctx, subtask.ExecID, subtask.ID, proto.SubtaskStateCanceled, nil)
		}

		e.logger.Info("meet context canceled for gracefully shutdown")
	} else if e.IsRetryableError(stErr) {
		dxfmetric.ExecuteEventCounter.WithLabelValues(fmt.Sprint(subtask.TaskID), dxfmetric.EventRetry).Inc()
		e.logger.Warn("meet retryable error", zap.Error(stErr))
	} else {
		e.logger.Warn("subtask failed", zap.Error(stErr))
		return e.updateSubtaskStateAndErrorImpl(e.ctx, subtask.ExecID, subtask.ID, proto.SubtaskStateFailed, stErr)
	}
	return nil
}

// on fatal error, we randomly fail a subtask to notify scheduler to revert the
// task. we don't return the internal error, what can we do if we failed to handle
// a fatal error?
func (e *BaseTaskExecutor) failOneSubtask(ctx context.Context, taskID int64, subtaskErr error) {
	start := time.Now()
	backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
	err1 := handle.RunWithRetry(ctx, scheduler.RetrySQLTimes, backoffer, e.logger,
		func(_ context.Context) (bool, error) {
			return true, e.taskTable.FailSubtask(ctx, e.execID, taskID, subtaskErr)
		},
	)
	if err1 != nil {
		e.logger.Error("fail one subtask failed", zap.NamedError("subtaskErr", subtaskErr),
			zap.Duration("takes", time.Since(start)), zap.Error(err1))
	}
}

// GetTaskTable returns the TaskTable of the TaskExecutor.
func (e *BaseTaskExecutor) GetTaskTable() TaskTable {
	return e.taskTable
}

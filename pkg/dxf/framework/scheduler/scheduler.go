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
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/backoff"
	disttaskutil "github.com/pingcap/tidb/pkg/util/disttask"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const metricStateAll = "all"

var (
	// CheckTaskFinishedInterval is the interval for scheduler.
	// exported for testing.
	CheckTaskFinishedInterval = 500 * time.Millisecond
	// RetrySQLTimes is the max retry times when executing SQL.
	RetrySQLTimes = 30
	// RetrySQLInterval is the initial interval between two SQL retries.
	RetrySQLInterval = 3 * time.Second
	// RetrySQLMaxInterval is the max interval between two SQL retries.
	RetrySQLMaxInterval = 30 * time.Second
)

// Scheduler manages the lifetime of a task
// including submitting subtasks and updating the status of a task.
type Scheduler interface {
	// Init initializes the scheduler, should be called before ExecuteTask.
	// Errors are fatal by default. Imports can retry session acquisition and
	// must revert published work before cleanup.
	Init() error
	// ScheduleTask schedules the task execution step by step.
	ScheduleTask()
	// Close closes the scheduler, should be called if Init returns nil.
	Close()
	// GetTask returns the task that the scheduler is managing.
	// the task is for read only, it might be accessed by multiple goroutines
	GetTask() *proto.Task
	Extension
}

// BaseScheduler is the base struct for Scheduler.
// each task type embed this struct and implement the Extension interface.
type BaseScheduler struct {
	ctx context.Context
	Param
	// task might be accessed by multiple goroutines, so don't change its fields
	// directly, make a copy, update and store it back to the atomic pointer.
	task         atomic.Pointer[proto.Task]
	logger       *zap.Logger
	sampleLogger *zap.Logger
	// when RegisterSchedulerFactory, the factory MUST initialize this fields.
	Extension

	// rand is for generating random selection of nodes.
	rand *rand.Rand
}

// NewBaseScheduler creates a new BaseScheduler.
func NewBaseScheduler(ctx context.Context, task *proto.Task, param Param) *BaseScheduler {
	logger := logutil.ErrVerboseLogger().With(zap.Int64("task-id", task.ID), zap.String("task-key", task.Key))
	sampleLogger := handle.NewSampleErrVerboseLogger(
		zap.Int64("task-id", task.ID),
		zap.String("task-key", task.Key),
	)
	if intest.InTest {
		logger = logger.With(zap.String("server-id", param.serverID))
		sampleLogger = sampleLogger.With(zap.String("server-id", param.serverID))
	}
	ctx = logutil.WithLogger(ctx, logger)
	s := &BaseScheduler{
		ctx:          ctx,
		Param:        param,
		logger:       logger,
		sampleLogger: sampleLogger,
		rand:         rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	s.task.Store(task)
	logger.Info("create base scheduler", zap.Stringer("task-type", task.Type),
		zap.Bool("allocated-slots", param.allocatedSlots))
	return s
}

// Init implements the Scheduler interface.
func (s *BaseScheduler) Init() error {
	return dxfutil.CheckTaskRuntime(s.TaskRuntime, s.GetTask().Keyspace)
}

// ScheduleTask implements the Scheduler interface.
func (s *BaseScheduler) ScheduleTask() {
	task := s.GetTask()
	s.logger.Info("schedule task",
		zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)),
		zap.Int("requiredSlots", task.RequiredSlots),
		zap.Stringer("prepare-mode", task.ExtraParams.PrepareMode),
	)
	s.scheduleTask()
}

// Close closes the scheduler.
func (s *BaseScheduler) Close() {
	dxfmetric.ScheduleEventCounter.DeletePartialMatch(prometheus.Labels{dxfmetric.LblTaskID: fmt.Sprint(s.GetTask().ID)})
}

// GetTask implements the Scheduler interface.
func (s *BaseScheduler) GetTask() *proto.Task {
	return s.task.Load()
}

// getTaskClone returns a clone of the task.
func (s *BaseScheduler) getTaskClone() *proto.Task {
	clone := *s.GetTask()
	return &clone
}

// refreshTaskIfNeeded fetch task state from tidb_global_task table.
func (s *BaseScheduler) refreshTaskIfNeeded() error {
	task := s.GetTask()
	// we only query the base fields of task to reduce memory usage, other fields
	// are refreshed when needed.
	newTaskBase, err := s.taskMgr.GetTaskBaseByID(s.ctx, task.ID)
	if err != nil {
		return err
	}
	// state might be changed by user to pausing/resuming/cancelling/modifying, or
	// in case of network partition, state/step/meta might be changed by other scheduler,
	// in both cases we refresh the whole task object.
	if newTaskBase.State != task.State || newTaskBase.Step != task.Step {
		s.logger.Info("task state/step changed by user or other scheduler",
			zap.Stringer("old-state", task.State),
			zap.Stringer("new-state", newTaskBase.State),
			zap.String("old-step", proto.Step2Str(task.Type, task.Step)),
			zap.String("new-step", proto.Step2Str(task.Type, newTaskBase.Step)))
		newTask, err := s.taskMgr.GetTaskByID(s.ctx, task.ID)
		if err != nil {
			return err
		}
		s.task.Store(newTask)
	}
	return nil
}

// scheduleTask schedule the task execution step by step.
func (s *BaseScheduler) scheduleTask() {
	ticker := time.NewTicker(CheckTaskFinishedInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			s.logger.Info("schedule task exits")
			return
		case <-ticker.C:
		}

		failpoint.InjectCall("beforeRefreshTask", s.GetTask())
		err := s.refreshTaskIfNeeded()
		if err != nil {
			if goerrors.Is(err, storage.ErrTaskNotFound) {
				// this can happen when task is reverted/succeed, but before
				// We reach here when task cleanup moves it to history.
				s.logger.Debug("task not found, might be reverted/succeed/failed")
				return
			}
			s.sampleLogger.Warn("refresh task failed", zap.Error(err))
			continue
		}
		failpoint.InjectCall("afterRefreshTask", s.GetTask())
		task := s.getTaskClone()
		// TODO: refine failpoints below.
		failpoint.Inject("exitScheduler", func() {
			failpoint.Return()
		})

		switch task.State {
		case proto.TaskStateCancelling:
			err = s.onCancelling()
		case proto.TaskStatePausing:
			err = s.onPausing()
		case proto.TaskStatePaused:
			err = s.onPaused()
			// close the scheduler.
			if err == nil {
				return
			}
		case proto.TaskStateResuming:
			// need to check allocatedSlots for the following case:
			// 1. task in pausing state.
			// 2. node1 and node2 start schedulers with task in pausing state without allocatedSlots.
			// 3. node1's scheduler transfer the node from pausing to paused state.
			// 4. resume the task.
			// 5. node2 scheduler call refreshTask and get task with resuming state.
			if !s.allocatedSlots {
				s.logger.Info("scheduler exit since not allocated slots", zap.Stringer("state", task.State))
				return
			}
			err = s.onResuming()
		case proto.TaskStateReverting:
			err = s.onReverting()
		case proto.TaskStatePending:
			// need to check allocatedSlots for the following case:
			// 1. task in modifying state, node A and B start schedulers with
			//    task in modifying state without allocatedSlots.
			// 2. node A's scheduler finished modifying, and transfer the node
			//    from modifying to pending state.
			// 3. node B's scheduler call refreshTask and get task with pending
			//    state, but this scheduler has not allocated slots.
			if !s.allocatedSlots {
				s.logger.Info("scheduler exit since not allocated slots", zap.Stringer("state", task.State))
				return
			}
			err = s.onPending()
		case proto.TaskStateRunning:
			// need to check allocatedSlots for the following case:
			// 1. task in pausing state.
			// 2. node1 and node2 start schedulers with task in pausing state without allocatedSlots.
			// 3. node1's scheduler transfer the node from pausing to paused state.
			// 4. resume the task.
			// 5. node1 start another scheduler and transfer the node from resuming to running state.
			// 6. node2 scheduler call refreshTask and get task with running state.
			if !s.allocatedSlots {
				s.logger.Info("scheduler exit since not allocated slots", zap.Stringer("state", task.State))
				return
			}
			err = s.onRunning()
		case proto.TaskStateModifying:
			var recreateScheduler bool
			recreateScheduler, err = s.onModifying()
			if err == nil && recreateScheduler {
				return
			}
		case proto.TaskStateAwaitingResolution:
			if kerneltype.IsNextGen() && task.Type == proto.ImportInto {
				return
			}
		case proto.TaskStateSucceed, proto.TaskStateReverted, proto.TaskStateFailed:
			s.onFinished()
			return
		}
		if err != nil {
			s.sampleLogger.Info("schedule task meet err, reschedule it", zap.Error(err))
		}

		failpoint.InjectCall("mockOwnerChange")
	}
}

// handle task in cancelling state, schedule revert subtasks.
func (s *BaseScheduler) onCancelling() error {
	task := s.GetTask()
	s.logger.Info("on cancelling state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))

	return s.revertTask(errors.New(storage.TaskCancelMessage))
}

// handle task in pausing state, cancel all running subtasks.
func (s *BaseScheduler) onPausing() error {
	task := s.getTaskClone()
	s.sampleLogger.Info("on pausing state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	cntByStates, err := s.taskMgr.GetSubtaskCntGroupByStates(s.ctx, task.ID, task.Step)
	if err != nil {
		s.logger.Warn("check task failed", zap.Error(err))
		return err
	}
	runningPendingCnt := cntByStates[proto.SubtaskStateRunning] + cntByStates[proto.SubtaskStatePending]
	if runningPendingCnt > 0 {
		s.logger.Debug("on pausing state, this task keeps current state", zap.Stringer("state", task.State))
		return nil
	}
	subTaskErrs, err := s.getSubtaskErrorsIfAnyFailedOrCanceled(task, cntByStates)
	if err != nil {
		return err
	}
	pausedFailed, err := s.pauseFailedSubtasksOnKVDiskFull(task, cntByStates, subTaskErrs)
	if err != nil {
		return err
	}
	if pausedFailed {
		s.logger.Info("converted failed disk-full subtasks to paused, keep task pausing",
			zap.Stringer("state", task.State))
		return nil
	}

	s.logger.Info("all running subtasks paused, update the task to paused state")
	if err = s.taskMgr.PausedTask(s.ctx, task.ID); err != nil {
		return err
	}
	task.State = proto.TaskStatePaused
	s.task.Store(task)
	return nil
}

func (s *BaseScheduler) pauseFailedSubtasksOnKVDiskFull(task *proto.Task, cntByStates map[proto.SubtaskState]int64, subTaskErrs []error) (bool, error) {
	if cntByStates[proto.SubtaskStateFailed] == 0 {
		return false, nil
	}
	if !shouldPauseOnKVDiskFull(task, cntByStates, subTaskErrs) {
		return false, nil
	}
	if err := s.taskMgr.PauseTaskOnError(s.ctx, task.ID, task.State, task.Step, subTaskErrs[0]); err != nil {
		return false, errors.Trace(err)
	}
	task.Error = subTaskErrs[0]
	s.task.Store(task)
	return true, nil
}

// handle task in paused state.
func (s *BaseScheduler) onPaused() error {
	task := s.GetTask()
	s.logger.Info("on paused state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	failpoint.InjectCall("mockDMLExecutionOnPausedState")
	return nil
}

// handle task in resuming state.
func (s *BaseScheduler) onResuming() error {
	task := s.getTaskClone()
	s.sampleLogger.Info("on resuming state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	cntByStates, err := s.taskMgr.GetSubtaskCntGroupByStates(s.ctx, task.ID, task.Step)
	if err != nil {
		s.logger.Warn("check task failed", zap.Error(err))
		return err
	}
	if cntByStates[proto.SubtaskStatePaused] == 0 {
		// Finish the resuming process.
		s.logger.Info("all paused tasks converted to pending state, update the task to running state")
		if err = s.taskMgr.ResumedTask(s.ctx, task.ID); err != nil {
			return err
		}
		task.State = proto.TaskStateRunning
		s.task.Store(task)
		return nil
	}

	return s.taskMgr.ResumeSubtasks(s.ctx, task.ID)
}

// checkImportWriters is shared by the scheduler and its initialization fallback.
// Pending work can be cancelled on SYSTEM. Missing writer evidence must keep
// the table suspended until an operator can establish the outcome.
func checkImportWriters(ctx context.Context, mgr TaskManager, task *proto.Task) (bool, error) {
	busy, unresolved, err := storage.CheckImportWriters(ctx, mgr, task)
	if err != nil {
		return true, err
	}
	if unresolved != nil {
		if task.State == proto.TaskStateRunning {
			// Stop publishing work and drain siblings before reporting repair.
			return true, mgr.RevertTask(ctx, task.ID, task.State, unresolved)
		}
		return true, mgr.AwaitingResolveTask(ctx, task.ID, task.State, unresolved)
	}
	return busy, nil
}

// handle task in reverting state, check all revert subtasks finishes.
func (s *BaseScheduler) onReverting() error {
	task := s.getTaskClone()
	s.logger.Debug("on reverting state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	// Batched step publication can leave paused subtasks beyond task.Step.
	// Drain the whole task before deciding whether reversion is complete.
	if kerneltype.IsNextGen() && task.Type == proto.ImportInto {
		if busy, err := checkImportWriters(s.ctx, s.taskMgr, task); busy || err != nil {
			return err
		}
	} else if err := s.taskMgr.CancelPausedSubtasks(s.ctx, task.ID); err != nil {
		return errors.Trace(err)
	}
	cntByStates, err := s.taskMgr.GetSubtaskCntGroupByStates(s.ctx, task.ID, task.Step)
	if err != nil {
		s.logger.Warn("check task failed", zap.Error(err))
		return err
	}
	runnableSubtaskCnt := cntByStates[proto.SubtaskStatePending] + cntByStates[proto.SubtaskStateRunning] + cntByStates[proto.SubtaskStatePaused]
	if runnableSubtaskCnt == 0 {
		if err = s.OnDone(s.ctx, s, task); err != nil {
			return errors.Trace(err)
		}
		if err = s.taskMgr.RevertedTask(s.ctx, task.ID); err != nil {
			return errors.Trace(err)
		}
		task.State = proto.TaskStateReverted
		s.task.Store(task)
		onTaskFinished(task.State, task.Error)
		return nil
	}
	// Wait all subtasks in this step finishes.
	s.OnTick(s.ctx, task)
	s.logger.Debug("on reverting state, this task keeps current state", zap.Stringer("state", task.State))
	return nil
}

// handle task in pending state, schedule subtasks.
func (s *BaseScheduler) onPending() error {
	task := s.getTaskClone()
	s.logger.Debug("on pending state", zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	if task.Step == proto.StepInit && task.ExtraParams.PrepareMode == proto.PrepareModeRequired {
		if err := s.OnPrepare(s.ctx, s, task); err != nil {
			return s.handlePrepareOrPlanErr(err)
		}
		switched, err := s.taskMgr.SwitchTaskStepAfterPrepare(s.ctx, task)
		if err != nil {
			return errors.Trace(err)
		}
		if !switched {
			return nil
		}
		task.Step = proto.StepPrepared
		s.task.Store(task)
		failpoint.InjectCall("afterTaskPrepared", task)
		// fall through to switch to next step to avoid wait another tick to
		// schedule subtasks after prepare.
	}
	return s.switch2NextStep()
}

// handle task in running state, check all running subtasks finishes.
// If subtasks finished, run into the next step.
func (s *BaseScheduler) onRunning() error {
	task := s.GetTask()
	s.logger.Debug("on running state",
		zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, task.Step)))
	// check current step finishes.
	cntByStates, err := s.taskMgr.GetSubtaskCntGroupByStates(s.ctx, task.ID, task.Step)
	if err != nil {
		s.logger.Warn("check task failed", zap.Error(err))
		return err
	}
	if cntByStates[proto.SubtaskStateFailed] > 0 || cntByStates[proto.SubtaskStateCanceled] > 0 {
		subTaskErrs, err := s.getSubtaskErrorsIfAnyFailedOrCanceled(task, cntByStates)
		if err != nil {
			return err
		}
		if len(subTaskErrs) == 0 {
			taskErr := errors.Errorf("subtasks in failed/canceled state without error, taskID %d, step %d, failed %d, canceled %d",
				task.ID, task.Step, cntByStates[proto.SubtaskStateFailed], cntByStates[proto.SubtaskStateCanceled])
			s.logger.Warn("subtasks encounter failed/canceled states without error", zap.Error(taskErr))
			return s.revertTaskOrManualRecover(taskErr)
		}
		s.logger.Warn("subtasks encounter errors", zap.Errors("subtask-errs", subTaskErrs))
		if shouldPauseOnKVDiskFull(task, cntByStates, subTaskErrs) {
			if err := s.taskMgr.PauseTaskOnError(s.ctx, task.ID, task.State, task.Step, subTaskErrs[0]); err != nil {
				return errors.Trace(err)
			}
			taskClone := *task
			taskClone.State = proto.TaskStatePausing
			taskClone.Error = subTaskErrs[0]
			s.task.Store(&taskClone)
			return nil
		}
		// we only store the first error as task error.
		return s.revertTaskOrManualRecover(subTaskErrs[0])
	}
	if storage.TracksImportAttempt(task.Type, task.Step) {
		busy, err := checkImportWriters(s.ctx, s.taskMgr, task)
		if err != nil {
			return err
		}
		if busy {
			s.OnTick(s.ctx, task)
			return nil
		}
	}
	if s.isStepSucceed(cntByStates) {
		return s.switch2NextStep()
	}

	// Wait all subtasks in this step finishes.
	s.OnTick(s.ctx, task)
	s.logger.Debug("on running state, this task keeps current state", zap.Stringer("state", task.State))
	return nil
}

func (s *BaseScheduler) getSubtaskErrorsIfAnyFailedOrCanceled(task *proto.Task, cntByStates map[proto.SubtaskState]int64) ([]error, error) {
	if cntByStates[proto.SubtaskStateFailed] == 0 && cntByStates[proto.SubtaskStateCanceled] == 0 {
		return nil, nil
	}
	subTaskErrs, err := s.taskMgr.GetSubtaskErrors(s.ctx, task.ID)
	if err != nil {
		s.logger.Warn("collect subtask error failed", zap.Error(err))
		return nil, err
	}
	return subTaskErrs, nil
}

func shouldPauseOnKVDiskFull(task *proto.Task, cntByStates map[proto.SubtaskState]int64, subTaskErrs []error) bool {
	if !task.ExtraParams.PauseOnKVDiskFull || cntByStates[proto.SubtaskStateCanceled] > 0 || len(subTaskErrs) == 0 {
		return false
	}
	if cntByStates[proto.SubtaskStateFailed] != int64(len(subTaskErrs)) {
		return false
	}
	for _, err := range subTaskErrs {
		if !errdef.IsKVDiskFullError(err) {
			return false
		}
	}
	return true
}

// onModifying is called when task is in modifying state.
// the first return value indicates whether the scheduler should be recreated.
func (s *BaseScheduler) onModifying() (bool, error) {
	task := s.getTaskClone()
	s.sampleLogger.Info("on modifying state", zap.Stringer("param", &task.ModifyParam))
	recreateScheduler := false
	metaModifies := make([]proto.Modification, 0, len(task.ModifyParam.Modifications))
	for _, m := range task.ModifyParam.Modifications {
		switch m.Type {
		case proto.ModifyRequiredSlots:
			if task.RequiredSlots == int(m.To) {
				// shouldn't happen normally.
				s.logger.Info("task required slots not changed, skip", zap.Int("requiredSlots", task.RequiredSlots))
				continue
			}
			s.logger.Info("modify task required slots", zap.Int("from", task.RequiredSlots), zap.Int64("to", m.To))
			recreateScheduler = true
			task.RequiredSlots = int(m.To)
		case proto.ModifyMaxNodeCount:
			if m.To <= 0 {
				s.logger.Warn("task max-node-count should be greater than 0, skip")
				continue
			}
			s.logger.Info("modify task max-node-count", zap.Int("from", task.MaxNodeCount), zap.Int64("to", m.To))
			task.MaxNodeCount = int(m.To)
		default:
			metaModifies = append(metaModifies, m)
		}
	}
	if len(metaModifies) > 0 {
		s.logger.Info("modify task meta", zap.Stringers("modifies", metaModifies))
		newMeta, err := s.ModifyMeta(task.Meta, metaModifies)
		if err != nil {
			return false, errors.Trace(err)
		}
		task.Meta = newMeta
	}
	if err := s.taskMgr.ModifiedTask(s.ctx, task); err != nil {
		return false, errors.Trace(err)
	}
	task.State = task.ModifyParam.PrevState
	task.ModifyParam = proto.ModifyParam{}
	s.task.Store(task)
	return recreateScheduler, nil
}

func (s *BaseScheduler) onFinished() {
	task := s.GetTask()
	s.logger.Debug("schedule task, task is finished", zap.Stringer("state", task.State))
}

func (s *BaseScheduler) switch2NextStep() error {
	task := s.getTaskClone()
	nextStep := s.GetNextStep(&task.TaskBase)
	s.logger.Info("switch to next step",
		zap.String("current-step", proto.Step2Str(task.Type, task.Step)),
		zap.String("next-step", proto.Step2Str(task.Type, nextStep)),
		zap.Int("required-slots", task.RequiredSlots),
		zap.Int("runtime-slots", task.GetRuntimeSlots()),
	)

	if nextStep == proto.StepDone {
		if err := s.OnDone(s.ctx, s, task); err != nil {
			return errors.Trace(err)
		}
		if err := s.taskMgr.SucceedTask(s.ctx, task); err != nil {
			return errors.Trace(err)
		}
		task.Step = nextStep
		task.State = proto.TaskStateSucceed
		s.task.Store(task)
		onTaskFinished(task.State, task.Error)
		return nil
	}

	nodes := s.nodeMgr.getNodes()
	nodeIDs := filterByScope(nodes, task.TargetScope)
	eligibleNodes, err := getEligibleNodes(s.ctx, s, nodeIDs)
	if err != nil {
		return err
	}
	// Limit the planning hint without restricting the nodes available for placement.
	nodeCnt := len(eligibleNodes)
	if task.MaxNodeCount > 0 {
		nodeCnt = min(nodeCnt, task.MaxNodeCount)
	}

	s.logger.Info("eligible instances", zap.Int("num", nodeCnt))
	if nodeCnt == 0 {
		return errors.New("no available TiDB node to dispatch subtasks")
	}

	metas, err := s.OnNextSubtasksBatch(s.ctx, s, task, nodeCnt, nextStep)
	if err != nil {
		s.logger.Warn("generate part of subtasks failed", zap.Error(err))
		return s.handlePrepareOrPlanErr(err)
	}

	if err = s.scheduleSubTask(task, nextStep, metas, eligibleNodes); err != nil {
		return err
	}
	task.Step = nextStep
	task.State = proto.TaskStateRunning
	// and OnNextSubtasksBatch might change meta of task.
	s.task.Store(task)
	return nil
}

func (s *BaseScheduler) scheduleSubTask(
	task *proto.Task,
	subtaskStep proto.Step,
	metas [][]byte,
	eligibleNodes []string) error {
	s.logger.Info("schedule subtasks",
		zap.Stringer("state", task.State),
		zap.String("step", proto.Step2Str(task.Type, subtaskStep)),
		zap.Int("requiredSlots", task.RequiredSlots),
		zap.Int("subtasks", len(metas)))

	var size uint64
	for _, meta := range metas {
		size += uint64(len(meta))
	}
	// as other fields and generated key and index KV takes space too, we limit
	// the size of subtasks to 80% of the transaction limit.
	limit := max(uint64(float64(kv.TxnTotalSizeLimit.Load())*0.8), 1)
	insertInBatch := size >= limit

	// the scheduled node of the subtask might not be optimal, as we run all
	// scheduler in parallel, and update might be called too many times when
	// multiple tasks are switching to next step.
	// balancer will assign the subtasks to the right instance according to
	// the system load of all nodes.
	if err := s.slotMgr.update(s.ctx, s.nodeMgr, s.taskMgr); err != nil {
		return err
	}
	// Prefer nodes with enough slots, falling back to all eligible nodes if none qualify.
	// Then limit the number of execution nodes to MaxNodeCount.
	adjustedEligibleNodes := s.slotMgr.adjustEligibleNodes(eligibleNodes, task.RequiredSlots)
	if insertInBatch {
		var err error
		adjustedEligibleNodes, err = s.keepExistingStepNodes(task.ID, subtaskStep, eligibleNodes, adjustedEligibleNodes)
		if err != nil {
			return err
		}
	}
	if task.MaxNodeCount > 0 && len(adjustedEligibleNodes) > task.MaxNodeCount {
		adjustedEligibleNodes = adjustedEligibleNodes[:task.MaxNodeCount]
	}
	subTasks := make([]*proto.Subtask, 0, len(metas))
	for i, meta := range metas {
		// our schedule target is to maximize the resource usage of all nodes while
		// fulfilling the target of schedule tasks in the task order, we will try
		// to pack the subtasks of different tasks onto as minimal number of nodes
		// as possible, to allow later tasks of higher required slots can be scheduled
		// and run, so we order nodes, see TaskManager.GetAllNodes and assign the
		// subtask to the instance in a round-robin way.
		// for example:
		//   - we have 2 node N1 and N2 of 8 cores.
		//   - we have 2 tasks T1 and T2, each is of thread 4 and have 1 subtask.
		//   - subtasks of T1 and T2 are all scheduled to N1
		//   - later we have a task T3 of thread 8, we can schedule it to N2.
		pos := i % len(adjustedEligibleNodes)
		instanceID := adjustedEligibleNodes[pos]
		s.logger.Debug("create subtasks", zap.String("instanceID", instanceID))
		subTasks = append(subTasks, proto.NewSubtask(
			subtaskStep, task.ID, task.Type, instanceID, task.RequiredSlots, meta, i+1))
	}
	failpoint.InjectCall("cancelBeforeUpdateTask", task.ID)

	fn := s.taskMgr.SwitchTaskStep
	if insertInBatch {
		// On default, transaction size limit is controlled by tidb_mem_quota_query
		// which is 1G on default, so it's unlikely to reach this limit, but in
		// case user set txn-total-size-limit explicitly, we insert in batch.
		s.logger.Info("subtasks size exceed limit, will insert in batch",
			zap.Uint64("size", size), zap.Uint64("limit", limit))
		fn = s.taskMgr.SwitchTaskStepInBatch
	}

	backoffer := backoff.NewExponential(RetrySQLInterval, 2, RetrySQLMaxInterval)
	return handle.RunWithRetry(s.ctx, RetrySQLTimes, backoffer, s.logger,
		func(context.Context) (bool, error) {
			err := fn(s.ctx, task, proto.TaskStateRunning, subtaskStep, subTasks)
			if goerrors.Is(err, storage.ErrUnstableSubtasks) {
				return false, err
			}
			return true, err
		},
	)
}

// keepExistingStepNodes preserves still-eligible nodes that already hold
// partially inserted subtasks for (taskID, step) ahead of slot-filtered nodes
// before applying MaxNodeCount. This prevents SwitchTaskStepInBatch recovery
// from counting the task's own pending rows as used slots, picking different
// hosts, and exceeding MaxNodeCount once the step becomes runnable.
func (s *BaseScheduler) keepExistingStepNodes(
	taskID int64,
	step proto.Step,
	eligibleNodes []string,
	adjustedEligibleNodes []string,
) ([]string, error) {
	activeSubtasks, err := s.taskMgr.GetActiveSubtasks(s.ctx, taskID)
	if err != nil {
		return nil, err
	}
	existing := make(map[string]struct{})
	for _, st := range activeSubtasks {
		if st.Step == step {
			existing[st.ExecID] = struct{}{}
		}
	}
	if len(existing) == 0 {
		return adjustedEligibleNodes, nil
	}

	// Preserving eligibleNodes order is enough here: previous batches already
	// respected MaxNodeCount and distributed subtasks round-robin.
	res := make([]string, 0, len(eligibleNodes))
	for _, node := range eligibleNodes {
		if _, ok := existing[node]; ok {
			res = append(res, node)
		}
	}
	for _, node := range adjustedEligibleNodes {
		if _, ok := existing[node]; !ok {
			res = append(res, node)
		}
	}
	return res, nil
}

func (s *BaseScheduler) handlePrepareOrPlanErr(err error) error {
	task := s.getTaskClone()
	s.logger.Warn("prepare or generate plan failed", zap.Error(err), zap.Stringer("state", task.State))
	if s.IsRetryableErr(err) {
		dxfmetric.ScheduleEventCounter.WithLabelValues(fmt.Sprint(task.ID), dxfmetric.EventRetry).Inc()
		return err
	}
	return s.revertTask(err)
}

func (s *BaseScheduler) revertTask(taskErr error) error {
	task := s.getTaskClone()
	if err := s.taskMgr.RevertTask(s.ctx, task.ID, task.State, taskErr); err != nil {
		return err
	}
	task.State = proto.TaskStateReverting
	task.Error = taskErr
	s.task.Store(task)
	return nil
}

func (s *BaseScheduler) revertTaskOrManualRecover(taskErr error) error {
	task := s.getTaskClone()
	if task.ExtraParams.ManualRecovery {
		if err := s.taskMgr.AwaitingResolveTask(s.ctx, task.ID, task.State, taskErr); err != nil {
			return err
		}
		task.State = proto.TaskStateAwaitingResolution
		task.Error = taskErr
		s.task.Store(task)
		return nil
	}
	return s.revertTask(taskErr)
}

// MockServerInfo exported for scheduler_test.go
var MockServerInfo atomic.Pointer[[]string]

// GetLiveExecIDs returns all live executor node IDs.
func GetLiveExecIDs(ctx context.Context) ([]string, error) {
	failpoint.Inject("mockTaskExecutorNodes", func() {
		failpoint.Return(*MockServerInfo.Load(), nil)
	})
	serverInfos, err := generateTaskExecutorNodes(ctx)
	if err != nil {
		return nil, err
	}
	execIDs := make([]string, 0, len(serverInfos))
	for _, info := range serverInfos {
		execIDs = append(execIDs, disttaskutil.GenerateExecID(info))
	}
	return execIDs, nil
}

func generateTaskExecutorNodes(ctx context.Context) (serverNodes []*serverinfo.ServerInfo, err error) {
	var serverInfos map[string]*serverinfo.ServerInfo
	_, etcd := ctx.Value("etcd").(bool)
	if intest.InTest && !etcd {
		serverInfos = infosync.MockGlobalServerInfoManagerEntry.GetAllServerInfo()
	} else {
		serverInfos, err = infosync.GetAllServerInfo(ctx)
	}
	if err != nil {
		return nil, err
	}
	if len(serverInfos) == 0 {
		return nil, errors.New("not found instance")
	}

	serverNodes = make([]*serverinfo.ServerInfo, 0, len(serverInfos))
	for _, serverInfo := range serverInfos {
		serverNodes = append(serverNodes, serverInfo)
	}
	return serverNodes, nil
}

// GetPreviousSubtaskMetas get subtask metas from specific step.
func (s *BaseScheduler) GetPreviousSubtaskMetas(taskID int64, step proto.Step) ([][]byte, error) {
	previousSubtasks, err := s.taskMgr.GetAllSubtasksByStepAndState(s.ctx, taskID, step, proto.SubtaskStateSucceed)
	if err != nil {
		s.logger.Warn("get previous succeed subtask failed",
			zap.String("step", proto.Step2Str(s.GetTask().Type, step)))
		return nil, err
	}
	previousSubtaskMetas := make([][]byte, 0, len(previousSubtasks))
	for _, subtask := range previousSubtasks {
		previousSubtaskMetas = append(previousSubtaskMetas, subtask.Meta)
	}
	return previousSubtaskMetas, nil
}

// GetPreviousSubtaskSummary gets previous subtask summaries.
func (s *BaseScheduler) GetPreviousSubtaskSummary(taskID int64, step proto.Step) ([]*execute.SubtaskSummary, error) {
	return s.taskMgr.GetAllSubtaskSummaryByStep(s.ctx, taskID, step)
}

// WithNewSession executes the function with a new session.
func (s *BaseScheduler) WithNewSession(fn func(se sessionctx.Context) error) error {
	return s.taskMgr.WithNewSession(fn)
}

// WithNewTxn executes the fn in a new transaction.
func (s *BaseScheduler) WithNewTxn(ctx context.Context, fn func(se sessionctx.Context) error) error {
	return s.taskMgr.WithNewTxn(ctx, fn)
}

// GetTaskMgr returns the task manager.
func (s *BaseScheduler) GetTaskMgr() TaskManager {
	return s.taskMgr
}

// GetNodesInScope returns the managed nodes in the target scope of the task, sorted by host.
func (s *BaseScheduler) GetNodesInScope() []string {
	return filterByScope(s.nodeMgr.getNodes(), s.GetTask().TargetScope)
}

func (*BaseScheduler) isStepSucceed(cntByStates map[proto.SubtaskState]int64) bool {
	_, ok := cntByStates[proto.SubtaskStateSucceed]
	return len(cntByStates) == 0 || (len(cntByStates) == 1 && ok)
}

// GetLogger returns the logger.
func (s *BaseScheduler) GetLogger() *zap.Logger {
	return s.logger
}

// getEligibleNodes returns the eligible(live) nodes for the task.
// if the task can only be scheduled to some specific nodes, return them directly,
// we don't care liveliness of them.
func getEligibleNodes(ctx context.Context, sch Scheduler, managedNodes []string) ([]string, error) {
	serverNodes, err := sch.GetEligibleInstances(ctx, sch.GetTask())
	if err != nil {
		return nil, err
	}
	logutil.BgLogger().Debug("eligible instances", zap.Int("num", len(serverNodes)))
	if len(serverNodes) == 0 {
		serverNodes = managedNodes
	}

	return serverNodes, nil
}

func onTaskFinished(state proto.TaskState, taskErr error) {
	// when task finishes, we classify the finished tasks into succeed/failed/cancelled/data-error.
	metricState := getMetricState(state, taskErr)
	if len(metricState) > 0 {
		dxfmetric.FinishedTaskCounter.WithLabelValues(metricStateAll).Inc()
		dxfmetric.FinishedTaskCounter.WithLabelValues(metricState).Inc()
	}
}

func getMetricState(state proto.TaskState, taskErr error) string {
	switch state {
	case proto.TaskStateSucceed:
		return state.String()
	case proto.TaskStateFailed:
		return state.String()
	case proto.TaskStateReverted:
		if classification := storage.ClassifyTaskError(state, taskErr); classification != "" {
			return classification
		}
		return proto.TaskStateFailed.String()
	default:
		return ""
	}
}

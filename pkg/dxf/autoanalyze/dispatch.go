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

package autoanalyze

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sysproctrack"
	statsautoanalyze "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze"
	statslogutil "github.com/pingcap/tidb/pkg/statistics/handle/logutil"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"go.uber.org/zap"
)

const (
	// cancelRetryInterval is how long to wait before trying to cancel a task again.
	cancelRetryInterval = time.Second
	// cancelWaitTimeout is how long a killed statement waits for the end of its task. DXF stops a
	// cancelled task within seconds; the limit ends the wait if this node cannot read the task.
	cancelWaitTimeout = 10 * time.Second
)

// waitingProcess is implemented by the sessions that can show a statement while they only wait
// for the task that runs it.
type waitingProcess interface {
	ForgetLastStatement()
	ShowAsRunning(sql string) (done func())
}

// Register registers the auto-analyze task type to DXF.
func Register() {
	scheduler.RegisterSchedulerFactory(proto.AutoAnalyze,
		func(ctx context.Context, task *proto.Task, param scheduler.Param) scheduler.Scheduler {
			return newScheduler(ctx, task, param)
		},
	)
	taskexecutor.RegisterTaskType(proto.AutoAnalyze,
		func(ctx context.Context, task *proto.Task, param taskexecutor.Param) taskexecutor.TaskExecutor {
			return newTaskExecutor(ctx, task, param)
		},
	)
}

// Dispatcher runs the auto-analyze statements of a stats handle as DXF tasks.
type Dispatcher struct {
	statsCache       statstypes.StatsCacheLoader
	procIDs          statsutil.AutoAnalyzeProcIDGenerator
	sysProcTracker   sysproctrack.Tracker
	killedByShutdown func() bool
}

// NewDispatcher creates a Dispatcher. The dispatcher tracks each wait in sysProcTracker under an ID
// from procIDs, and loads the new stats into statsCache after a task succeeds. After a kill for
// which killedByShutdown reports true, it leaves the task running.
func NewDispatcher(
	statsCache statstypes.StatsCacheLoader,
	procIDs statsutil.AutoAnalyzeProcIDGenerator,
	sysProcTracker sysproctrack.Tracker,
	killedByShutdown func() bool,
) *Dispatcher {
	return &Dispatcher{
		statsCache:       statsCache,
		procIDs:          procIDs,
		sysProcTracker:   sysProcTracker,
		killedByShutdown: killedByShutdown,
	}
}

// Dispatch implements exec.Dispatcher.
func (d *Dispatcher) Dispatch(
	sctx sessionctx.Context,
	tableID int64,
	sql string,
	params ...any,
) error {
	tblInfo, ok := sctx.GetLatestInfoSchema().TableInfoByID(tableID)
	if !ok {
		return errors.Errorf("table %d does not exist", tableID)
	}
	taskMeta, err := newTaskMeta(tblInfo, sql, params)
	if err != nil {
		return err
	}
	return runAsTask(sctx, d.statsCache, d.procIDs, d.sysProcTracker, d.killedByShutdown, taskMeta)
}

// runAsTask runs the statement as a DXF task and waits for it as an auto-analyze process,
// so that the slot of tidb_auto_analyze_concurrency stays taken and a kill reaches the task.
func runAsTask(
	sctx sessionctx.Context,
	statsCache statstypes.StatsCacheLoader,
	procIDs statsutil.AutoAnalyzeProcIDGenerator,
	sysProcTracker sysproctrack.Tracker,
	killedByShutdown func() bool,
	taskMeta *TaskMeta,
) error {
	taskMgr, err := storage.GetDXFSvcTaskMgr()
	if err != nil {
		// DXF is not ready on this node yet. The priority queue analyzes the table again later.
		return errors.Trace(err)
	}

	sessVars := sctx.GetSessionVars()
	procID := procIDs.AutoAnalyzeProcID()
	defer procIDs.ReleaseAutoAnalyzeProcID(procID)
	taskMeta.ProcessID = procID
	meta, err := json.Marshal(taskMeta)
	if err != nil {
		return errors.Trace(err)
	}
	// The session still holds the runaway checker of its last statement, whose old deadline would
	// get the waiting process killed. Drop it before Track makes the session visible.
	forgetLastStatement(sctx)
	tracker := statsutil.NewAutoAnalyzeTracker(sysProcTracker.Track, sysProcTracker.UnTrack)
	if err := tracker.Track(procID, sctx); err != nil {
		return errors.Trace(err)
	}
	// Untracking also resets the killer, so no kill signal is left to the next
	// user of the session.
	defer tracker.UnTrack(procID)
	// Tracking resets the killer, so the channel must be taken after it.
	killed := sessVars.SQLKiller.GetKillEventChan()
	defer showAsRunning(sctx, taskMeta)()
	// A graceful shutdown sets the flag, then kills the processes that show. A process that shows
	// only after that kill stops here: no later kill would end its wait.
	if killedByShutdown() {
		return errors.New("auto analyze stopped because TiDB shuts down")
	}

	keyspace := sctx.GetStore().GetKeyspace()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalDistTask)
	if kv.IsUserKS(sctx.GetStore()) {
		// A DXF service node cannot ask the nodes of this keyspace to flush their
		// stats deltas, so flush them before submitting, as ANALYZE does.
		// TODO: rows written while the task waits for a node can be counted two times. Let the
		// DXF node broadcast the flush to this keyspace right before ANALYZE reads.
		if err := flushStatsDelta(sctx, taskMeta); err != nil {
			return errors.Annotate(err, "flush stats delta before dispatching auto analyze")
		}
	}
	// The task keys of a table share a prefix, by which activeTask finds them,
	// and end in a UUID: DXF refuses a key that an earlier task has used.
	keyPrefix := fmt.Sprintf("%s/%s/%d/", keyspace, proto.AutoAnalyze, taskMeta.TableID)
	start := time.Now()
	// A stats owner that shut down or failed can have left a task that covers
	// this statement. If that task succeeds, the statement is done.
	task, err := activeTask(ctx, taskMgr, keyPrefix, taskMeta)
	if err != nil {
		return errors.Trace(err)
	}
	failpoint.InjectCall("afterFindActiveTask")
	adopted := task != nil
	if adopted {
		_, waitErr := waitTask(ctx, task, killed, killedByShutdown)
		adopted = waitErr == nil
	}
	stopped := false
	if !adopted {
		// A kill up to here ends the statement before it has a task of its own.
		if killErr := sessVars.SQLKiller.HandleSignal(); killErr != nil {
			return killErr
		}
		task, err = submitTask(ctx, keyPrefix+uuid.NewString(), keyspace, meta)
		if err != nil {
			return err
		}
		stopped, err = waitTask(ctx, task, killed, killedByShutdown)
	}
	if err == nil {
		// The statement ran on another node, which does not update the stats cache of this node.
		// Without this load, the priority queue can analyze the table again from the old stats.
		err = loadTableStats(ctx, sctx, statsCache, taskMeta.TableID)
	}
	if killErr := sessVars.SQLKiller.HandleSignal(); killErr != nil {
		err = killErr
	}
	if stopped && kerneltype.IsNextGen() {
		failLeftJobs(sctx, taskMeta, procID)
	}
	statslogutil.StatsLogger().Info("auto analyze dispatched through DXF",
		zap.Int64("taskID", task.ID), zap.String("taskKey", task.Key), zap.Bool("adopted", adopted),
		zap.String("sql", taskMeta.SQL), zap.Strings("params", taskMeta.Params),
		zap.Duration("cost", time.Since(start)), zap.Error(err))
	return err
}

// flushStatsDelta makes the TiDB nodes of this keyspace flush their stats deltas of the table.
func flushStatsDelta(sctx sessionctx.Context, meta *TaskMeta) error {
	is := sctx.GetLatestInfoSchema()
	dbInfo, dbExists := is.SchemaByID(meta.DBID)
	tblInfo, tblExists := is.TableInfoByID(meta.TableID)
	if !dbExists || !tblExists {
		return errors.Errorf("table %d does not exist", meta.TableID)
	}
	return executor.FlushTableStatsDeltaForAnalyze(statsutil.StatsCtx, sctx, dbInfo.Name, tblInfo.Name)
}

// loadTableStats loads the stats of the table and its partitions from the
// storage into statsCache.
func loadTableStats(ctx context.Context, sctx sessionctx.Context, statsCache statstypes.StatsCacheLoader, tableID int64) error {
	is := sctx.GetLatestInfoSchema().(infoschema.InfoSchema)
	tblInfo, ok := is.TableInfoByID(tableID)
	if !ok {
		// Nothing to load for a table that is gone.
		return nil
	}
	ids := []int64{tblInfo.ID}
	if pi := tblInfo.GetPartitionInfo(); pi != nil {
		for _, def := range pi.Definitions {
			ids = append(ids, def.ID)
		}
	}
	return errors.Trace(statsCache.Update(ctx, is, ids...))
}

// forgetLastStatement drops what the session keeps of its last statement. The runaway checker of
// that statement has a deadline in the past, and it would get the waiting process killed.
func forgetLastStatement(sctx sessionctx.Context) {
	proc, ok := sctx.(waitingProcess)
	intest.Assert(ok, "the session cannot drop the state of its last statement")
	if ok {
		proc.ForgetLastStatement()
	}
}

// showAsRunning shows the statement as the running query of the session until done is called.
// The process list of this node then shows it, and tidb_max_auto_analyze_time applies to it.
func showAsRunning(sctx sessionctx.Context, meta *TaskMeta) (done func()) {
	proc, ok := sctx.(waitingProcess)
	intest.Assert(ok, "the session cannot show the statement of the task")
	if !ok {
		return func() {}
	}
	sql, err := sqlescape.EscapeSQL(meta.SQL, meta.args()...)
	if err != nil {
		sql = meta.SQL
	}
	return proc.ShowAsRunning(sql)
}

// newTaskMeta builds the task meta of the statement. The meta holds identifiers only.
func newTaskMeta(tblInfo *model.TableInfo, sql string, params []any) (*TaskMeta, error) {
	meta := &TaskMeta{
		SQL:     sql,
		Params:  make([]string, 0, len(params)),
		DBID:    tblInfo.DBID,
		TableID: tblInfo.ID,
	}
	for _, p := range params {
		s, ok := p.(string)
		if !ok {
			return nil, errors.Errorf("unexpected parameter %v of the auto analyze statement", p)
		}
		meta.Params = append(meta.Params, s)
	}
	return meta, nil
}

// activeTask returns a pending or running task that covers the statement of meta, or nil. Matching
// keyPrefix is not enough: a former stats owner can have left a task of the table that runs
// another statement, for example one that analyzes other partitions.
func activeTask(ctx context.Context, taskMgr *storage.TaskManager, keyPrefix string, meta *TaskMeta) (*proto.TaskBase, error) {
	tasks, err := taskMgr.GetActiveTasksByKeyPrefix(ctx, keyPrefix)
	if err != nil {
		return nil, err
	}
	for _, task := range tasks {
		if meta.coveredBy(task.Meta) {
			return &task.TaskBase, nil
		}
	}
	return nil, nil
}

// submitTask submits the statement as a task that runs on one node.
func submitTask(ctx context.Context, taskKey, keyspace string, meta []byte) (*proto.TaskBase, error) {
	// The task asks for one slot whatever the build concurrency of its statement
	// is: the scan and the sampling of ANALYZE, most of its work, run in TiKV.
	// It is non-preemptible: an interrupted statement must run again from the start.
	task, err := handle.SubmitTaskWithExtraParams(ctx, taskKey, proto.AutoAnalyze, keyspace, 1, targetScope(), 1,
		proto.ExtraParams{NonPreemptible: true}, meta)
	if err != nil {
		// The task may have been created, do not leave it running unobserved.
		if cancelErr := handle.CancelTask(ctx, taskKey); cancelErr != nil {
			statslogutil.StatsLogger().Warn("cancel auto analyze task failed", zap.String("taskKey", taskKey), zap.Error(cancelErr))
		}
		return nil, errors.Trace(err)
	}
	return &task.TaskBase, nil
}

// targetScope returns the scope of the nodes that run the tasks. On the classic kernel it is empty:
// DXF then prefers the background nodes, and the scope of the stats owner does not limit the tasks.
func targetScope() string {
	if kerneltype.IsNextGen() {
		return handle.NextGenTargetScope
	}
	return ""
}

// waitTask waits until the task succeeds, and reports whether the task has stopped. A kill also
// cancels the task and waits for its end, at most cancelWaitTimeout. If the kill comes from the
// shutdown of this node, the task is not cancelled, and only the wait ends.
func waitTask(ctx context.Context, task *proto.TaskBase, killed <-chan struct{}, killedByShutdown func() bool) (stopped bool, _ error) {
	waitCtx, stopWaiting := context.WithCancel(ctx)
	defer stopWaiting()
	// The wait blocks this goroutine, so a helper goroutine ends it at a kill.
	go func() {
		select {
		case <-killed:
			stopWaiting()
		case <-waitCtx.Done():
		}
	}()
	stoppedTask, err := handle.WaitTaskDoneOrPausedWithResult(waitCtx, task.ID)
	// At a shutdown, keep the task: the next stats owner waits for it. The task fails only if
	// this node runs the subtask, because the shutdown also kills that statement.
	if err != nil && waitCtx.Err() != nil && !killedByShutdown() {
		cancelCtx, cancel := context.WithTimeout(ctx, cancelWaitTimeout)
		defer cancel()
		cancelTask(cancelCtx, task.Key)
		stoppedTask, err = handle.WaitTaskDoneOrPausedWithResult(cancelCtx, task.ID)
	}
	if err != nil {
		// A task that did not succeed comes with an error.
		return stoppedTask != nil, errors.Trace(err)
	}
	if stoppedTask.State != proto.TaskStateSucceed {
		return true, errors.Errorf("auto analyze task %d stopped with state %s", task.ID, stoppedTask.State)
	}
	return true, nil
}

// failLeftJobs fails the unfinished jobs that a crashed next-gen DXF service node leaves. The
// periodic cleanup skips them if the node restarts with the same IP:Port.
func failLeftJobs(sctx sessionctx.Context, meta *TaskMeta, procID uint64) {
	is := sctx.GetLatestInfoSchema()
	dbInfo, dbExists := is.SchemaByID(meta.DBID)
	tblInfo, tblExists := is.TableInfoByID(meta.TableID)
	if !dbExists || !tblExists {
		return
	}
	if err := statsautoanalyze.FailUnfinishedAnalyzeJobs(sctx, dbInfo.Name.O, tblInfo.Name.O, procID); err != nil {
		statslogutil.StatsLogger().Warn("fail the jobs left by an auto analyze task failed",
			zap.Int64("tableID", meta.TableID), zap.Error(err))
	}
}

// cancelTask cancels the task, and tries again on failure until ctx is done.
func cancelTask(ctx context.Context, taskKey string) {
	for {
		err := handle.CancelTask(ctx, taskKey)
		if err == nil {
			return
		}
		statslogutil.StatsLogger().Warn("cancel auto analyze task failed", zap.String("taskKey", taskKey), zap.Error(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(cancelRetryInterval):
		}
	}
}

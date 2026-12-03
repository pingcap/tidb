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

package autoanalyze_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/autoanalyze"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/resourcegroup/runaway"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/exec"
	statstestutil "github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	statsutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestAutoAnalyzeThroughDXF(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, index idx(a))")
	tk.MustExec("insert into t values (1), (2), (3)")
	exec.EnableDistTaskAutoAnalyze.Store(true)
	defer exec.EnableDistTaskAutoAnalyze.Store(false)
	// The stats owner has a service scope of its own, which the tasks must not follow.
	vardef.ServiceScope.Store("stats-owner")
	defer vardef.ServiceScope.Store("")
	targetScope := ""
	if kerneltype.IsNextGen() {
		targetScope = handle.NextGenTargetScope
	}

	ctx := context.Background()
	h := dom.StatsHandle()
	require.NoError(t, statstestutil.HandleNextDDLEventWithTxn(h))
	tk.MustExec("flush stats_delta *.*")
	require.NoError(t, h.Cache().Update(ctx, dom.InfoSchema()))
	tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	// autoAnalyze runs the statement the way the priority queue does.
	runner := exec.NewRunner(h.ProcIDs(), dom.SysProcTracker(), autoanalyze.NewDispatcher(h.Cache(), h.ProcIDs(), dom.SysProcTracker(), dom.AutoAnalyzeStopped))
	autoAnalyze := func(tableID int64, sql string, params ...any) bool {
		var ok bool
		require.NoError(t, statsutil.CallWithSCtx(h.Pool().SPool(), func(sctx sessionctx.Context) error {
			ok = runner.AutoAnalyze(sctx, statistics.Version2, false, tableID, sql, params...)
			return nil
		}))
		return ok
	}
	const allTasks = "select type, state, concurrency, target_scope, json_extract(extra_params, '$.non_preemptible') from mysql.tidb_global_task union all " +
		"select type, state, concurrency, target_scope, json_extract(extra_params, '$.non_preemptible') from mysql.tidb_global_task_history"
	const finishedJobs = "select count(*) from mysql.analyze_jobs " +
		"where table_name = 't' and job_info like 'auto analyze%' and state = 'finished'"
	succeededTask := fmt.Sprintf("AutoAnalyze succeed 1 %s true", targetScope)
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()
	// The scheduler has placed the task when it is about to create the subtask.
	var placedBeforeSubtask atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/scheduler/cancelBeforeUpdateTask", func(int64) {
		placedBeforeSubtask.Store(int64(autoanalyze.PlacedTasks()))
	})

	// The statement can run on another node, which does not update the cache of the stats
	// owner. The test has one node, so it drops the cache after the subtask to get that state.
	const afterSubtask = "github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/afterRunSubtask"
	testfailpoint.EnableCall(t, afterSubtask, func(taskexecutor.TaskExecutor, *error, context.Context) {
		h.ClearForTest()
	})

	require.True(t, h.AutoAnalyze().HandleAutoAnalyze())
	testfailpoint.Disable(t, afterSubtask)

	// The statement went through DXF and succeeded there, as a non-preemptible task
	// with one slot and outside the scope of the stats owner.
	tk.MustQuery(allTasks).Check(testkit.Rows(succeededTask))
	// The scheduler held a place for the task, and has released it.
	require.EqualValues(t, 1, placedBeforeSubtask.Load())
	require.Zero(t, autoanalyze.PlacedTasks())
	// It is still recorded as an auto analyze job, and the dispatcher has loaded the
	// new stats into the cache of the stats owner.
	tk.MustQuery(finishedJobs).Check(testkit.Rows("1"))
	require.Equal(t, int64(3), h.GetPhysicalTableStats(tblInfo.ID, tblInfo).RealtimeCount)

	// Another stats owner has left a task for the table. If it runs the same
	// statement, or the same statement on more partitions in any order, this
	// statement waits for it and submits nothing. If it runs another statement,
	// this one submits its own task while that one is active.
	tk.MustExec("create table pt (a int) partition by range (a) (partition p0 values less than (10), " +
		"partition p1 values less than (20), partition p2 values less than (30))")
	keyspace := store.GetKeyspace()
	dxfCtx := kv.WithInternalSourceType(ctx, kv.InternalDistTask)
	const activeTasks = "select count(*) from mysql.tidb_global_task where state in ('pending', 'running')"
	const partitions = "analyze table %n.%n partition %n, %n"
	for i, c := range []struct {
		table     string
		sql       string
		params    []string
		newSQL    string
		newParams []any
		adopted   bool
	}{
		{"t", "analyze table %n.%n", []string{"test", "t"}, "analyze table %n.%n", []any{"test", "t"}, true},
		{"t", "analyze table %n.%n index %n", []string{"test", "t", "idx"}, "analyze table %n.%n", []any{"test", "t"}, false},
		{"pt", partitions, []string{"test", "pt", "p0", "p1"}, "analyze table %n.%n partition %n", []any{"test", "pt", "p1"}, true},
		{"pt", partitions, []string{"test", "pt", "p1", "p0"}, partitions, []any{"test", "pt", "p0", "p1"}, true},
		{"pt", partitions, []string{"test", "pt", "p0", "p1"}, partitions, []any{"test", "pt", "p1", "p2"}, false},
	} {
		caseTbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr(c.table))
		require.NoError(t, err)
		caseInfo := caseTbl.Meta()
		// The task of the other owner starts when release is closed. The timeout
		// only lets the test fail instead of hang.
		release := make(chan struct{})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/beforeCallStartTaskExecutor",
			func(*proto.TaskBase) {
				select {
				case <-release:
				case <-time.After(30 * time.Second):
				}
			},
		)
		meta, err := json.Marshal(&autoanalyze.TaskMeta{SQL: c.sql, Params: c.params, DBID: caseInfo.DBID, TableID: caseInfo.ID})
		require.NoError(t, err)
		tasks := len(tk.MustQuery(allTasks).Rows())
		taskKey := fmt.Sprintf("%s/%s/%d/other-owner-%d", keyspace, proto.AutoAnalyze, caseInfo.ID, i)
		// The other owner submits the task as the dispatcher does.
		_, err = handle.SubmitTaskWithExtraParams(dxfCtx, taskKey, proto.AutoAnalyze, keyspace, 1, targetScope, 1,
			proto.ExtraParams{NonPreemptible: true}, meta)
		require.NoError(t, err)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/autoanalyze/afterFindActiveTask", func() {
			if c.adopted {
				close(release)
			}
		})
		newTasks := 1
		if !c.adopted {
			newTasks = 2
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/dxf/framework/handle/afterDXFTaskSubmitted", func() {
				tk.MustQuery(activeTasks).Check(testkit.Rows("2"))
				close(release)
			})
		}
		require.True(t, autoAnalyze(caseInfo.ID, c.newSQL, c.newParams...))
		if c.adopted {
			// The statement has waited for the task of the other owner.
			tk.MustQuery(activeTasks).Check(testkit.Rows("0"))
		} else {
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/dxf/framework/handle/afterDXFTaskSubmitted")
			// The statement has waited for its own task only. The other one can still run.
			require.Eventually(t, func() bool {
				return tk.MustQuery(activeTasks).Rows()[0][0] == "0"
			}, 30*time.Second, 50*time.Millisecond)
		}
		tk.MustQuery(allTasks).Check(testkit.Rows(slices.Repeat([]string{succeededTask}, tasks+newTasks)...))
	}

	// The schedulers have released the places of all these tasks.
	require.Zero(t, autoanalyze.PlacedTasks())
	// The storage shows the same used slots to all four tasks. Each task also counts the places
	// of the tasks before it, so the tasks spread over the nodes. Without that, all would go to b.
	nodes := []string{"a", "b"}
	usedSlots := map[string]int{"a": 1}
	firstNodes := make([]string, 0, 4)
	for taskID := int64(1); taskID <= 4; taskID++ {
		firstNodes = append(firstNodes, autoanalyze.PlaceTask(taskID, nodes, usedSlots)[0])
	}
	require.Equal(t, []string{"b", "a", "b", "a"}, firstNodes)
	// A task that is placed again does not count its own place.
	require.Equal(t, []string{"a", "b"}, autoanalyze.PlaceTask(4, nodes, usedSlots))
	// A released place no longer counts.
	for taskID := int64(1); taskID <= 4; taskID++ {
		autoanalyze.ReleaseTask(taskID)
	}
	require.Zero(t, autoanalyze.PlacedTasks())

	// The statement goes to the node with the fewest used slots. With equal used slots, tasks
	// with consecutive IDs start at consecutive nodes of the list.
	nodes = []string{"a", "b", "c"}
	require.Equal(t, []string{"a", "b", "c"}, autoanalyze.OrderByUsedSlots(nodes, nil, 3))
	require.Equal(t, []string{"b", "c", "a"}, autoanalyze.OrderByUsedSlots(nodes, nil, 4))
	// Only the nodes with equal used slots rotate. A node without an entry, as b, has zero used
	// slots, and an entry of a node outside the list, as other-scope, is ignored.
	nodes = []string{"a", "b", "c", "d"}
	usedSlots = map[string]int{"a": 3, "c": 5, "d": 0, "other-scope": 1}
	require.Equal(t, []string{"b", "d", "a", "c"}, autoanalyze.OrderByUsedSlots(nodes, usedSlots, 4))
	require.Equal(t, []string{"d", "b", "a", "c"}, autoanalyze.OrderByUsedSlots(nodes, usedSlots, 7))
}

// TestKillDispatchedAutoAnalyze kills the auto-analyze process of the stats
// owner while the statement runs as a DXF task. A kill must cancel the task,
// except a kill by the graceful shutdown of the stats owner.
func TestKillDispatchedAutoAnalyze(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int) partition by range (a) " +
		"(partition p0 values less than (2), partition p1 values less than (10))")
	tk.MustExec("insert into t values (1), (2), (3)")
	exec.EnableDistTaskAutoAnalyze.Store(true)
	defer exec.EnableDistTaskAutoAnalyze.Store(false)
	ctx := context.Background()
	h := dom.StatsHandle()
	require.NoError(t, statstestutil.HandleNextDDLEventWithTxn(h))
	tk.MustExec("flush stats_delta *.*")
	tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.NoError(t, h.Cache().Update(ctx, dom.InfoSchema()))
	statistics.AutoAnalyzeMinCnt = 0
	defer func() {
		statistics.AutoAnalyzeMinCnt = 1000
	}()
	const allTasks = "select type, state from mysql.tidb_global_task union all " +
		"select type, state from mysql.tidb_global_task_history"
	const statement = "analyze table `test`.`t` partition `p0`, `p1`"
	runner := exec.NewRunner(h.ProcIDs(), dom.SysProcTracker(), autoanalyze.NewDispatcher(h.Cache(), h.ProcIDs(), dom.SysProcTracker(), dom.AutoAnalyzeStopped))
	analyze := func(sctx sessionctx.Context) bool {
		return runner.AutoAnalyze(sctx, statistics.Version2, false,
			tbl.Meta().ID,
			"analyze table %n.%n partition %n, %n", "test", "t", "p0", "p1")
	}

	// The process that waits for a task shows nothing of the last statement of its session: the
	// runaway checker would get the process killed, and the start TS would hold back GC.
	const afterFindActiveTask = "github.com/pingcap/tidb/pkg/dxf/autoanalyze/afterFindActiveTask"
	require.NoError(t, statsutil.CallWithSCtx(h.Pool().SPool(), func(sctx sessionctx.Context) error {
		// The last statement of the session had a plan, a start TS and a runaway checker.
		_, _, err := statsutil.ExecRows(sctx, "select count from mysql.stats_meta where table_id = %?", tbl.Meta().ID)
		require.NoError(t, err)
		sctx.GetSessionVars().StmtCtx.RunawayChecker = &runaway.Checker{}
		require.NotNil(t, sctx.ShowProcess().Plan)
		require.NotZero(t, sctx.GetSessionVars().TxnCtx.StartTS)
		testfailpoint.EnableCall(t, afterFindActiveTask, func() {
			processes := dom.SysProcTracker().GetSysProcessList()
			require.Len(t, processes, 1)
			for id, info := range processes {
				require.Equal(t, statement, info.Info)
				require.Nil(t, info.RunawayChecker)
				require.Nil(t, info.Plan)
				require.Zero(t, info.CurTxnStartTS)
				dom.SysProcTracker().KillSysProcess(id)
			}
		})
		// The kill comes between the lookup of an active task and the submit: there is no task.
		require.False(t, analyze(sctx))
		return nil
	}))
	tk.MustQuery(allTasks).Check(testkit.Rows())
	require.Empty(t, dom.SysProcTracker().GetSysProcessList())

	// When the dispatcher has looked for an active task, no task runs the statement yet. The
	// only auto-analyze process is then the one that waits, and the hook takes its ID.
	var waiting atomic.Uint64
	testfailpoint.EnableCall(t, afterFindActiveTask, func() {
		for id := range dom.SysProcTracker().GetSysProcessList() {
			waiting.Store(id)
		}
	})
	// waitForStatement waits until the statement runs: a second auto-analyze process then shows
	// the same statement as the waiting process. It returns the ID of the waiting process.
	waitForStatement := func() uint64 {
		require.Eventually(t, func() bool {
			processes := dom.SysProcTracker().GetSysProcessList()
			waitingInfo, ok := processes[waiting.Load()]
			if !ok || len(processes) != 2 {
				return false
			}
			for _, info := range processes {
				if info.Info != waitingInfo.Info {
					return false
				}
			}
			return true
		}, 30*time.Second, 50*time.Millisecond)
		return waiting.Load()
	}

	// The statement blocks until it is killed.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockSlowAnalyzeV2", "return")
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.AutoAnalyze().HandleAutoAnalyze()
	}()
	waitingID := waitForStatement()
	// The task has one slot, which does not limit the statement: it analyzes both
	// partitions at once, as tidb_auto_build_stats_concurrency allows.
	const runningTask = "select concurrency from mysql.tidb_global_task where state = 'running'"
	tk.MustQuery(runningTask).Check(testkit.Rows("1"))
	require.Eventually(t, func() bool {
		return tk.MustQuery("select count(*) from mysql.analyze_jobs where state = 'running'").Rows()[0][0] == "2"
	}, 30*time.Second, 50*time.Millisecond)
	// A DXF service node that stops during the statement leaves its job running, with the ID
	// of the waiting process.
	tk.MustExec("insert into mysql.analyze_jobs (table_schema, table_name, job_info, state, instance, process_id) "+
		"values ('test', 't', 'left running', 'running', '10.0.0.9:4000', ?)", waitingID)
	dom.SysProcTracker().KillSysProcess(waitingID)

	select {
	case <-done:
	case <-time.After(60 * time.Second):
		require.FailNow(t, "the auto analyze did not stop after it was killed")
	}
	// The dispatcher waits for the end of a cancelled task for a limited time only, so the task
	// can still be on its way to the reverted state here.
	require.Eventually(t, func() bool {
		tasks := tk.MustQuery(allTasks).Rows()
		return len(tasks) == 1 && tasks[0][0] == "AutoAnalyze" && tasks[0][1] == "reverted" &&
			len(dom.SysProcTracker().GetSysProcessList()) == 0
	}, 30*time.Second, 50*time.Millisecond)
	// The task carried the ID of the waiting process, which a KILL can reach.
	tk.MustQuery("select json_extract(convert(meta using utf8mb4), '$.process_id') from (select meta from mysql.tidb_global_task " +
		"union all select meta from mysql.tidb_global_task_history) tasks").Check(testkit.Rows(fmt.Sprint(waitingID)))
	// The job fails when the task stops. Only a service node of the next-gen kernel shows that ID.
	if kerneltype.IsNextGen() {
		tk.MustQuery("select state from mysql.analyze_jobs where job_info = 'left running'").Check(testkit.Rows("failed"))
	}
	tk.MustExec("delete from mysql.analyze_jobs where job_info = 'left running'")

	// The stats owner shuts down gracefully. The test kills only the process that waits for the
	// task, as for a task that runs on another node. The wait ends, and the task continues.
	analyzed := make(chan bool, 1)
	go func() {
		_ = statsutil.CallWithSCtx(h.Pool().SPool(), func(sctx sessionctx.Context) error {
			analyzed <- analyze(sctx)
			return nil
		})
	}()
	waitingID = waitForStatement()
	dom.StopAutoAnalyze()
	dom.SysProcTracker().KillSysProcess(waitingID)
	select {
	case ok := <-analyzed:
		require.False(t, ok)
	case <-time.After(60 * time.Second):
		require.FailNow(t, "the auto analyze did not stop when the stats owner shut down")
	}
	tk.MustQuery(runningTask).Check(testkit.Rows("1"))
	running := dom.SysProcTracker().GetSysProcessList()
	require.Len(t, running, 1)

	// Stop the statement, which blocks until it is killed.
	for id := range running {
		dom.SysProcTracker().KillSysProcess(id)
	}
	require.Eventually(t, func() bool {
		return len(tk.MustQuery(runningTask).Rows()) == 0 && len(dom.SysProcTracker().GetSysProcessList()) == 0
	}, 30*time.Second, 50*time.Millisecond)

	// A statement that starts after the shutdown kill submits no task: no later kill would end
	// its wait, which can then block the shutdown.
	tasks := len(tk.MustQuery(allTasks).Rows())
	go func() {
		_ = statsutil.CallWithSCtx(h.Pool().SPool(), func(sctx sessionctx.Context) error {
			analyzed <- analyze(sctx)
			return nil
		})
	}()
	select {
	case ok := <-analyzed:
		require.False(t, ok)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the auto analyze waited for a task after the shutdown kill")
	}
	require.Len(t, tk.MustQuery(allTasks).Rows(), tasks)
}

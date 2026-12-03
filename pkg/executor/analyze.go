// Copyright 2017 PingCAP, Inc.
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

package executor

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/statistics/handle/analyze"
	statslogutil "github.com/pingcap/tidb/pkg/statistics/handle/logutil"
	statstypes "github.com/pingcap/tidb/pkg/statistics/handle/types"
	handleutil "github.com/pingcap/tidb/pkg/statistics/handle/util"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/tiancaiamao/gp"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

var _ exec.Executor = &AnalyzeExec{}

// AnalyzeExec represents Analyze executor.
type AnalyzeExec struct {
	exec.BaseExecutor
	tasks      []*analyzeTask
	wg         *util.WaitGroupPool
	opts       map[ast.AnalyzeOptionType]uint64
	OptionsMap map[int64]core.V2AnalyzeOptions
	gp         *gp.Pool
	// errExitCh is used to notice the worker that the whole analyze task is finished when to meet error.
	errExitCh chan struct{}
	// sampledNDVThreshold is tidb_analyze_sampled_ndv_threshold of the session
	// keyspace, read one time, so that all tasks of the statement use one value.
	sampledNDVThreshold int64
}

var (
	// RandSeed is the seed for randing package.
	// It's public for test.
	RandSeed = int64(1)

	// MaxRegionSampleSize is the max sample size for one region when analyze v1 collects samples from table.
	// It's public for test.
	MaxRegionSampleSize = int64(1000)
)

type taskType int

const (
	colTask taskType = iota
	idxTask
)

// runningUnderGoTest reports whether the current process is a Go test binary
// (`go test`, including `make bench-daily`) rather than a real tidb-server
// produced by `go build` of cmd/tidb-server. Test binaries register in-process
// TiDB domains without binding a TiDB RPC listener, so a FLUSH STATS_DELTA
// CLUSTER broadcast would hit a mock ":10080" and burn the TiKV RPC backoff
// budget before analyze starts. testing.Testing() is set by the linker only
// for binaries built via `go test`, so the gate is a no-op in production.
func runningUnderGoTest() bool {
	return testing.Testing()
}

// flushStatsDeltaForAnalyze flushes pending stats deltas for the tables whose column-analyze
// tasks will capture base count / modify_count from mysql.stats_meta. Without this, a stale
// pre-analyze delta can be applied later and double count rows or modifications.
func flushStatsDeltaForAnalyze(ctx context.Context, sctx sessionctx.Context, plan *core.Analyze) error {
	if sctx.GetPlanCtx().IsCrossKS() {
		// The broadcast goes to the TiDB servers of the keyspace of this TiDB, not of the session.
		// Whoever asks a node of another keyspace to analyze must first flush in the table's keyspace.
		return nil
	}
	return flushStatsDelta(ctx, sctx, collectStatsDeltaFlushObjectsForAnalyze(plan), func() []int64 {
		return collectAnalyzeStatsDeltaTargetIDsForTest(plan)
	})
}

// FlushTableStatsDeltaForAnalyze flushes the pending stats deltas of the table and its partitions on
// the TiDB servers of the session's keyspace, the same way ANALYZE does before it builds its tasks.
// It is for a node that asks a node of another keyspace to analyze the table.
func FlushTableStatsDeltaForAnalyze(ctx context.Context, sctx sessionctx.Context, dbName ast.CIStr, tblInfo *model.TableInfo) error {
	flushObjects := []*ast.StatsObject{{
		StatsObjectScope: ast.StatsObjectScopeTable,
		DBName:           dbName,
		TableName:        tblInfo.Name,
	}}
	return flushStatsDelta(ctx, sctx, flushObjects, func() []int64 {
		ids := []int64{tblInfo.ID}
		if pi := tblInfo.GetPartitionInfo(); pi != nil {
			for _, def := range pi.Definitions {
				ids = append(ids, def.ID)
			}
		}
		return ids
	})
}

// tryBroadcast runs FLUSH STATS_DELTA ... CLUSTER to flush every TiDB's pending
// deltas before analyze. During a rolling upgrade a peer on an older release
// cannot decode the BroadcastQuery executor and rejects it with "this exec type
// <n> doesn't support yet"; the pre-flush is best-effort, so we warn and let
// analyze proceed rather than fail it. Other errors propagate.
func tryBroadcast(ctx context.Context, sctx sessionctx.Context, sql string) error {
	err := broadcast(ctx, sctx, sql)
	if err == nil {
		return nil
	}
	if !isUnsupportedBroadcastQueryErr(err) {
		return err
	}
	statslogutil.StatsLogger().Warn(
		"FLUSH STATS_DELTA CLUSTER broadcast rejected by a peer TiDB during analyze; "+
			"proceeding without the cluster-wide pre-analyze flush",
		zap.Error(err),
	)
	return nil
}

// isUnsupportedBroadcastQueryErr reports whether err is a peer rejecting the
// BroadcastQuery coprocessor executor with "this exec type <n> doesn't support
// yet". An older TiDB that predates BroadcastQuery support returns this during a
// rolling upgrade. The broadcast only ever sends a BroadcastQuery executor, so
// that phrase coming back unambiguously means an unsupported peer.
func isUnsupportedBroadcastQueryErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "exec type") && strings.Contains(msg, "doesn't support yet")
}

// collectStatsDeltaFlushObjectsForAnalyze returns the database-qualified table
// objects whose stats deltas must be flushed before building column analyze
// tasks. Column analyze captures base count / modify_count from mysql.stats_meta,
// so each target table is included once even if it has multiple column tasks.
func collectStatsDeltaFlushObjectsForAnalyze(plan *core.Analyze) []*ast.StatsObject {
	flushObjects := make([]*ast.StatsObject, 0, len(plan.ColTasks))
	type statsObjectKey struct {
		dbName    string
		tableName string
	}
	seenObjects := make(map[statsObjectKey]struct{}, len(plan.ColTasks))
	appendFlushObject := func(task core.AnalyzeColumnsTask) {
		dbName, tableName := task.DBName, task.TableName
		if dbName == "" || tableName == "" {
			intest.Assert(false, "analyze column task must have database-qualified table name")
			return
		}
		key := statsObjectKey{dbName: dbName, tableName: tableName}
		if _, ok := seenObjects[key]; ok {
			return
		}
		seenObjects[key] = struct{}{}
		flushObjects = append(flushObjects, &ast.StatsObject{
			StatsObjectScope: ast.StatsObjectScopeTable,
			DBName:           ast.NewCIStr(dbName),
			TableName:        ast.NewCIStr(tableName),
		})
	}
	for _, task := range plan.ColTasks {
		appendFlushObject(task)
	}
	return flushObjects
}

func flushAnalyzeStatsDeltaForTest(ctx context.Context, sctx sessionctx.Context, targetIDs func() []int64) (bool, error) {
	canBroadcast, err := canBroadcastAnalyzeStatsDeltaForTest(ctx)
	if err != nil {
		return false, err
	}
	// If every registered TiDB server has a reachable RPC endpoint, use the normal
	// broadcast path so RPC-backed tests still exercise the production behavior.
	if canBroadcast {
		return false, nil
	}
	ids := targetIDs()
	if len(ids) == 0 {
		return false, nil
	}
	return true, domain.GetDomain(sctx).StatsHandle().Usage().DumpStatsDeltaToKV(true, ids...)
}

func canBroadcastAnalyzeStatsDeltaForTest(ctx context.Context) (bool, error) {
	servers, err := infosync.GetAllServerInfo(ctx)
	if err != nil {
		return false, err
	}
	rpcAddrs := make([]string, 0, len(servers))
	for _, server := range servers {
		// Skip processes that register server info but cannot receive TiDB RPC,
		// such as standalone BR.
		if server.IsDisableRPC() {
			continue
		}
		// In-process test domains can register server info without starting a
		// TiDB RPC listener. In that case AdvertiseAddress stays empty, so a
		// normal broadcast would target ":10080" and wait for RPC backoff.
		if server.IP == "" {
			rpcAddrs = append(rpcAddrs, "")
			continue
		}
		rpcAddrs = append(rpcAddrs, net.JoinHostPort(server.IP, strconv.Itoa(int(server.StatusPort))))
	}
	return canBroadcastToTiDBRPCForTest(ctx, rpcAddrs), nil
}

func canBroadcastToTiDBRPCForTest(ctx context.Context, rpcAddrs []string) bool {
	if len(rpcAddrs) == 0 {
		return false
	}
	for _, addr := range rpcAddrs {
		if !isTiDBRPCReachableForTest(ctx, addr) {
			return false
		}
	}
	return true
}

func isTiDBRPCReachableForTest(ctx context.Context, addr string) bool {
	if addr == "" {
		return false
	}
	dialer := net.Dialer{Timeout: 50 * time.Millisecond}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func collectAnalyzeStatsDeltaTargetIDsForTest(plan *core.Analyze) []int64 {
	targetIDs := make([]int64, 0, len(plan.ColTasks))
	seenTargetIDs := make(map[int64]struct{}, len(plan.ColTasks))
	appendTargetID := func(id int64) {
		if _, ok := seenTargetIDs[id]; ok {
			return
		}
		seenTargetIDs[id] = struct{}{}
		targetIDs = append(targetIDs, id)
	}
	for _, task := range plan.ColTasks {
		if task.TblInfo == nil {
			intest.Assert(false, "analyze column task must have table info")
			continue
		}
		appendTargetID(task.TblInfo.ID)
		if partitionInfo := task.TblInfo.GetPartitionInfo(); partitionInfo != nil {
			for _, def := range partitionInfo.Definitions {
				appendTargetID(def.ID)
			}
		}
	}
	return targetIDs
}

// Next implements the Executor Next interface.
// It will collect all the sample task and run them concurrently.
func (e *AnalyzeExec) Next(ctx context.Context, _ *chunk.Chunk) (err error) {
	defer func() {
		// NOTE: auto-analyze always runs with InRestrictedSQL set to true.
		if !e.Ctx().GetSessionVars().InRestrictedSQL {
			if err != nil {
				metrics.ManualAnalyzeCounter.WithLabelValues("failed").Inc()
				return
			}
			metrics.ManualAnalyzeCounter.WithLabelValues("succ").Inc()
		}
	}()
	statsHandle := domain.GetAnalyzeStatsHandle(e.Ctx())
	infoSchema := sessiontxn.GetTxnManager(e.Ctx()).GetTxnInfoSchema()
	sessionVars := e.Ctx().GetSessionVars()
	ctx, stop := e.buildAnalyzeKillCtx(ctx)
	defer stop()

	// Filter the locked tables.
	tasks, needAnalyzeTableCnt, skippedTables, err := filterAndCollectTasks(e.tasks, statsHandle, infoSchema)
	if err != nil {
		return err
	}
	warnLockedTableMsg(sessionVars, needAnalyzeTableCnt, skippedTables)
	warnUnusedNDVRate(sessionVars, tasks, e.sampledNDVThreshold)

	if len(tasks) == 0 {
		return nil
	}
	tableAndPartitionIDs := make([]int64, 0, len(tasks))
	for _, task := range tasks {
		tableID := getTableIDFromTask(task)
		tableAndPartitionIDs = append(tableAndPartitionIDs, tableID.TableID)
		if tableID.IsPartitionTable() {
			tableAndPartitionIDs = append(tableAndPartitionIDs, tableID.PartitionID)
		}
	}

	// Get the min number of goroutines for parallel execution.
	buildStatsConcurrency, err := getBuildStatsConcurrency(e.Ctx())
	if err != nil {
		return err
	}
	buildStatsConcurrency = min(len(tasks), buildStatsConcurrency)

	// Resolve once on the main goroutine before workers fan out;
	// SessionVars.systems is not safe for concurrent lookup.
	samplingStatsConcurrency, err := getBuildSamplingStatsConcurrency(e.Ctx())
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if task.colExec != nil {
			task.colExec.samplingStatsConcurrency = samplingStatsConcurrency
		}
	}

	// Start workers with channel to collect results.
	taskCh := make(chan *analyzeTask, buildStatsConcurrency)
	resultsCh := make(chan *statistics.AnalyzeResults, 1)
	for range buildStatsConcurrency {
		e.wg.Run(func() { e.analyzeWorker(ctx, taskCh, resultsCh) })
	}
	pruneMode := variable.PartitionPruneMode(sessionVars.PartitionPruneMode.Load())
	// needGlobalStats used to indicate whether we should merge the partition-level stats to global-level stats.
	needGlobalStats := pruneMode == variable.Dynamic
	globalStatsMap := make(map[globalStatsKey]statstypes.GlobalStatsInfo)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return e.handleResultsError(buildStatsConcurrency, needGlobalStats, globalStatsMap, resultsCh, len(tasks))
	})
	for _, task := range tasks {
		prepareAnalyzeColumnsJobInfo(task.colExec)
		AddNewAnalyzeJob(e.Ctx(), task.job)
	}
	failpoint.Inject("mockKillPendingAnalyzeJob", func() {
		dom := domain.GetDomain(e.Ctx())
		for _, id := range handleutil.GlobalAutoAnalyzeProcessList.All() {
			dom.SysProcTracker().KillSysProcess(id)
		}
	})
	sentTasks := 0
TASKLOOP:
	for _, task := range tasks {
		select {
		case taskCh <- task:
			sentTasks++
		case <-e.errExitCh:
			break TASKLOOP
		case <-gctx.Done():
			break TASKLOOP
		}
	}
	close(taskCh)
	defer func() {
		for _, task := range tasks {
			if task.colExec != nil && task.colExec.memTracker != nil {
				task.colExec.memTracker.Detach()
			}
		}
	}()

	err = e.waitFinish(ctx, g, resultsCh)
	if err != nil {
		err = normalizeCtxErrWithCause(ctx, err)
	} else if ctx.Err() != nil {
		// Preserve the original cancellation cause before follow-up work (for example stats cache update)
		// can degrade it into a plain context error.
		err = normalizeCtxErrWithCause(ctx, ctx.Err())
	}
	if err != nil {
		for task := range taskCh {
			finishJobWithLog(statsHandle, task.job, err)
		}
		for i := sentTasks; i < len(tasks); i++ {
			finishJobWithLog(statsHandle, tasks[i].job, err)
		}
		// The result handler returns early on a kill signal or a panic, so it may
		// leave results it never read. waitFinish has closed resultsCh by now.
		for result := range resultsCh {
			finishJobWithLog(statsHandle, result.Job, err)
			result.DestroyAndPutToPool()
		}
		return err
	}

	failpoint.Inject("mockKillFinishedAnalyzeJob", func() {
		dom := domain.GetDomain(e.Ctx())
		for _, id := range handleutil.GlobalAutoAnalyzeProcessList.All() {
			dom.SysProcTracker().KillSysProcess(id)
		}
	})
	// If we enabled dynamic prune mode, then we need to generate global stats here for partition tables.
	if needGlobalStats {
		err = e.handleGlobalStats(statsHandle, globalStatsMap)
		if err != nil {
			return err
		}
	}

	if intest.EnableInternalCheck {
		for {
			stop := true
			failpoint.Inject("mockStuckAnalyze", func() {
				stop = false
			})
			if stop {
				break
			}
		}
	}

	// Update analyze options to mysql.analyze_options for auto analyze.
	err = e.saveAnalyzeOptions()
	if err != nil {
		sessionVars.StmtCtx.AppendWarning(err)
	}
	return statsHandle.Update(ctx, infoSchema, tableAndPartitionIDs...)
}

func (e *AnalyzeExec) waitFinish(ctx context.Context, g *errgroup.Group, resultsCh chan *statistics.AnalyzeResults) error {
	checkwg, _ := errgroup.WithContext(ctx)
	checkwg.Go(func() error {
		// It is to wait for the completion of the result handler. if the result handler meets error, we should cancel
		// the analyze process by closing the errExitCh.
		err := g.Wait()
		if err != nil {
			close(e.errExitCh)
			return err
		}
		return nil
	})
	checkwg.Go(func() error {
		// Wait all workers done and close the results channel.
		e.wg.Wait()
		close(resultsCh)
		return nil
	})
	return checkwg.Wait()
}

// filterAndCollectTasks filters the tasks that are not locked and collects the table IDs.
func filterAndCollectTasks(tasks []*analyzeTask, statsHandle *analyze.Handle, is infoschema.InfoSchema) ([]*analyzeTask, uint, []string, error) {
	var (
		filteredTasks       []*analyzeTask
		skippedTables       []string
		needAnalyzeTableCnt uint
		// tidMap is used to deduplicate table IDs.
		// In stats v1, analyze for each index is a single task, and they have the same table id.
		tidAndPidsMap = make(map[int64]struct{}, len(tasks))
	)

	lockedTableAndPartitionIDs, err := getLockedTableAndPartitionIDs(statsHandle, tasks)
	if err != nil {
		return nil, 0, nil, err
	}

	for _, task := range tasks {
		// Check if the table or partition is locked.
		tableID := getTableIDFromTask(task)
		_, isLocked := lockedTableAndPartitionIDs[tableID.TableID]
		// If the whole table is not locked, we should check whether the partition is locked.
		if !isLocked && tableID.IsPartitionTable() {
			_, isLocked = lockedTableAndPartitionIDs[tableID.PartitionID]
		}

		// Only analyze the table that is not locked.
		if !isLocked {
			filteredTasks = append(filteredTasks, task)
		}

		// Get the physical table ID.
		physicalTableID := tableID.TableID
		if tableID.IsPartitionTable() {
			physicalTableID = tableID.PartitionID
		}
		if _, ok := tidAndPidsMap[physicalTableID]; !ok {
			if isLocked {
				if tableID.IsPartitionTable() {
					tbl, _, def := is.FindTableByPartitionID(tableID.PartitionID)
					if def == nil {
						statslogutil.StatsLogger().Warn("Unknown partition ID in analyze task", zap.Int64("pid", tableID.PartitionID))
					} else {
						schema, _ := infoschema.SchemaByTable(is, tbl.Meta())
						skippedTables = append(skippedTables, fmt.Sprintf("%s.%s partition (%s)", schema.Name, tbl.Meta().Name.O, def.Name.O))
					}
				} else {
					tbl, ok := is.TableByID(context.Background(), physicalTableID)
					if !ok {
						statslogutil.StatsLogger().Warn("Unknown table ID in analyze task", zap.Int64("tid", physicalTableID))
					} else {
						schema, _ := infoschema.SchemaByTable(is, tbl.Meta())
						skippedTables = append(skippedTables, fmt.Sprintf("%s.%s", schema.Name, tbl.Meta().Name.O))
					}
				}
			} else {
				needAnalyzeTableCnt++
			}
			tidAndPidsMap[physicalTableID] = struct{}{}
		}
	}

	return filteredTasks, needAnalyzeTableCnt, skippedTables, nil
}

// getLockedTableAndPartitionIDs queries the locked tables and partitions.
func getLockedTableAndPartitionIDs(statsHandle *analyze.Handle, tasks []*analyzeTask) (map[int64]struct{}, error) {
	tidAndPids := make([]int64, 0, len(tasks))
	// Check the locked tables in one transaction.
	// We need to check all tables and its partitions.
	// Because if the whole table is locked, we should skip all partitions.
	for _, task := range tasks {
		tableID := getTableIDFromTask(task)
		tidAndPids = append(tidAndPids, tableID.TableID)
		if tableID.IsPartitionTable() {
			tidAndPids = append(tidAndPids, tableID.PartitionID)
		}
	}
	return statsHandle.GetLockedTables(tidAndPids...)
}

// warnLockedTableMsg warns the locked table IDs.
func warnLockedTableMsg(sessionVars *variable.SessionVars, needAnalyzeTableCnt uint, skippedTables []string) {
	if len(skippedTables) > 0 {
		tables := strings.Join(skippedTables, ", ")
		var msg string
		if len(skippedTables) > 1 {
			msg = "skip analyze locked tables: %s"
			if needAnalyzeTableCnt > 0 {
				msg = "skip analyze locked tables: %s, other tables will be analyzed"
			}
		} else {
			msg = "skip analyze locked table: %s"
		}
		sessionVars.StmtCtx.AppendWarning(errors.NewNoStackErrorf(msg, tables))
	}
}

// warnUnusedNDVRate warns when the tables and partitions to analyze ask for an
// NDVRATE below 1, in the statement or in saved options, but none samples rows
// because none has more than threshold rows.
func warnUnusedNDVRate(sessionVars *variable.SessionVars, tasks []*analyzeTask, threshold int64) {
	// Zero turns sampled NDV off, so skip the warning.
	if threshold == 0 {
		return
	}
	requested, used := false, false
	for _, task := range tasks {
		// Multi-valued and special global index tasks never sample.
		if task.taskType != colTask {
			continue
		}
		// The builder sends NdvRate only above the threshold. Reuse its decision so
		// a statement that samples any table or partition gets no false warning.
		if task.colExec.analyzePB.ColReq.NdvRate != nil {
			used = true
		}
		if rate := math.Float64frombits(task.colExec.opts[ast.AnalyzeOptNDVRate]); rate > 0 && rate < 1 {
			requested = true
		}
	}
	if requested && !used {
		sessionVars.StmtCtx.AppendWarning(errors.NewNoStackErrorf(
			"NDVRATE is not used because no table or partition has more rows than %s(%d)",
			vardef.TiDBAnalyzeSampledNDVThreshold, threshold))
	}
}

func getTableIDFromTask(task *analyzeTask) statistics.AnalyzeTableID {
	switch task.taskType {
	case colTask:
		return task.colExec.tableID
	case idxTask:
		return task.idxExec.tableID
	}

	panic("unreachable")
}

// writeSavedAnalyzeOption appends one analyze option to the VALUES list of the
// REPLACE INTO mysql.analyze_options statement. An option that is not set is
// written as the DEFAULT keyword rather than a hardcoded value, so the column
// default in the table definition is the source of truth for how "unset" is
// persisted and this writer cannot drift from it across releases.
// The reader keeps its own sentinels: getSavedAnalyzeOpts treats sample_num,
// sample_rate, buckets and ndv_rate as unset when not positive, and topn when
// negative.
// Those must stay consistent with the column defaults; changing a default here
// without changing the reader would turn "unset" into a pinned value.
func writeSavedAnalyzeOption(sql *strings.Builder, rawOpts map[ast.AnalyzeOptionType]uint64, optType ast.AnalyzeOptionType) {
	val, ok := rawOpts[optType]
	if !ok {
		sql.WriteString("DEFAULT")
		return
	}
	if optType == ast.AnalyzeOptSampleRate || optType == ast.AnalyzeOptNDVRate {
		sqlescape.MustFormatSQL(sql, "%?", math.Float64frombits(val))
		return
	}
	sqlescape.MustFormatSQL(sql, "%?", val)
}

func (e *AnalyzeExec) saveAnalyzeOptions() error {
	if len(e.OptionsMap) == 0 {
		return nil
	}
	persist, err := core.PersistAnalyzeOptions(e.Ctx().GetPlanCtx())
	if err != nil || !persist {
		return err
	}
	// only to save table options if dynamic prune mode
	dynamicPrune := variable.PartitionPruneMode(e.Ctx().GetSessionVars().PartitionPruneMode.Load()) == variable.Dynamic
	toSaveMap := make(map[int64]core.V2AnalyzeOptions)
	resetOpts := make(map[ast.AnalyzeOptionType]struct{})
	partitionIDs := make([]int64, 0)
	for id, opts := range e.OptionsMap {
		if dynamicPrune && opts.IsPartition {
			partitionIDs = append(partitionIDs, id)
			continue
		}
		for optType := range opts.ResetOpts {
			resetOpts[optType] = struct{}{}
		}
		if !opts.IsPartition || !dynamicPrune {
			toSaveMap[id] = opts
		}
	}
	sql := new(strings.Builder)
	sqlescape.MustFormatSQL(sql, "REPLACE INTO mysql.analyze_options (table_id,sample_num,sample_rate,buckets,topn,column_choice,column_ids,ndv_rate) VALUES ")
	idx := 0
	for _, opts := range toSaveMap {
		colChoice := opts.ColChoice.String()
		colIDs := make([]string, 0, len(opts.ColumnList))
		for _, colInfo := range opts.ColumnList {
			colIDs = append(colIDs, strconv.FormatInt(colInfo.ID, 10))
		}
		colIDStrs := strings.Join(colIDs, ",")
		sqlescape.MustFormatSQL(sql, "(%?,", opts.PhyTableID)
		writeSavedAnalyzeOption(sql, opts.RawOpts, ast.AnalyzeOptNumSamples)
		sql.WriteString(",")
		writeSavedAnalyzeOption(sql, opts.RawOpts, ast.AnalyzeOptSampleRate)
		sql.WriteString(",")
		writeSavedAnalyzeOption(sql, opts.RawOpts, ast.AnalyzeOptNumBuckets)
		sql.WriteString(",")
		writeSavedAnalyzeOption(sql, opts.RawOpts, ast.AnalyzeOptNumTopN)
		sqlescape.MustFormatSQL(sql, ",%?,%?,", colChoice, colIDStrs)
		writeSavedAnalyzeOption(sql, opts.RawOpts, ast.AnalyzeOptNDVRate)
		sql.WriteString(")")
		if idx < len(toSaveMap)-1 {
			sqlescape.MustFormatSQL(sql, ",")
		}
		idx++
	}
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	exec := e.Ctx().GetRestrictedSQLExecutor()
	_, _, err = exec.ExecRestrictedSQL(ctx, nil, sql.String())
	if err != nil {
		return err
	}
	if dynamicPrune && len(resetOpts) > 0 && len(partitionIDs) > 0 {
		if err := resetAnalyzeOptionsForPartitions(ctx, exec, resetOpts, partitionIDs); err != nil {
			return err
		}
	}
	return nil
}

// resetAnalyzeOptionsForPartitions clears only the options explicitly reset by
// a whole-table ANALYZE in dynamic prune mode. Dynamic mode normally saves only
// the table row, but old partition rows must not retain overrides that would
// become effective again after switching back to static pruning.
func resetAnalyzeOptionsForPartitions(ctx context.Context, exec sqlexec.RestrictedSQLExecutor, resetOpts map[ast.AnalyzeOptionType]struct{}, partitionIDs []int64) error {
	columns := []struct {
		optType ast.AnalyzeOptionType
		name    string
	}{
		{ast.AnalyzeOptNumSamples, "sample_num"},
		{ast.AnalyzeOptSampleRate, "sample_rate"},
		{ast.AnalyzeOptNumBuckets, "buckets"},
		{ast.AnalyzeOptNumTopN, "topn"},
		{ast.AnalyzeOptNDVRate, "ndv_rate"},
	}
	sql := new(strings.Builder)
	sql.WriteString("UPDATE mysql.analyze_options SET ")
	updated := 0
	for _, column := range columns {
		if _, ok := resetOpts[column.optType]; !ok {
			continue
		}
		if updated > 0 {
			sql.WriteString(",")
		}
		sql.WriteString(column.name)
		sql.WriteString("=DEFAULT")
		updated++
	}
	if updated == 0 {
		return nil
	}
	sql.WriteString(" WHERE table_id IN (")
	for i, partitionID := range partitionIDs {
		if i > 0 {
			sql.WriteString(",")
		}
		sqlescape.MustFormatSQL(sql, "%?", partitionID)
	}
	sql.WriteString(")")
	_, _, err := exec.ExecRestrictedSQL(ctx, nil, sql.String())
	return err
}

// handleResultsError will handle the error fetch from resultsCh and record it in log
func (e *AnalyzeExec) handleResultsError(
	buildStatsConcurrency int,
	needGlobalStats bool,
	globalStatsMap globalStatsMap,
	resultsCh <-chan *statistics.AnalyzeResults,
	taskNum int,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			statslogutil.StatsLogger().Error("analyze save stats panic", zap.Any("recover", r), zap.Stack("stack"))
			if err != nil {
				err = stderrors.Join(err, getAnalyzePanicErr(r))
			} else {
				err = getAnalyzePanicErr(r)
			}
		}
	}()
	saveStatsConcurrency := e.Ctx().GetSessionVars().AnalyzePartitionConcurrency
	// The buildStatsConcurrency of saving partition-level stats should not exceed the total number of tasks.
	saveStatsConcurrency = min(taskNum, saveStatsConcurrency)
	if saveStatsConcurrency > 1 {
		statslogutil.StatsLogger().Info("save analyze results concurrently",
			zap.Int("buildStatsConcurrency", buildStatsConcurrency),
			zap.Int("saveStatsConcurrency", saveStatsConcurrency),
		)
		return e.handleResultsErrorWithConcurrency(buildStatsConcurrency, saveStatsConcurrency, needGlobalStats, globalStatsMap, resultsCh)
	}
	statslogutil.StatsLogger().Info("save analyze results in single-thread",
		zap.Int("buildStatsConcurrency", buildStatsConcurrency),
		zap.Int("saveStatsConcurrency", saveStatsConcurrency),
	)
	failpoint.Inject("handleResultsErrorSingleThreadPanic", nil)
	return e.handleResultsErrorWithConcurrency(buildStatsConcurrency, saveStatsConcurrency, needGlobalStats, globalStatsMap, resultsCh)
}

func (e *AnalyzeExec) handleResultsErrorWithConcurrency(
	buildStatsConcurrency int,
	saveStatsConcurrency int,
	needGlobalStats bool,
	globalStatsMap globalStatsMap,
	resultsCh <-chan *statistics.AnalyzeResults,
) error {
	statsHandle := domain.GetAnalyzeStatsHandle(e.Ctx())
	wg := util.NewWaitGroupPool(e.gp)
	saveResultsCh := make(chan *statistics.AnalyzeResults, saveStatsConcurrency)
	errCh := make(chan error, saveStatsConcurrency)
	enableAnalyzeSnapshot := e.Ctx().GetSessionVars().EnableAnalyzeSnapshot
	for range saveStatsConcurrency {
		worker := newAnalyzeSaveStatsWorker(saveResultsCh, errCh, &e.Ctx().GetSessionVars().SQLKiller)
		// Deliberately not the analyze source: the heavy TiKV scan is already done,
		// so there is no point in throttling the save-stats writes as background work.
		ctx1 := kv.WithInternalSourceType(context.Background(), kv.InternalTxnStatsForegroundPriority)
		wg.Run(func() {
			worker.run(ctx1, statsHandle, enableAnalyzeSnapshot)
		})
	}
	panicCnt := 0
	var err error
	// Only if all the analyze workers exit can we close the saveResultsCh.
	for panicCnt < buildStatsConcurrency {
		if err := e.Ctx().GetSessionVars().SQLKiller.HandleSignal(); err != nil {
			close(saveResultsCh)
			// The save workers end the jobs of the results they hold. Wait for them: on a DXF
			// service node, the sessions they use close when the statement ends.
			wg.Wait()
			return err
		}
		results, ok := <-resultsCh
		if !ok {
			break
		}
		if results.Err != nil {
			err = results.Err
			if isAnalyzeWorkerPanic(err) {
				panicCnt++
			} else {
				statslogutil.StatsErrVerboseLogger().Error("receive error when saving analyze results", zap.Error(err))
			}
			finishJobWithLog(statsHandle, results.Job, err)
			continue
		}
		handleGlobalStats(needGlobalStats, globalStatsMap, results)
		failpoint.InjectCall("analyzeBeforeSendToSaveResults")
		saveResultsCh <- results
	}
	close(saveResultsCh)
	wg.Wait()
	close(errCh)
	if len(errCh) > 0 {
		errSet := make(map[string]struct{}, len(errCh))
		for workerError := range errCh {
			errSet[workerError.Error()] = struct{}{}
		}
		intest.Assert(len(errSet) > 0, "errSet should at least contain one error")
		errMsg := slices.Collect(maps.Keys(errSet))
		err = errors.New(strings.Join(errMsg, ","))
	}
	return err
}

// buildAnalyzeKillCtx creates the statement-scoped ANALYZE context.
// Callers should pass this ctx through every analyze DistSQL path so parent
// cancellation and SQLKiller share the same cancel cause.
func (e *AnalyzeExec) buildAnalyzeKillCtx(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(parent)
	killer := &e.Ctx().GetSessionVars().SQLKiller
	killCh := killer.GetKillEventChan()
	go func() {
		select {
		case <-ctx.Done():
		case <-killCh:
			status := killer.GetKillSignal()
			// resetKillEvent may close killCh when the statement is reset even though no real
			// kill signal was recorded, so ignore that synthetic wake-up here.
			if status == sqlkiller.UnspecifiedKillSignal {
				return
			}
			err := killer.HandleSignal()
			if err == nil {
				err = exeerrors.ErrQueryInterrupted
			}
			cancel(err)
		}
	}()
	return ctx, func() {
		cancel(context.Canceled)
	}
}

// analyzeWorkerExitErr is checked after a task is dequeued but before starting a new
// analyze request. It lets the worker stop immediately when the statement was already
// canceled or another worker has aborted the whole analyze workflow.
func analyzeWorkerExitErr(ctx context.Context, errExitCh <-chan struct{}) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return normalizeCtxErrWithCause(ctx, ctxErr)
	}
	select {
	case <-ctx.Done():
		return normalizeCtxErrWithCause(ctx, ctx.Err())
	case <-errExitCh:
		return exeerrors.ErrQueryInterrupted
	default:
		return nil
	}
}

// trySendAnalyzeResult may drop and destroy result when the statement is already
// aborting, so callers should not reuse result after calling it.
func (e *AnalyzeExec) trySendAnalyzeResult(ctx context.Context, statsHandle *analyze.Handle, resultsCh chan<- *statistics.AnalyzeResults, result *statistics.AnalyzeResults) {
	select {
	case resultsCh <- result:
		failpoint.InjectCall("analyzeResultSent")
		return
	case <-ctx.Done():
	case <-e.errExitCh:
	}
	// Keep the cancel cause consistent with the other analyze paths when a dropped
	// result only carries a generic context error from lower layers.
	err := normalizeCtxErrWithCause(ctx, result.Err)
	if err == nil {
		err = normalizeCtxErrWithCause(ctx, ctx.Err())
	}
	if err == nil {
		err = exeerrors.ErrQueryInterrupted
	}
	finishJobWithLog(statsHandle, result.Job, err)
	result.DestroyAndPutToPool()
}

// ctx must be from AnalyzeExec.buildAnalyzeKillCtx
func (e *AnalyzeExec) analyzeWorker(ctx context.Context, taskCh <-chan *analyzeTask, resultsCh chan<- *statistics.AnalyzeResults) {
	var task *analyzeTask
	statsHandle := domain.GetAnalyzeStatsHandle(e.Ctx())
	defer func() {
		if r := recover(); r != nil {
			statslogutil.StatsLogger().Warn("analyze worker panicked", zap.Any("recover", r), zap.Stack("stack"))
			metrics.PanicCounter.WithLabelValues(metrics.LabelAnalyze).Inc()
			// If errExitCh is closed, it means the whole analyze task is aborted. So we do not need to send the result to resultsCh.
			err := getAnalyzePanicErr(r)
			select {
			case resultsCh <- &statistics.AnalyzeResults{
				Err: err,
				Job: task.job,
			}:
			case <-e.errExitCh:
				statslogutil.StatsErrVerboseLogger().Warn("analyze worker exits because the whole analyze task is aborted", zap.Error(err))
			}
		}
	}()
	for {
		var ok bool
		task, ok = <-taskCh
		if !ok {
			return
		}
		if err := analyzeWorkerExitErr(ctx, e.errExitCh); err != nil {
			finishJobWithLog(statsHandle, task.job, err)
			return
		}
		failpoint.Inject("handleAnalyzeWorkerPanic", nil)
		statsHandle.StartAnalyzeJob(task.job)
		switch task.taskType {
		case colTask:
			result := task.colExec.analyzeColumnsPushDown(ctx, e.gp)
			e.trySendAnalyzeResult(ctx, statsHandle, resultsCh, result)
		case idxTask:
			result := analyzeIndexPushdown(ctx, task.idxExec)
			e.trySendAnalyzeResult(ctx, statsHandle, resultsCh, result)
		}
	}
}

type analyzeTask struct {
	taskType taskType
	idxExec  *AnalyzeIndexExec
	colExec  *AnalyzeColumnsExec
	job      *statistics.AnalyzeJob
}

type baseAnalyzeExec struct {
	ctx         sessionctx.Context
	planID      int
	tableID     statistics.AnalyzeTableID
	concurrency int
	analyzePB   *tipb.AnalyzeReq
	opts        map[ast.AnalyzeOptionType]uint64
	job         *statistics.AnalyzeJob
	snapshot    uint64
}

// AddNewAnalyzeJob records the new analyze job.
func AddNewAnalyzeJob(ctx sessionctx.Context, job *statistics.AnalyzeJob) {
	if job == nil {
		return
	}
	var instance string
	serverInfo, err := infosync.GetServerInfo()
	if err != nil {
		statslogutil.StatsErrVerboseLogger().Error("failed to get server info", zap.Error(err))
		instance = "unknown"
	} else {
		instance = net.JoinHostPort(serverInfo.IP, strconv.Itoa(int(serverInfo.Port)))
	}
	statsHandle := domain.GetAnalyzeStatsHandle(ctx)
	err = statsHandle.InsertAnalyzeJob(job, instance, ctx.GetSessionVars().ConnectionID)
	if err != nil {
		statslogutil.StatsErrVerboseLogger().Error("failed to insert analyze job", zap.Error(err))
	}
}

func finishJobWithLog(statsHandle *analyze.Handle, job *statistics.AnalyzeJob, analyzeErr error) {
	statsHandle.FinishAnalyzeJob(job, analyzeErr, statistics.TableAnalysisJob)
	if job != nil {
		var state string
		if analyzeErr != nil {
			state = statistics.AnalyzeFailed
			statslogutil.StatsLogger().Warn(fmt.Sprintf("analyze table `%s`.`%s` has %s", job.DBName, job.TableName, state),
				zap.String("partition", job.PartitionName),
				zap.String("job info", job.JobInfo),
				zap.Time("start time", job.StartTime),
				zap.Time("end time", job.EndTime),
				zap.String("cost", job.EndTime.Sub(job.StartTime).String()),
				zap.String("sample rate reason", job.SampleRateReason),
				zap.Error(analyzeErr))
		} else {
			state = statistics.AnalyzeFinished
			statslogutil.StatsLogger().Info(fmt.Sprintf("analyze table `%s`.`%s` has %s", job.DBName, job.TableName, state),
				zap.String("partition", job.PartitionName),
				zap.String("job info", job.JobInfo),
				zap.Time("start time", job.StartTime),
				zap.Time("end time", job.EndTime),
				zap.String("cost", job.EndTime.Sub(job.StartTime).String()),
				zap.String("sample rate reason", job.SampleRateReason))
		}
	}
}

func handleGlobalStats(needGlobalStats bool, globalStatsMap globalStatsMap, results *statistics.AnalyzeResults) {
	if results.TableID.IsPartitionTable() && needGlobalStats {
		for _, result := range results.Ars {
			if result.IsIndex == 0 {
				// If it does not belong to the statistics of index, we need to set it to -1 to distinguish.
				globalStatsID := globalStatsKey{tableID: results.TableID.TableID, indexID: int64(-1)}
				histIDs := make([]int64, 0, len(result.Hist))
				for _, hg := range result.Hist {
					// It's normal virtual column, skip.
					if hg == nil {
						continue
					}
					histIDs = append(histIDs, hg.ID)
				}
				globalStatsMap[globalStatsID] = statstypes.GlobalStatsInfo{IsIndex: result.IsIndex, HistIDs: histIDs, StatsVersion: results.StatsVer}
			} else {
				for _, hg := range result.Hist {
					globalStatsID := globalStatsKey{tableID: results.TableID.TableID, indexID: hg.ID}
					globalStatsMap[globalStatsID] = statstypes.GlobalStatsInfo{IsIndex: result.IsIndex, HistIDs: []int64{hg.ID}, StatsVersion: results.StatsVer}
				}
			}
		}
	}
}

// flushStatsDelta flushes the pending stats deltas of flushObjects on the TiDB servers. In a test
// binary that cannot broadcast, it dumps the deltas of the IDs from targetIDs locally instead.
func flushStatsDelta(ctx context.Context, sctx sessionctx.Context, flushObjects []*ast.StatsObject, targetIDs func() []int64) error {
	if len(flushObjects) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// HACK: test binaries have no real RPC peer to broadcast to; dump locally instead.
	if runningUnderGoTest() {
		flushedLocally, err := flushAnalyzeStatsDeltaForTest(ctx, sctx, targetIDs)
		if err != nil {
			return err
		}
		if flushedLocally {
			return nil
		}
	}

	stmt := &ast.FlushStmt{
		Tp:           ast.FlushStatsDelta,
		IsCluster:    true,
		FlushObjects: flushObjects,
	}
	sql, err := restoreFlushStatsDeltaSQL(stmt)
	if err != nil {
		return err
	}
	return tryBroadcast(ctx, sctx, sql)
}

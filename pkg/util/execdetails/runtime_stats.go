// Copyright 2025 PingCAP, Inc.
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

package execdetails

import (
	"bytes"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/tikv/client-go/v2/util"
)

const (
	// TpBasicRuntimeStats is the tp for BasicRuntimeStats.
	TpBasicRuntimeStats int = iota
	// TpRuntimeStatsWithCommit is the tp for RuntimeStatsWithCommit.
	TpRuntimeStatsWithCommit
	// TpRuntimeStatsWithConcurrencyInfo is the tp for RuntimeStatsWithConcurrencyInfo.
	TpRuntimeStatsWithConcurrencyInfo
	// TpSnapshotRuntimeStats is the tp for SnapshotRuntimeStats.
	TpSnapshotRuntimeStats
	// TpHashJoinRuntimeStats is the tp for HashJoinRuntimeStats.
	TpHashJoinRuntimeStats
	// TpHashJoinRuntimeStatsV2 is the tp for hashJoinRuntimeStatsV2.
	TpHashJoinRuntimeStatsV2
	// TpIndexLookUpJoinRuntimeStats is the tp for IndexLookUpJoinRuntimeStats.
	TpIndexLookUpJoinRuntimeStats
	// TpRuntimeStatsWithSnapshot is the tp for RuntimeStatsWithSnapshot.
	TpRuntimeStatsWithSnapshot
	// TpJoinRuntimeStats is the tp for JoinRuntimeStats.
	TpJoinRuntimeStats
	// TpSelectResultRuntimeStats is the tp for SelectResultRuntimeStats.
	TpSelectResultRuntimeStats
	// TpInsertRuntimeStat is the tp for InsertRuntimeStat
	TpInsertRuntimeStat
	// TpIndexLookUpRunTimeStats is the tp for IndexLookUpRunTimeStats
	TpIndexLookUpRunTimeStats
	// TpSlowQueryRuntimeStat is the tp for SlowQueryRuntimeStat
	TpSlowQueryRuntimeStat
	// TpHashAggRuntimeStat is the tp for HashAggRuntimeStat
	TpHashAggRuntimeStat
	// TpIndexMergeRunTimeStats is the tp for IndexMergeRunTimeStats
	TpIndexMergeRunTimeStats
	// TpBasicCopRunTimeStats is the tp for BasicCopRunTimeStats
	TpBasicCopRunTimeStats
	// TpUpdateRuntimeStats is the tp for UpdateRuntimeStats
	TpUpdateRuntimeStats
	// TpFKCheckRuntimeStats is the tp for FKCheckRuntimeStats
	TpFKCheckRuntimeStats
	// TpFKCascadeRuntimeStats is the tp for FKCascadeRuntimeStats
	TpFKCascadeRuntimeStats
	// TpRURuntimeStats is the tp for RURuntimeStats
	TpRURuntimeStats
	// TpExplainRURuntimeStats is the tp for ExplainRURuntimeStats
	TpExplainRURuntimeStats
	// TpHashStateRuntimeStats is the tp for typed hash-state evidence.
	TpHashStateRuntimeStats
	// TpWriteRuntimeStats is the type for processed DML work.
	TpWriteRuntimeStats
	// TpJoinedRowsRuntimeStats is the type for join pairs before residual filtering.
	TpJoinedRowsRuntimeStats
	// TpMViewDeltaMergeAggRuntimeStats is the type for MV delta merge aggregation.
	TpMViewDeltaMergeAggRuntimeStats
	// TpMViewCompleteDeltaApplyRuntimeStats is the type for MV complete delta apply.
	TpMViewCompleteDeltaApplyRuntimeStats
)

// RuntimeStats is used to express the executor runtime information.
type RuntimeStats interface {
	String() string
	Merge(RuntimeStats)
	Clone() RuntimeStats
	Tp() int
}

// WriteRuntimeStats records processed DML work for one executor Open lifecycle.
// The executor owns it until Close registers it; successful finalization consumes it.
type WriteRuntimeStats struct {
	CPUWork float64
}

// String keeps the typed accounting evidence out of textual execution details.
func (*WriteRuntimeStats) String() string { return "" }

// Tp implements RuntimeStats.
func (*WriteRuntimeStats) Tp() int { return TpWriteRuntimeStats }

// Clone implements RuntimeStats.
func (s *WriteRuntimeStats) Clone() RuntimeStats { return &WriteRuntimeStats{CPUWork: s.CPUWork} }

// Merge implements RuntimeStats.
func (s *WriteRuntimeStats) Merge(other RuntimeStats) {
	if other, ok := other.(*WriteRuntimeStats); ok {
		s.CPUWork += other.CPUWork
	}
}

// JoinedRowsRuntimeStats counts candidate pairs processed before other conditions.
// Each join worker owns its counter until Close; it is not concurrency-safe.
// Null-extension rows and pairs skipped by semi-join short circuit are excluded.
type JoinedRowsRuntimeStats struct {
	Rows int64
}

// AddRows preserves a negative overflow sentinel through subsequent updates.
func (s *JoinedRowsRuntimeStats) AddRows(rows int64) {
	if s.Rows < 0 || rows < 0 || rows > math.MaxInt64-s.Rows {
		s.Rows = -1
		return
	}
	s.Rows += rows
}

// String keeps accounting evidence out of EXPLAIN runtime-stat rendering.
func (*JoinedRowsRuntimeStats) String() string { return "" }

// Tp implements RuntimeStats.
func (*JoinedRowsRuntimeStats) Tp() int { return TpJoinedRowsRuntimeStats }

// Clone implements RuntimeStats.
func (s *JoinedRowsRuntimeStats) Clone() RuntimeStats {
	return &JoinedRowsRuntimeStats{Rows: s.Rows}
}

// Merge implements RuntimeStats.
func (s *JoinedRowsRuntimeStats) Merge(other RuntimeStats) {
	if other, ok := other.(*JoinedRowsRuntimeStats); ok {
		s.AddRows(other.Rows)
	}
}

// HashStateRowsSnapshot is a value-only snapshot of entries admitted to
// lookup/group structures. Consumers read it after statement teardown so it
// includes work from producers that stopped before emitting their results.
type HashStateRowsSnapshot struct {
	Rows int64
}

// Invalid reports an overflowed row count.
func (s HashStateRowsSnapshot) Invalid() bool {
	return s.Rows < 0
}

// HashStateRuntimeStats accumulates constructed hash entries for one root
// executor Open. It is display-neutral and merges across repeated executions.
type HashStateRuntimeStats struct {
	rows atomic.Int64
}

// NewHashStateRuntimeStats initializes an empty construction counter.
func NewHashStateRuntimeStats() *HashStateRuntimeStats {
	return &HashStateRuntimeStats{}
}

// AddRows records constructed lookup/group entries, including spill/restore
// rounds. A negative sentinel preserves overflow through subsequent updates.
func (s *HashStateRuntimeStats) AddRows(rows uint64) {
	for {
		current := s.rows.Load()
		if current < 0 {
			return
		}
		next := int64(-1)
		if rows <= uint64(math.MaxInt64-current) {
			next = current + int64(rows)
		}
		if s.rows.CompareAndSwap(current, next) {
			return
		}
	}
}

// HashStateRowsSnapshot returns a scalar copy of the construction counter.
func (s *HashStateRuntimeStats) HashStateRowsSnapshot() HashStateRowsSnapshot {
	return HashStateRowsSnapshot{Rows: s.rows.Load()}
}

// String keeps typed evidence out of EXPLAIN runtime-stat rendering.
func (*HashStateRuntimeStats) String() string { return "" }

// Tp implements RuntimeStats.
func (*HashStateRuntimeStats) Tp() int { return TpHashStateRuntimeStats }

// Clone implements RuntimeStats.
func (s *HashStateRuntimeStats) Clone() RuntimeStats {
	cloned := &HashStateRuntimeStats{}
	cloned.rows.Store(s.rows.Load())
	return cloned
}

// Merge implements RuntimeStats.
func (s *HashStateRuntimeStats) Merge(other RuntimeStats) {
	if other, ok := other.(*HashStateRuntimeStats); ok {
		snapshot := other.HashStateRowsSnapshot()
		if snapshot.Invalid() {
			s.rows.Store(-1)
		} else {
			s.AddRows(uint64(snapshot.Rows))
		}
	}
}

type basicCopRuntimeStats struct {
	loop      int32
	rows      int64
	threads   int32
	procTimes Percentile[Duration]
	// executor extra infos
	tiflashStats *TiflashStats
}

// String implements the RuntimeStats interface.
func (e *basicCopRuntimeStats) String() string {
	buf := bytes.NewBuffer(make([]byte, 0, 16))
	buf.WriteString("time:")
	buf.WriteString(FormatDuration(time.Duration(e.procTimes.sumVal)))
	buf.WriteString(", loops:")
	buf.WriteString(strconv.Itoa(int(e.loop)))
	if e.tiflashStats != nil {
		buf.WriteString(", threads:")
		buf.WriteString(strconv.Itoa(int(e.threads)))
		if !e.tiflashStats.waitSummary.CanBeIgnored() {
			buf.WriteString(", ")
			buf.WriteString(e.tiflashStats.waitSummary.String())
		}
		if !e.tiflashStats.networkSummary.Empty() {
			buf.WriteString(", ")
			buf.WriteString(e.tiflashStats.networkSummary.String())
		}
		buf.WriteString(", ")
		buf.WriteString(e.tiflashStats.scanContext.String())
	}
	return buf.String()
}

// Clone implements the RuntimeStats interface.
func (e *basicCopRuntimeStats) Clone() RuntimeStats {
	stats := &basicCopRuntimeStats{
		loop:      e.loop,
		rows:      e.rows,
		threads:   e.threads,
		procTimes: e.procTimes,
	}
	if e.tiflashStats != nil {
		stats.tiflashStats = &TiflashStats{
			scanContext:         e.tiflashStats.scanContext.Clone(),
			columnarScanContext: e.tiflashStats.columnarScanContext.Clone(),
			waitSummary:         e.tiflashStats.waitSummary.Clone(),
			networkSummary:      e.tiflashStats.networkSummary.Clone(),
		}
	}
	return stats
}

// Merge implements the RuntimeStats interface.
func (e *basicCopRuntimeStats) Merge(rs RuntimeStats) {
	tmp, ok := rs.(*basicCopRuntimeStats)
	if !ok {
		return
	}
	e.loop += tmp.loop
	e.rows += tmp.rows
	e.threads += tmp.threads
	if tmp.procTimes.Size() > 0 {
		e.procTimes.MergePercentile(&tmp.procTimes)
	}
	if tmp.tiflashStats != nil {
		if e.tiflashStats == nil {
			e.tiflashStats = &TiflashStats{}
		}
		e.tiflashStats.scanContext.Merge(tmp.tiflashStats.scanContext)
		e.tiflashStats.columnarScanContext.Merge(tmp.tiflashStats.columnarScanContext)
		e.tiflashStats.waitSummary.Merge(tmp.tiflashStats.waitSummary)
		e.tiflashStats.networkSummary.Merge(tmp.tiflashStats.networkSummary)
	}
}

// mergeExecSummary likes Merge, but it merges ExecutorExecutionSummary directly.
func (e *basicCopRuntimeStats) mergeExecSummary(summary *tipb.ExecutorExecutionSummary) {
	e.loop += (int32(*summary.NumIterations))
	e.rows += (int64(*summary.NumProducedRows))
	e.threads += int32(summary.GetConcurrency())
	e.procTimes.Add(Duration(int64(*summary.TimeProcessedNs)))
	if tiflashScanContext := summary.GetTiflashScanContext(); tiflashScanContext != nil {
		if e.tiflashStats == nil {
			e.tiflashStats = &TiflashStats{}
		}
		e.tiflashStats.scanContext.mergeExecSummary(tiflashScanContext)
	}
	if columnarScanContext := summary.GetColumnarScanContext(); columnarScanContext != nil {
		if e.tiflashStats == nil {
			e.tiflashStats = &TiflashStats{}
		}
		e.tiflashStats.columnarScanContext.mergeExecSummary(columnarScanContext)
	}
	if tiflashWaitSummary := summary.GetTiflashWaitSummary(); tiflashWaitSummary != nil {
		if e.tiflashStats == nil {
			e.tiflashStats = &TiflashStats{}
		}
		e.tiflashStats.waitSummary.mergeExecSummary(tiflashWaitSummary, *summary.TimeProcessedNs)
	}
	if tiflashNetworkSummary := summary.GetTiflashNetworkSummary(); tiflashNetworkSummary != nil {
		if e.tiflashStats == nil {
			e.tiflashStats = &TiflashStats{}
		}
		e.tiflashStats.networkSummary.mergeExecSummary(tiflashNetworkSummary)
	}
}

// Tp implements the RuntimeStats interface.
func (*basicCopRuntimeStats) Tp() int {
	return TpBasicCopRunTimeStats
}

// StmtCopRuntimeStats stores the cop runtime stats of the total statement
type StmtCopRuntimeStats struct {
	// TiflashNetworkStats stats all mpp tasks' network traffic info, nil if no any mpp tasks' network traffic
	TiflashNetworkStats *TiFlashNetworkTrafficSummary
}

// mergeExecSummary merges ExecutorExecutionSummary into stmt cop runtime stats directly.
func (e *StmtCopRuntimeStats) mergeExecSummary(summary *tipb.ExecutorExecutionSummary) {
	if tiflashNetworkSummary := summary.GetTiflashNetworkSummary(); tiflashNetworkSummary != nil {
		if e.TiflashNetworkStats == nil {
			e.TiflashNetworkStats = &TiFlashNetworkTrafficSummary{}
		}
		e.TiflashNetworkStats.mergeExecSummary(tiflashNetworkSummary)
	}
}

// CopRuntimeStats collects cop tasks' execution info.
type CopRuntimeStats struct {
	// stats stores the runtime statistics of coprocessor tasks.
	// The key of the map is the tikv-server address. Because a tikv-server can
	// have many region leaders, several coprocessor tasks can be sent to the
	// same tikv-server instance. We have to use a list to maintain all tasks
	// executed on each instance.
	stats               basicCopRuntimeStats
	scanDetail          util.ScanDetail
	timeDetail          util.TimeDetail
	readPoolTaskDetails *util.PoolTaskDetails
	storeType           kv.StoreType
	// summaryRows and summaryCount are a checked evidence path for consumers
	// that must distinguish missing execution summaries from an observed zero.
	// The legacy basic stats above remain unchanged for EXPLAIN formatting.
	summaryRows  int64
	summaryCount uint64
}

// GetActRows return total rows of CopRuntimeStats.
func (crs *CopRuntimeStats) GetActRows() int64 {
	return crs.stats.rows
}

// GetTasks return total tasks of CopRuntimeStats
func (crs *CopRuntimeStats) GetTasks() int32 {
	return int32(crs.stats.procTimes.size)
}

func (crs *CopRuntimeStats) recordSummaryEvidence(summary *tipb.ExecutorExecutionSummary) {
	// The response owner validates all required summary fields before recording
	// any plan in the response; mergeExecSummary relies on the same contract.
	crs.summaryRows += int64(summary.GetNumProducedRows())
	crs.summaryCount++
}

var zeroTimeDetail = util.TimeDetail{}

func (crs *CopRuntimeStats) String() string {
	procTimes := crs.stats.procTimes
	totalTasks := procTimes.size
	isTiFlashCop := crs.storeType == kv.TiFlash
	buf := bytes.NewBuffer(make([]byte, 0, 16))
	{
		printTiFlashSpecificInfo := func() {
			if isTiFlashCop {
				buf.WriteString(", ")
				buf.WriteString("threads:")
				buf.WriteString(strconv.Itoa(int(crs.stats.threads)))
				buf.WriteString("}")
				if crs.stats.tiflashStats != nil {
					if !crs.stats.tiflashStats.waitSummary.CanBeIgnored() {
						buf.WriteString(", ")
						buf.WriteString(crs.stats.tiflashStats.waitSummary.String())
					}
					if !crs.stats.tiflashStats.networkSummary.Empty() {
						buf.WriteString(", ")
						buf.WriteString(crs.stats.tiflashStats.networkSummary.String())
					}
					if !crs.stats.tiflashStats.columnarScanContext.Empty() {
						buf.WriteString(", ")
						buf.WriteString(crs.stats.tiflashStats.columnarScanContext.String())
					} else if !crs.stats.tiflashStats.scanContext.Empty() {
						buf.WriteString(", ")
						buf.WriteString(crs.stats.tiflashStats.scanContext.String())
					}
				}
			} else {
				buf.WriteString("}")
			}
		}
		if totalTasks == 1 {
			buf.WriteString(crs.storeType.Name())
			buf.WriteString("_task:{time:")
			buf.WriteString(FormatDuration(time.Duration(procTimes.GetPercentile(0))))
			buf.WriteString(", loops:")
			buf.WriteString(strconv.Itoa(int(crs.stats.loop)))
			printTiFlashSpecificInfo()
		} else if totalTasks > 0 {
			buf.WriteString(crs.storeType.Name())
			buf.WriteString("_task:{proc max:")
			buf.WriteString(FormatDuration(time.Duration(procTimes.GetMax().GetFloat64())))
			buf.WriteString(", min:")
			buf.WriteString(FormatDuration(time.Duration(procTimes.GetMin().GetFloat64())))
			buf.WriteString(", avg: ")
			buf.WriteString(FormatDuration(time.Duration(int64(procTimes.Sum()) / int64(totalTasks))))
			buf.WriteString(", p80:")
			buf.WriteString(FormatDuration(time.Duration(procTimes.GetPercentile(0.8))))
			buf.WriteString(", p95:")
			buf.WriteString(FormatDuration(time.Duration(procTimes.GetPercentile(0.95))))
			buf.WriteString(", iters:")
			buf.WriteString(strconv.Itoa(int(crs.stats.loop)))
			buf.WriteString(", tasks:")
			buf.WriteString(strconv.Itoa(totalTasks))
			printTiFlashSpecificInfo()
		}
	}
	if !isTiFlashCop {
		detail := crs.scanDetail.String()
		if detail != "" {
			buf.WriteString(", ")
			buf.WriteString(detail)
		}
		if crs.timeDetail != zeroTimeDetail {
			timeDetailStr := crs.timeDetail.String()
			if timeDetailStr != "" {
				buf.WriteString(", ")
				buf.WriteString(timeDetailStr)
			}
		}
		if !crs.readPoolTaskDetails.Empty() {
			buf.WriteString(", read_pool:")
			buf.WriteString(crs.readPoolTaskDetails.String())
		}
	}
	return buf.String()
}

// BasicRuntimeStats is the basic runtime stats.
type BasicRuntimeStats struct {
	// the count of executors with the same id
	executorCount atomic.Int32
	// executor's Next() called times.
	loop atomic.Int32
	// executor consume time, including open, next, and close time.
	consume atomic.Int64
	// executor open time.
	open atomic.Int64
	// executor close time.
	close atomic.Int64
	// executor return row count.
	rows atomic.Int64
}

// GetActRows return total rows of BasicRuntimeStats.
func (e *BasicRuntimeStats) GetActRows() int64 {
	return e.rows.Load()
}

// Clone implements the RuntimeStats interface.
// BasicRuntimeStats shouldn't implement Clone interface because all executors with the same executor_id
// should share the same BasicRuntimeStats, duplicated BasicRuntimeStats are easy to cause mistakes.
func (*BasicRuntimeStats) Clone() RuntimeStats {
	panic("BasicRuntimeStats should not implement Clone function")
}

// Merge implements the RuntimeStats interface.
func (e *BasicRuntimeStats) Merge(rs RuntimeStats) {
	tmp, ok := rs.(*BasicRuntimeStats)
	if !ok {
		return
	}
	e.loop.Add(tmp.loop.Load())
	e.consume.Add(tmp.consume.Load())
	e.open.Add(tmp.open.Load())
	e.close.Add(tmp.close.Load())
	e.rows.Add(tmp.rows.Load())
}

// Tp implements the RuntimeStats interface.
func (*BasicRuntimeStats) Tp() int {
	return TpBasicRuntimeStats
}

// RootRuntimeStats is the executor runtime stats that combine with multiple runtime stats.
type RootRuntimeStats struct {
	basic    *BasicRuntimeStats
	groupRss []RuntimeStats
}

// NewRootRuntimeStats returns a new RootRuntimeStats
func NewRootRuntimeStats() *RootRuntimeStats {
	return &RootRuntimeStats{}
}

// GetActRows return total rows of RootRuntimeStats.
func (e *RootRuntimeStats) GetActRows() int64 {
	if e.basic == nil {
		return 0
	}
	return e.basic.rows.Load()
}

// MergeStats merges stats in the RootRuntimeStats and return the stats suitable for display directly.
func (e *RootRuntimeStats) MergeStats() (basic *BasicRuntimeStats, groups []RuntimeStats) {
	return e.basic, e.groupRss
}

// String implements the RuntimeStats interface.
func (e *RootRuntimeStats) String() string {
	basic, groups := e.MergeStats()
	strs := make([]string, 0, len(groups)+1)
	if basic != nil {
		strs = append(strs, basic.String())
	}
	for _, group := range groups {
		str := group.String()
		if len(str) > 0 {
			strs = append(strs, str)
		}
	}
	return strings.Join(strs, ", ")
}

// Record records executor's execution.
func (e *BasicRuntimeStats) Record(d time.Duration, rowNum int) {
	e.loop.Add(1)
	e.consume.Add(int64(d))
	e.rows.Add(int64(rowNum))
}

// RecordOpen records executor's open time.
func (e *BasicRuntimeStats) RecordOpen(d time.Duration) {
	e.consume.Add(int64(d))
	e.open.Add(int64(d))
}

// RecordClose records executor's close time.
func (e *BasicRuntimeStats) RecordClose(d time.Duration) {
	e.consume.Add(int64(d))
	e.close.Add(int64(d))
}

// SetRowNum sets the row num.
func (e *BasicRuntimeStats) SetRowNum(rowNum int64) {
	e.rows.Store(rowNum)
}

// String implements the RuntimeStats interface.
func (e *BasicRuntimeStats) String() string {
	if e == nil {
		return ""
	}
	var str strings.Builder
	timePrefix := ""
	if e.executorCount.Load() > 1 {
		timePrefix = "total_"
	}
	totalTime := e.consume.Load()
	openTime := e.open.Load()
	closeTime := e.close.Load()
	str.WriteString(timePrefix)
	str.WriteString("time:")
	str.WriteString(FormatDuration(time.Duration(totalTime)))
	str.WriteString(", ")
	str.WriteString(timePrefix)
	str.WriteString("open:")
	str.WriteString(FormatDuration(time.Duration(openTime)))
	str.WriteString(", ")
	str.WriteString(timePrefix)
	str.WriteString("close:")
	str.WriteString(FormatDuration(time.Duration(closeTime)))
	str.WriteString(", loops:")
	str.WriteString(strconv.FormatInt(int64(e.loop.Load()), 10))
	return str.String()
}

// GetTime get the int64 total time
func (e *BasicRuntimeStats) GetTime() int64 {
	return e.consume.Load()
}

// RuntimeStatsColl collects executors's execution info.
type RuntimeStatsColl struct {
	rootStats                  map[int]*RootRuntimeStats
	copStats                   map[int]*CopRuntimeStats
	analyzeScanBytes           map[int]float64
	indexJoinRangeRows         map[int]int64
	tiFlashExecutionUnits      map[int]TiFlashExecutionUnits
	copResponseSummaryExpected map[int]copResponseSummaryExpectation
	stmtCopStats               StmtCopRuntimeStats
	mu                         sync.Mutex
}

type copResponseSummaryExpectation struct {
	count   uint64
	invalid bool
}

// NewRuntimeStatsColl creates new executor collector.
// Reuse the object to reduce allocation when *RuntimeStatsColl is not nil.
func NewRuntimeStatsColl(reuse *RuntimeStatsColl) *RuntimeStatsColl {
	if reuse != nil {
		// Reuse map is cheaper than create a new map object.
		// Go compiler optimize this cleanup code pattern to a clearmap() function.
		reuse.mu.Lock()
		defer reuse.mu.Unlock()
		for k := range reuse.rootStats {
			delete(reuse.rootStats, k)
		}
		for k := range reuse.copStats {
			delete(reuse.copStats, k)
		}
		clear(reuse.tiFlashExecutionUnits)
		clear(reuse.indexJoinRangeRows)
		for k := range reuse.analyzeScanBytes {
			delete(reuse.analyzeScanBytes, k)
		}
		for k := range reuse.copResponseSummaryExpected {
			delete(reuse.copResponseSummaryExpected, k)
		}
		return reuse
	}
	return &RuntimeStatsColl{
		rootStats:                  make(map[int]*RootRuntimeStats),
		copStats:                   make(map[int]*CopRuntimeStats),
		copResponseSummaryExpected: make(map[int]copResponseSummaryExpectation),
	}
}

// EstimateScanBytes prefers backend-reported total bytes for a logical scan
// request and falls back to the processed-byte ratio when total bytes are zero.
// Run it before merging independent requests because the fallback is not linear.
func EstimateScanBytes(totalKeys, processedKeys, processedBytes, totalBytes int64) (float64, bool) {
	if totalKeys < 0 || processedKeys < 0 || processedBytes < 0 || totalBytes < 0 {
		return 0, false
	}
	if totalBytes > 0 {
		return float64(totalBytes), true
	}
	if processedKeys == 0 {
		return 0, processedBytes == 0
	}
	if totalKeys == 0 || processedBytes == 0 {
		return 0, false
	}
	scanBytes := float64(processedBytes) / float64(processedKeys) * float64(totalKeys)
	if scanBytes < 0 || math.IsNaN(scanBytes) || math.IsInf(scanBytes, 0) {
		return 0, false
	}
	return scanBytes, true
}

// RecordAnalyzeScanBytes adds one logical Analyze request's scan-byte estimate.
func (e *RuntimeStatsColl) RecordAnalyzeScanBytes(planID int, scanBytes float64) {
	if e == nil || planID <= 0 || scanBytes < 0 || math.IsNaN(scanBytes) || math.IsInf(scanBytes, 0) {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.analyzeScanBytes == nil {
		e.analyzeScanBytes = make(map[int]float64)
	}
	e.analyzeScanBytes[planID] += scanBytes
}

// GetAnalyzeScanBytes returns the statement total accumulated from logical
// Analyze requests before their scan-detail fields were flattened together.
func (e *RuntimeStatsColl) GetAnalyzeScanBytes(planID int) (float64, bool) {
	if e == nil {
		return 0, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	scanBytes, ok := e.analyzeScanBytes[planID]
	return scanBytes, ok
}

// RegisterStats register execStat for a executor.
func (e *RuntimeStatsColl) RegisterStats(planID int, info RuntimeStats) {
	e.mu.Lock()
	defer e.mu.Unlock()
	stats, ok := e.rootStats[planID]
	if !ok {
		stats = NewRootRuntimeStats()
		e.rootStats[planID] = stats
	}
	tp := info.Tp()
	found := false
	for _, rss := range stats.groupRss {
		if rss.Tp() == tp {
			rss.Merge(info)
			found = true
			break
		}
	}
	if !found {
		stats.groupRss = append(stats.groupRss, info)
	}
}

// GetBasicRuntimeStats gets basicRuntimeStats for a executor
// When rootStat/rootStat's basicRuntimeStats is nil, the behavior is decided by initNewExecutorStats argument:
// 1. If true, it created a new one, and increase basicRuntimeStats' executorCount
// 2. Else, it returns nil
func (e *RuntimeStatsColl) GetBasicRuntimeStats(planID int, initNewExecutorStats bool) *BasicRuntimeStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	stats, ok := e.rootStats[planID]
	if !ok && initNewExecutorStats {
		stats = NewRootRuntimeStats()
		e.rootStats[planID] = stats
	}
	if stats == nil {
		return nil
	}

	if stats.basic == nil && initNewExecutorStats {
		stats.basic = &BasicRuntimeStats{}
		stats.basic.executorCount.Add(1)
	} else if stats.basic != nil && initNewExecutorStats {
		stats.basic.executorCount.Add(1)
	}
	return stats.basic
}

// GetStmtCopRuntimeStats gets execStat for a executor.
func (e *RuntimeStatsColl) GetStmtCopRuntimeStats() StmtCopRuntimeStats {
	return e.stmtCopStats
}

// GetRootStatsIfExists gets existing runtime stats without creating an empty
// entry when planID has not registered any root stats.
func (e *RuntimeStatsColl) GetRootStatsIfExists(planID int) (*RootRuntimeStats, bool) {
	if e == nil {
		return nil, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	runtimeStats, exists := e.rootStats[planID]
	return runtimeStats, exists
}

// GetRootStats gets execStat for a executor.
func (e *RuntimeStatsColl) GetRootStats(planID int) *RootRuntimeStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	runtimeStats, exists := e.rootStats[planID]
	if !exists {
		runtimeStats = NewRootRuntimeStats()
		e.rootStats[planID] = runtimeStats
	}
	return runtimeStats
}

// GetPlanActRows returns the actual rows of the plan.
func (e *RuntimeStatsColl) GetPlanActRows(planID int) int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	runtimeStats, exists := e.rootStats[planID]
	if !exists {
		return 0
	}
	return runtimeStats.GetActRows()
}

// RootRowsSnapshot is a value-only copy of one root operator's row evidence.
type RootRowsSnapshot struct {
	Rows     int64
	observed bool
	invalid  bool
}

// Observed reports whether at least one executor Next call recorded rows.
func (s RootRowsSnapshot) Observed() bool {
	return !s.invalid && s.Rows >= 0 && s.observed
}

// Invalid reports malformed row or record counters.
func (s RootRowsSnapshot) Invalid() bool {
	return s.invalid || s.Rows < 0
}

// GetRootRowsSnapshot returns scalar evidence without creating a root-stats
// entry or exposing a live BasicRuntimeStats pointer.
func (e *RuntimeStatsColl) GetRootRowsSnapshot(planID int) RootRowsSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	root, ok := e.rootStats[planID]
	if !ok || root == nil || root.basic == nil {
		return RootRowsSnapshot{}
	}
	rows := root.basic.rows.Load()
	records := root.basic.loop.Load()
	return RootRowsSnapshot{
		Rows:     rows,
		observed: records > 0,
		invalid:  rows < 0 || records < 0,
	}
}

// CopRowsSnapshot is a value-only copy of TiKV execution-summary evidence.
// ExpectedSummaries counts received responses that should contain this plan's
// summary; it is response-summary coverage, not physical-attempt coverage.
type CopRowsSnapshot struct {
	Rows              int64
	ObservedSummaries uint64
	ExpectedSummaries uint64
	Invalid           bool
}

// Complete reports whether every received-response expectation has one valid
// execution summary. A real zero has equal positive counts and Rows == 0.
func (s CopRowsSnapshot) Complete() bool {
	return s.Observed() && s.ObservedSummaries == s.ExpectedSummaries
}

// Observed reports whether at least one valid response summary can contribute
// rows. Missing summary slots remain visible through Complete and are skipped;
// contradictory counts and negative row counts are not usable.
func (s CopRowsSnapshot) Observed() bool {
	return !s.Invalid && s.Rows >= 0 && s.ExpectedSummaries > 0 &&
		s.ObservedSummaries > 0 && s.ObservedSummaries <= s.ExpectedSummaries
}

// RecordExpectedCopResponseSummaries records the summary slots owned by one
// consumed TiKV response. It must run before validating the returned summary
// slice so missing or mismatched summaries remain observable.
func (e *RuntimeStatsColl) RecordExpectedCopResponseSummaries(planIDs []int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, planID := range planIDs {
		if planID <= 0 {
			continue
		}
		expectation := e.copResponseSummaryExpected[planID]
		expectation.count++
		e.copResponseSummaryExpected[planID] = expectation
	}
}

// InvalidateCopResponseSummaries marks every summary slot in one malformed
// response vector unusable. The caller records the response expectations first,
// so missing vectors can remain partial without being classified as malformed.
func (e *RuntimeStatsColl) InvalidateCopResponseSummaries(planIDs []int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, planID := range planIDs {
		if planID <= 0 {
			continue
		}
		expectation := e.copResponseSummaryExpected[planID]
		expectation.invalid = true
		e.copResponseSummaryExpected[planID] = expectation
	}
}

// GetCopRowsSnapshot returns checked row and response-summary evidence for one
// cop plan lookup key without exposing its mutable runtime-stat object.
func (e *RuntimeStatsColl) GetCopRowsSnapshot(planID int) CopRowsSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	expectation := e.copResponseSummaryExpected[planID]
	snapshot := CopRowsSnapshot{
		ExpectedSummaries: expectation.count,
		Invalid:           expectation.invalid,
	}
	if stats, ok := e.copStats[planID]; ok && stats != nil {
		snapshot.Rows = stats.summaryRows
		snapshot.ObservedSummaries = stats.summaryCount
		snapshot.Invalid = snapshot.Invalid || snapshot.ObservedSummaries > snapshot.ExpectedSummaries
	}
	return snapshot
}

// GetRootWriteCPUWork returns a scalar snapshot, distinguishing missing evidence from zero work.
func (e *RuntimeStatsColl) GetRootWriteCPUWork(planID int) (float64, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if root := e.rootStats[planID]; root != nil {
		for _, stats := range root.groupRss {
			if provider, ok := stats.(*WriteRuntimeStats); ok {
				return provider.CPUWork, true
			}
		}
	}
	return 0, false
}

// RecordIndexJoinRangeRows counts a batch of outer keys entering BuildRangesByRow.
// The same keys may be evaluated separately for multiple partitions.
func (e *RuntimeStatsColl) RecordIndexJoinRangeRows(planID, rows int) {
	if e == nil || rows == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.indexJoinRangeRows == nil {
		e.indexJoinRangeRows = make(map[int]int64)
	}
	n := e.indexJoinRangeRows[planID]
	if n < 0 || rows < 0 || int64(rows) > math.MaxInt64-n {
		e.indexJoinRangeRows[planID] = -1
		return
	}
	e.indexJoinRangeRows[planID] = n + int64(rows)
}

// GetIndexJoinRangeRows returns zero without evidence and a negative value on overflow.
func (e *RuntimeStatsColl) GetIndexJoinRangeRows(planID int) int64 {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.indexJoinRangeRows[planID]
}

// GetRootJoinedRows returns candidate pairs, distinguishing missing evidence from zero.
// Like the producer counters, this evidence is consumed after executor teardown.
func (e *RuntimeStatsColl) GetRootJoinedRows(planID int) (int64, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if root := e.rootStats[planID]; root != nil {
		for _, stats := range root.groupRss {
			if provider, ok := stats.(*JoinedRowsRuntimeStats); ok {
				return provider.Rows, true
			}
		}
	}
	return 0, false
}

// GetRootHashStateRowsSnapshot returns the typed hash-state provider's scalar
// snapshot without exposing the live runtime-stat object.
func (e *RuntimeStatsColl) GetRootHashStateRowsSnapshot(planID int) (HashStateRowsSnapshot, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	root, ok := e.rootStats[planID]
	if !ok || root == nil {
		return HashStateRowsSnapshot{}, false
	}
	for _, stats := range root.groupRss {
		if provider, ok := stats.(*HashStateRuntimeStats); ok {
			return provider.HashStateRowsSnapshot(), true
		}
	}
	return HashStateRowsSnapshot{}, false
}

// GetCopStats gets the CopRuntimeStats specified by planID.
func (e *RuntimeStatsColl) GetCopStats(planID int) *CopRuntimeStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	copStats, ok := e.copStats[planID]
	if !ok {
		return nil
	}
	return copStats
}

// GetCopScanDetail returns a value snapshot of the scan detail collected for
// the cop plan identified by planID.
func (e *RuntimeStatsColl) GetCopScanDetail(planID int) (util.ScanDetail, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	copStats, ok := e.copStats[planID]
	if !ok {
		return util.ScanDetail{}, false
	}
	return copStats.scanDetail, true
}

// GetCopCountAndRows returns the total cop-tasks count and total rows of all cop-tasks.
func (e *RuntimeStatsColl) GetCopCountAndRows(planID int) (int32, int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	copStats, ok := e.copStats[planID]
	if !ok {
		return 0, 0
	}
	return copStats.GetTasks(), copStats.GetActRows()
}

func getPlanIDFromExecutionSummary(summary *tipb.ExecutorExecutionSummary) (int, bool) {
	if summary.GetExecutorId() != "" {
		strs := strings.Split(summary.GetExecutorId(), "_")
		if id, err := strconv.Atoi(strs[len(strs)-1]); err == nil {
			return id, true
		}
	}
	return 0, false
}

// RecordCopStats records a specific cop task's execution details.
func (e *RuntimeStatsColl) RecordCopStats(
	planID int,
	storeType kv.StoreType,
	scan *util.ScanDetail,
	time util.TimeDetail,
	readPoolTaskDetails *util.PoolTaskDetails,
	summary *tipb.ExecutorExecutionSummary,
) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	copStats, ok := e.copStats[planID]
	if !ok {
		copStats = &CopRuntimeStats{
			timeDetail: time,
			storeType:  storeType,
		}
		if scan != nil {
			copStats.scanDetail = *scan
		}
		e.copStats[planID] = copStats
	} else {
		if scan != nil {
			copStats.scanDetail.Merge(scan)
		}
		copStats.timeDetail.Merge(&time)
	}
	copStats.readPoolTaskDetails = mergeReadPoolTaskDetails(copStats.readPoolTaskDetails, readPoolTaskDetails)
	if summary != nil {
		// for TiFlash cop response, ExecutorExecutionSummary contains executor id, so if there is a valid executor id in
		// summary, use it overwrite the planID
		id, valid := getPlanIDFromExecutionSummary(summary)
		if valid && id != planID {
			planID = id
			copStats, ok = e.copStats[planID]
			if !ok {
				copStats = &CopRuntimeStats{
					storeType: storeType,
				}
				e.copStats[planID] = copStats
			}
		}
		copStats.recordSummaryEvidence(summary)
		copStats.stats.mergeExecSummary(summary)
		e.stmtCopStats.mergeExecSummary(summary)
	}
	return planID
}

// RecordOneCopTask records a specific cop tasks's execution summary.
func (e *RuntimeStatsColl) RecordOneCopTask(planID int, storeType kv.StoreType, summary *tipb.ExecutorExecutionSummary) int {
	// for TiFlash cop response, ExecutorExecutionSummary contains executor id, so if there is a valid executor id in
	// summary, use it overwrite the planID
	if id, valid := getPlanIDFromExecutionSummary(summary); valid {
		planID = id
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	copStats, ok := e.copStats[planID]
	if !ok {
		copStats = &CopRuntimeStats{
			storeType: storeType,
		}
		e.copStats[planID] = copStats
	}
	copStats.recordSummaryEvidence(summary)
	copStats.stats.mergeExecSummary(summary)
	e.stmtCopStats.mergeExecSummary(summary)
	return planID
}

// ExistsRootStats checks if the planID exists in the rootStats collection.
func (e *RuntimeStatsColl) ExistsRootStats(planID int) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, exists := e.rootStats[planID]
	return exists
}

// ExistsCopStats checks if the planID exists in the copStats collection.
func (e *RuntimeStatsColl) ExistsCopStats(planID int) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, exists := e.copStats[planID]
	return exists
}

// FormattedPlanRuntimeStats holds a thread-safe formatted snapshot of one
// operator's root and coprocessor runtime stats.
type FormattedPlanRuntimeStats struct {
	HasRootStats      bool
	HasCopStats       bool
	RootActRows       int64
	CopActRows        int64
	RootBasicExecInfo string
	RootGroupExecInfo []string
	RootSummary       string
	CopExecInfo       string
}

// FormatPlanStats formats the root and cop runtime stats of planID while holding
// e.mu, avoiding data races when another goroutine inspects a running statement.
func (e *RuntimeStatsColl) FormatPlanStats(planID int) (res FormattedPlanRuntimeStats) {
	if e == nil {
		return res
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if rootStats, ok := e.rootStats[planID]; ok && rootStats != nil {
		res.HasRootStats = true
		res.RootActRows = rootStats.GetActRows()
		basic, groups := rootStats.MergeStats()
		strs := make([]string, 0, len(groups)+1)
		if basic != nil {
			res.RootBasicExecInfo = basic.String()
			strs = append(strs, res.RootBasicExecInfo)
		}
		for _, group := range groups {
			str := group.String()
			if len(str) > 0 {
				res.RootGroupExecInfo = append(res.RootGroupExecInfo, str)
				strs = append(strs, str)
			}
		}
		res.RootSummary = strings.Join(strs, ", ")
	}
	if copStats, ok := e.copStats[planID]; ok && copStats != nil {
		res.HasCopStats = true
		res.CopActRows = copStats.GetActRows()
		res.CopExecInfo = copStats.String()
	}
	return res
}

// ConcurrencyInfo is used to save the concurrency information of the executor operator
type ConcurrencyInfo struct {
	concurrencyName string
	concurrencyNum  int
}

// NewConcurrencyInfo creates new executor's concurrencyInfo.
func NewConcurrencyInfo(name string, num int) *ConcurrencyInfo {
	return &ConcurrencyInfo{name, num}
}

// RuntimeStatsWithConcurrencyInfo is the BasicRuntimeStats with ConcurrencyInfo.
type RuntimeStatsWithConcurrencyInfo struct {
	// executor concurrency information
	concurrency []*ConcurrencyInfo
	// protect concurrency
	sync.Mutex
}

// Tp implements the RuntimeStats interface.
func (*RuntimeStatsWithConcurrencyInfo) Tp() int {
	return TpRuntimeStatsWithConcurrencyInfo
}

// SetConcurrencyInfo sets the concurrency informations.
// We must clear the concurrencyInfo first when we call the SetConcurrencyInfo.
// When the num <= 0, it means the exector operator is not executed parallel.
func (e *RuntimeStatsWithConcurrencyInfo) SetConcurrencyInfo(infos ...*ConcurrencyInfo) {
	e.Lock()
	defer e.Unlock()
	e.concurrency = e.concurrency[:0]
	e.concurrency = append(e.concurrency, infos...)
}

// Clone implements the RuntimeStats interface.
func (e *RuntimeStatsWithConcurrencyInfo) Clone() RuntimeStats {
	newRs := &RuntimeStatsWithConcurrencyInfo{
		concurrency: make([]*ConcurrencyInfo, 0, len(e.concurrency)),
	}
	newRs.concurrency = append(newRs.concurrency, e.concurrency...)
	return newRs
}

// String implements the RuntimeStats interface.
func (e *RuntimeStatsWithConcurrencyInfo) String() string {
	buf := bytes.NewBuffer(make([]byte, 0, 8))
	if len(e.concurrency) > 0 {
		for i, concurrency := range e.concurrency {
			if i > 0 {
				buf.WriteString(", ")
			}
			if concurrency.concurrencyNum > 0 {
				buf.WriteString(concurrency.concurrencyName)
				buf.WriteByte(':')
				buf.WriteString(strconv.Itoa(concurrency.concurrencyNum))
			} else {
				buf.WriteString(concurrency.concurrencyName)
				buf.WriteString(":OFF")
			}
		}
	}
	return buf.String()
}

// Merge implements the RuntimeStats interface.
func (*RuntimeStatsWithConcurrencyInfo) Merge(RuntimeStats) {}

// RuntimeStatsWithCommit is the RuntimeStats with commit detail.
type RuntimeStatsWithCommit struct {
	Commit         *util.CommitDetails
	LockKeys       *util.LockKeysDetails
	SharedLockKeys *util.LockKeysDetails
	TxnCnt         int
}

// Tp implements the RuntimeStats interface.
func (*RuntimeStatsWithCommit) Tp() int {
	return TpRuntimeStatsWithCommit
}

// MergeCommitDetails merges the commit details.
func (e *RuntimeStatsWithCommit) MergeCommitDetails(detail *util.CommitDetails) {
	if detail == nil {
		return
	}
	if e.Commit == nil {
		e.Commit = detail
		e.TxnCnt = 1
		return
	}
	e.Commit.Merge(detail)
	e.TxnCnt++
}

// Merge implements the RuntimeStats interface.
func (e *RuntimeStatsWithCommit) Merge(rs RuntimeStats) {
	tmp, ok := rs.(*RuntimeStatsWithCommit)
	if !ok {
		return
	}
	e.TxnCnt += tmp.TxnCnt
	if tmp.Commit != nil {
		if e.Commit == nil {
			e.Commit = &util.CommitDetails{}
		}
		e.Commit.Merge(tmp.Commit)
	}

	if tmp.LockKeys != nil {
		if e.LockKeys == nil {
			e.LockKeys = &util.LockKeysDetails{}
		}
		e.LockKeys.Merge(tmp.LockKeys)
	}

	if tmp.SharedLockKeys != nil {
		if e.SharedLockKeys == nil {
			e.SharedLockKeys = &util.LockKeysDetails{}
		}
		e.SharedLockKeys.Merge(tmp.SharedLockKeys)
	}
}

// Clone implements the RuntimeStats interface.
func (e *RuntimeStatsWithCommit) Clone() RuntimeStats {
	newRs := RuntimeStatsWithCommit{
		TxnCnt: e.TxnCnt,
	}
	if e.Commit != nil {
		newRs.Commit = e.Commit.Clone()
	}
	if e.LockKeys != nil {
		newRs.LockKeys = e.LockKeys.Clone()
	}
	if e.SharedLockKeys != nil {
		newRs.SharedLockKeys = e.SharedLockKeys.Clone()
	}
	return &newRs
}

// String implements the RuntimeStats interface.
func (e *RuntimeStatsWithCommit) String() string {
	buf := bytes.NewBuffer(make([]byte, 0, 32))
	if e.Commit != nil {
		buf.WriteString("commit_txn: {")
		// Only print out when there are more than 1 transaction.
		if e.TxnCnt > 1 {
			buf.WriteString("count: ")
			buf.WriteString(strconv.Itoa(e.TxnCnt))
			buf.WriteString(", ")
		}
		if e.Commit.PrewriteTime > 0 {
			buf.WriteString("prewrite:")
			buf.WriteString(FormatDuration(e.Commit.PrewriteTime))
		}
		if e.Commit.WaitPrewriteBinlogTime > 0 {
			buf.WriteString(", wait_prewrite_binlog:")
			buf.WriteString(FormatDuration(e.Commit.WaitPrewriteBinlogTime))
		}
		if e.Commit.GetCommitTsTime > 0 {
			buf.WriteString(", get_commit_ts:")
			buf.WriteString(FormatDuration(e.Commit.GetCommitTsTime))
		}
		if e.Commit.CommitTime > 0 {
			buf.WriteString(", commit:")
			buf.WriteString(FormatDuration(e.Commit.CommitTime))
		}
		e.Commit.Mu.Lock()
		commitBackoffTime := e.Commit.Mu.CommitBackoffTime
		if commitBackoffTime > 0 {
			buf.WriteString(", backoff: {time: ")
			buf.WriteString(FormatDuration(time.Duration(commitBackoffTime)))
			if len(e.Commit.Mu.PrewriteBackoffTypes) > 0 {
				buf.WriteString(", prewrite type: ")
				e.formatBackoff(buf, e.Commit.Mu.PrewriteBackoffTypes)
			}
			if len(e.Commit.Mu.CommitBackoffTypes) > 0 {
				buf.WriteString(", commit type: ")
				e.formatBackoff(buf, e.Commit.Mu.CommitBackoffTypes)
			}
			buf.WriteString("}")
		}
		if e.Commit.Mu.SlowestPrewrite.ReqTotalTime > 0 {
			buf.WriteString(", slowest_prewrite_rpc: {total: ")
			buf.WriteString(strconv.FormatFloat(e.Commit.Mu.SlowestPrewrite.ReqTotalTime.Seconds(), 'f', 3, 64))
			buf.WriteString("s, region_id: ")
			buf.WriteString(strconv.FormatUint(e.Commit.Mu.SlowestPrewrite.Region, 10))
			buf.WriteString(", store: ")
			buf.WriteString(e.Commit.Mu.SlowestPrewrite.StoreAddr)
			buf.WriteString(", ")
			buf.WriteString(e.Commit.Mu.SlowestPrewrite.ExecDetails.String())
			buf.WriteString("}")
		}
		if e.Commit.Mu.CommitPrimary.ReqTotalTime > 0 {
			buf.WriteString(", commit_primary_rpc: {total: ")
			buf.WriteString(strconv.FormatFloat(e.Commit.Mu.CommitPrimary.ReqTotalTime.Seconds(), 'f', 3, 64))
			buf.WriteString("s, region_id: ")
			buf.WriteString(strconv.FormatUint(e.Commit.Mu.CommitPrimary.Region, 10))
			buf.WriteString(", store: ")
			buf.WriteString(e.Commit.Mu.CommitPrimary.StoreAddr)
			buf.WriteString(", ")
			buf.WriteString(e.Commit.Mu.CommitPrimary.ExecDetails.String())
			buf.WriteString("}")
		}
		e.Commit.Mu.Unlock()
		if e.Commit.ResolveLock.ResolveLockTime > 0 {
			buf.WriteString(", resolve_lock: ")
			buf.WriteString(FormatDuration(time.Duration(e.Commit.ResolveLock.ResolveLockTime)))
		}

		prewriteRegionNum := atomic.LoadInt32(&e.Commit.PrewriteRegionNum)
		if prewriteRegionNum > 0 {
			buf.WriteString(", region_num:")
			buf.WriteString(strconv.FormatInt(int64(prewriteRegionNum), 10))
		}
		if e.Commit.WriteKeys > 0 {
			buf.WriteString(", write_keys:")
			buf.WriteString(strconv.FormatInt(int64(e.Commit.WriteKeys), 10))
		}
		if e.Commit.WriteSize > 0 {
			buf.WriteString(", write_byte:")
			buf.WriteString(strconv.FormatInt(int64(e.Commit.WriteSize), 10))
		}
		if e.Commit.TxnRetry > 0 {
			buf.WriteString(", txn_retry:")
			buf.WriteString(strconv.FormatInt(int64(e.Commit.TxnRetry), 10))
		}
		buf.WriteString("}")
	}
	e.formatLockKeysDetails(buf, "lock_keys", e.LockKeys)
	e.formatLockKeysDetails(buf, "shared_lock_keys", e.SharedLockKeys)
	return buf.String()
}

func (*RuntimeStatsWithCommit) formatBackoff(buf *bytes.Buffer, backoffTypes []string) {
	if len(backoffTypes) == 0 {
		return
	}
	tpMap := make(map[string]struct{})
	tpArray := []string{}
	for _, tpStr := range backoffTypes {
		_, ok := tpMap[tpStr]
		if ok {
			continue
		}
		tpMap[tpStr] = struct{}{}
		tpArray = append(tpArray, tpStr)
	}
	slices.Sort(tpArray)
	buf.WriteByte('[')
	for i, tp := range tpArray {
		if i > 0 {
			buf.WriteString(" ")
		}
		buf.WriteString(tp)
	}
	buf.WriteByte(']')
}

func (e *RuntimeStatsWithCommit) formatLockKeysDetails(buf *bytes.Buffer, label string, lockKeys *util.LockKeysDetails) {
	if lockKeys == nil {
		return
	}
	if buf.Len() > 0 {
		buf.WriteString(", ")
	}
	buf.WriteString(label)
	buf.WriteString(": {")
	if lockKeys.TotalTime > 0 {
		buf.WriteString("time:")
		buf.WriteString(FormatDuration(lockKeys.TotalTime))
	}
	if lockKeys.RegionNum > 0 {
		buf.WriteString(", region:")
		buf.WriteString(strconv.FormatInt(int64(lockKeys.RegionNum), 10))
	}
	if lockKeys.LockKeys > 0 {
		buf.WriteString(", keys:")
		buf.WriteString(strconv.FormatInt(int64(lockKeys.LockKeys), 10))
	}
	if lockKeys.ResolveLock.ResolveLockTime > 0 {
		buf.WriteString(", resolve_lock:")
		buf.WriteString(FormatDuration(time.Duration(lockKeys.ResolveLock.ResolveLockTime)))
	}
	lockKeys.Mu.Lock()
	if lockKeys.BackoffTime > 0 {
		buf.WriteString(", backoff: {time: ")
		buf.WriteString(FormatDuration(time.Duration(lockKeys.BackoffTime)))
		if len(lockKeys.Mu.BackoffTypes) > 0 {
			buf.WriteString(", type: ")
			e.formatBackoff(buf, lockKeys.Mu.BackoffTypes)
		}
		buf.WriteString("}")
	}
	if lockKeys.Mu.SlowestReqTotalTime > 0 {
		buf.WriteString(", slowest_rpc: {total: ")
		buf.WriteString(strconv.FormatFloat(lockKeys.Mu.SlowestReqTotalTime.Seconds(), 'f', 3, 64))
		buf.WriteString("s, region_id: ")
		buf.WriteString(strconv.FormatUint(lockKeys.Mu.SlowestRegion, 10))
		buf.WriteString(", store: ")
		buf.WriteString(lockKeys.Mu.SlowestStoreAddr)
		buf.WriteString(", ")
		buf.WriteString(lockKeys.Mu.SlowestExecDetails.String())
		buf.WriteString("}")
	}
	lockKeys.Mu.Unlock()
	if lockKeys.LockRPCTime > 0 {
		buf.WriteString(", lock_rpc:")
		buf.WriteString(time.Duration(lockKeys.LockRPCTime).String())
	}
	if lockKeys.LockRPCCount > 0 {
		buf.WriteString(", rpc_count:")
		buf.WriteString(strconv.FormatInt(lockKeys.LockRPCCount, 10))
	}
	if lockKeys.RetryCount > 0 {
		buf.WriteString(", retry_count:")
		buf.WriteString(strconv.FormatInt(int64(lockKeys.RetryCount), 10))
	}
	buf.WriteString("}")
}

// RURuntimeStats wraps RU v1 details for EXPLAIN output.
type RURuntimeStats struct {
	*util.RUDetails
}

// String implements the RuntimeStats interface.
func (e *RURuntimeStats) String() string {
	if e.RUDetails == nil {
		return ""
	}
	buf := bytes.NewBuffer(make([]byte, 0, 8))
	buf.WriteString("RU:")
	buf.WriteString(strconv.FormatFloat(e.RRU()+e.WRU(), 'f', 2, 64))
	return buf.String()
}

// Clone implements the RuntimeStats interface.
func (e *RURuntimeStats) Clone() RuntimeStats {
	if e == nil {
		return &RURuntimeStats{}
	}
	var ruDetails *util.RUDetails
	if e.RUDetails != nil {
		ruDetails = e.RUDetails.Clone()
	}
	return &RURuntimeStats{
		RUDetails: ruDetails,
	}
}

// Merge implements the RuntimeStats interface.
func (e *RURuntimeStats) Merge(other RuntimeStats) {
	if tmp, ok := other.(*RURuntimeStats); ok {
		if e.RUDetails != nil && tmp.RUDetails != nil {
			e.RUDetails.Merge(tmp.RUDetails)
		} else if e.RUDetails == nil && tmp.RUDetails != nil {
			e.RUDetails = tmp.RUDetails.Clone()
		}
	}
}

// Tp implements the RuntimeStats interface.
func (*RURuntimeStats) Tp() int {
	return TpRURuntimeStats
}

// ExplainRURuntimeStats stores per-operator RU values for EXPLAIN ANALYZE FORMAT='ru'.
type ExplainRURuntimeStats struct {
	SelfRU float64
	CumRU  float64
}

// String implements the RuntimeStats interface.
func (e *ExplainRURuntimeStats) String() string {
	if e == nil || (e.SelfRU == 0 && e.CumRU == 0) {
		return ""
	}
	buf := bytes.NewBuffer(make([]byte, 0, 24))
	buf.WriteString("selfRU:")
	buf.WriteString(strconv.FormatFloat(e.SelfRU, 'f', 2, 64))
	buf.WriteString(", cumRU:")
	buf.WriteString(strconv.FormatFloat(e.CumRU, 'f', 2, 64))
	return buf.String()
}

// Clone implements the RuntimeStats interface.
func (e *ExplainRURuntimeStats) Clone() RuntimeStats {
	if e == nil {
		return &ExplainRURuntimeStats{}
	}
	return &ExplainRURuntimeStats{
		SelfRU: e.SelfRU,
		CumRU:  e.CumRU,
	}
}

// Merge implements the RuntimeStats interface.
func (e *ExplainRURuntimeStats) Merge(other RuntimeStats) {
	if tmp, ok := other.(*ExplainRURuntimeStats); ok {
		e.SelfRU += tmp.SelfRU
		e.CumRU += tmp.CumRU
	}
}

// Tp implements the RuntimeStats interface.
func (*ExplainRURuntimeStats) Tp() int {
	return TpExplainRURuntimeStats
}

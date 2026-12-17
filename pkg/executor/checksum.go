// Copyright 2018 PingCAP, Inc.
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
	"math"
	"strconv"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/distsql"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tipb/go-tipb"
	"go.uber.org/zap"
)

var _ exec.Executor = &ChecksumTableExec{}

// ChecksumTableExec represents ChecksumTable executor.
type ChecksumTableExec struct {
	exec.BaseExecutor

	tables map[int64]*checksumContext // tableID -> checksumContext
	done   bool
}

// Open implements the Executor Open interface.
func (e *ChecksumTableExec) Open(ctx context.Context) error {
	if err := e.BaseExecutor.Open(ctx); err != nil {
		return err
	}

	concurrency, err := getChecksumTableConcurrency(e.Ctx())
	if err != nil {
		return err
	}

	tasks, err := e.buildTasks(ctx)
	if err != nil {
		return err
	}

	taskCh := make(chan *checksumTask, len(tasks))
	resultCh := make(chan *checksumResult, len(tasks))
	for range concurrency {
		go e.checksumWorker(ctx, taskCh, resultCh)
	}

	for _, task := range tasks {
		taskCh <- task
	}
	close(taskCh)

	for range tasks {
		result := <-resultCh
		if result.err != nil {
			err = result.err
			logutil.Logger(ctx).Warn("checksum failed", zap.Error(err))
			continue
		}
		logutil.Logger(ctx).Info(
			"got one checksum result",
			zap.Int64("tableID", result.tableID),
			zap.Int64("physicalTableID", result.physicalTableID),
			zap.Int64("indexID", result.indexID),
			zap.Uint64("checksum", result.response.Checksum),
			zap.Uint64("totalKvs", result.response.TotalKvs),
			zap.Uint64("totalBytes", result.response.TotalBytes),
		)
		e.handleResult(result)
	}
	if err != nil {
		return err
	}

	return nil
}

// Next implements the Executor Next interface.
func (e *ChecksumTableExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if e.done {
		return nil
	}
	for _, t := range e.tables {
		req.AppendString(0, t.dbInfo.Name.O)
		req.AppendString(1, t.tableInfo.Name.O)
		req.AppendUint64(2, t.response.Checksum)
		req.AppendUint64(3, t.response.TotalKvs)
		req.AppendUint64(4, t.response.TotalBytes)
	}
	e.done = true
	return nil
}

func (e *ChecksumTableExec) buildTasks(ctx context.Context) ([]*checksumTask, error) {
	// Any affinity table needs the PD-derived budget, even when the session
	// already carries an extended @@tikv_client_read_timeout. The lookup runs
	// once per statement. Each table then resolves its own timeout once, so
	// partitions and indexes do not read the global config again.
	var affinityDeadlineMs uint64
	for _, t := range e.tables {
		if t.tableInfo.Affinity != nil {
			affinityDeadlineMs = AffinityChecksumReadTimeoutMs(ctx)
			break
		}
	}
	allTasks := make([][]*checksumTask, 0, len(e.tables))
	taskCnt := 0
	sessVars := e.Ctx().GetSessionVars()
	for _, t := range e.tables {
		readTimeoutMs := checksumTiKVClientReadTimeout(sessVars, t.tableInfo, affinityDeadlineMs)
		tasks, err := t.buildTasks(e.Ctx(), readTimeoutMs)
		if err != nil {
			return nil, err
		}
		allTasks = append(allTasks, tasks)
		taskCnt += len(tasks)
	}
	ret := make([]*checksumTask, 0, taskCnt)
	for _, task := range allTasks {
		ret = append(ret, task...)
	}
	return ret, nil
}

func (e *ChecksumTableExec) handleResult(result *checksumResult) {
	table := e.tables[result.tableID]
	table.handleResponse(result.response)
}

func (e *ChecksumTableExec) checksumWorker(ctx context.Context, taskCh <-chan *checksumTask, resultCh chan<- *checksumResult) {
	for task := range taskCh {
		result := &checksumResult{
			tableID:         task.tableID,
			physicalTableID: task.physicalTableID,
			indexID:         task.indexID,
		}
		result.response, result.err = e.handleChecksumRequest(ctx, task.request)
		resultCh <- result
	}
}

func (e *ChecksumTableExec) handleChecksumRequest(ctx context.Context, req *kv.Request) (resp *tipb.ChecksumResponse, err error) {
	if err = e.Ctx().GetSessionVars().SQLKiller.HandleSignal(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	ctx = distsql.WithSQLKvExecCounterInterceptor(ctx, e.Ctx().GetSessionVars().StmtCtx.KvExecCounter)
	res, err := distsql.Checksum(ctx, e.Ctx().GetClient(), req, e.Ctx().GetSessionVars().KVVars)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err1 := res.Close(); err1 != nil {
			err = err1
		}
		failpoint.Inject("afterHandleChecksumRequest", nil)
	}()

	resp = &tipb.ChecksumResponse{}

	for {
		data, err := res.NextRaw(ctx)
		if err != nil {
			return nil, err
		}
		if data == nil {
			break
		}
		checksum := &tipb.ChecksumResponse{}
		if err = checksum.Unmarshal(data); err != nil {
			return nil, err
		}
		updateChecksumResponse(resp, checksum)
		if err = e.Ctx().GetSessionVars().SQLKiller.HandleSignal(); err != nil {
			return nil, err
		}
	}

	return resp, nil
}

type checksumTask struct {
	tableID         int64
	physicalTableID int64
	indexID         int64
	request         *kv.Request
}

type checksumResult struct {
	err             error
	tableID         int64
	physicalTableID int64
	indexID         int64
	response        *tipb.ChecksumResponse
}

type checksumContext struct {
	dbInfo    *model.DBInfo
	tableInfo *model.TableInfo
	startTs   uint64
	response  *tipb.ChecksumResponse
}

func newChecksumContext(db *model.DBInfo, table *model.TableInfo, startTs uint64) *checksumContext {
	return &checksumContext{
		dbInfo:    db,
		tableInfo: table,
		startTs:   startTs,
		response:  &tipb.ChecksumResponse{},
	}
}

func (c *checksumContext) buildTasks(ctx sessionctx.Context, readTimeoutMs uint64) ([]*checksumTask, error) {
	var partDefs []model.PartitionDefinition
	if part := c.tableInfo.Partition; part != nil {
		partDefs = part.Definitions
	}

	reqs := make([]*checksumTask, 0, (len(c.tableInfo.Indices)+1)*(len(partDefs)+1))
	if err := c.appendRequest4PhysicalTable(ctx, c.tableInfo.ID, c.tableInfo.ID, &reqs, readTimeoutMs); err != nil {
		return nil, err
	}

	for _, partDef := range partDefs {
		if err := c.appendRequest4PhysicalTable(ctx, c.tableInfo.ID, partDef.ID, &reqs, readTimeoutMs); err != nil {
			return nil, err
		}
	}

	return reqs, nil
}

func (c *checksumContext) appendRequest4PhysicalTable(
	ctx sessionctx.Context,
	tableID int64,
	physicalTableID int64,
	reqs *[]*checksumTask,
	readTimeoutMs uint64,
) error {
	req, err := c.buildTableRequest(ctx, physicalTableID, readTimeoutMs)
	if err != nil {
		return err
	}

	*reqs = append(*reqs, &checksumTask{
		tableID:         tableID,
		physicalTableID: physicalTableID,
		indexID:         -1,
		request:         req,
	})
	for _, indexInfo := range c.tableInfo.Indices {
		if indexInfo.State != model.StatePublic {
			continue
		}
		req, err = c.buildIndexRequest(ctx, physicalTableID, indexInfo, readTimeoutMs)
		if err != nil {
			return err
		}
		*reqs = append(*reqs, &checksumTask{
			tableID:         tableID,
			physicalTableID: physicalTableID,
			indexID:         indexInfo.ID,
			request:         req,
		})
	}

	return nil
}

func (c *checksumContext) buildTableRequest(ctx sessionctx.Context, physicalTableID int64, readTimeoutMs uint64) (*kv.Request, error) {
	checksum := &tipb.ChecksumRequest{
		ScanOn:    tipb.ChecksumScanOn_Table,
		Algorithm: tipb.ChecksumAlgorithm_Crc64_Xor,
	}

	var ranges []*ranger.Range
	if c.tableInfo.IsCommonHandle {
		ranges = ranger.FullNotNullRange()
	} else {
		ranges = ranger.FullIntRange(false)
	}

	var builder distsql.RequestBuilder
	builder.Request.TiKVClientReadTimeout = readTimeoutMs
	builder.SetResourceGroupTagger(ctx.GetSessionVars().StmtCtx.GetResourceGroupTagger())
	return builder.SetHandleRanges(ctx.GetDistSQLCtx(), physicalTableID, c.tableInfo.IsCommonHandle, ranges).
		SetChecksumRequest(checksum).
		SetStartTS(c.startTs).
		SetConcurrency(ctx.GetSessionVars().DistSQLScanConcurrency()).
		SetResourceGroupName(ctx.GetSessionVars().StmtCtx.ResourceGroupName).
		SetExplicitRequestSourceType(ctx.GetSessionVars().ExplicitRequestSourceType).
		Build()
}

func (c *checksumContext) buildIndexRequest(ctx sessionctx.Context, physicalTableID int64, indexInfo *model.IndexInfo, readTimeoutMs uint64) (*kv.Request, error) {
	checksum := &tipb.ChecksumRequest{
		ScanOn:    tipb.ChecksumScanOn_Index,
		Algorithm: tipb.ChecksumAlgorithm_Crc64_Xor,
	}

	ranges := ranger.FullRange()

	var builder distsql.RequestBuilder
	builder.Request.TiKVClientReadTimeout = readTimeoutMs
	builder.SetResourceGroupTagger(ctx.GetSessionVars().StmtCtx.GetResourceGroupTagger())
	return builder.SetIndexRanges(ctx.GetDistSQLCtx(), physicalTableID, indexInfo.ID, ranges).
		SetChecksumRequest(checksum).
		SetStartTS(c.startTs).
		SetConcurrency(ctx.GetSessionVars().DistSQLScanConcurrency()).
		SetResourceGroupName(ctx.GetSessionVars().StmtCtx.ResourceGroupName).
		SetExplicitRequestSourceType(ctx.GetSessionVars().ExplicitRequestSourceType).
		Build()
}

func (c *checksumContext) handleResponse(update *tipb.ChecksumResponse) {
	updateChecksumResponse(c.response, update)
}

func getChecksumTableConcurrency(ctx sessionctx.Context) (int, error) {
	sessionVars := ctx.GetSessionVars()
	concurrency, err := sessionVars.GetSessionOrGlobalSystemVar(context.Background(), vardef.TiDBChecksumTableConcurrency)
	if err != nil {
		return 0, err
	}
	c, err := strconv.ParseInt(concurrency, 10, 64)
	return int(c), err
}

func updateChecksumResponse(resp, update *tipb.ChecksumResponse) {
	resp.Checksum ^= update.Checksum
	resp.TotalKvs += update.TotalKvs
	resp.TotalBytes += update.TotalBytes
}

// explicitChecksumReadTimeout returns @@tikv_client_read_timeout only when it
// extends the per-request budget beyond the global copr-req-timeout. Short OLTP
// hedging timeouts (<= copr-req-timeout, often configured at GLOBAL scope and
// inherited by new client sessions) are ignored. Checksum cannot page, and copr
// drops those short values back to copr-req-timeout on rebuild.
func explicitChecksumReadTimeout(sessVars *variable.SessionVars) uint64 {
	t := sessVars.GetTiKVClientReadTimeout()
	if t == 0 {
		return 0
	}
	d := config.GetGlobalConfig().TiKVClient.CoprReqTimeout
	if d <= 0 || t > uint64(math.MaxInt64/time.Millisecond) || time.Duration(t)*time.Millisecond > d {
		return t
	}
	return 0
}

// checksumTiKVClientReadTimeout returns the value for
// kv.Request.TiKVClientReadTimeout (ms) of a checksum request.
//
// Plain tables use explicitChecksumReadTimeout only. That is the session value
// when it is greater than copr-req-timeout, and 0 when the value is unset or is
// a short hedge (<= copr-req-timeout).
//
// Affinity tables take the larger of that explicit extension and the PD-derived
// budget. The choice only relaxes the deadline; a shorter explicit value never
// tightens the derived budget.
//
// IMPORT INTO ... FROM SELECT copies the caller's already-widened session
// timeout onto its internal checksum session, so this selection sees the same
// explicit value there.
func checksumTiKVClientReadTimeout(sessVars *variable.SessionVars, tableInfo *model.TableInfo, affinityDeadlineMs uint64) uint64 {
	explicit := explicitChecksumReadTimeout(sessVars)
	if tableInfo.Affinity == nil {
		return explicit
	}
	return max(explicit, affinityDeadlineMs)
}

const (
	// defaultMaxAffinityMergeRegionSizeMiB mirrors PD's
	// schedule.max-affinity-merge-region-size default. It is the fallback when
	// the live PD configuration cannot be fetched.
	defaultMaxAffinityMergeRegionSizeMiB = 256
	// maxAffinityMergeRegionSizeMiBUpperBound caps absurd PD values so the
	// derived-deadline arithmetic and time.Duration conversion cannot overflow.
	maxAffinityMergeRegionSizeMiBUpperBound = 1 << 32
	// affinityRegionAutoSplitFactor is how many times
	// schedule.max-affinity-merge-region-size an affinity region may grow
	// before TiKV is allowed to split it. PD's split gate is
	// (config MiB + affinityRegionSizeBufferMB) * factor
	// (pkg/schedule/affinity/split.go), and passing the gate only makes the
	// split allowed, so a region can reach just below that bound.
	affinityRegionAutoSplitFactor = 4
	// affinityRegionSizeBufferMB mirrors PD's split-gate buffer (MiB).
	affinityRegionSizeBufferMB = 10
	// affinityChecksumScanRateMiBPerSec is a conservative lower bound on the
	// effective scan rate of one checksum coprocessor request, leaving
	// several-fold headroom for slow disks and cluster load.
	affinityChecksumScanRateMiBPerSec = 4
)

// maxAffinityMergeRegionSizeFromAny parses PD's
// schedule.max-affinity-merge-region-size (MiB), clamping values above
// maxAffinityMergeRegionSizeMiBUpperBound. Live PD HTTP responses decode JSON
// numbers as float64; in-memory mock schedule configs in tests may store Go
// integer types.
func maxAffinityMergeRegionSizeFromAny(raw any) (uint64, bool) {
	switch v := raw.(type) {
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v == math.Trunc(v) {
			if v >= maxAffinityMergeRegionSizeMiBUpperBound {
				return maxAffinityMergeRegionSizeMiBUpperBound, true
			}
			return uint64(v), true
		}
	case int:
		if v >= 0 {
			return min(uint64(v), maxAffinityMergeRegionSizeMiBUpperBound), true
		}
	case int64:
		if v >= 0 {
			return min(uint64(v), maxAffinityMergeRegionSizeMiBUpperBound), true
		}
	case uint64:
		return min(v, maxAffinityMergeRegionSizeMiBUpperBound), true
	}
	return 0, false
}

// AffinityChecksumReadTimeoutMs derives a per-request coprocessor read
// deadline (ms) for checksum requests on affinity tables, as a budget
// estimate. When no usable bucket is available, or a retry falls back to
// skipBuckets, one non-pageable RPC may have to scan an entire affinity region.
// The budget covers the largest region affinity keeps — the PD split gate
// is (max-affinity-merge-region-size + 10) * 4 MiB — at a conservative scan
// rate, or the request is cancelled and rebuilt forever. It never goes
// below the global copr-req-timeout. ADMIN CHECKSUM compares it with an
// explicit session timeout and keeps the larger one, so the lookup still
// runs when that session timeout is already set. NextGen IMPORT INTO applies
// this derived value directly.
func AffinityChecksumReadTimeoutMs(ctx context.Context) uint64 {
	failpoint.InjectCall("affinityChecksumReadTimeoutMs")
	fetchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	cfg, err := infosync.GetPDScheduleConfig(fetchCtx)
	cancel()
	return affinityChecksumReadTimeoutMsFromPDSchedule(ctx, cfg, err)
}

func affinityChecksumReadTimeoutMsFromPDSchedule(ctx context.Context, cfg map[string]any, err error) uint64 {
	var (
		rawVal  any
		sizeMiB uint64
		ok      bool
	)
	if err == nil {
		rawVal = cfg["max-affinity-merge-region-size"]
		sizeMiB, ok = maxAffinityMergeRegionSizeFromAny(rawVal)
	}
	switch {
	case !ok:
		fields := []zap.Field{
			zap.Uint64("maxAffinityMergeRegionSizeMiB", defaultMaxAffinityMergeRegionSizeMiB),
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
		} else {
			fields = append(fields, zap.Any("rawValue", rawVal))
		}
		logutil.Logger(ctx).Warn(
			"cannot read PD schedule.max-affinity-merge-region-size, use the default for the checksum read deadline",
			fields...)
		sizeMiB = defaultMaxAffinityMergeRegionSizeMiB
	case sizeMiB == 0:
		// PD disables affinity merge and split suppression at 0, but existing
		// enlarged affinity regions can remain on disk until split; keep the
		// 256 MiB fallback defensively.
		logutil.Logger(ctx).Info(
			"PD schedule.max-affinity-merge-region-size is 0, use the default for the checksum read deadline",
			zap.Uint64("maxAffinityMergeRegionSizeMiB", defaultMaxAffinityMergeRegionSizeMiB))
		sizeMiB = defaultMaxAffinityMergeRegionSizeMiB
	}
	// MiB at 4 MiB/s: one MiB costs 1/4s, so seconds == sizeMiB * factor / rate.
	seconds := (sizeMiB + affinityRegionSizeBufferMB) * affinityRegionAutoSplitFactor / affinityChecksumScanRateMiBPerSec
	ms := seconds * 1000
	if d := config.GetGlobalConfig().TiKVClient.CoprReqTimeout; d > 0 {
		ms = max(ms, uint64(d/time.Millisecond))
	}
	return ms
}

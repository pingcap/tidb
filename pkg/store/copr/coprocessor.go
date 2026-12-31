// Copyright 2016 PingCAP, Inc.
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

package copr

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	tidbmetrics "github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	copr_metrics "github.com/pingcap/tidb/pkg/store/copr/metrics"
	"github.com/pingcap/tidb/pkg/store/driver/backoff"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/store/driver/options"
	util2 "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/coldpath"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/paging"
	"github.com/pingcap/tidb/pkg/util/redact"
	"github.com/pingcap/tidb/pkg/util/traceevent"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/pingcap/tidb/pkg/util/trxevents"
	"github.com/pingcap/tipb/go-tipb"
	clientgoconfig "github.com/tikv/client-go/v2/config"
	clientretry "github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/util"
	atomic2 "go.uber.org/atomic"
	"go.uber.org/zap"
)

// Maximum total sleep time(in ms) for kv/cop commands.
const (
	copBuildTaskMaxBackoff = 5000
	CopNextMaxBackoff      = 20000
	CopSmallTaskRow        = 32 // 32 is the initial batch size of TiKV
	smallTaskSigma         = 0.5
	smallConcPerCore       = 20
)

var liteWorkerFallbackHook atomic.Pointer[func()]

// CopClient is coprocessor client.
type CopClient struct {
	kv.RequestTypeSupportedChecker
	store           *Store
	replicaReadSeed uint32
	// The default getter knows only the servers of this process's keyspace, so a client for a store of
	// another keyspace must replace it.
	getTiDBServers tidbServersGetter
}

// tidbServersGetter returns the servers that get the requests of store type TiDB.
type tidbServersGetter func(context.Context) (map[string]*serverinfo.ServerInfo, error)

// SetTiDBServersGetter sets how the client finds the servers for requests of store type TiDB.
// Call it before the first request, because it is not safe for concurrent use.
func (c *CopClient) SetTiDBServersGetter(getter func(context.Context) (map[string]*serverinfo.ServerInfo, error)) {
	c.getTiDBServers = getter
}

// Send builds the request and gets the coprocessor iterator response.
// the returned kv.Response might hold at most concurrency * resp-channel-size
// number of coprocessor responses depending on the request type, this might be
// a large memory.
// see BuildCopIterator and buildCopTasks for resp-channel-size.
func (c *CopClient) Send(ctx context.Context, req *kv.Request, variables any, option *kv.ClientSendOption) kv.Response {
	vars, ok := variables.(*tikv.Variables)
	if !ok {
		return copErrorResponse{errors.Errorf("unsupported variables:%+v", variables)}
	}
	if req.StoreType == kv.TiFlash && req.BatchCop {
		logutil.BgLogger().Debug("send batch requests")
		return c.sendBatch(ctx, req, vars, option)
	}
	ctx = context.WithValue(ctx, tikv.TxnStartKey(), req.StartTs)
	ctx = context.WithValue(ctx, util.RequestSourceKey, req.RequestSource)
	ctx = interceptor.WithRPCInterceptor(ctx, interceptor.GetRPCInterceptorFromCtx(ctx))
	it, errRes := c.BuildCopIterator(ctx, req, vars, option)
	if errRes != nil {
		return errRes
	}
	ctx = context.WithValue(ctx, tikv.RPCCancellerCtxKey{}, it.rpcCancel)
	if ctx.Value(util.RUDetailsCtxKey) == nil {
		ctx = context.WithValue(ctx, util.RUDetailsCtxKey, util.NewRUDetails())
	}
	it.open(ctx, option.TryCopLiteWorker)
	return it
}

// BuildCopIterator builds the iterator without calling `open`.
func (c *CopClient) BuildCopIterator(ctx context.Context, req *kv.Request, vars *tikv.Variables, option *kv.ClientSendOption) (*copIterator, kv.Response) {
	eventCb := option.EventCb
	failpoint.Inject("DisablePaging", func(_ failpoint.Value) {
		req.Paging.Enable = false
		req.Paging.PagingSizeBytes = 0
	})
	if req.StoreType == kv.TiDB {
		// coprocessor on TiDB doesn't support paging
		req.Paging.Enable = false
	}
	if req.Tp != kv.ReqTypeDAG {
		// coprocessor request but type is not DAG
		req.Paging.Enable = false
	}
	// Byte-budget paging only applies to TiKV DAG requests. Zero it out for any
	// other case so that req.Paging.PagingSizeBytes stays the single source of
	// truth downstream, mirroring how req.Paging.Enable is handled above.
	if req.StoreType != kv.TiKV || req.Tp != kv.ReqTypeDAG {
		req.Paging.PagingSizeBytes = 0
	}
	failpoint.Inject("checkKeyRangeSortedForPaging", func(_ failpoint.Value) {
		if req.Paging.Enable || req.Paging.PagingSizeBytes > 0 {
			if !req.KeyRanges.IsFullySorted() {
				logutil.BgLogger().Fatal("distsql request key range not sorted!")
			}
		}
	})
	if !checkStoreBatchCopr(req) {
		req.StoreBatchSize = 0
	}

	boCtx := ctx
	if req.MaxExecutionTime > 0 {
		// If the request has a MaxExecutionTime, we need to set the deadline of the context.
		var cancel context.CancelFunc
		boCtx, cancel = context.WithTimeoutCause(boCtx, time.Duration(req.MaxExecutionTime)*time.Millisecond, exeerrors.ErrMaxExecTimeExceeded)
		defer func() {
			cancel()
		}()
	}
	bo := backoff.NewBackofferWithVars(boCtx, copBuildTaskMaxBackoff, vars)
	var (
		tasks []*copTask
		err   error
	)
	tryRowHint := optRowHint(req)
	elapsed := time.Duration(0)
	buildOpt := &buildCopTaskOpt{
		req:      req,
		cache:    c.store.GetRegionCache(),
		eventCb:  eventCb,
		respChan: req.KeepOrder,
		elapsed:  &elapsed,

		getTiDBServers: c.getTiDBServers,
	}
	buildTaskFunc := func(ranges []kv.KeyRange, hints []int) error {
		keyRanges := NewKeyRanges(ranges)
		if tryRowHint {
			buildOpt.rowHints = hints
		}
		tasksFromRanges, err := buildCopTasks(bo, keyRanges, buildOpt)
		if err != nil {
			return err
		}
		if len(tasks) == 0 {
			tasks = tasksFromRanges
			return nil
		}
		tasks = append(tasks, tasksFromRanges...)
		return nil
	}
	// Here we build the task by partition, not directly by region.
	// This is because it's possible that TiDB merge multiple small partition into one region which break some assumption.
	// Keep it split by partition would be more safe.
	err = req.KeyRanges.ForEachPartitionWithErr(buildTaskFunc)
	// Keep ordinary retry builds flat. An RPC-backed batch error may already
	// contain successful child results, and regrouping the whole batch would
	// execute those ranges twice. canRebuildWholeStoreBatch is the only path
	// allowed to restore batching because it proves that no request reached a store.
	req.StoreBatchSize = 0
	reqType := "null"
	if req.ClosestReplicaReadAdjuster != nil {
		reqType = "miss"
		if req.ClosestReplicaReadAdjuster(req, len(tasks)) {
			reqType = "hit"
		}
	}
	tidbmetrics.DistSQLCoprClosestReadCounter.WithLabelValues(reqType).Inc()
	if err != nil {
		return nil, copErrorResponse{err}
	}
	it := &copIterator{
		store:            c.store,
		req:              req,
		concurrency:      req.Concurrency,
		finishCh:         make(chan struct{}),
		vars:             vars,
		memTracker:       req.MemTracker,
		replicaReadSeed:  c.replicaReadSeed,
		rpcCancel:        tikv.NewRPCanceller(),
		buildTaskElapsed: *buildOpt.elapsed,
		runawayChecker:   req.RunawayChecker,
		ema:              newRUEMA(),
		maxKeysRead:      req.MaxKeysRead,
		keysRead:         pickKeysReadCounter(req),
	}
	// Pipelined-dml can flush locks when it is still reading.
	// The coprocessor of the txn should not be blocked by itself.
	// It should be the only case where a coprocessor can read locks of the same ts.
	//
	// But when start_ts is not obtained from PD,
	// the start_ts could conflict with another pipelined-txn's start_ts.
	// in which case the locks of same ts cannot be ignored.
	// We rely on the assumption: start_ts is not from PD => this is a stale read.
	if !req.IsStaleness {
		it.resolvedLocks.Put(req.StartTs)
	}
	it.tasks = tasks
	if it.concurrency > len(tasks) {
		it.concurrency = len(tasks)
	}
	if tryRowHint {
		var smallTasks int
		smallTasks, it.smallTaskConcurrency = smallTaskConcurrency(tasks, c.store.numcpu)
		if len(tasks)-smallTasks < it.concurrency {
			it.concurrency = len(tasks) - smallTasks
		}
	}
	if it.concurrency < 1 {
		// Make sure that there is at least one worker.
		it.concurrency = 1
	}

	// issue56916 is about the cooldown of the runaway checker may block the SQL execution.
	failpoint.Inject("issue56916", func(_ failpoint.Value) {
		it.concurrency = 1
		it.smallTaskConcurrency = 0
	})

	// if the request is triggered cool down by the runaway checker, we need to adjust the concurrency, let the sql run slowly.
	if req.RunawayChecker != nil && req.RunawayChecker.CheckAction() == rmpb.RunawayAction_CoolDown {
		it.concurrency = 1
		it.smallTaskConcurrency = 0
	}

	if it.req.KeepOrder {
		if it.smallTaskConcurrency > 20 {
			it.smallTaskConcurrency = 20
		}
		sendRateCap := 2 * (it.concurrency + it.smallTaskConcurrency)
		// Internal TTL scans paginate in key order with a small LIMIT; disable the 2x
		// prefetch so satisfied pages do not leave unconsumed next-region tasks on TiKV.
		if it.req.RequestSource.RequestSourceInternal && it.req.RequestSource.RequestSourceType == kv.InternalTxnTTL {
			sendRateCap = it.concurrency + it.smallTaskConcurrency
		}
		it.sendRate = util.NewRateLimit(sendRateCap)
		it.respChan = nil
	} else {
		it.respChan = make(chan *copResponse)
		it.sendRate = util.NewRateLimit(it.concurrency + it.smallTaskConcurrency)
	}
	if option.EnableCollectExecutionInfo {
		it.stats = &copIteratorRuntimeStats{}
	}
	it.actionOnExceed = newRateLimitAction(uint(it.sendRate.GetCapacity()))
	if option.SessionMemTracker != nil && option.EnabledRateLimitAction {
		option.SessionMemTracker.FallbackOldAndSetNewAction(it.actionOnExceed)
	}
	it.actionOnExceed.setEnabled(option.EnabledRateLimitAction)
	return it, nil
}

// copTask contains a related Region and KeyRange for a kv.Request.
type copTask struct {
	taskID     uint64
	region     tikv.RegionVerID
	bucketsVer uint64
	ranges     *KeyRanges
	// buildLocStartKey/buildLocEndKey are the location boundaries used when building
	// this task. They are only set in skip-buckets rebuild path for diagnostics.
	buildLocStartKey []byte
	buildLocEndKey   []byte

	respChan  chan *copResponse
	storeAddr string
	cmdType   tikvrpc.CmdType
	storeType kv.StoreType

	eventCb       trxevents.EventCallback
	paging        bool
	pagingSize    uint64
	pagingTaskIdx uint32

	partitionIndex int64 // used by balanceBatchCopTask in PartitionTableScan
	requestSource  util.RequestSource
	RowCountHint   int // used for extra concurrency of small tasks, -1 for unknown row count
	batchTaskList  map[uint64]*batchedCopTask

	// when this task is batched and the leader's wait duration exceeds the load-based threshold,
	// we set this field to the target replica store ID and redirect the request to the replica.
	redirect2Replica *uint64
	busyThreshold    time.Duration
	meetLockFallback bool

	// timeout value for one kv readonly request
	tikvClientReadTimeout uint64
	// firstReadType is used to indicate the type of first read when retrying.
	firstReadType string
	// skipBuckets indicates this task was built without bucket-level splitting.
	// If "Request range exceeds bound" still occurs on such a task, we apply
	// bounded self-healing retries; after budget is exhausted, fail fast.
	skipBuckets bool
	// exceedsBoundRetry tracks how many "Request range exceeds bound" retries have
	// been attempted for this task.
	exceedsBoundRetry int
}

type batchedCopTask struct {
	task                  *copTask
	region                coprocessor.RegionInfo
	storeID               uint64
	peer                  *metapb.Peer
	loadBasedReplicaRetry bool
}

func (r *copTask) String() string {
	return fmt.Sprintf("region(%d %d %d) ranges(%d) store(%s)",
		r.region.GetID(), r.region.GetConfVer(), r.region.GetVer(), r.ranges.Len(), r.storeAddr)
}

func (r *copTask) ToPBBatchTasks() []*coprocessor.StoreBatchTask {
	if len(r.batchTaskList) == 0 {
		return nil
	}
	pbTasks := make([]*coprocessor.StoreBatchTask, 0, len(r.batchTaskList))
	for _, task := range r.batchTaskList {
		storeBatchTask := &coprocessor.StoreBatchTask{
			RegionId:       task.region.GetRegionId(),
			RegionEpoch:    task.region.GetRegionEpoch(),
			Peer:           task.peer,
			Ranges:         task.region.GetRanges(),
			TaskId:         task.task.taskID,
			BucketsVersion: task.task.bucketsVer,
		}
		pbTasks = append(pbTasks, storeBatchTask)
	}
	return pbTasks
}

// rangesPerTask limits the length of the ranges slice sent in one copTask.
const (
	rangesPerTask          = 25000
	maxExceedsBoundRetries = 3
)

type buildCopTaskOpt struct {
	req      *kv.Request
	cache    *RegionCache
	eventCb  trxevents.EventCallback
	respChan bool
	rowHints []int
	elapsed  *time.Duration
	// ignoreTiKVClientReadTimeout is used to ignore tikv_client_read_timeout configuration, use default timeout instead.
	ignoreTiKVClientReadTimeout bool
	// skipBuckets skips bucket-level splitting, only splitting by region.
	// Used when retrying after bucket-related errors.
	skipBuckets bool
	// exceedsBoundRetry propagates bounded retry attempts to generated tasks.
	exceedsBoundRetry int
	// getTiDBServers is necessary only for a request of store type TiDB.
	getTiDBServers tidbServersGetter
}

const (
	rangeIssueDuplicate    = "duplicate"
	rangeIssueOverlap      = "overlap"
	rangeIssueContain      = "contain"
	rangeIssueOutOfOrder   = "outOfOrder"
	rangeIssueInvalidBound = "invalidBounds"
	rangeIssueInfiniteTail = "infiniteTail"
)

type rangeIssueStats struct {
	Duplicate    int `json:"duplicate,omitempty"`
	Overlap      int `json:"overlap,omitempty"`
	Contain      int `json:"contain,omitempty"`
	OutOfOrder   int `json:"outOfOrder,omitempty"`
	InvalidBound int `json:"invalidBounds,omitempty"`
	InfiniteTail int `json:"infiniteTail,omitempty"`
}

func (s *rangeIssueStats) add(category string) {
	switch category {
	case rangeIssueDuplicate:
		s.Duplicate++
	case rangeIssueOverlap:
		s.Overlap++
	case rangeIssueContain:
		s.Contain++
	case rangeIssueOutOfOrder:
		s.OutOfOrder++
	case rangeIssueInvalidBound:
		s.InvalidBound++
	case rangeIssueInfiniteTail:
		s.InfiniteTail++
	}
}

func (s rangeIssueStats) empty() bool {
	return s == (rangeIssueStats{})
}

func compareRangeEnd(a, b []byte) int {
	if len(a) == 0 {
		if len(b) == 0 {
			return 0
		}
		return 1
	}
	if len(b) == 0 {
		return -1
	}
	return bytes.Compare(a, b)
}

func rangeContains(a, b kv.KeyRange) bool {
	if bytes.Compare(a.StartKey, b.StartKey) > 0 {
		return false
	}
	return compareRangeEnd(a.EndKey, b.EndKey) >= 0
}

func rangesOverlap(a, b kv.KeyRange) bool {
	if len(a.EndKey) > 0 && bytes.Compare(a.EndKey, b.StartKey) <= 0 {
		return false
	}
	if len(b.EndKey) > 0 && bytes.Compare(b.EndKey, a.StartKey) <= 0 {
		return false
	}
	return true
}

func classifyRangePair(prev, curr kv.KeyRange) string {
	switch {
	case bytes.Equal(prev.StartKey, curr.StartKey) && bytes.Equal(prev.EndKey, curr.EndKey):
		return rangeIssueDuplicate
	case rangeContains(prev, curr):
		return rangeIssueContain
	case rangeContains(curr, prev):
		return rangeIssueContain
	case rangesOverlap(prev, curr):
		return rangeIssueOverlap
	default:
		return rangeIssueOutOfOrder
	}
}

func ensureMonotonicKeyRanges(ctx context.Context, ranges *KeyRanges) bool {
	if ranges == nil || ranges.Len() == 0 {
		return false
	}
	total := ranges.Len()
	prev := ranges.At(0)
	var stats rangeIssueStats
	validateRange := func(idx int, r kv.KeyRange) bool {
		if len(r.EndKey) > 0 && bytes.Compare(r.StartKey, r.EndKey) > 0 {
			logutil.Logger(ctx).Error("invalid key range start > end",
				zap.String("start", redact.Key(r.StartKey)),
				zap.String("end", redact.Key(r.EndKey)))
			stats.add(rangeIssueInvalidBound)
			return false
		}
		return true
	}
	valid := validateRange(0, prev)
	sorted := true
	for i := 1; i < total; i++ {
		curr := ranges.At(i)
		valid = validateRange(i, curr) && valid
		switch {
		case len(prev.EndKey) == 0:
			sorted = false
			stats.add(rangeIssueInfiniteTail)
		case bytes.Compare(prev.EndKey, curr.StartKey) > 0:
			sorted = false
			stats.add(classifyRangePair(prev, curr))
		}
		prev = curr
	}
	if sorted && valid {
		return false
	}
	flat := ranges.ToRanges()
	fields := []zap.Field{
		zap.Int("rangeCount", ranges.Len()),
		formatRanges(NewKeyRanges(flat)),
		zap.Stack("stack"),
	}
	if !stats.empty() {
		fields = append(fields, zap.Any("rangeIssues", stats))
	}
	logutil.Logger(ctx).Error("key ranges not monotonic, reorder before BatchLocateKeyRanges", fields...)
	sortedRanges := append([]kv.KeyRange(nil), flat...)
	slices.SortFunc(sortedRanges, func(a, b kv.KeyRange) int {
		if cmp := bytes.Compare(a.StartKey, b.StartKey); cmp != 0 {
			return cmp
		}
		return bytes.Compare(a.EndKey, b.EndKey)
	})
	ranges.Reset(sortedRanges)
	return true
}

func buildCopTasks(bo *Backoffer, ranges *KeyRanges, opt *buildCopTaskOpt) ([]*copTask, error) {
	req, cache, eventCb, hints := opt.req, opt.cache, opt.eventCb, opt.rowHints
	start := time.Now()
	ctx := bo.GetCtx()
	defer tracing.StartRegion(ctx, "copr.buildCopTasks").End()
	if traceevent.IsEnabled(traceevent.KvRequest) {
		coldpath.Run(func() {
			traceevent.TraceEvent(ctx, traceevent.KvRequest, "copr.build_ranges",
				zap.Uint64("connID", req.ConnID),
				zap.String("connAlias", req.ConnAlias),
				zap.Int("rangeCount", ranges.Len()),
				formatRanges(ranges))
		})
	}
	reordered := ensureMonotonicKeyRanges(ctx, ranges)
	cmdType := tikvrpc.CmdCop
	if req.StoreType == kv.TiDB {
		return buildTiDBMemCopTasks(ctx, ranges, req, opt.getTiDBServers)
	}
	rangesLen := ranges.Len()
	// something went wrong, disable hints to avoid out of range index.
	if len(hints) != rangesLen {
		hints = nil
	} else if reordered {
		hints = nil
	}

	rangesPerTaskLimit := rangesPerTask
	failpoint.Inject("setRangesPerTask", func(val failpoint.Value) {
		if v, ok := val.(int); ok {
			rangesPerTaskLimit = v
		}
	})

	// TODO(youjiali1995): is there any request type that needn't be split by buckets?
	var locs []*LocationKeyRanges
	var err error
	if opt.skipBuckets {
		// Skip bucket splitting - only split by region.
		// Used when retrying after "Request range exceeds bound" error,
		// which may be caused by stale bucket metadata.
		locs, err = cache.SplitKeyRangesByLocations(bo, ranges, UnspecifiedLimit, false, false)
	} else {
		locs, err = cache.SplitKeyRangesByBuckets(bo, ranges)
	}
	if err != nil {
		// Region lookup may format cancellation errors as text, losing the error chain.
		// Check the context cause to recover the statement timeout.
		if context.Cause(ctx) == exeerrors.ErrMaxExecTimeExceeded {
			return nil, exeerrors.ErrMaxExecTimeExceeded.GenWithStackByArgs()
		}
		return nil, errors.Trace(err)
	}
	if opt.skipBuckets {
		validateSkipBucketsLocations(bo, cache, ranges, locs)
	}
	// Channel buffer is 2 for handling region split.
	// In a common case, two region split tasks will not be blocked.
	chanSize := 2
	// in paging request, a request will be returned in multi batches,
	// enlarge the channel size to avoid the request blocked by buffer full.
	if req.Paging.Enable || req.Paging.PagingSizeBytes > 0 {
		chanSize = 18
	}

	var builder taskBuilder
	if canUseStoreBatchBuilder(req, hints) {
		builder = newBatchTaskBuilder(bo, req, cache, req.ReplicaRead)
	} else {
		builder = newLegacyTaskBuilder(len(locs))
	}
	origRangeIdx := 0
	for _, loc := range locs {
		// TiKV will return gRPC error if the message is too large. So we need to limit the length of the ranges slice
		// to make sure the message can be sent successfully.
		rLen := loc.Ranges.Len()
		// If this is a paging request, we set the paging size to minPagingSize,
		// the size will grow every round.
		pagingSize := uint64(0)
		if req.Paging.Enable {
			pagingSize = req.Paging.MinPagingSize
		}
		for i := 0; i < rLen; {
			nextI := min(i+rangesPerTaskLimit, rLen)
			hint := -1
			// calculate the row count hint
			if hints != nil {
				startKey, endKey := loc.Ranges.RefAt(i).StartKey, loc.Ranges.RefAt(nextI-1).EndKey
				// move to the previous range if startKey of current range is lower than endKey of previous location.
				// In the following example, task1 will move origRangeIdx to region(i, z).
				// When counting the row hint for task2, we need to move origRangeIdx back to region(a, h).
				// |<-      region(a, h)    ->| |<-   region(i, z)   ->|
				// |<- task1 ->| |<- task2 ->| ...
				if origRangeIdx > 0 && ranges.RefAt(origRangeIdx-1).EndKey.Cmp(startKey) > 0 {
					origRangeIdx--
				}
				hint = 0
				for nextOrigRangeIdx := origRangeIdx; nextOrigRangeIdx < ranges.Len(); nextOrigRangeIdx++ {
					rangeStart := ranges.RefAt(nextOrigRangeIdx).StartKey
					if rangeStart.Cmp(endKey) > 0 {
						origRangeIdx = nextOrigRangeIdx
						break
					}
					hint += hints[nextOrigRangeIdx]
				}
			}
			task := &copTask{
				region:            loc.Location.Region,
				bucketsVer:        loc.getBucketVersion(),
				ranges:            loc.Ranges.Slice(i, nextI),
				cmdType:           cmdType,
				storeType:         req.StoreType,
				eventCb:           eventCb,
				paging:            req.Paging.Enable,
				pagingSize:        pagingSize,
				requestSource:     req.RequestSource,
				RowCountHint:      hint,
				busyThreshold:     req.StoreBusyThreshold,
				skipBuckets:       opt.skipBuckets,
				exceedsBoundRetry: opt.exceedsBoundRetry,
			}
			if opt.skipBuckets {
				task.buildLocStartKey = append([]byte(nil), loc.Location.StartKey...)
				task.buildLocEndKey = append([]byte(nil), loc.Location.EndKey...)
			}
			if !opt.ignoreTiKVClientReadTimeout {
				task.tikvClientReadTimeout = req.TiKVClientReadTimeout
			}
			// only keep-order need chan inside task.
			// tasks by region error will reuse the channel of parent task.
			if req.KeepOrder && opt.respChan {
				task.respChan = make(chan *copResponse, chanSize)
			}
			if err = builder.handle(task); err != nil {
				return nil, err
			}
			i = nextI
			if req.Paging.Enable {
				if req.LimitSize != 0 && req.LimitSize < pagingSize {
					// disable paging for small limit.
					task.paging = false
					task.pagingSize = 0
				} else {
					pagingSize = paging.GrowPagingSize(pagingSize, req.Paging.MaxPagingSize)
				}
			}
		}
	}

	if req.Desc {
		builder.reverse()
	}
	tasks := builder.build()
	elapsed := time.Since(start)
	if elapsed > time.Millisecond*500 {
		coldpath.Run(func() {
			logutil.BgLogger().Warn("buildCopTasks takes too much time",
				zap.Duration("elapsed", elapsed),
				zap.Int("range len", rangesLen),
				zap.Int("task len", len(tasks)))
		})
	}
	if opt.elapsed != nil {
		*opt.elapsed = *opt.elapsed + elapsed
	}
	metrics.TxnRegionsNumHistogramWithCoprocessor.Observe(float64(builder.regionNum()))
	return tasks, nil
}

// validateSkipBucketsLocations keeps skip-buckets coverage and out-of-bound
// diagnostic buffers out of buildCopTasks's hot stack frame.
//
//go:noinline
func validateSkipBucketsLocations(bo *Backoffer, cache *RegionCache, ranges *KeyRanges, locs []*LocationKeyRanges) {
	ctx := bo.GetCtx()
	kvRanges := make([]tikv.KeyRange, 0, ranges.Len())
	for i := range ranges.Len() {
		kvRanges = append(kvRanges, tikv.KeyRange{
			StartKey: ranges.At(i).StartKey,
			EndKey:   ranges.At(i).EndKey,
		})
	}
	tikvLocs := make([]*tikv.KeyLocation, 0, len(locs))
	for _, l := range locs {
		if l == nil {
			continue
		}
		tikvLocs = append(tikvLocs, l.Location)
	}
	coverageValid := validateLocationCoverage(ctx, kvRanges, tikvLocs)
	if !coverageValid {
		logutil.Logger(ctx).Error("skip-buckets SplitKeyRangesByLocations produced invalid location coverage",
			zap.Int("locationCount", len(locs)),
			zap.Int("rangeCount", ranges.Len()),
			zap.Any("rangeIssues", rangeIssuesForKeyRanges(ranges)),
			formatRanges(ranges),
			zap.Stack("stack"),
		)
	}

	for locIdx, loc := range locs {
		if loc == nil || loc.Location == nil || loc.Ranges == nil {
			continue
		}
		badIdx, badRange, badReason := firstOutOfBoundKeyRangeInLocation(loc.Ranges, loc.Location.StartKey, loc.Location.EndKey)
		if badIdx < 0 {
			continue
		}
		fields := []zap.Field{
			zap.Int("locationIndex", locIdx),
			zap.Int("locationCount", len(locs)),
			zap.Int("locationRangeCount", loc.Ranges.Len()),
			zap.Any("locationRangeIssues", rangeIssuesForKeyRanges(loc.Ranges)),
			zap.Int("outOfBoundRangeIndex", badIdx),
			zap.String("outOfBoundReason", badReason),
			keyField("outOfBoundRangeStartKey", badRange.StartKey),
			keyField("outOfBoundRangeEndKey", badRange.EndKey),
			zap.Uint64("regionID", loc.Location.Region.GetID()),
			zap.Uint64("regionVer", loc.Location.Region.GetVer()),
			zap.Uint64("regionConfVer", loc.Location.Region.GetConfVer()),
			keyField("locationStart", loc.Location.StartKey),
			keyField("locationEnd", loc.Location.EndKey),
		}
		cacheLoc := cache.RegionCache.TryLocateKey(badRange.StartKey)
		if cacheLoc == nil {
			fields = append(fields, zap.Bool("cacheLocateByBadRangeStartMissing", true))
		} else {
			fields = append(fields, formatKeyLocation("cacheLocateByBadRangeStart", cacheLoc))
		}
		pdLoc, pdErr := cache.RegionCache.LocateRegionByIDFromPD(bo.TiKVBackoffer(), loc.Location.Region.GetID())
		if pdErr != nil {
			fields = append(fields, zap.Error(pdErr))
		} else {
			fields = append(fields,
				zap.Uint64("pdRegionVer", pdLoc.Region.GetVer()),
				zap.Uint64("pdRegionConfVer", pdLoc.Region.GetConfVer()),
				keyField("pdRegionStartKey", pdLoc.StartKey),
				keyField("pdRegionEndKey", pdLoc.EndKey),
				zap.Bool("pdEpochChanged", pdLoc.Region.GetVer() != loc.Location.Region.GetVer() || pdLoc.Region.GetConfVer() != loc.Location.Region.GetConfVer()),
				zap.Bool("pdBoundaryChanged", !bytes.Equal(pdLoc.StartKey, loc.Location.StartKey) || !bytes.Equal(pdLoc.EndKey, loc.Location.EndKey)),
			)
		}
		fields = append(fields,
			formatLocation(loc.Location),
			formatRanges(loc.Ranges),
			zap.Stack("stack"),
		)
		logutil.Logger(ctx).Error("skip-buckets SplitKeyRangesByLocations produced out-of-bound ranges before sending", fields...)
	}
}

type taskBuilder interface {
	handle(*copTask) error
	reverse()
	build() []*copTask
	regionNum() int
}

type legacyTaskBuilder struct {
	tasks []*copTask
}

func newLegacyTaskBuilder(hint int) *legacyTaskBuilder {
	return &legacyTaskBuilder{
		tasks: make([]*copTask, 0, hint),
	}
}

func (b *legacyTaskBuilder) handle(task *copTask) error {
	b.tasks = append(b.tasks, task)
	return nil
}

func (b *legacyTaskBuilder) regionNum() int {
	return len(b.tasks)
}

func (b *legacyTaskBuilder) reverse() {
	reverseTasks(b.tasks)
}

func (b *legacyTaskBuilder) build() []*copTask {
	return b.tasks
}

type storeReplicaKey struct {
	storeID     uint64
	replicaRead bool
}

type batchStoreTaskBuilder struct {
	bo          *Backoffer
	req         *kv.Request
	cache       *RegionCache
	taskID      uint64
	limit       int
	store2Idx   map[storeReplicaKey]int
	tasks       []*copTask
	replicaRead kv.ReplicaReadType
}

func newBatchTaskBuilder(bo *Backoffer, req *kv.Request, cache *RegionCache, replicaRead kv.ReplicaReadType) *batchStoreTaskBuilder {
	return &batchStoreTaskBuilder{
		bo:          bo,
		req:         req,
		cache:       cache,
		taskID:      0,
		limit:       req.StoreBatchSize,
		store2Idx:   make(map[storeReplicaKey]int, 16),
		tasks:       make([]*copTask, 0, 16),
		replicaRead: replicaRead,
	}
}

func (b *batchStoreTaskBuilder) handle(task *copTask) (err error) {
	b.taskID++
	task.taskID = b.taskID
	handled := false
	defer func() {
		if !handled && err == nil {
			// fallback to non-batch way. It's mainly caused by region miss.
			b.tasks = append(b.tasks, task)
		}
	}()
	if b.limit <= 0 || !canStoreBatchTask(b.req, task) {
		return nil
	}
	batchedTask, err := b.cache.BuildBatchTask(b.bo, b.req, task, b.replicaRead)
	if err != nil {
		return err
	}
	if batchedTask == nil {
		return nil
	}
	key := storeReplicaKey{
		storeID:     batchedTask.storeID,
		replicaRead: batchedTask.loadBasedReplicaRetry,
	}
	if idx, ok := b.store2Idx[key]; !ok || len(b.tasks[idx].batchTaskList) >= b.limit {
		if batchedTask.loadBasedReplicaRetry {
			// If the task is dispatched to leader because all followers are busy,
			// task.redirect2Replica != nil means the busy threshold shouldn't take effect again.
			batchedTask.task.redirect2Replica = &batchedTask.storeID
		}
		b.tasks = append(b.tasks, batchedTask.task)
		b.store2Idx[key] = len(b.tasks) - 1
	} else {
		if b.tasks[idx].batchTaskList == nil {
			b.tasks[idx].batchTaskList = make(map[uint64]*batchedCopTask, b.limit)
			// disable paging for batched task.
			b.tasks[idx].paging = false
			b.tasks[idx].pagingSize = 0
			// The task and it's batched can be served only in the store we chose.
			// If the task is redirected to other replica, the batched task may not meet region-miss or store-not-match error.
			// So disable busy threshold for the task which carries batched tasks.
			b.tasks[idx].busyThreshold = 0
		}
		if task.RowCountHint > 0 {
			b.tasks[idx].RowCountHint += task.RowCountHint
		}
		batchedTask.task.paging = false
		batchedTask.task.pagingSize = 0
		batchedTask.task.busyThreshold = 0
		b.tasks[idx].batchTaskList[task.taskID] = batchedTask
	}
	handled = true
	return nil
}

func (b *batchStoreTaskBuilder) regionNum() int {
	// we allocate b.taskID for each region task, so the final b.taskID is equal to the related region number.
	return int(b.taskID)
}

func (b *batchStoreTaskBuilder) reverse() {
	reverseTasks(b.tasks)
}

func (b *batchStoreTaskBuilder) build() []*copTask {
	return b.tasks
}

func buildTiDBMemCopTasks(ctx context.Context, ranges *KeyRanges, req *kv.Request, getServers tidbServersGetter) ([]*copTask, error) {
	servers, err := getServers(ctx)
	if err != nil {
		return nil, err
	}
	cmdType := tikvrpc.CmdCop
	tasks := make([]*copTask, 0, len(servers))
	for _, ser := range servers {
		if req.TiDBServerID > 0 && req.TiDBServerID != ser.ServerIDGetter() {
			continue
		}
		// Skip processes that register server info but cannot receive TiDB RPC,
		// such as standalone BR. Also skip the entries of cross keyspace runtimes:
		// their address is a node of another keyspace, which runs the request there.
		if ser.IsDisableRPC() || ser.IsAssumed() {
			continue
		}

		addr := net.JoinHostPort(ser.IP, strconv.FormatUint(uint64(ser.StatusPort), 10))
		tasks = append(tasks, &copTask{
			ranges:       ranges,
			respChan:     make(chan *copResponse, 2),
			cmdType:      cmdType,
			storeType:    req.StoreType,
			storeAddr:    addr,
			RowCountHint: -1,
		})
	}
	return tasks, nil
}

func reverseTasks(tasks []*copTask) {
	for i := range len(tasks) / 2 {
		j := len(tasks) - i - 1
		tasks[i], tasks[j] = tasks[j], tasks[i]
	}
}

func isSmallTask(task *copTask) bool {
	// strictly, only RowCountHint == -1 stands for unknown task rows,
	// but when RowCountHint == 0, it may be caused by initialized value,
	// to avoid the future bugs, let the tasks with RowCountHint == 0 be non-small tasks.
	return task.RowCountHint > 0 &&
		(len(task.batchTaskList) == 0 && task.RowCountHint <= CopSmallTaskRow) ||
		(len(task.batchTaskList) > 0 && task.RowCountHint <= 2*CopSmallTaskRow)
}

// canStoreBatchTask reports whether a task may be folded into another task's
// batch. Normally only tasks with small row-count hints qualify, which is what
// keeps a combined response small; callers that set AllowBatchTaskDataMerge
// have taken over bounding response size, so all their tasks qualify.
func canStoreBatchTask(req *kv.Request, task *copTask) bool {
	return req.AllowBatchTaskDataMerge || isSmallTask(task)
}

// canUseStoreBatchBuilder reports whether buildCopTasks may batch tasks by
// store. Without per-range row-count hints the builder cannot enforce its usual
// response-memory bound, so unhinted requests batch only when the caller has
// accepted that responsibility via AllowBatchTaskDataMerge.
func canUseStoreBatchBuilder(req *kv.Request, hints []int) bool {
	return req.StoreBatchSize > 0 && (hints != nil || req.AllowBatchTaskDataMerge)
}

// smallTaskConcurrency counts the small tasks of tasks,
// then returns the task count and extra concurrency for small tasks.
func smallTaskConcurrency(tasks []*copTask, numcpu int) (int, int) {
	res := 0
	for _, task := range tasks {
		if isSmallTask(task) {
			res++
		}
	}
	if res == 0 {
		return 0, 0
	}
	// Calculate the extra concurrency for small tasks
	// extra concurrency = tasks / (1 + sigma * sqrt(log(tasks ^ 2)))
	extraConc := int(float64(res) / (1 + smallTaskSigma*math.Sqrt(2*math.Log(float64(res)))))
	if numcpu <= 0 {
		numcpu = 1
	}
	smallTaskConcurrencyLimit := smallConcPerCore * numcpu
	if extraConc > smallTaskConcurrencyLimit {
		extraConc = smallTaskConcurrencyLimit
	}
	return res, extraConc
}

// CopInfo is used to expose functions of copIterator.
type CopInfo interface {
	// GetConcurrency returns the concurrency and small task concurrency.
	GetConcurrency() (int, int)
	// GetStoreBatchInfo returns the batched and fallback num.
	GetStoreBatchInfo() (uint64, uint64)
	// GetBuildTaskElapsed returns the duration of building task.
	GetBuildTaskElapsed() time.Duration
}

type copIterator struct {
	store                *Store
	req                  *kv.Request
	concurrency          int
	smallTaskConcurrency int
	// liteWorker uses to send cop request without start new goroutine, it is only work when tasks count is 1, and used to improve the performance of small cop query.
	liteWorker *liteCopIteratorWorker
	finishCh   chan struct{}

	// If keepOrder, results are stored in copTask.respChan, read them out one by one.
	tasks []*copTask
	// curr indicates the curr id of the finished copTask
	curr int

	// sendRate controls the sending rate of copIteratorTaskSender
	sendRate *util.RateLimit

	// Otherwise, results are stored in respChan.
	respChan chan *copResponse

	vars *tikv.Variables

	memTracker *memory.Tracker

	replicaReadSeed uint32

	rpcCancel *tikv.RPCCanceller

	wg sync.WaitGroup
	// closed represents when the Close is called.
	// There are two cases we need to close the `finishCh` channel, one is when context is done, the other one is
	// when the Close is called. we use atomic.CompareAndSwap `closed` to make sure the channel is not closed twice.
	closed uint32

	resolvedLocks  util.TSSet
	committedLocks util.TSSet

	actionOnExceed *rateLimitAction
	pagingTaskIdx  uint32

	buildTaskElapsed        time.Duration
	storeBatchedNum         atomic.Uint64
	storeBatchedFallbackNum atomic.Uint64

	runawayChecker resourcegroup.RunawayChecker
	stats          *copIteratorRuntimeStats

	// One EMA per copIterator (logical scan), shared across workers.
	ema         *ruEMA
	maxKeysRead uint64          // global limit from kv.Request (0 = unlimited)
	keysRead    *atomic2.Uint64 // cumulative keys read by responses delivered to the statement; may be shared across copIterators in the same statement
}

// processedKeysOf reads the key count directly from the response, independently
// of execution-info collection.
func processedKeysOf(details *kvrpcpb.ExecDetailsV2) uint64 {
	return details.GetScanDetailV2().GetProcessedVersions()
}

// pickKeysReadCounter returns the counter used by a copIterator for cumulative
// tracking of scanned keys. When the request carries a shared counter (set via
// DistSQLContext.MaxKeysReadCounter), all coprocessor iterators in the same
// statement accumulate into it so that max_keys_read is enforced as a
// statement-wide budget rather than per-iterator. Falls back to a fresh
// per-iterator counter for internal callers that don't plumb the shared one.
func pickKeysReadCounter(req *kv.Request) *atomic2.Uint64 {
	if req.MaxKeysReadCounter != nil {
		return req.MaxKeysReadCounter
	}
	return new(atomic2.Uint64)
}

type liteCopIteratorWorker struct {
	// ctx contains some info(such as rpc interceptor(WithSQLKvExecCounterInterceptor)), it is used for handle cop task later.
	ctx              context.Context
	worker           *copIteratorWorker
	batchCopRespList []*copResponse
	tryCopLiteWorker *atomic2.Uint32
}

// copIteratorWorker receives tasks from copIteratorTaskSender, handles tasks and sends the copResponse to respChan.
type copIteratorWorker struct {
	taskCh   <-chan *copTask
	wg       *sync.WaitGroup
	store    *Store
	req      *kv.Request
	respChan chan<- *copResponse
	finishCh <-chan struct{}
	vars     *tikv.Variables
	kvclient *txnsnapshot.ClientHelper

	memTracker *memory.Tracker

	replicaReadSeed uint32

	pagingTaskIdx *uint32

	storeBatchedNum         *atomic.Uint64
	storeBatchedFallbackNum *atomic.Uint64
	stats                   *copIteratorRuntimeStats

	ema         *ruEMA
	maxKeysRead uint64          // global limit (0 = unlimited)
	keysRead    *atomic2.Uint64 // shared with copIterator for cumulative tracking
}

// copIteratorTaskSender sends tasks to taskCh then wait for the workers to exit.
type copIteratorTaskSender struct {
	taskCh      chan<- *copTask
	smallTaskCh chan<- *copTask
	wg          *sync.WaitGroup
	tasks       []*copTask
	finishCh    <-chan struct{}
	respChan    chan<- *copResponse
	sendRate    *util.RateLimit
}

type copResponse struct {
	pbResp   *coprocessor.Response
	detail   *CopRuntimeStats
	startKey kv.Key
	err      error
	respSize int64
	respTime time.Duration
	// keysRead is the keys this response read, charged to tidb_max_keys_read
	// when Next() delivers it. For a cache hit it comes from the cache entry.
	keysRead uint64
}

// requestLockHints keeps the lock hints carried by the RPC that produced a response.
// The main response and its batched children share the ignored-hint backoff state.
// Keep them as slices and build lookup maps only when the response contains a lock error.
type requestLockHints struct {
	resolved                    []uint64
	committed                   []uint64
	backedOffForIgnoredLockHint bool
}

type copTaskResult struct {
	resp          *copResponse
	batchRespList []*copResponse
	remains       []*copTask
}

const sizeofExecDetails = int(unsafe.Sizeof(execdetails.ExecDetails{}))

// GetData implements the kv.ResultSubset GetData interface.
func (rs *copResponse) GetData() []byte {
	return rs.pbResp.Data
}

// GetStartKey implements the kv.ResultSubset GetStartKey interface.
func (rs *copResponse) GetStartKey() kv.Key {
	return rs.startKey
}

func (rs *copResponse) GetCopRuntimeStats() *CopRuntimeStats {
	return rs.detail
}

// MemSize returns how many bytes of memory this response use
func (rs *copResponse) MemSize() int64 {
	if rs.respSize != 0 {
		return rs.respSize
	}
	if rs == finCopResp {
		return 0
	}

	// ignore rs.err
	rs.respSize += int64(cap(rs.startKey))
	if rs.detail != nil {
		rs.respSize += int64(sizeofExecDetails)
	}
	if rs.pbResp != nil {
		// Using a approximate size since it's hard to get a accurate value.
		rs.respSize += int64(rs.pbResp.Size())
	}
	return rs.respSize
}

func (rs *copResponse) RespTime() time.Duration {
	return rs.respTime
}

const minLogCopTaskTime = 300 * time.Millisecond

// When the worker finished `handleTask`, we need to notify the copIterator that there is one task finished.
// For the non-keep-order case, we send a finCopResp into the respCh after `handleTask`. When copIterator recv
// finCopResp from the respCh, it will be aware that there is one task finished.
var finCopResp *copResponse

func init() {
	finCopResp = &copResponse{}
}

// SetLiteWorkerFallbackHookForTest installs a hook invoked when the lite worker falls back to the concurrent worker.
// Production code should not rely on this hook.
func SetLiteWorkerFallbackHookForTest(hook func()) {
	if hook != nil {
		liteWorkerFallbackHook.Store(&hook)
		return
	}
	liteWorkerFallbackHook.Store(nil)
}

func triggerLiteWorkerFallbackHook() {
	if hookPtr := liteWorkerFallbackHook.Load(); hookPtr != nil && *hookPtr != nil {
		(*hookPtr)()
	}
}

// run is a worker function that get a copTask from channel, handle it and
// send the result back.
func (worker *copIteratorWorker) run(ctx context.Context) {
	defer func() {
		failpoint.Inject("ticase-4169", func(val failpoint.Value) {
			if val.(bool) {
				worker.memTracker.Consume(10 * MockResponseSizeForTest)
				worker.memTracker.Consume(10 * MockResponseSizeForTest)
			}
		})
		worker.wg.Done()
	}()
	// Pre-grow the worker stack to 16 KB (half of the 32 KB previously allocated
	// by an inline `make([]byte, 16*size.KB)` ballast) before entering the loop:
	//   - Why not inline 16 KB: keeping 16 KB in run's own frame (~16.5 KB + ~928 B
	//     stackGuard > 16 KB) actually forced a 32 KB stack, exceeding Go's per-P
	//     mcache.stackcache limit (< 32 KB in runtime/stack.go) and causing heavy
	//     mheap_.allocManual/freeManual contention, 16 KB zeroing per worker, and
	//     16 KB of pinned dead frame space during handleTask.
	//   - Why 16 KB is sufficient (static call-graph analysis on linux/amd64, Go 1.27):
	//     after hot-frame reductions in copr and client-go, the deepest steady-state
	//     Cop hot path (run -> handleTask -> handleTaskOnce -> SendReqCtx ->
	//     sendReqState.next/send -> RPCClient.sendRequest -> sendBatchRequest ->
	//     encodeRequestCmd -> MarshalTo) uses ~6.6 KB of app frames (~7.5 KB incl.
	//     928 B stackGuard); other steady-state branches (codecV2 encode/decode,
	//     cache, batch/paging/execinfo) stay within 3.4-6.3 KB. 16 KB leaves ~8.5 KB
	//     of headroom above the hot path — also covering RegionError text formatting
	//     (~10.1 KB), normal buildCopTasks/BatchLocateKeyRanges split retries
	//     (~9.2 KB), worst-case GC mark-termination runtime tails (~14.6 KB), and a
	//     single normal ResolveLocks RPC (~15.4 KB) — while keeping the goroutine in
	//     per-P stackcache and avoiding deep 4 KB -> 8 KB splits inside handleTask.
	//   - Recursion check: the normal Cop hot path has no business-logic recursion
	//     (handleTask and sendReqState.next retry iteratively; apicodec only has
	//     bounded 1-step self-calls in encodeRange for reverse ranges and nested
	//     SharedLockInfos in decodeLockInfo). Unbounded-depth LockResolver retry
	//     recursion (resolveRegionLocks/checkSecondaries) and one-time connPool TLS
	//     init are rare cold paths that still grow past 16 KB on demand.
	// TODO: remove stack pre-growth once copIteratorWorker uses a global goroutine pool.
	hack.GrowStack16K()
	for task := range worker.taskCh {
		respCh := worker.respChan
		if respCh == nil {
			respCh = task.respChan
		}
		worker.handleTask(ctx, task, respCh)
		if worker.respChan != nil {
			// When a task is finished by the worker, send a finCopResp into channel to notify the copIterator that
			// there is a task finished.
			worker.sendToRespCh(finCopResp, worker.respChan)
		}
		if task.respChan != nil {
			close(task.respChan)
		}
		if worker.finished() {
			return
		}
	}
}

// open starts workers and sender goroutines.
func (it *copIterator) open(ctx context.Context, tryCopLiteWorker *atomic2.Uint32) {
	if len(it.tasks) == 1 && tryCopLiteWorker != nil && tryCopLiteWorker.CompareAndSwap(0, 1) {
		// For a query, only one `copIterator` can use `liteWorker`, otherwise it will affect the performance of multiple cop iterators executed concurrently,
		// see more detail in TestQueryWithConcurrentSmallCop.
		it.liteWorker = &liteCopIteratorWorker{
			ctx:              ctx,
			worker:           newCopIteratorWorker(it, nil),
			tryCopLiteWorker: tryCopLiteWorker,
		}
		return
	}
	taskCh := make(chan *copTask, 1)
	it.wg.Add(it.concurrency + it.smallTaskConcurrency)
	var smallTaskCh chan *copTask
	if it.smallTaskConcurrency > 0 {
		smallTaskCh = make(chan *copTask, 1)
	}
	// Start it.concurrency number of workers to handle cop requests.
	for i := range it.concurrency + it.smallTaskConcurrency {
		ch := taskCh
		if i >= it.concurrency && smallTaskCh != nil {
			ch = smallTaskCh
		}
		worker := newCopIteratorWorker(it, ch)
		go worker.run(ctx)
	}
	taskSender := &copIteratorTaskSender{
		taskCh:      taskCh,
		smallTaskCh: smallTaskCh,
		wg:          &it.wg,
		tasks:       it.tasks,
		finishCh:    it.finishCh,
		sendRate:    it.sendRate,
	}
	taskSender.respChan = it.respChan
	failpoint.Inject("ticase-4171", func(val failpoint.Value) {
		if val.(bool) {
			it.memTracker.Consume(10 * MockResponseSizeForTest)
			it.memTracker.Consume(10 * MockResponseSizeForTest)
		}
	})
	go taskSender.run(it.req.ConnID, it.req.RunawayChecker)
}

func newCopIteratorWorker(it *copIterator, taskCh <-chan *copTask) *copIteratorWorker {
	return &copIteratorWorker{
		taskCh:                  taskCh,
		wg:                      &it.wg,
		store:                   it.store,
		req:                     it.req,
		respChan:                it.respChan,
		finishCh:                it.finishCh,
		vars:                    it.vars,
		kvclient:                txnsnapshot.NewClientHelper(it.store.store, &it.resolvedLocks, &it.committedLocks, false),
		memTracker:              it.memTracker,
		replicaReadSeed:         it.replicaReadSeed,
		pagingTaskIdx:           &it.pagingTaskIdx,
		storeBatchedNum:         &it.storeBatchedNum,
		storeBatchedFallbackNum: &it.storeBatchedFallbackNum,
		stats:                   it.stats,
		ema:                     it.ema,
		maxKeysRead:             it.maxKeysRead,
		keysRead:                it.keysRead,
	}
}

func (sender *copIteratorTaskSender) run(connID uint64, checker resourcegroup.RunawayChecker) {
	// Send tasks to feed the worker goroutines.
	for _, t := range sender.tasks {
		// we control the sending rate to prevent all tasks
		// being done (aka. all of the responses are buffered) by copIteratorWorker.
		// We keep the number of inflight tasks within the number of 2 * concurrency when Keep Order is true.
		// If KeepOrder is false, the number equals the concurrency.
		// It sends one more task if a task has been finished in copIterator.Next.
		exit := sender.sendRate.GetToken(sender.finishCh)
		if exit {
			break
		}
		var sendTo chan<- *copTask
		if isSmallTask(t) && sender.smallTaskCh != nil {
			sendTo = sender.smallTaskCh
		} else {
			sendTo = sender.taskCh
		}
		exit = sender.sendToTaskCh(t, sendTo)
		if exit {
			break
		}
		if connID > 0 {
			failpoint.Inject("pauseCopIterTaskSender", func() {})
		}
	}
	close(sender.taskCh)
	if sender.smallTaskCh != nil {
		close(sender.smallTaskCh)
	}

	// Wait for worker goroutines to exit.
	sender.wg.Wait()
	if sender.respChan != nil {
		close(sender.respChan)
	}
	if checker != nil {
		// runaway checker need to focus on the all processed keys of all tasks at a time.
		checker.ResetTotalProcessedKeys()
	}
}

func (it *copIterator) recvFromRespCh(ctx context.Context, respCh <-chan *copResponse) (resp *copResponse, ok bool, exit bool) {
	for {
		select {
		case resp, ok = <-respCh:
			memTrackerConsumeResp(it.memTracker, resp)
			return
		case <-it.finishCh:
			exit = true
			return
		case <-ctx.Done():
			// We select the ctx.Done() in the thread of `Next` instead of in the worker to avoid the cost of `WithCancel`.
			if atomic.CompareAndSwapUint32(&it.closed, 0, 1) {
				close(it.finishCh)
			}
			exit = true
			return
		}
	}
}

func memTrackerConsumeResp(memTracker *memory.Tracker, resp *copResponse) {
	if memTracker != nil && resp != nil {
		consumed := resp.MemSize()
		failpoint.Inject("testRateLimitActionMockConsumeAndAssert", func(val failpoint.Value) {
			if val.(bool) {
				if resp != finCopResp {
					consumed = MockResponseSizeForTest
				}
			}
		})
		memTracker.Consume(-consumed)
	}
}

// GetConcurrency returns the concurrency and small task concurrency.
func (it *copIterator) GetConcurrency() (int, int) {
	return it.concurrency, it.smallTaskConcurrency
}

// GetStoreBatchInfo returns the batched and fallback num.
func (it *copIterator) GetStoreBatchInfo() (uint64, uint64) {
	return it.storeBatchedNum.Load(), it.storeBatchedFallbackNum.Load()
}

// GetBuildTaskElapsed returns the duration of building task.
func (it *copIterator) GetBuildTaskElapsed() time.Duration {
	return it.buildTaskElapsed
}

// GetSendRate returns the rate-limit object.
func (it *copIterator) GetSendRate() *util.RateLimit {
	return it.sendRate
}

// GetRequestLimiter returns the shared request limiter.
func (it *copIterator) GetRequestLimiter() *kv.CoprRequestLimiter {
	return it.req.CoprRequestLimiter
}

// GetTasks returns the built tasks.
func (it *copIterator) GetTasks() []*copTask {
	return it.tasks
}

func (sender *copIteratorTaskSender) sendToTaskCh(t *copTask, sendTo chan<- *copTask) (exit bool) {
	select {
	case sendTo <- t:
	case <-sender.finishCh:
		exit = true
	}
	return
}

func (worker *copIteratorWorker) sendToRespCh(resp *copResponse, respCh chan<- *copResponse) (exit bool) {
	select {
	case respCh <- resp:
	case <-worker.finishCh:
		exit = true
	}
	return
}

func (worker *copIteratorWorker) checkRespOOM(resp *copResponse) {
	if worker.memTracker != nil {
		consumed := resp.MemSize()
		failpoint.Inject("testRateLimitActionMockConsumeAndAssert", func(val failpoint.Value) {
			if val.(bool) {
				if resp != finCopResp {
					consumed = MockResponseSizeForTest
				}
			}
		})
		failpoint.Inject("ConsumeRandomPanic", nil)
		worker.memTracker.Consume(consumed)
	}
}

// MockResponseSizeForTest mock the response size
const MockResponseSizeForTest = 100 * 1024 * 1024

// Next returns next coprocessor result.
// NOTE: Use nil to indicate finish, so if the returned ResultSubset is not nil, reader should continue to call Next().
func (it *copIterator) Next(ctx context.Context) (kv.ResultSubset, error) {
	var (
		resp   *copResponse
		ok     bool
		closed bool
	)
	defer func() {
		if resp == nil {
			failpoint.Inject("ticase-4170", func(val failpoint.Value) {
				if val.(bool) {
					it.memTracker.Consume(10 * MockResponseSizeForTest)
					it.memTracker.Consume(10 * MockResponseSizeForTest)
				}
			})
		}
	}()
	// wait unit at least 5 copResponse received.
	failpoint.Inject("testRateLimitActionMockWaitMax", func(val failpoint.Value) {
		if val.(bool) {
			// we only need to trigger oom at least once.
			if len(it.tasks) > 9 {
				for it.memTracker.MaxConsumed() < 5*MockResponseSizeForTest {
					time.Sleep(10 * time.Millisecond)
				}
			}
		}
	})
	// If data order matters, response should be returned in the same order as copTask slice.
	// Otherwise all responses are returned from a single channel.

	failpoint.InjectCall("CtxCancelBeforeReceive", ctx)
	if it.liteWorker != nil {
		resp = it.liteWorker.liteSendReq(ctx, it)
		// after lite handle 1 task, reset tryCopLiteWorker to 0 to make future request can reuse copLiteWorker.
		it.liteWorker.tryCopLiteWorker.CompareAndSwap(1, 0)
		if resp == nil {
			it.actionOnExceed.close()
			return nil, nil
		}
		if len(it.tasks) > 0 && len(it.liteWorker.batchCopRespList) == 0 && resp.err == nil {
			// if there are remain tasks to be processed, we need to run worker concurrently to avoid blocking.
			// see more detail in https://github.com/pingcap/tidb/issues/58658 and TestDMLWithLiteCopWorker.
			it.liteWorker.runWorkerConcurrently(it)
			it.liteWorker = nil
		}
		it.actionOnExceed.destroyTokenIfNeeded(func() {})
		memTrackerConsumeResp(it.memTracker, resp)
	} else if it.respChan != nil {
		// Get next fetched resp from chan
		resp, ok, closed = it.recvFromRespCh(ctx, it.respChan)
		if !ok || closed {
			it.actionOnExceed.close()
			return nil, errors.Trace(ctx.Err())
		}
		if resp == finCopResp {
			it.actionOnExceed.destroyTokenIfNeeded(func() {
				it.sendRate.PutToken()
			})
			return it.Next(ctx)
		}
	} else {
		for {
			if it.curr >= len(it.tasks) {
				// Resp will be nil if iterator is finishCh.
				it.actionOnExceed.close()
				return nil, nil
			}
			task := it.tasks[it.curr]
			resp, ok, closed = it.recvFromRespCh(ctx, task.respChan)
			if closed {
				// Close() is called or context cancelled/timeout, so Next() is invalid.
				return nil, errors.Trace(ctx.Err())
			}
			if ok {
				break
			}
			it.actionOnExceed.destroyTokenIfNeeded(func() {
				it.sendRate.PutToken()
			})
			// Switch to next task.
			it.tasks[it.curr] = nil
			it.curr++
		}
	}

	if resp.err != nil {
		return nil, errors.Trace(resp.err)
	}

	// Accumulate keys read and enforce the tidb_max_keys_read cap. Both the lite
	// single-task path and the concurrent worker path funnel responses through
	// here, so doing it here covers both uniformly. Sequential tasks pick up the
	// updated remaining budget at handleTaskOnce dispatch via keysRead.Load().
	// Keys are charged on delivery, so responses fetched ahead but never
	// consumed (e.g. by a LIMIT) do not count.
	if total := it.keysRead.Add(resp.keysRead); it.maxKeysRead > 0 {
		if total > it.maxKeysRead {
			if atomic.CompareAndSwapUint32(&it.closed, 0, 1) {
				close(it.finishCh)
			}
			// Return resp (non-nil) so the caller can still merge CopRuntimeStats
			// into StmtCtx.ExecDetails.
			return resp, exeerrors.ErrMaxKeysReadExceeded
		}
	}

	err := it.store.CheckVisibility(it.req.StartTs)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return resp, nil
}

func (w *liteCopIteratorWorker) liteSendReq(ctx context.Context, it *copIterator) (resp *copResponse) {
	defer func() {
		r := recover()
		if r != nil {
			logutil.Logger(ctx).Warn("copIteratorWork meet panic",
				zap.Any("r", r),
				zap.Stack("stack trace"))
			resp = &copResponse{err: util2.GetRecoverError(r)}
		}
	}()

	worker := w.worker
	if len(w.batchCopRespList) > 0 {
		resp = w.batchCopRespList[0]
		w.batchCopRespList = w.batchCopRespList[1:]
		return resp
	}
	backoffermap := make(map[uint64]*Backoffer)
	cancelFuncs := make([]context.CancelFunc, 0)
	defer func() {
		for _, cancel := range cancelFuncs {
			cancel()
		}
	}()
	for len(it.tasks) > 0 {
		curTask := it.tasks[0]
		bo, cancel := chooseBackoffer(w.ctx, backoffermap, curTask, worker)
		if cancel != nil {
			cancelFuncs = append(cancelFuncs, cancel)
		}
		result, err := worker.handleTaskOnce(bo, curTask)
		if err != nil {
			resp = &copResponse{err: errors.Trace(err)}
			worker.checkRespOOM(resp)
			return resp
		}

		if result != nil && len(result.remains) > 0 {
			it.tasks = append(result.remains, it.tasks[1:]...)
		} else {
			it.tasks = it.tasks[1:]
		}
		if result != nil {
			if result.resp != nil {
				w.batchCopRespList = result.batchRespList
				return result.resp
			}
			if len(result.batchRespList) > 0 {
				resp = result.batchRespList[0]
				w.batchCopRespList = result.batchRespList[1:]
				return resp
			}
		}
	}
	return nil
}

func (w *liteCopIteratorWorker) runWorkerConcurrently(it *copIterator) {
	triggerLiteWorkerFallbackHook()
	taskCh := make(chan *copTask, 1)
	worker := w.worker
	worker.taskCh = taskCh
	it.wg.Add(1)
	go worker.run(w.ctx)

	if it.respChan == nil {
		// If it.respChan is nil, we will read the response from task.respChan,
		// but task.respChan maybe nil when rebuilding cop task, so we need to create respChan for the task.
		for i := range it.tasks {
			if it.tasks[i].respChan == nil {
				it.tasks[i].respChan = make(chan *copResponse, 2)
			}
		}
	}

	taskSender := &copIteratorTaskSender{
		taskCh:   taskCh,
		wg:       &it.wg,
		tasks:    it.tasks,
		finishCh: it.finishCh,
		sendRate: it.sendRate,
		respChan: it.respChan,
	}
	go taskSender.run(it.req.ConnID, it.req.RunawayChecker)
}

// HasUnconsumedCopRuntimeStats indicate whether has unconsumed CopRuntimeStats.
type HasUnconsumedCopRuntimeStats interface {
	// CollectUnconsumedCopRuntimeStats returns unconsumed CopRuntimeStats.
	CollectUnconsumedCopRuntimeStats() []*CopRuntimeStats
}

// HasLimiterWaitStats indicates whether a response exposes request limiter
// wait statistics.
type HasLimiterWaitStats interface {
	// GetLimiterWaitStats returns aggregated request limiter wait statistics.
	GetLimiterWaitStats() LimiterWaitStats
}

func (it *copIterator) CollectUnconsumedCopRuntimeStats() []*CopRuntimeStats {
	if it == nil || it.stats == nil {
		return nil
	}
	it.stats.Lock()
	stats := make([]*CopRuntimeStats, 0, len(it.stats.stats))
	stats = append(stats, it.stats.stats...)
	it.stats.Unlock()
	return stats
}

// GetLimiterWaitStats returns aggregated request limiter wait statistics.
func (it *copIterator) GetLimiterWaitStats() LimiterWaitStats {
	if it == nil || it.stats == nil {
		return LimiterWaitStats{}
	}
	return it.stats.getLimiterWait()
}

// Associate each region with an independent backoffer. In this way, when multiple regions are
// unavailable, TiDB can execute very quickly without blocking, if the returned CancelFunc is not nil,
// the caller must call it to avoid context leak.
func chooseBackoffer(ctx context.Context, backoffermap map[uint64]*Backoffer, task *copTask, worker *copIteratorWorker) (*Backoffer, context.CancelFunc) {
	bo, ok := backoffermap[task.region.GetID()]
	if ok {
		return bo, nil
	}
	boMaxSleep := CopNextMaxBackoff
	failpoint.Inject("ReduceCopNextMaxBackoff", func(value failpoint.Value) {
		if value.(bool) {
			boMaxSleep = 2
		}
	})
	var cancel context.CancelFunc
	boCtx := ctx
	if worker.req.MaxExecutionTime > 0 {
		boCtx, cancel = context.WithTimeoutCause(boCtx, time.Duration(worker.req.MaxExecutionTime)*time.Millisecond, exeerrors.ErrMaxExecTimeExceeded)
	}
	newbo := backoff.NewBackofferWithVars(boCtx, boMaxSleep, worker.vars)
	backoffermap[task.region.GetID()] = newbo
	return newbo, cancel
}

// handleTask handles single copTask, sends the result to channel, retry automatically on error.
func (worker *copIteratorWorker) handleTask(ctx context.Context, task *copTask, respCh chan<- *copResponse) {
	defer func() {
		r := recover()
		if r != nil {
			logutil.BgLogger().Warn("copIteratorWork meet panic",
				zap.Any("r", r),
				zap.Stack("stack trace"))
			resp := &copResponse{err: util2.GetRecoverError(r)}
			// if panic has happened, not checkRespOOM to avoid another panic.
			worker.sendToRespCh(resp, respCh)
		}
	}()
	remainTasks := []*copTask{task}
	backoffermap := make(map[uint64]*Backoffer)
	cancelFuncs := make([]context.CancelFunc, 0)
	defer func() {
		for _, cancel := range cancelFuncs {
			cancel()
		}
	}()
	for len(remainTasks) > 0 {
		curTask := remainTasks[0]
		bo, cancel := chooseBackoffer(ctx, backoffermap, curTask, worker)
		if cancel != nil {
			cancelFuncs = append(cancelFuncs, cancel)
		}
		result, err := worker.handleTaskOnce(bo, curTask)
		if err != nil {
			resp := &copResponse{err: errors.Trace(err)}
			worker.checkRespOOM(resp)
			worker.sendToRespCh(resp, respCh)
			return
		}
		if result != nil {
			if result.resp != nil {
				worker.sendToRespCh(result.resp, respCh)
			}
			for _, resp := range result.batchRespList {
				worker.sendToRespCh(resp, respCh)
			}
		}
		if worker.finished() {
			break
		}
		if result != nil && len(result.remains) > 0 {
			remainTasks = append(result.remains, remainTasks[1:]...)
		} else {
			remainTasks = remainTasks[1:]
		}
	}
}

func (worker *copIteratorWorker) predictedReadBytes() uint64 {
	// The byte budget is the only switch for pre-charge. Row-count paging alone
	// must not send a hint, so tidb_paging_size_bytes = 0 disables pre-charge.
	// With a byte budget, the hint is sent even when row-count paging is off.
	if worker.req.Paging.PagingSizeBytes == 0 {
		return 0
	}
	return worker.ema.Predict()
}

// handleTaskOnce handles single copTask, successful results are send to channel.
// If error happened, returns error. If region split or meet lock, returns the remain tasks.
func (worker *copIteratorWorker) handleTaskOnce(bo *Backoffer, task *copTask) (*copTaskResult, error) {
	failpoint.Inject("handleTaskOnceError", func(val failpoint.Value) {
		if val.(bool) {
			failpoint.Return(nil, errors.New("mock handleTaskOnce error"))
		}
	})

	if task.paging || worker.req.Paging.PagingSizeBytes > 0 {
		task.pagingTaskIdx = atomic.AddUint32(worker.pagingTaskIdx, 1)
	}

	// All concurrent tasks get the full remaining budget; the cumulative check
	// in Next() enforces the global limit. A budget used up exactly is not
	// exceeded, since the rest of the range may hold no keys; such a task is
	// sent with a budget of 1, as 0 means unlimited.
	var taskMaxKeysRead uint64
	if worker.maxKeysRead > 0 {
		scanned := worker.keysRead.Load()
		if scanned > worker.maxKeysRead {
			return nil, exeerrors.ErrMaxKeysReadExceeded
		}
		taskMaxKeysRead = max(worker.maxKeysRead-scanned, 1)
	}

	copReq := coprocessor.Request{
		Tp:              worker.req.Tp,
		StartTs:         worker.req.StartTs,
		Data:            worker.req.Data,
		Ranges:          task.ranges.ToPBRanges(),
		SchemaVer:       worker.req.SchemaVar,
		PagingSize:      task.pagingSize,
		MaxKeysRead:     taskMaxKeysRead,
		PagingSizeBytes: worker.req.Paging.PagingSizeBytes,
		Tasks:           task.ToPBBatchTasks(),
		ConnectionId:    worker.req.ConnID,
		ConnectionAlias: worker.req.ConnAlias,
		// TiKV merges child data into the main response only after TiDB advertises
		// it accepts that shape; stores may still reply per task (older stores,
		// failed or non-mergeable tasks), so both shapes remain possible.
		AllowBatchTaskDataMerge:   worker.req.AllowBatchTaskDataMerge,
		ExecuteBatchTasksSerially: worker.req.ExecuteBatchTasksSerially,
	}

	cacheKey, cacheValue := worker.buildCacheKey(task, &copReq)

	replicaRead := worker.req.ReplicaRead
	rgName := worker.req.ResourceGroupName
	if task.storeType == kv.TiFlash && !vardef.EnableResourceControl.Load() {
		// By calling variable.EnableGlobalResourceControlFunc() and setting global variables,
		// tikv/client-go can sense whether the rg function is enabled
		// But for tiflash, it check if rgName is empty to decide if resource control is enabled or not.
		rgName = ""
	}
	req := tikvrpc.NewReplicaReadRequest(task.cmdType, &copReq, options.GetTiKVReplicaReadType(replicaRead), &worker.replicaReadSeed, kvrpcpb.Context{
		IsolationLevel: isolationLevelToPB(worker.req.IsolationLevel),
		Priority:       priorityToPB(worker.req.Priority),
		NotFillCache:   worker.req.NotFillCache,
		RecordTimeStat: true,
		RecordScanStat: true,
		TaskId:         worker.req.TaskID,
		ResourceControlContext: &kvrpcpb.ResourceControlContext{
			ResourceGroupName: rgName,
		},
		BusyThresholdMs: uint32(task.busyThreshold.Milliseconds()),
		BucketsVersion:  task.bucketsVer,
	})
	req.InputRequestSource = task.requestSource.GetRequestSource()
	req.PredictedReadBytes = worker.predictedReadBytes()
	if task.firstReadType != "" {
		req.ReadType = task.firstReadType
		req.IsRetryRequest = true
	}
	if worker.req.ResourceGroupTagger != nil {
		worker.req.ResourceGroupTagger.Build(req)
	}
	timeout := config.GetGlobalConfig().TiKVClient.CoprReqTimeout
	if task.tikvClientReadTimeout > 0 {
		timeout = time.Duration(task.tikvClientReadTimeout) * time.Millisecond
	}
	// TiKV runs a serial store batch as one unit under the top task's deadline,
	// which client-go derives from this timeout. Multiply it by the number of
	// tasks in the RPC so each task keeps the budget a standalone request gets;
	// otherwise a batch can spend the whole deadline queued behind its siblings.
	if worker.req.ExecuteBatchTasksSerially && len(task.batchTaskList) > 0 {
		timeout *= time.Duration(len(task.batchTaskList) + 1)
	}
	failpoint.Inject("sleepCoprRequest", func(v failpoint.Value) {
		//nolint:durationcheck
		time.Sleep(time.Millisecond * time.Duration(v.(int)))
	})

	if worker.req.RunawayChecker != nil {
		if runawayErr := worker.req.RunawayChecker.BeforeCopRequest(req); runawayErr != nil {
			return nil, runawayErr
		}
	}
	req.StoreTp = getEndPointType(task.storeType)
	worker.setRequestAttemptLimiter(req, task)
	startTime := time.Now()
	if worker.stats != nil && worker.kvclient.Stats == nil {
		worker.kvclient.Stats = tikv.NewRegionRequestRuntimeStats()
	}
	// set ReadReplicaScope and TxnScope so that req.IsStaleRead will be true when it's a global scope stale read.
	req.ReadReplicaScope = worker.req.ReadReplicaScope
	req.TxnScope = worker.req.TxnScope
	if task.meetLockFallback {
		req.DisableStaleReadMeetLock()
	} else if worker.req.IsStaleness {
		req.EnableStaleWithMixedReplicaRead()
	}
	ops := make([]tikv.StoreSelectorOption, 0, 2)
	if len(worker.req.MatchStoreLabels) > 0 {
		ops = append(ops, tikv.WithMatchLabels(worker.req.MatchStoreLabels))
	}
	if task.redirect2Replica != nil {
		req.ReplicaRead = true
		req.ReplicaReadType = options.GetTiKVReplicaReadType(kv.ReplicaReadFollower)
		ops = append(ops, tikv.WithMatchStores([]uint64{*task.redirect2Replica}))
	}

	if req.RequestAttemptLimiter == nil {
		failpoint.InjectCall("onBeforeSendReqCtx", req)
	}
	resp, rpcCtx, storeAddr, err := worker.kvclient.SendReqCtx(bo.TiKVBackoffer(), req, task.region,
		timeout, getEndPointType(task.storeType), task.storeAddr, ops...)
	if errors.Cause(err) == errCoprRequestLimiterFinished {
		return nil, nil
	}
	err = derr.ToTiDBErr(err)
	if worker.req.RunawayChecker != nil {
		err = worker.req.RunawayChecker.CheckThresholds(nil, 0, err)
	}
	if err != nil {
		if task.storeType == kv.TiDB {
			return worker.handleTiDBSendReqErr(err, task)
		}
		worker.collectUnconsumedCopRuntimeStats(bo, rpcCtx)
		return nil, errors.Trace(err)
	}

	// Set task.storeAddr field so its task.String() method have the store address information.
	task.storeAddr = storeAddr

	costTime := time.Since(startTime)
	copResp := resp.Resp.(*coprocessor.Response)
	lockHints := &requestLockHints{
		resolved:  req.ResolvedLocks,
		committed: req.CommittedLocks,
	}

	if costTime > minLogCopTaskTime {
		worker.logTimeCopTask(costTime, task, bo, copResp)
	}

	if copResp != nil {
		tidbmetrics.DistSQLCoprRespBodySize.WithLabelValues(storeAddr).Observe(float64(len(copResp.Data) / 1024))
	}

	var result *copTaskResult
	// For next-gen, the storage may return paging range even if paging is not
	// enabled. coprocessor have a max_resp_size to control the response size,
	// the default is 32MiB
	if worker.req.Paging.Enable || copResp.GetRange() != nil {
		result, err = worker.handleCopPagingResult(bo, lockHints, rpcCtx, &copResponse{pbResp: copResp}, cacheKey, cacheValue, task, costTime)
	} else {
		// Handles the response for non-paging copTask.
		result, err = worker.handleCopResponse(bo, lockHints, rpcCtx, &copResponse{pbResp: copResp}, cacheKey, cacheValue, task, costTime)
	}
	if req.ReadType != "" && result != nil {
		for _, remain := range result.remains {
			remain.firstReadType = req.ReadType
		}
	}
	return result, err
}

var errCoprRequestLimiterFinished = errors.New("cop request limiter finished")

func (worker *copIteratorWorker) setRequestAttemptLimiter(req *tikvrpc.Request, task *copTask) {
	if task.storeType != kv.TiKV {
		return
	}
	queryLimiter := worker.req.QueryCopStoreLimiter
	requestLimiter := worker.req.CoprRequestLimiter
	if queryLimiter == nil && requestLimiter == nil {
		return
	}

	req.RequestAttemptLimiter = func(ctx context.Context, storeID uint64) (func(), error) {
		limiter := requestLimiter
		failpoint.InjectCall("onBeforeAcquireCoprRequestLimiter", req, storeID)
		if queryLimiter != nil {
			limiter = queryLimiter.GetStoreLimiter(storeID)
		}
		if limiter == nil {
			return nil, nil
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-worker.finishCh:
			return nil, errCoprRequestLimiterFinished
		default:
		}
		if limiter.TryAcquire() {
			failpoint.InjectCall("onBeforeSendReqCtx", req)
			return limiter.Release, nil
		}
		waitStart := time.Now()
		if limiter.AcquireWithContext(ctx, worker.finishCh) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, errCoprRequestLimiterFinished
		}
		worker.stats.recordLimiterWait(time.Since(waitStart))
		failpoint.InjectCall("onBeforeSendReqCtx", req)
		return limiter.Release, nil
	}
}

const (
	minLogBackoffTime   = 100
	minLogKVProcessTime = 100
)

// Keep slow-task fmt.Sprintf and zap.Field formatting buffers out of handleTaskOnce's hot stack frame.
//
//go:noinline
func (worker *copIteratorWorker) logTimeCopTask(costTime time.Duration, task *copTask, bo *Backoffer, resp *coprocessor.Response) {
	logStr := fmt.Sprintf("[TIME_COP_PROCESS] resp_time:%s txnStartTS:%d region_id:%d store_addr:%s", costTime, worker.req.StartTs, task.region.GetID(), task.storeAddr)
	if worker.kvclient.Stats != nil {
		logStr += fmt.Sprintf(" stats:%s", worker.kvclient.Stats.String())
	}
	if bo.GetTotalSleep() > minLogBackoffTime {
		backoffTypes := strings.ReplaceAll(fmt.Sprintf("%v", bo.TiKVBackoffer().GetTypes()), " ", ",")
		logStr += fmt.Sprintf(" backoff_ms:%d backoff_types:%s", bo.GetTotalSleep(), backoffTypes)
	}
	if regionErr := getRegionError(bo.GetCtx(), resp); regionErr != nil {
		logStr += fmt.Sprintf(" region_err:%s", redact.RegionError(regionErr))
	}
	// resp might be nil, but it is safe to call resp.GetXXX here.
	detailV2 := resp.GetExecDetailsV2()
	detail := resp.GetExecDetails()
	var timeDetail *kvrpcpb.TimeDetail
	if detailV2 != nil && detailV2.TimeDetail != nil {
		timeDetail = detailV2.TimeDetail
	} else if detail != nil && detail.TimeDetail != nil {
		timeDetail = detail.TimeDetail
	}
	if timeDetail != nil {
		logStr += fmt.Sprintf(" kv_process_ms:%d", timeDetail.ProcessWallTimeMs)
		logStr += fmt.Sprintf(" kv_wait_ms:%d", timeDetail.WaitWallTimeMs)
		logStr += fmt.Sprintf(" kv_read_ms:%d", timeDetail.KvReadWallTimeMs)
		if timeDetail.ProcessWallTimeMs <= minLogKVProcessTime {
			logStr = strings.Replace(logStr, "TIME_COP_PROCESS", "TIME_COP_WAIT", 1)
		}
	}

	if detailV2 != nil && detailV2.ScanDetailV2 != nil {
		logStr += fmt.Sprintf(" processed_versions:%d", detailV2.ScanDetailV2.ProcessedVersions)
		logStr += fmt.Sprintf(" total_versions:%d", detailV2.ScanDetailV2.TotalVersions)
		logStr += fmt.Sprintf(" rocksdb_delete_skipped_count:%d", detailV2.ScanDetailV2.RocksdbDeleteSkippedCount)
		logStr += fmt.Sprintf(" rocksdb_key_skipped_count:%d", detailV2.ScanDetailV2.RocksdbKeySkippedCount)
		logStr += fmt.Sprintf(" rocksdb_cache_hit_count:%d", detailV2.ScanDetailV2.RocksdbBlockCacheHitCount)
		logStr += fmt.Sprintf(" rocksdb_read_count:%d", detailV2.ScanDetailV2.RocksdbBlockReadCount)
		logStr += fmt.Sprintf(" rocksdb_read_byte:%d", detailV2.ScanDetailV2.RocksdbBlockReadByte)
	} else if detail != nil && detail.ScanDetail != nil {
		logStr = appendScanDetail(logStr, "write", detail.ScanDetail.Write)
		logStr = appendScanDetail(logStr, "data", detail.ScanDetail.Data)
		logStr = appendScanDetail(logStr, "lock", detail.ScanDetail.Lock)
	}
	logutil.Logger(bo.GetCtx()).Info(logStr)
}

func appendScanDetail(logStr string, columnFamily string, scanInfo *kvrpcpb.ScanInfo) string {
	if scanInfo != nil {
		logStr += fmt.Sprintf(" scan_total_%s:%d", columnFamily, scanInfo.Total)
		logStr += fmt.Sprintf(" scan_processed_%s:%d", columnFamily, scanInfo.Processed)
	}
	return logStr
}

// pagingResponseReadBytes returns the MVCC bytes basis the EMA observes.
// Mirrors client-go's resourcecontrol.MakeResponseInfo so the EMA learns
// the same quantity PD bills against.
func pagingResponseReadBytes(pbResp *coprocessor.Response) uint64 {
	if pbResp == nil {
		return 0
	}
	if scanDetail := pbResp.GetExecDetailsV2().GetScanDetailV2(); scanDetail != nil {
		if clientgoconfig.NextGen {
			return max(scanDetail.GetTotalVersionsSize(), scanDetail.GetProcessedVersionsSize())
		}
		return scanDetail.GetProcessedVersionsSize()
	}
	return 0
}

func (worker *copIteratorWorker) handleCopPagingResult(bo *Backoffer, lockHints *requestLockHints, rpcCtx *tikv.RPCContext, resp *copResponse, cacheKey []byte, cacheValue *coprCacheValue, task *copTask, costTime time.Duration) (*copTaskResult, error) {
	result, err := worker.handleCopResponse(bo, lockHints, rpcCtx, resp, cacheKey, cacheValue, task, costTime)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if result != nil && len(result.remains) > 0 {
		// If there is region error or lock error, keep the paging size and retry.
		for _, remainedTask := range result.remains {
			remainedTask.pagingSize = task.pagingSize
		}
		return result, nil
	}
	pagingRange := resp.pbResp.Range
	// only paging requests need to calculate the next ranges
	if pagingRange == nil {
		// The final page has no remaining range; skipping it keeps the EMA slightly conservative.
		// If the storage engine doesn't support paging protocol, it should have return all the region data.
		// So we finish here.
		return result, nil
	}

	if readBytes := pagingResponseReadBytes(resp.pbResp); readBytes > 0 {
		worker.ema.Observe(readBytes, time.Now())
	}

	// calculate next ranges and grow the paging size
	task.ranges = worker.calculateRemain(task.ranges, pagingRange, worker.req.Desc)
	if task.ranges.Len() == 0 {
		return result, nil
	}

	task.pagingSize = paging.GrowPagingSize(task.pagingSize, worker.req.Paging.MaxPagingSize)
	result.remains = []*copTask{task}
	return result, nil
}

// buildExceedsBoundDiagFields builds diagnostic log fields for "Request range exceeds bound" errors.
// Shared between the initial-retry path (retrying without buckets) and the persist-after-retry path
// (skipBuckets=true, bounded retries).
func buildExceedsBoundDiagFields(
	req *kv.Request,
	task *copTask,
	rpcCtx *tikv.RPCContext,
	regionCache *RegionCache,
	bo *Backoffer,
	otherErr string,
	latestBucketsVer uint64,
) []zap.Field {
	fields := []zap.Field{
		zap.Uint64("connID", req.ConnID),
		zap.String("connAlias", req.ConnAlias),
		zap.Uint64("txnStartTS", req.StartTs),
		zap.Uint64("regionID", task.region.GetID()),
		zap.Uint64("regionVer", task.region.GetVer()),
		zap.Uint64("regionConfVer", task.region.GetConfVer()),
		zap.Uint64("bucketsVer", task.bucketsVer),
		zap.Uint64("latestBucketsVer", latestBucketsVer),
		zap.String("storeType", task.storeType.Name()),
		zap.String("peerAddr", task.storeAddr),
		zap.Bool("skipBuckets", task.skipBuckets),
		zap.Int("exceedsBoundRetry", task.exceedsBoundRetry),
		zap.Int("maxExceedsBoundRetries", maxExceedsBoundRetries),
		zap.Int("rangeCount", task.ranges.Len()),
		zap.Any("rangeIssues", rangeIssuesForKeyRanges(task.ranges)),
		zap.String("error", otherErr),
	}

	if task.ranges.Len() > 0 {
		minStart, maxEnd := minStartAndMaxEndKeyOfKeyRanges(task.ranges)
		first := task.ranges.At(0)
		last := task.ranges.At(task.ranges.Len() - 1)
		fields = append(fields,
			keyField("minRangeStartKey", minStart),
			keyField("maxRangeEndKey", maxEnd),
			keyField("firstRangeStartKey", first.StartKey),
			keyField("firstRangeEndKey", first.EndKey),
			keyField("lastRangeStartKey", last.StartKey),
			keyField("lastRangeEndKey", last.EndKey),
		)
	}
	if len(task.buildLocStartKey) > 0 || len(task.buildLocEndKey) > 0 {
		fields = append(fields,
			keyField("buildLocationStartKey", task.buildLocStartKey),
			keyField("buildLocationEndKey", task.buildLocEndKey),
		)
	}

	var cachedStart, cachedEnd []byte
	var diagStart []byte
	if rpcCtx != nil && rpcCtx.Meta != nil {
		cachedStart = rpcCtx.Meta.GetStartKey()
		cachedEnd = rpcCtx.Meta.GetEndKey()
		fields = append(fields,
			keyField("cachedRegionStartKey", cachedStart),
			keyField("cachedRegionEndKey", cachedEnd),
		)
		badIdx, badRange, badReason := firstOutOfBoundKeyRangeInLocation(task.ranges, cachedStart, cachedEnd)
		if badIdx >= 0 {
			diagStart = badRange.StartKey
			fields = append(fields,
				zap.Int("outOfBoundRangeIndex", badIdx),
				zap.String("outOfBoundReason", badReason),
				keyField("outOfBoundRangeStartKey", badRange.StartKey),
				keyField("outOfBoundRangeEndKey", badRange.EndKey),
			)
		}
		if len(task.buildLocStartKey) > 0 || len(task.buildLocEndKey) > 0 {
			fields = append(fields,
				zap.Bool("buildBoundaryChangedVsCached",
					!bytes.Equal(task.buildLocStartKey, cachedStart) || !bytes.Equal(task.buildLocEndKey, cachedEnd)),
			)
		}
	} else {
		fields = append(fields, zap.Bool("cachedRegionMetaMissing", true))
	}
	if len(diagStart) == 0 && task.ranges.Len() > 0 {
		diagStart = task.ranges.At(0).StartKey
	}
	if len(diagStart) > 0 {
		cacheLoc := regionCache.TryLocateKey(diagStart)
		if cacheLoc == nil {
			fields = append(fields,
				keyField("diagStartKey", diagStart),
				zap.Bool("cacheLocateByDiagStartMissing", true),
			)
		} else {
			fields = append(fields,
				keyField("diagStartKey", diagStart),
				formatKeyLocation("cacheLocateByDiagStart", cacheLoc),
			)
		}
	}

	// Best-effort: query PD directly to compare region boundaries with cached info.
	pdLoc, pdErr := regionCache.LocateRegionByIDFromPD(bo.TiKVBackoffer(), task.region.GetID())
	if pdErr != nil {
		fields = append(fields, zap.Error(pdErr))
	} else {
		fields = append(fields,
			zap.Uint64("pdRegionVer", pdLoc.Region.GetVer()),
			zap.Uint64("pdRegionConfVer", pdLoc.Region.GetConfVer()),
			keyField("pdRegionStartKey", pdLoc.StartKey),
			keyField("pdRegionEndKey", pdLoc.EndKey),
		)
		if cachedStart != nil || cachedEnd != nil {
			fields = append(fields,
				zap.Bool("pdEpochChanged", pdLoc.Region.GetVer() != task.region.GetVer() || pdLoc.Region.GetConfVer() != task.region.GetConfVer()),
				zap.Bool("pdBoundaryChanged", !bytes.Equal(pdLoc.StartKey, cachedStart) || !bytes.Equal(pdLoc.EndKey, cachedEnd)),
			)
		}
		if len(task.buildLocStartKey) > 0 || len(task.buildLocEndKey) > 0 {
			fields = append(fields,
				zap.Bool("buildBoundaryChangedVsPD",
					!bytes.Equal(task.buildLocStartKey, pdLoc.StartKey) || !bytes.Equal(task.buildLocEndKey, pdLoc.EndKey)),
			)
		}
	}

	fields = append(fields,
		formatRanges(task.ranges),
		zap.Stack("stack"))
	return fields
}

// canRebuildWholeStoreBatch identifies client-go's synthetic pre-dispatch error.
// A non-nil RPC context or any result means a child may have succeeded, so the
// response must be reconciled task by task instead of rebuilt wholesale.
func (worker *copIteratorWorker) canRebuildWholeStoreBatch(rpcCtx *tikv.RPCContext, resp *coprocessor.Response, task *copTask) bool {
	if rpcCtx != nil || !worker.req.AllowBatchTaskDataMerge || len(task.batchTaskList) == 0 {
		return false
	}
	if !clientretry.IsFakeRegionError(resp.GetRegionError()) {
		return false
	}
	return len(resp.Data) == 0 && len(resp.GetBatchResponses()) == 0
}

// handleCopResponse checks coprocessor Response for region split and lock,
// returns more tasks when that happens, or handles the response if no error.
// if we're handling coprocessor paging response, lastRange is the range of last
// successful response, otherwise it's nil.
func (worker *copIteratorWorker) handleCopResponse(bo *Backoffer, lockHints *requestLockHints, rpcCtx *tikv.RPCContext, resp *copResponse, cacheKey []byte, cacheValue *coprCacheValue, task *copTask, costTime time.Duration) (*copTaskResult, error) {
	if ver := resp.pbResp.GetLatestBucketsVersion(); task.bucketsVer < ver {
		worker.store.GetRegionCache().UpdateBucketsIfNeeded(task.region, task.bucketsVer, ver)
	}
	if regionErr := getRegionError(bo.GetCtx(), resp.pbResp); regionErr != nil {
		if rpcCtx != nil && task.storeType == kv.TiDB {
			resp.err = errors.Errorf("error: %v", regionErr)
			worker.checkRespOOM(resp)
			return &copTaskResult{resp: resp}, nil
		}
		errStr := fmt.Sprintf("region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s, error:%s",
			task.region.GetID(), task.region.GetVer(), task.storeType.Name(), task.storeAddr, redact.RegionError(regionErr))
		if err := bo.Backoff(tikv.BoRegionMiss(), errors.New(errStr)); err != nil {
			return nil, errors.Trace(err)
		}
		if worker.canRebuildWholeStoreBatch(rpcCtx, resp.pbResp, task) {
			return worker.rebuildStoreBatchAfterRegionCacheMiss(bo, task)
		}
		// We may meet RegionError at the first packet, but not during visiting the stream.
		remains, err := buildCopTasks(bo, task.ranges, &buildCopTaskOpt{
			req:                         worker.req,
			cache:                       worker.store.GetRegionCache(),
			respChan:                    false,
			eventCb:                     task.eventCb,
			ignoreTiKVClientReadTimeout: true,
		})
		if err != nil {
			return nil, err
		}
		return worker.handleBatchRemainsOnErr(bo, lockHints, rpcCtx, remains, resp.pbResp, task)
	}
	if lockErr := resp.pbResp.GetLocked(); lockErr != nil {
		if err := worker.handleLockErr(bo, lockHints, lockErr, task); err != nil {
			return nil, err
		}
		task.meetLockFallback = true
		return worker.handleBatchRemainsOnErr(bo, lockHints, rpcCtx, []*copTask{task}, resp.pbResp, task)
	}
	if otherErr := resp.pbResp.GetOtherError(); otherErr != "" {
		return worker.handleCopOtherError(bo, lockHints, rpcCtx, resp, task, otherErr)
	}
	resp.keysRead = processedKeysOf(resp.pbResp.ExecDetailsV2)
	// When the request is using paging API, the `Range` is not nil.
	if resp.pbResp.Range != nil {
		resp.startKey = resp.pbResp.Range.Start
	} else if task.ranges != nil && task.ranges.Len() > 0 {
		resp.startKey = task.ranges.At(0).StartKey
	}
	if err := worker.handleCollectExecutionInfo(bo, rpcCtx, resp); err != nil {
		return nil, err
	}
	resp.respTime = costTime

	if err := worker.handleCopCache(task, resp, cacheKey, cacheValue); err != nil {
		return nil, err
	}

	worker.checkRespOOM(resp)
	result := &copTaskResult{resp: resp}
	batchRespList, batchRemainTasks, err := worker.handleBatchCopResponse(bo, lockHints, rpcCtx, resp.pbResp, task.batchTaskList)
	if err != nil {
		return result, err
	}
	result.batchRespList = batchRespList
	result.remains = batchRemainTasks
	return result, nil
}

// Keep cold "other error" diagnostics and retry handling out of handleCopResponse's hot stack frame.
//
//go:noinline
func (worker *copIteratorWorker) handleCopOtherError(
	bo *Backoffer,
	lockHints *requestLockHints,
	rpcCtx *tikv.RPCContext,
	resp *copResponse,
	task *copTask,
	otherErr string,
) (*copTaskResult, error) {
	err := errors.Errorf("other error: %s", otherErr)

	// Handle "Request range exceeds bound" error from TiKV.
	// This can happen when bucket metadata is stale and causes TiDB to send
	// ranges outside the region boundary. Invalidate cache and retry.
	// From a TiDB server, this text means that its own read from TiKV failed. Do not retry here, because
	// the rebuilt tasks would go to all TiDB servers, not only to that one.
	if task.storeType != kv.TiDB && strings.Contains(otherErr, "Request range exceeds bound") {
		// If this task was already built without bucket splitting and still got this error,
		// the problem isn't stale bucket metadata. We use bounded self-healing retries first,
		// then fail when retry budget is exhausted.
		if task.skipBuckets {
			fields := buildExceedsBoundDiagFields(worker.req, task, rpcCtx, worker.store.GetRegionCache(), bo, otherErr, resp.pbResp.GetLatestBucketsVersion())
			logutil.Logger(bo.GetCtx()).Error("Request range exceeds bound persists after bucket-less retry", fields...)
			if task.exceedsBoundRetry >= maxExceedsBoundRetries {
				return nil, errors.Errorf(
					"request range exceeds bound persists after bucket-less retry and exceeded retry budget, "+
						"region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s, retry:%d/%d, error:%s",
					task.region.GetID(), task.region.GetVer(), task.storeType.Name(), task.storeAddr,
					task.exceedsBoundRetry, maxExceedsBoundRetries, otherErr)
			}

			logutil.Logger(bo.GetCtx()).Warn("Retrying persists-after-skipBuckets request range exceeds bound",
				zap.Uint64("connID", worker.req.ConnID),
				zap.String("connAlias", worker.req.ConnAlias),
				zap.Uint64("txnStartTS", worker.req.StartTs),
				zap.Uint64("regionID", task.region.GetID()),
				zap.Uint64("regionVer", task.region.GetVer()),
				zap.Uint64("regionConfVer", task.region.GetConfVer()),
				zap.Int("retry", task.exceedsBoundRetry+1),
				zap.Int("maxRetry", maxExceedsBoundRetries))

			// Self-healing retry: invalidate and rebuild in skip-buckets mode.
			worker.store.GetRegionCache().InvalidateCachedRegion(task.region)
			errStr := fmt.Sprintf("Request range exceeds bound persists after bucket-less retry: region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s, retry:%d/%d, error:%s",
				task.region.GetID(), task.region.GetVer(), task.storeType.Name(), task.storeAddr,
				task.exceedsBoundRetry+1, maxExceedsBoundRetries, otherErr)
			if err := bo.Backoff(tikv.BoRegionMiss(), errors.New(errStr)); err != nil {
				return nil, errors.Trace(err)
			}
			remains, err := buildCopTasks(bo, task.ranges, &buildCopTaskOpt{
				req:                         worker.req,
				cache:                       worker.store.GetRegionCache(),
				respChan:                    false,
				eventCb:                     task.eventCb,
				ignoreTiKVClientReadTimeout: true,
				skipBuckets:                 true,
				exceedsBoundRetry:           task.exceedsBoundRetry + 1,
			})
			if err != nil {
				return nil, err
			}
			return worker.handleBatchRemainsOnErr(bo, lockHints, rpcCtx, remains, resp.pbResp, task)
		}

		// Important: log enough context here even if the retry succeeds, so we can
		// still diagnose the root cause in production.
		fields := buildExceedsBoundDiagFields(worker.req, task, rpcCtx, worker.store.GetRegionCache(), bo, otherErr, resp.pbResp.GetLatestBucketsVersion())
		logutil.Logger(bo.GetCtx()).Warn("Request range exceeds bound - invalidating cache and retrying without buckets", fields...)

		// Invalidate the cached region to force refresh from PD
		worker.store.GetRegionCache().InvalidateCachedRegion(task.region)

		// Backoff before retry
		errStr := fmt.Sprintf("Request range exceeds bound: region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s, error:%s",
			task.region.GetID(), task.region.GetVer(), task.storeType.Name(), task.storeAddr, otherErr)
		if err := bo.Backoff(tikv.BoRegionMiss(), errors.New(errStr)); err != nil {
			return nil, errors.Trace(err)
		}

		// Rebuild cop tasks with fresh region info, skipping bucket splitting
		// since buckets are suspected to be the cause of this error.
		// The new tasks will have skipBuckets=true set during construction.
		remains, err := buildCopTasks(bo, task.ranges, &buildCopTaskOpt{
			req:                         worker.req,
			cache:                       worker.store.GetRegionCache(),
			respChan:                    false,
			eventCb:                     task.eventCb,
			ignoreTiKVClientReadTimeout: true,
			skipBuckets:                 true,
			exceedsBoundRetry:           task.exceedsBoundRetry + 1,
		})
		if err != nil {
			return nil, err
		}
		return worker.handleBatchRemainsOnErr(bo, lockHints, rpcCtx, remains, resp.pbResp, task)
	}

	otherErrFields := []zap.Field{
		zap.Uint64("connID", worker.req.ConnID),
		zap.String("connAlias", worker.req.ConnAlias),
		zap.Uint64("txnStartTS", worker.req.StartTs),
		zap.Uint64("regionID", task.region.GetID()),
		zap.Uint64("regionVer", task.region.GetVer()),
		zap.Uint64("regionConfVer", task.region.GetConfVer()),
		zap.Uint64("bucketsVer", task.bucketsVer),
		zap.Uint64("latestBucketsVer", resp.pbResp.GetLatestBucketsVersion()),
		zap.Int("rangeNums", task.ranges.Len()),
		zap.String("storeAddr", task.storeAddr),
		zap.String("error", otherErr),
	}
	if task.ranges.Len() > 0 {
		otherErrFields = append(otherErrFields,
			keyField("firstRangeStartKey", task.ranges.At(0).StartKey),
			keyField("lastRangeEndKey", task.ranges.At(task.ranges.Len()-1).EndKey),
		)
	}
	logutil.Logger(bo.GetCtx()).Warn("other error", otherErrFields...)

	if strings.Contains(err.Error(), "write conflict") {
		return nil, kv.ErrWriteConflict.FastGen("%s", otherErr)
	}
	return nil, errors.Trace(err)
}

func (worker *copIteratorWorker) handleBatchRemainsOnErr(bo *Backoffer, lockHints *requestLockHints, rpcCtx *tikv.RPCContext, remains []*copTask, resp *coprocessor.Response, task *copTask) (*copTaskResult, error) {
	if len(task.batchTaskList) == 0 {
		return &copTaskResult{remains: remains}, nil
	}
	batchedTasks := task.batchTaskList
	task.batchTaskList = nil
	batchRespList, remainTasks, err := worker.handleBatchCopResponse(bo, lockHints, rpcCtx, resp, batchedTasks)
	if err != nil {
		return nil, err
	}
	return &copTaskResult{
		batchRespList: batchRespList,
		remains:       append(remains, remainTasks...),
	}, nil
}

// rebuildStoreBatchAfterRegionCacheMiss must only run when no task was
// dispatched; otherwise rebuilding every range can duplicate successful work.
func (worker *copIteratorWorker) rebuildStoreBatchAfterRegionCacheMiss(bo *Backoffer, task *copTask) (*copTaskResult, error) {
	ranges := task.ranges.ToRanges()
	for _, child := range task.batchTaskList {
		ranges = append(ranges, child.task.ranges.ToRanges()...)
	}
	// batchTaskList is a map, so collecting children loses key order. Sort here
	// rather than relying on buildCopTasks' repair path, which logs non-monotonic
	// input as an error.
	slices.SortFunc(ranges, func(a, b kv.KeyRange) int {
		if cmp := bytes.Compare(a.StartKey, b.StartKey); cmp != 0 {
			return cmp
		}
		return bytes.Compare(a.EndKey, b.EndKey)
	})

	// BuildCopIterator cleared StoreBatchSize on the shared request so ordinary
	// retries stay flat. Restore it on a copy; mutating the shared request would
	// accidentally enable batching for unrelated retries.
	req := *worker.req
	req.StoreBatchSize = len(task.batchTaskList)
	remains, err := buildCopTasks(bo, NewKeyRanges(ranges), &buildCopTaskOpt{
		req:                         &req,
		cache:                       worker.store.GetRegionCache(),
		respChan:                    false,
		eventCb:                     task.eventCb,
		ignoreTiKVClientReadTimeout: true,
	})
	if err != nil {
		return nil, err
	}
	return &copTaskResult{remains: remains}, nil
}

func regionErrorDumpTriggerCheck(config *traceevent.DumpTriggerConfig) bool {
	return config.Event.Type == "region_error"
}

func getRegionError(ctx context.Context, resp interface{ GetRegionError() *errorpb.Error }) *errorpb.Error {
	err := resp.GetRegionError()
	if err != nil {
		traceevent.CheckFlightRecorderDumpTrigger(ctx, "dump_trigger.suspicious_event", regionErrorDumpTriggerCheck)
		return err
	}
	return nil
}

// handle the batched cop response.
// tasks will be changed, so the input tasks should not be used after calling this function.
func (worker *copIteratorWorker) handleBatchCopResponse(bo *Backoffer, lockHints *requestLockHints, rpcCtx *tikv.RPCContext, resp *coprocessor.Response,
	tasks map[uint64]*batchedCopTask) (batchRespList []*copResponse, remainTasks []*copTask, err error) {
	if len(tasks) == 0 {
		return nil, nil, nil
	}
	batchedNum := len(tasks)
	// A failed input task can be rebuilt into multiple retry tasks. Count the
	// original fallback once so retry fan-out cannot make the successful count
	// negative before conversion to uint64.
	fallbackNum := 0
	busyThresholdFallback := false
	defer func() {
		if err != nil {
			return
		}
		if !busyThresholdFallback {
			worker.storeBatchedNum.Add(uint64(batchedNum - fallbackNum))
			worker.storeBatchedFallbackNum.Add(uint64(fallbackNum))
		}
	}()
	appendRemainTasks := func(tasks ...*copTask) {
		if remainTasks == nil {
			// allocate size of remain length
			remainTasks = make([]*copTask, 0, len(tasks))
		}
		remainTasks = append(remainTasks, tasks...)
	}
	// need Addr for recording details.
	var dummyRPCCtx *tikv.RPCContext
	if rpcCtx != nil {
		dummyRPCCtx = &tikv.RPCContext{
			Addr: rpcCtx.Addr,
		}
	}
	batchResps := resp.GetBatchResponses()
	batchRespList = make([]*copResponse, 0, len(batchResps))
	for _, batchResp := range batchResps {
		taskID := batchResp.GetTaskId()
		batchedTask, ok := tasks[taskID]
		if !ok {
			return batchRespList, nil, errors.Errorf("task id %d not found", batchResp.GetTaskId())
		}
		delete(tasks, taskID)
		resp := &copResponse{
			pbResp: &coprocessor.Response{
				Data:          batchResp.Data,
				ExecDetailsV2: batchResp.ExecDetailsV2,
			},
		}
		if batchResp.GetDataMergedIntoResponse() {
			// A merge acknowledgement has no child payload: its data is in the main
			// response. Retain the child's execution details without emitting an empty
			// response to the result consumer.
			if err := worker.handleCollectExecutionInfo(bo, dummyRPCCtx, resp); err != nil {
				return batchRespList, nil, err
			}
			worker.stats.append(resp.detail)
			continue
		}
		task := batchedTask.task
		failpoint.Inject("batchCopRegionError", func() {
			batchResp.RegionError = &errorpb.Error{}
		})
		if regionErr := getRegionError(bo.GetCtx(), batchResp); regionErr != nil {
			remains, err := worker.handleBatchCopRegionError(bo, task, regionErr)
			if err != nil {
				return batchRespList, nil, err
			}
			fallbackNum++
			appendRemainTasks(remains...)
			continue
		}
		//TODO: handle locks in batch
		if lockErr := batchResp.GetLocked(); lockErr != nil {
			if err := worker.handleLockErr(bo, lockHints, lockErr, task); err != nil {
				return batchRespList, nil, err
			}
			task.meetLockFallback = true
			fallbackNum++
			appendRemainTasks(task)
			continue
		}
		if otherErr := batchResp.GetOtherError(); otherErr != "" {
			return batchRespList, nil, worker.handleBatchCopOtherError(bo, task, otherErr)
		}
		if err := worker.handleCollectExecutionInfo(bo, dummyRPCCtx, resp); err != nil {
			return batchRespList, nil, err
		}
		resp.keysRead = processedKeysOf(batchResp.ExecDetailsV2)
		worker.checkRespOOM(resp)
		batchRespList = append(batchRespList, resp)
	}
	for _, t := range tasks {
		task := t.task
		// when the error is generated by client or a load-based server busy,
		// response is empty by design, skip warning for this case.
		if len(batchResps) != 0 {
			coldpath.Run(func() {
				// A rangeless task (e.g. a BroadcastQuery request) has no ranges, so
				// guard At(0)/At(Len-1) to avoid a nil dereference.
				var firstRangeStartKey, lastRangeEndKey []byte
				if task.ranges.Len() > 0 {
					firstRangeStartKey = task.ranges.At(0).StartKey
					lastRangeEndKey = task.ranges.At(task.ranges.Len() - 1).EndKey
				}
				logutil.Logger(bo.GetCtx()).Error("response of batched task missing",
					zap.Uint64("id", task.taskID),
					zap.Uint64("txnStartTS", worker.req.StartTs),
					zap.Uint64("regionID", task.region.GetID()),
					zap.Uint64("regionVer", task.region.GetVer()),
					zap.Uint64("regionConfVer", task.region.GetConfVer()),
					zap.Uint64("bucketsVer", task.bucketsVer),
					zap.Int("rangeNums", task.ranges.Len()),
					keyField("firstRangeStartKey", firstRangeStartKey),
					keyField("lastRangeEndKey", lastRangeEndKey),
					zap.String("storeAddr", task.storeAddr))
			})
		}
		fallbackNum++
		appendRemainTasks(t.task)
	}
	if regionErr := getRegionError(bo.GetCtx(), resp); regionErr != nil && regionErr.ServerIsBusy != nil &&
		regionErr.ServerIsBusy.EstimatedWaitMs > 0 && len(remainTasks) != 0 {
		if len(batchResps) != 0 {
			return batchRespList, nil, errors.New("store batched coprocessor with server is busy error shouldn't contain responses")
		}
		busyThresholdFallback = true
		remainTasks, err = worker.rebuildBatchTasksForFollowerFallback(bo, remainTasks)
		if err != nil {
			return batchRespList, nil, err
		}
	}
	return batchRespList, remainTasks, nil
}

// Keep cold batched region-error backoff and task rebuilding out of handleBatchCopResponse's hot stack frame.
//
//go:noinline
func (worker *copIteratorWorker) handleBatchCopRegionError(bo *Backoffer, task *copTask, regionErr *errorpb.Error) ([]*copTask, error) {
	worker.handleBatchBucketVersionNotMatch(bo, task, regionErr)
	errStr := fmt.Sprintf("region_id:%v, region_ver:%v, store_type:%s, peer_addr:%s, error:%s",
		task.region.GetID(), task.region.GetVer(), task.storeType.Name(), task.storeAddr, redact.RegionError(regionErr))
	if err := bo.Backoff(tikv.BoRegionMiss(), errors.New(errStr)); err != nil {
		return nil, errors.Trace(err)
	}
	return buildCopTasks(bo, task.ranges, &buildCopTaskOpt{
		req:                         worker.req,
		cache:                       worker.store.GetRegionCache(),
		respChan:                    false,
		eventCb:                     task.eventCb,
		ignoreTiKVClientReadTimeout: true,
		skipBuckets:                 task.skipBuckets,
		exceedsBoundRetry:           task.exceedsBoundRetry,
	})
}

// Keep cold batched "other error" logging and error translation out of handleBatchCopResponse's hot stack frame.
//
//go:noinline
func (worker *copIteratorWorker) handleBatchCopOtherError(bo *Backoffer, task *copTask, otherErr string) error {
	err := errors.Errorf("other error: %s", otherErr)

	// A rangeless task (e.g. a BroadcastQuery request) has no ranges, so
	// guard At(0)/At(Len-1) to avoid a nil dereference.
	var firstRangeStartKey, lastRangeEndKey []byte
	if task.ranges.Len() > 0 {
		firstRangeStartKey = task.ranges.At(0).StartKey
		lastRangeEndKey = task.ranges.At(task.ranges.Len() - 1).EndKey
	}

	logutil.Logger(bo.GetCtx()).Warn("other error",
		zap.Uint64("txnStartTS", worker.req.StartTs),
		zap.Uint64("regionID", task.region.GetID()),
		zap.Uint64("regionVer", task.region.GetVer()),
		zap.Uint64("regionConfVer", task.region.GetConfVer()),
		zap.Uint64("bucketsVer", task.bucketsVer),
		// TODO: add bucket version in log
		//zap.Uint64("latestBucketsVer", batchResp.GetLatestBucketsVersion()),
		zap.Int("rangeNums", task.ranges.Len()),
		keyField("firstRangeStartKey", firstRangeStartKey),
		keyField("lastRangeEndKey", lastRangeEndKey),
		zap.String("storeAddr", task.storeAddr),
		zap.Error(err))
	if strings.Contains(err.Error(), "write conflict") {
		return kv.ErrWriteConflict.FastGen("%s", otherErr)
	}
	return errors.Trace(err)
}

// Keep cold follower-fallback batch rebuilding out of handleBatchCopResponse's hot stack frame.
//
//go:noinline
func (worker *copIteratorWorker) rebuildBatchTasksForFollowerFallback(bo *Backoffer, remainTasks []*copTask) ([]*copTask, error) {
	handler := newBatchTaskBuilder(bo, worker.req, worker.store.GetRegionCache(), kv.ReplicaReadFollower)
	for _, task := range remainTasks {
		// do not set busy threshold again.
		task.busyThreshold = 0
		if err := handler.handle(task); err != nil {
			return nil, err
		}
	}
	return handler.build(), nil
}

func (worker *copIteratorWorker) handleBatchBucketVersionNotMatch(bo *Backoffer, task *copTask, regionErr *errorpb.Error) {
	bucketVersionNotMatch := regionErr.GetBucketVersionNotMatch()
	if bucketVersionNotMatch == nil {
		return
	}
	logutil.Logger(bo.GetCtx()).Debug("tikv reports `BucketVersionNotMatch` for batched cop task",
		zap.Uint64("latest bucket version", bucketVersionNotMatch.GetVersion()),
		zap.Uint64("request bucket version", task.bucketsVer),
		zap.Uint64("regionID", task.region.GetID()))
	// client-go decodes API v2 bucket keys before this cache update; otherwise the
	// cache would compare encoded boundaries with decoded task keys. Malformed keys
	// fail response decoding before reaching this point.
	childRPCCtx := &tikv.RPCContext{Region: task.region}
	worker.store.GetRegionCache().OnBucketVersionNotMatch(childRPCCtx, bucketVersionNotMatch.GetVersion(), bucketVersionNotMatch.GetKeys())
}

func (worker *copIteratorWorker) handleLockErr(bo *Backoffer, lockHints *requestLockHints, lockErr *kvrpcpb.LockInfo, task *copTask) error {
	if lockErr == nil {
		return nil
	}
	resolveLockDetail := worker.getLockResolverDetails()
	// Be care that we didn't redact the SQL statement because the log is DEBUG level.
	if task.eventCb != nil {
		task.eventCb(trxevents.WrapCopMeetLock(&trxevents.CopMeetLock{
			LockInfo: lockErr,
		}))
	} else {
		logutil.Logger(bo.GetCtx()).Debug("coprocessor encounters lock",
			zap.Stringer("lock", redact.LockInfo(lockErr)))
	}
	var locks []*txnlock.Lock
	if sharedLocks := lockErr.GetSharedLockInfos(); len(sharedLocks) > 0 {
		locks = make([]*txnlock.Lock, 0, len(sharedLocks))
		for _, l := range sharedLocks {
			locks = append(locks, txnlock.NewLock(l))
		}
	} else {
		locks = []*txnlock.Lock{txnlock.NewLock(lockErr)}
	}
	resolveLocksOpts := txnlock.ResolveLocksOptions{
		CallerStartTS: worker.req.StartTs,
		Locks:         locks,
		Detail:        resolveLockDetail,
	}
	if !lockHints.backedOffForIgnoredLockHint {
		// Cop workers share lock sets that may have changed after this RPC was sent.
		// Pass this request's hints only until the first ignored-hint backoff, so
		// children from one response cannot exhaust the budget before a retry.
		resolveLocksOpts.LockHintsInRequest = txnlock.NewLockHintsInRequest(lockHints.resolved, lockHints.committed)
	}
	resolveLocksRes, err1 := worker.kvclient.ResolveLocksWithOpts(bo.TiKVBackoffer(), resolveLocksOpts)
	err1 = derr.ToTiDBErr(err1)
	if err1 != nil {
		return errors.Trace(err1)
	}
	// A successful resolver call has backed off if any lock matched its hints.
	// Unhinted locks must leave that backoff available for later children.
	for _, lock := range locks {
		_, resolved := resolveLocksOpts.LockHintsInRequest.Resolved[lock.TxnID]
		_, committed := resolveLocksOpts.LockHintsInRequest.Committed[lock.TxnID]
		if resolved || committed {
			lockHints.backedOffForIgnoredLockHint = true
			break
		}
	}
	msBeforeExpired := resolveLocksRes.TTL
	if msBeforeExpired > 0 {
		if err := bo.BackoffWithMaxSleepTxnLockFast(int(msBeforeExpired), errors.New(lockErr.String())); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func (worker *copIteratorWorker) buildCacheKey(task *copTask, copReq *coprocessor.Request) (cacheKey []byte, cacheValue *coprCacheValue) {
	// If there are many ranges, it is very likely to be a TableLookupRequest. They are not worth to cache since
	// computing is not the main cost. Ignore requests with many ranges directly to avoid slowly building the cache key.
	if task.cmdType == tikvrpc.CmdCop && worker.store.coprCache != nil && worker.req.Cacheable && worker.store.coprCache.CheckRequestAdmission(len(copReq.Ranges)) {
		cKey, err := coprCacheBuildKey(copReq)
		if err == nil {
			cacheKey = cKey
			cValue := worker.store.coprCache.Get(cKey)
			copReq.IsCacheEnabled = true

			if cValue != nil && cValue.RegionID == task.region.GetID() && cValue.TimeStamp <= worker.req.StartTs {
				// Append cache version to the request to skip Coprocessor computation if possible
				// when request result is cached
				copReq.CacheIfMatchVersion = cValue.RegionDataVersion
				cacheValue = cValue
			} else {
				copReq.CacheIfMatchVersion = 0
			}
		} else {
			logutil.BgLogger().Warn("Failed to build copr cache key", zap.Error(err))
		}
	}
	return
}

func (worker *copIteratorWorker) handleCopCache(task *copTask, resp *copResponse, cacheKey []byte, cacheValue *coprCacheValue) error {
	if resp.pbResp.IsCacheHit {
		if cacheValue == nil {
			return errors.New("Internal error: received illegal TiKV response")
		}
		copr_metrics.CoprCacheCounterHit.Add(1)
		// Cache hit and is valid: use cached data as response data and we don't update the cache.
		data := slices.Clone(cacheValue.Data)
		resp.pbResp.Data = data
		// Charge the keys the cached response read.
		resp.keysRead = cacheValue.KeysRead
		if worker.req.Paging.Enable || worker.req.Paging.PagingSizeBytes > 0 {
			var start, end []byte
			if cacheValue.PageStart != nil {
				start = slices.Clone(cacheValue.PageStart)
			}
			if cacheValue.PageEnd != nil {
				end = slices.Clone(cacheValue.PageEnd)
			}
			// When paging protocol is used, the response key range is part of the cache data.
			if start != nil || end != nil {
				resp.pbResp.Range = &coprocessor.KeyRange{
					Start: start,
					End:   end,
				}
			} else {
				resp.pbResp.Range = nil
			}
		}
		// `worker.enableCollectExecutionInfo` is loaded from the instance's config. Because it's not related to the request,
		// the cache key can be same when `worker.enableCollectExecutionInfo` is true or false.
		// When `worker.enableCollectExecutionInfo` is false, the `resp.detail` is nil, and hit cache is still possible.
		// Check `resp.detail` to avoid panic.
		// Details: https://github.com/pingcap/tidb/issues/48212
		if resp.detail != nil {
			resp.detail.CoprCacheHit = true
		}
		return nil
	}
	copr_metrics.CoprCacheCounterMiss.Add(1)
	// Cache not hit or cache hit but not valid: update the cache if the response can be cached.
	if cacheKey != nil && resp.pbResp.CanBeCached && resp.pbResp.CacheLastVersion > 0 {
		if resp.detail != nil {
			if worker.store.coprCache.CheckResponseAdmission(resp.pbResp.Data.Size(), resp.detail.TimeDetail.ProcessTime, task.pagingTaskIdx) {
				data := slices.Clone(resp.pbResp.Data)

				newCacheValue := coprCacheValue{
					Data:              data,
					TimeStamp:         worker.req.StartTs,
					RegionID:          task.region.GetID(),
					RegionDataVersion: resp.pbResp.CacheLastVersion,
					KeysRead:          processedKeysOf(resp.pbResp.ExecDetailsV2),
				}
				// When paging protocol is used, the response key range is part of the cache data.
				if r := resp.pbResp.GetRange(); r != nil {
					newCacheValue.PageStart = slices.Clone(r.GetStart())
					newCacheValue.PageEnd = slices.Clone(r.GetEnd())
				}
				worker.store.coprCache.Set(cacheKey, &newCacheValue)
			}
		}
	}
	return nil
}

func (worker *copIteratorWorker) getLockResolverDetails() *util.ResolveLockDetail {
	if worker.stats == nil {
		return nil
	}
	return &util.ResolveLockDetail{}
}

func (worker *copIteratorWorker) handleCollectExecutionInfo(bo *Backoffer, rpcCtx *tikv.RPCContext, resp *copResponse) error {
	if worker.stats != nil {
		worker.collectCopRuntimeStats(bo, rpcCtx, resp)
	} else if _, ok := worker.req.RunawayChecker.(resourcegroup.WriteRunawayChecker); !ok {
		// Preserve the legacy read path when execution statistics are off.
		return nil
	}
	if checker := worker.req.RunawayChecker; checker != nil {
		// Charge each response once, even when execution statistics are disabled.
		var keys int64
		if details := resp.pbResp.ExecDetailsV2; details != nil {
			keys = int64(processedKeysOf(details))
		} else {
			keys = resp.pbResp.GetExecDetails().GetScanDetail().GetWrite().GetProcessed()
		}
		ruDetail, _ := bo.GetCtx().Value(util.RUDetailsCtxKey).(*util.RUDetails)
		return checker.CheckThresholds(ruDetail, keys, nil)
	}
	return nil
}

func (worker *copIteratorWorker) collectCopRuntimeStats(bo *Backoffer, rpcCtx *tikv.RPCContext, resp *copResponse) {
	failpoint.Inject("disable-collect-execution", func(val failpoint.Value) {
		if val.(bool) {
			panic("shouldn't reachable")
		}
	})
	if resp.detail == nil {
		resp.detail = new(CopRuntimeStats)
		resp.detail.ScanDetail = &util.ScanDetail{}
	}
	copStats := resp.detail
	worker.collectKVClientRuntimeStats(copStats, bo, rpcCtx)
	if pbDetails := resp.pbResp.ExecDetailsV2; pbDetails != nil {
		// Take values in `ExecDetailsV2` first.
		if pbDetails.TimeDetail != nil || pbDetails.TimeDetailV2 != nil {
			copStats.TimeDetail.MergeFromTimeDetail(pbDetails.TimeDetailV2, pbDetails.TimeDetail)
		}
		if scanDetailV2 := pbDetails.ScanDetailV2; scanDetailV2 != nil {
			copStats.ScanDetail.MergeFromScanDetailV2(scanDetailV2)
		}
		if readPoolTaskDetails := pbDetails.GetReadPoolTaskDetails(); readPoolTaskDetails != nil {
			if copStats.ReadPoolTaskDetails == nil {
				copStats.ReadPoolTaskDetails = &util.PoolTaskDetails{}
			}
			copStats.ReadPoolTaskDetails.MergeFromPB(readPoolTaskDetails)
		}
	} else if pbDetails := resp.pbResp.ExecDetails; pbDetails != nil {
		if timeDetail := pbDetails.TimeDetail; timeDetail != nil {
			copStats.TimeDetail.MergeFromTimeDetail(nil, timeDetail)
		}
		if scanDetail := pbDetails.ScanDetail; scanDetail != nil {
			if scanDetail.Write != nil {
				copStats.ScanDetail.ProcessedKeys = scanDetail.Write.Processed
				copStats.ScanDetail.TotalKeys = scanDetail.Write.Total
			}
		}
	}
}

func (worker *copIteratorWorker) collectKVClientRuntimeStats(copStats *CopRuntimeStats, bo *Backoffer, rpcCtx *tikv.RPCContext) {
	if rpcCtx != nil {
		copStats.CalleeAddress = rpcCtx.Addr
	}
	if worker.kvclient.Stats == nil {
		return
	}
	defer func() {
		worker.kvclient.Stats = nil
	}()
	copStats.ReqStats = worker.kvclient.Stats
	backoffTimes := bo.GetBackoffTimes()
	if len(backoffTimes) > 0 {
		copStats.BackoffTime = time.Duration(bo.GetTotalSleep()) * time.Millisecond
		copStats.BackoffSleep = make(map[string]time.Duration, len(backoffTimes))
		copStats.BackoffTimes = make(map[string]int, len(backoffTimes))
		for backoff := range backoffTimes {
			copStats.BackoffTimes[backoff] = backoffTimes[backoff]
			copStats.BackoffSleep[backoff] = time.Duration(bo.GetBackoffSleepMS()[backoff]) * time.Millisecond
		}
	}
}

func (worker *copIteratorWorker) collectUnconsumedCopRuntimeStats(bo *Backoffer, rpcCtx *tikv.RPCContext) {
	if worker.kvclient.Stats != nil && worker.stats != nil {
		copStats := &CopRuntimeStats{}
		worker.collectKVClientRuntimeStats(copStats, bo, rpcCtx)
		worker.stats.append(copStats)
	}
}

// LimiterWaitStats contains aggregated blocking wait statistics for the
// coprocessor request limiter.
type LimiterWaitStats struct {
	TotalTime time.Duration
	MaxTime   time.Duration
}

// Record adds one blocking limiter wait.
func (s *LimiterWaitStats) Record(waitTime time.Duration) {
	s.TotalTime += waitTime
	if waitTime > s.MaxTime {
		s.MaxTime = waitTime
	}
}

// Merge aggregates another limiter wait statistics value.
func (s *LimiterWaitStats) Merge(other LimiterWaitStats) {
	s.TotalTime += other.TotalTime
	if other.MaxTime > s.MaxTime {
		s.MaxTime = other.MaxTime
	}
}

// IsZero reports whether no blocking limiter wait was recorded.
func (s LimiterWaitStats) IsZero() bool {
	return s.TotalTime == 0
}

// CopRuntimeStats contains execution detail information.
type CopRuntimeStats struct {
	execdetails.CopExecDetails
	ReqStats            *tikv.RegionRequestRuntimeStats
	ReadPoolTaskDetails *util.PoolTaskDetails

	CoprCacheHit bool
}

type copIteratorRuntimeStats struct {
	sync.Mutex
	stats       []*CopRuntimeStats
	limiterWait LimiterWaitStats
}

func (s *copIteratorRuntimeStats) recordLimiterWait(waitTime time.Duration) {
	if s == nil {
		return
	}
	s.Lock()
	s.limiterWait.Record(waitTime)
	s.Unlock()
}

func (s *copIteratorRuntimeStats) getLimiterWait() LimiterWaitStats {
	if s == nil {
		return LimiterWaitStats{}
	}
	s.Lock()
	stats := s.limiterWait
	s.Unlock()
	return stats
}

func (s *copIteratorRuntimeStats) append(copStats *CopRuntimeStats) {
	// The receiver and copStats are nil when the iterator was built without
	// EnableCollectExecutionInfo, which leaves worker.stats and resp.detail
	// unset. That happens when tidb_enable_collect_execution_info is off, and
	// always for requests that never enable it, such as Analyze and Checksum.
	if s == nil || copStats == nil {
		return
	}
	s.Lock()
	s.stats = append(s.stats, copStats)
	s.Unlock()
}

func (worker *copIteratorWorker) handleTiDBSendReqErr(err error, task *copTask) (*copTaskResult, error) {
	// KILL needs an acknowledgement from the target, even when there are no rows.
	if worker.req.Tp == kv.ReqTypeTiDBKill {
		return nil, err
	}
	errCode := errno.ErrUnknown
	errMsg := err.Error()
	if terror.ErrorEqual(err, derr.ErrTiKVServerTimeout) {
		errCode = errno.ErrTiKVServerTimeout
		errMsg = "TiDB server timeout, address is " + task.storeAddr
	}
	if terror.ErrorEqual(err, derr.ErrTiFlashServerTimeout) {
		errCode = errno.ErrTiFlashServerTimeout
		errMsg = "TiDB server timeout, address is " + task.storeAddr
	}
	selResp := tipb.SelectResponse{
		Warnings: []*tipb.Error{
			{
				Code: int32(errCode),
				Msg:  errMsg,
			},
		},
	}
	data, err := proto.Marshal(&selResp)
	if err != nil {
		return nil, errors.Trace(err)
	}
	resp := &copResponse{
		pbResp: &coprocessor.Response{
			Data: data,
		},
		detail: &CopRuntimeStats{},
	}
	worker.checkRespOOM(resp)
	return &copTaskResult{resp: resp}, nil
}

// calculateRetry splits the input ranges into two, and take one of them according to desc flag.
// It's used in paging API, to calculate which range is consumed and what needs to be retry.
// For example:
// ranges: [r1 --> r2) [r3 --> r4)
// split:      [s1   -->   s2)
// In normal scan order, all data before s1 is consumed, so the retry ranges should be [s1 --> r2) [r3 --> r4)
// In reverse scan order, all data after s2 is consumed, so the retry ranges should be [r1 --> r2) [r3 --> s2)
func (worker *copIteratorWorker) calculateRetry(ranges *KeyRanges, split *coprocessor.KeyRange, desc bool) *KeyRanges {
	if split == nil {
		return ranges
	}
	if desc {
		left, _ := ranges.Split(split.End)
		return left
	}
	_, right := ranges.Split(split.Start)
	return right
}

// calculateRemain calculates the remain ranges to be processed, it's used in paging API.
// For example:
// ranges: [r1 --> r2) [r3 --> r4)
// split:      [s1   -->   s2)
// In normal scan order, all data before s2 is consumed, so the remained ranges should be [s2 --> r4)
// In reverse scan order, all data after s1 is consumed, so the remained ranges should be [r1 --> s1)
func (worker *copIteratorWorker) calculateRemain(ranges *KeyRanges, split *coprocessor.KeyRange, desc bool) *KeyRanges {
	if split == nil {
		return ranges
	}
	if desc {
		left, _ := ranges.Split(split.Start)
		return left
	}
	_, right := ranges.Split(split.End)
	return right
}

// finished checks the flags and finished channel, it tells whether the worker is finished.
func (worker *copIteratorWorker) finished() bool {
	if worker.vars != nil && worker.vars.Killed != nil {
		killed := atomic.LoadUint32(worker.vars.Killed)
		if killed != 0 {
			logutil.BgLogger().Info(
				"a killed signal is received in copIteratorWorker",
				zap.Uint32("signal", killed),
			)
			return true
		}
	}
	select {
	case <-worker.finishCh:
		return true
	default:
		return false
	}
}

func (it *copIterator) Close() error {
	if atomic.CompareAndSwapUint32(&it.closed, 0, 1) {
		close(it.finishCh)
	}
	it.rpcCancel.CancelAll()
	it.actionOnExceed.close()
	it.wg.Wait()
	return nil
}

// copErrorResponse returns error when calling Next()
type copErrorResponse struct{ error }

func (it copErrorResponse) Next(ctx context.Context) (kv.ResultSubset, error) {
	return nil, it.error
}

func (it copErrorResponse) Close() error {
	return nil
}

// rateLimitAction an OOM Action which is used to control the token if OOM triggered. The token number should be
// set on initial. Each time the Action is triggered, one token would be destroyed. If the count of the token is less
// than 2, the action would be delegated to the fallback action.
type rateLimitAction struct {
	memory.BaseOOMAction
	// enabled indicates whether the rateLimitAction is permitted to Action. 1 means permitted, 0 denied.
	enabled uint32
	// totalTokenNum indicates the total token at initial
	totalTokenNum uint
	cond          struct {
		sync.Mutex
		// exceeded indicates whether have encountered OOM situation.
		exceeded bool
		// remainingTokenNum indicates the count of tokens which still exists
		remainingTokenNum uint
		once              sync.Once
		// triggerCountForTest indicates the total count of the rateLimitAction's Action being executed
		triggerCountForTest uint
	}
}

func newRateLimitAction(totalTokenNumber uint) *rateLimitAction {
	return &rateLimitAction{
		totalTokenNum: totalTokenNumber,
		cond: struct {
			sync.Mutex
			exceeded            bool
			remainingTokenNum   uint
			once                sync.Once
			triggerCountForTest uint
		}{
			Mutex:             sync.Mutex{},
			exceeded:          false,
			remainingTokenNum: totalTokenNumber,
			once:              sync.Once{},
		},
	}
}

// Action implements ActionOnExceed.Action
func (e *rateLimitAction) Action(t *memory.Tracker) {
	if !e.isEnabled() {
		if fallback := e.GetFallback(); fallback != nil {
			fallback.Action(t)
		}
		return
	}
	e.conditionLock()
	defer e.conditionUnlock()
	e.cond.once.Do(func() {
		if e.cond.remainingTokenNum < 2 {
			e.setEnabled(false)
			logutil.BgLogger().Info("memory exceeds quota, rateLimitAction delegate to fallback action",
				zap.Uint("total token count", e.totalTokenNum))
			if fallback := e.GetFallback(); fallback != nil {
				fallback.Action(t)
			}
			return
		}
		failpoint.Inject("testRateLimitActionMockConsumeAndAssert", func(val failpoint.Value) {
			if val.(bool) {
				if e.cond.triggerCountForTest+e.cond.remainingTokenNum != e.totalTokenNum {
					panic("triggerCount + remainingTokenNum not equal to totalTokenNum")
				}
			}
		})
		logutil.BgLogger().Info("memory exceeds quota, destroy one token now.",
			zap.Int64("consumed", t.BytesConsumed()),
			zap.Int64("quota", t.GetBytesLimit()),
			zap.Uint("total token count", e.totalTokenNum),
			zap.Uint("remaining token count", e.cond.remainingTokenNum))
		e.cond.exceeded = true
		e.cond.triggerCountForTest++
	})
}

// GetPriority get the priority of the Action.
func (e *rateLimitAction) GetPriority() int64 {
	return memory.DefRateLimitPriority
}

// destroyTokenIfNeeded will check the `exceed` flag after copWorker finished one task.
// If the exceed flag is true and there is no token been destroyed before, one token will be destroyed,
// or the token would be return back.
func (e *rateLimitAction) destroyTokenIfNeeded(returnToken func()) {
	if !e.isEnabled() {
		returnToken()
		return
	}
	e.conditionLock()
	defer e.conditionUnlock()
	if !e.cond.exceeded {
		returnToken()
		return
	}
	// If actionOnExceed has been triggered and there is no token have been destroyed before,
	// destroy one token.
	e.cond.remainingTokenNum = e.cond.remainingTokenNum - 1
	e.cond.exceeded = false
	e.cond.once = sync.Once{}
}

func (e *rateLimitAction) conditionLock() {
	e.cond.Lock()
}

func (e *rateLimitAction) conditionUnlock() {
	e.cond.Unlock()
}

func (e *rateLimitAction) close() {
	if !e.isEnabled() {
		return
	}
	e.setEnabled(false)
	e.conditionLock()
	defer e.conditionUnlock()
	e.cond.exceeded = false
	e.SetFinished()
}

func (e *rateLimitAction) setEnabled(enabled bool) {
	newValue := uint32(0)
	if enabled {
		newValue = uint32(1)
	}
	atomic.StoreUint32(&e.enabled, newValue)
}

func (e *rateLimitAction) isEnabled() bool {
	return atomic.LoadUint32(&e.enabled) > 0
}

// priorityToPB converts priority type to wire type.
func priorityToPB(pri int) kvrpcpb.CommandPri {
	switch pri {
	case kv.PriorityLow:
		return kvrpcpb.CommandPri_Low
	case kv.PriorityHigh:
		return kvrpcpb.CommandPri_High
	default:
		return kvrpcpb.CommandPri_Normal
	}
}

func isolationLevelToPB(level kv.IsoLevel) kvrpcpb.IsolationLevel {
	switch level {
	case kv.RC:
		return kvrpcpb.IsolationLevel_RC
	case kv.SI:
		return kvrpcpb.IsolationLevel_SI
	case kv.RCCheckTS:
		return kvrpcpb.IsolationLevel_RCCheckTS
	default:
		return kvrpcpb.IsolationLevel_SI
	}
}

// BuildKeyRanges is used for test, quickly build key ranges from paired keys.
func BuildKeyRanges(keys ...string) []kv.KeyRange {
	var ranges []kv.KeyRange
	for i := 0; i < len(keys); i += 2 {
		ranges = append(ranges, kv.KeyRange{
			StartKey: []byte(keys[i]),
			EndKey:   []byte(keys[i+1]),
		})
	}
	return ranges
}

func optRowHint(req *kv.Request) bool {
	opt := true
	if req.StoreType == kv.TiDB {
		return false
	}
	if req.RequestSource.RequestSourceInternal || req.Tp != kv.ReqTypeDAG {
		// disable extra concurrency for internal tasks.
		return false
	}
	failpoint.Inject("disableFixedRowCountHint", func(_ failpoint.Value) {
		opt = false
	})
	return opt
}

func checkStoreBatchCopr(req *kv.Request) bool {
	// Non-DAG requests do not use row-count hints, so batching them requires an
	// explicit opt-in from a caller that bounds the response size.
	if (req.Tp != kv.ReqTypeDAG && !req.AllowBatchTaskDataMerge) || req.StoreType != kv.TiKV {
		return false
	}
	// TODO: support keep-order batch
	if req.ReplicaRead != kv.ReplicaReadLeader || req.KeepOrder {
		// Disable batch copr for follower read
		return false
	}
	// Disable batch copr for paged requests.
	if req.Paging.Enable || req.Paging.PagingSizeBytes > 0 {
		return false
	}
	// The original rollout excluded internal requests to avoid regressions; keep
	// that unless the caller has explicitly accepted the merged-response
	// contract.
	if req.RequestSource.RequestSourceInternal && !req.AllowBatchTaskDataMerge {
		return false
	}
	return true
}

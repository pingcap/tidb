// Copyright 2020 PingCAP, Inc.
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

package ingestctrl

import (
	"bytes"
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/mathutil"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

// 64 is chosen based on nextgen import shape: subtask size is ~100 GiB and each region is ~1 GiB,
// so split key count is often around 100. A threshold of 100 may miss coarse split/scatter on boundary
// cases, while 64 triggers early load spreading and still avoids this stage for smaller tasks.
const coarseGrainedSplitKeysThreshold = 64

// regionSplitter borrows the split client to prepare regions for ingestion.
type regionSplitter struct {
	splitCli split.SplitClient
}

// splitAndScatterRegionInBatches splits&scatter regions in batches.
// Too many split&scatter requests may put a lot of pressure on TiKV and PD.
func (s *regionSplitter) splitAndScatterRegionInBatches(
	ctx context.Context,
	splitKeys [][]byte,
	batchCnt int,
	maxCntPerSec float64,
) error {
	var limiter *rate.Limiter
	if maxCntPerSec > 0 {
		eventLimit := max(1, int(maxCntPerSec*ratePerSecMultiplier))
		burstPerSec := getRateBurst(maxCntPerSec)
		limiter = rate.NewLimiter(rate.Limit(eventLimit), burstPerSec*ratePerSecMultiplier)
		batchCnt = min(batchCnt, burstPerSec)
	}
	if len(splitKeys) > coarseGrainedSplitKeysThreshold {
		// Split and scatter a coarse-grained set of keys first to spread regions
		// before the fine-grained split stage.
		coarseGrainedSplitKeys := getCoarseGrainedSplitKeys(splitKeys)
		if err := s.splitAndScatterRegionInBatchesWithLimiter(ctx, coarseGrainedSplitKeys, batchCnt, limiter); err != nil {
			return errors.Trace(err)
		}
	}
	return s.splitAndScatterRegionInBatchesWithLimiter(ctx, splitKeys, batchCnt, limiter)
}

func getCoarseGrainedSplitKeys(splitKeys [][]byte) [][]byte {
	sqrtCnt := int(math.Sqrt(float64(len(splitKeys))))
	coarseGrainedSplitKeys := make([][]byte, 0, sqrtCnt+1)
	i := 0
	for ; i < len(splitKeys); i += sqrtCnt {
		coarseGrainedSplitKeys = append(coarseGrainedSplitKeys, splitKeys[i])
	}
	if i-sqrtCnt != len(splitKeys)-1 {
		coarseGrainedSplitKeys = append(coarseGrainedSplitKeys, splitKeys[len(splitKeys)-1])
	}
	return coarseGrainedSplitKeys
}

func (s *regionSplitter) splitAndScatterRegionInBatchesWithLimiter(
	ctx context.Context,
	splitKeys [][]byte,
	batchCnt int,
	limiter *rate.Limiter,
) error {
	for i := 0; i < len(splitKeys); i += batchCnt {
		batch := splitKeys[i:]
		if len(batch) > batchCnt {
			batch = batch[:batchCnt]
		}
		if limiter != nil {
			err := limiter.WaitN(ctx, len(batch)*ratePerSecMultiplier)
			if err != nil {
				return err
			}
		}
		if err := s.splitAndScatterRegionByRanges(ctx, batch); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func (s *regionSplitter) splitAndScatterRegionByRanges(
	ctx context.Context,
	splitKeys [][]byte,
) (err error) {
	if len(splitKeys) == 0 {
		return nil
	}

	if m, ok := metric.FromContext(ctx); ok {
		begin := time.Now()
		defer func() {
			if err == nil {
				m.SSTSecondsHistogram.WithLabelValues(metric.SSTProcessSplit).Observe(time.Since(begin).Seconds())
			}
		}()
	}

	scatterRegions, err := s.splitCli.SplitKeysAndScatter(ctx, splitKeys)
	if err != nil {
		return errors.Trace(err)
	}

	startTime := time.Now()
	unScatteredCount, err := s.splitCli.WaitRegionsScattered(ctx, scatterRegions)
	if unScatteredCount == 0 {
		logutil.Logger(ctx).Info("waiting for scattering regions done",
			zap.Int("regions", len(scatterRegions)), zap.Duration("take", time.Since(startTime)))
	} else {
		logutil.Logger(ctx).Info("waiting for scattering regions timeout",
			zap.Int("unScatteredCount", unScatteredCount),
			zap.Int("allRegionCount", len(scatterRegions)),
			zap.Duration("take", time.Since(startTime)),
			zap.Error(err))
	}
	return nil
}

func beforeEnd(key []byte, end []byte) bool {
	return bytes.Compare(key, end) < 0 || len(end) == 0
}

func insideRegion(region *metapb.Region, metas []*sst.SSTMeta) bool {
	inside := true
	for _, meta := range metas {
		rg := meta.GetRange()
		inside = inside && (keyInsideRegion(region, rg.GetStart()) && keyInsideRegion(region, rg.GetEnd()))
	}
	return inside
}

func keyInsideRegion(region *metapb.Region, key []byte) bool {
	return bytes.Compare(key, region.GetStartKey()) >= 0 && (beforeEnd(key, region.GetEndKey()))
}

func largerStartKey(a, b []byte) []byte {
	if bytes.Compare(a, b) > 0 {
		return a
	}
	return b
}

// StoreWriteLimiter is used to limit the write rate of a store.
type StoreWriteLimiter interface {
	WaitN(ctx context.Context, storeID uint64, n int) error
	Limit() int
	UpdateLimit(limit int)
}

type storeWriteLimiter struct {
	rwm      sync.RWMutex
	limiters map[uint64]*rate.Limiter
	// limit and burst can only be non-negative, 0 means no rate limiting.
	// Updates to both fields are published while holding rwm.
	limit atomic.Int64
	burst atomic.Int64
}

func newStoreWriteLimiter(limit int) *storeWriteLimiter {
	l, b := calculateLimitAndBurst(limit)
	s := &storeWriteLimiter{
		limiters: make(map[uint64]*rate.Limiter),
	}
	s.limit.Store(l)
	s.burst.Store(b)
	return s
}

func calculateLimitAndBurst(writeLimit int) (limit int64, burst int64) {
	if writeLimit <= 0 {
		return 0, 0
	}
	// Allow burst of at most 20% of the writeLimit.
	if writeLimit <= math.MaxInt-writeLimit/5 {
		burst = int64(writeLimit) + int64(writeLimit)/5
	} else {
		// If overflowed, set burst to math.MaxInt.
		burst = math.MaxInt
	}
	return int64(writeLimit), burst
}

func (s *storeWriteLimiter) WaitN(ctx context.Context, storeID uint64, n int) error {
	limiter := s.getLimiter(storeID)
	if limiter == nil {
		return nil
	}
	// The original WaitN doesn't allow n > burst,
	// so we call WaitN with burst multiple times.
	for n > limiter.Burst() {
		if err := limiter.WaitN(ctx, limiter.Burst()); err != nil {
			return err
		}
		n -= limiter.Burst()
	}
	return limiter.WaitN(ctx, n)
}

func (s *storeWriteLimiter) Limit() int {
	return int(s.limit.Load())
}

func (s *storeWriteLimiter) getLimiter(storeID uint64) *rate.Limiter {
	if s.limit.Load() == 0 {
		return nil
	}
	s.rwm.RLock()
	limiter, ok := s.limiters[storeID]
	s.rwm.RUnlock()
	if ok {
		return limiter
	}
	failpoint.InjectCall("beforeStoreWriteLimiterLock")
	s.rwm.Lock()
	defer s.rwm.Unlock()
	// The limit may have been disabled while getLimiter was waiting for the write lock.
	limit := s.limit.Load()
	if limit == 0 {
		return nil
	}
	limiter, ok = s.limiters[storeID]
	if !ok {
		limiter = rate.NewLimiter(rate.Limit(limit), int(s.burst.Load()))
		s.limiters[storeID] = limiter
	}
	return limiter
}

func (s *storeWriteLimiter) UpdateLimit(newLimit int) {
	limit, burst := calculateLimitAndBurst(newLimit)
	if s.limit.Load() == limit {
		return
	}

	s.rwm.Lock()
	defer s.rwm.Unlock()
	if s.limit.Load() == limit {
		return
	}
	s.limit.Store(limit)
	s.burst.Store(burst)
	// Update all existing limiters with the new limit and burst values.
	if limit == 0 {
		s.limiters = make(map[uint64]*rate.Limiter)
		return
	}
	for _, limiter := range s.limiters {
		limiter.SetLimit(rate.Limit(limit))
		limiter.SetBurst(int(burst))
	}
}

// compaction threshold
const (
	CompactionLowerThreshold = 512 * units.MiB
	CompactionUpperThreshold = 32 * units.GiB
)

// EstimateCompactionThreshold2 estimate SST files compression threshold by total row file size
// with a higher compaction threshold, the compaction time increases, but the iteration time decreases.
// Try to limit the total SST files number under 500. But compressing 32GB SST files costs about 20min,
// so set the upper bound to 32GB to avoid too long compaction time.
func EstimateCompactionThreshold2(totalRawFileSize int64) int64 {
	// try restrict the total file number within 512
	threshold := totalRawFileSize / 512
	threshold = mathutil.NextPowerOfTwo(threshold)
	if threshold < CompactionLowerThreshold {
		// too may small SST files will cause inaccuracy of region range estimation,
		threshold = CompactionLowerThreshold
	} else if threshold > CompactionUpperThreshold {
		threshold = CompactionUpperThreshold
	}

	return threshold
}

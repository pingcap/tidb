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

package ingestctrl

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/util"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// regionJobProducer prepares regions and publishes initial jobs. It borrows the
// generator's clients and holds each batch until ownership passes to its jobs.
type regionJobProducer struct {
	generator   regionJobGenerator
	concurrency int
}

func (p *regionJobProducer) run(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
	out chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	lfTotalSize, lfLength := engine.KVStatistics()
	splitRangesBatch := GetMaxBatchSplitRanges()
	maxRangesPerSec := GetMaxSplitRangePerSec()

	tidblogutil.Logger(ctx).Info("import engine ranges",
		zap.Int("len(regionSplitKeys)", len(regionSplitKeys)),
		zap.Int("splitRangesBatch", splitRangesBatch),
		zap.Float64("splitRangePerSec", maxRangesPerSec),
	)

	// TiDB creates an initial region for the table, so splitting is unnecessary
	// when all the data fits in one region.
	needSplit := len(regionSplitKeys) > 2 || lfTotalSize > regionSplitSize || lfLength > regionSplitKeyCnt
	failpoint.Inject("forceSplitRegion", func(_ failpoint.Value) {
		needSplit = true
	})
	if needSplit {
		var err error
		splitter := regionSplitter{splitCli: p.generator.splitCli}
		logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("uuid", engine.ID())).Begin(zap.InfoLevel, "split and scatter ranges")
		backOffTime := 10 * time.Second
		maxbackoffTime := 120 * time.Second
		for i := range maxRetryTimes {
			failpoint.Inject("skipSplitAndScatter", func() {
				failpoint.Break()
			})

			err = splitter.splitAndScatterRegionInBatches(ctx, regionSplitKeys, splitRangesBatch, maxRangesPerSec)
			if err == nil || common.IsContextCanceledError(err) {
				break
			}

			tidblogutil.Logger(ctx).Warn("split and scatter failed in retry", zap.String("engine ID", engine.ID()),
				log.ShortError(err), zap.Int("retry", i))
			select {
			case <-time.After(backOffTime):
			case <-ctx.Done():
				return ctx.Err()
			}
			backOffTime *= 2
			if backOffTime > maxbackoffTime {
				backOffTime = maxbackoffTime
			}
		}
		logger.End(zap.ErrorLevel, err)
		if err != nil {
			return err
		}
	}

	return p.generateAndSend(ctx, engine, regionSplitSize, regionSplitKeyCnt, out, jobWg)
}

func (p *regionJobProducer) generateAndSend(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitSize, regionSplitKeys int64,
	out chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)
	dataAndRangeCh := make(chan engineapi.DataAndRanges)
	concurrency := p.concurrency
	if _, ok := engine.(*globalsort.Engine); ok {
		// External engines produce large batches. Keep one producer to pass
		// backpressure to LoadIngestData and bound retained memory.
		concurrency = 1
	}
	for range concurrency {
		eg.Go(func() error {
			for {
				select {
				case <-egCtx.Done():
					return nil
				case batch, ok := <-dataAndRangeCh:
					if !ok {
						return nil
					}
					if err := p.generateAndSendBatch(egCtx, batch, regionSplitSize, regionSplitKeys, out, jobWg); err != nil {
						if common.IsContextCanceledError(err) {
							// The surrounding import workflow reports cancellation or worker errors.
							return nil
						}
						return err
					}
				}
			}
		})
	}

	eg.Go(func() error {
		if err := engine.LoadIngestData(egCtx, dataAndRangeCh); err != nil {
			return errors.Trace(err)
		}
		close(dataAndRangeCh)
		return nil
	})

	return eg.Wait()
}

func (p *regionJobProducer) generateAndSendBatch(
	ctx context.Context,
	batch engineapi.DataAndRanges,
	regionSplitSize, regionSplitKeys int64,
	out chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	// Keep the received data alive through scanning and publishing, including
	// errors, empty batches, and panics. Release it before loading the next batch
	// because the loader may be waiting for this batch's memory to be freed.
	batch.Data.IncRef()
	defer batch.Data.DecRef()

	failpoint.Inject("beforeGenerateJob", nil)
	failpoint.Inject("sendDummyJob", func(_ failpoint.Value) {
		// This triggers worker failure together with WriteToTiKVNotEnoughDiskSpace.
		out <- &regionJob{}
		time.Sleep(5 * time.Second)
	})
	jobs, err := p.generator.generate(ctx, batch.Data, batch.SortedRanges, regionSplitSize, regionSplitKeys)
	if err != nil {
		return err
	}
	return sendRegionJobs(ctx, jobs, out, jobWg)
}

// sendRegionJobs acquires all references before publishing any job, so an early
// completion cannot release data still needed by later jobs. Ownership of each
// sent reference passes to the receiver; cancellation releases every unsent one.
func sendRegionJobs(ctx context.Context, jobs []*regionJob, out chan<- *regionJob, jobWg *sync.WaitGroup) error {
	for _, job := range jobs {
		job.ref(jobWg)
	}
	for i, job := range jobs {
		select {
		case <-ctx.Done():
			for _, unsentJob := range jobs[i:] {
				unsentJob.done(jobWg)
			}
			return ctx.Err()
		case out <- job:
		}
	}
	return nil
}

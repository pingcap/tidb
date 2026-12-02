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
	"encoding/hex"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/br/pkg/pdutil"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	rcmgrutil "github.com/pingcap/tidb/pkg/resourcemanager/util"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/engine"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/redact"
	"github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
)

const (
	scanRegionLimit = 128
)

var (
	// ForcePartitionRegionThreshold is the threshold of regions to force partition range.
	// It is exported for testing.
	ForcePartitionRegionThreshold = 100
)

// forceTableSplitRange turns on force_partition_range for importing.
// See https://github.com/tikv/tikv/pull/18866 for detail.
// It returns a resetter to turn off.
func (local *Ingestor) forceTableSplitRange(ctx context.Context,
	startKey, endKey kv.Key, stores []*metapb.Store) (resetter func()) {
	subctx, cancel := context.WithCancel(ctx)
	var wg util.WaitGroupWrapper
	clients := make([]sst.ImportSSTClient, 0, len(stores))
	storeAddrs := make([]string, 0, len(stores))
	const ttlSecond = uint64(3600) // default 1 hour
	addReq := &sst.AddPartitionRangeRequest{
		Range: &sst.Range{
			Start: startKey,
			End:   endKey,
		},
		TtlSeconds: ttlSecond,
	}
	removeReq := &sst.RemovePartitionRangeRequest{
		Range: &sst.Range{
			Start: startKey,
			End:   endKey,
		},
	}

	for _, store := range stores {
		if store.StatusAddress == "" || engine.IsTiFlash(store) {
			continue
		}
		importCli, err := local.importClientFactory.create(subctx, store.Id)
		if err != nil {
			tidblogutil.Logger(subctx).Warn("create import client failed", zap.Error(err), zap.String("store", store.StatusAddress))
			continue
		}
		clients = append(clients, importCli)
		storeAddrs = append(storeAddrs, store.StatusAddress)
	}

	callOnStores := func(ctx context.Context, message string, call func(context.Context, sst.ImportSSTClient) error) {
		var (
			firstErr      error
			mu            sync.Mutex
			successStores = make([]string, 0, len(clients))
			failedStores  = make([]string, 0, len(clients))
		)
		concurrency := int(local.WorkerConcurrency.Load())
		if concurrency <= 0 {
			concurrency = 1
		}
		eg, _ := util.NewErrorGroupWithRecoverWithCtx(ctx)
		eg.SetLimit(concurrency)
		for i, c := range clients {
			client, addr := c, storeAddrs[i]
			eg.Go(func() error {
				err := call(ctx, client)
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					successStores = append(successStores, addr)
				} else {
					failedStores = append(failedStores, addr)
					if firstErr == nil {
						firstErr = err
					}
				}
				return nil
			})
		}
		_ = eg.Wait()
		tidblogutil.Logger(ctx).Info(message,
			zap.Strings("success stores", successStores),
			zap.Strings("failed stores", failedStores),
			zap.Error(firstErr),
		)
	}
	addTableSplitRange := func() {
		callOnStores(subctx, "call AddForcePartitionRange", func(ctx context.Context, client sst.ImportSSTClient) error {
			failpoint.InjectCall("AddPartitionRangeForTable")
			_, err := client.AddForcePartitionRange(ctx, addReq)
			return err
		})
	}

	addTableSplitRange()
	wg.Run(func() {
		timeout := time.Duration(ttlSecond) * time.Second / 5 // 12min
		ticker := time.NewTicker(timeout)
		defer ticker.Stop()
		for {
			select {
			case <-subctx.Done():
				return
			case <-ticker.C:
				addTableSplitRange()
			}
		}
	})

	resetter = func() {
		cancel()
		wg.Wait()

		callOnStores(ctx, "call RemoveForcePartitionRange", func(ctx context.Context, client sst.ImportSSTClient) error {
			failpoint.InjectCall("RemovePartitionRangeRequest")
			_, err := client.RemoveForcePartitionRange(ctx, removeReq)
			return err
		})
	}
	return resetter
}

func getRegionSplitKeys(
	ctx context.Context,
	engine engineapi.Engine,
	sizeLimit int64,
	keysLimit int64,
) ([][]byte, error) {
	startKey, endKey, err := engine.GetKeyRange()
	if err != nil {
		return nil, err
	}
	if startKey == nil {
		return nil, errors.New("could not find first pair")
	}

	engineFileTotalSize, engineFileLength := engine.KVStatistics()

	if engineFileTotalSize <= sizeLimit && engineFileLength <= keysLimit {
		return [][]byte{startKey, endKey}, nil
	}

	logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("engine", engine.ID()))
	keys, err := engine.GetRegionSplitKeys()
	logger.Info("split engine key ranges",
		zap.Int64("totalSize", engineFileTotalSize),
		zap.Int64("totalCount", engineFileLength),
		logutil.Key("startKey", startKey), logutil.Key("endKey", endKey),
		zap.Int("len(keys)", len(keys)), zap.Error(err))
	return keys, err
}

// prepareAndSendJob will read the engine to get estimated key range, then split
// and scatter regions for these range and send region jobs to jobToWorkerCh.
func (local *Ingestor) prepareAndSendJob(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
	jobToWorkerCh chan<- *regionJob,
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

	// if all the kv can fit in one region, skip split regions. TiDB will split one region for
	// the table when table is created.
	needSplit := len(regionSplitKeys) > 2 || lfTotalSize > regionSplitSize || lfLength > regionSplitKeyCnt
	// split region by given ranges
	failpoint.Inject("forceSplitRegion", func(_ failpoint.Value) {
		needSplit = true
	})
	if needSplit {
		var err error
		logger := log.Wrap(tidblogutil.Logger(ctx)).With(zap.String("uuid", engine.ID())).Begin(zap.InfoLevel, "split and scatter ranges")
		backOffTime := 10 * time.Second
		maxbackoffTime := 120 * time.Second
		for i := range maxRetryTimes {
			failpoint.Inject("skipSplitAndScatter", func() {
				failpoint.Break()
			})

			err = local.splitAndScatterRegionInBatches(ctx, regionSplitKeys, splitRangesBatch, maxRangesPerSec)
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

	return local.generateAndSendJob(
		ctx,
		engine,
		regionSplitSize,
		regionSplitKeyCnt,
		jobToWorkerCh,
		jobWg,
	)
}

// generateAndSendJob scans the region in ranges and send region jobs to jobToWorkerCh.
func (local *Ingestor) generateAndSendJob(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitSize, regionSplitKeys int64,
	jobToWorkerCh chan<- *regionJob,
	jobWg *sync.WaitGroup,
) error {
	eg, egCtx := util.NewErrorGroupWithRecoverWithCtx(ctx)

	dataAndRangeCh := make(chan engineapi.DataAndRanges)
	conn := int(local.WorkerConcurrency.Load())
	if _, ok := engine.(*globalsort.Engine); ok {
		// currently external engine will generate a large IngestData, se we lower the
		// concurrency to pass backpressure to the LoadIngestData goroutine to avoid OOM
		conn = 1
	}
	for range conn {
		eg.Go(func() error {
			for {
				select {
				case <-egCtx.Done():
					return nil
				case p, ok := <-dataAndRangeCh:
					if !ok {
						return nil
					}

					failpoint.Inject("beforeGenerateJob", nil)
					failpoint.Inject("sendDummyJob", func(_ failpoint.Value) {
						// this is used to trigger worker failure, used together
						// with WriteToTiKVNotEnoughDiskSpace
						jobToWorkerCh <- &regionJob{}
						time.Sleep(5 * time.Second)
					})
					jobs, err := local.generateJobForRange(egCtx, p.Data, p.SortedRanges, regionSplitSize, regionSplitKeys)
					if err != nil {
						if common.IsContextCanceledError(err) {
							return nil
						}
						return err
					}
					if err := sendRegionJobs(egCtx, jobs, jobToWorkerCh, jobWg); err != nil {
						// The surrounding import workflow reports cancellation or worker errors.
						return nil
					}
				}
			}
		})
	}

	eg.Go(func() error {
		err := engine.LoadIngestData(egCtx, dataAndRangeCh)
		if err != nil {
			return errors.Trace(err)
		}
		close(dataAndRangeCh)
		return nil
	})

	return eg.Wait()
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

// fakeRegionJobs is used in test, the injected job can be found by (startKey, endKey).
var fakeRegionJobs map[[2]string]struct {
	jobs []*regionJob
	err  error
}

// generateJobForRange will scan the region in `keyRange` and generate region jobs.
// It will retry internally when scan region meet error.
func (local *Ingestor) generateJobForRange(
	ctx context.Context,
	data engineapi.IngestData,
	sortedJobRanges []engineapi.Range,
	regionSplitSize, regionSplitKeys int64,
) ([]*regionJob, error) {
	startOfAllRanges, endOfAllRanges := sortedJobRanges[0].Start, sortedJobRanges[len(sortedJobRanges)-1].End

	failpoint.Inject("fakeRegionJobs", func() {
		if ctx.Err() != nil {
			failpoint.Return(nil, ctx.Err())
		}
		key := [2]string{string(startOfAllRanges), string(endOfAllRanges)}
		injected := fakeRegionJobs[key]
		// overwrite the stage to regionScanned, because some time same sortedJobRanges
		// will be generated more than once.
		for _, job := range injected.jobs {
			job.stage = regionScanned
		}
		failpoint.Return(injected.jobs, injected.err)
	})

	pairStart, pairEnd, err := data.GetFirstAndLastKey(startOfAllRanges, endOfAllRanges)
	if err != nil {
		return nil, err
	}
	if pairStart == nil {
		logFn := tidblogutil.Logger(ctx).Info
		if _, ok := data.(*globalsort.MemoryIngestData); ok {
			logFn = tidblogutil.Logger(ctx).Warn
		}
		logFn("There is no pairs in range",
			logutil.Key("startOfAllRanges", startOfAllRanges),
			logutil.Key("endOfAllRanges", endOfAllRanges))
		// trigger cleanup
		data.IncRef()
		data.DecRef()
		return nil, nil
	}

	startKey := pairStart
	endKey := nextKey(pairEnd)
	regions, err := split.PaginateScanRegionWithCodecAware(ctx, local.splitCli, startKey, endKey, scanRegionLimit)
	if err != nil {
		tidblogutil.Logger(ctx).Error("scan region failed",
			log.ShortError(err), zap.Int("region_len", len(regions)),
			logutil.Key("startKey", startKey),
			logutil.Key("endKey", endKey))
		return nil, err
	}

	jobs := newRegionJobs(regions, data, sortedJobRanges, regionSplitSize, regionSplitKeys, local.metrics)
	tidblogutil.Logger(ctx).Info("generate region jobs",
		zap.Int("len(jobs)", len(jobs)),
		zap.String("startOfAllRanges", hex.EncodeToString(startOfAllRanges)),
		zap.String("endOfAllRanges", hex.EncodeToString(endOfAllRanges)),
		zap.String("startKeyOfFirstRegion", hex.EncodeToString(regions[0].Region.GetStartKey())),
		zap.String("endKeyOfLastRegion", hex.EncodeToString(regions[len(regions)-1].Region.GetEndKey())),
	)
	return jobs, nil
}

// verifyImportedStatistics compares the imported KV count with the external
// engine's loaded count after deduplication. Local engines are not checked here.
func verifyImportedStatistics(e engineapi.Engine, importedKVCount int64) error {
	if extEngine, ok := e.(*globalsort.Engine); ok {
		failpoint.Inject("skipOnDuplicateKeyCheck", func(_ failpoint.Value) {
			failpoint.Return(nil)
		})
		// LoadIngestData accumulates the expected count across all batches.
		expectedKVCount := extEngine.GetTotalLoadedKVsCount()
		if importedKVCount != expectedKVCount {
			return errors.Errorf("imported length mismatch, expected %d, got %d", expectedKVCount, importedKVCount)
		}
	}
	return nil
}

// IngestExternalEngine ingests an external engine created by
// globalsort.NewExternalEngine to TiKV.
func (local *Ingestor) IngestExternalEngine(
	ctx context.Context,
	e *globalsort.Engine,
	regionSplitSize, regionSplitKeys int64,
) error {
	regionSplitSize, regionSplitKeys = local.adjustRegionSplitSizeKeys(ctx, regionSplitSize, regionSplitKeys)
	return local.ingestEngine(ctx, e, regionSplitSize, regionSplitKeys)
}

// adjustRegionSplitSizeKeys raises the given region split size and keys to the
// ones configured in TiKV if they are larger.
func (local *Ingestor) adjustRegionSplitSizeKeys(
	ctx context.Context,
	regionSplitSize, regionSplitKeys int64,
) (adjustedSize, adjustedKeys int64) {
	kvRegionSplitSize, kvRegionSplitKeys, err := GetRegionSplitSizeKeys(ctx, local.pdCli, local.tls)
	if err == nil {
		if kvRegionSplitSize > regionSplitSize {
			regionSplitSize = kvRegionSplitSize
		}
		if kvRegionSplitKeys > regionSplitKeys {
			regionSplitKeys = kvRegionSplitKeys
		}
	} else {
		tidblogutil.Logger(ctx).Warn("fail to get region split keys and size", zap.Error(err))
	}
	return regionSplitSize, regionSplitKeys
}

// ingestEngine splits and scatters regions for the engine, then writes and
// ingests its data to TiKV. It doesn't depend on how the engine is managed.
func (local *Ingestor) ingestEngine(
	ctx context.Context,
	e engineapi.Engine,
	regionSplitSize, regionSplitKeys int64,
) error {
	lfTotalSize, lfLength := e.KVStatistics()
	if lfTotalSize == 0 {
		// engine is empty, this is likes because it's a index engine but the table contains no index
		tidblogutil.Logger(ctx).Info("engine contains no kv, skip import", zap.String("engine", e.ID()))
		return nil
	}

	// split sorted file into range about regionSplitSize per file
	splitKeys, err := getRegionSplitKeys(ctx, e, regionSplitSize, regionSplitKeys)
	if err != nil {
		return err
	}
	intest.Assert(len(splitKeys) > 0)
	startKey, endKey := splitKeys[0], splitKeys[len(splitKeys)-1]

	forceSplitThreshold := ForcePartitionRegionThreshold
	failpoint.InjectCall("ForcePartitionRegionThreshold", &forceSplitThreshold)
	// We only force partition range when the table is large enough (>= 100 regions).
	// This is to avoid unnecessary RPC calls for small tables.
	if kerneltype.IsClassic() && len(startKey) > 0 && len(endKey) > 0 && len(splitKeys)-1 >= forceSplitThreshold {
		tidblogutil.Logger(ctx).Info("force partition range",
			zap.String("startKey", redact.Key(startKey)),
			zap.String("endKey", redact.Key(endKey)))
		stores, err := local.pdCli.GetAllStores(ctx, opt.WithExcludeTombstone())
		if err != nil {
			return err
		}
		removeTableSplitRange := local.forceTableSplitRange(ctx, startKey, endKey, stores)
		defer removeTableSplitRange()
	}

	if local.PausePDSchedulerScope == config.PausePDSchedulerScopeTable {
		tidblogutil.Logger(ctx).Info("pause pd scheduler of table scope")
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		keyRange := encodeSplitKeyRange(splitKeys)
		done, err := pdutil.PauseSchedulersByKeyRange(subCtx, local.pdHTTPCli, keyRange.Start, keyRange.End)
		if err != nil {
			return errors.Trace(err)
		}
		defer func() {
			cancel()
			<-done
		}()
	}

	if local.BackendConfig.RaftKV2SwitchModeDuration > 0 {
		tidblogutil.Logger(ctx).Info("switch import mode of ranges",
			zap.String("startKey", redact.Key(startKey)),
			zap.String("endKey", redact.Key(endKey)))
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		done := local.switchModeBySplitKeys(subCtx, splitKeys)
		defer func() {
			cancel()
			<-done
		}()
	}

	maxReqInFlight := GetMaxIngestConcurrency()
	maxReqPerSec := GetMaxIngestPerSec()
	local.ingestLimiter.Store(newIngestLimiter(ctx, maxReqInFlight, maxReqPerSec))
	tidblogutil.Logger(ctx).Info("start import engine",
		zap.String("engine", e.ID()),
		zap.Int("region ranges", len(splitKeys)-1),
		zap.Int64("count", lfLength),
		zap.Int64("size", lfTotalSize),
		zap.Int("maxReqInFlight", maxReqInFlight),
		zap.Float64("maxReqPerSec", maxReqPerSec),
	)

	failpoint.InjectCall("ReadyForImportEngine")

	err = local.doImport(ctx, e, splitKeys, regionSplitSize, regionSplitKeys)
	if err == nil {
		importedSize, importedLength := e.ImportedStatistics()

		if err := verifyImportedStatistics(e, importedLength); err != nil {
			return err
		}

		tidblogutil.Logger(ctx).Info("import engine success",
			zap.String("engine", e.ID()),
			zap.Int64("size", lfTotalSize),
			zap.Int64("kvs", lfLength),
			zap.Int64("importedSize", importedSize),
			zap.Int64("importedCount", importedLength))
	}
	return err
}

// expose these variables to unit test.
var (
	testJobToWorkerCh = make(chan *regionJob)
	testJobWg         *sync.WaitGroup
)

func (local *Ingestor) doImport(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
) error {
	/*
	 ┌─────────────────┐                   ┌─────────────┐   ┌────────────┐
	 │prepareAndSendJob├───jobToWorkerCh──→│storeBalancer├──→│ workerpool │
	 └─────────────────┘         ↑         └─────────────┘   └─────┬──────┘
	                             │            (optional)           ↓
	                             │                          jobFromWorkerCh
	                             │                                 │
	                             │                                 ↓
	                    ┌────────┴─────────┐                ┌──────┴────────┐
	                    │ regionJobRetryer │←───────────────┤  dispatcher   │──→done
	                    └──────────────────┘                └───────────────┘
	*/

	// jobWg counts job references acquired by job.ref and released by job.done.
	// Each component must transfer its jobs to the next component or release
	// them on cancellation, so data stays alive until its last job finishes.
	//
	// Normal shutdown follows this order:
	// 1. Job generation finishes and jobWg.Wait observes that all jobs are done.
	//    It cancels wctx to stop the worker pool.
	// 2. The pool supervisor calls Release to join workers and close their result
	//    channel. Only after checking both OperatorErr and workerCtx.Err does it
	//    notify the dispatcher through markAllJobsSucceeded.
	// 3. The dispatcher waits for that success notification before closing the
	//    retryer. The retryer closes jobToWorkerCh, which also stops the balancer
	//    when present. workGroup.Wait joins all pipeline components.
	//
	// Closing the result channel alone does not imply success: Release also closes
	// it after worker errors. A worker error cancels wctx and is returned by the
	// supervisor to workGroup, canceling workerCtx and all other components.
	// Errors from other components cancel workerCtx directly, which also cancels
	// wctx. In either case the supervisor still joins workers, while components
	// release any jobs they have not handed off. Parent cancellation is reported
	// by the retryer goroutine even if no component returns a business error.

	var (
		// workGroup is used to run all components in the workflow.
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(ctx)
		// jobToWorkerCh and jobFromWorkerCh are unbuffered so jobs will not be
		// owned by them.
		jobToWorkerCh   = make(chan *regionJob)
		jobFromWorkerCh = make(chan *regionJob)
		jobWg           sync.WaitGroup
		balancer        *storeBalancer
	)

	// storeBalancer does not have backpressure, it should not be used with external
	// engine to avoid OOM.
	if _, ok := engine.(*Engine); ok {
		balancer = newStoreBalancer(jobToWorkerCh, &jobWg)
		workGroup.Go(func() error {
			return balancer.run(workerCtx)
		})
	}

	failpoint.Inject("injectVariables", func() {
		jobToWorkerCh = testJobToWorkerCh
		testJobWg = &jobWg
	})

	retryer := newRegionJobRetryer(workerCtx, jobToWorkerCh, &jobWg)
	workGroup.Go(func() error {
		retryer.run()
		// below worker pool and job generation routine returns wctx.OperatorErr
		// which reports only business errors. Its context is also canceled on
		// normal exit, so reporting parent-context cancellation there would require
		// distinguishing cancellation sources. the dispatcher doesn't always
		// notify parent context error. to make sure the error group can return
		// context error when parent context canceled, we return it here.
		return ctx.Err()
	})

	// dispatcher sends done jobs to retryer or marks them done.
	dispatcher := newDispatcher(workerCtx, jobFromWorkerCh, &jobWg, retryer)
	workGroup.Go(func() error {
		return dispatcher.run()
	})

	var clusterID uint64
	if local.pdCli != nil {
		clusterID = local.pdCli.GetClusterID(ctx)
	}

	// Workers must use wctx so OnError cancels their in-flight work before
	// Release waits for them to exit.
	wctx := workerpool.NewContext(workerCtx)
	pool := getRegionJobWorkerPool(
		wctx, &jobWg,
		local, balancer,
		jobToWorkerCh, jobFromWorkerCh,
		clusterID,
	)

	if e, ok := engine.(*globalsort.Engine); ok {
		e.SetWorkerPool(pool)
	}

	failpoint.Inject("skipStartWorker", func() {
		failpoint.Goto("afterStartWorker")
	})

	pool.Start(wctx)

	failpoint.Label("afterStartWorker")

	workGroup.Go(func() error {
		<-wctx.Done()
		failpoint.InjectCall("beforeReleaseRegionJobWorkerPool")
		pool.Release()
		operatorErr := wctx.OperatorErr()
		if operatorErr == nil && workerCtx.Err() == nil {
			dispatcher.markAllJobsSucceeded()
		}
		return operatorErr
	})

	workGroup.Go(func() error {
		err := local.prepareAndSendJob(
			workerCtx,
			engine,
			regionSplitKeys,
			regionSplitSize,
			regionSplitKeyCnt,
			jobToWorkerCh,
			&jobWg,
		)
		if err != nil {
			return err
		}

		jobWg.Wait()
		if balancer != nil {
			intest.AssertFunc(func() bool {
				allZero := true
				balancer.storeLoadMap.Range(func(_, value any) bool {
					if value.(int) != 0 {
						allZero = false
						return false
					}
					return true
				})
				return allZero
			})
		}

		wctx.Cancel()
		return wctx.OperatorErr()
	})

	err := workGroup.Wait()
	if err != nil && !common.IsContextCanceledError(err) {
		tidblogutil.Logger(ctx).Error("do import meets error", zap.Error(err))
	}
	return err
}

// switchModeBySplitKeys keeps the range in import mode until ctx is canceled.
// Mode changes are best effort. The returned channel closes after attempting to
// restore normal mode with an independent cleanup context.
func (local *Ingestor) switchModeBySplitKeys(
	ctx context.Context,
	splitKeys [][]byte,
) <-chan struct{} {
	switcher := NewTiKVModeSwitcher(local.tls.TLSConfig(), local.pdHTTPCli, tidblogutil.Logger(ctx))
	done := make(chan struct{})

	keyRange := encodeSplitKeyRange(splitKeys)

	go func() {
		defer close(done)
		ticker := time.NewTicker(local.BackendConfig.RaftKV2SwitchModeDuration)
		defer ticker.Stop()
		switcher.ToImportMode(ctx, keyRange)
	loop:
		for {
			select {
			case <-ctx.Done():
				break loop
			case <-ticker.C:
				switcher.ToImportMode(ctx, keyRange)
			}
		}
		// Use a new context to avoid the context is canceled by the caller.
		recoverCtx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()
		switcher.ToNormalMode(recoverCtx, keyRange)
	}()
	return done
}

// encodeSplitKeyRange encodes the outer bounds for PD and TiKV range operations.
// Empty bounds remain unbounded; splitKeys must contain at least one key.
func encodeSplitKeyRange(splitKeys [][]byte) *sst.Range {
	keyRange := &sst.Range{}
	if start := splitKeys[0]; len(start) > 0 {
		keyRange.Start = codec.EncodeBytes(nil, start)
	}
	if end := splitKeys[len(splitKeys)-1]; len(end) > 0 {
		keyRange.End = codec.EncodeBytes(nil, end)
	}
	return keyRange
}

// return the smallest []byte that is bigger than current bytes.
// special case when key is empty, empty bytes means infinity in our context, so directly return itself.
func nextKey(key []byte) []byte {
	if len(key) == 0 {
		return []byte{}
	}

	// in tikv <= 4.x, tikv will truncate the row key, so we should fetch the next valid row key
	// See: https://github.com/tikv/tikv/blob/f7f22f70e1585d7ca38a59ea30e774949160c3e8/components/raftstore/src/coprocessor/split_observer.rs#L36-L41
	// we only do this for IntHandle, which is checked by length
	if tablecodec.IsRecordKey(key) && len(key) == tablecodec.RecordRowKeyLen {
		tableID, handle, _ := tablecodec.DecodeRecordKey(key)
		nextHandle := handle.Next()
		// int handle overflow, use the next table prefix as nextKey
		if nextHandle.Compare(handle) <= 0 {
			return tablecodec.EncodeTablePrefix(tableID + 1)
		}
		return tablecodec.EncodeRowKeyWithHandle(tableID, nextHandle)
	}

	// for index key and CommonHandle, directly append a 0x00 to the key.
	res := make([]byte, 0, len(key)+1)
	res = append(res, key...)
	res = append(res, 0)
	return res
}

func getRegionJobWorkerPool(
	workerCtx context.Context,
	jobWg *sync.WaitGroup,
	local *Ingestor,
	balancer *storeBalancer,
	jobToWorkerCh, jobFromWorkerCh chan *regionJob,
	clusterID uint64,
) *workerpool.WorkerPool[*regionJob, *regionJob] {
	var (
		sourceChannel   = jobToWorkerCh
		afterExecuteJob func([]*metapb.Peer)
	)

	if balancer != nil {
		afterExecuteJob = balancer.releaseStoreLoad
		sourceChannel = balancer.innerJobToWorkerCh
	}

	metrics.GlobalSortIngestWorkerCnt.WithLabelValues("execute job").Set(0)

	pool := workerpool.NewWorkerPool(
		"regionJobWorkerPool",
		rcmgrutil.DistTask,
		local.GetWorkerConcurrency(),
		func() workerpool.Worker[*regionJob, *regionJob] {
			return local.newRegionJobWorker(workerCtx, clusterID, jobFromWorkerCh, jobWg, afterExecuteJob)
		},
	)

	pool.SetResultSender(jobFromWorkerCh)
	pool.SetTaskReceiver(sourceChannel)
	return pool
}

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

package ingestctrl

import (
	"context"
	goerrors "errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/metrics"
	putil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/injectfailpoint"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

const (
	// suppose each KV is about 32 bytes, 16 * units.KiB / 32 = 512
	defaultKVBatchCount = 512
)

// util function to create atomic variable
func toAtomic(v int) atomic.Int32 {
	return *atomic.NewInt32(int32(v))
}

type regionJobWorker interface {
	HandleTask(job *regionJob, f func(*regionJob)) error

	Close() error
}

func (local *Ingestor) newRegionJobWorker(
	ctx context.Context,
	clusterID uint64,
	jobFromWorkerCh chan *regionJob,
	jobWg *sync.WaitGroup,
	afterExecuteJob func([]*metapb.Peer),
) regionJobWorker {
	base := &regionJobBaseWorker{
		ctx:              ctx,
		jobOutCh:         jobFromWorkerCh,
		jobWg:            jobWg,
		afterRunJobFn:    afterExecuteJob,
		regenerateJobsFn: local.generateJobForRange,
	}
	if kerneltype.IsNextGen() {
		tlsConfig := local.tls.TLSConfig()
		if local.nextgenHTTPCli == nil {
			local.nextgenHTTPCli = putil.ClientWithTLS(tlsConfig)
		}
		isHTTPS := tlsConfig != nil
		cloudW := &objStoreRegionJobWorker{
			ingestCli:      ingestcli.NewClient(local.TiKVWorkerURL, clusterID, isHTTPS, local.nextgenHTTPCli, local.splitCli),
			writeBatchSize: local.KVWriteBatchSize,
			bufPool:        local.bufferPool,
			collector:      local.collector,
		}
		base.writeFn = cloudW.write
		base.ingestFn = cloudW.ingest
		base.preRunJobFn = cloudW.preRunJob
		cloudW.regionJobBaseWorker = base
		return cloudW
	}

	opWorker := &blkStoreRegionJobWorker{
		checkTiKVSpace: local.ShouldCheckTiKV,
		pdHTTPCli:      local.pdHTTPCli,
	}
	base.writeFn = local.doWrite
	base.ingestFn = local.ingest
	base.preRunJobFn = opWorker.preRunJob
	opWorker.regionJobBaseWorker = base
	return opWorker
}

func validateIngestCommitTS(dataCommitTS uint64) error {
	intest.AssertFunc(func() bool {
		timeOfTS := oracle.GetTimeFromTS(dataCommitTS)
		now := time.Now()
		if timeOfTS.Sub(now) > time.Hour {
			return false
		}
		if now.Sub(timeOfTS) > 24*time.Hour {
			return false
		}
		return true
	}, "TS used in import should in [now-1d, now+1h], but got %d", dataCommitTS)
	if dataCommitTS == 0 {
		return errors.New("data commitTS is 0")
	}
	return nil
}

type regionJobBaseWorker struct {
	ctx context.Context

	jobOutCh chan *regionJob
	jobWg    *sync.WaitGroup

	writeFn     func(ctx context.Context, job *regionJob) (*tikvWriteResult, error)
	ingestFn    func(ctx context.Context, job *regionJob) error
	preRunJobFn func(ctx context.Context, job *regionJob) error
	// called after the job is executed, success or not.
	afterRunJobFn func([]*metapb.Peer)
	// if the region info is stale, we need to generate new jobs based on the old
	// job.
	regenerateJobsFn func(
		ctx context.Context, data engineapi.IngestData, sortedJobRanges []engineapi.Range,
		regionSplitSize, regionSplitKeys int64,
	) ([]*regionJob, error)
}

// HandleTask process a single job that reads from the job channel.
// If the worker fails to process the job, it will set the error to the context.
// Besides, the worker must call jobWg.done() if it does not put the job into jobOutCh.
func (w *regionJobBaseWorker) HandleTask(job *regionJob, _ func(*regionJob)) (err error) {
	// As we need to call job.done() after panic, we recover here rather than in worker pool.
	metricsLabel, funcInfo, _ := job.RecoverArgs()
	defer putil.Recover(metricsLabel, funcInfo, func() {
		err = errors.Errorf("region job worker panic")
		job.done(w.jobWg)
	}, false)

	failpoint.Inject("injectPanicForRegionJob", nil)

	defer func() {
		failpoint.Inject("mockJobWgDone", func(val failpoint.Value) {
			if v, ok := val.(int); ok {
				w.jobWg.Add(-v)
			}
		})
	}()

	return w.process(job)
}

func (w *regionJobBaseWorker) process(job *regionJob) error {
	ctx := w.ctx
	var peers []*metapb.Peer
	// in unit test, we may not have the real peers
	if job.region != nil && job.region.Region != nil {
		peers = job.region.Region.GetPeers()
	}
	failpoint.InjectCall("beforeExecuteRegionJob", ctx)
	metrics.GlobalSortIngestWorkerCnt.WithLabelValues("execute job").Inc()
	err := w.runJob(ctx, job)
	metrics.GlobalSortIngestWorkerCnt.WithLabelValues("execute job").Dec()

	if w.afterRunJobFn != nil {
		w.afterRunJobFn(peers)
	}
	switch job.stage {
	case regionScanned, wrote, ingested:
		select {
		case <-ctx.Done():
			job.done(w.jobWg)
			return nil
		case w.jobOutCh <- job:
		}
	case needRescan:
		newJobs, err2 := w.regenerateJobsFn(
			ctx,
			job.ingestData,
			[]engineapi.Range{job.keyRange},
			job.regionSplitSize,
			job.regionSplitKeys,
		)
		if err2 != nil {
			// Don't need to put the job back to retry, because regenerateJobsFn
			// has done the retry internally. Here just done for the "needRescan"
			// job and exit directly.
			job.done(w.jobWg)
			return err2
		}
		// 1 "needRescan" job becomes len(jobs) "regionScanned" jobs.
		newJobCnt := len(newJobs) - 1
		for newJobCnt > 0 {
			job.ref(w.jobWg)
			newJobCnt--
		}
		for _, newJob := range newJobs {
			newJob.lastRetryableErr = job.lastRetryableErr
			select {
			case <-ctx.Done():
				newJob.done(w.jobWg)
				// don't exit here, we mark done for each job and exit in
				// the outer loop
			case w.jobOutCh <- newJob:
			}
		}
	}

	return err
}

func (*regionJobBaseWorker) Close() error {
	return nil
}

// runJob handles a regionJob and tries to convert it to ingested stage.
// If non-retryable error occurs, it will return the error.
// If retryable error occurs, it will return nil and caller should check the stage
// of the regionJob to determine what to do with it.
func (w *regionJobBaseWorker) runJob(ctx context.Context, job *regionJob) error {
	failpoint.Inject("mockRunJobSucceed", func(_ failpoint.Value) {
		job.convertStageTo(regionScanned)
		failpoint.Return(nil)
	})

	if err := w.preRunJobFn(ctx, job); err != nil {
		return err
	}

	for {
		// A retried job may already be in wrote stage.
		if job.stage == regionScanned {
			if err := w.runWriteStage(ctx, job); err != nil {
				return err
			}
			if job.stage != wrote && job.stage != ingested {
				return nil
			}
		}

		// if the job is empty, it might go to ingested stage directly.
		if job.stage == wrote {
			if err := w.runIngestStage(ctx, job); err != nil {
				return err
			}
		}
		// if the stage is not ingested, it means some error happened, the job should
		// be sent back to caller to retry later, else we handle remaining data.
		if job.stage != ingested {
			return nil
		}

		if job.writeResult == nil || job.writeResult.remainingStartKey == nil {
			return nil
		}
		// partially write and ingest, update the job key range and continue
		job.keyRange.Start = job.writeResult.remainingStartKey
		job.convertStageTo(regionScanned)
	}
}

// runWriteStage advances the job to wrote (or ingested for an empty job), or
// leaves it in a retry stage with lastRetryableErr set.
func (w *regionJobBaseWorker) runWriteStage(ctx context.Context, job *regionJob) error {
	// TiKV is responsible for cleaning up any pairs written before an error.

	// If PD has not received a region heartbeat, such as after leader failover,
	// the region may have no leader. Check store ID because PD can return an
	// empty Peer instead of nil; GetStoreId handles both, and valid IDs are > 0.
	if job.region.Leader.GetStoreId() == 0 {
		job.lastRetryableErr = errdef.ErrNoLeader.GenWithStackByArgs(job.region.Region.GetId())
		job.convertStageTo(needRescan)
		return nil
	}
	res, err := w.writeWithTimeout(ctx, job)
	err = injectfailpoint.DXFRandomErrorWithOnePercentWrapper(err)
	if err != nil {
		if !w.isRetryableImportTiKVError(err) {
			return err
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()
		// currently only one case will restart write
		if strings.Contains(err.Error(), "RequestTooNew") {
			// TiKV hasn't synced the newest region info with PD, it's ok to
			// rewrite without rescan.
			job.convertStageTo(regionScanned)
		} else {
			job.convertStageTo(needRescan)
		}
		job.lastRetryableErr = err
		tidblogutil.Logger(ctx).Warn("meet retryable error when writing to TiKV",
			log.ShortError(err), zap.Stringer("job stage", job.stage))
		return nil
	}
	if res.emptyJob {
		job.convertStageTo(ingested)
	} else {
		job.writeResult = res
		job.convertStageTo(wrote)
	}
	return nil
}

// runIngestStage advances the job to ingested, or leaves it in a retry stage
// with lastRetryableErr set. A retry may leave the job in wrote stage.
func (w *regionJobBaseWorker) runIngestStage(ctx context.Context, job *regionJob) error {
	err := w.ingestFn(ctx, job)
	err = injectfailpoint.DXFRandomErrorWithOnePercentWrapper(err)
	if err != nil {
		if !w.isRetryableImportTiKVError(err) {
			return err
		}
		metrics.RetryableErrorCount.WithLabelValues(err.Error()).Inc()

		newRegion, nextStage := getNextStageOnIngestError(err)
		job.convertStageTo(nextStage)
		if newRegion != nil {
			job.region = newRegion
		}
		job.lastRetryableErr = err

		tidblogutil.Logger(ctx).Warn("meet retryable error when ingesting, will handle the job later",
			log.ShortError(err), zap.Stringer("job stage", job.stage),
			job.region.ToZapFields(),
			logutil.Key("start", job.keyRange.Start),
			logutil.Key("end", job.keyRange.End))
		return nil
	}
	job.convertStageTo(ingested)
	return nil
}

func (w *regionJobBaseWorker) writeWithTimeout(
	ctx context.Context,
	job *regionJob,
) (ret *tikvWriteResult, err error) {
	// set a timeout for the write operation, if it takes too long, we will
	// return with common.ErrWriteTooSlow and let caller retry the whole job
	// instead of being stuck forever.
	timeout := 15 * time.Minute
	failpoint.Inject("shortWaitNTimeout", func(val failpoint.Value) {
		ms := val.(int)
		timeout = time.Duration(ms) * time.Millisecond
	})
	ctx, cancel := context.WithTimeoutCause(ctx, timeout, common.ErrWriteTooSlow)
	defer cancel()

	ret, err = w.writeFn(ctx, job)
	if err == nil {
		return ret, nil
	}
	if errors.Cause(err) == context.DeadlineExceeded {
		if cause := context.Cause(ctx); goerrors.Is(cause, common.ErrWriteTooSlow) {
			tidblogutil.Logger(ctx).Info("experiencing a wait timeout while writing to TiKV")
			err = errors.Trace(cause)
		}
	}
	return ret, err
}

func (*regionJobBaseWorker) isRetryableImportTiKVError(err error) bool {
	err = errors.Cause(err)
	// io.EOF is not retryable in normal case
	// but on TiKV restart, if we're writing to TiKV(through GRPC)
	// it might return io.EOF(it's GRPC Unavailable in most case),
	// we need to retry on this error.
	// see SendMsg in https://pkg.go.dev/google.golang.org/grpc#ClientStream
	if err == io.EOF {
		return true
	}
	return common.IsRetryableError(err)
}

// objStoreRegionJobWorker is the region job worker for object storage engine.
type objStoreRegionJobWorker struct {
	*regionJobBaseWorker
	ingestCli      ingestcli.Client
	writeBatchSize int64
	bufPool        *membuf.Pool
	collector      execute.Collector
}

func (*objStoreRegionJobWorker) preRunJob(_ context.Context, _ *regionJob) error {
	// cloud engine use cloud storage, such as S3, to hold data, it's assumed to
	// have unlimited available space, so no need to check disk fullness.
	return nil
}

// we don't need to limit write speed as we write to tikv-worker.
func (w *objStoreRegionJobWorker) write(ctx context.Context, job *regionJob) (*tikvWriteResult, error) {
	firstKey, _, err := job.ingestData.GetFirstAndLastKey(job.keyRange.Start, job.keyRange.End)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if firstKey == nil {
		return &tikvWriteResult{emptyJob: true}, nil
	}

	writeCli, err := w.ingestCli.WriteClient(ctx, job.ingestData.GetTS())
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer writeCli.Close()
	dataCommitTS := job.ingestData.GetTS()
	if err := validateIngestCommitTS(dataCommitTS); err != nil {
		return nil, err
	}

	pairs := make([]*sst.Pair, 0, defaultKVBatchCount)
	size := int64(0)
	totalCount := int64(0)
	totalSize := int64(0)

	iter := job.ingestData.NewIter(ctx, job.keyRange.Start, job.keyRange.End, w.bufPool)
	//nolint: errcheck
	defer iter.Close()

	flushKVs := func() error {
		in := &ingestcli.WriteRequest{
			Pairs: pairs,
		}
		if err := writeCli.Write(in); err != nil {
			return errors.Trace(err)
		}

		if w.collector != nil {
			w.collector.Processed(size, int64(len(pairs)))
		}

		totalCount += int64(len(pairs))
		totalSize += size
		size = 0
		pairs = pairs[:0]
		iter.ReleaseBuf()
		return nil
	}

	for iter.First(); iter.Valid(); iter.Next() {
		k, v := iter.Key(), iter.Value()
		pairs = append(pairs, &sst.Pair{
			Key:   k,
			Value: v,
		})
		size += int64(len(k) + len(v))

		if size >= w.writeBatchSize {
			if err := flushKVs(); err != nil {
				return nil, errors.Trace(err)
			}
		}
	}

	if iter.Error() != nil {
		return nil, errors.Trace(iter.Error())
	}

	if len(pairs) > 0 {
		if err := flushKVs(); err != nil {
			return nil, errors.Trace(err)
		}
	}

	resp, err := writeCli.Recv()
	if err != nil {
		return nil, errors.Trace(err)
	}

	return &tikvWriteResult{
		count:            totalCount,
		totalBytes:       totalSize,
		nextGenWriteResp: resp,
	}, nil
}

func (w *objStoreRegionJobWorker) ingest(ctx context.Context, job *regionJob) error {
	in := &ingestcli.IngestRequest{
		Region:    job.region,
		WriteResp: job.writeResult.nextGenWriteResp,
	}
	err := w.ingestCli.Ingest(ctx, in)
	if err != nil {
		return err
	}
	return nil
}

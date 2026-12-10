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
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/metrics"
	putil "github.com/pingcap/tidb/pkg/util"
	"go.uber.org/atomic"
)

// util function to create atomic variable
func toAtomic(v int) atomic.Int32 {
	return *atomic.NewInt32(int32(v))
}

// regionJobWorkerFactory shares storage clients across workers; backends keep
// mutable write/ingest progress on the job rather than on the worker.
type regionJobWorkerFactory struct {
	backend   regionJobBackend
	generator regionJobGenerator
}

func (local *Ingestor) newRegionJobWorkerFactory(clusterID uint64) *regionJobWorkerFactory {
	return &regionJobWorkerFactory{
		backend:   local.newRegionJobBackend(clusterID),
		generator: regionJobGenerator{splitCli: local.splitCli, metrics: local.metrics},
	}
}

func (f *regionJobWorkerFactory) newWorker(
	ctx context.Context,
	jobFromWorkerCh chan<- *regionJob,
	jobWg *sync.WaitGroup,
	balancer *storeBalancer,
) *regionJobWorker {
	return &regionJobWorker{
		ctx:       ctx,
		jobOutCh:  jobFromWorkerCh,
		jobWg:     jobWg,
		executor:  regionJobExecutor{backend: f.backend},
		generator: f.generator,
		balancer:  balancer,
	}
}

func (local *Ingestor) newRegionJobBackend(clusterID uint64) regionJobBackend {
	cfg := local.BackendConfig.ingestionConfig()
	if kerneltype.IsNextGen() {
		tlsConfig := local.tls.TLSConfig()
		if local.nextgenHTTPCli == nil {
			local.nextgenHTTPCli = putil.ClientWithTLS(tlsConfig)
		}
		return &objStoreBackend{
			ingestCli:      ingestcli.NewClient(cfg.tiKVWorkerURL, clusterID, tlsConfig != nil, local.nextgenHTTPCli, local.splitCli),
			writeBatchSize: cfg.kvWriteBatchSize,
			bufPool:        local.bufferPool,
			collector:      local.collector,
		}
	}
	return &blockStoreBackend{
		importClientFactory:   local.importClientFactory,
		tikvCodec:             local.tikvCodec,
		pdHTTPCli:             local.pdHTTPCli,
		bufferPool:            local.bufferPool,
		writeLimiter:          local.writeLimiter,
		ingestLimiter:         &local.ingestLimiter,
		collector:             local.collector,
		writeBatchSize:        cfg.kvWriteBatchSize,
		supportMultiIngest:    local.supportMultiIngest,
		checkTiKVSpace:        cfg.shouldCheckTiKV,
		shouldCheckWriteStall: cfg.shouldCheckWriteStall,
		resourceGroupName:     cfg.resourceGroupName,
		taskType:              cfg.taskType,
	}
}

// regionJobWorker owns jobs between receiving them from the pool and publishing
// their results. Its executor and generator borrow resources owned by Ingestor.
type regionJobWorker struct {
	ctx      context.Context
	jobOutCh chan<- *regionJob
	jobWg    *sync.WaitGroup

	executor  regionJobExecutor
	generator regionJobGenerator
	balancer  *storeBalancer
}

// HandleTask releases any references still owned by the worker on failure or
// panic. Explicit sends are used because the pool callback cannot report whether
// cancellation prevented transferring a result's ownership.
func (w *regionJobWorker) HandleTask(job *regionJob, _ func(*regionJob)) (err error) {
	metricsLabel, funcInfo, _ := job.RecoverArgs()
	defer putil.Recover(metricsLabel, funcInfo, func() {
		err = errors.Errorf("region job worker panic")
	}, false)

	defer func() {
		failpoint.Inject("mockJobWgDone", func(val failpoint.Value) {
			if v, ok := val.(int); ok {
				w.jobWg.Add(-v)
			}
		})
	}()
	return w.process(job)
}

func (w *regionJobWorker) process(job *regionJob) error {
	// Cleanup follows ownership, including after one job becomes multiple jobs.
	pendingJobs := []*regionJob{job}
	defer func() {
		for _, pending := range pendingJobs {
			pending.done(w.jobWg)
		}
	}()

	err := w.execute(job)
	if job.stage == needRescan {
		newJobs, scanErr := w.generator.generate(w.ctx, job.ingestData,
			[]engineapi.Range{job.keyRange}, job.regionSplitSize, job.regionSplitKeys)
		if scanErr != nil {
			// Region scanning already retries internally.
			return scanErr
		}
		// Acquire every replacement before releasing the original or publishing
		// any result. This also releases the original when a rescan finds no data.
		for _, newJob := range newJobs {
			newJob.lastRetryableErr = job.lastRetryableErr
			newJob.ref(w.jobWg)
			pendingJobs = append(pendingJobs, newJob)
		}
		job.done(w.jobWg)
		pendingJobs = pendingJobs[1:]
	}

	for len(pendingJobs) > 0 {
		select {
		case <-w.ctx.Done():
			return nil
		case w.jobOutCh <- pendingJobs[0]:
			pendingJobs = pendingJobs[1:]
		}
	}
	return err
}

func (w *regionJobWorker) execute(job *regionJob) error {
	// Execution can clear or replace job.region, so release the original peers.
	var peers []*metapb.Peer
	if job.region != nil && job.region.Region != nil {
		peers = job.region.Region.GetPeers()
	}
	if w.balancer != nil {
		defer w.balancer.releaseStoreLoad(peers)
	}
	failpoint.Inject("injectPanicForRegionJob", nil)
	failpoint.InjectCall("beforeExecuteRegionJob", w.ctx)
	gauge := metrics.GlobalSortIngestWorkerCnt.WithLabelValues("execute job")
	gauge.Inc()
	defer gauge.Dec()
	return w.executor.runJob(w.ctx, job)
}

// Close does not release the clients and buffer pool borrowed from Ingestor.
func (*regionJobWorker) Close() error {
	return nil
}

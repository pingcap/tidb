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

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	rcmgrutil "github.com/pingcap/tidb/pkg/resourcemanager/util"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/intest"
	tidblogutil "github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// regionJobPipeline owns a single import's job handoffs and shutdown. It borrows
// immutable worker dependencies from Ingestor; all per-job progress stays on jobs.
type regionJobPipeline struct {
	producer    *regionJobProducer
	workers     *regionJobWorkerFactory
	concurrency int
}

// expose these variables to unit test.
var (
	testJobToWorkerCh = make(chan *regionJob)
	testJobWg         *sync.WaitGroup
)

func (p *regionJobPipeline) run(
	ctx context.Context,
	engine engineapi.Engine,
	regionSplitKeys [][]byte,
	regionSplitSize, regionSplitKeyCnt int64,
) error {
	/*
	 ┌─────────────────┐                   ┌─────────────┐   ┌────────────┐
	 │regionJobProducer├───jobToWorkerCh──→│storeBalancer├──→│ workerpool │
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
	// 3. The dispatcher waits for that success notification before stopping the
	//    retryer. After both producers exit, the pipeline closes jobToWorkerCh,
	//    which also stops the balancer. workGroup.Wait joins all components.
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
		generationDone  = make(chan struct{})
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
		// The pipeline closes the shared input only on drained success, after
		// both producers have stopped. Error cleanup uses cancellation: closing
		// the balancer input while it still owns jobs could close its output
		// before its sender has stopped.
		<-generationDone
		if workerCtx.Err() == nil {
			close(jobToWorkerCh)
		}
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

	// Workers must use wctx so OnError cancels their in-flight work before
	// Release waits for them to exit.
	wctx := workerpool.NewContext(workerCtx)
	pool := p.workers.newPool(wctx, &jobWg, balancer, jobToWorkerCh, jobFromWorkerCh, p.concurrency)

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
		defer close(generationDone)
		err := p.producer.run(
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

func (f *regionJobWorkerFactory) newPool(
	workerCtx context.Context,
	jobWg *sync.WaitGroup,
	balancer *storeBalancer,
	jobToWorkerCh, jobFromWorkerCh chan *regionJob,
	concurrency int,
) *workerpool.WorkerPool[*regionJob, *regionJob] {
	sourceChannel := jobToWorkerCh

	if balancer != nil {
		sourceChannel = balancer.innerJobToWorkerCh
	}

	metrics.GlobalSortIngestWorkerCnt.WithLabelValues("execute job").Set(0)

	pool := workerpool.NewWorkerPool(
		"regionJobWorkerPool",
		rcmgrutil.DistTask,
		concurrency,
		func() workerpool.Worker[*regionJob, *regionJob] {
			return f.newWorker(workerCtx, jobFromWorkerCh, jobWg, balancer)
		},
	)

	pool.SetResultSender(jobFromWorkerCh)
	pool.SetTaskReceiver(sourceChannel)
	return pool
}

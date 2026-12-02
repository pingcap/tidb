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
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	ingestclimock "github.com/pingcap/tidb/pkg/ingestor/ingestcli/mock"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	rcmgrutil "github.com/pingcap/tidb/pkg/resourcemanager/util"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type testRegionJobBackend struct {
	preRunJobFn func(context.Context, *regionJob) error
	writeFn     func(context.Context, *regionJob) (*tikvWriteResult, error)
	ingestFn    func(context.Context, *regionJob) error
}

func (b *testRegionJobBackend) preRunJob(ctx context.Context, job *regionJob) error {
	if b.preRunJobFn != nil {
		return b.preRunJobFn(ctx, job)
	}
	return nil
}

func (b *testRegionJobBackend) write(ctx context.Context, job *regionJob) (*tikvWriteResult, error) {
	if b.writeFn != nil {
		return b.writeFn(ctx, job)
	}
	return &tikvWriteResult{}, nil
}

func (b *testRegionJobBackend) ingest(ctx context.Context, job *regionJob) error {
	if b.ingestFn != nil {
		return b.ingestFn(ctx, job)
	}
	return nil
}

func newRegionJobWorkerPoolForTest(
	workerCtx context.Context,
	t *testing.T,
	preRunJobFn func(context.Context, *regionJob) error,
	writeFn func(context.Context, *regionJob) (*tikvWriteResult, error),
	ingestFn func(context.Context, *regionJob) error,
) (
	op *workerpool.WorkerPool[*regionJob, *regionJob],
	jobWg *sync.WaitGroup,
	inChan chan<- *regionJob,
	outChan <-chan *regionJob,
) {
	t.Helper()
	jobWg = &sync.WaitGroup{}
	wctx := workerpool.NewContext(workerCtx)
	jobToWorkerCh := make(chan *regionJob, 256)
	jobFromWorkerCh := make(chan *regionJob, 256)
	oldJobs := fakeRegionJobs
	t.Cleanup(func() { fakeRegionJobs = oldJobs })
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"", ""}: {jobs: []*regionJob{{}, {}, {}}},
	}
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")
	pool := workerpool.NewWorkerPool(
		"RegionJobOperator", rcmgrutil.DistTask, 4,
		func() workerpool.Worker[*regionJob, *regionJob] {
			return &regionJobWorker{
				ctx: wctx, jobOutCh: jobFromWorkerCh, jobWg: jobWg,
				executor: regionJobExecutor{backend: &testRegionJobBackend{
					preRunJobFn: preRunJobFn, writeFn: writeFn, ingestFn: ingestFn,
				}},
			}
		},
	)
	pool.SetResultSender(jobFromWorkerCh)
	pool.SetTaskReceiver(jobToWorkerCh)
	return pool, jobWg, jobToWorkerCh, jobFromWorkerCh
}

func TestRegionJobWorker(t *testing.T) {
	// All below tests are for basic functionality of the region job operator, there
	// are other tests inside local_test.go.
	// To fully run a region job, we also need the job retryer and the routine to
	// receive executed job, so we need to manually handle jobWg and jobOutCh here.

	dummyRegion := &split.RegionInfo{Region: &metapb.Region{
		Id: 1, Peers: []*metapb.Peer{{StoreId: 1}}}, Leader: &metapb.Peer{StoreId: 1},
	}

	t.Run("empty rescan releases original job", func(t *testing.T) {
		data := &refCountIngestData{}
		job := &regionJob{
			keyRange: engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:    regionScanned, ingestData: data,
			region: &split.RegionInfo{Region: &metapb.Region{Id: 1}},
		}
		var jobWg sync.WaitGroup
		job.ref(&jobWg)
		worker := &regionJobWorker{
			ctx: context.Background(), jobWg: &jobWg,
			executor: regionJobExecutor{backend: &testRegionJobBackend{}},
		}
		require.NoError(t, worker.process(job))
		require.Zero(t, data.GetRefCount())
		require.True(t, data.IsCleaned())
		jobWg.Wait()
	})

	prepareAndExecute := func(
		t *testing.T,
		generateCount int,
		job *regionJob,
		preRunFn func(ctx context.Context, job *regionJob) error,
		writeFn func(ctx context.Context, job *regionJob) (*tikvWriteResult, error),
		ingestFn func(ctx context.Context, job *regionJob) error) (<-chan *regionJob, error,
	) {
		// mock jobWg.Done() called in the worker
		testfailpoint.Enable(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockJobWgDone",
			fmt.Sprintf("return(%d)", generateCount))
		workGroup, workerCtx := util.NewErrorGroupWithRecoverWithCtx(context.Background())
		pool, jobWg, jobInCh, jobOutCh := newRegionJobWorkerPoolForTest(workerCtx, t, preRunFn, writeFn, ingestFn)

		wctx := workerpool.NewContext(workerCtx)
		workGroup.Go(func() error {
			pool.Start(wctx)
			<-wctx.Done()
			pool.Release()
			return wctx.OperatorErr()
		})

		workGroup.Go(func() error {
			jobWg.Add(1)
			jobInCh <- job
			close(jobInCh)
			jobWg.Wait()

			wctx.Cancel()
			return nil
		})

		err := workGroup.Wait()
		require.Equal(t, 0, len(jobInCh))
		return jobOutCh, err
	}

	t.Run("send job to out channel after run job", func(t *testing.T) {
		jobOutCh, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, 1, len(jobOutCh))
		outJob := <-jobOutCh
		require.Equal(t, ingested, outJob.stage)
	})

	t.Run("if the region has no leader, rescan the region", func(t *testing.T) {
		job := &regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: &split.RegionInfo{
			Region: &metapb.Region{Id: 1, Peers: []*metapb.Peer{{StoreId: 1}}},
		}}

		jobOutCh, err := prepareAndExecute(
			t, 3, job,
			nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, 3, len(jobOutCh))
		for range 3 {
			outJob := <-jobOutCh
			require.ErrorIs(t, outJob.lastRetryableErr, errdef.ErrNoLeader)
		}
	})

	t.Run("empty job", func(t *testing.T) {
		writeFn := func(ctx context.Context, job *regionJob) (*tikvWriteResult, error) {
			return &tikvWriteResult{emptyJob: true}, nil
		}
		jobOutCh, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, writeFn, nil)
		require.NoError(t, err)
		require.Equal(t, 1, len(jobOutCh))
		outJob := <-jobOutCh
		require.Equal(t, ingested, outJob.stage)
		require.Nil(t, outJob.writeResult)
	})

	t.Run("meet non-retryable error during ingest", func(t *testing.T) {
		ingestFn := func(ctx context.Context, job *regionJob) error {
			return &ingestcli.IngestAPIError{Err: errdef.ErrKVDiskFull}
		}
		jobOutCh, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, nil, ingestFn)
		require.ErrorIs(t, err, errdef.ErrKVDiskFull)
		require.Equal(t, 1, len(jobOutCh))
		outJob := <-jobOutCh
		// the job is left in wrote stage
		require.Equal(t, wrote, outJob.stage)
		require.Nil(t, outJob.lastRetryableErr)
	})

	t.Run("retry job from regionScanned", func(t *testing.T) {
		ingestFn := func(ctx context.Context, job *regionJob) error {
			return &ingestcli.IngestAPIError{Err: errdef.ErrKVIngestFailed}
		}
		jobOutCh, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, nil, ingestFn)
		require.NoError(t, err)
		require.Equal(t, 1, len(jobOutCh))
		outJob := <-jobOutCh
		require.Equal(t, regionScanned, outJob.stage)
		require.Nil(t, outJob.writeResult)
		require.Same(t, dummyRegion, outJob.region)
		require.ErrorIs(t, outJob.lastRetryableErr, errdef.ErrKVIngestFailed)
	})

	t.Run("retry job from regionScanned, and region got from the ingest error", func(t *testing.T) {
		ingestFn := func(ctx context.Context, job *regionJob) error {
			return &ingestcli.IngestAPIError{Err: errdef.ErrKVEpochNotMatch, NewRegion: &split.RegionInfo{Region: &metapb.Region{Id: 123}}}
		}
		jobOutCh, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, nil, ingestFn)
		require.NoError(t, err)
		require.Equal(t, 1, len(jobOutCh))
		outJob := <-jobOutCh
		require.Equal(t, regionScanned, outJob.stage)
		require.Nil(t, outJob.writeResult)
		require.ErrorIs(t, outJob.lastRetryableErr, errdef.ErrKVEpochNotMatch)
		require.Equal(t, &split.RegionInfo{Region: &metapb.Region{Id: 123}}, outJob.region)
	})

	t.Run("busy ingest returns without retrying or advancing the remaining range", func(t *testing.T) {
		data := &Engine{}
		writeResult := &tikvWriteResult{totalBytes: 10, count: 1, remainingStartKey: []byte("m")}
		job := &regionJob{
			keyRange:    engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:       wrote,
			region:      dummyRegion,
			ingestData:  data,
			writeResult: writeResult,
		}
		var preRunCalls, writeCalls, ingestCalls int
		backend := &testRegionJobBackend{
			preRunJobFn: func(context.Context, *regionJob) error {
				preRunCalls++
				return nil
			},
			writeFn: func(context.Context, *regionJob) (*tikvWriteResult, error) {
				writeCalls++
				return &tikvWriteResult{}, nil
			},
			ingestFn: func(context.Context, *regionJob) error {
				ingestCalls++
				if ingestCalls == 1 {
					return &ingestcli.IngestAPIError{Err: errdef.ErrKVServerIsBusy}
				}
				return nil
			},
		}
		executor := regionJobExecutor{backend: backend}
		require.NoError(t, executor.runJob(context.Background(), job))
		require.Equal(t, 1, preRunCalls)
		require.Zero(t, writeCalls)
		require.Equal(t, 1, ingestCalls)
		require.Equal(t, wrote, job.stage)
		require.Same(t, writeResult, job.writeResult)
		require.Equal(t, []byte("a"), job.keyRange.Start)
		require.ErrorIs(t, job.lastRetryableErr, errdef.ErrKVServerIsBusy)
		size, count := data.ImportedStatistics()
		require.Zero(t, size)
		require.Zero(t, count)
	})

	t.Run("partial ingest finishes before continuing without rerunning preRun", func(t *testing.T) {
		data := &Engine{}
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			region:     dummyRegion,
			ingestData: data,
		}
		var calls []string
		backend := &testRegionJobBackend{
			preRunJobFn: func(context.Context, *regionJob) error {
				calls = append(calls, "preRun")
				return nil
			},
			writeFn: func(_ context.Context, job *regionJob) (*tikvWriteResult, error) {
				calls = append(calls, "write:"+string(job.keyRange.Start))
				require.Nil(t, job.writeResult)
				result := &tikvWriteResult{totalBytes: 10, count: 1}
				if string(job.keyRange.Start) == "a" {
					result.remainingStartKey = []byte("m")
				} else {
					size, count := data.ImportedStatistics()
					require.EqualValues(t, 10, size)
					require.EqualValues(t, 1, count)
				}
				return result, nil
			},
			ingestFn: func(_ context.Context, job *regionJob) error {
				calls = append(calls, "ingest:"+string(job.keyRange.Start))
				return nil
			},
		}
		executor := regionJobExecutor{backend: backend}
		require.NoError(t, executor.runJob(context.Background(), job))
		require.Equal(t, []string{"preRun", "write:a", "ingest:a", "write:m", "ingest:m"}, calls)
		require.Equal(t, ingested, job.stage)
		require.Equal(t, []byte("m"), job.keyRange.Start)
		size, count := data.ImportedStatistics()
		require.EqualValues(t, 20, size)
		require.EqualValues(t, 2, count)
	})

	t.Run("regenerate jobs", func(t *testing.T) {
		ingestFn := func(ctx context.Context, job *regionJob) error {
			return &ingestcli.IngestAPIError{Err: errdef.ErrKVNotLeader}
		}
		// put int 1 job, and generate 2 more jobs from regenerateFunc.
		jobOutCh, err := prepareAndExecute(
			t, 3,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			nil, nil, ingestFn)
		require.NoError(t, err)
		require.Equal(t, 3, len(jobOutCh))
	})

	t.Run("local write prewrite fail", func(t *testing.T) {
		preRunFn := func(ctx context.Context, job *regionJob) error {
			return errors.New("the remaining storage capacity of TiKV is less than 10%%; please increase the storage capacity of TiKV and try again")
		}
		_, err := prepareAndExecute(
			t, 1,
			&regionJob{stage: regionScanned, ingestData: mockIngestData{}, region: dummyRegion},
			preRunFn, nil, nil)
		require.Error(t, err)
		require.Regexp(t, "the remaining storage capacity of TiKV.*", err.Error())
	})
}

func TestIsRetryableTiKVWriteError(t *testing.T) {
	w := &regionJobExecutor{}
	require.True(t, w.isRetryableImportTiKVError(io.EOF))
	require.True(t, w.isRetryableImportTiKVError(errors.Trace(io.EOF)))
}

func TestRegionJobWorkerRescan(t *testing.T) {
	for _, count := range []int{1, 3} {
		for _, outcome := range []string{"success", "cancel", "panic"} {
			t.Run(fmt.Sprintf("%d replacements/%s", count, outcome), func(t *testing.T) {
				data := &refCountIngestData{mockIngestData: mockIngestData{
					{[]byte("a"), []byte("a")}, {[]byte("x"), []byte("x")},
				}}
				regions := make(map[uint64]*split.RegionInfo, count)
				for i := range count {
					peer := &metapb.Peer{Id: 1, StoreId: 1}
					r := &metapb.Region{Id: uint64(i + 1), Peers: []*metapb.Peer{peer}}
					if i > 0 {
						r.StartKey = codec.EncodeBytes(nil, []byte{byte('a' + i)})
					}
					if i+1 < count {
						r.EndKey = codec.EncodeBytes(nil, []byte{byte('a' + i + 1)})
					}
					regions[r.Id] = &split.RegionInfo{Region: r, Leader: peer}
				}
				var jobWg sync.WaitGroup
				job := &regionJob{
					keyRange: engineapi.Range{Start: []byte("a"), End: []byte("z")},
					stage:    regionScanned, ingestData: data,
					region: &split.RegionInfo{Region: &metapb.Region{Peers: []*metapb.Peer{{StoreId: 9}}}},
				}
				job.ref(&jobWg)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				out := make(chan *regionJob)
				balancer := &storeBalancer{}
				balancer.storeLoadMap.Store(uint64(9), 1)
				worker := &regionJobWorker{
					ctx: ctx, jobWg: &jobWg, jobOutCh: out, balancer: balancer,
					executor:  regionJobExecutor{backend: &testRegionJobBackend{}},
					generator: regionJobGenerator{splitCli: newTestSplitClient(nil, regions, uint64(count+1), nil)},
				}
				if outcome == "panic" {
					// Sending to a closed result channel panics after all replacement
					// references have been acquired and the original has been released.
					close(out)
					require.ErrorContains(t, worker.HandleTask(job, nil), "region job worker panic")
				} else {
					done := make(chan error, 1)
					go func() { done <- worker.HandleTask(job, nil) }()
					var first *regionJob
					select {
					case first = <-out:
					case err := <-done:
						require.NoError(t, err)
						t.Fatal("worker returned without publishing a replacement")
					}
					require.EqualValues(t, count, data.GetRefCount())
					require.False(t, data.IsCleaned())
					require.ErrorIs(t, first.lastRetryableErr, errdef.ErrNoLeader)
					first.done(&jobWg)
					if outcome == "cancel" {
						cancel()
					} else {
						for range count - 1 {
							(<-out).done(&jobWg)
						}
					}
					require.NoError(t, <-done)
				}
				require.Zero(t, data.GetRefCount())
				require.True(t, data.IsCleaned())
				jobWg.Wait()
				load, _ := balancer.storeLoadMap.Load(uint64(9))
				require.Zero(t, load)
			})
		}
	}
}

func TestCloudRegionJobWorker(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockIngestCli := ingestclimock.NewMockClient(ctrl)

	cloudW := &objStoreBackend{
		ingestCli:      mockIngestCli,
		writeBatchSize: 8,
		bufPool:        nil,
	}
	executor := regionJobExecutor{backend: cloudW}

	t.Run("another worker can resume a written job", func(t *testing.T) {
		firstClient := ingestclimock.NewMockClient(ctrl)
		secondClient := ingestclimock.NewMockClient(ctrl)
		writeClient := ingestclimock.NewMockWriteClient(ctrl)
		writeResponse := &ingestcli.WriteResponse{}
		job := &regionJob{
			keyRange: engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:    regionScanned,
			region: &split.RegionInfo{
				Region: &metapb.Region{Id: 1}, Leader: &metapb.Peer{StoreId: 1},
			},
			ingestData: mockIngestData{{[]byte("a"), []byte("value")}},
		}
		first := regionJobExecutor{backend: &objStoreBackend{ingestCli: firstClient, writeBatchSize: 8}}
		second := regionJobExecutor{backend: &objStoreBackend{ingestCli: secondClient, writeBatchSize: 8}}
		firstClient.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(writeClient, nil)
		writeClient.EXPECT().Write(gomock.Any()).Return(nil)
		writeClient.EXPECT().Recv().Return(writeResponse, nil)
		writeClient.EXPECT().Close()
		ingestRequest := &ingestcli.IngestRequest{Region: job.region, WriteResp: writeResponse}
		firstClient.EXPECT().Ingest(gomock.Any(), ingestRequest).
			Return(&ingestcli.IngestAPIError{Err: errdef.ErrKVServerIsBusy})
		require.NoError(t, first.runJob(context.Background(), job))
		require.Equal(t, wrote, job.stage)
		require.Same(t, writeResponse, job.writeResult.nextGenWriteResp)
		secondClient.EXPECT().Ingest(gomock.Any(), ingestRequest).Return(nil)
		require.NoError(t, second.runJob(context.Background(), job))
		require.Equal(t, ingested, job.stage)
	})

	t.Run("empty job", func(t *testing.T) {
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			ingestData: mockIngestData{},
		}
		writeRes, err := cloudW.write(context.Background(), job)
		require.NoError(t, err)
		require.True(t, writeRes.emptyJob)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("failed to create ingest client", func(t *testing.T) {
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			ingestData: mockIngestData{{[]byte("a"), []byte("a")}},
		}
		mockIngestCli.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock error"))
		writeRes, err := cloudW.write(context.Background(), job)
		require.ErrorContains(t, err, "mock error")
		require.Nil(t, writeRes)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("timeout while creating ingest client should be handled by runJob wrapper", func(t *testing.T) {
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			ingestData: mockIngestData{{[]byte("a"), []byte("a")}},
			region: &split.RegionInfo{Region: &metapb.Region{
				Id: 1, Peers: []*metapb.Peer{{StoreId: 1}},
			}, Leader: &metapb.Peer{StoreId: 1}},
		}
		mockIngestCli.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(nil, context.DeadlineExceeded)
		ctx, cancel := context.WithTimeoutCause(context.Background(), 0, common.ErrWriteTooSlow)
		defer cancel()
		err := executor.runJob(ctx, job)
		require.NoError(t, err)
		require.Equal(t, needRescan, job.stage)
		require.ErrorIs(t, job.lastRetryableErr, common.ErrWriteTooSlow)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("failed to write data", func(t *testing.T) {
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			ingestData: mockIngestData{{[]byte("a"), []byte("a")}},
		}
		writeCli := ingestclimock.NewMockWriteClient(ctrl)
		mockIngestCli.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(writeCli, nil)
		writeCli.EXPECT().Write(gomock.Any()).Return(errors.New("mock error"))
		writeCli.EXPECT().Close()
		writeRes, err := cloudW.write(context.Background(), job)
		require.ErrorContains(t, err, "mock error")
		require.Nil(t, writeRes)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("failed to closeAndRecv", func(t *testing.T) {
		job := &regionJob{
			keyRange:   engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:      regionScanned,
			ingestData: mockIngestData{{[]byte("a"), []byte("a")}},
		}
		writeCli := ingestclimock.NewMockWriteClient(ctrl)
		mockIngestCli.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(writeCli, nil)
		writeCli.EXPECT().Write(gomock.Any()).Return(nil)
		writeCli.EXPECT().Recv().Return(nil, errors.New("mock error"))
		writeCli.EXPECT().Close()
		resp, err := cloudW.write(context.Background(), job)
		require.ErrorContains(t, err, "mock error")
		require.Nil(t, resp)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("write data success, and we have trailing pairs after iteration loop", func(t *testing.T) {
		job := &regionJob{
			keyRange: engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:    regionScanned,
			ingestData: mockIngestData{
				{[]byte("aa"), []byte("aaaa")},
				{[]byte("ab"), []byte("abab")},
				{[]byte("ac"), []byte("acac")},
			},
		}
		writeCli := ingestclimock.NewMockWriteClient(ctrl)
		mockIngestCli.EXPECT().WriteClient(gomock.Any(), gomock.Any()).Return(writeCli, nil)
		writeCli.EXPECT().Write(gomock.Any()).Return(nil)
		writeCli.EXPECT().Write(gomock.Any()).Return(nil)
		writeCli.EXPECT().Recv().Return(&ingestcli.WriteResponse{}, nil)
		writeCli.EXPECT().Close()
		res, err := cloudW.write(context.Background(), job)
		require.NoError(t, err)
		require.EqualValues(t, 3, res.count)
		require.EqualValues(t, 18, res.totalBytes)
		require.True(t, ctrl.Satisfied())
	})

	t.Run("ingest failed", func(t *testing.T) {
		job := &regionJob{
			keyRange:    engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:       wrote,
			ingestData:  mockIngestData{},
			writeResult: &tikvWriteResult{},
		}
		mockIngestCli.EXPECT().Ingest(gomock.Any(), gomock.Any()).Return(errors.New("mock error"))
		err := cloudW.ingest(context.Background(), job)
		require.ErrorContains(t, err, "mock error")
		require.True(t, ctrl.Satisfied())
	})

	t.Run("ingest success", func(t *testing.T) {
		job := &regionJob{
			keyRange:    engineapi.Range{Start: []byte("a"), End: []byte("z")},
			stage:       wrote,
			ingestData:  mockIngestData{},
			writeResult: &tikvWriteResult{},
		}
		mockIngestCli.EXPECT().Ingest(gomock.Any(), gomock.Any()).Return(nil)
		err := cloudW.ingest(context.Background(), job)
		require.NoError(t, err)
		require.True(t, ctrl.Satisfied())
	})
}

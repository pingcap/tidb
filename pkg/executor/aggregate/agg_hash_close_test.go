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

package aggregate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/executor/aggfuncs"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
	"github.com/twmb/murmur3"
)

type testCallbackAction struct {
	memory.BaseOOMAction
	onExceed func()
}

func (a *testCallbackAction) Action(*memory.Tracker) {
	a.onExceed()
}

func (*testCallbackAction) GetPriority() int64 {
	return memory.DefPanicPriority
}

type errChildExec struct {
	exec.BaseExecutor
	err   error
	calls atomic.Int32
}

func (e *errChildExec) Next(_ context.Context, _ *chunk.Chunk) error {
	e.calls.Add(1)
	return e.err
}

func TestHashAggCloseUnblocksFullFinalOutputCh(t *testing.T) {
	ctx := mock.NewContext()
	synctest.Test(t, func(t *testing.T) {
		memTracker := memory.NewTracker(-1, -1)
		spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
		require.NoError(t, err)

		child := &errChildExec{
			BaseExecutor: exec.NewBaseExecutor(ctx, nil, 0),
			err:          errors.New("child err"),
		}
		e := &HashAggExec{
			BaseExecutor:      exec.NewBaseExecutor(ctx, nil, 0, child),
			memTracker:        memTracker,
			inputCh:           make(chan *HashAggInput, 1),
			finishCh:          make(chan struct{}, 1),
			finalOutputCh:     make(chan *AfFinalResult, 2),
			partialInputChs:   []chan *chunk.Chunk{make(chan *chunk.Chunk, 1)},
			partialOutputChs:  []chan aggfuncs.AggPartialResultMapper{make(chan aggfuncs.AggPartialResultMapper, 1)},
			inflightChunkSync: &sync.WaitGroup{},
			spillHelper:       spillHelper,
			parallelExecValid: true,
		}
		e.prepared.Store(true)

		fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
		inputChk := chunk.NewChunkWithCapacity(fieldTypes, 1)
		e.memTracker.Consume(inputChk.MemoryUsage())
		e.inputCh <- &HashAggInput{chk: inputChk, giveBackCh: e.partialInputChs[0]}

		// Fill finalOutputCh completely so subsequent sends must block until Close() runs.
		for range cap(e.finalOutputCh) {
			e.finalOutputCh <- &AfFinalResult{err: errors.New("filled")}
		}
		require.Equal(t, cap(e.finalOutputCh), len(e.finalOutputCh))

		var fetcherWG, partialWG sync.WaitGroup
		fetcherWG.Add(1)
		partialWG.Add(1)

		fetcherExited := make(chan struct{})
		go func() {
			defer close(fetcherExited)
			e.fetchChildData(context.Background(), &fetcherWG)
		}()
		// Let fetchChildData call child.Next() and block on full finalOutputCh before worker.processError sets spillHelper's error flag.
		synctest.Wait()

		worker := HashAggPartialWorker{
			baseHashAggWorker: newBaseHashAggWorker(e.finishCh, nil, 32, memTracker),
			globalOutputCh:    e.finalOutputCh,
			spillHelper:       spillHelper,
		}
		workerExited := make(chan struct{})
		go func() {
			defer func() {
				close(workerExited)
				partialWG.Done()
			}()
			worker.processError(errors.New("worker err"))
		}()

		go e.waitPartialWorkerAndCloseOutputChs(&partialWG)
		go e.waitAllWorkersAndCloseFinalOutputCh(&fetcherWG, &partialWG)

		// Wait until all goroutines are durably blocked (fetcher & worker on full finalOutputCh,
		// waiters on WaitGroups).
		synctest.Wait()

		select {
		case <-fetcherExited:
			require.Fail(t, "fetcher should remain blocked on full finalOutputCh before Close")
		default:
		}
		select {
		case <-workerExited:
			require.Fail(t, "worker should remain blocked on full finalOutputCh before Close")
		default:
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- e.Close()
		}()

		deadline := time.After(5 * time.Second)
		for _, ch := range []chan struct{}{fetcherExited, workerExited} {
			select {
			case <-ch:
			case <-deadline:
				require.Fail(t, "worker remained blocked after HashAggExec.Close()")
			}
		}
		select {
		case err := <-closeDone:
			require.NoError(t, err)
		case <-deadline:
			require.Fail(t, "HashAggExec.Close() deadlocked while finalOutputCh was full")
		}
		synctest.Wait()
		require.False(t, e.IsInvalidMemoryUsageTrackingForTest())
	})
}

func TestHashAggSpillIfNeedRechecksAfterInflightWait(t *testing.T) {
	t.Run("finishCh_closed_during_wait", func(t *testing.T) {
		ctx := mock.NewContext()
		synctest.Test(t, func(t *testing.T) {
			spillHelper, err := newSpillHelper(memory.NewTracker(-1, -1), nil, nil, nil, nil)
			require.NoError(t, err)
			spillHelper.lock.status = needSpill

			e := &HashAggExec{
				BaseExecutor:      exec.NewBaseExecutor(ctx, nil, 0),
				finishCh:          make(chan struct{}, 1),
				inflightChunkSync: &sync.WaitGroup{},
				spillHelper:       spillHelper,
			}
			e.inflightChunkSync.Add(1)

			resCh := make(chan bool, 1)
			go func() {
				resCh <- e.spillIfNeed()
			}()

			// Wait until spillIfNeed() has passed the initial check and is durably blocked in inflightChunkSync.Wait().
			synctest.Wait()
			select {
			case <-resCh:
				require.Fail(t, "spillIfNeed should wait for inflightChunkSync before proceeding")
			default:
			}

			close(e.finishCh)
			e.inflightChunkSync.Done()
			synctest.Wait()

			select {
			case shouldStop := <-resCh:
				require.True(t, shouldStop)
			default:
				require.Fail(t, "spillIfNeed did not return after inflightChunkSync.Done()")
			}
			// Status must remain needSpill, proving e.spill() was not started.
			require.True(t, e.spillHelper.checkNeedSpill())
		})
	})

	t.Run("partial_worker_panic_during_wait", func(t *testing.T) {
		ctx := mock.NewContext()
		synctest.Test(t, func(t *testing.T) {
			memTracker := memory.NewTracker(-1, 1)
			memTracker.SetActionOnExceed(&testCallbackAction{onExceed: func() {
				panic("oom during partial worker")
			}})

			spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
			require.NoError(t, err)
			spillHelper.lock.status = needSpill

			inflightSync := &sync.WaitGroup{}
			inflightSync.Add(1)

			fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
			inputCh := make(chan *chunk.Chunk, 1)
			giveBackCh := make(chan *HashAggInput, 1)
			finishCh := make(chan struct{}, 1)

			worker := HashAggPartialWorker{
				baseHashAggWorker: newBaseHashAggWorker(finishCh, nil, 32, memTracker),
				ctx:               ctx,
				inputCh:           inputCh,
				giveBackCh:        giveBackCh,
				partialResultsMap: []aggfuncs.AggPartialResultMapper{aggfuncs.NewAggPartialResultMapper()},
				groupByItems: []expression.Expression{
					&expression.Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)},
				},
				chk:               chunk.NewChunkWithCapacity(fieldTypes, 32),
				spillHelper:       spillHelper,
				inflightChunkSync: inflightSync,
			}

			e := &HashAggExec{
				BaseExecutor:      exec.NewBaseExecutor(ctx, nil, 0),
				finishCh:          finishCh,
				inflightChunkSync: inflightSync,
				spillHelper:       spillHelper,
			}

			resCh := make(chan bool, 1)
			go func() {
				resCh <- e.spillIfNeed()
			}()

			// Pause the outer recover handler so we verify spillHelper.setError() runs before inflightChunkSync.Done().
			allowOuterRecover := make(chan struct{})
			recoveredCh := make(chan any, 1)
			go func() {
				defer func() {
					<-allowOuterRecover
					recoveredCh <- recover()
				}()
				hasError := false
				needShuffle := false
				worker.fetchChunkAndProcess(ctx, &hasError, &needShuffle)
			}()

			// Wait until spillIfNeed() is blocked in inflightChunkSync.Wait() and worker is blocked in getChildInput().
			synctest.Wait()
			select {
			case <-resCh:
				require.Fail(t, "spillIfNeed should wait for inflightChunkSync before proceeding")
			default:
			}

			chk := chunk.NewChunkWithCapacity(fieldTypes, 1)
			chk.AppendInt64(0, 42)
			inputCh <- chk
			synctest.Wait()

			select {
			case shouldStop := <-resCh:
				require.True(t, shouldStop)
			default:
				require.Fail(t, "spillIfNeed did not return after partial worker panic")
			}
			require.True(t, spillHelper.checkError())
			// Status must remain needSpill, proving e.spill() was not started with incomplete partial results.
			require.True(t, spillHelper.checkNeedSpill())

			close(allowOuterRecover)
			synctest.Wait()
			select {
			case r := <-recoveredCh:
				require.Equal(t, "oom during partial worker", r)
			default:
				require.Fail(t, "partial worker outer recover did not complete")
			}
		})
	})
}

func TestHashAggFinalWorkerNoDuplicateSendOnClose(t *testing.T) {
	ctx := mock.NewContext()
	synctest.Test(t, func(t *testing.T) {
		memTracker := memory.NewTracker(-1, -1)
		spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
		require.NoError(t, err)

		finishCh := make(chan struct{}, 1)
		outputCh := make(chan *AfFinalResult, 4)
		holderCh := make(chan *chunk.Chunk, 1)
		holderCh <- chunk.NewChunkWithCapacity(nil, 1)

		partialMap := aggfuncs.NewAggPartialResultMapper()
		partialMap.Set("k1", nil)
		partialMap.Set("k2", nil)

		worker := HashAggFinalWorker{
			baseHashAggWorker:   newBaseHashAggWorker(finishCh, nil, 1, memTracker),
			partialResultMap:    partialMap,
			outputCh:            outputCh,
			finalResultHolderCh: holderCh,
			spillHelper:         spillHelper,
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			worker.sendFinalResult(ctx)
		}()

		// Wait until the first full chunk is sent and sendFinalResult blocks in receiveFinalResultHolder().
		synctest.Wait()
		require.Equal(t, 1, len(outputCh))
		select {
		case <-done:
			require.Fail(t, "sendFinalResult should wait for finalResultHolderCh before exiting")
		default:
		}

		// Close finishCh; sendFinalResult must exit without publishing a duplicate trailing chunk.
		close(finishCh)
		synctest.Wait()
		select {
		case <-done:
		default:
			require.Fail(t, "sendFinalResult did not exit after finishCh closed")
		}
		require.Equal(t, 1, len(outputCh))
	})
}

func TestHashAggPartialWorkerFinalizeReleasesDrainedChunkMem(t *testing.T) {
	memTracker := memory.NewTracker(-1, -1)
	spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
	require.NoError(t, err)

	fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
	chk := chunk.NewChunkWithCapacity(fieldTypes, 4)
	chk.AppendInt64(0, 1)
	chkMem := chk.MemoryUsage()
	require.Greater(t, chkMem, int64(0))

	memTracker.Consume(chkMem)
	require.Equal(t, chkMem, memTracker.BytesConsumed())

	inputCh := make(chan *chunk.Chunk, 1)
	inputCh <- chk
	close(inputCh)

	inflightSync := &sync.WaitGroup{}
	inflightSync.Add(1)

	worker := HashAggPartialWorker{
		baseHashAggWorker: newBaseHashAggWorker(make(chan struct{}, 1), nil, 4, memTracker),
		inputCh:           inputCh,
		spillHelper:       spillHelper,
		inflightChunkSync: inflightSync,
	}

	worker.finalizeWorkerProcess(false, 1, true)
	inflightSync.Wait()
	require.Zero(t, memTracker.BytesConsumed())
}

func TestHashAggPartialWorkerSpillStopsOnShutdownOrError(t *testing.T) {
	cases := []struct {
		name           string
		midSpill       bool
		expectedChunks int
		expectErrMsg   string
		trigger        func(ctx *mock.Context, finishCh chan struct{}, spillHelper *parallelHashAggSpillHelper)
	}{
		{
			name:           "finishCh_closed_before_start",
			expectedChunks: 0,
			trigger: func(_ *mock.Context, finishCh chan struct{}, _ *parallelHashAggSpillHelper) {
				close(finishCh)
			},
		},
		{
			name:           "peer_error_before_start",
			expectedChunks: 0,
			trigger: func(_ *mock.Context, _ chan struct{}, spillHelper *parallelHashAggSpillHelper) {
				spillHelper.setError()
			},
		},
		{
			name:           "finishCh_closed_mid_spill",
			midSpill:       true,
			expectedChunks: 1,
			trigger: func(_ *mock.Context, finishCh chan struct{}, _ *parallelHashAggSpillHelper) {
				close(finishCh)
			},
		},
		{
			name:           "peer_error_mid_spill",
			midSpill:       true,
			expectedChunks: 1,
			trigger: func(_ *mock.Context, _ chan struct{}, spillHelper *parallelHashAggSpillHelper) {
				spillHelper.setError()
			},
		},
		{
			name:           "sql_killer_mid_spill",
			midSpill:       true,
			expectedChunks: 1,
			expectErrMsg:   "Query execution was interrupted",
			trigger: func(ctx *mock.Context, _ chan struct{}, _ *parallelHashAggSpillHelper) {
				ctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
			},
		},
	}

	// Collect 3 keys hashing to partition 0 so maxChunkSize=1 produces 3 full batches in one partition.
	samePartitionKeys := make([]string, 0, 3)
	for i := 0; len(samePartitionKeys) < 3; i++ {
		k := fmt.Sprintf("k%d", i)
		if int(murmur3.Sum32([]byte(k)))%spilledPartitionNum == 0 {
			samePartitionKeys = append(samePartitionKeys, k)
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(conf *config.Config) {
				conf.TempStoragePath = t.TempDir()
			})

			ctx := mock.NewContext()
			ctx.GetSessionVars().SQLKiller.ConnID.Store(1)
			memTracker := memory.NewTracker(-1, -1)
			spillFieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeString)}
			spillHelper, err := newSpillHelper(memTracker, nil, nil, func() *chunk.Chunk {
				return chunk.New(spillFieldTypes, 1, 1)
			}, spillFieldTypes)
			require.NoError(t, err)

			finishCh := make(chan struct{}, 1)
			var writes atomic.Int32
			var triggerOnce sync.Once
			diskTracker := memory.NewTracker(-1, 1)
			if tc.midSpill {
				diskTracker.SetActionOnExceed(&testCallbackAction{onExceed: func() {
					writes.Add(1)
					triggerOnce.Do(func() {
						tc.trigger(ctx, finishCh, spillHelper)
					})
				}})
			} else {
				diskTracker.SetActionOnExceed(&testCallbackAction{onExceed: func() {
					panic("unexpected disk write after stop")
				}})
			}
			spillHelper.diskTracker = diskTracker

			partialMap := aggfuncs.NewAggPartialResultMapper()
			for _, k := range samePartitionKeys {
				partialMap.Set(k, nil)
			}

			worker := HashAggPartialWorker{
				baseHashAggWorker: newBaseHashAggWorker(finishCh, nil, 1, memTracker),
				ctx:               ctx,
				partialResultsMap: []aggfuncs.AggPartialResultMapper{partialMap},
				spillHelper:       spillHelper,
			}
			worker.partialResultsMapMem.Store(100)
			memTracker.Consume(100)
			t.Cleanup(func() {
				for _, io := range worker.spilledChunksIO {
					if io != nil {
						io.Close()
					}
				}
			})

			if !tc.midSpill {
				tc.trigger(ctx, finishCh, spillHelper)
			}
			err = worker.spillDataToDiskImpl()
			if tc.expectErrMsg != "" {
				require.ErrorContains(t, err, tc.expectErrMsg)
			} else {
				require.NoError(t, err)
			}

			totalChunks := 0
			for _, io := range worker.spilledChunksIO {
				if io != nil {
					totalChunks += io.NumChunks()
				}
			}
			require.Equal(t, tc.expectedChunks, totalChunks)
			if tc.midSpill {
				require.Equal(t, int32(1), writes.Load())
			}
			require.Zero(t, memTracker.BytesConsumed())
			require.Zero(t, worker.partialResultsMapMem.Load())
		})
	}
}

func TestHashAggFetchChildDataStopsBeforeNextWhenSignaled(t *testing.T) {
	cases := []struct {
		name         string
		expectErrMsg string
		setup        func(ctx *mock.Context, finishCh chan struct{}, spillHelper *parallelHashAggSpillHelper)
	}{
		{
			name: "finishCh_closed",
			setup: func(_ *mock.Context, finishCh chan struct{}, _ *parallelHashAggSpillHelper) {
				close(finishCh)
			},
		},
		{
			name: "worker_error_set",
			setup: func(_ *mock.Context, _ chan struct{}, spillHelper *parallelHashAggSpillHelper) {
				spillHelper.setError()
			},
		},
		{
			name:         "sql_killer_signaled",
			expectErrMsg: "Query execution was interrupted",
			setup: func(ctx *mock.Context, _ chan struct{}, _ *parallelHashAggSpillHelper) {
				ctx.GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := mock.NewContext()
			ctx.GetSessionVars().SQLKiller.ConnID.Store(1)
			memTracker := memory.NewTracker(-1, -1)
			spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
			require.NoError(t, err)

			child := &errChildExec{
				BaseExecutor: exec.NewBaseExecutor(ctx, nil, 0),
				err:          errors.New("child should not be called"),
			}
			e := &HashAggExec{
				BaseExecutor:      exec.NewBaseExecutor(ctx, nil, 0, child),
				memTracker:        memTracker,
				inputCh:           make(chan *HashAggInput, 1),
				finishCh:          make(chan struct{}, 1),
				finalOutputCh:     make(chan *AfFinalResult, 2),
				partialInputChs:   []chan *chunk.Chunk{make(chan *chunk.Chunk, 1)},
				inflightChunkSync: &sync.WaitGroup{},
				spillHelper:       spillHelper,
			}

			fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
			inputChk := chunk.NewChunkWithCapacity(fieldTypes, 1)
			memTracker.Consume(inputChk.MemoryUsage())
			e.inputCh <- &HashAggInput{chk: inputChk, giveBackCh: e.partialInputChs[0]}

			tc.setup(ctx, e.finishCh, spillHelper)

			var wg sync.WaitGroup
			wg.Add(1)
			e.fetchChildData(context.Background(), &wg)
			wg.Wait()

			// Drain any unpopped inputCh item (matching waitPartialWorkerAndCloseOutputChs).
			close(e.inputCh)
			for input := range e.inputCh {
				memTracker.Consume(-input.chk.MemoryUsage())
			}

			require.Zero(t, child.calls.Load())
			require.Zero(t, memTracker.BytesConsumed())
			if tc.expectErrMsg != "" {
				require.True(t, spillHelper.checkError())
				require.Equal(t, 1, len(e.finalOutputCh))
				res := <-e.finalOutputCh
				require.ErrorContains(t, res.err, tc.expectErrMsg)
			}
		})
	}

	t.Run("worker_error_while_waiting_in_select", func(t *testing.T) {
		ctx := mock.NewContext()
		synctest.Test(t, func(t *testing.T) {
			memTracker := memory.NewTracker(-1, -1)
			spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
			require.NoError(t, err)

			child := &errChildExec{
				BaseExecutor: exec.NewBaseExecutor(ctx, nil, 0),
				err:          errors.New("child should not be called"),
			}
			e := &HashAggExec{
				BaseExecutor:      exec.NewBaseExecutor(ctx, nil, 0, child),
				memTracker:        memTracker,
				inputCh:           make(chan *HashAggInput, 1),
				finishCh:          make(chan struct{}, 1),
				finalOutputCh:     make(chan *AfFinalResult, 2),
				partialInputChs:   []chan *chunk.Chunk{make(chan *chunk.Chunk, 1)},
				inflightChunkSync: &sync.WaitGroup{},
				spillHelper:       spillHelper,
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go e.fetchChildData(context.Background(), &wg)

			// Wait until fetchChildData is durably blocked in select waiting for inputCh.
			synctest.Wait()

			fieldTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
			inputChk := chunk.NewChunkWithCapacity(fieldTypes, 1)
			memTracker.Consume(inputChk.MemoryUsage())
			spillHelper.setError()
			e.inputCh <- &HashAggInput{chk: inputChk, giveBackCh: e.partialInputChs[0]}

			wg.Wait()
			require.Zero(t, child.calls.Load())
			require.Zero(t, memTracker.BytesConsumed())
		})
	})
}

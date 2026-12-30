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
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/aggfuncs"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

type testPanicAction struct {
	memory.BaseOOMAction
	msg string
}

func (a *testPanicAction) Action(*memory.Tracker) {
	panic(a.msg)
}

func (*testPanicAction) GetPriority() int64 {
	return memory.DefPanicPriority
}

type errChildExec struct {
	exec.BaseExecutor
	entered chan struct{}
	err     error
}

func (e *errChildExec) Next(_ context.Context, _ *chunk.Chunk) error {
	close(e.entered)
	return e.err
}

func TestHashAggCloseUnblocksFullFinalOutputCh(t *testing.T) {
	ctx := mock.NewContext()
	memTracker := memory.NewTracker(-1, -1)
	spillHelper, err := newSpillHelper(memTracker, nil, nil, nil, nil)
	require.NoError(t, err)

	child := &errChildExec{
		BaseExecutor: exec.NewBaseExecutor(ctx, nil, 0),
		entered:      make(chan struct{}),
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

	worker := HashAggPartialWorker{
		baseHashAggWorker: newBaseHashAggWorker(e.finishCh, nil, 32, memTracker),
		globalOutputCh:    e.finalOutputCh,
		spillHelper:       spillHelper,
	}
	workerEnteringSend := make(chan struct{})
	workerExited := make(chan struct{})
	go func() {
		defer func() {
			close(workerExited)
			partialWG.Done()
		}()
		close(workerEnteringSend)
		worker.processError(errors.New("worker err"))
	}()

	go e.waitPartialWorkerAndCloseOutputChs(&partialWG)
	go e.waitAllWorkersAndCloseFinalOutputCh(&fetcherWG, &partialWG)

	<-child.entered
	<-workerEnteringSend

	// Confirm both goroutines remain blocked while finalOutputCh is full and Close() has not started.
	select {
	case <-fetcherExited:
		require.Fail(t, "fetcher should remain blocked on full finalOutputCh before Close")
	case <-workerExited:
		require.Fail(t, "worker should remain blocked on full finalOutputCh before Close")
	case <-time.After(20 * time.Millisecond):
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
	require.False(t, e.IsInvalidMemoryUsageTrackingForTest())
}

func TestHashAggSpillIfNeedRechecksAfterInflightWait(t *testing.T) {
	t.Run("finishCh_closed_during_wait", func(t *testing.T) {
		spillHelper, err := newSpillHelper(memory.NewTracker(-1, -1), nil, nil, nil, nil)
		require.NoError(t, err)
		spillHelper.lock.status = needSpill

		e := &HashAggExec{
			finishCh:          make(chan struct{}, 1),
			inflightChunkSync: &sync.WaitGroup{},
			spillHelper:       spillHelper,
		}
		e.inflightChunkSync.Add(1)

		resCh := make(chan bool, 1)
		go func() {
			resCh <- e.spillIfNeed()
		}()

		// Verify spillIfNeed is blocked in inflightChunkSync.Wait().
		select {
		case <-resCh:
			require.Fail(t, "spillIfNeed should wait for inflightChunkSync before proceeding")
		case <-time.After(20 * time.Millisecond):
		}

		close(e.finishCh)
		e.inflightChunkSync.Done()

		select {
		case shouldStop := <-resCh:
			require.True(t, shouldStop)
		case <-time.After(5 * time.Second):
			require.Fail(t, "spillIfNeed did not return after inflightChunkSync.Done()")
		}
		// Status must remain needSpill, proving e.spill() was not started.
		require.True(t, e.spillHelper.checkNeedSpill())
	})

	t.Run("partial_worker_panic_during_wait", func(t *testing.T) {
		ctx := mock.NewContext()
		memTracker := memory.NewTracker(-1, 1)
		memTracker.SetActionOnExceed(&testPanicAction{msg: "oom during partial worker"})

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
			finishCh:          finishCh,
			inflightChunkSync: inflightSync,
			spillHelper:       spillHelper,
		}

		resCh := make(chan bool, 1)
		go func() {
			resCh <- e.spillIfNeed()
		}()

		select {
		case <-resCh:
			require.Fail(t, "spillIfNeed should wait for inflightChunkSync before proceeding")
		case <-time.After(20 * time.Millisecond):
		}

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

		chk := chunk.NewChunkWithCapacity(fieldTypes, 1)
		chk.AppendInt64(0, 42)
		inputCh <- chk

		select {
		case shouldStop := <-resCh:
			require.True(t, shouldStop)
		case <-time.After(5 * time.Second):
			require.Fail(t, "spillIfNeed did not return after partial worker panic")
		}
		require.True(t, spillHelper.checkError())
		// Status must remain needSpill, proving e.spill() was not started with incomplete partial results.
		require.True(t, spillHelper.checkNeedSpill())

		close(allowOuterRecover)
		select {
		case r := <-recoveredCh:
			require.Equal(t, "oom during partial worker", r)
		case <-time.After(5 * time.Second):
			require.Fail(t, "partial worker outer recover did not complete")
		}
	})
}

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

package join

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

type oversizedOuterReader struct {
	exec.BaseExecutor
	calls int
}

func (r *oversizedOuterReader) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	r.calls++
	if r.calls == 1 {
		for row := range int64(8) {
			req.AppendInt64(0, row)
		}
		req.SetSel([]int{7, 6, 5, 4, 3, 2, 1, 0})
	}
	return nil
}

func TestAdaptiveLimitOuterWorkerOversizedChunk(t *testing.T) {
	newWorker := func() (*outerWorker, *oversizedOuterReader, *exec.AdaptiveLimitController) {
		ctx := mock.NewContext()
		col := &expression.Column{RetType: types.NewFieldType(mysql.TypeLonglong)}
		reader := &oversizedOuterReader{
			BaseExecutor: exec.NewBaseExecutor(ctx, expression.NewSchema(col), 1),
		}
		controller := exec.NewAdaptiveLimitOuterJoinController(exec.AdaptiveLimitConfig{
			DemandRows: 3, InitialOuterWindow: 3, MaxOuterWindow: 3,
		})
		worker := &outerWorker{
			OuterCtx: OuterCtx{RowTypes: reader.RetFieldTypes()},
			lookup: &IndexLookUpJoin{
				BaseExecutor:            exec.NewBaseExecutor(ctx, nil, 2, reader),
				AdaptiveLimitController: controller,
			},
			executor:         reader,
			maxBatchSize:     3,
			parentMemTracker: memory.NewTracker(-1, -1),
		}
		return worker, reader, controller
	}

	t.Run("drain", func(t *testing.T) {
		worker, reader, controller := newWorker()
		defer worker.releasePendingOuterChunk()
		var actual []int64
		for i, rows := range []int{3, 3, 2} {
			task, err := worker.buildTask(context.Background())
			require.NoError(t, err)
			require.NotNil(t, task)
			require.Equal(t, rows, task.outerResult.Len())
			for index := range task.outerResult.NumChunks() {
				chk := task.outerResult.GetChunk(index)
				for row := range chk.NumRows() {
					actual = append(actual, chk.GetRow(row).GetInt64(0))
				}
			}
			task.memTracker.Detach()
			controller.ObserveJoinProgress(rows, 0)
			if i < 2 {
				require.Equal(t, 1, reader.calls)
				require.Positive(t, worker.parentMemTracker.BytesConsumed())
			}
		}
		require.Equal(t, []int64{7, 6, 5, 4, 3, 2, 1, 0}, actual)
		require.Equal(t, uint64(8), controller.Snapshot().OuterFetched)
		task, err := worker.buildTask(context.Background())
		require.NoError(t, err)
		require.Nil(t, task)
		require.Zero(t, worker.parentMemTracker.BytesConsumed())
	})

	t.Run("cancel", func(t *testing.T) {
		worker, _, _ := newWorker()
		result := make(chan *lookUpJoinTask, 1)
		worker.resultCh = result
		worker.innerCh = make(chan *lookUpJoinTask, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var wg sync.WaitGroup
		wg.Add(1)
		go worker.run(ctx, &wg)
		task := <-result
		cancel()
		wg.Wait()
		require.NotNil(t, task)
		require.Equal(t, 3, task.outerResult.Len())
		require.Nil(t, worker.pendingOuterChunk)
		task.memTracker.Detach()
		require.Zero(t, worker.parentMemTracker.BytesConsumed())
	})
}

type innerResultExecutor struct {
	exec.BaseExecutor
	next       func(*chunk.Chunk) error
	closeCount int
}

func (e *innerResultExecutor) Next(_ context.Context, chk *chunk.Chunk) error {
	return e.next(chk)
}

func (e *innerResultExecutor) Close() error {
	e.closeCount++
	return nil
}

type innerResultExecutorBuilder struct {
	executor exec.Executor
}

func (b *innerResultExecutorBuilder) BuildExecutorForIndexJoin(context.Context, []*IndexJoinLookUpContent,
	[]*ranger.Range, []int, *physicalop.ColWithCmpFuncManager, bool, *memory.Tracker, *atomic.Value) (exec.Executor, error) {
	return b.executor, nil
}

func TestIndexJoinInnerResultCleanup(t *testing.T) {
	for _, mode := range []string{"oom", "error", "canceled", "eof", "batch"} {
		t.Run(mode, func(t *testing.T) {
			sctx := mock.NewContext()
			fieldType := types.NewFieldType(mysql.TypeLonglong)
			inner := &innerResultExecutor{
				BaseExecutor: exec.NewBaseExecutor(sctx, expression.NewSchema(&expression.Column{RetType: fieldType}), 0),
			}
			task := &lookUpJoinTask{memTracker: memory.NewTracker(-1, -1)}
			worker := &innerWorker{
				ctx:      sctx,
				lookup:   &IndexLookUpJoin{BaseExecutor: exec.NewBaseExecutor(sctx, expression.NewSchema(), 0)},
				InnerCtx: InnerCtx{ReaderBuilder: &innerResultExecutorBuilder{executor: inner}},
			}
			nextCalls := 0
			expectedErr := errors.New("inner next failed")
			inner.next = func(chk *chunk.Chunk) error {
				nextCalls++
				if mode == "error" {
					return expectedErr
				}
				if nextCalls == 1 {
					chk.AppendInt64(0, 1)
					if mode == "oom" {
						tracker := task.innerResult.GetMemTracker()
						tracker.SetBytesLimit(1)
						tracker.SetActionOnExceed(&memory.PanicOnExceed{Killer: &sqlkiller.SQLKiller{}})
					}
				}
				return nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			if mode == "batch" {
				worker.maxFetchSize = 1
			}
			fetch := func() error { return worker.fetchInnerResults(ctx, task, nil) }
			switch mode {
			case "oom":
				// Use the real List.Add -> Tracker.Consume -> PanicOnExceed path.
				require.Panics(t, func() { _ = fetch() })
			case "error":
				require.ErrorIs(t, fetch(), expectedErr)
			case "canceled":
				require.ErrorIs(t, fetch(), context.Canceled)
			case "batch":
				require.NoError(t, fetch())
				require.Same(t, inner, task.innerExec)
				require.Zero(t, inner.closeCount)
				require.Equal(t, 1, task.innerResult.Len())
				// A bounded fetch retains the reader for the next batch until EOF.
				require.NoError(t, fetch())
				require.Zero(t, task.innerResult.Len())
			default:
				require.NoError(t, fetch())
				require.Equal(t, 1, task.innerResult.Len())
			}
			require.Equal(t, 1, inner.closeCount)
			require.Nil(t, task.innerExec)
		})
	}
}

func TestIndexJoinHelperShouldFallback(t *testing.T) {
	helperWithRows := func(n int) *indexJoinHelperResult {
		rows := chunk.NewList([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 32, 1024)
		for i := range n {
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 1)
			chk.AppendInt64(0, int64(i))
			rows.AppendRow(chk.GetRow(0))
		}
		return &indexJoinHelperResult{rows: rows}
	}
	cases := []struct {
		name               string
		expectedCnt, outer float64
		consumed, returned int
		inner              int
		fallback           bool
	}{
		// Fewer inner rows than the rows needed: the ordered scan would read everything left.
		{"fewer matches than needed", 500, 1000000, 0, 0, 100, true},
		// Enough matches, but still far fewer lookups than outer entries to read.
		{"few matches", 500, 1000000, 0, 0, 2000, true},
		// 500 of 40,000 matches needs about 12,500 outer entries; 40,000 lookups cost more.
		{"many matches", 500, 1000000, 0, 0, 40000, false},
		// The expected count is reached, so the estimate above this join was too low: as many
		// rows again are assumed, and only 100 matches are left for 900,000 outer entries.
		{"limit already reached", 500, 1000000, 100000, 500, 600, true},
		// The ordered scan is nearly done, so finishing it is cheaper than the lookups.
		{"outer almost consumed", 500, 1000000, 999000, 10, 100, false},
		// A small page out of a moderate number of matches: keep walking.
		{"small page", 50, 1000000, 0, 0, 5000, false},
		// The outer side is a join: 2,045 helper rows, but the scan has read more than its
		// estimate and returned 9 rows, so the remaining 41 need far more than the lookups.
		{"observed rate is low", 50, 27502, 30000, 9, 2045, true},
		// Same, but the scan is about to finish at the observed rate.
		{"observed rate is enough", 50, 27502, 30000, 45, 2045, false},
		// Too few outer rows consumed to trust the observed rate.
		{"too little observed", 50, 1000000, 500, 0, 5000, false},
		// No inner rows at all: the ordered scan could never stop early.
		{"empty inner side", 500, 1000000, 0, 0, 0, true},
	}
	for _, c := range cases {
		e := &IndexLookUpJoin{
			BaseExecutor:        exec.NewBaseExecutor(mock.NewContext(), nil, 1),
			FallbackExpectedCnt: c.expectedCnt,
			FallbackOuterRows:   c.outer,
			consumedOuterRows:   c.consumed,
		}
		require.Equal(t, c.fallback, e.shouldFallback(helperWithRows(c.inner), c.returned), c.name)
	}
}

func TestIndexJoinHelperPace(t *testing.T) {
	ctx := context.Background()
	newJoin := func(children ...exec.Executor) *IndexLookUpJoin {
		return &IndexLookUpJoin{
			BaseExecutor:  exec.NewBaseExecutor(mock.NewContext(), nil, 1, children...),
			outerRowsRead: new(atomic.Int64),
		}
	}
	// Without a pace the helper is not bounded.
	var none *indexJoinHelperPace
	none.wake()
	require.True(t, none.waitForBudget(ctx, 1<<40))

	// A small inner side is read without waiting for the outer scan.
	join := newJoin()
	p := newIndexJoinHelperPace(join)
	require.Len(t, p.outerRows, 1)
	require.EqualValues(t, indexJoinHelperFreeRows, p.budget())
	require.True(t, p.waitForBudget(ctx, indexJoinHelperFreeRows-1))

	// Beyond that the helper may read as much as the join has cost: every outer row counts
	// as itself plus its inner lookup.
	join.outerRowsRead.Add(1000)
	budget := int64(indexJoinHelperFreeRows + 1000*(1+fallbackLookupCost))
	require.Equal(t, budget, p.budget())
	require.True(t, p.waitForBudget(ctx, budget-1))

	// At its budget the helper waits until the outer worker has read more.
	waiting := make(chan bool)
	go func() { waiting <- p.waitForBudget(ctx, budget) }()
	select {
	case <-waiting:
		require.Fail(t, "the helper did not wait for its budget")
	case <-time.After(50 * time.Millisecond):
	}
	join.outerRowsRead.Add(1)
	p.wake()
	require.True(t, <-waiting)

	// The outer side is a chain of index joins: their work counts, and a waiting helper
	// notices it although only its own join wakes it.
	bottom := newJoin()
	middle := newJoin(bottom)
	top := newJoin(middle)
	p = newIndexJoinHelperPace(top)
	require.Len(t, p.outerRows, 3)
	go func() { waiting <- p.waitForBudget(ctx, indexJoinHelperFreeRows) }()
	select {
	case <-waiting:
		require.Fail(t, "the helper did not wait for its budget")
	case <-time.After(50 * time.Millisecond):
	}
	bottom.outerRowsRead.Add(1)
	require.True(t, <-waiting)
	require.EqualValues(t, indexJoinHelperFreeRows+1+fallbackLookupCost, p.budget())

	// A helper is given up when the outer worker has ended, whether it is waiting or not.
	p = newIndexJoinHelperPace(newJoin())
	go func() { waiting <- p.waitForBudget(ctx, indexJoinHelperFreeRows) }()
	close(p.outerDone)
	require.False(t, <-waiting)
	require.False(t, p.waitForBudget(ctx, 0))

	// The end of the statement ends a waiting helper.
	p = newIndexJoinHelperPace(newJoin())
	cancelCtx, cancel := context.WithCancel(ctx)
	go func() { waiting <- p.waitForBudget(cancelCtx, indexJoinHelperFreeRows) }()
	cancel()
	require.False(t, <-waiting)
}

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

package executor

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
)

func TestIndexLookUpHelperShouldFallback(t *testing.T) {
	cases := []struct {
		name          string
		expectedCnt   float64
		indexRows     float64
		helperHandles int
		returned      int
		consumed      int64
		scanned       int64
		filterScanned int64
		filterFound   int64
		fallback      bool
	}{
		{name: "fewer matches than the limit", expectedCnt: 100, indexRows: 100000, helperHandles: 50, fallback: true},
		{name: "few matches, long walk", expectedCnt: 100, indexRows: 1000000, helperHandles: 1000, fallback: true},
		{name: "many matches, short walk", expectedCnt: 100, indexRows: 100000, helperHandles: 50000},
		{name: "limit already reached", expectedCnt: 10, indexRows: 100000, helperHandles: 5, returned: 10},
		{name: "walk almost done by the estimate", expectedCnt: 100, indexRows: 100000, helperHandles: 5000, scanned: 99990},
		{name: "too little observed", expectedCnt: 100, indexRows: 100000, helperHandles: 50000,
			consumed: indexLookUpHelperMinObserved - 1, scanned: indexLookUpHelperMinObserved - 1},
		{name: "estimate refuted, observed rate is low", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			returned: 1, consumed: 500000, scanned: 500000, fallback: true},
		{name: "estimate refuted, observed rate is enough", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			returned: 90, consumed: 2000, scanned: 2000},
		{name: "filtered walk finds few handles", expectedCnt: 100, indexRows: 1000, helperHandles: 2000,
			scanned: 2000000, filterScanned: 2000000, filterFound: 3, fallback: true},
		{name: "filtered walk finds handles densely", expectedCnt: 100, indexRows: 1000, helperHandles: 200000,
			scanned: 20000, filterScanned: 20000, filterFound: 10000},
	}
	for _, c := range cases {
		h := &indexLookUpHelper{expectedCnt: c.expectedCnt, indexRows: c.indexRows, emitted: kv.NewHandleMap(), consumedEntries: c.consumed}
		for i := range c.returned {
			h.emitted.Set(kv.IntHandle(i), struct{}{})
		}
		h.scanned.Store(c.scanned)
		h.filterScanned.Store(c.filterScanned)
		h.filterFound.Store(c.filterFound)
		require.Equal(t, c.fallback, h.shouldFallback(c.helperHandles), c.name)
	}
}

func TestIndexLookUpHelperDeferredStart(t *testing.T) {
	launched := 0
	h := &indexLookUpHelper{startAfter: 100, progress: make(chan struct{}, 1)}
	h.launch = func() {
		h.launch = nil
		launched++
	}
	consume := func(entries, rows, cursor int) {
		task := &lookupTableTask{scannedEntries: entries, rows: make([]chunk.Row, rows), cursor: cursor}
		h.taskConsumed(task)
		// A task is counted once.
		h.taskConsumed(task)
	}
	// A task with rows still to return is not consumed yet.
	consume(500, 10, 3)
	require.Zero(t, launched)
	consume(60, 10, 10)
	require.Zero(t, launched)
	// The walk has now consumed more entries than the plan expected: the helper starts.
	consume(60, 0, 0)
	require.Equal(t, 1, launched)
	consume(1000, 0, 0)
	require.Equal(t, 1, launched)
	require.EqualValues(t, 1120, h.consumedEntries)
}

func TestIndexLookUpHelperBudget(t *testing.T) {
	newHelper := func() *indexLookUpHelper {
		return &indexLookUpHelper{walkProgress: make(chan struct{}, 1), scanDone: make(chan struct{}), tick: make(chan struct{}, 1)}
	}
	ctx := context.Background()

	// A small helper range is read without waiting for the walk.
	h := newHelper()
	require.EqualValues(t, indexLookUpHelperFreeEntries, h.helperBudget())
	require.True(t, h.waitForBudget(ctx, indexLookUpHelperFreeEntries-1))

	// Beyond that the helper may read as much as the walk has cost: every ordered entry
	// counts as itself plus its table lookup.
	h.observeScan(1000, 0, false)
	budget := int64(indexLookUpHelperFreeEntries + 1000*(1+indexLookUpHelperLookupCost))
	require.Equal(t, budget, h.helperBudget())
	require.True(t, h.waitForBudget(ctx, budget-1))

	// At its budget the helper waits until the walk has read more.
	waiting := make(chan bool)
	go func() { waiting <- h.waitForBudget(ctx, budget) }()
	select {
	case <-waiting:
		require.Fail(t, "the helper did not wait for its budget")
	case <-time.After(50 * time.Millisecond):
	}
	h.observeScan(1, 0, false)
	select {
	case ok := <-waiting:
		require.True(t, ok)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the walk's progress did not wake the helper")
	}

	// A helper is given up when the index worker has read the whole ordered range, whether
	// it is waiting or not.
	h = newHelper()
	go func() { waiting <- h.waitForBudget(ctx, indexLookUpHelperFreeEntries) }()
	close(h.scanDone)
	require.False(t, <-waiting)
	require.False(t, h.waitForBudget(ctx, 0))

	// The end of the statement ends a waiting helper.
	h = newHelper()
	cancelCtx, cancel := context.WithCancel(ctx)
	go func() { waiting <- h.waitForBudget(cancelCtx, indexLookUpHelperFreeEntries) }()
	cancel()
	require.False(t, <-waiting)
}

func TestIndexLookUpHelperFilteredBudget(t *testing.T) {
	ctx := context.Background()
	finished := make(chan struct{})
	budgetOf := func(h *indexLookUpHelper) int {
		result := make(chan int, 1)
		go func() {
			n, ok := h.filteredBudget(ctx, finished)
			if !ok {
				n = -1
			}
			result <- n
		}()
		select {
		case n := <-result:
			return n
		case <-time.After(5 * time.Second):
			require.Fail(t, "the index worker waits for a task that was never dispatched")
			return 0
		}
	}
	// The parent of an ordered scan can expect less than one row, for example a merge join
	// under LIMIT 1 whose output is estimated at twice its child's rows. The first handle
	// must still be dispatched: nothing is in flight that could wake the index worker.
	h := &indexLookUpHelper{expectedCnt: 0.5, progress: make(chan struct{}, 1)}
	require.Equal(t, 1, budgetOf(h))
	h = &indexLookUpHelper{expectedCnt: 100, progress: make(chan struct{}, 1)}
	require.Equal(t, 100, budgetOf(h))
	// Everything needed is in flight: wait, until the scan is told to stop.
	h.filteredDispatched.Store(100)
	close(finished)
	require.Equal(t, -1, budgetOf(h))
}

func TestIndexLookUpHelperDropEmitted(t *testing.T) {
	session := memory.NewTracker(memory.LabelForSession, -1)
	newHelper := func() *indexLookUpHelper {
		h := &indexLookUpHelper{emitted: kv.NewHandleMap(), quotaTracker: session}
		h.resetMemTracker(session)
		return h
	}

	// The handles kept for the fallback are given back once it is ruled out.
	h := newHelper()
	h.emitted.Set(kv.IntHandle(1), struct{}{})
	h.emittedMem = handleMapEntryMemUsage(kv.IntHandle(1))
	h.memTracker.Consume(h.emittedMem)
	require.Positive(t, session.BytesConsumed())
	h.dropEmitted()
	require.True(t, h.noFallback)
	require.Nil(t, h.emitted)
	require.Zero(t, h.emittedMem)
	require.Zero(t, session.BytesConsumed())

	// Without a fallback, or once the helper has ended without a result, the handles of the
	// returned rows are not kept.
	h = newHelper()
	require.True(t, h.keepsEmitted())
	h.noFallback = true
	require.False(t, h.keepsEmitted())
	require.NotNil(t, h.emitted)

	h = newHelper()
	h.emitted.Set(kv.IntHandle(1), struct{}{})
	h.emittedMem = handleMapEntryMemUsage(kv.IntHandle(1))
	h.memTracker.Consume(h.emittedMem)
	h.gaveUp.Store(true)
	require.False(t, h.keepsEmitted())
	require.True(t, h.noFallback)
	require.Nil(t, h.emitted)
	require.Zero(t, session.BytesConsumed())
}

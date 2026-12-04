// Copyright 2020 PingCAP, Inc.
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
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/internal/applycache"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/join"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"go.uber.org/zap"
)

type result struct {
	chk *chunk.Chunk
	err error
}

// inflightInner is an inner read that other workers with the same cache key
// wait for instead of reading the same rows again.
type inflightInner struct {
	done chan struct{}
	// list is set before done is closed, and stays nil if the read didn't
	// finish.
	list *chunk.List
	// err is published along with list before done is closed. Waiters must
	// return the owner's failure rather than starting another inner read.
	err error
}

type outerRow struct {
	row      chunk.Row
	selected bool // if this row is selected by the outer side
	seq      uint64
	chunkRef *applyOuterChunk
}

// applyOuterChunk accounts for an outer chunk while the producer or an inner
// worker uses it. Rows keep the chunk alive; no list retains completed chunks.
type applyOuterChunk struct {
	refs       atomic.Int64
	memUsage   int64
	memTracker *memory.Tracker
}

func newApplyOuterChunk(chk *chunk.Chunk, memTracker *memory.Tracker) *applyOuterChunk {
	c := &applyOuterChunk{memUsage: chk.MemoryUsage(), memTracker: memTracker}
	c.refs.Store(1) // The producer owns the initial reference.
	return c
}

func (c *applyOuterChunk) chargeMemory() {
	c.memTracker.Consume(c.memUsage)
}

func (c *applyOuterChunk) retain() {
	c.refs.Add(1)
}

func (c *applyOuterChunk) release() {
	if c.refs.Add(-1) == 0 {
		c.memTracker.Consume(-c.memUsage)
	}
}

// orderedResult carries the join output for a single outer row, tagged with
// a sequence number so the reorder worker can emit results in outer-row order.
type orderedResult struct {
	seq  uint64
	chks []*chunk.Chunk // result rows for this outer row (may be empty)
	err  error
}

// ParallelNestedLoopApplyExec is the executor for apply.
type ParallelNestedLoopApplyExec struct {
	exec.BaseExecutor

	// outer-side fields
	outerExec       exec.Executor
	outerFilter     expression.CNFExprs
	outerMemTracker *memory.Tracker
	outer           bool

	// inner-side fields
	// use slices since the inner side is paralleled
	corCols        [][]*expression.CorrelatedColumn
	innerFilter    []expression.CNFExprs
	innerExecs     []exec.Executor
	innerList      []*chunk.List
	innerChunk     []*chunk.Chunk
	innerSelected  [][]bool
	innerIter      []chunk.Iterator
	outerRow       []*chunk.Row
	outerChunkRefs []*applyOuterChunk
	hasMatch       []bool
	hasNull        []bool
	joiners        []join.Joiner

	// fields about concurrency control
	concurrency int
	keepOrder   bool // when true, use reorder buffer to preserve outer-side ordering
	started     uint32
	drained     uint32 // drained == true indicates there is no more data
	freeChkCh   chan *chunk.Chunk
	resultChkCh chan result
	outerRowCh  chan outerRow
	exit        chan struct{}
	workerWg    sync.WaitGroup
	notifyWg    sync.WaitGroup
	// cancelWorkers cancels the context passed to worker goroutines.
	// This aborts in-flight cop requests (e.g. inner-side IndexRangeScan)
	// immediately when the executor is closed, rather than waiting for
	// them to complete naturally. This is especially beneficial for
	// LIMIT queries where Close() fires as soon as enough rows are
	// collected.
	cancelWorkers context.CancelFunc

	// ordered-mode channels (keepOrder == true)
	orderedResultCh chan orderedResult
	// outerPaceCh is a backpressure mechanism that prevents unbounded memory
	// growth in ordered mode.
	//
	// Without it the outer worker can race arbitrarily far ahead of the
	// reorder worker. If an early-sequence row is slow (e.g. seq=0), the
	// outer worker keeps dispatching seq=1, 2, …, 10 000+. Inner workers
	// complete those quickly and their results accumulate in the reorder
	// worker's pending map, waiting for seq=0, causing O(outerRows) memory.
	//
	// Example with concurrency=2, outerPaceCh capacity=8:
	//   1. Outer worker dispatches seq 0–7, filling outerPaceCh (8 tokens).
	//   2. Outer worker blocks on seq=8 because the channel is full.
	//   3. Inner workers finish seq 1–7, but reorder worker is stuck on seq=0.
	//   4. seq=0 finally completes → reorder worker emits seq 0–7, releasing
	//      8 tokens → outer worker can resume dispatching.
	//   At most 8 results are buffered in the pending map, not 10 000+.
	outerPaceCh chan struct{}

	// fields about cache
	cache              *applycache.ApplyCache
	useCache           bool
	cacheHitCounter    int64
	cacheAccessCounter int64
	// inflight holds the cache keys whose inner side a worker is reading
	// right now. Outer rows go to whichever worker is free, so rows with the
	// same correlated values, which are often adjacent, would otherwise all
	// miss the cache and read the same inner rows at the same time.
	inflightMu sync.Mutex
	inflight   map[string]*inflightInner

	memTracker *memory.Tracker // track memory usage.
}

// Open implements the Executor interface.
func (e *ParallelNestedLoopApplyExec) Open(ctx context.Context) error {
	err := exec.Open(ctx, e.outerExec)
	if err != nil {
		return err
	}
	e.memTracker = memory.NewTracker(e.ID(), -1)
	e.memTracker.AttachTo(e.Ctx().GetSessionVars().StmtCtx.MemTracker)

	e.outerMemTracker = memory.NewTracker(memory.LabelForOuterList, -1)
	e.outerMemTracker.AttachTo(e.memTracker)

	e.innerList = make([]*chunk.List, e.concurrency)
	e.innerChunk = make([]*chunk.Chunk, e.concurrency)
	e.innerSelected = make([][]bool, e.concurrency)
	e.innerIter = make([]chunk.Iterator, e.concurrency)
	e.outerRow = make([]*chunk.Row, e.concurrency)
	e.outerChunkRefs = make([]*applyOuterChunk, e.concurrency)
	e.hasMatch = make([]bool, e.concurrency)
	e.hasNull = make([]bool, e.concurrency)
	for i := range e.concurrency {
		e.innerChunk[i] = exec.TryNewCacheChunk(e.innerExecs[i])
		e.innerList[i] = chunk.NewList(exec.RetTypes(e.innerExecs[i]), e.InitCap(), e.MaxChunkSize())
		e.innerList[i].GetMemTracker().SetLabel(memory.LabelForInnerList)
		e.innerList[i].GetMemTracker().AttachTo(e.memTracker)
	}

	e.freeChkCh = make(chan *chunk.Chunk, e.concurrency)
	e.resultChkCh = make(chan result, e.concurrency+1) // innerWorkers + outerWorker
	e.outerRowCh = make(chan outerRow)
	e.exit = make(chan struct{})

	if e.keepOrder {
		// In ordered mode, freeChkCh is consumed by the reorder worker.
		// Inner workers allocate their own temporary chunks.
		e.orderedResultCh = make(chan orderedResult, e.concurrency*2)
		// outerPaceCh bounds the gap between the outer worker's dispatch
		// sequence and the reorder worker's consumption sequence.  Without
		// this, a slow early-sequence row lets fast workers race ahead,
		// growing the pending map to O(outerRows).  The outer worker
		// acquires a token before dispatching; the reorder worker releases
		// one each time it advances nextSeq.
		e.outerPaceCh = make(chan struct{}, e.concurrency*4)
	}

	for range e.concurrency {
		e.freeChkCh <- exec.NewFirstChunk(e)
	}

	if e.useCache {
		if e.cache, err = applycache.NewApplyCache(e.Ctx()); err != nil {
			return err
		}
		e.cache.GetMemTracker().AttachTo(e.memTracker)
		e.inflight = make(map[string]*inflightInner)
	}
	return nil
}

// Next implements the Executor interface.
func (e *ParallelNestedLoopApplyExec) Next(ctx context.Context, req *chunk.Chunk) (err error) {
	if atomic.LoadUint32(&e.drained) == 1 {
		req.Reset()
		return nil
	}

	if atomic.CompareAndSwapUint32(&e.started, 0, 1) {
		// workerCtx is a cancellable child of ctx. Close() calls
		// cancelWorkers() to abort in-flight inner/outer workers
		// (e.g. for LIMIT queries). Coordination goroutines
		// (notifyWorker, bridge) use the parent ctx instead, since
		// they must outlive the workers to perform cleanup.
		workerCtx, cancelWorkers := context.WithCancel(ctx)
		e.cancelWorkers = cancelWorkers
		e.workerWg.Add(1)
		go e.outerWorker(workerCtx)
		if e.keepOrder {
			for i := range e.concurrency {
				e.workerWg.Add(1)
				// Uses workerCtx so Close() → cancelWorkers() aborts
				// in-flight inner-side scans immediately.
				go e.innerWorkerOrdered(workerCtx, i)
			}
			// Bridge goroutine: when all outer+inner workers finish,
			// close orderedResultCh so the reorder worker can drain and exit.
			e.notifyWg.Add(1)
			go func() {
				defer e.handleWorkerPanic(workerCtx, &e.notifyWg)
				e.workerWg.Wait()
				close(e.orderedResultCh)
			}()
			// The reorder worker is tracked by notifyWg so that
			// Close() waits for it to fully exit before returning.
			e.notifyWg.Add(1)
			go e.reorderWorker(workerCtx)
		} else {
			for i := range e.concurrency {
				e.workerWg.Add(1)
				workID := i
				// Uses workerCtx so Close() → cancelWorkers() aborts
				// in-flight inner-side scans immediately.
				go e.innerWorker(workerCtx, workID)
			}
			e.notifyWg.Add(1)
			// Uses parent ctx (not workerCtx) because notifyWorker
			// calls workerWg.Wait() and must outlive the workers to
			// send the EOF result after they have all exited.
			go e.notifyWorker(ctx)
		}
	}
	result := <-e.resultChkCh
	if result.err != nil {
		return result.err
	}
	if result.chk == nil { // no more data
		req.Reset()
		atomic.StoreUint32(&e.drained, 1)
		return nil
	}
	req.SwapColumns(result.chk)
	e.freeChkCh <- result.chk
	return nil
}

// Close implements the Executor interface.
func (e *ParallelNestedLoopApplyExec) Close() error {
	e.memTracker = nil
	if atomic.LoadUint32(&e.started) == 1 {
		close(e.exit)
		// Cancel the worker context to abort in-flight cop requests
		// (e.g. inner-side scans) immediately rather than waiting for
		// them to complete. This is important for LIMIT queries where
		// multiple inner workers may be mid-request when enough rows
		// have been collected.
		if e.cancelWorkers != nil {
			e.cancelWorkers()
		}
		e.notifyWg.Wait()
		e.started = 0
	}
	// Wait all workers to finish before Close() is called.
	// Otherwise we may got data race.
	err := exec.Close(e.outerExec)

	if e.RuntimeStats() != nil {
		runtimeStats := join.NewJoinRuntimeStats()
		if e.useCache {
			var hitRatio float64
			if e.cacheAccessCounter > 0 {
				hitRatio = float64(e.cacheHitCounter) / float64(e.cacheAccessCounter)
			}
			runtimeStats.SetCacheInfo(true, hitRatio)
		} else {
			runtimeStats.SetCacheInfo(false, 0)
		}
		runtimeStats.SetConcurrencyInfo(execdetails.NewConcurrencyInfo("Concurrency", e.concurrency))
		defer e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl.RegisterStats(e.ID(), runtimeStats)
	}
	return err
}

// notifyWorker waits for all inner/outer-workers finishing and then put an empty
// chunk into the resultCh to notify the upper executor there is no more data.
// Used only in unordered mode.
func (e *ParallelNestedLoopApplyExec) notifyWorker(ctx context.Context) {
	defer e.handleWorkerPanic(ctx, &e.notifyWg)
	e.workerWg.Wait()
	e.putResult(nil, nil)
}

func (e *ParallelNestedLoopApplyExec) outerWorker(ctx context.Context) {
	defer trace.StartRegion(ctx, "ParallelApplyOuterWorker").End()
	defer e.handleWorkerPanic(ctx, &e.workerWg)
	var chunkRef *applyOuterChunk
	defer func() {
		if chunkRef != nil {
			chunkRef.release()
		}
	}()
	var selected []bool
	var err error
	var seq uint64
	for {
		failpoint.Inject("parallelApplyOuterWorkerPanic", nil)
		// The session allocator retains chunks until statement completion.
		// Allocate outside it so completed outer input can be reclaimed sooner.
		chk := exec.NewFirstChunk(e.outerExec)
		if err := exec.Next(ctx, e.outerExec, chk); err != nil {
			// If the executor is shutting down, the error is from
			// deliberate context cancellation — not a real failure.
			select {
			case <-e.exit:
				return
			default:
			}
			e.putResult(nil, err)
			return
		}
		if chk.NumRows() == 0 {
			close(e.outerRowCh)
			return
		}
		chunkRef = newApplyOuterChunk(chk, e.outerMemTracker)
		// The producer's reference is now visible to deferred cleanup. Charge
		// after assignment because Consume can panic when the quota is hit.
		chunkRef.chargeMemory()
		outerIter := chunk.NewIterator4Chunk(chk)
		selected, err = expression.VectorizedFilter(e.Ctx().GetExprCtx().GetEvalCtx(), e.Ctx().GetSessionVars().EnableVectorizedExpression, e.outerFilter, outerIter, selected)
		if err != nil {
			e.putResult(nil, err)
			return
		}
		for i := range chk.NumRows() {
			// In ordered mode, acquire a pace token to bound how far
			// ahead we dispatch relative to the reorder worker's
			// consumption.  This caps the pending map at O(concurrency).
			if e.keepOrder {
				select {
				case e.outerPaceCh <- struct{}{}:
				case <-e.exit:
					return
				}
			}
			row := chk.GetRow(i)
			or := outerRow{row: row, selected: selected[i], seq: seq, chunkRef: chunkRef}
			seq++
			chunkRef.retain()
			select {
			case e.outerRowCh <- or:
			case <-e.exit:
				chunkRef.release()
				return
			}
		}
		chunkRef.release()
		chunkRef = nil
	}
}

func (e *ParallelNestedLoopApplyExec) releaseOuterRow(id int) {
	e.outerRow[id] = nil
	e.joiners[id].ReleaseRowReferences()
	// Variable-width correlated values may alias the outer chunk even after
	// the inner executor closes. Discard them before releasing its accounting.
	for _, col := range e.corCols[id] {
		*col.Data = types.Datum{}
	}
	if ref := e.outerChunkRefs[id]; ref != nil {
		e.outerChunkRefs[id] = nil
		ref.release()
	}
}

// innerWorker is used in unordered mode. Workers compete for outer rows from
// a shared channel and emit result chunks in arbitrary order.
func (e *ParallelNestedLoopApplyExec) innerWorker(ctx context.Context, id int) {
	defer trace.StartRegion(ctx, "ParallelApplyInnerWorker").End()
	defer e.handleWorkerPanic(ctx, &e.workerWg)
	defer e.releaseOuterRow(id)
	for {
		var chk *chunk.Chunk
		select {
		case chk = <-e.freeChkCh:
		case <-e.exit:
			return
		}
		failpoint.Inject("parallelApplyInnerWorkerPanic", nil)
		err := e.fillInnerChunk(ctx, id, chk)
		if err == nil && chk.NumRows() == 0 { // no more data, this goroutine can exit
			return
		}
		// If the executor is shutting down, the error is from
		// deliberate context cancellation — not a real failure.
		if err != nil {
			select {
			case <-e.exit:
				return
			default:
			}
		}
		if e.putResult(chk, err) {
			return
		}
	}
}

// innerWorkerOrdered is used in keepOrder mode. Each worker processes one
// outer row at a time and tags the result with the row's sequence number.
// Results are sent to orderedResultCh for the reorder worker to sort.
func (e *ParallelNestedLoopApplyExec) innerWorkerOrdered(ctx context.Context, id int) {
	defer trace.StartRegion(ctx, "ParallelApplyInnerWorkerOrdered").End()
	defer e.handleWorkerPanic(ctx, &e.workerWg)
	defer e.releaseOuterRow(id)

	for {
		var or outerRow
		var ok bool
		select {
		case or, ok = <-e.outerRowCh:
			if !ok {
				return // outer channel closed – no more work
			}
		case <-e.exit:
			return
		}
		e.outerChunkRefs[id] = or.chunkRef

		failpoint.Inject("parallelApplyInnerWorkerOrderedPanic", nil)
		failpoint.Inject("parallelApplyOrderedSleep", func(val failpoint.Value) {
			if ms, ok := val.(int); ok {
				select {
				case <-time.After(time.Duration(ms) * time.Millisecond):
				case <-e.exit:
					failpoint.Return()
				}
			}
		})
		chks, err := e.processOneOuterRow(ctx, id, or)
		// Joined output owns its data, so ordering the results does not need
		// to keep the source chunk alive.
		e.releaseOuterRow(id)
		if err != nil {
			select {
			case e.orderedResultCh <- orderedResult{seq: or.seq, err: err}:
			case <-e.exit:
			}
			return
		}
		select {
		case e.orderedResultCh <- orderedResult{seq: or.seq, chks: chks}:
		case <-e.exit:
			return
		}
	}
}

// processOneOuterRow executes the inner side for a single outer row and
// returns the joined result chunks. For semi-joins this is typically 0–1 rows.
func (e *ParallelNestedLoopApplyExec) processOneOuterRow(ctx context.Context, id int, or outerRow) ([]*chunk.Chunk, error) {
	if !or.selected {
		if e.outer {
			// OnMissMatch appends at most one row; use capacity 1
			// instead of the full chunk size to reduce allocation.
			chk := chunk.New(exec.RetTypes(e), 1, 1)
			e.joiners[id].OnMissMatch(false, or.row, chk)
			return []*chunk.Chunk{chk}, nil
		}
		return nil, nil // no allocation needed for filtered-out rows
	}

	chk := exec.NewFirstChunk(e)

	e.outerRow[id] = &or.row
	e.hasMatch[id] = false
	e.hasNull[id] = false

	if err := e.fetchAllInners(ctx, id); err != nil {
		return nil, err
	}

	e.innerIter[id] = chunk.NewIterator4List(e.innerList[id])
	e.innerIter[id].Begin()

	var chks []*chunk.Chunk
	for e.innerIter[id].Current() != e.innerIter[id].End() {
		matched, isNull, err := e.joiners[id].TryToMatchInners(*e.outerRow[id], e.innerIter[id], chk)
		e.hasMatch[id] = e.hasMatch[id] || matched
		e.hasNull[id] = e.hasNull[id] || isNull
		if err != nil {
			return nil, err
		}
		if chk.IsFull() {
			chks = append(chks, chk)
			chk = exec.NewFirstChunk(e)
		}
	}

	if !e.hasMatch[id] {
		e.joiners[id].OnMissMatch(e.hasNull[id], or.row, chk)
	}
	if chk.NumRows() > 0 {
		chks = append(chks, chk)
	}
	return chks, nil
}

// reorderWorker collects orderedResults from inner workers and emits them to
// resultChkCh in monotonically increasing sequence order, batching small
// per-row results into full output chunks. Used only in keepOrder mode.
func (e *ParallelNestedLoopApplyExec) reorderWorker(ctx context.Context) {
	defer e.handleWorkerPanic(ctx, &e.notifyWg)

	pending := make(map[uint64]orderedResult)
	nextSeq := uint64(0)

	// Get the first output chunk from the free pool.
	var outputChk *chunk.Chunk
	select {
	case outputChk = <-e.freeChkCh:
	case <-e.exit:
		return
	}

	flushOutput := func(output *chunk.Chunk) (*chunk.Chunk, bool) {
		if e.putResult(output, nil) {
			return nil, true // exit signalled
		}
		select {
		case newOutput := <-e.freeChkCh:
			// Reset is required because the consumer may reuse the
			// same req chunk across Next() calls (e.g. writeChunks).
			// After SwapColumns the recycled chunk can carry leftover
			// column data; Reset clears it before we append new rows.
			newOutput.Reset()
			return newOutput, false
		case <-e.exit:
			return nil, true
		}
	}

	// appendRow copies a row into the current output chunk, flushing when full.
	appendRow := func(output *chunk.Chunk, row chunk.Row) (*chunk.Chunk, bool) {
		output.AppendRow(row)
		if output.IsFull() {
			return flushOutput(output)
		}
		return output, false
	}

	// emitResult appends all rows from an orderedResult to the output stream.
	emitResult := func(output *chunk.Chunk, r orderedResult) (*chunk.Chunk, bool) {
		for _, chk := range r.chks {
			for i := range chk.NumRows() {
				var exit bool
				output, exit = appendRow(output, chk.GetRow(i))
				if exit {
					return nil, true
				}
			}
		}
		return output, false
	}

	for {
		select {
		case r, ok := <-e.orderedResultCh:
			if !ok {
				// Channel closed – all workers done. Flush remaining rows.
				if outputChk.NumRows() > 0 {
					e.putResult(outputChk, nil)
				}
				e.putResult(nil, nil) // signal EOF
				return
			}
			if r.err != nil {
				e.putResult(nil, r.err)
				return
			}
			pending[r.seq] = r

			// Drain in-order results and opportunistically batch more
			// arrivals before flushing, so non-LIMIT queries get full
			// chunks while LIMIT queries still receive rows promptly
			// when the pipeline is idle.
			for {
				// Drain as many consecutive results as possible.
				for {
					pr, exists := pending[nextSeq]
					if !exists {
						break
					}
					delete(pending, nextSeq)
					nextSeq++
					<-e.outerPaceCh
					var exit bool
					outputChk, exit = emitResult(outputChk, pr)
					if exit {
						return
					}
				}

				if outputChk.NumRows() == 0 {
					break // nothing to flush
				}
				// Check if more results are immediately available;
				// if so, buffer them and re-drain before flushing.
				select {
				case next, ok2 := <-e.orderedResultCh:
					if !ok2 {
						e.putResult(outputChk, nil)
						e.putResult(nil, nil)
						return
					}
					if next.err != nil {
						e.putResult(nil, next.err)
						return
					}
					pending[next.seq] = next
					continue // re-drain with the new result
				default:
					// No more results ready — flush now.
				}
				var exit bool
				outputChk, exit = flushOutput(outputChk)
				if exit {
					return
				}
				break
			}

		case <-e.exit:
			return
		}
	}
}

func (e *ParallelNestedLoopApplyExec) putResult(chk *chunk.Chunk, err error) (exit bool) {
	select {
	case e.resultChkCh <- result{chk, err}:
		return false
	case <-e.exit:
		return true
	}
}

func (e *ParallelNestedLoopApplyExec) handleWorkerPanic(ctx context.Context, wg *sync.WaitGroup) {
	if r := recover(); r != nil {
		err := util.GetRecoverError(r)
		logutil.Logger(ctx).Error("parallel nested loop join worker panicked", zap.Error(err), zap.Stack("stack"))
		e.resultChkCh <- result{nil, err}
	}
	if wg != nil {
		wg.Done()
	}
}

// fetchAllInners reads all data from the inner table and stores them in a List.
func (e *ParallelNestedLoopApplyExec) fetchAllInners(ctx context.Context, id int) (err error) {
	var key []byte
	for _, col := range e.corCols[id] {
		*col.Data = e.outerRow[id].GetDatum(col.Index, col.RetType)
		if e.useCache {
			key, err = codec.EncodeKey(e.Ctx().GetSessionVars().StmtCtx.TimeZone(), key, *col.Data)
			err = e.Ctx().GetSessionVars().StmtCtx.HandleError(err)
			if err != nil {
				return err
			}
		}
	}
	var owned *inflightInner
	if e.useCache { // look up the cache
		atomic.AddInt64(&e.cacheAccessCounter, 1)
		failpoint.Inject("parallelApplyGetCachePanic", nil)
		value, inflight, isOwner, cacheErr := e.getCachedOrInflight(key)
		if cacheErr != nil {
			return cacheErr
		}
		if value != nil {
			e.innerList[id] = value
			atomic.AddInt64(&e.cacheHitCounter, 1)
			return nil
		}
		if isOwner {
			owned = inflight
			defer func() {
				if r := recover(); r != nil {
					owned.err = util.GetRecoverError(r)
					e.finishInflight(key, owned)
					// Preserve the existing worker panic reporting path.
					panic(r)
				}
				owned.err = err
				e.finishInflight(key, owned)
			}()
		} else {
			// Another worker is reading the same inner rows: wait for them.
			failpoint.InjectCall("parallelApplyWaitForInflight")
			select {
			case <-inflight.done:
			case <-e.exit:
				e.innerList[id] = chunk.NewList(exec.RetTypes(e.innerExecs[id]), e.InitCap(), e.MaxChunkSize())
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
			if inflight.err != nil {
				return inflight.err
			}
			if inflight.list != nil {
				e.innerList[id] = inflight.list
				atomic.AddInt64(&e.cacheHitCounter, 1)
				return nil
			}
			// The owner stopped during executor shutdown without a complete
			// result. Do not start another read while Close is draining workers.
			e.innerList[id] = chunk.NewList(exec.RetTypes(e.innerExecs[id]), e.InitCap(), e.MaxChunkSize())
			return nil
		}
	}

	err = exec.Open(ctx, e.innerExecs[id])
	defer func() { terror.Log(exec.Close(e.innerExecs[id])) }()
	if err != nil {
		return err
	}
	// Simulate a slow inner execution after the inner executor is opened,
	// so the delay occurs when a real cop request would be in-flight.
	failpoint.Inject("parallelApplySlowInner", func(val failpoint.Value) {
		if ms, ok := val.(int); ok {
			select {
			case <-time.After(time.Duration(ms) * time.Millisecond):
			case <-ctx.Done():
				failpoint.Return(ctx.Err())
			}
		}
	})

	if e.useCache {
		// create a new one in this case since it may be in the cache
		e.innerList[id] = chunk.NewList(exec.RetTypes(e.innerExecs[id]), e.InitCap(), e.MaxChunkSize())
	} else {
		e.innerList[id].Reset()
	}

	innerIter := chunk.NewIterator4Chunk(e.innerChunk[id])
	for {
		// Fast-path: if the executor is shutting down (e.g. LIMIT
		// satisfied), skip the next cop request entirely.
		select {
		case <-e.exit:
			return nil
		default:
		}
		err := exec.Next(ctx, e.innerExecs[id], e.innerChunk[id])
		if err != nil {
			return err
		}
		if e.innerChunk[id].NumRows() == 0 {
			break
		}

		e.innerSelected[id], err = expression.VectorizedFilter(e.Ctx().GetExprCtx().GetEvalCtx(), e.Ctx().GetSessionVars().EnableVectorizedExpression, e.innerFilter[id], innerIter, e.innerSelected[id])
		if err != nil {
			return err
		}
		for row := innerIter.Begin(); row != innerIter.End(); row = innerIter.Next() {
			if e.innerSelected[id][row.Idx()] {
				e.innerList[id].AppendRow(row)
			}
		}
	}

	if e.useCache { // update the cache
		failpoint.Inject("parallelApplySetCachePanic", nil)
		if _, err := e.cache.Set(key, e.innerList[id]); err != nil {
			return err
		}
		if owned != nil {
			owned.list = e.innerList[id]
		}
	}
	return nil
}

// getCachedOrInflight returns the cached inner rows for key. On a miss, it
// returns the read of key that another worker is running, or registers a new
// one owned by the caller (isOwner).
func (e *ParallelNestedLoopApplyExec) getCachedOrInflight(key []byte) (value *chunk.List, inflight *inflightInner, isOwner bool, err error) {
	// Completed cache hits need only the cache's own synchronization. Keep
	// them out of the lock that coordinates in-flight misses across workers.
	value, err = e.cache.Get(key)
	if err != nil || value != nil {
		return value, nil, false, err
	}
	failpoint.InjectCall("parallelApplyCacheMiss")
	e.inflightMu.Lock()
	defer e.inflightMu.Unlock()
	if inflight, ok := e.inflight[string(key)]; ok {
		return nil, inflight, false, nil
	}
	// Recheck under inflightMu: an owner may have completed and unregistered
	// since our first lookup. Do not start a duplicate read in that case.
	value, err = e.cache.Get(key)
	if err != nil || value != nil {
		return value, nil, false, err
	}
	inflight = &inflightInner{done: make(chan struct{})}
	e.inflight[string(key)] = inflight
	return nil, inflight, true, nil
}

// finishInflight unregisters the reader of key and wakes the workers waiting
// for it. The owner has published either its completed list or its error before
// closing done. A completed list can be shared even if it did not fit the cache.
func (e *ParallelNestedLoopApplyExec) finishInflight(key []byte, inflight *inflightInner) {
	e.inflightMu.Lock()
	delete(e.inflight, string(key))
	e.inflightMu.Unlock()
	close(inflight.done)
}

func (e *ParallelNestedLoopApplyExec) fetchNextOuterRow(id int, req *chunk.Chunk) (row *chunk.Row, exit bool) {
	for {
		select {
		case outerRow, ok := <-e.outerRowCh:
			if !ok { // no more data
				return nil, false
			}
			e.outerChunkRefs[id] = outerRow.chunkRef
			if !outerRow.selected {
				if e.outer {
					e.joiners[id].OnMissMatch(false, outerRow.row, req)
				}
				e.releaseOuterRow(id)
				if req.IsFull() {
					return nil, false
				}
				continue // try the next outer row
			}
			return &outerRow.row, false
		case <-e.exit:
			return nil, true
		}
	}
}

func (e *ParallelNestedLoopApplyExec) fillInnerChunk(ctx context.Context, id int, req *chunk.Chunk) (err error) {
	req.Reset()
	for {
		if e.innerIter[id] == nil || e.innerIter[id].Current() == e.innerIter[id].End() {
			if e.outerRow[id] != nil && !e.hasMatch[id] {
				e.joiners[id].OnMissMatch(e.hasNull[id], *e.outerRow[id], req)
			}
			e.releaseOuterRow(id)
			var exit bool
			e.outerRow[id], exit = e.fetchNextOuterRow(id, req)
			if exit || req.IsFull() || e.outerRow[id] == nil {
				return nil
			}

			e.hasMatch[id] = false
			e.hasNull[id] = false

			err = e.fetchAllInners(ctx, id)
			if err != nil {
				return err
			}
			e.innerIter[id] = chunk.NewIterator4List(e.innerList[id])
			e.innerIter[id].Begin()
		}

		matched, isNull, err := e.joiners[id].TryToMatchInners(*e.outerRow[id], e.innerIter[id], req)
		e.hasMatch[id] = e.hasMatch[id] || matched
		e.hasNull[id] = e.hasNull[id] || isNull

		if err != nil || req.IsFull() {
			return err
		}
	}
}

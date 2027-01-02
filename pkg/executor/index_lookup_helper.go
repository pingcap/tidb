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
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/channel"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/size"
	"go.uber.org/zap"
)

// PROTOTYPE: helper scan for an ordered IndexLookUp that stops early.
//
// The ordered scan ("walk") reads index entries in the required order and looks every one of
// them up in the table to evaluate the table filters. The helper reads, concurrently, the
// handles of a second index whose access conditions are part of those filters. Once all of
// them are known:
//   - the index worker drops every ordered entry whose handle is not among them, so only
//     rows that can pass the filters are looked up;
//   - if they are few compared with the index entries the walk still has to read, the walk
//     is stopped, the helper's handles are looked up through the same table plan, and the
//     rows are sorted into the required order ("fallback").

const (
	// indexLookUpHelperLookupCost is how many ordered index entries cost about as much as one
	// table lookup of a helper handle. Hand-tuned from measurements.
	indexLookUpHelperLookupCost = 10
	// indexLookUpHelperMinObserved is how many ordered index entries must have been consumed
	// before the observed match rate is used in the fallback decision.
	indexLookUpHelperMinObserved = 1024
	// indexLookUpHelperTickEntries is how many filtered index entries the index worker reads
	// between two wake-ups of Next.
	indexLookUpHelperTickEntries = 16384
	// indexLookUpHelperMaxHandles bounds the helper result. A helper range with more handles
	// is abandoned: the walk then continues as if there were no helper.
	indexLookUpHelperMaxHandles = 4 << 20
	// indexLookUpHelperFreeEntries is how many entries the helper scan may read before its
	// reading is tied to the progress of the walk, see helperBudget.
	indexLookUpHelperFreeEntries = 16384
	// indexLookUpHelperFallbackBatch is the number of handles per table task in the fallback.
	indexLookUpHelperFallbackBatch = 20000
)

// Why a helper scan ended without a result, for the runtime statistics.
const (
	indexLookUpHelperGaveUpError int64 = iota + 1
	indexLookUpHelperGaveUpHandles
	indexLookUpHelperGaveUpMemory
	indexLookUpHelperGaveUpScanEnded
)

var indexLookUpHelperGaveUpReasons = map[int64]string{
	indexLookUpHelperGaveUpError:   "error",
	indexLookUpHelperGaveUpHandles: "too many handles",
	indexLookUpHelperGaveUpMemory:  "memory quota",
	// The ordered scan read its whole range first, so there is nothing left to filter.
	indexLookUpHelperGaveUpScanEnded: "ordered scan ended",
}

var errIndexLookUpHelperReady = errors.New("index lookup helper is ready")

// indexLookUpHelper is the per-executor state of the helper scan.
type indexLookUpHelper struct {
	// Immutable after build.
	reader      exec.Executor
	sortColIdxs []int
	sortDesc    []bool
	expectedCnt float64
	indexRows   float64
	// startAfter is the number of consumed ordered index entries at which the helper scan
	// is started; 0 starts it with the walk.
	startAfter float64

	// Per Open/Close cycle.
	wg sync.WaitGroup
	// launch starts the helper scan; it is nil once that has happened. Only Next uses it.
	launch func()
	// memTracker tracks the helper handle set, the handles of the returned rows and the
	// fallback's work list. It is a child of the executor's tracker.
	memTracker *memory.Tracker
	// quotaTracker is the session's tracker, which carries the statement's memory quota.
	quotaTracker *memory.Tracker
	// handles is published once, when the helper has read its whole range.
	handles atomic.Pointer[kv.HandleMap]
	// ready is closed after handles is published, to wake a Next that waits for the walk.
	ready chan struct{}
	woken bool

	// Read-ahead control once the result is used as a filter. Before that, almost no looked
	// up handle yields a row and the index worker reads far ahead; afterwards almost every
	// one does, so reading ahead by more than the rows still needed wastes index entries.
	// returned counts the rows returned; filteredDispatched / filteredConsumed count the
	// handles of filtered tasks handed to the table workers / fully consumed by Next;
	// filteredReturned counts the rows those tasks returned. progress wakes the index worker.
	returned           atomic.Int64
	filteredDispatched atomic.Int64
	filteredConsumed   atomic.Int64
	filteredReturned   atomic.Int64
	progress           chan struct{}
	// scanned counts all ordered index entries the index worker has read; filterScanned /
	// filterFound count those read with the filter and those of them that passed it. tick
	// wakes Next every indexLookUpHelperTickEntries filtered entries so that a walk that
	// finds few handles is reconsidered before it delivers its next task.
	scanned       atomic.Int64
	filterScanned atomic.Int64
	filterFound   atomic.Int64
	tick          chan struct{}
	// walkProgress wakes a helper scan that waits for its budget after the index worker
	// has read more entries. scanDone is closed when the index worker ends.
	walkProgress chan struct{}
	scanDone     chan struct{}

	// emitted holds the handles of the rows already returned, so that the fallback does not
	// return them again. It makes the fallback independent of ties in the required order.
	emitted *kv.HandleMap
	// emittedMem is the memory charged for emitted. noFallback is set once the fallback can
	// no longer happen, after which the returned handles are not kept. Only Next uses both.
	emittedMem int64
	noFallback bool
	// gaveUp is set by the helper scan when it ends without a result.
	gaveUp atomic.Bool
	// consumedEntries counts the ordered index entries behind the fully consumed tasks.
	consumedEntries int64

	fallbackActive bool
	fallbackRows   []chunk.Row
	fallbackCursor int

	// Close may run while Next is switching to the fallback. lifecycle makes the two take
	// turns at stopping the workers and replacing the context and the finished channel;
	// closed tells the fallback that Close has been there; fallbackWg lets Close wait for
	// the fallback's lookups.
	lifecycle  sync.Mutex
	closed     bool
	fallbackWg sync.WaitGroup
}

// startHelper resets the helper state for a new run of the walk. The helper scan itself is
// started here or, when the plan expects the walk to end first, by taskConsumed.
func (e *IndexLookUpExecutor) startHelper(ctx context.Context) {
	h := e.helper
	h.lifecycle.Lock()
	h.closed = false
	h.lifecycle.Unlock()
	h.ready = make(chan struct{})
	h.woken = false
	h.handles.Store(nil)
	h.resetMemTracker(e.memTracker)
	h.emitted = kv.NewHandleMap()
	h.emittedMem = 0
	// Without the sort columns the result only filters the walk, so there is no fallback.
	h.noFallback = h.sortColIdxs == nil
	h.gaveUp.Store(false)
	h.consumedEntries = 0
	h.returned.Store(0)
	h.filteredDispatched.Store(0)
	h.filteredConsumed.Store(0)
	h.filteredReturned.Store(0)
	h.progress = make(chan struct{}, 1)
	h.scanned.Store(0)
	h.filterScanned.Store(0)
	h.filterFound.Store(0)
	h.tick = make(chan struct{}, 1)
	h.walkProgress = make(chan struct{}, 1)
	h.scanDone = make(chan struct{})
	h.fallbackActive, h.fallbackRows, h.fallbackCursor = false, nil, 0
	h.launch = func() {
		h.launch = nil
		h.wg.Add(1)
		go e.runHelper(ctx)
	}
	if h.startAfter <= 0 {
		h.launch()
	}
}

// loadHelperHandles returns the complete helper result, or nil while there is none.
func (e *IndexLookUpExecutor) loadHelperHandles() *kv.HandleMap {
	if e.helper == nil {
		return nil
	}
	return e.helper.handles.Load()
}

// helperBudget is the number of entries the helper scan may have read by now. The helper is
// extra work on top of the walk, and it pays off only if the walk turns out to be long. So
// it may cost at most what the walk has cost so far: one unit per ordered index entry read
// plus the table lookup that entry leads to. The statement then never uses more than about
// twice the resources of the walk alone, however long both scans run, and a walk that is
// slowed down by a busy cluster slows its helper down with it.
func (h *indexLookUpHelper) helperBudget() int64 {
	return indexLookUpHelperFreeEntries + h.scanned.Load()*(1+indexLookUpHelperLookupCost)
}

// waitForBudget blocks the helper scan while it is ahead of its budget. It returns false
// when the helper should end: the index worker is done, or the statement is.
func (h *indexLookUpHelper) waitForBudget(ctx context.Context, read int64) bool {
	for {
		select {
		case <-h.scanDone:
			return false
		default:
		}
		if read < h.helperBudget() {
			return true
		}
		select {
		case <-h.walkProgress:
		case <-h.scanDone:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// runHelper reads the whole helper range. Without a result the walk simply continues, so an
// error only ends the helper: it is logged and shown in the runtime statistics, and the
// statement fails only if the walk meets an error of its own.
func (e *IndexLookUpExecutor) runHelper(ctx context.Context) {
	h := e.helper
	defer h.wg.Done()
	var waited time.Duration
	giveUp := func(reason int64, err error) {
		if ctx.Err() != nil {
			// The statement is ending, or the fallback or Close stopped the walk.
			return
		}
		h.gaveUp.Store(true)
		if e.stats != nil {
			atomic.StoreInt64(&e.stats.helperGaveUp, reason)
			atomic.StoreInt64(&e.stats.helperWait, int64(waited))
		}
		if err != nil {
			logutil.Logger(ctx).Warn("IndexLookUp helper scan failed, the ordered scan continues without it", zap.Error(err))
		}
	}
	// tracked is the memory consumed for the handle set. It is given back unless the set
	// is published, whichever way the helper ends.
	var tracked int64
	published := false
	defer func() {
		// A panic here would take the server down. The memory quota action is one source:
		// it has already sent the kill signal, which the walk reports.
		if r := recover(); r != nil {
			logutil.Logger(ctx).Warn("IndexLookUp helper scan panicked", zap.Error(util.GetRecoverError(r)), zap.Stack("stack"))
		}
		if !published {
			h.memTracker.Consume(-tracked)
		}
	}()
	failpoint.Inject("indexLookUpHelperNever", func() {
		// The helper never finishes: the walk must complete on its own.
		<-ctx.Done()
		failpoint.Return()
	})
	failpoint.Inject("indexLookUpHelperError", func() {
		giveUp(indexLookUpHelperGaveUpError, errors.New("injected helper scan error"))
		failpoint.Return()
	})
	start := time.Now()
	if err := exec.Open(ctx, h.reader); err != nil {
		_ = exec.Close(h.reader)
		giveUp(indexLookUpHelperGaveUpError, err)
		return
	}
	defer func() { _ = exec.Close(h.reader) }()
	handleIdx := make([]int, h.reader.Schema().Len())
	for i := range handleIdx {
		handleIdx[i] = i
	}
	handles := kv.NewHandleMap()
	chk := exec.NewFirstChunk(h.reader)
	var read int64
	for {
		if ctx.Err() != nil {
			return
		}
		if read >= h.helperBudget() {
			waitStart := time.Now()
			ok := h.waitForBudget(ctx, read)
			waited += time.Since(waitStart)
			if !ok {
				giveUp(indexLookUpHelperGaveUpScanEnded, nil)
				return
			}
		} else if !h.waitForBudget(ctx, read) {
			giveUp(indexLookUpHelperGaveUpScanEnded, nil)
			return
		}
		if err := exec.Next(ctx, h.reader, chk); err != nil {
			giveUp(indexLookUpHelperGaveUpError, err)
			return
		}
		if chk.NumRows() == 0 {
			break
		}
		read += int64(chk.NumRows())
		var delta int64
		for i := range chk.NumRows() {
			// Partitioned tables and global indexes get no helper, so the handle is never a
			// partition handle. getHandle would also read the index request, which the
			// index worker changes when it starts.
			handle, err := e.getHandleWithoutPartition(chk.GetRow(i), handleIdx, e.isCommonHandle(), getHandleFromIndex)
			if err != nil {
				giveUp(indexLookUpHelperGaveUpError, err)
				return
			}
			handles.Set(handle, struct{}{})
			delta += handleMapEntryMemUsage(handle)
		}
		if handles.Len() > indexLookUpHelperMaxHandles {
			giveUp(indexLookUpHelperGaveUpHandles, nil)
			return
		}
		// The helper is optional: give it up before it is the reason the statement
		// exceeds its memory quota.
		if limit := h.quotaTracker.GetBytesLimit(); limit > 0 && h.quotaTracker.BytesConsumed()+delta > limit {
			giveUp(indexLookUpHelperGaveUpMemory, nil)
			return
		}
		h.memTracker.Consume(delta)
		tracked += delta
	}
	if e.stats != nil {
		atomic.StoreInt64(&e.stats.helperBuild, int64(time.Since(start)))
		atomic.StoreInt64(&e.stats.helperWait, int64(waited))
		atomic.StoreInt64(&e.stats.helperHandles, int64(handles.Len()))
	}
	published = true
	h.handles.Store(handles)
	close(h.ready)
}

// handleMapEntryMemUsage is the memory one handle takes in a kv.HandleMap, following
// HandleMap.MemUsage.
func handleMapEntryMemUsage(handle kv.Handle) int64 {
	if handle.IsInt() {
		return size.SizeOfInt64 + size.SizeOfInterface
	}
	return size.SizeOfString + int64(len(handle.Encoded())) + kv.SizeofStrHandleVal + int64(handle.MemUsage())
}

// resetMemTracker releases what the previous run tracked and starts a new tracker under
// parent; a nil parent only releases.
func (h *indexLookUpHelper) resetMemTracker(parent *memory.Tracker) {
	if h.memTracker != nil {
		h.memTracker.Detach()
		h.memTracker = nil
	}
	if parent != nil {
		h.memTracker = memory.NewTracker(memory.LabelForIndexWorker, -1)
		h.memTracker.AttachTo(parent)
	}
}

// filteredBudget returns how many more handles the index worker may hand to the table
// workers while the helper result filters the walk: the rows still needed, scaled by the
// yield of the filtered handles consumed so far, minus the handles already in flight. It
// waits for Next to consume a task when there is no budget, and returns false when the
// worker should stop. A parent that needs more rows than estimated is not held back.
func (h *indexLookUpHelper) filteredBudget(ctx context.Context, finished <-chan struct{}) (int, bool) {
	for {
		need := h.expectedCnt - float64(h.returned.Load())
		if need <= 0 {
			return math.MaxInt32, true
		}
		consumed := float64(h.filteredConsumed.Load())
		yield := min((float64(h.filteredReturned.Load())+1)/(consumed+1), 1)
		budget := need/yield - (float64(h.filteredDispatched.Load()) - consumed)
		// The rows needed can be a fraction (the estimate of a parent that is not the limit
		// itself). Any positive budget dispatches a handle: with nothing in flight there is
		// no consumed task that would wake this worker again.
		if budget > 0 {
			return int(min(math.Ceil(budget), math.MaxInt32)), true
		}
		select {
		case <-h.progress:
		case <-ctx.Done():
			return 0, false
		case <-finished:
			return 0, false
		}
	}
}

// observeScan is called by the index worker after each index chunk.
func (h *indexLookUpHelper) observeScan(scanned, found int, filtered bool) {
	h.scanned.Add(int64(scanned))
	select {
	case h.walkProgress <- struct{}{}:
	default:
	}
	if !filtered {
		return
	}
	h.filterFound.Add(int64(found))
	before := h.filterScanned.Add(int64(scanned)) - int64(scanned)
	if before/indexLookUpHelperTickEntries != (before+int64(scanned))/indexLookUpHelperTickEntries {
		select {
		case h.tick <- struct{}{}:
		default:
		}
	}
}

// taskConsumed is called by Next for the current task; it counts the task once, as soon as
// all of its rows have been returned. The index worker may be waiting for exactly that.
func (h *indexLookUpHelper) taskConsumed(task *lookupTableTask) {
	if task.helperAccounted || task.cursor < len(task.rows) {
		return
	}
	task.helperAccounted = true
	h.consumedEntries += int64(task.scannedEntries)
	if h.launch != nil && float64(h.consumedEntries) >= h.startAfter {
		// The walk has gone on for longer than the plan expected.
		h.launch()
	}
	if task.helperFiltered {
		h.filteredConsumed.Add(int64(len(task.handles)))
		select {
		case h.progress <- struct{}{}:
		default:
		}
	}
}

// recordEmitted remembers the handles of rows that are being returned.
func (e *IndexLookUpExecutor) recordEmitted(task *lookupTableTask, rows []chunk.Row) error {
	e.helper.returned.Add(int64(len(rows)))
	if task.helperFiltered {
		e.helper.filteredReturned.Add(int64(len(rows)))
	}
	h := e.helper
	if !h.keepsEmitted() {
		return nil
	}
	var emittedMem int64
	for _, row := range rows {
		handle, err := e.getHandle(row, e.handleIdx, e.isCommonHandle(), getHandleFromTable)
		if err != nil {
			return err
		}
		h.emitted.Set(handle, struct{}{})
		emittedMem += handleMapEntryMemUsage(handle)
	}
	// The fallback is optional: give it up before the handles kept for it are the reason the
	// statement exceeds its memory quota. The walk can still return every row.
	if limit := h.quotaTracker.GetBytesLimit(); limit > 0 && h.quotaTracker.BytesConsumed()+emittedMem > limit {
		h.dropEmitted()
		return nil
	}
	h.memTracker.Consume(emittedMem)
	h.emittedMem += emittedMem
	return nil
}

// keepsEmitted reports whether the handles of the returned rows are still kept for the fallback.
func (h *indexLookUpHelper) keepsEmitted() bool {
	if h.noFallback {
		return false
	}
	if h.gaveUp.Load() {
		// There will be no helper result to fall back to.
		h.dropEmitted()
		return false
	}
	return true
}

// dropEmitted stops keeping the handles of the returned rows and rules the fallback out,
// which cannot tell the returned rows from the others without them.
func (h *indexLookUpHelper) dropEmitted() {
	h.noFallback = true
	h.emitted = nil
	h.memTracker.Consume(-h.emittedMem)
	h.emittedMem = 0
}

// shouldFallback decides whether looking up every helper handle is cheaper than continuing
// the walk. It is asked again as the walk proceeds, because the index entries still to read
// are estimated in two ways and the second one improves with every task:
//   - from the helper: its handles are an upper bound on the matching rows, so the walk
//     reads at least the share of the remaining index range that the needed rows are of them;
//   - from the walk itself: the rows returned per index entry consumed so far, which also
//     reflects the table filters that the helper index does not cover.
func (h *indexLookUpHelper) shouldFallback(helperHandles int) bool {
	returned := float64(h.emitted.Len())
	need := h.expectedCnt - returned
	if need <= 0 {
		return false
	}
	inner := float64(helperHandles)
	consumed := float64(h.consumedEntries)
	// The index estimate bounds the walk only until the walk has read more than it.
	remainingIndex := h.indexRows - float64(h.scanned.Load())
	estimateHolds := remainingIndex > 0
	remainingMatches := max(inner-returned, 0)
	var walk float64
	if estimateHolds {
		walk = remainingIndex
		if remainingMatches > need {
			walk = remainingIndex * need / remainingMatches
		}
	}
	if consumed >= indexLookUpHelperMinObserved {
		walk = max(walk, need*consumed/max(returned, 1))
	}
	if filterScanned := float64(h.filterScanned.Load()); filterScanned >= indexLookUpHelperTickEntries {
		// With the filter, the entries read per handle found say how far apart the
		// remaining matches are in the required order.
		walk = max(walk, need*filterScanned/max(float64(h.filterFound.Load()), 1))
	}
	if estimateHolds {
		walk = min(walk, remainingIndex)
	}
	// The walk still looks up the rows it returns; the fallback looks up every handle left.
	return remainingMatches*indexLookUpHelperLookupCost < walk+min(need, remainingMatches)*indexLookUpHelperLookupCost
}

// tryFallback switches to the fallback when the helper result is complete and small enough.
func (e *IndexLookUpExecutor) tryFallback(ctx context.Context) (bool, error) {
	h := e.helper
	if h.noFallback {
		return false, nil
	}
	select {
	case <-h.scanDone:
		// The index worker has read the whole ordered range, so every handle is with the
		// table workers already. A fallback would throw their results away to look the same
		// rows up again.
		return false, nil
	default:
	}
	handles := h.handles.Load()
	if handles == nil || !h.shouldFallback(handles.Len()) {
		return false, nil
	}
	return true, e.switchToFallback(ctx, handles)
}

// switchToFallback stops the walk, looks up the helper handles that were not returned yet and
// sorts the rows into the required order.
func (e *IndexLookUpExecutor) switchToFallback(ctx context.Context, helperHandles *kv.HandleMap) error {
	h := e.helper
	start := time.Now()
	// Stop the walk the same way Close does, then set up a fresh context for the lookups so
	// that Close keeps working afterwards. The setup runs in a function so that the lock is
	// released when it panics, as the memory charge does when the quota is exceeded: Close
	// takes the same lock.
	var (
		tasks    []*lookupTableTask
		workers  int
		todoCnt  int
		next     atomic.Int64
		firstErr atomic.Pointer[error]
	)
	workerCtx, finished, err := func() (context.Context, chan struct{}, error) {
		h.lifecycle.Lock()
		defer h.lifecycle.Unlock()
		if h.closed {
			return nil, nil, context.Canceled
		}
		e.cancelFunc()
		close(e.finished)
		channel.Clear(e.resultCh)
		e.idxWorkerWg.Wait()
		e.tblWorkerWg.Wait()
		if e.resultCurr != nil {
			e.resultCurr.abortAdaptiveLimitReservation(e.adaptiveLimitController)
			if e.resultCurr.memTracker != nil {
				e.resultCurr.memTracker.Consume(-e.resultCurr.memUsage)
			}
			e.resultCurr = nil
		}
		e.workerCtx, e.cancelFunc = context.WithCancel(ctx)
		e.finished = make(chan struct{})
		h.fallbackActive = true

		failpoint.Inject("indexLookUpHelperFallbackSetupPanic", func() {
			panic("indexLookUpHelperFallbackSetupPanic")
		})
		h.memTracker.Consume(int64(helperHandles.Len()) * size.SizeOfInterface)
		todo := make([]kv.Handle, 0, helperHandles.Len())
		helperHandles.Range(func(handle kv.Handle, _ any) bool {
			if _, ok := h.emitted.Get(handle); !ok {
				todo = append(todo, handle)
			}
			return true
		})
		todoCnt = len(todo)
		slices.SortFunc(todo, func(a, b kv.Handle) int { return a.Compare(b) })

		tasks = make([]*lookupTableTask, 0, len(todo)/indexLookUpHelperFallbackBatch+1)
		for i := 0; i < len(todo); i += indexLookUpHelperFallbackBatch {
			tasks = append(tasks, &lookupTableTask{
				id:      len(tasks),
				handles: todo[i:min(i+indexLookUpHelperFallbackBatch, len(todo))],
				doneCh:  make(chan error, 1),
			})
		}
		workers = min(max(e.indexLookupConcurrency, 1), len(tasks))
		// Registered before Close can get in, so that it waits for these lookups.
		h.fallbackWg.Add(workers)
		return e.workerCtx, e.finished, nil
	}()
	if err != nil {
		return err
	}
	for range workers {
		go func() {
			defer h.fallbackWg.Done()
			defer func() {
				if r := recover(); r != nil {
					err := util.GetRecoverError(r)
					firstErr.CompareAndSwap(nil, &err)
				}
			}()
			for firstErr.Load() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(tasks) {
					return
				}
				tracker := memory.NewTracker(tasks[i].id, -1)
				tracker.AttachTo(e.memTracker)
				w := &tableWorker{idxLookup: e, finished: finished, handleIdx: e.handleIdx, memTracker: tracker}
				if err := w.executeTask(workerCtx, tasks[i]); err != nil {
					firstErr.CompareAndSwap(nil, &err)
				}
			}
		}()
	}
	h.fallbackWg.Wait()
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.closed {
		// Close has released the helper state.
		return context.Canceled
	}
	if errp := firstErr.Load(); errp != nil {
		return *errp
	}
	for _, task := range tasks {
		h.fallbackRows = append(h.fallbackRows, task.rows...)
	}
	if err := e.sortFallbackRows(); err != nil {
		return err
	}
	if e.stats != nil {
		atomic.StoreInt64(&e.stats.fallbackTime, int64(time.Since(start)))
		atomic.StoreInt64(&e.stats.fallbackHandles, int64(todoCnt))
		atomic.StoreInt64(&e.stats.fallbackRows, int64(len(h.fallbackRows)))
	}
	return nil
}

func (e *IndexLookUpExecutor) sortFallbackRows() error {
	h := e.helper
	tps := e.RetFieldTypes()
	typeCtx := e.ectx.GetEvalCtx().TypeCtx()
	collators := make([]collate.Collator, len(h.sortColIdxs))
	for i, col := range h.sortColIdxs {
		collators[i] = collate.GetCollator(tps[col].GetCollate())
	}
	var sortErr error
	slices.SortStableFunc(h.fallbackRows, func(a, b chunk.Row) int {
		for i, col := range h.sortColIdxs {
			da, db := a.GetDatum(col, tps[col]), b.GetDatum(col, tps[col])
			cmp, err := da.Compare(typeCtx, &db, collators[i])
			if err != nil && sortErr == nil {
				sortErr = err
			}
			if cmp != 0 {
				if h.sortDesc[i] {
					return -cmp
				}
				return cmp
			}
		}
		return 0
	})
	return sortErr
}

// emitFallback appends the next rows of the sorted fallback output to req.
func (h *indexLookUpHelper) emitFallback(req *chunk.Chunk) {
	// Close may run during Next and releases the rows under the same lock.
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.closed {
		return
	}
	n := min(len(h.fallbackRows)-h.fallbackCursor, req.RequiredRows()-req.NumRows())
	if n > 0 {
		req.AppendRows(h.fallbackRows[h.fallbackCursor : h.fallbackCursor+n])
		h.fallbackCursor += n
	}
}

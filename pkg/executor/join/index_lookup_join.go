// Copyright 2017 PingCAP, Inc.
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
	"bytes"
	"context"
	"fmt"
	"runtime/trace"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mvmap"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"go.uber.org/zap"
)

var _ exec.Executor = &IndexLookUpJoin{}

// IndexLookUpJoin employs one outer worker and N innerWorkers to execute concurrently.
// It preserves the order of the outer table and support batch lookup.
//
// The execution flow is very similar to IndexLookUpReader:
// 1. outerWorker read N outer rows, build a task and send it to result channel and inner worker channel.
// 2. The innerWorker receives the task, builds key ranges from outer rows and fetch inner rows, builds inner row hash map.
// 3. main thread receives the task, waits for inner worker finish handling the task.
// 4. main thread join each outer row by look up the inner rows hash map in the task.
type IndexLookUpJoin struct {
	exec.BaseExecutor

	resultCh   <-chan *lookUpJoinTask
	cancelFunc context.CancelFunc
	WorkerWg   *sync.WaitGroup

	OuterCtx OuterCtx
	InnerCtx InnerCtx

	task       *lookUpJoinTask
	JoinResult *chunk.Chunk
	innerIter  *chunk.Iterator4Slice

	Joiner      Joiner
	IsOuterJoin bool

	requiredRows int64

	IndexRanges   ranger.MutableRanges
	KeyOff2IdxOff []int
	innerPtrBytes [][]byte

	// LastColHelper store the information for last col if there's complicated filter like col > x_col and col < x_col + 100.
	LastColHelper *physicalop.ColWithCmpFuncManager

	memTracker *memory.Tracker // track memory usage.

	stats    *indexLookUpJoinRuntimeStats
	Finished *atomic.Value
	prepared bool

	// AdaptiveLimitEligible indicates that the outer physical property must keep
	// order. The executor builder uses it only as an adaptive LIMIT eligibility gate.
	AdaptiveLimitEligible bool
	// AdaptiveLimitController bounds outer tasks and, for a double read, is
	// shared with the outer IndexLookUp. LimitExec controls its lifecycle.
	AdaptiveLimitController *exec.AdaptiveLimitController

	// OuterKeyBounds (PROTOTYPE) tell which outer rows need no lookup, see OuterKeyBound.
	OuterKeyBounds []*OuterKeyBound
	// OuterKeyBoundEmptyEndsJoin (PROTOTYPE) is set for a join that returns only
	// matched rows: when a bound shows that no inner row can match, the join
	// ends without reading the outer side.
	OuterKeyBoundEmptyEndsJoin bool
	// HelperExec (PROTOTYPE) produces the whole inner side on its own. It runs in the
	// background while the inner workers look the inner side up per outer batch; when it
	// finishes, helper is set and the inner workers answer from it instead.
	HelperExec exec.Executor
	// HelperLazy (PROTOTYPE): start the helper only when the outer rows read so far, times
	// fallbackLookupCost, reach HelperInnerRows. See PhysicalIndexJoin.HelperLazy.
	HelperLazy      bool
	HelperInnerRows float64
	// HelperColMap (PROTOTYPE) is set when the helper rows are not laid out as the inner
	// rows: for every inner column, its position in a helper row, or -1 for a column the
	// helper does not return and the join does not read (filled with NULL).
	HelperColMap []int
	// HelperEmptyEndsJoin (PROTOTYPE) is set for an inner join: once the helper has read the
	// whole inner side and found no row, no outer row can match and the join is finished.
	HelperEmptyEndsJoin bool
	// eagerHelperPending: the helper of an ordered join has not been started yet, see
	// maybeStartEagerHelper. workerCtx is the context it will run on.
	eagerHelperPending bool
	workerCtx          context.Context
	lazy               *indexJoinLazyHelper
	// pace bounds the helper by the work of the outer scan. A pointer for the same reason
	// as helper; nil leaves the helper unbounded (tests that finish it first).
	pace *indexJoinHelperPace
	// outerRowsRead counts the outer rows the outer worker has read since Open. A pointer
	// for the same reason as helper. A parent join's pace reads it, see newIndexJoinHelperPace.
	outerRowsRead *atomic.Int64
	// helper is a pointer because IndexNestedLoopHashJoin copies this struct by value.
	helper *atomic.Pointer[indexJoinHelperResult]

	// FallbackExec (PROTOTYPE) is the whole join in the opposite direction, unordered.
	// When the helper result turns out to be small, the join stops its ordered outer scan,
	// runs FallbackExec, sorts its output and continues from the rows already returned.
	FallbackExec        exec.Executor
	FallbackSortCols    []int
	FallbackSortDesc    []bool
	FallbackExpectedCnt float64
	FallbackOuterRows   float64
	fallbackActive      bool
	fallbackList        *chunk.List
	fallbackRows        []chunk.Row
	fallbackCursor      int
	returnedRows        int // rows returned by earlier Next calls
	consumedOuterRows   int
}

// fallbackLookupCost is how many outer index entries read in order (and probed in memory)
// cost about as much as one lookup of the outer side by key. Hand-tuned from measurements.
const fallbackLookupCost = 25

// fallbackMinObserved is how many outer rows the join must have consumed before the observed
// match rate is used in the fallback decision.
const fallbackMinObserved = 1024

// indexJoinHelperFreeRows is how many rows the helper may read before its reading is tied to
// the progress of the outer scan, see indexJoinHelperPace.
const indexJoinHelperFreeRows = 16384

// indexJoinHelperPace bounds the helper by the work the join has done without it. The helper
// is extra work that pays off only if the ordered outer scan turns out to be long. So it may
// cost at most what that scan has cost so far: one unit per outer row read plus the inner
// lookup that row leads to. The statement then never uses more than about twice the
// resources of the join alone, however long both run, and a join that is slowed down by a
// busy cluster slows its helper down with it. A helper row is counted as one unit whatever
// the helper plan does to produce it.
//
// When the outer side is itself an index join, an outer row of this join costs the outer
// rows and lookups that the child join spent on it, and they arrive far more slowly than
// rows from a scan. The work of the chain of index joins below is therefore counted too.
type indexJoinHelperPace struct {
	// outerRows are the outer row counters of this join and of the index joins that form
	// its outer side, top down.
	outerRows []*atomic.Int64
	// progress wakes a waiting helper after the outer worker has read more rows; outerDone
	// is closed when the outer worker ends.
	progress  chan struct{}
	outerDone chan struct{}
}

// indexJoinHelperPollInterval is how often a waiting helper looks at the progress of the
// joins below, which do not wake it.
const indexJoinHelperPollInterval = 5 * time.Millisecond

// newIndexJoinHelperPace is called after Open, which has set outerRowsRead in e and in
// every index join of its outer side.
func newIndexJoinHelperPace(e *IndexLookUpJoin) *indexJoinHelperPace {
	p := &indexJoinHelperPace{progress: make(chan struct{}, 1), outerDone: make(chan struct{})}
	for join := e; join != nil && join.outerRowsRead != nil; {
		p.outerRows = append(p.outerRows, join.outerRowsRead)
		if join.ChildrenLen() == 0 {
			break
		}
		join, _ = join.Children(0).(*IndexLookUpJoin)
	}
	return p
}

// wake is called by the outer worker after it has read more outer rows.
func (p *indexJoinHelperPace) wake() {
	if p == nil {
		return
	}
	select {
	case p.progress <- struct{}{}:
	default:
	}
}

// budget is the number of rows the helper may have read by now.
func (p *indexJoinHelperPace) budget() int64 {
	var rows int64
	for _, counter := range p.outerRows {
		rows += counter.Load()
	}
	return indexJoinHelperFreeRows + rows*(1+fallbackLookupCost)
}

// waitForBudget blocks the helper while it is ahead of its budget. It returns false when the
// helper should end: the outer worker is done, so no outer row is left for a helper result
// to answer, or the statement is.
func (p *indexJoinHelperPace) waitForBudget(ctx context.Context, read int64) bool {
	if p == nil {
		return true
	}
	for {
		select {
		case <-p.outerDone:
			return false
		default:
		}
		if read < p.budget() {
			return true
		}
		var poll <-chan time.Time
		if len(p.outerRows) > 1 {
			poll = time.After(indexJoinHelperPollInterval)
		}
		select {
		case <-p.progress:
		case <-poll:
		case <-p.outerDone:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// loadHelper returns the finished helper result, or nil while there is none.
func (e *IndexLookUpJoin) loadHelper() *indexJoinHelperResult {
	if e.helper == nil {
		return nil
	}
	return e.helper.Load()
}

// shouldFallback decides, once the helper has finished, whether looking the outer side up
// for every helper row is cheaper than continuing the ordered outer scan. returned is the
// number of rows this join has already produced. It is asked again as the scan proceeds,
// because the outer rows still to read are estimated in two ways and the second one
// improves with every row:
//   - from the helper: its rows are an upper bound on the matches, so the scan reads at
//     least the share of the remaining outer side that the needed rows are of them;
//   - from the scan itself: the rows returned per outer row consumed so far. This is the
//     only evidence when the outer side is itself a join or carries filters, where a
//     helper row need not match any outer row.
func (e *IndexLookUpJoin) shouldFallback(h *indexJoinHelperResult, returned int) bool {
	need := e.FallbackExpectedCnt - float64(returned)
	if need <= 0 {
		// Only a join that is not directly under the limit gets here: its expected count
		// came from the estimated selectivity of the operators above it, and that estimate
		// was too low. How many more rows the parent will ask for is unknown; assume as
		// many again as it has already taken.
		need = max(float64(returned), 1)
	}
	inner := float64(h.rows.Len())
	consumed := float64(e.consumedOuterRows)
	// The outer estimate bounds the scan only until the scan has read more than it.
	remainingOuter := e.FallbackOuterRows - consumed
	estimateHolds := remainingOuter > 0
	var walk float64
	if estimateHolds {
		remainingMatches := max(inner-float64(returned), 0)
		walk = remainingOuter
		if remainingMatches > need {
			walk = remainingOuter * need / remainingMatches
		}
	}
	if consumed >= fallbackMinObserved {
		walk = max(walk, need*consumed/max(float64(returned), 1))
	}
	if estimateHolds {
		walk = min(walk, remainingOuter)
	}
	return inner*fallbackLookupCost < walk
}

// switchToFallback stops the ordered scan and its workers, runs the fallback join to the
// end and sorts its output. The rows already returned are the first rows of that order, so
// output continues after them; this assumes the required order is total.
func (e *IndexLookUpJoin) switchToFallback(ctx context.Context, returned int) error {
	start := time.Now()
	e.cancelFunc()
	e.WorkerWg.Wait()
	if err := exec.Open(ctx, e.FallbackExec); err != nil {
		terror.Log(exec.Close(e.FallbackExec))
		return err
	}
	e.fallbackList = chunk.NewList(exec.RetTypes(e.FallbackExec), e.InitCap(), e.MaxChunkSize())
	for {
		chk := e.fallbackList.AllocChunk()
		if err := exec.Next(ctx, e.FallbackExec, chk); err != nil {
			terror.Log(exec.Close(e.FallbackExec))
			return err
		}
		if chk.NumRows() == 0 {
			break
		}
		e.fallbackList.Add(chk)
	}
	if err := exec.Close(e.FallbackExec); err != nil {
		return err
	}
	e.fallbackRows = make([]chunk.Row, 0, e.fallbackList.Len())
	for i := range e.fallbackList.NumChunks() {
		chk := e.fallbackList.GetChunk(i)
		for j := range chk.NumRows() {
			e.fallbackRows = append(e.fallbackRows, chk.GetRow(j))
		}
	}
	tps := exec.RetTypes(e.FallbackExec)
	typeCtx := e.Ctx().GetSessionVars().StmtCtx.TypeCtx()
	collators := make([]collate.Collator, len(e.FallbackSortCols))
	for i, col := range e.FallbackSortCols {
		collators[i] = collate.GetCollator(tps[col].GetCollate())
	}
	slices.SortFunc(e.fallbackRows, func(a, b chunk.Row) int {
		for i, col := range e.FallbackSortCols {
			da, db := a.GetDatum(col, tps[col]), b.GetDatum(col, tps[col])
			cmp, err := da.Compare(typeCtx, &db, collators[i])
			terror.Log(err)
			if cmp != 0 {
				if e.FallbackSortDesc[i] {
					return -cmp
				}
				return cmp
			}
		}
		return 0
	})
	e.fallbackCursor = min(returned, len(e.fallbackRows))
	e.fallbackActive = true
	if e.stats != nil {
		e.stats.fallbackTime = int64(time.Since(start))
		e.stats.fallbackRows = int64(len(e.fallbackRows))
		e.stats.fallbackSkipped = int64(e.fallbackCursor)
	}
	return nil
}

// emitFallback appends the next rows of the sorted fallback output to req.
func (e *IndexLookUpJoin) emitFallback(req *chunk.Chunk) {
	for e.fallbackCursor < len(e.fallbackRows) && !req.IsFull() {
		req.AppendRow(e.fallbackRows[e.fallbackCursor])
		e.fallbackCursor++
	}
}

// indexJoinLazyHelper counts the outer rows read and remembers whether the helper was started.
type indexJoinLazyHelper struct {
	outerRows atomic.Int64
	started   atomic.Bool
}

// maybeStartHelper is called by the outer worker for every task it builds. The worker holds
// a count of wg while it runs, so adding to wg here cannot race with Close waiting on it.
func (e *IndexLookUpJoin) maybeStartHelper(ctx context.Context, wg *sync.WaitGroup, outerRows int) {
	lazy := e.lazy
	if lazy == nil || lazy.started.Load() {
		return
	}
	n := lazy.outerRows.Add(int64(outerRows))
	if float64(n)*fallbackLookupCost >= e.HelperInnerRows && lazy.started.CompareAndSwap(false, true) {
		if e.stats != nil {
			atomic.StoreInt64(&e.stats.helperStartRows, n)
		}
		wg.Add(1)
		go e.runHelper(ctx, wg)
	}
}

// indexJoinHelperResult is the complete inner side, hashed on the inner join keys.
type indexJoinHelperResult struct {
	rows *chunk.List
	m    map[string][]chunk.RowPtr
}

// runHelper reads the whole helper executor and publishes its result. Errors are ignored:
// without a helper result the join simply keeps looking the inner side up.
func (e *IndexLookUpJoin) runHelper(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	failpoint.Inject("indexJoinHelperNever", func() {
		// The helper never finishes: the join must complete with lookups alone.
		<-ctx.Done()
		failpoint.Return()
	})
	start := time.Now()
	if err := exec.Open(ctx, e.HelperExec); err != nil {
		terror.Log(exec.Close(e.HelperExec))
		return
	}
	defer func() { terror.Log(exec.Close(e.HelperExec)) }()
	res := &indexJoinHelperResult{
		rows: chunk.NewList(e.helperRowTypes(), e.InitCap(), e.MaxChunkSize()),
		m:    make(map[string][]chunk.RowPtr),
	}
	tz := e.Ctx().GetSessionVars().StmtCtx.TimeZone()
	keyBuf := make([]byte, 0, 64)
	pace := e.pace
	var read int64
	var waited time.Duration
	for {
		if ctx.Err() != nil {
			return
		}
		behind := pace != nil && read >= pace.budget()
		waitStart := time.Now()
		ok := pace.waitForBudget(ctx, read)
		if behind {
			waited += time.Since(waitStart)
		}
		if !ok {
			if e.stats != nil && ctx.Err() == nil {
				atomic.StoreInt64(&e.stats.helperOuterEnded, 1)
			}
			return
		}
		var chk *chunk.Chunk
		if e.HelperColMap == nil {
			chk = res.rows.AllocChunk()
		} else {
			// Not reused: its columns are handed over to the remapped chunk.
			chk = exec.NewFirstChunk(e.HelperExec)
		}
		if err := exec.Next(ctx, e.HelperExec, chk); err != nil {
			return
		}
		if chk.NumRows() == 0 {
			break
		}
		read += int64(chk.NumRows())
		chk = e.helperChunkAsInner(chk)
		chkIdx := uint32(res.rows.NumChunks())
		res.rows.Add(chk)
	nextRow:
		for j := range chk.NumRows() {
			row := chk.GetRow(j)
			keyBuf = keyBuf[:0]
			for i, keyCol := range e.InnerCtx.HashCols {
				if row.IsNull(keyCol) && !e.InnerCtx.HashIsNullEQ[i] {
					continue nextRow
				}
				d := row.GetDatum(keyCol, e.InnerCtx.RowTypes[keyCol])
				var err error
				if keyBuf, err = codec.EncodeKey(tz, keyBuf, d); err != nil {
					return
				}
			}
			res.m[string(keyBuf)] = append(res.m[string(keyBuf)], chunk.RowPtr{ChkIdx: chkIdx, RowIdx: uint32(j)})
		}
	}
	if e.stats != nil {
		atomic.StoreInt64(&e.stats.helperBuild, int64(time.Since(start)))
		atomic.StoreInt64(&e.stats.helperRows, int64(res.rows.Len()))
		atomic.StoreInt64(&e.stats.helperWait, int64(waited))
	}
	e.helper.Store(res)
}

// helperRowTypes returns the types of the rows kept in the helper result, which are laid out
// as the inner rows.
func (e *IndexLookUpJoin) helperRowTypes() []*types.FieldType {
	if e.HelperColMap == nil {
		return exec.RetTypes(e.HelperExec)
	}
	return e.InnerCtx.RowTypes
}

// helperChunkAsInner lays a chunk read from the helper out as inner rows, see HelperColMap.
// The columns are shared with src, not copied.
func (e *IndexLookUpJoin) helperChunkAsInner(src *chunk.Chunk) *chunk.Chunk {
	if e.HelperColMap == nil {
		return src
	}
	n := src.NumRows()
	dst := chunk.New(e.InnerCtx.RowTypes, 0, n)
	for i, from := range e.HelperColMap {
		if from >= 0 {
			dst.SetCol(i, src.Column(from))
			continue
		}
		col := chunk.NewColumn(e.InnerCtx.RowTypes[i], n)
		col.AppendNNulls(n)
		dst.SetCol(i, col)
	}
	return dst
}

// fillInnerFromHelper answers a task from the helper result: the inner rows of the task are
// the helper rows whose key equals one of the task's outer keys.
func (iw *innerWorker) fillInnerFromHelper(task *lookUpJoinTask, h *indexJoinHelperResult) {
	task.innerResult = chunk.NewList(iw.RowTypes, iw.ctx.GetSessionVars().InitChunkSize, iw.ctx.GetSessionVars().MaxChunkSize)
	task.innerResult.GetMemTracker().SetLabel(memory.LabelForBuildSideResult)
	task.innerResult.GetMemTracker().AttachTo(task.memTracker)
	seen := make(map[string]struct{}, task.outerResult.Len())
	for _, keys := range task.encodedLookUpKeys {
		for i := range keys.NumRows() {
			if keys.GetRow(i).IsNull(0) {
				continue
			}
			key := keys.GetRow(i).GetBytes(0)
			ptrs, ok := h.m[string(key)]
			if !ok {
				continue
			}
			if _, dup := seen[string(key)]; dup {
				continue
			}
			seen[string(key)] = struct{}{}
			for _, ptr := range ptrs {
				task.innerResult.AppendRow(h.rows.GetRow(ptr))
			}
		}
	}
	if iw.stats != nil {
		atomic.AddInt64(&iw.lookup.stats.helperTasks, 1)
	}
}

// OuterCtx is the outer ctx used in index lookup join
type OuterCtx struct {
	RowTypes  []*types.FieldType
	KeyCols   []int
	HashTypes []*types.FieldType
	HashCols  []int
	Filter    expression.CNFExprs
}

// IndexJoinExecutorBuilder is the interface used by index lookup join to build the executor, this interface
// is added to avoid cycle import
type IndexJoinExecutorBuilder interface {
	BuildExecutorForIndexJoin(ctx context.Context, lookUpContents []*IndexJoinLookUpContent,
		indexRanges []*ranger.Range, keyOff2IdxOff []int, cwc *physicalop.ColWithCmpFuncManager, canReorderHandles bool, memTracker *memory.Tracker, interruptSignal *atomic.Value) (exec.Executor, error)
}

// InnerCtx is the inner side ctx used in index lookup join
type InnerCtx struct {
	ReaderBuilder IndexJoinExecutorBuilder
	RowTypes      []*types.FieldType
	KeyCols       []int
	KeyColIDs     []int64 // the original ID in its table, used by dynamic partition pruning
	KeyCollators  []collate.Collator
	HashTypes     []*types.FieldType
	HashCols      []int
	HashCollators []collate.Collator
	// HashIsNullEQ marks which hash keys are null-safe equal (<=>).
	// The slice aligns with HashCols; positions corresponding to join keys can be true.
	HashIsNullEQ []bool
	ColLens      []int
	HasPrefixCol bool
}

type lookUpJoinTask struct {
	outerResult *chunk.List
	outerMatch  [][]bool

	innerResult       *chunk.List
	encodedLookUpKeys []*chunk.Chunk
	lookupMap         *mvmap.MVMap
	matchedInners     []chunk.Row
	innerExec         exec.Executor

	doneCh   chan error
	cursor   chunk.RowPtr
	hasMatch bool
	hasNull  bool

	memTracker *memory.Tracker // track memory usage.
}

type outerWorker struct {
	OuterCtx

	lookup *IndexLookUpJoin

	ctx      sessionctx.Context
	executor exec.Executor

	maxBatchSize int
	batchSize    int

	// A single-read reader can return more than RequiredRows. Keep the tail
	// here until a later task has reserved space for it.
	pendingOuterChunk *chunk.Chunk
	pendingOuterRow   int

	resultCh chan<- *lookUpJoinTask
	innerCh  chan<- *lookUpJoinTask

	parentMemTracker *memory.Tracker
}

type innerWorker struct {
	InnerCtx

	taskCh   <-chan *lookUpJoinTask
	outerCtx OuterCtx
	ctx      sessionctx.Context
	lookup   *IndexLookUpJoin

	indexRanges           []*ranger.Range
	nextColCompareFilters *physicalop.ColWithCmpFuncManager
	keyOff2IdxOff         []int
	maxFetchSize          int
	stats                 *innerWorkerRuntimeStats
	memTracker            *memory.Tracker
}

// Open implements the Executor interface.
func (e *IndexLookUpJoin) Open(ctx context.Context) error {
	if e.RuntimeStats() != nil {
		e.stats = &indexLookUpJoinRuntimeStats{}
	}
	e.Joiner.resetJoinedRows(e.RuntimeStats() != nil)
	e.outerRowsRead = new(atomic.Int64)
	err := exec.Open(ctx, e.Children(0))
	if err != nil {
		return err
	}
	if len(e.InnerCtx.HashIsNullEQ) != len(e.InnerCtx.HashCols) {
		return errors.New("index lookup join: hash null-eq flags length must match hash cols length")
	}
	e.memTracker = memory.NewTracker(e.ID(), -1)
	e.memTracker.AttachTo(e.Ctx().GetSessionVars().StmtCtx.MemTracker)
	e.innerPtrBytes = make([][]byte, 0, 8)
	e.Finished.Store(false)
	e.cancelFunc = nil
	return nil
}

func (e *IndexLookUpJoin) startWorkers(ctx context.Context, initBatchSize int) {
	concurrency := e.Ctx().GetSessionVars().IndexLookupJoinConcurrency()
	if e.stats != nil {
		e.stats.concurrency = concurrency
	}
	resultCh := make(chan *lookUpJoinTask, concurrency)
	e.resultCh = resultCh
	workerCtx, cancelFunc := context.WithCancel(ctx)
	e.cancelFunc = cancelFunc
	if e.HelperExec != nil {
		e.helper = new(atomic.Pointer[indexJoinHelperResult])
	}
	helperStarted := false
	failpoint.Inject("indexJoinHelperFirst", func() {
		// Finish the helper before any lookup starts, so that tests can rely on every
		// inner task seeing its result.
		if e.HelperExec != nil {
			helperStarted = true
			e.WorkerWg.Add(1)
			e.runHelper(workerCtx, e.WorkerWg)
		}
	})
	e.pace = nil
	if e.HelperExec != nil && !helperStarted {
		e.pace = newIndexJoinHelperPace(e)
		if e.HelperLazy {
			e.lazy = new(indexJoinLazyHelper)
		} else {
			// Started by maybeStartEagerHelper once the ordered scan proves slow.
			e.eagerHelperPending, e.workerCtx = true, workerCtx
		}
	}
	innerCh := make(chan *lookUpJoinTask, concurrency)
	e.WorkerWg.Add(1)
	go e.newOuterWorker(resultCh, innerCh, initBatchSize).run(workerCtx, e.WorkerWg)
	for range concurrency {
		innerWorker := e.newInnerWorker(innerCh)
		e.WorkerWg.Add(1)
		go innerWorker.run(workerCtx, e.WorkerWg)
	}
}

// eagerHelperStartRows is how many outer rows an ordered join consumes before its match rate
// is taken as evidence that the scan is slow. Under adaptive limit scan the outer side is
// read in windows that start small and double, so a larger number costs a slow scan several
// more round trips before the helper starts.
const eagerHelperStartRows = 256

// maybeStartEagerHelper starts the helper of an ordered join once the scan has consumed
// eagerHelperStartRows outer rows and returns fewer than one row per fallbackLookupCost of
// them. A scan that finds its rows quickly ends before that, and a helper started with it
// would only compete with its lookups; reading the first outer rows costs a slow scan
// little. returned is the number of rows the join has produced. It runs on the goroutine
// that calls Next and Close, so adding to WorkerWg here cannot race with Close waiting.
func (e *IndexLookUpJoin) maybeStartEagerHelper(returned int) {
	if !e.eagerHelperPending || e.consumedOuterRows < eagerHelperStartRows ||
		float64(returned)*fallbackLookupCost >= float64(e.consumedOuterRows) {
		return
	}
	e.eagerHelperPending = false
	if e.stats != nil {
		atomic.StoreInt64(&e.stats.helperStartRows, int64(e.consumedOuterRows))
	}
	e.WorkerWg.Add(1)
	go e.runHelper(e.workerCtx, e.WorkerWg)
}

func (e *IndexLookUpJoin) newOuterWorker(resultCh, innerCh chan *lookUpJoinTask, initBatchSize int) *outerWorker {
	maxBatchSize := e.Ctx().GetSessionVars().IndexJoinBatchSize
	batchSize := min(initBatchSize, maxBatchSize)
	ow := &outerWorker{
		OuterCtx:         e.OuterCtx,
		ctx:              e.Ctx(),
		executor:         e.Children(0),
		resultCh:         resultCh,
		innerCh:          innerCh,
		batchSize:        batchSize,
		maxBatchSize:     maxBatchSize,
		parentMemTracker: e.memTracker,
		lookup:           e,
	}
	return ow
}

func (e *IndexLookUpJoin) newInnerWorker(taskCh chan *lookUpJoinTask) *innerWorker {
	// Since multiple inner workers run concurrently, we should copy join's IndexRanges for every worker to avoid data race.
	copiedRanges := make([]*ranger.Range, 0, len(e.IndexRanges.Range()))
	for _, ran := range e.IndexRanges.Range() {
		copiedRanges = append(copiedRanges, ran.Clone())
	}

	var innerStats *innerWorkerRuntimeStats
	if e.stats != nil {
		innerStats = &e.stats.innerWorker
	}
	iw := &innerWorker{
		InnerCtx:      e.InnerCtx,
		outerCtx:      e.OuterCtx,
		taskCh:        taskCh,
		ctx:           e.Ctx(),
		indexRanges:   copiedRanges,
		keyOff2IdxOff: e.KeyOff2IdxOff,
		stats:         innerStats,
		lookup:        e,
		memTracker:    memory.NewTracker(memory.LabelForIndexJoinInnerWorker, -1),
	}
	failpoint.Inject("inlNewInnerPanic", func(val failpoint.Value) {
		if val.(bool) {
			panic("test inlNewInnerPanic")
		}
	})
	iw.memTracker.AttachTo(e.memTracker)
	if len(copiedRanges) != 0 {
		// We should not consume this memory usage in `iw.memTracker`. The
		// memory usage of inner worker will be reset the end of iw.handleTask.
		// While the life cycle of this memory consumption exists throughout the
		// whole active period of inner worker.
		e.Ctx().GetSessionVars().StmtCtx.MemTracker.Consume(2 * types.EstimatedMemUsage(copiedRanges[0].LowVal, len(copiedRanges)))
	}
	if e.LastColHelper != nil {
		// nextCwf.TmpConstant needs to be reset for every individual
		// inner worker to avoid data race when the inner workers is running
		// concurrently.
		nextCwf := *e.LastColHelper
		nextCwf.TmpConstant = make([]*expression.Constant, len(e.LastColHelper.TmpConstant))
		for i := range e.LastColHelper.TmpConstant {
			nextCwf.TmpConstant[i] = &expression.Constant{RetType: nextCwf.TargetCol.RetType}
		}
		iw.nextColCompareFilters = &nextCwf
	}
	return iw
}

// Next implements the Executor interface.
func (e *IndexLookUpJoin) Next(ctx context.Context, req *chunk.Chunk) error {
	if !e.prepared {
		e.startWorkers(ctx, req.RequiredRows())
		e.prepared = true
	}
	if e.IsOuterJoin {
		atomic.StoreInt64(&e.requiredRows, int64(req.RequiredRows()))
	}
	req.Reset()
	e.JoinResult.Reset()
	if e.fallbackActive {
		e.emitFallback(req)
		return nil
	}
	defer func() { e.returnedRows += req.NumRows() }()
	adaptiveController := e.AdaptiveLimitController
	// One outer row can produce output across several Next calls. Count output
	// immediately toward LIMIT progress, but report a yield sample only after the
	// corresponding outer row is fully consumed.
	pendingConsumedRows, pendingOutputRows := 0, 0
	flushAdaptiveProgress := func() {
		if pendingConsumedRows == 0 && pendingOutputRows == 0 {
			return
		}
		adaptiveController.ObserveJoinProgress(pendingConsumedRows, pendingOutputRows)
		pendingConsumedRows, pendingOutputRows = 0, 0
	}
	if adaptiveController != nil {
		defer flushAdaptiveProgress()
	}
	for {
		if adaptiveController != nil && e.task != nil && int(e.task.cursor.ChkIdx) >= e.task.outerResult.NumChunks() {
			flushAdaptiveProgress()
		}
		e.maybeStartEagerHelper(e.returnedRows + req.NumRows())
		if e.HelperEmptyEndsJoin {
			if h := e.loadHelper(); h != nil && h.rows.Len() == 0 {
				return nil
			}
		}
		if e.FallbackExec != nil {
			if h := e.loadHelper(); h != nil {
				returned := e.returnedRows + req.NumRows()
				if e.shouldFallback(h, returned) {
					if err := e.switchToFallback(ctx, returned); err != nil {
						return err
					}
					e.emitFallback(req)
					return nil
				}
			}
		}
		task, err := e.getFinishedTask(ctx)
		if err != nil {
			return err
		}
		if task == nil {
			return nil
		}
		outputRowsBeforeProbe := 0
		if adaptiveController != nil {
			outputRowsBeforeProbe = req.NumRows()
		}
		startTime := time.Now()
		if e.innerIter == nil || e.innerIter.Current() == e.innerIter.End() {
			e.lookUpMatchedInners(task, task.cursor)
			if e.innerIter == nil {
				e.innerIter = chunk.NewIterator4Slice(task.matchedInners)
			}
			e.innerIter.Reset(task.matchedInners)
			e.innerIter.Begin()
		}

		outerRow := task.outerResult.GetRow(task.cursor)
		if e.innerIter.Current() != e.innerIter.End() {
			matched, isNull, err := e.Joiner.TryToMatchInners(outerRow, e.innerIter, req)
			if err != nil {
				return err
			}
			task.hasMatch = task.hasMatch || matched
			task.hasNull = task.hasNull || isNull
		}
		if e.innerIter.Current() == e.innerIter.End() {
			if !task.hasMatch {
				e.Joiner.OnMissMatch(task.hasNull, outerRow, req)
			}
			task.cursor.RowIdx++
			e.consumedOuterRows++
			if adaptiveController != nil {
				pendingConsumedRows++
			}
			if int(task.cursor.RowIdx) == task.outerResult.GetChunk(int(task.cursor.ChkIdx)).NumRows() {
				task.cursor.ChkIdx++
				task.cursor.RowIdx = 0
			}
			task.hasMatch = false
			task.hasNull = false
		}
		if e.stats != nil {
			atomic.AddInt64(&e.stats.probe, int64(time.Since(startTime)))
		}
		if adaptiveController != nil {
			pendingOutputRows += req.NumRows() - outputRowsBeforeProbe
		}
		if req.IsFull() {
			if adaptiveController != nil {
				flushAdaptiveProgress()
			}
			return nil
		}
	}
}

func (e *IndexLookUpJoin) getFinishedTask(ctx context.Context) (*lookUpJoinTask, error) {
	task := e.task
	if task != nil && int(task.cursor.ChkIdx) < task.outerResult.NumChunks() {
		return task, nil
	}

	// The previous task has been processed, so release the occupied memory
	if task != nil {
		task.memTracker.Detach()
	}
	select {
	case task = <-e.resultCh:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if task == nil {
		return nil, nil
	}

	select {
	case err := <-task.doneCh:
		if err != nil {
			return nil, err
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	e.task = task
	return task, nil
}

func (e *IndexLookUpJoin) lookUpMatchedInners(task *lookUpJoinTask, rowPtr chunk.RowPtr) {
	outerKey := task.encodedLookUpKeys[rowPtr.ChkIdx].GetRow(int(rowPtr.RowIdx)).GetBytes(0)
	e.innerPtrBytes = task.lookupMap.Get(outerKey, e.innerPtrBytes[:0])
	task.matchedInners = task.matchedInners[:0]

	for _, b := range e.innerPtrBytes {
		ptr := *(*chunk.RowPtr)(unsafe.Pointer(&b[0]))
		matchedInner := task.innerResult.GetRow(ptr)
		task.matchedInners = append(task.matchedInners, matchedInner)
	}
}

func (ow *outerWorker) run(ctx context.Context, wg *sync.WaitGroup) {
	defer trace.StartRegion(ctx, "IndexLookupJoinOuterWorker").End()
	defer func() {
		if r := recover(); r != nil {
			ow.lookup.Finished.Store(true)
			logutil.Logger(ctx).Warn("outerWorker panicked", zap.Any("recover", r), zap.Stack("stack"))
			task := &lookUpJoinTask{doneCh: make(chan error, 1)}
			err := util.GetRecoverError(r)
			task.doneCh <- err
			ow.pushToChan(ctx, task, ow.resultCh)
		}
		if pace := ow.lookup.pace; pace != nil {
			// No outer row is left for a helper result to answer.
			close(pace.outerDone)
		}
		close(ow.resultCh)
		close(ow.innerCh)
		wg.Done()
	}()
	defer ow.releasePendingOuterChunk()
	for {
		failpoint.Inject("TestIssue30211", nil)
		failpoint.Inject("ConsumeRandomPanic", nil)
		task, err := ow.buildTask(ctx)
		if err != nil {
			task.doneCh <- err
			ow.pushToChan(ctx, task, ow.resultCh)
			return
		}
		if task == nil {
			return
		}
		if counter := ow.lookup.outerRowsRead; counter != nil {
			counter.Add(int64(task.outerResult.Len()))
		}
		ow.lookup.pace.wake()
		ow.lookup.maybeStartHelper(ctx, wg, task.outerResult.Len())

		if finished := ow.pushToChan(ctx, task, ow.innerCh); finished {
			return
		}

		if finished := ow.pushToChan(ctx, task, ow.resultCh); finished {
			return
		}
	}
}

func (*outerWorker) pushToChan(ctx context.Context, task *lookUpJoinTask, dst chan<- *lookUpJoinTask) bool {
	select {
	case <-ctx.Done():
		return true
	case dst <- task:
	}
	return false
}

// newList creates a new List to buffer current executor's result.
func newList(e exec.Executor) *chunk.List {
	return chunk.NewList(e.RetFieldTypes(), e.InitCap(), e.MaxChunkSize())
}

// buildTask builds a lookUpJoinTask and read Outer rows.
// When err is not nil, task must not be nil to send the error to the main thread via task.
func (ow *outerWorker) buildTask(ctx context.Context) (*lookUpJoinTask, error) {
	if ow.lookup.OuterKeyBoundEmptyEndsJoin {
		for _, b := range ow.lookup.OuterKeyBounds {
			if err := b.evaluate(ctx); err != nil {
				return &lookUpJoinTask{doneCh: make(chan error, 1)}, err
			}
			if b.empty {
				return nil, nil
			}
		}
	}
	requiredRows := 0
	reservedRows := 0
	if ow.lookup.AdaptiveLimitController != nil {
		var (
			ok  bool
			err error
		)
		reservedRows, ok, err = ow.lookup.AdaptiveLimitController.ReserveOuter(ctx, ow.maxBatchSize)
		if err != nil {
			return &lookUpJoinTask{doneCh: make(chan error, 1)}, err
		}
		if !ok {
			return nil, nil
		}
		requiredRows = reservedRows
	} else {
		ow.increaseBatchSize()
		requiredRows = ow.batchSize
	}
	if ow.lookup.IsOuterJoin {
		// If it is outerJoin, push the requiredRows down.
		// Note: buildTask is triggered when `Open` is called, but
		// ow.lookup.requiredRows is set when `Next` is called. Thus we check
		// whether it's 0 here.
		if parentRequired := int(atomic.LoadInt64(&ow.lookup.requiredRows)); parentRequired != 0 {
			if ow.lookup.AdaptiveLimitController != nil {
				requiredRows = min(requiredRows, parentRequired)
			} else {
				requiredRows = parentRequired
			}
		}
	}

	task := &lookUpJoinTask{
		doneCh:      make(chan error, 1),
		outerResult: newList(ow.executor),
		lookupMap:   mvmap.NewMVMap(),
	}
	if ow.lookup.AdaptiveLimitController != nil {
		// Commit converts the reservation to the actual fetched row count on every
		// exit path, releasing unused capacity after EOF or an error.
		defer func() {
			ow.lookup.AdaptiveLimitController.CommitOuter(reservedRows, task.outerResult.Len())
		}()
	}
	task.memTracker = memory.NewTracker(-1, -1)
	task.outerResult.GetMemTracker().AttachTo(task.memTracker)
	task.memTracker.AttachTo(ow.parentMemTracker)
	failpoint.Inject("ConsumeRandomPanic", nil)
	nextChunkCap, maxChunkSize := ow.executor.InitCap(), ow.executor.MaxChunkSize()
	controller := ow.lookup.AdaptiveLimitController
	strictOuterWindow := controller != nil
	if nextChunkCap <= 0 {
		nextChunkCap = chunk.InitialCapacity
	}
	for remainingRows := requiredRows - task.outerResult.Len(); remainingRows > 0; remainingRows = requiredRows - task.outerResult.Len() {
		fetchRequiredRows := min(remainingRows, maxChunkSize)
		if ow.pendingOuterChunk != nil {
			if err := ctx.Err(); err != nil {
				return task, err
			}
			ow.appendPendingOuterRows(task.outerResult, fetchRequiredRows)
			continue
		}
		chkCap := min(nextChunkCap, fetchRequiredRows)
		chk := ow.executor.NewChunkWithCapacity(ow.OuterCtx.RowTypes, chkCap, maxChunkSize)
		chk = chk.SetRequiredRows(fetchRequiredRows, maxChunkSize)
		err := exec.Next(ctx, ow.executor, chk)
		if err != nil {
			return task, err
		}
		rows := chk.NumRows()
		if rows == 0 {
			break
		}
		if strictOuterWindow && rows > fetchRequiredRows {
			ow.pendingOuterChunk = chk
			ow.parentMemTracker.Consume(chk.MemoryUsage())
			ow.appendPendingOuterRows(task.outerResult, fetchRequiredRows)
		} else {
			task.outerResult.Add(chk)
		}
		if rows >= chkCap && nextChunkCap < maxChunkSize {
			nextChunkCap = min(max(nextChunkCap*2, rows), maxChunkSize)
		}
	}
	if task.outerResult.Len() == 0 {
		return nil, nil
	}
	numChks := task.outerResult.NumChunks()
	if ow.Filter != nil {
		task.outerMatch = make([][]bool, task.outerResult.NumChunks())
		var err error
		exprCtx := ow.ctx.GetExprCtx()
		for i := range numChks {
			chk := task.outerResult.GetChunk(i)
			outerMatch := make([]bool, 0, chk.NumRows())
			task.memTracker.Consume(int64(cap(outerMatch)))
			task.outerMatch[i], err = expression.VectorizedFilter(exprCtx.GetEvalCtx(), ow.ctx.GetSessionVars().EnableVectorizedExpression, ow.Filter, chunk.NewIterator4Chunk(chk), outerMatch)
			if err != nil {
				return task, err
			}
		}
	}
	if err := ow.applyOuterKeyBounds(ctx, task); err != nil {
		return task, err
	}
	task.encodedLookUpKeys = make([]*chunk.Chunk, task.outerResult.NumChunks())
	for i := range task.encodedLookUpKeys {
		task.encodedLookUpKeys[i] = ow.executor.NewChunkWithCapacity(
			[]*types.FieldType{types.NewFieldType(mysql.TypeBlob)},
			task.outerResult.GetChunk(i).NumRows(),
			task.outerResult.GetChunk(i).NumRows(),
		)
	}
	return task, nil
}

func (ow *outerWorker) appendPendingOuterRows(result *chunk.List, maxRows int) {
	pending := ow.pendingOuterChunk
	end := min(ow.pendingOuterRow+maxRows, pending.NumRows())
	part := ow.executor.NewChunkWithCapacity(ow.OuterCtx.RowTypes, end-ow.pendingOuterRow, ow.executor.MaxChunkSize())
	for row := ow.pendingOuterRow; row < end; row++ {
		part.AppendRow(pending.GetRow(row))
	}
	result.Add(part)
	ow.pendingOuterRow = end
	if end == pending.NumRows() {
		ow.releasePendingOuterChunk()
	}
}

func (ow *outerWorker) releasePendingOuterChunk() {
	if ow.pendingOuterChunk != nil {
		ow.parentMemTracker.Consume(-ow.pendingOuterChunk.MemoryUsage())
		ow.pendingOuterChunk = nil
		ow.pendingOuterRow = 0
	}
}

func (ow *outerWorker) increaseBatchSize() {
	if ow.batchSize < ow.maxBatchSize {
		ow.batchSize *= 2
	}
	if ow.batchSize > ow.maxBatchSize {
		ow.batchSize = ow.maxBatchSize
	}
}

func (iw *innerWorker) run(ctx context.Context, wg *sync.WaitGroup) {
	defer trace.StartRegion(ctx, "IndexLookupJoinInnerWorker").End()
	var task *lookUpJoinTask
	defer func() {
		if r := recover(); r != nil {
			iw.lookup.Finished.Store(true)
			logutil.Logger(ctx).Warn("innerWorker panicked", zap.Any("recover", r), zap.Stack("stack"))
			err := util.GetRecoverError(r)
			// "task != nil" is guaranteed when panic happened.
			task.doneCh <- err
		}
		wg.Done()
	}()

	for ok := true; ok; {
		select {
		case task, ok = <-iw.taskCh:
			if !ok {
				return
			}
		case <-ctx.Done():
			return
		}
		err := iw.handleTask(ctx, task)
		task.doneCh <- err
	}
}

// IndexJoinLookUpContent is the content used in index lookup join
type IndexJoinLookUpContent struct {
	Keys      []types.Datum
	Row       chunk.Row
	keyCols   []int
	KeyColIDs []int64 // the original ID in its table, used by dynamic partition pruning
}

func (iw *innerWorker) handleTask(ctx context.Context, task *lookUpJoinTask) error {
	if iw.stats != nil {
		start := time.Now()
		defer func() {
			atomic.AddInt64(&iw.stats.totalTime, int64(time.Since(start)))
		}()
	}
	defer func() {
		iw.memTracker.Consume(-iw.memTracker.BytesConsumed())
	}()
	lookUpContents, err := iw.constructLookupContent(task)
	if err != nil {
		return err
	}
	if h := iw.lookup.loadHelper(); h != nil {
		iw.fillInnerFromHelper(task, h)
	} else if err = iw.fetchInnerResults(ctx, task, lookUpContents); err != nil {
		return err
	}
	err = iw.buildLookUpMap(task)
	if err != nil {
		return err
	}
	return nil
}

func (iw *innerWorker) constructLookupContent(task *lookUpJoinTask) ([]*IndexJoinLookUpContent, error) {
	if iw.stats != nil {
		start := time.Now()
		defer func() {
			atomic.AddInt64(&iw.stats.task, 1)
			atomic.AddInt64(&iw.stats.construct, int64(time.Since(start)))
		}()
	}
	lookUpContents := make([]*IndexJoinLookUpContent, 0, task.outerResult.Len())
	keyBuf := make([]byte, 0, 64)
	for chkIdx := range task.outerResult.NumChunks() {
		chk := task.outerResult.GetChunk(chkIdx)
		numRows := chk.NumRows()
		for rowIdx := range numRows {
			dLookUpKey, dHashKey, err := iw.constructDatumLookupKey(task, chkIdx, rowIdx)
			if err != nil {
				if terror.ErrorEqual(err, types.ErrWrongValue) {
					// We ignore rows with invalid datetime.
					task.encodedLookUpKeys[chkIdx].AppendNull(0)
					continue
				}
				return nil, err
			}
			failpoint.Inject("ConsumeRandomPanic", nil)
			if rowIdx == 0 {
				iw.memTracker.Consume(types.EstimatedMemUsage(dLookUpKey, numRows))
			}
			if dHashKey == nil {
				// Append null to make lookUpKeys the same length as Outer Result.
				task.encodedLookUpKeys[chkIdx].AppendNull(0)
				continue
			}
			keyBuf = keyBuf[:0]
			keyBuf, err = codec.EncodeKey(iw.ctx.GetSessionVars().StmtCtx.TimeZone(), keyBuf, dHashKey...)
			err = iw.ctx.GetSessionVars().StmtCtx.HandleError(err)
			if err != nil {
				if terror.ErrorEqual(err, types.ErrWrongValue) {
					// we ignore rows with invalid datetime
					task.encodedLookUpKeys[chkIdx].AppendNull(0)
					continue
				}
				return nil, err
			}
			// Store the encoded lookup key in chunk, so we can use it to lookup the matched inners directly.
			task.encodedLookUpKeys[chkIdx].AppendBytes(0, keyBuf)
			if iw.HasPrefixCol {
				for i, outerOffset := range iw.keyOff2IdxOff {
					// If it's a prefix column. Try to fix it.
					joinKeyColPrefixLen := iw.ColLens[outerOffset]
					if joinKeyColPrefixLen != types.UnspecifiedLength {
						ranger.CutDatumByPrefixLen(&dLookUpKey[i], joinKeyColPrefixLen, iw.RowTypes[iw.KeyCols[i]])
					}
				}
				// dLookUpKey is sorted and deduplicated at sortAndDedupLookUpContents.
				// So we don't need to do it here.
			}
			lookUpContents = append(lookUpContents, &IndexJoinLookUpContent{
				Keys:      dLookUpKey,
				Row:       chk.GetRow(rowIdx),
				keyCols:   iw.KeyCols,
				KeyColIDs: iw.KeyColIDs,
			})
		}
	}

	for i := range task.encodedLookUpKeys {
		task.memTracker.Consume(task.encodedLookUpKeys[i].MemoryUsage())
	}
	lookUpContents = iw.sortAndDedupLookUpContents(lookUpContents)
	return lookUpContents, nil
}

func (iw *innerWorker) constructDatumLookupKey(task *lookUpJoinTask, chkIdx, rowIdx int) (dLookupKey, dHashKey []types.Datum, err error) {
	if task.outerMatch != nil && !task.outerMatch[chkIdx][rowIdx] {
		return nil, nil, nil
	}
	outerRow := task.outerResult.GetChunk(chkIdx).GetRow(rowIdx)
	sc := iw.ctx.GetSessionVars().StmtCtx
	keyLen := len(iw.KeyCols)
	dLookupKey = make([]types.Datum, 0, keyLen)
	dHashKey = make([]types.Datum, 0, len(iw.HashCols))
	for i, hashCol := range iw.outerCtx.HashCols {
		outerValue := outerRow.GetDatum(hashCol, iw.outerCtx.RowTypes[hashCol])
		isNullEQ := iw.HashIsNullEQ[i]
		// For normal equal conditions, outer NULL can't match and we can skip lookup.
		// For null-safe equal (<=>), we still need to lookup NULLs.
		if outerValue.IsNull() {
			if !isNullEQ {
				return nil, nil, nil
			}
			if i < keyLen {
				dLookupKey = append(dLookupKey, outerValue)
			}
			dHashKey = append(dHashKey, outerValue)
			continue
		}
		innerColType := iw.RowTypes[iw.HashCols[i]]
		innerValue, err := outerValue.ConvertTo(sc.TypeCtx(), innerColType)
		if err != nil && !(terror.ErrorEqual(err, types.ErrTruncated) && (innerColType.GetType() == mysql.TypeSet || innerColType.GetType() == mysql.TypeEnum)) {
			// If the converted outerValue overflows or invalid to innerValue, we don't need to lookup it.
			if terror.ErrorEqual(err, types.ErrOverflow) || terror.ErrorEqual(err, types.ErrWarnDataOutOfRange) {
				return nil, nil, nil
			}
			return nil, nil, err
		}
		cmp, err := outerValue.Compare(sc.TypeCtx(), &innerValue, iw.HashCollators[i])
		if err != nil {
			return nil, nil, err
		}
		if cmp != 0 {
			// If the converted outerValue is not equal to the origin outerValue, we don't need to lookup it.
			return nil, nil, nil
		}
		if i < keyLen {
			dLookupKey = append(dLookupKey, innerValue)
		}
		dHashKey = append(dHashKey, innerValue)
	}
	return dLookupKey, dHashKey, nil
}

func (iw *innerWorker) sortAndDedupLookUpContents(lookUpContents []*IndexJoinLookUpContent) []*IndexJoinLookUpContent {
	if len(lookUpContents) < 2 {
		return lookUpContents
	}
	sc := iw.ctx.GetSessionVars().StmtCtx
	slices.SortFunc(lookUpContents, func(i, j *IndexJoinLookUpContent) int {
		cmp := compareRow(sc, i.Keys, j.Keys, iw.KeyCollators)
		if cmp != 0 || iw.nextColCompareFilters == nil {
			return cmp
		}
		return iw.nextColCompareFilters.CompareRow(i.Row, j.Row)
	})
	deDupedLookupKeys := lookUpContents[:1]
	for i := 1; i < len(lookUpContents); i++ {
		cmp := compareRow(sc, lookUpContents[i].Keys, lookUpContents[i-1].Keys, iw.KeyCollators)
		if cmp != 0 || (iw.nextColCompareFilters != nil && iw.nextColCompareFilters.CompareRow(lookUpContents[i].Row, lookUpContents[i-1].Row) != 0) {
			deDupedLookupKeys = append(deDupedLookupKeys, lookUpContents[i])
		}
	}
	return deDupedLookupKeys
}

func compareRow(sc *stmtctx.StatementContext, left, right []types.Datum, ctors []collate.Collator) int {
	for idx := range left {
		cmp, err := left[idx].Compare(sc.TypeCtx(), &right[idx], ctors[idx])
		// We only compare rows with the same type, no error to return.
		terror.Log(err)
		if cmp > 0 {
			return 1
		} else if cmp < 0 {
			return -1
		}
	}
	return 0
}

func (iw *innerWorker) fetchInnerResults(ctx context.Context, task *lookUpJoinTask, lookUpContent []*IndexJoinLookUpContent) error {
	if iw.stats != nil {
		start := time.Now()
		defer func() {
			atomic.AddInt64(&iw.stats.fetch, int64(time.Since(start)))
		}()
	}

	// Close the inner executor on errors and panics, including OOM during result collection.
	needClose := true
	defer func() {
		if needClose && task.innerExec != nil {
			terror.Log(exec.Close(task.innerExec))
			task.innerExec = nil
		}
	}()

	// Fetch for the task first time, need to build the innerExec.
	if task.innerExec == nil {
		innerExec, err := iw.ReaderBuilder.BuildExecutorForIndexJoin(ctx, lookUpContent,
			iw.indexRanges, iw.keyOff2IdxOff, iw.nextColCompareFilters,
			true, iw.memTracker, iw.lookup.Finished)
		if err != nil {
			return err
		}
		task.innerExec = innerExec
		task.innerResult = chunk.NewList(exec.RetTypes(task.innerExec), iw.ctx.GetSessionVars().InitChunkSize, iw.ctx.GetSessionVars().MaxChunkSize)
		task.innerResult.GetMemTracker().SetLabel(memory.LabelForBuildSideResult)
		task.innerResult.GetMemTracker().AttachTo(task.memTracker)
	} else if task.innerResult != nil {
		task.innerResult.Reset()
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		executorChk := task.innerResult.AllocChunk()
		err := exec.Next(ctx, task.innerExec, executorChk)
		failpoint.Inject("ConsumeRandomPanic", nil)
		if err != nil {
			return err
		}
		if executorChk.NumRows() == 0 {
			break
		}
		task.innerResult.Add(executorChk)
		// If maxFetchSize is set, we need to break the loop when the fetched rows reach the max.
		if iw.maxFetchSize > 0 && task.innerResult.Len() >= iw.maxFetchSize {
			needClose = false
			break
		}
	}
	return nil
}

func (iw *innerWorker) buildLookUpMap(task *lookUpJoinTask) error {
	if iw.stats != nil {
		start := time.Now()
		defer func() {
			atomic.AddInt64(&iw.stats.build, int64(time.Since(start)))
		}()
	}
	keyBuf := make([]byte, 0, 64)
	valBuf := make([]byte, 8)
	for i := range task.innerResult.NumChunks() {
		chk := task.innerResult.GetChunk(i)
		for j := range chk.NumRows() {
			innerRow := chk.GetRow(j)
			if iw.hasNullInJoinKey(innerRow) {
				continue
			}

			keyBuf = keyBuf[:0]
			for _, keyCol := range iw.HashCols {
				d := innerRow.GetDatum(keyCol, iw.RowTypes[keyCol])
				var err error
				keyBuf, err = codec.EncodeKey(iw.ctx.GetSessionVars().StmtCtx.TimeZone(), keyBuf, d)
				err = iw.ctx.GetSessionVars().StmtCtx.HandleError(err)
				if err != nil {
					return err
				}
			}
			rowPtr := chunk.RowPtr{ChkIdx: uint32(i), RowIdx: uint32(j)}
			*(*chunk.RowPtr)(unsafe.Pointer(&valBuf[0])) = rowPtr
			task.lookupMap.Put(keyBuf, valBuf)
		}
	}
	return nil
}

func (iw *innerWorker) hasNullInJoinKey(row chunk.Row) bool {
	for i, keyCol := range iw.HashCols {
		if row.IsNull(keyCol) && !iw.HashIsNullEQ[i] {
			return true
		}
	}
	return false
}

// Close implements the Executor interface.
func (e *IndexLookUpJoin) Close() error {
	defer func() {
		e.Joiner.registerJoinedRows(e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl, e.ID())
	}()
	if e.stats != nil {
		defer func() {
			if e.AdaptiveLimitController != nil {
				snapshot := e.AdaptiveLimitController.Snapshot()
				e.stats.adaptiveLimitSnapshot = &snapshot
			}
			e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl.RegisterStats(e.ID(), e.stats)
		}()
	}
	if e.cancelFunc != nil {
		e.cancelFunc()
	}
	e.WorkerWg.Wait()
	e.helper = nil
	e.lazy = nil
	e.pace = nil
	e.fallbackActive, e.fallbackList, e.fallbackRows = false, nil, nil
	e.fallbackCursor, e.returnedRows, e.consumedOuterRows = 0, 0, 0
	e.memTracker = nil
	e.task = nil
	e.Finished.Store(false)
	e.prepared = false
	return e.BaseExecutor.Close()
}

type indexLookUpJoinRuntimeStats struct {
	concurrency int
	probe       int64
	innerWorker innerWorkerRuntimeStats
	// adaptiveLimitSnapshot is the close-time diagnostic snapshot rendered by
	// EXPLAIN ANALYZE. Runtime-stat merges retain one copy instead of adding it.
	adaptiveLimitSnapshot *exec.AdaptiveLimitSnapshot
	// PROTOTYPE helper scan: time to build the helper result, its rows, and the number of
	// inner tasks answered from it.
	helperBuild, helperRows, helperTasks int64
	// helperStartRows is the number of outer rows read when a lazy helper was started.
	helperStartRows int64
	// helperWait is how long the helper waited for the outer scan because it was ahead of
	// its budget; helperOuterEnded is set when it was given up because the outer scan ended.
	helperWait, helperOuterEnded int64
	// PROTOTYPE fallback: time to run and sort the fallback join, its rows, and how many of
	// them had already been returned by the ordered scan.
	fallbackTime, fallbackRows, fallbackSkipped int64
}

type innerWorkerRuntimeStats struct {
	totalTime int64
	task      int64
	construct int64
	fetch     int64
	build     int64
	join      int64
}

func (e *indexLookUpJoinRuntimeStats) String() string {
	buf := bytes.NewBuffer(make([]byte, 0, 16))
	if e.innerWorker.totalTime > 0 {
		buf.WriteString("inner:{total:")
		buf.WriteString(execdetails.FormatDuration(time.Duration(e.innerWorker.totalTime)))
		buf.WriteString(", concurrency:")
		if e.concurrency > 0 {
			buf.WriteString(strconv.Itoa(e.concurrency))
		} else {
			buf.WriteString("OFF")
		}
		buf.WriteString(", task:")
		buf.WriteString(strconv.FormatInt(e.innerWorker.task, 10))
		buf.WriteString(", construct:")
		buf.WriteString(execdetails.FormatDuration(time.Duration(e.innerWorker.construct)))
		buf.WriteString(", fetch:")
		buf.WriteString(execdetails.FormatDuration(time.Duration(e.innerWorker.fetch)))
		buf.WriteString(", build:")
		buf.WriteString(execdetails.FormatDuration(time.Duration(e.innerWorker.build)))
		if e.innerWorker.join > 0 {
			buf.WriteString(", join:")
			buf.WriteString(execdetails.FormatDuration(time.Duration(e.innerWorker.join)))
		}
		buf.WriteString("}")
	}
	if e.probe > 0 {
		if buf.Len() > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString("probe:")
		buf.WriteString(execdetails.FormatDuration(time.Duration(e.probe)))
	}
	if e.helperBuild > 0 || e.helperTasks > 0 || e.helperStartRows > 0 || e.helperOuterEnded > 0 {
		if buf.Len() > 0 {
			buf.WriteString(", ")
		}
		fmt.Fprintf(buf, "helper:{build:%s, rows:%d, tasks:%d", execdetails.FormatDuration(time.Duration(e.helperBuild)), e.helperRows, e.helperTasks)
		if e.helperWait > 0 {
			fmt.Fprintf(buf, ", wait:%s", execdetails.FormatDuration(time.Duration(e.helperWait)))
		}
		if e.helperOuterEnded > 0 {
			buf.WriteString(", given up:outer scan ended")
		}
		if e.helperStartRows > 0 {
			fmt.Fprintf(buf, ", started_at_outer_rows:%d", e.helperStartRows)
		}
		if e.fallbackTime > 0 {
			fmt.Fprintf(buf, ", fallback:{time:%s, rows:%d, skipped:%d}", execdetails.FormatDuration(time.Duration(e.fallbackTime)), e.fallbackRows, e.fallbackSkipped)
		}
		buf.WriteString("}")
	}
	if e.adaptiveLimitSnapshot != nil {
		snapshot := e.adaptiveLimitSnapshot
		if buf.Len() > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString("adaptive:{outer:")
		buf.WriteString(strconv.FormatUint(snapshot.OuterFetched, 10))
		buf.WriteString("/")
		buf.WriteString(strconv.FormatUint(snapshot.OuterConsumed, 10))
		if snapshot.HasLookupStage {
			buf.WriteString(", lookup:")
			buf.WriteString(strconv.FormatUint(snapshot.LookupHandles, 10))
			buf.WriteString("/")
			buf.WriteString(strconv.FormatUint(snapshot.LookupRows, 10))
		}
		buf.WriteString(", outstanding:")
		buf.WriteString(strconv.FormatUint(snapshot.OuterOutstandingAtStop, 10))
		if snapshot.HasLookupStage {
			buf.WriteString("/")
			buf.WriteString(strconv.FormatUint(snapshot.LookupOutstandingAtStop, 10))
			buf.WriteString(", blocked:outer=")
			buf.WriteString(execdetails.FormatDuration(snapshot.OuterAdmissionBlocked))
			buf.WriteString(",lookup=")
			buf.WriteString(execdetails.FormatDuration(snapshot.LookupAdmissionBlocked))
		} else {
			buf.WriteString(", blocked:")
			buf.WriteString(execdetails.FormatDuration(snapshot.OuterAdmissionBlocked))
		}
		buf.WriteString("}")
	}
	return buf.String()
}

func (e *indexLookUpJoinRuntimeStats) Clone() execdetails.RuntimeStats {
	var adaptiveLimitSnapshot *exec.AdaptiveLimitSnapshot
	if e.adaptiveLimitSnapshot != nil {
		snapshot := *e.adaptiveLimitSnapshot
		adaptiveLimitSnapshot = &snapshot
	}
	return &indexLookUpJoinRuntimeStats{
		concurrency:           e.concurrency,
		probe:                 e.probe,
		innerWorker:           e.innerWorker,
		adaptiveLimitSnapshot: adaptiveLimitSnapshot,
		helperBuild:           e.helperBuild,
		helperRows:            e.helperRows,
		helperTasks:           e.helperTasks,
		helperStartRows:       e.helperStartRows,
		helperWait:            e.helperWait,
		helperOuterEnded:      e.helperOuterEnded,
		fallbackTime:          e.fallbackTime,
		fallbackRows:          e.fallbackRows,
		fallbackSkipped:       e.fallbackSkipped,
	}
}

func (e *indexLookUpJoinRuntimeStats) Merge(rs execdetails.RuntimeStats) {
	tmp, ok := rs.(*indexLookUpJoinRuntimeStats)
	if !ok {
		return
	}
	e.probe += tmp.probe
	e.innerWorker.totalTime += tmp.innerWorker.totalTime
	e.innerWorker.task += tmp.innerWorker.task
	e.innerWorker.construct += tmp.innerWorker.construct
	e.innerWorker.fetch += tmp.innerWorker.fetch
	e.innerWorker.build += tmp.innerWorker.build
	e.innerWorker.join += tmp.innerWorker.join
	e.helperBuild += tmp.helperBuild
	e.helperRows += tmp.helperRows
	e.helperTasks += tmp.helperTasks
	e.helperStartRows += tmp.helperStartRows
	e.helperWait += tmp.helperWait
	e.helperOuterEnded += tmp.helperOuterEnded
	e.fallbackTime += tmp.fallbackTime
	e.fallbackRows += tmp.fallbackRows
	e.fallbackSkipped += tmp.fallbackSkipped
	// The snapshot describes one executor lifecycle, so retain the first copy
	// instead of accumulating the same statement-local counters during merges.
	if e.adaptiveLimitSnapshot == nil && tmp.adaptiveLimitSnapshot != nil {
		snapshot := *tmp.adaptiveLimitSnapshot
		e.adaptiveLimitSnapshot = &snapshot
	}
}

// Tp implements the RuntimeStats interface.
func (*indexLookUpJoinRuntimeStats) Tp() int {
	return execdetails.TpIndexLookUpJoinRuntimeStats
}

// Copyright 2023 PingCAP, Inc.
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

package sortexec

import (
	"container/heap"
	"context"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/channel"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/disk"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/ranger"
)

type truncateKey struct {
	val    string
	isNull bool
}

type rankInfo struct {
	TruncateKeyExprs            []expression.Expression
	truncateFieldTypes          []*types.FieldType
	truncateFieldCollators      []collate.Collator
	truncateKeyColIdxs          []int
	TruncateKeyPrefixCharCounts []int
	prevTruncateKeys            []truncateKey
	truncateKeyCount            int
}

// TopNExec implements a Top-N algorithm and it is built from a SELECT statement with ORDER BY and LIMIT.
// Instead of sorting all the rows fetched from the table, it keeps the Top-N elements only in a heap to reduce memory usage.
type TopNExec struct {
	SortExec
	Limit *physicalop.PhysicalLimit

	// It's useful when spill is triggered and the fetcher could know when workers finish their works.
	fetcherAndWorkerSyncer *sync.WaitGroup
	resultChannel          chan rowWithError
	chunkChannel           chan *chunk.Chunk

	finishCh chan struct{}

	chkHeap *topNChunkHeap

	spillHelper *topNSpillHelper
	spillAction *topNSpillAction

	// Normally, heap will be stored in memory after it has been built.
	// However, other executors may trigger topn spill after the heap is built
	// and inMemoryThenSpillFlag will be set to true at this time.
	inMemoryThenSpillFlag bool

	// Topn executor has two stage:
	//  1. Building heap, in this stage all received rows will be inserted into heap.
	//  2. Updating heap, in this stage only rows that is smaller than the heap top could be inserted and we will drop the heap top.
	//
	// This variable is only used for test.
	isSpillTriggeredInStage1ForTest bool
	isSpillTriggeredInStage2ForTest bool

	Concurrency int

	// ColumnIdxsUsedByChild keep column indexes of child executor used for inline projection
	ColumnIdxsUsedByChild []int

	typeCtx types.Context

	RankInfo rankInfo

	// AdaptiveLimitController bounds the read-ahead of the child when the TopN stops early over an
	// input that is sorted on a prefix of the sort items. It is nil otherwise.
	AdaptiveLimitController *exec.AdaptiveLimitController
}

// Open implements the Executor Open interface.
func (e *TopNExec) Open(ctx context.Context) error {
	if e.AdaptiveLimitController != nil {
		e.AdaptiveLimitController.Reset()
	}
	if err := e.OpenSelf(); err != nil {
		return err
	}
	return exec.Open(ctx, e.Children(0))
}

// OpenSelf opens TopNExec itself without opening its children.
func (e *TopNExec) OpenSelf() error {
	e.memTracker = memory.NewTracker(e.ID(), -1)
	e.memTracker.AttachTo(e.Ctx().GetSessionVars().StmtCtx.MemTracker)

	e.fetched = &atomic.Bool{}
	e.fetched.Store(false)
	e.chkHeap = &topNChunkHeap{memTracker: e.memTracker}
	e.chkHeap.idx = 0

	e.finishCh = make(chan struct{}, 1)
	e.resultChannel = make(chan rowWithError, e.MaxChunkSize())
	e.chunkChannel = make(chan *chunk.Chunk, e.Concurrency)
	e.inMemoryThenSpillFlag = false
	e.isSpillTriggeredInStage1ForTest = false
	e.isSpillTriggeredInStage2ForTest = false

	if len(e.RankInfo.TruncateKeyPrefixCharCounts) > 0 {
		e.typeCtx = e.Ctx().GetSessionVars().StmtCtx.TypeCtx()
	}

	if vardef.EnableTmpStorageOnOOM.Load() {
		e.diskTracker = disk.NewTracker(e.ID(), -1)
		diskTracker := e.Ctx().GetSessionVars().StmtCtx.DiskTracker
		if diskTracker != nil {
			e.diskTracker.AttachTo(diskTracker)
		}
		e.fetcherAndWorkerSyncer = &sync.WaitGroup{}

		workers := make([]*topNWorker, e.Concurrency)
		for i := range workers {
			chkHeap := &topNChunkHeap{}
			// Offset of heap in worker should be 0, as we need to spill all data
			chkHeap.init(e, e.memTracker, e.Limit.Offset+e.Limit.Count, 0, e.greaterRow, e.RetFieldTypes())
			workers[i] = newTopNWorker(i, e.chunkChannel, e.fetcherAndWorkerSyncer, e.resultChannel, e.finishCh, e, chkHeap, e.memTracker)
		}

		e.spillHelper = newTopNSpillerHelper(
			e,
			e.finishCh,
			e.resultChannel,
			e.memTracker,
			e.diskTracker,
			exec.RetTypes(e.Children(0)),
			workers,
			e.Concurrency,
			&e.Ctx().GetSessionVars().SQLKiller,
		)
		e.spillAction = &topNSpillAction{spillHelper: e.spillHelper}
		e.Ctx().GetSessionVars().MemTracker.FallbackOldAndSetNewAction(e.spillAction)
	} else {
		e.spillHelper = newTopNSpillerHelper(e, nil, nil, nil, nil, nil, nil, 0, nil)
	}
	return nil
}

// Close implements the Executor Close interface.
func (e *TopNExec) Close() error {
	if e.AdaptiveLimitController != nil {
		e.AdaptiveLimitController.Stop()
	}
	// `e.finishCh == nil` means that `Open` is not called.
	if e.finishCh == nil {
		return exec.Close(e.Children(0))
	}

	close(e.finishCh)
	if e.fetched.CompareAndSwap(false, true) {
		close(e.resultChannel)
		return exec.Close(e.Children(0))
	}

	// Wait for the finish of all tasks
	channel.Clear(e.resultChannel)

	e.chkHeap = nil
	e.spillAction = nil

	if e.spillHelper != nil {
		e.spillHelper.close()
		e.spillHelper = nil
	}

	if e.memTracker != nil {
		e.memTracker.ReplaceBytesUsed(0)
	}

	return exec.Close(e.Children(0))
}

func (e *TopNExec) greaterRow(rowI, rowJ chunk.Row) bool {
	for i, colIdx := range e.keyColumns {
		cmpFunc := e.keyCmpFuncs[i]
		cmp := cmpFunc(rowI, colIdx, rowJ, colIdx)
		if e.ByItems[i].Desc {
			cmp = -cmp
		}
		if cmp > 0 {
			return true
		} else if cmp < 0 {
			return false
		}
	}
	return false
}

// Next implements the Executor Next interface.
//
// The following picture shows the procedure of topn when spill is triggered.
/*
Spill Stage:
                        ┌─────────┐
                        │  Child  │
                        └────▲────┘
                             │
                           Fetch
                             │
                     ┌───────┴───────┐
                     │ Chunk Fetcher │
                     └───────┬───────┘
                             │
                             │
                             ▼
                        Check Spill──────►Spill Triggered─────────►Spill
                             │                                       │
                             ▼                                       │
                     Spill Not Triggered                             │
                             │                                       │
                             ▼                                       │
                         Push Chunk◄─────────────────────────────────┘
                             │
                             ▼
        ┌────────────────►Channel◄───────────────────┐
        │                    ▲                       │
        │                    │                       │
      Fetch                Fetch                   Fetch
        │                    │                       │
   ┌────┴───┐            ┌───┴────┐              ┌───┴────┐
   │ Worker │            │ Worker │   ......     │ Worker │
   └────┬───┘            └───┬────┘              └───┬────┘
        │                    │                       │
        │                    │                       │
        │                    ▼                       │
        └───────────► Multi-way Merge◄───────────────┘
                             │
                             │
                             ▼
                          Output

Restore Stage:
   ┌────────┐            ┌────────┐              ┌────────┐
   │  Heap  │            │  Heap  │   ......     │  Heap  │
   └────┬───┘            └───┬────┘              └───┬────┘
        │                    │                       │
        │                    │                       │
        │                    ▼                       │
        └───────────► Multi-way Merge◄───────────────┘
                             │
                             │
                             ▼
                          Output

*/
func (e *TopNExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if e.fetched.CompareAndSwap(false, true) {
		err := e.fetchChunks(ctx)
		if err != nil {
			return err
		}
	}

	if !req.IsFull() {
		numToAppend := req.RequiredRows() - req.NumRows()
		for range numToAppend {
			row, ok := <-e.resultChannel
			if !ok || row.err != nil {
				return row.err
			}
			// Be careful, if inline projection occurs.
			// TopN's schema may be not match child executor's output columns.
			// We should extract only the required columns from child's executor.
			// Do not do it on `loadChunksUntilTotalLimit` or `processChildChk`,
			// cauz it may destroy the correctness of executor's `keyColumns`.
			req.AppendRowsByColIdxs([]chunk.Row{row.row}, e.ColumnIdxsUsedByChild)
		}
	}
	return nil
}

func (e *TopNExec) fetchChunks(ctx context.Context) error {
	defer func() {
		if r := recover(); r != nil {
			processPanicAndLog(e.resultChannel, r)
			close(e.resultChannel)
		}
	}()

	if e.Limit.Count == 0 {
		close(e.resultChannel)
		return nil
	}

	if len(e.RankInfo.TruncateKeyExprs) > 0 {
		err := e.loadChunksUntilTotalLimitForRankTopN(ctx)
		if e.AdaptiveLimitController != nil {
			// No more rows are needed from the child.
			e.AdaptiveLimitController.Stop()
		}
		if err != nil {
			close(e.resultChannel)
			return err
		}

		go e.executeRankTopN()
	} else {
		err := e.loadChunksUntilTotalLimit(ctx)
		if err != nil {
			close(e.resultChannel)
			return err
		}
		go e.executeTopN(ctx)
	}

	return nil
}

func (e *TopNExec) initBeforeLoadingChunks() error {
	err := e.initCompareFuncs(e.Ctx().GetExprCtx().GetEvalCtx())
	if err != nil {
		return err
	}

	err = e.buildKeyColumns()
	if err != nil {
		return err
	}

	if len(e.RankInfo.TruncateKeyExprs) > 0 {
		e.RankInfo.truncateKeyCount = len(e.RankInfo.TruncateKeyExprs)
		e.RankInfo.truncateFieldCollators = make([]collate.Collator, 0, e.RankInfo.truncateKeyCount)
		e.RankInfo.truncateFieldTypes = make([]*types.FieldType, 0, e.RankInfo.truncateKeyCount)
		e.RankInfo.truncateKeyColIdxs = make([]int, 0, e.RankInfo.truncateKeyCount)
		for i := range e.RankInfo.TruncateKeyExprs {
			fieldType := e.RankInfo.TruncateKeyExprs[i].GetType(e.Ctx().GetExprCtx().GetEvalCtx())
			e.RankInfo.truncateFieldTypes = append(e.RankInfo.truncateFieldTypes, fieldType)
			switch fieldType.GetType() {
			case mysql.TypeVarchar, mysql.TypeVarString, mysql.TypeString, mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
				collateName := fieldType.GetCollate()
				e.RankInfo.truncateFieldCollators = append(e.RankInfo.truncateFieldCollators, collate.GetCollator(collateName))
			default:
				e.RankInfo.truncateFieldCollators = append(e.RankInfo.truncateFieldCollators, nil)
			}

			switch col := e.RankInfo.TruncateKeyExprs[i].(type) {
			case *expression.Column:
				e.RankInfo.truncateKeyColIdxs = append(e.RankInfo.truncateKeyColIdxs, col.Index)
			default:
				return errors.NewNoStackError("Get unexpected expression")
			}
		}
	}

	e.chkHeap.init(e, e.memTracker, e.Limit.Offset+e.Limit.Count, int(e.Limit.Offset), e.greaterRow, e.RetFieldTypes())
	return nil
}

func (e *TopNExec) loadChunksUntilTotalLimit(ctx context.Context) error {
	err := e.initBeforeLoadingChunks()
	if err != nil {
		return err
	}

	for uint64(e.chkHeap.rowChunks.Len()) < e.chkHeap.totalLimit {
		srcChk := exec.TryNewCacheChunk(e.Children(0))
		// TopN requires its child to return all data, so don't need to set RequiredRows here according to the limit.
		// Instead, setting RequiredRows here might lead smaller BatchSize in its child operator and cause more
		// requests to TiKV. Please see #62135 for more info.
		err := exec.Next(ctx, e.Children(0), srcChk)
		if err != nil {
			return err
		}
		if srcChk.NumRows() == 0 {
			break
		}
		e.chkHeap.rowChunks.Add(srcChk)
		if e.spillHelper.isSpillNeeded() {
			e.isSpillTriggeredInStage1ForTest = true
			break
		}

		injectTopNRandomFail(1)
	}

	e.chkHeap.initPtrs()
	return nil
}

func (e *TopNExec) loadChunksUntilTotalLimitForRankTopN(ctx context.Context) error {
	err := e.initBeforeLoadingChunks()
	if err != nil {
		return err
	}

	// The rows that tie with the last needed row on the truncate keys are all read, however many they
	// are. Once the needed number of rows is loaded, only the best of them are kept, in a heap: the
	// memory of the TopN does not grow with the number of ties.
	inHeap := false
	needMoreChunks := true
	var srcChk *chunk.Chunk
	for (uint64(e.chkHeap.rowChunks.Len()) < e.chkHeap.totalLimit) || needMoreChunks {
		if !inHeap || srcChk == nil {
			// A chunk that is added to rowChunks is not used again.
			srcChk = exec.TryNewCacheChunk(e.Children(0))
		}
		err := exec.Next(ctx, e.Children(0), srcChk)
		if err != nil {
			return err
		}
		if srcChk.NumRows() == 0 {
			break
		}

		endIdx, err := e.findEndIdx(srcChk)
		if err != nil {
			return err
		}

		if endIdx < srcChk.NumRows() {
			srcChk.TruncateTo(endIdx)

			// Truncation means that we have found the end row
			// and unnecessary to receive more chunks
			needMoreChunks = false
		}

		if inHeap {
			e.chkHeap.processChk(srcChk)
			if e.chkHeap.rowChunks.Len() > len(e.chkHeap.rowPtrs)*topNCompactionFactor {
				if err = e.chkHeap.doCompaction(e); err != nil {
					return err
				}
			}
		} else if srcChk.NumRows() > 0 {
			e.chkHeap.rowChunks.Add(srcChk)
			if needMoreChunks && uint64(e.chkHeap.rowChunks.Len()) >= e.chkHeap.totalLimit {
				// The rows read from now on tie with the last needed row.
				e.chkHeap.initPtrs()
				heap.Init(e.chkHeap)
				for uint64(len(e.chkHeap.rowPtrs)) > e.chkHeap.totalLimit {
					heap.Pop(e.chkHeap)
				}
				inHeap = true
				srcChk = nil
			}
		}

		injectTopNRandomFail(1)
	}

	if !inHeap {
		e.chkHeap.initPtrs()
	}
	return nil
}

func (e *TopNExec) getPrefixKeys(row chunk.Row) ([]truncateKey, error) {
	var tmpDatum types.Datum
	prefixKeys := make([]truncateKey, 0, e.RankInfo.truncateKeyCount)
	for i := range e.RankInfo.truncateFieldCollators {
		if row.IsNull(e.RankInfo.truncateKeyColIdxs[i]) {
			prefixKeys = append(prefixKeys, truncateKey{isNull: true})
			continue
		}
		if e.RankInfo.TruncateKeyPrefixCharCounts[i] == -1 {
			_, bytes, err := codec.EncodeHashChunkRowIdx(e.typeCtx, row, e.RankInfo.truncateFieldTypes[i], e.RankInfo.truncateKeyColIdxs[i])
			if err != nil {
				return nil, err
			}
			prefixKeys = append(prefixKeys, truncateKey{val: string(hack.String(bytes))})
		} else {
			if e.RankInfo.truncateFieldCollators[i] == nil {
				return nil, errors.Errorf("Get nil collator at idx %d", i)
			}
			key := row.GetString(e.RankInfo.truncateKeyColIdxs[i])
			tmpDatum.SetValue(key, e.RankInfo.truncateFieldTypes[i])
			ranger.CutDatumByPrefixLen(&tmpDatum, e.RankInfo.TruncateKeyPrefixCharCounts[i], e.RankInfo.truncateFieldTypes[i])
			prefixKeys = append(prefixKeys, truncateKey{val: string(hack.String(e.RankInfo.truncateFieldCollators[i].ImmutableKey(tmpDatum.GetString())))})
		}
	}
	return prefixKeys, nil
}

func (e *TopNExec) findEndIdx(chk *chunk.Chunk) (int, error) {
	var err error
	idx := 0
	rowCnt := chk.NumRows()
	savedRowCount := e.chkHeap.rowChunks.Len()
	totalLimit := int(e.chkHeap.totalLimit)

	totalRecvRowCnt := savedRowCount + rowCnt
	if totalRecvRowCnt <= totalLimit {
		// Fast path
		if totalRecvRowCnt == totalLimit {
			e.RankInfo.prevTruncateKeys, err = e.getPrefixKeys(chk.GetRow(rowCnt - 1))
		}
		return rowCnt, err
	}

	if savedRowCount < totalLimit {
		idx = totalLimit - savedRowCount
		e.RankInfo.prevTruncateKeys, err = e.getPrefixKeys(chk.GetRow(idx - 1))
		if err != nil {
			return 0, err
		}
	}

	// Now, len(e.prevPrefixKeys) must be greater than 0 when we reach to here

	lastRowPrefixKeys, err := e.getPrefixKeys(chk.GetRow(rowCnt - 1))
	if err != nil {
		return 0, err
	}

	if slices.Equal(lastRowPrefixKeys, e.RankInfo.prevTruncateKeys) {
		// Fast path: if the last row in the chunk is equal to the current prefix key,
		// we can skip check and keep the whole chunk
		return rowCnt, nil
	}

	// Rows in the input chunk are ordered by the same sort key.
	// So rows with the same truncate key are contiguous and we can
	// binary search the first row whose truncate key differs.
	left, right := idx, rowCnt
	for left < right {
		mid := left + (right-left)/2
		currentPrefixKeys, err := e.getPrefixKeys(chk.GetRow(mid))
		if err != nil {
			return 0, err
		}
		if slices.Equal(currentPrefixKeys, e.RankInfo.prevTruncateKeys) {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left, nil
}

const topNCompactionFactor = 4

func (e *TopNExec) executeTopNWhenNoSpillTriggered(ctx context.Context) error {
	if e.spillHelper.isSpillNeeded() {
		e.isSpillTriggeredInStage2ForTest = true
		return nil
	}

	childRowChk := exec.TryNewCacheChunk(e.Children(0))
	for {
		if e.spillHelper.isSpillNeeded() {
			e.isSpillTriggeredInStage2ForTest = true
			return nil
		}

		err := exec.Next(ctx, e.Children(0), childRowChk)
		if err != nil {
			return err
		}

		if childRowChk.NumRows() == 0 {
			break
		}

		e.chkHeap.processChk(childRowChk)

		if e.chkHeap.rowChunks.Len() > len(e.chkHeap.rowPtrs)*topNCompactionFactor {
			err = e.chkHeap.doCompaction(e)
			if err != nil {
				return err
			}
		}
		injectTopNRandomFail(10)
	}

	slices.SortFunc(e.chkHeap.rowPtrs, e.chkHeap.keyColumnsCompare)
	return nil
}

func (e *TopNExec) spillRemainingRowsWhenNeeded() error {
	if e.spillHelper.isSpillTriggered() {
		return e.spillHelper.spill()
	}
	return nil
}

func (e *TopNExec) checkSpillAndExecute() error {
	if e.spillHelper.isSpillNeeded() {
		// Wait for the stop of all workers
		e.fetcherAndWorkerSyncer.Wait()
		return e.spillHelper.spill()
	}
	return nil
}

func (e *TopNExec) fetchChunksFromChild(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			processPanicAndLog(e.resultChannel, r)
		}

		e.fetcherAndWorkerSyncer.Wait()
		err := e.spillRemainingRowsWhenNeeded()
		if err != nil {
			e.resultChannel <- rowWithError{err: err}
		}

		close(e.chunkChannel)
	}()

	for {
		chk := exec.TryNewCacheChunk(e.Children(0))
		err := exec.Next(ctx, e.Children(0), chk)
		if err != nil {
			e.resultChannel <- rowWithError{err: err}
			return
		}

		rowCount := chk.NumRows()
		if rowCount == 0 {
			break
		}

		e.fetcherAndWorkerSyncer.Add(1)
		select {
		case <-e.finishCh:
			e.fetcherAndWorkerSyncer.Done()
			return
		case e.chunkChannel <- chk:
		}

		injectTopNRandomFail(10)

		err = e.checkSpillAndExecute()
		if err != nil {
			e.resultChannel <- rowWithError{err: err}
			return
		}
	}
}

// Spill the heap which is in TopN executor
func (e *TopNExec) spillTopNExecHeap() error {
	e.spillHelper.setInSpilling()
	defer e.spillHelper.cond.Broadcast()
	defer e.spillHelper.setNotSpilled()

	err := e.spillHelper.spillHeap(e.chkHeap)
	if err != nil {
		return err
	}
	return nil
}

func (e *TopNExec) executeTopNWhenSpillTriggered(ctx context.Context) error {
	// idx need to be set to 0 as we need to spill all data
	e.chkHeap.idx = 0
	err := e.spillTopNExecHeap()
	if err != nil {
		return err
	}

	// Wait for the finish of chunk fetcher
	fetcherWaiter := util.WaitGroupWrapper{}
	// Wait for the finish of all workers
	workersWaiter := util.WaitGroupWrapper{}

	for i := range e.spillHelper.workers {
		worker := e.spillHelper.workers[i]
		worker.initWorker()
		workersWaiter.Run(func() {
			worker.run()
		})
	}

	// Fetch chunks from child and put chunks into chunkChannel
	fetcherWaiter.Run(func() {
		e.fetchChunksFromChild(ctx)
	})

	fetcherWaiter.Wait()
	workersWaiter.Wait()
	return nil
}

func (e *TopNExec) executeTopN(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			processPanicAndLog(e.resultChannel, r)
		}

		close(e.resultChannel)
	}()

	heap.Init(e.chkHeap)
	for uint64(len(e.chkHeap.rowPtrs)) > e.chkHeap.totalLimit {
		// The number of rows we loaded may exceeds total limit, remove greatest rows by Pop.
		heap.Pop(e.chkHeap)
	}

	if err := e.executeTopNWhenNoSpillTriggered(ctx); err != nil {
		e.resultChannel <- rowWithError{err: err}
		return
	}

	if e.spillHelper.isSpillNeeded() {
		if err := e.executeTopNWhenSpillTriggered(ctx); err != nil {
			e.resultChannel <- rowWithError{err: err}
			return
		}
	}

	e.generateTopNResults()
}

func (e *TopNExec) executeRankTopN() {
	defer func() {
		if r := recover(); r != nil {
			processPanicAndLog(e.resultChannel, r)
		}

		close(e.resultChannel)
	}()

	// The input rows are prefix-ordered, it's
	// unnecessary to receive more chunks as we
	// have received all chunks now.
	slices.SortFunc(e.chkHeap.rowPtrs, e.chkHeap.keyColumnsCompare)

	rowCount := len(e.chkHeap.rowPtrs)
	for ; e.chkHeap.idx < int(e.chkHeap.totalLimit) && e.chkHeap.idx < rowCount; e.chkHeap.idx++ {
		e.resultChannel <- rowWithError{row: e.chkHeap.rowChunks.GetRow(e.chkHeap.rowPtrs[e.chkHeap.idx])}
	}
}

// Return true when spill is triggered
func (e *TopNExec) generateTopNResultsWhenNoSpillTriggered() bool {
	rowPtrNum := len(e.chkHeap.rowPtrs)
	for ; e.chkHeap.idx < rowPtrNum; e.chkHeap.idx++ {
		if e.chkHeap.idx%10 == 0 && e.spillHelper.isSpillNeeded() {
			return true
		}
		e.resultChannel <- rowWithError{row: e.chkHeap.rowChunks.GetRow(e.chkHeap.rowPtrs[e.chkHeap.idx])}
	}
	return false
}

func (e *TopNExec) generateResultWithMultiWayMerge(offset int64, limit int64) error {
	multiWayMerge := newMultiWayMerger(&diskSource{sortedRowsInDisk: e.spillHelper.sortedRowsInDisk}, e.lessRow)

	err := multiWayMerge.init()
	if err != nil {
		return err
	}

	outputRowNum := int64(0)
	for {
		if outputRowNum >= limit {
			return nil
		}

		row, err := multiWayMerge.next()
		if err != nil {
			return err
		}

		if row.IsEmpty() {
			return nil
		}

		if outputRowNum >= offset {
			select {
			case <-e.finishCh:
				return nil
			case e.resultChannel <- rowWithError{row: row}:
			}
		}
		outputRowNum++
		injectParallelSortRandomFail(1)
	}
}

// GenerateTopNResultsWhenSpillOnlyOnce generates results with this function when we trigger spill only once.
// It's a public function as we need to test it in ut.
func (e *TopNExec) GenerateTopNResultsWhenSpillOnlyOnce() error {
	inDisk := e.spillHelper.sortedRowsInDisk[0]
	chunkNum := inDisk.NumChunks()
	skippedRowNum := uint64(0)
	offset := e.Limit.Offset
	for i := range chunkNum {
		chk, err := inDisk.GetChunk(i)
		if err != nil {
			return err
		}

		injectTopNRandomFail(10)

		rowNum := chk.NumRows()
		j := 0
		if !e.inMemoryThenSpillFlag {
			// When e.inMemoryThenSpillFlag == false, we need to manually set j
			// because rows that should be ignored before offset have also been
			// spilled to disk.
			if skippedRowNum < offset {
				rowNumNeedSkip := offset - skippedRowNum
				if rowNum <= int(rowNumNeedSkip) {
					// All rows in this chunk should be skipped
					skippedRowNum += uint64(rowNum)
					continue
				}
				j += int(rowNumNeedSkip)
				skippedRowNum += rowNumNeedSkip
			}
		}

		for ; j < rowNum; j++ {
			select {
			case <-e.finishCh:
				return nil
			case e.resultChannel <- rowWithError{row: chk.GetRow(j)}:
			}
		}
	}
	return nil
}

func (e *TopNExec) generateTopNResultsWhenSpillTriggered() error {
	inDiskNum := len(e.spillHelper.sortedRowsInDisk)
	if inDiskNum == 0 {
		panic("inDiskNum can't be 0 when we generate result with spill triggered")
	}

	if inDiskNum == 1 {
		return e.GenerateTopNResultsWhenSpillOnlyOnce()
	}
	return e.generateResultWithMultiWayMerge(int64(e.Limit.Offset), int64(e.Limit.Offset+e.Limit.Count))
}

func (e *TopNExec) generateTopNResults() {
	if !e.spillHelper.isSpillTriggered() {
		if !e.generateTopNResultsWhenNoSpillTriggered() {
			return
		}

		err := e.spillTopNExecHeap()
		if err != nil {
			e.resultChannel <- rowWithError{err: err}
		}

		e.inMemoryThenSpillFlag = true
	}

	err := e.generateTopNResultsWhenSpillTriggered()
	if err != nil {
		e.resultChannel <- rowWithError{err: err}
	}
}

// IsSpillTriggeredForTest shows if spill is triggered, used for test.
func (e *TopNExec) IsSpillTriggeredForTest() bool {
	return e.spillHelper.isSpillTriggered()
}

// GetIsSpillTriggeredInStage1ForTest shows if spill is triggered in stage 1, only used for test.
func (e *TopNExec) GetIsSpillTriggeredInStage1ForTest() bool {
	return e.isSpillTriggeredInStage1ForTest
}

// GetIsSpillTriggeredInStage2ForTest shows if spill is triggered in stage 2, only used for test.
func (e *TopNExec) GetIsSpillTriggeredInStage2ForTest() bool {
	return e.isSpillTriggeredInStage2ForTest
}

// GetInMemoryThenSpillFlagForTest shows if results are in memory before they are spilled, only used for test
func (e *TopNExec) GetInMemoryThenSpillFlagForTest() bool {
	return e.inMemoryThenSpillFlag
}

func injectTopNRandomFail(triggerFactor int32) {
	failpoint.Inject("TopNRandomFail", func(val failpoint.Value) {
		if val.(bool) {
			randNum := rand.Int31n(10000)
			if randNum < triggerFactor {
				panic("panic is triggered by random fail")
			}
		}
	})
}

// InitTopNExecForTest initializes TopN executors, only for test.
func InitTopNExecForTest(topnExec *TopNExec, offset uint64, sortedRowsInDisk *chunk.DataInDiskByChunks) {
	topnExec.inMemoryThenSpillFlag = false
	topnExec.finishCh = make(chan struct{}, 1)
	topnExec.resultChannel = make(chan rowWithError, 10000)
	topnExec.Limit.Offset = offset
	topnExec.spillHelper = &topNSpillHelper{}
	topnExec.spillHelper.sortedRowsInDisk = []*chunk.DataInDiskByChunks{sortedRowsInDisk}
}

// GetResultForTest gets result, only for test.
func GetResultForTest(topnExec *TopNExec) []int64 {
	close(topnExec.resultChannel)
	result := make([]int64, 0, 100)
	for {
		row, ok := <-topnExec.resultChannel
		if !ok {
			return result
		}
		result = append(result, row.row.GetInt64(0))
	}
}

// SetTruncateKeyMetasForTest sets truncate key fields for testing the RankTopN path.
func (e *TopNExec) SetTruncateKeyMetasForTest(truncateKeyExprs []expression.Expression, truncateKeyCharCounts []int) {
	e.RankInfo.TruncateKeyExprs = truncateKeyExprs
	e.RankInfo.TruncateKeyPrefixCharCounts = truncateKeyCharCounts
}

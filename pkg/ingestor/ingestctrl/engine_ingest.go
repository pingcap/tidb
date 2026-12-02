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
	"bytes"
	"container/heap"
	"context"
	"slices"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// either a sstMeta or a flush message
type metaOrFlush struct {
	meta    *sstMeta
	flushCh chan struct{}
}

type sstBatchCompletion struct {
	batchSeq int32
	// Highest raw SST sequence in the batch, which may contain multiple SSTs.
	metaSeq int32
}

type sstBatchCompletionHeap struct {
	arr []sstBatchCompletion
}

// Len implements heap.Interface.
func (h *sstBatchCompletionHeap) Len() int {
	return len(h.arr)
}

// Less implements heap.Interface.
func (h *sstBatchCompletionHeap) Less(i, j int) bool {
	return h.arr[i].batchSeq < h.arr[j].batchSeq
}

// Swap implements heap.Interface.
func (h *sstBatchCompletionHeap) Swap(i, j int) {
	h.arr[i], h.arr[j] = h.arr[j], h.arr[i]
}

// Push implements heap.Interface.
func (h *sstBatchCompletionHeap) Push(x any) {
	h.arr = append(h.arr, x.(sstBatchCompletion))
}

// Pop implements heap.Interface.
func (h *sstBatchCompletionHeap) Pop() any {
	item := h.arr[len(h.arr)-1]
	h.arr = h.arr[:len(h.arr)-1]
	return item
}

type sstFlushBarrier struct {
	batchSeq int32
	ch       chan struct{}
}

// sstCompletionTracker publishes only the contiguous prefix of successful
// batches. The ingest loop alone allocates batches and registers flushes, while
// workers complete each successful batch exactly once, in any order. Raw SST
// sequences increase across batches but are distinct from batch sequences.
type sstCompletionTracker struct {
	mu                sync.Mutex
	allocatedBatchSeq int32
	finishedBatchSeq  int32
	outOfOrder        sstBatchCompletionHeap
	flushQueue        []sstFlushBarrier
	aborted           bool
	// Borrowed from Engine so writers can read the watermark without this mutex.
	finishedMetaSeq *atomic.Int32
}

func newSSTCompletionTracker(finishedMetaSeq *atomic.Int32) *sstCompletionTracker {
	return &sstCompletionTracker{finishedMetaSeq: finishedMetaSeq}
}

func (t *sstCompletionTracker) allocateBatch() int32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.allocatedBatchSeq++
	return t.allocatedBatchSeq
}

// registerFlush waits for all batches allocated so far. The caller supplies an
// empty buffered channel used for one notification, then checks the ingest error.
func (t *sstCompletionTracker) registerFlush(ch chan struct{}) {
	t.mu.Lock()
	if t.aborted || t.finishedBatchSeq == t.allocatedBatchSeq {
		t.mu.Unlock()
		ch <- struct{}{}
		return
	}
	t.flushQueue = append(t.flushQueue, sstFlushBarrier{batchSeq: t.allocatedBatchSeq, ch: ch})
	t.mu.Unlock()
}

func (t *sstCompletionTracker) completeBatch(batchSeq, maxMetaSeq int32) {
	t.mu.Lock()
	if batchSeq != t.finishedBatchSeq+1 {
		heap.Push(&t.outOfOrder, sstBatchCompletion{batchSeq: batchSeq, metaSeq: maxMetaSeq})
		t.mu.Unlock()
		return
	}
	t.finishedBatchSeq = batchSeq
	for t.outOfOrder.Len() > 0 && t.outOfOrder.arr[0].batchSeq == t.finishedBatchSeq+1 {
		completed := heap.Pop(&t.outOfOrder).(sstBatchCompletion)
		t.finishedBatchSeq = completed.batchSeq
		maxMetaSeq = completed.metaSeq
	}
	// Publish while holding the mutex: another worker must not publish a newer
	// watermark before this store. Flush notifications must follow publication.
	t.finishedMetaSeq.Store(maxMetaSeq)
	ready := 0
	for ready < len(t.flushQueue) && t.flushQueue[ready].batchSeq <= t.finishedBatchSeq {
		ready++
	}
	flushes := t.flushQueue[:ready]
	t.flushQueue = t.flushQueue[ready:]
	t.mu.Unlock()
	for _, flush := range flushes {
		flush.ch <- struct{}{}
	}
}

// abort wakes flush waiters without claiming any unfinished batch succeeded.
// Successful in-flight batches may still advance the prefix up to a failed batch.
func (t *sstCompletionTracker) abort() {
	t.mu.Lock()
	t.aborted = true
	flushes := t.flushQueue
	t.flushQueue = nil
	t.mu.Unlock()
	for _, flush := range flushes {
		flush.ch <- struct{}{}
	}
}

func (e *Engine) ingestSSTLoop() {
	defer e.wg.Done()
	completion := newSSTCompletionTracker(&e.finishedMetaSeq)

	type metaAndSeq struct {
		metas []*sstMeta
		seq   int32
	}

	concurrency := e.config.CompactConcurrency
	// when compaction is disabled, ingest is an serial action, so 1 routine is enough
	if !e.config.Compact {
		concurrency = 1
	}
	metaChan := make(chan metaAndSeq, concurrency)
	for range concurrency {
		e.wg.Add(1)
		go func() {
			defer func() {
				if e.ingestErr.Get() != nil {
					completion.abort()
				}
				e.wg.Done()
			}()
			for {
				select {
				case <-e.ctx.Done():
					return
				case metas, ok := <-metaChan:
					if !ok {
						return
					}
					ingestMetas := metas.metas
					if e.config.Compact {
						newMeta, err := e.sstIngester.mergeSSTs(metas.metas, e.sstDir, e.config.BlockSize)
						if err != nil {
							e.setError(err)
							return
						}
						ingestMetas = []*sstMeta{newMeta}
					}
					// batchIngestSSTs will change ingestMetas' order, so we record the max seq here
					metasMaxSeq := ingestMetas[len(ingestMetas)-1].seq

					if err := e.batchIngestSSTs(ingestMetas); err != nil {
						e.setError(err)
						return
					}
					completion.completeBatch(metas.seq, metasMaxSeq)
				}
			}
		}()
	}

	compactAndIngestSSTs := func(metas []*sstMeta) {
		if len(metas) > 0 {
			batchSeq := completion.allocateBatch()
			select {
			case <-e.ctx.Done():
			case metaChan <- metaAndSeq{metas: metas, seq: batchSeq}:
			}
		}
	}

	pendingMetas := make([]*sstMeta, 0, 16)
	totalSize := int64(0)
	metasTmp := make([]*sstMeta, 0)
	addMetas := func() {
		if len(metasTmp) == 0 {
			return
		}
		metas := metasTmp
		metasTmp = make([]*sstMeta, 0, len(metas))
		if !e.config.Compact {
			compactAndIngestSSTs(metas)
			return
		}
		for _, m := range metas {
			if m.totalCount > 0 {
				pendingMetas = append(pendingMetas, m)
				totalSize += m.totalSize
				if totalSize >= e.config.CompactThreshold {
					compactMetas := pendingMetas
					pendingMetas = make([]*sstMeta, 0, len(pendingMetas))
					totalSize = 0
					compactAndIngestSSTs(compactMetas)
				}
			}
		}
	}
readMetaLoop:
	for {
		closed := false
		select {
		case <-e.ctx.Done():
			close(metaChan)
			return
		case m, ok := <-e.sstMetasChan:
			if !ok {
				closed = true
				break
			}
			if m.flushCh != nil {
				// meet a flush event, we should trigger a ingest task if there are pending metas,
				// and then waiting for all the running flush tasks to be done.
				if len(metasTmp) > 0 {
					addMetas()
				}
				if len(pendingMetas) > 0 {
					batchSeq := completion.allocateBatch()
					completion.registerFlush(m.flushCh)
					select {
					case metaChan <- metaAndSeq{metas: pendingMetas, seq: batchSeq}:
					case <-e.ctx.Done():
						close(metaChan)
						return
					}

					pendingMetas = make([]*sstMeta, 0, len(pendingMetas))
					totalSize = 0
				} else {
					completion.registerFlush(m.flushCh)
				}
				continue readMetaLoop
			}
			metasTmp = append(metasTmp, m.meta)
			// try to drain all the sst meta from the chan to make sure all the SSTs are processed before handle a flush msg.
			if len(e.sstMetasChan) > 0 {
				continue readMetaLoop
			}

			addMetas()
		}
		if closed {
			compactAndIngestSSTs(pendingMetas)
			close(metaChan)
			return
		}
	}
}

func (e *Engine) addSST(ctx context.Context, m *sstMeta) (int32, error) {
	// set pending size after SST file is generated
	e.pendingFileSize.Add(m.fileSize)
	// make sure sstMeta is sent into the chan in order
	e.seqLock.Lock()
	defer e.seqLock.Unlock()
	e.nextSeq++
	seq := e.nextSeq
	m.seq = seq
	select {
	case e.sstMetasChan <- metaOrFlush{meta: m}:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-e.ctx.Done():
	}
	return seq, e.ingestErr.Get()
}

func (e *Engine) batchIngestSSTs(metas []*sstMeta) error {
	if len(metas) == 0 {
		return nil
	}
	slices.SortFunc(metas, func(i, j *sstMeta) int {
		return bytes.Compare(i.minKey, j.minKey)
	})

	// non overlapping sst is grouped, and ingested in that order
	metaLevels := make([][]*sstMeta, 0)
	for _, meta := range metas {
		inserted := false
		for i, l := range metaLevels {
			if bytes.Compare(l[len(l)-1].maxKey, meta.minKey) >= 0 {
				continue
			}
			metaLevels[i] = append(l, meta)
			inserted = true
			break
		}
		if !inserted {
			metaLevels = append(metaLevels, []*sstMeta{meta})
		}
	}

	for _, l := range metaLevels {
		if err := e.ingestSSTs(l); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) ingestSSTs(metas []*sstMeta) error {
	// use raw RLock to avoid change the lock state during flushing.
	e.mutex.RLock()
	defer e.mutex.RUnlock()
	if e.closed.Load() {
		return errorEngineClosed
	}
	totalSize := int64(0)
	totalCount := int64(0)
	fileSize := int64(0)
	for _, m := range metas {
		totalSize += m.totalSize
		totalCount += m.totalCount
		fileSize += m.fileSize
	}
	e.logger.Info("write data to local DB",
		zap.Int64("size", totalSize),
		zap.Int64("kvs", totalCount),
		zap.Int("files", len(metas)),
		zap.Int64("sstFileSize", fileSize),
		zap.String("file", metas[0].path),
		logutil.Key("firstKey", metas[0].minKey),
		logutil.Key("lastKey", metas[len(metas)-1].maxKey))
	if err := e.sstIngester.ingest(metas); err != nil {
		return errors.Trace(err)
	}
	e.Length.Add(totalCount)
	e.TotalSize.Add(totalSize)
	return nil
}

func (e *Engine) flushLocalWriters(parentCtx context.Context) error {
	eg, ctx := errgroup.WithContext(parentCtx)
	e.localWriters.Range(func(k, _ any) bool {
		eg.Go(func() error {
			w := k.(*Writer)
			return w.flush(ctx)
		})
		return true
	})
	return eg.Wait()
}

func (e *Engine) flushEngineWithoutLock(ctx context.Context) error {
	if e.getDB() == nil {
		return errorEngineClosed
	}
	if err := e.flushLocalWriters(ctx); err != nil {
		return err
	}
	flushChan := make(chan struct{}, 1)
	select {
	case e.sstMetasChan <- metaOrFlush{flushCh: flushChan}:
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return e.ctx.Err()
	}

	select {
	case <-flushChan:
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
	if err := e.ingestErr.Get(); err != nil {
		return errors.Trace(err)
	}
	if err := e.saveEngineMeta(); err != nil {
		return err
	}

	flushFinishedCh, err := e.getDB().AsyncFlush()
	if err != nil {
		return errors.Trace(err)
	}
	select {
	case <-flushFinishedCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
}

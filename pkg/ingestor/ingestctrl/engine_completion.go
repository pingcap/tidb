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
	"container/heap"
	"sync"

	"go.uber.org/atomic"
)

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

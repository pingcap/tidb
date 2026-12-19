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

type completedBatch struct {
	batchSeq int32
	// Highest raw SST sequence in the batch, which may contain multiple SSTs.
	maxMetaSeq int32
}

type completedBatchHeap struct {
	batches []completedBatch
}

// Len implements heap.Interface.
func (h *completedBatchHeap) Len() int {
	return len(h.batches)
}

// Less implements heap.Interface.
func (h *completedBatchHeap) Less(i, j int) bool {
	return h.batches[i].batchSeq < h.batches[j].batchSeq
}

// Swap implements heap.Interface.
func (h *completedBatchHeap) Swap(i, j int) {
	h.batches[i], h.batches[j] = h.batches[j], h.batches[i]
}

// Push implements heap.Interface.
func (h *completedBatchHeap) Push(x any) {
	h.batches = append(h.batches, x.(completedBatch))
}

// Pop implements heap.Interface.
func (h *completedBatchHeap) Pop() any {
	item := h.batches[len(h.batches)-1]
	h.batches = h.batches[:len(h.batches)-1]
	return item
}

type sstFlushBarrier struct {
	lastRequiredBatchSeq int32
	ch                   chan struct{}
}

// sstIngestProgress publishes only the contiguous prefix of successful
// batches. The ingest loop alone allocates batches and registers flushes, while
// workers complete each successful batch exactly once, in any order. Raw SST
// sequences increase across batches but are distinct from batch sequences.
type sstIngestProgress struct {
	mu                sync.Mutex
	allocatedBatchSeq int32
	finishedBatchSeq  int32
	completedAhead    completedBatchHeap
	waitingFlushes    []sstFlushBarrier
	aborted           bool
	// Borrowed from Engine so writers can read the watermark without this mutex.
	finishedMetaSeq *atomic.Int32
}

func newSSTIngestProgress(finishedMetaSeq *atomic.Int32) *sstIngestProgress {
	return &sstIngestProgress{finishedMetaSeq: finishedMetaSeq}
}

func (t *sstIngestProgress) allocateBatch() int32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.allocatedBatchSeq++
	return t.allocatedBatchSeq
}

// registerFlush waits for all batches allocated so far. The caller supplies an
// empty buffered channel used for one notification, then checks the ingest error.
func (t *sstIngestProgress) registerFlush(ch chan struct{}) {
	t.mu.Lock()
	if t.aborted || t.finishedBatchSeq == t.allocatedBatchSeq {
		t.mu.Unlock()
		ch <- struct{}{}
		return
	}
	t.waitingFlushes = append(t.waitingFlushes, sstFlushBarrier{lastRequiredBatchSeq: t.allocatedBatchSeq, ch: ch})
	t.mu.Unlock()
}

func (t *sstIngestProgress) completeBatch(batchSeq, maxMetaSeq int32) {
	t.mu.Lock()
	if batchSeq != t.finishedBatchSeq+1 {
		heap.Push(&t.completedAhead, completedBatch{batchSeq: batchSeq, maxMetaSeq: maxMetaSeq})
		t.mu.Unlock()
		return
	}
	t.finishedBatchSeq = batchSeq
	for t.completedAhead.Len() > 0 && t.completedAhead.batches[0].batchSeq == t.finishedBatchSeq+1 {
		completed := heap.Pop(&t.completedAhead).(completedBatch)
		t.finishedBatchSeq = completed.batchSeq
		maxMetaSeq = completed.maxMetaSeq
	}
	// Publish while holding the mutex: another worker must not publish a newer
	// watermark before this store. Flush notifications must follow publication.
	t.finishedMetaSeq.Store(maxMetaSeq)
	ready := 0
	for ready < len(t.waitingFlushes) && t.waitingFlushes[ready].lastRequiredBatchSeq <= t.finishedBatchSeq {
		ready++
	}
	flushes := t.waitingFlushes[:ready]
	t.waitingFlushes = t.waitingFlushes[ready:]
	t.mu.Unlock()
	for _, flush := range flushes {
		flush.ch <- struct{}{}
	}
}

// abort wakes flush waiters without claiming any unfinished batch succeeded.
// Successful in-flight batches may still advance the prefix up to a failed batch.
func (t *sstIngestProgress) abort() {
	t.mu.Lock()
	t.aborted = true
	flushes := t.waitingFlushes
	t.waitingFlushes = nil
	t.mu.Unlock()
	for _, flush := range flushes {
		flush.ch <- struct{}{}
	}
}

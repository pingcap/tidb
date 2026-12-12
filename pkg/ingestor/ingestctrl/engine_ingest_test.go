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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestSSTCompletionTracker(t *testing.T) {
	assertSignaled := func(t *testing.T, ch chan struct{}) {
		t.Helper()
		select {
		case _, open := <-ch:
			require.True(t, open, "flush completion sends a notification without closing the channel")
		default:
			t.Fatal("flush was not signaled")
		}
		require.Empty(t, ch, "flush must be signaled only once")
	}

	t.Run("out of order batches and multiple barriers", func(t *testing.T) {
		var finishedMetaSeq atomic.Int32
		tracker := newSSTCompletionTracker(&finishedMetaSeq)
		first := tracker.allocateBatch()
		require.EqualValues(t, 1, first)
		firstFlush := make(chan struct{}, 1)
		tracker.registerFlush(firstFlush)

		second := tracker.allocateBatch()
		require.EqualValues(t, 2, second)
		secondFlush := make(chan struct{}, 1)
		anotherSecondFlush := make(chan struct{}, 1)
		tracker.registerFlush(secondFlush)
		tracker.registerFlush(anotherSecondFlush)

		third := tracker.allocateBatch()
		require.EqualValues(t, 3, third)
		thirdFlush := make(chan struct{}, 1)
		tracker.registerFlush(thirdFlush)

		// Raw SST sequences differ from compaction/ingestion batch sequences.
		tracker.completeBatch(third, 30)
		require.Zero(t, finishedMetaSeq.Load())
		require.Empty(t, firstFlush)
		require.Empty(t, secondFlush)
		require.Empty(t, anotherSecondFlush)
		require.Empty(t, thirdFlush)

		tracker.completeBatch(first, 10)
		assertSignaled(t, firstFlush)
		require.EqualValues(t, 10, finishedMetaSeq.Load())
		require.Empty(t, secondFlush)
		require.Empty(t, anotherSecondFlush)
		require.Empty(t, thirdFlush)

		tracker.completeBatch(second, 20)
		assertSignaled(t, secondFlush)
		assertSignaled(t, anotherSecondFlush)
		assertSignaled(t, thirdFlush)
		require.EqualValues(t, 30, finishedMetaSeq.Load())
		require.Empty(t, firstFlush)
	})

	t.Run("barriers before and after completion", func(t *testing.T) {
		var finishedMetaSeq atomic.Int32
		tracker := newSSTCompletionTracker(&finishedMetaSeq)
		emptyFlush := make(chan struct{}, 1)
		tracker.registerFlush(emptyFlush)
		assertSignaled(t, emptyFlush)
		require.Zero(t, finishedMetaSeq.Load())

		batch := tracker.allocateBatch()
		beforeFlush := make(chan struct{}, 1)
		tracker.registerFlush(beforeFlush)
		require.Empty(t, beforeFlush)
		tracker.completeBatch(batch, 7)
		assertSignaled(t, beforeFlush)
		require.EqualValues(t, 7, finishedMetaSeq.Load())

		afterFlush := make(chan struct{}, 1)
		tracker.registerFlush(afterFlush)
		assertSignaled(t, afterFlush)
		require.EqualValues(t, 7, finishedMetaSeq.Load())
	})

	t.Run("abort wakes waiters without completing failed batches", func(t *testing.T) {
		var finishedMetaSeq atomic.Int32
		tracker := newSSTCompletionTracker(&finishedMetaSeq)
		first := tracker.allocateBatch()
		firstFlush := make(chan struct{}, 1)
		tracker.registerFlush(firstFlush)
		tracker.allocateBatch() // This batch fails and is never completed.
		third := tracker.allocateBatch()
		thirdFlush := make(chan struct{}, 1)
		tracker.registerFlush(thirdFlush)
		tracker.completeBatch(third, 30)

		tracker.abort()
		assertSignaled(t, firstFlush)
		assertSignaled(t, thirdFlush)
		require.Zero(t, finishedMetaSeq.Load())
		tracker.abort()
		require.Empty(t, firstFlush)
		require.Empty(t, thirdFlush)

		lateFlush := make(chan struct{}, 1)
		tracker.registerFlush(lateFlush)
		assertSignaled(t, lateFlush)
		require.Zero(t, finishedMetaSeq.Load())

		// A successful in-flight batch may still publish its completed prefix,
		// but cannot cross the failed batch or notify an aborted waiter twice.
		tracker.completeBatch(first, 10)
		require.EqualValues(t, 10, finishedMetaSeq.Load())
		require.Empty(t, firstFlush)
		require.Empty(t, thirdFlush)
		require.Empty(t, lateFlush)
	})
}

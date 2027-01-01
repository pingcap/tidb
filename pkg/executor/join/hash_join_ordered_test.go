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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

// nextCountingExec is a probe side that returns no rows and counts how often it is read.
type nextCountingExec struct {
	exec.BaseExecutor
	calls atomic.Int32
}

func (e *nextCountingExec) Next(context.Context, *chunk.Chunk) error {
	e.calls.Add(1)
	return nil
}

// TestPacedProbeFetchWaitsForBuild checks that the probe fetcher of an order-preserving
// join neither opens nor reads its probe side before the build is done, while an ordinary
// fetcher reads its first chunk during the build. Opening a reader starts its scan and the
// first read starts an index lookup's workers, and both would then read ahead for as long
// as the build takes.
func TestPacedProbeFetchWaitsForBuild(t *testing.T) {
	for _, paced := range []bool{true, false} {
		probe := &nextCountingExec{BaseExecutor: exec.NewBaseExecutor(mock.NewContext(), nil, 1)}
		hashJoinCtx := &hashJoinCtxBase{
			closeCh:       make(chan struct{}),
			buildFinished: make(chan error, 1),
			joinResultCh:  make(chan *hashjoinWorkerResult, 1),
		}
		fetcher := &probeSideTupleFetcherBase{
			ProbeSideExec:      probe,
			probeChkResourceCh: make(chan *probeChkResource, 1),
		}
		fetcher.probeChkResourceCh <- &probeChkResource{
			chk:  chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 32),
			dest: make(chan *chunk.Chunk, 1),
		}
		var opened, readsAtOpen atomic.Int32
		if paced {
			fetcher.pace = &probeFetchPace{rows: 32, window: 1, maxWindow: 1, drained: &atomic.Int64{}, notify: make(chan struct{}, 1)}
			fetcher.openProbeSide = func(context.Context) error {
				opened.Add(1)
				readsAtOpen.Store(probe.calls.Load())
				return nil
			}
		}
		notEmpty := func() bool { return false }
		done := make(chan struct{})
		go func() {
			defer close(done)
			fetcher.fetchProbeSideChunks(context.Background(), 1024, notEmpty, notEmpty, true, false, false, hashJoinCtx)
		}()
		if paced {
			select {
			case <-done:
				require.FailNow(t, "the fetcher returned before the build finished")
			case <-time.After(50 * time.Millisecond):
			}
			require.Zero(t, probe.calls.Load(), "the probe side was read before the build finished")
			require.Zero(t, opened.Load(), "the probe side was opened before the build finished")
		} else {
			require.Eventually(t, func() bool { return probe.calls.Load() == 1 }, 10*time.Second, time.Millisecond)
		}
		hashJoinCtx.buildFinished <- nil
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the fetcher is still running after the build finished")
		}
		require.Equal(t, int32(1), probe.calls.Load())
		if paced {
			require.Equal(t, int32(1), opened.Load())
			require.Zero(t, readsAtOpen.Load(), "the probe side was read before it was opened")
		}
	}
}

// TestNextOrderedResultUnblockedByClose checks that Close, which may run at the same time
// as Next, releases a Next that waits for ordered probe results. A probe worker that sees
// the close exits without closing its result channel, and joinResultCh is closed once the
// workers are gone, so without the close signal nothing else would wake the wait.
func TestNextOrderedResultUnblockedByClose(t *testing.T) {
	for _, tc := range []struct {
		name string
		// inChunk: Next already holds a probe chunk's result channel.
		inChunk bool
	}{
		{"waiting for a result of the current probe chunk", true},
		{"waiting for the next probe chunk", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &HashJoinV2Exec{
				BaseExecutor:  exec.NewBaseExecutor(mock.NewContext(), nil, 1),
				HashJoinCtxV2: &HashJoinCtxV2{},
			}
			e.KeepProbeOrder = true
			e.closeCh = make(chan struct{})
			e.joinResultCh = make(chan *hashjoinWorkerResult)
			e.orderedResultQueue = make(chan chan *hashjoinWorkerResult, 1)
			e.orderedDrainedNotify = make(chan struct{}, 1)
			if tc.inChunk {
				e.curOrderedOut = make(chan *hashjoinWorkerResult, 1)
			}
			// The workers are gone: the error channel is closed, the result channels are not.
			close(e.joinResultCh)

			done := make(chan bool, 1)
			go func() {
				_, ok := e.nextOrderedResult()
				done <- ok
			}()
			select {
			case <-done:
				require.FailNow(t, "nextOrderedResult returned before Close")
			case <-time.After(50 * time.Millisecond):
			}
			close(e.closeCh)
			select {
			case ok := <-done:
				require.False(t, ok)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "nextOrderedResult is still blocked after Close")
			}
		})
	}
}

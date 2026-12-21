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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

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

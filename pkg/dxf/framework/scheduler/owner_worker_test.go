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

package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/stretchr/testify/require"
)

type ownerWorkerFunc func(context.Context)

func (f ownerWorkerFunc) Run(ctx context.Context) { f(ctx) }

func isolateOwnerWorkers(t *testing.T) {
	t.Helper()
	ownerWorkerFactories.Lock()
	previous := ownerWorkerFactories.factories
	ownerWorkerFactories.factories = make(map[string]OwnerWorkerFactory)
	ownerWorkerFactories.Unlock()
	t.Cleanup(func() {
		ownerWorkerFactories.Lock()
		ownerWorkerFactories.factories = previous
		ownerWorkerFactories.Unlock()
	})
}

func TestOwnerWorkers(t *testing.T) {
	isolateOwnerWorkers(t)
	slowStarted := make(chan struct{}, 1)
	ticks := make(chan struct{}, 4)
	var created atomic.Int32
	RegisterOwnerWorker("slow", func(OwnerWorkerParam) OwnerWorker {
		created.Add(1)
		return ownerWorkerFunc(func(ctx context.Context) {
			slowStarted <- struct{}{}
			<-ctx.Done()
		})
	})
	RegisterOwnerWorker("periodic", func(OwnerWorkerParam) OwnerWorker {
		created.Add(1)
		return ownerWorkerFunc(func(ctx context.Context) {
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case ticks <- struct{}{}:
				default:
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	})
	RegisterOwnerWorker("disabled", func(OwnerWorkerParam) OwnerWorker { return nil })
	for range 2 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		t.Cleanup(cancel)
		mgr := NewManager(ctx, nil, nil, "1", proto.NodeResourceForTest)
		mgr.startOwnerWorkers()
		select {
		case <-slowStarted:
		case <-ctx.Done():
			t.Fatal("slow worker did not start")
		}
		for range 2 {
			select {
			case <-ticks:
			case <-ctx.Done():
				t.Fatal("blocked worker prevented periodic work")
			}
		}
		cancel()
		waitManagerLoops(t, mgr)
		mgr.Stop()
		for len(ticks) > 0 {
			<-ticks
		}
	}
	require.EqualValues(t, 4, created.Load())
}

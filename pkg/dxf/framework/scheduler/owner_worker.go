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
	"maps"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/syncutil"
)

// OwnerWorker runs background maintenance during one DXF ownership term.
// Run must keep running until ctx is cancelled and return promptly afterward.
// Implementations must tolerate overlap with the previous owner's in-flight work.
type OwnerWorker interface {
	Run(ctx context.Context)
}

// OwnerWorkerParam supplies dependencies without exposing the scheduler manager.
type OwnerWorkerParam struct {
	Store       kv.Storage
	TaskManager TaskManager
}

// OwnerWorkerFactory creates a new worker for each ownership term.
// A nil result disables the worker for this deployment.
type OwnerWorkerFactory func(OwnerWorkerParam) OwnerWorker

var ownerWorkerFactories = struct {
	syncutil.RWMutex
	factories map[string]OwnerWorkerFactory
}{factories: make(map[string]OwnerWorkerFactory)}

// RegisterOwnerWorker registers owner-side background maintenance at startup.
func RegisterOwnerWorker(name string, factory OwnerWorkerFactory) {
	ownerWorkerFactories.Lock()
	defer ownerWorkerFactories.Unlock()
	ownerWorkerFactories.factories[name] = factory
}

func getOwnerWorkerFactories() map[string]OwnerWorkerFactory {
	ownerWorkerFactories.RLock()
	defer ownerWorkerFactories.RUnlock()
	return maps.Clone(ownerWorkerFactories.factories)
}

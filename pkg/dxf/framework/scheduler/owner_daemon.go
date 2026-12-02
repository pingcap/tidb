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
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/syncutil"
	"go.uber.org/zap"
)

// OwnerDaemon runs background maintenance during one DXF ownership term.
// Run must keep running until ctx is cancelled and return promptly afterward.
// Implementations must tolerate overlap with the previous owner's in-flight work.
type OwnerDaemon interface {
	Run(ctx context.Context)
}

// OwnerDaemonParam supplies dependencies without exposing the scheduler manager.
type OwnerDaemonParam struct {
	Store       kv.Storage
	TaskManager TaskManager
	Logger      *zap.Logger
}

// OwnerDaemonFactory creates a new daemon for each ownership term.
// A nil result disables the daemon for this deployment.
type OwnerDaemonFactory func(OwnerDaemonParam) OwnerDaemon

var ownerDaemonFactories = struct {
	syncutil.RWMutex
	factories map[string]OwnerDaemonFactory
}{factories: make(map[string]OwnerDaemonFactory)}

// RegisterOwnerDaemon registers owner-side background maintenance at startup.
func RegisterOwnerDaemon(name string, factory OwnerDaemonFactory) {
	ownerDaemonFactories.Lock()
	defer ownerDaemonFactories.Unlock()
	ownerDaemonFactories.factories[name] = factory
}

func getOwnerDaemonFactories() map[string]OwnerDaemonFactory {
	ownerDaemonFactories.RLock()
	defer ownerDaemonFactories.RUnlock()
	return maps.Clone(ownerDaemonFactories.factories)
}

// RunPeriodic invokes fn immediately and then on every interval tick until ctx is cancelled.
func RunPeriodic(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	fn(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn(ctx)
		}
	}
}

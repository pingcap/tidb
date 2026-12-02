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

// Daemon runs background maintenance during one DXF ownership term.
// Run must keep running until ctx is cancelled and return promptly afterward.
// Implementations must tolerate overlap with the previous owner's in-flight work.
type Daemon interface {
	Run(ctx context.Context)
}

// DaemonParam supplies dependencies without exposing the scheduler manager.
type DaemonParam struct {
	Store       kv.Storage
	TaskManager TaskManager
	Logger      *zap.Logger
}

// DaemonFactory creates a new daemon for each ownership term.
// A nil result disables the daemon for this deployment.
type DaemonFactory func(DaemonParam) Daemon

var daemonFactories = struct {
	syncutil.RWMutex
	factories map[string]DaemonFactory
}{factories: make(map[string]DaemonFactory)}

// RegisterDaemon registers scheduler-side background maintenance at startup.
func RegisterDaemon(name string, factory DaemonFactory) {
	daemonFactories.Lock()
	defer daemonFactories.Unlock()
	daemonFactories.factories[name] = factory
}

func getDaemonFactories() map[string]DaemonFactory {
	daemonFactories.RLock()
	defer daemonFactories.RUnlock()
	return maps.Clone(daemonFactories.factories)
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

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

package importinto

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/kv"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"go.uber.org/zap"
)

const (
	// gcBarrierInterval is the cadence for renewing active query snapshot barriers.
	gcBarrierInterval = time.Minute
	// gcBarrierConcurrency bounds concurrent metadata fetches and per-keyspace
	// PD renewals within a round so slow calls do not starve later tasks past gcBarrierTTL.
	gcBarrierConcurrency = 8
)

var (
	// gcBarrierTTL covers several renewal rounds and a DXF owner switch.
	gcBarrierTTL = 5 * time.Minute
	// gcBarrierTaskTimeout bounds each metadata lookup and PD RPC so one stalled
	// call cannot block a renewal worker indefinitely.
	gcBarrierTaskTimeout = 15 * time.Second
)

type querySnapshotTarget struct {
	keyspace string
	taskID   int64
	readTS   uint64
}

// gcBarrierDaemon keeps the ReadTS of IMPORT INTO ... FROM SELECT tasks
// from GC until their query step finishes, including while tasks wait for
// resources or are paused.
type gcBarrierDaemon struct {
	param scheduler.DaemonParam
	// ksIDs caches keyspace name (string) -> keyspace ID (uint32) for this ownership term.
	ksIDs sync.Map
}

func (*gcBarrierDaemon) needKeep(task *proto.TaskBase) bool {
	return task.Step == proto.StepInit || task.Step == proto.StepPrepared || task.Step == proto.ImportStepQuery
}

func taskNeedKeepGC(task *proto.Task) (uint64, bool, error) {
	var taskMeta taskinfo.TaskMeta
	if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
		return 0, false, errors.Trace(err)
	}
	query := taskMeta.Plan.QuerySource
	if query == nil || query.ReadTS == 0 {
		return 0, false, nil
	}
	return query.ReadTS, true, nil
}

func gcBarrierID(readTS uint64) string {
	return fmt.Sprintf("import-into-query-%d", readTS)
}

// Run implements scheduler.Daemon.
func (d *gcBarrierDaemon) Run(ctx context.Context) {
	scheduler.RunPeriodic(ctx, gcBarrierInterval, d.runOnce)
}

func (d *gcBarrierDaemon) runOnce(ctx context.Context) {
	tasks, err := d.param.TaskManager.GetAllTasks(ctx)
	if err != nil {
		if ctx.Err() == nil {
			d.param.Logger.Warn("get tasks for gc barrier daemon failed", zap.Error(err))
		}
		return
	}
	eligible := make([]int64, 0, len(tasks))
	for _, basic := range tasks {
		if basic.Type == proto.ImportInto && !basic.IsDone() && d.needKeep(basic) {
			eligible = append(eligible, basic.ID)
		}
	}
	if len(eligible) == 0 {
		return
	}

	// Step 1: fetch metadata concurrently into preallocated slots, then group
	// distinct ReadTS targets by keyspace in ascending ReadTS order.
	groups := d.collectKeyspaceTargets(ctx, eligible)
	if len(groups) == 0 || ctx.Err() != nil {
		return
	}

	// Step 2: renew one barrier per keyspace (falling through to the next larger
	// ReadTS if an older snapshot was already rejected by PD).
	runBounded(ctx, len(groups), func(i int) {
		d.renewKeyspace(ctx, groups[i])
	})
}

func (d *gcBarrierDaemon) collectKeyspaceTargets(ctx context.Context, eligible []int64) [][]querySnapshotTarget {
	results := make([]querySnapshotTarget, len(eligible))
	runBounded(ctx, len(eligible), func(i int) {
		callCtx, cancel := context.WithTimeout(ctx, gcBarrierTaskTimeout)
		defer cancel()
		target, need, err := d.readTaskSnapshot(callCtx, eligible[i])
		if err != nil {
			if ctx.Err() == nil {
				d.param.Logger.Warn("read query snapshot metadata failed", zap.Int64("task-id", eligible[i]), zap.Error(err))
			}
			return
		}
		if need {
			results[i] = target
		}
	})

	targets := make([]querySnapshotTarget, 0, len(results))
	for _, target := range results {
		if target.readTS != 0 {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		return nil
	}

	slices.SortFunc(targets, func(a, b querySnapshotTarget) int {
		if c := cmp.Compare(a.keyspace, b.keyspace); c != 0 {
			return c
		}
		return cmp.Compare(a.readTS, b.readTS)
	})
	targets = slices.CompactFunc(targets, func(a, b querySnapshotTarget) bool {
		return a.keyspace == b.keyspace && a.readTS == b.readTS
	})

	groups := make([][]querySnapshotTarget, 0, len(targets))
	for start := 0; start < len(targets); {
		end := start + 1
		for end < len(targets) && targets[end].keyspace == targets[start].keyspace {
			end++
		}
		groups = append(groups, targets[start:end])
		start = end
	}
	return groups
}

func (d *gcBarrierDaemon) renewKeyspace(ctx context.Context, group []querySnapshotTarget) {
	for _, target := range group {
		if ctx.Err() != nil {
			return
		}
		callCtx, cancel := context.WithTimeout(ctx, gcBarrierTaskTimeout)
		err := d.setGCBarrier(callCtx, target.keyspace, target.readTS)
		cancel()
		if err == nil {
			return
		}
		if ctx.Err() == nil {
			d.param.Logger.Warn("keep query snapshot failed",
				zap.String("keyspace", target.keyspace),
				zap.Int64("task-id", target.taskID),
				zap.Uint64("read-ts", target.readTS),
				zap.Error(err))
		}
	}
}

func runBounded(ctx context.Context, n int, fn func(i int)) {
	ch := make(chan int, n)
	for i := range n {
		ch <- i
	}
	close(ch)

	var wg tidbutil.WaitGroupWrapper
	for range min(gcBarrierConcurrency, n) {
		wg.Run(func() {
			for i := range ch {
				if ctx.Err() != nil {
					return
				}
				fn(i)
			}
		})
	}
	wg.Wait()
}

func (d *gcBarrierDaemon) readTaskSnapshot(ctx context.Context, taskID int64) (querySnapshotTarget, bool, error) {
	task, err := d.param.TaskManager.GetTaskByID(ctx, taskID)
	if errors.ErrorEqual(err, storage.ErrTaskNotFound) {
		return querySnapshotTarget{}, false, nil
	}
	if err != nil {
		return querySnapshotTarget{}, false, err
	}
	if task.IsDone() || !d.needKeep(&task.TaskBase) {
		return querySnapshotTarget{}, false, nil
	}
	readTS, need, err := taskNeedKeepGC(task)
	if err != nil || !need {
		return querySnapshotTarget{}, false, err
	}
	return querySnapshotTarget{
		keyspace: task.Keyspace,
		taskID:   task.ID,
		readTS:   readTS,
	}, true, nil
}

func (d *gcBarrierDaemon) setGCBarrier(ctx context.Context, keyspaceName string, readTS uint64) error {
	s, ok := d.param.Store.(kv.StorageWithPD)
	if !ok || s.GetPDClient() == nil {
		return errors.New("GC barrier requires a storage with PD")
	}
	pdCli := s.GetPDClient()
	var ksID uint32
	if keyspaceName == "" || keyspaceName == d.param.Store.GetKeyspace() {
		ksID = uint32(d.param.Store.GetCodec().GetKeyspaceID())
	} else if cached, ok := d.ksIDs.Load(keyspaceName); ok {
		ksID = cached.(uint32)
	} else {
		meta, err := pdCli.LoadKeyspace(ctx, keyspaceName)
		if err != nil {
			return errors.Trace(err)
		}
		ksID = meta.GetId()
		d.ksIDs.Store(keyspaceName, ksID)
	}
	_, err := pdCli.GetGCStatesClient(ksID).SetGCBarrier(ctx, gcBarrierID(readTS), readTS, gcBarrierTTL)
	return errors.Trace(err)
}

func newGCBarrierDaemon(param scheduler.DaemonParam) scheduler.Daemon {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &gcBarrierDaemon{param: param}
}

func init() {
	scheduler.RegisterDaemon("import-gc-barrier", newGCBarrierDaemon)
}

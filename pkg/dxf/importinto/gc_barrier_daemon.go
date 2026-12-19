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
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"go.uber.org/zap"
)

const (
	// gcBarrierConcurrency bounds concurrent metadata fetches and per-keyspace
	// PD renewals within a round so slow calls do not starve later tasks past gcBarrierTTL.
	gcBarrierConcurrency = 8
)

var (
	// gcBarrierInterval is the cadence for renewing active query snapshot barriers
	// and also bounds the per-round metadata fetch phase below gcBarrierTTL.
	gcBarrierInterval = time.Minute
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
	// taskSnapshots caches task ID (int64) -> querySnapshotTarget
	taskSnapshots sync.Map
	// nextFetchID resumes uncached metadata scans where the previous round's budget ran out.
	nextFetchID int64
}

func isEligibleTask(task *proto.TaskBase) bool {
	return task.Type == proto.ImportInto && !task.IsDone() &&
		(task.Step == proto.StepInit || task.Step == proto.StepPrepared || task.Step == proto.ImportStepQuery)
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
		d.param.Logger.Warn("get tasks for gc barrier daemon failed", zap.Error(err))
		return
	}

	eligibleSet := make(map[int64]struct{}, len(tasks))
	known := make([]querySnapshotTarget, 0, len(tasks))
	unknown := make([]int64, 0, len(tasks))

	for _, basic := range tasks {
		if !isEligibleTask(basic) {
			continue
		}
		eligibleSet[basic.ID] = struct{}{}
		if cached, ok := d.taskSnapshots.Load(basic.ID); ok {
			target := cached.(querySnapshotTarget)
			if target.readTS != 0 {
				known = append(known, target)
			}
		} else {
			unknown = append(unknown, basic.ID)
		}
	}
	d.taskSnapshots.Range(func(k, _ any) bool {
		if _, ok := eligibleSet[k.(int64)]; !ok {
			d.taskSnapshots.Delete(k)
		}
		return true
	})

	// Renew already-known snapshots first, then fetch metadata for newly seen taskSnapshots
	// and renew their barriers.
	d.renewTargets(ctx, known)
	if len(unknown) > 0 {
		fetched := d.fetchSnapshots(ctx, unknown)
		d.renewTargets(ctx, fetched)
	}
}

func (d *gcBarrierDaemon) fetchSnapshots(ctx context.Context, unknown []int64) []querySnapshotTarget {
	slices.Sort(unknown)
	if d.nextFetchID != 0 {
		if idx, _ := slices.BinarySearch(unknown, d.nextFetchID); idx > 0 && idx < len(unknown) {
			unknown = append(unknown[idx:], unknown[:idx]...)
		}
	}

	// Bounded by gcBarrierInterval; if SYSTEM-keyspace metadata is severely degraded on takeover, deferred barrier expiry is expected.
	fetchCtx, cancel := context.WithTimeout(ctx, gcBarrierInterval)
	defer cancel()
	var nextID atomic.Int64
	results, err := mydump.ParallelProcess(ctx, unknown, gcBarrierConcurrency,
		func(_ context.Context, taskID int64) (querySnapshotTarget, error) {
			if fetchCtx.Err() != nil {
				nextID.CompareAndSwap(0, taskID)
				return querySnapshotTarget{}, nil
			}
			callCtx, cancel := context.WithTimeout(fetchCtx, gcBarrierTaskTimeout)
			defer cancel()
			target, err := d.readTaskSnapshot(callCtx, taskID)
			if err != nil {
				d.param.Logger.Warn("read query snapshot metadata failed", zap.Int64("task-id", taskID), zap.Error(err))
				return querySnapshotTarget{}, nil
			}
			if target.taskID != 0 {
				d.taskSnapshots.Store(taskID, target)
			}
			return target, nil
		})
	d.nextFetchID = nextID.Load()
	if d.nextFetchID != 0 {
		d.param.Logger.Warn("metadata fetch phase timed out, deferring remaining tasks",
			zap.Int("total", len(unknown)),
			zap.Int64("next-task-id", d.nextFetchID))
	}
	if err != nil {
		return nil
	}
	return results
}

func (d *gcBarrierDaemon) renewTargets(ctx context.Context, results []querySnapshotTarget) {
	if len(results) == 0 || ctx.Err() != nil {
		return
	}
	targets := make([]querySnapshotTarget, 0, len(results))
	for _, target := range results {
		if target.readTS != 0 {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		return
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

	_, _ = mydump.ParallelProcess(ctx, groups, gcBarrierConcurrency,
		func(ctx context.Context, group []querySnapshotTarget) (struct{}, error) {
			d.renewKeyspace(ctx, group)
			return struct{}{}, nil
		})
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

func (d *gcBarrierDaemon) readTaskSnapshot(ctx context.Context, taskID int64) (querySnapshotTarget, error) {
	task, err := d.param.TaskManager.GetTaskByID(ctx, taskID)
	if errors.ErrorEqual(err, storage.ErrTaskNotFound) {
		return querySnapshotTarget{}, nil
	}
	if err != nil {
		return querySnapshotTarget{}, err
	}
	if !isEligibleTask(&task.TaskBase) {
		return querySnapshotTarget{}, nil
	}
	var taskMeta taskinfo.TaskMeta
	if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
		return querySnapshotTarget{}, errors.Trace(err)
	}
	target := querySnapshotTarget{
		keyspace: task.Keyspace,
		taskID:   task.ID,
	}
	if taskMeta.Plan.QuerySource != nil {
		target.readTS = taskMeta.Plan.QuerySource.ReadTS
	}
	return target, nil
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

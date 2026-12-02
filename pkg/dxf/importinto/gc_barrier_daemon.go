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
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const (
	// gcBarrierTTL covers several renewal rounds and a DXF owner switch.
	gcBarrierTTL = 5 * time.Minute
	// gcBarrierInterval is the cadence for renewing active query snapshot barriers.
	gcBarrierInterval = time.Minute
	// gcBarrierTaskTimeout bounds each metadata lookup and PD RPC so one stalled
	// call cannot block a renewal worker indefinitely.
	gcBarrierTaskTimeout = 15 * time.Second
	// gcBarrierConcurrency bounds concurrent metadata fetches and per-keyspace
	// PD renewals within a round so slow calls do not starve later tasks past gcBarrierTTL.
	gcBarrierConcurrency = 8
)

type querySnapshotTarget struct {
	keyspace string
	taskID   int64
	readTS   uint64
}

// gcBarrierDaemon keeps the ReadTS of IMPORT INTO ... FROM SELECT tasks
// from GC until their query step finishes, including while tasks wait for
// resources or are paused. Barriers are not deleted; they expire within
// gcBarrierTTL once renewal stops.
type gcBarrierDaemon struct {
	param scheduler.DaemonParam
	// barrierTTL and taskTimeout override the defaults in tests when non-zero.
	barrierTTL  time.Duration
	taskTimeout time.Duration

	mu sync.Mutex
	// ksIDs caches keyspace name -> keyspace ID for this ownership term.
	ksIDs map[string]uint32
}

func (d *gcBarrierDaemon) logger() *zap.Logger {
	if d.param.Logger != nil {
		return d.param.Logger
	}
	return logutil.BgLogger()
}

func (d *gcBarrierDaemon) ttl() time.Duration {
	if d.barrierTTL > 0 {
		return d.barrierTTL
	}
	return gcBarrierTTL
}

func (d *gcBarrierDaemon) timeout() time.Duration {
	if d.taskTimeout > 0 {
		return d.taskTimeout
	}
	return gcBarrierTaskTimeout
}

// needKeep selects the steps that still read at ReadTS.
func (*gcBarrierDaemon) needKeep(task *proto.TaskBase) bool {
	return task.Step == proto.StepInit || task.Step == proto.StepPrepared || task.Step == proto.ImportStepQuery
}

// taskNeedKeepGC returns whether task reads at a ReadTS, and the ReadTS to keep
// from GC if so.
func taskNeedKeepGC(task *proto.Task) (uint64, bool, error) {
	var taskMeta taskinfo.TaskMeta
	if err := json.Unmarshal(task.Meta, &taskMeta); err != nil {
		return 0, false, errors.Trace(err)
	}
	// ReadTS is unset until the query snapshot is decided.
	query := taskMeta.Plan.QuerySource
	if query == nil || query.ReadTS == 0 {
		return 0, false, nil
	}
	return query.ReadTS, true, nil
}

// gcBarrierID returns the GC barrier ID that protects readTS.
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
			d.logger().Warn("get tasks for gc barrier daemon failed", zap.Error(err))
		}
		return
	}
	eligible := make([]int64, 0, len(tasks))
	for _, basic := range tasks {
		if basic.Type != proto.ImportInto || basic.IsDone() || !d.needKeep(basic) {
			continue
		}
		eligible = append(eligible, basic.ID)
	}
	if len(eligible) == 0 {
		return
	}

	// Group distinct ReadTS targets per keyspace. We try each keyspace's targets
	// in ascending ReadTS order and stop at the first successful renewal: in the
	// common case one PD RPC protects every newer task in that keyspace, while an
	// already-GCed minimum cannot starve newer valid snapshots.
	var (
		mu   sync.Mutex
		byKS = make(map[string]map[uint64]querySnapshotTarget)
	)
	runBounded(ctx, eligible, func(taskID int64) {
		callCtx, cancel := context.WithTimeout(ctx, d.timeout())
		defer cancel()
		target, need, err := d.readTaskSnapshot(callCtx, taskID)
		if err != nil {
			if ctx.Err() == nil {
				d.logger().Warn("read query snapshot metadata failed", zap.Int64("task-id", taskID), zap.Error(err))
			}
			return
		}
		if !need {
			return
		}
		mu.Lock()
		tsMap := byKS[target.keyspace]
		if tsMap == nil {
			tsMap = make(map[uint64]querySnapshotTarget)
			byKS[target.keyspace] = tsMap
		}
		if _, exists := tsMap[target.readTS]; !exists {
			tsMap[target.readTS] = target
		}
		mu.Unlock()
	})
	if len(byKS) == 0 || ctx.Err() != nil {
		return
	}

	ksGroups := make([][]querySnapshotTarget, 0, len(byKS))
	for _, tsMap := range byKS {
		group := make([]querySnapshotTarget, 0, len(tsMap))
		for _, target := range tsMap {
			group = append(group, target)
		}
		slices.SortFunc(group, func(a, b querySnapshotTarget) int {
			return cmp.Compare(a.readTS, b.readTS)
		})
		ksGroups = append(ksGroups, group)
	}

	runBounded(ctx, ksGroups, func(group []querySnapshotTarget) {
		for _, target := range group {
			if ctx.Err() != nil {
				return
			}
			callCtx, cancel := context.WithTimeout(ctx, d.timeout())
			err := d.setGCBarrier(callCtx, target.keyspace, target.readTS)
			cancel()
			if err == nil {
				return
			}
			if ctx.Err() == nil {
				d.logger().Warn("keep query snapshot failed",
					zap.String("keyspace", target.keyspace),
					zap.Int64("task-id", target.taskID),
					zap.Uint64("read-ts", target.readTS),
					zap.Error(err))
			}
		}
	})
}

func runBounded[T any](ctx context.Context, items []T, fn func(T)) {
	ch := make(chan T, len(items))
	for _, item := range items {
		ch <- item
	}
	close(ch)

	var wg tidbutil.WaitGroupWrapper
	for range min(gcBarrierConcurrency, len(items)) {
		wg.Run(func() {
			for item := range ch {
				if ctx.Err() != nil {
					return
				}
				fn(item)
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
	} else {
		d.mu.Lock()
		cached, ok := d.ksIDs[keyspaceName]
		d.mu.Unlock()
		if ok {
			ksID = cached
		} else {
			meta, err := pdCli.LoadKeyspace(ctx, keyspaceName)
			if err != nil {
				return errors.Trace(err)
			}
			ksID = meta.GetId()
			d.mu.Lock()
			if d.ksIDs == nil {
				d.ksIDs = make(map[string]uint32)
			}
			d.ksIDs[keyspaceName] = ksID
			d.mu.Unlock()
		}
	}
	_, err := pdCli.GetGCStatesClient(ksID).SetGCBarrier(ctx, gcBarrierID(readTS), readTS, d.ttl())
	return errors.Trace(err)
}

func newGCBarrierDaemon(param scheduler.DaemonParam) scheduler.Daemon {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &gcBarrierDaemon{
		param: param,
		ksIDs: make(map[string]uint32),
	}
}

func init() {
	scheduler.RegisterDaemon("import-gc-barrier", newGCBarrierDaemon)
}

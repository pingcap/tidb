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
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const (
	// gcBarrierTTL covers several renewal rounds and a DXF owner switch.
	gcBarrierTTL = 5 * time.Minute
	// gcBarrierInterval is the cadence for renewing active query snapshot barriers.
	gcBarrierInterval = time.Minute
	// gcBarrierTaskTimeout bounds per-task PD RPCs so a slow task cannot
	// delay subsequent tasks past gcBarrierTTL.
	gcBarrierTaskTimeout = 15 * time.Second
)

// gcBarrierDaemon keeps the ReadTS of IMPORT INTO ... FROM SELECT tasks
// from GC until their query step finishes, including while tasks wait for
// resources or are paused. Barriers are not deleted; they expire within
// gcBarrierTTL once renewal stops.
type gcBarrierDaemon struct {
	param scheduler.OwnerDaemonParam
	// ksIDs caches keyspace name -> keyspace ID for this ownership term.
	// Only accessed from Run's goroutine.
	ksIDs map[string]uint32
}

func (d *gcBarrierDaemon) logger() *zap.Logger {
	if d.param.Logger != nil {
		return d.param.Logger
	}
	return logutil.BgLogger()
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

// Run implements scheduler.OwnerDaemon.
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
	for _, basic := range tasks {
		if ctx.Err() != nil {
			return
		}
		if basic.Type != proto.ImportInto || basic.IsDone() || !d.needKeep(basic) {
			continue
		}
		if err := d.keepTask(ctx, basic.ID); err != nil && ctx.Err() == nil {
			d.logger().Warn("keep query snapshot failed", zap.Int64("task-id", basic.ID), zap.Error(err))
		}
	}
}

func (d *gcBarrierDaemon) keepTask(ctx context.Context, taskID int64) error {
	task, err := d.param.TaskManager.GetTaskByID(ctx, taskID)
	if errors.ErrorEqual(err, storage.ErrTaskNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if task.IsDone() || !d.needKeep(&task.TaskBase) {
		return nil
	}
	readTS, need, err := taskNeedKeepGC(task)
	if err != nil || !need {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, gcBarrierTaskTimeout)
	defer cancel()
	return d.setGCBarrier(ctx, task.Keyspace, readTS)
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
	} else if cached, ok := d.ksIDs[keyspaceName]; ok {
		ksID = cached
	} else {
		meta, err := pdCli.LoadKeyspace(ctx, keyspaceName)
		if err != nil {
			return errors.Trace(err)
		}
		ksID = meta.GetId()
		if d.ksIDs == nil {
			d.ksIDs = make(map[string]uint32)
		}
		d.ksIDs[keyspaceName] = ksID
	}
	_, err := pdCli.GetGCStatesClient(ksID).SetGCBarrier(ctx, gcBarrierID(readTS), readTS, gcBarrierTTL)
	return errors.Trace(err)
}

func newGCBarrierDaemon(param scheduler.OwnerDaemonParam) scheduler.OwnerDaemon {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &gcBarrierDaemon{
		param: param,
		ksIDs: make(map[string]uint32),
	}
}

func init() {
	scheduler.RegisterOwnerDaemon("import-gc-barrier", newGCBarrierDaemon)
}

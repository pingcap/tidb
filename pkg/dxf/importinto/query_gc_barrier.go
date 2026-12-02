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
	"github.com/pingcap/tidb/pkg/domain/sqlsvrapi"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfutil"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/importinto/taskinfo"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// QueryGCBarrierTTL covers several task keeper rounds and a DXF owner switch.
const QueryGCBarrierTTL = 5 * time.Minute

// QueryGCBarrierKeeper keeps the ReadTS of an IMPORT INTO ... FROM SELECT task
// from GC until its query step finishes, including while the task waits for
// resources. The barrier is not deleted; it expires within QueryGCBarrierTTL
// once the keeper stops renewing it.
type QueryGCBarrierKeeper struct{ taskMgr scheduler.TaskManager }

// NeedKeep selects the steps that still read at ReadTS.
func (QueryGCBarrierKeeper) NeedKeep(task *proto.TaskBase) bool {
	return task.Step == proto.StepInit || task.Step == proto.ImportStepQuery
}

// KeepTask renews the snapshot barrier, acquiring a runtime only when needed.
func (QueryGCBarrierKeeper) KeepTask(
	ctx context.Context, task *proto.Task, acquireRuntime func() (sqlsvrapi.Runtime, func(), error),
) error {
	readTS, need, err := taskNeedKeepGC(task)
	if err != nil || !need {
		return err
	}
	taskRuntime, release, err := acquireRuntime()
	if err != nil {
		return err
	}
	defer release()
	return gcutil.SetGCBarrier(ctx, taskRuntime.Store(), QueryGCBarrierID(readTS), readTS, QueryGCBarrierTTL)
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

// QueryGCBarrierID returns the GC barrier ID that protects readTS.
func QueryGCBarrierID(readTS uint64) string {
	return fmt.Sprintf("import-into-query-%d", readTS)
}

// Run implements scheduler.OwnerWorker.
func (k *QueryGCBarrierKeeper) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		if err := k.runOnce(ctx); err != nil && ctx.Err() == nil {
			logutil.BgLogger().Warn("get tasks for query keeper failed", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (k *QueryGCBarrierKeeper) runOnce(ctx context.Context) error {
	tasks, err := k.taskMgr.GetAllTasks(ctx)
	if err != nil {
		return err
	}
	for _, basic := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if basic.Type != proto.ImportInto || basic.IsDone() || !k.NeedKeep(basic) {
			continue
		}
		if err := k.keepTask(ctx, basic.ID); err != nil && ctx.Err() == nil {
			logutil.BgLogger().Warn("keep query snapshot failed", zap.Int64("task-id", basic.ID), zap.Error(err))
		}
	}
	return nil
}

func (k *QueryGCBarrierKeeper) keepTask(ctx context.Context, taskID int64) error {
	task, err := k.taskMgr.GetTaskByID(ctx, taskID)
	if errors.ErrorEqual(err, storage.ErrTaskNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return k.KeepTask(ctx, task, func() (sqlsvrapi.Runtime, func(), error) {
		return dxfutil.AcquireTaskRuntime(k.taskMgr, task.Keyspace, dxfutil.GenHolderID("keeper", task.ID))
	})
}

func init() {
	scheduler.RegisterOwnerWorker("query-gc-keeper", func(param scheduler.OwnerWorkerParam) scheduler.OwnerWorker {
		return &QueryGCBarrierKeeper{taskMgr: param.TaskManager}
	})
}

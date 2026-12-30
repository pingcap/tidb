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

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/importinto/conflictpath"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort/orphandata"
)

type orphanDataActiveProducerChecker struct {
	taskMgr TaskManager
}

func (c orphanDataActiveProducerChecker) HasActiveProducers(ctx context.Context) (bool, error) {
	tasks, err := c.taskMgr.GetAllTasks(ctx)
	if err != nil {
		return false, err
	}
	// Auto-analyze tasks write no global-sort data, but they run almost all the time. Any other
	// type counts, so that a new type that writes such data cannot lose it.
	for _, task := range tasks {
		if task.Type != proto.AutoAnalyze {
			return true, nil
		}
	}
	return false, nil
}

type orphanDataDaemon struct {
	param DaemonParam
}

func (d *orphanDataDaemon) Run(ctx context.Context) {
	cleaner := orphandata.NewCleaner(orphandata.Config{
		ActiveProducerChecker: orphanDataActiveProducerChecker{taskMgr: d.param.TaskManager},
		GetStorageURI:         func() string { return handle.GetCloudStorageURI(ctx, d.param.Store) },
		Logger:                d.param.Logger,
		RetainedPrefixes:      []string{conflictpath.StoragePrefix},
	})
	// Stop publishing this owner's last measurement when ownership ends.
	defer cleaner.Reset()
	RunPeriodic(ctx, DefaultCleanUpInterval, cleaner.Trigger)
}

func newOrphanDataDaemon(param DaemonParam) Daemon {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &orphanDataDaemon{param: param}
}

func init() {
	RegisterDaemon("orphan-data-cleaner", newOrphanDataDaemon)
}

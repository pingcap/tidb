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
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/importinto/conflictpath"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort/orphandata"
	"github.com/pingcap/tidb/pkg/util/logutil"
)

type orphanDataActiveProducerChecker struct {
	taskMgr TaskManager
}

func (c orphanDataActiveProducerChecker) HasActiveProducers(ctx context.Context) (bool, error) {
	summary, err := c.taskMgr.GetActiveTaskCountsByKeyspace(ctx)
	if err != nil {
		return false, err
	}
	return summary.Total > 0, nil
}

type orphanDataWorker struct {
	param OwnerWorkerParam
}

func (w *orphanDataWorker) Run(ctx context.Context) {
	cleaner := orphandata.NewCleaner(orphandata.Config{
		ActiveProducerChecker: orphanDataActiveProducerChecker{taskMgr: w.param.TaskManager},
		GetStorageURI:         func() string { return handle.GetCloudStorageURI(ctx, w.param.Store) },
		Logger:                logutil.ErrVerboseLogger(),
		RetainedPrefixes:      []string{conflictpath.StoragePrefix},
	})
	// Stop publishing this owner's last measurement when ownership ends.
	defer cleaner.Reset()
	cleaner.Trigger(ctx)
	ticker := time.NewTicker(DefaultCleanUpInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleaner.Trigger(ctx)
		}
	}
}

func newOrphanDataWorker(param OwnerWorkerParam) OwnerWorker {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &orphanDataWorker{param: param}
}

func init() {
	RegisterOwnerWorker("orphan-data-cleaner", newOrphanDataWorker)
}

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
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const expiredFileCleanInterval = 3 * time.Hour

type expiredFileDaemon struct {
	param scheduler.OwnerDaemonParam
}

func (d *expiredFileDaemon) logger() *zap.Logger {
	if d.param.Logger != nil {
		return d.param.Logger
	}
	return logutil.BgLogger()
}

func (d *expiredFileDaemon) Run(ctx context.Context) {
	d.clean(ctx)
	ticker := time.NewTicker(expiredFileCleanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.clean(ctx)
		}
	}
}

func (d *expiredFileDaemon) clean(ctx context.Context) {
	if err := d.runOnce(ctx); err != nil && ctx.Err() == nil {
		d.logger().Warn("expired file cleanup failed", zap.Error(err))
	}
}

func (d *expiredFileDaemon) runOnce(ctx context.Context) error {
	uri := handle.GetCloudStorageURI(ctx, d.param.Store)
	if uri == "" {
		return nil
	}
	err := (&ImportCleaner{}).CleanExpiredFiles(ctx, d.param.TaskManager, uri)
	if err != nil && ctx.Err() == nil {
		dxfmetric.ScheduleEventCounter.WithLabelValues("-", dxfmetric.EventExpiredFileCleanupFailed).Inc()
	}
	return err
}

func newExpiredFileDaemon(param scheduler.OwnerDaemonParam) scheduler.OwnerDaemon {
	if !kerneltype.IsNextGen() {
		return nil
	}
	return &expiredFileDaemon{param: param}
}

func init() {
	scheduler.RegisterOwnerDaemon("expired-file-cleaner", newExpiredFileDaemon)
}

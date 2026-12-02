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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/mock"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestOrphanDataDaemon(t *testing.T) {
	daemon := newOrphanDataDaemon(OwnerDaemonParam{})
	if kerneltype.IsNextGen() {
		require.NotNil(t, daemon)
	} else {
		require.Nil(t, daemon)
	}

	isolateOwnerDaemons(t)
	originalURI := vardef.CloudStorageURI.Load()
	vardef.CloudStorageURI.Store("s3://bucket")
	t.Cleanup(func() { vardef.CloudStorageURI.Store(originalURI) })
	t.Cleanup(func() { metrics.GlobalSortOrphanDataSize.Reset() })
	taskMgr := mock.NewMockTaskManager(gomock.NewController(t))
	started := make(chan struct{})
	taskMgr.EXPECT().GetActiveTaskCountsByKeyspace(gomock.Any()).DoAndReturn(func(context.Context) (*storage.ActiveTaskSummary, error) {
		close(started)
		// Tasks awaiting normal cleanup must prevent orphan deletion too.
		return &storage.ActiveTaskSummary{Total: 1}, nil
	})
	RegisterOwnerDaemon("orphan-data-cleaner", func(param OwnerDaemonParam) OwnerDaemon {
		return &orphanDataDaemon{param: param}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	mgr := NewManager(ctx, nil, taskMgr, "1", proto.NodeResourceForTest)
	metrics.GlobalSortOrphanDataSize.WithLabelValues().Set(42)
	mgr.startOwnerDaemons()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("orphan data daemon did not run immediately")
	}
	cancel()
	waitManagerLoops(t, mgr)
	mgr.Stop()
	require.Zero(t, testutil.CollectAndCount(metrics.GlobalSortOrphanDataSize, "tidb_global_sort_orphan_data_size_bytes"))
}

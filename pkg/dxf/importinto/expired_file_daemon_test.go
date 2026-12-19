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
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/dxf/framework/dxfmetric"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestExpiredFileDaemon(t *testing.T) {
	original := vardef.CloudStorageURI.Load()
	t.Cleanup(func() { vardef.CloudStorageURI.Store(original) })
	daemon := newExpiredFileDaemon(scheduler.DaemonParam{Logger: zap.NewNop()})
	if kerneltype.IsNextGen() {
		require.NotNil(t, daemon)
	} else {
		require.Nil(t, daemon)
	}
	expired := &expiredFileDaemon{param: scheduler.DaemonParam{Logger: zap.NewNop()}}
	vardef.CloudStorageURI.Store("")
	require.NoError(t, expired.runOnce(context.Background()))
	vardef.CloudStorageURI.Store("unsupported://sort")
	counter := dxfmetric.ScheduleEventCounter.WithLabelValues("-", dxfmetric.EventExpiredFileCleanupFailed)
	before := testutil.ToFloat64(counter)
	require.Error(t, expired.runOnce(context.Background()))
	require.Equal(t, before+1, testutil.ToFloat64(counter))
}

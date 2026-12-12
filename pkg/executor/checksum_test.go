// Copyright 2024 PingCAP, Inc.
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

package executor_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type checksumRPCRecorder struct {
	tikv.Client
	mu        sync.Mutex
	maxExecMs []uint64
}

func (c *checksumRPCRecorder) SendRequest(
	ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration,
) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdCop {
		if copReq, ok := req.Req.(*coprocessor.Request); ok && copReq.Tp == kv.ReqTypeChecksum {
			c.mu.Lock()
			c.maxExecMs = append(c.maxExecMs, req.Context.GetMaxExecutionDurationMs())
			c.mu.Unlock()
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func (c *checksumRPCRecorder) takeMaxExecMs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.maxExecMs
	c.maxExecMs = nil
	return out
}

func TestChecksum(t *testing.T) {
	recorder := &checksumRPCRecorder{}
	store := testkit.CreateMockStore(t, mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
		recorder.Client = c
		return recorder
	}))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec(`
		CREATE TABLE t (
			c1 INT PRIMARY KEY,
			c2 INT,
			INDEX idx(c2)
		) PARTITION BY RANGE(c1) (
			PARTITION p0 VALUES LESS THAN (10),
			PARTITION p1 VALUES LESS THAN MAXVALUE
		);`)
	// for unistore, each checksum request will return
	// Checksum: 1, TotalKvs: 1, TotalBytes: 1,
	// see cophandler.handleCopChecksumRequest
	// here we only check 2 (index) * 3 (partition) requests are sent
	defaultTimeoutMs := uint64(config.GetGlobalConfig().TiKVClient.CoprReqTimeout / time.Millisecond)
	tk.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	plainExecMs := recorder.takeMaxExecMs()
	require.Len(t, plainExecMs, 6)
	for _, ms := range plainExecMs {
		require.Equal(t, defaultTimeoutMs, ms)
	}

	ctx := context.Background()
	require.NoError(t, infosync.SetPDScheduleConfig(ctx, map[string]any{
		"max-affinity-merge-region-size": float64(1024),
	}))
	t.Cleanup(func() {
		_ = infosync.SetPDScheduleConfig(ctx, map[string]any{
			"max-affinity-merge-region-size": nil,
		})
	})
	require.Equal(t, uint64(1034000), executor.AffinityChecksumReadTimeoutMs(ctx))

	tk.MustExec(`
		CREATE TABLE t_affinity (
			c1 INT PRIMARY KEY,
			c2 INT,
			INDEX idx(c2)
		) AFFINITY = 'table';`)
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1034000, 1034000}, recorder.takeMaxExecMs())

	// Short hedging @@tikv_client_read_timeout (<= copr-req-timeout) must not
	// override the affinity-derived deadline or replace the default on plain tables.
	tk.MustExec("SET @@tikv_client_read_timeout = 500")
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1034000, 1034000}, recorder.takeMaxExecMs())
	tk.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	for _, ms := range recorder.takeMaxExecMs() {
		require.Equal(t, defaultTimeoutMs, ms)
	}

	// Extended @@tikv_client_read_timeout (> copr-req-timeout) wins end-to-end.
	tk.MustExec("SET @@tikv_client_read_timeout = 180000")
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{180000, 180000}, recorder.takeMaxExecMs())
}

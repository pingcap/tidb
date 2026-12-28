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
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/verification"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"go.uber.org/zap"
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

	// Partition affinity with a secondary index: table plus index, for the
	// logical table and each partition. Every request carries the derived budget.
	tk.MustExec(`
		CREATE TABLE t_affinity_part (
			c1 INT PRIMARY KEY,
			c2 INT,
			INDEX idx(c2)
		) AFFINITY = 'partition' PARTITION BY RANGE(c1) (
			PARTITION p0 VALUES LESS THAN (10),
			PARTITION p1 VALUES LESS THAN MAXVALUE
		);`)
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity_part").Check(testkit.Rows("test t_affinity_part 0 6 6"))
	partExecMs := recorder.takeMaxExecMs()
	require.Len(t, partExecMs, 6)
	for _, ms := range partExecMs {
		require.Equal(t, uint64(1034000), ms)
	}

	// Short hedging @@tikv_client_read_timeout (<= copr-req-timeout) must not
	// override the affinity-derived deadline or replace the default on plain tables.
	tk.MustExec("SET @@tikv_client_read_timeout = 500")
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1034000, 1034000}, recorder.takeMaxExecMs())
	tk.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	for _, ms := range recorder.takeMaxExecMs() {
		require.Equal(t, defaultTimeoutMs, ms)
	}

	// Explicit 180000 is below the derived 1034000 budget: plain tables widen
	// to 180000, affinity tables stay on the derived budget.
	tk.MustExec("SET @@tikv_client_read_timeout = 180000")
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1034000, 1034000}, recorder.takeMaxExecMs())
	tk.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	plainExtended := recorder.takeMaxExecMs()
	require.Len(t, plainExtended, 6)
	for _, ms := range plainExtended {
		require.Equal(t, uint64(180000), ms)
	}

	// Explicit 1200000 is above the derived budget, so both tables use it.
	tk.MustExec("SET @@tikv_client_read_timeout = 1200000")
	tk.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1200000, 1200000}, recorder.takeMaxExecMs())
	tk.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	for _, ms := range recorder.takeMaxExecMs() {
		require.Equal(t, uint64(1200000), ms)
	}

	// A new connection inherits GLOBAL 61000, which is above copr-req-timeout.
	// Affinity checksum still uses the derived budget and must not tighten to 61000.
	require.Less(t, defaultTimeoutMs, uint64(61000))
	tk.MustExec("SET GLOBAL tikv_client_read_timeout = 61000")
	t.Cleanup(func() {
		tk.MustExec("SET GLOBAL tikv_client_read_timeout = 0")
	})
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("USE test")
	tk2.MustQuery("SELECT @@tikv_client_read_timeout").Check(testkit.Rows("61000"))
	tk2.MustQuery("ADMIN CHECKSUM TABLE t_affinity").Check(testkit.Rows("test t_affinity 0 2 2"))
	require.Equal(t, []uint64{1034000, 1034000}, recorder.takeMaxExecMs())
	tk2.MustQuery("ADMIN CHECKSUM TABLE t").Check(testkit.Rows("test t 0 6 6"))
	inheritedPlain := recorder.takeMaxExecMs()
	require.Len(t, inheritedPlain, 6)
	for _, ms := range inheritedPlain {
		require.Equal(t, uint64(61000), ms)
	}
}

// TestImportFromSelectAffinityChecksumReadTimeout locks the classic
// IMPORT INTO ... FROM SELECT post-check. The internal session must keep the
// caller's widened timeout, and an affinity table still takes the larger of
// that value and the PD-derived budget.
func TestImportFromSelectAffinityChecksumReadTimeout(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("classic IMPORT INTO FROM SELECT owns the internal checksum session")
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.TempDir = t.TempDir() })

	recorder := &checksumRPCRecorder{}
	store := testkit.CreateMockStore(t, mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
		recorder.Client = c
		return recorder
	}))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("USE test")
	tk.MustExec("CREATE TABLE src (a INT)")
	tk.MustExec("INSERT INTO src VALUES (1)")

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

	tk.MustExec("SET GLOBAL tikv_client_read_timeout = 61000")
	t.Cleanup(func() {
		tk.MustExec("SET GLOBAL tikv_client_read_timeout = 0")
	})

	// importFromSelect's first SQL loads GLOBAL variables. Run the real
	// PostProcess checksum on that internal session, then stop before ingest.
	// Unistore answers each checksum request with checksum 1, kvs 1, bytes 1.
	// This table's primary key and secondary index are two requests, so the
	// merged local total is checksum 0, kvs 2, bytes 2.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/importFromSelectAfterSessionSetup", func(ctx context.Context, se sessionctx.Context, plan *importer.Plan) {
		local := verification.NewKVGroupChecksumForAdd()
		local.AddRawGroup(verification.DataKVGroupID, 2, 2, 0)
		require.NoError(t, importer.PostProcess(ctx, se, nil, plan, local, zap.NewNop()))
	})
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockImportFromSelectSetupErr", "return(true)")

	createDst := func(name string) {
		t.Helper()
		tk.MustExec(`CREATE TABLE ` + name + ` (
			a INT PRIMARY KEY,
			b INT,
			INDEX idx(b)
		) AFFINITY = 'table'`)
	}
	importInto := func(se *testkit.TestKit, table string) []uint64 {
		t.Helper()
		err := se.ExecToErr("IMPORT INTO " + table + " FROM SELECT a, a FROM src WITH thread = 1, disable_precheck")
		require.ErrorContains(t, err, "mock import from select setup error")
		got := recorder.takeMaxExecMs()
		require.NotEmpty(t, got)
		return got
	}

	// GLOBAL 61000 and no session override: the affinity checksum uses the
	// derived budget, not 61000.
	createDst("dst_global")
	tkGlobal := testkit.NewTestKit(t, store)
	tkGlobal.MustExec("USE test")
	tkGlobal.MustQuery("SELECT @@tikv_client_read_timeout").Check(testkit.Rows("61000"))
	for _, ms := range importInto(tkGlobal, "dst_global") {
		require.Equal(t, uint64(1034000), ms)
	}

	// The submitter's session timeout is above the derived budget, so the
	// internal checksum session must put 1200000 on the wire.
	createDst("dst_session")
	tkSession := testkit.NewTestKit(t, store)
	tkSession.MustExec("USE test")
	tkSession.MustExec("SET @@SESSION.tikv_client_read_timeout = 1200000")
	for _, ms := range importInto(tkSession, "dst_session") {
		require.Equal(t, uint64(1200000), ms)
	}
}

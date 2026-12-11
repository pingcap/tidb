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

package executor

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestAffinityChecksumReadTimeoutMs(t *testing.T) {
	ctx := context.Background()
	_ = infosync.SetPDScheduleConfig(ctx, map[string]any{
		"max-affinity-merge-region-size": nil,
	})

	// Uninitialized infosync or fetch failure falls back to the PD default
	// (256 MiB): PD's split gate is (256 + 10) * 4 MiB, at 4 MiB/s -> 266s.
	require.Equal(t, uint64(266000), AffinityChecksumReadTimeoutMs(ctx))
	require.Equal(t, uint64(266000), affinityChecksumReadTimeoutMsFromPDSchedule(ctx, nil, errors.New("pd unavailable")))
	require.Equal(t, uint64(266000), affinityChecksumReadTimeoutMsFromPDSchedule(ctx, map[string]any{}, nil))

	// A raised PD configuration (arriving as JSON float64 over HTTP) scales the
	// budget: (1024 + 10) * 4 MiB at 4 MiB/s -> 1034s.
	require.Equal(t, uint64(1034000), affinityChecksumReadTimeoutMsFromPDSchedule(
		ctx, map[string]any{"max-affinity-merge-region-size": float64(1024)}, nil))

	// A zero PD value disables new affinity merge/split suppression in PD, but
	// existing enlarged regions can remain until split, so keep the 256 MiB
	// fallback defensively.
	require.Equal(t, uint64(266000), affinityChecksumReadTimeoutMsFromPDSchedule(
		ctx, map[string]any{"max-affinity-merge-region-size": float64(0)}, nil))

	// A PD value beyond the accepted bound (including float64 from JSON) is
	// clamped instead of overflowing or dropping back to 256 MiB.
	clampedMs := uint64(maxAffinityMergeRegionSizeMiBUpperBound+affinityRegionSizeBufferMB) * 1000
	require.Equal(t, clampedMs, affinityChecksumReadTimeoutMsFromPDSchedule(
		ctx, map[string]any{"max-affinity-merge-region-size": float64(maxAffinityMergeRegionSizeMiBUpperBound) * 2}, nil))

	// The derived budget never goes below a positive global copr-req-timeout,
	// and ignores non-positive values without unsigned wraparound.
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.CoprReqTimeout = 300 * time.Second
	})
	require.Equal(t, uint64(300000), affinityChecksumReadTimeoutMsFromPDSchedule(ctx, nil, errors.New("pd unavailable")))

	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.CoprReqTimeout = -time.Second
	})
	require.Equal(t, uint64(266000), affinityChecksumReadTimeoutMsFromPDSchedule(ctx, nil, errors.New("pd unavailable")))
}

func TestMaxAffinityMergeRegionSizeFromAny(t *testing.T) {
	cases := []struct {
		name string
		raw  any
		want uint64
		ok   bool
	}{
		{"float64_valid", float64(256), 256, true},
		{"float64_clamped", float64(maxAffinityMergeRegionSizeMiBUpperBound) * 2, maxAffinityMergeRegionSizeMiBUpperBound, true},
		{"float64_non_integer", float64(256.5), 0, false},
		{"float64_negative", float64(-1), 0, false},
		{"float64_nan", math.NaN(), 0, false},
		{"float64_pos_inf", math.Inf(1), 0, false},
		{"float64_neg_inf", math.Inf(-1), 0, false},
		{"int_valid", int(768), 768, true},
		{"int_negative", int(-1), 0, false},
		{"int64_valid", int64(384), 384, true},
		{"int64_negative", int64(-384), 0, false},
		{"uint64_valid", uint64(512), 512, true},
		{"uint64_clamped", uint64(maxAffinityMergeRegionSizeMiBUpperBound) + 1, maxAffinityMergeRegionSizeMiBUpperBound, true},
		{"string_rejected", "128", 0, false},
		{"nil_rejected", nil, 0, false},
	}
	for _, c := range cases {
		got, ok := maxAffinityMergeRegionSizeFromAny(c.raw)
		require.Equal(t, c.ok, ok, c.name)
		if c.ok {
			require.Equal(t, c.want, got, c.name)
		}
	}
}

func TestChecksumTiKVClientReadTimeout(t *testing.T) {
	sessVars := variable.NewSessionVars(nil)
	affinityTable := &model.TableInfo{
		ID:       10,
		Affinity: &model.TableAffinityInfo{Level: "table"},
		Indices: []*model.IndexInfo{
			{ID: 1, State: model.StatePublic},
			{ID: 2, State: model.StateWriteOnly},
		},
	}
	plainTable := &model.TableInfo{ID: 20}

	// An extended @@tikv_client_read_timeout (> copr-req-timeout) wins over
	// everything, including the affinity-derived deadline and plain tables.
	sessVars.TiKVClientReadTimeout = 300000
	require.Equal(t, uint64(300000), checksumTiKVClientReadTimeout(sessVars, affinityTable, 999))
	require.Equal(t, uint64(300000), checksumTiKVClientReadTimeout(sessVars, plainTable, 999))

	// Short OLTP hedging timeouts (<= copr-req-timeout, often configured at
	// GLOBAL scope) are ignored: affinity tables keep the derived deadline
	// instead of falling back to 60s on rebuild, and plain tables keep 0.
	coprReqTimeoutMs := uint64(config.GetGlobalConfig().TiKVClient.CoprReqTimeout / time.Millisecond)
	for _, shortTimeout := range []uint64{500, coprReqTimeoutMs} {
		sessVars.TiKVClientReadTimeout = shortTimeout
		require.Equal(t, uint64(0), checksumTiKVClientReadTimeout(sessVars, plainTable, 266000))
		require.Equal(t, uint64(266000), checksumTiKVClientReadTimeout(sessVars, affinityTable, 266000))
	}

	// With the variable unset, non-affinity tables keep the global default (0),
	// and affinity tables use the derived deadline.
	sessVars.TiKVClientReadTimeout = 0
	require.Equal(t, uint64(0), checksumTiKVClientReadTimeout(sessVars, plainTable, 999))
	require.Equal(t, uint64(999), checksumTiKVClientReadTimeout(sessVars, affinityTable, 999))

	// Verify ChecksumTableExec.buildTasks wires the deadline onto both table
	// and public index requests for affinity tables while leaving plain tables
	// at 0, ignores short hedging timeouts (<= copr-req-timeout), and honors an
	// extended session timeout (> copr-req-timeout) across all tasks.
	ctx := context.Background()
	_ = infosync.SetPDScheduleConfig(ctx, map[string]any{
		"max-affinity-merge-region-size": nil,
	})
	mctx := mock.NewContext()
	e := &ChecksumTableExec{
		BaseExecutor: exec.NewBaseExecutor(mctx, nil, 0),
		tables: map[int64]*checksumContext{
			affinityTable.ID: newChecksumContext(&model.DBInfo{}, affinityTable, 1),
			plainTable.ID:    newChecksumContext(&model.DBInfo{}, plainTable, 1),
		},
	}
	for _, unsetOrShort := range []uint64{0, 500, coprReqTimeoutMs} {
		mctx.GetSessionVars().TiKVClientReadTimeout = unsetOrShort
		tasks, err := e.buildTasks(ctx)
		require.NoError(t, err)
		require.Len(t, tasks, 3) // affinity (table + 1 public idx) + plain (table)
		for _, task := range tasks {
			if task.tableID == affinityTable.ID {
				require.Equal(t, uint64(266000), task.request.TiKVClientReadTimeout)
			} else {
				require.Equal(t, uint64(0), task.request.TiKVClientReadTimeout)
			}
		}
	}

	mctx.GetSessionVars().TiKVClientReadTimeout = 180000
	tasks, err := e.buildTasks(ctx)
	require.NoError(t, err)
	for _, task := range tasks {
		require.Equal(t, uint64(180000), task.request.TiKVClientReadTimeout)
	}

	// Non-positive global copr-req-timeout lets any positive session value win.
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.CoprReqTimeout = 0
	})
	sessVars.TiKVClientReadTimeout = 500
	require.Equal(t, uint64(500), checksumTiKVClientReadTimeout(sessVars, affinityTable, 266000))
	require.Equal(t, uint64(500), checksumTiKVClientReadTimeout(sessVars, plainTable, 266000))
}

// blockingChecksumResponse blocks in Next until its context is cancelled,
// matching how an in-flight checksum stream blocks inside res.NextRaw(ctx).
type blockingChecksumResponse struct {
	entered chan struct{}
}

func (r *blockingChecksumResponse) Next(ctx context.Context) (kv.ResultSubset, error) {
	close(r.entered)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*blockingChecksumResponse) Close() error { return nil }

type blockingChecksumClient struct {
	kv.Client
	resp *blockingChecksumResponse
}

func (c *blockingChecksumClient) Send(
	context.Context, *kv.Request, any, *kv.ClientSendOption,
) kv.Response {
	return c.resp
}

// checksumMockCtx overrides GetClient on a mock session context.
type checksumMockCtx struct {
	*mock.Context
	cli kv.Client
}

func (c *checksumMockCtx) GetClient() kv.Client { return c.cli }

func TestChecksumRequestCancellable(t *testing.T) {
	mctx := &checksumMockCtx{Context: mock.NewContext()}
	require.NoError(t, mctx.GetSessionVars().SetSystemVar("tidb_checksum_table_concurrency", "1"))
	resp := &blockingChecksumResponse{entered: make(chan struct{})}
	mctx.cli = &blockingChecksumClient{resp: resp}
	tbl := &model.TableInfo{ID: 1}
	e := &ChecksumTableExec{
		BaseExecutor: exec.NewBaseExecutor(mctx, nil, 0),
		tables: map[int64]*checksumContext{
			tbl.ID: newChecksumContext(&model.DBInfo{}, tbl, 1),
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- e.Open(ctx)
	}()

	// Wait until Open -> checksumWorker -> handleChecksumRequest -> NextRaw is
	// blocked on the response stream, then cancel the statement context.
	select {
	case <-resp.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("checksum request never entered NextRaw")
	}
	cancel()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("ChecksumTableExec.Open did not exit after cancellation")
	}
}

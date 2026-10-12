// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

package export

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/br/pkg/utils"
	tcontext "github.com/pingcap/tidb/dumpling/context"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
)

// dumplingSafePointClient implements just the PD calls used by keeper startup
// and cleanup. Unexpected PD methods use the nil embedded client and fail fast.
type dumplingSafePointClient struct {
	pd.Client
	updateServiceSafePoint   func(context.Context, string, int64, uint64) (uint64, error)
	updateServiceSafePointV2 func(context.Context, uint32, string, int64, uint64) (uint64, error)
}

func (*dumplingSafePointClient) UpdateGCSafePoint(context.Context, uint64) (uint64, error) {
	return 0, nil
}

func (c *dumplingSafePointClient) UpdateServiceGCSafePoint(ctx context.Context, id string, ttl int64, ts uint64) (uint64, error) {
	return c.updateServiceSafePoint(ctx, id, ttl, ts)
}

// LoadKeyspace supplies metadata selecting the real v2 routing branch.
func (*dumplingSafePointClient) LoadKeyspace(_ context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	return &keyspacepb.KeyspaceMeta{
		Id:   1,
		Name: name,
		Config: map[string]string{
			keyspace.KeyspaceMetaConfigGCManagementType: keyspace.KeyspaceMetaConfigGCManagementTypeKeyspaceLevelGC,
		},
	}, nil
}

// UpdateServiceSafePointV2 forwards v2 cleanup to the protocol-specific assertion.
func (c *dumplingSafePointClient) UpdateServiceSafePointV2(ctx context.Context, keyspaceID uint32, id string, ttl int64, ts uint64) (uint64, error) {
	return c.updateServiceSafePointV2(ctx, keyspaceID, id, ttl, ts)
}

func TestDumplingRemoveServiceSafepoint(t *testing.T) {
	// Cover nil PD and missing registration independently: cleanup must cancel
	// the keeper context in both cases and must not issue any PD RPC.
	for _, tc := range []struct {
		name   string
		client pd.Client
	}{
		{name: "no PD client"},
		{name: "no registered safepoint", client: &dumplingSafePointClient{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &Dumper{tctx: tcontext.Background(), tidbPDClientForGC: tc.client}
			ctx, cancel := d.GetContext()
			defer cancel()
			require.NotPanics(t, func() { d.RemoveServiceSafepoint(cancel) })
			require.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}

	// An interrupted dump must still remove its registration using negative TTL,
	// a live cleanup context, and a deadline. A failed RPC retains the record.
	for _, cleanupErr := range []error{nil, errors.New("PD unavailable")} {
		name := "canceled dump"
		if cleanupErr != nil {
			name = "cleanup RPC failure"
		}
		t.Run(name, func(t *testing.T) {
			originalConfig := config.GetGlobalConfig()
			config.UpdateGlobal(func(c *config.Config) { c.KeyspaceName = "" })
			t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })
			tctx, cancelDump := tcontext.Background().WithCancel()
			defer cancelDump()
			keeperCtx, cancelKeeper := context.WithCancel(tctx)
			defer cancelKeeper()
			sp := utils.ServiceSafePoint{ID: "dumpling-test", TTL: 600, ServiceSafePointTS: 100}
			calls := 0
			client := &dumplingSafePointClient{
				updateServiceSafePoint: func(ctx context.Context, id string, ttl int64, ts uint64) (uint64, error) {
					calls++
					require.ErrorIs(t, keeperCtx.Err(), context.Canceled)
					require.NoError(t, ctx.Err())
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					require.WithinDuration(t, time.Now().Add(serviceSafePointCleanupTimeout), deadline, time.Second)
					require.Equal(t, sp.ID, id)
					require.Negative(t, ttl)
					require.Equal(t, sp.ServiceSafePointTS-1, ts)
					return 0, cleanupErr
				},
			}
			d := &Dumper{tctx: tctx, tidbPDClientForGC: client, serviceSafePoint: sp}
			cancelDump()
			d.RemoveServiceSafepoint(cancelKeeper)
			require.Equal(t, 1, calls)
			if cleanupErr == nil {
				require.Empty(t, d.serviceSafePoint.ID)
			} else {
				require.Equal(t, sp, d.serviceSafePoint)
			}
		})
	}
}

func TestDumplingServiceSafepointRegistration(t *testing.T) {
	// Start the real keeper with a fake PD client, then clean up. Only an
	// acknowledged registration may be recorded or produce a deletion RPC.
	originalConfig := config.GetGlobalConfig()
	config.UpdateGlobal(func(c *config.Config) { c.KeyspaceName = "" })
	t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })
	for _, registerErr := range []error{nil, errors.New("registration failed")} {
		name := "successful registration"
		if registerErr != nil {
			name = "failed registration"
		}
		t.Run(name, func(t *testing.T) {
			tctx := tcontext.Background()
			ctx, cancel := context.WithCancel(tctx)
			defer cancel()
			var ttls []int64
			client := &dumplingSafePointClient{
				updateServiceSafePoint: func(_ context.Context, _ string, ttl int64, _ uint64) (uint64, error) {
					ttls = append(ttls, ttl)
					return 0, registerErr
				},
			}
			d := &Dumper{tctx: tctx, tidbPDClientForGC: client}
			err := d.updateDumplingServiceSafePoint(tctx, ctx, client, 600, 100)
			if registerErr == nil {
				require.NoError(t, err)
				require.NotEmpty(t, d.serviceSafePoint.ID)
			} else {
				require.ErrorIs(t, err, registerErr)
				require.Empty(t, d.serviceSafePoint.ID)
			}
			d.RemoveServiceSafepoint(cancel)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			if registerErr == nil {
				require.Equal(t, []int64{600, -1}, ttls)
			} else {
				require.Equal(t, []int64{600}, ttls)
			}
		})
	}
}

func TestDumplingRemoveServiceSafepointV2(t *testing.T) {
	// Select a nonempty keyspace with v2 metadata, cancel the export, and verify
	// cleanup reaches the v2 RPC with the negative TTL that explicitly deletes
	// the record in downstream PD, rather than merely expiring it with TTL zero.
	originalConfig := config.GetGlobalConfig()
	config.UpdateGlobal(func(c *config.Config) { c.KeyspaceName = "dumpling-test-v2" })
	t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })
	tctx, cancelDump := tcontext.Background().WithCancel()
	defer cancelDump()
	keeperCtx, cancelKeeper := context.WithCancel(tctx)
	defer cancelKeeper()
	sp := utils.ServiceSafePoint{ID: "dumpling-test-v2", TTL: 600, ServiceSafePointTS: 100}
	calls := 0
	client := &dumplingSafePointClient{
		updateServiceSafePointV2: func(ctx context.Context, keyspaceID uint32, id string, ttl int64, ts uint64) (uint64, error) {
			calls++
			require.ErrorIs(t, keeperCtx.Err(), context.Canceled)
			require.NoError(t, ctx.Err())
			require.Equal(t, uint32(1), keyspaceID)
			require.Equal(t, sp.ID, id)
			require.Negative(t, ttl)
			require.Equal(t, sp.ServiceSafePointTS-1, ts)
			return 0, nil
		},
	}
	d := &Dumper{tctx: tctx, tidbPDClientForGC: client, serviceSafePoint: sp}
	cancelDump()
	d.RemoveServiceSafepoint(cancelKeeper)
	require.Equal(t, 1, calls)
	require.Empty(t, d.serviceSafePoint.ID)
}

func TestDumplingDumpReturnsSafepointStartupError(t *testing.T) {
	// Reject registration before any export work: a numeric snapshot needs no
	// SQL connection, and Dump must return the PD error instead of proceeding.
	originalConfig := config.GetGlobalConfig()
	config.UpdateGlobal(func(c *config.Config) { c.KeyspaceName = "" })
	t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })
	registerErr := errors.New("registration failed")
	calls := 0
	client := &dumplingSafePointClient{
		updateServiceSafePoint: func(context.Context, string, int64, uint64) (uint64, error) {
			calls++
			return 0, registerErr
		},
	}
	conf := DefaultConfig()
	conf.Snapshot = "100"
	d := &Dumper{tctx: tcontext.Background(), conf: conf, tidbPDClientForGC: client}
	require.ErrorIs(t, d.Dump(), registerErr)
	require.Equal(t, 1, calls)
	require.Empty(t, d.serviceSafePoint.ID)
}

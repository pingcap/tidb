// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gcworker

import (
	"context"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestUseKeyspaceScopedGC(t *testing.T) {
	origin := config.GetGlobalConfig().KeyspaceName
	t.Cleanup(func() {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = origin
		})
	})
	setKeyspaceName := func(name string) {
		config.UpdateGlobal(func(conf *config.Config) {
			conf.KeyspaceName = name
		})
	}
	newV2Codec := func(t *testing.T, id uint32, name string) tikv.Codec {
		codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Id: id, Name: name})
		require.NoError(t, err)
		return codec
	}

	// A null-keyspace TiDB (api-v1 codec) always runs the full global GC,
	// regardless of configuration.
	setKeyspaceName("")
	v1Codec := tikv.NewCodecV1(tikv.ModeTxn)
	require.False(t, useKeyspaceScopedGC(v1Codec))

	// The ultra magic keyspace runs the full global GC from the keyspace
	// GC leader instead of the keyspace-scoped (delete-range only) job.
	setKeyspaceName("default_ultra")
	require.False(t, useKeyspaceScopedGC(newV2Codec(t, 1, "default_ultra")))

	// Any ordinary keyspace keeps the upstream behavior: keyspace-scoped
	// GC job only; the global GC is left to a null-keyspace TiDB.
	setKeyspaceName("tenant_a")
	require.True(t, useKeyspaceScopedGC(newV2Codec(t, 2, "tenant_a")))
}

type fakeServiceSafePointV2Updater struct {
	gotKeyspaceID uint32
	gotServiceID  string
	gotSafePoint  uint64
	retMin        uint64
	retErr        error
}

func (f *fakeServiceSafePointV2Updater) UpdateServiceSafePointV2(
	_ context.Context, keyspaceID uint32, serviceID string, _ int64, safePoint uint64,
) (uint64, error) {
	f.gotKeyspaceID = keyspaceID
	f.gotServiceID = serviceID
	f.gotSafePoint = safePoint
	return f.retMin, f.retErr
}

func TestClampByKeyspaceServiceSafePoints(t *testing.T) {
	ctx := context.Background()

	// A lower keyspace-level service safe point (e.g. a TiCDC changefeed
	// checkpoint) clamps the candidate safe point down.
	fake := &fakeServiceSafePointV2Updater{retMin: 50}
	got, err := clampByKeyspaceServiceSafePoints(ctx, fake, 1, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(50), got)
	require.Equal(t, uint32(1), fake.gotKeyspaceID)
	require.Equal(t, gcWorkerServiceSafePointID, fake.gotServiceID)
	require.Equal(t, uint64(100), fake.gotSafePoint)

	// No other v2 service safe point below the candidate: unchanged.
	fake = &fakeServiceSafePointV2Updater{retMin: 100}
	got, err = clampByKeyspaceServiceSafePoints(ctx, fake, 1, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(100), got)

	// PD errors propagate so the GC round is aborted instead of running
	// with an unguarded safe point.
	fake = &fakeServiceSafePointV2Updater{retErr: errors.New("pd unavailable")}
	_, err = clampByKeyspaceServiceSafePoints(ctx, fake, 1, 100)
	require.Error(t, err)
}

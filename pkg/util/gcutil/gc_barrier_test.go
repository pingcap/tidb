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

package gcutil_test

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/stretchr/testify/require"
)

type nonPDStorage struct {
	kv.Storage
}

func TestGCBarrier(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	ctx := context.Background()
	ksID := uint32(store.GetCodec().GetKeyspaceID())
	pdCli := store.(kv.StorageWithPD).GetPDClient()
	ctl := pdCli.GetGCInternalController(ksID)
	gcStates := pdCli.GetGCStatesClient(ksID)
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	ts := ver.Ver

	require.NoError(t, gcutil.SetGCBarrier(ctx, store, "test-barrier", ts, time.Hour))
	res, err := ctl.AdvanceTxnSafePoint(ctx, ts+100)
	require.NoError(t, err)
	require.Equal(t, ts, res.NewTxnSafePoint)

	_, err = gcStates.DeleteGCBarrier(ctx, "test-barrier")
	require.NoError(t, err)
	res, err = ctl.AdvanceTxnSafePoint(ctx, ts+100)
	require.NoError(t, err)
	require.Equal(t, ts+100, res.NewTxnSafePoint)

	require.NoError(t, gcutil.SetGCBarrierForKeyspace(ctx, store, ksID, "test-ks-barrier", ts+100, time.Hour))
	res, err = ctl.AdvanceTxnSafePoint(ctx, ts+200)
	require.NoError(t, err)
	require.Equal(t, ts+100, res.NewTxnSafePoint)

	err = gcutil.SetGCBarrierForKeyspace(ctx, nonPDStorage{}, ksID, "test-non-pd", ts, time.Hour)
	require.ErrorContains(t, err, "GC barrier requires a storage with PD")
}

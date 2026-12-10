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

package ingestctrl

import (
	"context"
	"testing"

	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestBlockStoreBackend(t *testing.T) {
	ctx := context.Background()
	newJob := func() *regionJob {
		return &regionJob{
			region: dummyRegionInfo,
			writeResult: &tikvWriteResult{sstMeta: []*sst.SSTMeta{
				{RegionId: 1}, {RegionId: 1},
			}},
		}
	}

	t.Run("constructor preserves live limiters", func(t *testing.T) {
		if kerneltype.IsNextGen() {
			t.Skip("block backend is selected by the classic kernel")
		}
		client := newMockImportClient()
		local := &Ingestor{
			importClientFactory: &mockImportClientFactory{
				stores: []*metapb.Store{{Id: 1}},
				createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
					client.store = store
					return client
				},
			},
			supportMultiIngest: true,
			writeLimiter:       newStoreWriteLimiter(1024),
		}
		initialLimiter := newIngestLimiter(ctx, 1, 0)
		local.ingestLimiter.Store(initialLimiter)
		backend, ok := local.newRegionJobBackend(0).(*blockStoreBackend)
		require.True(t, ok)

		// Replacing the limiter after construction must change the RPC batch size.
		replacement := newIngestLimiter(ctx, 2, 0)
		local.ingestLimiter.Store(replacement)
		resp, err := backend.doIngest(ctx, newJob())
		require.NoError(t, err)
		require.Nil(t, resp.GetError())
		require.Equal(t, 1, client.cnt)
		_, usedInitialLimiter := initialLimiter.limiters.Load(uint64(1))
		require.False(t, usedInitialLimiter)
		_, usedReplacement := replacement.limiters.Load(uint64(1))
		require.True(t, usedReplacement)

		require.Equal(t, 1024, backend.writeLimiter.Limit())
		for _, limit := range []int{2048, 0, 4096} {
			local.UpdateWriteSpeedLimit(limit)
			require.Equal(t, limit, backend.writeLimiter.Limit())
		}
	})

	for _, testCase := range []struct {
		name    string
		succeed bool
	}{
		{name: "release captured limiter on success", succeed: true},
		{name: "release captured limiter on RPC error", succeed: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			initialLimiter := newIngestLimiter(ctx, 2, 0)
			replacement := newIngestLimiter(ctx, 1, 0)
			var current atomic.Pointer[ingestLimiter]
			current.Store(initialLimiter)
			client := newMockImportClient()
			client.multiIngestCheckFn = func(store *metapb.Store) bool {
				value, ok := initialLimiter.limiters.Load(store.Id)
				require.True(t, ok)
				require.False(t, value.(*ingestLimiterPerStore).sem.TryAcquire(1),
					"the RPC must hold the original limiter's full batch weight")
				current.Store(replacement)
				return testCase.succeed
			}
			backend := &blockStoreBackend{
				importClientFactory: &mockImportClientFactory{
					stores: []*metapb.Store{{Id: 1}},
					createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
						client.store = store
						return client
					},
				},
				supportMultiIngest: true,
				ingestLimiter:      &current,
			}
			resp, err := backend.doIngest(ctx, newJob())
			if testCase.succeed {
				require.NoError(t, err)
				require.Nil(t, resp.GetError())
			} else {
				require.ErrorContains(t, err, "unimplemented")
			}
			require.Equal(t, 1, client.cnt)
			value, ok := initialLimiter.limiters.Load(uint64(1))
			require.True(t, ok)
			sem := value.(*ingestLimiterPerStore).sem
			require.True(t, sem.TryAcquire(2), "the original limiter must release the full batch weight")
			sem.Release(2)
			_, usedReplacement := replacement.limiters.Load(uint64(1))
			require.False(t, usedReplacement)
		})
	}
}

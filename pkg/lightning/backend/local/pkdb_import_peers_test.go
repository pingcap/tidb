// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package local

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
)

type pkdbImportStoreClient struct {
	split.SplitClient
	stores map[uint64]*metapb.Store
	err    error
}

// GetStore supplies the learner metadata used by the import regression fixtures.
func (c *pkdbImportStoreClient) GetStore(_ context.Context, storeID uint64) (*metapb.Store, error) {
	return c.stores[storeID], c.err
}

func TestPKDBImportSkipsReplicatorPeers(t *testing.T) {
	// Put a replicator before the leader, write SST data, and probe write stalls.
	// Neither RPC may reach the replicator, ordinary learners must remain, and
	// the selected SST metadata must still come from the real leader.
	stores := []*metapb.Store{
		{Id: 9, Labels: []*metapb.StoreLabel{{Key: "engine", Value: "replicator"}}},
		{Id: 1}, {Id: 2},
	}
	lookup := &pkdbImportStoreClient{stores: map[uint64]*metapb.Store{9: stores[0], 2: stores[2]}}
	recorder := map[string][]uint64{}
	backend := &Backend{
		splitCli: lookup,
		importClientFactory: &mockImportClientFactory{
			stores: stores,
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				require.NotEqual(t, uint64(9), store.Id, "replicator does not serve ImportSST")
				client := newMockImportClient()
				client.store = store
				client.apiInvokeRecorder = recorder
				return client
			},
		},
		logger: log.L(), writeLimiter: newStoreWriteLimiter(0), tikvCodec: keyspace.CodecV1,
		BackendConfig: BackendConfig{LocalStoreDir: filepath.Join(t.TempDir(), "sorted-kv"), KVWriteBatchSize: 1024},
	}
	var err error
	backend.engineMgr, err = newEngineManager(backend.BackendConfig, backend, backend.logger)
	require.NoError(t, err)
	t.Cleanup(backend.engineMgr.close)
	job := &regionJob{
		keyRange: common.Range{Start: []byte("a"), End: []byte("c")},
		region: &split.RegionInfo{
			Region: &metapb.Region{Id: 10, StartKey: []byte("a"), EndKey: []byte("c"), Peers: []*metapb.Peer{
				{Id: 9, StoreId: 9, Role: metapb.PeerRole_Learner},
				{Id: 1, StoreId: 1},
				{Id: 2, StoreId: 2, Role: metapb.PeerRole_Learner},
			}},
			Leader: &metapb.Peer{Id: 1, StoreId: 1},
		},
		stage: regionScanned, ingestData: mockIngestData{{[]byte("a"), []byte("a")}, {[]byte("b"), []byte("b")}},
		regionSplitSize: 1024, regionSplitKeys: 100,
	}
	require.NoError(t, backend.doWrite(context.Background(), job))
	require.Equal(t, []uint64{1, 2}, recorder["Write"])
	require.Equal(t, uint64(1), job.writeResult.sstMeta[0].RegionId)
	busy, _, err := backend.checkWriteStall(context.Background(), job.region)
	require.NoError(t, err)
	require.False(t, busy)
	require.Equal(t, []uint64{1, 2}, recorder["MultiIngest"])
}

func TestPKDBImportLearnerLookupFailure(t *testing.T) {
	// A failed PD lookup must stop before opening an SST RPC, rather than treating
	// an unknown learner as a supported storage engine or silently dropping it.
	wantErr := errors.New("PD unavailable")
	backend := &Backend{splitCli: &pkdbImportStoreClient{err: wantErr}}
	_, _, err := backend.checkWriteStall(context.Background(), &split.RegionInfo{
		Region: &metapb.Region{Peers: []*metapb.Peer{{StoreId: 9, Role: metapb.PeerRole_Learner}}},
	})
	require.ErrorIs(t, err, wantErr)
}

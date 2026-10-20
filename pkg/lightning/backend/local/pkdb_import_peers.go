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

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/util/engine"
)

// pkdbImportPeers excludes remote log-replication learners from direct SST RPCs.
// Ordinary learners still need the SST: only the replicator engine replays the
// source's ingest log and obtains its files through the replication protocol.
func (local *Backend) pkdbImportPeers(ctx context.Context, peers []*metapb.Peer) ([]*metapb.Peer, error) {
	result := make([]*metapb.Peer, 0, len(peers))
	for _, peer := range peers {
		if peer.GetRole() == metapb.PeerRole_Learner {
			store, err := local.splitCli.GetStore(ctx, peer.GetStoreId())
			if err != nil {
				return nil, errors.Trace(err)
			}
			if store == nil {
				return nil, errors.Errorf("store %d not found while selecting SST import peers", peer.GetStoreId())
			}
			if engine.IsReplicator(store) {
				continue
			}
		}
		result = append(result, peer)
	}
	return result, nil
}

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

package affinity

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

// rebalanceFakeClient stubs only the four methods Rebalance reads. Any other
// pdhttp.Client method panics via the embedded nil interface.
type rebalanceFakeClient struct {
	pdhttp.Client

	groups  map[string]*pdhttp.AffinityGroupState
	stores  *pdhttp.StoresInfo
	config  map[string]any
	updates []string
}

func (f *rebalanceFakeClient) GetAllAffinityGroups(_ context.Context) (map[string]*pdhttp.AffinityGroupState, error) {
	return f.groups, nil
}

func (f *rebalanceFakeClient) GetStores(_ context.Context) (*pdhttp.StoresInfo, error) {
	return f.stores, nil
}

func (f *rebalanceFakeClient) GetReplicateConfig(_ context.Context) (map[string]any, error) {
	return f.config, nil
}

func (f *rebalanceFakeClient) UpdateAffinityGroupPeers(
	_ context.Context, groupID string, _ uint64, _ []uint64, _ uint64,
) (*pdhttp.AffinityGroupState, error) {
	f.updates = append(f.updates, groupID)
	return f.groups[groupID], nil
}

func TestRebalance_NilPDClientRejects(t *testing.T) {
	restore := SetPDClientForTest(nil)
	defer restore()

	results, err := Rebalance(context.Background(), pdhttp.RebalanceOptions{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires a real PD cluster")
	require.Nil(t, results)
}

func TestRebalance_PropagatesToHelper(t *testing.T) {
	fake := &rebalanceFakeClient{
		groups: map[string]*pdhttp.AffinityGroupState{
			"g1": {
				AffinityGroup: pdhttp.AffinityGroup{ID: "g1", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}},
				RegionCount:   1,
			},
		},
		stores: &pdhttp.StoresInfo{Stores: []pdhttp.StoreInfo{
			{Store: pdhttp.MetaStore{ID: 1}},
			{Store: pdhttp.MetaStore{ID: 2}},
			{Store: pdhttp.MetaStore{ID: 3}},
		}},
		config: map[string]any{"location-labels": "zone"},
	}
	restore := SetPDClientForTest(fake)
	defer restore()

	results, err := Rebalance(context.Background(), pdhttp.RebalanceOptions{
		Weight: pdhttp.AffinityRebalanceWeightGroup,
	})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "g1", results[0].GroupID)
	require.Equal(t, []string{"g1"}, fake.updates)
}

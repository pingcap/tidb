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

package executor_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
	pdhttp "github.com/tikv/pd/client/http"
)

// rebalanceFakeClient satisfies only the four pdhttp.Client methods the
// rebalance helper calls. Any other method panics via the embedded nil
// interface, which is the loud-failure behavior we want in tests.
type rebalanceFakeClient struct {
	pdhttp.Client

	groups  map[string]*pdhttp.AffinityGroupState
	stores  *pdhttp.StoresInfo
	config  map[string]any
	updates []updateCall
}

type updateCall struct {
	groupID       string
	leaderStoreID uint64
	voterStoreIDs []uint64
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
	_ context.Context, groupID string, leaderStoreID uint64, voterStoreIDs []uint64, _ uint64,
) (*pdhttp.AffinityGroupState, error) {
	cp := make([]uint64, len(voterStoreIDs))
	copy(cp, voterStoreIDs)
	f.updates = append(f.updates, updateCall{groupID: groupID, leaderStoreID: leaderStoreID, voterStoreIDs: cp})
	return f.groups[groupID], nil
}

func TestAdminRebalanceAffinity_NilPDClient(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// mockstore has no PD HTTP client; executor must reject with a clear error.
	restore := affinity.SetPDClientForTest(nil)
	defer restore()

	err := tk.ExecToErr("admin rebalance affinity")
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires a real PD cluster")
}

func TestAdminRebalanceAffinity_EmitsNotes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	fake := &rebalanceFakeClient{
		groups: map[string]*pdhttp.AffinityGroupState{
			"g1": {
				AffinityGroup: pdhttp.AffinityGroup{ID: "g1", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}},
				RegionCount:   1,
			},
			"g2": {
				AffinityGroup: pdhttp.AffinityGroup{ID: "g2", LeaderStoreID: 1, VoterStoreIDs: []uint64{1, 2, 3}},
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
	restore := affinity.SetPDClientForTest(fake)
	defer restore()

	tk.MustExec("admin rebalance affinity weight 'group'")
	// two successful group updates → two Notes
	warns := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.Len(t, warns, 2)
	require.Contains(t, warns[0].Err.Error(), "rebalanced affinity group=")
	require.Contains(t, warns[1].Err.Error(), "rebalanced affinity group=")
	// helper saw both groups
	require.Len(t, fake.updates, 2)
}

func TestAdminRebalanceAffinity_EmptyCluster(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	fake := &rebalanceFakeClient{groups: map[string]*pdhttp.AffinityGroupState{}}
	restore := affinity.SetPDClientForTest(fake)
	defer restore()

	tk.MustExec("admin rebalance affinity")
	warns := tk.Session().GetSessionVars().StmtCtx.GetWarnings()
	require.Len(t, warns, 1)
	require.Contains(t, warns[0].Err.Error(), "no affinity groups found")
	require.Empty(t, fake.updates)
}

// SUPER requirement is enforced by buildAdmin's shared appendVisitInfo tail
// (same as every other ADMIN verb) and therefore doesn't need a bespoke test
// here. TestAdminStmt in the parser suite covers statement-level acceptance.

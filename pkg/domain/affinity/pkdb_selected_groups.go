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
	"slices"

	"github.com/pingcap/errors"
	pdhttp "github.com/tikv/pd/client/http"
)

type selectedGroupsClient struct {
	pdhttp.Client
	groupIDs []string
}

func (c *selectedGroupsClient) GetAllAffinityGroups(
	ctx context.Context,
) (map[string]*pdhttp.AffinityGroupState, error) {
	return c.Client.GetAffinityGroups(ctx, c.groupIDs)
}

// RebalanceSelected re-computes placement for the selected affinity groups.
func RebalanceSelected(
	ctx context.Context,
	groupIDs []string,
	opts pdhttp.RebalanceOptions,
) ([]pdhttp.AffinityRebalanceResult, error) {
	if pdClient == nil {
		return nil, errAffinityPDUnavailable
	}
	ids := slices.Clone(groupIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) == 0 {
		return nil, nil
	}
	groups, err := pdClient.GetAffinityGroups(ctx, ids)
	if err != nil {
		return nil, errors.Annotate(err, "get selected affinity groups")
	}
	for _, id := range ids {
		group, ok := groups[id]
		if !ok || group == nil {
			return nil, errors.Errorf("affinity group %s does not exist in PD", id)
		}
		if group.LeaderStoreID == 0 || len(group.VoterStoreIDs) == 0 {
			return nil, errors.Errorf(
				"affinity group %s layout is not initialized; retry later", id,
			)
		}
	}
	client := &selectedGroupsClient{Client: pdClient, groupIDs: ids}
	return pdhttp.RebalanceAffinityGroups(ctx, client, opts)
}

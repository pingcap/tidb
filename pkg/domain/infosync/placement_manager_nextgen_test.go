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

//go:build nextgen

package infosync

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/ddl/placement"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestPlacementManagerFiltersBundlesByKeyspace(t *testing.T) {
	codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 2},
	})
	require.NoError(t, err)
	otherCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 3},
	})
	require.NoError(t, err)

	m := &mockPlacementManager{codec: codec}
	m.bundles = map[string]*placement.Bundle{
		placement.GroupID(codec, 100):                                          {ID: placement.GroupID(codec, 100)},
		placement.GroupID(otherCodec, 100):                                     {ID: placement.GroupID(otherCodec, 100)},
		placement.GroupID(nil, 100):                                            {ID: placement.GroupID(nil, 100)},
		placement.GroupID(codec, 101):                                          {ID: placement.GroupID(codec, 101)},
		placement.RangeBundleID(codec, placement.TiDBBundleRangePrefixForMeta): {ID: placement.RangeBundleID(codec, placement.TiDBBundleRangePrefixForMeta)},
		placement.RangeBundleID(nil, placement.TiDBBundleRangePrefixForMeta):   {ID: placement.RangeBundleID(nil, placement.TiDBBundleRangePrefixForMeta)},
		"pd": {ID: "pd"},
	}

	bundles, err := m.GetAllRuleBundles(context.Background())
	require.NoError(t, err)
	got := make(map[string]bool, len(bundles))
	for _, bundle := range bundles {
		got[bundle.ID] = true
	}
	require.Equal(t, map[string]bool{
		placement.GroupID(codec, 100):                                          true,
		placement.GroupID(codec, 101):                                          true,
		placement.RangeBundleID(codec, placement.TiDBBundleRangePrefixForMeta): true,
		"pd": true,
	}, got)
}

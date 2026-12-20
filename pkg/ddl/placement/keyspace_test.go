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

package placement

import (
	"encoding/hex"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func newTestKeyspaceCodec(t *testing.T, id uint32) tikv.Codec {
	t.Helper()
	codec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
	})
	require.NoError(t, err)
	return codec
}

func TestKeyspaceAwareBundleIDs(t *testing.T) {
	codec := newTestKeyspaceCodec(t, 2)

	require.Equal(t, "TiDB_DDL_ks2_100", GroupID(codec, 100))
	require.Equal(t, "TiDB_META_ks2", RangeBundleID(codec, TiDBBundleRangePrefixForMeta))
	require.Equal(t, "TiDB_GLOBAL_ks2", RangeBundleID(codec, TiDBBundleRangePrefixForGlobal))

	bundle := NewBundle(codec, 100)
	require.Equal(t, "TiDB_DDL_ks2_100", bundle.ID)
	id, err := bundle.ObjectID()
	require.NoError(t, err)
	require.Equal(t, int64(100), id)

	_, err = (&Bundle{ID: "TiDB_DDL_ksabc_100"}).ObjectID()
	require.ErrorIs(t, err, ErrInvalidBundleIDFormat)

	// Classic bundle IDs are still parsed, but are not visible to a NextGen
	// keyspace. Bundles of another keyspace are hidden as well.
	require.False(t, IsBundleForKeyspace(codec, "TiDB_DDL_100"))
	require.False(t, IsBundleForKeyspace(codec, "TiDB_DDL_ks3_100"))
	require.False(t, IsBundleForKeyspace(codec, "TiDB_META"))
	require.False(t, IsBundleForKeyspace(codec, "TiDB_META_ks3"))
	require.True(t, IsBundleForKeyspace(codec, "TiDB_DDL_ks2_100"))
	require.True(t, IsBundleForKeyspace(codec, "TiDB_META_ks2"))
	// Groups managed by other components must not be filtered out.
	require.True(t, IsBundleForKeyspace(codec, "pd"))
	require.True(t, IsBundleForKeyspace(codec, "tiflash"))
}

func TestKeyspaceAwareKeyRanges(t *testing.T) {
	codec := newTestKeyspaceCodec(t, 2)

	start, end := GetTableKeyRangeHex(codec, 100)
	wantStart, wantEnd := codec.EncodeRegionRange(
		tablecodec.GenTablePrefix(100), tablecodec.GenTablePrefix(101))
	require.Equal(t, hex.EncodeToString(wantStart), start)
	require.Equal(t, hex.EncodeToString(wantEnd), end)
	// The keyspace prefix (0x78 00 00 02) must be present in both bounds.
	require.Equal(t, "78000002", start[:8])
	require.Equal(t, "78000002", end[:8])

	start, end = GetRangeStartAndEndKeyHex(codec, TiDBBundleRangePrefixForMeta)
	wantStart, wantEnd = codec.EncodeRegionRange(metaPrefix, tablecodec.GenTablePrefix(0))
	require.Equal(t, hex.EncodeToString(wantStart), start)
	require.Equal(t, hex.EncodeToString(wantEnd), end)

	start, end = GetRangeStartAndEndKeyHex(codec, TiDBBundleRangePrefixForGlobal)
	wantStart, wantEnd = codec.EncodeRegionRange(nil, nil)
	require.Equal(t, hex.EncodeToString(wantStart), start)
	require.Equal(t, hex.EncodeToString(wantEnd), end)
}

func TestKeyspaceAwareBundleRules(t *testing.T) {
	codec := newTestKeyspaceCodec(t, 2)
	bundle, err := NewBundleFromOptions(&model.PlacementSettings{PrimaryRegion: "r1", Regions: "r1,r2"})
	require.NoError(t, err)

	bundle.Reset(codec, RuleIndexTable, []int64{100, 101})
	require.Equal(t, "TiDB_DDL_ks2_100", bundle.ID)
	for _, id := range []int64{100, 101} {
		wantStart, wantEnd := codec.EncodeRegionRange(
			tablecodec.GenTablePrefix(id), tablecodec.GenTablePrefix(id+1))
		found := false
		for _, rule := range bundle.Rules {
			if rule.StartKeyHex == hex.EncodeToString(wantStart) && rule.EndKeyHex == hex.EncodeToString(wantEnd) {
				found = true
				require.Equal(t, bundle.ID, rule.GroupID)
			}
		}
		require.True(t, found, "missing keyspace-aware rule range for table %d", id)
	}

	bundle, err = NewBundleFromOptions(&model.PlacementSettings{PrimaryRegion: "r1", Regions: "r1,r2"})
	require.NoError(t, err)
	bundle = bundle.RebuildForRange(codec, KeyRangeMeta, "p1")
	require.Equal(t, "TiDB_META_ks2", bundle.ID)
	wantStart, wantEnd := codec.EncodeRegionRange(metaPrefix, tablecodec.GenTablePrefix(0))
	for _, rule := range bundle.Rules {
		require.Equal(t, bundle.ID, rule.GroupID)
		require.Equal(t, hex.EncodeToString(wantStart), rule.StartKeyHex)
		require.Equal(t, hex.EncodeToString(wantEnd), rule.EndKeyHex)
	}
}

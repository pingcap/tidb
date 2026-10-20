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

package executor

import (
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestTableRegionKeyRangeUsesKeyspaceCodec(t *testing.T) {
	regionCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Id: 42})
	require.NoError(t, err)
	r := encodeTableRegionRange(regionCodec, 10)
	start, end := regionCodec.EncodeRegionRange(
		tablecodec.GenTablePrefix(10), tablecodec.GenTablePrefix(11))
	require.Equal(t, start, r.StartKey)
	require.Equal(t, end, r.EndKey)
}

func TestBuildTableRegionKeyRangesUsesKeyspaceCodec(t *testing.T) {
	regionCodec, err := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{Id: 42})
	require.NoError(t, err)
	ranges := buildTableRegionKeyRanges(regionCodec, []int64{23, 20, 21})
	require.Len(t, ranges, 2)
	start, end := regionCodec.EncodeRegionRange(
		tablecodec.GenTablePrefix(20), tablecodec.GenTablePrefix(22))
	require.Equal(t, start, ranges[0].StartKey)
	require.Equal(t, end, ranges[0].EndKey)
	start, end = regionCodec.EncodeRegionRange(
		tablecodec.GenTablePrefix(23), tablecodec.GenTablePrefix(24))
	require.Equal(t, start, ranges[1].StartKey)
	require.Equal(t, end, ranges[1].EndKey)
}

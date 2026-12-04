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

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/stretchr/testify/require"
)

func TestSplitKeyRangeByRegions(t *testing.T) {
	client := initTestSplitClient([][]byte{nil, []byte("c"), []byte("f"), []byte("i"), nil}, nil)
	detector := &dupeDetector{splitCli: client}
	for _, tc := range []struct {
		name          string
		keyRange      kv.KeyRange
		wantRegionIDs []uint64
		wantRanges    []kv.KeyRange
	}{
		{
			name:          "clipped outer regions",
			keyRange:      kv.KeyRange{StartKey: []byte("b"), EndKey: []byte("k")},
			wantRegionIDs: []uint64{1, 2, 3, 4},
			wantRanges: []kv.KeyRange{
				{StartKey: []byte("b"), EndKey: []byte("c")},
				{StartKey: []byte("c"), EndKey: []byte("f")},
				{StartKey: []byte("f"), EndKey: []byte("i")},
				{StartKey: []byte("i"), EndKey: []byte("k")},
			},
		},
		{
			name:          "aligned region boundaries",
			keyRange:      kv.KeyRange{StartKey: []byte("c"), EndKey: []byte("i")},
			wantRegionIDs: []uint64{2, 3},
			wantRanges: []kv.KeyRange{
				{StartKey: []byte("c"), EndKey: []byte("f")},
				{StartKey: []byte("f"), EndKey: []byte("i")},
			},
		},
		{
			name:          "empty start key",
			keyRange:      kv.KeyRange{EndKey: []byte("b")},
			wantRegionIDs: []uint64{1},
			wantRanges:    []kv.KeyRange{{EndKey: []byte("b")}},
		},
		{
			name:     "empty intersection",
			keyRange: kv.KeyRange{StartKey: []byte("d"), EndKey: []byte("d")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ranges, err := detector.splitKeyRangeByRegions(context.Background(), tc.keyRange)
			require.NoError(t, err)
			require.Len(t, ranges, len(tc.wantRanges))
			for i, r := range ranges {
				require.Same(t, client.regions[tc.wantRegionIDs[i]].Region, r.region.Region)
				require.Equal(t, tc.wantRanges[i], r.keyRange)
			}
		})
	}
}

func TestSplitKeyRangeByRegionsErrors(t *testing.T) {
	keyRange := kv.KeyRange{StartKey: []byte("b"), EndKey: []byte("d")}
	t.Run("scan canceled", func(t *testing.T) {
		client := initTestSplitClient([][]byte{nil, []byte("c"), nil}, nil)
		detector := &dupeDetector{splitCli: client}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ranges, err := detector.splitKeyRangeByRegions(ctx, keyRange)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, ranges)
	})
	for _, boundary := range []string{"start", "end"} {
		t.Run("decode "+boundary+" key", func(t *testing.T) {
			client := initTestSplitClient([][]byte{nil, []byte("c"), nil}, nil)
			if boundary == "start" {
				client.regions[1].Region.StartKey = []byte{0}
			} else {
				// The first region succeeds before the second region fails to decode.
				client.regions[2].Region.EndKey = []byte{0xff}
			}
			detector := &dupeDetector{splitCli: client}
			ranges, err := detector.splitKeyRangeByRegions(context.Background(), keyRange)
			require.ErrorContains(t, err, "insufficient bytes to decode value")
			require.Nil(t, ranges)
		})
	}
}

func TestProcessRemoteDupTaskOnceScanError(t *testing.T) {
	client := initTestSplitClient([][]byte{nil, []byte("d"), nil}, nil)
	client.regions[2].Region.EndKey = []byte{0xff}
	detector := &dupeDetector{splitCli: client}
	task := dupTask{KeyRange: kv.KeyRange{StartKey: []byte("b"), EndKey: []byte("z")}}
	remaining := newPendingKeyRanges(task.KeyRange)
	remaining.finish(kv.KeyRange{StartKey: []byte("c"), EndKey: []byte("e")})
	wantRemaining := remaining.list()

	// The second pending range fails to scan. No work may be dispatched, so
	// neither the client factory nor the worker pool should be needed.
	madeProgress, err := detector.processRemoteDupTaskOnce(
		context.Background(), task, log.L(), nil, nil, remaining, config.NoneOnDup,
	)
	require.ErrorContains(t, err, "insufficient bytes to decode value")
	require.False(t, madeProgress)
	require.Equal(t, wantRemaining, remaining.list())
}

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

package simplesst

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"testing"

	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/stretchr/testify/require"
)

func TestS2BlockCompressionAndRangeSeek(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStorage()

	var summary *WriterSummary
	w := NewWriterBuilder().
		SetPropSizeDistance(4 * 1024). // force multiple compressed blocks
		SetPropKeysDistance(50).
		SetOnCloseFunc(func(s *WriterSummary) { summary = s }).
		Build(store, "prefix", "w1")

	const totalRows = 500
	expectedKeys := make([][]byte, totalRows)
	expectedVals := make([][]byte, totalRows)
	rawBytes := 0
	for i := range totalRows {
		k := []byte(fmt.Sprintf("t\x80\x00\x00\x00\x00\x00\x00\x64_r%08d", i))
		v := []byte(fmt.Sprintf("row_value_payload_repeated_prefix_%08d_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", i))
		expectedKeys[i] = k
		expectedVals[i] = v
		rawBytes += len(k) + len(v) + 2*LengthBytes
		require.NoError(t, w.WriteRow(ctx, k, v, nil))
	}
	require.NoError(t, w.Close(ctx))
	require.NotNil(t, summary)
	require.Len(t, summary.MultipleFilesStats, 1)
	require.Len(t, summary.MultipleFilesStats[0].Filenames, 1)

	dataFile := summary.MultipleFilesStats[0].Filenames[0][0]
	statFile := summary.MultipleFilesStats[0].Filenames[0][1]

	// Verify S2 compression materially shrinks the stored file.
	storedData, err := store.ReadFile(ctx, dataFile)
	require.NoError(t, err)
	require.Less(t, len(storedData)*2, rawBytes, "expected >2x S2 compression ratio")

	// Full sequential read via KVReader.
	rd, err := NewKVReader(ctx, dataFile, store, 0, 1024)
	require.NoError(t, err)
	for i := range totalRows {
		k, v, err := rd.NextKV()
		require.NoError(t, err)
		require.Equal(t, expectedKeys[i], k)
		require.Equal(t, expectedVals[i], v)
	}
	_, _, err = rd.NextKV()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, rd.Close())

	// Random-access range seek using GetReadRangeFromProps into multiple mid-file keys.
	seekTargets := [][]byte{expectedKeys[0], expectedKeys[123], expectedKeys[277], expectedKeys[450]}
	offsets, err := GetReadRangeFromProps(ctx, seekTargets, []string{statFile}, store)
	require.NoError(t, err)
	require.Greater(t, offsets[1][0], uint64(0))
	require.Greater(t, offsets[2][0], offsets[1][0])
	require.Greater(t, offsets[3][0], offsets[2][0])

	for ti, targetIdx := range []int{0, 123, 277, 450} {
		r2, err := NewKVReader(ctx, dataFile, store, offsets[ti][0], 512)
		require.NoError(t, err)
		found := false
		for {
			k, v, err := r2.NextKV()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			if bytes.Equal(k, expectedKeys[targetIdx]) {
				require.Equal(t, expectedVals[targetIdx], v)
				found = true
				break
			}
		}
		require.True(t, found, "target key %d not found from seek offset %d", targetIdx, offsets[ti][0])
		require.NoError(t, r2.Close())
	}
}

func TestOneFileWriterS2CompressionRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStorage()

	var summary *WriterSummary
	w := NewWriterBuilder().
		SetMemorySizeLimit(32 * 1024).
		SetBlockSize(32 * 1024).
		SetPropSizeDistance(4 * 1024).
		SetPropKeysDistance(40).
		SetOnDup(engineapi.OnDuplicateKeyIgnore).
		SetOnCloseFunc(func(s *WriterSummary) { summary = s }).
		BuildOneFile(store, "one", "w1")
	w.InitPartSizeAndLogger(ctx, MinUploadPartSize)

	const totalRows = 400
	expectedKeys := make([][]byte, totalRows)
	expectedVals := make([][]byte, totalRows)
	for i := range totalRows {
		k := []byte(fmt.Sprintf("t\x80\x00\x00\x00\x00\x00\x00\x64_i%08d", i))
		v := []byte(fmt.Sprintf("onefile_val_%08d_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", i))
		expectedKeys[i] = k
		expectedVals[i] = v
		require.NoError(t, w.WriteRow(ctx, k, v))
	}
	require.NoError(t, w.Close(ctx))
	require.NotNil(t, summary)
	dataFile := summary.MultipleFilesStats[0].Filenames[0][0]
	statFile := summary.MultipleFilesStats[0].Filenames[0][1]

	// Seek to middle and read to end.
	offsets, err := GetReadRangeFromProps(ctx, [][]byte{expectedKeys[250]}, []string{statFile}, store)
	require.NoError(t, err)
	require.Greater(t, offsets[0][0], uint64(0))

	rd, err := NewKVReader(ctx, dataFile, store, offsets[0][0], 512)
	require.NoError(t, err)
	matched := 0
	for {
		k, v, err := rd.NextKV()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if bytes.Compare(k, expectedKeys[250]) >= 0 {
			idx := 250 + matched
			require.Equal(t, expectedKeys[idx], k)
			require.Equal(t, expectedVals[idx], v)
			matched++
		}
	}
	require.Equal(t, totalRows-250, matched)
	require.NoError(t, rd.Close())
}

func TestSortKVPairsMatchesStdSort(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, tc := range []struct {
		name        string
		n           int
		concurrency int
		longKeys    bool
		injectDup   bool
	}{
		{"small", 100, 1, false, false},
		{"medium_radix_1c", 5000, 1, false, true},
		{"large_parallel_exact", 70000, 4, false, false},
		{"large_parallel_longkeys_dup", 70000, 4, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := []byte("t\x80\x00\x00\x00\x00\x00\x00\x64_r")
			kvs := make([]KVPair, tc.n)
			for i := range tc.n {
				var k []byte
				if tc.longKeys {
					k = make([]byte, len(prefix)+16)
					copy(k, prefix)
					// Force many 8-byte hint ties to stress resolveHintTies.
					binary.BigEndian.PutUint64(k[len(prefix):], uint64(rng.Intn(64)))
					binary.BigEndian.PutUint64(k[len(prefix)+8:], rng.Uint64())
				} else {
					k = make([]byte, len(prefix)+8)
					copy(k, prefix)
					binary.BigEndian.PutUint64(k[len(prefix):], rng.Uint64())
				}
				kvs[i] = KVPair{Key: k, Value: []byte{byte(i)}}
			}
			if tc.injectDup && tc.n > 10 {
				kvs[tc.n/2].Key = slices.Clone(kvs[3].Key)
			}

			expected := slices.Clone(kvs)
			slices.SortFunc(expected, func(a, b KVPair) int {
				return bytes.Compare(a.Key, b.Key)
			})

			dupIdx := SortKVPairs(kvs, tc.concurrency, true)
			if tc.injectDup {
				require.GreaterOrEqual(t, dupIdx, 0)
				require.Equal(t, kvs[dupIdx].Key, kvs[dupIdx+1].Key)
			} else {
				require.Equal(t, -1, dupIdx)
			}
			for i := range tc.n {
				require.Equal(t, expected[i].Key, kvs[i].Key, "mismatch at index %d", i)
			}
		})
	}
}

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
	"context"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/stretchr/testify/require"
)

func TestMergedInMemEngine(t *testing.T) {
	ctx := context.Background()
	makeWriter := func(id string, keys []string) *Writer {
		w := NewWriterBuilder().
			SetMemorySizeLimit(10<<20).
			SetOnDup(engineapi.OnDuplicateKeyError).
			Build(nil, "prefix", id)
		for _, k := range keys {
			require.NoError(t, w.WriteRow(ctx, []byte(k), []byte("v-"+k), nil))
		}
		require.NoError(t, w.PrepareForDirectIngest())
		return w
	}

	w1 := makeWriter("w1", []string{"k05", "k01", "k09", "k03"})
	w2 := makeWriter("w2", []string{"k06", "k02", "k08", "k04"})
	w3 := makeWriter("w3", []string{"k07", "k00"})
	defer w1.Abort()
	defer w2.Abort()
	defer w3.Abort()

	eng := NewMergedInMemEngine("data", []*Writer{w1, w2, w3}, 12345, true, 64, 3)
	require.NotNil(t, eng)
	start, end, err := eng.GetKeyRange()
	require.NoError(t, err)
	require.Equal(t, []byte("k00"), start)
	require.Equal(t, []byte("k09\x00"), end)

	splitKeys, err := eng.GetRegionSplitKeys()
	require.NoError(t, err)
	require.Greater(t, len(splitKeys), 2)
	require.Equal(t, start, splitKeys[0])
	require.Equal(t, end, splitKeys[len(splitKeys)-1])
	for i := 1; i < len(splitKeys); i++ {
		require.True(t, string(splitKeys[i-1]) < string(splitKeys[i]))
	}

	// Verify full sorted k-way merge iteration.
	ingestData := eng.(engineapi.IngestData)
	it := ingestData.NewIter(ctx, nil, nil, nil)
	var got []string
	for it.First(); it.Valid(); it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", string(it.Key()), string(it.Value())))
	}
	require.NoError(t, it.Error())
	require.Len(t, got, 10)
	for i := range 10 {
		require.Equal(t, fmt.Sprintf("k0%d=v-k0%d", i, i), got[i])
	}

	// Verify range bounded iteration [k03, k07).
	itRange := ingestData.NewIter(ctx, []byte("k03"), []byte("k07"), nil)
	var gotRange []string
	for itRange.First(); itRange.Valid(); itRange.Next() {
		gotRange = append(gotRange, string(itRange.Key()))
	}
	require.NoError(t, itRange.Error())
	require.Equal(t, []string{"k03", "k04", "k05", "k06"}, gotRange)

	// Verify cross-worker duplicate detection when checkDup == true.
	wd1 := makeWriter("wd1", []string{"a", "c"})
	wd2 := makeWriter("wd2", []string{"b", "c"})
	defer wd1.Abort()
	defer wd2.Abort()
	dupEng := NewMergedInMemEngine("dup", []*Writer{wd1, wd2}, 12345, true, 1<<20, 1000)
	dupIt := dupEng.(engineapi.IngestData).NewIter(ctx, nil, nil, nil)
	for dupIt.First(); dupIt.Valid(); dupIt.Next() {
	}
	require.Error(t, dupIt.Error())
	require.True(t, common.ErrFoundDuplicateKeys.Equal(dupIt.Error()))
}

func TestConcatInMemEngine(t *testing.T) {
	ctx := context.Background()
	makeWriter := func(id string, keys []string) *Writer {
		w := NewWriterBuilder().
			SetMemorySizeLimit(10<<20).
			SetOnDup(engineapi.OnDuplicateKeyError).
			Build(nil, "prefix", id)
		for _, k := range keys {
			require.NoError(t, w.WriteRow(ctx, []byte(k), []byte("v-"+k), nil))
		}
		require.NoError(t, w.PrepareForDirectIngest())
		return w
	}

	// Simulate disjoint index/1, index/2, and data engines passed out-of-order.
	wData := makeWriter("data", []string{"r01", "r02", "r03"})
	wIdx2 := makeWriter("idx2", []string{"i2_a", "i2_b"})
	wIdx1 := makeWriter("idx1", []string{"i1_a", "i1_b"})
	defer wData.Abort()
	defer wIdx2.Abort()
	defer wIdx1.Abort()

	eData := NewMergedInMemEngine("data", []*Writer{wData}, 99, true, 0, 0)
	eIdx2 := NewMergedInMemEngine("idx2", []*Writer{wIdx2}, 99, true, 0, 0)
	eIdx1 := NewMergedInMemEngine("idx1", []*Writer{wIdx1}, 99, true, 0, 0)

	concat := NewConcatInMemEngine("sub1", []engineapi.Engine{eData, eIdx2, eIdx1}, 99)
	require.NotNil(t, concat)
	sk, ek, err := concat.GetKeyRange()
	require.NoError(t, err)
	require.Equal(t, []byte("i1_a"), sk)
	require.Equal(t, []byte("r03\x00"), ek)

	it := concat.(engineapi.IngestData).NewIter(ctx, nil, nil, nil)
	var got []string
	for it.First(); it.Valid(); it.Next() {
		got = append(got, string(it.Key()))
	}
	require.NoError(t, it.Error())
	require.Equal(t, []string{"i1_a", "i1_b", "i2_a", "i2_b", "r01", "r02", "r03"}, got)

	// Verify overlapping engines return nil (safe fallback).
	wOverlap := makeWriter("ov", []string{"i1_b", "i2_a"})
	defer wOverlap.Abort()
	eOverlap := NewMergedInMemEngine("ov", []*Writer{wOverlap}, 99, true, 0, 0)
	require.Nil(t, NewConcatInMemEngine("ov", []engineapi.Engine{eIdx1, eOverlap}, 99))
}

func TestStreamingDirectIngestMultiFlush(t *testing.T) {
	ctx := context.Background()
	var (
		flushCount int
		ingested   []string
		summary    *WriterSummary
	)
	w := NewWriterBuilder().
		SetMemorySizeLimit(2048).
		SetBlockSize(2048).
		SetOnDup(engineapi.OnDuplicateKeyError).
		SetOnCloseFunc(func(s *WriterSummary) { summary = s }).
		SetStreamingDirectIngest(
			func(ingCtx context.Context, eng engineapi.Engine) error {
				flushCount++
				it := eng.(engineapi.IngestData).NewIter(ingCtx, nil, nil, nil)
				for it.First(); it.Valid(); it.Next() {
					ingested = append(ingested, string(it.Key()))
				}
				return it.Error()
			},
			func(context.Context) (uint64, error) { return 777, nil },
			1<<20,
			1000,
		).
		Build(nil, "prefix", "stream-data")

	// Write enough rows to force multiple mid-stream spills plus final close flush,
	// with store == nil proving zero external storage I/O occurs.
	const totalRows = 120
	want := make([]string, totalRows)
	for i := range totalRows {
		k := []byte(fmt.Sprintf("r_%05d", i))
		v := []byte("0123456789abcdef0123456789abcdef")
		want[i] = string(k)
		require.NoError(t, w.WriteRow(ctx, k, v, nil))
	}
	require.NoError(t, w.Close(ctx))
	require.Greater(t, flushCount, 1, "expected multiple streaming direct-ingest flushes")
	require.Equal(t, want, ingested)
	require.NotNil(t, summary)
	require.Equal(t, uint64(totalRows), summary.TotalCnt)
	require.Equal(t, 0, summary.KVFileCount)
	require.Empty(t, summary.MultipleFilesStats)
}

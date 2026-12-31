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

package ddl

import (
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

type mergeWindowKVEntry struct {
	key kv.Key
	val []byte
}

type mergeWindowFixtureStore struct {
	kv.Storage
	data           []mergeWindowKVEntry
	bounds         [][2]kv.Key
	versions       []uint64
	scanBatchSizes []int
	failAt         int
}

type mergeWindowFixtureSnap struct {
	kv.Snapshot
	store *mergeWindowFixtureStore
}

type mergeWindowFixtureIter struct {
	data []mergeWindowKVEntry
	pos  int
}

type mergeWindowStubTable struct {
	table.Table
}

type mergeWindowStubTxn struct {
	kv.Transaction
	ts uint64
}

func (mergeWindowStubTable) IndexPrefix() kv.Key { return tablecodec.GenTableIndexPrefix(1) }
func (t mergeWindowStubTxn) StartTS() uint64     { return t.ts }

func (f *mergeWindowFixtureStore) GetSnapshot(v kv.Version) kv.Snapshot {
	f.versions = append(f.versions, v.Ver)
	return &mergeWindowFixtureSnap{store: f}
}

func (s *mergeWindowFixtureSnap) SetOption(opt int, val any) {
	if opt == kv.ScanBatchSize {
		if sz, ok := val.(int); ok {
			s.store.scanBatchSizes = append(s.store.scanBatchSizes, sz)
		}
	}
}

func (*mergeWindowFixtureSnap) IterReverse(kv.Key, kv.Key) (kv.Iterator, error) {
	return nil, errors.New("unexpected reverse scan")
}

func (s *mergeWindowFixtureSnap) Iter(a, b kv.Key) (kv.Iterator, error) {
	f := s.store
	f.bounds = append(f.bounds, [2]kv.Key{a.Clone(), b.Clone()})
	if f.failAt == len(f.bounds) {
		return nil, errors.New("injected window iterator error")
	}
	it := &mergeWindowFixtureIter{}
	for _, e := range f.data {
		if a.Cmp(e.key) <= 0 && e.key.Cmp(b) < 0 {
			it.data = append(it.data, e)
		}
	}
	return it, nil
}

func (i *mergeWindowFixtureIter) Valid() bool   { return i.pos < len(i.data) }
func (i *mergeWindowFixtureIter) Key() kv.Key   { return i.data[i.pos].key }
func (i *mergeWindowFixtureIter) Value() []byte { return i.data[i.pos].val }
func (i *mergeWindowFixtureIter) Next() error   { i.pos++; return nil }
func (*mergeWindowFixtureIter) Close()          {}

func encodeMergeTestTempKey(t *testing.T, v, h int64) kv.Key {
	t.Helper()
	raw, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(v), types.NewIntDatum(h))
	require.NoError(t, err)
	return tablecodec.EncodeIndexSeekKey(1, tablecodec.TempIndexPrefix|1, raw)
}

func encodeMergeTestTempVal(h int64, stage byte) []byte {
	elem := &tablecodec.TempIndexValueElem{
		Distinct: true,
		Delete:   true,
		Handle:   kv.IntHandle(h),
		KeyVer:   stage,
	}
	return elem.Encode(nil)
}

func TestMergeTempIndexScanWindow(t *testing.T) {
	// 1. Verify 56-bit carry propagation across radix-256 byte boundaries and unequal lengths.
	carryPairs := [][2]kv.Key{
		{kv.Key{0x74, 0x01, 0xff, 0xff, 0xf0}, kv.Key{0x74, 0x02, 0x00, 0x00, 0x10}},
		{kv.Key{0x74, 0x10}, kv.Key{0x74, 0x10, 0x00, 0x00, 0x08}},
		{encodeMergeTestTempKey(t, 1, 1), encodeMergeTestTempKey(t, 1_000_000_000, 1)},
		{encodeMergeTestTempKey(t, 255, 1), encodeMergeTestTempKey(t, 256, 1)},
		{encodeMergeTestTempKey(t, 65535, 1), encodeMergeTestTempKey(t, 65536, 1)},
	}
	for _, p := range carryPairs {
		w := estimateScanWindow(p[0], p[1], 128, 256)
		require.True(t, w.valid())
		cut := w.nextUpperBound(p[0], 1, encodeMergeTestTempKey(t, 1<<40, 1))
		require.NotEmpty(t, cut)
		require.Negative(t, p[0].Cmp(cut))
	}

	// 2. Compare stepwise window scanning against unbounded scanning across batch sizes.
	data := []mergeWindowKVEntry{
		{encodeMergeTestTempKey(t, 10, 0), encodeMergeTestTempVal(10, tablecodec.TempIndexKeyTypeMerge)},
		{encodeMergeTestTempKey(t, 20, 0), encodeMergeTestTempVal(20, tablecodec.TempIndexKeyTypeDelete)},
		{encodeMergeTestTempKey(t, 30, 0), encodeMergeTestTempVal(30, tablecodec.TempIndexKeyTypeBackfill)},
		{encodeMergeTestTempKey(t, 50, 0), append(encodeMergeTestTempVal(50, tablecodec.TempIndexKeyTypeBackfill), encodeMergeTestTempVal(51, tablecodec.TempIndexKeyTypeBackfill)...)},
		{encodeMergeTestTempKey(t, 70, 0), encodeMergeTestTempVal(70, tablecodec.TempIndexKeyTypeMerge)},
		{encodeMergeTestTempKey(t, 90, 0), encodeMergeTestTempVal(90, tablecodec.TempIndexKeyTypeBackfill)},
		{encodeMergeTestTempKey(t, 240, 0), encodeMergeTestTempVal(240, tablecodec.TempIndexKeyTypeBackfill)},
	}
	startKey := encodeMergeTestTempKey(t, 0, 0)
	endKey := encodeMergeTestTempKey(t, 240, 0)

	collectHandles := func(b *tempIdxBuffers) []int64 {
		out := make([]int64, 0, b.len())
		for _, r := range b.tmpIdxRecords {
			out = append(out, r.handle.IntValue())
		}
		return out
	}

	for _, batch := range []int{1, 2, 3, 4, 16, 1024} {
		baseStore := &mergeWindowFixtureStore{data: data}
		baseBuf := newTempIdxBuffers(batch)
		baseRes, err := fetchTempIndexVals(NewReorgContext(), baseStore, mergeWindowStubTable{}, &model.IndexInfo{}, mergeWindowStubTxn{ts: 101}, startKey, endKey, batch, baseBuf)
		require.NoError(t, err)
		wantHandles := collectHandles(baseBuf)

		for _, targetN := range []int64{1, 5, 10, 20, 30, 40, 50, 70, 90, 200, 239} {
			winStore := &mergeWindowFixtureStore{data: data}
			winBuf := newTempIdxBuffers(batch * 2)
			winBuf.scanWindow = estimateScanWindow(startKey, encodeMergeTestTempKey(t, targetN, 0), batch, batch)
			winRes, err := fetchTempIndexVals(NewReorgContext(), winStore, mergeWindowStubTable{}, &model.IndexInfo{}, mergeWindowStubTxn{ts: 101}, startKey, endKey, batch, winBuf)
			require.NoError(t, err)
			require.Equal(t, wantHandles, collectHandles(winBuf))
			require.Equal(t, baseRes.nextKey, winRes.nextKey)
			require.Equal(t, baseRes.done, winRes.done)
			for _, v := range winStore.versions {
				require.Equal(t, uint64(101), v)
			}
			require.NotEmpty(t, winStore.scanBatchSizes)
			wantScanBatchSize := min(max(batch, 2), defaultTempIndexScanBatchSize)
			for _, sz := range winStore.scanBatchSizes {
				require.Equal(t, wantScanBatchSize, sz)
			}
			for i := 1; i < len(winStore.bounds); i++ {
				require.Equal(t, winStore.bounds[i-1][1], winStore.bounds[i][0])
			}
		}
	}

	// 3. Verify intermediate iterator errors propagate without advancing state.
	smallWin := estimateScanWindow(startKey, encodeMergeTestTempKey(t, 5, 0), 16, 16)
	for failStep := 1; failStep <= 3; failStep++ {
		errStore := &mergeWindowFixtureStore{data: data, failAt: failStep}
		errBuf := newTempIdxBuffers(16)
		errBuf.scanWindow = smallWin
		_, err := fetchTempIndexVals(NewReorgContext(), errStore, mergeWindowStubTable{}, &model.IndexInfo{}, mergeWindowStubTxn{ts: 101}, startKey, endKey, 16, errBuf)
		require.Error(t, err)
		require.Len(t, errStore.bounds, failStep)
	}

	// 4. Verify multi-batch progression across dense keys, a huge gap, and a halved retry batch.
	var multiData []mergeWindowKVEntry
	var wantAll []int64
	for i := int64(1); i <= 40; i++ {
		stage := tablecodec.TempIndexKeyTypeBackfill
		if i%5 == 0 {
			stage = tablecodec.TempIndexKeyTypeMerge
		} else {
			wantAll = append(wantAll, i)
		}
		multiData = append(multiData, mergeWindowKVEntry{encodeMergeTestTempKey(t, i, i), encodeMergeTestTempVal(i, stage)})
	}
	// Add a distant cluster after a large key gap.
	for i := int64(1); i <= 5; i++ {
		h := 1_000_000_000 + i
		wantAll = append(wantAll, h)
		multiData = append(multiData, mergeWindowKVEntry{encodeMergeTestTempKey(t, h, h), encodeMergeTestTempVal(h, tablecodec.TempIndexKeyTypeBackfill)})
	}

	multiStore := &mergeWindowFixtureStore{data: multiData}
	buf := newTempIdxBuffers(8)
	cur := encodeMergeTestTempKey(t, 0, 0)
	limit := encodeMergeTestTempKey(t, 2_000_000_000, 0)
	var gotAll []int64
	for step := 0; ; step++ {
		batch := 8
		if step == 1 {
			batch = 4 // simulate a conflict-halved retry batch
		}
		res, err := fetchTempIndexVals(NewReorgContext(), multiStore, mergeWindowStubTable{}, &model.IndexInfo{}, mergeWindowStubTxn{ts: uint64(200 + step)}, cur, limit, batch, buf)
		require.NoError(t, err)
		gotAll = append(gotAll, collectHandles(buf)...)
		buf.scanWindow = res.nextWindow
		if res.done {
			break
		}
		cur = res.nextKey
	}
	require.Equal(t, wantAll, gotAll)
}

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
	"context"
	"slices"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/dxf/operator"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
	kvutil "github.com/tikv/client-go/v2/util"
	"go.uber.org/atomic"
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

func (mergeWindowStubTable) IndexPrefix() kv.Key {
	return tablecodec.GenTableIndexPrefix(1)
}

func (t mergeWindowStubTxn) StartTS() uint64 {
	return t.ts
}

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

type mergeTempIndexTestCollector struct {
	execute.NoopCollector
	addCount int
}

func (c *mergeTempIndexTestCollector) Processed(_ int64, rows int64) {
	c.addCount += int(rows)
}

func TestMergeTempIndexScanWindow(t *testing.T) {
	// Verify 56-bit carry propagation across radix-256 byte boundaries and unequal lengths.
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

	// Compare stepwise window scanning against unbounded scanning.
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

	for _, batch := range []int{1, 2, 3, 4, 16} {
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
			for _, sz := range winStore.scanBatchSizes {
				require.Equal(t, max(batch, 2), sz)
			}
			for i := 1; i < len(winStore.bounds); i++ {
				require.Equal(t, winStore.bounds[i-1][1], winStore.bounds[i][0])
			}
		}
	}

	// Verify intermediate iterator errors propagate without advancing state.
	smallWin := estimateScanWindow(startKey, encodeMergeTestTempKey(t, 5, 0), 16, 16)
	for failStep := 1; failStep <= 3; failStep++ {
		errStore := &mergeWindowFixtureStore{data: data, failAt: failStep}
		errBuf := newTempIdxBuffers(16)
		errBuf.scanWindow = smallWin
		_, err := fetchTempIndexVals(NewReorgContext(), errStore, mergeWindowStubTable{}, &model.IndexInfo{}, mergeWindowStubTxn{ts: 101}, startKey, endKey, 16, errBuf)
		require.Error(t, err)
		require.Len(t, errStore.bounds, failStep)
	}
}

func TestMergeTempIndexWindowPipeline(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store.Close())
	}()

	tblInfo := &model.TableInfo{
		ID:    100,
		Name:  ast.NewCIStr("orders"),
		State: model.StatePublic,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
			{ID: 2, Name: ast.NewCIStr("cid"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
		},
		PKIsHandle: true,
	}
	idxInfo := &model.IndexInfo{
		ID:    1,
		Name:  ast.NewCIStr("idx_cid"),
		Table: ast.NewCIStr("orders"),
		Columns: []*model.IndexColumn{
			{Name: ast.NewCIStr("cid"), Offset: 1, Length: types.UnspecifiedLength},
		},
		State: model.StateWriteReorganization,
	}
	tblInfo.Indices = []*model.IndexInfo{idxInfo}
	tbl, err := tables.TableFromMeta(autoid.Allocators{}, tblInfo)
	require.NoError(t, err)
	ptbl := tbl.(table.PhysicalTable)

	runCase := func(t *testing.T, cids, tombstones []int64, concurrency, batchSize int, failFirstRange, overwriteDuringMerge bool) {
		t.Helper()
		ctx := kv.WithInternalSourceAndTaskType(context.Background(), "ddl_merge_temp_index", kvutil.ExplicitTypeDDL)
		if len(tombstones) > 0 {
			tombKeys := make([]kv.Key, 0, len(tombstones))
			require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
				for idx, cid := range tombstones {
					h := int64(1_000_000 + idx)
					encodedKey, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(cid), types.NewIntDatum(h))
					if err != nil {
						return err
					}
					tk := tablecodec.EncodeIndexSeekKey(tblInfo.ID, tablecodec.TempIndexPrefix|idxInfo.ID, encodedKey)
					tombKeys = append(tombKeys, tk)
					if err := txn.Set(tk, encodeMergeTestTempVal(h, tablecodec.TempIndexKeyTypeBackfill)); err != nil {
						return err
					}
				}
				return nil
			}))
			require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
				for _, tk := range tombKeys {
					if err := txn.Delete(tk); err != nil {
						return err
					}
				}
				return nil
			}))
		}

		expectedOriginKeys := make([]string, 0, len(cids))
		allTmpKeys := make([]kv.Key, 0, len(cids))
		allOrigKeys := make([]kv.Key, 0, len(cids))
		require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
			for idx, cid := range cids {
				h := int64(idx + 1)
				encodedKey, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(cid), types.NewIntDatum(h))
				if err != nil {
					return err
				}
				tmpKey := tablecodec.EncodeIndexSeekKey(tblInfo.ID, tablecodec.TempIndexPrefix|idxInfo.ID, encodedKey)
				origKey := append([]byte(nil), tmpKey...)
				tablecodec.TempIndexKey2IndexKey(origKey)
				elem := &tablecodec.TempIndexValueElem{
					Value:  []byte{'0'},
					Handle: kv.IntHandle(h),
					KeyVer: tablecodec.TempIndexKeyTypeBackfill,
				}
				if err := txn.Set(tmpKey, elem.Encode(nil)); err != nil {
					return err
				}
				allTmpKeys = append(allTmpKeys, tmpKey)
				allOrigKeys = append(allOrigKeys, origKey)
				expectedOriginKeys = append(expectedOriginKeys, string(origKey))
			}
			return nil
		}))
		slices.Sort(expectedOriginKeys)

		startKey := tablecodec.EncodeIndexSeekKey(tblInfo.ID, tablecodec.TempIndexPrefix|idxInfo.ID, nil)
		endKey := startKey.PrefixNext()

		execPipeline := func() (int, error) {
			wctx := workerpool.NewContext(ctx)
			defer wctx.Cancel()
			collector := &mergeTempIndexTestCollector{}
			srcOp := NewTempIndexScanTaskSource(wctx, store, ptbl, startKey, endKey)
			mergeOp := NewMergeTempIndexOperator(wctx, store, ptbl, idxInfo, 999, concurrency, batchSize, &model.DDLReorgMeta{})
			sinkOp := newTempIndexResultSink(wctx, ptbl, collector)
			operator.Compose(srcOp, mergeOp)
			operator.Compose(mergeOp, sinkOp)
			pipe := operator.NewAsyncPipeline(srcOp, mergeOp, sinkOp)
			if err := pipe.Execute(); err != nil {
				return 0, err
			}
			err := pipe.Close()
			if opErr := wctx.OperatorErr(); opErr != nil {
				return collector.addCount, opErr
			}
			return collector.addCount, err
		}

		if overwriteDuringMerge {
			var injected atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMergingInTxn", func() {
				if !injected.CompareAndSwap(false, true) {
					return
				}
				_ = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
					for _, pos := range []int{0, batchSize / 2, batchSize + 3, len(allTmpKeys) - 1} {
						if pos < 0 || pos >= len(allTmpKeys) {
							continue
						}
						mElem := &tablecodec.TempIndexValueElem{
							Value:  []byte{'0'},
							Handle: kv.IntHandle(pos + 1),
							KeyVer: tablecodec.TempIndexKeyTypeMerge,
						}
						if err := txn.Set(allOrigKeys[pos], []byte{'0'}); err != nil {
							return err
						}
						if err := txn.Set(allTmpKeys[pos], mElem.Encode(nil)); err != nil {
							return err
						}
					}
					return nil
				})
			})
			defer testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockDMLExecutionMergingInTxn")
		}

		if failFirstRange {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockMergeTempIndexFailAfterRange", "1*return()")
			_, err := execPipeline()
			require.Error(t, err)
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockMergeTempIndexFailAfterRange")
		}

		added, err := execPipeline()
		require.NoError(t, err)
		if failFirstRange || overwriteDuringMerge {
			require.Positive(t, added)
			require.Less(t, added, len(cids))
		} else {
			require.Equal(t, len(cids), added)
		}

		ver, err := store.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)
		snap := store.GetSnapshot(ver)
		itTmp, err := snap.Iter(startKey, endKey)
		require.NoError(t, err)
		for itTmp.Valid() {
			tv, decErr := tablecodec.DecodeTempIndexValue(itTmp.Value())
			require.NoError(t, decErr)
			for _, e := range tv.FilterOverwritten() {
				require.Equal(t, byte(tablecodec.TempIndexKeyTypeMerge), e.KeyVer)
			}
			require.NoError(t, itTmp.Next())
		}
		itTmp.Close()

		origStart := tablecodec.EncodeIndexSeekKey(tblInfo.ID, idxInfo.ID, nil)
		origEnd := origStart.PrefixNext()
		itOrig, err := snap.Iter(origStart, origEnd)
		require.NoError(t, err)
		gotOrig := make([]string, 0, len(cids))
		for itOrig.Valid() {
			gotOrig = append(gotOrig, string(itOrig.Key()))
			require.NoError(t, itOrig.Next())
		}
		itOrig.Close()
		require.Equal(t, expectedOriginKeys, gotOrig)

		require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
			for _, k := range expectedOriginKeys {
				if err := txn.Delete(kv.Key(k)); err != nil {
					return err
				}
			}
			for _, tk := range allTmpKeys {
				if err := txn.Delete(tk); err != nil {
					return err
				}
			}
			return nil
		}))
	}

	t.Run("small_single_stream", func(t *testing.T) {
		small := make([]int64, 20)
		for i := range small {
			small[i] = int64(i + 1)
		}
		runCase(t, small, nil, 1, 64, false, false)
	})

	t.Run("skew_with_tombstones", func(t *testing.T) {
		skewed := make([]int64, 0, 1501)
		for i := range 1500 {
			skewed = append(skewed, int64(i%25)+1)
		}
		skewed = append(skewed, 1_000_000_000_000)
		tombs := make([]int64, 500)
		for i := range tombs {
			tombs[i] = int64(500_000 + i)
		}
		runCase(t, skewed, tombs, 1, 32, false, false)
	})

	t.Run("concurrent_dml_overwrites_and_conflicts", func(t *testing.T) {
		hot := make([]int64, 0, 400)
		for i := range 400 {
			hot = append(hot, int64(i%40)+1)
		}
		runCase(t, hot, nil, 1, 16, false, true)
	})

	t.Run("failpoint_retry_leaves_unmerged_ranges", func(t *testing.T) {
		rows := make([]int64, 512)
		for i := range rows {
			rows[i] = int64(i + 1)
		}
		runCase(t, rows, nil, 1, 64, true, false)
	})
}

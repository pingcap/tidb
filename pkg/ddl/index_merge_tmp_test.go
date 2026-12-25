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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

func TestMergeTempIndexWorkerRetiresSkippedHistory(t *testing.T) {
	tempInsert := func(h int64) *tablecodec.TempIndexValueElem {
		return &tablecodec.TempIndexValueElem{
			Distinct: true,
			Value:    tablecodec.EncodeHandleInUniqueIndexValue(kv.IntHandle(h), false),
			KeyVer:   tablecodec.TempIndexKeyTypeBackfill,
		}
	}
	tempDelete := func(h int64) *tablecodec.TempIndexValueElem {
		return &tablecodec.TempIndexValueElem{
			Distinct: true,
			Delete:   true,
			Handle:   kv.IntHandle(h),
			KeyVer:   tablecodec.TempIndexKeyTypeBackfill,
		}
	}
	testCases := []struct {
		name         string
		normalHandle int64
		history      tablecodec.TempIndexValue
		wantAdded    int
	}{
		{
			name:         "skipped_delete",
			normalHandle: 2,
			history:      tablecodec.TempIndexValue{tempDelete(1)},
		},
		{
			name:         "skipped_insert",
			normalHandle: 2,
			history:      tablecodec.TempIndexValue{tempInsert(2)},
		},
		{
			name:         "skipped_multi_handle_history",
			normalHandle: 2,
			history:      tablecodec.TempIndexValue{tempInsert(1), tempDelete(1), tempInsert(2)},
		},
		{
			name:         "replayed_multi_handle_history",
			normalHandle: 1,
			history:      tablecodec.TempIndexValue{tempInsert(1), tempDelete(1), tempInsert(2)},
			wantAdded:    2,
		},
	}

	for _, workerName := range []string{"local", "dxf"} {
		for _, tc := range testCases {
			t.Run(workerName+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				store, err := mockstore.NewMockStore()
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, store.Close()) })

				col := &model.ColumnInfo{
					ID: 1, Name: ast.NewCIStr("v"), State: model.StatePublic,
					FieldType: *types.NewFieldType(mysql.TypeLonglong),
				}
				idx := &model.IndexInfo{
					ID: 1, Name: ast.NewCIStr("idx"), Unique: true,
					State:         model.StateWriteReorganization,
					BackfillState: model.BackfillStateMerging,
					Columns:       []*model.IndexColumn{{Name: col.Name, Offset: 0}},
				}
				tbl := tables.MockTableFromMeta(&model.TableInfo{
					ID: 1, Name: ast.NewCIStr("t"), State: model.StatePublic,
					Columns: []*model.ColumnInfo{col}, Indices: []*model.IndexInfo{idx},
				})
				require.NotNil(t, tbl)
				physicalTable, ok := tbl.(table.PhysicalTable)
				require.True(t, ok)

				encodedValue, err := codec.EncodeKey(time.UTC, nil, types.NewIntDatum(10))
				require.NoError(t, err)
				normalKey := tablecodec.EncodeIndexSeekKey(tbl.Meta().ID, idx.ID, encodedValue)
				tempKey := normalKey.Clone()
				tablecodec.IndexKey2TempIndexKey(tempKey)
				endKey := tablecodec.EncodeIndexSeekKey(tbl.Meta().ID, tablecodec.TempIndexPrefix|idx.ID, nil).PrefixNext()
				var tempValue []byte
				for _, elem := range tc.history {
					tempValue = elem.Encode(tempValue)
				}
				// Handle 2 owns the live row. A delete for handle 1 must preserve its
				// normal index entry, but must still retire the temporary history.
				rowKey := tablecodec.EncodeRowKeyWithHandle(tbl.Meta().ID, kv.IntHandle(2))
				rowValue, err := tablecodec.EncodeOldRow(time.UTC, types.MakeDatums(10), []int64{col.ID}, nil, nil)
				require.NoError(t, err)
				err = kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
					require.NoError(t, txn.Set(rowKey, rowValue))
					require.NoError(t, txn.Set(normalKey, tablecodec.EncodeHandleInUniqueIndexValue(kv.IntHandle(tc.normalHandle), false)))
					require.NoError(t, txn.Set(tempKey, tempValue))
					return nil
				})
				require.NoError(t, err)
				// Mockstore converts old row encodings on commit; compare the persisted bytes.
				storedRow, err := store.GetSnapshot(kv.MaxVersion).Get(ctx, rowKey)
				require.NoError(t, err)

				// A single key's complete history must be processed together even
				// when it contains more replayable records than the batch limit.
				const batchSize = 1
				var mergeRange func(kv.Key) (tempIdxResult, error)
				if workerName == "local" {
					worker := &mergeIndexWorker{
						backfillCtx: &backfillCtx{
							ddlCtx: &ddlCtx{store: store}, table: tbl,
							batchCnt: batchSize, jobContext: NewReorgContext(),
						},
						indexes: tbl.Indices(), buffers: newTempIdxBuffers(batchSize),
					}
					mergeRange = func(start kv.Key) (tempIdxResult, error) {
						result, err := worker.BackfillData(ctx, reorgBackfillTask{
							physicalTable: physicalTable, startKey: start, endKey: endKey,
						})
						return tempIdxResult{nextKey: result.nextKey, done: result.done, addCount: result.addedCount}, err
					}
				} else {
					workerCtx := workerpool.NewContext(ctx)
					t.Cleanup(workerCtx.Cancel)
					worker := &mergeTempIndexWorker{
						ctx: workerCtx, store: store, ptbl: physicalTable, idxInfo: idx,
						reorgMeta: &model.DDLReorgMeta{}, batchCnt: batchSize,
						buffers: newTempIdxBuffers(batchSize), totalCount: new(atomic.Int64),
					}
					mergeRange = func(start kv.Key) (tempIdxResult, error) {
						return worker.handleOneRange(tempIndexScanTask{Start: start, End: endKey})
					}
				}

				result, err := mergeRange(tempKey)
				require.NoError(t, err)
				require.False(t, result.done)
				require.Equal(t, tempKey.Next(), result.nextKey)
				require.Equal(t, tc.wantAdded, result.addCount)

				txn, err := store.Begin()
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, txn.Rollback()) })
				value, err := txn.Get(ctx, normalKey)
				require.NoError(t, err)
				require.Equal(t, tablecodec.EncodeHandleInUniqueIndexValue(kv.IntHandle(2), false), value.Value)
				value, err = txn.Get(ctx, rowKey)
				require.NoError(t, err)
				require.Equal(t, storedRow.Value, value.Value)
				_, err = txn.Get(ctx, tempKey)
				require.True(t, kv.IsErrNotFound(err), "processed temporary index history must be removed, got %v", err)

				result, err = mergeRange(result.nextKey)
				require.NoError(t, err)
				require.True(t, result.done)
				require.Zero(t, result.addCount)
			})
		}
	}
}

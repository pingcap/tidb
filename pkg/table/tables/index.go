// Copyright 2016 PingCAP, Inc.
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

package tables

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"go.uber.org/zap"
)

var indexConditionECtx *exprstatic.ExprContext

// indexPartialCondition is a data structure to help implement the partial index.
type indexPartialCondition struct {
	conditionExpr expression.Expression
	// conditionEvalBufferPool stores many eval buffer to avoid allocating chunk
	// for evaluating partial index condition for each time.
	// It's only initialized if the `partialConditionExpr` is not nil.
	conditionEvalBufferPool sync.Pool
}

// index is the data structure for index data in the KV store.
type index struct {
	idxInfo  *model.IndexInfo
	tblInfo  *model.TableInfo
	phyTblID int64
	// needRestoredData is initialized on first use. sync.Once makes the cached value
	// safe for index instances shared by concurrent writers.
	initNeedRestoreData sync.Once
	needRestoredData    bool
	encoder             codec.Encoder
	indexPartialCondition
}

// NeedRestoredData checks whether the index columns needs restored data.
func NeedRestoredData(useNewCollate bool, idxCols []*model.IndexColumn, colInfos []*model.ColumnInfo) bool {
	for _, idxCol := range idxCols {
		col := colInfos[idxCol.Offset]
		if types.NeedRestoredDataWithCollate(model.GetIdxChangingFieldType(idxCol, col), useNewCollate) {
			return true
		}
	}
	return false
}

// NewIndex builds a new Index object.
func NewIndex(physicalID int64, tblInfo *model.TableInfo, indexInfo *model.IndexInfo) (table.Index, error) {
	return newIndex(physicalID, tblInfo, indexInfo, collate.NewCollationEnabled())
}

func newIndex(physicalID int64, tblInfo *model.TableInfo, indexInfo *model.IndexInfo, useNewCollate bool) (*index, error) {
	idx := &index{
		idxInfo:  indexInfo,
		tblInfo:  tblInfo,
		phyTblID: physicalID,
		encoder:  codec.NewEncoder(useNewCollate),
	}
	if err := idx.initPartialCondition(); err != nil {
		return nil, err
	}
	return idx, nil
}

func (c *index) initPartialCondition() error {
	conditionString := c.idxInfo.ConditionExprString
	if len(conditionString) == 0 {
		return nil
	}
	ctx := indexConditionECtx.Apply(exprstatic.WithNewCollationEnabled(c.encoder.UseNewCollate()))
	conditionExpr, err := expression.ParseSimpleExpr(ctx, conditionString, expression.WithTableInfo("", c.tblInfo))
	if err != nil {
		return errors.Trace(err)
	}
	c.conditionExpr = conditionExpr
	c.conditionEvalBufferPool = sync.Pool{
		New: func() any {
			// For INSERT path, it'll only pass all writable columns.
			// For UPDATE/DELETE path, it'll contain all columns.
			// As the writable columns are always at the beginning of the `tblInfo.Columns`, it'll not affect
			// the offsets of related columns in the expression. Therefore, it's fine to always record all
			// columns here.
			evalBufferTypes := make([]*types.FieldType, 0, len(c.tblInfo.Columns)+1)
			for _, col := range c.tblInfo.Columns {
				evalBufferTypes = append(evalBufferTypes, &col.FieldType)
			}

			if !c.tblInfo.HasClusteredIndex() {
				// If the table doesn't have clustered index, we need to append an extra handle column.
				evalBufferTypes = append(evalBufferTypes, types.NewFieldType(mysql.TypeLonglong))
			}

			evalBuffer := chunk.MutRowFromTypes(evalBufferTypes)
			return &evalBuffer
		},
	}
	return nil
}

// Meta returns index info.
func (c *index) Meta() *model.IndexInfo {
	return c.idxInfo
}

// TableMeta returns table info.
func (c *index) TableMeta() *model.TableInfo {
	return c.tblInfo
}

func (c *index) castIndexValuesToChangingTypes(indexedValues []types.Datum) error {
	var err error
	for i, idxCol := range c.idxInfo.EntryColumns() {
		if i >= len(indexedValues) {
			break // The included columns are not needed to delete an entry.
		}
		tblCol := c.tblInfo.Columns[idxCol.Offset]
		if !idxCol.UseChangingType || tblCol.ChangingFieldType == nil {
			continue
		}
		indexedValues[i], err = table.CastColumnValueWithStrictMode(indexedValues[i], tblCol.ChangingFieldType)
		if err != nil {
			return err
		}
	}
	return nil
}

// GenIndexKey generates storage key for index values. Returned distinct indicates whether the
// indexed values should be distinct in storage (i.e. whether handle is encoded in the key).
func (c *index) GenIndexKey(ec errctx.Context, loc *time.Location, indexedValues []types.Datum, h kv.Handle, buf []byte) (key []byte, distinct bool, err error) {
	idxTblID := c.phyTblID
	fullHandle := h
	if c.idxInfo.Global {
		idxTblID = c.tblInfo.ID
		pi := c.tblInfo.GetPartitionInfo()
		if pi != nil && pi.NewTableID != 0 {
			isNew, ok := pi.DDLChangedIndex[c.idxInfo.ID]
			if ok && isNew {
				idxTblID = pi.NewTableID
			}
		}

		if _, ok := fullHandle.(kv.PartitionHandle); !ok &&
			c.idxInfo.GlobalIndexVersion >= model.GlobalIndexVersionV1 {
			fullHandle = kv.NewPartitionHandle(c.phyTblID, h)
		}
	}

	if err = c.castIndexValuesToChangingTypes(indexedValues); err != nil {
		return
	}

	key, distinct, err = tablecodec.GenIndexKey(c.encoder, loc, c.tblInfo, c.idxInfo,
		idxTblID, indexedValues, fullHandle, buf)
	err = ec.HandleError(err)
	return
}

// GenIndexValue generates the index value.
func (c *index) GenIndexValue(ec errctx.Context, loc *time.Location, distinct, untouched bool, indexedValues []types.Datum,
	h kv.Handle, restoredData []types.Datum, buf []byte) ([]byte, error) {
	c.initNeedRestoreData.Do(func() {
		c.needRestoredData = NeedRestoredData(c.encoder.UseNewCollate(), c.idxInfo.Columns, c.tblInfo.Columns)
	})

	if err := c.castIndexValuesToChangingTypes(indexedValues); err != nil {
		return nil, errors.Trace(err)
	}

	idx, err := tablecodec.GenIndexValuePortal(c.encoder.UseNewCollate(), loc, c.tblInfo,
		c.idxInfo, c.needRestoredData, distinct, untouched, indexedValues, h, c.phyTblID, restoredData, buf)
	err = ec.HandleError(err)
	return idx, err
}

// getIndexedValue will produce the result like:
// 1. If not multi-valued index, return directly.
// 2. (i1, [m1,m2], i2, ...) ==> [(i1, m1, i2, ...), (i1, m2, i2, ...)]
// 3. (i1, null, i2, ...) ==> [(i1, null, i2, ...)]
// 4. (i1, [], i2, ...) ==> nothing.
func (c *index) getIndexedValue(indexedValues []types.Datum) [][]types.Datum {
	if !c.idxInfo.MVIndex {
		return [][]types.Datum{indexedValues}
	}

	vals := make([][]types.Datum, 0, 16)
	jsonIdx := 0
	jsonIsNull := false
	existsVals := make(map[string]struct{})
	var buf []byte
	for !jsonIsNull {
		val := make([]types.Datum, 0, len(indexedValues))
		for i, v := range indexedValues {
			if i >= len(c.idxInfo.Columns) || !c.tblInfo.Columns[c.idxInfo.Columns[i].Offset].FieldType.IsArray() {
				val = append(val, v)
			} else {
				// if the datum type is not JSON, it must come from cleanup index.
				if v.IsNull() || v.Kind() != types.KindMysqlJSON {
					val = append(val, v)
					jsonIsNull = true
					continue
				}
				elemCount := v.GetMysqlJSON().GetElemCount()
				for {
					// JSON cannot be indexed, if the value is JSON type, it must be multi-valued index.
					if jsonIdx >= elemCount {
						goto out
					}
					binaryJSON := v.GetMysqlJSON().ArrayGetElem(jsonIdx)
					jsonIdx++
					buf = buf[:0]
					key := string(binaryJSON.HashValue(buf))
					if _, exists := existsVals[key]; exists {
						continue
					}
					existsVals[key] = struct{}{}
					val = append(val, types.NewDatum(binaryJSON.GetValue()))
					break
				}
			}
		}
		vals = append(vals, val)
	}
out:
	return vals
}

// MeetPartialCondition checks whether the row meets the partial index condition of the index.
func (c *index) MeetPartialCondition(row []types.Datum) (meet bool, err error) {
	if c.conditionExpr == nil {
		return true, nil
	}

	evalBuffer := c.conditionEvalBufferPool.Get().(*chunk.MutRow)
	defer c.conditionEvalBufferPool.Put(evalBuffer)
	evalBuffer.SetDatums(row...)

	return c.MeetPartialConditionWithChunk(evalBuffer.ToRow())
}

func (c *index) MeetPartialConditionWithChunk(row chunk.Row) (meet bool, err error) {
	defer func() {
		r := recover()
		if r != nil {
			err = errors.Errorf("panic in MeetPartialConditionWithChunk: %v", r)
			intest.Assert(false, "should never panic in MeetPartialConditionWithChunk")
			logutil.BgLogger().Warn("panic in MeetPartialConditionWithChunk", zap.Error(err), zap.Any("recover message", r))
		}
	}()

	datum, isNull, err := c.conditionExpr.EvalInt(indexConditionECtx.GetEvalCtx(), row)
	if err != nil {
		return false, err
	}
	// If the result is NULL, it usually means the original column itself is NULL.
	// In this case, we should refuse to consider the index for partial index condition.
	return datum > 0 && !isNull, nil
}

// Create creates a new entry in the kvIndex data.
// If the index is unique and there is an existing entry with the same key,
// Create will return the existing entry's handle as the first return value, ErrKeyExists as the second return value.
func (c *index) Create(sctx table.MutateContext, txn kv.Transaction, indexedValue []types.Datum, h kv.Handle, handleRestoreData []types.Datum, opts ...table.CreateIdxOption) (kv.Handle, error) {
	opt := table.NewCreateIdxOpt(opts...)
	return c.create(sctx, txn, indexedValue, h, handleRestoreData, false, opt)
}

func (c *index) create(sctx table.MutateContext, txn kv.Transaction, indexedValue []types.Datum, h kv.Handle, handleRestoreData []types.Datum, untouched bool, opt *table.CreateIdxOpt) (kv.Handle, error) {
	if c.Meta().Unique || c.Meta().HasIncludeColumns() {
		txn.CacheTableInfo(c.phyTblID, c.tblInfo)
	}
	indexedValues := c.getIndexedValue(indexedValue)
	ctx := opt.Ctx()
	if ctx != nil {
		var r tracing.Region
		r, ctx = tracing.StartRegionEx(ctx, "index.Create")
		defer r.End()
	} else {
		ctx = context.TODO()
	}
	writeBufs := sctx.GetMutateBuffers().GetWriteStmtBufs()
	skipCheck := opt.DupKeyCheck() == table.DupKeyCheckSkip
	allowOverwriteOfOldGlobalIndex := false
	if c.idxInfo.Global && c.tblInfo.Partition.DDLState == model.StateDeleteReorganization &&
		// TODO: Also do the same for DROP PARTITION
		c.tblInfo.Partition.DDLAction == model.ActionTruncateTablePartition {
		allowOverwriteOfOldGlobalIndex = true
		if len(c.tblInfo.Partition.DroppingDefinitions) > 0 {
			skipCheck = false
		}
	}
	evalCtx := sctx.GetExprCtx().GetEvalCtx()
	loc, ec := evalCtx.Location(), evalCtx.ErrCtx()
	for _, value := range indexedValues {
		key, distinct, err := c.GenIndexKey(ec, loc, value, h, writeBufs.IndexKeyBuf)
		if err != nil {
			return nil, err
		}

		var (
			tempKey         []byte
			keyVer          byte
			keyIsTempIdxKey bool
			hasTempKey      bool
		)
		if !opt.FromBackFill() {
			key, tempKey, keyVer = GenTempIdxKeyByState(c.idxInfo, key)
			if keyVer == tablecodec.TempIndexKeyTypeBackfill || keyVer == tablecodec.TempIndexKeyTypeDelete {
				key, tempKey = tempKey, nil
				keyIsTempIdxKey = true
			}
			hasTempKey = keyIsTempIdxKey || len(tempKey) > 0
		}

		if txn.IsPipelined() {
			// For pipelined DML, disable the untouched optimization to avoid extra RPCs for MemBuffer.Get().
			// TODO: optimize this.
			untouched = false
		}

		if untouched {
			// If the index kv was untouched(unchanged), and the key/value already exists in mem-buffer,
			// should not overwrite the key with un-commit flag.
			// So if the key exists, just do nothing and return.
			v, err := kv.GetValue(ctx, txn.GetMemBuffer(), key)
			if err == nil {
				if len(v) != 0 {
					continue
				}
				// The key is marked as deleted in the memory buffer, as the existence check is done lazily
				// for optimistic transactions by default. The "untouched" key could still exist in the store,
				// it's needed to commit this key to do the existence check so unset the untouched flag.
				if !txn.IsPessimistic() {
					keyFlags, err := txn.GetMemBuffer().GetFlags(key)
					if err != nil {
						return nil, err
					}
					if keyFlags.HasPresumeKeyNotExists() {
						untouched = false
					}
				}
			}
		}

		// save the key buffer to reuse.
		writeBufs.IndexKeyBuf = key
		idxVal, err := c.GenIndexValue(ec, loc, distinct, untouched, value, h, handleRestoreData, nil)
		if err != nil {
			return nil, err
		}

		ignoreAssertion := opt.IgnoreAssertion() || c.idxInfo.State != model.StatePublic

		if !distinct || skipCheck || untouched {
			val := idxVal
			if untouched && hasTempKey {
				// Untouched key-values never occur in the storage and the temp index is not public.
				// It is unnecessary to write the untouched temp index key-values.
				continue
			}
			var oldTempVal []byte
			if distinct && hasTempKey {
				// Skipping the duplicate check must not erase another handle's pending delete.
				oldTempKey := key
				if len(tempKey) > 0 {
					oldTempKey = tempKey
				}
				oldTempVal, err = getKeyInTxn(ctx, txn, oldTempKey)
				if err != nil {
					return nil, err
				}
			}
			if keyIsTempIdxKey {
				tempVal := tablecodec.TempIndexValueElem{Value: idxVal, KeyVer: keyVer, Distinct: distinct}
				val = tempVal.Encode(oldTempVal)
				// during some step of add-index, such as in write-reorg state, this
				// key is THE temp index key.
				err = txn.GetMemBuffer().Set(key, val)
			} else if c.mayDDLMergingTempIndex() {
				// Here may have the situation:
				// DML: Writing the normal index key.
				// DDL: Writing the same normal index key, but it does not lock primary record.
				err = txn.GetMemBuffer().SetWithFlags(key, val, kv.SetNeedLocked)
			} else {
				err = txn.GetMemBuffer().Set(key, val)
			}
			if err != nil {
				return nil, err
			}
			if keyIsTempIdxKey {
				metrics.DDLAddOneTempIndexWrite(sctx.ConnectionID(), c.tblInfo.ID, false)
			}
			if len(tempKey) > 0 {
				tempVal := tablecodec.TempIndexValueElem{Value: idxVal, KeyVer: keyVer, Distinct: distinct}
				val = tempVal.Encode(oldTempVal)
				err = txn.GetMemBuffer().Set(tempKey, val)
				if err != nil {
					return nil, err
				}
				metrics.DDLAddOneTempIndexWrite(sctx.ConnectionID(), c.tblInfo.ID, true)
			}
			if !ignoreAssertion && !untouched {
				if opt.DupKeyCheck() == table.DupKeyCheckLazy && !txn.IsPessimistic() {
					err = setAssertion(txn, key, kv.AssertUnknown)
				} else {
					err = setAssertion(txn, key, kv.AssertNotExist)
				}
			}
			if err != nil {
				return nil, err
			}
			continue
		}

		var value []byte
		if allowOverwriteOfOldGlobalIndex {
			// In DeleteReorganization, overwrite Global Index keys pointing to
			// old dropped/truncated partitions.
			// Note that a partitioned table cannot be temporary table

			// Check mem buffer first. Note that it may be a tombstone
			// resulting in err == nil and len(value) == 0.
			// err == nil will also turn off lazyCheck later,
			// and skip kv.SetPresumeKeyNotExists flag, to allow
			// taking locks on already existing row.
			value, err = txn.GetMemBuffer().GetLocal(ctx, key)
			if kv.IsErrNotFound(err) {
				// Not in mem buffer, must do non-lazy read, since we must check
				// if exists now, to be able to overwrite.
				value, err = kv.GetValue(ctx, txn.GetSnapshot(), key)
				if err == nil && len(value) == 0 {
					err = kv.ErrNotExist
				}
			}
			if err == nil && len(value) != 0 {
				handle, errPart := tablecodec.DecodeHandleInIndexValue(value)
				if errPart != nil {
					return nil, errPart
				}
				if partHandle, ok := handle.(kv.PartitionHandle); ok {
					for _, id := range c.tblInfo.Partition.IDsInDDLToIgnore() {
						if id == partHandle.PartitionID {
							// Simply overwrite it
							err = setAssertion(txn, key, kv.AssertUnknown)
							if err != nil {
								return nil, err
							}
							value = nil
							break
						}
					}
				}
			}
		} else if c.tblInfo.TempTableType != model.TempTableNone {
			// Always check key for temporary table because it does not write to TiKV
			value, err = kv.GetValue(ctx, txn, key)
		} else if hasTempKey {
			// For temp index keys, we can't get the temp value from memory buffer, even if the lazy check is enabled.
			// Otherwise, it may cause the temp index value to be overwritten, leading to data inconsistency.
			var dupHandle kv.Handle
			if keyIsTempIdxKey {
				dupHandle, value, err = FetchDuplicatedHandleForTempIndexKey(ctx, key, txn, keyVer)
			} else if len(tempKey) > 0 {
				dupHandle, value, err = FetchDuplicatedHandleForTempIndexKey(ctx, tempKey, txn, keyVer)
			}
			if err != nil {
				return nil, err
			}
			if dupHandle != nil {
				return dupHandle, kv.ErrKeyExists
			}
		} else if opt.DupKeyCheck() == table.DupKeyCheckLazy {
			value, err = txn.GetMemBuffer().GetLocal(ctx, key)
		} else {
			value, err = kv.GetValue(ctx, txn, key)
		}
		if err != nil && !kv.IsErrNotFound(err) {
			return nil, err
		}

		// The key is absent, or the temp-key check found no current owner. Keep any old temp history.
		if err != nil || len(value) == 0 || hasTempKey {
			val := idxVal
			lazyCheck := opt.DupKeyCheck() == table.DupKeyCheckLazy && err != nil
			if hasTempKey {
				if keyIsTempIdxKey {
					tempVal := tablecodec.TempIndexValueElem{Value: idxVal, KeyVer: keyVer, Distinct: true}
					val = tempVal.Encode(value)
				}
				err = txn.GetMemBuffer().Set(key, val)
				if err != nil {
					return nil, err
				}
				if keyIsTempIdxKey {
					metrics.DDLAddOneTempIndexWrite(sctx.ConnectionID(), c.tblInfo.ID, false)
				}
				if len(tempKey) > 0 {
					tempVal := tablecodec.TempIndexValueElem{Value: idxVal, KeyVer: keyVer, Distinct: true}
					val = tempVal.Encode(value)
					err = txn.GetMemBuffer().Set(tempKey, val)
					if err != nil {
						return nil, err
					}
					metrics.DDLAddOneTempIndexWrite(sctx.ConnectionID(), c.tblInfo.ID, true)
				}
			} else if lazyCheck {
				flags := []kv.FlagsOp{kv.SetPresumeKeyNotExists}
				if opt.PessimisticLazyDupKeyCheck() == table.DupKeyCheckInPrewrite && txn.IsPessimistic() {
					flags = append(flags, kv.SetNeedConstraintCheckInPrewrite)
				}
				err = txn.GetMemBuffer().SetWithFlags(key, val, flags...)
			} else {
				err = txn.GetMemBuffer().Set(key, val)
			}
			if err != nil {
				return nil, err
			}

			if ignoreAssertion {
				continue
			}
			if lazyCheck && !txn.IsPessimistic() {
				err = setAssertion(txn, key, kv.AssertUnknown)
			} else {
				err = setAssertion(txn, key, kv.AssertNotExist)
			}
			if err != nil {
				return nil, err
			}
			continue
		}
		// temp index key should have been handled by FetchDuplicatedHandleForTempIndexKey.
		intest.Assert(!hasTempKey)
		handle, err := tablecodec.DecodeHandleInIndexValue(value)
		if err != nil {
			return nil, err
		}
		return handle, kv.ErrKeyExists
	}
	return nil, nil
}

// Delete removes the entry for handle h and indexedValues from KV index.
func (c *index) Delete(ctx table.MutateContext, txn kv.Transaction, indexedValue []types.Datum, h kv.Handle) error {
	indexedValues := c.getIndexedValue(indexedValue)
	evalCtx := ctx.GetExprCtx().GetEvalCtx()
	loc, ec := evalCtx.Location(), evalCtx.ErrCtx()
	for _, value := range indexedValues {
		key, distinct, err := c.GenIndexKey(ec, loc, value, h, nil)
		if err != nil {
			return err
		}

		key, tempKey, tempKeyVer := GenTempIdxKeyByState(c.idxInfo, key)
		doubleWrite := tempKeyVer == tablecodec.TempIndexKeyTypeMerge
		var originTempVal []byte
		if len(tempKey) > 0 && c.idxInfo.Unique {
			// Get the origin value of the unique temporary index key.
			// Append the new delete operations to the end of the origin value.
			originTempVal, err = getKeyInTxn(context.TODO(), txn, tempKey)
			if err != nil {
				return err
			}
		}

		fullHandle := h
		if c.idxInfo.Global {
			if _, ok := fullHandle.(kv.PartitionHandle); !ok {
				fullHandle = kv.NewPartitionHandle(c.phyTblID, h)
			}
		}
		tempValElem := tablecodec.TempIndexValueElem{Handle: fullHandle, KeyVer: tempKeyVer, Delete: true, Distinct: distinct, Global: c.idxInfo.Global}
		if distinct {
			if len(key) > 0 {
				okToDelete := true
				if c.idxInfo.BackfillState != model.BackfillStateInapplicable {
					// #52914: the delete key is covered by the new ingested key, which shouldn't be deleted.
					originVal, err := getKeyInTxn(context.TODO(), txn, key)
					if err != nil {
						return err
					}
					if len(originVal) > 0 {
						oh, err := tablecodec.DecodeHandleInIndexValue(originVal)
						if err != nil {
							return err
						}
						// Global index values always encode the partition ID (returning a `PartitionHandle`),
						// while DML callers pass a bare handle. `PartitionHandle.Equal` compares partition IDs
						// only when both sides are `PartitionHandle`s.
						if !fullHandle.Equal(oh) {
							okToDelete = false
						}
					}
				}
				if okToDelete {
					err = txn.GetMemBuffer().DeleteWithFlags(key, kv.SetNeedLocked)
					if err != nil {
						return err
					}
				}
			}
			if len(tempKey) > 0 {
				// Append to the end of the origin value for distinct value.
				tempVal := tempValElem.Encode(originTempVal)
				err = txn.GetMemBuffer().Set(tempKey, tempVal)
				if err != nil {
					return err
				}
				metrics.DDLAddOneTempIndexWrite(ctx.ConnectionID(), c.tblInfo.ID, doubleWrite)
			}
		} else {
			if len(key) > 0 {
				if c.mayDDLMergingTempIndex() {
					// Here may have the situation:
					// DML: Deleting the normal index key.
					// DDL: Writing the same normal index key, but it does not lock primary record.
					// In this case, we should lock the index key in DML to grantee the serialization.
					err = txn.GetMemBuffer().DeleteWithFlags(key, kv.SetNeedLocked)
				} else {
					err = txn.GetMemBuffer().Delete(key)
				}
				if err != nil {
					return err
				}
			}
			if len(tempKey) > 0 {
				tempVal := tempValElem.Encode(nil)
				err = txn.GetMemBuffer().Set(tempKey, tempVal)
				if err != nil {
					return err
				}
				metrics.DDLAddOneTempIndexWrite(ctx.ConnectionID(), c.tblInfo.ID, doubleWrite)
			}
		}
		if c.idxInfo.State == model.StatePublic {
			// If the index is in public state, delete this index means it must exists.
			err = setAssertion(txn, key, kv.AssertExist)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// mayDDLMergingTempIndex checks whether the DDL worker may be merging the temporary index to the normal index.
// In most times, if an index is not unique, its primary record is assumed to be mutated and locked.
// The only exception is when the DDL worker is merging the temporary index in fast reorging,
// the DDL txn will not lock the primary record to reduce unnecessary conflicts.
// At this time, the index record should be locked in force
// to make sure the serialization between the DDL and DML transactions.
func (c *index) mayDDLMergingTempIndex() bool {
	return c.idxInfo.BackfillState == model.BackfillStateReadyToMerge ||
		c.idxInfo.BackfillState == model.BackfillStateMerging
}

func (c *index) GenIndexKVIter(ec errctx.Context, loc *time.Location, indexedValue []types.Datum,
	h kv.Handle, handleRestoreData []types.Datum) table.IndexKVGenerator {
	var mvIndexValues [][]types.Datum
	if c.Meta().MVIndex {
		mvIndexValues = c.getIndexedValue(indexedValue)
		return table.NewMultiValueIndexKVGenerator(c, ec, loc, h, handleRestoreData, mvIndexValues)
	}
	return table.NewPlainIndexKVGenerator(c, ec, loc, h, handleRestoreData, indexedValue)
}

// GenTempIdxKeyByState is used to get the key version and the temporary key.
// The tempKeyVer means the temp index key/value version.
func GenTempIdxKeyByState(indexInfo *model.IndexInfo, indexKey kv.Key) (key, tempKey kv.Key, tempKeyVer byte) {
	if indexInfo.State != model.StatePublic {
		switch indexInfo.BackfillState {
		case model.BackfillStateInapplicable:
			return indexKey, nil, tablecodec.TempIndexKeyTypeNone
		case model.BackfillStateRunning:
			// Write to the temporary index.
			tablecodec.IndexKey2TempIndexKey(indexKey)
			// Transactions in DeleteOnly/WriteOnly commit before the backfill snapshot,
			// so their temp index writes must not be replayed on merge.
			if indexInfo.State == model.StateDeleteOnly || indexInfo.State == model.StateWriteOnly {
				return nil, indexKey, tablecodec.TempIndexKeyTypeDelete
			}
			return nil, indexKey, tablecodec.TempIndexKeyTypeBackfill
		case model.BackfillStateReadyToMerge, model.BackfillStateMerging:
			// Double write
			tmp := make([]byte, len(indexKey))
			copy(tmp, indexKey)
			tablecodec.IndexKey2TempIndexKey(tmp)
			return indexKey, tmp, tablecodec.TempIndexKeyTypeMerge
		}
	}
	return indexKey, nil, tablecodec.TempIndexKeyTypeNone
}

func (c *index) Exist(ec errctx.Context, loc *time.Location, txn kv.Transaction, indexedValue []types.Datum, h kv.Handle) (bool, kv.Handle, error) {
	indexedValues := c.getIndexedValue(indexedValue)
	for _, val := range indexedValues {
		key, distinct, err := c.GenIndexKey(ec, loc, val, h, nil)
		if err != nil {
			return false, nil, err
		}

		// If index current is in creating status and using ingest mode, we need first
		// check key exist status in temp index.
		key, tempKey, keyVer := GenTempIdxKeyByState(c.idxInfo, key)
		if len(tempKey) > 0 {
			key = tempKey
		}

		if distinct {
			dupHandle, err := FetchDuplicatedHandle(context.Background(), key, txn, keyVer)
			if err != nil {
				return false, nil, err
			}
			if dupHandle == nil || !dupHandle.Equal(h) {
				return false, nil, nil
			}
			continue
		}

		val, err := getKeyInTxn(context.Background(), txn, key)
		if err != nil {
			return false, nil, err
		}
		if len(tempKey) > 0 {
			tempVal, err := tablecodec.DecodeTempIndexValue(val)
			if err != nil {
				return false, nil, err
			}
			if tempVal.IsEmpty() || tempVal.Current().Delete {
				return false, nil, nil
			}
			continue
		}
		if len(val) == 0 {
			return false, nil, nil
		}
		continue
	}
	return true, h, nil
}

// FetchDuplicatedHandle is used to find the duplicated row's handle for a given unique index key.
func FetchDuplicatedHandle(ctx context.Context, key kv.Key,
	txn kv.Transaction, readerTempKeyVer byte) (dupHandle kv.Handle, err error) {
	if tablecodec.IsTempIndexKey(key) {
		dupHandle, _, err := FetchDuplicatedHandleForTempIndexKey(ctx, key, txn, readerTempKeyVer)
		return dupHandle, err
	}
	// The index key is not from temp index.
	val, err := getKeyInTxn(ctx, txn, key)
	if err != nil || len(val) == 0 {
		return nil, err
	}
	return tablecodec.DecodeHandleInIndexValue(val)
}

// FetchDuplicatedHandleForTempIndexKey is used to find the duplicated row's handle for a given unique index key.
// It is used when the index key is from temp index.
// The function will check the temp index key first, if not found, it will check the origin index key.
// readerTempKeyVer is derived from the caller's index state by GenTempIdxKeyByState.
func FetchDuplicatedHandleForTempIndexKey(ctx context.Context, tempKey kv.Key,
	txn kv.Transaction, readerTempKeyVer byte) (dupHandle kv.Handle, oldVal []byte, err error) {
	tempRawVal, err := getKeyInTxn(ctx, txn, tempKey)
	if err != nil {
		return nil, tempRawVal, err
	}
	if tempRawVal == nil {
		dupHandle, err = fetchOriginDuplicatedHandle(ctx, tempKey, txn)
		return dupHandle, nil, err
	}
	dupHandle, err = resolveTempIndexOwner(ctx, tempKey, txn, readerTempKeyVer, tempRawVal)
	return dupHandle, tempRawVal, err
}

func resolveTempIndexOwner(ctx context.Context, tempKey kv.Key, txn kv.Transaction,
	readerTempKeyVer byte, tempRawVal []byte) (kv.Handle, error) {
	// Decode into contiguous storage to avoid a heap allocation per operation.
	tempVal := make([]tablecodec.TempIndexValueElem, 0, 8)
	for len(tempRawVal) > 0 {
		var elem tablecodec.TempIndexValueElem
		var err error
		tempRawVal, err = elem.DecodeOne(tempRawVal)
		if err != nil {
			return nil, err
		}
		tempVal = append(tempVal, elem)
	}
	curElem := &tempVal[len(tempVal)-1]
	normalKeyIsCurrent := curElem.KeyVer == tablecodec.TempIndexKeyTypeMerge ||
		(curElem.KeyVer == tablecodec.TempIndexKeyTypeDelete && readerTempKeyVer == tablecodec.TempIndexKeyTypeMerge)
	if curElem.Delete || normalKeyIsCurrent {
		originHandle, err := fetchOriginDuplicatedHandle(ctx, tempKey, txn)
		if err != nil {
			return nil, err
		}
		if !curElem.Delete {
			// Temporary INSERTs can survive merge, while Inapplicable writers change only the normal key.
			return originHandle, nil
		}
		if originHandle == nil {
			return findPendingTempIndexInsert(tempVal, originHandle, readerTempKeyVer)
		}
		if originHandle.Equal(curElem.Handle) {
			if normalKeyIsCurrent {
				// Merge-state deletes remove the normal key. A double-writing
				// reader can also trust pre-reorg deletes because a rollback from
				// Running never advances to ReadyToMerge or Merging.
				return originHandle, nil
			}
			// Running deletes, including rollback d markers, can leave a stale normal key.
			return findPendingTempIndexInsert(tempVal, originHandle, readerTempKeyVer)
		}
		// A newer delete for another handle does not supersede this owner's history.
		// Its row may still exist after moving to a different indexed value.
		for i := len(tempVal) - 2; i >= 0; i-- {
			elem := &tempVal[i]
			if !elem.Delete {
				elem.Handle, err = tablecodec.DecodeHandleInIndexValue(elem.Value)
				if err != nil {
					return nil, err
				}
			}
			if !originHandle.Equal(elem.Handle) {
				continue
			}
			if elem.Delete && elem.KeyVer != tablecodec.TempIndexKeyTypeMerge &&
				(elem.KeyVer != tablecodec.TempIndexKeyTypeDelete || readerTempKeyVer != tablecodec.TempIndexKeyTypeMerge) {
				return findPendingTempIndexInsert(tempVal, originHandle, readerTempKeyVer)
			}
			break
		}
		// A different-handle delete can also leave a stale normal key for a missing row.
		tableID := tablecodec.DecodeTableID(tempKey)
		recPrefix := tablecodec.GenTableRecordPrefix(tableID)
		rowKey := tablecodec.EncodeRecordKey(recPrefix, originHandle)
		rowVal, err := getKeyInTxn(ctx, txn, rowKey)
		if err != nil {
			return nil, err
		}
		if rowVal == nil {
			return findPendingTempIndexInsert(tempVal, originHandle, readerTempKeyVer)
		}
		// The row exists. This is the duplicated key.
		return originHandle, nil
	}
	// The value in temp index is not the delete marker.
	return tablecodec.DecodeHandleInIndexValue(curElem.Value)
}

// Before merge, a delete can hide another handle's pending insert when the
// normal key is absent or stale. Older merge workers can leave the same
// history after a normal-only writer has already freed the key.
func findPendingTempIndexInsert(history []tablecodec.TempIndexValueElem, staleOwner kv.Handle, readerTempKeyVer byte) (kv.Handle, error) {
	if len(history) == 1 ||
		(readerTempKeyVer != tablecodec.TempIndexKeyTypeDelete && readerTempKeyVer != tablecodec.TempIndexKeyTypeBackfill) {
		return nil, nil
	}

	var overwritten *kv.HandleMap
	for i := len(history) - 1; i >= 0; i-- {
		elem := &history[i]
		if elem.Handle == nil {
			var err error
			elem.Handle, err = tablecodec.DecodeHandleInIndexValue(elem.Value)
			if err != nil {
				return nil, err
			}
		}
		// Double writes supersede earlier puts just like deletes.
		if elem.Delete || elem.KeyVer == tablecodec.TempIndexKeyTypeMerge {
			if overwritten != nil {
				overwritten.Set(elem.Handle, struct{}{})
			}
			continue
		}
		if staleOwner != nil && staleOwner.Equal(elem.Handle) {
			continue
		}
		// For a single put followed by deletes, compare handles directly.
		if i == 0 && overwritten == nil {
			for _, later := range history[1:] {
				if later.Handle.Equal(elem.Handle) {
					return nil, nil
				}
			}
			return elem.Handle, nil
		}
		if overwritten == nil {
			overwritten = kv.NewHandleMap()
			for _, later := range history[i+1:] {
				overwritten.Set(later.Handle, struct{}{})
			}
		}
		if _, ok := overwritten.Get(elem.Handle); !ok {
			return elem.Handle, nil
		}
	}
	return nil, nil
}

func fetchOriginDuplicatedHandle(ctx context.Context, tempKey kv.Key, txn kv.Transaction) (kv.Handle, error) {
	originKey := tempKey.Clone()
	tablecodec.TempIndexKey2IndexKey(originKey)
	originVal, err := getKeyInTxn(ctx, txn, originKey)
	if err != nil || originVal == nil {
		return nil, err
	}
	return tablecodec.DecodeHandleInIndexValue(originVal)
}

// getKeyInTxn gets the value of the key in the transaction, and ignore the ErrNotExist error.
func getKeyInTxn(ctx context.Context, txn kv.Transaction, key kv.Key) ([]byte, error) {
	val, err := kv.GetValue(ctx, txn, key)
	if err != nil {
		if kv.IsErrNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return val, nil
}

// FetchValues implements table.Index interface.
func (c *index) FetchValues(r []types.Datum, vals []types.Datum) ([]types.Datum, error) {
	return fetchIndexRow(c.idxInfo, r, vals, nil)
}

func fetchIndexRow(idxInfo *model.IndexInfo, r, vals []types.Datum, opt table.IndexRowLayoutOption) ([]types.Datum, error) {
	idxCols := idxInfo.EntryColumns()
	if len(opt) != 0 {
		// The layout is only used to delete the index entry, which only needs the key.
		idxCols = idxInfo.Columns
	}
	needLength := len(idxCols)
	if vals == nil || cap(vals) < needLength {
		vals = make([]types.Datum, needLength)
	}
	vals = vals[:needLength]
	// If the context has extra info, use the extra layout info to get index columns.
	if len(opt) != 0 {
		intest.Assert(len(opt) == needLength, "offsets length is not equal to index columns length, offset len: %d, index len: %d", len(opt), needLength)
		for i, offset := range opt {
			if offset < 0 || offset > len(r) {
				return nil, table.ErrIndexOutBound.GenWithStackByArgs(idxInfo.Name, offset, r)
			}
			vals[i] = r[offset]
		}
		return vals, nil
	}
	// Otherwise use the full column layout.
	for i, ic := range idxCols {
		if ic.Offset < 0 || ic.Offset >= len(r) {
			return nil, table.ErrIndexOutBound.GenWithStackByArgs(ic.Name, ic.Offset, r)
		}
		vals[i] = r[ic.Offset]
	}
	return vals, nil
}

// FindChangingCol finds the changing column in idxInfo.
func FindChangingCol(cols []*table.Column, idxInfo *model.IndexInfo) *table.Column {
	for _, ic := range idxInfo.Columns {
		if col := cols[ic.Offset]; col.ChangeStateInfo != nil {
			return col
		}
	}
	return nil
}

// IsIndexWritable check whether the index is writable.
func IsIndexWritable(idx table.Index) bool {
	s := idx.Meta().State
	if s != model.StateDeleteOnly && s != model.StateDeleteReorganization {
		return true
	}
	return false
}

// BuildRowcodecColInfoForIndexColumns builds []rowcodec.ColInfo for the given index.
// The result can be used for decoding index key-values. It has one item for each of
// idxInfo.EntryColumns().
func BuildRowcodecColInfoForIndexColumns(idxInfo *model.IndexInfo, tblInfo *model.TableInfo) []rowcodec.ColInfo {
	colInfo := make([]rowcodec.ColInfo, 0, idxInfo.EntryColumnCount())
	for _, idxCol := range idxInfo.EntryColumns() {
		col := tblInfo.Columns[idxCol.Offset]
		ft := model.GetIdxChangingFieldType(idxCol, col).Clone()
		colInfo = append(colInfo, rowcodec.ColInfo{
			ID:         col.ID,
			IsPKHandle: tblInfo.PKIsHandle && mysql.HasPriKeyFlag(ft.GetFlag()),
			Ft:         ft,
		})
	}
	return colInfo
}

// FillMissingValForIndexColumns sets MissingVal of the columns that some index entries do not
// have. colInfos is the result of BuildRowcodecColInfoForIndexColumns.
func FillMissingValForIndexColumns(ctx expression.BuildContext, idxInfo *model.IndexInfo, tblInfo *model.TableInfo, colInfos []rowcodec.ColInfo) error {
	for i, idxCol := range idxInfo.IncludeColumns {
		if !idxCol.AddedLater {
			continue
		}
		d, err := table.GetColOriginDefaultValueWithoutStrictSQLMode(ctx, tblInfo.Columns[idxCol.Offset])
		if err != nil {
			return err
		}
		evalCtx := ctx.GetEvalCtx()
		val, err := tablecodec.EncodeValue(evalCtx.Location(), nil, d)
		ec := evalCtx.ErrCtx()
		if err = ec.HandleError(err); err != nil {
			return err
		}
		colInfos[len(idxInfo.Columns)+i].MissingVal = val
	}
	return nil
}

// BuildFieldTypesForIndexColumns builds the index columns field types.
func BuildFieldTypesForIndexColumns(idxInfo *model.IndexInfo, tblInfo *model.TableInfo) []*types.FieldType {
	tps := make([]*types.FieldType, 0, idxInfo.EntryColumnCount())
	for _, idxCol := range idxInfo.EntryColumns() {
		col := tblInfo.Columns[idxCol.Offset]
		tps = append(tps, rowcodec.FieldTypeFromModelColumn(col))
	}
	return tps
}

// TryAppendCommonHandleRowcodecColInfos tries to append common handle columns to `colInfo`.
func TryAppendCommonHandleRowcodecColInfos(colInfo []rowcodec.ColInfo, tblInfo *model.TableInfo) []rowcodec.ColInfo {
	if !tblInfo.IsCommonHandle || tblInfo.CommonHandleVersion == 0 {
		return colInfo
	}
	if pkIdx := FindPrimaryIndex(tblInfo); pkIdx != nil {
		for _, idxCol := range pkIdx.Columns {
			col := tblInfo.Columns[idxCol.Offset]
			colInfo = append(colInfo, rowcodec.ColInfo{
				ID: col.ID,
				Ft: rowcodec.FieldTypeFromModelColumn(col),
			})
		}
	}
	return colInfo
}

// GenIndexValueFromIndex generate index value from index. It only has the values of the key columns.
func GenIndexValueFromIndex(key []byte, value []byte, tblInfo *model.TableInfo, idxInfo *model.IndexInfo) ([]string, error) {
	idxColLen := len(idxInfo.Columns)
	colInfos := BuildRowcodecColInfoForIndexColumns(idxInfo, tblInfo)
	values, err := tablecodec.DecodeIndexKV(key, value, idxColLen, tablecodec.HandleNotNeeded, colInfos)
	if err != nil {
		return nil, errors.Trace(err)
	}
	valueStr := make([]string, 0, idxColLen)
	for i, val := range values[:idxColLen] {
		d, err := tablecodec.DecodeColumnValue(val, colInfos[i].Ft, time.Local)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if idxInfo.HasIncludeColumns() {
			// The complete value of a prefix key column is read if it is also an included column.
			tablecodec.TruncateIndexValue(&d, idxInfo.Columns[i], tblInfo.Columns[idxInfo.Columns[i].Offset])
		}
		str, err := d.ToString()
		if err != nil {
			str = string(val)
		}
		if types.IsBinaryStr(colInfos[i].Ft) || types.IsTypeBit(colInfos[i].Ft) {
			str = util.FmtNonASCIIPrintableCharToHex(str, len(str), true)
		}
		valueStr = append(valueStr, str)
	}

	return valueStr, nil
}

// ExtractColumnsFromCondition returns the columns that are referenced in the index condition expression.
// If `includeColumnsReferencedByVirtualGeneratedColumns` is true, it will recursively extract the columns from the virtual generated columns.
// The returned columns might be duplicated.
func ExtractColumnsFromCondition(ctx expression.BuildContext, idxInfo *model.IndexInfo, tblInfo *model.TableInfo, includeColumnsReferencedByVirtualGeneratedColumns bool) ([]*model.IndexColumn, error) {
	if len(idxInfo.ConditionExprString) == 0 {
		return nil, nil
	}

	expr, err := expression.ParseSimpleExpr(ctx, idxInfo.ConditionExprString, expression.WithTableInfo("", tblInfo))
	if err != nil {
		return nil, err
	}
	return extractColumnsFromExpr(expr, tblInfo, includeColumnsReferencedByVirtualGeneratedColumns)
}

// DedupIndexColumns deduplicates the index columns based on their Offset.
func DedupIndexColumns(cols []*model.IndexColumn) []*model.IndexColumn {
	if len(cols) <= 1 {
		return cols
	}

	seen := make(map[int]struct{}, len(cols))
	result := make([]*model.IndexColumn, 0, len(cols))
	for _, col := range cols {
		if _, found := seen[col.Offset]; !found {
			seen[col.Offset] = struct{}{}
			result = append(result, col)
		}
	}
	return result
}

// extractColumnsFromExpr extracts the columns from the given expression.
// If `includeVirtualGeneratedColumn` is true, it will recursively extract the columns from the virtual generated columns.
// The returned columns might be duplicated.
func extractColumnsFromExpr(expr expression.Expression, tblInfo *model.TableInfo, includeVirtualGeneratedColumn bool) ([]*model.IndexColumn, error) {
	var neededCols []*model.IndexColumn
	cols := expression.ExtractColumns(expr)
	for _, col := range cols {
		if tblInfo.Columns[col.Index].IsVirtualGenerated() {
			if includeVirtualGeneratedColumn {
				depCols, err := extractColumnsFromExpr(col.VirtualExpr, tblInfo, includeVirtualGeneratedColumn)
				if err != nil {
					return nil, err
				}

				neededCols = append(neededCols, depCols...)
			}

			neededCols = append(neededCols, &model.IndexColumn{
				Name:   tblInfo.Columns[col.Index].Name,
				Offset: col.Index,
			})
		} else {
			neededCols = append(neededCols, &model.IndexColumn{
				Name:   tblInfo.Columns[col.Index].Name,
				Offset: col.Index,
			})
		}
	}

	return neededCols, nil
}

func init() {
	evalCtx := exprstatic.NewEvalContext(
		exprstatic.WithSQLMode(mysql.ModeNone),
		exprstatic.WithTypeFlags(types.DefaultStmtFlags),
		exprstatic.WithErrLevelMap(stmtctx.DefaultStmtErrLevels),
	)

	planCacheTracker := contextutil.NewPlanCacheTracker(contextutil.IgnoreWarn)

	indexConditionECtx = exprstatic.NewExprContext(
		exprstatic.WithEvalCtx(evalCtx),
		exprstatic.WithPlanCacheTracker(&planCacheTracker),
	)
}

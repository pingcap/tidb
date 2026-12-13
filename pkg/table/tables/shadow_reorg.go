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

package tables

import (
	"context"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
)

// BuildShadowTargetTableInfo constructs the final target TableInfo for a
// shadow-table MODIFY COLUMN rewrite. The resulting TableInfo has ID set to
// ShadowTableID, ShadowReorg cleared, OldCol updated with ChangingCol's
// FieldType/attributes, ChangingCol removed, and only public indexes kept.
func BuildShadowTargetTableInfo(tblInfo *model.TableInfo) (*model.TableInfo, error) {
	sr := tblInfo.ShadowReorg
	if sr == nil {
		return nil, errors.New("table does not have active ShadowReorg info")
	}
	target := tblInfo.Clone()
	target.ID = sr.ShadowTableID
	target.ShadowReorg = nil

	var oldCol, changingCol *model.ColumnInfo
	changingIdx := -1
	for i, c := range target.Columns {
		if c.ID == sr.OldColID {
			oldCol = c
		}
		if c.ID == sr.ChangingColID {
			changingCol = c
			changingIdx = i
		}
	}
	if oldCol == nil || changingCol == nil {
		return nil, errors.Errorf("shadow reorg columns not found: old=%d changing=%d", sr.OldColID, sr.ChangingColID)
	}

	// Preserve key/auto flags from oldCol while adopting changingCol's target FieldType.
	const keyFlagMask = mysql.PriKeyFlag | mysql.UniqueKeyFlag | mysql.MultipleKeyFlag | mysql.AutoIncrementFlag
	preservedKeyFlags := oldCol.GetFlag() & keyFlagMask
	oldCol.FieldType = changingCol.FieldType
	oldCol.SetFlag((changingCol.GetFlag() &^ keyFlagMask) | preservedKeyFlags)
	oldCol.DefaultValue = changingCol.DefaultValue
	oldCol.DefaultValueBit = changingCol.DefaultValueBit
	oldCol.DefaultIsExpr = changingCol.DefaultIsExpr
	oldCol.Comment = changingCol.Comment
	oldCol.Version = changingCol.Version
	oldCol.ChangeStateInfo = nil
	oldCol.State = model.StatePublic
	// Preserve original default value if oldCol already had one and changingCol does not.
	if oldCol.OriginDefaultValue == nil {
		oldCol.OriginDefaultValue = changingCol.OriginDefaultValue
		oldCol.OriginDefaultValueBit = changingCol.OriginDefaultValueBit
	}

	// Remove the temporary changing column and re-compact column offsets.
	target.Columns = append(target.Columns[:changingIdx], target.Columns[changingIdx+1:]...)
	for i, c := range target.Columns {
		c.Offset = i
	}

	// Keep only public indexes; drop temporary changing indexes.
	publicIndices := make([]*model.IndexInfo, 0, len(target.Indices))
	for _, idx := range target.Indices {
		if idx.State != model.StatePublic {
			continue
		}
		for _, ic := range idx.Columns {
			if ic.Offset > changingIdx {
				ic.Offset--
			}
		}
		publicIndices = append(publicIndices, idx)
	}
	target.Indices = publicIndices
	return target, nil
}

// BuildShadowTargetTable builds an executable TableCommon for ShadowTableID.
func BuildShadowTargetTable(tblInfo *model.TableInfo) (*TableCommon, error) {
	targetInfo, err := BuildShadowTargetTableInfo(tblInfo)
	if err != nil {
		return nil, err
	}
	tbl, err := TableFromMeta(autoid.NewAllocators(targetInfo.SepAutoInc()), targetInfo)
	if err != nil {
		return nil, err
	}
	tc, ok := tbl.(*TableCommon)
	if !ok {
		return nil, errors.Errorf("unexpected shadow table type %T", tbl)
	}
	return tc, nil
}

func (t *TableCommon) hasWritableShadowIndices(shadowTbl *TableCommon) bool {
	for _, idx := range shadowTbl.Indices() {
		if !IsIndexWritable(idx) || idx.Meta().IsColumnarIndex() {
			continue
		}
		if shadowTbl.meta.IsCommonHandle && idx.Meta().Primary {
			continue
		}
		return true
	}
	return false
}

// syncShadowReorgPut mirrors an AddRecord or UpdateRecord into DeltaTableID
// (during WriteOnly / WriteReorganization) or ShadowTableID (during DeleteReorganization).
func (t *TableCommon) syncShadowReorgPut(sctx table.MutateContext, txn kv.Transaction, h kv.Handle, row []types.Datum) error {
	sr := t.meta.ShadowReorg
	if sr == nil {
		return nil
	}
	memBuffer := txn.GetMemBuffer()
	sh := memBuffer.Staging()
	defer memBuffer.Cleanup(sh)

	switch sr.State {
	case model.StateWriteOnly, model.StateWriteReorganization:
		deltaKey := tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(sr.DeltaTableID), h)
		if err := memBuffer.Set(deltaKey, []byte{1}); err != nil {
			return err
		}
	case model.StateDeleteReorganization:
		if err := t.doubleWriteShadowPut(sctx, txn, h, row); err != nil {
			return err
		}
	default:
		return nil
	}
	memBuffer.Release(sh)
	return nil
}

// syncShadowReorgDelete mirrors a RemoveRecord into DeltaTableID or ShadowTableID.
func (t *TableCommon) syncShadowReorgDelete(sctx table.MutateContext, txn kv.Transaction, h kv.Handle) error {
	sr := t.meta.ShadowReorg
	if sr == nil {
		return nil
	}
	memBuffer := txn.GetMemBuffer()
	sh := memBuffer.Staging()
	defer memBuffer.Cleanup(sh)

	switch sr.State {
	case model.StateWriteOnly, model.StateWriteReorganization:
		deltaKey := tablecodec.EncodeRecordKey(tablecodec.GenTableRecordPrefix(sr.DeltaTableID), h)
		if err := memBuffer.Set(deltaKey, []byte{1}); err != nil {
			return err
		}
	case model.StateDeleteReorganization:
		if err := t.doubleWriteShadowDelete(sctx, txn, h); err != nil {
			return err
		}
	default:
		return nil
	}
	memBuffer.Release(sh)
	return nil
}

func (t *TableCommon) doubleWriteShadowPut(sctx table.MutateContext, txn kv.Transaction, h kv.Handle, row []types.Datum) error {
	shadowTbl, err := BuildShadowTargetTable(t.meta)
	if err != nil {
		return err
	}
	sr := t.meta.ShadowReorg
	shadowKey := shadowTbl.RecordKey(h)

	// If shadow table has secondary indexes, remove any previous shadow index
	// entries belonging to the existing shadow row first to prevent orphan keys.
	if t.hasWritableShadowIndices(shadowTbl) {
		if err := removeExistingShadowRowIndices(sctx, txn, shadowTbl, h, shadowKey); err != nil {
			return err
		}
	}

	// Construct the final shadow row datum slice (with OldCol replaced by cast ChangingCol value).
	shadowRow, err := buildShadowRowDatums(sctx, t, shadowTbl, sr, row)
	if err != nil {
		return err
	}

	// Encode and write shadow row data.
	colIDs := make([]int64, 0, len(shadowTbl.WritableCols()))
	vals := make([]types.Datum, 0, len(shadowTbl.WritableCols()))
	for _, col := range shadowTbl.WritableCols() {
		if col.IsGenerated() && !col.GeneratedStored {
			continue
		}
		if col.Offset < len(shadowRow) {
			colIDs = append(colIDs, col.ID)
			vals = append(vals, shadowRow[col.Offset])
		}
	}
	evalCtx := sctx.GetExprCtx().GetEvalCtx()
	tc := evalCtx.TypeCtx()
	rowCfg := sctx.GetRowEncodingConfig()
	rd := rowcodec.Encoder{Enable: true}
	var checksum rowcodec.Checksum = rowcodec.NoChecksum{}
	if rowCfg.IsRowLevelChecksumEnabled {
		checksum = rowcodec.RawChecksum{Handle: h}
	}
	encoded, err := rd.Encode(tc.Location(), colIDs, vals, checksum, nil)
	if err != nil {
		return err
	}
	if err := txn.GetMemBuffer().Set(shadowKey, encoded); err != nil {
		return err
	}

	if t.hasWritableShadowIndices(shadowTbl) {
		createOpt := &table.CreateIdxOpt{}
		if _, err := shadowTbl.addIndices(sctx, h, shadowRow, txn, createOpt); err != nil {
			return err
		}
	}
	return nil
}

func (t *TableCommon) doubleWriteShadowDelete(sctx table.MutateContext, txn kv.Transaction, h kv.Handle) error {
	shadowTbl, err := BuildShadowTargetTable(t.meta)
	if err != nil {
		return err
	}
	shadowKey := shadowTbl.RecordKey(h)
	if t.hasWritableShadowIndices(shadowTbl) {
		if err := removeExistingShadowRowIndices(sctx, txn, shadowTbl, h, shadowKey); err != nil {
			return err
		}
	}
	return txn.GetMemBuffer().Delete(shadowKey)
}

func removeExistingShadowRowIndices(
	sctx table.MutateContext,
	txn kv.Transaction,
	shadowTbl *TableCommon,
	h kv.Handle,
	shadowKey kv.Key,
) error {
	val, err := txn.Get(context.Background(), shadowKey)
	if kv.IsErrNotFound(err) || len(val.Value) == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	cols := shadowTbl.Cols()
	colMap := make(map[int64]*types.FieldType, len(cols))
	for _, c := range cols {
		colMap[c.ID] = &c.FieldType
	}
	loc := sctx.GetExprCtx().GetEvalCtx().Location()
	rowMap, err := tablecodec.DecodeRowToDatumMap(val.Value, colMap, loc)
	if err != nil {
		return err
	}
	oldShadowRow := make([]types.Datum, len(cols))
	if shadowTbl.meta.PKIsHandle {
		for _, c := range cols {
			if mysql.HasPriKeyFlag(c.GetFlag()) {
				if mysql.HasUnsignedFlag(c.GetFlag()) {
					oldShadowRow[c.Offset] = types.NewUintDatum(uint64(h.IntValue()))
				} else {
					oldShadowRow[c.Offset] = types.NewIntDatum(h.IntValue())
				}
			}
		}
	} else if shadowTbl.meta.IsCommonHandle {
		if err := fillCommonHandleDatums(shadowTbl.meta, h, oldShadowRow, loc); err != nil {
			return err
		}
	}
	for _, c := range cols {
		if !oldShadowRow[c.Offset].IsNull() {
			continue
		}
		if d, ok := rowMap[c.ID]; ok {
			oldShadowRow[c.Offset] = d
		} else {
			d, err := table.GetColOriginDefaultValue(sctx.GetExprCtx(), c.ToInfo())
			if err != nil {
				return err
			}
			oldShadowRow[c.Offset] = d
		}
	}
	return shadowTbl.removeRowIndices(sctx, txn, h, oldShadowRow, &table.RemoveRecordOpt{})
}

func fillCommonHandleDatums(tblInfo *model.TableInfo, h kv.Handle, row []types.Datum, loc *time.Location) error {
	pkIdx := FindPrimaryIndex(tblInfo)
	if pkIdx == nil {
		return nil
	}
	pkColIDs := make([]int64, 0, len(pkIdx.Columns))
	colMap := make(map[int64]*types.FieldType, len(pkIdx.Columns))
	for _, ic := range pkIdx.Columns {
		c := tblInfo.Columns[ic.Offset]
		pkColIDs = append(pkColIDs, c.ID)
		colMap[c.ID] = &c.FieldType
	}
	datumMap, err := tablecodec.DecodeHandleToDatumMap(h, pkColIDs, colMap, loc, nil)
	if err != nil {
		return err
	}
	for _, ic := range pkIdx.Columns {
		c := tblInfo.Columns[ic.Offset]
		if d, ok := datumMap[c.ID]; ok {
			row[c.Offset] = d
		}
	}
	return nil
}

func buildShadowRowDatums(
	sctx table.MutateContext,
	oldTbl *TableCommon,
	shadowTbl *TableCommon,
	sr *model.ShadowReorgInfo,
	oldRow []types.Datum,
) ([]types.Datum, error) {
	var oldCol, changingCol *table.Column
	for _, c := range oldTbl.Columns {
		if c.ID == sr.OldColID {
			oldCol = c
		}
		if c.ID == sr.ChangingColID {
			changingCol = c
		}
	}
	if oldCol == nil || changingCol == nil {
		return nil, errors.Errorf("shadow reorg columns not found: old=%d changing=%d", sr.OldColID, sr.ChangingColID)
	}

	var castVal types.Datum
	if changingCol.Offset < len(oldRow) && !oldRow[changingCol.Offset].IsNull() {
		castVal = oldRow[changingCol.Offset]
	} else if oldCol.Offset < len(oldRow) {
		var err error
		castVal, err = table.CastColumnValue(sctx.GetExprCtx(), oldRow[oldCol.Offset], changingCol.ColumnInfo, false, false)
		if err != nil {
			return nil, err
		}
	} else {
		castVal.SetNull()
	}

	shadowCols := shadowTbl.Cols()
	shadowRow := make([]types.Datum, len(shadowCols))
	for _, sc := range shadowCols {
		if sc.ID == sr.OldColID {
			shadowRow[sc.Offset] = castVal
			continue
		}
		// Find matching column in oldTbl.
		for _, oc := range oldTbl.Columns {
			if oc.ID == sc.ID {
				if oc.Offset < len(oldRow) {
					shadowRow[sc.Offset] = oldRow[oc.Offset]
				} else {
					d, err := table.GetColOriginDefaultValue(sctx.GetExprCtx(), sc.ToInfo())
					if err != nil {
						return nil, err
					}
					shadowRow[sc.Offset] = d
				}
				break
			}
		}
	}
	return shadowRow, nil
}

// SyncShadowHandleFromOld synchronizes a single handle from oldTbl to its active
// ShadowTableID inside txn (used by DDL delta catch-up in StateDeleteReorganization).
func SyncShadowHandleFromOld(sctx table.MutateContext, txn kv.Transaction, oldTbl *TableCommon, h kv.Handle) error {
	sr := oldTbl.meta.ShadowReorg
	if sr == nil {
		return nil
	}
	oldKey := oldTbl.RecordKey(h)
	val, err := txn.Get(context.Background(), oldKey)
	if kv.IsErrNotFound(err) {
		return oldTbl.doubleWriteShadowDelete(sctx, txn, h)
	}
	if err != nil {
		return err
	}
	cols := oldTbl.Cols()
	colMap := make(map[int64]*types.FieldType, len(cols))
	for _, c := range cols {
		colMap[c.ID] = &c.FieldType
	}
	loc := sctx.GetExprCtx().GetEvalCtx().Location()
	rowMap, err := tablecodec.DecodeRowToDatumMap(val.Value, colMap, loc)
	if err != nil {
		return err
	}
	oldRow := make([]types.Datum, len(cols))
	if oldTbl.meta.PKIsHandle {
		for _, c := range cols {
			if mysql.HasPriKeyFlag(c.GetFlag()) {
				if mysql.HasUnsignedFlag(c.GetFlag()) {
					oldRow[c.Offset] = types.NewUintDatum(uint64(h.IntValue()))
				} else {
					oldRow[c.Offset] = types.NewIntDatum(h.IntValue())
				}
			}
		}
	} else if oldTbl.meta.IsCommonHandle {
		if err := fillCommonHandleDatums(oldTbl.meta, h, oldRow, loc); err != nil {
			return err
		}
	}
	for _, c := range cols {
		if !oldRow[c.Offset].IsNull() {
			continue
		}
		if d, ok := rowMap[c.ID]; ok {
			oldRow[c.Offset] = d
		} else {
			d, err := table.GetColOriginDefaultValue(sctx.GetExprCtx(), c.ToInfo())
			if err != nil {
				return err
			}
			oldRow[c.Offset] = d
		}
	}
	return oldTbl.doubleWriteShadowPut(sctx, txn, h, oldRow)
}

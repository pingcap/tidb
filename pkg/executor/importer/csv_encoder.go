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

package importer

import (
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	lightningkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
)

// csvEncoder owns one worker's scratch space. Each indexed column produces one
// comparable key fragment per row, even when several indexes share the column.
type csvEncoder struct {
	columns      []csvColumn
	indexes      []csvIndex
	primaryKey   int
	recordPrefix kv.Key
	keyCodec     codec.Encoder
}

type csvColumn struct {
	info     *model.ColumnInfo
	indexed  bool
	omitNull bool
	value    types.Datum
	key      []byte
}

type csvIndex struct {
	offsets      []int
	prefix       kv.Key
	unique       bool
	valueEncoder tablecodec.IndexValueEncoderV0
	values       []types.Datum
	key, value   []byte
}

func newCSVEncoder(en *TableKVEncoder, tbl table.Table) *csvEncoder {
	t := tbl.Meta()
	// Other handles, constraints and online schema changes require Table.AddRecord.
	if !t.PKIsHandle || t.State != model.StatePublic || t.Partition != nil || t.AutoRandomBits != 0 ||
		t.TempTableType != model.TempTableNone || t.TableCacheStatusType != model.TableCacheStatusDisable ||
		t.ExchangePartitionInfo != nil || len(t.Constraints) > 0 || len(t.ForeignKeys) > 0 || len(t.Indices) == 0 {
		return nil
	}
	ctx := en.SessionCtx.GetTableCtx()
	if !ctx.GetRowEncodingConfig().RowEncoder.Enable || ctx.EnableMutationChecker() {
		return nil
	}
	n := len(t.Columns)
	if len(en.columnAssignments) != 0 || len(en.fieldMappings) != n || len(en.insertColumns) != n || len(en.Columns) != n {
		return nil
	}
	p := &csvEncoder{columns: make([]csvColumn, n), primaryKey: -1, recordPrefix: tbl.RecordPrefix(), keyCodec: codec.NewEncoder(tbl.UseNewCollate())}
	for i, c := range en.Columns {
		// The controller and the worker build separate table.Column wrappers around
		// the same ColumnInfo. Variables, reordered fields and omitted columns use the general encoder.
		field := en.fieldMappings[i].Column
		if field == nil || field.ToInfo() != c.ToInfo() || en.insertColumns[i].ToInfo() != c.ToInfo() || c.Offset != i || !canEncodeCSVColumn(c) {
			return nil
		}
		if c.IsPKHandleColumn(t) {
			if mysql.HasUnsignedFlag(c.GetFlag()) {
				return nil
			}
			p.primaryKey = i
		}
		p.columns[i] = csvColumn{info: c.ToInfo(), omitNull: c.GetDefaultValue() == nil && c.GetOriginDefaultValue() == nil}
	}
	if p.primaryKey < 0 {
		return nil
	}
	for _, idx := range t.Indices {
		if idx.Primary || idx.State != model.StatePublic || idx.BackfillState != model.BackfillStateInapplicable ||
			idx.Global || idx.MVIndex || idx.IsColumnarIndex() || idx.HasCondition() || idx.HasPrefixIndex() {
			return nil
		}
		restore := tables.NeedRestoredData(tbl.UseNewCollate(), idx.Columns, t.Columns)
		index := csvIndex{unique: idx.Unique, prefix: tablecodec.EncodeTableIndexPrefix(t.ID, idx.ID),
			valueEncoder: tablecodec.NewIndexValueEncoderV0(t, idx, restore, t.ID), values: make([]types.Datum, len(idx.Columns))}
		for _, col := range idx.Columns {
			if col.UseChangingType {
				return nil
			}
			index.offsets = append(index.offsets, col.Offset)
			p.columns[col.Offset].indexed = true
		}
		p.indexes = append(p.indexes, index)
	}
	return p
}

func canEncodeCSVColumn(c *table.Column) bool {
	if c.State != model.StatePublic || c.Hidden || c.IsGenerated() || c.ChangeStateInfo != nil || c.ChangingFieldType != nil || mysql.HasAutoIncrementFlag(c.GetFlag()) {
		return false
	}
	switch c.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeVarchar,
		mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp, mysql.TypeNewDecimal:
		return true
	default:
		return false
	}
}

func (p *csvEncoder) encode(en *TableKVEncoder, row []types.Datum, rowID int64) (*lightningkv.Pairs, error) {
	ctx := en.SessionCtx.GetExprCtx()
	loc := ctx.GetEvalCtx().Location()
	tableCtx := en.SessionCtx.GetTableCtx()
	record := tableCtx.GetMutateBuffers().GetEncodeRowBufferWithCap(len(row))
	for i, input := range row {
		col := &p.columns[i]
		value, err := table.CastColumnValue(ctx, input, col.info, false, false)
		if err != nil {
			return nil, en.LogKVConvertFailed(row, i, col.info, err)
		}
		if value.IsNull() && (mysql.HasNotNullFlag(col.info.GetFlag()) || mysql.HasPreventNullInsertFlag(col.info.GetFlag())) {
			// Preserve the general encoder's SQL-mode handling and ordering of errors.
			return en.encodeTableRow(row, rowID)
		}
		col.value = value
		if i != p.primaryKey && !(col.omitNull && value.IsNull()) {
			record.AddColVal(col.info.ID, value)
		}
		if col.indexed {
			col.key, err = p.keyCodec.EncodeKey(loc, col.key[:0], value)
			if err != nil {
				return en.encodeTableRow(row, rowID)
			}
		}
	}
	handle := kv.IntHandle(p.columns[p.primaryKey].value.GetInt64())
	// Finish fallible index encoding before publishing any KV to the session.
	for i := range p.indexes {
		if err := p.indexes[i].encode(loc, p.columns, handle); err != nil {
			return en.encodeTableRow(row, rowID)
		}
	}
	buf := en.SessionCtx.Txn().GetMemBuffer()
	key := tablecodec.EncodeRecordKey(p.recordPrefix, handle)
	if err := record.WriteMemBufferEncoded(tableCtx.GetRowEncodingConfig(), loc, ctx.GetEvalCtx().ErrCtx(), buf, key, handle); err != nil {
		return nil, err
	}
	for i := range p.indexes {
		index := &p.indexes[i]
		if err := buf.Set(index.key, index.value); err != nil {
			return nil, err
		}
	}
	pairs := en.SessionCtx.TakeKvPairs()
	var encoded [9]byte
	sourceID := codec.EncodeComparableVarint(encoded[:0], rowID)
	for i := range pairs.Pairs {
		pairs.Pairs[i].RowID = sourceID[:len(sourceID):len(sourceID)]
	}
	return pairs, nil
}

func (idx *csvIndex) encode(loc *time.Location, columns []csvColumn, handle kv.IntHandle) error {
	idx.key = append(idx.key[:0], idx.prefix...)
	distinct := idx.unique
	for i, offset := range idx.offsets {
		col := &columns[offset]
		idx.key = append(idx.key, col.key...)
		idx.values[i] = col.value
		if col.value.IsNull() {
			distinct = false
		}
	}
	// Non-unique keys and unique keys containing NULL include the row handle.
	if !distinct {
		idx.key = append(idx.key, codec.IntHandleFlag)
		idx.key = codec.EncodeInt(idx.key, handle.IntValue())
	}
	var err error
	idx.value, err = idx.valueEncoder.Encode(loc, distinct, false, idx.values, handle, idx.value)
	return err
}

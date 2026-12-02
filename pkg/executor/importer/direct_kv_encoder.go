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
	"slices"
	"time"

	"github.com/pingcap/tidb/pkg/errctx"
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

// directKVEncoder owns one worker's scratch space. Full-length ordinary indexes
// share one comparable key fragment per column.
type directKVEncoder struct {
	*TableKVEncoder
	directRow      []types.Datum
	notNullOffsets []int
	columns        []directColumn
	indexes        []directIndex
	handleOffset   int
	recordPrefix   kv.Key
	keyCodec       codec.Encoder
}

type directColumn struct {
	id              int64
	store, omitNull bool
	indexed         bool
	key             []byte
}

type directIndex struct {
	// Special local indexes use their table implementation for truncation,
	// predicate evaluation and multi-value expansion.
	general      table.Index
	offsets      []int
	prefix       kv.Key
	unique       bool
	valueEncoder tablecodec.IndexValueEncoderV0
	values       []types.Datum
	entries      []kv.Entry
}

func canUseDirectKVEncoder(tableEncoder *TableKVEncoder, tbl table.Table) bool {
	t := tbl.Meta()
	if t.IsCommonHandle || t.Partition != nil || t.State != model.StatePublic || len(tbl.WritableConstraint()) > 0 {
		return false
	}
	// The table encoder exposes only public columns. AddRecord also processes
	// non-public columns during online DDL.
	if len(t.Columns) != len(tableEncoder.Columns) || tableEncoder.SessionCtx.GetTableCtx().EnableMutationChecker() {
		return false
	}
	for i, c := range tableEncoder.Columns {
		if c.ChangingFieldType != nil || c.Offset != i {
			return false
		}
	}
	hasRowIndex := false
	for _, index := range tbl.Indices() {
		idx := index.Meta()
		if idx.State != model.StatePublic || idx.BackfillState != model.BackfillStateInapplicable {
			return false
		}
		if !idx.IsColumnarIndex() {
			hasRowIndex = true
		}
	}
	return hasRowIndex
}

func newDirectKVEncoder(tableEncoder *TableKVEncoder, tbl table.Table) *directKVEncoder {
	t := tbl.Meta()
	// fillRow appends the implicit row handle after all table columns. An
	// integer clustered primary key supplies the handle from its own offset.
	p := &directKVEncoder{
		TableKVEncoder: tableEncoder,
		columns:        make([]directColumn, len(t.Columns)),
		handleOffset:   len(t.Columns),
		recordPrefix:   tbl.RecordPrefix(),
		keyCodec:       codec.NewEncoder(tbl.UseNewCollate()),
	}
	for i, c := range tableEncoder.Columns {
		pk := c.IsPKHandleColumn(t)
		if pk {
			p.handleOffset = i
		}
		p.columns[i] = directColumn{id: c.ID, store: !pk && !c.IsVirtualGenerated(), omitNull: c.GetDefaultValue() == nil && c.GetOriginDefaultValue() == nil}
	}
	for _, index := range tbl.Indices() {
		idx := index.Meta()
		// Table.AddRecord skips columnar indexes when emitting TiKV mutations.
		if idx.IsColumnarIndex() {
			continue
		}
		plan := directIndex{values: make([]types.Datum, len(idx.Columns))}
		if idx.HasPrefixIndex() || idx.HasCondition() || idx.MVIndex {
			plan.general = index
		} else {
			plan.unique = idx.Unique
			plan.prefix = tablecodec.EncodeTableIndexPrefix(t.ID, idx.ID)
			restore := tables.NeedRestoredData(tbl.UseNewCollate(), idx.Columns, t.Columns)
			plan.valueEncoder = tablecodec.NewIndexValueEncoderV0(t, idx, restore, t.ID)
			plan.entries = make([]kv.Entry, 1)
			for _, col := range idx.Columns {
				plan.offsets = append(plan.offsets, col.Offset)
				p.columns[col.Offset].indexed = true
			}
		}
		p.indexes = append(p.indexes, plan)
	}
	if p.canCastDirectly() {
		p.directRow = make([]types.Datum, len(tableEncoder.Columns))
		for i, col := range tableEncoder.Columns {
			if mysql.HasNotNullFlag(col.GetFlag()) || mysql.HasPreventNullInsertFlag(col.GetFlag()) {
				p.notNullOffsets = append(p.notNullOffsets, i)
			}
		}
	}
	return p
}

// Fully supplied columns in table order need only a cast when the table
// generates neither IDs nor column values.
func (p *directKVEncoder) canCastDirectly() bool {
	t := p.TableMeta()
	if !t.PKIsHandle || t.ContainsAutoRandomBits() || t.GetAutoIncrementColInfo() != nil ||
		len(p.GenCols) != 0 || len(p.columnAssignments) != 0 || len(p.fieldMappings) != len(p.columns) || len(p.insertColumns) != len(p.columns) {
		return false
	}
	for i, c := range p.Columns {
		f := p.fieldMappings[i].Column
		if f == nil || f.ToInfo() != c.ToInfo() || p.insertColumns[i].ToInfo() != c.ToInfo() {
			return false
		}
	}
	return true
}

func (p *directKVEncoder) prepareRow(source []types.Datum, rowID int64) ([]types.Datum, error) {
	if p.directRow == nil || len(source) != len(p.directRow) {
		return p.parserData2TableData(source, rowID)
	}
	if err := p.castInputRow(p.directRow, source); err != nil {
		return nil, err
	}
	for _, off := range p.notNullOffsets {
		if p.directRow[off].IsNull() {
			// All fields were supplied. Let fillRow apply the session's bad-NULL policy.
			return p.fillRow(p.directRow, nil, rowID)
		}
	}
	return p.directRow, nil
}

func (p *directKVEncoder) Encode(source []types.Datum, rowID int64) (*lightningkv.Pairs, error) {
	defer p.TruncateWarns()
	row, err := p.prepareRow(source, rowID)
	if err != nil {
		return nil, err
	}
	ctx := p.SessionCtx.GetExprCtx().GetEvalCtx()
	loc := ctx.Location()
	tableCtx := p.SessionCtx.GetTableCtx()
	record := tableCtx.GetMutateBuffers().GetEncodeRowBufferWithCap(len(p.columns))
	for i := range p.columns {
		c := &p.columns[i]
		if c.store && !(c.omitNull && row[i].IsNull()) {
			record.AddColVal(c.id, row[i])
		}
		if c.indexed {
			c.key, err = p.keyCodec.EncodeKey(loc, c.key[:0], row[i])
			if err != nil {
				return p.Record2KV(row, source, rowID)
			}
		}
	}
	handle := kv.IntHandle(row[p.handleOffset].GetInt64())
	// Fall back with the prepared row before publishing any KV. Re-evaluating
	// SET expressions, defaults or generated IDs here could change their values.
	for i := range p.indexes {
		if err := p.indexes[i].encode(ctx.ErrCtx(), loc, row, p.columns, handle); err != nil {
			return p.Record2KV(row, source, rowID)
		}
	}
	buf := p.SessionCtx.Txn().GetMemBuffer()
	key := tablecodec.EncodeRecordKey(p.recordPrefix, handle)
	if err := record.WriteMemBufferEncoded(tableCtx.GetRowEncodingConfig(), loc, ctx.ErrCtx(), buf, key, handle); err != nil {
		return nil, err
	}
	for i := range p.indexes {
		for _, entry := range p.indexes[i].entries {
			if err := buf.Set(entry.Key, entry.Value); err != nil {
				return nil, err
			}
		}
	}
	pairs := p.SessionCtx.TakeKvPairs()
	var encoded [9]byte
	sourceID := codec.EncodeComparableVarint(encoded[:0], rowID)
	for i := range pairs.Pairs {
		pairs.Pairs[i].RowID = sourceID[:len(sourceID):len(sourceID)]
	}
	return pairs, nil
}

func (idx *directIndex) encode(ec errctx.Context, loc *time.Location, row []types.Datum, columns []directColumn, handle kv.IntHandle) error {
	if idx.general != nil {
		return idx.encodeGeneral(ec, loc, row, handle)
	}
	entry := &idx.entries[0]
	entry.Key = append(entry.Key[:0], idx.prefix...)
	distinct := idx.unique
	for i, offset := range idx.offsets {
		entry.Key = append(entry.Key, columns[offset].key...)
		idx.values[i] = row[offset]
		if row[offset].IsNull() {
			distinct = false
		}
	}
	// Non-unique keys and unique keys containing NULL include the row handle.
	if !distinct {
		entry.Key = append(entry.Key, codec.IntHandleFlag)
		entry.Key = codec.EncodeInt(entry.Key, handle.IntValue())
	}
	var err error
	entry.Value, err = idx.valueEncoder.Encode(loc, distinct, false, idx.values, handle, entry.Value)
	return err
}

func (idx *directIndex) encodeGeneral(ec errctx.Context, loc *time.Location, row []types.Datum, handle kv.IntHandle) error {
	idx.entries = idx.entries[:0]
	matches, err := idx.general.MeetPartialCondition(row)
	if err != nil || !matches {
		return err
	}
	idx.values, err = idx.general.FetchValues(row, idx.values)
	if err != nil {
		return err
	}
	iter := idx.general.GenIndexKVIter(ec, loc, idx.values, handle, nil)
	for iter.Valid() {
		n := len(idx.entries)
		idx.entries = slices.Grow(idx.entries, 1)[:n+1]
		entry := &idx.entries[n]
		entry.Key, entry.Value, _, err = iter.Next(entry.Key, entry.Value)
		if err != nil {
			return err
		}
	}
	return nil
}

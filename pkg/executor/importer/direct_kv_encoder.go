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
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
)

const (
	// Cap iterator scratch retention so an outlier multi-valued row does not
	// pin large expanded buffers for the remainder of the worker's chunk.
	maxRetainedIteratorEntries = 64
	maxRetainedIteratorBytes   = 64 << 10
)

// directKVEncoder encodes a row's record and index KVs directly into the
// session membuffer instead of going through Table.AddRecord. It owns one
// worker's scratch space and pre-encodes each column's comparable key fragment
// once for reuse across full-length common-handle primary keys and ordinary
// secondary indexes.
type directKVEncoder struct {
	*TableKVEncoder
	columns        []directColumn
	indexes        []indexEncoder
	table          table.Table
	commonHandlePK *model.IndexInfo
	handleBuf      []byte
	handleOffset   int
	recordPrefix   kv.Key
	keyCodec       codec.Encoder
}

type directColumn struct {
	id            int64
	storeInRecord bool
	omitNull      bool
	preencodeKey  bool
	encodedKey    []byte
}

type indexEncoder struct {
	table.Index
	useIndexIterator bool
	values           []types.Datum
	entries          []kv.Entry

	// Direct-path fields (used only when useIndexIterator is false).
	offsets      []int
	prefix       kv.Key
	unique       bool
	valueEncoder tablecodec.IndexValueEncoderV0
}

func canUseDirectKVEncoder(tableEncoder *TableKVEncoder, tbl table.Table) bool {
	t := tbl.Meta()
	if t.Partition != nil || len(tbl.WritableConstraint()) > 0 {
		return false
	}
	// The table encoder exposes only public columns. AddRecord also processes
	// non-public columns during online DDL.
	if len(t.Columns) != len(tableEncoder.Columns) {
		return false
	}
	for _, c := range tableEncoder.Columns {
		if c.ChangingFieldType != nil {
			return false
		}
	}
	return !slices.ContainsFunc(tbl.Indices(), func(index table.Index) bool {
		return index.Meta().State != model.StatePublic
	})
}

func newDirectKVEncoder(tableEncoder *TableKVEncoder, tbl table.Table) *directKVEncoder {
	t := tbl.Meta()
	// fillRow appends the implicit row handle after all table columns. An
	// integer clustered primary key supplies the handle from its own offset.
	e := &directKVEncoder{
		TableKVEncoder: tableEncoder,
		table:          tbl,
		columns:        make([]directColumn, len(t.Columns)),
		handleOffset:   len(t.Columns),
		recordPrefix:   tbl.RecordPrefix(),
		keyCodec:       codec.NewEncoder(tbl.UseNewCollate()),
	}
	for i, c := range tableEncoder.Columns {
		if c.IsPKHandleColumn(t) {
			e.handleOffset = i
		}
		alwaysOmit, omitNull := tables.RecordColumnOmission(t, c, tbl.UseNewCollate())
		e.columns[i] = directColumn{
			id:            c.ID,
			storeInRecord: !alwaysOmit,
			omitNull:      omitNull,
		}
	}
	for _, index := range tbl.Indices() {
		idx := index.Meta()
		// Table.AddRecord skips columnar indexes when emitting TiKV mutations.
		if idx.IsColumnarIndex() {
			continue
		}
		if idx.Primary && t.IsCommonHandle {
			e.initCommonHandlePK(idx)
			continue
		}
		e.indexes = append(e.indexes, e.newIndexEncoder(tbl, index))
	}
	return e
}

func (e *directKVEncoder) initCommonHandlePK(idx *model.IndexInfo) {
	e.commonHandlePK = idx
	for _, pk := range idx.Columns {
		if pk.Length == types.UnspecifiedLength {
			e.columns[pk.Offset].preencodeKey = true
		}
	}
}

func (e *directKVEncoder) newIndexEncoder(tbl table.Table, index table.Index) indexEncoder {
	t := tbl.Meta()
	idx := index.Meta()
	enc := indexEncoder{
		Index:            index,
		useIndexIterator: idx.HasPrefixIndex() || idx.HasCondition() || idx.MVIndex,
		values:           make([]types.Datum, len(idx.Columns)),
	}
	if enc.useIndexIterator {
		return enc
	}
	enc.unique = idx.Unique
	enc.prefix = tablecodec.EncodeTableIndexPrefix(t.ID, idx.ID)
	if !t.IsCommonHandle {
		restore := tables.NeedRestoredData(tbl.UseNewCollate(), idx.Columns, t.Columns)
		enc.valueEncoder = tablecodec.NewIndexValueEncoderV0(t, idx, restore, t.ID)
	}
	enc.entries = make([]kv.Entry, 1)
	enc.offsets = make([]int, len(idx.Columns))
	for i, col := range idx.Columns {
		enc.offsets[i] = col.Offset
		e.columns[col.Offset].preencodeKey = true
	}
	return enc
}

func (e *directKVEncoder) Encode(source []types.Datum, rowID int64) (*lightningkv.Pairs, error) {
	defer e.TruncateWarns()
	row, err := e.parserData2TableData(source, rowID)
	if err != nil {
		return nil, err
	}
	evalCtx := e.SessionCtx.GetExprCtx().GetEvalCtx()
	ec, loc := evalCtx.ErrCtx(), evalCtx.Location()

	// Encode handle and all index entries into scratch buffers before mutating
	// the membuffer. Any error falls back to Record2KV with the already-prepared
	// row so SET expressions, defaults, and generated IDs are not re-evaluated.
	handle, err := e.encodeHandleAndIndexes(ec, loc, row)
	if err != nil {
		return e.Record2KV(row, source, rowID)
	}
	return e.writeMemBuffer(ec, loc, row, handle, rowID)
}

func (e *directKVEncoder) encodeHandleAndIndexes(ec errctx.Context, loc *time.Location, row []types.Datum) (kv.Handle, error) {
	var err error
	for i := range e.columns {
		c := &e.columns[i]
		if c.preencodeKey {
			c.encodedKey, err = e.keyCodec.EncodeKey(loc, c.encodedKey[:0], row[i])
			if err != nil {
				return nil, err
			}
		}
	}
	handle, err := e.rowHandle(loc, row)
	if err != nil {
		return nil, err
	}
	for i := range e.indexes {
		idx := &e.indexes[i]
		var restored []types.Datum
		if e.commonHandlePK != nil {
			restored = tables.TryGetHandleRestoredDataWrapper(e.table, row, nil, idx.Meta())
		}
		if err := idx.encode(ec, loc, row, e.columns, handle, restored); err != nil {
			for j := range i + 1 {
				if e.indexes[j].useIndexIterator {
					e.indexes[j].releaseOversizedIteratorScratch()
				}
			}
			return nil, err
		}
	}
	return handle, nil
}

func (e *directKVEncoder) writeMemBuffer(ec errctx.Context, loc *time.Location, row []types.Datum, handle kv.Handle, rowID int64) (*lightningkv.Pairs, error) {
	tableCtx := e.SessionCtx.GetTableCtx()
	record := tableCtx.GetMutateBuffers().GetEncodeRowBufferWithCap(len(e.columns))
	for i := range e.columns {
		c := &e.columns[i]
		if c.storeInRecord && !(c.omitNull && row[i].IsNull()) {
			record.AddColVal(c.id, row[i])
		}
	}
	buf := e.SessionCtx.Txn().GetMemBuffer()
	key := tablecodec.EncodeRecordKey(e.recordPrefix, handle)
	if err := record.WriteMemBufferEncoded(tableCtx.GetRowEncodingConfig(), loc, ec, buf, key, handle); err != nil {
		return nil, err
	}
	for i := range e.indexes {
		idx := &e.indexes[i]
		for _, entry := range idx.entries {
			if err := buf.Set(entry.Key, entry.Value); err != nil {
				return nil, err
			}
		}
		if idx.useIndexIterator {
			idx.releaseOversizedIteratorScratch()
		}
	}
	pairs := e.SessionCtx.TakeKvPairs()
	var rowIDBuf [9]byte
	encodedRowID := codec.EncodeComparableVarint(rowIDBuf[:0], rowID)
	encodedRowID = encodedRowID[:len(encodedRowID):len(encodedRowID)]
	for i := range pairs.Pairs {
		pairs.Pairs[i].RowID = encodedRowID
	}
	return pairs, nil
}

func (e *directKVEncoder) rowHandle(loc *time.Location, row []types.Datum) (kv.Handle, error) {
	if e.commonHandlePK == nil {
		return kv.IntHandle(row[e.handleOffset].GetInt64()), nil
	}
	e.handleBuf = e.handleBuf[:0]
	for _, col := range e.commonHandlePK.Columns {
		if col.Length == types.UnspecifiedLength {
			e.handleBuf = append(e.handleBuf, e.columns[col.Offset].encodedKey...)
			continue
		}
		value := row[col.Offset]
		tablecodec.TruncateIndexValue(&value, col, e.table.Meta().Columns[col.Offset])
		var err error
		e.handleBuf, err = e.keyCodec.EncodeKey(loc, e.handleBuf, value)
		if err != nil {
			return nil, err
		}
	}
	return kv.NewCommonHandle(e.handleBuf)
}

func (idx *indexEncoder) encode(ec errctx.Context, loc *time.Location, row []types.Datum, columns []directColumn, handle kv.Handle, restored []types.Datum) error {
	if idx.useIndexIterator {
		return idx.encodeWithIterator(ec, loc, row, handle, restored)
	}
	return idx.encodeDirect(ec, loc, row, columns, handle, restored)
}

func (idx *indexEncoder) encodeDirect(ec errctx.Context, loc *time.Location, row []types.Datum, columns []directColumn, handle kv.Handle, restored []types.Datum) error {
	entry := &idx.entries[0]
	entry.Key = append(entry.Key[:0], idx.prefix...)
	distinct := idx.unique
	for i, offset := range idx.offsets {
		entry.Key = append(entry.Key, columns[offset].encodedKey...)
		idx.values[i] = row[offset]
		if row[offset].IsNull() {
			distinct = false
		}
	}
	// Non-unique keys and unique keys containing NULL include the row handle.
	if !distinct {
		if handle.IsInt() {
			entry.Key = append(entry.Key, codec.IntHandleFlag)
			entry.Key = codec.EncodeInt(entry.Key, handle.IntValue())
		} else {
			entry.Key = append(entry.Key, handle.Encoded()...)
		}
	}
	// Int-handle tables reuse the cached v0 value encoder; common-handle tables
	// delegate to GenIndexValue for clustered-index value formats.
	var err error
	if handle.IsInt() {
		entry.Value, err = idx.valueEncoder.Encode(loc, distinct, false, idx.values, handle, entry.Value)
	} else {
		entry.Value, err = idx.GenIndexValue(ec, loc, distinct, false, idx.values, handle, restored, entry.Value)
	}
	return err
}

func (idx *indexEncoder) encodeWithIterator(ec errctx.Context, loc *time.Location, row []types.Datum, handle kv.Handle, restored []types.Datum) error {
	idx.entries = idx.entries[:0]
	matches, err := idx.MeetPartialCondition(row)
	if err != nil || !matches {
		return err
	}
	idx.values, err = idx.FetchValues(row, idx.values)
	if err != nil {
		return err
	}
	iter := idx.GenIndexKVIter(ec, loc, idx.values, handle, restored)
	for iter.Valid() {
		// Grow without zeroing so reused entries keep their Key/Value buffers.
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

func (idx *indexEncoder) releaseOversizedIteratorScratch() {
	if cap(idx.entries) > maxRetainedIteratorEntries {
		idx.entries = nil
		return
	}
	retained := 0
	for _, entry := range idx.entries[:cap(idx.entries)] {
		retained += cap(entry.Key) + cap(entry.Value)
		if retained > maxRetainedIteratorBytes {
			idx.entries = nil
			return
		}
	}
}

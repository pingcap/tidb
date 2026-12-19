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

package kv

import (
	"slices"
	"time"

	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/verification"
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

type indexGroupSlot struct {
	id    int64
	pairs []common.KvPair
}

// GroupedBatch accumulates encoded record and index KV pairs grouped by index ID,
// together with their checksums and off-heap BytesBuf ownership.
type GroupedBatch struct {
	Data     []common.KvPair
	Indexes  map[int64][]common.KvPair
	Checksum *verification.KVGroupChecksum

	indexSlots  []indexGroupSlot
	nextIdxSlot int
	kvBytes     int64
	memBuf      *MemBuf
	fullBufs    []*BytesBuf
}

// NewGroupedBatch creates a GroupedBatch sized for approximately count rows.
func NewGroupedBatch(keyspace []byte, count int) *GroupedBatch {
	return &GroupedBatch{
		Data:     make([]common.KvPair, 0, count),
		Checksum: verification.NewKVGroupChecksumWithKeyspace(keyspace),
	}
}

// KVBytes returns the total key and value bytes accumulated in this batch.
func (b *GroupedBatch) KVBytes() int64 {
	return b.kvBytes
}

// Finalize materializes Indexes from accumulated per-index slices before delivery.
func (b *GroupedBatch) Finalize() {
	if len(b.indexSlots) == 0 {
		return
	}
	b.Indexes = make(map[int64][]common.KvPair, len(b.indexSlots))
	for i := range b.indexSlots {
		b.Indexes[b.indexSlots[i].id] = b.indexSlots[i].pairs
	}
	b.indexSlots = nil
}

// Clear recycles any filled BytesBufs owned by this batch.
func (b *GroupedBatch) Clear() {
	if b.memBuf == nil {
		return
	}
	for _, buf := range b.fullBufs {
		b.memBuf.Recycle(buf)
	}
	b.fullBufs = nil
	b.memBuf = nil
}

func (b *GroupedBatch) addFullBuf(memBuf *MemBuf, fullBuf *BytesBuf) {
	b.memBuf = memBuf
	b.fullBufs = append(b.fullBufs, fullBuf)
}

func (b *GroupedBatch) addRecord(pair common.KvPair) {
	b.nextIdxSlot = 0
	b.Data = append(b.Data, pair)
	b.Checksum.UpdateOneDataKV(pair)
	b.kvBytes += int64(len(pair.Key) + len(pair.Val))
}

func (b *GroupedBatch) addIndex(indexID int64, pair common.KvPair) {
	slotIdx := -1
	if b.nextIdxSlot < len(b.indexSlots) && b.indexSlots[b.nextIdxSlot].id == indexID {
		slotIdx = b.nextIdxSlot
	} else {
		for i := range b.indexSlots {
			if b.indexSlots[i].id == indexID {
				slotIdx = i
				break
			}
		}
		if slotIdx < 0 {
			slotIdx = len(b.indexSlots)
			b.indexSlots = append(b.indexSlots, indexGroupSlot{
				id:    indexID,
				pairs: make([]common.KvPair, 0, cap(b.Data)),
			})
		}
	}
	b.nextIdxSlot = slotIdx + 1
	b.indexSlots[slotIdx].pairs = append(b.indexSlots[slotIdx].pairs, pair)
	b.Checksum.UpdateOneIndexKV(indexID, pair)
	b.kvBytes += int64(len(pair.Key) + len(pair.Val))
}

// directRowEncoder encodes a prepared row's record and index KVs directly into
// either the session membuffer or a GroupedBatch instead of going through
// Table.AddRecord. It owns one worker's scratch space and pre-encodes each
// column's comparable key fragment once for reuse across full-length
// common-handle primary keys and ordinary secondary indexes.
type directRowEncoder struct {
	table          table.Table
	partitioned    table.PartitionedTable
	partitions     map[int64]*partitionTarget
	constraints    []*table.Constraint
	columns        []directColumn
	indexes        []indexEncoder
	commonHandlePK *model.IndexInfo
	handleBuf      []byte
	handleOffset   int
	tableID        int64
	recordPrefix   kv.Key
	keyCodec       codec.Encoder
	rowIDBuf       [9]byte
}

type partitionTarget struct {
	recordPrefix  kv.Key
	indices       []table.Index
	localPrefixes []kv.Key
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
	tableIdxPos      int
	useIndexIterator bool
	values           []types.Datum
	entries          []kv.Entry

	// Direct-path fields (used only when useIndexIterator is false).
	id            int64
	offsets       []int
	prefix        kv.Key
	unique        bool
	global        bool
	globalIndexV1 bool
	valueEncoder  tablecodec.IndexValueEncoderV0
}

func canUseDirectRowEncoder(tbl table.Table, cols []*table.Column) bool {
	t := tbl.Meta()
	if t.Partition != nil {
		// Only bypass AddRecord for direct partitioned table implementations (not custom wrappers)
		// and fall back during partition DDL reorganization or exchange partition.
		pt := tbl.GetPartitionedTable()
		if pt == nil || table.Table(pt) != tbl ||
			t.Partition.DDLState != model.StatePublic ||
			t.Partition.NewTableID != 0 ||
			t.ExchangePartitionInfo != nil {
			return false
		}
	} else if _, ok := tbl.(*tables.TableCommon); !ok {
		return false
	}
	// BaseKVEncoder exposes only public columns. AddRecord also processes
	// non-public columns during online DDL.
	if len(t.Columns) != len(cols) {
		return false
	}
	for _, c := range cols {
		if c.ChangingFieldType != nil {
			return false
		}
	}
	return !slices.ContainsFunc(tbl.Indices(), func(index table.Index) bool {
		return index.Meta().State != model.StatePublic
	})
}

func newDirectRowEncoder(tbl table.Table, cols []*table.Column) *directRowEncoder {
	t := tbl.Meta()
	// Row preparation appends the implicit row handle after all table columns.
	// An integer clustered primary key supplies the handle from its own offset.
	e := &directRowEncoder{
		table:        tbl,
		constraints:  tbl.WritableConstraint(),
		columns:      make([]directColumn, len(t.Columns)),
		handleOffset: len(t.Columns),
		tableID:      t.ID,
		recordPrefix: tbl.RecordPrefix(),
		keyCodec:     codec.NewEncoder(tbl.UseNewCollate()),
	}
	if t.Partition != nil {
		e.partitioned = tbl.GetPartitionedTable()
		e.partitions = make(map[int64]*partitionTarget, len(t.Partition.Definitions))
	}
	for i, c := range cols {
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
	for pos, index := range tbl.Indices() {
		idx := index.Meta()
		// Table.AddRecord skips columnar indexes when emitting TiKV mutations.
		if idx.IsColumnarIndex() {
			continue
		}
		if idx.Primary && t.IsCommonHandle {
			e.initCommonHandlePK(idx)
			continue
		}
		e.indexes = append(e.indexes, e.newIndexEncoder(tbl, index, pos))
	}
	return e
}

func (e *directRowEncoder) initCommonHandlePK(idx *model.IndexInfo) {
	e.commonHandlePK = idx
	for _, pk := range idx.Columns {
		if pk.Length == types.UnspecifiedLength {
			e.columns[pk.Offset].preencodeKey = true
		}
	}
}

func (e *directRowEncoder) newIndexEncoder(tbl table.Table, index table.Index, pos int) indexEncoder {
	t := tbl.Meta()
	idx := index.Meta()
	globalV1 := idx.Global && idx.GlobalIndexVersion >= model.GlobalIndexVersionV1
	enc := indexEncoder{
		Index:       index,
		id:          idx.ID,
		tableIdxPos: pos,
		// GlobalIndexVersionV1+ on clustered tables returns an error in tablecodec.GenIndexKey;
		// delegate to the iterator path so it produces the same error.
		useIndexIterator: idx.HasPrefixIndex() || idx.HasCondition() || idx.MVIndex || (globalV1 && t.HasClusteredIndex()),
		values:           make([]types.Datum, len(idx.Columns)),
	}
	if enc.useIndexIterator {
		return enc
	}
	enc.unique = idx.Unique
	enc.global = idx.Global
	enc.globalIndexV1 = globalV1
	enc.prefix = tablecodec.EncodeTableIndexPrefix(t.ID, idx.ID)
	if !t.IsCommonHandle {
		restore := tables.NeedRestoredData(tbl.UseNewCollate(), idx.Columns, t.Columns)
		enc.valueEncoder = tablecodec.NewIndexValueEncoderV0(t, idx, restore)
	}
	enc.entries = make([]kv.Entry, 1)
	enc.offsets = make([]int, len(idx.Columns))
	for i, col := range idx.Columns {
		enc.offsets[i] = col.Offset
		e.columns[col.Offset].preencodeKey = true
	}
	return enc
}

func (e *directRowEncoder) getPartitionTarget(physTbl table.PhysicalTable, pid int64) *partitionTarget {
	if target, ok := e.partitions[pid]; ok {
		return target
	}
	target := &partitionTarget{
		recordPrefix:  physTbl.RecordPrefix(),
		indices:       physTbl.Indices(),
		localPrefixes: make([]kv.Key, len(e.indexes)),
	}
	for i := range e.indexes {
		idx := &e.indexes[i]
		if !idx.useIndexIterator && !idx.global {
			target.localPrefixes[i] = tablecodec.EncodeTableIndexPrefix(pid, idx.id)
		}
	}
	e.partitions[pid] = target
	return target
}

// encode writes the row directly into se's membuffer and returns the resulting Pairs.
// When direct is false, the membuffer is untouched and the caller should fall back to Table.AddRecord.
func (e *directRowEncoder) encode(se *Session, row []types.Datum, rowID int64) (pairs *Pairs, direct bool, err error) {
	direct, err = e.encodeToBatch(se, row, rowID, nil)
	if !direct || err != nil {
		return nil, direct, err
	}
	pairs = se.TakeKvPairs()
	var rowIDBuf [9]byte
	encodedRowID := codec.EncodeComparableVarint(rowIDBuf[:0], rowID)
	encodedRowID = encodedRowID[:len(encodedRowID):len(encodedRowID)]
	for i := range pairs.Pairs {
		pairs.Pairs[i].RowID = encodedRowID
	}
	return pairs, true, nil
}

// encodeToBatch encodes the row directly into batch (or se's membuffer when batch is nil).
// When direct is false, nothing was emitted and the caller should fall back to Table.AddRecord.
func (e *directRowEncoder) encodeToBatch(se *Session, row []types.Datum, rowID int64, batch *GroupedBatch) (direct bool, err error) {
	evalCtx := se.GetExprCtx().GetEvalCtx()
	partitionID := e.tableID
	recordPrefix := e.recordPrefix
	var target *partitionTarget
	if e.partitioned != nil {
		physTbl, partErr := e.partitioned.GetPartitionByRow(evalCtx, row)
		if partErr != nil {
			return true, partErr
		}
		partitionID = physTbl.GetPhysicalID()
		target = e.getPartitionTarget(physTbl, partitionID)
		recordPrefix = target.recordPrefix
	}
	if len(e.constraints) > 0 {
		if chkErr := table.CheckRowConstraintWithDatum(se.GetExprCtx(), e.constraints, row, e.table.Meta()); chkErr != nil {
			return true, chkErr
		}
	}

	ec, loc := evalCtx.ErrCtx(), evalCtx.Location()
	// Encode handle and all index entries into scratch buffers before emitting.
	// Any error falls back to Table.AddRecord with the already-prepared row so
	// SET expressions, defaults, and generated IDs are not re-evaluated.
	handle, err := e.encodeHandleAndIndexes(ec, loc, row, partitionID, target)
	if err != nil {
		return false, nil
	}
	return true, e.emitRow(se, ec, loc, row, recordPrefix, handle, rowID, batch)
}

func (e *directRowEncoder) encodeHandleAndIndexes(
	ec errctx.Context, loc *time.Location, row []types.Datum, partitionID int64, target *partitionTarget,
) (kv.Handle, error) {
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
		physIdx := idx.Index
		prefix := idx.prefix
		if target != nil {
			physIdx = target.indices[idx.tableIdxPos]
			if !idx.useIndexIterator && !idx.global {
				prefix = target.localPrefixes[i]
			}
		}
		var restored []types.Datum
		if e.commonHandlePK != nil {
			restored = tables.TryGetHandleRestoredDataWrapper(e.table, row, nil, idx.Meta())
		}
		if err := idx.encode(physIdx, prefix, partitionID, ec, loc, row, e.columns, handle, restored); err != nil {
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

func (e *directRowEncoder) emitRow(
	se *Session, ec errctx.Context, loc *time.Location, row []types.Datum, recordPrefix kv.Key, handle kv.Handle, rowID int64, batch *GroupedBatch,
) error {
	tableCtx := se.GetTableCtx()
	record := tableCtx.GetMutateBuffers().GetEncodeRowBufferWithCap(len(e.columns))
	for i := range e.columns {
		c := &e.columns[i]
		if c.storeInRecord && !(c.omitNull && row[i].IsNull()) {
			record.AddColVal(c.id, row[i])
		}
	}
	val, err := record.Encode(tableCtx.GetRowEncodingConfig(), loc, ec, handle)
	if err != nil {
		e.releaseOversizedIteratorScratch()
		return err
	}
	key := tablecodec.EncodeRecordKey(recordPrefix, handle)
	if batch == nil {
		buf := se.Txn().GetMemBuffer()
		if err := buf.Set(key, val); err != nil {
			e.releaseOversizedIteratorScratch()
			return err
		}
		for i := range e.indexes {
			idx := &e.indexes[i]
			for _, entry := range idx.entries {
				if err := buf.Set(entry.Key, entry.Value); err != nil {
					e.releaseOversizedIteratorScratch()
					return err
				}
			}
			if idx.useIndexIterator {
				idx.releaseOversizedIteratorScratch()
			}
		}
		return nil
	}

	mb := &se.txn.MemBuf
	encodedRowID := codec.EncodeComparableVarint(e.rowIDBuf[:0], rowID)
	pair, fullBuf := mb.copyKV(key, val, encodedRowID)
	if fullBuf != nil {
		batch.addFullBuf(mb, fullBuf)
	}
	batch.addRecord(pair)
	for i := range e.indexes {
		idx := &e.indexes[i]
		for _, entry := range idx.entries {
			pair, fullBuf = mb.copyKV(entry.Key, entry.Value, encodedRowID)
			if fullBuf != nil {
				batch.addFullBuf(mb, fullBuf)
			}
			batch.addIndex(idx.id, pair)
		}
		if idx.useIndexIterator {
			idx.releaseOversizedIteratorScratch()
		}
	}
	return nil
}

func (e *directRowEncoder) releaseOversizedIteratorScratch() {
	for i := range e.indexes {
		if e.indexes[i].useIndexIterator {
			e.indexes[i].releaseOversizedIteratorScratch()
		}
	}
}

func (e *directRowEncoder) rowHandle(loc *time.Location, row []types.Datum) (kv.Handle, error) {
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

func (idx *indexEncoder) encode(
	physIdx table.Index, prefix kv.Key, partitionID int64,
	ec errctx.Context, loc *time.Location, row []types.Datum, columns []directColumn, handle kv.Handle, restored []types.Datum,
) error {
	if idx.useIndexIterator {
		return idx.encodeWithIterator(physIdx, ec, loc, row, handle, restored)
	}
	return idx.encodeDirect(physIdx, prefix, partitionID, ec, loc, row, columns, handle, restored)
}

func (idx *indexEncoder) encodeDirect(
	physIdx table.Index, prefix kv.Key, partitionID int64,
	ec errctx.Context, loc *time.Location, row []types.Datum, columns []directColumn, handle kv.Handle, restored []types.Datum,
) error {
	entry := &idx.entries[0]
	entry.Key = append(entry.Key[:0], prefix...)
	distinct := idx.unique
	for i, offset := range idx.offsets {
		entry.Key = append(entry.Key, columns[offset].encodedKey...)
		idx.values[i] = row[offset]
		if row[offset].IsNull() {
			distinct = false
		}
	}
	// Non-unique keys and unique keys containing NULL include the row handle
	// (and partition ID prefix for global index v1+).
	if !distinct {
		if idx.globalIndexV1 {
			entry.Key = append(entry.Key, tablecodec.PartitionIDFlag)
			entry.Key = codec.EncodeInt(entry.Key, partitionID)
		}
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
		entry.Value, err = idx.valueEncoder.Encode(loc, distinct, false, idx.values, handle, partitionID, entry.Value)
	} else {
		entry.Value, err = physIdx.GenIndexValue(ec, loc, distinct, false, idx.values, handle, restored, entry.Value)
	}
	return err
}

func (idx *indexEncoder) encodeWithIterator(
	physIdx table.Index, ec errctx.Context, loc *time.Location, row []types.Datum, handle kv.Handle, restored []types.Datum,
) error {
	idx.entries = idx.entries[:0]
	matches, err := physIdx.MeetPartialCondition(row)
	if err != nil || !matches {
		return err
	}
	idx.values, err = physIdx.FetchValues(row, idx.values)
	if err != nil {
		return err
	}
	iter := physIdx.GenIndexKVIter(ec, loc, idx.values, handle, restored)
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

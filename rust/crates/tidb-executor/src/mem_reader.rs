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

//! `pkg/executor/mem_reader.go`: the rows a transaction has written and not
//! committed, which `UnionScanExec` merges with the rows its reader finds in
//! storage: [`MemTableReader`], [`MemIndexReader`], [`MemIndexLookUpReader`]
//! and [`MemIndexMergeReader`].
//!
//! Each reads the transaction's memory buffer over the key ranges of the
//! reader below the union scan and decodes the entries with the ordinary row
//! and index decoders. A deleted key is an entry with an EMPTY value, which
//! every reader skips; `union_scan.rs` uses the same buffer to drop the
//! committed row.
//!
//! A table or an index read decodes an entry when the union scan asks for
//! the next row, so a `LIMIT` evaluates the conditions of no more rows than
//! it needs. Only a read whose rows need a sort of their own, and an index
//! merge, collect them first.
//!
//! Go reaches the buffer and the cached table's rows through the session;
//! here they are the [`TxnMemBuffer`] each reader is built with.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::Executor;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_kv::mem_buffer::{MemBufferSnapshot, MemBufferSnapshotIter};
use tidb_kv::{CommonHandle, Handle, IntHandle, Key, KeyRange, KvIterator, PartitionHandle};
use tidb_model::{ColumnInfo, GoShared, TableInfo};
use tidb_store_driver_txn::union_iter::UnionIter;
use tidb_tablecodec::table_key::RecordHandle;
use tidb_terror::MysqlError;

use crate::builder::{embedded_index_scan, embedded_table_scan, resolve_expressions};
use crate::driver::DriverError;
use crate::index_merge_reader::build_partial_worker_kv_ranges;
use crate::union_scan::{BuildAddedRows, CompareExec};

fn decode_error(error: impl std::fmt::Debug) -> ExecError {
    ExecError::internal(format!("union scan added rows: {error:?}"))
}

/// What Go's readers iterate: `txn.GetMemBuffer()` as the statement found it,
/// over the source `getSnapIter` (:625) puts under it -- the session's
/// `TemporaryTableData`, or the `cacheTable` of a cached table.
#[derive(Clone, Debug)]
pub struct TxnMemBuffer {
    /// Go `txn.GetMemBuffer()`.
    pub mem_buffer: Arc<MemBufferSnapshot>,
    /// Go `getSnapIter`'s source, `None` for an ordinary table.
    pub snap_cache: Option<Arc<MemBufferSnapshot>>,
}

/// Go `txnMemBufferIter` (:319): one cursor over a LIST of ranges, opening
/// each range's iterator when it gets there.
struct TxnMemBufferIter {
    buffer: TxnMemBuffer,
    kv_ranges: std::vec::IntoIter<KeyRange>,
    curr: Option<UnionIter<MemBufferSnapshotIter, MemBufferSnapshotIter>>,
    reverse: bool,
}

impl TxnMemBufferIter {
    /// Go `newTxnMemBufferIter` (:330).
    fn new(buffer: TxnMemBuffer, kv_ranges: Vec<KeyRange>, reverse: bool) -> Self {
        TxnMemBufferIter { buffer, kv_ranges: kv_ranges.into_iter(), curr: None, reverse }
    }

    /// The iterator Go's `Valid` opens over one range: `NewUnionIter` of the
    /// buffer over `getSnapIter`'s source, which has nothing for an ordinary
    /// table.
    fn open(&self, range: &KeyRange) -> UnionIter<MemBufferSnapshotIter, MemBufferSnapshotIter> {
        let KeyRange { start_key, end_key } = range;
        let dirty = self.buffer.mem_buffer.snapshot_iter(start_key, end_key, self.reverse);
        let snapshot = match &self.buffer.snap_cache {
            Some(snap_cache) => snap_cache.snapshot_iter(start_key, end_key, self.reverse),
            None => self.buffer.mem_buffer.snapshot_iter(end_key, start_key, self.reverse),
        };
        UnionIter::new(dirty, snapshot, self.reverse).unwrap_or_else(|error| match *error.error() {})
    }

    /// Go `Valid` (:344).
    fn valid(&mut self) -> bool {
        while !self.curr.as_ref().is_some_and(KvIterator::valid) {
            let Some(range) = self.kv_ranges.next() else {
                return false;
            };
            self.curr = Some(self.open(&range));
        }
        true
    }

    /// Go `Key` and `Value` of a valid iterator.
    fn entry(&self) -> (&Key, &[u8]) {
        let curr = self.curr.as_ref().expect("a valid iterator is on a range");
        (curr.key(), curr.value())
    }

    /// Go `Next` (:380).
    fn next(&mut self) {
        if let Some(curr) = &mut self.curr {
            let Ok(()) = curr.next();
        }
    }
}

/// Go `iterTxnMemBuffer` (:585): hands each entry the transaction did not
/// delete to `process`.
fn iter_txn_mem_buffer(
    buffer: &TxnMemBuffer,
    kv_ranges: &[KeyRange],
    reverse: bool,
    mut process: impl FnMut(&Key, &[u8]) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    let mut iter = TxnMemBufferIter::new(buffer.clone(), kv_ranges.to_vec(), reverse);
    while iter.valid() {
        let (key, value) = iter.entry();
        if !value.is_empty() {
            process(key, value)?;
        }
        iter.next();
    }
    Ok(())
}

/// Go `memRowsIter` (:882): the cursor `UnionScanExec` pulls added rows from.
/// Go's `Close` is the drop of the iterator.
pub trait MemRowsIter: Send {
    /// Go `Next`. `None` is Go's `nil, nil` end of iteration.
    fn next(&mut self) -> Result<Option<Vec<Datum>>, ExecError>;
}

/// Go `defaultRowsIter` (:888): a cursor over rows already collected.
#[derive(Default)]
pub struct DefaultRowsIter {
    data: std::vec::IntoIter<Vec<Datum>>,
}

impl DefaultRowsIter {
    /// Builds the cursor over `data`.
    #[must_use]
    pub fn new(data: Vec<Vec<Datum>>) -> Self {
        DefaultRowsIter { data: data.into_iter() }
    }
}

impl MemRowsIter for DefaultRowsIter {
    fn next(&mut self) -> Result<Option<Vec<Datum>>, ExecError> {
        Ok(self.data.next())
    }
}

/// Go `memTableReader`'s decoding state (`buildMemTableReader` :262):
/// `columns` (the union scan's, `_tidb_rowid` and `_tidb_tid` included),
/// `colIDs`, `pkColIDs` and `buffer.rd` (a `rowcodec.BytesDecoder` over
/// them with the columns' origin defaults).
pub struct MemTableDecoder {
    columns: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
    col_ids: std::collections::BTreeMap<i64, usize>,
    pk_col_ids: Vec<i64>,
    rd_columns: Vec<tidb_rowcodec::ColumnInfo>,
    pk_is_handle: bool,
    is_common_handle: bool,
    table_name: String,
    zone: tidb_datatype::SessionTimeZone,
}

impl MemTableDecoder {
    /// The decoder of Go `buildMemTableReader`: `colIDs`, `colInfo`, `pkColIDs` and
    /// `NewByteDecoder(colInfo, pkColIDs, defVal, loc)`.
    #[must_use]
    pub fn new(
        table: &tidb_model::TableInfo,
        columns: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
        zone: tidb_datatype::SessionTimeZone,
    ) -> Self {
        let col_ids = columns.iter().enumerate().map(|(i, col)| (col.read().id, i)).collect();
        let rd_columns = columns
            .iter()
            .map(|col| {
                let col = col.read();
                tidb_rowcodec::ColumnInfo {
                    id: col.id,
                    is_pk_handle: table.pk_is_handle
                        && col.field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY),
                    virtual_generated: false,
                    field_type: col.field_type.clone(),
                }
            })
            .collect();
        let mut pk_col_ids = tidb_table::tables::scan_from_infos::try_get_common_pk_column_ids(table);
        if pk_col_ids.is_empty() {
            pk_col_ids = vec![-1];
        }
        MemTableDecoder {
            columns: columns.to_vec(),
            col_ids,
            pk_col_ids,
            rd_columns,
            pk_is_handle: table.pk_is_handle,
            is_common_handle: table.is_common_handle,
            table_name: table.name.original().to_owned(),
            zone,
        }
    }

    /// Go `defVal`: the column's origin default, `EncodeValue`d.
    fn def_val(&self, ctx: &crate::StmtContext, i: usize) -> Result<Vec<u8>, MysqlError> {
        let datum = tidb_table::origin_default::get_col_origin_default_value_without_strict_sql_mode(
            ctx,
            &self.columns[i].read(),
            &self.table_name,
        )?;
        tidb_codec::encode_value_in_timezone(&self.zone, &[datum]).map_err(|error| MysqlError::unknown(error.to_string()))
    }

    /// Go `tablecodec.DecodeRowKey`.
    fn decode_row_key(key: &Key) -> Result<Handle, ExecError> {
        match tidb_tablecodec::table_key::decode_row_key(key.as_bytes()).map_err(decode_error)? {
            RecordHandle::Int(value) => Ok(IntHandle::new(value).into()),
            RecordHandle::Common(encoded) => Ok(CommonHandle::new(encoded).map_err(decode_error)?.into()),
            other => Err(decode_error(other)),
        }
    }

    /// Go `decodeRecordKeyValue` (:475) and `decodeRowData` (:484).
    fn decode_record_key_value(&self, ctx: &crate::StmtContext, key: &Key, value: &[u8]) -> Result<Vec<Datum>, ExecError> {
        self.get_row_data(ctx, &Self::decode_row_key(key)?, value)
    }

    fn decode_columns<'a>(
        &self,
        bytes_at: impl Fn(usize) -> &'a [u8],
    ) -> Result<Vec<Datum>, ExecError> {
        self.columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                tidb_tablecodec::decode_column_value(
                    bytes_at(i),
                    &col.read().field_type,
                    Some(&self.zone),
                )
                .map_err(decode_error)
            })
            .collect()
    }

    /// Go `getRowData` (:501): a new-format row through the bytes decoder,
    /// an old one through `CutRowNew` with its handle and NULL columns
    /// filled.
    fn get_row_data(&self, ctx: &crate::StmtContext, handle: &Handle, value: &[u8]) -> Result<Vec<Datum>, ExecError> {
        if tidb_rowcodec::is_new_format(value) {
            let rd_handle = match handle {
                Handle::Common(common) => tidb_rowcodec::Handle::Common(
                    (0..self.pk_col_ids.len())
                        .map(|i| common.encoded_column(i).map(<[u8]>::to_vec).unwrap_or_default())
                        .collect(),
                ),
                handle => tidb_rowcodec::Handle::Int(handle.int_value().ok_or_else(|| decode_error("a partition handle"))?),
            };
            let def_val = |i: usize| self.def_val(ctx, i);
            let columns = tidb_rowcodec::decode_row_to_old_bytes(
                value,
                &self.rd_columns,
                &self.col_ids,
                &self.pk_col_ids,
                Some(&rd_handle),
                &[],
                Some(&def_val),
            )
            .map_err(|error| match error {
                tidb_rowcodec::RowPackageError::DefaultValue(error) => ExecError::Mysql(error),
                error => decode_error(error),
            })?;
            return self.decode_columns(|i| &columns[i]);
        }
        let cut = tidb_tablecodec::cut_table_row_refs(value, &self.col_ids)
            .map_err(decode_error)?;
        let mut values: Vec<Option<Cow<'_, [u8]>>> = if cut.is_empty() {
            vec![None; self.col_ids.len()]
        } else {
            cut.into_iter().map(|value| value.map(Cow::Borrowed)).collect()
        };
        // Fill the handle and null columns.
        for col in &self.columns {
            let col = col.read();
            let offset = self.col_ids[&col.id];
            if self.is_common_handle {
                if let Handle::Common(common) = handle {
                    for (i, col_id) in self.pk_col_ids.iter().enumerate() {
                        // Only decode the handle when the value has no such
                        // column: a prefixed clustered index stores part of
                        // it in the handle.
                        if *col_id == col.id && !col.field_type.need_restored_data() && values[offset].is_none() {
                            values[offset] = common.encoded_column(i).map(Cow::Borrowed);
                            break;
                        }
                    }
                }
            } else if (self.pk_is_handle && col.field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
                || col.id == tidb_model::column::EXTRA_HANDLE_ID
            {
                let value = handle
                    .int_value()
                    .ok_or_else(|| decode_error("an integer handle column over a common handle"))?;
                let datum = if col.field_type.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED) {
                    Datum::UInt(value as u64)
                } else {
                    Datum::Int(value)
                };
                values[offset] = Some(Cow::Owned(
                    tidb_codec::encode_value_in_timezone(&self.zone, &[datum])
                        .map_err(decode_error)?,
                ));
                continue;
            }
            if values[offset].is_some() {
                continue;
            }
            // No need to fill the default value.
            values[offset] = Some(Cow::Borrowed(&[tidb_codec::NIL_FLAG]));
        }
        self.decode_columns(|i| values[i].as_deref().unwrap_or_default())
    }
}

/// Go `memTableReader` (:238): the added rows of a TABLE read.
pub struct MemTableReader {
    buffer: TxnMemBuffer,
    /// Go `kvRanges`, reversed when `desc` (:295).
    kv_ranges: Vec<KeyRange>,
    /// Go `columns`, `colIDs`, `pkColIDs` and `buffer.rd`.
    decoder: MemTableDecoder,
    /// Go `conditions`, evaluated as `expression.EvalBool` under `ctx`.
    conditions: Vec<Expression>,
    ctx: crate::StmtContext,
    /// Go `compareExec.desc`.
    desc: bool,
    /// Go `compareExec` when `keepOrder && needExtraSorting`: the order the
    /// rows are sorted in.
    sort: Option<Arc<CompareExec>>,
}

impl MemTableReader {
    /// Go `buildMemTableReader` (:262), which reverses the ranges of a
    /// descending read.
    #[must_use]
    pub fn new(
        buffer: TxnMemBuffer,
        decoder: MemTableDecoder,
        mut kv_ranges: Vec<KeyRange>,
        conditions: Vec<Expression>,
        ctx: crate::StmtContext,
        desc: bool,
        sort: Option<Arc<CompareExec>>,
    ) -> Self {
        if desc {
            kv_ranges.reverse();
        }
        MemTableReader { buffer, kv_ranges, decoder, conditions, ctx, desc, sort }
    }

    /// An entry's row, when the conditions admit it.
    fn row(&self, key: &Key, value: &[u8]) -> Result<Option<Vec<Datum>>, ExecError> {
        let row = self.decoder.decode_record_key_value(&self.ctx, key, value)?;
        Ok(admits(&self.ctx, &self.conditions, &row)?.then_some(row))
    }

    /// Go `memTableReader.getMemRows` (:434).
    pub fn get_mem_rows(&self) -> Result<Vec<Vec<Datum>>, ExecError> {
        let mut added_rows = Vec::new();
        iter_txn_mem_buffer(&self.buffer, &self.kv_ranges, self.desc, |key, value| {
            added_rows.extend(self.row(key, value)?);
            Ok(())
        })?;
        if let Some(compare_exec) = &self.sort {
            sort_rows(&mut added_rows, compare_exec)?;
        }
        Ok(added_rows)
    }

    /// Go `memTableReader.getMemRowsIter` (:406).
    pub fn get_mem_rows_iter(mut self) -> Result<Box<dyn MemRowsIter>, ExecError> {
        // An extra sort needs every row first.
        if self.sort.is_some() {
            return Ok(Box::new(DefaultRowsIter::new(self.get_mem_rows()?)));
        }
        let kv_iter = TxnMemBufferIter::new(self.buffer.clone(), std::mem::take(&mut self.kv_ranges), self.desc);
        Ok(Box::new(MemRowsIterForTable { kv_iter, reader: self }))
    }

    /// Go `memTableReader.getMemRowsHandle` (:559), the entry
    /// `memIndexMergeReader` uses when a partial plan is a table scan.
    fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, ExecError> {
        let mut handles = Vec::new();
        iter_txn_mem_buffer(&self.buffer, &self.kv_ranges, self.desc, |key, _| {
            handles.push(MemTableDecoder::decode_row_key(key)?);
            Ok(())
        })?;
        Ok(handles)
    }
}

/// Go `memRowsIterForTable` (:905): every value through
/// [`MemTableDecoder`], Go's `decodeRecordKeyValue` fallback, which yields
/// the same row as its `ChunkDecoder` path.
struct MemRowsIterForTable {
    kv_iter: TxnMemBufferIter,
    reader: MemTableReader,
}

impl MemRowsIter for MemRowsIterForTable {
    fn next(&mut self) -> Result<Option<Vec<Datum>>, ExecError> {
        while self.kv_iter.valid() {
            let (key, value) = self.kv_iter.entry();
            // The transaction deleted an empty value's key.
            let row = if value.is_empty() { Ok(None) } else { self.reader.row(key, value) };
            self.kv_iter.next();
            if let Some(row) = row? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

/// The decoding metadata `memIndexReader` derives once from the table and
/// index meta: Go `getTypes` (:126) plus
/// `tables.BuildRowcodecColInfoForIndexColumns` /
/// `TryAppendCommonHandleRowcodecColInfos` (:112).
#[derive(Clone, Debug)]
pub struct IndexDecodeMeta {
    /// Go `len(m.index.Columns)`.
    pub index_columns: usize,
    /// Go `getTypes()`: one entry per index column, then the handle
    /// column(s).
    pub types: Vec<FieldType>,
    /// The rowcodec column info `tablecodec.DecodeIndexKVEx` needs.
    pub column_infos: Vec<tidb_rowcodec::ColumnInfo>,
    /// Go `TableInfo.IsCommonHandle`.
    pub common_handle: bool,
    /// Go `IndexInfo.Global`.
    pub global: bool,
    /// The table's persisted new-collation mode.
    pub use_new_collation: bool,
}

impl IndexDecodeMeta {
    /// Go `memIndexReader.getTypes` (:126) and
    /// `tables.BuildRowcodecColInfoForIndexColumns` /
    /// `TryAppendCommonHandleRowcodecColInfos` over the table and index meta.
    #[must_use]
    pub fn new(table: &tidb_model::TableInfo, index: &tidb_model::IndexInfo, use_new_collation: bool) -> Self {
        let columns: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> = table.columns.iter_deref().collect();
        let column = |offset: usize| columns[offset].read();
        let mut types: Vec<FieldType> =
            index.columns.iter_deref().map(|ic| column(ic.read().offset as usize).field_type.clone()).collect();
        let primary = tidb_table::tables::scan_from_infos::find_primary_index(table);
        if table.pk_is_handle {
            if let Some(pk) = columns
                .iter()
                .find(|col| col.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
            {
                types.push(pk.read().field_type.clone());
            }
        } else if table.is_common_handle {
            if let Some(pk) = &primary {
                types.extend(pk.read().columns.iter_deref().map(|ic| column(ic.read().offset as usize).field_type.clone()));
            }
        } else {
            // ExtraHandle Column tp.
            types.push(FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        }
        let mut column_infos =
            tidb_table::tables::build_rowcodec_col_info_for_index_columns(index, table).into_vec();
        if table.is_common_handle && table.common_handle_version != 0 {
            if let Some(pk) = &primary {
                column_infos.extend(pk.read().columns.iter_deref().map(|ic| {
                    let col = column(ic.read().offset as usize);
                    tidb_rowcodec::ColumnInfo {
                        id: col.id,
                        is_pk_handle: false,
                        virtual_generated: false,
                        field_type: col.field_type.clone(),
                    }
                }));
            }
        }
        IndexDecodeMeta {
            index_columns: index.columns.len(),
            types,
            column_infos,
            common_handle: table.is_common_handle,
            global: index.global,
            use_new_collation,
        }
    }
}

/// Go `memIndexReader` (:52): the added ENTRIES of an index read.
pub struct MemIndexReader {
    buffer: TxnMemBuffer,
    /// Go `kvRanges`, reversed when `desc` (:80).
    kv_ranges: Vec<KeyRange>,
    meta: IndexDecodeMeta,
    /// Go `outputOffset`, the index-entry column each output column comes
    /// from.
    output_offset: Vec<usize>,
    /// Go `physTblIDIdx`, `-1` when the schema has no `physTblID` column.
    phys_tbl_id_idx: Option<usize>,
    /// Go `partitionIDMap`.
    partition_id_map: BTreeSet<i64>,
    /// Go `conditions`, evaluated as `expression.EvalBool` under `ctx`.
    conditions: Vec<Expression>,
    ctx: crate::StmtContext,
    zone: tidb_datatype::SessionTimeZone,
    /// Go `compareExec.desc`.
    desc: bool,
    /// Go `compareExec` when `keepOrder && needExtraSorting`: the order the
    /// rows are sorted in.
    sort: Option<Arc<CompareExec>>,
}

impl MemIndexReader {
    /// Go `buildMemIndexReader` (:73), which reverses the ranges of a
    /// descending read.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        buffer: TxnMemBuffer,
        meta: IndexDecodeMeta,
        mut kv_ranges: Vec<KeyRange>,
        output_offset: Vec<usize>,
        phys_tbl_id_idx: Option<usize>,
        partition_id_map: BTreeSet<i64>,
        conditions: Vec<Expression>,
        ctx: crate::StmtContext,
        desc: bool,
        sort: Option<Arc<CompareExec>>,
    ) -> Self {
        if desc {
            kv_ranges.reverse();
        }
        let zone = ctx.location();
        MemIndexReader {
            buffer,
            kv_ranges,
            meta,
            output_offset,
            phys_tbl_id_idx,
            partition_id_map,
            conditions,
            ctx,
            zone,
            desc,
            sort,
        }
    }

    /// The reader of an index lookup or an index-merge partial, which reads
    /// the entries' handles alone: Go's `outputOffset` of
    /// `len(index.Columns)`, no conditions, and the ranges set for each group.
    fn of_handles(
        buffer: TxnMemBuffer,
        meta: IndexDecodeMeta,
        partition_id_map: BTreeSet<i64>,
        ctx: crate::StmtContext,
        desc: bool,
    ) -> Self {
        let output_offset = vec![meta.index_columns];
        Self::new(buffer, meta, Vec::new(), output_offset, None, partition_id_map, Vec::new(), ctx, desc, None)
    }

    /// Go `decodeIndexKeyValue` (:192).
    ///
    /// The `physTblID` correction is the subtle part and is kept verbatim:
    /// that column exists in the SCHEMA but not in the index VALUE, because
    /// it is recovered from the key head, so every output offset AFTER it
    /// shifts down by one.
    fn decode_index_key_value(
        &self,
        key: &Key,
        value: &[u8],
    ) -> Result<Vec<Datum>, ExecError> {
        let key = key.as_bytes();
        let handle_status = if self.meta.types[self.meta.index_columns].is_unsigned() {
            tidb_tablecodec::HandleStatus::Unsigned
        } else {
            tidb_tablecodec::HandleStatus::Default
        };
        let values = tidb_tablecodec::decode_index_kv_refs(
            self.meta.use_new_collation,
            key,
            value,
            self.meta.index_columns,
            handle_status,
            &self.meta.column_infos,
        )
        .map_err(decode_error)?;

        let phys_tbl_id_column_idx = self
            .phys_tbl_id_idx
            .map_or(usize::MAX, |index| self.output_offset[index]);
        let mut row = Vec::with_capacity(self.output_offset.len());
        for (position, offset) in self.output_offset.iter().copied().enumerate() {
            if self.phys_tbl_id_idx == Some(position) {
                row.push(Datum::Int(tidb_tablecodec::table_key::decode_table_id(key)));
                continue;
            }
            let offset = if offset > phys_tbl_id_column_idx {
                offset - 1
            } else {
                offset
            };
            let encoded = values.get(offset).ok_or_else(|| {
                decode_error(format!("index entry has no column at offset {offset}"))
            })?;
            let datum = tidb_tablecodec::decode_column_value(
                encoded,
                &self.meta.types[offset],
                Some(&self.zone),
            )
            .map_err(decode_error)?;
            row.push(datum);
        }
        Ok(row)
    }

    /// Whether a GLOBAL index entry belongs to a partition this read wants:
    /// Go `memRowsIterForIndex.Next` (:995).
    fn global_entry_is_wanted(&self, value: &[u8]) -> Result<bool, ExecError> {
        if !self.meta.global {
            return Ok(true);
        }
        let segments = tidb_tablecodec::split_index_value(value).map_err(decode_error)?;
        let Some(encoded) = segments.partition_id else {
            return Ok(true);
        };
        let (_, partition_id) = tidb_codec::decode_int(&encoded).map_err(decode_error)?;
        Ok(self.partition_id_map.contains(&partition_id))
    }

    /// An entry's row, when it is of a wanted partition and the conditions
    /// admit it.
    fn row(&self, key: &Key, value: &[u8]) -> Result<Option<Vec<Datum>>, ExecError> {
        if !self.global_entry_is_wanted(value)? {
            return Ok(None);
        }
        let row = self.decode_index_key_value(key, value)?;
        Ok(admits(&self.ctx, &self.conditions, &row)?.then_some(row))
    }

    /// Go `memIndexReader.getMemRows` (:152).
    fn get_mem_rows(&self) -> Result<Vec<Vec<Datum>>, ExecError> {
        let mut added_rows = Vec::new();
        iter_txn_mem_buffer(&self.buffer, &self.kv_ranges, self.desc, |key, value| {
            added_rows.extend(self.row(key, value)?);
            Ok(())
        })?;
        if let Some(compare_exec) = &self.sort {
            sort_rows(&mut added_rows, compare_exec)?;
        }
        Ok(added_rows)
    }

    /// Go `memIndexReader.getMemRowsIter` (:100).
    pub fn get_mem_rows_iter(mut self) -> Result<Box<dyn MemRowsIter>, ExecError> {
        // An extra sort needs every row first.
        if self.sort.is_some() {
            return Ok(Box::new(DefaultRowsIter::new(self.get_mem_rows()?)));
        }
        let kv_iter = TxnMemBufferIter::new(self.buffer.clone(), std::mem::take(&mut self.kv_ranges), self.desc);
        Ok(Box::new(MemRowsIterForIndex { kv_iter, reader: self }))
    }

    /// Go `memIndexReader.getMemRowsHandle` (:652).
    ///
    /// The YEAR fixup (issue 41827) is kept: `DecodeIndexHandle` hands back an
    /// INT handle for a YEAR-typed clustered key, which a common-handle table
    /// must re-encode as a common handle before the record key can be built.
    fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, ExecError> {
        let mut handles = Vec::new();
        iter_txn_mem_buffer(&self.buffer, &self.kv_ranges, self.desc, |key, value| {
            let mut handle = tidb_tablecodec::decode_index_handle(key.as_bytes(), value, self.meta.index_columns)
                .map_err(decode_error)?
                .ok_or_else(|| decode_error("index key/value contains no handle"))?;
            if let (true, Some(year)) = (self.meta.common_handle, handle.int_value()) {
                let encoded = tidb_codec::encode_key_in_timezone(&self.zone, &[Datum::Int(year)])
                    .map_err(decode_error)?;
                let new_handle = CommonHandle::new(encoded).map_err(decode_error)?.into();
                handle = match handle.partition_id() {
                    Some(partition_id) => PartitionHandle::new(partition_id, Some(new_handle)).into(),
                    None => new_handle,
                };
            }
            if handle.partition_id().is_none_or(|partition_id| self.partition_id_map.contains(&partition_id)) {
                handles.push(handle);
            }
            Ok(())
        })?;
        Ok(handles)
    }
}

/// Go `memRowsIterForIndex` (:978).
struct MemRowsIterForIndex {
    kv_iter: TxnMemBufferIter,
    reader: MemIndexReader,
}

impl MemRowsIter for MemRowsIterForIndex {
    fn next(&mut self) -> Result<Option<Vec<Datum>>, ExecError> {
        while self.kv_iter.valid() {
            let (key, value) = self.kv_iter.entry();
            // The transaction deleted an empty value's key.
            let row = if value.is_empty() { Ok(None) } else { self.reader.row(key, value) };
            self.kv_iter.next();
            if let Some(row) = row? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

/// Go `memIndexLookUpReader` (:692): reads the handles of the index's added
/// entries, then the table's added rows at those handles.
pub struct MemIndexLookUpReader {
    table: GoShared<TableInfo>,
    columns: Vec<GoShared<ColumnInfo>>,
    conditions: Vec<Expression>,
    /// Go `idxReader`.
    idx_reader: MemIndexReader,
    /// Go `groupedKVRanges`: the ranges of each partition, or one group under
    /// the table's own physical id.
    grouped_kv_ranges: Vec<(i64, Vec<KeyRange>)>,
    /// Go `compareExec.desc`.
    desc: bool,
    /// Go `compareExec` when `keepOrder && needExtraSorting`.
    sort: Option<Arc<CompareExec>>,
}

impl MemIndexLookUpReader {
    /// Go `memIndexLookUpReader.getMemRowsIter` (:744).
    pub fn get_mem_rows_iter(mut self) -> Result<Box<dyn MemRowsIter>, ExecError> {
        let mut tbl_kv_ranges = Vec::new();
        for (physical_table_id, ranges) in self.grouped_kv_ranges {
            self.idx_reader.kv_ranges = ranges;
            let handles = self.idx_reader.get_mem_rows_handle()?;
            tbl_kv_ranges.extend(tidb_distsql::table_handles_to_kv_ranges(physical_table_id, &handles).0);
        }
        if tbl_kv_ranges.is_empty() {
            return Ok(Box::new(DefaultRowsIter::default()));
        }
        let MemIndexReader { buffer, ctx, zone, .. } = self.idx_reader;
        let decoder = MemTableDecoder::new(&self.table.read(), &self.columns, zone);
        MemTableReader::new(buffer, decoder, tbl_kv_ranges, self.conditions, ctx, self.desc, self.sort)
            .get_mem_rows_iter()
    }
}

/// One partial reader of an index merge: Go's `memReader` interface (:41),
/// which only ever holds a `memTableReader` or a `memIndexReader` (:1054).
pub enum MemReader {
    /// A partial plan that is a table scan. Boxed only because the two
    /// readers differ greatly in size.
    Table(Box<MemTableReader>),
    /// A partial plan that is an index scan.
    Index(Box<MemIndexReader>),
}

impl MemReader {
    /// Go `getMemRowsHandle` over the `kvRanges` `getHandles` sets.
    fn get_mem_rows_handle(&mut self, kv_ranges: Vec<KeyRange>) -> Result<Vec<Handle>, ExecError> {
        match self {
            MemReader::Table(reader) => {
                reader.kv_ranges = kv_ranges;
                reader.get_mem_rows_handle()
            }
            MemReader::Index(reader) => {
                reader.kv_ranges = kv_ranges;
                reader.get_mem_rows_handle()
            }
        }
    }
}

/// Go `memIndexMergeReader` (:809).
pub struct MemIndexMergeReader {
    buffer: TxnMemBuffer,
    table: GoShared<TableInfo>,
    /// Go `getPhysicalTableID(m.table)`: a partition under static pruning.
    physical_table_id: i64,
    columns: Vec<GoShared<ColumnInfo>>,
    conditions: Vec<Expression>,
    ctx: crate::StmtContext,
    /// Go `memReaders`, one a partial plan.
    mem_readers: Vec<MemReader>,
    /// Go `partialWorkerKVRanges`: for each partial reader the range groups
    /// it reads, each with its physical table id.
    partial_worker_kv_ranges: Vec<Vec<(i64, Vec<KeyRange>)>>,
    /// Go `isIntersection`.
    is_intersection: bool,
    /// Go `partitionMode`.
    partition_mode: bool,
    /// Go `compareExec` when `keepOrder`.
    sort: Option<Arc<CompareExec>>,
}

impl MemIndexMergeReader {
    /// Go `memIndexMergeReader.getHandles` (:1044): a UNION keeps every
    /// handle a partial reader found, an INTERSECTION those every one found.
    fn get_handles(&mut self) -> Result<Vec<Handle>, ExecError> {
        let mut h_map = tidb_kv::HandleMap::new();
        let readers = self.mem_readers.len();
        for (reader, groups) in self.mem_readers.iter_mut().zip(std::mem::take(&mut self.partial_worker_kv_ranges)) {
            for (physical_table_id, kv_ranges) in groups {
                for mut handle in reader.get_mem_rows_handle(kv_ranges)? {
                    if self.partition_mode && handle.partition_id().is_none() {
                        handle = PartitionHandle::new(physical_table_id, Some(handle)).into();
                    }
                    let count = h_map.get(&handle).copied().unwrap_or(0) + 1;
                    h_map.set(handle, count);
                }
            }
        }
        let mut handles = Vec::with_capacity(h_map.len());
        h_map.range(|handle, count| {
            if !self.is_intersection || *count == readers {
                handles.push(handle.clone());
            }
            true
        });
        Ok(handles)
    }

    /// Go `memIndexMergeReader.getMemRows` (:1091).
    fn get_mem_rows(mut self) -> Result<Vec<Vec<Datum>>, ExecError> {
        let handles = self.get_handles()?;
        // Go: a partition handle's `tid` is useless, so 0.
        let table_id = if self.partition_mode { 0 } else { self.physical_table_id };
        let (mut tbl_kv_ranges, _) = tidb_distsql::table_handles_to_kv_ranges(table_id, &handles);
        // The handle map has no order; the buffer's keeps the rows' order the
        // same from run to run.
        tbl_kv_ranges.sort_by(|left, right| left.start_key.cmp(&right.start_key));
        let decoder = MemTableDecoder::new(&self.table.read(), &self.columns, self.ctx.location());
        let mem_tbl_reader =
            MemTableReader::new(self.buffer, decoder, tbl_kv_ranges, self.conditions, self.ctx, false, None);
        let mut rows = mem_tbl_reader.get_mem_rows()?;
        // Unlike a table read's, these rows never have the order of the read.
        if let Some(compare_exec) = &self.sort {
            sort_rows(&mut rows, compare_exec)?;
        }
        Ok(rows)
    }

    /// Go `memIndexMergeReader.getMemRowsIter` (:1036).
    pub fn get_mem_rows_iter(self) -> Result<Box<dyn MemRowsIter>, ExecError> {
        Ok(Box::new(DefaultRowsIter::new(self.get_mem_rows()?)))
    }
}

/// Go `expression.EvalBool(m.ctx.GetExprCtx().GetEvalCtx(),
/// m.conditions, mutableRow.ToRow())`.
fn admits(ctx: &crate::StmtContext, conditions: &[Expression], row: &[Datum]) -> Result<bool, ExecError> {
    if conditions.is_empty() {
        return Ok(true);
    }
    let mutable_row = tidb_chunk::mutrow::MutRow::mut_row_from_datums(row);
    let (matched, _) = tidb_executor_join::joiner::eval_bool(ctx, conditions, mutable_row.to_row())?;
    Ok(matched)
}

/// Go's `slices.SortFunc(m.addedRows, m.compare)` calls (:177, :459, :1133),
/// which report the last comparison that failed.
fn sort_rows(rows: &mut [Vec<Datum>], compare_exec: &CompareExec) -> Result<(), ExecError> {
    let mut failure = Ok(());
    rows.sort_by(|left, right| {
        compare_exec.compare(left, right).unwrap_or_else(|error| {
            failure = Err(error);
            Ordering::Equal
        })
    });
    failure
}

fn unexpected_child() -> ExecError {
    ExecError::internal("unexpected union scan children")
}

/// Go `keepOrder && needExtraSorting`: the order to sort the added rows in.
fn extra_sorting(keep_order: bool, compare_exec: &Arc<CompareExec>) -> Option<Arc<CompareExec>> {
    (keep_order && compare_exec.need_extra_sorting).then(|| Arc::clone(compare_exec))
}

/// Go `buildMemTableReader(ctx, us, x.kvRanges).getMemRowsIter(ctx)`: the
/// buffered rows of the open `TableReaderExecutor` below a union scan, over
/// its `kvRanges` and `columns`, filtered by the union scan's conditions
/// without virtual columns.
pub(crate) fn build_mem_table_reader(
    buffer: TxnMemBuffer,
    table: GoShared<TableInfo>,
    conditions: Vec<Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &Arc<CompareExec>| {
        // Go `UnionScanExec.open`'s `*TableReaderExecutor` and `*MPPGather`
        // arms: the reader's `columns` over its `kvRanges`.
        let reader = child.union_scan_reader().ok_or_else(unexpected_child)?;
        let (columns, kv_ranges) = if let Some(reader) = reader.downcast_ref::<crate::table_reader::TableReaderExecutor>() {
            (reader.columns(), reader.kv_ranges())
        } else if let Some(gather) = reader.downcast_ref::<crate::mpp_gather::MppGather>() {
            (gather.columns(), gather.kv_ranges())
        } else {
            return Err(unexpected_child());
        };
        MemTableReader::new(
            buffer.clone(),
            MemTableDecoder::new(&table.read(), columns, ctx.location()),
            kv_ranges.to_vec(),
            conditions.clone(),
            ctx.clone(),
            compare.desc,
            extra_sorting(keep_order, compare),
        )
        .get_mem_rows_iter()
    }))
}

/// Go `buildMemIndexMergeReader(ctx, us, x).getMemRowsIter(ctx)`: the
/// handles each partial's mem reader finds in the buffer over its
/// `partialWorkerKVRanges`, then the buffered rows of those handles decoded
/// to the reader's `columns` under the union scan's conditions, ordered when
/// the read keeps order.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_mem_index_merge_reader(
    buffer: TxnMemBuffer,
    table: &crate::TableCommon,
    merge: &tidb_planner_core_operator_physicalop::PhysicalIndexMergeReader,
    conditions: Vec<Expression>,
    schema: &Schema,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let table_meta = table.meta();
    let table_info = table.read_meta();
    // Under static pruning the reader's table is one partition.
    let (columns, physical_table_id) = merge
        .table_plan
        .as_ref()
        .and_then(embedded_table_scan)
        .map(|scan| (scan.columns.clone(), scan.physical_table_id))
        .ok_or_else(|| DriverError::unsupported("an index merge's table plan has no table scan"))?;
    // Go `partitionTableMode`, `prunedPartitions` and a global index's
    // `partitionIDMap`.
    let pruned_partitions = if table_info.get_partition_info().is_some() && !ctx.static_partition_prune() {
        Some(
            crate::index_reader::get_partition_ids_after_pruning(catalog, &table_info, merge.plan_part_info.as_deref(), ctx)
                .map_err(DriverError::Exec)?,
        )
    } else {
        None
    };
    let partition_mode = pruned_partitions.is_some();
    let mut partition_id_map = BTreeSet::new();
    let mut partial_readers = Vec::with_capacity(merge.partial_plans_raw.len());
    for partial in &merge.partial_plans_raw {
        if let Some(scan) = embedded_index_scan(partial) {
            let index = table_info
                .indices
                .iter_deref()
                .find(|index| index.read().id == scan.index_id)
                .map(|index| index.read().clone())
                .ok_or_else(|| DriverError::unsupported("an index-merge partial's index is absent from its table"))?;
            if index.global {
                if let Some(partitions) = &pruned_partitions {
                    partition_id_map.extend(partitions.iter().copied());
                }
            }
            let meta = IndexDecodeMeta::new(&table_info, &index, tidb_datatype::new_collation_enabled());
            partial_readers.push(Some((meta, scan.desc)));
        } else {
            embedded_table_scan(partial)
                .ok_or_else(|| DriverError::unsupported("an index-merge partial has no scan"))?;
            partial_readers.push(None);
        }
    }
    let partial_worker_kv_ranges =
        build_partial_worker_kv_ranges(merge, &table_info, pruned_partitions.as_deref(), ctx)?;
    let is_intersection = merge.is_intersection_type;
    let ctx = ctx.clone();
    Ok(Box::new(move |_child: &mut dyn Executor, compare: &Arc<CompareExec>| {
        let mem_readers = partial_readers
            .iter()
            .map(|index| match index {
                Some((meta, desc)) => MemReader::Index(Box::new(MemIndexReader::of_handles(
                    buffer.clone(),
                    meta.clone(),
                    partition_id_map.clone(),
                    ctx.clone(),
                    *desc,
                ))),
                None => MemReader::Table(Box::new(MemTableReader::new(
                    buffer.clone(),
                    MemTableDecoder::new(&table_meta.read(), &columns, ctx.location()),
                    Vec::new(),
                    Vec::new(),
                    ctx.clone(),
                    false,
                    None,
                ))),
            })
            .collect();
        MemIndexMergeReader {
            buffer: buffer.clone(),
            table: table_meta.clone(),
            physical_table_id,
            columns: columns.to_vec(),
            conditions: conditions.clone(),
            ctx: ctx.clone(),
            mem_readers,
            partial_worker_kv_ranges: partial_worker_kv_ranges.clone(),
            is_intersection,
            partition_mode,
            sort: keep_order.then(|| Arc::clone(compare)),
        }
        .get_mem_rows_iter()
    }))
}

/// Go `buildMemIndexReader(ctx, us, x).getMemRowsIter(ctx)`: the buffered
/// entries of the index the open `IndexReaderExecutor` below a union scan
/// reads, over its `kvRanges`, each decoded to its `outputColumns`.
pub(crate) fn build_mem_index_reader(
    buffer: TxnMemBuffer,
    table: &TableInfo,
    index_id: i64,
    conditions: Vec<Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let index = table
        .indices
        .iter_deref()
        .find(|index| index.read().id == index_id)
        .map(|index| index.read().clone())
        .ok_or_else(|| DriverError::unsupported("a union scan's index is absent from its table"))?;
    let meta = IndexDecodeMeta::new(table, &index, tidb_datatype::new_collation_enabled());
    // Go `us.physTblIDIdx`: the last `_tidb_tid` column.
    let phys_tbl_id_idx =
        schema.columns.iter().rposition(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID);
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &Arc<CompareExec>| {
        let reader = child
            .union_scan_reader()
            .and_then(|reader| reader.downcast_ref::<crate::index_reader::IndexReaderExecutor>())
            .ok_or_else(unexpected_child)?;
        let (kv_ranges, output_offsets) = reader.kv_ranges_and_output_offsets();
        MemIndexReader::new(
            buffer.clone(),
            meta.clone(),
            kv_ranges.to_vec(),
            output_offsets.iter().map(|offset| *offset as usize).collect(),
            phys_tbl_id_idx,
            // Go `us.partitionIDMap = x.partitionIDMap`.
            reader.partition_id_map().clone(),
            conditions.clone(),
            ctx.clone(),
            compare.desc,
            extra_sorting(keep_order, compare),
        )
        .get_mem_rows_iter()
    }))
}

/// Go `buildMemIndexLookUpReader(ctx, us, x).getMemRowsIter(ctx)`: the
/// handles of the buffered entries of the index the open
/// `IndexLookUpExecutor` below a union scan reads (over each of its
/// `groupedKVRanges`), then the buffered rows of those handles, decoded over
/// its `columns`.
pub(crate) fn build_mem_index_lookup_reader(
    buffer: TxnMemBuffer,
    table: GoShared<TableInfo>,
    index_id: i64,
    conditions: Vec<Expression>,
    schema: &Schema,
    ctx: &crate::StmtContext,
    keep_order: bool,
) -> Result<BuildAddedRows, DriverError> {
    let conditions = resolve_expressions(&conditions, schema)?;
    let index = table
        .read()
        .indices
        .iter_deref()
        .find(|index| index.read().id == index_id)
        .map(|index| index.read().clone())
        .ok_or_else(|| DriverError::unsupported("a union scan's index is absent from its table"))?;
    let meta = IndexDecodeMeta::new(&table.read(), &index, tidb_datatype::new_collation_enabled());
    let ctx = ctx.clone();
    Ok(Box::new(move |child: &mut dyn Executor, compare: &Arc<CompareExec>| {
        let reader = child
            .union_scan_reader()
            .and_then(|reader| reader.downcast_ref::<crate::index_lookup::IndexLookUpExecutor>())
            .ok_or_else(unexpected_child)?;
        let (groups, columns) = reader.grouped_kv_ranges_and_columns();
        MemIndexLookUpReader {
            table: table.clone(),
            columns: columns.to_vec(),
            conditions: conditions.clone(),
            idx_reader: MemIndexReader::of_handles(
                buffer.clone(),
                meta.clone(),
                reader.partition_id_map().clone(),
                ctx.clone(),
                false,
            ),
            grouped_kv_ranges: groups.into_iter().map(|(id, ranges)| (id, ranges.to_vec())).collect(),
            desc: compare.desc,
            sort: extra_sorting(keep_order, compare),
        }
        .get_mem_rows_iter()
    }))
}

/// Go `getSnapIter`'s `TemporaryTableData`: the session's temporary-table
/// entries over `ranges`, when the session has any.
pub(crate) fn temporary_table_snapshot(
    ctx: &crate::StmtContext,
    ranges: &[(Key, Key)],
) -> Result<Option<Arc<MemBufferSnapshot>>, DriverError> {
    let Some(data) = ctx.temporary_table_data() else {
        return Ok(None);
    };
    let storage_err = |error: tidb_kv::storage::StorageError| DriverError::unsupported(format!("{error:?}"));
    let mut data = data.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut entries = Vec::new();
    for (start, end) in ranges {
        let mut iter = data.iter(Some(start), Some(end)).map_err(storage_err)?;
        while iter.valid() {
            entries.push((iter.key().clone(), iter.value().to_vec()));
            iter.next().map_err(storage_err)?;
        }
        iter.close();
    }
    Ok(Some(Arc::new(MemBufferSnapshot::new(entries))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_record_decoding_keeps_wide_bytes_and_fills_missing_columns() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_model::{column::{ColumnInfo, EXTRA_HANDLE_ID}, go_runtime::GoShared, TableInfo};
        use tidb_tablecodec::table_key::{encode_row_key_with_handle, RecordHandle};

        let columns = [
            (7, FieldTypeCode::Blob),
            (9, FieldTypeCode::LongLong),
            (EXTRA_HANDLE_ID, FieldTypeCode::LongLong),
        ]
        .map(|(id, code)| GoShared::new(ColumnInfo {
            id,
            field_type: FieldType::new(code),
            ..Default::default()
        }));
        let zone = tidb_datatype::SessionTimeZone::utc();
        let decoder = MemTableDecoder::new(&TableInfo::default(), &columns, zone.clone());
        let key = Key::from_bytes(encode_row_key_with_handle(5, &RecordHandle::Int(17)));
        let value = Datum::Bytes(vec![0xff; 65_536]);
        let encoded = tidb_tablecodec::encode_old_table_row(Some(&zone), std::slice::from_ref(&value), &[7])
        .unwrap();
        let decoded = decoder.decode_record_key_value(&crate::StmtContext::default(), &key, &encoded).unwrap();
        assert_eq!(decoded[0].go_bytes(), value.go_bytes());
        assert_eq!(&decoded[1..], &[Datum::Null, Datum::Int(17)]);

        let empty = decoder.decode_record_key_value(&crate::StmtContext::default(), &key, &[tidb_codec::NIL_FLAG]).unwrap();
        assert_eq!(empty, [Datum::Null, Datum::Null, Datum::Int(17)]);
    }

    fn key(name: &str) -> Key {
        Key::from_bytes(name.as_bytes().to_vec())
    }

    fn range(start: &str, end: &str) -> KeyRange {
        KeyRange { start_key: key(start), end_key: key(end) }
    }

    fn snapshot(entries: &[(&str, &str)]) -> Arc<MemBufferSnapshot> {
        Arc::new(MemBufferSnapshot::new(
            entries.iter().map(|(name, value)| (key(name), value.as_bytes().to_vec())).collect(),
        ))
    }

    fn drain(buffer: &TxnMemBuffer, kv_ranges: &[KeyRange], reverse: bool) -> Vec<(String, String)> {
        let mut seen = Vec::new();
        iter_txn_mem_buffer(buffer, kv_ranges, reverse, |key, value| {
            let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
            seen.push((text(key.as_bytes()), text(value)));
            Ok(())
        })
        .unwrap();
        seen
    }

    fn pairs(entries: &[(&str, &str)]) -> Vec<(String, String)> {
        entries.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect()
    }

    /// Within one transaction a row is ADDED, another is MODIFIED, and a
    /// third is DELETED, which writes its key with an EMPTY value.
    #[test]
    fn added_and_modified_rows_are_returned_and_deleted_rows_are_skipped() {
        let buffer = TxnMemBuffer {
            mem_buffer: snapshot(&[("k1", "added"), ("k2", "modified"), ("k3", "")]),
            snap_cache: None,
        };
        assert_eq!(drain(&buffer, &[range("a", "z")], false), pairs(&[("k1", "added"), ("k2", "modified")]));
        assert!(drain(&buffer, &[range("l", "z")], false).is_empty());
        assert!(drain(&buffer, &[], false).is_empty());
    }

    /// Go's union puts the buffer OVER the cached or temporary table's
    /// source: a key written by this transaction wins, and a key it deleted
    /// is gone even though the source still has it. A temporary table's
    /// source has tombstones of its own.
    #[test]
    fn the_buffer_shadows_the_cached_table_source() {
        let buffer = TxnMemBuffer {
            mem_buffer: snapshot(&[("k2", "dirty"), ("k3", "")]),
            snap_cache: Some(snapshot(&[("k1", "cached1"), ("k2", "cached2"), ("k3", "cached3"), ("k4", "")])),
        };
        let expected = [("k1", "cached1"), ("k2", "dirty")];
        assert_eq!(drain(&buffer, &[range("a", "z")], false), pairs(&expected));
        let reversed = [("k2", "dirty"), ("k1", "cached1")];
        assert_eq!(drain(&buffer, &[range("a", "z")], true), pairs(&reversed));
    }

    /// Ranges are walked in list order, and each range in the requested
    /// direction -- the property `buildMem*Reader`'s `slices.Reverse` of the
    /// range list depends on.
    #[test]
    fn ranges_are_walked_in_order_and_each_range_honors_the_direction() {
        let entries = [("a1", "1"), ("a2", "2"), ("b1", "3"), ("b2", "4")];
        let buffer = TxnMemBuffer { mem_buffer: snapshot(&entries), snap_cache: None };
        assert_eq!(drain(&buffer, &[range("a", "b"), range("b", "c")], false), pairs(&entries));
        let mut descending = pairs(&entries);
        descending.reverse();
        assert_eq!(drain(&buffer, &[range("b", "c"), range("a", "b")], true), descending);
    }
}

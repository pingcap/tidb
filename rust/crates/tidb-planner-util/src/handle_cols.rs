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

//! Go `pkg/planner/util/handle_cols.go`: the columns a table's row handle is
//! read from, and how the handle is built from them.

use std::ops::ControlFlow;

use tidb_planner_cascades_base::{new_hash_equaler, Hasher, NOT_NIL_FLAG};

/// Go `HandleCols`: the handle columns of a table read, and how a row's
/// handle is built from them.
#[derive(Clone, Debug)]
pub enum HandleCols {
    /// Go `IntHandleCols`.
    Int(IntHandleCols),
    /// Go `CommonHandleCols`.
    Common(CommonHandleCols),
}

/// Go `IntHandleCols`.
#[derive(Clone, Debug)]
pub struct IntHandleCols {
    /// Go `col`.
    pub col: tidb_expr::column::Column,
}

/// Go `CommonHandleCols`.
#[derive(Clone, Debug)]
pub struct CommonHandleCols {
    /// Go `tblInfo`.
    pub tbl_info: tidb_model::GoShared<tidb_model::TableInfo>,
    /// Go `idxInfo`: the clustered primary key.
    pub idx_info: tidb_model::GoShared<tidb_model::IndexInfo>,
    /// Go `columns`.
    pub columns: Vec<tidb_expr::column::Column>,
}

/// Go `NewIntHandleCols`.
#[must_use]
pub fn new_int_handle_cols(col: tidb_expr::column::Column) -> HandleCols {
    HandleCols::Int(IntHandleCols { col })
}

/// Go `NewCommonHandlesColsWithoutColsAlign`: the primary key's columns as
/// given, without aligning them to the table's columns.
#[must_use]
pub fn new_common_handles_cols_without_cols_align(
    tbl_info: tidb_model::GoShared<tidb_model::TableInfo>,
    idx_info: tidb_model::GoShared<tidb_model::IndexInfo>,
    cols: Vec<tidb_expr::column::Column>,
) -> HandleCols {
    HandleCols::Common(CommonHandleCols { tbl_info, idx_info, columns: cols })
}

/// The error Go's `sc.HandleError(err)` passes on from encoding a handle.
pub type HandleColsError = tidb_codec::CodecError;

impl IntHandleCols {
    /// Go `IntHandleCols.Hash64`.
    #[must_use]
    pub fn hash64(&self) -> u64 {
        let mut hasher = new_hash_equaler();
        hasher.hash_byte(NOT_NIL_FLAG);
        hasher.hash_uint64(self.col.hash64());
        hasher.sum64()
    }

    /// Go `IntHandleCols.Equals`.
    #[must_use]
    pub fn equals(&self, other: &Self) -> bool {
        self.col.equals(&other.col)
    }
}

impl CommonHandleCols {
    /// Go `CommonHandleCols.Hash64`: the table's and the index's ids, then the
    /// columns.
    #[must_use]
    pub fn hash64(&self) -> u64 {
        let mut hasher = new_hash_equaler();
        hasher.hash_byte(NOT_NIL_FLAG);
        hasher.hash_int64(self.tbl_info.read().id);
        hasher.hash_byte(NOT_NIL_FLAG);
        hasher.hash_int64(self.idx_info.read().id);
        hasher.hash_byte(NOT_NIL_FLAG);
        hasher.hash_int(self.columns.len() as i64);
        for one in &self.columns {
            hasher.hash_uint64(one.hash64());
        }
        hasher.sum64()
    }

    /// Go `CommonHandleCols.Equals`.
    #[must_use]
    pub fn equals(&self, other: &Self) -> bool {
        self.tbl_info.read().id == other.tbl_info.read().id
            && self.idx_info.read().id == other.idx_info.read().id
            && self.columns.len() == other.columns.len()
            && self.columns.iter().zip(&other.columns).all(|(one, other)| one.equals(other))
    }

    /// Go `NewCommonHandleCols`: the primary key's columns among
    /// `table_columns`, one per key column, by the key column's offset.
    #[must_use]
    pub fn new(
        tbl_info: tidb_model::GoShared<tidb_model::TableInfo>,
        idx_info: tidb_model::GoShared<tidb_model::IndexInfo>,
        table_columns: &[tidb_expr::column::Column],
    ) -> Self {
        let columns = idx_info
            .read()
            .columns
            .iter_deref()
            .map(|ic| table_columns[ic.read().offset as usize].clone())
            .collect();
        Self {
            tbl_info,
            idx_info,
            columns,
        }
    }

    /// Go `buildHandleByDatumsBuffer`: `TruncateIndexValues` over the primary
    /// key, `codec.EncodeKey`, `kv.NewCommonHandle`. Only a key column with a
    /// prefix length is copied.
    fn build_handle_by_datums_buffer<'a>(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        datum_buf: impl Clone + Iterator<Item = &'a tidb_datatype::Datum>,
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        let encoder = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled());
        let mut handle_bytes = Vec::new();
        let idx_info = self.idx_info.read();
        // Visited in place, for every row written: a handle of a key column
        // counts where all sessions of the table do.
        let whole = idx_info.columns.visit_deref(|_, ic| {
            if ic.length == tidb_datatype::UNSPECIFIED_LENGTH { ControlFlow::Continue(()) } else { ControlFlow::Break(()) }
        });
        if whole.is_continue() {
            encoder.append_key_refs_in_timezone(zone, &mut handle_bytes, datum_buf)?;
        } else {
            let tbl_info = self.tbl_info.read();
            let mut truncated: Vec<_> = datum_buf.cloned().collect();
            for (datum, ic) in truncated.iter_mut().zip(idx_info.columns.iter_deref()) {
                let ic = ic.read();
                let column = tbl_info.columns.get(ic.offset as usize).expect("a key column");
                tidb_tablecodec::cut_datum_by_prefix_len(datum, ic.length, &column.read().field_type);
            }
            encoder.append_key_refs_in_timezone(zone, &mut handle_bytes, truncated.iter())?;
        }
        Ok(tidb_kv::Handle::Common(tidb_kv::CommonHandle::new(handle_bytes)?))
    }

    fn ret_type(&self, i: usize) -> tidb_datatype::FieldType {
        self.columns[i].ret_type.as_deref().map_or_else(|| tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Null), tidb_datatype::FieldType::clone)
    }
}

impl HandleCols {
    /// The handle columns of a table: Go `NewIntHandleCols` over the one
    /// column of `columns`, or `NewCommonHandlesColsWithoutColsAlign` over all
    /// of them under the clustered table's primary key. `None` when the table
    /// or `columns` has none.
    #[must_use]
    pub fn of_table(
        tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
        columns: std::borrow::Cow<'_, [tidb_expr::column::Column]>,
    ) -> Option<Self> {
        let idx_info = {
            let table = tbl_info.read();
            if !table.is_common_handle {
                return columns.first().cloned().map(new_int_handle_cols);
            }
            table.indices.iter_deref().find(|index| index.read().primary)?
        };
        Some(new_common_handles_cols_without_cols_align(tbl_info.clone(), idx_info, columns.into_owned()))
    }

    /// Go `BuildHandle`: the handle of a row of the table read's schema.
    ///
    /// # Errors
    /// The handle does not encode.
    pub fn build_handle(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        match self {
            Self::Int(ib) => Ok(int_handle(row.get_int64(ib.col.index as usize))),
            Self::Common(cb) => {
                let datum_buf = cb
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, col)| row.get_datum(col.index as usize, &cb.ret_type(i)))
                    .collect::<Vec<_>>();
                cb.build_handle_by_datums_buffer(zone, datum_buf.iter())
            }
        }
    }

    /// Go `BuildHandleFromIndexRow`: the handle an index row carries last.
    ///
    /// # Errors
    /// The handle does not encode.
    pub fn build_handle_from_index_row(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        self.build_handle_ending_at(zone, row, row.len())
    }

    /// The handle in the columns of `row` before `end`.
    fn build_handle_ending_at(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        row: tidb_chunk::row::Row<'_>,
        end: usize,
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        match self {
            Self::Int(_) => Ok(int_handle(row.get_int64(end - 1))),
            Self::Common(cb) => {
                let start = end - cb.columns.len();
                let datum_buf: Vec<_> =
                    (0..cb.columns.len()).map(|i| row.get_datum(start + i, &cb.ret_type(i))).collect();
                cb.build_handle_by_datums_buffer(zone, datum_buf.iter())
            }
        }
    }

    /// Go `BuildPartitionHandleFromIndexRow`: the handle an index row carries
    /// before its last column, the physical table id.
    ///
    /// # Errors
    /// The handle does not encode.
    pub fn build_partition_handle_from_index_row(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        let handle = self.build_handle_ending_at(zone, row, row.len() - 1)?;
        Ok(tidb_kv::Handle::Partition(tidb_kv::PartitionHandle::new(
            row.get_int64(row.len() - 1),
            Some(handle),
        )))
    }

    /// Go `BuildHandleByDatums`.
    ///
    /// # Errors
    /// The handle does not encode.
    pub fn build_handle_by_datums(
        &self,
        zone: &tidb_datatype::SessionTimeZone,
        row: &[tidb_datatype::Datum],
    ) -> Result<tidb_kv::Handle, HandleColsError> {
        match self {
            Self::Int(ib) => Ok(int_handle(row[ib.col.index as usize].get_int64())),
            Self::Common(cb) => {
                cb.build_handle_by_datums_buffer(zone, cb.columns.iter().map(|col| &row[col.index as usize]))
            }
        }
    }

    /// Go `Compare(a, b, ctors, tpCtx)`: two rows ordered by the handle
    /// columns. As Go, an integer handle compares under the row's collator
    /// at its offset, a common handle under `ctors[i]` for its `i`-th
    /// column.
    ///
    /// # Errors
    /// Two values do not compare.
    pub fn compare(
        &self,
        a: &[tidb_datatype::Datum],
        b: &[tidb_datatype::Datum],
        ctors: &[tidb_charset::Collation],
    ) -> Result<std::cmp::Ordering, String> {
        let compare = |offset: usize, collator: tidb_charset::Collation| {
            a[offset].compare(&b[offset], collator).map_err(|error| format!("{error:?}"))
        };
        match self {
            Self::Int(ib) => compare(ib.col.index as usize, ctors[ib.col.index as usize]),
            Self::Common(cb) => {
                for (i, col) in cb.columns.iter().enumerate() {
                    let cmp = compare(col.index as usize, ctors[i])?;
                    if cmp != std::cmp::Ordering::Equal {
                        return Ok(cmp);
                    }
                }
                Ok(std::cmp::Ordering::Equal)
            }
        }
    }

    /// Go `IsInt`.
    #[must_use]
    pub fn is_int(&self) -> bool {
        matches!(self, Self::Int(_))
    }

    /// Go `NumCols`.
    #[must_use]
    pub fn num_cols(&self) -> usize {
        match self {
            Self::Int(_) => 1,
            Self::Common(cb) => cb.columns.len(),
        }
    }

    /// Go `MemoryUsage`: an integer handle's column, or
    /// `emptyCommonHandleColsSize` (two pointers and a slice) and the common
    /// handle's column pointers and columns.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        match self {
            Self::Int(ib) => ib.col.memory_usage(),
            Self::Common(cb) => {
                const EMPTY_COMMON_HANDLE_COLS_SIZE: i64 = 8 + 8 + 24;
                EMPTY_COMMON_HANDLE_COLS_SIZE
                    + cb.columns.capacity() as i64 * 8
                    + cb.columns.iter().map(tidb_expr::column::Column::memory_usage).sum::<i64>()
            }
        }
    }

    /// Go `GetCol`.
    #[must_use]
    pub fn get_col(&self, idx: usize) -> &tidb_expr::column::Column {
        match self {
            Self::Int(ib) => &ib.col,
            Self::Common(cb) => &cb.columns[idx],
        }
    }

    /// Go `GetFieldsTypes`: the integer handle's `LONGLONG`, or the common
    /// handle columns' types.
    #[must_use]
    pub fn get_fields_types(&self) -> Vec<tidb_datatype::FieldType> {
        match self {
            Self::Int(_) => vec![tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)],
            Self::Common(cb) => (0..cb.columns.len()).map(|i| cb.ret_type(i)).collect(),
        }
    }

    /// Go `ResolveIndices`: the columns' offsets in `schema`.
    ///
    /// # Errors
    /// A handle column is absent from `schema`.
    pub fn resolve_indices(&self, schema: &tidb_expr::schema::Schema) -> Result<Self, String> {
        let resolve = |col: &tidb_expr::column::Column| {
            let index = schema.column_index(col);
            if index < 0 {
                return Err(format!("Can't find column {} in schema", col.unique_id));
            }
            let mut col = col.clone();
            col.index = index as i64;
            Ok(col)
        };
        Ok(match self {
            Self::Int(ib) => Self::Int(IntHandleCols { col: resolve(&ib.col)? }),
            Self::Common(cb) => Self::Common(CommonHandleCols {
                tbl_info: cb.tbl_info.clone(),
                idx_info: cb.idx_info.clone(),
                columns: cb.columns.iter().map(resolve).collect::<Result<_, _>>()?,
            }),
        })
    }
}

fn int_handle(value: i64) -> tidb_kv::Handle {
    tidb_kv::Handle::Int(tidb_kv::IntHandle::new(value))
}

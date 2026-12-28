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

//! Go `physicalop/physical_common_plans.go`: `TblColPosInfo`, where the rows
//! of a table an UPDATE or a DELETE writes sit in a row of its read.

use std::borrow::Cow;

use tidb_datatype::Datum;
use tidb_expr::column::Column;
use tidb_planner_util::handle_cols::{new_int_handle_cols, HandleCols};
use tidb_table::tables::TableCommon;

/// Go `TblColPosInfo`: the position range of a written table's columns in a
/// row of the read, and its handle.
#[derive(Clone, Debug)]
pub struct TblColPosInfo {
    /// Go `TblID`.
    pub tbl_id: i64,
    /// Go `Start`: the first of the table's columns in the row.
    pub start: usize,
    /// Go `End`: one past the last of them.
    pub end: usize,
    /// Go `HandleCols`, whose columns' `index` is their place in the row.
    pub handle_cols: HandleCols,
    /// The table's column offsets at `start..end` when a DELETE's read leaves
    /// some out; `None` when it carries every column. (Go records the index
    /// columns' places instead, `IndexesRowLayout`.)
    pub kept: Option<Box<[usize]>>,
}

impl TblColPosInfo {
    /// The layout of a read that carries every column of `table`, then
    /// `_tidb_rowid` where that is the handle. `None` for a table whose
    /// metadata names no handle.
    #[must_use]
    pub fn of_table(table: &TableCommon) -> Option<Self> {
        let end = table.columns().len();
        let column = |offset: usize| {
            let stored = table.columns()[offset].read();
            let mut column = Column::new(0, stored.field_type.clone());
            column.id = stored.id;
            column.index = offset as i64;
            column
        };
        let handle_cols = if let Some(offset) = table.pk_handle_offset() {
            new_int_handle_cols(column(offset))
        } else if table.common_handle_offsets().is_empty() {
            let extra = tidb_model::ColumnInfo::new_extra_handle_col_info();
            let mut handle = Column::new(0, extra.field_type.clone());
            handle.id = extra.id;
            handle.index = end as i64;
            new_int_handle_cols(handle)
        } else {
            let columns: Vec<_> = table.common_handle_offsets().iter().map(|offset| column(*offset)).collect();
            HandleCols::of_table(&table.meta(), columns.into())?
        };
        Some(Self { tbl_id: table.table_id(), start: 0, end, handle_cols, kept: None })
    }

    /// Go `unmatchedOuterRow`: whether an outer join padded this table's side
    /// of `row` with NULLs, so that it holds no row of the table.
    #[must_use]
    pub fn unmatched_outer_row(&self, row: &[Datum]) -> bool {
        row[self.handle_cols.get_col(0).index as usize].is_null()
    }

    /// The table's whole row, `width` columns wide, out of `row`: a column
    /// the read left out is NULL. The kept values of a pruned read are moved
    /// out of `row`.
    #[must_use]
    pub fn stored_row<'r>(&self, row: &'r mut [Datum], width: usize) -> Cow<'r, [Datum]> {
        let Some(kept) = &self.kept else {
            return Cow::Borrowed(&row[self.start..self.end]);
        };
        let mut stored = vec![Datum::Null; width];
        for (offset, value) in kept.iter().zip(&mut row[self.start..self.end]) {
            stored[*offset] = std::mem::replace(value, Datum::Null);
        }
        Cow::Owned(stored)
    }
}

/// One table an UPDATE or a DELETE writes: an entry of Go's `TblColPosInfos`
/// with what Go reads from the `table.Table` beside it.
#[derive(Clone, Debug)]
pub struct WrittenTable {
    /// The table's schema.
    pub database: tidb_ast::Name,
    /// The table's name.
    pub table: tidb_ast::Name,
    /// The alias the statement calls it by, when that is not its name.
    pub alias: Option<tidb_ast::Name>,
    /// The partitions a `PARTITION (...)` clause on the reference names.
    pub partitions: Vec<String>,
    /// Go `TblColPosInfo`.
    pub col_pos: TblColPosInfo,
}

impl WrittenTable {
    /// The name the statement calls it by: its alias, else its name.
    #[must_use]
    pub fn visible(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }
}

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

//! Go `pkg/executor/internal/util/mview_cast.go`.

use tidb_datatype::{Datum, FieldType};
use tidb_executor_mviewdeltamergeagg::TargetColumn;

use super::DriverError;

/// Go `MViewRowCaster`: the target column conversions a refresh applies
/// before it writes records directly. The statement context already has the
/// view definition's SQL mode, whose strictness decides an overflow.
pub(crate) struct MViewRowCaster<'a> {
    ctx: &'a crate::StmtContext,
    pub(crate) cols: Vec<TargetColumn>,
}

impl<'a> MViewRowCaster<'a> {
    /// Go `NewMViewRowCaster` over the table's writable columns.
    pub(crate) fn new(ctx: &'a crate::StmtContext, cols: Vec<TargetColumn>) -> Self {
        Self { ctx, cols }
    }

    fn cast(&self, value: Datum, col: &TargetColumn) -> Result<Datum, DriverError> {
        tidb_table::column::cast_value(value, &col.field_type, &col.name, self.ctx, false)
            .map_err(|error| DriverError::Exec(crate::ExecError::Mysql(error.to_mysql_error())))
    }

    /// Go `CastInsert`: the whole row in the table's column types.
    pub(crate) fn cast_insert(&self, row: &mut [Datum]) -> Result<(), DriverError> {
        for (value, col) in row.iter_mut().zip(&self.cols) {
            *value = self.cast(std::mem::take(value), col)?;
        }
        Ok(())
    }

    /// Go `CastUpdate`: converts the changed columns and answers whether the
    /// stored row changes. Rounding or clipping can turn a difference of the
    /// raw results into none.
    pub(crate) fn cast_update(
        &self,
        old_row: &[Datum],
        new_row: &mut [Datum],
        touched: &mut [bool],
    ) -> Result<bool, DriverError> {
        let mut changed = false;
        for (i, dirty) in touched.iter_mut().enumerate().filter(|(_, dirty)| **dirty) {
            new_row[i] = self.cast(std::mem::take(&mut new_row[i]), &self.cols[i])?;
            // Go `val.Compare(typeCtx, &oldRow[i], collate.GetBinaryCollator())`.
            *dirty = new_row[i]
                .compare(&old_row[i], tidb_charset::Collation::Binary)
                .map_err(|error| DriverError::Exec(crate::ExecError::internal(error.to_string())))?
                .is_ne();
            changed |= *dirty;
        }
        Ok(changed)
    }
}

/// Go `WritableCols()` as the refresh writers read it.
pub(crate) fn target_columns(table: &tidb_table::tables::TableCommon) -> Vec<TargetColumn> {
    table
        .writable_columns()
        .map(|(_, column)| {
            let info = column.info.read();
            TargetColumn {
                name: info.name.original().to_owned(),
                offset: info.offset as usize,
                field_type: FieldType::clone(&info.field_type),
            }
        })
        .collect()
}

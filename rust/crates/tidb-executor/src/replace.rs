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

//! Go `pkg/executor/replace.go`: `ReplaceExec`.

use tidb_datatype::Datum;
use tidb_driver_error::DriverError;

use crate::batch_checker::ToBeCheckedRow;
use crate::driver::batch_dml::BatchDml;
use crate::driver::{kv_write_error, DmlSourceCursor};
use crate::insert_common::{insert_rows, insert_rows_from_select, InsertCommon, InsertValues};
use tidb_table::tables::DupKeyCheckMode;

/// Go `ReplaceExec`.
pub(crate) struct ReplaceExec<'v, 'a> {
    /// Go embeds `*InsertValues`.
    pub(crate) values: &'v mut InsertValues<'a>,
}

impl ReplaceExec<'_, '_> {
    /// Go `ReplaceExec.Next`.
    pub(crate) fn next(
        &mut self,
        source: Option<&mut DmlSourceCursor<'_>>,
        batch: Option<&mut BatchDml<'_>>,
    ) -> Result<(), DriverError> {
        let _collect_allocator_stats = self.values.collect_allocator_stats();
        match source {
            Some(source) => insert_rows_from_select(self, source, batch),
            None => insert_rows(self, batch),
        }
    }

    /// Go `ReplaceExec.setMessage`.
    pub(crate) fn set_message(&self, has_select: bool) {
        let ctx = self.values.ctx;
        let records = self.values.record_rows;
        if has_select || records > 1 {
            ctx.set_message(format!(
                "Records: {records}  Duplicates: {}  Warnings: {}",
                ctx.affected_rows().saturating_sub(records),
                ctx.warning_count()
            ));
        }
    }

    /// Go `ReplaceExec.replaceRow`: removes all duplicate rows for one row,
    /// then inserts it, unless one of them equals it.
    fn replace_row(
        &mut self,
        row: &[Datum],
        r: &ToBeCheckedRow<'_>,
        dup_key_check: DupKeyCheckMode,
    ) -> Result<(), DriverError> {
        if let Some((handle, key)) = &r.handle_key {
            let store = crate::statement_store_ref(self.values.ctx);
            let existing =
                self.values.layout.table.get_key_in_txn(store, &key.new_key).map_err(kv_write_error)?;
            if existing.is_some() && self.values.remove_row(r.physical_id, handle, r.row, true)? {
                return Ok(());
            }
        }
        // Keep on removing duplicated rows: a removal can expose another (a
        // temporary index's history names the next handle).
        while let Some(row_unchanged) = self.remove_index_row(r)? {
            if row_unchanged {
                return Ok(());
            }
        }
        self.values.add_record(row, dup_key_check)
    }

    /// Go `ReplaceExec.removeIndexRow`: removes the row which has a duplicated
    /// key. `None` when no key is duplicated, else whether the row is the same
    /// one and stays.
    fn remove_index_row(&mut self, r: &ToBeCheckedRow<'_>) -> Result<Option<bool>, DriverError> {
        let store = crate::statement_store_ref(self.values.ctx);
        for uk in &r.unique_keys {
            let duplicated = uk.fetch_duplicated_handle(&self.values.layout.table, store, r.physical_id)?;
            if let Some((physical_id, handle)) = duplicated {
                return self.values.remove_row(physical_id, &handle, r.row, true).map(Some);
            }
        }
        Ok(None)
    }
}

impl<'a> InsertCommon<'a> for ReplaceExec<'_, 'a> {
    fn insert_common(&mut self) -> &mut InsertValues<'a> {
        self.values
    }

    /// Go `ReplaceExec.exec`: MySQL's algorithm deletes the conflicting rows
    /// and adds the new one, so a replaced row counts two affected rows.
    fn exec(&mut self, rows: &[Vec<Datum>]) -> Result<(), DriverError> {
        let ctx = self.values.ctx;
        let _collect_runtime_stats = self.values.collect_snapshot_stats();
        let to_be_checked_rows = self.values.get_keys_need_check(rows, false)?;
        let prefetch_start = std::time::Instant::now();
        self.values.prefetch_data_cache(&to_be_checked_rows)?;
        if let Some(stats) = self.values.stats {
            stats.borrow_mut().prefetch = prefetch_start.elapsed();
        }
        self.values.record_rows += rows.len() as u64;
        self.values.record_write_cpu_work(rows.len());
        let dup_key_check = self.values.optimize_dup_key_check_for_normal_insert();
        for (row, checked) in rows.iter().zip(&to_be_checked_rows) {
            self.replace_row(row, checked, dup_key_check)?;
        }
        crate::txn_may_flush(ctx)
    }
}

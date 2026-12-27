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

use crate::driver::batch_dml::BatchDml;
use crate::driver::DmlSourceCursor;
use crate::insert_common::{
    insert_rows, insert_rows_from_select, DupKeyCheckMode, InsertCommon,
    InsertValues,
};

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

    /// Go `ReplaceExec.replaceRow`: removes the rows `row` duplicates, then
    /// adds it, unless one of them equals it.
    fn replace_row(&mut self, row: &[Datum], dup_key_check: DupKeyCheckMode) -> Result<(), DriverError> {
        let stored = self.values.split_extra_handle(row).0;
        let conflicts = self.values.row_conflicts(stored)?;
        if self.values.remove_conflicts(stored, conflicts)? {
            return Ok(());
        }
        self.values.add_record(row, dup_key_check)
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
        let prefetch_start = std::time::Instant::now();
        self.values.prefetch_data_cache(rows)?;
        if let Some(stats) = self.values.stats {
            stats.borrow_mut().prefetch = prefetch_start.elapsed();
        }
        self.values.record_rows += rows.len() as u64;
        self.values.record_write_cpu_work(rows.len());
        let dup_key_check = self.values.optimize_dup_key_check_for_normal_insert();
        for row in rows {
            self.replace_row(row, dup_key_check)?;
        }
        crate::txn_may_flush(ctx)
    }
}

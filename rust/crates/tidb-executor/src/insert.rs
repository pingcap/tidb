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

//! Go `pkg/executor/insert.go`: `InsertExec`.

use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::{DriverError, ExecError};
use tidb_expr::expression::Expression;
use tidb_table::tables::TableHandle;

use crate::batch_checker::ToBeCheckedRow;
use crate::driver::batch_dml::BatchDml;
use crate::driver::update_record::UpdateRecords;
use crate::driver::write_cast::{cast_value_for_assignment, complete_new_warnings, GeneratedWrite};
use crate::driver::{
    planner_error_to_driver, row_chunk, DmlSourceCursor,
    PlannedInsert, PreparedOnUpdateNow,
};
use crate::insert_common::{
    insert_rows, insert_rows_from_select, InsertCommon, InsertTargetLayout,
    InsertValues,
};

/// Go `InsertExec`.
pub(crate) struct InsertExec<'v, 'a> {
    /// Go embeds `*InsertValues`.
    pub(crate) values: &'v mut InsertValues<'a>,
    /// Go `OnDuplicate`, `None` when it is empty. `ResolveOnDuplicate` drops an
    /// assignment of DEFAULT to a generated column, so a statement whose every
    /// assignment was dropped is a plain INSERT, which reports its duplicate.
    on_duplicate: Option<OnDuplicate>,
    /// Go `StmtCtx.TouchedRows`.
    touched_rows: u64,
}

/// One assignment of ON DUPLICATE KEY UPDATE.
struct OnDuplicateAssignment {
    /// The assigned column among the visible ones.
    offset: usize,
    /// Built over Go's `Schema4OnDuplicate`.
    value: Expression,
    /// Go `Assignment.LazyErr`: a scalar subquery's 1242 raised while the
    /// assignment was built, which only a row meeting a duplicate reports.
    lazy_error: Option<DriverError>,
}

/// Go `InsertExec.OnDuplicate` with its evaluation buffer.
struct OnDuplicate {
    assignments: Vec<OnDuplicateAssignment>,
    /// The assigned columns' stored offsets.
    assigned: Vec<usize>,
    on_update_now: PreparedOnUpdateNow,
    /// The types of the visible columns.
    column_types: Vec<FieldType>,
    /// How many fields Go appended to the SELECT for the assignments.
    extra_len: usize,
    /// Go `initEvalBuffer4Dup`: the types of `row4Update`, which holds the
    /// stored row, the appended fields and the would-be row.
    row_types: Vec<FieldType>,
}

impl OnDuplicate {
    fn new(
        planned: &PlannedInsert,
        layout: &InsertTargetLayout,
        extra_types: &[FieldType],
    ) -> Result<Option<Self>, DriverError> {
        let on_duplicate = &planned.expressions.on_duplicate;
        if on_duplicate.is_empty() {
            return Ok(None);
        }
        let assigned: Vec<usize> =
            on_duplicate.iter().map(|assignment| layout.visible_offsets[assignment.offset]).collect();
        let column_types: Vec<FieldType> =
            layout.column_list.iter().map(|(_, field_type)| field_type.clone()).collect();
        Ok(Some(Self {
            assignments: on_duplicate
                .iter()
                .map(|assignment| OnDuplicateAssignment {
                    offset: assignment.offset,
                    value: assignment.expr.clone(),
                    lazy_error: assignment.lazy_error.clone().map(planner_error_to_driver),
                })
                .collect(),
            on_update_now: PreparedOnUpdateNow::new(&layout.stored_meta, assigned.iter().copied())?,
            assigned,
            extra_len: extra_types.len(),
            row_types: column_types.iter().chain(extra_types).chain(&column_types).cloned().collect(),
            column_types,
        }))
    }
}

impl<'v, 'a> InsertExec<'v, 'a> {
    /// Go `executorBuilder.buildInsert`'s executor. `extra_types` are the
    /// fields the planner appended to the SELECT for the assignments.
    pub(crate) fn new(
        values: &'v mut InsertValues<'a>,
        planned: &PlannedInsert,
        extra_types: &[FieldType],
    ) -> Result<Self, DriverError> {
        let on_duplicate = OnDuplicate::new(planned, values.layout, extra_types)?;
        Ok(Self { values, on_duplicate, touched_rows: 0 })
    }

    /// Go `InsertExec.Next`.
    pub(crate) fn next(
        &mut self,
        source: Option<&mut DmlSourceCursor<'_>>,
        batch: Option<&mut BatchDml<'_>>,
    ) -> Result<(), DriverError> {
        let _collect_allocator_stats = self.values.collect_allocator_stats();
        if let Some(source) = source {
            return insert_rows_from_select(self, source, batch);
        }
        match insert_rows(self, batch) {
            // The AutoID service's retry limit is another error, which IGNORE
            // does not forgive.
            Err(error)
                if self.values.ignore_err
                    && self.on_duplicate.is_none()
                    && error.equal(&tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED) =>
            {
                self.values.handle_warning(&error.to_mysql_error());
                Ok(())
            }
            result => result,
        }
    }

    /// Go `InsertExec.setMessage`.
    pub(crate) fn set_message(&self, has_select: bool) {
        let ctx = self.values.ctx;
        let records = self.values.record_rows;
        if !has_select && records <= 1 {
            return;
        }
        let duplicates = if self.values.ignore_err {
            // Go `batchUpdateDupRows` counts no added row as copied, only what
            // `updateRecord` changed.
            let copied = if self.on_duplicate.is_some() { ctx.updated_rows() } else { self.values.copied_rows };
            records.saturating_sub(copied)
        } else if ctx.client_found_rows() {
            self.touched_rows
        } else {
            // Go `stmtCtx.UpdatedRows()`, its cascades' updates included.
            ctx.updated_rows()
        };
        ctx.set_message(format!(
            "Records: {records}  Duplicates: {duplicates}  Warnings: {}",
            ctx.warning_count()
        ));
    }

    /// Go `InsertExec.batchUpdateDupRows`: updates the stored row a new one
    /// duplicates, and adds the others.
    fn batch_update_dup_rows(&mut self, rows: &[Vec<Datum>]) -> Result<(), DriverError> {
        let start = std::time::Instant::now();
        let to_be_checked_rows = self.values.get_keys_need_check(rows, self.values.ignore_err)?;
        let prefetch_start = std::time::Instant::now();
        self.values.prefetch_data_cache(&to_be_checked_rows)?;
        if let Some(stats) = self.values.stats {
            stats.borrow_mut().prefetch += prefetch_start.elapsed();
        }
        let dup_key_check = self.values.optimize_dup_key_check_for_normal_insert();
        for (i, (row, checked)) in rows.iter().zip(&to_be_checked_rows).enumerate() {
            // A row without a partition has no keys: adding it fails.
            if !self.update_duplicate(i, row, checked)? {
                self.values.add_record(row, dup_key_check)?;
            }
        }
        if let Some(stats) = self.values.stats {
            stats.borrow_mut().check_insert_time += start.elapsed();
        }
        Ok(())
    }

    /// The key checks of Go's `batchUpdateDupRows` loop: `true` when `row`
    /// updated the row it duplicates.
    #[inline(never)] // its frame is not under the batch's reads
    fn update_duplicate(
        &mut self,
        idx_in_batch: usize,
        row: &[Datum],
        r: &ToBeCheckedRow<'_>,
    ) -> Result<bool, DriverError> {
        if let Some((handle, _)) = &r.handle_key {
            if self.update_dup_row(idx_in_batch, row, r.physical_id, handle)? {
                return Ok(true);
            }
        }
        for uk in &r.unique_keys {
            let store = crate::statement_store_ref(self.values.ctx);
            let Some((physical_id, handle)) =
                uk.fetch_duplicated_handle(&self.values.layout.table, store, r.physical_id)?
            else {
                continue;
            };
            if !self.update_dup_row(idx_in_batch, row, physical_id, &handle)? {
                // A unique key names the handle, but the handle points to
                // nothing.
                tidb_logutil::bg_logger().error(
                    "get old row failed when insert on dup",
                    &[
                        tidb_log::Field::string(
                            "uniqueKey",
                            tidb_goruntime::go_hex::encode_to_string(uk.new_key.as_ref()),
                        ),
                        tidb_log::Field::string("handle", handle.to_string()),
                        tidb_log::Field::string("toBeInsertedRow", tidb_datatype::datums_to_str_no_err(r.row)),
                    ],
                );
                return Err(DriverError::from(tidb_kv::kv_errors::ERR_NOT_EXIST.clone()));
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Go `InsertExec.updateDupRow`: `false` (Go's `kv.ErrNotExist`) when the
    /// handle names no row.
    fn update_dup_row(
        &mut self,
        idx_in_batch: usize,
        candidate: &[Datum],
        physical_id: i64,
        handle: &TableHandle,
    ) -> Result<bool, DriverError> {
        let Some(old_row) = self.values.get_old_row(physical_id, handle)? else {
            return Ok(false);
        };
        self.do_dup_row_update(idx_in_batch, candidate, handle, &old_row)?;
        Ok(true)
    }

    /// Go `InsertExec.doDupRowUpdate`: the assignments read the EXISTING row
    /// (`c = c + 1` on a stored 10 gives 11), and `VALUES(col)` the row that
    /// would have been inserted.
    fn do_dup_row_update(
        &mut self,
        idx_in_batch: usize,
        candidate: &[Datum],
        handle: &TableHandle,
        old_row: &[Datum],
    ) -> Result<(), DriverError> {
        let Self { values: e, on_duplicate, touched_rows } = self;
        let on_duplicate = on_duplicate.as_ref().expect("only ON DUPLICATE KEY UPDATE updates a duplicate");
        let ctx = e.ctx;
        let layout = e.layout;
        let extra_cols = e.extra_cols.get_mut(idx_in_batch).map(std::mem::take).unwrap_or_default();
        // The statement's visible columns, then the extra handle.
        let sql_row = |row: &[Datum], extra_handle: Option<Datum>| -> Vec<Datum> {
            layout.visible_offsets.iter().map(|offset| row[*offset].clone()).chain(extra_handle).collect()
        };
        let old_handle = layout.extra_handle_offset.map(|_| {
            Datum::Int(
                crate::driver::extra_handle_value(handle).expect("heap row has an integer handle"),
            )
        });
        let (row, extra_handle) = layout.split_extra_handle(candidate);
        let new_row = sql_row(row, extra_handle.cloned());
        // `VALUES(col)` reads Go's `CurrInsertValues`.
        ctx.set_current_insert_values(new_row.clone());
        let mut new_data = old_row.to_vec();
        let assigned = (|| {
            let mut warn_cnt = ctx.warning_count();
            for assignment in &on_duplicate.assignments {
                if let Some(error) = &assignment.lazy_error {
                    return Err(error.clone());
                }
                // Each assignment reads the row as the earlier ones left it.
                let mut row4_update = sql_row(&new_data, old_handle.clone());
                row4_update.extend(
                    extra_cols
                        .iter()
                        .cloned()
                        .chain(std::iter::repeat(Datum::Null))
                        .take(on_duplicate.extra_len),
                );
                row4_update.extend_from_slice(&new_row);
                let chunk = row_chunk(&row4_update, &on_duplicate.row_types)?;
                let value = assignment
                    .value
                    .eval_datum(ctx, chunk.get_row(0))
                    .map_err(|error| DriverError::Exec(ExecError::Eval(error)))?;
                let (name, field_type) = &layout.column_list[assignment.offset];
                let value = cast_value_for_assignment(value, field_type, name, idx_in_batch, ctx)?;
                complete_new_warnings(ctx, warn_cnt, &value, field_type, name, idx_in_batch);
                warn_cnt = ctx.warning_count();
                new_data[layout.visible_offsets[assignment.offset]] = value;
            }
            Ok(())
        })();
        ctx.clear_current_insert_values();
        assigned?;
        let updated = row_chunk(&sql_row(&new_data, old_handle), &on_duplicate.column_types)?;
        on_duplicate.on_update_now.apply(old_row, &mut new_data, ctx, Some(updated.get_row(0)))?;
        let outcome = UpdateRecords::new(e.fk).with_mlogs(e.mlogs).write(
            e.catalog,
            &layout.database,
            &layout.table_name,
            handle,
            old_row,
            &mut new_data,
            e.selected_partitions.as_deref(),
            e.ignore_err,
            GeneratedWrite::OnDuplicate { row_index: idx_in_batch, null_level: e.bad_null_level },
            &on_duplicate.assigned,
            ctx,
        )?;
        // Go returns before its insert id when `updateRecord` ignored the row.
        if outcome.touched() {
            *touched_rows += 1;
            // The OK packet's insert id is the updated row's AUTO_INCREMENT
            // value when the statement has affected rows, and 0 otherwise (Go
            // issue 55965).
            if let Some(id) = layout.table.auto_increment_offset().and_then(|offset| new_data.get(offset)) {
                ctx.record_given_insert_id(if ctx.affected_rows() > 0 { id.get_int64() as u64 } else { 0 });
            }
        }
        Ok(())
    }
}

impl<'a> InsertCommon<'a> for InsertExec<'_, 'a> {
    fn insert_common(&mut self) -> &mut InsertValues<'a> {
        self.values
    }

    /// Go `InsertExec.exec`.
    fn exec(&mut self, rows: &[Vec<Datum>]) -> Result<(), DriverError> {
        let ctx = self.values.ctx;
        let layout = self.values.layout;
        tidb_tracing::thread_event(|| {
            format!("insert {} rows into table `{}`", rows.len(), layout.table_name.to_lowercase())
        });
        let _collect_runtime_stats = self.values.collect_snapshot_stats();
        self.values.record_rows += rows.len() as u64;
        self.values.record_write_cpu_work(rows.len());
        if self.on_duplicate.is_some() {
            self.batch_update_dup_rows(rows)?;
        } else if self.values.ignore_err {
            self.values.batch_check_and_insert(rows, false)?;
        } else {
            let start = self.values.stats.map(|_| std::time::Instant::now());
            self.values.add_records(rows)?;
            if let (Some(stats), Some(start)) = (self.values.stats, start) {
                stats.borrow_mut().check_insert_time += start.elapsed();
            }
        }
        crate::txn_may_flush(ctx)
    }
}

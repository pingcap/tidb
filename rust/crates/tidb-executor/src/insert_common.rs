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

//! Go `pkg/executor/insert_common.go`: `InsertValues`, what `InsertExec`,
//! `ReplaceExec` and `LOAD DATA`'s workers share: building a row from a VALUES
//! list, a selected row or a loaded one, its auto ids, and the checks and
//! writes of the finished rows.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_autoid::AutoIdError;
use tidb_context::{SqlWarn, WarningLevel};
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::{DriverError, ExecError};
use tidb_expr::expression::Expression;
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::{split_table_path, SessionExtendedInfoSchema, TableEntry};
use tidb_planner::plan_builder::update::WRITE_ROW_ID_REFUSED;
use tidb_table::tables::auto_increment::get_auto_record_id;
use tidb_kv::storage::TableStorage;
use tidb_kv::Key;
use tidb_table::tables::{
    index_entries, AddRecordOpt, DupKeyCheckMode, PessimisticLazyDupKeyCheckMode, TableCommon, TableHandle,
};
use tidb_terror::MysqlError;
use tidb_variable::mem_quota;

use crate::batch_checker::{self, KeyValueWithDupInfo, ToBeCheckedRow};
use crate::driver::batch_dml::BatchDml;
use crate::driver::delete_record::DeleteRecords;
use crate::driver::exchange_partition::{exchange_partition_check, ExchangePartitionCheck};
use crate::adapter::exec_stmt::DmlExec;
use crate::driver::write_cast::{
    cast_value_shaped, complete_insert_err, complete_new_warnings, handle_cast_err,
    materialize_generated_for_write, CastShape, GeneratedWrite,
};
use crate::driver::{
    column_metadata, kv_column_metadata, kv_read_error, kv_write_error,
    materialize_column_default, planner_bridge, planner_error_to_driver,
    update_record, ColumnDefaultMeta, DefaultUse, DmlSourceCursor, MLogTables, PlannedInsert,
};
use crate::foreign_key::WithForeignKeyTrigger;
use crate::StmtContext;

/// Go `insertCommon`: the executor a batch of built rows is handed to.
pub(crate) trait InsertCommon<'a> {
    /// Go `insertCommon`.
    fn insert_common(&mut self) -> &mut InsertValues<'a>;
    /// Go `exec`: writes `rows`.
    fn exec(&mut self, rows: &[Vec<Datum>]) -> Result<(), DriverError>;
}

/// Go `getPessimisticLazyCheckMode`.
pub(crate) fn get_pessimistic_lazy_check_mode(ctx: &StmtContext) -> PessimisticLazyDupKeyCheckMode {
    if ctx.pessimistic_check_in_prewrite() {
        PessimisticLazyDupKeyCheckMode::InPrewrite
    } else {
        PessimisticLazyDupKeyCheckMode::InAcquireLock
    }
}

/// The AUTO_INCREMENT column's place among the visible columns and in the
/// stored row.
#[derive(Clone, Copy)]
struct AutoIncrementColumn {
    visible: usize,
    stored: usize,
}

/// Go `InsertValues`.
pub(crate) struct InsertValues<'a> {
    pub(crate) ctx: &'a StmtContext,
    pub(crate) catalog: &'a mut SessionExtendedInfoSchema,
    /// Go `Table`, `Columns` and `insertColumns`.
    pub(crate) layout: &'a InsertTargetLayout,
    /// Go `Lists`.
    lists: &'a [Vec<Option<Expression>>],
    /// Go `GenExprs`.
    gen_exprs: Option<&'a [Option<Expression>]>,
    all_assignments_are_constant: bool,
    /// Go `rowCount`.
    pub(crate) row_count: usize,
    /// Go `lastInsertID`: the statement's first allocated id.
    pub(crate) last_insert_id: u64,
    /// Go `colDefaultVals`: the defaults already evaluated, kept only for a
    /// statement of more than one VALUES list.
    col_default_vals: Vec<Option<Datum>>,
    /// Go `evalBuffer`, only for a list that names a column (`hasRefCols`).
    eval_buffer: Option<tidb_chunk::mutrow::MutRow>,
    /// Go `hasValue`: whether each column of the row being built has a value.
    has_value: Vec<bool>,
    /// Go `lazyFillAutoID`: a VALUES insert allocates the ids of its batch at
    /// once, after the rows were built.
    lazy_fill_auto_id: bool,
    pub(crate) mem_tracker: mem_quota::WriteMemory,
    /// Go `rowLen`: how many of a selected row's fields fill the insert.
    row_len: usize,
    /// Go `SessionVars.CurrInsertBatchExtraCols`: the fields appended to the
    /// batch's selected rows for ON DUPLICATE KEY UPDATE.
    pub(crate) extra_cols: Vec<Vec<Datum>>,
    /// Go `stats`.
    pub(crate) stats: Option<&'a RefCell<InsertRuntimeStat>>,
    dml: Option<&'a DmlExec>,
    /// Go `fkChecks` and `fkCascades`; LOAD DATA has none.
    pub(crate) fk: &'a RefCell<WithForeignKeyTrigger>,
    /// The table's materialized view log.
    pub(crate) mlogs: &'a MLogTables,
    /// Go `StmtCtx.InLoadDataStmt`.
    in_load_data: bool,
    /// Go `ignoreErr`.
    pub(crate) ignore_err: bool,
    /// Whether `handleErr` makes a value's error a warning: IGNORE, or a LOAD
    /// DATA that is not restrictive.
    lenient: bool,
    pub(crate) has_on_duplicate: bool,
    /// Go `errctx.ErrGroupBadNull`'s level.
    pub(crate) bad_null_level: crate::bad_null::NullLevel,
    /// Go `partitionTableWithGivenSets`: the partitions the statement names.
    pub(crate) selected_partitions: Option<Vec<i64>>,
    exchange_check: Option<ExchangePartitionCheck>,
    auto_increment: Option<AutoIncrementColumn>,
    /// The statement's allocator calls, made while its `Next` collects their
    /// runtime stats.
    auto_id_call: std::cell::OnceCell<tidb_autoid::AutoIdCall>,
    /// The AUTO_RANDOM column among the visible columns.
    auto_random: Option<usize>,
    is_ttl_table: bool,
    /// Go `StmtCtx.RecordRows`, `CopiedRows` and `DeletedRows`.
    pub(crate) record_rows: u64,
    pub(crate) copied_rows: u64,
    pub(crate) deleted_rows: u64,
}

impl<'a> InsertValues<'a> {
    /// Go `executorBuilder.buildInsert` / `buildReplace` / `buildLoadData`'s
    /// `InsertValues`. `load_restrictive` is a LOAD DATA's `Restrictive`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        insert: &tidb_ast::InsertStmt,
        layout: &'a InsertTargetLayout,
        planned: Option<&'a PlannedInsert>,
        load_restrictive: Option<bool>,
        catalog: &'a mut SessionExtendedInfoSchema,
        ctx: &'a StmtContext,
        fk: &'a RefCell<WithForeignKeyTrigger>,
        mlogs: &'a MLogTables,
        dml: Option<&'a DmlExec>,
    ) -> Result<Self, DriverError> {
        let table = &layout.table;
        let exchange_check = exchange_partition_check(catalog, &layout.database, &layout.table_name)?;
        let selected_partitions = selected_partition_ids(&insert.partitions, table, &layout.table_name)?;
        let values_insert = insert.source.is_none() && load_restrictive.is_none();
        let (lists, gen_exprs, all_assignments_are_constant, has_on_duplicate) = match planned {
            Some(planned) => (
                planned.expressions.lists.as_slice(),
                Some(planned.expressions.generated.as_slice()).filter(|generated| !generated.is_empty()),
                planned.expressions.all_assignments_are_constant,
                !planned.expressions.on_duplicate.is_empty(),
            ),
            None => (&[][..], None, false, false),
        };
        if values_insert && lists.len() != insert.rows.len() {
            return Err(DriverError::unsupported("an INSERT's VALUES lists were not planned"));
        }
        // Go `checkRefColumn`'s `NeedFillDefaultValue`: a VALUES expression
        // names a column of the row, so `SET a = 1, b = a + 1` reads the `a`
        // just written and `VALUES (a)` the default.
        let has_ref_cols = values_insert
            && !all_assignments_are_constant
            && insert
                .rows
                .iter()
                .flatten()
                .any(|value| value.flags() & tidb_ast::FLAG_HAS_REFERENCE != 0);
        let eval_buffer = has_ref_cols.then(|| {
            let field_types: Vec<FieldType> =
                layout.column_meta.iter().map(|meta| meta.field_type.clone()).collect();
            tidb_chunk::mutrow::MutRow::mut_row_from_types(&field_types)
        });
        // A row holds the visible columns until its hidden generated ones are
        // computed.
        let visible_position =
            |stored: usize| layout.visible_offsets.iter().position(|offset| *offset == stored);
        let auto_increment = table.auto_increment_offset().and_then(|stored| {
            visible_position(stored).map(|visible| AutoIncrementColumn { visible, stored })
        });
        Ok(Self {
            ctx,
            layout,
            lists,
            gen_exprs,
            all_assignments_are_constant,
            row_count: 0,
            last_insert_id: 0,
            col_default_vals: Vec::new(),
            eval_buffer,
            has_value: vec![false; layout.column_list.len()],
            lazy_fill_auto_id: false,
            mem_tracker: dml.map_or_else(
                || ctx.statement_memory().write_accountant(mem_quota::label::INSERT),
                |dml| dml.mem_tracker.clone(),
            ),
            row_len: planned
                .and_then(|planned| planned.actual_col_len)
                .unwrap_or(layout.target_offsets.len()),
            extra_cols: Vec::new(),
            stats: dml.and_then(DmlExec::insert_stats),
            dml,
            fk,
            mlogs,
            in_load_data: load_restrictive.is_some(),
            ignore_err: insert.ignore,
            lenient: load_restrictive.map_or(insert.ignore, |restrictive| !restrictive),
            has_on_duplicate,
            // Go `ResetContextOfStmt`'s `ast.InsertStmt` arm: an error when
            // `!IgnoreErr && (strict || len(stmt.Lists) == 1)` and
            // `tidb_enable_strict_not_null_check`; an INSERT ... SELECT has no
            // lists. LOAD DATA keeps the error level unless it is not
            // restrictive (`setNonRestrictiveFlags`).
            bad_null_level: crate::bad_null::NullLevel::from_is_error(load_restrictive.unwrap_or_else(|| {
                !ctx.ignore_err()
                    && (ctx.strict() || insert.rows.len() == 1)
                    && ctx.strict_not_null_check()
            })),
            selected_partitions,
            exchange_check,
            auto_increment,
            auto_id_call: std::cell::OnceCell::new(),
            auto_random: table.auto_random().and_then(|spec| visible_position(spec.offset)),
            is_ttl_table: table.read_meta().ttl_info.is_some(),
            record_rows: 0,
            copied_rows: 0,
            deleted_rows: 0,
            catalog,
        })
    }

    /// A new row, none of whose columns has a value.
    fn new_row(&mut self) -> Vec<Datum> {
        self.has_value.fill(false);
        vec![Datum::Null; self.has_value.len()]
    }

    /// The collection of the statement's allocator stats while `Next` runs.
    pub(crate) fn collect_allocator_stats(&self) -> Option<CollectAllocatorStats<'a>> {
        self.stats.map(|stats| CollectAllocatorStats::install(self.ctx, &stats.borrow().allocator))
    }

    /// The collection of the snapshot's stats while `exec` writes a batch.
    pub(crate) fn collect_snapshot_stats(&self) -> Option<CollectSnapshotStats<'a>> {
        self.stats.map(|stats| CollectSnapshotStats::install(self.ctx, &stats.borrow().snapshot))
    }

    /// Go `InsertValues.handleWarning`.
    pub(crate) fn handle_warning(&self, error: &MysqlError) {
        self.ctx.append_mysql_error(WarningLevel::Warning, error);
    }

    /// Go `InsertValues.handleErr` of an error that no cast raised: named by
    /// its column and row, then a warning when the statement is lenient.
    fn handle_err(
        &self,
        offset: usize,
        value: &Datum,
        row_idx: usize,
        error: &DriverError,
    ) -> Result<(), DriverError> {
        let meta = &self.layout.column_meta[offset];
        let shape = if self.in_load_data { CastShape::LoadDataRow } else { CastShape::InsertRow };
        let reported = error.clone().to_mysql_error();
        let completed =
            complete_insert_err(&reported, value, &meta.field_type, meta.name.original(), row_idx, shape);
        if self.lenient {
            self.handle_warning(completed.as_ref().unwrap_or(&reported));
            return Ok(());
        }
        Err(completed.map_or_else(|| error.clone(), DriverError::from))
    }

    /// Go `table.CastValue` and `handleErr`.
    fn cast_value(
        &self,
        value: Datum,
        offset: usize,
        row_idx: usize,
        shape: CastShape,
    ) -> Result<Datum, DriverError> {
        let meta = &self.layout.column_meta[offset];
        let cast = cast_value_shaped(
            value,
            &meta.field_type,
            meta.name.original(),
            row_idx,
            self.ctx,
            shape,
            self.lenient,
        );
        handle_cast_err(cast, self.lenient, self.ctx).map_err(DriverError::from)
    }

    /// The cast of one value of a VALUES list, whose evaluation raised the
    /// warnings after `warn_cnt`: they are completed with those of the cast.
    fn cast_listed_value(
        &self,
        value: Datum,
        offset: usize,
        row_idx: usize,
        warn_cnt: &mut usize,
    ) -> Result<Datum, DriverError> {
        let source = (self.ctx.warning_count() > *warn_cnt).then(|| value.clone());
        let value = self.cast_value(value, offset, row_idx, CastShape::InsertRow)?;
        if let Some(source) = source {
            let meta = &self.layout.column_meta[offset];
            complete_new_warnings(
                self.ctx,
                *warn_cnt,
                &source,
                &meta.field_type,
                meta.name.original(),
                row_idx,
            );
        }
        *warn_cnt = self.ctx.warning_count();
        Ok(value)
    }

    /// Go `InsertValues.evalRow`: a row whose values may read the columns
    /// before them, which start from their defaults
    /// ([`Self::set_value_for_ref_column`]).
    #[inline(never)] // its frame is not under the batch's writes
    fn eval_row(&mut self, list: &[Option<Expression>], row_idx: usize) -> Result<Vec<Datum>, DriverError> {
        let layout = self.layout;
        let mut row = self.new_row();
        if self.eval_buffer.is_some() {
            self.set_value_for_ref_column(&mut row)?;
        }
        if let Some(buffer) = &mut self.eval_buffer {
            buffer.set_datums(&row);
        }
        let mut warn_cnt = self.ctx.warning_count();
        for (&offset, expr) in layout.target_offsets.iter().zip(list) {
            // A generated column's own DEFAULT.
            let Some(expr) = expr else { continue };
            let input = match &self.eval_buffer {
                Some(buffer) => buffer.to_row(),
                None => tidb_chunk::row::Row::empty(),
            };
            let value = expr
                .eval_datum(self.ctx, input)
                .map_err(|error| DriverError::Exec(ExecError::Eval(error)))?;
            let value = self.cast_listed_value(value, offset, row_idx, &mut warn_cnt)?;
            if let Some(buffer) = &mut self.eval_buffer {
                buffer.set_datum(offset, &value);
            }
            row[offset] = value;
            self.has_value[offset] = true;
        }
        self.fill_row(row, row_idx)
    }

    /// Go `InsertValues.fastEvalRow`: a row of a statement whose lists hold
    /// constants only.
    #[inline(never)] // its frame is not under the batch's writes
    fn fast_eval_row(&mut self, list: &[Option<Expression>], row_idx: usize) -> Result<Vec<Datum>, DriverError> {
        let layout = self.layout;
        let mut row = self.new_row();
        let mut warn_cnt = self.ctx.warning_count();
        for (&offset, expr) in layout.target_offsets.iter().zip(list) {
            let Some(expr) = expr else { continue };
            let Expression::Constant(constant) = expr else {
                unreachable!("the plan's lists hold constants only")
            };
            let value = match constant.eval_in_with_error_value(self.ctx) {
                Ok(value) => value,
                Err((value, error)) => {
                    self.handle_err(offset, &value, row_idx, &DriverError::Exec(ExecError::Eval(error)))?;
                    value
                }
            };
            row[offset] = self.cast_listed_value(value, offset, row_idx, &mut warn_cnt)?;
            self.has_value[offset] = true;
        }
        self.fill_row(row, row_idx)
    }

    /// Go `InsertValues.setValueForRefColumn`: a column holds its default,
    /// which counts as written. One without a default holds its type's zero
    /// value and stays unwritten, so [`Self::fill_row`] still refuses it (or
    /// warns) when the statement leaves it out; so does the auto-increment
    /// column, which still takes an id.
    fn set_value_for_ref_column(&mut self, row: &mut [Datum]) -> Result<(), DriverError> {
        let layout = self.layout;
        for (offset, column) in layout.column_meta.iter().enumerate() {
            // `_tidb_rowid` is not one of Go's `Table.Cols()`.
            if Some(offset) == layout.extra_handle_offset {
                continue;
            }
            match self.get_col_default_value(offset) {
                Ok(value) => {
                    row[offset] = value;
                    self.has_value[offset] = !column
                        .field_type
                        .has_flag(tidb_datatype::FieldTypeFlags::AUTO_INCREMENT);
                }
                Err(error) if error.equal(&tidb_table::table_errors::ERR_NO_DEFAULT_VALUE) => {
                    row[offset] = crate::bad_null::get_zero_value(&column.field_type);
                }
                Err(error) => {
                    if self.handle_err(offset, &Datum::Null, 0, &error).is_err() {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }

    /// Go `InsertValues.getColDefaultValue`.
    pub(crate) fn get_col_default_value(&mut self, offset: usize) -> Result<Datum, DriverError> {
        if let Some(Some(value)) = self.col_default_vals.get(offset) {
            return Ok(value.clone());
        }
        let meta = &self.layout.column_meta[offset];
        let value =
            materialize_column_default(meta, DefaultUse::Insert, self.ctx, tidb_chunk::row::Row::empty())?;
        let is_expr = matches!(
            &meta.default_value,
            Some(tidb_table::column_default::ColumnDefault::Computed(computed)) if computed.is_expr()
        );
        // Go `lazilyInitColDefaultValBuf`.
        if self.lists.len() > 1 && !is_expr {
            if self.col_default_vals.is_empty() {
                self.col_default_vals = vec![None; self.layout.column_meta.len()];
            }
            self.col_default_vals[offset] = Some(value.clone());
        }
        Ok(value)
    }

    /// Go `InsertValues.getRow`: the row of a selected or loaded one.
    pub(crate) fn get_row(&mut self, vals: Vec<Datum>) -> Result<Vec<Datum>, DriverError> {
        let layout = self.layout;
        let mut row = self.new_row();
        let shape = if self.in_load_data { CastShape::LoadDataRow } else { CastShape::InsertSelectRow };
        for (&offset, value) in layout.target_offsets.iter().zip(vals) {
            row[offset] = self.cast_value(value, offset, self.row_count, shape)?;
            self.has_value[offset] = true;
        }
        self.fill_row(row, 0)
    }

    /// Go `InsertValues.fillColValue`: the value of a column the statement
    /// does not write, and the ids of the auto columns.
    fn fill_col_value(&mut self, value: &mut Datum, offset: usize) -> Result<(), DriverError> {
        let has_value = self.has_value[offset];
        if self.auto_increment.is_some_and(|column| column.visible == offset) {
            let meta = &self.layout.column_meta[offset];
            // An omitted column whose default was dropped, which IGNORE does
            // not forgive.
            if !has_value && meta.no_default_value {
                let error = tidb_table::table_errors::ERR_NO_DEFAULT_VALUE
                    .gen_with_stack_by_args(&[meta.name.original().into()]);
                if self.ctx.session_sql_mode().has_strict_mode() {
                    return Err(DriverError::from(error));
                }
                self.ctx.append_sql_warn(SqlWarn::raised(WarningLevel::Warning, error));
            }
            if !has_value {
                *value = Datum::Null;
            }
            if self.lazy_fill_auto_id {
                return Ok(());
            }
            return self.adjust_auto_increment_datum(value, offset);
        }
        if self.auto_random == Some(offset) {
            if !has_value {
                *value = Datum::Null;
            }
            return self.adjust_auto_random_datum(value, offset);
        }
        if has_value && self.layout.extra_handle_offset == Some(offset) {
            return self.adjust_implicit_row_id(value);
        }
        if !has_value {
            *value = match self.get_col_default_value(offset) {
                Ok(value) => value,
                Err(error) => {
                    if self.handle_err(offset, value, 0, &error).is_err() {
                        return Err(error);
                    }
                    Datum::Null
                }
            };
        }
        Ok(())
    }

    /// Go `Column.HandleBadNull` of the row being built.
    fn handle_bad_null(&self, value: &mut Datum, offset: usize) -> Result<(), DriverError> {
        let meta = &self.layout.column_meta[offset];
        let name = meta.name.original();
        if self.in_load_data {
            crate::bad_null::handle_bad_null_in_load_data(
                value,
                &meta.field_type,
                name,
                self.bad_null_level,
                self.row_count,
                self.ctx,
            )?;
        } else {
            crate::bad_null::handle_bad_null(value, &meta.field_type, name, self.bad_null_level, self.ctx)?;
        }
        Ok(())
    }

    /// Go `InsertValues.fillRow`: walks the columns in table order, so an
    /// omitted column's error or warning precedes a later column's NULL, then
    /// computes the generated columns.
    fn fill_row(&mut self, mut row: Vec<Datum>, row_idx: usize) -> Result<Vec<Datum>, DriverError> {
        let layout = self.layout;
        for (offset, value) in row.iter_mut().enumerate() {
            if layout.column_meta[offset].generated {
                continue;
            }
            self.fill_col_value(value, offset)?;
            if !self.lazy_fill_auto_id || self.auto_increment.is_none_or(|column| column.visible != offset) {
                self.handle_bad_null(value, offset)?;
            }
        }
        // The extra handle stays the row's last value, after the hidden
        // columns the generation appends.
        let extra_handle = layout.extra_handle_offset.and_then(|_| row.pop());
        materialize_generated_for_write(
            &layout.table,
            &mut row,
            self.ctx,
            GeneratedWrite::Insert {
                row_index: row_idx,
                null_level: self.bad_null_level,
                lenient: self.lenient,
                load_row: self.in_load_data.then_some(self.row_count),
            },
            self.gen_exprs,
        )?;
        row.extend(extra_handle);
        if !self.lazy_fill_auto_id {
            self.check_rows_for_exchange_partition(std::slice::from_ref(&row))?;
        }
        Ok(row)
    }

    /// Go `InsertValues.checkRowsForExchangePartition`.
    fn check_rows_for_exchange_partition(&self, rows: &[Vec<Datum>]) -> Result<(), DriverError> {
        if let Some(check) = &self.exchange_check {
            for row in rows {
                check.check_row_for_exchange_partition(row, self.ctx)?;
            }
        }
        Ok(())
    }

    /// Go `InsertValues.isAutoNull`: whether the value asks for an id.
    fn is_auto_null(&self, value: &Datum) -> bool {
        value.is_null()
            || (get_auto_record_id(value, true) == 0 && !self.ctx.auto_increment_zero_is_explicit())
    }

    /// A failed id allocation as the statement reports it; a killed statement
    /// reports the kill.
    fn auto_id_error(&self, error: AutoIdError) -> DriverError {
        if let Err(killed) = self.ctx.statement_memory().check() {
            return DriverError::Exec(ExecError::from(killed));
        }
        match error {
            AutoIdError::Exhausted => DriverError::Mysql(self.layout.table.auto_id_exhausted_error()),
            AutoIdError::Store(error) => DriverError::from(MysqlError::from(error)),
        }
    }

    /// Go `handleErr` of a failed id allocation: a warning under IGNORE,
    /// except a kill and the AutoID service's retry limit ("the allocator did
    /// not produce an ID, so INSERT IGNORE cannot safely continue").
    fn handle_auto_id_err(&self, error: AutoIdError) -> Result<(), DriverError> {
        let lenient = self.lenient
            && !matches!(&error, AutoIdError::Store(error) if error.is_rpc_retry_limit_error())
            && self.ctx.statement_memory().check().is_ok();
        let error = self.auto_id_error(error);
        if lenient {
            self.handle_warning(&error.to_mysql_error());
            return Ok(());
        }
        Err(error)
    }

    /// Go `setDatumAutoIDAndCast`: the allocator counts in 64 bits, so an id
    /// may not fit the column.
    fn set_datum_auto_id_and_cast(&self, value: &mut Datum, id: u64, offset: usize) -> Result<(), DriverError> {
        let meta = &self.layout.column_meta[offset];
        let auto_id = if meta.field_type.is_unsigned() { Datum::UInt(id) } else { Datum::Int(id as i64) };
        *value =
            tidb_table::column::cast_value(auto_id, &meta.field_type, meta.name.original(), self.ctx, false)
                .map_err(DriverError::from)?;
        if value.get_int64() < id as i64 {
            // An ON DUPLICATE KEY UPDATE goes on with the truncated id (Go
            // issue 38950). Elsewhere it may name another row, which a
            // REPLACE would remove.
            let flags = tidb_exprctx::Columns::type_flags(self.ctx);
            if !(self.has_on_duplicate && flags.truncate_as_warning()) {
                return Err(DriverError::from(
                    tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED.gen_with_stack_by_args(&[]),
                ));
            }
        }
        Ok(())
    }

    /// A written id moves the counter past it; the OK packet reports the
    /// statement's last one when it allocated none.
    fn rebase_auto_increment_id(&self, record_id: u64) -> Result<(), DriverError> {
        self.layout
            .table
            .rebase_auto_increment_value(record_id, self.auto_id_call(), Some(self.ctx))
            .map_err(|error| self.auto_id_error(AutoIdError::Store(error)))?;
        self.ctx.record_given_insert_id(record_id);
        self.ctx.add_auto_increment_id(record_id);
        Ok(())
    }

    fn auto_id_call(&self) -> &tidb_autoid::AutoIdCall {
        self.auto_id_call.get_or_init(|| tidb_tblctx::MutateContext::auto_id_call(self.ctx))
    }

    /// Go `InsertValues.lazyAdjustAutoIncrementDatum`: the ids of a VALUES
    /// insert's batch. Each run of rows that ask for one is allocated at once.
    fn lazy_adjust_auto_increment_datum(&mut self, rows: &mut [Vec<Datum>]) -> Result<(), DriverError> {
        let Some(column) = self.auto_increment.filter(|_| self.lazy_fill_auto_id) else {
            return Ok(());
        };
        let (offset, idx) = (column.visible, column.stored);
        let ctx = self.ctx;
        let mut processed = 0;
        while processed < rows.len() {
            let record_id = get_auto_record_id(&rows[processed][idx], true);
            if record_id != 0 {
                self.rebase_auto_increment_id(record_id)?;
                processed += 1;
                continue;
            }
            if !self.is_auto_null(&rows[processed][idx]) {
                self.set_datum_auto_id_and_cast(&mut rows[processed][idx], record_id, offset)?;
                ctx.add_auto_increment_id(record_id);
                processed += 1;
                continue;
            }
            // A replay takes the failed attempt's ids first, for the rows that
            // follow too.
            while let Some(next_id) = ctx.get_curr_auto_increment_id() {
                self.set_datum_auto_id_and_cast(&mut rows[processed][idx], next_id, offset)?;
                processed += 1;
                if processed == rows.len() {
                    return Ok(());
                }
            }
            let start = processed;
            processed += 1;
            while processed < rows.len() && self.is_auto_null(&rows[processed][idx]) {
                processed += 1;
            }
            let (min, increment) = match self.layout.table.alloc_batch_auto_increment_value(
                (processed - start) as u64,
                ctx.auto_increment_step(),
                self.auto_id_call(),
                Some(ctx),
            ) {
                Ok(allocated) => allocated,
                Err(error) => {
                    self.handle_auto_id_err(error)?;
                    (0, 0)
                }
            };
            // The statement's first allocated id is its `LAST_INSERT_ID()`.
            if self.last_insert_id == 0 {
                self.last_insert_id = min;
            }
            for (nth, row) in rows[start..processed].iter_mut().enumerate() {
                let id = min.wrapping_add((nth as u64).wrapping_mul(increment));
                self.set_datum_auto_id_and_cast(&mut row[idx], id, offset)?;
                ctx.add_auto_increment_id(id);
            }
        }
        Ok(())
    }

    /// Go `InsertValues.adjustAutoIncrementDatum`: the id of a selected or
    /// loaded row, allocated as the row is built.
    fn adjust_auto_increment_datum(&mut self, value: &mut Datum, offset: usize) -> Result<(), DriverError> {
        let ctx = self.ctx;
        if let Some(id) = ctx.get_curr_auto_increment_id() {
            return self.set_datum_auto_id_and_cast(value, id, offset);
        }
        let mut record_id = get_auto_record_id(value, true);
        if record_id != 0 {
            return self.rebase_auto_increment_id(record_id);
        }
        if self.is_auto_null(value) {
            match self.layout.table.alloc_auto_increment_value(
                ctx.auto_increment_step(),
                self.auto_id_call(),
                Some(ctx),
            ) {
                Ok(id) => record_id = id,
                Err(error) => self.handle_auto_id_err(error)?,
            }
            if self.last_insert_id == 0 {
                self.last_insert_id = record_id;
            }
        }
        self.set_datum_auto_id_and_cast(value, record_id, offset)?;
        ctx.add_auto_increment_id(record_id);
        Ok(())
    }

    /// Go `InsertValues.adjustAutoRandomDatum`.
    fn adjust_auto_random_datum(&mut self, value: &mut Datum, offset: usize) -> Result<(), DriverError> {
        let ctx = self.ctx;
        let table = &self.layout.table;
        // The complete id of the failed attempt, its shard included.
        if let Some(id) = ctx.get_curr_auto_random_id() {
            return self.set_datum_auto_id_and_cast(value, id, offset);
        }
        let mut record_id = get_auto_record_id(value, true);
        if record_id != 0 {
            if !ctx.allow_auto_random_explicit_insert() {
                return Err(DriverError::from(tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[
                    "Explicit insertion on auto_random column is disabled. Try to set @@allow_auto_random_explicit_insert = true.".into(),
                ])));
            }
            table
                .rebase_auto_random_id(record_id)
                .map_err(|error| DriverError::from(MysqlError::from(error)))?;
            ctx.record_given_insert_id(record_id);
        } else if self.is_auto_null(value) {
            record_id = table
                .alloc_auto_random_id(ctx.auto_increment_step(), || ctx.next_row_id_shard(1))
                .map_err(|error| match error {
                    AutoIdError::Exhausted => DriverError::from(
                        tidb_autoid::autoid_errors::ERR_AUTO_RAND_READ_FAILED.gen_with_stack_by_args(&[]),
                    ),
                    AutoIdError::Store(error) => DriverError::from(MysqlError::from(error)),
                })?;
            if self.last_insert_id == 0 {
                self.last_insert_id = record_id;
            }
        }
        self.set_datum_auto_id_and_cast(value, record_id, offset)?;
        ctx.add_auto_random_id(record_id);
        Ok(())
    }

    /// Go `InsertValues.adjustImplicitRowID` of a written `_tidb_rowid`: the
    /// table's counter moves past it, and NULL -- or zero, unless
    /// `NO_AUTO_VALUE_ON_ZERO` -- takes the next one.
    fn adjust_implicit_row_id(&self, value: &mut Datum) -> Result<(), DriverError> {
        let table = &self.layout.table;
        let row_id = if self.is_auto_null(value) {
            table.alloc_handle(Some(self.ctx)).map_err(kv_write_error)?
        } else {
            let row_id = value.get_int64();
            if row_id != 0 {
                table.rebase_implicit_row_id(row_id, Some(self.ctx)).map_err(kv_write_error)?;
            }
            row_id
        };
        *value = Datum::Int(row_id);
        Ok(())
    }

    /// Go `recordWriteCPUWork(e.writeStats, e.Table, rows)`.
    pub(crate) fn record_write_cpu_work(&self, rows: usize) {
        if let Some(dml) = self.dml {
            dml.record_write_cpu_work(&self.layout.table.read_meta(), rows);
        }
    }

    /// Go `optimizeDupKeyCheckForNormalInsert`.
    pub(crate) fn optimize_dup_key_check_for_normal_insert(&self) -> DupKeyCheckMode {
        if !self.ctx.constraint_check_in_place() || self.ctx.pessimistic_lazy_dup_check() {
            DupKeyCheckMode::Lazy
        } else {
            DupKeyCheckMode::InPlace
        }
    }

    /// The normal arm of Go `InsertExec.exec` and
    /// `commitWorker.checkAndInsertOneBatch`: adds the rows, whose duplicate
    /// fails the statement. Every `tidb_shard_allocate_step` rows reserve the
    /// next rows' ids as one batch.
    pub(crate) fn add_records(&mut self, rows: &[Vec<Datum>]) -> Result<(), DriverError> {
        let ctx = self.ctx;
        let dup_key_check = self.optimize_dup_key_check_for_normal_insert();
        // One read of a clustered table's record keys instead of one per row.
        let mut keys_checked = false;
        if dup_key_check == DupKeyCheckMode::InPlace && self.layout.extra_handle_offset.is_none() {
            let absent = self
                .layout
                .table
                .all_clustered_insert_keys_absent(crate::statement_store_ref(ctx), rows, ctx)
                .map_err(kv_write_error)?;
            keys_checked = absent == Some(true);
        }
        let size_hint_step = usize::try_from(ctx.shard_allocate_step()).unwrap_or(usize::MAX).max(1);
        for (i, row) in rows.iter().enumerate() {
            let size_hint = if i % size_hint_step == 0 { size_hint_step.min(rows.len() - i) } else { 0 };
            self.add_record_with_auto_id_hint(row, size_hint as u64, dup_key_check, keys_checked)?;
            self.copied_rows += 1;
        }
        Ok(())
    }

    /// Go `InsertValues.addRecord`.
    pub(crate) fn add_record(&mut self, row: &[Datum], dup_key_check: DupKeyCheckMode) -> Result<(), DriverError> {
        self.add_record_with_auto_id_hint(row, 0, dup_key_check, false)
    }

    /// Go `InsertValues.addRecordWithAutoIDHint`, and the wrappers of its
    /// table: the partitions the statement names, a partition being exchanged
    /// and the materialized view log. `keys_checked`: one read has shown that
    /// no key of the batch exists, so the table does not look again.
    fn add_record_with_auto_id_hint(
        &mut self,
        row: &[Datum],
        reserve_auto_id: u64,
        dup_key_check: DupKeyCheckMode,
        keys_checked: bool,
    ) -> Result<(), DriverError> {
        let ctx = self.ctx;
        let layout = self.layout;
        let table = &*layout.table;
        let store = crate::statement_store_ref(ctx);
        let (row, extra_handle) = self.layout.split_extra_handle(row);
        let row_id = extra_handle.map(Datum::get_int64);
        // Go `mlogTable.AddRecord`: the REPLACE marker is consumed before the
        // base add, so a failed add cannot leak it to a later row.
        let mlog = self.mlogs.get(&layout.database, &layout.table_name);
        let had_removed_conflict = mlog.is_some_and(|mlog| mlog.borrow_mut().take_removed_conflict());
        // Go `partitionedTableAddRecord`.
        if let Some(partitions) = &self.selected_partitions {
            table.validate_insert_partitions(row, partitions, ctx).map_err(kv_write_error)?;
        }
        if let Some(check) = &self.exchange_check {
            check.check_constraint_for_exchange_partition(table, row, ctx)?;
        }
        let opt = AddRecordOpt::new()
            .with_reserve_auto_id_hint(reserve_auto_id)
            .with_dup_key_check(if keys_checked { DupKeyCheckMode::Skip } else { dup_key_check })
            .with_pessimistic_lazy_dup_key_check(get_pessimistic_lazy_check_mode(ctx));
        table.add_record(store, row, row_id, opt, ctx).map_err(kv_write_error)?;
        if let Some(mlog) = mlog {
            mlog.borrow_mut()
                .add_record(store, row, false, had_removed_conflict, ctx)
                .map_err(kv_write_error)?;
        }
        ctx.add_affected_rows(1);
        if self.last_insert_id != 0 {
            ctx.publish_last_insert_id(self.last_insert_id);
        }
        if dup_key_check != DupKeyCheckMode::Skip {
            self.fk.borrow_mut().insert_row_need_to_check(
                self.catalog,
                &layout.database,
                &layout.table_name,
                row,
                ctx,
            )?;
        }
        if self.is_ttl_table {
            ctx.add_insert_ttl_row();
        }
        Ok(())
    }

    /// Go `getKeysNeedCheck(e.Ctx(), e.Table, rows)`. `ignore_err` is whether a
    /// row without a partition is a warning.
    pub(crate) fn get_keys_need_check<'r>(
        &self,
        rows: &'r [Vec<Datum>],
        ignore_err: bool,
    ) -> Result<Vec<ToBeCheckedRow<'r>>, DriverError>
    where
        'a: 'r,
    {
        let layout = self.layout;
        batch_checker::get_keys_need_check(
            self.ctx,
            &layout.table,
            self.selected_partitions.as_deref(),
            ignore_err,
            rows.iter().map(|row| layout.split_extra_handle(row).0),
        )
    }

    /// Go `InsertValues.prefetchDataCache`: one read of the rows' keys and one
    /// of the rows they name.
    pub(crate) fn prefetch_data_cache(&self, rows: &[ToBeCheckedRow<'_>]) -> Result<(), DriverError> {
        // A temporary table's data is in memory.
        if self.layout.table.is_temporary() {
            return Ok(());
        }
        let _region = tidb_tracing::start_thread_region("prefetchDataCache");
        let store = crate::statement_store_ref(self.ctx);
        let values = prefetch_unique_indices(store, rows)?;
        prefetch_conflicted_old_rows(store, rows, &values)
    }

    /// Go `InsertValues.batchCheckAndInsert`: a row with a duplicate is a
    /// warning, or with `replace` removes the rows it duplicates.
    pub(crate) fn batch_check_and_insert(&mut self, rows: &[Vec<Datum>], replace: bool) -> Result<(), DriverError> {
        let _region = tidb_tracing::start_thread_region("InsertValues.batchCheckAndInsert");
        let ctx = self.ctx;
        let layout = self.layout;
        let table = &*layout.table;
        let store = crate::statement_store_ref(ctx);
        let start = std::time::Instant::now();
        let mut to_be_checked_rows = self.get_keys_need_check(rows, true)?;
        self.fk.borrow_mut().check_rows(
            self.catalog,
            &layout.database,
            &layout.table_name,
            &mut to_be_checked_rows,
            ctx,
        )?;
        let prefetch_start = std::time::Instant::now();
        // A temporary table's data is in memory.
        if !table.is_temporary() {
            prefetch_unique_indices(store, &to_be_checked_rows)?;
        }
        if let Some(stats) = self.stats {
            let mut stats = stats.borrow_mut();
            stats.fk_check_time += prefetch_start.duration_since(start);
            stats.prefetch += prefetch_start.elapsed();
        }
        for (row, checked) in rows.iter().zip(&mut to_be_checked_rows) {
            if checked.ignored || self.check_duplicates(checked, replace)? {
                continue;
            }
            self.copied_rows += 1;
            // All its keys are checked.
            if let Err(error) = self.add_record(row, DupKeyCheckMode::Skip) {
                if !error.equal(&tidb_table::table_errors::ERR_CHECK_CONSTRAINT_VIOLATED) {
                    return Err(error);
                }
                if !self.in_load_data {
                    self.handle_warning(&error.to_mysql_error());
                }
            }
        }
        if let Some(stats) = self.stats {
            stats.borrow_mut().check_insert_time += start.elapsed();
        }
        Ok(())
    }

    /// The key checks of Go's `batchCheckAndInsert` loop: `true` when the row
    /// is not to be added.
    #[inline(never)] // its frame is not under the row's writes
    fn check_duplicates(&mut self, r: &mut ToBeCheckedRow<'_>, replace: bool) -> Result<bool, DriverError> {
        let table = &*self.layout.table;
        let store = crate::statement_store_ref(self.ctx);
        let exists = |key: &Key| {
            table.get_key_in_txn(store, key).map(|value| value.is_some()).map_err(kv_write_error)
        };
        if let Some((handle, key)) = &r.handle_key {
            if exists(&key.new_key)? {
                if !replace {
                    self.report_duplicate(key, r.row);
                    return Ok(true);
                }
                if self.remove_row(r.physical_id, handle, r.row, false)? {
                    // The identical row is not added again, but it counts as
                    // if it were.
                    self.copied_rows += 1;
                    return Ok(true);
                }
            }
        }
        let probe_row = r.probe_row.as_deref().unwrap_or(r.row);
        for uk in &mut r.unique_keys {
            if exists(&uk.new_key)? {
                if self.handle_duplicate_key(uk, replace, r.row, probe_row, r.physical_id)? {
                    return Ok(true);
                }
            } else if uk.is_temp_index_key() {
                uk.new_key = uk.origin_key()?;
                if exists(&uk.new_key)? && self.handle_duplicate_key(uk, replace, r.row, probe_row, r.physical_id)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Go `InsertValues.handleDuplicateKey`: `true` when the row is not to be
    /// added.
    fn handle_duplicate_key(
        &mut self,
        uk: &KeyValueWithDupInfo<'_>,
        replace: bool,
        row: &[Datum],
        probe_row: &[Datum],
        physical_id: i64,
    ) -> Result<bool, DriverError> {
        // A temporary key can retain history after its duplicate owner has
        // changed or disappeared.
        if replace || uk.is_temp_index_key() {
            let store = crate::statement_store_ref(self.ctx);
            let Some((physical_id, handle)) = uk.fetch_duplicated_handle(&self.layout.table, store, physical_id)?
            else {
                return Ok(false);
            };
            if replace {
                return self.remove_row(physical_id, &handle, row, true);
            }
        }
        self.report_duplicate(uk, probe_row);
        Ok(true)
    }

    /// The duplicate of a row that is not replaced is a warning, and its key
    /// joins the pessimistic locks.
    fn report_duplicate(&self, key: &KeyValueWithDupInfo<'_>, row: &[Datum]) {
        self.handle_warning(&key.dup_err(&self.layout.table, row));
        if self.ctx.pessimistic_transaction() && self.ctx.lock_unchanged_keys() {
            if let Some(keys) = self.ctx.selected_lock_keys() {
                keys.insert(key.new_key.as_ref().to_vec());
            }
        }
    }

    /// Go `InsertValues.removeRow`: removes the row a key of `row` names,
    /// unless both rows are the same (`true`); that one stays, its keys locked
    /// as an unchanged row's.
    pub(crate) fn remove_row(
        &mut self,
        physical_id: i64,
        handle: &TableHandle,
        row: &[Datum],
        in_replace: bool,
    ) -> Result<bool, DriverError> {
        let ctx = self.ctx;
        let layout = self.layout;
        let old_row = self
            .get_old_row(physical_id, handle)
            .and_then(|old_row| {
                old_row.ok_or_else(|| {
                    DriverError::from(MysqlError::unknown(format!(
                        "can not be duplicated row, due to old row not found. handle {handle} not found"
                    )))
                })
            })
            .inspect_err(|_| {
                tidb_logutil::bg_logger().error(
                    "get old row failed when replace",
                    &[
                        tidb_log::Field::string("handle", handle.to_string()),
                        tidb_log::Field::string("toBeInsertedRow", tidb_datatype::datums_to_str_no_err(row)),
                    ],
                );
            })?;
        let identical = update_record::equal_datums_as_binary(&old_row, row)?;
        if identical {
            let mut key_set = update_record::LOCK_ROW_KEY;
            if ctx.lock_unchanged_keys() {
                key_set |= update_record::LOCK_UNIQUE_KEYS;
            }
            update_record::add_unchanged_keys_for_lock_by_row(&layout.table, handle, row, key_set, ctx)?;
        } else {
            DeleteRecords::new(self.fk).with_mlogs(self.mlogs).write(
                self.catalog,
                &layout.database,
                &layout.table_name,
                handle,
                &old_row,
                self.ignore_err,
                ctx,
            )?;
        }
        if in_replace {
            ctx.add_affected_rows(1);
        } else if !identical {
            self.deleted_rows += 1;
        }
        Ok(identical)
    }

    /// Go `getOldRow`. An error of a virtual generated column names the
    /// columns `schema.table.column`, as Go's `ColumnInfos2ColumnsAndNames`
    /// does; a table without one reads no name.
    pub(crate) fn get_old_row(&self, physical_id: i64, handle: &TableHandle) -> Result<Option<Vec<Datum>>, DriverError> {
        let table = &self.layout.table;
        let mut decode = tidb_table::tables::RowDecodeContext::for_write(self.ctx);
        if table
            .columns()
            .iter()
            .any(|column| column.generated.as_ref().is_some_and(|generated| !generated.stored))
        {
            decode = decode.with_qualifier(&self.layout.database, &table.name());
        }
        table
            .get_old_row(crate::statement_store_ref(self.ctx), physical_id, handle, &decode)
            .map_err(|error| kv_read_error("row read failed", error))
    }

    fn consume(&self, bytes: i64) -> Result<(), DriverError> {
        self.mem_tracker.consume_checked(bytes).map_err(DriverError::from)
    }
}

/// Go `prefetchUniqueIndices`: one `BatchGet` of every row's record and unique
/// keys, filling the snapshot cache the rows' own duplicate checks then read.
/// Returns the entries found.
pub(crate) fn prefetch_unique_indices(
    store: &dyn TableStorage,
    rows: &[ToBeCheckedRow<'_>],
) -> Result<HashMap<Key, Vec<u8>>, DriverError> {
    let _region = tidb_tracing::start_thread_region_ex("prefetchUniqueIndices");
    let mut keys = Vec::with_capacity(rows.iter().map(|r| 1 + r.unique_keys.len()).sum());
    for r in rows.iter().filter(|r| !r.ignored) {
        keys.extend(r.handle_key.iter().map(|(_, key)| key.new_key.clone()));
        for uk in &r.unique_keys {
            keys.push(uk.new_key.clone());
            // Duplicate resolution may need the current owner in the normal
            // index.
            if uk.is_temp_index_key() {
                keys.push(uk.origin_key()?);
            }
        }
    }
    // Go `tikvTxn.BatchGet`, the driver transaction's read.
    let _batch_get = tidb_tracing::start_thread_region_ex("tikvTxn.BatchGet");
    store.batch_get(&keys).map_err(DriverError::from)
}

/// Go `prefetchConflictedOldRows`: one `BatchGet` of the rows the found unique
/// keys point at, which an ON DUPLICATE KEY UPDATE or a REPLACE reads next.
fn prefetch_conflicted_old_rows(
    store: &dyn TableStorage,
    rows: &[ToBeCheckedRow<'_>],
    values: &HashMap<Key, Vec<u8>>,
) -> Result<(), DriverError> {
    let _region = tidb_tracing::start_thread_region_ex("prefetchConflictedOldRows");
    let mut keys = Vec::new();
    for r in rows {
        for uk in &r.unique_keys {
            let Some(value) = values.get(&uk.new_key) else {
                continue;
            };
            // If it is a temp index, the value cannot be decoded by
            // DecodeHandleInIndexValue. Since this function is an
            // optimization, we can skip prefetching the rows referenced by
            // temp indexes.
            if uk.is_temp_index_key() {
                continue;
            }
            let handle = index_entries::handle_of_index_value(value).map_err(kv_write_error)?;
            keys.push(Key::from_bytes(tidb_tablecodec::table_key::encode_row_key_with_handle(
                handle.partition_id().unwrap_or(r.physical_id),
                &index_entries::convert_handle(&handle).record_handle(),
            )));
        }
    }
    let _batch_get = tidb_tracing::start_thread_region_ex("tikvTxn.BatchGet");
    store.batch_get(&keys).map_err(DriverError::from)?;
    Ok(())
}

/// Go `types.EstimatedMemUsage(rows[0], len(rows))`.
fn mem_usage_of_rows(rows: &[Vec<Datum>]) -> i64 {
    rows.first().map_or(0, |first| tidb_datatype::estimated_mem_usage(first, rows.len()))
}

/// Go `insertRows`: `INSERT | REPLACE ... VALUES ()` and `... SET x = y`.
pub(crate) fn insert_rows<'a>(
    base: &mut dyn InsertCommon<'a>,
    mut batch: Option<&mut BatchDml<'_>>,
) -> Result<(), DriverError> {
    let batch_size = batch.as_deref().and_then(BatchDml::insert_size);
    let e = base.insert_common();
    e.lazy_fill_auto_id = true;
    let lists = e.lists;
    let mut rows = Vec::with_capacity(batch_size.map_or(lists.len(), |size| size.min(lists.len())));
    for (i, list) in lists.iter().enumerate() {
        let e = base.insert_common();
        e.row_count += 1;
        rows.push(if e.all_assignments_are_constant { e.fast_eval_row(list, i) } else { e.eval_row(list, i) }?);
        if let Some(batch) = batch.as_deref_mut() {
            if batch_size.is_some_and(|size| (i + 1) % size == 0) {
                exec_listed_rows(base, &mut rows)?;
                rows.clear();
                do_batch_insert(base.insert_common(), batch)?;
            }
        }
    }
    exec_listed_rows(base, &mut rows)
}

/// One batch of [`insert_rows`]: its ids, then its writes. The rows are
/// accounted before the first one is written.
fn exec_listed_rows(base: &mut dyn InsertCommon<'_>, rows: &mut [Vec<Datum>]) -> Result<(), DriverError> {
    let e = base.insert_common();
    let mem_usage = mem_usage_of_rows(rows);
    e.consume(mem_usage)?;
    e.lazy_adjust_auto_increment_datum(rows)?;
    e.check_rows_for_exchange_partition(rows)?;
    base.exec(rows)?;
    base.insert_common().consume(-mem_usage)
}

/// Go `insertRowsFromSelect`: the source is read chunk by chunk, each chunk's
/// rows written before the next is read.
pub(crate) fn insert_rows_from_select<'a>(
    base: &mut dyn InsertCommon<'a>,
    source: &mut DmlSourceCursor<'_>,
    mut batch: Option<&mut BatchDml<'_>>,
) -> Result<(), DriverError> {
    let batch_size = batch.as_deref().and_then(BatchDml::insert_size);
    while let Some((chunk_rows, chk_mem_usage)) = source.next_chunk()? {
        base.insert_common().consume(chk_mem_usage)?;
        let mut rows = Vec::with_capacity(chunk_rows.len());
        for mut inner_row in chunk_rows {
            let e = base.insert_common();
            e.row_count += 1;
            let extra_cols = inner_row.split_off(e.row_len.min(inner_row.len()));
            rows.push(e.get_row(inner_row)?);
            e.extra_cols.push(extra_cols);
            if let Some(batch) = batch.as_deref_mut() {
                if batch_size.is_some_and(|size| e.row_count % size == 0) {
                    // Go adds a full batch's rows to the tracker and takes them
                    // off again in one step.
                    base.exec(&rows)?;
                    rows.clear();
                    let e = base.insert_common();
                    e.extra_cols.clear();
                    do_batch_insert(e, batch)?;
                }
            }
        }
        let e = base.insert_common();
        let mem_usage = mem_usage_of_rows(&rows) + mem_usage_of_rows(&e.extra_cols);
        e.consume(mem_usage)?;
        base.exec(&rows)?;
        let e = base.insert_common();
        e.extra_cols.clear();
        e.consume(-mem_usage - chk_mem_usage)?;
    }
    Ok(())
}

/// Go `InsertValues.doBatchInsert`.
fn do_batch_insert(e: &InsertValues<'_>, batch: &mut BatchDml<'_>) -> Result<(), DriverError> {
    batch.do_batch_insert(e.ctx, &e.layout.database)
}

/// The ids of the partitions a table reference of the statement `name`s (its
/// `PARTITION (...)`): the names are resolved once. An INSERT routes every
/// completed row normally and checks it against them when it is written; it is
/// no read restriction.
pub(crate) fn selected_partition_ids(
    partitions: &[String],
    table: &TableCommon,
    name: &str,
) -> Result<Option<Vec<i64>>, DriverError> {
    if partitions.is_empty() {
        return Ok(None);
    }
    let meta = table.read_meta();
    let Some(partition) = meta.get_partition_info() else {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    };
    let ids = tidb_planner_core_rule::rule_partition_processor::pruners::ids_for_selected_partitions(
        &partition.read(),
        partitions,
    );
    ids.map(Some).map_err(|partition| {
        DriverError::from(
            tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                .gen_with_stack_by_args(&[partition.into(), name.to_owned().into()]),
        )
    })
}

/// Go `Insert.Table` and `Insert.Columns`, resolved: the table an INSERT
/// writes and where each of its values goes.
pub(crate) struct InsertTargetLayout {
    /// The table the rest was read off.
    pub(crate) table: Arc<TableCommon>,
    pub(crate) database: String,
    pub(crate) table_name: String,
    pub(crate) column_list: Vec<(String, FieldType)>,
    pub(crate) target_offsets: Vec<usize>,
    pub(crate) generated_targets: Vec<bool>,
    pub(crate) column_meta: Vec<ColumnDefaultMeta>,
    /// Every column of the stored row, which ON DUPLICATE offsets address.
    pub(crate) stored_meta: Vec<ColumnDefaultMeta>,
    /// The stored offsets of the visible columns, in order.
    pub(crate) visible_offsets: Vec<usize>,
    /// Where `_tidb_rowid` sits in `column_list`, when the statement named
    /// it. Go appends the same pseudo-column at `len(tCols)` in `fillRow`
    /// and widens the row buffer by one (`initEvalBuffer`), so the value
    /// travels with the row and is taken off it as the record HANDLE rather
    /// than stored as a column.
    pub(crate) extra_handle_offset: Option<usize>,
}

impl InsertTargetLayout {
    /// The stored part of a finished row and the `_tidb_rowid` it was written
    /// with. The handle is no column: it must not reach row equality or the
    /// foreign-key checks.
    pub(crate) fn split_extra_handle<'r>(&self, row: &'r [Datum]) -> (&'r [Datum], Option<&'r Datum>) {
        match (self.extra_handle_offset, row.split_last()) {
            (Some(_), Some((handle, row))) => (row, Some(handle)),
            _ => (row, None),
        }
    }
}


/// Refuses a statement that names `_tidb_rowid` without
/// `tidb_opt_write_row_id`.
fn refuse_row_id_write(extra_handle_offset: Option<usize>, ctx: &StmtContext) -> Result<(), DriverError> {
    if extra_handle_offset.is_some() && !ctx.allow_write_row_id() {
        return Err(DriverError::unsupported(WRITE_ROW_ID_REFUSED));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
static INSERT_TARGET_LAYOUT_BUILDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many times an INSERT resolved its target's [`InsertTargetLayout`] in
/// this process (a cached plan over an unchanged table keeps it).
#[must_use]
#[cfg(any(test, feature = "test-util"))]
pub fn insert_target_layout_builds() -> u64 {
    INSERT_TARGET_LAYOUT_BUILDS.load(std::sync::atomic::Ordering::Relaxed)
}

impl InsertTargetLayout {
    /// [`resolve_insert_target`], kept in the plan's `memo` and used again
    /// while the catalog still holds the same table (Go's cached `Insert`
    /// plan keeps its `Columns`). What the session decides is checked every
    /// time: the `_tidb_rowid` switch here, and a materialized view's write
    /// check by never keeping such a table.
    pub(crate) fn of(
        insert: &tidb_ast::InsertStmt,
        catalog: &SessionExtendedInfoSchema,
        current_db: &str,
        ctx: &StmtContext,
        memo: Option<&tidb_planner_core_operator_physicalop::ExecMemo>,
    ) -> Result<Arc<Self>, DriverError> {
        if let Some(kept) = memo.and_then(|memo| memo.get::<Self>()) {
            let (database, name) = split_table_path(&insert.table, current_db)?;
            if matches!(catalog.get_in(database, name), Some(TableEntry::Kv(kv)) if Arc::ptr_eq(kv, &kept.table)) {
                refuse_row_id_write(kept.extra_handle_offset, ctx)?;
                return Ok(kept);
            }
        }
        let layout = Arc::new(resolve_insert_target(insert, catalog, current_db, ctx)?);
        if let Some(memo) = memo {
            layout.keep_in(memo);
        }
        Ok(layout)
    }

    pub(crate) fn keep_in(self: &Arc<Self>, memo: &tidb_planner_core_operator_physicalop::ExecMemo) {
        let info = self.table.read_meta();
        if info.materialized_view.is_none()
            && info.materialized_view_log.is_none()
            && info.materialized_view_shadow.is_none()
        {
            memo.set(Arc::clone(self));
        }
    }
}

/// Resolves everything owned by the INSERT target before an INSERT SELECT
/// source is executed. Go plans the target and rejects a view, sequence,
/// unknown field or generated target before opening the source executor; a
/// source with user-variable or sequence side effects must not run first.
pub(crate) fn resolve_insert_target(
    insert: &tidb_ast::InsertStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &StmtContext,
) -> Result<InsertTargetLayout, DriverError> {
    // Go `getAffectCols` (`buildInsert`): the columns the statement writes,
    // `_tidb_rowid` among them for a heap table that names it. A view
    // or a sequence is refused there.
    let planned = planner_bridge::insert_target(insert, catalog, current_db, ctx)
        .map_err(planner_error_to_driver)?;
    let (database, table_name) = split_table_path(&insert.table, current_db)?;
    let (database, table_name) = (database.to_owned(), table_name.to_owned());
    let table = catalog.get_in(&database, &table_name).ok_or_else(|| {
        DriverError::from(
            tidb_infoschema::err_table_not_exists(&database, &table_name),
        )
    })?;
    let TableEntry::Kv(kv) = table else {
        return Err(DriverError::Mysql(MysqlError::from_terror(
            &tidb_table::table_errors::ERR_UNSUPPORTED_OP.gen_with_stack_by_args(&[]),
        )));
    };
    #[cfg(any(test, feature = "test-util"))]
    INSERT_TARGET_LAYOUT_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tidb_planner::plan_builder::insert_values::InsertTarget {
        columns: column_list,
        generated: generated_targets,
        offsets: target_offsets,
        extra_handle_offset,
        ..
    } = planned;
    // Go `initInsertColumns`: `_tidb_rowid` is writable only under
    // `tidb_opt_write_row_id`.
    refuse_row_id_write(extra_handle_offset, ctx)?;
    let mut column_meta = column_metadata(table);
    // The pseudo-column carries the same shape as a stored one so every
    // per-target lookup below stays indexed the same way. It is never
    // generated, and its "default" is the NULL that means "allocate a
    // handle" (Go `adjustImplicitRowID`'s `!hasValue` branch).
    if extra_handle_offset.is_some() {
        column_meta.push(ColumnDefaultMeta {
            default_value: None,
            not_null: false,
            no_default_value: false,
            name: tidb_ast::CiString::new(tidb_model::column::EXTRA_HANDLE_NAME),
            field_type: FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            column_info_version: 0,
            generated: false,
        });
    }
    // Go `initInsertColumns`' `table.CheckOnce`, after the planner's checks:
    // a column named twice, in the column list or the SET form.
    for (position, &offset) in target_offsets.iter().enumerate() {
        if target_offsets[..position].contains(&offset) {
            return Err(DriverError::from(
                (&tidb_table::table_errors::ERR_DUPLICATE_COLUMN).gen_with_stack(format!(
                    "Column '{}' specified twice",
                    column_list[offset].0
                )),
            ));
        }
    }
    Ok(InsertTargetLayout {
        table: Arc::clone(kv),
        stored_meta: kv.columns().iter().map(kv_column_metadata).collect(),
        visible_offsets: kv.visible_offsets().to_vec(),
        database,
        table_name,
        column_list,
        target_offsets,
        generated_targets,
        column_meta,
        extra_handle_offset,
    })
}

/// Go `InsertRuntimeStat` (`pkg/executor/insert_common.go`): the write
/// phases an `InsertExec` / `ReplaceExec` times, the RPCs its snapshot sent
/// while it wrote, and what its auto-ID allocations did.
#[derive(Default)]
pub(crate) struct InsertRuntimeStat {
    snapshot: Arc<tikv_client::SnapshotRuntimeStats>,
    allocator: Arc<tidb_autoid::AllocatorRuntimeStats>,
    pub(crate) check_insert_time: std::time::Duration,
    pub(crate) prefetch: std::time::Duration,
    pub(crate) fk_check_time: std::time::Duration,
}

impl InsertRuntimeStat {
    /// Go `InsertRuntimeStat.String`, whose `prepare` is the executor's
    /// `BasicRuntimeStats.GetTime()` (`basic_time`) less the insert's own.
    pub(crate) fn string(&self, basic_time: std::time::Duration) -> String {
        let format = |elapsed: std::time::Duration| {
            tidb_model::go_duration::format_explain_duration(
                i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
            )
        };
        let rpc = self.snapshot.to_string();
        let allocator = self.allocator.to_string();
        if self.check_insert_time.is_zero() {
            // For replace statement.
            let mut text = allocator;
            if !self.prefetch.is_zero() {
                if !text.is_empty() {
                    text.push_str(", ");
                }
                text.push_str(&format!("prefetch: {}, rpc: {{{rpc}}}", format(self.prefetch)));
            }
            return text;
        }
        let prepare = format(basic_time.saturating_sub(self.check_insert_time));
        let mut text = if allocator.is_empty() {
            format!("prepare: {prepare}, ")
        } else {
            format!("prepare: {{total: {prepare}, {allocator}}}, ")
        };
        if !self.prefetch.is_zero() {
            text.push_str(&format!(
                "check_insert: {{total_time: {}, mem_insert_time: {}, prefetch: {}",
                format(self.check_insert_time),
                format(self.check_insert_time.saturating_sub(self.prefetch)),
                format(self.prefetch),
            ));
            if !self.fk_check_time.is_zero() {
                text.push_str(&format!(", fk_check: {}", format(self.fk_check_time)));
            }
            if !rpc.is_empty() {
                text.push_str(&format!(", rpc:{{{rpc}}}"));
            }
            text.push('}');
        } else {
            text.push_str(&format!("insert:{}", format(self.check_insert_time)));
            if !rpc.is_empty() {
                text.push_str(&format!(", rpc:{{{rpc}}}"));
            }
        }
        text
    }
}

/// Go's `snapshot.SetOption(kv.CollectRuntimeStats, …)` of a write executor
/// and its deferred reset: while it lives, the statement's snapshot collects
/// its RPCs into the executor's stats.
pub(crate) struct CollectSnapshotStats<'a> {
    ctx: &'a StmtContext,
}

impl<'a> CollectSnapshotStats<'a> {
    pub(crate) fn install(
        ctx: &'a StmtContext,
        snapshot: &Arc<tikv_client::SnapshotRuntimeStats>,
    ) -> Self {
        crate::statement_store_ref(ctx).set_snapshot_read_options(tidb_kv::SnapshotReadOptions {
            runtime_stats: Some(tidb_kv::SnapshotRuntimeStatsHandle(Arc::clone(snapshot))),
            ..ctx.snapshot_read_options(0.0)
        });
        Self { ctx }
    }
}

impl Drop for CollectSnapshotStats<'_> {
    fn drop(&mut self) {
        crate::statement_store_ref(self.ctx).clear_snapshot_runtime_stats();
    }
}

/// Go's `context.WithValue(ctx, autoid.AllocatorRuntimeStatsCtxKey, …)` around
/// a write executor's `Next`: while it lives, the auto-ID allocations of the
/// statement's rows report to the executor's stats.
pub(crate) struct CollectAllocatorStats<'a> {
    ctx: &'a StmtContext,
}

impl<'a> CollectAllocatorStats<'a> {
    pub(crate) fn install(ctx: &'a StmtContext, allocator: &Arc<tidb_autoid::AllocatorRuntimeStats>) -> Self {
        ctx.set_allocator_runtime_stats(Some(Arc::clone(allocator)));
        Self { ctx }
    }
}

impl Drop for CollectAllocatorStats<'_> {
    fn drop(&mut self) {
        self.ctx.set_allocator_runtime_stats(None);
    }
}

/// Go `InsertRuntimeStat` as `InsertExec.Close` registers it on its plan:
/// its `BasicRuntimeStats` is the executor's, whose time `prepare` reads.
pub(crate) struct RegisteredInsertRuntimeStat {
    pub(crate) stat: Mutex<InsertRuntimeStat>,
    pub(crate) basic_time: std::time::Duration,
}

impl tidb_execdetails::RuntimeStats for RegisteredInsertRuntimeStat {
    fn string(&self) -> String {
        self.stat.lock().unwrap().string(self.basic_time)
    }

    /// Go `InsertRuntimeStat.Merge`.
    fn merge(&mut self, other: &dyn tidb_execdetails::RuntimeStats) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        let theirs = other.stat.lock().unwrap();
        let mut mine = self.stat.lock().unwrap();
        mine.snapshot.merge(&theirs.snapshot);
        mine.allocator.merge(&theirs.allocator);
        mine.prefetch += theirs.prefetch;
        mine.fk_check_time += theirs.fk_check_time;
        mine.check_insert_time += theirs.check_insert_time;
    }

    /// Go `InsertRuntimeStat.Clone`.
    fn clone_box(&self) -> Box<dyn tidb_execdetails::RuntimeStats> {
        let stat = self.stat.lock().unwrap();
        Box::new(Self {
            stat: Mutex::new(InsertRuntimeStat {
                snapshot: Arc::new((*stat.snapshot).clone()),
                allocator: Arc::new(stat.allocator.clone_stats()),
                check_insert_time: stat.check_insert_time,
                prefetch: stat.prefetch,
                fk_check_time: stat.fk_check_time,
            }),
            basic_time: self.basic_time,
        })
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_INSERT_RUNTIME_STAT
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

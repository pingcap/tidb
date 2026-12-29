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

//! Shared UPDATE/ODKU record policy (`executor.updateRecord`). The statement
//! adapter owns rollback; this owner never tries to undo rows by writing SQL
//! preimages back into the table. Each written row hands the statement's
//! foreign-key checks and cascades its change; they run once all records
//! have been written, as in `ExecStmt.handleForeignKeyTrigger`.

use super::*;
use crate::foreign_key::WithForeignKeyTrigger;
use crate::insert_common::get_pessimistic_lazy_check_mode;
use std::cell::RefCell;
use tidb_table::tables::{DupKeyCheckMode, UpdateRecordOpt};

pub(crate) struct UpdateRecords<'a> {
    fk: &'a RefCell<WithForeignKeyTrigger>,
    /// Go's `mlogTable` wrapping the statement's target: its MV log rows.
    mlogs: Option<&'a super::MLogTables>,
}

#[derive(Clone, Copy)]
pub(crate) enum UpdateOutcome {
    Changed,
    Unchanged,
    Skipped,
}

impl UpdateOutcome {
    pub(crate) fn changed(self) -> bool {
        matches!(self, Self::Changed)
    }
    /// Go counts a row as touched (`CLIENT_FOUND_ROWS`) only when
    /// `updateRecord` did not report it ignored: a duplicate skipped under
    /// IGNORE is not a found row.
    pub(crate) fn touched(self) -> bool {
        matches!(self, Self::Changed | Self::Unchanged)
    }
}

impl<'a> UpdateRecords<'a> {
    pub(crate) fn new(fk: &'a RefCell<WithForeignKeyTrigger>) -> Self {
        Self { fk, mlogs: None }
    }

    /// Writes the target's MV log rows beside its own (Go
    /// `wrapTableWithMLogIfExists`).
    pub(crate) fn with_mlogs(mut self, mlogs: &'a super::MLogTables) -> Self {
        self.mlogs = Some(mlogs);
        self
    }

    /// Assignments and on-update timestamps have been evaluated by the caller.
    /// Generated columns, write errors, locks and FK ownership are shared by
    /// all three SQL update entrypoints.
    pub(crate) fn write(
        &mut self,
        catalog: &mut SessionExtendedInfoSchema,
        database: &str,
        name: &str,
        id: &TableHandle,
        old: &[Datum],
        new: &mut [Datum],
        partitions: Option<&[i64]>,
        ignore: bool,
        generation: GeneratedWrite,
        assigned: &[usize],
        ctx: &crate::StmtContext,
    ) -> Result<UpdateOutcome, DriverError> {
        let _region = tidb_tracing::start_thread_region_ex("executor.updateRecord");
        let on_dup = matches!(generation, GeneratedWrite::OnDuplicate { .. });
        let entry = catalog.get_in(database, name).ok_or_else(|| {
            DriverError::from(
                tidb_infoschema::err_table_not_exists(&database, &name),
            )
        })?;
        if equal_datums_as_binary(old, new)? {
            if let TableEntry::Kv(kv) = entry {
                let mut key_set = LOCK_ROW_KEY;
                if ctx.lock_unchanged_keys() {
                    key_set |= LOCK_UNIQUE_KEYS;
                }
                add_unchanged_keys_for_lock_by_row(kv, id, old, key_set, ctx)?;
            }
            // Go `updateRecord`: an unchanged row is affected only under
            // `CLIENT_FOUND_ROWS`.
            if ctx.client_found_rows() {
                ctx.add_affected_rows(1);
            }
            return Ok(UpdateOutcome::Unchanged);
        }
        if let TableEntry::Kv(kv) = entry {
            // Go `checkColumnFunc`: "Rebase auto increment id if the field is
            // changed."
            kv.rebase_changed_auto_ids(old, new, ctx).map_err(kv_write_error)?;
            // Go `updateRecord` step 4: only the generated assignments the
            // statement's ordered list carries.
            let listed = crate::driver::write_cast::update_generated_offsets(
                kv,
                assigned,
                matches!(generation, GeneratedWrite::OnDuplicate { .. }),
            );
            crate::driver::write_cast::materialize_generated_for_write_selected(
                kv,
                new,
                ctx,
                generation,
                None,
                Some(&listed),
                Some(database),
            )?;
        }
        let fk_target = self.fk.borrow().has_triggers(database, name);
        // Go `updateRecord` step 5 under IGNORE: every FK check is handed the
        // NEW row (`checkFKIgnoreErr(ctx, sctx, fkChecks, newData)`), so a
        // referred-side check asks whether a child references the new key.
        if fk_target
            && ignore
            && self
                .fk
                .borrow_mut()
                .check_fk_ignore_err(catalog, database, name, new, ctx)?
        {
            return Ok(UpdateOutcome::Skipped);
        }
        let exchange_check =
            super::exchange_partition::exchange_partition_check(catalog, database, name)?;
        // Go updateRecord gives IGNORE's FK checks the evaluated candidate
        // before bad-NULL substitution and partition validation. Rejected FK
        // rows must not produce warnings from these later stages.
        let entry = catalog
            .get_in(database, name)
            .expect("the update target still exists");
        let level = generation.null_level(ctx);
        // Go `updateRecord` checks every column of the written row, the
        // hidden ones where DDL placed them included (`t.Cols()`, read in
        // place).
        if let TableEntry::Kv(kv) = entry {
            for (value, column) in new.iter_mut().zip(kv.columns()) {
                // Only a NULL can be a bad NULL: the column's metadata (read
                // under its lock) is needed for that value alone.
                if !value.is_null() {
                    continue;
                }
                let column = column.read();
                crate::bad_null::handle_bad_null(value, &column.field_type, column.name.original(), level, ctx)?;
            }
        } else {
            for (value, column) in new.iter_mut().zip(super::stored_column_metadata(entry)) {
                crate::bad_null::handle_bad_null(value, &column.field_type, column.name.original(), level, ctx)?;
            }
        }
        // Go `updateRecord`'s `checkRowForExchangePartition`, and
        // `partitionedTableUpdateRecord`'s constraint check for a row moving
        // into the exchanged partition.
        if let Some(check) = &exchange_check {
            check.check_row_for_exchange_partition(new, ctx)?;
            if let TableEntry::Kv(kv) = entry {
                check.check_constraint_for_exchange_partition(kv, new, ctx)?;
            }
        }
        if let (TableEntry::Kv(kv), Some(partitions)) = (entry, partitions) {
            if let Err(error) = kv.validate_update_partitions(old, new, partitions, ctx) {
                return ignored_write_error(kv_write_error(error), ignore, ctx);
            }
        }
        let result = match entry {
            TableEntry::Kv(kv) => {
                // The write is staged: a conflict that IGNORE turns into a
                // warning leaves nothing behind, so no key is probed first.
                crate::with_statement_store_ref(ctx, kv, |table, store| {
                    let opt = update_record_opt(store.is_pipelined(), ignore, ctx);
                    table.update_row(store, id, old, new, opt, ctx)
                })
                .map_err(kv_write_error)
            }
            _ => {
                return Err(DriverError::unsupported(
                    "table storage changed during UPDATE",
                ))
            }
        };
        if let Err(error) = result {
            return ignored_write_error(error, ignore, ctx);
        }
        // Go `mlogTable`: the base write's MV log rows. A changed handle is
        // Go `updateRecord`'s RemoveRecord(old) and AddRecord(new, IsUpdate),
        // which always log; otherwise `UpdateRecord` logs when a tracked
        // column is `touched` -- Go's `modified`, the columns whose value
        // changed, generated columns included (`checkColumnFunc`).
        if let Some(mlog) = self.mlogs.and_then(|mlogs| mlogs.get(database, name)) {
            let handle_changed = matches!(
                catalog.get_in(database, name),
                Some(TableEntry::Kv(kv)) if kv.handle_columns_changed(old, new)
            );
            let store = crate::statement_store(ctx);
            let mut mlog = mlog.borrow_mut();
            let logged = if handle_changed {
                mlog.remove_record(&*store, old, ctx).and_then(|()| {
                    let had_removed_conflict = mlog.take_removed_conflict();
                    mlog.add_record(&*store, new, true, had_removed_conflict, ctx)
                })
            } else {
                mlog.update_record(&*store, old, new, &|offset| match (old.get(offset), new.get(offset)) {
                    (Some(old), Some(new)) => !equal_datum_as_binary(old, new).unwrap_or(false),
                    (old, new) => old.is_some() != new.is_some(),
                }, ctx)
            };
            logged.map_err(kv_write_error)?;
        }
        // Go `updateRecord`: a row whose handle stayed locks its unique keys
        // as they were.
        if ctx.lock_unchanged_keys() {
            if let Some(TableEntry::Kv(kv)) = catalog.get_in(database, name) {
                if !kv.handle_columns_changed(old, new) {
                    add_unchanged_keys_for_lock_by_row(kv, id, old, LOCK_UNIQUE_KEYS, ctx)?;
                }
            }
        }
        // Go `updateRecord`'s tail: `updateRowNeedToCheck` unless IGNORE
        // checked the row already, and every cascade's `onUpdateRow`. The
        // checks and cascades keep keys and values without a memory tracker.
        if fk_target {
            self.fk
                .borrow_mut()
                .on_update_row(catalog, database, name, old, new, ignore, ctx)?;
        }
        ctx.add_affected_rows(if on_dup { 2 } else { 1 });
        ctx.add_updated_rows(1);
        Ok(UpdateOutcome::Changed)
    }
}

/// Go `optimizeDupKeyCheckForUpdate`: bulk DML checks its keys lazily, IGNORE
/// in place (its caller must see the error at once), and a pessimistic
/// transaction leaves the check to the lock.
fn optimize_dup_key_check_for_update(is_pipelined: bool, ignore: bool, ctx: &crate::StmtContext) -> DupKeyCheckMode {
    if is_pipelined || (!ignore && ctx.pessimistic_transaction()) {
        DupKeyCheckMode::Lazy
    } else {
        DupKeyCheckMode::InPlace
    }
}

/// The options Go `updateRecord` writes a row with.
pub(crate) fn update_record_opt(is_pipelined: bool, ignore: bool, ctx: &crate::StmtContext) -> UpdateRecordOpt {
    UpdateRecordOpt::new()
        .with_dup_key_check(optimize_dup_key_check_for_update(is_pipelined, ignore, ctx))
        .with_pessimistic_lazy_dup_key_check(get_pessimistic_lazy_check_mode(ctx))
        .with_skip_write_untouched_indices(!ctx.writes_untouched_indices())
}

/// Go `Datum.Compare` with the binary collator, which decides whether a
/// column's value changed: `1.0` for a stored `1.00`, or a JSON `1` for `1.0`,
/// is no change.
fn equal_datum_as_binary(left: &Datum, right: &Datum) -> Result<bool, DriverError> {
    if left == right {
        return Ok(true);
    }
    Ok(left
        .compare(right, tidb_charset::Collation::Binary)
        .map_err(|error| DriverError::unsupported(error.to_string()))?
        .is_eq())
}

/// Go `InsertValues.equalDatumsAsBinary`: whether two rows of a table hold
/// the same values.
pub(crate) fn equal_datums_as_binary(left: &[Datum], right: &[Datum]) -> Result<bool, DriverError> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (left, right) in left.iter().zip(right) {
        if !equal_datum_as_binary(left, right)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Go `lockRowKey` / `lockUniqueKeys`: which keys
/// [`add_unchanged_keys_for_lock_by_row`] locks.
pub(crate) const LOCK_ROW_KEY: u8 = 1 << 0;
pub(crate) const LOCK_UNIQUE_KEYS: u8 = 1 << 1;

/// Go `addUnchangedKeysForLockByRow`: in a pessimistic transaction, the
/// keys of a row the statement leaves as it is join the keys the statement
/// locks (`TxnCtx.AddUnchangedKeyForLock`).
pub(crate) fn add_unchanged_keys_for_lock_by_row(
    table: &tidb_table::tables::TableCommon,
    handle: &tidb_table::tables::TableHandle,
    row: &[Datum],
    key_set: u8,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    let Some(keys) = ctx.selected_lock_keys() else {
        return Ok(());
    };
    if !ctx.pessimistic_transaction() || key_set == 0 {
        return Ok(());
    }
    if key_set & LOCK_ROW_KEY != 0 {
        keys.insert(table.row_lock_key(handle, row, ctx).map_err(kv_write_error)?);
    }
    if key_set & LOCK_UNIQUE_KEYS != 0 {
        for key in table
            .unchanged_unique_lock_keys(handle, row, ctx)
            .map_err(kv_write_error)?
        {
            keys.insert(key);
        }
    }
    Ok(())
}

/// A write error under IGNORE: Go `updateRecord` answers `HandleError`'s nil
/// for a row its partition set refuses, which its caller takes for an
/// unchanged row, and returns the others to a caller that skips the row.
fn ignored_write_error(
    error: DriverError,
    ignore: bool,
    ctx: &crate::StmtContext,
) -> Result<UpdateOutcome, DriverError> {
    let skips_row = error.equal(&tidb_kv::kv_errors::ERR_KEY_EXISTS)
        || error.equal(&tidb_table::table_errors::ERR_CHECK_CONSTRAINT_VIOLATED);
    if ignore && skips_row {
        let warning = error.to_mysql_error();
        ctx.append_mysql_error(tidb_context::WarningLevel::Warning, &warning);
        return Ok(UpdateOutcome::Skipped);
    }
    handle_partition_write_error(error, ignore, ctx)?;
    Ok(UpdateOutcome::Unchanged)
}

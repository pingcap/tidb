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

//! Go `ddl/index.go`: renaming an index and changing its visibility, with the
//! checks the executor and the owner share.

use super::table::{
    finish_table_job, job_args, job_table, revertible_point_with_table, update_table_and_finish_job,
    update_version_and_table_info_with_check,
};
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

/// Go `infoschema.ErrKeyNotExists`.
fn key_not_exists(index: &CiString, table: &TableInfo) -> DdlPlanError {
    DdlPlanError::from(
        tidb_infoschema::infoschema_errors::ERR_KEY_NOT_EXISTS
            .gen_with_stack_by_args(&[index.original().to_owned().into(), table.name.original().to_owned().into()]),
    )
}

/// Go `ValidateRenameIndex`; `true` when there is nothing to change.
pub(super) fn validate_rename_index(from: &CiString, to: &CiString, table: &TableInfo) -> Result<bool, DdlPlanError> {
    materialized_view::check_materialized_view_group_key_index_constraints(table, from.original(), "RENAME INDEX")
        .map_err(DdlPlanError::from_mysql_error)?;
    if find_index(table, from.original()).is_none() {
        return Err(key_not_exists(from, table));
    }
    // Take case-sensitivity into account: when both names are the same,
    // nothing needs to be changed.
    if from.original() == to.original() {
        return Ok(true);
    }
    // Two names that differ only in case name the same index and change its
    // spelling, e.g. from `inDex` to `IndEX`. Otherwise an existing index of
    // the new name is illegal by rule.
    if from.lowercase() != to.lowercase() {
        if let Some(existing) = find_index(table, to.original()) {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_KEY_NAME_DUPLICATE
                    .gen_with_stack_by_args(&[existing.read().name.original().to_owned().into()]),
            ));
        }
    }
    Ok(false)
}

/// Go `errors.Trace(dbterror.ErrOptOnCacheTable.GenWithStackByArgs("Rename Index"))`
/// for a cached table.
pub(super) fn check_rename_index_cache(info: &TableInfo) -> Result<(), DdlPlanError> {
    if info.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
            "'Rename Index' is unsupported on cache tables.",
        ));
    }
    Ok(())
}

/// Go `checkRenameIndex`; `None` when there is nothing to change.
pub(super) fn check_rename_index(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<Option<(TableInfo, CiString, CiString)>, DdlPlanError> {
    let info = job_table(txn, active)?;
    let args = job_args(active, tidb_model::get_modify_index_args)?;
    let (from, to) = {
        let args = args.read();
        let name =
            |position| args.index_args.get(position).map(|arg| arg.read().index_name.clone()).unwrap_or_default();
        (name(0), name(1))
    };
    // Double check. See `Executor::rename_index`.
    let duplicate = validate_rename_index(&from, &to, &info).map_err(|error| cancel_ddl_job(active, error))?;
    Ok((!duplicate).then_some((info, from, to)))
}

/// Go `onRenameIndex`.
pub(super) fn on_rename_index(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let Some((mut info, from, to)) = check_rename_index(txn, active)? else {
        // The executor submits no such job. Go leaves one running and would
        // step it for ever.
        active.job.state = JobState::DONE;
        return Ok(job_control_step(&active.job));
    };
    check_rename_index_cache(&info)?;
    if let Some(step) = revertible_point_with_table(txn, active, &mut info, true, start_ts)? {
        return Ok(step);
    }
    rename_indexes(&info, &from, &to);
    rename_hidden_columns(&info, &from, &to);
    update_table_and_finish_job(txn, active, info, start_ts).map_err(|error| cancel_ddl_job(active, error))
}

/// Go `renameIndexes`: every index of that name, and the temporary index a
/// MODIFY COLUMN of the same statement builds or removes for it. Go replaces
/// the first match of `from` in the whole temporary name, which breaks the
/// name's prefix for an index called `d`, and misses a name spelled in another
/// case; the MODIFY COLUMN then waits for its index for ever. Only the part of
/// the name that is the index's changes here.
fn rename_indexes(info: &TableInfo, from: &CiString, to: &CiString) {
    for index in info.indices.iter_deref() {
        let name = {
            let index = index.read();
            if index.name.lowercase() == from.lowercase() {
                Some(to.clone())
            } else if modify_column::is_temp_index(&index, info) {
                index.renamed_temp_index(from, to)
            } else {
                None
            }
        };
        if let Some(name) = name {
            index.write().name = name;
        }
    }
    rename_expression_index_column_refs(info, from, to);
}

/// Go `getExpressionIndexOriginName`: `_V$_<index>_<n>` -> `<index>`.
fn get_expression_index_origin_name(name: &str) -> &str {
    let column_name = name.strip_prefix("_V$_").unwrap_or(name);
    column_name.rfind('_').map_or(column_name, |position| &column_name[..position])
}

/// `name` as the hidden column of the renamed expression index; `None` when it
/// is another index's.
fn renamed_hidden_column(name: &CiString, from: &CiString, to: &CiString) -> Option<CiString> {
    (get_expression_index_origin_name(name.original()) == from.original())
        .then(|| CiString::new(name.original().replacen(from.original(), to.original(), 1)))
}

/// Go `renameExpressionIndexColumnRefs`.
fn rename_expression_index_column_refs(info: &TableInfo, from: &CiString, to: &CiString) {
    for index in info.indices.iter_deref() {
        for part in index.read().columns.iter_deref() {
            let mut part = part.write();
            let hidden = info.columns.get(part.offset as usize).is_some_and(|column| column.read().hidden);
            if let Some(name) = hidden.then(|| renamed_hidden_column(&part.name, from, to)).flatten() {
                part.name = name;
            }
        }
    }
}

/// Go `renameHiddenColumns`.
fn rename_hidden_columns(info: &TableInfo, from: &CiString, to: &CiString) {
    for column in info.columns.iter_deref() {
        let mut column = column.write();
        if let Some(name) = column.hidden.then(|| renamed_hidden_column(&column.name, from, to)).flatten() {
            column.name = name;
        }
    }
}

/// Go `validateAlterIndexVisibility`; `true` when there is nothing to change.
/// A statement of several changes always builds its sub-job, so that the
/// checks across them see it.
pub(super) fn validate_alter_index_visibility(
    index_name: &CiString,
    invisible: bool,
    table: &TableInfo,
    in_multi_schema_change: bool,
) -> Result<bool, DdlPlanError> {
    if invisible {
        materialized_view::check_materialized_view_group_key_index_constraints(
            table,
            index_name.original(),
            "ALTER INDEX INVISIBLE",
        )
        .map_err(DdlPlanError::from_mysql_error)?;
    }
    let index = find_index(table, index_name.original())
        .filter(|index| index.read().state == SchemaState::PUBLIC)
        .ok_or_else(|| key_not_exists(index_name, table))?;
    let index = index.read();
    if !in_multi_schema_change && index.invisible == invisible {
        return Ok(true);
    }
    if invisible && index.is_columnar_index() {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE,
            format!("INVISIBLE can not be used in {} INDEX", index.tp.sql()),
        ));
    }
    Ok(false)
}

/// Go `checkAlterIndexVisibility`; `None` when there is nothing to change.
fn check_alter_index_visibility(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<Option<(TableInfo, CiString, bool)>, DdlPlanError> {
    let info = job_table(txn, active)?;
    let args = job_args(active, tidb_model::get_alter_index_visibility_args)?;
    let (index_name, invisible) = {
        let args = args.read();
        (args.index_name.get(), args.invisible.get())
    };
    if validate_alter_index_visibility(&index_name, invisible, &info, false)
        .map_err(|error| cancel_ddl_job(active, error))?
    {
        return Ok(None);
    }
    if invisible {
        // Go `buildEffectiveBaseTableInfoForAlterIndexVisibilityMViewMinMaxConstraints`.
        let effective = info.clone_like_go();
        set_index_visibility(&effective, &index_name, true);
        materialized_view::check_base_table_dependent_mview_min_max_index_constraints_in_owner(
            catalog,
            active,
            &info,
            &effective,
            index_name.original(),
            "ALTER INDEX INVISIBLE",
        )?;
    }
    Ok(Some((info, index_name, invisible)))
}

/// Go `onAlterIndexVisibility`.
pub(super) fn on_alter_index_visibility(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let Some((mut info, from, invisible)) = check_alter_index_visibility(txn, catalog, active)? else {
        active.job.state = JobState::DONE;
        return Ok(job_control_step(&active.job));
    };
    if let Some(step) = revertible_point_with_table(txn, active, &mut info, false, start_ts)? {
        return Ok(step);
    }
    set_index_visibility(&info, &from, invisible);
    let schema_id = active.job.schema_id;
    let write = update_version_and_table_info_with_check(txn, active, schema_id, &mut info, true, start_ts)
        .map_err(|error| cancel_ddl_job(active, error))?;
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `setIndexVisibility`: every index of that name, and the temporary index
/// a MODIFY COLUMN builds to replace it (a changing index over a changing
/// column, whose origin name matches case-insensitively; an ordinary index
/// whose name merely has a suffix is not one).
fn set_index_visibility(info: &TableInfo, name: &CiString, invisible: bool) {
    for index in info.indices.iter_deref() {
        let matches = {
            let index = index.read();
            index.name.lowercase() == name.lowercase()
                || (index.is_changing()
                    && modify_column::is_temp_index(&index, info)
                    && tidb_mysql::equal_fold(&index.get_changing_origin_name(), name.original()))
        };
        if matches {
            index.write().invisible = invisible;
        }
    }
}

/// Go `BuildIndexInfo(nil, ...)` as the owner's `checkAndBuildIndexInfo`
/// runs it: the job's index rebuilt against the table with no session, so
/// the statement's checks (global index, comment length) are not repeated
/// and the condition is restored under the default charset.
pub(super) fn build_index_info(
    info: &TableInfo,
    template: &IndexInfo,
    condition: Option<&tidb_ast::Expr>,
    name: &str,
) -> Result<IndexInfo, DdlPlanError> {
    tidb_ddl_build::check_too_long_identifier(name)
        .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error)))?;
    let mut added = template.clone_like_go();
    added.name = CiString::new(name.to_owned());
    tidb_ddl_build::index::resolve_index_columns(info, &mut added, None)
        .map_err(DdlPlanError::Admission)?;
    tidb_ddl_build::table_info_build::build_index_condition(
        info,
        &mut added,
        condition,
        &tidb_metabuild::Context::new([]),
    )
    .map_err(DdlPlanError::Admission)?;
    Ok(added)
}

/// Gives a planned index its id, as Go's `checkAndBuildIndexInfo`
/// does (`AllocateIndexID`) with `setGlobalIndexVersion`. The key columns'
/// flags wait for the public state (Go `AddIndexColumnFlag` and, for a
/// primary key, `UpdateColsNull2NotNull`).
pub(super) fn allocate_added_index(info: &mut TableInfo, added: &mut IndexInfo) {
    info.max_index_id += 1;
    added.id = info.max_index_id;
    set_global_index_version(info, added);
}

/// The table's index of that name, matched the way MySQL matches one:
/// case-insensitively.
pub(super) fn find_index(table: &TableInfo, name: &str) -> Option<GoShared<IndexInfo>> {
    table
        .indices
        .iter_deref()
        .find(|index| index.read().name.original().go_lower_eq(name))
}

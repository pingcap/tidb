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

//! The ALTER TABLE jobs Go finishes in one step: the executor checks the
//! statement and queues a job with its arguments; the owner re-reads the
//! table, applies the arguments and publishes one schema version --
//! `onModifyTableComment`, `onAlterIndexVisibility`, `onRenameIndex`,
//! `onDropForeignKey`, `onModifyTableCharsetAndCollate`, `onSetDefaultValue`,
//! `onShardRowID` and `onModifyTableAutoIDCache`.

use super::add_index::{action_step, update_version_and_table_info, AddIndexSubmission};
use super::*;
use tidb_model::JobArgs;

/// The actions [`plan_persisted_alter_table_job_step`] runs.
pub(crate) const ALTER_TABLE_ACTIONS: [ActionType; 25] = [
    ActionType::ACTION_MODIFY_TABLE_COMMENT,
    ActionType::ACTION_ALTER_INDEX_VISIBILITY,
    ActionType::ACTION_RENAME_INDEX,
    ActionType::ACTION_DROP_FOREIGN_KEY,
    ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE,
    ActionType::ACTION_SET_DEFAULT_VALUE,
    ActionType::ACTION_SHARD_ROW_ID,
    ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE,
    ActionType::ACTION_REBASE_AUTO_ID,
    ActionType::ACTION_REBASE_AUTO_RANDOM_BASE,
    ActionType::ACTION_ALTER_TTLINFO,
    ActionType::ACTION_ALTER_TTLREMOVE,
    ActionType::ACTION_ALTER_TABLE_PLACEMENT,
    ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT,
    ActionType::ACTION_ALTER_TABLE_ATTRIBUTES,
    ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES,
    ActionType::ACTION_ALTER_TABLE_AFFINITY,
    ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY,
    ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY,
    ActionType::ACTION_SET_TI_FLASH_REPLICA,
    ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS,
    ActionType::ACTION_ALTER_CACHE_TABLE,
    ActionType::ACTION_ALTER_NO_CACHE_TABLE,
    ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE,
    ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL,
];

fn already_satisfied(detail: String) -> Option<AddIndexSubmission> {
    Some(AddIndexSubmission::AlreadySatisfied {
        detail,
        warnings: Vec::new(),
    })
}

/// Go `executor.AlterTableEngineAttribute`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_engine_attribute<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    engine_attribute: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    // Go master (74567244061): the rule must fit the table's partition key,
    // and an interval selector waits for every node to evaluate it.
    let (_, stored) = locate_table(catalog, schema, table)?;
    tidb_ddl_build::storage_class_interval::check_storage_class_less_than_partition_key(
        engine_attribute,
        &stored.read(),
    )
    .map_err(DdlPlanError::from_mysql_error)?;
    tidb_ddl_build::storage_class_interval::check_storage_class_interval_compatibility(engine_attribute)
        .map_err(DdlPlanError::from_mysql_error)?;
    let (action, schema, table, args) = (
        ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE,
        schema,
        table,
        JobArgsValue::ModifyTableEngineAttribute(Some(GoShared::new(
            tidb_model::ModifyTableEngineAttributeArgs {
                engine_attribute: GoField::new(engine_attribute.clone().into()),
            },
        ))),
    );
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableComment`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_comment<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    comment: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = (
        ActionType::ACTION_MODIFY_TABLE_COMMENT,
        schema,
        table,
        JobArgsValue::ModifyTableComment(Some(GoShared::new(tidb_model::ModifyTableCommentArgs {
            comment: GoField::new(comment.clone().into()),
        }))),
    );
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterIndexVisibility`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_index_visibility<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    index: &String,
    invisible: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        let mut probe = stored.clone_like_go();
        // Go `validateAlterIndexVisibility` early-returns on an unchanged
        // visibility only outside a multi-schema change; inside one the
        // sub-job is always built, so `checkMultiSchemaInfo` sees it.
        if let AlterColumnOutcome::AlreadySatisfied(detail) =
            apply_index_visibility(&mut probe, schema, table, index, *invisible)?
        {
            if !multi_schema {
                return Ok(already_satisfied(detail));
            }
        }
        super::materialized_view::check_index_operation_materialized_view_constraints(&stored, "ALTER INDEX", false)
            .map_err(DdlPlanError::from_mysql_error)?;
        if *invisible && !multi_schema {
            super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints(
                job_context,
                catalog,
                schema,
                &stored,
                index,
                "ALTER INDEX INVISIBLE",
            )?;
        }
        (
            ActionType::ACTION_ALTER_INDEX_VISIBILITY,
            schema,
            table,
            JobArgsValue::AlterIndexVisibility(Some(GoShared::new(
                tidb_model::AlterIndexVisibilityArgs {
                    index_name: GoField::new(CiString::new(index.clone())),
                    invisible: GoField::new(*invisible),
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.RenameIndex`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn rename_index<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    from: &String,
    to: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        check_rename_index_cache(&stored)?;
        let mut probe = stored.clone_like_go();
        if let AlterColumnOutcome::AlreadySatisfied(detail) =
            apply_rename_index(&mut probe, schema, table, from, to)?
        {
            return Ok(already_satisfied(detail));
        }
        (
            ActionType::ACTION_RENAME_INDEX,
            schema,
            table,
            JobArgsValue::ModifyIndex(Some(GoShared::new(tidb_model::ModifyIndexArgs {
                index_args: vec![
                    tidb_model::IndexArg {
                        index_name: CiString::new(from.clone()),
                        ..tidb_model::IndexArg::default()
                    },
                    tidb_model::IndexArg {
                        index_name: CiString::new(to.clone()),
                        ..tidb_model::IndexArg::default()
                    },
                ]
                .into(),
                ..tidb_model::ModifyIndexArgs::default()
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.DropForeignKey`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn drop_foreign_key<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    name: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        if !stored
            .foreign_keys
            .iter_deref()
            .any(|fk| fk.read().name.lowercase() == name.go_to_lower())
        {
            return Err(foreign_key_not_exists(name));
        }
        (
            ActionType::ACTION_DROP_FOREIGN_KEY,
            schema,
            table,
            JobArgsValue::DropForeignKey(Some(GoShared::new(tidb_model::DropForeignKeyArgs {
                foreign_key_name: GoField::new(CiString::new(name.clone())),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableCharsetAndCollate`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_charset_and_collate<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    charset: &String,
    collate: &String,
    overwrite_columns: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        check_table_charset_named(charset, collate)?;
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        let mut probe = stored.clone_like_go();
        if let AlterColumnOutcome::AlreadySatisfied(detail) = apply_table_charset_and_collate(
            &catalog,
            schema,
            table,
            &mut probe,
            charset,
            collate,
            *overwrite_columns,
        )? {
            return Ok(already_satisfied(detail));
        }
        // Go: "Combined ALTER reaches its actual column states in the
        // owner's batch."
        if *overwrite_columns && !multi_schema {
            for column in stored.columns.iter_deref() {
                let column = column.read();
                if !is_column_affected_by_charset_conversion(&column, &probe.charset, &probe.collate) {
                    continue;
                }
                let masked = catalog
                    .masking_policy_by_table_column(&tidb_gocontext::Context::background(), stored.id, column.id)
                    .map_err(DdlPlanError::from_mysql_error)?
                    .is_some();
                if masked {
                    return Err(super::modify_column::unsupported_modify_column(
                        "masked column charset/collation change is forbidden",
                    ));
                }
            }
        }
        (
            ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE,
            schema,
            table,
            JobArgsValue::ModifyTableCharsetAndCollate(Some(GoShared::new(
                tidb_model::ModifyTableCharsetAndCollateArgs {
                    to_charset: GoField::new(probe.charset.clone().into()),
                    to_collate: GoField::new(probe.collate.clone().into()),
                    needs_overwrite_columns: GoField::new(*overwrite_columns),
                },
            ))),
        )
    };
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyTableCharsetAndCollateJob",
        &mut (),
    );
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `isColumnAffectedByCharsetConversion`.
fn is_column_affected_by_charset_conversion(
    column: &tidb_model::ColumnInfo,
    to_charset: &str,
    to_collate: &str,
) -> bool {
    column.state == SchemaState::PUBLIC
        && column.field_type.has_charset()
        && (!column.field_type.charset_name().eq_ignore_ascii_case(to_charset)
            || !column.field_type.collation_name().eq_ignore_ascii_case(to_collate))
}

/// Go `executor.AlterColumn`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_column<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    column: &String,
    default_value: &Option<Box<tidb_ast::Expr>>,
    context: &DdlStatementContext,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        let mut probe = stored.clone_like_go();
        apply_set_column_default(
            &mut probe,
            table,
            column,
            default_value.as_deref(),
            &context.0,
        )?;
        let changed = tidb_model::column::find_column_info(&probe.columns, column)
            .expect("the default was set on this column")
            .read()
            .clone_like_go();
        (
            ActionType::ACTION_SET_DEFAULT_VALUE,
            schema,
            table,
            JobArgsValue::SetDefaultValue(Some(GoShared::new(tidb_model::SetDefaultValueArgs {
                column: GoField::new(Some(GoShared::new(changed))),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.ShardRowID`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn shard_row_id<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    bits: &u64,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        if stored.temp_table_type != tidb_model::TempTableType::NONE {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
                "`shard_row_id_bits` is unsupported on temporary tables.".to_owned(),
            ));
        }
        if *bits == stored.shard_row_id_bits {
            return Ok(already_satisfied(format!(
                "`{schema}`.`{table}` already has SHARD_ROW_ID_BITS = {bits}"
            )));
        }
        if *bits > 0 && (stored.pk_is_handle || stored.is_common_handle) {
            return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_SHARD_ROW_ID_BITS.gen_with_stack_by_args(&[]),
            )));
        }
        (
            ActionType::ACTION_SHARD_ROW_ID,
            schema,
            table,
            JobArgsValue::ShardRowId(Some(GoShared::new(tidb_model::ShardRowIDArgs {
                shard_row_id_bits: GoField::new(*bits),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableAutoIDCache`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_auto_id_cache<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    new_cache: &i64,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        if (*new_cache == 1) != (stored.auto_id_cache == 1) {
            return Err(DdlPlanError::Unsupported(
                    "Can't Alter AUTO_ID_CACHE between 1 and non-1, the underlying implementation is different"
                        .to_owned(),
                ));
        }
        (
            ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE,
            schema,
            table,
            JobArgsValue::ModifyTableAutoIdCache(Some(GoShared::new(
                tidb_model::ModifyTableAutoIDCacheArgs {
                    new_cache: GoField::new(*new_cache),
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.RebaseAutoID`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn rebase_auto_id<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    new_base: &i64,
    force: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (schema_id, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        let mut new_base = *new_base;
        if !*force {
            let adjusted = adjust_new_base_to_next_global_id(
                snapshot,
                AutoIdKind::Increment,
                schema_id,
                &stored,
                new_base,
            )?;
            if adjusted != new_base {
                warnings.push(tidb_context::SqlWarn::with_code(
                    WarningLevel::Warning,
                    tidb_mysql::errors::errcode::ErrUnknown,
                    cant_reset_auto_increment(new_base, adjusted),
                ));
            }
            new_base = adjusted;
        }
        (
            ActionType::ACTION_REBASE_AUTO_ID,
            schema,
            table,
            JobArgsValue::RebaseAutoId(Some(GoShared::new(tidb_model::RebaseAutoIDArgs {
                new_base: GoField::new(new_base),
                force: GoField::new(*force),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.RebaseAutoID`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn rebase_auto_random_id<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    next: &i64,
    force: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (schema_id, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        if stored.auto_random_bits == 0 || stored.get_pk_col_info().is_none() {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[
                    ("alter auto_random_base of a non auto_random table".to_owned()).into(),
                ]),
            ));
        }
        let unsigned = stored.is_auto_random_bit_col_unsigned();
        let range_bits = if stored.auto_random_range_bits == 0 {
            64
        } else {
            stored.auto_random_range_bits
        };
        let incremental_bits = range_bits - stored.auto_random_bits - u64::from(!unsigned);
        let maximum = (1_u64 << incremental_bits) - 1;
        let requested = *next as u64;
        if *next < 0 || requested & maximum != requested {
            return Err(DdlPlanError::from(tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[(format!(
                    "alter auto_random_base to {next} overflows the incremental bits, max allowed base is {maximum}"
                )).into()])));
        }
        let mut new_base = *next;
        if !*force {
            let adjusted = adjust_new_base_to_next_global_id(
                snapshot,
                AutoIdKind::Random,
                schema_id,
                &stored,
                new_base,
            )?;
            if adjusted != new_base {
                warnings.push(tidb_context::SqlWarn::with_code(
                    WarningLevel::Warning,
                    tidb_mysql::errors::errcode::ErrUnknown,
                    cant_reset_auto_increment(new_base, adjusted),
                ));
            }
            new_base = adjusted;
        }
        (
            ActionType::ACTION_REBASE_AUTO_RANDOM_BASE,
            schema,
            table,
            JobArgsValue::RebaseAutoId(Some(GoShared::new(tidb_model::RebaseAutoIDArgs {
                new_base: GoField::new(new_base),
                force: GoField::new(*force),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableTTLInfoOrEnable`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_ttl_info<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    ttl_info: &Option<Box<tidb_model::TTLInfo>>,
    enable: &Option<bool>,
    job_interval: &Option<String>,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        match ttl_info {
            Some(ttl) => {
                let mut candidate = stored.clone_like_go();
                candidate.ttl_info = Some(GoShared::new((**ttl).clone()));
                let referred = !crate::foreign_key_build::get_table_referred_foreign_keys(
                    catalog, schema, table,
                )
                .is_empty();
                tidb_ddl_build::table_info_build::check_ttl_info_valid(&candidate, referred)
                    .map_err(DdlPlanError::from_mysql_error)?;
            }
            None if stored.ttl_info.is_none() => {
                let option = if enable.is_some() {
                    "TTL_ENABLE"
                } else {
                    "TTL_JOB_INTERVAL"
                };
                let error = tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_SET_TTL_OPTION_FOR_NON_TTL_TABLE
                        .gen_with_stack_by_args(&[option.to_string().into()]),
                );
                return Err(DdlPlanError::from_mysql_error(error));
            }
            None => {}
        }
        if ttl_info.is_none() {
            if let Some(job_interval) = job_interval {
                tidb_ddl_build::check_ttl_job_interval(job_interval).map_err(DdlPlanError::from_mysql_error)?;
            }
        }
        (
            ActionType::ACTION_ALTER_TTLINFO,
            schema,
            table,
            JobArgsValue::AlterTtlInfo(Some(GoShared::new(tidb_model::AlterTTLInfoArgs {
                ttl_info: ttl_info.as_ref().map(|ttl| GoShared::new((**ttl).clone())),
                ttl_enable: *enable,
                ttl_cron_job_schedule: job_interval.clone(),
            }))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableRemoveTTL`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_remove_ttl<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        if stored.ttl_info.is_none() {
            return Ok(already_satisfied(format!(
                "`{schema}`.`{table}` has no TTL"
            )));
        }
        (
            ActionType::ACTION_ALTER_TTLREMOVE,
            schema,
            table,
            tidb_model::EmptyArgs::into_job_args_value(Some(GoShared::new(
                tidb_model::EmptyArgs::default(),
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTablePlacement`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_placement<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    policy: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let shared_policy: Option<String>;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        if let Some(ignored) = check_ignore_placement_ddl(job_context) {
            return Ok(Some(ignored));
        }
        let stored = stored.read();
        if stored.temp_table_type != tidb_model::TempTableType::NONE {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
                "`placement` is unsupported on temporary tables.".to_owned(),
            ));
        }
        let reference = check_and_normalize_placement_policy(snapshot, policy_ref_named(policy))?;
        shared_policy = reference
            .as_ref()
            .map(|reference| reference.read().name.lowercase().to_owned());
        (
            ActionType::ACTION_ALTER_TABLE_PLACEMENT,
            schema,
            table,
            JobArgsValue::AlterTablePlacement(Some(GoShared::new(
                tidb_model::AlterTablePlacementArgs {
                    placement_policy_ref: reference,
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTablePartitionPlacement`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_partition_placement<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    partition: &String,
    policy: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let shared_policy: Option<String>;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        let partition_id = find_partition_id(&stored, partition)?;
        if let Some(ignored) = check_ignore_placement_ddl(job_context) {
            return Ok(Some(ignored));
        }
        let reference = check_and_normalize_placement_policy(snapshot, policy_ref_named(policy))?;
        shared_policy = reference
            .as_ref()
            .map(|reference| reference.read().name.lowercase().to_owned());
        (
            ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT,
            schema,
            table,
            JobArgsValue::AlterTablePartition(Some(GoShared::new(
                tidb_model::AlterTablePartitionArgs {
                    partition_id: GoField::new(partition_id),
                    policy_ref_info: GoField::new(reference),
                    ..tidb_model::AlterTablePartitionArgs::default()
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableAttributes`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_attributes<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    attributes: &tidb_ast::AttributesSpec,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let Some(database) = find_database(catalog, schema) else {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(schema.clone()).into()]),
            ));
        };
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        // Go `e.store.GetCodec()`: the session's keyspace.
        let rule = label_rules::table_attributes_rule(
            tidb_domain_infosync::info_syncer::get().label_codec(),
            attributes,
            database.read().name.lowercase(),
            &LabelRuleTable::from_table_info(&stored),
        )
        .map_err(invalid_attributes_spec)?;
        (
            ActionType::ACTION_ALTER_TABLE_ATTRIBUTES,
            schema,
            table,
            JobArgsValue::AlterTableAttributes(Some(GoShared::new(
                tidb_model::AlterTableAttributesArgs {
                    label_rule: Some(GoShared::new(label_rule_json(&rule)?)),
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTablePartitionAttributes`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_partition_attributes<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    partition: &String,
    attributes: &Option<String>,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let Some(database) = find_database(catalog, schema) else {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(schema.clone()).into()]),
            ));
        };
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        let partition_id = find_partition_id(&stored, partition)?;
        let rule = label_rules::partition_attributes_rule(
            tidb_domain_infosync::info_syncer::get().label_codec(),
            attributes,
            database.read().name.lowercase(),
            stored.name.lowercase(),
            &partition.go_to_lower(),
            partition_id,
        )
        .map_err(invalid_attributes_spec)?;
        (
            ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES,
            schema,
            table,
            JobArgsValue::AlterTablePartition(Some(GoShared::new(
                tidb_model::AlterTablePartitionArgs {
                    partition_id: GoField::new(partition_id),
                    label_rule: GoField::new(Some(GoShared::new(label_rule_json(&rule)?))),
                    ..tidb_model::AlterTablePartitionArgs::default()
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableAffinity`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_affinity<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    level: &String,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        refuse_non_base_table(&stored, schema, table)?;
        let affinity = tidb_ddl_build::table_affinity(level).map_err(driver_refusal)?;
        tidb_ddl_build::validate_table_affinity(
            stored.temp_table_type != tidb_model::TempTableType::NONE,
            stored.get_partition_info().is_some(),
            affinity.as_ref(),
        )
        .map_err(driver_refusal)?;
        (
            ActionType::ACTION_ALTER_TABLE_AFFINITY,
            schema,
            table,
            JobArgsValue::AlterTableAffinity(Some(GoShared::new(
                tidb_model::AlterTableAffinityArgs {
                    affinity: affinity.map(GoShared::new),
                    old_affinity: None,
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `errTableAffinityPolicyNotBalanced`: tells that PD does not balance the
/// group of a table with `AFFINITY='table'`, so its policy only decides whether
/// first-win may change its leader target while the group is degraded.
const TABLE_AFFINITY_POLICY_NOT_BALANCED: &str =
    "PD does not balance the affinity group of a table with AFFINITY='table'; \
     AFFINITY_POLICY only decides whether PD may change the leader of the group target while the group is degraded";

/// Go `executor.AlterTableAffinityPolicy`: sets the balance policy of the
/// affinity groups of a table, or of the group of a partition, which PD stores.
#[allow(clippy::too_many_arguments)]
pub(crate) fn alter_table_affinity_policy(
    codec: &dyn tidb_ddl_label::LabelCodec,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    partition: Option<&str>,
    raw_policy: &str,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    if multi_schema {
        return Err(go_unsupported_multi_schema_change("AFFINITY_POLICY").into());
    }
    let (policy, ok) = tidb_ast::normalize_table_affinity_policy(raw_policy);
    if !ok {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_AFFINITY_POLICY
                .gen_with_stack_by_args(&[format!("'{raw_policy}'").into()]),
        ));
    }
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        refuse_non_base_table(&stored, schema, table)?;
        let partition_names: Vec<tidb_ast::CiString> = partition
            .map(|name| vec![tidb_ast::CiString::new(name)])
            .unwrap_or_default();
        // The job resolves the groups again when it runs.
        crate::ddl_affinity::affinity_policy_group_ids(codec, &stored, &partition_names)?;
        if stored
            .affinity
            .as_ref()
            .is_some_and(|affinity| affinity.read().level == "table")
        {
            job_context.append_sql_warn(tidb_context::SqlWarn::with_code(
                WarningLevel::Note,
                tidb_errno::errcode::ErrUnknown,
                TABLE_AFFINITY_POLICY_NOT_BALANCED,
            ));
        }
        (
            ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY,
            schema,
            table,
            JobArgsValue::AlterTableAffinityPolicy(Some(GoShared::new(
                tidb_model::AlterTableAffinityPolicyArgs {
                    policy,
                    partition_names,
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        Vec::new(),
        None,
    )
}

/// Go `executor.AlterTableSetRegionSplitPolicy`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_set_region_split_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    target: &tidb_ast::SplitTarget,
    option: &tidb_ast::SplitOption,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        let target = match target {
            tidb_ast::SplitTarget::Table => tidb_ddl_build::split_region::SplitPolicyTarget::Table,
            tidb_ast::SplitTarget::PrimaryKey => {
                tidb_ddl_build::split_region::SplitPolicyTarget::PrimaryKey
            }
            tidb_ast::SplitTarget::Index(name) => {
                tidb_ddl_build::split_region::SplitPolicyTarget::Index(name)
            }
        };
        let (index_name, policy) =
            tidb_ddl_build::split_region::normalize_split_policy(
                target,
                option,
                &stored,
                &job_context.session_zone(),
            )
                .map_err(driver_refusal)?;
        (
            ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY,
            schema,
            table,
            JobArgsValue::AlterTableSetRegionSplitPolicy(Some(GoShared::new(
                tidb_model::AlterTableSetRegionSplitPolicyArgs {
                    index_name,
                    policy: Some(GoShared::new(policy)),
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.AlterTableSetTiFlashReplica`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_set_ti_flash_replica<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    count: &u64,
    labels: &Vec<String>,
    reset_available: &bool,
    hypo: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        // Go's rule repair (`refreshTiFlashPlacementRules`) submits its
        // reset job directly (`doDDLJob2`), past the statement's checks.
        if !*reset_available {
            tidb_ddl_build::ddl_executor::is_table_tiflash_supported(schema, &stored)
                .map_err(DdlPlanError::from_mysql_error)?;
            let current = stored
                .tiflash_replica
                .as_ref()
                .map(|replica| replica.read().clone());
            if !tidb_ddl_build::ddl_executor::should_modify_tiflash_replica(
                current.as_ref(),
                *count,
                labels,
            ) {
                return Ok(already_satisfied(format!(
                    "`{schema}`.`{table}` already has this TiFlash replica"
                )));
            }
            // Go `setHypoTiFlashReplica`: session state, no job.
            if *hypo {
                job_context.set_hypo_tiflash_replica(
                    &schema.go_to_lower(),
                    stored.name.lowercase(),
                    *count > 0,
                );
                return Ok(already_satisfied(format!(
                    "hypothetical TiFlash replica of `{schema}`.`{table}` recorded"
                )));
            }
            // Go `checkTiFlashReplicaCount`: with TiFlash enabled, no more
            // replicas than PD's TiFlash stores.
            check_tiflash_replica_count(*count, tiflash_stores)?;
            if *count > 0 {
                check_columnar_storage_enabled(&|name| job_context.get_global_var(name))?;
            }
        }
        (
            ActionType::ACTION_SET_TI_FLASH_REPLICA,
            schema,
            table,
            JobArgsValue::SetTiFlashReplica(Some(GoShared::new(
                tidb_model::SetTiFlashReplicaArgs {
                    tiflash_replica: tidb_model::TiFlashReplicaSpec {
                        count: *count,
                        labels: Some(labels.clone()),
                        hypo: false,
                    },
                    reset_available: *reset_available,
                    ..tidb_model::SetTiFlashReplicaArgs::default()
                },
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

/// Go `executor.UpdateTableReplicaInfo`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn update_table_replica_info<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    table_id: &i64,
    available: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;

    // Go `is.TableByID`, else `FindTableByPartitionID`.
    let Some((database, stored)) = catalog.physical_table_info_by_id(*table_id).and_then(|stored| {
        let database = catalog
            .schema_name_by_table_id(stored.read().id)
            .and_then(|name| catalog.schema_by_name(&name))?;
        Some((database, stored))
    }) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack(format!("Table which ID = {table_id} does not exist.")),
        ));
    };
    let stored = stored.read();
    let unchanged = stored.tiflash_replica.as_ref().is_none_or(|replica| {
        let replica = replica.read();
        if stored.id == *table_id {
            replica.available == *available
        } else {
            replica.is_partition_available(*table_id) == *available
        }
    });
    if unchanged {
        return Ok(already_satisfied(
            "TiFlash replica status already matches".to_owned(),
        ));
    }
    let mut job = session_job(
        job_context,
        ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS,
    );
    job.schema_id = database.read().id;
    job.table_id = stored.id;
    job.schema_name = database.read().name.lowercase().to_owned().into();
    job.table_name = stored.name.lowercase().to_owned().into();
    return Ok(Some(AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::UpdateTiFlashReplicaStatus(Some(GoShared::new(
                tidb_model::UpdateTiFlashReplicaStatusArgs {
                    available: *available,
                    physical_id: *table_id,
                },
            ))),
            id_allocated: true,
        }),
        warnings,
    )));
}

/// Go `executor.AlterTableCache`: the typed arguments through job construction.
#[allow(unused_variables, unused_mut, clippy::too_many_arguments)]
pub(crate) fn alter_table_cache<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    cache: &bool,
    job_context: &dyn DdlSessionContext,
    multi_schema: bool,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let mut warnings = Vec::new();
    let mut shared_policy: Option<String> = None;
    let (action, schema, table, args) = {
        let (_, stored) = locate_table(catalog, schema, table)?;
        let stored = stored.read();
        let wanted = if *cache {
            tidb_model::TableCacheStatusType::ENABLE
        } else {
            tidb_model::TableCacheStatusType::DISABLE
        };
        if stored.table_cache_status_type == wanted {
            return Ok(already_satisfied(format!(
                "`{schema}`.`{table}` is already {}",
                if *cache { "cached" } else { "not cached" }
            )));
        }
        if *cache {
            if tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_UNSUPPORTED_ALTER_CACHE_FOR_SYS_TABLE,
                    "ALTER table cache for tables in system database is currently unsupported",
                ));
            }
            if stored.temp_table_type != tidb_model::TempTableType::NONE {
                return Err(alter_temporary_table_cache());
            }
            if stored.partition.is_some() {
                return Err(partition_mode_on_cache_table());
            }
        }
        (
            if *cache {
                ActionType::ACTION_ALTER_CACHE_TABLE
            } else {
                ActionType::ACTION_ALTER_NO_CACHE_TABLE
            },
            schema,
            table,
            tidb_model::EmptyArgs::into_job_args_value(Some(GoShared::new(
                tidb_model::EmptyArgs::default(),
            ))),
        )
    };
    finish_alter_table_job(
        catalog,
        job_context,
        action,
        schema,
        table,
        args,
        warnings,
        shared_policy,
    )
}

fn finish_alter_table_job(
    catalog: &SessionExtendedInfoSchema,
    job_context: &dyn DdlSessionContext,
    action: ActionType,
    schema: &str,
    table: &str,
    args: JobArgsValue,
    warnings: Vec<tidb_context::SqlWarn>,
    shared_policy: Option<String>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let (schema_id, stored) = locate_table(&catalog, schema, table)?;
    let stored = stored.read();
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.table_id = stored.id;
    job.schema_name = schema.go_to_lower().into();
    job.table_name = stored.name.lowercase().to_owned().into();
    if action == ActionType::ACTION_DROP_FOREIGN_KEY {
        job.schema_state = SchemaState::PUBLIC;
    }
    if let Some(policy) = shared_policy {
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            tidb_model::InvolvingSchemaInfo {
                database: job.schema_name.clone(),
                table: job.table_name.clone(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
            tidb_model::InvolvingSchemaInfo {
                policy: policy.into(),
                mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
                ..tidb_model::InvolvingSchemaInfo::default()
            },
        ]);
    }
    Ok(Some(AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args,
            id_allocated: true,
        }),
        warnings,
    )))
}

fn driver_refusal(error: impl Into<tidb_terror::MysqlError>) -> DdlPlanError {
    DdlPlanError::from_mysql_error(error.into())
}

fn invalid_attributes_spec(error: tidb_ddl_label::LabelError) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_INVALID_ATTRIBUTES_SPEC,
        label_rules::err_invalid_attributes_spec(&error),
    )
}

/// Go's `*pdhttp.LabelRule` as a job persists it.
fn label_rule_json(
    rule: &tidb_ddl_label::Rule,
) -> Result<serde_json::Value, DdlPlanError> {
    serde_json::to_value(rule).map_err(|error| DdlPlanError::Encode(error.to_string()))
}

/// Go `onAlterTableAttributes` / `onAlterTablePartitionAttributes`'s PD
/// call for a persisted rule.
fn label_rule_step(rule: &serde_json::Value) -> Result<LabelRuleStep, DdlPlanError> {
    let rule: tidb_ddl_label::Rule = serde_json::from_value(rule.clone())
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    Ok(LabelRuleStep {
        write: label_rules::on_alter_table_attributes(rule),
        error_context: Some(LABEL_RULES_NOTIFY_ERROR),
    })
}

/// Go `ErrOptOnTemporaryTable` for ALTER TABLE CACHE.
fn alter_temporary_table_cache() -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE,
        "`alter temporary table cache` is unsupported on temporary tables.",
    )
}

/// Go `ErrOptOnCacheTable` for a partitioned table.
fn partition_mode_on_cache_table() -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
        "'partition mode' is unsupported on cache tables.",
    )
}

/// Go `table.ErrUnknownPartition` as the partition jobs answer it.
fn unknown_partition(info: &TableInfo) -> DdlPlanError {
    coded_refusal(
        &tidb_table::table_errors::ERR_UNKNOWN_PARTITION,
        format!(
            "Unknown partition 'drop?' in table '{}'",
            info.name.original()
        ),
    )
}

/// Whether `physical_id` is one of `table`'s partitions.
fn partition_of(table: &TableInfo, physical_id: i64) -> bool {
    table.get_partition_info().is_some_and(|partition| {
        partition
            .read()
            .definitions
            .with_visible(|definitions| definitions.iter().any(|p| p.id == physical_id))
    })
}

/// Go `tables.FindPartitionByName` for a partition-management statement.
fn find_partition_id(table: &TableInfo, partition: &str) -> Result<i64, DdlPlanError> {
    let Some(partitioning) = table.get_partition_info() else {
        return Err(driver_refusal(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                .gen_with_stack_by_args(&[]),
        )));
    };
    let name = partition.go_to_lower();
    let found = partitioning
        .read()
        .definitions
        .snapshot()
        .iter()
        .find(|definition| definition.name.lowercase() == name)
        .map(|definition| definition.id);
    found.ok_or_else(|| {
        driver_refusal(tidb_terror::MysqlError::from_terror(
            &tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[
                name.to_string().into(),
                (table.name.original().to_owned()).to_string().into(),
            ]),
        ))
    })
}

/// Go's "Can't reset AUTO_INCREMENT" message.
fn cant_reset_auto_increment(requested: i64, adjusted: i64) -> String {
    format!(
        "Can't reset AUTO_INCREMENT to {requested} without FORCE option, using {adjusted} instead"
    )
}

/// Go's `autoid.AllocatorType` for the counters a rebase moves.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AutoIdKind {
    /// `AutoIncrementType`.
    Increment,
    /// `AutoRandomType`.
    Random,
}

impl AutoIdKind {
    fn counter_key(self, db_id: i64, info: &TableInfo) -> Vec<u8> {
        match self {
            Self::Increment => tidb_autoid::cluster_auto_id::auto_id_key_for(db_id, info),
            Self::Random => key::auto_random_table_id_kv_key(db_id, info.id),
        }
    }

    fn unsigned(self, info: &TableInfo) -> bool {
        match self {
            Self::Increment => info.is_auto_inc_col_unsigned(),
            Self::Random => info.is_auto_random_bit_col_unsigned(),
        }
    }

    /// Whether Go `NewAllocatorsFromTblInfo` gives the table an allocator
    /// that `Allocators.Get` answers for this kind.
    fn has_allocator(self, info: &TableInfo) -> bool {
        match self {
            Self::Increment => {
                (!info.sep_auto_inc() && !info.pk_is_handle && !info.is_common_handle)
                    || info.get_auto_increment_col_info().is_some()
            }
            Self::Random => info.contains_auto_random_bits(),
        }
    }
}

/// The table's auto-increment allocator when the auto-ID service owns it
/// (`AUTO_ID_CACHE 1`); otherwise the counter lives in the meta keys.
fn auto_increment_service<S: MetaSnapshot>(
    snapshot: &S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
) -> Option<tidb_autoid::cluster_auto_id::SinglePointAlloc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>> {
    if kind != AutoIdKind::Increment {
        return None;
    }
    let client = snapshot.auto_id_client().filter(|_| info.sep_auto_inc())?;
    Some(tidb_autoid::cluster_auto_id::SinglePointAlloc::new(
        client.clone(),
        if info.auto_id_schema_id == 0 {
            db_id
        } else {
            info.auto_id_schema_id
        },
        info.id,
        info.is_auto_inc_col_unsigned(),
        client.keyspace_id(),
    ))
}

/// The id the counter last handed out (an absent key reads as 0, Go's
/// `GetInt64`).
fn auto_increment_counter<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
) -> Result<i64, DdlPlanError> {
    if let Some(service) = auto_increment_service(snapshot, kind, db_id, info) {
        let call = tidb_autoid::AutoIdCall::background();
        return service
            .alloc(&call, 0, 1, 1)
            .map(|(_, end)| end)
            .map_err(|error| DdlPlanError::Encode(error.to_string()));
    }
    let key = kind.counter_key(db_id, info);
    match snapshot.get(&key)? {
        Some(value) => {
            value::parse_int_value(&value).map_err(|error| DdlPlanError::Encode(error.to_string()))
        }
        None => Ok(0),
    }
}

/// Go `adjustNewBaseToNextGlobalID`: never below the next id the counter
/// would hand out (`NextGlobalAutoID`), compared unsigned.
fn adjust_new_base_to_next_global_id<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
    new_base: i64,
) -> Result<i64, DdlPlanError> {
    if !kind.has_allocator(info) {
        return Ok(new_base);
    }
    let next_global = (auto_increment_counter(snapshot, kind, db_id, info)? as u64).wrapping_add(1);
    Ok(u64::max(new_base as u64, next_global) as i64)
}

/// Go `onRebaseAutoID`'s `alloc.Rebase(newBase-1)` (only ever grows) or
/// `alloc.ForceRebase(newBase-1)` (sets exactly).
fn rebase_auto_increment_counter<S: MetaSnapshot>(
    snapshot: &mut S,
    kind: AutoIdKind,
    db_id: i64,
    info: &TableInfo,
    new_base: i64,
    force: bool,
    mutations: &mut Vec<BufferMutation>,
) -> Result<(), DdlPlanError> {
    if !kind.has_allocator(info) {
        return Ok(());
    }
    if force && new_base == 0 {
        return Err(DdlPlanError::from(
            tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                .gen_with_stack("Cannot force rebase the next global ID to '0'"),
        ));
    }
    let new_end = new_base.wrapping_sub(1);
    if let Some(service) = auto_increment_service(snapshot, kind, db_id, info) {
        let call = if force {
            tidb_autoid::AutoIdCall::with_timeout(std::time::Duration::from_secs(30))
        } else {
            tidb_autoid::AutoIdCall::background()
        };
        return service
            .rebase(&call, new_end, force)
            .map_err(|error| DdlPlanError::Encode(error.to_string()));
    }
    let current = auto_increment_counter(snapshot, kind, db_id, info)?;
    let grows = if kind.unsigned(info) {
        (new_end as u64) > (current as u64)
    } else {
        new_end > current
    };
    if force || grows {
        mutations.push(BufferMutation::set(
            kind.counter_key(db_id, info),
            value::encode_int_value(new_end),
        )?);
    }
    Ok(())
}

/// Go: a multi-schema sub-job stops at its revertible point first,
/// publishing nothing.
fn revertible_point(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Option<PersistedDdlActionStep> {
    if !is_revertible_sub_job(&active.job) {
        return None;
    }
    active.job.mark_non_revertible();
    Some(action_step(job_only_write(active.job.id, Vec::new())))
}

/// Go: a multi-schema sub-job stops at its revertible point first, storing
/// the table as it stands without a new version.
fn revertible_point_with_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    with_check: bool,
    start_ts: u64,
) -> Result<Option<PersistedDdlActionStep>, DdlPlanError> {
    if !is_revertible_sub_job(&active.job) {
        return Ok(None);
    }
    active.job.mark_non_revertible();
    if with_check {
        check_table_info_or_cancel(active, info)?;
    }
    let schema_id = active.job.schema_id;
    let write = update_version_and_table_info(txn, active, schema_id, info, false, start_ts)?;
    Ok(Some(action_step(write)))
}

/// Go `ErrOptOnCacheTable` for `Rename Index`.
fn check_rename_index_cache(info: &TableInfo) -> Result<(), DdlPlanError> {
    if info.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
            "'Rename Index' is unsupported on cache tables.",
        ));
    }
    Ok(())
}

/// Go `job.FinishTableJob(model.JobStateDone, model.StatePublic, ver,
/// tblInfo)` before any version is written: the job ends with the table as
/// it stands.
fn finish_without_version(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
) -> PersistedDdlActionStep {
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        0,
        Some(GoShared::new(info.clone_like_go())),
    );
    action_step(job_only_write(active.job.id, Vec::new()))
}

fn args_error(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    error: serde_json::Error,
) -> DdlPlanError {
    cancel_ddl_job(active, DdlPlanError::Encode(error.to_string()))
}

fn nil_args(active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob) -> DdlPlanError {
    cancel_ddl_job(
        active,
        DdlPlanError::Encode(format!("{} job has nil args", active.job.type_)),
    )
}

/// The owner halves.
pub(super) fn plan_persisted_alter_table_job_step(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let schema_id = active.job.schema_id;
    let schema = active.job.schema_name.to_string();
    let table = info.name.original().to_owned();
    let mut with_check = false;
    let mut finished_state = SchemaState::PUBLIC;
    let mut counter_writes = Vec::new();
    let mut bundles = Vec::new();
    let mut label_steps = Vec::new();
    let mut old_affinity_args = None;
    let placement_error =
        |error: tidb_placement::PlacementError| DdlPlanError::plain_refusal(error.to_string());
    match active.job.type_ {
        ActionType::ACTION_MODIFY_TABLE_COMMENT => {
            let args = tidb_model::get_modify_table_comment_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            if let Some(step) = revertible_point(active) {
                return Ok(step);
            }
            info.comment = args.read().comment.get().to_string();
        }
        // Go `onModifyTableEngineAttribute`: the written attribute is kept
        // for SHOW CREATE TABLE, and `onAlterTableStorageClassSettings`
        // re-resolves the table's and every partition's class when it names
        // one. A recalculation job (74567244061) instead moves the partitions
        // that newly cross an interval selector's time from STANDARD to IA.
        ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE | ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL => {
            let args = tidb_model::get_modify_table_engine_attribute_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let interval_recalculation =
                active.job.type_ == ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL;
            let engine_attribute = args.read().engine_attribute.get().to_string();
            if interval_recalculation {
                tidb_model::parse_engine_attribute_from_string(&engine_attribute)
                    .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?;
                let skipped = if info.engine_attribute != engine_attribute {
                    Some("storage class interval recalculation skipped, engine attribute changed")
                } else if info.mode != tidb_model::TableMode::NORMAL {
                    // SQL cannot change a table in import or restore mode. The
                    // recalculation does not go through SQL, so it leaves such
                    // a table alone: a log restore replays schema changes onto
                    // it at a fixed timestamp, which a newer metadata write
                    // would hide.
                    Some("storage class interval recalculation skipped, table is not in normal mode")
                } else {
                    None
                };
                if let Some(message) = skipped {
                    tidb_ddl_logutil::ddl_logger().info(
                        message,
                        &[
                            tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id)),
                            tidb_log::Field::new("table", tidb_log::Value::Str(info.name.original().to_owned())),
                        ],
                    );
                    return Ok(finish_without_version(active, &info));
                }
                if let Some(step) = revertible_point(active) {
                    return Ok(step);
                }
                // Move only the partitions that newly cross their less_than
                // time from STANDARD to IA, evaluated on the current metadata
                // with the owner's time. Other partitions keep their tiers, so
                // one the rules would move out of IA, for example after the
                // clock moved back, neither moves nor blocks the others.
                let changes = crate::storage_class_interval_recalc::eval_storage_class_interval_changes(
                    &info,
                    tidb_ddl_build::storage_class_interval::storage_class_interval_now(),
                )
                .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
                if changes.to_ia.is_empty() {
                    tidb_ddl_logutil::ddl_logger().info(
                        "storage class interval recalculation skipped, no partition changes",
                        &[
                            tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id)),
                            tidb_log::Field::new("table", tidb_log::Value::Str(info.name.original().to_owned())),
                        ],
                    );
                    return Ok(finish_without_version(active, &info));
                }
                let partitions =
                    crate::storage_class_interval_recalc::apply_storage_class_interval_changes(&info, &changes);
                tidb_ddl_logutil::ddl_logger().info(
                    "storage class interval recalculation moves partitions to IA",
                    &[
                        tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id)),
                        tidb_log::Field::new("table", tidb_log::Value::Str(info.name.original().to_owned())),
                        tidb_log::Field::new("partitions", tidb_log::Value::Str(format!("{partitions:?}"))),
                    ],
                );
            } else {
                let settings =
                    tidb_ddl_build::storage_class::get_storage_class_settings_from_table_info(
                        &engine_attribute,
                    )
                    .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
                // An older SQL node submits a new rule without the admission
                // checks, so the owner repeats them, as the schema read-only
                // check does.
                tidb_ddl_build::storage_class_interval::check_storage_class_less_than_partition_key(
                    &engine_attribute,
                    &info,
                )
                .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
                tidb_ddl_build::storage_class_interval::check_storage_class_interval_compatibility(&engine_attribute)
                    .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
                if let Some(step) = revertible_point(active) {
                    return Ok(step);
                }
                info.engine_attribute = engine_attribute;
                if let Some(settings) = settings {
                    let (tier, transitions) =
                        tidb_ddl_build::storage_class::build_storage_class_for_table(&settings);
                    info.storage_class_tier = tier;
                    info.storage_class_transitions = transitions.into();
                    let has_definitions = info
                        .partition
                        .as_ref()
                        .is_some_and(|partition| !partition.read().definitions.is_empty());
                    if has_definitions {
                        let spec = stored_partition_spec(&info)
                            .map_err(|error| cancel_ddl_job(active, error))?;
                        let (stored, expr) = {
                            let partition = info.partition.as_ref().expect("checked above").read();
                            (partition.definitions.snapshot(), partition.expr.clone())
                        };
                        let definitions = stored.iter().collect::<Vec<_>>();
                        let classes =
                            tidb_ddl_build::storage_class::build_storage_class_for_partitions(
                                &settings,
                                tidb_ddl_build::storage_class::StorageClassPartitionKey {
                                    kind: &spec.kind,
                                    expr: &expr,
                                },
                                &definitions,
                                &tidb_metabuild::Context::new_non_strict_context(),
                            )
                            .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
                        let partition = info.partition.as_ref().expect("checked above").read();
                        for (ordinal, (tier, transitions)) in classes.into_iter().enumerate() {
                            partition.definitions.update(ordinal, |definition| {
                                definition.storage_class_tier = tier;
                                definition.storage_class_transitions = transitions.into();
                            });
                        }
                    }
                }
            }
        }
        // Go `onRebaseAutoID`.
        ActionType::ACTION_REBASE_AUTO_ID | ActionType::ACTION_REBASE_AUTO_RANDOM_BASE => {
            let kind = if active.job.type_ == ActionType::ACTION_REBASE_AUTO_ID {
                AutoIdKind::Increment
            } else {
                AutoIdKind::Random
            };
            let args = tidb_model::get_rebase_auto_id_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (mut new_base, force) = {
                let args = args.read();
                (args.new_base.get(), args.force.get())
            };
            if let Some(step) = revertible_point(active) {
                return Ok(step);
            }
            if !force {
                let adjusted =
                    adjust_new_base_to_next_global_id(txn, kind, schema_id, &info, new_base)?;
                if adjusted != new_base {
                    active.job.warning = Some(GoShared::new(tidb_terror::TerrorError::synthesize(
                        tidb_terror::TerrorClass::Ddl,
                        tidb_terror::TerrorCode::new(isize::from(
                            tidb_mysql::errors::errcode::ErrUnknown as i16,
                        )),
                        cant_reset_auto_increment(new_base, adjusted),
                    )));
                }
                new_base = adjusted;
            }
            match kind {
                AutoIdKind::Increment => info.auto_inc_id = new_base,
                AutoIdKind::Random => info.auto_rand_id = new_base,
            }
            rebase_auto_increment_counter(
                txn,
                kind,
                schema_id,
                &info,
                new_base,
                force,
                &mut counter_writes,
            )
            .map_err(|error| cancel_ddl_job(active, error))?;
        }
        // Go `onTTLInfoChange`.
        ActionType::ACTION_ALTER_TTLINFO => {
            let args = tidb_model::get_alter_ttl_info_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (ttl_info, ttl_enable, schedule) = {
                let args = args.read();
                (
                    args.ttl_info.clone(),
                    args.ttl_enable,
                    args.ttl_cron_job_schedule.clone(),
                )
            };
            let set_ttl_option = |option: &str| {
                let error = tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_SET_TTL_OPTION_FOR_NON_TTL_TABLE
                        .gen_with_stack_by_args(&[option.to_string().into()]),
                );
                DdlPlanError::from_mysql_error(error)
            };
            if let Some(ttl_info) = ttl_info {
                let mut ttl = ttl_info.read().clone();
                if let Some(old) = &info.ttl_info {
                    let old = old.read();
                    if ttl_enable.is_none() {
                        ttl.enable = old.enable;
                    }
                    if schedule.is_none() {
                        ttl.job_interval = old.job_interval.clone();
                    }
                }
                info.ttl_info = Some(GoShared::new(ttl));
            }
            if let Some(enable) = ttl_enable {
                let Some(ttl) = &info.ttl_info else {
                    return Err(set_ttl_option("TTL_ENABLE"));
                };
                ttl.write().enable = enable;
            }
            if let Some(schedule) = schedule {
                let Some(ttl) = &info.ttl_info else {
                    return Err(set_ttl_option("TTL_JOB_INTERVAL"));
                };
                ttl.write().job_interval = schedule;
            }
        }
        // Go `onTTLInfoRemove`.
        ActionType::ACTION_ALTER_TTLREMOVE => info.ttl_info = None,
        ActionType::ACTION_ALTER_INDEX_VISIBILITY => {
            let args = tidb_model::get_alter_index_visibility_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (index, invisible) = {
                let args = args.read();
                (args.index_name.get(), args.invisible.get())
            };
            let mut probe = info.clone_like_go();
            match apply_index_visibility(&mut probe, &schema, &table, index.original(), invisible) {
                Ok(AlterColumnOutcome::Applied) => {
                    // Go `checkAlterIndexVisibility`: an index turning
                    // invisible must not be one a MIN/MAX view needs.
                    if invisible {
                        super::materialized_view::check_base_table_dependent_mview_min_max_index_constraints_in_owner(
                            catalog,
                            active,
                            &info,
                            &probe,
                            index.original(),
                            "ALTER INDEX INVISIBLE",
                        )?;
                    }
                    if let Some(step) =
                        revertible_point_with_table(txn, active, &mut info, false, start_ts)?
                    {
                        return Ok(step);
                    }
                    info = probe;
                    with_check = true;
                }
                // Go `checkAlterIndexVisibility`'s skip: done, nothing written.
                Ok(AlterColumnOutcome::AlreadySatisfied(_)) => {
                    active.job.state = JobState::DONE;
                    return Ok(job_control_step(&active.job));
                }
                Err(error) => return Err(cancel_ddl_job(active, error)),
            }
        }
        ActionType::ACTION_RENAME_INDEX => {
            let args = tidb_model::get_modify_index_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (from, to) = {
                let args = args.read();
                let name = |position: usize| {
                    args.index_args
                        .get(position)
                        .map(|arg| arg.read().index_name.original().to_owned())
                        .unwrap_or_default()
                };
                (name(0), name(1))
            };
            check_rename_index_cache(&info)?;
            let mut probe = info.clone_like_go();
            match apply_rename_index(&mut probe, &schema, &table, &from, &to) {
                Ok(AlterColumnOutcome::Applied) => {
                    if let Some(step) =
                        revertible_point_with_table(txn, active, &mut info, true, start_ts)?
                    {
                        return Ok(step);
                    }
                    info = probe;
                }
                Ok(AlterColumnOutcome::AlreadySatisfied(_)) => {
                    active.job.state = JobState::DONE;
                    return Ok(job_control_step(&active.job));
                }
                Err(error) => return Err(cancel_ddl_job(active, error)),
            }
        }
        ActionType::ACTION_DROP_FOREIGN_KEY => {
            let args = tidb_model::get_drop_foreign_key_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let name = args.read().foreign_key_name.get();
            super::drop_foreign_key(&mut info, name.original())
                .map_err(|error| cancel_ddl_job(active, error))?;
            finished_state = SchemaState::NONE;
        }
        ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE => {
            let args = tidb_model::get_modify_table_charset_and_collate_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (charset, collate, overwrite) = {
                let args = args.read();
                (
                    args.to_charset.get().to_string(),
                    args.to_collate.get().to_string(),
                    args.needs_overwrite_columns.get(),
                )
            };
            // Go's double check, which applies even when nothing changes.
            let mut probe = info.clone_like_go();
            let outcome = apply_table_charset_and_collate(
                catalog, &schema, &table, &mut probe, &charset, &collate, overwrite,
            )
            .map_err(|error| cancel_ddl_job(active, error))?;
            if let Some(step) = revertible_point(active) {
                return Ok(step);
            }
            // Go: preceding DROP sub-jobs have already made their columns
            // non-public in this transaction; the policy check runs before
            // the conversion is written.
            if overwrite {
                let affected: Vec<i64> = info
                    .columns
                    .iter_deref()
                    .filter(|column| {
                        is_column_affected_by_charset_conversion(&column.read(), &charset, &collate)
                    })
                    .map(|column| column.read().id)
                    .collect();
                if !affected.is_empty() {
                    let policies = super::masking_policy::get_masking_policies_by_table_id_from_sys_table(
                        txn, info.id,
                    )
                    .map_err(DdlPlanError::from_mysql_error)?;
                    if policies.iter().any(|policy| affected.contains(&policy.column_id)) {
                        return Err(cancel_ddl_job(
                            active,
                            super::modify_column::unsupported_modify_column(
                                "masked column charset/collation change is forbidden",
                            ),
                        ));
                    }
                }
            }
            info = probe;
            if let AlterColumnOutcome::AlreadySatisfied(_) = outcome {
                info.charset = charset;
                info.collate = collate;
            }
        }
        ActionType::ACTION_SET_DEFAULT_VALUE => {
            let args = tidb_model::get_set_default_value_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let changed = args
                .read()
                .column
                .get()
                .ok_or_else(|| nil_args(active))?
                .read()
                .clone_like_go();
            if let Some(step) = revertible_point_with_table(txn, active, &mut info, true, start_ts)? {
                return Ok(step);
            }
            // Go `updateColumnDefaultValue`: the default fields onto the
            // column as it stands now.
            let Some(old) =
                tidb_model::column::find_column_info(&info.columns, changed.name.lowercase())
                    .filter(|column| column.read().state == SchemaState::PUBLIC)
            else {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(
                        tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                            .gen_with_stack_by_args(&[
                                (changed.name.original().to_owned()).into(),
                                (table.clone()).into(),
                            ]),
                    ),
                ));
            };
            let mut old = old.write();
            old.default_value = changed.default_value.clone();
            old.default_value_bit = changed.default_value_bit.clone();
            old.default_is_expr = changed.default_is_expr;
            let no_default = u64::from(FieldTypeFlags::NO_DEFAULT_VALUE);
            if changed.get_flag() & no_default != 0 {
                old.add_flag(no_default);
            } else {
                old.del_flag(no_default);
            }
            tidb_ddl_build::table_info_build::recheck_column_default_in_reorg_context(&old)
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::Admission(error)))?;
        }
        ActionType::ACTION_SHARD_ROW_ID => {
            let args = tidb_model::get_shard_row_id_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let bits = args.read().shard_row_id_bits.get();
            if bits < info.shard_row_id_bits {
                info.shard_row_id_bits = bits;
            } else {
                verify_no_overflow_shard_bits(txn, schema_id, &info, bits)
                    .map_err(|error| cancel_ddl_job(active, error))?;
                info.shard_row_id_bits = bits;
                info.max_shard_row_id_bits = bits;
            }
        }
        ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE => {
            let args = tidb_model::get_modify_table_auto_id_cache_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            info.auto_id_cache = args.read().new_cache.get();
        }
        // Go `onAlterTablePlacement`.
        ActionType::ACTION_ALTER_TABLE_PLACEMENT => {
            let args = tidb_model::get_alter_table_placement_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let reference = args.read().placement_policy_ref.clone();
            placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &reference)?;
            let old_enables_placement = info.placement_policy_ref.is_some();
            info.placement_policy_ref = reference;
            let policies = load_policies(txn)?;
            match tidb_placement::new_table_bundle(&policies, &info)
                .map_err(|error| cancel_ddl_job(active, placement_error(error)))?
            {
                Some(bundle) => bundles.push(bundle),
                None if old_enables_placement => bundles.push(tidb_placement::new_bundle(info.id)),
                None => {}
            }
        }
        // Go `onAlterTablePartitionPlacement`.
        ActionType::ACTION_ALTER_TABLE_PARTITION_PLACEMENT => {
            let args = tidb_model::get_alter_table_partition_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (partition_id, reference) = {
                let args = args.read();
                (args.partition_id.get(), args.policy_ref_info.get())
            };
            let definitions = info
                .get_partition_info()
                .map(|partition| partition.read().definitions.clone());
            let ordinal = definitions.as_ref().and_then(|definitions| {
                definitions
                    .snapshot()
                    .iter()
                    .position(|definition| definition.id == partition_id)
            });
            let (Some(definitions), Some(ordinal)) = (definitions, ordinal) else {
                return Err(cancel_ddl_job(active, unknown_partition(&info)));
            };
            let mut old_enables_placement = false;
            let mut definition = None;
            definitions.update(ordinal, |def| {
                old_enables_placement = def.placement_policy_ref.is_some();
                def.placement_policy_ref = reference.clone();
                definition = Some(def.clone());
            });
            let definition = definition.expect("the partition was found above");
            placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &reference)?;
            let policies = load_policies(txn)?;
            match tidb_placement::new_partition_bundle(&policies, &definition)
                .map_err(|error| cancel_ddl_job(active, placement_error(error)))?
            {
                Some(bundle) => bundles.push(bundle),
                None if old_enables_placement => {
                    bundles.push(tidb_placement::new_bundle(definition.id))
                }
                None => {}
            }
        }
        // Go `onAlterTableAttributes`.
        ActionType::ACTION_ALTER_TABLE_ATTRIBUTES => {
            let args = tidb_model::get_alter_table_attributes_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let rule = args
                .read()
                .label_rule
                .clone()
                .ok_or_else(|| nil_args(active))?;
            let step = label_rule_step(&rule.read())?;
            label_steps.push(step);
        }
        // Go `onAlterTablePartitionAttributes`.
        ActionType::ACTION_ALTER_TABLE_PARTITION_ATTRIBUTES => {
            let args = tidb_model::get_alter_table_partition_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (partition_id, rule) = {
                let args = args.read();
                (args.partition_id.get(), args.label_rule.get())
            };
            if !partition_of(&info, partition_id) {
                return Err(cancel_ddl_job(active, unknown_partition(&info)));
            }
            let rule = rule.ok_or_else(|| nil_args(active))?;
            let step = label_rule_step(&rule.read())?;
            label_steps.push(step);
        }
        // Go `onAlterTableAffinity`: the new groups first (the job fails when
        // PD refuses); the old level's stay until the job commits.
        ActionType::ACTION_ALTER_TABLE_AFFINITY => {
            let args = tidb_model::get_alter_table_affinity_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let affinity = args
                .read()
                .affinity
                .as_ref()
                .map(|affinity| affinity.read().clone());
            let old_affinity = info.affinity.clone();
            tidb_ddl_build::validate_table_affinity(
                info.temp_table_type != tidb_model::TempTableType::NONE,
                info.get_partition_info().is_some(),
                affinity.as_ref(),
            )
            .map_err(|error| cancel_ddl_job(active, driver_refusal(error)))?;
            info.affinity = affinity.map(GoShared::new);
            // A cancelled job's `deleteAffinityGroupsOfCancelledJob` deletes
            // the groups of a new level, including groups PD created before
            // it failed.
            if info.affinity.is_some() || old_affinity.is_some() {
                crate::ddl_affinity::create_table_affinity_groups_in_pd(txn.keyspace(), &info, &[])
                    .map_err(|error| cancel_ddl_job(active, pd_step_error(None, error)))?;
                if old_affinity.is_none() {
                    // Creation can reuse groups whose deletion failed when
                    // affinity was disabled.
                    let group_ids = crate::ddl_affinity::affinity_policy_group_ids(txn.keyspace(), &info, &[])
                        .map_err(|error| cancel_ddl_job(active, error))?;
                    // Older PD versions without the policy API only support
                    // the default behavior.
                    match crate::ddl_affinity::set_affinity_policy_in_pd(
                        &info,
                        &group_ids,
                        tidb_ast::TABLE_AFFINITY_POLICY_AUTO,
                    ) {
                        Err(error) if !error.is_policy_not_supported() => {
                            return Err(if error.is_retryable() {
                                error.into_step_error()
                            } else {
                                cancel_ddl_job(active, error.into_step_error())
                            });
                        }
                        _ => {}
                    }
                }
            }
            // The groups of the old level stay until the job commits, because
            // a later failure in this step can still cancel the job and keep
            // the old affinity; `cleanup_alter_table_affinity_groups_after_commit`
            // deletes them afterwards.
            args.write().old_affinity = old_affinity;
            old_affinity_args = Some(args);
        }
        // Go `onAlterTableAffinityPolicy`: sets the balance policy of the
        // groups of the table, or of some of its partitions, in PD. Setting
        // it is idempotent, so a retry after an owner change gives the same
        // result; the table metadata stays as it is.
        ActionType::ACTION_ALTER_TABLE_AFFINITY_POLICY => {
            let args = tidb_model::get_alter_table_affinity_policy_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (policy, partition_names) = {
                let args = args.read();
                (args.policy.clone(), args.partition_names.clone())
            };
            // Resolve the groups from the current metadata, which jobs queued
            // before this one, such as TRUNCATE or ALTER TABLE ... AFFINITY,
            // may have changed.
            let group_ids = crate::ddl_affinity::affinity_policy_group_ids(txn.keyspace(), &info, &partition_names)
                .map_err(|error| cancel_ddl_job(active, error))?;
            if let Err(error) = crate::ddl_affinity::set_affinity_policy_in_pd(&info, &group_ids, &policy) {
                return Err(if error.is_retryable() {
                    error.into_step_error()
                } else {
                    cancel_ddl_job(active, error.into_step_error())
                });
            }
        }
        // Go `onAlterTableSetRegionSplitPolicy`.
        ActionType::ACTION_ALTER_TABLE_SET_REGION_SPLIT_POLICY => {
            let args = tidb_model::get_alter_table_set_region_split_policy_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (index_name, policy) = {
                let args = args.read();
                (
                    args.index_name.clone(),
                    args.policy
                        .as_ref()
                        .map(|policy| policy.read().clone())
                        .unwrap_or_default(),
                )
            };
            if !index_name.is_empty() && find_index(&info, &index_name).is_none() {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(
                        tidb_infoschema::infoschema_errors::ERR_KEY_NOT_EXISTS
                            .gen_with_stack_by_args(&[index_name.into(), (table.clone()).into()]),
                    ),
                ));
            }
            tidb_ddl_build::table_info_build::set_region_split_policy(
                &mut info,
                &index_name,
                policy,
            );
            // Go `preSplitAndScatterTable` with the job's scatter scope
            // (`ScatterOff` when unset).
            if let Some(store) = txn.region_store() {
                let scatter_scope = active
                    .job
                    .get_system_var(tidb_vardef::tidb_vars::TIDB_SCATTER_REGION)
                    .map(|scope| scope.to_utf8_lossy_go())
                    .unwrap_or_default();
                crate::pre_split::pre_split_and_scatter(
                    store.as_ref(),
                    &info,
                    &scatter_scope,
                    &tidb_timeutil::system_location().into(),
                    crate::pre_split::SPLIT_REGION_TIMEOUT,
                );
            }
        }
        // Go `onSetTableFlashReplica`.
        ActionType::ACTION_SET_TI_FLASH_REPLICA => {
            let args = tidb_model::get_set_tiflash_replica_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ddl/forceSetTiFlashReplicaSkipColumnarStorageGate",
                |_| args.write().skip_columnar_storage_gate = true,
            );
            let (spec, reset_available, skip_columnar_storage_gate) = {
                let args = args.read();
                (args.tiflash_replica.clone(), args.reset_available, args.skip_columnar_storage_gate)
            };
            if tidb_metadef::is_mem_or_sys_db(&active.job.schema_name.to_string().go_to_lower()) {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_SYS_OR_MEM_TABLE.clone(),
                ));
            }
            // Go `w.checkTiFlashReplicaCount` over a session of `w.sessPool`.
            let session = txn.session();
            let stores = || {
                session
                    .pool
                    .tiflash_store_count()
                    .map_err(|error| error.message.to_string())
            };
            check_tiflash_replica_count(spec.count, &stores)
                .map_err(|error| cancel_ddl_job(active, error))?;
            // Removing the replica, or repairing its placement rules, does not
            // require Columnar Storage.
            if spec.count > 0 && !skip_columnar_storage_gate {
                check_columnar_storage_enabled(&|name| session.pool.get_global_var(name))
                    .map_err(|error| cancel_ddl_job(active, error))?;
            }

            // Go: the PD rules before the table info; a refusal cancels.
            let labels = spec.labels.clone().unwrap_or_default();
            if let Some(partition) = info.get_partition_info() {
                let (definitions, adding) = {
                    let partition = partition.read();
                    (
                        partition.definitions.snapshot(),
                        partition.adding_definitions.snapshot(),
                    )
                };
                configure_tiflash_pd_for_partitions(
                    false,
                    &definitions,
                    spec.count,
                    &labels,
                    info.id,
                )
                .map_err(|error| cancel_ddl_job(active, error))?;
                configure_tiflash_pd_for_partitions(true, &adding, spec.count, &labels, info.id)
                    .map_err(|error| cancel_ddl_job(active, error))?;
            } else {
                configure_tiflash_pd_for_table(info.id, spec.count, &labels)
                    .map_err(|error| cancel_ddl_job(active, error))?;
            }
            if spec.count > 0 {
                let available = !reset_available
                    && info
                        .tiflash_replica
                        .as_ref()
                        .is_some_and(|old| old.read().available);
                let mut replica = tidb_model::table::TiFlashReplicaInfo::default();
                replica.count = spec.count;
                replica.location_labels = spec.labels.unwrap_or_default().into();
                replica.available = available;
                info.tiflash_replica = Some(GoShared::new(replica));
            } else {
                if info.tiflash_replica.is_some() {
                    // Go `infosync.DeleteTiFlashTableSyncProgress`.
                    tidb_domain_infosync::info_syncer::delete_tiflash_table_sync_progress(
                        &info,
                    );
                }
                info.tiflash_replica = None;
            }
        }
        // Go `onUpdateTiFlashReplicaStatus`.
        ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS => {
            let args = tidb_model::get_update_tiflash_replica_status_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let (available, physical_id) = {
                let args = args.read();
                (args.available, args.physical_id)
            };
            let already = info.tiflash_replica.as_ref().is_none_or(|replica| {
                let replica = replica.read();
                if info.id == physical_id {
                    replica.available == available
                } else {
                    replica.is_partition_available(physical_id) == available
                }
            });
            if already {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::Encode(format!(
                        "the replica available status of table {} is already updated",
                        info.name
                    )),
                ));
            }
            let replica = info.tiflash_replica.clone().expect("checked above");
            if info.id == physical_id {
                replica.write().available = available;
            } else if let Some(partition) = info.get_partition_info() {
                let mut replica = replica.write();
                let mut ids: Vec<i64> = replica.available_partition_ids.iter().copied().collect();
                if available {
                    let definitions = partition.read().definitions.snapshot();
                    if definitions
                        .iter()
                        .any(|definition| definition.id == physical_id)
                    {
                        ids.push(physical_id);
                    }
                    replica.available = definitions
                        .iter()
                        .all(|definition| ids.contains(&definition.id));
                } else if let Some(position) = ids.iter().position(|id| *id == physical_id) {
                    ids.remove(position);
                    replica.available = false;
                }
                replica.available_partition_ids = ids.into();
            } else {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::Encode(format!(
                        "unknown physical ID {physical_id} in table {}",
                        info.name.original()
                    )),
                ));
            }
        }
        // Go `onAlterCacheTable` / `onAlterNoCacheTable`: through
        // `TableCacheStatusSwitching`, one version each way.
        ActionType::ACTION_ALTER_CACHE_TABLE | ActionType::ACTION_ALTER_NO_CACHE_TABLE => {
            let cache = active.job.type_ == ActionType::ACTION_ALTER_CACHE_TABLE;
            let (target, from) = if cache {
                (
                    tidb_model::TableCacheStatusType::ENABLE,
                    tidb_model::TableCacheStatusType::DISABLE,
                )
            } else {
                (
                    tidb_model::TableCacheStatusType::DISABLE,
                    tidb_model::TableCacheStatusType::ENABLE,
                )
            };
            if info.table_cache_status_type == target {
                active.job.finish_table_job(
                    JobState::DONE,
                    SchemaState::PUBLIC,
                    0,
                    Some(GoShared::new(info.clone_like_go())),
                );
                return Ok(action_step(job_only_write(active.job.id, Vec::new())));
            }
            if cache {
                if info.temp_table_type != tidb_model::TempTableType::NONE {
                    return Err(alter_temporary_table_cache());
                }
                if info.partition.is_some() {
                    return Err(partition_mode_on_cache_table());
                }
            }
            if info.table_cache_status_type == from {
                info.table_cache_status_type = tidb_model::TableCacheStatusType::SWITCHING;
                check_table_info_or_cancel(active, &mut info)?;
                let write =
                    update_version_and_table_info(txn, active, schema_id, &info, true, start_ts)?;
                return Ok(action_step(write));
            }
            if info.table_cache_status_type != tidb_model::TableCacheStatusType::SWITCHING {
                let status = format!("{:?}", info.table_cache_status_type);
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_STATE.generate(format!(
                        "invalid {} state {status}",
                        if cache {
                            "alter table cache"
                        } else {
                            "alter table no cache"
                        }
                    ))),
                ));
            }
            info.table_cache_status_type = target;
            with_check = true;
        }
        action => unreachable!("{action} is not a one-step ALTER TABLE job"),
    }
    if with_check {
        check_table_info_or_cancel(active, &mut info)?;
    }
    let mut write = update_version_and_table_info(txn, active, schema_id, &info, true, start_ts)?;
    write.mutations.extend(counter_writes);
    write.placement_bundles = bundles;
    write.label_rules = label_steps;
    active.job.finish_table_job(
        JobState::DONE,
        finished_state,
        write.schema_version,
        Some(GoShared::new(info.clone_like_go())),
    );
    if let Some(args) = old_affinity_args {
        active.job.fill_args(Some(args));
    }
    Ok(action_step(write))
}

/// Go `cleanupAlterTableAffinityGroupsAfterCommit`: once an ALTER TABLE ...
/// AFFINITY job has committed as done, the old level's groups go. Best
/// effort: a failure leaves the old groups in PD.
pub(super) fn cleanup_alter_table_affinity_groups_after_commit(
    codec: &dyn tidb_ddl_label::LabelCodec,
    job: &mut tidb_model::Job,
) {
    let new_info = job
        .binlog_info
        .as_ref()
        .and_then(|binlog| binlog.read().table_info.clone())
        .map(|info| info.read().clone_like_go());
    let args = tidb_model::get_alter_table_affinity_args(job);
    let (Some(new_info), Ok(Some(args))) = (new_info, &args) else {
        let error = args.err().map(|error| error.to_string()).unwrap_or_default();
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to get alter table affinity args for post-commit affinity cleanup",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
                tidb_log::Field::new("error", tidb_log::Value::Str(error)),
            ],
        );
        return;
    };
    let Some(old_affinity) = args.read().old_affinity.clone() else {
        return;
    };
    // Groups of an unchanged level are the table's current groups.
    if new_info
        .affinity
        .as_ref()
        .is_some_and(|new| new.read().level == old_affinity.read().level)
    {
        return;
    }
    // ALTER TABLE ... AFFINITY keeps the table id and partitions.
    let old_info = TableInfo {
        id: new_info.id,
        name: new_info.name.clone(),
        affinity: Some(old_affinity),
        partition: new_info.partition.clone(),
        ..TableInfo::default()
    };
    if let Err(error) = crate::ddl_affinity::delete_table_affinity_groups_with_timeout(codec, &old_info, None) {
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to delete old affinity groups from PD",
            &[
                tidb_log::Field::new("error", tidb_log::Value::Str(error)),
                tidb_log::Field::new("tableID", tidb_log::Value::I64(old_info.id)),
            ],
        );
    }
}

/// Go `convertJob2RollbackJob` for these actions.
pub(super) fn convert_job_2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let cancel = match active.job.type_ {
        // `cancelOnlyNotHandledJob(job, model.StateNone)`.
        ActionType::ACTION_ALTER_INDEX_VISIBILITY
        | ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE
        | ActionType::ACTION_SHARD_ROW_ID
        | ActionType::ACTION_MODIFY_TABLE_AUTO_IDCACHE
        | ActionType::ACTION_REBASE_AUTO_ID => active.job.schema_state == SchemaState::NONE,
        // `cancelOnlyNotHandledJob(job, model.StatePublic)`.
        ActionType::ACTION_DROP_FOREIGN_KEY => active.job.schema_state == SchemaState::PUBLIC,
        // `rollingbackRenameIndex`: cancellable while the source is public.
        ActionType::ACTION_RENAME_INDEX => {
            let info = checked_job_table(txn, active, true)?.read().clone_like_go();
            let args = tidb_model::get_modify_index_args(&mut active.job)
                .map_err(|error| args_error(active, error))?
                .ok_or_else(|| nil_args(active))?;
            let from = args
                .read()
                .index_args
                .get(0)
                .map(|arg| arg.read().index_name.original().to_owned())
                .unwrap_or_default();
            find_index(&info, &from).is_some_and(|index| index.read().state == SchemaState::PUBLIC)
        }
        // The default arm: always cancelled.
        _ => true,
    };
    if cancel {
        return Err(cancelled_ddl_job(active));
    }
    active.job.state = JobState::RUNNING;
    Ok(job_control_step(&active.job))
}

/// Go `checkTiFlashReplicaCount`: with TiFlash enabled, a replica count above
/// PD's TiFlash store count (`GetTiFlashStoreCount`) is refused.
///
/// # Errors
///
/// That refusal (Go `errors.Errorf`, 1105), or the store lookup's failure.
pub fn check_tiflash_replica_count(
    replica_count: u64,
    tiflash_stores: &dyn Fn() -> Result<u64, String>,
) -> Result<(), DdlPlanError> {
    if !tidb_config::config_tree::config::get_global_config()
        .cse
        .is_tiflash_enabled()
    {
        return Ok(());
    }
    let store_count = tiflash_stores().map_err(DdlPlanError::plain_refusal)?;
    if replica_count > store_count {
        return Err(DdlPlanError::plain_refusal(format!(
            "the tiflash replica count: {replica_count} should be less than the total tiflash server count: {store_count}"
        )));
    }
    Ok(())
}

/// Go `checkColumnarStorageEnabled`: whether the cluster allows creating
/// TiFlash replicas. `get_global_var` is Go's `ctx.GetDomain().GetGlobalVar`.
/// Only an explicit ON is accepted; a value that cannot be read is refused.
///
/// # Errors
///
/// Go's two refusals.
pub fn check_columnar_storage_enabled(
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    const NAME: &str = tidb_vardef::tidb_vars::TIDB_COLUMNAR_STORAGE_ENABLED;
    if !tidb_config::config_tree::config::get_global_config()
        .cse
        .is_columnar_store_enabled()
    {
        return Ok(());
    }
    let keyspace = tidb_keyspace::get_keyspace_name_by_settings();
    let mut value = get_global_var(NAME);
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledCheckFail", |_| value = None);
    let Some(mut value) = value else {
        tidb_ddl_logutil::ddl_logger()
            .warn("failed to read tidb_columnar_storage_enabled for columnar storage check", &[]);
        return Err(tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_CHECK_FAILED
            .gen_with_stack_by_args(&[keyspace.into()])
            .into());
    };
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockColumnarStorageEnabledValue", |mocked| {
        if let Some(mocked) = mocked.as_string() {
            value = mocked;
        }
    });
    if !tidb_vardef::option_values::tidb_opt_on(&value) {
        tidb_ddl_logutil::ddl_logger().warn(
            "columnar storage gate rejected tidb_columnar_storage_enabled value",
            &[
                tidb_log::Field::new("value", tidb_log::Value::Str(value.clone())),
                tidb_log::Field::new("keyspace", tidb_log::Value::Str(keyspace.clone())),
            ],
        );
        return Err(tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_NOT_ENABLED
            .gen_with_stack_by_args(&[keyspace.into(), value.into()])
            .into());
    }
    Ok(())
}

/// [`check_columnar_storage_enabled`] for a columnar index (Go
/// `wrapColumnarStorageGateForColumnarIndex`).
pub(super) fn check_columnar_storage_enabled_for_index(
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    check_columnar_storage_enabled(get_global_var).map_err(|error| {
        if error.equal(&tidb_dbterror::ERR_TI_FLASH_COLUMNAR_STORAGE_NOT_ENABLED) {
            tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                .gen_with_stack_by_args(&["Columnar Storage is not enabled".into()])
                .into()
        } else {
            error
        }
    })
}

/// Go `checkColumnarStorageEnabledForNewTable`: a table created with a
/// TiFlash replica, its own or its columnar index's.
pub(super) fn check_columnar_storage_enabled_for_new_table(
    info: &TableInfo,
    get_global_var: &dyn Fn(&str) -> Option<String>,
) -> Result<(), DdlPlanError> {
    if !info.tiflash_replica.as_ref().is_some_and(|replica| replica.read().count > 0) {
        return Ok(());
    }
    if info.indices.iter_deref().any(|index| index.read().is_columnar_index()) {
        check_columnar_storage_enabled_for_index(get_global_var)
    } else {
        check_columnar_storage_enabled(get_global_var)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct EmptySnapshot;

    impl tidb_infoschema::cluster_catalog::MetaSnapshot for EmptySnapshot {
        fn get(
            &mut self,
            _: &[u8],
        ) -> Result<Option<Vec<u8>>, tidb_infoschema::cluster_catalog::ClusterCatalogError> {
            Ok(None)
        }

        fn scan_prefix(
            &mut self,
            _: &[u8],
        ) -> Result<
            tidb_infoschema::cluster_catalog::MetaPairs,
            tidb_infoschema::cluster_catalog::ClusterCatalogError,
        > {
            Ok(Vec::new())
        }
    }

    #[test]
    fn alter_table_affinity_policy_refuses_multi_schema_and_invalid_value() {
        let mut snapshot = EmptySnapshot;
        let catalog =
            tidb_infoschema::cluster_catalog::load_executor_info_schema(&mut snapshot).unwrap();
        let schema = "test".to_owned();
        let table = "t".to_owned();
        let job_context = tidb_sessionctx::StmtContext::default();

        let err = match alter_table_affinity_policy(
            &tidb_ddl_label::CodecV1,
            &catalog,
            &schema,
            &table,
            None,
            "fixed",
            &job_context,
            true,
        ) {
            Err(err) => err,
            Ok(_) => panic!("multi_schema AFFINITY_POLICY must fail"),
        };
        assert_eq!(
            err.to_sql_error().to_string(),
            "ERROR 8200 (HY000): Unsupported multi schema change for AFFINITY_POLICY"
        );

        let err = match alter_table_affinity_policy(
            &tidb_ddl_label::CodecV1,
            &catalog,
            &schema,
            &table,
            None,
            "manual",
            &job_context,
            false,
        ) {
            Err(err) => err,
            Ok(_) => panic!("invalid AFFINITY_POLICY value must fail"),
        };
        assert_eq!(
            err.to_sql_error().to_string(),
            "ERROR 8266 (HY000): AFFINITY_POLICY must be 'auto' or 'fixed', got 'manual'"
        );
    }
}

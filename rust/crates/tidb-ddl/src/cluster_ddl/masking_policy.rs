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

//! Masking policies as Go runs them (`pkg/ddl/masking_policy.go`): the
//! session's executor checks the statement and queues a job; the owner's
//! `onCreateMaskingPolicy`, `onAlterMaskingPolicy` and `onDropMaskingPolicy`
//! change `mysql.tidb_masking_policy` through the step's session, and the
//! table, column and schema jobs keep that table's rows in step with what
//! they change.

use tidb_ast::MaskingPolicyRestrictOps;
use tidb_datatype::Datum;
use tidb_model::{ColumnInfo, MaskingPolicyInfo, MaskingPolicyStatus, MaskingPolicyType};
use tidb_sqlescape::SqlArg;
use tidb_terror::MysqlError;

use super::add_index::action_step;
use super::*;

/// Go `executor.createMaskingPolicyWithInfo`: the job before `doDDLJob2`.
pub fn create_masking_policy_with_info(
    policy: &MaskingPolicyInfo,
    replace_on_exist: bool,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    masking_policy_job(
        ActionType::ACTION_CREATE_MASKING_POLICY,
        0,
        policy.db_name.lowercase(),
        policy,
        tidb_model::MaskingPolicyArgs {
            policy: Some(GoShared::new(policy.clone())),
            replace_on_exist,
            ..Default::default()
        },
        context,
    )
}

/// Go `executor.AlterTableMaskingPolicyState`, `ModifyMaskingPolicyExpression`,
/// and `ModifyMaskingPolicyRestrictOn`: the job before `doDDLJob2`.
pub fn alter_masking_policy_with_info(
    policy: &MaskingPolicyInfo,
    policy_id: i64,
    alter_action: tidb_model::MaskingPolicyAlterAction,
    schema_name: &str,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    masking_policy_job(
        ActionType::ACTION_ALTER_MASKING_POLICY,
        policy_id,
        schema_name,
        policy,
        tidb_model::MaskingPolicyArgs {
            policy: Some(GoShared::new(policy.clone())),
            policy_id,
            alter_action,
            ..Default::default()
        },
        context,
    )
}

/// Go `executor.DropMaskingPolicy`: the job before `doDDLJob2`.
pub fn drop_masking_policy(
    policy: &MaskingPolicyInfo,
    context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    masking_policy_job(
        ActionType::ACTION_DROP_MASKING_POLICY,
        policy.id,
        policy.db_name.lowercase(),
        policy,
        tidb_model::MaskingPolicyArgs {
            policy_name: policy.name.clone(),
            policy_id: policy.id,
            ..Default::default()
        },
        context,
    )
}

/// Go `executor`'s shared masking-policy job fields.
fn masking_policy_job(
    action: ActionType,
    schema_id: i64,
    schema_name: &str,
    policy: &MaskingPolicyInfo,
    args: tidb_model::MaskingPolicyArgs,
    job_context: &dyn DdlSessionContext,
) -> crate::JobWrapper {
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.schema_name = schema_name.into();
    job.table_id = policy.table_id;
    job.table_name = policy.table_name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![
        tidb_model::InvolvingSchemaInfo {
            database: schema_name.into(),
            table: policy.table_name.lowercase().to_owned().into(),
            ..tidb_model::InvolvingSchemaInfo::default()
        },
        tidb_model::InvolvingSchemaInfo {
            policy: policy.name.lowercase().to_owned().into(),
            ..tidb_model::InvolvingSchemaInfo::default()
        },
    ]);
    crate::JobWrapper {
        job,
        args: JobArgsValue::MaskingPolicy(Some(GoShared::new(args))),
        id_allocated: true,
    }
}

/// Go `w.sess.Execute` of a masking-policy statement. The job handlers run
/// only on a worker with a session.
fn execute(
    txn: &JobTxn<'_>,
    sql: &str,
    label: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, MysqlError> {
    txn.execute(sql, label, args)
}

/// Go `queryMaskingPoliciesFromSysTable`.
fn query_masking_policies_from_sys_table(
    txn: &JobTxn<'_>,
    condition: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable")
        .is_some()
    {
        return Err(MysqlError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&["mysql".into(), "tidb_masking_policy".into()]),
        ));
    }
    let rows = execute(
        txn,
        &format!("{}{condition}", tidb_meta_masking::select_sql()),
        "query-masking-policy",
        args,
    )?;
    rows.iter()
        .map(|row| masking_policy_from_sys_table_row(row).map_err(MysqlError::unknown))
        .collect()
}

/// Go `getMaskingPolicyByIDFromSysTable`.
fn get_masking_policy_by_id_from_sys_table(
    txn: &JobTxn<'_>,
    policy_id: i64,
) -> Result<Option<MaskingPolicyInfo>, MysqlError> {
    let policies = query_masking_policies_from_sys_table(
        txn,
        " WHERE policy_id = %? ORDER BY policy_id",
        &[SqlArg::Signed(policy_id)],
    )?;
    Ok(policies.into_iter().next())
}

/// Go `getMaskingPoliciesByTableIDFromSysTable`.
fn get_masking_policies_by_table_id_from_sys_table(
    txn: &JobTxn<'_>,
    table_id: i64,
) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
    query_masking_policies_from_sys_table(
        txn,
        " WHERE table_id = %? ORDER BY policy_id",
        &[SqlArg::Signed(table_id)],
    )
}

/// Go `getMaskingPolicyByTableColumnFromSysTable`: the first policy.
pub(super) fn get_masking_policy_by_table_column_from_sys_table(
    txn: &JobTxn<'_>,
    table_id: i64,
    column_id: i64,
) -> Result<Option<MaskingPolicyInfo>, MysqlError> {
    Ok(
        get_masking_policies_by_table_column_from_sys_table(txn, table_id, column_id)?
            .into_iter()
            .next(),
    )
}

/// Go `getMaskingPoliciesByTableColumnFromSysTable`.
fn get_masking_policies_by_table_column_from_sys_table(
    txn: &JobTxn<'_>,
    table_id: i64,
    column_id: i64,
) -> Result<Vec<MaskingPolicyInfo>, MysqlError> {
    query_masking_policies_from_sys_table(
        txn,
        " WHERE table_id = %? AND column_id = %? ORDER BY policy_id",
        &[SqlArg::Signed(table_id), SqlArg::Signed(column_id)],
    )
}

/// Go `validateMaskingPolicyTarget`: the policy's table and column as the
/// latest schema has them, their names taken over.
fn validate_masking_policy_target(
    catalog: &SessionExtendedInfoSchema,
    policy: &mut MaskingPolicyInfo,
) -> Result<(), DdlPlanError> {
    // Go `is.TableByID`.
    let Some(stored) = catalog.table_info_by_id(policy.table_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(&[
                policy.db_name.original().into(),
                policy.table_name.original().into(),
            ]),
        ));
    };
    let table = stored.read();
    let Some(schema) = catalog.schema_by_id(table.db_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[policy.db_name.original().into()]),
        ));
    };
    let schema_name = schema.read().name.clone();
    let Some(column) = table.find_column_by_id(policy.column_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(&[
                policy.column_name.original().into(),
                table.name.original().into(),
            ]),
        ));
    };
    let column = column.read();
    policy.db_name = schema_name.clone();
    policy.table_name = table.name.clone();
    policy.column_name = column.name.clone();
    check_masking_policy_table(&schema_name, &table)?;
    check_masking_policy_column(&column)?;
    Ok(())
}

/// Go `checkMaskingPolicyTable`.
///
/// # Errors
///
/// The table is a view, a sequence, temporary or a system table.
pub fn check_masking_policy_table(
    schema_name: &CiString,
    table: &TableInfo,
) -> Result<(), TerrorError> {
    if table.is_view() || table.is_sequence() {
        return Err(tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack_by_args(&[
            schema_name.original().into(),
            table.name.original().into(),
            "BASE TABLE".into(),
        ]));
    }
    if table.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE
            .gen_with_stack_by_args(&["masking policy".into()]));
    }
    if tidb_filter::is_system_schema(schema_name.lowercase()) {
        return Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
            .gen_with_stack_by_args(&["masking policy on system table".into()]));
    }
    Ok(())
}

/// Go `checkMaskingPolicyColumn`.
///
/// # Errors
///
/// The column is generated or of a type a policy cannot mask.
pub fn check_masking_policy_column(column: &ColumnInfo) -> Result<(), TerrorError> {
    if column.is_generated() {
        return Err(tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN
            .gen_with_stack_by_args(&["masking policy on generated column".into()]));
    }
    if !is_masking_policy_supported_type(column.field_type.code()) {
        return Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
            .gen_with_stack_by_args(&["masking policy on unsupported column type".into()]));
    }
    Ok(())
}

/// Go `isMaskingPolicySupportedType`.
#[must_use]
pub fn is_masking_policy_supported_type(tp: FieldTypeCode) -> bool {
    tp.is_type_char()
        || tp.is_type_varchar()
        || tp.is_type_blob()
        || tp.is_type_numeric()
        || tp.is_type_time()
        || matches!(tp, FieldTypeCode::Duration | FieldTypeCode::Year)
}

/// Go `insertMaskingPolicyIntoSysTable`: the row, and the id it drew.
fn insert_masking_policy_into_sys_table(
    txn: &JobTxn<'_>,
    policy: &mut MaskingPolicyInfo,
) -> Result<(), MysqlError> {
    // Go: the internal SQL can flush earlier step writes; any later error
    // discards the whole step.
    const INSERT_SQL: &str = "INSERT INTO mysql.tidb_masking_policy \
        (policy_name, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by) \
        VALUES (%?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?)";
    let status = policy.status.to_string();
    let restrict_on = tidb_meta_masking::restrict_ops_to_string(policy.restrict_ops);
    execute(
        txn,
        INSERT_SQL,
        "create-masking-policy",
        &[
            SqlArg::from(policy.name.original()),
            SqlArg::from(policy.db_name.original()),
            SqlArg::from(policy.table_name.original()),
            SqlArg::Signed(policy.table_id),
            SqlArg::from(policy.column_name.original()),
            SqlArg::Signed(policy.column_id),
            SqlArg::from(policy.expression.as_str()),
            SqlArg::from(status.as_str()),
            SqlArg::from(policy.masking_type.as_str()),
            SqlArg::from(restrict_on.as_str()),
            SqlArg::Time(Some(policy.created_at.naive_local())),
            SqlArg::Time(Some(policy.updated_at.naive_local())),
            SqlArg::from(policy.created_by.as_str()),
        ],
    )?;
    let rows = execute(
        txn,
        "SELECT LAST_INSERT_ID()",
        "last-insert-id-masking-policy",
        &[],
    )?;
    if rows.len() != 1 {
        return Err(MysqlError::unknown(format!(
            "unexpected last insert id row count: {}",
            rows.len()
        )));
    }
    policy.id = datum_int(&rows[0][0]);
    Ok(())
}

/// Go `updateMaskingPolicyInSysTable`.
fn update_masking_policy_in_sys_table(
    txn: &JobTxn<'_>,
    policy: &MaskingPolicyInfo,
) -> Result<(), MysqlError> {
    // Go: the internal SQL can flush earlier step writes; any later error
    // discards the whole step.
    mock_masking_policy_update_error()?;
    const UPDATE_SQL: &str = "UPDATE mysql.tidb_masking_policy \
        SET policy_name = %?, db_name = %?, table_name = %?, table_id = %?, column_name = %?, column_id = %?, \
        expression = %?, status = %?, masking_type = %?, restrict_on = %?, updated_at = %? \
        WHERE policy_id = %?";
    let status = policy.status.to_string();
    let restrict_on = tidb_meta_masking::restrict_ops_to_string(policy.restrict_ops);
    execute(
        txn,
        UPDATE_SQL,
        "update-masking-policy",
        &[
            SqlArg::from(policy.name.original()),
            SqlArg::from(policy.db_name.original()),
            SqlArg::from(policy.table_name.original()),
            SqlArg::Signed(policy.table_id),
            SqlArg::from(policy.column_name.original()),
            SqlArg::Signed(policy.column_id),
            SqlArg::from(policy.expression.as_str()),
            SqlArg::from(status.as_str()),
            SqlArg::from(policy.masking_type.as_str()),
            SqlArg::from(restrict_on.as_str()),
            SqlArg::Time(Some(policy.updated_at.naive_local())),
            SqlArg::Signed(policy.id),
        ],
    )?;
    Ok(())
}

/// Go `deleteMaskingPolicyFromSysTable`.
fn delete_masking_policy_from_sys_table(
    txn: &JobTxn<'_>,
    policy_id: i64,
) -> Result<(), MysqlError> {
    // Go: the internal SQL can flush earlier step writes; any later error
    // discards the whole step.
    execute(
        txn,
        "DELETE FROM mysql.tidb_masking_policy WHERE policy_id = %?",
        "drop-masking-policy",
        &[SqlArg::Signed(policy_id)],
    )?;
    Ok(())
}

/// Go `mockMaskingPolicyUpdateError`.
fn mock_masking_policy_update_error() -> Result<(), MysqlError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockMaskingPolicyUpdateError")
        .is_some_and(|value| value.bool())
    {
        return Err(MysqlError::unknown("mock masking policy update error"));
    }
    Ok(())
}

/// Go `dropMaskingPoliciesOnTable`.
pub(super) fn drop_masking_policies_on_table(
    txn: &JobTxn<'_>,
    table_id: i64,
) -> Result<(), DdlPlanError> {
    let policies = get_masking_policies_by_table_id_from_sys_table(txn, table_id)
        .map_err(DdlPlanError::from_mysql_error)?;
    for policy in policies {
        delete_masking_policy_from_sys_table(txn, policy.id)
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `restoreMaskingPoliciesForRecoveredTable`: the policies DROP removed,
/// read at the recover snapshot on a separate session, written back bound
/// to the recovered table.
pub(super) fn restore_masking_policies_for_recovered_table(
    txn: &mut JobTxn<'_>,
    info: &tidb_model::RecoverTableInfo,
    read_at_snapshot: &dyn Fn(&str, &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>, MysqlError>,
) -> Result<(), DdlPlanError> {
    let table = info
        .table_info
        .as_ref()
        .expect("checked by onRecoverTable")
        .read()
        .clone_like_go();
    let query = format!(
        "{} WHERE table_id = %? ORDER BY policy_id",
        tidb_meta_masking::select_sql()
    );
    let rows = match read_at_snapshot(&query, &[SqlArg::Signed(table.id)]) {
        Ok(rows) => rows,
        // A table dropped before masking was introduced has no policy table
        // in its snapshot. Other failures must prevent an unprotected
        // recovery.
        Err(error)
            if error.identity
                == Some(tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.identity()) =>
        {
            return Ok(());
        }
        Err(error) => return Err(DdlPlanError::from_mysql_error(error)),
    };
    let db = {
        let meta = txn.meta();
        let db = meta.database(info.schema_id);
        db.map_err(|error| crate::job_txn::job_meta_error(&meta, error))?
    }
    .ok_or_else(|| {
        DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[info.schema_id.to_string().into()]),
        )
    })?;
    for row in rows {
        let mut policy = tidb_meta_masking::decode_masking_policy_row(&row)
            .map_err(DdlPlanError::plain_refusal)?;
        let Some(column) = table.find_column_by_id(policy.column_id) else {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(
                    &[
                        policy.column_name.original().into(),
                        table.name.original().into(),
                    ],
                ),
            ));
        };
        policy.db_name = db.name.clone();
        policy.table_name = table.name.clone();
        policy.column_name = column.read().name.clone();
        policy.expression = normalize_masking_policy_expr_column_names(&policy.expression)
            .map_err(DdlPlanError::plain_refusal)?;
        insert_masking_policy_into_sys_table(txn, &mut policy)
            .map_err(DdlPlanError::from_mysql_error)?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockRestoreMaskingPolicyError")
            .is_some()
        {
            return Err(DdlPlanError::from_mysql_error(MysqlError::unknown(
                "mock masking policy recovery error",
            )));
        }
    }
    Ok(())
}

/// Go `dropMaskingPoliciesByDBName`: one statement over the db_name
/// column; a missing policy table has no rows to delete.
pub(super) fn drop_masking_policies_by_db_name(
    txn: &JobTxn<'_>,
    db_name: &str,
) -> Result<(), MysqlError> {
    // Go: the internal SQL can flush earlier step writes; any later error
    // discards the whole step.
    match txn.execute(
        "DELETE FROM mysql.tidb_masking_policy WHERE LOWER(db_name) = %?",
        "drop-masking-policies-by-db",
        &[SqlArg::from(db_name.to_lowercase().as_str())],
    ) {
        Err(error)
            if error.identity
                == Some(tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.identity()) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
        Ok(_) => Ok(()),
    }
}

/// Go `updateMaskingPolicyTableID`: TRUNCATE, repartitioning and EXCHANGE
/// PARTITION replace the table ID; column IDs stay, so policies keep their
/// column binding.
pub(super) fn update_masking_policy_table_id(
    txn: &JobTxn<'_>,
    old_table_id: i64,
    new_table_id: i64,
) -> Result<(), DdlPlanError> {
    let policies = get_masking_policies_by_table_id_from_sys_table(txn, old_table_id)
        .map_err(DdlPlanError::from_mysql_error)?;
    const UPDATE_SQL: &str = "UPDATE mysql.tidb_masking_policy \
        SET table_id = %?, updated_at = %? \
        WHERE policy_id = %?";
    let now = chrono::Utc::now().naive_utc();
    for policy in policies {
        mock_masking_policy_update_error().map_err(DdlPlanError::from_mysql_error)?;
        execute(
            txn,
            UPDATE_SQL,
            "update-masking-policy-table-id",
            &[
                SqlArg::Signed(new_table_id),
                SqlArg::Time(Some(now)),
                SqlArg::Signed(policy.id),
            ],
        )
        .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `dropMaskingPoliciesOnColumn`.
pub(super) fn drop_masking_policies_on_column(
    txn: &JobTxn<'_>,
    table_id: i64,
    column_id: i64,
) -> Result<(), DdlPlanError> {
    let policies = get_masking_policies_by_table_column_from_sys_table(txn, table_id, column_id)
        .map_err(DdlPlanError::from_mysql_error)?;
    for policy in policies {
        delete_masking_policy_from_sys_table(txn, policy.id)
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `updateMaskingPolicyNamesAfterRename`: the new names, and the
/// expression without qualifiers so it keeps binding the column.
pub(super) fn update_masking_policy_names_after_rename(
    txn: &JobTxn<'_>,
    table_id: i64,
    new_db_name: &CiString,
    new_table_name: &CiString,
) -> Result<(), DdlPlanError> {
    let policies = get_masking_policies_by_table_id_from_sys_table(txn, table_id)
        .map_err(DdlPlanError::from_mysql_error)?;
    for policy in policies {
        if policy.db_name.original() == new_db_name.original()
            && policy.table_name.original() == new_table_name.original()
        {
            continue;
        }
        let mut new_policy = policy.clone();
        new_policy.db_name = new_db_name.clone();
        new_policy.table_name = new_table_name.clone();
        new_policy.updated_at = chrono::Utc::now().fixed_offset();
        new_policy.expression = normalize_masking_policy_expr_column_names(&policy.expression)
            .map_err(DdlPlanError::plain_refusal)?;
        update_masking_policy_names_in_sys_table(txn, &new_policy)
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `updateMaskingPolicyNamesInSysTable`: names and the normalized
/// expression.
fn update_masking_policy_names_in_sys_table(
    txn: &JobTxn<'_>,
    policy: &MaskingPolicyInfo,
) -> Result<(), MysqlError> {
    mock_masking_policy_update_error()?;
    const UPDATE_SQL: &str = "UPDATE mysql.tidb_masking_policy \
        SET db_name = %?, table_name = %?, expression = %?, updated_at = %? \
        WHERE policy_id = %?";
    execute(
        txn,
        UPDATE_SQL,
        "update-masking-policy-names",
        &[
            SqlArg::from(policy.db_name.original()),
            SqlArg::from(policy.table_name.original()),
            SqlArg::from(policy.expression.as_str()),
            SqlArg::Time(Some(policy.updated_at.naive_local())),
            SqlArg::Signed(policy.id),
        ],
    )?;
    Ok(())
}

/// Go `syncMaskingPolicyForModifiedColumn`: the policy on a modified column
/// follows its new id and name, and refuses a type it cannot mask.
pub(super) fn sync_masking_policy_for_modified_column(
    txn: &JobTxn<'_>,
    table: &TableInfo,
    old_col: &ColumnInfo,
    new_col: &ColumnInfo,
) -> Result<(), DdlPlanError> {
    let policies = get_masking_policies_by_table_id_from_sys_table(txn, table.id)
        .map_err(DdlPlanError::from_mysql_error)?;
    for policy in policies {
        if policy.table_id != table.id {
            continue;
        }
        if policy.column_id != old_col.id
            && policy.column_name.lowercase() != old_col.name.lowercase()
            && policy.column_name.lowercase() != new_col.name.lowercase()
        {
            continue;
        }

        // Reject type changes that are unsupported by masking policy.
        check_masking_policy_column(new_col)?;

        let mut new_policy = policy.clone();
        new_policy.table_name = table.name.clone();
        new_policy.column_id = new_col.id;
        new_policy.column_name = new_col.name.clone();
        if policy.column_name.lowercase() != new_col.name.lowercase() {
            new_policy.expression = rewrite_masking_policy_expr_column_name(
                &policy.expression,
                &policy.column_name,
                &new_col.name,
            )
            .map_err(DdlPlanError::plain_refusal)?;
        }
        new_policy.updated_at = chrono::Utc::now().fixed_offset();
        update_masking_policy_in_sys_table(txn, &new_policy)
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    Ok(())
}

/// Go `renameMaskingExprVisitor`.
struct RenameMaskingExprVisitor<'a> {
    old_col: &'a CiString,
    new_col: &'a CiString,
}

impl tidb_ast::Visitor for RenameMaskingExprVisitor<'_> {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        let path = match node.downcast_mut::<tidb_ast::Expr>() {
            Some(tidb_ast::Expr::Column(path)) => Some(path),
            // Go master 2c63032501: "DefaultExpr does not visit its column
            // name."
            Some(tidb_ast::Expr::Default(Some(path))) => Some(path),
            _ => None,
        };
        if let Some(name) = path.and_then(|path| path.last_mut()) {
            if name.to_lowercase() == self.old_col.lowercase() {
                *name = self.new_col.original().to_owned();
            }
        }
        false
    }

    fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
        true
    }
}

/// Go's `parser.New().ParseOneStmt("SELECT "+expr)` and its one field:
/// a stored policy expression as an AST.
fn parse_masking_policy_expr(expr: &str) -> Result<tidb_ast::Expr, String> {
    let stmt = tidb_parser::parse(&format!("SELECT {expr}")).map_err(|error| error.message)?;
    let invalid = || "invalid masking policy expression".to_owned();
    let tidb_ast::Stmt::Query(query) = stmt else {
        return Err(invalid());
    };
    let tidb_ast::QueryStmt::Select(select) = &*query else {
        return Err(invalid());
    };
    let [tidb_ast::SelectField::Expr { expr, .. }] = select.fields.fields() else {
        return Err(invalid());
    };
    Ok(expr.clone())
}

/// Go `normalizeMaskingExprVisitor`: only the bound column may be
/// referenced, and dropping its qualifiers keeps that binding across a table
/// rename, a move to another database included.
struct NormalizeMaskingExprVisitor;

impl tidb_ast::Visitor for NormalizeMaskingExprVisitor {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        if let Some(tidb_ast::Expr::Column(path)) = node.downcast_mut::<tidb_ast::Expr>() {
            if path.len() > 1 {
                path.drain(..path.len() - 1);
            }
        }
        false
    }

    fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
        true
    }
}

/// Go `normalizeMaskingPolicyExprColumnNames`.
///
/// # Errors
///
/// The stored expression does not parse as one expression.
pub fn normalize_masking_policy_expr_column_names(expr: &str) -> Result<String, String> {
    let mut expr = parse_masking_policy_expr(expr)?;
    if !tidb_ast::Visitable::accept(&mut expr, &mut NormalizeMaskingExprVisitor) {
        return Err("failed to normalize masking policy expression".to_owned());
    }
    Ok(expr.restore())
}

/// Go `rewriteMaskingPolicyExprColumnName`.
///
/// # Errors
///
/// The stored expression does not parse as one expression.
pub fn rewrite_masking_policy_expr_column_name(
    expr: &str,
    old_col: &CiString,
    new_col: &CiString,
) -> Result<String, String> {
    if old_col.lowercase() == new_col.lowercase() {
        return Ok(expr.to_owned());
    }
    let mut expr = parse_masking_policy_expr(expr)?;
    let mut visitor = RenameMaskingExprVisitor { old_col, new_col };
    if !tidb_ast::Visitable::accept(&mut expr, &mut visitor) {
        return Err("failed to rewrite masking policy expression".to_owned());
    }
    Ok(expr.restore())
}

fn datum_int(datum: &Datum) -> i64 {
    match datum {
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        _ => 0,
    }
}

/// Go `maskingPolicyFromSysTableRow`.
///
/// # Errors
///
/// A status, restrict option or time the row cannot hold.
pub fn masking_policy_from_sys_table_row(row: &[Datum]) -> Result<MaskingPolicyInfo, String> {
    tidb_meta_masking::decode_masking_policy_row(row)
}

/// The job's args, as each handler's `model.GetMaskingPolicyArgs` reads
/// them.
fn masking_policy_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<tidb_model::MaskingPolicyArgs, DdlPlanError> {
    let args = tidb_model::get_masking_policy_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("masking policy job has nil args".to_owned()),
            )
        })?;
    let args = args.read().clone();
    Ok(args)
}

/// The policy the create and alter jobs carry.
fn policy_of_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &tidb_model::MaskingPolicyArgs,
) -> Result<MaskingPolicyInfo, DdlPlanError> {
    match &args.policy {
        Some(policy) => Ok(policy.read().clone()),
        None => Err(cancel_ddl_job(
            active,
            DdlPlanError::plain_refusal("masking policy args missing policy info"),
        )),
    }
}

/// The tail of each handler: `updateSchemaVersion` and `FinishDBJob`.
fn finish_masking_policy_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    finished_state: SchemaState,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let meta = txn.meta();
    let action_type = active.job.type_;
    let schema_id = active.job.schema_id;
    let table_id = active.job.table_id;
    let (schema_version, diff) = update_schema_version(
        &meta,
        active,
        SchemaDiff {
            action_type,
            schema_id,
            table_id,
            ..SchemaDiff::default()
        },
    )?;
    active
        .job
        .finish_db_job(JobState::DONE, finished_state, schema_version, None);
    let mut write = job_only_write(active.job.id, Vec::new());
    write.schema_version = schema_version;
    write.diff = diff;
    Ok(action_step(write))
}

/// Go `onCreateMaskingPolicy`.
pub(super) fn on_create_masking_policy(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = masking_policy_args(active)?;
    let mut policy_info = policy_of_args(active, &args)?;
    policy_info.state = SchemaState::NONE;
    let submitted_column = policy_info.column_name.clone();

    // Resolve the target on a copy: the policy is the job's args, which the
    // reschedule step persists, and the next run needs the submitted column
    // name to bind the expression to a renamed column.
    let mut target = policy_info.clone();
    validate_masking_policy_target(catalog, &mut target)
        .map_err(|error| cancel_ddl_job(active, error))?;
    if reschedule_masking_policy_job_for_target(&mut active.job, &target) {
        return finish_rescheduled_step(txn, active);
    }
    policy_info.db_name = target.db_name;
    policy_info.table_name = target.table_name;
    policy_info.column_name = target.column_name;
    // A rename may finish between submitter validation and worker execution.
    // Rebind and validate the expression against the refreshed column.
    let rebound = rewrite_masking_policy_expr_column_name(
        &policy_info.expression,
        &submitted_column,
        &policy_info.column_name,
    )
    .and_then(|expr| normalize_masking_policy_expr_column_names(&expr))
    .map_err(DdlPlanError::plain_refusal)
    .and_then(|expr| {
        validate_masking_policy_expression_of_job(catalog, &policy_info, &expr)?;
        Ok(expr)
    });
    policy_info.expression = rebound.map_err(|error| cancel_ddl_job(active, error))?;
    rebind_masking_policy_job(&mut active.job, &policy_info, &submitted_column);

    let existing = get_masking_policies_by_table_id_from_sys_table(txn, policy_info.table_id)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    for policy in &existing {
        if policy.name.lowercase() != policy_info.name.lowercase() {
            continue;
        }
        // Go wraps `meta.ErrMaskingPolicyExists` with a message the job's
        // error (`toTError` of its cause) does not keep.
        if policy.column_id != policy_info.column_id || !args.replace_on_exist {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_meta::meta_errors::ERR_MASKING_POLICY_EXISTS.gen_with_stack_by_args(&[]),
                ),
            ));
        }
        let mut replace_policy = policy.clone();
        // Keep persisted names/IDs synced if the table or column was
        // renamed after the policy was created.
        replace_policy.db_name = policy_info.db_name;
        replace_policy.table_name = policy_info.table_name;
        replace_policy.table_id = policy_info.table_id;
        replace_policy.column_name = policy_info.column_name;
        replace_policy.column_id = policy_info.column_id;
        replace_policy.expression = policy_info.expression;
        replace_policy.status = policy_info.status;
        replace_policy.masking_type = policy_info.masking_type;
        replace_policy.restrict_ops = policy_info.restrict_ops;
        replace_policy.updated_at = policy_info.updated_at;
        update_masking_policy_in_sys_table(txn, &replace_policy)
            .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
        active.job.schema_id = replace_policy.id;
        return finish_masking_policy_job(txn, active, SchemaState::PUBLIC);
    }

    match policy_info.state {
        SchemaState::NONE => {
            policy_info.state = SchemaState::PUBLIC;
            insert_masking_policy_into_sys_table(txn, &mut policy_info)
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
            active.job.schema_id = policy_info.id;
            finish_masking_policy_job(txn, active, SchemaState::PUBLIC)
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("masking policy"),
                FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
            ]),
        )),
    }
}

/// Go `validateMaskingPolicyExpression` on the worker, against the latest
/// schema's table and the policy's column.
fn validate_masking_policy_expression_of_job(
    catalog: &SessionExtendedInfoSchema,
    policy: &MaskingPolicyInfo,
    expression: &str,
) -> Result<(), DdlPlanError> {
    let Some(stored) = catalog.table_info_by_id(policy.table_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(&[
                policy.db_name.original().into(),
                policy.table_name.original().into(),
            ]),
        ));
    };
    let table = stored.read().clone_like_go();
    let Some(column) = table.find_column_by_id(policy.column_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS.gen_with_stack_by_args(&[
                policy.column_name.original().into(),
                table.name.original().into(),
            ]),
        ));
    };
    let column = column.read().clone_like_go();
    let expr = parse_masking_policy_expr(expression).map_err(DdlPlanError::plain_refusal)?;
    crate::worker::executor_masking::validate_masking_policy_expression(
        &table,
        &column,
        &expr,
        tidb_datatype::SessionTimeZone::default(),
        policy.db_name.lowercase(),
    )
    .map_err(DdlPlanError::from_mysql_error)
}

/// A step that only committed the job's new dependency (Go's
/// `return ver, nil` after `rescheduleMaskingPolicyJobForTarget`).
fn finish_rescheduled_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let _ = txn;
    Ok(action_step(job_only_write(active.job.id, Vec::new())))
}

/// Go `onAlterMaskingPolicy`.
pub(super) fn on_alter_masking_policy(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = masking_policy_args(active)?;
    let altered = policy_of_args(active, &args)?;

    let old_policy = get_masking_policy_by_id_from_sys_table(txn, args.policy_id)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    let Some(mut old_policy) = old_policy else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_meta::meta_errors::ERR_MASKING_POLICY_NOT_EXISTS
                    .gen_with_stack_by_args(&[altered.name.original().into()]),
            ),
        ));
    };
    validate_masking_policy_target(catalog, &mut old_policy)
        .map_err(|error| cancel_ddl_job(active, error))?;
    if reschedule_masking_policy_job_for_target(&mut active.job, &old_policy) {
        return finish_rescheduled_step(txn, active);
    }

    let mut new_policy = old_policy;
    let mut submitted_column = new_policy.column_name.clone();
    use tidb_model::MaskingPolicyAlterAction as Action;
    match args.alter_action {
        Action::ENABLE | Action::DISABLE => new_policy.status = altered.status,
        Action::EXPRESSION => {
            new_policy.expression = altered.expression.clone();
            new_policy.masking_type = altered.masking_type.clone();
        }
        Action::RESTRICT_ON => new_policy.restrict_ops = altered.restrict_ops,
        // Jobs written before AlterAction was introduced carry a full
        // replacement.
        _ => {
            new_policy.expression = altered.expression.clone();
            new_policy.status = altered.status;
            new_policy.masking_type = altered.masking_type.clone();
            new_policy.restrict_ops = altered.restrict_ops;
        }
    }
    if !matches!(
        args.alter_action,
        Action::ENABLE | Action::DISABLE | Action::RESTRICT_ON
    ) {
        // A rename can finish after the submitter validated this
        // expression. Bind its column reference to the current name before
        // validating again.
        submitted_column = altered.column_name.clone();
        if submitted_column.lowercase() != new_policy.column_name.lowercase() {
            new_policy.expression = rewrite_masking_policy_expr_column_name(
                &new_policy.expression,
                &altered.column_name,
                &new_policy.column_name,
            )
            .map_err(|error| cancel_ddl_job(active, DdlPlanError::plain_refusal(error)))?;
        }
        validate_masking_policy_expression_of_job(catalog, &new_policy, &new_policy.expression)
            .map_err(|error| cancel_ddl_job(active, error))?;
    }
    rebind_masking_policy_job(&mut active.job, &new_policy, &submitted_column);
    new_policy.updated_at = altered.updated_at;
    update_masking_policy_in_sys_table(txn, &new_policy)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    finish_masking_policy_job(txn, active, SchemaState::PUBLIC)
}

/// Go `onDropMaskingPolicy`.
pub(super) fn on_drop_masking_policy(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = masking_policy_args(active)?;

    let policy = get_masking_policy_by_id_from_sys_table(txn, args.policy_id)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    let Some(mut policy) = policy else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_meta::meta_errors::ERR_MASKING_POLICY_NOT_EXISTS
                    .gen_with_stack_by_args(&[args.policy_name.original().into()]),
            ),
        ));
    };
    // A table rename keeps the names of its policies in the system table in
    // step.
    if reschedule_masking_policy_job_for_target(&mut active.job, &policy) {
        return finish_rescheduled_step(txn, active);
    }
    policy.state = SchemaState::NONE;
    let column = policy.column_name.clone();
    rebind_masking_policy_job(&mut active.job, &policy, &column);
    delete_masking_policy_from_sys_table(txn, policy.id)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    finish_masking_policy_job(txn, active, SchemaState::NONE)
}

/// Go `rescheduleMaskingPolicyJobForTarget`: make the job depend on the
/// table the policy is bound to now. The scheduler serializes a job only
/// with DDL involving the same names, under the names it was submitted
/// with; a table renamed since can be the target of other DDL (TRUNCATE)
/// running alongside, which would miss the policy written here. If the
/// names differ, replace them and return true: the caller writes nothing,
/// the step commits the new dependency and the scheduler delivers the job
/// again once DDL involving the new names finishes.
fn reschedule_masking_policy_job_for_target(
    job: &mut tidb_model::Job,
    policy: &MaskingPolicyInfo,
) -> bool {
    let mut involving = job.get_involving_schema_info().snapshot();
    for index in 0..involving.len() {
        let info = &involving[index];
        if info.table.is_empty() {
            // The entry of the policy name.
            continue;
        }
        if info.database == policy.db_name.lowercase()
            && info.table == policy.table_name.lowercase()
        {
            return false;
        }
        let (old_db, old_table) = (info.database.to_string(), info.table.to_string());
        involving[index].database = policy.db_name.lowercase().into();
        involving[index].table = policy.table_name.lowercase().into();
        job.involving_schema_info = GoSharedSlice::from_vec(involving);
        tidb_ddl_logutil::ddl_logger().info(
            "masking policy target was renamed, reschedule the job on the new name",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
                tidb_log::Field::new("oldDB", tidb_log::Value::Str(old_db)),
                tidb_log::Field::new("oldTable", tidb_log::Value::Str(old_table)),
                tidb_log::Field::new(
                    "newDB",
                    tidb_log::Value::Str(policy.db_name.lowercase().to_owned()),
                ),
                tidb_log::Field::new(
                    "newTable",
                    tidb_log::Value::Str(policy.table_name.lowercase().to_owned()),
                ),
            ],
        );
        return true;
    }
    false
}

/// Go `rebindMaskingPolicyJob`: the job's query, schema and table names as
/// the worker bound them. A table or column renamed after submission no
/// longer exists under the submitted name, and DDL history records the
/// statement as it took effect.
fn rebind_masking_policy_job(
    job: &mut tidb_model::Job,
    policy: &MaskingPolicyInfo,
    submitted_column: &CiString,
) {
    if job.schema_name == policy.db_name.lowercase()
        && job.table_name == policy.table_name.lowercase()
        && submitted_column.lowercase() == policy.column_name.lowercase()
    {
        return;
    }
    job.schema_name = policy.db_name.lowercase().into();
    job.table_name = policy.table_name.lowercase().into();
    if job.query.is_empty() {
        return;
    }
    match build_rebound_masking_policy_query(job, policy) {
        Ok(query) => job.query = query.into(),
        // Do not log the query text: it can carry literals.
        Err(_) => tidb_ddl_logutil::ddl_logger().warn(
            "failed to rewrite masking policy job query",
            &[tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id))],
        ),
    }
}

/// Go `buildReboundMaskingPolicyQuery`.
fn build_rebound_masking_policy_query(
    job: &tidb_model::Job,
    policy: &MaskingPolicyInfo,
) -> Result<String, String> {
    let mut stmt = tidb_parser::parse_with_sql_mode_and_connection(
        &job.query.to_string(),
        tidb_sessionctx::scanner_sql_mode(tidb_mysql::consts::SqlMode(job.sql_mode)),
        &job.charset.to_string(),
        &job.collate.to_string(),
    )
    .map_err(|error| error.message)?;
    let expr = parse_masking_policy_expr(&policy.expression)?;
    let unexpected = || "unexpected masking policy statement".to_owned();
    let tidb_ast::Stmt::Ddl(ddl) = &mut stmt else {
        return Err(unexpected());
    };
    let table = vec![
        policy.db_name.original().to_owned(),
        policy.table_name.original().to_owned(),
    ];
    match &mut **ddl {
        tidb_ast::DdlStmt::CreateMaskingPolicy(create) => {
            create.table = table;
            create.column = policy.column_name.original().to_owned();
            create.expr = expr;
        }
        tidb_ast::DdlStmt::AlterTable(alter) => {
            let [tidb_ast::AlterTableAction::MaskingPolicy(action)] = alter.actions.as_mut_slice()
            else {
                return Err(unexpected());
            };
            alter.name = table;
            match &mut **action {
                tidb_ast::AlterMaskingPolicyAction::Add {
                    column,
                    expr: spec_expr,
                    ..
                } => {
                    *column = policy.column_name.original().to_owned();
                    *spec_expr = expr;
                }
                tidb_ast::AlterMaskingPolicyAction::ModifyExpression {
                    expr: spec_expr, ..
                } => {
                    *spec_expr = expr;
                }
                _ => {}
            }
        }
        _ => return Err(unexpected()),
    }
    Ok(stmt.restore())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct EmptySnapshot;

    impl tidb_infoschema::cluster_catalog::MetaSnapshot for EmptySnapshot {
        fn get(
            &mut self,
            _key: &[u8],
        ) -> Result<Option<Vec<u8>>, tidb_infoschema::cluster_catalog::ClusterCatalogError>
        {
            Ok(None)
        }

        fn scan_prefix(
            &mut self,
            _prefix: &[u8],
        ) -> Result<
            tidb_infoschema::cluster_catalog::MetaPairs,
            tidb_infoschema::cluster_catalog::ClusterCatalogError,
        > {
            Ok(Vec::new())
        }
    }

    /// Go `TestMaskingPolicyOperationsRequireSysTable`: every table and
    /// column hook needs `mysql.tidb_masking_policy`, whatever the start
    /// mode (the failpoint answers before any statement runs).
    #[test]
    fn test_masking_policy_operations_require_sys_table() {
        let _missing = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable",
            "return(true)",
        );
        let helpers: [(&str, fn(&JobTxn<'_>) -> Result<(), DdlPlanError>); 5] = [
            ("table", |txn| drop_masking_policies_on_table(txn, 1)),
            ("column", |txn| drop_masking_policies_on_column(txn, 1, 1)),
            ("modify_column", |txn| {
                sync_masking_policy_for_modified_column(
                    txn,
                    &TableInfo {
                        id: 1,
                        ..TableInfo::default()
                    },
                    &ColumnInfo::default(),
                    &ColumnInfo::default(),
                )
            }),
            ("truncate", |txn| update_masking_policy_table_id(txn, 1, 2)),
            ("rename", |txn| {
                update_masking_policy_names_after_rename(
                    txn,
                    1,
                    &CiString::new("new_db"),
                    &CiString::new("new_table"),
                )
            }),
        ];
        for (name, helper) in helpers {
            for mode in [
                crate::StartMode::Normal,
                crate::StartMode::Bootstrap,
                crate::StartMode::Upgrade,
            ] {
                let mut snapshot = EmptySnapshot;
                let txn = JobTxn::new(&mut snapshot, 1, crate::job_txn::unused_step_session(mode));
                let error = helper(&txn).expect_err(name).to_string();
                assert!(
                    error.contains("Table 'mysql.tidb_masking_policy' doesn't exist"),
                    "{name} {mode:?}: {error}"
                );
            }
        }
    }

    /// Go `normalizeMaskingPolicyExprColumnNames` and the rebound query of
    /// `buildReboundMaskingPolicyQuery`.
    #[test]
    fn test_normalize_and_rebind_masking_policy_query() {
        assert_eq!(
            normalize_masking_policy_expr_column_names("mask_full(test.t.a)").unwrap(),
            "MASK_FULL(`a`)"
        );
        assert_eq!(
            normalize_masking_policy_expr_column_names(
                "case when t.c = 'x' then c else mask_null(c) end"
            )
            .unwrap(),
            "CASE WHEN `c`=_UTF8MB4'x' THEN `c` ELSE MASK_NULL(`c`) END"
        );
        let policy = MaskingPolicyInfo {
            db_name: CiString::new("mp_dst"),
            table_name: CiString::new("t2"),
            column_name: CiString::new("d"),
            expression: "MASK_FULL(`d`)".to_owned(),
            ..MaskingPolicyInfo::default()
        };
        let mut job = tidb_model::Job::default();
        job.query = "create masking policy if not exists p on t(c) as mask_full(c) restrict on (ctas) disable".into();
        job.schema_name = "mp_src".into();
        job.table_name = "t".into();
        rebind_masking_policy_job(&mut job, &policy, &CiString::new("c"));
        assert_eq!(job.schema_name, "mp_dst");
        assert_eq!(job.table_name, "t2");
        assert_eq!(
            job.query.to_string(),
            "CREATE MASKING POLICY IF NOT EXISTS `p` ON `mp_dst`.`t2` (`d`) AS MASK_FULL(`d`) RESTRICT ON (CTAS) DISABLE"
        );
        let mut alter = tidb_model::Job::default();
        alter.query = "alter table t modify masking policy p set expression = mask_null(c)".into();
        rebind_masking_policy_job(&mut alter, &policy, &CiString::new("c"));
        assert_eq!(
            alter.query.to_string(),
            "ALTER TABLE `mp_dst`.`t2` MODIFY MASKING POLICY `p` SET EXPRESSION = MASK_FULL(`d`)"
        );
    }

    /// Go `rescheduleMaskingPolicyJobForTarget`: only the table entry moves,
    /// and an unchanged target is not rescheduled.
    #[test]
    fn test_reschedule_masking_policy_job_for_target() {
        let policy = MaskingPolicyInfo {
            db_name: CiString::new("Dst"),
            table_name: CiString::new("T2"),
            ..MaskingPolicyInfo::default()
        };
        let mut job = tidb_model::Job::default();
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            tidb_model::InvolvingSchemaInfo {
                database: "src".into(),
                table: "t".into(),
                ..Default::default()
            },
            tidb_model::InvolvingSchemaInfo {
                policy: "p".into(),
                ..Default::default()
            },
        ]);
        assert!(reschedule_masking_policy_job_for_target(&mut job, &policy));
        let involving = job.involving_schema_info.snapshot();
        assert_eq!(involving[0].database, "dst");
        assert_eq!(involving[0].table, "t2");
        assert_eq!(involving[1].policy, "p");
        assert!(!reschedule_masking_policy_job_for_target(&mut job, &policy));
    }

    /// Go master 2c63032501 (`TestMaskingPolicyRenameColumnUpdatesPolicy`'s
    /// DEFAULT() cases): renaming the bound column rewrites `DEFAULT(col)`,
    /// which the AST visitor does not reach through a column reference.
    #[test]
    fn rename_rewrites_default_references() {
        let (old, new) = (CiString::new("c"), CiString::new("c_new"));
        for (expr, rewritten) in [
            ("default(c)", "DEFAULT(`c_new`)"),
            (
                "concat(default(c), '-', c)",
                "CONCAT(DEFAULT(`c_new`), _UTF8MB4'-', `c_new`)",
            ),
            ("default(other)", "DEFAULT(`other`)"),
        ] {
            assert_eq!(
                rewrite_masking_policy_expr_column_name(expr, &old, &new).unwrap(),
                rewritten,
                "{expr}"
            );
        }
    }
}

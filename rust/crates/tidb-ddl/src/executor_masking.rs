// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go's masking-policy DDL executor functions (`ddl/executor.go`):
//! `CreateMaskingPolicy`, `AddMaskingPolicy`, `AlterTableMaskingPolicyState`,
//! `DropMaskingPolicy`, `ModifyMaskingPolicyExpression`,
//! `ModifyMaskingPolicyRestrictOn` and `checkMaskingPolicyOnModifyColumn`,
//! with `buildMaskingPolicyInfo` (`ddl/masking_policy.go`), over the
//! executor's latest schema and its masking-policy cache.

use crate::cluster_ddl::masking_policy::{
    check_masking_policy_column, check_masking_policy_table, is_masking_policy_supported_type,
};
use crate::OnExist;
use tidb_ast::{
    AlterMaskingPolicyAction, AlterTableAction, AlterTableStmt, CiString, CreateMaskingPolicyStmt,
    Expr, MaskingPolicyRestrictOps, MaskingPolicyState,
};
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_expr::EvalErrorSql;
use tidb_hack::GoToLower;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::{
    ColumnInfo, MaskingPolicyInfo, MaskingPolicyStatus, MaskingPolicyType, SchemaState, TableInfo,
};
use tidb_table::generated_column::TableColumnResolver;
use tidb_terror::MysqlError;

/// Go `maskingPolicyStatusFromState`.
fn masking_policy_status_from_state(state: MaskingPolicyState) -> MaskingPolicyStatus {
    match state {
        MaskingPolicyState::Disabled => MaskingPolicyStatus::DISABLE,
        MaskingPolicyState::ImplicitEnabled | MaskingPolicyState::Enabled => {
            MaskingPolicyStatus::ENABLE
        }
    }
}

/// Go `maskingPolicyTypeFromExpr`.
fn masking_policy_type_from_expr(expr: &Expr) -> MaskingPolicyType {
    let Expr::Func { name, .. } = expr else {
        return MaskingPolicyType::CUSTOM;
    };
    match name.go_to_lower().as_str() {
        "mask_full" => MaskingPolicyType::FULL,
        "mask_partial" => MaskingPolicyType::PARTIAL,
        "mask_null" => MaskingPolicyType::NULL,
        "mask_date" => MaskingPolicyType::DATE,
        _ => MaskingPolicyType::CUSTOM,
    }
}

/// Go `table.FindCol(tbl.Cols(), name)`: the public column of that name.
fn find_col(table: &TableInfo, name: &str) -> Option<ColumnInfo> {
    let name = name.go_to_lower();
    table
        .columns
        .iter_deref()
        .map(|column| column.read().clone_like_go())
        .find(|column| column.state == SchemaState::PUBLIC && column.name.lowercase() == name)
}

/// Go `requireMaskingPolicyDynamicPrivilege`: sessions without a privilege
/// manager (internal and bootstrap) pass.
fn require_masking_policy_dynamic_privilege(
    context: &dyn DdlSessionContext,
    dynamic_priv: &str,
) -> Result<(), MysqlError> {
    match context.request_dynamic_verification(dynamic_priv) {
        None | Some(true) => Ok(()),
        Some(false) => Err(MysqlError::from_terror(
            &tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                .gen_with_stack_by_args(&[format!("SUPER or {dynamic_priv}").into()]),
        )),
    }
}

/// Go master `buildMaskingPolicyInfo`'s refusal: `SHOW CREATE TABLE` prints
/// the policy name inside a `/* ... */` comment.
fn check_masking_policy_name_characters(policy_name: &str) -> Result<(), MysqlError> {
    if policy_name.contains(['/', '*']) {
        return Err(MysqlError::unknown(
            "Cannot use character * or / in masking policy name",
        ));
    }
    Ok(())
}

/// Go master `dbterror.ErrMaskingPolicyNotExists.GenWithStackByArgs(name)`
/// (ff28966df44).
fn masking_policy_not_exists(name: &str) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_MASKING_POLICY_NOT_EXISTS.gen_with_stack_by_args(&[name.into()]),
    )
}

/// Go master `dbterror.ErrMaskingPolicyExists.GenWithStackByArgs(name)`
/// (ff28966df44).
fn masking_policy_exists(name: &str) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_MASKING_POLICY_EXISTS.gen_with_stack_by_args(&[name.into()]),
    )
}

/// Go `validateMaskingPolicyExpression`: the expression builds against the
/// table (without constant folding, so a folded-away argument still counts)
/// and names no column but its target.
/// Go `maskingPolicyColumnVisitor` (Go master f4afcbefd2): the column names
/// a policy expression's stored syntax references.
struct MaskingPolicyColumnVisitor {
    names: Vec<Vec<String>>,
}

impl tidb_ast::Visitor for MaskingPolicyColumnVisitor {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        match node.downcast_ref::<Expr>() {
            // Simple-expression binding falls back to the source table
            // without checking the database qualifier. Match that lookup
            // without changing the AST.
            Some(Expr::Column(path)) => self
                .names
                .push(path.iter().rev().take(2).rev().cloned().collect()),
            // DefaultExpr does not visit its name and uses strict field-name
            // lookup.
            Some(Expr::Default(Some(path))) => self.names.push(path.clone()),
            _ => {}
        }
        false
    }

    fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
        true
    }
}

/// Go `expression.FindFieldName` over `ColumnInfos2ColumnsAndNames(ctx,
/// ast.CIStr{}, tblInfo.Name, tblInfo.Cols(), tblInfo)`'s names: no database,
/// the table's name, its columns. The matched column's id, if any.
fn masking_policy_field_column_id(table: &TableInfo, name: &[String]) -> Option<i64> {
    let (database, table_name, column) = match name {
        [column] => (None, None, column),
        [table_name, column] => (None, Some(table_name), column),
        [database, table_name, column] => (Some(database), Some(table_name), column),
        _ => return None,
    };
    if database.is_some_and(|database| !database.is_empty()) {
        return None;
    }
    if table_name.is_some_and(|table_name| table_name.go_to_lower() != table.name.lowercase()) {
        return None;
    }
    table.columns.iter_deref().find_map(|candidate| {
        let candidate = candidate.read();
        (candidate.name.lowercase() == column.go_to_lower()).then_some(candidate.id)
    })
}

pub(crate) fn validate_masking_policy_expression(
    table: &TableInfo,
    target: &ColumnInfo,
    expr: &Expr,
    zone: tidb_datatype::SessionTimeZone,
    current_db: &str,
) -> Result<(), MysqlError> {
    let invalid_column = || {
        MysqlError::from_terror(
            &tidb_meta::meta_errors::ERR_MASKING_POLICY_EXPR_INVALID_COLUMN
                .fast_gen_by_args(&[target.name.original().into()]),
        )
    };
    // Go master f4afcbefd2: function construction can remove dependencies
    // even with folding disabled. Check the stored syntax before those
    // rewrites hide a reference to another column.
    let mut visitor = MaskingPolicyColumnVisitor { names: Vec::new() };
    tidb_ast::Visitable::accept(&mut expr.clone(), &mut visitor);
    for name in &visitor.names {
        if masking_policy_field_column_id(table, name).is_some_and(|id| id != target.id) {
            return Err(invalid_column());
        }
    }
    let (names, types): (Vec<String>, Vec<tidb_datatype::FieldType>) = table
        .columns
        .iter_deref()
        .map(|column| {
            let column = column.read();
            (column.name.original().to_owned(), column.field_type.clone())
        })
        .unzip();
    let resolver = TableColumnResolver::new(&names, &types, zone)
        .with_current_database(current_db)
        .with_source_table(table.name.original());
    tidb_expr::column_resolver::rewrite_expr_resolved(expr, &resolver)
        .map_err(|error| error.to_mysql_error())?;
    if resolver
        .dependency_names()
        .iter()
        .any(|name| name.go_to_lower() != target.name.lowercase())
    {
        return Err(invalid_column());
    }
    Ok(())
}

/// Go's masking-policy executor functions over the executor's latest
/// schema (`e.infoCache.GetLatest()`) and the statement's session context.
struct MaskingExec<'a> {
    catalog: &'a SessionExtendedInfoSchema,
    /// Go `ctx.GetRestrictedSQLExecutor()`'s sessions.
    pool: Option<std::sync::Arc<tidb_ddl_session::DynPool>>,
    current_db: &'a str,
    context: &'a dyn DdlSessionContext,
}

impl MaskingExec<'_> {
    /// Go `executor.getSchemaAndTableByIdent` over the latest schema.
    fn masking_policy_schema_and_table(
        &self,
        path: &[String],
    ) -> Result<(CiString, TableInfo), MysqlError> {
        let (database, name) = tidb_infoschema::split_table_path_pub(path, &self.current_db)
            .map_err(|error| error.to_mysql_error())?;
        let catalog = self.catalog;
        let Some(schema) = catalog.schema_by_name(database) else {
            return Err(MysqlError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[database.into()]),
            ));
        };
        let Some((_, table)) = catalog.table_info_by_name(database, name) else {
            return Err(MysqlError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[database.into(), name.into()]),
            ));
        };
        let schema_name = schema.read().name.clone();
        let table = table.read().clone_like_go();
        Ok((schema_name, table))
    }

    /// Go `getMaskingPolicyByNameForDDL`: the latest schema's cache first,
    /// then `mysql.tidb_masking_policy` itself, which DDL such as TRUNCATE
    /// updates outside the cache's snapshot.
    fn get_masking_policy_by_name_for_ddl(
        &self,
        table_id: i64,
        columns: &TableInfo,
        policy_name: &str,
    ) -> Result<Option<MaskingPolicyInfo>, MysqlError> {
        let name = policy_name.go_to_lower();
        let ctx = tidb_gocontext::Context::background();
        for column in columns.columns.iter_deref() {
            let column_id = column.read().id;
            if let Some(policy) = self
                .catalog
                .masking_policy_by_table_column(&ctx, table_id, column_id)?
            {
                if policy.name.lowercase() == name {
                    return Ok(Some(policy));
                }
            }
        }
        let Some(pool) = &self.pool else {
            return Ok(None);
        };
        let se = pool
            .get()
            .map_err(|error| MysqlError::unknown(error.to_string()))?;
        let rows = tidb_ddl_build::session_pool::execute(
            &tidb_ddl_session::DdlSession::new(std::sync::Arc::clone(&se)),
            "SELECT policy_id, policy_name, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by\nFROM mysql.tidb_masking_policy\nWHERE table_id = %? AND LOWER(policy_name) = %?\nORDER BY policy_id\nLIMIT 1",
            "get-masking-policy-by-name-for-ddl",
            &[
                tidb_sqlescape::SqlArg::Signed(table_id),
                tidb_sqlescape::SqlArg::from(name.as_str()),
            ],
        );
        pool.put(se);
        let Some(row) = rows?.into_iter().next() else {
            return Ok(None);
        };
        tidb_meta_masking::decode_masking_policy_row(&row)
            .map(Some)
            .map_err(MysqlError::unknown)
    }

    /// Go `validateMaskingPolicyExpression` in the submitter's session.
    fn validate_masking_policy_expression(
        &self,
        table: &TableInfo,
        target: &ColumnInfo,
        expr: &Expr,
    ) -> Result<(), MysqlError> {
        validate_masking_policy_expression(
            table,
            target,
            expr,
            self.context.session_zone(),
            self.current_db,
        )
    }

    /// Go `buildMaskingPolicyInfo`.
    #[allow(clippy::too_many_arguments)]
    fn build_masking_policy_info(
        &self,
        schema: &CiString,
        table: &TableInfo,
        policy_name: &str,
        column_name: &str,
        expr: &Expr,
        restrict_ops: MaskingPolicyRestrictOps,
        state: MaskingPolicyState,
    ) -> Result<MaskingPolicyInfo, MysqlError> {
        check_masking_policy_name_characters(policy_name)?;
        check_masking_policy_table(schema, table)
            .map_err(|error| MysqlError::from_terror(&error))?;
        let Some(column) = find_col(table, column_name) else {
            return Err(MysqlError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                    .gen_with_stack_by_args(&[column_name.into(), table.name.original().into()]),
            ));
        };
        check_masking_policy_column(&column).map_err(|error| MysqlError::from_terror(&error))?;
        self.validate_masking_policy_expression(table, &column, expr)?;
        // Go `buildMaskingPolicyInfo`: `time.Now().UTC()`.
        let now = chrono::Utc::now().fixed_offset();
        Ok(MaskingPolicyInfo {
            id: 0,
            name: CiString::new(policy_name),
            db_name: schema.clone(),
            table_name: table.name.clone(),
            table_id: table.id,
            column_name: column.name.clone(),
            column_id: column.id,
            expression: expr.restore(),
            status: masking_policy_status_from_state(state),
            masking_type: masking_policy_type_from_expr(expr),
            restrict_ops,
            created_at: now,
            updated_at: now,
            created_by: self.context.ddl_current_user().unwrap_or_default(),
            updated_by: String::new(),
            state: SchemaState::NONE,
        })
    }

    /// Go `createMaskingPolicyWithInfo` up to its job; `None` where
    /// `IF NOT EXISTS` filed the note.
    fn create_masking_policy_with_info(
        &self,
        table: &TableInfo,
        policy: MaskingPolicyInfo,
        on_exist: OnExist,
        context: &dyn DdlSessionContext,
    ) -> Result<Option<crate::JobWrapper>, MysqlError> {
        if let Some(exist) =
            self.get_masking_policy_by_name_for_ddl(table.id, table, policy.name.original())?
        {
            if exist.column_id != policy.column_id {
                return Err(masking_policy_exists(exist.name.original()));
            }
            let error = masking_policy_exists(policy.name.original());
            match on_exist {
                OnExist::Ignore => {
                    self.context.append_note_parts(error.code, &error.message);
                    return Ok(None);
                }
                OnExist::Error => return Err(error),
                OnExist::Replace => {}
            }
        }
        if let Some(exist) = self.catalog.masking_policy_by_table_column(
            &tidb_gocontext::Context::background(),
            policy.table_id,
            policy.column_id,
        )? {
            if exist.name.lowercase() != policy.name.lowercase() {
                return Err(masking_policy_exists(exist.name.original()));
            }
        }
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyCreate",
            &mut (),
        );
        Ok(Some(
            crate::cluster_ddl::masking_policy::create_masking_policy_with_info(
                &policy,
                on_exist == OnExist::Replace,
                context,
            ),
        ))
    }

    /// Go `executor.CreateMaskingPolicy`.
    fn create_masking_policy(
        &self,
        stmt: &CreateMaskingPolicyStmt,
        context: &dyn DdlSessionContext,
    ) -> Result<Option<crate::JobWrapper>, MysqlError> {
        if stmt.or_replace && stmt.if_not_exists {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_USAGE
                    .gen_with_stack_by_args(&["OR REPLACE".into(), "IF NOT EXISTS".into()]),
            ));
        }
        require_masking_policy_dynamic_privilege(self.context, "CREATE MASKING POLICY")?;
        let (schema, table) = self.masking_policy_schema_and_table(&stmt.table)?;
        // Creating a masking policy changes how the table reads, so it also
        // needs ALTER on the table.
        if context.request_verification(
            schema.lowercase(),
            table.name.lowercase(),
            tidb_mysql::AlterPriv,
        ) == Some(false)
        {
            let (user, host) = context
                .ddl_current_user()
                .map(|identity| {
                    let (user, host) = identity.rsplit_once('@').unwrap_or((&identity, ""));
                    (user.to_owned(), host.to_owned())
                })
                .unwrap_or_default();
            return Err(MysqlError::from_terror(
                &tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                    "ALTER".into(),
                    user.into(),
                    host.into(),
                    table.name.lowercase().into(),
                ]),
            ));
        }
        let policy = self.build_masking_policy_info(
            &schema,
            &table,
            &stmt.name,
            &stmt.column,
            &stmt.expr,
            stmt.restrict_ops,
            stmt.state,
        )?;
        let on_exist = if stmt.if_not_exists {
            OnExist::Ignore
        } else if stmt.or_replace {
            OnExist::Replace
        } else {
            OnExist::Error
        };
        self.create_masking_policy_with_info(&table, policy, on_exist, context)
    }

    /// Go's `ALTER TABLE ... MASKING POLICY` executor functions.
    fn alter_table_masking_policy(
        &self,
        alter: &AlterTableStmt,
        action: &AlterMaskingPolicyAction,
        context: &dyn DdlSessionContext,
    ) -> Result<Option<crate::JobWrapper>, MysqlError> {
        let dynamic_priv = match action {
            AlterMaskingPolicyAction::Add { .. } => "CREATE MASKING POLICY",
            AlterMaskingPolicyAction::Drop(_) => "DROP MASKING POLICY",
            AlterMaskingPolicyAction::Enable(_)
            | AlterMaskingPolicyAction::Disable(_)
            | AlterMaskingPolicyAction::ModifyExpression { .. }
            | AlterMaskingPolicyAction::ModifyRestrict { .. } => "ALTER MASKING POLICY",
        };
        require_masking_policy_dynamic_privilege(self.context, dynamic_priv)?;
        let (schema, table) = self.masking_policy_schema_and_table(&alter.name)?;
        let name = match action {
            AlterMaskingPolicyAction::Add {
                name,
                column,
                expr,
                restrict_ops,
                state,
            } => {
                // Go `AddMaskingPolicy`.
                let policy = self.build_masking_policy_info(
                    &schema,
                    &table,
                    name,
                    column,
                    expr,
                    *restrict_ops,
                    *state,
                )?;
                return self.create_masking_policy_with_info(
                    &table,
                    policy,
                    OnExist::Error,
                    context,
                );
            }
            AlterMaskingPolicyAction::Enable(name)
            | AlterMaskingPolicyAction::Disable(name)
            | AlterMaskingPolicyAction::Drop(name)
            | AlterMaskingPolicyAction::ModifyExpression { name, .. }
            | AlterMaskingPolicyAction::ModifyRestrict { name, .. } => name,
        };
        let Some(policy) = self.get_masking_policy_by_name_for_ddl(table.id, &table, name)? else {
            return Err(masking_policy_not_exists(name));
        };
        let mut new_policy = policy.clone();
        let mut schema_name = policy.db_name.lowercase().to_owned();
        let alter_action = match action {
            AlterMaskingPolicyAction::Add { .. } => unreachable!("returned above"),
            // Go `DropMaskingPolicy`.
            AlterMaskingPolicyAction::Drop(_) => {
                let job =
                    crate::cluster_ddl::masking_policy::drop_masking_policy(&new_policy, context);
                tidb_failpoint::inject_call(
                    "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyDrop",
                    &mut (),
                );
                return Ok(Some(job));
            }
            // Go `AlterTableMaskingPolicyState`.
            AlterMaskingPolicyAction::Enable(_) => {
                new_policy.status = MaskingPolicyStatus::ENABLE;
                tidb_model::MaskingPolicyAlterAction::ENABLE
            }
            AlterMaskingPolicyAction::Disable(_) => {
                new_policy.status = MaskingPolicyStatus::DISABLE;
                tidb_model::MaskingPolicyAlterAction::DISABLE
            }
            // Go `ModifyMaskingPolicyExpression`.
            AlterMaskingPolicyAction::ModifyExpression { expr, .. } => {
                let Some(column) = table
                    .columns
                    .iter_deref()
                    .map(|column| column.read().clone_like_go())
                    .find(|column| column.id == policy.column_id)
                else {
                    return Err(MysqlError::from_terror(
                        &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                            .gen_with_stack_by_args(&[
                                policy.column_name.original().into(),
                                table.name.original().into(),
                            ]),
                    ));
                };
                self.validate_masking_policy_expression(&table, &column, expr)?;
                new_policy.expression = expr.restore();
                new_policy.masking_type = masking_policy_type_from_expr(expr);
                schema_name = schema.lowercase().to_owned();
                tidb_model::MaskingPolicyAlterAction::EXPRESSION
            }
            // Go `ModifyMaskingPolicyRestrictOn`.
            AlterMaskingPolicyAction::ModifyRestrict { restrict_ops, .. } => {
                new_policy.restrict_ops = *restrict_ops;
                tidb_model::MaskingPolicyAlterAction::RESTRICT_ON
            }
        };
        // Go `time.Now()`: the executor's alter keeps the local zone.
        new_policy.updated_at = chrono::Local::now().fixed_offset();
        let job = crate::cluster_ddl::masking_policy::alter_masking_policy_with_info(
            &new_policy,
            policy.id,
            alter_action,
            &schema_name,
            context,
        );
        // Go `failpoint.InjectCall("beforeSubmitMaskingPolicyAlter", spec.Tp)`:
        // the spec type as Go's `ast.AlterTableType` constant name.
        let mut spec_tp: &'static str = match action {
            AlterMaskingPolicyAction::Enable(_) => "AlterTableEnableMaskingPolicy",
            AlterMaskingPolicyAction::Disable(_) => "AlterTableDisableMaskingPolicy",
            AlterMaskingPolicyAction::ModifyExpression { .. } => {
                "AlterTableModifyMaskingPolicyExpression"
            }
            _ => "AlterTableModifyMaskingPolicyRestrictOn",
        };
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitMaskingPolicyAlter",
            &mut spec_tp,
        );
        Ok(Some(job))
    }

    /// Go `checkMaskingPolicyOnModifyColumn`, which `ModifyColumn` and
    /// `ChangeColumn` run once the job is built: a column that carries a
    /// policy keeps a type the policy can mask.
    ///
    /// # Errors
    ///
    /// `ErrGeneralUnsupportedDDL` for a type no policy masks.
    fn check_masking_policy_on_modify_column(
        &self,
        alter: &AlterTableStmt,
    ) -> Result<(), MysqlError> {
        for action in &alter.actions {
            let (original, column) = match action {
                AlterTableAction::ModifyColumn { column, .. } => (column.name.as_str(), column),
                AlterTableAction::ChangeColumn {
                    old_name, column, ..
                } => match old_name.last() {
                    Some(old_name) => (old_name.as_str(), column),
                    None => continue,
                },
                _ => continue,
            };
            let Ok(code) = tidb_ddl_build::column_field_type::column_type_code(&column.ty) else {
                continue;
            };
            // Go: a table or column that is not found is a later check's.
            let Ok((_, table)) = self.masking_policy_schema_and_table(&alter.name) else {
                continue;
            };
            let original = original.go_to_lower();
            let Some(column_id) = table.columns.iter_deref().find_map(|column| {
                let column = column.read();
                (column.state == SchemaState::PUBLIC
                    && !column.hidden
                    && column.name.lowercase() == original)
                    .then_some(column.id)
            }) else {
                continue;
            };
            if !is_masking_policy_supported_type(code)
                && self
                    .catalog
                    .masking_policy_by_table_column(
                        &tidb_gocontext::Context::background(),
                        table.id,
                        column_id,
                    )?
                    .is_some()
            {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[
                        "masking policy on unsupported column type".into(),
                    ]),
                ));
            }
        }
        Ok(())
    }
}

/// Go `executor.CreateMaskingPolicy`: its job, `None` for an `IF NOT EXISTS`
/// that filed its note.
pub(crate) fn create_masking_policy_job(
    catalog: &SessionExtendedInfoSchema,
    pool: Option<std::sync::Arc<tidb_ddl_session::DynPool>>,
    stmt: &CreateMaskingPolicyStmt,
    current_db: &str,
    context: &dyn DdlSessionContext,
) -> Result<Option<crate::JobWrapper>, MysqlError> {
    MaskingExec {
        catalog,
        pool,
        current_db,
        context,
    }
    .create_masking_policy(stmt, context)
}

/// Go `executor.AlterTable`'s masking-policy specs: their job.
pub(crate) fn alter_table_masking_policy_job(
    catalog: &SessionExtendedInfoSchema,
    pool: Option<std::sync::Arc<tidb_ddl_session::DynPool>>,
    alter: &AlterTableStmt,
    action: &AlterMaskingPolicyAction,
    current_db: &str,
    context: &dyn DdlSessionContext,
) -> Result<Option<crate::JobWrapper>, MysqlError> {
    MaskingExec {
        catalog,
        pool,
        current_db,
        context,
    }
    .alter_table_masking_policy(alter, action, context)
}

/// Go `checkMaskingPolicyOnModifyColumn` for an `ALTER TABLE`'s
/// `MODIFY COLUMN` / `CHANGE COLUMN` specs.
pub(crate) fn check_masking_policy_on_modify_column(
    catalog: &SessionExtendedInfoSchema,
    alter: &AlterTableStmt,
    current_db: &str,
    context: &dyn DdlSessionContext,
) -> Result<(), MysqlError> {
    MaskingExec {
        catalog,
        pool: None,
        current_db,
        context,
    }
    .check_masking_policy_on_modify_column(alter)
}

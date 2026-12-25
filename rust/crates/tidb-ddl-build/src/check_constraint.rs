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

//! Shared Go `pkg/ddl` CHECK-constraint metadata construction.
//!
//! Both runnable local DDL and cluster DDL build the same `ConstraintInfo`.
//! Keeping validation, naming, expression restoration, dependency discovery,
//! and ID allocation here prevents the two catalog paths from accepting
//! different SQL or persisting different metadata.

use std::collections::HashSet;

use tidb_ast::{CheckConstraintDefinition, CiString, ColumnOption, Expr};
use tidb_parser_format::RestoreFlags;
use tidb_datatype::FieldTypeFlags;
use tidb_hack::GoCaseCompare;
use tidb_model::table::ConstraintInfo;
use tidb_expr::EvalErrorSql;
use tidb_model::{ColumnInfo, SchemaState};
use tidb_terror::MysqlError;

use tidb_hack::GoToLower;

const MAX_CONSTRAINT_IDENTIFIER_LEN: usize = 64;

/// One CHECK declaration plus whether it was written inline on a column.
#[derive(Clone, Debug)]
pub struct CheckConstraintInput {
    /// The parsed CHECK payload.
    pub definition: CheckConstraintDefinition,
    /// The declaring column for an inline CHECK; `None` for a table CHECK.
    pub in_column: Option<String>,
}

/// The part of an existing foreign key relevant to CHECK validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckConstraintForeignKey {
    /// Referencing column names.
    pub columns: Vec<String>,
    /// Whether ON DELETE or ON UPDATE names any referential action.
    pub has_referential_action: bool,
}

/// `proto` with the rendered `message`.
fn refused(proto: &tidb_terror::TerrorError, message: impl Into<String>) -> MysqlError {
    MysqlError::from_terror(&proto.gen_with_stack(message))
}

/// Whether one persisted CHECK constraint depends on `column_name`.
#[must_use]
pub fn uses_column(info: &ConstraintInfo, column_name: &str) -> bool {
    info.constraint_cols
        .iter()
        .any(|column| column.original().go_lower_eq(column_name))
}

/// Go `ErrCantDropColWithCheckConstraint` (3959).
#[must_use]
pub fn err_cant_drop_col_with_check_constraint(constraint_name: &str, column_name: &str) -> MysqlError {
    refused(
        &tidb_dbterror::ERR_CANT_DROP_COL_WITH_CHECK_CONSTRAINT,
        format!(
            "Check constraint '{}' uses column '{}', hence column cannot be dropped or renamed.",
            constraint_name, column_name
        ),
    )
}

/// Collects CHECK declarations in Go `buildColumnsAndConstraints` order:
/// table constraints first, then inline column constraints.
#[must_use]
pub fn create_inputs(create: &tidb_ast::CreateTableStmt) -> Vec<CheckConstraintInput> {
    let mut checks = create
        .table_constraints
        .iter()
        .filter_map(|constraint| {
            let tidb_ast::TableConstraint::Check(definition) = constraint else {
                return None;
            };
            Some(CheckConstraintInput {
                definition: definition.clone(),
                in_column: None,
            })
        })
        .collect::<Vec<_>>();
    for column in &create.columns {
        checks.extend(column.options.iter().filter_map(|option| {
            let ColumnOption::Check(definition) = option else {
                return None;
            };
            Some(CheckConstraintInput {
                definition: definition.clone(),
                in_column: Some(column.name.clone()),
            })
        }));
    }
    checks
}

/// Go uses different name scopes and missing-column diagnostics for CREATE
/// and ALTER CHECK admission, while sharing expression and metadata validation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CheckConstraintBuildMode {
    /// CREATE TABLE also reserves ordinary index names.
    Create,
    /// ALTER CHECK resolves only existing CHECK names and reports ErrBadField.
    Alter,
}

/// Builds Go `ConstraintInfo` values and advances `max_constraint_id` once
/// for each result.
#[allow(clippy::too_many_arguments)]
pub fn build_constraint_infos(
    table_name: &CiString,
    columns: &[ColumnInfo],
    non_fk_constraint_names: impl IntoIterator<Item = String>,
    foreign_keys: &[CheckConstraintForeignKey],
    checks: &[CheckConstraintInput],
    max_constraint_id: &mut i64,
    state: SchemaState,
    mode: CheckConstraintBuildMode,
    context: &tidb_metabuild::Context,
) -> Result<Vec<ConstraintInfo>, MysqlError> {
    if checks.is_empty() {
        return Ok(Vec::new());
    }

    let mut used_names = non_fk_constraint_names
        .into_iter()
        .map(|name| name.go_to_lower())
        .collect::<HashSet<_>>();

    // Go validates every explicit name before assigning generated names. An
    // unnamed first CHECK therefore skips a later explicit `t_chk_1`.
    for check in checks {
        let Some(name) = check
            .definition
            .name
            .as_deref()
            .filter(|name| !name.is_empty())
        else {
            continue;
        };
        if !used_names.insert(name.go_to_lower()) {
            // Go CreateCheckConstraint reports constrName.L for ALTER,
            // while CREATE TABLE reports the spelling in the statement.
            let name = match mode {
                CheckConstraintBuildMode::Alter => name.go_to_lower(),
                CheckConstraintBuildMode::Create => name.to_owned(),
            };
            return Err(refused(
                &tidb_dbterror::ERR_CHECK_CONSTRAINT_DUP_NAME,
                format!("Duplicate check constraint name '{name}'."),
            ));
        }
    }

    let column_names = columns
        .iter()
        .map(|column| column.name.original().to_owned())
        .collect::<Vec<_>>();
    let column_types = columns
        .iter()
        .map(|column| column.field_type.clone())
        .collect::<Vec<_>>();
    let mut generated = 1usize;
    let mut infos = Vec::with_capacity(checks.len());

    for check in checks {
        let name = match check
            .definition
            .name
            .as_deref()
            .filter(|name| !name.is_empty())
        {
            Some(name) => name.to_owned(),
            None => loop {
                let candidate = format!("{}_chk_{generated}", table_name.lowercase());
                generated += 1;
                if used_names.insert(candidate.clone()) {
                    break candidate;
                }
            },
        };
        if name.len() > MAX_CONSTRAINT_IDENTIFIER_LEN {
            return Err(refused(
                &tidb_dbterror::ERR_TOO_LONG_IDENT,
                format!("Identifier name '{name}' is too long"),
            ));
        }
        validate_expression_ast(&name, &check.definition.expression)?;

        let dependencies = depended_columns(&check.definition.expression);
        match &check.in_column {
            Some(in_column) => check_column_dependencies(&name, in_column, check, &dependencies)?,
            None => {
                if let Some(missing) = dependencies.iter().find(|dependency| {
                    !column_names.iter().any(|column| column.go_lower_eq(dependency))
                }) {
                    return Err(unknown_column(&name, missing, mode));
                }
            }
        }
        if dependencies.iter().any(|dependency| {
            columns.iter().any(|column| {
                column.name.original().go_lower_eq(dependency)
                    && column.field_type.has_flag(FieldTypeFlags::AUTO_INCREMENT)
            })
        }) {
            return Err(refused(
                &tidb_dbterror::ERR_CHECK_CONSTRAINT_REFERS_AUTO_INCREMENT_COLUMN,
                format!("Check constraint '{name}' cannot refer to an auto-increment column."),
            ));
        }
        for foreign_key in foreign_keys {
            if foreign_key.has_referential_action {
                if let Some(dependency) = dependencies.iter().find(|dependency| {
                    foreign_key
                        .columns
                        .iter()
                        .any(|column| column.go_lower_eq(dependency))
                }) {
                    return Err(refused(
                        &tidb_dbterror::ERR_CHECK_CONSTRAINT_USING_FK_REFER_ACTION_COLUMN,
                        format!(
                            "Column '{dependency}' cannot be used in a check constraint '{name}': needed in a foreign key constraint referential action."
                        ),
                    ));
                }
            }
        }
        let eval_ctx = context.get_expr_ctx().get_eval_ctx();
        let mut resolver =
            tidb_table::generated_column::TableColumnResolver::with_like_default_escape(
                &column_names,
                &column_types,
                eval_ctx.time_zone(),
                eval_ctx.like_default_escape(),
            )
            .without_cast_array();
        if let Some(database) = eval_ctx.current_database() {
            resolver = resolver.with_current_database(&database);
        }
        let built = tidb_expr::column_resolver::rewrite_expr_resolved(
            &check.definition.expression,
            &resolver,
        )
        .map_err(|error| error.to_mysql_error())?;
        if !built
            .static_type()
            .is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::IS_BOOLEAN))
        {
            return Err(refused(
                &tidb_dbterror::ERR_NON_BOOLEAN_EXPR_FOR_CHECK_CONSTRAINT,
                format!(
                    "An expression of non-boolean type specified to a check constraint '{name}'."
                ),
            ));
        }

        let flags = RestoreFlags::STRING_SINGLE_QUOTES
            | RestoreFlags::KEYWORD_LOWERCASE
            | RestoreFlags::NAME_BACK_QUOTES
            | RestoreFlags::SPACES_AROUND_BINARY_OPERATION
            | RestoreFlags::WITHOUT_SCHEMA_NAME
            | RestoreFlags::WITHOUT_TABLE_NAME;
        *max_constraint_id += 1;
        infos.push(ConstraintInfo {
            id: *max_constraint_id,
            name: CiString::new(name),
            table: table_name.clone(),
            constraint_cols: dependencies
                .into_iter()
                .map(CiString::new)
                .collect::<Vec<_>>()
                .into(),
            enforced: check.definition.enforced,
            in_column: check.in_column.is_some(),
            // Go `buildConstraintInfo` restores the AST the session parsed,
            // whose plain string literals carry `character_set_connection`.
            expr_string: check
                .definition
                .expression
                .restore_with_flags_and_string_charset(flags, context.get_expr_ctx().get_charset_info().0),
            state,
        });
    }
    Ok(infos)
}

/// Go `findDependentColsInExpr`: the lowercase name of every column the
/// expression mentions, whether or not it exists.
fn depended_columns(expression: &Expr) -> Vec<String> {
    struct Names(Vec<String>);
    impl tidb_ast::Visitor for Names {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            if let Some(Expr::Column(path)) = node.downcast_ref::<Expr>() {
                if let Some(column) = path.last() {
                    let column = column.go_to_lower();
                    if !self.0.contains(&column) {
                        self.0.push(column);
                    }
                }
            }
            false
        }

        fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
            true
        }
    }
    let mut expression = expression.clone();
    let mut names = Names(Vec::new());
    let _ = tidb_ast::Visitable::accept(&mut expression, &mut names);
    names.0
}

/// Go `BuildTableInfo`'s dependency test of a CHECK written inside a column
/// definition: it may name that column only, and one on no column can only
/// be TRUE or FALSE.
fn check_column_dependencies(
    name: &str,
    in_column: &str,
    check: &CheckConstraintInput,
    dependencies: &[String],
) -> Result<(), MysqlError> {
    match dependencies {
        [] if matches!(check.definition.expression, Expr::Bool(_)) => Ok(()),
        [] => Err(MysqlError::from_terror(&tidb_terror::TerrorError::compatible(
            tidb_terror::CODE_UNKNOWN,
            "unsupported expression in check constraint",
        ))),
        // Go `dependedColsMap[constr.InColumnName]`: the map is keyed by each
        // name's `.L` while `InColumnName` is the column's `.O`
        // (`add_column.go:589`), so a column spelled with uppercase fails to
        // find itself and its CHECK is refused as referring to another column.
        [dependency] if dependency == in_column => Ok(()),
        _ => Err(refused(
            &tidb_dbterror::ERR_COLUMN_CHECK_CONSTRAINT_REFER_OTHER,
            format!("Column check constraint '{name}' references other column."),
        )),
    }
}

fn unknown_column(
    name: &str,
    missing: &str,
    mode: CheckConstraintBuildMode,
) -> MysqlError {
    if mode == CheckConstraintBuildMode::Alter {
        return refused(
            &tidb_dbterror::ERR_BAD_FIELD,
            format!(
                "Unknown column '{missing}' in 'check constraint {name} expression'"
            ),
        );
    }
    refused(
        &tidb_dbterror::ERR_TABLE_CHECK_CONSTRAINT_REFER_UNKNOWN,
        format!("Check constraint '{name}' refers to non-existing column '{missing}'."),
    )
}

fn validate_expression_ast(name: &str, expression: &Expr) -> Result<(), MysqlError> {
    struct Checker<'a> {
        name: &'a str,
        error: Option<MysqlError>,
    }

    impl tidb_ast::Visitor for Checker<'_> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            if self.error.is_some() {
                return true;
            }
            let Some(expression) = node.downcast_ref::<Expr>() else {
                return false;
            };
            let error = match expression {
                Expr::UserVar(_) | Expr::SysVar { .. } | Expr::Assign { .. } => {
                    Some(refused(
                        &tidb_dbterror::ERR_CHECK_CONSTRAINT_VARIABLES,
                        format!(
                            "An expression of a check constraint '{}' cannot refer to a user or system variable.",
                            self.name
                        ),
                    ))
                }
                Expr::Subquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::CompareSubquery { .. } => Some(refused(
                    &tidb_dbterror::ERR_CHECK_CONSTRAINT_FUNC_IS_NOT_ALLOWED,
                    format!(
                        "An expression of a check constraint '{}' contains disallowed function.",
                        self.name
                    ),
                )),
                Expr::Default(_) => Some(disallowed_named_function(self.name, "default")),
                Expr::Func { name, .. } if is_disallowed_function(name) => {
                    Some(disallowed_named_function(self.name, &name.go_to_lower()))
                }
                _ => None,
            };
            if let Some(error) = error {
                self.error = Some(error);
                true
            } else {
                false
            }
        }

        fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
            self.error.is_none()
        }
    }

    let mut expression = expression.clone();
    let mut checker = Checker { name, error: None };
    let _ = tidb_ast::Visitable::accept(&mut expression, &mut checker);
    checker.error.map_or(Ok(()), Err)
}

fn disallowed_named_function(name: &str, function: &str) -> MysqlError {
    refused(
        &tidb_dbterror::ERR_CHECK_CONSTRAINT_NAMED_FUNC_IS_NOT_ALLOWED,
        format!(
            "An expression of a check constraint '{name}' contains disallowed function: {function}."
        ),
    )
}

fn is_disallowed_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "now"
            | "current_timestamp"
            | "curdate"
            | "current_date"
            | "curtime"
            | "current_time"
            | "localtime"
            | "localtimestamp"
            | "unix_timestamp"
            | "utc_date"
            | "utc_timestamp"
            | "utc_time"
            | "connection_id"
            | "current_user"
            | "session_user"
            | "version"
            | "version_with_update"
            | "found_rows"
            | "last_insert_id"
            | "system_user"
            | "user"
            | "rand"
            | "row_count"
            | "get_lock"
            | "is_free_lock"
            | "is_used_lock"
            | "release_lock"
            | "release_all_locks"
            | "load_file"
            | "uuid"
            | "uuid_v4"
            | "uuid_v7"
            | "uuid_short"
            | "sleep"
    )
}

#[test]
fn duplicate_check_name_matches_create_and_alter_errors() {
    let check = CheckConstraintInput {
        definition: CheckConstraintDefinition {
            name: Some("CAFE".to_owned()),
            expression: Expr::Bool(true),
            enforced: true,
        },
        in_column: None,
    };
    for (mode, expected) in [
        (CheckConstraintBuildMode::Alter, "cafe"),
        (CheckConstraintBuildMode::Create, "CAFE"),
    ] {
        let error = build_constraint_infos(
            &CiString::new("t"),
            &[],
            ["cafe".to_owned()],
            &[],
            std::slice::from_ref(&check),
            &mut 0,
            SchemaState::PUBLIC,
            mode,
            &tidb_metabuild::Context::new([]),
        )
        .unwrap_err();
        assert!(error.equal(&tidb_dbterror::ERR_CHECK_CONSTRAINT_DUP_NAME));
        assert_eq!(error.message, format!("Duplicate check constraint name '{expected}'."));
    }
}

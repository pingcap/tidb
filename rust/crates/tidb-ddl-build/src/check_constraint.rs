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

//! Go `table/constraint.go`'s checks on a CHECK constraint's expression, and
//! `ddl`'s `buildConstraintInfo` and `findDependentColsInExpr`.

use tidb_ast::{CiString, Expr, IndexPart, ReferOptionType};
use tidb_datatype::FieldTypeFlags;
use tidb_expr::EvalErrorSql;
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_model::table::{ConstraintInfo, FKInfo};
use tidb_model::{GoSharedPointerSlice, SchemaState, TableInfo};
use tidb_terror::MysqlError;

use crate::create_table::Constraint;

const MAX_CONSTRAINT_IDENTIFIER_LEN: usize = 64;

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

/// Go `table.ContainsAutoIncrementCol`.
#[must_use]
pub fn contains_auto_increment_col(cols: &[String], tbl_info: &TableInfo) -> bool {
    tbl_info
        .get_auto_increment_col_info()
        .is_some_and(|column| cols.iter().any(|col| col == column.read().name.lowercase()))
}

/// Go `table.HasForeignKeyRefAction`: a CHECK reads no column that a foreign
/// key's action writes. `constraints` are the statement's, asked while the
/// table has no foreign key built.
///
/// # Errors
///
/// 3823 naming the first such column.
pub fn has_foreign_key_ref_action(
    fk_infos: &GoSharedPointerSlice<FKInfo>,
    constraints: &[Constraint<'_>],
    name: &str,
    depended_cols: &[String],
) -> Result<(), MysqlError> {
    let check = |fk_cols: &dyn Fn(&str) -> bool| match depended_cols.iter().find(|col| fk_cols(col)) {
        None => Ok(()),
        Some(col) => Err(refused(
            &tidb_dbterror::ERR_CHECK_CONSTRAINT_USING_FK_REFER_ACTION_COLUMN,
            format!(
                "Column '{col}' cannot be used in a check constraint '{name}': needed in a foreign key constraint referential action."
            ),
        )),
    };
    if !fk_infos.is_empty() {
        for fk_info in fk_infos.iter_deref() {
            let fk_info = fk_info.read();
            if fk_info.on_delete != 0 || fk_info.on_update != 0 {
                let cols = fk_info.cols.snapshot();
                check(&|col| cols.iter().any(|fk_col| fk_col.lowercase() == col))?;
            }
        }
        return Ok(());
    }
    for constraint in constraints {
        let Some(refer) = constraint.refer else { continue };
        let acts = |action: Option<ReferOptionType>| action.unwrap_or_default() != ReferOptionType::NoOption;
        if acts(refer.on_delete) || acts(refer.on_update) {
            check(&|col| {
                constraint
                    .keys
                    .iter()
                    .any(|key| matches!(key, IndexPart::Column { name, .. } if name.go_lower_eq(col)))
            })?;
        }
    }
    Ok(())
}

/// Go `buildConstraintInfo`. The restored expression's plain string literals
/// carry `character_set_connection`, as in the AST the session parsed.
///
/// # Errors
///
/// 1059 for a name too long.
#[allow(clippy::too_many_arguments)]
pub fn build_constraint_info(
    ctx: &tidb_metabuild::Context,
    tbl_info: &TableInfo,
    depended_cols: &[String],
    name: &str,
    expr: &Expr,
    enforced: bool,
    in_column: bool,
    state: SchemaState,
) -> Result<ConstraintInfo, MysqlError> {
    if name.len() > MAX_CONSTRAINT_IDENTIFIER_LEN {
        return Err(refused(
            &tidb_dbterror::ERR_TOO_LONG_IDENT,
            format!("Identifier name '{name}' is too long"),
        ));
    }
    Ok(ConstraintInfo {
        id: 0,
        name: CiString::from(name),
        table: tbl_info.name.clone(),
        constraint_cols: depended_cols.iter().map(|col| CiString::from(col.as_str())).collect::<Vec<_>>().into(),
        enforced,
        in_column,
        expr_string: expr.restore_with_flags_and_string_charset(
            tidb_table::generated_column::generated_restore_flags(),
            ctx.get_expr_ctx().get_charset_info().0,
        ),
        state,
    })
}

/// Go `table.IfCheckConstraintExprBoolType`, `expr` being the expression
/// `info` stores.
///
/// # Errors
///
/// 3812 for a non-boolean expression, or the expression's own error.
pub fn if_check_constraint_expr_bool_type(
    ctx: &tidb_metabuild::Context,
    info: &ConstraintInfo,
    expr: &Expr,
    table_info: &TableInfo,
) -> Result<(), MysqlError> {
    let (names, types): (Vec<_>, Vec<_>) = table_info
        .columns
        .iter_deref()
        .filter_map(|column| {
            let column = column.read();
            (column.state == SchemaState::PUBLIC && !column.hidden).then(|| column.name_and_type())
        })
        .unzip();
    let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
    let mut resolver = tidb_table::generated_column::TableColumnResolver::with_like_default_escape(
        &names,
        &types,
        eval_ctx.time_zone(),
        eval_ctx.like_default_escape(),
    )
    .with_source_table(table_info.name.original())
    .without_cast_array();
    if let Some(database) = eval_ctx.current_database() {
        resolver = resolver.with_current_database(&database);
    }
    let built = tidb_expr::column_resolver::rewrite_expr_resolved(expr, &resolver)
        .map_err(|error| error.to_mysql_error())?;
    if !built.static_type().is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::IS_BOOLEAN)) {
        return Err(refused(
            &tidb_dbterror::ERR_NON_BOOLEAN_EXPR_FOR_CHECK_CONSTRAINT,
            format!(
                "An expression of non-boolean type specified to a check constraint '{}'.",
                info.name.original()
            ),
        ));
    }
    Ok(())
}

/// Go `findDependentColsInExpr`: the lowercase name of every column the
/// expression mentions, whether or not it exists.
#[must_use]
pub fn find_dependent_cols_in_expr(expression: &Expr) -> Vec<String> {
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
pub(crate) fn check_column_dependencies(
    name: &str,
    in_column: &str,
    dependencies: &[String],
    expr: &Expr,
) -> Result<(), MysqlError> {
    match dependencies {
        [] if matches!(expr, Expr::Bool(_)) => Ok(()),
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

/// Go `table.IsSupportedExpr`: a CHECK calls no non-deterministic function
/// and reads no variable, subquery or DEFAULT.
///
/// # Errors
///
/// 3814, 3815 or 3816, naming the constraint.
pub fn is_supported_expr(name: &str, expression: &Expr) -> Result<(), MysqlError> {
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
            | "embed_text"
    )
}

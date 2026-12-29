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

//! A column whose value comes from an EXPRESSION rather than from the row
//! bytes: `GENERATED ALWAYS AS (<expr>) VIRTUAL | STORED`.
//!
//! Mirrors Go `pkg/ddl/generated_column.go` (`verifyColumnGeneration`,
//! `findDependedColumnNames`, `checkDependedColExist`) for the DDL-time
//! validation, and `pkg/table/column.go` +
//! `pkg/expression/column.go`'s `GeneratedExpr` for what the value IS.
//!
//! # The one rule, and why there is no second one
//!
//! A generated column is an ordinary column whose value source is an
//! expression instead of the stored bytes. Everything that follows is that
//! single statement applied consistently, NOT a family of special cases:
//!
//! * The value is computed from the row by the statement that writes it
//!   (the mutation caller of `materialize_with`). An expression may only
//!   read non-generated columns and generated columns defined EARLIER, so a
//!   left-to-right pass sees the final converted values. That is
//!   what keeps a `STORED` column from going stale after an `UPDATE` to its
//!   dependency: the update writes a freshly computed row, never a patched
//!   one. "Whenever the row is written" is stronger than it sounds -- the
//!   recomputation has to happen before anything READS the new row, not
//!   merely before the bytes are encoded, because the referential operators
//!   run over the staged row. An `UPDATE` that recomputed only inside the
//!   encoder left the foreign-key layer comparing a generated value against
//!   its own stale copy, so a referenced key looked unchanged and the
//!   `ON UPDATE CASCADE` that should have repointed the children never fired.
//! * `STORED` writes that value into the row bytes; `VIRTUAL` does not
//!   ([`is_virtual`] drives the encoder's skip list, exactly as the handle
//!   columns are skipped). On the way back a virtual column is therefore
//!   restored by evaluation in the reading statement's context.
//! * An index over a generated column is built from the materialized row, so
//!   it stores the computed value with no index-specific code at all. An index
//!   backfill uses the row decoder's separate evaluation and conversion
//!   contract rather than an INSERT statement's NULL/error policy.
//! * The expression is evaluated under the SQL MODE of the statement that
//!   writes the row, exactly as every other expression of that statement is
//!   (the mutation caller's `ctx`). There is no separate rule for generated
//!   columns and no special case per condition: `100/a` over `a = 0` fails the
//!   write with 1365 under `ERROR_FOR_DIVISION_BY_ZERO` and stores NULL
//!   without it, because that is what `errctx.ErrGroupDividedByZero` says for
//!   an `INSERT`/`UPDATE`/`DELETE`. Evaluating with no context at all made
//!   that flag unreachable, which turned every such write into a silently
//!   stored NULL. A READ evaluates at the query level instead -- also not a
//!   special case, just the level Go's `SELECT` carries -- so restoring a
//!   virtual column warns and reads NULL.
//!
//! Mutation policy belongs to the statement owner. INSERT, UPDATE and ODKU
//! use the shared column-cast/error/NULL handlers before storage and constraints
//! consume the row. Table insert/update do not evaluate it again: warnings and
//! expression evaluation are observable effects, even when values are unchanged.
//! Row decoding and ANALYZE use the shared raw column cast with their own
//! type flags. Virtual readers additionally clip unsigned values and replace
//! constrained NULLs; general row decoding keeps Go's separate contract.
//! Shared column casting also retains documented datatype/error-identity gaps.
//!
//! # What Go refuses, and this refuses with it
//!
//! `verifyColumnGeneration`: a dependency that is not a column of the table
//! is `ErrBadField` (1054, `Unknown column 'z' in 'generated column
//! function'`), and a dependency on a generated column defined at or after
//! this one is `ErrGeneratedColumnNonPrior` (3107). A dependency on a
//! NON-generated column defined later is ACCEPTED -- captured from Go, where
//! `create table t (a int, b int as (c+1), c int)` succeeds.
//!
//! Not modelled (refused loudly rather than accepted wrongly): an expression
//! this tier's rewriter cannot build, which covers Go's 3102
//! `ErrGeneratedColumnFunctionIsNotAllowed` cases (`rand()`, `@x`,
//! `@@max_connections`, a subquery) along with functions simply not ported
//! yet.
//!
//! # Planner substitution
//!
//! Go rewrites a predicate like `a+1=3` into the indexed virtual generated
//! column that stores `a+1`, so the index can serve the query
//! (`pkg/planner/core/rule_generate_column_substitute.go`). The catalog bridge
//! retains each virtual generated column's AST; `PlanBuilder` resolves that
//! AST against the complete newborn `DataSource` schema and attaches the
//! resulting expression to the planner column. The ordinary
//! `GcSubstituter` rule then performs Go's typed expression comparison and
//! schema-presence checks. Execution does not carry a second substitution
//! path.


use tidb_terror::MysqlError;

use tidb_datatype::FieldType;

/// Go `expression.IllegalFunctions4GeneratedColumns`.
const DISALLOWED_FUNCTIONS: &[&str] = &[
    "benchmark",
    "connection_id",
    "curdate",
    "current_date",
    "current_resource_group",
    "current_role",
    "current_time",
    "current_timestamp",
    "current_user",
    "curtime",
    "database",
    "found_rows",
    "get_lock",
    "getvar",
    "is_free_lock",
    "is_used_lock",
    "json_merge",
    "last_insert_id",
    "load_file",
    "localtime",
    "localtimestamp",
    "name_const",
    "now",
    "rand",
    "random_bytes",
    "release_all_locks",
    "release_lock",
    "row_count",
    "row",
    "schema",
    "session_user",
    "setvar",
    "sleep",
    "sysdate",
    "system_user",
    "tidb_bounded_staleness",
    "tidb_current_tso",
    "tidb_is_ddl_owner",
    "tidb_row_checksum",
    "tidb_version",
    "unix_timestamp",
    "user",
    "utc_date",
    "utc_time",
    "utc_timestamp",
    "uuid",
    "uuid_v4",
    "uuid_v7",
    "uuid_short",
    "values",
    "version",
    "version_with_update",
];

/// Whether `name` may not appear in a generated column (Go
/// `expression.IllegalFunctions4GeneratedColumns`).
pub fn is_disallowed_generated_function(name: &str) -> bool {
    DISALLOWED_FUNCTIONS
        .iter()
        .any(|blocked| name.eq_ignore_ascii_case(blocked))
}


use tidb_table::generated_column::*;

/// Go `findDependedColumnNames` over `FindColumnNamesInExpr`: whether the
/// column is generated, and the `Name.L` of every column its expression
/// names, in first-seen order. A qualifier naming another database is 1102,
/// another table 1103.
pub fn find_depended_column_names(
    schema: &str,
    table: &str,
    def: &tidb_ast::ColumnDef,
) -> Result<(bool, Vec<String>), MysqlError> {
    use tidb_hack::GoCaseCompare;

    let Some(tidb_ast::ColumnOption::Generated { expression, .. }) = def
        .options
        .iter()
        .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
    else {
        return Ok((false, Vec::new()));
    };
    let mut dependences = Vec::new();
    visit_column_paths(expression, &mut |path| {
        let (db, tbl, column) = match path {
            [column] => (None, None, column),
            [tbl, column] => (None, Some(tbl), column),
            [db, tbl, column, ..] => (Some(db), Some(tbl), column),
            [] => return Ok(()),
        };
        if let Some(db) = db.filter(|db| !db.is_empty() && !schema.is_empty()) {
            if !db.go_lower_eq(schema) {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_DB_NAME
                        .gen_with_stack_by_args(&[db.as_str().into()]),
                ));
            }
        }
        if let Some(tbl) = tbl.filter(|tbl| !tbl.is_empty() && !table.is_empty()) {
            if !tbl.go_lower_eq(table) {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_TABLE_NAME
                        .gen_with_stack_by_args(&[tbl.as_str().into()]),
                ));
            }
        }
        let column = tidb_mysql::to_lowercase_cow(column);
        if !dependences.iter().any(|seen| seen == column.as_ref()) {
            dependences.push(column.into_owned());
        }
        Ok(())
    })?;
    Ok((true, dependences))
}

/// Visit column paths in AST order. Arithmetic trees can be read directly;
/// the general AST visitor also traverses nested statements and subqueries.
pub(crate) fn visit_column_paths(
    expr: &tidb_ast::Expr,
    visit: &mut impl FnMut(&[tidb_ast::Name]) -> Result<(), MysqlError>,
) -> Result<(), MysqlError> {
    use tidb_ast::{Expr, Visitable, Visitor};

    struct ColumnVisitor<'a, F> {
        visit: &'a mut F,
        result: Result<(), MysqlError>,
    }
    impl<F: FnMut(&[tidb_ast::Name]) -> Result<(), MysqlError>> Visitor for ColumnVisitor<'_, F> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            if let Some(Expr::Column(path)) = node.downcast_ref::<Expr>() {
                self.result = (self.visit)(path);
                return true;
            }
            false
        }

        fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
            self.result.is_ok()
        }
    }
    match expr {
        Expr::Column(path) => visit(path),
        Expr::Binary(_, left, right) => {
            visit_column_paths(left, visit)?;
            visit_column_paths(right, visit)
        }
        Expr::Paren(inner) | Expr::Unary(_, inner) => visit_column_paths(inner, visit),
        _ => {
            let mut visitor = ColumnVisitor { visit, result: Ok(()) };
            expr.clone().accept(&mut visitor);
            visitor.result
        }
    }
}

/// Go `checkAutoIncrementRef`: a generated column reads no AUTO_INCREMENT
/// column.
///
/// # Errors
///
/// 3109 naming `name`.
pub fn check_auto_increment_ref(
    name: &str,
    dependencies: &[String],
    tb_info: &tidb_model::TableInfo,
) -> Result<(), MysqlError> {
    match tb_info.get_auto_increment_col_info() {
        Some(column) if dependencies.iter().any(|col| col == column.read().name.lowercase()) => {
            Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_GENERATED_COLUMN_REF_AUTO_INC.gen_with_stack_by_args(&[name.into()]),
            ))
        }
        _ => Ok(()),
    }
}

/// Go `checkDependedColExist` over the table's `Cols()`.
fn check_depended_col_exist(depend_cols: &[String], tb_info: &tidb_model::TableInfo) -> Result<(), MysqlError> {
    let visible = |name: &str| tb_info.find_public_column_by_name(name).is_some_and(|column| !column.read().hidden);
    match depend_cols.iter().find(|name| !visible(name)) {
        None => Ok(()),
        Some(name) => Err(bad_generated_column_field(name)),
    }
}

/// Go `ErrBadField.GenWithStackByArgs(name, "generated column function")`.
fn bad_generated_column_field(name: &str) -> MysqlError {
    MysqlError::from_terror(
        &tidb_dbterror::ERR_BAD_FIELD.gen_with_stack_by_args(&[name.into(), "generated column function".into()]),
    )
}

/// Go `verifyColumnGenerationSingle`, of a column to be added at `position`:
/// it can refer only to generated columns defined prior to it.
fn verify_column_generation_single(
    depend_col_names: &[String],
    tb_info: &tidb_model::TableInfo,
    position: &tidb_ast::ColumnPosition,
) -> Result<(), MysqlError> {
    let pos = find_position_relative_column(tb_info, position)?;
    for col in tb_info.columns.iter_deref() {
        let col = col.read();
        if col.state == tidb_model::SchemaState::PUBLIC
            && col.is_generated()
            && col.offset >= pos
            && depend_col_names.iter().any(|name| name == col.name.lowercase())
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR.gen_with_stack_by_args(&[]),
            ));
        }
    }
    Ok(())
}

/// Go `findPositionRelativeColumn`.
fn find_position_relative_column(
    tb_info: &tidb_model::TableInfo,
    pos: &tidb_ast::ColumnPosition,
) -> Result<i64, MysqlError> {
    match pos {
        // The column's position is the columns' length, which means appending.
        tidb_ast::ColumnPosition::Default => Ok(tb_info.columns.len() as i64),
        tidb_ast::ColumnPosition::First => Ok(0),
        tidb_ast::ColumnPosition::After(path) => {
            let name = path.last().map(|name| tidb_hack::go_to_lower(name)).unwrap_or_default();
            match tb_info.find_public_column_by_name(&name) {
                // Inserted position is after the mentioned column.
                Some(col) => Ok(col.read().offset + 1),
                None => Err(bad_generated_column_field(&tidb_ast::ColumnName::from_path(path).to_string())),
            }
        }
    }
}

/// Go `CreateNewColumn`'s validation of a generated column's expression.
///
/// # Errors
///
/// What Go's checks refuse, in their order.
pub(crate) fn check_new_generated_column(
    ctx: &tidb_metabuild::Context,
    schema: &str,
    tb_info: &tidb_model::TableInfo,
    column: &tidb_ast::ColumnDef,
    expr: &tidb_ast::Expr,
    stored: bool,
    position: &tidb_ast::ColumnPosition,
) -> crate::table_info_build::Refusal<()> {
    let name = tidb_hack::go_to_lower(&column.name);
    crate::expression_index::check_illegal_fn_4_generated(ctx, tb_info, &name, crate::expression_index::GenType::Column, expr)?;
    if stored {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN
                .gen_with_stack_by_args(&["Adding generated stored column through ALTER TABLE".into()]),
        )
        .into());
    }
    let (_, depend_col_names) = find_depended_column_names(schema, tb_info.name.original(), column)?;
    if !ctx.enable_auto_increment_in_generated() {
        check_auto_increment_ref(&name, &depend_col_names, tb_info)?;
    }
    check_depended_col_exist(&depend_col_names, tb_info)?;
    verify_column_generation_single(&depend_col_names, tb_info, position)?;
    let eval_ctx = ctx.get_expr_ctx().get_eval_ctx();
    check_generated_column_exprs(tb_info, &[expr], &eval_ctx.time_zone(), eval_ctx.like_default_escape())
        .map_err(crate::table_info_build::generated_column_admission_error)
}

/// Go `normalizeGeneratedColumnWeekMode` (`generated_column.go`,
/// 3189a0ef128): every one-argument `WEEK(...)` gets the DDL session's
/// `default_week_format` as its explicit mode, so later evaluation and index
/// maintenance do not depend on the executing session. The caller's tree is
/// untouched; one without such a call comes back borrowed.
#[must_use]
pub fn normalize_generated_column_week_mode(default_week_format: i64, expr: &tidb_ast::Expr) -> std::borrow::Cow<'_, tidb_ast::Expr> {
    struct WeekModeVisitor {
        mode: i64,
        found: bool,
    }
    impl tidb_ast::Visitor for WeekModeVisitor {
        fn enter(&mut self, _node: &mut dyn std::any::Any) -> bool {
            false
        }

        // Go appends after visiting the original arguments.
        fn leave(&mut self, node: &mut dyn std::any::Any) -> bool {
            if let Some(tidb_ast::Expr::Func { name, args, .. }) = node.downcast_mut::<tidb_ast::Expr>() {
                if name.eq_ignore_ascii_case("week") && args.len() == 1 {
                    args.push(tidb_ast::Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&self.mode)));
                    self.found = true;
                }
            }
            true
        }
    }
    let mut normalized = expr.clone();
    let mut visitor = WeekModeVisitor { mode: default_week_format, found: false };
    tidb_ast::Visitable::accept(&mut normalized, &mut visitor);
    if visitor.found {
        std::borrow::Cow::Owned(normalized)
    } else {
        std::borrow::Cow::Borrowed(expr)
    }
}

/// Go `checkGeneratedColumnExprs` (2cceb0728ea): builds new generated
/// expressions against the table's public column types before the DDL
/// persists them, over a flat schema so an older invalid virtual expression
/// does not block replacing it.
///
/// # Errors
/// Go `BuildSimpleExpr`'s error, such as 3146 for a non-JSON argument.
pub fn check_generated_column_exprs(
    table: &tidb_model::TableInfo,
    exprs: &[&tidb_ast::Expr],
    zone: &tidb_datatype::SessionTimeZone,
    like_default_escape: u8,
) -> Result<(), GeneratedDdlError> {
    if exprs.is_empty() {
        return Ok(());
    }
    let columns: Vec<_> = table
        .columns
        .iter_deref()
        .filter(|column| column.read().state == tidb_model::SchemaState::PUBLIC)
        .collect();
    let (names, types): (Vec<String>, Vec<FieldType>) = columns
        .iter()
        .map(|column| column.read().name_and_type())
        .unzip();
    let defaults = |offset: usize, zone: &tidb_datatype::SessionTimeZone| {
        tidb_table::table_from_meta::default_value_from_meta(
            table.name.original(),
            &columns[offset].read(),
            zone,
        )
    };
    for expr in exprs {
        resolve_generated_expr(expr, false, &names, &types, zone, like_default_escape, Some(&defaults))?;
    }
    Ok(())
}

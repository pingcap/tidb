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
fn visit_column_paths(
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

/// Go `columnDefToCol`'s generated arm plus `verifyColumnGeneration`: turns
/// the parsed column definitions into one `Option<GeneratedColumn>` per
/// column, refusing exactly what Go refuses.
///
/// `names` and `types` are the table's columns in definition order, so the
/// built expressions index the row the write and read paths use directly.
pub fn build_generated_columns(
    defs: &[tidb_ast::ColumnDef],
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<Vec<Option<GeneratedColumn>>, GeneratedDdlError> {
    build_generated_columns_with_like_default_escape(
        defs,
        names,
        types,
        zone,
        b'\\',
        false,
        tidb_mysql::DefaultCharset,
    )
}

/// Statement-aware generated-column builder. The implicit `LIKE` escape is
/// captured with the DDL statement and retained by its expression cache;
/// `connection_charset` is the DDL session's `character_set_connection`,
/// which Go's parser gave every plain string literal of the expression and
/// which its restored text therefore writes as the `_charset` introducer.
pub fn build_generated_columns_with_like_default_escape(
    defs: &[tidb_ast::ColumnDef],
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
    like_default_escape: u8,
    auto_increment_in_generated: bool,
    connection_charset: &str,
) -> Result<Vec<Option<GeneratedColumn>>, GeneratedDdlError> {
    // Which columns are generated has to be known before any expression is
    // validated, because the 3107 check asks about the column it READS.
    let generated_at: Vec<bool> = defs
        .iter()
        .map(|def| {
            def.options
                .iter()
                .any(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        })
        .collect();

    let mut built = Vec::with_capacity(defs.len());
    let mut dependencies_at = Vec::new();
    for (position, def) in defs.iter().enumerate() {
        let Some(tidb_ast::ColumnOption::Generated {
            expression, stored, ..
        }) = def
            .options
            .iter()
            .find(|option| matches!(option, tidb_ast::ColumnOption::Generated { .. }))
        else {
            built.push(None);
            continue;
        };
        crate::expression_index::check_illegal_fn_4_generated(
            &tidb_hack::go_to_lower(&def.name),
            crate::expression_index::GenType::Column,
            expression,
        )
        .map_err(GeneratedDdlError::IllegalFunction)?;
        let resolver = TableColumnResolver::with_like_default_escape(
            names,
            types,
            zone.clone(),
            like_default_escape,
        );
        let expr = tidb_expr::column_resolver::rewrite_expr_resolved(expression, &resolver)
            .map_err(|error| rewrite_error(error, resolver.missing_name()))?;
        // A rewrite can succeed while an unrelated branch of the tree failed
        // to resolve only if the resolver was never consulted, so the missing
        // name is still the authority on 1054.
        if let Some(name) = resolver.missing_name() {
            return Err(GeneratedDdlError::UnknownDependency(name));
        }
        dependencies_at.push((position, resolver.dependencies()));
        built.push(Some(GeneratedColumnDefinition {
            expr_text: expression.restore_with_flags_and_string_charset(
                generated_restore_flags(),
                connection_charset,
            ),
            stored: *stored,
            expr,
            dependencies: resolver.dependency_names(),
            source: expression.clone(),
            build_zone: zone.clone(),
            build_like_default_escape: like_default_escape,
            zone_sensitive: resolver.zone_was_read(),
            like_default_escape_sensitive: resolver.like_default_escape_was_read(),
        }.into()));
    }
    // Go `checkGeneratedColumn`: once every column is read, a generated
    // column may not read the AUTO_INCREMENT column unless
    // `tidb_enable_auto_increment_in_generated` allows it ...
    let auto_increment = defs.iter().rposition(|def| {
        def.options
            .iter()
            .any(|option| matches!(option, tidb_ast::ColumnOption::AutoIncrement))
    });
    if let Some(auto_increment) = auto_increment.filter(|_| !auto_increment_in_generated) {
        if let Some((position, _)) = dependencies_at
            .iter()
            .find(|(_, dependencies)| dependencies.contains(&auto_increment))
        {
            return Err(GeneratedDdlError::RefAutoInc(tidb_hack::go_to_lower(
                &defs[*position].name,
            )));
        }
    }
    // ... and `verifyColumnGeneration`: a generated column may refer only to
    // generated columns occurring EARLIER. A later NON-generated column is
    // fine -- captured from Go, `create table t (a int, b int as (c+1), c
    // int)` is accepted.
    for (position, dependencies) in &dependencies_at {
        if dependencies
            .iter()
            .any(|dependency| generated_at[*dependency] && *position <= *dependency)
        {
            return Err(GeneratedDdlError::NonPrior);
        }
    }
    Ok(built)
}

/// Builds ONE generated column for `ALTER TABLE ... ADD COLUMN <name> <type>
/// AS (expr) VIRTUAL`, against the supplied existing-column namespace.
///
/// `names`/`types` are normally the table's complete current columns. The
/// caller performs Go's position-sensitive `verifyColumnGenerationSingle`
/// check after this build, because resolving against the full namespace is
/// what preserves Go's 1054-before-3107 validation order. Unit callers that
/// intentionally provide only preceding columns still get the same builder
/// behavior and can rely on construction to make prior-order valid.
///
/// STORED is the caller's refusal, not this function's: Go answers 3106
/// `'Adding generated stored column through ALTER TABLE' is not supported for
/// generated columns.` before any expression is built (captured).
pub fn build_added_generated_column(
    name: &str,
    expression: &tidb_ast::Expr,
    stored: bool,
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<GeneratedColumn, GeneratedDdlError> {
    build_added_generated_column_with_like_default_escape(
        name,
        expression,
        stored,
        names,
        types,
        zone,
        b'\\',
        tidb_mysql::DefaultCharset,
    )
}

/// Statement-aware form of [`build_added_generated_column`];
/// `connection_charset` as for
/// [`build_generated_columns_with_like_default_escape`].
#[allow(clippy::too_many_arguments)]
pub fn build_added_generated_column_with_like_default_escape(
    name: &str,
    expression: &tidb_ast::Expr,
    stored: bool,
    names: &[String],
    types: &[FieldType],
    zone: &tidb_datatype::SessionTimeZone,
    like_default_escape: u8,
    connection_charset: &str,
) -> Result<GeneratedColumn, GeneratedDdlError> {
    crate::expression_index::check_illegal_fn_4_generated(
        &tidb_hack::go_to_lower(name),
        crate::expression_index::GenType::Column,
        expression,
    )
    .map_err(GeneratedDdlError::IllegalFunction)?;
    let mut generated =
        resolve_generated_expr(expression, stored, names, types, zone, like_default_escape, None)?;
    generated.expr_text = expression
        .restore_with_flags_and_string_charset(generated_restore_flags(), connection_charset);
    Ok(generated)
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
        .map(|column| {
            let column = column.read();
            (column.name.original().to_owned(), column.field_type.clone())
        })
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

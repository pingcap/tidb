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

//! `CREATE VIEW` / `DROP VIEW` execution.
//!
//! Go stores a view as a `model.TableInfo` carrying a `model.ViewInfo`, whose
//! `SelectStmt` is the body as the planner left it: `buildDDL` builds the body
//! with `canExpandAST` (`tidb_planner::plan_builder::create_view`), which
//! unfolds every `*`, aliases every field and resolves GROUP BY / HAVING /
//! ORDER BY in the AST, and `ddl.BuildViewInfo` restores that AST. That text
//! is what `SHOW CREATE VIEW` and `information_schema.views.VIEW_DEFINITION`
//! print, and what a read of the view parses and builds again
//! (`BuildDataSourceFromView`). This module is the executor and DDL half:
//! `preprocess`, the DDL checks, and `BuildViewInfo`.
//!
//! NOT MODELLED (documented): enforcing `WITH CHECK OPTION` on write-through
//! (the mode is stored and reported, and writes through a view are refused
//! outright, which is the only place the check would apply), and `ALGORITHM =
//! MERGE`'s effect on planning.

use crate::driver::DriverError;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_ast::{CreateViewStmt, QueryStmt, SetOprTermBody, Stmt};
use tidb_datatype::FieldType;

/// Resolves a `CREATE VIEW` into the `TableInfo` it would register, without
/// registering it: the shared first half of [`run_create_view_in`], split out
/// so the cluster DDL route can validate and settle a view's columns against
/// this node's catalog before publishing the definition to the cluster's
/// meta — Go's shape, where `executeCreateView` preprocesses the body in the
/// executor and hands DDL a finished `TableInfo`.
///
/// Returns the database and the view's metadata.
pub fn resolve_view_definition(
    create: &CreateViewStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(String, tidb_model::TableInfo), DriverError> {
    let (database, name) = tidb_infoschema::split_table_path_pub(&create.name, current_db)?;
    let (database, name) = (database.to_owned(), name.to_owned());
    let mut create = create.clone();
    // Go `preprocess`: `checkCreateViewWithSelect` turns the lock of each
    // SELECT of the body into `SelectLockNone`, and `handleTableName` gives
    // every unqualified table name the current database.
    let locked_terms = check_create_view_with_select(&mut create.query)?;
    tidb_planner::preprocess::handle_table_name(&mut create, current_db).map_err(|_| {
        DriverError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]))
    })?;
    // Go `buildDDL` builds the body and reads its schema; the body never runs
    // (a view over a large table must not scan it at CREATE time).
    crate::driver::build_create_view(&mut create, &database, catalog, current_db, ctx)?;
    // Go `buildDDL`: `CURRENT_USER` becomes the session's user.
    let definer = match ctx.session_user() {
        Some(user) if create.definer.current_user => user.clone(),
        _ => tidb_parser::auth::UserIdentity {
            username: create.definer.user.clone(),
            hostname: create.definer.host.clone(),
            current_user: create.definer.current_user,
            ..tidb_parser::auth::UserIdentity::default()
        },
    };
    let (character_set_client, collation_connection) = ctx.connection_charset_info();
    let mut select_stmt = build_view_info_select(&create.query, &locked_terms, character_set_client);
    // Go installs the view's `TableInfo` as read back from meta JSON: each
    // byte of the stored body and column names that is not UTF-8 becomes
    // U+FFFD.
    tidb_table::tables::table_meta::go_json_text_round_trip(&mut select_stmt);
    for column in &mut create.columns {
        tidb_table::tables::table_meta::go_json_text_round_trip(column);
    }
    let info = build_view_table_info(
        &name,
        create.columns.iter().map(String::as_str),
        character_set_client,
        collation_connection,
        tidb_model::table::ViewInfo {
            algorithm: create.algorithm,
            definer: Some(Box::new(definer)),
            security: create.security,
            select_stmt,
            // `CASCADED` when none is written.
            check_option: create.check_option,
            ..tidb_model::table::ViewInfo::default()
        },
    );
    Ok((database, info))
}

/// Go `checkCreateViewWithSelect`
/// ([`tidb_planner::preprocess::check_create_view_with_select`]).
///
/// # Errors
///
/// `ErrViewSelectClause` for a SELECT with `INTO OUTFILE`.
pub fn check_create_view_with_select(query: &mut QueryStmt) -> Result<Vec<bool>, DriverError> {
    tidb_planner::preprocess::check_create_view_with_select(query).map_err(crate::driver::planner_error_to_driver)
}

/// The SELECTs [`check_create_view_with_select`] visits, in its order, which
/// is also the order their text appears in the restored body.
fn body_selects(query: &QueryStmt) -> Vec<&tidb_ast::SelectStmt> {
    fn set_opr_selects<'a>(
        set_opr: &'a tidb_ast::SetOprStmt,
        out: &mut Vec<&'a tidb_ast::SelectStmt>,
    ) {
        for term in &set_opr.terms {
            match &term.body {
                SetOprTermBody::Select(select) => out.push(select),
                SetOprTermBody::Nested(nested) => set_opr_selects(nested, out),
            }
        }
    }
    let mut out = Vec::new();
    match query {
        QueryStmt::Select(select) => out.push(select.as_ref()),
        QueryStmt::SetOpr(set_opr) => set_opr_selects(set_opr, &mut out),
    }
    out
}

/// Go `ddl.BuildViewInfo`'s `SelectStmt`: the body restored with
/// `RestoreStringSingleQuotes | RestoreKeyWordUppercase |
/// RestoreNameBackQuotes`. `connection_charset` is the CREATE VIEW session's
/// `character_set_connection`: Go's parser typed each plain string literal of
/// the body with it, so the stored text writes it as the `_charset`
/// introducer (`_LATIN1'v'`).
///
/// A `SelectStmt` restores a lock info set to `SelectLockNone` as a space
/// followed by nothing, so each SELECT [`check_create_view_with_select`]
/// unlocked keeps a trailing space where its clause was.
fn build_view_info_select(
    query: &QueryStmt,
    locked_terms: &[bool],
    connection_charset: &str,
) -> String {
    let restore_context =
        tidb_ast::RestoreContext::default().with_string_charset(connection_charset);
    let mut text =
        Stmt::Query(tidb_ast::NodeBox::new(query.clone())).restore_with_context(&restore_context);
    if let QueryStmt::Select(_) = query {
        if locked_terms.first().copied().unwrap_or(false) {
            text.push(' ');
        }
        return text;
    }
    let mut cursor = 0;
    for (select, locked) in body_selects(query).into_iter().zip(locked_terms) {
        let term_text = Stmt::Query(tidb_ast::NodeBox::new(QueryStmt::Select(Box::new(
            select.clone(),
        ))))
        .restore_with_context(&restore_context);
        let Some(found) = text[cursor..].find(&term_text) else {
            continue;
        };
        cursor += found + term_text.len();
        if *locked {
            text.insert(cursor, ' ');
            cursor += 1;
        }
    }
    text
}

/// Go `tryFillViewColumnType`: the columns of `view` with the types its body
/// produces NOW, by building the view as a data source
/// (`BuildDataSourceFromView`), so an `ALTER TABLE base MODIFY COLUMN`
/// underneath a view shows through on the next read. A column the build does
/// not name keeps its stored type, and `VAR_STRING` reads `VARCHAR`.
///
/// Go builds it in a system session (`runWithSystemSession`), see
/// [`crate::StmtContext::for_system_session`].
///
/// # Errors
/// A body that no longer resolves: `ErrViewInvalid` for most.
pub fn try_fill_view_column_type(
    view: &tidb_model::TableInfo,
    database: &str,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<tidb_model::ColumnInfo>, DriverError> {
    let mut columns: Vec<tidb_model::ColumnInfo> = view.columns.iter_deref().map(|column| column.read().clone()).collect();
    for (column, planned) in columns.iter_mut().zip(planned_view_column_types(view, database, catalog, ctx)?) {
        if let Some(planned) = planned {
            column.field_type = planned;
        }
        if column.field_type.code() == tidb_datatype::FieldTypeCode::VarString {
            column.field_type.set_code(tidb_datatype::FieldTypeCode::Varchar);
        }
    }
    Ok(columns)
}

/// The type the body of `view` gives each of its columns; `None` for one the
/// body does not name.
///
/// # Errors
/// A body that no longer resolves: `ErrViewInvalid` for most.
pub(crate) fn planned_view_column_types(
    view: &tidb_model::TableInfo,
    database: &str,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Vec<Option<FieldType>>, DriverError> {
    let names: Vec<String> = view.columns.iter_deref().map(|column| column.read().name.original().to_owned()).collect();
    let hooks = crate::driver_hooks(catalog);
    tidb_planner::statement_plan::view_column_types(&hooks, database, view.name.original(), &names, catalog, &ctx.for_system_session())
        .map_err(crate::driver::planner_error_to_driver)
}

/// Go `executor.CreateView`'s `BuildTableInfo` of the view `view`: a column
/// has a name and no type.
pub fn build_view_table_info<'a>(
    name: &str,
    columns: impl Iterator<Item = &'a str>,
    charset: &str,
    collate: &str,
    view: tidb_model::table::ViewInfo,
) -> tidb_model::TableInfo {
    let columns: Vec<_> = (0i64..)
        .zip(columns)
        .map(|(offset, name)| tidb_model::ColumnInfo {
            id: offset + 1,
            name: tidb_ast::CiString::new(name),
            offset,
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::ColumnInfo::default()
        })
        .collect();
    tidb_model::TableInfo {
        name: tidb_ast::CiString::new(name),
        charset: charset.to_owned(),
        collate: collate.to_owned(),
        max_column_id: columns.last().map_or(0, |column| column.id),
        columns: columns.into(),
        state: tidb_model::SchemaState::PUBLIC,
        version: tidb_model::table_info::TABLE_INFO_VERSION5,
        view: Some(tidb_model::GoShared::new(view)),
        ..tidb_model::TableInfo::default()
    }
}

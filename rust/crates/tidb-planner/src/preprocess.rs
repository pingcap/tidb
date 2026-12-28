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

//! Go `pkg/planner/core/preprocess.go`: the `preprocessor` walk
//! ([`preprocess`]), its name qualification (`handleTableName` and the CTE
//! scope, `preprocessWith`, it consults) and its grammar checks over DDL
//! statements (`checkDDLGrammar` below).

use std::any::Any;

use tidb_ast::{Visitable, Visitor};
use tidb_hack::go_to_lower;

use tidb_mysql::consts::{
    MaxBitDisplayWidth, MaxDecimalScale, MaxDecimalWidth, MaxDoublePrecisionLength,
    MaxFieldCharLength, MaxFieldVarCharLength, MaxFloatingTypeScale, MaxFloatingTypeWidth,
    MaxKeyParts, MaxTypeSetMembers,
};
use tidb_parser::auth::{HOST_NAME_MAX_LENGTH, USER_NAME_MAX_LENGTH};
use tidb_planner_core_base::PlanError;

/// Query-local CTE visibility shared by physical-table admission and PREPARE
/// database pinning. Go's preprocessWith publishes ordinary names after their
/// definition, recursive names before it, and restores the enclosing scope.
#[derive(Default)]
pub struct CteScope {
    visible: Vec<String>,
    offsets: Vec<usize>,
    recursive: Vec<bool>,
}

impl CteScope {
    /// Tracks the scope a visitor enters; call from `Visitor::enter`.
    pub fn enter(&mut self, node: &dyn Any) {
        if node.is::<tidb_ast::SelectStmt>() || node.is::<tidb_ast::SetOprStmt>() {
            self.offsets.push(self.visible.len());
        } else if let Some(with) = node.downcast_ref::<tidb_ast::WithClause>() {
            self.recursive.push(with.recursive);
        } else if let Some(cte) = node.downcast_ref::<tidb_ast::Cte>() {
            self.offsets.push(self.visible.len());
            if self.recursive.last().copied().unwrap_or(false) {
                self.visible.push(go_to_lower(&cte.name));
            }
        }
    }

    /// Tracks the scope a visitor leaves; call from `Visitor::leave`.
    pub fn leave(&mut self, node: &dyn Any) {
        if node.is::<tidb_ast::SelectStmt>() || node.is::<tidb_ast::SetOprStmt>() {
            self.visible
                .truncate(self.offsets.pop().expect("query scope entered"));
        } else if node.is::<tidb_ast::WithClause>() {
            self.recursive.pop();
        } else if let Some(cte) = node.downcast_ref::<tidb_ast::Cte>() {
            self.visible
                .truncate(self.offsets.pop().expect("CTE scope entered"));
            self.visible.push(go_to_lower(&cte.name));
        }
    }

    /// Whether `path` is an unqualified name of a CTE visible here.
    #[must_use]
    pub fn contains(&self, path: &[tidb_ast::Name]) -> bool {
        matches!(path, [name] if self.visible.contains(&go_to_lower(&name)))
    }
}

/// Go `preprocessor.stmtTp`: the kind of the statement node entered last
/// (a nested statement sets it and nothing restores it).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum StmtType {
    #[default]
    Invalid,
    Select,
    Delete,
    Update,
    Insert,
    Show,
}

/// The session facts Go's `preprocessor` reads through its `sctx`.
pub trait PreprocessContext {
    /// Go `SessionVars.CurrentDB`.
    fn current_db(&self) -> &str;
    /// Go `SessionVars.SQLMode.HasStrictMode()`, which decides whether an
    /// over-long VARCHAR is an error (`hasAutoConvertWarning`).
    fn strict_sql_mode(&self) -> bool;
    /// Go `SessionVars.SQLMode & mysql.ModeOracle`: a derived table needs no
    /// alias.
    fn oracle_sql_mode(&self) -> bool;
    /// Whether `path` names one of the session's local temporary tables
    /// (Go `checkCreateTableGrammar`'s LIKE source).
    fn is_local_temporary_table(&self, path: &[tidb_ast::Name]) -> bool;
    /// Go `checkDropTemporaryTableGrammar` for `DROP GLOBAL TEMPORARY TABLE`:
    /// whether `path` names a table that is not a global temporary table.
    ///
    /// # Errors
    ///
    /// When the catalog cannot be read.
    fn is_not_global_temporary_table(&self, path: &[tidb_ast::Name]) -> Result<bool, PlanError>;
    /// Go `SessionVars.NoopFuncsMode` (`tidb_enable_noop_functions`).
    fn noop_funcs_mode(&self) -> tidb_variable::set_hooks::NoopFuncsMode;
    /// Go `tidb_enable_shared_lock_promotion`: a shared lock is promoted to
    /// `FOR UPDATE` rather than gated.
    fn shared_lock_promotion(&self) -> bool;
    /// Go `SessionVars.User.AuthUsername` / `AuthHostname`, which a SHOW's
    /// `CURRENT_USER` becomes.
    fn auth_user(&self) -> Option<(String, String)>;
    /// Go `preprocessor`'s `inPrepare` flag: a PREPARE (or a binary-protocol
    /// execution) is being preprocessed.
    fn in_prepare(&self) -> bool;
    /// Whether the statement being executed was preprocessed at PREPARE under
    /// this schema version. Go's `planCachePreprocess` then runs no
    /// `Preprocess`, only `revalidateSQLCalcFoundRows`.
    fn preprocessed_at_prepare(&self) -> bool {
        false
    }
    /// Go `preprocessor.tableByName` for a DDL target: 1046 without a
    /// schema; a missing table is 1146, unless the account holds no
    /// privilege at all on it, which answers 1142 naming `verb`.
    ///
    /// # Errors
    ///
    /// The lookup's refusal.
    fn table_by_name(&self, path: &[tidb_ast::Name], verb: &'static str) -> Result<(), PlanError>;
    /// Go `handleTableName` under `inSequenceFunction`:
    /// [`Self::table_by_name`], and 1347 for another kind of object.
    ///
    /// # Errors
    ///
    /// The lookup's refusal.
    fn sequence_by_name(&self, path: &[tidb_ast::Name], verb: &'static str) -> Result<(), PlanError>;
    /// Go `checkCreateTableGrammar`'s `TableByName` of a LIKE source: its
    /// `TableInfo` (`None` for a view or sequence, which
    /// `CreateTableWithLike` refuses later).
    ///
    /// # Errors
    ///
    /// 1046 without a schema, 1146 when the source is missing.
    fn like_source_info(
        &self,
        path: &[tidb_ast::Name],
    ) -> Result<Option<tidb_model::GoShared<tidb_model::TableInfo>>, PlanError>;
    /// Go `p.ensureInfoSchema().SchemaByName(db)` (bf712cf67f6): the
    /// database's stored name when it exists and is read-only in the
    /// statement's schema.
    fn read_only_schema(&self, _db: &str) -> Option<String> {
        None
    }
    /// Go `GetLatestISWithoutSessExt().SchemaByName(db).ReadOnly`
    /// (bf712cf67f6): local temporary tables are not protected by MDL or
    /// transaction draining, so their writes read the latest flag.
    fn latest_read_only_schema(&self, _db: &str) -> Option<String> {
        None
    }
    /// Go `privilege.CanWriteReadOnlySchema(sctx, db)` (bf712cf67f6).
    fn can_write_read_only_schema(&self, _db_lower: &str) -> bool {
        false
    }
    /// Go `resolveCtx.GetTableName(tbl)`'s `DBInfo` and `TableInfo` for a
    /// statement table (bf712cf67f6): the stored database name and table
    /// metadata, `None` when it does not resolve to a table (a CTE).
    fn resolved_table(&self, _path: &[tidb_ast::Name]) -> Option<(String, tidb_model::GoShared<tidb_model::TableInfo>)> {
        None
    }
}

/// [`PreprocessorReturn::table_names`]: the list a walk builds, or the one
/// a kept walk of the same statement shares with each of its executions.
#[derive(Clone, Debug)]
pub enum TableNames {
    /// Built by this walk.
    Walked(Vec<(tidb_ast::Name, tidb_ast::Name)>),
    /// A kept walk's, shared rather than copied.
    Shared(std::sync::Arc<[(tidb_ast::Name, tidb_ast::Name)]>),
}

impl Default for TableNames {
    fn default() -> Self {
        Self::Walked(Vec::new())
    }
}

impl std::ops::Deref for TableNames {
    type Target = [(tidb_ast::Name, tidb_ast::Name)];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Walked(names) => names,
            Self::Shared(names) => names,
        }
    }
}

impl TableNames {
    fn push(&mut self, name: (tidb_ast::Name, tidb_ast::Name)) {
        if let Self::Shared(shared) = self {
            *self = Self::Walked(shared.to_vec());
        }
        if let Self::Walked(names) = self {
            names.push(name);
        }
    }

    /// The list as one a kept walk shares: converted once, then shared.
    pub fn share(&mut self) -> std::sync::Arc<[(tidb_ast::Name, tidb_ast::Name)]> {
        if let Self::Walked(names) = self {
            *self = Self::Shared(std::mem::take(names).into());
        }
        match self {
            Self::Shared(names) => std::sync::Arc::clone(names),
            Self::Walked(_) => unreachable!("shared above"),
        }
    }
}

/// Go `PreprocessorReturn` and what the walk learns for its callers.
#[derive(Debug, Default)]
pub struct PreprocessorReturn {
    /// `(schema, table)` of every table reference and an INSERT's target,
    /// lowercased, in walk order (an unqualified name has an empty schema).
    pub table_names: TableNames,
    /// Whether a table reference reads `AS OF TIMESTAMP`.
    pub has_as_of: bool,
    /// Whether the walk reached a table inside or after a SELECT, wherever
    /// the SELECT stands (Go `handleTableName` under `stmtTp == TypeSelect`,
    /// which asks the stale-read processor for the statement's timestamp).
    pub select_reads_table: bool,
    /// Go `preprocessor.varsReadonly`: the user variables a SELECT reads and
    /// the statement never assigns, lowercased as the session stores them.
    pub readonly_user_vars: std::collections::HashSet<String>,
    /// Go `checkSelectNoopFuncs`' warnings under `tidb_enable_noop_functions
    /// = WARN`, in walk order.
    pub noop_warnings: Vec<PlanError>,
    /// Go `StmtCtx.IgnoreCalcFoundRows`: the statement's
    /// `SQL_CALC_FOUND_ROWS` has no native count plan and
    /// `tidb_enable_noop_functions` accepted it as a noop.
    pub ignore_calc_found_rows: bool,
    /// Go `StmtCtx.ForShareLockEnabledByNoop`.
    pub for_share_lock_enabled_by_noop: bool,
    /// Whether the statement holds a parameter marker.
    pub has_param_marker: bool,
}

impl PreprocessorReturn {
    /// Go `preprocessor.Leave`'s `*driver.ParamMarkerExpr` case, for the walk
    /// of a statement that is neither being prepared nor executed from one:
    /// a parameter marker is a syntax error there.
    ///
    /// # Errors
    ///
    /// 1149 when the statement holds a parameter marker.
    pub fn check_param_marker(&self) -> Result<(), PlanError> {
        if self.has_param_marker {
            return Err(PlanError::from(unexpected_param_marker()));
        }
        Ok(())
    }
}

fn unexpected_param_marker() -> tidb_terror::TerrorError {
    tidb_parser::parser_errors::ERR_SYNTAX.gen_with_stack("syntax error, unexpected '?'")
}

/// Go `Preprocess`: one walk of the statement that checks what the planner
/// must not see and collects what the session needs before planning. The
/// first failing node's error stops the walk, as Go's `p.err` does.
///
/// # Errors
///
/// The preprocessor's error for the first node it refuses.
pub fn preprocess(
    stmt: &mut tidb_ast::Stmt,
    ctx: &dyn PreprocessContext,
) -> Result<PreprocessorReturn, PlanError> {
    preprocess_with(stmt, ctx, false)
}

/// Go `Preprocess(..., InPrepare)`: the walk at PREPARE, then
/// `handleTableName`'s pinning of every unqualified table to the database
/// current now, so the retained statement and each EXECUTE after a `USE`
/// agree.
///
/// # Errors
///
/// The walk's error, or `ErrNoDB` for an unqualified table with no current
/// database.
pub fn preprocess_in_prepare(
    stmt: &mut tidb_ast::Stmt,
    ctx: &dyn PreprocessContext,
) -> Result<PreprocessorReturn, PlanError> {
    let result = preprocess_with(stmt, ctx, true)?;
    handle_table_name(stmt, ctx.current_db())
        .map_err(|_| PlanError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])))?;
    pin_prepared_multi_delete_targets(stmt, ctx.current_db());
    // A query or a write resolves its tables while its plan is built, and a
    // stale read in the schema of its timestamp.
    let builds_its_tables = match stmt {
        Stmt::Query(_) => true,
        Stmt::Dml(dml) => matches!(
            **dml,
            tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
        ),
        _ => false,
    };
    if !builds_its_tables && !result.has_as_of {
        prepared_tables_by_name(stmt, ctx)?;
    }
    Ok(result)
}

/// Go `Preprocess` of the statement a TRACE wraps, which runs (and is
/// preprocessed again) only later: the walk, and `tableByName` of each table.
///
/// # Errors
///
/// The walk's error, or the first table that does not resolve.
pub fn preprocess_traced(stmt: &Stmt, ctx: &dyn PreprocessContext) -> Result<(), PlanError> {
    let result = preprocess_with(&mut stmt.clone(), ctx, false)?;
    if !ctx.in_prepare() {
        result.check_param_marker()?;
    }
    if !result.has_as_of {
        prepared_tables_by_name(stmt, ctx)?;
    }
    Ok(())
}

/// Go `handleTableName`'s `tableByName` over a statement being prepared: each
/// table it names has to exist, whichever plan the statement gets.
fn prepared_tables_by_name(stmt: &Stmt, ctx: &dyn PreprocessContext) -> Result<(), PlanError> {
    table_names_by_verb(stmt).iter().try_for_each(|(path, verb)| ctx.table_by_name(path, verb))
}

/// The tables Go's preprocessor looks up by name in `stmt`, sequences
/// included, each with the command a refusal names (`stmtType()`: the kind of
/// the statement node entered last). ALTER TABLE and CREATE INDEX are not
/// here: they set `inCreateOrDropTable` at PREPARE and are resolved with
/// their DDL checks otherwise. Neither are the statements Go's `Enter` does
/// not descend into.
#[must_use]
pub fn table_names_by_verb(stmt: &Stmt) -> Vec<(tidb_ast::NamePath, &'static str)> {
    use tidb_ast::{AdminStmt, DdlStmt, DmlStmt};
    let mut inner = stmt;
    while let Stmt::Admin(admin) = inner {
        inner = match &**admin {
            AdminStmt::Explain(explain) => match explain.statement() {
                Some(target) => target,
                None => return Vec::new(),
            },
            AdminStmt::Trace(trace) => &trace.statement,
            AdminStmt::CreateBinding(_) | AdminStmt::DropBinding(_) => return Vec::new(),
            _ => break,
        };
    }
    if matches!(inner, Stmt::Ddl(ddl) if matches!(**ddl, DdlStmt::AlterTable(_) | DdlStmt::CreateIndex(_))) {
        return Vec::new();
    }
    let verb = match inner {
        Stmt::Dml(dml) => match &**dml {
            DmlStmt::ImportInto(_) => "IMPORT INTO",
            _ => "SELECT",
        },
        Stmt::Admin(admin) => match &**admin {
            AdminStmt::Show(_) => "SHOW",
            AdminStmt::PurgeMaterializedViewLog(_) => "ALTER",
            _ => "SELECT",
        },
        Stmt::Ddl(ddl) => match &**ddl {
            DdlStmt::CreateMaterializedViewLog(_) => "CREATE",
            DdlStmt::AlterMaterializedViewLog(_) => "ALTER",
            DdlStmt::DropMaterializedViewLog(_) => "DROP",
            _ => "SELECT",
        },
        _ => "SELECT",
    };
    collect_table_names(inner, verb, true, None)
}

/// Go `generateNewPlan`'s `preparedMultiDeleteDBKey` and
/// `planCachePreprocess`'s `readOnlyDefaultDB` (Go master 4239629bdd): a
/// prepared multi-table DELETE (or an EXPLAIN of one) resolves a target the
/// FROM does not name by itself against `PlanCacheStmt.StmtDB`, the database
/// current at PREPARE, not the one an EXECUTE after `USE` runs under. The
/// retained statement already carries PREPARE's resolution of its table
/// names ([`handle_table_name`]); such a target is pinned with them.
fn pin_prepared_multi_delete_targets(stmt: &mut tidb_ast::Stmt, stmt_db: &str) {
    let stmt = match stmt {
        tidb_ast::Stmt::Admin(admin) => match &mut **admin {
            tidb_ast::AdminStmt::Explain(explain) => match explain.statement_mut() {
                Some(stmt) => stmt,
                None => return,
            },
            _ => return,
        },
        stmt => stmt,
    };
    let tidb_ast::Stmt::Dml(dml) = stmt else {
        return;
    };
    let tidb_ast::DmlStmt::Delete(delete) = &mut **dml else {
        return;
    };
    let ctes: Vec<String> = delete
        .with
        .as_ref()
        .map(|with| with.ctes.iter().map(|cte| go_to_lower(&cte.name)).collect())
        .unwrap_or_default();
    let tidb_ast::DeleteKind::Multi { targets, from, .. } = &mut delete.kind else {
        return;
    };
    if stmt_db.is_empty() {
        return;
    }
    let mut updatable = std::collections::BTreeMap::new();
    let mut by_key = std::collections::BTreeMap::new();
    let from = tidb_ast::JoinNode::Join(Box::new((**from).clone()));
    collect_delete_table_names(&from, &go_to_lower(&stmt_db), &ctes, &mut updatable, &mut by_key);
    for target in targets.iter_mut() {
        // Go `resolveMultiDeleteTarget`: a bare name the FROM provides (an
        // alias, a CTE) matches first; any other falls back to the default
        // database.
        if let [name] = target.as_slice() {
            if !updatable.contains_key(&go_to_lower(&name)) {
                target.insert(0, stmt_db.to_owned());
            }
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
std::thread_local!(static PREPROCESS_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) });

/// How many statements the preprocessor walked on this thread (a cached
/// prepared DML statement is walked once, not at every execution); the
/// statements of background workers are not the caller's. A test hook:
/// production builds keep no count.
#[cfg(any(test, feature = "test-util"))]
#[must_use]
pub fn preprocess_walks() -> u64 {
    PREPROCESS_WALKS.get()
}

fn preprocess_with(
    stmt: &mut tidb_ast::Stmt,
    ctx: &dyn PreprocessContext,
    in_prepare: bool,
) -> Result<PreprocessorReturn, PlanError> {
    #[cfg(any(test, feature = "test-util"))]
    PREPROCESS_WALKS.set(PREPROCESS_WALKS.get() + 1);
    let mut preprocessor = Preprocessor {
        ctx,
        found_rows: Default::default(),
        oracle_mode: ctx.oracle_sql_mode(),
        in_prepare,
        stmt_tp: StmtType::Invalid,
        vars_mutable: std::collections::HashSet::new(),
        result: PreprocessorReturn::default(),
        query_usage: None,
        err: None,
    };
    // A query or a write is only read, where it is.
    if !matches!(stmt, tidb_ast::Stmt::Query(_) | tidb_ast::Stmt::Dml(_)) {
        stmt.accept(&mut Rewriter(&mut preprocessor));
    }
    if preprocessor.err.is_none() {
        // By address, so once the nodes are where the walk finds them.
        preprocessor.found_rows = crate::calc_found_rows::FoundRowsPlacement::new(stmt);
        stmt.accept_ref(&mut preprocessor);
    }
    if let Some(usage) = preprocessor.query_usage {
        // Go resolves each table as its walk meets it, so one that does not
        // resolve ahead of the misused query is the error.
        if !preprocessor.result.has_as_of {
            collect_table_names(stmt, "SELECT", true, Some(preprocessor.oracle_mode))
                .iter()
                .try_for_each(|(path, verb)| ctx.table_by_name(path, verb))?;
        }
        return Err(usage.into());
    }
    match preprocessor.err {
        Some(err) => Err(err),
        None => Ok(preprocessor.result),
    }
}

/// Go `preprocessor`.
struct Preprocessor<'a> {
    ctx: &'a dyn PreprocessContext,
    /// Go `foundRowsPreprocessor`'s placement, walked with the preprocessor
    /// (`preprocessSQLCalcFoundRows`).
    found_rows: crate::calc_found_rows::FoundRowsPlacement,
    /// [`PreprocessContext::oracle_sql_mode`].
    oracle_mode: bool,
    /// Go `preprocessor.flag & inPrepare`.
    in_prepare: bool,
    stmt_tp: StmtType,
    /// Go `varsMutable`.
    vars_mutable: std::collections::HashSet<String>,
    result: PreprocessorReturn,
    /// The [`query_usage_error`] that stopped the walk.
    query_usage: Option<tidb_terror::TerrorError>,
    err: Option<PlanError>,
}

impl Preprocessor<'_> {
    /// Go `handleTableName` / `tableByName` over a DDL's target table (and
    /// `checkCreateTableGrammar`'s LIKE source, resolved without privilege
    /// masking). At PREPARE, ALTER TABLE and CREATE INDEX set
    /// `inCreateOrDropTable`, which skips the resolution; ALTER TABLE does too
    /// for a RENAME or FOREIGN KEY spec (`resolveAlterTableStmt`).
    fn ddl_table_names(&self, ddl: &tidb_ast::DdlStmt) -> Result<(), PlanError> {
        use tidb_ast::{AlterTableAction, DdlStmt};
        let prepare_skips = self.in_prepare || self.ctx.in_prepare();
        match ddl {
            // `handleTableName` asks for a current database before the flag
            // skips the lookup: the new name needs one before anything is
            // said about the table itself.
            DdlStmt::AlterTable(alter)
                if self.ctx.current_db().is_empty()
                    && alter.actions.iter().any(|action| {
                        matches!(action, AlterTableAction::RenameTable { new_name } if new_name.len() == 1)
                    }) =>
            {
                Err(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]).into())
            }
            DdlStmt::AlterTable(alter)
                if !prepare_skips
                    && !alter.actions.iter().any(|action| {
                        matches!(
                            action,
                            AlterTableAction::RenameTable { .. }
                                | AlterTableAction::AddForeignKey(_)
                        )
                    }) =>
            {
                self.ctx.table_by_name(&alter.name, "ALTER")?;
                alter.actions.iter().try_for_each(|action| match action {
                    AlterTableAction::Partition(tidb_ast::AlterPartitionAction::Exchange { table, .. }) => {
                        self.ctx.table_by_name(table, "ALTER")
                    }
                    // `skipMaskingPolicyExpr`: a policy may not call one, which
                    // the policy's own check says.
                    AlterTableAction::MaskingPolicy(_) => Ok(()),
                    _ => self.sequence_names(action, "ALTER"),
                })
            }
            // `stmtType()`: CREATE INDEX is TypeCreate; DROP INDEX and
            // TRUNCATE fall to its default, "SELECT".
            DdlStmt::CreateIndex(create) if !prepare_skips => {
                self.ctx.table_by_name(&create.table, "CREATE")?;
                self.sequence_names(create.as_ref(), "CREATE")
            }
            DdlStmt::DropIndex(drop) => self.ctx.table_by_name(&drop.table, "SELECT"),
            DdlStmt::TruncateTable(path) => self.ctx.table_by_name(path, "SELECT"),
            DdlStmt::CreateTable(create) => match &create.like_table {
                Some(like) => match self.ctx.like_source_info(like)? {
                    Some(source) => {
                        check_create_table_like_source(&source.read(), create.temporary)
                            .map_err(PlanError::from)
                    }
                    None => Ok(()),
                },
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Go `handleTableName` under `inSequenceFunction`, over the sequences
    /// that a part of a DDL statement names.
    fn sequence_names(&self, node: &impl tidb_ast::Visitable, verb: &'static str) -> Result<(), PlanError> {
        let mut refused = None;
        tidb_ast::any_expr(node, |expr| {
            if let Some(path) = expr.sequence_name() {
                refused = self.ctx.sequence_by_name(path, verb).err();
            }
            refused.is_some()
        });
        refused.map_or(Ok(()), Err)
    }

    /// Go `checkSelectNoopFuncs` (and `checkGroupBy`'s ASC/DESC) over one
    /// SELECT: a clause TiDB parses but only implements as a no-op is an
    /// error under `tidb_enable_noop_functions = OFF` and a warning under
    /// `WARN`.
    fn check_select_noop_funcs(&mut self, select: &tidb_ast::SelectStmt) {
        use tidb_variable::set_hooks::NoopFuncsMode;
        // Go rewrites a shared lock to the FOR UPDATE path before the check
        // when shared-lock promotion is on.
        let shared_lock = select.lock.as_ref().is_some_and(tidb_ast::SelectLock::is_share_lock) && !self.ctx.shared_lock_promotion();
        let ordered_group = select.group_by.iter().any(|item| item.desc.is_some());
        let clauses = [
            shared_lock.then_some("LOCK IN SHARE MODE"),
            ordered_group.then_some("GROUP BY expr ASC|DESC"),
        ];
        if clauses == [None, None] {
            return;
        }
        if self.ctx.preprocessed_at_prepare() {
            return;
        }
        let mode = self.ctx.noop_funcs_mode();
        self.result.for_share_lock_enabled_by_noop |= shared_lock && mode != NoopFuncsMode::Off;
        if mode == NoopFuncsMode::On {
            return;
        }
        for clause in clauses.into_iter().flatten() {
            let error = PlanError::from(
                tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL
                    .gen_with_stack_by_args(&[clause.into()]),
            );
            if mode == NoopFuncsMode::Off {
                self.err = Some(error);
                return;
            }
            self.result.noop_warnings.push(error);
        }
    }

    fn collect_table_name(&mut self, name: &[tidb_ast::Name]) {
        let (schema, table) = match name {
            [table] => (tidb_ast::Name::default(), table),
            [schema, table] => (tidb_ast::lower_name(schema), table),
            _ => return,
        };
        self.result.select_reads_table |= matches!(self.stmt_tp, StmtType::Select);
        self.result
            .table_names
            .push((schema, tidb_ast::lower_name(table)));
    }

    /// Go `handleTableName`'s schema fill for a repair lookup: the lowered
    /// schema (the current one for a bare name, `ErrNoDB` without one) and
    /// table names.
    fn repair_table_name(&self, path: &[tidb_ast::Name]) -> Result<(String, String), PlanError> {
        let (schema, name) = match path {
            [schema, name] => (schema.as_str(), name.as_str()),
            [name] if !self.ctx.current_db().is_empty() => (self.ctx.current_db(), name.as_str()),
            _ => {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
                ));
            }
        };
        Ok((
            tidb_ast::CiString::new(schema).lowercase().to_owned(),
            tidb_ast::CiString::new(name).lowercase().to_owned(),
        ))
    }

    /// Go `Enter`'s DDL arms: `checkRepairTableGrammar` and `handleRepairName`
    /// for an `ADMIN REPAIR TABLE`; the grammar checks over the statement's
    /// own names and declarations, before anything reads the catalog (its
    /// `handleTableName` has already given an unqualified CREATE TABLE the
    /// current schema, which `checkContainDotColumn` compares against); in
    /// REPAIR MODE, no created, dropped or renamed table is under repair;
    /// `checkCreateTableGrammar`'s refusal of a local temporary LIKE source;
    /// `checkDropTemporaryTableGrammar`.
    fn check_ddl(&self, ddl: &tidb_ast::DdlStmt) -> Result<(), PlanError> {
        let repair_info = &*tidb_domainutil::REPAIR_INFO;
        if let DdlStmt::RepairTable(repair) = ddl {
            check_repair_table_grammar(
                repair,
                repair_info.in_repair_mode(),
                repair_info.get_repair_table_list().is_empty(),
            )?;
            let (schema, name) = self.repair_table_name(&repair.table)?;
            handle_repair_name(
                &schema,
                &name,
                repair_info.get_repaired_table_info_by_table_name(&schema, &name),
            )?;
        }
        let qualified;
        let graded = match ddl {
            DdlStmt::CreateTable(create)
                if create.name.len() == 1 && !self.ctx.current_db().is_empty() =>
            {
                let mut create = create.clone();
                create.name.insert(0, self.ctx.current_db().to_owned());
                qualified = Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateTable(create)));
                &qualified
            }
            _ => {
                qualified = Stmt::Ddl(tidb_ast::NodeBox::new(ddl.clone()));
                &qualified
            }
        };
        check_ddl_grammar(graded, self.ctx.strict_sql_mode())?;
        if repair_info.in_repair_mode() {
            for path in create_or_drop_table_names(ddl) {
                let (schema, name) = self.repair_table_name(path)?;
                let (table, _) = repair_info.get_repaired_table_info_by_table_name(&schema, &name);
                check_not_in_repair(&name, table.is_some())?;
            }
        }
        if let DdlStmt::CreateTable(create) = ddl {
            if create
                .like_table
                .as_ref()
                .is_some_and(|name| self.ctx.is_local_temporary_table(name))
            {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                        .gen_with_stack_by_args(&["create table like".into()]),
                ));
            }
        }
        if let DdlStmt::DropTable(drop) = ddl {
            if drop.temporary == tidb_ast::DropTemporary::Global {
                for path in &drop.names {
                    if self.ctx.is_not_global_temporary_table(path)? {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_DROP_TABLE_ON_TEMPORARY_TABLE
                                .gen_with_stack_by_args(&[]),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Go `checkCommitTSWrite`: the explicit write targets of INSERT and UPDATE
/// may not name `_tidb_commit_ts`.
fn check_commit_ts_write(columns: &[&str], assignments: &[tidb_ast::Assignment]) -> Result<(), PlanError> {
    let is_commit_ts = |name: &str| tidb_hack::go_to_lower_cow(name) == crate::plan_builder::EXTRA_COMMIT_TS_NAME;
    if columns.iter().any(|column| is_commit_ts(column))
        || assignments.iter().any(|assign| assign.col.last().is_some_and(|name| is_commit_ts(name)))
    {
        return Err(PlanError::from(tidb_plannererrors::ERR_INTERNAL.gen_with_stack(format!(
            "Usage of column name '{}' is not supported for now",
            crate::plan_builder::EXTRA_COMMIT_TS_NAME
        ))));
    }
    Ok(())
}

// Both methods are inlined into the walk, where the node's type is known: the
// tests fold to the one arm that takes the node, if any does.
impl tidb_ast::VisitorRef for Preprocessor<'_> {
    #[inline(always)]
    fn enter(&mut self, node: &dyn Any) -> bool {
        if let Some(expr) = node.downcast_ref::<tidb_ast::Expr>() {
            self.enter_expr(expr);
        } else if let Some(admin) = node.downcast_ref::<tidb_ast::AdminStmt>() {
            if matches!(admin, tidb_ast::AdminStmt::CreateBinding(_) | tidb_ast::AdminStmt::DropBinding(_)) {
                // Go `*ast.CreateBindingStmt` and `*ast.DropBindingStmt`:
                // their statements are not walked, so they may hold parameter
                // markers.
                return true;
            }
        } else if let Some(call) = node.downcast_ref::<tidb_ast::CallStmt>() {
            // Go walks the procedure as an `*ast.FuncCallExpr`.
            if let [schema, name] = &call.name[..] {
                self.err = Some(function_not_exists(schema.as_str(), name.as_str()));
            }
        } else if let Some(select) = node.downcast_ref::<tidb_ast::SelectStmt>() {
            self.enter_select(select);
        } else if node.is::<tidb_ast::DeleteStmt>() {
            self.stmt_tp = StmtType::Delete;
        } else if let Some(update) = node.downcast_ref::<tidb_ast::UpdateStmt>() {
            self.enter_update(update);
        } else if let Some(insert) = node.downcast_ref::<tidb_ast::InsertStmt>() {
            self.enter_insert(insert);
        } else if let Some(table_ref) = node.downcast_ref::<tidb_ast::TableRef>() {
            self.enter_table_ref(table_ref);
        } else {
            self.query_usage = query_usage_error(node, self.oracle_mode);
        }
        self.err.is_some() || self.query_usage.is_some()
    }

    #[inline(always)]
    fn leave(&mut self, node: &dyn Any) -> bool {
        if let Some(expr) = node.downcast_ref::<tidb_ast::Expr>() {
            self.leave_expr(expr);
        } else if let Some(insert) = node.downcast_ref::<tidb_ast::InsertStmt>() {
            // The INSERT target, which Go's `Enter` resolves before the rest.
            self.collect_table_name(&insert.table);
        }
        // Go `Leave`'s `p.checkSchemaReadOnlyInStmt(in)` (bf712cf67f6).
        self.check_schema_read_only_in_stmt(node);
        self.err.is_none() && self.query_usage.is_none()
    }
}

impl Preprocessor<'_> {
    fn enter_expr(&mut self, expr: &tidb_ast::Expr) {
        match expr {
            tidb_ast::Expr::ParamMarker { .. } => self.result.has_param_marker = true,
            // Go `*ast.TableNameExpr`: NEXTVAL's sequence is a table name
            // as any other.
            tidb_ast::Expr::TableName(path) => self.collect_table_name(path),
            // Go `*ast.VariableExpr`.
            tidb_ast::Expr::Assign { name, .. } => {
                let name = go_to_lower(&name);
                self.result.readonly_user_vars.remove(&name);
                self.vars_mutable.insert(name);
            }
            tidb_ast::Expr::UserVar(name)
                if matches!(
                    self.stmt_tp,
                    StmtType::Select | StmtType::Update | StmtType::Insert | StmtType::Delete
                ) =>
            {
                let name = go_to_lower(&name);
                if !self.vars_mutable.contains(&name) {
                    self.result.readonly_user_vars.insert(name);
                }
            }
            // Go `*ast.FuncCastExpr` (`JSON_SUM_CRC32` is an
            // `*ast.JSONSumCrc32Expr` there).
            tidb_ast::Expr::Cast(cast) if cast.style != tidb_ast::CastStyle::JsonSumCrc32 => {
                self.err = check_spatial_cast(cast)
                    .or_else(|| check_func_cast_expr(cast).err().map(PlanError::eval));
            }
            tidb_ast::Expr::Cast(cast) => self.err = check_spatial_cast(cast),
            // Go `*ast.FuncCallExpr`: stored procedures are not supported.
            tidb_ast::Expr::GenericFuncCall { schema, name, .. } => {
                // A backquoted name the parser gives no schema is looked
                // up in the current database.
                let schema = if schema.is_empty() { self.ctx.current_db() } else { schema };
                self.err = Some(function_not_exists(schema, name));
            }
            _ => {}
        }
    }

    fn leave_expr(&mut self, expr: &tidb_ast::Expr) {
        // Go `Leave`'s `*ast.FuncCallExpr` arm: NAME_CONST's arguments are
        // constants.
        if let tidb_ast::Expr::Func { name, args, .. } = expr {
            if tidb_mysql::lowercase_equal(name, "name_const") {
                if let Err(error) = check_name_const_args(args) {
                    self.err = Some(PlanError::eval(error));
                }
            }
        }
    }

    fn enter_select(&mut self, select: &tidb_ast::SelectStmt) {
        // Go `foundRowsPreprocessor.Enter`, before the preprocessor's own.
        match self.found_rows.check_select(|| self.ctx.noop_funcs_mode(), select) {
            Err(err) => self.err = Some(err),
            Ok(Some(crate::calc_found_rows::UnsupportedCalcFoundRows::Ignore(warning))) => {
                self.result.ignore_calc_found_rows = true;
                if let Some(warning) = warning {
                    if !self.result.noop_warnings.iter().any(|existing| existing.to_string() == warning.to_string()) {
                        self.result.noop_warnings.push(warning);
                    }
                }
            }
            Ok(None) => {}
        }
        self.stmt_tp = StmtType::Select;
        if self.err.is_none() {
            self.check_select_noop_funcs(select);
        }
    }

    fn enter_update(&mut self, update: &tidb_ast::UpdateStmt) {
        self.stmt_tp = StmtType::Update;
        if let Err(error) = check_commit_ts_write(&[], &update.assignments) {
            self.err = Some(error);
        }
    }

    fn enter_insert(&mut self, insert: &tidb_ast::InsertStmt) {
        self.stmt_tp = StmtType::Insert;
        // Go's walk reaches the target after the SELECT.
        self.result.select_reads_table |= insert.source.is_some();
        // Go `node.Columns`: the column list, or a SET form's targets.
        let columns: Vec<&str> = insert
            .columns
            .iter()
            .chain(insert.set_columns.iter())
            .filter_map(|path| path.last().map(|part| part.as_str()))
            .collect();
        if let Err(error) = check_commit_ts_write(&columns, &insert.on_duplicate) {
            self.err = Some(error);
        }
    }

    fn enter_table_ref(&mut self, table_ref: &tidb_ast::TableRef) {
        if table_ref.as_of.is_some() {
            self.result.has_as_of = true;
        }
        self.collect_table_name(&table_ref.name);
    }
}

/// The nodes the preprocessor writes to, before the walk that reads the
/// statement: a SHOW takes its database and user, a DDL statement is checked
/// and a view's body loses its locks.
struct Rewriter<'p, 'a>(&'p mut Preprocessor<'a>);

impl Visitor for Rewriter<'_, '_> {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        let result = if let Some(show) = node.downcast_mut::<tidb_ast::ShowStmt>() {
            self.0.stmt_tp = StmtType::Show;
            // Go `resolveShowStmt`.
            let auth_user = self.0.ctx.auth_user();
            let auth_user = auth_user.as_ref().map(|(user, host)| (user.as_str(), host.as_str()));
            resolve_show_stmt(show, self.0.ctx.current_db(), auth_user)
        } else if let Some(ddl) = node.downcast_mut::<tidb_ast::DdlStmt>() {
            self.0.enter_ddl(ddl)
        } else {
            return false;
        };
        self.0.err = result.err();
        true
    }

    fn leave(&mut self, _node: &mut dyn Any) -> bool {
        self.0.err.is_none()
    }
}

/// The database a statement path names: its schema, or the session's
/// current database for an unqualified name (Go `handleTableName` fills
/// `TableName.Schema` before `Leave`).
fn path_schema(path: &[tidb_ast::Name], current_db: &str) -> String {
    match path {
        [schema, _] => schema.to_string(),
        _ => current_db.to_owned(),
    }
}

/// The databases a DDL statement writes.
fn ddl_schemas(ddl: &tidb_ast::DdlStmt, current_db: &str) -> Vec<String> {
    use tidb_ast::DdlStmt;
    let schema = |path: &[tidb_ast::Name]| path_schema(path, current_db);
    match ddl {
        DdlStmt::CreateTable(create) => vec![schema(&create.name)],
        DdlStmt::CreateView(view) => vec![schema(&view.name)],
        DdlStmt::AlterView(view) => vec![schema(&view.name)],
        DdlStmt::CreateMaterializedView(view) => vec![schema(&view.view_name)],
        DdlStmt::CreateMaterializedViewLog(log) => vec![schema(&log.table)],
        DdlStmt::DropMaterializedView(view) => vec![schema(&view.view_name)],
        DdlStmt::DropMaterializedViewLog(log) => vec![schema(&log.table)],
        DdlStmt::AlterMaterializedViewLog(log) => vec![schema(&log.table)],
        DdlStmt::AlterMaterializedView(view) => vec![schema(&view.view_name)],
        DdlStmt::DropTable(drop) => drop.names.iter().map(|name| schema(name)).collect(),
        DdlStmt::DropView { names, .. } => names.iter().map(|name| schema(name)).collect(),
        DdlStmt::RenameTable(rename) => rename
            .pairs
            .iter()
            .flat_map(|(old, new)| [schema(old), schema(new)])
            .collect(),
        DdlStmt::AlterDatabase { name, options } => {
            let db = name.clone().unwrap_or_else(|| current_db.to_owned());
            // Changing READ ONLY itself stays allowed, so a
            // read-only database can be switched back.
            options
                .iter()
                .filter(|option| !matches!(option, tidb_ast::DatabaseOption::ReadOnly(_)))
                .map(|_| db.clone())
                .collect()
        }
        DdlStmt::DropDatabase { name, .. } => vec![name.clone()],
        DdlStmt::CreateIndex(create) => vec![schema(&create.table)],
        DdlStmt::AlterTable(alter) => {
            let mut names = vec![schema(&alter.name)];
            // Go `spec.NewTable`: RENAME TO's target and EXCHANGE
            // PARTITION's table.
            for action in &alter.actions {
                match action {
                    tidb_ast::AlterTableAction::RenameTable { new_name } => names.push(schema(new_name)),
                    tidb_ast::AlterTableAction::Partition(tidb_ast::AlterPartitionAction::Exchange {
                        table,
                        ..
                    }) => names.push(schema(table)),
                    _ => {}
                }
            }
            names
        }
        DdlStmt::TruncateTable(table) => vec![schema(table)],
        DdlStmt::DropIndex(drop) => vec![schema(&drop.table)],
        DdlStmt::CreateSequence(create) => vec![schema(&create.name)],
        DdlStmt::AlterSequence(alter) => vec![schema(&alter.name)],
        DdlStmt::DropSequence(drop) => drop.names.iter().map(|name| schema(name)).collect(),
        _ => Vec::new(),
    }
}

/// The databases an ADMIN-class statement writes.
fn admin_schemas(admin: &tidb_ast::AdminStmt, current_db: &str) -> Vec<String> {
    let schema = |path: &[tidb_ast::Name]| path_schema(path, current_db);
    match admin {
        tidb_ast::AdminStmt::AdminRecoverIndex(recover) | tidb_ast::AdminStmt::AdminCleanupIndex(recover) => {
            vec![schema(&recover.table)]
        }
        tidb_ast::AdminStmt::RefreshMaterializedView(refresh) => vec![schema(&refresh.view_name)],
        // Go walks the statement the internal one implements.
        tidb_ast::AdminStmt::RefreshMaterializedViewImplement(implement) => {
            vec![schema(&implement.refresh_stmt.view_name)]
        }
        tidb_ast::AdminStmt::PurgeMaterializedViewLog(purge) => vec![schema(&purge.table)],
        _ => Vec::new(),
    }
}

impl Preprocessor<'_> {
    /// Go `Enter`'s DDL arms, before the walk reaches the statement's parts.
    fn enter_ddl(&self, ddl: &mut tidb_ast::DdlStmt) -> Result<(), PlanError> {
        self.check_ddl(ddl)?;
        if let tidb_ast::DdlStmt::CreateView(create) = ddl {
            // Go `checkCreateViewWithSelectGrammar`, before the walk reaches
            // the body's SELECTs.
            check_create_view_with_select(&mut create.query)?;
        }
        self.ddl_table_names(ddl)
    }

    /// Go `checkLocalTemporaryTableReadOnly` (bf712cf67f6): a local
    /// temporary table is not protected by MDL or transaction draining, so
    /// its write reads the latest flag even inside an older transaction.
    fn check_local_temporary_table_read_only(&mut self, path: &[tidb_ast::Name]) {
        if self.err.is_some() || !self.ctx.is_local_temporary_table(path) {
            return;
        }
        let db = path_schema(path, self.ctx.current_db());
        if let Some(name) = self.ctx.latest_read_only_schema(&db) {
            if !self.ctx.can_write_read_only_schema(&go_to_lower(&name)) {
                self.err = Some(PlanError::from(
                    tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE.gen_with_stack_by_args(&[name.into()]),
                ));
            }
        }
    }

    /// The stored database names of `tables` that resolve to a table and
    /// that `matches` accepts (Go `schemasForMatchingTables`).
    fn schemas_for_matching_tables(
        &mut self,
        tables: &[(tidb_ast::NamePath, String)],
        matches: impl Fn(&str, &tidb_model::TableInfo) -> bool,
    ) -> Vec<String> {
        let mut names = Vec::new();
        for (path, visible) in tables {
            let Some((db, info)) = self.ctx.resolved_table(path) else {
                continue;
            };
            if !matches(visible, &info.read()) {
                continue;
            }
            names.push(db);
            self.check_local_temporary_table_read_only(path);
        }
        names
    }

    /// Go `extractUpdateSchemas` (bf712cf67f6): every schema a SET column
    /// may name, so name-resolution ambiguity cannot bypass the guard.
    fn extract_update_schemas(&mut self, update: &tidb_ast::UpdateStmt) -> Vec<String> {
        let mut refs = Vec::new();
        match &update.kind {
            tidb_ast::UpdateKind::Single(table) => refs.push(table),
            tidb_ast::UpdateKind::Multi { from, .. } => collect_join_tables(from, &mut refs),
        }
        let tables: Vec<(tidb_ast::NamePath, String)> =
            refs.iter().map(|table| (table.name.clone(), table_ref_visible_name(table))).collect();
        let mut names = Vec::new();
        for assignment in &update.assignments {
            let (schema, table, column) = match assignment.col.as_slice() {
                [schema, table, column] => (go_to_lower(&schema), go_to_lower(&table), go_to_lower(&column)),
                [table, column] => (String::new(), go_to_lower(&table), go_to_lower(&column)),
                [column] => (String::new(), String::new(), go_to_lower(&column)),
                _ => continue,
            };
            if !schema.is_empty() {
                names.push(assignment.col[0].to_string());
                for (path, _) in &tables {
                    let name = go_to_lower(path.last().cloned().unwrap_or_default());
                    if self.ctx.resolved_table(path).is_some_and(|(db, _)| go_to_lower(db) == schema)
                        && (table.is_empty() || table == name)
                    {
                        self.check_local_temporary_table_read_only(path);
                    }
                }
                continue;
            }
            names.extend(self.schemas_for_matching_tables(&tables, |visible, info| {
                if !update_assignment_targets_table(info, &column) {
                    return false;
                }
                table.is_empty() || table == go_to_lower(&visible)
            }));
        }
        names
    }

    /// Go `extractMultiDeleteSchemas` (bf712cf67f6): each target the FROM
    /// provides as an updatable table, through `resolveMultiDeleteTarget`.
    fn extract_multi_delete_schemas(
        &mut self,
        targets: &[tidb_ast::NamePath],
        from: &tidb_ast::Join,
        ctes: &[String],
    ) -> Vec<String> {
        let current_db = go_to_lower(self.ctx.current_db().to_owned());
        let mut updatable = std::collections::BTreeMap::new();
        let mut by_key = std::collections::BTreeMap::new();
        collect_delete_table_names(
            &tidb_ast::JoinNode::Join(Box::new(from.clone())),
            &current_db,
            ctes,
            &mut updatable,
            &mut by_key,
        );
        let mut names = Vec::new();
        for target in targets {
            let (schema, name) = match target.as_slice() {
                [schema, name] => (go_to_lower(&schema), go_to_lower(&name)),
                [name] => (String::new(), go_to_lower(&name)),
                _ => continue,
            };
            let mut key = name.clone();
            let mut found = if schema.is_empty() { updatable.get(&key).copied() } else { None };
            if found.is_none() {
                key = if schema.is_empty() { format!("{current_db}.{name}") } else { format!("{schema}.{name}") };
                found = updatable.get(&key).copied();
            }
            // The planner reports an unknown or non-updatable target.
            let (Some(true), Some(path)) = (found, by_key.get(&key)) else {
                continue;
            };
            let path: &tidb_ast::NamePath = path;
            if let Some((db, _)) = self.ctx.resolved_table(path) {
                names.push(db);
                self.check_local_temporary_table_read_only(path);
            }
        }
        names
    }

    /// Go `extractSchema` (bf712cf67f6): the databases `node` writes.
    ///
    /// Inlined into the walk, where the node's type is known: the tests fold
    /// away, and a node that writes no database costs nothing.
    #[inline(always)]
    fn extract_schema(&mut self, node: &dyn Any) -> Vec<String> {
        if let Some(ddl) = node.downcast_ref::<tidb_ast::DdlStmt>() {
            ddl_schemas(ddl, self.ctx.current_db())
        } else if let Some(admin) = node.downcast_ref::<tidb_ast::AdminStmt>() {
            admin_schemas(admin, self.ctx.current_db())
        } else if let Some(import) = node.downcast_ref::<tidb_ast::ImportIntoStmt>() {
            // An in-flight physical import may keep writing after a later
            // read-only transition: read-only mode is checked only at
            // statement entry.
            vec![path_schema(&import.table, self.ctx.current_db())]
        } else if let Some(load) = node.downcast_ref::<tidb_ast::LoadDataStmt>() {
            self.extract_target_schema(&load.table)
        } else if let Some(insert) = node.downcast_ref::<tidb_ast::InsertStmt>() {
            self.extract_target_schema(&insert.table)
        } else if let Some(delete) = node.downcast_ref::<tidb_ast::DeleteStmt>() {
            self.extract_delete_schemas(delete)
        } else if let Some(update) = node.downcast_ref::<tidb_ast::UpdateStmt>() {
            self.extract_update_schemas(update)
        } else if let Some(select) = node.downcast_ref::<tidb_ast::SelectStmt>() {
            self.extract_locked_schemas(select)
        } else {
            Vec::new()
        }
    }

    /// The database of an INSERT's or LOAD DATA's target.
    fn extract_target_schema(&mut self, table: &[tidb_ast::Name]) -> Vec<String> {
        self.check_local_temporary_table_read_only(table);
        vec![path_schema(table, self.ctx.current_db())]
    }

    fn extract_delete_schemas(&mut self, delete: &tidb_ast::DeleteStmt) -> Vec<String> {
        match &delete.kind {
            tidb_ast::DeleteKind::Multi { targets, from, .. } => {
                let ctes: Vec<String> = delete
                    .with
                    .as_ref()
                    .map(|with| with.ctes.iter().map(|cte| go_to_lower(&cte.name)).collect())
                    .unwrap_or_default();
                self.extract_multi_delete_schemas(targets, from, &ctes)
            }
            tidb_ast::DeleteKind::Single(table) => {
                self.check_local_temporary_table_read_only(&table.name);
                vec![path_schema(&table.name, self.ctx.current_db())]
            }
        }
    }

    /// The databases a locking read locks rows of.
    fn extract_locked_schemas(&mut self, select: &tidb_ast::SelectStmt) -> Vec<String> {
        let Some(lock) = select.lock.as_ref() else {
            return Vec::new();
        };
        // Go `IsSelectForUpdateLockType(LockType) ||
        // (IsSelectForShareLockType(LockType) && SharedLockPromotion)`:
        // SKIP LOCKED is neither, nor is FOR SHARE WAIT N.
        use tidb_planner_core_operator_logicalop::lock::{
            is_select_for_share_lock_type, is_select_for_update_lock_type,
        };
        use tidb_planner_core_operator_logicalop::SelectLockType;
        let lock_type = match (lock.kind, lock.wait) {
            (_, tidb_ast::LockWait::SkipLocked) => None,
            (tidb_ast::LockKind::Update, tidb_ast::LockWait::Default) => Some(SelectLockType::ForUpdate),
            (tidb_ast::LockKind::Update, tidb_ast::LockWait::NoWait) => Some(SelectLockType::ForUpdateNoWait),
            (tidb_ast::LockKind::Update, tidb_ast::LockWait::Wait(_)) => Some(SelectLockType::ForUpdateWaitN),
            (tidb_ast::LockKind::Share, tidb_ast::LockWait::Default) => Some(SelectLockType::ForShare),
            (tidb_ast::LockKind::Share, tidb_ast::LockWait::NoWait) => Some(SelectLockType::ForShareNoWait),
            (tidb_ast::LockKind::Share, tidb_ast::LockWait::Wait(_)) => Some(SelectLockType::ForShareWaitN),
        };
        let writes = lock_type.is_some_and(|lock_type| {
            is_select_for_update_lock_type(lock_type)
                || (is_select_for_share_lock_type(lock_type) && self.ctx.shared_lock_promotion())
        });
        if !writes {
            return Vec::new();
        }
        let mut refs = Vec::new();
        if let Some(from) = select.from.as_ref() {
            collect_join_tables(from, &mut refs);
        }
        let tables: Vec<(tidb_ast::NamePath, String)> =
            refs.iter().map(|table| (table.name.clone(), table_ref_visible_name(table))).collect();
        // Go resolves each OF name to the FROM source it names: an alias,
        // or the table itself.
        let of: Vec<(tidb_ast::NamePath, String)> = lock
            .of
            .iter()
            .map(|name| {
                let visible = name.last().map(|part| part.to_string()).unwrap_or_default();
                let source = match name.as_slice() {
                    [single] => tables
                        .iter()
                        .find(|(_, alias)| tidb_mysql::lowercase_equal(&alias, &single))
                        .map(|(path, _)| path.clone()),
                    _ => None,
                };
                (source.unwrap_or_else(|| name.clone()), visible)
            })
            .collect();
        let mut names = self.schemas_for_matching_tables(&of, |_, _| true);
        if names.is_empty() {
            // No OF clause, or only CTE targets: the executor locks the
            // direct tables of this query block.
            names = self.schemas_for_matching_tables(&tables, |_, _| true);
        }
        names
    }

    /// Go `checkSchemaReadOnlyInStmt` / `checkSchemaReadOnly` (bf712cf67f6).
    #[inline(always)]
    fn check_schema_read_only_in_stmt(&mut self, node: &dyn Any) {
        if self.err.is_some() {
            return;
        }
        let schemas = self.extract_schema(node);
        if !schemas.is_empty() {
            schemas.into_iter().for_each(|db| self.check_schema_read_only(db));
        }
    }

    /// Go `checkSchemaReadOnly` (bf712cf67f6): a read-only database refuses
    /// the write unless the session may write it (an explicit replica-writer
    /// grant or a trusted operation's scoped bypass).
    fn check_schema_read_only(&mut self, db: String) {
        if self.err.is_some() {
            return;
        }
        if self.ctx.read_only_schema(&db).is_some() && !self.ctx.can_write_read_only_schema(&go_to_lower(&db)) {
            self.err = Some(PlanError::from(
                tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE.gen_with_stack_by_args(&[db.into()]),
            ));
        }
    }
}

/// Go `GetPlanFromPlanCache`'s `schemaReadOnlyChecker` (bf712cf67f6): a
/// prepared statement's resolved targets are rechecked on every execution,
/// since a privilege change or SET ROLE moves no schema version.
///
/// # Errors
///
/// `ErrSchemaInReadOnlyMode` for the first read-only database the statement
/// writes.
pub fn schema_read_only_checker(stmt: &tidb_ast::Stmt, ctx: &dyn PreprocessContext) -> Result<(), PlanError> {
    struct Checker<'a>(Preprocessor<'a>);
    impl tidb_ast::VisitorRef for Checker<'_> {
        fn enter(&mut self, _node: &dyn Any) -> bool {
            false
        }
        fn leave(&mut self, node: &dyn Any) -> bool {
            self.0.check_schema_read_only_in_stmt(node);
            self.0.err.is_none()
        }
    }
    let mut checker = Checker(Preprocessor {
        ctx,
        found_rows: crate::calc_found_rows::FoundRowsPlacement::new(stmt),
        oracle_mode: ctx.oracle_sql_mode(),
        in_prepare: false,
        stmt_tp: StmtType::Invalid,
        vars_mutable: std::collections::HashSet::new(),
        result: PreprocessorReturn::default(),
        query_usage: None,
        err: None,
    });
    stmt.accept_ref(&mut checker);
    match checker.0.err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Go `stmtMayHaveSchemaReadOnlyTarget`: whether any node of the statement
/// may need a database read-only check. Whether a lock clause writes depends
/// on its type and on the session.
#[must_use]
pub fn stmt_may_have_schema_read_only_target(stmt: &tidb_ast::Stmt) -> bool {
    struct Finder(bool);
    impl tidb_ast::VisitorRef for Finder {
        fn enter(&mut self, node: &dyn Any) -> bool {
            self.0 |= match node.downcast_ref::<tidb_ast::SelectStmt>() {
                Some(select) => select.lock.is_some(),
                None => {
                    node.is::<tidb_ast::DmlStmt>()
                        || node.is::<tidb_ast::DdlStmt>()
                        || node.is::<tidb_ast::AdminStmt>()
                        || node.is::<tidb_ast::ImportIntoStmt>()
                }
            };
            self.0
        }
        fn leave(&mut self, _node: &dyn Any) -> bool {
            !self.0
        }
    }
    let mut finder = Finder(false);
    stmt.accept_ref(&mut finder);
    finder.0
}

/// The base tables of a FROM, outer join sources only (Go
/// `updatableTableListResolver`: a derived table is not a write target).
fn collect_join_tables<'a>(join: &'a tidb_ast::Join, tables: &mut Vec<&'a tidb_ast::TableRef>) {
    fn node<'a>(node: &'a tidb_ast::JoinNode, tables: &mut Vec<&'a tidb_ast::TableRef>) {
        match node {
            tidb_ast::JoinNode::Table(table) => tables.push(table),
            tidb_ast::JoinNode::Join(join) => collect_join_tables(join, tables),
            tidb_ast::JoinNode::Derived { .. } => {}
        }
    }
    node(&join.left, tables);
    if let Some(right) = &join.right {
        node(right, tables);
    }
}

/// Go `collectTableName` (`logical_plan_builder.go`): each source of a
/// multi-table DELETE's FROM under its alias or `schema.table` (a CTE under
/// its bare name), with whether a write may name it.
fn collect_delete_table_names(
    node: &tidb_ast::JoinNode,
    current_db: &str,
    ctes: &[String],
    updatable: &mut std::collections::BTreeMap<String, bool>,
    by_key: &mut std::collections::BTreeMap<String, tidb_ast::NamePath>,
) {
    match node {
        tidb_ast::JoinNode::Join(join) => {
            collect_delete_table_names(&join.left, current_db, ctes, updatable, by_key);
            if let Some(right) = &join.right {
                collect_delete_table_names(right, current_db, ctes, updatable, by_key);
            }
        }
        tidb_ast::JoinNode::Table(table) => {
            // Go's preprocessor has filled every base table's schema; a CTE
            // reference keeps its bare name and is not updatable
            // (`canUpdate && s.Schema.L != ""`).
            let cte = matches!(table.name.as_slice(), [name] if ctes.contains(&go_to_lower(&name)));
            let name = match (&table.alias, table.name.as_slice()) {
                (Some(alias), _) => go_to_lower(&alias),
                (None, [schema, name]) => format!("{}.{}", go_to_lower(&schema), go_to_lower(&name)),
                (None, [name]) if cte => go_to_lower(&name),
                (None, [name]) => format!("{current_db}.{}", go_to_lower(&name)),
                (None, _) => return,
            };
            by_key.insert(name.clone(), table.name.clone());
            updatable.insert(name, !cte);
        }
        tidb_ast::JoinNode::Derived { alias, .. } => {
            if let Some(alias) = alias {
                updatable.insert(go_to_lower(&alias), false);
            }
        }
    }
}

/// Go `updateAssignmentTargetsTable` (bf712cf67f6): whether a SET column
/// names a public column of the table, `_tidb_rowid` only with an implicit
/// row ID.
fn update_assignment_targets_table(info: &tidb_model::TableInfo, column: &str) -> bool {
    if column == "_tidb_rowid" {
        return !info.pk_is_handle && !info.is_common_handle;
    }
    info.find_public_column_by_name(column).is_some()
}

/// The name a statement table is visible under: its alias, else its name.
fn table_ref_visible_name(table: &tidb_ast::TableRef) -> String {
    table.alias.as_deref().or_else(|| table.name.last().map(tidb_ast::Name::as_str)).unwrap_or_default().to_owned()
}

/// The table names Go's preprocessor visits under `inCreateOrDropTable`: a
/// created, dropped or renamed table, view or sequence, and a CREATE TABLE
/// LIKE source.
fn create_or_drop_table_names(ddl: &DdlStmt) -> Vec<&[tidb_ast::Name]> {
    match ddl {
        DdlStmt::CreateTable(create) => std::iter::once(create.name.as_slice())
            .chain(create.like_table.as_deref())
            .collect(),
        DdlStmt::CreateView(create) => vec![create.name.as_slice()],
        DdlStmt::CreateSequence(create) => vec![create.name.as_slice()],
        DdlStmt::DropTable(drop) => drop.names.iter().map(|path| path.as_slice()).collect(),
        DdlStmt::DropSequence(drop) => drop.names.iter().map(|path| path.as_slice()).collect(),
        DdlStmt::RenameTable(rename) => rename
            .pairs
            .iter()
            .flat_map(|(old, new)| [old.as_slice(), new.as_slice()])
            .collect(),
        _ => Vec::new(),
    }
}

/// The refusal of a geometry target in Go's `FuncCastExpr` and
/// `JSONSumCrc32Expr` arms.
fn check_spatial_cast(cast: &tidb_ast::CastExpr) -> Option<PlanError> {
    matches!(cast.cast_type, tidb_ast::CastType::Geometry(_)).then(|| {
        PlanError::from(
            tidb_plannererrors::ERR_NOT_SUPPORTED_YET
                .gen_with_stack_by_args(&["spatial type casts".into()]),
        )
    })
}

/// Go `preprocessor.checkFuncCastExpr`: a DECIMAL target's M and D and a
/// DATETIME target's fsp are in range. (A TIME target's fsp is the
/// rewriter's `checkTimePrecision`.)
fn check_func_cast_expr(cast: &tidb_ast::CastExpr) -> Result<(), tidb_exprctx::EvalError> {
    use tidb_ast::CastType;

    let invalid = |code, message| tidb_exprctx::EvalError::InvalidTypeDeclaration { code, message };
    match cast.cast_type {
        CastType::Decimal { flen, scale } if flen < scale => Err(invalid(
            1427,
            format!(
                "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '{}').",
                cast.expr.restore()
            ),
        )),
        CastType::Decimal { flen, .. } if flen > 65 => Err(invalid(
            1426,
            format!(
                "Too-big precision {flen} specified for '{}'. Maximum is 65.",
                cast.expr.restore()
            ),
        )),
        CastType::Decimal { scale, .. } if scale > 30 => Err(invalid(
            1425,
            format!(
                "Too big scale {scale} specified for column '{}'. Maximum is 30.",
                cast.expr.restore()
            ),
        )),
        CastType::DateTime { fsp: Some(fsp) } if fsp > 6 => Err(invalid(
            1426,
            format!("Too-big precision {fsp} specified for 'CAST'. Maximum is 6."),
        )),
        _ => Ok(()),
    }
}

/// Go `preprocessor.Leave`'s NAME_CONST check: the name is a literal and the
/// value a literal or a unary expression; a wrong argument count is 1582.
fn check_name_const_args(args: &[tidb_ast::Expr]) -> Result<(), tidb_exprctx::EvalError> {
    use tidb_ast::Expr;

    if args.len() != 2 {
        return Err(tidb_exprctx::EvalError::WrongParameterCount("name_const"));
    }
    if args[0].is_value_expr() && (args[1].is_value_expr() || matches!(args[1], Expr::Unary(_, _))) {
        Ok(())
    } else {
        Err(tidb_exprctx::EvalError::IncorrectArguments(
            "Incorrect arguments to NAME_CONST".to_owned(),
        ))
    }
}

/// Go `preprocessor.Leave`'s `*driver.ParamMarkerExpr` case: a parameter
/// marker in a statement that is not being prepared is a syntax error.
pub fn check_param_marker(node: &impl Visitable) -> Result<(), tidb_terror::TerrorError> {
    if tidb_ast::any_expr(node, |expr| matches!(expr, tidb_ast::Expr::ParamMarker { .. })) {
        return Err(unexpected_param_marker());
    }
    Ok(())
}

/// Go `preprocessor.handleTableName` over a statement PREPARE retains
/// ([`handle_table_name`]): an unqualified name is pinned to `current_db`.
///
/// # Errors
///
/// 1046 when a name needs a database and none is selected.
pub fn pin_current_database(
    stmt: &mut tidb_ast::Stmt,
    current_db: &str,
) -> Result<(), tidb_driver_error::DriverError> {
    handle_table_name(stmt, current_db).map_err(|_| {
        tidb_driver_error::DriverError::from(
            tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
        )
    })
}

/// Physical read sources in traversal order. Qualified names always name a
/// table, even when a visible CTE has the same name. Binding matching keeps its
/// separate, deliberately unfiltered syntactic table-name collection.
#[must_use]
pub fn collect_physical_table_refs(stmt: &tidb_ast::Stmt) -> Vec<tidb_ast::NamePath> {
    #[derive(Default)]
    struct Collector {
        refs: Vec<tidb_ast::NamePath>,
        scope: CteScope,
    }
    impl tidb_ast::VisitorRef for Collector {
        fn enter(&mut self, node: &dyn Any) -> bool {
            self.scope.enter(node);
            if let Some(table_ref) = node.downcast_ref::<tidb_ast::TableRef>() {
                if !self.scope.contains(&table_ref.name) {
                    self.refs.push(table_ref.name.clone());
                }
            }
            false
        }

        fn leave(&mut self, node: &dyn Any) -> bool {
            self.scope.leave(node);
            true
        }
    }
    let mut collector = Collector::default();
    stmt.accept_ref(&mut collector);
    collector.refs
}

/// Go `preprocessor.handleTableName` (`pkg/planner/core/preprocess.go:1758`):
/// every unqualified table name that does not name a CTE takes the current
/// database. PREPARE runs it on the statement it retains, so the stored
/// `VisitInfos` and every later EXECUTE -- after any `USE` -- resolve against
/// the database current at PREPARE (`PlanCacheStmt.StmtDB`); an unqualified
/// name with no current database is Go's `ErrNoDB`.
///
/// # Errors
///
/// `ErrNoDB` when an unqualified name has no current database to take.
pub fn handle_table_name<N: Visitable>(node: &mut N, current_db: &str) -> Result<(), PlanError> {
    struct Pinner<'a> {
        current_db: &'a str,
        scope: CteScope,
        unresolved: bool,
    }
    impl Pinner<'_> {
        fn pin(&mut self, path: &mut tidb_ast::NamePath) {
            if path.len() != 1 {
                return;
            }
            if self.current_db.is_empty() {
                self.unresolved = true;
                return;
            }
            path.insert(0, self.current_db.to_owned());
        }
    }
    impl Visitor for Pinner<'_> {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            self.scope.enter(node);
            if let Some(table_ref) = node.downcast_mut::<tidb_ast::TableRef>() {
                if !self.scope.contains(&table_ref.name) {
                    self.pin(&mut table_ref.name);
                }
            } else if let Some(tidb_ast::Expr::TableName(sequence)) = node.downcast_mut::<tidb_ast::Expr>() {
                self.pin(sequence);
            } else {
                statement_table_names(node, &mut |path| self.pin(path));
            }
            false
        }

        fn leave(&mut self, node: &mut dyn Any) -> bool {
            self.scope.leave(node);
            true
        }
    }
    let mut pinner = Pinner {
        current_db,
        scope: CteScope::default(),
        unresolved: false,
    };
    node.accept(&mut pinner);
    if pinner.unresolved {
        return Err(PlanError::from(
            tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// Every `*ast.TableName` a statement node holds by itself, in Go's `Accept`
/// order: what `handleTableName` meets besides the FROM clause's tables,
/// which are [`tidb_ast::TableRef`] nodes of their own. Nothing for any
/// other node. Go never visits the names of FLASHBACK TABLE, RECOVER TABLE
/// and OPTIMIZE TABLE; a multi-table DELETE's targets are matched against
/// its FROM.
fn statement_table_names(node: &mut dyn Any, visit: &mut dyn FnMut(&mut tidb_ast::NamePath)) {
    use tidb_ast::{
        AdminCheckStmt, AdminStmt, AlterPartitionAction, AlterTableAction, DdlStmt, DmlStmt,
    };
    if let Some(insert) = node.downcast_mut::<tidb_ast::InsertStmt>() {
        visit(&mut insert.table);
    } else if let Some(create) = node.downcast_mut::<tidb_ast::CreateTableStmt>() {
        visit(&mut create.name);
        if let Some(like) = &mut create.like_table {
            visit(like);
        }
    } else if let Some(create) = node.downcast_mut::<tidb_ast::CreateViewStmt>() {
        visit(&mut create.name);
    } else if let Some(ddl) = node.downcast_mut::<DdlStmt>() {
        match ddl {
            DdlStmt::AlterView(alter) => visit(&mut alter.name),
            DdlStmt::DropTable(drop) => drop.names.iter_mut().for_each(visit),
            DdlStmt::DropView { names, .. } => names.iter_mut().for_each(visit),
            DdlStmt::RenameTable(rename) => {
                for (old, new) in &mut rename.pairs {
                    visit(old);
                    visit(new);
                }
            }
            DdlStmt::AlterTable(alter) => {
                visit(&mut alter.name);
                for action in &mut alter.actions {
                    match action {
                        AlterTableAction::RenameTable { new_name } => visit(new_name),
                        AlterTableAction::Partition(AlterPartitionAction::Exchange { table, .. }) => {
                            visit(table);
                        }
                        _ => {}
                    }
                }
            }
            DdlStmt::CreateIndex(create) => visit(&mut create.table),
            DdlStmt::DropIndex(drop) => visit(&mut drop.table),
            DdlStmt::TruncateTable(table) => visit(table),
            DdlStmt::LockTables(locks) => locks.iter_mut().for_each(|lock| visit(&mut lock.table)),
            DdlStmt::CleanupTableLock(cleanup) => cleanup.tables.iter_mut().for_each(visit),
            DdlStmt::RepairTable(repair) => visit(&mut repair.table),
            DdlStmt::FlashbackToTimestamp(flashback) => flashback.tables.iter_mut().for_each(visit),
            DdlStmt::CreateSequence(create) => visit(&mut create.name),
            DdlStmt::AlterSequence(alter) => visit(&mut alter.name),
            DdlStmt::DropSequence(drop) => drop.names.iter_mut().for_each(visit),
            DdlStmt::CreateMaskingPolicy(create) => visit(&mut create.table),
            DdlStmt::CreateMaterializedView(create) => visit(&mut create.view_name),
            DdlStmt::AlterMaterializedView(alter) => visit(&mut alter.view_name),
            DdlStmt::DropMaterializedView(drop) => visit(&mut drop.view_name),
            DdlStmt::CreateMaterializedViewLog(create) => visit(&mut create.table),
            DdlStmt::AlterMaterializedViewLog(alter) => visit(&mut alter.table),
            DdlStmt::DropMaterializedViewLog(drop) => visit(&mut drop.table),
            _ => {}
        }
    } else if let Some(admin) = node.downcast_mut::<AdminStmt>() {
        match admin {
            AdminStmt::Brie(brie) => brie.tables.iter_mut().for_each(visit),
            AdminStmt::Flush(flush) => {
                if let tidb_ast::FlushStmtType::Tables { tables, .. } = &mut flush.target {
                    tables.iter_mut().for_each(visit);
                }
            }
            AdminStmt::CompareMaterializedView(compare) => {
                visit(&mut compare.view_name);
                if let Some(output) = &mut compare.output_table {
                    visit(output);
                }
            }
            AdminStmt::RefreshMaterializedView(refresh) => visit(&mut refresh.view_name),
            AdminStmt::PurgeMaterializedViewLog(purge) => visit(&mut purge.table),
            AdminStmt::AnalyzeTable(analyze) => analyze.tables.iter_mut().for_each(visit),
            AdminStmt::AnalyzeIncremental(analyze) => analyze.tables.iter_mut().for_each(visit),
            AdminStmt::AdminCheck(check) => match &mut **check {
                AdminCheckStmt::Table { tables } => tables.iter_mut().for_each(visit),
                AdminCheckStmt::Index { table, .. } => visit(table),
            },
            AdminStmt::AdminChecksum(checksum) => checksum.tables.iter_mut().for_each(visit),
            AdminStmt::AdminRecoverIndex(index) | AdminStmt::AdminCleanupIndex(index) => {
                visit(&mut index.table);
            }
            AdminStmt::ShowNextRowId(show) => visit(&mut show.table),
            AdminStmt::CreateStatistics(create) => visit(&mut create.table),
            AdminStmt::DropStats(drop) => drop.tables.iter_mut().for_each(visit),
            AdminStmt::LockStats(lock) | AdminStmt::UnlockStats(lock) => {
                lock.tables.iter_mut().for_each(|table| visit(&mut table.name));
            }
            AdminStmt::CompactTable(compact) => visit(&mut compact.table),
            AdminStmt::SplitRegion(split) => visit(&mut split.table),
            AdminStmt::Show(show) => show.table.iter_mut().for_each(visit),
            _ => {}
        }
    } else if let Some(dml) = node.downcast_mut::<DmlStmt>() {
        match dml {
            DmlStmt::ImportInto(import) => visit(&mut import.table),
            DmlStmt::LoadData(load) => visit(&mut load.table),
            DmlStmt::DistributeTable(distribute) => visit(&mut distribute.table),
            _ => {}
        }
    }
}

/// Go's `inCreateOrDropTable` and `inRepairTable` flags: the statements whose
/// tables may not exist, which `handleTableName` does not look up. An ALTER
/// TABLE is one when it renames the table or adds a foreign key
/// (`resolveAlterTableStmt`).
fn in_create_or_drop_table(stmt: &Stmt) -> bool {
    use tidb_ast::{AdminStmt, AlterTableAction, DdlStmt};
    match stmt {
        Stmt::Ddl(ddl) => match &**ddl {
            DdlStmt::CreateTable(_)
            | DdlStmt::CreateView(_)
            | DdlStmt::AlterView(_)
            | DdlStmt::DropTable(_)
            | DdlStmt::DropView { .. }
            | DdlStmt::RenameTable(_)
            | DdlStmt::CreateSequence(_)
            | DdlStmt::DropSequence(_)
            | DdlStmt::RepairTable(_)
            // Go master: these materialized view statements too.
            | DdlStmt::CreateMaterializedView(_)
            | DdlStmt::DropMaterializedView(_)
            | DdlStmt::AlterMaterializedView(_) => true,
            DdlStmt::AlterTable(alter) => alter.actions.iter().any(|action| {
                matches!(
                    action,
                    AlterTableAction::RenameTable { .. } | AlterTableAction::AddForeignKey(_)
                )
            }),
            _ => false,
        },
        Stmt::Admin(admin) => match &**admin {
            AdminStmt::Brie(brie) => brie.kind == tidb_ast::BrieKind::Restore,
            AdminStmt::CompareMaterializedView(_) => true,
            AdminStmt::RefreshMaterializedView(refresh) => {
                refresh.mode == tidb_ast::RefreshMaterializedViewMode::CompleteOutOfPlace
            }
            _ => false,
        },
        _ => false,
    }
}

/// The table names Go's preprocessor leaves in a statement's
/// `resolve.Context` (`GetTableNames`), as written: `handleTableName`
/// (`pkg/planner/core/preprocess.go:2240`) records every `*ast.TableName` it
/// meets except a CTE's, and records none in a statement whose tables may
/// not exist ([`in_create_or_drop_table`]).
#[must_use]
pub fn resolve_ctx_table_names(stmt: &Stmt) -> Vec<tidb_ast::NamePath> {
    collect_table_names(stmt, "SELECT", false, None).into_iter().map(|(path, _)| path).collect()
}

/// The walk of [`resolve_ctx_table_names`] and [`table_names_by_verb`]:
/// `verb` stands until a nested statement replaces it. With
/// `until_misused_query` (its value is the ORACLE mode), the walk ends at the
/// first [`query_usage_error`].
fn collect_table_names(
    stmt: &Stmt,
    verb: &'static str,
    sequences: bool,
    until_misused_query: Option<bool>,
) -> Vec<(tidb_ast::NamePath, &'static str)> {
    struct Names {
        scope: CteScope,
        verb: &'static str,
        sequences: bool,
        until_misused_query: Option<bool>,
        ended: bool,
        names: Vec<(tidb_ast::NamePath, &'static str)>,
    }
    impl Visitor for Names {
        fn enter(&mut self, node: &mut dyn Any) -> bool {
            if self.until_misused_query.is_some_and(|oracle| query_usage_error(node, oracle).is_some()) {
                self.ended = true;
                return true;
            }
            self.scope.enter(node);
            if node.is::<tidb_ast::SelectStmt>() {
                self.verb = "SELECT";
            } else if node.is::<tidb_ast::InsertStmt>() {
                self.verb = "INSERT";
            } else if node.is::<tidb_ast::UpdateStmt>() {
                self.verb = "UPDATE";
            } else if node.is::<tidb_ast::DeleteStmt>() {
                self.verb = "DELETE";
            }
            let verb = self.verb;
            if let Some(table_ref) = node.downcast_mut::<tidb_ast::TableRef>() {
                if !self.scope.contains(&table_ref.name) {
                    self.names.push((table_ref.name.clone(), verb));
                }
            } else if let Some(tidb_ast::Expr::TableName(sequence)) = node.downcast_mut::<tidb_ast::Expr>() {
                if self.sequences {
                    self.names.push((sequence.clone(), verb));
                }
            } else {
                statement_table_names(node, &mut |path| self.names.push((path.clone(), verb)));
            }
            false
        }

        fn leave(&mut self, node: &mut dyn Any) -> bool {
            if self.ended {
                return false;
            }
            self.scope.leave(node);
            true
        }
    }
    let mut collector = Names {
        scope: CteScope::default(),
        verb,
        sequences,
        until_misused_query,
        ended: false,
        names: Vec::new(),
    };
    if !in_create_or_drop_table(stmt) {
        stmt.clone().accept(&mut collector);
    }
    collector.names
}

/// Go `preprocessor.resolveShowStmt` (`pkg/planner/core/preprocess.go:2028`)
/// and the `handleTableName` the preprocessor then runs on `Table`: a SHOW
/// without a database takes its table's schema, else the current database;
/// one with a database qualifies an unqualified table with it;
/// `CURRENT_USER` becomes the session's authenticated account
/// (`auth_user`), when the session has one; and a table still unqualified
/// takes the current database.
///
/// # Errors
///
/// `ErrNoDB` for an unqualified table with no current database.
pub fn resolve_show_stmt(
    node: &mut tidb_ast::ShowStmt,
    current_db: &str,
    auth_user: Option<(&str, &str)>,
) -> Result<(), PlanError> {
    if node.db_name.is_empty() {
        node.db_name = match node.table.as_deref() {
            Some([schema, _]) if !schema.is_empty() => schema.to_string(),
            _ => current_db.to_owned(),
        };
    } else if let Some(table) = node.table.as_mut() {
        if let [name] = table.as_slice() {
            *table = tidb_ast::name_path([node.db_name.as_str(), name.as_str()]);
        }
    }
    if let (Some(user), Some((auth_username, auth_hostname))) = (node.user.as_mut(), auth_user) {
        if user.current_user {
            user.user = auth_username.to_owned();
            user.host = auth_hostname.to_owned();
        }
    }
    if let Some(table) = node.table.as_mut() {
        if let [name] = table.as_slice() {
            if current_db.is_empty() {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
                ));
            }
            *table = tidb_ast::name_path([current_db, name.as_str()]);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// DDL grammar checks.
//
// Go `planner/core/preprocess.go`'s grammar checks over DDL statements.
//
// Go's preprocessor walks every statement before it is planned, privilege
// checked or run, and refuses the DDL whose names or declarations are wrong
// on their face: an empty or space-terminated identifier, a second primary
// key, an index named `PRIMARY`, a zero key length, a column type out of
// range. Its order is the walk's: the statement's own checks on entry, the
// constraint nodes beneath it, then the checks Go runs on leaving a CREATE
// TABLE (`checkAutoIncrement`, `checkContainDotColumn`). The first error
// stops the walk. The checks that need the infoschema (a LIKE source, a
// DROP TEMPORARY target) stay with the session, which owns the catalog.

use tidb_ast::{
    AlterPartitionAction, AlterTableAction, ColumnDef, ColumnOption, ColumnTypeArg,
    CreateTableStmt, CreateTableTemporary, DdlStmt, IndexConstraintKind, IndexPart, Stmt,
    TableConstraint, TableOption,
};
use tidb_datatype::FieldTypeCode;

use tidb_hack::GoCaseCompare;
use tidb_hack::GoToLower;
use tidb_terror::MysqlError;


/// Go's preprocessor grammar checks over one DDL statement. `strict` is the
/// session's strict SQL mode, which decides whether an over-long VARCHAR is
/// an error or is left to be converted to TEXT/BLOB (`hasAutoConvertWarning`).
pub fn check_ddl_grammar(stmt: &Stmt, strict: bool) -> Result<(), MysqlError> {
    let Stmt::Ddl(ddl) = stmt else {
        return Ok(());
    };
    match ddl.as_ref() {
        DdlStmt::CreateDatabase { name, .. } | DdlStmt::DropDatabase { name, .. } => {
            check_database_name(name)
        }
        // `ALTER DATABASE` with no name alters the current database.
        DdlStmt::AlterDatabase { name, .. } => name.as_deref().map_or(Ok(()), check_database_name),
        DdlStmt::CreateTable(create) => check_create_table(create, strict),
        DdlStmt::CreateView(create) => {
            check_table_name(path_name(&create.name))?;
            for column in &create.columns {
                if is_incorrect_identifier_name(column) {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_WRONG_COLUMN_NAME
                            .gen_with_stack_by_args(&[(column.clone()).to_string().into()]),
                    ));
                }
            }
            if !create.definer.current_user {
                check_definer_length(&create.definer.user, "user name", USER_NAME_MAX_LENGTH)?;
                check_definer_length(&create.definer.host, "host name", HOST_NAME_MAX_LENGTH)?;
            }
            Ok(())
        }
        DdlStmt::DropTable(drop) => {
            for path in &drop.names {
                check_table_name(path_name(path))?;
            }
            Ok(())
        }
        DdlStmt::DropSequence(drop) => {
            for path in &drop.names {
                check_table_name(path_name(path))?;
            }
            Ok(())
        }
        DdlStmt::DropView { names, .. } => {
            for path in names {
                check_table_name(path_name(path))?;
            }
            Ok(())
        }
        DdlStmt::RenameTable(rename) => {
            for (from, to) in &rename.pairs {
                check_table_name(path_name(from))?;
                check_table_name(path_name(to))?;
            }
            Ok(())
        }
        DdlStmt::CreateIndex(create) => {
            check_table_name(path_name(&create.table))?;
            if create.name.is_empty() {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX
                        .gen_with_stack_by_args(&[(&create.name).into()]),
                ));
            }
            check_index_info(&create.name, &create.parts)
        }
        DdlStmt::AlterTable(alter) => check_alter_table(alter),
        _ => Ok(()),
    }
}

/// Go `preprocessor.checkRepairTableGrammar` (`preprocess.go:1407`), which
/// the walk runs on entering an `ADMIN REPAIR TABLE`, before its CREATE
/// TABLE and before the planner's SUPER check: refused outside REPAIR MODE
/// and with an empty repair list (`domainutil.RepairInfo`, read by the
/// caller), then both names checked as a RENAME checks them.
pub fn check_repair_table_grammar(
    stmt: &tidb_ast::RepairTableStmt,
    in_repair_mode: bool,
    repair_table_list_empty: bool,
) -> Result<(), MysqlError> {
    let repair_table_fail = |reason: &str| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_REPAIR_TABLE_FAIL.gen_with_stack_by_args(&[reason.into()]),
        )
    };
    if !in_repair_mode {
        return Err(repair_table_fail("TiDB is not in REPAIR MODE"));
    }
    if repair_table_list_empty {
        return Err(repair_table_fail("repair list is empty"));
    }
    check_table_name(path_name(&stmt.table))?;
    check_table_name(path_name(&stmt.create.name))
}

/// Go `preprocessor.handleRepairName`: the table an `ADMIN REPAIR TABLE`
/// names must be one `RepairInfo` holds (`repaired` is its
/// `GetRepairedTableInfoByTableName` answer), outside the memory and system
/// databases. Answers Go's `RepairedTable` and `RepairedDatabase` values.
pub fn handle_repair_name<T, D>(
    schema_lower_name: &str,
    table_lower_name: &str,
    repaired: (Option<T>, Option<D>),
) -> Result<(T, D), MysqlError> {
    let repair_table_fail = |reason: String| {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_REPAIR_TABLE_FAIL.gen_with_stack_by_args(&[reason.into()]),
        )
    };
    if tidb_metadef::is_mem_or_sys_db(schema_lower_name) {
        return Err(repair_table_fail(
            "memory or system database is not for repair".to_owned(),
        ));
    }
    let (table_info, db_info) = repaired;
    let Some(db_info) = db_info else {
        return Err(repair_table_fail(format!(
            "database {schema_lower_name} is not in repair"
        )));
    };
    let Some(table_info) = table_info else {
        return Err(repair_table_fail(format!(
            "table {table_lower_name} is not in repair"
        )));
    };
    Ok((table_info, db_info))
}

/// Go `preprocessor.checkNotInRepair`: a create, drop or rename may not name
/// a table `RepairInfo` holds (`in_repair` is whether
/// `GetRepairedTableInfoByTableName` answered a table).
pub fn check_not_in_repair(table_lower_name: &str, in_repair: bool) -> Result<(), MysqlError> {
    if in_repair {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_TABLE_NAME.gen_with_stack_by_args(&[
                table_lower_name.into(),
                "this table is in repair".into(),
            ]),
        ));
    }
    Ok(())
}

/// Go `util.IsInCorrectIdentifierName`: an empty name, or one ending in a
/// space.
fn is_incorrect_identifier_name(name: &str) -> bool {
    name.is_empty() || name.ends_with(' ')
}

/// The last segment of a written object path: the object's own name.
fn path_name(path: &[tidb_ast::Name]) -> &str {
    path.last().map_or("", |part| part.as_str())
}

fn check_database_name(name: &str) -> Result<(), MysqlError> {
    if is_incorrect_identifier_name(name) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_DB_NAME.gen_with_stack_by_args(&[name.into()]),
        ));
    }
    Ok(())
}

fn check_table_name(name: &str) -> Result<(), MysqlError> {
    if is_incorrect_identifier_name(name) {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_TABLE_NAME.gen_with_stack_by_args(&[name.to_owned().into()]),
        ));
    }
    Ok(())
}

/// `dbterror.ErrWrongStringLength` (1470): `String '%-.70s' is too long for
/// %s (should be no longer than %d)`. The `%-.70s` keeps the first 70 runes of
/// the offending value, so a 255-character host prints as its first 70.
#[must_use]
pub fn wrong_string_length_error(value: &str, kind: &str, maximum: usize) -> MysqlError {
    let shown: String = value.chars().take(70).collect();
    MysqlError::from_terror(
        &tidb_dbterror::ERR_WRONG_STRING_LENGTH.gen_with_stack_by_args(&[
            shown.into(),
            kind.into(),
            maximum.into(),
        ]),
    )
}

/// `dbterror.ErrWrongStringLength` (1470) over a view's DEFINER.
fn check_definer_length(value: &str, kind: &str, maximum: usize) -> Result<(), MysqlError> {
    if value.len() > maximum {
        return Err(wrong_string_length_error(value, kind, maximum));
    }
    Ok(())
}

/// Go `checkCreateTableGrammar`, then the CREATE TABLE's constraint nodes,
/// then `checkAutoIncrement` and `checkContainDotColumn` on leaving it: each
/// sets `p.err` over an earlier refusal, so the last one is reported.
fn check_create_table(create: &CreateTableStmt, strict: bool) -> Result<(), MysqlError> {
    let grammar = check_create_table_grammar(create, strict);
    check_contain_dot_column(create)?;
    check_auto_increment(create)?;
    grammar
}

/// Go `checkCreateTableGrammar`, and the CREATE TABLE's constraint nodes.
fn check_create_table_grammar(create: &CreateTableStmt, strict: bool) -> Result<(), MysqlError> {
    let temporary = create.temporary != CreateTableTemporary::None;
    if temporary {
        for option in &create.table_options {
            match option {
                TableOption::ShardRowIdBits(_) => {
                    return Err(MysqlError::from_terror(
                        &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                            .gen_with_stack_by_args(&["shard_row_id_bits".into()]),
                    ));
                }
                TableOption::PlacementPolicy(_) => {
                    return Err(MysqlError::from_terror(
                        &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                            .gen_with_stack_by_args(&["PLACEMENT".into()]),
                    ));
                }
                _ => {}
            }
        }
    }
    check_table_name(path_name(&create.name))?;
    let mut primary_keys = 0;
    for column in &create.columns {
        if let Err(error) = check_column(column) {
            // Go issue #30328: outside strict mode an over-long VARCHAR is
            // converted to TEXT/BLOB with a warning instead
            // (`hasAutoConvertWarning`).
            let converts = !strict
                && matches!(error, ColumnCheckError::TooBigFieldLength)
                && is_varchar(column);
            if !converts {
                return Err(error.into_driver_error(column));
            }
        }
        primary_keys += check_column_options(temporary, &column.options)?;
        if primary_keys > 1 {
            return Err(MysqlError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_MULTIPLE_PRI_KEY
                    .gen_with_stack_by_args(&[]),
            ));
        }
    }
    for constraint in &create.table_constraints {
        match constraint {
            TableConstraint::Index(index) => match index.kind {
                IndexConstraintKind::PrimaryKey => {
                    if primary_keys > 0 {
                        return Err(MysqlError::from_terror(
                            &tidb_infoschema::infoschema_errors::ERR_MULTIPLE_PRI_KEY
                                .gen_with_stack_by_args(&[]),
                        ));
                    }
                    primary_keys += 1;
                    check_index_info(index.name.as_deref().unwrap_or(""), &index.parts)?;
                }
                IndexConstraintKind::Key
                | IndexConstraintKind::Index
                | IndexConstraintKind::Unique
                | IndexConstraintKind::UniqueKey
                | IndexConstraintKind::UniqueIndex => {
                    let name = index.name.as_deref().unwrap_or("");
                    check_index_info(name, &index.parts)?;
                    if index.is_empty_index {
                        return Err(MysqlError::from_terror(
                            &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX
                                .gen_with_stack_by_args(&[name.into()]),
                        ));
                    }
                }
                _ => {}
            },
            TableConstraint::ForeignKey(foreign_key) => {
                let name = foreign_key.name.as_deref().unwrap_or("");
                check_index_info(name, &foreign_key.parts)?;
                if foreign_key.name.as_deref() == Some("") {
                    return Err(MysqlError::from_terror(
                        &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX
                            .gen_with_stack_by_args(&[name.into()]),
                    ));
                }
            }
            _ => {}
        }
    }
    check_unsupported_table_options(&create.table_options)?;
    if create.ctas.is_some() {
        return Err(MysqlError::unknown(
            "'CREATE TABLE ... SELECT' is not implemented yet",
        ));
    }
    if create.columns.is_empty() && create.like_table.is_none() {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_TABLE_MUST_HAVE_COLUMNS.gen_with_stack_by_args(&[]),
        ));
    }
    if let Some(partitioning) = &create.partitioning {
        if partitioning
            .definitions
            .iter()
            .any(|definition| is_incorrect_identifier_name(&definition.name))
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_PARTITION_NAME.gen_with_stack_by_args(&[]),
            ));
        }
    }
    for constraint in &create.table_constraints {
        if let TableConstraint::Index(index) = constraint {
            check_constraint(index)?;
        }
    }
    Ok(())
}

/// Go `checkConstraintGrammar`'s refusal of a SPATIAL key.
fn check_constraint(constraint: &tidb_ast::IndexConstraintDefinition) -> Result<(), MysqlError> {
    if constraint.kind == IndexConstraintKind::Spatial {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE
                .gen_with_stack("SPATIAL index is not supported"),
        ));
    }
    Ok(())
}

/// Go `checkUnsupportedTableOptions`: reject the two unsupported compatibility
/// clauses (`UNION`, `INSERT_METHOD`) and storage engines outside TiDB's
/// MySQL/MariaDB allowlist (`checkTableEngine`).
pub fn check_unsupported_table_options(options: &[TableOption]) -> Result<(), MysqlError> {
    /// Go `mysqlValidTableEngineNames`.
    const VALID_ENGINES: &[&str] = &[
        "archive",
        "blackhole",
        "csv",
        "example",
        "federated",
        "innodb",
        "memory",
        "merge",
        "mgr_myisam",
        "myisam",
        "ndb",
        "heap",
        "aria",
        "myrocks",
        "tokudb",
    ];

    for option in options {
        match option {
            TableOption::Union(_) => {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_TABLE_OPTION_UNION_UNSUPPORTED,
                ));
            }
            TableOption::InsertMethod(_) => {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_TABLE_OPTION_INSERT_METHOD_UNSUPPORTED,
                ));
            }
            TableOption::Engine(engine)
                if !VALID_ENGINES
                    .iter()
                    .any(|valid| engine.eq_ignore_ascii_case(valid)) =>
            {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_UNKNOWN_ENGINE
                        .gen_with_stack_by_args(&[(engine.clone()).to_string().into()]),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Go `checkAlterTableGrammar`.
fn check_alter_table(alter: &tidb_ast::AlterTableStmt) -> Result<(), MysqlError> {
    check_table_name(path_name(&alter.name))?;
    for action in &alter.actions {
        if let AlterTableAction::RenameTable { new_name } = action {
            check_table_name(path_name(new_name))?;
        }
        let new_columns: &[ColumnDef] = match action {
            AlterTableAction::AddColumn { column, .. }
            | AlterTableAction::ModifyColumn { column, .. }
            | AlterTableAction::ChangeColumn { column, .. } => std::slice::from_ref(column),
            AlterTableAction::AddColumns { columns, .. } => columns,
            _ => &[],
        };
        for column in new_columns {
            check_column(column).map_err(|error| error.into_driver_error(column))?;
        }
        if let AlterTableAction::SetTableOptions { options } = action {
            check_unsupported_table_options(options)?;
        }
        match action {
            AlterTableAction::AddIndexConstraint(index)
                if matches!(
                    index.kind,
                    IndexConstraintKind::Key
                        | IndexConstraintKind::Index
                        | IndexConstraintKind::Unique
                        | IndexConstraintKind::UniqueIndex
                        | IndexConstraintKind::UniqueKey
                        | IndexConstraintKind::PrimaryKey
                ) =>
            {
                check_index_info(index.name.as_deref().unwrap_or(""), &index.parts)?;
            }
            AlterTableAction::AddStatistics { name, .. }
            | AlterTableAction::DropStatistics { name, .. }
                if is_incorrect_identifier_name(name) =>
            {
                return Err(MysqlError::unknown(format!(
                    "Incorrect statistics name: {name}"
                )));
            }
            AlterTableAction::Partition(AlterPartitionAction::Add {
                spec: tidb_ast::AddPartitionSpec::Definitions(definitions),
                ..
            }) if definitions
                .iter()
                .any(|definition| is_incorrect_identifier_name(&definition.name)) =>
            {
                return Err(MysqlError::from_terror(
                    &tidb_dbterror::ERR_WRONG_PARTITION_NAME.gen_with_stack_by_args(&[]),
                ));
            }
            _ => {}
        }
    }
    for action in &alter.actions {
        if let AlterTableAction::AddIndexConstraint(index) = action {
            check_constraint(index)?;
        }
    }
    Ok(())
}

/// Go `checkIndexInfo`: the index name, the number of key parts, zero
/// prefix lengths and repeated columns.
fn check_index_info(name: &str, parts: &[IndexPart]) -> Result<(), MysqlError> {
    if name.go_equal_fold("PRIMARY") {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_WRONG_NAME_FOR_INDEX.gen_with_stack_by_args(&[name.into()]),
        ));
    }
    if parts.len() > MaxKeyParts {
        return Err(MysqlError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_TOO_MANY_KEY_PARTS
                .gen_with_stack_by_args(&[MaxKeyParts.into()]),
        ));
    }
    for part in parts {
        if let IndexPart::Column {
            name,
            prefix_len: Some(0),
            ..
        } = part
        {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_KEY_PART0
                    .gen_with_stack_by_args(&[(name.clone()).to_string().into()]),
            ));
        }
    }
    // Go `checkDuplicateColumnName`.
    let mut seen: Vec<String> = Vec::with_capacity(parts.len());
    for part in parts {
        if let IndexPart::Column { name, .. } = part {
            let folded = name.go_to_lower();
            if seen.contains(&folded) {
                return Err(MysqlError::from_terror(
                    &tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
                        .gen_with_stack_by_args(&[(name.clone()).to_string().into()]),
                ));
            }
            seen.push(folded);
        }
    }
    Ok(())
}

/// Go `checkColumnOptions`: whether the column declares an inline primary
/// key, refusing a virtual generated one and AUTO_RANDOM on a temporary
/// table.
fn check_column_options(temporary: bool, options: &[ColumnOption]) -> Result<usize, MysqlError> {
    let mut primary = 0;
    let mut generated = false;
    let mut stored = false;
    for option in options {
        match option {
            ColumnOption::InlineKey(key)
                if matches!(key.kind, tidb_ast::InlineKeyKind::Primary { .. }) =>
            {
                primary = 1;
            }
            ColumnOption::Generated {
                stored: is_stored, ..
            } => {
                generated = true;
                stored = *is_stored;
            }
            ColumnOption::AutoRandom(_) if temporary => {
                return Err(MysqlError::from_terror(
                    &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                        .gen_with_stack_by_args(&["auto_random".into()]),
                ));
            }
            _ => {}
        }
    }
    if primary > 0 && generated && !stored {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN.gen_with_stack_by_args(&[
                ("Defining a virtual generated column as primary key".to_owned())
                    .to_string()
                    .into(),
            ]),
        ));
    }
    Ok(primary)
}

/// Why Go's `checkColumn` refuses a column definition.
enum ColumnCheckError {
    WrongColumnName,
    InvalidDefault,
    DisplayWidthOutOfRange,
    TooBigFieldLength,
    WrongFieldSpec,
    TooBigScale { scale: i64, maximum: i64 },
    TooBigDisplayWidth { maximum: i64 },
    MBiggerThanD,
    TooBigSet,
    IllegalSetValue(String),
    TooBigPrecision { precision: i64 },
    InvalidFieldSize,
}

impl ColumnCheckError {
    fn into_driver_error(self, column: &ColumnDef) -> MysqlError {
        let name = &column.name;
        let coded = |proto: &'static tidb_terror::TerrorError, message: String| {
            MysqlError::from_terror(&proto.gen_with_stack(message))
        };
        match self {
            Self::WrongColumnName => MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_COLUMN_NAME
                    .gen_with_stack_by_args(&[(name.clone()).to_string().into()]),
            ),
            Self::InvalidDefault => coded(
                &tidb_dbterror::ERR_INVALID_DEFAULT_VALUE,
                format!("Invalid default value for '{name}'"),
            ),
            Self::DisplayWidthOutOfRange => coded(
                &tidb_datatype::types_errors::ERR_TOO_BIG_DISPLAY_WIDTH,
                format!(
                    "Display width out of range for column '{name}' (max = {})",
                    u32::MAX
                ),
            ),
            Self::TooBigFieldLength => {
                let maximum = if is_varchar(column) {
                    MaxFieldVarCharLength
                } else {
                    MaxFieldCharLength
                };
                coded(
                    &tidb_datatype::types_errors::ERR_TOO_BIG_FIELD_LENGTH,
                    format!(
                        "Column length too big for column '{name}' (max = {maximum}); use BLOB or TEXT instead"
                    ),
                )
            }
            Self::WrongFieldSpec => coded(
                &tidb_datatype::types_errors::ERR_WRONG_FIELD_SPEC,
                format!("Incorrect column specifier for column '{name}'"),
            ),
            Self::TooBigScale { scale, maximum } => coded(
                &tidb_datatype::types_errors::ERR_TOO_BIG_SCALE,
                format!(
                    "Too big scale {scale} specified for column '{name}'. Maximum is {maximum}."
                ),
            ),
            Self::TooBigDisplayWidth { maximum } => coded(
                &tidb_datatype::types_errors::ERR_TOO_BIG_DISPLAY_WIDTH,
                format!("Display width out of range for column '{name}' (max = {maximum})"),
            ),
            Self::MBiggerThanD => MysqlError::from_terror(
                &tidb_datatype::types_errors::ERR_M_BIGGER_THAN_D
                    .gen_with_stack_by_args(&[(name.clone()).to_string().into()]),
            ),
            Self::TooBigSet => coded(
                &tidb_datatype::types_errors::ERR_TOO_BIG_SET,
                format!("Too many strings for column {name} and SET"),
            ),
            Self::IllegalSetValue(value) => coded(
                &tidb_datatype::types_errors::ERR_ILLEGAL_VALUE_FOR_TYPE,
                format!("Illegal set '{value}' value found during parsing"),
            ),
            Self::TooBigPrecision { precision } => coded(
                &tidb_datatype::types_errors::ERR_TOO_BIG_PRECISION,
                format!(
                    "Too-big precision {precision} specified for '{name}'. Maximum is {MaxDecimalWidth}."
                ),
            ),
            Self::InvalidFieldSize => coded(
                &tidb_datatype::types_errors::ERR_INVALID_FIELD_SIZE,
                format!("Invalid size for column '{name}'."),
            ),
        }
    }
}

/// Whether the declared type is VARCHAR or VARBINARY (Go `TypeVarchar`).
fn is_varchar(column: &ColumnDef) -> bool {
    column
        .ty
        .type_code()
        .is_some_and(|code| code == FieldTypeCode::Varchar)
}

/// One numeric type argument as Go's parser stores it.
fn type_arg(argument: &ColumnTypeArg) -> Option<i64> {
    match argument {
        ColumnTypeArg::Text(text) => text.parse().ok(),
        ColumnTypeArg::Bytes(_) => None,
    }
}

/// Go `checkColumn`: the column's name, a NOW() default on a type that is
/// not a timestamp, and the declared type's range limits. A type this
/// preprocessor cannot read is left to the DDL builder, which reports it.
fn check_column(column: &ColumnDef) -> Result<(), ColumnCheckError> {
    if is_incorrect_identifier_name(&column.name) {
        return Err(ColumnCheckError::WrongColumnName);
    }
    let Some(code) = column.ty.type_code() else {
        return Ok(());
    };
    if is_invalid_default_value(column, code) {
        return Err(ColumnCheckError::InvalidDefault);
    }
    let args = &column.ty.args;
    let numeric = |index: usize| args.get(index).and_then(type_arg);
    let flen = if matches!(code, FieldTypeCode::Enum | FieldTypeCode::Set) {
        None
    } else {
        numeric(0)
    };
    if flen.is_some_and(|flen| flen > i64::from(u32::MAX)) {
        return Err(ColumnCheckError::DisplayWidthOutOfRange);
    }
    match code {
        FieldTypeCode::String => {
            if flen.is_some_and(|flen| flen > MaxFieldCharLength) {
                return Err(ColumnCheckError::TooBigFieldLength);
            }
        }
        // Go checks a VARCHAR here only when its charset is already known
        // (`tp.GetCharset()` is set by the parser for VARBINARY and an
        // explicit CHARACTER SET); a binary charset admits 65535 bytes. A
        // multi-byte charset's limit is left to the DDL builder.
        FieldTypeCode::Varchar => {
            let binary = tidb_ast::is_intrinsically_binary(&column.ty.name)
                || column
                    .ty
                    .charset
                    .as_deref()
                    .is_some_and(|charset| charset.eq_ignore_ascii_case("binary"));
            if binary && flen.is_some_and(|flen| flen > MaxFieldVarCharLength) {
                return Err(ColumnCheckError::TooBigFieldLength);
            }
        }
        FieldTypeCode::Float | FieldTypeCode::Double => match (flen, numeric(1)) {
            (Some(flen), None) => {
                if code == FieldTypeCode::Float && flen > MaxDoublePrecisionLength {
                    return Err(ColumnCheckError::WrongFieldSpec);
                }
            }
            (Some(flen), Some(decimal)) => {
                if decimal > MaxFloatingTypeScale {
                    return Err(ColumnCheckError::TooBigScale {
                        scale: decimal,
                        maximum: MaxFloatingTypeScale,
                    });
                }
                if flen > MaxFloatingTypeWidth || flen == 0 {
                    return Err(ColumnCheckError::TooBigDisplayWidth {
                        maximum: MaxFloatingTypeWidth,
                    });
                }
                if flen < decimal {
                    return Err(ColumnCheckError::MBiggerThanD);
                }
            }
            _ => {}
        },
        FieldTypeCode::Set => {
            if args.len() > MaxTypeSetMembers {
                return Err(ColumnCheckError::TooBigSet);
            }
            for argument in args {
                if let ColumnTypeArg::Text(member) = argument {
                    if member.contains(',') {
                        return Err(ColumnCheckError::IllegalSetValue(member.clone()));
                    }
                }
            }
        }
        FieldTypeCode::NewDecimal => {
            let decimal = numeric(1);
            if let Some(decimal) = decimal.filter(|decimal| *decimal > MaxDecimalScale) {
                return Err(ColumnCheckError::TooBigScale {
                    scale: decimal,
                    maximum: MaxDecimalScale,
                });
            }
            if let Some(flen) = flen.filter(|flen| *flen > MaxDecimalWidth) {
                return Err(ColumnCheckError::TooBigPrecision { precision: flen });
            }
            if let (Some(flen), Some(decimal)) = (flen, decimal) {
                if flen < decimal {
                    return Err(ColumnCheckError::MBiggerThanD);
                }
            }
        }
        FieldTypeCode::Bit => {
            if let Some(flen) = flen {
                if flen <= 0 {
                    return Err(ColumnCheckError::InvalidFieldSize);
                }
                if flen > MaxBitDisplayWidth {
                    return Err(ColumnCheckError::TooBigDisplayWidth {
                        maximum: MaxBitDisplayWidth,
                    });
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Go `isInvalidDefaultValue`: the LAST default is `NOW()` (which the parser
/// spells `CURRENT_TIMESTAMP`) on a type that is neither TIMESTAMP nor
/// DATETIME.
fn is_invalid_default_value(column: &ColumnDef, code: FieldTypeCode) -> bool {
    let Some(default) = column.options.iter().rev().find_map(|option| match option {
        ColumnOption::Default(expr) => Some(expr),
        _ => None,
    }) else {
        return false;
    };
    !matches!(code, FieldTypeCode::Timestamp | FieldTypeCode::Datetime)
        && matches!(default, tidb_ast::Expr::Func { name, .. }
            if name.eq_ignore_ascii_case("current_timestamp"))
}

/// Whether `expr` is what Go's parser builds as a `*driver.ValueExpr`
/// (`Some(true)` for the NULL literal). A signed number is a unary
/// expression there, not a value.
fn value_expr_is_null(expr: &tidb_ast::Expr) -> Option<bool> {
    use tidb_ast::Expr;
    match expr {
        Expr::Null => Some(true),
        Expr::Value(value) => {
            tidb_expr::ValueExprDatum::of(value).map(|value| value.datum.is_null())
        }
        _ if expr.is_value_expr() => Some(false),
        _ => None,
    }
}

/// Go `checkAutoIncrementOp` over the option at `index`: whether it is
/// AUTO_INCREMENT, refusing a default the column cannot take.
fn check_auto_increment_op(column: &ColumnDef, index: usize) -> Result<bool, MysqlError> {
    let options = &column.options;
    let invalid_default = || {
        MysqlError::from_terror(
            &tidb_dbterror::ERR_INVALID_DEFAULT_VALUE
                .gen_with_stack_by_args(&[column.name.clone().into()]),
        )
    };
    let mut has_auto_increment = false;
    if matches!(options[index], ColumnOption::AutoIncrement) {
        has_auto_increment = true;
        for later in &options[index + 1..] {
            let ColumnOption::Default(expr) = later else {
                continue;
            };
            if value_expr_is_null(expr) == Some(false) {
                return Err(invalid_default());
            }
            if matches!(expr, tidb_ast::Expr::Func { name, .. } if name.eq_ignore_ascii_case("current_date"))
            {
                return Err(invalid_default());
            }
        }
    }
    if let ColumnOption::Default(expr) = &options[index] {
        if index + 1 != options.len() {
            if value_expr_is_null(expr) == Some(true) {
                return Ok(has_auto_increment);
            }
            if options[index + 1..]
                .iter()
                .any(|later| matches!(later, ColumnOption::AutoIncrement))
            {
                // A plain `errors.Errorf`, so 1105 with the same text.
                return Err(MysqlError::unknown(format!(
                    "Invalid default value for '{}'",
                    column.name
                )));
            }
        }
    }
    Ok(has_auto_increment)
}

/// Go `checkAutoIncrement`: one AUTO_INCREMENT column at most, of an
/// integer or floating type.
fn check_auto_increment(create: &CreateTableStmt) -> Result<(), MysqlError> {
    let mut auto_columns = Vec::new();
    for column in &create.columns {
        let mut has_auto_increment = false;
        for index in 0..column.options.len() {
            if check_auto_increment_op(column, index)? {
                has_auto_increment = true;
            }
        }
        if has_auto_increment {
            auto_columns.push(column);
        }
    }
    if auto_columns.len() > 1 {
        return Err(MysqlError::from_terror(
            &tidb_autoid::autoid_errors::ERR_WRONG_AUTO_KEY.gen_with_stack_by_args(&[]),
        ));
    }
    for column in auto_columns {
        let integer_or_float = column.ty.type_code().is_some_and(|code| {
            matches!(
                code,
                FieldTypeCode::Tiny
                    | FieldTypeCode::Short
                    | FieldTypeCode::Long
                    | FieldTypeCode::Float
                    | FieldTypeCode::Double
                    | FieldTypeCode::LongLong
                    | FieldTypeCode::Int24
            )
        });
        if !integer_or_float {
            return Err(MysqlError::unknown(format!(
                "Incorrect column specifier for column '{}'",
                column.name
            )));
        }
    }
    Ok(())
}

/// Go `checkContainDotColumn`: a column written `db.t.c` must name the
/// table being created.
fn check_contain_dot_column(create: &CreateTableStmt) -> Result<(), MysqlError> {
    let table = path_name(&create.name);
    let schema = match create.name.as_slice() {
        [schema, _] => schema.as_str(),
        _ => "",
    };
    for column in &create.columns {
        let (column_schema, column_table) = match column.qualifier.as_slice() {
            [table] => ("", table.as_str()),
            [schema, table] => (schema.as_str(), table.as_str()),
            _ => ("", ""),
        };
        if !column_schema.is_empty() && column_schema != schema {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_DB_NAME.gen_with_stack_by_args(&[column_schema.into()]),
            ));
        }
        if !column_table.is_empty() && column_table != table {
            return Err(MysqlError::from_terror(
                &tidb_dbterror::ERR_WRONG_TABLE_NAME
                    .gen_with_stack_by_args(&[column_table.to_owned().into()]),
            ));
        }
    }
    Ok(())
}

// Go's error constructors this file raises, rendered as the driver rendered
// them (`tidb-dbterror`'s `to_mysql_error` arms, verbatim).

/// Go `ErrFunctionNotExists` for a schema-qualified function.
fn function_not_exists(schema: &str, name: &str) -> PlanError {
    PlanError::from(tidb_expr::expression_errors::ERR_FUNCTION_NOT_EXISTS.gen_with_stack(format!(
        "FUNCTION {}.{} does not exist",
        tidb_mysql::to_lowercase(schema),
        tidb_mysql::to_lowercase(name)
    )))
}

#[cfg(test)]
mod ddl_grammar_tests {
    use super::*;

    #[test]
    fn table_engine_validation_matches_the_go_allowlist_and_error() {
        for engine in [
            "ARCHIVE",
            "blackhole",
            "csv",
            "example",
            "federated",
            "InnoDB",
            "memory",
            "merge",
            "mgr_myisam",
            "myisam",
            "ndb",
            "heap",
            "aria",
            "myrocks",
            "tokudb",
        ] {
            check_unsupported_table_options(&[TableOption::Engine(engine.to_owned())])
                .unwrap_or_else(|error| panic!("Go admits ENGINE={engine}: {error}"));
        }

        let stmt = tidb_parser::parse("CREATE TABLE invalid_engine (id BIGINT) ENGINE=imaginary")
            .expect("the statement parses");
        let error = check_ddl_grammar(&stmt, true)
            .expect_err("Go rejects an engine outside its compatibility allowlist");
        assert_eq!(error.code, 1286);
        assert_eq!(error.state, *b"42000");
        assert_eq!(error.message, "Unknown storage engine 'imaginary'");
    }
}

#[cfg(test)]
mod preprocessor_tests {
    use super::*;

    /// A session in `test`, strict, `tidb_mview_enable` off, no temporary
    /// tables.
    struct TestContext;

    impl PreprocessContext for TestContext {
        fn current_db(&self) -> &str {
            "test"
        }
        fn strict_sql_mode(&self) -> bool {
            true
        }
        fn oracle_sql_mode(&self) -> bool {
            false
        }
        fn is_local_temporary_table(&self, _path: &[tidb_ast::Name]) -> bool {
            false
        }
        fn is_not_global_temporary_table(&self, _path: &[tidb_ast::Name]) -> Result<bool, PlanError> {
            Ok(false)
        }
        fn noop_funcs_mode(&self) -> tidb_variable::set_hooks::NoopFuncsMode {
            tidb_variable::set_hooks::NoopFuncsMode::Off
        }
        fn shared_lock_promotion(&self) -> bool {
            false
        }
        fn auth_user(&self) -> Option<(String, String)> {
            None
        }
        fn in_prepare(&self) -> bool {
            false
        }
        fn table_by_name(&self, _path: &[tidb_ast::Name], _verb: &'static str) -> Result<(), PlanError> {
            Ok(())
        }
        fn sequence_by_name(&self, _path: &[tidb_ast::Name], _verb: &'static str) -> Result<(), PlanError> {
            Ok(())
        }
        fn like_source_info(
            &self,
            _path: &[tidb_ast::Name],
        ) -> Result<Option<tidb_model::GoShared<tidb_model::TableInfo>>, PlanError> {
            Ok(None)
        }
    }

    #[test]
    fn name_const_requires_the_source_literal_shapes() {
        use tidb_ast::{BinaryOp, Expr, UnaryOp};

        let string = || Expr::String("hello".to_owned());
        let int = || Expr::Int("1".into());
        assert!(check_name_const_args(&[string(), int()]).is_ok());
        assert!(
            check_name_const_args(&[string(), Expr::Unary(UnaryOp::Minus, Box::new(int()))])
                .is_ok()
        );

        for args in [
            vec![Expr::Column(tidb_ast::name_path(["a"])), int()],
            vec![string(), Expr::Column(tidb_ast::name_path(["b"]))],
            vec![
                string(),
                Expr::Binary(BinaryOp::Plus, Box::new(int()), Box::new(int())),
            ],
            vec![
                Expr::Func {
                    name: "concat".into(),
                    args: vec![string(), string()],
                    origin_position: 0,
                },
                int(),
            ],
        ] {
            assert_eq!(
                check_name_const_args(&args),
                Err(tidb_exprctx::EvalError::IncorrectArguments(
                    "Incorrect arguments to NAME_CONST".to_owned()
                ))
            );
        }
    }

    /// Go `preprocessor.checkFuncCastExpr` and its NAME_CONST check refuse
    /// the statement in walk order; `JSON_SUM_CRC32` is no `FuncCastExpr`.
    #[test]
    fn preprocess_refuses_cast_declarations_and_name_const_shapes() {
        let run = |sql: &str| {
            let mut stmt = tidb_parser::parse(sql).expect("parses");
            preprocess(&mut stmt, &TestContext)
        };
        let eval = |result: Result<PreprocessorReturn, PlanError>| match result {
            Err(error) => match error.kind() {
                tidb_planner_core_base::PlanErrorKind::Eval(eval) => eval.clone(),
                other => panic!("not an expression error: {other:?}"),
            },
            Ok(_) => panic!("the statement passed the preprocessor"),
        };
        assert_eq!(
            eval(run("select cast(12.1 as decimal(3, 4))")),
            tidb_exprctx::EvalError::InvalidTypeDeclaration {
                code: 1427,
                message:
                    "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '12.1')."
                        .to_owned(),
            }
        );
        assert_eq!(
            eval(run("select cast(1 as datetime(7))")),
            tidb_exprctx::EvalError::InvalidTypeDeclaration {
                code: 1426,
                message: "Too-big precision 7 specified for 'CAST'. Maximum is 6.".to_owned(),
            }
        );
        // TIME's fsp is the rewriter's check.
        assert!(run("select cast(1 as time(7))").is_ok());
        assert_eq!(
            eval(run("select name_const('x', cast(1 as double))")),
            tidb_exprctx::EvalError::IncorrectArguments(
                "Incorrect arguments to NAME_CONST".to_owned()
            )
        );
        // The first refusal in walk order wins.
        assert_eq!(
            eval(run(
                "select cast(1 as decimal(70)), name_const('x', a) from t"
            )),
            tidb_exprctx::EvalError::InvalidTypeDeclaration {
                code: 1426,
                message: "Too-big precision 70 specified for '1'. Maximum is 65.".to_owned(),
            }
        );
        let names = run("select @a, @b := 1, @b from t1 join db.t2 as of timestamp now()")
            .expect("preprocesses");
        assert_eq!(
            names.table_names[..],
            [
                ("".into(), "t1".into()),
                ("db".into(), "t2".into())
            ]
        );
        assert!(names.has_as_of);
        assert_eq!(
            names.readonly_user_vars,
            ["a".to_owned()].into_iter().collect()
        );
    }
}

/// Runs Go's set-operation and derived-alias preprocessing over a complete
/// query, including the ORACLE-mode exception for unnamed derived tables.
///
/// Go's preprocessor is a full `ast.Visitor`, so EVERY child query is
/// visited: a CTE definition, a derived table in `FROM`, a scalar subquery, an
/// `IN`/`EXISTS` subquery, and a nested set operation all reach
/// `checkSetOprSelectList`. Validating only the outer `SetOprStmt` (plus its
/// own `WITH`) accepted
/// `select 1 from (select a from t0 limit 1 union all select a from t0 limit 1) tmp`,
/// which Go rejects with 1221.
pub fn validate_query_usage(
    query: &impl tidb_ast::Visitable,
    ctx: &tidb_sessionctx::StmtContext,
) -> Result<(), tidb_driver_error::DriverError> {
    struct QueryUsage {
        error: Option<tidb_terror::TerrorError>,
        oracle_mode: bool,
    }

    impl tidb_ast::VisitorRef for QueryUsage {
        fn enter(&mut self, node: &dyn Any) -> bool {
            self.error = query_usage_error(node, self.oracle_mode);
            self.error.is_some()
        }

        fn leave(&mut self, _node: &dyn Any) -> bool {
            self.error.is_none()
        }
    }

    let mut visitor = QueryUsage {
        error: None,
        oracle_mode: ctx.ddl_sql_mode() & tidb_mysql::ModeOracle.0 != 0,
    };
    tidb_ast::Visitable::accept_ref(query, &mut visitor);
    visitor.error.map_or(Ok(()), |error| Err(error.into()))
}

/// Go `preprocessor.Enter`'s `*ast.TableSource` and `*ast.SetOprSelectList`
/// arms: a derived table without its alias, or a set operation whose terms
/// carry what only the whole may.
#[inline(always)]
fn query_usage_error(node: &dyn Any, oracle_mode: bool) -> Option<tidb_terror::TerrorError> {
    if let Some(tidb_ast::JoinNode::Derived { alias, .. }) = node.downcast_ref::<tidb_ast::JoinNode>() {
        return (!oracle_mode && alias.as_ref().is_none_or(|alias| alias.is_empty()))
            .then(|| tidb_dbterror::ERR_DERIVED_MUST_HAVE_ALIAS.gen_with_stack_by_args(&[]));
    }
    check_set_opr_select_list(node.downcast_ref::<tidb_ast::SetOprStmt>()?).err()
}

/// Go `preprocessor.checkSetOprSelectList`: every term but the last must put
/// its own `ORDER BY`/`LIMIT` inside parentheses. `INTO` is incompatible with
/// UNION even when that term is parenthesized. A set operation that is the
/// last term is checked when the walk reaches it.
fn check_set_opr_select_list(stmt: &tidb_ast::SetOprStmt) -> Result<(), tidb_terror::TerrorError> {
    let wrong_usage =
        |clause: &str| Err(tidb_plannererrors::ERR_WRONG_USAGE.gen_with_stack_by_args(&["UNION".into(), clause.into()]));
    for term in stmt.terms.split_last().map_or(&[][..], |(_, terms)| terms) {
        match &term.body {
            tidb_ast::SetOprTermBody::Nested(nested) => check_set_opr_select_list(nested)?,
            tidb_ast::SetOprTermBody::Select(select) if select.into_outfile.is_some() => return wrong_usage("INTO"),
            tidb_ast::SetOprTermBody::Select(_) if term.in_braces => {}
            tidb_ast::SetOprTermBody::Select(select) if select.limit.is_some() => return wrong_usage("LIMIT"),
            tidb_ast::SetOprTermBody::Select(select) if !select.order_by.is_empty() => return wrong_usage("ORDER BY"),
            tidb_ast::SetOprTermBody::Select(_) => {}
        }
    }
    Ok(())
}

/// Go `preprocessor.checkCreateViewWithSelectGrammar` over
/// `checkCreateViewWithSelect`: each SELECT of the body -- the body itself, or
/// every term of a set operation, nested ones included -- may not carry an
/// `INTO` clause (1350), and its lock becomes `SelectLockNone`. Returns which
/// of them had a lock, in body order, for the trailing space
/// `ddl.BuildViewInfo` restores in its place.
///
/// # Errors
///
/// `ErrViewSelectClause` for a SELECT with `INTO OUTFILE`.
pub fn check_create_view_with_select(
    query: &mut tidb_ast::QueryStmt,
) -> Result<Vec<bool>, PlanError> {
    fn check(select: &mut tidb_ast::SelectStmt, locked: &mut Vec<bool>) -> Result<(), PlanError> {
        if select.into_outfile.is_some() {
            return Err(PlanError::from(
                (&tidb_dbterror::ERR_VIEW_SELECT_CLAUSE)
                    .gen_with_stack("View's SELECT contains a 'INFO' clause".to_owned()),
            ));
        }
        locked.push(select.lock.take().is_some());
        Ok(())
    }
    fn check_set_opr(
        set_opr: &mut tidb_ast::SetOprStmt,
        locked: &mut Vec<bool>,
    ) -> Result<(), PlanError> {
        for term in &mut set_opr.terms {
            match &mut term.body {
                tidb_ast::SetOprTermBody::Select(select) => check(select, locked)?,
                tidb_ast::SetOprTermBody::Nested(nested) => check_set_opr(nested, locked)?,
            }
        }
        Ok(())
    }
    let mut locked = Vec::new();
    match query {
        tidb_ast::QueryStmt::Select(select) => check(select, &mut locked)?,
        tidb_ast::QueryStmt::SetOpr(set_opr) => check_set_opr(set_opr, &mut locked)?,
    }
    Ok(locked)
}

/// Go `preprocessor.checkCreateTableGrammar`'s `CREATE TABLE ... LIKE` arm
/// (`preprocess.go:933`): a temporary source is refused, and a temporary
/// copy may not inherit what a temporary table cannot carry
/// (`checkReferInfoForTemporaryTable`).
pub fn check_create_table_like_source(
    source: &tidb_model::TableInfo,
    temporary: tidb_ast::CreateTableTemporary,
) -> Result<(), tidb_terror::MysqlError> {
    if source.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["create table like".into()]),
        ));
    }
    if temporary == tidb_ast::CreateTableTemporary::None {
        return Ok(());
    }
    if source.auto_random_bits != 0 {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["auto_random".into()]),
        ));
    }
    if source.pre_split_regions != 0 {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["pre split regions".into()]),
        ));
    }
    if source.partition.is_some() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_PARTITION_NO_TEMPORARY,
        ));
    }
    if source.shard_row_id_bits != 0 {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["shard_row_id_bits".into()]),
        ));
    }
    if source.placement_policy_ref.is_some() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&["placement".into()]),
        ));
    }
    Ok(())
}

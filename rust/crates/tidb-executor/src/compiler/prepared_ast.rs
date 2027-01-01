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

//! The parsed statement retained by PREPARE and its execute-time bound clone.
//!
//! Go stores this as `PlanCacheStmt.PreparedAst`. The retained point-get and
//! general SELECT descriptors retain syntax and key metadata; the session
//! owns cached physical plans and rebuilds execution state for every EXECUTE.

#[allow(unused_imports)]
use super::*;
use std::sync::Arc;

use tidb_ast::Stmt;
use tidb_datatype::Datum;
use crate::{
    DriverError, PlanCacheStmt,
};


/// One statement parsed under the SQL mode in force at PREPARE time.
#[derive(Clone, Debug)]
pub struct PreparedAst {
    /// Go `PlanCacheStmt.SchemaVersion`, shared by clones of this prepared definition.
    schema_version: Arc<std::sync::atomic::AtomicU64>,
    /// Shared by clones (an EXECUTE takes a clone of its definition).
    sql: Arc<str>,
    statement: Arc<Stmt>,
    parameter_count: usize,
    /// Go `PlanCacheStmt.VisitInfos`: the table privileges this statement
    /// demands, derived once at PREPARE against the database current then
    /// and checked by every EXECUTE (`checkPreparedPriv`).
    privilege_requests: Arc<[crate::table_privilege::TablePrivilegeRequest]>,
    /// The definition its cached plans are kept under.
    plan_cache_stmt: Option<Arc<PlanCacheStmt>>,
    /// Go `PlanCacheStmt.StmtCacheable`: whether PREPARE found the statement
    /// cacheable; [`Self::plan_cache_stmt`] exists only while it holds.
    stmt_cacheable: bool,
    /// Go `PlanCacheStmt.UncacheableReason`.
    uncacheable_reason: Option<Arc<str>>,
    /// Go `PlanCacheStmt.SnapshotTSEvaluator`.
    snapshot_ts_evaluator: Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
    /// The charset the statement was parsed with, which its literals keep.
    charset_info: tidb_variable::vars::CharsetInfo,
    /// Go `PlanCacheStmt.dbName` / `tblName`.
    table_names: PreparedTableNames,
    /// The tables the build resolved (`StmtCtx.RelatedTableIDs`), a view's
    /// base tables included, as `(database, name)`.
    related_tables: Arc<[(tidb_ast::Name, tidb_ast::Name)]>,
    /// The statement's parameter markers in binding order, once asked
    /// ([`Self::marker_orders`]); shared by clones.
    marker_orders: Arc<std::sync::OnceLock<Vec<usize>>>,
    /// Whether the statement has a locking clause, which each EXECUTE's path
    /// depends on.
    has_lock_clause: bool,
    /// Go `PrepareExec.Fields`' columns and names, over the database current
    /// at PREPARE.
    result_columns: Arc<crate::driver::PlannedResultColumns>,
}

pub use tidb_planner::plan_cache_utils::PreparedPlanCacheEnvironmentCache;

/// Go `PlanCacheStmt.dbName` / `tblName`: the tables each EXECUTE locks
/// (`planCachePreprocess` step 3). Go preprocesses the statement again only
/// when the schema version moved (step 4); the names are kept with the
/// version they were preprocessed under. Shared by clones of a definition.
#[derive(Debug, Clone, Default)]
pub struct PreparedTableNames(Arc<tidb_goruntime::sync::Mutex<Option<(u64, Arc<[(tidb_ast::Name, tidb_ast::Name)]>)>>>);

impl PreparedTableNames {
    /// Hands `read` the names preprocessed under `schema_version`; `None`
    /// when there are none.
    pub fn with<R>(&self, schema_version: u64, read: impl FnOnce(&[(tidb_ast::Name, tidb_ast::Name)]) -> R) -> Option<R> {
        let names = self.0.lock().ok()?;
        names
            .as_ref()
            .filter(|(version, _)| *version == schema_version)
            .map(|(_, names)| read(names))
    }

    /// Keeps the names preprocessed under `schema_version`.
    pub fn set(&self, schema_version: u64, names: Arc<[(tidb_ast::Name, tidb_ast::Name)]>) {
        if let Ok(mut kept) = self.0.lock() {
            *kept = Some((schema_version, names));
        }
    }
}

/// Go `planCachePreprocess` under a changed schema: a `Preprocess` error is
/// `ErrSchemaChanged` over its text. A missing table and a refused no-op
/// clause are the preprocessor's here; any other error is planning's own.
pub fn schema_changed_error(error: DriverError) -> DriverError {
    let inner = error.clone().to_mysql_error();
    let preprocessor = [
        tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.identity(),
        tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL.identity(),
    ];
    if !inner.identity.is_some_and(|identity| preprocessor.contains(&identity)) {
        return error;
    }
    DriverError::from(
        tidb_plannererrors::ERR_SCHEMA_CHANGED
            .gen_with_stack(format!("Schema change caused error: {}", inner.error_string())),
    )
}

/// Go `planCachePreprocess` step 3: every table the statement was built over
/// is still found by its name.
///
/// # Errors
///
/// `ErrSchemaChanged` over the lookup's 1146.
pub fn check_related_tables(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    related_tables: &[(tidb_ast::Name, tidb_ast::Name)],
) -> Result<(), DriverError> {
    for (database, name) in related_tables {
        // A memory table is never dropped, and may not be loaded yet.
        if !tidb_metadef::is_mem_db(database) {
            catalog.table_by_name(database, name).map_err(|error| schema_changed_error(error.into()))?;
        }
    }
    Ok(())
}

impl PreparedAst {
    /// The order in which binding visits this statement's parameter markers
    /// ([`tidb_planner::plan_cache::statement_marker_orders`]): an EXECUTE
    /// that serves a cached plan checks its values against it
    /// ([`tidb_planner::plan_cache::check_bind`]) instead of binding a copy
    /// of the statement.
    #[must_use]
    pub fn marker_orders(&self) -> &[usize] {
        self.marker_orders
            .get_or_init(|| tidb_planner::plan_cache::statement_marker_orders(&self.statement))
    }

    /// The columns the statement answers with the plan's output names, both
    /// empty when it answers no rows.
    #[must_use]
    pub fn result_columns(&self) -> &crate::driver::PlannedResultColumns {
        &self.result_columns
    }

    /// Whether the statement has a locking clause.
    #[must_use]
    pub const fn has_lock_clause(&self) -> bool {
        self.has_lock_clause
    }

    /// Go `PlanCacheStmt.dbName` / `tblName`.
    #[must_use]
    pub fn table_names(&self) -> &PreparedTableNames {
        &self.table_names
    }

    /// The tables the build resolved, as `(database, name)`.
    #[must_use]
    pub fn related_tables(&self) -> &[(tidb_ast::Name, tidb_ast::Name)] {
        &self.related_tables
    }

    /// Go `PlanCacheStmt.SnapshotTSEvaluator`.
    #[must_use]
    pub fn snapshot_ts_evaluator(&self) -> Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator> {
        self.snapshot_ts_evaluator
    }

    /// The charset the statement was parsed with.
    #[must_use]
    pub fn charset_info(&self) -> &tidb_variable::vars::CharsetInfo {
        &self.charset_info
    }

    /// Go `PlanCacheStmt.StmtCacheable`.
    #[must_use]
    pub fn stmt_cacheable(&self) -> bool {
        self.stmt_cacheable
    }

    /// Go `PlanCacheStmt.UncacheableReason`, which every EXECUTE warns of.
    #[must_use]
    pub fn uncacheable_reason(&self) -> Option<&str> {
        self.uncacheable_reason.as_deref()
    }

    /// Go `PlanCacheStmt.StmtCacheable = cacheable`: an uncacheable statement
    /// plans every EXECUTE afresh, so its cached plans go.
    pub fn set_stmt_cacheable(&mut self, cacheable: bool) {
        self.stmt_cacheable = cacheable;
        if !cacheable {
            self.plan_cache_stmt = None;
        }
    }

    /// What an EXECUTE under `current_version` reports for `error`
    /// ([`schema_changed_error`] once the schema has moved on).
    pub fn schema_change_error(&self, current_version: u64, error: DriverError) -> DriverError {
        if self.schema_version() == current_version {
            return error;
        }
        schema_changed_error(error)
    }

    /// Go `PlanCacheStmt.SchemaVersion`.
    #[must_use]
    pub fn schema_version(&self) -> u64 {
        self.schema_version.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Go `planCachePreprocess`: retain the schema version after successful preprocessing.
    pub fn set_schema_version(&self, version: u64) {
        self.schema_version
            .store(version, std::sync::atomic::Ordering::Relaxed);
    }

    /// The privilege requests PREPARE derived (Go `PlanCacheStmt.VisitInfos`).
    pub fn privilege_requests(&self) -> &[crate::table_privilege::TablePrivilegeRequest] {
        &self.privilege_requests
    }

    /// The original statement text retained for process metadata and routing.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The number of execute-time values this statement requires.
    #[must_use]
    pub const fn parameter_count(&self) -> usize {
        self.parameter_count
    }

    /// The statement parsed under PREPARE-time SQL semantics.
    #[must_use]
    pub fn statement(&self) -> &Stmt {
        &self.statement
    }

    /// The retained statement itself, shared by clones of the definition.
    #[must_use]
    pub fn shared_statement(&self) -> &Arc<Stmt> {
        &self.statement
    }


    /// The definition of a cacheable query, INSERT, UPDATE or DELETE, whose
    /// physical plan is generated on the first EXECUTE and rebuilt on later
    /// cache hits. An execution reads it in place.
    #[must_use]
    pub fn plan_cache_stmt(&self) -> Option<&Arc<PlanCacheStmt>> {
        self.plan_cache_stmt.as_ref()
    }

    /// Clones the retained tree and installs this execution's values on its
    /// parameter markers, matching Go's immutable prepared definition plus
    /// per-execution marker state.
    pub fn bind(&self, values: &[Datum]) -> Result<Stmt, DriverError> {
        crate::bind_statement(Stmt::clone(&self.statement), values)
    }
}

pub use tidb_planner::plan_cache::GenerateNewPlanError;


/// Go `GetPlanFromPlanCache` over the session's prepared statements.
pub trait PreparedAstCompile: super::CompilerSession {
    /// Go `TblInfo2UnionScan`'s dirty tables
    /// ([`tidb_planner::plan_cache_utils::plan_cache_dirty_tables`]).
    fn plan_cache_dirty_tables(&self) -> tidb_kv::staged_writes::DirtyTableIds {
        tidb_planner::plan_cache_utils::plan_cache_dirty_tables(self)
    }

    /// Go `NewPlanCacheKey`'s session facts
    /// ([`tidb_planner::plan_cache_utils::prepared_plan_cache_environment`]).
    fn prepared_plan_cache_environment(&self) -> Option<Arc<crate::PreparedPlanCacheEnvironment>> {
        tidb_planner::plan_cache_utils::prepared_plan_cache_environment(self)
    }

    /// [`Self::prepared_plan_cache_environment`] with the matched binding's
    /// SQL in the key.
    fn prepared_plan_cache_environment_for_binding(
        &self,
        binding_sql: Option<&str>,
    ) -> Option<Arc<crate::PreparedPlanCacheEnvironment>> {
        tidb_planner::plan_cache_utils::prepared_plan_cache_environment_for_binding(self, binding_sql)
    }

    /// Parses and retains the statement under this session's current SQL mode.
    fn prepare_ast(&mut self, sql: &str) -> Result<PreparedAst, DriverError> {
        let statement = self.parse_statement(sql)?;
        self.prepare_ast_parsed(sql, statement)
    }

    /// [`Self::prepare_ast`] over the statement the front end already parsed
    /// from `sql` (Go `PrepareExec` works on the node `ParseSQL` produced).
    fn prepare_ast_parsed(&mut self, sql: &str, statement: Stmt) -> Result<PreparedAst, DriverError> {
        // Go `PrepareExec.needReset`: the binary protocol's PREPARE resets
        // the statement context itself.
        self.reset_statement_related_table_ids();
        self.generate_plan_cache_stmt_with_ast(sql, statement, true)
    }

    /// Go `GeneratePlanCacheStmtWithAST` for PREPARE. Under `need_reset`
    /// (Go `PrepareExec.needReset`, the binary protocol) the statement is
    /// planned in its own context; the SQL `PREPARE` plans it in PREPARE's,
    /// which `ResetContextOfStmt`'s default arm lets ignore truncation.
    fn generate_plan_cache_stmt_with_ast(
        &mut self,
        sql: &str,
        mut statement: Stmt,
        need_reset: bool,
    ) -> Result<PreparedAst, DriverError> {
        use super::prepared::PrepareExec as _;
        let parameter_count = crate::parsed_parameter_count(&statement);
        // DDL statements can not accept parameters.
        if matches!(statement, Stmt::Ddl(_)) && parameter_count > 0 {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_PREPARE_DDL.gen_with_stack_by_args(&[]),
            ));
        }
        if super::prepared::is_unpreparable(&statement) {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_UNSUPPORTED_PS.gen_with_stack_by_args(&[]),
            ));
        }
        // The PREPARE response counts the parameters in two bytes.
        if parameter_count > usize::from(u16::MAX) {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_PS_MANY_PARAM.gen_with_stack_by_args(&[]),
            ));
        }
        // `handleTableName` pins every unqualified name to the database
        // current now, so the retained statement, its requests and every
        // EXECUTE after a `USE` name the same tables.
        let preprocessed =
            tidb_planner::preprocess::preprocess_in_prepare(&mut statement, self.preprocess_context())
                .map_err(crate::driver::planner_error_to_driver)?;
        self.append_noop_warnings(&preprocessed);
        self.deny_missing_tables_without_privileges(&statement)?;
        let (snapshot_ts_evaluator, stale_info_schema) =
            self.prepare_stale_read(&statement, &preprocessed)?;
        let validated_query = self.prepare_validated_query(&statement)?;
        // The context's sequence and key-decode snapshots consult the
        // catalog, so it is built before the catalog is locked.
        let planner_context = if need_reset {
            self.statement_context_for_stmt(&statement, false)
        } else {
            self.statement_context(false).with_truncate_level(tidb_exprctx::Level::Ignore)
        }
        .without_optimize_engine_removal();
        let reads_stale = stale_info_schema.is_some();
        // PREPARE resolves against the session's infoschema, LOCAL temporary
        // tables included, under the open transaction.
        let catalog = match stale_info_schema {
            Some(catalog) => catalog,
            None => self.with_catalog_scope(true, |catalog| Ok(catalog.clone()))?,
        };
        self.check_prepared_tables(&statement, &catalog)?;
        let cacheable = self.plan_cache_stmt_cacheable(&mut statement, &catalog);
        let result_columns =
            self.check_prepare_plan(&statement, validated_query.as_ref(), parameter_count, &catalog, &planner_context)?;
        // The entry keys on the tables the build resolved.
        let related_tables: Vec<(tidb_ast::Name, tidb_ast::Name)> = self
            .statement_related_table_ids()
            .into_iter()
            .filter_map(|id| {
                let (database, table) = catalog.table_by_id(id)?;
                Some((database.into(), table.read_meta().name.original().into()))
            })
            .collect();
        let plan_cache_stmt = cacheable
            .is_ok()
            .then(|| {
                let current_db = self.session_vars().current_db.as_str();
                collect_plan_cache_stmt(&statement, parameter_count, current_db, &related_tables, sql)
            })
            .flatten();
        // The build reads each variable as its value now, and its visit infos
        // are what `checkPreparedPriv` checks: PREPARE itself is refused
        // without the statement's privileges.
        let built = match &validated_query {
            Some(bound @ Stmt::Dml(_)) => bound,
            _ => &statement,
        };
        let privilege_requests = self.collect_prepared_privileges(built, !need_reset)?;
        self.check_prepared_priv(&privilege_requests)?;
        // The version PREPARE planned against, a stale read's included.
        let schema_version = if reads_stale {
            catalog.schema_version()
        } else {
            self.with_catalog_mut(|catalog| Ok(catalog.schema_version()))?
        };
        Ok(PreparedAst {
            schema_version: Arc::new(std::sync::atomic::AtomicU64::new(schema_version)),
            sql: sql.into(),
            has_lock_clause: crate::access_path::has_lock_clause(&statement),
            statement: Arc::new(statement),
            parameter_count,
            privilege_requests: privilege_requests.into(),
            plan_cache_stmt,
            stmt_cacheable: cacheable.is_ok(),
            uncacheable_reason: cacheable.err().map(Arc::from),
            snapshot_ts_evaluator,
            charset_info: self.session_vars().charset_info(),
            table_names: PreparedTableNames::default(),
            related_tables: related_tables.into(),
            marker_orders: Arc::default(),
            result_columns: Arc::new(result_columns),
        })
    }

    /// Go `rebuildFromPrepareCache`: a definition of its own over what
    /// `cached` was built to. The statement is only preprocessed again; Go
    /// parses it again too, for parameter markers this tree does not hold.
    ///
    /// # Errors
    ///
    /// The preprocessor's, such as a local temporary table that is gone.
    fn rebuild_from_prepare_cache(&mut self, cached: &PreparedAst) -> Result<PreparedAst, DriverError> {
        let mut statement = Stmt::clone(&cached.statement);
        let preprocessed =
            tidb_planner::preprocess::preprocess_in_prepare(&mut statement, self.preprocess_context())
                .map_err(crate::driver::planner_error_to_driver)?;
        self.append_noop_warnings(&preprocessed);
        let catalog = self.with_catalog_scope(true, |catalog| Ok(catalog.clone()))?;
        self.check_prepared_tables(&statement, &catalog)?;
        let plan_cache_stmt = cached.plan_cache_stmt.as_ref().and_then(|plan| {
            collect_plan_cache_stmt(
                &statement,
                cached.parameter_count,
                &plan.current_database,
                &cached.related_tables,
                &cached.sql,
            )
        });
        Ok(PreparedAst {
            schema_version: Arc::new(std::sync::atomic::AtomicU64::new(cached.schema_version())),
            statement: Arc::new(statement),
            plan_cache_stmt,
            table_names: PreparedTableNames::default(),
            ..cached.clone()
        })
    }
}

/// Go `CollectPlanCacheStmtInfo`: what the plan cache keeps of the statement,
/// over the tables its build resolved.
fn collect_plan_cache_stmt(
    statement: &Stmt,
    parameter_count: usize,
    current_db: &str,
    related_tables: &[(tidb_ast::Name, tidb_ast::Name)],
    sql: &str,
) -> Option<Arc<PlanCacheStmt>> {
    let plan = PlanCacheStmt::new(statement, parameter_count, current_db)?;
    let tables = related_tables
        .iter()
        .map(|(database, name)| tidb_infoschema::CatalogTableKey::new(database, name));
    Some(Arc::new(plan.with_related_tables(tables).with_sql(sql)))
}

impl<T: super::CompilerSession> PreparedAstCompile for T {}

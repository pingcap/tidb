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
    dml_plan: Option<Arc<PlanCacheStmt>>,
    select_plan: Option<Arc<PlanCacheStmt>>,
    /// Go `PlanCacheStmt.StmtCacheable`: whether PREPARE found the statement
    /// cacheable; the cached plans above exist only while it holds.
    stmt_cacheable: bool,
    /// Go `PlanCacheStmt.UncacheableReason`.
    uncacheable_reason: Option<Arc<str>>,
    /// Go `PlanCacheStmt.SnapshotTSEvaluator`.
    snapshot_ts_evaluator: Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
    /// The charset the statement was parsed with, which its literals keep.
    charset_info: tidb_variable::vars::CharsetInfo,
    /// Go `PlanCacheStmt.dbName` / `tblName`.
    table_names: PreparedTableNames,
    /// The statement's parameter markers in binding order, once asked
    /// ([`Self::marker_orders`]); shared by clones.
    marker_orders: Arc<std::sync::OnceLock<Vec<usize>>>,
    /// The statement's locking clauses, which each EXECUTE's path depends on.
    lock_clauses: crate::access_path::LockClauses,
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
        if !tidb_metadef::is_mem_db(database) && catalog.table_in(database, name).is_none() {
            return Err(schema_changed_error(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[database.as_str().into(), name.as_str().into()]),
            )));
        }
    }
    Ok(())
}

impl PreparedAst {
    /// Go `ast.Prepared` of a statement parsed from `sql` under `schema_version`.
    pub fn from_parsed(
        schema_version: u64,
        sql: String,
        statement: Stmt,
        parameter_count: usize,
        privilege_requests: Vec<crate::table_privilege::TablePrivilegeRequest>,
        dml_plan: Option<PlanCacheStmt>,
        select_plan: Option<PlanCacheStmt>,
        cacheable: Result<(), String>,
        snapshot_ts_evaluator: Option<tidb_planner::plan_cache_utils::SnapshotTsEvaluator>,
        charset_info: tidb_variable::vars::CharsetInfo,
    ) -> Self {
        Self {
            schema_version: Arc::new(std::sync::atomic::AtomicU64::new(schema_version)),
            sql: sql.into(),
            lock_clauses: crate::access_path::LockClauses::of(&statement),
            statement: Arc::new(statement),
            parameter_count,
            privilege_requests: privilege_requests.into(),
            dml_plan: dml_plan.map(Arc::new),
            select_plan: select_plan.map(Arc::new),
            stmt_cacheable: cacheable.is_ok(),
            uncacheable_reason: cacheable.err().map(Arc::from),
            snapshot_ts_evaluator,
            charset_info,
            table_names: PreparedTableNames::default(),
            marker_orders: Arc::default(),
        }
    }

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

    /// The statement's locking clauses.
    #[must_use]
    pub const fn lock_clauses(&self) -> crate::access_path::LockClauses {
        self.lock_clauses
    }

    /// Go `PlanCacheStmt.dbName` / `tblName`.
    #[must_use]
    pub fn table_names(&self) -> &PreparedTableNames {
        &self.table_names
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
            self.dml_plan = None;
            self.select_plan = None;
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


    /// The immutable DML plan compiled while the statement was prepared.
    #[must_use]
    pub fn dml_plan(&self) -> Option<Arc<PlanCacheStmt>> {
        self.dml_plan.clone()
    }

    /// The prepared SELECT descriptor whose full physical tree is generated
    /// on the first EXECUTE and rebuilt on later cache hits.
    #[must_use]
    pub fn select_plan(&self) -> Option<Arc<PlanCacheStmt>> {
        self.select_plan.clone()
    }

    /// [`Self::select_plan`], borrowed: an execution reads it in place.
    #[must_use]
    pub fn select_plan_ref(&self) -> Option<&Arc<PlanCacheStmt>> {
        self.select_plan.as_ref()
    }

    /// [`Self::dml_plan`], borrowed: an execution reads it in place.
    #[must_use]
    pub fn dml_plan_ref(&self) -> Option<&Arc<PlanCacheStmt>> {
        self.dml_plan.as_ref()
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
    fn prepare_ast_parsed(
        &mut self,
        sql: &str,
        mut statement: Stmt,
    ) -> Result<PreparedAst, DriverError> {
        // Go `PrepareExec.needReset`: the binary protocol's PREPARE resets
        // the statement context itself.
        self.reset_statement_related_table_ids();
        // Go `GeneratePlanCacheStmtWithAST`: DDL statements can not accept
        // parameters.
        if matches!(statement, Stmt::Ddl(_)) && crate::parsed_parameter_count(&statement) > 0 {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_PREPARE_DDL.gen_with_stack_by_args(&[]),
            ));
        }
        // Go `GeneratePlanCacheStmtWithAST` preprocesses the node first
        // (`handleTableName` pins every unqualified name to the current
        // database), then collects the `VisitInfos` from it -- so the retained
        // statement, its requests and every EXECUTE name the same tables.
        let preprocessed =
            tidb_planner::preprocess::preprocess_in_prepare(&mut statement, self.preprocess_context())
                .map_err(crate::driver::planner_error_to_driver)?;
        self.append_noop_warnings(&preprocessed);
        let (snapshot_ts_evaluator, stale_info_schema) =
            self.prepare_stale_read(&statement, &preprocessed)?;
        let parameter_count = crate::parsed_parameter_count(&statement);
        let privilege_requests = self.collect_prepared_privileges(&statement, false)?;
        let planner_context =
            self.statement_context_for_stmt(&statement, false).without_optimize_engine_removal();
        // Go `GeneratePlanCacheStmtWithAST`'s build: a PREPARE of what does
        // not plan is refused now, against the schema it resolves in. The
        // entry keys on the tables the build resolved
        // (`StmtCtx.RelatedTableIDs`), a view's base tables included.
        let cacheable;
        let related_tables: Vec<tidb_infoschema::CatalogTableKey> = {
            use super::prepared::PrepareExec as _;
            let validated_query = self.prepare_validated_query(&statement)?;
            let catalog = match &stale_info_schema {
                Some(catalog) => catalog.clone(),
                None => self.with_catalog_scope(true, |catalog| Ok(catalog.clone()))?,
            };
            self.check_prepared_tables(&statement, &catalog)?;
            cacheable = self.plan_cache_stmt_cacheable(&mut statement.clone(), &catalog);
            self.check_prepare_plan(&statement, validated_query.as_ref(), parameter_count, &catalog, &planner_context)?;
            self.statement_related_table_ids()
                .into_iter()
                .filter_map(|id| {
                    let (database, table) = catalog.table_by_id(id)?;
                    let name = table.read_meta().name.original().to_owned();
                    Some(tidb_infoschema::CatalogTableKey::new(database, &name))
                })
                .collect()
        };
        let (dml_plan, select_plan) = {
            let guard;
            let catalog = match &stale_info_schema {
                Some(catalog) => catalog,
                None => {
                    guard = self.lock_catalog()?;
                    &*guard
                }
            };
            (
                if cacheable.is_ok() {
                    crate::build_prepared_dml_plan(
                        &statement,
                        parameter_count,
                        &catalog,
                        self.session_vars().current_db.as_str(),
                    )?
                    .map(|plan| plan.with_related_tables(related_tables.iter().cloned()).with_sql(sql))
                } else {
                    None
                },
                cacheable
                    .is_ok()
                    .then(|| {
                        crate::build_prepared_select_plan(
                            &statement,
                            parameter_count,
                            &catalog,
                            self.session_vars().current_db.as_str(),
                            &planner_context,
                        )
                        .map(|plan| plan.with_related_tables(related_tables.iter().cloned()).with_sql(sql))
                    })
                    .flatten(),
            )
        };
        // Go `GeneratePlanCacheStmtWithAST` ends with `checkPreparedPriv`:
        // PREPARE itself is refused without the statement's privileges.
        self.check_table_privilege_requests(&privilege_requests)?;
        let schema_version = match &stale_info_schema {
            Some(catalog) => catalog.schema_version(),
            None => self.lock_catalog()?.schema_version(),
        };
        Ok(PreparedAst::from_parsed(
            schema_version,
            sql.to_owned(),
            statement,
            parameter_count,
            privilege_requests,
            dml_plan,
            select_plan,
            cacheable,
            snapshot_ts_evaluator,
            self.session_vars().charset_info(),
        ))
    }






}

impl<T: super::CompilerSession> PreparedAstCompile for T {}

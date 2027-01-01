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

//! The variable surfaces: `SET` in all its forms, and the substitution that
//! turns a statement's `@@x` and `@x` references into something the planner --
//! which has no session -- can type.
//!
//! Go splits this between `executor.SetExecutor` (the write side) and the
//! expression rewriter's `rewriteSystemVariable` / `BuildGetVarFunction` (the
//! read side); both read the one [`crate::SessionVars`] this session owns, so
//! both live here.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use std::borrow::Cow;

use tidb_ast::{DmlStmt, SessionStmt, Stmt, Visitable, Visitor};
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use tidb_hack::{GoCaseCompare, GoToLower};

use crate::{sysvar, Session, VarError};

/// Go `kv.ReplicaReadFollower`, passed as a byte to avoid coupling the hint
/// package to the storage package.
const REPLICA_READ_FOLLOWER: u8 = 1;

#[derive(Clone, Copy)]
enum ResourceGroupHintRejection {
    Disabled,
    AccessDenied,
}

/// The constant Go `rewriteSystemVariable` puts in place of a `@@var`: the
/// value in its variable's native type, a string in the connection's character
/// set and collation and a number in `binary`.
fn system_variable_constant(def: &sysvar::SysVarDef, value: &str, vars: &crate::SessionVars) -> tidb_ast::Expr {
    let (datum, code, flags) = def.get_native_val_type(value);
    let mut field_type = tidb_datatype::FieldType::new(code);
    field_type.add_flags(flags);
    if code == tidb_datatype::FieldTypeCode::VarString {
        let info = vars.charset_info();
        field_type.set_charset_name(&info.0);
        field_type.set_collation_name(&info.1);
    } else {
        field_type.set_charset_name("binary");
        field_type.set_collation_name("binary");
    }
    tidb_expr::ValueExprDatum { datum, field_type, system_variable: true }.into_expr()
}

/// One complete mutable AST pass for variable substitution.
///
/// The AST owns the child graph, including functions, CASE, casts, windows,
/// subqueries and set-operation terms. Keeping that traversal generated in
/// `tidb-ast` prevents a new expression variant from silently bypassing the
/// session's scope and visibility checks.
struct VariableBinder<'a> {
    session: &'a Session,
    error: Option<DriverError>,
    /// Go `ErrGettingNoopVariable` (8145) per noop `@@var` read while
    /// `tidb_enable_noop_variables` is OFF; appended once the walk is over.
    noop_reads: Vec<String>,
}

impl Visitor for VariableBinder<'_> {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        if self.error.is_some() {
            return true;
        }
        let Some(expr) = node.downcast_mut::<tidb_ast::Expr>() else {
            return false;
        };
        if !matches!(expr, tidb_ast::Expr::SysVar { .. }) {
            return false;
        }
        if let tidb_ast::Expr::SysVar { name, .. } = &*expr {
            if let Some(def) = sysvar::get_sys_var(name) {
                if def.is_noop() && !self.session.vars.enable_noop_variables() {
                    self.noop_reads.push(def.name.to_owned());
                }
            }
        }
        match self.session.bind_variable_atom(expr) {
            Ok(bound) => *expr = bound,
            Err(error) => self.error = Some(error),
        }
        true
    }

    fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
        self.error.is_none()
    }
}

/// Whether `stmt` reads an `@@var`, which [`Session::bind_variables`]
/// replaces.
fn reads_system_variable(stmt: &Stmt) -> bool {
    let reads = |expr: &tidb_ast::Expr| matches!(expr, tidb_ast::Expr::SysVar { .. });
    match stmt {
        Stmt::Query(query) => tidb_ast::any_expr(&**query, reads),
        Stmt::Dml(dml) => tidb_ast::any_expr(&**dml, reads),
        _ => true,
    }
}

/// Maps a variable error onto the driver error the wire layer renders.
pub(crate) fn var_error(error: VarError) -> DriverError {
    DriverError::from(error)
}

impl Session {
    /// Go session.SetGlobalSysVar notifies after validation/hooks and before
    /// persistence. Cache rebuilds only call the variable hook, never this path.
    fn notify_global_config_change(&self, name: &str, value: &str) {
        let Some(syncer) = &self.global_config_syncer else {
            return;
        };
        let Some(definition) = sysvar::get_sys_var(name) else {
            return;
        };
        if definition.global_config_name.is_empty() {
            return;
        }
        let value = match value {
            "ON" => "true",
            "OFF" => "false",
            _ => value,
        };
        let _ = syncer.notify(tidb_proto::pdpb::GlobalConfigItem {
            name: definition.global_config_name.to_owned(),
            value: value.to_owned(),
            // Go Domain.NotifyGlobalConfigChange uses EventType_PUT.
            kind: tidb_proto::pdpb::EventType::Put as i32,
            ..Default::default()
        });
    }

    /// Applies a `SET` statement.
    ///
    /// Returns `Some(())` when the SQL is a `SET` this handles and `None`
    /// otherwise, so a caller can answer with an OK packet without
    /// re-parsing. Go's `SetExecutor` walks the assignments in source order
    /// and stops at the first error, which this reproduces.
    ///
    /// `SET GLOBAL` writes straight into the shared [`tidb_domain::global_sysvars::GlobalSysvars`]
    /// this call was given (see [`Self::attach_globals`],
    /// [`Self::swap_globals`]), which is this process's only copy unless a
    /// front end also persists it: the convergence node's
    /// [`Self::set_global_sys_var`] is what makes that
    /// table itself a scratch read of `mysql.global_variables`, validates
    /// this call against it, and persists the result. An in-process store
    /// whose bootstrap loaded the table writes the row into its own
    /// `mysql.global_variables` and rebuilds the sysvar cache from it; a
    /// storeless table keeps its rows in memory.
    ///
    /// Non-variable `SET` forms outside the resource-group selector remain
    /// unsupported.
    pub fn apply_set(&mut self, sql: &str) -> Result<Option<()>, DriverError> {
        let stmt = self.parse(sql)?;
        self.apply_set_stmt(&stmt)
    }

    /// [`Self::apply_set`] over a statement this session already parsed. The
    /// text form parses and delegates here; the `SET` family is recognized in
    /// exactly one place either way.
    pub fn apply_set_stmt(&mut self, stmt: &Stmt) -> Result<Option<()>, DriverError> {
        let Stmt::Session(session_stmt) = stmt else {
            return Ok(None);
        };
        match &**session_stmt {
            SessionStmt::Set(set) => {
                self.run_set_stmt(set)?;
                Ok(Some(()))
            }
            _ => Ok(None),
        }
    }

    /// The connection's persistent resource group. A statement hint does not
    /// modify this value.
    #[must_use]
    pub fn current_resource_group(&self) -> &str {
        &self.vars.resource_group
    }

    /// Go `StmtCtx.ResourceGroupName` for the statement currently executing.
    #[must_use]
    pub fn active_resource_group(&self) -> &str {
        &self.active_resource_group
    }

    /// Resolves Go `StmtCtx.ResourceGroupName`: the last top-level
    /// `RESOURCE_GROUP(name)` hint wins for this statement, otherwise the
    /// connection's `SET RESOURCE GROUP` selection is used.
    #[must_use]
    pub fn statement_resource_group<'a>(&'a self, stmt: &Stmt) -> Cow<'a, str> {
        // A statement without hints runs in the session's group; only hints
        // are parsed for a `RESOURCE_GROUP` one.
        if statement_hints(stmt).is_empty() {
            return Cow::Borrowed(&self.vars.resource_group);
        }
        let stmt_hints = parse_statement_hints_without_catalog(stmt, &self.vars.current_db);
        if stmt_hints.has_resource_group && self.resource_group_hint_rejection().is_none() {
            // Go `ExecuteStmt`: a hinted group that does not exist falls back
            // to the session's own group before the statement runs.
            let hinted = stmt_hints.resource_group.go_to_lower();
            if self.resource_group_exists(&hinted) {
                return Cow::Owned(hinted);
            }
        }
        Cow::Borrowed(&self.vars.resource_group)
    }

    fn resource_group_exists(&self, name: &str) -> bool {
        name == self.vars.resource_group
            || self
                .lock_catalog()
                .is_ok_and(|catalog| catalog.resource_group(name).is_some())
    }

    fn resource_group_hint_rejection(&self) -> Option<ResourceGroupHintRejection> {
        let resource_control_enabled = self.vars.resource_control_enabled();
        if !resource_control_enabled {
            return Some(ResourceGroupHintRejection::Disabled);
        }

        let strict_mode = self.vars.resource_control_strict_mode();
        (strict_mode
            && !self.has_dynamic_privilege("RESOURCE_GROUP_ADMIN", false)
            && !self.has_dynamic_privilege("RESOURCE_GROUP_USER", false))
        .then_some(ResourceGroupHintRejection::AccessDenied)
    }

    /// Whether this statement moves an open transaction to its group: see
    /// the field of the same name.
    pub(crate) fn statement_retargets_txn_resource_group(&self) -> bool {
        self.statement_retargets_txn_resource_group
    }

    /// A statement boundary: the previous statement's hint or rebind no
    /// longer moves the transaction.
    pub(crate) fn reset_statement_retargets_txn_resource_group(&mut self) {
        self.statement_retargets_txn_resource_group = false;
    }

    /// Resets Go `StmtCtx.ResourceGroupName` for one statement before its
    /// snapshot, transaction, planner, or executor is opened, and publishes
    /// it as the process list's `RESOURCE_GROUP` (Go `SetProcessInfo` reads
    /// the statement's group, hint included).
    pub(crate) fn activate_statement_resource_group(&mut self) {
        self.statement_retargets_txn_resource_group = false;
        // Go `executeStmtImpl` rebinds a dropped group after
        // `ResetContextOfStmt`, before the statement compiles.
        self.rebind_dropped_resource_group();
        self.resolve_statement_resource_group();
        // The statement published the session's group when it began; with no
        // hint or rebinding since, that publication stands (unless something
        // run on this goroutine meanwhile changed its priority).
        let unchanged = {
            let published = self.statement_handles.published_resource_group.borrow();
            published.0 == self.active_resource_group && published.1 == tidb_goruntime::proc::priority()
        };
        if !unchanged {
            self.publish_statement_resource_group();
        }
    }

    /// Go `ExecuteStmt`'s `ResourceGroupQueryTotalCounter` of a statement that
    /// ran.
    pub(crate) fn count_resource_group_query(&self) {
        let group = &self.active_resource_group;
        if group.is_empty() {
            return;
        }
        let mut counted = self.statement_handles.resource_group_queries.borrow_mut();
        match &*counted {
            Some((name, counter)) if name == group => counter.inc(),
            _ => {
                let counter = tidb_metrics::session::RESOURCE_GROUP_QUERY_TOTAL.with_label_values(&[group, group]);
                counter.inc();
                *counted = Some((group.clone(), counter));
            }
        }
    }

    /// Publishes the statement's resource group to this connection's
    /// process-list entry.
    pub(crate) fn publish_statement_resource_group(&mut self) {
        if let Some(guard) = &self.process {
            guard.statement_resource_group(&self.active_resource_group);
        }
        let priority = self.statement_goroutine_priority();
        tidb_goruntime::proc::set_priority(priority);
        let mut published = self.statement_handles.published_resource_group.borrow_mut();
        published.0.clone_from(&self.active_resource_group);
        published.1 = priority;
    }

    /// The scheduling class of the session's goroutine for this statement
    /// (tidb_goruntime::proc::Priority; Go has no goroutine priorities, and
    /// TiKV orders a group's requests by the same setting): internal SQL
    /// yields to user statements, and a user statement runs at its resource
    /// group's `PRIORITY` (Go `LowPriorityValue` 1, `MediumPriorityValue`
    /// 8, `HighPriorityValue` 16).
    pub(crate) fn statement_goroutine_priority(&self) -> tidb_goruntime::proc::Priority {
        use tidb_goruntime::proc::Priority;
        if self.vars.restricted_sql {
            return Priority::Low;
        }
        let group = if self.active_resource_group.is_empty() {
            tidb_model::DEFAULT_RESOURCE_GROUP_NAME
        } else {
            self.active_resource_group.as_str()
        };
        // The group's `PRIORITY` changes only with the schema: every
        // statement asks, so the answer is kept per (schema version, group).
        let Ok(catalog) = self.lock_catalog() else {
            return Priority::Normal;
        };
        let version = catalog.schema_meta_version();
        let mut memo = self.statement_handles.goroutine_priority.borrow_mut();
        if let Some((kept_version, kept_group, priority)) = memo.as_ref() {
            if *kept_version == version && kept_group == group {
                return *priority;
            }
        }
        let priority = match catalog
            .resource_group(group)
            .and_then(|info| info.settings.as_ref())
            .map(|settings| settings.priority)
        {
            Some(1) => Priority::Low,
            Some(16) => Priority::High,
            _ => Priority::Normal,
        };
        *memo = Some((version, group.to_owned(), priority));
        priority
    }

    fn resolve_statement_resource_group(&mut self) {
        self.active_resource_group.clone_from(&self.vars.resource_group);
        if !self.stmt_hints.has_resource_group {
            return;
        }

        match self.resource_group_hint_rejection() {
            Some(ResourceGroupHintRejection::Disabled) => {
                self.append_warning(
                    tidb_context::WarningLevel::Warning,
                    8250,
                    "Resource control feature is disabled. Run `SET GLOBAL tidb_enable_resource_control='on'` to enable the feature".to_owned(),
                );
                return;
            }
            Some(ResourceGroupHintRejection::AccessDenied) => {
                self.append_warning(
                    tidb_context::WarningLevel::Warning,
                    1227,
                    "Access denied; you need (at least one of) the SUPER or RESOURCE_GROUP_ADMIN or RESOURCE_GROUP_USER privilege(s) for this operation".to_owned(),
                );
                return;
            }
            None => {}
        }

        // Go `optimize.go` moves an open transaction to the hinted group, and
        // `ExecuteStmt` back to the session's when the group is unknown.
        self.statement_retargets_txn_resource_group = true;
        let hinted = self.stmt_hints.resource_group.go_to_lower();
        // Go `ExecuteStmt`: a hinted group that does not exist falls back
        // to the session's own group.
        if self.resource_group_exists(&hinted) {
            self.active_resource_group = hinted;
        } else {
            self.logger()
                .warn("Unknown resource group from hint", &[tidb_log::Field::string("name", hinted)]);
        }
    }

    /// Go `Compile` of one `SET` statement: `buildSet` (its values rewritten,
    /// subqueries evaluated) and `CheckPrivilege` over the visit infos --
    /// SYSTEM_VARIABLES_ADMIN for GLOBAL/INSTANCE, RESTRICTED_VARIABLES_ADMIN
    /// under SEM -- so a denied assignment leaves the earlier ones unapplied.
    pub(crate) fn plan_set(
        &mut self,
        set: &tidb_ast::SetStmt,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_planner::common_plans::Set, DriverError> {
        // Go's `rewriteSystemVariable` reads a system variable while the
        // value is built: `SET @@x = 7, @y = @@x` stores the OLD `@@x`.
        let mut set = set.clone();
        for variable in &mut set.variables {
            if variable.name != tidb_ast::SET_NAMES
                && variable.name != tidb_ast::SET_CHARSET
                && !matches!(variable.value, tidb_ast::Expr::Default(None))
            {
                variable.value = self.bind_variables_in(&variable.value)?;
            }
        }
        let database = self.current_database().to_owned();
        // For Go `CheckPrivilege` and `checkSubQueryPrivilege`, in a SET and in
        // its PREPARE.
        let ctx = &self.with_sub_query_privilege_check(ctx.clone());
        self.with_catalog_retrieving(ctx, |catalog| tidb_executor::driver::plan_set_stmt(&set, catalog, &database, ctx))
    }

    /// Go `Compile` and `runStmt` for one `SET` statement: [`Self::plan_set`],
    /// then `SetExecutor`.
    #[inline(never)] // seldom run: kept out of its hot caller
    fn run_set_stmt(&mut self, set: &tidb_ast::SetStmt) -> Result<(), DriverError> {
        // Go `ResetContextOfStmt`'s `default` branch (SET is none of its
        // cases): `WithIgnoreTruncateErr(true)`, so a truncation in a value
        // is neither an error nor a warning.
        let ctx = self.statement_context(false).with_truncate_level(tidb_exprctx::Level::Ignore);
        let compile_started = tidb_goruntime::time::Instant::now();
        let plan = self.plan_set(set, &ctx).inspect_err(|_| self.set_compile_failed())?;
        self.observe_compile_duration(compile_started.elapsed());
        self.statement_handles.compile_observed = true;
        self.in_no_delay_executor = true;
        // Go `ResetContextOfStmt`'s `sc.StmtType = "Set"` for this statement.
        self.vars.stmt_type_is_set = true;
        // Go `handleNoDelayExecutor`'s `TryNewCacheChunk`, before the SET runs.
        self.mark_result_write_alloc();
        let result = tidb_executor::set::execute_set(self, &ctx, &plan);
        self.vars.stmt_type_is_set = false;
        // Go's SET evaluates under the statement's own context, so what the
        // evaluation warned (`SET @a = (SELECT 1/0)`'s 1365) is the
        // statement's warning.
        self.drain_eval_warnings(&ctx);
        result
    }

    /// Go `SessionVars.SetSystemVar` for a SESSION assignment: the
    /// variable's hooks run in `tidb-variable` (`SessionVars::set_system_var`),
    /// and a hook that left the transaction (`SetInTxn(false)`) ends the
    /// session's here.
    pub(crate) fn set_session_sys_var(
        &mut self,
        name: &str,
        value: String,
    ) -> Result<(), DriverError> {
        let result = self.vars.set_system_var(name, value);
        self.take_var_warnings();
        result.map_err(var_error)?;
        // A `SetSession` that left the transaction (Go `SetInTxn(false)`:
        // `autocommit`'s OFF to ON transition) ends it; the statement's
        // finish commits the store transaction (`autoCommitAfterStmt`).
        if self.txn_ctx.is_some() && !self.vars.in_txn() {
            self.leave_txn_ctx_for_commit();
        }
        Ok(())
    }

    /// Go `GlobalVarsAccessor.SetGlobalSysVar` (`is_global`) or
    /// `SetInstanceSysVar`: the variable's hooks and the node-wide table in
    /// `tidb-variable`, then what Go's domain does after the store -- the
    /// workload repository's hooks and the global config notification.
    pub(crate) fn set_node_wide_sys_var(
        &mut self,
        name: &str,
        value: String,
        is_global: bool,
    ) -> Result<(), DriverError> {
        // Go checks the validated value, which is ON for exactly these.
        if is_global
            && name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_ENABLE_AFFINITY_TABLE_GROUP)
            && tidb_vardef::option_values::tidb_opt_on(&value)
        {
            tidb_domain_infosync::check_affinity_table_group_supported()?;
        }
        // A value its validation refuses is reported by the store below.
        if is_global && name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE) {
            if let Some(Ok(enable)) = tidb_variable::sysvar::get_sys_var(name).map(|def| def.validate(&value)) {
                update_external_workload_ttl_job_enable(tidb_vardef::option_values::tidb_opt_on(&enable))?;
            }
        }
        if is_global {
            if let Some(domain) = self.domain_handle() {
                return self.set_global_sys_var(&domain, name, value);
            }
        }
        let result = if is_global {
            self.vars.set_global_sys_var(name, value)
        } else {
            self.vars.set_instance_sys_var(name, value.clone()).inspect(|()| {
                log_set_var("set instance var", self.connection_id(), name, &value);
            })
        };
        self.take_var_warnings();
        result.map_err(var_error)?;
        if is_global {
            // `SetGlobal` stores Go's type-normalized value, which the global
            // config sync publishes.
            let stored = self.vars.global_sysvars().get(name).map_err(var_error)?;
            self.notify_global_config_change(name, &stored);
        }
        Ok(())
    }

    /// Go `session.SetGlobalSysVar` (`set.go:166`): each GLOBAL assignment is
    /// validated, and its `SetGlobal` run, against a copy of the domain's
    /// cache and persisted at once, so an assignment that fails leaves the earlier
    /// ones of its statement stored, and the user's transaction is not
    /// touched. `SetExecutor.setSysVariable` then logs it.
    fn set_global_sys_var(
        &mut self,
        domain: &tidb_domain_core::domain::Domain,
        name: &str,
        value: String,
    ) -> Result<(), DriverError> {
        let set_value = value.clone();
        let initial = domain.global_vars.overrides();
        // The hooks are the node's, as Go's registry is process-wide.
        let scratch = crate::GlobalSysvars::from_cluster_rows(initial.clone())
            .sharing_set_global_hooks(&domain.global_vars);
        let live = self.swap_globals(Some(std::sync::Arc::new(scratch.clone())));
        // The value stored, not what a read reports for it: an LDAP bind
        // password reads back masked, and a value a `Validation` let through
        // outside the variable's range reads back clamped. An INSTANCE-only
        // variable has no row.
        let result = self.vars.set_global_sys_var(name, value).and_then(|()| {
            let globals = self.vars.global_sysvars();
            match globals.overrides().remove(&name.to_ascii_lowercase()) {
                Some(stored) => Ok(stored),
                None => globals.get(name),
            }
        });
        self.swap_globals(live);
        self.take_var_warnings();
        // `SetGlobal` stores Go's type-normalized value, which the hooks
        // below consume (see `set_node_wide_sys_var`).
        let stored = result.map_err(var_error)?;
        self.notify_global_config_change(name, &stored);
        for (variable, value) in changed_globals(&initial, &scratch, name, stored) {
            self.replace_global_variables_table_value(&variable, &value)?;
        }
        domain.global_vars.publish_instance_changes_from(&scratch);
        domain.notify_update_sys_var_cache(true);
        log_set_var("set global var", self.connection_id(), name, &set_value);
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_GC_LIFETIME) {
            notify_external_workload_gc_life_time(&domain.global_vars, &set_value);
        }
        Ok(())
    }

    /// Go `session.replaceGlobalVariablesTableValue`, whose
    /// `NotifyUpdateSysVarCache` the caller runs once for all its rows.
    fn replace_global_variables_table_value(&mut self, var_name: &str, val: &str) -> Result<(), DriverError> {
        let ctx = tidb_kv::with_internal_source_type(
            &tidb_gocontext::Context::background(),
            tidb_kv::INTERNAL_TXN_SYS_VAR,
        );
        self.execute_restricted_sql(
            &ctx,
            &[],
            "REPLACE INTO %n.%n (variable_name, variable_value) VALUES (%?, %?)",
            &["mysql", "global_variables", var_name, val].map(tidb_sqlescape::SqlArg::from),
        )
        .map_err(tidb_driver_error::sql_exec_driver_error)?;
        Ok(())
    }

    /// Moves what the sysvar hooks appended onto the statement's warnings.
    pub(crate) fn take_var_warnings(&mut self) {
        for warning in self.vars.take_stmt_warnings() {
            self.append_sql_warning(warning);
        }
    }

    pub(crate) fn load_snapshot_schema_after_set(
        &mut self,
        old_ts: u64,
        one_shot: bool,
    ) -> Result<(), DriverError> {
        let ts = if one_shot {
            self.vars.txn_read_ts()
        } else {
            self.vars.snapshot_ts()
        };
        if ts == 0 {
            self.snapshot_schema = None;
            return Ok(());
        }
        let Some(provider) = self.snapshot_schema_provider.clone() else {
            return Ok(());
        };
        let validated = if ts == old_ts { Ok(()) } else { self.validate_new_snapshot_ts(ts, one_shot) };
        match validated.and_then(|()| provider(ts, self.current_resource_group())) {
            Ok(schema) => {
                self.snapshot_schema = Some((ts, schema));
                Ok(())
            }
            Err(error) => {
                if one_shot {
                    self.vars.set_txn_read_ts(old_ts);
                } else {
                    self.vars.restore_snapshot_ts(old_ts);
                }
                Err(error)
            }
        }
    }

    /// Go `SetExecutor.setSysVariable`'s checks of a newly selected
    /// `tidb_snapshot`, or of a `tx_read_ts` (`one_shot`), which client-go
    /// checks against the GC safe point itself.
    fn validate_new_snapshot_ts(&self, ts: u64, one_shot: bool) -> Result<(), DriverError> {
        self.validate_snapshot_read_ts(ts, one_shot)?;
        if one_shot {
            return Ok(());
        }
        crate::mview_session::validate_snapshot_gc(self, ts)
    }

    /// Evaluates a `SET` right-hand side to its TYPED value, which is what a
    /// user variable stores (Go's `SetUserVarVal` takes a `types.Datum`).
    ///
    /// System variables are substituted before planning; user variables are
    /// resolved by the shared expression rewriter against the session owner.
    pub(crate) fn eval_value(&mut self, expr: &tidb_ast::Expr) -> Result<Datum, DriverError> {
        let bound = self.bind_variables_in(expr)?;
        self.eval_bound_value(&bound)
    }

    /// Evaluates an expression whose system variables have been substituted.
    fn eval_bound_value(&mut self, bound: &tidb_ast::Expr) -> Result<Datum, DriverError> {
        // An unquoted identifier is a bare word value such as `SET sql_mode =
        // ANSI_QUOTES` or `SET autocommit = ON`, which MySQL takes literally
        // (`SET @x = ANSI_QUOTES` stores the string too, confirmed via
        // `gorun`).
        if let tidb_ast::Expr::Column(path) = bound {
            if let [word] = path.as_slice() {
                return Ok(Datum::new_string_datum(word.as_str()));
            }
        }
        // Go SetExecutor evaluates constants directly, without allocating a
        // SELECT result under the previous query quota. In particular, SET
        // must be able to raise a quota after a cancelled query.
        if bound.is_value_expr() {
            return tidb_expr::eval(bound)
                .map_err(|error| DriverError::Exec(tidb_driver_error::ExecError::Eval(error)));
        }
        // A scalar subquery value runs as its own SELECT: Go's executor
        // evaluates the subplan and enforces the one-row scalar contract
        // (1242 on more than one row, NULL on none). The surrounding
        // `SELECT (subquery)` shape is not plannable here, so the inner
        // query runs directly over the same catalog.
        if let tidb_ast::Expr::Subquery(sub) = bound {
            let sql = sub.restore();
            let ctx = self.statement_context(false);
            let rows = self.set_value_rows(&sql, &ctx)?;
            return match rows.len() {
                0 => Ok(Datum::Null),
                1 => Ok(rows[0].first().cloned().unwrap_or(Datum::Null)),
                _ => Err(DriverError::from(
                    tidb_exeerrors::ERR_SUBQUERY_MORE_THAN1_ROW
                        .gen_with_stack_by_args(&[]),
                )),
            };
        }
        let sql = format!("SELECT {}", bound.restore());
        let ctx = self.statement_context(false);
        let rows = self.set_value_rows(&sql, &ctx)?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(Datum::Null))
    }

    /// Runs the SELECT a `SET` right-hand side is evaluated through. A read
    /// of information_schema plans its virtual tables as memory tables, as
    /// the statement itself would (Go plans the assignment's expression,
    /// subqueries included, like any other).
    pub(crate) fn set_value_rows(
        &mut self,
        sql: &str,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        // The SELECT is restored or written by this tier, so it is UTF-8.
        self.with_catalog_retrieving(ctx, |catalog| {
            tidb_executor::run_select_on(sql, catalog, ctx)
        })
    }

    /// Resolves system-variable scope and visibility before shared planning.
    /// User-variable AST nodes remain intact so the rewriter can observe inline
    /// assignments' declared types in source order.
    pub(crate) fn bind_variables(&mut self, stmt: &mut Stmt) -> Result<(), DriverError> {
        // Most statements read none and stay the tree their other holders
        // have.
        if !reads_system_variable(stmt) {
            return Ok(());
        }
        let mut binder = VariableBinder {
            session: self,
            error: None,
            noop_reads: Vec::new(),
        };
        // Go resolves `@@x` and `@x` inside DML too (a WHERE predicate, an
        // UPDATE SET expression, an INSERT VALUES row), so the walk covers
        // query AND Dml statements. DDL and session statements keep their
        // own handling and stay untouched.
        let accepted = match stmt {
            Stmt::Query(query) => query.accept(&mut binder),
            Stmt::Dml(dml) => dml.accept(&mut binder),
            _ => true,
        };
        if !accepted {
            return Err(binder
                .error
                .expect("variable traversal stops only after recording an error"));
        }
        let noop_reads = binder.noop_reads;
        self.append_noop_read_warnings(noop_reads);
        Ok(())
    }

    fn append_noop_read_warnings(&mut self, names: Vec<String>) {
        for name in names {
            self.append_warning(
                tidb_context::WarningLevel::Warning,
                8145,
                format!("variable {name} has no effect in TiDB"),
            );
        }
    }

    /// Substitutes one variable atom. The complete child walk belongs to
    /// [`VariableBinder`], so scope validation cannot depend on expression
    /// shape.
    fn bind_variable_atom(&self, expr: &tidb_ast::Expr) -> Result<tidb_ast::Expr, DriverError> {
        use tidb_ast::Expr;
        Ok(match expr {
            Expr::SysVar { scope, name } => {
                let def = match sysvar::get_sys_var(name) {
                    Some(def) => def,
                    None => {
                        if let Some(reason) = sysvar::removed_sys_var_reason(name) {
                            return Err(var_error(tidb_terror::MysqlError::from_terror(
                                &tidb_variable::variable_errors::ERR_VARIABLE_NO_LONGER_SUPPORTED
                                    .gen_with_stack_by_args(&[
                                        (name.to_ascii_lowercase()).into(),
                                        (reason.to_owned()).into(),
                                    ]),
                            )));
                        }
                        return Err(var_error(tidb_variable::error::unknown_system_var(name)));
                    }
                };
                if def.scope != sysvar::SCOPE_NONE {
                    let incorrect_scope = match scope {
                        Some(tidb_ast::SysVarScope::Global)
                            if !(def.has_global_scope() || def.has_instance_scope()) =>
                        {
                            Some("SESSION")
                        }
                        Some(tidb_ast::SysVarScope::Instance) if !def.has_instance_scope() => {
                            Some("SESSION or GLOBAL")
                        }
                        Some(tidb_ast::SysVarScope::Session) if !def.has_session_scope() => {
                            Some("GLOBAL")
                        }
                        _ => None,
                    };
                    if let Some(allowed) = incorrect_scope {
                        return Err(var_error(tidb_terror::MysqlError::from_terror(
                            &tidb_variable::variable_errors::ERR_INCORRECT_SCOPE
                                .gen_with_stack_by_args(&[
                                    (name.to_ascii_lowercase()).into(),
                                    (allowed).into(),
                                ]),
                        )));
                    }
                    if *scope == Some(tidb_ast::SysVarScope::Session)
                        && def.is_internal_session_variable()
                    {
                        return Err(var_error(tidb_variable::error::unknown_system_var(name)));
                    }
                }
                self.require_sem_visible_sysvar(def.name)?;
                // A variable with a Go `GetSession` hook (`@@warning_count`,
                // `@@last_insert_id`, `@@tidb_current_ts`, ...) answers from
                // it inside `get_system` (`GetSessionOrGlobalSystemVar`).
                // A no-scope server property uses the same read authority as
                // an unqualified session read. Most answer their registry
                // default; `version_comment` is derived from the immutable
                // server identity installed when this connection opened.
                // GLOBAL and INSTANCE instead read the node-wide table.
                let result = match scope {
                    _ if def.scope == sysvar::SCOPE_NONE => self.vars.get_system(name),
                    Some(tidb_ast::SysVarScope::Global | tidb_ast::SysVarScope::Instance) => {
                        self.vars.get_global(name)
                    }
                    _ => self.vars.get_system(name),
                };
                match result {
                    Ok(value) => system_variable_constant(def, &value, &self.vars),
                    Err(error) => return Err(var_error(error)),
                }
            }
            _ => unreachable!("VariableBinder only sends variable atoms to this helper"),
        })
    }

    /// Substitutes variables in a standalone expression, such as a `SET`
    /// value, through the same complete visitor a query uses.
    pub(crate) fn bind_variables_in(&mut self, expr: &tidb_ast::Expr) -> Result<tidb_ast::Expr, DriverError> {
        let mut bound = expr.clone();
        let mut binder = VariableBinder {
            session: self,
            error: None,
            noop_reads: Vec::new(),
        };
        if !bound.accept(&mut binder) {
            return Err(binder
                .error
                .expect("variable traversal stops only after recording an error"));
        }
        let noop_reads = binder.noop_reads;
        self.append_noop_read_warnings(noop_reads);
        Ok(bound)
    }

    /// Applies Go `optimize.go`'s `StmtHints.SetVars` after the canonical
    /// `hint.ParseStmtHints` pass: each `SET_VAR(name = value)` writes the
    /// session variable for the duration of THIS statement only, and where
    /// the same name appears twice the FIRST occurrence wins.
    ///
    /// The snapshot goes on [`Session::set_var_hint_restore`]. The next
    /// statement boundary restores it, as Go's `ResetContextOfStmt` does,
    /// including after an execution error.
    ///
    /// A statement that a binding rewrote first applies the hints it wrote,
    /// as Go `optimizeNoCache` does.
    pub(crate) fn apply_set_var_hints(&mut self, stmt: &Stmt) -> Result<(), DriverError> {
        let from_cached_plan = std::mem::take(&mut self.hints_from_cached_plan);
        let own = if from_cached_plan { HintSource::CachedPlan } else { HintSource::Statement };
        match self.statement_handles.binding_hints.take() {
            None => self.apply_hints(stmt, &statement_hints(stmt), own),
            Some(binding) => self.apply_hints_of_bound(stmt, &binding, own),
        }
    }

    #[inline(never)] // seldom run: kept out of its hot caller
    fn apply_hints_of_bound(
        &mut self,
        stmt: &Stmt,
        binding: &tidb_planner::optimize::BindingHints,
        own: HintSource,
    ) -> Result<(), DriverError> {
        if own == HintSource::CachedPlan {
            return self.apply_hints(stmt, &binding.hints, own);
        }
        self.apply_hints(stmt, &binding.replaced, own)?;
        self.apply_binding_hints(stmt, &binding.hints)
    }

    /// Go `optimizeNoCache` with a binding: its statement hints apply in
    /// place of those `stmt`, which it rewrote, wrote; the `SET_VAR`s of both
    /// hold.
    pub(crate) fn apply_binding_hints(&mut self, stmt: &Stmt, hints: &tidb_ast::HintList) -> Result<(), DriverError> {
        self.stmt_hints = tidb_hint::StmtHints::default();
        self.apply_hints(stmt, hints, HintSource::Binding)
    }

    /// Applies `hints` as the statement hints of `stmt`.
    #[inline]
    fn apply_hints(&mut self, stmt: &Stmt, hints: &tidb_ast::HintList, source: HintSource) -> Result<(), DriverError> {
        if hints.is_empty() {
            return Ok(());
        }
        self.parse_and_apply_hints(stmt, hints, source)
    }

    #[inline(never)] // seldom run: kept out of its hot caller
    fn parse_and_apply_hints(
        &mut self,
        stmt: &Stmt,
        hints: &tidb_ast::HintList,
        source: HintSource,
    ) -> Result<(), DriverError> {
        let current_database = self.vars.current_db.clone();
        let (mut stmt_hints, _, warnings) = {
            let catalog = self.lock_catalog()?;
            let mut set_var_checker = set_var_hint_checker;
            let mut hypo_index_checker = |database: &str, table: &str, column: &str| {
                let Some(table_entry) = catalog.table_in(database, table) else {
                    return Err(format!("table '{database}.{table}' doesn't exist"));
                };
                table_entry
                    .column_names()
                    .iter()
                    .position(|table_column| table_column.go_lower_eq(column))
                    .map(|offset| offset as i64)
                    .ok_or_else(|| {
                        format!("can't find column {column} in table {database}.{table}")
                    })
            };
            tidb_hint::parse_stmt_hints(
                hints,
                &mut set_var_checker,
                &mut hypo_index_checker,
                &current_database,
                REPLICA_READ_FOLLOWER,
            )
        };
        // Go takes a cached plan's hints from the entry (`StmtHints`), whose
        // parse warned when the plan was built.
        if source != HintSource::CachedPlan {
            // Go extracts the hints before it parses them, and an EXPLAIN's
            // target once more for the EXPLAIN itself.
            let extracted = match stmt {
                _ if source == HintSource::Binding => Vec::new(),
                Stmt::Admin(admin) => match &**admin {
                    tidb_ast::AdminStmt::Explain(explain) => explain
                        .statement()
                        .map(|inner| {
                            let mut twice = tidb_hint::check_insert_stmt_hint_duplicated(inner);
                            twice.extend_from_within(..);
                            twice
                        })
                        .unwrap_or_default(),
                    _ => Vec::new(),
                },
                _ => tidb_hint::check_insert_stmt_hint_duplicated(stmt),
            };
            for warning in extracted.into_iter().chain(warnings) {
                self.append_sql_warning(tidb_context::SqlWarn::from_error(
                    tidb_context::WarningLevel::Warning,
                    warning.code,
                    warning.message,
                    warning.identity,
                ));
            }
        }
        let set_vars = std::mem::take(&mut stmt_hints.set_vars);
        self.stmt_hints = stmt_hints;
        // Go `GetReplicaRead`: a replica-read hint only serves a read-only
        // statement, and the statement is warned once.
        if self.stmt_hints.has_replica_read_hint && !stmt.is_read_only(true) {
            const IGNORED: &str = "Ignore replica read hint for non-read-only statement";
            if !self.warnings.iter().any(|warning| warning.message() == IGNORED) {
                self.append_warning(tidb_context::WarningLevel::Warning, 1105, IGNORED.to_owned());
            }
        }
        for (name, value) in set_vars {
            let name = name.to_ascii_lowercase();
            let snapshot = self.vars.snapshot_system(&name);
            self.vars.note_set_var_hint(&name);
            // Go `Optimize` applies the hint before planning and again in its
            // deferred tail, which alone runs for a cached plan; each pass
            // warns about a value the variable clamps or refuses.
            let mut applied = false;
            for _ in 0..if source == HintSource::CachedPlan { 1 } else { 2 } {
                let result = self.vars.set_system_var_with_old_state_as_ret(&name, value.clone());
                self.take_var_warnings();
                match result {
                    Ok(_) => applied = true,
                    Err(error) => self.append_driver_error(tidb_context::WarningLevel::Warning, &var_error(error)),
                }
            }
            if applied {
                // Go `StatementContext.AddSetVarHintRestore` stores the value that
                // preceded the FIRST overlay for a name. This matters when
                // the query and its matched binding both carry SET_VAR for
                // the same variable: restoring the binding-time snapshot
                // would leave the query-time overlay installed.
                for (key, previous) in snapshot {
                    if !self.set_var_hint_restore.iter().any(|(saved, _)| saved == &key) {
                        self.set_var_hint_restore.push((key, previous));
                    }
                }
            }
        }
        Ok(())
    }

    /// Go `preprocess.go:TryAddExtraLimit`: while `sql_select_limit` is not
    /// at its `MaxUint64` default (and the session is not running internal
    /// SQL), a SELECT or set operation that writes no LIMIT of its own is
    /// given one, so the variable caps the result the same way an explicit
    /// `LIMIT n` would; an EXPLAIN caps the statement it wraps, and a SHOW
    /// whose rows a LIMIT may cut (`NeedLimitRSRow`) is capped too. A
    /// statement that DOES write a LIMIT is left alone, even one asking for
    /// more rows than the cap, and `SELECT ... INTO OUTFILE` is excluded.
    pub(crate) fn try_add_extra_limit(&self, stmt: &mut Stmt) {
        if let Some(cap) = self.extra_limit() {
            add_extra_limit(stmt, cap);
        }
    }

    /// [`Self::try_add_extra_limit`] of a retained statement.
    pub(crate) fn with_extra_limit<'a>(&self, stmt: &'a Stmt) -> std::borrow::Cow<'a, Stmt> {
        let mut stmt = std::borrow::Cow::Borrowed(stmt);
        if let Some(cap) = self.extra_limit() {
            add_extra_limit(stmt.to_mut(), cap);
        }
        stmt
    }

    /// The `LIMIT` that `sql_select_limit` adds to a statement without one.
    fn extra_limit(&self) -> Option<u64> {
        let cap = self.vars.select_limit();
        (cap != u64::MAX && !self.vars.restricted_sql).then_some(cap)
    }
}

fn add_extra_limit(stmt: &mut Stmt, cap: u64) {
    let limit = || tidb_ast::Limit {
        offset: None,
        count: tidb_ast::Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&cap)),
    };
    match stmt {
        Stmt::Query(query) => match &mut **query {
            tidb_ast::QueryStmt::Select(select) => {
                if select.limit.is_none() && select.into_outfile.is_none() {
                    select.limit = Some(limit());
                }
            }
            tidb_ast::QueryStmt::SetOpr(set_opr) => {
                if set_opr.limit.is_none() {
                    set_opr.limit = Some(limit());
                }
            }
        },
        Stmt::Admin(admin) => match &mut **admin {
            tidb_ast::AdminStmt::Explain(explain) => {
                if let Some(inner) = explain.statement_mut() {
                    add_extra_limit(inner, cap);
                }
            }
            tidb_ast::AdminStmt::Show(show) => {
                if show.limit.is_none() && show.need_limit_rs_row() {
                    show.limit = Some(limit());
                }
            }
            _ => {}
        },
        _ => {}
    }
}

/// Where the statement hints that apply come from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HintSource {
    /// The statement wrote them.
    Statement,
    /// Go `Binding.Hint`.
    Binding,
    /// Go `PlanCacheValue.StmtHints`, whose parse warned when the plan was
    /// built.
    CachedPlan,
}

/// The AST-owned statement hints Go applies before planning.
///
/// SQL bindings may replace a statement's hints later in optimization; that
/// producer belongs to `pkg/bindinfo` and is deliberately not folded into
/// this direct-AST helper.
pub(crate) fn statement_hints(stmt: &Stmt) -> Cow<'_, tidb_ast::HintList> {
    match stmt {
        Stmt::Dml(dml) => match &**dml {
            DmlStmt::Batch(batch) => match &batch.dml {
                tidb_ast::BatchDml::Insert(insert) => Cow::Borrowed(&insert.hints),
                tidb_ast::BatchDml::Update(update) => Cow::Borrowed(&update.hints),
                tidb_ast::BatchDml::Delete(delete) => Cow::Borrowed(&delete.hints),
            },
            _ => tidb_hint::stmt_node_table_hints(stmt),
        },
        Stmt::Admin(admin) => match &**admin {
            tidb_ast::AdminStmt::Explain(explain) => explain.statement().map(statement_hints).unwrap_or_default(),
            _ => Cow::default(),
        },
        _ => tidb_hint::stmt_node_table_hints(stmt),
    }
}

fn set_var_hint_checker(
    variable_name: &str,
    hint_name: &str,
) -> (bool, Option<tidb_terror::MysqlError>) {
    let folded = variable_name.to_ascii_lowercase();
    if sysvar::get_sys_var(&folded).is_none() {
        return (
            false,
            Some(tidb_terror::MysqlError::from_owned_terror(tidb_plannererrors::ERR_UNRESOLVED_HINT_NAME.generate(format!("Unresolved name '{variable_name}' for {hint_name} hint")))),
        );
    }
    let warning =
        (!tidb_variable::hint_updatable_vars::is_hint_updatable_verified(&folded)).then(|| {
            tidb_terror::MysqlError::from_owned_terror(tidb_plannererrors::ERR_NOT_HINT_UPDATABLE.generate(format!("Variable '{variable_name}' might not be affected by SET_VAR hint.")))
        });
    (true, warning)
}

/// Runs Go `ParseStmtHints` for consumers that do not read hypothetical-index
/// metadata. Warnings are intentionally left to the execution-time parse,
/// where Go appends them to StmtCtx exactly once.
pub(crate) fn parse_statement_hints_without_catalog(
    stmt: &Stmt,
    current_database: &str,
) -> tidb_hint::StmtHints {
    let hints = statement_hints(stmt);
    if hints.is_empty() {
        // Go `ParseStmtHints` of no hints: the defaults.
        return tidb_hint::StmtHints::default();
    }
    parse_hints_without_catalog(&hints, current_database)
}

#[inline(never)] // seldom run: kept out of its hot caller
pub(crate) fn parse_hints_without_catalog(hints: &tidb_ast::HintList, current_database: &str) -> tidb_hint::StmtHints {
    let mut set_var_checker = set_var_hint_checker;
    let mut hypo_index_checker = |_database: &str, _table: &str, _column: &str| {
        Err("hypothetical-index metadata is unavailable in this hint consumer".to_owned())
    };
    tidb_hint::parse_stmt_hints(
        hints,
        &mut set_var_checker,
        &mut hypo_index_checker,
        current_database,
        REPLICA_READ_FOLLOWER,
    )
    .0
}

/// The rows the assignment of `name` writes: the variables its hooks moved
/// besides `name` (Go's aliases, `SetGlobalSysVarOnly`), then `name` itself.
fn changed_globals(
    initial: &std::collections::HashMap<String, String>,
    scratch: &crate::GlobalSysvars,
    name: &str,
    stored: String,
) -> Vec<(String, String)> {
    let current = scratch.overrides();
    let mut names: Vec<&String> = current
        .keys()
        .chain(initial.keys())
        .filter(|other| !other.eq_ignore_ascii_case(name))
        .filter(|other| current.get(*other) != initial.get(*other))
        .collect();
    names.sort();
    names.dedup();
    let mut changed: Vec<(String, String)> =
        names.into_iter().filter_map(|other| Some((other.clone(), scratch.get(other).ok()?))).collect();
    let canonical = tidb_variable::sysvar::get_sys_var(name)
        .map_or_else(|| name.to_ascii_lowercase(), |def| def.name.to_owned());
    changed.push((canonical, stored));
    changed
}

/// Go `SetExecutor.setSysVariable`'s log of a GLOBAL or INSTANCE variable.
fn log_set_var(message: &str, connection_id: u64, name: &str, value: &str) {
    tidb_logutil::bg_logger().info(
        message,
        &[
            tidb_log::Field::uint("conn", connection_id),
            tidb_log::Field::string("name", name),
            tidb_log::Field::string("val", redact_sys_var_value(name, value)),
        ],
    );
}

/// Go `redactSysVarValue`, without the embedding API keys: their variables
/// are not ported.
fn redact_sys_var_value(name: &str, value: &str) -> String {
    if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI) {
        tidb_ast::redact_url(value)
    } else {
        value.to_owned()
    }
}

/// Go `Domain.updateExternalWorkloadTTLJobEnable`.
fn update_external_workload_ttl_job_enable(enable: bool) -> Result<(), DriverError> {
    match tidb_extworkload::get_manager_from_store() {
        Some(manager) if tidb_extworkload::is_master(Some(manager.as_ref())) => manager
            .update_ttl_job_enable(enable)
            .map_err(|error| DriverError::from(tidb_terror::MysqlError::unknown(error.to_string()))),
        _ => Ok(()),
    }
}

/// Go `notifyExternalWorkloadGCLifeTime`.
fn notify_external_workload_gc_life_time(globals: &crate::GlobalSysvars, set_value: &str) {
    const NAME: &str = tidb_vardef::tidb_vars::TIDB_GC_LIFETIME;
    let Some(manager) = tidb_extworkload::get_manager_from_store() else {
        return;
    };
    if !tikv_client::pd_keyspace::is_keyspace_using_keyspace_level_gc(Some(manager.meta())) {
        return;
    }
    let warn = |message: &str, value: &str, error: String| {
        tidb_logutil::bg_logger().warn(
            message,
            &[
                tidb_log::Field::string("name", NAME),
                tidb_log::Field::string("val", value),
                tidb_logutil::zap_error(error),
            ],
        );
    };
    let value = match globals.get(NAME) {
        Ok(value) => value,
        Err(error) => {
            return warn("failed to load effective external workload GC life time", set_value, format!("{error:?}"))
        }
    };
    let life_time = match tidb_config_configtypes::parse_duration(&value) {
        Ok(life_time) => std::time::Duration::from_nanos(life_time.max(0) as u64),
        Err(error) => {
            return warn("failed to parse effective external workload GC life time", &value, error.to_string())
        }
    };
    if let Err(error) = manager.update_gc_life_time(life_time) {
        warn("failed to update external workload GC life time", &value, error.to_string());
    }
}

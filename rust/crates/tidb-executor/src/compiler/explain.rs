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

//! `EXPLAIN` / `EXPLAIN ANALYZE`: `ExplainCompile::explain_stmt` is the
//! `AdminStmt::Explain` arm of `crate::admin::AdminExec::admin_next`,
//! pulled out on its own because the dispatch fans out over every wrapped
//! statement kind (`SELECT`, `INSERT`, `UPDATE`, `DELETE`) twice -- once for
//! the plan-only form and once for `ANALYZE`, which additionally executes.
//!
//! See `crate::explain`'s module doc for every place this tier's plan
//! text diverges from Go's and why.

#[allow(unused_imports)]
use super::*;

use tidb_ast::Stmt;

use crate::{DriverError, StmtOutput};

/// The format an EXPLAIN names, or Go's refusal of it: the preprocessor's
/// unknown name and `buildExplainPlan`'s formats that need ANALYZE or refuse it.
///
/// # Errors
///
/// Go's message for the format.
pub fn explain_format(explain: &tidb_ast::ExplainStmt) -> Result<crate::ExplainFormat, DriverError> {
    if explain.format.is_empty() {
        // go's schema builder answers an EMPTY format from its `default:`
        // arm with the unsupported-format 1105 (oracle:
        // `EXPLAIN FORMAT=''` answers
        // `explain format '' is not supported now`).
        return Err(DriverError::unsupported(format!(
            "explain format '{}' is not supported now",
            explain.format
        )));
    }
    // Go `buildExplain`: the true-cardinality cost format needs the
    // actual row counts only ANALYZE produces.
    if !explain.analyze && explain.format.eq_ignore_ascii_case("true_card_cost") {
        return Err(DriverError::unsupported(format!(
            "'explain format=true_card_cost' cannot work without 'analyze', please use \
             'explain analyze format=true_card_cost'"
        )));
    }
    // Go `buildExplainPlan`: RU output needs the execution only ANALYZE
    // produces.
    if !explain.analyze && explain.format.eq_ignore_ascii_case("ru") {
        return Err(DriverError::unsupported(
            "'explain format=ru' cannot work without 'analyze', please use 'explain analyze format=ru'".to_owned(),
        ));
    }
    if explain.analyze && explain.format.eq_ignore_ascii_case("vars") {
        return Err(DriverError::unsupported(
            "'explain format=vars' only works on a statement, without 'analyze' or 'explore'",
        ));
    }
    let Some(format) = crate::ExplainFormat::parse(&explain.format) else {
        // go `plannererrors.ErrUnknownExplainFormat` (1791) names the
        // format it could not match (oracle: `EXPLAIN FORMAT='tree'`
        // answers `Unknown EXPLAIN format name: 'tree'`).
        return Err(DriverError::from(
            tidb_plannererrors::ERR_UNKNOWN_EXPLAIN_FORMAT
                .gen_with_stack_by_args(&[explain.format.clone().into()]),
        ));
    };
    if explain.analyze && matches!(format, crate::ExplainFormat::PlanTree) {
        return Err(DriverError::unsupported(
            "explain format 'plan_tree' with analyze is not supported now",
        ));
    }
    Ok(format)
}

/// Go `ExplainExec` over the compiled statement, with the plan caches and hints it plans through.
pub trait ExplainCompile: super::CompilerSession {
    // Go's preprocessor rejects an unrecognized format name with this exact
    // message before the statement is even planned (captured: `explain
    // format = 'bogus' ...` -> `Unknown EXPLAIN format name: 'bogus'`).
    //
    // Go's EXPLAIN plans without executing (an `EXPLAIN INSERT` inserts no
    // row, captured), and so does this: `crate::explain_select_stmt`
    // re-runs the driver's own read-path decisions without touching storage.
    // Real `EXPLAIN ANALYZE` EXECUTES the wrapped statement to gather its
    // runtime counters (confirmed by capture), so this tier does too -- see
    // `crate::explain_analyze_select_stmt`/
    // `explain_analyze_insert_stmt`'s own docs for which operators get a real
    // `actRows` and which print the honest `N/A` placeholder this tier uses
    // for every counter (timing, memory, disk) it does not collect at all.
    /// Go `ExplainExec`: compiles and, for EXPLAIN ANALYZE, runs `explain`.
    fn explain_stmt(&mut self, explain: &tidb_ast::ExplainStmt) -> Result<Option<StmtOutput>, DriverError> {
        let mut compiled = false;
        let explained = self.compile_and_explain(explain, &mut compiled);
        if !compiled {
            return self.compile_step(explained);
        }
        explained
    }

    /// [`Self::explain_stmt`]; `compiled` is set once an error is no longer
    /// Go `Compile`'s.
    fn compile_and_explain(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
        compiled: &mut bool,
    ) -> Result<Option<StmtOutput>, DriverError> {
        // Go `buildExplain`: the DESCRIBE form's SHOW COLUMNS is `buildShow`'s.
        if let Some(Stmt::Admin(admin)) = explain.statement() {
            if let tidb_ast::AdminStmt::Show(show) = admin.as_ref() {
                *compiled = true;
                return self.run_planned_show(show).map(Some);
            }
        }
        // Go `Explain.renderResultForExplore`: the target is explored, not
        // planned (`buildExplain` builds no target plan for EXPLORE).
        if let Some(sql_or_digest) = match &explain.target {
            tidb_ast::ExplainTarget::ExploreStatement(statement) => {
                // Go's `Preprocess` walks the explored statement too.
                tidb_planner::preprocess::preprocess_traced(statement, self.preprocess_context())
                    .map_err(crate::driver::planner_error_to_driver)?;
                let text = String::from_utf8_lossy(statement.text()).into_owned();
                if text.is_empty() {
                    return Err(DriverError::Mysql(crate::driver::MysqlError::unknown(
                        "EXPLAIN EXPLORE target SQL is empty".to_owned(),
                    )));
                }
                Some(text)
            }
            tidb_ast::ExplainTarget::ExploreDigest(digest) => Some(digest.clone()),
            // The session's dispatch loads the replayer file and explores
            // its target SQL; a session without that loader has none.
            tidb_ast::ExplainTarget::ExploreReplayer(_) => {
                return Err(DriverError::Mysql(crate::driver::MysqlError::unknown(
                    "EXPLAIN EXPLORE REPLAYER is not available".to_owned(),
                )));
            }
            _ => None,
        } {
            self.stmt_ctx_shared().set_reading_rows();
            *compiled = true;
            let plans = self.explore_plans_for_sql(&sql_or_digest, explain.analyze)?;
            return Ok(Some(explore_output(&plans)));
        }
        let format = explain_format(explain)?;
        // Go `buildExplain`: `explain [analyze] '<plan digest>'` explains the
        // statement summary's hinted statement for that digest.
        let hinted;
        let target = match &explain.target {
            tidb_ast::ExplainTarget::PlanDigest(digest) => {
                hinted = self.hinted_stmt_through_plan_digest(digest)?;
                &hinted
            }
            _ => explain
                .statement()
                .ok_or_else(|| DriverError::unsupported("EXPLAIN without a statement"))?,
        };
        // Go matches a binding against the statement INSIDE the EXPLAIN
        // (`NormalizeStmtForBinding` unwraps `*ast.ExplainStmt` before
        // normalizing), so `EXPLAIN <query>` shows the plan the binding
        // produces -- which is how TiDB's own `bindinfo` suite checks that a
        // binding took effect at all.
        let matched = self.bind_explained_statement(target);
        let Some((binding, bound)) =
            matched.as_ref().and_then(|binding| Some((binding, binding.statement.as_ref()?)))
        else {
            return self.explain_with_binding(explain, target, None, format, compiled);
        };
        // Go `optimizeNoCache` plans the statement with the binding's hints,
        // and when they give no plan, as it was written.
        let own_hints = self.stmt_hints_ref().clone();
        self.apply_set_var_hints(bound)?;
        let error = match self.explain_with_binding(explain, bound, Some(binding), format, compiled) {
            Err(error) if binding.pending() => error,
            result => return result,
        };
        for warning in binding.fail(&error) {
            self.append_sql_warning(warning);
        }
        *self.stmt_hints_mut() = own_hints;
        self.explain_with_binding(explain, target, None, format, compiled)
    }

    /// Explains `target`, the statement as written or with the hints of
    /// `binding`. While `binding` is still pending after an error, its hints
    /// gave no plan and nothing ran.
    fn explain_with_binding(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
        target: &Stmt,
        binding: Option<&tidb_planner::optimize::SqlBinding>,
        format: crate::ExplainFormat,
        compiled: &mut bool,
    ) -> Result<Option<StmtOutput>, DriverError> {
        // Go `planner.Optimize`: "add the extra Limit after matching the bind
        // record" -- `TryAddExtraLimit` caps the statement the EXPLAIN wraps.
        let mut target = target.clone();
        self.try_add_extra_limit(&mut target);
        let target = &target;
        // EXPLAIN follows the same resolved privilege boundary as execution;
        // ANALYZE can write, and plain EXPLAIN still exposes the target plan.
        self.require_explain_statement_privileges(target)?;
        self.activate_statement_resource_group(target);
        let current_db = self.session_vars().current_db.clone();
        // Both forms plan through the driver's own build path (see
        // `crate::explain`), using the context of the statement
        // INSIDE EXPLAIN. Go unwraps `ExplainStmt` before its SELECT/DML
        // switch for the same reason: a query warns on truncation while a
        // strict write rejects it. Plain EXPLAIN still only builds the
        // pipeline, so no row is produced and no write runs.
        // ... and the statement's own IGNORE (`ResetContextOfStmt` reads
        // `stmt.IgnoreErr` off the unwrapped INSERT/UPDATE/DELETE).
        let ignore_err = match target {
            Stmt::Dml(dml) => match &**dml {
                tidb_ast::DmlStmt::Insert(insert) => insert.ignore,
                tidb_ast::DmlStmt::Update(update) => update.ignore,
                tidb_ast::DmlStmt::Delete(delete) => delete.ignore,
                _ => false,
            },
            _ => false,
        };
        let ctx = self
            .statement_context_ignoring(
                matches!(
                    crate::sessionctx::statement_kind_of(target),
                    crate::sessionctx::StatementKind::Dml
                ),
                ignore_err,
            )
            .with_in_explain_stmt(true)
            .with_in_explain_analyze_stmt(explain.analyze)
            .with_explain_format(format)
            .with_explain_table_hints({
                // Go's query-block handler rewrites each SELECT's `TableHints`
                // in place (qb_name and view hints leave it) before EXPLAIN
                // reads them.
                let mut handled = target.clone();
                let _ = tidb_hint::QBHintHandler::build(&mut handled);
                tidb_hint::extract_table_hints_from_stmt_node(&handled).0
            });
        // Go's preprocessor walks the target as it walks the statement alone.
        crate::driver::validate_sequence_names(target, &ctx)?;
        // Go `ResetContextOfStmt` unwraps the EXPLAIN (`s = explainStmt.Stmt`)
        // before the kind switch, so the statement inside decides
        // `InInsertStmt`/`InUpdateStmt`/`InDeleteStmt` -- which
        // `checkStableResultMode` reads to keep `ResultReorder` off a DML.
        // Go's `buildExplain` optimizes the target (`OptimizeAstNode`), whose
        // `CheckPrivilege` reads the target's `PlanBuilder` visit infos.
        let mut ctx = self.with_plan_privilege_check(ctx, target)?;
        // Go `buildExplain` optimizes the target through `optimizeNoCache`,
        // which plans a target that is not read-only without TiFlash.
        if self.tiflash_engine_removed_due_to_strict_sql_mode(target.is_read_only(true)) {
            ctx = ctx.with_tiflash_engine_removed_due_to_strict_sql_mode();
        }
        let ctx = match target {
            Stmt::Dml(dml) => ctx.with_statement_class(match &**dml {
                tidb_ast::DmlStmt::Insert(_) => crate::StatementClass::Insert,
                tidb_ast::DmlStmt::Update(_) => crate::StatementClass::Update,
                tidb_ast::DmlStmt::Delete(_) => crate::StatementClass::Delete,
                tidb_ast::DmlStmt::LoadData(_) => crate::StatementClass::LoadData,
                _ => crate::StatementClass::Other,
            }),
            _ => ctx,
        };
        // Go `buildExplain`'s fresh `RuntimeStatsColl` for an analyzed
        // statement that collects none.
        let ctx = if explain.analyze {
            crate::explain::explain_analyze_context(&ctx)
        } else {
            ctx
        };
        // Go `buildExplain` for FORMAT = 'plan_cache' optimizes the statement
        // through the non-prepared plan cache (`OptimizeAstNode`, not
        // `OptimizeAstNodeNoCache`): what follows explains the plan it gets
        // over the parameterized statement, whose constants are this
        // execution's parameters.
        let cached = if format == crate::ExplainFormat::PlanCache {
            self.plan_from_non_prepared_cache(target)?
        } else {
            None
        };
        let (target, ctx, planned) = match &cached {
            Some((statement, physical, parameters)) => (
                statement,
                ctx.with_prepared_params(std::sync::Arc::clone(parameters)),
                Some(physical),
            ),
            None => (target, ctx, None),
        };
        let explained = self.explain_target(explain, target, &ctx, planned, &current_db, format);
        // An EXPLAIN ANALYZE that fails while it runs was planned.
        *compiled = explained.is_ok() || explain.analyze && ctx.stmt_plan().is_some();
        if let Some(binding) = binding.filter(|_| *compiled) {
            self.session_vars_mut().found_in_binding = true;
            binding.planned(&ctx);
        }
        // Planning an `EXPLAIN` raises the same plan-time warnings planning
        // the statement itself does -- an inapplicable optimizer hint is 1815
        // under `EXPLAIN` too -- and they stay when it fails afterwards.
        self.drain_eval_warnings(&ctx);
        let (columns, rows) = explained?;
        if explain.analyze {
            // The analyzed write ran its executor's `Close` (Go `setMessage`)
            // and `AddAffectedRows`; the result set's OK packet reports both.
            self.set_statement_result(ctx.message(), ctx.affected_rows());
        }
        Ok(Some(StmtOutput::Rows { columns, rows }))
    }

    /// The rows of an EXPLAIN ANALYZE: its target, or its cached plan
    /// `planned`, runs under `ctx`.
    fn explain_analyze_target(
        &mut self,
        target: &Stmt,
        ctx: &crate::StmtContext,
        planned: Option<&std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
        current_db: &str,
        format: crate::ExplainFormat,
    ) -> Result<crate::SelectMeta, DriverError> {
        Ok(match target {
            Stmt::Query(_) if planned.is_some() => self.with_catalog_retrieving(ctx, |catalog| {
                crate::explain_analyze_physical_plan(planned.expect("matched"), catalog, ctx, format)
            })?,
            Stmt::Query(query) => self.with_catalog_retrieving(ctx, |catalog| match &**query {
                tidb_ast::QueryStmt::Select(select) => {
                    crate::explain_analyze_select_stmt(
                        select,
                        catalog,
                        current_db,
                        ctx,
                        format,
                    )
                }
                tidb_ast::QueryStmt::SetOpr(set_opr) => {
                    crate::explain_analyze_set_opr_stmt(
                        set_opr,
                        catalog,
                        current_db,
                        ctx,
                        format,
                    )
                }
            })?,
            Stmt::Dml(dml) => {
                let analyzed = match &**dml {
                tidb_ast::DmlStmt::Insert(insert) => self.retrieving_memory_tables(ctx, |session| {
                    session.with_batch_dml_catalog(|catalog, batch| {
                        crate::explain_analyze_insert_stmt(
                            insert,
                            catalog,
                            current_db,
                            ctx,
                            format,
                            planned.cloned(),
                            batch,
                        )
                    })
                })?,
                tidb_ast::DmlStmt::Update(update) => self.retrieving_memory_tables(ctx, |session| {
                    session.with_staged_catalog(|catalog| {
                        crate::explain_analyze_update_stmt(
                            update,
                            catalog,
                            current_db,
                            ctx,
                            format,
                            planned.cloned(),
                        )
                    })
                })?,
                tidb_ast::DmlStmt::Delete(delete) => self.retrieving_memory_tables(ctx, |session| {
                    session.with_batch_dml_catalog(|catalog, batch| {
                        crate::explain_analyze_delete_stmt(
                            delete,
                            catalog,
                            current_db,
                            ctx,
                            format,
                            planned.cloned(),
                            batch,
                        )
                    })
                })?,
                other => {
                    return Err(DriverError::unsupported(format!(
                        "EXPLAIN ANALYZE of {} is not supported yet",
                        variant_name(other)
                    )));
                }
                };
                // Go locks a pessimistic write's keys, and `runStmt` commits
                // an autocommit `IsExplainAnalyzeDML` statement, before its
                // record set renders: the RU stats and the rows wait.
                self.defer_explain_analyze_render(analyzed);
                (Vec::new(), Vec::new())
            }
            // Go's `DDLExec` ran in `handleNoDelay` before the EXPLAIN
            // renders (the server node runs the target first).
            Stmt::Ddl(_) => crate::explain::explain_ddl_plan(ctx, format, true)?,
            other => {
                return Err(DriverError::unsupported(format!(
                    "EXPLAIN ANALYZE of {} is not supported yet",
                    stmt_kind_name(other)
                )));
            }
        })
    }

    /// The rows of an EXPLAIN whose target -- or its cached plan, `planned` --
    /// runs or is only planned under `ctx`.
    fn explain_target(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
        target: &Stmt,
        ctx: &crate::StmtContext,
        planned: Option<&std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
        current_db: &str,
        format: crate::ExplainFormat,
    ) -> Result<crate::SelectMeta, DriverError> {
        if explain.analyze {
            return self.explain_analyze_target(target, ctx, planned, current_db, format);
        }
        if let Some(physical) = planned {
            return self.with_catalog_retrieving(ctx, |catalog| {
                crate::explain_physical_plan(physical, catalog, ctx, format)
            });
        }
        // Go `buildExplain`: "Ask the optimizer to record every optimizer
        // variable and fix control it consults."
        let relevant = (format == crate::ExplainFormat::Vars).then(tidb_variable::relevant_opt::record_scope);
        let explain_query =
            |query: &tidb_ast::QueryStmt, catalog: &crate::SessionExtendedInfoSchema| match query {
                tidb_ast::QueryStmt::Select(select) => {
                    crate::explain_select_stmt(select, catalog, current_db, ctx, format)
                }
                tidb_ast::QueryStmt::SetOpr(set_opr) => {
                    crate::explain_set_opr_stmt(set_opr, catalog, current_db, ctx, format)
                }
            };
        let (columns, rows) = match target {
            Stmt::Query(query) => {
                self.with_catalog_retrieving(ctx, |catalog| explain_query(query, catalog))?
            }
            // A write's plan is the same plan recorder run over the read path
            // the driver's write executes; nothing is executed -- no row is
            // read or written -- which is also what Go does (`EXPLAIN
            // INSERT` inserts no row, captured).
            Stmt::Dml(dml) => match &**dml {
                tidb_ast::DmlStmt::Insert(insert) => self.with_catalog_retrieving(ctx, |catalog| {
                    crate::explain_insert_stmt(insert, catalog, current_db, ctx, format)
                })?,
                tidb_ast::DmlStmt::Update(update) => self.with_catalog_retrieving(ctx, |catalog| {
                    crate::explain_update_stmt(update, catalog, current_db, ctx, format)
                })?,
                tidb_ast::DmlStmt::Delete(delete) => self.with_catalog_retrieving(ctx, |catalog| {
                    crate::explain_delete_stmt(delete, catalog, current_db, ctx, format)
                })?,
                tidb_ast::DmlStmt::ImportInto(_) => {
                    let import = self.plan_import_into(target, ctx)?;
                    self.with_catalog_retrieving(ctx, |catalog| {
                        crate::explain::explain_import_into(&import, catalog, ctx, format)
                    })?
                }
                other => {
                    return Err(DriverError::unsupported(format!(
                        "EXPLAIN of {} is not supported yet",
                        variant_name(other)
                    )));
                }
            },
            Stmt::Ddl(_) => crate::explain::explain_ddl_plan(ctx, format, false)?,
            other => {
                return Err(DriverError::unsupported(format!(
                    "EXPLAIN of {} is not supported yet",
                    stmt_kind_name(other)
                )));
            }
        };
        match relevant.map(|scope| scope.recorded()) {
            Some(relevant) => self.render_result_for_vars(&relevant),
            None => Ok((columns, rows)),
        }
    }

    /// Go `Explain.renderResultForVars`: "lists the optimizer variables and
    /// fix controls that are relevant to the statement, with their current
    /// and default values". A fix control that is not set runs at its default.
    fn render_result_for_vars(
        &self,
        relevant: &tidb_variable::relevant_opt::RelevantOpts,
    ) -> Result<(Vec<(String, tidb_datatype::FieldType)>, Vec<Vec<tidb_datatype::Datum>>), DriverError> {
        let vars = self.session_vars();
        let mut rows = Vec::with_capacity(relevant.vars.len() + relevant.fixes.len());
        for name in &relevant.vars {
            let default = tidb_variable::sysvar::get_sys_var(name).map_or("", |var| var.value);
            rows.push(["variable".to_owned(), name.clone(), vars.system_value(name)?.into_owned(), default.to_owned()]);
        }
        for (fix, defaults) in &relevant.fixes {
            let default = defaults.iter().copied().collect::<Vec<_>>().join(",");
            let value = vars.optimizer_fix_control().get_str(*fix).unwrap_or(&default).to_owned();
            rows.push(["fix_control".to_owned(), fix.to_string(), value, default]);
        }
        let field_type = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
        Ok((
            ["type", "name", "value", "default"].map(|name| (name.to_owned(), field_type.clone())).into(),
            rows.into_iter().map(|row| row.map(tidb_datatype::Datum::new_string_datum).into()).collect(),
        ))
    }

    /// Go `getPlanFromNonPreparedPlanCache` for an EXPLAIN: the parameterized
    /// statement, its plan and its parameters. A statement the cache refuses
    /// says why (`skip non-prepared plan-cache: <reason>`) and is planned as
    /// usual: `None`.
    fn plan_from_non_prepared_cache(
        &mut self,
        target: &Stmt,
    ) -> Result<Option<NonPreparedCachedPlan>, DriverError> {
        if !self.non_prepared_plan_cache_enabled() {
            return Ok(None);
        }
        let skip = |session: &mut Self, reason: &str| {
            session.append_sql_warning(tidb_context::SqlWarn::with_code(
                tidb_context::WarningLevel::Warning,
                1105,
                format!("skip non-prepared plan-cache: {reason}"),
            ));
        };
        if self.non_prepared_hint_only_refuses(target) {
            skip(self, "plan cache strategy is hint_only and use_plan_cache hint is absent");
            return Ok(None);
        }
        let parameterized = match self.parameterize_non_prepared_or_refusal(target) {
            Ok(parameterized) => parameterized,
            Err(refusal) => {
                skip(self, &refusal.reason);
                return Ok(None);
            }
        };
        if tidb_hint::contain_table_hint_in_stmt_node(target, "ignore_plan_cache") {
            // Go `optimizeCache`'s `SetSkipPlanCache`: such a plan is built
            // for this statement alone, as the ordinary EXPLAIN does.
            skip(self, "ignore_plan_cache hint used in SQL query");
            return Ok(None);
        }
        let execution = if matches!(target, Stmt::Dml(_)) {
            self.bind_non_prepared_dml(&parameterized, &parameterized.statement, None, true)?
                .map(|(execution, _)| execution)
        } else {
            self.bind_non_prepared_select_warning(&parameterized, &parameterized.statement, None, true)?
        };
        let Some(execution) = execution else {
            return Ok(None);
        };
        for warning in execution.take_planning_warnings().warnings {
            self.append_sql_warning(warning);
        }
        let planned = execution.with_plan(|tidb_planner::plan_cache::CachedPlanParts { statement, physical, .. }| {
            (statement.clone(), std::sync::Arc::new(physical.deep_clone()), execution.parameters())
        });
        if planned.is_some() {
            self.session_vars_mut().found_in_plan_cache = execution.cache_hit();
        }
        Ok(planned)
    }
}

impl<T: super::CompilerSession> ExplainCompile for T {}

/// A parameterized statement, the plan the non-prepared cache has for it and
/// the values of its parameters.
type NonPreparedCachedPlan = (
    Stmt,
    std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    std::sync::Arc<[tidb_datatype::Datum]>,
);

/// Names the AST variant behind a refused statement, for a "not supported
/// yet" message that says WHAT it refused instead of just that it did.
///
/// Every statement enum here derives `Debug`, and a derived `Debug` for an
/// enum always starts with the bare variant name (`ShowMasterStatus`, or
/// `Explain(ExplainStmt { .. })` for one carrying a payload) -- so taking the
/// leading identifier out of `{:?}` names the variant without a second,
/// separately-maintained match arm per statement kind.
pub fn variant_name<T: std::fmt::Debug>(value: &T) -> String {
    format!("{value:?}")
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// Names a statement one layer deeper than [`Stmt`]'s own variant: naming the
/// wrapper alone ("Ddl", "Admin") would repeat what the caller already knows
/// it saw a DDL or admin statement, so this names the DDL/ADMIN/SESSION kind
/// it wraps instead -- the same depth `explain_stmt`'s own "EXPLAIN of a WITH
/// clause" / "EXPLAIN of a set operation" messages already name theirs at.
pub fn stmt_kind_name(stmt: &tidb_ast::Stmt) -> String {
    match stmt {
        tidb_ast::Stmt::Query(query) => variant_name(&**query),
        tidb_ast::Stmt::Dml(dml) => variant_name(&**dml),
        tidb_ast::Stmt::Ddl(ddl) => variant_name(&**ddl),
        tidb_ast::Stmt::Admin(admin) => variant_name(&**admin),
        tidb_ast::Stmt::Session(session) => variant_name(&**session),
    }
}

/// Go `Explain.prepareSchema`'s EXPLORE columns and `renderResultForExplore`'s
/// rows.
fn explore_output(plans: &[tidb_bindinfo::binding_auto::BindingPlanInfo]) -> StmtOutput {
    const COLUMNS: [&str; 14] = [
        "statement",
        "binding_hint",
        "plan",
        "plan_digest",
        "avg_latency",
        "exec_times",
        "avg_scan_rows",
        "avg_returned_rows",
        "latency_per_returned_row",
        "scan_rows_per_returned_row",
        "recommend",
        "reason",
        "explain_analyze",
        "binding",
    ];
    let field_type = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    let columns = COLUMNS.iter().map(|name| ((*name).to_owned(), field_type.clone())).collect();
    // Go `strconv.FormatFloat(f, 'f', -1, 64)`.
    let float = |value: f64| value.to_string();
    let rows = plans
        .iter()
        .map(|p| {
            [
                p.binding.original_sql.clone(),
                p.binding.hints.restore(),
                p.plan.clone(),
                p.binding.plan_digest.clone(),
                float(p.avg_latency),
                p.exec_times.to_string(),
                float(p.avg_scan_rows),
                float(p.avg_returned_rows),
                float(p.latency_per_return_row),
                float(p.scan_rows_per_return_row),
                p.recommend.clone(),
                p.reason.clone(),
                format!("EXPLAIN ANALYZE {}", p.binding.bind_sql),
                format!("CREATE GLOBAL BINDING USING {}", p.binding.bind_sql),
            ]
            .into_iter()
            .map(|text| tidb_datatype::Datum::Bytes(text.into_bytes()))
            .collect()
        })
        .collect();
    StmtOutput::Rows { columns, rows }
}

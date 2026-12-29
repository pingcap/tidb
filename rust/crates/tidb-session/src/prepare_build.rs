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

//! The plan PREPARE builds of a statement that is not a query or a write (Go
//! `GeneratePlanCacheStmtWithAST`'s `destBuilder.Build`): what does not plan
//! is refused at PREPARE, not at the first EXECUTE.

use tidb_ast::{AdminStmt, ExplainTarget, SessionStmt, Stmt};
use tidb_driver_error::DriverError;
use tidb_planner::show_schema::PlanSchema;
use tidb_sessionctx::StmtContext;

use crate::Session;

impl Session {
    /// Builds and discards `stmt`'s plan under `ctx`, whose parameters are
    /// NULL, and checks its privileges (Go `checkPreparedPriv`). Answers the
    /// plan's schema and output names when the statement answers rows.
    pub(crate) fn build_prepared_statement(
        &mut self,
        stmt: &Stmt,
        ctx: &StmtContext,
    ) -> Result<Option<PlanSchema>, DriverError> {
        tidb_executor::driver::validate_sequence_names(stmt, ctx)?;
        match stmt {
            Stmt::Session(session) => match &**session {
                SessionStmt::Set(set) => {
                    self.plan_set(set, ctx)?;
                }
                SessionStmt::Begin(begin) => {
                    // The markers have no value yet: Go's `ParamMarkerExpr` holds NULL.
                    let markers = vec![tidb_datatype::Datum::Null; tidb_executor::parsed_parameter_count(stmt)];
                    let previous = self.prepared_params.replace(markers.into());
                    let evaluated = self.build_begin_stmt(begin);
                    self.prepared_params = previous;
                    evaluated?;
                }
                _ => {}
            },
            Stmt::Admin(admin) => match &**admin {
                AdminStmt::Show(show) if tidb_executor::show::answers_no_columns(show.tp) => {}
                AdminStmt::Show(show) => return Ok(self.plan_show(show, ctx)?.output()),
                AdminStmt::Do(exprs) => {
                    let projection = crate::dispatch::do_projection_query(exprs)?;
                    self.build_prepared_target(&projection, ctx)?;
                }
                AdminStmt::AdminCheck(check) => {
                    let current_db = self.vars.current_db.clone();
                    self.with_planning_catalog(|catalog| {
                        tidb_executor::driver::plan_admin_check(check, catalog, &current_db, ctx)
                    })?;
                }
                AdminStmt::Explain(explain) => return self.build_prepared_explain(explain, ctx).map(Some),
                AdminStmt::Trace(trace) => {
                    return tidb_planner::show_schema::build_trace(trace)
                        .map(Some)
                        .map_err(|message| DriverError::from(tidb_terror::MysqlError::unknown(message)))
                }
                AdminStmt::CreateBinding(create) => {
                    if let tidb_ast::CreateBindingSource::Statement { target } = &create.source {
                        if let Some(hinted) = &target.hinted {
                            use tidb_executor::bind_exec::SqlBindExec as _;
                            self.check_bind_grammar(&target.origin, hinted)?;
                        }
                    }
                }
                _ => return Ok(self.build_statement_plan(stmt)?.and_then(|(plan, _, _)| plan.output())),
            },
            _ => {}
        }
        Ok(None)
    }

    /// Go `buildExplain`: the target's plan, but for EXPLORE, which plans its
    /// target when it runs, and a plan digest, whose statement is looked up
    /// then.
    fn build_prepared_explain(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
        ctx: &StmtContext,
    ) -> Result<PlanSchema, DriverError> {
        let schema = |format| tidb_executor::explain::explain_schema(format, explain.analyze);
        let target = match &explain.target {
            ExplainTarget::Statement(target) => target,
            ExplainTarget::PlanDigest(_) => return schema(tidb_executor::compiler::explain_format(explain)?),
            _ => return Ok(tidb_planner::explain::explore_schema()),
        };
        if let Stmt::Admin(admin) = &**target {
            if let AdminStmt::Show(show) = &**admin {
                return self
                    .plan_show(show, ctx)?
                    .output()
                    .ok_or_else(|| DriverError::unsupported("a SHOW plan has no schema"));
            }
        }
        let format = tidb_executor::compiler::explain_format(explain)?;
        self.build_prepared_target(target, ctx)?;
        schema(format)
    }

    /// The plan of a query or a write inside a prepared statement, with each
    /// system variable read as its value now. A write is built where its
    /// privileges are collected.
    fn build_prepared_target(&mut self, target: &Stmt, ctx: &StmtContext) -> Result<(), DriverError> {
        let mut target = target.clone();
        self.bind_variables(&mut target)?;
        if let Stmt::Query(query) = &target {
            let current_db = self.vars.current_db.clone();
            self.with_catalog_retrieving(ctx, |catalog| {
                tidb_executor::prepared_query_columns(query, catalog, &current_db, ctx).map(drop)
            })?;
        }
        let requests = self.collect_prepared_privileges(&target, true)?;
        self.check_table_privilege_requests(&requests)
    }

    /// Go `Compile` of a SHOW: `buildShow` and `CheckPrivilege` over its
    /// visit infos.
    pub(crate) fn plan_show(
        &mut self,
        show: &tidb_ast::ShowStmt,
        ctx: &StmtContext,
    ) -> Result<tidb_planner::common_plans::Plan, DriverError> {
        let current_db = self.vars.current_db.clone();
        let (plan, visits) =
            self.with_catalog_mut(|catalog| tidb_executor::driver::plan_show_stmt(show, catalog, &current_db, ctx))?;
        self.check_visit_infos(&visits)?;
        Ok(plan)
    }
}

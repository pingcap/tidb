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
use tidb_sessionctx::StmtContext;

use crate::Session;

impl Session {
    /// Builds and discards `stmt`'s plan under `ctx`, whose parameters are
    /// NULL, and checks its privileges (Go `checkPreparedPriv`). A statement
    /// `PlanBuilder.Build`'s other arms plan was built when its privileges
    /// were collected.
    pub(crate) fn build_prepared_statement(&mut self, stmt: &Stmt, ctx: &StmtContext) -> Result<(), DriverError> {
        tidb_executor::driver::validate_sequence_names(stmt, ctx)?;
        match stmt {
            Stmt::Session(session) => match &**session {
                SessionStmt::Set(set) => self.plan_set(set, ctx).map(drop),
                SessionStmt::Begin(_) => {
                    // The markers have no value yet: Go's `ParamMarkerExpr` holds NULL.
                    let markers = vec![tidb_datatype::Datum::Null; tidb_executor::parsed_parameter_count(stmt)];
                    let previous = self.prepared_params.replace(markers.into());
                    let evaluated = self.prepare_begin_as_of(stmt);
                    self.prepared_params = previous;
                    evaluated
                }
                _ => Ok(()),
            },
            Stmt::Admin(admin) => match &**admin {
                AdminStmt::Show(show) if tidb_executor::show::answers_no_columns(show.tp) => Ok(()),
                AdminStmt::Show(show) => self.plan_show(show, ctx).map(drop),
                AdminStmt::Do(exprs) => {
                    let projection = crate::dispatch::do_projection_query(exprs)?;
                    self.build_prepared_target(&projection, ctx)
                }
                AdminStmt::AdminCheck(check) => {
                    let current_db = self.vars.current_db.clone();
                    self.with_planning_catalog(|catalog| {
                        tidb_executor::driver::plan_admin_check(check, catalog, &current_db, ctx)
                    })
                }
                AdminStmt::Explain(explain) => self.build_prepared_explain(explain, ctx),
                AdminStmt::Trace(trace) if !trace.trace_plan => tidb_executor::trace::result_columns(&trace.format)
                    .map(drop)
                    .map_err(|message| DriverError::from(tidb_terror::MysqlError::unknown(message))),
                AdminStmt::CreateBinding(create) => match &create.source {
                    tidb_ast::CreateBindingSource::Statement { target } => match &target.hinted {
                        Some(hinted) => {
                            use tidb_executor::bind_exec::SqlBindExec as _;
                            self.check_bind_grammar(&target.origin, hinted).map(drop)
                        }
                        None => Ok(()),
                    },
                    tidb_ast::CreateBindingSource::History { .. } => Ok(()),
                },
                _ => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Go `buildExplain`: the target's plan, but for EXPLORE, which plans its
    /// target when it runs, and a plan digest, whose statement is looked up
    /// then.
    fn build_prepared_explain(&mut self, explain: &tidb_ast::ExplainStmt, ctx: &StmtContext) -> Result<(), DriverError> {
        let ExplainTarget::Statement(target) = &explain.target else {
            return Ok(());
        };
        if let Stmt::Admin(admin) = &**target {
            if let AdminStmt::Show(show) = &**admin {
                return self.plan_show(show, ctx).map(drop);
            }
        }
        tidb_executor::compiler::explain_format(explain)?;
        self.build_prepared_target(target, ctx)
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

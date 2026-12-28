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

//! PREPARE and EXECUTE of the binary protocol: Go `session.PrepareStmt` and
//! `session.ExecuteStmt` of an `ast.ExecuteStmt`.

use super::*;
use tidb_executor::compiler::GenerateNewPlanError;
use tidb_planner::optimize::SqlBinding;

/// What an EXECUTE runs: the plan Go `GetPlanFromPlanCache` answers.
enum PreparedPlan {
    /// A cached plan rebuilt for these values, or the one just cached.
    Cached(tidb_executor::PlanCacheExecution),
    /// No cache serves the statement: it compiles with its values bound.
    Bound(Stmt),
    /// Go `generateNewPlan`'s error is the statement's.
    Failed(GenerateNewPlanError),
}

/// One EXECUTE of a statement PREPARE planned, over every attempt it takes.
struct PreparedExecution<'a> {
    prepared: &'a crate::PreparedAst,
    /// The statement planned: `prepared`'s, or a binding's.
    statement: std::borrow::Cow<'a, Stmt>,
    binding: Option<SqlBinding>,
    params: Vec<tidb_datatype::Datum>,
    /// Values that do not convert or bind: reported, as a plan `Compile`
    /// refuses, inside the statement's lifecycle.
    refused: Option<GenerateNewPlanError>,
    /// The definition the statement's plans are cached under, when the cache
    /// may serve it.
    plan_cache_stmt: Option<&'a Arc<tidb_executor::PlanCacheStmt>>,
    /// The schema version the statement executes at.
    schema_version: u64,
    /// Go `CountStmtNode`, taken once a plan serves the statement.
    stmt_node_count: Option<tidb_executor::compiler::count_stmt_node::StmtNodeCount>,
    /// [`Session::successful_compiles`] before the statement.
    compiles: u64,
}

fn refused(error: crate::DriverError) -> GenerateNewPlanError {
    GenerateNewPlanError { error, warnings: Vec::new() }
}

impl PreparedExecution<'_> {
    /// Go `GetPlanFromPlanCache`.
    fn plan(&self, session: &mut Session) -> Result<PreparedPlan, crate::DriverError> {
        if let Some(failure) = &self.refused {
            return Ok(PreparedPlan::Failed(failure.clone()));
        }
        if let Some(plan) = self.plan_cache_stmt {
            match session.get_plan_from_plan_cache(plan, &self.params, &self.statement, self.binding.as_ref()) {
                Ok(Some(cached)) => return Ok(PreparedPlan::Cached(cached)),
                Ok(None) => {}
                Err(failure) => return Ok(PreparedPlan::Failed(failure)),
            }
        }
        let bound = match tidb_executor::bind_statement(self.statement.as_ref().clone(), &self.params) {
            Ok(bound) => bound,
            Err(error) => return Ok(PreparedPlan::Failed(refused(error))),
        };
        session.hand_over_prepared_binding(self.binding.as_ref(), self.prepared.statement(), &self.params)?;
        Ok(PreparedPlan::Bound(bound))
    }

    /// One attempt: chooses the plan and has `run` open or run it.
    fn attempt<T>(
        &mut self,
        session: &mut Session,
        run: impl FnOnce(&mut Session, &Self, PreparedPlan) -> Result<T, crate::DriverError>,
    ) -> Result<T, MysqlError> {
        session.set_binary_prepared_execution(true);
        let plan = self.plan(session);
        let cached = matches!(plan, Ok(PreparedPlan::Cached(_)));
        let result = plan.and_then(|plan| run(session, self, plan));
        session.set_binary_prepared_execution(false);
        // Go `Compile` counts the prepared statement once its `Optimize`
        // planned it, however many attempts the statement takes.
        if cached || session.successful_compiles() != self.compiles {
            if let Some(count) = self.stmt_node_count.take() {
                count.record();
            }
        }
        match result {
            Ok(answer) => {
                self.prepared.set_schema_version(self.schema_version);
                Ok(answer)
            }
            Err(error) => {
                session.close_context_of_prepared_stmt();
                Err(MysqlError::from(self.prepared.schema_change_error(self.schema_version, error)))
            }
        }
    }

    /// Records what the planned EXECUTE did with the binding it matched.
    fn note_binding(&self, session: &mut Session) {
        if let Some(binding) = &self.binding {
            session.note_prepared_binding(binding);
        }
    }
}

impl<'s> ClusterServerSession<'s> {
    /// Go `QueryCtx.Prepare` for any statement the binary protocol prepares.
    pub fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        // Go's PREPARE reports no warning its plan raises; EXECUTE does.
        let _own_fold_warnings = tidb_context::fold_warnings::OwnFoldWarnings::new();
        // Transaction control carries no markers and answers with no columns,
        // so there is nothing to probe -- and probing it would RUN it, which
        // for `ROLLBACK` means publishing the buffer this connection is about
        // to discard. It is applied at EXECUTE, through
        // [`Self::control_transaction`].
        // Go `PrepareStmt`'s `loadCommonGlobalVariablesIfNeeded`.
        self.session
            .load_common_global_variables_if_needed()
            .map_err(MysqlError::from)?;
        let parsed = self.session.parse_and_reset_context_to_prepare(sql).map_err(MysqlError::from)?;
        if classify_transaction_control_stmt(&parsed).is_some() {
            if self.session.vars().enable_prepared_plan_cache() {
                self.session.warn_skip_prepared_plan_cache(tidb_planner::plan_cacheable_checker::NOT_CACHEABLE_STATEMENT);
            }
            return Ok(PreparedGeneral::with_transaction_control(sql, parsed));
        }
        // Go `PrepareExec` plans against the transaction's infoschema
        // (`GetTxnInfoSchema`): the latest schema outside a transaction, so a
        // table another connection created since this one's last statement
        // resolves.
        self.rebuild_catalog_if_stale();
        // The build reads inside the statement, as Go's `PrepareExec` does
        // after `PrepareTxnCtx`: an uncorrelated subquery of a DML is
        // evaluated while `buildInsert` / `buildUpdate` / `buildDelete` run.
        let resource_group = self.session.current_resource_group().to_owned();
        let prepared_ast =
            self.probe_statement(StatementReadShape::Unknown, &resource_group, |session| {
                session
                    .prepare_ast_parsed(sql, parsed.clone())
                    .map_err(MysqlError::from)
            })?;
        let kind = self.session.statement_kind_parsed(prepared_ast.statement());
        if kind == StmtKind::Write {
            // A prepared DDL is admitted here and executed at EXECUTE, so a
            // refusal -- an unsupported shape, an unsupported column type --
            // is reported at PREPARE, where Go reports it too. Its WARNINGS
            // (a FLUSH STATS_DELTA's missing tables, lowering notes) are
            // Go's execution-time ones: PREPARE shows only its plan-cache
            // note, and EXECUTE routes the statement again.
            let warnings_before = self.session.warnings().len();
            // Go's PREPARE preprocesses and builds the statement; its
            // privileges are EXECUTE's.
            let executor = self
                .session
                .compile_statement_for_prepare(prepared_ast.statement())
                .map_err(MysqlError::from)?;
            self.route_for(prepared_ast.statement(), &executor)?;
            self.session.truncate_warnings(warnings_before);
            // Keep ordinary DML's parsed tree as well.  The MySQL binary
            // protocol prepares YCSB's INSERT/UPDATE/DELETE once and then
            // executes that handle thousands of times; throwing this tree
            // away here would send every execution back through parse and
            // SQL-text binding, defeating the prepared path's fixed-plan
            // work.  Routed schema/account/ANALYZE statements still use their
            // dedicated SQL route at EXECUTE and must not be run through the
            // ordinary statement driver.
            if !matches!(prepared_ast.statement(), tidb_ast::Stmt::Dml(_)) {
                return Ok(PreparedGeneral::with_routed_ast(prepared_ast, &self.session.vars().current_db));
            }
            return Ok(PreparedGeneral::with_prepared_ast(prepared_ast, &self.session.vars().current_db));
        }
        Ok(PreparedGeneral::with_prepared_ast(prepared_ast, &self.session.vars().current_db))
    }

    /// Go `QueryCtx.ExecuteStmt` of a prepared statement with its parameter
    /// `values`.
    pub fn execute_general(
        mut self,
        statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<GeneralExecuteOutcome<'s>, MysqlError> {
        self.session.restore_statement_variables();
        self.session.reset_plan_cache_tracker();
        if self.session.staleness_requires_read_only() || self.session.is_restricted_by_read_only_mode() {
            self.check_prepared_read_only(statement)?;
        }
        let process_statement = self
            .session
            .retain_process_statement_with_digest(statement.sql(), statement.digest());
        let Some(prepared) = statement.prepared_ast() else {
            return self.execute_unplanned(statement, values).map(GeneralExecuteOutcome::Write);
        };
        let template = prepared.statement();
        self.node.txn.events_mut().begin_stmt();
        // Go `PrepareTxnCtx`'s `decideTxnMode`, before the statement plans.
        self.session.decide_autocommit_statement_txn_mode(template);
        // Go `Compile`'s fresh `TelemetryInfo`.
        self.session.reset_telemetry_info();
        // Bind and classify against the catalog and transaction that this
        // execution will use, not the state preceding the statement refresh.
        self.prepare_txn_ctx(template)?;
        let mut execution = self.begin_prepared_execution(prepared, values)?;
        // The statement's resource group, resolved once for both its
        // statement count and its context.
        let resource_group = self.session.statement_resource_group(&execution.statement).into_owned();
        execution.stmt_node_count = self.session.stmt_node_count_in_group(&execution.statement, Some(&resource_group));
        let is_write = self.session.statement_kind_parsed(&execution.statement) == StmtKind::Write;
        self.prepare_statement_context(&resource_group, !is_write)?;
        // Go `ExecuteStmt`: `PrepareTxnCtx`, then `ResetContextOfStmt` once,
        // before `Compile`'s plan-cache lookup.
        if is_write {
            // Session finishes its scratch execution inside the durable
            // storage attempt. Retain one observation until commit/retry
            // has completed.
            self.session.begin_prepared_routed_statement_observation_with_source(
                statement.source(),
                &execution.statement,
                Some(prepared.shared_statement()),
            );
        } else {
            // Go `executePlanCacheStmt`'s `ContextWithInitializedExecDetails`
            // with `PlanCacheStmt`'s PREPARE-time NormalizedSQL & SQLDigest.
            self.session.context_with_initialized_exec_details_with_source(statement.source());
        }
        // Go `ExecuteStmt`'s `onTxnManagerStmtStartOrRetry`, before
        // `Compile`'s plan-cache lookup (whose miss warms the statement's
        // provider up).
        self.on_txn_manager_stmt_start(&execution.statement)?;
        self.reset_context_of_prepared_stmt(&mut execution, values)?;
        // The shape is structural: the unbound statement has the bound one's.
        let shape = match &execution.statement {
            std::borrow::Cow::Borrowed(Stmt::Query(_)) => {
                tidb_executor::access_path::query_shape(prepared.has_lock_clause())
            }
            statement => tidb_executor::access_path::statement_read_shape(statement),
        };
        if is_write {
            return self.run_prepared_write(execution, shape, &resource_group);
        }
        self.run_stmt(shape, &resource_group, process_statement, |session| {
            let opened = execution.attempt(session, |session, execution, plan| match plan {
                PreparedPlan::Cached(cached) => session.open_prepared_record_set_for(&cached, execution.prepared),
                PreparedPlan::Bound(bound) => session.open_bound_record_set_for(bound, execution.prepared),
                PreparedPlan::Failed(failure) => session.open_failed_generate_new_plan_for(
                    &execution.statement,
                    &execution.params,
                    failure,
                    execution.prepared,
                ),
            })?;
            execution.note_binding(session);
            Ok(opened)
        })
        .map(GeneralExecuteOutcome::Rows)
    }

    /// The statement an EXECUTE of `prepared` plans at the current schema.
    fn begin_prepared_execution<'a>(
        &mut self,
        prepared: &'a crate::PreparedAst,
        values: &[tidb_param::PreparedValue],
    ) -> Result<PreparedExecution<'a>, MysqlError> {
        let schema_version = self.session.lock_catalog().map_err(MysqlError::from)?.schema_version();
        self.session.set_executing_prepared(
            prepared.snapshot_ts_evaluator(),
            Some(prepared.charset_info().clone()),
            prepared.schema_version() == schema_version,
        );
        let (statement, binding) = self.session.prepared_statement_with_binding(prepared.statement(), |session| {
            session.exec_binary_param(Some(prepared.statement()), values).unwrap_or_default()
        });
        Ok(PreparedExecution {
            prepared,
            statement,
            binding,
            params: Vec::new(),
            refused: None,
            plan_cache_stmt: None,
            schema_version,
            stmt_node_count: None,
            compiles: self.session.successful_compiles(),
        })
    }

    /// Go `ExecuteStmt`'s `ResetContextOfStmt` and `ExecBinaryParam`, and
    /// what `Compile` settles before it looks a plan up: the metadata locks
    /// and whether the plan cache may serve the statement.
    fn reset_context_of_prepared_stmt(
        &mut self,
        execution: &mut PreparedExecution<'_>,
        values: &[tidb_param::PreparedValue],
    ) -> Result<(), MysqlError> {
        let prepared = execution.prepared;
        let session = &mut *self.session;
        session.set_binary_prepared_execution(true);
        session.reset_context_of_prepared_stmt(prepared.sql(), &execution.statement, Some(prepared.shared_statement()));
        session.set_binary_prepared_execution(false);
        // Go `GetPlanFromPlanCache` step 3. The kept names are the retained
        // statement's, not a binding's.
        let own = matches!(execution.statement, std::borrow::Cow::Borrowed(_));
        session
            .update_prepared_tables_for_plan_cache(&execution.statement, own.then(|| prepared.table_names()))
            .map_err(MysqlError::from)?;
        match session.exec_binary_param(Some(&execution.statement), values) {
            Ok(params) => execution.params = params,
            Err(error) => execution.refused = Some(refused(error)),
        }
        // A stale read plans afresh, as every other stale read here does
        // (`prepared_plan_cache_environment`).
        if prepared.snapshot_ts_evaluator().is_none()
            && session.prepared_plan_cache_allowed_for_statement(&execution.statement)
        {
            execution.plan_cache_stmt = prepared.plan_cache_stmt();
        }
        // A cached plan is not bound, so its values are checked as a bind
        // would.
        if execution.refused.is_none() && execution.plan_cache_stmt.is_some() {
            let checked = match &execution.statement {
                std::borrow::Cow::Borrowed(_) => {
                    tidb_executor::check_bind(prepared.marker_orders(), &execution.params)
                }
                std::borrow::Cow::Owned(statement) => {
                    tidb_executor::bind_statement(statement.clone(), &execution.params).map(drop)
                }
            };
            execution.refused = checked.err().map(refused);
        }
        Ok(())
    }

    /// The end of Go `ExecuteStmt` for a prepared write.
    fn run_prepared_write(
        mut self,
        mut execution: PreparedExecution<'_>,
        shape: StatementReadShape,
        resource_group: &str,
    ) -> Result<GeneralExecuteOutcome<'s>, MysqlError> {
        self.session.set_statement_telemetry_info(&execution.statement);
        let attempt = self.with_prelocked_statement(shape, resource_group, true, |session| {
            execution.attempt(session, |session, execution, plan| match plan {
                PreparedPlan::Cached(cached) => session.execute_cached_prepared_dml_for(&cached, execution.prepared),
                PreparedPlan::Bound(bound) => session.run_parsed_bound_owned_for(bound, execution.prepared),
                PreparedPlan::Failed(failure) => session.run_failed_generate_new_plan_for(
                    &execution.statement,
                    &execution.params,
                    failure,
                    execution.prepared,
                ),
            })
        });
        self.session.close_context_of_prepared_stmt();
        self.session.update_telemetry_metric();
        if attempt.is_ok() {
            execution.note_binding(&mut self.session);
        }
        let affected_rows = match &attempt {
            Ok(StmtOutput::Affected(count)) => *count,
            _ => 0,
        };
        self.session.finish_routed_statement_observation_with_error(
            attempt.is_ok(),
            affected_rows,
            attempt.as_ref().err().map(Into::into),
        );
        let executed = attempt.map(|_| {
            self.session.add_statement_read_keys(affected_rows);
            WriteOutcome { affected_rows, last_insert_id: self.session.statement_insert_id() }
        });
        self.end_execute_stmt(&execution.statement, executed, true).map(GeneralExecuteOutcome::Write)
    }

    /// An EXECUTE of a statement PREPARE keeps no plan for: transaction
    /// control, or one an executor of its own runs (a DDL, SET, GRANT ...).
    /// It runs as its text would, its values on its markers.
    #[inline(never)]
    fn execute_unplanned(
        &mut self,
        statement: &PreparedGeneral,
        values: &[tidb_param::PreparedValue],
    ) -> Result<WriteOutcome, MysqlError> {
        let bound;
        let (stmt, uncacheable_reason) = match (statement.transaction_control(), statement.routed_ast()) {
            (Some(control), _) => (control, None),
            (None, Some(prepared)) => {
                let params = self.session.exec_binary_param(Some(prepared.statement()), values);
                bound = params
                    .and_then(|params| tidb_executor::bind_statement(prepared.statement().clone(), &params))
                    .map_err(|error| self.record_statement_failure(error.into()))?;
                (&bound, prepared.uncacheable_reason())
            }
            (None, None) => return Err(MysqlError::unknown("the statement was not prepared by this session")),
        };
        self.session.set_binary_prepared_execution(true);
        self.session.routed_uncacheable_reason = uncacheable_reason.map(str::to_owned);
        let executed = self.run_statement(statement.sql(), stmt, true);
        self.session.routed_uncacheable_reason = None;
        self.session.set_binary_prepared_execution(false);
        match executed? {
            Executed::Done(outcome) => Ok(outcome),
            Executed::Query(_) | Executed::Trace => {
                Err(MysqlError::unknown("a prepared statement without a plan answered rows"))
            }
        }
    }

    /// Whether a prepared statement may run where only reads may: Go
    /// `validateStatementReadOnlyInStaleness` for a stale read, then
    /// `planner.Optimize` -> `allowInReadOnlyMode` (plan-cache hits included).
    #[cold]
    #[inline(never)]
    fn check_prepared_read_only(&self, statement: &PreparedGeneral) -> Result<(), MysqlError> {
        let parsed;
        let prepared = match statement.template().or_else(|| statement.transaction_control()) {
            Some(retained) => Some(retained),
            None => {
                parsed = (*self.session).parse_statement(statement.sql()).ok();
                parsed.as_ref()
            }
        };
        self.session
            .validate_execute_read_only_in_staleness(prepared)
            .map_err(MysqlError::from)?;
        match prepared {
            Some(prepared) => self
                .session
                .validate_statement_read_only_mode(prepared)
                .map_err(MysqlError::from),
            None => Ok(()),
        }
    }
}

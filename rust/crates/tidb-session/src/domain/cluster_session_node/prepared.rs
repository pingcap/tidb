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
use crate::execute_prepared::PreparedExecution;

/// One attempt of an EXECUTE. Go `Compile` counts the prepared statement
/// (`count`) once its `Optimize` planned it, however many attempts the
/// statement takes.
fn attempt(
    session: &mut Session,
    execution: &mut PreparedExecution<'_>,
    count: &mut Option<tidb_executor::compiler::count_stmt_node::StmtNodeCount>,
) -> Result<crate::OpenedStatement, MysqlError> {
    let compiles = session.successful_compiles();
    session.set_binary_prepared_execution(true);
    let opened = session.open_prepared(execution);
    session.set_binary_prepared_execution(false);
    if execution.served_by_cache || session.successful_compiles() != compiles {
        if let Some(count) = count.take() {
            count.record();
        }
    }
    if opened.is_err() {
        session.close_context_of_stmt();
    }
    opened.map_err(MysqlError::from)
}

impl<'s> ClusterServerSession<'s> {
    /// Go `QueryCtx.Prepare` for any statement the binary protocol prepares.
    /// Compiling evaluates subqueries, so an error may hold a masked value.
    pub fn prepare_general(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        self.prepare_stmt(sql).map_err(|error| self.redact_exec_error(error))
    }

    /// Go `session.PrepareStmt`.
    fn prepare_stmt(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        self.session.check_diagnostic_prepare().map_err(MysqlError::from)?;
        // Go's PREPARE reports no warning its plan raises; EXECUTE does.
        let _own_fold_warnings = tidb_context::fold_warnings::OwnFoldWarnings::new();
        // Go `PrepareStmt`'s `loadCommonGlobalVariablesIfNeeded`.
        self.session
            .load_common_global_variables_if_needed()
            .map_err(MysqlError::from)?;
        // Go `PrepareStmt`'s `onTxnManagerStmtStartOrRetry` and `AdviseWarmup`,
        // of a `PrepareStmt` node without a text.
        if self.node.txn.provider().is_some() {
            self.node.txn.events_mut().begin_stmt();
        }
        let prepare = Stmt::Session(tidb_ast::NodeBox::new(tidb_ast::SessionStmt::Prepare {
            name: String::new(),
            source: tidb_ast::PrepareSource::Sql(sql.to_owned()),
        }));
        self.on_txn_manager_stmt_start(&prepare)?;
        if !self.session.session_bool(tidb_vardef::tidb_vars::TIDB_ENABLE_CACHE_PREPARE_STMT, false) {
            return self.prepare_exec(sql);
        }
        let key = self.session.prepare_dedup_cache_key(sql);
        if let Some(prepared) = self.prepare_from_dedup_cache(&key)? {
            return Ok(prepared);
        }
        let prepared = self.prepare_exec(sql)?;
        self.session.set_prepare_stmt_dedup_cache(key, prepared.clone());
        Ok(prepared)
    }

    /// Go `PrepareStmt`'s use of its dedup cache: the same text prepared
    /// before under the same parsing context and schema is not built again.
    fn prepare_from_dedup_cache(&mut self, key: &[u8]) -> Result<Option<PreparedGeneral>, MysqlError> {
        let Some(cached) = self.session.get_prepare_stmt_dedup_cache(key).cloned() else {
            return Ok(None);
        };
        self.rebuild_catalog_if_stale();
        let schema_version = self
            .session
            .with_catalog_mut(|catalog| Ok(catalog.schema_version()))
            .map_err(MysqlError::from)?;
        if cached.schema_version() != Some(schema_version) {
            return Ok(None);
        }
        match cached.try_rebuild(|prepared| self.session.rebuild_from_prepare_cache(prepared)) {
            Ok(prepared) => Ok(Some(prepared)),
            Err(error) => {
                tidb_logutil::bg_logger().warn(
                    "prepare stmt dedup cache rebuild failed, fallback to full prepare",
                    &[tidb_log::Field::string("error", error.to_mysql_error().error_string())],
                );
                Ok(None)
            }
        }
    }

    /// Go `PrepareExec.Next`.
    fn prepare_exec(&mut self, sql: &str) -> Result<PreparedGeneral, MysqlError> {
        let parsed = self.session.parse_and_reset_context_to_prepare(sql).map_err(MysqlError::from)?;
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
            self.probe_statement(tidb_executor::access_path::build_shape(&parsed), &resource_group, |session| {
                session
                    .prepare_ast_parsed(sql, parsed.clone())
                    .map_err(MysqlError::from)
            })?;
        if classify_transaction_control_stmt(prepared_ast.statement()).is_some() {
            return Ok(PreparedGeneral::with_routed_ast(prepared_ast, &self.session.vars().current_db));
        }
        let kind = self.session.statement_kind(prepared_ast.statement());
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
            let compiled = self
                .session
                .compile_statement_for_prepare(prepared_ast.statement())
                .map_err(MysqlError::from)?;
            self.route_for(prepared_ast.statement(), compiled.as_ref())?;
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
        self.session.check_sandbox_mode(None).map_err(MysqlError::from)?;
        self.session.restore_statement_variables();
        self.session.reset_plan_cache_tracker();
        if self.session.staleness_requires_read_only() || self.session.is_restricted_by_read_only_mode() {
            self.check_prepared_read_only(statement)?;
        }
        let Some(prepared) = statement.prepared_ast() else {
            return self.execute_unplanned(statement, values).map(GeneralExecuteOutcome::Write);
        };
        let template = prepared.statement();
        self.node.txn.events_mut().begin_stmt();
        // Go `Compile`'s fresh `TelemetryInfo`.
        self.session.reset_telemetry_info();
        // Bind and classify against the catalog and transaction that this
        // execution will use, not the state preceding the statement refresh.
        self.prepare_txn_ctx(template);
        self.session.load_common_global_variables_if_needed().map_err(MysqlError::from)?;
        let mut execution = self
            .session
            .begin_prepared_execution(prepared, |session| {
                session.exec_binary_param(Some(template), values).unwrap_or_default()
            })
            .map_err(MysqlError::from)?;
        // The statement's resource group, resolved once for both its
        // statement count and its context.
        let resource_group = self.session.statement_resource_group(&execution.statement).into_owned();
        let mut count = self.session.stmt_node_count_in_group(&execution.statement, Some(&resource_group));
        let is_write = self.session.statement_kind(&execution.statement) == StmtKind::Write;
        // Go `executePlanCacheStmt`'s `ContextWithInitializedExecDetails`
        // with `PlanCacheStmt`'s PREPARE-time NormalizedSQL & SQLDigest.
        self.session.context_with_initialized_exec_details_with_source(statement.source());
        // Go `ExecuteStmt`'s `ResetContextOfStmt` and `ExecBinaryParam`.
        self.session.set_binary_prepared_execution(true);
        self.session.reset_context_of_stmt(
            prepared.sql(),
            &execution.statement,
            Some(prepared.shared_statement()),
        );
        self.session.set_binary_prepared_execution(false);
        let params = self.session.exec_binary_param(Some(&execution.statement), values);
        self.session.publish_statement_start(prepared.sql());
        // Before `Compile`'s plan-cache lookup, whose miss warms the
        // statement's provider up.
        self.on_txn_manager_stmt_start(&execution.statement)
            .map_err(|error| self.fail_execute_stmt(error, false))?;
        super::mock_stmt_slow(prepared.sql());
        self.session.plan_cache_preprocess(&mut execution, params);
        self.session.count_txn_statement(false);
        // The shape is structural: the unbound statement has the bound one's.
        let shape = match &execution.statement {
            std::borrow::Cow::Borrowed(Stmt::Query(_)) => {
                tidb_executor::access_path::query_shape(prepared.has_lock_clause())
            }
            statement => tidb_executor::access_path::statement_read_shape(statement),
        };
        if is_write {
            return self
                .run_prepared_write(&mut execution, count, shape, &resource_group)
                .map(GeneralExecuteOutcome::Write);
        }
        let process_statement = self.session.hold_process_statement();
        self.run_stmt(shape, &resource_group, process_statement, |session| {
            attempt(session, &mut execution, &mut count)
        })
        .map(GeneralExecuteOutcome::Rows)
    }

    /// The end of Go `ExecuteStmt` for a prepared write.
    fn run_prepared_write(
        &mut self,
        execution: &mut PreparedExecution<'_>,
        mut count: Option<tidb_executor::compiler::count_stmt_node::StmtNodeCount>,
        shape: StatementReadShape,
        resource_group: &str,
    ) -> Result<WriteOutcome, MysqlError> {
        // Session finishes its scratch execution inside the durable storage
        // attempt. Retain one observation until commit/retry has completed.
        self.session.begin_routed_statement_observation(execution.prepared.sql(), &execution.statement);
        self.session.set_statement_telemetry_info(&execution.statement);
        let executed = self
            .with_prelocked_statement(shape, resource_group, true, |session| attempt(session, execution, &mut count))
            .map(|opened| match opened {
                crate::OpenedStatement::Complete(StmtOutput::Affected(affected_rows)) => affected_rows,
                _ => 0,
            });
        self.session.close_context_of_stmt();
        self.session.update_telemetry_metric();
        self.session.finish_routed_statement_observation(
            executed.is_ok(),
            *executed.as_ref().unwrap_or(&0),
            executed.as_ref().err().map(Into::into),
        );
        let executed = executed.map(|affected_rows| {
            self.session.add_statement_read_keys(affected_rows);
            WriteOutcome { affected_rows, last_insert_id: self.session.statement_insert_id() }
        });
        self.end_execute_stmt(&execution.statement, executed, true)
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
        let Some(prepared) = statement.routed_ast() else {
            return Err(MysqlError::unknown("the statement was not prepared by this session"));
        };
        let bound;
        let params = self
            .session
            .exec_binary_param(Some(prepared.statement()), values)
            .map_err(|error| self.record_statement_failure(error.into()))?;
        let stmt = if params.is_empty() {
            prepared.statement()
        } else {
            bound = tidb_executor::bind_statement(prepared.statement().clone(), &params)
                .map_err(|error| self.record_statement_failure(error.into()))?;
            &bound
        };
        self.session.set_binary_prepared_execution(true);
        self.session.routed_uncacheable_reason = prepared.uncacheable_reason().map(str::to_owned);
        let executed = self.run_statement(statement.sql(), stmt, true);
        self.session.routed_uncacheable_reason = None;
        self.session.set_binary_prepared_execution(false);
        match executed? {
            Executed::Done(outcome) => Ok(outcome),
            Executed::Query(..) | Executed::Trace => {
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
        let prepared = statement.template().or_else(|| statement.routed_ast().map(crate::PreparedAst::statement));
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

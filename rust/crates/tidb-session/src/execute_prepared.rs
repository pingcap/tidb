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


//! Go `session.ExecutePreparedStmt`: running a prepared statement through
//! the session's statement lifecycle.

use tidb_planner::optimize::PlanCacheContext as _;
use crate::record_set::PendingExecution;
use crate::*;
use tidb_ast::Expr;
use tidb_executor::compiler::{GenerateNewPlanError, PrepareExec};

/// One EXECUTE of a prepared statement, over every attempt it takes.
pub(crate) struct PreparedExecution<'a> {
    pub(crate) prepared: &'a PreparedAst,
    /// The statement planned: `prepared`'s, or a binding's.
    pub(crate) statement: std::borrow::Cow<'a, Stmt>,
    binding: Option<tidb_planner::optimize::SqlBinding>,
    params: Vec<Datum>,
    /// What Go `planCachePreprocess` refused the EXECUTE with: reported
    /// inside the statement's lifecycle, as a plan `Compile` refuses.
    refused: Option<DriverError>,
    /// The definition the statement's plans are cached under, when the cache
    /// may serve it.
    plan_cache_stmt: Option<&'a std::sync::Arc<tidb_executor::PlanCacheStmt>>,
    /// Why the plan cache does not serve this EXECUTE of a cacheable
    /// statement.
    skip_reason: Option<&'static str>,
    /// The schema version the statement executes at.
    schema_version: u64,
    /// Whether a cached plan, or one just cached, served it.
    pub(crate) served_by_cache: bool,
}

impl Session {
    /// Go `ExecuteExec`: looks the statement up, binds the `USING` variables'
    /// current values to its markers, and runs the result.
    pub(crate) fn execute_prepared_statement(
        &mut self,
        name: &str,
        using: &[Expr],
    ) -> Result<PendingExecution, DriverError> {
        let prepared = self
            .prepared_statements
            .get(name)
            .cloned()
            .ok_or(DriverError::from(
                tidb_plannererrors::ERR_STMT_NOT_FOUND.gen_with_stack_by_args(&[]),
            ))?;
        let ast = &prepared.ast;
        // Go `SetParameterValuesIntoSCtx`: each `USING` entry is evaluated to
        // a Datum, and the parameter's TYPE then follows from that value
        // (`InferParamTypeFromDatum`) rather than from anything the PREPARE
        // knew. The parser admits only user variables here, so evaluating one
        // is a lookup in this session's own map. The count is checked before
        // any value is evaluated (`planCachePreprocess` step 1).
        if using.len() != ast.parameter_count() {
            return Err(tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]).into());
        }
        let values = using
            .iter()
            .map(|expr| match expr {
                Expr::UserVar(name) => self.using_param_value(name),
                _ => unreachable!("the parser admits only @variables in USING"),
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Go's process plan for a text EXECUTE is the `Execute` plan
        // (`runStmt`'s `currentPlan = stmt.Plan`), not the prepared one.
        self.in_execute = true;
        // Go summarizes an EXECUTE under the digest of the statement text as
        // PREPAREd.
        self.retarget_prepared_statement_observation_with_digest(ast.sql(), &prepared.normalized_sql, &prepared.sql_digest);
        let mut execution = self.begin_prepared_execution(ast, |_| values.clone())?;
        self.plan_cache_preprocess(&mut execution, Ok(values));
        self.run_prepared(&mut execution)
    }

    /// The statement an EXECUTE of `prepared` plans at the current schema:
    /// its own, or the one a matched binding rewrote.
    pub(crate) fn begin_prepared_execution<'a>(
        &mut self,
        prepared: &'a PreparedAst,
        params: impl FnOnce(&mut Self) -> Vec<Datum>,
    ) -> Result<PreparedExecution<'a>, DriverError> {
        let schema_version = self.lock_catalog()?.schema_version();
        self.set_executing_prepared(
            prepared.snapshot_ts_evaluator(),
            Some(prepared.charset_info().clone()),
            prepared.schema_version() == schema_version,
        );
        let (statement, binding) = self.prepared_statement_with_binding(prepared.statement(), params);
        Ok(PreparedExecution {
            prepared,
            statement,
            binding,
            params: Vec::new(),
            refused: None,
            plan_cache_stmt: None,
            skip_reason: None,
            schema_version,
            served_by_cache: false,
        })
    }

    /// Go `planCachePreprocess` of an EXECUTE with `values`, and what
    /// `GetPlanFromPlanCache` settles before it looks a plan up.
    pub(crate) fn plan_cache_preprocess(
        &mut self,
        execution: &mut PreparedExecution<'_>,
        values: Result<Vec<Datum>, DriverError>,
    ) {
        execution.refused = self.plan_cache_preprocess_steps(execution, values).err();
    }

    fn plan_cache_preprocess_steps(
        &mut self,
        execution: &mut PreparedExecution<'_>,
        values: Result<Vec<Datum>, DriverError>,
    ) -> Result<(), DriverError> {
        let prepared = execution.prepared;
        execution.params = values?;
        // A stale read resolves its tables in its own schema, and plans
        // afresh (`prepared_plan_cache_environment`).
        let current = prepared.snapshot_ts_evaluator().is_none();
        // Step 3. The version tells whether a name can be gone.
        if current && prepared.schema_version() != execution.schema_version {
            self.with_catalog_mut(|catalog| {
                tidb_executor::compiler::prepared_ast::check_related_tables(catalog, prepared.related_tables())
            })?;
        }
        // A table changed since the transaction began is swapped in, so the
        // lookup's `RelateVersion` reads it. The kept names are the retained
        // statement's, not a binding's.
        let own = matches!(execution.statement, std::borrow::Cow::Borrowed(_));
        self.update_prepared_tables_for_plan_cache(&execution.statement, own.then(|| prepared.table_names()))?;
        let Some(plan) = prepared
            .plan_cache_stmt()
            .filter(|_| prepared.stmt_cacheable() && self.vars.enable_prepared_plan_cache())
        else {
            return Ok(());
        };
        execution.skip_reason = self.prepared_plan_cache_refusal(&execution.statement, execution.binding.as_ref());
        if execution.skip_reason.is_some() || !current {
            return Ok(());
        }
        // A cached plan is not bound, so its values are checked as a bind
        // would.
        match &execution.statement {
            std::borrow::Cow::Borrowed(_) => tidb_executor::check_bind(prepared.marker_orders(), &execution.params)?,
            std::borrow::Cow::Owned(statement) => {
                drop(tidb_executor::bind_statement(statement.clone(), &execution.params)?);
            }
        }
        execution.plan_cache_stmt = Some(plan);
        Ok(())
    }

    /// Runs an EXECUTE as far as its result: the plan Go
    /// `GetPlanFromPlanCache` answers, executed.
    ///
    /// Go preprocesses the statement again under a new schema version, and if
    /// that fails "the real reason for the error is schema changed":
    /// `ErrSchemaChanged` over the inner error's `Error()` text, class prefix
    /// included.
    pub(crate) fn run_prepared(&mut self, execution: &mut PreparedExecution<'_>) -> Result<PendingExecution, DriverError> {
        match self.run_plan_from_plan_cache(execution) {
            Ok(pending) => {
                execution.prepared.set_schema_version(execution.schema_version);
                Ok(pending)
            }
            Err(error) => Err(execution.prepared.schema_change_error(execution.schema_version, error)),
        }
    }

    fn run_plan_from_plan_cache(&mut self, execution: &mut PreparedExecution<'_>) -> Result<PendingExecution, DriverError> {
        let PreparedExecution { prepared, statement, binding, params, .. } = &*execution;
        let prepared = *prepared;
        if let Some(error) = &execution.refused {
            let failure = GenerateNewPlanError { error: error.clone(), warnings: Vec::new() };
            return Err(self.fail_generate_new_plan(statement, params, failure));
        }
        if let Some(plan) = execution.plan_cache_stmt {
            let cached = match self.get_plan_from_plan_cache(plan, params, statement, binding.as_ref()) {
                Ok(cached) => cached,
                Err(failure) => return Err(self.fail_generate_new_plan(statement, params, failure)),
            };
            if let Some(cached) = cached {
                let result = if !matches!(prepared.statement(), Stmt::Query(_)) {
                    self.execute_cached_prepared_dml(&cached, prepared.sql(), prepared.privilege_requests())
                        .map(PendingExecution::Complete)
                } else if prepared.schema_version() == execution.schema_version {
                    self.open_cached_prepared_select(&cached, prepared)
                } else {
                    // Step 4: under a new schema version the statement is
                    // preprocessed again, which the funnel does.
                    self.prepare_cached_select_execution(&cached, prepared.sql(), prepared.privilege_requests())
                };
                if let Some(binding) = binding {
                    self.note_prepared_binding(binding);
                }
                execution.served_by_cache = true;
                return result;
            }
        }
        let bound = match tidb_executor::bind_statement(statement.as_ref().clone(), params) {
            Ok(bound) => bound,
            Err(error) => {
                let failure = GenerateNewPlanError { error, warnings: Vec::new() };
                return Err(self.fail_generate_new_plan(statement, params, failure));
            }
        };
        self.hand_over_prepared_binding(binding.as_ref(), prepared.statement(), params)?;
        // Go builds the prepared statement's own plan and runs it as this
        // statement's body, so the inner statement goes through the same
        // dispatch every other statement does -- including DDL's implicit
        // commit, which is why `EXECUTE` of a prepared `CREATE TABLE` works
        // (captured).
        let result = self.prepare_bound_execution(
            prepared.sql(),
            bound,
            prepared.privilege_requests(),
            execution.skip_reason.or(prepared.uncacheable_reason()),
        );
        if let Some(binding) = binding {
            self.note_prepared_binding(binding);
        }
        result
    }

    /// [`Self::run_prepared`] for a front end that owns session teardown.
    pub(crate) fn open_prepared(&mut self, execution: &mut PreparedExecution<'_>) -> Result<OpenedStatement, DriverError> {
        self.begin_statement_execution(execution.prepared.sql());
        let result = self.run_prepared(execution);
        self.return_opened_record_set(result)
    }
}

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

//! Go `HandleNonTransactionalDML` on the node: the shard SELECT runs as an
//! internal statement (`ExecuteInternal`) and every job as a statement of its
//! own (`ExecuteStmt`), so an auto-committed job publishes before the next
//! job reads. Run inside the BATCH statement, the jobs shared its buffer: a
//! later job's lookup met the earlier jobs' unpublished rows, and one failed
//! job discarded every job's writes.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use super::{map_error, ClusterServerSession, MaterializedResultSetSource, QueryResult};
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use crate::{NonTransactionalInput, NonTransactionalStep, StmtOutput};

fn driver_error(error: SqlQueryError) -> DriverError {
    DriverError::Mysql(
        tidb_terror::MysqlError::from_parts(error.code, error.state, error.message)
            .with_identity_opt(error.identity),
    )
}

impl<'s> ClusterServerSession<'s> {
    pub(super) fn run_non_transactional_dml(
        mut self,
        batch: &tidb_ast::BatchDmlStmt,
    ) -> Result<QueryResult<'s>, SqlQueryError> {
        let mut dml = self.session.begin_non_transactional_dml(batch);
        let mut input = NonTransactionalInput::Start;
        let outcome = loop {
            input = match self.session.non_transactional_step(&mut dml, input) {
                Err(error) => break Err(error),
                Ok(NonTransactionalStep::Done(output)) => break Ok(output),
                Ok(NonTransactionalStep::ShardSelect(select)) => {
                    NonTransactionalInput::ShardRows(self.non_transactional_rows(&select))
                }
                Ok(NonTransactionalStep::Job(sql, job)) => {
                    NonTransactionalInput::JobDone(self.non_transactional_job(&sql, &job))
                }
            };
        };
        self.session.finish_non_transactional_dml(dml);
        // Go `TiDBContext.ExecuteStmt` files what `HandleNonTransactionalDML`
        // answered with the statement run last.
        let outcome = outcome.map_err(map_error).inspect_err(|error| {
            self.session.record_ddl_failure(error.code, error.message.clone(), error.identity);
        })?;
        let (columns, rows) = match outcome {
            StmtOutput::Rows { columns, rows } => (columns, rows),
            StmtOutput::Affected(_) | StmtOutput::Done(_) => {
                unreachable!("a BATCH statement answers with a result set")
            }
        };
        let field_types: Vec<_> = columns.iter().map(|(_, field)| field.clone()).collect();
        let authority = self.session.result_materialization_authority();
        Ok(QueryResult::new(Box::new(MaterializedResultSetSource::new(
            crate::domain::pipeline_session::select_fields(&columns),
            rows,
        )))
        .with_cursor_materialization(field_types, authority)
        .with_statement_status(
            self.session.wire_warning_count(),
            crate::domain::wire_status::session_status(&self.session),
        ))
    }

    /// The shard SELECT's rows, read through the node's own statement path.
    fn non_transactional_rows(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.execute_internal(sql).map_err(driver_error)
    }

    /// One job's DML as a statement of its own, published on success when
    /// the session is auto-committing.
    fn non_transactional_job(&mut self, sql: &str, job: &tidb_ast::Stmt) -> Result<(), DriverError> {
        self.session.reset_context_of_parsed_stmt(sql, job)?;
        self.execute_internal_stmt(sql, job, |_, _| ()).map(|_| ()).map_err(driver_error)
    }
}

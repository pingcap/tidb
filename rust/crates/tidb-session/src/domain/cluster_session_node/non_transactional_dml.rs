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

use super::{ClusterServerSession, QueryResult};
use tidb_terror::MysqlError;
use tidb_driver_error::DriverError;
use crate::StmtOutput;

impl<'s> ClusterServerSession<'s> {
    pub(super) fn run_non_transactional_dml(
        mut self,
        batch: &tidb_ast::BatchDmlStmt,
    ) -> Result<QueryResult<'s>, MysqlError> {
        self.session.check_sandbox_mode(None).map_err(MysqlError::from)?;
        // Its checks read the domain's latest infoschema, as Go's do.
        self.rebuild_catalog_if_stale();
        let outcome = crate::nontransactional::handle_non_transactional_dml(
            &mut self,
            batch,
            |node| &mut node.session,
            // The rows, read through the node's own statement path.
            |node, sql| node.execute_internal(sql).map_err(DriverError::from),
            // Published on success when the session is auto-committing.
            |node, sql, job| {
                node.session.reset_context_of_parsed_stmt(sql, &job)?;
                node.execute_internal_stmt(sql, &job, |_, _| ()).map(|_| ()).map_err(DriverError::from)
            },
        );
        // Go `TiDBContext.ExecuteStmt` files what `HandleNonTransactionalDML`
        // answered with the statement run last.
        let outcome = outcome.map_err(MysqlError::from).inspect_err(|error| {
            self.session.record_ddl_failure(error.code, error.message.clone(), error.identity);
        })?;
        let (columns, rows) = match outcome {
            StmtOutput::Rows { columns, rows } => (columns, rows),
            StmtOutput::Affected(_) | StmtOutput::Done(_) => {
                unreachable!("a BATCH statement answers with a result set")
            }
        };
        // Go's BATCH result names its columns alone; the names recorded last
        // are those of the shard query.
        self.session.last_result_output_names = Default::default();
        Ok(self.materialized_result(&columns, rows))
    }
}

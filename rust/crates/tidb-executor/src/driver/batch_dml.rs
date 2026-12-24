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

//! Batch DML: Go `InsertValues.doBatchInsert` and `DeleteExec.doBatchDelete`.
//!
//! With `tidb_enable_batch_dml` and `tidb_batch_insert` / `tidb_batch_delete`
//! on, a statement outside a transaction commits what it wrote every
//! `tidb_dml_batch_size` rows and goes on in a new transaction. Its source
//! keeps reading the snapshot the statement started from
//! ([`source_context`]).

use tidb_driver_error::DriverError;

/// The session's half of a batch: its transaction manager and latest schema.
pub trait BatchTxn {
    /// Go `StmtCommit` and `sessiontxn.NewTxnInStmt`: commits the running
    /// statement's transaction and enters the next one, active.
    ///
    /// # Errors
    ///
    /// The commit's or the activation's.
    fn new_txn_in_stmt(&mut self) -> Result<(), DriverError>;

    /// Go `checkLatestSchemaReadOnly` for the written table's database.
    ///
    /// # Errors
    ///
    /// The database is read-only (3989).
    fn check_latest_schema_read_only(&mut self, database: &str) -> Result<(), DriverError>;
}

/// The variables that turn batch DML on, read when the statement starts.
#[derive(Clone, Copy, Debug)]
pub struct BatchDmlVars {
    /// Go `SessionVars.BatchInsert`.
    pub batch_insert: bool,
    /// Go `SessionVars.BatchDelete`.
    pub batch_delete: bool,
    /// Go `SessionVars.DMLBatchSize`, positive.
    pub batch_size: usize,
}

/// A statement that commits in batches; a statement without one runs in one
/// transaction.
pub struct BatchDml<'a> {
    vars: BatchDmlVars,
    txn: &'a mut dyn BatchTxn,
}

impl<'a> BatchDml<'a> {
    /// A statement whose transaction `txn` ends and reopens.
    pub fn new(vars: BatchDmlVars, txn: &'a mut dyn BatchTxn) -> Self {
        Self { vars, txn }
    }

    /// The rows an INSERT writes per transaction, when it batches.
    pub(crate) fn insert_size(&self) -> Option<usize> {
        self.vars.batch_insert.then_some(self.vars.batch_size)
    }

    /// The rows a DELETE removes per transaction, when it batches.
    pub(crate) fn delete_size(&self) -> Option<usize> {
        self.vars.batch_delete.then_some(self.vars.batch_size)
    }

    /// Go `InsertValues.doBatchInsert`.
    pub(crate) fn do_batch_insert(&mut self, ctx: &crate::StmtContext, database: &str) -> Result<(), DriverError> {
        self.do_batch(ctx, database, "BatchInsert", "github.com/pingcap/tidb/pkg/executor/afterBatchInsertNewTxn")
    }

    /// Go `DeleteExec.doBatchDelete`.
    pub(crate) fn do_batch_delete(&mut self, ctx: &crate::StmtContext, database: &str) -> Result<(), DriverError> {
        self.do_batch(ctx, database, "BatchDelete", "github.com/pingcap/tidb/pkg/executor/afterBatchDeleteNewTxn")
    }

    fn do_batch(
        &mut self,
        ctx: &crate::StmtContext,
        database: &str,
        kind: &str,
        after_new_txn: &str,
    ) -> Result<(), DriverError> {
        self.txn.new_txn_in_stmt().map_err(|error| {
            // "We should return a special error for batch insert."
            DriverError::from(tidb_exeerrors::ERR_BATCH_INSERT_FAIL.gen_with_stack(format!(
                "{kind} failed with error: {}",
                error.to_mysql_error().error_string()
            )))
        })?;
        ctx.enter_optimistic_txn();
        tidb_failpoint::inject_call(after_new_txn, &mut ());
        // Go `activateSchemaReadOnlyWrite`.
        self.txn.check_latest_schema_read_only(database)
    }
}

/// The context a batching statement's source reads under: the snapshot the
/// statement started from, which its later transactions do not move (Go's
/// child executors captured it when they were built).
pub(crate) fn source_context(batch: Option<&BatchDml<'_>>, ctx: &crate::StmtContext) -> Option<crate::StmtContext> {
    batch.and_then(|_| ctx.own_snapshot_view())
}

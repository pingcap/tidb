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

//! What the readers share: a point read's lock, a statement's read shape, the
//! columns a handle read answers, ranges rebuilt for an Apply's outer row, and
//! an index lookup's batch size and probe parts.

use tidb_driver_error::ExecError;

use tidb_ranger::types::Range;

/// A locking point read's lock (Go `PointGetExecutor.lock` with its
/// `LockWaitTime`), taken inside `Next`.
#[derive(Clone)]
pub(crate) struct PointLock {
    /// How long the lock request waits on a held key.
    pub(crate) wait: tidb_kv::transaction::LockWaitTime,
    /// Go `IsPessimisticReadConsistency`: lock only existing keys, after
    /// (batch) or while (`lockKeyIfExists`) reading them; repeatable read
    /// locks every named key before reading it.
    pub(crate) read_committed: bool,
    /// The transaction-state publisher, when the session has one.
    pub(crate) lock_state: Option<tidb_sessionctx::select_lock::LockStateObserver>,
    /// The statement (Go `e.Ctx()`).
    pub(crate) ctx: crate::StmtContext,
}

impl PointLock {
    /// Go `UpdateDeltaForTableID` of a locking point read: the transaction's
    /// commit checks the table's schema, whether or not it writes.
    pub(crate) fn update_delta_for_table_id(&self, id: i64) {
        self.ctx.update_delta_for_table(id, 0, 0);
    }

    /// Go `lockKeyBase` / `LockKeys` for a point read, publishing the lock
    /// wait around it.
    pub(crate) fn lock(
        &self,
        store: &dyn tidb_kv::storage::TableStorage,
        keys: &[tidb_kv::Key],
        only_if_exists: bool,
    ) -> Result<(), ExecError> {
        crate::select_lock::check_max_execution_time_exceeded(&self.ctx)?;
        // Go `lockKeyBase`: `newLockCtx`, `InitReturnValues`, read
        // committed's `LockOnlyIfExists`, then `doLockKeys`.
        let locked = crate::select_lock::do_lock_keys(&self.ctx, store, self.lock_state.as_ref(), keys, self.wait, |lock_ctx, count| {
            lock_ctx.init_return_values(count);
            lock_ctx.lock_only_if_exists = only_if_exists;
        })?;
        // Go: `lockCtx.IterateValuesNotLocked(TxnCtx.SetPessimisticLockCache)`.
        if let (Some(mut lock_ctx), Some(cache)) = (locked, self.ctx.pessimistic_lock_cache()) {
            for (key, value) in lock_ctx.take_values_not_locked() {
                cache.set_pessimistic_lock_cache(key, value);
            }
        }
        Ok(())
    }
}


/// What a statement's AST tells the session before planning: which of Go
/// `ExecStmt.Exec`'s paths runs it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StatementReadShape {
    /// Go `isSelectForUpdate` (`handlePessimisticSelectForUpdate`): a
    /// locking read needs a current statement snapshot in a pessimistic
    /// transaction, even when an older snapshot would find no rows to lock.
    LockingRead,
    /// A statement no lock step runs for, but whose build may lock: Go
    /// `EvalSubqueryFirstRow` runs a subquery's `FOR UPDATE` while a SET, an
    /// EXPLAIN or a PREPARE is built, at the for-update timestamp.
    LockingBuild,
    /// Nothing is claimed.
    #[default]
    Unknown,
    /// An INSERT, UPDATE or DELETE (`handlePessimisticDML`): outside a
    /// transaction it runs in the implicit one `decideTxnMode` makes
    /// optimistic or pessimistic.
    Write,
}

/// Whether a locking clause stands anywhere in a statement: its own, a set
/// operation's terms', a CTE's or a subquery's.
#[must_use]
pub fn has_lock_clause(stmt: &tidb_ast::Stmt) -> bool {
    struct Finder(bool);
    impl tidb_ast::VisitorRef for Finder {
        fn enter(&mut self, node: &dyn std::any::Any) -> bool {
            self.0 = self.0 || node.is::<tidb_ast::SelectLock>();
            self.0
        }
        fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
            true
        }
    }
    let mut finder = Finder(false);
    tidb_ast::Visitable::accept_ref(stmt, &mut finder);
    finder.0
}

/// The shape of a query with or without a locking clause. Go
/// `buildSelectLock` reads what is below it at the for-update timestamp
/// whatever the clause: also a `FOR SHARE` accepted as a noop and a SKIP
/// LOCKED, which lock nothing.
#[must_use]
pub const fn query_shape(has_lock_clause: bool) -> StatementReadShape {
    if has_lock_clause {
        StatementReadShape::LockingRead
    } else {
        StatementReadShape::Unknown
    }
}

/// The [`StatementReadShape`] of `stmt`, an `EXPLAIN ANALYZE` answering with
/// the statement it runs (Go `handleNoDelay` runs
/// `getAnalyzeExecToExecutedNoDelay`'s executor as the statement's own).
#[must_use]
pub fn statement_read_shape(stmt: &tidb_ast::Stmt) -> StatementReadShape {
    match stmt {
        tidb_ast::Stmt::Dml(dml)
            if matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
            ) =>
        {
            StatementReadShape::Write
        }
        tidb_ast::Stmt::Query(_) => query_shape(has_lock_clause(stmt)),
        tidb_ast::Stmt::Admin(admin) => match admin.as_ref() {
            tidb_ast::AdminStmt::Explain(explain) if explain.analyze => explain
                .statement()
                .map_or(StatementReadShape::Unknown, statement_read_shape),
            // Go `executeAdminSetBDRRole` writes in `e.Ctx().Txn(true)`.
            tidb_ast::AdminStmt::SetBdrRole(_) | tidb_ast::AdminStmt::UnsetBdrRole => StatementReadShape::Write,
            _ => build_shape(stmt),
        },
        // The text it prepares is not parsed yet.
        tidb_ast::Stmt::Session(session) if matches!(session.as_ref(), tidb_ast::SessionStmt::Prepare { .. }) => {
            StatementReadShape::LockingBuild
        }
        _ => build_shape(stmt),
    }
}

/// The shape of a statement that is built and not run as a query or a DML.
#[must_use]
pub fn build_shape(stmt: &tidb_ast::Stmt) -> StatementReadShape {
    if has_lock_clause(stmt) {
        StatementReadShape::LockingBuild
    } else {
        StatementReadShape::Unknown
    }
}

#[cfg(test)]
mod statement_read_shape_tests {
    use super::*;

    fn shape(sql: &str) -> StatementReadShape {
        statement_read_shape(&tidb_parser::parse(sql).unwrap())
    }

    #[test]
    fn writes_have_the_write_shape() {
        for sql in [
            "UPDATE t SET v = 1 WHERE k = 'x'",
            "DELETE FROM t WHERE k = 'x'",
            "INSERT INTO t VALUES (1, 2)",
            "REPLACE INTO t VALUES (1, 2)",
            "EXPLAIN ANALYZE UPDATE t SET v = 1",
            "ADMIN SET BDR ROLE PRIMARY",
            "ADMIN UNSET BDR ROLE",
        ] {
            assert_eq!(shape(sql), StatementReadShape::Write, "{sql}");
        }
        assert_eq!(shape("EXPLAIN UPDATE t SET v = 1"), StatementReadShape::Unknown);
    }

    #[test]
    fn a_locking_subquery_of_another_statement_locks_in_its_build() {
        for sql in [
            "SET @v = (SELECT a FROM t FOR UPDATE)",
            "DO (SELECT a FROM t FOR UPDATE)",
            "EXPLAIN SELECT (SELECT a FROM t FOR UPDATE)",
            "PREPARE s FROM @text",
        ] {
            assert_eq!(shape(sql), StatementReadShape::LockingBuild, "{sql}");
        }
        assert_eq!(shape("SET @v = (SELECT a FROM t)"), StatementReadShape::Unknown);
    }

    /// Go `buildSelectLock`: a locking clause anywhere in the query.
    #[test]
    fn a_lock_clause_anywhere_makes_a_locking_read() {
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR SHARE",
            "SELECT * FROM t FOR SHARE SKIP LOCKED",
            "SELECT * FROM t WHERE a IN (SELECT a FROM s FOR UPDATE)",
            "SELECT (SELECT a FROM s LIMIT 1 FOR UPDATE)",
            "SELECT * FROM (SELECT * FROM t FOR UPDATE) x",
            "WITH c AS (SELECT * FROM t FOR UPDATE) SELECT * FROM c",
            "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM s)",
            "EXPLAIN ANALYZE SELECT * FROM t FOR UPDATE",
        ] {
            assert_eq!(shape(sql), StatementReadShape::LockingRead, "{sql}");
        }
        assert_eq!(shape("EXPLAIN SELECT * FROM t FOR UPDATE"), StatementReadShape::LockingBuild);
        assert_eq!(shape("SELECT * FROM t"), StatementReadShape::Unknown);
    }
}


/// One column a handle read answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandleOutputColumn {
    /// One stored table-column offset.
    Stored(usize),
    /// Go's synthetic `_tidb_rowid`, read from the record key.
    ExtraHandle,
    /// The physical record keyspace retained alongside each handle.
    PhysicalTableId,
    /// Go's `ExtraRowChecksumID` column of a fast point plan
    /// (`fillRowChecksum`), computed from the encoded row value.
    RowChecksum,
}

/// Go `rebuildIndexRanges` / `PhysicalTableScan.ResolveCorrelatedColumns`:
/// recomputes a scan's ranges from access conditions over correlated columns
/// each time an Apply reopens it for a new outer row.
pub(crate) type RangeRebuilder =
    std::sync::Arc<dyn Fn() -> Result<Vec<Range>, ExecError> + Send + Sync>;

/// Go `corColInAccess` in the readers' `Open`: the ranges rebuilt over the
/// outer row, and `groupedRanges` with them when the scan groups them.
pub(crate) fn rebuild_ranges(
    rebuild: &RangeRebuilder,
    group_by_col_idxs: &[usize],
    nulls_high_col_idxs: &[usize],
) -> Result<(Vec<Range>, Vec<Vec<Range>>), ExecError> {
    let ranges = rebuild().map_err(|error| ExecError::Internal(format!("{error:?}").into()))?;
    let grouped_ranges = tidb_planner::find_best_task::match_property::group_ranges_by_cols(
        &ranges,
        group_by_col_idxs,
        nulls_high_col_idxs,
    )
    .map_err(|error| ExecError::Internal(error.into()))?;
    Ok((ranges, grouped_ranges))
}

pub(crate) fn calculate_lookup_batch_size_with_cap(
    estimated_rows: Option<f64>,
    initial_batch_size: usize,
    index_paging: bool,
    max_batch_size: usize,
) -> usize {
    let max_batch_size = max_batch_size.max(1);
    let mut batch_size = initial_batch_size.clamp(1, max_batch_size);
    if index_paging {
        return batch_size;
    }
    let estimated_rows = estimated_rows
        .filter(|rows| rows.is_finite() && *rows > 0.0)
        .map_or(0, |rows| rows as usize);
    if estimated_rows >= max_batch_size {
        return max_batch_size;
    }
    while batch_size < estimated_rows {
        batch_size = batch_size.saturating_mul(2);
        if batch_size >= max_batch_size {
            return max_batch_size;
        }
    }
    batch_size
}

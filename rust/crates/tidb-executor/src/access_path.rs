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

//! The narrowed access paths as streaming source executors: Go's
//! `PointGet`/`Batch_Point_Get` and `IndexRangeScan` + row lookup.
//!
//! # Why these are executors and not a `Vec`
//!
//! Each of these paths reads a *subset* of a table rather than all of it, but
//! a subset is not a bound: `WHERE b > 4` over a ten-million-row index is an
//! index range, and materializing it into a `Vec<Vec<Datum>>` to hand to a
//! `MemTableSourceExec` costs the whole relation in decoded form before the
//! first row leaves the source. These executors hold the cursor instead
//! ([`TableCommon::row_cursor_with_context`], [`TableCommon::index_range_cursor`]) and decode one
//! row per pull, so the decoded rows alive at once are one chunk's worth
//! regardless of how many rows the range covers, and a pushed `LIMIT` never
//! decodes or looks up a row past its cap.
//!
//! # How far down the streaming reaches today
//!
//! The executors are fully pull-based, and so is the row decoding above the
//! [`TableStorage`](tidb_kv::storage::TableStorage) seam. Below it, neither
//! backend's `iter` is lazy yet: `MemStorage::iter` copies the range's
//! key/value bytes into a `Vec`, and `ClusterTableStorage::iter` scans the
//! snapshot range and merges the staged buffer into another one. So a scan
//! today holds the range's *packed bytes*, not its decoded rows -- which is
//! the smaller of the two by a wide margin (no per-row `Vec<Datum>`, no
//! per-value allocation), and on the index path the row lookups are avoided
//! outright: a capped scan performs `cap` point reads instead of one per
//! entry in the range.
//!
//! This is the seam, not a workaround: the executors pull one row at a time
//! through `StorageIterator`, so the day a backend's `iter` returns a real
//! lazy cursor (a TiKV region iterator, or a borrowing `MemIterator`) the
//! whole path streams end to end with no change above the seam.
//!
//! # `actRows`
//!
//! Both sources expose a live produced-row counter, which the plan trace
//! reads for the access operator's `actRows`. Without a pushed limit that
//! count is exactly the row count a materializing path would have reported;
//! with one it reports the truncation, as Go's does.

#[allow(unused_imports)]
use crate::RowDecodeContextExt;

use tidb_datatype::Datum;
use tidb_driver_error::ExecError;

use tidb_ranger::types::Range;

/// A locking point read's lock (Go `PointGetExecutor.lock` with its
/// `LockWaitTime`), taken inside `Next`.
#[derive(Clone, Debug)]
pub(crate) struct PointLock {
    /// How long the lock request waits on a held key.
    pub(crate) wait: tidb_kv::transaction::LockWaitTime,
    /// Go `IsPessimisticReadConsistency`: lock only existing keys, after
    /// (batch) or while (`lockKeyIfExists`) reading them; repeatable read
    /// locks every named key before reading it.
    pub(crate) read_committed: bool,
    /// The transaction-state publisher, when the session has one.
    pub(crate) lock_state: Option<tidb_sessionctx::select_lock::LockStateObserver>,
    /// Go `TxnCtx.TemporaryTables`, whose keys `doLockKeys` skips.
    pub(crate) temporary_tables: tidb_tblctx::temporary_table::TemporaryTables,
    /// The session's statement ctx values `newLockCtx` reads.
    pub(crate) kv_context: Option<tidb_kv::StatementKvContextCell>,
}

impl PointLock {
    /// Go `doLockKeys` for a point read, publishing the lock wait around it.
    pub(crate) fn lock(
        &self,
        store: &dyn tidb_kv::storage::TableStorage,
        keys: &[tidb_kv::Key],
        only_if_exists: bool,
    ) -> Result<(), ExecError> {
        // Go `doLockKeys`: "Skip the temporary table keys."
        let keys = tidb_tblctx::temporary_table::filter_temporary_table_keys(&self.temporary_tables, keys);
        if keys.is_empty() {
            return Ok(());
        }
        if let Some(state) = &self.lock_state {
            state.set(true);
        }
        // Go `lockKeyBase`: `newLockCtx`, `InitReturnValues`, read
        // committed's `LockOnlyIfExists`, then `doLockKeys`.
        let locked = store
            .stmt_for_update_ts()
            .and_then(|for_update_ts| {
                let mut lock_ctx =
                    crate::select_lock::new_lock_ctx(for_update_ts, self.kv_context.as_ref(), self.wait, false);
                lock_ctx.init_return_values(keys.len());
                lock_ctx.lock_only_if_exists = only_if_exists;
                store.lock_keys(&mut lock_ctx, &keys)
            })
            .map_err(tidb_table::tables::KvTableError::from);
        if let Some(state) = &self.lock_state {
            state.set(false);
        }
        locked.map_err(ExecError::from)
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
    /// Nothing is claimed.
    #[default]
    Unknown,
    /// An INSERT, UPDATE or DELETE (`handlePessimisticDML`): outside a
    /// transaction it runs in the implicit one `decideTxnMode` makes
    /// optimistic or pessimistic.
    Write,
}

/// The locking clauses anywhere in a statement: its own, a set operation's
/// terms', a CTE's or a subquery's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockClauses {
    /// A `FOR UPDATE`.
    pub for_update: bool,
    /// A `FOR SHARE` / `LOCK IN SHARE MODE`.
    pub for_share: bool,
}

impl tidb_ast::VisitorRef for LockClauses {
    fn enter(&mut self, node: &dyn std::any::Any) -> bool {
        if let Some(lock) = node.downcast_ref::<tidb_ast::SelectLock>() {
            match lock.kind {
                tidb_ast::LockKind::Update => self.for_update = true,
                tidb_ast::LockKind::Share => self.for_share = true,
            }
        }
        false
    }

    fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
        true
    }
}

impl LockClauses {
    /// The clauses `stmt` has.
    #[must_use]
    pub fn of(stmt: &tidb_ast::Stmt) -> Self {
        let mut found = Self::default();
        tidb_ast::Visitable::accept_ref(stmt, &mut found);
        found
    }

    /// Whether the statement has any.
    #[must_use]
    pub const fn any(self) -> bool {
        self.for_update || self.for_share
    }

    /// The shape of a query with these clauses: Go
    /// `ExecStmt.isSelectForUpdate` is `b.hasLock`, set by a `buildSelectLock`
    /// anywhere in the tree. A `FOR SHARE` locks under
    /// `tidb_enable_shared_lock_promotion`.
    #[must_use]
    pub const fn query_shape(self, shared_lock_promotion: bool) -> StatementReadShape {
        if self.for_update || (self.for_share && shared_lock_promotion) {
            StatementReadShape::LockingRead
        } else {
            StatementReadShape::Unknown
        }
    }
}

/// The [`StatementReadShape`] of `stmt`, an `EXPLAIN ANALYZE` answering with
/// the statement it runs (Go `handleNoDelay` runs
/// `getAnalyzeExecToExecutedNoDelay`'s executor as the statement's own).
#[must_use]
pub fn statement_read_shape(stmt: &tidb_ast::Stmt, shared_lock_promotion: bool) -> StatementReadShape {
    match stmt {
        tidb_ast::Stmt::Dml(dml)
            if matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
            ) =>
        {
            StatementReadShape::Write
        }
        tidb_ast::Stmt::Query(_) => LockClauses::of(stmt).query_shape(shared_lock_promotion),
        tidb_ast::Stmt::Admin(admin) => match admin.as_ref() {
            tidb_ast::AdminStmt::Explain(explain) if explain.analyze => explain
                .statement()
                .map_or(StatementReadShape::Unknown, |inner| statement_read_shape(inner, shared_lock_promotion)),
            _ => StatementReadShape::Unknown,
        },
        _ => StatementReadShape::Unknown,
    }
}

#[cfg(test)]
mod statement_read_shape_tests {
    use super::*;

    fn shape(sql: &str) -> StatementReadShape {
        statement_read_shape(&tidb_parser::parse(sql).unwrap(), false)
    }

    #[test]
    fn writes_have_the_write_shape() {
        for sql in [
            "UPDATE t SET v = 1 WHERE k = 'x'",
            "DELETE FROM t WHERE k = 'x'",
            "INSERT INTO t VALUES (1, 2)",
            "REPLACE INTO t VALUES (1, 2)",
            "EXPLAIN ANALYZE UPDATE t SET v = 1",
        ] {
            assert_eq!(shape(sql), StatementReadShape::Write, "{sql}");
        }
        assert_eq!(shape("EXPLAIN UPDATE t SET v = 1"), StatementReadShape::Unknown);
    }

    /// Go `b.hasLock`: a locking clause anywhere in the query.
    #[test]
    fn a_lock_clause_anywhere_makes_a_locking_read() {
        for sql in [
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t WHERE a IN (SELECT a FROM s FOR UPDATE)",
            "SELECT (SELECT a FROM s LIMIT 1 FOR UPDATE)",
            "SELECT * FROM (SELECT * FROM t FOR UPDATE) x",
            "WITH c AS (SELECT * FROM t FOR UPDATE) SELECT * FROM c",
            "(SELECT a FROM t FOR UPDATE) UNION (SELECT a FROM s)",
            "EXPLAIN ANALYZE SELECT * FROM t FOR UPDATE",
        ] {
            assert_eq!(shape(sql), StatementReadShape::LockingRead, "{sql}");
        }
        for sql in ["SELECT * FROM t", "SELECT * FROM t FOR SHARE", "EXPLAIN SELECT * FROM t FOR UPDATE"] {
            assert_eq!(shape(sql), StatementReadShape::Unknown, "{sql}");
        }
        let share = tidb_parser::parse("SELECT * FROM (SELECT * FROM t FOR SHARE) x").unwrap();
        assert_eq!(statement_read_shape(&share, true), StatementReadShape::LockingRead);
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

/// One object-key component of an index-join probe.
///
/// Go's ranger can combine `eq(inner_col, outer_col)` with constant access
/// conditions on earlier key columns. `Dynamic` indexes the join-key tuple
/// supplied by `JoinExec`; `Constant` is copied into every probe.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LookupProbePart {
    Dynamic(usize),
    Constant(Datum),
    // Values at this column in each ranger template. Alternative columns
    // share the same ordinal, preserving correlated static range tuples.
    Alternatives(Vec<Datum>),
}

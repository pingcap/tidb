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

//! Go's `SelectLockExec`. The executor extracts record keys from its output
//! rows and, once its child is drained, locks them (`doLockKeys`) when the
//! statement's storage locks inside execution; a tier that does not (the
//! in-process store) has the session take the published keys at its lock step.
//! The session owns the replay after a lock failure either way.

use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_chunk::{chunk::Chunk, row::Row};
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;
use tidb_kv::transaction::LockWaitTime;

use crate::{ExecError, Executor};
use tidb_sessionctx::select_lock::*;

/// Go `newLockCtx(sctx, lockWaitTime, numKeys, inSharedMode)`
/// (`executor/select.go:339`): the statement's for-update timestamp
/// (`GetTxnManager(sctx).GetStmtForUpdateTS()`, which the caller resolves),
/// and from the session the lock wait's start (`StmtCtx.GetLockWaitStartTime`,
/// kept across the statement's retries), the kill signal, the transaction's
/// lock expiry, a SELECT's `max_execution_time` deadline, the resource group
/// tagger and the deadlock history hook. `InitCheckExistence` is the
/// transaction's, which holds the statement's assertion level
/// (`TikvTxn::lock_keys_in_statement`).
#[must_use]
pub fn new_lock_ctx(
    for_update_ts: u64,
    kv_context: Option<&tidb_kv::StatementKvContextCell>,
    lock_wait: LockWaitTime,
    in_shared_mode: bool,
) -> tidb_kv::LockCtx {
    // Go `StmtCtx.GetLockWaitStartTime()`; a lock with no statement context
    // starts waiting now.
    let wait_start = kv_context.map_or_else(std::time::SystemTime::now, tidb_kv::StatementKvContextCell::lock_wait_start_time);
    let mut lock_ctx = tidb_kv::LockCtx::new(for_update_ts, lock_wait.lock_wait_time(), wait_start);
    lock_ctx.in_share_mode = in_shared_mode;
    // The statement's values are read in place, not copied per lock.
    let mut fill = |kv: &tidb_kv::StatementKvContext| {
        // A named keyspace must follow the lock even if its callback runs on another worker.
        thread_local! {
            static ON_DEADLOCK: tikv_client::kv::DeadlockHandler =
                Arc::new(|detail| tidb_deadlockhistory::recording::record_deadlock("", detail));
        }
        lock_ctx.on_deadlock = Some(if kv.keyspace_name.is_empty() {
            ON_DEADLOCK.with(Arc::clone)
        } else {
            let keyspace = kv.keyspace_name.clone();
            Arc::new(move |detail: &tikv_client::DeadlockError| {
                tidb_deadlockhistory::recording::record_deadlock(&keyspace, detail);
            })
        });
        lock_ctx.killed = kv.killed.clone();
        lock_ctx.lock_expired = kv.lock_expired.clone();
        lock_ctx.allow_shared_lock_upgrade = kv.allow_shared_lock_upgrade;
        lock_ctx.max_execution_deadline = kv.max_execution_deadline;
        if let Some(tagger) = kv.pessimistic_lock_resource_group_tagger.clone() {
            lock_ctx.resource_group_tagger = Some(Arc::new(
                move |request: &tikv_client::proto::kvrpcpb::PessimisticLockRequest| {
                    request
                        .mutations
                        .first()
                        .map_or_else(Vec::new, |mutation| tagger.pessimistic_lock_tag(&mutation.key))
                },
            ));
        }
    };
    match kv_context {
        Some(cell) => cell.with(&mut fill),
        None => fill(&tidb_kv::StatementKvContext::default()),
    }
    lock_ctx
}

/// A physical plan's record-key expression over a selected row. Each joined
/// base table supplies one expression. `None` denotes a null-extended input
/// without a physical row, not an unknown or pruned handle.
pub type SelectedRecordKey = Box<dyn Fn(Row<'_>) -> Result<Option<Vec<u8>>, ExecError> + Send>;

/// Go `SelectLockExec.Next`'s lock step: `UpdateDeltaForTableID` for every
/// locked table, then `doLockKeys` over the statement's transaction.
pub struct StatementLocker {
    /// The statement's snapshot, which owns the transaction the keys lock
    /// in.
    store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
    /// The logical table ids of Go's `tblID2Handle`, temporary tables removed.
    table_ids: Vec<i64>,
    ctx: crate::StmtContext,
    lock_state: Option<LockStateObserver>,
}

impl StatementLocker {
    /// A locker over the statement's `store` for the tables `table_ids`.
    pub(crate) fn new(
        store: std::sync::Arc<dyn tidb_kv::storage::TableStorage>,
        table_ids: Vec<i64>,
        ctx: crate::StmtContext,
        lock_state: Option<LockStateObserver>,
    ) -> Self {
        Self {
            store,
            table_ids,
            ctx,
            lock_state,
        }
    }

    fn lock(&mut self, keys: &BTreeSet<Vec<u8>>, wait: LockWaitTime) -> Result<(), ExecError> {
        for table_id in &self.table_ids {
            self.ctx.update_delta_for_table(*table_id, 0, 0);
        }
        // Go `doLockKeys`: "Skip the temporary table keys."
        let keys = tidb_tblctx::temporary_table::filter_temporary_table_keys(
            self.ctx.txn_temporary_tables(),
            keys.iter().collect::<Vec<_>>(),
        );
        if keys.is_empty() {
            return Ok(());
        }
        let keys: Vec<tidb_kv::Key> = keys
            .into_iter()
            .map(|key| tidb_kv::Key::from_bytes(key.clone()))
            .collect();
        if let Some(state) = &self.lock_state {
            state.set(true);
        }
        let locked = self
            .store
            .stmt_for_update_ts()
            .and_then(|for_update_ts| {
                let kv_context = self.ctx.statement_kv_context();
                let mut lock_ctx = new_lock_ctx(for_update_ts, kv_context.as_ref(), wait, false);
                self.store.lock_keys(&mut lock_ctx, &keys)
            })
            .map_err(tidb_table::tables::KvTableError::from);
        if let Some(state) = &self.lock_state {
            state.set(false);
        }
        locked.map_err(ExecError::from)
    }
}

/// Passes rows through unchanged and collects their physical record keys.
/// Like Go's SelectLockExec, it acts on them only after draining its child:
/// it locks them in that `Next` when the statement's storage locks inside
/// execution, and otherwise publishes them for the containing session, which
/// must acquire them before exposing query results.
pub struct SelectLockExec {
    child: Box<dyn Executor>,
    expressions: Vec<SelectedRecordKey>,
    selected: SelectedLockKeys,
    pending: BTreeSet<Vec<u8>>,
    wait: LockWaitTime,
    locker: Option<StatementLocker>,
}

impl SelectLockExec {
    /// Wraps the plan at Go's SelectLock position; filters, sorting and LIMIT
    /// placement are planner responsibilities, not storage-read heuristics.
    pub fn new(
        child: Box<dyn Executor>,
        expressions: Vec<SelectedRecordKey>,
        selected: SelectedLockKeys,
    ) -> Self {
        let wait = selected.default_wait();
        Self {
            child,
            expressions,
            selected,
            pending: BTreeSet::new(),
            wait,
            locker: None,
        }
    }

    /// The physical lock's NOWAIT/WAIT policy, resolved by executorBuilder.
    pub fn with_wait(mut self, wait: LockWaitTime) -> Self {
        self.wait = wait;
        self
    }

    /// Locks inside `Next` (Go `doLockKeys`) instead of publishing the keys.
    pub(crate) fn with_locker(mut self, locker: StatementLocker) -> Self {
        self.locker = Some(locker);
        self
    }
}

impl Executor for SelectLockExec {
    fn open(&mut self) -> Result<(), ExecError> {
        self.pending.clear();
        self.child.open()
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        self.child.next(req)?;
        if req.num_rows() == 0 {
            let keys = std::mem::take(&mut self.pending);
            match &mut self.locker {
                Some(locker) => locker.lock(&keys, self.wait)?,
                None => self.selected.extend(keys, self.wait),
            }
        } else {
            for index in 0..req.num_rows() {
                for expression in &self.expressions {
                    if let Some(key) = expression(req.get_row(index))? {
                        self.pending.insert(key);
                    }
                }
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.pending.clear();
        self.child.close()
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }
    fn ret_field_types(&self) -> &[FieldType] {
        self.child.ret_field_types()
    }
    fn init_cap(&self) -> usize {
        self.child.init_cap()
    }
    fn max_chunk_size(&self) -> usize {
        self.child.max_chunk_size()
    }
    fn new_chunk(&self) -> Chunk {
        self.child.new_chunk()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExecutorMeta, LimitExec};

    /// Go master `TestNewLockCtxPropagatesSharedLockUpgrade` (94eb995357f).
    /// Go `StatementContext.GetLockWaitStartTime` is atomic: a UNION's
    /// lockers build their lock contexts while their siblings read the
    /// statement's KV context, so building one writes nothing of it, and all
    /// share the first caller's start.
    #[test]
    fn a_lock_ctx_built_beside_a_sibling_reader_shares_the_first_start() {
        let cell = tidb_kv::StatementKvContextCell::default();
        let (first, second) = cell.with(|_| {
            let first = new_lock_ctx(1, Some(&cell), tidb_kv::transaction::LockWaitTime::default(), false);
            let second = new_lock_ctx(1, Some(&cell), tidb_kv::transaction::LockWaitTime::default(), false);
            (first, second)
        });
        assert!(first.wait_start_time.is_some());
        assert_eq!(first.wait_start_time, second.wait_start_time);
    }

    #[test]
    fn new_lock_ctx_propagates_shared_lock_upgrade() {
        let cell = tidb_kv::StatementKvContextCell::default();
        cell.publish(tidb_kv::StatementKvContext {
            allow_shared_lock_upgrade: true,
            ..tidb_kv::StatementKvContext::default()
        });
        let lock_ctx = new_lock_ctx(9527, Some(&cell), tidb_kv::transaction::LockWaitTime::default(), true);
        assert!(lock_ctx.in_share_mode);
        assert!(lock_ctx.allow_shared_lock_upgrade);
        assert_eq!(lock_ctx.for_update_ts, 9527);
        let lock_ctx = new_lock_ctx(1, None, tidb_kv::transaction::LockWaitTime::default(), false);
        assert!(!lock_ctx.allow_shared_lock_upgrade);
    }
    use tidb_datatype::FieldTypeCode;
    use tidb_expr::column::Column;

    struct Source {
        meta: ExecutorMeta,
        emitted: bool,
    }

    impl Executor for Source {
        fn open(&mut self) -> Result<(), ExecError> {
            self.emitted = false;
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            if !self.emitted {
                for id in [1, 2, 2, 3] {
                    req.append_int64(0, id);
                }
                self.emitted = true;
            }
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    fn source() -> Box<dyn Executor> {
        let schema = Schema::new(vec![Column::new(
            1,
            FieldType::new(FieldTypeCode::LongLong),
        )]);
        Box::new(Source {
            meta: ExecutorMeta::new(schema, 1, 4, 4),
            emitted: false,
        })
    }

    fn key(row: Row<'_>) -> Result<Option<Vec<u8>>, ExecError> {
        Ok(Some(row.get_int64(0).to_be_bytes().to_vec()))
    }

    #[test]
    fn collects_only_limit_output_and_publishes_at_eof() {
        let child = source();
        let meta = ExecutorMeta::new(child.schema().clone(), 2, 4, 4);
        let child = Box::new(LimitExec::new(meta, 1, 2, child));
        let selected = SelectedLockKeys::default();
        let mut exec = SelectLockExec::new(child, vec![Box::new(key)], selected.clone());
        let mut chunk = exec.new_chunk();
        exec.open().unwrap();
        exec.next(&mut chunk).unwrap();
        assert_eq!(chunk.num_rows(), 2);
        assert_eq!(chunk.get_row(0).get_int64(0), 2);
        assert!(
            selected.take().is_empty(),
            "incomplete results cannot authorize locking"
        );
        exec.next(&mut chunk).unwrap();
        assert_eq!(selected.take(), vec![2_i64.to_be_bytes().to_vec()]);
        exec.close().unwrap();
        assert!(selected.take().is_empty());
    }

    #[test]
    fn failure_does_not_publish_a_partial_lock_set() {
        let selected = SelectedLockKeys::default();
        let expression: SelectedRecordKey = Box::new(|row| {
            if row.get_int64(0) == 2 {
                return Err(ExecError::internal("missing handle"));
            }
            key(row)
        });
        let mut exec = SelectLockExec::new(source(), vec![expression], selected.clone());
        let mut chunk = exec.new_chunk();
        exec.open().unwrap();
        assert!(exec.next(&mut chunk).is_err());
        exec.close().unwrap();
        assert!(selected.take().is_empty());
    }

    #[test]
    fn joined_identities_skip_absent_rows_and_replay_without_old_keys() {
        let selected = SelectedLockKeys::default();
        let right: SelectedRecordKey = Box::new(|row| {
            // This fixture's row 1 has no matching right-side record.
            if row.get_int64(0) == 1 {
                return Ok(None);
            }
            Ok(Some((100 + row.get_int64(0)).to_be_bytes().to_vec()))
        });
        let mut exec = SelectLockExec::new(source(), vec![Box::new(key), right], selected.clone());
        let mut chunk = exec.new_chunk();
        for _ in 0..2 {
            exec.open().unwrap();
            loop {
                exec.next(&mut chunk).unwrap();
                if chunk.num_rows() == 0 {
                    break;
                }
            }
            assert_eq!(
                selected.take(),
                [1_i64, 2, 3, 102, 103]
                    .map(|id| id.to_be_bytes().to_vec())
                    .to_vec()
            );
            exec.close().unwrap();
            assert!(selected.take().is_empty());
        }
    }
}

/// Go `checkMaxExecutionTimeExceeded` (`executor/select.go`, b82bed1eca2):
/// once the statement's deadline (`getMaxExecutionDeadline`: the process
/// info's start before `Compile` plus `max_execution_time`) has passed, a
/// pending kill answers first, then `ErrMaxExecTimeExceeded`.
pub(crate) fn check_max_execution_time_exceeded(ctx: &crate::StmtContext) -> Result<(), crate::DriverError> {
    let Some(deadline) = ctx
        .statement_kv_context()
        .and_then(|cell| cell.get().max_execution_deadline)
    else {
        return Ok(());
    };
    if std::time::SystemTime::now() < deadline {
        return Ok(());
    }
    let memory = ctx.statement_memory();
    let killer = memory.sql_killer();
    if killer.get_kill_signal() != tidb_sqlkiller::KillSignal::UnspecifiedKillSignal {
        if let Some(error) = killer.handle_signal() {
            return Err(crate::DriverError::from(error));
        }
    }
    Err(crate::DriverError::from(
        tidb_exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED.gen_with_stack_by_args(&[]),
    ))
}

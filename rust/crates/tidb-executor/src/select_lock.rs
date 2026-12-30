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
//! rows and, once its child is drained, locks them (`doLockKeys`). The session
//! owns the replay after a lock failure.

use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_chunk::{chunk::Chunk, row::Row};
use tidb_datatype::FieldType;
use tidb_expr::schema::Schema;
use tidb_kv::transaction::LockWaitTime;

use crate::{ExecError, Executor, StatementClass};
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
        lock_ctx.resource_group_tagger =
            kv.pessimistic_lock_resource_group_tagger.as_ref().map(|tagger| tagger.for_locks());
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

/// Go `SelectLockExec.Next`'s lock step: the statement's deadline,
/// `UpdateDeltaForTableID` for every locked table, then `doLockKeys` over the
/// statement's transaction.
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
        check_max_execution_time_exceeded(&self.ctx)?;
        for table_id in &self.table_ids {
            self.ctx.update_delta_for_table(*table_id, 0, 0);
        }
        let keys = keys.iter().map(|key| tidb_kv::Key::from_bytes(key.clone())).collect::<Vec<_>>();
        do_lock_keys(&self.ctx, self.store.as_ref(), self.lock_state.as_ref(), &keys, wait, |_, _| {}).map(drop)
    }
}

/// Go `doLockKeys`: locks `keys`, the temporary tables' ones left out, in the
/// statement's transaction, publishing the lock wait around the request.
/// `options` completes Go's `newLockCtx` for the number of keys locked; the
/// answer is that `lockCtx`, when there were any.
pub(crate) fn do_lock_keys(
    ctx: &crate::StmtContext,
    store: &dyn tidb_kv::storage::TableStorage,
    lock_state: Option<&LockStateObserver>,
    keys: &[tidb_kv::Key],
    wait: LockWaitTime,
    options: impl FnOnce(&mut tidb_kv::LockCtx, usize),
) -> Result<Option<tidb_kv::LockCtx>, ExecError> {
    if !matches!(ctx.statement_class(), StatementClass::Update | StatementClass::Delete) {
        ctx.set_for_update();
    }
    // "Skip the temporary table keys."
    let keys = tidb_tblctx::temporary_table::filter_temporary_table_keys(ctx.txn_temporary_tables(), keys);
    if keys.is_empty() {
        return Ok(None);
    }
    if let Some(state) = lock_state {
        state.set(true);
    }
    let locked = store
        .stmt_for_update_ts()
        .and_then(|for_update_ts| {
            let kv_context = ctx.statement_kv_context();
            let mut lock_ctx = new_lock_ctx(for_update_ts, kv_context.as_ref(), wait, false);
            options(&mut lock_ctx, keys.len());
            store.lock_keys(&mut lock_ctx, &keys)?;
            Ok(Some(lock_ctx))
        })
        .map_err(tidb_table::tables::KvTableError::from);
    if let Some(state) = lock_state {
        state.set(false);
    }
    locked.map_err(ExecError::from)
}

/// Go `SelectLockExec`: passes rows through unchanged, collects their
/// physical record keys, and locks them once its child is drained.
pub struct SelectLockExec {
    child: Box<dyn Executor>,
    expressions: Vec<SelectedRecordKey>,
    pending: BTreeSet<Vec<u8>>,
    wait: LockWaitTime,
    locker: StatementLocker,
}

impl SelectLockExec {
    /// Wraps the plan at Go's SelectLock position; filters, sorting and LIMIT
    /// placement are planner responsibilities, not storage-read heuristics.
    /// `wait` is the physical lock's NOWAIT/WAIT policy, resolved by
    /// executorBuilder.
    pub fn new(
        child: Box<dyn Executor>,
        expressions: Vec<SelectedRecordKey>,
        wait: LockWaitTime,
        locker: StatementLocker,
    ) -> Self {
        Self {
            child,
            expressions,
            pending: BTreeSet::new(),
            wait,
            locker,
        }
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
            self.locker.lock(&std::mem::take(&mut self.pending), self.wait)?;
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
    use tidb_kv::storage::{StorageError, StorageIterator, TableStorage};
    use tidb_kv::Key;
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

    /// A transaction that records the keys it is asked to lock.
    #[derive(Clone, Debug, Default)]
    struct Locked(Arc<std::sync::Mutex<Vec<Vec<u8>>>>);

    impl Locked {
        fn take(&self) -> Vec<Vec<u8>> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
        fn locker(&self) -> StatementLocker {
            StatementLocker::new(Arc::new(self.clone()), Vec::new(), crate::StmtContext::default(), None)
        }
    }

    impl TableStorage for Locked {
        fn get(&self, _: &Key) -> Result<Vec<u8>, StorageError> {
            unreachable!("only locks")
        }
        fn set(&self, _: Key, _: Vec<u8>) -> Result<(), StorageError> {
            unreachable!("only locks")
        }
        fn delete(&self, _: Key) -> Result<(), StorageError> {
            unreachable!("only locks")
        }
        fn iter(&self, _: Option<&Key>, _: Option<&Key>) -> Result<Box<dyn StorageIterator>, StorageError> {
            unreachable!("only locks")
        }
        fn key_count(&self) -> usize {
            unreachable!("only locks")
        }
        fn clear(&self) {
            unreachable!("only locks")
        }
        fn clone_box(&self) -> Box<dyn TableStorage> {
            Box::new(self.clone())
        }
        fn lock_keys(
            &self,
            _lock_ctx: &mut tidb_kv::LockCtx,
            keys: &[Key],
        ) -> Result<(), StorageError> {
            self.0.lock().unwrap().extend(keys.iter().map(|key| key.as_bytes().to_vec()));
            Ok(())
        }
    }

    #[test]
    fn collects_only_limit_output_and_locks_at_eof() {
        let child = source();
        let meta = ExecutorMeta::new(child.schema().clone(), 2, 4, 4);
        let child = Box::new(LimitExec::new(meta, 1, 2, child));
        let selected = Locked::default();
        let mut exec = SelectLockExec::new(child, vec![Box::new(key)], LockWaitTime::default(), selected.locker());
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
    fn failure_does_not_lock_a_partial_set() {
        let selected = Locked::default();
        let expression: SelectedRecordKey = Box::new(|row| {
            if row.get_int64(0) == 2 {
                return Err(ExecError::internal("missing handle"));
            }
            key(row)
        });
        let mut exec = SelectLockExec::new(source(), vec![expression], LockWaitTime::default(), selected.locker());
        let mut chunk = exec.new_chunk();
        exec.open().unwrap();
        assert!(exec.next(&mut chunk).is_err());
        exec.close().unwrap();
        assert!(selected.take().is_empty());
    }

    #[test]
    fn joined_identities_skip_absent_rows_and_replay_without_old_keys() {
        let selected = Locked::default();
        let right: SelectedRecordKey = Box::new(|row| {
            // This fixture's row 1 has no matching right-side record.
            if row.get_int64(0) == 1 {
                return Ok(None);
            }
            Ok(Some((100 + row.get_int64(0)).to_be_bytes().to_vec()))
        });
        let mut exec = SelectLockExec::new(source(), vec![Box::new(key), right], LockWaitTime::default(), selected.locker());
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

/// Go `getMaxExecutionDeadline` of the process info `ExecStmt.Exec` has just
/// set: the statement's start plus its `getMaxExecutionTime`.
pub(crate) fn set_max_execution_deadline(ctx: &crate::StmtContext) {
    let max_execution_time = ctx.get_max_execution_time();
    let Some(cell) = ctx.statement_kv_context().filter(|_| max_execution_time > 0) else {
        return;
    };
    cell.update(|kv| {
        kv.max_execution_deadline = kv.process_start.map(|start| {
            std::time::SystemTime::now() - start.elapsed() + std::time::Duration::from_millis(max_execution_time)
        });
    });
}

/// Go `checkMaxExecutionTimeExceeded` (`executor/select.go`, b82bed1eca2):
/// once the statement's deadline (`getMaxExecutionDeadline`: the process
/// info's start before `Compile` plus `max_execution_time`) has passed, a
/// pending kill answers first, then `ErrMaxExecTimeExceeded`.
pub(crate) fn check_max_execution_time_exceeded(ctx: &crate::StmtContext) -> Result<(), ExecError> {
    let Some(deadline) = ctx
        .statement_kv_context()
        .and_then(|cell| cell.with(|kv| kv.max_execution_deadline))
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
            return Err(ExecError::from(error));
        }
    }
    Err(ExecError::from(
        tidb_exeerrors::ERR_MAX_EXEC_TIME_EXCEEDED.gen_with_stack_by_args(&[]),
    ))
}

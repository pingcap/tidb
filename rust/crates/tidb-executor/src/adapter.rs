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

//! Statement-summary admission from Go `pkg/executor/adapter.go`.
//!
//! The live session completion producer in `tidb-session::observation` uses
//! this policy before publishing to `tidb-stmtsummary`. Detailed statement
//! measurements and slow-log rule evaluation remain separate obligations.

pub(crate) mod exec_stmt;
use tidb_planner_core_base::PlanTree;
mod result_fields;
pub use result_fields::*;

/// Go `TelemetryInfo`, `PartitionTelemetryInfo` and
/// `AccountLockTelemetryInfo`, carried on the statement context.
pub use tidb_sessionctx::telemetry_info::{AccountLockTelemetryInfo, PartitionTelemetryInfo, TelemetryInfo};

/// The statement kinds `SummaryStmt` special-cases.
///
/// Go: `pkg/executor/adapter.go:2204, 2217`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryStmtKind {
    /// Go: `*ast.PrepareStmt` — skipped; `EXECUTE` is recorded instead.
    Prepare,
    /// Go: `*ast.CommitStmt` — recorded, but only when a previous statement
    /// digest exists to attribute it to.
    Commit,
    /// Any other statement.
    Other,
}

/// Everything `SummaryStmt` consults before recording.
///
/// Go: `pkg/executor/adapter.go:2189-2225`.
#[derive(Clone, Debug)]
pub struct SummaryGate<'a> {
    /// Go: `sessVars.InRestrictedSQL`.
    pub in_restricted_sql: bool,
    /// Go: `sessVars.User.Username`, empty when `sessVars.User == nil`.
    pub user_name: &'a str,
    /// Go: `sessVars.InExplainExplore`.
    pub in_explain_explore: bool,
    /// Go: `stmtsummaryv2.Enabled()`.
    pub summary_enabled: bool,
    /// Go: `stmtsummaryv2.EnabledInternal()`.
    pub summary_internal_enabled: bool,
    /// The statement's kind.
    pub stmt_kind: SummaryStmtKind,
    /// Go: `sessVars.GetPrevStmtDigest()`.
    pub prev_stmt_digest: &'a str,
}

/// What `SummaryStmt` does for a given gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SummaryAction<'a> {
    /// Go: summary disabled for this statement — `SetPrevStmtDigest("")` then
    /// return. Note this is the *only* skip path that clears the digest.
    ClearPrevDigestAndSkip,
    /// Go: `*ast.PrepareStmt` returns without touching the previous digest.
    SkipPrepare,
    /// Go: a `COMMIT` seen before any digest was recorded is ignored, again
    /// without touching the previous digest.
    SkipCommitWithoutPrevDigest,
    /// Go: the statement is recorded via `stmtsummaryv2.Add`, and the previous
    /// statement digest is replaced by this statement's digest.
    Record {
        /// Go's `isInternalSQL`, stored on `StmtExecInfo.IsInternal`.
        is_internal: bool,
        /// Go: the previous statement digest a `COMMIT` is attributed to;
        /// `None` for every other statement kind.
        attributed_prev_digest: Option<&'a str>,
    },
}

/// Whether a statement counts as internal for statement-summary purposes.
///
/// Go: `pkg/executor/adapter.go:2198`. A statement with no user name counts as
/// internal just like restricted SQL, but `EXPLAIN EXPLORE` forces it back to
/// user-visible so its inner statements land in the summary.
#[must_use]
pub fn is_internal_sql(in_restricted_sql: bool, user_name: &str, in_explain_explore: bool) -> bool {
    (in_restricted_sql || user_name.is_empty()) && !in_explain_explore
}

/// Decides whether `SummaryStmt` records this statement.
///
/// Go: `ExecStmt.SummaryStmt` at `pkg/executor/adapter.go:2189`.
#[must_use]
pub fn decide_summary_stmt<'a>(gate: &SummaryGate<'a>) -> SummaryAction<'a> {
    let is_internal = is_internal_sql(
        gate.in_restricted_sql,
        &gate.user_name,
        gate.in_explain_explore,
    );
    if !gate.summary_enabled || (is_internal && !gate.summary_internal_enabled) {
        return SummaryAction::ClearPrevDigestAndSkip;
    }
    if gate.stmt_kind == SummaryStmtKind::Prepare {
        return SummaryAction::SkipPrepare;
    }
    let attributed_prev_digest = if gate.stmt_kind == SummaryStmtKind::Commit {
        if gate.prev_stmt_digest.is_empty() {
            return SummaryAction::SkipCommitWithoutPrevDigest;
        }
        Some(gate.prev_stmt_digest)
    } else {
        None
    };
    SummaryAction::Record {
        is_internal,
        attributed_prev_digest,
    }
}

// boundary: the `StmtExecInfo` population (`pkg/executor/adapter.go:2258-2302`)
// reads ~30 session/stmt-context fields (`stmtCtx.SQLDigest`,
// `stmtCtx.CopTasksSummary`, `sessVars.MemTracker`, `GetPlanDigest`,
// `keyspace.GetKeyspaceNameBySettings`, `calculateStatementTotalRUV2`, ...).
// The summary sink lives in `tidb-stmtsummary`. The live `tidb-session`
// completion producer reuses `decide_summary_stmt`; detailed plan/RPC/phase
// measurements remain explicit integration obligations, not package acceptance.

/// Go `subqueryKeyCounter`: collects coprocessor scan deltas while the
/// optimizer evaluates scalar subqueries. The final plan and its runaway
/// policy aren't available yet. `StmtCtx.KeysRead` would also charge cache
/// hits that scanned no keys.
#[derive(Default)]
pub(crate) struct SubqueryKeyCounter {
    keys: std::sync::atomic::AtomicI64,
}

impl tidb_kv::RunawayChecker for SubqueryKeyCounter {
    fn before_executor(&self) -> Result<String, tidb_terror::TerrorError> {
        Ok(String::new())
    }

    fn before_cop_request(&self, _: &mut tidb_proto::kvrpcpb::Context) -> Result<(), tidb_terror::TerrorError> {
        Ok(())
    }

    fn check_thresholds(
        &self,
        _: Option<&tikv_client::RuDetails>,
        keys: i64,
        _: Option<&str>,
    ) -> Option<tidb_terror::TerrorError> {
        self.keys.fetch_add(keys, std::sync::atomic::Ordering::SeqCst);
        None
    }

    fn reset_total_processed_keys(&self) {}

    fn check_action(&self) -> tidb_proto::resource_manager::RunawayAction {
        tidb_proto::resource_manager::RunawayAction::NoneAction
    }

    fn check_rule_kill_action(&self) -> (String, bool) {
        (String::new(), false)
    }

    fn processed_keys(&self) -> Option<i64> {
        Some(self.keys.load(std::sync::atomic::Ordering::SeqCst))
    }
}

/// Go `supportsWriteRunaway`: whether the runaway checker of the write
/// `physical` guards its commit too. Only a buffered autocommit INSERT,
/// UPDATE or DELETE of a client commits once, after its executors ran.
pub(crate) fn supports_write_runaway(
    ctx: &crate::StmtContext,
    physical: &tidb_planner_core_operator_physicalop::PhysicalPlan,
    is: &tidb_infoschema::SessionExtendedInfoSchema,
) -> bool {
    let session = ctx.dml_timeout_exempt();
    if !session.autocommit || ctx.in_explain_stmt() {
        return false;
    }
    let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(dml) = physical else {
        return false;
    };
    // Go `session.IsPipelinedDML`.
    let pipelined = ctx
        .session_txn_future()
        .is_some_and(|session| session.bulk_dml_enabled() && session.use_pipelined_dml(ctx, is, false).is_some());
    !pipelined
        && match dml.go_operator.as_str() {
            "Insert" => !session.batch_insert,
            "Update" => true,
            "Delete" => dml.is_multi_table || !session.batch_delete,
            _ => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary_gate() -> SummaryGate<'static> {
        SummaryGate {
            in_restricted_sql: false,
            user_name: "root",
            in_explain_explore: false,
            summary_enabled: true,
            summary_internal_enabled: false,
            stmt_kind: SummaryStmtKind::Other,
            prev_stmt_digest: "",
        }
    }

    #[test]
    fn missing_user_counts_as_internal() {
        assert!(is_internal_sql(false, "", false));
        assert!(is_internal_sql(true, "root", false));
        assert!(!is_internal_sql(false, "root", false));
    }

    #[test]
    fn explain_explore_forces_internal_sql_back_to_user_visible() {
        assert!(!is_internal_sql(true, "", true));
    }

    #[test]
    fn disabled_summary_clears_prev_digest() {
        let gate = SummaryGate {
            summary_enabled: false,
            ..summary_gate()
        };
        assert_eq!(
            decide_summary_stmt(&gate),
            SummaryAction::ClearPrevDigestAndSkip
        );
    }

    #[test]
    fn internal_sql_needs_the_internal_switch() {
        let gate = SummaryGate {
            in_restricted_sql: true,
            ..summary_gate()
        };
        assert_eq!(
            decide_summary_stmt(&gate),
            SummaryAction::ClearPrevDigestAndSkip
        );
        let enabled = SummaryGate {
            summary_internal_enabled: true,
            ..gate
        };
        assert_eq!(
            decide_summary_stmt(&enabled),
            SummaryAction::Record {
                is_internal: true,
                attributed_prev_digest: None,
            }
        );
    }

    #[test]
    fn prepare_is_skipped_without_clearing_the_digest() {
        let gate = SummaryGate {
            stmt_kind: SummaryStmtKind::Prepare,
            prev_stmt_digest: "abc",
            ..summary_gate()
        };
        assert_eq!(decide_summary_stmt(&gate), SummaryAction::SkipPrepare);
    }

    #[test]
    fn commit_without_prev_digest_is_ignored() {
        let gate = SummaryGate {
            stmt_kind: SummaryStmtKind::Commit,
            ..summary_gate()
        };
        assert_eq!(
            decide_summary_stmt(&gate),
            SummaryAction::SkipCommitWithoutPrevDigest
        );
    }

    #[test]
    fn commit_is_attributed_to_the_previous_statement() {
        let gate = SummaryGate {
            stmt_kind: SummaryStmtKind::Commit,
            prev_stmt_digest: "abc",
            ..summary_gate()
        };
        assert_eq!(
            decide_summary_stmt(&gate),
            SummaryAction::Record {
                is_internal: false,
                attributed_prev_digest: Some("abc"),
            }
        );
    }
}

/// Go `handleNoDelayExecutor`'s switch on the executor (`DeleteExec`,
/// `InsertExec`, `UpdateExec`, `ReplaceExec`, `LoadDataExec`, `DDLExec`,
/// `ImportIntoExec`), which `handleNoDelay` hands an `EXPLAIN ANALYZE`'s
/// analyzed executor.
#[must_use]
pub fn is_write_executor(stmt: &tidb_ast::Stmt) -> bool {
    match stmt {
        tidb_ast::Stmt::Dml(dml) => matches!(
            dml.as_ref(),
            tidb_ast::DmlStmt::Insert(_)
                | tidb_ast::DmlStmt::Update(_)
                | tidb_ast::DmlStmt::Delete(_)
                | tidb_ast::DmlStmt::ImportInto(_)
                | tidb_ast::DmlStmt::LoadData(_)
        ),
        tidb_ast::Stmt::Ddl(_) => true,
        tidb_ast::Stmt::Admin(admin) => match admin.as_ref() {
            tidb_ast::AdminStmt::Explain(explain) if explain.analyze => {
                explain.statement().is_some_and(is_write_executor)
            }
            _ => false,
        },
        _ => false,
    }
}

/// Why this session may not lock the rows of a SELECT (`ExecStmt.Exec`, then
/// `handlePessimisticSelectForUpdate`): it reads at a low-resolution TSO, or
/// at `tidb_snapshot` in a pessimistic transaction. Outside a transaction
/// with autocommit on no lock is taken (`PessimisticLockEligible`).
pub fn select_for_update_refusal(session: &(impl crate::stmt_ctx_build::StmtCtxSession + ?Sized)) -> Option<&'static str> {
    let vars = crate::sessionctx::SessionContext::session_vars(session);
    let low_resolution = vars.use_low_resolution_tso();
    if !low_resolution && vars.snapshot_ts() == 0 {
        return None;
    }
    if session.is_autocommit() && !session.in_transaction() {
        return None;
    }
    if low_resolution {
        return Some("can not execute select for update statement when 'tidb_low_resolution_tso' is set");
    }
    session
        .statement_txn_mode()
        .is_pessimistic()
        .then_some("can not execute write statement when 'tidb_snapshot' is set")
}

/// Refuses a query whose plan locks rows anywhere (Go
/// `executorBuilder.hasLock`) in a session that may not
/// ([`select_for_update_refusal`]).
///
/// # Errors
///
/// Go's refusal.
pub fn check_select_for_update(
    plan: &tidb_planner_core_operator_physicalop::PhysicalPlan,
    ctx: &crate::StmtContext,
) -> Result<(), crate::DriverError> {
    match ctx.select_for_update_refusal() {
        Some(refusal) if has_lock(plan) => Err(crate::DriverError::unsupported(refusal)),
        _ => Ok(()),
    }
}

fn has_lock(plan: &tidb_planner_core_operator_physicalop::PhysicalPlan) -> bool {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    let mut found = false;
    plan.walk_preorder(&mut |node| {
        found = found
            || match node {
                PhysicalPlan::Lock(_) => true,
                PhysicalPlan::PointGet(point) => point.lock || point.select_lock.is_some(),
                PhysicalPlan::BatchPointGet(batch) => batch.lock || batch.select_lock.is_some(),
                PhysicalPlan::CTE(cte) => {
                    has_lock(&cte.seed_plan) || cte.recur_plan.as_ref().is_some_and(has_lock)
                }
                _ => false,
            };
    });
    found
}

/// Go `ExecStmt.handleNoDelayExecutor`'s refusal of a write executor in a
/// session reading at `tidb_snapshot` or a low-resolution TSO, once the
/// statement has compiled.
///
/// # Errors
///
/// Go's refusal.
pub fn check_no_delay_snapshot_writes(
    session: &impl crate::stmt_ctx_build::StmtCtxSession,
    stmt: &tidb_ast::Stmt,
) -> Result<(), crate::DriverError> {
    let vars = crate::sessionctx::SessionContext::session_vars(session);
    let refusal = if vars.snapshot_ts() != 0 {
        "can not execute write statement when 'tidb_snapshot' is set"
    } else if vars.use_low_resolution_tso() {
        "can not execute write statement when 'tidb_low_resolution_tso' is set"
    } else {
        return Ok(());
    };
    if is_write_executor(stmt) {
        return Err(crate::DriverError::unsupported(refusal));
    }
    Ok(())
}

/// Go `handlePessimisticDML`'s step after one execution of the statement.
#[derive(Debug)]
pub enum PessimisticStep {
    /// The statement stands; its keys are locked.
    Done,
    /// A lock failed.
    Failed {
        /// Go's `lockErr`, for the provider's decision.
        lock_error: tidb_terror::MysqlError,
    },
}

/// What the lock step of a pessimistic statement took.
#[derive(Default)]
pub struct LockStepDurations {
    /// When the first `LockKeys` began: the executor had run by then.
    pub started: Option<tidb_goruntime::time::Instant>,
    /// How many `LockKeys` there were.
    pub calls: u32,
    /// The time of all of them.
    pub elapsed: std::time::Duration,
    /// Go `updateFKCheckLockStats`' `lockDur`, after the locks succeeded.
    pub fk_checks: Option<std::time::Duration>,
}

impl LockStepDurations {
    /// One `LockKeys` ended.
    fn record(&mut self, start_locking: tidb_goruntime::time::Instant) {
        self.started.get_or_insert(start_locking);
        self.calls += 1;
        self.elapsed += start_locking.elapsed();
    }
}

/// What Go's `handlePessimisticDML` lock step reaches through `a.Ctx`: the
/// statement's transaction, its staged writes and the session's lock state.
pub trait PessimisticDmlSession {
    /// Whether the statement's transaction (the explicit one, or a
    /// pessimistic autocommit statement's implicit one) is pessimistic;
    /// `None` without one.
    fn statement_txn_pessimistic(&self) -> Option<bool>;
    /// Whether an explicit transaction is open and optimistic.
    fn explicit_txn_optimistic(&self) -> bool;
    /// The transaction's staged writes (`txn.GetMemBuffer()`).
    fn statement_buffer(&self) -> &tidb_store_driver_txn::cluster_storage::MutationBuffer;
    /// The rows the statement's lock operators read, which the lock step
    /// takes (`StmtCtx`'s selected lock keys).
    fn take_statement_selected_locks(&mut self) -> tidb_sessionctx::select_lock::TakenLocks;
    /// Go `SessionVars.ForeignKeyCheckInSharedLock`.
    fn foreign_key_check_in_shared_lock(&self) -> bool;
    /// Go `getLockWaitTime`: the session's `innodb_lock_wait_timeout`.
    fn statement_lock_wait(&self) -> tidb_kv::transaction::LockWaitTime;
    /// Go `TxnCtx.TemporaryTables`.
    fn statement_temporary_tables(&self) -> &tidb_tblctx::temporary_table::TemporaryTables;
    /// Go `TxnCtx` lock-waiting state, published while a lock waits.
    fn publish_lock_waiting(&self, waiting: bool);
    /// Go `handlePessimisticLockError` / `AddAssertEntranceForLockError`.
    fn record_lock_error(&mut self, code: u16);
    /// Records what the lock step took: Go `tryLockKeys`'
    /// `a.phaseLockDurations[0] += elapsed` and
    /// `e.RuntimeStats().Record(elapsed, 0)`, then
    /// `updateFKCheckLockStats(e, elapsed)`.
    fn record_lock_durations(&self, locking: &LockStepDurations);
    /// Go `sessiontxn.GetTxnManager(sctx).GetStmtForUpdateTS()` for the
    /// statement's lock step, and the session's statement ctx values
    /// `newLockCtx` reads; `None` without a transaction.
    fn lock_ctx_inputs(&self) -> Option<(u64, tidb_kv::StatementKvContextCell)>;
    /// Go `txn.LockKeys(ctx, lockCtx, keys)` of the statement's
    /// transaction; `None` without one.
    fn lock_txn_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[tidb_kv::Key],
        duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Option<Result<tidb_store_driver_txn::cluster_table_storage::LockKeysOutcome, String>>;

    /// Go `handlePessimisticDML`'s lock step for the statement that just
    /// ran: `KeysNeedToLock` plus `CollectUnchangedKeysForXLock` in one
    /// `LockKeys`, the foreign-key checks' shared keys after them.
    ///
    /// # Errors
    ///
    /// The lock's statement or transaction error.
    fn lock_pessimistic_statement_keys(
        &mut self,
        savepoint: &tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
    ) -> Result<PessimisticStep, tidb_terror::MysqlError> {
        let Some(pessimistic) = self.statement_txn_pessimistic() else {
            return Ok(PessimisticStep::Done);
        };
        if !pessimistic {
            self.lock_optimistic_statement_keys();
            return Ok(PessimisticStep::Done);
        }
        // The rows a plan's `SelectLockExec` read were locked inside
        // execution, and a key the transaction already holds takes no second
        // request, so what is left here is what the plan did not lock: a
        // statement whose lock operator never saw its child drained, and the
        // keys it wrote.
        let taken = self.take_statement_selected_locks();
        let mut requests = taken.reads;
        let mut keys = self.statement_buffer().pessimistic_keys_since(*savepoint);
        keys.extend(taken.unchanged);
        // With `tidb_foreign_key_check_in_shared_lock` off, Go locks the
        // foreign-key checks' keys exclusively with the others; on, it takes
        // them in share mode after the exclusive locks, except a key this
        // transaction wrote (`moveWrittenSharedLockKeysToExclusive`).
        let mut shared_keys = Vec::new();
        let shared_lock = self.foreign_key_check_in_shared_lock();
        if !taken.unchanged_shared.is_empty() && shared_lock {
            let exclusive: std::collections::BTreeSet<Vec<u8>> = keys.iter().cloned().collect();
            for key in taken.unchanged_shared {
                if exclusive.contains(&key) {
                    continue;
                }
                // A key written by this transaction must not be protected
                // only by a shared lock: prewrite would put over it.
                if self.statement_buffer().get(&tidb_kv::Key::from(key.clone())).is_some() {
                    keys.push(key);
                } else {
                    shared_keys.push(key);
                }
            }
        } else {
            keys.extend(taken.unchanged_shared);
        }
        keys.sort();
        keys.dedup();
        let wait = self.statement_lock_wait();
        if !keys.is_empty() {
            requests.push((wait, keys));
        }
        let mut locking = LockStepDurations::default();
        let mut start_lock = std::time::Instant::now();
        let mut step = Ok(PessimisticStep::Done);
        for (wait, keys) in requests {
            step = self.lock_pessimistic_keys(savepoint, keys, wait, false, &mut locking);
            if !matches!(step, Ok(PessimisticStep::Done)) {
                break;
            }
        }
        if shared_lock {
            start_lock = std::time::Instant::now();
        }
        if matches!(step, Ok(PessimisticStep::Done)) && !shared_keys.is_empty() {
            step = self.lock_pessimistic_keys(savepoint, shared_keys, wait, true, &mut locking);
        }
        if matches!(step, Ok(PessimisticStep::Done)) {
            locking.fk_checks = Some(start_lock.elapsed());
        }
        self.record_lock_durations(&locking);
        step
    }

    /// Go `SelectLockExec.Next` -> `doLockKeys` in an optimistic
    /// transaction: `LockKeys` takes no lock and only flags the keys the
    /// statement's lock operators published (see
    /// `MutationBuffer::lock_keys_optimistically`).
    fn lock_optimistic_statement_keys(&mut self) {
        if !self.explicit_txn_optimistic() {
            return;
        }
        let taken = self.take_statement_selected_locks();
        let keys: Vec<Vec<u8>> = taken.reads.into_iter().flat_map(|(_, keys)| keys).collect();
        self.statement_buffer().lock_keys_optimistically(&keys);
    }

    /// Go `doLockKeys` -> `txn.LockKeys` of `keys` and what
    /// `handlePessimisticLockError` makes of the outcome.
    ///
    /// # Errors
    ///
    /// The lock's statement or transaction error; the statement's writes go.
    fn lock_pessimistic_keys(
        &mut self,
        savepoint: &tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
        keys: Vec<Vec<u8>>,
        wait: tidb_kv::transaction::LockWaitTime,
        shared: bool,
        locking: &mut LockStepDurations,
    ) -> Result<PessimisticStep, tidb_terror::MysqlError> {
        use tidb_store_driver_txn::cluster_table_storage::LockKeysOutcome;
        // Go `tryLockKeys`' `filterTemporaryTableKeys`: a temporary table's
        // rows are never locked in the store.
        let keys = tidb_tblctx::temporary_table::filter_temporary_table_keys(
            self.statement_temporary_tables(),
            keys.into_iter().map(tidb_kv::Key::from).collect::<Vec<_>>(),
        );
        if self.statement_txn_pessimistic().is_none() {
            return Ok(PessimisticStep::Done);
        }
        // The absence checks the statement's writes deferred ride in the
        // MemDB (`NeedCheckExists`, set with `SetPresumeKeyNotExists`), which
        // client-go `KVTxn.LockKeys` reads per key, a held key included.
        if keys.is_empty() {
            return Ok(PessimisticStep::Done);
        }
        // Go `extractKeyExistsErr` names a duplicate the lock meets from the
        // transaction's cached table infos, keys of earlier statements too.
        let duplicate_hints = self.statement_buffer().table_info_cache();
        // Every error exit rolls the STATEMENT back -- Go's `StmtRollback`
        // runs on any statement error, transport failures included.
        let Some((for_update_ts, kv_context)) = self.lock_ctx_inputs() else {
            return Ok(PessimisticStep::Done);
        };
        let mut lock_ctx = crate::select_lock::new_lock_ctx(for_update_ts, Some(&kv_context), wait, shared);
        self.publish_lock_waiting(true);
        let start_locking = tidb_goruntime::time::Instant::now();
        let lock_result = self.lock_txn_keys(&mut lock_ctx, &keys, duplicate_hints);
        locking.record(start_locking);
        self.publish_lock_waiting(false);
        let outcome = match lock_result {
            None => return Ok(PessimisticStep::Done),
            Some(Ok(outcome)) => outcome,
            Some(Err(error)) => {
                self.statement_buffer().restore(*savepoint);
                return Err(tidb_terror::MysqlError::unknown(error));
            }
        };
        match outcome {
            LockKeysOutcome::Locked { .. } => Ok(PessimisticStep::Done),
            LockKeysOutcome::RetryStatement { lock_error, .. } => {
                self.record_lock_error(tidb_errno::errcode::ErrWriteConflict);
                Ok(PessimisticStep::Failed { lock_error })
            }
            // The statement's writes go. After Go's 1205/1213 family the
            // transaction stays open; one no longer usable reports that
            // state to later statements and `ROLLBACK` on its own.
            LockKeysOutcome::StatementError(error) | LockKeysOutcome::TransactionError(error) => {
                observe_deadlock_detect_duration(&error, start_locking.elapsed());
                self.record_lock_error(error.code);
                self.statement_buffer().restore(*savepoint);
                Ok(PessimisticStep::Failed { lock_error: error })
            }
        }
    }
}

/// Go `handlePessimisticDML`'s `StatementDeadlockDetectDuration` of a deadlock
/// error, since `start`.
fn observe_deadlock_detect_duration(
    error: &tidb_terror::MysqlError,
    elapsed: std::time::Duration,
) {
    if error.code == tidb_errno::errcode::ErrLockDeadlock {
        tidb_metrics::session::STATEMENT_DEADLOCK_DETECT_DURATION.observe(elapsed.as_secs_f64());
    }
}

/// What Go `ExecStmt.handlePessimisticDML`'s statement loop reaches through
/// `a.Ctx` and its transaction manager beyond the lock step: the statement's
/// transaction entry, snapshot, provider events, the executor's run and
/// `finishStmt`.
pub trait HandlePessimisticDml: PessimisticDmlSession {
    /// The session a run of the statement executes on (`a.Ctx`).
    type Sctx;
    /// The statement's read-timestamp record.
    type ReadTs;
    /// The start timestamp `read_ts` recorded, if the statement activated a
    /// transaction.
    fn read_ts_value(read_ts: &Self::ReadTs) -> Option<u64>;
    /// Go `SetOptionsOnTxnActive`'s statement options on an explicit
    /// transaction: the resource group and the assertion level.
    ///
    /// # Errors
    ///
    /// The transaction refused them.
    fn set_explicit_txn_statement_options(
        &mut self,
        resource_group: &str,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// Go `OnStmtStart`, or `OnStmtRetry` when `retry`, on the transaction's
    /// provider.
    ///
    /// # Errors
    ///
    /// The provider's.
    fn provider_stmt_event(&mut self, retry: bool) -> Result<(), tidb_terror::MysqlError>;
    /// The attempt's fresh lock state: the selected rows and an explicit
    /// transaction's statement lock failure belong to this attempt only.
    fn begin_execution_attempt(&mut self);
    /// Whether an explicit transaction is open (Go `InTxn()`).
    fn explicit_txn_open(&self) -> bool;
    /// Go `decideTxnMode` for an autocommit DML's implicit transaction.
    fn decide_autocommit_pessimistic(&self, retrying: bool) -> bool;
    /// An autocommit statement's pessimistic mode (Go `TxnCtx.IsPessimistic`)
    /// and its locking reads' lock wait.
    fn begin_autocommit_locks(&mut self, pessimistic: bool);
    /// Go `PrepareTxnCtx` -> `EnterNewTxn(EnterNewTxnBeforeStmt)` for a
    /// statement outside any transaction.
    ///
    /// # Errors
    ///
    /// The provider's start.
    fn enter_statement_implicit_txn(
        &mut self,
        autocommit_write: bool,
        pessimistic: bool,
        resource_group: &str,
        read_ts: &Self::ReadTs,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// The statement's snapshot (`GetSnapshotWithStmtReadTS` /
    /// `GetSnapshotWithStmtForUpdateTS`), bound and prepared; a failed
    /// preparation finishes it.
    ///
    /// # Errors
    ///
    /// The open or preparation failure.
    fn bind_statement_snapshot(
        &mut self,
        shape: crate::access_path::StatementReadShape,
        is_dml: bool,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// Unbinds the statement's snapshot.
    ///
    /// # Errors
    ///
    /// Finishing the snapshot's read side failed.
    fn finish_statement_snapshot(&self) -> Result<(), tidb_terror::MysqlError>;
    /// Go `OnPessimisticStmtStart` on the transaction's provider.
    ///
    /// # Errors
    ///
    /// The provider's.
    fn provider_pessimistic_stmt_start(&mut self) -> Result<(), tidb_terror::MysqlError>;
    /// Go `OnPessimisticStmtEnd` on the transaction's provider.
    ///
    /// # Errors
    ///
    /// The provider's.
    fn provider_pessimistic_stmt_end(
        &mut self,
        is_successful: bool,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// Go `handleNoDelayExecutor`'s run of the statement's executor, which
    /// may end the statement's transaction and enter another (batch DML).
    ///
    /// # Errors
    ///
    /// The executor's.
    fn run_execution<T>(
        &mut self,
        run: &mut impl FnMut(&mut Self::Sctx) -> Result<T, tidb_terror::MysqlError>,
        resource_group: &str,
        read_ts: &Self::ReadTs,
    ) -> Result<T, tidb_terror::MysqlError>;
    /// What a run leaves the session: an autocommit statement's activated
    /// transaction's start (`setLastTxnInfoBeforeTxnEnd`), an explicit one's
    /// `TxnCtx.GetForUpdateTS`, and the end of an autocommit write's locking
    /// reads.
    fn end_execution_attempt(&mut self, read_ts: &Self::ReadTs, autocommit_write: bool);
    /// Go `handlePessimisticLockError`'s `OnStmtErrorForNextAction(
    /// StmtErrAfterPessimisticLock, lockErr)`: `Ok` when the provider is
    /// ready to retry the statement.
    ///
    /// # Errors
    ///
    /// The error the statement fails with.
    fn provider_retry_lock_error(
        &mut self,
        lock_error: tidb_terror::MysqlError,
    ) -> Result<(), tidb_terror::MysqlError>;
    /// Whether the failed run got as far as Go's `handlePessimisticDML` /
    /// `handlePessimisticSelectForUpdate`: the statement compiled, and its
    /// transaction is active (`txn.Valid()`).
    fn statement_was_executing(&self) -> bool;
    /// Go `a.Plan.(*plannercore.LoadData)` with `FileLocRef ==
    /// ast.FileLocClient`: the statement is a LOAD DATA LOCAL INFILE.
    fn is_load_data_local(&self) -> bool;
    /// Go `a.retryCount++` / `retryStartTime`.
    fn record_statement_retry(&mut self);
    /// Go's `lockErrorAndThenOnStmtRetryCalled` breakpoint.
    fn lock_error_retry_breakpoint(&self);
    /// The outcome of a lock the run took inside execution (a locking point
    /// read), which the statement owner consumes.
    fn take_execution_lock_failure(&self) -> Option<tidb_store_driver_txn::cluster_table_storage::StatementLockFailure>;
    /// Withdraws the storage error a lock raised: what the client sees is the
    /// lock's outcome.
    fn retract_statement_failure(&mut self, code: u16, message: &str);
    /// Rewrites the statement's recorded last query error.
    fn rerecord_last_query_error(&mut self, error: &str);
    /// Go `finishStmt`'s kill check before the commit
    /// (`handlePendingSQLKillerSignal`): a pending `MaxExecTimeExceeded` is
    /// honored even when the execution did not see it yet, and any signal
    /// after the connection check a long statement makes.
    fn pending_sql_killer_error(&self) -> Option<tidb_terror::MysqlError> {
        None
    }
    /// Go `finishStmt`: the statement's commit outside a transaction
    /// (`autoCommitAfterStmt`), or a transaction the session left.
    ///
    /// # Errors
    ///
    /// The commit's.
    fn finish_stmt(&mut self) -> Result<(), tidb_terror::MysqlError>;
    /// Go `autoCommitAfterStmt` / `StmtRollback` after the statement failed
    /// (`committing`: in its commit).
    fn rollback_failed_statement(
        &mut self,
        committing: bool,
        savepoint: tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
    );

    /// Go `ExecStmt.handlePessimisticLockError`, for every error of a
    /// pessimistic statement: the provider decides (a lock that failed for
    /// good still moves its for-update timestamp), the retry budget counts,
    /// the statement's writes go back (its locks stay, and the replay reads at
    /// the timestamp that sees the version that beat it) and the provider's
    /// `OnStmtRetry` runs.
    ///
    /// # Errors
    ///
    /// The statement's failure when it is not retried.
    fn handle_pessimistic_lock_error(
        &mut self,
        lock_error: tidb_terror::MysqlError,
        retries: &mut tidb_store_driver_error::pessimistic_lock_error::PessimisticStatementRetry,
        savepoint: tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
        is_dml: bool,
    ) -> Result<(), tidb_terror::MysqlError> {
        self.provider_retry_lock_error(lock_error.clone())?;
        // LOAD DATA LOCAL INFILE reads a one-shot file stream from the
        // client connection; re-running it would send another
        // LOCAL_INFILE_REQUEST in the same command. The lock error stands.
        if self.is_load_data_local() {
            return Err(lock_error);
        }
        retries
            .retry()
            .map_err(|error| error)?;
        self.record_statement_retry();
        self.statement_buffer().restore(savepoint);
        self.provider_stmt_event(true)?;
        self.lock_error_retry_breakpoint();
        tidb_failpoint::eval(if is_dml {
            "github.com/pingcap/tidb/pkg/executor/pessimisticDMLRetry"
        } else {
            "github.com/pingcap/tidb/pkg/executor/pessimisticSelectForUpdateRetry"
        });
        Ok(())
    }

    /// Go `ExecStmt.handlePessimisticDML`'s statement loop: run, lock the
    /// staged keys, and on a lock conflict roll the STATEMENT back and
    /// re-execute it reading at the advanced `for_update_ts` (the provider's
    /// `OnStmtRetry`); then `finishStmt`. An implicit transaction's provider
    /// is entered fresh inside the loop.
    ///
    /// # Errors
    ///
    /// The statement's error, its lock's, or its commit's.
    #[allow(clippy::too_many_arguments)]
    fn handle_pessimistic_dml<T>(
        &mut self,
        shape: crate::access_path::StatementReadShape,
        savepoint: tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
        resource_group: &str,
        retrying: bool,
        is_dml: bool,
        run: &mut impl FnMut(&mut Self::Sctx) -> Result<T, tidb_terror::MysqlError>,
        read_ts: &Self::ReadTs,
    ) -> Result<T, tidb_terror::MysqlError> {
        use tidb_store_driver_txn::cluster_table_storage::StatementLockFailure;
        if self.explicit_txn_open() {
            self.set_explicit_txn_statement_options(resource_group)?;
        }
        self.provider_stmt_event(false)?;
        let mut retries = tidb_store_driver_error::pessimistic_lock_error::PessimisticStatementRetry::default();
        // Whether the statement reached `finishStmt`'s commit: a failure
        // there is the commit's own, not one `autoCommitAfterStmt` rolls
        // back.
        let mut committing = false;
        let result = loop {
            self.begin_execution_attempt();
            // Go `decideTxnMode`: under the default `pessimistic-auto-commit =
            // false` an autocommit DML runs optimistically -- a read at its
            // start timestamp and a one-phase prewrite -- and only the retry
            // of a write conflict locks first. The answer is the implicit
            // transaction's `TxnCtx.IsPessimistic`, so the statement plans its
            // point source with `Lock` (`tryUpdatePointPlan`) and locks it
            // inside execution with the session's `LockWaitTimeout`.
            let autocommit_write =
                !self.explicit_txn_open() && shape == crate::access_path::StatementReadShape::Write;
            let autocommit_pessimistic = autocommit_write && self.decide_autocommit_pessimistic(retrying);
            if autocommit_write {
                self.begin_autocommit_locks(autocommit_pessimistic);
            }
            if let Err(error) =
                self.enter_statement_implicit_txn(autocommit_write, autocommit_pessimistic, resource_group, read_ts)
            {
                break Err(error);
            }
            if let Err(error) = self.bind_statement_snapshot(shape, is_dml) {
                break Err(error);
            }
            // Go `handlePessimisticDML` / `handlePessimisticSelectForUpdate`:
            // `OnPessimisticStmtStart` before the statement executes (a no-op
            // for an optimistic provider). A retry goes on under the same
            // start: one that left fair locking stays out of it.
            if retries.count() == 0 {
                if let Err(error) = self.provider_pessimistic_stmt_start() {
                    let _ = self.finish_statement_snapshot();
                    break Err(error);
                }
            }
            let start_time = std::time::Instant::now();
            let outcome = self.run_execution(run, resource_group, read_ts);
            if self.statement_txn_pessimistic() == Some(true) {
                use tidb_metrics::session as m;
                let duration = match (shape, retries.count()) {
                    (crate::access_path::StatementReadShape::LockingRead, 0) => &m::SELECT_FOR_UPDATE_FIRST_ATTEMPT_DURATION,
                    (crate::access_path::StatementReadShape::LockingRead, _) => &m::SELECT_FOR_UPDATE_RETRY_DURATION,
                    (_, 0) => &m::DML_FIRST_ATTEMPT_DURATION,
                    (_, _) => &m::DML_RETRY_DURATION,
                };
                duration.observe(start_time.elapsed().as_secs_f64());
            }
            self.end_execution_attempt(read_ts, autocommit_write);
            let finished = self.finish_statement_snapshot();
            match outcome {
                Ok(value) => {
                    if let Err(error) = finished {
                        break Err(error);
                    }
                    match self.lock_pessimistic_statement_keys(&savepoint) {
                        Ok(PessimisticStep::Done) => {
                            if let Err(error) = self.provider_pessimistic_stmt_end(true) {
                                break Err(error);
                            }
                        }
                        Ok(PessimisticStep::Failed { lock_error }) => {
                            match self.handle_pessimistic_lock_error(lock_error, &mut retries, savepoint, is_dml) {
                                Ok(()) => continue,
                                Err(error) => break Err(error),
                            }
                        }
                        Err(error) => break Err(error),
                    }
                    // Go `finishStmt`: honor a timeout signal, or a lost
                    // connection, before the commit of a statement that is
                    // not read-only.
                    if is_dml {
                        if let Some(error) = self.pending_sql_killer_error() {
                            break Err(error);
                        }
                    }
                    committing = true;
                    match self.finish_stmt() {
                        Ok(()) => break Ok(value),
                        Err(error) => break Err(error),
                    }
                }
                Err(error) => {
                    // A locking point read locked during execution (Go
                    // `PointGetExecutor.getAndLock`) and the statement failed
                    // on that lock: act on the lock's outcome as
                    // `handlePessimisticLockError` does. Inside an explicit
                    // transaction the transaction keeps the outcome; an
                    // autocommit statement's lock, taken after its read, left
                    // it in `lock_failure`.
                    let failure = self.take_execution_lock_failure();
                    if failure.is_some() {
                        // The storage error the lock raised is the statement
                        // owner's to consume: what the client sees is the lock
                        // outcome.
                        self.retract_statement_failure(error.code, &error.message);
                    }
                    let error = match failure {
                        None if shape == crate::access_path::StatementReadShape::Unknown || !self.statement_was_executing() => {
                            break Err(error);
                        }
                        None => error,
                        Some(StatementLockFailure::Retry { lock_error }) => {
                            self.record_lock_error(tidb_errno::errcode::ErrWriteConflict);
                            lock_error
                        }
                        Some(StatementLockFailure::Statement(error) | StatementLockFailure::Transaction(error)) => {
                            if shape == crate::access_path::StatementReadShape::Write {
                                observe_deadlock_detect_duration(&error, start_time.elapsed());
                            }
                            self.record_lock_error(error.code);
                            self.rerecord_last_query_error(&error.error_string());
                            error
                        }
                    };
                    match self.handle_pessimistic_lock_error(error, &mut retries, savepoint, is_dml) {
                        Ok(()) => continue,
                        Err(error) => break Err(error),
                    }
                }
            }
        };
        // Go `ExecStmt.Exec`'s deferred `StatementPessimisticRetryCount`
        // observation of `a.retryCount`.
        if retries.count() > 0 {
            tidb_metrics::session::STATEMENT_PESSIMISTIC_RETRY_COUNT.observe(retries.count() as f64);
        }
        if result.is_err() {
            self.rollback_failed_statement(committing, savepoint);
        }
        result
    }
}

/// Go `StatementContext.RedactExecError` (`masking_diagnostics.go`) at the
/// places Go calls it (`recordSet.Next`, `handleNoDelay`, a subquery the
/// planner evaluates): an error the statement's execution raised, with the
/// data values a statement that reads a masked column must not disclose
/// replaced.
#[must_use]
pub fn redact_exec_error(ctx: &crate::StmtContext, error: tidb_driver_error::DriverError) -> tidb_driver_error::DriverError {
    if !ctx.redact_diagnostics() {
        return error;
    }
    redact_mysql_error(error.clone().to_mysql_error())
        .map_or(error, tidb_driver_error::DriverError::Mysql)
}

/// [`redact_exec_error`] of a statement known to redact its diagnostics:
/// `None` where the error may be reported as it is.
#[must_use]
pub fn redact_mysql_error(mut reported: crate::MysqlError) -> Option<crate::MysqlError> {
    use tidb_stmtctx::masking_diagnostics::{redact_masking_diagnostic, Redacted, MASKING_DIAGNOSTIC_HIDDEN};
    // The terror's own code; Rust keeps a classless coded error where Go
    // keeps the terror.
    let code = reported
        .identity
        .and_then(|identity| u16::try_from(identity.code().value()).ok())
        .or((reported.code != tidb_errno::errcode::ErrUnknown).then_some(reported.code));
    match redact_masking_diagnostic(code, &reported.message, true) {
        Redacted::Keep => None,
        Redacted::Message(message) => {
            reported.message = message;
            Some(reported)
        }
        Redacted::Hidden => Some(crate::MysqlError::unknown(MASKING_DIAGNOSTIC_HIDDEN)),
    }
}

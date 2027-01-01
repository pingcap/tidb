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

//! The session half of batch DML (`tidb_executor::driver::batch_dml`): Go
//! `sessiontxn.NewTxnInStmt` for a running INSERT or DELETE.
//!
//! The statement's lifecycle owns the transaction manager while the
//! statement runs. For a statement that may commit in batches it lends the
//! manager to the session ([`StatementLifecycle::run_lending_txn`]), and the
//! executor runs over a copy of the catalog, so the commit between two
//! batches has the session to itself.

use std::sync::Arc;

use tidb_domain_core::cluster_transactions::StatementReadTs;
use tidb_driver_error::DriverError;
use tidb_executor::access_path::StatementReadShape;
use tidb_executor::adapter::HandlePessimisticDml as _;
use tidb_executor::driver::batch_dml::{BatchDml, BatchDmlVars, BatchTxn};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_sessiontxn::EnterNewTxnType;
use tidb_terror::MysqlError;

use crate::statement_lifecycle::{CatalogFollowing, SnapshotSlot, StatementLifecycle};
use crate::store_session::CommitHooksFactory;
use crate::txn_manager::{CommitHooksSource, TxnManager};
use crate::Session;

/// What the lifecycle of a running autocommit statement lends its session.
pub(crate) struct LentTxn {
    txn: TxnManager,
    slot: SnapshotSlot,
    commit_hooks: CommitHooksFactory,
    follower: PinnedVersion,
    resource_group: String,
    read_ts: StatementReadTs,
}

/// The schema version the statement's current transaction runs at. The
/// statement's tables stay the ones it planned over, as Go's executor keeps
/// its `table.Table`.
struct PinnedVersion(i64);

impl CatalogFollowing for PinnedVersion {
    fn schema_version(&self) -> i64 {
        self.0
    }
    fn rebuild_if_stale(&mut self, _session: &mut Session, _txn: &TxnManager) {}
    fn rebuild(&mut self, _session: &mut Session) {}
}

impl LentTxn {
    /// Go `sessiontxn.NewTxnInStmt` outside a transaction: `EnterNewTxn`
    /// commits the statement's transaction (`CommitBeforeEnterNewTxn`) and
    /// enters an optimistic one over the latest schema, active; then the
    /// provider's `OnStmtStart`.
    fn new_txn_in_stmt(&mut self, session: &mut Session) -> Result<(), MysqlError> {
        let latest = session.domain_handle().map(|domain| domain.catalog.latest_schema_meta_version());
        let read_ts = self.read_ts.clone();
        let mut lifecycle = StatementLifecycle {
            session,
            txn: &mut self.txn,
            slot: &self.slot,
            follower: &mut self.follower,
            hooks: CommitHooksSource { factory: &self.commit_hooks, schema_version: 0 },
        };
        lifecycle.hooks.schema_version = lifecycle.follower.schema_version();
        lifecycle.end_execution_attempt(&read_ts, true);
        lifecycle.session.uncount_running_statement();
        let committed = lifecycle.flush_if_autocommit();
        lifecycle.session.count_txn_statement(true);
        committed?;
        if let Some(observer) = lifecycle.session.transaction_observer() {
            observer.finished();
        }
        if let Some(latest) = latest {
            self.follower.0 = latest;
        }
        // The new `TxnCtx` no longer uses the schema the last one ran at.
        self.txn.pin_statement_schema(self.follower.0);
        let mut lifecycle = StatementLifecycle {
            session,
            txn: &mut self.txn,
            slot: &self.slot,
            follower: &mut self.follower,
            hooks: CommitHooksSource { factory: &self.commit_hooks, schema_version: 0 },
        };
        lifecycle.enter_statement_txn_in_stmt(&self.resource_group, &read_ts)
    }
}

impl StatementLifecycle<'_> {
    /// Runs the statement, lending its transaction to the session when it may
    /// commit in batches (Go `!sessVars.InTxn() && vardef.EnableBatchDML`).
    pub(crate) fn run_lending_txn<T>(
        &mut self,
        run: &mut impl FnMut(&mut Session) -> Result<T, MysqlError>,
        resource_group: &str,
        read_ts: &StatementReadTs,
    ) -> Result<T, MysqlError> {
        if self.txn.explicit().is_some() || self.session.batch_dml_vars().is_none() {
            return run(self.session);
        }
        let lent = self.txn.take_for_statement();
        self.session.lent_txn = Some(Box::new(LentTxn {
            txn: lent,
            slot: Arc::clone(self.slot),
            commit_hooks: self.hooks.factory.clone(),
            follower: PinnedVersion(self.follower.schema_version()),
            resource_group: resource_group.to_owned(),
            read_ts: read_ts.clone(),
        }));
        let result = run(self.session);
        let lent = self.session.lent_txn.take().expect("the statement returns its transaction");
        *self.txn = lent.txn;
        self.hooks.schema_version = lent.follower.0;
        result
    }

    /// The second half of Go `NewTxnInStmt`: `EnterNewTxnDefault`'s
    /// optimistic transaction, activated now, with `OnStmtStart`, and the
    /// statement's snapshot moved to it.
    fn enter_statement_txn_in_stmt(
        &mut self,
        resource_group: &str,
        read_ts: &StatementReadTs,
    ) -> Result<(), MysqlError> {
        self.attach_txn_footprint();
        self.begin_autocommit_statement_locks(false);
        self.session.txn_writes.enter_mdl();
        self.enter_implicit_provider(true, false, resource_group, read_ts);
        // Go `isOptimisticTxnRetryable`: never for `EnterNewTxnDefault`.
        self.txn.decide_could_retry(self.session, false, EnterNewTxnType::Default, false);
        self.session.reset_stmt_provider_started();
        self.on_provider_stmt_event(false)?;
        self.txn.activate_current()?;
        let snapshot = self.open_read_snapshot(StatementReadShape::Write, true)?;
        drop(self.bind(snapshot));
        Ok(())
    }
}

impl Session {
    /// Go `insertRows` / `deleteSingleTableByChunk`'s
    /// `BatchInsert && !InTxn() && EnableBatchDML && DMLBatchSize > 0`.
    fn batch_dml_vars(&self) -> Option<BatchDmlVars> {
        if !tidb_vardef::snapshot::current().enable_batch_dml().load(std::sync::atomic::Ordering::SeqCst) || self.in_transaction() {
            return None;
        }
        let (_, batch_delete, batch_size) =
            tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_var_snapshot(self).batch_dml_vars();
        let vars = BatchDmlVars {
            batch_insert: self.vars.batch_insert(),
            batch_delete,
            batch_size: usize::try_from(batch_size).ok().filter(|&size| size > 0)?,
        };
        (vars.batch_insert || vars.batch_delete).then_some(vars)
    }

    /// [`Self::with_staged_catalog`] for an INSERT or DELETE, which commits
    /// in batches when the variables ask and its lifecycle lent the
    /// transaction. `body` then runs over a copy of the catalog: the shared
    /// handles behind it (tables, allocators) are the session's own.
    pub(crate) fn with_batch_dml_catalog<T>(
        &mut self,
        body: impl FnOnce(&mut SessionExtendedInfoSchema, Option<&mut BatchDml<'_>>) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        let vars = self.lent_txn.as_ref().and_then(|_| self.batch_dml_vars());
        let Some(vars) = vars else {
            return self.with_staged_catalog(|catalog| body(catalog, None));
        };
        let mut catalog = self.with_staged_catalog(|catalog| Ok(catalog.clone()))?;
        body(&mut catalog, Some(&mut BatchDml::new(vars, self)))
    }
}

impl BatchTxn for Session {
    fn new_txn_in_stmt(&mut self) -> Result<(), DriverError> {
        let mut lent = self.lent_txn.take().expect("a batching statement holds its transaction");
        let entered = lent.new_txn_in_stmt(self);
        self.lent_txn = Some(lent);
        entered.map_err(|error| DriverError::Mysql(error))
    }

    fn check_latest_schema_read_only(&mut self, database: &str) -> Result<(), DriverError> {
        Session::check_latest_schema_read_only(self, database)
    }
}

impl Session {
    /// Go `checkLatestSchemaReadOnly(sctx, database)`.
    pub(crate) fn check_latest_schema_read_only(&self, database: &str) -> Result<(), DriverError> {
        let Some(latest) = &self.latest_info_schema else {
            return Ok(());
        };
        check_latest_schema_read_only(&latest.latest(), database, &|database| self.can_write_read_only_schema(database))
            .map_err(DriverError::Mysql)
    }
}

/// Go `checkLatestSchemaReadOnly`: `ErrSchemaInReadOnlyMode` when `database`
/// is read-only in the latest schema and `can_write` does not allow it.
pub(crate) fn check_latest_schema_read_only(
    latest: &tidb_infoschema::SessionExtendedInfoSchema,
    database: &str,
    can_write: &dyn Fn(&str) -> bool,
) -> Result<(), tidb_terror::MysqlError> {
    let Some(database) = latest.schema_by_name(database) else {
        return Ok(());
    };
    let info = database.read();
    if !info.read_only || can_write(info.name.lowercase()) {
        return Ok(());
    }
    Err(tidb_terror::MysqlError::from_terror(
        &tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE.gen_with_stack_by_args(&[info.name.original().into()]),
    ))
}

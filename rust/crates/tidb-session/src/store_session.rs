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

//! The pieces of Go's one `session` object that run a statement over a
//! store: the error mapping a client sees, the commit-hooks factory, and the
//! `StoreTxnOps` view of the transaction manager, snapshot slot and catalog
//! follower the cluster connection holds alongside its [`Session`].

use tidb_store_driver_txn::cluster_storage::BufferCheckpoint;
use tidb_driver_error::DriverError;

use crate::statement_lifecycle::{finish_snapshot, CatalogFollowing as _, SnapshotSlot};
use crate::txn_manager::{CommitHooks, CommitTxnRegions, TxnManager};
use crate::Session;

/// Go `sessiontxn.GetTxnManager(sctx)` as the `SimpleExec` transaction arms
/// reach it: the store session's [`TxnManager`] with the snapshot slot, the
/// catalog follower and the commit hooks it needs.
pub(crate) struct StoreTxnOps<'a> {
    pub(crate) txn: &'a mut TxnManager,
    pub(crate) slot: &'a SnapshotSlot,
    pub(crate) follower: &'a mut crate::domain::cluster_session_node::catalog_follower::CatalogFollower,
    pub(crate) hooks: CommitHooks,
}

impl StoreTxnOps<'_> {
    /// Go `CommitTxn` of the store transaction (`session.go:982`), under its
    /// `session.CommitTxn` / `doCommitWithRetry` regions.
    pub(crate) fn commit_txn(&mut self, session: &mut Session) -> Result<(), DriverError> {
        let _commit_txn = CommitTxnRegions::begin(true);
        finish_snapshot(self.slot).map_err(DriverError::from)?;
        self.txn
            .commit(session, &self.hooks)
            .map_err(DriverError::from)
    }

    /// Go `RollbackTxn` (`session.go:1022`): the store transaction, entered
    /// or pending, and every write it staged are dropped.
    pub(crate) fn rollback_txn(&mut self, session: &mut Session) -> Result<(), DriverError> {
        finish_snapshot(self.slot).map_err(DriverError::from)?;
        self.txn.rollback(session).map_err(DriverError::from)
    }

    /// Go `txn.Valid()` in `executeRollback`: whether the open transaction
    /// is active, whether it is pessimistic and when it was created.
    pub(crate) fn valid_txn(&self) -> Option<(bool, std::time::Instant)> {
        let transaction = self.txn.explicit()?;
        transaction.start_ts_if_active()?;
        Some((transaction.is_pessimistic(), self.txn.create_time()?))
    }

    /// Go `EnterNewTxn(EnterNewTxnWithBeginStmt)`: the transaction activates
    /// at once (`OnInitialize`'s `activeNow`, `isolation/base.go:88`), with
    /// the latest schema (`GetSnapshotInfoSchema(startTS)`).
    pub(crate) fn enter_new_txn_with_begin(&mut self, session: &mut Session) -> Result<(), DriverError> {
        // The refresh runs before the transaction pins its schema view: Go
        // activates a transaction with the LATEST schema at start, on a
        // connection of any age.
        self.follower.rebuild(session);
        let resource_group = session.current_resource_group().to_owned();
        let request = tidb_sessiontxn::EnterNewTxnRequest {
            tp: tidb_sessiontxn::EnterNewTxnType::WithBeginStmt,
            stale_read_ts: session.historical_read_ts().unwrap_or(0),
            ..tidb_sessiontxn::EnterNewTxnRequest::default()
        };
        let inputs = crate::txn_manager::EnterNewTxnInputs {
            resource_group: &resource_group,
            schema_version: self.follower.schema_version(),
            read_ts: None,
            autocommit_write: false,
        };
        self.txn
            .enter_new_txn(session, &request, inputs)
            .map_err(DriverError::from)?;
        session.warn_pipelined_dml_at_begin();
        Ok(())
    }

    /// Go `executeSavepoint`'s `Txn(true)` and `GetMemBuffer().Checkpoint()`:
    /// activates a pending `autocommit = 0` transaction and marks its
    /// membuffer. `None` when no transaction is open (autocommit).
    pub(crate) fn savepoint_checkpoint(
        &mut self,
        session: &mut Session,
    ) -> Result<Option<BufferCheckpoint>, DriverError> {
        let resource_group = session.current_resource_group().to_owned();
        self.txn
            .savepoint_checkpoint(session, &resource_group, self.follower.schema_version())
            .map_err(DriverError::from)
    }

    /// Go `RollbackMemDBToCheckpoint`.
    pub(crate) fn rollback_to_checkpoint(&mut self, checkpoint: &BufferCheckpoint) {
        self.txn.rollback_mem_db_to_checkpoint(checkpoint);
    }
}

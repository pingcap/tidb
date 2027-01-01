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

//! Go `pkg/kv/fault_injection.go`: a [`Storage`] whose transactions and
//! snapshots answer configured errors.

use std::sync::Arc;

use tidb_gocontext::Context;
use tidb_goruntime::sync::RwLock;

use crate::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use crate::kv_storage::{HelperStorage, Storage, Transaction};
use crate::storage::StorageError;
use crate::Error;

#[derive(Debug, Default)]
struct InjectionState {
    get_error: Option<tidb_terror::TerrorError>,
    commit_error: Option<tidb_terror::TerrorError>,
}

/// Go `InjectionConfig`; a clone is the same configuration, as Go's pointer.
#[derive(Clone, Debug, Default)]
pub struct InjectionConfig(Arc<RwLock<InjectionState>>);

impl InjectionConfig {
    /// Go `SetGetError`: every read answers `error`; `None` clears it.
    pub fn set_get_error(&self, error: Option<tidb_terror::TerrorError>) {
        self.0.write().expect("injection config lock poisoned").get_error = error;
    }

    /// Go `SetCommitError`: every commit answers `error`; `None` clears it.
    pub fn set_commit_error(&self, error: Option<tidb_terror::TerrorError>) {
        self.0.write().expect("injection config lock poisoned").commit_error = error;
    }

    fn get_error(&self) -> Result<(), Error> {
        match &self.0.read().expect("injection config lock poisoned").get_error {
            Some(error) => Err(error.clone().into()),
            None => Ok(()),
        }
    }

    fn commit_error(&self) -> Result<(), Error> {
        match &self.0.read().expect("injection config lock poisoned").commit_error {
            Some(error) => Err(error.clone().into()),
            None => Ok(()),
        }
    }
}

/// Go `InjectedStore`: wraps a [`Storage`] with injections.
pub struct InjectedStore<S> {
    storage: S,
    cfg: InjectionConfig,
}

/// Go `NewInjectedStore`.
#[must_use]
pub fn new_injected_store<S: Storage>(store: S, cfg: &InjectionConfig) -> InjectedStore<S> {
    InjectedStore { storage: store, cfg: cfg.clone() }
}

impl<S: Storage> InjectedStore<S> {
    fn wrap(&self, transaction: Box<dyn Transaction>) -> Box<dyn Transaction> {
        Box::new(InjectedTransaction { transaction, cfg: self.cfg.clone() })
    }
}

impl<S: Storage> Storage for InjectedStore<S> {
    fn get_oracle(&self) -> &dyn crate::kv_storage::Oracle {
        self.storage.get_oracle()
    }

    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.storage.get_min_safe_ts(txn_scope)
    }

    fn get_mem_cache(&self) -> Option<&std::sync::Arc<crate::CacheDb>> {
        self.storage.get_mem_cache()
    }

    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        self.storage.get_lock_waits()
    }

    fn get_cluster_id(&self) -> u64 {
        self.storage.get_cluster_id()
    }

    fn get_codec(&self) -> tikv_client::request::Keyspace {
        self.storage.get_codec()
    }

    fn get_keyspace(&self) -> &str {
        self.storage.get_keyspace()
    }

    fn get_pd_client(&self) -> Option<&dyn crate::pd_client::PdClient> {
        self.storage.get_pd_client()
    }

    fn get_client(&self) -> Option<Arc<dyn crate::Client>> {
        self.storage.get_client()
    }

    fn as_helper_storage(&self) -> Option<&dyn HelperStorage> {
        self.storage.as_helper_storage()
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        self.storage.as_any()
    }

    fn begin(&self) -> Result<Box<dyn Transaction>, Error> {
        self.storage.begin().map(|transaction| self.wrap(transaction))
    }

    fn current_version(&self) -> Result<u64, Error> {
        self.storage.current_version()
    }

    fn get_snapshot(&self, ver: u64) -> Arc<dyn ClusterSnapshot> {
        Arc::new(InjectedSnapshot { snapshot: self.storage.get_snapshot(ver), cfg: self.cfg.clone() })
    }
}

/// Go `InjectedSnapshot`.
#[derive(Debug)]
struct InjectedSnapshot {
    snapshot: Arc<dyn ClusterSnapshot>,
    cfg: InjectionConfig,
}

impl InjectedSnapshot {
    fn get_error(&self) -> Result<(), StorageError> {
        self.cfg.get_error().map_err(StorageError::from_kv_error)
    }
}

impl ClusterSnapshot for InjectedSnapshot {
    fn set_snapshot_read_options(&self, options: crate::SnapshotReadOptions) {
        self.snapshot.set_snapshot_read_options(options);
    }

    fn set_request_source(&self, source: &crate::RequestSource) {
        self.snapshot.set_request_source(source);
    }

    fn get(&self, key: &crate::Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.get_error()?;
        self.snapshot.get(key)
    }

    fn batch_get(&self, keys: &[crate::Key]) -> Result<SnapshotPairs, StorageError> {
        self.get_error()?;
        self.snapshot.batch_get(keys)
    }

    fn scan(&self, start: &crate::Key, end: &crate::Key, limit: Option<usize>) -> Result<SnapshotPairs, StorageError> {
        self.snapshot.scan(start, end, limit)
    }

    fn start_ts(&self) -> u64 {
        self.snapshot.start_ts()
    }
}

/// Go `InjectedTransaction`.
struct InjectedTransaction {
    transaction: Box<dyn Transaction>,
    cfg: InjectionConfig,
}

impl Transaction for InjectedTransaction {
    fn start_ts(&self) -> u64 {
        self.transaction.start_ts()
    }

    fn set_request_source(&mut self, source: &crate::RequestSource) {
        self.transaction.set_request_source(source);
    }

    fn set_write_level(&mut self, level: crate::TxnWriteLevel) {
        self.transaction.set_write_level(level);
    }

    fn set_resource_group_name(&mut self, name: &str) {
        self.transaction.set_resource_group_name(name);
    }

    fn add_rpc_interceptor(&mut self, interceptor: tikv_client::RpcInterceptorHandle) {
        self.transaction.add_rpc_interceptor(interceptor);
    }

    fn set_snapshot_runtime_stats(&mut self, stats: crate::SnapshotRuntimeStatsHandle) {
        self.transaction.set_snapshot_runtime_stats(stats);
    }

    fn set_commit_details(&mut self, slot: tikv_client::util::SharedCommitDetails) {
        self.transaction.set_commit_details(slot);
    }

    fn get(&mut self, key: &[u8], call: &Context) -> Result<Option<Vec<u8>>, Error> {
        self.cfg.get_error()?;
        self.transaction.get(key, call)
    }

    fn batch_get(&mut self, keys: &[Vec<u8>], call: &Context) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        self.cfg.get_error()?;
        self.transaction.batch_get(keys, call)
    }

    fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        self.transaction.scan(start, end, limit, call)
    }

    fn stage(&mut self, mutation: crate::transaction::BufferMutation) -> Result<(), Error> {
        self.transaction.stage(mutation)
    }

    fn commit(self: Box<Self>, call: &Context) -> Result<u64, Error> {
        self.cfg.commit_error()?;
        self.transaction.commit(call)
    }

    fn rollback(self: Box<Self>) -> Result<(), Error> {
        self.transaction.rollback()
    }
}

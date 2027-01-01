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

//! Go `pkg/kv`'s `Storage` and `Transaction`. The store driver implements
//! them; packages below it read and write through them, as Go's `meta/autoid`
//! does through `kv.Storage`.

use crate::transaction::{
    BufferMutation,
};

/// Go `kv.Transaction`. Its reads see what it wrote.
pub trait Transaction: Send {
    /// Go `StartTS`.
    fn start_ts(&self) -> u64;

    /// Go `SetOption(kv.RequestSourceInternal / kv.RequestSourceType /
    /// kv.ExplicitRequestSourceType, ...)`.
    fn set_request_source(&mut self, _source: &crate::RequestSource) {}

    /// Go `SetOption(kv.Priority, ...)` and `SetDiskFullOpt(...)`.
    fn set_write_level(&mut self, _level: crate::TxnWriteLevel) {}

    /// Go `SetOption(kv.ResourceGroupName, name)`: the group of the
    /// transaction's requests.
    fn set_resource_group_name(&mut self, _name: &str) {}

    /// Go `SetOption(kv.ResourceGroupTagger, tagger)`: Top SQL's tag of the
    /// transaction's requests.
    fn set_resource_group_tagger(&mut self, _tagger: &crate::StatementResourceGroupTagger) {}

    /// Go `SetOption(kv.RPCInterceptor, interceptor)`: it wraps every request
    /// the transaction sends.
    fn add_rpc_interceptor(&mut self, _interceptor: tikv_client::RpcInterceptorHandle) {}

    /// Go `SetOption(kv.SizeLimits, ...)` of the entry limit alone, the total
    /// staying `kv.TxnTotalSizeLimit`.
    fn set_entry_size_limit(&mut self, _limit: u64) {}

    /// Go `SetOption(kv.TxnSource, source)`.
    fn set_txn_source(&mut self, _source: u64) {}

    /// The transaction as the table layer reads and writes it: Go's table
    /// methods take the `kv.Transaction` itself.
    fn table_storage(&mut self) -> Result<Box<dyn crate::storage::TableStorage>, crate::Error> {
        Err("this transaction holds no tables".into())
    }

    /// Go `SetOption(kv.CollectRuntimeStats, stats)`: the snapshot's reads
    /// also collect their RPCs into `stats`.
    fn set_snapshot_runtime_stats(&mut self, _stats: crate::SnapshotRuntimeStatsHandle) {}

    /// Go `ctx.Value(util.CommitDetailCtxKey)` for `Commit`: the commit
    /// publishes its details into `slot`.
    fn set_commit_details(&mut self, _slot: tikv_client::util::SharedCommitDetails) {}

    /// Go `SetOption(kv.SchemaChecker, checker)`: the commit asks it whether
    /// the schema the transaction was planned against is still in force.
    fn set_schema_lease_checker(
        &mut self,
        _checker: std::sync::Arc<dyn crate::transaction::SchemaLeaseChecker>,
        _schema_ver: i64,
    ) {
    }

    /// Go `SetOption(kv.EnableAsyncCommit, enable)`.
    fn set_enable_async_commit(&mut self, _enable: bool) {}

    /// Go `SetOption(kv.Enable1PC, enable)`.
    fn set_enable_1pc(&mut self, _enable: bool) {}

    /// Go `SetOption(kv.PrewriteEncounterLockPolicy, policy)`.
    fn set_prewrite_encounter_lock_policy(&mut self, _policy: tikv_client::PrewriteEncounterLockPolicy) {}

    /// Go `SetOption(kv.CommitTSUpperBoundCheck, check)`: the commit fails on
    /// a commit timestamp the check refuses.
    fn set_commit_ts_upper_bound_check(&mut self, _check: std::sync::Arc<dyn Fn(u64) -> bool + Send + Sync>) {}

    /// The statement's ctx values for the transaction's requests (Go's
    /// `RUDetails`, `ExecDetails` and taggers).
    fn set_statement_kv_context(&mut self, _context: crate::StatementKvContextCell) {}

    /// Go `newLockCtx`'s assertion level of the running statement, which says
    /// whether its locks check that their keys exist.
    fn set_statement_assertion_level(&mut self, _level: tidb_proto::KvrpcAssertionLevel) {}

    /// Go `GetSnapshot().SetOption(...)`: the statement's settings of the
    /// transaction's reads.
    fn set_snapshot_read_options(&mut self, _options: &crate::SnapshotReadOptions) {}

    /// Go `SetOption(kv.SnapshotTS, ts)` of a READ COMMITTED statement: its
    /// reads ask the store again, at whatever timestamp.
    fn reset_statement_reads(&mut self) {}

    /// Go `IsReadOnly`: the transaction wrote and locked nothing.
    fn is_read_only(&self) -> bool {
        false
    }

    /// Go `IsPessimistic`.
    fn is_pessimistic(&self) -> bool {
        false
    }

    /// Go `GetMemBuffer`, held weakly: it ends with the transaction. `None`
    /// for a transaction that stages nothing.
    fn get_mem_buffer(&mut self) -> Option<std::sync::Weak<tikv_client::transaction::unionstore::MemDb>> {
        None
    }

    /// Where Go's `CacheTableInfo` of the transaction's writers puts the
    /// tables, which name a duplicate the transaction meets.
    fn set_table_info_cache(&mut self, _cache: crate::table_info_cache::TableInfoCache) {}

    /// Go `getSnapshotByTS`: what a statement reads at `read_ts`, the
    /// transaction's own writes included.
    fn snapshot_at(
        &mut self,
        _read_ts: u64,
    ) -> Result<std::sync::Arc<dyn crate::cluster_storage::ClusterSnapshot>, crate::Error> {
        Err("this transaction has no snapshot".into())
    }

    /// Go `GetSnapshot` at `read_ts`: the committed rows alone.
    fn get_snapshot(
        &mut self,
        read_ts: u64,
    ) -> Result<std::sync::Arc<dyn crate::cluster_storage::ClusterSnapshot>, crate::Error> {
        self.snapshot_at(read_ts)
    }

    /// Go `SnapshotRuntimeStats.GetCmdRPCCount` of the Get and BatchGet
    /// commands the transaction's snapshot sent.
    fn point_rpc_counts(&self) -> (u64, u64) {
        (0, 0)
    }

    /// Go `LockKeys(ctx, lockCtx, keys)`.
    fn lock_keys(&mut self, _lock_ctx: &mut crate::LockCtx, _keys: &[crate::Key]) -> Result<(), crate::Error> {
        Err("this transaction locks no keys".into())
    }

    /// Go `FairLockingController.StartFairLocking`.
    fn start_fair_locking(&mut self) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Go `FairLockingController.RetryFairLocking`.
    fn retry_fair_locking(&mut self) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Go `FairLockingController.CancelFairLocking`.
    fn cancel_fair_locking(&mut self) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Go `FairLockingController.DoneFairLocking`.
    fn done_fair_locking(&mut self) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Go `FairLockingController.IsInFairLockingMode`.
    fn is_in_fair_locking_mode(&self) -> bool {
        false
    }

    /// Go `Get`.
    fn get(
        &mut self,
        key: &[u8],
        _call: &tidb_gocontext::Context,
    ) -> Result<Option<Vec<u8>>, crate::Error> {
        let start_ts = self.start_ts();
        Ok(self.snapshot_at(start_ts)?.get(&crate::Key::from_bytes(key))?)
    }

    /// Go `BatchGet` as `BatchGetValue` answers it: the keys that exist, with
    /// their values.
    fn batch_get(
        &mut self,
        keys: &[Vec<u8>],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::Error> {
        let mut pairs = Vec::new();
        for key in keys {
            if let Some(value) = self.get(key, call)? {
                pairs.push((key.clone(), value));
            }
        }
        Ok(pairs)
    }

    /// Go `Iter(start, end)` drained, stopping after `limit` pairs when set.
    fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        _call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::Error> {
        let start_ts = self.start_ts();
        let (start, end) = (crate::Key::from_bytes(start), crate::Key::from_bytes(end));
        Ok(self.snapshot_at(start_ts)?.scan(&start, &end, limit)?)
    }

    /// A write into the transaction's MemBuffer with its flags and
    /// assertion (Go `GetMemBuffer().SetWithFlags` / `SetAssertion`, as the
    /// table layer writes).
    fn stage(&mut self, _mutation: BufferMutation) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Err("this transaction only reads".into())
    }

    /// Go `kv.Mutator.Set`.
    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.stage(BufferMutation::set(key, value)?)
    }

    /// Go `kv.Mutator.Delete`.
    fn delete(&mut self, key: Vec<u8>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.stage(BufferMutation::delete(key)?)
    }

    /// Go `Commit(ctx)` of what the MemBuffer holds, then `CommitTS()`. The
    /// error is Go's: callers test it with [`crate::is_txn_retryable_error`]
    /// and the other `pkg/kv` predicates, as Go's do.
    fn commit(self: Box<Self>, call: &tidb_gocontext::Context) -> Result<u64, Box<dyn std::error::Error + Send + Sync>>;

    /// Go `Rollback`.
    fn rollback(self: Box<Self>) -> Result<(), crate::Error> {
        Ok(())
    }
}

/// Go `helper.Storage` (`pkg/store/helper`): a TiKV-compatible store, with
/// the calls Go makes through its PD and TiKV clients.
pub trait HelperStorage: Storage + crate::tiflash_client::TiFlashClient {
    /// Go `GetLockResolver().Resolving()`: the locks the store's
    /// transactions are resolving now.
    fn resolving(&self) -> Vec<tikv_client::transaction::ResolvingLock>;

    /// Go `GetPDHTTPClient`; `None` for a store without a PD server.
    fn get_pd_http_client(&self) -> Option<tikv_client::pd_http::Client>;

    /// Go `GetPDClient().GetGCStatesClient(keyspaceID).GetGCState`.
    fn get_gc_state(&self) -> Result<crate::driver::gc::GcState, String>;

    /// Go `Helper.GetMvccByEncodedKeyWithTS`: the key's MVCC info at
    /// `start_ts`, resolving a lock it meets.
    fn get_mvcc_by_encoded_key_with_ts(
        &self,
        encoded_key: &[u8],
        start_ts: u64,
    ) -> Result<tikv_client::proto::kvrpcpb::MvccGetByKeyResponse, String>;
}

/// Go `oracle.Future`: a timestamp request already sent, answered by its wait.
pub type TimestampFuture = Box<dyn FnOnce() -> Result<u64, String> + Send>;

/// Go `oracle.Oracle` for the global transaction scope. Its methods refuse
/// for a store that has no oracle.
pub trait Oracle: Send + Sync {
    /// Go `GetTimestamp`.
    fn get_timestamp(&self) -> Result<u64, String> {
        self.get_timestamp_async()()
    }

    /// Go `GetTimestampAsync`: the request is sent now.
    fn get_timestamp_async(&self) -> TimestampFuture {
        Box::new(|| Err("the store has no timestamp oracle".to_owned()))
    }

    /// Go `GetStaleTimestamp(ctx, oracle.GlobalTxnScope, 0)`.
    fn get_stale_timestamp(&self) -> Result<u64, String> {
        Err("the store has no timestamp oracle".to_owned())
    }

    /// Go `ValidateReadTS(ctx, readTS, isStaleRead, oracle.GlobalTxnScope)`:
    /// refuses a timestamp PD has not given out yet. It is compared with the
    /// last timestamp seen, and PD is asked only about a newer one.
    fn validate_read_ts(&self, _read_ts: u64, _is_stale_read: bool) -> Result<(), String> {
        Err("the store has no timestamp oracle".to_owned())
    }

    /// Go `GetExternalTimestamp`.
    fn get_external_timestamp(&self) -> Result<u64, String> {
        Err("the store has no timestamp oracle".to_owned())
    }

    /// Go `SetExternalTimestamp`.
    fn set_external_timestamp(&self, _timestamp: u64) -> Result<(), String> {
        Err("the store has no timestamp oracle".to_owned())
    }
}

/// The oracle of a store without one.
struct NoOracle;

impl Oracle for NoOracle {}

/// Go `kv.Storage`.
pub trait Storage: Send + Sync {
    /// Go `GetOracle`.
    fn get_oracle(&self) -> &dyn Oracle {
        &NoOracle
    }

    /// Go `GetMinSafeTS`.
    fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
        0
    }

    /// Go `GetMemCache`; `None` for a storage that keeps none.
    fn get_mem_cache(&self) -> Option<&std::sync::Arc<crate::CacheDb>> {
        None
    }

    /// Go `GetLockWaits`.
    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        Ok(Vec::new())
    }

    /// Go `GetClusterID`.
    fn get_cluster_id(&self) -> u64 {
        0
    }

    /// Go `GetCodec`: how the store's keys and ranges are encoded.
    fn get_codec(&self) -> tikv_client::request::Keyspace {
        tikv_client::request::Keyspace::Disable
    }

    /// Go `GetKeyspace`: the name of the store's keyspace.
    fn get_keyspace(&self) -> &str {
        ""
    }

    /// Go `store.(kv.StorageWithPD).GetPDClient()`: `None` for a store
    /// without a PD server.
    fn get_pd_client(&self) -> Option<&dyn crate::pd_client::PdClient> {
        None
    }

    /// Go `GetClient`: `None` for a store without a coprocessor.
    fn get_client(&self) -> Option<std::sync::Arc<dyn crate::Client>> {
        None
    }

    /// Go `store.(helper.Storage)`: `None` for a store that is not one.
    fn as_helper_storage(&self) -> Option<&dyn HelperStorage> {
        None
    }

    /// Go's other type assertions on a store: the store itself, for a store
    /// that answers one.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// Go `Begin`: a writable transaction at a fresh timestamp.
    fn begin(&self) -> Result<Box<dyn Transaction>, crate::Error>;

    /// Go `CurrentVersion(kv.GlobalTxnScope)`.
    fn current_version(&self) -> Result<u64, crate::Error> {
        self.get_oracle().get_timestamp().map_err(crate::Error::from)
    }

    /// Go `GetSnapshot(kv.NewVersion(ver))`: every read of it is served at
    /// `ver`; `u64::MAX` (Go `kv.MaxVersion`) reads the latest rows.
    fn get_snapshot(&self, ver: u64) -> std::sync::Arc<dyn crate::cluster_storage::ClusterSnapshot>;
}

impl std::fmt::Debug for dyn Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Storage")
    }
}

/// A shared storage handle is the storage, as Go's `kv.Storage` interface
/// value is whatever pointer carries it.
impl<T: Storage + ?Sized> Storage for std::sync::Arc<T> {
    fn get_oracle(&self) -> &dyn Oracle {
        (**self).get_oracle()
    }

    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        (**self).get_min_safe_ts(txn_scope)
    }

    fn get_mem_cache(&self) -> Option<&std::sync::Arc<crate::CacheDb>> {
        (**self).get_mem_cache()
    }

    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        (**self).get_lock_waits()
    }

    fn get_cluster_id(&self) -> u64 {
        (**self).get_cluster_id()
    }

    fn get_codec(&self) -> tikv_client::request::Keyspace {
        (**self).get_codec()
    }

    fn get_keyspace(&self) -> &str {
        (**self).get_keyspace()
    }

    fn get_pd_client(&self) -> Option<&dyn crate::pd_client::PdClient> {
        (**self).get_pd_client()
    }

    fn get_client(&self) -> Option<std::sync::Arc<dyn crate::Client>> {
        (**self).get_client()
    }

    fn as_helper_storage(&self) -> Option<&dyn HelperStorage> {
        (**self).as_helper_storage()
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        (**self).as_any()
    }

    fn begin(&self) -> Result<Box<dyn Transaction>, crate::Error> {
        (**self).begin()
    }

    fn current_version(&self) -> Result<u64, crate::Error> {
        (**self).current_version()
    }

    fn get_snapshot(&self, ver: u64) -> std::sync::Arc<dyn crate::cluster_storage::ClusterSnapshot> {
        (**self).get_snapshot(ver)
    }
}

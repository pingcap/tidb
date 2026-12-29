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

/// The rows served by one snapshot region.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotScanRegion {
    /// Region that served these rows.
    pub region: tikv_client::RegionVerId,
    /// Exclusive region boundary observed by the response.
    pub end_key: Vec<u8>,
    /// Rows from this serving region.
    pub pairs: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Go `kv.Transaction`. Its reads see what it wrote.
pub trait Transaction: Send {
    /// Go `StartTS`.
    fn start_ts(&self) -> u64;

    /// Go `SetOption(kv.RequestSourceInternal / kv.RequestSourceType /
    /// kv.ExplicitRequestSourceType, ...)`.
    fn set_request_source(&mut self, source: &crate::RequestSource);

    /// Go `SetOption(kv.Priority, ...)` and `SetDiskFullOpt(...)`.
    fn set_write_level(&mut self, level: crate::TxnWriteLevel);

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
    fn set_snapshot_runtime_stats(&mut self, stats: crate::SnapshotRuntimeStatsHandle);

    /// Go `ctx.Value(util.CommitDetailCtxKey)` for `Commit`: the commit
    /// publishes its details into `slot`.
    fn set_commit_details(&mut self, slot: tikv_client::util::SharedCommitDetails);

    /// Go `Get`.
    fn get(
        &mut self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<Option<Vec<u8>>, crate::Error>;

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
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::Error>;

    /// [`Transaction::scan`] of `[start, end)` grouped by the regions that
    /// served it.
    fn scan_regions(
        &mut self,
        start: &[u8],
        end: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<SnapshotScanRegion>, crate::Error>;

    /// A write into the transaction's MemBuffer with its flags and
    /// assertion (Go `GetMemBuffer().SetWithFlags` / `SetAssertion`, as the
    /// table layer writes).
    fn stage(&mut self, mutation: BufferMutation) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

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
    fn rollback(self: Box<Self>) -> Result<(), crate::Error>;
}

/// Go `helper.Storage` (`pkg/store/helper`): a TiKV-compatible store, with
/// the calls Go makes through its PD and TiKV clients.
pub trait HelperStorage: crate::tiflash_client::TiFlashClient {
    /// Go `GetLockResolver().Resolving()`: the locks the store's
    /// transactions are resolving now.
    fn resolving(&self) -> Vec<tikv_client::transaction::ResolvingLock>;

    /// Go `GetPDHTTPClient`; `None` for a store without a PD server.
    fn get_pd_http_client(&self) -> Option<tikv_client::pd_http::Client>;

    /// The keyspace Go's `GetCodec` encodes keys and ranges in.
    fn keyspace(&self) -> tikv_client::request::Keyspace;

    /// Go `GetPDClient().GetGCStatesClient(keyspaceID).GetGCState`.
    fn get_gc_state(&self) -> Result<crate::driver::tikv_store::GcState, String>;

    /// Go `Helper.GetMvccByEncodedKeyWithTS`: the key's MVCC info at
    /// `start_ts`, resolving a lock it meets.
    fn get_mvcc_by_encoded_key_with_ts(
        &self,
        encoded_key: &[u8],
        start_ts: u64,
    ) -> Result<tikv_client::proto::kvrpcpb::MvccGetByKeyResponse, String>;
}

/// Go `pd.Client`, with the calls TiDB makes on `kv.StorageWithPD`'s
/// `GetPDClient`.
pub trait PdClient: Send + Sync {
    /// Go `LoadKeyspace`.
    fn load_keyspace(
        &self,
        ctx: &tidb_gocontext::Context,
        name: &str,
    ) -> Result<tikv_client::proto::keyspacepb::KeyspaceMeta, String>;

    /// Go `GetGCStatesClient(keyspaceID).SetGCBarrier`.
    fn set_gc_barrier(
        &self,
        ctx: &tidb_gocontext::Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: std::time::Duration,
    ) -> Result<(), String>;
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

    /// Go `GetLockWaits`.
    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        Ok(Vec::new())
    }

    /// Go `GetCodec().GetKeyspaceID()`: `tikv.NullspaceID` for API V1.
    fn keyspace_id(&self) -> u32 {
        u32::MAX
    }

    /// Go `GetKeyspace`: the name of the store's keyspace.
    fn get_keyspace(&self) -> &str {
        ""
    }

    /// Go `store.(kv.StorageWithPD).GetPDClient()`: `None` for a store
    /// without a PD server.
    fn get_pd_client(&self) -> Option<&dyn PdClient> {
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

    /// Go `GetSnapshot(CurrentVersion)`: a transaction at a fresh timestamp
    /// that may only read.
    fn begin_read_only(&self) -> Result<Box<dyn Transaction>, crate::Error>;

    /// Go `GetSnapshot(kv.NewVersion(startTS))`: a transaction at `start_ts`
    /// that may only read.
    fn begin_read_only_at(&self, start_ts: u64) -> Result<Box<dyn Transaction>, crate::Error>;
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

    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        (**self).get_lock_waits()
    }

    fn keyspace_id(&self) -> u32 {
        (**self).keyspace_id()
    }

    fn get_keyspace(&self) -> &str {
        (**self).get_keyspace()
    }

    fn get_pd_client(&self) -> Option<&dyn PdClient> {
        (**self).get_pd_client()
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

    fn begin_read_only(&self) -> Result<Box<dyn Transaction>, crate::Error> {
        (**self).begin_read_only()
    }

    fn begin_read_only_at(&self, start_ts: u64) -> Result<Box<dyn Transaction>, crate::Error> {
        (**self).begin_read_only_at(start_ts)
    }
}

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

/// Go `helper.Storage` (`pkg/store/helper`), narrowed to the one call its
/// `Helper` serves here: `GetMvccByEncodedKeyWithTS`.
pub trait HelperStorage: Send + Sync {
    /// Go `Helper.GetMvccByEncodedKeyWithTS`: the key's MVCC info at
    /// `start_ts`, resolving a lock it meets.
    fn get_mvcc_by_encoded_key_with_ts(
        &self,
        encoded_key: &[u8],
        start_ts: u64,
    ) -> Result<tikv_client::proto::kvrpcpb::MvccGetByKeyResponse, String>;
}

/// Go `kv.Storage`, narrowed to `Begin` and `GetSnapshot`.
pub trait Storage: Send + Sync {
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

// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Deriving a native transaction from the already-running process authorities.
//!
//! Go boundary: client-go's `txn.go` — `KVStore.Begin` allocates the `start_ts`
//! from PD and hands back a committer bound to the store's region cache and
//! transport. The native transaction owns its heartbeat lifecycle.

use std::sync::Arc;
use std::time::Duration;

use tikv_client::PdRpcClient;

use tidb_kv::driver::tikv_store::TikvStore;

use super::{CommitProtocol, TikvTxn};

/// Go `tikvStore` as the node's `kv.Storage`: `Begin`, `GetSnapshot` and the
/// coprocessor store over one `KVStore`. Every transaction, optimistic or
/// pessimistic, starts here; the session makes it pessimistic afterwards
/// (Go `txn.SetOption(kv.Pessimistic, true)`).
///
/// It holds the node's client-rust store, whose region cache, sender, lock
/// resolver, oracle, PD client and txn safe point every transaction it opens
/// shares.
pub struct TikvStorage<S: tikv_client::PdClient = PdRpcClient> {
    store: Arc<TikvStore<S>>,
    timeout: Duration,
    protocol: CommitProtocol,
    /// Resource group every transaction and direct MaxTS snapshot opened
    /// through this capability attaches to its TiKV request contexts.
    resource_group_name: Option<Arc<str>>,
    /// The same store as the coprocessor reads through it (Go's copr over
    /// the `KVStore`), for the reads this opener's users issue themselves --
    /// ANALYZE's sampling.
    cop_store: Arc<dyn tidb_copr::cop_store::NativeCopStore>,
}

impl<S: tikv_client::PdClient> Clone for TikvStorage<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            timeout: self.timeout,
            protocol: self.protocol,
            resource_group_name: self.resource_group_name.clone(),
            cop_store: Arc::clone(&self.cop_store),
        }
    }
}

impl<S: tikv_client::PdClient> TikvStorage<S> {
    /// The node's store for coprocessor reads.
    #[must_use]
    pub fn cop_store(&self) -> Option<&Arc<dyn tidb_copr::cop_store::NativeCopStore>> {
        Some(&self.cop_store)
    }

    /// The node's client-rust store (Go `tikvStore`'s `*tikv.KVStore`).
    #[must_use]
    pub fn store(&self) -> &TikvStore<S> {
        &self.store
    }
}

impl TikvStorage {
    /// The production opener over the node's store.
    pub fn from_process_capabilities(
        store: TikvStore,
        timeout: Duration,
    ) -> Result<Self, tidb_kv::Error> {
        Self::from_capabilities(store, timeout)
    }
}

/// The store a transaction opener runs on, under one name: any client-rust
/// PD client (a TiKV cluster's, or the embedded store's).
pub trait StoreClient: tikv_client::PdClient {}
impl<T: tikv_client::PdClient> StoreClient for T {}

impl<S> TikvStorage<S>
where
    S: StoreClient,
{
    /// The opener over `store`: timestamps from its oracle, PD through its
    /// PD client.
    pub fn from_capabilities(
        store: TikvStore<S>,
        timeout: Duration,
    ) -> Result<Self, tidb_kv::Error> {
        if store.cluster_id() == 0 {
            return Err("real optimistic 2PC requires a nonzero cluster ID".into());
        }
        // Go `store/driver/txn` imports `tablecodec`, whose `init` has run
        // before any transaction of this store tags a request.
        tidb_tablecodec::init();
        let store = Arc::new(store);
        let cop_store: Arc<dyn tidb_copr::cop_store::NativeCopStore> = Arc::clone(&store) as _;
        Ok(Self {
            store,
            timeout,
            protocol: CommitProtocol::two_phase_only(),
            resource_group_name: None,
            cop_store,
        })
    }

    /// Lets every transaction opened from here attempt `protocol`.
    ///
    /// The node resolves `@@tidb_enable_async_commit` / `@@tidb_enable_1pc`
    /// once, exactly as it resolves `@@tidb_pessimistic_txn_fair_locking`, so
    /// this is a property of the opener rather than an argument threaded
    /// through every call site that begins a transaction.
    #[must_use]
    pub const fn with_commit_protocol(mut self, protocol: CommitProtocol) -> Self {
        self.protocol = protocol;
        self
    }

    /// Returns the commit protocol inherited by transactions opened through
    /// this capability.
    #[must_use]
    pub const fn commit_protocol(&self) -> CommitProtocol {
        self.protocol
    }

    /// Assigns the SQL resource group inherited by every TiKV request opened
    /// through this capability.
    ///
    /// The opener is cloned per owning service, so configuring the SQL
    /// transaction tier does not silently relabel unrelated internal clients.
    #[must_use]
    pub fn with_resource_group_name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.resource_group_name = Some(name.into());
        self
    }

    /// Stable store identity in this process.
    #[must_use]
    pub fn authority_id(&self) -> u64 {
        self.store.authority_id()
    }

    /// The PD cluster this opener writes to, as PD itself names it.
    ///
    /// Never zero: [`Self::from_capabilities`] refuses a store whose PD
    /// client has not learned its cluster ID.
    #[must_use]
    pub fn cluster_id(&self) -> u64 {
        self.store.cluster_id()
    }

    /// Opens a transaction.
    pub fn begin(&self) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        self.begin_with_options(None, false, None)
    }

    /// [`Self::begin`] at a start timestamp from the oracle Go's
    /// `newOracleFuture` picks: the cached low-resolution one when
    /// `low_resolution`.
    pub fn begin_with_oracle(
        &self,
        low_resolution: bool,
    ) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        if !low_resolution {
            return self.begin();
        }
        let start_ts = self
            .store
            .get_low_resolution_timestamp_async()
            .wait()
            .map_err(tidb_kv::Error::from)?;
        self.begin_with_options(Some(start_ts), false, None)
    }

    /// Opens a writable transaction at a timestamp that has ALREADY been spent
    /// — the one the statement's own read is at — spending none of its own.
    ///
    /// This is what makes an implicit single-statement transaction a single
    /// transaction. Go allocates one timestamp for an autocommit DML and uses
    /// it for both halves: `pkg/sessiontxn/isolation/optimistic.go:45-46` points
    /// `getStmtReadTSFunc` *and* `getStmtForUpdateTSFunc` at `getTxnStartTS`,
    /// and client-go's `2pc.go` sets the committer's `startTS: txn.StartTS()`,
    /// which `prewrite.go` sends as `StartVersion`. Prewriting at a LATER
    /// timestamp than the read is not a slower version of the same thing: it is
    /// silent lost-update, because TiKV's conflict check compares a key's
    /// latest `commit_ts` against the *prewriting* transaction's `start_ts`, so
    /// a commit landing between the read and a fresh write timestamp is not a
    /// conflict TiKV can see and the stale value overwrites it with no error.
    ///
    /// `u64::MAX` is refused. It is not a timestamp — it is the direct MaxTS
    /// snapshot reader's marker for "the latest committed version", correct
    /// only for a read that never writes. Refusing it here is
    /// what makes "a max-ts read must not publish" a property of the only
    /// function that can turn a read timestamp into a write one, rather than a
    /// comment somewhere upstream.
    pub fn begin_at(
        &self,
        start_ts: u64,
    ) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        if start_ts == u64::MAX {
            return Err(tidb_kv::Error::from(
                "refusing to publish at the max-ts read marker: u64::MAX is the latest-committed \
                 read version, not a start timestamp a write may carry"
                    .to_owned(),
            ));
        }
        self.begin_with_options(Some(start_ts), false, None)
    }

    /// Go `txnFuture.wait` with `tikv.WithPipelinedTxn`: [`Self::begin_at`]
    /// as a pipelined transaction.
    pub fn begin_pipelined_at(
        &self,
        start_ts: u64,
        pipelined: tikv_client::PipelinedTxnOptions,
    ) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        self.begin_with_options(Some(start_ts), false, Some(pipelined))
    }

    /// Opens a transaction that may only read.
    ///
    /// The native snapshot option enforces read-only access.
    pub fn begin_read_only(&self) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        self.begin_with_options(None, true, None)
    }

    /// Dispatches an ordinary autocommit transaction's timestamp request
    /// without opening a worker-local transaction.
    ///
    /// Go stores the corresponding `oracle.Future` during transaction warmup
    /// (`sessiontxn/isolation/base.go`: `GetStore().GetOracle()
    /// .GetTimestampAsync`); a statement that never reaches storage can drop
    /// it without activating a transaction.
    ///
    /// `low_resolution` is Go `newOracleFuture`'s `UseLowResolutionTSO`
    /// branch: `GetLowResolutionTimestampAsync`.
    pub fn prepare_read_only_start_ts(
        &self,
        low_resolution: bool,
    ) -> Result<tidb_kv::driver::tikv_store::StoreTimestampFuture, tidb_kv::Error> {
        Ok(if low_resolution {
            self.store.get_low_resolution_timestamp_async()
        } else {
            self.store.get_timestamp_async()
        })
    }

    /// Opens a read-only transaction at a timestamp already obtained by
    /// [`Self::prepare_read_only_start_ts`].
    ///
    /// The native snapshot option enforces read-only access.
    pub fn begin_read_only_at(
        &self,
        start_ts: u64,
    ) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        self.begin_with_options(Some(start_ts), true, None)
    }

    /// Reads one point key at `u64::MAX` without activating a transaction.
    ///
    /// Go's optimistic provider returns `math.MaxUint64` directly for this
    /// plan shape; it does not call `Txn()`. The store's snapshot still owns
    /// region recovery, lock resolution, GC visibility and the call deadline.
    pub fn snapshot_get_at_max_ts(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
        options: &tidb_kv::SnapshotReadOptions,
    ) -> Result<(Option<Vec<u8>>, u64), tidb_kv::Error> {
        TikvTxn::max_ts_point_get(&self.store, options, self.resource_group_name.as_deref(), key, call)
    }

    /// Reads a bounded range at `u64::MAX` without activating a transaction.
    ///
    /// This is the range-shaped companion to [`Self::snapshot_get_at_max_ts`]
    /// used by a statement that is proven to return at most one row.
    pub fn snapshot_scan_at_max_ts(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: Option<usize>,
        call: &tidb_gocontext::Context,
        options: &tidb_kv::SnapshotReadOptions,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.max_ts_snapshot(options).scan(start_key, end_key, limit, call)
    }

    /// Go `store.GetSnapshot(kv.MaxVersion)`: no transaction is opened.
    fn max_ts_snapshot(&self, options: &tidb_kv::SnapshotReadOptions) -> crate::transaction::snapshot::TikvSnapshot<S> {
        TikvTxn::max_ts_snapshot(&self.store, options, self.resource_group_name.as_deref())
    }

    /// Go `tikvStore.Begin(opts...)`: `KVStore.Begin` under its options
    /// (`tikv.WithStartTS`, a pipelined transaction), then `NewTiKVTxn`. A
    /// `start_ts` of `None` spends one timestamp from the store's oracle;
    /// `Some` uses the supplied one and spends none.
    fn begin_with_options(
        &self,
        start_ts: Option<u64>,
        read_only: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
    ) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        let start_ts = match start_ts {
            Some(start_ts) => start_ts,
            // Go `KVStore.Begin`: `getTimestampWithRetry` on a
            // `TsoMaxBackoff` Backoffer.
            None => self
                .store
                .current_timestamp()
                .map_err(tidb_kv::Error::from)?,
        };
        if start_ts == 0 {
            return Err(tidb_kv::Error::from(
                "PD returned zero start timestamp".to_owned(),
            ));
        }
        let mut transaction =
            TikvTxn::new_opened_with(&self.store, start_ts, read_only, pipelined, self.authority_id())?;
        transaction.set_commit_protocol(self.protocol);
        if let Some(resource_group_name) = self.resource_group_name.as_deref() {
            transaction.set_resource_group_name(resource_group_name);
        }
        Ok(transaction)
    }
}

/// Go `tikvStore.GetOracle()`.
impl<S> tidb_kv::kv_storage::Oracle for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn get_timestamp_async(&self) -> tidb_kv::kv_storage::TimestampFuture {
        let future = self.store.get_timestamp_async();
        Box::new(move || future.wait())
    }

    fn get_stale_timestamp(&self) -> Result<u64, String> {
        let oracle = self.store.store().get_oracle();
        self.store
            .block_on(async move { oracle.get_stale_timestamp(tikv_client::oracle::GLOBAL_TXN_SCOPE, 0).await })
            .map_err(|error| error.to_string())
    }

    fn get_external_timestamp(&self) -> Result<u64, String> {
        let oracle = self.store.store().get_oracle();
        self.store.block_on(async move { oracle.get_external_timestamp().await }).map_err(|error| error.to_string())
    }

    fn set_external_timestamp(&self, timestamp: u64) -> Result<(), String> {
        let oracle = self.store.store().get_oracle();
        self.store
            .block_on(async move { oracle.set_external_timestamp(timestamp).await })
            .map_err(|error| error.to_string())
    }
}

impl<S> tidb_kv::tiflash_client::TiFlashClient for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn get_tiflash_system_table(&self, address: &str, sql: &str, timeout: Duration) -> Result<Vec<u8>, String> {
        self.store.get_tiflash_system_table(address, sql, timeout)
    }

    fn compact(
        &self,
        ctx: &tidb_gocontext::Context,
        address: &str,
        request: tikv_client::proto::kvrpcpb::CompactRequest,
        timeout: Duration,
    ) -> Result<tikv_client::proto::kvrpcpb::CompactResponse, tikv_client::Error> {
        self.store.compact(ctx, address, request, timeout)
    }

    fn keyspace_id(&self) -> u32 {
        tidb_kv::kv_storage::Storage::keyspace_id(self)
    }
}

/// Go `tikvStore` as `helper.Storage`.
impl<S> tidb_kv::kv_storage::HelperStorage for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn get_mvcc_by_encoded_key_with_ts(
        &self,
        encoded_key: &[u8],
        start_ts: u64,
    ) -> Result<tikv_client::proto::kvrpcpb::MvccGetByKeyResponse, String> {
        tidb_kv::tikv_region_store::TikvRegionStore::new(TikvStore::clone(&self.store), Vec::new())
            .mvcc_get_by_key_with_ts(encoded_key, start_ts)
    }

    fn resolving(&self) -> Vec<tikv_client::transaction::ResolvingLock> {
        self.store.resolving_locks()
    }

    fn get_pd_http_client(&self) -> Option<tikv_client::pd_http::Client> {
        self.store.pd_http_client()
    }

    fn keyspace(&self) -> tikv_client::request::Keyspace {
        self.store.store().keyspace()
    }

    fn get_gc_state(&self) -> Result<tidb_kv::driver::tikv_store::GcState, String> {
        self.store.get_gc_state()
    }
}

/// Go `tikvStore.GetPDClient()`.
impl<S> tidb_kv::kv_storage::PdClient for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn load_keyspace(
        &self,
        ctx: &tidb_gocontext::Context,
        name: &str,
    ) -> Result<tikv_client::proto::keyspacepb::KeyspaceMeta, String> {
        let pd = self.store.store().pd_client();
        self.store
            .block_on(ctx.under(tikv_client::PdClient::load_keyspace(pd.as_ref(), name)))
            .map_err(|ended| ended.to_string())?
            .map_err(|error| error.to_string())
    }

    fn set_gc_barrier(
        &self,
        ctx: &tidb_gocontext::Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: Duration,
    ) -> Result<(), String> {
        let pd = self.store.store().pd_client();
        let set = tikv_client::PdClient::set_keyspace_gc_barrier(pd, keyspace_id, barrier_id, barrier_ts, ttl);
        self.store
            .block_on(ctx.under(set))
            .map_err(|ended| ended.to_string())?
            .map(drop)
            .map_err(|error| error.to_string())
    }
}

/// Go `tikvStore` as `kv.Storage`.
impl<S> tidb_kv::kv_storage::Storage for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn get_oracle(&self) -> &dyn tidb_kv::kv_storage::Oracle {
        self
    }

    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.store.get_min_safe_ts(txn_scope)
    }

    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        self.store.get_lock_waits()
    }

    fn keyspace_id(&self) -> u32 {
        self.store.store().keyspace().context_keyspace_id().unwrap_or(u32::MAX)
    }

    fn get_keyspace(&self) -> &str {
        self.store.get_keyspace()
    }

    fn get_pd_client(&self) -> Option<&dyn tidb_kv::kv_storage::PdClient> {
        Some(self)
    }

    fn as_helper_storage(&self) -> Option<&dyn tidb_kv::kv_storage::HelperStorage> {
        Some(self)
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn begin(
        &self,
    ) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, tidb_kv::Error> {
        Ok(TikvStorage::begin(self)?)
    }

    fn begin_read_only(
        &self,
    ) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, tidb_kv::Error> {
        Ok(TikvStorage::begin_read_only(self)?)
    }

    fn begin_read_only_at(
        &self,
        start_ts: u64,
    ) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, tidb_kv::Error> {
        Ok(TikvStorage::begin_read_only_at(self, start_ts)?)
    }
}

/// Go `tikvTxn` as `kv.Transaction`.
impl<S> tidb_kv::kv_storage::Transaction for TikvTxn<S>
where
    S: StoreClient + 'static,
{
    fn start_ts(&self) -> u64 {
        TikvTxn::start_ts(self)
    }

    fn set_request_source(&mut self, source: &tidb_kv::RequestSource) {
        TikvTxn::set_request_source(self, source);
    }

    fn set_write_level(&mut self, level: tidb_kv::TxnWriteLevel) {
        TikvTxn::set_write_level(self, level);
    }

    fn set_resource_group_name(&mut self, name: &str) {
        TikvTxn::set_resource_group_name(self, name);
    }

    fn set_resource_group_tagger(&mut self, tagger: &tidb_kv::StatementResourceGroupTagger) {
        TikvTxn::set_resource_group_tagger(self, tagger);
    }

    fn add_rpc_interceptor(&mut self, interceptor: tikv_client::RpcInterceptorHandle) {
        TikvTxn::add_rpc_interceptor(self, interceptor);
    }

    fn set_entry_size_limit(&mut self, limit: u64) {
        TikvTxn::set_entry_size_limit(self, limit);
    }

    fn set_txn_source(&mut self, source: u64) {
        TikvTxn::set_txn_source(self, source);
    }

    fn table_storage(&mut self) -> Result<Box<dyn tidb_kv::storage::TableStorage>, tidb_kv::Error> {
        let buffer = crate::cluster_storage::MutationBuffer::new();
        buffer.bind_native(TikvTxn::start_ts(self), |_| Some(Arc::downgrade(self.mem_buffer())));
        self.set_idx_name_cache(buffer.table_info_cache());
        Ok(Box::new(crate::cluster_storage::ClusterTableStorage::new(buffer, Arc::new(self.snapshot()))))
    }

    fn set_snapshot_runtime_stats(&mut self, stats: tidb_kv::SnapshotRuntimeStatsHandle) {
        TikvTxn::set_snapshot_runtime_stats(self, Some(stats.0));
    }

    fn set_commit_details(&mut self, slot: tikv_client::util::SharedCommitDetails) {
        TikvTxn::set_commit_details(self, slot);
    }

    fn get(
        &mut self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<Option<Vec<u8>>, tidb_kv::Error> {
        self.snapshot_get(key, call).map(|result| result.value)
    }

    fn batch_get(
        &mut self,
        keys: &[Vec<u8>],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.snapshot_batch_get(keys, call)
    }

    fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.snapshot_scan(start, end, limit, call)
    }

    fn scan_regions(
        &mut self,
        start: &[u8],
        end: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<tidb_kv::kv_storage::SnapshotScanRegion>, tidb_kv::Error> {
        self.snapshot_scan_regions(start, end, call)
    }

    fn stage(
        &mut self,
        mutation: tidb_kv::transaction::BufferMutation,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.stage_mutations(vec![mutation])
    }

    fn commit(
        mut self: Box<Self>,
        call: &tidb_gocontext::Context,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        TikvTxn::commit(&mut self, call)
    }

    fn rollback(self: Box<Self>) -> Result<(), tidb_kv::Error> {
        TikvTxn::rollback(*self)
    }
}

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
use crate::transaction::snapshot::TikvSnapshot;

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
    /// Go `tikvStore.coprStore`.
    copr_store: Arc<tidb_copr::store::Store<S>>,
    /// client-go `KVStore.pdClient`.
    pd_client: Arc<tidb_kv::pd_client::CodecPdClient>,
}

/// client-go `TxnOptions`.
#[derive(Default)]
pub struct TxnOptions {
    /// `tikv.WithStartTS`; without it the store's oracle is asked for one.
    pub start_ts: Option<u64>,
    /// `tikv.WithPipelinedTxn`.
    pub pipelined: Option<tikv_client::PipelinedTxnOptions>,
}

impl<S: tikv_client::PdClient> Clone for TikvStorage<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            timeout: self.timeout,
            protocol: self.protocol,
            resource_group_name: self.resource_group_name.clone(),
            copr_store: Arc::clone(&self.copr_store),
            pd_client: Arc::clone(&self.pd_client),
        }
    }
}

impl<S: tikv_client::PdClient> TikvStorage<S> {
    /// The store timeout shared by the DDL step and its placement journal.
    #[must_use]
    pub fn rpc_timeout(&self) -> Duration { self.timeout }

    /// The node's store for coprocessor reads.
    #[must_use]
    pub fn copr_store(&self) -> &Arc<tidb_copr::store::Store<S>> {
        &self.copr_store
    }

    /// The node's client-rust store (Go `tikvStore`'s `*tikv.KVStore`).
    #[must_use]
    pub fn store(&self) -> &TikvStore<S> {
        &self.store
    }

    /// Go `GetCodec().GetKeyspaceID()` of the store (`u32::MAX` for an
    /// API-V1 store): the keyspace whose min-start-ts report holds GC back
    /// for this opener's transactions.
    #[must_use]
    pub fn keyspace_id(&self) -> u32 {
        tidb_keyspace::KeyspaceCodec::keyspace_id(self.store.as_ref())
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
        let copr_cache = tidb_config::tikvcfg::get_global_config().tikv_client.copr_cache;
        let pd_client = Arc::new(tidb_kv::pd_client::CodecPdClient::new(Arc::clone(&store) as _, store.store().keyspace()));
        let copr_store = Arc::new(tidb_copr::store::Store::new(Arc::clone(&store), &copr_cache)?);
        Ok(Self {
            store,
            timeout,
            protocol: CommitProtocol::two_phase_only(),
            resource_group_name: None,
            copr_store,
            pd_client,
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
        self.begin_with_options(TxnOptions::default())
    }

    /// Go `newOracleFuture`: requests a start timestamp without opening a
    /// transaction, from the oracle's cache when `low_resolution`
    /// (`UseLowResolutionTSO`). A statement that never reaches the store
    /// drops it.
    pub fn new_oracle_future(&self, low_resolution: bool) -> tidb_kv::driver::tikv_store::StoreTimestampFuture {
        if low_resolution {
            self.store.get_low_resolution_timestamp_async()
        } else {
            self.store.get_timestamp_async()
        }
    }

    /// Go `tikvStore.GetSnapshot(ver)`: every read of it is served at `ver`.
    #[must_use]
    pub fn get_snapshot(&self, ver: u64) -> TikvSnapshot<S> {
        TikvSnapshot::get_snapshot(&self.store, ver, self.resource_group_name.as_deref())
    }

    /// Reads one point key at `u64::MAX` without activating a transaction.
    ///
    /// Go's optimistic provider returns `math.MaxUint64` directly for this
    /// plan shape; it does not call `Txn()`, and the point getter reads the
    /// store's snapshot at that timestamp (`GetSnapshotWithTS`). So does
    /// this: no transaction is opened and rolled back around the read. The
    /// store's snapshot still owns region recovery, lock resolution, GC
    /// visibility and the call deadline.
    pub fn snapshot_get_at_max_ts(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
        options: &tidb_kv::SnapshotReadOptions,
    ) -> Result<(Option<Vec<u8>>, u64), tidb_kv::Error> {
        crate::transaction::snapshot::max_ts_point_get(&self.store, options, self.resource_group_name.as_deref(), key, call)
    }

    /// Go `tikvStore.Begin(opts...)`: client-go `KVStore.Begin` under its
    /// options, then `NewTiKVTxn`.
    ///
    /// `u64::MAX` is refused: it is the
    /// version of the latest committed data, and a write prewritten at it
    /// could conflict with nothing.
    pub fn begin_with_options(&self, options: TxnOptions) -> Result<Box<TikvTxn<S>>, tidb_kv::Error> {
        let TxnOptions { start_ts, pipelined } = options;
        if start_ts == Some(u64::MAX) {
            return Err(tidb_kv::Error::from(
                "refusing to publish at the max-ts read marker: u64::MAX is the latest-committed \
                 read version, not a start timestamp a write may carry"
                    .to_owned(),
            ));
        }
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
            TikvTxn::new_opened(&self.store, start_ts, pipelined, self.authority_id())?;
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

    fn validate_read_ts(&self, read_ts: u64, is_stale_read: bool) -> Result<(), String> {
        let oracle = self.store.store().get_oracle();
        self.store
            .block_on(async move {
                oracle.validate_read_timestamp(read_ts, is_stale_read, &tikv_client::oracle::OracleOption::default()).await
            })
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
        self.store.store().keyspace().context_keyspace_id().unwrap_or(u32::MAX)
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
            .get_mvcc_by_encoded_key_with_ts(encoded_key, start_ts)
    }

    fn resolving(&self) -> Vec<tikv_client::transaction::ResolvingLock> {
        self.store.resolving_locks()
    }

    fn get_pd_http_client(&self) -> Option<tikv_client::pd_http::Client> {
        self.store.pd_http_client()
    }

    fn get_gc_state(&self) -> Result<tidb_kv::driver::gc::GcState, String> {
        self.store.get_gc_state()
    }
}

/// Go `tikvStore` as `kv.Storage`.
impl<S> tidb_kv::kv_storage::Storage for TikvStorage<S>
where
    S: StoreClient + 'static,
{
    fn keyspace_id(&self) -> u32 { TikvStorage::keyspace_id(self) }
    fn get_oracle(&self) -> &dyn tidb_kv::kv_storage::Oracle {
        self
    }

    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.store.get_min_safe_ts(txn_scope)
    }

    fn get_lock_waits(&self) -> Result<Vec<tidb_proto::KvrpcWaitForEntry>, String> {
        self.store.get_lock_waits()
    }

    fn get_cluster_id(&self) -> u64 {
        self.store.cluster_id()
    }

    fn get_codec(&self) -> tikv_client::request::Keyspace {
        self.store.store().keyspace()
    }

    fn get_keyspace(&self) -> &str {
        self.store.get_keyspace()
    }

    fn get_pd_client(&self) -> Option<&dyn tidb_kv::pd_client::PdClient> {
        Some(&*self.pd_client)
    }

    fn get_client(&self) -> Option<Arc<dyn tidb_kv::Client>> {
        Some(self.copr_store.get_client())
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

    fn current_version(&self) -> Result<u64, tidb_kv::Error> {
        self.store.current_timestamp().map_err(tidb_kv::Error::from)
    }

    fn get_snapshot(&self, ver: u64) -> Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot> {
        Arc::new(TikvStorage::get_snapshot(self, ver))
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
        Ok(Box::new(crate::cluster_storage::ClusterTableStorage::new(buffer, self.snapshot())))
    }

    fn set_snapshot_runtime_stats(&mut self, stats: tidb_kv::SnapshotRuntimeStatsHandle) {
        TikvTxn::set_runtime_stats(self, Some(stats.0));
    }

    fn set_commit_details(&mut self, slot: tikv_client::util::SharedCommitDetails) {
        TikvTxn::set_commit_details(self, slot);
    }

    fn set_schema_lease_checker(
        &mut self,
        checker: Arc<dyn tidb_kv::transaction::SchemaLeaseChecker>,
        schema_ver: i64,
    ) {
        TikvTxn::set_schema_lease_checker(self, checker, schema_ver);
    }

    fn set_enable_async_commit(&mut self, enable: bool) {
        self.kv_txn.inner_mut().set_enable_async_commit(enable);
    }

    fn set_enable_1pc(&mut self, enable: bool) {
        self.kv_txn.inner_mut().set_enable_one_pc(enable);
    }

    fn set_prewrite_encounter_lock_policy(&mut self, policy: tikv_client::PrewriteEncounterLockPolicy) {
        TikvTxn::set_prewrite_encounter_lock_policy(self, policy);
    }

    fn set_commit_ts_upper_bound_check(&mut self, check: Arc<dyn Fn(u64) -> bool + Send + Sync>) {
        TikvTxn::set_commit_ts_upper_bound_check(
            self,
            crate::session_commit_protocol::CommitTsUpperBoundCheck(check),
        );
    }

    fn set_statement_kv_context(&mut self, context: tidb_kv::StatementKvContextCell) {
        TikvTxn::set_statement_kv_context(self, context);
    }

    fn set_statement_assertion_level(&mut self, level: tidb_proto::KvrpcAssertionLevel) {
        TikvTxn::set_statement_assertion_level(self, level);
    }

    fn set_snapshot_read_options(&mut self, options: &tidb_kv::SnapshotReadOptions) {
        TikvTxn::set_snapshot_read_options(self, options);
    }

    fn reset_statement_reads(&mut self) {
        TikvTxn::reset_statement_reads(self);
    }

    fn is_read_only(&self) -> bool {
        self.kv_txn.inner().is_read_only()
    }

    fn is_pessimistic(&self) -> bool {
        TikvTxn::is_pessimistic(self)
    }

    fn get_mem_buffer(&mut self) -> Option<crate::cluster_storage::NativeMemDb> {
        Some(Arc::downgrade(self.mem_buffer()))
    }

    fn set_table_info_cache(&mut self, cache: tidb_kv::table_info_cache::TableInfoCache) {
        self.set_idx_name_cache(cache);
    }

    fn snapshot_at(
        &mut self,
        read_ts: u64,
    ) -> Result<Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot>, tidb_kv::Error> {
        Ok(TikvTxn::snapshot_at(self, read_ts))
    }

    fn get_snapshot(
        &mut self,
        read_ts: u64,
    ) -> Result<Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot>, tidb_kv::Error> {
        Ok(Arc::new(self.committed_snapshot(read_ts)))
    }

    fn point_rpc_counts(&self) -> (u64, u64) {
        self.snapshot_point_rpc_counts()
    }

    fn lock_keys(&mut self, lock_ctx: &mut tidb_kv::LockCtx, keys: &[tidb_kv::Key]) -> Result<(), tidb_kv::Error> {
        // Go's `LockKeys` runs on the statement's ctx, which carries no
        // deadline of its own: each lock RPC is bounded by the client's
        // request timeout.
        self.lock_keys_in_statement(lock_ctx, keys, &tidb_gocontext::Context::background())
    }

    fn start_fair_locking(&mut self) -> Result<(), tidb_kv::Error> {
        TikvTxn::start_fair_locking(self)
    }

    fn retry_fair_locking(&mut self) -> Result<(), tidb_kv::Error> {
        TikvTxn::retry_fair_locking(self)
    }

    fn cancel_fair_locking(&mut self) -> Result<(), tidb_kv::Error> {
        TikvTxn::cancel_fair_locking(self)
    }

    fn done_fair_locking(&mut self) -> Result<(), tidb_kv::Error> {
        TikvTxn::done_fair_locking(self)
    }

    fn is_in_fair_locking_mode(&self) -> bool {
        TikvTxn::is_in_fair_locking_mode(self)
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

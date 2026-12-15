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

//! Go `pkg/store/driver/txn/snapshot.go`: `tikvSnapshot`, the reads of a
//! transaction at one timestamp, which every reader at that timestamp
//! shares. A reader at another timestamp reads its own snapshot (Go
//! `getSnapshotByTS` -> `GetSnapshotWithTS`), never moves a shared one.

use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use tikv_client::PdClient;

use super::call_interceptor::CallSlot;
use super::client::TikvTxn;
use super::SnapshotGetResult;

/// The settings a statement installs on the snapshot (Go `SetOption` on
/// the `KVSnapshot`, which holds them under its `mu`).
#[derive(Default)]
pub(crate) struct SnapshotState {
    /// Go's statement ctx on the reads: the session's current statement
    /// `RUDetails`, taggers and caller ctx, read when a read is made.
    pub(crate) kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// The statement's RPC interceptor (Go `kv.RPCInterceptor`).
    pub(crate) rpc_interceptor: Option<tidb_kv::RpcInterceptorOption>,
    /// Go `kv.CollectRuntimeStats`: a point reader's own stats, collecting
    /// the snapshot's RPCs instead of the transaction's while set.
    pub(crate) reader_stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
}

/// Go `tikvSnapshot` over the transaction's union store: the reads of one
/// transaction, cloned by each reader and read through `&self`. A read takes
/// the settings lock only to copy what it needs, as Go's reads take
/// `KVSnapshot.mu`.
pub struct TikvSnapshot<S: PdClient> {
    union: tikv_client::SyncUnionStore<S>,
    /// Go's `ctx` for the transaction's RPCs.
    calls: CallSlot,
    /// The timestamp the snapshot reads at (Go `KVSnapshot.version`).
    read_ts: u64,
    start_ts: u64,
    stats: Arc<tikv_client::SnapshotRuntimeStats>,
    state: Arc<RwLock<SnapshotState>>,
}

impl<S: PdClient> Clone for TikvSnapshot<S> {
    fn clone(&self) -> Self {
        Self {
            union: self.union.clone(),
            calls: self.calls.clone(),
            read_ts: self.read_ts,
            start_ts: self.start_ts,
            stats: Arc::clone(&self.stats),
            state: Arc::clone(&self.state),
        }
    }
}

impl<S: PdClient> TikvSnapshot<S> {
    pub(crate) fn new(
        union: tikv_client::SyncUnionStore<S>,
        calls: CallSlot,
        start_ts: u64,
        stats: Arc<tikv_client::SnapshotRuntimeStats>,
    ) -> Self {
        Self {
            union,
            calls,
            read_ts: start_ts,
            start_ts,
            stats,
            state: Arc::default(),
        }
    }

    /// This transaction's reads at `read_ts` through `snapshot`, a snapshot
    /// at that version under the same MemDB, with the statement settings,
    /// calls and statistics of this one (Go `getSnapshotByTS`'s snapshot,
    /// which the statement's readers at that timestamp share).
    pub(crate) fn at(&self, snapshot: Arc<tikv_client::transaction::KvSnapshot<S>>, read_ts: u64) -> Self {
        Self {
            union: self.union.with_snapshot(snapshot),
            calls: self.calls.clone(),
            read_ts,
            start_ts: self.start_ts,
            stats: Arc::clone(&self.stats),
            state: Arc::clone(&self.state),
        }
    }

    /// The client snapshot this one reads through.
    pub(crate) fn kv_snapshot(&self) -> &Arc<tikv_client::transaction::KvSnapshot<S>> {
        self.union.inner().get_snapshot()
    }

    /// The timestamp this snapshot reads at.
    #[must_use]
    pub const fn read_ts(&self) -> u64 {
        self.read_ts
    }

    pub(crate) fn state(&self) -> RwLockWriteGuard<'_, SnapshotState> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn read_state(&self) -> RwLockReadGuard<'_, SnapshotState> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The start timestamp of the transaction the snapshot belongs to.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Installs a point reader's statistics (`None` returns collection to the
    /// transaction's own) and answers the statistics now active, or `None`
    /// when nothing changed.
    pub(crate) fn set_reader_stats(
        &self,
        stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
    ) -> Option<Arc<tikv_client::SnapshotRuntimeStats>> {
        let mut state = self.state();
        let unchanged = match (&state.reader_stats, &stats) {
            (Some(installed), Some(stats)) => Arc::ptr_eq(installed, stats),
            (None, None) => true,
            _ => false,
        };
        if unchanged {
            return None;
        }
        state.reader_stats = stats;
        Some(state.reader_stats.clone().unwrap_or_else(|| Arc::clone(&self.stats)))
    }

    /// The statistics the native snapshot collects into now.
    fn active_stats(&self) -> Arc<tikv_client::SnapshotRuntimeStats> {
        self.read_state()
            .reader_stats
            .clone()
            .unwrap_or_else(|| Arc::clone(&self.stats))
    }

    /// Physical Get and BatchGet counts reported by the native snapshot.
    pub fn snapshot_point_rpc_counts(&self) -> (u64, u64) {
        let stats = self.active_stats();
        (
            stats.rpc_count(tikv_client::SnapshotRpcCommand::Get),
            stats.rpc_count(tikv_client::SnapshotRpcCommand::BatchGet),
        )
    }

    /// Point-read response details when a point reader collects them.
    pub fn snapshot_point_response_stats(&self) -> tikv_client::PointResponseStats {
        let collecting = self.read_state().reader_stats.is_some();
        let mut stats = self.active_stats().point_response_stats();
        if !collecting {
            stats.invalidate();
        }
        stats
    }

    /// Runs one read of the union store with Go's `ctx`: the calling
    /// thread's span, under which a traced statement's client spans
    /// (`tikvSnapshot.get`, `regionRequest.SendReqCtx`) report.
    fn read<'a, F, T>(
        &'a self,
        operation: impl FnOnce(&'a tikv_client::UnionStore<S>) -> F,
    ) -> tikv_client::Result<T>
    where
        F: std::future::Future<Output = tikv_client::Result<T>> + 'a,
    {
        let span = tidb_tracing::current_span();
        self.union
            .block_on(move |store| tidb_kv::rpc::trace::with_span_ctx(span, operation(store)))
    }

    /// Prepares one read: Go passes the read the statement ctx (its deadline
    /// and interceptor, its `RUDetails`, `ExecDetails` and tagger, which
    /// `SetOption` installs on the `KVSnapshot`).
    fn prepare_read(&self, call: &tidb_gocontext::Context) {
        let (interceptor, context) = {
            let state = self.read_state();
            (
                state.rpc_interceptor.clone().unwrap_or_default(),
                state.kv_context.as_ref().map(|cell| cell.get()),
            )
        };
        self.calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, interceptor));
        apply_statement_values(self.union.inner().get_snapshot(), context.as_ref());
    }

    /// Go `tikvSnapshot.Get`: one key at this snapshot's timestamp.
    pub fn get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        self.prepare_read(call);
        let before = self.snapshot_point_rpc_counts().0;
        let value = self
            .read(|store| store.get(key.to_vec()))
            .map_err(TikvTxn::<S>::client_read_error)?;
        // The store checks the read against its txn safe point after it
        // returns (client-go `KVSnapshot.Get`'s `CheckVisibility`).
        Ok(SnapshotGetResult {
            start_ts: self.start_ts,
            value,
            rpc_count: self.snapshot_point_rpc_counts().0.saturating_sub(before),
        })
    }

    /// Go `tikvSnapshot.BatchGet` at this snapshot's timestamp.
    pub fn batch_get(
        &self,
        keys: &[Vec<u8>],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.prepare_read(call);
        Ok(self
            .read(|store| store.batch_get(keys.iter().cloned()))
            .map_err(TikvTxn::<S>::client_read_error)?
            .into_iter()
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect())
    }

    /// Go `tikvSnapshot.Iter` drained to `limit`, with cancellation shared
    /// across pages.
    pub fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        // Go Scanner bounds each page RPC independently while retaining the
        // caller's cancellation across the scan.
        let scan_call = call.without_deadline();
        self.prepare_read(&scan_call);
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let range = (
            Included(start.to_vec()),
            if end.is_empty() {
                Unbounded
            } else {
                Excluded(end.to_vec())
            },
        );
        let limit = limit.unwrap_or(u32::MAX as usize).min(u32::MAX as usize) as u32;
        Ok(self
            .read(|store| store.scan(range, limit, false))
            .map_err(TikvTxn::<S>::client_read_error)?
            .into_iter()
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect())
    }
}

/// The statement values a read installs on the client snapshot before it is
/// sent (Go `SetOption` of the statement's `RUDetails`, `ExecDetails`,
/// tagger and ctx on the `KVSnapshot`), and the process's async BatchGet
/// setting.
fn apply_statement_values<S: PdClient>(
    snapshot: &tikv_client::KvSnapshot<S>,
    context: Option<&tidb_kv::StatementKvContext>,
) {
    if let Some(context) = context {
        if let Some(caller) = &context.caller_context {
            snapshot.set_caller_context(caller.clone());
        }
        if let Some(ru_details) = &context.ru_details {
            snapshot.set_ru_details(Arc::clone(ru_details));
        }
        if let Some(exec_details) = &context.exec_details {
            snapshot.set_exec_details(Arc::clone(exec_details));
        }
        if let Some(tagger) = &context.resource_group_tagger {
            let tagger = Arc::clone(tagger);
            snapshot.set_resource_group_tagger(Some(Arc::new(
                move |request: &mut dyn tikv_client::tikv::Request| {
                    tagger().build(Some(&mut tidb_kv::ClientRequest(request)));
                },
            )));
        }
        if let Some(source_type) = &context.request_source_type {
            snapshot.set_request_source_type(source_type.clone());
        }
        if let Some(name) = &context.resource_group_name {
            snapshot.set_resource_group_name(name.clone());
        }
    }
    snapshot.set_enable_async_batch_get(
        tidb_config::config_tree::config::get_global_config()
            .performance
            .enable_async_batch_get,
    );
}

/// Go `GetSnapshotWithTS` for a reader outside any transaction (the
/// autocommit point get at `u64::MAX`): the store's snapshot at one
/// timestamp, with the statement's settings, read without opening and
/// rolling back a transaction around it.
///
/// It is configured exactly as a read-only transaction's snapshot at that
/// timestamp would be ([`TikvTxn::new_opened`], then
/// [`TikvTxn::set_snapshot_read_options`] and the resource group), and its
/// reads are [`TikvSnapshot::get`]'s: the same call binding, statement
/// values, span, client read and error mapping. Region recovery, lock
/// resolution, the txn safe point check and the call deadline stay the
/// client snapshot's.
pub(crate) struct StoreSnapshot<S: PdClient> {
    snapshot: tikv_client::SyncKvSnapshot<S>,
    /// Go's `ctx` for the snapshot's RPCs.
    calls: CallSlot,
    /// The statistics its RPCs collect into: the point reader's own when it
    /// supplied them, else the snapshot's own.
    stats: Arc<tikv_client::SnapshotRuntimeStats>,
    /// The statement's RPC interceptor (Go `kv.RPCInterceptor`).
    rpc_interceptor: Option<tidb_kv::RpcInterceptorOption>,
    /// The session's statement values, read when a read is made.
    kv_context: Option<tidb_kv::StatementKvContextCell>,
    read_ts: u64,
}

impl<S: PdClient> StoreSnapshot<S> {
    /// The store's snapshot at `read_ts` with `options`; `resource_group_name`
    /// is the opener's group, set after the options as
    /// `TxnResourceGroup::set_resource_group_name` sets it on a transaction
    /// (which drops the statement's RPC interceptor, as it does there).
    pub(crate) fn open(
        store: &tidb_kv::driver::tikv_store::TikvStore<S>,
        read_ts: u64,
        options: &tidb_kv::SnapshotReadOptions,
        resource_group_name: Option<&str>,
    ) -> Self {
        // `new_opened(.., read_only: true, ..)` begins an optimistic read-only
        // transaction; this is its snapshot.
        let snapshot = store.store().read_only_kv_snapshot(
            <tikv_client::Timestamp as tikv_client::TimestampExt>::from_version(read_ts),
        );
        let calls = CallSlot::default();
        // `begin_on`: the transaction's interceptor chain is the call slot's.
        snapshot.add_rpc_interceptor(calls.interceptor());
        // `from_kv_txn` collects into the snapshot's own statistics;
        // `set_snapshot_read_options` installs the point reader's instead.
        let stats = options.runtime_stats.as_ref().map_or_else(
            || Arc::new(tikv_client::SnapshotRuntimeStats::default()),
            |stats| Arc::clone(&stats.0),
        );
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&stats)));
        TikvTxn::<S>::apply_snapshot_read_options(&snapshot, options);
        let mut rpc_interceptor = Some(options.rpc_interceptor.clone());
        if let Some(name) = resource_group_name {
            snapshot.set_resource_group_name(name);
            rpc_interceptor = None;
        }
        Self {
            snapshot: tikv_client::SyncKvSnapshot::new(
                Arc::new(snapshot),
                Arc::clone(store.runtime()),
            ),
            calls,
            stats,
            rpc_interceptor,
            kv_context: options.kv_context.clone(),
            read_ts,
        }
    }

    /// Go `tikvSnapshot.Get`: one key at the snapshot's timestamp, as
    /// [`TikvSnapshot::get`] reads it.
    pub(crate) fn get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let interceptor = self.rpc_interceptor.clone().unwrap_or_default();
        self.calls
            .set(&tidb_kv::rpc::with_rpc_interceptor(call, interceptor));
        let context = self.kv_context.as_ref().map(|cell| cell.get());
        apply_statement_values(self.snapshot.inner(), context.as_ref());
        let before = self.stats.rpc_count(tikv_client::SnapshotRpcCommand::Get);
        let span = tidb_tracing::current_span();
        let value = self
            .snapshot
            .block_on(move |snapshot| {
                tidb_kv::rpc::trace::with_span_ctx(span, snapshot.get(key.to_vec()))
            })
            .map_err(TikvTxn::<S>::client_read_error)?;
        Ok(SnapshotGetResult {
            start_ts: self.read_ts,
            value,
            rpc_count: self
                .stats
                .rpc_count(tikv_client::SnapshotRpcCommand::Get)
                .saturating_sub(before),
        })
    }
}

#[cfg(test)]
mod store_snapshot_tests {
    use tidb_goruntime::sync::Mutex;

    use super::*;
    use tidb_kv::driver::tikv_store::TikvStore;
    use tikv_client::mock::mocktikv::{self, MockPdClient};
    use tikv_client::proto::kvrpcpb;

    /// A store over an in-process mock TiKV holding `k` = `v1`, and the
    /// mock's engine.
    fn store() -> (TikvStore<MockPdClient>, tikv_client::testutils::MockCluster) {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("current-thread runtime builds"),
        );
        let (_client, cluster, pd) =
            tikv_client::testutils::new_mock_tikv("", None).expect("in-memory mock TiKV opens");
        tikv_client::testutils::bootstrap_with_single_store(&cluster);
        let store = runtime
            .block_on(tikv_client::tikv::KvStore::new_with_pd_client(
                Arc::new(pd),
                Arc::new(tikv_client::tikv::MockSafePointKv::new()),
                tikv_client::Config::default(),
            ))
            .expect("a store over the mock PD");
        runtime
            .block_on(async {
                let mut writer = store.begin_optimistic().await?;
                writer.put(b"k".to_vec(), b"v1".to_vec()).await?;
                writer.commit().await.map(|_| ())
            })
            .expect("seed k");
        (TikvStore::new(runtime, store), cluster)
    }

    fn call() -> tidb_gocontext::Context {
        tidb_gocontext::Context::with_timeout(
            &tidb_gocontext::Context::background(),
            std::time::Duration::from_secs(5),
        )
        .0
    }

    /// The statement settings of a point get: its interceptor records each
    /// Get it sees; its statement values name a resource group and request
    /// source.
    fn options(seen: &Arc<Mutex<Vec<kvrpcpb::GetRequest>>>) -> tidb_kv::SnapshotReadOptions {
        let seen = Arc::clone(seen);
        options_with(tikv_client::new_rpc_interceptor(
            "record-gets",
            move |_, request, next| {
                if let Some(get) = request.as_any().downcast_ref::<kvrpcpb::GetRequest>() {
                    seen.lock().unwrap().push(get.clone());
                }
                next()
            },
        ))
    }

    /// [`options`] whose interceptor records every request it sees, lock
    /// resolution's included: its label, and for a Get the number of locks
    /// it tells TiKV are resolved (`Context.resolved_locks`).
    fn request_options(requests: &Arc<Mutex<Vec<String>>>) -> tidb_kv::SnapshotReadOptions {
        let requests = Arc::clone(requests);
        options_with(tikv_client::new_rpc_interceptor(
            "record-requests",
            move |_, request, next| {
                let resolved = request
                    .as_any()
                    .downcast_ref::<kvrpcpb::GetRequest>()
                    .map(|get| get.context.clone().unwrap_or_default().resolved_locks.len());
                requests.lock().unwrap().push(match resolved {
                    Some(resolved) => format!("{} resolved={resolved}", request.label()),
                    None => request.label().to_owned(),
                });
                next()
            },
        ))
    }

    fn options_with(
        interceptor: tikv_client::RpcInterceptorHandle,
    ) -> tidb_kv::SnapshotReadOptions {
        let kv_context = tidb_kv::StatementKvContextCell::default();
        kv_context.publish(tidb_kv::StatementKvContext {
            request_source_type: Some("leader".to_owned()),
            resource_group_name: Some("rg_stmt".to_owned()),
            ru_details: Some(Arc::new(tikv_client::RuDetails::default())),
            ..Default::default()
        });
        tidb_kv::SnapshotReadOptions {
            rpc_interceptor: tidb_kv::RpcInterceptorOption::new(interceptor),
            read_timeout_ms: 7,
            kv_context: Some(kv_context),
            runtime_stats: Some(tidb_kv::SnapshotRuntimeStatsHandle(Arc::default())),
            ..Default::default()
        }
    }

    /// The read the max-TS point get made before: a read-only transaction
    /// at `read_ts` (`max_ts_snapshot`), one snapshot Get, the rollback.
    fn read_through_a_transaction(
        store: &TikvStore<MockPdClient>,
        read_ts: u64,
        key: &[u8],
        options: &tidb_kv::SnapshotReadOptions,
        resource_group_name: Option<&str>,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let mut txn = TikvTxn::new_opened(store, read_ts, true, 0)?;
        txn.set_snapshot_read_options(options);
        if let Some(name) = resource_group_name {
            tidb_kv::new_txn::TxnResourceGroup::set_resource_group_name(&mut txn, name);
        }
        let result = txn.snapshot_get(key, &call());
        txn.rollback()?;
        result
    }

    /// The wire request with what differs between two sends of one Get
    /// (none of it the reader's setting) cleared.
    fn comparable(mut request: kvrpcpb::GetRequest) -> kvrpcpb::GetRequest {
        if let Some(context) = request.context.as_mut() {
            context.max_execution_duration_ms = 0;
        }
        request
    }

    /// Go `GetSnapshotWithTS` for the autocommit point get: the store
    /// snapshot sends the Get the read-only transaction sent -- the same
    /// context, timestamp and key through the same interceptors -- and
    /// answers the same value, RPC count and statistics.
    #[test]
    fn a_store_snapshot_reads_as_a_read_only_transaction_does() {
        let (store, _cluster) = store();
        let current = store.current_timestamp().unwrap();
        for read_ts in [u64::MAX, current] {
            for key in [&b"k"[..], b"missing"] {
                let via_txn = Arc::new(Mutex::new(Vec::new()));
                let txn_options = options(&via_txn);
                let old =
                    read_through_a_transaction(&store, read_ts, key, &txn_options, None).unwrap();
                let direct = Arc::new(Mutex::new(Vec::new()));
                let direct_options = options(&direct);
                let new = StoreSnapshot::open(&store, read_ts, &direct_options, None)
                    .get(key, &call())
                    .unwrap();
                assert_eq!(new, old);
                assert_eq!(new.rpc_count, 1);
                let via_txn = via_txn
                    .lock()
                    .unwrap()
                    .drain(..)
                    .map(comparable)
                    .collect::<Vec<_>>();
                let direct = direct
                    .lock()
                    .unwrap()
                    .drain(..)
                    .map(comparable)
                    .collect::<Vec<_>>();
                assert_eq!(direct.len(), 1);
                assert_eq!(direct, via_txn);
                let context = direct[0].context.clone().unwrap_or_default();
                assert_eq!(
                    context
                        .resource_control_context
                        .unwrap_or_default()
                        .resource_group_name,
                    "rg_stmt"
                );
                assert_eq!(direct[0].version, read_ts);
                let stats = |options: &tidb_kv::SnapshotReadOptions| {
                    options
                        .runtime_stats
                        .as_ref()
                        .unwrap()
                        .0
                        .rpc_count(tikv_client::SnapshotRpcCommand::Get)
                };
                assert_eq!(stats(&direct_options), 1);
                assert_eq!(stats(&txn_options), 1);
            }
        }
    }

    /// The opener's resource group replaces the statement's interceptor, on
    /// the store snapshot as on the transaction it replaces.
    #[test]
    fn the_openers_resource_group_drops_the_statement_interceptor_as_before() {
        let (store, _cluster) = store();
        let via_txn = Arc::new(Mutex::new(Vec::new()));
        let old = read_through_a_transaction(
            &store,
            u64::MAX,
            b"k",
            &options(&via_txn),
            Some("rg_opener"),
        )
        .unwrap();
        let direct = Arc::new(Mutex::new(Vec::new()));
        let new = StoreSnapshot::open(&store, u64::MAX, &options(&direct), Some("rg_opener"))
            .get(b"k", &call())
            .unwrap();
        assert_eq!(new, old);
        assert_eq!(new.value.as_deref(), Some(&b"v1"[..]));
        assert!(via_txn.lock().unwrap().is_empty());
        assert!(direct.lock().unwrap().is_empty());
    }

    /// A max-TS read of `k` that meets a secondary lock of an abandoned
    /// transaction (primary `p`, TTL 0): it checks the primary's status,
    /// which rolls the transaction back, and retries the Get with that lock
    /// marked resolved (Go `ResolveLocksForRead`), reading the committed
    /// value. Each path runs on its own store, so
    /// neither inherits the other's resolution; both answer the same value
    /// and RPC count after the same lock-resolution requests.
    #[test]
    fn a_store_snapshot_resolves_a_secondary_lock_as_the_transaction_read_does() {
        let read = |through_a_transaction: bool| {
            let (store, cluster) = store();
            let abandoned = store.current_timestamp().unwrap();
            assert!(mocktikv::must_prewrite(
                &cluster.engine(),
                &mocktikv::put_mutations(&[(b"p", b"vp"), (b"k", b"v2")]),
                "p",
                abandoned,
                0,
            ));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let options = request_options(&requests);
            let result = if through_a_transaction {
                read_through_a_transaction(&store, u64::MAX, b"k", &options, None)
            } else {
                StoreSnapshot::open(&store, u64::MAX, &options, None).get(b"k", &call())
            }
            .unwrap();
            let requests = requests.lock().unwrap().clone();
            (result, requests)
        };
        let (new, new_requests) = read(false);
        let (old, old_requests) = read(true);
        assert_eq!(new.value.as_deref(), Some(&b"v1"[..]));
        // The first Get met the lock; the read checked the primary, which
        // rolled the transaction back, and read again past the lock.
        assert_eq!(
            new_requests,
            [
                "kv_get resolved=0",
                "kv_check_txn_status",
                "kv_get resolved=1"
            ]
        );
        assert_eq!(new, old);
        assert_eq!(new_requests, old_requests);
    }

    /// UniStore at max TS: a key locked as its own primary answers its
    /// preceding committed value without reporting the lock, so neither
    /// read resolves anything. (The secondary-lock test above covers lock
    /// resolution.)
    #[test]
    fn unistore_reads_past_a_keys_own_primary_lock_at_max_ts() {
        let read = |through_a_transaction: bool| {
            let (store, cluster) = store();
            let abandoned = store.current_timestamp().unwrap();
            assert!(mocktikv::must_prewrite(
                &cluster.engine(),
                &mocktikv::put_mutations(&[(b"k", b"v2")]),
                "k",
                abandoned,
                0,
            ));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let options = request_options(&requests);
            let result = if through_a_transaction {
                read_through_a_transaction(&store, u64::MAX, b"k", &options, None)
            } else {
                StoreSnapshot::open(&store, u64::MAX, &options, None).get(b"k", &call())
            }
            .unwrap();
            let requests = requests.lock().unwrap().clone();
            (result, requests)
        };
        let (new, new_requests) = read(false);
        let (old, old_requests) = read(true);
        assert_eq!(new.value.as_deref(), Some(&b"v1"[..]));
        assert_eq!(new_requests, ["kv_get resolved=0"]);
        assert_eq!(new, old);
        assert_eq!(new_requests, old_requests);
    }

    /// A cancelled call fails the read before it is sent, with the error the
    /// transaction's read fails with.
    #[test]
    fn a_cancelled_call_fails_the_store_snapshot_read_as_the_transaction_read() {
        let (store, _cluster) = store();
        let (cancelled, cancel) =
            tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        cancel.cancel();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let error = StoreSnapshot::open(&store, u64::MAX, &options(&seen), None)
            .get(b"k", &cancelled)
            .unwrap_err()
            .to_string();
        let old_error = read_through_a_transaction_with_call(&store, &options(&seen), &cancelled)
            .unwrap_err()
            .to_string();
        assert_eq!(error, old_error);
        assert!(seen.lock().unwrap().is_empty());
    }

    fn read_through_a_transaction_with_call(
        store: &TikvStore<MockPdClient>,
        options: &tidb_kv::SnapshotReadOptions,
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let mut txn = TikvTxn::new_opened(store, u64::MAX, true, 0)?;
        txn.set_snapshot_read_options(options);
        let result = txn.snapshot_get(b"k", call);
        txn.rollback()?;
        result
    }
}

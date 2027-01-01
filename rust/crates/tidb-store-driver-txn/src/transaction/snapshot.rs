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

use std::time::Duration;

use tidb_kv::driver::tikv_store::TikvStore;
use tikv_client::{PdClient, TimestampExt as _};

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
    /// The read options installed last.
    pub(crate) read_options: Option<tidb_kv::SnapshotReadOptions>,
    /// A store's snapshot is read until it is dropped, so GC waits for it.
    start_ts_guard: Option<tidb_kv::inner_txn::StartTsGuard>,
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

impl<S: PdClient> std::fmt::Debug for TikvSnapshot<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TikvSnapshot").field("read_ts", &self.read_ts).finish_non_exhaustive()
    }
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

    /// Go `tikvStore.GetSnapshot(ver)`: the store's own snapshot, which has
    /// no transaction (whose MemDB and commit state a read never uses).
    pub(crate) fn get_snapshot(store: &TikvStore<S>, ver: u64, resource_group_name: Option<&str>) -> Self {
        let calls = CallSlot::default();
        let snapshot = kv_snapshot(store, ver, &calls);
        if let Some(name) = resource_group_name {
            snapshot.set_resource_group_name(name);
        }
        let stats = Arc::new(tikv_client::SnapshotRuntimeStats::default());
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&stats)));
        let union =
            tikv_client::transaction::SyncUnionStore::over_snapshot(Arc::new(snapshot), Arc::clone(store.runtime()));
        let reader = Self::new(union, calls, ver, stats);
        reader.state().start_ts_guard = Some(tidb_kv::inner_txn::ACTIVE_START_TS
            .of(tidb_keyspace::KeyspaceCodec::keyspace_id(store))
            .hold(ver));
        reader
    }

    /// Go `getSnapshotByTS`'s `GetSnapshotWithTS`: a snapshot of `store` at
    /// `read_ts` with the statement settings, calls and statistics of this
    /// one, which the statement's readers at that timestamp share. It reads
    /// under this one's MemDB when `union` says so.
    pub(crate) fn at(&self, store: &TikvStore<S>, read_ts: u64, source: &tidb_kv::RequestSource, union: bool) -> Self {
        let snapshot = kv_snapshot(store, read_ts, &self.calls);
        snapshot.set_request_source(source.clone());
        {
            let state = self.read_state();
            if let Some(options) = &state.read_options {
                apply_read_options(&snapshot, options);
                snapshot.set_task_id(options.task_id);
            }
        }
        snapshot.set_snapshot_runtime_stats(Some(self.active_stats()));
        let snapshot = Arc::new(snapshot);
        Self {
            union: if union {
                self.union.with_snapshot(snapshot)
            } else {
                tikv_client::transaction::SyncUnionStore::over_snapshot(snapshot, Arc::clone(store.runtime()))
            },
            calls: self.calls.clone(),
            read_ts,
            start_ts: self.start_ts,
            stats: Arc::clone(&self.stats),
            state: Arc::clone(&self.state),
        }
    }

    /// Go `tikvSnapshot`'s embedded `*txnsnapshot.KVSnapshot`.
    fn kv_snapshot(&self) -> &tikv_client::transaction::KvSnapshot<S> {
        self.union.inner().get_snapshot()
    }

    /// Replaces the statement's snapshot settings.
    pub fn set_snapshot_read_options(&self, options: &tidb_kv::SnapshotReadOptions) {
        let mut state = self.state();
        if state.read_options.as_ref() == Some(options) {
            return;
        }
        if let Some(context) = &options.kv_context {
            state.kv_context = Some(context.clone());
        }
        // The statements of a transaction read by the same rules, each with
        // handles of its own: Go sets one option for each of those.
        if !state.read_options.as_ref().is_some_and(|installed| installed.same_rules(options)) {
            apply_read_options(self.kv_snapshot(), options);
        }
        if state.read_options.as_ref().map(|installed| installed.task_id) != Some(options.task_id) {
            self.kv_snapshot().set_task_id(options.task_id);
        }
        self.set_reader_stats(&mut state, options.runtime_stats.as_ref().map(|stats| Arc::clone(&stats.0)));
        state.rpc_interceptor = Some(options.rpc_interceptor.clone());
        state.read_options = Some(options.clone());
    }

    /// Go `SetOption(kv.CollectRuntimeStats, stats)`: a point reader's own
    /// statistics collect the snapshot's RPCs; `None` returns collection to
    /// the snapshot's own.
    pub fn set_snapshot_runtime_stats(&self, stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>) {
        let mut state = self.state();
        if let Some(installed) = state.read_options.as_mut().filter(|_| stats.is_none()) {
            installed.runtime_stats = None;
        }
        self.set_reader_stats(&mut state, stats);
    }

    /// Go `SetOption(kv.RequestSourceInternal / kv.RequestSourceType /
    /// kv.ExplicitRequestSourceType, ...)`.
    pub fn set_request_source(&self, source: &tidb_kv::RequestSource) {
        self.kv_snapshot().set_request_source(source.clone());
    }

    /// Go `SetOption(kv.NotFillCache, ...)`.
    pub fn set_not_fill_cache(&self, not_fill_cache: bool) {
        self.kv_snapshot().set_not_fill_cache(not_fill_cache);
    }

    /// Go `SetOption(kv.Priority, ...)`.
    pub fn set_priority(&self, priority: tidb_kv::Priority) {
        self.kv_snapshot().set_priority(get_tikv_priority(priority));
    }

    /// Go `SetOption(kv.ResourceGroupTagger, tagger)`.
    pub fn set_resource_group_tagger(&self, tagger: &tidb_kv::StatementResourceGroupTagger) {
        self.kv_snapshot().set_resource_group_tagger(Some(tagger.for_requests()));
    }

    /// Go `SetOption(kv.ResourceGroupName, name)`: the options installed for
    /// the last group's statement are installed again by the next.
    pub fn set_resource_group_name(&self, name: &str) {
        self.kv_snapshot().set_resource_group_name(name);
        self.forget_read_options();
    }

    /// Drops the statement's read options, which its next one installs.
    pub(crate) fn forget_read_options(&self) {
        let mut state = self.state();
        state.read_options = None;
        state.rpc_interceptor = None;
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

    /// client-go `KVSnapshot.SetSnapshotTS` at the snapshot's own timestamp.
    pub(crate) fn reset_reads(&self) {
        self.kv_snapshot().set_snapshot_timestamp(tikv_client::Timestamp::from_version(self.read_ts));
    }

    /// The start timestamp of the transaction the snapshot belongs to.
    #[must_use]
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn set_reader_stats(&self, state: &mut SnapshotState, stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>) {
        let unchanged = match (&state.reader_stats, &stats) {
            (Some(installed), Some(stats)) => Arc::ptr_eq(installed, stats),
            (None, None) => true,
            _ => false,
        };
        if !unchanged {
            state.reader_stats = stats;
            let active = state.reader_stats.clone().unwrap_or_else(|| Arc::clone(&self.stats));
            self.kv_snapshot().set_snapshot_runtime_stats(Some(active));
        }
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
            stats.rpc_count(tikv_client::CmdType::Get),
            stats.rpc_count(tikv_client::CmdType::BatchGet),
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
    fn read<T>(
        &self,
        operation: impl FnOnce(&tikv_client::UnionStore<S>) -> tikv_client::Result<T>,
    ) -> tikv_client::Result<T> {
        let span = tidb_tracing::current_span();
        self.union
            .run_blocking(move |store| tidb_kv::rpc::trace::with_span_ctx_blocking(span, || operation(store)))
    }

    /// Prepares one read: Go passes the read the statement ctx (its deadline
    /// and interceptor, its `RUDetails`, `ExecDetails` and tagger, which
    /// `SetOption` installs on the `KVSnapshot`).
    fn prepare_read(&self, call: &tidb_gocontext::Context) {
        let (interceptor, cell) = {
            let state = self.read_state();
            (state.rpc_interceptor.clone().unwrap_or_default(), state.kv_context.clone())
        };
        self.calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, interceptor));
        apply_statement_kv_context(self.kv_snapshot(), cell.as_ref());
    }

    /// Go `tikvSnapshot.Get`: one key at this snapshot's timestamp.
    pub fn get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        self.prepare_read(call);
        let before = self.snapshot_point_rpc_counts().0;
        // client-go's `KVSnapshot.Get` runs on the statement's goroutine and
        // parks it on the reply.
        let value = self
            .read(|store| store.get_blocking(key.to_vec()))
            .map_err(TikvTxn::<S>::client_key_error)?;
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
        // client-go's `BatchGet` on the statement's goroutine.
        Ok(self
            .read(|store| store.batch_get_with_options_blocking(keys.iter().cloned(), &[]))
            .map_err(TikvTxn::<S>::client_key_error)?
            .into_iter()
            .map(|(key, entry)| (Vec::from(key), entry.value))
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
            .read(|store| store.scan_blocking(range, limit, false))
            .map_err(TikvTxn::<S>::client_read_error)?
            .into_iter()
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect())
    }
}

/// Go `getTiKVPriority`.
pub(crate) fn get_tikv_priority(priority: tidb_kv::Priority) -> tikv_client::Priority {
    match priority {
        tidb_kv::Priority::High => tikv_client::Priority::High,
        tidb_kv::Priority::Low => tikv_client::Priority::Low,
        _ => tikv_client::Priority::Normal,
    }
}

/// client-go `KVStore.GetSnapshot(ver)`, its RPCs bound to `calls`.
fn kv_snapshot<S: PdClient>(
    store: &TikvStore<S>,
    ver: u64,
    calls: &CallSlot,
) -> tikv_client::transaction::KvSnapshot<S> {
    let snapshot = store.store().kv_snapshot(tikv_client::Timestamp::from_version(ver));
    let mut chain = tikv_client::RpcInterceptorChain::new();
    chain.link(calls.interceptor());
    snapshot.set_rpc_interceptor_chain(Some(chain));
    snapshot
}

/// Go `store.GetSnapshot(kv.MaxVersion).Get(ctx, key)` for an autocommit
/// point read at MaxTS: one `KVSnapshot` with the reads' settings and the
/// statement ctx, read on the calling goroutine (no union store, reader
/// wrapper or settings lock around it). Returns the value and the Get RPCs
/// the read sent.
pub(crate) fn max_ts_point_get<S: PdClient>(
    store: &TikvStore<S>,
    options: &tidb_kv::SnapshotReadOptions,
    resource_group_name: Option<&str>,
    key: &[u8],
    call: &tidb_gocontext::Context,
) -> Result<(Option<Vec<u8>>, u64), tidb_kv::Error> {
    point_get_at(store, u64::MAX, options, resource_group_name, key, call)
}

fn point_get_at<S: PdClient>(
    store: &TikvStore<S>,
    read_ts: u64,
    options: &tidb_kv::SnapshotReadOptions,
    resource_group_name: Option<&str>,
    key: &[u8],
    call: &tidb_gocontext::Context,
) -> Result<(Option<Vec<u8>>, u64), tidb_kv::Error> {
    let calls = CallSlot::default();
    let snapshot = kv_snapshot(store, read_ts, &calls);
    apply_read_options(&snapshot, options);
    snapshot.set_task_id(options.task_id);
    let stats = options
        .runtime_stats
        .as_ref()
        .map(|stats| Arc::clone(&stats.0))
        .unwrap_or_else(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()));
    snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&stats)));
    if let Some(name) = resource_group_name {
        snapshot.set_resource_group_name(name);
        // Match TikvTxn::set_resource_group_name: forget the statement's
        // interceptor but keep the caller's context and deadline.
        calls.set(call);
    } else {
        calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, options.rpc_interceptor.clone()));
    }
    apply_statement_kv_context(&snapshot, options.kv_context.as_ref());
    let before = stats.rpc_count(tikv_client::CmdType::Get);
    let span = tidb_tracing::current_span();
    let value = tikv_client::transaction::in_runtime_unless_goroutine(store.runtime(), || {
        tidb_kv::rpc::trace::with_span_ctx_blocking(span, || snapshot.get_blocking(key.to_vec(), &[]))
    })
    .map_err(TikvTxn::<S>::client_read_error)?;
    let rpc_count = stats.rpc_count(tikv_client::CmdType::Get).saturating_sub(before);
    // The snapshot served this one read; it is freed after the response,
    // as Go's collector frees it.
    tidb_goruntime::deferred_drop::defer_drop(snapshot);
    Ok((value.map(|entry| entry.value), rpc_count))
}

/// Installs a statement's read rules on a snapshot (Go `SetOption`).
fn apply_read_options<S: PdClient>(
    snapshot: &tikv_client::transaction::KvSnapshot<S>,
    options: &tidb_kv::SnapshotReadOptions,
) {
    use tikv_client::{ReplicaReadAdjustment, ReplicaReadSelectorOption, ReplicaReadType};
    let mode = tidb_kv::driver::options::get_tikv_replica_read_type(options.replica_read);
    // set_replica_read replaces the entire native replica configuration,
    // clearing the previous statement's labels and stale flag first.
    snapshot.set_replica_read(mode);
    snapshot.set_stale_read(options.is_staleness);
    snapshot.set_isolation_level(if options.rc_check_ts {
        tikv_client::proto::kvrpcpb::IsolationLevel::RcCheckTs
    } else if options.weak_consistency {
        tikv_client::proto::kvrpcpb::IsolationLevel::Rc
    } else {
        tikv_client::proto::kvrpcpb::IsolationLevel::Si
    });
    let scope = if options.read_replica_scope.is_empty() {
        "global"
    } else {
        &options.read_replica_scope
    };
    snapshot.set_read_replica_scope(scope);
    if options.replica_read.is_closest_read() && scope != "global" {
        snapshot.set_match_store_labels(vec![tikv_client::proto::metapb::StoreLabel {
            key: "zone".into(),
            value: scope.into(),
        }]);
    }
    snapshot.set_snapshot_read_timeout(Duration::from_millis(options.read_timeout_ms));
    snapshot.set_snapshot_resource_group_name(options.resource_group_name.as_deref().map(str::to_owned));
    snapshot.set_load_based_replica_read_threshold(Duration::from_nanos(
        options.busy_threshold_ns.max(0) as u64,
    ));
    let adaptive = options.adaptive.clone();
    // Always replace the callback: an explicit transaction can change modes
    // between statements, and the prior adaptive closure must not survive.
    snapshot.set_replica_read_adjuster(Arc::new(move |count| {
        let Some((avg, threshold, zone)) = &adaptive else {
            return ReplicaReadAdjustment::new(None, mode);
        };
        let bytes = avg * count as f64;
        let estimate = if !bytes.is_finite() || bytes >= 9_223_372_036_854_775_808.0 {
            i64::MIN
        } else {
            bytes as i64
        };
        if estimate >= *threshold {
            ReplicaReadAdjustment::new(
                Some(ReplicaReadSelectorOption::MatchLabels(vec![
                    tikv_client::proto::metapb::StoreLabel {
                        key: "zone".into(),
                        value: zone.clone(),
                    },
                ])),
                ReplicaReadType::Mixed,
            )
        } else {
            ReplicaReadAdjustment::new(None, ReplicaReadType::Leader)
        }
    }));
}

/// Go's statement ctx on a read (`SetOption` on the `KVSnapshot` before it
/// reads): the caller ctx, `RUDetails`, `ExecDetails`, tagger, request
/// source and resource group the session's statement holds, and the async
/// batch-get switch.
pub(crate) fn apply_statement_kv_context<S: PdClient>(
    snapshot: &tikv_client::transaction::KvSnapshot<S>,
    cell: Option<&tidb_kv::StatementKvContextCell>,
) {
    if let Some(cell) = cell {
        cell.with(|context| {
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
                snapshot.set_resource_group_tagger(Some(tagger.for_requests()));
            }
            if let Some(source_type) = &context.request_source_type {
                snapshot.set_request_source_type(source_type.clone());
            }
            if let Some(name) = &context.resource_group_name {
                snapshot.set_resource_group_name(name.clone());
            }
            if let Some(policy) = &context.write_runaway {
                snapshot.set_resource_control_context_provider(Some(policy.provider.clone()));
            }
        });
    }
    snapshot.set_enable_async_batch_get(
        tidb_config::config_tree::config::get_global_config()
            .performance
            .enable_async_batch_get,
    );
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
    fn store() -> (Arc<TikvStore<MockPdClient>>, tikv_client::testutils::MockCluster) {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread().worker_threads(2)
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
        (Arc::new(TikvStore::new(runtime, store)), cluster)
    }

    fn direct_get(
        store: &TikvStore<MockPdClient>,
        read_ts: u64,
        options: &tidb_kv::SnapshotReadOptions,
        group: Option<&str>,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let (value, rpc_count) = point_get_at(store, read_ts, options, group, key, call)?;
        Ok(SnapshotGetResult { start_ts: read_ts, value, rpc_count })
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
            request_source_type: Some("leader".into()),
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
        store: &Arc<TikvStore<MockPdClient>>,
        read_ts: u64,
        key: &[u8],
        options: &tidb_kv::SnapshotReadOptions,
        resource_group_name: Option<&str>,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let mut txn = TikvTxn::new_opened(store, read_ts, None, 0)?;
        txn.set_snapshot_read_options(options);
        if let Some(name) = resource_group_name {
            txn.set_resource_group_name(name);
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
                let new = direct_get(&store, read_ts, &direct_options, None, key, &call())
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
                        .rpc_count(tikv_client::CmdType::Get)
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
        let new = direct_get(&store, u64::MAX, &options(&direct), Some("rg_opener"), b"k", &call())
            .unwrap();
        assert_eq!(new, old);
        assert_eq!(new.value.as_deref(), Some(&b"v1"[..]));
        assert!(via_txn.lock().unwrap().is_empty());
        assert!(direct.lock().unwrap().is_empty());

        // A caller's own interceptor is independent of the statement option.
        let caller = Arc::new(Mutex::new(Vec::new()));
        let ctx = tidb_kv::rpc::with_rpc_interceptor(&call(), options(&caller).rpc_interceptor);
        let read = direct_get(&store, u64::MAX, &options(&direct), Some("rg_opener"), b"k", &ctx).unwrap();
        assert_eq!(read, old);
        assert_eq!(caller.lock().unwrap().len(), 1);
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
                direct_get(&store, u64::MAX, &options, None, b"k", &call())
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
                direct_get(&store, u64::MAX, &options, None, b"k", &call())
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
        let old_error = read_through_a_transaction_with_call(&store, &options(&seen), &cancelled)
            .unwrap_err()
            .to_string();
        for group in [None, Some("rg_opener")] {
            let error = direct_get(&store, u64::MAX, &options(&seen), group, b"k", &cancelled)
                .unwrap_err()
                .to_string();
            assert_eq!(error, old_error);
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    fn read_through_a_transaction_with_call(
        store: &Arc<TikvStore<MockPdClient>>,
        options: &tidb_kv::SnapshotReadOptions,
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        let mut txn = TikvTxn::new_opened(store, u64::MAX, None, 0)?;
        txn.set_snapshot_read_options(options);
        let result = txn.snapshot_get(b"k", call);
        txn.rollback()?;
        result
    }
}

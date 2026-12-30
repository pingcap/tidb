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
        reader.state().start_ts_guard = Some(tidb_kv::inner_txn::ACTIVE_START_TS.hold(ver));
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
    let calls = CallSlot::default();
    let snapshot = kv_snapshot(store, u64::MAX, &calls);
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
    }
    calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, options.rpc_interceptor.clone()));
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

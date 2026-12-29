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
        use tikv_client::TimestampExt as _;
        self.union.inner().get_snapshot().set_snapshot_timestamp(tikv_client::Timestamp::from_version(self.read_ts));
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
        apply_statement_kv_context(self.union.inner().get_snapshot(), cell.as_ref());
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

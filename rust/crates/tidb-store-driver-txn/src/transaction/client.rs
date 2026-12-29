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

//! TiDB store facade. The transaction protocol and lock lifecycle belong to client-rust.
use super::call_interceptor::CallSlot;
use super::snapshot::TikvSnapshot;
use super::CommitProtocol;
use tidb_kv::transaction::*;
use tidb_kv::driver::tikv_store::TikvStore;
use std::sync::Arc;
use std::time::Duration;
use tikv_client::{PdClient, Timestamp, TimestampExt, TransactionOptions};

/// One TiDB transaction (Go `tikvTxn` over `KVTxn` from the node's store):
/// client-rust's transaction on the node's store, with the store's region
/// cache, sender, lock resolver, oracle and txn safe point. Pessimistic mode
/// is an option on it, as Go's `SetOption(kv.Pessimistic)` is
/// (`KVTxn.SetPessimistic`), not another type.
pub struct TikvTxn<S: PdClient> {
    /// Go's embedded `*tikv.KVTxn`.
    pub kv_txn: tikv_client::transaction::SyncTransaction<S>,
    /// Whether the transaction is pipelined (client-go `KVTxn.IsPipelined`).
    pub(crate) pipelined_dml: bool,
    /// Opened read-only (Go `GetSnapshot`-only use); the client's own
    /// `is_read_only` is client-go `IsReadOnly`, "nothing staged yet".
    pub(crate) read_only: bool,
    /// Go `ctx.Value(util.CommitDetailCtxKey)` of the statement that commits.
    pub(crate) commit_details: Option<tikv_client::util::SharedCommitDetails>,
    /// The node's store, shared with the opener.
    store: Arc<TikvStore<S>>,
    /// Go's `ctx` for this transaction's RPCs.
    calls: CallSlot,

    sql_staging: bool,
    check_existence: bool,
    pub(crate) start_ts: u64,
    _start_ts_guard: tidb_kv::inner_txn::StartTsGuard,
    authority_id: u64,
    /// Go `tikvSnapshot` over this transaction's union store: its reads,
    /// shared with every reader of the transaction.
    snapshot: TikvSnapshot<S>,
    /// The statement's snapshot at a timestamp other than `start_ts` (Go
    /// `getSnapshotByTS`'s `GetSnapshotWithTS`), which the statement's
    /// readers at that timestamp share.
    ts_snapshot: Option<TikvSnapshot<S>>,
    /// Go `tikvTxn.idxNameCache`: the tables the transaction wrote, which
    /// `extractKeyExistsErr` names a duplicate from (the SQL buffer's cache,
    /// shared).
    /// Go `tikvTxn.idxNameCache`, installed by the statements that write
    /// (`None` until one does: an empty cache, kept unallocated).
    idx_name_cache: Option<crate::cluster_storage::TableInfoCache>,
    snapshot_read_options: Option<tidb_kv::SnapshotReadOptions>,
    /// Go `KVTxn.isPessimistic`.
    pessimistic: bool,
    /// The statement timestamp locking reads and locks use (Go
    /// `LockCtx.ForUpdateTS`); the start timestamp until a statement
    /// advances it.
    for_update_ts: u64,
    fair_locking: bool,
    max_conflict_ts: u64,
    statement_stage: Option<tidb_kv::StagingHandle>,
    /// The statement values last installed on the client transaction.
    applied_kv_context: AppliedKvContext,
}

/// The [`tidb_kv::StatementKvContext`] values a transaction installed on its
/// client transaction and hands the snapshots it makes: what tells a call
/// whether the statement values changed since the last one.
#[derive(Default)]
struct AppliedKvContext {
    caller_context: Option<tikv_client::trace::TraceContext>,
    ru_details: Option<Arc<tikv_client::RuDetails>>,
    exec_details: Option<Arc<tikv_client::util::ExecDetails>>,
    resource_group_tagger: Option<tidb_kv::StatementResourceGroupTagger>,
    request_source_type: Option<std::borrow::Cow<'static, str>>,
    resource_group_name: Option<String>,
    write_runaway: Option<tidb_kv::WriteRunawayPolicy>,
}

/// Whether two optional handles are the same one.
fn same_arc<T: ?Sized>(applied: &Option<Arc<T>>, current: &Option<Arc<T>>) -> bool {
    match (applied, current) {
        (Some(applied), Some(current)) => Arc::ptr_eq(applied, current),
        (None, None) => true,
        _ => false,
    }
}

/// One point-read result. Physical diagnostics are supplied by the client engine.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotGetResult {
    /// Timestamp of the transaction that owns the snapshot.
    pub start_ts: u64,
    /// Value returned by the union read, or absence.
    pub value: Option<Vec<u8>>,
    /// Number of physical requests issued by this read.
    pub rpc_count: u64,
}
use tidb_kv::kv_storage::SnapshotScanRegion;

impl<S: PdClient> tidb_kv::new_txn::TxnResourceGroup for TikvTxn<S> {
    fn set_resource_group_name(&mut self, name: &str) {
        self.kv_txn.set_resource_group_name(name);
        self.snapshot_read_options = None;
        self.snapshot.state().rpc_interceptor = None;
    }

    fn add_rpc_interceptor(&mut self, interceptor: tikv_client::RpcInterceptorHandle) {
        TikvTxn::add_rpc_interceptor(self, interceptor);
    }
}
/// The snapshot-read settings a transaction and a bare snapshot share:
/// client-go `KVTxn`'s snapshot setters forward to its `KVSnapshot`.
trait SnapshotReadSetters {
    fn set_replica_read(&mut self, read_type: tikv_client::ReplicaReadType);
    fn set_stale_read(&mut self, stale_read: bool);
    fn set_isolation_level(&mut self, isolation_level: tikv_client::proto::kvrpcpb::IsolationLevel);
    fn set_read_replica_scope(&mut self, scope: &str);
    fn set_match_store_labels(&mut self, labels: Vec<tikv_client::proto::metapb::StoreLabel>);
    fn set_snapshot_read_timeout(&mut self, timeout: Duration);
    fn set_snapshot_resource_group_name(&mut self, name: Option<String>);
    fn set_load_based_replica_read_threshold(&mut self, busy_threshold: Duration);
    fn set_replica_read_adjuster(&mut self, adjuster: tikv_client::ReplicaReadAdjuster);
}

macro_rules! snapshot_read_setters {
    ($target:ty) => {
        impl<S: PdClient> SnapshotReadSetters for $target {
            fn set_replica_read(&mut self, read_type: tikv_client::ReplicaReadType) {
                <$target>::set_replica_read(self, read_type);
            }
            fn set_stale_read(&mut self, stale_read: bool) {
                <$target>::set_stale_read(self, stale_read);
            }
            fn set_isolation_level(&mut self, isolation_level: tikv_client::proto::kvrpcpb::IsolationLevel) {
                <$target>::set_isolation_level(self, isolation_level);
            }
            fn set_read_replica_scope(&mut self, scope: &str) {
                <$target>::set_read_replica_scope(self, scope);
            }
            fn set_match_store_labels(&mut self, labels: Vec<tikv_client::proto::metapb::StoreLabel>) {
                <$target>::set_match_store_labels(self, labels);
            }
            fn set_snapshot_read_timeout(&mut self, timeout: Duration) {
                <$target>::set_snapshot_read_timeout(self, timeout);
            }
            fn set_snapshot_resource_group_name(&mut self, name: Option<String>) {
                <$target>::set_snapshot_resource_group_name(self, name);
            }
            fn set_load_based_replica_read_threshold(&mut self, busy_threshold: Duration) {
                <$target>::set_load_based_replica_read_threshold(self, busy_threshold);
            }
            fn set_replica_read_adjuster(&mut self, adjuster: tikv_client::ReplicaReadAdjuster) {
                <$target>::set_replica_read_adjuster(self, adjuster);
            }
        }
    };
}

snapshot_read_setters!(tikv_client::Transaction<S>);
snapshot_read_setters!(tikv_client::transaction::KvSnapshot<S>);

impl<S: PdClient> TikvTxn<S> {
    /// Go `tikvStore.Begin` at `start_ts`: the store's own transaction, with
    /// its lock resolver context, read validation and txn safe point.
    pub fn new_opened(
        store: &Arc<TikvStore<S>>,
        start_ts: u64,
        read_only: bool,
        authority_id: u64,
    ) -> Result<Box<Self>, tidb_kv::Error> {
        Self::new_opened_with(store, start_ts, read_only, None, authority_id)
    }

    /// Go `store.GetSnapshot(kv.MaxVersion).Get(ctx, key)` for an autocommit
    /// point read at MaxTS: one `KVSnapshot` with the reads' settings and the
    /// statement ctx, read on the calling goroutine (no union store, reader
    /// wrapper or settings lock around it). Returns the value and the Get
    /// RPCs the read sent.
    pub(crate) fn max_ts_point_get(
        store: &TikvStore<S>,
        options: &tidb_kv::SnapshotReadOptions,
        resource_group_name: Option<&str>,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<(Option<Vec<u8>>, u64), tidb_kv::Error> {
        let mut snapshot = store.store().kv_snapshot(Timestamp::from_version(u64::MAX));
        let calls = CallSlot::default();
        let mut chain = tikv_client::RpcInterceptorChain::new();
        chain.link(calls.interceptor());
        snapshot.set_rpc_interceptor_chain(Some(chain));
        Self::apply_snapshot_read_options(&mut snapshot, options);
        let stats = options
            .runtime_stats
            .as_ref()
            .map(|stats| Arc::clone(&stats.0))
            .unwrap_or_else(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()));
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&stats)));
        // A transaction's `set_resource_group_name` drops the read options'
        // interceptor along with the options it last applied.
        let interceptor = match resource_group_name {
            Some(name) => {
                snapshot.set_resource_group_name(name);
                tidb_kv::RpcInterceptorOption::default()
            }
            None => options.rpc_interceptor.clone(),
        };
        calls.set(&tidb_kv::rpc::with_rpc_interceptor(call, interceptor));
        super::snapshot::apply_statement_kv_context(&snapshot, options.kv_context.as_ref());
        let before = stats.rpc_count(tikv_client::SnapshotRpcCommand::Get);
        let span = tidb_tracing::current_span();
        let value = tikv_client::transaction::in_runtime_unless_goroutine(store.runtime(), || {
            tidb_kv::rpc::trace::with_span_ctx_blocking(span, || snapshot.get_blocking(key.to_vec(), &[]))
        })
        .map_err(Self::client_read_error)?;
        let rpc_count = stats.rpc_count(tikv_client::SnapshotRpcCommand::Get).saturating_sub(before);
        // The snapshot served this one read; it is freed after the response,
        // as Go's collector frees it.
        tidb_goruntime::deferred_drop::defer_drop(snapshot);
        Ok((value.map(|entry| entry.value), rpc_count))
    }

    /// Go `store.GetSnapshot(kv.MaxVersion)` for an autocommit read at MaxTS:
    /// a snapshot carrying the reads' settings, not a transaction (whose
    /// MemDB, commit state and interceptor chain a read never uses).
    pub(crate) fn max_ts_snapshot(
        store: &TikvStore<S>,
        options: &tidb_kv::SnapshotReadOptions,
        resource_group_name: Option<&str>,
    ) -> TikvSnapshot<S> {
        let mut snapshot = store.store().kv_snapshot(Timestamp::from_version(u64::MAX));
        let calls = CallSlot::default();
        let mut chain = tikv_client::RpcInterceptorChain::new();
        chain.link(calls.interceptor());
        snapshot.set_rpc_interceptor_chain(Some(chain));
        Self::apply_snapshot_read_options(&mut snapshot, options);
        // The statement's own statistics when it collects them (Go sets
        // `kv.CollectRuntimeStats` to them); a snapshot of its own otherwise.
        // This snapshot serves one read, so it needs no others.
        let reader_stats = options.runtime_stats.as_ref().map(|stats| Arc::clone(&stats.0));
        let stats = reader_stats
            .clone()
            .unwrap_or_else(|| Arc::new(tikv_client::SnapshotRuntimeStats::default()));
        snapshot.set_snapshot_runtime_stats(Some(Arc::clone(&stats)));
        if let Some(name) = resource_group_name {
            snapshot.set_resource_group_name(name);
        }
        let union = tikv_client::transaction::SyncUnionStore::over_snapshot(
            Arc::new(snapshot),
            Arc::clone(store.runtime()),
        );
        let reader = TikvSnapshot::new(union, calls, u64::MAX, stats);
        {
            let mut state = reader.state();
            if let Some(context) = &options.kv_context {
                state.kv_context = Some(context.clone());
            }
            // A transaction's `set_resource_group_name` drops the read
            // options' interceptor along with the options it last applied.
            if resource_group_name.is_none() {
                state.rpc_interceptor = Some(options.rpc_interceptor.clone());
            }
        }
        // Already collecting into them: installing them changes nothing.
        let _ = reader.set_reader_stats(reader_stats);
        reader
    }

    /// [`Self::new_opened`] with Go `tikv.WithPipelinedTxn`'s options: a
    /// pipelined transaction, whose MemDB flushes while it runs.
    pub fn new_opened_with(
        store: &Arc<TikvStore<S>>,
        start_ts: u64,
        read_only: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        authority_id: u64,
    ) -> Result<Box<Self>, tidb_kv::Error> {
        if start_ts == 0 {
            return Err("a transaction requires a nonzero start timestamp".into());
        }
        let calls = CallSlot::default();
        let transaction = Self::begin_on(store, start_ts, read_only, pipelined, &calls)?;
        Ok(Self::from_kv_txn(store, transaction, read_only, authority_id, calls))
    }

    /// Go `NewTiKVTxn(txn *tikv.KVTxn)`: TiDB's transaction over a begun
    /// client transaction, with Go `newTiKVTxn`'s `SetKVFilter(TiDBKVFilter{})`.
    pub fn new_tikv_txn(store: &Arc<TikvStore<S>>, mut transaction: tikv_client::Transaction<S>) -> Box<Self> {
        let calls = CallSlot::default();
        transaction.add_rpc_interceptor(calls.interceptor());
        transaction.set_kv_filter(crate::session_commit_protocol::default_tidb_kv_filter());
        Self::from_kv_txn(store, transaction, false, 0, calls)
    }

    /// The transaction is two kilobytes and changes hands several times
    /// between here and its session, so it is boxed as it is made (Go's
    /// `*tikvTxn`).
    fn from_kv_txn(
        store: &Arc<TikvStore<S>>,
        mut transaction: tikv_client::Transaction<S>,
        read_only: bool,
        authority_id: u64,
        calls: CallSlot,
    ) -> Box<Self> {
        let start_ts = transaction.start_timestamp().version();
        let snapshot_stats = Arc::new(tikv_client::SnapshotRuntimeStats::default());
        transaction.set_snapshot_runtime_stats(Some(snapshot_stats.clone()));
        let pipelined_dml = transaction.is_pipelined();
        let kv_txn =
            tikv_client::transaction::SyncTransaction::new(transaction, Arc::clone(store.runtime()));
        let snapshot = TikvSnapshot::new(
            kv_txn.get_union_store(),
            calls.clone(),
            start_ts,
            snapshot_stats,
        );
        let mut txn = Box::new(Self {
            snapshot,
            ts_snapshot: None,
            idx_name_cache: None,
            kv_txn,
            pipelined_dml,
            read_only,
            commit_details: None,
            store: Arc::clone(store),
            calls,
            sql_staging: false,
            check_existence: false,
            start_ts,
            _start_ts_guard: tidb_kv::inner_txn::ACTIVE_START_TS.hold(start_ts),
            authority_id,
            snapshot_read_options: None,
            pessimistic: false,
            for_update_ts: start_ts,
            fair_locking: false,
            max_conflict_ts: 0,
            statement_stage: None,
            applied_kv_context: Default::default(),
        });
        txn.set_size_limits(tidb_kv::txn_entry_size_limit(), tidb_kv::txn_total_size_limit());
        txn
    }

    /// The store's transaction at `start_ts`, its RPCs bound to `calls`.
    /// Transactions start optimistic; [`Self::set_pessimistic`] switches the
    /// same transaction when Go's statement mode needs row locks.
    fn begin_on(
        store: &TikvStore<S>,
        start_ts: u64,
        read_only: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        calls: &CallSlot,
    ) -> Result<tikv_client::Transaction<S>, tidb_kv::Error> {
        let options = TransactionOptions::new_optimistic().drop_check(tikv_client::CheckLevel::Warn);
        let options = if read_only {
            options.read_only()
        } else {
            options
        };
        let options = match pipelined {
            Some(pipelined) => options.pipelined(pipelined),
            None => options,
        };
        let mut transaction = store
            .store()
            .begin_with_start_ts(Timestamp::from_version(start_ts), options)
            .map_err(Self::client_read_error)?;
        transaction.add_rpc_interceptor(calls.interceptor());
        // Go `newTiKVTxn` -> `txn.SetKVFilter(TiDBKVFilter{})`.
        transaction.set_kv_filter(crate::session_commit_protocol::default_tidb_kv_filter());
        Ok(transaction)
    }
}

impl<S: PdClient> TikvTxn<S> {
    /// The immutable transaction start timestamp.
    pub const fn start_ts(&self) -> u64 {
        self.start_ts
    }
    /// Identity of the process storage authority serving this transaction.
    pub const fn authority_id(&self) -> u64 {
        self.authority_id
    }
    /// Go `txn.SetOption(kv.RPCInterceptor, ...)`, client-go
    /// `KVTxn.AddRPCInterceptor`: `interceptor` wraps every request this
    /// transaction sends on the caller's behalf.
    pub fn add_rpc_interceptor(&mut self, interceptor: tikv_client::RpcInterceptorHandle) {
        self.kv_txn
            .inner_mut()
            .add_rpc_interceptor(interceptor);
    }
    /// Binds the session's statement values to this transaction's calls: Go
    /// passes each call the statement ctx carrying `util.RUDetailsCtxKey`,
    /// and sets `kv.ResourceGroupTagger` from `StmtCtx.GetResourceGroupTagger`
    /// (`SetOptionsOnTxnActive`, `SetOptionsBeforeCommit`, the executors'
    /// `setOptionForTopSQL`).
    pub fn set_statement_kv_context(&mut self, context: tidb_kv::StatementKvContextCell) {
        self.snapshot.state().kv_context = Some(context);
    }
    /// Installs the statement values in force on the client transaction
    /// before a call: client-rust charges its `RuDetails` on every RPC (Go's
    /// resource-control interceptor reading the ctx's `RUDetails`), charges
    /// its `ExecDetails` where client-go charges the ctx's
    /// `util.ExecDetailsKey` (the statement ctx Go passes `KVTxn.Get`,
    /// `BatchGet`, `LockKeys`, `Commit`), and tags every request with the
    /// statement's tagger (Go `KVTxn.SetResourceGroupTagger`).
    fn apply_statement_kv_context(&mut self) {
        // The values are read in place: a call copies only what changed
        // since the last one (Go passes the statement ctx by reference).
        let Some(cell) = self.snapshot.read_state().kv_context.clone() else {
            return;
        };
        // The resource group name is set once the cell is released: setting
        // it takes the snapshot's state, which readers take before the cell.
        if cell.with(|context| self.install_statement_kv_context(context)) {
            if let Some(name) = self.applied_kv_context.resource_group_name.take() {
                tidb_kv::new_txn::TxnResourceGroup::set_resource_group_name(self, &name);
                self.applied_kv_context.resource_group_name = Some(name);
            }
        }
    }

    /// Installs the values that changed, and answers whether the resource
    /// group name changed, for the caller to set.
    fn install_statement_kv_context(&mut self, context: &tidb_kv::StatementKvContext) -> bool {
        // Go `util.SetSessionID(ctx, ConnectionID)`.
        if let Some(session_id) = context.session_id {
            self.kv_txn.inner_mut().set_context_session_id(session_id);
        }
        // The ctx Go passes the transaction's calls, with its interceptor.
        if let Some(caller) = &context.caller_context {
            self.kv_txn.inner_mut().set_caller_context(caller.clone());
        }
        self.applied_kv_context.caller_context.clone_from(&context.caller_context);
        if !same_arc(&self.applied_kv_context.ru_details, &context.ru_details) {
            if let Some(ru_details) = &context.ru_details {
                self.kv_txn.set_ru_details(Arc::clone(ru_details));
            }
            self.applied_kv_context.ru_details.clone_from(&context.ru_details);
        }
        if !same_arc(&self.applied_kv_context.exec_details, &context.exec_details) {
            if let Some(exec_details) = &context.exec_details {
                self.kv_txn.set_exec_details(Arc::clone(exec_details));
            }
            self.applied_kv_context.exec_details.clone_from(&context.exec_details);
        }
        // The slot is per statement; a statement without one commits without
        // publishing details.
        self.commit_details.clone_from(&context.commit_details);
        if !same_arc(&self.applied_kv_context.resource_group_tagger, &context.resource_group_tagger) {
            if let Some(tagger) = &context.resource_group_tagger {
                // Go: a pipelined transaction may already flush in the
                // background, so its tagger is not touched once it is set.
                let pipelined = self.applied_kv_context.resource_group_tagger.is_some()
                    && self.kv_txn.inner_mut().is_pipelined();
                if !pipelined {
                    self.kv_txn.inner_mut().set_resource_group_tagger(Some(tagger.for_requests()));
                }
            }
            self.applied_kv_context
                .resource_group_tagger
                .clone_from(&context.resource_group_tagger);
        }
        // Go `txn.SetOption(kv.RequestSourceType, ...)` per statement
        // (`setRequestSource`, `prepareTxn`).
        if self.applied_kv_context.request_source_type != context.request_source_type {
            if let Some(source_type) = &context.request_source_type {
                self.kv_txn
                    .inner_mut()
                    .set_request_source_type(source_type.clone());
            }
            self.applied_kv_context
                .request_source_type
                .clone_from(&context.request_source_type);
        }
        if let Some(priority) = context.txn_priority {
            self.set_priority(priority);
        }
        // Go `txn.SetOption(kv.WriteResourceContext, ...)`.
        if self.applied_kv_context.write_runaway != context.write_runaway {
            let provider = context.write_runaway.as_ref().map(|policy| policy.provider.clone());
            self.kv_txn.inner_mut().set_resource_control_context_provider(provider);
            self.applied_kv_context.write_runaway.clone_from(&context.write_runaway);
        }
        if self.applied_kv_context.resource_group_name == context.resource_group_name {
            return false;
        }
        self.applied_kv_context
            .resource_group_name
            .clone_from(&context.resource_group_name);
        true
    }
    /// Go `KVTxn.SetRequestSourceInternal` / `SetRequestSourceType` /
    /// `SetExplicitRequestSourceType`.
    pub fn set_request_source(&mut self, source: &tidb_kv::RequestSource) {
        self.set_request_source_internal(source.internal);
        self.set_request_source_type(source.source_type.clone());
        self.set_explicit_request_source_type(source.explicit_source_type.clone());
    }
    /// Go `KVTxn.SetPriority` (`getTiKVPriority`) and `KVTxn.SetDiskFullOpt`.
    pub fn set_write_level(&mut self, level: tidb_kv::TxnWriteLevel) {
        self.set_priority(level.priority);
        self.kv_txn.inner_mut().set_disk_full_option(level.disk_full_opt);
    }
    /// Go `txn.SetOption(kv.Priority, ...)`.
    fn set_priority(&mut self, priority: tidb_kv::Priority) {
        let priority = match priority {
            tidb_kv::Priority::High => tikv_client::Priority::High,
            tidb_kv::Priority::Low => tikv_client::Priority::Low,
            _ => tikv_client::Priority::Normal,
        };
        self.kv_txn.inner_mut().set_priority(priority);
    }
    /// Go `KVTxn.SetRequestSourceInternal`.
    pub fn set_request_source_internal(&mut self, internal: bool) {
        self.kv_txn.inner_mut().set_request_source_internal(internal);
    }
    /// Go `KVTxn.SetRequestSourceType`.
    pub fn set_request_source_type(&mut self, source_type: std::borrow::Cow<'static, str>) {
        self.kv_txn.inner_mut().set_request_source_type(source_type);
    }
    /// Go `KVTxn.SetExplicitRequestSourceType`.
    pub fn set_explicit_request_source_type(&mut self, source_type: String) {
        self.kv_txn.inner_mut().set_explicit_request_source_type(source_type);
    }
    /// Sets the protocols the client may choose for this transaction.
    pub fn set_commit_protocol(&mut self, protocol: CommitProtocol) {
        let transaction = self.kv_txn.inner_mut();
        transaction.set_enable_async_commit(protocol.async_commit);
        transaction.set_enable_one_pc(protocol.one_pc);
    }
    /// Go `txn.SetOption(kv.SizeLimits, kv.TxnSizeLimits{Entry: limit, Total:
    /// kv.TxnTotalSizeLimit.Load()})`: the session's one-entry limit.
    pub fn set_entry_size_limit(&mut self, limit: u64) {
        self.set_size_limits(limit, tidb_kv::txn_total_size_limit());
    }
    /// Sets Go's assertion level at transaction activation, before SQL staging.
    pub fn set_assertion_level(&mut self, level: tidb_proto::KvrpcAssertionLevel) {
        self.set_statement_assertion_level(level);
        use tikv_client::proto::kvrpcpb::AssertionLevel;
        let level = match level {
            tidb_proto::KvrpcAssertionLevel::Off => AssertionLevel::Off,
            tidb_proto::KvrpcAssertionLevel::Fast => AssertionLevel::Fast,
            tidb_proto::KvrpcAssertionLevel::Strict => AssertionLevel::Strict,
        };
        self.kv_txn
            .inner_mut()
            .set_assertion_level(level);
    }
    /// Go `KVTxn.SetBackgroundGoroutineLifecycleHooks`.
    pub fn set_background_goroutine_lifecycle_hooks(&mut self, hooks: tikv_client::transaction::LifecycleHooks) {
        self.kv_txn
            .inner_mut()
            .set_background_task_lifecycle_hooks(hooks);
    }
    /// Go `KVTxn.SetVars(sessVars.KVVars)`: the backoff knobs the client's
    /// lock-fast and weighted backoffs read, and the session's kill signal
    /// and handler (a transaction no session owns keeps its own signal).
    pub fn set_kv_variables(
        &mut self,
        backoff_lock_fast: i32,
        backoff_weight: i32,
        disable_txn_file: bool,
        txn_file_min_mutation_size: u64,
        kill_signal: Option<&crate::session_commit_protocol::KvKillSignal>,
    ) {
        // The session's kill flag when it has one, else a flag of the
        // transaction's own (`Variables::default`'s).
        let mut variables = tikv_client::kv::Variables::new(kill_signal.map_or_else(
            || Arc::new(std::sync::atomic::AtomicU32::new(0)),
            |kill_signal| Arc::clone(&kill_signal.killed),
        ));
        variables.backoff_lock_fast = backoff_lock_fast;
        variables.backoff_weight = backoff_weight;
        variables.disable_txn_file = disable_txn_file;
        variables.txn_file_min_mutation_size = txn_file_min_mutation_size;
        variables.kill_signal_handler = kill_signal.map(|kill_signal| Arc::clone(&kill_signal.handler));
        self.kv_txn
            .inner_mut()
            .set_variables(std::sync::Arc::new(variables));
    }
    /// Go `KVSnapshot.SetNotFillCache` (`kv.NotFillCache`).
    pub fn set_not_fill_cache(&mut self, not_fill_cache: bool) {
        self.kv_txn.inner_mut().set_not_fill_cache(not_fill_cache);
    }
    /// Go `KVTxn.SetCausalConsistency`.
    pub fn set_causal_consistency(&mut self, causal: bool) {
        self.kv_txn
            .inner_mut()
            .set_causal_consistency(causal);
    }
    /// Go `KVTxn.SetKVFilter`: the commit leaves out every buffered pair the
    /// filter calls unnecessary (Go's driver installs `TiDBKVFilter`).
    pub fn set_kv_filter(&mut self, filter: Arc<dyn tikv_client::KvFilter>) {
        self.kv_txn
            .inner_mut()
            .set_kv_filter(filter);
    }
    /// Go `newLockCtx` requests existence metadata using the current statement's
    /// assertion setting, independently of the commit-time activation snapshot.
    pub fn set_statement_assertion_level(&mut self, level: tidb_proto::KvrpcAssertionLevel) {
        self.check_existence = level != tidb_proto::KvrpcAssertionLevel::Off;
    }
    /// Go `ctx.Value(util.CommitDetailCtxKey)` for this transaction's
    /// commit: the details it publishes land in `slot`.
    pub fn set_commit_details(&mut self, slot: tikv_client::util::SharedCommitDetails) {
        self.commit_details = Some(slot);
    }
    /// Go `KVSnapshot.SetRuntimeStats` (`kv.CollectRuntimeStats`): a point
    /// reader's own statistics collect the snapshot's RPCs; `None` returns
    /// collection to the transaction's own statistics.
    pub fn set_snapshot_runtime_stats(
        &mut self,
        stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>,
    ) {
        if let Some(active) = self.snapshot.set_reader_stats(stats) {
            self.kv_txn
                .inner_mut()
                .set_snapshot_runtime_stats(Some(active));
        }
    }
    /// Physical Get and BatchGet counts reported by the native snapshot.
    pub fn snapshot_point_rpc_counts(&self) -> (u64, u64) {
        self.snapshot.snapshot_point_rpc_counts()
    }
    /// Point-read response details when collection is enabled.
    pub fn snapshot_point_response_stats(&self) -> tikv_client::PointResponseStats {
        self.snapshot.snapshot_point_response_stats()
    }
    /// Go `KVTxn.GetSnapshot`: this transaction's reads, which readers share.
    #[must_use]
    pub fn snapshot(&self) -> TikvSnapshot<S> {
        self.snapshot.clone()
    }
    /// A failure with no Go error of its own: its text.
    pub(crate) fn read_error(error: impl std::fmt::Display) -> tidb_kv::Error {
        error.to_string().into()
    }
    /// Go `derr.ToTiDBErr(err)` of a transaction call's failure, as
    /// `tikvSnapshot` / `tikvTxn` return it.
    fn transaction_error(error: crate::TikvTransactionError) -> tidb_kv::Error {
        tidb_store_driver_error::driver_error::into_tidb_err(crate::driver::tikv_transaction::go_error(error))
    }
    /// [`Self::transaction_error`] of client-go's error.
    pub(crate) fn client_read_error(error: tikv_client::Error) -> tidb_kv::Error {
        Self::transaction_error(crate::TikvTransactionError::Client(error))
    }
    /// The error of a snapshot Get or BatchGet: Go `extractKeyErr`, which
    /// names the write conflict an `RCCheckTS` read meets.
    pub(crate) fn client_key_error(error: tikv_client::Error) -> tidb_kv::Error {
        crate::txn_error::extract_key_err(crate::driver::tikv_transaction::go_error(
            crate::TikvTransactionError::Client(error),
        ))
    }
    /// Replace the statement's snapshot settings without changing transaction state.
    pub fn set_snapshot_read_options(&mut self, options: &tidb_kv::SnapshotReadOptions) {
        if self.snapshot_read_options.as_ref() == Some(options) {
            return;
        }
        if let Some(context) = &options.kv_context {
            self.set_statement_kv_context(context.clone());
        }
        // A transaction's statements read by the same rules, each with
        // handles of its own: Go sets one option for each of those.
        if !self.snapshot_read_options.as_ref().is_some_and(|installed| installed.same_rules(options)) {
            Self::apply_snapshot_read_options(self.kv_txn.inner_mut(), options);
        }
        self.set_snapshot_runtime_stats(
            options
                .runtime_stats
                .as_ref()
                .map(|stats| Arc::clone(&stats.0)),
        );
        self.snapshot.state().rpc_interceptor = Some(options.rpc_interceptor.clone());
        self.snapshot_read_options = Some(options.clone());
    }

    /// Go `snapshot.SetOption(kv.CollectRuntimeStats, nil)`.
    pub fn clear_snapshot_runtime_stats(&mut self) {
        if let Some(installed) = &mut self.snapshot_read_options {
            installed.runtime_stats = None;
        }
        self.set_snapshot_runtime_stats(None);
    }

    fn apply_snapshot_read_options(
        transaction: &mut impl SnapshotReadSetters,
        options: &tidb_kv::SnapshotReadOptions,
    ) {
        use tikv_client::{ReplicaReadAdjustment, ReplicaReadSelectorOption, ReplicaReadType};
        let mode = match options.replica_read.raw() {
            1 => ReplicaReadType::Follower,
            2..=4 => ReplicaReadType::Mixed,
            5 => ReplicaReadType::Learner,
            6 => ReplicaReadType::PreferLeader,
            _ => ReplicaReadType::Leader,
        };
        // set_replica_read replaces the entire native replica configuration,
        // clearing the previous statement's labels and stale flag first.
        transaction.set_replica_read(mode);
        transaction.set_stale_read(options.is_staleness);
        transaction.set_isolation_level(if options.rc_check_ts {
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
        transaction.set_read_replica_scope(scope);
        if options.replica_read.is_closest_read() && scope != "global" {
            transaction.set_match_store_labels(vec![tikv_client::proto::metapb::StoreLabel {
                key: "zone".into(),
                value: scope.into(),
            }]);
        }
        transaction.set_snapshot_read_timeout(Duration::from_millis(options.read_timeout_ms));
        transaction.set_snapshot_resource_group_name(options.resource_group_name.as_deref().map(str::to_owned));
        transaction.set_load_based_replica_read_threshold(Duration::from_nanos(
            options.busy_threshold_ns.max(0) as u64,
        ));
        let adaptive = options.adaptive.clone();
        // Always replace the callback: an explicit transaction can change modes
        // between statements, and the prior adaptive closure must not survive.
        transaction.set_replica_read_adjuster(Arc::new(move |count| {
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


    /// Go `baseTxnContextProvider.getSnapshotByTS`: the transaction's own
    /// snapshot at `start_ts`; at any other timestamp a snapshot of its own
    /// (`GetSnapshotWithTS`) under the transaction's MemDB, kept for the
    /// statement's other readers at that timestamp. A shared snapshot is never
    /// moved to a reader's timestamp: concurrent readers at two timestamps
    /// (a locking and a plain branch of one UNION) would read at each other's.
    pub fn snapshot_at(
        &mut self,
        read_ts: u64,
        call: &tidb_gocontext::Context,
    ) -> Result<TikvSnapshot<S>, tidb_kv::Error> {
        if read_ts == self.start_ts {
            return Ok(self.snapshot.clone());
        }
        if let Some(snapshot) = self.ts_snapshot.as_ref().filter(|snapshot| snapshot.read_ts() == read_ts) {
            return Ok(snapshot.clone());
        }
        let reader = self.committed_snapshot_driver(read_ts, call)?;
        let snapshot = self.snapshot.at(Arc::clone(reader.inner().get_snapshot()), read_ts);
        self.ts_snapshot = Some(snapshot.clone());
        Ok(snapshot)
    }
    /// Go `txn.SetOption(kv.SnapshotTS, ts)`, which a READ COMMITTED provider
    /// calls for every statement: `KVSnapshot.SetSnapshotTS` drops the values
    /// the snapshot has read even when the timestamp stays, so a statement
    /// that keeps it (`RCCheckTS`) still asks the store for newer versions.
    pub fn reset_statement_reads(&mut self) {
        self.ts_snapshot = None;
        self.snapshot.reset_reads();
    }
    /// Reads through the native union store at the transaction start timestamp.
    pub fn snapshot_get(
        &self,
        key: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<SnapshotGetResult, tidb_kv::Error> {
        self.snapshot.get(key, call)
    }
    /// Reads keys through the native union store at the start timestamp.
    pub fn snapshot_batch_get(
        &self,
        keys: &[Vec<u8>],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.snapshot.batch_get(keys, call)
    }
    /// Scans the transaction view in key order.
    pub fn snapshot_scan(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tidb_kv::Error> {
        self.snapshot.scan(start, end, limit, call)
    }
    /// Go `KVTxn.GetSnapshot()`: a read-only native transaction over the same
    /// client at `read_ts`, which has none of this transaction's staged
    /// writes (the native `Transaction::get`/`scan`/`batch_get` always merge
    /// their buffer). It shares the transaction's options and ctx.
    pub(crate) fn committed_snapshot_driver(
        &mut self,
        read_ts: u64,
        call: &tidb_gocontext::Context,
    ) -> Result<tikv_client::transaction::SyncTransaction<S>, tidb_kv::Error> {
        let scan_call = tidb_kv::rpc::with_rpc_interceptor(
            &call.without_deadline(),
            self.snapshot_read_options
                .as_ref()
                .map(|o| o.rpc_interceptor.clone())
                .unwrap_or_default(),
        );
        self.calls.set(&scan_call);
        self.apply_statement_kv_context();
        let mut transaction = Self::begin_on(&self.store, read_ts, true, None, &self.calls)?;
        if let Some(options) = &self.snapshot_read_options {
            Self::apply_snapshot_read_options(&mut transaction, options);
        }
        // Go `GetSnapshotWithTS`: the session's `RequestSourceInternal`,
        // `RequestSourceType` and `ExplicitRequestSourceType`, which the
        // transaction carries since its activation.
        let source = self.kv_txn.inner().request_source().clone();
        transaction.set_request_source_internal(source.internal);
        transaction.set_request_source_type(source.source_type);
        transaction.set_explicit_request_source_type(source.explicit_source_type);
        // Go `KVTxn.GetSnapshot` shares the transaction's options and ctx.
        if let Some(ru_details) = &self.applied_kv_context.ru_details {
            transaction.set_ru_details(Arc::clone(ru_details));
        }
        if let Some(exec_details) = &self.applied_kv_context.exec_details {
            transaction.set_exec_details(Arc::clone(exec_details));
        }
        if let Some(caller) = &self.applied_kv_context.caller_context {
            transaction.set_caller_context(caller.clone());
        }
        if let Some(tagger) = &self.applied_kv_context.resource_group_tagger {
            transaction.set_resource_group_tagger(Some(tagger.for_requests()));
        }
        if let Some(policy) = &self.applied_kv_context.write_runaway {
            transaction.set_resource_control_context_provider(Some(policy.provider.clone()));
        }
        Ok(tikv_client::transaction::SyncTransaction::new(
            transaction,
            Arc::clone(self.store.runtime()),
        ))
    }

    /// Go `txn.SetOption(kv.TxnSource, source)` (`KVTxn.SetTxnSource`).
    pub fn set_txn_source(&mut self, source: u64) {
        self.kv_txn.inner_mut().set_transaction_source(source);
    }

    /// Go `txn.SetOption(kv.PrewriteEncounterLockPolicy, policy)`.
    pub fn set_prewrite_encounter_lock_policy(
        &mut self,
        policy: crate::session_commit_protocol::PrewriteEncounterLockPolicy,
    ) {
        self.kv_txn.inner_mut().set_prewrite_encounter_lock_policy(policy);
    }

    /// Go `txn.SetOption(kv.CommitTSUpperBoundCheck, check)`.
    pub fn set_commit_ts_upper_bound_check(
        &mut self,
        check: crate::session_commit_protocol::CommitTsUpperBoundCheck,
    ) {
        self.kv_txn
            .inner_mut()
            .set_commit_timestamp_upper_bound_check(move |commit_ts| (check.0)(commit_ts));
    }

    /// Attaches the SQL schema validity check to the native commit lifecycle.
    pub fn set_schema_lease(&mut self, lease: SchemaLease) {
        self.kv_txn
            .inner_mut()
            .set_schema_version(Arc::new(DriverSchemaVersion));
        self.kv_txn
            .inner_mut()
            .set_schema_lease_checker(Arc::new(DriverSchemaChecker { lease }));
    }
    /// Go `GetMemDB().SelectValueHistory(key, len(value) != 0)` on this
    /// transaction's buffer, empty without a non-delete value.
    pub fn select_staged_value(&mut self, key: &[u8]) -> Vec<u8> {
        crate::cluster_storage::select_staged_value(self.kv_txn.get_mem_buffer(), key)
    }
    /// TiDB's SQL staging handle borrows the exact buffer committed by the client.
    pub fn mem_buffer(&mut self) -> &std::sync::Arc<tikv_client::transaction::unionstore::MemDb> {
        self.sql_staging = true;
        self.kv_txn.get_mem_buffer()
    }
    /// Applies a statement plan atomically to the native staging buffer.
    pub fn stage_mutations(
        &mut self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
    ) -> Result<(), tidb_kv::Error> {
        let stage = self.staging();
        for mutation in mutations {
            if let Err(error) = self.stage_mutation(&mutation) {
                self.cleanup(stage);
                return Err(Self::transaction_error(error));
            }
        }
        self.release(stage);
        Ok(())
    }
    /// Go `tikvTxn.SetOption(kv.CommitHook, ...)` (`txn_driver.go`):
    /// client-go's `SetCommitCallback`.
    pub fn set_commit_hook(&mut self, hook: crate::session_commit_protocol::CommitHook) {
        self.kv_txn.inner_mut().set_commit_callback(move |info, error| (hook.0)(info, error));
    }
    /// Go `tikvTxn.CacheTableInfo`'s cache: the SQL buffer's, which the
    /// executors fill.
    pub fn set_idx_name_cache(&mut self, cache: crate::cluster_storage::TableInfoCache) {
        self.idx_name_cache = Some(cache);
    }
    /// Go `tikvTxn.Commit(ctx)`: client-go's commit of the staged buffer, its
    /// error through `tikvTxn.extractKeyErr`; then `CommitTS()` (0 when
    /// nothing was committed).
    pub fn commit(
        &mut self,
        call: &tidb_gocontext::Context,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        self.finish_statement(true)?;
        self.calls.set(call);
        self.apply_statement_kv_context();
        // Go `SetOptionsBeforeCommit`'s `kv.WriteCommitAdmission`: a pipelined
        // transaction takes no option.
        if let Some(policy) = self.applied_kv_context.write_runaway.as_ref().filter(|_| !self.pipelined_dml) {
            let checker = Arc::clone(&policy.checker);
            let estimate = checker.needs_commit_estimate();
            let admit = move |cost| {
                checker.before_commit(cost).map_err(|error| tikv_client::Error::External(Box::new(error)))
            };
            self.kv_txn.inner_mut().set_commit_admission(estimate, Arc::new(admit));
        }
        let commit_ts = self.kv_commit().map_err(|error| self.extract_key_err(error))?;
        Ok(commit_ts.unwrap_or_default())
    }
    /// Go `tikvTxn.extractKeyErr`.
    pub(crate) fn extract_key_err(&mut self, error: crate::TikvTransactionError) -> Box<dyn std::error::Error + Send + Sync> {
        let error = crate::driver::tikv_transaction::go_error(error);
        let source: &(dyn std::error::Error + 'static) = error.as_ref();
        if let Some(exists) = crate::txn_error::key_exists_error(source) {
            return Box::new(self.extract_key_exists_err(exists));
        }
        crate::txn_error::extract_key_err(error)
    }
    /// Go `tikvTxn.extractKeyExistsErr`: the duplicated key named from the
    /// cached table info; the value is the error's for a pipelined
    /// transaction, else the MemDB's (`SelectValueHistory`).
    fn extract_key_exists_err(&mut self, exists: &tikv_client::error::KeyExistsError) -> tidb_terror::TerrorError {
        let key = &exists.already_exist.key;
        let value = if self.pipelined_dml {
            exists.value.clone()
        } else {
            crate::cluster_storage::select_staged_value(self.kv_txn.get_mem_buffer(), key)
        };
        let hint = self
            .idx_name_cache
            .get_or_insert_with(Default::default)
            .extract_key_exists_err(key, &value);
        tidb_kv::ERR_KEY_EXISTS.gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()])
    }
    /// Go `KVTxn.Rollback`: ends the transaction and releases its locks
    /// without publishing writes.
    pub fn rollback(mut self) -> Result<(), tidb_kv::Error> {
        self.apply_statement_kv_context();
        self.kv_finish_without_writes()
            .map_err(Self::transaction_error)
    }
}
impl<S: PdClient> TikvTxn<S> {
    /// Groups rows by the regions that actually served the native scan.
    pub fn snapshot_scan_regions(
        &mut self,
        start: &[u8],
        end: &[u8],
        call: &tidb_gocontext::Context,
    ) -> Result<Vec<SnapshotScanRegion>, tidb_kv::Error> {
        self.calls.capture_scan_pages(true);
        let result = self.snapshot_scan(start, end, None, call);
        let pages = self.calls.capture_scan_pages(false);
        let rows = result?;
        // A region split or lock retry can replace a page. Associate each
        // final row with a successful response that actually supplied it.
        // Go `codecV2.DecodeResponse`: RPC interception precedes the codec,
        // while `scanner` returns logical keys and region bounds to TiDB.
        let codec = self.store.store().keyspace().txn_codec();
        let mut served = std::collections::BTreeMap::new();
        for page in pages {
            let end_key = match &codec {
                Some(codec) => codec.decode_range(&[], &page.end_key).map_err(Self::read_error)?.1,
                None => page.end_key,
            };
            for (key, value) in page.pairs {
                let key = match &codec {
                    Some(codec) => codec.decode_key(&key).map_err(Self::read_error)?,
                    None => key,
                };
                served.insert(key, (value, page.region.clone(), end_key.clone()));
            }
        }
        let mut regions: Vec<SnapshotScanRegion> = Vec::new();
        for pair in rows {
            let (value, region, end_key) = served
                .remove(&pair.0)
                .ok_or_else(|| Self::read_error("scan row has no serving response"))?;
            if value != pair.1 {
                return Err(Self::read_error("scan row disagrees with serving response"));
            }
            if let Some(last) = regions.last_mut().filter(|last| last.region == region) {
                last.pairs.push(pair);
            } else {
                regions.push(SnapshotScanRegion {
                    region,
                    end_key,
                    pairs: vec![pair],
                });
            }
        }
        Ok(regions)
    }
}
struct DriverSchemaVersion;
impl tikv_client::transaction::SchemaVersion for DriverSchemaVersion {
    fn schema_meta_version(&self) -> i64 {
        0
    }
}
struct DriverSchemaChecker {
    lease: SchemaLease,
}
impl tikv_client::transaction::SchemaLeaseChecker for DriverSchemaChecker {
    fn check_by_schema_version(
        &self,
        timestamp: u64,
        _version: &dyn tikv_client::transaction::SchemaVersion,
    ) -> tikv_client::Result<tikv_client::transaction::RelatedSchemaChange> {
        // Go returns the checker's error itself; the commit's error carries it.
        self.lease
            .check(timestamp)
            .map_err(|error| tikv_client::Error::External(Box::new(error)))?;
        Ok(tikv_client::transaction::RelatedSchemaChange {
            physical_table_ids: Vec::new(),
            action_types: Vec::new(),
            latest_info_schema: Arc::new(DriverSchemaVersion),
        })
    }
}

impl<S: PdClient> TikvTxn<S> {
    /// Go `KVTxn.SetPessimistic` (`SetOption(kv.Pessimistic)`): locks taken
    /// from now on are pessimistic locks, and commit prewrites them as such.
    pub fn set_pessimistic(&mut self, pessimistic: bool) {
        self.kv_txn
            .inner_mut()
            .set_pessimistic(pessimistic);
        self.pessimistic = pessimistic;
    }
    /// Go `KVTxn.IsPessimistic`.
    pub fn is_pessimistic(&self) -> bool {
        self.pessimistic
    }
    /// The statement timestamp used by subsequent locking reads.
    pub fn for_update_ts(&self) -> u64 {
        self.for_update_ts
    }
    /// Selects client aggressive locking for subsequent statement scopes.
    pub fn set_fair_locking(&mut self, enabled: bool) {
        self.fair_locking = enabled;
    }
    /// Whether fair locking is enabled for this transaction.
    pub fn is_in_fair_locking_mode(&self) -> bool {
        self.fair_locking
    }
    /// Greatest conflict timestamp returned by fair locking.
    pub fn max_locked_with_conflict_ts(&self) -> u64 {
        self.max_conflict_ts
    }
    /// Opens the client statement scope, reusing the SQL staging owner when bound.
    pub fn start_statement(&mut self) {
        if !self.sql_staging && self.statement_stage.is_none() {
            self.statement_stage = Some(self.staging());
        }
        if self.fair_locking && !self.is_statement_locking() {
            self.start_statement_locking();
        }
    }
    /// Completes or cancels the native statement scope while retaining ordinary locks.
    pub fn finish_statement(
        &mut self,
        successful: bool,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_statement_locking() {
            if successful {
                self.done_statement_locking()
            } else {
                self.cancel_statement_locking()
            }
            .map_err(|error| self.extract_key_err(error))?;
        }
        if let Some(stage) = self.statement_stage.take() {
            if successful {
                self.release(stage);
            } else {
                self.cleanup(stage);
            }
        }
        Ok(())
    }
    /// Go `txn.SetOption(kv.SnapshotTS, ts)` with `TxnCtx.SetForUpdateTS`:
    /// the statement's for-update timestamp, which the provider fetched
    /// (`updateForUpdateTS`), and the restart of a non-SQL user's statement
    /// stage (Go `StmtRollback`).
    pub fn set_for_update_ts(&mut self, timestamp: u64) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if timestamp <= self.for_update_ts {
            return Err("for_update_ts did not advance".into());
        }
        if let Some(stage) = self.statement_stage.take() {
            self.cleanup(stage);
            self.statement_stage = Some(self.staging());
        }
        self.for_update_ts = timestamp;
        Ok(())
    }
    /// Go `KVTxn.RetryFairLocking`, which the provider's `OnStmtRetry` calls
    /// in fair-locking mode.
    pub fn retry_fair_locking(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.is_statement_locking() {
            self.retry_statement_locking().map_err(|error| self.extract_key_err(error))?;
        }
        Ok(())
    }
    /// Go `KVTxn.CancelFairLocking`: the locks taken fairly go, and fair
    /// locking ends until it is started again.
    pub fn cancel_fair_locking(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.fair_locking = false;
        if self.is_statement_locking() {
            self.cancel_statement_locking().map_err(|error| self.extract_key_err(error))?;
        }
        Ok(())
    }
    /// Go `doLockKeys` -> `txn.LockKeys(ctx, lockCtx, keys)` for a statement
    /// whose executor built `lock_ctx` (Go `newLockCtx`): the statement's
    /// kv context applied, the lock under the statement stage, and the
    /// values the locks returned (`lockCtx.Values`) for keys this statement
    /// newly locked. `newLockCtx`'s `InitCheckExistence` is decided here,
    /// where the statement's assertion level is held.
    pub fn lock_keys_in_statement(
        &mut self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[impl AsRef<[u8]>],
        call: &tidb_gocontext::Context,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, Box<dyn std::error::Error + Send + Sync>> {
        self.calls.set(call);
        self.apply_statement_kv_context();
        self.start_statement();
        if lock_ctx.for_update_ts > 0 && self.check_existence {
            lock_ctx.init_check_existence(keys.len());
        }
        let result = self.lock_keys(lock_ctx, keys);
        // Go `doLockKeys` / `tryLockKeys`: the call's `lockKeyStats` merge
        // into the statement's exec details whether or not it locked.
        if let Some(details) = lock_ctx.stats.take() {
            if let Some(cell) = &self.snapshot.read_state().kv_context {
                cell.merge_lock_details(details, lock_ctx.in_share_mode);
            }
        }
        self.max_conflict_ts = self.max_conflict_ts.max(lock_ctx.max_locked_with_conflict_ts);
        result?;
        let values = if lock_ctx.return_values {
            lock_ctx.take_values_not_locked().collect()
        } else {
            std::collections::BTreeMap::new()
        };
        Ok(tidb_kv::transaction::AcquiredLocks {
            for_update_ts: lock_ctx.for_update_ts,
            values,
        })
    }
    /// Go `tikvTxn.LockKeys`: client-go's `LockKeys` under `lock_ctx`, its
    /// error through `extractKeyErr`, then
    /// `generateWriteConflictForLockedWithConflict`.
    pub fn lock_keys(
        &mut self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[impl AsRef<[u8]>],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // client-go's `LockKeys` runs on the statement's goroutine: without
        // a trace span to carry into the client, the lock chain runs
        // synchronously and parks the goroutine on its sends.
        // The lock's one copy of its keys: the request owns them.
        let result = self.run(|transaction| {
            transaction.lock_keys_with_context_blocking(lock_ctx, keys.iter().map(|key| key.as_ref().to_vec()))
        });
        result.map_err(|error| self.extract_key_err(crate::TikvTransactionError::Client(error)))?;
        generate_write_conflict_for_locked_with_conflict(self.start_ts, lock_ctx, keys)
    }
    /// Cancels the active statement, then [`Self::rollback`].
    pub fn rollback_statement_and_txn(
        mut self,
        call: &tidb_gocontext::Context,
    ) -> Result<(), tidb_kv::Error> {
        self.calls.set(call);
        self.apply_statement_kv_context();
        self.finish_statement(false).map_err(Self::read_error)?;
        self.rollback()
    }
}
/// Go `tikvTxn.generateWriteConflictForLockedWithConflict`: a lock fair
/// locking granted over a newer commit is `ErrWriteConflict`, naming a
/// key whose conflict is the latest.
fn generate_write_conflict_for_locked_with_conflict(
    start_ts: u64,
    lock_ctx: &tidb_kv::LockCtx,
    keys: &[impl AsRef<[u8]>],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let max = lock_ctx.max_locked_with_conflict_ts;
    if max == 0 {
        return Ok(());
    }
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/driver/txn/lockedWithConflictOccurs");
    let (table_id, rest) = keys
        .iter()
        .find(|key| {
            lock_ctx
                .returned_value(key.as_ref())
                .is_some_and(|value| value.locked_with_conflict_ts >= max)
        })
        .map_or_else(|| ("<unknown>".to_owned(), String::new()), |key| crate::txn_error::pretty_write_key(key.as_ref()));
    // TODO in Go too: the primary is not exported here.
    Err(Box::new(tidb_kv::ERR_WRITE_CONFLICT.fast_gen_by_args(&[
        start_ts.into(),
        0u64.into(),
        max.into(),
        table_id.into(),
        rest.into(),
        " primary=<unknown>".into(),
        "".into(),
        "LockedWithConflict".into(),
    ])))
}
impl<S: PdClient> Drop for TikvTxn<S> {
    fn drop(&mut self) {
        if self.kv_txn.inner_mut().is_valid() {
            if self.is_statement_locking() {
                let _ = self.cancel_statement_locking();
            }
            // Go drops a transaction that ended without a commit or rollback
            // (`doCommit` for a read-only one).
            if self.kv_txn.inner_mut().abandon().is_none() {
                let _ = self.kv_finish_without_writes();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `generateWriteConflictForLockedWithConflict`: no conflict, no
    /// error; a fair-locking grant over a newer commit is `ErrWriteConflict`
    /// at that commit, naming the key.
    #[test]
    fn a_lock_granted_with_conflict_is_go_s_write_conflict() {
        let mut lock_ctx = tikv_client::kv::LockContext::new(10, 0, std::time::SystemTime::now());
        let key = tidb_tablecodec::table_key::encode_row_key_with_handle(
            7,
            &tidb_tablecodec::table_key::RecordHandle::Int(3),
        );
        assert!(generate_write_conflict_for_locked_with_conflict(5, &lock_ctx, &[key.clone()]).is_ok());
        lock_ctx.max_locked_with_conflict_ts = 42;
        lock_ctx.insert_returned_value(
            key.clone(),
            tikv_client::kv::ReturnedValue { locked_with_conflict_ts: 42, ..Default::default() },
        );
        let error = generate_write_conflict_for_locked_with_conflict(5, &lock_ctx, &[key]).unwrap_err();
        assert!(tidb_kv::ERR_WRITE_CONFLICT.equal(Some(error.as_ref())));
        assert_eq!(
            error.to_string(),
            "[kv:9007]Write conflict, txnStartTS=5, conflictStartTS=0, conflictCommitTS=42, \
             key={tableID=7, handle=3} primary=<unknown>, reason=LockedWithConflict [try again later]"
        );
    }

    /// Go `tikvSnapshot`'s `derr.ToTiDBErr`: an exhausted backoff's
    /// sentinel reaches the client with its TiDB code.
    #[test]
    fn native_snapshot_errors_reach_the_sql_backoff_conversion() {
        for (error, expected_code) in [
            (tikv_client::error::ERR_TIKV_SERVER_TIMEOUT, 9002),
            (tikv_client::error::ERR_RESOLVE_LOCK_TIMEOUT, 9004),
            (tikv_client::error::ERR_REGION_UNAVAILABLE, 9005),
        ] {
            let error = TikvTxn::<tikv_client::PdRpcClient>::client_read_error(error.into());
            let sql = tidb_store_driver_error::pessimistic_lock_error::go_error_to_sql_error(&*error);
            assert_eq!(sql.code, expected_code, "{error}");
        }
    }

    /// client-go `KVSnapshot`'s `CheckVisibility` failure is
    /// `ErrTxnAbortedByGC` (9006) after Go's `ToTiDBErr`, not a generic read
    /// diagnostic.
    #[test]
    fn a_gc_aborted_snapshot_read_keeps_its_identity() {
        let cache = tikv_client::tikv::TxnSafePointCache::new(450, std::time::Instant::now());
        let aborted = cache.check_visibility(449).unwrap_err();
        let error = TikvTxn::<tikv_client::PdRpcClient>::client_read_error(aborted);
        assert!(error.to_string().starts_with("[tikv:9006]"), "{error}");
    }
}

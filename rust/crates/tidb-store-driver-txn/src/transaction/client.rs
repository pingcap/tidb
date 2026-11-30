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
use tidb_kv::gc_state::VisibilityError;
use tidb_kv::rpc::UnaryCallContext;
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
    store: TikvStore<S>,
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
    idx_name_cache: crate::cluster_storage::TableInfoCache,
    snapshot_read_options: Option<tidb_kv::SnapshotReadOptions>,
    /// The commit hook's protocol, `pipelined` and `flush_wait_ms`.
    commit_mode: Arc<std::sync::Mutex<Option<(CommittedProtocol, bool, i64)>>>,
    /// Go `KVTxn.isPessimistic`.
    pessimistic: bool,
    /// The statement timestamp locking reads and locks use (Go
    /// `LockCtx.ForUpdateTS`); the start timestamp until a statement
    /// advances it.
    for_update_ts: u64,
    fair_locking: bool,
    max_conflict_ts: u64,
    lock_expired: Arc<std::sync::atomic::AtomicU32>,
    statement_stage: Option<tidb_kv::StagingHandle>,
    /// The statement values last installed on the client transaction.
    applied_kv_context: tidb_kv::StatementKvContext,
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
}
impl<S: PdClient> TikvTxn<S> {
    /// Go `tikvStore.Begin` at `start_ts`: the store's own transaction, with
    /// its lock resolver context, read validation and txn safe point.
    pub fn new_opened(
        store: &TikvStore<S>,
        start_ts: u64,
        read_only: bool,
        authority_id: u64,
    ) -> Result<Self, OptimisticCoordinatorError> {
        Self::new_opened_with(store, start_ts, read_only, None, authority_id)
    }

    /// [`Self::new_opened`] with Go `tikv.WithPipelinedTxn`'s options: a
    /// pipelined transaction, whose MemDB flushes while it runs.
    pub fn new_opened_with(
        store: &TikvStore<S>,
        start_ts: u64,
        read_only: bool,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        authority_id: u64,
    ) -> Result<Self, OptimisticCoordinatorError> {
        if start_ts == 0 {
            return Err(OptimisticCoordinatorError::Timestamp(
                "a transaction requires a nonzero start timestamp".into(),
            ));
        }
        let calls = CallSlot::default();
        let transaction = Self::begin_on(store, start_ts, read_only, pipelined, &calls)?;
        Ok(Self::from_kv_txn(store, transaction, read_only, authority_id, calls))
    }

    /// Go `NewTiKVTxn(txn *tikv.KVTxn)`: TiDB's transaction over a begun
    /// client transaction, with Go `newTiKVTxn`'s `SetKVFilter(TiDBKVFilter{})`.
    pub fn new_tikv_txn(store: &TikvStore<S>, mut transaction: tikv_client::Transaction<S>) -> Self {
        let calls = CallSlot::default();
        transaction.add_rpc_interceptor(calls.interceptor());
        transaction.set_kv_filter(Arc::new(TidbKvFilter));
        Self::from_kv_txn(store, transaction, false, 0, calls)
    }

    fn from_kv_txn(
        store: &TikvStore<S>,
        mut transaction: tikv_client::Transaction<S>,
        read_only: bool,
        authority_id: u64,
        calls: CallSlot,
    ) -> Self {
        let start_ts = transaction.start_timestamp().version();
        let snapshot_stats = Arc::new(tikv_client::SnapshotRuntimeStats::default());
        transaction.set_snapshot_runtime_stats(Some(snapshot_stats.clone()));
        let commit_mode = Arc::new(std::sync::Mutex::new(None));
        let observed_mode = commit_mode.clone();
        // Go `kv.CommitHook`: client-go's `TxnInfo` of the commit.
        transaction.set_commit_callback(move |info, _| {
            if let Ok(info) = serde_json::from_str::<serde_json::Value>(&info) {
                let protocol = match info["txn_commit_mode"].as_str() {
                    Some("1pc") => Some(CommittedProtocol::OnePc),
                    Some("async_commit") => Some(CommittedProtocol::AsyncCommit),
                    Some("2pc") => Some(CommittedProtocol::TwoPhase),
                    _ => None,
                };
                *observed_mode.lock().unwrap_or_else(|e| e.into_inner()) = protocol.map(|protocol| {
                    (
                        protocol,
                        info["pipelined"].as_bool().unwrap_or(false),
                        info["flush_wait_ms"].as_i64().unwrap_or(0),
                    )
                });
            }
        });
        let pipelined_dml = transaction.is_pipelined();
        let kv_txn =
            tikv_client::transaction::SyncTransaction::new(transaction, Arc::clone(store.runtime()));
        let snapshot = TikvSnapshot::new(
            kv_txn.get_union_store(),
            calls.clone(),
            start_ts,
            snapshot_stats,
        );
        let mut txn = Self {
            snapshot,
            ts_snapshot: None,
            idx_name_cache: Default::default(),
            kv_txn,
            pipelined_dml,
            read_only,
            commit_details: None,
            store: store.clone(),
            calls,
            sql_staging: false,
            check_existence: false,
            start_ts,
            _start_ts_guard: tidb_kv::inner_txn::ACTIVE_START_TS.hold(start_ts),
            authority_id,
            snapshot_read_options: None,
            commit_mode,
            pessimistic: false,
            for_update_ts: start_ts,
            fair_locking: false,
            max_conflict_ts: 0,
            lock_expired: Default::default(),
            statement_stage: None,
            applied_kv_context: Default::default(),
        };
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
    ) -> Result<tikv_client::Transaction<S>, OptimisticCoordinatorError> {
        let options = TransactionOptions::new_optimistic()
            .drop_check(tikv_client::CheckLevel::Warn)
            .start_timestamp(Timestamp::from_version(start_ts));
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
            .block_on(store.store().begin_with_options(options))
            .map_err(Self::client_read_error)?;
        transaction.add_rpc_interceptor(calls.interceptor());
        // Go `newTiKVTxn` -> `txn.SetKVFilter(TiDBKVFilter{})`.
        transaction.set_kv_filter(Arc::new(TidbKvFilter));
        Ok(transaction)
    }
}

/// Go `pkg/store/driver/txn.TiDBKVFilter`: an untouched index key/value --
/// an UPDATE inside a transaction rewrites unchanged index entries into its
/// memory buffer with the untouched flag -- is never committed.
struct TidbKvFilter;

impl tikv_client::KvFilter for TidbKvFilter {
    fn is_unnecessary_key_value(
        &self,
        key: &[u8],
        value: &[u8],
        flags: tikv_client::MutationFlags,
    ) -> tikv_client::Result<bool> {
        let untouched = tidb_tablecodec::table_key::is_untouched_index_kv(key, value);
        if untouched && flags.presumes_key_not_exists() {
            return Err(tikv_client::Error::StringError(
                "unexpected path the untouched key value with PresumeKeyNotExists flag".to_owned(),
            ));
        }
        Ok(untouched)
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
        let Some(context) = self.snapshot.read_state().kv_context.as_ref().map(|cell| cell.get()) else {
            return;
        };
        // Go `util.SetSessionID(ctx, ConnectionID)`.
        if let Some(session_id) = context.session_id {
            self.kv_txn.inner_mut().set_context_session_id(session_id);
        }
        // The ctx Go passes the transaction's calls, with its interceptor.
        if let Some(caller) = &context.caller_context {
            self.kv_txn.inner_mut().set_caller_context(caller.clone());
        }
        if let Some(ru_details) = &context.ru_details {
            let applied = self
                .applied_kv_context
                .ru_details
                .as_ref()
                .is_some_and(|applied| Arc::ptr_eq(applied, ru_details));
            if !applied {
                self.kv_txn
                    .set_ru_details(Arc::clone(ru_details));
            }
        }
        if let Some(exec_details) = &context.exec_details {
            let applied = self
                .applied_kv_context
                .exec_details
                .as_ref()
                .is_some_and(|applied| Arc::ptr_eq(applied, exec_details));
            if !applied {
                self.kv_txn
                    .set_exec_details(Arc::clone(exec_details));
            }
        }
        // The slot is per statement; a statement without one commits without
        // publishing details.
        self.commit_details = context.commit_details.clone();
        if let Some(tagger) = &context.resource_group_tagger {
            let applied = self.applied_kv_context.resource_group_tagger.as_ref();
            // Go: a pipelined transaction may already flush in the
            // background, so its tagger is not touched once it is set.
            let pipelined =
                applied.is_some() && self.kv_txn.inner_mut().is_pipelined();
            if !pipelined && !applied.is_some_and(|applied| Arc::ptr_eq(applied, tagger)) {
                let tagger = Arc::clone(tagger);
                self.kv_txn
                    .inner_mut()
                    .set_resource_group_tagger(Some(Arc::new(
                        move |request: &mut dyn tikv_client::tikv::Request| {
                            tagger().build(Some(&mut tidb_kv::ClientRequest(request)));
                        },
                    )));
            }
        }
        // Go `txn.SetOption(kv.RequestSourceType, ...)` per statement
        // (`setRequestSource`, `prepareTxn`).
        if let Some(source_type) = &context.request_source_type {
            if self.applied_kv_context.request_source_type.as_ref() != Some(source_type) {
                self.kv_txn
                    .inner_mut()
                    .set_request_source_type(source_type.clone());
            }
        }
        if let Some(name) = &context.resource_group_name {
            if self.applied_kv_context.resource_group_name.as_ref() != Some(name) {
                tidb_kv::new_txn::TxnResourceGroup::set_resource_group_name(self, name);
            }
        }
        self.applied_kv_context = context;
    }
    /// Go `KVTxn.SetRequestSourceInternal` / `SetRequestSourceType` /
    /// `SetExplicitRequestSourceType`.
    pub fn set_request_source(&mut self, source: &tidb_kv::RequestSource) {
        self.set_request_source_internal(source.internal);
        self.set_request_source_type(source.source_type.clone());
        self.set_explicit_request_source_type(source.explicit_source_type.clone());
    }
    /// Go `KVTxn.SetRequestSourceInternal`.
    pub fn set_request_source_internal(&mut self, internal: bool) {
        self.kv_txn.inner_mut().set_request_source_internal(internal);
    }
    /// Go `KVTxn.SetRequestSourceType`.
    pub fn set_request_source_type(&mut self, source_type: String) {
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
        kill_signal: Option<&crate::session_commit_protocol::KvKillSignal>,
    ) {
        let mut variables = tikv_client::kv::Variables {
            backoff_lock_fast,
            backoff_weight,
            ..tikv_client::kv::Variables::default()
        };
        if let Some(kill_signal) = kill_signal {
            variables.killed = Arc::clone(&kill_signal.killed);
            variables.kill_signal_handler = Some(Arc::clone(&kill_signal.handler));
        }
        self.kv_txn
            .inner_mut()
            .set_variables(std::sync::Arc::new(variables));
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
    pub(crate) fn read_error(error: impl std::fmt::Display) -> OptimisticCoordinatorError {
        OptimisticCoordinatorError::SnapshotGet(error.to_string())
    }
    fn transaction_error(error: crate::TikvTransactionError) -> OptimisticCoordinatorError {
        match error {
            crate::TikvTransactionError::Buffer(crate::driver::tikv_mem_buffer::TikvMemBufferError::Kv(error)) => {
                OptimisticCoordinatorError::Storage(error)
            }
            crate::TikvTransactionError::Client(
                error @ tikv_client::Error::TransactionAbortedByGc(_),
            ) => Self::client_read_error(error),
            error => Self::read_error(error),
        }
    }
    pub(crate) fn client_read_error(error: tikv_client::Error) -> OptimisticCoordinatorError {
        // client-go `KVSnapshot`'s `CheckVisibility` failure keeps its own
        // identity, so Go's `ToTiDBErr` gives it `ErrTxnAbortedByGC`.
        if let tikv_client::Error::TransactionAbortedByGc(_) = &error {
            return OptimisticCoordinatorError::Visibility(VisibilityError::from_client_error(
                error,
            ));
        }
        match crate::driver::tikv_transaction::classify_client_cause(&error) {
            TransactionCause::BackoffExhausted { terminal, detail } => {
                OptimisticCoordinatorError::SnapshotBackoff { terminal, detail }
            }
            _ => Self::read_error(error),
        }
    }
    /// Replace the statement's snapshot settings without changing transaction state.
    pub fn set_snapshot_read_options(&mut self, options: &tidb_kv::SnapshotReadOptions) {
        if self.snapshot_read_options.as_ref() == Some(options) {
            return;
        }
        if let Some(context) = &options.kv_context {
            self.set_statement_kv_context(context.clone());
        }
        Self::apply_snapshot_read_options(self.kv_txn.inner_mut(), options);
        self.set_snapshot_runtime_stats(
            options
                .runtime_stats
                .as_ref()
                .map(|stats| Arc::clone(&stats.0)),
        );
        self.snapshot.state().rpc_interceptor = Some(options.rpc_interceptor.clone());
        self.snapshot_read_options = Some(options.clone());
    }

    fn apply_snapshot_read_options(
        transaction: &mut tikv_client::Transaction<S>,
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
        transaction.set_snapshot_resource_group_name(options.resource_group_name.clone());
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
        call: &UnaryCallContext,
    ) -> Result<TikvSnapshot<S>, OptimisticCoordinatorError> {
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
    /// Reads through the native union store at the transaction start timestamp.
    pub fn snapshot_get(
        &self,
        key: &[u8],
        call: &UnaryCallContext,
    ) -> Result<SnapshotGetResult, OptimisticCoordinatorError> {
        self.snapshot.get(key, call)
    }
    /// Reads at a statement timestamp.
    pub fn snapshot_get_at(
        &mut self,
        key: &[u8],
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<SnapshotGetResult, OptimisticCoordinatorError> {
        self.snapshot_at(read_ts, call)?.get(key, call)
    }
    /// Reads keys through the native union store at the start timestamp.
    pub fn snapshot_batch_get(
        &self,
        keys: &[Vec<u8>],
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        self.snapshot.batch_get(keys, call)
    }
    /// Batch reads keys at a statement timestamp.
    pub fn snapshot_batch_get_at(
        &mut self,
        keys: &[Vec<u8>],
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        self.snapshot_at(read_ts, call)?.batch_get(keys, call)
    }
    /// Scans the transaction view in key order.
    pub fn snapshot_scan(
        &self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        self.snapshot.scan(start, end, limit, call)
    }
    /// Scans at a statement timestamp with cancellation shared across pages.
    pub fn snapshot_scan_at(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        self.snapshot_at(read_ts, call)?.scan(start, end, limit, call)
    }
    /// Go `KVTxn.GetSnapshot()`: a read-only native transaction over the same
    /// client at `read_ts`, which has none of this transaction's staged
    /// writes (the native `Transaction::get`/`scan`/`batch_get` always merge
    /// their buffer). It shares the transaction's options and ctx.
    pub(crate) fn committed_snapshot_driver(
        &mut self,
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<tikv_client::transaction::SyncTransaction<S>, OptimisticCoordinatorError> {
        let scan_call = UnaryCallContext::with_optional_deadline(None, call.cancellation().clone())
            .with_rpc_interceptor(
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
            let tagger = Arc::clone(tagger);
            transaction.set_resource_group_tagger(Some(Arc::new(
                move |request: &mut dyn tikv_client::tikv::Request| {
                    tagger().build(Some(&mut tidb_kv::ClientRequest(request)));
                },
            )));
        }
        Ok(tikv_client::transaction::SyncTransaction::new(
            transaction,
            Arc::clone(self.store.runtime()),
        ))
    }

    /// Go `KVTxn.GetSnapshot().Iter`: scans the committed snapshot at
    /// `read_ts` WITHOUT this transaction's staged writes.
    pub fn snapshot_scan_committed_at(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: Option<usize>,
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        let mut committed = self.committed_snapshot_driver(read_ts, call)?;
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let range = (
            Included(start.to_vec()),
            if end.is_empty() {
                Unbounded
            } else {
                Excluded(end.to_vec())
            },
        );
        let values = crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| {
                transaction.scan(
                    range,
                    limit.unwrap_or(u32::MAX as usize).min(u32::MAX as usize) as u32,
                )
            })
            .map_err(Self::client_read_error)?
            .map(|pair| (Vec::from(pair.0), pair.1))
            .collect();
        Ok(values)
    }

    /// Go `KVTxn.GetSnapshot().Get`: one key of the committed snapshot at
    /// `read_ts`, WITHOUT this transaction's staged writes.
    pub fn snapshot_get_committed_at(
        &mut self,
        key: &[u8],
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<Option<Vec<u8>>, OptimisticCoordinatorError> {
        let mut committed = self.committed_snapshot_driver(read_ts, call)?;
        crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| transaction.get(key.to_vec()))
            .map_err(Self::client_read_error)
    }

    /// Go `KVTxn.GetSnapshot().BatchGet`: the keys of the committed snapshot
    /// at `read_ts`, WITHOUT this transaction's staged writes.
    pub fn snapshot_batch_get_committed_at(
        &mut self,
        keys: &[Vec<u8>],
        read_ts: u64,
        call: &UnaryCallContext,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, OptimisticCoordinatorError> {
        let mut committed = self.committed_snapshot_driver(read_ts, call)?;
        let values = crate::driver::tikv_transaction::run_kv_txn(&mut committed, |transaction| transaction.batch_get_with_options(keys.iter().cloned(), &[]))
            .map_err(Self::client_read_error)?
            .into_iter()
            .map(|(key, entry)| (Vec::from(key), entry.value))
            .collect();
        Ok(values)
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
    ) -> Result<(), OptimisticCoordinatorError> {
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
    /// Commits the authoritative buffer through the client protocol engine.
    pub fn commit(
        mut self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        call: &UnaryCallContext,
    ) -> Result<OptimisticCommitOutcome, OptimisticCoordinatorError> {
        self.finish_statement(true).map_err(Self::read_error)?;
        self.stage_mutations(mutations)?;
        self.calls.set(call);
        self.apply_statement_kv_context();
        let mut outcome = self.commit_staged()
            .map_err(Self::transaction_error)?;
        let receipt = match &mut outcome {
            OptimisticCommitOutcome::Committed(value) => &mut value.receipt,
            OptimisticCommitOutcome::RolledBack(value) => &mut value.receipt,
            OptimisticCommitOutcome::Undetermined(value) => &mut value.receipt,
            OptimisticCommitOutcome::CleanupFailed(value) => &mut value.receipt,
        };
        receipt.authority_id = self.authority_id;
        if let Some((mode, pipelined, flush_wait_ms)) = *self.commit_mode.lock().unwrap_or_else(|e| e.into_inner()) {
            receipt.commit_protocol = mode;
            receipt.pipelined = pipelined;
            receipt.flush_wait_ms = flush_wait_ms;
        }
        Ok(outcome)
    }
    /// Go `tikvTxn.CacheTableInfo`'s cache: the SQL buffer's, which the
    /// executors fill.
    pub fn set_idx_name_cache(&mut self, cache: crate::cluster_storage::TableInfoCache) {
        self.idx_name_cache = cache;
    }
    /// Go `tikvTxn.Commit(ctx)`: client-go's commit of the staged buffer, its
    /// error through `tikvTxn.extractKeyErr`. The receipt is the commit's
    /// facts the session reads afterwards (Go `CommitTS()` and the commit
    /// hook's `TxnInfo`).
    pub fn go_commit(
        mut self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        call: &UnaryCallContext,
    ) -> Result<OptimisticTransactionReceipt, Box<dyn std::error::Error + Send + Sync>> {
        self.finish_statement(true).map_err(Self::read_error)?;
        self.stage_mutations(mutations)?;
        self.calls.set(call);
        self.apply_statement_kv_context();
        let (mutation_count, primary_key) = self.staged_stats_with_primary();
        let mut receipt = OptimisticTransactionReceipt::new(0, self.start_ts, primary_key, mutation_count);
        let commit_ts = self.kv_commit().map_err(|error| self.extract_key_err(error))?;
        receipt.commit_ts = commit_ts.unwrap_or_default();
        receipt.authority_id = self.authority_id;
        if let Some((mode, pipelined, flush_wait_ms)) = *self.commit_mode.lock().unwrap_or_else(|e| e.into_inner()) {
            receipt.commit_protocol = mode;
            receipt.pipelined = pipelined;
            receipt.flush_wait_ms = flush_wait_ms;
        }
        Ok(receipt)
    }
    /// Go `tikvTxn.extractKeyErr`.
    fn extract_key_err(&mut self, error: crate::TikvTransactionError) -> Box<dyn std::error::Error + Send + Sync> {
        let error = crate::driver::tikv_transaction::go_error(error);
        let source: &(dyn std::error::Error + 'static) = error.as_ref();
        if let Some(exists) = tikv_client::error::chain(source)
            .find_map(|e| e.downcast_ref::<tikv_client::error::KeyExistsError>())
        {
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
        let hint = self.idx_name_cache.extract_key_exists_err(key, &value);
        tidb_kv::ERR_KEY_EXISTS.gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()])
    }
    /// Ends the transaction and releases client-owned locks without publishing writes.
    pub fn finish_without_writes(
        mut self,
    ) -> Result<ReadOnlyTransaction, OptimisticCoordinatorError> {
        self.apply_statement_kv_context();
        self.kv_finish_without_writes()
            .map_err(Self::transaction_error)?;
        Ok(ReadOnlyTransaction {
            authority_id: self.authority_id,
            start_ts: self.start_ts,
            state: OptimisticTransactionState::ReadOnly,
        })
    }
}
impl<S: PdClient> TikvTxn<S> {
    /// Groups rows by the regions that actually served the native scan.
    pub fn snapshot_scan_regions(
        &mut self,
        start: &[u8],
        end: &[u8],
        call: &UnaryCallContext,
    ) -> Result<Vec<SnapshotScanRegion>, OptimisticCoordinatorError> {
        self.calls.capture_scan_pages(true);
        let result = self.snapshot_scan(start, end, None, call);
        let pages = self.calls.capture_scan_pages(false);
        let rows = result?;
        // A region split or lock retry can replace a page. Associate each
        // final row with a successful response that actually supplied it.
        // Go `codecV2.DecodeResponse`: RPC interception precedes the codec,
        // while `scanner` returns logical keys and region bounds to TiDB.
        let codec = match self.store.store().keyspace() {
            tikv_client::request::Keyspace::Enable { keyspace_id } => Some(
                tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, keyspace_id)
                    .map_err(Self::read_error)?
            ),
            _ => None,
        };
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
    /// Whether the native heartbeat marked the transaction lock expired.
    pub fn lock_expired(&self) -> bool {
        self.lock_expired.load(std::sync::atomic::Ordering::Acquire) != 0
    }
    /// Greatest conflict timestamp returned by fair locking.
    pub fn max_locked_with_conflict_ts(&self) -> u64 {
        self.max_conflict_ts
    }
    /// Reads at the current pessimistic statement timestamp.
    pub fn for_update_get(
        &mut self,
        key: &[u8],
        call: &UnaryCallContext,
    ) -> Result<Option<Vec<u8>>, OptimisticCoordinatorError> {
        self.snapshot_get_at(key, self.for_update_ts, call)
            .map(|r| r.value)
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
    ) -> Result<(), tidb_kv::transaction::PessimisticLockFailure> {
        if self.is_statement_locking() {
            if successful {
                self.done_statement_locking()
            } else {
                self.cancel_statement_locking()
            }
            .map_err(lock_error)?;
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
    /// Allocates a fresh statement timestamp and forwards the native fair retry hook.
    pub fn advance_for_update_ts(&mut self) -> Result<u64, tidb_kv::transaction::PessimisticLockFailure> {
        let store = &self.store;
        let timestamp = store
            .block_on(store.store().current_timestamp())
            .map_err(|error| {
                tidb_kv::transaction::PessimisticLockFailure::Transaction(TransactionCause::Timestamp {
                    detail: error.to_string(),
                })
            })?
            .version();
        if timestamp <= self.for_update_ts {
            return Err(tidb_kv::transaction::PessimisticLockFailure::Transaction(
                TransactionCause::Timestamp {
                    detail: "for_update_ts did not advance".to_owned(),
                },
            ));
        }
        if self.is_statement_locking() {
            self.retry_statement_locking().map_err(lock_error)?;
        }
        if let Some(stage) = self.statement_stage.take() {
            self.cleanup(stage);
            self.statement_stage = Some(self.staging());
        }
        self.for_update_ts = timestamp;
        Ok(timestamp)
    }
    /// Forwards statement locking and absence checks to the native client.
    pub fn acquire_locks(
        &mut self,
        keys: &[Vec<u8>],
        wait: tidb_kv::transaction::LockWaitTime,
        call: &UnaryCallContext,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, tidb_kv::transaction::PessimisticLockFailure> {
        self.acquire(keys, wait, call, false, false, false)
    }
    /// Locks keys and returns values from the statement lock context.
    pub fn acquire_locks_returning_values(
        &mut self,
        keys: &[Vec<u8>],
        wait: tidb_kv::transaction::LockWaitTime,
        call: &UnaryCallContext,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, tidb_kv::transaction::PessimisticLockFailure> {
        self.acquire(keys, wait, call, true, false, false)
    }
    /// Go `LockCtx.LockOnlyIfExists` with `InitReturnValues`: locks only the
    /// keys that exist, returning every key's value (read committed's
    /// `lockKeyIfExists`).
    pub fn acquire_locks_returning_values_if_exist(
        &mut self,
        keys: &[Vec<u8>],
        wait: tidb_kv::transaction::LockWaitTime,
        call: &UnaryCallContext,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, tidb_kv::transaction::PessimisticLockFailure> {
        self.acquire(
            keys,
            wait,
            call,
            true,
            true,
            false,
        )
    }
    /// Go `newLockCtx(..., inSharedMode=true)`: shared pessimistic locks,
    /// which `handlePessimisticDML` takes on a foreign-key check's keys.
    pub fn acquire_shared_locks(
        &mut self,
        keys: &[Vec<u8>],
        wait: tidb_kv::transaction::LockWaitTime,
        call: &UnaryCallContext,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, tidb_kv::transaction::PessimisticLockFailure> {
        self.acquire(keys, wait, call, false, false, true)
    }
    fn acquire(
        &mut self,
        keys: &[Vec<u8>],
        wait: tidb_kv::transaction::LockWaitTime,
        call: &UnaryCallContext,
        return_values: bool,
        lock_only_if_exists: bool,
        in_share_mode: bool,
    ) -> Result<tidb_kv::transaction::AcquiredLocks, tidb_kv::transaction::PessimisticLockFailure> {
        self.calls.set(call);
        self.apply_statement_kv_context();
        self.start_statement();
        let before: std::collections::BTreeSet<_> = self.locked_keys().into_iter().collect();
        let wait_ms = match wait {
            tidb_kv::transaction::LockWaitTime::NoWait => -1,
            tidb_kv::transaction::LockWaitTime::AlwaysWait => i64::MAX,
            tidb_kv::transaction::LockWaitTime::Timeout(timeout) => {
                i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX)
            }
        };
        // Go `StmtCtx.GetLockWaitStartTime`: one origin for every retry of this statement.
        let wait_start = self.applied_kv_context.lock_wait_start.unwrap_or_else(std::time::SystemTime::now);
        if let Some(cell) = self.snapshot.read_state().kv_context.clone() {
            let mut current = cell.get();
            current.lock_wait_start = Some(wait_start);
            cell.publish(current);
        }
        let mut context = tikv_client::kv::LockContext::new(self.for_update_ts, wait_ms, wait_start);
        context.max_execution_deadline = self.applied_kv_context.max_execution_deadline;
        if let Some(lock_expired) = &self.applied_kv_context.lock_expired {
            self.lock_expired = lock_expired.clone();
        }
        context.lock_expired = Some(self.lock_expired.clone());
        // Go `executor.newLockCtx`: keep the session signal alive for keepAlive.
        context.killed = self.applied_kv_context.killed.clone();
        // Go `newLockCtx`'s `lockCtx.ResourceGroupTagger`: the first
        // mutation's key; no mutation answers no tag.
        if let Some(tagger) = &self
            .applied_kv_context
            .pessimistic_lock_resource_group_tagger
        {
            let tagger = Arc::clone(tagger);
            context.resource_group_tagger = Some(Arc::new(
                move |request: &tikv_client::proto::kvrpcpb::PessimisticLockRequest| {
                    request
                        .mutations
                        .first()
                        .map_or_else(Vec::new, |mutation| tagger(&mutation.key))
                },
            ));
        }
        if return_values {
            context.init_return_values(keys.len());
        }
        context.lock_only_if_exists = lock_only_if_exists;
        context.in_share_mode = in_share_mode;
        if self.for_update_ts > 0 && self.check_existence {
            context.init_check_existence(keys.len());
        }
        let newly_locked = keys
            .iter()
            .filter(|key| {
                !before.contains(*key)
                    && !self.kv_txn
                        .inner_mut()
                        .is_in_aggressive_locking_stage((*key).clone())
            })
            .cloned()
            .collect();
        self.run(|transaction| {
                let context = &mut context;
                async move {
                    transaction
                        .lock_keys_with_context(context, keys.iter().cloned())
                        .await
                }
            })
            .map_err(|error| {
                let mut failure = lock_error(crate::TikvTransactionError::Client(error));
                if let [requested] = keys {
                    match &mut failure {
                        tidb_kv::transaction::PessimisticLockFailure::LockAcquireFailAndNoWaitSet { key }
                        | tidb_kv::transaction::PessimisticLockFailure::LockWaitTimeout { key } => {
                            key.clone_from(requested)
                        }
                        _ => {}
                    }
                }
                failure
            })?;
        if context.max_locked_with_conflict_ts != 0 {
            // Go `tikvTxn.generateWriteConflictForLockedWithConflict`.
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/driver/txn/lockedWithConflictOccurs");
        }
        self.max_conflict_ts = self
            .max_conflict_ts
            .max(context.max_locked_with_conflict_ts);
        let mut values = std::collections::BTreeMap::new();
        let mut locked_with_conflict = Vec::new();
        for key in keys {
            if let Some(value) = context.returned_value(key) {
                if value.locked_with_conflict_ts > 0 {
                    locked_with_conflict.push((key.clone(), value.locked_with_conflict_ts));
                }
                if return_values && !value.already_locked && value.locked_with_conflict_ts == 0 {
                    values.insert(key.clone(), value.exists.then(|| value.value.clone()));
                }
            }
        }
        Ok(tidb_kv::transaction::AcquiredLocks {
            for_update_ts: self.for_update_ts,
            keys: newly_locked,
            locked_with_conflict,
            values,
            lock_keys_detail: context.stats.take(),
        })
    }
    /// Cancels the active statement and rolls back the native transaction.
    pub fn rollback(
        mut self,
        call: &UnaryCallContext,
    ) -> Result<ReadOnlyTransaction, OptimisticCoordinatorError> {
        self.calls.set(call);
        self.apply_statement_kv_context();
        self.finish_statement(false).map_err(Self::read_error)?;
        self.finish_without_writes()
    }
}
fn lock_error(error: crate::TikvTransactionError) -> tidb_kv::transaction::PessimisticLockFailure {
    if let crate::TikvTransactionError::Client(error) = &error {
        if tikv_client::error::is_lock_acquire_fail_and_no_wait_set(error) {
            return tidb_kv::transaction::PessimisticLockFailure::LockAcquireFailAndNoWaitSet { key: Vec::new() };
        }
        if tikv_client::error::is_lock_wait_timeout(error) {
            return tidb_kv::transaction::PessimisticLockFailure::LockWaitTimeout { key: Vec::new() };
        }
        fn unwrapped(error: &tikv_client::Error) -> &tikv_client::Error {
            match error {
                tikv_client::Error::PessimisticLockError { inner, .. } => unwrapped(inner),
                tikv_client::Error::ExtractedErrors(errors)
                | tikv_client::Error::MultipleKeyErrors(errors)
                    if !errors.is_empty() =>
                {
                    unwrapped(&errors[0])
                }
                _ => error,
            }
        }
        // Go `ToTiDBErr`: retain the killer signal and the statement boundary.
        if matches!(unwrapped(error), tikv_client::Error::QueryInterruptedWithSignal(_)) {
            if let tidb_store_driver_error::driver_error::ConvertedDriverError::Terror(converted) =
                tidb_store_driver_error::driver_error::to_tidb_err(error)
            {
                return tidb_kv::transaction::PessimisticLockFailure::Interrupted(converted);
            }
        }
        if let tikv_client::Error::Deadlock(deadlock) = unwrapped(error) {
            return tidb_kv::transaction::PessimisticLockFailure::Deadlock(deadlock.clone());
        }
    }
    match crate::driver::tikv_transaction::classify_cause(&error) {
        TransactionCause::WriteConflict { detail, .. } => {
            tidb_kv::transaction::PessimisticLockFailure::WriteConflict { detail }
        }
        cause => tidb_kv::transaction::PessimisticLockFailure::Transaction(cause),
    }
}

impl<S: PdClient> Drop for TikvTxn<S> {
    fn drop(&mut self) {
        if self.kv_txn.inner_mut().is_valid() {
            if self.is_statement_locking() {
                let _ = self.cancel_statement_locking();
            }
            let _ = self.kv_finish_without_writes();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_snapshot_errors_reach_the_sql_backoff_conversion() {
        for (error, expected_code) in [
            (tikv_client::error::ERR_TIKV_SERVER_TIMEOUT, 9002),
            (tikv_client::error::ERR_RESOLVE_LOCK_TIMEOUT, 9004),
            (tikv_client::error::ERR_REGION_UNAVAILABLE, 9005),
        ] {
            let error =
                TikvTxn::<tikv_client::PdRpcClient>::client_read_error(error.into());
            assert!(
                matches!(error, OptimisticCoordinatorError::SnapshotBackoff { .. }),
                "native backoff was flattened: {error:?}"
            );
            let sql = tidb_store_driver_error::coordinator::coordinator_sql_error(error);
            assert_eq!(sql.code, expected_code);
        }
    }

    /// client-go `KVSnapshot`'s `CheckVisibility` failure (`ErrTxnAbortedByGC`)
    /// keeps its identity through a snapshot read, as Go's `ToTiDBErr`
    /// requires, instead of becoming a generic read diagnostic.
    #[test]
    fn a_gc_aborted_snapshot_read_keeps_its_identity() {
        let cache = tikv_client::tikv::TxnSafePointCache::new(450, std::time::Instant::now());
        let aborted = cache.check_visibility(449).unwrap_err();
        let expected = OptimisticCoordinatorError::Visibility(VisibilityError::TxnAbortedByGc {
            txn_start_ts: 449,
            txn_safe_point: 450,
        });
        assert_eq!(
            TikvTxn::<tikv_client::PdRpcClient>::client_read_error(aborted),
            expected
        );
        let aborted = cache.check_visibility(449).unwrap_err();
        assert_eq!(
            TikvTxn::<tikv_client::PdRpcClient>::transaction_error(
                crate::TikvTransactionError::Client(aborted)
            ),
            expected
        );
    }
}

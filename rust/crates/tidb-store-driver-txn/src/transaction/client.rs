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
    /// Go `ctx.Value(util.CommitDetailCtxKey)` of the statement that commits.
    pub(crate) commit_details: Option<tikv_client::util::SharedCommitDetails>,
    /// The node's store, shared with the opener.
    store: Arc<TikvStore<S>>,
    /// Go's `ctx` for this transaction's RPCs.
    calls: CallSlot,

    check_existence: bool,
    pub(crate) start_ts: u64,
    _start_ts_guard: tidb_kv::inner_txn::StartTsGuard,
    authority_id: u64,
    /// Go `tikvSnapshot` over this transaction's union store: its reads,
    /// shared with every reader of the transaction.
    snapshot: Arc<TikvSnapshot<S>>,
    /// The statement's snapshot at a timestamp other than `start_ts` (Go
    /// `getSnapshotByTS`'s `GetSnapshotWithTS`), which the statement's
    /// readers at that timestamp share.
    ts_snapshot: Option<Arc<TikvSnapshot<S>>>,
    /// Go `tikvTxn.idxNameCache`: the tables the transaction wrote, which
    /// `extractKeyExistsErr` names a duplicate from (the SQL buffer's cache,
    /// shared), installed by the statements that write
    /// (`None` until one does: an empty cache, kept unallocated).
    idx_name_cache: Option<tidb_kv::table_info_cache::TableInfoCache>,
    /// Go `KVTxn.isPessimistic`.
    pessimistic: bool,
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

impl<S: PdClient> TikvTxn<S> {
    /// Go `tikvTxn.SetOption(kv.ResourceGroupName, name)`.
    pub fn set_resource_group_name(&mut self, name: &str) {
        self.kv_txn.set_resource_group_name(name);
        self.snapshot.forget_read_options();
    }
}
impl<S: PdClient> TikvTxn<S> {
    /// Go `tikvStore.Begin` at `start_ts`: the store's own transaction, with
    /// its lock resolver context, read validation and txn safe point.
    /// (`tikv.WithPipelinedTxn`: a pipelined transaction, whose MemDB flushes
    /// while it runs.)
    pub fn new_opened(
        store: &Arc<TikvStore<S>>,
        start_ts: u64,
        pipelined: Option<tikv_client::PipelinedTxnOptions>,
        authority_id: u64,
    ) -> Result<Box<Self>, tidb_kv::Error> {
        if start_ts == 0 {
            return Err("a transaction requires a nonzero start timestamp".into());
        }
        let options = TransactionOptions::new_optimistic().drop_check(tikv_client::CheckLevel::Warn);
        let options = match pipelined {
            Some(pipelined) => options.pipelined(pipelined),
            None => options,
        };
        // Transactions start optimistic; [`Self::set_pessimistic`] switches
        // the same transaction when Go's statement mode needs row locks.
        let transaction = store
            .store()
            .begin_with_start_ts(Timestamp::from_version(start_ts), options)
            .map_err(Self::client_read_error)?;
        Ok(Self::new_tikv_txn(store, transaction, authority_id))
    }

    /// Go `NewTiKVTxn(txn *tikv.KVTxn)`: TiDB's transaction over a begun
    /// client transaction, with Go `newTiKVTxn`'s `SetKVFilter(TiDBKVFilter{})`.
    pub fn new_tikv_txn(
        store: &Arc<TikvStore<S>>,
        mut transaction: tikv_client::Transaction<S>,
        authority_id: u64,
    ) -> Box<Self> {
        let calls = CallSlot::default();
        transaction.add_rpc_interceptor(calls.interceptor());
        transaction.set_kv_filter(crate::session_commit_protocol::default_tidb_kv_filter());
        Self::from_kv_txn(store, transaction, authority_id, calls)
    }

    /// The transaction is two kilobytes and changes hands several times
    /// between here and its session, so it is boxed as it is made (Go's
    /// `*tikvTxn`).
    fn from_kv_txn(
        store: &Arc<TikvStore<S>>,
        mut transaction: tikv_client::Transaction<S>,
        authority_id: u64,
        calls: CallSlot,
    ) -> Box<Self> {
        let start_ts = transaction.start_timestamp().version();
        let snapshot_stats = Arc::new(tikv_client::SnapshotRuntimeStats::default());
        transaction.set_snapshot_runtime_stats(Some(snapshot_stats.clone()));
        let pipelined_dml = transaction.is_pipelined();
        let kv_txn =
            tikv_client::transaction::SyncTransaction::new(transaction, Arc::clone(store.runtime()));
        let snapshot = Arc::new(TikvSnapshot::new(
            kv_txn.get_union_store(),
            calls.clone(),
            start_ts,
            snapshot_stats,
        ));
        let mut txn = Box::new(Self {
            snapshot,
            ts_snapshot: None,
            idx_name_cache: None,
            kv_txn,
            pipelined_dml,
            commit_details: None,
            store: Arc::clone(store),
            calls,
            check_existence: false,
            start_ts,
            _start_ts_guard: tidb_kv::inner_txn::ACTIVE_START_TS
                .of(tidb_keyspace::KeyspaceCodec::keyspace_id(store.as_ref()))
                .hold(start_ts),
            authority_id,
            pessimistic: false,
            applied_kv_context: Default::default(),
        });
        txn.set_size_limits(tidb_kv::txn_entry_size_limit(), tidb_kv::txn_total_size_limit());
        txn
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
                self.set_resource_group_name(&name);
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
        self.kv_txn.inner_mut().set_priority(super::snapshot::get_tikv_priority(priority));
    }
    /// Go `txn.SetOption(kv.ResourceGroupTagger, tagger)`.
    pub fn set_resource_group_tagger(&mut self, tagger: &tidb_kv::StatementResourceGroupTagger) {
        self.kv_txn.inner_mut().set_resource_group_tagger(Some(tagger.for_requests()));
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
    /// Go `KVSnapshot.SetRuntimeStats` (`kv.CollectRuntimeStats`).
    pub fn set_runtime_stats(&mut self, stats: Option<Arc<tikv_client::SnapshotRuntimeStats>>) {
        self.snapshot.set_snapshot_runtime_stats(stats);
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
    pub fn snapshot(&self) -> Arc<TikvSnapshot<S>> {
        Arc::clone(&self.snapshot)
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
        self.snapshot.set_snapshot_read_options(options);
    }

    /// Go `baseTxnContextProvider.getSnapshotByTS`: the transaction's own
    /// snapshot at `start_ts`; at any other timestamp a snapshot of its own
    /// (`GetSnapshotWithTS`) under the transaction's MemDB, kept for the
    /// statement's other readers at that timestamp. A shared snapshot is never
    /// moved to a reader's timestamp: concurrent readers at two timestamps
    /// (a locking and a plain branch of one UNION) would read at each other's.
    pub fn snapshot_at(&mut self, read_ts: u64) -> Arc<TikvSnapshot<S>> {
        if read_ts == self.start_ts {
            return Arc::clone(&self.snapshot);
        }
        if let Some(snapshot) = self.ts_snapshot.as_ref().filter(|snapshot| snapshot.read_ts() == read_ts) {
            return Arc::clone(snapshot);
        }
        let snapshot = Arc::new(self.get_snapshot_with_ts(read_ts, true));
        self.ts_snapshot = Some(Arc::clone(&snapshot));
        snapshot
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
    /// Go `KVTxn.GetSnapshot()` at `read_ts`: the committed rows alone, with
    /// this transaction's options and ctx.
    pub(crate) fn committed_snapshot(&self, read_ts: u64) -> TikvSnapshot<S> {
        self.get_snapshot_with_ts(read_ts, false)
    }

    /// Go `GetSnapshotWithTS`: the session's `RequestSourceInternal`,
    /// `RequestSourceType` and `ExplicitRequestSourceType`, which the
    /// transaction carries since its activation.
    fn get_snapshot_with_ts(&self, read_ts: u64, union: bool) -> TikvSnapshot<S> {
        self.snapshot.at(&self.store, read_ts, self.kv_txn.inner().request_source(), union)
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

    /// Go `txn.SetOption(kv.SchemaChecker, checker)`, with the version the
    /// transaction started at (client-go's `SetSchemaVer`).
    pub fn set_schema_lease_checker(&mut self, checker: Arc<dyn SchemaLeaseChecker>, schema_ver: i64) {
        self.kv_txn
            .inner_mut()
            .set_schema_version(Arc::new(IntSchemaVer(schema_ver)));
        self.kv_txn
            .inner_mut()
            .set_schema_lease_checker(Arc::new(DriverSchemaChecker { checker }));
    }
    /// Go `GetMemDB().SelectValueHistory(key, len(value) != 0)` on this
    /// transaction's buffer, empty without a non-delete value.
    pub fn select_staged_value(&mut self, key: &[u8]) -> Vec<u8> {
        crate::cluster_storage::select_staged_value(self.kv_txn.get_mem_buffer(), key)
    }
    /// TiDB's SQL staging handle borrows the exact buffer committed by the client.
    pub fn mem_buffer(&mut self) -> &std::sync::Arc<tikv_client::transaction::unionstore::MemDb> {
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
    pub fn set_idx_name_cache(&mut self, cache: tidb_kv::table_info_cache::TableInfoCache) {
        self.idx_name_cache = Some(cache);
    }
    /// Go `tikvTxn.Commit(ctx)`: client-go's commit of the staged buffer, its
    /// error through `tikvTxn.extractKeyErr`; then `CommitTS()` (0 when
    /// nothing was committed).
    pub fn commit(
        &mut self,
        call: &tidb_gocontext::Context,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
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
        let hint = crate::txn_error::extract_key_exists_err(key, &value, |id| {
            self.idx_name_cache.as_ref().and_then(|cache| cache.get_table_info(id))
        });
        tidb_kv::ERR_KEY_EXISTS.gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()])
    }
    /// Go `KVTxn.Rollback`: ends the transaction and releases its locks
    /// without publishing writes.
    pub fn rollback(mut self) -> Result<(), tidb_kv::Error> {
        // Go `Rollback()` takes no ctx: its requests run on the store's.
        self.calls.set(&tidb_gocontext::Context::background());
        self.apply_statement_kv_context();
        self.kv_rollback().map_err(Self::transaction_error)
    }
}
/// Go `intSchemaVer`.
struct IntSchemaVer(i64);
impl tikv_client::transaction::SchemaVersion for IntSchemaVer {
    fn schema_meta_version(&self) -> i64 {
        self.0
    }
}
struct DriverSchemaChecker {
    checker: Arc<dyn SchemaLeaseChecker>,
}
impl tikv_client::transaction::SchemaLeaseChecker for DriverSchemaChecker {
    fn check_by_schema_version(
        &self,
        timestamp: u64,
        start_schema_ver: &dyn tikv_client::transaction::SchemaVersion,
    ) -> tikv_client::Result<tikv_client::transaction::RelatedSchemaChange> {
        // Go returns the checker's error itself; the commit's error carries it.
        self.checker
            .check_by_schema_ver(timestamp, start_schema_ver.schema_meta_version())
            .map_err(|error| tikv_client::Error::External(Box::new(error)))?;
        Ok(tikv_client::transaction::RelatedSchemaChange {
            physical_table_ids: Vec::new(),
            action_types: Vec::new(),
            latest_info_schema: Arc::new(IntSchemaVer(start_schema_ver.schema_meta_version())),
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
    /// Go `doLockKeys` -> `txn.LockKeys(ctx, lockCtx, keys)` for a statement
    /// whose executor built `lock_ctx` (Go `newLockCtx`): the statement's
    /// kv context applied, then the lock. `newLockCtx`'s `InitCheckExistence` is decided here,
    /// where the statement's assertion level is held.
    pub fn lock_keys_in_statement(
        &mut self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[impl AsRef<[u8]>],
        call: &tidb_gocontext::Context,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // An UPDATE of a row `SELECT ... FOR UPDATE` locked: nothing to send.
        if self.kv_txn.inner_mut().lock_held_keys(lock_ctx, keys) {
            return Ok(());
        }
        self.calls.set(call);
        self.apply_statement_kv_context();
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
        result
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
            if self.is_in_fair_locking_mode() {
                let _ = self.cancel_fair_locking();
            }
            // Go drops a transaction that ended without a commit or rollback
            // (`doCommit` for a read-only one).
            if self.kv_txn.inner_mut().abandon().is_none() {
                let _ = self.kv_rollback();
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
            &tidb_tablecodec::table_key::TableHandle::Int(3),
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

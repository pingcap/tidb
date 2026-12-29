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

//! Complete option-key and replica-read contracts from `pkg/kv/option.go`.

/// Transaction and snapshot option keys.
///
/// The discriminants are part of TiDB's package contract because callers use
/// raw integers through `SetOption`/`GetOption`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(u8)]
pub enum OptionKey {
    /// Binlog data and client.
    BinlogInfo = 1,
    /// Schema-validity checker.
    SchemaChecker,
    /// Transaction isolation level.
    IsolationLevel,
    /// Transaction priority.
    Priority,
    /// Do not fill the storage cache.
    NotFillCache,
    /// Retained compatibility option; no longer used.
    SyncLog,
    /// Return keys only.
    KeyOnly,
    /// Pessimistic transaction marker.
    Pessimistic,
    /// Explicit snapshot timestamp.
    SnapshotTs,
    /// Replica-read policy.
    ReplicaRead,
    /// Statement task identifier.
    TaskId,
    /// InfoSchema snapshot.
    InfoSchema,
    /// Runtime statistics collection.
    CollectRuntimeStats,
    /// Pessimistic schema amender.
    SchemaAmender,
    /// Scan sampling step.
    SampleStep,
    /// Post-commit callback.
    CommitHook,
    /// Async-commit enablement.
    EnableAsyncCommit,
    /// One-phase-commit enablement.
    Enable1Pc,
    /// Linearizability guarantee.
    GuaranteeLinearizability,
    /// Transaction scope.
    TxnScope,
    /// Read-replica scope.
    ReadReplicaScope,
    /// Staleness-read-only marker.
    IsStalenessReadOnly,
    /// Required store labels.
    MatchStoreLabels,
    /// Static resource-group tag.
    ResourceGroupTag,
    /// Dynamic resource-group tagger.
    ResourceGroupTagger,
    /// In-memory KV filter.
    KvFilter,
    /// Snapshot interceptor.
    SnapInterceptor,
    /// Cached-table commit timestamp bound.
    CommitTsUpperBoundCheck,
    /// RPC interceptor.
    RpcInterceptor,
    /// Cached table-to-column maps.
    TableToColumnMaps,
    /// Assertion strictness.
    AssertionLevel,
    /// Whether the request source is internal.
    RequestSourceInternal,
    /// Current request source type.
    RequestSourceType,
    /// Explicit client request source type.
    ExplicitRequestSourceType,
    /// Replica-read request adjuster.
    ReplicaReadAdjuster,
    /// Iterator scan batch size.
    ScanBatchSize,
    /// Transaction source bitfield.
    TxnSource,
    /// Resource-group name.
    ResourceGroupName,
    /// Load-based replica-read threshold.
    LoadBasedReplicaReadThreshold,
    /// TiKV read timeout.
    TikvClientReadTimeout,
    /// Mem-buffer size limits.
    SizeLimits,
    /// Connection/session identifier.
    SessionId,
    /// Background-task lifecycle hooks.
    BackgroundGoroutineLifecycleHooks,
    /// Prewrite lock-conflict policy.
    PrewriteEncounterLockPolicy,
}

impl OptionKey {
    /// Returns the raw integer accepted by Go's option API.
    #[must_use]
    pub const fn raw(self) -> i32 {
        self as i32
    }
}

/// Mem-buffer entry and total-size limits.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TxnSizeLimits {
    /// Maximum one-entry size.
    pub entry: u64,
    /// Maximum total transaction size.
    pub total: u64,
}

/// Replica selection for KV reads.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReplicaReadType(u8);

#[allow(non_upper_case_globals)]
impl ReplicaReadType {
    /// Read from the leader.
    pub const Leader: Self = Self(0);
    /// Read from a follower.
    pub const Follower: Self = Self(1);
    /// Read from leaders and followers.
    pub const Mixed: Self = Self(2);
    /// Read from a replica in the same zone.
    pub const Closest: Self = Self(3);
    /// Adaptively select a same-zone follower.
    pub const ClosestAdaptive: Self = Self(4);
    /// Read from a learner.
    pub const Learner: Self = Self(5);
    /// Prefer the leader and fall back when it is unhealthy.
    pub const PreferLeader: Self = Self(6);

    /// Preserves every raw Go `byte` value.
    #[must_use]
    pub const fn from_raw(value: u8) -> Self {
        Self(value)
    }

    /// Returns the source integer representation.
    #[must_use]
    pub const fn raw(self) -> u8 {
        self.0
    }

    /// Returns whether followers may be used.
    #[must_use]
    pub const fn is_follower_read(self) -> bool {
        !matches!(self, Self::Leader)
    }

    /// Returns whether strict closest-replica routing is requested.
    #[must_use]
    pub const fn is_closest_read(self) -> bool {
        matches!(self, Self::Closest)
    }
}

/// Go `kv.RPCInterceptor`'s value: the client-go interceptor a statement's
/// KV requests run under (TopSQL's `KvExecCounter.RPCInterceptor()`, bound
/// with `txn.SetOption(kv.RPCInterceptor, ...)` or the request ctx), carried
/// through this tier's request and option copies. Two are equal when they
/// are the same interceptor.
#[derive(Clone, Default)]
pub struct RpcInterceptorOption(pub(crate) Option<tikv_client::RpcInterceptorHandle>);

impl RpcInterceptorOption {
    /// Binds `interceptor`.
    #[must_use]
    pub fn new(interceptor: tikv_client::RpcInterceptorHandle) -> Self {
        Self(Some(interceptor))
    }

    /// The bound interceptor, if any.
    #[must_use]
    pub fn handle(&self) -> Option<&tikv_client::RpcInterceptorHandle> {
        self.0.as_ref()
    }
}

impl PartialEq for RpcInterceptorOption {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(left), Some(right)) => {
                std::ptr::addr_eq(std::sync::Arc::as_ptr(left), std::sync::Arc::as_ptr(right))
            }
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for RpcInterceptorOption {}

impl std::fmt::Debug for RpcInterceptorOption {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("RpcInterceptorOption")
            .field(&self.0.as_ref().map(|interceptor| interceptor.name().to_owned()))
            .finish()
    }
}

/// Statement-owned options for the native KV snapshot. Coprocessor request
/// options have a different owner; ordinary Get/BatchGet must configure this one.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SnapshotReadOptions {
    /// Go `kv.RPCInterceptor`: the statement's interceptor (TopSQL's KV
    /// execution counter); clones retain the same interceptor.
    pub rpc_interceptor: RpcInterceptorOption,
    /// Go IsStalenessReadOnly; independent of replica read preference.
    pub is_staleness: bool,
    /// Go `snapshot.SetOption(kv.IsolationLevel, kv.RCCheckTS)`: the read
    /// fails with a write conflict when it meets data newer than its
    /// timestamp (`GetSnapshotWithStmtReadTS` under `StmtCtx.RCCheckTS`).
    pub rc_check_ts: bool,
    /// Go `StmtCtx.WeakConsistency`: the transaction's `kv.IsolationLevel`
    /// is `kv.RC` (`tidb_read_consistency = 'weak'`).
    pub weak_consistency: bool,
    /// Go SessionVars.GetReplicaRead, before client-go's mode mapping.
    pub replica_read: ReplicaReadType,
    /// Scope used for snapshot visibility and closest-replica matching.
    pub read_replica_scope: std::borrow::Cow<'static, str>,
    /// Per-RPC read timeout; zero restores the native default.
    pub read_timeout_ms: u64,
    /// Statement resource group, overriding the activation-time group when supplied.
    pub resource_group_name: Option<std::borrow::Cow<'static, str>>,
    /// Load-based replica threshold, preserving duration precision until encoding.
    pub busy_threshold_ns: i64,
    /// Adaptive point-read estimate, threshold and configured zone.
    pub adaptive: Option<(f64, i64, String)>,
    /// Go `setOptionForTopSQL`'s statement values on the snapshot: its
    /// `kv.ResourceGroupTagger` and the statement ctx's `RUDetails`.
    pub kv_context: Option<StatementKvContextCell>,
    /// Go `snapshot.SetOption(kv.CollectRuntimeStats, stats)`: the point
    /// reader's own `SnapshotRuntimeStats`, which collect its Get/BatchGet
    /// RPCs while installed; `None` collects into the transaction's own.
    pub runtime_stats: Option<SnapshotRuntimeStatsHandle>,
}

impl SnapshotReadOptions {
    /// Whether both read by the same rules. The handles a statement brings
    /// of its own (its interceptor, KV context and reader's statistics) are
    /// not rules: they differ between statements that read alike.
    #[must_use]
    pub fn same_rules(&self, other: &Self) -> bool {
        let Self {
            rpc_interceptor: _,
            is_staleness,
            rc_check_ts,
            weak_consistency,
            replica_read,
            read_replica_scope,
            read_timeout_ms,
            resource_group_name,
            busy_threshold_ns,
            adaptive,
            kv_context: _,
            runtime_stats: _,
        } = self;
        *is_staleness == other.is_staleness
            && *rc_check_ts == other.rc_check_ts
            && *weak_consistency == other.weak_consistency
            && *replica_read == other.replica_read
            && *read_replica_scope == other.read_replica_scope
            && *read_timeout_ms == other.read_timeout_ms
            && *resource_group_name == other.resource_group_name
            && *busy_threshold_ns == other.busy_threshold_ns
            && *adaptive == other.adaptive
    }
}

/// A shared client-go `txnsnapshot.SnapshotRuntimeStats`, compared by
/// identity as Go compares the option's pointer.
#[derive(Clone)]
pub struct SnapshotRuntimeStatsHandle(pub std::sync::Arc<tikv_client::SnapshotRuntimeStats>);

impl PartialEq for SnapshotRuntimeStatsHandle {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl std::fmt::Debug for SnapshotRuntimeStatsHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("SnapshotRuntimeStatsHandle")
            .field(&self.0.to_string())
            .finish()
    }
}

/// A statement's resource-group tags, built when a request is sent: one
/// object per statement serves both of Go's taggers.
pub trait StatementTagger: Send + Sync {
    /// Go `StatementContext.GetResourceGroupTagger`: the tag builder from the
    /// statement's keyspace, plan digest and SQL digest.
    fn tag_builder(&self) -> crate::ResourceGroupTagBuilder;
    /// Go `newLockCtx`'s `lockCtx.ResourceGroupTagger`
    /// (`pkg/executor/select.go`), given the key of the request's first
    /// mutation: the encoded tag, or empty (Go `nil`) when the statement has
    /// no normalized SQL.
    fn pessimistic_lock_tag(&self, key: &[u8]) -> Vec<u8> {
        let _ = key;
        Vec::new()
    }
}

/// A tagger of a statement known only by its SQL digest (a DDL job's or a
/// prefetch's): its tag carries the keyspace and that digest.
pub struct SqlDigestTagger {
    /// The keyspace the tag names.
    pub keyspace_name: Option<&'static [u8]>,
    /// The statement's SQL digest.
    pub sql_digest: Vec<u8>,
}

impl StatementTagger for SqlDigestTagger {
    fn tag_builder(&self) -> crate::ResourceGroupTagBuilder {
        let mut tagger = crate::ResourceGroupTagBuilder::new(self.keyspace_name);
        tagger.set_sql_digest(&self.sql_digest);
        tagger
    }
}

/// [`SqlDigestTagger`] for one keyspace's runtime: its tag carries that
/// keyspace's name, not the process's, which a multi-keyspace node does not
/// share between its tenants.
pub struct KeyspaceSqlDigestTagger {
    pub keyspace: std::sync::Arc<tidb_keyspace::KeyspaceContext>,
    pub sql_digest: Vec<u8>,
}

impl StatementTagger for KeyspaceSqlDigestTagger {
    fn tag_builder(&self) -> crate::ResourceGroupTagBuilder {
        let mut tagger = crate::ResourceGroupTagBuilder::new(self.keyspace.name_bytes());
        tagger.set_sql_digest(&self.sql_digest);
        tagger
    }
}

/// A statement's tagger with the two forms the client calls it in, built
/// once where the tagger is: a lock, a read or a commit takes a reference to
/// its form instead of wrapping the tagger again.
pub struct StatementTaggers {
    tagger: std::sync::Arc<dyn StatementTagger>,
    /// Go `KVTxn.SetResourceGroupTagger` / `KVSnapshot.SetResourceGroupTagger`.
    request: tikv_client::TransactionResourceGroupTagger,
    /// Go `lockCtx.ResourceGroupTagger`.
    lock: tikv_client::kv::ResourceGroupTagger,
}

impl StatementTaggers {
    /// `tagger` and its client forms.
    #[must_use]
    pub fn shared(tagger: std::sync::Arc<dyn StatementTagger>) -> std::sync::Arc<Self> {
        let request = {
            let tagger = std::sync::Arc::clone(&tagger);
            std::sync::Arc::new(move |request: &mut dyn tikv_client::tikv::Request| {
                tagger.tag_builder().build(Some(&mut crate::ClientRequest(request)));
            })
        };
        let lock = {
            let tagger = std::sync::Arc::clone(&tagger);
            std::sync::Arc::new(move |request: &tikv_client::proto::kvrpcpb::PessimisticLockRequest| {
                request
                    .mutations
                    .first()
                    .map_or_else(Vec::new, |mutation| tagger.pessimistic_lock_tag(&mutation.key))
            })
        };
        std::sync::Arc::new(Self { tagger, request, lock })
    }

    /// Go `StatementContext.GetResourceGroupTagger`'s builder.
    #[must_use]
    pub fn tag_builder(&self) -> crate::ResourceGroupTagBuilder {
        self.tagger.tag_builder()
    }

    /// The tagger as a transaction's or snapshot's requests take it.
    #[must_use]
    pub fn for_requests(&self) -> tikv_client::TransactionResourceGroupTagger {
        std::sync::Arc::clone(&self.request)
    }

    /// The tagger as a pessimistic lock takes it.
    #[must_use]
    pub fn for_locks(&self) -> tikv_client::kv::ResourceGroupTagger {
        std::sync::Arc::clone(&self.lock)
    }
}

/// Go `StatementContext.GetResourceGroupTagger` ([`StatementTagger`]).
pub type StatementResourceGroupTagger = std::sync::Arc<StatementTaggers>;

/// Go `newLockCtx`'s `lockCtx.ResourceGroupTagger`
/// ([`StatementTagger::pessimistic_lock_tag`]).
pub type PessimisticLockResourceGroupTagger = std::sync::Arc<StatementTaggers>;

/// The per-statement values Go reaches a transaction or snapshot call
/// through: the statement ctx's `util.RUDetailsCtxKey` and
/// `util.ExecDetailsKey` values (`execdetails.ContextWithInitializedExecDetails`),
/// which client-go charges on every RPC, and the statement's resource-group
/// taggers (`txn.SetOption(kv.ResourceGroupTagger, ...)`,
/// `lockCtx.ResourceGroupTagger`).
#[derive(Clone, Default)]
pub struct StatementKvContext {
    /// Go statement caller context, including `interceptor.WithRPCInterceptor`.
    pub caller_context: Option<tikv_client::trace::TraceContext>,
    /// Go `util.SetSessionID(ctx, ConnectionID)` (`ExecStmt.Exec`,
    /// `session.doCommit`): the client's committer takes it when created.
    pub session_id: Option<u64>,
    /// Go `newLockCtx`: the session SQLKiller.Signal shared with the lock and TTL manager.
    pub killed: Option<std::sync::Arc<std::sync::atomic::AtomicU32>>,
    /// Go `newLockCtx`: transaction lifetime expiration shared with the session.
    pub lock_expired: Option<std::sync::Arc<std::sync::atomic::AtomicU32>>,
    /// Go `newLockCtx.MaxExecutionDeadline`, for SELECT statements only.
    pub max_execution_deadline: Option<std::time::SystemTime>,
    /// Go `ctx.Value(util.RUDetailsCtxKey)`.
    pub ru_details: Option<std::sync::Arc<tikv_client::RuDetails>>,
    /// Go `ctx.Value(util.ExecDetailsKey)`: the statement's KV/PD waits,
    /// backoffs and traffic, which client-rust charges where client-go does.
    pub exec_details: Option<std::sync::Arc<tikv_client::util::ExecDetails>>,
    /// Go `ctx.Value(tikv.TxnStartKey())`, which the coprocessor sets for its
    /// requests (`CopClient.Send`, `sendBatch`, `ConstructMPPTasks`): every
    /// Backoffer made under it reports the read's start ts.
    pub txn_start_ts: Option<u64>,
    /// Go `StatementContext.GetResourceGroupTagger`.
    pub resource_group_tagger: Option<StatementResourceGroupTagger>,
    /// Go `lockCtx.ResourceGroupTagger`.
    pub pessimistic_lock_resource_group_tagger: Option<PessimisticLockResourceGroupTagger>,
    /// Go `ctx.Value(util.CommitDetailCtxKey)`, which `doCommit` sets and
    /// merges into the statement's exec details after the commit.
    pub commit_details: Option<tikv_client::util::SharedCommitDetails>,
    /// Go `txn.SetOption(kv.RequestSourceType, ...)` for the statement that
    /// runs (`session.setRequestSource`, the DDL worker's `prepareTxn`).
    pub request_source_type: Option<std::borrow::Cow<'static, str>>,
    /// Go `txn.SetOption(kv.Priority, ...)` by the statement that runs
    /// (`LOAD DATA LOW_PRIORITY`); the transaction keeps it afterwards.
    pub txn_priority: Option<crate::Priority>,
    /// Go `txn.SetOption(kv.ResourceGroupName, ...)` for the statement that
    /// runs (the DDL worker's `prepareTxn`).
    pub resource_group_name: Option<String>,
    /// The session's keyspace, which the deadlocks its locks detect are
    /// recorded under (multi-keyspace design §6.8); empty for none.
    pub keyspace_name: String,
    /// Go master `SessionVars.EnableSharedLockUpgrade` (94eb995357f), which
    /// `newLockCtx` copies to `LockCtx.AllowSharedLockUpgrade`.
    pub allow_shared_lock_upgrade: bool,
    /// Go `StmtCtx.RunawayChecker.(kv.WriteRunawayPolicy)`, which
    /// `installWriteResourceOptions` and `SetOptionsBeforeCommit` give the
    /// statement's snapshots and transaction.
    pub write_runaway: Option<WriteRunawayPolicy>,
}

/// Go `kv.WriteRunawayPolicy` of the running autocommit write, with the
/// `kv.WriteResourceOptions` it installs.
#[derive(Clone)]
pub struct WriteRunawayPolicy {
    /// The policy itself, which admits the commit.
    pub checker: std::sync::Arc<dyn crate::WriteRunawayChecker>,
    /// Go `WriteResourceOptions.Provider`: read for each batch of requests.
    pub provider: tikv_client::ResourceControlContextProvider,
}

impl WriteRunawayPolicy {
    /// The policy of `checker`.
    #[must_use]
    pub fn new(checker: std::sync::Arc<dyn crate::WriteRunawayChecker>) -> Self {
        let source = std::sync::Arc::clone(&checker);
        Self { checker, provider: tikv_client::ResourceControlContextProvider::new(move || source.snapshot()) }
    }
}

impl std::fmt::Debug for WriteRunawayPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.checker.fmt(f)
    }
}

impl PartialEq for WriteRunawayPolicy {
    /// Whether both are the same attempt's.
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.checker, &other.checker)
    }
}

impl std::fmt::Debug for StatementKvContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StatementKvContext")
            .field("ru_details", &self.ru_details)
            .field("exec_details", &self.exec_details.is_some())
            .field("txn_start_ts", &self.txn_start_ts)
            .field(
                "resource_group_tagger",
                &self.resource_group_tagger.is_some(),
            )
            .field(
                "pessimistic_lock_resource_group_tagger",
                &self.pessimistic_lock_resource_group_tagger.is_some(),
            )
            .field("commit_details", &self.commit_details.is_some())
            .field("request_source_type", &self.request_source_type)
            .field("resource_group_name", &self.resource_group_name)
            .field("allow_shared_lock_upgrade", &self.allow_shared_lock_upgrade)
            .field("write_runaway", &self.write_runaway)
            .finish()
    }
}

impl StatementKvContext {
    /// Go `context.WithValue(ctx, tikv.TxnStartKey(), startTS)`.
    #[must_use]
    pub fn with_txn_start_ts(mut self, start_ts: u64) -> Self {
        self.txn_start_ts = Some(start_ts);
        self
    }

    /// The statement ctx client-rust reads these values from: its trace
    /// context, carrying `util.RUDetailsCtxKey`, `util.ExecDetailsKey` and
    /// `retry.TxnStartKey`. `None` when the statement carries none of them.
    #[must_use]
    pub fn trace_context(&self) -> Option<tikv_client::trace::TraceContext> {
        if self.caller_context.is_none() && self.ru_details.is_none() && self.exec_details.is_none() && self.txn_start_ts.is_none() {
            return None;
        }
        let mut context = self.caller_context.clone().unwrap_or_default();
        if let Some(ru_details) = &self.ru_details {
            context = tikv_client::util::context_with_ru_details(
                &context,
                std::sync::Arc::clone(ru_details),
            );
        }
        if let Some(exec_details) = &self.exec_details {
            context = tikv_client::util::context_with_exec_details(
                &context,
                std::sync::Arc::clone(exec_details),
            );
        }
        if let Some(start_ts) = self.txn_start_ts {
            context = tikv_client::retry::context_with_txn_start_ts(&context, start_ts);
        }
        Some(context)
    }
}


/// A session's current [`StatementKvContext`], shared with the transactions
/// and snapshots its statements use: the session publishes each statement's
/// values as Go derives that statement's ctx, and a call reads the values in
/// force when it is made, as a Go call reads the ctx it is passed.
#[derive(Clone, Default)]
pub struct StatementKvContextCell(std::sync::Arc<StatementKvShared>);

/// [`StatementKvContextCell`]'s one allocation: the statement's values,
/// which its session goroutine writes, and Go's
/// `StatementContext.lockWaitStartTime` (`atomic.Int64`, Unix nanos, 0
/// unset), which a statement's concurrent lockers (a UNION's children) read
/// and set, so it is atomic as in Go. The same lockers merge their
/// `LockKeys` details; `has_lock_details` keeps a statement that locked
/// nothing off the mutex.
#[derive(Default)]
struct StatementKvShared {
    context: tidb_hack::go_plain::GoPlain<StatementKvContext>,
    lock_wait_start: std::sync::atomic::AtomicI64,
    has_lock_details: std::sync::atomic::AtomicBool,
    lock_details: tidb_goruntime::sync::Mutex<StatementLockDetails>,
}

/// What the statement's `LockKeys` calls spent: the lock half of Go's
/// `StmtCtx.mu.execDetails`.
#[derive(Clone, Debug, Default)]
pub struct StatementLockDetails {
    /// Go `ExecDetails.LockKeysDetail`.
    pub exclusive: Option<tikv_client::util::LockKeysDetails>,
    /// Go `ExecDetails.SharedLockKeysDetail`.
    pub shared: Option<tikv_client::util::LockKeysDetails>,
}

impl StatementKvContextCell {
    /// The address of the shared state: equal for two handles on one state.
    #[must_use]
    pub fn identity(&self) -> usize {
        std::sync::Arc::as_ptr(&self.0) as *const () as usize
    }

    /// Installs the values of the statement that now runs.
    pub fn publish(&self, context: StatementKvContext) {
        *self.0.context.write() = context;
    }

    /// Changes the values in force in place.
    pub fn update(&self, f: impl FnOnce(&mut StatementKvContext)) {
        f(&mut self.0.context.write());
    }

    /// Reads the values in force without copying them.
    pub fn with<R>(&self, f: impl FnOnce(&StatementKvContext) -> R) -> R {
        self.0.context.with(f)
    }

    /// The values of the statement in force.
    #[must_use]
    pub fn get(&self) -> StatementKvContext {
        self.0.context.cloned()
    }

    /// Go `StatementContext.GetLockWaitStartTime`: the statement's first
    /// lock wait start, set by the first caller.
    #[must_use]
    pub fn lock_wait_start_time(&self) -> std::time::SystemTime {
        use std::sync::atomic::Ordering;
        let mut start = self.0.lock_wait_start.load(Ordering::SeqCst);
        if start == 0 {
            start = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |elapsed| i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX).max(1));
            self.0.lock_wait_start.store(start, Ordering::SeqCst);
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_nanos(start.unsigned_abs())
    }

    /// Go `StatementContext.PessimisticLockStarted`.
    #[must_use]
    pub fn pessimistic_lock_started(&self) -> bool {
        self.0.lock_wait_start.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// Go's statement reset of `lockWaitStartTime` and of the lock details.
    pub fn reset_lock_state(&self) {
        self.0.lock_wait_start.store(0, std::sync::atomic::Ordering::SeqCst);
        drop(self.take_lock_details());
    }

    /// Go `StmtCtx.MergeLockKeysExecDetails`, or with `shared`
    /// `MergeSharedLockKeysExecDetails`, of one `LockKeys` call's details.
    pub fn merge_lock_details(&self, details: tikv_client::util::LockKeysDetails, shared: bool) {
        let mut merged = self.lock_details();
        let slot = if shared { &mut merged.shared } else { &mut merged.exclusive };
        match slot {
            Some(existing) => existing.merge(&details),
            None => *slot = Some(details),
        }
        self.0.has_lock_details.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Reads the statement's lock details; `None` when it locked nothing.
    pub fn with_lock_details<R>(&self, f: impl FnOnce(&StatementLockDetails) -> R) -> Option<R> {
        self.has_lock_details().then(|| f(&self.lock_details()))
    }

    /// Takes the statement's lock details; `None` when it locked nothing.
    #[must_use]
    pub fn take_lock_details(&self) -> Option<StatementLockDetails> {
        if !self.has_lock_details() {
            return None;
        }
        let mut details = self.lock_details();
        self.0.has_lock_details.store(false, std::sync::atomic::Ordering::Release);
        Some(std::mem::take(&mut *details))
    }

    fn has_lock_details(&self) -> bool {
        self.0.has_lock_details.load(std::sync::atomic::Ordering::Acquire)
    }

    fn lock_details(&self) -> tidb_goruntime::sync::MutexGuard<'_, StatementLockDetails> {
        self.0.lock_details.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl PartialEq for StatementKvContextCell {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for StatementKvContextCell {}

impl std::fmt::Debug for StatementKvContextCell {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("StatementKvContextCell")
            .field(&self.get())
            .finish()
    }
}

/// Request-origin metadata propagated to storage RPCs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RequestSource {
    /// Whether the request is internal to TiDB.
    pub internal: bool,
    /// Internal request category: a statement label or an internal
    /// source constant, shared rather than copied per request.
    pub source_type: std::borrow::Cow<'static, str>,
    /// Explicit user/client category.
    pub explicit_source_type: String,
}

impl RequestSource {
    /// Go `kv.Transaction.SetOption` of the request-source options, the only
    /// ones `RunInNewTxn` sets.
    pub fn set_option(&mut self, option: OptionKey, value: crate::TxnOptionValue) {
        use crate::TxnOptionValue;
        match (option, value) {
            (OptionKey::RequestSourceInternal, TxnOptionValue::Bool(internal)) => self.internal = internal,
            (OptionKey::RequestSourceType, TxnOptionValue::String(source_type)) => self.source_type = source_type.into(),
            (OptionKey::ExplicitRequestSourceType, TxnOptionValue::String(source_type)) => {
                self.explicit_source_type = source_type;
            }
            (option, value) => unreachable!("RunInNewTxn sets no option {option:?} = {value:?}"),
        }
    }
}

/// Returns the internal source type carried by a typed request context.
#[must_use]
pub fn get_internal_source_type(source: Option<&RequestSource>) -> &str {
    source.map_or("", |source| &*source.source_type)
}

/// Low-cardinality internal transaction categories.
pub const INTERNAL_TXN_OTHERS: &str = "others";
/// Garbage collection.
pub const INTERNAL_TXN_GC: &str = "gc";
/// Bootstrap aliases the low-cardinality miscellaneous category.
pub const INTERNAL_TXN_BOOTSTRAP: &str = INTERNAL_TXN_OTHERS;
/// Metadata operations alias the low-cardinality miscellaneous category.
pub const INTERNAL_TXN_META: &str = INTERNAL_TXN_OTHERS;
/// DDL.
pub const INTERNAL_TXN_DDL: &str = "ddl";
/// Go master `InternalTxnMViewMaintenance`: materialized view maintenance.
pub const INTERNAL_TXN_MVIEW_MAINTENANCE: &str = "mview_maintain";
/// Prefix for DDL backfill request types.
pub const INTERNAL_TXN_BACKFILL_DDL_PREFIX: &str = "ddl_";
/// Cache-table work aliases the miscellaneous category.
pub const INTERNAL_TXN_CACHE_TABLE: &str = INTERNAL_TXN_OTHERS;
/// Analyze/statistics work.
pub const INTERNAL_TXN_STATS: &str = "stats";
/// Foreground-priority statistics work.
pub const INTERNAL_TXN_STATS_FOREGROUND_PRIORITY: &str = "StatsForegroundPriority";
/// Bind-info work aliases the miscellaneous category.
pub const INTERNAL_TXN_BIND_INFO: &str = INTERNAL_TXN_OTHERS;
/// Workload learning.
pub const INTERNAL_TXN_WORKLOAD_LEARNING: &str = "WorkloadLearning";
/// System-variable work aliases the miscellaneous category.
pub const INTERNAL_TXN_SYS_VAR: &str = INTERNAL_TXN_OTHERS;
/// Telemetry aliases the miscellaneous category.
pub const INTERNAL_TXN_TELEMETRY: &str = INTERNAL_TXN_OTHERS;
/// Administrative work.
pub const INTERNAL_TXN_ADMIN: &str = "admin";
/// Privilege work aliases the miscellaneous category.
pub const INTERNAL_TXN_PRIVILEGE: &str = INTERNAL_TXN_OTHERS;
/// Tooling work.
pub const INTERNAL_TXN_TOOLS: &str = "tools";
/// Backup and restore.
pub const INTERNAL_TXN_BR: &str = "br";
/// Lightning.
pub const INTERNAL_TXN_LIGHTNING: &str = "lightning";
/// TRACE statements.
pub const INTERNAL_TXN_TRACE: &str = "Trace";
/// TTL.
pub const INTERNAL_TXN_TTL: &str = "TTL";
/// LOAD DATA.
pub const INTERNAL_LOAD_DATA: &str = "LoadData";
/// IMPORT INTO.
pub const INTERNAL_IMPORT_INTO: &str = "ImportInto";
/// Distributed tasks.
pub const INTERNAL_DIST_TASK: &str = "DistTask";
/// Internal timers.
pub const INTERNAL_TIMER: &str = "Timer";
/// DDL notifier.
pub const INTERNAL_DDL_NOTIFIER: &str = "DDLNotifier";

/// The key a Go-shaped (`tidb_gocontext`) context carries its request trace
/// values under: Go keeps `kv.RequestSourceKey` and its siblings in the same
/// `context.Context` it cancels.
#[derive(Clone, Copy, Debug, Default)]
pub struct TraceContextKey;

/// The trace values (`tikv_client`'s `TraceContext`) `ctx` carries.
#[must_use]
pub fn trace_context(ctx: &tidb_gocontext::Context) -> Option<&tikv_client::trace::TraceContext> {
    ctx.value::<TraceContextKey, tikv_client::trace::TraceContext>()
}

/// Go `kv.WithInternalSourceType(ctx, source)`: `ctx` carrying the internal
/// request source among its trace values.
#[must_use]
pub fn with_internal_source_type(ctx: &tidb_gocontext::Context, source: &str) -> tidb_gocontext::Context {
    let trace = trace_context(ctx).cloned().unwrap_or_default();
    tidb_gocontext::Context::with_value::<TraceContextKey, _>(
        ctx,
        tikv_client::util::with_internal_source_type(&trace, source),
    )
}

#[cfg(test)]
mod statement_kv_context_cell_tests {
    use super::{StatementKvContext, StatementKvContextCell};

    /// A statement's change to one value keeps the others it published.
    #[test]
    fn update_changes_one_value_in_place() {
        let cell = StatementKvContextCell::default();
        cell.publish(StatementKvContext { session_id: Some(7), ..StatementKvContext::default() });
        cell.update(|context| context.request_source_type = Some("update".into()));
        assert_eq!(
            cell.with(|context| (context.session_id, context.request_source_type.clone())),
            (Some(7), Some("update".into()))
        );
    }
}

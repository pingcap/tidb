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

//! Complete dependency-neutral data contracts from `pkg/kv/kv.go`.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;

use bytes::Bytes;
use tokio::sync::Notify;

use crate::{KeyRange, ReplicaReadType, RequestSource, ResourceGroupTagBuilder};

/// Marker appended to unchanged index KVs.
pub const UNCOMMITTED_INDEX_KV_FLAG: u8 = b'1';
/// Default one-entry transaction size limit.
pub const DEFAULT_TXN_ENTRY_SIZE_LIMIT: u64 = 6 * 1024 * 1024;
/// Default total transaction size limit.
pub const DEFAULT_TXN_TOTAL_SIZE_LIMIT: u64 = 100 * 1024 * 1024;
/// Go `config.SuperLargeTxnSize`: 100 TB, "we expect a txn can never be this
/// large".
pub const SUPER_LARGE_TXN_SIZE: u64 = 100 * 1024 * 1024 * 1024 * 1024;

static TXN_ENTRY_SIZE_LIMIT: AtomicU64 = AtomicU64::new(DEFAULT_TXN_ENTRY_SIZE_LIMIT);
static TXN_TOTAL_SIZE_LIMIT: AtomicU64 = AtomicU64::new(DEFAULT_TXN_TOTAL_SIZE_LIMIT);

/// Returns the process-wide one-entry transaction size limit.
#[must_use]
pub fn txn_entry_size_limit() -> u64 {
    TXN_ENTRY_SIZE_LIMIT.load(AtomicOrdering::Relaxed)
}

/// Updates the process-wide one-entry transaction size limit.
pub fn set_txn_entry_size_limit(limit: u64) {
    TXN_ENTRY_SIZE_LIMIT.store(limit, AtomicOrdering::Relaxed);
}

/// Returns the process-wide total transaction size limit.
#[must_use]
pub fn txn_total_size_limit() -> u64 {
    TXN_TOTAL_SIZE_LIMIT.load(AtomicOrdering::Relaxed)
}

/// Updates the process-wide total transaction size limit.
pub fn set_txn_total_size_limit(limit: u64) {
    TXN_TOTAL_SIZE_LIMIT.store(limit, AtomicOrdering::Relaxed);
}

/// Storage engine selected for a request.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StoreType(u8);

#[allow(non_upper_case_globals)]
impl StoreType {
    /// TiKV.
    pub const TiKv: Self = Self(0);
    /// TiFlash.
    pub const TiFlash: Self = Self(1);
    /// TiDB memory data.
    pub const TiDb: Self = Self(2);
    /// Unknown engine.
    pub const Unspecified: Self = Self(255);

    /// Preserves every raw Go `uint8` value.
    #[must_use]
    pub const fn from_raw(value: u8) -> Self {
        Self(value)
    }

    /// Returns the source integer representation.
    #[must_use]
    pub const fn raw(self) -> u8 {
        self.0
    }

    /// The same engine as the runtime statistics' [`crate::store_type::StoreType`]
    /// (Go has one `kv.StoreType`); a raw value Go does not name is
    /// `Unspecified`.
    #[must_use]
    pub const fn runtime_store_type(self) -> crate::store_type::StoreType {
        match self.0 {
            0 => crate::store_type::StoreType::TiKv,
            1 => crate::store_type::StoreType::TiFlash,
            2 => crate::store_type::StoreType::TiDb,
            _ => crate::store_type::StoreType::Unspecified,
        }
    }
}

/// Request type values carried by `Request.Tp`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RequestType(i64);

#[allow(non_upper_case_globals)]
impl RequestType {
    /// No request type selected.
    pub const Unknown: Self = Self(0);
    /// Legacy select request.
    pub const Select: Self = Self(101);
    /// Legacy index request.
    pub const Index: Self = Self(102);
    /// DAG coprocessor request.
    pub const Dag: Self = Self(103);
    /// Analyze request.
    pub const Analyze: Self = Self(104);
    /// Checksum request.
    pub const Checksum: Self = Self(105);

    /// Preserves every raw Go `int64` value.
    #[must_use]
    pub const fn from_raw(value: i64) -> Self {
        Self(value)
    }

    /// Returns the source integer representation.
    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }
}

impl StoreType {
    /// Returns the Go source name.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::TiKv => "tikv",
            Self::TiFlash => "tiflash",
            Self::TiDb => "tidb",
            _ => "unspecified",
        }
    }
}

/// Transaction isolation level.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IsolationLevel(isize);

#[allow(non_upper_case_globals)]
impl IsolationLevel {
    /// Snapshot isolation.
    pub const Snapshot: Self = Self(0);
    /// Read committed.
    pub const ReadCommitted: Self = Self(1);
    /// Read committed with timestamp checking.
    pub const RcCheckTs: Self = Self(2);

    /// Preserves every raw Go `int` value.
    #[must_use]
    pub const fn from_raw(value: isize) -> Self {
        Self(value)
    }

    /// Returns the source integer representation.
    #[must_use]
    pub const fn raw(self) -> isize {
        self.0
    }
}

/// What a transaction asks of the stores it writes to: Go
/// `txn.SetOption(kv.Priority, ...)` and `txn.SetDiskFullOpt(...)`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TxnWriteLevel {
    /// Go `kv.Priority`.
    pub priority: Priority,
    /// Go `kvrpcpb.DiskFullOpt`: whether the writes may still land on a store
    /// whose disk is almost full.
    pub disk_full_opt: tikv_client::proto::kvrpcpb::DiskFullOpt,
}

impl TxnWriteLevel {
    /// Go `meta.NewMutator`'s options: metadata goes first and is written
    /// even when a disk is almost full.
    pub const META_MUTATOR: Self = Self {
        priority: Priority::High,
        disk_full_opt: tikv_client::proto::kvrpcpb::DiskFullOpt::AllowedOnAlmostFull,
    };
}

/// Transaction/request priority.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Priority(isize);

#[allow(non_upper_case_globals)]
impl Priority {
    /// Normal priority.
    pub const Normal: Self = Self(0);
    /// Low priority.
    pub const Low: Self = Self(1);
    /// High priority.
    pub const High: Self = Self(2);

    /// Preserves every raw Go `int` value.
    #[must_use]
    pub const fn from_raw(value: isize) -> Self {
        Self(value)
    }

    /// Returns the source integer representation.
    #[must_use]
    pub const fn raw(self) -> isize {
        self.0
    }
}

/// Partition-aware request ranges from Go `kv.KeyRanges`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PartitionedKeyRanges {
    ranges: Vec<Vec<KeyRange>>,
    row_count_hints: Vec<Vec<usize>>,
    partitioned: bool,
}

impl PartitionedKeyRanges {
    /// Constructs partitioned ranges without hints.
    #[must_use]
    pub fn new_partitioned(ranges: Vec<Vec<KeyRange>>) -> Self {
        Self::new_partitioned_with_hints(ranges, Vec::new())
    }

    /// Constructs non-partitioned ranges without hints: what Go makes with
    /// `SetToNonPartitioned` of one table's ranges.
    #[must_use]
    pub fn new_non_partitioned(ranges: Vec<KeyRange>) -> Self {
        Self {
            ranges: vec![ranges],
            row_count_hints: Vec::new(),
            partitioned: false,
        }
    }

    /// Constructs partitioned ranges with aligned row-count hints.
    #[must_use]
    pub fn new_partitioned_with_hints(
        ranges: Vec<Vec<KeyRange>>,
        row_count_hints: Vec<Vec<usize>>,
    ) -> Self {
        Self {
            ranges,
            row_count_hints,
            partitioned: true,
        }
    }

    /// Constructs one non-partitioned range group with optional hints.
    #[must_use]
    pub fn new_non_partitioned_with_hints(ranges: Vec<KeyRange>, hints: Vec<usize>) -> Self {
        Self {
            ranges: vec![ranges],
            row_count_hints: vec![hints],
            partitioned: false,
        }
    }

    /// Returns all partition groups in source order.
    #[must_use]
    pub fn partitions(&self) -> &[Vec<KeyRange>] {
        &self.ranges
    }

    /// Returns row-count hints aligned with [`Self::partitions`].
    #[must_use]
    pub fn row_count_hints(&self) -> &[Vec<usize>] {
        &self.row_count_hints
    }

    /// Returns the first range group, or an empty slice.
    #[must_use]
    pub fn first_partition_ranges(&self) -> &[KeyRange] {
        self.ranges.first().map_or(&[], Vec::as_slice)
    }

    /// Returns whether the outer grouping represents partitions.
    #[must_use]
    pub const fn is_partitioned(&self) -> bool {
        self.partitioned
    }

    /// Returns whether this envelope is non-partitioned.
    #[must_use]
    pub const fn is_non_partitioned(&self) -> bool {
        !self.partitioned
    }

    /// Appends all ranges in partition order.
    pub fn append_to(&self, output: &mut Vec<KeyRange>) {
        output.extend(self.ranges.iter().flatten().cloned());
    }

    /// Sorts partitions by their first range, then ranges inside each partition.
    pub fn sort_by(&mut self, mut compare: impl FnMut(&KeyRange, &KeyRange) -> Ordering) {
        let outer_sorted = self.ranges.windows(2).all(|pair| {
            pair[0].is_empty()
                || pair[1].is_empty()
                || compare(&pair[0][0], &pair[1][0]) != Ordering::Greater
        });
        if !outer_sorted {
            self.ranges
                .sort_by(|left, right| match (left.first(), right.first()) {
                    (None, None) => Ordering::Equal,
                    (None, _) => Ordering::Less,
                    (_, None) => Ordering::Greater,
                    (Some(left), Some(right)) => compare(left, right),
                });
        }
        for ranges in &mut self.ranges {
            if !ranges
                .windows(2)
                .all(|pair| compare(&pair[0], &pair[1]) != Ordering::Greater)
            {
                ranges.sort_by(&mut compare);
            }
        }
    }

    /// Visits every partition.
    pub fn for_each_partition(&self, mut visit: impl FnMut(&[KeyRange])) {
        for ranges in &self.ranges {
            visit(ranges);
        }
    }

    /// Returns the number of range groups.
    #[must_use]
    pub fn partition_count(&self) -> usize {
        self.ranges.len()
    }

    /// Returns whether partitions and their ranges are byte-order sorted.
    #[must_use]
    pub fn is_fully_sorted(&self) -> bool {
        let first_keys_sorted = self.ranges.windows(2).all(|pair| {
            pair[0].is_empty() || pair[1].is_empty() || pair[0][0].start_key <= pair[1][0].start_key
        });
        first_keys_sorted
            && self.ranges.iter().all(|ranges| {
                ranges
                    .windows(2)
                    .all(|pair| pair[0].start_key <= pair[1].start_key)
            })
    }

    /// Returns the number of individual ranges.
    #[must_use]
    pub fn total_range_count(&self) -> usize {
        self.ranges.iter().map(Vec::len).sum()
    }
}

/// Physical partition and its ranges for TiFlash scans.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PartitionIdAndRanges {
    /// Physical partition identifier.
    pub id: i64,
    /// Ordered ranges for the partition.
    pub key_ranges: Vec<KeyRange>,
}

/// Paging controls embedded in one KV request.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Paging {
    /// Whether row-count paging is enabled.
    pub enabled: bool,
    /// Minimum rows per page.
    pub min_size: u64,
    /// Maximum rows per page.
    pub max_size: u64,
    /// Byte budget per page, zero when disabled.
    pub size_bytes: u64,
}

impl Paging {
    /// A session's paging until it is set: Go `DefTiDBEnablePaging` and the
    /// bounds of `pkg/util/paging`.
    #[must_use]
    pub const fn session_defaults() -> Self {
        Self {
            enabled: true,
            min_size: tidb_paging::MIN_PAGING_SIZE,
            max_size: tidb_paging::MIN_ALLOWED_MAX_PAGING_SIZE,
            size_bytes: 0,
        }
    }

    /// These settings for an index worker that hands on `batch_size` handles
    /// at first: the first page holds a whole batch, so the batch takes one
    /// request (<https://github.com/pingcap/tidb/issues/53827>).
    #[must_use]
    pub const fn holding_first_batch(mut self, batch_size: u64) -> Self {
        if self.enabled && self.min_size < batch_size {
            self.min_size = batch_size;
            if self.max_size < batch_size {
                self.max_size = batch_size;
            }
        }
        self
    }
}

/// Store label required by a request.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreLabel {
    /// Label key.
    pub key: String,
    /// Label value.
    pub value: String,
}

/// Limits the aggregate number of in-flight coprocessor request attempts.
///
/// A token covers one actual RPC attempt and is explicitly released before a
/// retry selects its next store, matching Go `kv.CoprRequestLimiter`.
pub struct CoprRequestLimiter {
    capacity: usize,
    in_use: AtomicUsize,
    available: Notify,
}

impl fmt::Debug for CoprRequestLimiter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CoprRequestLimiter")
            .field("capacity", &self.capacity)
            .field("in_use", &self.in_use.load(AtomicOrdering::Acquire))
            .finish()
    }
}

impl CoprRequestLimiter {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            in_use: AtomicUsize::new(0),
            available: Notify::new(),
        }
    }

    /// Blocks until one token is acquired or either cancellation future
    /// completes. Returns `true` when cancellation wins; otherwise callers
    /// must call [`Self::release`] exactly once.
    pub async fn acquire_with_context<C, D>(&self, context: C, done: D) -> bool
    where
        C: Future<Output = ()>,
        D: Future<Output = ()>,
    {
        tokio::pin!(context);
        tokio::pin!(done);
        tokio::select! {
            _ = &mut context => true,
            _ = &mut done => true,
            _ = self.acquire_token() => false,
        }
    }

    async fn acquire_token(&self) {
        loop {
            let available = self.available.notified();
            if self.try_acquire() {
                return;
            }
            available.await;
        }
    }

    /// Attempts to acquire one token without blocking.
    #[must_use]
    pub fn try_acquire(&self) -> bool {
        let mut current = self.in_use.load(AtomicOrdering::Acquire);
        while current < self.capacity {
            match self.in_use.compare_exchange_weak(
                current,
                current + 1,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
        false
    }

    /// Releases one acquired token.
    ///
    /// # Panics
    ///
    /// Panics when no token is held, matching Go's redundant-release guard.
    pub fn release(&self) {
        let mut current = self.in_use.load(AtomicOrdering::Acquire);
        loop {
            assert!(current != 0, "release a redundant cop request token");
            match self.in_use.compare_exchange_weak(
                current,
                current - 1,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            ) {
                Ok(_) => {
                    self.available.notify_one();
                    return;
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Returns the maximum number of concurrent request attempts.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }
}

/// The token one request attempt took goes back when the attempt ends.
impl tikv_client::AttemptCapacity for CoprRequestLimiter {
    fn release(&self) {
        CoprRequestLimiter::release(self);
    }
}

/// Creates a coprocessor request limiter, or `None` for a non-positive limit.
#[must_use]
pub fn new_copr_request_limiter(capacity: isize) -> Option<Arc<CoprRequestLimiter>> {
    (capacity > 0).then(|| Arc::new(CoprRequestLimiter::with_capacity(capacity as usize)))
}

/// Owns one coprocessor request limiter per TiKV store for one statement.
///
/// The store map lives behind an `RwLock` rather than a `Mutex`: every
/// coprocessor request resolves its store limiter through
/// [`Self::get_store_limiter`], so the read path runs on every probe batch
/// from every worker, while the write path runs once per distinct store. A
/// mutex turns that read-mostly pattern into the profiler's top contended
/// futex; an RwLock keeps concurrent readers off the wait queue.
pub struct QueryCopStoreLimiter {
    limit: usize,
    stores: RwLock<HashMap<u64, Arc<CoprRequestLimiter>>>,
}

impl fmt::Debug for QueryCopStoreLimiter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryCopStoreLimiter")
            .field("limit", &self.limit)
            .field(
                "stores",
                &self.stores.read().map(|stores| stores.len()).unwrap_or(0),
            )
            .finish()
    }
}

impl QueryCopStoreLimiter {
    /// The per-store request limit.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Empties a limiter nothing else holds, as a new one for the next
    /// statement (no lock taken).
    pub fn reset_unshared(&mut self) {
        self.stores.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
    }

    /// Returns the query-scoped limiter for a TiKV store. Store ID zero is not
    /// a concrete store and therefore has no limiter.
    #[must_use]
    pub fn get_store_limiter(&self, store_id: u64) -> Option<Arc<CoprRequestLimiter>> {
        if store_id == 0 {
            return None;
        }
        {
            let stores = self
                .stores
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(limiter) = stores.get(&store_id) {
                return Some(limiter.clone());
            }
        }
        let mut stores = self
            .stores
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Some(
            stores
                .entry(store_id)
                .or_insert_with(|| Arc::new(CoprRequestLimiter::with_capacity(self.limit)))
                .clone(),
        )
    }

    /// Returns the per-store concurrency limit.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.limit
    }
}

/// Creates a query-scoped per-store limiter, or `None` for a non-positive
/// limit.
#[must_use]
pub fn new_query_cop_store_limiter(limit: isize) -> Option<Arc<QueryCopStoreLimiter>> {
    (limit > 0).then(|| {
        Arc::new(QueryCopStoreLimiter {
            limit: limit as usize,
            stores: RwLock::new(HashMap::new()),
        })
    })
}

/// Complete dependency-neutral metadata carried by Go `kv.Request`.
#[derive(Clone, Default)]
pub struct Request {
    /// Request type.
    pub request_type: RequestType,
    /// Read timestamp.
    pub start_ts: u64,
    /// Immutable serialized request body shared by sends, tasks, and retries.
    pub data: Option<Bytes>,
    /// Partition-aware key ranges.
    /// Go `KeyRanges *KeyRanges`: one range list shared by every copy of
    /// the request (the transport binding, each response's metadata, each
    /// attempt), not cloned per copy.
    pub key_ranges: Option<Arc<PartitionedKeyRanges>>,
    /// TiFlash partition-table ranges shared by all snapshots of this request.
    pub partition_id_and_ranges: Option<Arc<Vec<PartitionIdAndRanges>>>,
    /// Request concurrency.
    pub concurrency: isize,
    /// Shared in-flight coprocessor request limiter used when no query-level
    /// per-store limiter is present.
    pub copr_request_limiter: Option<Arc<CoprRequestLimiter>>,
    /// Query-scoped per-store limiter. When present, this takes precedence
    /// over [`Self::copr_request_limiter`].
    pub query_cop_store_limiter: Option<Arc<QueryCopStoreLimiter>>,
    /// Isolation level.
    pub isolation_level: IsolationLevel,
    /// Priority.
    pub priority: Priority,
    /// Go `MemTracker`: the reader's tracker, which the coprocessor
    /// iterator charges each queued response to.
    pub mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// Preserve response ordering.
    pub keep_order: bool,
    /// Permit the coprocessor transport to publish region responses without
    /// the ordered-response coordinator. This is an explicit opt-in because
    /// callers that merge staged rows still require record-key order.
    pub allow_unordered_response: bool,
    /// Descending scan.
    pub desc: bool,
    /// Bypass storage block cache.
    pub not_fill_cache: bool,
    /// Replica-read policy.
    pub replica_read: ReplicaReadType,
    /// Target store engine.
    pub store_type: StoreType,
    /// Coprocessor cache eligibility.
    pub cacheable: bool,
    /// Schema version.
    pub schema_version: i64,
    /// Batch-coprocessor marker.
    pub batch_cop: bool,
    /// Whether the TiFlash nodes chosen must be able to run full-text index
    /// scans.
    pub requires_fts: bool,
    /// Statement task ID.
    pub task_id: u64,
    /// Target TiDB server ID.
    pub tidb_server_id: u64,
    /// Transaction scope.
    pub txn_scope: String,
    /// Read-replica scope.
    pub read_replica_scope: String,
    /// Staleness-read marker.
    pub is_staleness: bool,
    /// Replica-read request adjuster.
    pub closest_replica_read_adjuster: Option<Arc<dyn CoprocessorRequestAdjuster>>,
    /// Required store labels.
    pub match_store_labels: Vec<StoreLabel>,
    /// Resource-group tag builder.
    pub resource_group_tagger: Option<ResourceGroupTagBuilder>,
    /// Paging controls.
    pub paging: Paging,
    /// Request-origin metadata.
    pub request_source: RequestSource,
    /// Per-store coprocessor batch size.
    pub store_batch_size: isize,
    /// Whether a caller accepts child-task data merged into the main response.
    pub allow_batch_task_data_merge: bool,
    /// Whether a store should execute batched tasks serially.
    pub execute_batch_tasks_serially: bool,
    /// Resource-group name.
    pub resource_group_name: String,
    /// Scan/limit size.
    pub limit_size: u64,
    /// Store-busy threshold in Go `time.Duration` nanoseconds.
    pub store_busy_threshold_ns: i64,
    /// TiKV read timeout in milliseconds.
    pub tikv_client_read_timeout_ms: u64,
    /// Whole-query execution timeout in milliseconds.
    pub max_execution_time_ms: u64,
    /// Statement-wide maximum keys read.
    pub max_keys_read: u64,
    /// Shared statement-wide keys-read accumulator.
    pub max_keys_read_counter: Option<Arc<AtomicU64>>,
    /// Runaway-query policy.
    pub runaway_checker: Option<Arc<dyn RunawayChecker>>,
    /// Connection ID.
    pub connection_id: u64,
    /// Connection alias.
    pub connection_alias: String,
}

impl Request {
    /// Returns the TiFlash partitions and their key ranges in request order.
    #[must_use]
    #[inline]
    pub fn partition_table_ranges(&self) -> &[PartitionIdAndRanges] {
        self.partition_id_and_ranges.as_deref().map_or(&[], Vec::as_slice)
    }
}

/// Adjusts a coprocessor request for the current store count.
pub trait CoprocessorRequestAdjuster: Send + Sync {
    /// Returns whether the request changed.
    fn adjust(&self, request: &mut Request, store_count: usize) -> bool;
}

impl<F> CoprocessorRequestAdjuster for F
where
    F: Fn(&mut Request, usize) -> bool + Send + Sync,
{
    fn adjust(&self, request: &mut Request, store_count: usize) -> bool {
        self(request, store_count)
    }
}

/// Go `resourcegroup.RunawayManager.DeriveChecker`: the checker of one
/// statement, `None` when its group watches nothing.
pub trait RunawayCheckerDeriver: Send + Sync {
    /// Go `DeriveChecker(resourceGroupName, originalSQL, sqlDigest,
    /// planDigest, startTime)`.
    fn derive_checker(
        &self,
        resource_group_name: &str,
        original_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: std::time::SystemTime,
    ) -> Option<Arc<dyn RunawayChecker>>;

    /// Go `DeriveWriteChecker`: the checker of an INSERT, UPDATE or DELETE.
    /// `buffered` tells whether it can guard the statement's commit.
    #[allow(clippy::too_many_arguments)]
    fn derive_write_checker(
        &self,
        resource_group_name: &str,
        original_sql: &str,
        normalized_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: std::time::SystemTime,
        buffered: bool,
    ) -> Option<Arc<dyn DmlRunawayChecker>>;
}

/// Go `resourcegroup.RunawayChecker`: checks runaway queries.
pub trait RunawayChecker: Send + Sync {
    /// Go `BeforeExecutor`: whether the query is in the watch list before
    /// executing and after compiling; a resource group to switch to.
    ///
    /// # Errors
    /// The quarantine error of a KILL watch.
    fn before_executor(&self) -> Result<String, tidb_terror::TerrorError>;
    /// Go `BeforeCopRequest`: checks runaway and modifies the request's
    /// context if necessary before sending coprocessor request.
    ///
    /// # Errors
    /// The interruption error of a KILL group.
    fn before_cop_request(&self, req: &mut tidb_proto::kvrpcpb::Context) -> Result<(), tidb_terror::TerrorError>;
    /// Go `CheckThresholds`: checks the response's error (`err`, its text)
    /// against the thresholds; the error that replaces it, `None` to keep it.
    fn check_thresholds(
        &self,
        ru_detail: Option<&tikv_client::RuDetails>,
        process_keys: i64,
        err: Option<&str>,
    ) -> Option<tidb_terror::TerrorError>;
    /// Go `ResetTotalProcessedKeys`.
    fn reset_total_processed_keys(&self);
    /// Go `CheckAction`: the query's current action; safe concurrently.
    fn check_action(&self) -> tidb_proto::resource_manager::RunawayAction;
    /// Go `CheckRuleKillAction`: whether the group settings kill the query.
    fn check_rule_kill_action(&self) -> (String, bool);
    /// Go `WriteRunawayChecker.ProcessedKeys`: the keys the readers of one
    /// write scanned. `None` for a checker that is no `WriteRunawayChecker`.
    fn processed_keys(&self) -> Option<i64> {
        None
    }
}

/// Go `*runaway.Checker` of an INSERT, UPDATE or DELETE.
pub trait DmlRunawayChecker: RunawayChecker {
    /// Go `SetPriorWriteRU`: what a failed attempt of the statement used.
    fn set_prior_write_ru(&self, ru: &tikv_client::RuDetails);
    /// Go `NewWriteChecker`: binds a matched statement to its own
    /// cancellation callback. `ctx` is the statement's scope.
    fn new_write_checker(
        self: Arc<Self>,
        ctx: &Arc<crate::CancelHandle>,
        ru: Arc<tikv_client::RuDetails>,
        cancel: Box<dyn FnOnce() + Send>,
        watch_group: String,
    ) -> Arc<dyn WriteRunawayChecker>;
}

/// Go `*runaway.WriteChecker`, with Go `kv.WriteRunawayPolicy`: one autocommit
/// statement's policy through its execution, transaction activation and commit.
pub trait WriteRunawayChecker: RunawayChecker {
    /// Go `kv.WriteResourceOptions.Provider`: the resource group (empty for
    /// the request's own) and priority a new batch of requests takes.
    fn snapshot(&self) -> (String, u64);
    /// Go `ExecutionContext`: the scope the attempt's requests run under.
    fn execution(&self) -> &Arc<crate::CancelHandle>;
    /// Go `NeedsCommitEstimate`.
    fn needs_commit_estimate(&self) -> bool;
    /// Go `BeforeCommit`: the last cancellable checkpoint for this attempt.
    ///
    /// # Errors
    /// The interruption error of a KILL group.
    fn before_commit(&self, cost: tikv_client::CommitCost) -> Result<(), tidb_terror::TerrorError>;
    /// Go `ExecutionError`: a runaway kill, only while the attempt is
    /// cancellable.
    ///
    /// # Errors
    /// The interruption error of a KILL group.
    fn execution_error(&self) -> Result<(), tidb_terror::TerrorError>;
    /// Go `Finish`: records any last foreground consumption without changing
    /// the result.
    fn finish(&self);
    /// Go `NewWriteChecker` over this attempt's `Checker`, watch group and RU
    /// details, for the next replay of the transaction.
    fn replay(&self, ctx: &Arc<crate::CancelHandle>, cancel: Box<dyn FnOnce() + Send>) -> Arc<dyn WriteRunawayChecker>;
}

impl std::fmt::Debug for dyn WriteRunawayChecker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("WriteRunawayChecker")
    }
}

impl std::fmt::Debug for dyn RunawayChecker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RunawayChecker")
    }
}

/// Default/global replica scope.
pub const GLOBAL_REPLICA_SCOPE: &str = "global";

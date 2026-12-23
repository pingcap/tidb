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

//! Direct pre-transport composition of checked coprocessor read tasks.
//!
//! Go constructs region tasks, prepares the cache predicate, restores a cache
//! hit, advances paging, and publishes the response in that order. This module
//! composes the same already-translated authorities without inventing a region
//! cache, retry loop, endpoint, or RPC transport.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tidb_proto::CoprocessorResponse;

use super::{CopPagingError, CopPagingOutcome, CopPagingState, ReadEngineGeneration};
use crate::region_task::build_region_tasks;
use crate::copr_cache::CoprCache;
use crate::copr_cache::CoprCacheError;
use crate::copr_cache::CoprCacheLookup;
use crate::copr_cache::CoprCacheRequestContext;
use crate::copr_cache::CoprCacheResponseContext;
use crate::copr_cache::CoprCacheResponseOutcome;
use crate::coprocessor_request::CoprocessorRequestEnvelope;
use crate::key_ranges::KeyRanges;
use tidb_kv::KvRequestMetadata;
use crate::read_bytes_ema::ReadBytesEma;
use crate::region_task::RegionTaskEnvelope;
use crate::region_task::RegionTaskTopology;
use tidb_kv::KeyRange;
use tidb_kv::PartitionedKeyRanges;
use tidb_kv::RequestType;
use crate::response_channel::ResponseChannelEvent;
use tidb_kv::StoreType;

/// One immutable request attempt prepared before a transport owner exists.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedCopReadTask {
    attempt_id: u64,
    logical_task_id: u64,
    page_index: u32,
    task: RegionTaskEnvelope,
    request: CoprocessorRequestEnvelope,
    cache_key: Option<Vec<u8>>,
}

impl PreparedCopReadTask {
    /// Unique identifier used to match exactly one response.
    #[must_use]
    pub const fn attempt_id(&self) -> u64 {
        self.attempt_id
    }

    /// Stable task identifier shared by all paging attempts for one task.
    #[must_use]
    pub const fn logical_task_id(&self) -> u64 {
        self.logical_task_id
    }

    /// Iterator-wide paging-task index assigned in preparation order.
    ///
    /// Like Go's shared `atomic.AddUint32`, active paging attempts are
    /// one-based and wrap at `u32::MAX`; non-paging attempts retain zero.
    #[must_use]
    pub const fn page_index(&self) -> u32 {
        self.page_index
    }

    /// Checked region task used to build this attempt.
    #[must_use]
    pub const fn task(&self) -> &RegionTaskEnvelope {
        &self.task
    }

    /// Immutable task-local coprocessor request including cache predicate.
    #[must_use]
    pub const fn request(&self) -> &CoprocessorRequestEnvelope {
        &self.request
    }

    /// Exact cache key retained with the matching in-flight lookup.
    #[must_use]
    pub fn cache_key(&self) -> Option<&[u8]> {
        self.cache_key.as_deref()
    }
}

#[derive(Debug)]
struct InFlightCopReadTask {
    prepared: Arc<PreparedCopReadTask>,
    lookup: Option<CoprCacheLookup>,
    logical_task_index: usize,
    // Keep the boxes from the wire until the parent publishes its stats.
    merged_details: Box<[Box<tidb_proto::kvrpcpb::ExecDetailsV2>]>,
}

struct LogicalCopReadTask {
    task: RegionTaskEnvelope,
    paging: CopPagingState,
}

/// Error fields carried by the same transport response as its protobuf body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopReadResponseError {
    /// The response carries a region error requiring refresh and backoff.
    Region,
    /// The response carries a lock requiring resolution and backoff.
    Lock,
    /// The response carries TiKV's opaque other-error string.
    Other(String),
}

/// One transport response envelope presented atomically to the coordinator.
///
/// The raw-response owner decodes protobuf region, lock, other, and batch
/// fields completely, then projects their precedence into this explicit enum
/// before presenting the envelope here. This preserves Go's single atomic
/// response-ordering boundary without giving the coordinator a transport.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CopReadTaskResponse {
    response: CoprocessorResponse,
    error: Option<CopReadResponseError>,
}

fn collect_cop_runtime_stats_from_parts(
    exec_details_v2: Option<&tidb_proto::kvrpcpb::ExecDetailsV2>,
    exec_details: Option<&tidb_proto::kvrpcpb::ExecDetails>,
    is_cache_hit: bool,
    callee_address: &str,
) -> Box<tidb_kv::ResponseRuntimeStats> {
    let mut scan = tikv_client::util::ScanDetail::default();
    let mut time = tikv_client::util::TimeDetail::default();
    let mut read_pool_task_details = None;
    if let Some(details) = exec_details_v2 {
        if details.time_detail.is_some() || details.time_detail_v2.is_some() {
            time.merge_from_pb(
                details.time_detail_v2.as_ref(),
                details.time_detail.as_ref(),
            );
        }
        scan.merge_from_pb(details.scan_detail_v2.as_ref());
        if let Some(details) = details.read_pool_task_details.as_ref() {
            read_pool_task_details
                .get_or_insert_with(tikv_client::util::PoolTaskDetails::default)
                .merge_from_pb(Some(details));
        }
    } else if let Some(details) = exec_details {
        time.merge_from_pb(None, details.time_detail.as_ref());
        if let Some(write) = details.scan_detail.as_ref().and_then(|scan| scan.write) {
            scan.processed_keys = write.processed;
            scan.total_keys = write.total;
        }
    }
    Box::new(tidb_kv::ResponseRuntimeStats {
        callee_address: callee_address.to_owned(),
        scan_detail: Some(scan),
        time_detail: time,
        read_pool_task_details,
        // Go `handleCopResponse`: `resp.detail.CoprCacheHit = true` for
        // a hit the cache restores (an unrestorable one fails the task).
        copr_cache_hit: is_cache_hit,
        ..tidb_kv::ResponseRuntimeStats::default()
    })
}

impl CopReadTaskResponse {
    /// Creates a successful response envelope.
    #[must_use]
    pub fn success(response: CoprocessorResponse) -> Self {
        Self {
            response,
            error: None,
        }
    }

    /// Creates a response carrying a region error.
    #[must_use]
    pub fn region_error(response: CoprocessorResponse) -> Self {
        Self {
            response,
            error: Some(CopReadResponseError::Region),
        }
    }

    /// Creates a response carrying a lock error.
    #[must_use]
    pub fn lock_error(response: CoprocessorResponse) -> Self {
        Self {
            response,
            error: Some(CopReadResponseError::Lock),
        }
    }

    /// Creates a response carrying TiKV's opaque other error.
    #[must_use]
    pub fn other_error(response: CoprocessorResponse, message: impl Into<String>) -> Self {
        Self {
            response,
            error: Some(CopReadResponseError::Other(message.into())),
        }
    }

    /// The decoded response body, for its batched children.
    #[must_use]
    pub fn response_ref(&self) -> &CoprocessorResponse {
        &self.response
    }

    /// Mutable access to the decoded coprocessor response, allowing callers
    /// such as store-batched response intake to take owned child payloads
    /// without cloning them.
    pub fn response_mut(&mut self) -> &mut CoprocessorResponse {
        &mut self.response
    }

    /// Returns the exact decoded region error before coordinator mutation.
    #[must_use]
    pub fn region_error_ref(&self) -> Option<&tidb_proto::RegionError> {
        matches!(self.error.as_ref(), Some(CopReadResponseError::Region))
            .then(|| self.response.region_error.as_ref())
            .flatten()
            .map(|error| &**error)
    }

    /// Returns the `other_error` message of the already-decoded response.
    #[must_use]
    pub fn other_error_ref(&self) -> Option<&str> {
        match self.error.as_ref() {
            Some(CopReadResponseError::Other(message)) => Some(message),
            _ => None,
        }
    }

    /// Returns the lock carried by the already-decoded response.
    ///
    /// Go's `pkg/store/copr/coprocessor.go:1863-1881` creates one response and
    /// passes it to `handleCopResponse`; its lock branch at `:2162-2167`
    /// inspects that same object. Exposing a borrow keeps the Rust transport
    /// from decoding the protobuf a second time merely to inspect this field.
    #[must_use]
    pub fn locked_ref(&self) -> Option<&tidb_proto::KvrpcLockInfo> {
        self.response.locked.as_ref()
    }

    /// Returns process time from the already-decoded response envelope.
    ///
    /// This preserves the source `coprocessor_response_process_time_nanos`
    /// precedence (Go `pkg/store/copr/coprocessor.go:2667-2682`) while allowing
    /// the transport to reuse one protobuf decode.
    #[must_use]
    pub fn process_time_nanos(&self) -> Option<i64> {
        super::coprocessor_response_process_time_nanos(&self.response)
    }

    /// Go `copIteratorWorker.collectCopRuntimeStats`: the response's
    /// `CopRuntimeStats`. `ExecDetailsV2` wins; a response with only the
    /// deprecated `ExecDetails` contributes its time detail and the write
    /// column family's scan counts.
    #[must_use]
    pub fn collect_cop_runtime_stats(&self, callee_address: &str) -> Box<tidb_kv::ResponseRuntimeStats> {
        collect_cop_runtime_stats_from_parts(
            self.response.exec_details_v2.as_deref(),
            self.response.exec_details.as_ref(),
            self.response.is_cache_hit,
            callee_address,
        )
    }
}

impl From<CoprocessorResponse> for CopReadTaskResponse {
    fn from(response: CoprocessorResponse) -> Self {
        Self::success(response)
    }
}

/// Result of accepting one matched response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopReadAcceptedResponse {
    /// Stable logical task whose channel received the response.
    pub logical_task_id: u64,
    /// Cache lifecycle result when a cache owner was enabled.
    pub cache_outcome: Option<CoprCacheResponseOutcome>,
    /// Paging continuation after cache restoration and response publication.
    pub paging: CopPagingOutcome,
    /// Newly prepared continuation attempt, if ranges remain.
    pub next_attempt_id: Option<u64>,
    /// TiKV answered with buckets newer than the task's: the arguments of
    /// Go's `RegionCache.UpdateBucketsIfNeeded`, which the transport calls.
    pub buckets_update: Option<BucketsUpdate>,
}

/// Go `handleCopResponse`'s `UpdateBucketsIfNeeded(task.region,
/// task.bucketsVer, resp.GetLatestBucketsVersion())`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BucketsUpdate {
    /// The task's region.
    pub region_id: u64,
    /// The task's region epoch conf version.
    pub conf_ver: u64,
    /// The task's region epoch version.
    pub version: u64,
    /// Bucket version the task was built with.
    pub request_version: u64,
    /// Newer bucket version TiKV returned.
    pub latest_version: u64,
}

/// A batched child task its parent's response did not serve: Go
/// `handleBatchCopResponse`'s remains, which run as tasks of their own.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchedRemain {
    /// The child task as it was batched.
    pub task: RegionTaskEnvelope,
    /// Why the child was not served.
    pub cause: BatchedRemainCause,
}

/// Why a batched child task remains.
#[derive(Clone, Debug, PartialEq)]
pub enum BatchedRemainCause {
    /// The child's region moved: its ranges are located again.
    RegionError(String),
    /// The child met a lock: it is resolved, then the child runs again.
    Locked(tidb_proto::KvrpcLockInfo),
    /// The store answered nothing for the child (a client or busy-threshold
    /// fallback): it runs again as is.
    Unanswered,
}

/// Ownership token for one failed transport attempt.
///
/// Creating this token removes the attempt from response matching exactly
/// once, without touching cache, paging, EMA, or response-channel state. The
/// token can then be consumed by either the same-route resend or the
/// one-to-many task-rebuild path.
#[derive(Debug, Eq, PartialEq)]
pub struct FailedCopReadAttempt {
    attempt_id: u64,
    logical_task_id: u64,
    logical_task_index: usize,
    ranges: KeyRanges,
    paging_size: u64,
}

impl FailedCopReadAttempt {
    /// Attempt identity which has already been retired from response matching.
    #[must_use]
    pub const fn attempt_id(&self) -> u64 {
        self.attempt_id
    }

    /// Stable logical task whose current request failed.
    #[must_use]
    pub const fn logical_task_id(&self) -> u64 {
        self.logical_task_id
    }

    /// Exact ranges which the failed request had not consumed.
    #[must_use]
    pub fn ranges(&self) -> &KeyRanges {
        &self.ranges
    }

    /// Paging size retained across region-error resend and rebuild.
    #[must_use]
    pub const fn paging_size(&self) -> u64 {
        self.paging_size
    }
}

/// New active tail produced after a failed attempt is rebound or rebuilt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopReadTaskReplacement {
    /// Logical task IDs in their new response order.
    pub logical_task_ids: Vec<u64>,
    /// One active attempt per logical task, in the same order.
    pub active_attempt_ids: Vec<u64>,
}

/// Exact fail-closed boundaries of the pre-transport coordinator.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopReadTaskError {
    /// Only TiKV has the unary coprocessor/cache contract used here.
    UnsupportedStore,
    /// Only DAG requests are admitted by this bounded runtime.
    UnsupportedRequestType,
    /// Batch coprocessor requests require a separate transport protocol.
    BatchCoprocessor,
    /// Unordered response publication is not owned by the task-local channel.
    UnorderedResponse,
    /// Partitioned range envelopes require a partition-aware coordinator.
    PartitionedRanges,
    /// Go `ErrMaxKeysReadExceeded`: the statement's reads processed more keys
    /// than `tidb_max_keys_read` allows.
    MaxKeysRead,
    /// No request ranges were supplied.
    MissingRanges,
    /// Region or bucket topology is malformed, stale, outside, or incomplete.
    InvalidTopology,
    /// A response did not match a currently active attempt.
    UnmatchedResponse,
    /// A completed attempt received a second response.
    DuplicateResponse,
    /// Region errors require a future refresh and backoff owner.
    RegionError,
    /// Lock errors require a future lock resolver and backoff owner.
    LockError,
    /// Other TiKV errors require the future transport error pipeline.
    OtherError(String),
    /// Cache restoration or admission rejected the response.
    Cache(CoprCacheError),
    /// Bounded response publication or paging advancement failed.
    Paging(CopPagingError),
}

impl CopReadTaskError {
    /// Stable category used by source-shaped fail-closed tests.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::UnsupportedStore => "unsupported_store",
            Self::UnsupportedRequestType => "unsupported_request_type",
            Self::BatchCoprocessor => "batch_coprocessor",
            Self::UnorderedResponse => "unordered_response",
            Self::PartitionedRanges => "partitioned_ranges",
            Self::MaxKeysRead => "max_keys_read",
            Self::MissingRanges => "missing_ranges",
            Self::InvalidTopology => "invalid_topology",
            Self::UnmatchedResponse => "unmatched_response",
            Self::DuplicateResponse => "duplicate_response",
            Self::RegionError => "region_error",
            Self::LockError => "lock_error",
            Self::OtherError(_) => "other_error",
            Self::Cache(_) => "cache",
            Self::Paging(_) => "paging",
        }
    }
}

impl std::fmt::Display for CopReadTaskError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OtherError(message) => write!(formatter, "coprocessor other error: {message}"),
            Self::Cache(error) => error.fmt(formatter),
            Self::Paging(error) => error.fmt(formatter),
            _ => formatter.write_str(self.kind()),
        }
    }
}

impl std::error::Error for CopReadTaskError {}

impl From<CoprCacheError> for CopReadTaskError {
    fn from(error: CoprCacheError) -> Self {
        Self::Cache(error)
    }
}

impl From<CopPagingError> for CopReadTaskError {
    fn from(error: CopPagingError) -> Self {
        Self::Paging(error)
    }
}

/// Deterministic coordinator that stops immediately before RPC transport.
pub struct CopReadTaskRuntime {
    // Go cop requests alias worker.req.Data, including across retries.
    metadata: Arc<KvRequestMetadata>,
    tasks: Vec<LogicalCopReadTask>,
    in_flight: BTreeMap<u64, InFlightCopReadTask>,
    // Initial request IDs reserve identity without copying ranges or querying cache.
    deferred: BTreeMap<u64, usize>,
    prepared: Vec<Arc<PreparedCopReadTask>>,
    completed_attempts: BTreeSet<u64>,
    next_attempt_id: u64,
    next_logical_task_id: u64,
    next_paging_task_index: Arc<AtomicU32>,
    cache: Option<CoprCache>,
    ema: Arc<ReadBytesEma>,
    /// Go `copIterator.storeBatchedNum` and `storeBatchedFallbackNum`,
    /// which every worker of the iterator adds to.
    store_batch: Arc<tidb_kv::StoreBatchCounts>,
}

impl std::fmt::Debug for CopReadTaskRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CopReadTaskRuntime")
            .field("logical_tasks", &self.tasks.len())
            .field("in_flight", &self.in_flight.keys().collect::<Vec<_>>())
            .field("prepared_attempts", &self.prepared.len())
            .field("completed_attempts", &self.completed_attempts)
            .field("cache_enabled", &self.cache.is_some())
            .field("predicted_read_bytes", &self.ema.predict())
            .finish()
    }
}

impl CopReadTaskRuntime {
    #[cfg(test)]
    pub(super) fn request_metadata(&self) -> &KvRequestMetadata {
        &self.metadata
    }

    pub(super) fn request_metadata_arc(&self) -> Arc<KvRequestMetadata> {
        Arc::clone(&self.metadata)
    }

    #[cfg(test)]
    pub(super) fn prepare_for_transport(
        metadata: &KvRequestMetadata,
        topology: &[RegionTaskTopology],
        cache: Option<CoprCache>,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
    ) -> Result<Self, CopReadTaskError> {
        Self::prepare_inner(
            metadata.clone(),
            topology,
            cache,
            generation,
            seed_read_bytes,
            true,
        )
    }

    pub(super) fn prepare_for_transport_owned(
        metadata: KvRequestMetadata,
        topology: &[RegionTaskTopology],
        cache: Option<CoprCache>,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
    ) -> Result<Self, CopReadTaskError> {
        Self::prepare_inner(metadata, topology, cache, generation, seed_read_bytes, true)
    }

    pub(super) fn prepare(
        metadata: &KvRequestMetadata,
        topology: &[RegionTaskTopology],
        cache: Option<CoprCache>,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
    ) -> Result<Self, CopReadTaskError> {
        let mut metadata = metadata.clone();
        build_cop_iterator_request(&mut metadata);
        Self::prepare_inner(
            metadata,
            topology,
            cache,
            generation,
            seed_read_bytes,
            false,
        )
    }

    fn prepare_inner(
        mut metadata: KvRequestMetadata,
        topology: &[RegionTaskTopology],
        cache: Option<CoprCache>,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
        deferred: bool,
    ) -> Result<Self, CopReadTaskError> {
        validate_request(&metadata)?;
        validate_topology(topology)?;
        let envelopes =
            build_region_tasks(&metadata, topology).ok_or(CopReadTaskError::InvalidTopology)?;

        // Go copr.Send adjusts once after region tasks have been built. The
        // adjusted metadata is retained across paging and region retries.
        let read_idx = match metadata.closest_replica_read_adjuster.clone() {
            Some(adjuster) if adjuster.adjust(&mut metadata, envelopes.len()) => 0usize,
            Some(_) => 1usize,
            None => 2usize,
        };
        static CLOSEST_READ_COUNTERS: std::sync::OnceLock<[tidb_metrics::Counter; 3]> =
            std::sync::OnceLock::new();
        let counters = CLOSEST_READ_COUNTERS.get_or_init(|| {
            [
                tidb_metrics::distsql::COPR_CLOSEST_READ.with_label_values(&["hit"]),
                tidb_metrics::distsql::COPR_CLOSEST_READ.with_label_values(&["miss"]),
                tidb_metrics::distsql::COPR_CLOSEST_READ.with_label_values(&["null"]),
            ]
        });
        counters[read_idx].inc();
        // Go `pickKeysReadCounter`: a request without the statement's shared
        // counter still enforces its cap, over a counter of its own.
        if metadata.max_keys_read > 0 && metadata.max_keys_read_counter.is_none() {
            metadata.max_keys_read_counter = Some(Arc::new(std::sync::atomic::AtomicU64::new(0)));
        }
        let ema = Arc::new(ReadBytesEma::new(seed_read_bytes));
        let tasks: Vec<LogicalCopReadTask> = envelopes
            .into_iter()
            .enumerate()
            .map(|(index, mut task)| {
                task.task_id = u64::try_from(index + 1).unwrap_or(u64::MAX);
                LogicalCopReadTask {
                    paging: CopPagingState::new_with_shared_ema(
                        &task,
                        metadata.desc,
                        metadata.paging.max_size,
                        generation,
                        ema.clone(),
                        metadata.mem_tracker.clone(),
                    ),
                    task,
                }
            })
            .collect();
        let next_logical_task_id = u64::try_from(tasks.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let mut runtime = Self {
            metadata: Arc::new(metadata),
            tasks,
            in_flight: BTreeMap::new(),
            deferred: BTreeMap::new(),
            store_batch: Arc::default(),
            prepared: Vec::new(),
            completed_attempts: BTreeSet::new(),
            next_attempt_id: 1,
            next_logical_task_id,
            next_paging_task_index: Arc::default(),
            cache,
            ema,
        };
        for logical_task_index in 0..runtime.tasks.len() {
            if deferred {
                let id = runtime.next_attempt_id;
                runtime.next_attempt_id = id.saturating_add(1);
                runtime.deferred.insert(id, logical_task_index);
                continue;
            }
            let ranges = runtime.tasks[logical_task_index].task.ranges.clone();
            let paging_size = runtime.tasks[logical_task_index].task.paging_size;
            runtime.prepare_attempt(logical_task_index, ranges, paging_size)?;
        }
        Ok(runtime)
    }

    /// Go's handleTaskOnce constructs the wire request/cache predicate only
    /// for the task a worker is about to send. LIMIT may discard the rest.
    pub(super) fn activate_attempt(
        &mut self,
        attempt_id: u64,
    ) -> Result<Arc<PreparedCopReadTask>, CopReadTaskError> {
        if let Some(index) = self.deferred.remove(&attempt_id) {
            let task = &mut self.tasks[index].task;
            let ranges = task.ranges.clone();
            let paging_size = task.paging_size;
            // The first attempt takes the batched children with it: once
            // answered, the parent no longer carries them.
            let batched = std::mem::take(&mut task.batch_task_list);
            self.prepare_attempt_with_id(index, ranges, paging_size, attempt_id, batched)?;
        }
        self.prepared_attempt_shared(attempt_id)
            .ok_or(CopReadTaskError::UnmatchedResponse)
    }

    pub(super) fn initial_tasks(&self) -> impl Iterator<Item = (u64, &RegionTaskEnvelope)> {
        self.deferred
            .iter()
            .map(|(&id, &index)| (id, &self.tasks[index].task))
    }

    pub(super) fn small_task_count(&self) -> usize {
        self.tasks.iter().filter(|task| task.task.is_small()).count()
    }

    /// Returns all immutable attempts in source preparation order.
    pub fn prepared_attempts(&self) -> impl Iterator<Item = &PreparedCopReadTask> {
        self.prepared.iter().map(AsRef::as_ref)
    }

    /// Transfers each initial task and its queued response to one worker.
    /// Future splits stay in that worker; cache, EMA and the paging counter
    /// retain their iterator-wide ownership like Go's copIterator.
    pub(super) fn take_tasks(&mut self) -> Vec<(u64, Self)> {
        let tasks = std::mem::take(&mut self.tasks);
        if self.in_flight.is_empty()
            && self.deferred.is_empty()
            && self.prepared.is_empty()
            && self.completed_attempts.is_empty()
        {
            return tasks
                .into_iter()
                .filter(|task| !task.paging.complete || task.paging.queued_responses != 0)
                .map(|task| {
                    let id = task.task.task_id;
                    (
                        id,
                        Self {
                            metadata: Arc::clone(&self.metadata),
                            tasks: vec![task],
                            in_flight: BTreeMap::new(),
                            deferred: BTreeMap::new(),
                            prepared: Vec::new(),
                            completed_attempts: BTreeSet::new(),
                            next_attempt_id: self.next_attempt_id,
                            next_logical_task_id: self.next_logical_task_id,
                            next_paging_task_index: Arc::clone(&self.next_paging_task_index),
                            cache: self.cache.clone(),
                            ema: Arc::clone(&self.ema),
                            store_batch: Arc::clone(&self.store_batch),
                        },
                    )
                })
                .collect();
        }
        let mut flights: Vec<BTreeMap<u64, InFlightCopReadTask>> =
            (0..tasks.len()).map(|_| BTreeMap::new()).collect();
        for (id, mut flight) in std::mem::take(&mut self.in_flight) {
            let index = flight.logical_task_index;
            flight.logical_task_index = 0;
            flights[index].insert(id, flight);
        }
        let mut deferred_by_task: Vec<BTreeMap<u64, usize>> =
            (0..tasks.len()).map(|_| BTreeMap::new()).collect();
        for (id, index) in std::mem::take(&mut self.deferred) {
            deferred_by_task[index].insert(id, 0);
        }
        // Go dispatches each copTask once. Index attempts once as well,
        // rather than scanning every attempt for each region task.
        let mut prepared_by_task: BTreeMap<u64, Vec<Arc<PreparedCopReadTask>>> = BTreeMap::new();
        for attempt in std::mem::take(&mut self.prepared) {
            prepared_by_task
                .entry(attempt.logical_task_id)
                .or_default()
                .push(attempt);
        }
        tasks
            .into_iter()
            .zip(flights)
            .zip(deferred_by_task)
            .filter(|((task, _), _)| !task.paging.complete || task.paging.queued_responses != 0)
            .map(|((task, in_flight), deferred)| {
                let id = task.task.task_id;
                let prepared = prepared_by_task.remove(&id).unwrap_or_default();
                let completed_attempts = prepared
                    .iter()
                    .filter(|attempt| self.completed_attempts.contains(&attempt.attempt_id))
                    .map(|attempt| attempt.attempt_id)
                    .collect();
                (
                    id,
                    Self {
                        metadata: Arc::clone(&self.metadata),
                        tasks: vec![task],
                        in_flight,
                        deferred,
                        prepared,
                        completed_attempts,
                        next_attempt_id: self.next_attempt_id,
                        next_logical_task_id: self.next_logical_task_id,
                        next_paging_task_index: Arc::clone(&self.next_paging_task_index),
                        cache: self.cache.clone(),
                        ema: Arc::clone(&self.ema),
                        store_batch: Arc::clone(&self.store_batch),
                    },
                )
            })
            .collect()
    }

    /// Retains the builder's worker policy when transferring a task owner.
    pub(super) fn first_task(&self) -> &RegionTaskEnvelope {
        &self
            .tasks
            .first()
            .expect("a split response owns a task")
            .task
    }

    /// Returns one immutable prepared attempt by its response-matching ID.
    #[must_use]
    pub fn prepared_attempt(&self, attempt_id: u64) -> Option<&PreparedCopReadTask> {
        self.prepared
            .iter()
            .find(|prepared| prepared.attempt_id == attempt_id)
            .map(AsRef::as_ref)
    }

    /// The prepared attempt behind its shared handle. A dispatch holds this
    /// across the send instead of copying the task's ranges and payload; Go's
    /// worker sends from the task it was handed.
    pub fn prepared_attempt_shared(&self, attempt_id: u64) -> Option<Arc<PreparedCopReadTask>> {
        self.prepared
            .iter()
            .find(|prepared| prepared.attempt_id == attempt_id)
            .cloned()
    }

    /// Returns the active attempt IDs in deterministic order.
    #[must_use]
    pub fn in_flight_attempt_ids(&self) -> Vec<u64> {
        self.in_flight.keys().copied().collect()
    }

    /// Returns the prediction shared by all logical tasks.
    #[must_use]
    pub fn predicted_read_bytes(&self) -> u64 {
        self.ema.predict()
    }

    /// Go `copIteratorWorker.predictedReadBytes` for one task: the byte
    /// budget (`tidb_paging_size_bytes`) is the only switch for pre-charge --
    /// row-count paging alone sends no hint -- and with it the shared EMA's
    /// prediction is sent even when row-count paging is off.
    #[must_use]
    pub fn task_predicted_read_bytes(&self, logical_task_id: u64) -> Option<u64> {
        let task = self.tasks.iter().find(|task| task.task.task_id == logical_task_id)?;
        Some(if self.metadata.paging.size_bytes == 0 { 0 } else { task.paging.predicted_read_bytes() })
    }

    /// Returns the bounded cache owner for exact-key inspection.
    #[must_use]
    pub const fn cache(&self) -> Option<&CoprCache> {
        self.cache.as_ref()
    }

    /// Returns the bounded cache owner after all in-flight attempts are done.
    pub fn into_cache(self) -> Result<Option<CoprCache>, CopReadTaskError> {
        if self.in_flight.is_empty() && self.deferred.is_empty() {
            Ok(self.cache)
        } else {
            Err(CopReadTaskError::UnmatchedResponse)
        }
    }

    /// Restores cache state, advances paging, and publishes one matched response.
    pub fn accept_response(
        &mut self,
        attempt_id: u64,
        response: impl Into<CopReadTaskResponse>,
        process_time_nanos: Option<i64>,
        now: Duration,
    ) -> Result<CopReadAcceptedResponse, CopReadTaskError> {
        self.accept_response_with_runtime(attempt_id, response, process_time_nanos, None, now)
    }

    /// [`Self::accept_response`] publishing `runtime`, the response's
    /// `CopRuntimeStats` sample, beside its data.
    pub fn accept_response_with_runtime(
        &mut self,
        attempt_id: u64,
        response: impl Into<CopReadTaskResponse>,
        process_time_nanos: Option<i64>,
        mut runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
        now: Duration,
    ) -> Result<CopReadAcceptedResponse, CopReadTaskError> {
        let (prepared, lookup, logical_task_index) = {
            let in_flight = self.require_in_flight(attempt_id)?;
            // A merged child has no result of its own. Report its work on
            // the parent sample, without counting another RPC or backoff.
            if let Some(stats) = &mut runtime {
                for details in &in_flight.merged_details {
                    stats
                        .scan_detail
                        .get_or_insert_with(Default::default)
                        .merge_from_pb(details.scan_detail_v2.as_ref());
                    stats.time_detail.merge_from_pb(
                        details.time_detail_v2.as_ref(),
                        details.time_detail.as_ref(),
                    );
                    if let Some(pool) = details.read_pool_task_details.as_ref() {
                        stats
                            .read_pool_task_details
                            .get_or_insert_with(Default::default)
                            .merge_from_pb(Some(pool));
                    }
                }
            }
            (
                in_flight.prepared.clone(),
                in_flight.lookup.clone(),
                in_flight.logical_task_index,
            )
        };
        let response = response.into();
        if let Some(error) = response.error {
            return Err(match error {
                CopReadResponseError::Region => CopReadTaskError::RegionError,
                CopReadResponseError::Lock => CopReadTaskError::LockError,
                CopReadResponseError::Other(message) => CopReadTaskError::OtherError(message),
            });
        }
        let mut response = response.response;
        // Go refreshes the region's buckets in the background and serves the
        // response: the ranges it covered were inside the region either way.
        let buckets_update = (response.latest_buckets_version > prepared.task.buckets_version)
            .then(|| {
                let epoch = prepared.task.region_epoch.unwrap_or_default();
                BucketsUpdate {
                    region_id: prepared.task.region_id,
                    conf_ver: epoch.conf_ver,
                    version: epoch.version,
                    request_version: prepared.task.buckets_version,
                    latest_version: response.latest_buckets_version,
                }
            });

        // Go `copIterator.Next`: the keys every response processed
        // (`ScanDetail.ProcessedKeys`) add to the statement-wide counter --
        // which is also the statement's `tidb_keys_examined` -- and a total
        // past a nonzero `tidb_max_keys_read` fails the read.
        if let Some(counter) = &self.metadata.max_keys_read_counter {
            let processed = response
                .exec_details_v2
                .as_ref()
                .and_then(|details| details.scan_detail_v2.as_ref())
                .map_or(0, |scan| scan.processed_versions);
            let total = counter
                .fetch_add(processed, Ordering::Relaxed)
                .saturating_add(processed);
            if self.metadata.max_keys_read > 0 && total > self.metadata.max_keys_read {
                return Err(CopReadTaskError::MaxKeysRead);
            }
        }

        // Cache restoration/insertion mutates the process-shared cache. Prove that the task-local
        // response queue can accept this page before touching the cache, EMA,
        // ranges, in-flight ownership, or continuation state.
        self.tasks[logical_task_index]
            .paging
            .preflight_accept_response()?;

        // Go restores a cache hit before paging consumes response data/range.
        let cache_outcome = if let Some(cache) = self.cache.as_ref() {
            Some(cache.handle_response(
                &mut response,
                lookup.as_ref(),
                CoprCacheResponseContext {
                    start_ts: self.metadata.start_ts,
                    region_id: prepared.task.region_id,
                    process_time_nanos,
                    paging_task_index: prepared.page_index,
                    paging_enabled: prepared.task.paging || self.metadata.paging.size_bytes > 0,
                },
            )?)
        } else if response.is_cache_hit {
            return Err(CopReadTaskError::Cache(CoprCacheError::IllegalCacheHit));
        } else {
            None
        };
        let paging = self.tasks[logical_task_index]
            .paging
            .accept_response_with_runtime_owned(response, runtime, now)?;

        self.in_flight.remove(&attempt_id);
        self.completed_attempts.insert(attempt_id);
        let next_attempt_id = if paging.remaining_ranges.is_empty() {
            None
        } else {
            Some(self.prepare_attempt(
                logical_task_index,
                paging.remaining_ranges.clone(),
                paging.next_paging_size,
            )?)
        };
        Ok(CopReadAcceptedResponse {
            logical_task_id: prepared.logical_task_id,
            cache_outcome,
            paging,
            next_attempt_id,
            buckets_update,
        })
    }

    /// Consumes one failed attempt without accepting any response data.
    ///
    /// The cache lookup remains unmodified and no cache, paging, EMA, range,
    /// or response-channel transition is performed. A duplicate call for the
    /// same attempt is rejected as a duplicate response.
    pub fn consume_failed_attempt(
        &mut self,
        attempt_id: u64,
    ) -> Result<FailedCopReadAttempt, CopReadTaskError> {
        let in_flight = self.require_in_flight(attempt_id)?;
        let failed = FailedCopReadAttempt {
            attempt_id,
            logical_task_id: in_flight.prepared.logical_task_id,
            logical_task_index: in_flight.logical_task_index,
            ranges: in_flight.prepared.request.ranges.clone(),
            paging_size: in_flight.prepared.task.paging_size,
        };
        self.in_flight.remove(&attempt_id);
        self.completed_attempts.insert(attempt_id);
        Ok(failed)
    }

    /// Compatibility name for the region-error recovery path.
    pub fn consume_region_error(
        &mut self,
        attempt_id: u64,
    ) -> Result<FailedCopReadAttempt, CopReadTaskError> {
        self.consume_failed_attempt(attempt_id)
    }

    /// Rebinds the same unconsumed logical task after a transport failure.
    ///
    /// Unlike region recovery this does not rebuild topology or replace task
    /// ranges. The request-scoped selector chooses a fresh peer immediately
    /// before the new attempt is dispatched, so the coordinator changes only
    /// exact response-matching ownership here.
    pub fn retry_transport_attempt(
        &mut self,
        failed: FailedCopReadAttempt,
    ) -> Result<CopReadTaskReplacement, CopReadTaskError> {
        let logical = self
            .tasks
            .get(failed.logical_task_index)
            .ok_or(CopReadTaskError::UnmatchedResponse)?;
        if logical.task.task_id != failed.logical_task_id {
            return Err(CopReadTaskError::UnmatchedResponse);
        }
        let attempt_id =
            self.prepare_attempt(failed.logical_task_index, failed.ranges, failed.paging_size)?;
        Ok(CopReadTaskReplacement {
            logical_task_ids: vec![failed.logical_task_id],
            active_attempt_ids: vec![attempt_id],
        })
    }

    /// Returns the failed task's unconsumed ranges for topology rebuild.
    ///
    /// Pinned TiDB rebuilds only `task.ranges`; later logical tasks retain
    /// their independently prepared attempts and recover only if they fail.
    pub fn retry_ranges_from<'a>(
        &self,
        failed: &'a FailedCopReadAttempt,
    ) -> Result<&'a KeyRanges, CopReadTaskError> {
        let current = self
            .tasks
            .get(failed.logical_task_index)
            .ok_or(CopReadTaskError::UnmatchedResponse)?;
        if current.task.task_id != failed.logical_task_id {
            return Err(CopReadTaskError::UnmatchedResponse);
        }
        Ok(failed.ranges())
    }

    /// Rebinds a failed attempt to one refreshed region topology.
    ///
    /// This is the known-leader resend path: it preserves the logical task,
    /// paging size, shared EMA, cache lookup policy, and response channel while
    /// producing exactly one new response-matching attempt.
    pub fn retry_region_attempt(
        &mut self,
        failed: FailedCopReadAttempt,
        topology: &[RegionTaskTopology],
    ) -> Result<CopReadTaskReplacement, CopReadTaskError> {
        let mut rebuilt = self.build_retry_tasks(failed.ranges.to_ranges(), topology)?;
        if rebuilt.len() != 1 {
            return Err(CopReadTaskError::InvalidTopology);
        }
        let mut task = rebuilt.pop().expect("length checked above");
        task.task_id = failed.logical_task_id;
        task.paging_size = failed.paging_size;
        let logical = self
            .tasks
            .get_mut(failed.logical_task_index)
            .ok_or(CopReadTaskError::UnmatchedResponse)?;
        if logical.task.task_id != failed.logical_task_id {
            return Err(CopReadTaskError::UnmatchedResponse);
        }
        task.response_channel_capacity = logical.task.response_channel_capacity;
        logical
            .paging
            .replace_ranges_for_region_retry(&task, failed.paging_size);
        logical.task = task;
        let attempt_id =
            self.prepare_attempt(failed.logical_task_index, failed.ranges, failed.paging_size)?;
        Ok(CopReadTaskReplacement {
            logical_task_ids: vec![failed.logical_task_id],
            active_attempt_ids: vec![attempt_id],
        })
    }

    /// Replaces only the failed task with one or more refreshed tasks.
    ///
    /// The failed task's response channel and paging/EMA history remain on the
    /// first replacement. Remaining replacements receive fresh logical IDs
    /// but share the same EMA. Later logical tasks and their prepared attempts
    /// remain unchanged, while the refreshed topology may split the failed
    /// task into many new tasks.
    pub fn rebuild_region_attempts(
        &mut self,
        failed: FailedCopReadAttempt,
        topology: &[RegionTaskTopology],
    ) -> Result<CopReadTaskReplacement, CopReadTaskError> {
        let current = self
            .tasks
            .get(failed.logical_task_index)
            .ok_or(CopReadTaskError::UnmatchedResponse)?;
        if current.task.task_id != failed.logical_task_id {
            return Err(CopReadTaskError::UnmatchedResponse);
        }

        let ranges = self.retry_ranges_from(&failed)?;
        let mut rebuilt = self.build_retry_tasks(ranges.to_ranges(), topology)?;
        if rebuilt.is_empty() {
            return Err(CopReadTaskError::InvalidTopology);
        }
        for task in &mut rebuilt {
            task.paging_size = failed.paging_size;
            // Go rebuilds without task channels. Concurrent workers keep
            // their parent channel; lite fallback creates two-slot channels
            // when these rebuilt tasks become independent worker sources.
            task.response_channel_capacity = 2;
        }

        let mut rebuilt = rebuilt.into_iter();
        let mut first = rebuilt.next().expect("non-empty checked above");
        first.task_id = failed.logical_task_id;
        {
            let logical = &mut self.tasks[failed.logical_task_index];
            logical
                .paging
                .replace_ranges_for_region_retry(&first, failed.paging_size);
            logical.task = first;
        }

        let mut logical_task_ids = vec![failed.logical_task_id];
        let mut inserted = 0_usize;
        for mut task in rebuilt {
            let logical_task_id = self.next_logical_task_id;
            self.next_logical_task_id = self.next_logical_task_id.saturating_add(1);
            task.task_id = logical_task_id;
            let paging = CopPagingState::new_with_shared_ema(
                &task,
                self.metadata.desc,
                self.metadata.paging.max_size,
                self.tasks[failed.logical_task_index].paging.generation(),
                self.ema.clone(),
                self.metadata.mem_tracker.clone(),
            );
            let insert_at = failed.logical_task_index + 1 + inserted;
            self.tasks
                .insert(insert_at, LogicalCopReadTask { task, paging });
            logical_task_ids.push(logical_task_id);
            inserted += 1;
        }
        if inserted > 0 {
            for index in self.deferred.values_mut() {
                if *index > failed.logical_task_index {
                    *index = index.saturating_add(inserted);
                }
            }
            for in_flight in self.in_flight.values_mut() {
                if in_flight.logical_task_index > failed.logical_task_index {
                    in_flight.logical_task_index =
                        in_flight.logical_task_index.saturating_add(inserted);
                }
            }
        }

        let mut active_attempt_ids = Vec::with_capacity(logical_task_ids.len());
        for logical_task_index in
            failed.logical_task_index..=failed.logical_task_index.saturating_add(inserted)
        {
            let ranges = self.tasks[logical_task_index].task.ranges.clone();
            let paging_size = self.tasks[logical_task_index].task.paging_size;
            active_attempt_ids.push(self.prepare_attempt(
                logical_task_index,
                ranges,
                paging_size,
            )?);
        }
        Ok(CopReadTaskReplacement {
            logical_task_ids,
            active_attempt_ids,
        })
    }

    /// Fails closed on a region error without consuming the matched attempt.
    pub fn accept_region_error(&self, attempt_id: u64) -> Result<(), CopReadTaskError> {
        self.require_in_flight(attempt_id)?;
        Err(CopReadTaskError::RegionError)
    }

    /// Fails closed on a lock error without inventing lock resolution.
    pub fn accept_lock_error(&self, attempt_id: u64) -> Result<(), CopReadTaskError> {
        self.require_in_flight(attempt_id)?;
        Err(CopReadTaskError::LockError)
    }

    /// Fails closed on an opaque TiKV error without interpreting its identity.
    pub fn accept_other_error(
        &self,
        attempt_id: u64,
        message: impl Into<String>,
    ) -> Result<(), CopReadTaskError> {
        self.require_in_flight(attempt_id)?;
        Err(CopReadTaskError::OtherError(message.into()))
    }

    /// Go `handleBatchCopResponse` for the batched children of `attempt_id`,
    /// whatever the parent's own outcome (`handleBatchRemainsOnErr`): each
    /// served child's data is published on the parent's channel, a child
    /// with an other error fails the read, and the rest are returned to run
    /// as tasks of their own. The parent no longer carries its children.
    pub fn accept_batch_responses(
        &mut self,
        attempt_id: u64,
        response: &CoprocessorResponse,
        callee_address: &str,
    ) -> Result<Vec<BatchedRemain>, CopReadTaskError> {
        let parent_answered = response.region_error.is_none()
            && response.locked.is_none()
            && response.other_error.is_empty();
        self.accept_batch_response_entries(
            attempt_id,
            response.batch_responses.iter().cloned(),
            parent_answered,
            callee_address,
        )
    }

    /// Consumes `response.batch_responses` by move so store-batched child
    /// payloads and execution details are transferred without cloning.
    pub fn accept_batch_responses_owned(
        &mut self,
        attempt_id: u64,
        response: &mut CoprocessorResponse,
        callee_address: &str,
    ) -> Result<Vec<BatchedRemain>, CopReadTaskError> {
        let parent_answered = response.region_error.is_none()
            && response.locked.is_none()
            && response.other_error.is_empty();
        let batch_responses = std::mem::take(&mut response.batch_responses);
        self.accept_batch_response_entries(
            attempt_id,
            batch_responses.into_iter(),
            parent_answered,
            callee_address,
        )
    }

    fn accept_batch_response_entries(
        &mut self,
        attempt_id: u64,
        batch_responses: impl IntoIterator<Item = tidb_proto::coprocessor::StoreBatchTaskResponse>,
        parent_answered: bool,
        callee_address: &str,
    ) -> Result<Vec<BatchedRemain>, CopReadTaskError> {
        let (prepared, logical_task_index) = {
            let in_flight = self.require_in_flight(attempt_id)?;
            (in_flight.prepared.clone(), in_flight.logical_task_index)
        };
        if prepared.task.batch_task_list.is_empty() {
            return Ok(Vec::new());
        }
        // In task-id order, as they were batched.
        let mut pending: Vec<&RegionTaskEnvelope> = prepared.task.batch_task_list.iter().collect();
        self.tasks[logical_task_index].task.batch_task_list.clear();
        let batched = pending.len();
        let mut remains = Vec::new();
        let mut answered = Vec::with_capacity(batched);
        let mut merged_details = Vec::new();
        for batch in batch_responses {
            let task = pending
                .iter()
                .position(|task| task.task_id == batch.task_id)
                .map(|index| pending.remove(index))
                .ok_or_else(|| CopReadTaskError::OtherError(format!("task id {} not found", batch.task_id)))?;
            // Go handleBatchCopResponse consumes a merge acknowledgement
            // by task ID. Its samples are already in the parent's data.
            if batch.data_merged_into_response {
                if !parent_answered
                    || !self.metadata.allow_batch_task_data_merge
                    || !batch.data.is_empty()
                    || batch.region_error.is_some()
                    || batch.locked.is_some()
                    || !batch.other_error.is_empty()
                {
                    return Err(CopReadTaskError::OtherError(format!(
                        "invalid merge acknowledgement for task {}",
                        batch.task_id
                    )));
                }
                merged_details.extend(batch.exec_details_v2);
                continue;
            }
            let region_error = batch.region_error.or_else(|| {
                tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/batchCopRegionError")
                    .map(|_| Box::default())
            });
            if let Some(region_error) = &region_error {
                remains.push(BatchedRemain {
                    task: task.clone(),
                    cause: BatchedRemainCause::RegionError(format!("{region_error:?}")),
                });
                continue;
            }
            if let Some(lock) = batch.locked {
                remains.push(BatchedRemain {
                    task: task.clone(),
                    cause: BatchedRemainCause::Locked(lock),
                });
                continue;
            }
            if !batch.other_error.is_empty() {
                return Err(CopReadTaskError::OtherError(batch.other_error));
            }
            // Go `copIterator.Next` counts every response's processed keys.
            if let Some(counter) = &self.metadata.max_keys_read_counter {
                let processed = batch
                    .exec_details_v2
                    .as_ref()
                    .and_then(|details| details.scan_detail_v2.as_ref())
                    .map_or(0, |scan| scan.processed_versions);
                let total = counter
                    .fetch_add(processed, Ordering::Relaxed)
                    .saturating_add(processed);
                if self.metadata.max_keys_read > 0 && total > self.metadata.max_keys_read {
                    return Err(CopReadTaskError::MaxKeysRead);
                }
            }
            let runtime = collect_cop_runtime_stats_from_parts(
                batch.exec_details_v2.as_deref(),
                None,
                false,
                callee_address,
            );
            answered.push((batch.data, batch.exec_details_v2, runtime));
        }
        if !merged_details.is_empty() {
            self.in_flight
                .get_mut(&attempt_id)
                .ok_or(CopReadTaskError::UnmatchedResponse)?
                .merged_details = merged_details.into_boxed_slice();
        }
        remains.extend(pending.into_iter().map(|task| BatchedRemain {
            task: task.clone(),
            cause: BatchedRemainCause::Unanswered,
        }));
        // Go `handleBatchCopResponse`'s deferred count: every batched task
        // its store answered, and each one that falls back once -- counted
        // before the worker sends the answers on (`batchRespList`, after the
        // parent's own response).
        self.store_batch
            .batched
            .fetch_add((batched - remains.len()) as u64, Ordering::Relaxed);
        self.store_batch
            .fallback
            .fetch_add(remains.len() as u64, Ordering::Relaxed);
        // Go's worker sends `result.resp`, then `result.batchRespList`; a
        // parent answered with an error has no `resp`, so its children go
        // out alone (`handleBatchRemainsOnErr`).
        for (data, exec_details_v2, runtime) in answered {
            let paging = &mut self.tasks[logical_task_index].paging;
            if parent_answered {
                paging.stage_batched_child(data, exec_details_v2, Some(runtime));
            } else {
                paging.accept_batched_child(data, exec_details_v2, Some(runtime))?;
            }
        }
        Ok(remains)
    }

    /// Go `copIterator`'s store-batch counts.
    pub fn store_batch_counts(&self) -> Arc<tidb_kv::StoreBatchCounts> {
        Arc::clone(&self.store_batch)
    }

    /// Go `buildCopTasks(bo, task.ranges, ...)` for a batched child whose
    /// region moved: its ranges over the refreshed `topology`.
    pub fn child_retry_tasks(
        &self,
        child: &RegionTaskEnvelope,
        topology: &[RegionTaskTopology],
    ) -> Result<Vec<RegionTaskEnvelope>, CopReadTaskError> {
        self.build_retry_tasks(child.ranges.to_ranges(), topology)
    }

    /// Runs `tasks` -- a batched parent's remains -- as logical tasks of
    /// their own, after the logical task `after_logical_task_id`, each with
    /// one prepared attempt.
    pub fn add_tasks_after(
        &mut self,
        after_logical_task_id: u64,
        tasks: Vec<RegionTaskEnvelope>,
    ) -> Result<CopReadTaskReplacement, CopReadTaskError> {
        let after = self
            .tasks
            .iter()
            .position(|task| task.task.task_id == after_logical_task_id)
            .ok_or(CopReadTaskError::UnmatchedResponse)?;
        let mut logical_task_ids = Vec::with_capacity(tasks.len());
        let mut active_attempt_ids = Vec::with_capacity(tasks.len());
        for (offset, mut task) in tasks.into_iter().enumerate() {
            let logical_task_id = self.next_logical_task_id;
            self.next_logical_task_id = self.next_logical_task_id.saturating_add(1);
            task.task_id = logical_task_id;
            // Go rebuilds remains without task channels.
            task.response_channel_capacity = 2;
            let paging = CopPagingState::new_with_shared_ema(
                &task,
                self.metadata.desc,
                self.metadata.paging.max_size,
                self.tasks[after].paging.generation(),
                self.ema.clone(),
                self.metadata.mem_tracker.clone(),
            );
            let index = after + 1 + offset;
            self.tasks
                .insert(index, LogicalCopReadTask { task, paging });
            for deferred in self.deferred.values_mut() {
                if *deferred >= index {
                    *deferred = deferred.saturating_add(1);
                }
            }
            for in_flight in self.in_flight.values_mut() {
                if in_flight.logical_task_index >= index {
                    in_flight.logical_task_index = in_flight.logical_task_index.saturating_add(1);
                }
            }
            let ranges = self.tasks[index].task.ranges.clone();
            let paging_size = self.tasks[index].task.paging_size;
            active_attempt_ids.push(self.prepare_attempt(index, ranges, paging_size)?);
            logical_task_ids.push(logical_task_id);
        }
        Ok(CopReadTaskReplacement {
            logical_task_ids,
            active_attempt_ids,
        })
    }

    /// Whether one logical task accepted its last page (Go: it left
    /// `copIterator.tasks`); an unknown task is done.
    pub fn task_complete(&self, logical_task_id: u64) -> bool {
        self.tasks
            .iter()
            .find(|task| task.task.task_id == logical_task_id)
            .is_none_or(|task| task.paging.is_complete())
    }

    /// Drains the next bounded response event for one logical task.
    pub fn next_response(
        &mut self,
        logical_task_id: u64,
    ) -> Option<(ResponseChannelEvent<prost::bytes::Bytes>, i64)> {
        self.tasks
            .iter_mut()
            .find(|task| task.task.task_id == logical_task_id)
            .and_then(|task| task.paging.next_response())
    }

    fn require_in_flight(&self, attempt_id: u64) -> Result<&InFlightCopReadTask, CopReadTaskError> {
        self.in_flight.get(&attempt_id).ok_or_else(|| {
            if self.completed_attempts.contains(&attempt_id) {
                CopReadTaskError::DuplicateResponse
            } else {
                CopReadTaskError::UnmatchedResponse
            }
        })
    }

    fn prepare_attempt(
        &mut self,
        logical_task_index: usize,
        ranges: KeyRanges,
        paging_size: u64,
    ) -> Result<u64, CopReadTaskError> {
        let attempt_id = self.next_attempt_id;
        self.next_attempt_id = self.next_attempt_id.saturating_add(1);
        let batched = self.tasks[logical_task_index].task.batch_task_list.clone();
        self.prepare_attempt_with_id(logical_task_index, ranges, paging_size, attempt_id, batched)
    }

    fn prepare_attempt_with_id(
        &mut self,
        logical_task_index: usize,
        ranges: KeyRanges,
        paging_size: u64,
        attempt_id: u64,
        batched: Vec<RegionTaskEnvelope>,
    ) -> Result<u64, CopReadTaskError> {
        let mut task = self.tasks[logical_task_index].task.without_batched();
        task.batch_task_list = batched;
        task.ranges = ranges.clone();
        task.paging_size = paging_size;
        let page_index = allocate_paging_task_index(
            &self.next_paging_task_index,
            task.paging || self.metadata.paging.size_bytes > 0,
        );
        // Go `handleTaskOnce`: a task carries the statement's REMAINING
        // `tidb_max_keys_read` budget, and one dispatched after the budget is
        // spent fails before it is sent.
        let max_keys_read = match (
            &self.metadata.max_keys_read_counter,
            self.metadata.max_keys_read,
        ) {
            (Some(counter), max) if max > 0 => {
                let scanned = counter.load(Ordering::Relaxed);
                if scanned >= max {
                    return Err(CopReadTaskError::MaxKeysRead);
                }
                max - scanned
            }
            _ => 0,
        };
        let mut request =
            CoprocessorRequestEnvelope::from_metadata_with_ranges(&self.metadata, ranges)
                .with_paging_size(paging_size)
                .with_max_keys_read(max_keys_read)
                .with_batch_tasks(
                    task.batch_task_list
                        .iter()
                        .map(RegionTaskEnvelope::to_proto)
                        .collect(),
                );
        let lookup = self.cache.as_ref().and_then(|cache| {
            cache.prepare_request(
                &mut request,
                CoprCacheRequestContext {
                    is_unary_cop: true,
                    cacheable: self.metadata.cacheable,
                    region_id: task.region_id,
                    start_ts: self.metadata.start_ts,
                },
            )
        });
        let prepared = Arc::new(PreparedCopReadTask {
            attempt_id,
            logical_task_id: task.task_id,
            page_index,
            task,
            request,
            cache_key: lookup.as_ref().map(|lookup| lookup.key().to_vec()),
        });
        self.prepared.push(prepared.clone());
        self.in_flight.insert(
            attempt_id,
            InFlightCopReadTask {
                prepared,
                lookup,
                logical_task_index,
                merged_details: Box::default(),
            },
        );
        Ok(attempt_id)
    }

    fn build_retry_tasks(
        &self,
        ranges: Vec<KeyRange>,
        topology: &[RegionTaskTopology],
    ) -> Result<Vec<RegionTaskEnvelope>, CopReadTaskError> {
        let mut metadata = self.metadata.as_ref().clone();
        metadata.key_ranges = Some(Arc::new(PartitionedKeyRanges::new_non_partitioned(ranges)));
        // Go's retries build with `ignoreTiKVClientReadTimeout`: a retried
        // task waits the default timeout.
        metadata.tikv_client_read_timeout_ms = 0;
        build_region_tasks(&metadata, topology).ok_or(CopReadTaskError::InvalidTopology)
    }
}

fn allocate_paging_task_index(counter: &AtomicU32, paging_active: bool) -> u32 {
    if !paging_active {
        return 0;
    }
    counter.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
}

/// Go `CopClient.BuildCopIterator`'s request normalization, before the tasks
/// are built: its test hooks over paging, then `if
/// !checkStoreBatchCopr(req) { req.StoreBatchSize = 0 }`.
pub(super) fn build_cop_iterator_request(metadata: &mut KvRequestMetadata) {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/DisablePaging").is_some() {
        metadata.paging.enabled = false;
        metadata.paging.size_bytes = 0;
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/checkKeyRangeSortedForPaging").is_some()
        && (metadata.paging.enabled || metadata.paging.size_bytes > 0)
        && !metadata.key_ranges.as_ref().is_none_or(|ranges| ranges.is_fully_sorted())
    {
        tidb_logutil::bg_logger().fatal("distsql request key range not sorted!", &[]);
    }
    if !check_store_batch_copr(metadata) {
        metadata.store_batch_size = 0;
    }
}

/// Go `checkStoreBatchCopr`: whether a request may batch tasks by store.
/// Go `checkStoreBatchCopr`, over the request as its caller sent it.
pub(super) fn check_store_batch_copr(metadata: &KvRequestMetadata) -> bool {
    // Non-DAG requests have no row-count hints, so batching them needs the
    // caller's explicit acceptance of merged responses.
    if (metadata.request_type != RequestType::Dag && !metadata.allow_batch_task_data_merge)
        || metadata.store_type != StoreType::TiKv
    {
        return false;
    }
    if metadata.replica_read != tidb_kv::ReplicaReadType::Leader || metadata.keep_order {
        return false;
    }
    if metadata.paging.enabled || metadata.paging.size_bytes > 0 {
        return false;
    }
    !(metadata.request_source.internal && !metadata.allow_batch_task_data_merge)
}

pub(super) fn validate_request(metadata: &KvRequestMetadata) -> Result<(), CopReadTaskError> {
    if !matches!(metadata.store_type, StoreType::TiKv | StoreType::TiFlash) {
        return Err(CopReadTaskError::UnsupportedStore);
    }
    // Go `BuildCopIterator` turns paging off for every non-DAG request;
    // its callers here must already have done so.
    if !matches!(
        metadata.request_type,
        RequestType::Dag | RequestType::Analyze | RequestType::Checksum
    ) || (metadata.request_type != RequestType::Dag && metadata.paging.enabled)
    {
        return Err(CopReadTaskError::UnsupportedRequestType);
    }
    if metadata.batch_cop {
        return Err(CopReadTaskError::BatchCoprocessor);
    }
    if !metadata.keep_order && !metadata.allow_unordered_response {
        return Err(CopReadTaskError::UnorderedResponse);
    }
    if !metadata.partition_table_ranges().is_empty() {
        return Err(CopReadTaskError::PartitionedRanges);
    }
    let ranges = metadata
        .key_ranges
        .as_ref()
        .ok_or(CopReadTaskError::MissingRanges)?;
    if ranges.is_partitioned() || ranges.partitions().len() != 1 {
        return Err(CopReadTaskError::PartitionedRanges);
    }
    Ok(())
}

/// No region is a valid topology: a request over no range needs none (Go's
/// `buildCopTasks` builds no task); one over a range is refused by
/// `build_region_tasks`.
fn validate_topology(topology: &[RegionTaskTopology]) -> Result<(), CopReadTaskError> {
    let mut region_ids = BTreeSet::new();
    let mut previous_start: Option<&[u8]> = None;
    let mut previous_end: Option<&[u8]> = None;
    for region in topology {
        if region.region_id == 0 || !region_ids.insert(region.region_id) {
            return Err(CopReadTaskError::InvalidTopology);
        }
        if !region.end_key.is_empty() && region.start_key >= region.end_key {
            return Err(CopReadTaskError::InvalidTopology);
        }
        if previous_start.is_some_and(|start| start >= region.start_key.as_slice())
            || previous_end.is_some_and(|end| end.is_empty() || end > region.start_key.as_slice())
        {
            return Err(CopReadTaskError::InvalidTopology);
        }
        if !bucket_keys_are_current(region) {
            return Err(CopReadTaskError::InvalidTopology);
        }
        previous_start = Some(&region.start_key);
        previous_end = Some(&region.end_key);
    }
    Ok(())
}

fn bucket_keys_are_current(region: &RegionTaskTopology) -> bool {
    if region.bucket_keys.is_empty() {
        return true;
    }
    if region.buckets_version == 0 {
        return false;
    }
    region.bucket_keys.iter().enumerate().all(|(index, key)| {
        key.as_slice() > region.start_key.as_slice()
            && (region.end_key.is_empty() || key.as_slice() < region.end_key.as_slice())
            && (index == 0 || region.bucket_keys[index - 1].as_slice() < key.as_slice())
    })
}

#[cfg(test)]
mod tests {
    use super::allocate_paging_task_index;

    #[test]
    fn transport_only_prepares_dispatched_region_requests() {
        use super::*;
        let key = |i: u64| format!("{i:08}").into_bytes();
        let topology: Vec<_> = (0..64)
            .map(|i| RegionTaskTopology {
                region_id: i + 1,
                start_key: key(i),
                end_key: key(i + 1),
                ..Default::default()
            })
            .collect();
        let mut metadata = KvRequestMetadata::default();
        metadata.request_type = RequestType::Dag;
        metadata.store_type = StoreType::TiKv;
        metadata.data = Some(vec![42; 4096].into());
        metadata.keep_order = true;
        metadata.start_ts = 100;
        metadata.key_ranges = Some(
            PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                start_key: key(0).into(),
                end_key: key(64).into(),
            }])
            .into(),
        );
        let mut runtime = CopReadTaskRuntime::prepare_for_transport(
            &metadata,
            &topology,
            None,
            ReadEngineGeneration::Classic,
            0,
        )
        .unwrap();
        assert_eq!(runtime.tasks.len(), 64);
        assert!(
            runtime.prepared.is_empty(),
            "Go creates cop requests only inside an admitted worker, not for unsent regions"
        );
        assert!(runtime.in_flight.is_empty());
        let first = runtime.activate_attempt(1).unwrap();
        assert_eq!(first.logical_task_id(), 1);
        assert_eq!(
            first.request().data.as_ref(),
            metadata.data.as_ref().unwrap()
        );
        assert_eq!(first.request().ranges, first.task().ranges);
        assert!(Arc::ptr_eq(&first, &runtime.activate_attempt(1).unwrap()));
        assert_eq!(runtime.prepared.len(), 1);
        assert_eq!(runtime.deferred.len(), 63);
        let mut workers = runtime.take_tasks();
        assert_eq!(workers.len(), 64);
        for (id, worker) in &mut workers {
            let prepared = worker.activate_attempt(*id).unwrap();
            assert_eq!(prepared.logical_task_id(), *id);
            assert_eq!(
                prepared.request().data.as_ptr(),
                first.request().data.as_ptr()
            );
            assert_eq!(worker.prepared.len(), 1);
            assert!(worker.deferred.is_empty());
            let retry = worker
                .prepare_attempt(0, prepared.task().ranges.clone(), 0)
                .unwrap();
            assert!(
                retry > 64,
                "retry IDs must not collide with deferred initial requests"
            );
        }
    }

    #[test]
    fn merged_analyze_children_publish_only_the_parent_and_unmerged_results() {
        use super::*;
        use crate::region_task::{RegionTaskEpoch, RegionTaskPeer};
        use tidb_proto::coprocessor::StoreBatchTaskResponse;
        use tidb_proto::kvrpcpb::{ExecDetailsV2, ScanDetailV2};

        let key = |i: u64| format!("{i:08}").into_bytes();
        let topology: Vec<_> = (0..4)
            .map(|i| RegionTaskTopology {
                region_id: i + 1,
                region_epoch: Some(RegionTaskEpoch::default()),
                peer: Some(RegionTaskPeer {
                    id: i + 1,
                    store_id: 1,
                    ..Default::default()
                }),
                start_key: key(i),
                end_key: key(i + 1),
                store_batch_eligible: true,
                ..Default::default()
            })
            .collect();
        let mut metadata = KvRequestMetadata::default();
        metadata.request_type = RequestType::Analyze;
        metadata.paging.enabled = false;
        metadata.store_type = StoreType::TiKv;
        metadata.data = Some(vec![42; 16].into());
        metadata.start_ts = 100;
        metadata.store_batch_size = 3;
        metadata.allow_batch_task_data_merge = true;
        metadata.keep_order = false;
        metadata.allow_unordered_response = true;
        let examined = Arc::new(std::sync::atomic::AtomicU64::new(0));
        metadata.max_keys_read_counter = Some(examined.clone());
        metadata.key_ranges = Some(
            PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                start_key: key(0).into(),
                end_key: key(4).into(),
            }])
            .into(),
        );
        for owned in [false, true] {
            let mut runtime = CopReadTaskRuntime::prepare(
                &metadata,
                &topology,
                None,
                ReadEngineGeneration::Classic,
                0,
            )
            .unwrap();
            let parent = &runtime.prepared[0];
            let attempt = parent.attempt_id;
            let id = parent.logical_task_id;
            let children = &parent.task.batch_task_list;
            assert_eq!(children.len(), 3);
            let mut response = CoprocessorResponse {
                data: b"parent".to_vec().into(),
                batch_responses: vec![
                    StoreBatchTaskResponse {
                        task_id: children[0].task_id,
                        data_merged_into_response: true,
                        exec_details_v2: Some(Box::new(ExecDetailsV2 {
                            scan_detail_v2: Some(ScanDetailV2 {
                                processed_versions: 7,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    StoreBatchTaskResponse {
                        task_id: children[1].task_id,
                        data: b"child".to_vec().into(),
                        ..Default::default()
                    },
                    // An empty payload alone does not imply a merge.
                    StoreBatchTaskResponse {
                        task_id: children[2].task_id,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            };
            let remains = if owned {
                runtime.accept_batch_responses_owned(attempt, &mut response, "store")
            } else {
                runtime.accept_batch_responses(attempt, &response, "store")
            }
            .unwrap();
            assert!(remains.is_empty());
            let counts = runtime.store_batch_counts();
            assert_eq!(counts.batched.load(Ordering::Relaxed), 3);
            assert_eq!(counts.fallback.load(Ordering::Relaxed), 0);
            runtime
                .accept_response_with_runtime(
                    attempt,
                    response,
                    None,
                    Some(Default::default()),
                    Duration::ZERO,
                )
                .unwrap();
            let mut results = Vec::new();
            let mut keys = 0;
            loop {
                let (event, _) = runtime.next_response(id).unwrap();
                match event {
                    ResponseChannelEvent::ResultWithRuntime {
                        result,
                        runtime_stats,
                    } => {
                        results.push(result.to_vec());
                        keys += runtime_stats.scan_detail.unwrap_or_default().processed_keys;
                    }
                    ResponseChannelEvent::Closed => break,
                    _ => panic!("expected only response data and execution details"),
                }
            }
            assert_eq!(results, [b"parent".to_vec(), b"child".to_vec(), vec![]]);
            assert_eq!(keys, 7);
            assert_eq!(examined.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn region_attempts_share_immutable_dag_bytes() {
        use super::*;
        use prost::Message;
        let key = |i: u64| format!("{i:08}").into_bytes();
        let topology: Vec<_> = (0..64)
            .map(|i| RegionTaskTopology {
                region_id: i + 1,
                start_key: key(i),
                end_key: key(i + 1),
                ..Default::default()
            })
            .collect();
        let mut metadata = KvRequestMetadata::default();
        metadata.request_type = RequestType::Dag;
        metadata.store_type = StoreType::TiKv;
        metadata.data = Some(vec![42; 4096].into());
        metadata.keep_order = true;
        metadata.start_ts = 100;
        metadata.key_ranges = Some(
            PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                start_key: key(0).into(),
                end_key: key(64).into(),
            }])
            .into(),
        );
        let mut runtime = CopReadTaskRuntime::prepare(
            &metadata,
            &topology,
            None,
            ReadEngineGeneration::Classic,
            0,
        )
        .unwrap();
        let data = &runtime.prepared[0].request.data;
        let ptr = data.as_ptr();
        let original = metadata.data.as_deref().unwrap();
        assert_eq!(&data[..], original);
        assert_eq!(ptr, original.as_ptr());
        for attempt in &runtime.prepared {
            assert_eq!(
                attempt.request.data.as_ptr(),
                ptr,
                "Go cop requests share worker.req.Data across region tasks"
            );
        }
        for (_, mut worker) in runtime.take_tasks() {
            let ranges = worker.tasks[0].task.ranges.clone();
            let id = worker.prepare_attempt(0, ranges, 0).unwrap();
            let retry = worker.prepared_attempt(id).unwrap();
            assert_eq!(
                retry.request.data.as_ptr(),
                ptr,
                "retry preparation must retain the same immutable DAG"
            );
            let decoded =
                tidb_proto::CoprocessorRequest::decode(retry.request.encode_to_vec().as_slice())
                    .unwrap();
            assert_eq!(decoded.data, original);
        }
    }

    #[test]
    #[ignore = "scaling regression; run explicitly without competing CPU load"]
    fn transferring_read_tasks_scales_with_task_count() {
        use super::*;
        fn measure(count: u64) -> Duration {
            let key = |i: u64| format!("{i:08}").into_bytes();
            let topology: Vec<_> = (0..count)
                .map(|i| RegionTaskTopology {
                    region_id: i + 1,
                    start_key: key(i),
                    end_key: key(i + 1),
                    ..Default::default()
                })
                .collect();
            let mut metadata = KvRequestMetadata::default();
            metadata.request_type = RequestType::Dag;
            metadata.store_type = StoreType::TiKv;
            metadata.data = Some((&b"dag"[..]).into());
            metadata.keep_order = true;
            metadata.start_ts = 100;
            metadata.key_ranges = Some(
                PartitionedKeyRanges::new_non_partitioned(vec![KeyRange {
                    start_key: key(0).into(),
                    end_key: key(count).into(),
                }])
                .into(),
            );
            let mut runtime = CopReadTaskRuntime::prepare(
                &metadata,
                &topology,
                None,
                ReadEngineGeneration::Classic,
                0,
            )
            .unwrap();
            let start = std::time::Instant::now();
            let tasks = runtime.take_tasks();
            let elapsed = start.elapsed();
            assert_eq!(tasks.len(), count as usize);
            for (id, task) in tasks {
                assert_eq!(task.prepared.len(), 1);
                assert_eq!(task.prepared[0].logical_task_id, id);
                assert_eq!(task.in_flight.len(), 1);
            }
            elapsed
        }
        let small = (0..3).map(|_| measure(2000)).min().unwrap();
        let large = (0..3).map(|_| measure(8000)).min().unwrap();
        eprintln!("task transfer: 2000={small:?}, 8000={large:?}");
        assert!(
            large < small * 8,
            "task transfer must not rescan every attempt for every task"
        );
    }

    #[test]
    fn paging_task_index_is_one_based_iterator_wide_and_wrapping() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let counter = AtomicU32::new(0);
        assert_eq!(allocate_paging_task_index(&counter, true), 1);
        assert_eq!(allocate_paging_task_index(&counter, true), 2);

        counter.store(u32::MAX, Ordering::Relaxed);
        assert_eq!(allocate_paging_task_index(&counter, true), 0);

        let before = counter.load(Ordering::Relaxed);
        assert_eq!(allocate_paging_task_index(&counter, false), 0);
        assert_eq!(counter.load(Ordering::Relaxed), before);
    }
}

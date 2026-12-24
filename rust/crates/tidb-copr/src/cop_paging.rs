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

//! Connected adaptive-paging continuation from the coprocessor worker.

mod cop_config;
mod cop_iterator;
mod cop_read_task_runtime;
mod native_transport;
mod tikv_rpc_contract;

pub use cop_config::CopRuntimeConfig;
pub use cop_iterator::{set_lite_worker_fallback_hook_for_test, CopIterator};
pub use cop_read_task_runtime::{
    BatchedRemain, BatchedRemainCause, BucketsUpdate, CopReadAcceptedResponse,
    CopReadResponseError, CopReadTaskError, CopReadTaskReplacement, CopReadTaskResponse,
    CopReadTaskRuntime, FailedCopReadAttempt, PreparedCopReadTask,
};
pub(crate) use native_transport::killed_error;
pub use native_transport::{NativeCopResponse, NativeCopTransport};
pub use tikv_rpc_contract::{
    build_tikv_unary_request, decode_tikv_unary_response, TikvUnaryRequest,
};

use std::sync::Arc;
use std::time::Duration;

use tidb_proto::{CoprocessorKeyRange, CoprocessorResponse};
use crate::key_ranges::KeyRanges;

use tidb_paging::grow_paging_size;
use crate::copr_cache::CoprCache;
use tidb_kv::KvRequestMetadata;
use crate::read_bytes_ema::ReadBytesEma;
use crate::region_task::RegionTaskEnvelope;
use crate::region_task::RegionTaskTopology;
use crate::response_channel::ResponseChannel;
use crate::response_channel::ResponseChannelError;
use crate::response_channel::ResponseChannelEvent;

/// Storage-engine generation controlling the billed MVCC-byte basis.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadEngineGeneration {
    /// Classic TiKV bills processed MVCC bytes.
    Classic,
    /// Next-generation TiKV bills the larger of total and processed bytes.
    NextGeneration,
}

impl ReadEngineGeneration {
    /// Selects the generation from the source's compile-time kernel type.
    ///
    /// Go `pagingResponseReadBytes` reads `clientgoconfig.NextGen`, a const
    /// chosen by the `nextgen` build tag (`config/nextgen_on.go` /
    /// `nextgen_off.go`). `tidb-config`'s `nextgen` feature is that tag, so the
    /// production transport default follows the kernel instead of hardcoding
    /// the classic basis.
    #[must_use]
    pub fn from_kernel_type() -> Self {
        if tidb_config_kerneltype::is_next_gen() {
            Self::NextGeneration
        } else {
            Self::Classic
        }
    }
}

/// Extracts the MVCC byte count observed by adaptive paging.
#[must_use]
pub fn paging_response_read_bytes(
    response: Option<&CoprocessorResponse>,
    generation: ReadEngineGeneration,
) -> u64 {
    let Some(scan) = response
        .and_then(|response| response.exec_details_v2.as_ref())
        .and_then(|details| details.scan_detail_v2.as_ref())
    else {
        return 0;
    };
    match generation {
        ReadEngineGeneration::Classic => scan.processed_versions_size,
        ReadEngineGeneration::NextGeneration => {
            scan.total_versions_size.max(scan.processed_versions_size)
        }
    }
}

/// Extracts the TiKV process duration used by coprocessor-cache admission.
///
/// Go prefers the V2 envelope (nanoseconds, then its deprecated millisecond
/// projection) and reads the legacy response-level details only when that
/// complete envelope is absent.
#[must_use]
pub fn coprocessor_response_process_time_nanos(response: &CoprocessorResponse) -> Option<i64> {
    if let Some(details) = response.exec_details_v2.as_ref() {
        if let Some(time) = details.time_detail_v2.as_ref() {
            return Some(time.process_wall_time_ns as i64);
        }
        return details
            .time_detail
            .as_ref()
            .map(|time| (time.process_wall_time_ms as i64).wrapping_mul(1_000_000));
    }
    response
        .exec_details
        .as_ref()
        .and_then(|details| details.time_detail.as_ref())
        .map(|time| (time.process_wall_time_ms as i64).wrapping_mul(1_000_000))
}

/// Calculates ranges that must be retried after a partial paging response.
#[must_use]
pub fn calculate_paging_retry(
    ranges: &KeyRanges,
    split: Option<&CoprocessorKeyRange>,
    descending: bool,
) -> KeyRanges {
    let Some(split) = split else {
        return ranges.clone();
    };
    let key = if descending { &split.end } else { &split.start };
    ranges.split_for_paging(key, descending)
}

/// Calculates unconsumed ranges after a successful paging response.
#[must_use]
pub fn calculate_paging_remain(
    ranges: &KeyRanges,
    split: Option<&CoprocessorKeyRange>,
    descending: bool,
) -> KeyRanges {
    let Some(split) = split else {
        return ranges.clone();
    };
    let key = if descending { &split.start } else { &split.end };
    ranges.split_for_paging(key, descending)
}

/// Result of consuming one successful coprocessor page.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopPagingOutcome {
    /// Ranges still requiring a request.
    pub remaining_ranges: KeyRanges,
    /// Page size for the next request, or zero when paging is complete.
    pub next_paging_size: u64,
    /// MVCC bytes contributed to the EMA by this response.
    pub observed_read_bytes: u64,
}

/// Failure to publish or advance one paging response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CopPagingError {
    /// The bounded response queue must be drained before another page arrives.
    Backpressure {
        /// Maximum number of queued response payloads.
        capacity: usize,
    },
    /// The owned response channel rejected a lifecycle transition.
    ResponseChannel(ResponseChannelError),
}

impl std::fmt::Display for CopPagingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Backpressure { capacity } => {
                write!(
                    formatter,
                    "paging response queue capacity {capacity} is full"
                )
            }
            Self::ResponseChannel(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for CopPagingError {}

impl From<ResponseChannelError> for CopPagingError {
    fn from(error: ResponseChannelError) -> Self {
        Self::ResponseChannel(error)
    }
}

/// A task's response slots. A zero source capacity denotes the non-ordered
/// shared response path. This task-local seam still needs one rendezvous
/// slot so a synchronous producer can hand the response to its consumer, and
/// one more per batched child, whose data comes back with this task's
/// response (Go sends both into the shared channel).
fn response_capacity(task: &RegionTaskEnvelope) -> usize {
    task.response_channel_capacity
        .max(1)
        .saturating_add(task.batch_task_list.len())
}

/// One task's adaptive paging and response-publication state.
pub struct CopPagingState {
    ranges: KeyRanges,
    descending: bool,
    paging_size: u64,
    complete: bool,
    max_paging_size: u64,
    generation: ReadEngineGeneration,
    ema: Arc<ReadBytesEma>,
    responses: ResponseChannel<prost::bytes::Bytes>,
    response_capacity: usize,
    queued_responses: usize,
    /// Go `copTaskResult.batchRespList`: the batched children's answers,
    /// which go out after this task's own response.
    batched_children: Vec<(
        prost::bytes::Bytes,
        Option<Box<tidb_proto::kvrpcpb::ExecDetailsV2>>,
        Option<Box<tidb_kv::ResponseRuntimeStats>>,
    )>,
    /// Go `copIterator.memTracker` (the request's `MemTracker`).
    mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    /// The `MemSize` charged for each queued response, in queue order.
    charged: std::collections::VecDeque<i64>,
}

/// Go `sizeofExecDetails`, `unsafe.Sizeof(execdetails.ExecDetails{})`.
const SIZEOF_EXEC_DETAILS: i64 = 160;

/// Go `copResponse.MemSize`: the response's start key, its `CopRuntimeStats`
/// when execution info is collected, and its protobuf size. Go counts the
/// start key's capacity; this counts its length.
pub fn cop_response_mem_size(response: &CoprocessorResponse, start_key_len: usize, has_detail: bool) -> i64 {
    use prost::Message;
    let mut size = start_key_len as i64;
    if has_detail {
        size += SIZEOF_EXEC_DETAILS;
    }
    size + response.encoded_len() as i64
}

impl CopPagingState {
    /// Creates continuation state from one built region task.
    #[must_use]
    pub fn new(
        task: &RegionTaskEnvelope,
        descending: bool,
        max_paging_size: u64,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
    ) -> Self {
        Self::new_with_shared_ema(
            task,
            descending,
            max_paging_size,
            generation,
            Arc::new(ReadBytesEma::new(seed_read_bytes)),
            None,
        )
    }

    /// Constructs the dependency-closed pre-transport read-task runtime.
    ///
    /// The returned runtime owns immutable per-attempt request snapshots,
    /// cache lookup matching, task-local paging continuations, bounded ordered
    /// response publication, and one shared read-byte EMA. Region discovery,
    /// retries/backoff, endpoint selection, and RPC remain outside this API.
    pub fn prepare_read_tasks(
        metadata: &KvRequestMetadata,
        topology: &[RegionTaskTopology],
        cache: Option<CoprCache>,
        generation: ReadEngineGeneration,
        seed_read_bytes: u64,
    ) -> Result<CopReadTaskRuntime, CopReadTaskError> {
        CopReadTaskRuntime::prepare(metadata, topology, cache, generation, seed_read_bytes)
    }

    /// Validates the request-owned invariants before region discovery begins.
    ///
    /// The full preparation path repeats this check before constructing tasks;
    /// transports call this entry point first so an unsupported request cannot
    /// perform PD I/O or mutate a region cache merely to discover that it is
    /// unsendable.
    pub fn validate_read_request(metadata: &KvRequestMetadata) -> Result<(), CopReadTaskError> {
        cop_read_task_runtime::validate_request(metadata)
    }

    pub(super) fn new_with_shared_ema(
        task: &RegionTaskEnvelope,
        descending: bool,
        max_paging_size: u64,
        generation: ReadEngineGeneration,
        ema: Arc<ReadBytesEma>,
        mem_tracker: Option<Arc<tidb_memory::Tracker>>,
    ) -> Self {
        Self {
            ranges: task.ranges.clone(),
            descending,
            paging_size: task.paging_size,
            complete: false,
            max_paging_size,
            generation,
            ema,
            responses: ResponseChannel::new(),
            response_capacity: response_capacity(task),
            queued_responses: 0,
            batched_children: Vec::new(),
            mem_tracker,
            charged: std::collections::VecDeque::new(),
        }
    }

    /// Continues this task's channel with the refreshed `task` a region
    /// retry built, whose batched children may differ from the failed one's.
    pub(super) fn replace_ranges_for_region_retry(
        &mut self,
        task: &RegionTaskEnvelope,
        paging_size: u64,
    ) {
        self.ranges = task.ranges.clone();
        self.response_capacity = response_capacity(task);
        self.paging_size = paging_size;
        self.complete = false;
    }

    pub(super) const fn generation(&self) -> ReadEngineGeneration {
        self.generation
    }

    /// Checks the only fallible producer condition before a caller mutates
    /// cache or other response state. The coordinator holds `&mut self`
    /// across this check and the subsequent append, so the capacity cannot
    /// change between the two operations.
    pub(super) fn preflight_accept_response(&self) -> Result<(), CopPagingError> {
        if !self.complete && self.queued_responses >= self.response_capacity {
            return Err(CopPagingError::Backpressure {
                capacity: self.response_capacity,
            });
        }
        Ok(())
    }

    /// Publishes response data and advances the successful-page continuation.
    pub fn accept_response(
        &mut self,
        response: &CoprocessorResponse,
        now: Duration,
    ) -> Result<CopPagingOutcome, CopPagingError> {
        self.accept_response_with_runtime(response, None, now)
    }

    /// [`Self::accept_response`] publishing the response's `CopRuntimeStats`
    /// sample beside its data, so the select consumer can merge it.
    pub fn accept_response_with_runtime(
        &mut self,
        response: &CoprocessorResponse,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
        now: Duration,
    ) -> Result<CopPagingOutcome, CopPagingError> {
        let data = response.data.clone();
        self.accept_response_with_runtime_parts(response, data, runtime, now)
    }

    /// Owned counterpart of [`Self::accept_response_with_runtime`] that moves
    /// `response.data` directly into the response channel without cloning the
    /// `Bytes` buffer.
    pub fn accept_response_with_runtime_owned(
        &mut self,
        mut response: CoprocessorResponse,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
        now: Duration,
    ) -> Result<CopPagingOutcome, CopPagingError> {
        if self.complete {
            return Ok(self.completed_outcome());
        }
        self.preflight_accept_response()?;
        let start_key_len = match response.range.as_ref() {
            Some(range) => range.start.len(),
            None => self.ranges.get(0).map_or(0, |range| range.start_key.len()),
        };
        self.check_resp_oom(cop_response_mem_size(&response, start_key_len, runtime.is_some()));
        let data = std::mem::take(&mut response.data);
        self.finish_accept_response(&response, data, runtime, now)
    }

    fn accept_response_with_runtime_parts(
        &mut self,
        response: &CoprocessorResponse,
        data: prost::bytes::Bytes,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
        now: Duration,
    ) -> Result<CopPagingOutcome, CopPagingError> {
        if self.complete {
            return Ok(self.completed_outcome());
        }
        self.preflight_accept_response()?;
        // Go `handleCopResponse`: the start key is the page's when paging,
        // else the task's first range's; then `checkRespOOM`.
        let start_key_len = match response.range.as_ref() {
            Some(range) => range.start.len(),
            None => self.ranges.get(0).map_or(0, |range| range.start_key.len()),
        };
        self.check_resp_oom(cop_response_mem_size(response, start_key_len, runtime.is_some()));
        self.finish_accept_response(response, data, runtime, now)
    }

    fn finish_accept_response(
        &mut self,
        response: &CoprocessorResponse,
        data: prost::bytes::Bytes,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
        now: Duration,
    ) -> Result<CopPagingOutcome, CopPagingError> {
        match runtime {
            Some(runtime) => self.responses.push_result_with_runtime(data, runtime)?,
            None => self.responses.push_result(data)?,
        }
        self.queued_responses += 1;
        // Go's worker sends `result.resp`, then `result.batchRespList`.
        for (data, exec_details_v2, runtime) in std::mem::take(&mut self.batched_children) {
            self.accept_batched_child(data, exec_details_v2, runtime)?;
        }
        let Some(page_range) = response.range.as_ref() else {
            self.ranges = KeyRanges::default();
            self.paging_size = 0;
            self.complete = true;
            self.responses.finish()?;
            return Ok(self.completed_outcome());
        };
        let read_bytes = paging_response_read_bytes(Some(response), self.generation);
        if read_bytes > 0 {
            self.ema.observe(read_bytes, now);
        }
        self.ranges = calculate_paging_remain(&self.ranges, Some(page_range), self.descending);
        if self.ranges.is_empty() {
            self.paging_size = 0;
            self.complete = true;
            self.responses.finish()?;
        } else {
            self.paging_size = grow_paging_size(self.paging_size, self.max_paging_size);
        }
        Ok(CopPagingOutcome {
            remaining_ranges: self.ranges.clone(),
            next_paging_size: self.paging_size,
            observed_read_bytes: read_bytes,
        })
    }

    /// Go `handleBatchCopResponse`: one batched child's data, served through
    /// this task's channel after the task's own response. The child's ranges
    /// are its own, so nothing here advances this task's continuation.
    pub(super) fn stage_batched_child(
        &mut self,
        data: prost::bytes::Bytes,
        exec_details_v2: Option<Box<tidb_proto::kvrpcpb::ExecDetailsV2>>,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
    ) {
        self.batched_children.push((data, exec_details_v2, runtime));
    }

    /// Queues one batched child's data on this task's channel now.
    pub(super) fn accept_batched_child(
        &mut self,
        data: prost::bytes::Bytes,
        exec_details_v2: Option<Box<tidb_proto::kvrpcpb::ExecDetailsV2>>,
        runtime: Option<Box<tidb_kv::ResponseRuntimeStats>>,
    ) -> Result<(), CopPagingError> {
        if self.queued_responses >= self.response_capacity {
            return Err(CopPagingError::Backpressure {
                capacity: self.response_capacity,
            });
        }
        // Go builds the child's `copResponse` from its data and execution
        // details only (no start key) before `checkRespOOM`.
        let mut child = CoprocessorResponse {
            data,
            exec_details_v2,
            ..CoprocessorResponse::default()
        };
        self.check_resp_oom(cop_response_mem_size(&child, 0, runtime.is_some()));
        let data = std::mem::take(&mut child.data);
        match runtime {
            Some(runtime) => self.responses.push_result_with_runtime(data, runtime)?,
            None => self.responses.push_result(data)?,
        }
        self.queued_responses += 1;
        Ok(())
    }

    /// Builds a retry continuation for a region or lock error without growing
    /// the current page size or observing response bytes.
    #[must_use]
    pub fn retry_after_error(&self, split: Option<&CoprocessorKeyRange>) -> CopPagingOutcome {
        if self.complete {
            return self.completed_outcome();
        }
        let retry = calculate_paging_retry(&self.ranges, split, self.descending);
        CopPagingOutcome {
            remaining_ranges: retry,
            next_paging_size: self.paging_size,
            observed_read_bytes: 0,
        }
    }

    /// Go `copIteratorWorker.checkRespOOM`: a fetched response is charged
    /// while it waits for the consumer.
    fn check_resp_oom(&mut self, mut consumed: i64) {
        if let Some(tracker) = &self.mem_tracker {
            // Go: every response but `finCopResp` (which this queue never
            // holds) counts as `MockResponseSizeForTest`; the release when it
            // is taken (`memTrackerConsumeResp`) gives back what was charged.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockConsumeAndAssert")
                .is_some_and(|val| val.bool())
            {
                consumed = MOCK_RESPONSE_SIZE_FOR_TEST;
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ConsumeRandomPanic");
            let _ = tracker.consume(consumed);
        }
        self.charged.push_back(consumed);
    }

    /// Drains the next accepted response or terminal lifecycle event, with
    /// what `check_resp_oom` charged for a response. The charge stays on the
    /// tracker until the iterator's consumer takes the response (Go
    /// `copIterator.recvFromRespCh`'s `memTrackerConsumeResp`).
    pub fn next_response(&mut self) -> Option<(ResponseChannelEvent<prost::bytes::Bytes>, i64)> {
        let event = self.responses.next_event()?;
        let charge = if matches!(
            &event,
            ResponseChannelEvent::Result(_) | ResponseChannelEvent::ResultWithRuntime { .. }
        ) {
            self.queued_responses -= 1;
            self.charged.pop_front().unwrap_or(0)
        } else {
            0
        };
        Some((event, charge))
    }

    /// Whether the last page was accepted: no continuation remains.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.complete
    }

    /// Returns the current EMA prediction.
    #[must_use]
    pub fn predicted_read_bytes(&self) -> u64 {
        self.ema.predict()
    }

    fn completed_outcome(&self) -> CopPagingOutcome {
        CopPagingOutcome {
            remaining_ranges: KeyRanges::default(),
            next_paging_size: 0,
            observed_read_bytes: 0,
        }
    }
}

impl Drop for CopPagingState {
    fn drop(&mut self) {
        let unconsumed: i64 = self.charged.drain(..).sum();
        if unconsumed != 0 {
            if let Some(tracker) = &self.mem_tracker {
                let _ = tracker.consume(-unconsumed);
            }
        }
    }
}

/// Semantic cache update extracted from one failed batched child task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BatchBucketVersionUpdate {
    /// Child region whose cached buckets are stale.
    pub region_id: u64,
    /// Bucket version used by the failed request.
    pub request_version: u64,
    /// Latest version returned by TiKV.
    pub latest_version: u64,
    /// Replacement bucket split keys returned by TiKV.
    pub keys: Vec<Vec<u8>>,
}

impl BatchBucketVersionUpdate {
    /// Selects the addressed child, never the batch parent, and builds its update.
    #[must_use]
    pub fn for_child(
        parent: &RegionTaskEnvelope,
        task_id: u64,
        latest_version: u64,
        keys: Vec<Vec<u8>>,
    ) -> Option<Self> {
        let child = parent
            .batch_task_list
            .iter()
            .find(|task| task.task_id == task_id)?;
        Some(Self {
            region_id: child.region_id,
            request_version: child.buckets_version,
            latest_version,
            keys,
        })
    }

    /// Applies the returned version and raw keys to the matching topology entry.
    pub fn apply<'a>(&'a self, topology: &mut [RegionTaskTopology<'a>]) -> bool {
        let Some(region) = topology
            .iter_mut()
            .find(|region| region.region_id == self.region_id)
        else {
            return false;
        };
        region.buckets_version = self.latest_version;
        region.bucket_keys = self.keys.iter().map(|key| key.into()).collect();
        true
    }
}

/// Go `MockResponseSizeForTest`: the size tests charge for one response.
pub const MOCK_RESPONSE_SIZE_FOR_TEST: i64 = 100 * 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_kv::KeyRange;

    #[test]
    fn paging_keeps_the_requested_half_of_already_split_ranges() {
        let range = |start: &[u8], end: &[u8]| KeyRange::new(start.into(), end.into());
        let original = KeyRanges::new(vec![range(b"a", b"e"), range(b"f", b"")]);
        let (_, ranges) = original.split(&b"b".as_slice().into());
        let page = CoprocessorKeyRange {
            start: b"c".as_slice().into(),
            end: b"f".as_slice().into(),
        };

        assert_eq!(
            calculate_paging_remain(&ranges, Some(&page), false).to_ranges(),
            [range(b"f", b"")],
        );
        assert_eq!(
            calculate_paging_retry(&ranges, Some(&page), false).to_ranges(),
            [range(b"c", b"e"), range(b"f", b"")],
        );
        assert_eq!(
            calculate_paging_remain(&ranges, Some(&page), true).to_ranges(),
            [range(b"b", b"c")],
        );
        assert_eq!(
            calculate_paging_retry(&ranges, Some(&page), true).to_ranges(),
            [range(b"b", b"e")],
        );
    }

    /// Go `checkRespOOM`: a response holds its `MemSize` on the request's
    /// tracker from its arrival; draining it from the task hands the charge
    /// on, still held, for the iterator's consumer to release
    /// (`memTrackerConsumeResp`).
    #[test]
    fn a_queued_response_holds_its_mem_size_until_taken() {
        let tracker = tidb_memory::Tracker::new(1, -1);
        let task = RegionTaskEnvelope {
            ranges: vec![
                KeyRange::new(b"t1_r".as_slice().into(), b"t1_s".as_slice().into()),
                KeyRange::new(b"t1_s10".as_slice().into(), b"t1_s20".as_slice().into()),
            ].into(),
            response_channel_capacity: 2,
            ..RegionTaskEnvelope::default()
        };
        let mut paging = CopPagingState::new_with_shared_ema(
            &task,
            false,
            0,
            ReadEngineGeneration::Classic,
            Arc::new(ReadBytesEma::new(0)),
            Some(Arc::clone(&tracker)),
        );
        let response = CoprocessorResponse {
            data: vec![7; 30].into(),
            ..CoprocessorResponse::default()
        };
        paging
            .accept_response_with_runtime(&response, Some(Box::default()), Duration::ZERO)
            .unwrap();
        // The task's start key (4), `sizeofExecDetails` and the protobuf.
        let mem_size = 4 + 160 + prost::Message::encoded_len(&response) as i64;
        assert_eq!(tracker.bytes_consumed(), mem_size);
        let (event, charge) = paging.next_response().expect("the queued response");
        assert!(matches!(event, ResponseChannelEvent::ResultWithRuntime { .. }));
        assert_eq!(charge, mem_size);
        assert_eq!(tracker.bytes_consumed(), mem_size, "still held until the consumer takes it");
        assert_eq!(tracker.max_consumed(), mem_size);
    }
}

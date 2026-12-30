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

//! Go `copIteratorWorker`: one send of one task (`handleTaskOnce`) and what
//! its answer leaves to do.
//!
//! A send brings a task's response, its batched children's responses, and the
//! tasks that remain: the rest of a paging task, the tasks a region error
//! split it into, or the task itself after a lock. The worker keeps nothing
//! else about a task, so every retry is another task to send.

use std::borrow::Borrow;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_kv::{KeyRange, KvRequestMetadata, PartitionedKeyRanges, ResponseRuntimeStats};
use tidb_proto::kvrpcpb::{ExecDetails, ExecDetailsV2};
use tidb_proto::{CoprocessorResponse, KvrpcLockInfo};
use tikv_client::kv::{ReplicaReadConfig, ReplicaReadType};
use tikv_client::StoreAddr;

use super::log_fields::{
    build_exceeds_bound_diag_fields, format_ranges, int, key_field, lock_info_text, log_out_of_bound_location,
    range_issues_field, region_error_text, region_of, stack, task_text, time_cop_task_text, uint,
    MAX_EXCEEDS_BOUND_RETRIES,
};
use super::native_transport::{
    region_topology, CopRequestAttemptLimiter, NativeCopError, NativeCopResponse, NativeCopShared,
    ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER, ON_BEFORE_SEND_REQ_CTX,
};
use tidb_tracing::TraceCategory;
use super::tikv_rpc_contract::build_tikv_unary_context;
use super::{
    calculate_paging_remain, cop_response_mem_size, coprocessor_response_process_time_nanos,
    paging_response_read_bytes, processed_keys_of, MOCK_RESPONSE_SIZE_FOR_TEST,
};
use crate::cop_store::{CopBackoffer, NativeCopStore};
use crate::copr_cache::{CoprCacheLookup, CoprCacheRequestContext, CoprCacheResponseContext};
use crate::coprocessor_request::CoprocessorRequestEnvelope;
use crate::region_location::validate_skip_buckets_coverage;
use crate::range_diagnostics::{compare_range_order, range_issues};
use crate::region_task::{build_region_tasks_for_ranges, RegionTaskEnvelope};

/// Go `minLogCopTaskTime`.
const MIN_LOG_COP_TASK_TIME: Duration = Duration::from_millis(300);

/// Go `copResponse`: one response on its way to the reader.
pub(super) struct CopResponse {
    pub(super) data: prost::bytes::Bytes,
    pub(super) detail: Option<Box<ResponseRuntimeStats>>,
    /// Go `keysRead`: the keys the response read, counted when the reader
    /// takes it.
    pub(super) keys_read: u64,
    /// What `checkRespOOM` charged for it.
    pub(super) charge: i64,
}

/// Go `copTaskResult`.
#[derive(Default)]
pub(super) struct CopTaskResult {
    pub(super) response: Option<CopResponse>,
    pub(super) batch_responses: Vec<CopResponse>,
    /// The tasks to send before the task's later ones.
    pub(super) remains: Vec<RegionTaskEnvelope>,
}

/// Go `requestLockHints`: the lock hints carried by the RPC that produced a
/// response. The main response and its batched children share the ignored-hint
/// backoff state.
pub(super) struct RequestLockHints {
    resolved: Vec<u64>,
    committed: Vec<u64>,
    backed_off_for_ignored_lock_hint: bool,
}

/// Go `buildCopTaskOpt`, beside the request and the region cache.
#[derive(Clone, Copy, Default)]
pub(super) struct BuildCopTaskOpt {
    pub(super) ignore_tikv_client_read_timeout: bool,
    /// Split by region only, not by bucket: for a retry after "Request range
    /// exceeds bound", which stale buckets may have caused.
    pub(super) skip_buckets: bool,
    pub(super) exceeds_bound_retry: u32,
}

/// Go `buildCopTasks`: the tasks reading `ranges`, over the regions the store
/// locates for them.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_cop_tasks<S: NativeCopStore + ?Sized>(
    store: &S,
    metadata: &KvRequestMetadata,
    kv_context: &tidb_kv::StatementKvContext,
    call: &tidb_gocontext::Context,
    ranges: &[impl Borrow<KeyRange> + Sync],
    hints: Option<&[usize]>,
    shared: Option<&Arc<PartitionedKeyRanges>>,
    opt: BuildCopTaskOpt,
) -> Result<Vec<RegionTaskEnvelope>, NativeCopError> {
    let started = Instant::now();
    if tidb_traceevent::is_enabled(TraceCategory::KV_REQUEST) {
        trace_build_ranges(metadata, kv_context, ranges);
    }
    let sorted;
    let tasks = if range_issues(ranges.iter().map(Borrow::borrow)).is_empty() {
        let hints = hints.filter(|hints| hints.len() == ranges.len());
        build_sorted_cop_tasks(store, metadata, kv_context, call, ranges, hints, shared, opt)
    } else {
        // Hints follow the order the ranges came in.
        sorted = reorder_ranges(ranges);
        build_sorted_cop_tasks(store, metadata, kv_context, call, &sorted, None, None, opt)
    }?;
    let elapsed = started.elapsed();
    if elapsed > Duration::from_millis(500) {
        tidb_logutil::bg_logger().warn(
            "buildCopTasks takes too much time",
            &[
                tidb_log::Field::duration("elapsed", elapsed),
                int("range len", ranges.len()),
                int("task len", tasks.len()),
            ],
        );
    }
    tikv_client::metrics::observe_coprocessor_regions(
        tasks.iter().map(|task| 1 + task.batch_task_list.len()).sum(),
    );
    Ok(tasks)
}

#[cold]
#[inline(never)]
fn trace_build_ranges(
    metadata: &KvRequestMetadata,
    kv_context: &tidb_kv::StatementKvContext,
    ranges: &[impl Borrow<KeyRange>],
) {
    use tidb_log::{Field, Value};
    // Go `formatRanges`.
    let key = |key: &[u8]| {
        if tidb_redact::need_redact() { Value::Str("?".to_owned()) } else { Value::Binary(key.to_vec()) }
    };
    let mut formatted = vec![int("count", ranges.len())];
    if !ranges.is_empty() {
        let ranges = ranges.iter().map(|range| {
            let range = range.borrow();
            Value::Object(vec![Field::new("start", key(&range.start_key)), Field::new("end", key(&range.end_key))])
        });
        formatted.push(Field::new("ranges", Value::Array(ranges.collect())));
    }
    tidb_traceevent::trace_client_event(
        &kv_context.trace_context().unwrap_or_default(),
        TraceCategory::KV_REQUEST,
        "copr.build_ranges",
        vec![
            Field::new("connID", Value::U64(metadata.connection_id)),
            Field::new("connAlias", Value::Str(metadata.connection_alias.clone())),
            int("rangeCount", ranges.len()),
            Field::new("ranges", Value::Object(formatted)),
        ],
    );
}

/// Go `getRegionError`'s dump trigger.
fn check_region_error_dump_trigger(kv_context: &tidb_kv::StatementKvContext) {
    if tidb_traceevent::flight_recorder_started() {
        tidb_traceevent::check_client_dump_trigger(
            &kv_context.trace_context().unwrap_or_default(),
            "dump_trigger.suspicious_event",
            |config| config.and_then(|config| config.event.as_ref()).is_some_and(|event| event.kind == "region_error"),
        );
    }
}

fn owned_ranges(ranges: &[impl Borrow<KeyRange>]) -> Vec<KeyRange> {
    ranges.iter().map(|range| range.borrow().clone()).collect()
}

/// Go `ensureMonotonicKeyRanges`' repair of ranges that are not monotonic.
#[cold]
pub(crate) fn reorder_ranges(ranges: &[impl Borrow<KeyRange>]) -> Vec<KeyRange> {
    let mut owned = owned_ranges(ranges);
    for range in &owned {
        if !range.end_key.is_empty() && range.start_key > range.end_key {
            tidb_logutil::bg_logger().error(
                "invalid key range start > end",
                &[
                    key_field("start", range.start_key.as_bytes()),
                    key_field("end", range.end_key.as_bytes()),
                ],
            );
        }
    }
    tidb_logutil::bg_logger().error(
        "key ranges not monotonic, reorder before BatchLocateKeyRanges",
        &[
            int("rangeCount", owned.len()),
            format_ranges(&owned.clone().into()),
            stack(),
            range_issues_field("rangeIssues", range_issues(owned.iter())),
        ],
    );
    owned.sort_by(compare_range_order);
    owned
}

#[allow(clippy::too_many_arguments)]
fn build_sorted_cop_tasks<S: NativeCopStore + ?Sized>(
    store: &S,
    metadata: &KvRequestMetadata,
    kv_context: &tidb_kv::StatementKvContext,
    call: &tidb_gocontext::Context,
    ranges: &[impl Borrow<KeyRange> + Sync],
    hints: Option<&[usize]>,
    shared: Option<&Arc<PartitionedKeyRanges>>,
    opt: BuildCopTaskOpt,
) -> Result<Vec<RegionTaskEnvelope>, NativeCopError> {
    let mut bounds = ranges.iter().map(|range| {
        let range = range.borrow();
        (range.start_key.as_slice(), range.end_key.as_slice())
    });
    let regions = store.locate(&mut bounds, kv_context).map_err(|error| {
        // A region lookup may end in an error that no longer names the
        // deadline that ended it.
        if call.err() == Some(tidb_gocontext::CtxError::DeadlineExceeded) {
            NativeCopError::max_execution_time()
        } else {
            NativeCopError::Client(error)
        }
    })?;
    let mut topology: Vec<_> = regions
        .iter()
        .map(|region| {
            let mut topology = region_topology(region);
            // Go `RegionCache.BuildBatchTask`: a request batches the tasks
            // whose leader is known and would not keep them waiting.
            topology.store_batch_eligible = metadata.store_batch_size > 0
                && region.leader.as_ref().is_some_and(|leader| {
                    store.estimated_wait(leader.store_id).as_nanos()
                        <= u128::try_from(metadata.store_busy_threshold_ns).unwrap_or(0)
                });
            topology
        })
        .collect();
    if opt.skip_buckets {
        let owned = owned_ranges(ranges).into();
        validate_skip_buckets_coverage(&owned, &regions);
        for region in &mut topology {
            region.bucket_keys.clear();
        }
    }
    let mut tasks = build_region_tasks_for_ranges(metadata, &topology, ranges, hints, shared)
        .ok_or_else(|| "the located regions do not cover the request's ranges".to_owned())?;
    if opt.ignore_tikv_client_read_timeout || opt.skip_buckets {
        for task in tasks.iter_mut() {
            if opt.ignore_tikv_client_read_timeout {
                task.tikv_client_read_timeout_ms = 0;
                for child in &mut task.batch_task_list {
                    child.tikv_client_read_timeout_ms = 0;
                }
            }
            if opt.skip_buckets {
                task.skip_buckets = true;
                task.exceeds_bound_retry = opt.exceeds_bound_retry;
                let index = regions.iter().position(|region| region.region.id == task.region_id);
                if let Some(index) = index {
                    let region = &regions[index].region;
                    task.build_location = Some(Box::new((region.start_key.clone(), region.end_key.clone())));
                    log_out_of_bound_location(
                        store,
                        kv_context,
                        (index, regions.len()),
                        &regions[index],
                        &task.ranges,
                    );
                }
            }
        }
    }
    Ok(tasks)
}

impl<S: NativeCopStore + ?Sized> NativeCopShared<S> {
    /// Go `buildCopTasks` for what is left of a task: without task channels
    /// of its own, whose two slots a worker of its own would need.
    fn rebuild_tasks(
        &self,
        metadata: &KvRequestMetadata,
        ranges: &[impl Borrow<KeyRange> + Sync],
        opt: BuildCopTaskOpt,
    ) -> Result<Vec<RegionTaskEnvelope>, NativeCopError> {
        let mut tasks = build_cop_tasks(
            self.store.as_ref(),
            metadata,
            &self.kv_context,
            &self.call,
            ranges,
            None,
            None,
            opt,
        )?;
        if self.metadata.keep_order {
            for task in &mut tasks {
                task.response_channel_capacity = 2;
            }
        }
        Ok(tasks)
    }

    fn backoff_region_miss(&self, backoffer: &CopBackoffer, reason: String) -> Result<(), NativeCopError> {
        Ok(self.store.backoff_region_miss(backoffer, reason)?)
    }

    /// Go `copIteratorWorker.checkRespOOM`: a fetched response is charged
    /// while it waits for the reader. One the statement's quota refuses ends
    /// the task with that error, as Go's recovered `Consume` panic does.
    fn check_resp_oom(&self, mut consumed: i64) -> Result<i64, NativeCopError> {
        if let Some(tracker) = &self.metadata.mem_tracker {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockConsumeAndAssert")
                .is_some_and(|val| val.bool())
            {
                consumed = MOCK_RESPONSE_SIZE_FOR_TEST;
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/ConsumeRandomPanic");
            if let Err(stop) = tracker.consume(consumed) {
                let error = NativeCopError::Killed(stop);
                super::cop_iterator::log_worker_panic(error.to_string());
                return Err(error);
            }
        }
        Ok(consumed)
    }

    /// Go `ReplicaReadType`, `StaleRead`, `BusyThresholdMs` and the store
    /// selector options of `handleTaskOnce`'s request.
    fn replica_read(&self, task: &RegionTaskEnvelope) -> ReplicaReadConfig {
        let metadata = &self.metadata;
        // A task that met a lock reads the leader, stale read or not
        // (`DisableStaleReadMeetLock`).
        let (read_type, stale_read) = if task.meet_lock_fallback {
            (ReplicaReadType::Leader, false)
        } else if metadata.is_staleness {
            (ReplicaReadType::Mixed, true)
        } else {
            (tidb_kv::map_replica_read_type(metadata.replica_read.raw()).into(), false)
        };
        ReplicaReadConfig {
            read_type,
            stale_read,
            labels: metadata
                .match_store_labels
                .iter()
                .map(|label| tikv_client::proto::metapb::StoreLabel {
                    key: label.key.clone(),
                    value: label.value.clone(),
                })
                .collect(),
            busy_threshold_ms: task.store_busy_threshold_ms as u32,
            ..ReplicaReadConfig::default()
        }
    }
}

impl<S: NativeCopStore + ?Sized> NativeCopResponse<S> {
    /// Go `handleTaskOnce`: sends the task and handles what it answers.
    pub(super) fn handle_task_once(
        &mut self,
        backoffer: &CopBackoffer,
        mut task: RegionTaskEnvelope,
    ) -> Result<CopTaskResult, NativeCopError> {
        let shared = Arc::clone(&self.shared);
        let metadata = &shared.metadata;
        // The worker runs the task with `distsql.Select`'s ctx, whichever
        // thread it is on: the store calls below report their client spans
        // under that span (or the backoffer's ctx) and bring back execution
        // details.
        let _ctx = shared
            .trace_parent
            .clone()
            .map(|span| tidb_tracing::with_thread_span(Some(span)));
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/handleTaskOnceError")
            .is_some_and(|value| value.bool())
        {
            return Err(NativeCopError::Other("mock handleTaskOnce error".to_owned()));
        }
        if task.paging || metadata.paging.size_bytes > 0 {
            task.paging_task_idx = shared.paging_task_idx.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        }
        // All concurrent tasks get the full remaining budget; the cumulative
        // check in `Next` enforces the global limit. A budget used up exactly
        // is not exceeded, since the rest of the range may hold no keys; such
        // a task is sent with a budget of 1, as 0 means unlimited.
        let mut max_keys_read = 0;
        if metadata.max_keys_read > 0 {
            let scanned = metadata
                .max_keys_read_counter
                .as_ref()
                .map_or(0, |counter| counter.load(Ordering::Relaxed));
            if scanned > metadata.max_keys_read {
                return Err(NativeCopError::MaxKeysRead);
            }
            max_keys_read = (metadata.max_keys_read - scanned).max(1);
        }
        let mut request = CoprocessorRequestEnvelope::from_metadata_with_ranges(metadata, task.ranges.clone())
            .with_paging_size(task.paging_size)
            .with_max_keys_read(max_keys_read)
            .with_batch_tasks(task.batch_task_list.iter().map(RegionTaskEnvelope::to_proto).collect());
        let lookup = shared.cache.as_ref().and_then(|cache| {
            cache.prepare_request(
                &mut request,
                CoprCacheRequestContext {
                    is_unary_cop: true,
                    cacheable: metadata.cacheable,
                    region_id: task.region_id,
                    start_ts: metadata.start_ts,
                },
            )
        });
        let mut context = build_tikv_unary_context(&task, metadata, shared.cluster_id);
        // Go `CoprReqTimeout`, or the task's `tikvClientReadTimeout`.
        let mut timeout = if task.tikv_client_read_timeout_ms > 0 {
            Duration::from_millis(task.tikv_client_read_timeout_ms)
        } else {
            shared.timeout
        };
        // TiKV runs a serial store batch as one unit under the top task's
        // deadline, which the client derives from this timeout. Multiply it by
        // the number of tasks in the RPC so each task keeps the budget a
        // standalone request gets; otherwise a batch can spend the whole
        // deadline queued behind its siblings.
        let children = task.batch_task_list.len();
        if metadata.execute_batch_tasks_serially && children > 0 {
            timeout = timeout.saturating_mul(u32::try_from(children + 1).unwrap_or(u32::MAX));
        }
        if let Some(millis) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/sleepCoprRequest") {
            tidb_goruntime::proc::sleep(Duration::from_millis(millis.int().max(0) as u64));
        }
        if let Some(checker) = &metadata.runaway_checker {
            checker.before_cop_request(&mut context).map_err(NativeCopError::Terror)?;
        }
        // Go `ClientHelper.SendReqCtx` stamps both lock sets on every send.
        shared
            .snapshot_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stamp(&mut context);
        let mut lock_hints = RequestLockHints {
            resolved: context.resolved_locks.clone(),
            committed: context.committed_locks.clone(),
            backed_off_for_ignored_lock_hint: false,
        };
        let limiter = self.request_attempt_limiter(&request, &context);
        if shared.collect_execution_info && self.kv_client_stats.is_none() {
            self.kv_client_stats = Some(Arc::new(tikv_client::RegionRequestRuntimeStats::new()));
        }
        let options = tikv_client::SendReqOptions {
            stats: self.kv_client_stats.clone(),
            // The byte budget is the only switch for pre-charge. Row-count
            // paging alone must not send a hint, so `tidb_paging_size_bytes =
            // 0` disables pre-charge. With a byte budget, the hint is sent
            // even when row-count paging is off.
            predicted_read_bytes: if metadata.paging.size_bytes == 0 { 0 } else { shared.ema.predict() },
            limiter: limiter.clone().map(|limiter| limiter as Arc<dyn tikv_client::RequestAttemptLimiter>),
            // Go `getEndPointType(task.storeType)`.
            endpoint_type: match metadata.store_type {
                tidb_kv::StoreType::TiFlash => tikv_client::EndpointType::TiFlash,
                _ => tikv_client::EndpointType::TiKv,
            },
            replica_read: shared.replica_read(&task),
            input_request_source: true,
            first_read_type: task.first_read_type,
            read_timestamp_validator: None,
            txn_scope: metadata.txn_scope.clone().into(),
        };
        let started = Instant::now();
        let sent = shared.store.send(
            backoffer,
            &request,
            context,
            region_of(&task),
            timeout.min(tidb_kv::rpc::time_until_deadline(&shared.call)),
            &shared.kv_context,
            options,
        );
        if let Some(limiter) = limiter {
            self.limiter_wait.merge(limiter.waited());
        }
        // The sender answers a region error of its own, having reached no
        // store, where Go's answers a fake response.
        let (sent_result, rpc_addr) = match sent.result {
            Err(tikv_client::Error::RegionError(error)) => (
                Ok(CoprocessorResponse {
                    region_error: Some(error),
                    ..CoprocessorResponse::default()
                }),
                None,
            ),
            result => (result, sent.store_addr),
        };
        let mut response = match self.check_send_result(backoffer, sent_result) {
            Ok(response) => response,
            Err(error) => {
                self.collect_unconsumed_cop_runtime_stats(backoffer, rpc_addr.as_ref());
                return Err(error);
            }
        };
        // The task names the store of its last send.
        task.store_addr = rpc_addr.clone().unwrap_or_default();
        let cost = started.elapsed();
        if cost > MIN_LOG_COP_TASK_TIME {
            tidb_logutil::bg_logger().info(
                &time_cop_task_text(
                    cost,
                    metadata.start_ts,
                    &task,
                    self.kv_client_stats.as_deref(),
                    backoffer,
                    &response,
                ),
                &[],
            );
        }
        tidb_metrics::distsql::DISTSQL_COPR_RESP_SIZE
            .with_label_values(&[task.store_addr.as_str()])
            .observe((response.data.len() / 1024) as f64);
        // For next-gen, the storage may return a paging range even if paging
        // is not enabled: a coprocessor has a `max_resp_size` that bounds the
        // response.
        let paging = metadata.paging.enabled || response.range.is_some();
        let mut result = self.handle_cop_response(
            backoffer,
            &mut lock_hints,
            rpc_addr.as_ref(),
            &mut response,
            lookup.as_ref(),
            &mut task,
            cost,
            paging,
        )?;
        if !sent.read_type.is_empty() {
            for remain in &mut result.remains {
                remain.first_read_type = sent.read_type;
            }
        }
        Ok(result)
    }

    /// Go `setRequestAttemptLimiter`: only TiKV's requests are limited. A
    /// request with no limiter passes its failpoint here.
    fn request_attempt_limiter(
        &self,
        request: &CoprocessorRequestEnvelope,
        context: &tidb_proto::KvrpcContext,
    ) -> Option<Arc<CopRequestAttemptLimiter>> {
        let shared = &self.shared;
        let metadata = &shared.metadata;
        let observed = (tidb_failpoint::eval(ON_BEFORE_SEND_REQ_CTX).is_some()
            || tidb_failpoint::eval(ON_BEFORE_ACQUIRE_COPR_REQUEST_LIMITER).is_some())
        .then(|| {
            let mut req = request.to_proto();
            req.context = Some(context.clone());
            req
        });
        if metadata.store_type == tidb_kv::StoreType::TiKv
            && (metadata.query_cop_store_limiter.is_some() || metadata.copr_request_limiter.is_some())
        {
            return Some(Arc::new(CopRequestAttemptLimiter::new(
                Arc::clone(metadata),
                shared.call.clone(),
                observed,
            )));
        }
        if let Some(mut request) = observed {
            tidb_failpoint::inject_call(ON_BEFORE_SEND_REQ_CTX, &mut request);
        }
        None
    }

    /// Go `handleTaskOnce`'s `derr.ToTiDBErr(err)` and the runaway checker's
    /// `CheckThresholds(nil, 0, err)`.
    fn check_send_result(
        &self,
        backoffer: &CopBackoffer,
        sent: Result<CoprocessorResponse, tikv_client::Error>,
    ) -> Result<CoprocessorResponse, NativeCopError> {
        let sent = sent.map_err(|error| {
            // Go `context.Cause(bo.GetCtx()) == ErrMaxExecTimeExceeded`: the
            // backoffer's `MaxExecutionTime` scope passed its deadline.
            let timed_out = backoffer.try_lock().is_ok_and(|backoffer| {
                matches!(
                    backoffer.cancellation().err(),
                    Some(tikv_client::Error::ContextDeadlineExceeded)
                )
            });
            if timed_out {
                NativeCopError::max_execution_time()
            } else {
                NativeCopError::Client(error)
            }
        });
        if let Some(checker) = &self.shared.metadata.runaway_checker {
            let text = sent.as_ref().err().map(ToString::to_string);
            if let Some(runaway) = checker.check_thresholds(None, 0, text.as_deref()) {
                return Err(NativeCopError::Terror(runaway));
            }
        }
        sent
    }

    /// Go `handleCopPagingResult` over `handleCopResponse`: a page's response
    /// leaves the rest of its task's ranges, its next page one step larger.
    #[allow(clippy::too_many_arguments)]
    fn handle_cop_response(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        response: &mut CoprocessorResponse,
        lookup: Option<&CoprCacheLookup>,
        task: &mut RegionTaskEnvelope,
        cost: Duration,
        paging: bool,
    ) -> Result<CopTaskResult, NativeCopError> {
        let paging_size = task.paging_size;
        let mut result =
            self.handle_one_response(backoffer, lock_hints, rpc_addr, response, lookup, task, cost)?;
        if !paging {
            return Ok(result);
        }
        if !result.remains.is_empty() {
            // If there is region error or lock error, keep the paging size and
            // retry.
            for remain in &mut result.remains {
                remain.paging_size = paging_size;
            }
            return Ok(result);
        }
        // Only paging requests need to calculate the next ranges. The final
        // page has no remaining range; skipping it keeps the EMA slightly
        // conservative. A storage engine without the paging protocol has
        // returned all the region's data.
        let Some(range) = &response.range else {
            return Ok(result);
        };
        let shared = &self.shared;
        let read_bytes = paging_response_read_bytes(Some(response), shared.generation);
        if read_bytes > 0 {
            shared.ema.observe(read_bytes, observation_time());
        }
        task.ranges = calculate_paging_remain(&task.ranges, Some(range), shared.metadata.desc);
        if !task.ranges.is_empty() {
            task.paging_size = tidb_paging::grow_paging_size(paging_size, shared.metadata.paging.max_size);
            result.remains = vec![std::mem::take(task)];
        }
        Ok(result)
    }

    /// Go `handleCopResponse`: a response's region error, lock or other
    /// error, or its data.
    #[allow(clippy::too_many_arguments)]
    fn handle_one_response(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        response: &mut CoprocessorResponse,
        lookup: Option<&CoprCacheLookup>,
        task: &mut RegionTaskEnvelope,
        cost: Duration,
    ) -> Result<CopTaskResult, NativeCopError> {
        let shared = Arc::clone(&self.shared);
        let metadata = &shared.metadata;
        if task.buckets_version < response.latest_buckets_version {
            shared.store.update_buckets_if_needed(
                region_of(task),
                task.buckets_version,
                response.latest_buckets_version,
            );
        }
        if let Some(region_error) = &response.region_error {
            check_region_error_dump_trigger(&shared.kv_context);
            shared.backoff_region_miss(
                backoffer,
                format!("{}, error:{}", task_text(metadata, task), region_error_text(region_error)),
            )?;
            if can_rebuild_whole_store_batch(metadata, rpc_addr, response, task) {
                return self.rebuild_store_batch_after_region_cache_miss(task);
            }
            let ranges: Vec<_> = task.ranges.iter().collect();
            let remains = shared.rebuild_tasks(
                metadata,
                &ranges,
                BuildCopTaskOpt {
                    ignore_tikv_client_read_timeout: true,
                    ..BuildCopTaskOpt::default()
                },
            )?;
            return self.handle_batch_remains_on_err(backoffer, lock_hints, rpc_addr, remains, response, task);
        }
        if let Some(lock) = &response.locked {
            self.handle_lock_err(backoffer, lock_hints, lock, task)?;
            task.meet_lock_fallback = true;
            let children = std::mem::take(&mut task.batch_task_list);
            let remain = std::mem::take(task);
            task.batch_task_list = children;
            return self.handle_batch_remains_on_err(
                backoffer,
                lock_hints,
                rpc_addr,
                vec![remain],
                response,
                task,
            );
        }
        if !response.other_error.is_empty() {
            return self.handle_cop_other_error(backoffer, lock_hints, rpc_addr, response, task);
        }
        let mut keys_read = processed_keys_of(response.exec_details_v2.as_deref());
        // When the request is using paging API, the `Range` is not nil.
        let start_key_len = match &response.range {
            Some(range) => range.start.len(),
            None => task.ranges.get(0).map_or(0, |range| range.start_key.len()),
        };
        let mut detail = self.handle_collect_execution_info(
            backoffer,
            rpc_addr,
            response.exec_details_v2.as_deref(),
            response.exec_details.as_ref(),
        )?;
        if let Some(detail) = &mut detail {
            detail.resp_time = cost;
        }
        self.handle_cop_cache(task, response, lookup, detail.as_deref_mut(), &mut keys_read)?;
        let charge =
            shared.check_resp_oom(cop_response_mem_size(response, start_key_len, detail.is_some()))?;
        let data = std::mem::take(&mut response.data);
        let children = std::mem::take(&mut task.batch_task_list);
        let batched = self.handle_batch_cop_response(backoffer, lock_hints, rpc_addr, response, children);
        let (batch_responses, remains) = match batched {
            Ok(batched) => batched,
            Err(error) => {
                shared.release_charge(charge);
                return Err(error);
            }
        };
        Ok(CopTaskResult {
            response: Some(CopResponse {
                data,
                detail,
                keys_read,
                charge,
            }),
            batch_responses,
            remains,
        })
    }

    /// Go `handleCopOtherError`.
    #[cold]
    fn handle_cop_other_error(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        response: &mut CoprocessorResponse,
        task: &mut RegionTaskEnvelope,
    ) -> Result<CopTaskResult, NativeCopError> {
        let shared = Arc::clone(&self.shared);
        let metadata = &shared.metadata;
        let other_error = std::mem::take(&mut response.other_error);
        // This can happen when bucket metadata is stale and causes TiDB to
        // send ranges outside the region boundary. Invalidate cache and retry.
        if other_error.contains("Request range exceeds bound") {
            let fields = build_exceeds_bound_diag_fields(
                shared.store.as_ref(),
                metadata,
                &shared.kv_context,
                task,
                rpc_addr.is_some(),
                &other_error,
                response.latest_buckets_version,
            );
            let retry = task.exceeds_bound_retry;
            let place = task_text(metadata, task);
            let region = region_of(task);
            // If this task was already built without bucket splitting and
            // still got this error, the problem isn't stale bucket metadata:
            // bounded self-healing retries first, then fail.
            let reason = if task.skip_buckets {
                tidb_logutil::bg_logger()
                    .error("Request range exceeds bound persists after bucket-less retry", &fields);
                if retry >= MAX_EXCEEDS_BOUND_RETRIES {
                    return Err(NativeCopError::Other(format!(
                        "request range exceeds bound persists after bucket-less retry and exceeded retry budget, \
                         {place}, retry:{retry}/{MAX_EXCEEDS_BOUND_RETRIES}, error:{other_error}"
                    )));
                }
                tidb_logutil::bg_logger().warn(
                    "Retrying persists-after-skipBuckets request range exceeds bound",
                    &[
                        uint("connID", metadata.connection_id),
                        tidb_log::Field::string("connAlias", metadata.connection_alias.clone()),
                        uint("txnStartTS", metadata.start_ts),
                        uint("regionID", region.0),
                        uint("regionVer", region.2),
                        uint("regionConfVer", region.1),
                        int("retry", retry as usize + 1),
                        int("maxRetry", MAX_EXCEEDS_BOUND_RETRIES as usize),
                    ],
                );
                format!(
                    "Request range exceeds bound persists after bucket-less retry: {place}, \
                     retry:{}/{MAX_EXCEEDS_BOUND_RETRIES}, error:{other_error}",
                    retry + 1
                )
            } else {
                // Log enough context here even if the retry succeeds, so the
                // root cause can still be diagnosed in production.
                tidb_logutil::bg_logger().warn(
                    "Request range exceeds bound - invalidating cache and retrying without buckets",
                    &fields,
                );
                format!("Request range exceeds bound: {place}, error:{other_error}")
            };
            shared.store.invalidate_region(region);
            shared.backoff_region_miss(backoffer, reason)?;
            let ranges: Vec<_> = task.ranges.iter().collect();
            let remains = shared.rebuild_tasks(
                metadata,
                &ranges,
                BuildCopTaskOpt {
                    ignore_tikv_client_read_timeout: true,
                    skip_buckets: true,
                    exceeds_bound_retry: retry + 1,
                },
            )?;
            return self.handle_batch_remains_on_err(backoffer, lock_hints, rpc_addr, remains, response, task);
        }
        let region = region_of(task);
        let mut fields = vec![
            uint("connID", metadata.connection_id),
            tidb_log::Field::string("connAlias", metadata.connection_alias.clone()),
            uint("txnStartTS", metadata.start_ts),
            uint("regionID", region.0),
            uint("regionVer", region.2),
            uint("regionConfVer", region.1),
            uint("bucketsVer", task.buckets_version),
            uint("latestBucketsVer", response.latest_buckets_version),
            int("rangeNums", task.ranges.len()),
            tidb_log::Field::string("storeAddr", task.store_addr.as_str()),
            tidb_log::Field::string("error", other_error.clone()),
        ];
        if !task.ranges.is_empty() {
            let (start, end) = first_start_and_last_end(task);
            fields.extend([key_field("firstRangeStartKey", start), key_field("lastRangeEndKey", end)]);
        }
        tidb_logutil::bg_logger().warn("other error", &fields);
        Err(other_error_of(other_error))
    }

    /// Go `handleBatchRemainsOnErr`: the parent's error says nothing about
    /// its batched children, which are served or remain on their own.
    fn handle_batch_remains_on_err(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        mut remains: Vec<RegionTaskEnvelope>,
        response: &mut CoprocessorResponse,
        task: &mut RegionTaskEnvelope,
    ) -> Result<CopTaskResult, NativeCopError> {
        let children = std::mem::take(&mut task.batch_task_list);
        let (batch_responses, remain_children) =
            self.handle_batch_cop_response(backoffer, lock_hints, rpc_addr, response, children)?;
        remains.extend(remain_children);
        Ok(CopTaskResult {
            response: None,
            batch_responses,
            remains,
        })
    }

    /// Go `rebuildStoreBatchAfterRegionCacheMiss`: must only run when no task
    /// was dispatched; otherwise rebuilding every range can duplicate
    /// successful work.
    #[cold]
    fn rebuild_store_batch_after_region_cache_miss(
        &mut self,
        task: &RegionTaskEnvelope,
    ) -> Result<CopTaskResult, NativeCopError> {
        let mut ranges: Vec<KeyRange> = task
            .ranges
            .iter()
            .chain(task.batch_task_list.iter().flat_map(|child| child.ranges.iter()))
            .cloned()
            .collect();
        ranges.sort_by(compare_range_order);
        // `BuildCopIterator` cleared the shared request's batch size so
        // ordinary retries stay flat. Restore it on a copy; changing the
        // shared request would enable batching for unrelated retries.
        let mut metadata = (*self.shared.metadata).clone();
        metadata.store_batch_size = isize::try_from(task.batch_task_list.len()).unwrap_or(isize::MAX);
        let remains = self.shared.rebuild_tasks(
            &metadata,
            &ranges,
            BuildCopTaskOpt {
                ignore_tikv_client_read_timeout: true,
                ..BuildCopTaskOpt::default()
            },
        )?;
        Ok(CopTaskResult {
            remains,
            ..CopTaskResult::default()
        })
    }

    /// Go `handleBatchCopResponse`: the batched children's responses, and the
    /// children that run as tasks of their own.
    fn handle_batch_cop_response(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        response: &mut CoprocessorResponse,
        children: Vec<RegionTaskEnvelope>,
    ) -> Result<(Vec<CopResponse>, Vec<RegionTaskEnvelope>), NativeCopError> {
        if children.is_empty() {
            return Ok(Default::default());
        }
        let mut served = Vec::with_capacity(response.batch_responses.len());
        let result = self.serve_batch(backoffer, lock_hints, rpc_addr, response, children, &mut served);
        match result {
            Ok(remains) => Ok((served, remains)),
            Err(error) => {
                self.shared.release_charge(served.iter().map(|response| response.charge).sum());
                Err(error)
            }
        }
    }

    fn serve_batch(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        rpc_addr: Option<&StoreAddr>,
        response: &mut CoprocessorResponse,
        children: Vec<RegionTaskEnvelope>,
        served: &mut Vec<CopResponse>,
    ) -> Result<Vec<RegionTaskEnvelope>, NativeCopError> {
        let shared = Arc::clone(&self.shared);
        let metadata = &shared.metadata;
        let batched = children.len();
        // A failed input task can be rebuilt into multiple retry tasks. Count
        // the original fallback once.
        let mut fallback = 0;
        let mut remains = Vec::new();
        // The builder numbers tasks upwards, so the children are in the order
        // of their ids.
        let ids: Vec<u64> = children.iter().map(|child| child.task_id).collect();
        let mut children: Vec<_> = children.into_iter().map(Some).collect();
        let responses = std::mem::take(&mut response.batch_responses);
        let any_response = !responses.is_empty();
        for mut answer in responses {
            let Some(mut task) = ids
                .binary_search(&answer.task_id)
                .ok()
                .and_then(|index| children[index].take())
            else {
                return Err(NativeCopError::Other(format!("task id {} not found", answer.task_id)));
            };
            if answer.data_merged_into_response {
                // A merge acknowledgement has no child payload: its data is in
                // the main response. Retain the child's execution details
                // without emitting an empty response to the reader.
                let detail = self.handle_collect_execution_info(
                    backoffer,
                    rpc_addr,
                    answer.exec_details_v2.as_deref(),
                    None,
                )?;
                shared.append_unconsumed_stats(detail);
                continue;
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/batchCopRegionError").is_some() {
                answer.region_error = Some(Default::default());
            }
            if let Some(region_error) = answer.region_error {
                check_region_error_dump_trigger(&self.shared.kv_context);
                remains.extend(self.handle_batch_cop_region_error(backoffer, &task, region_error)?);
                fallback += 1;
                continue;
            }
            if let Some(lock) = &answer.locked {
                self.handle_lock_err(backoffer, lock_hints, lock, &task)?;
                task.meet_lock_fallback = true;
                fallback += 1;
                remains.push(task);
                continue;
            }
            if !answer.other_error.is_empty() {
                return Err(self.handle_batch_cop_other_error(&task, answer.other_error));
            }
            let detail = self.handle_collect_execution_info(
                backoffer,
                rpc_addr,
                answer.exec_details_v2.as_deref(),
                None,
            )?;
            let keys_read = processed_keys_of(answer.exec_details_v2.as_deref());
            // The child's response is its data and execution details, with no
            // start key.
            let mut child = CoprocessorResponse {
                data: answer.data,
                exec_details_v2: answer.exec_details_v2,
                ..CoprocessorResponse::default()
            };
            let charge = shared.check_resp_oom(cop_response_mem_size(&child, 0, detail.is_some()))?;
            served.push(CopResponse {
                data: std::mem::take(&mut child.data),
                detail,
                keys_read,
                charge,
            });
        }
        for task in children.into_iter().flatten() {
            // When the error is generated by the client or a load-based server
            // busy, the response is empty by design, skip the log for this
            // case.
            if any_response {
                let region = region_of(&task);
                let (start, end) = first_start_and_last_end(&task);
                tidb_logutil::bg_logger().error(
                    "response of batched task missing",
                    &[
                        uint("id", task.task_id),
                        uint("txnStartTS", metadata.start_ts),
                        uint("regionID", region.0),
                        uint("regionVer", region.2),
                        uint("regionConfVer", region.1),
                        uint("bucketsVer", task.buckets_version),
                        int("rangeNums", task.ranges.len()),
                        key_field("firstRangeStartKey", start),
                        key_field("lastRangeEndKey", end),
                        tidb_log::Field::string("storeAddr", task.store_addr.as_str()),
                    ],
                );
            }
            fallback += 1;
            remains.push(task);
        }
        let store_is_busy = response
            .region_error
            .as_ref()
            .and_then(|error| error.server_is_busy.as_ref())
            .is_some_and(|busy| busy.estimated_wait_ms > 0);
        if store_is_busy && !remains.is_empty() {
            if any_response {
                return Err(NativeCopError::Other(
                    "store batched coprocessor with server is busy error shouldn't contain responses".to_owned(),
                ));
            }
            // Go `rebuildBatchTasksForFollowerFallback`: the children go on
            // alone, without the busy threshold.
            for (index, task) in remains.iter_mut().enumerate() {
                task.store_busy_threshold_ms = 0;
                task.task_id = index as u64 + 1;
            }
            return Ok(remains);
        }
        shared.store_batched_num.fetch_add((batched - fallback) as u64, Ordering::Relaxed);
        shared.store_batched_fallback_num.fetch_add(fallback as u64, Ordering::Relaxed);
        Ok(remains)
    }

    /// Go `handleBatchCopRegionError`.
    #[cold]
    fn handle_batch_cop_region_error(
        &mut self,
        backoffer: &CopBackoffer,
        task: &RegionTaskEnvelope,
        mut region_error: Box<tidb_proto::errorpb::Error>,
    ) -> Result<Vec<RegionTaskEnvelope>, NativeCopError> {
        let shared = &self.shared;
        let reason = format!(
            "{}, error:{}",
            task_text(&shared.metadata, task),
            region_error_text(&region_error)
        );
        if let Some(mismatch) = region_error.bucket_version_not_match.take() {
            tidb_logutil::bg_logger().debug(
                "tikv reports `BucketVersionNotMatch` for batched cop task",
                &[
                    uint("latest bucket version", mismatch.version),
                    uint("request bucket version", task.buckets_version),
                    uint("regionID", task.region_id),
                ],
            );
            shared
                .store
                .on_bucket_version_not_match(region_of(task), mismatch.version, mismatch.keys);
        }
        shared.backoff_region_miss(backoffer, reason)?;
        let ranges: Vec<_> = task.ranges.iter().collect();
        shared.rebuild_tasks(
            &shared.metadata,
            &ranges,
            BuildCopTaskOpt {
                ignore_tikv_client_read_timeout: true,
                skip_buckets: task.skip_buckets,
                exceeds_bound_retry: task.exceeds_bound_retry,
            },
        )
    }

    /// Go `handleBatchCopOtherError`.
    #[cold]
    fn handle_batch_cop_other_error(&self, task: &RegionTaskEnvelope, other_error: String) -> NativeCopError {
        let region = region_of(task);
        let (start, end) = first_start_and_last_end(task);
        tidb_logutil::bg_logger().warn(
            "other error",
            &[
                uint("txnStartTS", self.shared.metadata.start_ts),
                uint("regionID", region.0),
                uint("regionVer", region.2),
                uint("regionConfVer", region.1),
                uint("bucketsVer", task.buckets_version),
                int("rangeNums", task.ranges.len()),
                key_field("firstRangeStartKey", start),
                key_field("lastRangeEndKey", end),
                tidb_log::Field::string("storeAddr", task.store_addr.as_str()),
                tidb_log::Field::string("error", format!("other error: {other_error}")),
            ],
        );
        other_error_of(other_error)
    }

    /// Go `handleLockErr`: resolve the lock, remember what was resolved for
    /// this snapshot's later sends, and back off while its owner is alive.
    fn handle_lock_err(
        &mut self,
        backoffer: &CopBackoffer,
        lock_hints: &mut RequestLockHints,
        lock: &KvrpcLockInfo,
        task: &RegionTaskEnvelope,
    ) -> Result<(), NativeCopError> {
        let shared = &self.shared;
        // Be care that we didn't redact the SQL statement because the log is
        // DEBUG level.
        if let Some(callback) = &shared.event_callback {
            callback(tidb_trxevents::wrap_cop_meet_lock(Some(Arc::new(
                tidb_trxevents::CopMeetLock {
                    lock_info: Some(Arc::new(lock.clone())),
                },
            ))));
        } else if tidb_logutil::bg_logger().enabled(tidb_log::Level::Debug) {
            tidb_logutil::bg_logger().debug("coprocessor encounters lock", &[tidb_log::Field::string("lock", lock_info_text(lock))]);
        }
        let locks = if lock.shared_lock_infos.is_empty() {
            vec![lock.clone()]
        } else {
            lock.shared_lock_infos.clone()
        };
        // Cop workers share lock sets that may have changed after this RPC
        // was sent. Pass this request's hints only until the first
        // ignored-hint backoff, so children from one response cannot exhaust
        // the budget before a retry.
        let hints = if lock_hints.backed_off_for_ignored_lock_hint {
            tikv_client::txnkv::txnlock::LockHintsInRequest::default()
        } else {
            tikv_client::txnkv::txnlock::LockHintsInRequest::new(&lock_hints.resolved, &lock_hints.committed)
        };
        // A successful resolver call has backed off if any lock matched its
        // hints. Unhinted locks must leave that backoff available for later
        // children.
        let hinted = locks.iter().any(|lock| {
            hints.resolved.contains(&lock.lock_version) || hints.committed.contains(&lock.lock_version)
        });
        let context = build_tikv_unary_context(task, &shared.metadata, shared.cluster_id);
        let recovered = shared.store.resolve_lock(
            backoffer,
            &context,
            locks,
            hints,
            shared.metadata.start_ts,
            &shared.kv_context,
        )?;
        if hinted {
            lock_hints.backed_off_for_ignored_lock_hint = true;
        }
        shared
            .snapshot_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .absorb(&recovered);
        if !recovered.ttl.is_zero() {
            let max_sleep_ms = u64::try_from(recovered.ttl.as_millis()).unwrap_or(u64::MAX);
            shared
                .store
                .backoff_with_max_sleep_txn_lock_fast(backoffer, max_sleep_ms, tikv_client::error::protobuf_text(lock))?;
        }
        Ok(())
    }

    /// Go `handleCopCache`.
    fn handle_cop_cache(
        &self,
        task: &RegionTaskEnvelope,
        response: &mut CoprocessorResponse,
        lookup: Option<&CoprCacheLookup>,
        detail: Option<&mut ResponseRuntimeStats>,
        keys_read: &mut u64,
    ) -> Result<(), NativeCopError> {
        let metadata = &self.shared.metadata;
        let hit = response.is_cache_hit;
        match &self.shared.cache {
            Some(cache) => {
                cache
                    .handle_response(
                        response,
                        lookup,
                        CoprCacheResponseContext {
                            start_ts: metadata.start_ts,
                            region_id: task.region_id,
                            process_time_nanos: detail
                                .is_some()
                                .then(|| coprocessor_response_process_time_nanos(response).unwrap_or(0)),
                            paging_task_index: task.paging_task_idx,
                            paging_enabled: metadata.paging.enabled || metadata.paging.size_bytes > 0,
                        },
                    )
                    .map_err(|error| NativeCopError::Other(error.to_string()))?;
            }
            None if hit => {
                return Err(NativeCopError::Other(
                    crate::copr_cache::CoprCacheError::IllegalCacheHit.to_string(),
                ));
            }
            None => tidb_copr_metrics::record_miss(),
        }
        if hit {
            // Charge the keys the cached response read.
            *keys_read = lookup.and_then(CoprCacheLookup::value).map_or(0, |value| value.keys_read);
            if let Some(detail) = detail {
                detail.copr_cache_hit = true;
            }
        }
        Ok(())
    }

    /// Go `handleCollectExecutionInfo`: the response's runtime stats, when
    /// the read collects them, and its keys against the runaway checker's
    /// thresholds.
    fn handle_collect_execution_info(
        &mut self,
        backoffer: &CopBackoffer,
        rpc_addr: Option<&StoreAddr>,
        details_v2: Option<&ExecDetailsV2>,
        details: Option<&ExecDetails>,
    ) -> Result<Option<Box<ResponseRuntimeStats>>, NativeCopError> {
        let checker = self.shared.metadata.runaway_checker.as_ref();
        let stats = if self.shared.collect_execution_info {
            Some(self.collect_cop_runtime_stats(backoffer, rpc_addr, details_v2, details))
        } else if checker.is_some_and(|checker| checker.processed_keys().is_some()) {
            None
        } else {
            // Go: "Preserve the legacy read path when execution statistics
            // are off."
            return Ok(None);
        };
        if let Some(checker) = &self.shared.metadata.runaway_checker {
            // Charge each response once, even when execution statistics are
            // disabled.
            let keys = match (details_v2, details) {
                (Some(details), _) => {
                    details.scan_detail_v2.as_ref().map_or(0, |scan| scan.processed_versions as i64)
                }
                (None, Some(details)) => details
                    .scan_detail
                    .as_ref()
                    .and_then(|scan| scan.write.as_ref())
                    .map_or(0, |write| write.processed),
                (None, None) => 0,
            };
            let ru_details = self.shared.kv_context.ru_details.as_deref();
            if let Some(runaway) = checker.check_thresholds(ru_details, keys, None) {
                return Err(NativeCopError::Terror(runaway));
            }
        }
        Ok(stats)
    }

    /// Go `collectCopRuntimeStats`.
    fn collect_cop_runtime_stats(
        &mut self,
        backoffer: &CopBackoffer,
        rpc_addr: Option<&StoreAddr>,
        details_v2: Option<&ExecDetailsV2>,
        details: Option<&ExecDetails>,
    ) -> Box<ResponseRuntimeStats> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/disable-collect-execution")
            .is_some_and(|val| val.bool())
        {
            panic!("shouldn't reachable");
        }
        let mut scan = tikv_client::util::ScanDetail::default();
        let mut stats = Box::<ResponseRuntimeStats>::default();
        self.collect_kv_client_runtime_stats(&mut stats, backoffer, rpc_addr);
        if let Some(details) = details_v2 {
            stats
                .time_detail
                .merge_from_pb(details.time_detail_v2.as_ref(), details.time_detail.as_ref());
            scan.merge_from_pb(details.scan_detail_v2.as_ref());
            if let Some(pool) = &details.read_pool_task_details {
                stats
                    .read_pool_task_details
                    .get_or_insert_with(Default::default)
                    .merge_from_pb(Some(pool));
            }
        } else if let Some(details) = details {
            stats.time_detail.merge_from_pb(None, details.time_detail.as_ref());
            if let Some(write) = details.scan_detail.as_ref().and_then(|scan| scan.write.as_ref()) {
                scan.processed_keys = write.processed;
                scan.total_keys = write.total;
            }
        }
        stats.scan_detail = Some(scan);
        stats
    }

    /// Go `collectKVClientRuntimeStats`: the RPCs and backoffs since the last
    /// response that reported them, which this one takes.
    fn collect_kv_client_runtime_stats(
        &mut self,
        stats: &mut ResponseRuntimeStats,
        backoffer: &CopBackoffer,
        rpc_addr: Option<&StoreAddr>,
    ) {
        if let Some(address) = rpc_addr {
            stats.callee_address = address.as_str().to_owned();
        }
        let Some(req_stats) = self.kv_client_stats.take() else {
            return;
        };
        stats.request_rpc_stats_present = req_stats.rpc_type_count() > 0;
        stats.req_stats = Some(tidb_kv::RequestStatsSample(req_stats));
        let backoffer = backoffer.try_lock().expect("the task's backoffer is free between sends");
        if !backoffer.times_by_type().is_empty() {
            stats.collect_backoff(&backoffer);
        }
    }

    /// Go `collectUnconsumedCopRuntimeStats`: the RPCs of a task that ends
    /// with no response to report them.
    fn collect_unconsumed_cop_runtime_stats(&mut self, backoffer: &CopBackoffer, rpc_addr: Option<&StoreAddr>) {
        if self.kv_client_stats.is_none() {
            return;
        }
        let mut stats = Box::<ResponseRuntimeStats>::default();
        self.collect_kv_client_runtime_stats(&mut stats, backoffer, rpc_addr);
        self.shared.append_unconsumed_stats(Some(stats));
    }
}

/// Go `canRebuildWholeStoreBatch`: client-go's synthetic pre-dispatch error. A
/// reached store or any result means a child may have succeeded, so the
/// response must be reconciled task by task instead of rebuilt wholesale.
fn can_rebuild_whole_store_batch(
    metadata: &KvRequestMetadata,
    rpc_addr: Option<&StoreAddr>,
    response: &CoprocessorResponse,
    task: &RegionTaskEnvelope,
) -> bool {
    rpc_addr.is_none()
        && metadata.allow_batch_task_data_merge
        && !task.batch_task_list.is_empty()
        && tikv_client::retry::is_fake_region_error(response.region_error.as_deref())
        && response.data.is_empty()
        && response.batch_responses.is_empty()
}

/// Go's error of a TiKV "other error": one that reports a write conflict (an
/// `RCCheckTS` read meeting newer data) is `kv.ErrWriteConflict`.
fn other_error_of(other_error: String) -> NativeCopError {
    if other_error.contains("write conflict") {
        NativeCopError::WriteConflict(other_error)
    } else {
        NativeCopError::Other(format!("other error: {other_error}"))
    }
}

/// The task's first start key and last end key, empty without ranges.
fn first_start_and_last_end(task: &RegionTaskEnvelope) -> (&[u8], &[u8]) {
    match task.ranges.len() {
        0 => (&[], &[]),
        count => (
            task.ranges.ref_at(0).start_key.as_bytes(),
            task.ranges.ref_at(count - 1).end_key.as_bytes(),
        ),
    }
}

fn observation_time() -> Duration {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
}

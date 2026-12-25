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

#![allow(missing_docs)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use std::time::Duration;

use prost::Message;
use tidb_distsql::select_response::SelectResponseIter;
use tidb_distsql::select_result_stats::DistSqlStats;
use tidb_codec::encode_value_in_timezone;
use tidb_datatype::{parse_datetime, Datum, FieldType, FieldTypeCode, SessionTimeZone, TimeType};
use tidb_kv::QueryResponseError;
use tidb_kv::QueryResultSubset;
use tidb_distsql::InjectedQueryRuntime;
use tidb_distsql::KvRequestBuilder;
use tidb_copr::query_transport::QueryOperation;
use tidb_distsql::QueryResultContext;
use tidb_copr::query_transport::QueryRuntimeError;
use tidb_copr::query_transport::QueryTransport;
use tidb_copr::response_channel::ResponseChannel;
use tidb_distsql::SelectInput;
use tidb_distsql::ANALYZE_RESULT_LABEL;
use tidb_distsql::CHECKSUM_RESULT_LABEL;
use tidb_distsql::DAG_RESULT_LABEL;
use tidb_distsql::GENERAL_SQL_TYPE;
use tidb_distsql::INTERNAL_SQL_TYPE;
use tidb_distsql::INTERNAL_TXN_STATS_SOURCE;
use tidb_kv::ResponseRuntimeStats;
use tidb_kv::TransportBinding;
use tidb_kv::TransportRequest;
use tidb_context::WarningCollector;
use tidb_kv::StoreType;
use tidb_proto::tipb::SelectResponse;
use tidb_proto::{Chunk, EncodeType, KvrpcLockInfo};
use tidb_trxevents::wrap_cop_meet_lock;
use tidb_trxevents::CopMeetLock;
use tidb_trxevents::EventCallback;

fn transport_request(metadata: tidb_kv::KvRequestMetadata) -> TransportRequest {
    TransportRequest::new(
        metadata,
        std::sync::Arc::new(tidb_kv::CancelHandle::default()),
    )
}

#[derive(Default)]
struct ScriptedTransport {
    responses: VecDeque<Result<Option<ResponseChannel<prost::bytes::Bytes>>, String>>,
    operations: Vec<QueryOperation>,
    request_was_bound: bool,
    request_sources: Vec<tidb_kv::RequestSource>,
}

impl ScriptedTransport {
    fn returning(response: ResponseChannel<prost::bytes::Bytes>) -> Self {
        Self {
            responses: VecDeque::from([Ok(Some(response))]),
            operations: Vec::new(),
            request_was_bound: false,
            request_sources: Vec::new(),
        }
    }
}

impl QueryTransport for ScriptedTransport {
    type Response = ResponseChannel<prost::bytes::Bytes>;

    fn send(
        &mut self,
        request: &TransportRequest,
        operation: QueryOperation,
    ) -> Result<Option<Self::Response>, String> {
        self.operations.push(operation);
        self.request_was_bound = request.is_bound();
        self.request_sources
            .push(request.metadata().request_source.clone());
        self.responses
            .pop_front()
            .expect("one scripted result per send")
    }
}

struct TrackingResponse {
    subsets: VecDeque<QueryResultSubset>,
    closed: Arc<AtomicBool>,
    limiter_wait: tidb_kv::LimiterWaitStats,
}

impl tidb_kv::Response for TrackingResponse {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        Ok(self.subsets.pop_front())
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        self.closed.store(true, Ordering::SeqCst);
        self.subsets.clear();
        Ok(())
    }

    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        self.limiter_wait
    }
}


struct TrackingTransport(Option<TrackingResponse>);

impl QueryTransport for TrackingTransport {
    type Response = TrackingResponse;

    fn send(
        &mut self,
        _request: &TransportRequest,
        _operation: QueryOperation,
    ) -> Result<Option<Self::Response>, String> {
        Ok(self.0.take())
    }
}

fn response_with(data: impl IntoIterator<Item = Vec<u8>>) -> ResponseChannel<prost::bytes::Bytes> {
    let mut source = ResponseChannel::new();
    for subset in data {
        source.push_result(subset.into()).unwrap();
    }
    source.finish().unwrap();
    source
}

fn empty_response() -> ResponseChannel<prost::bytes::Bytes> {
    response_with(std::iter::empty())
}

fn field_types(count: usize) -> Vec<FieldType> {
    (0..count)
        .map(|_| FieldType::new(FieldTypeCode::Long))
        .collect()
}

fn request(store_type: StoreType) -> TransportRequest {
    let mut builder = KvRequestBuilder::new();
    builder.set_store_type(store_type);
    transport_request(builder.build().expect("built request"))
}

fn input() -> SelectInput {
    SelectInput {
        store_type: StoreType::TiKv,
        row_len: 2,
        mem_tracker_bound: true,
        paging_enabled: false,
        paging_size_bytes: 4096,
        dist_sql_concurrency: 15,
        ..SelectInput::default()
    }
}

#[test]
fn select_sends_the_built_request_and_returns_the_transport_iterator() {
    // pkg/distsql/distsql_test.go:42 TestSelectNormal
    // pkg/distsql/distsql_test.go:61 TestSelectMemTracker
    // pkg/distsql/distsql_test.go:73 TestSelectNormalChunkSize
    let mut builder = KvRequestBuilder::new();
    builder
        .set_store_type(StoreType::TiFlash)
        .set_paging(true)
        .set_concurrency(7);
    let request = transport_request(builder.build().expect("built request"));
    let mut runtime = InjectedQueryRuntime::new(ScriptedTransport::returning(empty_response()));
    let result = runtime
        .select(
            &request,
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
        )
        .expect("select response");
    let mut iter = result.into_select_iter(Vec::new()).with_dist_sql_stats(Some(dist_sql_stats()));
    assert!(iter.next_row().unwrap().is_none());
    let transport = runtime.into_transport();
    assert!(transport.request_was_bound);
    assert_eq!(transport.operations[0], QueryOperation::Select);
    let metadata = iter.result_metadata().expect("select metadata");
    assert_eq!(metadata.label, DAG_RESULT_LABEL);
    assert_eq!(metadata.sql_type, Some(GENERAL_SQL_TYPE));
    assert_eq!(metadata.store_type, StoreType::TiFlash);
    assert_eq!(metadata.row_len, 2);
    assert!(metadata.mem_tracker_bound);
    assert!(metadata.paging);
    assert_eq!(metadata.dist_sql_concurrency, 7);
}

#[test]
fn select_result_context_carries_the_statement_zone_into_default_decode() {
    let zone = SessionTimeZone::Fixed {
        name: "+08:00".into(),
        offset_secs: 8 * 60 * 60,
    };
    let mut timestamp = parse_datetime("2026-08-12 14:30:00", &zone, true, false)
        .unwrap()
        .time;
    timestamp.set_kind(TimeType::Timestamp);
    let response = SelectResponse {
        encode_type: Some(EncodeType::TypeDefault as i32),
        chunks: vec![Chunk {
            rows_data: Some(
                encode_value_in_timezone(&zone, &[Datum::new_time(timestamp)])
                    .unwrap()
                    .into(),
            ),
            rows_meta: Vec::new(),
        }],
        ..SelectResponse::default()
    };
    let mut runtime = InjectedQueryRuntime::new(ScriptedTransport::returning(response_with([
        response.encode_to_vec(),
    ])));
    let result = runtime
        .select(
            &request(StoreType::TiKv),
            input(),
            QueryResultContext::new(
                vec![FieldType::new(FieldTypeCode::Timestamp)],
                WarningCollector::new(),
            )
            .with_time_zone(zone),
        )
        .unwrap();
    let mut iter = result.into_select_iter(Vec::new());

    assert_eq!(
        iter.next_row().unwrap().unwrap().row,
        vec![Datum::new_time(timestamp)]
    );
    assert!(iter.next_row().unwrap().is_none());
}

#[test]
fn select_with_runtime_stats_keeps_plan_identity_on_the_live_iterator() {
    // pkg/distsql/distsql_test.go:82 TestSelectWithRuntimeStats
    // pkg/distsql/distsql_test.go:106 TestSelectResultRuntimeStats
    let beyond_i32 = (i32::MAX as isize) + 1;
    let request = request(StoreType::TiKv);
    let mut source = ResponseChannel::new();
    source
        .push_result_with_runtime(
            prost::bytes::Bytes::new(),
            Box::new(ResponseRuntimeStats {
                callee_address: "tikv-1".to_owned(),
                request_rpc_stats_present: false,
                backoff_sleep_ns: vec![("regionMiss".to_owned(), 9)],
                ..ResponseRuntimeStats::default()
            }),
        )
        .unwrap();
    source.finish().unwrap();
    let mut runtime = InjectedQueryRuntime::new(ScriptedTransport::returning(source));
    let result = runtime
        .select_with_runtime_stats(
            &request,
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
            vec![1, 2, beyond_i32],
            beyond_i32,
        )
        .expect("runtime-stat response");
    let mut iter = result.into_select_iter(Vec::new()).with_dist_sql_stats(Some(dist_sql_stats()));
    assert!(iter.next_row().unwrap().is_none());
    let transport = runtime.into_transport();
    assert_eq!(transport.operations[0], QueryOperation::SelectWithRuntimeStats);
    let metadata = iter.result_metadata().expect("runtime-stats metadata");
    assert_eq!(*metadata.cop_plan_ids, [1, 2, beyond_i32]);
    assert_eq!(metadata.root_plan_id, Some(beyond_i32));
    assert_eq!(iter.runtime_stats().unwrap().backoff_sleep()["regionMiss"], Duration::from_nanos(9));
}

#[test]
fn analyze_overrides_request_source_at_the_send_boundary() {
    // pkg/distsql/distsql_test.go:154 TestAnalyze
    let request = request(StoreType::TiKv);
    let first = vec![0xff, 0x00, 0x7f];
    let second = vec![0x01, 0x02];
    let mut runtime = InjectedQueryRuntime::new(ScriptedTransport::returning(response_with([
        first.clone(),
        second.clone(),
    ])));
    let mut result = runtime.analyze(&request, true, None, 0).expect("analyze response");
    let metadata = result.result_metadata().clone();
    assert_eq!(result.next_raw().unwrap(), Some(first));
    assert_eq!(result.next_raw().unwrap(), Some(second));
    assert_eq!(result.next_raw().unwrap(), None);
    result.close().unwrap();
    assert!(result.is_closed());
    let transport = runtime.into_transport();
    assert_eq!(transport.operations[0], QueryOperation::Analyze);
    assert_eq!(metadata.label, ANALYZE_RESULT_LABEL);
    assert_eq!(metadata.sql_type, Some(INTERNAL_SQL_TYPE));
    // The analyze request source overrides the request's own on the wire.
    let source = &transport.request_sources[0];
    assert!(source.internal);
    assert_eq!(source.source_type, INTERNAL_TXN_STATS_SOURCE);
}

#[test]
fn checksum_preserves_general_result_metadata() {
    // pkg/distsql/distsql_test.go:179 TestChecksum
    let request = request(StoreType::TiFlash);
    let raw = vec![0x08, 0x10, 0x18];
    let mut runtime =
        InjectedQueryRuntime::new(ScriptedTransport::returning(response_with([raw.clone()])));
    let mut result = runtime.checksum(&request).expect("checksum response");
    let metadata = result.result_metadata().clone();
    assert_eq!(result.next_raw().unwrap(), Some(raw));
    assert_eq!(result.next_raw().unwrap(), None);
    let transport = runtime.into_transport();
    assert_eq!(transport.operations[0], QueryOperation::Checksum);
    assert_eq!(metadata.label, CHECKSUM_RESULT_LABEL);
    assert_eq!(metadata.sql_type, Some(GENERAL_SQL_TYPE));
    assert_eq!(metadata.store_type, StoreType::TiFlash);
    // No override: the request goes out under its own source.
    assert_eq!(transport.request_sources[0], request.metadata().request_source);
}

#[test]
fn query_result_has_one_close_owner() {
    let closed = Arc::new(AtomicBool::new(false));
    let response = TrackingResponse {
        subsets: VecDeque::from([QueryResultSubset {
            data: vec![1, 2, 3].into(),
            runtime: None,
        }]),
        closed: Arc::clone(&closed),
        limiter_wait: tidb_kv::LimiterWaitStats::default(),
    };
    let mut runtime = InjectedQueryRuntime::new(TrackingTransport(Some(response)));
    let mut result = runtime
        .checksum(&request(StoreType::TiKv))
        .expect("raw checksum response");
    assert_eq!(result.next_raw().unwrap(), Some(vec![1, 2, 3]));
    assert!(!closed.load(Ordering::SeqCst));
    result.close().unwrap();
    assert!(closed.load(Ordering::SeqCst));
    assert!(result.is_closed());
    assert_eq!(result.next_raw().unwrap(), None);
}

#[test]
fn select_client_options_deliver_typed_transaction_events() {
    struct EventTransport {
        callback: Option<EventCallback>,
        response: Option<ResponseChannel<prost::bytes::Bytes>>,
    }

    impl QueryTransport for EventTransport {
        type Response = ResponseChannel<prost::bytes::Bytes>;

        fn set_event_callback(&mut self, callback: Option<EventCallback>) {
            self.callback = callback;
        }

        fn send(
            &mut self,
            _request: &TransportRequest,
            _operation: QueryOperation,
        ) -> Result<Option<Self::Response>, String> {
            self.callback.as_ref().expect("send event callback")(wrap_cop_meet_lock(Some(
                Arc::new(CopMeetLock {
                    lock_info: Some(Arc::new(KvrpcLockInfo {
                        key: b"locked".to_vec(),
                        ..KvrpcLockInfo::default()
                    })),
                }),
            )));
            Ok(self.response.take())
        }
    }

    let observed = Arc::new(Mutex::new(Vec::new()));
    let callback_observation = Arc::clone(&observed);
    let callback: EventCallback = Arc::new(move |event| {
        callback_observation
            .lock()
            .expect("lock callback observation")
            .push(
                event
                    .get_cop_meet_lock()
                    .and_then(|event| event.lock_info.as_ref())
                    .expect("lock event")
                    .key
                    .clone(),
            );
    });
    let mut runtime = InjectedQueryRuntime::new(EventTransport {
        callback: None,
        response: Some(empty_response()),
    });
    let result = runtime
        .select(
            &request(StoreType::TiKv),
            input(),
            QueryResultContext::new(field_types(1), WarningCollector::new())
                .with_event_callback(callback),
        )
        .expect("select with event callback");
    drop(result);
    let transport = runtime.into_transport();
    assert!(
        transport.callback.is_none(),
        "send-scoped callback must be cleared"
    );
    assert_eq!(
        observed
            .lock()
            .expect("lock callback observation")
            .as_slice(),
        [b"locked".to_vec()]
    );
}

#[test]
fn raw_then_select_conversion_consumes_each_subset_once() {
    let closed = Arc::new(AtomicBool::new(false));
    let response = TrackingResponse {
        subsets: VecDeque::from([
            QueryResultSubset {
                data: vec![0xff, 0x00].into(),
                runtime: None,
            },
            QueryResultSubset {
                data: Vec::new().into(),
                runtime: None,
            },
        ]),
        closed: Arc::clone(&closed),
        limiter_wait: tidb_kv::LimiterWaitStats::default(),
    };
    let mut runtime = InjectedQueryRuntime::new(TrackingTransport(Some(response)));
    let mut result = runtime
        .select(
            &request(StoreType::TiKv),
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
        )
        .expect("raw select response");

    assert_eq!(result.next_raw().unwrap(), Some(vec![0xff, 0x00]));
    let mut iter = result.into_select_iter(Vec::new());
    assert!(iter.next_row().unwrap().is_none());
    iter.close().unwrap();
    assert!(closed.load(Ordering::SeqCst));
}

/// Go `mockResponse`: a response that answers `subset`, then fails or ends,
/// and knows its limiter waits and unconsumed statistics once closed.
#[derive(Default)]
struct MockResponse {
    subsets: VecDeque<QueryResultSubset>,
    failed: Option<Box<ResponseRuntimeStats>>,
    err: Option<QueryResponseError>,
    unconsumed: Vec<Box<ResponseRuntimeStats>>,
    limiter_wait: tidb_kv::LimiterWaitStats,
    cop_info: Option<tidb_kv::CopInfo>,
    close_calls: Arc<std::sync::atomic::AtomicUsize>,
    close_err: Option<QueryResponseError>,
}

impl MockResponse {
    fn closed(&self) -> bool {
        self.close_calls.load(Ordering::SeqCst) > 0
    }
}

impl tidb_kv::Response for MockResponse {
    fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
        match self.subsets.pop_front() {
            Some(subset) => Ok(Some(subset)),
            None => self.err.take().map_or(Ok(None), Err),
        }
    }

    fn close(&mut self) -> Result<(), QueryResponseError> {
        self.close_calls.fetch_add(1, Ordering::SeqCst);
        self.close_err.take().map_or(Ok(()), Err)
    }

    fn limiter_wait_stats(&self) -> tidb_kv::LimiterWaitStats {
        assert!(self.closed(), "the limiter waits are read after Close");
        self.limiter_wait
    }

    fn cop_info(&self) -> Option<tidb_kv::CopInfo> {
        self.cop_info
    }

    fn take_failed_response_stats(&mut self) -> Option<Box<ResponseRuntimeStats>> {
        self.failed.take()
    }

    fn collect_unconsumed_cop_runtime_stats(&mut self) -> Vec<Box<ResponseRuntimeStats>> {
        assert!(self.closed(), "the unconsumed stats are collected after Close");
        std::mem::take(&mut self.unconsumed)
    }
}

/// Go `DistSQLContext` with a `RuntimeStatsColl` and `ExecDetails`.
fn dist_sql_stats() -> Arc<DistSqlStats> {
    Arc::new(DistSqlStats {
        exec_details: Some(Arc::default()),
        ..DistSqlStats::new(Arc::new(tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None)))
    })
}

fn select_over(response: MockResponse, dctx: &Arc<DistSqlStats>, plan: isize, root: isize) -> SelectResponseIter {
    SelectResponseIter::from_query_response(
        Box::new(response),
        field_types(1),
        Vec::new(),
        SessionTimeZone::utc(),
        WarningCollector::new(),
        tidb_distsql::select_with_runtime_stats(input(), vec![plan], root),
    )
    .with_dist_sql_stats(Some(Arc::clone(dctx)))
}

fn cop_stats(callee: &str, scan_detail: tikv_client::util::ScanDetail) -> Box<ResponseRuntimeStats> {
    Box::new(ResponseRuntimeStats {
        callee_address: callee.to_owned(),
        scan_detail: Some(scan_detail),
        ..ResponseRuntimeStats::default()
    })
}

fn root_stats(dctx: &DistSqlStats, plan_id: i64) -> String {
    dctx.runtime_stats_coll.root_group_runtime_info(plan_id).unwrap_or_default()
}

// pkg/distsql/select_result_test.go TestUpdateCopRuntimeStats "close collects
// limiter wait stats once".
#[test]
fn close_collects_limiter_wait_stats_once() {
    let one = tidb_proto::ExecutorExecutionSummary {
        time_processed_ns: Some(1),
        num_produced_rows: Some(1),
        num_iterations: Some(1),
        ..Default::default()
    };
    let close_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut late = cop_stats("late-callee", Default::default());
    late.backoff_sleep_ns = vec![("RegionMiss".to_owned(), 1_000_000)];
    late.resp_time = Duration::from_secs(9);
    let mut consumed = cop_stats("callee", Default::default());
    consumed.resp_time = Duration::from_micros(749);
    let response = MockResponse {
        subsets: VecDeque::from([QueryResultSubset {
            data: SelectResponse { execution_summaries: vec![one], ..Default::default() }.encode_to_vec().into(),
            runtime: Some(consumed),
        }]),
        unconsumed: vec![late],
        limiter_wait: tidb_kv::LimiterWaitStats { total_ns: 5_000_000, max_ns: 3_000_000 },
        cop_info: Some(tidb_kv::CopInfo {
            concurrency: 1,
            build_task_elapsed: Duration::from_nanos(3_540),
            ..tidb_kv::CopInfo::default()
        }),
        close_calls: Arc::clone(&close_calls),
        close_err: Some(QueryResponseError::Source("close failed".to_owned())),
        ..MockResponse::default()
    };
    let dctx = dist_sql_stats();
    let mut iter = select_over(response, &dctx, 1234, 1234);
    // A stream read to its end still closes its response, once.
    assert!(iter.next_row().unwrap().is_none());
    for _ in 0..2 {
        assert_eq!(iter.close().unwrap_err().to_string(), "close failed");
        let text = root_stats(&dctx, 1234);
        assert!(text.starts_with("cop_task: {num: 2, max: 749µs, min: 0s"), "{text}");
        assert!(text.contains("backoff{RegionMiss: 1ms}"), "{text}");
        assert!(text.contains(
            "build_task_duration: 3.54µs, limiter_wait:{total:5ms, max:3ms}, max_distsql_concurrency: 1}"
        ), "{text}");
    }
    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
    let details = dctx.exec_details.as_ref().unwrap().exec_details();
    assert_eq!(details.request_count, 2);
    assert_eq!(dctx.runtime_stats_coll.get_cop_rows_snapshot(1234).expected_summaries, 1);
}

// pkg/distsql/select_result_test.go
// TestCloseCollectsUnconsumedStatsAfterResponseClose.
#[test]
fn close_collects_unconsumed_stats_after_response_close() {
    let dctx = dist_sql_stats();
    let response = MockResponse {
        unconsumed: vec![cop_stats("callee", scan_detail(2, 2, 20, 0))],
        ..MockResponse::default()
    };
    let mut iter = select_over(response, &dctx, 1235, 1234);
    iter.close().unwrap();
    let coll = &dctx.runtime_stats_coll;
    assert!(root_stats(&dctx, 1234).starts_with("cop_task: {num: 1"));
    let snapshot = coll.get_cop_rows_snapshot(1235);
    assert_eq!((snapshot.expected_summaries, snapshot.observed_summaries), (0, 0));
    assert!(!snapshot.complete());
    assert_eq!(coll.get_cop_scan_detail(1235).unwrap().processed_keys_size, 20);
    // Request scans belong to the cop root, not the reader.
    assert!(coll.get_cop_scan_detail(1234).is_none());
    iter.close().unwrap();
    // Close must collect scans only once.
    assert_eq!(coll.get_cop_scan_detail(1235).unwrap().processed_keys_size, 20);

    // "close without runtime stats"
    let close_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let response = MockResponse {
        limiter_wait: tidb_kv::LimiterWaitStats { total_ns: 1, max_ns: 1 },
        close_calls: Arc::clone(&close_calls),
        ..MockResponse::default()
    };
    select_over(response, &dctx, 1, 2).with_dist_sql_stats(None).close().unwrap();
    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
}

// Go `selectResult.fetchRespWithIntermediateResults`: a response beside
// `Next`'s error (ErrMaxKeysReadExceeded) reaches the statement's details and
// no operator; an error response reaches both, expecting no summaries.
#[test]
fn failed_responses_keep_their_stats() {
    let dctx = dist_sql_stats();
    let refused = QueryResponseError::Sql { code: 8274, message: "keys read".to_owned() };
    let mut iter = select_over(
        MockResponse {
            failed: Some(cop_stats("callee", scan_detail(4, 2, 6, 0))),
            err: Some(refused),
            ..MockResponse::default()
        },
        &dctx,
        1235,
        1234,
    );
    assert!(iter.next_row().unwrap_err().to_string().ends_with("keys read"));
    let details = dctx.exec_details.as_ref().unwrap().exec_details();
    assert_eq!(details.request_count, 1);
    assert_eq!(details.cop_exec_details.scan_detail.unwrap().processed_keys, 2);
    assert!(details.cop_time > Duration::ZERO);
    assert!(dctx.runtime_stats_coll.get_cop_scan_detail(1235).is_none());
    assert_eq!(root_stats(&dctx, 1234), "");

    let dctx = dist_sql_stats();
    let response = SelectResponse {
        error: Some(tidb_proto::tipb::Error { code: Some(8274), msg: Some("keys read".to_owned()) }),
        ..Default::default()
    };
    let mut iter = select_over(
        MockResponse {
            subsets: VecDeque::from([QueryResultSubset {
                data: response.encode_to_vec().into(),
                runtime: Some(cop_stats("callee", scan_detail(4, 2, 6, 0))),
            }]),
            ..MockResponse::default()
        },
        &dctx,
        1235,
        1234,
    );
    iter.next_row().unwrap_err();
    assert_eq!(dctx.exec_details.as_ref().unwrap().exec_details().request_count, 1);
    assert_eq!(dctx.runtime_stats_coll.get_cop_scan_detail(1235).unwrap().processed_keys_size, 6);
    assert_eq!(dctx.runtime_stats_coll.get_cop_rows_snapshot(1235).expected_summaries, 0);
    assert!(root_stats(&dctx, 1234).starts_with("cop_task: {num: 1"));
}

#[test]
fn nil_transport_response_is_not_reinterpreted_as_empty_results() {
    let request = request(StoreType::TiKv);
    let transport = ScriptedTransport {
        responses: VecDeque::from([Ok(None)]),
        operations: Vec::new(),
        request_was_bound: false,
        request_sources: Vec::new(),
    };
    let mut runtime = InjectedQueryRuntime::new(transport);
    assert!(matches!(
        runtime.select(
            &request,
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
        ),
        Err(QueryRuntimeError::NilResponse)
    ));
}

#[test]
fn already_bound_request_never_reaches_a_second_transport() {
    let mut builder = KvRequestBuilder::new();
    let request = transport_request(builder.build().unwrap())
        .bind(TransportBinding::new())
        .unwrap();
    let mut runtime = InjectedQueryRuntime::new(ScriptedTransport::default());
    assert!(matches!(
        runtime.select(
            &request,
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
        ),
        Err(QueryRuntimeError::Request(_))
    ));
    assert!(runtime.into_transport().operations.is_empty());
}

#[test]
fn transport_error_remains_the_first_error() {
    let request = request(StoreType::TiKv);
    let transport = ScriptedTransport {
        responses: VecDeque::from([Err("region request failed".to_owned())]),
        operations: Vec::new(),
        request_was_bound: false,
        request_sources: Vec::new(),
    };
    let mut runtime = InjectedQueryRuntime::new(transport);
    assert!(matches!(
        runtime.select(
            &request,
            input(),
            QueryResultContext::new(field_types(2), WarningCollector::new()),
        ),
        Err(QueryRuntimeError::Transport(message)) if message == "region request failed"
    ));
}

#[test]
fn registered_storage_error_survives_row_and_chunk_decoding() {
    struct Failure(Arc<AtomicBool>);
    impl tidb_kv::Response for Failure {
        fn next(&mut self) -> Result<Option<QueryResultSubset>, QueryResponseError> {
            Err(QueryResponseError::Sql {
                code: 9004,
                message: "[tikv:9004]Resolve lock timeout".to_owned(),
            })
        }

        fn close(&mut self) -> Result<(), QueryResponseError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    for chunk in [false, true] {
        let closed = Arc::new(AtomicBool::new(false));
        let mut iter = tidb_distsql::select_response::SelectResponseIter::from_query_response(
            Box::new(Failure(Arc::clone(&closed))),
            field_types(1),
            Vec::new(),
            SessionTimeZone::utc(),
            WarningCollector::new(),
            tidb_distsql::select_result_metadata(input()),
        );
        let error = if chunk {
            iter.next_chunk_with_required_rows(1).unwrap_err()
        } else {
            iter.next_row().unwrap_err()
        };
        assert_eq!(
            error,
            tidb_copr::response_channel::ResponseChannelError::Sql {
                code: 9004,
                message: "[tikv:9004]Resolve lock timeout".to_owned(),
            }
        );
        iter.close().unwrap();
        assert!(closed.load(Ordering::SeqCst));
    }
}

const ANALYZE_PLAN_ID: i64 = 7;

/// One `distsql.Analyze` request over `dctx`, read until it ends or fails,
/// then closed twice (Go's `closeOnce`).
fn analyze_response(dctx: &Arc<DistSqlStats>, response: MockResponse) -> Vec<Result<Vec<u8>, QueryResponseError>> {
    struct Transport(Option<MockResponse>);
    impl QueryTransport for Transport {
        type Response = MockResponse;
        fn send(&mut self, _: &TransportRequest, _: QueryOperation) -> Result<Option<MockResponse>, String> {
            Ok(self.0.take())
        }
    }
    let mut runtime = InjectedQueryRuntime::new(Transport(Some(response)));
    let mut result = runtime
        .analyze(&request(StoreType::TiKv), true, Some(Arc::clone(dctx)), ANALYZE_PLAN_ID)
        .expect("analyze response");
    let mut read = Vec::new();
    while let Some(data) = result.next_raw().transpose() {
        read.push(data);
    }
    result.close().unwrap();
    result.close().unwrap();
    read
}

/// [`analyze_response`] of a single response with `scan_detail`.
fn analyze_raw_response(dctx: &Arc<DistSqlStats>, scan_detail: tikv_client::util::ScanDetail) {
    let mut runtime = cop_stats("", scan_detail);
    runtime.resp_time = Duration::from_millis(7);
    let response = MockResponse {
        subsets: VecDeque::from([QueryResultSubset {
            data: b"analyze payload!".to_vec().into(),
            runtime: Some(runtime),
        }]),
        ..MockResponse::default()
    };
    assert_eq!(analyze_response(dctx, response), [Ok(b"analyze payload!".to_vec())]);
}

fn scan_detail(total_keys: i64, processed_keys: i64, processed_keys_size: i64, total_keys_size: i64) -> tikv_client::util::ScanDetail {
    tikv_client::util::ScanDetail { total_keys, processed_keys, processed_keys_size, total_keys_size, ..Default::default() }
}

// pkg/distsql/distsql_test.go TestAnalyze's raw-response statistics.
#[test]
fn analyze_records_raw_cop_stats_and_scan_bytes() {
    let dctx = dist_sql_stats();
    analyze_raw_response(&dctx, scan_detail(17, 13, 19, 0));
    assert!(dctx.runtime_stats_coll.exists_cop_stats(ANALYZE_PLAN_ID));
    let scan_bytes = dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID).expect("scan bytes");
    assert!((scan_bytes - 19.0 / 13.0 * 17.0).abs() < 1e-9, "{scan_bytes}");
    let details = dctx.exec_details.as_ref().unwrap().exec_details();
    assert_eq!((details.request_count, details.cop_time), (1, Duration::ZERO));
    let scan = details.cop_exec_details.scan_detail.unwrap();
    assert_eq!((scan.processed_keys, scan.total_keys, scan.processed_keys_size), (13, 17, 19));
    let text = root_stats(&dctx, ANALYZE_PLAN_ID);
    assert!(text.starts_with("cop_task: {num: 1, max: 7ms"), "{text}");

    // "uses backend scan bytes"
    for detail in [scan_detail(10, 2, 6, 123), scan_detail(10, 0, 0, 123)] {
        let dctx = dist_sql_stats();
        analyze_raw_response(&dctx, detail);
        assert_eq!(dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID), Some(123.0));
    }

    // "sums estimates before independent requests are flattened"
    let dctx = dist_sql_stats();
    analyze_raw_response(&dctx, scan_detail(10, 1, 100, 0));
    analyze_raw_response(&dctx, scan_detail(9, 9, 9, 0));
    let scan_bytes = dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID).expect("scan bytes");
    assert!((scan_bytes - 1009.0).abs() < 1e-9, "{scan_bytes}");

    // "subset details survive a response error"
    let dctx = dist_sql_stats();
    let mut failed = cop_stats("", scan_detail(4, 2, 6, 0));
    failed.resp_time = Duration::from_millis(11);
    let error = QueryResponseError::Source("response error".to_owned());
    let response = MockResponse { failed: Some(failed), err: Some(error.clone()), ..MockResponse::default() };
    assert_eq!(analyze_response(&dctx, response), [Err(error)]);
    let details = dctx.exec_details.as_ref().unwrap().exec_details();
    assert_eq!((details.request_count, details.cop_time), (1, Duration::ZERO));
    assert!(root_stats(&dctx, ANALYZE_PLAN_ID).starts_with("cop_task: {num: 1, max: 11ms"));
    assert_eq!(dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID), Some(12.0));

    // "close collects unconsumed details"
    let dctx = dist_sql_stats();
    let response =
        MockResponse { unconsumed: vec![cop_stats("", scan_detail(5, 3, 12, 0))], ..MockResponse::default() };
    assert_eq!(analyze_response(&dctx, response), []);
    assert_eq!(dctx.exec_details.as_ref().unwrap().exec_details().request_count, 1);
    assert_eq!(dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID), Some(20.0));
}

// TestAnalyze "collection disabled does not record details".
#[test]
fn analyze_records_nothing_without_execution_info() {
    let set_collect = |on: bool| {
        tidb_config::config_tree::config::update_global(|config| {
            config.instance.enable_collect_execution_info = tidb_config::config_tree::marshal::AtomicBool::new(on);
        });
    };
    set_collect(false);
    let dctx = dist_sql_stats();
    analyze_raw_response(&dctx, scan_detail(3, 1, 2, 0));
    set_collect(true);
    assert!(!dctx.runtime_stats_coll.exists_cop_stats(ANALYZE_PLAN_ID));
    assert_eq!(dctx.runtime_stats_coll.get_analyze_scan_bytes(ANALYZE_PLAN_ID), None);
}

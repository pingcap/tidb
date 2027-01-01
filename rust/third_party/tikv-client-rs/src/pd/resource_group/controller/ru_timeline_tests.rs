// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `ru_timeline_test.go`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt as _;
use prost::Message as _;

use super::config::{default_ru_config, DEFAULT_AVG_BATCH_PROPORTION};
use crate::async_util::Cancellation;
use crate::context::Context;
use super::global_controller::{
    new_resource_group_controller, SelectType, DEFAULT_RESOURCE_GROUP_NAME,
};
use super::group_controller::GroupCostController;
use super::limiter::{NotifyMsg, TokenBucketReconfigureArgs};
use super::ru_timeline::{trim_ru_timelines, unix_now, OpenSecond, RuTimeline, RU_TIMELINE_REQUEST_BUDGET};
use super::test_support::{
    create_test_group_cost_controller, eventually, new_mock_resource_group_provider, ru_group,
};
use super::testutil::{TestRequestInfo, TestResponseInfo};
use crate::proto::resource_manager::{
    token_bucket_request, Consumption, RequestUnitItem, RequestUnitType, RuConsumptionBucket,
    RuConsumptionBySecond, TokenBucketRequest, TokenBucketsRequest,
};
use crate::request::NULL_KEYSPACE_ID;

const START: i64 = 1_800_000_000;
const DAY: i64 = 86400;

/// A timeline with one recording thread, whose clock the test sets.
struct Clocked {
    timeline: RuTimeline,
    open: OpenSecond,
}

impl Clocked {
    fn new(now: i64) -> Self {
        Self { timeline: RuTimeline::new(now), open: OpenSecond::default() }
    }

    fn record(&mut self, second: i64, rru: f64, wru: f64) {
        self.timeline.record_at(&mut self.open, second, rru, wru);
    }

    /// Go `snapshotLocked`.
    fn snapshot(&mut self, end: i64) -> RuConsumptionBySecond {
        self.record(end, 0.0, 0.0);
        self.timeline.snapshot_until(end).0
    }

    fn ack(&self, end: i64) {
        self.timeline.ack(end, self.timeline.generation());
    }
}

fn bucket(rru: f64, wru: f64, offset: u32) -> RuConsumptionBucket {
    RuConsumptionBucket { rru, wru, offset }
}

fn seconds(start: i64, end: i64, buckets: Vec<RuConsumptionBucket>) -> RuConsumptionBySecond {
    RuConsumptionBySecond { start_unix_sec: start, buckets, end_unix_sec: end }
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimeline() {
    let mut tl = Clocked::new(START);
    tl.record(START, 10.0, 20.0);
    tl.record(START + 1, -3.0, 5.0);
    let both = vec![bucket(10.0, 20.0, 0), bucket(-3.0, 5.0, 1)];
    assert_eq!(tl.snapshot(START + 2), seconds(START, START + 2, both.clone()));
    // Snapshots are sparse: idle seconds are implicit zeros.
    assert_eq!(tl.snapshot(START + 3), seconds(START, START + 3, both));

    // Only the retained window is replayed, and only non-zero seconds are
    // listed; the end still advances over the idle ones.
    tl.record(START + 91, 7.0, 8.0);
    assert_eq!(tl.snapshot(START + 93), seconds(START + 3, START + 93, vec![bucket(7.0, 8.0, 88)]));
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineIdleWatermark() {
    let mut tl = Clocked::new(START);
    // No record at all: the watermark still advances, so an idle group keeps
    // publishing zeros instead of letting its series disappear.
    assert_eq!(tl.snapshot(START + 5), seconds(START, START + 5, vec![]));
    tl.ack(START + 5);
    assert_eq!(tl.snapshot(START + 7), seconds(START + 5, START + 7, vec![]));
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineClockRollback() {
    let mut tl = Clocked::new(START);
    tl.record(START + 10, 1.0, 1.0);
    tl.snapshot(START + 12);
    tl.record(START + 20, 2.0, 2.0);
    // The clock rolls back below the latest observed second: nothing is
    // reported until it passes that second again.
    assert_eq!(tl.snapshot(START + 15), seconds(START + 15, START + 15, vec![]));
    assert_eq!(tl.snapshot(START + 22), seconds(START + 21, START + 22, vec![]));
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineLargeClockRollback() {
    let mut tl = Clocked::new(START);
    // The clock jumps a day ahead and a report is sent from there.
    tl.record(START + DAY, 1.0, 0.0);
    let jumped = tl.snapshot(START + DAY + 1);
    // After the clock is corrected, the timeline starts over instead of
    // waiting a day, and the late acknowledgement of the jumped report does
    // not skip the new seconds.
    let generation = tl.timeline.generation();
    tl.record(START + 10, 2.0, 0.0);
    tl.timeline.ack(jumped.end_unix_sec, generation);
    assert_eq!(tl.snapshot(START + 12), seconds(START + 10, START + 12, vec![bucket(2.0, 0.0, 0)]));

    // A snapshot can start the timeline over too, and returns the new
    // generation.
    let generation = tl.timeline.generation();
    tl.timeline.set_last(unix_now() + DAY);
    let end = tl.timeline.advance();
    assert_eq!(tl.timeline.snapshot_until(end).1, generation + 1);
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineAck() {
    let mut tl = Clocked::new(START);
    tl.record(START, 1.0, 2.0);
    let sent = tl.snapshot(START + 2);
    // An unacknowledged report is resent from the same second.
    assert_eq!(tl.snapshot(START + 3).start_unix_sec, START);

    tl.ack(sent.end_unix_sec);
    assert_eq!(tl.snapshot(START + 4), seconds(START + 2, START + 4, vec![]));
    // A stale acknowledgement never rewinds the timeline.
    tl.ack(START + 1);
    assert_eq!(tl.snapshot(START + 4).start_unix_sec, START + 2);
    // After a clock rollback within the retained seconds, acknowledged seconds
    // are not reported again, and reporting resumes after the latest second
    // observed before the rollback.
    let sent = tl.snapshot(START + 600);
    tl.ack(sent.end_unix_sec);
    assert_eq!(tl.snapshot(START + 540), seconds(START + 540, START + 540, vec![]));
    assert!(tl.snapshot(START + 580).buckets.is_empty());
    assert_eq!(tl.snapshot(START + 603), seconds(START + 601, START + 603, vec![]));
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineConcurrentRecording() {
    // Concurrent recording across second boundaries is never mistaken for a
    // clock rollback, and every recorded unit is reported exactly once.
    let timeline = RuTimeline::new(unix_now());
    let parts: Vec<_> = (0..8).map(|_| std::sync::Mutex::new(OpenSecond::default())).collect();
    let recorded = AtomicU64::new(0);
    let until = unix_now() + 2;
    let mut reported = 0.0;
    let mut drain = || {
        let end = timeline.advance();
        for part in &parts {
            timeline.close(&mut part.lock().unwrap());
        }
        let (seconds, generation) = timeline.snapshot_until(end);
        reported += seconds.buckets.iter().map(|bucket| bucket.rru).sum::<f64>();
        timeline.ack(seconds.end_unix_sec, generation);
        reported
    };
    std::thread::scope(|scope| {
        for part in &parts {
            let (timeline, recorded) = (&timeline, &recorded);
            scope.spawn(move || {
                while unix_now() < until {
                    timeline.record(&mut part.lock().unwrap(), 1.0, 0.0);
                    recorded.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        while unix_now() < until {
            drain();
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    // Until the final second is closed and every recorded RU is reported.
    let recorded = recorded.load(Ordering::Relaxed) as f64;
    let deadline = Instant::now() + Duration::from_millis(1500);
    while drain() != recorded && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(drain(), recorded);
}

fn report(name: &str, start: i64, end: i64, buckets: Vec<RuConsumptionBucket>) -> TokenBucketRequest {
    TokenBucketRequest {
        resource_group_name: name.to_owned(),
        consumption_since_last_request: Some(Consumption {
            ru_by_second: Some(seconds(start, end, buckets)),
            ..Consumption::default()
        }),
        ..TokenBucketRequest::default()
    }
}

fn batch(requests: Vec<TokenBucketRequest>) -> TokenBucketsRequest {
    TokenBucketsRequest { requests, ..TokenBucketsRequest::default() }
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestTrimRUTimelines() {
    let requests = || {
        batch(vec![
            report("a", 100, 190, (0..5).map(|i| bucket(f64::from(i) + 1.0, 0.0, i)).collect()),
            report("b", 200, 290, vec![bucket(1.0, 0.0, 0)]),
            report("idle", 300, 390, vec![]),
        ])
    };
    let trimmed = |a| {
        batch(vec![
            a,
            report("b", 200, 290, vec![bucket(1.0, 0.0, 0)]),
            report("idle", 300, 390, vec![]),
        ])
    };
    // The newest two seconds of "a" are kept, relabelled from offset 0, and
    // its start moves; "b" keeps its only second and the idle group its
    // watermark without seconds.
    let expected = trimmed(report("a", 103, 190, vec![bucket(4.0, 0.0, 0), bucket(5.0, 0.0, 1)]));
    let mut two = requests();
    trim_ru_timelines(&mut two, expected.encoded_len());
    assert_eq!(two, expected);

    // A budget for one second keeps the newest.
    let expected = trimmed(report("a", 104, 190, vec![bucket(5.0, 0.0, 0)]));
    let mut one = requests();
    trim_ru_timelines(&mut one, expected.encoded_len());
    assert_eq!(one, expected);

    // A budget that fits only the coverage fields keeps the watermark only:
    // the active groups end their interval where it ended, while the idle
    // group is unchanged and still confirms its coverage.
    let expected = batch(vec![
        report("a", 190, 190, vec![]),
        report("b", 290, 290, vec![]),
        report("idle", 300, 390, vec![]),
    ]);
    trim_ru_timelines(&mut two, expected.encoded_len());
    assert_eq!(two, expected);
}

/// `groups` requests as large as real ones, each with `count` seconds.
fn large_batch(groups: usize, count: u32) -> TokenBucketsRequest {
    let item = |value| RequestUnitItem { r#type: RequestUnitType::Ru as i32, value };
    let mut request = report(
        "0123456789abcdef0123456789abcdef",
        START,
        START + 90,
        (0..count).map(|i| bucket(1.5, 2.5, i)).collect(),
    );
    request.request = Some(token_bucket_request::Request::RuItems(token_bucket_request::RequestRu {
        request_r_u: vec![item(100.0), item(101.0), item(102.0)],
    }));
    let consumption = request.consumption_since_last_request.as_mut().unwrap();
    consumption.r_r_u = 1.5;
    consumption.w_r_u = 2.5;
    consumption.read_bytes = 1024.0;
    consumption.write_bytes = 2048.0;
    consumption.total_cpu_time_ms = 10.0;
    consumption.sql_layer_cpu_time_ms = 5.0;
    TokenBucketsRequest {
        requests: vec![request; groups],
        target_request_period_ms: 1000,
        client_unique_id: 1,
    }
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestTrimRUTimelinesWireBudget() {
    let mut full = large_batch(16000, 90);
    assert!(full.encoded_len() > 4 << 20, "the untrimmed timeline must exceed the gRPC limit");
    trim_ru_timelines(&mut full, RU_TIMELINE_REQUEST_BUDGET);
    assert!(full.encoded_len() <= RU_TIMELINE_REQUEST_BUDGET);
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestTrimRUTimelinesSingleGroupKeepsAllSeconds() {
    let mut single = batch(vec![report("g", 100, 190, (0..90).map(|i| bucket(1.0, 0.0, i)).collect())]);
    let expected = single.clone();
    trim_ru_timelines(&mut single, RU_TIMELINE_REQUEST_BUDGET);
    assert_eq!(single, expected);
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestTrimRUTimelinesDropsTimelineField() {
    let mut full = large_batch(29000, 1);
    trim_ru_timelines(&mut full, RU_TIMELINE_REQUEST_BUDGET);
    assert!(full.encoded_len() <= RU_TIMELINE_REQUEST_BUDGET);
    for request in &full.requests {
        assert_eq!(request.consumption_since_last_request.as_ref().unwrap().ru_by_second, None);
    }
}

/// Go `timelineTotals`.
fn timeline_totals(gc: &GroupCostController) -> (f64, f64) {
    gc.close_open_seconds();
    gc.ru_timeline.totals()
}

#[tokio::test]
#[allow(non_snake_case)]
async fn source_go_ru_timeline_TestRUTimelineRequestAndResponse() {
    for wait in [false, true] {
        let gc = create_test_group_cost_controller();
        gc.burstable.store(true, Ordering::SeqCst);
        let req = TestRequestInfo {
            is_write: true,
            write_bytes: 100,
            num_replicas: 1,
            store_id: 1,
            ..TestRequestInfo::default()
        };
        let admitted = gc.on_request_wait_impl(&Context::background(), &req).await.unwrap();
        assert_eq!(timeline_totals(&gc).1, admitted.0.w_r_u);
        // Failed writes refund at settlement; the full request must not be
        // added again.
        let resp = TestResponseInfo { succeed: false, ..TestResponseInfo::default() };
        if wait {
            gc.on_response_wait_impl(&Context::background(), &req, &resp).await.unwrap();
        } else {
            gc.on_response_impl(&req, &resp).unwrap();
        }
        let expected = default_ru_config().write_per_batch_base_cost * DEFAULT_AVG_BATCH_PROPORTION;
        let (_, wru) = timeline_totals(&gc);
        assert!((wru - expected).abs() < 1e-12, "{wru} {expected}");
    }
}

#[tokio::test]
#[allow(non_snake_case)]
async fn source_go_ru_timeline_TestRUTimelineFailedWait() {
    let gc = create_test_group_cost_controller();
    gc.burstable.store(false, Ordering::SeqCst);
    gc.is_throttled.store(true, Ordering::SeqCst);
    let empty = TokenBucketReconfigureArgs { new_burst: 0, ..TokenBucketReconfigureArgs::default() };
    gc.request_unit_tokens.limiter.reconfigure(Instant::now(), empty, &[]);
    let cancel = Cancellation::default();
    let ctx = Context::background().with_cancellation(cancel.clone());
    cancel.cancel();
    // A rejected request consumes nothing.
    let write = TestRequestInfo {
        is_write: true,
        write_bytes: 1 << 30,
        num_replicas: 1,
        store_id: 1,
        ..TestRequestInfo::default()
    };
    assert!(gc.on_request_wait_impl(&ctx, &write).await.is_err());
    assert_eq!(timeline_totals(&gc), (0.0, 0.0));
    // A completed response is recorded even when its token wait fails.
    let read = TestRequestInfo { store_id: 1, ..TestRequestInfo::default() };
    let resp = TestResponseInfo { read_bytes: 1 << 30, succeed: true, ..TestResponseInfo::default() };
    assert!(gc.try_on_response_wait_sync(&read, &resp).is_none());
    assert_eq!(timeline_totals(&gc), (0.0, 0.0));
    assert!(gc.on_response_wait_impl(&ctx, &read, &resp).await.is_err());
    assert!(timeline_totals(&gc).0 > 0.0);
}

#[test]
#[allow(non_snake_case)]
fn source_go_ru_timeline_TestRUTimelineUntimedConsumption() {
    let gc = create_test_group_cost_controller();
    // TiFlash aggregates count toward consumption but stay out of the timeline.
    gc.add_ru_consumption(Some(&Consumption { r_r_u: 100.0, ..Consumption::default() }));
    assert_eq!(gc.mu.consumption().r_r_u, 100.0);
    assert_eq!(timeline_totals(&gc), (0.0, 0.0));
}

#[tokio::test]
#[allow(non_snake_case)]
async fn source_go_ru_timeline_TestTombstoneDoesNotReportRUTimeline() {
    let provider = new_mock_resource_group_provider();
    let controller = new_resource_group_controller(1, provider.clone(), None, NULL_KEYSPACE_ID, vec![])
        .await
        .unwrap();
    for name in [DEFAULT_RESOURCE_GROUP_NAME, "test-group"] {
        provider.on_get_resource_group(name, Some(ru_group(name, 1000000, 0)));
        controller.try_get_resource_group_controller(name, false).await.unwrap();
    }
    controller.tombstone_group_cost_controller("test-group").await;
    let tombstone = controller.load_group_controller("test-group").unwrap();
    let default = controller.load_group_controller(DEFAULT_RESOURCE_GROUP_NAME).unwrap();

    // A tombstone requests tokens as the default group, but its RU is not
    // part of any group's peak.
    assert!(tombstone.snapshot_ru_timeline().is_none());
    let request = TestRequestInfo { is_write: true, write_bytes: 1, ..TestRequestInfo::default() };
    controller.on_request_wait("test-group", &request).await.unwrap();
    assert!(tombstone.mu.consumption().w_r_u > 0.0);
    assert_eq!(timeline_totals(&default), (0.0, 0.0));
    assert_eq!(timeline_totals(&tombstone), (0.0, 0.0));
}

#[tokio::test]
#[allow(non_snake_case)]
async fn source_go_ru_timeline_TestTokenRequestAcknowledgesRUTimeline() {
    struct Case {
        rpc_fails: bool,
        /// The timeline field is dropped, as when even the coverage metadata
        /// exceeds the RPC budget.
        trimmed: bool,
        /// The timeline starts over while the report is in flight.
        restarted: bool,
    }
    for (case, acked) in [
        (Case { rpc_fails: false, trimmed: false, restarted: false }, true),
        (Case { rpc_fails: true, trimmed: false, restarted: false }, false),
        (Case { rpc_fails: false, trimmed: true, restarted: false }, false),
        (Case { rpc_fails: false, trimmed: false, restarted: true }, false),
    ] {
        let provider = new_mock_resource_group_provider();
        let rpc_fails = case.rpc_fails;
        provider.on_acquire_token_buckets(Arc::new(move |_| {
            async move {
                if rpc_fails {
                    return Err(crate::Error::StringError("rpc failed".to_owned()));
                }
                Ok(Vec::new())
            }
            .boxed()
        }));
        let controller = new_resource_group_controller(1, provider, None, NULL_KEYSPACE_ID, vec![])
            .await
            .unwrap();
        let gc = create_test_group_cost_controller();
        let start = unix_now() - 3;
        // The timeline began three seconds ago; the group has no other handle.
        let timeline = &gc.ru_timeline;
        timeline.start_at(start);
        let mut open = OpenSecond::default();
        timeline.record_at(&mut open, start + 1, 1.0, 0.0);
        timeline.close(&mut open);
        let mut request = gc.collect_request_and_consumption(SelectType::PeriodicReport).unwrap();
        let (seconds, generation) = gc.snapshot_ru_timeline().unwrap();
        assert_eq!(seconds.start_unix_sec, start);
        assert!(seconds.end_unix_sec >= start + 3);
        assert_eq!(seconds.buckets, [bucket(1.0, 0.0, 1)]);
        request.consumption_since_last_request.as_mut().unwrap().ru_by_second =
            (!case.trimmed).then(|| seconds.clone());
        if case.restarted {
            gc.ru_timeline.start_over();
        }
        controller.send_token_bucket_requests(
            &Context::background(),
            vec![request],
            vec![(gc.clone(), generation)],
            "period_report",
            NotifyMsg::default(),
        );
        // The report is answered once its task has dropped the group.
        let answered = eventually(
            || Arc::strong_count(&gc) == 1,
            Duration::from_secs(5),
            Duration::from_millis(1),
        );
        assert!(answered.await);
        // Not acknowledged: the report is resent.
        assert_eq!(gc.ru_timeline.from(), if acked { seconds.end_unix_sec } else { start });
    }
}

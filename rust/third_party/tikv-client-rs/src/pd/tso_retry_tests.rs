// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! pd-client `tso_retry_test.go` (d5c1ba0823cb): the retry policies, on
//! paused tokio time (Go's `synctest`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use super::*;

fn status(code: tonic::Code, message: &str) -> Error {
    Error::GrpcAPI(tonic::Status::new(code, message))
}

fn stream_closed() -> Error {
    errs::ERR_CLIENT_TSO_STREAM_CLOSED
        .error()
        .with_stack()
        .into()
}

/// `(sample count, sample sum)` of `TSORetryCount`.
fn retry_histogram() -> (u64, f64) {
    let histogram = &super::super::metrics::global_metrics().tso_retry_count;
    (histogram.get_sample_count(), histogram.get_sample_sum())
}

fn require_retry_sample(before: (u64, f64), retries: usize) {
    let after = retry_histogram();
    assert_eq!(after.0 - before.0, 1);
    assert_eq!(after.1 - before.1, retries as f64);
}

fn timestamp(physical: i64, logical: i64) -> Timestamp {
    Timestamp {
        physical,
        logical,
        ..Timestamp::default()
    }
}

/// Go `TestSyncTSORetryPolicy` "intervals and attempt limit".
#[tokio::test(start_paused = true)]
async fn sync_retry_intervals_and_attempt_limit() {
    let ctx = Cancellation::default();
    let start = Instant::now();
    let offsets = Mutex::new(Vec::new());
    let result = get_ts_with_retry(&ctx, MAX_TSO_RETRY_TIMES, || {
        offsets.lock().unwrap().push(start.elapsed());
        async {
            Err(status(
                tonic::Code::FailedPrecondition,
                errs::MISMATCH_CALLEE_ID_ERR,
            ))
        }
    })
    .await;
    assert!(errs::is_callee_mismatch(Some(&result.unwrap_err())));
    let offsets = offsets.into_inner().unwrap();
    assert_eq!(offsets.len(), 20);
    assert_eq!(offsets[0], Duration::ZERO);
    for (i, offset) in offsets[1..].iter().enumerate() {
        assert_eq!(*offset, Duration::from_millis(100) * i as u32);
    }
    // GetTS also waits after the final failed attempt.
    assert_eq!(start.elapsed(), Duration::from_millis(1900));
}

/// Go `TestSyncTSORetryPolicy` "cancellation during the final backoff".
#[tokio::test(start_paused = true)]
async fn sync_retry_canceled_during_the_final_backoff() {
    let ctx = Cancellation::default();
    let canceler = ctx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        canceler.cancel();
    });
    let attempts = AtomicUsize::new(0);
    let result = get_ts_with_retry(&ctx, 2, || {
        attempts.fetch_add(1, Ordering::SeqCst);
        async { Err(stream_closed()) }
    })
    .await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(matches!(result, Err(Error::ContextCanceled)));
}

/// Go `TestAsyncTSORetryBackoff`.
#[tokio::test(start_paused = true)]
async fn async_retry_backoff() {
    let ctx = Cancellation::default();
    let intervals = Arc::new(Mutex::new(Vec::new()));
    let last_attempt = Arc::new(Mutex::new(Instant::now()));
    let before = retry_histogram();
    let result = retry_async_tso(
        &ctx,
        status(tonic::Code::Unknown, "not leader"),
        |on_dispatch| {
            let now = Instant::now();
            let mut last = last_attempt.lock().unwrap();
            intervals.lock().unwrap().push(now - *last);
            *last = now;
            on_dispatch();
            async {
                Redispatched {
                    result: Some(Err(status(tonic::Code::Unknown, "not primary"))),
                    try_again: false,
                }
            }
        },
    )
    .await;
    assert!(result.unwrap_err().to_string().contains("not primary"));
    let intervals = intervals.lock().unwrap().clone();
    assert_eq!(intervals.len(), 15);
    assert_eq!(
        intervals[..3],
        [
            Duration::from_millis(20),
            Duration::from_millis(40),
            Duration::from_millis(80)
        ]
    );
    for interval in &intervals[3..] {
        assert_eq!(*interval, Duration::from_millis(100));
    }
    // No wait after the last retry.
    assert_eq!(*last_attempt.lock().unwrap(), Instant::now());
    require_retry_sample(before, 15);
}

/// Go `TestAsyncTSORetryStopsOnOtherErrors`.
#[tokio::test(start_paused = true)]
async fn async_retry_stops_on_other_errors() {
    let ctx = Cancellation::default();
    let errors = || {
        [
            status(tonic::Code::Unknown, "unrelated server error"),
            status(
                tonic::Code::FailedPrecondition,
                errs::MISMATCH_CALLEE_ID_ERR,
            ),
            status(tonic::Code::DeadlineExceeded, "upstream timed out"),
            status(tonic::Code::Cancelled, "upstream canceled"),
        ]
    };
    for (first, later) in errors().into_iter().zip(errors()) {
        let message = first.to_string();
        let rounds = AtomicUsize::new(0);
        let result = retry_async_tso(&ctx, first, |_| {
            rounds.fetch_add(1, Ordering::SeqCst);
            async {
                Redispatched {
                    result: None,
                    try_again: false,
                }
            }
        })
        .await;
        assert_eq!(result.unwrap_err().to_string(), message);
        assert_eq!(rounds.load(Ordering::SeqCst), 0);

        let later = Mutex::new(Some(later));
        let result = retry_async_tso(&ctx, stream_closed(), |on_dispatch| {
            rounds.fetch_add(1, Ordering::SeqCst);
            on_dispatch();
            let error = later.lock().unwrap().take().unwrap();
            async move {
                Redispatched {
                    result: Some(Err(error)),
                    try_again: false,
                }
            }
        })
        .await;
        assert_eq!(result.unwrap_err().to_string(), message);
        assert_eq!(rounds.load(Ordering::SeqCst), 1);
    }
}

/// Go `TestAsyncTSORetryCancellation` "canceled during backoff".
#[tokio::test(start_paused = true)]
async fn async_retry_canceled_during_backoff() {
    let ctx = Cancellation::default();
    let canceler = ctx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        canceler.cancel();
    });
    let result = retry_async_tso(
        &ctx,
        stream_closed(),
        |_| -> std::future::Ready<Redispatched> { panic!("dispatched a retry after cancellation") },
    )
    .await;
    assert!(matches!(result, Err(Error::ContextCanceled)));
}

/// Go `TestAsyncTSORetryObservability`: a round with no TSO client keeps the
/// previous error and counts no dispatch.
#[tokio::test(start_paused = true)]
async fn async_retry_counts_only_dispatches() {
    let ctx = Cancellation::default();
    let before = retry_histogram();
    let round = AtomicUsize::new(0);
    let result = retry_async_tso(
        &ctx,
        status(tonic::Code::Unknown, "not leader"),
        |on_dispatch| {
            let outcome = match round.fetch_add(1, Ordering::SeqCst) + 1 {
                1 | 3 => Redispatched {
                    result: None,
                    try_again: true,
                },
                2 => {
                    on_dispatch();
                    Redispatched {
                        result: Some(Err(status(tonic::Code::Unknown, "not primary"))),
                        try_again: true,
                    }
                }
                _ => {
                    on_dispatch();
                    Redispatched {
                        result: Some(Ok(timestamp(100, 1))),
                        try_again: false,
                    }
                }
            };
            async move { outcome }
        },
    )
    .await
    .unwrap();
    assert_eq!((result.physical, result.logical), (100, 1));
    require_retry_sample(before, 2);
}

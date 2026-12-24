// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

// The metrics and log lines client-go's committer, pipelined flushes and
// request sender record, each checked by how far one action moves it.

use crate::stats::metric_now;

/// The metrics watched by one test, as they were when it began.
struct MetricsBefore(Vec<(&'static str, Vec<&'static str>, (f64, f64))>);

impl MetricsBefore {
    fn of(metrics: &[(&'static str, &[&'static str])]) -> Self {
        Self(
            metrics
                .iter()
                .map(|(name, labels)| (*name, labels.to_vec(), metric_now(name, labels)))
                .collect(),
        )
    }

    /// How often each metric was recorded since, and by how much its sum grew.
    fn moved(&self) -> Vec<(f64, f64)> {
        self.0
            .iter()
            .map(|(name, labels, before)| {
                let now = metric_now(name, labels);
                (now.0 - before.0, now.1 - before.1)
            })
            .collect()
    }

    fn counts(&self) -> Vec<f64> {
        self.moved().into_iter().map(|(count, _)| count).collect()
    }
}

fn pipelined_transaction(rpc: Arc<MockPdClient>, heartbeat: HeartbeatOption) -> Transaction<MockPdClient> {
    Transaction::new(
        Timestamp::from_version(1),
        rpc,
        TransactionOptions::new_optimistic()
            .pipelined(super::PipelinedTxnOptions {
                enable: true,
                flush_concurrency: 1,
                resolve_lock_concurrency: 1,
                write_throttle_ratio: 0.0,
            })
            .heartbeat_option(heartbeat)
            .drop_check(CheckLevel::None),
        Keyspace::Disable,
    )
}

/// Answers every request of a committed pipelined transaction.
fn answer_pipelined(request: &dyn Any) -> crate::Result<Box<dyn Any>> {
    Ok(if request.is::<kvrpcpb::FlushRequest>() {
        Box::<kvrpcpb::FlushResponse>::default()
    } else if request.is::<kvrpcpb::TxnHeartBeatRequest>() {
        Box::<kvrpcpb::TxnHeartBeatResponse>::default()
    } else if request.is::<kvrpcpb::CommitRequest>() {
        Box::<kvrpcpb::CommitResponse>::default()
    } else if request.is::<kvrpcpb::ResolveLockRequest>() {
        Box::<kvrpcpb::ResolveLockResponse>::default()
    } else {
        assert!(request.is::<kvrpcpb::BroadcastTxnStatusRequest>());
        Box::<kvrpcpb::BroadcastTxnStatusResponse>::default()
    })
}

/// client-go's pipelined committer closes its TTL manager when `Commit`
/// returns: the flushed locks stay alive while the primary is committed.
#[cfg(not(feature = "nextgen"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_pipelined_transaction_is_kept_alive_until_its_commit_ends() {
    let metrics = MetricsBefore::of(&[
        ("TiKVPipelinedFlushLenHistogram", &[]),
        ("TiKVPipelinedFlushSizeHistogram", &[]),
        ("TiKVPipelinedFlushDuration", &[]),
        ("TiKVTxnHeartBeatHistogram", &["ok"]),
        ("TiKVTTLManagerHistogram", &[]),
        ("TiKVTxnCommitBackoffCount", &[]),
    ]);
    let heartbeats = Arc::new(AtomicUsize::new(0));
    let sent = Arc::clone(&heartbeats);
    let during_commit = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&during_commit);
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
        if request.is::<kvrpcpb::TxnHeartBeatRequest>() {
            sent.fetch_add(1, Ordering::SeqCst);
        } else if request.is::<kvrpcpb::CommitRequest>() {
            let before = sent.load(Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(5);
            while sent.load(Ordering::SeqCst) < before + 2 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            counted.store(sent.load(Ordering::SeqCst) - before, Ordering::SeqCst);
        }
        answer_pipelined(request)
    })));
    rpc.set_timestamp(Timestamp::from_version(10));
    let mut transaction = pipelined_transaction(rpc, HeartbeatOption::FixedTime(Duration::from_millis(1)));
    transaction.put("primary".to_owned(), "value".to_owned()).await.unwrap();
    transaction.commit().await.unwrap();

    assert!(during_commit.load(Ordering::SeqCst) >= 2, "no heartbeat was sent while the primary was committed");
    let deadline = Instant::now() + Duration::from_secs(5);
    while metrics.counts()[4] < 1.0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let moved = metrics.moved();
    // One key of `primary` and `value`.
    assert_eq!(moved[0], (1.0, 1.0), "flush length");
    assert_eq!(moved[1], (1.0, 12.0), "flush size");
    assert_eq!(moved[2].0, 1.0, "flush duration");
    assert!(moved[3].0 >= 2.0, "heartbeats");
    assert_eq!(moved[4].0, 1.0, "TTL managers");
    assert_eq!(moved[5].0, 1.0, "commits");
}

/// client-go `cleanup`: generations were flushed, but none held a key, so no
/// lock needs cleaning and the broadcast already says that all is done.
#[cfg(not(feature = "nextgen"))]
#[tokio::test(flavor = "multi_thread")]
async fn the_rollback_of_empty_flushes_is_broadcast_as_completed() {
    let statuses = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&statuses);
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
        let request = request
            .downcast_ref::<kvrpcpb::BroadcastTxnStatusRequest>()
            .expect("only the status is sent: there is nothing to flush or to resolve");
        seen.lock().unwrap().extend(request.txn_status.clone());
        Ok(Box::<kvrpcpb::BroadcastTxnStatusResponse>::default() as Box<dyn Any>)
    })));
    let mut transaction = pipelined_transaction(rpc, HeartbeatOption::NoHeartbeat);
    assert!(transaction.maybe_flush_pipelined(true).await.unwrap());
    transaction.buffer.mem_buffer().flush_wait().unwrap();
    transaction.rollback().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while statuses.lock().unwrap().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let statuses = statuses.lock().unwrap();
    assert_eq!(statuses.len(), 1);
    assert!(statuses[0].rolled_back);
    assert!(statuses[0].is_completed);
}

/// client-go `throttlePipelinedTxn` over `flushDurationEWMA`, both in whole
/// milliseconds.
#[test]
fn a_pipelined_transaction_is_throttled_as_in_go() {
    let mut progress = super::PipelinedFlushProgress::default();
    assert_eq!(progress.throttle(0.5), Some(Duration::ZERO), "nothing was flushed yet");
    progress.add_flush_duration(Duration::from_micros(110_900));
    assert_eq!(progress.throttle(0.5), Some(Duration::from_millis(110)));
    // 0 * 2/11 + 110 * 9/11.
    progress.add_flush_duration(Duration::from_micros(900));
    assert_eq!(progress.throttle(0.5), Some(Duration::from_millis(90)));
    assert_eq!(progress.throttle(0.75), Some(Duration::from_millis(270)));
    assert_eq!(progress.throttle(0.0), Some(Duration::ZERO));
    for refused in [1.0, 1.5, -0.1] {
        assert_eq!(progress.throttle(refused), None);
    }

    crate::logutil::test_capture::install();
    let metrics = MetricsBefore::of(&[("TiKVPipelinedFlushThrottleSecondsHistogram", &[])]);
    let flushes = super::PipelinedFlushes::default();
    flushes.progress.lock().unwrap().add_flush_duration(Duration::from_millis(5));
    super::throttle_pipelined_txn(&flushes, 1.0, 3, 90_001);
    assert_eq!(metrics.counts(), [0.0]);
    assert!(crate::logutil::test_capture::any(|line| {
        line.starts_with("ERROR [pipelined dml] invalid write speed ratio") && line.contains("startTS=90001")
    }));
    super::throttle_pipelined_txn(&flushes, 0.5, 3, 90_002);
    let moved = metrics.moved()[0];
    assert_eq!(moved.0, 1.0);
    assert!((moved.1 - 0.005).abs() < 1e-9, "{moved:?}");
    assert!(crate::logutil::test_capture::any(|line| {
        line.starts_with("INFO [pipelined dml] throttle") && line.contains("startTS=90002") && line.contains("sleepMs=5")
    }));
}

/// client-go `keepAlive`: past its lifetime a transaction's TTL manager
/// counts itself and closes, so that no flush writes another lock.
#[cfg(not(feature = "nextgen"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_ttl_manager_past_its_lifetime_is_counted_and_closed() {
    let metrics = MetricsBefore::of(&[("TiKVTTLLifeTimeReachCounter", &[]), ("TiKVTxnHeartBeatHistogram", &["err"])]);
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(|_: &dyn Any| {
        panic!("a transaction past its lifetime sends no heartbeat")
    })));
    rpc.set_timestamp(Timestamp { physical: 1_i64 << 40, ..Default::default() });
    let mut committer = source_test_committer(
        rpc,
        Some(Key::from(b"primary".to_vec())),
        vec![source_test_mutation("primary", kvrpcpb::Op::Put)],
        TransactionOptions::new_optimistic().pipelined(super::PipelinedTxnOptions {
            enable: true,
            flush_concurrency: 1,
            resolve_lock_concurrency: 1,
            write_throttle_ratio: 0.0,
        }),
        CommitSettings::default(),
    );
    committer.pipelined_state.init_pipelined();
    let flushes = Arc::clone(committer.pipelined_state.flushes.as_ref().unwrap());
    assert!(flushes.ttl_manager.run());
    assert!(committer.pipelined_keep_alive().beat().await.is_break());
    assert!(flushes.ttl_manager.is_closed());
    assert_eq!(metrics.counts(), [1.0, 0.0]);
}

/// client-go `initKeysAndMutations` and `KVTxn.Commit`'s deferred metrics.
#[test]
#[serial_test::serial]
fn a_commit_records_its_size_assertions_and_backoff() {
    source_2pc_run(|| async move {
        let (_cluster, pd) = source_integration_store();
        let metrics = MetricsBefore::of(&[
            ("TiKVTxnWriteKVCountHistogram", &["general"]),
            ("TiKVTxnWriteSizeHistogram", &["general"]),
            ("TiKVTxnWriteKVCountHistogram", &["internal"]),
            ("TiKVTxnCommitBackoffSeconds", &[]),
            ("TiKVTxnCommitBackoffCount", &[]),
            ("TiKVPrewriteAssertionUsageCounter", &["none"]),
            ("TiKVPrewriteAssertionUsageCounter", &["exist"]),
            ("TiKVPrewriteAssertionUsageCounter", &["not-exist"]),
            ("TiKVPrewriteAssertionUsageCounter", &["unknown"]),
        ]);
        let assertions = [
            (b"~metrics/a".as_slice(), None),
            (b"~metrics/b", Some(crate::FlagsOp::SetAssertNotExist)),
            (b"~metrics/c", Some(crate::FlagsOp::SetAssertNotExist)),
            (b"~metrics/d", Some(crate::FlagsOp::SetAssertUnknown)),
        ];
        for level in [kvrpcpb::AssertionLevel::Off, kvrpcpb::AssertionLevel::Fast] {
            let mut transaction = source_integration_transaction(&pd, false).await;
            transaction.set_assertion_level(level);
            for (key, assertion) in &assertions {
                // Each round writes keys of its own: the asserted ones are new.
                let key = [key, format!("{level:?}").as_bytes()].concat();
                transaction.put(key.clone(), b"v".to_vec()).await.unwrap();
                if let Some(assertion) = assertion {
                    transaction.get_mem_buffer().update_flags(&key, &[*assertion]);
                }
            }
            Box::pin(transaction.commit()).await.unwrap();
        }
        let moved = metrics.moved();
        assert_eq!(moved[0], (2.0, 8.0), "keys");
        // Four keys of ten bytes and the level's name, with a one byte value.
        assert_eq!(moved[1], (2.0, (4 * (10 + 3 + 1) + 4 * (10 + 4 + 1)) as f64), "bytes");
        assert_eq!(moved[2].0, 0.0, "internal transactions");
        assert_eq!(moved[3], (2.0, 0.0), "backoff time");
        assert_eq!(moved[4], (2.0, 0.0), "backoffs");
        let used: Vec<_> = moved[5..].iter().map(|(count, _)| *count).collect();
        assert_eq!(used, [1.0, 0.0, 2.0, 1.0], "assertions are counted unless they are off");
    });
}

/// client-go `initKeysAndMutations` logs a transaction of more than 10,000
/// keys, and one whose start timestamp cannot be committed.
#[test]
#[serial_test::serial]
fn a_big_and_an_invalid_transaction_are_logged() {
    source_2pc_run(|| async move {
        crate::logutil::test_capture::install();
        let (_cluster, pd) = source_integration_store();
        let mut big = source_integration_transaction(&pd, false).await;
        for number in 0..10_001 {
            big.put(format!("~big/{number:05}").into_bytes(), b"v".to_vec()).await.unwrap();
        }
        let start_ts = big.start_timestamp().version();
        Box::pin(big.commit()).await.unwrap();
        let logged = |line: &str| {
            line.starts_with("INFO [BIG_TXN]")
                && line.contains(&format!("txnStartTS={start_ts}"))
                && ["keys=10001", "puts=10001", "dels=0", "locks=0", "sharedLocks=0", "checks=0", "size=110011"]
                    .iter()
                    .all(|field| line.contains(field))
        };
        assert!(crate::logutil::test_capture::any(logged));

        let mut invalid = Transaction::new(
            Timestamp::from_version(u64::MAX),
            Arc::clone(&pd),
            source_integration_options(false),
            Keyspace::Disable,
        );
        invalid.put(b"~invalid".to_vec(), b"v".to_vec()).await.unwrap();
        assert!(Box::pin(invalid.commit()).await.is_err());
        assert!(crate::logutil::test_capture::any(|line| {
            line.starts_with("ERROR commit failed") && line.contains("try to commit with invalid txnStartTS: 18446744073709551615")
        }));
    });
}

/// client-go `KVTxn.Commit`: a commit refused at its latch still publishes
/// what it knows, the wait included.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_refused_at_its_latch_publishes_its_details() {
    let metrics =
        MetricsBefore::of(&[("TiKVLocalLatchWaitTimeHistogram", &[]), ("TiKVTxnCommitBackoffCount", &[])]);
    let scheduler = crate::transaction::latch::LatchesScheduler::new(8);
    let committed = scheduler.lock(1, vec![b"key".to_vec()]).await;
    committed.set_commit_timestamp(3);
    drop(committed);
    let mut transaction = Transaction::new_with_latches(
        Timestamp::from_version(2),
        Arc::new(MockPdClient::default()),
        TransactionOptions::new_optimistic(),
        Keyspace::Disable,
        Some(scheduler),
    );
    transaction.put("key".to_owned(), "value".to_owned()).await.unwrap();
    let details: crate::util::SharedCommitDetails = Default::default();
    let context =
        crate::util::context_with_commit_details(&crate::trace::current_trace_context(), Arc::clone(&details));
    crate::trace::with_trace_context(context, transaction.commit()).await.unwrap_err();
    let details = details.lock().unwrap();
    let details = details.as_ref().expect("the details are published");
    assert_eq!((details.write_keys, details.write_size), (1, 8));
    assert!(!details.local_latch_time.is_zero());
    let moved = metrics.moved();
    assert_eq!(moved[0].0, 1.0);
    assert_eq!(moved[1].0, 1.0);
}

/// client-go `prewrite1BatchReqHandler`: a 1PC or async commit TiKV did not
/// do falls back to 2PC, with a warning.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_that_falls_back_to_two_phases_is_logged() {
    crate::logutil::test_capture::install();
    let metrics = MetricsBefore::of(&[("TiKVOnePCTxnCounter", &["fallback"])]);
    for (start_ts, options, warning, counted) in [
        (
            91_001,
            TransactionOptions::new_optimistic().try_one_pc(),
            "WARN 1pc failed and fallbacks to normal commit procedure",
            1.0,
        ),
        (
            91_002,
            TransactionOptions::new_optimistic().use_async_commit(),
            "WARN async commit cannot proceed since the returned minCommitTS is zero, fallback to normal path",
            1.0,
        ),
    ] {
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(|_: &dyn Any| {
            Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
        })));
        let mut committer = source_test_committer(
            rpc,
            Some(Key::from(b"k".to_vec())),
            vec![source_test_mutation("k", kvrpcpb::Op::Put)],
            options,
            CommitSettings::default(),
        );
        committer.start_version = Timestamp::from_version(start_ts);
        assert_eq!(committer.prewrite().await.unwrap(), None);
        assert!(crate::logutil::test_capture::any(|line| {
            line.starts_with(warning) && line.contains(&format!("startTS={start_ts}"))
        }));
        assert_eq!(metrics.counts(), [counted]);
    }
}

/// client-go `SecondaryLockCleanupFailureCounter*`: a secondary commit and a
/// rollback that failed in the background.
#[tokio::test(flavor = "multi_thread")]
async fn background_commit_and_rollback_failures_are_counted() {
    let metrics = MetricsBefore::of(&[
        ("TiKVSecondaryLockCleanupFailureCounter", &["commit"]),
        ("TiKVSecondaryLockCleanupFailureCounter", &["rollback"]),
    ]);
    let wait_for = |expected: [f64; 2]| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while metrics.counts() != expected {
            assert!(Instant::now() < deadline, "{:?}", metrics.counts());
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    let abort = || kvrpcpb::KeyError { abort: "refused".to_owned(), ..Default::default() };
    for (refuses_prewrite, expected) in [(false, [1.0, 0.0]), (true, [1.0, 1.0])] {
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            Ok(if request.is::<kvrpcpb::PrewriteRequest>() {
                Box::new(kvrpcpb::PrewriteResponse {
                    errors: refuses_prewrite.then(abort).into_iter().collect(),
                    ..Default::default()
                }) as Box<dyn Any>
            } else if let Some(request) = request.downcast_ref::<kvrpcpb::CommitRequest>() {
                // The primary is in the first region, the secondary in the second.
                let error = (!request.keys.contains(&b"a".to_vec())).then(|| Box::new(abort()));
                Box::new(kvrpcpb::CommitResponse { error, ..Default::default() })
            } else {
                Box::new(kvrpcpb::BatchRollbackResponse { error: Some(Box::new(abort())), ..Default::default() })
            })
        })));
        rpc.set_timestamp(Timestamp::from_version(9));
        let committer = source_test_committer(
            rpc,
            Some(Key::from(b"a".to_vec())),
            // MockPdClient's regions meet at 10.
            vec![source_test_mutation([5].to_vec(), kvrpcpb::Op::Put), source_test_mutation("a", kvrpcpb::Op::Put)],
            TransactionOptions::new_optimistic(),
            CommitSettings::default(),
        );
        assert_eq!(committer.commit().await.is_err(), refuses_prewrite);
        wait_for(expected);
    }
}

/// client-go `batchExecutor.tokenWaitDuration`: observed once per batch
/// action, in nanoseconds.
#[test]
#[serial_test::serial]
fn a_batch_action_records_how_long_its_batches_waited() {
    source_2pc_run(|| async move {
        let (_cluster, pd) = source_2pc_store_with_splits(&[b"b".to_vec(), b"c".to_vec()]);
        let metrics = MetricsBefore::of(&[("TiKVTokenWaitDuration", &[])]);
        let mut transaction = source_integration_transaction(&pd, false).await;
        for key in [b"a", b"b", b"c"] {
            transaction.put(key.to_vec(), b"v".to_vec()).await.unwrap();
        }
        Box::pin(transaction.commit()).await.unwrap();
        assert!(metrics.moved()[0].0 >= 1.0);
        assert!(metrics.moved()[0].1 >= 1.0);
    });
}

/// client-go `reportSuccessMetrics` and `reportFailureMetrics`.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn a_file_based_transaction_records_its_size_and_outcome() {
    crate::transaction::close_txn_file_idle_connections();
    let watched: [(&'static str, &[&'static str]); 6] = [
        ("TiKVTxnFileRequestCounter", &["ok"]),
        ("TiKVTxnFileRequestCounter", &["err"]),
        ("TiKVTxnFileWriteBytes", &["general"]),
        ("TiKVTxnFileMutationSizeHistogram", &["general"]),
        ("TiKVTxnFileDuration", &["general"]),
        ("TiKVTxnFileDuration", &["internal"]),
    ];
    for refuses_prewrite in [false, true] {
        let metrics = MetricsBefore::of(&watched);
        let (address, uploaded_chunk) = source_test_txn_chunk_writer().await;
        let restore = crate::config::update_global(|config| {
            config.tikv_client.txn_chunk_writer_addr = address;
        });
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            Ok(if request.is::<kvrpcpb::PrewriteRequest>() {
                Box::new(kvrpcpb::PrewriteResponse {
                    errors: refuses_prewrite
                        .then(|| kvrpcpb::KeyError { abort: "refused".to_owned(), ..Default::default() })
                        .into_iter()
                        .collect(),
                    ..Default::default()
                }) as Box<dyn Any>
            } else if request.is::<kvrpcpb::CommitRequest>() {
                Box::<kvrpcpb::CommitResponse>::default()
            } else {
                Box::<kvrpcpb::BatchRollbackResponse>::default()
            })
        })));
        rpc.set_timestamp(Timestamp::from_version(2));
        let mut committer = source_test_committer(
            rpc,
            Some(Key::from(b"k".to_vec())),
            vec![source_test_mutation("k", kvrpcpb::Op::Put)],
            TransactionOptions::new_optimistic(),
            CommitSettings::default(),
        );
        let mut discard_values: Option<fn()> = None;
        let result = committer.execute_txn_file(&mut discard_values).await;
        restore();
        crate::transaction::close_txn_file_idle_connections();
        uploaded_chunk.await.unwrap();
        assert_eq!(result.is_err(), refuses_prewrite, "{result:?}");
        let moved = metrics.moved();
        if refuses_prewrite {
            assert_eq!(metrics.counts(), [0.0, 1.0, 0.0, 0.0, 0.0, 0.0]);
        } else {
            // The key `k` and the value `value`.
            assert_eq!(metrics.counts(), [1.0, 0.0, 6.0, 1.0, 1.0, 0.0]);
            assert_eq!(moved[3].1, 6.0);
            assert!(moved[4].1 > 0.0);
        }
    }
}

/// client-go `SendReqCtx`'s deferred metrics: a request sent again on its
/// region, and a stale read its first replica did not answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_records_its_retries() {
    let metrics = MetricsBefore::of(&[
        ("TiKVRequestRetryTimesHistogram", &[]),
        ("TiKVStaleReadCounter", &["hit"]),
        ("TiKVStaleReadCounter", &["miss"]),
    ]);
    let mut expected = [0.0; 3];
    for (busy, stale) in [(0, false), (1, false), (0, true), (1, true)] {
        let sends = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&sends);
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            assert!(request.is::<kvrpcpb::GetRequest>());
            let region_error = (counted.fetch_add(1, Ordering::SeqCst) < busy).then(|| {
                Box::new(crate::proto::errorpb::Error {
                    server_is_busy: Some(Default::default()),
                    ..Default::default()
                })
            });
            Ok(Box::new(kvrpcpb::GetResponse { value: b"v".to_vec(), region_error, ..Default::default() })
                as Box<dyn Any>)
        })));
        let mut transaction = Transaction::new(
            Timestamp::from_version(7),
            rpc,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        transaction.set_stale_read(stale);
        assert_eq!(transaction.get("k".to_owned()).await.unwrap().as_deref(), Some(b"v".as_slice()));
        assert_eq!(sends.load(Ordering::SeqCst), busy + 1);
        expected[0] += busy as f64;
        if stale {
            expected[1 + busy] += 1.0;
        }
        assert_eq!(metrics.counts(), expected, "busy {busy} times, stale read: {stale}");
    }
}

/// client-go `TiKVRPCErrorCounter`: why a send failed, and to which store.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_send_records_its_reason() {
    crate::logutil::test_capture::install();
    for (failure, label) in [
        (
            Error::GrpcAPI(tonic::Status::unavailable("store went away")),
            "rpc error: code = Unavailable desc = store went away",
        ),
        (Error::ContextCanceled, "context-canceled"),
        // Not cancelled from this side: the store is exiting.
        (
            Error::GrpcAPI(tonic::Status::cancelled("store is exiting")),
            "rpc error: code = Canceled desc = store is exiting",
        ),
    ] {
        let count = || metric_now("TiKVRPCErrorCounter", &[label, "42"]).0;
        let before = count();
        let failure = Mutex::new(Some(failure));
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |_: &dyn Any| {
            match failure.lock().unwrap().take() {
                Some(failure) => Err(failure),
                None => Ok(Box::<kvrpcpb::GetResponse>::default() as Box<dyn Any>),
            }
        })));
        let mut transaction = Transaction::new(
            Timestamp::from_version(7),
            rpc,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let _ = transaction.get("k".to_owned()).await;
        assert_eq!(count() - before, 1.0, "{label}");
    }
    assert!(crate::logutil::test_capture::any(|line| {
        line.starts_with("WARN receive a grpc cancel signal") && line.contains("store is exiting")
    }));
}

/// client-go `AsyncSendReqCounterWith*`: a snapshot's asynchronous batch get.
#[tokio::test(flavor = "multi_thread")]
async fn an_asynchronous_batch_get_records_its_outcome() {
    let results = ["ok", "region_error", "rpc_error"];
    for (first, expected) in results.into_iter().enumerate() {
        let before = results.map(|result| metric_now("TiKVAsyncSendReqCounter", &[result]).0);
        let sends = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&sends);
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            let request = request.downcast_ref::<kvrpcpb::BatchGetRequest>().expect("only batch gets are sent");
            // One region answers as the round asks, once.
            if request.keys.contains(&b"a".to_vec()) && counted.fetch_add(1, Ordering::SeqCst) == 0 {
                match first {
                    1 => {
                        return Ok(Box::new(kvrpcpb::BatchGetResponse {
                            region_error: Some(Box::new(crate::proto::errorpb::Error {
                                epoch_not_match: Some(Default::default()),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn Any>)
                    }
                    2 => return Err(Error::GrpcAPI(tonic::Status::unavailable("store went away"))),
                    _ => {}
                }
            }
            Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>)
        })));
        let mut transaction = Transaction::new(
            Timestamp::from_version(7),
            rpc,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        transaction.set_enable_async_batch_get(true);
        // MockPdClient's regions meet at 10: two regions, so two sends.
        let _ = transaction.batch_get([vec![5], b"a".to_vec()]).await.unwrap().count();
        let moved: Vec<_> = results
            .iter()
            .zip(before)
            .map(|(result, before)| metric_now("TiKVAsyncSendReqCounter", &[result]).0 - before)
            .collect();
        assert!(moved[first] >= 1.0, "{expected}: {moved:?}");
        if first == 0 {
            assert_eq!(moved, [2.0, 0.0, 0.0]);
        }
    }
}

/// client-go `extractKeyErrs`: the first lock of each transaction a prewrite
/// meets is logged, those after a lock that ends the prewrite are not.
#[tokio::test(flavor = "multi_thread")]
async fn a_prewrite_logs_the_locks_it_meets() {
    crate::logutil::test_capture::install();
    let locked = |key: &str, lock_version, op: kvrpcpb::Op| kvrpcpb::KeyError {
        locked: Some(kvrpcpb::LockInfo {
            key: key.as_bytes().to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version,
            lock_type: op as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let errors = vec![
        locked("a", 92_001, kvrpcpb::Op::Put),
        locked("b", 92_001, kvrpcpb::Op::Put),
        locked("c", 92_002, kvrpcpb::Op::SharedLock),
        // Newer than the transaction: an optimistic prewrite stops here.
        locked("d", 92_009, kvrpcpb::Op::Put),
        locked("e", 92_010, kvrpcpb::Op::Put),
    ];
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
        assert!(request.is::<kvrpcpb::PrewriteRequest>());
        Ok(Box::new(kvrpcpb::PrewriteResponse { errors: errors.clone(), ..Default::default() }) as Box<dyn Any>)
    })));
    let mut settings = CommitSettings::default();
    settings.session_id = 77;
    let mut committer = source_test_committer(
        rpc,
        Some(Key::from(b"a".to_vec())),
        vec![source_test_mutation("a", kvrpcpb::Op::Put)],
        TransactionOptions::new_optimistic(),
        settings,
    );
    committer.start_version = Timestamp::from_version(92_005);
    committer.prewrite().await.unwrap_err();
    let lines: Vec<_> = crate::logutil::test_capture::lines()
        .into_iter()
        .filter(|line| line.starts_with("INFO prewrite encounters") && line.contains("txnID=92005"))
        .collect();
    let met: Vec<_> = lines
        .iter()
        .map(|line| (line.contains("shared lock. More"), line.split("txnStartTS: ").nth(1).unwrap()[..5].to_owned()))
        .collect();
    assert_eq!(
        met,
        [(false, "92001".to_owned()), (true, "92002".to_owned()), (false, "92009".to_owned())],
        "{lines:?}"
    );
    assert!(lines[0].contains("session=77") && lines[0].contains("policy=TryResolvePolicy"), "{}", lines[0]);
}

/// A refusal for a full disk names the stores.
#[test]
fn a_full_disk_is_logged_with_its_stores() {
    crate::logutil::test_capture::install();
    super::log_disk_full(&Error::RegionError(Box::new(crate::proto::errorpb::Error {
        disk_full: Some(crate::proto::errorpb::DiskFull {
            store_id: vec![93_001, 93_002],
            reason: "store is full".to_owned(),
        }),
        ..Default::default()
    })));
    assert!(crate::logutil::test_capture::any(|line| {
        line.starts_with("ERROR Request failed cause of TiKV disk full")
            && line.contains("store_id= 93001 93002 ")
            && line.contains("reason=store is full")
    }));
}

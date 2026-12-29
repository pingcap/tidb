// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

// client-go `txn_test.go`, `txn_file_test.go` and `snapshot_async_test.go`: the
// commit admission and the per-batch resource control context.

use crate::resource_control::ResourceControlContextProvider;
use crate::transaction::CommitCost;

fn cost(bytes: f64, requests: f64) -> CommitCost {
    CommitCost { weighted_write_bytes: bytes, weighted_write_requests: requests }
}

fn peer(role: crate::proto::metapb::PeerRole) -> crate::proto::metapb::Peer {
    crate::proto::metapb::Peer { role: role as i32, ..Default::default() }
}

fn refuses_requests(request: &dyn Any) -> crate::Result<Box<dyn Any>> {
    panic!("unexpected request {:?}", request.type_id());
}

fn is_rejection(error: &Error) -> bool {
    error.to_string().contains("rejected by admission")
}

fn rejection() -> Error {
    Error::StringError("rejected by admission".to_owned())
}

/// Refuses every commit, and keeps the costs it was asked about.
fn rejecting_admission() -> (Arc<Mutex<Vec<CommitCost>>>, Arc<dyn Fn(CommitCost) -> crate::Result<()> + Send + Sync>) {
    let costs = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&costs);
    let check = Arc::new(move |cost| {
        seen.lock().unwrap().push(cost);
        Err(rejection())
    });
    (costs, check)
}

fn admission_transaction(rpc: Arc<MockPdClient>, options: TransactionOptions) -> Transaction<MockPdClient> {
    Transaction::new(Timestamp::from_version(1), rpc, options.drop_check(CheckLevel::None), Keyspace::Disable)
}

fn resource_context(context: &Option<kvrpcpb::Context>) -> (String, u64) {
    let resource_control = context.as_ref().and_then(|context| context.resource_control_context.clone()).unwrap_or_default();
    (resource_control.resource_group_name, resource_control.override_priority)
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
#[serial_test::serial]
async fn source_go_TestCommitAdmission() {
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(refuses_requests)));
    let mut transaction = admission_transaction(rpc, TransactionOptions::new_optimistic());
    transaction.put("k".to_owned(), "a".to_owned()).await.unwrap();
    transaction.put("k".to_owned(), "bb".to_owned()).await.unwrap();
    let (costs, check) = rejecting_admission();
    transaction.set_commit_admission(true, check);
    let metrics = MetricsBefore::of(&[
        ("TiKVTwoPCTxnCounter", &["err"]),
        ("TiKVAsyncCommitTxnCounter", &["err"]),
        ("TiKVOnePCTxnCounter", &["err"]),
    ]);
    assert!(is_rejection(&transaction.commit().await.unwrap_err()));
    // Primary + consolidated key/value in prewrite, then the commit key.
    assert_eq!(*costs.lock().unwrap(), [cost(5.0, 2.0)]);
    assert_eq!(metrics.counts(), [0.0; 3], "a refused attempt is no failed commit");
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestEmptyCommitAdmission() {
    struct DiscardAll;
    impl super::KvFilter for DiscardAll {
        fn is_unnecessary_key_value(&self, _: &[u8], _: &[u8], _: super::MutationFlags) -> crate::Result<bool> {
            Ok(true)
        }
    }
    for (name, filter, admission) in [
        ("without callback", false, None),
        ("accepted", false, Some(false)),
        ("rejected", false, Some(true)),
        ("filtered", true, Some(true)),
    ] {
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(refuses_requests)));
        let mut transaction = admission_transaction(rpc, TransactionOptions::new_optimistic());
        if filter {
            transaction.put("local".to_owned(), "value".to_owned()).await.unwrap();
            transaction.set_kv_filter(Arc::new(DiscardAll));
        }
        let calls = Arc::new(AtomicUsize::new(0));
        if let Some(rejects) = admission {
            let calls = Arc::clone(&calls);
            transaction.set_commit_admission(true, Arc::new(move |cost| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(cost, CommitCost::default());
                if rejects { Err(rejection()) } else { Ok(()) }
            }));
        }
        let result = transaction.commit().await;
        assert_eq!(result.as_ref().is_err_and(is_rejection), admission == Some(true), "{name}: {result:?}");
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(admission.is_some()), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestCommitAdmissionRollsBackPessimisticLocks() {
    let rollbacks = Arc::new(AtomicUsize::new(0));
    let sent = Arc::clone(&rollbacks);
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
        if request.is::<kvrpcpb::PessimisticLockRequest>() {
            return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
        }
        let request = request.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>().expect("unexpected request");
        assert_eq!(request.keys, [b"key".to_vec()]);
        sent.fetch_add(1, Ordering::SeqCst);
        Ok(Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>)
    })));
    let mut transaction = admission_transaction(rpc, TransactionOptions::new_pessimistic());
    transaction.lock_keys(vec!["key".to_owned()]).await.unwrap();
    transaction.put("key".to_owned(), "value".to_owned()).await.unwrap();
    let (costs, check) = rejecting_admission();
    transaction.set_commit_admission(false, check);
    assert!(is_rejection(&transaction.commit().await.unwrap_err()));
    assert_eq!(*costs.lock().unwrap(), [CommitCost::default()]);
    // Synchronous: the locks are gone when the commit returns.
    assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
}

/// client-go `TestCommitTimestampFailureWithAdmission`: a commit that fails
/// before its admission is a failed one, and sends nothing.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn a_failure_before_the_admission_is_counted_and_sends_nothing() {
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(refuses_requests)));
    let mut settings = CommitSettings::default();
    settings.commit_admission = Some(super::CommitAdmission {
        estimate: false,
        check: Arc::new(|_| panic!("admission ran after a failure")),
    });
    settings.variables.killed.store(1, Ordering::SeqCst);
    let committer = source_test_committer(
        rpc,
        Some(Key::from(b"key".to_vec())),
        vec![source_test_mutation("key", kvrpcpb::Op::Put)],
        TransactionOptions::new_optimistic().try_one_pc(),
        settings,
    );
    let metrics = MetricsBefore::of(&[("TiKVOnePCTxnCounter", &["err"])]);
    committer.commit().await.unwrap_err();
    assert_eq!(metrics.counts(), [1.0]);
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestCommitAdmissionWithColdRegionCache() {
    use crate::proto::metapb::PeerRole;
    let mut region = MockPdClient::region2();
    region.region.peers = vec![peer(PeerRole::Voter), peer(PeerRole::Voter), peer(PeerRole::Voter)];
    let rpc = Arc::new(MockPdClient::with_client_and_regions(
        MockKvClient::with_dispatch_hook(refuses_requests),
        vec![region],
    ));
    let mut transaction = admission_transaction(rpc, TransactionOptions::new_optimistic());
    transaction.put("k".to_owned(), "bb".to_owned()).await.unwrap();
    let (costs, check) = rejecting_admission();
    transaction.set_commit_admission(true, check);
    assert!(is_rejection(&transaction.commit().await.unwrap_err()));
    assert_eq!(*costs.lock().unwrap(), [cost(15.0, 6.0)]);
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestCleanupUsesResourceControlContext() {
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(|request: &dyn Any| {
        let request = request.downcast_ref::<kvrpcpb::BatchRollbackRequest>().expect("unexpected request");
        assert_eq!(resource_context(&request.context), ("switched".to_owned(), 1));
        Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>)
    })));
    let mut settings = CommitSettings::default();
    settings.resource_context = Some(ResourceControlContextProvider::new(|| ("switched".to_owned(), 1)));
    let mut committer = source_test_committer(
        rpc,
        Some(Key::from(b"key".to_vec())),
        vec![source_test_mutation("key", kvrpcpb::Op::Put)],
        TransactionOptions::new_optimistic(),
        settings,
    );
    committer.resource_group_name = Some("original".to_owned());
    crate::go::run_sync(move || committer.rollback_blocking(true, crate::async_util::Cancellation::background())).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestPrewriteResourceContextPerBatch() {
    // Three regions, one batch each: every batch asks again, from the
    // transaction's own group.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
        let request = request.downcast_ref::<kvrpcpb::PrewriteRequest>().expect("unexpected request");
        record.lock().unwrap().push(resource_context(&request.context));
        Ok(Box::new(kvrpcpb::PrewriteResponse {
            errors: vec![kvrpcpb::KeyError { abort: "stop".to_owned(), ..Default::default() }],
            ..Default::default()
        }) as Box<dyn Any>)
    })));
    let answer = Arc::new(Mutex::new((String::new(), 0)));
    for (group, priority) in [("", 0), ("target", 0), ("", 1)] {
        *answer.lock().unwrap() = (group.to_owned(), priority);
        let answers = Arc::clone(&answer);
        let mut settings = CommitSettings::default();
        settings.resource_context = Some(ResourceControlContextProvider::new(move || answers.lock().unwrap().clone()));
        let mut committer = source_test_committer(
            Arc::clone(&rpc),
            Some(Key::from(b"k".to_vec())),
            vec![source_test_mutation("k", kvrpcpb::Op::Put)],
            TransactionOptions::new_optimistic().try_one_pc(),
            settings,
        );
        committer.resource_group_name = Some("source".to_owned());
        committer.commit().await.unwrap_err();
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [("source".to_owned(), 0), ("target".to_owned(), 0), ("source".to_owned(), 1)]
    );
    let bypassed = ResourceControlContextProvider::new(|| ("target".to_owned(), 1)).context("");
    assert_eq!((bypassed.resource_group_name.as_str(), bypassed.override_priority), ("", 0));
}

#[test]
#[allow(non_snake_case)]
fn source_go_TestCommitRUReplicaFactor() {
    use crate::proto::metapb::PeerRole;
    let mut region = MockPdClient::region1();
    region.region.peers = vec![peer(PeerRole::Voter), peer(PeerRole::Learner)];
    assert_eq!(crate::store::resource_control_replica_count(&region), 2);
    assert_eq!(super::txn_file_replica_count(&region), 1);
    assert_eq!(crate::store::resource_control_replica_count(&MockPdClient::region1()), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestTxnFileResourceControlContext() {
    let calls = Arc::new(AtomicUsize::new(0));
    let priority = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut settings = CommitSettings::default();
    settings.resource_context = Some(ResourceControlContextProvider::new({
        let (calls, priority) = (Arc::clone(&calls), Arc::clone(&priority));
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            ("later-group".to_owned(), priority.load(Ordering::SeqCst))
        }
    }));
    let mut committer = source_test_committer(
        Arc::new(MockPdClient::default()),
        None,
        Vec::new(),
        TransactionOptions::new_optimistic(),
        settings,
    );
    let context = |committer: &Committer<MockPdClient>| {
        let mut request = kvrpcpb::PrewriteRequest::default();
        committer.attach_txn_file_resource_control_context(&mut request);
        resource_context(&request.context)
    };
    assert_eq!(context(&committer), (String::new(), 0));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    committer.resource_group_name = Some("admitted-group".to_owned());
    assert_eq!(context(&committer), ("admitted-group".to_owned(), 0));
    priority.store(1, Ordering::SeqCst);
    assert_eq!(context(&committer), ("admitted-group".to_owned(), 1));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
#[serial_test::serial]
async fn source_go_TestTxnFileAdmissionAcrossRegionsAndChunks() {
    use crate::proto::metapb::PeerRole;
    let restore = crate::config::update_global(|config| config.tikv_client.txn_file_ru_discount_ratio = 0.5);
    let mut region = MockPdClient::region2();
    region.region.peers = vec![peer(PeerRole::Voter), peer(PeerRole::Learner), peer(PeerRole::Voter)];
    let mut settings = CommitSettings::default();
    let (costs, check) = rejecting_admission();
    settings.commit_admission = Some(super::CommitAdmission { estimate: true, check });
    settings.resource_context = Some(ResourceControlContextProvider::new(|| ("switched".to_owned(), 1)));
    let mut committer = source_test_committer(
        Arc::new(MockPdClient::with_client_and_regions(
            MockKvClient::with_dispatch_hook(refuses_requests),
            vec![region],
        )),
        Some(Key::from(b"b".to_vec())),
        vec![source_test_mutation("b", kvrpcpb::Op::Put)],
        TransactionOptions::new_optimistic(),
        settings,
    );
    // Eleven one-byte keys with two-byte values.
    committer.buffer_size = 33;
    committer.resource_group_name = Some("source".to_owned());
    assert!(is_rejection(&committer.admit_txn_file().unwrap_err()));
    assert!(committer.admission_rejected);
    // The 33 bytes discount to 16. Each of the primary region's two voters
    // accounts for one request and 16 bytes.
    assert_eq!(*costs.lock().unwrap(), [cost(32.0, 2.0)]);
    assert_eq!(committer.resource_group_name.as_deref(), Some("source"));

    committer.settings.commit_admission = None;
    committer.admission_rejected = false;
    committer.admit_txn_file().unwrap();
    restore();
    assert_eq!(committer.resource_group_name.as_deref(), Some("switched"));
}

/// client-go `CommitCost.EstimatedWRU`: PD's write model for one request that
/// carries all bytes, and its base cost for each further one.
#[test]
fn the_estimated_write_request_units_follow_pds_model() {
    let config = Arc::new(crate::pd::resource_group::controller::default_ru_config());
    let one = cost(1024.0, 1.0).estimated_wru(Some(&config));
    let base = cost(0.0, 1.0).estimated_wru(Some(&config));
    assert!(one > base && base > 0.0, "{one} {base}");
    let six = cost(1024.0, 6.0).estimated_wru(Some(&config));
    assert!((six - (one + 5.0 * base)).abs() < 1e-9, "{six}");
    assert_eq!(cost(1024.0, 0.0).estimated_wru(Some(&config)), 0.0);
    assert_eq!(cost(1024.0, 1.0).estimated_wru(None), 0.0);
}

#[tokio::test(flavor = "multi_thread")]
#[allow(non_snake_case)]
async fn source_go_TestSnapshotResourceControlProviderRunsOutsideLock() {
    for read in ["get", "batch get", "scan"] {
        let seen = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&seen);
        let rpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
            counted.fetch_add(1, Ordering::SeqCst);
            let (context, response): (_, Box<dyn Any>) = if let Some(get) = request.downcast_ref::<kvrpcpb::GetRequest>() {
                (&get.context, Box::new(kvrpcpb::GetResponse { not_found: true, ..Default::default() }))
            } else if let Some(batch) = request.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                (&batch.context, Box::<kvrpcpb::BatchGetResponse>::default())
            } else {
                let scan = request.downcast_ref::<kvrpcpb::ScanRequest>().expect("unexpected request");
                (&scan.context, Box::<kvrpcpb::ScanResponse>::default())
            };
            assert_eq!(resource_context(context), ("selected".to_owned(), 1));
            Ok(response)
        })));
        let transaction = Arc::new(admission_transaction(rpc, TransactionOptions::new_optimistic()));
        transaction.snapshot.set_resource_group_name("original");
        let setter = Arc::downgrade(&transaction);
        transaction.snapshot.set_resource_control_context_provider(Some(ResourceControlContextProvider::new(move || {
            let transaction = setter.upgrade().unwrap();
            let (done, wait) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                transaction.snapshot.set_resource_group_name("updated");
                done.send(()).ok();
            });
            wait.recv_timeout(Duration::from_secs(5)).expect("snapshot setter could not run inside the provider");
            ("selected".to_owned(), 1)
        })));
        match read {
            "get" => assert_eq!(transaction.snapshot.get("a".to_owned()).await.unwrap(), None),
            "batch get" => {
                let keys = vec![Key::from(vec![1]), Key::from(b"z".to_vec())];
                assert_eq!(transaction.snapshot.batch_get(keys).await.unwrap().len(), 0);
            }
            _ => assert_eq!(transaction.snapshot.scan("a".to_owned().."b".to_owned(), 10, false).await.unwrap().len(), 0),
        }
        assert!(seen.load(Ordering::SeqCst) > 0, "{read}");
    }
}

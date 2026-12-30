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

//! Go `pkg/store/copr/coprocessor_test.go`'s cases of the coprocessor worker,
//! over a store whose regions and answers each test sets.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tidb_goruntime::sync::Mutex;
use tidb_kv::lock::LockRecoveryResult;
use tidb_kv::{
    CancelHandle, KeyRange, KvRequestMetadata, PartitionedKeyRanges, QueryResponseError, RequestType, StoreType,
    TransportRequest,
};
use tidb_proto::{
    errorpb, CoprocessorExecDetailsV2, CoprocessorKeyRange, CoprocessorRequest, CoprocessorResponse,
    CoprocessorScanDetailV2, KvrpcContext, KvrpcLockInfo, StoreBatchTaskResponse,
};
use tikv_client::proto::metapb;
use tikv_client::{RegionWithLeader, SendReqOptions, SentRequest};

use super::cop_worker::CopTaskResult;
use super::native_transport::{NativeCopError, NativeCopResponse, NativeCopTransport};
use super::CopRuntimeConfig;
use crate::cop_store::{CopBackoffer, NativeCopStore};
use crate::copr_cache::CoprCache;
use tidb_config::tikvcfg::CoprocessorCache;
use crate::coprocessor_request::CoprocessorRequestEnvelope;
use crate::region_task::RegionTaskEnvelope;

/// One coprocessor RPC a [`MockCopStore`] was asked for.
struct SentCop {
    /// The request with its context.
    request: CoprocessorRequest,
    region: (u64, u64, u64),
    timeout: Duration,
    predicted_read_bytes: u64,
    first_read_type: &'static str,
    endpoint_type: tikv_client::EndpointType,
    replica_read: tikv_client::kv::ReplicaReadConfig,
}

type Answer = Box<dyn Fn(usize, &SentCop) -> Result<CoprocessorResponse, tikv_client::Error> + Send + Sync>;

/// A store of one TiKV whose regions change as a test splits them, and which
/// answers the n-th RPC (from zero) with what the test says.
struct MockCopStore {
    regions: Mutex<Vec<RegionWithLeader>>,
    answer: Answer,
    /// Whether an RPC reaches the store.
    reached: bool,
    sent: Mutex<Vec<SentCop>>,
    /// Whether `CheckTxnStatus` answers committed, or else rolled back.
    committed: bool,
    /// The locks each resolve was given.
    resolved: Mutex<Vec<Vec<u64>>>,
    /// Go `bo.GetBackoffTimes()["txnLockFast"]`.
    lock_fast_backoffs: AtomicUsize,
    region_miss_backoffs: Mutex<Vec<String>>,
    bucket_updates: Mutex<Vec<((u64, u64, u64), u64, u64)>>,
    invalidated: Mutex<Vec<(u64, u64, u64)>>,
    safe_point: AtomicU64,
}

impl MockCopStore {
    /// Go `testutils.BootstrapWithMultiRegions(cluster, splits...)`: region
    /// `i + 1` ends at the i-th key.
    fn new(
        splits: &[&str],
        answer: impl Fn(usize, &SentCop) -> Result<CoprocessorResponse, tikv_client::Error> + Send + Sync + 'static,
    ) -> Self {
        let mut bounds = vec![""];
        bounds.extend(splits);
        bounds.push("");
        Self {
            regions: Mutex::new(
                bounds
                    .windows(2)
                    .enumerate()
                    .map(|(index, bounds)| region(index as u64 + 1, bounds[0], bounds[1]))
                    .collect(),
            ),
            answer: Box::new(answer),
            reached: true,
            sent: Mutex::default(),
            committed: false,
            resolved: Mutex::default(),
            lock_fast_backoffs: AtomicUsize::new(0),
            region_miss_backoffs: Mutex::default(),
            bucket_updates: Mutex::default(),
            invalidated: Mutex::default(),
            safe_point: AtomicU64::new(0),
        }
    }

    /// Go `cluster.Split` with the region's cache entry dropped.
    fn split(&self, region_id: u64, new_region_id: u64, key: &str) {
        let mut regions = self.regions.lock().unwrap();
        let index = regions.iter().position(|region| region.region.id == region_id).unwrap();
        let old = regions[index].clone();
        let text = |key: &[u8]| String::from_utf8(key.to_vec()).unwrap();
        let mut left = region(region_id, &text(&old.region.start_key), key);
        left.region.region_epoch.as_mut().unwrap().version = 2;
        let right = region(new_region_id, key, &text(&old.region.end_key));
        regions.splice(index..=index, [left, right]);
    }

    fn sent<T>(&self, read: impl Fn(&SentCop) -> T) -> Vec<T> {
        self.sent.lock().unwrap().iter().map(read).collect()
    }
}

fn region(id: u64, start: &str, end: &str) -> RegionWithLeader {
    let leader = metapb::Peer { id: id + 100, store_id: 1, ..Default::default() };
    let mut region = RegionWithLeader::default();
    region.region = metapb::Region {
        id,
        start_key: start.as_bytes().to_vec(),
        end_key: end.as_bytes().to_vec(),
        region_epoch: Some(metapb::RegionEpoch { conf_ver: 1, version: 1 }),
        peers: vec![leader.clone()],
        ..Default::default()
    };
    region.leader = Some(leader);
    region
}

impl NativeCopStore for MockCopStore {
    fn cluster_id(&self) -> u64 {
        0
    }

    fn locate<'a>(
        &self,
        ranges: &mut (dyn Iterator<Item = (&'a [u8], &'a [u8])> + Send),
        _kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<Vec<RegionWithLeader>, tikv_client::Error> {
        let ranges: Vec<_> = ranges.collect();
        let regions = self.regions.lock().unwrap();
        Ok(regions
            .iter()
            .filter(|region| {
                let (start, end) = (region.region.start_key.as_slice(), region.region.end_key.as_slice());
                ranges
                    .iter()
                    .any(|range| (end.is_empty() || range.0 < end) && (range.1.is_empty() || start < range.1))
            })
            .cloned()
            .collect())
    }

    fn send(
        &self,
        _backoffer: &CopBackoffer,
        request: &CoprocessorRequestEnvelope,
        context: KvrpcContext,
        region: (u64, u64, u64),
        timeout: Duration,
        _kv_context: &tidb_kv::StatementKvContext,
        options: SendReqOptions,
    ) -> SentRequest<CoprocessorResponse> {
        let mut request = request.to_proto();
        request.context = Some(context);
        let sent = SentCop {
            request,
            region,
            timeout,
            predicted_read_bytes: options.predicted_read_bytes,
            first_read_type: options.first_read_type,
            endpoint_type: options.endpoint_type,
            replica_read: options.replica_read,
        };
        let mut all = self.sent.lock().unwrap();
        let result = (self.answer)(all.len(), &sent);
        all.push(sent);
        SentRequest {
            result,
            store_addr: self.reached.then(|| "store1".into()),
            read_type: "leader",
        }
    }

    fn resolve_lock(
        &self,
        _backoffer: &CopBackoffer,
        _context: &KvrpcContext,
        locks: Vec<KvrpcLockInfo>,
        hints: tikv_client::txnkv::txnlock::LockHintsInRequest,
        _caller_start_ts: u64,
        _kv_context: &tidb_kv::StatementKvContext,
    ) -> Result<LockRecoveryResult, tikv_client::Error> {
        // client-go `backoffOnLockHintsInRequest` (`ForRead`).
        if locks.iter().any(|lock| {
            hints.resolved.contains(&lock.lock_version) || hints.committed.contains(&lock.lock_version)
        }) {
            self.lock_fast_backoffs.fetch_add(1, Ordering::SeqCst);
        }
        let txn_ids: Vec<_> = locks.iter().map(|lock| lock.lock_version).collect();
        self.resolved.lock().unwrap().push(txn_ids.clone());
        Ok(if self.committed {
            LockRecoveryResult { access_locks: txn_ids, ..Default::default() }
        } else {
            LockRecoveryResult { ignore_locks: txn_ids, ..Default::default() }
        })
    }

    fn backoff_region_miss(&self, _backoffer: &CopBackoffer, reason: String) -> Result<(), tikv_client::Error> {
        self.region_miss_backoffs.lock().unwrap().push(reason);
        Ok(())
    }

    fn backoff_with_max_sleep_txn_lock_fast(
        &self,
        _backoffer: &CopBackoffer,
        _max_sleep_ms: u64,
        _reason: String,
    ) -> Result<(), tikv_client::Error> {
        self.lock_fast_backoffs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn update_buckets_if_needed(&self, region: (u64, u64, u64), request: u64, latest: u64) {
        self.bucket_updates.lock().unwrap().push((region, request, latest));
    }

    fn on_bucket_version_not_match(&self, region: (u64, u64, u64), version: u64, keys: Vec<Vec<u8>>) {
        let mut regions = self.regions.lock().unwrap();
        let cached = regions.iter_mut().find(|cached| cached.region.id == region.0).unwrap();
        cached.buckets = Some(metapb::Buckets { region_id: region.0, version, keys, ..Default::default() });
    }

    fn invalidate_region(&self, region: (u64, u64, u64)) {
        self.invalidated.lock().unwrap().push(region);
    }

    fn check_visibility(&self, start_ts: u64) -> Result<(), tikv_client::Error> {
        tikv_client::tikv::TxnSafePointCache::new(self.safe_point.load(Ordering::SeqCst), std::time::Instant::now())
            .check_visibility(start_ts)
    }
}

fn range(start: &str, end: &str) -> KeyRange {
    KeyRange { start_key: start.as_bytes().to_vec().into(), end_key: end.as_bytes().to_vec().into() }
}

/// A DAG request over `ranges` at timestamp 100.
fn metadata(ranges: &[(&str, &str)]) -> KvRequestMetadata {
    let mut metadata = KvRequestMetadata::default();
    metadata.request_type = RequestType::Dag;
    metadata.store_type = StoreType::TiKv;
    metadata.data = Some(b"dag".to_vec().into());
    metadata.start_ts = 100;
    metadata.concurrency = 1;
    metadata.key_ranges = Some(
        PartitionedKeyRanges::new_non_partitioned(ranges.iter().map(|(start, end)| range(start, end)).collect())
            .into(),
    );
    metadata
}

/// An analyze request that batches up to `size` children with a task.
fn batching(ranges: &[(&str, &str)], size: isize) -> KvRequestMetadata {
    let mut metadata = metadata(ranges);
    metadata.request_type = RequestType::Analyze;
    metadata.store_batch_size = size;
    metadata.allow_batch_task_data_merge = true;
    metadata
}

struct Worker {
    source: NativeCopResponse<MockCopStore>,
    /// Go `it.tasks`.
    tasks: std::collections::VecDeque<RegionTaskEnvelope>,
    backoffer: CopBackoffer,
}

impl Worker {
    /// Go `newCopIteratorWorker` of `BuildCopIterator`'s iterator.
    fn new(store: &Arc<MockCopStore>, metadata: KvRequestMetadata) -> Self {
        Self::with_config(store, metadata, CopRuntimeConfig::default())
    }

    fn with_config(store: &Arc<MockCopStore>, metadata: KvRequestMetadata, config: CopRuntimeConfig) -> Self {
        let request = TransportRequest::new(metadata.clone(), Arc::new(CancelHandle::default()));
        let request = request.bind(tidb_kv::TransportBinding::new()).unwrap();
        let mut source = NativeCopTransport::new(Arc::clone(store), config)
            .build_cop_iterator(&request, metadata)
            .unwrap()
            .unwrap();
        let tasks = std::mem::take(source.remain_tasks_for_test());
        let backoffer = crate::cop_client::new_backoffer_with_vars(Default::default(), 3000, None);
        Self {
            source,
            tasks,
            backoffer: Arc::new(tokio::sync::Mutex::new(backoffer)),
        }
    }

    fn only_task(&mut self) -> RegionTaskEnvelope {
        assert_eq!(self.tasks.len(), 1);
        self.tasks.pop_front().unwrap()
    }

    fn handle(&mut self, task: RegionTaskEnvelope) -> Result<CopTaskResult, NativeCopError> {
        let backoffer = Arc::clone(&self.backoffer);
        self.source.handle_task_once(&backoffer, task)
    }

    fn batched(&self) -> (u64, u64) {
        let shared = &self.source.shared;
        (
            shared.store_batched_num.load(Ordering::Relaxed),
            shared.store_batched_fallback_num.load(Ordering::Relaxed),
        )
    }
}

fn page(data: &str, range: Option<(&str, &str)>, read_bytes: u64) -> CoprocessorResponse {
    CoprocessorResponse {
        data: data.as_bytes().to_vec().into(),
        range: range.map(|(start, end)| CoprocessorKeyRange {
            start: start.as_bytes().to_vec().into(),
            end: end.as_bytes().to_vec().into(),
        }),
        exec_details_v2: Some(Box::new(CoprocessorExecDetailsV2 {
            scan_detail_v2: Some(CoprocessorScanDetailV2 {
                processed_versions_size: read_bytes,
                total_versions_size: read_bytes,
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn read_keys(mut response: CoprocessorResponse, keys: u64) -> CoprocessorResponse {
    let details = response.exec_details_v2.get_or_insert_default();
    details.scan_detail_v2.get_or_insert_default().processed_versions = keys;
    response
}

fn lock(txn_id: u64) -> KvrpcLockInfo {
    KvrpcLockInfo {
        key: b"key".to_vec(),
        primary_lock: b"primary".to_vec(),
        lock_version: txn_id,
        lock_type: tidb_proto::KvrpcOp::PessimisticLock as i32,
        ..Default::default()
    }
}

fn epoch_not_match() -> Option<Box<errorpb::Error>> {
    Some(Box::new(errorpb::Error { epoch_not_match: Some(Default::default()), ..Default::default() }))
}

fn ranges_of(task: &RegionTaskEnvelope) -> Vec<KeyRange> {
    task.ranges.to_ranges()
}

fn data_of(result: &CopTaskResult) -> &[u8] {
    &result.response.as_ref().expect("the task answers").data
}

/// Go `testCoprocessorBacksOffWhenTiKVIgnoresLockHint`, and
/// `BuildCopIterator`'s `resolvedLocks.Put(req.StartTs)`: a read passes over
/// its own transaction's locks from its first send.
#[test]
fn test_coprocessor_backs_off_when_tikv_ignores_lock_hint() {
    for committed in [false, true] {
        let mut store = MockCopStore::new(&[], |request, _| {
            Ok(CoprocessorResponse { locked: (request < 3).then(|| lock(42)), ..Default::default() })
        });
        store.committed = committed;
        let store = Arc::new(store);
        let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
        let mut task = worker.only_task();
        // The first lock is no hint yet; each later answer ignores one.
        for expected_backoffs in 0..=2 {
            let mut result = worker.handle(task).unwrap();
            assert_eq!(store.lock_fast_backoffs.load(Ordering::SeqCst), expected_backoffs);
            assert!(result.response.is_none());
            assert_eq!(result.remains.len(), 1);
            task = result.remains.pop().unwrap();
        }
        let result = worker.handle(task).unwrap();
        assert!(result.response.is_some());
        assert!(result.remains.is_empty());
        let hints = store.sent(|sent| {
            let context = sent.request.context.clone().unwrap();
            (context.resolved_locks, context.committed_locks)
        });
        let hinted = if committed { (vec![100], vec![42]) } else { (vec![42, 100], vec![]) };
        assert_eq!(hints, [(vec![100], vec![]), hinted.clone(), hinted.clone(), hinted]);
        // `SetReplicaReadType(kv.ReplicaReadLeader)` of a task that met a lock.
        assert_eq!(store.sent(|sent| sent.first_read_type), ["", "leader", "leader", "leader"]);
    }
}

/// Go `BuildCopIterator`: a stale read does not pass over its timestamp's own
/// locks, and reads the leader once it met one (`DisableStaleReadMeetLock`).
#[test]
fn a_stale_read_that_meets_a_lock_reads_the_leader() {
    let store = Arc::new(MockCopStore::new(&[], |request, _| {
        Ok(CoprocessorResponse { locked: (request < 1).then(|| lock(42)), ..Default::default() })
    }));
    let mut request = metadata(&[("a", "z")]);
    request.is_staleness = true;
    let mut worker = Worker::new(&store, request);
    let task = worker.only_task();
    let mut result = worker.handle(task).unwrap();
    worker.handle(result.remains.pop().unwrap()).unwrap();
    assert_eq!(
        store.sent(|sent| sent.request.context.clone().unwrap().resolved_locks),
        [vec![], vec![42]]
    );
    assert_eq!(
        store.sent(|sent| (sent.replica_read.stale_read, sent.request.context.as_ref().unwrap().stale_read)),
        [(true, true), (false, false)]
    );
}

/// Go `testCoprocessorBacksOffOncePerResponseForIgnoredLockHints`.
#[test]
fn test_coprocessor_backs_off_once_per_response_for_ignored_lock_hints() {
    for committed in [false, true] {
        for (name, children, parent_txn_id, first_child_txn_id, shared_lock) in [
            ("four children", 4_usize, 0, 42, false),
            ("many children", 64, 0, 42, false),
            ("parent and children", 4, 42, 42, false),
            ("unhinted parent", 4, 41, 42, false),
            ("unhinted first child", 4, 0, 41, false),
            ("different hinted transactions", 4, 0, 43, false),
            ("shared child lock", 4, 0, 42, true),
        ] {
            let splits: Vec<_> = (1..=children).map(|index| format!("{index:08}")).collect();
            let splits: Vec<_> = splits.iter().map(String::as_str).collect();
            let mut store = MockCopStore::new(&splits, move |_, sent| {
                let child_lock = |index: usize| match index {
                    0 if shared_lock => KvrpcLockInfo {
                        shared_lock_infos: vec![lock(41), lock(first_child_txn_id)],
                        ..Default::default()
                    },
                    0 => lock(first_child_txn_id),
                    _ => lock(42),
                };
                Ok(CoprocessorResponse {
                    locked: (parent_txn_id != 0).then(|| lock(parent_txn_id)),
                    batch_responses: sent
                        .request
                        .tasks
                        .iter()
                        .enumerate()
                        .map(|(index, task)| StoreBatchTaskResponse {
                            task_id: task.task_id,
                            locked: Some(child_lock(index)),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
            });
            store.committed = committed;
            let store = Arc::new(store);
            let mut worker = Worker::new(&store, batching(&[("0", "z")], children as isize));
            worker.source.shared.snapshot_locks.lock().unwrap().absorb(&if committed {
                LockRecoveryResult { access_locks: vec![42, 43], ..Default::default() }
            } else {
                LockRecoveryResult { ignore_locks: vec![42, 43], ..Default::default() }
            });
            let task = worker.only_task();
            assert_eq!(task.batch_task_list.len(), children, "{name}");
            let result = worker.handle(task).unwrap();
            assert_eq!(result.remains.len(), children + usize::from(parent_txn_id != 0), "{name}");
            assert_eq!(store.lock_fast_backoffs.load(Ordering::SeqCst), 1, "{name}");
            // Suppressing duplicate hint backoffs must still resolve every lock.
            assert_eq!(
                store.resolved.lock().unwrap().iter().map(Vec::len).sum::<usize>(),
                children + usize::from(parent_txn_id != 0) + usize::from(shared_lock),
                "{name}"
            );
            assert_eq!(worker.batched(), (0, children as u64), "{name}");
        }
    }
}

/// Go `testHandleBatchCopResponseMergedAndUnansweredTasks`.
#[test]
fn test_handle_batch_cop_response_merged_and_unanswered_tasks() {
    let store = Arc::new(MockCopStore::new(&["g", "n", "t"], |_, sent| {
        let ids: Vec<_> = sent.request.tasks.iter().map(|task| task.task_id).collect();
        let details = read_keys(CoprocessorResponse::default(), 7).exec_details_v2;
        Ok(CoprocessorResponse {
            batch_responses: vec![
                StoreBatchTaskResponse {
                    task_id: ids[0],
                    data_merged_into_response: true,
                    exec_details_v2: details,
                    ..Default::default()
                },
                StoreBatchTaskResponse { task_id: ids[1], data: b"inline-task-data".to_vec().into(), ..Default::default() },
            ],
            ..page("parent", None, 0)
        })
    }));
    let mut worker = Worker::new(&store, batching(&[("a", "z")], 3));
    let task = worker.only_task();
    let unanswered = task.batch_task_list[2].task_id;
    let result = worker.handle(task).unwrap();
    assert_eq!(data_of(&result), b"parent");
    let inline: Vec<_> = result.batch_responses.iter().map(|response| response.data.as_ref()).collect();
    assert_eq!(inline, [b"inline-task-data"]);
    let remains: Vec<_> = result.remains.iter().map(|task| task.task_id).collect();
    assert_eq!(remains, [unanswered]);
    assert_eq!(worker.batched(), (2, 1));
    // The merged child's details wait for the reader's close.
    let unconsumed = super::cop_iterator::ReadState::take_unconsumed_stats(worker.source.shared.as_ref());
    let keys: Vec<_> = unconsumed.iter().map(|stats| stats.scan_detail.as_ref().unwrap().processed_keys).collect();
    assert_eq!(keys, [7]);
}

/// Go `handleBatchCopResponse`'s "task id %d not found".
#[test]
fn an_answer_to_no_child_ends_the_read() {
    let store = Arc::new(MockCopStore::new(&["g"], |_, _| {
        Ok(CoprocessorResponse {
            batch_responses: vec![StoreBatchTaskResponse { task_id: 99, ..Default::default() }],
            ..Default::default()
        })
    }));
    let mut worker = Worker::new(&store, batching(&[("a", "z")], 1));
    let task = worker.only_task();
    let error = worker.handle(task).err().unwrap();
    assert_eq!(error.to_string(), "task id 99 not found");
}

/// Go `testHandleBatchCopResponseUpdatesChildBucketsOnVersionNotMatch`: the
/// child's region takes TiKV's buckets, and the child splits at them.
#[test]
fn test_handle_batch_cop_response_updates_child_buckets_on_version_not_match() {
    let store = Arc::new(MockCopStore::new(&["m"], |_, sent| {
        Ok(CoprocessorResponse {
            batch_responses: vec![StoreBatchTaskResponse {
                task_id: sent.request.tasks[0].task_id,
                region_error: Some(Box::new(errorpb::Error {
                    bucket_version_not_match: Some(errorpb::BucketVersionNotMatch {
                        version: 99,
                        keys: vec![b"m".to_vec(), b"q".to_vec(), Vec::new()],
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        })
    }));
    let mut worker = Worker::new(&store, batching(&[("a", "z")], 1));
    let task = worker.only_task();
    assert_eq!(task.batch_task_list[0].buckets_version, 0);
    let result = worker.handle(task).unwrap();
    let remains: Vec<_> = result
        .remains
        .iter()
        .map(|task| (task.region_id, task.buckets_version, ranges_of(task)))
        .collect();
    assert_eq!(remains, [(2, 99, vec![range("m", "q")]), (2, 99, vec![range("q", "z")])]);
}

/// Go `testHandleBatchCopResponseFallbackCountersAfterRegionSplit`: one failed
/// child rebuilds into one task per new region, but is one fallback.
#[test]
fn test_handle_batch_cop_response_fallback_counters_after_region_split() {
    let store = Arc::new(MockCopStore::new(&["f"], |_, sent| {
        Ok(CoprocessorResponse {
            batch_responses: vec![StoreBatchTaskResponse {
                task_id: sent.request.tasks[0].task_id,
                region_error: epoch_not_match(),
                ..Default::default()
            }],
            ..page("parent", None, 0)
        })
    }));
    let mut worker = Worker::new(&store, batching(&[("a", "h")], 1));
    let task = worker.only_task();
    store.split(2, 3, "g");
    let result = worker.handle(task).unwrap();
    assert_eq!(data_of(&result), b"parent");
    let remains: Vec<_> = result.remains.iter().map(|task| (task.region_id, ranges_of(task))).collect();
    assert_eq!(remains, [(2, vec![range("f", "g")]), (3, vec![range("g", "h")])]);
    assert!(result.remains.iter().all(|task| task.batch_task_list.is_empty()));
    assert_eq!(worker.batched(), (0, 1));
}

/// Go `testHandleStoreBatchRegionCacheMiss`: a batch that no store saw is
/// rebuilt whole, batched again; one that a store may have served is
/// reconciled task by task.
#[test]
fn test_handle_store_batch_region_cache_miss() {
    for reached in [false, true] {
        let mut store = MockCopStore::new(&["g", "n", "t"], |_, _| {
            Ok(CoprocessorResponse { region_error: epoch_not_match(), ..Default::default() })
        });
        store.reached = reached;
        let store = Arc::new(store);
        let mut worker = Worker::new(&store, batching(&[("a", "z")], 3));
        assert_eq!(worker.source.shared.metadata.store_batch_size, 0);
        let task = worker.only_task();
        assert_eq!(task.batch_task_list.len(), 3);
        store.split(1, 5, "d");
        let result = worker.handle(task).unwrap();
        let children: Vec<_> = result.remains.iter().map(|task| task.batch_task_list.len()).collect();
        if reached {
            assert_eq!(children, [0, 0, 0, 0, 0]);
            assert_eq!(worker.batched(), (0, 3));
        } else {
            assert_eq!(children, [3, 0]);
            assert_eq!(worker.batched(), (0, 0));
        }
        assert_eq!(worker.source.shared.metadata.store_batch_size, 0);
    }
}

/// client-go answers a send that had no store with a region error of its own:
/// the task goes on from its region miss, not with an error.
#[test]
fn a_region_error_of_the_sender_rebuilds_the_task() {
    let mut store = MockCopStore::new(&[], |request, _| match request {
        0 => Err(tikv_client::Error::RegionError(epoch_not_match().unwrap())),
        _ => Ok(page("rows", None, 0)),
    });
    store.reached = false;
    let store = Arc::new(store);
    let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
    let task = worker.only_task();
    let mut result = worker.handle(task).unwrap();
    assert_eq!(store.region_miss_backoffs.lock().unwrap().len(), 1);
    let result = worker.handle(result.remains.pop().unwrap()).unwrap();
    assert_eq!(data_of(&result), b"rows");
}

/// Go `testStoreBatchCopRPCTimeout`: four regions on one store build one
/// primary task carrying three batched children.
#[test]
fn test_store_batch_cop_rpc_timeout() {
    let timeout_for = |serial: bool, read_timeout_ms: u64| {
        let store = Arc::new(MockCopStore::new(&["g", "n", "t"], |_, _| Ok(Default::default())));
        let mut request = batching(&[("a", "z")], 3);
        request.execute_batch_tasks_serially = serial;
        request.tikv_client_read_timeout_ms = read_timeout_ms;
        let mut worker = Worker::new(&store, request);
        let task = worker.only_task();
        worker.handle(task).unwrap();
        store.sent(|sent| sent.timeout)[0]
    };
    let per_task = Duration::from_secs(90);
    tidb_config::config_tree::config::update_global(|config| {
        config.tikv_client.copr_req_timeout = per_task.as_nanos() as i64;
    });
    // TiKV runs a serial store batch under the top task's deadline.
    assert_eq!(timeout_for(true, 0), per_task * 4);
    assert_eq!(timeout_for(true, 500), Duration::from_secs(2));
    // Concurrently executed children each get their own deadline.
    assert_eq!(timeout_for(false, 0), per_task);
}

/// Go `handleTaskOnce`'s `req.PredictedReadBytes = worker.predictedReadBytes()`
/// (ab7d93b603b, b8214940378): with a byte budget the hint starts at zero --
/// a budget bounds a page and is no prediction -- and then follows the
/// pages read.
#[test]
fn every_rpc_carries_the_shared_ema_prediction_under_a_byte_budget() {
    let hints_for = |size_bytes: u64, paging: bool| {
        let store = Arc::new(MockCopStore::new(&["m"], |request, _| {
            Ok(page("page", (request == 0).then_some(("a", "b")), 4096))
        }));
        let mut request = metadata(&[("a", "z")]);
        request.paging.enabled = paging;
        request.paging.min_size = 2;
        request.paging.max_size = 8;
        request.paging.size_bytes = size_bytes;
        let mut worker = Worker::new(&store, request);
        let first = worker.tasks.pop_front().unwrap();
        let second = worker.tasks.pop_front().unwrap();
        let mut result = worker.handle(first).unwrap();
        worker.handle(result.remains.pop().unwrap()).unwrap();
        worker.handle(second).unwrap();
        store.sent(|sent| sent.predicted_read_bytes)
    };
    for paging in [false, true] {
        assert_eq!(hints_for(4 * 1024 * 1024, paging), [0, 4096, 4096]);
        // Row-count paging alone sends no hint.
        assert_eq!(hints_for(0, paging), [0, 0, 0]);
    }
}

/// Go `handleCopPagingResult`: a page leaves the rest of its task, one step
/// larger, and the page without a range is the last; an error keeps the size.
#[test]
fn a_page_leaves_the_rest_of_its_task() {
    let store = Arc::new(MockCopStore::new(&["m"], |request, _| {
        Ok(match request {
            0 => page("one", Some(("a", "c")), 1),
            1 => CoprocessorResponse { region_error: epoch_not_match(), ..Default::default() },
            _ => page("two", None, 1),
        })
    }));
    let mut request = metadata(&[("a", "b"), ("b1", "e"), ("g", "k")]);
    request.paging.enabled = true;
    request.paging.min_size = 2;
    request.paging.max_size = 8;
    let mut worker = Worker::new(&store, request);
    let task = worker.only_task();
    let untouched = std::ptr::from_ref(&task.ranges[2]);
    let mut result = worker.handle(task).unwrap();
    assert_eq!(data_of(&result), b"one");
    let rest = result.remains.pop().unwrap();
    assert_eq!(ranges_of(&rest), [range("c", "e"), range("g", "k")]);
    // The ranges a page did not reach are not copied.
    assert_eq!(std::ptr::from_ref(&rest.ranges[1]), untouched);
    let mut result = worker.handle(rest).unwrap();
    let rest = result.remains.pop().unwrap();
    assert_eq!(ranges_of(&rest), [range("c", "e"), range("g", "k")]);
    let result = worker.handle(rest).unwrap();
    assert_eq!(data_of(&result), b"two");
    assert!(result.remains.is_empty());
    assert_eq!(store.sent(|sent| sent.request.paging_size), [2, 4, 4]);
}

/// Go `handleCopResponse`: a response of newer buckets is served, and the
/// region cache refreshes the region's.
#[test]
fn a_response_with_newer_buckets_asks_for_a_bucket_refresh() {
    let store = Arc::new(MockCopStore::new(&[], |request, _| {
        Ok(CoprocessorResponse { latest_buckets_version: 7 + request as u64, ..page("rows", None, 0) })
    }));
    store.regions.lock().unwrap()[0].buckets = Some(metapb::Buckets {
        region_id: 1,
        version: 7,
        keys: vec![Vec::new(), Vec::new()],
        ..Default::default()
    });
    for _ in 0..2 {
        let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
        let task = worker.only_task();
        assert_eq!(data_of(&worker.handle(task).unwrap()), b"rows");
    }
    assert_eq!(*store.bucket_updates.lock().unwrap(), [((1, 1, 1), 7, 8)]);
}

/// Go `handleCopOtherError`: stale buckets make TiKV refuse ranges as out of
/// the region, and the retry splits by region only; if that is refused too,
/// a bounded number of retries ends with the refusal.
#[test]
fn a_range_beyond_its_region_is_retried_without_buckets() {
    let store = Arc::new(MockCopStore::new(&[], |_, _| {
        Ok(CoprocessorResponse { other_error: "Request range exceeds bound, mock".to_owned(), ..Default::default() })
    }));
    store.regions.lock().unwrap()[0].buckets = Some(metapb::Buckets {
        region_id: 1,
        version: 7,
        keys: vec![Vec::new(), b"m".to_vec(), Vec::new()],
        ..Default::default()
    });
    let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
    assert_eq!(worker.tasks.len(), 2);
    let mut task = worker.tasks.pop_front().unwrap();
    let error = loop {
        match worker.handle(task) {
            Ok(mut result) => {
                assert_eq!(result.remains.len(), 1);
                task = result.remains.pop().unwrap();
                assert!(task.skip_buckets);
            }
            Err(error) => break error,
        }
    };
    let retries = super::log_fields::MAX_EXCEEDS_BOUND_RETRIES as usize;
    assert_eq!(store.invalidated.lock().unwrap().len(), retries);
    assert_eq!(store.region_miss_backoffs.lock().unwrap().len(), retries);
    assert_eq!(
        error.to_string(),
        "request range exceeds bound persists after bucket-less retry and exceeded retry budget, \
         region_id:1, region_ver:1, store_type:tikv, peer_addr:store1, retry:3/3, \
         error:Request range exceeds bound, mock"
    );
}

/// Go `handleCopCache` over the read's pages: each page has a key of its own,
/// a hit serves the cached data with the cached range, whose keys count.
#[test]
fn a_cached_page_serves_its_data_range_and_keys() {
    let cache = CoprCache::from_config(&CoprocessorCache {
        capacity_mb: 1.0,
        admission_max_ranges: 0,
        admission_max_result_mb: 1.0,
        admission_min_process_ms: 0,
    })
    .unwrap()
    .unwrap();
    let config = || CopRuntimeConfig { shared_cache: Some(cache.clone()), ..CopRuntimeConfig::default() };
    let request = || {
        let mut request = metadata(&[("a", "z")]);
        request.cacheable = true;
        request.paging.enabled = true;
        request.paging.min_size = 2;
        request.paging.max_size = 8;
        request
    };
    let store = Arc::new(MockCopStore::new(&[], |request, _| {
        Ok(match request {
            0 => CoprocessorResponse {
                can_be_cached: true,
                cache_last_version: 9,
                ..read_keys(page("cached-page", Some(("a", "m")), 1), 5)
            },
            _ => page("last-page", None, 1),
        })
    }));
    let mut worker = Worker::with_config(&store, request(), config());
    let task = worker.only_task();
    let mut result = worker.handle(task).unwrap();
    worker.handle(result.remains.pop().unwrap()).unwrap();
    cache.wait();
    assert_eq!(
        store.sent(|sent| (sent.request.is_cache_enabled, sent.request.cache_if_match_version)),
        [(true, 0), (true, 0)]
    );

    let hits = Arc::new(MockCopStore::new(&[], |_, _| {
        Ok(CoprocessorResponse { is_cache_hit: true, ..Default::default() })
    }));
    let mut worker = Worker::with_config(&hits, request(), config());
    let task = worker.only_task();
    let mut result = worker.handle(task).unwrap();
    assert_eq!(data_of(&result), b"cached-page");
    assert_eq!(result.response.as_ref().unwrap().keys_read, 5);
    let rest = result.remains.pop().unwrap();
    assert_eq!(ranges_of(&rest), [range("m", "z")]);
    assert_eq!(hits.sent(|sent| sent.request.cache_if_match_version), [9]);
    // A hit on a page that is not cached is refused.
    assert!(matches!(worker.handle(rest), Err(NativeCopError::Other(_))));
}

/// Go `tidb_max_keys_read`: a task is sent with what the statement has left,
/// at least one key, and not at all once the statement went over.
#[test]
fn a_task_reads_within_the_statements_remaining_keys() {
    let store = Arc::new(MockCopStore::new(&["m"], |_, _| Ok(read_keys(page("rows", None, 0), 5))));
    let counter = Arc::new(AtomicU64::new(3));
    let mut request = metadata(&[("a", "z")]);
    request.max_keys_read = 10;
    request.max_keys_read_counter = Some(Arc::clone(&counter));
    let mut worker = Worker::new(&store, request);
    for scanned in [3, 10, 11] {
        counter.store(scanned, Ordering::Relaxed);
        let task = worker.tasks[0].clone();
        let result = worker.handle(task);
        if scanned > 10 {
            assert!(matches!(result, Err(NativeCopError::MaxKeysRead)));
            continue;
        }
        assert_eq!(result.unwrap().response.unwrap().keys_read, 5);
        // The keys count when the reader takes the response, not here.
        assert_eq!(counter.load(Ordering::Relaxed), scanned);
    }
    assert_eq!(store.sent(|sent| sent.request.max_keys_read), [7, 1]);
}

/// Go `copIterator.pagingTaskIdx`: a paging read numbers its sends from one,
/// over all its tasks.
#[test]
fn paging_sends_are_numbered_over_the_read() {
    let store = Arc::new(MockCopStore::new(&["m"], |request, _| {
        Ok(page("page", (request == 0).then_some(("a", "b")), 1))
    }));
    let mut request = metadata(&[("a", "z")]);
    request.paging.enabled = true;
    request.paging.min_size = 2;
    request.paging.max_size = 8;
    let mut worker = Worker::new(&store, request);
    worker.source.shared.paging_task_idx.store(u32::MAX - 1, Ordering::Relaxed);
    let task = worker.tasks.pop_front().unwrap();
    let rest = worker.handle(task).unwrap().remains.pop().unwrap();
    assert_eq!(rest.paging_task_idx, u32::MAX);
    worker.handle(rest).unwrap();
    assert_eq!(worker.source.shared.paging_task_idx.load(Ordering::Relaxed), 0);
}

/// The sends of one read share its request's bytes.
#[test]
fn every_send_shares_the_requests_bytes() {
    let store = Arc::new(MockCopStore::new(&["m"], |_, _| Ok(Default::default())));
    let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
    while let Some(task) = worker.tasks.pop_front() {
        worker.handle(task).unwrap();
    }
    let data = worker.source.shared.metadata.data.clone().unwrap();
    assert_eq!(
        store.sent(|sent| (sent.region, sent.request.data.as_ptr() == data.as_ptr())),
        [((1, 1, 1), true), ((2, 1, 1), true)]
    );
}

/// Go `handleTaskOnce` ends a task with `errors.Trace(err)`: its RPCs still
/// reach the statement through `CollectUnconsumedCopRuntimeStats`.
#[test]
fn a_failed_sends_stats_are_unconsumed() {
    let store = Arc::new(MockCopStore::new(&[], |_, _| {
        Err(tikv_client::Error::Static(tikv_client::error::StaticError::RegionUnavailable))
    }));
    let mut worker = Worker::new(&store, metadata(&[("a", "z")]));
    let task = worker.only_task();
    let error = QueryResponseError::from(worker.handle(task).err().unwrap());
    assert!(matches!(error, QueryResponseError::Sql { code: 9005, .. }), "{error:?}");
    let unconsumed = super::cop_iterator::ReadState::take_unconsumed_stats(worker.source.shared.as_ref());
    assert_eq!(unconsumed.len(), 1);
    assert_eq!(unconsumed[0].callee_address, "store1");
}

/// Go `handleCopOtherError` and `handleBatchCopOtherError`.
#[test]
fn other_errors_keep_gos_text_and_codes() {
    for child in [false, true] {
        let error_of = |other_error: &'static str| {
            let store = Arc::new(MockCopStore::new(&["m"], move |_, sent| {
                let other_error = other_error.to_owned();
                Ok(if child {
                    let batch_responses = vec![StoreBatchTaskResponse {
                        task_id: sent.request.tasks[0].task_id,
                        other_error,
                        ..Default::default()
                    }];
                    CoprocessorResponse { batch_responses, ..Default::default() }
                } else {
                    CoprocessorResponse { other_error, ..Default::default() }
                })
            }));
            let mut worker = Worker::new(&store, batching(&[("a", "z")], 1));
            let task = worker.only_task();
            QueryResponseError::from(worker.handle(task).err().unwrap())
        };
        assert!(matches!(error_of("boom"), QueryResponseError::Source(message) if message == "other error: boom"));
        assert!(matches!(
            error_of("write conflict, txnStartTS=1"),
            QueryResponseError::Sql { code: tidb_errno::errcode::ErrWriteConflict, message }
                if message == "write conflict, txnStartTS=1"
        ));
    }
}

/// Go `ToTiDBErr`: client-go's sentinels keep TiDB's codes.
#[test]
fn client_errors_keep_gos_codes() {
    use tikv_client::error::StaticError;
    let code_of = |error| match QueryResponseError::from(error) {
        QueryResponseError::Sql { code, .. } => code,
        other => panic!("{other:?}"),
    };
    let client = |error| NativeCopError::Client(tikv_client::Error::Static(error));
    assert_eq!(code_of(client(StaticError::RegionUnavailable)), 9005);
    assert_eq!(code_of(client(StaticError::LockAcquireFailedNoWait)), 3572);
    assert_eq!(code_of(NativeCopError::MaxKeysRead), 8274);
}

/// Go `copIterator.Next`'s `CheckVisibility` goes through `ToTiDBErr`: a read
/// GC has overtaken is `ErrTxnAbortedByGC` (9006) with client-go's text, a
/// stale safe-point cache `ErrPDServerTimeout` (9001).
#[test]
fn visibility_failures_keep_gos_codes() {
    let now = std::time::Instant::now();
    let cache = tikv_client::tikv::TxnSafePointCache::new(450, now);
    let aborted = cache.check_visibility(449).unwrap_err();
    let expected = aborted.to_string();
    let converted = QueryResponseError::from(NativeCopError::Client(aborted));
    assert!(
        matches!(&converted, QueryResponseError::Sql { code: 9006, message } if *message == expected),
        "{converted:?}"
    );
    let stale = cache.check_visibility_at(u64::MAX, now + Duration::from_secs(100)).unwrap_err();
    let stale = QueryResponseError::from(NativeCopError::Client(stale));
    assert!(matches!(stale, QueryResponseError::Sql { code: 9001, .. }), "{stale:?}");
}

/// Go `ingestctrl.TestDoChecksumWithTikv` through `checksum.Executor.Execute`:
/// the worker backoffer must receive the executor's per-request variables.
#[test]
fn a_backoffer_shares_the_requests_variables() {
    let variables = Arc::new(tikv_client::Variables { backoff_weight: 30, ..Default::default() });
    let request = TransportRequest::new(Default::default(), Arc::new(CancelHandle::default()))
        .with_variables(Arc::clone(&variables))
        .bind(tidb_kv::TransportBinding::new())
        .unwrap();
    let backoffer = crate::cop_client::new_backoffer_with_vars(
        Default::default(),
        crate::cop_client::COP_NEXT_MAX_BACKOFF,
        request.variables(),
    );
    assert!(Arc::ptr_eq(backoffer.variables(), &variables));
}

/// Go `handleTaskOnce`'s `tikvrpc.NewReplicaReadRequest` and what it sets on
/// the request, as TiKV receives them.
#[test]
fn a_request_carries_the_statements_context() {
    let store = Arc::new(MockCopStore::new(&[], |_, _| Ok(Default::default())));
    store.regions.lock().unwrap()[0].buckets = Some(metapb::Buckets {
        region_id: 1,
        version: 13,
        keys: vec![Vec::new(), Vec::new()],
        ..Default::default()
    });
    let mut request = metadata(&[("a", "z")]);
    request.schema_version = 7;
    request.connection_id = 9;
    request.connection_alias = "session".to_owned();
    request.is_staleness = true;
    request.replica_read = tidb_kv::ReplicaReadType::Follower;
    request.priority = tidb_kv::Priority::High;
    request.not_fill_cache = true;
    request.task_id = 42;
    request.resource_group_name = "rg1".to_owned();
    request.store_busy_threshold_ns = (i64::from(u32::MAX) + 2) * 1_000_000;
    request.tikv_client_read_timeout_ms = 777;
    request.request_source = tidb_kv::RequestSource {
        internal: true,
        source_type: "stats".into(),
        explicit_source_type: "analyze".to_owned(),
    };
    let config = CopRuntimeConfig {
        ..CopRuntimeConfig::default()
    };
    let mut worker = Worker::with_config(&store, request, config);
    let task = worker.only_task();
    worker.handle(task).unwrap();
    let sent = store.sent.lock().unwrap().pop().unwrap();
    // Go's `uint32(task.busyThreshold.Milliseconds())`.
    assert_eq!(sent.replica_read.busy_threshold_ms, 1);
    assert_eq!(sent.replica_read.read_type, tikv_client::kv::ReplicaReadType::Mixed);
    assert!(sent.replica_read.stale_read);
    assert_eq!(sent.timeout, Duration::from_millis(777));

    let wire = sent.request;
    assert_eq!(wire.tp, RequestType::Dag.raw());
    assert_eq!(wire.data.as_ref(), b"dag");
    assert_eq!((wire.start_ts, wire.schema_ver), (100, 7));
    assert_eq!((wire.connection_id, wire.connection_alias.as_str()), (9, "session"));
    assert_eq!(wire.ranges.len(), 1);

    let context = wire.context.unwrap();
    assert_eq!((context.region_id, context.region_epoch.unwrap().version), (1, 1));
    assert_eq!(context.peer.unwrap().store_id, 1);
    assert_eq!(context.priority as isize, tidb_kv::Priority::High.raw());
    assert!(context.not_fill_cache && context.record_time_stat && context.record_scan_stat);
    assert!(context.stale_read && !context.replica_read);
    assert_eq!((context.task_id, context.busy_threshold_ms, context.buckets_version), (42, 1, 13));
    assert_eq!(context.request_source, "internal_stats_analyze");
    assert_eq!(context.request_origin, tidb_proto::KvrpcRequestOrigin::TiDb as i32);
    assert_eq!(context.resource_control_context.unwrap().resource_group_name, "rg1");
}

/// Go `SendReqCtx(..., getEndPointType(task.storeType), ...)`.
#[test]
fn a_task_goes_to_its_kind_of_store() {
    let config = tidb_config::config_tree::config::retain_global_config();
    for (disaggregated_tiflash, store_type, endpoint_type) in [
        (false, tidb_kv::StoreType::TiKv, tikv_client::EndpointType::TiKv),
        (false, tidb_kv::StoreType::TiFlash, tikv_client::EndpointType::TiFlash),
        (true, tidb_kv::StoreType::TiFlash, tikv_client::EndpointType::TiFlashCompute),
    ] {
        let mut current = (*config).clone();
        current.disaggregated_tiflash = disaggregated_tiflash;
        tidb_config::config_tree::config::store_global_config(current);
        let store = Arc::new(MockCopStore::new(&[], |_, _| Ok(Default::default())));
        let mut request = metadata(&[("a", "z")]);
        request.store_type = store_type;
        let mut worker = Worker::with_config(&store, request, CopRuntimeConfig::default());
        let task = worker.only_task();
        worker.handle(task).unwrap();
        assert_eq!(store.sent(|sent| sent.endpoint_type), [endpoint_type]);
    }
    tidb_config::config_tree::config::store_global_config(config);
}

/// Go `CopClient.Send`: batch and TiDB coprocessor requests have clients of
/// their own.
#[test]
fn requests_of_other_clients_are_refused() {
    let refused = |change: fn(&mut KvRequestMetadata)| {
        let mut request = metadata(&[("a", "z")]);
        change(&mut request);
        let transport = TransportRequest::new(request.clone(), Arc::new(CancelHandle::default()))
            .bind(tidb_kv::TransportBinding::new())
            .unwrap();
        let store = Arc::new(MockCopStore::new(&[], |_, _| Ok(Default::default())));
        NativeCopTransport::new(store, CopRuntimeConfig::default())
            .build_cop_iterator(&transport, request)
            .is_err()
    };
    assert!(!refused(|_| {}));
    assert!(refused(|request| request.batch_cop = true));
    assert!(refused(|request| request.store_type = StoreType::TiDb));
}

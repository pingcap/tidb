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

//! A scripted cluster snapshot over the cluster storage seam, for the tests
//! of the layers built on it.

use std::collections::BTreeMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_kv::Key;

use crate::cluster_storage::*;
use tidb_kv::cluster_storage::{ClusterSnapshot, SnapshotPairs};
use tidb_kv::storage::StorageError;

/// A snapshot that answers from a fixed map and counts what the storage
/// asked it for, so a test can prove a read never reached the cluster.
#[derive(Debug, Default)]
pub struct MockSnapshot {
    /// The snapshot's pairs.
    pub data: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The keys point reads asked for.
    pub gets: Vec<Vec<u8>>,
    /// The ranges scans asked for.
    pub scans: Vec<(Vec<u8>, Vec<u8>)>,
    /// Every pair this snapshot handed back, summed over all scans.
    pub rows_read: usize,
    /// The error every read fails with, when set.
    pub fail_with: Option<StorageError>,
    /// How many point reads were answered.
    pub index_gets: usize,
    /// Fails the point read at that count with the error.
    pub fail_index_get: Option<(usize, StorageError)>,
}

/// A [`MockSnapshot`] its storage and its test share: reads count through
/// the lock, and the test inspects the counts through [`Self::lock`].
#[derive(Debug, Default)]
pub struct SharedMockSnapshot(Mutex<MockSnapshot>);

impl SharedMockSnapshot {
    /// Shares `snapshot`.
    pub fn new(snapshot: MockSnapshot) -> Self {
        Self(Mutex::new(snapshot))
    }

    /// The snapshot, locked, for its counts.
    pub fn lock(&self) -> std::sync::LockResult<tidb_goruntime::sync::MutexGuard<'_, MockSnapshot>> {
        self.0.lock()
    }
}

impl ClusterSnapshot for SharedMockSnapshot {
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.0.lock().unwrap().get(key)
    }

    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.0.lock().unwrap().scan(start, end, limit)
    }
}

impl MockSnapshot {
    fn get(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        if tidb_tablecodec::table_key::is_index_key(key.as_bytes()) {
            self.index_gets += 1;
            if self
                .fail_index_get
                .as_ref()
                .is_some_and(|(at, _)| *at == self.index_gets)
            {
                return Err(self.fail_index_get.take().unwrap().1);
            }
        }
        if let Some(error) = self.fail_with.clone() {
            return Err(error);
        }
        self.gets.push(key.as_bytes().to_vec());
        Ok(self.data.get(key.as_bytes()).cloned())
    }

    fn scan(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        if let Some(error) = self.fail_with.clone() {
            return Err(error);
        }
        self.scans
            .push((start.as_bytes().to_vec(), end.as_bytes().to_vec()));
        let pairs: SnapshotPairs = self
            .data
            .range(start.as_bytes().to_vec()..end.as_bytes().to_vec())
            .take(limit.unwrap_or(usize::MAX))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        // What the cluster actually served, which is the cost a scan pays
        // whether or not the caller goes on to consume it.
        self.rows_read += pairs.len();
        Ok(pairs)
    }
}

/// `bytes` as a key.
pub fn key(bytes: &[u8]) -> Key {
    Key::from_bytes(bytes.to_vec())
}

/// A table storage over a mock snapshot holding `pairs`.
pub fn storage(
    pairs: &[(&[u8], &[u8])],
) -> (
    ClusterTableStorage,
    Arc<SharedMockSnapshot>,
    MutationBuffer,
) {
    let snapshot = Arc::new(SharedMockSnapshot::new(MockSnapshot {
        data: pairs
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect(),
        ..MockSnapshot::default()
    }));
    let buffer = MutationBuffer::new();
    let handle: Arc<dyn ClusterSnapshot> = Arc::clone(&snapshot) as _;
    (
        ClusterTableStorage::new(buffer.clone(), handle),
        snapshot,
        buffer,
    )
}

/// An empty mock store's transaction: [`storage`] over no rows, with the
/// mock store's coprocessor (Go's `mockstore` over unistore) answering its
/// requests from an empty region.
pub fn empty_mock_store() -> ClusterTableStorage {
    storage(&[]).0.with_client(Arc::new(UnistoreCoprocessor::new(|_| Vec::new())))
}

/// Go's mock store coprocessor (`mockstore` over unistore): each request's
/// DAG answered by unistore's cop handler over the rows its source holds at
/// the request's start ts, committed in one transaction (versions 1, 2) the
/// request reads after, with the region layer's scan detail and keys-read
/// charge.
pub struct UnistoreCoprocessor {
    rows: Box<dyn Fn(u64) -> Vec<(Vec<u8>, Vec<u8>)> + Send + Sync>,
}

impl UnistoreCoprocessor {
    /// A coprocessor over the pairs `rows` reads at a start ts.
    pub fn new(rows: impl Fn(u64) -> Vec<(Vec<u8>, Vec<u8>)> + Send + Sync + 'static) -> Self {
        Self { rows: Box::new(rows) }
    }
}

impl std::fmt::Debug for UnistoreCoprocessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnistoreCoprocessor")
    }
}

/// The mock store's one region, which holds every key: the store answers a
/// pushed-down index lookup's table rows from itself (Go unistore's
/// `ExtraDbReaderProvider` over a single local region).
struct OneRegionStore<'s>(&'s tidb_unistore_tikv::mvcc_store::MvccStore);

impl tidb_unistore_dbreader::DbReader for OneRegionStore<'_> {
    fn scan(&self, req: &tidb_unistore_dbreader::ScanReq) -> Vec<tidb_unistore_dbreader::KvPair> {
        tidb_unistore_dbreader::DbReader::scan(self.0, req)
    }

    fn extra_db_reader_provider(&self) -> Option<&dyn tidb_unistore_dbreader::ExtraDbReaderProvider> {
        Some(self)
    }
}

impl tidb_unistore_dbreader::ExtraDbReaderProvider for OneRegionStore<'_> {
    fn locate_extra_region(&self, _key: &[u8]) -> Result<tidb_unistore_dbreader::LocateExtraRegionResult, String> {
        Ok(tidb_unistore_dbreader::LocateExtraRegionResult {
            found: true,
            region: Some(tidb_proto::metapb::Region { id: 1, ..tidb_proto::metapb::Region::default() }),
            peer: Some(tidb_proto::metapb::Peer::default()),
            is_leader: true,
        })
    }

    fn get_extra_db_reader_by_region<'r>(
        &'r self,
        _ctx: &tidb_unistore_dbreader::GetExtraDbReaderContext,
    ) -> Result<Box<dyn tidb_unistore_dbreader::DbReader + 'r>, tidb_proto::errorpb::Error> {
        Ok(Box::new(self.0))
    }
}

/// One coprocessor response, the whole answer in one subset.
struct UnistoreCopResponse(Option<tidb_kv::QueryResultSubset>);

impl tidb_kv::Response for UnistoreCopResponse {
    fn next(&mut self) -> Result<Option<tidb_kv::QueryResultSubset>, tidb_kv::QueryResponseError> {
        Ok(self.0.take())
    }

    fn close(&mut self) -> Result<(), tidb_kv::QueryResponseError> {
        self.0 = None;
        Ok(())
    }
}

impl tidb_kv::Client for UnistoreCoprocessor {
    fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
        let metadata = request.metadata();
        let ranges = metadata
            .key_ranges
            .as_ref()
            .map(|ranges| {
                ranges
                    .partitions()
                    .iter()
                    .flatten()
                    .map(|range| tidb_proto::coprocessor::KeyRange {
                        start: range.start_key.as_bytes().to_vec().into(),
                        end: range.end_key.as_bytes().to_vec().into(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let store = tidb_unistore_tikv::mvcc_store::MvccStore::new();
        let mutations: Vec<tidb_proto::KvrpcMutation> = (self.rows)(metadata.start_ts)
            .into_iter()
            .map(|(key, value)| tidb_proto::KvrpcMutation {
                op: tidb_proto::KvrpcOp::Put as i32,
                key,
                value,
                ..tidb_proto::KvrpcMutation::default()
            })
            .collect();
        if let Some(primary) = mutations.first().map(|mutation| mutation.key.clone()) {
            let keys: Vec<Vec<u8>> = mutations.iter().map(|mutation| mutation.key.clone()).collect();
            store
                .prewrite(&tidb_unistore_tikv::mvcc_store::PrewriteReq {
                    mutations,
                    primary_lock: primary,
                    start_version: 1,
                    ..tidb_unistore_tikv::mvcc_store::PrewriteReq::default()
                })
                .expect("the snapshot's rows prewrite");
            store.commit(&keys, 1, 2).expect("the snapshot's rows commit");
        }
        let response = tidb_unistore_cophandler::handle_cop_request(
            &OneRegionStore(&store),
            &tidb_proto::coprocessor::Request {
                tp: tidb_unistore_cophandler::REQ_TYPE_DAG,
                data: metadata.data.clone().unwrap_or_default(),
                ranges,
                start_ts: 3,
                ..tidb_proto::coprocessor::Request::default()
            },
        );
        if !response.other_error.is_empty() {
            return tidb_kv::CopErrorResponse::boxed(tidb_kv::QueryResponseError::Source(format!(
                "coprocessor other error: {}",
                response.other_error
            )));
        }
        // The region layer's part (Go `copIteratorWorker.collectCopRuntimeStats`
        // and the statement-wide keys-read counter it charges).
        let mut scan = tikv_client::util::ScanDetail::default();
        if let Some(details) = &response.exec_details_v2 {
            scan.merge_from_pb(details.scan_detail_v2.as_ref());
        }
        if let (Some(counter), Ok(keys)) = (&metadata.max_keys_read_counter, u64::try_from(scan.processed_keys)) {
            counter.fetch_add(keys, std::sync::atomic::Ordering::Relaxed);
        }
        Box::new(UnistoreCopResponse(Some(tidb_kv::QueryResultSubset {
            data: response.data.into(),
            runtime: Some(Box::new(tidb_kv::ResponseRuntimeStats {
                scan_detail: Some(scan),
                ..tidb_kv::ResponseRuntimeStats::default()
            })),
        })))
    }

    fn is_request_type_supported(&self, _request_type: i64, _sub_type: i64) -> bool {
        true
    }
}

/// Go's commit of `mutations` for a test: they go into the transaction's
/// MemBuffer, then `Commit(ctx)`.
pub trait CommitMutations {
    /// Stages `mutations` and commits under `ctx`.
    fn commit_mutations(
        self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        call: &tidb_gocontext::Context,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>>;
}

impl<S: crate::transaction::StoreClient> CommitMutations for crate::transaction::client::TikvTxn<S> {
    fn commit_mutations(
        mut self,
        mutations: Vec<tidb_kv::transaction::BufferMutation>,
        call: &tidb_gocontext::Context,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        self.stage_mutations(mutations)?;
        self.commit(call)
    }
}

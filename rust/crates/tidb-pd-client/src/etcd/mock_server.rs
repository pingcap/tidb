//! An in-process etcd v3 server for the client's tests: the KV, Watch and
//! Lease services over one in-memory MVCC store, with an event history that
//! watches replay from their start revision and a compaction point, and
//! leases that expire when they miss their TTL. It runs on its own runtime,
//! so a test can load the I/O runtime under test without slowing the server.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

use tidb_proto::etcdserverpb::compare::{CompareResult, CompareTarget, TargetUnion};
use tidb_proto::etcdserverpb::kv_server::{Kv, KvServer};
use tidb_proto::etcdserverpb::lease_server::{Lease, LeaseServer};
use tidb_proto::etcdserverpb::request_op::Request as Op;
use tidb_proto::etcdserverpb::response_op::Response as OpResponse;
use tidb_proto::etcdserverpb::watch_request::RequestUnion;
use tidb_proto::etcdserverpb::watch_server::{Watch, WatchServer};
use tidb_proto::etcdserverpb::{
    range_request, Compare, DeleteRangeRequest, DeleteRangeResponse, LeaseGrantRequest,
    LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse, LeaseRevokeRequest,
    LeaseRevokeResponse, PutRequest, PutResponse, RangeRequest, RangeResponse, RequestOp,
    ResponseHeader, ResponseOp, TxnRequest, TxnResponse, WatchRequest,
    WatchResponse as PbWatchResponse,
};
use tidb_proto::mvccpb::{event::EventType as PbEventType, Event, KeyValue};
use tokio::sync::{mpsc as async_mpsc, watch};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};

type BoxStream<T> = std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send>>;

struct MockLease {
    ttl: i64,
    expires: Instant,
}

#[derive(Default)]
struct Store {
    revision: i64,
    compacted: i64,
    kvs: BTreeMap<Vec<u8>, KeyValue>,
    history: Vec<Event>,
    leases: HashMap<i64, MockLease>,
    next_lease: i64,
    keep_alives: Vec<(i64, Instant)>,
}

impl Store {
    fn header(&self) -> Option<ResponseHeader> {
        Some(ResponseHeader {
            revision: self.revision,
            ..ResponseHeader::default()
        })
    }

    /// Drops every lease past its TTL, and the keys attached to it.
    fn expire_leases(&mut self) {
        let now = Instant::now();
        let expired: Vec<i64> = self
            .leases
            .iter()
            .filter(|(_, lease)| lease.expires <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            self.revoke(id);
        }
    }

    fn revoke(&mut self, id: i64) -> bool {
        if self.leases.remove(&id).is_none() {
            return false;
        }
        let keys: Vec<Vec<u8>> = self
            .kvs
            .iter()
            .filter(|(_, kv)| kv.lease == id)
            .map(|(key, _)| key.clone())
            .collect();
        if !keys.is_empty() {
            self.revision += 1;
            for key in keys {
                self.delete_one(&key);
            }
        }
        true
    }

    fn in_range(key: &[u8], start: &[u8], end: &[u8]) -> bool {
        if end.is_empty() {
            key == start
        } else if end == [0] {
            key >= start
        } else {
            key >= start && key < end
        }
    }

    fn range(&self, request: &RangeRequest) -> RangeResponse {
        let mut kvs: Vec<KeyValue> = self
            .kvs
            .values()
            .filter(|kv| Self::in_range(&kv.key, &request.key, &request.range_end))
            .cloned()
            .collect();
        if request.sort_target == range_request::SortTarget::Create as i32
            && request.sort_order != range_request::SortOrder::None as i32
        {
            kvs.sort_by_key(|kv| kv.create_revision);
        }
        let count = kvs.len() as i64;
        let mut more = false;
        if request.limit > 0 && kvs.len() as i64 > request.limit {
            kvs.truncate(request.limit as usize);
            more = true;
        }
        RangeResponse {
            header: self.header(),
            kvs,
            more,
            count,
        }
    }

    /// One write at the current (already advanced) revision.
    fn put_one(&mut self, request: &PutRequest) -> Result<(), Status> {
        if request.lease != 0 && !self.leases.contains_key(&request.lease) {
            return Err(Status::not_found("etcdserver: requested lease not found"));
        }
        let revision = self.revision;
        let kv = match self.kvs.get(&request.key) {
            Some(old) => KeyValue {
                key: request.key.clone(),
                create_revision: old.create_revision,
                mod_revision: revision,
                version: old.version + 1,
                value: request.value.clone(),
                lease: request.lease,
            },
            None => KeyValue {
                key: request.key.clone(),
                create_revision: revision,
                mod_revision: revision,
                version: 1,
                value: request.value.clone(),
                lease: request.lease,
            },
        };
        self.kvs.insert(request.key.clone(), kv.clone());
        self.history.push(Event {
            r#type: PbEventType::Put as i32,
            kv: Some(kv),
            prev_kv: None,
        });
        Ok(())
    }

    fn delete_one(&mut self, key: &[u8]) {
        if self.kvs.remove(key).is_some() {
            self.history.push(Event {
                r#type: PbEventType::Delete as i32,
                kv: Some(KeyValue {
                    key: key.to_vec(),
                    mod_revision: self.revision,
                    ..KeyValue::default()
                }),
                prev_kv: None,
            });
        }
    }

    fn delete_range(&mut self, request: &DeleteRangeRequest) -> i64 {
        let keys: Vec<Vec<u8>> = self
            .kvs
            .keys()
            .filter(|key| Self::in_range(key, &request.key, &request.range_end))
            .cloned()
            .collect();
        for key in &keys {
            self.delete_one(key);
        }
        keys.len() as i64
    }

    fn compare(&self, compare: &Compare) -> bool {
        let kv = self.kvs.get(&compare.key);
        let ordering = match (compare.target, &compare.target_union) {
            (t, Some(TargetUnion::CreateRevision(expected))) if t == CompareTarget::Create as i32 => {
                kv.map_or(0, |kv| kv.create_revision).cmp(expected)
            }
            (t, Some(TargetUnion::ModRevision(expected))) if t == CompareTarget::Mod as i32 => {
                kv.map_or(0, |kv| kv.mod_revision).cmp(expected)
            }
            (t, Some(TargetUnion::Version(expected))) if t == CompareTarget::Version as i32 => {
                kv.map_or(0, |kv| kv.version).cmp(expected)
            }
            (t, Some(TargetUnion::Value(expected))) if t == CompareTarget::Value as i32 => {
                let Some(kv) = kv else { return false };
                kv.value.cmp(expected)
            }
            _ => return false,
        };
        match CompareResult::try_from(compare.result) {
            Ok(CompareResult::Equal) => ordering.is_eq(),
            Ok(CompareResult::NotEqual) => ordering.is_ne(),
            Ok(CompareResult::Greater) => ordering.is_gt(),
            Ok(CompareResult::Less) => ordering.is_lt(),
            Err(_) => false,
        }
    }

    fn txn(&mut self, request: &TxnRequest) -> Result<TxnResponse, Status> {
        let succeeded = request.compare.iter().all(|compare| self.compare(compare));
        let ops: &[RequestOp] = if succeeded {
            &request.success
        } else {
            &request.failure
        };
        let writes = ops.iter().any(|op| {
            matches!(op.request, Some(Op::RequestPut(_) | Op::RequestDeleteRange(_)))
        });
        if writes {
            self.revision += 1;
        }
        let mut responses = Vec::new();
        for op in ops {
            let response = match &op.request {
                Some(Op::RequestRange(range)) => OpResponse::ResponseRange(self.range(range)),
                Some(Op::RequestPut(put)) => {
                    self.put_one(put)?;
                    OpResponse::ResponsePut(PutResponse::default())
                }
                Some(Op::RequestDeleteRange(delete)) => {
                    OpResponse::ResponseDeleteRange(DeleteRangeResponse {
                        deleted: self.delete_range(delete),
                        ..DeleteRangeResponse::default()
                    })
                }
                _ => return Err(Status::unimplemented("nested txn")),
            };
            responses.push(ResponseOp {
                response: Some(response),
            });
        }
        Ok(TxnResponse {
            header: self.header(),
            succeeded,
            responses,
        })
    }
}

/// The server's state and its address.
pub(super) struct MockEtcd {
    store: Arc<Mutex<Store>>,
    revisions: watch::Sender<i64>,
    endpoint: String,
    connections: Arc<AtomicUsize>,
    _runtime: tokio::runtime::Runtime,
}

#[derive(Clone)]
struct Services {
    store: Arc<Mutex<Store>>,
    revisions: watch::Sender<i64>,
}

impl Services {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Runs `write` on the store and wakes the watches if it moved the revision.
    fn write<T>(&self, write: impl FnOnce(&mut Store) -> T) -> T {
        let mut store = self.lock();
        store.expire_leases();
        let result = write(&mut store);
        let revision = store.revision;
        drop(store);
        self.revisions.send_replace(revision);
        result
    }
}

impl MockEtcd {
    /// Starts a server on a loopback port, on a runtime of its own.
    pub(super) fn start() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("mock-etcd")
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let store = Arc::new(Mutex::new(Store {
            revision: 1,
            next_lease: 1000,
            ..Store::default()
        }));
        let (revisions, _) = watch::channel(1);
        let services = Services {
            store: Arc::clone(&store),
            revisions: revisions.clone(),
        };
        let connections = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::clone(&connections);
        let incoming = TcpListenerStream::new(listener).map(move |connection| {
            accepted.fetch_add(1, Ordering::AcqRel);
            connection
        });
        runtime.spawn(
            tonic::transport::Server::builder()
                .add_service(KvServer::new(services.clone()))
                .add_service(WatchServer::new(services.clone()))
                .add_service(LeaseServer::new(services))
                .serve_with_incoming(incoming),
        );
        Self {
            store,
            revisions,
            endpoint,
            connections,
            _runtime: runtime,
        }
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// How many connections clients opened to the server.
    pub(super) fn connections(&self) -> usize {
        self.connections.load(Ordering::Acquire)
    }

    fn services(&self) -> Services {
        Services {
            store: Arc::clone(&self.store),
            revisions: self.revisions.clone(),
        }
    }

    /// Etcd's `Compact(revision)`: history before `revision` is gone, and a
    /// watch that starts before it is canceled with the compact revision.
    pub(super) fn compact(&self) -> i64 {
        self.services().write(|store| {
            store.compacted = store.revision;
            let compacted = store.compacted;
            store
                .history
                .retain(|event| event.kv.as_ref().is_some_and(|kv| kv.mod_revision >= compacted));
            compacted
        })
    }

    /// Revokes a lease on the server's side, as an expiry would.
    pub(super) fn revoke(&self, lease: i64) -> bool {
        self.services().write(|store| store.revoke(lease))
    }

    /// When each keep-alive of `lease` arrived.
    pub(super) fn keep_alives(&self, lease: i64) -> Vec<Instant> {
        self.services()
            .lock()
            .keep_alives
            .iter()
            .filter(|(id, _)| *id == lease)
            .map(|(_, at)| *at)
            .collect()
    }

    /// Whether `lease` is still alive (it expires if it missed its TTL).
    pub(super) fn lease_alive(&self, lease: i64) -> bool {
        self.services().write(|store| store.leases.contains_key(&lease))
    }
}

#[tonic::async_trait]
impl Kv for Services {
    async fn range(&self, request: Request<RangeRequest>) -> Result<Response<RangeResponse>, Status> {
        Ok(Response::new(self.lock().range(request.get_ref())))
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        self.write(|store| {
            store.revision += 1;
            let result = store.put_one(request.get_ref());
            if result.is_err() {
                store.revision -= 1;
            }
            result.map(|()| {
                Response::new(PutResponse {
                    header: store.header(),
                    prev_kv: None,
                })
            })
        })
    }

    async fn delete_range(
        &self,
        request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        self.write(|store| {
            store.revision += 1;
            let deleted = store.delete_range(request.get_ref());
            if deleted == 0 {
                store.revision -= 1;
            }
            Ok(Response::new(DeleteRangeResponse {
                header: store.header(),
                deleted,
                prev_kvs: Vec::new(),
            }))
        })
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        self.write(|store| store.txn(request.get_ref()).map(Response::new))
    }
}

#[tonic::async_trait]
impl Lease for Services {
    async fn lease_grant(
        &self,
        request: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        let ttl = request.get_ref().ttl;
        self.write(|store| {
            store.next_lease += 1;
            let id = store.next_lease;
            store.leases.insert(
                id,
                MockLease {
                    ttl,
                    expires: Instant::now() + Duration::from_secs(ttl.max(1) as u64),
                },
            );
            Ok(Response::new(LeaseGrantResponse {
                header: store.header(),
                id,
                ttl,
                error: String::new(),
            }))
        })
    }

    async fn lease_revoke(
        &self,
        request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        self.write(|store| {
            if store.revoke(request.get_ref().id) {
                Ok(Response::new(LeaseRevokeResponse {
                    header: store.header(),
                }))
            } else {
                Err(Status::not_found("etcdserver: requested lease not found"))
            }
        })
    }

    async fn lease_keep_alive(
        &self,
        request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<BoxStream<LeaseKeepAliveResponse>>, Status> {
        let services = self.clone();
        let mut requests = request.into_inner();
        let (sender, receiver) = async_mpsc::channel(16);
        tokio::spawn(async move {
            while let Some(Ok(request)) = requests.next().await {
                let response = services.write(|store| {
                    let now = Instant::now();
                    store.keep_alives.push((request.id, now));
                    let ttl = match store.leases.get_mut(&request.id) {
                        Some(lease) => {
                            lease.expires = now + Duration::from_secs(lease.ttl.max(1) as u64);
                            lease.ttl
                        }
                        None => 0,
                    };
                    LeaseKeepAliveResponse {
                        header: store.header(),
                        id: request.id,
                        ttl,
                    }
                });
                if sender.send(Ok(response)).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

#[tonic::async_trait]
impl Watch for Services {
    async fn watch(
        &self,
        request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<BoxStream<PbWatchResponse>>, Status> {
        let services = self.clone();
        let mut requests = request.into_inner();
        let (sender, receiver) = async_mpsc::channel(16);
        tokio::spawn(async move {
            let mut next_id = 0;
            let mut watches = Vec::new();
            while let Some(Ok(request)) = requests.next().await {
                let Some(RequestUnion::CreateRequest(create)) = request.request_union else {
                    continue;
                };
                next_id += 1;
                watches.push(tokio::spawn(serve_watch(
                    services.clone(),
                    next_id,
                    create.key,
                    create.range_end,
                    create.start_revision,
                    sender.clone(),
                )));
            }
            // The client closed its stream: its watches end with it.
            for watch in watches {
                watch.abort();
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

/// One watch: the created response, then every matching event from its start
/// revision, one response per revision with the store's current revision in
/// its header, until the client goes away.
async fn serve_watch(
    services: Services,
    watch_id: i64,
    key: Vec<u8>,
    range_end: Vec<u8>,
    start_revision: i64,
    sender: async_mpsc::Sender<Result<PbWatchResponse, Status>>,
) {
    let mut revisions = services.revisions.subscribe();
    let (header, compacted, mut next) = {
        let store = services.lock();
        let next = if start_revision > 0 {
            start_revision
        } else {
            store.revision + 1
        };
        (store.header(), store.compacted, next)
    };
    let created = PbWatchResponse {
        header,
        watch_id,
        created: true,
        ..PbWatchResponse::default()
    };
    if sender.send(Ok(created)).await.is_err() {
        return;
    }
    if start_revision > 0 && start_revision < compacted {
        let canceled = PbWatchResponse {
            header: services.lock().header(),
            watch_id,
            canceled: true,
            compact_revision: compacted,
            cancel_reason: "mvcc: required revision has been compacted".to_owned(),
            ..PbWatchResponse::default()
        };
        let _ = sender.send(Ok(canceled)).await;
        return;
    }
    loop {
        // Like etcd's watchable store, every response carries the store's
        // current revision in its header, so a response replayed from
        // history has a header revision past its last event.
        let (current, batches): (i64, Vec<(i64, Vec<Event>)>) = {
            let store = services.lock();
            let mut batches: Vec<(i64, Vec<Event>)> = Vec::new();
            for event in &store.history {
                let Some(kv) = &event.kv else { continue };
                if kv.mod_revision < next || !Store::in_range(&kv.key, &key, &range_end) {
                    continue;
                }
                match batches.last_mut() {
                    Some((revision, events)) if *revision == kv.mod_revision => {
                        events.push(event.clone());
                    }
                    _ => batches.push((kv.mod_revision, vec![event.clone()])),
                }
            }
            next = store.revision + 1;
            (store.revision, batches)
        };
        for (_revision, events) in batches {
            let response = PbWatchResponse {
                header: Some(ResponseHeader {
                    revision: current,
                    ..ResponseHeader::default()
                }),
                watch_id,
                events,
                ..PbWatchResponse::default()
            };
            if sender.send(Ok(response)).await.is_err() {
                return;
            }
        }
        if revisions.changed().await.is_err() {
            return;
        }
    }
}

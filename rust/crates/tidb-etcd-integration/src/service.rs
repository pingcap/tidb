//! The member's gRPC services over its store.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tidb_proto::etcdserverpb::kv_server::Kv;
use tidb_proto::etcdserverpb::lease_server::Lease;
use tidb_proto::etcdserverpb::watch_request::RequestUnion;
use tidb_proto::etcdserverpb::watch_server::Watch;
use tidb_proto::etcdserverpb::{
    CompactionRequest, CompactionResponse, DeleteRangeRequest, DeleteRangeResponse, LeaseGrantRequest,
    LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse, LeaseLeasesRequest, LeaseLeasesResponse,
    LeaseRevokeRequest, LeaseRevokeResponse, LeaseStatus, LeaseTimeToLiveRequest, LeaseTimeToLiveResponse,
    PutRequest, PutResponse, RangeRequest, RangeResponse, TxnRequest, TxnResponse, WatchCreateRequest, WatchRequest,
    WatchResponse,
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::codegen::BoxStream;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};

use crate::store::Store;

/// One etcd member.
#[derive(Default)]
pub(crate) struct Member {
    store: Mutex<Store>,
    streams: AtomicU64,
    /// Told of a lease that may end before the ones known.
    granted: tokio::sync::Notify,
    interceptor: Mutex<Option<Interceptor>>,
    /// The HTTP pages beside gRPC, by path.
    pages: Mutex<HashMap<String, String>>,
}

/// A request a member receives.
#[derive(Clone, Copy, Debug)]
pub enum Call<'a> {
    /// `KV.Range`.
    Range(&'a RangeRequest),
    /// `KV.Put`.
    Put(&'a PutRequest),
    /// `KV.DeleteRange`.
    DeleteRange(&'a DeleteRangeRequest),
    /// `KV.Txn`.
    Txn(&'a TxnRequest),
    /// `Lease.LeaseGrant`.
    LeaseGrant(&'a LeaseGrantRequest),
    /// `Lease.LeaseRevoke`.
    LeaseRevoke(&'a LeaseRevokeRequest),
    /// One request of a `Lease.LeaseKeepAlive` stream.
    LeaseKeepAlive(&'a LeaseKeepAliveRequest),
    /// One watch created on a `Watch.Watch` stream.
    Watch(&'a WatchCreateRequest),
}

/// Sees each request, and the time its caller gives it, before the member
/// serves it; its error is the member's answer.
pub(crate) type Interceptor = Arc<dyn Fn(Call<'_>, Option<Duration>) -> Result<(), Status> + Send + Sync>;

/// The time a caller gives a request: gRPC's `grpc-timeout` header.
fn timeout(metadata: &MetadataMap) -> Option<Duration> {
    let header = metadata.get("grpc-timeout")?.to_str().ok()?;
    let (value, unit) = header.split_at_checked(header.len().checked_sub(1)?)?;
    let value = value.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(value * 3600),
        "M" => Duration::from_secs(value * 60),
        "S" => Duration::from_secs(value),
        "m" => Duration::from_millis(value),
        "u" => Duration::from_micros(value),
        "n" => Duration::from_nanos(value),
        _ => return None,
    })
}

impl Member {
    pub(crate) fn store(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn set_interceptor(&self, interceptor: Option<Interceptor>) {
        *self.interceptor.lock().unwrap_or_else(|error| error.into_inner()) = interceptor;
    }

    pub(crate) fn set_page(&self, path: &str, page: &str) {
        self.pages.lock().unwrap_or_else(|error| error.into_inner()).insert(path.to_owned(), page.to_owned());
    }

    pub(crate) fn page(&self, path: &str) -> Option<String> {
        self.pages.lock().unwrap_or_else(|error| error.into_inner()).get(path).cloned()
    }

    fn intercept(&self, call: Call<'_>, metadata: &MetadataMap) -> Result<(), Status> {
        let interceptor = self.interceptor.lock().unwrap_or_else(|error| error.into_inner()).clone();
        // An interceptor may block, or be a client of this member.
        interceptor.map_or(Ok(()), |intercept| tokio::task::block_in_place(|| intercept(call, timeout(metadata))))
    }

    /// etcd's lessor loop.
    pub(crate) async fn revoke_expired_leases(self: Arc<Self>) {
        loop {
            let next = self.store().revoke_expired();
            match next {
                Some(expiry) => tokio::select! {
                    () = tokio::time::sleep_until(expiry) => {}
                    () = self.granted.notified() => {}
                },
                None => self.granted.notified().await,
            }
        }
    }
}

/// The member as tonic serves it, one per service.
pub(crate) struct Service(pub(crate) Arc<Member>);

#[tonic::async_trait]
impl Kv for Service {
    async fn range(&self, request: Request<RangeRequest>) -> Result<Response<RangeResponse>, Status> {
        self.0.intercept(Call::Range(request.get_ref()), request.metadata())?;
        self.0.store().range(request.get_ref()).map(Response::new)
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        self.0.intercept(Call::Put(request.get_ref()), request.metadata())?;
        self.0.store().put(request.into_inner()).map(Response::new)
    }

    async fn delete_range(
        &self,
        request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        self.0.intercept(Call::DeleteRange(request.get_ref()), request.metadata())?;
        self.0.store().delete_range(request.get_ref()).map(Response::new)
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        self.0.intercept(Call::Txn(request.get_ref()), request.metadata())?;
        self.0.store().txn(request.into_inner()).map(Response::new)
    }

    async fn compact(&self, request: Request<CompactionRequest>) -> Result<Response<CompactionResponse>, Status> {
        let mut store = self.0.store();
        store.compact(request.get_ref().revision)?;
        Ok(Response::new(CompactionResponse {
            header: store.header(),
        }))
    }
}

#[tonic::async_trait]
impl Lease for Service {
    async fn lease_grant(&self, request: Request<LeaseGrantRequest>) -> Result<Response<LeaseGrantResponse>, Status> {
        self.0.intercept(Call::LeaseGrant(request.get_ref()), request.metadata())?;
        let LeaseGrantRequest { ttl, id } = *request.get_ref();
        let mut store = self.0.store();
        let id = store.lease_grant(id, ttl)?;
        self.0.granted.notify_one();
        Ok(Response::new(LeaseGrantResponse {
            header: store.header(),
            id,
            ttl,
            error: String::new(),
        }))
    }

    async fn lease_revoke(
        &self,
        request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        self.0.intercept(Call::LeaseRevoke(request.get_ref()), request.metadata())?;
        let mut store = self.0.store();
        store.lease_revoke(request.get_ref().id)?;
        Ok(Response::new(LeaseRevokeResponse {
            header: store.header(),
        }))
    }

    async fn lease_keep_alive(
        &self,
        request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<BoxStream<LeaseKeepAliveResponse>>, Status> {
        // One answer for each request, for as long as the client asks.
        let metadata = request.metadata().clone();
        let mut requests = request.into_inner();
        let (sender, answers) = tokio::sync::mpsc::unbounded_channel();
        let member = Arc::clone(&self.0);
        tokio::spawn(async move {
            while let Ok(Some(request)) = requests.message().await {
                if let Err(status) = member.intercept(Call::LeaseKeepAlive(&request), &metadata) {
                    let _ = sender.send(Err(status));
                    return;
                }
                let LeaseKeepAliveRequest { id } = request;
                let answer = {
                    let mut store = member.store();
                    LeaseKeepAliveResponse {
                        ttl: store.lease_renew(id),
                        header: store.header(),
                        id,
                    }
                };
                if sender.send(Ok(answer)).is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(UnboundedReceiverStream::new(answers))))
    }

    async fn lease_time_to_live(
        &self,
        request: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        let LeaseTimeToLiveRequest { id, keys } = *request.get_ref();
        let store = self.0.store();
        // etcd answers -1 for a lease it does not have.
        let (granted_ttl, ttl) = store.lease_ttl(id).unwrap_or((0, -1));
        Ok(Response::new(LeaseTimeToLiveResponse {
            header: store.header(),
            id,
            ttl,
            granted_ttl,
            keys: if keys { store.lease_keys(id) } else { Vec::new() },
        }))
    }

    async fn lease_leases(&self, _: Request<LeaseLeasesRequest>) -> Result<Response<LeaseLeasesResponse>, Status> {
        let store = self.0.store();
        Ok(Response::new(LeaseLeasesResponse {
            header: store.header(),
            leases: store.lease_ids().into_iter().map(|id| LeaseStatus { id }).collect(),
        }))
    }
}

#[tonic::async_trait]
impl Watch for Service {
    async fn watch(
        &self,
        request: Request<Streaming<WatchRequest>>,
    ) -> Result<Response<BoxStream<WatchResponse>>, Status> {
        let metadata = request.metadata().clone();
        let mut requests = request.into_inner();
        let (sender, events) = tokio::sync::mpsc::unbounded_channel();
        let stream = self.0.streams.fetch_add(1, Ordering::Relaxed);
        let member = Arc::clone(&self.0);
        tokio::spawn(async move {
            while let Ok(Some(WatchRequest { request_union })) = requests.message().await {
                if let Some(RequestUnion::CreateRequest(create)) = &request_union {
                    if let Err(status) = member.intercept(Call::Watch(create), &metadata) {
                        let _ = sender.send(Err(status));
                        break;
                    }
                }
                let mut store = member.store();
                match request_union {
                    Some(RequestUnion::CreateRequest(create)) => store.watch(stream, create, sender.clone()),
                    Some(RequestUnion::CancelRequest(cancel)) => {
                        store.cancel_watch(stream, cancel.watch_id, &sender);
                    }
                    Some(RequestUnion::ProgressRequest(_)) | None => {
                        let _ = sender.send(Ok(WatchResponse {
                            header: store.header(),
                            watch_id: -1,
                            ..Default::default()
                        }));
                    }
                }
            }
            member.store().close_watch_stream(stream);
        });
        Ok(Response::new(Box::pin(UnboundedReceiverStream::new(events))))
    }
}

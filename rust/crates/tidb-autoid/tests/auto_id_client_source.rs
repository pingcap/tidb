//! Go `autoid` client tests over a local autoid gRPC server.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use autoid::auto_id_alloc_server::{AutoIdAlloc, AutoIdAllocServer};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_autoid::auto_id_client::{AutoIdClient, AutoIdLeader};
use tidb_autoid::cluster_auto_id::SinglePointAlloc;
use tidb_autoid::cluster_auto_id::AutoIdServiceRpcError as Error;
use tidb_autoid::AutoIdCall;
use tidb_pd_client::ClusterSecurity;
use tikv_client::proto::autoid;
use tonic::{Request, Response, Status};

#[derive(Default)]
struct State {
    values: Mutex<HashMap<(i64, i64), i64>>,
    requests: Mutex<Vec<autoid::AutoIdRequest>>,
    rebase_requests: Mutex<Vec<autoid::RebaseRequest>>,
    fail: AtomicUsize,
}
#[derive(Clone)]
struct Service(Arc<State>);
#[tonic::async_trait]
impl AutoIdAlloc for Service {
    async fn alloc_auto_id(
        &self,
        request: Request<autoid::AutoIdRequest>,
    ) -> Result<Response<autoid::AutoIdResponse>, Status> {
        let request = request.into_inner();
        self.0.requests.lock().unwrap().push(request);
        if self.0.fail.swap(0, Ordering::SeqCst) > 0 {
            return Err(Status::unavailable("leader changed"));
        }
        if request.tbl_id == 99 {
            return Ok(Response::new(autoid::AutoIdResponse {
                errmsg: b"service rejected allocation".to_vec(),
                ..Default::default()
            }));
        }
        let mut values = self.0.values.lock().unwrap();
        let value = values.entry((request.db_id, request.tbl_id)).or_default();
        let min = *value;
        if request.n > 0 {
            let first = tidb_autoid::calc_needed_batch_size(
                *value as u64,
                request.n,
                request.increment as u64,
                request.offset as u64,
                request.is_unsigned,
            );
            *value = value.wrapping_add(first as i64);
        }
        Ok(Response::new(autoid::AutoIdResponse {
            min,
            max: *value,
            errmsg: vec![],
        }))
    }
    async fn rebase(
        &self,
        request: Request<autoid::RebaseRequest>,
    ) -> Result<Response<autoid::RebaseResponse>, Status> {
        let request = request.into_inner();
        self.0.rebase_requests.lock().unwrap().push(request);
        let mut values = self.0.values.lock().unwrap();
        let value = values.entry((request.db_id, request.tbl_id)).or_default();
        if request.force
            || tidb_autoid::exceeds(
                request.base as u64,
                *value as u64,
                request.is_unsigned,
            )
        {
            *value = request.base;
        }
        Ok(Response::new(autoid::RebaseResponse::default()))
    }
}
struct Server {
    address: String,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    worker: Option<std::thread::JoinHandle<()>>,
}
impl Server {
    fn start(state: Arc<State>) -> Self {
        let (ready, receive) = mpsc::unbounded();
        let (stop, done) = tokio::sync::oneshot::channel();
        let worker = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    ready
                        .send(listener.local_addr().unwrap().to_string())
                        .unwrap();
                    tonic::transport::Server::builder()
                        .add_service(AutoIdAllocServer::new(Service(state)))
                        .serve_with_incoming_shutdown(
                            tokio_stream::wrappers::TcpListenerStream::new(listener),
                            async {
                                let _ = done.await;
                            },
                        )
                        .await
                        .unwrap();
                });
        });
        Self {
            address: receive.recv().unwrap(),
            stop: Some(stop),
            worker: Some(worker),
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.worker.take().unwrap().join().unwrap();
    }
}
struct Leader {
    addresses: Mutex<Vec<String>>,
    lookups: AtomicUsize,
    paths: Mutex<Vec<String>>,
}
impl AutoIdLeader for Leader {
    fn leader(&self, path: &str) -> Result<Option<String>, Error> {
        self.paths.lock().unwrap().push(path.to_owned());
        let index = self.lookups.fetch_add(1, Ordering::SeqCst);
        let addresses = self.addresses.lock().unwrap();
        Ok(addresses
            .get(index.min(addresses.len().saturating_sub(1)))
            .cloned())
    }
}
fn client(addresses: Vec<String>) -> (Arc<AutoIdClient>, Arc<Leader>) {
    client_of_keyspace(addresses, u32::MAX)
}
fn client_of_keyspace(addresses: Vec<String>, keyspace_id: u32) -> (Arc<AutoIdClient>, Arc<Leader>) {
    let leader = Arc::new(Leader {
        addresses: Mutex::new(addresses),
        lookups: AtomicUsize::new(0),
        paths: Mutex::default(),
    });
    (
        Arc::new(AutoIdClient::for_keyspace(leader.clone(), ClusterSecurity::plaintext(), keyspace_id).unwrap()),
        leader,
    )
}
fn call() -> AutoIdCall {
    AutoIdCall::with_timeout(Duration::from_secs(2))
}

#[test]
fn auto_id_owner_two_nodes_share_service_and_all_table_operations() {
    let state = Arc::new(State::default());
    let server = Server::start(state.clone());
    let (first, lookups) = client(vec![server.address.clone()]);
    let (second, _) = client(vec![server.address.clone()]);
    let a = SinglePointAlloc::new(first.clone(), 1, 2, false, u32::MAX);
    let b = SinglePointAlloc::new(second, 1, 2, false, u32::MAX);
    assert_eq!(a.alloc(&call(), 1, 1, 1).unwrap(), (0, 1));
    assert_eq!(b.alloc(&call(), 1, 1, 1).unwrap(), (1, 2));
    a.rebase(&call(), 100, false).unwrap();
    assert_eq!(b.alloc(&call(), 2, 3, 2).unwrap(), (100, 104));
    assert_eq!(a.alloc(&call(), 0, 1, 1).unwrap(), (104, 104));
    a.rebase(&call(), 10, true).unwrap();
    assert_eq!(b.alloc(&call(), 1, 1, 1).unwrap(), (10, 11));
    let other = SinglePointAlloc::new(first, 1, 3, true, u32::MAX);
    other.rebase(&call(), i64::MIN, false).unwrap();
    assert_eq!(other.alloc(&call(), 1, 1, 1).unwrap().1, i64::MIN + 1);
    assert_eq!(
        lookups.lookups.load(Ordering::SeqCst),
        1,
        "tables share discovery"
    );
    assert!(state
        .requests
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.keyspace == Some(autoid::auto_id_request::Keyspace::KeyspaceId(u32::MAX))));
    assert!(state
        .rebase_requests
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.keyspace.is_none()));
}

#[test]
fn auto_id_owner_recovery_replaces_shared_generation_without_replaying_success() {
    let state = Arc::new(State::default());
    state.fail.store(1, Ordering::SeqCst);
    let old = Server::start(state.clone());
    let new = Server::start(state.clone());
    let (client, leader) = client(vec![old.address.clone(), new.address.clone()]);
    let a = SinglePointAlloc::new(client.clone(), 1, 2, false, u32::MAX);
    let b = SinglePointAlloc::new(client, 1, 3, false, u32::MAX);
    assert_eq!(a.alloc(&call(), 1, 1, 1).unwrap(), (0, 1));
    assert_eq!(b.alloc(&call(), 1, 1, 1).unwrap(), (0, 1));
    assert_eq!(leader.lookups.load(Ordering::SeqCst), 2);
    assert_eq!(state.requests.lock().unwrap().len(), 3);
}

#[test]
fn auto_id_owner_application_error_keeps_discovery_and_is_not_retried() {
    let state = Arc::new(State::default());
    let server = Server::start(state.clone());
    let (client, leader) = client(vec![server.address.clone()]);
    let refused = SinglePointAlloc::new(client.clone(), 1, 99, false, u32::MAX);
    assert!(refused
        .alloc(&call(), 1, 1, 1)
        .unwrap_err()
        .to_string()
        .contains("service rejected allocation"));
    let accepted = SinglePointAlloc::new(client, 1, 2, false, u32::MAX);
    assert_eq!(accepted.alloc(&call(), 1, 1, 1).unwrap(), (0, 1));
    assert_eq!(state.requests.lock().unwrap().len(), 2);
    assert_eq!(leader.lookups.load(Ordering::SeqCst), 1);
}

#[test]
fn auto_id_owner_discovery_deadline_and_cancellation_join() {
    let (client, _) = client(vec![]);
    let alloc = SinglePointAlloc::new(client.clone(), 1, 2, false, u32::MAX);
    let short = AutoIdCall::with_timeout(Duration::from_millis(25));
    assert!(alloc
        .alloc(&short, 1, 1, 1)
        .unwrap_err()
        .to_string()
        .contains("deadline"));
    let canceled = call();
    canceled.cancel();
    assert!(alloc
        .alloc(&canceled, 1, 1, 1)
        .unwrap_err()
        .to_string()
        .contains("canceled"));
    drop(alloc);
    drop(client);
}
#[test]
fn auto_id_owner_sql_kill_interrupts_service_discovery() {
    let (client, leader) = client(vec![]);
    let alloc = Arc::new(SinglePointAlloc::new(client, 1, 2, false, u32::MAX));
    let memory = tidb_variable::mem_quota::StatementMemory::default();
    let call = AutoIdCall::statement(&memory);
    let worker = std::thread::spawn(move || alloc.alloc(&call, 1, 1, 1));
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while leader.lookups.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    memory
        .sql_killer()
        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    assert!(worker.join().unwrap().is_err());
}

/// Go `ClientDiscover.GetClient`: the leader is looked up at
/// `GetAutoIDServiceLeaderEtcdPath(keyspaceID)`. A keyspace's etcd client
/// adds its namespace, which has no trailing slash, before the path.
#[test]
fn the_leader_is_looked_up_at_the_path_of_the_keyspace() {
    let server = Server::start(Arc::default());
    for (keyspace_id, path) in [(u32::MAX, "tidb/autoid/leader"), (5, "/tidb/autoid/leader")] {
        let (client, leader) = client_of_keyspace(vec![server.address.clone()], keyspace_id);
        SinglePointAlloc::new(client, 1, 2, false, keyspace_id).alloc(&call(), 1, 1, 1).unwrap();
        assert_eq!(*leader.paths.lock().unwrap(), [path]);
    }
}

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

//! Process-owned AutoID discovery and gRPC connections (Go ClientDiscover).

use crate::cluster_auto_id::{
    get_auto_id_service_leader_etcd_path, AutoIdServiceAllocRequest, AutoIdServiceRebaseRequest, AutoIdServiceRpc,
    AutoIdServiceRpcError,
};
use tidb_goruntime::proc::GoBlockOn as _;
use std::sync::Arc;
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use crate::AutoIdCall;
use tidb_log::{Field, Value};
use tidb_pd_client::{secure_endpoint, ClusterSecurity, EtcdClient};
use tikv_client::proto::autoid::{self, auto_id_alloc_client::AutoIdAllocClient};
use tonic::transport::Channel;

type Error = AutoIdServiceRpcError;

/// Election lookup shared by every table's allocator.
pub trait AutoIdLeader: Send + Sync + 'static {
    /// The value of the earliest-created key under `path`, or None before
    /// election completes.
    fn leader(&self, path: &str) -> Result<Option<String>, Error>;
}

/// Go WithFirstCreate over the AutoID leader election prefix.
pub struct EtcdAutoIdLeader(pub Arc<EtcdClient>);
impl AutoIdLeader for EtcdAutoIdLeader {
    fn leader(&self, path: &str) -> Result<Option<String>, Error> {
        let entries = self
            .0
            .get_prefix_metadata(path.as_bytes())
            .map_err(|e| Error::Other(e.to_string()))?;
        entries
            .into_iter()
            .min_by_key(|entry| entry.create_revision)
            .map(|entry| String::from_utf8(entry.value).map_err(|e| Error::Other(e.to_string())))
            .transpose()
    }
}

enum Command {
    Alloc(
        AutoIdCall,
        AutoIdServiceAllocRequest,
        mpsc::Sender<Result<(i64, i64), Error>>,
    ),
    Rebase(
        AutoIdCall,
        AutoIdServiceRebaseRequest,
        mpsc::Sender<Result<(), Error>>,
    ),
}

/// One joined runtime and generation-bound channel cache per process.
pub struct AutoIdClient {
    keyspace_id: u32,
    sender: Option<tokio::sync::mpsc::UnboundedSender<Command>>,
    /// The worker, started by the first allocation: only `AUTO_ID_CACHE 1`
    /// tables allocate through the service, so most servers never start it.
    worker: Mutex<Worker>,
}

enum Worker {
    NotStarted(Arc<dyn AutoIdLeader>, ClusterSecurity, tokio::sync::mpsc::UnboundedReceiver<Command>),
    Started(tidb_goruntime::proc::JoinHandle<()>),
    Stopped,
}
impl std::fmt::Debug for AutoIdClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoIdClient").finish_non_exhaustive()
    }
}

struct Discovery {
    leader: Arc<dyn AutoIdLeader>,
    leader_path: &'static str,
    security: ClusterSecurity,
    cached: tokio::sync::Mutex<DiscoveryState>,
}
#[derive(Default)]
struct DiscoveryState {
    generation: u64,
    channel: Option<Channel>,
    // Keep one bounded etcd lookup alive across callers that abandon their wait.
    // Cancellation must not enqueue a fresh blocking lookup per SQL statement.
    lookup: Option<tokio::task::JoinHandle<Result<Option<String>, Error>>>,
}
impl Discovery {
    async fn client(&self) -> Result<(u64, AutoIdAllocClient<Channel>), Error> {
        let mut held = self.cached.lock().await;
        if let Some(channel) = &held.channel {
            return Ok((held.generation, AutoIdAllocClient::new(channel.clone())));
        }
        let mut delay = Duration::from_millis(5);
        let address = loop {
            if held.lookup.is_none() {
                let leader = self.leader.clone();
                let path = self.leader_path;
                held.lookup = Some(tokio::task::spawn_blocking(move || leader.leader(path)));
            }
            let result = held.lookup.as_mut().expect("lookup installed").await;
            held.lookup = None;
            let result = result.map_err(|e| Error::Other(e.to_string()))??;
            if let Some(address) = result {
                break address;
            }
            delay = (delay * 2).min(Duration::from_millis(100));
            tokio::time::sleep(delay).await;
        };
        let endpoint = secure_endpoint(&address, &self.security).map_err(|e| Error::Other(e.to_string()))?;
        log_client("connect to leader", Field::new("addr", Value::Str(address)));
        let channel = endpoint.connect_lazy();
        held.channel = Some(channel.clone());
        Ok((held.generation, AutoIdAllocClient::new(channel)))
    }

    /// Go `ClientDiscover.resetConn`: only the first failure of a connection
    /// resets it.
    async fn reset_conn(&self, generation: u64, reason: &str) {
        let mut held = self.cached.lock().await;
        if held.generation != generation {
            return;
        }
        held.generation = held.generation.wrapping_add(1);
        held.channel = None;
        drop(held);
        log_client("reset grpc connection", Field::new("reason", Value::Str(reason.to_owned())));
        tidb_metrics::meta::AUTOID_CLIENT_CONN_RESET.inc();
    }

    /// A failed RPC as grpc-go words it.
    async fn rpc_error(&self, call: &AutoIdCall, generation: u64, status: tonic::Status) -> Error {
        let error = tikv_client::Error::from(status).to_string();
        if call.cancellation().err().is_none() {
            self.reset_conn(generation, &error).await;
        }
        Error::Rpc(error)
    }

    async fn alloc(
        &self,
        call: &AutoIdCall,
        request: AutoIdServiceAllocRequest,
    ) -> Result<(i64, i64), Error> {
        let (generation, mut client) = self.client().await?;
        let response = client
            .alloc_auto_id(autoid::AutoIdRequest {
                db_id: request.db_id,
                tbl_id: request.table_id,
                is_unsigned: request.unsigned,
                n: request.n,
                increment: request.increment,
                offset: request.offset,
                keyspace: Some(autoid::auto_id_request::Keyspace::KeyspaceId(
                    request.keyspace_id,
                )),
            })
            .await;
        match response {
            Ok(response) => {
                let response = response.into_inner();
                if !response.errmsg.is_empty() {
                    return Err(Error::Service(
                        String::from_utf8_lossy(&response.errmsg).into_owned(),
                    ));
                }
                Ok((response.min, response.max))
            }
            Err(status) => Err(self.rpc_error(call, generation, status).await),
        }
    }

    async fn rebase(
        &self,
        call: &AutoIdCall,
        request: AutoIdServiceRebaseRequest,
    ) -> Result<(), Error> {
        let (generation, mut client) = self.client().await?;
        let response = client
            .rebase(autoid::RebaseRequest {
                db_id: request.db_id,
                tbl_id: request.table_id,
                is_unsigned: request.unsigned,
                base: request.new_base,
                force: request.force,
                // Go's singlePointAlloc.rebaseRPC omits it; a multi-keyspace
                // node serves several.
                keyspace: Some(autoid::rebase_request::Keyspace::KeyspaceId(request.keyspace_id)),
            })
            .await;
        match response {
            Ok(response) => {
                let response = response.into_inner();
                if !response.errmsg.is_empty() {
                    return Err(Error::Service(
                        String::from_utf8_lossy(&response.errmsg).into_owned(),
                    ));
                }
                Ok(())
            }
            Err(status) => Err(self.rpc_error(call, generation, status).await),
        }
    }
}

fn log_client(message: &str, field: Field) {
    tidb_logutil::bg_logger().info(message, &[Field::new("category", Value::Str("autoid client".to_owned())), field]);
}

/// Go's gRPC call under `ctx`: the reply, or `ctx.Err()` once the context
/// ends first.
async fn bounded<T>(
    call: &AutoIdCall,
    future: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::pin!(future);
    loop {
        // `cancellation` trips the context when the statement was killed;
        // the killer is a polled flag (Go `sqlkiller`), so a statement call
        // looks again every few milliseconds.
        let ctx = call.cancellation();
        tokio::select! {
            result = &mut future => return result,
            () = ctx.done_async() => {
                let error = ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled);
                return Err(Error::Rpc(tikv_client::Error::from(match error {
                    tidb_gocontext::CtxError::Canceled => tonic::Status::cancelled(error.to_string()),
                    tidb_gocontext::CtxError::DeadlineExceeded => tonic::Status::deadline_exceeded(error.to_string()),
                }).to_string()));
            }
            () = tokio::time::sleep(Duration::from_millis(5)), if call.watches_killer() => {}
        }
    }
}

impl AutoIdClient {
    /// Starts the process owner without dialing until the first allocation.
    pub fn new(leader: Arc<dyn AutoIdLeader>, security: ClusterSecurity) -> Result<Self, Error> {
        Self::for_keyspace(leader, security, u32::MAX)
    }

    /// Bind the client to the same store codec as the AutoID service.
    pub fn for_keyspace(leader: Arc<dyn AutoIdLeader>, security: ClusterSecurity, keyspace_id: u32) -> Result<Self, Error> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        Ok(Self {
            keyspace_id,
            sender: Some(sender),
            worker: Mutex::new(Worker::NotStarted(leader, security, receiver)),
        })
    }

    /// Starts the worker on the first command.
    fn start(&self) -> Result<(), Error> {
        let mut worker = self.worker.lock().map_err(|_| Error::Other("AutoID worker poisoned".into()))?;
        let Worker::NotStarted(..) = &*worker else {
            return Ok(());
        };
        let Worker::NotStarted(leader, security, receiver) = std::mem::replace(&mut *worker, Worker::Stopped) else {
            unreachable!("checked above");
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| Error::Other(e.to_string()))?;
        let discovery = Discovery {
            leader,
            leader_path: get_auto_id_service_leader_etcd_path(self.keyspace_id),
            security,
            cached: tokio::sync::Mutex::new(DiscoveryState::default()),
        };
        let handle = tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
            .name("tidb-autoid".into()), move || run_worker(&runtime, discovery, receiver))
            .map_err(|e| Error::Other(e.to_string()))?;
        *worker = Worker::Started(handle);
        Ok(())
    }

    fn send(&self, command: Command) -> Result<(), Error> {
        self.start()?;
        self.sender
            .as_ref()
            .ok_or_else(|| Error::Other("AutoID client closed".into()))?
            .send(command)
            .map_err(|_| Error::Other("AutoID client closed".into()))
    }
}

fn run_worker(
    runtime: &tokio::runtime::Runtime,
    discovery: Discovery,
    mut receiver: tokio::sync::mpsc::UnboundedReceiver<Command>,
) {
    runtime.go_block_on(async move {
        let discovery = Arc::new(discovery);
        let mut requests = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                command = receiver.recv() => {
                    let Some(command) = command else { break; };
                    let discovery = discovery.clone();
                    requests.spawn(async move {
                        match command {
                            Command::Alloc(call, request, reply) => { let _ = reply.send(bounded(&call, discovery.alloc(&call,request)).await); }
                            Command::Rebase(call, request, reply) => { let _ = reply.send(bounded(&call, discovery.rebase(&call,request)).await); }
                        }
                    });
                }
                _ = requests.join_next(), if !requests.is_empty() => {},
            }
        }
        requests.abort_all();
        while requests.join_next().await.is_some() {}
    });
}
impl Drop for AutoIdClient {
    fn drop(&mut self) {
        self.sender.take();
        let worker = std::mem::replace(self.worker.get_mut().expect("AutoID worker poisoned"), Worker::Stopped);
        if let Worker::Started(worker) = worker {
            let _ = worker.join();
        }
    }
}
impl AutoIdServiceRpc for AutoIdClient {
    fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    fn alloc_auto_id(
        &self,
        call: &AutoIdCall,
        request: AutoIdServiceAllocRequest,
    ) -> Result<(i64, i64), Error> {
        let (reply, receive) = mpsc::unbounded();
        self.send(Command::Alloc(call.clone(), request, reply))?;
        receive
            .recv()
            .map_err(|_| Error::Other("AutoID client closed".into()))?
    }
    fn rebase(
        &self,
        call: &AutoIdCall,
        request: AutoIdServiceRebaseRequest,
    ) -> Result<(), Error> {
        let (reply, receive) = mpsc::unbounded();
        self.send(Command::Rebase(call.clone(), request, reply))?;
        receive
            .recv()
            .map_err(|_| Error::Other("AutoID client closed".into()))?
    }
}

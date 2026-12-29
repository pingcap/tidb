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

//! Go's status-port TiKV service for local KILL and shared cluster-table readers.
use prost::Message;
use std::{pin::Pin, sync::Arc};
use tidb_datatype::SessionTimeZone;
use tidb_proto::{coprocessor, tikvpb, tipb};
use tidb_session::{Session};
use tidb_privilege::PrivilegeRegistry;
use tidb_sessmgr::ProcessRegistry;

type ReplyStream<T> = Pin<Box<dyn futures::Stream<Item = Result<T, tonic::Status>> + Send>>;

/// Design §6.8: a node serving several keyspaces publishes this one status
/// port in every keyspace's server info, and this service answers for its
/// configured keyspace (its process list, statement summary, slow log). A
/// request names no keyspace, so it is answered only when its user carries
/// the configured keyspace's prefix; a request with no user (a remote KILL)
/// or another keyspace's user is refused, until peer requests name their
/// keyspace (status port multiplexing, phase 3f).
fn refuse_other_keyspaces(dag: &tipb::DagRequest) -> Result<(), String> {
    if !tidb_keyspace::is_multi_keyspace_mode() {
        return Ok(());
    }
    let configured = tidb_keyspace::get_keyspace_name_by_settings();
    let user = dag.user.as_ref().and_then(|user| user.user_name.as_deref()).unwrap_or("");
    if tidb_keyspace::keyspace_of_user(user) == Some(configured.as_str()) {
        return Ok(());
    }
    Err("a multi-keyspace node answers peer requests of its configured keyspace's users only".to_owned())
}

/// Runs one statement on this instance alone, as Go's remote-origin plans do.
pub(crate) type BroadcastQueryRunner = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Borrows the node's process and privilege owners; never redispatches to peers.
#[derive(Clone)]
pub struct PeerService {
    session_factory: Arc<dyn Fn() -> Result<Session, String> + Send + Sync>,
    processes: ProcessRegistry,
    privileges: PrivilegeRegistry,
    cluster_peer: Option<Arc<tidb_executor::cluster_peer::ClusterPeerClient>>,
    server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    broadcast_query: Option<BroadcastQueryRunner>,
}

impl PeerService {
    /// `session_factory` opens a session on the node's store for each
    /// request, as Go's `rpcServer.createSession` does.
    pub(crate) fn new(
        session_factory: Arc<dyn Fn() -> Result<Session, String> + Send + Sync>,
        processes: ProcessRegistry,
        privileges: PrivilegeRegistry,
        server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    ) -> Self {
        Self {
            session_factory,
            processes,
            privileges,
            cluster_peer: None,
            server_info,
            broadcast_query: None,
        }
    }

    /// Supplies the internal SQL session that runs a received broadcast
    /// statement on this instance (Go `IsFromRemote` plans).
    pub(crate) fn with_broadcast_query_runner(mut self, runner: BroadcastQueryRunner) -> Self {
        self.broadcast_query = Some(runner);
        self
    }

    /// Borrows the existing outgoing fleet independently of metadata projection.
    pub(crate) fn with_cluster_peer_client(
        mut self,
        peer: Option<Arc<tidb_executor::cluster_peer::ClusterPeerClient>>,
    ) -> Self {
        self.cluster_peer = peer;
        self
    }

    #[cfg(test)]
    fn handle(&self, request: coprocessor::Request) -> coprocessor::Response {
        self.handle_cop_request(request, "")
    }

    /// Go `rpcServer.handleCopRequest`; `source_addr` is the caller's IP, Go's
    /// `SessionVars.SourceAddr`.
    fn handle_cop_request(&self, request: coprocessor::Request, source_addr: &str) -> coprocessor::Response {
        // Go `copHandlerCtx`: the work done here names the statement the
        // request came from.
        let mut ctx = tikv_client::trace::TraceContext::new();
        if let Some(source) = request.context.as_ref().and_then(|context| context.source_stmt.as_ref()) {
            ctx = ctx.with_source_stmt(tikv_client::proto::kvrpcpb::SourceStmt {
                connection_id: source.connection_id,
                session_alias: source.session_alias.clone(),
                ..Default::default()
            });
        }
        let execute = || tikv_client::trace::with_trace_context_blocking(ctx, || self.execute(request, source_addr));
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(execute)) {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => error_response(error),
            Err(panic) => {
                tidb_logutil::bg_logger().warn(
                    "panic when RPC server handing coprocessor",
                    &[
                        tidb_logutil::panic_field("r", &*panic),
                        tidb_log::Field::new(
                            "stack trace",
                            tidb_log::Value::Str(std::backtrace::Backtrace::force_capture().to_string()),
                        ),
                    ],
                );
                error_response(format!(
                    "panic when RPC server handing coprocessor, stack:{}",
                    tidb_logutil::panic_text(&*panic)
                ))
            }
        }
    }

    /// Go `CoprocessorDAGHandler.HandleRequest` (`buildDAGExecutor`, then
    /// the plan's executors and `buildUnaryResponse`).
    fn execute(&self, request: coprocessor::Request, source_addr: &str) -> Result<coprocessor::Response, String> {
        if request.tp != tidb_kv::REQ_TYPE_DAG {
            return Err(format!("unsupported request type {}", request.tp));
        }
        let dag = tipb::DagRequest::decode(request.data.as_ref()).map_err(|e| e.to_string())?;
        refuse_other_keyspaces(&dag)?;
        // Go `rpcServer.handleCopRequest` serves every request on a fresh
        // session over the node's store (`createSession`).
        let mut session = (self.session_factory)()?;
        if let Some(user) = &dag.user {
            let name = user.user_name.as_deref().unwrap_or("");
            let host = user.user_host.as_deref().unwrap_or("");
            // `user_host` keeps the wire's old meaning, the client's host:
            // it is resolved to the authenticated account here.
            // Go `privileges.SkipWithGrant`.
            let skip_with_grant = tidb_config::config_tree::config::get_global_config().security.skip_grant_table;
            let (auth_user, auth_host) = if skip_with_grant {
                session.enable_privilege_bypass();
                (name.to_owned(), host.to_owned())
            } else {
                self.privileges.log_ensure_active_user(name);
                self.privileges
                    .match_identity(name, host, false, tidb_session::domain::configured_user_store::lookup_addr)
                    .ok_or_else(|| format!("cannot resolve identity {name}@{host} for cluster request"))?
            };
            session.set_user(tidb_parser::auth::UserIdentity::authenticated(name, host, &auth_user, &auth_host));
        }
        session.attach_privileges(self.privileges.clone());
        if let Some(peer) = &self.cluster_peer {
            session.set_cluster_peer_client(Arc::clone(peer));
        }
        if let Some(info) = &self.server_info {
            session.set_server_info_syncer(info.clone());
        }
        // Go ConstructTimeZone prefers the name to the offset, including System.
        let zone = SessionTimeZone::from(
            tidb_timeutil::construct_time_zone(
                dag.time_zone_name.as_deref().unwrap_or(""),
                dag.time_zone_offset.unwrap_or(0) as i32,
            )
            .map_err(|e| e.to_string())?,
        );
        // Go `core.NewPBPlanBuilder(sctx, is, req.Ranges).Build(executors)`.
        let ctx = tidb_sessionctx::StmtContext::for_query()
            .init_from_pb_flag_and_tz(dag.flags.unwrap_or(0), zone.clone());
        let plan = tidb_executor::coprocessor::PBPlanBuilder::new(&ctx, &request.ranges)
            .build(&dag.executors)?;
        let result = match &plan.node {
            tidb_executor::coprocessor::PbPlanNode::Kill(kill) => {
                let config = tidb_config::config_tree::config::get_global_config();
                if config.enable_global_kill || config.compatible_kill_query {
                    let (connection, query) = (kill.conn_id.unwrap_or(0), kill.query.unwrap_or(false));
                    // Go `executeKillStmt`'s `e.IsFromRemote` arm.
                    if config.enable_global_kill {
                        tidb_logutil::bg_logger().info(
                            "Killing connection in current instance redirected from remote TiDB",
                            &[
                                tidb_log::Field::new("conn", tidb_log::Value::U64(connection)),
                                tidb_log::Field::new("query", tidb_log::Value::Bool(query)),
                                tidb_log::Field::new("sourceAddr", tidb_log::Value::Str(source_addr.to_owned())),
                            ],
                        );
                    }
                    tidb_executor::admin::kill_by_sql_stmt(&self.processes, connection, query, config.enable_global_kill);
                }
                tidb_executor::coprocessor::build_unary_response(&dag, &[], &[], &zone)?
            }
            tidb_executor::coprocessor::PbPlanNode::BroadcastQuery(query) => {
                check_broadcast_query(query)?;
                let runner = self
                    .broadcast_query
                    .as_ref()
                    .ok_or("broadcast query execution is not installed")?;
                runner(query)?;
                tidb_executor::coprocessor::build_unary_response(&dag, &[], &[], &zone)?
            }
            // The handler reads outside any statement, over a committed
            // snapshot of its own.
            _ => session
                .with_committed_snapshot(|session| {
                    tidb_executor::coprocessor::CoprocessorDagHandler::handle_cop_plan(
                        session,
                        &dag,
                        &plan,
                        Some(&self.processes),
                        &zone,
                    )
                })
                .map_err(|error| error.to_string())??,
        };
        Ok(coprocessor::Response {
            data: result.encode_to_vec().into(),
            ..Default::default()
        })
    }
}

/// Go `PBPlanBuilder.pbToBroadcastQuery`: only `ADMIN RELOAD BINDINGS`,
/// `FLUSH STATS_DELTA` and `REFRESH STATS` may arrive this way. Go's
/// `ast.AdminStmt` is every statement spelled `ADMIN ...`.
fn check_broadcast_query(query: &str) -> Result<(), String> {
    let stmt = tidb_parser::parse(query).map_err(|error| error.compatibility_message(query))?;
    let tidb_ast::Stmt::Admin(admin) = &stmt else {
        return Err(format!("unexpected statement {query} in broadcast query"));
    };
    let spelled_admin = stmt
        .restore()
        .get(..6)
        .is_some_and(|word| word.eq_ignore_ascii_case("ADMIN "));
    match &**admin {
        tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::Bindings) => Ok(()),
        tidb_ast::AdminStmt::Flush(flush) => match flush.target {
            tidb_ast::FlushStmtType::StatsDelta { .. } => Ok(()),
            _ => Err(format!(
                "unexpected flush statement {query} in broadcast query"
            )),
        },
        tidb_ast::AdminStmt::RefreshStats(_) => Ok(()),
        _ if spelled_admin => Err(format!(
            "unexpected admin statement {query} in broadcast query"
        )),
        _ => Err(format!("unexpected statement {query} in broadcast query")),
    }
}

/// The IP of Go `peer.FromContext(ctx)`.
fn source_addr<T>(request: &tonic::Request<T>) -> String {
    request
        .extensions()
        .get::<crate::user_admin_handler::StatusPeer>()
        .and_then(|peer| peer.remote_addr.parse::<std::net::SocketAddr>().ok())
        .map(|addr| addr.ip().to_string())
        .unwrap_or_default()
}

fn error_response(error: String) -> coprocessor::Response {
    coprocessor::Response {
        other_error: error,
        ..Default::default()
    }
}

/// Go `rpcServer.createSession` in Go's tests: every request opens a fresh
/// session on `store`'s domain.
#[cfg(test)]
pub(crate) fn store_sessions(
    store: &Session,
) -> Arc<dyn Fn() -> Result<Session, String> + Send + Sync> {
    let catalog = store.shared_catalog();
    Arc::new(move || Ok(Session::with_catalog(catalog.clone())))
}

impl PeerService {
    /// [`Self::handle`] on a thread of its own, outside the server's async
    /// runtime. Go serves each RPC on its own goroutine, which may block; a
    /// request here can run a statement (a broadcast query) whose store
    /// calls block on the store's own runtime, which refuses to run inside
    /// another runtime's context -- a `spawn_blocking` thread included.
    async fn handle_blocking(
        &self,
        request: tonic::Request<coprocessor::Request>,
    ) -> Result<coprocessor::Response, tonic::Status> {
        let service = self.clone();
        let source_addr = source_addr(&request);
        let request = request.into_inner();
        let (respond, response) = tokio::sync::oneshot::channel();
        tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
            .name("peer-coprocessor".into()), move || {
                let _ = respond.send(service.handle_cop_request(request, &source_addr));
            })
            .map_err(|error| tonic::Status::internal(error.to_string()))?;
        response
            .await
            .map_err(|_| tonic::Status::internal("the peer coprocessor handler panicked"))
    }
}

#[tonic::async_trait]
impl tikvpb::tikv_server::Tikv for PeerService {
    async fn coprocessor(
        &self,
        request: tonic::Request<coprocessor::Request>,
    ) -> Result<tonic::Response<coprocessor::Response>, tonic::Status> {
        Ok(tonic::Response::new(self.handle_blocking(request).await?))
    }

    async fn coprocessor_stream(
        &self,
        request: tonic::Request<coprocessor::Request>,
    ) -> Result<tonic::Response<ReplyStream<coprocessor::Response>>, tonic::Status> {
        let response = self.handle_blocking(request).await?;
        let responses = if response.other_error.is_empty() {
            let select = tipb::SelectResponse::decode(response.data)
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            select
                .chunks
                .into_iter()
                .map(|chunk| {
                    Ok(coprocessor::Response {
                        data: tipb::StreamResponse {
                            data: Some(chunk.encode_to_vec().into()),
                            ..Default::default()
                        }
                        .encode_to_vec()
                        .into(),
                        ..Default::default()
                    })
                })
                .collect()
        } else {
            vec![Ok(response)]
        };
        Ok(tonic::Response::new(Box::pin(futures::stream::iter(
            responses,
        ))))
    }

    /// Go `rpcServer.ReportMPPTaskStatus`.
    async fn report_mpp_task_status(
        &self,
        request: tonic::Request<tidb_proto::mpp::ReportTaskStatusRequest>,
    ) -> Result<tonic::Response<tidb_proto::mpp::ReportTaskStatusResponse>, tonic::Status> {
        Ok(tonic::Response::new(
            tidb_executor::mppcoordmanager::INSTANCE_MPP_COORDINATOR_MANAGER.report_status(request.get_ref()),
        ))
    }

    async fn batch_commands(
        &self,
        request: tonic::Request<tonic::Streaming<tikvpb::BatchCommandsRequest>>,
    ) -> Result<tonic::Response<ReplyStream<tikvpb::BatchCommandsResponse>>, tonic::Status> {
        let service = self.clone();
        let source_addr = source_addr(&request);
        let mut input = request.into_inner();
        Ok(tonic::Response::new(Box::pin(async_stream::try_stream! {
            while let Some(batch) = input.message().await? {
                // The generated transport represents nested commands as opaque
                // bytes. Decode the whole supported batch before any effects,
                // just as Go's protobuf decoder does before invoking the handler.
                enum Command { Cop(coprocessor::Request), Empty(u64) }
                let commands = batch.requests.into_iter().map(|request| {
                    use tikvpb::batch_commands_request::request::Cmd;
                    match request.cmd {
                        Some(Cmd::Coprocessor(data)) => coprocessor::Request::decode(data).map(Command::Cop),
                        Some(Cmd::Empty(data)) => tikvpb::BatchCommandsEmptyRequest::decode(data).map(|request| Command::Empty(request.test_id)),
                        _ => Ok(Command::Empty(0)),
                    }.map_err(|error| tonic::Status::internal(format!("grpc: error unmarshalling request: {error}")))
                }).collect::<Result<Vec<_>, _>>()?;
                let responses = commands.into_iter().map(|request| {
                    use tikvpb::batch_commands_response::response::Cmd;
                    let cmd = match request {
                        Command::Cop(request) => Cmd::Coprocessor(service.handle_cop_request(request, &source_addr).encode_to_vec().into()),
                        Command::Empty(test_id) => Cmd::Empty(tikvpb::BatchCommandsEmptyResponse { test_id }.encode_to_vec().into()),
                    };
                    tikvpb::batch_commands_response::Response { cmd: Some(cmd) }
                }).collect();
                yield tikvpb::BatchCommandsResponse { responses, request_ids: batch.request_ids, ..Default::default() };
            }
        })))
    }
}

#[cfg(test)]
mod tests {
    // The fixtures are sessions on embedded stores (`Session::new()`), as
    // Go's tests open theirs on a mock store.
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tidb_datatype::Datum;
    use tidb_sessmgr::ProcessKillTarget;

    /// The outgoing peer client over an embedded store, whose TiDB requests
    /// cross the real socket through the mock store's redirector, as Go's
    /// mockstore tests reach a peer's status server.
    fn peer_client() -> tidb_executor::cluster_peer::ClusterPeerClient {
        let (rpc, pd, _cluster) = tidb_unistore::mock::new(Vec::new()).unwrap();
        let store =
            tidb_unistore::mock::new_test_tikv_store(&rpc, pd, tikv_client::Config::default())
                .unwrap();
        tidb_executor::cluster_peer::ClusterPeerClient::new(store)
    }

    /// A peer coprocessor service on a local port, stopped when dropped.
    struct ServedPeer(
        Option<tokio::sync::oneshot::Sender<()>>,
        Option<tidb_goruntime::proc::JoinHandle<()>>,
    );
    impl Drop for ServedPeer {
        fn drop(&mut self) {
            let _ = self.0.take().unwrap().send(());
            self.1.take().unwrap().join().unwrap();
        }
    }

    /// Serves `service` on a local port.
    fn serve_peer<S: tikvpb::tikv_server::Tikv>(service: S) -> (std::net::SocketAddr, ServedPeer) {
        let (ready, receive) = tidb_goruntime::chan::unbounded();
        let (stop, done) = tokio::sync::oneshot::channel();
        let worker = tidb_goruntime::go::spawn_os_thread(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    ready.send(listener.local_addr().unwrap()).unwrap();
                    let incoming = futures::stream::unfold(listener, |listener| async move {
                        let stream = listener.accept().await.map(|(stream, _)| stream);
                        Some((stream, listener))
                    });
                    tonic::transport::Server::builder()
                        .add_service(tikvpb::tikv_server::TikvServer::new(service))
                        .serve_with_incoming_shutdown(incoming, async {
                            let _ = done.await;
                        })
                        .await
                        .unwrap();
                });
        });
        (receive.recv().unwrap(), ServedPeer(Some(stop), Some(worker)))
    }

    /// Go `clustertablestest`'s `setUpRPCService`: `session`'s node serves
    /// its coprocessor (over sessions `configure` prepares, and the node's
    /// `processes`) at a local port its server info names as the status
    /// port, so the TiDB task of each CLUSTER_* read reaches it there.
    fn serve_own_status_port(
        session: &mut Session,
        processes: ProcessRegistry,
        configure: impl Fn(&mut Session) + Send + Sync + 'static,
    ) -> ServedPeer {
        let catalog = session.shared_catalog();
        let (addr, served) = serve_peer(PeerService::new(
            Arc::new(move || {
                let mut session = Session::with_catalog(catalog.clone());
                configure(&mut session);
                Ok(session)
            }),
            processes,
            // The accounts whose requests the tests send: the node resolves
            // each to a row of its own.
            PrivilegeRegistry::bootstrapped_from(
                ["diagnostic", "summary_reader", "summary_v2"].map(|user| (user.into(), "%".into(), String::new())),
            ),
            None,
        ));
        let mut local = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        local.static_info.id = "self".into();
        local.static_info.ip = addr.ip().to_string();
        local.static_info.status_port = addr.port() as usize;
        session.set_server_info_syncer(Arc::new(
            tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(local, None),
        ));
        session.set_cluster_peer_client(Arc::new(peer_client()));
        served
    }

    #[derive(Default)]
    struct Target {
        queries: AtomicUsize,
        connections: AtomicUsize,
    }
    impl ProcessKillTarget for Target {
        fn cancel_query(&self) {
            self.queries.fetch_add(1, Ordering::SeqCst);
        }
        fn kill_connection(&self) {
            self.connections.fetch_add(1, Ordering::SeqCst);
        }
    }
    fn request(dag: tipb::DagRequest) -> coprocessor::Request {
        coprocessor::Request {
            tp: 103,
            data: dag.encode_to_vec().into(),
            ..Default::default()
        }
    }
    fn scan(user: Option<&str>, encoding: tipb::EncodeType) -> tipb::DagRequest {
        tipb::DagRequest {
            user: user.map(|name| tipb::UserIdentity {
                user_name: Some(name.into()),
                user_host: Some("127.0.0.1".into()),
            }),
            encode_type: Some(encoding as i32),
            output_offsets: vec![1, 0],
            executors: vec![tipb::Executor {
                tp: Some(tipb::ExecType::TypeTableScan as i32),
                tbl_scan: Some(tipb::TableScan {
                    table_id: tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_PROCESSLIST"),
                    columns: vec![
                        tipb::ColumnInfo {
                            column_id: Some(3),
                            ..Default::default()
                        },
                        tipb::ColumnInfo {
                            column_id: Some(2),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    struct Discovery(Vec<(String, Vec<u8>)>);
    impl tidb_util::etcd::LeaseClient for Discovery {
        fn lease_grant(&self, _: i64) -> Result<i64, String> {
            Err("read-only discovery".into())
        }
        fn lease_keep_alive_ttl(&self, _: i64) -> Result<i64, String> {
            Err("read-only discovery".into())
        }
        fn lease_revoke(&self, _: i64) -> Result<(), String> {
            Err("read-only discovery".into())
        }
    }

    impl tidb_domain_serverinfo::serverinfo_syncer::EtcdOps for Discovery {
        fn put_with_lease(&self, _: &str, _: &[u8], _: i64) -> Result<(), String> {
            Err("read-only discovery".into())
        }
        fn get_prefix(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
            Ok(self
                .0
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .cloned()
                .collect())
        }
        fn delete(&self, _: &str, _: std::time::Duration) -> Result<(), String> {
            Err("read-only discovery".into())
        }
        fn put(&self, _: &str, _: &[u8]) -> Result<(), String> {
            Err("read-only discovery".into())
        }
        fn delete_prefix(&self, _: &str, _: std::time::Duration) -> Result<(), String> {
            Err("read-only discovery".into())
        }
    }

    // Go infoschema_reader.go uses SQLDigestTextRetriever for all three readers.
    fn digest_reader_persistent_case(table: &str, history: bool, lazy: bool) {
        use tidb_deadlockhistory::{
            DeadlockRecord, WaitChainItem, GLOBAL_DEADLOCK_HISTORY,
        };
        use tidb_stmtsummary::v2::stmtsummary::{
            global_stmt_summary, set_global_stmt_summary, StmtSummary,
        };
        let config = tidb_config::config_tree::config::retain_global_config();
        let previous = global_stmt_summary();
        let summary = StmtSummary::new_stmt_summary_4_test(64);
        set_global_stmt_summary(Some(summary.clone()));
        let path = std::env::temp_dir().join(format!(
            "tidb-digest-{}-{}-{}.log",
            std::process::id(),
            table,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        struct RemoveFile(std::path::PathBuf);
        impl Drop for RemoveFile {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let _file = RemoveFile(path.clone());
        let mut persistent = (*config).clone();
        persistent.instance.stmt_summary_filename = path.to_string_lossy().into_owned();
        if lazy {
            persistent.instance.stmt_summary_filename =
                "/proc/0/missing-digest-history/summary.log".into();
        }
        persistent.instance.stmt_summary_enable_persistent = true;
        tidb_config::config_tree::config::store_global_config(persistent);
        struct Restore(
            Arc<tidb_config::config_tree::config::Config>,
            Option<Arc<StmtSummary>>,
            Arc<StmtSummary>,
        );
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_config::config_tree::config::store_global_config(self.0.clone());
                set_global_stmt_summary(self.1.clone());
                self.2.close();
                GLOBAL_DEADLOCK_HISTORY.clear();
                GLOBAL_DEADLOCK_HISTORY.resize(0);
            }
        }
        let _restore = Restore(config, previous, summary.clone());
        let digest = "aabbccdd1144";
        let text = "select digest_reader_persistent";
        let mut info = tidb_stmtsummary::v2::record::generate_stmt_exec_info_4_test(digest);
        info.normalized_sql = text.into();
        if history {
            std::fs::write(
                &path,
                format!(
                    "{}\n",
                    serde_json::json!({"begin":1,"end":2,"digest":digest,"normalized_sql":text})
                ),
            )
            .unwrap();
        } else {
            summary.add(&info);
        }
        let mut session = Session::new();
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("diagnostic_reader", "localhost", "diagnostic_reader", "%"));
        session.set_process_privilege(true);
        let rows = match table {
            "TIDB_TRX" => {
                let processes = ProcessRegistry::default();
                let _guard = processes.register(
                    71,
                    "diagnostic_reader".into(),
                    "localhost".into(),
                    "test".into(),
                    None,
                );
                processes.transaction_started(71, 123 << 18);
                processes.statement_started_with_digest(71, text, Some(&digest.into()), "Running");
                if lazy {
                    let service = PeerService::new(
                        store_sessions(&session),
                        processes,
                        PrivilegeRegistry::default(),
                        None,
                    );
                    let response = service.handle(request(tipb::DagRequest {
                        executors: vec![tipb::Executor {
                            tp: Some(tipb::ExecType::TypeTableScan as i32),
                            tbl_scan: Some(tipb::TableScan {
                                table_id: tidb_infoschema::infoschema_meta::memory_table_id(
                                    "CLUSTER_TIDB_TRX",
                                ),
                                columns: vec![tipb::ColumnInfo {
                                    column_id: Some(2),
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        output_offsets: vec![0],
                        ..Default::default()
                    }));
                    assert!(response.other_error.is_empty(), "{}", response.other_error);
                    let selected = tipb::SelectResponse::decode(response.data.as_ref()).unwrap();
                    assert!(selected.error.is_none(), "{:?}", selected.error);
                    assert!(!selected.chunks.is_empty());
                    return;
                }
                let rows = session
                    .local_cluster_table_rows(
                        "CLUSTER_TIDB_TRX",
                        Some(&processes),
                        SessionTimeZone::utc_ref(),
                    )
                    .unwrap();
                vec![vec![rows[0][4].clone()]]
            }
            "DEADLOCKS" => {
                GLOBAL_DEADLOCK_HISTORY.resize(10);
                GLOBAL_DEADLOCK_HISTORY.push(DeadlockRecord {
                    occur_time: tidb_datatype::Time::new(
                        tidb_datatype::CoreTime::from_date(2026, 10, 8, 1, 2, 3, 0),
                        tidb_datatype::TimeType::Timestamp,
                        6,
                    )
                    .unwrap(),
                    id: 0,
                    is_retryable: false,
                    wait_chain: vec![WaitChainItem {
                        sql_digest: digest.into(),
                        all_sql_digests: vec![],
                        try_lock_txn: 1,
                        txn_holding_lock: 2,
                        key: vec![],
                    }],
                });
                if lazy {
                    let metadata_reads = Arc::new(AtomicUsize::new(0));
                    let observed = metadata_reads.clone();
                    let catalog = session.shared_catalog();
                    let service = PeerService::new(
                        Arc::new(move || {
                            observed.fetch_add(1, Ordering::SeqCst);
                            Ok(Session::with_catalog(catalog.clone()))
                        }),
                        ProcessRegistry::default(),
                        PrivilegeRegistry::default(),
                        None,
                    );
                    // Every request opens a session, as Go's `createSession`.
                    for (column, expected_reads) in [(6, 1), (9, 2)] {
                        let mut dag = scan(None, tipb::EncodeType::TypeDefault);
                        dag.output_offsets = vec![0];
                        dag.executors[0].tbl_scan = Some(tipb::TableScan {
                            table_id: tidb_infoschema::infoschema_meta::memory_table_id(
                                "CLUSTER_DEADLOCKS",
                            ),
                            columns: vec![tipb::ColumnInfo {
                                column_id: Some(column),
                                ..Default::default()
                            }],
                            ..Default::default()
                        });
                        let response = service.handle(request(dag));
                        assert!(response.other_error.is_empty(), "{}", response.other_error);
                        assert_eq!(metadata_reads.load(Ordering::SeqCst), expected_reads);
                    }
                }
                let tidb_session::StmtResult::Rows(rows) = session
                    .run(if lazy {
                        "SELECT CURRENT_SQL_DIGEST FROM information_schema.DEADLOCKS"
                    } else {
                        "SELECT CURRENT_SQL_DIGEST_TEXT FROM information_schema.DEADLOCKS"
                    })
                    .unwrap()
                else {
                    panic!("rows")
                };
                rows
            }
            "DATA_LOCK_WAITS" => {
                struct Waits(Vec<tidb_kv::lock_waits::DataLockWait>);
                impl tidb_kv::lock_waits::DataLockWaitsProvider for Waits {
                    fn lock_waits(&self) -> Result<Vec<tidb_kv::lock_waits::DataLockWait>, String> {
                        Ok(self.0.clone())
                    }
                }
                let mut tag = tidb_kv::ResourceGroupTagBuilder::new(None);
                tag.set_sql_digest(&[0xaa, 0xbb, 0xcc, 0xdd, 0x11, 0x44]);
                session.set_data_lock_waits_provider(Arc::new(Waits(vec![
                    tidb_kv::lock_waits::DataLockWait {
                        txn: 1,
                        wait_for_txn: 2,
                        key: vec![],
                        resource_group_tag: tag.encode_tag_with_key(&[]),
                    },
                ])));
                let tidb_session::StmtResult::Rows(rows) = session
                    .run(if lazy {
                        "SELECT SQL_DIGEST FROM information_schema.DATA_LOCK_WAITS"
                    } else {
                        "SELECT SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS"
                    })
                    .unwrap()
                else {
                    panic!("rows")
                };
                rows
            }
            _ => unreachable!(),
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][0].as_raw_bytes(),
            Some(if lazy {
                digest.as_bytes()
            } else {
                text.as_bytes()
            }),
            "{table}: {rows:?}"
        );
    }

    #[test]
    fn digest_projection_batch_received_selection_keeps_predicate_only_columns() {
        let processes = ProcessRegistry::default();
        let _alice = processes.register(
            11,
            "selection_alice".into(),
            "localhost".into(),
            "test".into(),
            None,
        );
        let _bob = processes.register(
            12,
            "selection_bob".into(),
            "localhost".into(),
            "test".into(),
            None,
        );
        let store = Session::new();
        let service = PeerService::new(
            store_sessions(&store),
            processes,
            PrivilegeRegistry::default(),
            None,
        );
        for encoding in [tipb::EncodeType::TypeDefault, tipb::EncodeType::TypeChunk] {
            let mut dag = scan(None, encoding);
            dag.output_offsets = vec![1, 1]; // ID repeated; USER retained only for the predicate.
            let string_type = tipb::FieldType {
                tp: Some(253),
                charset: Some("utf8mb4".into()),
                collate: Some(-46),
                ..Default::default()
            };
            dag.executors.push(tipb::Executor {
                tp: Some(tipb::ExecType::TypeSelection as i32),
                selection: Some(Box::new(tipb::Selection {
                    conditions: vec![tipb::Expr {
                        tp: Some(tipb::ExprType::ScalarFunc as i32),
                        sig: Some(tipb::ScalarFuncSig::InString as i32),
                        field_type: Some(tipb::FieldType {
                            tp: Some(8),
                            collate: Some(-46),
                            ..Default::default()
                        }),
                        children: vec![
                            tipb::Expr {
                                tp: Some(tipb::ExprType::ColumnRef as i32),
                                val: Some({
                                    let mut bytes = Vec::new();
                                    tidb_codec::encode_int(&mut bytes, 0);
                                    bytes
                                }),
                                field_type: Some(string_type.clone()),
                                ..Default::default()
                            },
                            tipb::Expr {
                                tp: Some(tipb::ExprType::String as i32),
                                val: Some(b"selection_alice".to_vec()),
                                field_type: Some(string_type),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }],
                    ..Default::default()
                })),
                ..Default::default()
            });
            let response = service.handle(request(dag.clone()));
            assert!(response.other_error.is_empty(), "{}", response.other_error);
            let response = tipb::SelectResponse::decode(response.data.as_ref()).unwrap();
            assert!(response.error.is_none());
            let schema = tidb_infoschema::infoschema_meta::table_schema("CLUSTER_PROCESSLIST").unwrap();
            let fields = vec![schema[1].1.clone(), schema[1].1.clone()];
            let expected = if encoding == tipb::EncodeType::TypeDefault {
                tidb_codec::encode_value(&[Datum::UInt(11), Datum::UInt(11)]).unwrap()
            } else {
                let mut chunk = tidb_chunk::chunk::Chunk::new(&fields, 1, 1024);
                chunk.append_datum(0, &Datum::UInt(11));
                chunk.append_datum(1, &Datum::UInt(11));
                tidb_chunk::codec::Codec::new(fields).encode(&chunk)
            };
            assert_eq!(response.chunks.len(), 1);
            assert_eq!(
                response.chunks[0].rows_data.as_deref(),
                Some(expected.as_slice())
            );
            dag.executors[1].selection.as_mut().unwrap().conditions[0].children[0].val = Some({
                let mut bytes = Vec::new();
                tidb_codec::encode_int(&mut bytes, 99);
                bytes
            });
            assert!(service
                .handle(request(dag))
                .other_error
                .contains("column offset out of range"));
        }
    }

    #[test]
    fn digest_projection_batch_skips_unselected_transaction_history() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("TIDB_TRX", false, true);
    }
    #[test]
    fn digest_projection_batch_skips_unselected_deadlock_history() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("DEADLOCKS", false, true);
    }
    #[test]
    fn digest_projection_batch_skips_unselected_lock_wait_history() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("DATA_LOCK_WAITS", false, true);
    }

    #[test]
    fn digest_readers_batch_transaction_persistent() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("TIDB_TRX", false, false);
    }
    #[test]
    fn digest_readers_batch_deadlock_persistent() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("DEADLOCKS", false, false);
    }
    #[test]
    fn digest_readers_batch_lock_wait_persistent() {
        if crate::isolate_process_globals() {
            return;
        }
        digest_reader_persistent_case("DATA_LOCK_WAITS", false, false);
    }

    #[test]
    fn digest_readers_batch_persisted_history_all_consumers() {
        if crate::isolate_process_globals() {
            return;
        }
        for table in ["TIDB_TRX", "DEADLOCKS", "DATA_LOCK_WAITS"] {
            digest_reader_persistent_case(table, true, false);
        }
    }

    /// Go `SQLDigestTextRetriever` as Go's own tests drive it (`mockQuery`
    /// answering `runMockQuery`): the texts come from the restricted
    /// statements `runFetchDigestQuery` issues, the local current summary
    /// first, then the cluster's, then the histories for what remains.
    #[test]
    fn digest_text_retrieval_runs_gos_restricted_queries() {
        if crate::isolate_process_globals() {
            return;
        }
        use std::collections::HashMap;
        use std::sync::atomic::AtomicBool;
        use tidb_goruntime::sync::Mutex;
        const LOCAL: &str = "select distinct digest, digest_text from information_schema.statements_summary";
        const GLOBAL: &str =
            "select distinct digest, digest_text from information_schema.cluster_statements_summary";
        const LOCAL_HISTORY: &str =
            "select distinct digest, digest_text from information_schema.statements_summary_history";
        const GLOBAL_HISTORY: &str =
            "select distinct digest, digest_text from information_schema.cluster_statements_summary_history";
        // The table a query reads (its text before the digest filter).
        fn table(sql: &str) -> &str {
            sql.split(" where ").next().unwrap()
        }
        struct DigestSql {
            local: HashMap<String, String>,
            global: HashMap<String, String>,
            fail: AtomicBool,
            queries: Mutex<Vec<(String, Vec<String>)>>,
        }
        impl DigestSql {
            fn queries(&self) -> Vec<(String, Vec<String>)> {
                self.queries.lock().unwrap().clone()
            }
            fn global_queries(&self) -> usize {
                self.queries().iter().filter(|(sql, _)| sql.starts_with(GLOBAL)).count()
            }
        }
        impl tidb_sqlexec::RestrictedSqlExecutor for DigestSql {
            fn parse_with_params(
                &self,
                _context: &dyn tidb_sqlexec::ExecutionContext,
                sql: &str,
                _arguments: &[tidb_sqlescape::SqlArg<'_>],
            ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
                Err(format!("unparsed {sql}").into())
            }

            fn exec_restricted_stmt(
                &self,
                _context: &dyn tidb_sqlexec::ExecutionContext,
                _statement: &tidb_ast::Stmt,
                _options: &[tidb_sqlexec::OptionFuncAlias],
            ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
                Err("no statement".into())
            }

            fn exec_restricted_sql(
                &self,
                _context: &dyn tidb_sqlexec::ExecutionContext,
                _options: &[tidb_sqlexec::OptionFuncAlias],
                sql: &str,
                arguments: &[tidb_sqlescape::SqlArg<'_>],
            ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
                let in_values: Vec<String> = arguments
                    .iter()
                    .map(|argument| match argument {
                        tidb_sqlescape::SqlArg::String(bytes) => {
                            String::from_utf8(bytes.to_vec()).unwrap()
                        }
                        other => panic!("digest argument {other:?}"),
                    })
                    .collect();
                self.queries.lock().unwrap().push((sql.to_owned(), in_values.clone()));
                let global = sql.starts_with(GLOBAL);
                if global && self.fail.load(Ordering::SeqCst) {
                    return Err("digest peer failure".into());
                }
                // The histories hold nothing here.
                let empty = HashMap::new();
                let data = if table(sql).ends_with("_history") {
                    &empty
                } else if global {
                    &self.global
                } else {
                    &self.local
                };
                // Go `runMockQuery`.
                let rows = if in_values.is_empty() {
                    data.iter().collect::<Vec<_>>()
                } else {
                    in_values
                        .iter()
                        .filter_map(|digest| data.get_key_value(digest))
                        .collect()
                };
                Ok((
                    rows.into_iter()
                        .map(|(digest, text)| {
                            vec![
                                Datum::new_string_datum(digest.as_str()),
                                Datum::new_string_datum(text.as_str()),
                            ]
                        })
                        .collect(),
                    Vec::new(),
                ))
            }
        }
        let sql = Arc::new(DigestSql {
            local: HashMap::from([("c1c2".into(), "local normalized statement".into())]),
            global: HashMap::from([
                ("d1d2".into(), "remote normalized statement".into()),
                ("c1c2".into(), "must not replace local".into()),
            ]),
            fail: AtomicBool::new(false),
            queries: Mutex::default(),
        });
        let mut session = Session::new();
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("digest_reader", "localhost", "digest_reader", "%"));
        session.set_process_privilege(true);
        session.set_restricted_sql_executor(sql.clone());
        struct Waits(Vec<tidb_kv::lock_waits::DataLockWait>);
        impl tidb_kv::lock_waits::DataLockWaitsProvider for Waits {
            fn lock_waits(&self) -> Result<Vec<tidb_kv::lock_waits::DataLockWait>, String> {
                Ok(self.0.clone())
            }
        }
        let waits = |digests: &[[u8; 2]]| {
            Arc::new(Waits(
                digests
                    .iter()
                    .map(|digest| {
                        let mut tag = tidb_kv::ResourceGroupTagBuilder::new(None);
                        tag.set_sql_digest(digest);
                        tidb_kv::lock_waits::DataLockWait {
                            resource_group_tag: tag.encode_tag_with_key(&[]),
                            ..Default::default()
                        }
                    })
                    .collect(),
            ))
        };
        session.set_data_lock_waits_provider(waits(&[[0xc1, 0xc2], [0xd1, 0xd2], [0xe1, 0xe2]]));
        let tidb_session::StmtResult::Rows(rows) = session
            .run("SELECT SQL_DIGEST, SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS")
            .unwrap()
        else {
            panic!("rows")
        };
        for (digest, text) in [
            (
                b"c1c2".as_slice(),
                Some(b"local normalized statement".as_slice()),
            ),
            (
                b"d1d2".as_slice(),
                Some(b"remote normalized statement".as_slice()),
            ),
            (b"e1e2".as_slice(), None),
        ] {
            assert_eq!(
                rows.iter()
                    .find(|row| row[0].as_raw_bytes() == Some(digest))
                    .unwrap()[1]
                    .as_raw_bytes(),
                text
            );
        }
        // The local current summary lists every digest, the cluster's the
        // unknown, then each history the still unknown (sorted, as Go's
        // `unresolvedDigests`).
        let queries = sql.queries();
        assert_eq!(queries.len(), 4);
        assert_eq!(queries[0].0, format!("{LOCAL} where digest in (%?,%?,%?)"));
        assert_eq!(queries[0].1, ["c1c2", "d1d2", "e1e2"]);
        assert_eq!(queries[1].0, format!("{GLOBAL} where digest in (%?,%?)"));
        assert_eq!(queries[1].1, ["d1d2", "e1e2"]);
        assert_eq!(queries[2].0, format!("{LOCAL_HISTORY} where digest in (%?)"));
        assert_eq!(queries[2].1, ["e1e2"]);
        assert_eq!(queries[3].0, format!("{GLOBAL_HISTORY} where digest in (%?)"));
        assert_eq!(queries[3].1, ["e1e2"]);
        // A peer's text-only scan retrieves globally on the receiving node.
        {
            use tidb_deadlockhistory::{
                DeadlockRecord, WaitChainItem, GLOBAL_DEADLOCK_HISTORY,
            };
            struct ClearHistory;
            impl Drop for ClearHistory {
                fn drop(&mut self) {
                    GLOBAL_DEADLOCK_HISTORY.clear();
                }
            }
            let _history = ClearHistory;
            GLOBAL_DEADLOCK_HISTORY.resize(10);
            GLOBAL_DEADLOCK_HISTORY.push(DeadlockRecord {
                occur_time: tidb_datatype::Time::new(
                    tidb_datatype::CoreTime::from_date(2026, 10, 8, 1, 2, 3, 0),
                    tidb_datatype::TimeType::Timestamp,
                    6,
                )
                .unwrap(),
                id: 0,
                is_retryable: false,
                wait_chain: vec![WaitChainItem {
                    sql_digest: "d1d2".into(),
                    all_sql_digests: vec![],
                    try_lock_txn: 1,
                    txn_holding_lock: 2,
                    key: vec![],
                }],
            });
            let catalog = session.shared_catalog();
            let receiving_sql = sql.clone();
            let receiver = PeerService::new(
                Arc::new(move || {
                    let mut session = Session::with_catalog(catalog.clone());
                    session.set_restricted_sql_executor(receiving_sql.clone());
                    Ok(session)
                }),
                ProcessRegistry::default(),
                PrivilegeRegistry::default(),
                None,
            );
            let mut dag = scan(None, tipb::EncodeType::TypeDefault);
            dag.output_offsets = vec![0];
            dag.executors[0].tbl_scan = Some(tipb::TableScan {
                table_id: tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_DEADLOCKS"),
                columns: vec![tipb::ColumnInfo {
                    column_id: Some(7),
                    ..Default::default()
                }],
                ..Default::default()
            });
            let response = receiver.handle(request(dag));
            assert!(response.other_error.is_empty(), "{}", response.other_error);
            let selected = tipb::SelectResponse::decode(response.data).unwrap();
            assert_eq!(
                selected.chunks[0].rows_data.as_deref().unwrap(),
                tidb_codec::encode_value(&[Datum::new_string_datum("remote normalized statement")])
                    .unwrap()
            );
        }
        // Known local text never needs the cluster.
        let global = sql.global_queries();
        sql.fail.store(true, Ordering::SeqCst);
        session.set_data_lock_waits_provider(waits(&[[0xc1, 0xc2]]));
        session
            .run("SELECT SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS")
            .unwrap();
        assert_eq!(sql.global_queries(), global);
        // Running transactions use only local lookup, including an unknown digest.
        let processes = ProcessRegistry::default();
        let _guard = processes.register(
            91,
            "digest_reader".into(),
            "localhost".into(),
            "test".into(),
            None,
        );
        processes.transaction_started(91, 1 << 18);
        processes.statement_started_with_digest(91, "running", Some(&"e1e2".into()), "Running");
        let rows = session
            .local_cluster_table_rows(
                "CLUSTER_TIDB_TRX",
                Some(&processes),
                SessionTimeZone::utc_ref(),
            )
            .unwrap();
        assert_eq!(rows[0][4], Datum::Null);
        assert_eq!(sql.global_queries(), global);
        // Go builds no retriever when the text is not read.
        session.set_data_lock_waits_provider(waits(&[[0xd1, 0xd2]]));
        let before = sql.queries().len();
        for statement in [
            "SELECT SQL_DIGEST FROM information_schema.DATA_LOCK_WAITS",
            "SELECT COUNT(*) FROM information_schema.DATA_LOCK_WAITS",
            "WITH c AS (SELECT SQL_DIGEST FROM information_schema.DATA_LOCK_WAITS) SELECT * FROM c",
        ] {
            session.run(statement).unwrap();
        }
        assert_eq!(sql.queries().len(), before, "unused text must not be retrieved");
        for statement in [
            "SELECT SQL_DIGEST FROM information_schema.DATA_LOCK_WAITS WHERE SQL_DIGEST_TEXT IS NOT NULL",
            "SELECT SQL_DIGEST FROM information_schema.DATA_LOCK_WAITS ORDER BY SQL_DIGEST_TEXT",
            "SELECT SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS",
        ] {
            assert!(session
                .run(statement)
                .unwrap_err()
                .to_string()
                .contains("digest peer failure"));
        }
        // Go's fetchAllLimit (512) selects bounded IN versus fetch-all.
        sql.fail.store(false, Ordering::SeqCst);
        for size in [512, 513] {
            let keys: Vec<_> = (0..size)
                .map(|index| (0x8000_u16 + index as u16).to_be_bytes())
                .collect();
            session.set_data_lock_waits_provider(waits(&keys));
            let before = sql.queries().len();
            let tidb_session::StmtResult::Rows(rows) = session
                .run("SELECT SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS")
                .unwrap()
            else {
                panic!("rows");
            };
            assert_eq!(rows.len(), size);
            let queries = sql.queries();
            assert_eq!(queries.len(), before + 4);
            for (query, expected) in queries[before..]
                .iter()
                .zip([LOCAL, GLOBAL, LOCAL_HISTORY, GLOBAL_HISTORY])
            {
                assert_eq!(table(&query.0), expected);
                assert_eq!(query.1.len(), if size <= 512 { size } else { 0 });
                assert_eq!(query.0.contains(" where digest in ("), size <= 512);
            }
        }
        sql.fail.store(true, Ordering::SeqCst);
        let count = sql.queries().len();
        session.set_process_privilege(false);
        assert!(session
            .run("SELECT SQL_DIGEST_TEXT FROM information_schema.DATA_LOCK_WAITS")
            .unwrap_err()
            .to_string()
            .contains("PROCESS"));
        assert_eq!(sql.queries().len(), count);
    }

    #[test]
    fn cluster_diagnostics_batch_transaction_sql() {
        Session::new()
            .run("SELECT * FROM information_schema.CLUSTER_TIDB_TRX")
            .unwrap();
    }

    /// Go `CoprocessorDAGHandler.buildDAGExecutor`: a request whose account
    /// this node doesn't know is refused, not run as the name it gave.
    #[test]
    fn a_cluster_request_of_an_unknown_account_is_refused() {
        // A catalog holds its store's domain only while a session of it lives.
        let store = Session::new_on_mock_store();
        let service = PeerService::new(
            store_sessions(&store),
            ProcessRegistry::default(),
            PrivilegeRegistry::bootstrapped_from([("known".into(), "127.0.0.%".into(), String::new())]),
            None,
        );
        let response = |user| service.handle(request(scan(Some(user), tipb::EncodeType::TypeDefault)));
        assert_eq!(response("known").other_error, "");
        let refused = response("unknown");
        assert_eq!(refused.other_error, "cannot resolve identity unknown@127.0.0.1 for cluster request");
        assert!(refused.data.is_empty());
    }

    /// Go `deadlocksTableRetriever.retrieve` refuses on the node the
    /// request reaches; its coprocessor handler answers the denial as the
    /// response's `OtherError`, which copr reports as `other error: ...`
    /// (`handleCopResponse`), an unknown (1105) error on the requester.
    #[test]
    fn cluster_diagnostics_batch_deadlock_admission() {
        let mut session = Session::new();
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |_| {});
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("diagnostic", "localhost", "diagnostic", "%"));
        let error = session
            .run("SELECT * FROM information_schema.CLUSTER_DEADLOCKS")
            .unwrap_err();
        let error = error.to_mysql_error();
        assert_eq!(error.code, 1105, "{}", error.message);
        assert!(
            error.message.starts_with("other error: ")
                && error.message.contains("the PROCESS privilege(s)"),
            "{}",
            error.message
        );
    }

    /// Go `CoprocessorDAGHandler.buildDAGExecutor`'s `InitFromPBFlagAndTz`:
    /// the node evaluates under the sending statement's flags, so a strict
    /// INSERT ... SELECT fails where a SELECT only warns.
    #[test]
    fn a_cluster_request_runs_under_its_statements_flags() {
        let mut session = Session::new();
        let processes = ProcessRegistry::default();
        session.attach_process(
            7,
            processes.register(7, "root".into(), "127.0.0.1:1".into(), "test".into(), None),
        );
        let _served = serve_own_status_port(&mut session, processes, |session| {
            session.set_process_privilege(true)
        });
        session.set_process_privilege(true);
        session.run("CREATE TABLE test.ids (id BIGINT)").unwrap();
        for (predicate, refusal) in [("ID / 0 > 1", "Division by 0"), ("ID > CONCAT(ID, 'x')", "Truncated incorrect DOUBLE value: '7x'")] {
            let select = format!("SELECT ID FROM information_schema.CLUSTER_PROCESSLIST WHERE {predicate}");
            session.run(&select).unwrap();
            let error = session.run(&format!("INSERT INTO test.ids {select}")).unwrap_err();
            assert!(error.to_string().contains(refusal), "{predicate}: {error}");
            session.run(&format!("INSERT IGNORE INTO test.ids {select}")).unwrap();
        }
    }

    /// Go `TableReaderExecutor` on the `kv.TiDB` store, as a Go tidb-server
    /// shows it: the read goes through `distsql.SelectWithRuntimeStats` and
    /// copr's TiDB task to the node's own status port, so EXPLAIN ANALYZE
    /// carries the task's statistics, the select result's memory (the
    /// response, its 19-byte start key and `sizeofExecDetails`), and pushed
    /// operators with no execution summary of their own; and the reader's
    /// start ts makes the statement's transaction the one CLUSTER_TIDB_TRX
    /// lists.
    #[test]
    fn a_cluster_table_reader_reads_through_copr_like_go() {
        let mut session = Session::new();
        let processes = ProcessRegistry::default();
        session.attach_process(
            7,
            processes.register(7, "root".into(), "127.0.0.1:1".into(), "test".into(), None),
        );
        let _served = serve_own_status_port(&mut session, processes, |session| {
            session.set_process_privilege(true)
        });
        session.set_process_privilege(true);
        // Go `changeToValid` leaves the activated transaction Idle.
        let tidb_session::StmtResult::Rows(rows) = session
            .run("SELECT COUNT(*), MAX(STATE) FROM information_schema.CLUSTER_TIDB_TRX")
            .unwrap()
        else {
            panic!("expected rows")
        };
        assert_eq!(rows[0][0], Datum::Int(1));
        let state = match &rows[0][1] {
            Datum::Enum(value, _) => String::from_utf8_lossy(value.name().as_bytes()).into_owned(),
            other => format!("{other:?}"),
        };
        assert_eq!(state, "Idle");
        let tidb_session::StmtResult::Rows(rows) = session
            .run("EXPLAIN ANALYZE SELECT ID FROM information_schema.CLUSTER_PROCESSLIST WHERE ID > 0")
            .unwrap()
        else {
            panic!("expected rows")
        };
        let text = |row: &[Datum], column: usize| {
            String::from_utf8(row[column].as_raw_bytes().unwrap_or_default().to_vec()).unwrap()
        };
        let reader = text(&rows[0], 5);
        for part in [
            ", loops:2, ",
            "cop_task: {num: 1, max: ",
            ", proc_keys: 0, copr_cache_hit_ratio: 0.00, max_distsql_concurrency: 1}, fetch_resp_duration: ",
            ", rpc_info:{Cop:{num_rpc:1, total_time:",
        ] {
            assert!(reader.contains(part), "{reader}");
        }
        assert!(!reader.contains("build_task_duration"), "{reader}");
        assert_eq!(text(&rows[0], 7), "207 Bytes");
        for row in &rows[1..] {
            assert_eq!(text(row, 3), "cop[tidb]");
            assert_eq!((text(row, 2), text(row, 5)), ("0".to_owned(), String::new()));
        }
    }

    /// Go `TableReaderExecutor.buildKVReq` for `TIFLASH_REPLICA`
    /// (`GetClusterTableCopDestination` is `DDLOwner`): the request names the
    /// DDL owner's server ID (`SetTiDBServerID`), so `buildTiDBMemCopTasks`
    /// sends it to the owner alone, while a CLUSTER_* table reaches every
    /// TiDB.
    #[test]
    fn tiflash_replica_is_read_on_the_ddl_owner_like_go() {
        use tidb_proto::tikvpb::tikv_server::Tikv;
        struct FixedOwner;
        impl tidb_owner::Manager for FixedOwner {
            fn id(&self) -> &str {
                "owner-node"
            }
            fn is_owner(&self) -> bool {
                true
            }
            fn retire_owner(&self) {}
            fn get_owner_id(&self, _: &tidb_owner::Context) -> Result<String, String> {
                Ok("owner-node".into())
            }
            fn set_owner_op_value(&self, _: &tidb_owner::Context, _: tidb_owner::OpType) -> Result<(), String> {
                Ok(())
            }
            fn campaign_owner(&self, _: &[i64]) -> Result<(), String> {
                Ok(())
            }
            fn campaign_cancel(&self) {}
            fn break_campaign_loop(&self) {}
            fn resign_owner(&self, _: &tidb_owner::Context) -> Result<(), String> {
                Ok(())
            }
            fn close(&self) {}
            fn set_listener(&self, _: Arc<dyn tidb_owner::Listener>) {}
            fn force_to_be_owner(&self, _: &tidb_owner::Context) -> Result<(), String> {
                Ok(())
            }
        }
        /// The other TiDB: records the memory table each request reads.
        struct OtherTiDb(Arc<tidb_goruntime::sync::Mutex<Vec<i64>>>);
        #[tonic::async_trait]
        impl Tikv for OtherTiDb {
            async fn coprocessor(
                &self,
                request: tonic::Request<coprocessor::Request>,
            ) -> Result<tonic::Response<coprocessor::Response>, tonic::Status> {
                let dag = tipb::DagRequest::decode(request.into_inner().data).unwrap();
                let table = dag.executors[0].tbl_scan.as_ref().and_then(|scan| scan.table_id);
                self.0.lock().unwrap().push(table.unwrap_or_default());
                Ok(tonic::Response::new(coprocessor::Response {
                    data: tipb::SelectResponse::default().encode_to_vec().into(),
                    ..Default::default()
                }))
            }
        }
        /// The owner: its coprocessor service, recording the tables read.
        struct Owner(PeerService, Arc<tidb_goruntime::sync::Mutex<Vec<i64>>>);
        #[tonic::async_trait]
        impl Tikv for Owner {
            async fn coprocessor(
                &self,
                request: tonic::Request<coprocessor::Request>,
            ) -> Result<tonic::Response<coprocessor::Response>, tonic::Status> {
                let request = request.into_inner();
                let dag = tipb::DagRequest::decode(request.data.as_ref()).unwrap();
                let table = dag.executors[0].tbl_scan.as_ref().and_then(|scan| scan.table_id);
                self.1.lock().unwrap().push(table.unwrap_or_default());
                Ok(tonic::Response::new(self.0.handle(request)))
            }
        }
        let mut session = Session::new();
        let owner_received = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let (owner_addr, _owner) = serve_peer(Owner(
            PeerService::new(
                store_sessions(&session),
                ProcessRegistry::default(),
                PrivilegeRegistry::default(),
                None,
            ),
            owner_received.clone(),
        ));
        let received = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let (other_addr, _other) = serve_peer(OtherTiDb(received.clone()));
        let server = |id: &str, server_id: u64, addr: std::net::SocketAddr| {
            let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
            info.static_info.id = id.into();
            info.static_info.json_server_id = server_id;
            info.static_info.ip = addr.ip().to_string();
            info.static_info.status_port = addr.port() as usize;
            info
        };
        let owner = server("owner-node", 7, owner_addr);
        let discovery = Arc::new(Discovery(
            [owner.clone(), server("other-node", 9, other_addr)]
                .into_iter()
                .map(|mut info| {
                    (
                        tidb_domain_serverinfo::serverinfo_syncer::server_info_key_path(&info.static_info.id),
                        info.marshal().unwrap(),
                    )
                })
                .collect(),
        ));
        session.set_server_info_syncer(Arc::new(
            tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(owner, Some(discovery)),
        ));
        session.set_cluster_peer_client(Arc::new(peer_client()));
        session.set_ddl_owner_manager(Arc::new(FixedOwner));
        session.set_process_privilege(true);
        session.run("SELECT COUNT(*) FROM information_schema.TIFLASH_REPLICA").unwrap();
        let tiflash_replica = tidb_infoschema::infoschema_meta::memory_table_id("TIFLASH_REPLICA").unwrap();
        assert_eq!(*owner_received.lock().unwrap(), [tiflash_replica]);
        assert!(received.lock().unwrap().is_empty(), "{:?}", received.lock().unwrap());
        session.run("SELECT COUNT(*) FROM information_schema.CLUSTER_MEMORY_USAGE").unwrap();
        assert_eq!(
            *received.lock().unwrap(),
            [tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_MEMORY_USAGE").unwrap()]
        );
    }

    #[test]
    fn cluster_diagnostics_batch_memory_sql() {
        let mut session = Session::new();
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |_| {});
        let tidb_session::StmtResult::Rows(rows) = session
            .run("SELECT MEMORY_TOTAL FROM information_schema.CLUSTER_MEMORY_USAGE")
            .unwrap()
        else {
            panic!("expected rows")
        };
        assert_eq!(rows.len(), 1);
        session
            .run("SELECT * FROM information_schema.CLUSTER_MEMORY_USAGE_OPS_HISTORY")
            .unwrap();
    }

    #[test]
    fn cluster_diagnostics_batch_index_sql() {
        let mut session = Session::new();
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |_| {});
        session.run("CREATE DATABASE diagnostic_batch").unwrap();
        session
            .run("CREATE TABLE diagnostic_batch.t (id INT PRIMARY KEY, v INT, KEY ix(v))")
            .unwrap();
        let tidb_session::StmtResult::Rows(rows) = session.run("SELECT INDEX_NAME FROM information_schema.CLUSTER_TIDB_INDEX_USAGE WHERE TABLE_SCHEMA='diagnostic_batch' AND TABLE_NAME='t'").unwrap() else { panic!("expected rows") };
        assert!(
            rows.iter()
                .any(|row| row[0].as_raw_bytes() == Some(b"ix".as_slice())),
            "{rows:?}"
        );
    }

    #[test]
    fn cluster_diagnostics_batch_generated_receiver() {
        let store = Session::new();
        let service = PeerService::new(
            store_sessions(&store),
            ProcessRegistry::default(),
            PrivilegeRegistry::default(),
            None,
        );
        for table in [
            "CLUSTER_TIDB_TRX",
            "CLUSTER_DEADLOCKS",
            "CLUSTER_MEMORY_USAGE",
            "CLUSTER_MEMORY_USAGE_OPS_HISTORY",
            "CLUSTER_TIDB_INDEX_USAGE",
        ] {
            let mut dag = scan(None, tipb::EncodeType::TypeDefault);
            dag.executors[0].tbl_scan = Some(tipb::TableScan {
                table_id: tidb_infoschema::infoschema_meta::memory_table_id(table),
                columns: vec![tipb::ColumnInfo {
                    column_id: Some(1),
                    ..Default::default()
                }],
                ..Default::default()
            });
            dag.output_offsets = vec![0];
            let response = service.handle(request(dag));
            assert!(
                response.other_error.is_empty(),
                "{table}: {}",
                response.other_error
            );
        }
    }

    #[test]
    fn cluster_diagnostics_batch_live_registry_catalog_and_collector() {
        if crate::isolate_process_globals() {
            return;
        }
        use tidb_deadlockhistory::{
            DeadlockRecord, WaitChainItem, GLOBAL_DEADLOCK_HISTORY,
        };
        let processes = ProcessRegistry::default();
        let _alice = processes.register(
            41,
            "diagnostic_alice".into(),
            "127.0.0.1".into(),
            "diagnostic_batch".into(),
            None,
        );
        let _bob = processes.register(
            42,
            "diagnostic_bob".into(),
            "127.0.0.1".into(),
            "diagnostic_batch".into(),
            None,
        );
        processes.transaction_started(41, 100 << 18);
        processes.transaction_started(42, 200 << 18);
        let mut producer = Session::new();
        producer.run("CREATE USER diagnostic_alice").unwrap();
        producer.run("CREATE DATABASE diagnostic_batch").unwrap();
        let privileges = producer.privilege_manager().unwrap();
        let catalog = producer.shared_catalog();
        let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
        collector.start_worker();
        struct CloseCollector(Arc<tidb_stats_handle_usage_indexusage::Collector>);
        impl Drop for CloseCollector {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        let _collector = CloseCollector(collector.clone());
        let metadata = catalog.clone();
        let counters = collector.clone();
        let service = PeerService::new(
            Arc::new(move || {
                let mut session = Session::with_catalog(metadata.clone());
                session.set_index_usage_collector(counters.clone());
                Ok(session)
            }),
            processes.clone(),
            privileges,
            None,
        );
        // Construct the service first: subsequent DDL must be visible to it.
        producer
            .run("CREATE TABLE diagnostic_batch.t (id BIGINT PRIMARY KEY, v INT, KEY ix(v))")
            .unwrap();
        let (table_id, index_id) = {
            let mut catalog = catalog.lock().unwrap();
            let tidb_infoschema::TableEntry::Kv(table) =
                catalog.table_mut_in("diagnostic_batch", "t").unwrap()
            else {
                panic!("KV table")
            };
            let index_id = table
                .indexes()
                .iter()
                .find(|index| index.read().name.original().eq_ignore_ascii_case("ix"))
                .unwrap()
                .read()
                .id;
            (
                table.table_id(),
                index_id,
            )
        };
        let mut updates = collector.spawn_session_collector();
        updates.update(
            table_id,
            index_id,
            tidb_stats_handle_usage_indexusage::new_sample(7, 11, 1, 1),
        );
        updates.flush();
        GLOBAL_DEADLOCK_HISTORY.resize(10);
        struct ClearHistory;
        impl Drop for ClearHistory {
            fn drop(&mut self) {
                GLOBAL_DEADLOCK_HISTORY.clear();
                GLOBAL_DEADLOCK_HISTORY.resize(0);
            }
        }
        let _history = ClearHistory;
        GLOBAL_DEADLOCK_HISTORY.push(DeadlockRecord {
            occur_time: tidb_datatype::Time::new(
                tidb_datatype::CoreTime::from_date(2026, 10, 8, 1, 2, 3, 0),
                tidb_datatype::TimeType::Timestamp,
                6,
            )
            .unwrap(),
            id: 0,
            is_retryable: false,
            wait_chain: vec![WaitChainItem {
                sql_digest: String::new(),
                all_sql_digests: Vec::new(),
                try_lock_txn: 10,
                txn_holding_lock: 20,
                key: tidb_tablecodec::table_key::encode_row_key_with_handle(
                    table_id,
                    &tidb_tablecodec::table_key::RecordHandle::Int(9),
                ),
            }],
        });
        let server = crate::http_status::start_status_listener_with_routes(
            "127.0.0.1",
            0,
            Arc::new(crate::sql_node::ConnectionTracker::default()),
            "test".into(),
            "test".into(),
            crate::http_status::StatusRoutes {
                peer: Some(service),
                ..Default::default()
            },
        )
        .unwrap();
        let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        info.static_info.ip = server.local_addr().ip().to_string();
        info.static_info.status_port = server.local_addr().port() as usize;
        let outbound = peer_client();
        let read = |table: &str| {
            let columns = tidb_infoschema::infoschema_meta::table_schema(table).unwrap();
            let rows = outbound.scan(
                &[info.clone()],
                tidb_infoschema::infoschema_meta::memory_table_id(table).unwrap(),
                &columns,
                Some(("diagnostic_alice", "127.0.0.1")),
                &tidb_sessionctx::StmtContext::for_query(),
                SessionTimeZone::utc_ref(),
                1,
            )?;
            assert!(rows.warnings.is_empty(), "{:?}", rows.warnings);
            Ok::<_, tidb_driver_error::DriverError>((columns, rows.rows))
        };
        let (columns, rows) = read("CLUSTER_TIDB_TRX").unwrap();
        let id = columns
            .iter()
            .position(|(name, _)| name == "SESSION_ID")
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][id], Datum::UInt(41));
        assert!(read("CLUSTER_DEADLOCKS")
            .unwrap_err()
            .to_string()
            .contains("PROCESS"));
        // Go `setDataFromIndexUsage` checks `RequestVerification` with
        // `AllPrivMask`: `information_schema` is every user's, so only its
        // `CLUSTER_SLOW_QUERY` (whose timestamp primary key Go's
        // `buildTableMeta` makes a common handle) is listed; the ungranted
        // table stays hidden (gorun).
        let visible = read("CLUSTER_TIDB_INDEX_USAGE")
            .unwrap()
            .1
            .iter()
            .map(|row| {
                row[1..4]
                    .iter()
                    .map(|datum| String::from_utf8(datum.as_raw_bytes().unwrap().to_vec()).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            visible,
            vec![vec!["INFORMATION_SCHEMA", "CLUSTER_SLOW_QUERY", "PRIMARY"]]
        );
        producer
            .run("GRANT PROCESS, SELECT ON *.* TO diagnostic_alice")
            .unwrap();
        assert_eq!(read("CLUSTER_TIDB_TRX").unwrap().1.len(), 2);
        let (columns, rows) = read("CLUSTER_DEADLOCKS").unwrap();
        let key = columns
            .iter()
            .position(|(name, _)| name == "KEY_INFO")
            .unwrap();
        assert!(rows[0][key]
            .as_raw_bytes()
            .unwrap()
            .windows(b"diagnostic_batch".len())
            .any(|part| part == b"diagnostic_batch"));
        let (columns, rows) = read("CLUSTER_TIDB_INDEX_USAGE").unwrap();
        let name = columns
            .iter()
            .position(|(name, _)| name == "INDEX_NAME")
            .unwrap();
        let count = columns
            .iter()
            .position(|(name, _)| name == "QUERY_TOTAL")
            .unwrap();
        let row = rows
            .iter()
            .find(|row| row[name].as_raw_bytes() == Some(b"ix".as_slice()))
            .unwrap();
        assert!(
            matches!(row[count], Datum::Int(value) if value > 0)
                || matches!(row[count], Datum::UInt(value) if value > 0),
            "{row:?}"
        );
        producer
            .run("ALTER TABLE diagnostic_batch.t RENAME INDEX ix TO fresh_ix")
            .unwrap();
        let (_, rows) = read("CLUSTER_TIDB_INDEX_USAGE").unwrap();
        assert!(rows
            .iter()
            .any(|row| row[name].as_raw_bytes() == Some(b"fresh_ix".as_slice())));
        assert_eq!(read("CLUSTER_MEMORY_USAGE").unwrap().1.len(), 1);
        assert_eq!(
            read("CLUSTER_MEMORY_USAGE_OPS_HISTORY").unwrap().1.len(),
            tidb_servermemorylimit::GLOBAL_MEMORY_OPS_HISTORY_MANAGER
                .get_rows()
                .len()
        );
        processes.transaction_finished(41);
        assert_eq!(read("CLUSTER_TIDB_TRX").unwrap().1.len(), 1);
        assert_eq!(
            processes.snapshot().len(),
            2,
            "receiver must not register synthetic clients"
        );
        drop(outbound);
        drop(server);
    }

    // Go executor/stmtsummary.go and infoschema_reader.go: the local and
    // distributed readers consume the same live summary owners.
    #[test]
    fn cluster_summary_batch_sql_tables_share_completed_statements() {
        let mut session = Session::new();
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |_| {});
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_reader", "localhost", "summary_reader", "%"));
        session.run("SELECT 918273 + 4").unwrap();
        for table in [
            "CLUSTER_STATEMENTS_SUMMARY",
            "CLUSTER_STATEMENTS_SUMMARY_HISTORY",
            "CLUSTER_TIDB_STATEMENTS_STATS",
        ] {
            let output = session.run(&format!(
                "SELECT DIGEST_TEXT FROM information_schema.{table}"
            ));
            let tidb_session::StmtResult::Rows(rows) = output.unwrap() else {
                panic!("expected rows")
            };
            assert!(
                rows.iter()
                    .any(|row| row[0] == Datum::new_string_datum("select ? + ?")),
                "{table}: {rows:?}"
            );
        }
    }

    #[test]
    fn cluster_summary_batch_evicted_requires_process() {
        let mut session = Session::new();
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |session| {
            session.set_process_privilege(true);
        });
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_reader", "localhost", "summary_reader", "%"));
        let error = session
            .run("SELECT * FROM information_schema.STATEMENTS_SUMMARY_EVICTED")
            .unwrap_err();
        let error = error.to_mysql_error();
        assert_eq!(error.code, 1227, "{}", error.message);
        assert!(
            error.message.contains("the PROCESS privilege(s)"),
            "{}",
            error.message
        );
        session.set_process_privilege(true);
        session
            .run("SELECT * FROM information_schema.STATEMENTS_SUMMARY_EVICTED")
            .unwrap();
        session
            .run("SELECT * FROM information_schema.CLUSTER_STATEMENTS_SUMMARY_EVICTED")
            .unwrap();
    }

    #[test]
    fn cluster_summary_batch_incoming_transaction_summary() {
        let store = Session::new();
        let service = PeerService::new(
            store_sessions(&store),
            ProcessRegistry::default(),
            PrivilegeRegistry::default(),
            None,
        );
        let mut dag = scan(None, tipb::EncodeType::TypeDefault);
        dag.executors[0].tbl_scan.as_mut().unwrap().table_id =
            tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_TRX_SUMMARY");
        let response = service.handle(request(dag));
        assert!(response.other_error.is_empty(), "{}", response.other_error);
        tipb::SelectResponse::decode(response.data).unwrap();
    }

    #[test]
    fn cluster_summary_batch_shared_client_reads_live_summaries_and_admission() {
        // `admin` is unauthenticated, hence unrestricted: it provisions the
        // accounts the way a deployment does before anybody logs in.
        let mut admin = Session::new();
        admin.run("CREATE USER summary_alice, summary_bob").unwrap();
        let privileges = admin.privilege_manager().unwrap();
        let mut producer = Session::with_catalog(admin.shared_catalog());
        producer.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_alice", "localhost", "summary_alice", "%"));
        producer.run("SELECT 73 + 8").unwrap();
        producer.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_bob", "localhost", "summary_bob", "%"));
        producer.run("SELECT 73 * 8").unwrap();
        let mut identity = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        identity.static_info.id = "summary-node".into();
        identity.static_info.ip = "192.0.2.7".into();
        identity.static_info.status_port = 10080;
        let syncer = Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(identity, None));
        let service = PeerService::new(
            store_sessions(&admin),
            ProcessRegistry::default(),
            privileges.clone(),
            Some(syncer),
        );
        let server = crate::http_status::start_status_listener_with_routes(
            "127.0.0.1",
            0,
            Arc::new(crate::sql_node::ConnectionTracker::default()),
            "test".into(),
            "test".into(),
            crate::http_status::StatusRoutes {
                peer: Some(service.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let mut address = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        address.static_info.ip = server.local_addr().ip().to_string();
        address.static_info.status_port = server.local_addr().port() as usize;
        let outbound = Arc::new(peer_client());
        for table in [
            "CLUSTER_STATEMENTS_SUMMARY",
            "CLUSTER_STATEMENTS_SUMMARY_HISTORY",
            "CLUSTER_TIDB_STATEMENTS_STATS",
        ] {
            let columns = tidb_infoschema::infoschema_meta::table_schema(table).unwrap();
            let rows = outbound
                .scan(
                    &[address.clone()],
                    tidb_infoschema::infoschema_meta::memory_table_id(table).unwrap(),
                    &columns,
                    Some(("summary_alice", "127.0.0.1")),
                    &tidb_sessionctx::StmtContext::for_query(),
                    SessionTimeZone::utc_ref(),
                    2,
                )
                .unwrap();
            assert!(rows.warnings.is_empty(), "{:?}", rows.warnings);
            let text = columns
                .iter()
                .position(|(name, _)| name == "DIGEST_TEXT")
                .unwrap();
            assert!(
                rows.rows
                    .iter()
                    .any(|row| row[text].as_raw_bytes() == Some(b"select ? + ?".as_slice())),
                "{table}: {:?}",
                rows.rows
            );
            assert!(
                rows.rows
                    .iter()
                    .all(|row| row[text].as_raw_bytes() != Some(b"select ? * ?".as_slice())),
                "{table} exposed another user's statements"
            );
            assert!(rows
                .rows
                .iter()
                .all(|row| row[0].as_raw_bytes() == Some(b"192.0.2.7:10080".as_slice())));
            if table != "CLUSTER_TIDB_STATEMENTS_STATS" {
                let digest = columns
                    .iter()
                    .position(|(name, _)| name == "DIGEST")
                    .unwrap();
                let expected = rows
                    .rows
                    .iter()
                    .find(|row| row[text].as_raw_bytes() == Some(b"select ? + ?".as_slice()))
                    .unwrap();
                let value =
                    String::from_utf8(expected[digest].as_raw_bytes().unwrap().to_vec()).unwrap();
                for value in [value.clone(), format!("{value} ")] {
                    let filtered = outbound
                        .scan_projected(
                            &[address.clone()],
                            tidb_infoschema::infoschema_meta::memory_table_id(table).unwrap(),
                            &columns,
                            &[digest, text],
                            None,
                            &tidb_sessionctx::StmtContext::for_query(),
                            SessionTimeZone::utc_ref(),
                            2,
                            Some(&[value, "00".into()].into_iter().collect()),
                        )
                        .unwrap();
                    assert!(filtered.warnings.is_empty());
                    assert_eq!(
                        filtered.rows,
                        vec![vec![expected[digest].clone(), expected[text].clone()]],
                        "{table}"
                    );
                }
            }
            // Both generated result encodings support reordered and repeated outputs.
            for encoding in [tipb::EncodeType::TypeDefault, tipb::EncodeType::TypeChunk] {
                let mut dag = scan(Some("summary_alice"), encoding);
                dag.executors[0].tbl_scan = Some(tipb::TableScan {
                    table_id: tidb_infoschema::infoschema_meta::memory_table_id(table),
                    columns: vec![
                        tipb::ColumnInfo {
                            column_id: Some((text + 1) as i64),
                            ..Default::default()
                        },
                        tipb::ColumnInfo {
                            column_id: Some(1),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                });
                dag.output_offsets = vec![1, 0, 1];
                let response = service.handle(request(dag));
                assert!(response.other_error.is_empty(), "{}", response.other_error);
                let selected = tipb::SelectResponse::decode(response.data).unwrap();
                assert_eq!(selected.encode_type, Some(encoding as i32));
                assert!(!selected.chunks.is_empty());
                let expected: Vec<_> = rows
                    .rows
                    .iter()
                    .map(|row| vec![row[0].clone(), row[text].clone(), row[0].clone()])
                    .collect();
                let fields = vec![
                    columns[0].1.clone(),
                    columns[text].1.clone(),
                    columns[0].1.clone(),
                ];
                let data = if encoding == tipb::EncodeType::TypeDefault {
                    expected
                        .iter()
                        .flat_map(|row| tidb_codec::encode_value(row).unwrap())
                        .collect::<Vec<_>>()
                } else {
                    let mut chunk = tidb_chunk::chunk::Chunk::new(&fields, expected.len(), 1024);
                    for row in &expected {
                        for (col, value) in row.iter().enumerate() {
                            chunk.append_datum(col, value);
                        }
                    }
                    tidb_chunk::codec::Codec::new(fields).encode(&chunk)
                };
                assert_eq!(
                    selected.chunks[0].rows_data.as_deref().unwrap(),
                    data,
                    "{table}"
                );
            }
        }
        let columns = tidb_infoschema::infoschema_meta::table_schema(
            "CLUSTER_STATEMENTS_SUMMARY_EVICTED",
        )
        .unwrap();
        let scan_evicted = || {
            outbound.scan(
                &[address.clone()],
                tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_STATEMENTS_SUMMARY_EVICTED")
                    .unwrap(),
                &columns,
                Some(("summary_alice", "127.0.0.1")),
                &tidb_sessionctx::StmtContext::for_query(),
                SessionTimeZone::utc_ref(),
                1,
            )
        };
        assert!(scan_evicted().unwrap_err().to_string().contains("PROCESS"));
        // The receiver loads the account's default roles before admission.
        for sql in [
            "CREATE ROLE summary_observer",
            "GRANT PROCESS ON *.* TO summary_observer",
            "GRANT summary_observer TO summary_alice",
            "SET DEFAULT ROLE summary_observer TO summary_alice",
        ] {
            admin
                .run(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        scan_evicted().unwrap();
        // Exercise SQL -> discovered peer -> receiver, excluding an unpublished
        // local identity. This is a discovery fixture, not another RPC harness.
        address.static_info.id = "remote-summary".into();
        let discovery = Arc::new(Discovery(vec![(
            tidb_domain_serverinfo::serverinfo_syncer::server_info_key_path("remote-summary"),
            address.marshal().unwrap(),
        )]));
        let mut local = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        local.static_info.id = "unpublished-local".into();
        local.static_info.ip = "127.0.0.1".into();
        let mut origin = Session::with_catalog(admin.shared_catalog());
        origin.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_alice", "127.0.0.1", "summary_alice", "%"));
        origin.attach_privileges(privileges.clone());
        origin.set_server_info_syncer(Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(
            local,
            Some(discovery),
        )));
        origin.set_cluster_peer_client(outbound.clone());
        for table in [
            "CLUSTER_STATEMENTS_SUMMARY",
            "CLUSTER_STATEMENTS_SUMMARY_HISTORY",
            "CLUSTER_TIDB_STATEMENTS_STATS",
        ] {
            let output = origin.run(&format!(
                "SELECT INSTANCE FROM information_schema.{table} WHERE DIGEST_TEXT='select ? + ?'"
            ));
            let tidb_session::StmtResult::Rows(rows) = output.unwrap() else {
                panic!("expected SQL rows")
            };
            assert_eq!(rows.len(), 1, "{table}: {rows:?}");
            assert_eq!(
                rows[0][0].as_raw_bytes(),
                Some(b"192.0.2.7:10080".as_slice()),
                "{table}"
            );
        }
        drop(origin);
        drop(outbound);
        drop(server);
    }

    #[test]
    fn cluster_summary_batch_persistent_owner_and_eviction_rows() {
        if crate::isolate_process_globals() {
            return;
        }
        use tidb_stmtsummary::v2::stmtsummary::{
            global_stmt_summary, set_global_stmt_summary, StmtSummary,
        };
        // The store comes up first: its bootstrap's sysvar-cache rebuild
        // publishes tidb_stmt_summary_max_stmt_count's default into the
        // process-global summary, as a new Go domain does.
        let mut session = Session::new();
        let config = tidb_config::config_tree::config::retain_global_config();
        let previous = global_stmt_summary();
        let summary = StmtSummary::new_stmt_summary_4_test(1);
        set_global_stmt_summary(Some(summary.clone()));
        let mut persistent = (*config).clone();
        persistent.instance.stmt_summary_enable_persistent = true;
        tidb_config::config_tree::config::store_global_config(persistent);
        struct Restore(
            Arc<tidb_config::config_tree::config::Config>,
            Option<Arc<StmtSummary>>,
            Arc<StmtSummary>,
        );
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_config::config_tree::config::store_global_config(self.0.clone());
                set_global_stmt_summary(self.1.clone());
                self.2.close();
            }
        }
        let _restore = Restore(config, previous, summary.clone());
        // The user holds PROCESS on the node its task reaches too.
        let _served = serve_own_status_port(&mut session, ProcessRegistry::default(), |session| {
            session.set_process_privilege(true)
        });
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("summary_v2", "localhost", "summary_v2", "%"));
        session.set_process_privilege(true);
        session.run("SELECT 12 + 19").unwrap();
        session.run("SELECT 12 * 19").unwrap();
        let rows = session
            .run("SELECT EVICTED_COUNT FROM information_schema.CLUSTER_STATEMENTS_SUMMARY_EVICTED")
            .unwrap();
        assert_eq!(
            rows,
            tidb_session::StmtResult::Rows(vec![vec![Datum::Int(1)]])
        );
        // Go's `stmtSummaryRetriever` refuses on the node the request reaches,
        // so the requester sees copr's `other error: ...` (1105).
        let error = session
            .run("SELECT * FROM information_schema.CLUSTER_TIDB_STATEMENTS_STATS")
            .unwrap_err();
        let error = error.to_mysql_error();
        assert_eq!(error.code, 1105, "{}", error.message);
        assert!(
            error.message.starts_with("other error: ")
                && error.message.contains("cumulative statement summary"),
            "{}",
            error.message
        );
        session
            .run("SELECT DIGEST_TEXT FROM information_schema.CLUSTER_STATEMENTS_SUMMARY")
            .unwrap();
        // No background collector or v1 substitution is needed for an empty v2 owner.
        summary.clear();
        assert_eq!(
            session
                .local_cluster_table_rows(
                    "CLUSTER_STATEMENTS_SUMMARY_EVICTED",
                    None,
                    SessionTimeZone::utc_ref()
                )
                .unwrap(),
            Vec::<Vec<Datum>>::new()
        );
    }

    #[test]
    fn peer_host_batch_generated_protocol_kill_scan_stream_and_batch() {
        let processes = ProcessRegistry::default();
        let mut store = Session::new();
        store.run("CREATE USER alice, bob").unwrap();
        let privileges = store.privilege_manager().unwrap();
        let target = Arc::new(Target::default());
        let _alice = processes.register(
            10,
            "alice".into(),
            "127.0.0.1:1".into(),
            "test".into(),
            Some(target.clone()),
        );
        let _bob = processes.register(12, "bob".into(), "127.0.0.1:2".into(), "test".into(), None);
        let service = PeerService::new(
            store_sessions(&store),
            processes.clone(),
            privileges.clone(),
            None,
        );
        let server = crate::http_status::start_status_listener_with_routes(
            "127.0.0.1",
            0,
            Arc::new(crate::sql_node::ConnectionTracker::default()),
            "test".into(),
            "test".into(),
            crate::http_status::StatusRoutes {
                peer: Some(service),
                ..Default::default()
            },
        )
        .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mut client =
                tikvpb::tikv_client::TikvClient::connect(format!("http://{}", server.local_addr()))
                    .await
                    .unwrap();
            for query in [true, false] {
                let dag = tipb::DagRequest {
                    executors: vec![tipb::Executor {
                        tp: Some(tipb::ExecType::TypeKill as i32),
                        kill: Some(tipb::Kill {
                            conn_id: Some(10),
                            query: Some(query),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let reply = client.coprocessor(request(dag)).await.unwrap().into_inner();
                assert!(reply.other_error.is_empty(), "{}", reply.other_error);
            }
            assert_eq!(target.queries.load(Ordering::SeqCst), 1);
            assert_eq!(target.connections.load(Ordering::SeqCst), 1);
            let dag = scan(Some("alice"), tipb::EncodeType::TypeDefault);
            let reply = client
                .coprocessor(request(dag.clone()))
                .await
                .unwrap()
                .into_inner();
            assert!(reply.other_error.is_empty(), "{}", reply.other_error);
            let selected = tipb::SelectResponse::decode(reply.data).unwrap();
            let expected =
                tidb_codec::encode_value(&[Datum::UInt(10), Datum::Bytes(b"alice".to_vec())])
                    .unwrap();
            assert_eq!(selected.chunks.len(), 1);
            assert_eq!(selected.chunks[0].rows_data.as_deref().unwrap(), expected);
            let mut stream = client
                .coprocessor_stream(request(dag.clone()))
                .await
                .unwrap()
                .into_inner();
            let response = stream.message().await.unwrap().unwrap();
            let streamed = tipb::StreamResponse::decode(response.data).unwrap();
            let chunk = tipb::Chunk::decode(streamed.data.unwrap().as_slice()).unwrap();
            assert_eq!(chunk.rows_data.as_deref().unwrap(), expected);
            assert!(stream.message().await.unwrap().is_none());
            let columns =
                tidb_infoschema::infoschema_meta::table_schema("CLUSTER_PROCESSLIST")
                    .unwrap();
            let fields = vec![columns[1].1.clone(), columns[2].1.clone()];
            let mut chunk = tidb_chunk::chunk::Chunk::new(&fields, 1, 1024);
            chunk.append_datum(0, &Datum::UInt(10));
            chunk.append_datum(1, &Datum::Bytes(b"alice".to_vec()));
            let reply = client
                .coprocessor(request(scan(Some("alice"), tipb::EncodeType::TypeChunk)))
                .await
                .unwrap()
                .into_inner();
            let selected = tipb::SelectResponse::decode(reply.data).unwrap();
            assert_eq!(
                selected.chunks[0].rows_data.as_deref().unwrap(),
                tidb_chunk::codec::Codec::new(fields).encode(&chunk)
            );
            // The incoming identity loads default roles from the shared registry.
            // A store session blocks on its own runtime, so it runs off this one.
            tidb_goruntime::thread::scope(|scope| {
                scope.spawn(|| {
                    for sql in [
                        "CREATE ROLE observer",
                        "GRANT PROCESS ON *.* TO observer",
                        "GRANT observer TO alice",
                        "SET DEFAULT ROLE observer TO alice",
                    ] {
                        store
                            .run(sql)
                            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
                    }
                });
            });
            let reply = client
                .coprocessor(request(dag.clone()))
                .await
                .unwrap()
                .into_inner();
            let selected = tipb::SelectResponse::decode(reply.data).unwrap();
            let data = selected.chunks[0].rows_data.as_deref().unwrap();
            assert!(data.windows(3).any(|w| w == b"bob"));
            let mut invalid = dag.clone();
            invalid.output_offsets = vec![99];
            assert!(!client
                .coprocessor(request(invalid))
                .await
                .unwrap()
                .into_inner()
                .other_error
                .is_empty());
            let invalid = coprocessor::Request {
                tp: 103,
                data: vec![255].into(),
                ..Default::default()
            };
            assert!(!client
                .coprocessor(invalid)
                .await
                .unwrap()
                .into_inner()
                .other_error
                .is_empty());
            use tikvpb::batch_commands_request::{request::Cmd, Request};
            let batch = tikvpb::BatchCommandsRequest {
                request_ids: vec![77, 78, 79],
                requests: vec![
                    Request {
                        cmd: Some(Cmd::Coprocessor(request(dag).encode_to_vec().into())),
                    },
                    Request {
                        cmd: Some(Cmd::Empty(
                            tikvpb::BatchCommandsEmptyRequest {
                                test_id: 41,
                                delay_time: 0,
                            }
                            .encode_to_vec()
                            .into(),
                        )),
                    },
                    Request { cmd: None },
                ],
                ..Default::default()
            };
            let mut replies = client
                .batch_commands(futures::stream::iter([batch]))
                .await
                .unwrap()
                .into_inner();
            let reply = replies.message().await.unwrap().unwrap();
            assert_eq!(reply.request_ids, [77, 78, 79]);
            use tikvpb::batch_commands_response::response::Cmd as Out;
            assert!(matches!(reply.responses[0].cmd, Some(Out::Coprocessor(_))));
            let Some(Out::Empty(data)) = reply.responses[1].cmd.clone() else {
                panic!("empty reply")
            };
            assert_eq!(
                tikvpb::BatchCommandsEmptyResponse::decode(data)
                    .unwrap()
                    .test_id,
                41
            );
            assert!(replies.message().await.unwrap().is_none());
            let kill = tipb::DagRequest {
                executors: vec![tipb::Executor {
                    tp: Some(tipb::ExecType::TypeKill as i32),
                    kill: Some(tipb::Kill {
                        conn_id: Some(10),
                        query: Some(true),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let malformed = tikvpb::BatchCommandsRequest {
                request_ids: vec![1, 2],
                requests: vec![
                    Request {
                        cmd: Some(Cmd::Coprocessor(request(kill).encode_to_vec().into())),
                    },
                    Request {
                        cmd: Some(Cmd::Empty(vec![255].into())),
                    },
                ],
                ..Default::default()
            };
            let mut replies = client
                .batch_commands(futures::stream::iter([malformed]))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                replies.message().await.unwrap_err().code(),
                tonic::Code::Internal
            );
            assert_eq!(
                target.queries.load(Ordering::SeqCst),
                1,
                "malformed batch executed an earlier KILL"
            );
        });
        // Exercise the maintained synchronous client against this actual host.
        // These requests cross the status socket and share the outgoing fleet.
        let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        info.static_info.ip = server.local_addr().ip().to_string();
        info.static_info.status_port = server.local_addr().port() as usize;
        info.static_info.json_server_id = 17;
        let outbound = peer_client();
        let context = tidb_sessionctx::StmtContext::for_query();
        let columns =
            tidb_infoschema::infoschema_meta::table_schema("CLUSTER_PROCESSLIST").unwrap();
        let rows = outbound
            .scan(
                &[info.clone()],
                tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_PROCESSLIST").unwrap(),
                &columns,
                Some(("bob", "127.0.0.1")),
                &context,
                SessionTimeZone::utc_ref(),
                2,
            )
            .unwrap();
        assert!(rows.warnings.is_empty(), "{:?}", rows.warnings);
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0][1], Datum::UInt(12));
        let global_id = tidb_globalconn::Gcid {
            server_id: 17,
            local_conn_id: 42,
            is_64bits: false,
        };
        let _remote = processes.register(
            global_id.to_conn_id(),
            "remote".into(),
            "peer".into(),
            String::new(),
            Some(target.clone()),
        );
        let sink = Arc::new(tidb_log::MemorySink::default());
        let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
        let (logger, _) = tidb_log::init_test_logger(sink.clone(), &config).unwrap();
        let _restore = tidb_log::replace_globals(logger);
        outbound
            .kill(&[info], global_id, true, &context, SessionTimeZone::utc_ref())
            .unwrap();
        assert_eq!(target.queries.load(Ordering::SeqCst), 2);
        let logged = sink.string();
        let line = format!(
            "[\"Killing connection in current instance redirected from remote TiDB\"] [conn={}] [query=true] [sourceAddr=127.0.0.1]",
            global_id.to_conn_id()
        );
        assert!(logged.contains(&line), "{logged}");
        drop(outbound);
        drop(server);
    }

    fn column_ref(offset: i64, tp: i32) -> tipb::Expr {
        tipb::Expr {
            tp: Some(tipb::ExprType::ColumnRef as i32),
            val: Some({
                let mut bytes = Vec::new();
                tidb_codec::encode_int(&mut bytes, offset);
                bytes
            }),
            field_type: Some(tipb::FieldType {
                tp: Some(tp),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn aggregate(tp: tipb::ExprType, arg: tipb::Expr, ret_tp: i32) -> tipb::Expr {
        tipb::Expr {
            tp: Some(tp as i32),
            children: vec![arg],
            field_type: Some(tipb::FieldType {
                tp: Some(ret_tp),
                ..Default::default()
            }),
            agg_func_mode: Some(tipb::AggFunctionMode::Partial1Mode as i32),
            ..Default::default()
        }
    }

    /// Go `PBPlanBuilder` serves aggregation, TopN, limit and projection
    /// over a cluster-table scan (the chains Go's planner pushes to the TiDB
    /// store), and names any other executor in its refusal.
    #[test]
    fn peer_executor_chains_follow_go_pb_plan_builder() {
        let processes = ProcessRegistry::default();
        let mut store = Session::new();
        for sql in ["CREATE USER alice", "GRANT PROCESS ON *.* TO alice"] {
            store.run(sql).unwrap();
        }
        let privileges = store.privilege_manager().unwrap();
        let _alice = processes.register(
            10,
            "alice".into(),
            "127.0.0.1:1".into(),
            "test".into(),
            None,
        );
        let _bob = processes.register(12, "bob".into(), "127.0.0.1:2".into(), "test".into(), None);
        let service = PeerService::new(store_sessions(&store), processes, privileges, None);
        // Scan columns: USER (offset 0, varchar 15) then ID (offset 1, bigint 8).
        let run = |tail: Vec<tipb::Executor>, offsets: Vec<u32>| {
            let mut dag = scan(Some("alice"), tipb::EncodeType::TypeDefault);
            dag.executors.extend(tail);
            dag.output_offsets = offsets;
            let response = service.handle(request(dag));
            if !response.other_error.is_empty() {
                return Err(response.other_error);
            }
            let selected = tipb::SelectResponse::decode(response.data.as_ref()).unwrap();
            Ok(selected
                .chunks
                .iter()
                .flat_map(|chunk| chunk.rows_data.clone().unwrap_or_default())
                .collect::<Vec<u8>>())
        };
        let encode = |rows: &[Vec<Datum>]| -> Vec<u8> {
            rows.iter()
                .flat_map(|row| tidb_codec::encode_value(row).unwrap())
                .collect()
        };
        let agg = |group_by: Vec<tipb::Expr>, funcs: Vec<tipb::Expr>, tp: tipb::ExecType| {
            tipb::Executor {
                tp: Some(tp as i32),
                aggregation: Some(Box::new(tipb::Aggregation {
                    group_by,
                    agg_func: funcs,
                    ..Default::default()
                })),
                ..Default::default()
            }
        };

        // SELECT COUNT(*): one partial count, no group-by values.
        let count = aggregate(tipb::ExprType::Count, column_ref(1, 8), 8);
        assert_eq!(
            run(
                vec![agg(
                    vec![],
                    vec![count.clone()],
                    tipb::ExecType::TypeAggregation
                )],
                vec![0]
            ),
            Ok(encode(&[vec![Datum::Int(2)]]))
        );
        // GROUP BY user: count and the planner's firstrow per group.
        let first = aggregate(tipb::ExprType::First, column_ref(0, 15), 15);
        for tp in [
            tipb::ExecType::TypeAggregation,
            tipb::ExecType::TypeStreamAgg,
        ] {
            assert_eq!(
                run(
                    vec![agg(
                        vec![column_ref(0, 15)],
                        vec![count.clone(), first.clone()],
                        tp
                    )],
                    vec![0, 1]
                ),
                Ok(encode(&[
                    vec![Datum::Int(1), Datum::Bytes(b"alice".to_vec())],
                    vec![Datum::Int(1), Datum::Bytes(b"bob".to_vec())],
                ]))
            );
        }
        // TopN ordered by id descending.
        let top_n = tipb::Executor {
            tp: Some(tipb::ExecType::TypeTopN as i32),
            top_n: Some(Box::new(tipb::TopN {
                order_by: vec![tipb::ByItem {
                    expr: Some(column_ref(1, 8)),
                    desc: Some(true),
                    ..Default::default()
                }],
                limit: Some(1),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            run(vec![top_n], vec![1, 0]),
            Ok(encode(&[vec![
                Datum::UInt(12),
                Datum::Bytes(b"bob".to_vec())
            ]]))
        );
        // Limit keeps the first rows.
        let limit = tipb::Executor {
            tp: Some(tipb::ExecType::TypeLimit as i32),
            limit: Some(Box::new(tipb::Limit {
                limit: Some(1),
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            run(vec![limit], vec![0]),
            Ok(encode(&[vec![Datum::Bytes(b"alice".to_vec())]]))
        );
        // A projection reorders the output schema.
        let projection = tipb::Executor {
            tp: Some(tipb::ExecType::TypeProjection as i32),
            projection: Some(Box::new(tipb::Projection {
                exprs: vec![column_ref(1, 8)],
                ..Default::default()
            })),
            ..Default::default()
        };
        assert_eq!(
            run(vec![projection], vec![0]),
            Ok(encode(&[vec![Datum::UInt(10)], vec![Datum::UInt(12)]]))
        );
        // Any other executor is refused with Go's message.
        let sender = tipb::Executor {
            tp: Some(tipb::ExecType::TypeExchangeSender as i32),
            ..Default::default()
        };
        assert_eq!(
            run(vec![sender], vec![0]),
            Err("this exec type TypeExchangeSender doesn't support yet".to_owned())
        );
    }

    /// Go's `TableReaderExecutor` on the `kv.TiDB` store for
    /// CLUSTER_SLOW_QUERY: the requester sends the DAG Go's planner pushes
    /// (key ranges from the `time` handle, the scan's `Desc`, the pushed
    /// Selection, Limit, TopN and partial aggregation) and the peer's
    /// `PBPlanBuilder` reads its slow log by the ranges' time window, in the
    /// scan's order.
    ///
    /// Captured from Go: a throwaway `pkg/testkit` probe (`zzprobe_i07`)
    /// wrote the same five-entry slow log, set `time_zone='+00:00'`,
    /// hijacked the mock store's client to record every `kv.TiDB`
    /// coprocessor request and answered it with
    /// `executor.NewCoprocessorDAGHandler(sctx).HandleRequest`; the key
    /// ranges, scan columns/`Desc`, executor chains and result rows below are
    /// what it printed.
    #[test]
    fn cluster_slow_query_reads_follow_go_tidb_store_pushdown() {
        use tidb_proto::tikvpb::tikv_server::{Tikv, TikvServer};
        let dir = std::env::temp_dir().join(format!(
            "cluster-slow-query-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct RemoveDir(std::path::PathBuf);
        impl Drop for RemoveDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _dir = RemoveDir(dir.clone());
        let log_path = dir.join("tidb-slow.log");
        let mut log = String::new();
        for (time, query, query_time) in [
            ("2020-01-01T10:00:00.000000Z", "select 1;", "0.5"),
            ("2020-01-01T12:00:00.000000Z", "select 2;", "2"),
            ("2020-01-02T10:00:00.000000Z", "select 3;", "3"),
            ("2020-01-03T10:00:00.000000Z", "select 4;", "1.5"),
            ("2021-06-01T10:00:00.000000Z", "select 5;", "0.2"),
        ] {
            log.push_str(&format!(
                "# Time: {time}\n# User@Host: root[root] @ localhost [127.0.0.1]\n# Query_time: {query_time}\n{query}\n"
            ));
        }
        std::fs::write(&log_path, log).unwrap();

        // The peer: the node's real coprocessor service, whose sessions read
        // the slow log, behind a recorder of the requests it receives.
        let store = Session::new();
        let catalog = store.shared_catalog();
        let set_log = format!("SET @@tidb_slow_query_file='{}'", log_path.display());
        let inner = PeerService::new(
            Arc::new(move || {
                let mut session = Session::with_catalog(catalog.clone());
                session.run(&set_log).map_err(|error| error.to_string())?;
                Ok(session)
            }),
            ProcessRegistry::default(),
            PrivilegeRegistry::default(),
            None,
        );
        let captured = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::<coprocessor::Request>::new()));
        struct Recorder(PeerService, Arc<tidb_goruntime::sync::Mutex<Vec<coprocessor::Request>>>);
        #[tonic::async_trait]
        impl Tikv for Recorder {
            async fn coprocessor(
                &self,
                request: tonic::Request<coprocessor::Request>,
            ) -> Result<tonic::Response<coprocessor::Response>, tonic::Status> {
                let request = request.into_inner();
                self.1.lock().unwrap().push(request.clone());
                Ok(tonic::Response::new(self.0.handle(request)))
            }
        }
        let service = Recorder(inner, captured.clone());
        let (ready, receive) = tidb_goruntime::chan::unbounded();
        let (stop, done) = tokio::sync::oneshot::channel();
        let worker = tidb_goruntime::go::spawn_os_thread(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    ready.send(listener.local_addr().unwrap()).unwrap();
                    let incoming = futures::stream::unfold(listener, |listener| async move {
                        let stream = listener.accept().await.map(|(stream, _)| stream);
                        Some((stream, listener))
                    });
                    tonic::transport::Server::builder()
                        .add_service(TikvServer::new(service))
                        .serve_with_incoming_shutdown(incoming, async {
                            let _ = done.await;
                        })
                        .await
                        .unwrap();
                });
        });
        struct StopPeer(
            Option<tokio::sync::oneshot::Sender<()>>,
            Option<tidb_goruntime::proc::JoinHandle<()>>,
        );
        impl Drop for StopPeer {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
                self.1.take().unwrap().join().unwrap();
            }
        }
        let _peer = StopPeer(Some(stop), Some(worker));
        let addr = receive.recv().unwrap();

        // The requester: discovery lists only the peer.
        let mut remote = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        remote.static_info.id = "slow-remote".into();
        remote.static_info.ip = addr.ip().to_string();
        remote.static_info.status_port = addr.port() as usize;
        let discovery = Arc::new(Discovery(vec![(
            tidb_domain_serverinfo::serverinfo_syncer::server_info_key_path("slow-remote"),
            remote.marshal().unwrap(),
        )]));
        let mut local = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        local.static_info.id = "slow-local".into();
        local.static_info.ip = "127.0.0.1".into();
        let mut session = Session::with_catalog(store.shared_catalog());
        session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
        session.set_server_info_syncer(Arc::new(
            tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(local, Some(discovery)),
        ));
        session.set_cluster_peer_client(Arc::new(peer_client()));
        session.run("SET @@time_zone='+00:00'").unwrap();

        fn hex(bytes: &[u8]) -> String {
            tidb_goruntime::go_hex::encode_to_string(&bytes)
        }
        const PREFIX: &str = "74c00000000000002f5f72";
        // (query, key ranges after the record prefix, scan column ids, Desc,
        // the executors above the scan, rows).
        type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [i64], bool, &'a [&'a str], &'a [&'a [&'a str]]);
        let cases: &[Case] = &[
            (
                "select time, query from information_schema.cluster_slow_query where time >= '2020-01-01 11:00:00' and time <= '2020-01-02 10:00:00'",
                &[("0419a542b000000000", "0419a544a000000001")],
                &[2, 98],
                false,
                &[],
                &[
                    &["2020-01-01 12:00:00.000000", "select 2;"],
                    &["2020-01-02 10:00:00.000000", "select 3;"],
                ],
            ),
            (
                "select time, query from information_schema.cluster_slow_query order by time desc limit 3",
                &[("01", "fb")],
                &[2, 98],
                true,
                &["Limit 3"],
                &[
                    &["2021-06-01 10:00:00.000000", "select 5;"],
                    &["2020-01-03 10:00:00.000000", "select 4;"],
                    &["2020-01-02 10:00:00.000000", "select 3;"],
                ],
            ),
            (
                "select time, query from information_schema.cluster_slow_query where time between '2020-01-01 00:00:00' and '2020-01-04 00:00:00' order by time desc limit 2",
                &[("0419a5420000000000", "0419a5480000000001")],
                &[2, 98],
                true,
                &["Limit 2"],
                &[
                    &["2020-01-03 10:00:00.000000", "select 4;"],
                    &["2020-01-02 10:00:00.000000", "select 3;"],
                ],
            ),
            (
                "select time from information_schema.cluster_slow_query where time in ('2020-01-01 10:00:00', '2020-01-03 10:00:00') or time > '2021-01-01'",
                &[
                    ("0419a542a000000000", "0419a542a000000001"),
                    ("0419a546a000000000", "0419a546a000000001"),
                    ("0419a8820000000001", "fb"),
                ],
                &[2],
                false,
                &[],
                &[
                    &["2020-01-01 10:00:00.000000"],
                    &["2020-01-03 10:00:00.000000"],
                    &["2021-06-01 10:00:00.000000"],
                ],
            ),
            (
                "select time from information_schema.cluster_slow_query where time > '2020-01-01' and query_time > 1 order by time desc limit 1",
                &[("0419a5420000000001", "fb")],
                &[2, 10],
                true,
                &["Selection", "Limit 1"],
                &[&["2020-01-03 10:00:00.000000"]],
            ),
            (
                "select query from information_schema.cluster_slow_query where query_time > 1 limit 5",
                &[("01", "fb")],
                &[10, 98],
                false,
                &["Selection", "Limit 5"],
                &[&["select 2;"], &["select 3;"], &["select 4;"]],
            ),
            (
                "select query from information_schema.cluster_slow_query order by query_time desc limit 2",
                &[("01", "fb")],
                &[10, 98],
                false,
                &["TopN 2"],
                &[&["select 3;"], &["select 2;"]],
            ),
            (
                "select count(*) from information_schema.cluster_slow_query",
                &[("01", "fb")],
                &[1],
                false,
                &["Aggregation"],
                &[&["5"]],
            ),
            (
                "select avg(query_time), max(query), min(time) from information_schema.cluster_slow_query",
                &[("01", "fb")],
                &[2, 10, 98],
                false,
                &["Aggregation"],
                &[&["1.44", "select 5;", "2020-01-01 10:00:00.000000"]],
            ),
            (
                "select query from information_schema.cluster_slow_query limit 1, 2",
                &[("01", "fb")],
                &[98],
                false,
                &["Limit 3"],
                &[&["select 2;"], &["select 3;"]],
            ),
        ];
        for (sql, ranges, columns, desc, tail, rows) in cases {
            captured.lock().unwrap().clear();
            let tidb_session::StmtResult::Rows(got) = session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}")) else {
                panic!("{sql}: expected rows")
            };
            let got: Vec<Vec<String>> = got
                .iter()
                .map(|row| row.iter().map(|datum| datum.sql_string().unwrap()).collect())
                .collect();
            let want: Vec<Vec<String>> = rows
                .iter()
                .map(|row| row.iter().map(|cell| (*cell).to_owned()).collect())
                .collect();
            assert_eq!(got, want, "{sql}");
            let requests = captured.lock().unwrap().clone();
            assert_eq!(requests.len(), 1, "{sql}");
            let request = &requests[0];
            let got_ranges: Vec<(String, String)> = request
                .ranges
                .iter()
                .map(|range| (hex(&range.start), hex(&range.end)))
                .collect();
            let want_ranges: Vec<(String, String)> = ranges
                .iter()
                .map(|(start, end)| (format!("{PREFIX}{start}"), format!("{PREFIX}{end}")))
                .collect();
            assert_eq!(got_ranges, want_ranges, "{sql}");
            let dag = tipb::DagRequest::decode(request.data.as_ref()).unwrap();
            assert_eq!(
                (dag.time_zone_name.as_deref(), dag.time_zone_offset),
                (Some(""), Some(0)),
                "{sql}"
            );
            let scan = dag.executors[0].tbl_scan.as_ref().unwrap();
            assert_eq!(
                scan.table_id,
                tidb_infoschema::infoschema_meta::memory_table_id("CLUSTER_SLOW_QUERY"),
                "{sql}"
            );
            assert_eq!(
                scan.columns
                    .iter()
                    .map(|column| column.column_id.unwrap())
                    .collect::<Vec<_>>(),
                *columns,
                "{sql}"
            );
            assert_eq!(scan.desc, Some(*desc), "{sql}");
            assert_eq!(scan.primary_column_ids, vec![2], "{sql}");
            let got_tail: Vec<String> = dag.executors[1..]
                .iter()
                .map(|executor| match tipb::ExecType::try_from(executor.tp.unwrap()).unwrap() {
                    tipb::ExecType::TypeLimit => {
                        format!("Limit {}", executor.limit.as_ref().unwrap().limit.unwrap())
                    }
                    tipb::ExecType::TypeTopN => {
                        format!("TopN {}", executor.top_n.as_ref().unwrap().limit.unwrap())
                    }
                    tipb::ExecType::TypeSelection => "Selection".to_owned(),
                    tipb::ExecType::TypeAggregation => "Aggregation".to_owned(),
                    other => format!("{other:?}"),
                })
                .collect();
            assert_eq!(got_tail, *tail, "{sql}");
        }
    }

    /// Go `pbToBroadcastQuery`: three statements run on this instance, and
    /// everything else is refused before execution.
    #[test]
    fn peer_broadcast_query_runs_only_the_go_statements() {
        let ran = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::<String>::new()));
        let recorded = Arc::clone(&ran);
        let broadcast = |service: &PeerService, query: &str| {
            let dag = tipb::DagRequest {
                executors: vec![tipb::Executor {
                    tp: Some(tipb::ExecType::TypeBroadcastQuery as i32),
                    broadcast_query: Some(tipb::BroadcastQuery {
                        query: Some(query.to_owned()),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            };
            service.handle(request(dag)).other_error
        };
        let store = Session::new();
        let bare = PeerService::new(
            store_sessions(&store),
            ProcessRegistry::default(),
            PrivilegeRegistry::default(),
            None,
        );
        assert_eq!(
            broadcast(&bare, "ADMIN RELOAD BINDINGS"),
            "broadcast query execution is not installed"
        );
        let service = bare.with_broadcast_query_runner(Arc::new(move |query: &str| {
            recorded.lock().unwrap().push(query.to_owned());
            Ok(())
        }));
        for query in [
            "ADMIN RELOAD BINDINGS",
            "FLUSH STATS_DELTA test.t CLUSTER",
            "REFRESH STATS test.t",
        ] {
            assert_eq!(broadcast(&service, query), "", "{query}");
        }
        assert_eq!(
            broadcast(&service, "SELECT 1"),
            "unexpected statement SELECT 1 in broadcast query"
        );
        assert_eq!(
            broadcast(&service, "ADMIN CHECK TABLE t"),
            "unexpected admin statement ADMIN CHECK TABLE t in broadcast query"
        );
        assert_eq!(
            broadcast(&service, "FLUSH PRIVILEGES"),
            "unexpected flush statement FLUSH PRIVILEGES in broadcast query"
        );
        assert_eq!(
            *ran.lock().unwrap(),
            [
                "ADMIN RELOAD BINDINGS",
                "FLUSH STATS_DELTA test.t CLUSTER",
                "REFRESH STATS test.t"
            ]
        );
    }
}

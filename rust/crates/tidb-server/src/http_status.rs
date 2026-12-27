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

//! Go's shared status HTTP/gRPC listener, with one joined shutdown owner.
#[cfg(test)]
use tidb_goruntime::proc::GoBlockOn as _;
use crate::sql_node::ConnectionTracker;
#[cfg(test)]
use std::io::{Read, Write};
use std::sync::Arc;

/// Owns the status socket, connections and runtime until node shutdown.
pub struct StatusServer {
    local_addr: std::net::SocketAddr,
    stop: tokio::sync::watch::Sender<bool>,
    interrupt: Arc<tidb_goruntime::notify::Notify>,
    worker: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

/// The accept goroutine's stack (reserved, committed as touched).
const STATUS_ACCEPT_STACK: usize = 1 << 20;

impl StatusServer {
    /// The address actually bound by this server.
    #[must_use]
    pub const fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }
}
/// Go `Server.GetStatusServerAddr`: whether the status server is on, and
/// the address a peer reaches it at.
#[must_use]
pub fn get_status_server_addr(report_status: bool, status_addr: &str, advertise_address: &str) -> (bool, String) {
    if !report_status {
        return (false, String::new());
    }
    if status_addr.contains(tidb_config::config_tree::config::DEF_STATUS_HOST) {
        if !advertise_address.is_empty() {
            return (true, status_addr.replace(tidb_config::config_tree::config::DEF_STATUS_HOST, advertise_address));
        }
        return (false, String::new());
    }
    (true, status_addr.to_owned())
}

/// Go `Server.Run`'s `InitServerAddr(s.GetStatusServerAddr())`, once the
/// status server listens on `status_host:status_port`.
pub fn init_mpp_coordinator_server_addr(status_host: &str, status_port: u16) {
    let (server_on, server_addr) = get_status_server_addr(
        true,
        &tidb_session::domain::join_host_port(status_host, status_port),
        &tidb_config::config_tree::config::get_global_config().advertise_address,
    );
    tidb_executor::mppcoordmanager::INSTANCE_MPP_COORDINATOR_MANAGER.init_server_addr(server_on, &server_addr);
}

impl Drop for StatusServer {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.interrupt.notify_one();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Reads the catalog the status server answers `/schema` from.
///
/// A closure rather than a snapshot because the node's catalog moves as DDL
/// lands, and Go answers `/schema` from `GetLatest()` each time.
pub type SchemaSource = Arc<dyn Fn() -> tidb_infoschema::SessionExtendedInfoSchema + Send + Sync>;

/// Binds and serves `GET /status` in a background thread.
pub fn start_status_listener(
    host: &str,
    port: u16,
    tracker: Arc<ConnectionTracker>,
    version: String,
    git_hash: String,
) -> std::io::Result<StatusServer> {
    start_status_listener_with_routes(
        host,
        port,
        tracker,
        version,
        git_hash,
        StatusRoutes::default(),
    )
}

/// The routes a node can serve beyond `/status`, each `None` when this node
/// has no source for it.
#[derive(Default, Clone)]
pub struct StatusRoutes {
    /// Go `setupAutoIDService`'s service, registered on the status gRPC
    /// server of a TiKV node.
    pub auto_id: Option<Arc<tidb_autoid_service::Service>>,
    /// Go status handlers over the opened store and its domain.
    pub keyspace_domain: Option<Arc<tidb_domain_core::domain::Domain>>,
    /// Go's `/schema` family, read from the live catalog.
    pub schema: Option<SchemaSource>,
    /// Live configuration and the node's shared runtime settings owners.
    pub settings: Option<crate::http_settings::Settings>,
    /// Local generated TiKV service shared by peer KILL and memory-table scans.
    pub peer: Option<crate::peer_rpc::PeerService>,
    /// Cluster TLS policy, shared with outgoing transports.
    pub security: tidb_pd_client::ClusterSecurity,
    /// Go `infosync`'s server-info syncer, which `/labels` republishes the
    /// labels through.
    pub server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    /// Go `do.DDL().OwnerManager()`, which `/info`, `/info/all` and
    /// `/ddl/owner/resign` ask.
    pub ddl_owner: Option<Arc<dyn tidb_owner::Manager>>,
    /// The DDL history `/ddl/history` scans (Go reads the store's meta).
    pub ddl_history: Option<Arc<dyn tidb_ddl::ddl_history::DdlJobHistoryStore>>,
    /// Go `TxnGCStatesHandler`'s store, whose PD answers `/txn-gc-states`.
    pub transactions: Option<Arc<dyn tidb_domain_core::cluster_transactions::ClusterTransactions>>,
    /// Go `Domain.Reload`, which `/tiflash/replica?reload=true` runs first.
    pub schema_reload: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>>,
    /// Go `StatsHandle().DumpStatsToJSON(db, table, nil, dumpPartitionStats)`
    /// for the named table of the latest schema, as JSON text.
    pub stats_dump: Option<StatsDump>,
    /// Go `SchemaStorageHandler`'s storage rows of a database or one table.
    pub schema_storage: Option<SchemaStorage>,
    /// Go `TTLJobTriggerHandler`'s `ttlclient.TriggerNewTTLJob` over the
    /// domain's TTL job manager.
    pub ttl_job_trigger: Option<TtlJobTrigger>,
    /// Go `StatsPriorityQueueHandler`'s `GetPriorityQueueSnapshot`, as JSON
    /// text.
    pub stats_priority_queue: Option<StatsPriorityQueue>,
    /// Go `TikvHandlerTool`'s region cache and PD for `/regions/*` and
    /// `/tables/{db}/{table}/{regions,ranges,disk-usage}`, which Go serves
    /// only for a TiKV store.
    pub regions: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Go `TikvHandlerTool`'s store for `/mvcc/*`, which Go serves for
    /// every store.
    pub mvcc: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Go `ClusterUpgradeHandler`'s store for `/upgrade/{op}`.
    pub cluster_upgrade: Option<crate::upgrade_handler::ClusterUpgrade>,
    /// Go `FlashReplicaDeprecatedHandler`'s store.
    pub flash_replica_deprecated: Option<crate::tikv_handler::FlashReplicaDeprecated>,
    /// Go `s.dom.GetExtractHandle()` for `/extract_task/dump`.
    pub extract_handle: Option<Arc<tidb_domain::extract::ExtractHandle>>,
    /// Go `ProfileHandler`'s session for `/metrics/profile`.
    pub metrics_profile: Option<crate::tikv_handler::MetricsProfileSession>,
    /// Go `TestHandler`'s `gcworker.RunResolveLocks` over the node's store,
    /// for the `enableTestAPI` route `/test/gc/resolvelock`.
    pub gc_resolve_locks: Option<GcResolveLocks>,
}

/// Go `gcworker.RunResolveLocks(ctx, store, pd, safePoint, "testGCWorker", 3)`.
pub type GcResolveLocks = Arc<dyn Fn(u64) -> Result<(), String> + Send + Sync>;

/// Go `StatsHandle().GetPriorityQueueSnapshot()` marshaled.
pub type StatsPriorityQueue = Arc<dyn Fn() -> Result<String, String> + Send + Sync>;

/// Go `StatsPriorityQueueHandler` (`/stats/priority-queue`).
fn stats_priority_queue_response(path: &str, source: Option<&StatsPriorityQueue>) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    if route != "/stats/priority-queue" {
        return None;
    }
    Some(source?())
}

/// Go `ttlcient.TriggerNewTTLJob(ctx, dom.TTLJobManager().GetCommandCli(),
/// db, table)`: the response's JSON text.
pub type TtlJobTrigger = Arc<dyn Fn(&str, &str) -> Result<String, String> + Send + Sync>;

/// Go `TTLJobTriggerHandler` (`/test/ttl/trigger/{db}/{table}`): starts a TTL
/// job now instead of at its schedule.
fn ttl_job_trigger_response(
    path: &str,
    request: &str,
    trigger: Option<&TtlJobTrigger>,
) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    let rest = route.strip_prefix("/test/ttl/trigger/")?;
    let (db, table) = rest.split_once('/').filter(|(db, table)| !db.is_empty() && !table.is_empty() && !table.contains('/'))?;
    if request.split_whitespace().next() != Some("POST") {
        return Some(Err("This api only support POST method".to_owned()));
    }
    let trigger = trigger?;
    let (db_name, table_name) = (db.to_lowercase(), table.to_lowercase());
    let response = trigger(&db_name, &table_name);
    match &response {
        Ok(body) => tidb_logutil::bg_logger().info(
            "trigger TTL job manually successfully",
            &[
                tidb_log::Field::new("dbName", tidb_log::Value::Str(db_name)),
                tidb_log::Field::new("tableName", tidb_log::Value::Str(table_name)),
                tidb_log::Field::new("response", tidb_log::Value::Reflect(body.clone())),
            ],
        ),
        Err(error) => tidb_logutil::bg_logger().error(
            "failed to trigger new TTL job",
            &[tidb_log::Field::new("error", tidb_log::Value::Str(error.clone()))],
        ),
    }
    Some(response)
}

/// Go `getSchemaTablesStorageInfo` + `WriteData` for `/schema_storage`
/// (`db`, `table`), as JSON text.
pub type SchemaStorage = Arc<dyn Fn(Option<&str>, Option<&str>) -> Result<String, String> + Send + Sync>;

/// The variables of the mux routes `prefix`, `prefix/{a}`, `prefix/{a}/{b}`,
/// ..., each one non-empty path segment. `None` for another route, one with
/// a trailing slash included.
fn route_vars<'a>(route: &'a str, prefix: &str) -> Option<Vec<&'a str>> {
    let rest = route.strip_prefix(prefix)?;
    if rest.is_empty() {
        return Some(Vec::new());
    }
    let vars: Vec<&str> = rest.strip_prefix('/')?.split('/').collect();
    vars.iter().all(|var| !var.is_empty()).then_some(vars)
}

/// Go `SchemaStorageHandler` (`/schema_storage`, `/schema_storage/{db}`,
/// `/schema_storage/{db}/{table}`).
fn schema_storage_response(path: &str, storage: Option<&SchemaStorage>) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    let parts = route_vars(route, "/schema_storage")?;
    let (db, table) = match parts.as_slice() {
        [] => (None, None),
        [db] => (Some(*db), None),
        [db, table] => (Some(*db), Some(*table)),
        _ => return None,
    };
    let storage = storage?;
    Some(storage(db, table))
}

/// Dumps one table's statistics as JSON (`db`, `table`, which dump).
pub type StatsDump = Arc<dyn Fn(&str, &str, StatsDumpRequest) -> Result<String, String> + Send + Sync>;

/// The dump a `/stats/dump` route asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsDumpRequest {
    /// Go `StatsHandler`: the latest statistics, `dumpPartitionStats`.
    Latest {
        /// Go `dumpPartitionStats`.
        dump_partition_stats: bool,
    },
}

/// Bind HTTP and generated gRPC routes on Go's shared status port.
pub fn start_status_listener_with_routes(
    host: &str,
    port: u16,
    tracker: Arc<ConnectionTracker>,
    version: String,
    git_hash: String,
    routes: StatusRoutes,
) -> std::io::Result<StatusServer> {
    crate::server_metrics::init();
    let tls = crate::status_transport::tls_acceptor(&routes.security)?;
    let listener = crate::net_listen::listen_tcp(host, port, false)?;
    listener.set_nonblocking(true)?;
    let local_addr = listener.local_addr()?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let interrupt = Arc::new(tidb_goruntime::notify::Notify::new());
    let accept_interrupt = Arc::clone(&interrupt);
    let global = tidb_config::config_tree::config::get_global_config();
    let config = global.status.clone();
    let cors: Arc<str> = global.cors.as_str().into();
    std::sync::LazyLock::force(&BALLAST);
    // Go `NewRPCServer`: the diagnostics service searches the configured log file.
    let diagnostics = tidb_sysutil::DiagnosticsServer::new(global.log.file.filename.clone());
    // Go `go s.startHTTPServer()`: the accept loop is a goroutine.
    let worker = tidb_goruntime::proc::go(STATUS_ACCEPT_STACK, move || {
            {
                let max_send = config.grpc_max_send_msg_size.max(0) as usize;
                let mut grpc = tonic::service::Routes::new(
                    tidb_proto::diagnosticspb::diagnostics_server::DiagnosticsServer::new(
                        diagnostics,
                    )
                    .max_encoding_message_size(max_send),
                );
                if let Some(peer) = routes.peer.clone() {
                    grpc = grpc.add_service(
                        tidb_proto::tikvpb::tikv_server::TikvServer::new(peer)
                            .max_encoding_message_size(max_send),
                    );
                }
                // Go `setupAutoIDService`'s `pb.RegisterAutoIDAllocServer`.
                if tidb_keyspace::is_multi_keyspace_mode() {
                    grpc = grpc.add_service(
                        tikv_client::proto::autoid::auto_id_alloc_server::AutoIdAllocServer::new(
                            tidb_autoid_service::keyspaces::KeyspacesGrpcService,
                        )
                        .max_encoding_message_size(max_send),
                    );
                } else if let Some(service) = routes.auto_id.clone() {
                    grpc = grpc.add_service(
                        tikv_client::proto::autoid::auto_id_alloc_server::AutoIdAllocServer::new(
                            tidb_autoid_service::GrpcService(service),
                        )
                        .max_encoding_message_size(max_send),
                    );
                }
                // Go `topsql.RegisterPubSubServer(s)`.
                if let Some(pub_sub) = tidb_topsql::register_pub_sub_server() {
                    grpc = grpc.add_service(pub_sub.max_encoding_message_size(max_send));
                }
                let router = grpc.into_axum_router();
                let router = router.fallback(move |request: axum::extract::Request| {
                    let (tracker, version, git_hash, routes) = (
                        tracker.clone(),
                        version.clone(),
                        git_hash.clone(),
                        routes.clone(),
                    );
                    let cors = Arc::clone(&cors);
                    async move {
                        let mut response = http_response(request, tracker, version, git_hash, routes).await;
                        set_cors_headers(&mut response, &cors);
                        response
                    }
                });
                // Go closes HTTP and stops gRPC immediately. The transport ends
                // every connection and incomplete TLS handshake on stop.
                if let Err(error) = crate::status_transport::serve(listener, tls, router, config, stopped, &accept_interrupt) {
                    eprintln!("status listener failed: {error}");
                }
            }
        })?;
    Ok(StatusServer {
        local_addr,
        stop,
        interrupt,
        worker: Some(worker),
    })
}

async fn http_response(
    request: axum::extract::Request,
    tracker: Arc<ConnectionTracker>,
    version: String,
    git_hash: String,
    routes: StatusRoutes,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let (parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, 10 << 20).await {
        Ok(body) => body,
        Err(error) => {
            return (axum::http::StatusCode::BAD_REQUEST, error.to_string()).into_response();
        }
    };
    let body = match std::str::from_utf8(&bytes) {
        Ok(body) => body,
        Err(error) => {
            return (axum::http::StatusCode::BAD_REQUEST, error.to_string()).into_response();
        }
    };
    let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    if url_path(path) == "/debug/traceevent" {
        return traceevent_response(body);
    }
    let mut request = format!("{} {} HTTP/1.1\r\n", parts.method, path);
    for (name, value) in &parts.headers {
        if name != "transfer-encoding" && name != "content-length" {
            if let Ok(value) = value.to_str() {
                request.push_str(&format!("{name}: {value}\r\n"));
            }
        }
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    let path = path.to_owned();
    let peer = parts.extensions.get::<crate::user_admin_handler::StatusPeer>().cloned().unwrap_or_default();
    // Go `net/http.Request.Context`: cancel when the request future ends,
    // including a dropped connection while its synchronous handler is running.
    struct RequestContextGuard(tidb_gocontext::CancelFunc);
    impl Drop for RequestContextGuard {fn drop(&mut self) {self.0.cancel();}}
    let (context,cancel)=tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
    let _request_context=RequestContextGuard(cancel);
    // Go net/http runs handlers independently of the SQL transport runtime.
    // A Tokio blocking worker still carries a runtime handle, which the native
    // synchronous TiKV snapshot client correctly refuses. Use the same worker
    // boundary as SQL connections and domain background sessions.
    let (send,receive)=tokio::sync::oneshot::channel();
    if let Err(error)=tidb_worker_stack::sql_worker_thread("status-handler").spawn(move || {
        let response=route_response_with_context(&path, &request, &tracker, &version, &git_hash, &routes,&context,&peer);
        let _=send.send(response);
    }) {
        return (axum::http::StatusCode::INTERNAL_SERVER_ERROR,error.to_string()).into_response();
    }
    match receive.await {
        Ok(response)=>response,
        Err(error)=>(axum::http::StatusCode::INTERNAL_SERVER_ERROR,error.to_string()).into_response(),
    }
}

/// Go `traceeventCounter`: one `/debug/traceevent` stream at a time.
static TRACEEVENT_STREAMING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Go `http.Error`: the text, a newline, `text/plain` and `nosniff`.
fn http_error(code: u16, text: &str) -> axum::response::Response {
    axum::http::Response::builder()
        .status(code)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-content-type-options", "nosniff")
        .body(axum::body::Body::from(format!("{text}\n")))
        .expect("status response headers")
}

/// Go `json.Unmarshal` into an initialized value: the request's fields
/// replace the defaults they name, objects merging field by field.
fn overlay_json(base: &mut serde_json::Value, overlay: serde_json::Value) {
    match (base, overlay) {
        (serde_json::Value::Object(base), serde_json::Value::Object(overlay)) => {
            for (key, value) in overlay {
                match base.get_mut(&key) {
                    Some(slot) => overlay_json(slot, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (base, overlay) => *base = overlay,
    }
}

/// Go `traceeventHandler` (`/debug/traceevent`): a server-sent event stream
/// of the flight recorder's events, one request at a time, configured by
/// the request's JSON body over `FlightRecorderConfig.Initialize`.
fn traceevent_response(body: &str) -> axum::response::Response {
    use std::sync::atomic::Ordering;
    if TRACEEVENT_STREAMING.swap(true, Ordering::SeqCst) {
        return http_error(429, "http api /debug/traceevent only allow one request at a time");
    }
    struct Release;
    impl Drop for Release {
        fn drop(&mut self) {
            TRACEEVENT_STREAMING.store(false, Ordering::SeqCst);
        }
    }
    let release = Release;
    let mut config = tidb_traceevent::FlightRecorderConfig::default();
    config.initialize();
    if !body.is_empty() {
        let overlay = match serde_json::from_str::<serde_json::Value>(body) {
            Ok(overlay) => overlay,
            Err(error) => return http_error(400, &format!("decode json failed: {error}")),
        };
        let mut merged = serde_json::to_value(&config).expect("the config serializes");
        overlay_json(&mut merged, overlay);
        config = match serde_json::from_value(merged) {
            Ok(config) => config,
            Err(error) => return http_error(400, &format!("decode json failed: {error}")),
        };
    }
    tidb_logutil::bg_logger().info(
        "http api /debug/traceevent called",
        &[tidb_log::Field::new(
            "config",
            tidb_log::Value::Str(serde_json::to_string(&config).unwrap_or_default()),
        )],
    );
    let (events_tx, events_rx) = tidb_goruntime::chan::bounded(256);
    let recorder = match tidb_traceevent::start_http_flight_recorder(events_tx, config) {
        Ok(recorder) => recorder,
        Err(error) => return http_error(400, &format!("validate config failed: {error}")),
    };
    let (chunks_tx, chunks_rx) = tokio::sync::mpsc::channel::<Result<Vec<u8>, std::io::Error>>(16);
    tidb_goruntime::go::spawn_os_thread(move || {
        let _release = release;
        loop {
            match events_rx.recv_timeout(std::time::Duration::from_millis(200)) {
                Ok(events) => {
                    let rendered = tidb_traceevent::convert_events_for_rendering(&events);
                    // Go `json.NewEncoder(w).Encode`: HTML-escaped, newline-ended.
                    let json = tidb_stringutil::go_json_html_escape(
                        &serde_json::to_string(&rendered).unwrap_or_else(|_| "null".to_owned()),
                    );
                    if chunks_tx.blocking_send(Ok(format!("data: {json}\n\n\n").into_bytes())).is_err() {
                        break;
                    }
                }
                Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) if !chunks_tx.is_closed() => {}
                Err(_) => break,
            }
        }
        tidb_logutil::bg_logger().info("http api /debug/traceevent client disconnected", &[]);
        recorder.close();
    });
    let stream = futures::stream::unfold(chunks_rx, |mut rx| async move { rx.recv().await.map(|chunk| (chunk, rx)) });
    axum::http::Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("connection", "keep-alive")
        .body(axum::body::Body::from_stream(stream))
        .expect("status response headers")
}

/// Go `DDLHookHandler` at `/test/ddl/hook`: POST `ddl_hook=ctc_hook` makes
/// each step of a `MODIFY COLUMN` job in a delete-only, write-only or
/// write-reorganization state wait half a second before it runs
/// (`beforeRunOneJobStep`), and `default_hook` removes that.
pub(crate) fn ddl_hook_answer(path: &str, request: &str) -> Option<Result<String, String>> {
    const BEFORE_RUN_ONE_JOB_STEP: &str = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep";
    let (route, query) = (&*url_path(path), raw_query(path));
    if route != "/test/ddl/hook" {
        return None;
    }
    if request.split(' ').next() != Some("POST") {
        return Some(Err("This api only support POST method".to_owned()));
    }
    let hook = form_value(&request_form(query, request).0, "ddl_hook");
    match hook.as_str() {
        "ctc_hook" => {
            let _ = tidb_failpoint::enable_call(BEFORE_RUN_ONE_JOB_STEP, |job: &mut dyn std::any::Any| {
                let Some(job) = job.downcast_ref::<tidb_model::Job>() else {
                    return;
                };
                tidb_logutil::bg_logger().info(
                    "on job run before",
                    &[tidb_log::Field::new("job", tidb_log::Value::Str(job.to_string()))],
                );
                // Only block the ctc type ddl here.
                if job.type_ != tidb_model::ActionType::ACTION_MODIFY_COLUMN {
                    return;
                }
                if matches!(
                    job.schema_state,
                    tidb_model::SchemaState::DELETE_ONLY
                        | tidb_model::SchemaState::WRITE_ONLY
                        | tidb_model::SchemaState::WRITE_REORGANIZATION
                ) {
                    tidb_logutil::bg_logger().warn(
                        &format!("[DDL_HOOK] Hang for 0.5 seconds on {} state triggered", job.schema_state),
                        &[],
                    );
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(500));
                }
            });
        }
        "default_hook" => tidb_failpoint::disable(BEFORE_RUN_ONE_JOB_STEP),
        _ => {}
    }
    tidb_logutil::bg_logger().info(
        "change ddl hook success",
        &[tidb_log::Field::new("to_ddl_hook", tidb_log::Value::Str(hook))],
    );
    Some(Ok("\"success!\"".to_owned()))
}

/// Go's `enableTestAPI`-failpoint `TestHandler` at `/test/{mod}/{op}`:
/// module `gc`'s `resolvelock?safepoint={uint64}` resolves every lock
/// before the safe point, one GC at a time.
#[cfg(feature = "failpoints")]
fn test_handler_answer(path: &str, request: &str, routes: &StatusRoutes) -> Option<Result<String, String>> {
    // Go `TestHandler.gcIsRunning`.
    static GC_IS_RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    let (route, query) = (&*url_path(path), raw_query(path));
    let ["", "test", module, op] = route.split('/').collect::<Vec<_>>()[..] else {
        return None;
    };
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/enableTestAPI")?;
    let (module, op) = (module.to_lowercase(), op.to_lowercase());
    if module != "gc" {
        return Some(Err(format!("module({module}) not supported")));
    }
    if GC_IS_RUNNING
        .compare_exchange(false, true, std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst)
        .is_err()
    {
        return Some(Err("GC is running".to_owned()));
    }
    let answer = (|| {
        if op != "resolvelock" {
            return Err(format!("operation({op}) not supported"));
        }
        let safe_point = form_value(&request_form(query, request).0, "safepoint");
        let parsed = tidb_go_strconv::parse_uint(&safe_point, 10, 64)
            .map_err(|_| format!("parse safePoint({safe_point}) failed"))?;
        tidb_logutil::bg_logger().info(
            "start resolving locks",
            &[tidb_log::Field::new("safePoint", tidb_log::Value::U64(parsed))],
        );
        let resolve_locks = routes.gc_resolve_locks.as_ref().ok_or_else(|| "resolveLocks failed: no store".to_owned())?;
        resolve_locks(parsed).map_err(|error| format!("resolveLocks failed: {error}"))?;
        // Go writes nothing on success.
        Ok(String::new())
    })();
    GC_IS_RUNNING.store(false, std::sync::atomic::Ordering::SeqCst);
    Some(answer)
}

#[cfg(not(feature = "failpoints"))]
fn test_handler_answer(_path: &str, _request: &str, _routes: &StatusRoutes) -> Option<Result<String, String>> {
    None
}

/// Go's `enableTestAPI`-failpoint `DeleteKeyHandler` routes.
#[cfg(feature = "failpoints")]
fn delete_key_answer(path: &str, request: &str, routes: &StatusRoutes) -> Option<Result<String, String>> {
    let (schema, transactions) = routes.schema.as_ref().zip(routes.transactions.as_ref())?;
    crate::mvcc_routes::delete_key_response(path, request, schema.as_ref(), transactions)
}

#[cfg(not(feature = "failpoints"))]
fn delete_key_answer(_path: &str, _request: &str, _routes: &StatusRoutes) -> Option<Result<String, String>> {
    None
}

/// Go's `enableTestAPI`-failpoint route `/fail/{name}` over
/// `failpoint.HttpHandler`: PUT enables the named failpoint with the body's
/// terms, GET reads one (or, at `/fail/`, every enabled one) and DELETE
/// disables it.
#[cfg(feature = "failpoints")]
fn failpoint_response(path: &str, request: &str) -> Option<axum::response::Response> {
    let route = &*url_path(path);
    if !route.starts_with("/fail/") || tidb_failpoint::eval("github.com/pingcap/tidb/pkg/server/enableTestAPI").is_none() {
        return None;
    }
    let key = &route["/fail/".len()..];
    let method = request.split(' ').next().unwrap_or_default();
    let no_content = || {
        axum::http::Response::builder()
            .status(204)
            .body(axum::body::Body::empty())
            .expect("status response headers")
    };
    let enabled = || tidb_failpoint::list().into_iter().collect::<std::collections::BTreeMap<_, _>>();
    let not_exist = |key: &str| format!("error on {key}: failpoint: failpoint does not exist");
    let text = |code: u16, body: String| {
        axum::http::Response::builder()
            .status(code)
            .header("content-type", "text/plain; charset=utf-8")
            .header("x-content-type-options", "nosniff")
            .body(axum::body::Body::from(body))
            .expect("status response headers")
    };
    Some(match method {
        "PUT" => {
            let terms = request.split_once("\r\n\r\n").map_or("", |(_, body)| body);
            match tidb_failpoint::enable(key, terms) {
                Ok(()) => no_content(),
                Err(_) => http_error(400, &format!("failed to set failpoint {key}")),
            }
        }
        "GET" if key.is_empty() => {
            let lines: Vec<String> = enabled().into_iter().map(|(name, status)| format!("{name}={status}")).collect();
            text(200, format!("{}\n", lines.join("\n")))
        }
        // Go writes the (empty) status after the error text.
        "GET" => match enabled().get(key) {
            Some(status) => text(200, format!("{status}\n")),
            None => text(404, format!("failed to GET: {}\n\n", not_exist(key))),
        },
        "DELETE" if enabled().contains_key(key) => {
            tidb_failpoint::disable(key);
            no_content()
        }
        "DELETE" => http_error(400, &format!("failed to delete failpoint {}", not_exist(key))),
        _ => {
            let mut response = http_error(405, "Method not allowed");
            response
                .headers_mut()
                .insert("allow", axum::http::HeaderValue::from_static("PUT"));
            response
        }
    })
}

/// Go `withProfilingRequestLog(pprof.Cmdline)`: the process's arguments,
/// NUL-separated.
fn debug_pprof_cmdline_response(request: &str) -> axum::response::Response {
    let method = request.split(' ').next().unwrap_or_default();
    tidb_logutil::bg_logger().info(
        "profiling request received",
        &[
            tidb_log::Field::new("method", tidb_log::Value::Str(method.to_owned())),
            tidb_log::Field::new("path", tidb_log::Value::Str("/debug/pprof/cmdline".to_owned())),
        ],
    );
    axum::http::Response::builder()
        .status(200)
        .header("x-content-type-options", "nosniff")
        .header("content-type", "text/plain; charset=utf-8")
        .body(axum::body::Body::from(std::env::args().collect::<Vec<_>>().join("\0")))
        .expect("status response headers")
}

/// Go `withProfilingRequestLog(pprof.Symbol)`: each `+`-separated program
/// counter of the POST body (or, for a GET, the raw query) that names a
/// function, as `%#x name`, then `num_symbols: 1` (pprof reads only whether
/// symbols exist).
fn debug_pprof_symbol_response(path: &str, request: &str) -> axum::response::Response {
    let method = request.split(' ').next().unwrap_or_default();
    tidb_logutil::bg_logger().info(
        "profiling request received",
        &[
            tidb_log::Field::new("method", tidb_log::Value::Str(method.to_owned())),
            tidb_log::Field::new("path", tidb_log::Value::Str("/debug/pprof/symbol".to_owned())),
        ],
    );
    let input = if method == "POST" {
        request.split_once("\r\n\r\n").map_or("", |(_, body)| body)
    } else {
        raw_query(path)
    };
    let mut out = String::new();
    for word in input.split('+') {
        // Go `strconv.ParseUint(word, 0, 64)`: a 0x / 0o / 0b prefix picks the base.
        let parsed = if let Some(hex) = word.strip_prefix("0x").or_else(|| word.strip_prefix("0X")) {
            u64::from_str_radix(hex, 16)
        } else if let Some(octal) = word.strip_prefix("0o").or_else(|| word.strip_prefix("0O")) {
            u64::from_str_radix(octal, 8)
        } else if let Some(binary) = word.strip_prefix("0b").or_else(|| word.strip_prefix("0B")) {
            u64::from_str_radix(binary, 2)
        } else if word.len() > 1 && word.starts_with('0') {
            u64::from_str_radix(&word[1..], 8)
        } else {
            word.parse::<u64>()
        };
        let pc = parsed.unwrap_or(0);
        if pc == 0 {
            continue;
        }
        // Go `runtime.FuncForPC(pc).Name()`. `resolve` takes a return address
        // and looks up the byte before it.
        let mut name = None;
        backtrace::resolve(pc.wrapping_add(1) as usize as *mut std::ffi::c_void, |symbol| {
            if name.is_none() {
                name = symbol.name().map(|name| name.to_string());
            }
        });
        if let Some(name) = name {
            out.push_str(&format!("{pc:#x} {name}\n"));
        }
    }
    out.push_str("num_symbols: 1\n");
    axum::http::Response::builder()
        .status(200)
        .header("x-content-type-options", "nosniff")
        .header("content-type", "text/plain; charset=utf-8")
        .body(axum::body::Body::from(out))
        .expect("status response headers")
}

/// Go `r.URL.Path`: the path of a request target with its escapes decoded.
/// `route_response_with_context` refuses a malformed escape before any
/// handler reads the path.
pub(crate) fn url_path(target: &str) -> String {
    let path = target.split_once('?').map_or(target, |(path, _)| path);
    tidb_go_url::path_unescape(path.as_bytes())
        .map_or_else(|_| path.to_owned(), |path| String::from_utf8_lossy(&path).into_owned())
}

/// Go `r.URL.RawQuery`.
pub(crate) fn raw_query(target: &str) -> &str {
    target.split_once('?').map_or("", |(_, query)| query)
}

/// Go `r.URL.Query().Get(key)`.
pub(crate) fn query_value(query: &str, key: &str) -> String {
    form_value(&tidb_go_url::parse_query(query).0, key)
}

/// Go `cleanPath` of `net/http.ServeMux` and `gorilla/mux`: the rooted path
/// without empty, `.` and `..` elements, keeping a trailing slash.
fn clean_path(path: &str) -> String {
    let mut elements = Vec::new();
    for element in path.split('/') {
        match element {
            "" | "." => {}
            ".." => {
                elements.pop();
            }
            element => elements.push(element),
        }
    }
    let mut cleaned = format!("/{}", elements.join("/"));
    if path.ends_with('/') && cleaned != "/" {
        cleaned.push('/');
    }
    cleaned
}

/// Go `net/http.htmlEscape`.
fn html_escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&#34;").replace('\'', "&#39;")
}

/// What Go answers before its router matches a path: 400 for a target
/// `net/http` cannot parse, `ServeMux`'s redirect of an unclean path and
/// `mux.Router.ServeHTTP`'s of one that is unclean once decoded.
fn unroutable_response(target: &str, request: &str) -> Option<axum::response::Response> {
    let redirect = |code: u16, location: String, body: Option<String>| {
        let mut builder = axum::http::Response::builder().status(code).header("location", location);
        if body.is_some() {
            builder = builder.header("content-type", "text/html; charset=utf-8");
        }
        builder.body(axum::body::Body::from(body.unwrap_or_default())).expect("redirect headers")
    };
    let path = target.split_once('?').map_or(target, |(path, _)| path);
    let Ok(decoded) = tidb_go_url::path_unescape(path.as_bytes()) else {
        return Some(
            axum::http::Response::builder()
                .status(400)
                .header("content-type", "text/plain; charset=utf-8")
                .header("connection", "close")
                .body(axum::body::Body::from("400 Bad Request"))
                .expect("status response headers"),
        );
    };
    let cleaned = clean_path(path);
    if cleaned != path {
        let location = format!("{cleaned}{}", &target[path.len()..]);
        // Go `http.Redirect` writes its note for GET and HEAD only.
        let body = matches!(request.split(' ').next(), Some("GET" | "HEAD")).then(|| {
            format!("<a href=\"{}\">Temporary Redirect</a>.\n", html_escape(&location))
        });
        return Some(redirect(307, location, body));
    }
    let decoded = String::from_utf8_lossy(&decoded);
    let cleaned = clean_path(&decoded);
    if cleaned == decoded {
        return None;
    }
    let escaped: Vec<_> = cleaned
        .split('/')
        .map(|element| String::from_utf8_lossy(&tidb_go_url::path_escape(element.as_bytes())).into_owned())
        .collect();
    Some(redirect(301, format!("{}{}", escaped.join("/"), &target[path.len()..]), None))
}

/// Go `CorsHandler.ServeHTTP`: the two headers every status answer carries
/// when `cors` is configured.
fn set_cors_headers(response: &mut axum::response::Response, cors: &str) {
    if cors.is_empty() {
        return;
    }
    if let Ok(origin) = axum::http::HeaderValue::from_str(cors) {
        let headers = response.headers_mut();
        headers.insert("access-control-allow-origin", origin);
        headers.insert("access-control-allow-methods", axum::http::HeaderValue::from_static("GET"));
    }
}

/// Go `Ballast`: an allocation that only holds memory.
struct Ballast {
    ballast: std::sync::Mutex<Vec<u8>>,
    max_size: i64,
}

/// Go `startHTTPServer`'s ballast, sized by the configuration.
static BALLAST: std::sync::LazyLock<Ballast> = std::sync::LazyLock::new(|| {
    let config = tidb_config::config_tree::config::get_global_config();
    let ballast = Ballast::new(config.max_ballast_object_size);
    if let Err(error) = ballast.set_size(config.ballast_object_size) {
        tidb_logutil::bg_logger()
            .error("set initial ballast object size failed", &[tidb_logutil::zap_error(&error)]);
    }
    ballast
});

impl Ballast {
    /// Go `newBallast`: at most `max_size`, or the smaller of 2 GiB and a
    /// quarter of the machine's memory when that is not set.
    fn new(max_size: i64) -> Self {
        let max_size = if max_size > 0 {
            max_size
        } else {
            match tidb_memory::mem_total() {
                Ok(total) => i64::try_from(total >> 2).unwrap_or(i64::MAX).min(2 << 30),
                Err(error) => {
                    tidb_logutil::bg_logger().error(
                        "failed to get the total amount of RAM on this system",
                        &[tidb_logutil::zap_error(error.to_string())],
                    );
                    2 << 30
                }
            }
        };
        Self { ballast: std::sync::Mutex::new(Vec::new()), max_size }
    }

    /// Go `Ballast.GetSize`.
    fn get_size(&self) -> usize {
        self.ballast.lock().expect("ballast lock poisoned").len()
    }

    /// Go `Ballast.SetSize`.
    fn set_size(&self, new_sz: i64) -> Result<(), String> {
        let size = usize::try_from(new_sz).map_err(|_| format!("newSz cannot be negative: {new_sz}"))?;
        if new_sz > self.max_size {
            return Err(format!("newSz cannot be bigger than {} but it has value {new_sz}", self.max_size));
        }
        *self.ballast.lock().expect("ballast lock poisoned") = vec![0; size];
        Ok(())
    }

    /// Go `Ballast.GenHTTPHandler` (`/debug/ballast-object-sz`): GET answers
    /// the size, POST sets it from the body.
    fn serve_http(&self, request: &str) -> (u16, &'static str, String) {
        number_response(request, || self.get_size() as i64, |new_sz| self.set_size(new_sz))
    }
}

/// The index page of Go `startHTTPServer` (`/`): a link to each named route,
/// in the order the router holds them. It leaves out the named routes this
/// server does not serve (`/regions/cache/*`, `/web/trace`).
fn index_page(system_keyspace: bool) -> String {
    let mut routes = vec![
        ("/status", "Status"),
        ("/metrics", "Metrics"),
        ("/stats/dump/{db}/{table}", "StatsDump"),
        ("/stats/priority-queue", "StatsPriorityQueue"),
        ("/plan_replayer/dump/{filename}", "PlanReplayerDump"),
        ("/extract_task/dump", "ExtractTaskDump"),
        ("/optimize_trace/dump/{filename}", "OptimizeTraceDump"),
        ("/settings", "Settings"),
        ("/schema", "Schema"),
        ("/schema_storage", "Schema Storage"),
        ("/ddl/history", "DDL_History"),
        ("/ddl/owner/resign", "DDL_Owner_Resign"),
    ];
    if system_keyspace {
        routes.extend([
            ("/keyspaces/jobs/active", "Keyspace_Active_Jobs"),
            ("/dxf/schedule/status", "DXF_Schedule_Status"),
            ("/dxf/schedule", "DXF_Schedule"),
            ("/dxf/schedule/tune", "DXF_Schedule_Tune"),
            ("/dxf/task/active", "DXF_Task_Active"),
            ("/dxf/nodes", "DXF_Nodes"),
            ("/dxf/task/history", "DXF_Task_History"),
            ("/dxf/schedule/max_concurrent_task", "DXF_Schedule_Max_Concurrent_Task"),
            ("/dxf/schedule/task_cleanup_batch_size", "DXF_Schedule_Task_Cleanup_Batch_Size"),
            ("/dxf/import-into/history/job/{keyspace}/{job_id}", "DXF_Import_Into_History_Job_Info"),
            ("/dxf/task/{taskID}/max_runtime_slots", "DXF_Task_Max_Runtime_Slots"),
        ]);
    }
    if tidb_config_kerneltype::is_next_gen() {
        routes.extend([("/ddl/check/{db}/{table}/{index}", "DDL_Check"), ("/variables/global", "GlobalVariables")]);
    }
    routes.extend([
        ("/labels", "Labels"),
        ("/info", "Info"),
        ("/info/all", "InfoALL"),
        ("/internal/v1/users/{username}/reset-password", "InternalUserResetPassword"),
        ("/internal/v1/users/{username}/roles", "InternalUserBindRoles"),
        ("/internal/v1/users/{username}", "InternalUserDelete"),
        ("/internal/v1/users", "InternalUserCreate"),
        ("/tiflash/replica", "TiFlashReplicaSummary"),
        ("/upgrade/{op}", "upgrade operations"),
    ]);
    if tidb_config_deploymode::is_starter() {
        routes.push(("/owner_manager/auto_id_service", "isAutoIDServiceOwner"));
    }
    routes.extend([
        ("/ingest/max-batch-split-ranges", "IngestMaxBatchSplitRanges"),
        ("/ingest/max-split-ranges-per-sec", "IngestMaxSplitRangesPerSec"),
        ("/ingest/max-ingest-inflight", "IngestMaxInflight"),
        ("/ingest/max-ingest-per-sec", "IngestMaxPerSec"),
    ]);
    // Go writes this link after the walk.
    routes.push(("/debug/pprof/", "Debug"));
    let mut page = String::from(
        "<html><head><title>TiDB Status and Metrics Report</title></head><body><h1>TiDB Status and Metrics Report</h1><table>",
    );
    for (path, name) in routes {
        page.push_str(&format!("<tr><td><a href='{path}'>{name}</a><td></tr>"));
    }
    page.push_str("</table></body></html>");
    page
}

/// Go `withProfilingRequestLog(pprof.Index)` on the other `/debug/pprof/`
/// paths: the list of profiles, or 404 for a name no profile has. The
/// profiles of the Go runtime (`heap`, `goroutine`, ...) have no counterpart
/// here, so neither the list nor the lookup knows them.
fn debug_pprof_index_response(route: &str, query: &str, request: &str) -> Option<axum::response::Response> {
    const PROFILES: [(&str, &str); 3] = [
        ("cmdline", "The command line invocation of the current program"),
        ("profile", "CPU profile. You can specify the duration in the seconds GET parameter. After you get the profile file, use the go tool pprof command to investigate the profile."),
        ("symbol", "Maps given program counters to function names. Counters can be specified in a GET raw query or POST body, multiple counters are separated by &#39;+&#39;."),
    ];
    let name = route.strip_prefix("/debug/pprof/")?;
    with_profiling_request_log(route, query, request);
    if name == "trace" {
        return Some(serve_error(500, "Could not enable tracing: this server has no Go execution tracer"));
    }
    if !name.is_empty() {
        return Some(serve_error(404, "Unknown profile"));
    }
    let mut page = String::from(
        "<html>\n<head>\n<title>/debug/pprof/</title>\n<style>\n.profile-name{\n\tdisplay:inline-block;\n\twidth:6rem;\n}\n</style>\n</head>\n<body>\n/debug/pprof/\n<br>\n<p>Set debug=1 as a query parameter to export in legacy text format</p>\n<br>\nTypes of profiles available:\n<table>\n<thead><td>Count</td><td>Profile</td></thead>\n",
    );
    for (name, _) in PROFILES {
        page.push_str(&format!("<tr><td>0</td><td><a href='{name}?debug=1'>{name}</a></td></tr>\n"));
    }
    page.push_str("</table>\n<br>\n<p>\nProfile Descriptions:\n<ul>\n");
    for (name, description) in PROFILES {
        page.push_str(&format!("<li><div class=profile-name>{name}: </div> {description}</li>\n"));
    }
    page.push_str("</ul>\n</p>\n</body>\n</html>");
    Some(
        axum::http::Response::builder()
            .status(200)
            .header("x-content-type-options", "nosniff")
            .header("content-type", "text/html; charset=utf-8")
            .body(axum::body::Body::from(page))
            .expect("status response headers"),
    )
}

/// Go's `/covdata`: the coverage counters of a binary built with `go build
/// -cover`, which this one is not.
fn covdata_response() -> axum::response::Response {
    if std::env::var_os("TIDB_GOCOVERDIR").is_none_or(|dir| dir.is_empty()) {
        return serve_error(500, "TIDB_GOCOVERDIR is not set");
    }
    serve_error(500, "write coverage meta failed")
}

/// Go `withProfilingRequestLog`.
fn with_profiling_request_log(route: &str, query: &str, request: &str) {
    let method = request.split(' ').next().unwrap_or_default();
    let mut fields = vec![
        tidb_log::Field::new("method", tidb_log::Value::Str(method.to_owned())),
        tidb_log::Field::new("path", tidb_log::Value::Str(route.to_owned())),
    ];
    for key in ["seconds", "debug", "gc"] {
        let value = query_value(query, key);
        if !value.is_empty() {
            fields.push(tidb_log::Field::new(key, tidb_log::Value::Str(value)));
        }
    }
    tidb_logutil::bg_logger().info("profiling request received", &fields);
}

/// Go `serveError`.
fn serve_error(code: u16, text: &str) -> axum::response::Response {
    axum::http::Response::builder()
        .status(code)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-go-pprof", "1")
        .header("x-content-type-options", "nosniff")
        .body(axum::body::Body::from(format!("{text}\n")))
        .expect("status response headers")
}

/// Go `/debug/zip` (`withProfilingRequestLog`): a zip of the process's
/// `goroutine`, `heap` and `mutex` profiles, a `seconds`-long (default 10)
/// CPU `profile`, the `config` and the `version`. The first three are Go
/// runtime profiles this process does not have.
fn debug_zip_response(path: &str, request: &str) -> Option<axum::response::Response> {
    let (route, query) = (&*url_path(path), raw_query(path));
    if route != "/debug/zip" {
        return None;
    }
    with_profiling_request_log(route, query, request);
    let disposition = format!(
        "attachment; filename=\"tidb_debug\"{}.zip",
        chrono::Local::now().format("%Y%m%d%H%M%S")
    );
    let mut zw = tidb_replayer::zip::ZipWriter::new(Vec::new());
    // Dump profile.
    let mut pc = tidb_cpuprofile::Collector::new();
    if let Err(error) = pc.start_cpu_profile() {
        return Some(serve_error(500, &format!("Could not enable CPU profiling: {error}")));
    }
    let sec = tidb_go_strconv::parse_int(&query_value(query, "seconds"), 10, 64)
        .ok()
        .filter(|sec| *sec > 0)
        .unwrap_or(10);
    tidb_goruntime::proc::sleep(std::time::Duration::from_secs(sec as u64));
    let profile = match pc.stop_cpu_profile() {
        Ok(profile) => profile,
        Err(error) => return Some(serve_error(500, &format!("Could not enable CPU profiling: {error}"))),
    };
    // Dump config: Go `json.MarshalIndent(config.GetGlobalConfig(), "", " ")`.
    let config = match serde_json::to_string(&*tidb_config::config_tree::config::get_global_config()) {
        Ok(compact) => write_data(&compact),
        Err(error) => return Some(serve_error(500, &format!("get config info fail{error}"))),
    };
    let written = zw
        .create_file("profile", &profile)
        .and_then(|()| zw.create_file("config", config.as_bytes()))
        // Dump version.
        .and_then(|()| zw.create_file("version", tidb_printer::get_tidb_info().as_bytes()))
        .and_then(|()| zw.close());
    if let Err(error) = written {
        tidb_logutil::bg_logger().error("write debug zip", &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))]);
    }
    Some(
        axum::http::Response::builder()
            .status(200)
            .header("content-type", "application/zip")
            .header("content-disposition", disposition)
            .body(axum::body::Body::from(zw.into_inner()))
            .expect("status response headers"),
    )
}

/// Go `withProfilingRequestLog(cpuprofile.ProfileHTTPHandler)` on
/// `/debug/pprof/profile`: a `seconds` (default 30) CPU profile of this
/// process, gzipped `profile.proto`, collected from the global profiler.
fn debug_pprof_profile_response(path: &str, request: &str) -> Option<axum::response::Response> {
    let (route, query) = (&*url_path(path), raw_query(path));
    if route != "/debug/pprof/profile" {
        return None;
    }
    with_profiling_request_log(route, query, request);
    let builder = axum::http::Response::builder().header("x-content-type-options", "nosniff");
    let response = match tidb_cpuprofile::profile_http_handler(&query_value(query, "seconds")) {
        Ok(profile) => builder
            .status(200)
            .header("content-type", "application/octet-stream")
            .header("content-disposition", "attachment; filename=\"profile\"")
            .body(axum::body::Body::from(profile)),
        // Go `serveError`.
        Err((code, text)) => builder
            .status(code)
            .header("content-type", "text/plain; charset=utf-8")
            .header("x-go-pprof", "1")
            .body(axum::body::Body::from(format!("{text}\n"))),
    };
    Some(response.expect("status response headers"))
}

/// Go `downloadFileHandler`: one dump file of the global storage.
struct DownloadFile {
    file_path: String,
    file_name: String,
    url_path: String,
    downloaded_filename: &'static str,
}

/// Go `PlanReplayerHandler` (`/plan_replayer/dump/{filename}`) and
/// `OptimizeTraceHandler` (`/optimize_trace/dump/{filename}`): Go
/// `handleDownloadFile`.
fn download_file_response(path: &str, routes: &StatusRoutes) -> Option<axum::response::Response> {
    let (route, query) = (&*url_path(path), raw_query(path));
    let file = if let Some(name) = route.strip_prefix("/plan_replayer/dump/").filter(|name| !name.is_empty() && !name.contains('/')) {
        if name.starts_with("capture_replayer_") {
            // Go: "Older TiDB versions used this prefix both for bundles
            // with embedded statistics and for bundles that expected
            // statistics to be injected at download time."
            tidb_logutil::bg_logger().warn(
                "legacy plan replayer capture file may have no statistics",
                &[tidb_log::Field::new("filename", tidb_log::Value::Str(name.to_owned()))],
            );
        }
        DownloadFile {
            file_path: format!("{}/{name}", tidb_replayer::get_plan_replayer_dir_name()),
            file_name: name.to_owned(),
            url_path: format!("plan_replayer/dump/{name}"),
            downloaded_filename: "plan_replayer",
        }
    } else if let Some(name) = route.strip_prefix("/optimize_trace/dump/").filter(|name| !name.is_empty() && !name.contains('/')) {
        let instance_id = routes
            .server_info
            .as_ref()
            .map(|syncer| syncer.get_local_server_info().static_info.id)
            .unwrap_or_default();
        DownloadFile {
            file_path: format!("{}/{name}", tidb_domain::optimize_trace::get_optimizer_trace_dir_name(&instance_id)),
            file_name: name.to_owned(),
            url_path: format!("optimize_trace/dump/{name}"),
            downloaded_filename: "optimize_trace",
        }
    } else {
        return None;
    };
    let is_forwarded = !query_value(query, "forward").is_empty();
    Some(handle_download_file(&file, is_forwarded, routes))
}

/// Go `handleDownloadFile`: the file from the global storage, or from the
/// first other TiDB server whose status port has it.
fn handle_download_file(file: &DownloadFile, is_forwarded: bool, routes: &StatusRoutes) -> axum::response::Response {
    let respond = |code: u16, content_type: &str, disposition: Option<String>, body: Vec<u8>| {
        let mut builder = axum::http::Response::builder()
            .status(code)
            .header("content-type", content_type)
            .header("content-length", body.len())
            .header("connection", "close");
        if let Some(disposition) = disposition {
            builder = builder.header("content-disposition", disposition);
        }
        builder.body(axum::body::Body::from(body)).expect("status response headers")
    };
    // Go `handler.WriteError`.
    let write_error = |message: String| respond(400, "text/plain; charset=utf-8", None, message.into_bytes());
    let zip = |body: Vec<u8>| {
        respond(
            200,
            "application/zip",
            Some(format!("attachment; filename=\"{}.zip\"", file.downloaded_filename)),
            body,
        )
    };
    let config = tidb_config::config_tree::config::get_global_config();
    let address = config.advertise_address.clone();
    let status_port = config.status.status_port;
    let local_addr = tidb_domain::plan_replayer::join_host_port(&address, status_port as u64);
    let storage = match tidb_planner_extstore::keyspaces::storage_for_download(&file.file_path) {
        Ok(storage) => storage,
        Err(error) => return write_error(error),
    };
    let ctx = tidb_gocontext::Context::background();
    let exists = match storage.file_exists(&ctx, &file.file_path) {
        Ok(exists) => exists,
        Err(error) => return write_error(error.to_string()),
    };
    let log = |message: &str, fields: Vec<(&str, tidb_log::Value)>| {
        let fields: Vec<_> = fields.into_iter().map(|(key, value)| tidb_log::Field::new(key, value)).collect();
        tidb_logutil::bg_logger().info(message, &fields);
    };
    if exists {
        let content = match storage.read_file(&ctx, &file.file_path) {
            Ok(content) => content,
            Err(error) => return write_error(error.to_string()),
        };
        log(
            "return dump file successfully",
            vec![
                ("filename", tidb_log::Value::Str(file.file_name.clone())),
                ("address", tidb_log::Value::Str(local_addr.clone())),
                ("forwarded", tidb_log::Value::Bool(is_forwarded)),
            ],
        );
        return zip(content);
    }
    // Without a server-info syncer, or for a forwarded request, the file is
    // simply not here.
    let Some(syncer) = routes.server_info.as_ref().filter(|_| !is_forwarded) else {
        log(
            "failed to find dump file",
            vec![
                ("filename", tidb_log::Value::Str(file.file_name.clone())),
                ("address", tidb_log::Value::Str(local_addr)),
                ("forwarded", tidb_log::Value::Bool(is_forwarded)),
            ],
        );
        return respond(404, "text/plain; charset=utf-8", None, Vec::new());
    };
    // Ask every other TiDB server for the file.
    let topos = match syncer.get_all_tidb_topology() {
        Ok(topos) => topos,
        Err(error) => return write_error(error),
    };
    let client = match tidb_store_driver_txn::cluster_http::internal_http_client(&routes.security) {
        Ok(client) => client,
        Err(error) => return write_error(error),
    };
    let scheme = tidb_store_driver_txn::cluster_http::internal_http_schema(&routes.security);
    for topo in topos {
        if topo.ip == address && topo.status_port as usize == status_port {
            continue;
        }
        let remote_addr = tidb_domain::plan_replayer::join_host_port(&topo.ip, topo.status_port as u64);
        let url = format!("{scheme}://{remote_addr}/{}?forward=true", file.url_path);
        let response = match client.get(&url).send() {
            Ok(response) => response,
            Err(error) => {
                tidb_logutil::bg_logger().warn(
                    "forward request failed",
                    &[
                        tidb_log::Field::new("remote-addr", tidb_log::Value::Str(remote_addr)),
                        tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
                    ],
                );
                continue;
            }
        };
        if response.status() != tidb_go_http::StatusCode::OK {
            log(
                "can't find file in remote server",
                vec![
                    ("filename", tidb_log::Value::Str(file.file_name.clone())),
                    ("remote-addr", tidb_log::Value::Str(remote_addr)),
                    ("status-code", tidb_log::Value::I64(i64::from(response.status().as_u16()))),
                ],
            );
            continue;
        }
        let body = match response.bytes() {
            Ok(body) => body.to_vec(),
            Err(error) => return write_error(error.to_string()),
        };
        log(
            "return dump file successfully in remote server",
            vec![
                ("filename", tidb_log::Value::Str(file.file_name.clone())),
                ("remote-addr", tidb_log::Value::Str(remote_addr)),
            ],
        );
        return zip(body);
    }
    log(
        "can't find dump file in any remote server",
        vec![("filename", tidb_log::Value::Str(file.file_name.clone()))],
    );
    respond(
        404,
        "text/plain; charset=utf-8",
        None,
        format!("can't find dump file {} in any remote server", file.file_name).into_bytes(),
    )
}

/// Go `handler.WriteData`: `json.MarshalIndent(data, "", " ")`, which is the
/// value's marshalled text (with Go's string escapes) indented by
/// `json.Indent`.
pub(crate) fn write_data(compact: &str) -> String {
    tidb_stringutil::go_json_indent(&tidb_stringutil::go_json_html_escape(compact), "", " ")
}

#[cfg(test)]
fn route_response(
    path: &str,
    request: &str,
    tracker: &ConnectionTracker,
    version: &str,
    git_hash: &str,
    routes: &StatusRoutes,
) -> axum::response::Response {
    route_response_with_context(path,request,tracker,version,git_hash,routes,&tidb_gocontext::Context::background(),&crate::user_admin_handler::StatusPeer::default())
}

/// Go `startHTTPServer`'s `/debug/pprof/...`, `/debug/zip` and `/covdata`.
fn debug_response(route: &str, path: &str, request: &str) -> Option<axum::response::Response> {
    match route {
        "/debug/pprof/cmdline" => Some(debug_pprof_cmdline_response(request)),
        "/debug/pprof/symbol" => Some(debug_pprof_symbol_response(path, request)),
        "/covdata" => Some(covdata_response()),
        _ => debug_pprof_profile_response(path, request)
            .or_else(|| debug_zip_response(path, request))
            .or_else(|| debug_pprof_index_response(route, raw_query(path), request)),
    }
}

/// Go `Server.startStatusHTTP`: retain the request context through dispatch.
fn route_response_with_context(
    path:&str,request:&str,tracker:&ConnectionTracker,version:&str,git_hash:&str,routes:&StatusRoutes,
    context:&tidb_gocontext::Context,peer:&crate::user_admin_handler::StatusPeer,
)->axum::response::Response {
    if let Some(response) = unroutable_response(path, request) {
        return response;
    }
    // Go 2e822bc2d6f: the internal user admin APIs (mTLS only).
    if let Some(response) = crate::user_admin_handler::serve(path, request, routes.keyspace_domain.as_ref(), peer) {
        return response;
    }
    if let Some(response) = crate::ddl_check_handler::serve(path, request, routes.keyspace_domain.as_ref()) {
        return response;
    }
    if let Some(response) =
        crate::global_variables_handler::serve(path, request, routes.keyspace_domain.as_ref())
    {
        return response;
    }
    // Go `svr.StandbyController.Handler(svr)`, mounted in standby mode.
    let is_auto_id_owner = routes.auto_id.as_ref().is_some_and(|service| service.is_owner());
    if let Some(response) = crate::standby_node::serve(path, request, is_auto_id_owner) {
        return response;
    }
    // Go `if deploymode.IsStarter() { router.Handle("/owner_manager/auto_id_service", ...) }`.
    if tidb_config_deploymode::is_starter()
        && url_path(path) == "/owner_manager/auto_id_service"
    {
        let (code, kind, body) = match crate::standby_node::auto_id_owner_status(is_auto_id_owner) {
            Ok(status) => (200, "application/json", write_data(&status)),
            Err(()) => (500, "text/plain; charset=utf-8", String::new()),
        };
        return axum::http::Response::builder()
            .status(code)
            .header("content-type", kind)
            .body(axum::body::Body::from(body))
            .expect("status response headers");
    }
    // Go 30455d447d6: `/keyspaces/jobs/active`, registered beside the DXF routes.
    if let Some(response) = crate::keyspace_jobs::serve(path, request, routes.keyspace_domain.as_deref(), context) {
        return response;
    }
    if let Some(response) = crate::dxf_handler::serve_with_context(path, request, routes.keyspace_domain.as_deref(),context) {
        return response;
    }
    if let Some(response) = download_file_response(path, routes) {
        return response;
    }
    if let Some(response) =
        crate::extractor_handler::extract_task_serve_response(path, routes.extract_handle.as_ref())
    {
        return response;
    }
    #[cfg(feature = "failpoints")]
    if let Some(response) = failpoint_response(path, request) {
        return response;
    }
    let route = &*url_path(path);
    if let Some(response) = debug_response(route, path, request) {
        return response;
    }
    let (code, content_type, body) = if route == "/status"
        && !crate::standby_node::SERVER_HEALTH.load(std::sync::atomic::Ordering::Acquire)
    {
        // Go `handleStatus`: a server that is shutting down is not healthy.
        (500, "application/json", String::new())
    } else if route == "/status" {
        let percentage = tidb_stats_handle_initstats::INIT_STATS_PERCENTAGE.load();
        let percentage = if percentage.is_nan() {
            percentage
        } else {
            percentage.min(100.0)
        };
        (
            200,
            "application/json",
            format!(
                "{{\"connections\":{},\"version\":\"{}\",\"git_hash\":\"{}\",\"status\":{{\"init_stats_percentage\":{}}}}}",
                tracker.active(),
                version,
                git_hash,
                percentage
            ),
        )
    } else if route == "/metrics" {
        let mut body = prometheus::TextEncoder::new()
            .encode_to_string(&tidb_metrics::metricsutil::gather())
            .expect("registered metrics encode as Prometheus text");
        // rust-prometheus omits registered vectors without children; Go exposes
        // their HELP/TYPE headers. Both client and server use their shared owners.
        for (name, help) in crate::server_metrics::family_catalog() {
            if !body.contains(name.as_str()) {
                body.push_str(&format!("# HELP {name} {help}\n# TYPE {name} histogram\n"));
            }
        }
        (200, "text/plain; version=0.0.4", body)
    } else if route == "/tiflash/replica" {
        flash_replica_summary_response(path, request, routes)
    } else if let Some(answer) = crate::ingest_handler::ingest_response(path, request, routes.transactions.as_deref()) {
        answer
    } else if route == "/txn-gc-states" {
        txn_gc_states_response(request, routes.transactions.as_deref())
    } else if let Some(answer) = settings_response(path, request, routes.settings.as_ref()) {
        match answer {
            // Go `fn.Wrap`'s `json.NewEncoder(w).Encode(config)`.
            Ok(body) if route == "/config" => (
                200,
                "application/json; charset=utf-8",
                format!("{}\n", tidb_stringutil::go_json_html_escape(&body)),
            ),
            Ok(body) if body.is_empty() => (200, "", body),
            Ok(body) => (200, "application/json", write_data(&body)),
            Err(message) => (400, "text/plain; charset=utf-8", message),
        }
    } else if let Some(answer) = routes
        .schema
        .as_ref()
        .and_then(|source| schema_response(path, source.as_ref()))
    {
        match answer {
            Ok(body) => (200, "application/json", body),
            // Go `handler.WriteError`: 400 with the error text.
            Err(message) => (400, "text/plain; charset=utf-8", message),
        }
    } else if route == "/" {
        let system_keyspace = tidb_config_kerneltype::is_next_gen()
            && routes.keyspace_domain.as_ref().is_some_and(|domain| domain.store_keyspace() == tidb_keyspace::SYSTEM);
        (200, "text/html; charset=utf-8", index_page(system_keyspace))
    } else if route == "/debug/ballast-object-sz" {
        BALLAST.serve_http(request)
    } else if route == "/debug/gogc" {
        debug_gogc_response(request)
    } else if let Some((code, body)) =
        crate::tikv_handler::metrics_profile_response(path, routes.metrics_profile.as_ref())
    {
        (code, "text/plain; charset=utf-8", body)
    } else if let Some(answer) = crate::tikv_handler::flash_replica_deprecated_response(
        path,
        request,
        routes.flash_replica_deprecated.as_ref(),
    ) {
        match answer {
            Ok(Some(body)) => (200, "application/json", write_data(&body)),
            // A status report that succeeds writes nothing.
            Ok(None) => (200, "", String::new()),
            Err(message) => (400, "text/plain; charset=utf-8", message),
        }
    } else if let Some(answer) = crate::upgrade_handler::cluster_upgrade_response(
        path,
        request,
        routes.cluster_upgrade.as_ref(),
    ) {
        match answer {
            // Each of Go's `WriteData` calls writes its own indented document.
            Ok(documents) => (
                200,
                "application/json",
                documents.iter().map(|document| write_data(document)).collect(),
            ),
            Err(message) => (400, "text/plain; charset=utf-8", message),
        }
    } else if let Some(answer) = stats_dump_response(path, routes.stats_dump.as_ref())
        .or_else(|| stats_priority_queue_response(path, routes.stats_priority_queue.as_ref()))
    {
        // Go's statistics handlers set the type before they know the answer.
        match answer {
            Ok(body) => (200, "application/json", write_data(&body)),
            Err(message) => (400, "application/json", message),
        }
    } else if let Some(answer) = routes
        .schema
        .as_ref()
        .and_then(|source| db_table_response(path, source.as_ref()))
        .or_else(|| value_response(path))
        .or_else(|| labels_response(path, request, routes.server_info.as_deref()))
        .or_else(|| info_response(path, routes.server_info.as_deref(), routes.ddl_owner.as_deref()))
        .or_else(|| ddl_resign_owner_response(path, request, routes.ddl_owner.as_deref()))
        .or_else(|| ddl_history_response(path, routes.ddl_history.as_deref()))
        .or_else(|| schema_storage_response(path, routes.schema_storage.as_ref()))
        .or_else(|| ttl_job_trigger_response(path, request, routes.ttl_job_trigger.as_ref()))
        .or_else(|| {
            let (store, schema) = routes.regions.as_ref().zip(routes.schema.as_ref())?;
            crate::region_routes::region_response(path, store.as_ref(), schema.as_ref(), &routes.security)
        })
        .or_else(|| {
            let (store, schema) = routes.mvcc.as_ref().zip(routes.schema.as_ref())?;
            crate::mvcc_routes::mvcc_response(path, store.as_ref(), schema.as_ref())
        })
        .or_else(|| delete_key_answer(path, request, routes))
        .or_else(|| ddl_hook_answer(path, request))
        .or_else(|| test_handler_answer(path, request, routes))
    {
        match answer {
            Ok(body) => (200, "application/json", write_data(&body)),
            Err(message) => (400, "text/plain; charset=utf-8", message),
        }
    } else {
        return http_error(404, "404 page not found");
    };
    // Go's `net/http` sets no `Content-Type` of its own on an empty answer.
    let response = axum::http::Response::builder().status(code);
    let response = if content_type.is_empty() { response } else { response.header("content-type", content_type) };
    response
        .header("content-length", body.len())
        .header("connection", "close")
        .body(axum::body::Body::from(body))
        .expect("status response headers")
}

#[cfg(test)]
mod tests {
    /// Go `Server.GetStatusServerAddr`: off without the status server; the
    /// wildcard host is reachable only at the advertised address.
    #[test]
    fn the_status_server_address_is_the_advertised_one_for_the_wildcard_host() {
        use super::get_status_server_addr;
        assert_eq!(get_status_server_addr(false, "10.0.0.1:10080", "10.0.0.2"), (false, String::new()));
        assert_eq!(
            get_status_server_addr(true, "0.0.0.0:10080", "10.0.0.2"),
            (true, "10.0.0.2:10080".to_owned())
        );
        assert_eq!(get_status_server_addr(true, "0.0.0.0:10080", ""), (false, String::new()));
        assert_eq!(
            get_status_server_addr(true, "10.0.0.1:10080", "10.0.0.2"),
            (true, "10.0.0.1:10080".to_owned())
        );
    }

    /// Go `pprof.Symbol`: a program counter the binary maps to a function
    /// answers its name, and every answer ends with `num_symbols: 1`.
    #[test]
    fn debug_pprof_symbol_names_program_counters() {
        let pc = debug_pprof_symbol_response as fn(&str, &str) -> axum::response::Response as usize as u64;
        let read = |response: axum::response::Response| {
            let body = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .go_block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
                .unwrap();
            String::from_utf8(body.to_vec()).unwrap()
        };
        let path = format!("/debug/pprof/symbol?{pc:#x}+0");
        let body = read(debug_pprof_symbol_response(&path, &format!("GET {path} HTTP/1.1\r\n\r\n")));
        let mut lines = body.lines();
        let first = lines.next().unwrap();
        assert!(first.starts_with(&format!("{pc:#x} ")), "{body}");
        // The function itself: its debug-info name, or without debug info
        // the symbol table's path.
        assert!(first.contains("debug_pprof_symbol_response"), "{body}");
        assert_eq!(lines.next(), Some("num_symbols: 1"));
        let posted = read(debug_pprof_symbol_response(
            "/debug/pprof/symbol",
            &format!("POST /debug/pprof/symbol HTTP/1.1\r\n\r\n{pc:#x}"),
        ));
        assert!(posted.starts_with(&format!("{pc:#x} ")), "{posted}");
        assert_eq!(read(debug_pprof_symbol_response("/debug/pprof/symbol", "GET / HTTP/1.1\r\n\r\n")), "num_symbols: 1\n");
    }

    /// Go `failpoint.HttpHandler` behind `enableTestAPI`: PUT enables a
    /// failpoint, GET reads it and the enabled list, DELETE disables it;
    /// without `enableTestAPI` the route does not exist.
    #[cfg(feature = "failpoints")]
    #[test]
    fn failpoint_routes_follow_the_test_api() {
        let call = |method: &str, path: &str, body: &str| {
            let request = format!("{method} {path} HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            let response = failpoint_response(path, &request);
            response.map(|response| {
                let code = response.status().as_u16();
                let body = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .go_block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
                    .unwrap();
                (code, String::from_utf8(body.to_vec()).unwrap())
            })
        };
        assert!(call("GET", "/fail/", "").is_none(), "no test API without enableTestAPI");
        tidb_failpoint::enable("github.com/pingcap/tidb/pkg/server/enableTestAPI", "return").unwrap();
        assert_eq!(call("PUT", "/fail/test-api-point", "return(5)"), Some((204, String::new())));
        assert_eq!(call("GET", "/fail/test-api-point", ""), Some((200, "return(5)\n".to_owned())));
        let listed = call("GET", "/fail/", "").unwrap();
        assert_eq!(listed.0, 200);
        assert!(listed.1.lines().any(|line| line == "test-api-point=return(5)"), "{}", listed.1);
        assert_eq!(call("DELETE", "/fail/test-api-point", ""), Some((204, String::new())));
        assert_eq!(call("GET", "/fail/test-api-point", "").unwrap().0, 404);
        assert_eq!(call("DELETE", "/fail/test-api-point", "").unwrap().0, 400);
        assert_eq!(call("POST", "/fail/test-api-point", "").unwrap().0, 405);
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/server/enableTestAPI");
    }

    /// Go `pprof.Cmdline`: the arguments joined by NUL.
    #[test]
    fn debug_pprof_cmdline_answers_the_process_arguments() {
        let path = "/debug/pprof/cmdline";
        let response = route_response(
            path,
            &format!("GET {path} HTTP/1.1\r\n\r\n"),
            &ConnectionTracker::default(),
            "v",
            "h",
            &StatusRoutes::default(),
        );
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/plain; charset=utf-8");
        let body = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .go_block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
            .unwrap();
        assert_eq!(body.to_vec(), std::env::args().collect::<Vec<_>>().join("\0").into_bytes());
    }

    /// Go `traceeventHandler`: a server-sent event stream, one request at
    /// a time (`traceeventCounter`), configured by a JSON body that must
    /// decode.
    #[test]
    fn traceevent_streams_one_request_at_a_time() {
        let first = traceevent_response("");
        assert_eq!(first.status(), 200);
        assert_eq!(first.headers()["content-type"], "text/event-stream");
        assert_eq!(first.headers()["cache-control"], "no-cache");
        let busy = traceevent_response("");
        assert_eq!(busy.status(), 429);
        drop(first);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while TRACEEVENT_STREAMING.load(std::sync::atomic::Ordering::SeqCst) {
            assert!(std::time::Instant::now() < deadline, "the stream released its slot");
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
        }
        let bad = traceevent_response("{not json");
        assert_eq!(bad.status(), 400);
        assert!(!TRACEEVENT_STREAMING.load(std::sync::atomic::Ordering::SeqCst));
    }

    use super::*;

    /// Go's `/debug/gogc`: GET reads the value, POST sets it, a bad value
    /// is `strconv.Atoi`'s error with 400.
    #[test]
    fn debug_gogc_reads_and_sets_like_go() {
        let previous = tidb_util::gogc::get_gogc();
        assert_eq!(
            debug_gogc_response("GET /debug/gogc HTTP/1.1\r\n\r\n"),
            (200, "text/plain; charset=utf-8", previous.to_string())
        );
        assert_eq!(
            debug_gogc_response("POST /debug/gogc HTTP/1.1\r\n\r\n200"),
            (200, "", String::new())
        );
        assert_eq!(tidb_util::gogc::get_gogc(), 200);
        assert_eq!(
            debug_gogc_response("POST /debug/gogc HTTP/1.1\r\n\r\nabc"),
            (
                400,
                "text/plain; charset=utf-8",
                "strconv.Atoi: parsing \"abc\": invalid syntax".to_owned()
            )
        );
        assert_eq!(tidb_util::gogc::get_gogc(), 200);
        tidb_util::gogc::set_gogc(previous);
    }

    #[test]
    fn peer_host_batch_drop_releases_the_listener() {
        let server = start_status_listener(
            "127.0.0.1",
            0,
            Arc::new(ConnectionTracker::default()),
            "test".into(),
            "test".into(),
        )
        .unwrap();
        let address = server.local_addr();
        drop(server);
        assert!(
            std::net::TcpListener::bind(address).is_ok(),
            "status owner leaked its listening socket"
        );
    }

    /// Go `NewRPCServer` registers the diagnostics service on the status
    /// port: the server-info cluster tables read this node through it, and a
    /// log search reports the node's missing log location as a warning.
    #[test]
    fn status_port_serves_diagnostics_to_cluster_tables() {
        let server = start_status_listener(
            "127.0.0.1",
            0,
            Arc::new(ConnectionTracker::default()),
            "test".into(),
            "test".into(),
        )
        .unwrap();
        let info = tidb_domain_serverinfo::serverinfo::ServerInfo {
            static_info: tidb_domain_serverinfo::serverinfo::StaticInfo {
                id: "diagnostics".to_owned(),
                ip: "127.0.0.1".to_owned(),
                port: 4000,
                status_port: usize::from(server.local_addr().port()),
                server_id_getter: Some(Arc::new(|| 1)),
                ..Default::default()
            },
            ..Default::default()
        };
        let syncer = Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(info, None));
        let mut session = tidb_session::Session::new();
        session.set_server_info_syncer(syncer);
        session.set_cluster_diagnostics_client(Arc::new(
            tidb_executor::cluster_diagnostics::ClusterDiagnosticsClient::new(
                &Default::default(),
                tidb_kv::driver::tikv_store::process_io_runtime().unwrap(),
            )
                .unwrap(),
        ));
        let rows = |session: &mut tidb_session::Session, sql: &str| -> Vec<Vec<String>> {
            let tidb_session::StmtResult::Rows(rows) = session.run(sql).unwrap() else {
                panic!("rows")
            };
            rows.iter()
                .map(|row| {
                    row.iter()
                        .map(|datum| match (datum.as_raw_bytes(), datum) {
                            (Some(bytes), _) => String::from_utf8_lossy(bytes).into_owned(),
                            (None, tidb_datatype::Datum::Int(value)) => value.to_string(),
                            (None, tidb_datatype::Datum::UInt(value)) => value.to_string(),
                            (None, other) => format!("{other:?}"),
                        })
                        .collect()
                })
                .collect()
        };
        let systeminfo = rows(
            &mut session,
            "SELECT type, instance, system_type, system_name FROM information_schema.cluster_systeminfo",
        );
        assert!(!systeminfo.is_empty());
        assert!(systeminfo
            .iter()
            .all(|row| row[0] == "tidb" && row[1] == "127.0.0.1:4000" && row[2] == "system"));
        let hardware = rows(
            &mut session,
            "SELECT device_type, name FROM information_schema.cluster_hardware WHERE device_type = 'cpu'",
        );
        let names: Vec<&str> = hardware.iter().map(|row| row[1].as_str()).collect();
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            assert_eq!(
                names,
                [
                    "cpu-arch",
                    "cpu-logical-cores",
                    "cpu-physical-cores",
                    "cpu-frequency",
                    "cache"
                ]
            );
        }
        assert_eq!(
            rows(
                &mut session,
                "SELECT count(*) FROM information_schema.cluster_load WHERE type = 'tikv'"
            ),
            [["0"]]
        );
        assert!(rows(
            &mut session,
            "SELECT * FROM information_schema.cluster_log WHERE time > '2020-01-01 00:00:00' \
             AND time < '2020-01-02 00:00:00' AND message LIKE '%x%'"
        )
        .is_empty());
        let warnings = rows(&mut session, "SHOW WARNINGS");
        assert_eq!(
            warnings,
            [[
                "Warning",
                "1105",
                "rpc error: code = Unknown desc = empty log file location configuration"
            ]]
        );
    }

    #[test]
    fn peer_host_batch_status_port_accepts_http2() {
        let server = start_status_listener(
            "127.0.0.1",
            0,
            Arc::new(ConnectionTracker::default()),
            "test".into(),
            "test".into(),
        )
        .unwrap();
        let mut stream = std::net::TcpStream::connect(server.local_addr()).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        stream
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
            .unwrap();
        let mut frame = [0; 9];
        stream.read_exact(&mut frame).unwrap();
        assert_eq!(
            frame[3], 4,
            "first HTTP/2 server frame must be SETTINGS, received {frame:?}"
        );
    }

    #[test]
    fn peer_host_batch_http_framing_and_shutdown_release_route_owners() {
        let calls = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let captured = calls.clone();
        let settings = crate::http_settings::Settings::new(
            tidb_domain::global_sysvars::GlobalSysvars::default(),
            Arc::new(move |name, value| {
                captured
                    .lock()
                    .unwrap()
                    .push((name.to_owned(), value.to_owned()));
                Ok(())
            }),
        );
        let server = start_status_listener_with_routes(
            "127.0.0.1",
            0,
            Arc::new(ConnectionTracker::default()),
            "test".into(),
            "test".into(),
            StatusRoutes {
                settings: Some(settings),
                ..Default::default()
            },
        )
        .unwrap();
        let send = |raw: &[u8]| {
            let mut socket = std::net::TcpStream::connect(server.local_addr()).unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .unwrap();
            for part in raw.chunks(3) {
                socket.write_all(part).unwrap();
            }
            // The server may have answered the whole request and closed already.
            let _ = socket.shutdown(std::net::Shutdown::Write);
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            response
        };
        let body = "tidb_enable_1pc=1";
        let raw = format!(
            "POST /settings HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        assert!(send(raw.as_bytes()).starts_with("HTTP/1.1 200"));
        let raw = format!(
            "POST /settings HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-www-form-urlencoded\r\nTransfer-Encoding: chunked\r\n\r\n{:x};x=1\r\n{body}\r\n0\r\nX-Trailer: yes\r\n\r\n",
            body.len()
        );
        assert!(send(raw.as_bytes()).starts_with("HTTP/1.1 200"));
        assert_eq!(
            calls.lock().unwrap().as_slice(),
            &vec![("tidb_enable_1pc".into(), "ON".into()); 2]
        );
        for raw in [
            "POST /settings HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nContent-Length: 2\r\n\r\na=1",
            "POST /settings HTTP/1.1\r\nHost: x\r\nContent-Length: 10485761\r\n\r\n",
            "POST /settings HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\na=1xx",
        ] {
            let response = send(raw.as_bytes());
            assert!(
                response.is_empty() || response.starts_with("HTTP/1.1 400"),
                "{response}"
            );
        }
        drop(server);
        assert_eq!(
            Arc::strong_count(&calls),
            1,
            "status tasks retained route owners"
        );
    }

    #[test]
    fn status_answers_gos_shape_and_other_paths_answer_404() {
        let tracker = Arc::new(ConnectionTracker::default());
        let server = start_status_listener(
            "127.0.0.1",
            0,
            Arc::clone(&tracker),
            "8.0.11-TiDB-test".to_owned(),
            "abc123".to_owned(),
        )
        .expect("binds");
        let addr = server.local_addr();

        let fetch = |path: &str| {
            let mut stream = std::net::TcpStream::connect(addr).expect("connects");
            stream
                .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes())
                .expect("writes");
            let mut response = String::new();
            stream.read_to_string(&mut response).expect("reads");
            response
        };

        let healthy = tidb_stats_handle_metrics::stats_healthy_gauges();
        healthy[tidb_stats_handle_metrics::STATS_HEALTHY_BUCKET_TOTAL].set(37.0);
        let metrics = fetch("/metrics");
        assert!(
            metrics.contains("tidb_statistics_stats_healthy{type=\"[0,100]\"} 37"),
            "{metrics}"
        );

        // Go `handleStatus`: 500 while the server is not healthy.
        crate::standby_node::SERVER_HEALTH.store(false, std::sync::atomic::Ordering::Release);
        let status = fetch("/status");
        assert!(status.starts_with("HTTP/1.1 500 Internal Server Error"), "{status}");
        crate::standby_node::SERVER_HEALTH.store(true, std::sync::atomic::Ordering::Release);
        let status = fetch("/status");
        assert!(status.starts_with("HTTP/1.1 200 OK"), "{status}");
        assert!(
            status.contains(
                "{\"connections\":0,\"version\":\"8.0.11-TiDB-test\",\"git_hash\":\"abc123\",\
                 \"status\":{\"init_stats_percentage\":0}}"
            ),
            "Go's field order, exactly: {status}"
        );
        assert!(fetch("/nosuch").starts_with("HTTP/1.1 404"));
    }
}

/// Go SettingsHandler reads live configuration and applies form fields in source order.
fn settings_response(
    path: &str,
    request: &str,
    settings: Option<&crate::http_settings::Settings>,
) -> Option<Result<String, String>> {
    let (route, query) = (&*url_path(path), raw_query(path));
    if !matches!(route, "/settings" | "/config") {
        return None;
    }
    let settings = settings?;
    let method = request.split_whitespace().next().unwrap_or_default();
    if route == "/config" || method != "POST" {
        return Some(settings.read());
    }
    let (form, error) = request_form(query, request);
    if let Some(error) = error {
        return Some(Err(error.to_string()));
    }
    Some(settings.apply(&form).map(|()| String::new()))
}

/// Go `Request.ParseForm` over the raw query and a form-encoded POST body:
/// `Request.Form`, the body's values before the query's, and the first
/// error, which `Request.FormValue` ignores.
pub(crate) fn parse_form(query: &str, body: &str) -> (tidb_go_url::Values, Option<tidb_go_url::Error>) {
    let (mut form, body_error) = tidb_go_url::parse_query(body);
    let (query, query_error) = tidb_go_url::parse_query(query);
    for (key, values) in query.0 {
        form.0.entry(key).or_default().extend(values);
    }
    (form, body_error.or(query_error))
}

/// [`parse_form`] of a whole request.
pub(crate) fn request_form(query: &str, request: &str) -> (tidb_go_url::Values, Option<tidb_go_url::Error>) {
    let (headers, body) = request.split_once("\r\n\r\n").unwrap_or((request, ""));
    let is_form = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .any(|(key, value)| {
            key.eq_ignore_ascii_case("Content-Type")
                && value.trim().split(';').next().is_some_and(|kind| {
                    kind.eq_ignore_ascii_case("application/x-www-form-urlencoded")
                })
        });
    parse_form(query, if is_form { body } else { "" })
}

/// Go `Request.FormValue` of a parsed form.
pub(crate) fn form_value(form: &tidb_go_url::Values, key: &str) -> String {
    String::from_utf8_lossy(form.get(key)).into_owned()
}

/// Go `ServerInfoHandler` (`/info`) and `AllServerInfoHandler`
/// (`/info/all`).
fn info_response(
    path: &str,
    server_info: Option<&tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    ddl_owner: Option<&dyn tidb_owner::Manager>,
) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    match route {
        "/info" => Some((|| {
            // Go `infosync.GetServerInfo` without a syncer.
            let syncer = server_info.ok_or_else(|| "infoSyncer is not initialized".to_owned())?;
            let info = serde_json::to_string(&syncer.get_local_server_info()).map_err(|error| error.to_string())?;
            // Go's `ServerInfo{IsOwner, MaxProcs, GOGC, *serverinfo.ServerInfo}`:
            // the three fields, then the embedded info's.
            let fields = info.strip_prefix('{').unwrap_or("}");
            Ok(format!(
                "{{\"is_owner\":{},\"max_procs\":{},\"gogc\":{}{}{fields}",
                ddl_owner.is_some_and(|owner| owner.is_owner()),
                tidb_kv::rpc::go_max_procs(),
                tidb_util::gogc::get_gogc(),
                if fields == "}" { "" } else { "," },
            ))
        })()),
        "/info/all" => Some((|| {
            let not_found = || "ddl server information not found".to_owned();
            let all = server_info.ok_or_else(not_found)?.get_all_server_info().map_err(|_| not_found())?;
            let owner_id = ddl_owner
                .ok_or_else(not_found)?
                .get_owner_id(&tidb_owner::Context::with_timeout(&tidb_owner::Context::background(), std::time::Duration::from_secs(3)).0)
                .map_err(|_| not_found())?;
            // Go ranges over a map here; the servers are taken by ID.
            let all: std::collections::BTreeMap<_, _> = all.into_iter().collect();
            let mut versions = Vec::new();
            for info in all.values() {
                if !versions.contains(&info.static_info.version_info) {
                    versions.push(info.static_info.version_info.clone());
                }
            }
            let mut out = String::from("{");
            if !all.is_empty() {
                out.push_str(&format!("\"servers_num\":{},", all.len()));
            }
            out.push_str(&format!("\"owner_id\":{}", serde_json::to_string(&owner_id).map_err(|error| error.to_string())?));
            let consistent = versions.len() == 1;
            if consistent {
                out.push_str(",\"is_all_server_version_consistent\":true");
            } else if !versions.is_empty() {
                out.push_str(&format!(",\"all_servers_diff_versions\":{}", serde_json::to_string(&versions).map_err(|error| error.to_string())?));
            }
            if !all.is_empty() {
                out.push_str(&format!(",\"all_servers_info\":{}", serde_json::to_string(&all).map_err(|error| error.to_string())?));
            }
            out.push('}');
            Ok(out)
        })()),
        _ => None,
    }
}

/// Go `FlashReplicaSummaryHandler` (`/tiflash/replica`): GET only; the
/// count of tables with a TiFlash replica in the (optionally reloaded)
/// schema, beside the keyspace, `tidb_columnar_storage_enabled` and the CSE
/// columnar store type.
fn flash_replica_summary_response(path: &str, request: &str, routes: &StatusRoutes) -> (u16, &'static str, String) {
    if request.split_whitespace().next() != Some("GET") {
        return (405, "", String::new());
    }
    let query = raw_query(path);
    // Go `parseFlashReplicaReloadQuery` over `URL.Query().Get("reload")`.
    let raw = query_value(query, "reload");
    let do_reload = match tidb_go_strconv::parse_bool(&raw) {
        _ if raw.is_empty() => false,
        Ok(reload) => reload,
        Err(_) => {
            return (
                400,
                "text/plain; charset=utf-8",
                format!("invalid reload query value \"{raw}\", expect true/false/1/0"),
            )
        }
    };
    let (Some(schema), Some(settings)) = (&routes.schema, &routes.settings) else {
        return (500, "text/plain; charset=utf-8", "schema is unavailable".to_owned());
    };
    if do_reload {
        if let Some(Err(error)) = routes.schema_reload.as_ref().map(|reload| reload()) {
            return (500, "text/plain; charset=utf-8", error);
        }
    }
    // Go `ListTablesWithSpecialAttribute(TiFlashAttribute)`.
    let table_count = schema().list_tables_with_special_attribute(|t| t.tiflash_replica.is_some())
        .iter().map(|(_, tables)| tables.len()).sum::<usize>();
    let enabled = match settings.get_global_var(tidb_vardef::tidb_vars::TIDB_COLUMNAR_STORAGE_ENABLED) {
        Ok(enabled) => enabled,
        Err(error) => return (500, "text/plain; charset=utf-8", error),
    };
    let config = tidb_config::config_tree::config::get_global_config();
    // Go `BoolToOnOff(TiDBOptOn(...))`.
    let on = enabled.eq_ignore_ascii_case("ON") || enabled == "1";
    // Go `FlashReplicaSummary`, in its field order.
    let body = format!(
        "{{\"keyspace\":{},\"keyspace_id\":{},\"tidb_columnar_storage_enabled\":\"{}\",\"columnar_store_type\":{},\"can_disable\":{},\"table_count\":{table_count},\"reloaded\":{do_reload}}}",
        // Process-level: the status port serves the configured keyspace's
        // domain only (multi-keyspace design §6.9).
        serde_json::Value::from(tidb_keyspace::get_keyspace_name_by_settings()),
        // The store codec's keyspace: `NulSpaceID` on a classic store.
        tidb_kv::driver::tikv_store::NULL_KEYSPACE_ID,
        if on { "ON" } else { "OFF" },
        serde_json::Value::from(config.cse.columnar_store_type.clone()),
        table_count == 0,
    );
    (200, "application/json", write_data(&body))
}

/// Go `TxnGCStatesHandler` (`/txn-gc-states`): GET only (Go's
/// `http.Error` 405 otherwise); the PD GC state of the store's keyspace.
fn txn_gc_states_response(
    request: &str,
    transactions: Option<&dyn tidb_domain_core::cluster_transactions::ClusterTransactions>,
) -> (u16, &'static str, String) {
    if request.split_whitespace().next() != Some("GET") {
        return (405, "text/plain; charset=utf-8", "This API only supports GET method\n".to_owned());
    }
    let state = transactions
        .ok_or_else(|| "GC API only support storage with PD".to_owned())
        .and_then(|transactions| transactions.get_gc_state());
    match state {
        // Go `WriteData` of `gc.GCState`, whose exported fields carry no
        // JSON tags.
        Ok(state) => (
            200,
            "application/json",
            write_data(&format!(
                "{{\"KeyspaceID\":{},\"IsKeyspaceLevelGC\":{},\"TxnSafePoint\":{},\"GCSafePoint\":{}}}",
                state.keyspace_id, state.is_keyspace_level_gc, state.txn_safe_point, state.gc_safe_point
            )),
        ),
        Err(message) => (400, "text/plain; charset=utf-8", message),
    }
}

/// Go `StatsHandler` (`/stats/dump/{db}/{table}`): the table's statistics
/// JSON; `dumpPartitionStats` (Go `strconv.ParseBool`) defaults to true.
fn stats_dump_response(path: &str, dump: Option<&StatsDump>) -> Option<Result<String, String>> {
    let (route, query) = (&*url_path(path), raw_query(path));
    let parts = route_vars(route, "/stats/dump")?;
    let [database, table] = parts.as_slice() else {
        return None;
    };
    Some((|| {
        let mut dump_partition_stats = true;
        let value = query_value(query, "dumpPartitionStats");
        if !value.is_empty() {
            dump_partition_stats = tidb_go_strconv::parse_bool(&value).map_err(|error| error.to_string())?;
        }
        let dump = dump.ok_or_else(|| "this node has no statistics to dump".to_owned())?;
        dump(database, table, StatsDumpRequest::Latest { dump_partition_stats })
    })())
}

/// Go `DDLHistoryJobHandler` (`/ddl/history`): `ScanHistoryDDLJobs` with
/// the `start_job_id` and `limit` form values, as a JSON array of jobs.
fn ddl_history_response(
    path: &str,
    store: Option<&dyn tidb_ddl::ddl_history::DdlJobHistoryStore>,
) -> Option<Result<String, String>> {
    let (route, query) = (&*url_path(path), raw_query(path));
    if route != "/ddl/history" {
        return None;
    }
    let form = |name: &str| Some(query_value(query, name)).filter(|value| !value.is_empty());
    let atoi = |value: &str| tidb_go_strconv::atoi(value).map_err(|(_, error)| error.to_string());
    Some((|| {
        let mut job_id = 0;
        if let Some(value) = form("start_job_id") {
            job_id = atoi(&value)?;
            if job_id < 1 {
                return Err("ddl history start_job_id must be greater than 0".to_owned());
            }
        }
        let mut limit = 0;
        if let Some(value) = form("limit") {
            limit = atoi(&value)?;
            if limit < 1 || limit > i64::from(tidb_ddl::ddl_history::DEF_NUM_GET_DDL_HISTORY_JOBS) {
                return Err(format!(
                    "ddl history limit must be greater than 0 and less than or equal to {}",
                    tidb_ddl::ddl_history::DEF_NUM_GET_DDL_HISTORY_JOBS
                ));
            }
        }
        let store = store.ok_or_else(|| "this node has no store to read DDL jobs from".to_owned())?;
        let jobs = store.scan_history_ddl_jobs(job_id, limit as i32)?;
        let mut out = String::from("[");
        for (index, mut job) in jobs.into_iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            let bytes = job.encode(false).map_err(|error| error.to_string())?;
            out.push_str(&String::from_utf8(bytes).map_err(|error| error.to_string())?);
        }
        out.push(']');
        Ok(out)
    })())
}

/// Go's `/debug/gogc` handler: GET answers `util.GetGOGC()`, POST sets it
/// from the body (`strconv.Atoi`, a bad value answering 400 with its
/// error); any other method writes nothing.
fn debug_gogc_response(request: &str) -> (u16, &'static str, String) {
    number_response(request, tidb_util::gogc::get_gogc, |val| {
        tidb_util::gogc::set_gogc(val);
        Ok(())
    })
}

/// A debug route over one number: GET answers it, POST sets it from the
/// body, any other method writes nothing.
fn number_response(
    request: &str,
    get: impl FnOnce() -> i64,
    set: impl FnOnce(i64) -> Result<(), String>,
) -> (u16, &'static str, String) {
    let result = match request.split_whitespace().next() {
        Some("GET") => Ok(get().to_string()),
        Some("POST") => {
            let body = request.split_once("\r\n\r\n").map_or("", |(_, body)| body);
            tidb_go_strconv::atoi(body).map_err(|(_, error)| error.to_string()).and_then(set).map(|()| String::new())
        }
        _ => Ok(String::new()),
    };
    match result {
        Ok(body) if body.is_empty() => (200, "", body),
        Ok(body) => (200, "text/plain; charset=utf-8", body),
        Err(error) => (400, "text/plain; charset=utf-8", error),
    }
}

/// Go `DDLResignOwnerHandler` (`/ddl/owner/resign`): POST resigns this
/// node's DDL ownership.
fn ddl_resign_owner_response(
    path: &str,
    request: &str,
    ddl_owner: Option<&dyn tidb_owner::Manager>,
) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    if route != "/ddl/owner/resign" {
        return None;
    }
    if request.split_whitespace().next() != Some("POST") {
        return Some(Err("This api only support POST method".to_owned()));
    }
    Some(match ddl_owner {
        Some(owner) => owner
            .resign_owner(&tidb_owner::Context::background())
            .map(|()| "\"success!\"".to_owned()),
        None => Err("DDL owner manager is not initialized".to_owned()),
    })
}

/// Go `zap.Any("labels", labels)`: the map as JSON, its keys sorted.
fn labels_field(labels: &std::collections::HashMap<String, String>) -> tidb_log::Field {
    let sorted: std::collections::BTreeMap<_, _> = labels.iter().collect();
    tidb_log::Field::new("labels", tidb_log::Value::Reflect(serde_json::to_string(&sorted).unwrap_or_default()))
}

/// Why [`decode_body`] has no value.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BodyError {
    /// Go `io.EOF`: the body holds no value.
    Eof,
    /// Any other error, by its text.
    Other(String),
}

impl BodyError {
    /// Go `error.Error()`.
    pub(crate) fn text(self) -> String {
        match self {
            Self::Eof => "EOF".to_owned(),
            Self::Other(text) => text,
        }
    }
}

/// Go `json.NewDecoder(req.Body).Decode(v)`: the body's first JSON value,
/// what follows it left unread; `null` leaves the zero value.
pub(crate) fn decode_body<T: serde::de::DeserializeOwned + Default>(body: &str) -> Result<T, BodyError> {
    use tidb_goruntime::go_json_scanner::{first_value, DecodeError};
    let value = first_value(body.as_bytes()).map_err(|error| match error {
        DecodeError::Eof => BodyError::Eof,
        error => BodyError::Other(error.to_string()),
    })?;
    serde_json::from_slice::<Option<T>>(value)
        .map(Option::unwrap_or_default)
        .map_err(|error| BodyError::Other(error.to_string()))
}

/// Go's decoding of the posted labels into a `map[string]string`.
fn decode_labels(body: &str) -> Result<std::collections::HashMap<String, String>, String> {
    use serde_json::Value;
    let kind = tidb_goruntime::go_json::value_kind;
    let members = match decode_body::<Value>(body).map_err(BodyError::text)? {
        Value::Null => return Ok(Default::default()),
        Value::Object(members) => members,
        other => {
            return Err(format!("json: cannot unmarshal {} into Go value of type map[string]string", kind(&other)))
        }
    };
    members
        .into_iter()
        .map(|(key, value)| match value {
            Value::String(text) => Ok((key, text)),
            Value::Null => Ok((key, String::new())),
            other => {
                Err(format!("json: cannot unmarshal {} into Go struct field .{key} of type string", kind(&other)))
            }
        })
        .collect()
}

/// Go `LabelHandler.ServeHTTP` (`/labels`): a POSTed JSON object of labels
/// is merged over the configured ones, republished through the server-info
/// syncer (a failure is logged, as Go does) and stored in the global config;
/// the answer is the config's labels.
fn labels_response(
    path: &str,
    request: &str,
    server_info: Option<&tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    if route != "/labels" {
        return None;
    }
    if request.split_whitespace().next() != Some("POST") {
        return Some(Err("This api only support POST method".to_owned()));
    }
    let mut labels = match decode_labels(request.split_once("\r\n\r\n").map_or("", |(_, body)| body)) {
        Ok(labels) => labels,
        Err(error) => return Some(Err(error)),
    };
    if !labels.is_empty() {
        let mut config = (*tidb_config::config_tree::config::get_global_config()).clone();
        for (key, value) in &config.labels {
            labels.entry(key.clone()).or_insert_with(|| value.clone());
        }
        if let Some(syncer) = server_info {
            if let Err(error) = syncer.update_server_label(&labels) {
                tidb_logutil::bg_logger().error(
                    "update etcd labels failed",
                    &[labels_field(&config.labels), tidb_log::Field::new("error", tidb_log::Value::Str(error))],
                );
            }
        }
        config.labels = labels;
        let field = labels_field(&config.labels);
        tidb_config::config_tree::config::store_global_config(config);
        tidb_logutil::bg_logger().info("update server labels", &[field]);
    }
    // Go `WriteData` of the map: its keys sorted.
    let config = tidb_config::config_tree::config::get_global_config();
    let labels: std::collections::BTreeMap<_, _> = config.labels.iter().collect();
    Some(serde_json::to_string(&labels).map_err(|error| error.to_string()))
}

/// Go `DBTableHandler.ServeHTTP` (`/db-table/{tableID}`): the database and
/// table owning a table or partition ID, with the schema version, as
/// `{"db_info", "table_info", "schema_version"}`.
fn db_table_response(
    path: &str,
    source: &dyn Fn() -> tidb_infoschema::SessionExtendedInfoSchema,
) -> Option<Result<String, String>> {
    let route = &*url_path(path);
    let table_id = route.strip_prefix("/db-table/").filter(|id| !id.is_empty() && !id.contains('/'))?;
    let Ok(physical_id) = table_id.parse::<i64>() else {
        return Some(Err(format!("Wrong tableID: {table_id}")));
    };
    let catalog = source();
    // Go `TableByID`, then `FindTableByPartitionID` for a partition's ID.
    let found = catalog.physical_table_info_by_id(physical_id).and_then(|table| {
        let name = catalog.schema_name_by_table_id(table.read().id)?;
        Some((catalog.schema_by_name(&name)?, table))
    });
    let Some((database, table)) = found else {
        return Some(Err(format!("[schema:1146]Table which ID = {table_id} does not exist.")));
    };
    let encode = |bytes: Result<Vec<u8>, String>| -> Result<String, String> {
        bytes.and_then(|body| String::from_utf8(body).map_err(|error| error.to_string()))
    };
    let db_info = encode(tidb_infoschema::cluster_catalog::stored_db_info_json(&database.read()));
    let table_info = encode(tidb_infoschema::cluster_catalog::stored_table_info_json(&table.read()));
    Some(db_info.and_then(|db_info| {
        table_info.map(|table_info| {
            format!(
                "{{\"db_info\":{db_info},\"table_info\":{table_info},\"schema_version\":{}}}",
                catalog.schema_meta_version()
            )
        })
    }))
}

/// Go `strconv.ParseInt(s, 0, 64)`.
fn parse_int_base0(s: &str) -> Result<i64, String> {
    tidb_go_strconv::parse_int(s, 0, 64).map_err(|(_, error)| error.to_string())
}

/// Go `ValueHandler.ServeHTTP` (`/tables/{colID}/{colTp}/{colFlag}/{colLen}`):
/// decodes column `colID` of the base64 `rowBin` row as a column of that
/// type (decimal 6, UTC) and answers its `ToString` as a JSON string.
fn value_response(path: &str) -> Option<Result<String, String>> {
    let (route, query) = (&*url_path(path), raw_query(path));
    let parts = route_vars(route, "/tables")?;
    let [col_id, col_tp, col_flag, col_len] = parts.as_slice() else {
        return None;
    };
    Some((|| {
        let col_id = parse_int_base0(col_id)?;
        let col_tp = parse_int_base0(col_tp)?;
        let col_flag = tidb_go_strconv::parse_uint(col_flag, 0, 64).map_err(|(_, error)| error.to_string())?;
        let col_len = parse_int_base0(col_len)?;
        // Go `parseQuery(RawQuery, values, false)`: `&` or `;` separated,
        // values left escaped.
        let row_bin: Vec<&str> = query
            .split(['&', ';'])
            .filter_map(|pair| pair.split_once('=').filter(|(key, _)| *key == "rowBin").map(|(_, value)| value))
            .collect();
        let [bin] = row_bin.as_slice() else {
            return Err(format!(
                "Invalid Query:[{}] bad request",
                row_bin.join(" ")
            ));
        };
        let value_data = tidb_goruntime::go_base64::decode_string(bin.as_bytes()).map_err(|error| error.to_string())?;
        // Go `byte(colTp)`.
        let code = tidb_datatype::FieldTypeCode::from_mysql_type(col_tp as u8);
        let mut field_type = tidb_datatype::FieldType::new(code);
        field_type.set_flag(col_flag as u32);
        field_type.set_flen(col_len);
        field_type.set_decimal(6);
        let columns = std::collections::BTreeMap::from([(col_id, field_type)]);
        let values = tidb_tablecodec::decode_table_row_to_map(
            &value_data,
            &columns,
            Some(tidb_datatype::SessionTimeZone::utc_ref()),
        )
        .map_err(|error| error.to_string())?;
        let value = values.get(&col_id).cloned().unwrap_or(tidb_datatype::Datum::Null);
        let text = value.sql_string().map_err(|error| error.to_string())?;
        serde_json::to_string(&text).map_err(|error| error.to_string())
    })())
}

/// Go getTableByIDStr searches all schemas by globally unique table ID.
fn find_table_by_id(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    id: i64,
) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
    catalog.table_info_by_id(id)
}

/// Go `getTableByIDStr`: the table of a table or partition ID.
fn get_table_by_id_str(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    table_id: &str,
) -> Result<tidb_model::GoShared<tidb_model::TableInfo>, String> {
    let id = tidb_go_strconv::atoi(table_id).map_err(|(_, error)| error.to_string())?;
    Some(id)
        .filter(|id| *id >= 0)
        .and_then(|id| find_table_by_id(catalog, id).or_else(|| catalog.physical_table_info_by_id(id)))
        .ok_or_else(|| format!("[schema:1146]Table which ID = {table_id} does not exist."))
}

/// Go `manualWriteJSONArray`: each item indented on its own, between the
/// brackets of an array.
fn manual_write_json_array(items: impl Iterator<Item = Result<String, String>>) -> Result<String, String> {
    let items = items.map(|item| item.map(|item| write_data(&item))).collect::<Result<Vec<_>, _>>()?;
    if items.is_empty() {
        return Ok("[]".to_owned());
    }
    Ok(format!("[\n{}\n]", items.join(",\n")))
}

/// Go `SchemaHandler.ServeHTTP` (`tikvhandler/tikv_handler.go`): the three
/// `/schema` routes and the three form values they read, answered from the
/// node's current catalog.
///
/// `None` means the path is not a schema route at all, which the caller
/// answers 404 as before. `Some(Err(..))` is Go's `WriteError`, which it uses
/// for a database or table the catalog does not hold.
///
/// The bodies are the SAME `DBInfo`/`TableInfo` JSON the catalog stores, so
/// what this serves and what a peer reads back cannot drift: both go through
/// `tidb_meta::value`'s serializers.
fn schema_response(
    path: &str,
    source: &dyn Fn() -> tidb_infoschema::SessionExtendedInfoSchema,
) -> Option<Result<String, String>> {
    // Go's mux strips the query string before matching, and the handler then
    // reads its own form values from it.
    let (path, query) = (&*url_path(path), raw_query(path));
    // Go `len(...) > 0`: an empty value is no value.
    let form = |name: &str| Some(query_value(query, name)).filter(|value| !value.is_empty());
    let parts = route_vars(path, "/schema")?;
    let catalog = source();
    let encode = |bytes: Result<Vec<u8>, String>| -> Result<String, String> {
        bytes.and_then(|body| String::from_utf8(body).map_err(|error| error.to_string()))
    };
    // Go reads `table_id`/`table_ids` BEFORE falling through to all
    // databases, so they only apply to the bare `/schema` route.
    if parts.is_empty() {
        let table_json = |id: &str| -> Result<(i64, String), String> {
            let found = get_table_by_id_str(&catalog, id)?;
            let found = found.read();
            encode(tidb_infoschema::cluster_catalog::stored_table_info_json(&found)).map(|body| (found.id, body))
        };
        if let Some(id) = form("table_id") {
            return Some(table_json(&id).map(|(_, body)| write_data(&body)));
        }
        if let Some(ids) = form("table_ids") {
            // Go builds a map keyed by the table's id, skipping ids it
            // cannot find, and errors only when NONE resolved; its JSON
            // orders the keys as text.
            let found: std::collections::BTreeMap<String, String> = ids
                .split(',')
                .filter_map(|id| table_json(id).ok())
                .map(|(id, body)| (id.to_string(), body))
                .collect();
            if found.is_empty() {
                return Some(Err("All tables are not found".to_owned()));
            }
            let members: Vec<String> = found.iter().map(|(id, body)| format!("\"{id}\":{body}")).collect();
            return Some(Ok(write_data(&format!("{{{}}}", members.join(",")))));
        }
    }
    match parts.as_slice() {
        // All databases' schemas: Go `WriteData(w, schema.AllSchemas())`.
        [] => {
            let mut out = String::from("[");
            for (index, database) in catalog.all_schemas().iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                match encode(tidb_infoschema::cluster_catalog::stored_db_info_json(
                    &database.read(),
                )) {
                    Ok(body) => out.push_str(&body),
                    Err(error) => return Some(Err(error)),
                }
            }
            out.push(']');
            Some(Ok(write_data(&out)))
        }
        // One database's tables: Go `WriteDBTablesData`.
        [database] => {
            if catalog.schema_by_name(database).is_none() {
                return Some(Err(format!("[schema:1049]Unknown database '{database}'")));
            }
            // Go `SchemaSimpleTableInfos`: `{id, name}` per table, for a
            // caller that wants the listing without every column.
            if form("id_name_only").as_deref() == Some("true") {
                return Some(manual_write_json_array(catalog.schema_simple_table_infos(database).into_iter().map(|table| {
                    let info = tidb_model::table::TableNameInfo { id: table.table_id, name: table.table_name };
                    serde_json::to_string(&info).map_err(|error| error.to_string())
                })));
            }
            Some(catalog.schema_table_infos(database).map_err(|error| error.to_string()).and_then(|tables| {
                manual_write_json_array(tables.into_iter().map(|table| {
                    encode(tidb_infoschema::cluster_catalog::stored_table_info_json(&table.read()))
                }))
            }))
        }
        // One table: Go `WriteData(w, data.Meta())`.
        [database, table] => {
            let found = match catalog.try_table_info_by_name(database, table) {
                Ok(found) => found.map(|(_, table)| table),
                Err(error) => return Some(Err(error.to_string())),
            };
            match found {
                Some(found) => Some(
                    encode(tidb_infoschema::cluster_catalog::stored_table_info_json(&found.read()))
                        .map(|body| write_data(&body)),
                ),
                None => Some(Err(format!(
                    "[schema:1146]Table '{database}.{table}' doesn't exist"
                ))),
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod schema_route_tests {
    use super::*;

    fn catalog_with(databases: Vec<tidb_model::db::DBInfo>) -> SchemaSource {
        let catalog = tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
            databases.into_iter().map(tidb_model::GoShared::new).collect(),
            Vec::new(),
            Vec::new(),
            7,
        );
        Arc::new(move || catalog.clone())
    }

    fn database(
        name: &str,
        tables: Vec<tidb_model::TableInfo>,
    ) -> tidb_model::db::DBInfo {
        tidb_model::DBInfo {
            id: 2,
            name: tidb_ast::CiString::new(name),
            charset: "utf8mb4".to_owned(),
            collate: "utf8mb4_bin".to_owned(),
            state: tidb_model::SchemaState::PUBLIC,
            deprecated_tables: tables.into(),
            ..tidb_model::DBInfo::default()
        }
    }

    fn table(name: &str) -> tidb_model::TableInfo {
        // Distinct ids, so a lookup by id proves it found the right one.
        let id = 30 + i64::from(name.as_bytes().last().copied().unwrap_or(b'0') - b'0');
        tidb_model::TableInfo {
            id,
            name: tidb_ast::CiString::new(name),
            state: tidb_model::SchemaState::PUBLIC,
            ..tidb_model::TableInfo::default()
        }
    }

    /// Go `SchemaHandler` over `InfoSchema.AllSchemas`: the stored schemas by
    /// descending name, then the memory schemas, which `/schema/{db}` finds
    /// as well.
    #[test]
    fn the_schema_route_lists_the_memory_schemas() {
        let stack = crate::node_status::tests::stack();
        crate::node_status::tests::run(&stack.factory, "create database zz");
        let schema = || stack.factory.catalog_snapshot();
        let answer = |path: &str| schema_response(path, &schema).unwrap().unwrap();
        let names = |body: &str| -> Vec<String> {
            serde_json::from_str::<Vec<serde_json::Value>>(body)
                .unwrap()
                .iter()
                .map(|info| info.get("db_name").or_else(|| info.get("name")).unwrap()["L"].as_str().unwrap().to_owned())
                .collect()
        };
        // Go leaves the state of the memory schemas unset.
        for info in serde_json::from_str::<Vec<serde_json::Value>>(&answer("/schema")).unwrap() {
            let unset = ["information_schema", "metrics_schema", "performance_schema"].contains(&info["db_name"]["L"].as_str().unwrap());
            assert_eq!(info["state"], if unset { 0 } else { 5 }, "{info}");
        }
        let mut all = names(&answer("/schema"));
        let mut memory = all.split_off(all.iter().position(|name| name == "mysql").unwrap() + 1);
        assert_eq!(all, ["zz", "test", "sys", "mysql"]);
        memory.sort();
        assert_eq!(memory, ["information_schema", "metrics_schema", "performance_schema"]);
        for path in ["/schema/information_schema", "/schema/information_schema?id_name_only=true"] {
            assert!(names(&answer(path)).iter().any(|name| name == "tidb_trx"), "{path}");
        }
    }

    /// Go `DBTableHandler`: `/db-table/{tableID}` answers the owning
    /// database, the table and the schema version; an unknown ID or a
    /// non-number is Go's `WriteError` text.
    #[test]
    fn the_db_table_route_answers_the_owner_of_a_table_id() {
        let source = catalog_with(vec![database("test", vec![table("t1"), table("t2")])]);
        let body = db_table_response("/db-table/32", source.as_ref()).unwrap().unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["db_info"]["db_name"]["O"], "test", "{body}");
        assert_eq!(value["table_info"]["id"], 32, "{body}");
        assert_eq!(value["table_info"]["name"]["O"], "t2", "{body}");
        assert_eq!(value["schema_version"], 7, "{body}");
        assert_eq!(
            db_table_response("/db-table/999", source.as_ref()).unwrap().unwrap_err(),
            "[schema:1146]Table which ID = 999 does not exist."
        );
        assert_eq!(db_table_response("/db-table/x", source.as_ref()).unwrap().unwrap_err(), "Wrong tableID: x");
        assert!(db_table_response("/db-table/1/2", source.as_ref()).is_none());
    }

    /// Go's handlers answer an error with `handler.WriteError`: 400 and the
    /// error text.
    #[test]
    fn a_route_error_is_gos_write_error_400() {
        let routes = StatusRoutes {
            schema: Some(catalog_with(vec![database("test", vec![table("t1")])])),
            ..StatusRoutes::default()
        };
        let tracker = ConnectionTracker::default();
        for path in ["/schema/nosuch", "/db-table/999", "/tables/x/8/0/20?rowBin=AA=="] {
            let response = route_response(path, "", &tracker, "v", "h", &routes);
            assert_eq!(response.status(), 400, "{path}");
        }
        assert_eq!(route_response("/db-table/31", "", &tracker, "v", "h", &routes).status(), 200);
    }

    /// Go `LabelHandler`: only POST; the posted labels merge over the
    /// configured ones into the global config, which the answer shows.
    #[test]
    fn the_labels_route_merges_posted_labels_into_the_config() {
        if crate::isolate_process_globals() {
            return;
        }
        let mut config = (*tidb_config::config_tree::config::get_global_config()).clone();
        config.labels = std::collections::HashMap::from([("host".to_owned(), "h1".to_owned())]);
        tidb_config::config_tree::config::store_global_config(config);
        let post = |body: &str| format!("POST /labels HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        assert_eq!(
            labels_response("/labels", "GET /labels HTTP/1.1\r\n\r\n", None).unwrap().unwrap_err(),
            "This api only support POST method"
        );
        assert_eq!(
            labels_response("/labels", &post(r#"{"zone":"z1","host":"h2"}"#), None).unwrap().unwrap(),
            r#"{"host":"h2","zone":"z1"}"#
        );
        assert_eq!(tidb_config::config_tree::config::get_global_config().labels["zone"], "z1");
        // An empty object changes nothing and answers the labels.
        assert_eq!(labels_response("/labels", &post("{}"), None).unwrap().unwrap(), r#"{"host":"h2","zone":"z1"}"#);
        // The texts are Go's `json.Decoder`'s; what follows the object is not read.
        for (body, error) in [
            ("", "EOF"),
            ("  ", "EOF"),
            ("{", "unexpected EOF"),
            ("x", "invalid character 'x' looking for beginning of value"),
            ("{a:1}", "invalid character 'a' looking for beginning of object key string"),
            ("[]", "json: cannot unmarshal array into Go value of type map[string]string"),
            (r#"{"a":1}"#, "json: cannot unmarshal number into Go struct field .a of type string"),
        ] {
            assert_eq!(labels_response("/labels", &post(body), None).unwrap().unwrap_err(), error, "{body}");
        }
        for body in ["null", r#"{"zone":"z1"} trailing"#] {
            assert_eq!(labels_response("/labels", &post(body), None).unwrap().unwrap(), r#"{"host":"h2","zone":"z1"}"#);
        }
        assert!(labels_response("/labelsx", &post("{}"), None).is_none());
    }

    /// Go `ServerInfoHandler` / `AllServerInfoHandler` /
    /// `DDLResignOwnerHandler`: `/info` is the local server info with the
    /// DDL ownership, `GOMAXPROCS` and GOGC first; `/info/all` the cluster's
    /// infos with the owner ID and one consistent version; resigning is POST
    /// only and answers `"success!"`.
    #[test]
    fn the_info_routes_answer_the_server_and_its_ddl_owner() {
        let info = tidb_domain_serverinfo::serverinfo::ServerInfo {
            static_info: tidb_domain_serverinfo::serverinfo::StaticInfo {
                id: "node-1".to_owned(),
                ip: "127.0.0.1".to_owned(),
                port: 4000,
                version_info: tidb_domain_serverinfo::serverinfo::VersionInfo {
                    version: "8.0.11-TiDB-v9.0.0".to_owned(),
                    git_hash: "abc".to_owned(),
                },
                ..Default::default()
            },
            ..Default::default()
        };
        let syncer = tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(info, None);
        let owner = tidb_owner::MockManager::new(tidb_owner::Context::background(), "node-1", None, tidb_ddl_util::DDL_OWNER_KEY);
        tidb_owner::Manager::campaign_owner(&owner, &[]).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !tidb_owner::Manager::is_owner(&owner) && std::time::Instant::now() < deadline {
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        }
        let manager: &dyn tidb_owner::Manager = &owner;
        let one: serde_json::Value =
            serde_json::from_str(&info_response("/info", Some(&syncer), Some(manager)).unwrap().unwrap()).unwrap();
        assert_eq!(one["is_owner"], true);
        assert_eq!(one["gogc"], tidb_util::gogc::get_gogc());
        assert_eq!(one["max_procs"], tidb_kv::rpc::go_max_procs());
        assert_eq!(one["ddl_id"], "node-1", "{one}");
        assert_eq!(one["listening_port"], 4000, "{one}");
        let body = info_response("/info", Some(&syncer), Some(manager)).unwrap().unwrap();
        assert!(body.starts_with("{\"is_owner\":true,\"max_procs\":"), "{body}");
        let all: serde_json::Value =
            serde_json::from_str(&info_response("/info/all", Some(&syncer), Some(manager)).unwrap().unwrap()).unwrap();
        assert_eq!(all["servers_num"], 1, "{all}");
        assert_eq!(all["owner_id"], "node-1");
        assert_eq!(all["is_all_server_version_consistent"], true);
        assert!(all.get("all_servers_diff_versions").is_none());
        assert_eq!(all["all_servers_info"]["node-1"]["ddl_id"], "node-1", "{all}");
        assert_eq!(info_response("/info/all", Some(&syncer), None).unwrap().unwrap_err(), "ddl server information not found");
        assert_eq!(info_response("/info", None, None).unwrap().unwrap_err(), "infoSyncer is not initialized");
        assert_eq!(
            ddl_resign_owner_response("/ddl/owner/resign", "GET / HTTP/1.1\r\n\r\n", Some(manager)).unwrap().unwrap_err(),
            "This api only support POST method"
        );
        assert_eq!(
            ddl_resign_owner_response("/ddl/owner/resign", "POST / HTTP/1.1\r\n\r\n", Some(manager)).unwrap().unwrap(),
            "\"success!\""
        );
    }

    /// A DDL history that records each scan's arguments.
    #[derive(Default)]
    struct RecordingHistory(tidb_goruntime::sync::Mutex<Vec<(i64, i32)>>);

    impl tidb_ddl::ddl_history::DdlJobHistoryStore for RecordingHistory {
        fn all_ddl_jobs(&self) -> Result<(Vec<tidb_model::Job>, Vec<tidb_model::Job>), String> {
            Ok((Vec::new(), Vec::new()))
        }
        fn scan_history_ddl_jobs(&self, start_job_id: i64, limit: i32) -> Result<Vec<tidb_model::Job>, String> {
            self.0.lock().unwrap().push((start_job_id, limit));
            let mut job = tidb_model::Job::default();
            job.id = 7;
            Ok(vec![job])
        }
        fn get_ddl_info(&self) -> Result<tidb_ddl::ddl_history::DdlInfo, String> {
            Ok(tidb_ddl::ddl_history::DdlInfo::default())
        }
    }

    /// Go `DDLHistoryJobHandler`: `start_job_id` and `limit` are form values
    /// Go bounds before it scans; the answer is the jobs' JSON array.
    #[test]
    fn the_ddl_history_route_checks_its_form_values_like_go() {
        let store = RecordingHistory::default();
        let body = ddl_history_response("/ddl/history?start_job_id=7&limit=1", Some(&store)).unwrap().unwrap();
        let jobs: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(jobs[0]["id"], 7, "{body}");
        ddl_history_response("/ddl/history", Some(&store)).unwrap().unwrap();
        assert_eq!(*store.0.lock().unwrap(), [(7, 1), (0, 0)]);
        assert_eq!(
            ddl_history_response("/ddl/history?start_job_id=0", Some(&store)).unwrap().unwrap_err(),
            "ddl history start_job_id must be greater than 0"
        );
        assert_eq!(
            ddl_history_response("/ddl/history?limit=2049", Some(&store)).unwrap().unwrap_err(),
            "ddl history limit must be greater than 0 and less than or equal to 2048"
        );
        assert_eq!(
            ddl_history_response("/ddl/history?limit=x", Some(&store)).unwrap().unwrap_err(),
            "strconv.Atoi: parsing \"x\": invalid syntax"
        );
        assert!(ddl_history_response("/ddl/historyx", Some(&store)).is_none());
    }

    /// Go `TxnGCStatesHandler`: anything but GET is `http.Error` 405; a
    /// store without PD is Go's `WriteError`.
    #[test]
    fn the_txn_gc_states_route_is_get_only() {
        assert_eq!(
            txn_gc_states_response("POST /txn-gc-states HTTP/1.1\r\n\r\n", None),
            (405, "text/plain; charset=utf-8", "This API only supports GET method\n".to_owned())
        );
        assert_eq!(
            txn_gc_states_response("GET /txn-gc-states HTTP/1.1\r\n\r\n", None),
            (400, "text/plain; charset=utf-8", "GC API only support storage with PD".to_owned())
        );
    }

    /// Go `FlashReplicaSummaryHandler`: GET only; counts the tables with a
    /// TiFlash replica; `reload` is Go `strconv.ParseBool` and runs the
    /// schema reload first.
    #[test]
    fn the_tiflash_replica_route_counts_replicated_tables() {
        let mut replicated = table("t1");
        replicated.tiflash_replica = Some(tidb_model::GoShared::new(tidb_model::TiFlashReplicaInfo::default()));
        let reloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&reloads);
        let routes = StatusRoutes {
            schema: Some(catalog_with(vec![database("test", vec![replicated, table("t2"), table("t3")])])),
            settings: Some(crate::http_settings::Settings::new(
                tidb_domain::global_sysvars::GlobalSysvars::new(),
                Arc::new(|_, _| Err("test has no storage".into())),
            )),
            schema_reload: Some(Arc::new(move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })),
            ..StatusRoutes::default()
        };
        let get = |path: &str| flash_replica_summary_response(path, &format!("GET {path} HTTP/1.1\r\n\r\n"), &routes);
        let (code, _, body) = get("/tiflash/replica");
        assert_eq!(code, 200, "{body}");
        let summary: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(summary["table_count"], 1, "{body}");
        assert_eq!(summary["can_disable"], false);
        assert_eq!(summary["reloaded"], false);
        assert_eq!(summary["keyspace_id"], u64::from(u32::MAX));
        assert_eq!(reloads.load(std::sync::atomic::Ordering::SeqCst), 0);
        let (_, _, body) = get("/tiflash/replica?reload=1");
        assert_eq!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["reloaded"], true);
        assert_eq!(reloads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            get("/tiflash/replica?reload=yes"),
            (400, "text/plain; charset=utf-8", "invalid reload query value \"yes\", expect true/false/1/0".to_owned())
        );
        assert_eq!(
            flash_replica_summary_response("/tiflash/replica", "POST / HTTP/1.1\r\n\r\n", &routes).0,
            405
        );
    }

    /// Go `StatsHandler`: `/stats/dump/{db}/{table}` passes the names and
    /// `dumpPartitionStats` (true by default, `strconv.ParseBool`).
    #[test]
    fn the_stats_dump_route_reads_its_names_and_flag() {
        let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let dump: StatsDump = Arc::new(move |db: &str, table: &str, request: StatsDumpRequest| {
            record.lock().unwrap().push((db.to_owned(), table.to_owned(), format!("{request:?}")));
            Ok("{}".to_owned())
        });
        assert_eq!(stats_dump_response("/stats/dump/test/t", Some(&dump)).unwrap().unwrap(), "{}");
        stats_dump_response("/stats/dump/test/t?dumpPartitionStats=0", Some(&dump)).unwrap().unwrap();
        // Go master removed `StatsHistoryHandler`'s
        // `/stats/dump/{db}/{table}/{snapshot}` route.
        assert!(stats_dump_response("/stats/dump/test/t/20261105010203", Some(&dump)).is_none());
        assert_eq!(
            *seen.lock().unwrap(),
            [
                ("test".to_owned(), "t".to_owned(), "Latest { dump_partition_stats: true }".to_owned()),
                ("test".to_owned(), "t".to_owned(), "Latest { dump_partition_stats: false }".to_owned()),
            ]
        );
        assert_eq!(
            stats_dump_response("/stats/dump/test/t?dumpPartitionStats=x", Some(&dump)).unwrap().unwrap_err(),
            "strconv.ParseBool: parsing \"x\": invalid syntax"
        );
        assert!(stats_dump_response("/stats/dump/test", Some(&dump)).is_none());
    }

    /// Go `TestDecodeColumnValue`: each column of a new-format row decodes
    /// through `/tables/{colID}/{colTp}/{colFlag}/{colLen}?rowBin=` to its
    /// `ToString` as a JSON string.
    #[test]
    fn the_value_route_decodes_one_column_of_a_row() {
        let utc = tidb_datatype::SessionTimeZone::utc();
        let row = [
            tidb_datatype::Datum::Int(100),
            tidb_datatype::Datum::Bytes(b"abc".to_vec()),
            tidb_datatype::Datum::Decimal(tidb_datatype::Decimal::from_literal("1")),
        ];
        let bytes = tidb_tablecodec::encode_table_row(Some(&utc), &row, &[1, 2, 3], true, None).unwrap();
        let bin = tidb_goruntime::go_base64::encode_to_string(&bytes);
        let decode = |column: &str| value_response(&format!("/tables/{column}?rowBin={bin}")).unwrap();
        assert_eq!(decode("1/8/0/20").unwrap(), "\"100\"");
        assert_eq!(decode("2/15/0/-1").unwrap(), "\"abc\"");
        assert_eq!(decode("3/246/0/-1").unwrap(), "\"1\"");
        // Go `strconv.ParseInt(s, 0, 64)` takes a base prefix.
        assert_eq!(decode("0x1/0x8/0/20").unwrap(), "\"100\"");
        assert_eq!(
            decode("a/8/0/20").unwrap_err(),
            "strconv.ParseInt: parsing \"a\": invalid syntax"
        );
        assert_eq!(value_response("/tables/1/8/0/20").unwrap().unwrap_err(), "Invalid Query:[] bad request");
        // NULL for a column ID reads as 0; the row ends before the next value.
        assert_eq!(value_response("/tables/1/3/0/11?rowBin=AAAA").unwrap().unwrap_err(), "invalid encoded key");
        assert!(value_response("/tables/test/t/regions").is_none());
    }

    /// Go reads three form values on `/schema`, and each changes the answer.
    ///
    /// `table_id`/`table_ids` search across databases, because a table id is
    /// unique cluster-wide; `id_name_only` narrows a database listing to
    /// `{id, name}` for a caller that does not want every column.
    #[test]
    fn the_schema_form_values_answer_gos_shapes() {
        let source = catalog_with(vec![database("test", vec![table("t1"), table("t2")])]);

        // `id_name_only` is the listing, not the definitions.
        let listing = schema_response("/schema/test?id_name_only=true", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert_eq!(
            listing,
            "[\n{\n \"id\": 31,\n \"name\": {\n  \"O\": \"t1\",\n  \"L\": \"t1\"\n }\n},\n{\n \"id\": 32,\n \"name\": {\n  \"O\": \"t2\",\n  \"L\": \"t2\"\n }\n}\n]"
        );

        // A single id answers a bare TableInfo.
        let one = schema_response("/schema?table_id=31", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert!(one.starts_with('{') && one.contains("\"t1\""), "{one}");

        // Several ids answer a map KEYED by id, skipping ones not found.
        let many = schema_response("/schema?table_ids=31,32,999999", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert!(many.starts_with("{\n \"31\": {\n  \"id\": 31,"), "{many}");
        assert!(many.contains("\"32\":"), "{many}");
        assert!(!many.contains("999999"), "a missing id is skipped: {many}");

        // Go errors only when NONE of the ids resolved.
        let none = schema_response("/schema?table_ids=999999", source.as_ref())
            .expect("a schema route")
            .expect_err("refused");
        assert!(none.contains("All tables are not found"), "{none}");

        let missing = schema_response("/schema?table_id=999999", source.as_ref())
            .expect("a schema route")
            .expect_err("refused");
        assert!(
            missing.contains("1146") && missing.contains("999999"),
            "{missing}"
        );

        // An empty value is no value; a bad one is `strconv.Atoi`'s error.
        let all = schema_response("/schema", source.as_ref()).unwrap().unwrap();
        for empty in ["/schema?table_id=", "/schema?table_ids="] {
            assert_eq!(schema_response(empty, source.as_ref()).unwrap().unwrap(), all, "{empty}");
        }
        assert_eq!(
            schema_response("/schema?table_id=abc", source.as_ref()).unwrap().unwrap_err(),
            r#"strconv.Atoi: parsing "abc": invalid syntax"#
        );
        assert_eq!(schema_response("/schema?table_ids=32,31,32", source.as_ref()).unwrap().unwrap(), many);
    }

    /// Go `SchemaHandler.ServeHTTP`: three routes over the live catalog.
    ///
    /// The bodies are the same `DBInfo`/`TableInfo` JSON the catalog stores,
    /// so what this serves and what a peer reads back cannot drift.
    #[test]
    fn the_schema_routes_answer_gos_three_shapes() {
        let source = catalog_with(vec![database("test", vec![table("t1"), table("t2")])]);

        // All databases: an array of DBInfo.
        let all = schema_response("/schema", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert!(all.starts_with('[') && all.contains("\"db_name\""), "{all}");

        // One database: an array of TableInfo, not of names.
        let db = schema_response("/schema/test", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert!(db.starts_with('['), "{db}");
        assert!(db.contains("\"t1\"") && db.contains("\"t2\""), "{db}");

        // One table: a bare TableInfo object.
        let one = schema_response("/schema/test/t1", source.as_ref())
            .expect("a schema route")
            .expect("serialises");
        assert!(one.starts_with('{') && one.contains("\"t1\""), "{one}");
        assert!(!one.contains("\"t2\""), "{one}");

        // The lookups are case-insensitive, as Go's CIStr comparison is.
        assert!(schema_response("/schema/TEST/T1", source.as_ref())
            .expect("a schema route")
            .is_ok());
    }

    /// Go `handler.WriteError` for a name the catalog does not hold, with the
    /// error numbers its own infoschema errors carry.
    #[test]
    fn a_missing_schema_name_reports_gos_error() {
        let source = catalog_with(vec![database("test", vec![table("t1")])]);

        let missing_db = schema_response("/schema/nosuch", source.as_ref())
            .expect("a schema route")
            .expect_err("refused");
        assert!(
            missing_db.contains("1049") && missing_db.contains("nosuch"),
            "{missing_db}"
        );

        let missing_table = schema_response("/schema/test/nosuch", source.as_ref())
            .expect("a schema route")
            .expect_err("refused");
        assert!(
            missing_table.contains("1146") && missing_table.contains("test.nosuch"),
            "{missing_table}"
        );
    }

    /// An empty database answers an empty ARRAY, which is Go's
    /// `manualWriteJSONArray` behaviour -- not `null`, which a client
    /// iterating the result would trip over.
    #[test]
    fn an_empty_database_answers_an_empty_array() {
        let source = catalog_with(vec![database("empty", Vec::new())]);
        assert_eq!(
            schema_response("/schema/empty", source.as_ref())
                .expect("a schema route")
                .expect("serialises"),
            "[]"
        );
    }

    /// Paths that merely start with the same letters are other routes, and
    /// must keep falling through to 404 rather than being answered here.
    #[test]
    fn neighbouring_paths_are_not_schema_routes() {
        let source = catalog_with(vec![database("test", Vec::new())]);
        for path in [
            "/schema_storage",
            "/schema_storage/test",
            "/status",
            "/metrics",
        ] {
            assert!(
                schema_response(path, source.as_ref()).is_none(),
                "{path} was answered as a schema route"
            );
        }
        // A query string is stripped before matching, as Go's mux does.
        assert!(schema_response("/schema?id_name_only=true", source.as_ref()).is_some());
    }

    /// Go `TestHandler` behind `enableTestAPI`: `/test/gc/resolvelock`
    /// resolves locks before the form's safe point, one GC at a time, and
    /// refuses another module or operation.
    #[cfg(feature = "failpoints")]
    #[test]
    fn test_handler_resolves_locks_like_go() {
        let resolved = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let nested = Arc::new(tidb_goruntime::sync::Mutex::new(None));
        let routes = Arc::new(tidb_goruntime::sync::Mutex::new(StatusRoutes::default()));
        let (seen, inner, inner_routes) = (Arc::clone(&resolved), Arc::clone(&nested), Arc::downgrade(&routes));
        let resolver: GcResolveLocks = Arc::new(move |safe_point| {
            seen.lock().unwrap().push(safe_point);
            if safe_point == 7 {
                let routes = inner_routes.upgrade().unwrap().lock().unwrap().clone();
                *inner.lock().unwrap() = Some(routed("/test/gc/resolvelock?safepoint=8", &routes));
                return Err("region unavailable".to_owned());
            }
            Ok(())
        });
        routes.lock().unwrap().gc_resolve_locks = Some(resolver);
        let routes = routes.lock().unwrap().clone();
        let text = |(code, _, body): (u16, String, Vec<u8>)| (code, String::from_utf8(body).unwrap());

        for path in ["/test/gc/resolvelock?safepoint=5", "/test/ddl/hook"] {
            assert_eq!(text(routed(path, &routes)).0, 404, "{path}: no test API without enableTestAPI");
        }
        tidb_failpoint::enable("github.com/pingcap/tidb/pkg/server/enableTestAPI", "return").unwrap();
        assert_eq!(text(routed("/test/gc/resolvelock?safepoint=5", &routes)), (200, String::new()));
        assert_eq!(text(routed("/test/GC/ResolveLock?safepoint=6", &routes)), (200, String::new()));
        assert_eq!(*resolved.lock().unwrap(), [5, 6]);
        assert_eq!(text(routed("/test/gc/resolvelock?safepoint=x", &routes)), (400, "parse safePoint(x) failed".to_owned()));
        assert_eq!(text(routed("/test/gc/resolvelock", &routes)), (400, "parse safePoint() failed".to_owned()));
        assert_eq!(text(routed("/test/gc/other", &routes)), (400, "operation(other) not supported".to_owned()));
        assert_eq!(text(routed("/test/ddl/hook", &routes)), (400, "This api only support POST method".to_owned()));
        assert_eq!(text(routed("/test/ddl/other", &routes)), (400, "module(ddl) not supported".to_owned()));
        assert_eq!(
            text(routed("/test/gc/resolvelock?safepoint=7", &routes)),
            (400, "resolveLocks failed: region unavailable".to_owned())
        );
        // The nested request ran while the first held the GC.
        assert_eq!(text(nested.lock().unwrap().take().unwrap()), (400, "GC is running".to_owned()));
        assert_eq!(*resolved.lock().unwrap(), [5, 6, 7]);
        tidb_failpoint::disable("github.com/pingcap/tidb/pkg/server/enableTestAPI");
    }

    fn routed(path: &str, routes: &StatusRoutes) -> (u16, String, Vec<u8>) {
        let tracker = ConnectionTracker::default();
        let response = route_response(path, &format!("GET {path} HTTP/1.1\r\n\r\n"), &tracker, "v", "h", routes);
        let code = response.status().as_u16();
        let content_type = response
            .headers()
            .get("content-type")
            .map(|value| value.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let disposition = response
            .headers()
            .get("content-disposition")
            .map(|value| value.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let body = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .go_block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
            .unwrap()
            .to_vec();
        (code, format!("{content_type}|{disposition}"), body)
    }

    /// Go's `mux.Router` matches the decoded path, and its handlers read
    /// decoded names and form values.
    #[test]
    fn escaped_paths_reach_their_routes_like_go() {
        let routes = StatusRoutes::default();
        // `/status` answers 500 until the server is healthy; an unknown path is a 404.
        assert_ne!(routed("/st%61tus", &routes).0, 404);
        assert_eq!(url_path("/schema/a%20b/%E4%B8%AD?x=1"), "/schema/a b/\u{4e2d}");
        assert_eq!(query_value(raw_query("/schema?table_id=%31&a=b%20c+d"), "table_id"), "1");
        assert_eq!(query_value(raw_query("/schema?table_id=%31&a=b%20c+d"), "a"), "b c d");
        // A target `net/http` cannot parse.
        assert_eq!(routed("/st%zztus", &routes), (400, "text/plain; charset=utf-8|".to_owned(), b"400 Bad Request".to_vec()));
    }

    /// Go `ServeMux` redirects an unclean path with 307, `mux.Router` one
    /// that is unclean once decoded with 301; a trailing slash is another
    /// path, and `http.NotFound` writes a body.
    #[test]
    fn unclean_paths_are_redirected_like_go() {
        let location = |path: &str| {
            let response = route_response(
                path,
                &format!("GET {path} HTTP/1.1\r\n\r\n"),
                &ConnectionTracker::default(),
                "v",
                "h",
                &StatusRoutes::default(),
            );
            let location = response.headers().get("location").map(|value| value.to_str().unwrap().to_owned());
            (response.status().as_u16(), location)
        };
        assert_eq!(location("//status?a=1"), (307, Some("/status?a=1".to_owned())));
        assert_eq!(location("/info/../status"), (307, Some("/status".to_owned())));
        assert_eq!(location("/info/%2e%2e/status"), (301, Some("/status".to_owned())));
        let not_found = (404, "text/plain; charset=utf-8|".to_owned(), b"404 page not found\n".to_vec());
        for path in ["/status/", "/nosuch", "/debug/pprof"] {
            assert_eq!(routed(path, &StatusRoutes::default()), not_found, "{path}");
        }
    }

    /// Go `startHTTPServer`'s `/`, `/debug/pprof/` and `/covdata`.
    #[test]
    fn the_index_pages_answer_like_go() {
        let routes = StatusRoutes::default();
        let (code, kind, body) = routed("/", &routes);
        let body = String::from_utf8(body).unwrap();
        assert_eq!((code, kind.as_str()), (200, "text/html; charset=utf-8|"));
        assert!(
            body.starts_with(
                "<html><head><title>TiDB Status and Metrics Report</title></head><body><h1>TiDB Status and Metrics Report</h1><table><tr><td><a href='/status'>Status</a><td></tr><tr><td><a href='/metrics'>Metrics</a><td></tr>"
            ),
            "{body}"
        );
        assert!(body.ends_with("<tr><td><a href='/debug/pprof/'>Debug</a><td></tr></table></body></html>"), "{body}");
        let (code, kind, body) = routed("/debug/pprof/", &routes);
        assert_eq!((code, kind.as_str()), (200, "text/html; charset=utf-8|"));
        assert!(String::from_utf8(body).unwrap().contains("<a href='profile?debug=1'>profile</a>"));
        assert_eq!(
            routed("/debug/pprof/nosuch", &routes),
            (404, "text/plain; charset=utf-8|".to_owned(), b"Unknown profile\n".to_vec())
        );
        assert_eq!(
            routed("/covdata", &routes),
            (500, "text/plain; charset=utf-8|".to_owned(), b"TIDB_GOCOVERDIR is not set\n".to_vec())
        );
    }

    /// Go `Ballast.GenHTTPHandler`.
    #[test]
    fn the_ballast_reads_and_sets_its_size_like_go() {
        let ballast = Ballast::new(100);
        let post = |body: &str| {
            let (code, _, answer) = ballast.serve_http(&format!("POST / HTTP/1.1\r\n\r\n{body}"));
            (code, answer)
        };
        let size = || ballast.serve_http("GET / HTTP/1.1\r\n\r\n").2;
        assert_eq!(size(), "0");
        assert_eq!(post("64"), (200, String::new()));
        assert_eq!(size(), "64");
        assert_eq!(post("101"), (400, "newSz cannot be bigger than 100 but it has value 101".to_owned()));
        assert_eq!(post("-1"), (400, "newSz cannot be negative: -1".to_owned()));
        assert_eq!(post("x"), (400, "strconv.Atoi: parsing \"x\": invalid syntax".to_owned()));
        assert_eq!(size(), "64");
        assert_eq!(routed("/debug/ballast-object-sz", &StatusRoutes::default()).0, 200);
    }

    /// Go `CorsHandler.ServeHTTP`: only a configured `cors` adds its headers.
    #[test]
    fn cors_adds_its_headers_like_go() {
        let mut response = http_error(404, "x");
        set_cors_headers(&mut response, "");
        assert!(!response.headers().contains_key("access-control-allow-origin"));
        set_cors_headers(&mut response, "https://a.example");
        assert_eq!(response.headers()["access-control-allow-origin"], "https://a.example");
        assert_eq!(response.headers()["access-control-allow-methods"], "GET");
    }

    /// Go `/debug/pprof/profile` (`cpuprofile.ProfileHTTPHandler`): a
    /// `seconds`-long CPU profile, gzipped `profile.proto` whose samples carry
    /// only the `sql` label; with the profiler stopped the request fails as
    /// Go's `serveError` does.
    #[test]
    fn debug_pprof_profile_serves_a_gzipped_cpu_profile() {
        if crate::isolate_process_globals() {
            return;
        }
        use prost::Message as _;
        use std::io::Read as _;
        tidb_cpuprofile::start_cpu_profiler().unwrap();
        // The labeled work runs until a profile shows it.
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = std::thread::spawn({
            let done = std::sync::Arc::clone(&done);
            move || {
                tidb_cpuprofile::labels::set_goroutine_labels(Some(tidb_cpuprofile::labels::with_labels(
                    None,
                    &[("sql", "select ?".to_owned()), ("sql_digest", "aa".to_owned())],
                )));
                let mut x = 0u64;
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(7));
                }
                x
            }
        });
        // A CPU profile is sampled on the process's CPU time: one second of it
        // holds the busy thread only if the machine gave that thread a profiler
        // tick's worth of CPU in the windows the collector received, which a
        // machine running many times its cores of work does not promise (and
        // Go's `TestProfileHTTPHandler` asserts a parsable profile only). Every
        // response is checked for the route's own contract; the request is
        // repeated until a profile holds the labeled work.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            let (code, header, body) = routed("/debug/pprof/profile?seconds=1", &StatusRoutes::default());
            assert_eq!(code, 200);
            assert_eq!(header, "application/octet-stream|attachment; filename=\"profile\"");
            assert!(std::time::Instant::now() < deadline, "no profile showed the busy thread in 120s");
            // Go `StopCPUProfile` writes nothing when no window reached the
            // collector.
            if body.is_empty() {
                continue;
            }
            let mut raw = Vec::new();
            flate2::read::GzDecoder::new(body.as_slice()).read_to_end(&mut raw).unwrap();
            let profile = tidb_proto::perftools::profiles::Profile::decode(raw.as_slice()).unwrap();
            let text = |id: i64| profile.string_table[id as usize].as_str();
            assert_eq!(text(profile.sample_type[0].r#type), "samples");
            // Go `removeLabel`: only the `sql` label is served.
            assert!(profile
                .sample
                .iter()
                .flat_map(|sample| sample.label.iter())
                .all(|label| text(label.key) == "sql"));
            if profile
                .sample
                .iter()
                .any(|sample| sample.label.iter().any(|label| text(label.str) == "select ?"))
            {
                break;
            }
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        busy.join().unwrap();
        tidb_cpuprofile::stop_cpu_profiler();
    }

    /// Go `/debug/zip`: a `seconds`-long CPU profile, the config as
    /// `json.MarshalIndent` writes it and the version, zipped under a
    /// timestamped `tidb_debug` name.
    #[test]
    fn debug_zip_serves_the_profile_config_and_version() {
        if crate::isolate_process_globals() {
            return;
        }
        use std::io::Read as _;
        tidb_cpuprofile::start_cpu_profiler().unwrap();
        let (code, header, body) = routed("/debug/zip?seconds=1", &StatusRoutes::default());
        tidb_cpuprofile::stop_cpu_profiler();
        assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
        let (content_type, disposition) = header.split_once('|').unwrap();
        assert_eq!(content_type, "application/zip");
        let stamp = disposition
            .strip_prefix("attachment; filename=\"tidb_debug\"")
            .and_then(|rest| rest.strip_suffix(".zip"))
            .unwrap_or_else(|| panic!("{disposition}"));
        assert!(stamp.len() == 14 && stamp.bytes().all(|byte| byte.is_ascii_digit()), "{stamp}");
        let files: Vec<(String, Vec<u8>)> = tidb_replayer::zip::read_zip(&body).unwrap();
        let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["profile", "config", "version"]);
        let mut raw = Vec::new();
        flate2::read::GzDecoder::new(files[0].1.as_slice()).read_to_end(&mut raw).unwrap();
        assert!(!raw.is_empty());
        let config = String::from_utf8(files[1].1.clone()).unwrap();
        assert!(config.starts_with("{\n \""), "{config}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&config).unwrap(),
            serde_json::to_value(&*tidb_config::config_tree::config::get_global_config()).unwrap()
        );
        assert_eq!(String::from_utf8(files[2].1.clone()).unwrap(), tidb_printer::get_tidb_info());
    }

    /// Go `ProfileHandler` (`/metrics/profile`): the `dot` graph of the
    /// window's `metrics_schema` rows, each request on a session of its own;
    /// a bad `type` or time is `WriteError`'s 400 with the error text.
    #[test]
    fn metrics_profile_route_draws_the_window_from_metrics_schema() {
        let queries = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&queries);
        let session: crate::tikv_handler::MetricsProfileSession = Arc::new(move |body| {
            body(&|sql| {
                seen.lock().unwrap().push(sql.to_owned());
                Ok(Vec::new())
            })
        });
        let routes = StatusRoutes { metrics_profile: Some(session), ..StatusRoutes::default() };
        let (code, header, body) = routed(
            "/metrics/profile?start=2026-11-05T00%3A00%3A00Z&end=2026-11-05T00%3A10%3A00Z&type=count",
            &routes,
        );
        let body = String::from_utf8(body).unwrap();
        assert_eq!((code, header.as_str()), (200, "text/plain; charset=utf-8|"), "{body}");
        assert!(body.starts_with("digraph \"tidb_profile\" {\n"), "{body}");
        assert!(body.contains("Type: tidb_query_total_count"), "{body}");
        assert!(body.contains("Duration: 10m0s"), "{body}");
        assert!(queries.lock().unwrap()[0].contains("time >= '2026-11-05 00:00:00' and time <= '2026-11-05 00:10:00'"));

        let (code, _, body) = routed("/metrics/profile?type=max", &routes);
        assert_eq!(code, 400);
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "unknown metric profile type: max, expect value should be one of 'sum', 'avg' or 'count'"
        );
        let (code, _, _) = routed("/metrics/profile?end=yesterday", &routes);
        assert_eq!(code, 400);
        // Go `FormValue` drops a pair it cannot read.
        let (code, _, _) = routed("/metrics/profile?start=%zz&type=count", &routes);
        assert_eq!(code, 200);
    }

    /// Go `StatsPriorityQueueHandler`: the snapshot through `WriteData`,
    /// the queue's error through `WriteError`.
    #[test]
    fn stats_priority_queue_route_writes_the_snapshot() {
        let snapshot = tidb_stats_handle_autoanalyze_priorityqueue::PriorityQueueSnapshot {
            current_jobs: Vec::new(),
            must_retry_tables: vec![7],
        };
        let body = serde_json::to_string(&snapshot).unwrap();
        let source: StatsPriorityQueue = Arc::new(move || Ok(body.clone()));
        let routes = StatusRoutes { stats_priority_queue: Some(source), ..StatusRoutes::default() };
        let (code, _, body) = routed("/stats/priority-queue", &routes);
        assert_eq!(code, 200);
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "{\n \"current_jobs\": [],\n \"must_retry_tables\": [\n  7\n ]\n}"
        );
        let failing: StatsPriorityQueue = Arc::new(|| Err("priority queue not initialized".to_owned()));
        let routes = StatusRoutes { stats_priority_queue: Some(failing), ..StatusRoutes::default() };
        let (code, header, body) = routed("/stats/priority-queue", &routes);
        // Go sets the type before it fails.
        assert_eq!(header, "application/json|");
        assert_eq!((code, String::from_utf8(body).unwrap().as_str()), (400, "priority queue not initialized"));
    }

    /// Go `TTLJobTriggerHandler`: POST only, the names lowered, the
    /// response written with `WriteData` and an error with `WriteError`.
    #[test]
    fn ttl_trigger_route_is_gos_post_only_handler() {
        let trigger: TtlJobTrigger = Arc::new(|db: &str, table: &str| {
            if table == "missing" {
                return Err(format!("table {db}.{table} not exists"));
            }
            Ok(format!(r#"{{"table_result":[{{"table_id":1,"db_name":"{db}","table_name":"{table}"}}]}}"#))
        });
        let routes = StatusRoutes { ttl_job_trigger: Some(trigger), ..StatusRoutes::default() };
        let post = |path: &str| {
            let tracker = ConnectionTracker::default();
            let response = route_response(path, &format!("POST {path} HTTP/1.1\r\n\r\n"), &tracker, "v", "h", &routes);
            let code = response.status().as_u16();
            let body = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .go_block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
                .unwrap();
            (code, String::from_utf8(body.to_vec()).unwrap())
        };
        assert_eq!(
            post("/test/ttl/trigger/Test/T1"),
            (
                200,
                "{\n \"table_result\": [\n  {\n   \"table_id\": 1,\n   \"db_name\": \"test\",\n   \"table_name\": \"t1\"\n  }\n ]\n}".to_owned()
            )
        );
        assert_eq!(post("/test/ttl/trigger/test/missing"), (400, "table test.missing not exists".to_owned()));
        let (code, _, body) = routed("/test/ttl/trigger/test/t1", &routes);
        assert_eq!((code, String::from_utf8(body).unwrap().as_str()), (400, "This api only support POST method"));
        assert_eq!(routed("/test/ttl/trigger/test", &routes).0, 404);
    }

    /// Go `handler.WriteData`: `json.MarshalIndent(data, "", " ")`, with
    /// `encoding/json`'s HTML escapes.
    #[test]
    fn json_routes_write_gos_indented_data() {
        let dump: StatsDump = Arc::new(|_: &str, _: &str, _: StatsDumpRequest| {
            Ok(r#"{"table_name":"<t>","columns":{},"buckets":[1,2]}"#.to_owned())
        });
        let routes = StatusRoutes { stats_dump: Some(dump), ..StatusRoutes::default() };
        let (code, kind, body) = routed("/stats/dump/test/t", &routes);
        assert_eq!((code, kind.as_str()), (200, "application/json|"));
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "{\n \"table_name\": \"\\u003ct\\u003e\",\n \"columns\": {},\n \"buckets\": [\n  1,\n  2\n ]\n}"
        );
    }

    /// Go `SchemaStorageHandler`'s three routes.
    #[test]
    fn the_schema_storage_routes_pass_their_names() {
        let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let storage: SchemaStorage = Arc::new(move |db: Option<&str>, table: Option<&str>| {
            record.lock().unwrap().push((db.map(str::to_owned), table.map(str::to_owned)));
            Ok("[]".to_owned())
        });
        for path in ["/schema_storage", "/schema_storage/test", "/schema_storage/test/t"] {
            schema_storage_response(path, Some(&storage)).unwrap().unwrap();
        }
        assert!(schema_storage_response("/schema_storagex", Some(&storage)).is_none());
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (None, None),
                (Some("test".to_owned()), None),
                (Some("test".to_owned()), Some("t".to_owned())),
            ]
        );
    }

    /// Go `handleDownloadFile`: a stored dump is served as a zip attachment;
    /// a forwarded request for a missing one is 404; a legacy
    /// capture_replayer archive downloads unchanged.
    #[test]
    fn dump_files_download_like_go() {
        let base = std::env::temp_dir().join(format!("status-download-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let storage = Arc::new(tidb_objstore::LocalStorage::new(&base.to_string_lossy()).unwrap());
        tidb_planner_extstore::set_global_ext_storage_for_test(Some(storage.clone() as tidb_planner_extstore::ExtStorage));
        std::fs::create_dir_all(base.join("replayer")).unwrap();
        std::fs::write(base.join("replayer/replayer_x_1.zip"), b"PK-bytes").unwrap();
        let mut archive = tidb_replayer::zip::ZipWriter::new(Vec::new());
        archive.create_file("sql_meta.toml", b"startTS = \"42\"\n").unwrap();
        archive.create_file("schema/schema_meta.txt", b"test.t1;test.t2;").unwrap();
        archive.close().unwrap();
        std::fs::write(base.join("replayer/capture_replayer_x_1.zip"), archive.into_inner()).unwrap();
        let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let dump: StatsDump = Arc::new(move |db: &str, table: &str, request: StatsDumpRequest| {
            record.lock().unwrap().push(format!("{db}.{table} {request:?}"));
            Ok(format!("{{\"table_name\":\"{table}\"}}"))
        });
        let routes = StatusRoutes { stats_dump: Some(dump), ..StatusRoutes::default() };

        let (code, kind, body) = routed("/plan_replayer/dump/replayer_x_1.zip", &routes);
        assert_eq!(code, 200);
        assert_eq!(kind, "application/zip|attachment; filename=\"plan_replayer.zip\"");
        assert_eq!(body, b"PK-bytes");
        assert_eq!(routed("/plan_replayer/dump/missing.zip?forward=true", &routes).0, 404);
        assert_eq!(routed("/optimize_trace/dump/missing.zip", &routes).0, 404);

        // Go master: a legacy capture_replayer archive is served as stored
        // (no statistics are injected at download time).
        let stored = std::fs::read(base.join("replayer/capture_replayer_x_1.zip")).unwrap();
        let (code, _, body) = routed("/plan_replayer/dump/capture_replayer_x_1.zip", &routes);
        assert_eq!(code, 200);
        assert_eq!(body, stored);
        assert!(seen.lock().unwrap().is_empty());
        tidb_planner_extstore::set_global_ext_storage_for_test(None);
        std::fs::remove_dir_all(&base).unwrap();
    }
}

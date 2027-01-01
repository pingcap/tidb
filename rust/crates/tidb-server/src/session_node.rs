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

//! Serving a booted domain, whatever its store: the MySQL listener, the
//! status port and the shutdown signal, as Go's `cmd/tidb-server` runs
//! `createServer` and `Server.Run` over the domain it built.

use std::sync::Arc;

use tidb_domain_core::{domain::Domain, node_config::NodeConfig};
use tidb_session::domain::configured_user_store::ConfiguredUserStore;
use tidb_session::domain::real_tikv_node::{emit_connections_startup_failure, RunConfiguredNodeError};
use tidb_terror::MysqlError;

use crate::http_status::{GcResolveLocks, StatusRoutes, StatusServer};
use crate::sql_node::{ConcurrentSqlNode, ConnectionTracker, SqlNodeError};

/// A booted node, ready to serve.
pub(crate) struct SessionNode<'a> {
    pub config: &'a NodeConfig,
    pub factory: &'a Arc<Domain>,
    pub users: &'a Arc<ConfiguredUserStore>,
    /// The ready event's store name.
    pub store: &'a str,
    pub schema_version: i64,
    /// The boot catalog's refusals, rendered for the ready event.
    pub skipped_tables: &'a str,
    pub stats: &'a tidb_stats_handle_cache::Cache,
    /// Go `StatsHandle().InitStatsDone`.
    pub init_stats_done: tidb_stats_handle_syncload::stats_watch::AsyncStatsLoaderInit,
    /// Go registers the region routes and the AutoID service only for a TiKV
    /// store.
    pub regions: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    pub auto_id: Option<Arc<tidb_autoid_service::Service>>,
    /// Go `TestHandler`'s `gcworker.RunResolveLocks` over the node's store.
    pub gc_resolve_locks: GcResolveLocks,
}

/// Serves until the node shuts down. The status server is handed back, for
/// the caller to stop after the domain.
pub(crate) fn serve(node: SessionNode<'_>) -> (Result<(), RunConfiguredNodeError>, Option<StatusServer>) {
    let mut status_server = None;
    let outcome = run(node, &mut status_server);
    (outcome, status_server)
}

fn run(node: SessionNode<'_>, status_server: &mut Option<StatusServer>) -> Result<(), RunConfiguredNodeError> {
    let SessionNode {
        config, factory, users, store, schema_version, skipped_tables, stats, init_stats_done, regions, auto_id, gc_resolve_locks,
    } = node;
    let startup_failure = |error: SqlNodeError| {
        emit_connections_startup_failure(&error);
        RunConfiguredNodeError::Node(Box::new(error))
    };
    // Go `createServer(storage, dom)`.
    let mut listener = ConcurrentSqlNode::new(config, Arc::clone(factory), Arc::clone(users))
        .map_err(startup_failure)?
        .with_auto_id_service(auto_id.clone());
    listener.prepare_for_activation().map_err(startup_failure)?;
    // Go `signal.SetupSignalHandler`, before `Server.Run`.
    let shutdown = listener.shutdown_handle();
    let on_signal = init_stats_done.clone();
    crate::shutdown_signal::install(move || {
        shutdown.shutdown();
        on_signal.wake();
    })
    .map_err(RunConfiguredNodeError::Signal)?;
    crate::node_status::setup_top_profiling(factory);
    let routes = StatusRoutes {
        regions,
        auto_id,
        gc_resolve_locks: Some(gc_resolve_locks),
        ..domain_routes(config, factory)
    };
    // A failed bind ends the boot: Go `Server.Run` returns the
    // `startStatusHTTP` error and `main` exits through `terror.MustNil`.
    *status_server = start_status_server(config, listener.tracker(), routes)
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error.to_string())))?;
    // Go `Server.Run`: clients connect once the statistics are loaded, while
    // the status port already answers. A shutdown ends the wait.
    if tidb_config::config_tree::config::get_global_config().performance.force_init_stats {
        let shutdown = listener.shutdown_handle();
        init_stats_done.wait(|| shutdown.is_shutdown_requested());
    }
    listener.init_tidb_listener().map_err(startup_failure)?;
    // Go `Server.Run`: the warning-only advertised status endpoint check,
    // cancelled when the run ends.
    let local_id = factory
        .server_info()
        .map(|syncer| syncer.get_local_server_info().static_info.id.clone())
        .unwrap_or_default();
    // A diagnostic instance does not expose /info for this identity check.
    let _endpoint_check = crate::http_status::full_status_server_enabled(config.report_status).then(|| {
        crate::advertised_status::start(&crate::advertised_status::Options {
            status_port: status_server.as_ref().map(|server| server.local_addr().port()),
            advertise_address: &config.advertise_address,
            local_id: &local_id,
            report_status: config.report_status,
            security: &config.cluster_security,
        })
    });
    let address = listener.local_addr().map_err(|error| RunConfiguredNodeError::Node(Box::new(error)))?;
    // Not log content (Go's counterpart is the "server is running MySQL
    // protocol" entry logged at bind): rust/scripts wait for this JSON
    // readiness line on stderr and read its fields.
    eprintln!(
        "{{\"event\":\"cluster_session_node_ready\",\"address\":\"{address}\",\"store\":\"{store}\",\"schema_version\":{schema_version},\"max_connections\":{},\"account_count\":{},\"skipped_tables\":[{skipped_tables}],\"stats_loaded\":{}}}",
        config.max_connections,
        users.len(),
        stats.loaded_tables().len(),
    );
    listener.run().map_err(|error| RunConfiguredNodeError::Node(Box::new(error)))
}

/// The status routes every store's domain answers.
fn domain_routes(config: &NodeConfig, factory: &Arc<Domain>) -> StatusRoutes {
    let catalog = Arc::clone(factory);
    let ddl = Arc::clone(&factory.ddl);
    StatusRoutes {
        keyspace_domain: Some(Arc::clone(factory)),
        schema: Some(Arc::new(move || catalog.catalog_snapshot())),
        settings: Some(crate::node_status::status_settings(factory)),
        peer: Some(crate::node_status::peer_service(factory)),
        security: config.cluster_security.clone(),
        server_info: factory.server_info(),
        ddl_owner: factory.ddl.owner_manager(),
        ddl_history: factory.ddl_job_history_store.get().cloned(),
        store: Some(factory.transactions.kv_storage()),
        schema_reload: Some(Arc::new(move || ddl.reload_schema())),
        stats_dump: Some(crate::node_status::stats_dump(factory)),
        schema_storage: Some(crate::node_status::schema_storage(factory)),
        ttl_job_trigger: Some(crate::node_status::ttl_job_trigger(factory)),
        stats_priority_queue: Some(crate::node_status::stats_priority_queue(factory)),
        mvcc: factory.region_store.clone(),
        cluster_upgrade: crate::node_status::cluster_upgrade(factory),
        flash_replica_deprecated: Some(crate::node_status::flash_replica_deprecated(factory)),
        extract_handle: factory.get_extract_handle(),
        metrics_profile: Some(crate::node_status::metrics_profile_session(factory)),
        ..StatusRoutes::default()
    }
}

/// The status server beside SQL, when `status.report-status` is set.
pub(crate) fn start_status_server(
    config: &NodeConfig,
    tracker: Arc<ConnectionTracker>,
    routes: StatusRoutes,
) -> std::io::Result<Option<StatusServer>> {
    if !config.report_status {
        return Ok(None);
    }
    crate::log_status_listen(&config.status_host, config.status_port);
    let server = crate::http_status::start_status_listener(
        &config.status_host,
        config.status_port,
        tracker,
        tidb_mysql::runtime_versions().server_version,
        tidb_versioninfo::TIDB_GIT_HASH.to_owned(),
        routes,
    )
    .inspect_err(crate::log_status_listen_failed)?;
    crate::http_status::init_mpp_coordinator_server_addr(&config.status_host, config.status_port);
    Ok(Some(server))
}

#[cfg(test)]
mod status_tests {
    use std::sync::Arc;

    use super::start_status_server;
    use crate::http_status::StatusRoutes;
    use std::io::{Read, Write};
    use std::time::Duration;

    fn test_routes() -> StatusRoutes {
        StatusRoutes {
            schema: Some(Arc::new(|| {
                tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            })),
            settings: Some(crate::http_settings::Settings::new(
                tidb_domain::global_sysvars::GlobalSysvars::new(),
                Arc::new(|_, _| Err("test has no storage".into())),
            )),
            ..StatusRoutes::default()
        }
    }

    #[test]
    fn cluster_status_respects_disabled_flag_and_bind_failure() {
        let mut config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
            "--report-status=false",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        assert!(start_status_server(&config, Arc::clone(&tracker), test_routes())
        .unwrap()
        .is_none());
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        config.report_status = true;
        config.status_port = occupied.local_addr().unwrap().port();
        assert!(start_status_server(&config, tracker, test_routes()).is_err());
    }

    /// Go `TestDiagnosticHTTP` and `TestDiagnosticStatusDisabled`: a
    /// diagnostic instance answers its short list of routes alone. Its TLS
    /// listener offers HTTP/1.1 only
    /// (`status_transport::tests::a_diagnostic_listener_offers_http1_only`).
    #[test]
    fn test_diagnostic_http() {
        let _mode = tidb_config_diagnosticmode::set_for_test(true);
        assert!(!crate::http_status::full_status_server_enabled(true));
        let config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let server = start_status_server(&config, tracker, test_routes()).unwrap().expect("report-status is on");
        let address = server.local_addr();
        assert_eq!(
            crate::http_status::get_status_server_addr(true, &address.to_string(), "127.0.0.1"),
            (false, String::new())
        );
        crate::standby_node::SERVER_HEALTH.store(true, std::sync::atomic::Ordering::Release);
        for (method, path, code) in [
            ("GET", "/status", 200),
            ("GET", "/metrics", 200),
            ("GET", "/debug/pprof/", 200),
            ("GET", "/debug/pprof/cmdline", 200),
            ("GET", "/info", 404),
            ("GET", "/settings", 404),
            ("POST", "/status", 405),
            ("POST", "/debug/pprof/symbol", 405),
        ] {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            write!(stream, "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            assert!(response.starts_with(&format!("HTTP/1.1 {code}")), "{method} {path}: {response}");
        }
        drop(server);
        assert!(std::net::TcpStream::connect(address).is_err());
    }

    /// Go `setupAutoIDService`: the AutoID service answers on the status
    /// port beside its HTTP routes, where the AutoID client dials the leader.
    #[test]
    fn cluster_status_serves_the_auto_id_service() {
        struct StatusLeader(String);
        impl tidb_autoid::auto_id_client::AutoIdLeader for StatusLeader {
            fn leader(&self, _path: &str) -> Result<Option<String>, tidb_autoid::service_rpc::AutoIdServiceRpcError> {
                Ok(Some(self.0.clone()))
            }
        }
        let config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        let service = tidb_autoid_service::Service::mock_for_test(Arc::new(opener), u32::MAX);
        let server = start_status_server(&config, tracker, StatusRoutes { auto_id: Some(service), ..test_routes() })
            .unwrap()
            .unwrap();
        let client = tidb_autoid::auto_id_client::AutoIdClient::new(
            Arc::new(StatusLeader(server.local_addr().to_string())),
            config.cluster_security.clone(),
        )
        .unwrap();
        let request = |n| tidb_autoid::service_rpc::AutoIdServiceAllocRequest {
            db_id: 2,
            table_id: 104,
            n,
            increment: 1,
            offset: 1,
            unsigned: false,
            keyspace_id: u32::MAX,
        };
        let call = tidb_autoid::AutoIdCall::background();
        use tidb_autoid::service_rpc::AutoIdServiceRpc as _;
        assert_eq!(client.alloc_auto_id(&call, request(1)).unwrap(), (0, 1));
        assert_eq!(client.alloc_auto_id(&call, request(10)).unwrap(), (1, 11));
    }

    #[test]
    fn cluster_status_serves_health_settings_and_metrics() {
        let config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let server = start_status_server(&config, tracker, test_routes())
            .unwrap()
            .expect("cluster startup must bind the advertised status service like Go");
        crate::standby_node::SERVER_HEALTH.store(true, std::sync::atomic::Ordering::Release);
        for path in ["/status", "/metrics", "/settings", "/config", "/schema"] {
            let mut stream = std::net::TcpStream::connect(server.local_addr()).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut response = String::new();
            match stream.read_to_string(&mut response) {
                Ok(_) => {}
                Err(error) => panic!("read {path} failed: {error}"),
            }
            assert!(response.starts_with("HTTP/1.1 200"), "{path}: {response}");
            if path == "/metrics" {
                // Go's /metrics exports `tidb_server_panic_total 0` from
                // registration alone; `tidb_server_connections` gains its
                // series only once a connection has existed, exactly as
                // Go's GaugeVec does.
                assert!(response.contains("tidb_monitor_time_jump_back_total"));
            }
        }
    }
}


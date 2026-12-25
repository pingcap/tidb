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

//! MySQL connection dispatch and SQL node lifecycle.
//!
//! [`mysql_connection`] decodes protocol commands and dispatches queries,
//! transaction control and prepared statements through the shared session.
//! [`SqlNode`] owns the listener and connection lifecycle. Authentication
//! passes through [`ConfiguredUserStore`] and the shared privilege registry.
//!
//! [`resolve_server_tls`] uses canonical node configuration for configured
//! certificates or generated auto-TLS material. The connection advertises
//! `CLIENT_SSL` only when material is available, upgrades an `SSLRequest`,
//! then reads the handshake response from the encrypted stream.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;


mod advertised_status;
mod global_variables_handler;
mod user_admin_handler;
mod cluster_stack;
mod brie_node;
mod log_backup;
mod import_store;
mod process_shutdown;
pub mod standby_node;
mod auth_exchange;
pub(crate) use tidb_session::domain::auth_identity;
mod auth_plugin_registry;
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_session::domain::cluster_session_node;
pub(crate) use tidb_session::domain::configured_user_store;
mod client_socket;
mod buffered_read_conn;
mod packet_io;
pub mod binary_params;
pub mod prepared_statement;
pub mod error_packet;
pub mod command;
/// Result-set packets: column definitions, rows and EOF.
pub mod resultset;
pub mod resultset_stream;
pub mod server_errors;
pub mod plugin_errors;
pub mod column_convert;
pub mod connection_resultset;
mod connection_writers;
mod cursor_state;
pub mod driver;
mod driver_tidb;
pub mod handshake;
mod handshake_response;
pub mod http_settings;
pub mod http_status;
/// Go `IngestConcurrencyHandler`.
pub mod ingest_handler;
mod mvcc_routes;
mod net_listen;
mod region_routes;
pub mod upgrade_handler;
pub mod tikv_handler;
mod extractor_handler;
mod dxf_handler;
mod keyspace_jobs;
mod ddl_check_handler;
pub mod main_flags;
mod mysql_connection;
pub mod node_flags;
mod mysql_tls;
mod tls_conn;
pub(crate) use tidb_session::domain::native_password;
pub(crate) use tidb_domain_core::node_config;
pub mod peer_rpc;
pub(crate) use tidb_session::domain::pipeline_session;
mod query_metrics;
pub(crate) use tidb_session::domain::real_tikv_node;
use tidb_session::domain::resultset_source;
pub mod resultset_writer;
pub(crate) use tidb_session::domain::secure_transport;
pub mod server_metrics;
pub mod shutdown_signal;
pub mod signal_exit;
pub(crate) use tidb_session::domain::session_api;
mod cluster_boot;
mod keyspace_registry;
mod keyspace_runtime;
pub use cluster_boot::{realtikv_test_stack, run_cluster_session_node};
pub use cluster_stack::ClusterStack;
mod unistore_run;
mod node_status;
mod domain_wire_tests;
#[cfg(test)]
mod domain_test_support;
#[cfg(test)]
mod production_replay;
mod set_global_vars;
mod sql_node;
mod tenant_metrics;
mod stat;
mod status_transport;
mod user_connections;
pub use auth_exchange::{
    decode_client_packet, AuthClientResponse, AuthExchangeError, AuthMoreData, AuthSwitchRequest,
    AUTH_MORE_DATA_PREFIX, AUTH_SWITCH_REQUEST,
};
pub use auth_identity::{
    AuthPluginHandoff, AuthPluginHandoffError, IdentityCatalog, IdentityLookupPolicy,
    IdentityLookupRequest, IdentityLookupResult, MatchedIdentity, PrivilegeRowAdmission,
    DEFAULT_AUTH_PLUGIN,
};
pub use auth_plugin_registry::{
    AuthPluginAdmission, AuthPluginDescriptor, AuthPluginRegistry, AuthPluginRegistryError,
};
use cluster_boot::run_cluster_session_node_with_spill;
pub use cluster_session_node::ClusterServerSession;
pub use configured_user_store::{
    AuthenticatedIdentity, AuthenticationFailure, ConfiguredUserStore, ConfiguredUserStoreError,
};
pub use handshake::{
    negotiate_capabilities, parse_response, parse_response_body, parse_response_body_into,
    parse_response_header, parse_response_header_into, HandshakeError, HandshakeResponseHeader,
    InitialHandshake,
};
pub use handshake_response::{HandshakeResponse41, WireString};
pub use client_socket::ClientSocket;

pub use mysql_connection::{
    serve_mysql_connection, serve_mysql_connection_with_tls, ConnectionCommandCounts,
    ConnectionExit, ConnectionReport, MysqlConnectionError,
};
pub use mysql_tls::{resolve_server_tls, ClientStream, MysqlServerTls, MysqlTlsError};
pub use native_password::{
    generate_handshake_salt, verify_candidate, NativePasswordHash, NativePasswordHashError,
    HANDSHAKE_SALT_LEN, NATIVE_PASSWORD_HASH_LEN,
};
pub use node_config::{NodeConfig, NodeConfigError, NodeOptions};
pub use node_flags::{
    initialize_versions_for_display, install_process_globals, node_config_help_text,
    parse_main_flags, parse_node_config,
};
pub use pipeline_session::MaterializedResultSetSource;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

pub use process_shutdown::{run_with_process_shutdown, ProcessReadAuthority};
pub use real_tikv_node::RunConfiguredNodeError;
pub use resultset_source::ResultSetSource;
pub use secure_transport::{
    SecureTransportError, SecureTransportPolicy, TransportDecision, TransportKind,
};
pub use driver::{QuerySession, QuerySessionFactory};
pub use sql_node::{
    ActiveQueryCancellation, BoxedResultSetSource, ConcurrentSqlNode, ConnectionCancellation,
    ConnectionTracker, GeneralExecuteOutcome, PreparedGeneral,
    QueryCancellationLease, QueryResult, SessionContext, ShutdownHandle, SqlNodeError,
};

/// Starts the shared SQL session/catalog lifecycle over the selected storage engine.
pub fn run_configured_node(config: NodeConfig) -> Result<(), RunConfiguredNodeError> {
    tidb_traceevent::register_with_client_go();
    crate::install_process_globals(&config);
    // Before the logger is built: a multi-keyspace node labels log records by
    // tenant instead of with the configured keyspace (design §6.1).
    tidb_keyspace::set_multi_keyspace_mode(crate::keyspace_registry::MultiKeyspaceDev::for_node(&config).is_some());
    setup_log()?;
    setup_extensions()?;
    // Go `main`: the RU formulas compile once, after standby activation and
    // before any statement runs.
    let ru_calculator = tidb_config::config_tree::config::get_global_config()
        .ru_v2
        .ru_formula
        .compile()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    tidb_executor::statement_ru_calculator::set_statement_ru_formula_calculator(Some(std::sync::Arc::new(ru_calculator)));
    // Go `main`: `signal.SetupUSR1Handler()` before `registerStores`.
    crate::shutdown_signal::setup_usr1_handler()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    let result = run_node_with_log(config);
    // Go `main`: `syncLog()` after the server exited; a failed sync turns
    // the exit into a generic failure.
    if let Err(error) = tidb_logutil::sync() {
        eprintln!("sync log err: {error}");
        if result.is_ok() {
            return Err(RunConfiguredNodeError::Log(error.to_string()));
        }
    }
    result
}

/// Go `cmd/tidb-server/main.go` `setupExtensions`: sets the registered
/// extensions up (`extension.Setup`), after the packages' `init`s set the
/// hooks their setup calls.
fn setup_extensions() -> Result<(), RunConfiguredNodeError> {
    tidb_session::init_extension_hooks();
    tidb_extension::setup()
        .and_then(|()| tidb_extension::get_extensions())
        .map(|_| ())
        .map_err(|error| {
            // Go `terror.MustNil(err)`: an extension's setup error is a plain one.
            let message = match error {
                tidb_exprctx::EvalError::Raw(message) => message,
                other => format!("{other:?}"),
            };
            RunConfiguredNodeError::Engine(SqlQueryError::unknown(message))
        })
}

/// Go `cmd/tidb-server/main.go` `setupLog`:
/// `logutil.InitLogger(cfg.Log.ToLogConfig(), keyspace.WrapZapcoreWithKeyspace())`.
/// The log level, file and slow-query file already carry the `-L`,
/// `--log-file` and `--log-slow-query` overrides (`overrideConfig`).
fn setup_log() -> Result<(), RunConfiguredNodeError> {
    let log = tidb_config::config_tree::config::get_global_config()
        .log
        .to_log_config();
    let file = tidb_logutil::FileLogConfig {
        filename: log.file.filename,
        max_size: log.file.max_size,
        max_days: log.file.max_days,
        max_backups: log.file.max_backups,
        compression: log.file.compression,
        is_buffered: log.file.is_buffered,
        buffer_size: log.file.buffer_size,
        buffer_flush_interval: log.file.buffer_flush_interval,
    };
    let mut log_config = tidb_logutil::new_log_config(
        &log.level,
        &log.format,
        &log.slow_query_file,
        &log.general_log_file,
        file,
        log.disable_timestamp,
    );
    log_config.config.disable_error_verbose = log.disable_error_verbose;
    log_config.config.timeout = log.timeout;
    log_config.config.timeout_action = log.timeout_action.clone();
    // `keyspace.WrapZapcoreWithKeyspace`: entries carry `keyspaceName` only
    // when a keyspace is configured. A multi-keyspace node serves several
    // keyspaces, so its process-wide records carry none; a connection's or
    // a runtime's records carry their tenant instead
    // (`tidb_logutil::enter_tenant`, multi-keyspace design §6.1).
    let keyspace_name = tidb_keyspace::get_keyspace_name_by_settings();
    let core_fields = if tidb_keyspace::is_multi_keyspace_mode() || tidb_keyspace::is_keyspace_name_empty(&keyspace_name) {
        Vec::new()
    } else {
        vec![tidb_log::Field::new(
            "keyspaceName",
            tidb_log::Value::Str(keyspace_name),
        )]
    };
    tidb_logutil::init_logger_with_core_fields(&log_config, &core_fields)
        .map_err(RunConfiguredNodeError::Log)
}








/// Go `printInfo`: the TiDB info is always printed, whatever the level.
fn print_info() {
    let level = tidb_log::get_level();
    tidb_log::set_level(tidb_log::Level::Info);
    tidb_printer::print_tidb_info();
    tidb_log::set_level(level);
}

fn run_node_with_log(config: NodeConfig) -> Result<(), RunConfiguredNodeError> {
    initialize_compute_topology(&config.global_config)?;
    tidb_copr::mpp_probe::global_mpp_failed_store_prober().run();
    tidb_executor::mppcoordmanager::INSTANCE_MPP_COORDINATOR_MANAGER.run();
    let _mpp_coordinator_manager_cleanup = MppCoordinatorManagerCleanup;
    let _mpp_prober_cleanup = MppProberCleanup;
    tidb_cgmon::start_cgroup_monitor();
    let _cgroup_monitor_cleanup = CgroupMonitorCleanup;
    initialize_temp_dir(&config)?;
    let _temp_dir_cleanup = TempDirCleanup;
    {
        let global_config = tidb_config::config_tree::config::get_global_config();
        tidb_domainutil::REPAIR_INFO.set_repair_mode(global_config.repair_mode);
        tidb_domainutil::REPAIR_INFO
            .set_repair_table_list(global_config.repair_table_list.clone());
    }
    print_info();
    start_system_time_monitor();
    let spill_storage = open_spill_storage(&config)?;
    let memory_arbitrator = MemoryArbitratorAuthority::open(&config)?;
    tidb_resourcemanager::instance_resource_manager().start();
    let _resource_manager_cleanup = ResourceManagerCleanup;
    server_metrics::init();
    install_server_boot_gauges();
    // Go's per-package metric inits run from pkg/metrics' RegisterMetrics and
    // each subsystem's startup; the dashboard surface they produce is one
    // boot-time call per Rust crate that owns the families.
    tidb_planner_core_metrics::init_dashboard_series();
    tidb_metrics::executor::init_dashboard_series();
    tidb_metrics::session::init_dashboard_series();
    tidb_metrics::distsql::init_dashboard_series();
    tidb_metrics::ddl::init_dashboard_series();
    tidb_metrics::domain::init_dashboard_series();
    tidb_metrics::owner::init_dashboard_series();
    tidb_metrics::log_backup::init_dashboard_series();
    tidb_metrics::meta::init_dashboard_series();
    tidb_metrics::memory::init_dashboard_series();
    tidb_stats_handle_metrics::init_dashboard_series();
    tidb_metrics::globalsort::init_dashboard_series();
    tidb_metrics::materialized_view::init_dashboard_series();
    tidb_metrics::stmtsummary::init_dashboard_series();
    tidb_topsql_reporter_metrics::init_metrics_vars();
    let _statement_observation_cleanup = start_statement_observation();
    tidb_metrics::client_go_metrics::init_dashboard_series();
    if config.store_kind == node_config::StoreKind::Unistore {
        // Go `createStoreDDLOwnerMgrAndDomain`: `kv.StandAloneTiDB = true`.
        tidb_kv::set_standalone_tidb(true);
        // Go: `session.RegisterStore("unistore", mockstore.EmbedUnistoreDriver{})`
        // -- the same node code over the embedded store, no PD dialed.
        return unistore_run::run_unistore_cluster_session(
            config,
            spill_storage,
            memory_arbitrator.arbitrator(),
        );
    }
    run_cluster_session_node_with_spill(config, spill_storage, memory_arbitrator.arbitrator())
}

struct MppCoordinatorManagerCleanup;
impl Drop for MppCoordinatorManagerCleanup {
    fn drop(&mut self) {
        tidb_executor::mppcoordmanager::INSTANCE_MPP_COORDINATOR_MANAGER.stop();
    }
}

struct MppProberCleanup;
impl Drop for MppProberCleanup {
    fn drop(&mut self) {
        tidb_copr::mpp_probe::global_mpp_failed_store_prober().stop();
    }
}

fn initialize_compute_topology(
    config: &tidb_config::config_tree::config::Config,
) -> Result<(), RunConfiguredNodeError> {
    if config.disaggregated_tiflash && config.use_auto_scaler {
        tidb_tiflashcompute::init_global_topo_fetcher(
            &config.tiflash_compute_auto_scaler_type,
            &config.tiflash_compute_auto_scaler_addr,
            &config.auto_scaler_cluster_id,
            config.is_tiflash_compute_fixed_pool,
        )
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    }
    Ok(())
}

// The process, rather than an individual session or store, owns these workers.
// This guard outlives both store runners and flushes after connections close.
struct StatementObservationCleanup;

fn start_statement_observation() -> StatementObservationCleanup {
    let config = tidb_config::config_tree::config::get_global_config();
    tidb_txninfo::RECORDER.resize(config.trx_summary.transaction_summary_capacity);
    tidb_txninfo::RECORDER.set_min_duration(std::time::Duration::from_millis(
        config.trx_summary.transaction_id_digest_min_duration as u64,
    ));
    let instance = &config.instance;
    if instance.stmt_summary_enable_persistent {
        let summary_config = tidb_stmtsummary::v2::stmtsummary::Config {
            filename: instance.stmt_summary_filename.clone(),
            file_max_size: instance.stmt_summary_file_max_size,
            file_max_days: instance.stmt_summary_file_max_days,
            file_max_backups: instance.stmt_summary_file_max_backups,
        };
        if let Err(error) = tidb_stmtsummary::v2::stmtsummary::setup(&summary_config) {
            tidb_logutil::bg_logger()
                .error("failed to setup statements summary", &[zap_error(error)]);
        }
    }
    // Go `main`: `terror.MustNil(cpuprofile.StartCPUProfiler())`; the one
    // error is a second start.
    if let Err(error) = tidb_cpuprofile::start_cpu_profiler() {
        tidb_logutil::bg_logger().error("start cpu profiler failed", &[zap_error(error)]);
    }
    StatementObservationCleanup
}

impl Drop for StatementObservationCleanup {
    fn drop(&mut self) {
        // Go `cleanup`: `topsql.Close()`, then `closeStmtSummary()`; `main`
        // stops the CPU profiler last.
        tidb_topsql::close();
        tidb_stmtsummary::v2::stmtsummary::close();
        tidb_cpuprofile::stop_cpu_profiler();
    }
}

struct TempDirCleanup;

struct CgroupMonitorCleanup;

struct ResourceManagerCleanup;

impl Drop for CgroupMonitorCleanup {
    fn drop(&mut self) {
        tidb_cgmon::stop_cgroup_monitor();
    }
}

impl Drop for ResourceManagerCleanup {
    fn drop(&mut self) {
        tidb_resourcemanager::instance_resource_manager().stop();
    }
}

impl Drop for TempDirCleanup {
    fn drop(&mut self) {
        tidb_disk::clean_up();
    }
}

fn initialize_temp_dir(config: &NodeConfig) -> Result<(), RunConfiguredNodeError> {
    tidb_disk::initialize_temp_dir().map_err(|source| {
        RunConfiguredNodeError::Spill(tidb_spill_storage::SpillStorageOpenError::Io {
            operation: "initialize temporary storage directory",
            path: config.spill_storage.path.clone(),
            source,
        })
    })
}

static SYSTEM_TIME_JUMP_BACKWARD_COUNT: AtomicU64 = AtomicU64::new(0);

fn start_system_time_monitor() {
    let _ = tidb_goruntime::go::spawn(|| {
        tidb_systimemon::start_monitor(SystemTime::now, || {
            SYSTEM_TIME_JUMP_BACKWARD_COUNT.fetch_add(1, Ordering::Relaxed);
            tidb_metrics::server::TIME_JUMP_BACK_TOTAL.inc();
        });
    });
}

/// Go `pkg/server/server.go` startup metric writes: `ConnGauge`'s family
/// starts exporting, `ConfigStatus` mirrors the two configuration values Go
/// publishes (`server.go:494-495`), `MaxProcs` reports the worker
/// parallelism standing in for `GOMAXPROCS` (`cgmon.go` keeps the same gauge
/// current in Go), `GOGC` reports the `GOGC` environment value Go's GC runs
/// with, `MemoryLimit` mirrors `cgmon.go:156`, and `ServerInfo` stamps the
/// start timestamp under the running version/hash (`conn.go`'s
/// `addConnMetrics` counterpart in `server.go:507`).
fn install_server_boot_gauges() {
    // The scheduler's CPU by tenant (not in Go).
    tenant_metrics::register();
    let parallelism = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1);
    tidb_metrics::server::MAXPROCS.set(parallelism as f64);
    // Go `util`'s `init` sets the gauge with `gogcValue`.
    tidb_util::gogc::get_gogc();
    let config = tidb_config::config_tree::config::get_global_config();
    tidb_metrics::server::CONFIG_STATUS
        .with_label_values(&["token-limit"])
        .set(config.token_limit as i64);
    tidb_metrics::server::CONFIG_STATUS
        .with_label_values(&["max_connections"])
        .set(i64::from(config.max_server_connections));
    let start_seconds = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    tidb_metrics::server::SERVER_INFO
        .with_label_values(&[
            &tidb_mysql::runtime_versions().server_version,
            tidb_versioninfo::TIDB_GIT_HASH,
        ])
        .set(start_seconds as i64);
}




#[cfg(test)]
mod skip_grant_startup_tests {
    use super::*;

    #[test]
    fn enabled_startup_memory_policy_builds_one_running_process_arbitrator() {
        let mut config = crate::parse_node_config([
            "tidb-server",
            "--store",
            "tikv",
            "--path",
            "127.0.0.1:2379",
        ])
        .unwrap();
        config.memory_arbitrator.server_memory_limit = "1GiB".to_owned();
        config.memory_arbitrator.mode = "priority".to_owned();
        config.memory_arbitrator.soft_limit = "0.75".to_owned();

        let authority = MemoryArbitratorAuthority::open(&config).unwrap();
        let arbitrator = authority
            .arbitrator()
            .expect("an enabled policy starts a process controller");
        assert_eq!(
            arbitrator.work_mode(),
            tidb_memory::ArbitratorWorkMode::Priority
        );
        assert_eq!(arbitrator.limit_u64(), 1 << 30);
        assert_eq!(arbitrator.soft_limit(), 3 << 28);
        drop(authority);
        assert!(!arbitrator.stop());
    }
}


#[cfg(test)]
mod compute_topology_batch_tests {
    #[test]
    fn compute_topology_batch_startup_gates_and_errors() {
        let mut config = tidb_config::config_tree::config::Config::default();
        config.tiflash_compute_auto_scaler_type = "gcp".into();
        config.auto_scaler_cluster_id = "cluster".into();
        config.tiflash_compute_auto_scaler_addr = "unused:1234".into();
        config.disaggregated_tiflash = false;
        config.use_auto_scaler = true;
        assert!(super::initialize_compute_topology(&config).is_ok());
        config.disaggregated_tiflash = true;
        assert!(super::initialize_compute_topology(&config)
            .unwrap_err()
            .to_string()
            .contains("not implemented yet(gcp)"));
        config.use_auto_scaler = false;
        assert!(super::initialize_compute_topology(&config).is_ok());
        config.use_auto_scaler = true;
        config.tiflash_compute_auto_scaler_type = "aws".into();
        config.auto_scaler_cluster_id.clear();
        assert!(super::initialize_compute_topology(&config)
            .unwrap_err()
            .to_string()
            .contains("addr is empty"));
    }
}

#[cfg(test)]
mod setup_log_tests {
    use std::path::{Path, PathBuf};

    // `setupLog` reads and replaces process globals (the global config and
    // the loggers); the Go binary runs it once, so these tests run one at a
    // time.
    static SERIAL: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tidb_rust_setup_log_{name}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn boot_logging(dir: &Path, config: &str, flags: &[&str]) {
        let config_path = dir.join("tidb.toml");
        std::fs::write(&config_path, config).unwrap();
        let config_path = config_path.to_string_lossy().into_owned();
        let mut arguments = vec![
            "tidb-server",
            "--path",
            "127.0.0.1:2379",
            "--store",
            "tikv",
            "--config",
            &config_path,
        ];
        arguments.extend_from_slice(flags);
        let config = crate::parse_node_config(arguments).expect("node config");
        crate::install_process_globals(&config);
        super::setup_log().expect("setupLog");
    }

    /// Go `overrideConfig`: `--log-file`, `-L` and `--log-slow-query` win
    /// over `log.file.filename`, `log.level` and `log.slow-query-file`.
    #[test]
    fn log_flags_override_the_config_file() {
        if crate::isolate_process_globals() {
            return;
        }
        let _serial = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
        let dir = scratch("flags");
        let from_config = dir.join("from-config.log");
        let from_flag = dir.join("from-flag.log");
        let slow = dir.join("slow.log");
        boot_logging(
            &dir,
            &format!(
                "[log]\nlevel = \"error\"\nslow-query-file = {:?}\n[log.file]\nfilename = {:?}\n",
                dir.join("config-slow.log"),
                from_config
            ),
            &[
                "--log-file",
                &from_flag.to_string_lossy(),
                "-L",
                "info",
                "--log-slow-query",
                &slow.to_string_lossy(),
            ],
        );
        tidb_logutil::bg_logger().info("info passes the flag's level", &[]);
        tidb_log::info("the pingcap/log global writes the same file", &[]);
        tidb_logutil::slow_query_logger().info("slow entry", &[]);
        let content = std::fs::read_to_string(&from_flag).unwrap();
        assert!(content.contains("[INFO] [lib.rs:"), "{content}");
        assert!(
            content.contains("[\"info passes the flag's level\"]"),
            "{content}"
        );
        assert!(
            content.contains("[\"the pingcap/log global writes the same file\"]"),
            "{content}"
        );
        assert!(!from_config.exists());
        let slow_content = std::fs::read_to_string(&slow).unwrap();
        assert!(slow_content.starts_with("# Time: "), "{slow_content}");
        assert!(slow_content.ends_with("\nslow entry\n"), "{slow_content}");
        assert!(!dir.join("config-slow.log").exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Without the flags, the config file names the log file and level.
    #[test]
    fn config_file_names_the_log_file_and_level() {
        if crate::isolate_process_globals() {
            return;
        }
        let _serial = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
        let dir = scratch("config");
        let from_config = dir.join("from-config.log");
        boot_logging(
            &dir,
            &format!(
                "[log]\nlevel = \"warn\"\nslow-query-file = {:?}\n[log.file]\nfilename = {:?}\n",
                dir.join("slow.log"),
                from_config
            ),
            &[],
        );
        tidb_logutil::bg_logger().info("filtered by the config level", &[]);
        tidb_logutil::bg_logger().warn("warn passes", &[]);
        let content = std::fs::read_to_string(&from_config).unwrap();
        assert!(!content.contains("filtered"), "{content}");
        assert!(content.contains("[WARN] [lib.rs:"), "{content}");
        assert_eq!(tidb_log::get_level(), tidb_log::Level::Warn);
        let _ = std::fs::remove_dir_all(dir);
    }
}

// Tests of process-global sysvar hooks must not share those hooks with other
// simulated nodes. Run the original test body in its own harness process;
// threads created inside the body still exercise the real publication races.
#[cfg(test)]
pub(crate) fn isolate_process_globals() -> bool {
    const MARKER: &str = "TIDB_SERVER_ISOLATED_GLOBALS_TEST";
    let thread = std::thread::current();
    let name = thread.name().expect("named Rust test thread");
    if std::env::var(MARKER).as_deref() == Ok(name) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", name, "--nocapture"])
        .env(MARKER, name)
        .output()
        .expect("start isolated global-state test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "isolated test {name} failed or was not selected: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    true
}
pub(crate) use tidb_session::domain::{log_mysql_listening, log_status_listen, log_status_listen_failed, open_spill_storage, MemoryArbitratorAuthority};
pub(crate) use tidb_logutil::zap_error;
pub(crate) use tidb_logutil::zap_stack;

// Go's test binary links `planner/core`, whose `init` sets `expression.BuildSimpleExpr`.
#[cfg(test)]
tidb_planner_init::link!();

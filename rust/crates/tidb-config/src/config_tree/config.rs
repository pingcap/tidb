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

//! The top-level `Config` struct of Go `pkg/config/config.go`: the field
//! tree, `DefaultConfig`/`NewConfig`, and `Valid`.
//!
//! `InitializeConfig` remains server-entrypoint orchestration; the config
//! data, validation, loading, global publication, and conversion behavior
//! live here and in the sibling modules.

use std::sync::{atomic::{AtomicBool as StdAtomicBool, Ordering}, Arc, OnceLock};

use base64::engine::general_purpose::URL_SAFE;
use base64::Engine;
use serde::{Deserialize, Serialize};
use tidb_hack::published::Published;

use super::big_sections::{
    Performance, Security, Status, SPILLED_FILE_ENCRYPTION_METHOD_AES128_CTR,
    SPILLED_FILE_ENCRYPTION_METHOD_PLAINTEXT,
};
use super::helpers::{
    prepare_error_message_extensions, valid_max_allowed_packet, Cse, ErrorMessageExtension,
    TrxSummary, DEF_MAX_ALLOWED_PACKET,
};
use super::log_instance::{Instance, Log};
use super::marshal::AtomicBool;
use super::sections::{
    Experimental, IsolationRead, OpenTracing, PessimisticTxn, Plugin, PreparedPlanCache,
    ProxyProtocol, RuV2Config, Standby, StarterParams, TopSql, HostedEmbedding,
};
use tidb_config_deploymode::Mode;
use crate::external_workload::ExternalWorkload;
use crate::keyspace_observability::{
    KeyspaceObservability, KeyspaceObservabilityLogField, KeyspaceObservabilityValues,
};
use crate::store::StoreType;
use crate::tiflash::is_valid_auto_scaler_config;
use crate::tikvcfg;
use tidb_hack::go_to_lower;

// Config number limitations (Go `pkg/config` consts).
const MAX_LOG_FILE_SIZE: i64 = 4096;
const MAX_PLUGIN_AUDIT_LOG_BUFFER_SIZE: i64 = 100 * 1024 * 1024;
const MAX_PLUGIN_AUDIT_LOG_FLUSH_INTERVAL: i64 = 3600;
const DEF_MAX_INDEX_LENGTH: i64 = 3072;
const DEF_MAX_OF_MAX_INDEX_LENGTH: i64 = 3072 * 4;
const DEF_INDEX_LIMIT: i64 = 64;
const DEF_MAX_OF_INDEX_LIMIT: i64 = 64 * 8;
const DEF_TABLE_COLUMN_COUNT_LIMIT: u32 = 1017;
const DEF_MAX_OF_TABLE_COLUMN_COUNT_LIMIT: u32 = 4096;
const DEF_STATS_LOAD_CONCURRENCY_LIMIT: i64 = 0;
const DEF_MAX_OF_STATS_LOAD_CONCURRENCY_LIMIT: i64 = 128;
const DEF_STATS_LOAD_QUEUE_SIZE_LIMIT: usize = 1;
const DEF_MAX_OF_STATS_LOAD_QUEUE_SIZE_LIMIT: usize = 100000;
pub(crate) const DEF_DXF_RESOURCE_LIMIT: i64 = 100;
/// Go `DefStarterMaxImportDataSize`: the default IMPORT INTO source data
/// size limit for Starter deployments.
pub(crate) const DEF_STARTER_MAX_IMPORT_DATA_SIZE: u64 = 25 << 30;
const MIN_DXF_RESOURCE_LIMIT: i64 = 10;
const MAX_DXF_RESOURCE_LIMIT: i64 = 100;
const DEF_PORT: usize = 4000;
const DEF_HOST: &str = "0.0.0.0";
/// Go `DefStatusHost`: the default status host of TiDB.
pub const DEF_STATUS_HOST: &str = "0.0.0.0";
const DEF_TEMP_DIR: &str = "/tmp/tidb";

/// Go `EnvClusterCA`.
pub const ENV_CLUSTER_CA: &str = "CLUSTER_CA";
/// Go `EnvClusterCert`.
pub const ENV_CLUSTER_CERT: &str = "CLUSTER_CERT";
/// Go `EnvClusterKey`.
pub const ENV_CLUSTER_KEY: &str = "CLUSTER_KEY";
/// Go `EnvSQLCA`.
pub const ENV_SQL_CA: &str = "SQL_CA";
/// Go `EnvSQLCert`.
pub const ENV_SQL_CERT: &str = "SQL_CERT";
/// Go `EnvSQLKey`.
pub const ENV_SQL_KEY: &str = "SQL_KEY";

/// Go `encodeDefTempStorageDir`: isolate the default spill directory by the
/// current OS user and both TiDB listen endpoints.
fn encode_def_temp_storage_dir(
    temp_dir: &std::path::Path,
    host: &str,
    status_host: &str,
    port: usize,
    status_port: usize,
) -> std::path::PathBuf {
    let endpoint = format!("{host}:{port}/{status_host}:{status_port}");
    temp_dir
        .join(format!("{}_tidb", rustix::process::getuid().as_raw()))
        .join(URL_SAFE.encode(endpoint))
        .join("tmp-storage")
}

fn default_temp_storage_dir_name() -> &'static std::path::Path {
    static DEFAULT: OnceLock<std::path::PathBuf> = OnceLock::new();
    DEFAULT
        .get_or_init(|| {
            encode_def_temp_storage_dir(
                &std::env::temp_dir(),
                DEF_HOST,
                &Status::default().status_host,
                DEF_PORT,
                Status::default().status_port,
            )
        })
        .as_path()
}

/// Configuration options (Go `Config`). Deprecated/upgrade-only fields are
/// carried for TOML round-trip fidelity, as in the source.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
#[allow(missing_docs)] // field docs live on the Go source; tags are the contract
pub struct Config {
    #[serde(rename = "host")]
    pub host: String,
    #[serde(rename = "advertise-address")]
    pub advertise_address: String,
    #[serde(rename = "port")]
    pub port: usize,
    #[serde(rename = "cors")]
    pub cors: String,
    #[serde(rename = "store")]
    pub store: StoreType,
    #[serde(rename = "path")]
    pub path: String,
    #[serde(rename = "socket")]
    pub socket: String,
    #[serde(rename = "lease")]
    pub lease: String,
    #[serde(rename = "split-table")]
    pub split_table: bool,
    #[serde(rename = "token-limit")]
    pub token_limit: usize,
    #[serde(rename = "max-allowed-packet")]
    pub max_allowed_packet: u64,
    #[serde(rename = "temp-dir")]
    pub temp_dir: String,
    #[serde(rename = "tmp-storage-path")]
    pub temp_storage_path: String,
    #[serde(rename = "tmp-storage-quota")]
    pub temp_storage_quota: i64,
    #[serde(skip)]
    pub txn_local_latches: tikvcfg::TxnLocalLatches,
    #[serde(rename = "server-version")]
    pub server_version: String,
    #[serde(rename = "version-comment")]
    pub version_comment: String,
    #[serde(rename = "tidb-edition")]
    pub tidb_edition: String,
    #[serde(rename = "tidb-release-version")]
    pub tidb_release_version: String,
    #[serde(rename = "deploy-mode")]
    pub deploy_mode: Mode,
    #[serde(rename = "dxf-resource-limit")]
    pub dxf_resource_limit: i64,
    #[serde(rename = "keyspace-name")]
    pub keyspace_name: String,
    #[serde(rename = "tikv-worker-url")]
    pub tikv_worker_url: String,
    #[serde(rename = "log", alias = "Log")]
    pub log: Log,
    #[serde(rename = "instance")]
    pub instance: Instance,
    #[serde(rename = "security")]
    pub security: Security,
    #[serde(rename = "status")]
    pub status: Status,
    #[serde(rename = "performance")]
    pub performance: Performance,
    #[serde(rename = "prepared-plan-cache")]
    pub prepared_plan_cache: PreparedPlanCache,
    #[serde(rename = "opentracing")]
    pub open_tracing: OpenTracing,
    #[serde(rename = "proxy-protocol")]
    pub proxy_protocol: ProxyProtocol,
    #[serde(rename = "pd-client")]
    pub pd_client: tikvcfg::PdClient,
    #[serde(rename = "tikv-client")]
    pub tikv_client: tikvcfg::TiKVClient,
    #[serde(rename = "ru-v2")]
    pub ru_v2: RuV2Config,
    #[serde(rename = "compatible-kill-query")]
    pub compatible_kill_query: bool,
    #[serde(rename = "pessimistic-txn")]
    pub pessimistic_txn: PessimisticTxn,
    #[serde(rename = "max-index-length")]
    pub max_index_length: i64,
    #[serde(rename = "index-limit")]
    pub index_limit: i64,
    #[serde(rename = "table-column-count-limit")]
    pub table_column_count_limit: u32,
    #[serde(rename = "graceful-wait-before-shutdown")]
    pub graceful_wait_before_shutdown: i64,
    /// Go `GracefulCloseConnectionsTimeout`: seconds the server waits during
    /// shutdown for running statements and open transactions to finish
    /// before it kills the remaining connections.
    #[serde(rename = "graceful-close-connections-timeout")]
    pub graceful_close_connections_timeout: i64,
    #[serde(rename = "alter-primary-key")]
    pub alter_primary_key: bool,
    #[serde(rename = "treat-old-version-utf8-as-utf8mb4")]
    pub treat_old_version_utf8_as_utf8mb4: bool,
    /// Go `DisableGC`: a startup-only override of `tidb_gc_enable` that
    /// prevents GC safepoint advancement.
    #[serde(rename = "disable-gc")]
    pub disable_gc: bool,
    /// Go `EnableStorageClass`: permits storage-class DDL and exposes the
    /// transition status queries; existing data and transition policies are
    /// unaffected when disabled.
    #[serde(rename = "enable-storage-class")]
    pub enable_storage_class: bool,
    #[serde(rename = "enable-table-lock")]
    pub enable_table_lock: bool,
    #[serde(rename = "delay-clean-table-lock")]
    pub delay_clean_table_lock: u64,
    #[serde(rename = "split-region-max-num")]
    pub split_region_max_num: u64,
    #[serde(rename = "top-sql")]
    pub top_sql: TopSql,
    #[serde(rename = "repair-mode")]
    pub repair_mode: bool,
    #[serde(rename = "repair-table-list")]
    pub repair_table_list: Vec<String>,
    #[serde(rename = "isolation-read")]
    pub isolation_read: IsolationRead,
    #[serde(rename = "new_collations_enabled_on_first_bootstrap")]
    pub new_collations_enabled_on_first_bootstrap: bool,
    #[serde(rename = "experimental")]
    pub experimental: Experimental,
    #[serde(rename = "skip-register-to-dashboard")]
    pub skip_register_to_dashboard: bool,
    #[serde(rename = "enable-telemetry")]
    pub enable_telemetry: bool,
    #[serde(rename = "labels")]
    pub labels: std::collections::HashMap<String, String>,
    #[serde(rename = "error-msg-extension", with = "super::marshal::nil_slice")]
    pub error_message_extensions: Vec<ErrorMessageExtension>,
    #[serde(rename = "keyspace-observability")]
    pub keyspace_observability: KeyspaceObservability,
    #[serde(skip)]
    pub keyspace_observability_values: KeyspaceObservabilityValues,
    #[serde(rename = "enable-global-index")]
    pub enable_global_index: bool,
    #[serde(rename = "deprecate-integer-display-length")]
    pub deprecate_integer_display_width: bool,
    #[serde(rename = "enable-enum-length-limit")]
    pub enable_enum_length_limit: bool,
    #[serde(rename = "stores-refresh-interval")]
    pub stores_refresh_interval: u64,
    #[serde(rename = "enable-tcp4-only")]
    pub enable_tcp4_only: bool,
    #[serde(rename = "enable-forwarding")]
    pub enable_forwarding: bool,
    #[serde(rename = "max-ballast-object-size")]
    pub max_ballast_object_size: i64,
    #[serde(rename = "ballast-object-size")]
    pub ballast_object_size: i64,
    #[serde(rename = "transaction-summary")]
    pub trx_summary: TrxSummary,
    #[serde(rename = "enable-global-kill")]
    pub enable_global_kill: bool,
    #[serde(rename = "enable-32bits-connection-id")]
    pub enable_32bits_connection_id: bool,
    #[serde(rename = "initialize-sql-file")]
    pub initialize_sql_file: String,
    #[serde(rename = "keyspace-activate")]
    pub keyspace_activate_mode: bool,
    /// Go `MaintenanceMode`: rejects new user DDL jobs and IMPORT INTO
    /// submissions in NextGen. Internal SQL and local temporary-table DDL
    /// remain allowed.
    #[serde(rename = "maintenance-mode")]
    pub maintenance_mode: bool,
    #[serde(rename = "standby")]
    pub standby: Standby,
    #[serde(rename = "starter-params")]
    pub starter_params: StarterParams,
    #[serde(rename = "hosted-embedding")]
    pub hosted_embedding: HostedEmbedding,
    #[serde(rename = "external-workload")]
    pub external_workload: ExternalWorkload,
    // Deprecated (upgrade-only) fields.
    #[serde(rename = "enable-batch-dml")]
    pub enable_batch_dml: bool,
    #[serde(rename = "mem-quota-query")]
    pub mem_quota_query: i64,
    #[serde(rename = "oom-action")]
    pub oom_action: String,
    #[serde(rename = "oom-use-tmp-storage")]
    pub oom_use_tmp_storage: bool,
    #[serde(rename = "check-mb4-value-in-utf8")]
    pub check_mb4_value_in_utf8: AtomicBool,
    #[serde(rename = "enable-collect-execution-info")]
    pub enable_collect_execution_info: bool,
    #[serde(rename = "plugin")]
    pub plugin: Plugin,
    #[serde(rename = "max-server-connections")]
    pub max_server_connections: u32,
    #[serde(rename = "run-ddl")]
    pub run_ddl: bool,
    #[serde(rename = "disaggregated-tiflash")]
    pub disaggregated_tiflash: bool,
    #[serde(rename = "autoscaler-type")]
    pub tiflash_compute_auto_scaler_type: String,
    #[serde(rename = "autoscaler-addr")]
    pub tiflash_compute_auto_scaler_addr: String,
    #[serde(rename = "is-tiflashcompute-fixed-pool")]
    pub is_tiflash_compute_fixed_pool: bool,
    #[serde(rename = "autoscaler-cluster-id")]
    pub auto_scaler_cluster_id: String,
    #[serde(rename = "use-autoscaler")]
    pub use_auto_scaler: bool,
    /// Whether queries other than full-text ones go to the columnar TiFlash
    /// nodes PD lists, in disaggregated-TiFlash mode.
    #[serde(rename = "use-columnar")]
    pub use_columnar: bool,
    /// Whether full-text queries go there too; otherwise they keep to the
    /// AutoScaler's nodes.
    #[serde(rename = "use-columnar-fts")]
    pub use_columnar_fts: bool,
    #[serde(rename = "tidb-max-reuse-chunk")]
    pub tidb_max_reuse_chunk: u32,
    #[serde(rename = "tidb-max-reuse-column")]
    pub tidb_max_reuse_column: u32,
    #[serde(rename = "tidb-enable-exit-check")]
    pub tidb_enable_exit_check: bool,
    #[serde(rename = "in-mem-slow-query-topn-num")]
    pub in_mem_slow_query_topn_num: i64,
    #[serde(rename = "in-mem-slow-query-recent-num")]
    pub in_mem_slow_query_recent_num: i64,
    #[serde(rename = "metering-storage-uri")]
    pub metering_storage_uri: String,
    #[serde(rename = "cse")]
    pub cse: Cse,
}

impl Default for Config {
    // Go `DefaultConfig` / `defaultConf`.
    fn default() -> Self {
        let status = Status::default();
        let temp_storage_path = default_temp_storage_dir_name()
            .to_string_lossy()
            .into_owned();
        Config {
            host: DEF_HOST.into(),
            advertise_address: String::new(),
            port: DEF_PORT,
            cors: String::new(),
            store: StoreType(crate::store::STORE_TYPE_UNISTORE.into()),
            path: "/tmp/tidb".into(),
            socket: "/tmp/tidb-{Port}.sock".into(),
            lease: "45s".into(), // DefSchemaLease.String()
            split_table: true,
            token_limit: 1000,
            max_allowed_packet: DEF_MAX_ALLOWED_PACKET,
            temp_dir: DEF_TEMP_DIR.into(),
            temp_storage_path,
            temp_storage_quota: -1,
            txn_local_latches: tikvcfg::TxnLocalLatches::default(),
            server_version: String::new(),
            version_comment: String::new(),
            tidb_edition: String::new(),
            tidb_release_version: String::new(),
            deploy_mode: Mode::Premium,
            dxf_resource_limit: DEF_DXF_RESOURCE_LIMIT,
            keyspace_name: String::new(),
            tikv_worker_url: String::new(),
            log: Log::default(),
            instance: Instance::default(),
            security: Security::default(),
            status,
            performance: Performance::default(),
            prepared_plan_cache: PreparedPlanCache::default(),
            open_tracing: OpenTracing::default(),
            proxy_protocol: ProxyProtocol::default(),
            pd_client: tikvcfg::PdClient::default(),
            tikv_client: tikvcfg::TiKVClient::default(),
            ru_v2: RuV2Config::default(),
            compatible_kill_query: false,
            pessimistic_txn: PessimisticTxn::default_pessimistic_txn(),
            max_index_length: 3072,
            index_limit: 64,
            table_column_count_limit: 1017,
            graceful_wait_before_shutdown: 0,
            graceful_close_connections_timeout: 15,
            alter_primary_key: false,
            treat_old_version_utf8_as_utf8mb4: true,
            disable_gc: false,
            enable_storage_class: false,
            enable_table_lock: false,
            delay_clean_table_lock: 0,
            split_region_max_num: 1000,
            top_sql: TopSql::default(),
            repair_mode: false,
            repair_table_list: Vec::new(),
            isolation_read: IsolationRead {
                engines: vec!["tikv".into(), "tiflash".into(), "tidb".into()],
            },
            new_collations_enabled_on_first_bootstrap: true,
            experimental: Experimental::default(),
            skip_register_to_dashboard: false,
            enable_telemetry: false,
            labels: std::collections::HashMap::new(),
            error_message_extensions: Vec::new(),
            keyspace_observability: KeyspaceObservability::default(),
            keyspace_observability_values: KeyspaceObservabilityValues::default(),
            enable_global_index: false,
            deprecate_integer_display_width: true,
            enable_enum_length_limit: true,
            stores_refresh_interval: tikvcfg::DEF_STORES_REFRESH_INTERVAL,
            enable_tcp4_only: false,
            enable_forwarding: false,
            max_ballast_object_size: 0,
            ballast_object_size: 0,
            trx_summary: TrxSummary::default(),
            enable_global_kill: true,
            enable_32bits_connection_id: true,
            initialize_sql_file: String::new(),
            keyspace_activate_mode: false,
            maintenance_mode: false,
            standby: Standby::default(),
            starter_params: StarterParams::default(),
            hosted_embedding: HostedEmbedding::default(),
            external_workload: ExternalWorkload::default(),
            enable_batch_dml: false,
            mem_quota_query: 1 << 30,
            oom_action: "cancel".into(),
            oom_use_tmp_storage: true,
            check_mb4_value_in_utf8: AtomicBool::new(true),
            enable_collect_execution_info: true,
            plugin: Plugin::default(),
            max_server_connections: 0,
            run_ddl: true,
            disaggregated_tiflash: false,
            tiflash_compute_auto_scaler_type: crate::tiflash::DEF_AS_STR.into(),
            tiflash_compute_auto_scaler_addr: crate::tiflash::DEF_AWS_AUTO_SCALER_ADDR.into(),
            is_tiflash_compute_fixed_pool: false,
            auto_scaler_cluster_id: String::new(),
            use_auto_scaler: false,
            use_columnar: false,
            use_columnar_fts: false,
            tidb_max_reuse_chunk: 64,
            tidb_max_reuse_column: 256,
            tidb_enable_exit_check: false,
            in_mem_slow_query_topn_num: 30,
            in_mem_slow_query_recent_num: 500,
            metering_storage_uri: String::new(),
            cse: Cse::default_config(),
        }
    }
}

/// Go `NewConfig`.
pub fn new_config() -> Config {
    Config::default()
}

/// Serializes the publications (Go `UpdateGlobal`'s read/modify/publish)
/// with what is derived from them.
static GLOBAL_CONFIG_WRITER: std::sync::Mutex<()> = std::sync::Mutex::new(());
static CHECK_TABLE_BEFORE_DROP: StdAtomicBool = StdAtomicBool::new(false);


/// Go `initByLDFlags`: nextgen tests start with a valid SYSTEM configuration.
fn initial_global_config() -> Config {
    let mut config = new_config();
    if tidb_intest::in_test() && tidb_config_kerneltype::is_next_gen() {
        config.keyspace_name = "SYSTEM".to_owned();
    }
    config
}

/// Borrow the published [`Config`] without cloning or dropping its shared
/// reference count.
pub fn with_global_config<R>(f: impl FnOnce(&Config) -> R) -> R {
    f(CURRENT_CONFIG.load())
}

/// Go `globalConf`, an `atomic.Pointer[Config]`: a statement reads it about
/// twenty times.
static CURRENT_CONFIG: std::sync::LazyLock<Published<Config>> =
    std::sync::LazyLock::new(|| Published::new(initial_global_config()));

/// A read of the published configuration ([`get_global_config`]): it
/// dereferences to the [`Config`] and converts into the shared snapshot.
#[derive(Clone, Copy)]
pub struct GlobalConfigGuard(&'static Config);

impl std::ops::Deref for GlobalConfigGuard {
    type Target = Config;

    fn deref(&self) -> &Config {
        self.0
    }
}

impl From<GlobalConfigGuard> for Arc<Config> {
    fn from(guard: GlobalConfigGuard) -> Self {
        CURRENT_CONFIG.retain_version(guard.0)
    }
}

/// Go `GetGlobalConfig`: the published configuration, without copying its
/// contents or writing its shared reference count.
pub fn get_global_config() -> GlobalConfigGuard {
    GlobalConfigGuard(CURRENT_CONFIG.load())
}

/// [`get_global_config`] kept beyond a read (a test's restore point).
pub fn retain_global_config() -> Arc<Config> {
    CURRENT_CONFIG.retain()
}


/// Go `GetErrorMessageExtensions`.
pub fn get_error_message_extensions() -> Vec<ErrorMessageExtension> {
    super::errmsg::configured_extensions()
}

/// Go `StoreGlobalConfig`.
pub fn store_global_config(config: impl Into<Arc<Config>>) {
    let config = config.into();
    let _writer = GLOBAL_CONFIG_WRITER.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    publish(config);
}

/// Publishes `config` and what is read apart from it; the caller holds the
/// writer lock.
fn publish(config: Arc<Config>) {
    let (extensions, _) = prepare_error_message_extensions(&config.error_message_extensions, true)
        .expect("ignore-invalid preparation cannot fail");
    let tikv_config = config.get_tikv_config();
    CURRENT_CONFIG.store(config);
    super::errmsg::replace_prepared_extensions(&extensions);
    tikvcfg::store_global_config(tikv_config);
}

/// Go `CheckTableBeforeDrop`.
pub fn check_table_before_drop() -> bool {
    CHECK_TABLE_BEFORE_DROP.load(Ordering::Relaxed)
}

/// Go `initByLDFlags`.
pub fn init_by_ld_flags(_edition: &str, check_before_drop_ld_flag: &str) {
    store_global_config(initial_global_config());
    if check_before_drop_ld_flag == "1" {
        CHECK_TABLE_BEFORE_DROP.store(true, Ordering::Relaxed);
    }
}

/// Go `UpdateGlobal`: serialize read/modify/publication. The callback must not
/// reenter global configuration access.
pub fn update_global(update: impl FnOnce(&mut Config)) {
    let _writer = GLOBAL_CONFIG_WRITER.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut config = CURRENT_CONFIG.load().clone();
    update(&mut config);
    publish(Arc::new(config));
}

/// Go `GetTxnScopeFromConfig`.
pub fn get_txn_scope_from_config() -> String {
    tikvcfg::get_txn_scope_from_config()
}

/// Go `RestoreFunc`.
pub fn restore_func() -> impl Fn() {
    let original = retain_global_config();
    move || store_global_config(Arc::clone(&original))
}

/// Go `TableLockEnabled`.
pub fn table_lock_enabled() -> bool {
    get_global_config().enable_table_lock
}

/// Go `TableLockDelayClean`.
pub fn table_lock_delay_clean() -> u64 {
    get_global_config().delay_clean_table_lock
}

/// Go `GetMaxAllowedPacket`.
pub fn get_max_allowed_packet() -> u64 {
    if tidb_config_deploymode::is_starter() {
        let value = get_global_config().max_allowed_packet;
        if valid_max_allowed_packet(value) {
            return value;
        }
    }
    DEF_MAX_ALLOWED_PACKET
}

/// Go `GetGlobalKeyspaceName`.
pub fn get_global_keyspace_name() -> String {
    get_global_config().keyspace_name.clone()
}

// Go `hasRootPrivilege`. The effective uid, not the real uid, is the
// authority that determines whether this process may start with all grant
// checks disabled.
fn has_root_privilege() -> bool {
    #[cfg(unix)]
    {
        rustix::process::geteuid().as_raw() == 0
    }
    #[cfg(not(unix))]
    {
        false
    }
}

fn validate_skip_grant_table(config: &Config, has_root: bool) -> Result<(), String> {
    if !config.security.skip_grant_table {
        return Ok(());
    }
    if tidb_config_diagnosticmode::enabled() {
        if config.socket.is_empty() || (!config.host.is_empty() && config.port != 0) {
            return Err("diagnostic mode with skip-grant-table requires a Unix socket and no MySQL TCP listener".into());
        }
        Ok(())
    } else if !has_root {
        Err("TiDB run with skip-grant-table need root privilege".into())
    } else {
        Ok(())
    }
}

impl Config {
    /// Go `Config.UpdateTempStoragePath`.
    pub fn update_temp_storage_path(&mut self) {
        let base =
            if std::path::Path::new(&self.temp_storage_path) == default_temp_storage_dir_name() {
                std::env::temp_dir()
            } else {
                std::path::PathBuf::from(&self.temp_storage_path)
            };
        self.temp_storage_path = encode_def_temp_storage_dir(
            &base,
            &self.host,
            &self.status.status_host,
            self.port,
            self.status.status_port,
        )
        .to_string_lossy()
        .into_owned();
    }

    /// Go `Config.AdjustStarterConfig`.
    pub fn adjust_starter_config(&mut self, is_starter: bool) -> Result<(), String> {
        if !is_starter {
            return Ok(());
        }
        self.adjust_security_config()
    }

    fn adjust_security_config(&mut self) -> Result<(), String> {
        fn value(name: &str) -> String {
            std::env::var(name).unwrap_or_default()
        }

        let cluster_ca = value(ENV_CLUSTER_CA);
        let cluster_cert = value(ENV_CLUSTER_CERT);
        let cluster_key = value(ENV_CLUSTER_KEY);
        let cluster_ca_overridden = !cluster_ca.is_empty();
        let cluster_cert_overridden = !cluster_cert.is_empty();
        let cluster_key_overridden = !cluster_key.is_empty();
        if cluster_ca_overridden {
            self.security.cluster_ssl_ca = cluster_ca;
        }
        if cluster_cert_overridden {
            self.security.cluster_ssl_cert = cluster_cert;
        }
        if cluster_key_overridden {
            self.security.cluster_ssl_key = cluster_key;
        }
        if cluster_ca_overridden || cluster_cert_overridden || cluster_key_overridden {
            if cluster_cert_overridden != cluster_key_overridden {
                return Err("CLUSTER_CERT and CLUSTER_KEY must be set together".into());
            }
            if !self.security.cluster_ssl_ca.is_empty()
                && (self.security.cluster_ssl_cert.is_empty()
                    || self.security.cluster_ssl_key.is_empty())
            {
                return Err(
                    "both CLUSTER_CERT and CLUSTER_KEY must be set when CLUSTER_CA is set".into(),
                );
            }
        }

        let sql_ca = value(ENV_SQL_CA);
        let sql_cert = value(ENV_SQL_CERT);
        let sql_key = value(ENV_SQL_KEY);
        let sql_ca_overridden = !sql_ca.is_empty();
        let sql_cert_overridden = !sql_cert.is_empty();
        let sql_key_overridden = !sql_key.is_empty();
        if sql_ca_overridden {
            self.security.ssl_ca = sql_ca;
        }
        if sql_cert_overridden {
            self.security.ssl_cert = sql_cert;
        }
        if sql_key_overridden {
            self.security.ssl_key = sql_key;
        }
        if sql_ca_overridden || sql_cert_overridden || sql_key_overridden {
            if sql_cert_overridden != sql_key_overridden {
                return Err("SQL_CERT and SQL_KEY must be set together".into());
            }
            if !self.security.ssl_ca.is_empty()
                && (self.security.ssl_cert.is_empty() || self.security.ssl_key.is_empty())
            {
                return Err("both SQL_CERT and SQL_KEY must be set when SQL_CA is set".into());
            }
        }
        Ok(())
    }

    /// Go `Config.ResolveKeyspaceObservability`.
    pub fn resolve_keyspace_observability(
        &mut self,
        values: &std::collections::HashMap<String, String>,
    ) -> Result<(), String> {
        self.keyspace_observability_values = self.keyspace_observability.resolve(values)?;
        Ok(())
    }

    /// Go `Config.GetKeyspaceObservabilityMetricLabels`.
    pub fn get_keyspace_observability_metric_labels(
        &self,
    ) -> &std::collections::HashMap<String, String> {
        &self.keyspace_observability_values.metric_labels
    }

    /// Go `Config.GetKeyspaceObservabilitySlowLogFields`.
    pub fn get_keyspace_observability_slow_log_fields(&self) -> &[KeyspaceObservabilityLogField] {
        &self.keyspace_observability_values.slow_log_fields
    }

    /// Go `Config.GetKeyspaceObservabilityStmtLogFields`.
    pub fn get_keyspace_observability_stmt_log_fields(
        &self,
    ) -> &std::collections::HashMap<String, String> {
        &self.keyspace_observability_values.stmt_log_fields
    }

    /// Go `Config.GetTiKVConfig`.
    pub fn get_tikv_config(&self) -> tikvcfg::Config {
        let zone_label = self.labels.get("zone").cloned().unwrap_or_default();
        let mut config = tikvcfg::Config::default();
        config.committer_concurrency =
            tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst).max(0) as usize;
        config.max_txn_ttl = self.performance.max_txn_ttl;
        config.tikv_client = self.tikv_client.clone();
        config.security = self.security.cluster_security();
        config.pd_client = self.pd_client;
        config.pessimistic_txn.max_retry_count = self.pessimistic_txn.max_retry_count as u64;
        config.txn_local_latches = self.txn_local_latches;
        config.stores_refresh_interval = self.stores_refresh_interval;
        config.open_tracing_enable = self.open_tracing.enable;
        config.path.clone_from(&self.path);
        config.enable_forwarding = self.enable_forwarding;
        config.txn_scope.clone_from(&zone_label);
        config.zone_label = zone_label;
        config.enable_async_batch_get = self.performance.enable_async_batch_get;
        config
    }

    /// Go's server start parses `store-liveness-timeout`, and accepts zero
    /// but no negative.
    pub fn store_liveness_timeout(&self) -> Result<std::time::Duration, String> {
        let text = &self.tikv_client.store_liveness_timeout;
        tidb_config_configtypes::parse_duration(text)
            .ok()
            .and_then(|nanos| u64::try_from(nanos).ok())
            .map(std::time::Duration::from_nanos)
            .ok_or_else(|| format!("invalid duration value for store-liveness-timeout: {text}"))
    }

    /// Go `Config.Valid`.
    pub fn valid(&mut self) -> Result<(), String> {
        match self.ru_v2.report_mode.as_str() {
            super::sections::RU_REPORT_MODE_RESULT | super::sections::RU_REPORT_MODE_FULL => {}
            mode => {
                return Err(format!(
                    "invalid ru-v2.report-mode {}, expected result or full",
                    tidb_go_strconv::quote_bytes(mode.as_bytes())
                ))
            }
        }
        self.ru_v2.ru_formula.compile()?;
        tidb_naming::check_keyspace_name(&self.keyspace_name)
            .map_err(|error| format!("invalid keyspace name: {error}"))?;
        self.ru_v2.stmt_weights.validate().map_err(|error| format!("ru-v2.stmt-weights.{error}"))?;
        self.ru_v2.ddl_weights.validate().map_err(|error| format!("ru-v2.ddl-weights.{error}"))?;
        if self.log.enable_error_stack == self.log.disable_error_stack
            && self.log.enable_error_stack != crate::config_tree::NB_UNSET
        {
            self.log.disable_error_stack = crate::config_tree::NB_UNSET;
        }
        if self.log.enable_timestamp == self.log.disable_timestamp
            && self.log.enable_timestamp != crate::config_tree::NB_UNSET
        {
            self.log.disable_timestamp = crate::config_tree::NB_UNSET;
        }

        validate_skip_grant_table(self, has_root_privilege())?;
        if !self.error_message_extensions.is_empty() && self.deploy_mode != Mode::Starter {
            return Err(
                "error-msg-extension can only be configured when deploy-mode is starter".into(),
            );
        }
        prepare_error_message_extensions(&self.error_message_extensions, false)?;
        if !self.store.valid() {
            return Err(format!(
                "invalid store={}, valid storages={:?}",
                self.store,
                crate::store::store_type_list()
            ));
        }
        if !self.deploy_mode.valid() {
            return Err(format!("invalid deploy-mode={}", self.deploy_mode));
        }
        if !tidb_config_kerneltype::is_next_gen() && self.deploy_mode != Mode::Premium {
            return Err("deploy-mode can only be configured for nextgen TiDB".into());
        }
        if self.maintenance_mode && !tidb_config_kerneltype::is_next_gen() {
            return Err("maintenance-mode can only be configured for nextgen TiDB".into());
        }
        if self.standby.standby_mode && self.keyspace_activate_mode {
            return Err("can't set standby and keyspace-activate mode at the same time".into());
        }
        if self.keyspace_activate_mode && self.deploy_mode != Mode::Starter {
            return Err("keyspace-activate can only be configured for starter deploy mode".into());
        }
        if self.starter_params.enable_manager_notifier && self.deploy_mode != Mode::Starter {
            return Err(
                "starter-params.enable-manager-notifier can only be configured for starter deploy mode"
                    .into(),
            );
        }
        if !self.starter_params.bootstrap_file.is_empty() && self.deploy_mode != Mode::Starter {
            return Err(
                "starter-params.bootstrap-file can only be configured for starter deploy mode".into(),
            );
        }
        if self.starter_params.max_import_data_size.0 > 0 && self.deploy_mode != Mode::Starter {
            return Err(
                "starter-params.max-import-data-size can only be configured for starter deploy mode"
                    .into(),
            );
        }
        if self.hosted_embedding.configured() && self.deploy_mode != Mode::Starter {
            return Err("hosted-embedding can only be configured for starter deploy mode".into());
        }
        if !self.keyspace_observability.fields.is_empty() && self.deploy_mode != Mode::Starter {
            return Err(
                "keyspace-observability.fields can only be configured when deploy-mode is starter"
                    .into(),
            );
        }
        if self.dxf_resource_limit < MIN_DXF_RESOURCE_LIMIT
            || self.dxf_resource_limit > MAX_DXF_RESOURCE_LIMIT
        {
            return Err(format!(
                "dxf-resource-limit should be between {MIN_DXF_RESOURCE_LIMIT} and {MAX_DXF_RESOURCE_LIMIT}"
            ));
        }
        if self.dxf_resource_limit != DEF_DXF_RESOURCE_LIMIT
            && self.deploy_mode != Mode::PremiumReserved
        {
            return Err(
                "dxf-resource-limit can only be configured when deploy-mode is premium_reserved"
                    .into(),
            );
        }
        if self.deploy_mode == Mode::Starter && !valid_max_allowed_packet(self.max_allowed_packet) {
            return Err(
                "max-allowed-packet should be [1024, 1073741824] and a multiple of 1024".into(),
            );
        }
        self.keyspace_observability.valid()?;
        if self.store.0 == crate::store::STORE_TYPE_MOCKTIKV
            && !self.instance.tidb_enable_ddl.load()
        {
            return Err("can't disable DDL on mocktikv".into());
        }
        if self.max_index_length < DEF_MAX_INDEX_LENGTH
            || self.max_index_length > DEF_MAX_OF_MAX_INDEX_LENGTH
        {
            return Err(format!(
                "max-index-length should be [{DEF_MAX_INDEX_LENGTH}, {DEF_MAX_OF_MAX_INDEX_LENGTH}]"
            ));
        }
        if self.index_limit < DEF_INDEX_LIMIT || self.index_limit > DEF_MAX_OF_INDEX_LIMIT {
            return Err(format!(
                "index-limit should be [{DEF_INDEX_LIMIT}, {DEF_MAX_OF_INDEX_LIMIT}]"
            ));
        }
        if self.graceful_close_connections_timeout < 0 {
            return Err("graceful-close-connections-timeout should not be negative".into());
        }
        if self.log.file.max_size > MAX_LOG_FILE_SIZE {
            return Err(format!(
                "invalid max log file size={} which is larger than max={MAX_LOG_FILE_SIZE}",
                self.log.file.max_size
            ));
        }
        match self.log.timeout_action.to_lowercase().as_str() {
            "" | tidb_log::config::LOG_TIMEOUT_ACTION_PANIC => {
                self.log.timeout_action = tidb_log::config::LOG_TIMEOUT_ACTION_PANIC.to_owned();
            }
            tidb_log::config::LOG_TIMEOUT_ACTION_DISCARD => {
                self.log.timeout_action = tidb_log::config::LOG_TIMEOUT_ACTION_DISCARD.to_owned();
            }
            _ => {
                return Err(format!(
                    "log.timeout-action should be one of [{}, {}]",
                    tidb_log::config::LOG_TIMEOUT_ACTION_PANIC,
                    tidb_log::config::LOG_TIMEOUT_ACTION_DISCARD
                ))
            }
        }
        if self.table_column_count_limit < DEF_TABLE_COLUMN_COUNT_LIMIT
            || self.table_column_count_limit > DEF_MAX_OF_TABLE_COLUMN_COUNT_LIMIT
        {
            return Err(format!(
                "table-column-limit should be [{DEF_TABLE_COLUMN_COUNT_LIMIT}, {DEF_MAX_OF_TABLE_COLUMN_COUNT_LIMIT}]"
            ));
        }
        if self.instance.plugin_audit_log_buffer_size < 0
            || self.instance.plugin_audit_log_buffer_size > MAX_PLUGIN_AUDIT_LOG_BUFFER_SIZE
        {
            return Err(format!(
                "plugin-audit-log-buffer-size should be [0, {MAX_PLUGIN_AUDIT_LOG_BUFFER_SIZE}]"
            ));
        }
        if self.instance.plugin_audit_log_flush_interval <= 0
            || self.instance.plugin_audit_log_flush_interval > MAX_PLUGIN_AUDIT_LOG_FLUSH_INTERVAL
        {
            return Err(format!(
                "plugin-audit-log-flush-interval should be [1, {MAX_PLUGIN_AUDIT_LOG_FLUSH_INTERVAL}]"
            ));
        }
        // txn-local-latches / pd-client / tikv-client / trx-summary.
        self.txn_local_latches.valid()?;
        self.pd_client.valid()?;
        self.tikv_client.valid()?;
        self.store_liveness_timeout()?;
        self.trx_summary.valid()?;
        if self.deploy_mode != Mode::Starter {
            if self.external_workload.is_configured() {
                return Err(
                    "external-workload can only be configured when deploy-mode is starter".into(),
                );
            }
        } else {
            self.external_workload.valid()?;
        }
        if self.performance.txn_total_size_limit > 1 << 40 {
            return Err(format!(
                "txn-total-size-limit should be less than {}",
                1u64 << 40
            ));
        }
        if self.instance.memory_usage_alarm_ratio > 1.0
            || self.instance.memory_usage_alarm_ratio < 0.0
        {
            return Err(
                "tidb_memory_usage_alarm_ratio in [Instance] must be greater than or equal to 0 and less than or equal to 1"
                    .into(),
            );
        }
        if self.isolation_read.engines.is_empty() {
            return Err(
                "the number of [isolation-read]engines for isolation read should be at least 1"
                    .into(),
            );
        }
        for engine in &self.isolation_read.engines {
            if engine != "tidb" && engine != "tikv" && engine != "tiflash" {
                return Err(format!(
                    "type of [isolation-read]engines can't be {engine} should be one of tidb or tikv or tiflash"
                ));
            }
        }
        // Security: spilled-file encryption method (lowercased).
        self.security.spilled_file_encryption_method =
            go_to_lower(&self.security.spilled_file_encryption_method);
        let method = &self.security.spilled_file_encryption_method;
        if method != SPILLED_FILE_ENCRYPTION_METHOD_PLAINTEXT
            && method != SPILLED_FILE_ENCRYPTION_METHOD_AES128_CTR
        {
            return Err(format!(
                "unsupported [security]spilled-file-encryption-method {method}, TiDB only supports [{SPILLED_FILE_ENCRYPTION_METHOD_PLAINTEXT}, {SPILLED_FILE_ENCRYPTION_METHOD_AES128_CTR}]"
            ));
        }
        if self.performance.stats_load_concurrency < DEF_STATS_LOAD_CONCURRENCY_LIMIT
            || self.performance.stats_load_concurrency > DEF_MAX_OF_STATS_LOAD_CONCURRENCY_LIMIT
        {
            return Err(format!(
                "stats-load-concurrency should be [{DEF_STATS_LOAD_CONCURRENCY_LIMIT}, {DEF_MAX_OF_STATS_LOAD_CONCURRENCY_LIMIT}]"
            ));
        }
        if self.performance.stats_load_queue_size < DEF_STATS_LOAD_QUEUE_SIZE_LIMIT
            || self.performance.stats_load_queue_size > DEF_MAX_OF_STATS_LOAD_QUEUE_SIZE_LIMIT
        {
            return Err(format!(
                "stats-load-queue-size should be [{DEF_STATS_LOAD_QUEUE_SIZE_LIMIT}, {DEF_MAX_OF_STATS_LOAD_QUEUE_SIZE_LIMIT}]"
            ));
        }
        if self.disaggregated_tiflash && self.use_auto_scaler {
            if !is_valid_auto_scaler_config(&self.tiflash_compute_auto_scaler_type) {
                return Err("invalid AutoScaler type".into());
            }
            if self.tiflash_compute_auto_scaler_addr.is_empty() {
                return Err(
                    "autoscaler-addr cannot be empty when disaggregated-tiflash mode is true"
                        .into(),
                );
            }
        }
        if !self.cse.valid() {
            return Err(format!(
                "invalid columnar-store-type={}, valid types=[\"tiflash\", \"columnar\", \"both\"]",
                self.cse.columnar_store_type
            ));
        }
        // Log level parse (Go's final check).
        tidb_log::Level::parse(&self.log.level)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) static GLOBAL_CONFIG_TEST_LOCK: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());

    #[test]
    fn skip_grant_table_validation_has_both_effective_uid_outcomes() {
        let mut config = Config::default();
        assert_eq!(validate_skip_grant_table(&config, false), Ok(()));
        config.security.skip_grant_table = true;
        assert_eq!(validate_skip_grant_table(&config, true), Ok(()));
        assert_eq!(
            validate_skip_grant_table(&config, false),
            Err("TiDB run with skip-grant-table need root privilege".to_owned())
        );
    }

    /// Go `TestDiagnosticSkipGrantTableConfig`.
    #[test]
    fn test_diagnostic_skip_grant_table_config() {
        const REFUSED: &str = "requires a Unix socket and no MySQL TCP listener";
        for (name, diagnostic, skip_grant, host, port, socket, want_error) in [
            ("diagnostic socket only", true, true, "127.0.0.1", 0, "/tmp/tidb.sock", ""),
            ("diagnostic empty host", true, true, "", 4000, "/tmp/tidb.sock", ""),
            ("diagnostic TCP", true, true, "127.0.0.1", 4000, "/tmp/tidb.sock", REFUSED),
            ("diagnostic no socket", true, true, "127.0.0.1", 0, "", REFUSED),
            ("diagnostic grants enabled", true, false, "127.0.0.1", 4000, "", ""),
            ("normal mode", false, true, "127.0.0.1", 4000, "", ""),
        ] {
            let _mode = tidb_config_diagnosticmode::set_for_test(diagnostic);
            let mut config = Config { host: host.into(), port, socket: socket.into(), ..Default::default() };
            config.security.skip_grant_table = skip_grant;
            let want_error = if !diagnostic && skip_grant && !has_root_privilege() {
                "skip-grant-table need root privilege"
            } else {
                want_error
            };
            match config.valid() {
                Ok(()) => assert!(want_error.is_empty(), "{name}"),
                Err(error) => assert!(!want_error.is_empty() && error.contains(want_error), "{name}: {error}"),
            }
        }
    }

    // Go TestEncodeDefTempStorageDir.
    #[test]
    fn test_encode_def_temp_storage_dir() {
        let temp_dir = std::env::temp_dir();
        let prefix = temp_dir.join(format!("{}_tidb", rustix::process::getuid().as_raw()));
        for (host, status_host, port, status_port, encoded) in [
            (
                "0.0.0.0",
                "0.0.0.0",
                4000,
                10080,
                "MC4wLjAuMDo0MDAwLzAuMC4wLjA6MTAwODA=",
            ),
            (
                "127.0.0.1",
                "127.16.5.1",
                4000,
                10080,
                "MTI3LjAuMC4xOjQwMDAvMTI3LjE2LjUuMToxMDA4MA==",
            ),
            (
                "127.0.0.1",
                "127.16.5.1",
                4000,
                15532,
                "MTI3LjAuMC4xOjQwMDAvMTI3LjE2LjUuMToxNTUzMg==",
            ),
        ] {
            assert_eq!(
                encode_def_temp_storage_dir(&temp_dir, host, status_host, port, status_port,),
                prefix.join(encoded).join("tmp-storage")
            );
        }

        let config = new_config();
        assert_eq!(
            std::path::Path::new(&config.temp_storage_path),
            encode_def_temp_storage_dir(
                &temp_dir,
                &config.host,
                &config.status.status_host,
                config.port,
                config.status.status_port,
            )
        );
    }

    // Go TestCloneConf.
    #[test]
    fn test_clone_conf() {
        let mut first = new_config();
        let second = crate::config_tree::helpers::clone_conf(&first).unwrap();
        assert_eq!(first, second);

        first.host = "example.invalid".to_owned();
        first.port = 2333;
        first.instance.enable_slow_log = AtomicBool::new(!first.instance.enable_slow_log.load());
        first.repair_table_list.push("test.t".to_owned());

        assert_ne!(first.host, second.host);
        assert_ne!(first.port, second.port);
        assert_ne!(
            first.instance.enable_slow_log,
            second.instance.enable_slow_log
        );
        assert_ne!(first.repair_table_list, second.repair_table_list);
    }

    /// A publication before the process's first read, then reads and an
    /// update: the published configuration is read without the writers'
    /// lock (a first read under a writer once deadlocked here).
    #[test]
    fn a_first_publication_precedes_any_read() {
        let (done_tx, done) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut config = new_config();
            config.keyspace_name = "published_first".to_owned();
            store_global_config(config);
            update_global(|config| config.lease = "7s".to_owned());
            done_tx.send((get_global_config().keyspace_name.clone(), with_global_config(|config| config.lease.clone()))).unwrap();
        });
        let (keyspace, lease) = done.recv_timeout(std::time::Duration::from_secs(10)).expect("publication finishes");
        assert_eq!((keyspace.as_str(), lease.as_str()), ("published_first", "7s"));
        store_global_config(new_config());
    }

    // Go TestGetGlobalKeyspaceName.
    #[test]
    fn test_get_global_keyspace_name() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let config = new_config();
        assert!(config.keyspace_name.is_empty());

        update_global(|config| config.keyspace_name = "test".to_owned());
        assert_eq!(get_global_keyspace_name(), "test");

        update_global(|config| config.keyspace_name.clear());
    }

    // Go TestGetGlobalTiKVWorkerURL.
    #[test]
    fn test_get_global_tikv_worker_url() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let config = new_config();
        assert!(config.tikv_worker_url.is_empty());

        update_global(|config| config.tikv_worker_url = "tikv-worker-0:10080".to_owned());
        assert_eq!(get_global_config().tikv_worker_url, "tikv-worker-0:10080");

        update_global(|config| config.tikv_worker_url.clear());
    }

    // Go TestAutoScalerConfig.
    #[test]
    fn test_auto_scaler_config() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let config = new_config();
        assert!(!config.use_auto_scaler);
        assert!(!get_global_config().use_auto_scaler);

        update_global(|config| config.use_auto_scaler = true);
        assert!(get_global_config().use_auto_scaler);

        update_global(|config| config.use_auto_scaler = false);
    }

    // Go TestModifyThroughLDFlags.
    #[test]
    fn test_modify_through_ld_flags() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let original_check_table_before_drop = check_table_before_drop();
        let original_global_config = retain_global_config();

        for (edition, flag, enable_telemetry, expected_check_before_drop) in [
            ("Community", "None", false, false),
            ("Community", "1", false, true),
            ("Enterprise", "None", false, false),
            ("Enterprise", "1", false, true),
        ] {
            CHECK_TABLE_BEFORE_DROP.store(false, Ordering::Relaxed);
            init_by_ld_flags(edition, flag);

            assert_eq!(get_global_config().keyspace_name,
                if tidb_intest::in_test() && tidb_config_kerneltype::is_next_gen() { "SYSTEM" } else { "" });
            assert!(new_config().keyspace_name.is_empty());

            assert_eq!(get_global_config().enable_telemetry, enable_telemetry);
            assert_eq!(new_config().enable_telemetry, enable_telemetry);
            assert_eq!(
                check_table_before_drop(),
                expected_check_before_drop,
                "edition={edition}, flag={flag}"
            );
        }

        CHECK_TABLE_BEFORE_DROP.store(original_check_table_before_drop, Ordering::Relaxed);
        store_global_config(original_global_config);
    }

    // Go TestKeyspaceObservability.
    #[test]
    fn test_keyspace_observability() {
        let content = r#"
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"
slow-log-field = "Keyspace_meta_slow_a"
stmt-log-field = "stmt_meta_a"
required = true

[[keyspace-observability.fields]]
source = "meta_b"
metric-label = "keyspace_meta_label_b"
slow-log-field = "Keyspace_meta_slow_b"
"#;
        let mut config: Config = toml::from_str(content).unwrap();
        config.keyspace_observability.valid().unwrap();
        config
            .resolve_keyspace_observability(&std::collections::HashMap::from([
                ("meta_a".to_owned(), "value_a".to_owned()),
                ("meta_b".to_owned(), "value_b".to_owned()),
            ]))
            .unwrap();
        assert_eq!(
            config.get_keyspace_observability_metric_labels(),
            &std::collections::HashMap::from([
                ("keyspace_meta_label_a".to_owned(), "value_a".to_owned()),
                ("keyspace_meta_label_b".to_owned(), "value_b".to_owned()),
            ])
        );
        assert_eq!(
            config.get_keyspace_observability_slow_log_fields(),
            [
                KeyspaceObservabilityLogField {
                    name: "Keyspace_meta_slow_a".to_owned(),
                    value: "value_a".to_owned(),
                },
                KeyspaceObservabilityLogField {
                    name: "Keyspace_meta_slow_b".to_owned(),
                    value: "value_b".to_owned(),
                },
            ]
        );
        assert_eq!(
            config.get_keyspace_observability_stmt_log_fields(),
            &std::collections::HashMap::from([("stmt_meta_a".to_owned(), "value_a".to_owned())])
        );

        assert!(config
            .resolve_keyspace_observability(&std::collections::HashMap::from([(
                "meta_b".to_owned(),
                "value_b".to_owned()
            )]))
            .unwrap_err()
            .contains("missing required keyspace metadata entry \"meta_a\""));
    }

    // Go TestKeyspaceObservabilityInvalid deploy-mode check.
    #[test]
    fn test_keyspace_observability_invalid_deploy_mode() {
        let mut config: Config = toml::from_str(
            r#"
[[keyspace-observability.fields]]
source = "meta_a"
metric-label = "keyspace_meta_label_a"
"#,
        )
        .unwrap();
        assert!(config.valid().unwrap_err().contains(
            "keyspace-observability.fields can only be configured when deploy-mode is starter"
        ));
    }

    // Go TestConfig's hosted-embedding cases.
    #[test]
    fn test_hosted_embedding_is_starter_only() {
        let hosted_embedding_err = "hosted-embedding can only be configured for starter deploy mode";
        let mut config = new_config();
        assert!(config
            .load_str("tidb.toml", "[hosted-embedding]")
            .unwrap_err()
            .to_string()
            .contains(hosted_embedding_err));

        let mut config = new_config();
        config.hosted_embedding.enabled = true;
        assert!(config.valid().unwrap_err().contains(hosted_embedding_err));

        let mut config = new_config();
        config.hosted_embedding.api_endpoint = "https://example.com/v1".to_owned();
        assert!(config.valid().unwrap_err().contains(hosted_embedding_err));

        if tidb_config_kerneltype::is_next_gen() {
            let mut config = new_config();
            config
                .load_str(
                    "tidb.toml",
                    "deploy-mode = \"starter\"\n[hosted-embedding]\nenabled = true\napi-endpoint = \"https://example.com/v1\"\napi-key-path = \"/tmp/embedding-api-key\"\n",
                )
                .unwrap();
            assert!(config.hosted_embedding.enabled);
            assert_eq!(config.hosted_embedding.api_endpoint, "https://example.com/v1");
            assert_eq!(config.hosted_embedding.api_key_path, "/tmp/embedding-api-key");
            config.valid().unwrap();
        }
        // Go's `json:",omitempty"` fields: the unset section marshals as `{}`.
        assert_eq!(serde_json::to_string(&HostedEmbedding::default()).unwrap(), "{}");
    }

    // Go TestConfig: starter-params.bootstrap-file (9fed09dc9d5).
    #[test]
    fn test_starter_bootstrap_file_config() {
        if tidb_config_kerneltype::is_next_gen() {
            let mut config = new_config();
            config
                .load_str(
                    "tidb.toml",
                    "deploy-mode = \"starter\"\n[starter-params]\nbootstrap-file = \"/etc/tidb/starter-bootstrap.json\"\n",
                )
                .unwrap();
            assert_eq!(config.starter_params.bootstrap_file, "/etc/tidb/starter-bootstrap.json");
            config.valid().unwrap();
        }

        let mut config = new_config();
        config.starter_params.bootstrap_file = "/etc/tidb/starter-bootstrap.json".into();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("starter-params.bootstrap-file can only be configured for starter deploy mode"));
        let mut config = new_config();
        config.load_str("tidb.toml", "[starter-params]\nbootstrap-file = \"\"\n").unwrap();
        let mut config = new_config();
        assert!(config
            .load_str("tidb.toml", "[starter-params]\nbootstrap-file = \"/etc/tidb/starter-bootstrap.json\"\n")
            .unwrap_err()
            .to_string()
            .contains("starter-params.bootstrap-file can only be configured for starter deploy mode"));
    }

    // Go TestConfig: Starter's default IMPORT INTO size limit (76eca21ea10);
    // an explicit zero stays unlimited.
    #[test]
    fn test_starter_max_import_data_size_default() {
        let mut config = new_config();
        config.load_str("tidb.toml", "").unwrap();
        assert_eq!(config.starter_params.max_import_data_size.0, 0);
        if tidb_config_kerneltype::is_next_gen() {
            let mut config = new_config();
            config.load_str("tidb.toml", "deploy-mode = \"starter\"\n").unwrap();
            assert_eq!(config.starter_params.max_import_data_size.0, 25 << 30);
            config.valid().unwrap();
            let mut config = new_config();
            config
                .load_str("tidb.toml", "deploy-mode = \"starter\"\n[starter-params]\nmax-import-data-size = \"0B\"\n")
                .unwrap();
            assert_eq!(config.starter_params.max_import_data_size.0, 0);
            config.valid().unwrap();
        }
    }

    // Go TestExternalWorkloadValid.
    #[test]
    fn test_external_workload_valid() {
        let mut config = new_config();
        config.valid().unwrap();

        config.external_workload.enable = true;
        assert!(config
            .valid()
            .unwrap_err()
            .contains("external-workload can only be configured when deploy-mode is starter"));

        let mut config = new_config();
        assert!(config
            .load_str("tidb.toml", "[external-workload]\nenable = false\n")
            .unwrap_err()
            .to_string()
            .contains("external-workload can only be configured when deploy-mode is starter"));

        if !tidb_config_kerneltype::is_next_gen() {
            return;
        }

        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config.external_workload.enable = true;
        assert!(config
            .valid()
            .unwrap_err()
            .contains("external-workload controller-addr must not be empty"));

        config.external_workload.controller_addr = "http://127.0.0.1:1234".to_owned();
        config.external_workload.tidb_pool.clear();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("external-workload tidb-pool must not be empty"));

        config.external_workload.tidb_pool = "pool-a".to_owned();
        config.external_workload.role.0 = "unknown".to_owned();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("invalid external-workload role \"unknown\""));

        config.external_workload.role.0 = " GCV2 ".to_owned();
        config.valid().unwrap();
        assert_eq!(
            config.external_workload.role.0,
            crate::external_workload::ROLE_GCV2_WORKER
        );
    }

    // The global-copy portion of Go TestErrorMessageExtensionConfig.
    #[test]
    fn error_message_extension_config_global_copy() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let original = retain_global_config();
        let mut config = new_config();
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: "^Access denied$".to_owned(),
            suffix: "see documentation".to_owned(),
            ..Default::default()
        }];
        store_global_config(config);

        let mut prepared = get_error_message_extensions();
        assert!(!prepared.is_empty());
        prepared[0].suffix.clear();
        assert!(!get_error_message_extensions()[0].suffix.is_empty());

        store_global_config(original);
    }

    // Go TestErrorMessageExtensionInvalidRegexp.
    #[test]
    fn test_error_message_extension_invalid_regexp() {
        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: "[".to_owned(),
            suffix: "invalid regexp".to_owned(),
            ..Default::default()
        }];
        assert!(config
            .valid()
            .unwrap_err()
            .contains("invalid error-msg-extension regexp"));

        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: " \t".to_owned(),
            suffix: "missing pattern".to_owned(),
            ..Default::default()
        }];
        assert!(config
            .valid()
            .unwrap_err()
            .contains("empty error-msg-extension pattern"));

        let mut config = new_config();
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: ".*".to_owned(),
            suffix: "not allowed".to_owned(),
            ..Default::default()
        }];
        assert!(config
            .valid()
            .unwrap_err()
            .contains("error-msg-extension can only be configured when deploy-mode is starter"));

        let mut config = new_config();
        assert!(config
            .load_str(
                "config.toml",
                "error-msg-extension = [\n  { pattern = \".*\", suffix = \"not allowed\" },\n]\n"
            )
            .unwrap_err()
            .to_string()
            .contains("error-msg-extension can only be configured when deploy-mode is starter"));

        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config
            .load_str(
                "config.toml",
                "error-msg-extension = [\n  { suffix = \"missing pattern\" },\n]\n",
            )
            .unwrap();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("empty error-msg-extension pattern"));

        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config
            .load_str(
                "config.toml",
                "error-msg-extension = [\n  { pattern = \"\", suffix = \"empty pattern\" },\n]\n",
            )
            .unwrap();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("empty error-msg-extension pattern"));
    }

    // Go TestKeyspaceActivateModeConfig (the source test runs under the
    // `nextgen` build tag).
    #[test]
    fn test_keyspace_activate_mode_config() {
        if !tidb_config_kerneltype::is_next_gen() {
            return;
        }
        let mut config = new_config();
        config.deploy_mode = Mode::Starter;
        config.keyspace_activate_mode = true;
        config.valid().unwrap();

        config.standby.standby_mode = true;
        assert!(config
            .valid()
            .unwrap_err()
            .contains("can't set standby and keyspace-activate mode at the same time"));

        config.standby.standby_mode = false;
        config.deploy_mode = Mode::Premium;
        assert!(config
            .valid()
            .unwrap_err()
            .contains("keyspace-activate can only be configured for starter deploy mode"));
    }

    // Go TestKeyspaceName.
    #[test]
    fn test_keyspace_name() {
        let mut config = new_config();
        config.keyspace_name = "#!".to_owned();
        assert!(config.valid().unwrap_err().contains("is invalid"));

        config.keyspace_name = "abc".to_owned();
        config.valid().unwrap();

        config.keyspace_name = "18446744073709551615".to_owned();
        config.valid().unwrap();

        config.keyspace_name = "a18446744073709551615".to_owned();
        assert!(config
            .valid()
            .unwrap_err()
            .contains("invalid keyspace name"));
    }

    #[test]
    fn test_get_tikv_config_uses_the_runtime_committer_concurrency() {
        struct Restore(i32);

        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_tikvutil::COMMITTER_CONCURRENCY
                    .store(self.0, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let _restore =
            Restore(tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst));
        tidb_tikvutil::COMMITTER_CONCURRENCY.store(512, std::sync::atomic::Ordering::SeqCst);

        let mut config = new_config();
        config.performance.committer_concurrency = 7;
        assert_eq!(config.get_tikv_config().committer_concurrency, 512);
    }

    // Go TestLogConfig.
    #[test]
    fn test_log_config() {
        use crate::config_tree::{NB_FALSE, NB_TRUE, NB_UNSET};

        for (
            text,
            expected_enable_error_stack,
            expected_disable_error_stack,
            expected_enable_timestamp,
            expected_disable_timestamp,
            resulting_disable_timestamp,
            resulting_disable_error_stack,
        ) in [
            (
                "[Log]\n", NB_UNSET, NB_UNSET, NB_UNSET, NB_UNSET, false, true,
            ),
            (
                "[Log]\nenable-timestamp = false\n",
                NB_UNSET,
                NB_UNSET,
                NB_FALSE,
                NB_UNSET,
                true,
                true,
            ),
            (
                "[Log]\nenable-timestamp = true\ndisable-timestamp = false\n",
                NB_UNSET,
                NB_UNSET,
                NB_TRUE,
                NB_FALSE,
                false,
                true,
            ),
            (
                "[Log]\nenable-timestamp = false\ndisable-timestamp = true\n",
                NB_UNSET,
                NB_UNSET,
                NB_FALSE,
                NB_TRUE,
                true,
                true,
            ),
            (
                "[Log]\nenable-timestamp = true\ndisable-timestamp = true\n",
                NB_UNSET,
                NB_UNSET,
                NB_TRUE,
                NB_UNSET,
                false,
                true,
            ),
            (
                "[Log]\nenable-error-stack = false\ndisable-error-stack = false\n",
                NB_FALSE,
                NB_UNSET,
                NB_UNSET,
                NB_UNSET,
                false,
                true,
            ),
        ] {
            let mut config = new_config();
            config.load_str("log_config.toml", text).unwrap();
            config.valid().unwrap();

            assert_eq!(config.log.enable_error_stack, expected_enable_error_stack);
            assert_eq!(config.log.disable_error_stack, expected_disable_error_stack);
            assert_eq!(config.log.enable_timestamp, expected_enable_timestamp);
            assert_eq!(config.log.disable_timestamp, expected_disable_timestamp);
            assert_eq!(
                config.log.get_disable_timestamp(),
                resulting_disable_timestamp
            );
            assert_eq!(
                config.log.get_disable_error_stack(),
                resulting_disable_error_stack
            );
        }
    }

    // Go TestMaxIndexLength.
    #[test]
    fn max_index_length() {
        let mut c = new_config();
        for (v, ok) in [
            (DEF_MAX_INDEX_LENGTH, true),
            (DEF_MAX_INDEX_LENGTH - 1, false),
            (DEF_MAX_OF_MAX_INDEX_LENGTH, true),
            (DEF_MAX_OF_MAX_INDEX_LENGTH + 1, false),
        ] {
            c.max_index_length = v;
            assert_eq!(c.valid().is_ok(), ok, "max_index_length={v}");
        }
    }

    // Go TestIndexLimit.
    #[test]
    fn index_limit() {
        let mut c = new_config();
        for (v, ok) in [
            (DEF_INDEX_LIMIT, true),
            (DEF_INDEX_LIMIT - 1, false),
            (DEF_MAX_OF_INDEX_LIMIT, true),
            (DEF_MAX_OF_INDEX_LIMIT + 1, false),
        ] {
            c.index_limit = v;
            assert_eq!(c.valid().is_ok(), ok, "index_limit={v}");
        }
    }

    // Go TestTableColumnCountLimit.
    #[test]
    fn table_column_count_limit() {
        let mut c = new_config();
        for (v, ok) in [
            (DEF_TABLE_COLUMN_COUNT_LIMIT, true),
            (DEF_TABLE_COLUMN_COUNT_LIMIT - 1, false),
            (DEF_MAX_OF_TABLE_COLUMN_COUNT_LIMIT, true),
            (DEF_MAX_OF_TABLE_COLUMN_COUNT_LIMIT + 1, false),
        ] {
            c.table_column_count_limit = v;
            assert_eq!(c.valid().is_ok(), ok, "col_limit={v}");
        }
    }

    // Go TestTxnTotalSizeLimitValid.
    #[test]
    fn txn_total_size_limit() {
        let mut c = new_config();
        for (v, ok) in [
            (4u64 << 10, true),
            (10 << 30, true),
            ((10 << 30) + 1, true),
            (1 << 40, true),
            ((1u64 << 40) + 1, false),
        ] {
            c.performance.txn_total_size_limit = v;
            assert_eq!(c.valid().is_ok(), ok, "txn_total={v}");
        }
    }

    // Go TestSecurityValid.
    #[test]
    fn security_valid() {
        let mut c = new_config();
        for (m, ok) in [
            ("", false),
            ("Plaintext", true),
            ("plaintext123", false),
            ("aes256-ctr", false),
            ("aes128-ctr", true),
        ] {
            c.security.spilled_file_encryption_method = m.into();
            assert_eq!(c.valid().is_ok(), ok, "method={m:?}");
            if ok {
                assert_eq!(
                    c.security.spilled_file_encryption_method,
                    go_to_lower(m),
                    "Go Valid lowercases the stored value"
                );
            }
        }
    }

    #[test]
    fn txn_local_latches_validation_is_part_of_config_valid() {
        let mut config = new_config();
        config.txn_local_latches.enabled = true;
        config.txn_local_latches.capacity = 0;
        assert_eq!(
            config.valid().unwrap_err(),
            "txn-local-latches.capacity can not be 0"
        );
    }

    #[test]
    fn update_temp_storage_path_matches_source() {
        let mut config = new_config();
        config.host = "127.0.0.1".into();
        config.status.status_host = "127.16.5.1".into();
        config.status.status_port = 15532;
        config.update_temp_storage_path();
        assert_eq!(
            std::path::Path::new(&config.temp_storage_path),
            std::env::temp_dir()
                .join(format!("{}_tidb", rustix::process::getuid().as_raw()))
                .join("MTI3LjAuMC4xOjQwMDAvMTI3LjE2LjUuMToxNTUzMg==")
                .join("tmp-storage")
        );

        config.temp_storage_path = "/configured/spill-root".into();
        config.update_temp_storage_path();
        assert!(config
            .temp_storage_path
            .starts_with("/configured/spill-root/"));
    }

    #[test]
    fn adjust_starter_config_matches_tls_environment_contract() {
        static ENV_LOCK: tidb_goruntime::sync::Mutex<()> = tidb_goruntime::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap();
        let names = [
            ENV_CLUSTER_CA,
            ENV_CLUSTER_CERT,
            ENV_CLUSTER_KEY,
            ENV_SQL_CA,
            ENV_SQL_CERT,
            ENV_SQL_KEY,
        ];
        let previous: Vec<Option<std::ffi::OsString>> =
            names.iter().map(std::env::var_os).collect();
        struct RestoreEnv<'a> {
            names: &'a [&'a str],
            previous: Vec<Option<std::ffi::OsString>>,
        }
        impl Drop for RestoreEnv<'_> {
            fn drop(&mut self) {
                for (name, previous) in self.names.iter().zip(&self.previous) {
                    if let Some(value) = previous {
                        std::env::set_var(name, value);
                    } else {
                        std::env::remove_var(name);
                    }
                }
            }
        }
        let _restore = RestoreEnv {
            names: &names,
            previous,
        };
        for name in names {
            std::env::remove_var(name);
        }

        let mut config = new_config();
        std::env::set_var(ENV_CLUSTER_CA, "/tmp/cluster-ca.pem");
        std::env::set_var(ENV_CLUSTER_CERT, "/tmp/cluster-cert.pem");
        std::env::set_var(ENV_CLUSTER_KEY, "/tmp/cluster-key.pem");
        std::env::set_var(ENV_SQL_CA, "/tmp/sql-ca.pem");
        std::env::set_var(ENV_SQL_CERT, "/tmp/sql-cert.pem");
        std::env::set_var(ENV_SQL_KEY, "/tmp/sql-key.pem");
        config.adjust_starter_config(true).unwrap();
        assert_eq!(config.security.cluster_ssl_ca, "/tmp/cluster-ca.pem");
        assert_eq!(config.security.cluster_ssl_cert, "/tmp/cluster-cert.pem");
        assert_eq!(config.security.cluster_ssl_key, "/tmp/cluster-key.pem");
        assert_eq!(config.security.ssl_ca, "/tmp/sql-ca.pem");
        assert_eq!(config.security.ssl_cert, "/tmp/sql-cert.pem");
        assert_eq!(config.security.ssl_key, "/tmp/sql-key.pem");

        std::env::remove_var(ENV_CLUSTER_KEY);
        assert_eq!(
            new_config().adjust_starter_config(true).unwrap_err(),
            "CLUSTER_CERT and CLUSTER_KEY must be set together"
        );
    }

    #[test]
    fn global_helpers_match_source() {
        let _guard = GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let restore = restore_func();
        let mut config = new_config();
        config.enable_table_lock = true;
        config.delay_clean_table_lock = 5;
        store_global_config(config);
        assert!(table_lock_enabled());
        assert_eq!(table_lock_delay_clean(), 5);
        assert_eq!(get_txn_scope_from_config(), tikv_client::oracle::GLOBAL_TXN_SCOPE);
        update_global(|config| {
            config.labels.insert("zone".into(), "dc-1".into());
        });
        assert_eq!(get_txn_scope_from_config(), "dc-1");

        assert_eq!(get_max_allowed_packet(), DEF_MAX_ALLOWED_PACKET);

        if tidb_config_kerneltype::is_next_gen() {
            let original_mode = tidb_config_deploymode::get();
            tidb_config_deploymode::set(Mode::Starter).unwrap();
            update_global(|config| config.max_allowed_packet = 1024);
            assert_eq!(get_max_allowed_packet(), 1024);
            update_global(|config| config.max_allowed_packet = 0);
            assert_eq!(get_max_allowed_packet(), DEF_MAX_ALLOWED_PACKET);
            tidb_config_deploymode::set(original_mode).unwrap();
        }

        restore();
    }

    // Go TestStatsLoadLimit.
    #[test]
    fn stats_load_limit() {
        let mut c = new_config();
        for (v, ok) in [
            (DEF_STATS_LOAD_CONCURRENCY_LIMIT, true),
            (DEF_STATS_LOAD_CONCURRENCY_LIMIT - 1, false),
            (DEF_MAX_OF_STATS_LOAD_CONCURRENCY_LIMIT, true),
            (DEF_MAX_OF_STATS_LOAD_CONCURRENCY_LIMIT + 1, false),
        ] {
            c.performance.stats_load_concurrency = v;
            assert_eq!(c.valid().is_ok(), ok, "concurrency={v}");
        }
        let mut c = new_config();
        for (v, ok) in [
            (DEF_STATS_LOAD_QUEUE_SIZE_LIMIT, true),
            (DEF_STATS_LOAD_QUEUE_SIZE_LIMIT - 1, false),
            (DEF_MAX_OF_STATS_LOAD_QUEUE_SIZE_LIMIT, true),
            (DEF_MAX_OF_STATS_LOAD_QUEUE_SIZE_LIMIT + 1, false),
        ] {
            c.performance.stats_load_queue_size = v;
            assert_eq!(c.valid().is_ok(), ok, "queue_size={v}");
        }
    }

    // Go TestPluginAuditLog.
    #[test]
    fn plugin_audit_log() {
        let mut c = new_config();
        for (v, ok) in [
            (-1, false),
            (MAX_PLUGIN_AUDIT_LOG_BUFFER_SIZE, true),
            (MAX_PLUGIN_AUDIT_LOG_BUFFER_SIZE + 1, false),
        ] {
            c.instance.plugin_audit_log_buffer_size = v;
            assert_eq!(c.valid().is_ok(), ok, "buffer={v}");
        }
        let mut c = new_config();
        for (v, ok) in [
            (-1, false),
            (MAX_PLUGIN_AUDIT_LOG_FLUSH_INTERVAL, true),
            (MAX_PLUGIN_AUDIT_LOG_FLUSH_INTERVAL + 1, false),
        ] {
            c.instance.plugin_audit_log_flush_interval = v;
            assert_eq!(c.valid().is_ok(), ok, "flush={v}");
        }
    }

    // The default config is valid, and TestTcpNoDelay's default.
    #[test]
    fn default_config_valid() {
        let mut c = new_config();
        c.valid().unwrap();
        assert!(c.performance.tcp_no_delay);
        assert_eq!(c.token_limit, 1000);
        assert_eq!(c.max_allowed_packet, DEF_MAX_ALLOWED_PACKET);
    }

    // Full-config TOML round-trip keeps defaults for unspecified keys.
    #[test]
    fn toml_partial_load() {
        let mut c: Config =
            toml::from_str("port = 5000\n[performance]\ncross-join = false\n").unwrap();
        assert_eq!(c.port, 5000);
        assert!(!c.performance.cross_join);
        assert_eq!(c.host, "0.0.0.0"); // default retained
        c.valid().unwrap();
    }
}

#[cfg(test)]
mod update_concurrency_tests {
    use super::*;
    #[test]
    fn runtime_settings_updates_preserve_unrelated_concurrent_changes() {
        let restore = restore_func();
        let barrier = tidb_goruntime::sync::Barrier::new(8);
        tidb_goruntime::thread::scope(|scope| {
            for index in 0..8 {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    update_global(|config| {
                        // Widen the old clone-before-lock lost-update window.
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(5));
                        config
                            .labels
                            .insert(format!("concurrent-setting-{index}"), index.to_string());
                    });
                });
            }
        });
        let config = get_global_config();
        restore();
        for index in 0..8 {
            assert_eq!(
                config.labels.get(&format!("concurrent-setting-{index}")),
                Some(&index.to_string())
            );
        }
    }

    #[test]
    fn tls_cached_global_config_observes_cross_thread_store_and_update() {
        let _guard = super::tests::GLOBAL_CONFIG_TEST_LOCK.lock().unwrap();
        let restore = restore_func();
        // Prime thread-local cache on current thread.
        let initial = get_global_config();
        let flipped_async = !initial.performance.enable_async_batch_get;
        std::thread::spawn(move || {
            update_global(|cfg| {
                cfg.performance.enable_async_batch_get = flipped_async;
                cfg.labels.insert("tls-vis-test".into(), "v1".into());
            });
        })
        .join()
        .unwrap();
        assert_eq!(get_global_config().labels.get("tls-vis-test").map(String::as_str), Some("v1"));
        assert_eq!(tikvcfg::with_global_config(|config| config.enable_async_batch_get), flipped_async);
        restore();
        assert_eq!(get_global_config().labels.get("tls-vis-test"), None);
    }
}

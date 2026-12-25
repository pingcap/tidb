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

//! Transcreation of the `github.com/tikv/client-go/v2/config` struct shapes
//! (config.go + client.go + security.go).
//!
//! These are the config-file-facing data types TiDB's `pkg/config.Config`
//! embeds (the `[tikv-client]`, `[pd-client]`, `[txn-local-latches]`,
//! `[security]` sections), carried here for TOML/JSON fidelity. The actual
//! TiKV client is `tikv/client-rust`; this module intentionally holds only
//! the data + `Valid()` validation + defaults, with no client, gRPC, or
//! TLS-opening logic (Go's `Security.ToTLSConfig` and the global-config
//! singleton belong to the client/runtime layers, not the config shapes).

use serde::{Deserialize, Serialize};
use tidb_hack::go_to_lower;
use tidb_hack::published::Published;

/// Default stores-refresh interval in seconds (Go `DefStoresRefreshInterval`).
pub const DEF_STORES_REFRESH_INTERVAL: u64 = 60;
/// Default gRPC initial window size, 128 MiB (Go `DefGrpcInitialWindowSize`).
pub const DEF_GRPC_INITIAL_WINDOW_SIZE: i32 = 1 << 27;
/// Default gRPC initial connection window size (Go
/// `DefGrpcInitialConnWindowSize`).
pub const DEF_GRPC_INITIAL_CONN_WINDOW_SIZE: i32 = 1 << 27;
/// Default max concurrency request limit (Go `DefMaxConcurrencyRequestLimit`).
pub const DEF_MAX_CONCURRENCY_REQUEST_LIMIT: i64 = i64::MAX;
/// Default store-liveness timeout (Go `DefStoreLivenessTimeout`).
pub const DEF_STORE_LIVENESS_TIMEOUT: &str = "1s";

/// Batch policy consistent with pre-v8.3.0 (Go `BatchPolicyBasic`).
pub const BATCH_POLICY_BASIC: &str = "basic";
/// Dynamic batching by request arrival intervals (Go `BatchPolicyStandard`).
pub const BATCH_POLICY_STANDARD: &str = "standard";
/// Always additionally batch (Go `BatchPolicyPositive`).
pub const BATCH_POLICY_POSITIVE: &str = "positive";
/// Custom internal batch options (Go `BatchPolicyCustom`).
pub const BATCH_POLICY_CUSTOM: &str = "custom";
/// Default batch policy (Go `DefBatchPolicy`).
pub const DEF_BATCH_POLICY: &str = BATCH_POLICY_STANDARD;

/// The global txn scope (Go `oracle.GlobalTxnScope`).
pub const GLOBAL_TXN_SCOPE: &str = "global";

/// Security section (Go `tikvcfg.Security`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Security {
    /// Cluster CA path.
    #[serde(rename = "cluster-ssl-ca")]
    pub cluster_ssl_ca: String,
    /// Cluster cert path.
    #[serde(rename = "cluster-ssl-cert")]
    pub cluster_ssl_cert: String,
    /// Cluster key path.
    #[serde(rename = "cluster-ssl-key")]
    pub cluster_ssl_key: String,
    /// Verified common names.
    #[serde(rename = "cluster-verify-cn")]
    pub cluster_verify_cn: Vec<String>,
}

impl Security {
    /// Go `NewSecurity`.
    pub fn new(
        ssl_ca: String,
        ssl_cert: String,
        ssl_key: String,
        verify_cn: Vec<String>,
    ) -> Security {
        Security {
            cluster_ssl_ca: ssl_ca,
            cluster_ssl_cert: ssl_cert,
            cluster_ssl_key: ssl_key,
            cluster_verify_cn: verify_cn,
        }
    }
}

/// PD client config (Go `PDClient`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PdClient {
    /// Max time PD client waits for the PD server, in seconds.
    #[serde(rename = "pd-server-timeout")]
    pub pd_server_timeout: u32,
}

impl Default for PdClient {
    fn default() -> Self {
        PdClient {
            pd_server_timeout: 3,
        }
    }
}

impl PdClient {
    /// Go `Valid`.
    pub fn valid(&self) -> Result<(), String> {
        if self.pd_server_timeout == 0 {
            return Err("pd-server-timeout can not be 0".into());
        }
        Ok(())
    }
}

/// Transaction-local latches (Go `TxnLocalLatches`; `toml:"-"` so both
/// fields are runtime-only, not config-file loaded).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct TxnLocalLatches {
    /// Whether local latches are enabled.
    pub enabled: bool,
    /// Latch capacity.
    pub capacity: u32,
}

impl TxnLocalLatches {
    /// Go `Valid`.
    pub fn valid(&self) -> Result<(), String> {
        if self.enabled && self.capacity == 0 {
            return Err("txn-local-latches.capacity can not be 0".into());
        }
        Ok(())
    }
}

/// Pessimistic transaction config (Go `tikvcfg.PessimisticTxn`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PessimisticTxn {
    /// Max retry count for a single statement.
    #[serde(rename = "max-retry-count")]
    pub max_retry_count: usize,
}

/// Async-commit config (Go `AsyncCommit`; durations are nanoseconds).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AsyncCommit {
    /// Use async commit only under this key count.
    #[serde(rename = "keys-limit")]
    pub keys_limit: u32,
    /// Use async commit only under this total key size.
    #[serde(rename = "total-key-size-limit")]
    pub total_key_size_limit: u64,
    /// Safe window for old-schema commit (nanoseconds).
    #[serde(rename = "safe-window")]
    pub safe_window: i64,
    /// Additional clock-drift allowance (nanoseconds).
    #[serde(rename = "allowed-clock-drift")]
    pub allowed_clock_drift: i64,
}

impl Default for AsyncCommit {
    fn default() -> Self {
        AsyncCommit {
            keys_limit: 256,
            total_key_size_limit: 4 * 1024,
            safe_window: 2 * 1_000_000_000,
            allowed_clock_drift: 500 * 1_000_000,
        }
    }
}

/// Coprocessor cache config (Go `CoprocessorCache`).
#[derive(Clone, Copy, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct CoprocessorCache {
    /// Cache capacity in MB; 0 disables the cache.
    #[serde(rename = "capacity-mb")]
    pub capacity_mb: f64,
    /// Only cache requests with few ranges (hidden from json).
    #[serde(rename = "admission-max-ranges")]
    pub admission_max_ranges: u64,
    /// Only cache small result sets (hidden from json).
    #[serde(rename = "admission-max-result-mb")]
    pub admission_max_result_mb: f64,
    /// Only cache requests taking notable time (hidden from json).
    #[serde(rename = "admission-min-process-ms")]
    pub admission_min_process_ms: u64,
}

impl Default for CoprocessorCache {
    fn default() -> Self {
        CoprocessorCache {
            capacity_mb: 1000.0,
            admission_max_ranges: 500,
            admission_max_result_mb: 10.0,
            admission_min_process_ms: 5,
        }
    }
}

/// RU v2 TiKV-side weights (Go `RUV2TiKVConfig`).
#[derive(Clone, Copy, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RuV2TiKVConfig {
    /// Scale factor from RU v2 floats to scaled integer values.
    #[serde(rename = "ru-scale")]
    pub ru_scale: f64,
    /// KV-engine cache-miss weight.
    #[serde(rename = "tikv-kv-engine-cache-miss")]
    pub tikv_kv_engine_cache_miss: f64,
    /// Resource-manager write-count weight.
    #[serde(rename = "resource-manager-write-cnt-tikv")]
    pub resource_manager_write_cnt_tikv: f64,
    /// Executor-inputs weight.
    #[serde(rename = "executor-inputs")]
    pub executor_inputs: f64,
    /// Coprocessor executor-iterations weight.
    #[serde(rename = "tikv-coprocessor-executor-iterations")]
    pub tikv_coprocessor_executor_iterations: f64,
    /// Coprocessor response-bytes weight.
    #[serde(rename = "tikv-coprocessor-response-bytes")]
    pub tikv_coprocessor_response_bytes: f64,
    /// Raftstore write-trigger write-batch weight.
    #[serde(rename = "tikv-raftstore-store-write-trigger-wb-bytes")]
    pub tikv_raftstore_store_write_trigger_wb: f64,
    /// Storage processed-keys (batch get) weight.
    #[serde(rename = "tikv-storage-processed-keys-batch-get")]
    pub tikv_storage_processed_keys_batch_get: f64,
    /// Storage processed-keys (get) weight.
    #[serde(rename = "tikv-storage-processed-keys-get")]
    pub tikv_storage_processed_keys_get: f64,
}

impl Default for RuV2TiKVConfig {
    fn default() -> Self {
        RuV2TiKVConfig {
            ru_scale: 2.10,
            tikv_kv_engine_cache_miss: 0.45975389,
            resource_manager_write_cnt_tikv: 0.09642181,
            executor_inputs: 0.00003150,
            tikv_coprocessor_executor_iterations: 0.05775369,
            tikv_coprocessor_response_bytes: 0.00000087,
            tikv_raftstore_store_write_trigger_wb: 0.00006100,
            tikv_storage_processed_keys_batch_get: 0.00266791,
            tikv_storage_processed_keys_get: 0.01416829,
        }
    }
}

/// TiKV client config (Go `TiKVClient`; durations are nanoseconds).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct TiKVClient {
    /// Max gRPC connections per tikv-server.
    #[serde(rename = "grpc-connection-count")]
    pub grpc_connection_count: u32,
    /// gRPC keepalive ping interval, seconds.
    #[serde(rename = "grpc-keepalive-time")]
    pub grpc_keep_alive_time: u32,
    /// gRPC keepalive timeout, seconds (float).
    #[serde(rename = "grpc-keepalive-timeout")]
    pub grpc_keep_alive_timeout: f64,
    /// gRPC channel compression: `none` or `gzip`.
    #[serde(rename = "grpc-compression-type")]
    pub grpc_compression_type: String,
    /// Share the gRPC buffer pool across TiKV clients.
    #[serde(rename = "grpc-shared-buffer-pool")]
    pub grpc_shared_buffer_pool: bool,
    /// Initial per-stream window size.
    #[serde(rename = "grpc-initial-window-size")]
    pub grpc_initial_window_size: i32,
    /// Initial per-connection window size.
    #[serde(rename = "grpc-initial-conn-window-size")]
    pub grpc_initial_conn_window_size: i32,
    /// Max time `commit` waits.
    #[serde(rename = "commit-timeout")]
    pub commit_timeout: String,
    /// Async-commit sub-config.
    #[serde(rename = "async-commit")]
    pub async_commit: AsyncCommit,
    /// Batch policy for requests.
    #[serde(rename = "batch-policy")]
    pub batch_policy: String,
    /// Max batch size for batch-commands.
    #[serde(rename = "max-batch-size")]
    pub max_batch_size: u32,
    /// TiKV-load threshold above which TiDB waits to avoid little batch.
    #[serde(rename = "overload-threshold")]
    pub overload_threshold: u32,
    /// Max wait time for batch (nanoseconds).
    #[serde(rename = "max-batch-wait-time")]
    pub max_batch_wait_time: i64,
    /// Max wait size for batch.
    #[serde(rename = "batch-wait-size")]
    pub batch_wait_size: u32,
    /// Chunk-format encoding for coprocessor requests.
    #[serde(rename = "enable-chunk-rpc")]
    pub enable_chunk_rpc: bool,
    /// Region reload interval on inactivity, seconds.
    #[serde(rename = "region-cache-ttl")]
    pub region_cache_ttl: u32,
    /// Per-store dispatch token limit.
    #[serde(rename = "store-limit")]
    pub store_limit: i64,
    /// Store liveness-check timeout.
    #[serde(rename = "store-liveness-timeout")]
    pub store_liveness_timeout: String,
    /// Coprocessor cache sub-config.
    #[serde(rename = "copr-cache")]
    pub copr_cache: CoprocessorCache,
    /// Single coprocessor-request timeout (nanoseconds).
    #[serde(rename = "copr-req-timeout")]
    pub copr_req_timeout: i64,
    /// Whether a txn updates its TTL based on size.
    #[serde(rename = "ttl-refreshed-txn-size")]
    pub ttl_refreshed_txn_size: i64,
    /// Resolve-lock-lite threshold.
    #[serde(rename = "resolve-lock-lite-threshold")]
    pub resolve_lock_lite_threshold: u64,
    /// Max in-flight requests to a tikv; 0 = auto.
    #[serde(rename = "max-concurrency-request-limit")]
    pub max_concurrency_request_limit: i64,
    /// Deprecated replica-selector-v2 toggle.
    #[serde(rename = "enable-replica-selector-v2")]
    pub enable_replica_selector_v2: bool,
    /// RU v2 TiKV-side weights.
    #[serde(rename = "ru-v2")]
    pub ru_v2: RuV2TiKVConfig,
    /// Address of the txn chunk writer for file-based txn.
    #[serde(rename = "txn-chunk-writer-addr")]
    pub txn_chunk_writer_addr: String,
    /// Concurrency of the requests to the txn chunk writer.
    #[serde(rename = "txn-chunk-writer-concurrency")]
    pub txn_chunk_writer_concurrency: u64,
    /// Max size of a txn chunk of file-based txn.
    #[serde(rename = "txn-chunk-max-size")]
    pub txn_chunk_max_size: u64,
    /// Min size of mutations to use file-based txn.
    #[serde(rename = "txn-file-min-mutation-size")]
    pub txn_file_min_mutation_size: u64,
    /// Resource-unit discount ratio of file-based txn; ignored outside (0, 1).
    #[serde(rename = "txn-file-ru-discount-ratio")]
    pub txn_file_ru_discount_ratio: f64,
    /// Request source types of internal requests that can use file-based txn.
    #[serde(rename = "txn-file-request-source-whitelist")]
    pub txn_file_request_source_whitelist: Vec<String>,
}

impl Default for TiKVClient {
    fn default() -> Self {
        TiKVClient {
            grpc_connection_count: 4,
            grpc_keep_alive_time: 10,
            grpc_keep_alive_timeout: 3.0,
            grpc_compression_type: "none".into(),
            grpc_shared_buffer_pool: false,
            grpc_initial_window_size: DEF_GRPC_INITIAL_WINDOW_SIZE,
            grpc_initial_conn_window_size: DEF_GRPC_INITIAL_CONN_WINDOW_SIZE,
            commit_timeout: "41s".into(),
            async_commit: AsyncCommit::default(),
            batch_policy: DEF_BATCH_POLICY.into(),
            max_batch_size: 128,
            overload_threshold: 200,
            max_batch_wait_time: 0,
            batch_wait_size: 8,
            enable_chunk_rpc: true,
            region_cache_ttl: 600,
            store_limit: 0,
            store_liveness_timeout: DEF_STORE_LIVENESS_TIMEOUT.into(),
            copr_cache: CoprocessorCache::default(),
            copr_req_timeout: 60 * 1_000_000_000,
            ttl_refreshed_txn_size: 32 * 1024 * 1024,
            resolve_lock_lite_threshold: 512,
            max_concurrency_request_limit: DEF_MAX_CONCURRENCY_REQUEST_LIMIT,
            enable_replica_selector_v2: true,
            ru_v2: RuV2TiKVConfig::default(),
            txn_chunk_writer_addr: String::new(),
            txn_chunk_writer_concurrency: 4,
            txn_chunk_max_size: 128 * 1024 * 1024,
            txn_file_min_mutation_size: 16 * 1024 * 1024,
            txn_file_ru_discount_ratio: 0.125,
            txn_file_request_source_whitelist: Vec::new(),
        }
    }
}

impl TiKVClient {
    /// Go server startup parses this duration and accepts zero, but not negatives.
    pub fn store_liveness_timeout_duration(&self) -> Result<std::time::Duration, String> {
        let invalid = || {
            format!(
                "invalid duration value for store-liveness-timeout: {}",
                self.store_liveness_timeout
            )
        };
        let nanos = tidb_config_configtypes::parse_duration(&self.store_liveness_timeout)
            .map_err(|_| invalid())?;
        let nanos = u64::try_from(nanos).map_err(|_| invalid())?;
        Ok(std::time::Duration::from_nanos(nanos))
    }

    /// Go `GetGrpcKeepAliveTimeout`: the timeout as nanoseconds.
    pub fn get_grpc_keep_alive_timeout(&self) -> i64 {
        (self.grpc_keep_alive_timeout * 1_000_000_000.0) as i64
    }

    /// Go `Valid`.
    pub fn valid(&self) -> Result<(), String> {
        if self.grpc_connection_count == 0 {
            return Err("grpc-connection-count should be greater than 0".into());
        }
        if self.grpc_compression_type != "none" && self.grpc_compression_type != "gzip" {
            return Err(format!(
                "grpc-compression-type should be none or gzip, but got {}",
                self.grpc_compression_type
            ));
        }
        if self.get_grpc_keep_alive_timeout() < 50 * 1_000_000 {
            return Err(format!(
                "grpc-keepalive-timeout should be at least 0.05, but got {:.6}",
                self.grpc_keep_alive_timeout
            ));
        }
        self.validate_txn_file_config()
    }

    /// Go `validateTxnFileConfig`.
    fn validate_txn_file_config(&self) -> Result<(), String> {
        if self.txn_chunk_writer_addr.is_empty() {
            // Skip validation when txn file is not enabled.
            return Ok(());
        }
        const MAX_INT: u64 = i64::MAX as u64;
        for (name, value, limits) in [
            (
                "txn-chunk-max-size",
                self.txn_chunk_max_size,
                &[MAX_INT, tikv_client::config::MAX_TXN_CHUNK_SIZE_IN_PARALLEL][..],
            ),
            ("txn-chunk-writer-concurrency", self.txn_chunk_writer_concurrency, &[MAX_INT]),
        ] {
            if value == 0 {
                return Err(format!("{name} should be greater than 0"));
            }
            if let Some(limit) = limits.iter().find(|limit| value > **limit) {
                return Err(format!("{name} should not exceed {limit}, but got {value}"));
            }
        }
        Ok(())
    }
}

/// The full client-go config (Go `tikvcfg.Config`). TiDB's `config.Config`
/// projects into this via `GetTiKVConfig`.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Committer concurrency.
    pub committer_concurrency: i64,
    /// Max txn TTL (ms).
    pub max_txn_ttl: u64,
    /// TiKV client config.
    pub tikv_client: TiKVClient,
    /// Security config.
    pub security: Security,
    /// PD client config.
    pub pd_client: PdClient,
    /// Pessimistic-txn config.
    pub pessimistic_txn: PessimisticTxn,
    /// Transaction-local latches (Go `toml:"-" json:"-"`: runtime-only).
    #[serde(skip)]
    pub txn_local_latches: TxnLocalLatches,
    /// Stores-refresh interval, seconds.
    pub stores_refresh_interval: u64,
    /// Whether OpenTracing is enabled.
    pub open_tracing_enable: bool,
    /// Store path.
    pub path: String,
    /// Whether request forwarding is enabled.
    pub enable_forwarding: bool,
    /// Transaction scope (zone label; deprecating).
    pub txn_scope: String,
    /// Whether async commit is enabled.
    pub enable_async_commit: bool,
    /// Whether 1PC is enabled.
    pub enable_1pc: bool,
    /// Regions-refresh interval, seconds (0 = disabled).
    pub regions_refresh_interval: u64,
    /// Whether to preload region info at client init.
    pub enable_preload: bool,
    /// Whether to use the async batch-get API.
    pub enable_async_batch_get: bool,
    /// The instance's zone label.
    pub zone_label: String,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            committer_concurrency: 128,
            max_txn_ttl: 60 * 60 * 1000,
            tikv_client: TiKVClient::default(),
            security: Security::default(),
            pd_client: PdClient::default(),
            pessimistic_txn: PessimisticTxn::default(),
            txn_local_latches: TxnLocalLatches::default(),
            stores_refresh_interval: DEF_STORES_REFRESH_INTERVAL,
            open_tracing_enable: false,
            path: String::new(),
            enable_forwarding: false,
            txn_scope: String::new(),
            enable_async_commit: false,
            enable_1pc: false,
            regions_refresh_interval: 0,
            enable_preload: false,
            enable_async_batch_get: false,
            zone_label: String::new(),
        }
    }
}

/// client-go's `globalConf`.
static CURRENT_CONFIG: std::sync::LazyLock<Published<Config>> = std::sync::LazyLock::new(Published::default);

/// Reads the TiKV global config in place.
pub fn with_global_config<R>(f: impl FnOnce(&Config) -> R) -> R {
    f(CURRENT_CONFIG.load())
}

/// Go client config `GetGlobalConfig`.
pub fn get_global_config() -> Config {
    with_global_config(Config::clone)
}

/// Read Go client config `EnableAsyncBatchGet` without copying the configuration.
pub fn async_batch_get_enabled() -> bool {
    CURRENT_CONFIG.load().enable_async_batch_get
}

/// Go client config `StoreGlobalConfig`: the client reads what is stored.
pub fn store_global_config(config: Config) {
    tikv_client::config::store_global_config(client_config(&config));
    CURRENT_CONFIG.store(config);
}

/// `config` as the client names it. Every field is taken apart here, so a
/// new setting cannot be left out; what TiDB has no setting for keeps the
/// client's default.
fn client_config(config: &Config) -> tikv_client::Config {
    use std::time::Duration;
    use tikv_client::config as client;

    let nanos = |value: i64| Duration::from_nanos(u64::try_from(value).unwrap_or(0));
    let Config {
        committer_concurrency,
        max_txn_ttl,
        tikv_client: TiKVClient {
            grpc_connection_count,
            grpc_keep_alive_time,
            grpc_keep_alive_timeout,
            grpc_compression_type,
            grpc_shared_buffer_pool,
            grpc_initial_window_size,
            grpc_initial_conn_window_size,
            commit_timeout,
            async_commit: AsyncCommit { keys_limit, total_key_size_limit, safe_window, allowed_clock_drift },
            batch_policy,
            max_batch_size,
            overload_threshold,
            max_batch_wait_time,
            batch_wait_size,
            enable_chunk_rpc,
            region_cache_ttl,
            store_limit,
            store_liveness_timeout,
            copr_cache: CoprocessorCache {
                capacity_mb,
                admission_max_ranges,
                admission_max_result_mb,
                admission_min_process_ms,
            },
            copr_req_timeout,
            ttl_refreshed_txn_size,
            resolve_lock_lite_threshold,
            max_concurrency_request_limit,
            enable_replica_selector_v2,
            ru_v2: RuV2TiKVConfig {
                ru_scale,
                tikv_kv_engine_cache_miss,
                resource_manager_write_cnt_tikv,
                executor_inputs,
                tikv_coprocessor_executor_iterations,
                tikv_coprocessor_response_bytes,
                tikv_raftstore_store_write_trigger_wb,
                tikv_storage_processed_keys_batch_get,
                tikv_storage_processed_keys_get,
            },
            txn_chunk_writer_addr,
            txn_chunk_writer_concurrency,
            txn_chunk_max_size,
            txn_file_min_mutation_size,
            txn_file_ru_discount_ratio,
            txn_file_request_source_whitelist,
        },
        security: Security { cluster_ssl_ca, cluster_ssl_cert, cluster_ssl_key, cluster_verify_cn },
        pd_client: PdClient { pd_server_timeout },
        pessimistic_txn: PessimisticTxn { max_retry_count },
        txn_local_latches: TxnLocalLatches { enabled, capacity },
        stores_refresh_interval,
        open_tracing_enable,
        path,
        enable_forwarding,
        txn_scope,
        enable_async_commit,
        enable_1pc,
        regions_refresh_interval,
        enable_preload,
        enable_async_batch_get,
        zone_label,
    } = config;
    let mut client_config = tikv_client::Config::default();
    client_config.committer_concurrency = usize::try_from(*committer_concurrency).unwrap_or(0);
    client_config.max_txn_ttl = *max_txn_ttl;
    client_config.tikv_client = client::TiKvClient {
        grpc_connection_count: u64::from(*grpc_connection_count),
        grpc_keep_alive_time: u64::from(*grpc_keep_alive_time),
        grpc_keep_alive_timeout: *grpc_keep_alive_timeout,
        grpc_compression_type: grpc_compression_type.clone(),
        grpc_shared_buffer_pool: *grpc_shared_buffer_pool,
        grpc_initial_window_size: *grpc_initial_window_size,
        grpc_initial_conn_window_size: *grpc_initial_conn_window_size,
        commit_timeout: commit_timeout.clone(),
        async_commit: client::AsyncCommit {
            keys_limit: u64::from(*keys_limit),
            total_key_size_limit: *total_key_size_limit,
            safe_window: nanos(*safe_window),
            allowed_clock_drift: nanos(*allowed_clock_drift),
        },
        batch_policy: batch_policy.clone(),
        max_batch_size: u64::from(*max_batch_size),
        overload_threshold: u64::from(*overload_threshold),
        max_batch_wait_time: nanos(*max_batch_wait_time),
        batch_wait_size: u64::from(*batch_wait_size),
        enable_chunk_rpc: *enable_chunk_rpc,
        region_cache_ttl: u64::from(*region_cache_ttl),
        store_limit: *store_limit,
        store_liveness_timeout: store_liveness_timeout.clone(),
        copr_cache: client::CoprocessorCache {
            capacity_mb: *capacity_mb,
            admission_max_ranges: *admission_max_ranges,
            admission_max_result_mb: *admission_max_result_mb,
            admission_min_process_ms: *admission_min_process_ms,
        },
        copr_req_timeout: nanos(*copr_req_timeout),
        ttl_refreshed_txn_size: *ttl_refreshed_txn_size,
        resolve_lock_lite_threshold: *resolve_lock_lite_threshold,
        max_concurrency_request_limit: *max_concurrency_request_limit,
        enable_replica_selector_v2: *enable_replica_selector_v2,
        ruv2: client::Ruv2TiKvConfig {
            ru_scale: *ru_scale,
            tikv_kv_engine_cache_miss: *tikv_kv_engine_cache_miss,
            resource_manager_write_cnt_tikv: *resource_manager_write_cnt_tikv,
            executor_inputs: *executor_inputs,
            tikv_coprocessor_executor_iterations: *tikv_coprocessor_executor_iterations,
            tikv_coprocessor_response_bytes: *tikv_coprocessor_response_bytes,
            tikv_raftstore_store_write_trigger_wb: *tikv_raftstore_store_write_trigger_wb,
            tikv_storage_processed_keys_batch_get: *tikv_storage_processed_keys_batch_get,
            tikv_storage_processed_keys_get: *tikv_storage_processed_keys_get,
        },
        txn_chunk_writer_addr: txn_chunk_writer_addr.clone(),
        txn_chunk_writer_concurrency: *txn_chunk_writer_concurrency,
        txn_chunk_max_size: *txn_chunk_max_size,
        txn_file_min_mutation_size: *txn_file_min_mutation_size,
        txn_file_ru_discount_ratio: *txn_file_ru_discount_ratio,
        txn_file_request_source_whitelist: txn_file_request_source_whitelist.clone(),
    };
    client_config.security = client::Security::new(
        cluster_ssl_ca.as_str(),
        cluster_ssl_cert.as_str(),
        cluster_ssl_key.as_str(),
        cluster_verify_cn.clone(),
    );
    client_config.pd_client = client::PdClient { pd_server_timeout: u64::from(*pd_server_timeout) };
    client_config.pessimistic_txn = client::PessimisticTxn { max_retry_count: *max_retry_count as u64 };
    client_config.txn_local_latches = client::TxnLocalLatches { enabled: *enabled, capacity: *capacity as usize };
    client_config.stores_refresh_interval = *stores_refresh_interval;
    client_config.open_tracing_enable = *open_tracing_enable;
    client_config.path.clone_from(path);
    client_config.enable_forwarding = *enable_forwarding;
    client_config.txn_scope.clone_from(txn_scope);
    client_config.enable_async_commit = *enable_async_commit;
    client_config.enable_1pc = *enable_1pc;
    client_config.regions_refresh_interval = *regions_refresh_interval;
    client_config.enable_preload = *enable_preload;
    client_config.enable_async_batch_get = *enable_async_batch_get;
    client_config.zone_label.clone_from(zone_label);
    client_config
}

/// Go client config `GetTxnScopeFromConfig` (without its test failpoint).
pub fn get_txn_scope_from_config() -> String {
    with_global_config(|cfg| txn_scope_or_global(&cfg.txn_scope))
}

/// Extracts the effective txn scope (Go `GetTxnScopeFromConfig`, without the
/// failpoint injection). Empty scope resolves to [`GLOBAL_TXN_SCOPE`].
pub fn txn_scope_or_global(txn_scope: &str) -> String {
    if !txn_scope.is_empty() {
        txn_scope.to_string()
    } else {
        GLOBAL_TXN_SCOPE.to_string()
    }
}

/// Parses a `tikv://` store path (Go `ParsePath`): returns etcd addresses,
/// the disable-GC flag, and the keyspace name.
pub fn parse_path(path: &str) -> Result<(Vec<String>, bool, String), String> {
    // Path: tikv://host1,host2?disableGC=false&keyspaceName=NAME
    let (scheme, rest) = path
        .split_once("://")
        .ok_or_else(|| format!("Uri scheme expected [tikv] but found [{path}]"))?;
    if go_to_lower(scheme) != "tikv" {
        return Err(format!("Uri scheme expected [tikv] but found [{scheme}]"));
    }
    let (host, query) = match rest.split_once('?') {
        Some((h, q)) => (h, q),
        None => (rest, ""),
    };
    let mut disable_gc = false;
    let mut keyspace_name = String::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "keyspaceName" => keyspace_name = v.to_string(),
            "disableGC" => match go_to_lower(v).as_str() {
                "true" => disable_gc = true,
                "false" | "" => {}
                _ => return Err("disableGC flag should be true/false".into()),
            },
            _ => {}
        }
    }
    let etcd_addrs = host.split(',').map(|s| s.to_string()).collect();
    Ok((etcd_addrs, disable_gc, keyspace_name))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go TestParsePath.
    #[test]
    fn test_parse_path() {
        let (addrs, disable_gc, ks) = parse_path("tikv://node1:2379,node2:2379").unwrap();
        assert_eq!(addrs, vec!["node1:2379", "node2:2379"]);
        assert!(!disable_gc);
        assert!(ks.is_empty());

        assert!(parse_path("tikv://node1:2379").is_ok());

        let (_addrs, disable_gc, ks) =
            parse_path("tikv://node1:2379?disableGC=true&keyspaceName=DEFAULT").unwrap();
        assert!(disable_gc);
        assert_eq!(ks, "DEFAULT");

        assert!(parse_path("http://node1:2379").is_err());
        assert!(parse_path("tikv://node1:2379?disableGC=bogus").is_err());
    }

    // Go TestTxnScopeValue (without failpoint injection).
    #[test]
    fn test_txn_scope() {
        assert_eq!(txn_scope_or_global("bj"), "bj");
        assert_eq!(txn_scope_or_global(""), "global");
        assert_eq!(txn_scope_or_global("global"), "global");
    }

    // Go TestValidateGRPCKeepAliveTimeout.
    #[test]
    fn test_validate_grpc_keepalive_timeout() {
        let mut cfg = TiKVClient::default();
        assert!(cfg.valid().is_ok());
        assert_eq!(cfg.get_grpc_keep_alive_timeout(), 3 * 1_000_000_000);
        cfg.grpc_keep_alive_timeout = 0.05;
        assert!(cfg.valid().is_ok());
        assert_eq!(cfg.get_grpc_keep_alive_timeout(), 50 * 1_000_000);
        cfg.grpc_keep_alive_timeout = 0.04;
        assert_eq!(
            cfg.valid().unwrap_err(),
            "grpc-keepalive-timeout should be at least 0.05, but got 0.040000"
        );
    }

    // The `[security]` cluster TLS keys deserialize from their TiDB config
    // names (`cluster-ssl-ca` / `cluster-ssl-cert` / `cluster-ssl-key` /
    // `cluster-verify-cn`), and an absent section stays plaintext.
    #[test]
    fn security_cluster_tls_keys_parse() {
        let security: Security = toml::from_str(
            r#"
cluster-ssl-ca = "/etc/tls/ca.pem"
cluster-ssl-cert = "/etc/tls/cert.pem"
cluster-ssl-key = "/etc/tls/key.pem"
cluster-verify-cn = ["tidb", "tikv"]
"#,
        )
        .unwrap();
        assert_eq!(security.cluster_ssl_ca, "/etc/tls/ca.pem");
        assert_eq!(security.cluster_ssl_cert, "/etc/tls/cert.pem");
        assert_eq!(security.cluster_ssl_key, "/etc/tls/key.pem");
        assert_eq!(security.cluster_verify_cn, ["tidb", "tikv"]);

        // No keys: the backward-compatible plaintext default.
        let empty: Security = toml::from_str("").unwrap();
        assert_eq!(empty, Security::default());
        assert!(empty.cluster_ssl_ca.is_empty());
    }

    #[test]
    fn defaults_and_valid() {
        let c = Config::default();
        assert_eq!(c.committer_concurrency, 128);
        assert_eq!(c.tikv_client.grpc_connection_count, 4);
        assert_eq!(c.pd_client.pd_server_timeout, 3);
        c.pd_client.valid().unwrap();
        c.tikv_client.valid().unwrap();
        c.txn_local_latches.valid().unwrap();

        assert_eq!(
            PdClient {
                pd_server_timeout: 0
            }
            .valid()
            .unwrap_err(),
            "pd-server-timeout can not be 0"
        );
        assert_eq!(
            TxnLocalLatches {
                enabled: true,
                capacity: 0
            }
            .valid()
            .unwrap_err(),
            "txn-local-latches.capacity can not be 0"
        );

        let bad = TiKVClient {
            grpc_compression_type: "snappy".into(),
            ..Default::default()
        };
        assert!(bad.valid().unwrap_err().contains("should be none or gzip"));
    }
}

#[cfg(test)]
mod tls_tikv_config_tests {
    use super::*;

    #[test]
    fn tls_tikv_config_reentrant_and_cross_thread() {
        let orig = get_global_config();
        let initial = with_global_config(|outer| {
            let inner = with_global_config(|inner| inner.tikv_client.max_batch_size);
            assert_eq!(outer.tikv_client.max_batch_size, inner);
            inner
        });
        let mut updated = orig.clone();
        updated.tikv_client.max_batch_size = initial.wrapping_add(13);
        let expected = updated.tikv_client.max_batch_size;
        std::thread::spawn(move || {
            store_global_config(updated);
        })
        .join()
        .unwrap();
        assert_eq!(with_global_config(|c| c.tikv_client.max_batch_size), expected);
        assert_eq!(get_global_config().tikv_client.max_batch_size, expected);
        store_global_config(orig);
    }

    /// Go has one `tikvcfg.Config`: the defaults TiDB names are the client's,
    /// and what TiDB stores is what the client reads.
    /// client-go `TestTxnFileConfigValidation`'s rules, and the client
    /// configuration of a file that enables file-based transactions.
    #[test]
    fn the_txn_file_settings_load_validate_and_reach_the_client() {
        let load = |text: &str| toml::from_str::<TiKVClient>(text).unwrap();
        let enabled = load(
            "txn-chunk-writer-addr = \"127.0.0.1:1\"\ntxn-chunk-writer-concurrency = 7\ntxn-chunk-max-size = 1024\n\
             txn-file-min-mutation-size = 9\ntxn-file-ru-discount-ratio = 0.5\n\
             txn-file-request-source-whitelist = [\"ddl\"]\n",
        );
        assert_eq!(enabled.valid(), Ok(()));
        let client = client_config(&Config { tikv_client: enabled.clone(), ..Config::default() }).tikv_client;
        assert_eq!(client.txn_chunk_writer_addr, "127.0.0.1:1");
        assert_eq!((client.txn_chunk_writer_concurrency, client.txn_chunk_max_size), (7, 1024));
        assert_eq!((client.txn_file_min_mutation_size, client.txn_file_ru_discount_ratio), (9, 0.5));
        assert_eq!(client.txn_file_request_source_whitelist, ["ddl"]);
        // Without an address nothing is checked.
        assert_eq!(load("txn-chunk-max-size = 0").valid(), Ok(()));
        let refused = |change: fn(&mut TiKVClient)| {
            let mut config = enabled.clone();
            change(&mut config);
            config.valid().unwrap_err()
        };
        assert_eq!(refused(|config| config.txn_chunk_max_size = 0), "txn-chunk-max-size should be greater than 0");
        assert_eq!(
            refused(|config| config.txn_chunk_max_size = u64::MAX),
            "txn-chunk-max-size should not exceed 9223372036854775807, but got 18446744073709551615"
        );
        assert_eq!(
            refused(|config| config.txn_chunk_max_size = (4 << 30) + 1),
            "txn-chunk-max-size should not exceed 4294967296, but got 4294967297"
        );
        assert_eq!(
            refused(|config| config.txn_chunk_writer_concurrency = 0),
            "txn-chunk-writer-concurrency should be greater than 0"
        );
    }

    #[test]
    fn a_stored_configuration_is_the_one_the_client_reads() {
        assert_eq!(client_config(&Config::default()), tikv_client::Config::default());
        let mut config = Config::default();
        config.max_txn_ttl = 7_000;
        config.zone_label = "z1".to_owned();
        config.tikv_client.grpc_connection_count = 9;
        config.tikv_client.max_batch_wait_time = 1_500;
        config.tikv_client.async_commit.keys_limit = 11;
        store_global_config(config);
        let read = tikv_client::config::get_global_config();
        store_global_config(Config::default());
        assert_eq!((read.max_txn_ttl, read.zone_label.as_str()), (7_000, "z1"));
        assert_eq!(read.tikv_client.grpc_connection_count, 9);
        assert_eq!(read.tikv_client.max_batch_wait_time, std::time::Duration::from_nanos(1_500));
        assert_eq!(read.tikv_client.async_commit.keys_limit, 11);
    }
}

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

//! The bounded sub-section structs of Go `pkg/config/config.go`'s `Config`:
//! the RU v2 report mode and weights, tracing, proxy-protocol, pessimistic-txn, plugin,
//! top-sql, isolation-read, experimental, standby, and starter sections,
//! with their `Default*` values.

use serde::{Deserialize, Serialize};

use super::marshal::{json_hidden, omit_empty, AtomicBool};
use tidb_config_configtypes::ByteSize;

/// Go `RUReportModeResult`: statement RU v2 metrics report total, SQL-type
/// and per-engine RU consumption.
pub const RU_REPORT_MODE_RESULT: &str = "result";
/// Go `RUReportModeFull`: statement RU v2 metrics also report raw units and
/// calculation outcomes.
pub const RU_REPORT_MODE_FULL: &str = "full";

/// Go `RUV2Config`: legacy, statement, and DDL RU v2 weights and reporting.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RuV2Config {
    /// Go `ReportMode`: [`RU_REPORT_MODE_RESULT`] or [`RU_REPORT_MODE_FULL`].
    #[serde(rename = "report-mode")]
    pub report_mode: String,
    /// Go `RUFormula` (`ru_formula`): the statement RU formulas, read at
    /// startup only. The plan replayer's `config.toml` carries the default
    /// formulas instead.
    #[serde(rename = "ru_formula", skip_serializing_if = "json_hidden")]
    pub ru_formula: RuFormula,
    /// Go's embedded `ruv2.StmtWeights` (`stmt-weights`): convert RU v2 raw
    /// work units to RU; finite and non-negative, zero disables a charge.
    #[serde(rename = "stmt-weights")]
    pub stmt_weights: tidb_resourcegroup_ruv2::StmtWeights,
    /// Go `DDLWeights` (`ddl-weights`): convert DDL RU v2 byte units to RU.
    #[serde(rename = "ddl-weights")]
    pub ddl_weights: tidb_resourcegroup_ruv2::DdlWeights,
}

impl Default for RuV2Config {
    /// Go `DefaultRUV2Config`.
    fn default() -> Self {
        RuV2Config {
            report_mode: RU_REPORT_MODE_RESULT.to_owned(),
            ru_formula: RuFormula::default(),
            stmt_weights: tidb_resourcegroup_ruv2::default_weights(),
            ddl_weights: tidb_resourcegroup_ruv2::default_ddl_weights(),
        }
    }
}

/// Go `RUFormula`: the startup-only statement RU formulas.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct RuFormula {
    /// Go `TotalRU`.
    pub total_ru: String,
    /// Go `TiDBRU`.
    pub tidb_ru: String,
    /// Go `TiKVRU`.
    pub tikv_ru: String,
    /// Go `TiFlashRU`.
    pub tiflash_ru: String,
}

impl Default for RuFormula {
    /// Go `DefaultRUFormula`: formulas that charge zero RU.
    fn default() -> Self {
        let zero = || "0".to_owned();
        RuFormula { total_ru: zero(), tidb_ru: zero(), tikv_ru: zero(), tiflash_ru: zero() }
    }
}

impl RuFormula {
    /// Go `ruv2.CompileFormula` over the four formulas.
    ///
    /// # Errors
    /// The first formula Go refuses, in its message.
    pub fn compile(&self) -> Result<tidb_resourcegroup_ruv2::CompiledFormula, String> {
        tidb_resourcegroup_ruv2::compile_formula(&self.tidb_ru, &self.tikv_ru, &self.tiflash_ru, &self.total_ru)
            .map_err(|error| format!("invalid ru-v2.ru_formula: {error}"))
    }
}

/// Pessimistic transaction config (Go `PessimisticTxn`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PessimisticTxn {
    /// Max retry count for a single statement.
    #[serde(rename = "max-retry-count")]
    pub max_retry_count: usize,
    /// Max deadlock events recorded in information_schema.deadlocks.
    #[serde(rename = "deadlock-history-capacity")]
    pub deadlock_history_capacity: usize,
    /// Whether retryable (in-statement) deadlocks are collected.
    #[serde(rename = "deadlock-history-collect-retryable")]
    pub deadlock_history_collect_retryable: bool,
    /// Whether auto-commit transactions run in pessimistic mode.
    #[serde(rename = "pessimistic-auto-commit")]
    pub pessimistic_auto_commit: AtomicBool,
    /// Default for `tidb_constraint_check_in_place_pessimistic`.
    #[serde(rename = "constraint-check-in-place-pessimistic")]
    pub constraint_check_in_place_pessimistic: bool,
}

impl PessimisticTxn {
    /// Go `DefaultPessimisticTxn` (Classic kernel: auto-commit off).
    pub fn default_pessimistic_txn() -> PessimisticTxn {
        PessimisticTxn {
            max_retry_count: 256,
            deadlock_history_capacity: 10,
            deadlock_history_collect_retryable: false,
            pessimistic_auto_commit: AtomicBool::new(tidb_config_kerneltype::is_next_gen()),
            constraint_check_in_place_pessimistic: true,
        }
    }
}

impl Default for PessimisticTxn {
    fn default() -> Self {
        PessimisticTxn::default_pessimistic_txn()
    }
}

/// Plugin config (Go `Plugin`).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Plugin {
    /// Plugin directory.
    #[serde(rename = "dir")]
    pub dir: String,
    /// Plugins to load.
    #[serde(rename = "load")]
    pub load: String,
}

impl Default for Plugin {
    fn default() -> Self {
        Plugin { dir: "/data/deploy/plugin".to_owned(), load: String::new() }
    }
}

/// TopSQL config (Go `TopSQL`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TopSql {
    /// The TopSQL data receiver address.
    #[serde(rename = "receiver-address")]
    pub receiver_address: String,
}

/// Isolation-read config (Go `IsolationRead`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct IsolationRead {
    /// Engines that filter tidb-server access paths.
    #[serde(rename = "engines")]
    pub engines: Vec<String>,
}

/// Experimental features config (Go `Experimental`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Experimental {
    /// Whether expression indexes may be created.
    #[serde(rename = "allow-expression-index")]
    pub allows_expression_index: bool,
    /// Whether SQL users may enable foreign-key checks in shared-lock reads.
    /// Go `Experimental.AllowEnableForeignKeyCheckInSharedLock`.
    #[serde(rename = "allow-enable-foreign-key-check-in-shared-lock")]
    pub allow_enable_foreign_key_check_in_shared_lock: bool,
    /// Whether the charset feature is enabled (json-hidden in Go).
    #[serde(rename = "enable-new-charset", skip_serializing_if = "json_hidden")]
    pub enable_new_charset: bool,
}

/// Standby-mode config (Go `Standby`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Standby {
    /// Whether standby mode is enabled.
    #[serde(rename = "standby-mode")]
    pub standby_mode: bool,
    /// Max idle time (seconds) before exit.
    #[serde(rename = "max-idle-seconds")]
    pub max_idle_seconds: usize,
    /// Max time (seconds) to activate from standby.
    #[serde(rename = "activation-timeout")]
    pub activation_timeout: usize,
    /// Whether the idle watcher ignores session migration.
    #[serde(rename = "enable-zero-backend")]
    pub enable_zero_backend: bool,
}

/// Go `HostedEmbedding`: the TiDB Cloud hosted embedding provider (the
/// `tidbcloud_free/` prefix in `EMBED_TEXT`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HostedEmbedding {
    /// Whether the hosted embedding service is enabled. It is only valid for
    /// Starter deploy mode and only takes effect for NextGen kernels.
    #[serde(rename = "enabled", skip_serializing_if = "omit_empty")]
    pub enabled: bool,
    /// The service's base URL; TiDB appends
    /// `/api/v1/inference/embeddings/<billing-id>` to it. Empty fails
    /// hosted embedding requests without preventing TiDB from starting.
    #[serde(rename = "api-endpoint", skip_serializing_if = "omit_empty")]
    pub api_endpoint: String,
    /// The path of the Bearer API key file.
    #[serde(rename = "api-key-path", skip_serializing_if = "omit_empty")]
    pub api_key_path: String,
}

impl HostedEmbedding {
    /// Go `configured`.
    pub fn configured(&self) -> bool {
        self.enabled || !self.api_endpoint.is_empty() || !self.api_key_path.is_empty()
    }
}

/// Starter-only extension params (Go `StarterParams`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StarterParams {
    /// Export identifier from standby activation.
    #[serde(rename = "export-id", skip_serializing_if = "omit_empty")]
    pub export_id: String,
    /// Path to a starter-only JSON manifest of versioned SQL. Its bootstrap
    /// blocks define the complete starter state for a cluster without a
    /// starter bootstrap version, and its upgrade entries migrate older
    /// versions. Unlike `initialize-sql-file`, which runs only after the core
    /// cluster bootstrap, this manifest also initializes existing clusters
    /// and applies later upgrades.
    #[serde(rename = "bootstrap-file", skip_serializing_if = "omit_empty")]
    pub bootstrap_file: String,
    /// Whether Starter graceful shutdown notifies the TiDB manager.
    #[serde(rename = "enable-manager-notifier", skip_serializing_if = "omit_empty")]
    pub enable_manager_notifier: bool,
    /// TiDB manager address for the shutdown notifier.
    #[serde(rename = "manager-addr", skip_serializing_if = "omit_empty")]
    pub manager_addr: String,
    /// Max total real source data size for IMPORT INTO (0 = unlimited).
    #[serde(rename = "max-import-data-size", skip_serializing_if = "omit_empty")]
    pub max_import_data_size: ByteSize,
}

/// Plan cache config (Go `PlanCache`; currently unused in defaults).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanCache {
    /// Whether enabled.
    #[serde(rename = "enabled")]
    pub enabled: bool,
    /// Capacity.
    #[serde(rename = "capacity")]
    pub capacity: usize,
    /// Shards.
    #[serde(rename = "shards")]
    pub shards: usize,
}

/// Prepared plan cache config (Go `PreparedPlanCache`).
#[derive(Clone, Copy, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PreparedPlanCache {
    /// Whether enabled.
    #[serde(rename = "enabled")]
    pub enabled: bool,
    /// Capacity.
    #[serde(rename = "capacity")]
    pub capacity: usize,
    /// Memory guard ratio.
    #[serde(rename = "memory-guard-ratio")]
    pub memory_guard_ratio: f64,
}

impl Default for PreparedPlanCache {
    // From Go `defaultConf.PreparedPlanCache`.
    fn default() -> Self {
        PreparedPlanCache {
            enabled: true,
            capacity: 100,
            memory_guard_ratio: 0.1,
        }
    }
}

/// OpenTracing sampler config (Go `OpenTracingSampler`).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenTracingSampler {
    /// Sampler type.
    #[serde(rename = "type")]
    pub sampler_type: String,
    /// Sampler param.
    #[serde(rename = "param")]
    pub param: f64,
    /// Sampling server URL.
    #[serde(rename = "sampling-server-url")]
    pub sampling_server_url: String,
    /// Max operations.
    #[serde(rename = "max-operations")]
    pub max_operations: i64,
    /// Sampling refresh interval (nanoseconds).
    #[serde(rename = "sampling-refresh-interval", with = "super::marshal::duration")]
    pub sampling_refresh_interval: i64,
}

impl Default for OpenTracingSampler {
    fn default() -> Self {
        OpenTracingSampler {
            sampler_type: String::new(),
            param: 0.0,
            sampling_server_url: String::new(),
            max_operations: 0,
            sampling_refresh_interval: 0,
        }
    }
}

/// OpenTracing reporter config (Go `OpenTracingReporter`).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenTracingReporter {
    /// Queue size.
    #[serde(rename = "queue-size")]
    pub queue_size: i64,
    /// Buffer flush interval (nanoseconds).
    #[serde(rename = "buffer-flush-interval", with = "super::marshal::duration")]
    pub buffer_flush_interval: i64,
    /// Whether to log spans.
    #[serde(rename = "log-spans")]
    pub log_spans: bool,
    /// Local agent host:port.
    #[serde(rename = "local-agent-host-port")]
    pub local_agent_host_port: String,
}

/// OpenTracing config (Go `OpenTracing`).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenTracing {
    /// Whether enabled.
    #[serde(rename = "enable")]
    pub enable: bool,
    /// Whether RPC metrics are enabled.
    #[serde(rename = "rpc-metrics")]
    pub rpc_metrics: bool,
    /// Sampler config.
    #[serde(rename = "sampler")]
    pub sampler: OpenTracingSampler,
    /// Reporter config.
    #[serde(rename = "reporter")]
    pub reporter: OpenTracingReporter,
}

/// The Jaeger configuration produced by Go `OpenTracing.ToTracingConfig`.
#[derive(Clone, PartialEq, Debug)]
pub struct TracingConfiguration {
    /// Whether tracing is disabled.
    pub disabled: bool,
    /// Whether RPC metrics are enabled.
    pub rpc_metrics: bool,
    /// Reporter configuration.
    pub reporter: OpenTracingReporter,
    /// Sampler configuration.
    pub sampler: OpenTracingSampler,
}

impl OpenTracing {
    /// Go `OpenTracing.ToTracingConfig`.
    pub fn to_tracing_config(&self) -> TracingConfiguration {
        TracingConfiguration {
            disabled: !self.enable,
            rpc_metrics: self.rpc_metrics,
            reporter: self.reporter.clone(),
            sampler: self.sampler.clone(),
        }
    }
}

impl Default for OpenTracing {
    // From Go `defaultConf.OpenTracing`.
    fn default() -> Self {
        OpenTracing {
            enable: false,
            rpc_metrics: false,
            sampler: OpenTracingSampler {
                sampler_type: "const".into(),
                param: 1.0,
                ..Default::default()
            },
            reporter: OpenTracingReporter::default(),
        }
    }
}

/// PROXY-protocol config (Go `ProxyProtocol`).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyProtocol {
    /// Acceptable client networks (empty disables, `*` all).
    #[serde(rename = "networks")]
    pub networks: String,
    /// Header read timeout, seconds.
    #[serde(rename = "header-timeout")]
    pub header_timeout: usize,
    /// Whether the header is process-fallback-able.
    #[serde(rename = "fallbackable")]
    pub fallbackable: bool,
}

impl Default for ProxyProtocol {
    // From Go `defaultConf.ProxyProtocol`.
    fn default() -> Self {
        ProxyProtocol {
            networks: String::new(),
            header_timeout: 5,
            fallbackable: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Defaults from Go's DefaultRUV2Config / defaultConf sub-sections.
    #[test]
    fn defaults() {
        let ru = RuV2Config::default();
        assert_eq!(ru.report_mode, RU_REPORT_MODE_RESULT);
        assert_eq!(ru.stmt_weights, tidb_resourcegroup_ruv2::default_weights());
        assert_eq!(ru.ddl_weights, tidb_resourcegroup_ruv2::default_ddl_weights());

        let ppc = PreparedPlanCache::default();
        assert!(ppc.enabled);
        assert_eq!(ppc.capacity, 100);
        assert_eq!(ppc.memory_guard_ratio, 0.1);

        let ot = OpenTracing::default();
        assert!(!ot.enable);
        assert_eq!(ot.sampler.sampler_type, "const");
        assert_eq!(ot.sampler.param, 1.0);
        let tracing = ot.to_tracing_config();
        assert!(tracing.disabled);
        assert!(!tracing.rpc_metrics);
        assert_eq!(tracing.reporter, ot.reporter);
        assert_eq!(tracing.sampler, ot.sampler);

        let pp = ProxyProtocol::default();
        assert_eq!(pp.header_timeout, 5);
        assert!(pp.fallbackable);

        let pt = PessimisticTxn::default();
        assert_eq!(pt.max_retry_count, 256);
        assert_eq!(pt.deadlock_history_capacity, 10);
        assert!(pt.constraint_check_in_place_pessimistic);
        // Classic kernel: auto-commit defaults off.
        assert_eq!(
            pt.pessimistic_auto_commit.load(),
            tidb_config_kerneltype::is_next_gen()
        );
    }

    // Sub-sections round-trip through TOML with their Go field names.
    #[test]
    fn toml_field_names() {
        let toml = r#"
report-mode = "full"
[stmt-weights]
write-key = 1.5
"#;
        let ru: RuV2Config = toml::from_str(toml).unwrap();
        assert_eq!(ru.report_mode, RU_REPORT_MODE_FULL);
        assert_eq!(ru.stmt_weights.write_key, 1.5);
        // Unspecified fields keep defaults.
        assert_eq!(ru.stmt_weights.cpu_work, 1.0);
        assert_eq!(ru.ddl_weights, tidb_resourcegroup_ruv2::default_ddl_weights());
    }
}

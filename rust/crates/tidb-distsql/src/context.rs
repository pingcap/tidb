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

//! Source-shaped request and DistSQL context fields.

use crate::{ExecutionState, ReplicaRead, Warning, WarningCollector};
use tidb_kv::ReplicaReadType;
use tidb_paging::{MIN_ALLOWED_MAX_PAGING_SIZE, MIN_PAGING_SIZE};

/// TiDB's default `tidb_distsql_scan_concurrency` used by the Go test helper.
pub const DEFAULT_DIST_SQL_CONCURRENCY: u64 = 15;
/// Go `DistSQLContext.Priority`: the statement's `mysql.PriorityEnum`.
use tidb_mysql::Priority;

/// Paging controls copied from `kv.Request.Paging`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PagingConfig {
    /// Whether row paging is enabled.
    pub enabled: bool,
    /// Minimum row-page size.
    pub min_size: u64,
    /// Maximum row-page size.
    pub max_size: u64,
    /// Byte-page size.
    pub size_bytes: u64,
}

impl Default for PagingConfig {
    fn default() -> Self {
        Self::source_defaults()
    }
}

impl From<PagingConfig> for tidb_kv::Paging {
    fn from(paging: PagingConfig) -> Self {
        let PagingConfig { enabled, min_size, max_size, size_bytes } = paging;
        Self { enabled, min_size, max_size, size_bytes }
    }
}

impl PagingConfig {
    /// Returns the defaults from `pkg/distsql/context_test.go` and
    /// `pkg/util/paging/paging.go`.
    #[must_use]
    pub const fn source_defaults() -> Self {
        Self {
            // Go's `DefTiDBEnablePaging` is true for normal sessions; this
            // controls the coprocessor response protocol, not SQL ordering.
            enabled: true,
            min_size: MIN_PAGING_SIZE,
            max_size: MIN_ALLOWED_MAX_PAGING_SIZE,
            size_bytes: 0,
        }
    }

    /// These settings for an index worker that hands on `batch_size` handles
    /// at first: the first page holds a whole batch, so the batch takes one
    /// request (<https://github.com/pingcap/tidb/issues/53827>).
    #[must_use]
    pub const fn holding_first_batch(mut self, batch_size: u64) -> Self {
        if self.enabled && self.min_size < batch_size {
            self.min_size = batch_size;
            if self.max_size < batch_size {
                self.max_size = batch_size;
            }
        }
        self
    }
}

/// Session identity needed by a read-only request builder.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SessionContext {
    /// TiDB connection identifier.
    pub connection_id: u64,
    /// Optional session alias used by request source tagging.
    pub alias: String,
}

/// Request-level subset of Go's `distsql.DistSQLContext`.
///
/// Strings and scalar settings are owned by this value, while the warning
/// collector is intentionally shared when the enclosing context detaches.
/// Fields that require a Go session, TiKV client, protobuf request, or runtime
/// statistics collector are not represented until their real consumer exists.
#[derive(Clone, Debug)]
pub struct DistSQLContext {
    /// Shared statement warning handler.
    pub warning_handler: WarningCollector,
    /// Whether this request is running in restricted SQL mode.
    pub in_restricted_sql: bool,
    /// Original SQL text copied into request metadata.
    pub original_sql: String,
    /// Whether DAG results may use the native chunk-memory RPC encoding.
    ///
    /// Host layout compatibility remains a separate runtime gate; enabling
    /// this setting alone never selects chunk encoding.
    pub enable_chunk_rpc: bool,
    /// Session identity used by the request builder.
    pub session: SessionContext,
    /// Replica routing preference.
    pub replica_read: ReplicaReadType,
    /// TiFlash node-selection policy projected into client-send metadata.
    pub tiflash_replica_read: ReplicaRead,
    /// The session's TiFlash limits.
    pub tiflash_conf_vars: TiFlashConfVars,
    /// Whether weak consistency is enabled.
    pub weak_consistency: bool,
    /// Whether RC timestamp checking is enabled.
    pub rc_check_ts: bool,
    /// Whether TiKV should avoid filling its block cache.
    pub not_fill_cache: bool,
    /// Statement task identifier.
    pub task_id: u64,
    /// Session `tidb_distsql_scan_concurrency` value.
    pub dist_sql_concurrency: u64,
    /// MySQL statement priority.
    pub priority: Priority,
    /// Paging controls.
    pub paging: PagingConfig,
    /// Internal request source type.
    pub request_source_type: std::borrow::Cow<'static, str>,
    /// Explicit request source type, if supplied by the client.
    pub explicit_request_source_type: String,
    /// Batch size for store requests.
    pub store_batch_size: u64,
    /// Whether unhinted store batching may merge child data into the main response.
    pub allow_batch_task_data_merge: bool,
    /// Whether batched store tasks should execute serially.
    pub execute_batch_tasks_serially: bool,
    /// Resource group name.
    pub resource_group_name: String,
    /// Load-based replica-read threshold in nanoseconds.
    pub load_based_replica_read_threshold_ns: i64,
    /// TiKV client read timeout in milliseconds.
    pub tikv_client_read_timeout_ms: u64,
    /// Maximum execution time in milliseconds.
    pub max_execution_time_ms: u64,
    /// Statement-wide maximum keys-read budget.
    pub max_keys_read: u64,
    /// Query-scoped per-store coprocessor limiter, when enabled by the
    /// session's `tidb_query_cop_store_limit` value.
    pub query_cop_store_limiter: Option<std::sync::Arc<tidb_kv::QueryCopStoreLimiter>>,
    /// Go `DistSQLContext.RunawayChecker`: the statement's runaway checker.
    pub runaway_checker: Option<std::sync::Arc<dyn tidb_kv::RunawayChecker>>,
}

impl Default for DistSQLContext {
    fn default() -> Self {
        Self {
            warning_handler: WarningCollector::default(),
            in_restricted_sql: false,
            original_sql: String::new(),
            enable_chunk_rpc: false,
            session: SessionContext::default(),
            replica_read: ReplicaReadType::default(),
            tiflash_replica_read: ReplicaRead::default(),
            tiflash_conf_vars: TiFlashConfVars::default(),
            weak_consistency: false,
            rc_check_ts: false,
            not_fill_cache: false,
            task_id: 0,
            dist_sql_concurrency: DEFAULT_DIST_SQL_CONCURRENCY,
            priority: Priority::default(),
            paging: PagingConfig::source_defaults(),
            request_source_type: std::borrow::Cow::Borrowed(""),
            explicit_request_source_type: String::new(),
            store_batch_size: 0,
            allow_batch_task_data_merge: false,
            execute_batch_tasks_serially: false,
            resource_group_name: "default".to_owned(),
            load_based_replica_read_threshold_ns: 0,
            tikv_client_read_timeout_ms: 0,
            max_execution_time_ms: 0,
            max_keys_read: 0,
            query_cop_store_limiter: None,
            runaway_checker: None,
        }
    }
}

/// Go `DistSQLContext`'s `TiFlash*` limits.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TiFlashConfVars {
    /// `TiFlashMaxThreads`; -1 leaves it to TiFlash, as below.
    pub max_threads: i64,
    /// `TiFlashMaxBytesBeforeExternalJoin`.
    pub max_bytes_before_external_join: i64,
    /// `TiFlashMaxBytesBeforeExternalGroupBy`.
    pub max_bytes_before_external_group_by: i64,
    /// `TiFlashMaxBytesBeforeExternalSort`.
    pub max_bytes_before_external_sort: i64,
    /// `TiFlashMaxQueryMemoryPerNode`; 0 is no limit.
    pub max_query_memory_per_node: i64,
    /// `TiFlashQuerySpillRatio`.
    pub query_spill_ratio: f64,
    /// `joinversion.IsOptimizedVersion(TiFlashHashJoinVersion)`.
    pub use_hash_join_v2: bool,
}

impl Default for TiFlashConfVars {
    fn default() -> Self {
        use tidb_vardef::defaults;
        Self {
            max_threads: defaults::DEF_TIFLASH_MAX_THREADS,
            max_bytes_before_external_join: defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_JOIN,
            max_bytes_before_external_group_by: defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY,
            max_bytes_before_external_sort: defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_SORT,
            max_query_memory_per_node: defaults::DEF_TIFLASH_MEM_QUOTA_QUERY_PER_NODE,
            query_spill_ratio: defaults::DEF_TIFLASH_QUERY_SPILL_RATIO,
            // `DefTiFlashHashJoinVersion` is the legacy one.
            use_hash_join_v2: false,
        }
    }
}

/// Go `SetTiFlashConfVarsInContext`: every request sent under `ctx` carries
/// the session's TiFlash limits in its gRPC header.
pub fn set_tiflash_conf_vars_in_context(ctx: &mut tidb_kv::StatementKvContext, vars: &TiFlashConfVars) {
    use tidb_vardef::tidb_vars;
    let mut pairs = Vec::with_capacity(7);
    for (name, value) in [
        (tidb_vars::TIDB_MAX_TIFLASH_THREADS, vars.max_threads),
        (tidb_vars::TIDB_MAX_BYTES_BEFORE_TIFLASH_EXTERNAL_JOIN, vars.max_bytes_before_external_join),
        (tidb_vars::TIDB_MAX_BYTES_BEFORE_TIFLASH_EXTERNAL_GROUP_BY, vars.max_bytes_before_external_group_by),
        (tidb_vars::TIDB_MAX_BYTES_BEFORE_TIFLASH_EXTERNAL_SORT, vars.max_bytes_before_external_sort),
    ] {
        if value != -1 {
            pairs.push((name, value.to_string()));
        }
    }
    pairs.push((tidb_vars::TIFLASH_MEM_QUOTA_QUERY_PER_NODE, vars.max_query_memory_per_node.max(0).to_string()));
    pairs.push((tidb_vars::TIFLASH_QUERY_SPILL_RATIO, vars.query_spill_ratio.to_string()));
    pairs.push(("tiflash_use_hash_join_v2", vars.use_hash_join_v2.to_string()));
    let caller = ctx.caller_context.take().unwrap_or_default();
    ctx.caller_context = Some(tikv_client::trace::context_with_outgoing_metadata(&caller, pairs));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `SetTiFlashConfVarsInContext`'s header.
    #[test]
    fn tiflash_limits_go_into_the_request_header() {
        let header = |vars: &TiFlashConfVars| {
            let mut ctx = tidb_kv::StatementKvContext::default();
            set_tiflash_conf_vars_in_context(&mut ctx, vars);
            let ctx = ctx.trace_context().unwrap();
            tikv_client::trace::outgoing_metadata_from_context(&ctx)
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(
            header(&TiFlashConfVars { max_query_memory_per_node: -5, ..Default::default() }),
            "tiflash_mem_quota_query_per_node=0 tiflash_query_spill_ratio=0.7 tiflash_use_hash_join_v2=false"
        );
        assert_eq!(
            header(&TiFlashConfVars {
                max_threads: 8,
                max_bytes_before_external_join: 1,
                max_bytes_before_external_group_by: 0,
                max_bytes_before_external_sort: 3,
                max_query_memory_per_node: 444,
                query_spill_ratio: 0.0,
                use_hash_join_v2: true,
            }),
            "tidb_max_tiflash_threads=8 tidb_max_bytes_before_tiflash_external_join=1 \
             tidb_max_bytes_before_tiflash_external_group_by=0 tidb_max_bytes_before_tiflash_external_sort=3 \
             tiflash_mem_quota_query_per_node=444 tiflash_query_spill_ratio=0 tiflash_use_hash_join_v2=true"
        );
    }
}

/// DistSQL context containing the request fields and detached execution state.
#[derive(Debug, Default)]
pub struct DistSqlContext {
    /// Read-only request fields consumed by a future request builder.
    pub request: DistSQLContext,
    /// Shared/deep-copied state needed while executing the request.
    pub execution: ExecutionState,
}

impl DistSqlContext {
    /// Creates a context with default request and execution settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a regular warning to the shared warning handler.
    pub fn append_warning(&self, message: impl Into<String>) {
        self.request.warning_handler.append_warning(message);
    }

    /// Appends an informational note to the shared warning handler.
    pub fn append_note(&self, message: impl Into<String>) {
        self.request.warning_handler.append_note(message);
    }

    /// Returns a snapshot of warnings collected by this context.
    #[must_use]
    pub fn warnings(&self) -> Vec<Warning> {
        self.request.warning_handler.warnings()
    }

    /// Detaches this context from the session while preserving Go's identity
    /// and ownership rules.
    ///
    /// The warning handler, kill handle, cancellation handle, and KV killer
    /// handle remain shared. Owned strings, CPU samples, and KV scalar fields
    /// are copied. A present max-keys accumulator is fresh and zeroed, exactly
    /// like Go's `new(atomic.Uint64)` in `DistSQLContext.Detach`.
    pub fn detach(&self) -> Self {
        Self {
            request: self.request.clone(),
            execution: self.execution.detach(),
        }
    }
}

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

//! Go `pkg/util/stmtsummary/statement_summary.go`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{
    AtomicBool, AtomicI32, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
use std::sync::{Arc, LazyLock, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use tidb_execdetails::exec_details::{get_ia_remote_read_segment_stats, CopTasksSummary, ExecDetails};
use tidb_kvcache::{CacheKey, InvalidCapacity, SimpleLruCache};
use tidb_plancodec::{BINARY_PLAN_DISCARDED_ENCODED, PLAN_DISCARDED_ENCODED};
use tidb_ppcpuusage::CpuUsages;
use tikv_client::util::ExecDetailsSnapshot;
#[cfg(test)]
use tikv_client::util::TrafficDetailsSnapshot;
use tikv_client::RuDetails;

use crate::reader::StmtSummaryChecker;

use crate::evicted::StmtSummaryByDigestEvicted;
use tidb_hack::go_to_lower;

/// Go `MaxEncodedPlanSizeInBytes`: the upper limit of the size of the plan and
/// the binary plan in the stmt summary. Go declares it as a mutable package
/// variable, so it stays writable here.
pub static MAX_ENCODED_PLAN_SIZE_IN_BYTES: AtomicUsize = AtomicUsize::new(1024 * 1024);

/// Go `StmtSummaryByDigestMap`: a global map containing all statement
/// summaries.
pub static STMT_SUMMARY_BY_DIGEST_MAP: LazyLock<StmtSummaryByDigestMap> =
    LazyLock::new(StmtSummaryByDigestMap::new);

/// Go `StmtDigestKey`: the key for `stmtSummaryByDigestMap.summaryMap`.
///
/// Go's `StmtDigestKeyPool` (`sync.Pool`) is dropped; keys are allocated per
/// call.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StmtDigestKey {
    /// Go `StmtDigestKey.hash`: the hash value of this object.
    hash: Vec<u8>,
}

impl StmtDigestKey {
    /// Returns an empty key, matching Go's `&StmtDigestKey{}`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `(*StmtDigestKey).Init`: initializes the hash key.
    ///
    /// When user is empty (`group_by_user` disabled), the hash is
    /// byte-identical to the pre-user-dimension layout. When user is
    /// non-empty, the hash appends a length-prefixed user segment after
    /// `resource_group_name` so the boundary is unambiguous and pairs like
    /// `("rg", "alice")` and `("rga", "lice")` cannot collide.
    pub fn init(
        &mut self,
        schema_name: &str,
        digest: &str,
        prev_digest: &str,
        plan_digest: &str,
        resource_group_name: &str,
        user: &str,
    ) {
        let mut length = schema_name.len()
            + digest.len()
            + prev_digest.len()
            + plan_digest.len()
            + resource_group_name.len()
            + user.len();
        if !user.is_empty() {
            length += 4;
        }
        if self.hash.capacity() < length {
            self.hash = Vec::with_capacity(length);
        } else {
            self.hash.clear();
        }
        self.hash.extend_from_slice(digest.as_bytes());
        self.hash.extend_from_slice(schema_name.as_bytes());
        self.hash.extend_from_slice(prev_digest.as_bytes());
        self.hash.extend_from_slice(plan_digest.as_bytes());
        self.hash.extend_from_slice(resource_group_name.as_bytes());
        if !user.is_empty() {
            let user_len = u32::try_from(user.len()).unwrap_or(u32::MAX);
            self.hash.extend_from_slice(&user_len.to_be_bytes());
            self.hash.extend_from_slice(user.as_bytes());
        }
    }

    /// Go `(*StmtDigestKey).Hash`: implements `SimpleLRUCache.Key`.
    ///
    /// Only when the current SQL is `commit` is `prevSQL` recorded; otherwise
    /// `prevSQL` is empty. `prevSQL` is included in the key to distinguish
    /// different transactions.
    pub fn hash(&self) -> &[u8] {
        &self.hash
    }
}

impl CacheKey for StmtDigestKey {
    fn hash_bytes(&self) -> &[u8] {
        &self.hash
    }
}

/// Go `stmtctx.TableEntry`: one `db`.`table` pair recorded on the statement
/// context.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableEntry {
    /// Go `TableEntry.DB`.
    pub db: String,
    /// Go `TableEntry.Table`.
    pub table: String,
}

/// Narrowing of Go `*stmtctx.StatementContext` to the fields
/// `statement_summary.go` reads. Go shares one context pointer across several
/// `StmtExecInfo` values and mutates it between `AddStatement` calls, so the
/// mutable counters stay behind atomics and the value is held in an `Arc`.
#[derive(Debug, Default)]
pub struct StmtSummaryStmtCtx {
    /// Go `StatementContext.OriginalSQL`.
    pub original_sql: String,
    /// Go `StatementContext.StmtType`.
    pub stmt_type: String,
    /// Go `StatementContext.Tables`.
    pub tables: Vec<TableEntry>,
    /// Go `StatementContext.IndexNames`.
    pub index_names: Vec<String>,
    /// Go `StatementContext.IsTiKV`.
    pub is_tikv: AtomicBool,
    /// Go `StatementContext.IsTiFlash`.
    pub is_tiflash: AtomicBool,
    affected_rows: AtomicU64,
    warning_count: AtomicU32,
}

impl StmtSummaryStmtCtx {
    /// Go `stmtctx.NewStmtCtx`, restricted to this narrowing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `(*StatementContext).AddAffectedRows`.
    pub fn add_affected_rows(&self, rows: u64) {
        self.affected_rows.fetch_add(rows, Ordering::SeqCst);
    }

    /// Go `(*StatementContext).AffectedRows`.
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows.load(Ordering::SeqCst)
    }

    /// Sets Go's warning count, which `StatementContext` derives from its
    /// warning slice.
    pub fn set_warning_count(&self, count: u32) {
        self.warning_count.store(count, Ordering::SeqCst);
    }

    /// Go `(*StatementContext).WarningCount`.
    pub fn warning_count(&self) -> u32 {
        self.warning_count.load(Ordering::SeqCst)
    }
}

/// The error Go returns as the third (`any`) result of
/// `StmtExecLazyInfo.GetEncodedPlan`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncodedPlanError(pub String);

/// Go `StmtExecLazyInfo`: the interface for getting lazy information for
/// `StmtExecInfo`.
pub trait StmtExecLazyInfo: Send + Sync {
    /// Go `GetOriginalSQL`.
    fn original_sql(&self) -> String;
    /// Go `GetEncodedPlan`, returning `(plan, hint)` or Go's error result.
    fn encoded_plan(&self) -> Result<(String, String), EncodedPlanError>;
    /// Go `GetBinaryPlan`.
    fn binary_plan(&self) -> String;
    /// Go `GetPlanDigest`.
    fn plan_digest(&self) -> String;
    /// Go `GetBindingSQLAndDigest`.
    fn binding_sql_and_digest(&self) -> (String, String);
}

/// Go `StmtExecInfo`: records execution information of each statement.
pub struct StmtExecInfo {
    /// Go `StmtExecInfo.SchemaName`.
    pub schema_name: String,
    /// Go `StmtExecInfo.Charset`.
    pub charset: String,
    /// Go `StmtExecInfo.Collation`.
    pub collation: String,
    /// Go `StmtExecInfo.NormalizedSQL`.
    pub normalized_sql: String,
    /// Go `StmtExecInfo.SensitiveStmt`: a sensitive statement's
    /// `SecureText`, `None` for any other statement.
    pub sensitive_stmt: Option<String>,
    /// Go `StmtExecInfo.SampleParams` (`PlanCacheParamList`), rendered by
    /// `Display` only when a record is created.
    pub sample_params: Option<Arc<dyn std::fmt::Display + Send + Sync>>,
    /// Go `StmtExecInfo.Digest`.
    pub digest: String,
    /// Go `StmtExecInfo.PrevSQL`.
    pub prev_sql: String,
    /// Go `StmtExecInfo.PrevSQLDigest`.
    pub prev_sql_digest: String,
    /// Go `StmtExecInfo.PlanDigest`.
    pub plan_digest: String,
    /// Go `StmtExecInfo.User`.
    pub user: String,
    /// Go `StmtExecInfo.TotalLatency`.
    pub total_latency: Duration,
    /// Go `StmtExecInfo.ParseLatency`.
    pub parse_latency: Duration,
    /// Go `StmtExecInfo.CompileLatency`.
    pub compile_latency: Duration,
    /// Go `StmtExecInfo.StmtCtx`.
    pub stmt_ctx: Arc<StmtSummaryStmtCtx>,
    /// Go `StmtExecInfo.CopTasks`.
    pub cop_tasks: Option<CopTasksSummary>,
    /// Go `StmtExecInfo.ExecDetail`.
    pub exec_detail: ExecDetails,
    /// Go `StmtExecInfo.MemMax`.
    pub mem_max: i64,
    /// Go `StmtExecInfo.MemArbitration`.
    pub mem_arbitration: f64,
    /// Go `StmtExecInfo.DiskMax`.
    pub disk_max: i64,
    /// Go `StmtExecInfo.StartTime`.
    pub start_time: DateTime<Utc>,
    /// Go `StmtExecInfo.IsInternal`.
    pub is_internal: bool,
    /// Go `StmtExecInfo.Succeed`.
    pub succeed: bool,
    /// Go `StmtExecInfo.PlanInCache`.
    pub plan_in_cache: bool,
    /// Go `StmtExecInfo.PlanInBinding`.
    pub plan_in_binding: bool,
    /// Go `StmtExecInfo.ExecRetryCount`.
    pub exec_retry_count: u64,
    /// Go `StmtExecInfo.ExecRetryTime`.
    pub exec_retry_time: Duration,
    /// Go `StmtExecInfo.WriteSQLRespDuration`.
    pub write_sql_resp_duration: Duration,
    /// Go `StmtExecInfo.ResultRows`.
    pub result_rows: i64,
    /// Go `StmtExecInfo.TiKVExecDetails`, already loaded out of its atomics.
    pub tikv_exec_details: Option<ExecDetailsSnapshot>,
    /// Go `StmtExecInfo.Prepared`.
    pub prepared: bool,
    /// Go `StmtExecInfo.KeyspaceName`.
    pub keyspace_name: String,
    /// Go `StmtExecInfo.KeyspaceID`.
    pub keyspace_id: u32,
    /// Go `StmtExecInfo.ResourceGroupName`.
    pub resource_group_name: String,
    /// Go `StmtExecInfo.RUDetail`.
    pub ru_detail: Option<Arc<RuDetails>>,
    /// Go `StmtExecInfo.TotalRUV2`.
    pub total_ru_v2: f64,
    /// Go `StmtExecInfo.CPUUsages`.
    pub cpu_usages: CpuUsages,
    /// Go `StmtExecInfo.PlanCacheUnqualified`.
    pub plan_cache_unqualified: String,
    /// Go `StmtExecInfo.LazyInfo`.
    pub lazy_info: Arc<dyn StmtExecLazyInfo>,
}

/// Borrowed fast-path payload for updating an existing summary bucket without
/// constructing cold fields (`StmtSummaryStmtCtx`, `LazyStatement`, `PlanCacheParams`,
/// SQL text clones, charset/collation strings) that are only read when creating a new bucket.
pub struct StmtExecFastUpdate<'a> {
    /// Lowercase schema name.
    pub schema_name: &'a str,
    /// Lowercase hex SQL digest.
    pub digest: &'a str,
    /// Previous SQL digest (for COMMIT attribution).
    pub prev_sql_digest: &'a str,
    /// Plan digest.
    pub plan_digest: &'a str,
    /// Resource group name.
    pub resource_group_name: &'a str,
    /// User name.
    pub user: &'a str,
    /// Whether the statement is internal.
    pub is_internal: bool,
    /// Whether execution succeeded.
    pub succeed: bool,
    /// Warning count.
    pub warning_count: i64,
    /// Affected rows.
    pub affected_rows: u64,
    /// Total execution latency.
    pub total_latency: Duration,
    /// Parse latency.
    pub parse_latency: Duration,
    /// Compile latency.
    pub compile_latency: Duration,
    /// Coprocessor task summary.
    pub cop_tasks: Option<&'a CopTasksSummary>,
    /// Execution details.
    pub exec_detail: &'a ExecDetails,
    /// Whether plan came from plan cache.
    pub plan_in_cache: bool,
    /// Plan cache unqualified reason, if any.
    pub plan_cache_unqualified: &'a str,
    /// Whether plan came from a binding.
    pub plan_in_binding: bool,
    /// Max memory usage.
    pub mem_max: i64,
    /// Memory arbitration duration.
    pub mem_arbitration: f64,
    /// Max disk usage.
    pub disk_max: i64,
    /// Statement start time.
    pub start_time: DateTime<Utc>,
    /// Execution retry count.
    pub exec_retry_count: u64,
    /// Execution retry time.
    pub exec_retry_time: Duration,
    /// Result rows returned.
    pub result_rows: i64,
    /// TiKV execution details snapshot.
    pub tikv_exec_details: Option<&'a ExecDetailsSnapshot>,
    /// Time spent writing SQL response.
    pub write_sql_resp_duration: Duration,
    /// CPU usages.
    pub cpu_usages: CpuUsages,
    /// Request-unit details.
    pub ru_detail: Option<&'a RuDetails>,
    /// Total RU v2.
    pub total_ru_v2: f64,
    /// Whether statement accessed TiKV.
    pub storage_kv: bool,
    /// Whether statement accessed TiFlash/MPP.
    pub storage_mpp: bool,
}

/// Go `StmtRUSummary`: the request-units summary for each type of statements.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StmtRuSummary {
    /// Go `StmtRUSummary.SumRRU`.
    pub sum_rru: f64,
    /// Go `StmtRUSummary.SumWRU`.
    pub sum_wru: f64,
    /// Go `StmtRUSummary.SumRUWaitDuration`.
    pub sum_ru_wait_duration: Duration,
    /// Go `StmtRUSummary.MaxRRU`.
    pub max_rru: f64,
    /// Go `StmtRUSummary.MaxWRU`.
    pub max_wru: f64,
    /// Go `StmtRUSummary.MaxRUWaitDuration`.
    pub max_ru_wait_duration: Duration,
    /// Go `StmtRUSummary.SumRUV2`.
    pub sum_ru_v2: f64,
    /// Go `StmtRUSummary.MaxRUV2`.
    pub max_ru_v2: f64,
}

impl StmtRuSummary {
    /// Go `(*StmtRUSummary).Add`: adds a new sample value to the ru summary
    /// record.
    pub fn add(&mut self, info: Option<&RuDetails>, total_ru_v2: f64) {
        if let Some(info) = info {
            let rru = info.read_ru();
            self.sum_rru += rru;
            if self.max_rru < rru {
                self.max_rru = rru;
            }
            let wru = info.write_ru();
            self.sum_wru += wru;
            if self.max_wru < wru {
                self.max_wru = wru;
            }
            let ru_wait_dur = info.ru_wait_duration();
            self.sum_ru_wait_duration += ru_wait_dur;
            if self.max_ru_wait_duration < ru_wait_dur {
                self.max_ru_wait_duration = ru_wait_dur;
            }
        }
        self.sum_ru_v2 += total_ru_v2;
        if self.max_ru_v2 < total_ru_v2 {
            self.max_ru_v2 = total_ru_v2;
        }
    }

    /// Go `(*StmtRUSummary).Merge`: merges the value of 2 ru summary records.
    pub fn merge(&mut self, other: &Self) {
        self.sum_rru += other.sum_rru;
        self.sum_wru += other.sum_wru;
        self.sum_ru_wait_duration += other.sum_ru_wait_duration;
        if self.max_rru < other.max_rru {
            self.max_rru = other.max_rru;
        }
        if self.max_wru < other.max_wru {
            self.max_wru = other.max_wru;
        }
        if self.max_ru_wait_duration < other.max_ru_wait_duration {
            self.max_ru_wait_duration = other.max_ru_wait_duration;
        }
        self.sum_ru_v2 += other.sum_ru_v2;
        if self.max_ru_v2 < other.max_ru_v2 {
            self.max_ru_v2 = other.max_ru_v2;
        }
    }
}

/// Go `StmtNetworkTrafficSummary`: the network traffic summary for each type of
/// statements.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StmtNetworkTrafficSummary {
    /// Go `UnpackedBytesSentTiKVTotal`.
    pub unpacked_bytes_sent_tikv_total: i64,
    /// Go `UnpackedBytesReceivedTiKVTotal`.
    pub unpacked_bytes_received_tikv_total: i64,
    /// Go `UnpackedBytesSentTiKVCrossZone`.
    pub unpacked_bytes_sent_tikv_cross_zone: i64,
    /// Go `UnpackedBytesReceivedTiKVCrossZone`.
    pub unpacked_bytes_received_tikv_cross_zone: i64,
    /// Go `UnpackedBytesSentTiFlashTotal`.
    pub unpacked_bytes_sent_tiflash_total: i64,
    /// Go `UnpackedBytesReceivedTiFlashTotal`.
    pub unpacked_bytes_received_tiflash_total: i64,
    /// Go `UnpackedBytesSentTiFlashCrossZone`.
    pub unpacked_bytes_sent_tiflash_cross_zone: i64,
    /// Go `UnpackedBytesReceivedTiFlashCrossZone`.
    pub unpacked_bytes_received_tiflash_cross_zone: i64,
}

impl StmtNetworkTrafficSummary {
    /// Go `(*StmtNetworkTrafficSummary).Merge`.
    pub fn merge(&mut self, other: Option<&Self>) {
        let Some(other) = other else {
            return;
        };
        self.unpacked_bytes_sent_tikv_total += other.unpacked_bytes_sent_tikv_total;
        self.unpacked_bytes_received_tikv_total += other.unpacked_bytes_received_tikv_total;
        self.unpacked_bytes_sent_tikv_cross_zone += other.unpacked_bytes_sent_tikv_cross_zone;
        self.unpacked_bytes_received_tikv_cross_zone +=
            other.unpacked_bytes_received_tikv_cross_zone;
        self.unpacked_bytes_sent_tiflash_total += other.unpacked_bytes_sent_tiflash_total;
        self.unpacked_bytes_received_tiflash_total += other.unpacked_bytes_received_tiflash_total;
        self.unpacked_bytes_sent_tiflash_cross_zone += other.unpacked_bytes_sent_tiflash_cross_zone;
        self.unpacked_bytes_received_tiflash_cross_zone +=
            other.unpacked_bytes_received_tiflash_cross_zone;
    }

    /// Go `(*StmtNetworkTrafficSummary).Add`.
    pub fn add(&mut self, info: Option<&ExecDetailsSnapshot>) {
        let Some(snapshot) = info else {
            return;
        };
        self.unpacked_bytes_sent_tikv_total += snapshot.traffic.sent_kv_total;
        self.unpacked_bytes_received_tikv_total += snapshot.traffic.received_kv_total;
        self.unpacked_bytes_sent_tikv_cross_zone += snapshot.traffic.sent_kv_cross_zone;
        self.unpacked_bytes_received_tikv_cross_zone += snapshot.traffic.received_kv_cross_zone;
        self.unpacked_bytes_sent_tiflash_total += snapshot.traffic.sent_mpp_total;
        self.unpacked_bytes_received_tiflash_total += snapshot.traffic.received_mpp_total;
        self.unpacked_bytes_sent_tiflash_cross_zone += snapshot.traffic.sent_mpp_cross_zone;
        self.unpacked_bytes_received_tiflash_cross_zone += snapshot.traffic.received_mpp_cross_zone;
    }
}

/// Cached last user present in [`StmtSummaryStats::auth_users`]; ignored by `PartialEq`.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct LastAuthUserCache(String);

impl PartialEq for LastAuthUserCache {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// Go `stmtSummaryStats`: the collection of statistics tracked for each
/// statement summary, both cumulatively and for each interval.
#[derive(Clone, Debug, PartialEq)]
pub struct StmtSummaryStats {
    // basic
    /// Go `sampleSQL`.
    pub sample_sql: String,
    /// Go `charset`.
    pub charset: String,
    /// Go `collation`.
    pub collation: String,
    /// Go `prevSQL`.
    pub prev_sql: String,
    /// Go `samplePlan`.
    pub sample_plan: String,
    /// Go `sampleBinaryPlan`.
    pub sample_binary_plan: String,
    /// Go `planHint`.
    pub plan_hint: String,
    /// Go `indexNames`.
    pub index_names: Vec<String>,
    /// Go `execCount`.
    pub exec_count: i64,
    /// Go `sumErrors`.
    pub sum_errors: i64,
    /// Go `sumWarnings`.
    pub sum_warnings: i64,
    // latency
    /// Go `sumLatency`.
    pub sum_latency: Duration,
    /// Go `maxLatency`.
    pub max_latency: Duration,
    /// Go `minLatency`.
    pub min_latency: Duration,
    /// Go `sumParseLatency`.
    pub sum_parse_latency: Duration,
    /// Go `maxParseLatency`.
    pub max_parse_latency: Duration,
    /// Go `sumCompileLatency`.
    pub sum_compile_latency: Duration,
    /// Go `maxCompileLatency`.
    pub max_compile_latency: Duration,
    // coprocessor
    /// Go `sumNumCopTasks`.
    pub sum_num_cop_tasks: i64,
    /// Go `sumCopProcessTime`.
    pub sum_cop_process_time: Duration,
    /// Go `maxCopProcessTime`.
    pub max_cop_process_time: Duration,
    /// Go `maxCopProcessAddress`.
    pub max_cop_process_address: String,
    /// Go `sumCopWaitTime`.
    pub sum_cop_wait_time: Duration,
    /// Go `maxCopWaitTime`.
    pub max_cop_wait_time: Duration,
    /// Go `maxCopWaitAddress`.
    pub max_cop_wait_address: String,
    // TiKV
    /// Go `sumProcessTime`.
    pub sum_process_time: Duration,
    /// Go `maxProcessTime`.
    pub max_process_time: Duration,
    /// Go `sumWaitTime`.
    pub sum_wait_time: Duration,
    /// Go `maxWaitTime`.
    pub max_wait_time: Duration,
    /// Go `sumBackoffTime`.
    pub sum_backoff_time: Duration,
    /// Go `maxBackoffTime`.
    pub max_backoff_time: Duration,
    /// Go `sumTotalKeys`.
    pub sum_total_keys: i64,
    /// Go `maxTotalKeys`.
    pub max_total_keys: i64,
    /// Go `sumProcessedKeys`.
    pub sum_processed_keys: i64,
    /// Go `maxProcessedKeys`.
    pub max_processed_keys: i64,
    /// Go `sumRocksdbDeleteSkippedCount`.
    pub sum_rocksdb_delete_skipped_count: u64,
    /// Go `maxRocksdbDeleteSkippedCount`.
    pub max_rocksdb_delete_skipped_count: u64,
    /// Go `sumRocksdbKeySkippedCount`.
    pub sum_rocksdb_key_skipped_count: u64,
    /// Go `maxRocksdbKeySkippedCount`.
    pub max_rocksdb_key_skipped_count: u64,
    /// Go `sumRocksdbBlockCacheHitCount`.
    pub sum_rocksdb_block_cache_hit_count: u64,
    /// Go `maxRocksdbBlockCacheHitCount`.
    pub max_rocksdb_block_cache_hit_count: u64,
    /// Go `sumRocksdbBlockReadCount`.
    pub sum_rocksdb_block_read_count: u64,
    /// Go `maxRocksdbBlockReadCount`.
    pub max_rocksdb_block_read_count: u64,
    /// Go `sumRocksdbBlockReadByte`.
    pub sum_rocksdb_block_read_byte: u64,
    /// Go `maxRocksdbBlockReadByte`.
    pub max_rocksdb_block_read_byte: u64,
    /// Go `iaExecCount`.
    pub ia_exec_count: i64,
    /// Go `sumIARemoteReadSegmentCount`.
    pub sum_ia_remote_read_segment_count: u64,
    /// Go `maxIARemoteReadSegmentCount`.
    pub max_ia_remote_read_segment_count: u64,
    /// Go `sumIARemoteReadSegmentSize`.
    pub sum_ia_remote_read_segment_size: u64,
    /// Go `maxIARemoteReadSegmentSize`.
    pub max_ia_remote_read_segment_size: u64,
    /// Go `sumIARemoteReadSegmentWaitTime`.
    pub sum_ia_remote_read_segment_wait_time: Duration,
    /// Go `maxIARemoteReadSegmentWaitTime`.
    pub max_ia_remote_read_segment_wait_time: Duration,
    // txn
    /// Go `commitCount`.
    pub commit_count: i64,
    /// Go `sumGetCommitTsTime`.
    pub sum_get_commit_ts_time: Duration,
    /// Go `maxGetCommitTsTime`.
    pub max_get_commit_ts_time: Duration,
    /// Go `sumPrewriteTime`.
    pub sum_prewrite_time: Duration,
    /// Go `maxPrewriteTime`.
    pub max_prewrite_time: Duration,
    /// Go `sumCommitTime`.
    pub sum_commit_time: Duration,
    /// Go `maxCommitTime`.
    pub max_commit_time: Duration,
    /// Go `sumLocalLatchTime`.
    pub sum_local_latch_time: Duration,
    /// Go `maxLocalLatchTime`.
    pub max_local_latch_time: Duration,
    /// Go `sumCommitBackoffTime`.
    pub sum_commit_backoff_time: i64,
    /// Go `maxCommitBackoffTime`.
    pub max_commit_backoff_time: i64,
    /// Go `sumResolveLockTime`.
    pub sum_resolve_lock_time: i64,
    /// Go `maxResolveLockTime`.
    pub max_resolve_lock_time: i64,
    /// Go `sumWriteKeys`.
    pub sum_write_keys: i64,
    /// Go `maxWriteKeys`.
    pub max_write_keys: i64,
    /// Go `sumWriteSize`.
    pub sum_write_size: i64,
    /// Go `maxWriteSize`.
    pub max_write_size: i64,
    /// Go `sumPrewriteRegionNum`.
    pub sum_prewrite_region_num: i64,
    /// Go `maxPrewriteRegionNum`.
    pub max_prewrite_region_num: i32,
    /// Go `sumTxnRetry`.
    pub sum_txn_retry: i64,
    /// Go `maxTxnRetry`.
    pub max_txn_retry: i64,
    /// Go `sumBackoffTimes`.
    pub sum_backoff_times: i64,
    /// Go `backoffTypes`.
    pub backoff_types: HashMap<String, i64>,
    /// Go `authUsers`.
    pub auth_users: HashSet<String>,
    /// Last user confirmed present in `auth_users`; avoids hashing on every repeat statement.
    #[doc(hidden)]
    pub last_auth_user: LastAuthUserCache,
    // other
    /// Go `sumMem`.
    pub sum_mem: i64,
    /// Go `maxMem`.
    pub max_mem: i64,
    /// Go `sumDisk`.
    pub sum_disk: i64,
    /// Go `maxDisk`.
    pub max_disk: i64,
    /// Go `sumAffectedRows`.
    pub sum_affected_rows: u64,
    /// Go `sumKVTotal`.
    pub sum_kv_total: Duration,
    /// Go `sumPDTotal`.
    pub sum_pd_total: Duration,
    /// Go `sumBackoffTotal`.
    pub sum_backoff_total: Duration,
    /// Go `sumWriteSQLRespTotal`.
    pub sum_write_sql_resp_total: Duration,
    /// Go `sumTidbCPU`.
    pub sum_tidb_cpu: i64,
    /// Go `sumTikvCPU`.
    pub sum_tikv_cpu: i64,
    /// Go `sumResultRows`.
    pub sum_result_rows: i64,
    /// Go `maxResultRows`.
    pub max_result_rows: i64,
    /// Go `minResultRows`.
    pub min_result_rows: i64,
    /// Go `prepared`.
    pub prepared: bool,
    /// Go `firstSeen`: the first time this type of SQL executes.
    pub first_seen: DateTime<Utc>,
    /// Go `lastSeen`: the last time this type of SQL executes.
    pub last_seen: DateTime<Utc>,
    /// Go `planInCache`.
    pub plan_in_cache: bool,
    /// Go `planCacheHits`.
    pub plan_cache_hits: i64,
    /// Go `planInBinding`.
    pub plan_in_binding: bool,
    /// Go `execRetryCount`.
    pub exec_retry_count: u64,
    /// Go `execRetryTime`.
    pub exec_retry_time: Duration,
    /// Go `resourceGroupName`.
    pub resource_group_name: String,
    /// Go's embedded `StmtRUSummary`.
    pub ru: StmtRuSummary,
    /// Go's embedded `StmtNetworkTrafficSummary`.
    pub network: StmtNetworkTrafficSummary,
    /// Go `planCacheUnqualifiedCount`.
    pub plan_cache_unqualified_count: i64,
    /// Go `lastPlanCacheUnqualified`: the reason why this query is unqualified
    /// for the plan cache.
    pub last_plan_cache_unqualified: String,
    /// Go `storageKV`: query read from TiKV.
    pub storage_kv: bool,
    /// Go `storageMPP`: query read from TiFlash.
    pub storage_mpp: bool,
    /// Go `sumMemArbitration`.
    pub sum_mem_arbitration: f64,
    /// Go `maxMemArbitration`.
    pub max_mem_arbitration: f64,
}

impl Default for StmtSummaryStats {
    fn default() -> Self {
        Self {
            sample_sql: String::new(),
            charset: String::new(),
            collation: String::new(),
            prev_sql: String::new(),
            sample_plan: String::new(),
            sample_binary_plan: String::new(),
            plan_hint: String::new(),
            index_names: Vec::new(),
            exec_count: 0,
            sum_errors: 0,
            sum_warnings: 0,
            sum_latency: Duration::ZERO,
            max_latency: Duration::ZERO,
            min_latency: Duration::ZERO,
            sum_parse_latency: Duration::ZERO,
            max_parse_latency: Duration::ZERO,
            sum_compile_latency: Duration::ZERO,
            max_compile_latency: Duration::ZERO,
            sum_num_cop_tasks: 0,
            sum_cop_process_time: Duration::ZERO,
            max_cop_process_time: Duration::ZERO,
            max_cop_process_address: String::new(),
            sum_cop_wait_time: Duration::ZERO,
            max_cop_wait_time: Duration::ZERO,
            max_cop_wait_address: String::new(),
            sum_process_time: Duration::ZERO,
            max_process_time: Duration::ZERO,
            sum_wait_time: Duration::ZERO,
            max_wait_time: Duration::ZERO,
            sum_backoff_time: Duration::ZERO,
            max_backoff_time: Duration::ZERO,
            sum_total_keys: 0,
            max_total_keys: 0,
            sum_processed_keys: 0,
            max_processed_keys: 0,
            sum_rocksdb_delete_skipped_count: 0,
            max_rocksdb_delete_skipped_count: 0,
            sum_rocksdb_key_skipped_count: 0,
            max_rocksdb_key_skipped_count: 0,
            sum_rocksdb_block_cache_hit_count: 0,
            max_rocksdb_block_cache_hit_count: 0,
            sum_rocksdb_block_read_count: 0,
            max_rocksdb_block_read_count: 0,
            sum_rocksdb_block_read_byte: 0,
            max_rocksdb_block_read_byte: 0,
            ia_exec_count: 0,
            sum_ia_remote_read_segment_count: 0,
            max_ia_remote_read_segment_count: 0,
            sum_ia_remote_read_segment_size: 0,
            max_ia_remote_read_segment_size: 0,
            sum_ia_remote_read_segment_wait_time: Duration::ZERO,
            max_ia_remote_read_segment_wait_time: Duration::ZERO,
            commit_count: 0,
            sum_get_commit_ts_time: Duration::ZERO,
            max_get_commit_ts_time: Duration::ZERO,
            sum_prewrite_time: Duration::ZERO,
            max_prewrite_time: Duration::ZERO,
            sum_commit_time: Duration::ZERO,
            max_commit_time: Duration::ZERO,
            sum_local_latch_time: Duration::ZERO,
            max_local_latch_time: Duration::ZERO,
            sum_commit_backoff_time: 0,
            max_commit_backoff_time: 0,
            sum_resolve_lock_time: 0,
            max_resolve_lock_time: 0,
            sum_write_keys: 0,
            max_write_keys: 0,
            sum_write_size: 0,
            max_write_size: 0,
            sum_prewrite_region_num: 0,
            max_prewrite_region_num: 0,
            sum_txn_retry: 0,
            max_txn_retry: 0,
            sum_backoff_times: 0,
            backoff_types: HashMap::new(),
            auth_users: HashSet::new(),
            last_auth_user: LastAuthUserCache::default(),
            sum_mem: 0,
            max_mem: 0,
            sum_disk: 0,
            max_disk: 0,
            sum_affected_rows: 0,
            sum_kv_total: Duration::ZERO,
            sum_pd_total: Duration::ZERO,
            sum_backoff_total: Duration::ZERO,
            sum_write_sql_resp_total: Duration::ZERO,
            sum_tidb_cpu: 0,
            sum_tikv_cpu: 0,
            sum_result_rows: 0,
            max_result_rows: 0,
            min_result_rows: 0,
            prepared: false,
            first_seen: DateTime::<Utc>::from_timestamp_nanos(0),
            last_seen: DateTime::<Utc>::from_timestamp_nanos(0),
            plan_in_cache: false,
            plan_cache_hits: 0,
            plan_in_binding: false,
            exec_retry_count: 0,
            exec_retry_time: Duration::ZERO,
            resource_group_name: String::new(),
            ru: StmtRuSummary::default(),
            network: StmtNetworkTrafficSummary::default(),
            plan_cache_unqualified_count: 0,
            last_plan_cache_unqualified: String::new(),
            storage_kv: false,
            storage_mpp: false,
            sum_mem_arbitration: 0.0,
            max_mem_arbitration: 0.0,
        }
    }
}

/// Go `newStmtSummaryStats`.
///
/// `sampleSQL` / `authUsers` (sampleUser) / `samplePlan` / `prevSQL` /
/// `indexNames` store the values shown at the first time, because it compacts
/// performance to update every time.
///
/// Go substitutes [`PLAN_DISCARDED_ENCODED`] when `GetEncodedPlan` errors.
/// The `Option` return is retained for the existing Rust construction API, but
/// this function now returns `Some` for every `StmtExecInfo`, matching Go.
#[must_use]
pub fn new_stmt_summary_stats(sei: &StmtExecInfo) -> Option<StmtSummaryStats> {
    let (mut sample_plan, plan_hint) = sei
        .lazy_info
        .encoded_plan()
        .unwrap_or_else(|_| (PLAN_DISCARDED_ENCODED.to_owned(), String::new()));
    let limit = MAX_ENCODED_PLAN_SIZE_IN_BYTES.load(Ordering::SeqCst);
    if sample_plan.len() > limit {
        sample_plan = PLAN_DISCARDED_ENCODED.to_owned();
    }
    let mut bin_plan = sei.lazy_info.binary_plan();
    if bin_plan.len() > limit {
        bin_plan = BINARY_PLAN_DISCARDED_ENCODED.clone();
    }
    Some(StmtSummaryStats {
        sample_sql: format_sql(&sei.lazy_info.original_sql()),
        charset: sei.charset.clone(),
        collation: sei.collation.clone(),
        // PrevSQL is already truncated to cfg.Log.QueryLogMaxLen.
        prev_sql: sei.prev_sql.clone(),
        // samplePlan needs to be decoded so it can't be truncated.
        sample_plan,
        sample_binary_plan: bin_plan,
        plan_hint,
        index_names: sei.stmt_ctx.index_names.clone(),
        min_latency: sei.total_latency,
        first_seen: sei.start_time,
        last_seen: sei.start_time,
        prepared: sei.prepared,
        min_result_rows: i64::MAX,
        resource_group_name: sei.resource_group_name.clone(),
        ..StmtSummaryStats::default()
    })
}

impl StmtSummaryStats {
    /// Go `(*stmtSummaryStats).add`.
    pub fn add(&mut self, sei: &StmtExecInfo, warning_count: i64, affected_rows: u64) {
        self.add_fast(&StmtExecFastUpdate {
            schema_name: sei.schema_name.as_str(),
            digest: sei.digest.as_str(),
            prev_sql_digest: sei.prev_sql_digest.as_str(),
            plan_digest: sei.plan_digest.as_str(),
            resource_group_name: sei.resource_group_name.as_str(),
            user: sei.user.as_str(),
            is_internal: sei.is_internal,
            succeed: sei.succeed,
            warning_count,
            affected_rows,
            total_latency: sei.total_latency,
            parse_latency: sei.parse_latency,
            compile_latency: sei.compile_latency,
            cop_tasks: sei.cop_tasks.as_ref(),
            exec_detail: &sei.exec_detail,
            plan_in_cache: sei.plan_in_cache,
            plan_cache_unqualified: sei.plan_cache_unqualified.as_str(),
            plan_in_binding: sei.plan_in_binding,
            mem_max: sei.mem_max,
            mem_arbitration: sei.mem_arbitration,
            disk_max: sei.disk_max,
            start_time: sei.start_time,
            exec_retry_count: sei.exec_retry_count,
            exec_retry_time: sei.exec_retry_time,
            result_rows: sei.result_rows,
            tikv_exec_details: sei.tikv_exec_details.as_ref(),
            write_sql_resp_duration: sei.write_sql_resp_duration,
            cpu_usages: sei.cpu_usages,
            ru_detail: sei.ru_detail.as_deref(),
            total_ru_v2: sei.total_ru_v2,
            storage_kv: sei.stmt_ctx.is_tikv.load(Ordering::SeqCst),
            storage_mpp: sei.stmt_ctx.is_tiflash.load(Ordering::SeqCst),
        });
    }

    /// Updates accumulated statistics from a borrowed fast-path payload.
    #[allow(clippy::too_many_lines)]
    pub fn add_fast(&mut self, sei: &StmtExecFastUpdate<'_>) {
        // add user to auth users set without hashing or cloning on repeat user hit
        if !sei.user.is_empty() && self.last_auth_user.0.as_str() != sei.user {
            if !self.auth_users.contains(sei.user) {
                self.auth_users.insert(sei.user.to_owned());
            }
            self.last_auth_user.0.clear();
            self.last_auth_user.0.push_str(sei.user);
        }

        self.exec_count += 1;
        if !sei.succeed {
            self.sum_errors += 1;
        }
        self.sum_warnings += sei.warning_count;

        // latency
        self.sum_latency += sei.total_latency;
        if sei.total_latency > self.max_latency {
            self.max_latency = sei.total_latency;
        }
        if sei.total_latency < self.min_latency {
            self.min_latency = sei.total_latency;
        }
        self.sum_parse_latency += sei.parse_latency;
        if sei.parse_latency > self.max_parse_latency {
            self.max_parse_latency = sei.parse_latency;
        }
        self.sum_compile_latency += sei.compile_latency;
        if sei.compile_latency > self.max_compile_latency {
            self.max_compile_latency = sei.compile_latency;
        }

        // coprocessor
        if let Some(cop_tasks) = sei.cop_tasks {
            self.sum_num_cop_tasks += cop_tasks.num_cop_tasks;
            self.sum_cop_process_time += cop_tasks.tot_process_time;
            if cop_tasks.max_process_time > self.max_cop_process_time {
                self.max_cop_process_time = cop_tasks.max_process_time;
                self.max_cop_process_address
                    .clone_from(&cop_tasks.max_process_address);
            }
            self.sum_cop_wait_time += cop_tasks.tot_wait_time;
            if cop_tasks.max_wait_time > self.max_cop_wait_time {
                self.max_cop_wait_time = cop_tasks.max_wait_time;
                self.max_cop_wait_address
                    .clone_from(&cop_tasks.max_wait_address);
            }
        }

        // TiKV
        let time_detail = &sei.exec_detail.cop_exec_details.time_detail;
        self.sum_process_time += time_detail.process_time;
        if time_detail.process_time > self.max_process_time {
            self.max_process_time = time_detail.process_time;
        }
        self.sum_wait_time += time_detail.wait_time;
        if time_detail.wait_time > self.max_wait_time {
            self.max_wait_time = time_detail.wait_time;
        }
        let backoff_time = sei.exec_detail.cop_exec_details.backoff_time;
        self.sum_backoff_time += backoff_time;
        if backoff_time > self.max_backoff_time {
            self.max_backoff_time = backoff_time;
        }

        if let Some(scan_detail) = sei.exec_detail.cop_exec_details.scan_detail.as_ref() {
            self.sum_total_keys += scan_detail.total_keys;
            if scan_detail.total_keys > self.max_total_keys {
                self.max_total_keys = scan_detail.total_keys;
            }
            self.sum_processed_keys += scan_detail.processed_keys;
            if scan_detail.processed_keys > self.max_processed_keys {
                self.max_processed_keys = scan_detail.processed_keys;
            }
            self.sum_rocksdb_delete_skipped_count += scan_detail.rocksdb_delete_skipped_count;
            if scan_detail.rocksdb_delete_skipped_count > self.max_rocksdb_delete_skipped_count {
                self.max_rocksdb_delete_skipped_count = scan_detail.rocksdb_delete_skipped_count;
            }
            self.sum_rocksdb_key_skipped_count += scan_detail.rocksdb_key_skipped_count;
            if scan_detail.rocksdb_key_skipped_count > self.max_rocksdb_key_skipped_count {
                self.max_rocksdb_key_skipped_count = scan_detail.rocksdb_key_skipped_count;
            }
            self.sum_rocksdb_block_cache_hit_count += scan_detail.rocksdb_block_cache_hit_count;
            if scan_detail.rocksdb_block_cache_hit_count > self.max_rocksdb_block_cache_hit_count {
                self.max_rocksdb_block_cache_hit_count = scan_detail.rocksdb_block_cache_hit_count;
            }
            self.sum_rocksdb_block_read_count += scan_detail.rocksdb_block_read_count;
            if scan_detail.rocksdb_block_read_count > self.max_rocksdb_block_read_count {
                self.max_rocksdb_block_read_count = scan_detail.rocksdb_block_read_count;
            }
            self.sum_rocksdb_block_read_byte += scan_detail.rocksdb_block_read_bytes;
            if scan_detail.rocksdb_block_read_bytes > self.max_rocksdb_block_read_byte {
                self.max_rocksdb_block_read_byte = scan_detail.rocksdb_block_read_bytes;
            }
            let ia_stats = get_ia_remote_read_segment_stats(Some(scan_detail));
            if ia_stats.count > 0 {
                self.ia_exec_count += 1;
            }
            self.sum_ia_remote_read_segment_count += ia_stats.count;
            if ia_stats.count > self.max_ia_remote_read_segment_count {
                self.max_ia_remote_read_segment_count = ia_stats.count;
            }
            self.sum_ia_remote_read_segment_size += ia_stats.bytes;
            if ia_stats.bytes > self.max_ia_remote_read_segment_size {
                self.max_ia_remote_read_segment_size = ia_stats.bytes;
            }
            self.sum_ia_remote_read_segment_wait_time += ia_stats.wait_time;
            if ia_stats.wait_time > self.max_ia_remote_read_segment_wait_time {
                self.max_ia_remote_read_segment_wait_time = ia_stats.wait_time;
            }
        }

        // txn
        if let Some(commit_details) = sei.exec_detail.commit_detail.as_ref() {
            self.commit_count += 1;
            self.sum_prewrite_time += commit_details.prewrite_time;
            if commit_details.prewrite_time > self.max_prewrite_time {
                self.max_prewrite_time = commit_details.prewrite_time;
            }
            self.sum_commit_time += commit_details.commit_time;
            if commit_details.commit_time > self.max_commit_time {
                self.max_commit_time = commit_details.commit_time;
            }
            self.sum_get_commit_ts_time += commit_details.get_commit_ts_time;
            if commit_details.get_commit_ts_time > self.max_get_commit_ts_time {
                self.max_get_commit_ts_time = commit_details.get_commit_ts_time;
            }
            let resolve_lock_time = commit_details.resolve_lock.resolve_lock_time_ns;
            self.sum_resolve_lock_time += resolve_lock_time;
            if resolve_lock_time > self.max_resolve_lock_time {
                self.max_resolve_lock_time = resolve_lock_time;
            }
            self.sum_local_latch_time += commit_details.local_latch_time;
            if commit_details.local_latch_time > self.max_local_latch_time {
                self.max_local_latch_time = commit_details.local_latch_time;
            }
            let write_keys = commit_details.write_keys as i64;
            self.sum_write_keys += write_keys;
            if write_keys > self.max_write_keys {
                self.max_write_keys = write_keys;
            }
            let write_size = commit_details.write_size as i64;
            self.sum_write_size += write_size;
            if write_size > self.max_write_size {
                self.max_write_size = write_size;
            }
            let prewrite_region_num = commit_details.prewrite_region_num;
            self.sum_prewrite_region_num += i64::from(prewrite_region_num);
            if prewrite_region_num > self.max_prewrite_region_num {
                self.max_prewrite_region_num = prewrite_region_num;
            }
            let transaction_retry = commit_details.transaction_retry as i64;
            self.sum_txn_retry += transaction_retry;
            if transaction_retry > self.max_txn_retry {
                self.max_txn_retry = transaction_retry;
            }
            let commit_backoff_time = commit_details.detail.commit_backoff_time_ns;
            self.sum_commit_backoff_time += commit_backoff_time;
            if commit_backoff_time > self.max_commit_backoff_time {
                self.max_commit_backoff_time = commit_backoff_time;
            }
            self.sum_backoff_times += commit_details.detail.prewrite_backoff_types.len() as i64;
            for backoff_type in &commit_details.detail.prewrite_backoff_types {
                *self.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
            self.sum_backoff_times += commit_details.detail.commit_backoff_types.len() as i64;
            for backoff_type in &commit_details.detail.commit_backoff_types {
                *self.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
        }

        // plan cache
        if sei.plan_in_cache {
            self.plan_in_cache = true;
            self.plan_cache_hits += 1;
        } else {
            self.plan_in_cache = false;
        }
        if !sei.plan_cache_unqualified.is_empty() {
            self.plan_cache_unqualified_count += 1;
            self.last_plan_cache_unqualified.clear();
            self.last_plan_cache_unqualified
                .push_str(sei.plan_cache_unqualified);
        }

        // SPM
        self.plan_in_binding = sei.plan_in_binding;

        // other
        self.sum_affected_rows += sei.affected_rows;
        self.sum_mem += sei.mem_max;
        if sei.mem_max > self.max_mem {
            self.max_mem = sei.mem_max;
        }

        self.sum_mem_arbitration += sei.mem_arbitration;
        if sei.mem_arbitration > self.max_mem_arbitration {
            self.max_mem_arbitration = sei.mem_arbitration;
        }

        self.sum_disk += sei.disk_max;
        if sei.disk_max > self.max_disk {
            self.max_disk = sei.disk_max;
        }
        if sei.start_time < self.first_seen {
            self.first_seen = sei.start_time;
        }
        if self.last_seen < sei.start_time {
            self.last_seen = sei.start_time;
        }
        if sei.exec_retry_count > 0 {
            self.exec_retry_count += sei.exec_retry_count;
            self.exec_retry_time += sei.exec_retry_time;
        }
        if sei.result_rows > 0 {
            self.sum_result_rows += sei.result_rows;
            if self.max_result_rows < sei.result_rows {
                self.max_result_rows = sei.result_rows;
            }
            if self.min_result_rows > sei.result_rows {
                self.min_result_rows = sei.result_rows;
            }
        } else {
            self.min_result_rows = 0;
        }
        if let Some(tikv) = sei.tikv_exec_details {
            self.sum_kv_total += nanos_to_duration(tikv.wait_kv_response_duration_ns);
            self.sum_pd_total += nanos_to_duration(tikv.wait_pd_response_duration_ns);
            self.sum_backoff_total += nanos_to_duration(tikv.backoff_duration_ns);
        }
        self.sum_write_sql_resp_total += sei.write_sql_resp_duration;
        self.sum_tidb_cpu = self.sum_tidb_cpu.wrapping_add(sei.cpu_usages.tidb_cpu_time);
        self.sum_tikv_cpu = self.sum_tikv_cpu.wrapping_add(sei.cpu_usages.tikv_cpu_time);

        // network traffic
        self.network.add(sei.tikv_exec_details);

        // request-units
        self.ru.add(sei.ru_detail, sei.total_ru_v2);

        self.storage_kv = sei.storage_kv;
        self.storage_mpp = sei.storage_mpp;
    }
}

/// Go `time.Duration(int64)` for non-negative nanosecond counts; negative
/// counts (which `time.Duration` allows and `Duration` does not) clamp to zero.
fn nanos_to_duration(nanos: i64) -> Duration {
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(0))
}

/// Go `stmtSummaryByDigestElement`: the summary for each type of statements in
/// the current interval.
#[derive(Clone, Debug, PartialEq)]
pub struct StmtSummaryByDigestElement {
    /// Go `beginTime`: each summary is summarized between `[beginTime, endTime)`.
    pub begin_time: i64,
    /// Go `endTime`.
    pub end_time: i64,
    /// Go's embedded `stmtSummaryStats`.
    pub stats: StmtSummaryStats,
}

impl StmtSummaryByDigestElement {
    /// Go `newStmtSummaryByDigestElement`.
    #[must_use]
    pub fn new(
        sei: &StmtExecInfo,
        begin_time: i64,
        interval_seconds: i64,
        warning_count: i64,
        affected_rows: u64,
    ) -> Option<Self> {
        let mut element = Self {
            begin_time,
            end_time: 0,
            stats: new_stmt_summary_stats(sei)?,
        };
        element.add(sei, interval_seconds, warning_count, affected_rows);
        Some(element)
    }

    /// Go `(*stmtSummaryByDigestElement).onExpire`: called when this element
    /// expires to history.
    pub fn on_expire(&mut self, interval_seconds: i64) {
        // refreshInterval may change anytime, so we need to update endTime.
        if self.begin_time + interval_seconds > self.end_time {
            // If interval changes to a bigger value, update endTime to
            // beginTime + interval.
            self.end_time = self.begin_time + interval_seconds;
        } else if self.begin_time + interval_seconds < self.end_time {
            let now = unix_now();
            // If interval changes to a smaller value and now > beginTime +
            // interval, update endTime to current time.
            if now > self.begin_time + interval_seconds {
                self.end_time = now;
            }
        }
    }

    /// Go `(*stmtSummaryByDigestElement).add`.
    pub fn add(
        &mut self,
        sei: &StmtExecInfo,
        interval_seconds: i64,
        warning_count: i64,
        affected_rows: u64,
    ) {
        // refreshInterval may change anytime, update endTime ASAP.
        self.end_time = self.begin_time + interval_seconds;
        self.stats.add(sei, warning_count, affected_rows);
    }

    /// Fast-path interval update matching [`Self::add`].
    pub fn add_fast(&mut self, fast: &StmtExecFastUpdate<'_>, interval_seconds: i64) {
        self.end_time = self.begin_time + interval_seconds;
        self.stats.add_fast(fast);
    }
}

/// Go `stmtSummaryByDigest`: the summary for each type of statements.
#[derive(Debug, Default)]
pub struct StmtSummaryByDigest {
    /// Go `initialized`.
    pub initialized: bool,
    /// Go `cumulative`.
    pub cumulative: StmtSummaryStats,
    /// Go `history`: each element is a summary in one interval.
    pub history: VecDeque<Arc<Mutex<StmtSummaryByDigestElement>>>,
    /// Go `schemaName`.
    pub schema_name: String,
    /// Go `digest`.
    pub digest: String,
    /// Go `planDigest`.
    pub plan_digest: String,
    /// Go `stmtType`.
    pub stmt_type: String,
    /// Go `normalizedSQL`.
    pub normalized_sql: String,
    /// Go `tableNames`.
    pub table_names: String,
    /// Go `isInternal`.
    pub is_internal: bool,
    /// Go `bindingSQL`.
    pub binding_sql: String,
    /// Go `bindingDigest`.
    pub binding_digest: String,
}

impl StmtSummaryByDigest {
    /// Go `(*stmtSummaryByDigest).init`: creates a `stmtSummaryByDigest` from
    /// `StmtExecInfo`.
    ///
    /// Go initializes the summary even when encoded-plan generation fails; the
    /// fallback marker is produced by [`new_stmt_summary_stats`].
    fn init(&mut self, sei: &StmtExecInfo) -> bool {
        // Use "," to separate table names to support FIND_IN_SET.
        let mut buffer = String::new();
        for value in &sei.stmt_ctx.tables {
            // In `create database` statement, DB name is not empty but table
            // name is empty.
            if value.table.is_empty() {
                continue;
            }
            if !buffer.is_empty() {
                buffer.push(',');
            }
            buffer.push_str(&go_to_lower(&value.db));
            buffer.push('.');
            buffer.push_str(&go_to_lower(&value.table));
        }
        let table_names = buffer;

        let Some(cumulative) = new_stmt_summary_stats(sei) else {
            return false;
        };
        self.cumulative = cumulative;

        let mut plan_digest = sei.plan_digest.clone();
        if plan_digest.is_empty() {
            // It comes here only when the plan is 'Point_Get'.
            plan_digest = sei.lazy_info.plan_digest();
        }
        self.schema_name.clone_from(&sei.schema_name);
        self.digest.clone_from(&sei.digest);
        self.plan_digest = plan_digest;
        self.stmt_type.clone_from(&sei.stmt_ctx.stmt_type);
        self.normalized_sql = format_sql(&sei.normalized_sql);
        self.table_names = table_names;
        self.history = VecDeque::new();
        self.initialized = true;
        let (binding_sql, binding_digest) = sei.lazy_info.binding_sql_and_digest();
        self.binding_sql = binding_sql;
        self.binding_digest = binding_digest;
        true
    }

    /// Go `(*stmtSummaryByDigest).add`.
    ///
    /// Go takes `ssbd.Lock` for the element bookkeeping and releases it before
    /// locking the element; here `&mut self` stands in for the outer lock and
    /// the element mutex is taken only for the non-new path, as in the source.
    pub fn add(
        &mut self,
        sei: &StmtExecInfo,
        begin_time: i64,
        interval_seconds: i64,
        history_size: usize,
    ) {
        let warning_count = i64::from(sei.stmt_ctx.warning_count());
        let affected_rows = sei.stmt_ctx.affected_rows();

        if !self.initialized && !self.init(sei) {
            return;
        }
        self.cumulative.add(sei, warning_count, affected_rows);

        let mut ss_element = None;
        let mut is_element_new = true;
        if let Some(last_element) = self.history.back() {
            if last_element.lock().unwrap().begin_time >= begin_time {
                ss_element = Some(Arc::clone(last_element));
                is_element_new = false;
            } else {
                // The last element expires to the history.
                last_element.lock().unwrap().on_expire(interval_seconds);
            }
        }
        if is_element_new {
            // If the element is new created, `ssElement.add(sei)` should be
            // done inside the lock of `ssbd`.
            let Some(element) = StmtSummaryByDigestElement::new(
                sei,
                begin_time,
                interval_seconds,
                warning_count,
                affected_rows,
            ) else {
                return;
            };
            let element = Arc::new(Mutex::new(element));
            self.history.push_back(Arc::clone(&element));
            ss_element = Some(element);
        }

        // `historySize` might be modified anytime, so check expiration every
        // time. Even if history is set to 0, the current summary is still
        // needed.
        while self.history.len() > history_size && self.history.len() > 1 {
            self.history.pop_front();
        }

        // Lock a single entry, not the whole `ssbd`.
        if !is_element_new {
            if let Some(element) = ss_element {
                element
                    .lock()
                    .unwrap()
                    .add(sei, interval_seconds, warning_count, affected_rows);
            }
        }
    }

    /// Updates an already-initialized digest bucket when its active interval
    /// covers `begin_time`, returning `false` when full initialization is needed.
    pub fn try_add_fast(
        &mut self,
        fast: &StmtExecFastUpdate<'_>,
        begin_time: i64,
        interval_seconds: i64,
        history_size: usize,
    ) -> bool {
        if !self.initialized {
            return false;
        }
        let Some(last_element) = self.history.back() else {
            return false;
        };
        let element = {
            let guard = last_element.lock().unwrap();
            if guard.begin_time < begin_time {
                return false;
            }
            Arc::clone(last_element)
        };
        self.is_internal = self.is_internal && fast.is_internal;
        self.cumulative.add_fast(fast);
        while self.history.len() > history_size && self.history.len() > 1 {
            self.history.pop_front();
        }
        element.lock().unwrap().add_fast(fast, interval_seconds);
        true
    }

    /// Go `(*stmtSummaryByDigest).collectHistorySummaries`: puts at most
    /// `historySize` summaries into an array.
    ///
    pub fn collect_history_summaries(
        &self,
        checker: Option<&StmtSummaryChecker>,
        history_size: usize,
    ) -> Vec<Arc<Mutex<StmtSummaryByDigestElement>>> {
        if !self.initialized {
            return Vec::new();
        }
        if let Some(checker) = checker {
            if !checker.is_digest_valid(&self.digest) {
                return Vec::new();
            }
        }
        let mut summaries: Vec<_> = self
            .history
            .iter()
            .rev()
            .take(history_size)
            .map(Arc::clone)
            .collect();
        summaries.reverse();
        summaries
    }
}

/// The boundary Go crosses into `evicted.go`'s `stmtSummaryByDigestEvicted`,
/// which `Arc<Mutex<`[`crate::evicted::StmtSummaryByDigestEvicted`]`>>`
/// implements.
pub trait EvictedSink: Send {
    /// Go `(*stmtSummaryByDigestEvicted).AddEvicted`.
    fn add_evicted(
        &mut self,
        key: &StmtDigestKey,
        value: &Arc<Mutex<StmtSummaryByDigest>>,
        history_size: usize,
    );

    /// Go `(*stmtSummaryByDigestEvicted).Clear`.
    fn clear(&mut self);
}

/// The [`EvictedSink`] for maps built through
/// [`StmtSummaryByDigestMap::new_stmt_summary_by_digest_map`] that keep no rollup: drops
/// everything.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopEvictedSink;

impl EvictedSink for NoopEvictedSink {
    fn add_evicted(
        &mut self,
        _key: &StmtDigestKey,
        _value: &Arc<Mutex<StmtSummaryByDigest>>,
        _history_size: usize,
    ) {
    }

    fn clear(&mut self) {}
}

/// Narrowing of Go `metrics.SetStmtSummaryWindowMetrics(metrics.StmtSummaryTypeV1, ...)`.
pub trait WindowMetricsSink: Send + Sync {
    /// Publishes the current window's record and eviction counts.
    fn set_window_metrics(&self, record_count: f64, evicted_count: f64);
}

/// The default [`WindowMetricsSink`]: publishes nowhere.
///
/// Go's `metrics.SetStmtSummaryWindowMetrics` has no in-crate equivalent.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopWindowMetricsSink;

impl WindowMetricsSink for NoopWindowMetricsSink {
    fn set_window_metrics(&self, _record_count: f64, _evicted_count: f64) {}
}

type SummaryCache = SimpleLruCache<StmtDigestKey, Arc<Mutex<StmtSummaryByDigest>>>;

/// The state Go guards with `stmtSummaryByDigestMap`'s embedded `sync.Mutex`.
struct MapInner {
    summary_map: SummaryCache,
    /// Go `beginTimeForCurInterval`: the begin time for the current summary.
    begin_time_for_cur_interval: i64,
}

/// Go `stmtSummaryByDigestMap`: an LRU cache that stores statement summaries.
pub struct StmtSummaryByDigestMap {
    inner: RwLock<MapInner>,

    // These options are set by global system variables and are accessed
    // concurrently. Go uses `go.uber.org/atomic`.
    opt_enabled: AtomicBool,
    opt_enable_internal_query: AtomicBool,
    opt_history_enabled: AtomicBool,
    opt_max_stmt_count: AtomicU32,
    opt_refresh_interval: AtomicI64,
    opt_history_size: Arc<AtomicI32>,
    opt_max_sql_length: AtomicI32,
    opt_group_by_user: AtomicBool,

    /// Go `other`: stores the summary of evicted data.
    other: Arc<Mutex<Box<dyn EvictedSink>>>,
    /// The same object as `other`, at its concrete type, whenever this map owns
    /// the real `evicted.go` rollup (which Go's `newStmtSummaryByDigestMap`
    /// always does). `None` only for a map built by [`Self::new_stmt_summary_by_digest_map`] with
    /// some other sink.
    other_evicted: Option<Arc<Mutex<StmtSummaryByDigestEvicted>>>,
    /// Go `currentWindowEvictedCount`: counts LRU evictions observed in the
    /// current interval.
    current_window_evicted_count: Arc<AtomicI64>,
    /// Monotonic generation bumped on any clear, interval rollover, eviction,
    /// or config mutation so per-thread lookup caches never observe stale
    /// summaries without taking the global `inner` read lock.
    map_id: u64,
    map_gen: Arc<std::sync::atomic::AtomicU64>,

    metrics: Box<dyn WindowMetricsSink>,
}

impl Default for StmtSummaryByDigestMap {
    fn default() -> Self {
        Self::new()
    }
}

impl StmtSummaryByDigestMap {
    /// Go `newStmtSummaryByDigestMap`: creates an empty
    /// `stmtSummaryByDigestMap`.
    pub fn new() -> Self {
        // Go's `other: newStmtSummaryByDigestEvicted()`.
        let evicted = Arc::new(Mutex::new(StmtSummaryByDigestEvicted::new()));
        let mut map = Self::new_stmt_summary_by_digest_map(
            Box::new(Arc::clone(&evicted)),
            Box::new(NoopWindowMetricsSink),
        );
        map.other_evicted = Some(evicted);
        map
    }

    /// Go's `ssMap.other`, at the concrete type `evicted.go` declares.
    #[must_use]
    pub fn evicted(&self) -> Option<&Arc<Mutex<StmtSummaryByDigestEvicted>>> {
        self.other_evicted.as_ref()
    }

    /// Go `newStmtSummaryByDigestMap` with the two narrowed collaborators
    /// injected.
    pub fn new_stmt_summary_by_digest_map(evicted: Box<dyn EvictedSink>, metrics: Box<dyn WindowMetricsSink>) -> Self {
        // This initializes the map with "compiled defaults" (which are
        // regrettably duplicated from sessionctx/variable/tidb_vars.go).
        // Unfortunately we need to do this to avoid circular dependencies, but
        // the correct values will be applied on startup as soon as
        // domain.LoadSysVarCacheLoop() is called.
        let max_stmt_count: usize = 3000;
        let other = Arc::new(Mutex::new(evicted));
        let evicted_count = Arc::new(AtomicI64::new(0));
        static NEXT_MAP_ID: AtomicU64 = AtomicU64::new(1);
        let map_id = NEXT_MAP_ID.fetch_add(1, Ordering::Relaxed);
        let map_gen = Arc::new(std::sync::atomic::AtomicU64::new(1));
        let history_size = Arc::new(AtomicI32::new(24));

        let mut summary_map: SummaryCache = SimpleLruCache::new(max_stmt_count);
        let callback_other = Arc::clone(&other);
        let callback_count = Arc::clone(&evicted_count);
        let callback_gen = Arc::clone(&map_gen);
        let callback_history_size = Arc::clone(&history_size);
        summary_map.set_on_evict(move |key, value| {
            callback_gen.fetch_add(1, Ordering::Release);
            callback_count.fetch_add(1, Ordering::SeqCst);
            let history_size = callback_history_size.load(Ordering::SeqCst).max(0) as usize;
            callback_other
                .lock()
                .unwrap()
                .add_evicted(key, value, history_size);
        });

        Self {
            inner: RwLock::new(MapInner {
                summary_map,
                begin_time_for_cur_interval: 0,
            }),
            opt_enabled: AtomicBool::new(true),
            opt_enable_internal_query: AtomicBool::new(false),
            opt_history_enabled: AtomicBool::new(true),
            opt_max_stmt_count: AtomicU32::new(max_stmt_count as u32),
            opt_refresh_interval: AtomicI64::new(1800),
            opt_history_size: history_size,
            opt_max_sql_length: AtomicI32::new(32768),
            opt_group_by_user: AtomicBool::new(false),
            other,
            other_evicted: None,
            current_window_evicted_count: evicted_count,
            map_id,
            map_gen,
            metrics,
        }
    }

    /// Go `(*stmtSummaryByDigestMap).AddStatement`: adds a statement to the
    /// map.
    pub fn add_statement(&self, sei: &StmtExecInfo) {
        // All times are counted in seconds.
        let mut now = unix_now();
        // Go: the failpoint's string is a Unix timestamp.
        if let Some(unix_time) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/stmtsummary/mockTimeForStatementsSummary")
            .and_then(|value| value.as_string())
        {
            now = unix_time.parse().unwrap_or_else(|error: std::num::ParseIntError| panic!("{error}"));
        }

        let interval_seconds = self.refresh_interval();
        let mut history_size = 0usize;
        if self.history_enabled() {
            history_size = self.history_size();
        }

        let mut key = StmtDigestKey::new();

        // Using a global lock here instead of fine-grained locks because the
        // critical sections are very short and layered locks contended badly.
        let mut inner = self.inner.write().unwrap();

        // Decide userForKey under the lock so SetGroupByUser's flag flip +
        // Clear is atomic w.r.t. AddStatement; otherwise a post-clear insert
        // could land under the wrong grouping mode.
        let user_for_key = if self.opt_group_by_user.load(Ordering::SeqCst) {
            sei.user.as_str()
        } else {
            ""
        };
        key.init(
            &sei.schema_name,
            &sei.digest,
            &sei.prev_sql_digest,
            &sei.plan_digest,
            &sei.resource_group_name,
            user_for_key,
        );

        // Check again. Statements could be added before disabling the flag and
        // after Clear().
        if !self.enabled() {
            return;
        }
        if sei.is_internal && !self.enabled_internal() {
            return;
        }

        if inner.begin_time_for_cur_interval + interval_seconds <= now {
            // `beginTimeForCurInterval` is a multiple of intervalSeconds, so
            // that when the interval is a multiple of 60 (or 600, 1800, 3600,
            // etc), begin time shows 'XX:XX:00', not 'XX:XX:01'~'XX:XX:59'.
            inner.begin_time_for_cur_interval = now / interval_seconds * interval_seconds;
                self.map_gen.fetch_add(1, Ordering::Release);
            self.current_window_evicted_count.store(0, Ordering::SeqCst);
        }

        let begin_time = inner.begin_time_for_cur_interval;
        let summary = match inner.summary_map.get(&key) {
            Some(value) => Arc::clone(value),
            None => {
                // Lazy initialize it to release ssMap.mutex ASAP.
                let summary = Arc::new(Mutex::new(StmtSummaryByDigest {
                    // Go initializes `isInternal` from the first statement;
                    // subsequent statements narrow it with logical AND.
                    is_internal: sei.is_internal,
                    ..StmtSummaryByDigest::default()
                }));
                inner.summary_map.put(key, Arc::clone(&summary));
                summary
            }
        };
        {
            let mut summary = summary.lock().unwrap();
            if summary.initialized {
                summary.is_internal = summary.is_internal && sei.is_internal;
            }
            summary.add(sei, begin_time, interval_seconds, history_size);
        }
        self.update_metrics_locked(&inner);
    }

    /// Fast-path `AddStatement` that updates an existing active bucket from
    /// borrowed metrics and only invokes `build_full` when creating a new
    /// digest bucket or rolling into a new summary interval.
    pub fn add_statement_lazy(
        &self,
        fast: &StmtExecFastUpdate<'_>,
        build_full: impl FnOnce() -> StmtExecInfo,
    ) {
        if !self.enabled() || (fast.is_internal && !self.enabled_internal()) {
            return;
        }
        let mut now = unix_now();
        if let Some(unix_time) = tidb_failpoint::eval(
            "github.com/pingcap/tidb/pkg/util/stmtsummary/mockTimeForStatementsSummary",
        )
        .and_then(|value| value.as_string())
        {
            now = unix_time
                .parse()
                .unwrap_or_else(|error: std::num::ParseIntError| panic!("{error}"));
        }

        let interval_seconds = self.refresh_interval();
        let history_size = if self.history_enabled() {
            self.history_size()
        } else {
            0
        };

        let group_by_user = self.opt_group_by_user.load(Ordering::Acquire);
        let user_for_key = if group_by_user { fast.user } else { "" };
        let map_id = self.map_id;
        let cur_gen = self.map_gen.load(Ordering::Acquire);
        #[inline]
        fn mix_bytes(mut h: u64, bytes: &[u8]) -> u64 {
            const K: u64 = 0x9e37_79b9_7f4a_7c15;
            h = (h ^ (bytes.len() as u64)).wrapping_mul(K);
            if bytes.len() >= 16 {
                let head = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
                let tail = u64::from_ne_bytes(bytes[bytes.len() - 8..].try_into().unwrap());
                h = (h ^ head).wrapping_mul(K);
                h = (h ^ tail).wrapping_mul(K);
            } else {
                for &b in bytes {
                    h = (h ^ u64::from(b)).wrapping_mul(K);
                }
            }
            h
        }
        let key_hash = {
            let mut h = map_id.wrapping_mul(0x517c_c1b7_2722_0a95);
            h = mix_bytes(h, fast.digest.as_bytes());
            h = mix_bytes(h, fast.plan_digest.as_bytes());
            h = mix_bytes(h, fast.prev_sql_digest.as_bytes());
            h = mix_bytes(h, fast.schema_name.as_bytes());
            h = mix_bytes(h, fast.resource_group_name.as_bytes());
            h = mix_bytes(h, user_for_key.as_bytes());
            h ^ (h >> 32)
        };
        const TLS_SLOTS: usize = 128;
        const TLS_MASK: usize = TLS_SLOTS - 1;
        let slot0 = (key_hash as usize) & TLS_MASK;
        let slot1 = slot0 ^ 1;
        struct TlsSummaryEntry {
            key_hash: u64,
            map_id: u64,
            gen: u64,
            begin_time: i64,
            schema: String,
            digest: String,
            prev_digest: String,
            plan_digest: String,
            rg: String,
            user: String,
            summary: Arc<Mutex<StmtSummaryByDigest>>,
        }
        thread_local! {
            static TLS_SUMMARY_CACHE: std::cell::RefCell<Box<[Option<TlsSummaryEntry>]>> =
                std::cell::RefCell::new((0..TLS_SLOTS).map(|_| None).collect::<Vec<_>>().into_boxed_slice());
            static REUSABLE_DIGEST_KEY: std::cell::RefCell<StmtDigestKey> =
                std::cell::RefCell::new(StmtDigestKey::new());
        }
        let tls_hit = TLS_SUMMARY_CACHE.with(|cell| {
            let cache = cell.borrow();
            for idx in [slot0, slot1] {
                if let Some(entry) = &cache[idx] {
                    if entry.key_hash == key_hash
                        && entry.map_id == map_id
                        && entry.gen == cur_gen
                        && entry.begin_time <= now
                        && entry.begin_time + interval_seconds > now
                        && entry.digest.as_str() == fast.digest
                        && entry.plan_digest.as_str() == fast.plan_digest
                        && entry.prev_digest.as_str() == fast.prev_sql_digest
                        && entry.schema.as_str() == fast.schema_name
                        && entry.rg.as_str() == fast.resource_group_name
                        && entry.user.as_str() == user_for_key
                    {
                        let mut guard = entry.summary.lock().unwrap();
                        if guard.try_add_fast(fast, entry.begin_time, interval_seconds, history_size) {
                            return true;
                        }
                        break;
                    }
                }
            }
            false
        });
        if tls_hit {
            return;
        }
        let mut cache_in_tls = false;
        let lookup = REUSABLE_DIGEST_KEY.with(|cell| {
            let mut key = cell.borrow_mut();
            key.init(
                fast.schema_name,
                fast.digest,
                fast.prev_sql_digest,
                fast.plan_digest,
                fast.resource_group_name,
                user_for_key,
            );
            // Steady-state shared read fast path: avoids global write-lock
            // contention when the interval has not rolled over, grouping mode
            // has not flipped, and the LRU cache is below capacity (so peek
            // cannot change eviction order).
            {
                let inner = self.inner.read().unwrap();
                if !self.enabled() {
                    return None;
                }
                if fast.is_internal && !self.enabled_internal() {
                    return None;
                }
                let grouping_unchanged =
                    self.opt_group_by_user.load(Ordering::Acquire) == group_by_user;
                let rolled = inner.begin_time_for_cur_interval + interval_seconds <= now;
                if grouping_unchanged
                    && !rolled
                    && inner.summary_map.size() < self.max_stmt_count()
                {
                    if let Some(summary) = inner.summary_map.peek(&*key) {
                        cache_in_tls = true;
                        return Some((
                            Some(Arc::clone(summary)),
                            inner.begin_time_for_cur_interval,
                        ));
                    }
                }
            }
            let mut inner = self.inner.write().unwrap();
            if !self.enabled() {
                return None;
            }
            if fast.is_internal && !self.enabled_internal() {
                return None;
            }
            let actual_group_by_user = self.opt_group_by_user.load(Ordering::SeqCst);
            if actual_group_by_user != group_by_user {
                let refreshed_user = if actual_group_by_user { fast.user } else { "" };
                key.init(
                    fast.schema_name,
                    fast.digest,
                    fast.prev_sql_digest,
                    fast.plan_digest,
                    fast.resource_group_name,
                    refreshed_user,
                );
            }
            let rolled = inner.begin_time_for_cur_interval + interval_seconds <= now;
            if rolled {
                inner.begin_time_for_cur_interval = now / interval_seconds * interval_seconds;
                self.map_gen.fetch_add(1, Ordering::Release);
                self.current_window_evicted_count.store(0, Ordering::SeqCst);
                self.update_metrics_locked(&inner);
            }
            let begin_time = inner.begin_time_for_cur_interval;
            let summary = inner.summary_map.get(&*key).map(Arc::clone);
            Some((summary, begin_time))
        });
        let Some((existing_summary, begin_time)) = lookup else {
            return;
        };

        if let Some(summary) = existing_summary {
            let fast_ok = {
                let mut guard = summary.lock().unwrap();
                guard.try_add_fast(fast, begin_time, interval_seconds, history_size)
            };
            if fast_ok {
                if cache_in_tls {
                    let post_gen = self.map_gen.load(Ordering::Acquire);
                    if post_gen == cur_gen {
                        TLS_SUMMARY_CACHE.with(|cell| {
                            let mut cache = cell.borrow_mut();
                            let target = if cache[slot0]
                                .as_ref()
                                .map_or(true, |e| {
                                    (e.map_id == map_id && e.gen != post_gen)
                                        || (e.key_hash == key_hash
                                            && e.map_id == map_id
                                            && e.digest.as_str() == fast.digest
                                            && e.plan_digest.as_str() == fast.plan_digest
                                            && e.prev_digest.as_str() == fast.prev_sql_digest)
                                })
                            {
                                slot0
                            } else {
                                slot1
                            };
                            cache[target] = Some(TlsSummaryEntry {
                                key_hash,
                                map_id,
                                gen: post_gen,
                                begin_time,
                                schema: fast.schema_name.to_owned(),
                                digest: fast.digest.to_owned(),
                                prev_digest: fast.prev_sql_digest.to_owned(),
                                plan_digest: fast.plan_digest.to_owned(),
                                rg: fast.resource_group_name.to_owned(),
                                user: user_for_key.to_owned(),
                                summary,
                            });
                        });
                    }
                }
                return;
            }
        }
        let full = build_full();
        self.add_statement(&full);
    }

    /// Go `(*stmtSummaryByDigestMap).Clear`: removes all statement summaries.
    pub fn clear(&self) {
        let mut inner = self.inner.write().unwrap();
        self.clear_locked(&mut inner);
    }

    /// Go `(*stmtSummaryByDigestMap).clearLocked`.
    fn clear_locked(&self, inner: &mut MapInner) {
        self.map_gen.fetch_add(1, Ordering::Release);
        inner.summary_map.delete_all();
        self.other.lock().unwrap().clear();
        inner.begin_time_for_cur_interval = 0;
        self.current_window_evicted_count.store(0, Ordering::SeqCst);
        self.update_metrics_locked(inner);
    }

    /// Go `(*stmtSummaryByDigestMap).clearInternal`: removes all statement
    /// summaries which are internal summaries.
    pub fn clear_internal(&self) {
        let mut inner = self.inner.write().unwrap();
        // Snapshot keys and values without calling `get`: Go's `Peek` keeps
        // the LRU order unchanged while the record mutex protects
        // `isInternal` from concurrent AddStatement updates.
        let hashes: Vec<Vec<u8>> = inner
            .summary_map
            .keys()
            .into_iter()
            .zip(inner.summary_map.values())
            .filter_map(|(key, summary)| {
                summary
                    .lock()
                    .unwrap()
                    .is_internal
                    .then(|| key.hash().to_vec())
            })
            .collect();
        for hash in hashes {
            self.map_gen.fetch_add(1, Ordering::Release);
            inner.summary_map.delete(hash.as_slice());
        }
        self.update_metrics_locked(&inner);
    }

    /// Go `(*stmtSummaryByDigestMap).clearHistory`: removes history for all
    /// statement summaries, leaving only the current interval.
    pub fn clear_history(&self) {
        let values: Vec<Arc<Mutex<StmtSummaryByDigest>>> = {
            let inner = self.inner.read().unwrap();
            inner.summary_map.values().into_iter().cloned().collect()
        };

        for value in values {
            let mut ssbd = value.lock().unwrap();
            if let Some(back) = ssbd.history.back().map(Arc::clone) {
                let mut new_history = VecDeque::new();
                new_history.push_back(back);
                ssbd.history = new_history;
            }
        }
    }

    /// Go `(*stmtSummaryByDigestMap).SetEnabled`.
    pub fn set_enabled(&self, value: bool) {
        // `optEnabled` and the map don't need to be strictly atomically
        // updated.
        self.opt_enabled.store(value, Ordering::SeqCst);
        self.map_gen.fetch_add(1, Ordering::Release);
        if !value {
            self.clear();
        }
    }

    /// Go `(*stmtSummaryByDigestMap).Enabled`.
    pub fn enabled(&self) -> bool {
        self.opt_enabled.load(Ordering::SeqCst)
    }

    /// Go `(*stmtSummaryByDigestMap).SetEnabledInternalQuery`.
    pub fn set_enabled_internal_query(&self, value: bool) {
        self.opt_enable_internal_query
            .store(value, Ordering::SeqCst);
        if !value {
            self.clear_internal();
        }
    }

    /// Go `(*stmtSummaryByDigestMap).EnabledInternal`.
    pub fn enabled_internal(&self) -> bool {
        self.opt_enable_internal_query.load(Ordering::SeqCst)
    }

    /// Go `(*stmtSummaryByDigestMap).SetHistoryEnabled`: when history is
    /// disabled, any existing history is cleared.
    pub fn set_history_enabled(&self, value: bool) {
        self.opt_history_enabled.store(value, Ordering::SeqCst);
        if !value {
            self.clear_history();
        }
    }

    /// Go `(*stmtSummaryByDigestMap).historyEnabled`.
    pub fn history_enabled(&self) -> bool {
        self.opt_history_enabled.load(Ordering::SeqCst)
    }

    /// Go `(*stmtSummaryByDigestMap).SetRefreshInterval`.
    pub fn set_refresh_interval(&self, value: i64) {
        self.opt_refresh_interval.store(value, Ordering::SeqCst);
        self.map_gen.fetch_add(1, Ordering::Release);
    }

    /// Go `(*stmtSummaryByDigestMap).refreshInterval`.
    pub fn refresh_interval(&self) -> i64 {
        self.opt_refresh_interval.load(Ordering::SeqCst)
    }

    /// Go `(*stmtSummaryByDigestMap).SetHistorySize`.
    pub fn set_history_size(&self, value: i32) {
        self.opt_history_size.store(value, Ordering::SeqCst);
    }

    /// Go `(*stmtSummaryByDigestMap).historySize`.
    pub fn history_size(&self) -> usize {
        self.opt_history_size.load(Ordering::SeqCst).max(0) as usize
    }

    /// Go `(*stmtSummaryByDigestMap).SetGroupByUser`: switching the flag clears
    /// existing data because existing rows were aggregated under a different
    /// grouping key.
    pub fn set_group_by_user(&self, value: bool) {
        // Hold the lock across the flag flip and clear so add_statement (which
        // reads the flag under the same lock) cannot insert a record with the
        // old grouping mode after the clear completes.
        let mut inner = self.inner.write().unwrap();
        if self.opt_group_by_user.load(Ordering::SeqCst) == value {
            return;
        }
        self.opt_group_by_user.store(value, Ordering::SeqCst);
        self.map_gen.fetch_add(1, Ordering::Release);
        self.clear_locked(&mut inner);
    }

    /// Go `(*stmtSummaryByDigestMap).GroupByUser`.
    pub fn group_by_user(&self) -> bool {
        self.opt_group_by_user.load(Ordering::SeqCst)
    }

    /// Go `(*stmtSummaryByDigestMap).SetMaxStmtCount`.
    pub fn set_max_stmt_count(&self, value: u32) -> Result<(), InvalidCapacity> {
        self.opt_max_stmt_count.store(value, Ordering::SeqCst);
        self.map_gen.fetch_add(1, Ordering::Release);

        let mut inner = self.inner.write().unwrap();
        let result = inner.summary_map.set_capacity(value as usize);
        self.update_metrics_locked(&inner);
        result
    }

    /// Go `(*stmtSummaryByDigestMap).maxStmtCount`.
    pub fn max_stmt_count(&self) -> usize {
        self.opt_max_stmt_count.load(Ordering::SeqCst) as usize
    }

    /// Go `(*stmtSummaryByDigestMap).updateMetricsLocked`.
    fn update_metrics_locked(&self, inner: &MapInner) {
        self.metrics.set_window_metrics(
            inner.summary_map.size() as f64,
            self.current_window_evicted_count.load(Ordering::SeqCst) as f64,
        );
    }

    /// Go `(*stmtSummaryByDigestMap).SetMaxSQLLength`.
    pub fn set_max_sql_length(&self, value: i32) {
        self.opt_max_sql_length.store(value, Ordering::SeqCst);
    }

    /// Go `(*stmtSummaryByDigestMap).maxSQLLength`.
    pub fn max_sql_length(&self) -> usize {
        self.opt_max_sql_length.load(Ordering::SeqCst).max(0) as usize
    }

    /// Go's direct test writes to `ssMap.beginTimeForCurInterval`.
    pub fn set_begin_time_for_cur_interval(&self, value: i64) {
        self.inner.write().unwrap().begin_time_for_cur_interval = value;
        self.map_gen.fetch_add(1, Ordering::Release);
    }

    /// Go's direct test reads of `ssMap.beginTimeForCurInterval`.
    pub fn begin_time_for_cur_interval(&self) -> i64 {
        self.inner.read().unwrap().begin_time_for_cur_interval
    }

    /// Go's `ssMap.summaryMap.Size()`.
    pub fn summary_map_size(&self) -> usize {
        self.inner.read().unwrap().summary_map.size()
    }

    /// Go's `ssMap.summaryMap.Get(key)`.
    #[must_use]
    pub fn summary_map_get(&self, key: &StmtDigestKey) -> Option<Arc<Mutex<StmtSummaryByDigest>>> {
        self.inner.write().unwrap().summary_map.get(key).cloned()
    }

    /// Go's `ssMap.summaryMap.Values()`, in most-recently-used order.
    pub fn summary_map_values(&self) -> Vec<Arc<Mutex<StmtSummaryByDigest>>> {
        self.inner
            .read()
            .unwrap()
            .summary_map
            .values()
            .into_iter()
            .cloned()
            .collect()
    }
}

/// Go's `time.Now().Unix()`.
fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Go `formatSQL`: truncates SQL to `maxSQLLength`.
///
/// Go slices raw bytes; this truncates at the nearest UTF-8 boundary at or
/// below the limit, and reports Go's byte length.
pub fn format_sql(sql: &str) -> String {
    let max_sql_length = STMT_SUMMARY_BY_DIGEST_MAP.max_sql_length();
    let length = sql.len();
    if length > max_sql_length {
        let mut end = max_sql_length;
        while end > 0 && !sql.is_char_boundary(end) {
            end -= 1;
        }
        return format!("{}(len:{length})", &sql[..end]);
    }
    // Go calls strings.Clone so the result never pins the source buffer.
    sql.to_owned()
}

/// Go `formatBackoffTypes`: formats the backoff-type map to a string or nil.
#[must_use]
pub fn format_backoff_types(backoff_map: &HashMap<String, i64>) -> Option<String> {
    if backoff_map.is_empty() {
        return None;
    }

    let mut backoff_array: Vec<(&str, i64)> = backoff_map
        .iter()
        .map(|(backoff_type, count)| (backoff_type.as_str(), *count))
        .collect();
    backoff_array.sort_by_key(|stat| std::cmp::Reverse(stat.1));

    let mut buffer = String::new();
    for (index, stat) in backoff_array.iter().enumerate() {
        buffer.push_str(&format!("{}:{}", stat.0, stat.1));
        if index < backoff_array.len() - 1 {
            buffer.push(',');
        }
    }
    Some(buffer)
}

/// Go `avgInt`.
pub fn avg_int(sum: i64, count: i64) -> i64 {
    if count > 0 {
        sum / count
    } else {
        0
    }
}

/// Go `avgFloat`.
pub fn avg_float(sum: i64, count: i64) -> f64 {
    if count > 0 {
        sum as f64 / count as f64
    } else {
        0.0
    }
}

/// Go `avgFloat4Uint`.
pub fn avg_float_4_uint(sum: u64, count: i64) -> f64 {
    if count > 0 {
        sum as f64 / count as f64
    } else {
        0.0
    }
}

/// Go `avgSumFloat`.
pub fn avg_sum_float(sum: f64, count: i64) -> f64 {
    if count > 0 {
        sum / count as f64
    } else {
        0.0
    }
}

/// Go `convertEmptyToNil`.
#[must_use]
pub fn convert_empty_to_nil(str: &str) -> Option<&str> {
    if str.is_empty() {
        None
    } else {
        Some(str)
    }
}

#[cfg(test)]
#[path = "statement_summary_tests.rs"]
pub(crate) mod tests;


#[cfg(test)]
mod fast_update_tests {
    use super::*;

    #[test]
    fn add_statement_lazy_matches_add_statement_and_skips_cold_builder_on_hit() {
        let map = StmtSummaryByDigestMap::new();
        map.clear();
        map.set_enabled(true);
        map.set_refresh_interval(1800);
        map.set_history_size(24);

        let mut first = crate::statement_summary::tests::generate_any_exec_info();
        first.schema_name = "sbtest".to_owned();
        first.digest = "abcd1234".to_owned();
        first.plan_digest = "plan5678".to_owned();
        first.user = "root".to_owned();
        first.total_latency = Duration::from_millis(3);
        first.result_rows = 1;
        first.succeed = true;
        first.plan_in_cache = true;
        first.start_time = Utc::now();

        let fast1 = StmtExecFastUpdate {
            schema_name: &first.schema_name,
            digest: &first.digest,
            prev_sql_digest: &first.prev_sql_digest,
            plan_digest: &first.plan_digest,
            resource_group_name: &first.resource_group_name,
            user: &first.user,
            is_internal: first.is_internal,
            succeed: first.succeed,
            warning_count: 0,
            affected_rows: 0,
            total_latency: first.total_latency,
            parse_latency: first.parse_latency,
            compile_latency: first.compile_latency,
            cop_tasks: None,
            exec_detail: &first.exec_detail,
            plan_in_cache: first.plan_in_cache,
            plan_cache_unqualified: "",
            plan_in_binding: false,
            mem_max: 0,
            mem_arbitration: 0.0,
            disk_max: 0,
            start_time: first.start_time,
            exec_retry_count: 0,
            exec_retry_time: Duration::ZERO,
            result_rows: first.result_rows,
            tikv_exec_details: None,
            write_sql_resp_duration: Duration::ZERO,
            cpu_usages: first.cpu_usages,
            ru_detail: None,
            total_ru_v2: 0.0,
            storage_kv: true,
            storage_mpp: false,
        };
        let mut build_calls = 0usize;
        map.add_statement_lazy(&fast1, || {
            build_calls += 1;
            let mut info = crate::statement_summary::tests::generate_any_exec_info();
            info.schema_name = "sbtest".to_owned();
            info.digest = "abcd1234".to_owned();
            info.plan_digest = "plan5678".to_owned();
            info.user = "root".to_owned();
            info.total_latency = Duration::from_millis(3);
            info.result_rows = 1;
            info.succeed = true;
            info.plan_in_cache = true;
            info.start_time = fast1.start_time;
            info
        });
        assert_eq!(build_calls, 1, "first insert must build full StmtExecInfo");

        let second_start = Utc::now();
        let fast2 = StmtExecFastUpdate {
            total_latency: Duration::from_millis(7),
            result_rows: 2,
            start_time: second_start,
            ..fast1
        };
        map.add_statement_lazy(&fast2, || {
            build_calls += 1;
            panic!("cold builder must not run on existing bucket hit");
        });
        assert_eq!(build_calls, 1, "bucket hit must not call cold builder");

        let inner = map.inner.read().unwrap();
        assert_eq!(inner.summary_map.size(), 1);
        let entry = inner.summary_map.values().into_iter().next().unwrap();
        let guard = entry.lock().unwrap();
        assert_eq!(guard.cumulative.exec_count, 2);
        assert_eq!(guard.cumulative.sum_latency, Duration::from_millis(10));
        assert_eq!(guard.cumulative.max_latency, Duration::from_millis(7));
        assert_eq!(guard.cumulative.min_latency, Duration::from_millis(3));
        assert_eq!(guard.cumulative.sum_result_rows, 3);
        assert_eq!(guard.cumulative.plan_cache_hits, 2);
        assert!(guard.cumulative.auth_users.contains("root"));
    }
}

#[cfg(test)]
mod tls_map_id_tests {
    use super::*;

    fn make_full(schema: &str, digest: &str, start_time: DateTime<Utc>) -> StmtExecInfo {
        let mut full = crate::statement_summary::tests::generate_any_exec_info();
        full.schema_name = schema.to_owned();
        full.digest = digest.to_owned();
        full.prev_sql_digest.clear();
        full.plan_digest = "p1".to_owned();
        full.resource_group_name = "default".to_owned();
        full.user = "root".to_owned();
        full.is_internal = false;
        full.succeed = true;
        full.total_latency = Duration::from_micros(50);
        full.result_rows = 1;
        full.plan_in_cache = true;
        full.start_time = start_time;
        full
    }

    #[test]
    fn tls_cache_isolates_distinct_maps() {
        let start_time = Utc::now();
        let exec_detail = ExecDetails::default();
        let fast = StmtExecFastUpdate {
            schema_name: "test",
            digest: "d1",
            prev_sql_digest: "",
            plan_digest: "p1",
            resource_group_name: "default",
            user: "root",
            is_internal: false,
            succeed: true,
            warning_count: 0,
            affected_rows: 0,
            total_latency: Duration::from_micros(50),
            parse_latency: Duration::ZERO,
            compile_latency: Duration::ZERO,
            cop_tasks: None,
            exec_detail: &exec_detail,
            plan_in_cache: true,
            plan_cache_unqualified: "",
            plan_in_binding: false,
            mem_max: 0,
            mem_arbitration: 0.0,
            disk_max: 0,
            start_time,
            exec_retry_count: 0,
            exec_retry_time: Duration::ZERO,
            result_rows: 1,
            tikv_exec_details: None,
            write_sql_resp_duration: Duration::ZERO,
            cpu_usages: CpuUsages::default(),
            ru_detail: None,
            total_ru_v2: 0.0,
            storage_kv: false,
            storage_mpp: false,
        };
        let map1 = Box::new(StmtSummaryByDigestMap::new());
        map1.clear();
        map1.set_enabled(true);
        map1.set_refresh_interval(1800);
        map1.set_history_size(24);
        map1.add_statement_lazy(&fast, || make_full("test", "d1", start_time));
        map1.add_statement_lazy(&fast, || panic!("second call on map1 should hit TLS cache"));
        assert_eq!(map1.inner.read().unwrap().summary_map.size(), 1);
        drop(map1);

        // Even if map2 reuses map1's heap address, monotonic map_id prevents a stale TLS hit.
        let map2 = Box::new(StmtSummaryByDigestMap::new());
        map2.clear();
        map2.set_enabled(true);
        map2.set_refresh_interval(1800);
        map2.set_history_size(24);
        let mut built = 0usize;
        map2.add_statement_lazy(&fast, || {
            built += 1;
            make_full("test", "d1", start_time)
        });
        assert_eq!(built, 1, "new map must miss stale TLS entry from dropped map");
        assert_eq!(map2.inner.read().unwrap().summary_map.size(), 1);
    }
}

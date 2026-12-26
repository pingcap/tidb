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

//! Go `pkg/util/stmtsummary/reader.go`.

use tidb_execdetails::exec_details::{duration_nanos_i64};
use std::collections::HashSet;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use chrono::{DateTime, TimeZone};
use tidb_datatype::{core_time_from_datetime, Datum, SessionTimeZone, Time, TimeType};
use tidb_hack::raw_bytes::str_to_bytes;
use tidb_model::ColumnInfo;
use tidb_parser::auth::UserIdentity;

use crate::statement_summary::{
    avg_float, avg_float_4_uint, avg_int, avg_sum_float, convert_empty_to_nil, format_backoff_types,
    StmtSummaryByDigest, StmtSummaryByDigestElement, StmtSummaryByDigestMap, StmtSummaryStats,
    STMT_SUMMARY_BY_DIGEST_MAP,
};

/// Go `stmtSummaryReader`: reads the statement summaries data and converts it
/// to `[]types.Datum` rows.
///
/// Go holds `ssMap *stmtSummaryByDigestMap`, which
/// [`NewStmtSummaryReader`](StmtSummaryReader::new) points at the global
/// [`STMT_SUMMARY_BY_DIGEST_MAP`]; the borrow makes the same aliasing explicit,
/// and the field stays public because Go's tests reassign it.
pub struct StmtSummaryReader<'a> {
    /// Go `user`.
    pub user: Option<UserIdentity>,
    /// Go `hasProcessPriv`: if the user has the `PROCESS` privilege, they can
    /// read all the statements.
    pub has_process_priv: bool,
    /// Go `columns`.
    columns: Vec<ColumnInfo>,
    /// Go `instanceAddr`.
    instance_addr: String,
    /// Go `ssMap`.
    pub ss_map: &'a StmtSummaryByDigestMap,
    /// Go `columnValueFactories`.
    column_value_factories: Vec<ColumnValueFactory>,
    /// Go `checker`.
    checker: Option<StmtSummaryChecker>,
    /// Go `tz *time.Location`.
    tz: SessionTimeZone,
    /// The viewer's keyspace on a node serving several keyspaces: only its
    /// summaries are read, and the evicted rollup (every keyspace's) is not.
    keyspace: Option<String>,
}

impl std::fmt::Debug for StmtSummaryReader<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StmtSummaryReader")
            .field("user", &self.user)
            .field("has_process_priv", &self.has_process_priv)
            .field("columns", &self.column_names())
            .field("instance_addr", &self.instance_addr)
            .field("checker", &self.checker)
            .field("tz", &self.tz)
            .finish_non_exhaustive()
    }
}

impl StmtSummaryReader<'static> {
    /// Go `NewStmtSummaryReader`: returns a new statement summaries reader.
    /// `keyspace` is the viewer's on a node serving several keyspaces: the
    /// reader reads only its summaries, without the evicted rollup, which
    /// sums every keyspace's (design §6.8); `None` reads every summary, as
    /// Go does.
    ///
    /// # Panics
    ///
    /// Go panics when a column has no registered factory; so does this.
    pub fn new(
        user: Option<UserIdentity>,
        has_process_priv: bool,
        cols: Vec<ColumnInfo>,
        instance_addr: String,
        tz: SessionTimeZone,
        keyspace: Option<String>,
    ) -> Self {
        // initialize column value factories.
        let column_value_factories = cols
            .iter()
            .map(|col| {
                column_value_factory(col.name.original()).unwrap_or_else(|| {
                    panic!(
                        "should never happen, should register new column {} into columnValueFactoryMap",
                        col.name.original()
                    )
                })
            })
            .collect();
        Self {
            user,
            has_process_priv,
            columns: cols,
            instance_addr,
            ss_map: &STMT_SUMMARY_BY_DIGEST_MAP,
            column_value_factories,
            checker: None,
            tz,
            keyspace,
        }
    }
}

impl StmtSummaryReader<'_> {
    /// The `Name.O` of every column this reader was built for.
    pub fn column_names(&self) -> Vec<&str> {
        self.columns.iter().map(|col| col.name.original()).collect()
    }

    /// Go `(*stmtSummaryReader).SetChecker`.
    pub fn set_checker(&mut self, checker: Option<StmtSummaryChecker>) {
        self.checker = checker;
    }

    /// Whether `ssbd` is outside the reader's keyspace.
    fn is_other_keyspace(&self, ssbd: &StmtSummaryByDigest) -> bool {
        self.keyspace.as_ref().is_some_and(|keyspace| *keyspace != ssbd.keyspace_name)
    }

    /// Go `(*stmtSummaryReader).GetStmtSummaryCumulativeRows`: gets statement
    /// summary rows with cumulative metrics.
    ///
    /// Go takes `ssMap`'s lock once around reading `summaryMap.Values()`; the
    /// ported map exposes that read as its own locked accessor, so the lock is
    /// taken and released inside the call.
    pub fn get_stmt_summary_cumulative_rows(&self) -> Vec<Vec<Datum>> {
        let values = self.ss_map.summary_map_values();

        let mut rows = Vec::with_capacity(values.len());
        for value in &values {
            let ssbd = value.lock().unwrap();
            if self.is_other_keyspace(&ssbd) {
                continue;
            }
            if let Some(checker) = &self.checker {
                if !checker.is_digest_valid(&ssbd.digest) {
                    continue;
                }
            }
            if let Some(record) = self.get_stmt_by_digest_cumulative_row(&ssbd) {
                rows.push(record);
            }
        }
        rows
    }

    /// Go `(*stmtSummaryReader).GetStmtSummaryCurrentRows`: gets all current
    /// statement summaries rows.
    ///
    /// Go reads `summaryMap.Values()`, `beginTimeForCurInterval` and `other`
    /// under one `ssMap` lock; here each is its own locked accessor, so a
    /// concurrent `AddStatement` can interleave between them.
    pub fn get_stmt_summary_current_rows(&self) -> Vec<Vec<Datum>> {
        let values = self.ss_map.summary_map_values();
        let begin_time = self.ss_map.begin_time_for_cur_interval();

        let mut rows = Vec::with_capacity(values.len());
        for value in &values {
            {
                let ssbd = value.lock().unwrap();
                if self.is_other_keyspace(&ssbd) {
                    continue;
                }
                if let Some(checker) = &self.checker {
                    if !checker.is_digest_valid(&ssbd.digest) {
                        continue;
                    }
                }
            }
            if let Some(record) = self.get_stmt_by_digest_row(value, begin_time) {
                rows.push(record);
            }
        }
        if self.checker.is_none() && self.keyspace.is_none() {
            if let Some(other_datum) = self.get_stmt_evicted_other_row(begin_time) {
                rows.push(other_datum);
            }
        }
        rows
    }

    /// Go `(*stmtSummaryReader).GetStmtSummaryHistoryRows`: gets all history
    /// statement summaries rows.
    pub fn get_stmt_summary_history_rows(&self) -> Vec<Vec<Datum>> {
        let values = self.ss_map.summary_map_values();

        let history_size = self.ss_map.history_size();
        let mut rows = Vec::with_capacity(values.len() * history_size);
        for value in &values {
            if self.is_other_keyspace(&value.lock().unwrap()) {
                continue;
            }
            rows.extend(self.get_stmt_by_digest_history_row(value, history_size));
        }

        if self.checker.is_none() && self.keyspace.is_none() {
            rows.extend(self.get_stmt_evicted_other_history_row(history_size));
        }
        rows
    }

    /// Go `(*stmtSummaryReader).isAuthed`.
    fn is_authed(&self, ss_stats: &StmtSummaryStats) -> bool {
        match &self.user {
            Some(user) if !self.has_process_priv => ss_stats.auth_users.contains(&user.username),
            _ => true,
        }
    }

    /// Go `(*stmtSummaryReader).getStmtByDigestCumulativeRow`.
    ///
    /// Go locks `ssbd` here; the caller already holds that lock, because the
    /// digest string it filters on lives behind the same mutex.
    fn get_stmt_by_digest_cumulative_row(&self, ssbd: &StmtSummaryByDigest) -> Option<Vec<Datum>> {
        let cumulative = ssbd.cumulative();
        if !self.is_authed(&cumulative) {
            return None;
        }

        Some(
            self.column_value_factories
                .iter()
                .map(|factory| factory(self, None, Some(ssbd), &cumulative))
                .collect(),
        )
    }

    /// Go `(*stmtSummaryReader).getStmtByDigestRow`.
    ///
    /// Go drops `ssbd`'s lock before locking the element and then reads
    /// `ssbd`'s immutable-after-init fields unlocked; here the `ssbd` guard is
    /// held across the element lock. The order (`ssbd` then element) is the one
    /// `AddStatement` already uses, so it introduces no new lock cycle.
    fn get_stmt_by_digest_row(
        &self,
        ssbd: &Arc<Mutex<StmtSummaryByDigest>>,
        begin_time_for_cur_interval: i64,
    ) -> Option<Vec<Datum>> {
        let ssbd = ssbd.lock().unwrap();
        if !ssbd.initialized {
            return None;
        }
        let ss_element = ssbd.history.back()?;
        let ss_element = ss_element.lock().unwrap();

        // `ssElement` is lazy expired, so expired elements could also be read.
        if ss_element.begin_time < begin_time_for_cur_interval {
            return None;
        }
        self.get_stmt_by_digest_element_row(&ss_element, &ssbd)
    }

    /// Go `(*stmtSummaryReader).getStmtByDigestElementRow`.
    ///
    /// Go locks `ssElement`; here the caller holds that lock and hands over a
    /// shared reference, exactly as `evicted.go`'s ported entry points do.
    fn get_stmt_by_digest_element_row(
        &self,
        ss_element: &StmtSummaryByDigestElement,
        ssbd: &StmtSummaryByDigest,
    ) -> Option<Vec<Datum>> {
        if !self.is_authed(&ss_element.stats) {
            return None;
        }

        Some(
            self.column_value_factories
                .iter()
                .map(|factory| factory(self, Some(ss_element), Some(ssbd), &ss_element.stats))
                .collect(),
        )
    }

    /// Go `(*stmtSummaryReader).getStmtByDigestHistoryRow`.
    fn get_stmt_by_digest_history_row(
        &self,
        ssbd: &Arc<Mutex<StmtSummaryByDigest>>,
        history_size: usize,
    ) -> Vec<Vec<Datum>> {
        // Collect all history summaries to an array.
        let ssbd = ssbd.lock().unwrap();
        let ss_elements = ssbd.collect_history_summaries(self.checker.as_ref(), history_size);

        let mut rows = Vec::with_capacity(ss_elements.len());
        for ss_element in &ss_elements {
            let ss_element = ss_element.lock().unwrap();
            if let Some(record) = self.get_stmt_by_digest_element_row(&ss_element, &ssbd) {
                rows.push(record);
            }
        }
        rows
    }

    /// Go `(*stmtSummaryReader).getStmtEvictedOtherRow`.
    ///
    /// Go reads `ssMap.other`, which is always the `evicted.go` rollup; a map
    /// built by [`StmtSummaryByDigestMap::new_stmt_summary_by_digest_map`] with a different sink
    /// has no rollup to read and yields no row. Evicted summaries are lazy
    /// expired just like regular summaries, so a rollup whose interval
    /// predates `begin_time_for_cur_interval` is not exposed (Go
    /// reader.go:214-220).
    fn get_stmt_evicted_other_row(&self, begin_time_for_cur_interval: i64) -> Option<Vec<Datum>> {
        let ssbde = self.ss_map.evicted()?;
        let ssbde = ssbde.lock().unwrap();
        let se_element = ssbde.history().back()?;
        if se_element.begin_time < begin_time_for_cur_interval {
            return None;
        }

        self.get_stmt_by_digest_element_row(
            &se_element.other_summary,
            &StmtSummaryByDigest::default(),
        )
    }

    /// Go `(*stmtSummaryReader).getStmtEvictedOtherHistoryRow`.
    fn get_stmt_evicted_other_history_row(&self, history_size: usize) -> Vec<Vec<Datum>> {
        // Collect all history summaries to an array.
        let Some(ssbde) = self.ss_map.evicted() else {
            return Vec::new();
        };
        let ssbde = ssbde.lock().unwrap();
        let se_elements = ssbde.collect_history_summaries(history_size);
        let mut rows = Vec::with_capacity(se_elements.len());

        let ssbd = StmtSummaryByDigest::default();
        for se_element in se_elements {
            if let Some(record) =
                self.get_stmt_by_digest_element_row(&se_element.other_summary, &ssbd)
            {
                rows.push(record);
            }
        }
        rows
    }
}

/// Go `stmtSummaryChecker`.
///
/// Go's `set.StringSet` narrows to a [`HashSet`].
#[derive(Clone, Debug, Default)]
pub struct StmtSummaryChecker {
    digests: HashSet<String>,
}

impl StmtSummaryChecker {
    /// Go `NewStmtSummaryChecker`: returns a new statement summaries checker.
    pub fn new(digests: HashSet<String>) -> Self {
        Self { digests }
    }

    /// Go `(*stmtSummaryChecker).isDigestValid`.
    pub fn is_digest_valid(&self, digest: &str) -> bool {
        self.digests.contains(digest)
    }
}

// Statements summary table column name.

/// Go `ClusterTableInstanceColumnNameStr`.
pub const CLUSTER_TABLE_INSTANCE_COLUMN_NAME_STR: &str = "INSTANCE";
/// Go `SummaryBeginTimeStr`.
pub const SUMMARY_BEGIN_TIME_STR: &str = "SUMMARY_BEGIN_TIME";
/// Go `SummaryEndTimeStr`.
pub const SUMMARY_END_TIME_STR: &str = "SUMMARY_END_TIME";
/// Go `StmtTypeStr`.
pub const STMT_TYPE_STR: &str = "STMT_TYPE";
/// Go `SchemaNameStr`.
pub const SCHEMA_NAME_STR: &str = "SCHEMA_NAME";
/// Go `DigestStr`.
pub const DIGEST_STR: &str = "DIGEST";
/// Go `DigestTextStr`.
pub const DIGEST_TEXT_STR: &str = "DIGEST_TEXT";
/// Go `TableNamesStr`.
pub const TABLE_NAMES_STR: &str = "TABLE_NAMES";
/// Go `IndexNamesStr`.
pub const INDEX_NAMES_STR: &str = "INDEX_NAMES";
/// Go `SampleUserStr`.
pub const SAMPLE_USER_STR: &str = "SAMPLE_USER";
/// Go `ExecCountStr`.
pub const EXEC_COUNT_STR: &str = "EXEC_COUNT";
/// Go `SumErrorsStr`.
pub const SUM_ERRORS_STR: &str = "SUM_ERRORS";
/// Go `SumWarningsStr`.
pub const SUM_WARNINGS_STR: &str = "SUM_WARNINGS";
/// Go `SumLatencyStr`.
pub const SUM_LATENCY_STR: &str = "SUM_LATENCY";
/// Go `MaxLatencyStr`.
pub const MAX_LATENCY_STR: &str = "MAX_LATENCY";
/// Go `MinLatencyStr`.
pub const MIN_LATENCY_STR: &str = "MIN_LATENCY";
/// Go `AvgLatencyStr`.
pub const AVG_LATENCY_STR: &str = "AVG_LATENCY";
/// Go `AvgParseLatencyStr`.
pub const AVG_PARSE_LATENCY_STR: &str = "AVG_PARSE_LATENCY";
/// Go `MaxParseLatencyStr`.
pub const MAX_PARSE_LATENCY_STR: &str = "MAX_PARSE_LATENCY";
/// Go `AvgCompileLatencyStr`.
pub const AVG_COMPILE_LATENCY_STR: &str = "AVG_COMPILE_LATENCY";
/// Go `MaxCompileLatencyStr`.
pub const MAX_COMPILE_LATENCY_STR: &str = "MAX_COMPILE_LATENCY";
/// Go `SumCopTaskNumStr`.
pub const SUM_COP_TASK_NUM_STR: &str = "SUM_COP_TASK_NUM";
/// Go `MaxCopProcessTimeStr`.
pub const MAX_COP_PROCESS_TIME_STR: &str = "MAX_COP_PROCESS_TIME";
/// Go `MaxCopProcessAddressStr`.
pub const MAX_COP_PROCESS_ADDRESS_STR: &str = "MAX_COP_PROCESS_ADDRESS";
/// Go `MaxCopWaitTimeStr`.
pub const MAX_COP_WAIT_TIME_STR: &str = "MAX_COP_WAIT_TIME";
/// Go `MaxCopWaitAddressStr`.
pub const MAX_COP_WAIT_ADDRESS_STR: &str = "MAX_COP_WAIT_ADDRESS";
/// Go `AvgProcessTimeStr`.
pub const AVG_PROCESS_TIME_STR: &str = "AVG_PROCESS_TIME";
/// Go `MaxProcessTimeStr`.
pub const MAX_PROCESS_TIME_STR: &str = "MAX_PROCESS_TIME";
/// Go `AvgWaitTimeStr`.
pub const AVG_WAIT_TIME_STR: &str = "AVG_WAIT_TIME";
/// Go `MaxWaitTimeStr`.
pub const MAX_WAIT_TIME_STR: &str = "MAX_WAIT_TIME";
/// Go `AvgBackoffTimeStr`.
pub const AVG_BACKOFF_TIME_STR: &str = "AVG_BACKOFF_TIME";
/// Go `MaxBackoffTimeStr`.
pub const MAX_BACKOFF_TIME_STR: &str = "MAX_BACKOFF_TIME";
/// Go `AvgTotalKeysStr`.
pub const AVG_TOTAL_KEYS_STR: &str = "AVG_TOTAL_KEYS";
/// Go `MaxTotalKeysStr`.
pub const MAX_TOTAL_KEYS_STR: &str = "MAX_TOTAL_KEYS";
/// Go `AvgProcessedKeysStr`.
pub const AVG_PROCESSED_KEYS_STR: &str = "AVG_PROCESSED_KEYS";
/// Go `MaxProcessedKeysStr`.
pub const MAX_PROCESSED_KEYS_STR: &str = "MAX_PROCESSED_KEYS";
/// Go `AvgRocksdbDeleteSkippedCountStr`.
pub const AVG_ROCKSDB_DELETE_SKIPPED_COUNT_STR: &str = "AVG_ROCKSDB_DELETE_SKIPPED_COUNT";
/// Go `MaxRocksdbDeleteSkippedCountStr`.
pub const MAX_ROCKSDB_DELETE_SKIPPED_COUNT_STR: &str = "MAX_ROCKSDB_DELETE_SKIPPED_COUNT";
/// Go `AvgRocksdbKeySkippedCountStr`.
pub const AVG_ROCKSDB_KEY_SKIPPED_COUNT_STR: &str = "AVG_ROCKSDB_KEY_SKIPPED_COUNT";
/// Go `MaxRocksdbKeySkippedCountStr`.
pub const MAX_ROCKSDB_KEY_SKIPPED_COUNT_STR: &str = "MAX_ROCKSDB_KEY_SKIPPED_COUNT";
/// Go `AvgRocksdbBlockCacheHitCountStr`.
pub const AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR: &str = "AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT";
/// Go `MaxRocksdbBlockCacheHitCountStr`.
pub const MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR: &str = "MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT";
/// Go `AvgRocksdbBlockReadCountStr`.
pub const AVG_ROCKSDB_BLOCK_READ_COUNT_STR: &str = "AVG_ROCKSDB_BLOCK_READ_COUNT";
/// Go `MaxRocksdbBlockReadCountStr`.
pub const MAX_ROCKSDB_BLOCK_READ_COUNT_STR: &str = "MAX_ROCKSDB_BLOCK_READ_COUNT";
/// Go `AvgRocksdbBlockReadByteStr`.
pub const AVG_ROCKSDB_BLOCK_READ_BYTE_STR: &str = "AVG_ROCKSDB_BLOCK_READ_BYTE";
/// Go `MaxRocksdbBlockReadByteStr`.
pub const MAX_ROCKSDB_BLOCK_READ_BYTE_STR: &str = "MAX_ROCKSDB_BLOCK_READ_BYTE";
/// Go `IAExecCountStr`.
pub const IA_EXEC_COUNT_STR: &str = "IA_EXEC_COUNT";
/// Go `AvgIARemoteReadSegmentCountStr`.
pub const AVG_IA_REMOTE_READ_SEGMENT_COUNT_STR: &str = "AVG_IA_REMOTE_READ_SEGMENT_COUNT";
/// Go `MaxIARemoteReadSegmentCountStr`.
pub const MAX_IA_REMOTE_READ_SEGMENT_COUNT_STR: &str = "MAX_IA_REMOTE_READ_SEGMENT_COUNT";
/// Go `AvgIARemoteReadSegmentSizeStr`.
pub const AVG_IA_REMOTE_READ_SEGMENT_SIZE_STR: &str = "AVG_IA_REMOTE_READ_SEGMENT_SIZE";
/// Go `MaxIARemoteReadSegmentSizeStr`.
pub const MAX_IA_REMOTE_READ_SEGMENT_SIZE_STR: &str = "MAX_IA_REMOTE_READ_SEGMENT_SIZE";
/// Go `AvgIARemoteReadSegmentWaitTimeStr`.
pub const AVG_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR: &str = "AVG_IA_REMOTE_READ_SEGMENT_WAIT_TIME";
/// Go `MaxIARemoteReadSegmentWaitTimeStr`.
pub const MAX_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR: &str = "MAX_IA_REMOTE_READ_SEGMENT_WAIT_TIME";
/// Go `AvgPrewriteTimeStr`.
pub const AVG_PREWRITE_TIME_STR: &str = "AVG_PREWRITE_TIME";
/// Go `MaxPrewriteTimeStr`.
pub const MAX_PREWRITE_TIME_STR: &str = "MAX_PREWRITE_TIME";
/// Go `AvgCommitTimeStr`.
pub const AVG_COMMIT_TIME_STR: &str = "AVG_COMMIT_TIME";
/// Go `MaxCommitTimeStr`.
pub const MAX_COMMIT_TIME_STR: &str = "MAX_COMMIT_TIME";
/// Go `AvgGetCommitTsTimeStr`.
pub const AVG_GET_COMMIT_TS_TIME_STR: &str = "AVG_GET_COMMIT_TS_TIME";
/// Go `MaxGetCommitTsTimeStr`.
pub const MAX_GET_COMMIT_TS_TIME_STR: &str = "MAX_GET_COMMIT_TS_TIME";
/// Go `AvgCommitBackoffTimeStr`.
pub const AVG_COMMIT_BACKOFF_TIME_STR: &str = "AVG_COMMIT_BACKOFF_TIME";
/// Go `MaxCommitBackoffTimeStr`.
pub const MAX_COMMIT_BACKOFF_TIME_STR: &str = "MAX_COMMIT_BACKOFF_TIME";
/// Go `AvgResolveLockTimeStr`.
pub const AVG_RESOLVE_LOCK_TIME_STR: &str = "AVG_RESOLVE_LOCK_TIME";
/// Go `MaxResolveLockTimeStr`.
pub const MAX_RESOLVE_LOCK_TIME_STR: &str = "MAX_RESOLVE_LOCK_TIME";
/// Go `AvgLocalLatchWaitTimeStr`.
pub const AVG_LOCAL_LATCH_WAIT_TIME_STR: &str = "AVG_LOCAL_LATCH_WAIT_TIME";
/// Go `MaxLocalLatchWaitTimeStr`.
pub const MAX_LOCAL_LATCH_WAIT_TIME_STR: &str = "MAX_LOCAL_LATCH_WAIT_TIME";
/// Go `AvgWriteKeysStr`.
pub const AVG_WRITE_KEYS_STR: &str = "AVG_WRITE_KEYS";
/// Go `MaxWriteKeysStr`.
pub const MAX_WRITE_KEYS_STR: &str = "MAX_WRITE_KEYS";
/// Go `AvgWriteSizeStr`.
pub const AVG_WRITE_SIZE_STR: &str = "AVG_WRITE_SIZE";
/// Go `MaxWriteSizeStr`.
pub const MAX_WRITE_SIZE_STR: &str = "MAX_WRITE_SIZE";
/// Go `AvgPrewriteRegionsStr`.
pub const AVG_PREWRITE_REGIONS_STR: &str = "AVG_PREWRITE_REGIONS";
/// Go `MaxPrewriteRegionsStr`.
pub const MAX_PREWRITE_REGIONS_STR: &str = "MAX_PREWRITE_REGIONS";
/// Go `AvgTxnRetryStr`.
pub const AVG_TXN_RETRY_STR: &str = "AVG_TXN_RETRY";
/// Go `MaxTxnRetryStr`.
pub const MAX_TXN_RETRY_STR: &str = "MAX_TXN_RETRY";
/// Go `SumExecRetryStr`.
pub const SUM_EXEC_RETRY_STR: &str = "SUM_EXEC_RETRY";
/// Go `SumExecRetryTimeStr`.
pub const SUM_EXEC_RETRY_TIME_STR: &str = "SUM_EXEC_RETRY_TIME";
/// Go `SumBackoffTimesStr`.
pub const SUM_BACKOFF_TIMES_STR: &str = "SUM_BACKOFF_TIMES";
/// Go `BackoffTypesStr`.
pub const BACKOFF_TYPES_STR: &str = "BACKOFF_TYPES";
/// Go `AvgMemStr`.
pub const AVG_MEM_STR: &str = "AVG_MEM";
/// Go `MaxMemStr`.
pub const MAX_MEM_STR: &str = "MAX_MEM";
/// Go `AvgMemArbitrationStr`.
pub const AVG_MEM_ARBITRATION_STR: &str = "AVG_MEM_ARBITRATION";
/// Go `MaxMemArbitrationStr`.
pub const MAX_MEM_ARBITRATION_STR: &str = "MAX_MEM_ARBITRATION";
/// Go `AvgDiskStr`.
pub const AVG_DISK_STR: &str = "AVG_DISK";
/// Go `MaxDiskStr`.
pub const MAX_DISK_STR: &str = "MAX_DISK";
/// Go `AvgKvTimeStr`.
pub const AVG_KV_TIME_STR: &str = "AVG_KV_TIME";
/// Go `AvgPdTimeStr`.
pub const AVG_PD_TIME_STR: &str = "AVG_PD_TIME";
/// Go `AvgBackoffTotalTimeStr`.
pub const AVG_BACKOFF_TOTAL_TIME_STR: &str = "AVG_BACKOFF_TOTAL_TIME";
/// Go `AvgWriteSQLRespTimeStr`.
pub const AVG_WRITE_SQL_RESP_TIME_STR: &str = "AVG_WRITE_SQL_RESP_TIME";
/// Go `AvgTidbCPUTimeStr`.
pub const AVG_TIDB_CPU_TIME_STR: &str = "AVG_TIDB_CPU_TIME";
/// Go `AvgTikvCPUTimeStr`.
pub const AVG_TIKV_CPU_TIME_STR: &str = "AVG_TIKV_CPU_TIME";
/// Go `MaxResultRowsStr`.
pub const MAX_RESULT_ROWS_STR: &str = "MAX_RESULT_ROWS";
/// Go `MinResultRowsStr`.
pub const MIN_RESULT_ROWS_STR: &str = "MIN_RESULT_ROWS";
/// Go `AvgResultRowsStr`.
pub const AVG_RESULT_ROWS_STR: &str = "AVG_RESULT_ROWS";
/// Go `PreparedStr`.
pub const PREPARED_STR: &str = "PREPARED";
/// Go `AvgAffectedRowsStr`.
pub const AVG_AFFECTED_ROWS_STR: &str = "AVG_AFFECTED_ROWS";
/// Go `FirstSeenStr`.
pub const FIRST_SEEN_STR: &str = "FIRST_SEEN";
/// Go `LastSeenStr`.
pub const LAST_SEEN_STR: &str = "LAST_SEEN";
/// Go `PlanInCacheStr`.
pub const PLAN_IN_CACHE_STR: &str = "PLAN_IN_CACHE";
/// Go `PlanCacheHitsStr`.
pub const PLAN_CACHE_HITS_STR: &str = "PLAN_CACHE_HITS";
/// Go `PlanCacheUnqualifiedStr`.
pub const PLAN_CACHE_UNQUALIFIED_STR: &str = "PLAN_CACHE_UNQUALIFIED";
/// Go `PlanCacheUnqualifiedLastReasonStr`.
pub const PLAN_CACHE_UNQUALIFIED_LAST_REASON_STR: &str = "PLAN_CACHE_UNQUALIFIED_LAST_REASON";
/// Go `PlanInBindingStr`.
pub const PLAN_IN_BINDING_STR: &str = "PLAN_IN_BINDING";
/// Go `QuerySampleTextStr`.
pub const QUERY_SAMPLE_TEXT_STR: &str = "QUERY_SAMPLE_TEXT";
/// Go `PrevSampleTextStr`.
pub const PREV_SAMPLE_TEXT_STR: &str = "PREV_SAMPLE_TEXT";
/// Go `PlanDigestStr`.
pub const PLAN_DIGEST_STR: &str = "PLAN_DIGEST";
/// Go `PlanStr`.
pub const PLAN_STR: &str = "PLAN";
/// Go `BinaryPlan`.
pub const BINARY_PLAN: &str = "BINARY_PLAN";
/// Go `BindingDigestStr`.
pub const BINDING_DIGEST_STR: &str = "BINDING_DIGEST";
/// Go `BindingDigestTextStr`.
pub const BINDING_DIGEST_TEXT_STR: &str = "BINDING_DIGEST_TEXT";
/// Go `Charset`.
pub const CHARSET: &str = "CHARSET";
/// Go `Collation`.
pub const COLLATION: &str = "COLLATION";
/// Go `PlanHint`.
pub const PLAN_HINT: &str = "PLAN_HINT";
/// Go `AvgRequestUnitReadStr`.
pub const AVG_REQUEST_UNIT_READ_STR: &str = "AVG_REQUEST_UNIT_READ";
/// Go `MaxRequestUnitReadStr`.
pub const MAX_REQUEST_UNIT_READ_STR: &str = "MAX_REQUEST_UNIT_READ";
/// Go `AvgRequestUnitWriteStr`.
pub const AVG_REQUEST_UNIT_WRITE_STR: &str = "AVG_REQUEST_UNIT_WRITE";
/// Go `MaxRequestUnitWriteStr`.
pub const MAX_REQUEST_UNIT_WRITE_STR: &str = "MAX_REQUEST_UNIT_WRITE";
/// Go `AvgQueuedRcTimeStr`.
pub const AVG_QUEUED_RC_TIME_STR: &str = "AVG_QUEUED_RC_TIME";
/// Go `MaxQueuedRcTimeStr`.
pub const MAX_QUEUED_RC_TIME_STR: &str = "MAX_QUEUED_RC_TIME";
/// Go `ResourceGroupName`.
pub const RESOURCE_GROUP_NAME: &str = "RESOURCE_GROUP";
/// Go `SumUnpackedBytesSentTiKVTotalStr`.
pub const SUM_UNPACKED_BYTES_SENT_TIKV_TOTAL_STR: &str = "SUM_UNPACKED_BYTES_SENT_TIKV_TOTAL";
/// Go `SumUnpackedBytesReceivedTiKVTotalStr`.
pub const SUM_UNPACKED_BYTES_RECEIVED_TIKV_TOTAL_STR: &str =
    "SUM_UNPACKED_BYTES_RECEIVED_TIKV_TOTAL";
/// Go `SumUnpackedBytesSentTiKVCrossZoneStr`.
pub const SUM_UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE_STR: &str =
    "SUM_UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE";
/// Go `SumUnpackedBytesReceivedTiKVCrossZoneStr`.
pub const SUM_UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE_STR: &str =
    "SUM_UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE";
/// Go `SumUnpackedBytesSentTiFlashTotalStr`.
pub const SUM_UNPACKED_BYTES_SENT_TIFLASH_TOTAL_STR: &str = "SUM_UNPACKED_BYTES_SENT_TIFLASH_TOTAL";
/// Go `SumUnpackedBytesReceivedTiFlashTotalStr`.
pub const SUM_UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL_STR: &str =
    "SUM_UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL";
/// Go `SumUnpackedBytesSentTiFlashCrossZoneStr`.
pub const SUM_UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE_STR: &str =
    "SUM_UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE";
/// Go `SumUnpackedBytesReceiveTiFlashCrossZoneStr`.
pub const SUM_UNPACKED_BYTES_RECEIVE_TIFLASH_CROSS_ZONE_STR: &str =
    "SUM_UNPACKED_BYTES_RECEIVED_TIFLASH_CROSS_ZONE";
/// Go `StorageKVStr`.
pub const STORAGE_KV_STR: &str = "STORAGE_KV";
/// Go `StorageMPPStr`.
pub const STORAGE_MPP_STR: &str = "STORAGE_MPP";

// Column names for the statement stats table, including columns that have been
// renamed from their equivalent columns in the statement summary table.

/// Go `ErrorsStr`.
pub const ERRORS_STR: &str = "ERRORS";
/// Go `WarningsStr`.
pub const WARNINGS_STR: &str = "WARNINGS";
/// Go `MemStr`.
pub const MEM_STR: &str = "MEM";
/// Go `MemArbitrationStr`.
pub const MEM_ARBITRATION_STR: &str = "MEM_ARBITRATION";
/// Go `DiskStr`.
pub const DISK_STR: &str = "DISK";
/// Go `TotalTimeStr`.
pub const TOTAL_TIME_STR: &str = "TOTAL_TIME";
/// Go `ParseTimeStr`.
pub const PARSE_TIME_STR: &str = "PARSE_TIME";
/// Go `CompileTimeStr`.
pub const COMPILE_TIME_STR: &str = "COMPILE_TIME";
/// Go `CopTaskNumStr`.
pub const COP_TASK_NUM_STR: &str = "COP_TASK_NUM";
/// Go `CopProcessTimeStr`.
pub const COP_PROCESS_TIME_STR: &str = "COP_PROCESS_TIME";
/// Go `CopWaitTimeStr`.
pub const COP_WAIT_TIME_STR: &str = "COP_WAIT_TIME";
/// Go `PdTimeStr`.
pub const PD_TIME_STR: &str = "PD_TIME";
/// Go `KvTimeStr`.
pub const KV_TIME_STR: &str = "KV_TIME";
/// Go `ProcessTimeStr`.
pub const PROCESS_TIME_STR: &str = "PROCESS_TIME";
/// Go `WaitTimeStr`.
pub const WAIT_TIME_STR: &str = "WAIT_TIME";
/// Go `BackoffTimeStr`.
pub const BACKOFF_TIME_STR: &str = "BACKOFF_TIME";
/// Go `TotalKeysStr`.
pub const TOTAL_KEYS_STR: &str = "TOTAL_KEYS";
/// Go `ProcessedKeysStr`.
pub const PROCESSED_KEYS_STR: &str = "PROCESSED_KEYS";
/// Go `RocksdbDeleteSkippedCountStr`.
pub const ROCKSDB_DELETE_SKIPPED_COUNT_STR: &str = "ROCKSDB_DELETE_SKIPPED_COUNT";
/// Go `RocksdbKeySkippedCountStr`.
pub const ROCKSDB_KEY_SKIPPED_COUNT_STR: &str = "ROCKSDB_KEY_SKIPPED_COUNT";
/// Go `RocksdbBlockCacheHitCountStr`.
pub const ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR: &str = "ROCKSDB_BLOCK_CACHE_HIT_COUNT";
/// Go `RocksdbBlockReadCountStr`.
pub const ROCKSDB_BLOCK_READ_COUNT_STR: &str = "ROCKSDB_BLOCK_READ_COUNT";
/// Go `RocksdbBlockReadByteStr`.
pub const ROCKSDB_BLOCK_READ_BYTE_STR: &str = "ROCKSDB_BLOCK_READ_BYTE";
/// Go `PrewriteTimeStr`.
pub const PREWRITE_TIME_STR: &str = "PREWRITE_TIME";
/// Go `CommitTimeStr`.
pub const COMMIT_TIME_STR: &str = "COMMIT_TIME";
/// Go `CommitTsTimeStr`.
pub const COMMIT_TS_TIME_STR: &str = "COMMIT_TS_TIME";
/// Go `CommitBackoffTimeStr`.
pub const COMMIT_BACKOFF_TIME_STR: &str = "COMMIT_BACKOFF_TIME";
/// Go `ResolveLockTimeStr`.
pub const RESOLVE_LOCK_TIME_STR: &str = "RESOLVE_LOCK_TIME";
/// Go `LocalLatchWaitTimeStr`.
pub const LOCAL_LATCH_WAIT_TIME_STR: &str = "LOCAL_LATCH_WAIT_TIME";
/// Go `WriteKeysStr`.
pub const WRITE_KEYS_STR: &str = "WRITE_KEYS";
/// Go `WriteSizeStr`.
pub const WRITE_SIZE_STR: &str = "WRITE_SIZE";
/// Go `PrewriteRegionsStr`.
pub const PREWRITE_REGIONS_STR: &str = "PREWRITE_REGIONS";
/// Go `TxnRetryStr`.
pub const TXN_RETRY_STR: &str = "TXN_RETRY";
/// Go `ExecRetryStr`.
pub const EXEC_RETRY_STR: &str = "EXEC_RETRY";
/// Go `ExecRetryTimeStr`.
pub const EXEC_RETRY_TIME_STR: &str = "EXEC_RETRY_TIME";
/// Go `BackoffTimesStr`.
pub const BACKOFF_TIMES_STR: &str = "BACKOFF_TIMES";
/// Go `BackoffTotalTimeStr`.
pub const BACKOFF_TOTAL_TIME_STR: &str = "BACKOFF_TOTAL_TIME";
/// Go `WriteSQLRespTimeStr`.
pub const WRITE_SQL_RESP_TIME_STR: &str = "WRITE_SQL_RESP_TIME";
/// Go `ResultRowsStr`.
pub const RESULT_ROWS_STR: &str = "RESULT_ROWS";
/// Go `AffectedRowsStr`.
pub const AFFECTED_ROWS_STR: &str = "AFFECTED_ROWS";
/// Go `RequestUnitReadStr`.
pub const REQUEST_UNIT_READ_STR: &str = "REQUEST_UNIT_READ";
/// Go `RequestUnitWriteStr`.
pub const REQUEST_UNIT_WRITE_STR: &str = "REQUEST_UNIT_WRITE";
/// Go `QueuedRcTimeStr`.
pub const QUEUED_RC_TIME_STR: &str = "QUEUED_RC_TIME";
/// Go `UnpackedBytesSentTiKVTotalStr`.
pub const UNPACKED_BYTES_SENT_TIKV_TOTAL_STR: &str = "UNPACKED_BYTES_SENT_TIKV_TOTAL";
/// Go `UnpackedBytesReceivedTiKVTotalStr`.
pub const UNPACKED_BYTES_RECEIVED_TIKV_TOTAL_STR: &str = "UNPACKED_BYTES_RECEIVED_TIKV_TOTAL";
/// Go `UnpackedBytesSentTiKVCrossZoneStr`.
pub const UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE_STR: &str = "UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE";
/// Go `UnpackedBytesReceivedTiKVCrossZoneStr`.
pub const UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE_STR: &str =
    "UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE";
/// Go `UnpackedBytesSentTiFlashTotalStr`.
pub const UNPACKED_BYTES_SENT_TIFLASH_TOTAL_STR: &str = "UNPACKED_BYTES_SENT_TIFLASH_TOTAL";
/// Go `UnpackedBytesReceivedTiFlashTotalStr`.
pub const UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL_STR: &str = "UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL";
/// Go `UnpackedBytesSentTiFlashCrossZoneStr`.
pub const UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE_STR: &str =
    "UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE";
/// Go `UnpackedBytesReceiveTiFlashCrossZoneStr`.
pub const UNPACKED_BYTES_RECEIVE_TIFLASH_CROSS_ZONE_STR: &str =
    "UNPACKED_BYTES_RECEIVED_TIFLASH_CROSS_ZONE";

/// Go `columnValueFactory`.
///
/// Go's `any` return goes through `types.NewDatum`; this returns the [`Datum`]
/// that conversion produces, so the kind each column yields is fixed here.
pub type ColumnValueFactory = fn(
    reader: &StmtSummaryReader<'_>,
    ss_element: Option<&StmtSummaryByDigestElement>,
    ssbd: Option<&StmtSummaryByDigest>,
    ss_stats: &StmtSummaryStats,
) -> Datum;

/// Go `types.NewDatum(string)` / `types.NewDatum(nil)` for the `any` that
/// `convertEmptyToNil` returns.
fn opt_string_datum(value: Option<&str>) -> Datum {
    value.map_or(Datum::Null, |value| Datum::new_string_datum(value.as_bytes()))
}

/// Go `types.NewDatum(bool)`: `SetInt64(1)` or `SetInt64(0)`.
fn bool_datum(value: bool) -> Datum {
    Datum::new_int(i64::from(value))
}

/// Go `types.NewTime(types.FromGoTime(t.In(reader.tz)), mysql.TypeTimestamp, 0)`.
fn timestamp_datum<TZ: TimeZone>(instant: DateTime<TZ>) -> Datum {
    let core = core_time_from_datetime(instant);
    // Go's `NewTime` cannot fail; fsp 0 is always a valid fsp here.
    let time = Time::new(core, TimeType::Timestamp, 0).unwrap_or_else(|error| {
        unreachable!("fsp 0 is always valid for a timestamp: {error:?}");
    });
    Datum::new_time(time)
}

/// Go `time.Unix(seconds, 0).In(tz)`.
fn unix_seconds_in(seconds: i64, tz: &SessionTimeZone) -> DateTime<SessionTimeZone> {
    DateTime::from_timestamp(seconds, 0)
        .unwrap_or_else(|| DateTime::from_timestamp_nanos(0))
        .with_timezone(tz)
}

/// The element a column factory needs, which Go dereferences without a nil
/// check because only the interval tables select those columns.
fn require_element(ss_element: Option<&StmtSummaryByDigestElement>) -> &StmtSummaryByDigestElement {
    ss_element.expect("interval columns are only selected for interval rows")
}

/// The digest a column factory needs, which Go dereferences without a nil
/// check.
fn require_ssbd(ssbd: Option<&StmtSummaryByDigest>) -> &StmtSummaryByDigest {
    ssbd.expect("digest columns are only selected for digest rows")
}

/// Go `columnValueFactoryMap`.
///
/// Go's package-level map becomes a lookup function; the arms are in Go's
/// literal order.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn column_value_factory(name: &str) -> Option<ColumnValueFactory> {
    let factory: ColumnValueFactory = match name {
        CLUSTER_TABLE_INSTANCE_COLUMN_NAME_STR => {
            |reader, _, _, _| Datum::new_string_datum(reader.instance_addr.as_bytes())
        }
        SUMMARY_BEGIN_TIME_STR => |reader, ss_element, _, _| {
            timestamp_datum(unix_seconds_in(
                require_element(ss_element).begin_time,
                &reader.tz,
            ))
        },
        SUMMARY_END_TIME_STR => |reader, ss_element, _, _| {
            timestamp_datum(unix_seconds_in(
                require_element(ss_element).end_time,
                &reader.tz,
            ))
        },
        STMT_TYPE_STR => |_, _, ssbd, _| Datum::new_string_datum(require_ssbd(ssbd).stmt_type.as_bytes()),
        SCHEMA_NAME_STR => {
            |_, _, ssbd, _| opt_string_datum(convert_empty_to_nil(&require_ssbd(ssbd).schema_name))
        }
        DIGEST_STR => {
            |_, _, ssbd, _| opt_string_datum(convert_empty_to_nil(&require_ssbd(ssbd).digest))
        }
        // Statement text carries a byte that is not UTF-8 as its `raw_bytes`
        // escape; Go's string holds the byte.
        DIGEST_TEXT_STR => |_, _, ssbd, _| {
            Datum::new_string_datum(str_to_bytes(&require_ssbd(ssbd).normalized_sql).into_owned())
        },
        BINDING_DIGEST_STR => |_, _, ssbd, _| {
            opt_string_datum(convert_empty_to_nil(&require_ssbd(ssbd).binding_digest))
        },
        BINDING_DIGEST_TEXT_STR => {
            |_, _, ssbd, _| Datum::new_string_datum(require_ssbd(ssbd).binding_sql.as_bytes())
        }
        TABLE_NAMES_STR => {
            |_, _, ssbd, _| opt_string_datum(convert_empty_to_nil(&require_ssbd(ssbd).table_names))
        }
        INDEX_NAMES_STR => |_, _, _, stats| {
            let joined = stats.index_names.join(",");
            opt_string_datum(convert_empty_to_nil(&joined))
        },
        SAMPLE_USER_STR => |_, _, _, stats| {
            let sample_user = stats.auth_users.iter().next().map_or("", String::as_str);
            opt_string_datum(convert_empty_to_nil(sample_user))
        },
        EXEC_COUNT_STR => |_, _, _, stats| Datum::new_int(stats.exec_count),
        ERRORS_STR | SUM_ERRORS_STR => |_, _, _, stats| Datum::new_int(stats.sum_errors),
        WARNINGS_STR | SUM_WARNINGS_STR => |_, _, _, stats| Datum::new_int(stats.sum_warnings),
        TOTAL_TIME_STR | SUM_LATENCY_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_latency))
        }
        MAX_LATENCY_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_latency)),
        MIN_LATENCY_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.min_latency)),
        AVG_LATENCY_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(duration_nanos_i64(stats.sum_latency), stats.exec_count))
        }
        PARSE_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_parse_latency)),
        AVG_PARSE_LATENCY_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_parse_latency), stats.exec_count))
        },
        MAX_PARSE_LATENCY_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_parse_latency)),
        COMPILE_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_compile_latency)),
        AVG_COMPILE_LATENCY_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_compile_latency), stats.exec_count))
        },
        MAX_COMPILE_LATENCY_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_compile_latency))
        }
        COP_TASK_NUM_STR | SUM_COP_TASK_NUM_STR => {
            |_, _, _, stats| Datum::new_int(stats.sum_num_cop_tasks)
        }
        COP_PROCESS_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_cop_process_time)),
        MAX_COP_PROCESS_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_cop_process_time))
        }
        MAX_COP_PROCESS_ADDRESS_STR => {
            |_, _, _, stats| opt_string_datum(convert_empty_to_nil(&stats.max_cop_process_address))
        }
        COP_WAIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_cop_wait_time)),
        MAX_COP_WAIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_cop_wait_time)),
        MAX_COP_WAIT_ADDRESS_STR => {
            |_, _, _, stats| opt_string_datum(convert_empty_to_nil(&stats.max_cop_wait_address))
        }
        PROCESS_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_process_time)),
        AVG_PROCESS_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_process_time), stats.exec_count))
        },
        MAX_PROCESS_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_process_time)),
        WAIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_wait_time)),
        AVG_WAIT_TIME_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(duration_nanos_i64(stats.sum_wait_time), stats.exec_count))
        }
        MAX_WAIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_wait_time)),
        BACKOFF_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_backoff_time)),
        AVG_BACKOFF_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_backoff_time), stats.exec_count))
        },
        MAX_BACKOFF_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_backoff_time)),
        TOTAL_KEYS_STR => |_, _, _, stats| Datum::new_int(stats.sum_total_keys),
        AVG_TOTAL_KEYS_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(stats.sum_total_keys, stats.exec_count))
        }
        MAX_TOTAL_KEYS_STR => |_, _, _, stats| Datum::new_int(stats.max_total_keys),
        PROCESSED_KEYS_STR => |_, _, _, stats| Datum::new_int(stats.sum_processed_keys),
        AVG_PROCESSED_KEYS_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(stats.sum_processed_keys, stats.exec_count))
        }
        MAX_PROCESSED_KEYS_STR => |_, _, _, stats| Datum::new_int(stats.max_processed_keys),
        ROCKSDB_DELETE_SKIPPED_COUNT_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_rocksdb_delete_skipped_count as f64)
        }
        AVG_ROCKSDB_DELETE_SKIPPED_COUNT_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_rocksdb_delete_skipped_count,
                stats.exec_count,
            ))
        },
        MAX_ROCKSDB_DELETE_SKIPPED_COUNT_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_rocksdb_delete_skipped_count)
        }
        ROCKSDB_KEY_SKIPPED_COUNT_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_rocksdb_key_skipped_count as f64)
        }
        AVG_ROCKSDB_KEY_SKIPPED_COUNT_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_rocksdb_key_skipped_count,
                stats.exec_count,
            ))
        },
        MAX_ROCKSDB_KEY_SKIPPED_COUNT_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_rocksdb_key_skipped_count)
        }
        ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_rocksdb_block_cache_hit_count as f64)
        }
        AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_rocksdb_block_cache_hit_count,
                stats.exec_count,
            ))
        },
        MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_rocksdb_block_cache_hit_count)
        }
        ROCKSDB_BLOCK_READ_COUNT_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_rocksdb_block_read_count as f64)
        }
        AVG_ROCKSDB_BLOCK_READ_COUNT_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_rocksdb_block_read_count,
                stats.exec_count,
            ))
        },
        MAX_ROCKSDB_BLOCK_READ_COUNT_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_rocksdb_block_read_count)
        }
        ROCKSDB_BLOCK_READ_BYTE_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_rocksdb_block_read_byte as f64)
        }
        AVG_ROCKSDB_BLOCK_READ_BYTE_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_rocksdb_block_read_byte,
                stats.exec_count,
            ))
        },
        MAX_ROCKSDB_BLOCK_READ_BYTE_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_rocksdb_block_read_byte)
        }
        IA_EXEC_COUNT_STR => |_, _, _, stats| Datum::new_int(stats.ia_exec_count),
        AVG_IA_REMOTE_READ_SEGMENT_COUNT_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_ia_remote_read_segment_count,
                stats.exec_count,
            ))
        },
        MAX_IA_REMOTE_READ_SEGMENT_COUNT_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_ia_remote_read_segment_count)
        }
        AVG_IA_REMOTE_READ_SEGMENT_SIZE_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(
                stats.sum_ia_remote_read_segment_size,
                stats.exec_count,
            ))
        },
        MAX_IA_REMOTE_READ_SEGMENT_SIZE_STR => {
            |_, _, _, stats| Datum::new_uint(stats.max_ia_remote_read_segment_size)
        }
        AVG_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(
                duration_nanos_i64(stats.sum_ia_remote_read_segment_wait_time),
                stats.exec_count,
            ))
        },
        MAX_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_ia_remote_read_segment_wait_time))
        }
        PREWRITE_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_prewrite_time)),
        AVG_PREWRITE_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_prewrite_time), stats.commit_count))
        },
        MAX_PREWRITE_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_prewrite_time)),
        COMMIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_commit_time)),
        AVG_COMMIT_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_commit_time), stats.commit_count))
        },
        MAX_COMMIT_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_commit_time)),
        COMMIT_TS_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_get_commit_ts_time)),
        AVG_GET_COMMIT_TS_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(
                duration_nanos_i64(stats.sum_get_commit_ts_time),
                stats.commit_count,
            ))
        },
        MAX_GET_COMMIT_TS_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_get_commit_ts_time))
        }
        COMMIT_BACKOFF_TIME_STR => |_, _, _, stats| Datum::new_int(stats.sum_commit_backoff_time),
        AVG_COMMIT_BACKOFF_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(stats.sum_commit_backoff_time, stats.commit_count))
        },
        MAX_COMMIT_BACKOFF_TIME_STR => {
            |_, _, _, stats| Datum::new_int(stats.max_commit_backoff_time)
        }
        RESOLVE_LOCK_TIME_STR => |_, _, _, stats| Datum::new_int(stats.sum_resolve_lock_time),
        AVG_RESOLVE_LOCK_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(stats.sum_resolve_lock_time, stats.commit_count))
        },
        MAX_RESOLVE_LOCK_TIME_STR => |_, _, _, stats| Datum::new_int(stats.max_resolve_lock_time),
        LOCAL_LATCH_WAIT_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_local_latch_time))
        }
        AVG_LOCAL_LATCH_WAIT_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(
                duration_nanos_i64(stats.sum_local_latch_time),
                stats.commit_count,
            ))
        },
        MAX_LOCAL_LATCH_WAIT_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.max_local_latch_time))
        }
        WRITE_KEYS_STR => |_, _, _, stats| Datum::new_real(stats.sum_write_keys as f64),
        AVG_WRITE_KEYS_STR => {
            |_, _, _, stats| Datum::new_real(avg_float(stats.sum_write_keys, stats.commit_count))
        }
        MAX_WRITE_KEYS_STR => |_, _, _, stats| Datum::new_int(stats.max_write_keys),
        WRITE_SIZE_STR => |_, _, _, stats| Datum::new_real(stats.sum_write_size as f64),
        AVG_WRITE_SIZE_STR => {
            |_, _, _, stats| Datum::new_real(avg_float(stats.sum_write_size, stats.commit_count))
        }
        MAX_WRITE_SIZE_STR => |_, _, _, stats| Datum::new_int(stats.max_write_size),
        PREWRITE_REGIONS_STR => {
            |_, _, _, stats| Datum::new_real(stats.sum_prewrite_region_num as f64)
        }
        AVG_PREWRITE_REGIONS_STR => |_, _, _, stats| {
            Datum::new_real(avg_float(stats.sum_prewrite_region_num, stats.commit_count))
        },
        MAX_PREWRITE_REGIONS_STR => {
            |_, _, _, stats| Datum::new_int(i64::from(stats.max_prewrite_region_num))
        }
        TXN_RETRY_STR => |_, _, _, stats| Datum::new_real(stats.sum_txn_retry as f64),
        AVG_TXN_RETRY_STR => {
            |_, _, _, stats| Datum::new_real(avg_float(stats.sum_txn_retry, stats.commit_count))
        }
        MAX_TXN_RETRY_STR => |_, _, _, stats| Datum::new_int(stats.max_txn_retry),
        EXEC_RETRY_STR | SUM_EXEC_RETRY_STR => |_, _, _, stats| {
            Datum::new_int(i64::try_from(stats.exec_retry_count).unwrap_or(i64::MAX))
        },
        EXEC_RETRY_TIME_STR | SUM_EXEC_RETRY_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.exec_retry_time))
        }
        BACKOFF_TIMES_STR | SUM_BACKOFF_TIMES_STR => {
            |_, _, _, stats| Datum::new_int(stats.sum_backoff_times)
        }
        BACKOFF_TYPES_STR => {
            |_, _, _, stats| opt_string_datum(format_backoff_types(&stats.backoff_types).as_deref())
        }
        MEM_STR => |_, _, _, stats| Datum::new_int(stats.sum_mem),
        AVG_MEM_STR => |_, _, _, stats| Datum::new_int(avg_int(stats.sum_mem, stats.exec_count)),
        MAX_MEM_STR => |_, _, _, stats| Datum::new_int(stats.max_mem),
        MEM_ARBITRATION_STR => |_, _, _, stats| Datum::new_real(stats.sum_mem_arbitration),
        AVG_MEM_ARBITRATION_STR => |_, _, _, stats| {
            Datum::new_real(avg_sum_float(stats.sum_mem_arbitration, stats.exec_count))
        },
        MAX_MEM_ARBITRATION_STR => |_, _, _, stats| Datum::new_real(stats.max_mem_arbitration),
        DISK_STR => |_, _, _, stats| Datum::new_int(stats.sum_disk),
        AVG_DISK_STR => |_, _, _, stats| Datum::new_int(avg_int(stats.sum_disk, stats.exec_count)),
        MAX_DISK_STR => |_, _, _, stats| Datum::new_int(stats.max_disk),
        KV_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_kv_total)),
        AVG_KV_TIME_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(duration_nanos_i64(stats.sum_kv_total), stats.exec_count))
        }
        PD_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_pd_total)),
        AVG_PD_TIME_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(duration_nanos_i64(stats.sum_pd_total), stats.exec_count))
        }
        BACKOFF_TOTAL_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_backoff_total)),
        AVG_BACKOFF_TOTAL_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(duration_nanos_i64(stats.sum_backoff_total), stats.exec_count))
        },
        WRITE_SQL_RESP_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.sum_write_sql_resp_total))
        }
        AVG_WRITE_SQL_RESP_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(
                duration_nanos_i64(stats.sum_write_sql_resp_total),
                stats.exec_count,
            ))
        },
        AVG_TIDB_CPU_TIME_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(stats.sum_tidb_cpu, stats.exec_count))
        }
        AVG_TIKV_CPU_TIME_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(stats.sum_tikv_cpu, stats.exec_count))
        }
        RESULT_ROWS_STR => |_, _, _, stats| Datum::new_int(stats.sum_result_rows),
        MAX_RESULT_ROWS_STR => |_, _, _, stats| Datum::new_int(stats.max_result_rows),
        MIN_RESULT_ROWS_STR => |_, _, _, stats| Datum::new_int(stats.min_result_rows),
        AFFECTED_ROWS_STR => |_, _, _, stats| Datum::new_real(stats.sum_affected_rows as f64),
        AVG_RESULT_ROWS_STR => {
            |_, _, _, stats| Datum::new_int(avg_int(stats.sum_result_rows, stats.exec_count))
        }
        PREPARED_STR => |_, _, _, stats| bool_datum(stats.prepared),
        AVG_AFFECTED_ROWS_STR => |_, _, _, stats| {
            Datum::new_real(avg_float_4_uint(stats.sum_affected_rows, stats.exec_count))
        },
        FIRST_SEEN_STR => {
            |reader, _, _, stats| timestamp_datum(stats.first_seen.with_timezone(&reader.tz))
        }
        LAST_SEEN_STR => {
            |reader, _, _, stats| timestamp_datum(stats.last_seen.with_timezone(&reader.tz))
        }
        PLAN_IN_CACHE_STR => |_, _, _, stats| bool_datum(stats.plan_in_cache),
        PLAN_CACHE_HITS_STR => |_, _, _, stats| Datum::new_int(stats.plan_cache_hits),
        PLAN_IN_BINDING_STR => |_, _, _, stats| bool_datum(stats.plan_in_binding),
        // Statement text carries a byte that is not UTF-8 as its `raw_bytes`
        // escape; Go's string holds the byte.
        QUERY_SAMPLE_TEXT_STR => {
            |_, _, _, stats| Datum::new_string_datum(str_to_bytes(&stats.sample_sql).into_owned())
        }
        PREV_SAMPLE_TEXT_STR => {
            |_, _, _, stats| Datum::new_string_datum(str_to_bytes(&stats.prev_sql).into_owned())
        }
        PLAN_DIGEST_STR => {
            |_, _, ssbd, _| Datum::new_string_datum(require_ssbd(ssbd).plan_digest.as_bytes())
        }
        PLAN_STR => |_, _, ssbd, stats| {
            let plan = crate::statement_summary::decode_sample_plan(
                stats.sample_plan.as_bytes(),
                &require_ssbd(ssbd).normalized_sql,
            );
            Datum::new_string_datum(plan)
        },
        BINARY_PLAN => |_, _, _, stats| Datum::new_string_datum(stats.sample_binary_plan.as_bytes()),
        CHARSET => |_, _, _, stats| Datum::new_string_datum(stats.charset.as_bytes()),
        COLLATION => |_, _, _, stats| Datum::new_string_datum(stats.collation.as_bytes()),
        PLAN_HINT => |_, _, _, stats| Datum::new_string_datum(stats.plan_hint.as_bytes()),
        REQUEST_UNIT_READ_STR => |_, _, _, stats| Datum::new_real(stats.ru.sum_rru),
        AVG_REQUEST_UNIT_READ_STR => {
            |_, _, _, stats| Datum::new_real(avg_sum_float(stats.ru.sum_rru, stats.exec_count))
        }
        MAX_REQUEST_UNIT_READ_STR => |_, _, _, stats| Datum::new_real(stats.ru.max_rru),
        REQUEST_UNIT_WRITE_STR => |_, _, _, stats| Datum::new_real(stats.ru.sum_wru),
        AVG_REQUEST_UNIT_WRITE_STR => {
            |_, _, _, stats| Datum::new_real(avg_sum_float(stats.ru.sum_wru, stats.exec_count))
        }
        MAX_REQUEST_UNIT_WRITE_STR => |_, _, _, stats| Datum::new_real(stats.ru.max_wru),
        QUEUED_RC_TIME_STR => |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.ru.sum_ru_wait_duration)),
        AVG_QUEUED_RC_TIME_STR => |_, _, _, stats| {
            Datum::new_int(avg_int(
                duration_nanos_i64(stats.ru.sum_ru_wait_duration),
                stats.exec_count,
            ))
        },
        MAX_QUEUED_RC_TIME_STR => {
            |_, _, _, stats| Datum::new_int(duration_nanos_i64(stats.ru.max_ru_wait_duration))
        }
        RESOURCE_GROUP_NAME => {
            |_, _, _, stats| Datum::new_string_datum(stats.resource_group_name.as_bytes())
        }
        PLAN_CACHE_UNQUALIFIED_STR => {
            |_, _, _, stats| Datum::new_int(stats.plan_cache_unqualified_count)
        }
        PLAN_CACHE_UNQUALIFIED_LAST_REASON_STR => {
            |_, _, _, stats| Datum::new_string_datum(stats.last_plan_cache_unqualified.as_bytes())
        }
        SUM_UNPACKED_BYTES_SENT_TIKV_TOTAL_STR | UNPACKED_BYTES_SENT_TIKV_TOTAL_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_sent_tikv_total)
        }
        SUM_UNPACKED_BYTES_RECEIVED_TIKV_TOTAL_STR | UNPACKED_BYTES_RECEIVED_TIKV_TOTAL_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_received_tikv_total)
        }
        SUM_UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE_STR | UNPACKED_BYTES_SENT_TIKV_CROSS_ZONE_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_sent_tikv_cross_zone)
        }
        SUM_UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE_STR
        | UNPACKED_BYTES_RECEIVED_TIKV_CROSS_ZONE_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_received_tikv_cross_zone)
        }
        SUM_UNPACKED_BYTES_SENT_TIFLASH_TOTAL_STR | UNPACKED_BYTES_SENT_TIFLASH_TOTAL_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_sent_tiflash_total)
        }
        SUM_UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL_STR
        | UNPACKED_BYTES_RECEIVED_TIFLASH_TOTAL_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_received_tiflash_total)
        }
        SUM_UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE_STR
        | UNPACKED_BYTES_SENT_TIFLASH_CROSS_ZONE_STR => {
            |_, _, _, stats| Datum::new_int(stats.network.unpacked_bytes_sent_tiflash_cross_zone)
        }
        SUM_UNPACKED_BYTES_RECEIVE_TIFLASH_CROSS_ZONE_STR
        | UNPACKED_BYTES_RECEIVE_TIFLASH_CROSS_ZONE_STR => |_, _, _, stats| {
            Datum::new_int(stats.network.unpacked_bytes_received_tiflash_cross_zone)
        },
        STORAGE_KV_STR => |_, _, _, stats| bool_datum(stats.storage_kv),
        STORAGE_MPP_STR => |_, _, _, stats| bool_datum(stats.storage_mpp),
        _ => return None,
    };
    Some(factory)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use std::sync::atomic::Ordering;

    use chrono::Utc;
    use tidb_ast::CiString;
    use tidb_chunk::mutrow::MutRow;
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

    use super::*;
    use crate::statement_summary::tests::generate_any_exec_info;
    use crate::statement_summary::{StmtDigestKey, StmtExecInfo, TableEntry};

    /// Go `boTxnLockName`.
    const BO_TXN_LOCK_NAME: &str = "txnlock";

    /// Go's `NewStmtSummaryReader(nil, true, cols, "", time.UTC)` followed by
    /// `reader.ssMap = ssMap`, which the ported reader allows through its
    /// public `ss_map` field.
    ///
    /// Go passes a nil `*auth.UserIdentity`; here that is `None`.
    pub(crate) fn new_stmt_summary_reader_with_column_names_for_test<'a>(
        ss_map: &'a StmtSummaryByDigestMap,
        column_names: &[&str],
    ) -> StmtSummaryReader<'a> {
        let cols = column_names
            .iter()
            .enumerate()
            .map(|(i, name)| ColumnInfo {
                id: i64::try_from(i).unwrap(),
                name: CiString::new(*name),
                offset: i64::try_from(i).unwrap(),
                ..ColumnInfo::default()
            })
            .collect();
        let mut reader: StmtSummaryReader<'a> =
            StmtSummaryReader::new(None, true, cols, String::new(), SessionTimeZone::utc(), None);
        reader.ss_map = ss_map;
        reader
    }

    /// Go `newStmtSummaryReaderForTest`: a reader over every column the
    /// `information_schema` statements-summary table selects, in Go's order.
    pub(crate) fn new_stmt_summary_reader_for_test(
        ss_map: &StmtSummaryByDigestMap,
    ) -> StmtSummaryReader<'_> {
        let column_names = [
            SUMMARY_BEGIN_TIME_STR,
            SUMMARY_END_TIME_STR,
            STMT_TYPE_STR,
            SCHEMA_NAME_STR,
            DIGEST_STR,
            DIGEST_TEXT_STR,
            BINDING_DIGEST_STR,
            BINDING_DIGEST_TEXT_STR,
            TABLE_NAMES_STR,
            INDEX_NAMES_STR,
            SAMPLE_USER_STR,
            EXEC_COUNT_STR,
            SUM_ERRORS_STR,
            SUM_WARNINGS_STR,
            SUM_LATENCY_STR,
            MAX_LATENCY_STR,
            MIN_LATENCY_STR,
            AVG_LATENCY_STR,
            AVG_PARSE_LATENCY_STR,
            MAX_PARSE_LATENCY_STR,
            AVG_COMPILE_LATENCY_STR,
            MAX_COMPILE_LATENCY_STR,
            SUM_COP_TASK_NUM_STR,
            MAX_COP_PROCESS_TIME_STR,
            MAX_COP_PROCESS_ADDRESS_STR,
            MAX_COP_WAIT_TIME_STR,
            MAX_COP_WAIT_ADDRESS_STR,
            AVG_PROCESS_TIME_STR,
            MAX_PROCESS_TIME_STR,
            AVG_WAIT_TIME_STR,
            MAX_WAIT_TIME_STR,
            AVG_BACKOFF_TIME_STR,
            MAX_BACKOFF_TIME_STR,
            AVG_TOTAL_KEYS_STR,
            MAX_TOTAL_KEYS_STR,
            AVG_PROCESSED_KEYS_STR,
            MAX_PROCESSED_KEYS_STR,
            AVG_ROCKSDB_DELETE_SKIPPED_COUNT_STR,
            MAX_ROCKSDB_DELETE_SKIPPED_COUNT_STR,
            AVG_ROCKSDB_KEY_SKIPPED_COUNT_STR,
            MAX_ROCKSDB_KEY_SKIPPED_COUNT_STR,
            AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR,
            MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR,
            AVG_ROCKSDB_BLOCK_READ_COUNT_STR,
            MAX_ROCKSDB_BLOCK_READ_COUNT_STR,
            AVG_ROCKSDB_BLOCK_READ_BYTE_STR,
            MAX_ROCKSDB_BLOCK_READ_BYTE_STR,
            AVG_PREWRITE_TIME_STR,
            MAX_PREWRITE_TIME_STR,
            AVG_COMMIT_TIME_STR,
            MAX_COMMIT_TIME_STR,
            AVG_GET_COMMIT_TS_TIME_STR,
            MAX_GET_COMMIT_TS_TIME_STR,
            AVG_COMMIT_BACKOFF_TIME_STR,
            MAX_COMMIT_BACKOFF_TIME_STR,
            AVG_RESOLVE_LOCK_TIME_STR,
            MAX_RESOLVE_LOCK_TIME_STR,
            AVG_LOCAL_LATCH_WAIT_TIME_STR,
            MAX_LOCAL_LATCH_WAIT_TIME_STR,
            AVG_WRITE_KEYS_STR,
            MAX_WRITE_KEYS_STR,
            AVG_WRITE_SIZE_STR,
            MAX_WRITE_SIZE_STR,
            AVG_PREWRITE_REGIONS_STR,
            MAX_PREWRITE_REGIONS_STR,
            AVG_TXN_RETRY_STR,
            MAX_TXN_RETRY_STR,
            SUM_EXEC_RETRY_STR,
            SUM_EXEC_RETRY_TIME_STR,
            SUM_BACKOFF_TIMES_STR,
            BACKOFF_TYPES_STR,
            AVG_MEM_STR,
            MAX_MEM_STR,
            AVG_MEM_ARBITRATION_STR,
            MAX_MEM_ARBITRATION_STR,
            AVG_DISK_STR,
            MAX_DISK_STR,
            AVG_KV_TIME_STR,
            AVG_PD_TIME_STR,
            AVG_BACKOFF_TOTAL_TIME_STR,
            AVG_WRITE_SQL_RESP_TIME_STR,
            MAX_RESULT_ROWS_STR,
            MIN_RESULT_ROWS_STR,
            AVG_RESULT_ROWS_STR,
            PREPARED_STR,
            AVG_AFFECTED_ROWS_STR,
            FIRST_SEEN_STR,
            LAST_SEEN_STR,
            PLAN_IN_CACHE_STR,
            PLAN_CACHE_HITS_STR,
            PLAN_IN_BINDING_STR,
            QUERY_SAMPLE_TEXT_STR,
            PREV_SAMPLE_TEXT_STR,
            PLAN_DIGEST_STR,
            PLAN_STR,
            AVG_REQUEST_UNIT_READ_STR,
            MAX_REQUEST_UNIT_READ_STR,
            AVG_REQUEST_UNIT_WRITE_STR,
            MAX_REQUEST_UNIT_WRITE_STR,
            AVG_QUEUED_RC_TIME_STR,
            MAX_QUEUED_RC_TIME_STR,
            RESOURCE_GROUP_NAME,
            AVG_TIDB_CPU_TIME_STR,
            AVG_TIKV_CPU_TIME_STR,
            STORAGE_KV_STR,
            STORAGE_MPP_STR,
        ];
        new_stmt_summary_reader_with_column_names_for_test(ss_map, &column_names)
    }

    /// Go `TestColumnValueFactoryDoubleUintMetrics`.
    ///
    /// Go calls `factory(nil, nil, nil, stats)`; the ported factory takes the
    /// reader by reference, so an otherwise unused column-less reader stands in
    /// for Go's nil. None of the factories under test reads it.
    #[test]
    fn test_column_value_factory_double_uint_metrics() {
        const UINT_METRIC_SUM: u64 = 1 << 63;
        let ss_map = StmtSummaryByDigestMap::new();
        let reader = new_stmt_summary_reader_with_column_names_for_test(&ss_map, &[]);

        let stats = StmtSummaryStats {
            exec_count: 2,
            commit_count: 2,
            sum_rocksdb_delete_skipped_count: UINT_METRIC_SUM,
            sum_rocksdb_key_skipped_count: UINT_METRIC_SUM,
            sum_rocksdb_block_cache_hit_count: UINT_METRIC_SUM,
            sum_rocksdb_block_read_count: UINT_METRIC_SUM,
            sum_rocksdb_block_read_byte: UINT_METRIC_SUM,
            sum_ia_remote_read_segment_count: UINT_METRIC_SUM,
            sum_ia_remote_read_segment_size: UINT_METRIC_SUM,
            sum_write_keys: 246,
            sum_write_size: 468,
            sum_prewrite_region_num: 6,
            sum_txn_retry: 4,
            sum_affected_rows: UINT_METRIC_SUM,
            ..StmtSummaryStats::default()
        };
        #[allow(clippy::cast_precision_loss)]
        let uint_metric_sum = UINT_METRIC_SUM as f64;
        #[allow(clippy::cast_precision_loss)]
        let exec_count = stats.exec_count as f64;
        #[allow(clippy::cast_precision_loss)]
        let commit_count = stats.commit_count as f64;
        let avg_uint_metric = uint_metric_sum / exec_count;
        #[allow(clippy::cast_precision_loss)]
        let sum_write_keys = stats.sum_write_keys as f64;
        #[allow(clippy::cast_precision_loss)]
        let sum_write_size = stats.sum_write_size as f64;
        #[allow(clippy::cast_precision_loss)]
        let sum_prewrite_region_num = stats.sum_prewrite_region_num as f64;
        #[allow(clippy::cast_precision_loss)]
        let sum_txn_retry = stats.sum_txn_retry as f64;

        let cases: Vec<(&str, f64)> = vec![
            (ROCKSDB_DELETE_SKIPPED_COUNT_STR, uint_metric_sum),
            (AVG_ROCKSDB_DELETE_SKIPPED_COUNT_STR, avg_uint_metric),
            (ROCKSDB_KEY_SKIPPED_COUNT_STR, uint_metric_sum),
            (AVG_ROCKSDB_KEY_SKIPPED_COUNT_STR, avg_uint_metric),
            (ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR, uint_metric_sum),
            (AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR, avg_uint_metric),
            (ROCKSDB_BLOCK_READ_COUNT_STR, uint_metric_sum),
            (AVG_ROCKSDB_BLOCK_READ_COUNT_STR, avg_uint_metric),
            (ROCKSDB_BLOCK_READ_BYTE_STR, uint_metric_sum),
            (AVG_ROCKSDB_BLOCK_READ_BYTE_STR, avg_uint_metric),
            (AVG_IA_REMOTE_READ_SEGMENT_COUNT_STR, avg_uint_metric),
            (AVG_IA_REMOTE_READ_SEGMENT_SIZE_STR, avg_uint_metric),
            (WRITE_KEYS_STR, sum_write_keys),
            (AVG_WRITE_KEYS_STR, sum_write_keys / commit_count),
            (WRITE_SIZE_STR, sum_write_size),
            (AVG_WRITE_SIZE_STR, sum_write_size / commit_count),
            (PREWRITE_REGIONS_STR, sum_prewrite_region_num),
            (
                AVG_PREWRITE_REGIONS_STR,
                sum_prewrite_region_num / commit_count,
            ),
            (TXN_RETRY_STR, sum_txn_retry),
            (AVG_TXN_RETRY_STR, sum_txn_retry / commit_count),
            (AFFECTED_ROWS_STR, uint_metric_sum),
            (AVG_AFFECTED_ROWS_STR, avg_uint_metric),
        ];

        for (name, expected) in cases {
            let factory = column_value_factory(name)
                .unwrap_or_else(|| panic!("missing column value factory: {name}"));
            let datum = factory(&reader, None, None, &stats);
            assert_eq!(datum, Datum::new_real(expected), "{name}");

            let mut row = MutRow::mut_row_from_types(&[FieldType::new(FieldTypeCode::Double)]);
            row.set_datums(&[datum]);
            assert!(
                (row.to_row().get_float64(0) - expected).abs() < f64::EPSILON,
                "{name}"
            );
        }

        let chunk_stats = StmtSummaryStats {
            exec_count: 1,
            commit_count: 1,
            sum_rocksdb_block_cache_hit_count: 60,
            sum_rocksdb_block_read_count: 21103,
            ..StmtSummaryStats::default()
        };
        let chunk_cases: Vec<(&str, f64)> = vec![
            (ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR, 60.0),
            (AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT_STR, 60.0),
            (ROCKSDB_BLOCK_READ_COUNT_STR, 21103.0),
            (AVG_ROCKSDB_BLOCK_READ_COUNT_STR, 21103.0),
        ];
        for (name, expected) in chunk_cases {
            let factory = column_value_factory(name)
                .unwrap_or_else(|| panic!("missing column value factory: {name}"));
            let datum = factory(&reader, None, None, &chunk_stats);

            let mut row = MutRow::mut_row_from_types(&[FieldType::new(FieldTypeCode::Double)]);
            row.set_datums(&[datum]);
            assert!(
                (row.to_row().get_float64(0) - expected).abs() < f64::EPSILON,
                "{name}"
            );
        }
    }

    /// Go `78cac443a4`: execution-time averages use `execCount`, even when
    /// only some executions commit a transaction.
    #[test]
    fn execution_average_columns_use_exec_count() {
        let ss_map = StmtSummaryByDigestMap::new();
        let reader = new_stmt_summary_reader_with_column_names_for_test(&ss_map, &[]);
        let stats = StmtSummaryStats {
            exec_count: 4,
            commit_count: 2,
            sum_kv_total: Duration::from_nanos(100),
            sum_pd_total: Duration::from_nanos(200),
            sum_backoff_total: Duration::from_nanos(300),
            sum_write_sql_resp_total: Duration::from_nanos(400),
            ..StmtSummaryStats::default()
        };

        for (name, expected) in [
            (AVG_KV_TIME_STR, 25),
            (AVG_PD_TIME_STR, 50),
            (AVG_BACKOFF_TOTAL_TIME_STR, 75),
            (AVG_WRITE_SQL_RESP_TIME_STR, 100),
        ] {
            let factory = column_value_factory(name)
                .unwrap_or_else(|| panic!("missing column value factory: {name}"));
            assert_eq!(
                factory(&reader, None, None, &stats),
                Datum::new_int(expected),
                "{name}"
            );
        }
    }

    /// Go `78cac443a4`: skipped empty table entries must not leave a dangling
    /// comma in `TABLE_NAMES`.
    #[test]
    fn table_names_skip_empty_tables() {
        let mut info = generate_any_exec_info();
        let stmt_ctx = Arc::get_mut(&mut info.stmt_ctx).expect("test context is unique");
        stmt_ctx.tables = vec![
            TableEntry {
                db: "db1".to_owned(),
                table: String::new(),
            },
            TableEntry {
                db: "DB2".to_owned(),
                table: "TB2".to_owned(),
            },
            TableEntry {
                db: "db3".to_owned(),
                table: String::new(),
            },
        ];

        let ss_map = StmtSummaryByDigestMap::new();
        ss_map.set_begin_time_for_cur_interval(chrono::Utc::now().timestamp() + 60);
        ss_map.add_statement(&info);
        let mut key = StmtDigestKey::new();
        key.init(
            &info.schema_name,
            &info.digest,
            &info.prev_sql_digest,
            &info.plan_digest,
            &info.resource_group_name,
            "",
        );
        let summary = ss_map.summary_map_get(&key).expect("summary must exist");
        assert_eq!(summary.lock().unwrap().table_names, "db2.tb2");
    }

    /// Go `fmt.Sprintf("%v", datum.GetValue())`, the rendering Go's `match`
    /// compares. Rendering both sides keeps Go's laxity about which numeric
    /// kind a column yields, which is what the upstream assertions pin.
    fn go_value_string(datum: &Datum) -> String {
        match datum {
            Datum::Null => "<nil>".to_owned(),
            Datum::Int(value) => value.to_string(),
            Datum::UInt(value) => value.to_string(),
            Datum::Real(value) => value.to_string(),
            Datum::String(value) => String::from_utf8_lossy(value.bytes()).into_owned(),
            Datum::Time(value) => value.to_string(),
            other => panic!("no statements-summary column yields {other:?}"),
        }
    }

    /// Go `match`.
    fn match_row(row: &[Datum], expected: &[Datum]) {
        assert_eq!(expected.len(), row.len());
        for (i, (got, need)) in row.iter().zip(expected.iter()).enumerate() {
            assert_eq!(go_value_string(need), go_value_string(got), "column {i}");
        }
    }

    /// Go `types.NewDatum(int64(d))` for a `time.Duration` column.
    fn ns(duration: Duration) -> Datum {
        Datum::new_int(i64::try_from(duration.as_nanos()).unwrap())
    }

    /// Go `TestToDatum`: tests `stmtSummaryByDigest.ToDatum`.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_to_datum() {
        let ss_map = StmtSummaryByDigestMap::new();
        let now = Utc::now().timestamp();
        // to disable expiration
        ss_map.set_begin_time_for_cur_interval(now + 60);

        let mut stmt_exec_info1 = generate_any_exec_info();
        ss_map.add_statement(&stmt_exec_info1);
        let reader = new_stmt_summary_reader_for_test(&ss_map);
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), 1);
        let tz = SessionTimeZone::utc();
        let n = timestamp_datum(unix_seconds_in(ss_map.begin_time_for_cur_interval(), &tz));
        let e = timestamp_datum(unix_seconds_in(
            ss_map.begin_time_for_cur_interval() + 1800,
            &tz,
        ));
        let f = timestamp_datum(stmt_exec_info1.start_time);
        let is_tikv = i64::from(stmt_exec_info1.stmt_ctx.is_tikv.load(Ordering::SeqCst));
        let is_tiflash = i64::from(stmt_exec_info1.stmt_ctx.is_tiflash.load(Ordering::SeqCst));
        let (binding_sql, binding_digest) = stmt_exec_info1.lazy_info.binding_sql_and_digest();

        let cop_tasks = stmt_exec_info1.cop_tasks.as_ref().unwrap();
        let commit_detail = stmt_exec_info1.exec_detail.commit_detail.as_ref().unwrap();
        let time_detail = &stmt_exec_info1.exec_detail.cop_exec_details.time_detail;
        let scan_detail = stmt_exec_info1
            .exec_detail
            .cop_exec_details
            .scan_detail
            .as_ref()
            .unwrap();
        let ru_detail = stmt_exec_info1.ru_detail.as_ref().unwrap();

        let mut expected_datum = vec![
            n.clone(),
            e.clone(),
            Datum::new_string_datum("Select"),
            Datum::new_string_datum(stmt_exec_info1.schema_name.as_bytes()),
            Datum::new_string_datum(stmt_exec_info1.digest.as_bytes()),
            Datum::new_string_datum(stmt_exec_info1.normalized_sql.as_bytes()),
            Datum::new_string_datum(binding_digest.as_bytes()),
            Datum::new_string_datum(binding_sql.as_bytes()),
            Datum::new_string_datum("db1.tb1,db2.tb2"),
            Datum::new_string_datum("a"),
            Datum::new_string_datum(stmt_exec_info1.user.as_bytes()),
            Datum::new_int(1),
            Datum::new_int(0),
            Datum::new_int(0),
            ns(stmt_exec_info1.total_latency),
            ns(stmt_exec_info1.total_latency),
            ns(stmt_exec_info1.total_latency),
            ns(stmt_exec_info1.total_latency),
            ns(stmt_exec_info1.parse_latency),
            ns(stmt_exec_info1.parse_latency),
            ns(stmt_exec_info1.compile_latency),
            ns(stmt_exec_info1.compile_latency),
            Datum::new_int(cop_tasks.num_cop_tasks),
            ns(cop_tasks.max_process_time),
            Datum::new_string_datum(cop_tasks.max_process_address.as_bytes()),
            ns(cop_tasks.max_wait_time),
            Datum::new_string_datum(cop_tasks.max_wait_address.as_bytes()),
            ns(time_detail.process_time),
            ns(time_detail.process_time),
            ns(time_detail.wait_time),
            ns(time_detail.wait_time),
            ns(stmt_exec_info1.exec_detail.cop_exec_details.backoff_time),
            ns(stmt_exec_info1.exec_detail.cop_exec_details.backoff_time),
            Datum::new_int(scan_detail.total_keys),
            Datum::new_int(scan_detail.total_keys),
            Datum::new_int(scan_detail.processed_keys),
            Datum::new_int(scan_detail.processed_keys),
            Datum::new_uint(scan_detail.rocksdb_delete_skipped_count),
            Datum::new_uint(scan_detail.rocksdb_delete_skipped_count),
            Datum::new_uint(scan_detail.rocksdb_key_skipped_count),
            Datum::new_uint(scan_detail.rocksdb_key_skipped_count),
            Datum::new_uint(scan_detail.rocksdb_block_cache_hit_count),
            Datum::new_uint(scan_detail.rocksdb_block_cache_hit_count),
            Datum::new_uint(scan_detail.rocksdb_block_read_count),
            Datum::new_uint(scan_detail.rocksdb_block_read_count),
            Datum::new_uint(scan_detail.rocksdb_block_read_bytes),
            Datum::new_uint(scan_detail.rocksdb_block_read_bytes),
            ns(commit_detail.prewrite_time),
            ns(commit_detail.prewrite_time),
            ns(commit_detail.commit_time),
            ns(commit_detail.commit_time),
            ns(commit_detail.get_commit_ts_time),
            ns(commit_detail.get_commit_ts_time),
            Datum::new_int(commit_detail.detail.commit_backoff_time_ns),
            Datum::new_int(commit_detail.detail.commit_backoff_time_ns),
            Datum::new_int(commit_detail.resolve_lock.resolve_lock_time_ns),
            Datum::new_int(commit_detail.resolve_lock.resolve_lock_time_ns),
            ns(commit_detail.local_latch_time),
            ns(commit_detail.local_latch_time),
            Datum::new_int(commit_detail.write_keys as i64),
            Datum::new_int(commit_detail.write_keys as i64),
            Datum::new_int(commit_detail.write_size as i64),
            Datum::new_int(commit_detail.write_size as i64),
            Datum::new_int(i64::from(commit_detail.prewrite_region_num)),
            Datum::new_int(i64::from(commit_detail.prewrite_region_num)),
            Datum::new_int(commit_detail.transaction_retry as i64),
            Datum::new_int(commit_detail.transaction_retry as i64),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(1),
            Datum::new_string_datum(format!("{BO_TXN_LOCK_NAME}:1")),
            Datum::new_int(stmt_exec_info1.mem_max),
            Datum::new_int(stmt_exec_info1.mem_max),
            Datum::new_real(stmt_exec_info1.mem_arbitration),
            Datum::new_real(stmt_exec_info1.mem_arbitration),
            Datum::new_int(stmt_exec_info1.disk_max),
            Datum::new_int(stmt_exec_info1.disk_max),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_uint(stmt_exec_info1.stmt_ctx.affected_rows()),
            f.clone(),
            f,
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_int(0),
            Datum::new_string_datum(stmt_exec_info1.lazy_info.original_sql().as_bytes()),
            Datum::new_string_datum(stmt_exec_info1.prev_sql.as_bytes()),
            Datum::new_string_datum("plan_digest"),
            Datum::new_string_datum(""),
            Datum::new_real(ru_detail.read_ru()),
            Datum::new_real(ru_detail.read_ru()),
            Datum::new_real(ru_detail.write_ru()),
            Datum::new_real(ru_detail.write_ru()),
            ns(ru_detail.ru_wait_duration()),
            ns(ru_detail.ru_wait_duration()),
            Datum::new_string_datum(stmt_exec_info1.resource_group_name.as_bytes()),
            Datum::new_int(stmt_exec_info1.cpu_usages.tidb_cpu_time),
            Datum::new_int(stmt_exec_info1.cpu_usages.tikv_cpu_time),
            Datum::new_int(is_tikv),
            Datum::new_int(is_tiflash),
        ];
        match_row(&datums[0], &expected_datum);
        let datums = reader.get_stmt_summary_history_rows();
        assert_eq!(datums.len(), 1);
        match_row(&datums[0], &expected_datum);

        // test evict
        ss_map.set_max_stmt_count(1).unwrap();

        // Go's `stmtExecInfo2 := stmtExecInfo1` copies the pointer, so the
        // digest it overwrites is the one `stmtExecInfo1` carries too; every
        // other expected value was already read out above.
        stmt_exec_info1.digest = ("bandit sei".to_owned()).into();
        let stmt_exec_info2 = &stmt_exec_info1;
        ss_map.add_statement(stmt_exec_info2);
        assert_eq!(ss_map.summary_map_size(), 1);
        let datums = reader.get_stmt_summary_current_rows();
        let expected_evicted_datum = vec![
            n,
            e,
            Datum::new_string_datum(""),
            Datum::Null,
            Datum::Null,
            Datum::new_string_datum(""),
            Datum::Null,
            Datum::new_string_datum(""),
            Datum::Null,
            Datum::Null,
            expected_datum[10].clone(),
            expected_datum[11].clone(),
            expected_datum[12].clone(),
            expected_datum[13].clone(),
            expected_datum[14].clone(),
            expected_datum[15].clone(),
            expected_datum[16].clone(),
            expected_datum[17].clone(),
            expected_datum[18].clone(),
            expected_datum[19].clone(),
            expected_datum[20].clone(),
            expected_datum[21].clone(),
            expected_datum[22].clone(),
            expected_datum[23].clone(),
            expected_datum[24].clone(),
            expected_datum[25].clone(),
            expected_datum[26].clone(),
            expected_datum[27].clone(),
            expected_datum[28].clone(),
            expected_datum[29].clone(),
            expected_datum[30].clone(),
            expected_datum[31].clone(),
            expected_datum[32].clone(),
            expected_datum[33].clone(),
            expected_datum[34].clone(),
            expected_datum[35].clone(),
            expected_datum[36].clone(),
            expected_datum[37].clone(),
            expected_datum[38].clone(),
            expected_datum[39].clone(),
            expected_datum[40].clone(),
            expected_datum[41].clone(),
            expected_datum[42].clone(),
            expected_datum[43].clone(),
            expected_datum[44].clone(),
            expected_datum[45].clone(),
            expected_datum[46].clone(),
            expected_datum[47].clone(),
            expected_datum[48].clone(),
            expected_datum[49].clone(),
            expected_datum[50].clone(),
            expected_datum[51].clone(),
            expected_datum[52].clone(),
            expected_datum[53].clone(),
            expected_datum[54].clone(),
            expected_datum[55].clone(),
            expected_datum[56].clone(),
            expected_datum[57].clone(),
            expected_datum[58].clone(),
            expected_datum[59].clone(),
            expected_datum[60].clone(),
            expected_datum[61].clone(),
            expected_datum[62].clone(),
            expected_datum[63].clone(),
            expected_datum[64].clone(),
            expected_datum[65].clone(),
            expected_datum[66].clone(),
            expected_datum[67].clone(),
            expected_datum[68].clone(),
            expected_datum[69].clone(),
            expected_datum[70].clone(),
            expected_datum[71].clone(),
            expected_datum[72].clone(),
            expected_datum[73].clone(),
            expected_datum[74].clone(),
            expected_datum[75].clone(),
            expected_datum[76].clone(),
            expected_datum[77].clone(),
            expected_datum[78].clone(),
            expected_datum[79].clone(),
            expected_datum[80].clone(),
            expected_datum[81].clone(),
            expected_datum[82].clone(),
            expected_datum[83].clone(),
            expected_datum[84].clone(),
            expected_datum[85].clone(),
            expected_datum[86].clone(),
            expected_datum[87].clone(),
            expected_datum[88].clone(),
            expected_datum[89].clone(),
            expected_datum[90].clone(),
            Datum::new_string_datum(""),
            Datum::new_string_datum(""),
            Datum::new_string_datum(""),
            Datum::new_string_datum(""),
            expected_datum[95].clone(),
            expected_datum[96].clone(),
            expected_datum[97].clone(),
            expected_datum[98].clone(),
            expected_datum[99].clone(),
            expected_datum[100].clone(),
            expected_datum[101].clone(),
            expected_datum[102].clone(),
            expected_datum[103].clone(),
            Datum::new_int(0),
            Datum::new_int(0),
        ];
        expected_datum[4] = Datum::new_string_datum(stmt_exec_info2.digest.as_bytes());
        match_row(&datums[0], &expected_datum);
        match_row(&datums[1], &expected_evicted_datum);

        // clean up
        ss_map.set_max_stmt_count(24).unwrap();
    }

    /// The seven IA-remote-read columns both IA tests read, in Go's order.
    const IA_COLUMN_NAMES: [&str; 7] = [
        IA_EXEC_COUNT_STR,
        AVG_IA_REMOTE_READ_SEGMENT_COUNT_STR,
        MAX_IA_REMOTE_READ_SEGMENT_COUNT_STR,
        AVG_IA_REMOTE_READ_SEGMENT_SIZE_STR,
        MAX_IA_REMOTE_READ_SEGMENT_SIZE_STR,
        AVG_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR,
        MAX_IA_REMOTE_READ_SEGMENT_WAIT_TIME_STR,
    ];

    /// The two statements both IA tests add: Go's `stmtExecInfo1` has IA
    /// counters and `stmtExecInfo2` is a standard execution without them.
    fn ia_exec_infos() -> (StmtExecInfo<'static>, StmtExecInfo<'static>) {
        let mut stmt_exec_info1 = generate_any_exec_info();
        {
            let scan_detail = stmt_exec_info1
                .exec_detail
                .cop_exec_details
                .scan_detail
                .as_mut()
                .unwrap();
            scan_detail.ia_remote_read_segment_count = 3;
            scan_detail.ia_remote_read_segment_bytes = 4096;
            scan_detail.ia_remote_read_segment_duration = Duration::from_millis(5);
        }

        let stmt_exec_info2 = generate_any_exec_info();
        (stmt_exec_info1, stmt_exec_info2)
    }

    /// Go `TestCurrentRowsExcludePreviousIntervalEvictedOther`: evicted
    /// summaries are lazily expired like regular ones, so the current view
    /// must not expose a rollup left over from a previous interval.
    #[test]
    fn test_current_rows_exclude_previous_interval_evicted_other() {
        let ss_map = StmtSummaryByDigestMap::new();
        ss_map.set_max_stmt_count(10).unwrap();

        let interval = ss_map.refresh_interval();
        // Use future interval boundaries so AddStatement does not rotate them
        // based on the wall clock while the test advances the intervals
        // explicitly.
        let previous_begin = Utc::now().timestamp() + interval;
        ss_map.set_begin_time_for_cur_interval(previous_begin);

        let mut previous_stmt = generate_any_exec_info();
        for i in 0..11 {
            previous_stmt.digest = format!("previous_digest_{i}").into();
            ss_map.add_statement(&previous_stmt);
        }
        assert_eq!(10, ss_map.summary_map_size());
        assert_eq!(1, ss_map.evicted().unwrap().lock().unwrap().history_len());

        let current_begin = previous_begin + interval;
        ss_map.set_begin_time_for_cur_interval(current_begin);
        let mut current_stmt = generate_any_exec_info();
        current_stmt.digest = "current_digest".to_owned().into();
        ss_map.add_statement(&current_stmt);
        assert_eq!(10, ss_map.summary_map_size());

        let reader = new_stmt_summary_reader_for_test(&ss_map);
        let rows = reader.get_stmt_summary_current_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][4],
            Datum::new_string_datum(current_stmt.digest.as_bytes())
        );
        let tz = SessionTimeZone::utc();
        assert_eq!(
            rows[0][0],
            timestamp_datum(unix_seconds_in(current_begin, &tz))
        );
    }

    /// Go `TestToDatumIAColumns`.
    #[test]
    fn test_to_datum_ia_columns() {
        let ss_map = StmtSummaryByDigestMap::new();
        let now = Utc::now().timestamp();
        ss_map.set_begin_time_for_cur_interval(now + 60);

        let (stmt_exec_info1, stmt_exec_info2) = ia_exec_infos();
        ss_map.add_statement(&stmt_exec_info1);
        ss_map.add_statement(&stmt_exec_info2);
        let reader = new_stmt_summary_reader_with_column_names_for_test(&ss_map, &IA_COLUMN_NAMES);

        let rows = reader.get_stmt_summary_current_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Datum::new_int(1));
        assert_eq!(rows[0][1], Datum::new_real(1.5));
        assert_eq!(rows[0][2], Datum::new_uint(3));
        assert_eq!(rows[0][3], Datum::new_real(2048.0));
        assert_eq!(rows[0][4], Datum::new_uint(4096));
        assert_eq!(
            rows[0][5],
            Datum::new_int(i64::try_from(Duration::from_micros(2500).as_nanos()).unwrap())
        );
        assert_eq!(
            rows[0][6],
            Datum::new_int(i64::try_from(Duration::from_millis(5).as_nanos()).unwrap())
        );
        let history_rows = reader.get_stmt_summary_history_rows();
        assert_eq!(history_rows.len(), 1);
        assert_eq!(history_rows[0][0], Datum::new_int(1));
    }

    /// Go `TestToDatumIAColumnsChunkRoundTrip`.
    #[test]
    fn test_to_datum_ia_columns_chunk_round_trip() {
        let ss_map = StmtSummaryByDigestMap::new();
        let now = Utc::now().timestamp();
        ss_map.set_begin_time_for_cur_interval(now + 60);

        let (stmt_exec_info1, stmt_exec_info2) = ia_exec_infos();
        ss_map.add_statement(&stmt_exec_info1);
        ss_map.add_statement(&stmt_exec_info2);

        let reader = new_stmt_summary_reader_with_column_names_for_test(&ss_map, &IA_COLUMN_NAMES);

        let rows = reader.get_stmt_summary_current_rows();
        assert_eq!(rows.len(), 1);

        let mut max_unsigned_type = FieldType::new(FieldTypeCode::LongLong);
        max_unsigned_type.set_flag(FieldTypeFlags::UNSIGNED);
        let ret_types = [
            FieldType::new(FieldTypeCode::LongLong),
            FieldType::new(FieldTypeCode::Double),
            max_unsigned_type.clone(),
            FieldType::new(FieldTypeCode::Double),
            max_unsigned_type,
            FieldType::new(FieldTypeCode::LongLong),
            FieldType::new(FieldTypeCode::LongLong),
        ];
        let mut mut_row = MutRow::mut_row_from_types(&ret_types);
        mut_row.set_datums(&rows[0]);
        let row = mut_row.to_row();

        assert_eq!(row.get_int64(0), 1);
        assert!((row.get_float64(1) - 1.5).abs() < f64::EPSILON);
        assert_eq!(row.get_uint64(2), 3);
        assert!((row.get_float64(3) - 2048.0).abs() < f64::EPSILON);
        assert_eq!(row.get_uint64(4), 4096);
        assert_eq!(
            row.get_int64(5),
            i64::try_from(Duration::from_micros(2500).as_nanos()).unwrap()
        );
        assert_eq!(
            row.get_int64(6),
            i64::try_from(Duration::from_millis(5).as_nanos()).unwrap()
        );
    }

    /// Go `TestAccessPrivilege`.
    #[test]
    fn test_access_privilege() {
        let ss_map = StmtSummaryByDigestMap::new();

        let loops = 32;
        let mut stmt_exec_info1 = generate_any_exec_info();

        for i in 0..loops {
            stmt_exec_info1.digest = format!("digest{i}").into();
            ss_map.add_statement(&stmt_exec_info1);
        }

        let user = UserIdentity {
            username: "user".to_owned(),
            ..UserIdentity::default()
        };
        let bad_user = UserIdentity {
            username: "bad_user".to_owned(),
            ..UserIdentity::default()
        };

        let mut reader = new_stmt_summary_reader_for_test(&ss_map);
        reader.user = Some(user.clone());
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), loops);
        reader.user = Some(bad_user.clone());
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), 0);
        reader.has_process_priv = true;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), loops);

        reader.user = Some(user.clone());
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_history_rows();
        assert_eq!(datums.len(), loops);
        reader.user = Some(bad_user);
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_history_rows();
        assert_eq!(datums.len(), 0);
        reader.has_process_priv = true;
        let datums = reader.get_stmt_summary_history_rows();
        assert_eq!(datums.len(), loops);

        // Test the same query digests, but run as a different user in a new
        // statement summary interval. The old user should not be able to access
        // the rows generated for the new user.
        ss_map.set_begin_time_for_cur_interval(Utc::now().timestamp());
        let mut stmt_exec_info2 = generate_any_exec_info();
        stmt_exec_info2.user = "new_user".to_owned().into();

        for i in 0..loops {
            stmt_exec_info2.digest = format!("digest{i}").into();
            ss_map.add_statement(&stmt_exec_info2);
        }

        let old_user = user;
        let new_user = UserIdentity {
            username: "new_user".to_owned(),
            ..UserIdentity::default()
        };

        reader.user = Some(new_user);
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), loops);
        reader.user = Some(old_user.clone());
        reader.has_process_priv = false;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), 0);
        reader.user = Some(old_user);
        reader.has_process_priv = true;
        let datums = reader.get_stmt_summary_current_rows();
        assert_eq!(datums.len(), loops);
    }

    /// Design §6.8: two keyspaces of one node running the same statement get
    /// a summary each, and a reader of one keyspace sees its own in the
    /// current and history views, never the other's nor the
    /// evicted rollup, which sums every keyspace's.
    #[test]
    fn a_keyspace_reader_sees_only_its_keyspace() {
        let ss_map = StmtSummaryByDigestMap::new();
        ss_map.set_max_stmt_count(2).unwrap();
        ss_map.set_begin_time_for_cur_interval(Utc::now().timestamp() + 60);
        let mut a = generate_any_exec_info();
        a.keyspace_name = "keyspace_a".into();
        let mut b = generate_any_exec_info();
        b.keyspace_name = "keyspace_b".into();
        ss_map.add_statement(&a);
        ss_map.add_statement(&b);
        ss_map.add_statement(&a);
        assert_eq!(ss_map.summary_map_size(), 2, "one summary per keyspace");

        let exec_count = |rows: &[Vec<Datum>]| -> Vec<Datum> { rows.iter().map(|row| row[11].clone()).collect() };
        // A reader of `keyspace`, over the test reader's columns.
        let reader_of = |keyspace: &str| {
            let mut reader = new_stmt_summary_reader_for_test(&ss_map);
            reader.keyspace = Some(keyspace.to_owned());
            reader
        };
        let reader = reader_of("keyspace_a");
        assert_eq!(exec_count(&reader.get_stmt_summary_current_rows()), [Datum::new_int(2)]);
        assert_eq!(exec_count(&reader.get_stmt_summary_history_rows()), [Datum::new_int(2)]);
        assert_eq!(exec_count(&reader_of("keyspace_b").get_stmt_summary_current_rows()), [Datum::new_int(1)]);
        assert!(reader_of("keyspace_c").get_stmt_summary_current_rows().is_empty());
        assert!(reader_of("keyspace_c").get_stmt_summary_history_rows().is_empty());

        // A third summary evicts one into the rollup, which a keyspace
        // reader never shows; an unfiltered reader still does, as Go's.
        let mut c = generate_any_exec_info();
        c.keyspace_name = "keyspace_a".into();
        c.digest = "other_digest".into();
        ss_map.add_statement(&c);
        assert_eq!(ss_map.evicted().unwrap().lock().unwrap().history_len(), 1);
        let digests: Vec<Datum> = reader_of("keyspace_a").get_stmt_summary_current_rows().iter().map(|row| row[4].clone()).collect();
        assert!(!digests.contains(&Datum::Null), "the rollup row: {digests:?}");
        let unfiltered = new_stmt_summary_reader_for_test(&ss_map);
        assert!(unfiltered.get_stmt_summary_current_rows().iter().any(|row| row[4] == Datum::Null));
    }
}
